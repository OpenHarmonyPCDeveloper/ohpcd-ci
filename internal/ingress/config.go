package ingress

// 配置：全部来自环境变量（前缀 OHPCD_WEBHOOK_），启动即校验。字段、默认值、校验规则与 Python 版接入层
// 一一对应：部署时用的是同一份环境变量文件，Go 版要能直接起。
//
// 与控制面同一条纪律：安全校验不受任何开关影响——环境是 prod 时，控制面令牌缺失或太短直接拒绝启动；
// 校验失败的报错不回显输入值。webhook 密钥在非 prod 环境允许为空，但空 = 拒绝一切投递（不是「放行」）。
//
// 还有一条（与 Runner 同一条规矩）：控制面地址不在本机时必须用 https，
// 除非 OHPCD_WEBHOOK_ALLOW_INSECURE_HTTP=1 明确放行（放行时启动打一条警告）。

import (
	"errors"
	"fmt"
	"net"
	"net/url"
	"path/filepath"
	"regexp"
	"sort"
	"strconv"
	"strings"
)

const (
	minTokenBytes         = 32
	minForgeTokenBytes    = 16 // 第三方托管平台的个人令牌多长由平台定（AtomGit 实测 24 字节）：下限只防明显残缺
	minWebhookSecretBytes = 16
)

// 这些值出现在任何环境都意味着「有人用了示例配置」
var knownInsecureSecrets = map[string]bool{
	"dev-insecure-secret": true,
	"dev_insecure_secret": true,
	"changeme":            true,
	"change-me":           true,
	"secret":              true,
	"password":            true,
	"insecure":            true,
}

var providerRe = regexp.MustCompile(`^[a-z0-9][a-z0-9_-]{0,31}$`)

type Config struct {
	Env      string // dev | test | prod
	Host     string
	Port     int
	DBPath   string
	LogLevel string // DEBUG / INFO / WARNING / ERROR

	// 控制面：接入层用它的服务令牌建 run / 查 run / 取消 run
	ControlBaseURL string
	ControlToken   string
	TenantID       string // 空 = 用控制面配置的默认租户
	// AllowInsecureHTTP 是对「控制面不在本机、仍然用明文 http」的明确放行（OHPCD_WEBHOOK_ALLOW_INSECURE_HTTP=1，
	// 只认 1）。不放行时这样的地址是配置错误（见 LoadConfig）。
	AllowInsecureHTTP bool
	// InsecureHTTP 由 LoadConfig 填：这份配置的控制面地址是「非回环地址上的明文 http」，并且已经由 AllowInsecureHTTP
	// 放行——启动时提醒一次（NewRuntime）。
	InsecureHTTP bool
	// 仓库在控制面怎么登记：(provider, full_name) 唯一。provider 是托管平台的名字，full_name 是 owner/repo
	RepoProvider string

	// webhook 验签：逗号分隔的一把或多把密钥。同一把密钥既用于 HMAC 签名也用于密码令牌
	WebhookSecret string
	Secrets       []string // 去掉空项后的密钥表
	MaxBodyBytes  int
	WorkflowDir   string

	// 托管平台适配：atomgit = 调 AtomGit API；local = 仓库是本地目录（测试环境整条链不依赖外网）
	ForgeMode      string // atomgit | local
	AtomgitAPIBase string
	AtomgitToken   string
	LocalRoot      string
	LocalWriters   map[string]bool // local 模式下「有写权限」的用户名

	// 第二个托管平台来源：GitHub（Go 版自己的）。atomgit 模式下调 GitHub 的接口，
	// 按提交取源码包时 git 地址的基址是 GitHubGitBaseURL。GitHubToken 是平台级的兜底令牌：处理某个仓库的请求时
	// 接入层先用这个仓库自己的 GitHub 令牌（ADR-009，见 forge_token.go），仓库没有时才用它。不带任何令牌时只能读
	// 公开仓库——GitHub 对不带令牌的请求限流很紧（每个地址每小时几十次），所以这种情况下默认不启用这个来源（见 Sources）。
	// GitHub 企业版把接口地址指到自己的服务（可以带 /api/v3 这样的路径前缀）。
	GitHubAPIBase    string
	GitHubToken      string
	GitHubGitBaseURL string
	// Sources：启用着的 webhook 来源（地址 /webhook/<来源> 里那一段），按字母序。没启用的来源那个地址回 404。
	//   - local 模式：atomgit 与 github 都启用——仓库都是本地目录，与平台无关，两个平台的投递都能在测试环境里走通；
	//   - atomgit 模式：缺省只有 atomgit；配了 GitHub 令牌才有 github；
	//   - 两种模式下都可以用 OHPCD_WEBHOOK_SOURCES 显式指定（逗号分隔）。
	Sources []string

	// AtomGit 模式按提交取源码包（见 archive.go）：git 地址的基址、按提交号缓存的目录与大小上限。
	// 这三项是 Go 版自己的。
	GitBaseURL        string // 协议 + 主机 [: 端口]，不带路径；git 地址 = 它 + /<owner>/<repo>.git
	ArchiveCacheDir   string // 空 = 不缓存
	ArchiveCacheMaxMB int    // 缓存目录的总大小上限；0 = 不缓存

	LoopsEnabled             bool
	PollIntervalSeconds      float64 // 投递处理循环的兜底间隔：有新投递时循环会被立刻叫醒（server.go 的 loopWoken），这个间隔只管重试到期的
	WritebackIntervalSeconds float64 // 结果回写循环的间隔：构建结束到评论更新的等待就是它（缺省 1 秒）。
	WritebackEnabled         bool
	CancelSuperseded         bool   // 同一 PR 新 run 建立后，取消旧 SHA 上还没跑完的 run
	PublicBaseURL            string // 平台 run 详情页前缀；没配就不在评论里放链接

	// 定时触发（工作流 on: schedule，见 schedule.go）：开关、多久对一次表、多久重新读一遍各仓库
	// 默认分支上的工作流文件。这几项是 Go 版自己的。
	SchedulerEnabled        bool
	SchedulerScanSeconds    float64
	SchedulerRefreshSeconds float64

	// 漏事件对账（见 reconcile.go）：开关、多久对一轮账、一轮最多补建多少条事件（超出的留到下一轮）。
	// 这三项是 Go 版自己的。
	ReconcileEnabled  bool
	ReconcileSeconds  float64
	ReconcileMaxSynth int
}

// LoadConfig 从环境变量读配置并校验。校验失败一次报全（与 pydantic 一样），报错里不带任何输入值。
// 设了但为空的变量按没设处理（取缺省值）。
func LoadConfig(getenv func(string) (string, bool)) (*Config, error) {
	c := &Config{}
	var errs []error
	fail := func(format string, a ...any) { errs = append(errs, fmt.Errorf(format, a...)) }
	get := func(name, def string) string {
		if v, ok := getenv("OHPCD_WEBHOOK_" + name); ok && v != "" {
			return v
		}
		return def
	}

	c.Env = get("ENV", "dev")
	switch c.Env {
	case "dev", "test", "prod":
	default:
		fail("env 只能是 dev / test / prod")
	}
	c.Host = get("HOST", "127.0.0.1")
	c.Port = intField(getenv, "PORT", 8092, 1024, 65535, fail)
	c.DBPath = get("DB_PATH", "/var/lib/ohpcd-webhook/engine.db")

	c.LogLevel = strings.ToUpper(strings.TrimSpace(get("LOG_LEVEL", "INFO")))
	switch c.LogLevel {
	case "DEBUG", "INFO", "WARNING", "ERROR":
	default:
		fail("log_level 只能是 DEBUG / INFO / WARNING / ERROR")
	}

	c.ControlBaseURL = strings.TrimSpace(get("CONTROL_BASE_URL", "http://127.0.0.1:8091"))
	if u, err := url.Parse(c.ControlBaseURL); err != nil ||
		(u.Scheme != "http" && u.Scheme != "https") || u.Host == "" ||
		(u.Path != "" && u.Path != "/") || u.RawQuery != "" || u.Fragment != "" {
		// 客户端自己拼 /v1/...：这里只接受「协议 + 主机 + 端口」——带了一截路径多半是写重了
		fail("control_base_url 只写协议 + 主机 + 端口（/v1 由客户端拼），例如 http://127.0.0.1:8091")
	}
	c.ControlBaseURL = strings.TrimRight(c.ControlBaseURL, "/")
	// 控制面不在本机时必须用 https：接入层用服务令牌调控制面（它的权限与管理员基本相当），明文 http 等于把它
	// 交给路上看得到流量的人。本机（回环地址）上的 http 不出本机，照旧可以。确有需要时用
	// OHPCD_WEBHOOK_ALLOW_INSECURE_HTTP=1 明确放行，启动时打一条警告（见 NewRuntime）。格式不对的地址上面已经
	// 报过了，这里不再判。
	if raw, ok := getenv("OHPCD_WEBHOOK_ALLOW_INSECURE_HTTP"); ok {
		c.AllowInsecureHTTP = strings.TrimSpace(raw) == "1"
	}
	c.InsecureHTTP = false
	if u, err := url.Parse(c.ControlBaseURL); err == nil && u.Scheme == "http" && !loopbackHost(u.Hostname()) {
		if !c.AllowInsecureHTTP {
			fail("control_base_url 的控制面不在本机，必须用 https；只在隔离的网络里确有必要时，用 " +
				"OHPCD_WEBHOOK_ALLOW_INSECURE_HTTP=1 明确放行")
		} else {
			c.InsecureHTTP = true
		}
	}
	c.ControlToken = get("CONTROL_TOKEN", "")
	c.TenantID = get("TENANT_ID", "")

	c.RepoProvider = strings.ToLower(strings.TrimSpace(get("REPO_PROVIDER", "atomgit")))
	if !providerRe.MatchString(c.RepoProvider) {
		fail("repo_provider 必须是小写字母数字（atomgit / github / gitee …）")
	}

	c.WebhookSecret = get("WEBHOOK_SECRET", "")
	for _, s := range strings.Split(c.WebhookSecret, ",") {
		if s = strings.TrimSpace(s); s != "" {
			c.Secrets = append(c.Secrets, s)
		}
	}
	c.MaxBodyBytes = intField(getenv, "MAX_BODY_BYTES", 1_048_576, 1024, 16_777_216, fail)
	c.WorkflowDir = get("WORKFLOW_DIR", ".github/workflows")

	c.ForgeMode = get("FORGE_MODE", "atomgit")
	switch c.ForgeMode {
	case "atomgit", "local":
	default:
		fail("forge_mode 只能是 atomgit / local")
	}
	c.AtomgitAPIBase = strings.TrimRight(get("ATOMGIT_API_BASE", "https://api.atomgit.com/api/v5"), "/")
	c.AtomgitToken = get("ATOMGIT_TOKEN", "")
	c.LocalRoot = get("LOCAL_ROOT", "")
	c.LocalWriters = map[string]bool{}
	for _, w := range strings.Split(get("LOCAL_WRITERS", ""), ",") {
		if w = strings.TrimSpace(w); w != "" {
			c.LocalWriters[w] = true
		}
	}

	c.GitHubAPIBase = strings.TrimRight(get("GITHUB_API_BASE", "https://api.github.com"), "/")
	if u, err := url.Parse(c.GitHubAPIBase); err != nil ||
		(u.Scheme != "http" && u.Scheme != "https") || u.Host == "" || u.User != nil ||
		u.RawQuery != "" || u.Fragment != "" {
		// 接口地址可以带路径前缀（企业版的 /api/v3），但不能再带查询串、片段、用户名密码
		fail("github_api_base 要写成协议 + 主机 [+ 端口] [+ 路径前缀]，例如 https://api.github.com")
	}
	c.GitHubToken = get("GITHUB_TOKEN", "")
	c.GitHubGitBaseURL = strings.TrimSpace(get("GITHUB_GIT_BASE_URL", "https://github.com"))
	if u, err := url.Parse(c.GitHubGitBaseURL); err != nil ||
		(u.Scheme != "http" && u.Scheme != "https") || u.Host == "" || u.User != nil ||
		(u.Path != "" && u.Path != "/") || u.RawQuery != "" || u.Fragment != "" {
		fail("github_git_base_url 只写协议 + 主机 + 端口（/<owner>/<repo>.git 由接入层拼），例如 https://github.com")
	}
	c.GitHubGitBaseURL = strings.TrimRight(c.GitHubGitBaseURL, "/")
	c.Sources = c.defaultSources()
	if raw := get("SOURCES", ""); raw != "" {
		list, unknown := sourcesFrom(raw)
		if len(unknown) > 0 {
			fail("sources 只能是 atomgit / github")
		}
		if len(list) > 0 {
			c.Sources = list
		}
	}

	c.GitBaseURL = strings.TrimSpace(get("GIT_BASE_URL", "https://atomgit.com"))
	if u, err := url.Parse(c.GitBaseURL); err != nil ||
		(u.Scheme != "http" && u.Scheme != "https") || u.Host == "" || u.User != nil ||
		(u.Path != "" && u.Path != "/") || u.RawQuery != "" || u.Fragment != "" {
		// git 地址由接入层拼 /<owner>/<repo>.git：这里只接受「协议 + 主机 + 端口」——带路径多半是写重了，
		// 带用户名密码则等于把凭证写进了配置里
		fail("git_base_url 只写协议 + 主机 + 端口（/<owner>/<repo>.git 由接入层拼），例如 https://atomgit.com")
	}
	c.GitBaseURL = strings.TrimRight(c.GitBaseURL, "/")
	// 缓存目录是「设了但为空 = 关闭缓存」的例外（别处空值都当没设）：systemd 的 EnvironmentFile 没法取消设置，
	// 关掉缓存只能写一个空值。没设 = 账本文件所在目录下的 archive-cache
	if v, ok := getenv("OHPCD_WEBHOOK_ARCHIVE_CACHE_DIR"); ok {
		c.ArchiveCacheDir = strings.TrimSpace(v)
	} else {
		c.ArchiveCacheDir = filepath.Join(filepath.Dir(c.DBPath), "archive-cache")
	}
	c.ArchiveCacheMaxMB = intField(getenv, "ARCHIVE_CACHE_MAX_MB", 2048, 0, 1<<20, fail)

	c.LoopsEnabled = boolField(getenv, "LOOPS_ENABLED", true, fail)
	c.PollIntervalSeconds = floatField(getenv, "POLL_INTERVAL_SECONDS", 2.0, 0.2, fail)
	c.WritebackIntervalSeconds = floatField(getenv, "WRITEBACK_INTERVAL_SECONDS", 1.0, 0.2, fail)
	c.WritebackEnabled = boolField(getenv, "WRITEBACK_ENABLED", true, fail)
	c.CancelSuperseded = boolField(getenv, "CANCEL_SUPERSEDED", true, fail)
	c.PublicBaseURL = get("PUBLIC_BASE_URL", "")

	c.SchedulerEnabled = boolField(getenv, "SCHEDULER_ENABLED", true, fail)
	c.SchedulerScanSeconds = floatField(getenv, "SCHEDULER_SCAN_SECONDS", 60.0, 1.0, fail)
	c.SchedulerRefreshSeconds = floatField(getenv, "SCHEDULER_REFRESH_SECONDS", 300.0, 10.0, fail)

	c.ReconcileEnabled = boolField(getenv, "RECONCILE_ENABLED", true, fail)
	c.ReconcileSeconds = floatField(getenv, "RECONCILE_SECONDS", 900.0, 60.0, fail)
	c.ReconcileMaxSynth = intField(getenv, "RECONCILE_MAX_SYNTH", reconcileMaxSynthDefault, 1, reconcileMaxSynthLimit, fail)

	// 密钥质量：只检查「有值」的；「prod 下必须存在」由下面的模型级校验负责
	secretQuality(c.WebhookSecret, "webhook_secret", minWebhookSecretBytes, true, fail)
	secretQuality(c.ControlToken, "control_token", minTokenBytes, false, fail)
	secretQuality(c.AtomgitToken, "atomgit_token", minForgeTokenBytes, false, fail)
	secretQuality(c.GitHubToken, "github_token", minForgeTokenBytes, false, fail)

	if c.Env == "prod" {
		if c.ControlToken == "" {
			fail("prod 环境必须配置 control_token")
		}
		if c.WebhookSecret == "" {
			fail("prod 环境必须配置 webhook_secret（否则一切投递都会被拒绝）")
		}
		// 平台令牌只放在请求头里交给这几个地址；走 http 等于明文传输。测试环境、内网里的企业版实例不强制
		for _, u := range []struct{ name, value string }{
			{"atomgit_api_base", c.AtomgitAPIBase}, {"git_base_url", c.GitBaseURL},
			{"github_api_base", c.GitHubAPIBase}, {"github_git_base_url", c.GitHubGitBaseURL},
		} {
			if parsed, err := url.Parse(u.value); err != nil || parsed.Scheme != "https" {
				fail("prod 环境的 %s 必须是 https", u.name)
			}
		}
	}
	if c.ForgeMode == "local" && c.LocalRoot == "" {
		fail("forge_mode=local 时必须配置 local_root")
	}
	return c, errors.Join(errs...)
}

// loopbackHost：控制面的主机是不是本机——127.0.0.0/8、::1、localhost（不分大小写）。按地址的字面判断，不查域名：
// 写成别的主机名（哪怕它解析到本机）、0.0.0.0、带区域编号的地址，都按「不在本机」处理，要用 https。
// 与 Runner（ohpcd-runner 的 loopbackHost）、桥接层（internal/bridge 的 isLoopback）是同一条规矩。
func loopbackHost(host string) bool {
	if strings.EqualFold(host, "localhost") {
		return true
	}
	ip := net.ParseIP(host)
	return ip != nil && ip.IsLoopback()
}

// knownSources：接入层认得的 webhook 来源（字母序）。
var knownSources = []string{SourceAtomGit, SourceGitHub}

// sourcesFrom：OHPCD_WEBHOOK_SOURCES 的值 → (来源表, 不认识的来源)。来源表去空白、转小写、去重、按字母序。
func sourcesFrom(raw string) (list, unknown []string) {
	for _, s := range strings.Split(raw, ",") {
		s = strings.ToLower(strings.TrimSpace(s))
		if s == "" {
			continue
		}
		if !containsString(knownSources, s) {
			if !containsString(unknown, s) {
				unknown = append(unknown, s)
			}
			continue
		}
		if !containsString(list, s) {
			list = append(list, s)
		}
	}
	sort.Strings(list)
	return list, unknown
}

// defaultSources：没显式配置 sources 时的来源表（见 Config.Sources）。
func (c *Config) defaultSources() []string {
	if c.ForgeMode == "local" || c.GitHubToken != "" {
		return []string{SourceAtomGit, SourceGitHub}
	}
	return []string{SourceAtomGit}
}

// SourceEnabled：这个来源的 webhook 地址启用着没有。没经 LoadConfig 的配置（测试里手写的）按缺省规则算。
func (c *Config) SourceEnabled(source string) bool {
	list := c.Sources
	if len(list) == 0 {
		list = c.defaultSources()
	}
	return containsString(list, source)
}

// secretQuality：每把 webhook 密钥单独查（配置可以是逗号分隔的多把）。报错不回显值。
func secretQuality(raw, name string, minimum int, commaSeparated bool, fail func(string, ...any)) {
	parts := []string{raw}
	if commaSeparated {
		parts = strings.Split(raw, ",")
	}
	for _, part := range parts {
		part = strings.TrimSpace(part)
		if part == "" {
			continue
		}
		if knownInsecureSecrets[part] {
			fail("%s 是示例值/常见弱口令", name)
		}
		if len(part) < minimum {
			fail("%s 太短（< %d 字节）", name, minimum)
		}
	}
}

func intField(getenv func(string) (string, bool), name string, def, lo, hi int, fail func(string, ...any)) int {
	raw, ok := getenv("OHPCD_WEBHOOK_" + name)
	if !ok || raw == "" {
		return def
	}
	n, err := strconv.Atoi(strings.TrimSpace(raw))
	switch {
	case err != nil:
		fail("%s 要是整数", strings.ToLower(name))
	case n < lo:
		fail("%s 不能小于 %d", strings.ToLower(name), lo)
	case n > hi:
		fail("%s 不能大于 %d", strings.ToLower(name), hi)
	}
	return n
}

func floatField(getenv func(string) (string, bool), name string, def, lo float64, fail func(string, ...any)) float64 {
	raw, ok := getenv("OHPCD_WEBHOOK_" + name)
	if !ok || raw == "" {
		return def
	}
	f, err := strconv.ParseFloat(strings.TrimSpace(raw), 64)
	switch {
	case err != nil:
		fail("%s 要是数字", strings.ToLower(name))
	case f < lo:
		fail("%s 不能小于 %g", strings.ToLower(name), lo)
	}
	return f
}

// boolField：pydantic 认的写法——true / false / 1 / 0 / yes / no / on / off（不分大小写）。
func boolField(getenv func(string) (string, bool), name string, def bool, fail func(string, ...any)) bool {
	raw, ok := getenv("OHPCD_WEBHOOK_" + name)
	if !ok || raw == "" {
		return def
	}
	switch strings.ToLower(strings.TrimSpace(raw)) {
	case "1", "true", "yes", "on", "y", "t", "enable":
		return true
	case "0", "false", "no", "off", "n", "f", "disable":
		return false
	}
	fail("%s 只能是 true / false", strings.ToLower(name))
	return def
}
