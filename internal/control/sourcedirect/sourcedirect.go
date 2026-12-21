// Package sourcedirect 是源码直连（Runner 协议次版本 1.2）的决策：控制面在什么条件下让工位自己向代码托管平台
// 取源码、取法是什么、地址怎么拼。这里是纯函数，不连库、不出网——取决策要用的那几项（仓库登记表里的公开 / 私有、
// 工位组的开关、工位的协议次版本）由调用方查好递进来。
//
// 什么情况下给（下面几条同时成立才给，缺一条就不给，应答里也不出现 source）：
//   - 总开关开着（OHPCD_CONTROL_SOURCE_DIRECT）；
//   - 这个工位所在的工位组打开了源码直连；
//   - 工位讲的协议次版本不低于 1.2（老工位不认得 source，给了也白给）；
//   - 事件类型在允许名单里：push、workflow_dispatch、schedule。合并请求的提交可能在 fork 上，控制面自己确定不了
//     提交在哪个仓库——pull_request、rebuild 与认不出的事件类型一律经控制面转发；
//   - 仓库的公开 / 私有查到了（未知当作不能直连），接入层说这个仓库能直连，取法是归档或 git；
//   - job.source.sha 是完整的 40 位提交号（地址按它拼，格式不对就不拼）。
//
// 公开仓库给完整的取源码地址：归档方式是「接入层给的地址前缀 + 提交号」，git 方式是接入层给的仓库地址。
// 私有仓库不给地址——工位取的时候经任务级接口 source-ticket 换一个限时地址（见 api 包）。
// 地址（控制面拼出来的、接入层换来的）都必须落在工位的允许名单里：https、不带用户名口令、主机名是名单里的那一个。
package sourcedirect

import (
	"net/url"
	"regexp"
	"strings"

	"github.com/OpenHarmonyPCDeveloper/ohpcd-kernel/control/domain"
	"github.com/OpenHarmonyPCDeveloper/ohpcd-kernel/py"
)

// 协议 1.2 里 source 对象的取值。mode、fallback、method 是工位协议的词汇，定义在内核（domain 包）——内核校验
// /result 里的 source；这里用别名，取值只有一份。
const (
	ModeDirect    = domain.SourceModeDirect // mode：工位直接向托管平台取
	ModeRelay     = domain.SourceModeRelay  // mode（只出现在 /result 的 source 里）：经控制面转发——包括直连失败后退回的
	FallbackRelay = domain.SourceFallback   // fallback：直连取不到时退回控制面转发

	MethodArchive = domain.SourceMethodArchive // method：按提交号取归档
	MethodGit     = domain.SourceMethodGit     // method：用 git 按提交号浅取（只用于公开仓库）
	MethodControl = domain.SourceMethodControl // method（只出现在 /result 的 source 里）：经控制面转发，即协议 §3.15

	VisibilityPublic  = "public"  // 仓库登记表里的 visibility：公开仓库
	VisibilityPrivate = "private" // 仓库登记表里的 visibility：私有仓库（空 = 未知）
)

// WorkerProtocolMinor：认领应答里可以带 source 的最低协议次版本（1.2）。
const WorkerProtocolMinor = 12

// Hosts：工位一侧缺省的允许名单（工位可以追加）。控制面给出的地址与接入层换来的跳转地址都必须落在这些主机名里；
// 名单按主机名比对，不分大小写、连端口一起比（github.com:443 与 github.com 不是同一项）。
var Hosts = []string{"github.com", "codeload.github.com", "atomgit.com", "gitcode.com"}

// sha40Re：完整的 40 位提交号（大小写都行，拼地址时转成小写）。
var sha40Re = regexp.MustCompile(`^[0-9a-fA-F]{40}$`)

// HostAllowed：这个主机名（地址里的写法，可以带端口）在不在允许名单里。
func HostAllowed(host string) bool {
	host = strings.ToLower(strings.TrimSpace(host))
	for _, h := range Hosts {
		if host == h {
			return true
		}
	}
	return false
}

// URLAllowed：一个取源码的地址能不能交给工位——只收 https，不带用户名口令，主机名在允许名单里，路径与查询串原样保留
// （私有仓库的限时凭据在查询串里，由接入层换来，这里不看它的内容）。
func URLAllowed(raw string) bool {
	u, err := url.Parse(raw)
	if err != nil || u.Scheme != "https" || u.User != nil || u.Host == "" {
		return false
	}
	if u.Opaque != "" || strings.ContainsAny(u.Host, " \t\r\n") {
		return false
	}
	return HostAllowed(u.Host)
}

// FullSHA：job.source.sha 是不是完整的 40 位提交号（原样比较，不去空白）；是就给出它的小写写法。
func FullSHA(sha string) (string, bool) {
	sha = strings.ToLower(sha)
	if !sha40Re.MatchString(sha) {
		return "", false
	}
	return sha, true
}

// DirectEvent：这种事件触发的任务能不能直连（提交确定就在登记的那个仓库里）。
func DirectEvent(event string) bool {
	switch event {
	case "push", "workflow_dispatch", "schedule":
		return true
	}
	return false
}

// Repo：仓库登记表里与源码直连有关的几项。Supported / Method / ArchiveURLPrefix / GitURL 是接入层对
// 「这个仓库能不能直连」的回答，照它说的记下来的。
type Repo struct {
	Provider         string
	Visibility       string // public / private；空 = 还不知道
	Supported        bool   // 接入层说这个仓库能不能直连
	Method           string // archive / git
	ArchiveURLPrefix string // 归档方式的地址前缀，以 / 结尾（如 https://codeload.github.com/<所有者>/<仓库>/tar.gz/）
	GitURL           string // git 方式的仓库地址（如 https://atomgit.com/<所有者>/<仓库>.git）
}

// Input：决策要用的全部输入。
type Input struct {
	Enabled      bool // 总开关
	GroupEnabled bool // 工位组的开关
	WorkerMinor  int  // 工位讲的协议次版本（10 / 11 / 12 / 13）
	Event        string
	SHA          string // job.source.sha
	Repo         Repo
}

// Decision：给工位的取法。
type Decision struct {
	Provider   string
	Visibility string // public / private
	Method     string // archive / git
	URL        string // 公开仓库的完整地址；私有仓库为空（工位换限时地址）
}

// Decide：这些条件下这条任务应不应该直连；不应该返回 nil。
func Decide(in Input) *Decision {
	if !in.Enabled || !in.GroupEnabled || in.WorkerMinor < WorkerProtocolMinor || !DirectEvent(in.Event) {
		return nil
	}
	repo := in.Repo
	if repo.Visibility != VisibilityPublic && repo.Visibility != VisibilityPrivate {
		return nil // 未知当作不能直连
	}
	if !repo.Supported {
		return nil
	}
	sha, ok := FullSHA(in.SHA)
	if !ok {
		return nil
	}
	d := &Decision{Provider: repo.Provider, Visibility: repo.Visibility, Method: repo.Method}
	if repo.Visibility == VisibilityPrivate {
		// 私有仓库只有归档一种取法（地址带着限时的凭据，由工位经 source-ticket 换）；接入层要是答了别的取法，
		// 工位没有地址可取，按转发处理
		if repo.Method != MethodArchive {
			return nil
		}
		return d
	}
	switch repo.Method {
	case MethodArchive:
		d.URL = strings.TrimSuffix(repo.ArchiveURLPrefix, "/") + "/" + sha
	case MethodGit:
		d.URL = repo.GitURL
	default:
		return nil
	}
	if !URLAllowed(d.URL) {
		return nil // 地址不在工位的允许名单里：给了工位也取不了，不如按转发处理
	}
	return d
}

// ClaimSource：认领应答里给工位的 source 对象（协议 1.2）：
//
//	{"mode": "direct", "provider": …, "method": …, "url": …, "fallback": "relay"}
//
// url 只在公开仓库时才有；fallback 一律是 relay（取不到就退回控制面转发，最坏退化成 1.1 的行为）。
func (d *Decision) ClaimSource() *py.OD {
	if d == nil {
		return nil
	}
	out := py.NewOD("mode", ModeDirect, "provider", d.Provider, "method", d.Method)
	if d.URL != "" {
		out.Set("url", d.URL)
	}
	return out.Set("fallback", FallbackRelay)
}
