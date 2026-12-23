package ingress

// HTTP 入口。不光是七条路由各自的正常答复，
// 连路由没匹配上、方法不对、路径差一个斜杠这些由框架代答的情形也按下面的规矩来：
//
//   - 路径对、方法不对 → 405 + Allow（FastAPI 的 GET 路由不附带 HEAD）；
//   - 路径差一个斜杠（多了或少了）、补齐后有路由 → 307 到补齐后的地址（带查询串）；
//   - 都不是 → 404 {"detail":"Not Found"}；
//   - 处理中抛出没预料的错 → 500 纯文本 Internal Server Error。
//
// 七条路由：
//   - POST /webhook/{source}：验签 → 落库 → 立刻 2xx。解析、取 workflow、建 run 在后台循环里做
//     （发送方一般等不了几秒；处理失败由接入层自己按退避重试，不指望发送方重投）。source 是托管平台
//     （atomgit / github，哪个启用着看配置）：事件名、投递编号、验签的请求头按平台各读各的，落下的那一行记着平台。
//   - GET  /healthz
//   - 管理端点（控制面服务令牌）：手动触发 / 投递账本 / run 回写台账 / 重放投递。
//
// 另有一条（多仓接入）：POST /webhook/{source}/{密钥编号}——每个仓库用自己的密钥，
// 验签密钥按编号向控制面取，见 webhookByKey。
//
// 另有两条管理端点（手动触发入口）：GET /v1/repos/workflows（取仓库里的工作流文件）、
// POST /v1/deliveries/{投递编号}/rerun（用原投递重新触发）。鉴权与其余管理端点相同（控制面服务令牌）；
// 这两条不在真值表里，所以是先鉴权、后读请求体 / 查询串。
//
// 还有一条：GET /v1/repos/archive——按提交取源码包，成功的应答不是 JSON 而是一个 tar.gz 流，
// 见 archive.go。
//
// 还有两条（源码直连，见 source_direct.go）：POST /v1/repos/source-direct（这个仓库能不能让工位
// 直接向托管平台取源码）、POST /v1/repos/source-ticket（为 GitHub 的私有仓库换一个限时下载地址）。鉴权与其余管理
// 端点相同，同样先验令牌、后读请求体，请求体有上限。
//
// 请求体的两条规矩（有意不照 FastAPI）：
//   - 管理端点一律先验令牌，后读请求体 / 校验查询参数（POST /v1/dispatch 与 GET /v1/deliveries、GET /v1/runs 在内）；
//     真值表里对应的两条见 goOnlyTruth。
//   - 每条会读请求体的路由都有上限，超限回 413（见 readBoundedBody）。
//
// 出错时的响应体沿用 FastAPI 的形状（{"detail": …}；请求体校验失败是 422 + 问题清单），
// 调用方与冒烟脚本按同一种形状解析。

import (
	"context"
	"crypto/hmac"
	"crypto/sha1"
	"encoding/hex"
	"errors"
	"fmt"
	"io"
	"math/big"
	"net"
	"net/http"
	"os"
	"regexp"
	"strconv"
	"strings"
	"sync"
	"time"
	"unicode/utf8"

	"github.com/OpenHarmonyPCDeveloper/ohpcd-kernel/control/domain"
	"github.com/OpenHarmonyPCDeveloper/ohpcd-kernel/starlette"
	"github.com/OpenHarmonyPCDeveloper/ohpcd-runner/pkg/logx"
)

// 接入层认的 webhook 来源（地址 /webhook/ 后面那一段）：atomgit、github。哪个启用着看配置（Config.SourceEnabled）——
// 本地目录模式下两个都启用；atomgit 模式下 github 要配了令牌（或显式配置）才有。没启用的来源那个地址回 404。

const (
	forgeTimeout   = 15 * time.Second
	controlTimeout = 20 * time.Second
)

// Runtime：一个进程一份：配置、小库、托管平台适配器、控制面客户端、每仓 webhook 密钥的缓存、引擎、后台循环。
type Runtime struct {
	cfg     *Config
	log     *logx.Logger
	red     *logx.Redactor
	store   *Store
	forge   Forge // 配置里那一个平台（atomgit 模式：AtomGit，外面按仓库取令牌包了一层，见 forge_token.go；local 模式：本地目录）
	github  Forge // GitHub 的适配器（atomgit 模式且 GitHub 来源启用时才有；nil = 没有这个平台）。外面同样按仓库取令牌包了一层
	control ControlAPI
	keys    *keyCache
	engine  *Engine

	tasks   sync.WaitGroup
	handler http.Handler
}

func NewRuntime(cfg *Config) (*Runtime, error) {
	return NewRuntimeLoggingTo(cfg, os.Stderr)
}

// NewRuntimeLoggingTo：与 NewRuntime 相同，日志写到 logs（NewRuntime 写标准错误）。main 把接入层子命令的
// 日志出口交进来，测试里能读回启动告警。
func NewRuntimeLoggingTo(cfg *Config, logs io.Writer) (*Runtime, error) {
	// 日志里的密钥一律遮蔽：控制面令牌 / webhook 密钥 / 托管平台令牌
	red := logx.NewRedactor()
	red.Add(cfg.ControlToken, cfg.AtomgitToken, cfg.GitHubToken)
	red.Add(cfg.Secrets...)
	level, ok := logx.ParseLevel(cfg.LogLevel)
	if !ok {
		level = logx.Info
	}
	log := logx.New(logs, level, red)
	// 账本里不带平台的行都算配置的缺省平台
	store, err := OpenStore(cfg.DBPath, cfg.RepoProvider)
	if err != nil {
		return nil, err
	}
	control := NewControlClient(cfg.ControlBaseURL, cfg.ControlToken, controlTimeout)
	var forge Forge
	if cfg.ForgeMode == "local" {
		forge = NewLocalForge(orString(cfg.LocalRoot, "."), cfg.LocalWriters)
	} else {
		atom := NewAtomGitForge(cfg.AtomgitAPIBase, cfg.AtomgitToken, forgeTimeout)
		atom.archiveBase = cfg.GitBaseURL
		if cfg.ArchiveCacheDir != "" && cfg.ArchiveCacheMaxMB > 0 {
			// 按提交取源码包的缓存（见 archive.go）：目录与上限任何一个关着（空 / 0）就不缓存
			atom.archiveCache = newArchiveCache(cfg.ArchiveCacheDir, int64(cfg.ArchiveCacheMaxMB)<<20, log)
		}
		// 处理某个仓库的请求时用这个仓库自己的访问令牌（ADR-009，见 forge_token.go）；配置里那一枚只是兜底
		forge = newPerRepoForge(atom, SourceAtomGit, func(token string) Forge { return atom.withToken(token) }, control, red, log)
	}
	rt := &Runtime{
		cfg: cfg, log: log, red: red, store: store, forge: forge, control: control,
		keys:   newKeyCache(control),
		engine: NewEngine(cfg, store, forge, control, log),
	}
	// GitHub 来源：仓库在 GitHub 上，工作流文件 / 源码包 / 评论都走 GitHub 的接口。本地目录模式下不需要——
	// 两个平台的仓库都是本地目录，GitHub 的投递也由本地目录适配器处理。
	if cfg.ForgeMode != "local" && cfg.SourceEnabled(SourceGitHub) {
		gh := NewGitHubForge(cfg.GitHubAPIBase, cfg.GitHubToken, forgeTimeout)
		gh.archiveBase = cfg.GitHubGitBaseURL
		if cfg.ArchiveCacheDir != "" && cfg.ArchiveCacheMaxMB > 0 {
			// 缓存目录与 AtomGit 的分开：缓存键只有仓库 + 提交号，不带平台
			gh.archiveCache = newArchiveCache(cfg.ArchiveCacheDir+"-github", int64(cfg.ArchiveCacheMaxMB)<<20, log)
		}
		// 与 AtomGit 相同：处理某个仓库的请求时用这个仓库自己的 GitHub 访问令牌（ADR-009）；配置里那一枚只是兜底
		githubForge := newPerRepoForge(gh, SourceGitHub, func(token string) Forge { return gh.withToken(token) }, control, red, log)
		rt.github = githubForge
		rt.engine.github = githubForge
	}
	rt.handler = rt.buildHandler()
	// 控制面不在本机、用的却是明文 http（配置里由 OHPCD_WEBHOOK_ALLOW_INSECURE_HTTP=1 放行了）：每次启动提醒一次——
	// 这条连接上的服务令牌与任务内容都没有加密。
	if cfg.InsecureHTTP {
		log.Warn("控制面不在本机，却用着明文 http：接入层调用控制面用的服务令牌与任务内容在网络上不加密",
			"reason", "由 OHPCD_WEBHOOK_ALLOW_INSECURE_HTTP=1 放行")
	}
	return rt, nil
}

// forgeFor：某个平台上的仓库用哪个适配器。本地目录模式下都是同一个；否则 GitHub 来源启用着时 GitHub 的仓库
// 走 GitHub 的适配器，其余（含没带平台的）走配置里那一个（AtomGit）。
func (r *Runtime) forgeFor(provider string) Forge {
	if providerOf(provider) == SourceGitHub && r.github != nil {
		return r.github
	}
	return r.forge
}

// enabledSources：启用着的 webhook 来源，按字母序（日志用）。
func (r *Runtime) enabledSources() string {
	names := []string{}
	for _, s := range []string{SourceAtomGit, SourceGitHub} {
		if r.cfg.SourceEnabled(s) {
			names = append(names, s)
		}
	}
	return strings.Join(names, ",")
}

func orString(s, def string) string {
	if s == "" {
		return def
	}
	return s
}

// Handler：HTTP 路由（不含后台循环）。
func (r *Runtime) Handler() http.Handler { return r.handler }

// Start：起后台循环（配置里关着就不起）。
func (r *Runtime) Start(ctx context.Context) {
	reconciling := r.cfg.ReconcileEnabled && r.engine.canReconcile()
	if r.cfg.LoopsEnabled {
		r.tasks.Add(2)
		// 投递处理：有新投递就被叫醒（engine.wake），兜底每 PollIntervalSeconds 一轮（重试到期的、别的途径落账本的）。
		// 结果回写：run 的状态变了要等下一轮才写回平台，这一轮的间隔就是「构建结束到评论更新」的等待，缺省 1 秒
		go r.loopWoken(ctx, "投递处理", r.cfg.PollIntervalSeconds, r.engine.wake, r.engine.ProcessDue)
		go r.loop(ctx, "结果回写", r.cfg.WritebackIntervalSeconds, r.engine.WritebackDue)
		if r.cfg.SchedulerEnabled {
			// 定时触发按自己的节奏对表（缺省每分钟一次，见 schedule.go）
			r.tasks.Add(1)
			go r.loop(ctx, "定时触发", r.cfg.SchedulerScanSeconds, r.engine.ScheduleDue)
		}
		if reconciling {
			// 漏事件对账（缺省每 15 分钟一轮，见 reconcile.go）。本地目录模式没有事件可漏，不起这个循环
			r.tasks.Add(1)
			go r.loop(ctx, "漏事件对账", r.cfg.ReconcileSeconds, r.reconcileStep)
		}
	}
	r.log.Info("接入层启动", "forge", r.cfg.ForgeMode, "sources", r.enabledSources(), "loops", r.cfg.LoopsEnabled,
		"scheduler", r.cfg.LoopsEnabled && r.cfg.SchedulerEnabled, "reconcile", r.cfg.LoopsEnabled && reconciling,
		"process_interval_sec", r.cfg.PollIntervalSeconds, "writeback_interval_sec", r.cfg.WritebackIntervalSeconds)
}

// reconcileStep：对账循环的一步。返回这一轮补建了多少条事件（交给投递处理循环去建 run）。
func (r *Runtime) reconcileStep(ctx context.Context) int {
	return r.engine.ReconcileDue(ctx).synthesized()
}

// Stop：等循环退出、关连接、关小库。两个适配器各关各的（GitHub 那个没启用时是空的）。
func (r *Runtime) Stop() {
	r.tasks.Wait()
	_ = r.forge.Close()
	if r.github != nil {
		_ = r.github.Close()
	}
	_ = r.control.Close()
	_ = r.store.Close()
}

// loop：循环不能因为一次意外就停。每跑完一轮等 interval 秒再跑下一轮。
func (r *Runtime) loop(ctx context.Context, name string, interval float64, step func(context.Context) int) {
	defer r.tasks.Done()
	for {
		if ctx.Err() != nil {
			return
		}
		func() {
			defer func() {
				if p := recover(); p != nil {
					r.log.Error(name+" 循环出错", "panic", fmt.Sprint(p))
				}
			}()
			step(ctx)
		}()
		select {
		case <-ctx.Done():
			return
		case <-time.After(time.Duration(interval * float64(time.Second))):
		}
	}
}

// loopWoken：同 loop，另外还会被 wake 叫醒——叫醒了不等 interval，立刻跑下一轮。循环正忙着时来的叫醒留到
// 手头这一轮跑完（wake 的容量是 1：连着叫几回也只多跑一轮）。
func (r *Runtime) loopWoken(ctx context.Context, name string, interval float64, wake <-chan struct{}, step func(context.Context) int) {
	defer r.tasks.Done()
	for {
		if ctx.Err() != nil {
			return
		}
		func() {
			defer func() {
				if p := recover(); p != nil {
					r.log.Error(name+" 循环出错", "panic", fmt.Sprint(p))
				}
			}()
			step(ctx)
		}()
		timer := time.NewTimer(time.Duration(interval * float64(time.Second)))
		select {
		case <-ctx.Done():
			timer.Stop()
			return
		case <-wake:
			timer.Stop()
		case <-timer.C:
		}
	}
}

// ── 路由 ──────────────────────────────────────────────────────

// route：一条路由（顺序同 FastAPI 里的注册顺序）。re 是 Starlette 那条 path_regex 的 Go 版；
// fn 收到的 args 是路径参数（已解码）。
type route struct {
	method string
	re     *regexp.Regexp
	fn     func(*Runtime, http.ResponseWriter, *http.Request, []string)
}

var routes = []*route{
	{"POST", regexp.MustCompile(`^/webhook/([^/]+)$`), (*Runtime).webhook},
	{"POST", regexp.MustCompile(`^/webhook/([^/]+)/([^/]+)$`), (*Runtime).webhookByKey},
	{"GET", regexp.MustCompile(`^/healthz$`), (*Runtime).healthz},
	{"POST", regexp.MustCompile(`^/v1/dispatch$`), (*Runtime).dispatch},
	{"GET", regexp.MustCompile(`^/v1/deliveries$`), (*Runtime).deliveries},
	{"GET", regexp.MustCompile(`^/v1/runs$`), (*Runtime).runs},
	{"POST", regexp.MustCompile(`^/v1/deliveries/([^/]+)/replay$`), (*Runtime).replay},
	{"POST", regexp.MustCompile(`^/v1/runs/([^/]+)/sync$`), (*Runtime).syncRun},
	{"GET", regexp.MustCompile(`^/v1/repos/workflows$`), (*Runtime).repoWorkflows},
	{"GET", regexp.MustCompile(`^/v1/repos/archive$`), (*Runtime).repoArchive},
	{"POST", regexp.MustCompile(`^/v1/repos/source-direct$`), (*Runtime).repoSourceDirect},
	{"POST", regexp.MustCompile(`^/v1/repos/source-ticket$`), (*Runtime).repoSourceTicket},
	{"POST", regexp.MustCompile(`^/v1/deliveries/([^/]+)/rerun$`), (*Runtime).rerun},
	{"GET", regexp.MustCompile(`^/v1/reconcile$`), (*Runtime).reconcileStatus},
	{"POST", regexp.MustCompile(`^/v1/reconcile$`), (*Runtime).reconcileNow},
}

// match：路径对不对。Python 正则的 $ 也匹配串尾那一个换行之前，Go 的不认——先按原路径匹配，
// 不中再把串尾的那一个换行去掉试一次（带路径参数的路由第一次就能配上，参数里带着那个换行）。
func (rt *route) match(path string) ([]string, bool) {
	if m := rt.re.FindStringSubmatch(path); m != nil {
		return m[1:], true
	}
	if strings.HasSuffix(path, "\n") {
		if m := rt.re.FindStringSubmatch(path[:len(path)-1]); m != nil {
			return m[1:], true
		}
	}
	return nil, false
}

func (r *Runtime) buildHandler() http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, req *http.Request) {
		tw := &trackingWriter{ResponseWriter: w}
		defer func() {
			p := recover()
			if p == nil {
				return
			}
			// 读请求体时对端断了：net/http 的规矩是原样抛回去，它来关连接，不回 500 也不记日志
			if err, ok := p.(error); ok && err == http.ErrAbortHandler {
				panic(p)
			}
			r.log.Error("HTTP 处理时出了没预料的错", "path", req.URL.Path, "panic", fmt.Sprint(p))
			// 头可能已经写出去了：写不进去就只能断连接，客户端看到的是截断
			if tw.wrote {
				panic(p)
			}
			w.Header().Del("Content-Type")
			writePlain(w, http.StatusInternalServerError, "Internal Server Error")
		}()
		r.serveHTTP(tw, req)
		// 处理器没读完的请求体（没带令牌就被拒的、超限没读的……），net/http 在处理器返回之后会替它读掉——最多再读
		// 256 KiB，想等它发完，好让这条连接接着复用。客户端发完请求头就不再发了，这一读就没有尽头：请求头已经收到，
		// ReadHeaderTimeout 管不到它。给这一步限个时（bodyDrainGrace）：过了时限这条连接直接关，不复用。
		_ = http.NewResponseController(w).SetReadDeadline(time.Now().Add(bodyDrainGrace))
	})
}

// trackingWriter：记一下响应有没有开始写——处理到一半 panic 时，写过的只能断连接，没写的补一个 500。
type trackingWriter struct {
	http.ResponseWriter
	wrote bool
}

func (t *trackingWriter) WriteHeader(code int) {
	t.wrote = true
	t.ResponseWriter.WriteHeader(code)
}

func (t *trackingWriter) Write(p []byte) (int, error) {
	t.wrote = true
	return t.ResponseWriter.Write(p)
}

func (t *trackingWriter) Unwrap() http.ResponseWriter { return t.ResponseWriter }

// serveHTTP：Starlette Router.app 的规矩——第一个路径和方法都对的路由处理；只有路径对的记下第一个，
// 都没对上的回 405；再没有就试试补一个 / 去掉一个 / 的路径（任一路由在那种路径上对得上就 307 过去）；
// 还没有就 404。
func (r *Runtime) serveHTTP(w http.ResponseWriter, req *http.Request) {
	path := req.URL.Path
	var partial *route
	for _, rt := range routes {
		args, ok := rt.match(path)
		if !ok {
			continue
		}
		if rt.method == req.Method {
			rt.fn(r, w, req, args)
			return
		}
		if partial == nil {
			partial = rt
		}
	}
	if partial != nil {
		w.Header().Set("Allow", partial.method)
		writeError(w, http.StatusMethodNotAllowed, "Method Not Allowed")
		return
	}
	if path != "/" {
		alt := path + "/"
		if strings.HasSuffix(path, "/") {
			alt = strings.TrimRight(path, "/")
		}
		for _, rt := range routes {
			if _, ok := rt.match(alt); ok { // 路径对、方法不对也算（Starlette 这里只看路径）
				w.Header().Set("Location", starlette.RedirectLocation(req, alt))
				w.Header().Set("Content-Length", "0") // RedirectResponse 自己写了这个头；HEAD 请求 net/http 不会代写
				w.WriteHeader(http.StatusTemporaryRedirect)
				return
			}
		}
	}
	writeError(w, http.StatusNotFound, "Not Found")
}

// ── 响应 ──────────────────────────────────────────────────────

// writeJSON：Starlette 的 JSONResponse——json.dumps(ensure_ascii=False, allow_nan=False, separators=(",", ":"))
// 再 encode("utf-8")。两步都可能失败（NaN / Inf 是 ValueError，孤立代理字符是 UnicodeEncodeError），
// 两步失败时这里 panic 出去交给顶层，回 500。
func writeJSON(w http.ResponseWriter, status int, v any) {
	text, err := pyDumps(v)
	if err != nil {
		panic(err)
	}
	if err := encodeUTF8(text); err != nil {
		panic(err)
	}
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	_, _ = io.WriteString(w, text)
}

func writeError(w http.ResponseWriter, status int, detail string) {
	writeJSON(w, status, newOD("detail", detail))
}

// writePlain：PlainTextResponse。
func writePlain(w http.ResponseWriter, status int, text string) {
	w.Header().Set("Content-Type", "text/plain; charset=utf-8")
	w.WriteHeader(status)
	_, _ = io.WriteString(w, text)
}

// 解析请求体时的嵌套上限。两条路由各按经 uvicorn + 真应用实测的数：
//
//	webhook 路由      处理函数里 json.loads(raw)：9992 层能过，9993 层起 RecursionError → 500
//	/v1/dispatch      FastAPI 读请求体：新连接上 9991 层能过，9992 层起 → 400「解析请求体出错」
//	                  （沿用已有连接时是 9992 层能过；差这一层，按新连接上的数）
const (
	webhookBodyDepth  = 9992
	dispatchBodyDepth = 9991
)

// problem：请求校验失败的一条（pydantic 的形状；键序同 FastAPI 的输出）。
type problem struct {
	Type  string `json:"type"`
	Loc   []any  `json:"loc"`
	Msg   string `json:"msg"`
	Input any    `json:"input"`
	Ctx   any    `json:"ctx,omitempty"`
}

func writeProblems(w http.ResponseWriter, problems []problem) {
	// 回显的 input 嵌套到 974 层就
	// 撞上递归上限，没人接，回 500（数组与
	// 对象一样：973 层还是 422，974 层起是 500）。
	for _, p := range problems {
		if nestingDepth(p.Input) > echoDepthLimit {
			panic(&internalError{Kind: "RecursionError", Msg: "maximum recursion depth exceeded"})
		}
	}
	writeJSON(w, http.StatusUnprocessableEntity, newOD("detail", problems))
}

// echoDepthLimit：422 里回显的 input 最多能嵌套多少层（见 writeProblems）。
const echoDepthLimit = 973

// nestingDepth：值里容器（数组 / 对象）嵌套的最深层数；不是容器的值是 0。
func nestingDepth(v any) int {
	switch x := v.(type) {
	case []any:
		max := 0
		for _, item := range x {
			if d := nestingDepth(item); d > max {
				max = d
			}
		}
		return max + 1
	case *od:
		max := 0
		for _, k := range x.Keys {
			if d := nestingDepth(x.Vals[k]); d > max {
				max = d
			}
		}
		return max + 1
	case map[string]any:
		max := 0
		for _, item := range x {
			if d := nestingDepth(item); d > max {
				max = d
			}
		}
		return max + 1
	}
	return 0
}

// ── webhook ────────────────────────────────────────────────

// webhook：POST /webhook/{source}——实例级密钥的投递地址（密钥在接入层自己的配置里）。
// source 是托管平台（atomgit / github）：没启用的来源 404；验签按这个平台的请求头（AtomGit 两个都要，GitHub 只看
// X-Hub-Signature-256）；落账本时这一行记着平台，后面的解析、取 workflow、建 run、回写都按它走。
func (r *Runtime) webhook(w http.ResponseWriter, req *http.Request, args []string) {
	source := args[0]
	if !r.cfg.SourceEnabled(source) {
		writeError(w, http.StatusNotFound, "unknown webhook source")
		return
	}
	// 验签是对原始字节算的，所以请求体只能先读后验：能做的是读之前就限好大小（readBoundedBody）
	raw, ok := r.readBoundedBody(w, req, r.webhookBodyLimit())
	if !ok {
		return
	}
	// 验签用原始字节（JSON 重新序列化会变）
	if !VerifySource(source, raw, req.Header, r.cfg.Secrets) {
		r.log.Warn("webhook 验签失败", "source", source, "bytes", len(raw))
		writeError(w, http.StatusForbidden, "invalid signature or token")
		return
	}
	payload, ok := r.decodeWebhookPayload(w, raw)
	if !ok {
		return
	}
	// 实例级密钥所有仓库共用，载荷里写的是哪个仓库就是哪个仓库：落账本前先认出来（查重按「仓库 + 投递编号」，见
	// acceptDelivery）。认不出仓库的载荷给空串
	r.acceptDelivery(w, req, source, repoNameOf(source, payload), raw)
}

// webhookByKey：POST /webhook/{source}/{密钥编号}——每个仓库用自己的密钥的投递地址（多仓接入）。
// 处理线同实例级密钥的地址（验签 → 落库 → 立刻 2xx），不同的四处：
//   - 验签密钥按编号向控制面取。取不到（编号不对 / 已吊销）→ 403；控制面连不上或查询超出限速 → 503。
//     实例级密钥在这个地址上不算——不然地址里带不带编号只是装饰；
//   - 仓库停用 / 租期到期 → 403（按控制面答的状态，最迟 30 秒生效）。对外与「没有这把密钥」是同一句回答
//     （unknown webhook key），具体原因只进日志；
//   - 载荷里的仓库必须就是这把密钥所属的仓库，否则 403——不然拿 A 仓库的密钥就能往 B 仓库的账本里塞投递；
//   - 以上几步都不读请求体。
func (r *Runtime) webhookByKey(w http.ResponseWriter, req *http.Request, args []string) {
	source, keyID := args[0], args[1]
	if !r.cfg.SourceEnabled(source) {
		writeError(w, http.StatusNotFound, "unknown webhook source")
		return
	}
	// 编号不是 UUID 的不问控制面（缓存那一层也拦，这里先判是为了不让它依赖缓存装没装）
	if _, ok := normalizeKeyID(keyID); !ok {
		r.log.Warn("webhook 被拒：密钥不可用", "source", source, "reason", "unknown webhook key")
		writeError(w, http.StatusForbidden, "unknown webhook key")
		return
	}
	if r.keys == nil {
		keyUnavailable(w)
		return
	}
	// 限速除了全进程的那道，还按这个请求的来源地址各算一道（来源地址怎么认见 clientAddr）
	addr := clientAddr(req)
	key, err := r.keys.LookupWebhookKeyFrom(req.Context(), keyID, addr)
	if err != nil {
		if errors.Is(err, errLookupLimited) {
			r.log.Warn("webhook 密钥查询超出限速", "source", source, "client", addr)
		} else {
			r.log.Error("取 webhook 密钥失败", "source", source, "error", logError(err))
		}
		keyUnavailable(w)
		return
	}
	if reason := keyRefusal(key, source); reason != "" {
		// 对外一律按「没有这把密钥」回答，不说出是仓库停用、到期，还是控制面的应答里没有密钥明文：这条地址不带凭证
		// 就能打，回答里带着原因，等于谁都能来打听一个仓库现在的状态。原因只进日志（编号不是凭证，可以记）
		refusedID := keyID
		if key != nil {
			refusedID = key.KeyID
		}
		r.log.Warn("webhook 被拒：密钥不可用", "source", source, "key_id", refusedID, "reason", reason)
		writeError(w, http.StatusForbidden, "unknown webhook key")
		return
	}
	// 取到的密钥明文不许进日志。地址里的编号可以记：它不是凭证，有它也签不出签名
	if r.red != nil {
		r.red.Add(key.Secret)
	}
	raw, ok := r.readBoundedBody(w, req, r.webhookBodyLimit())
	if !ok {
		return
	}
	if !VerifySource(source, raw, req.Header, []string{key.Secret}) {
		r.log.Warn("webhook 验签失败", "source", source, "bytes", len(raw))
		writeError(w, http.StatusForbidden, "invalid signature or token")
		return
	}
	payload, ok := r.decodeWebhookPayload(w, raw)
	if !ok {
		return
	}
	// 与归一化读同一个字段（repoNameOf）：读的字段不同的话，载荷里写两个仓库就能拿 A 的密钥给 B 塞投递
	if payload == nil || strings.ToLower(repoNameOf(source, payload)) != key.FullName {
		// 载荷里的仓库名不进日志（发送方给的，写什么都行）；对的是哪把密钥，记编号就够
		r.log.Warn("webhook 被拒：仓库与密钥不符", "source", source, "key_id", key.KeyID)
		writeError(w, http.StatusForbidden, "repository does not match this key")
		return
	}
	r.acceptDelivery(w, req, source, key.FullName, raw, "key_id", key.KeyID, "repo", key.FullName)
}

// webhookBodyLimit：两条 webhook 路由（/webhook/{source}、/webhook/{source}/{密钥编号}）的请求体上限——配置的
// OHPCD_WEBHOOK_MAX_BODY_BYTES（缺省 1 MiB，可配 1 KiB–16 MiB）。
func (r *Runtime) webhookBodyLimit() int64 { return int64(r.cfg.MaxBodyBytes) }

// ── 请求体上限 ────────────────────────────────────────────────

// 管理端点的请求体上限，按路由定。数字的依据写在每一项上；webhook 的上限见 webhookBodyLimit。
const (
	// maxDispatchBodyBytes：POST /v1/dispatch 的请求体上限。调用方是控制面的手动触发（本仓库 internal/ciapi 的
	// schemas_dispatch.go）：inputs 最多 64 项（MaxDispatchInputs），每项的值最多 4096 字符（MaxInputValueChars）；
	// 一个字符在 UTF-8 里最多 4 字节，64 × 4096 × 4 ≈ 1.06 MiB，再加其余六个字段（各不超过 200 字符）。
	// 取 2 MiB：按调用方的规矩能发出来的最大请求也不会被它挡下，还留着一倍余量。这条路由先验令牌、后读请求体，
	// 所以这道上限是兜底，不是防没带令牌的请求。
	maxDispatchBodyBytes int64 = 2 << 20

	// maxRerunBodyBytes：POST /v1/deliveries/{投递编号}/rerun 的请求体上限。请求体可省略；认三个可选的键
	// （actor / workflow / rerun_of），各是不超过 200 字符的字符串或 null，合计不到 3 KiB。取 64 KiB。
	maxRerunBodyBytes int64 = 64 << 10
)

var (
	// bodyReadTimeout：读一个请求体的时限，从处理器开始读请求体那一刻算起（见 readBoundedBody）。webhook 的上限
	// 最大可配到 16 MiB（OHPCD_WEBHOOK_MAX_BODY_BYTES），60 秒内发完只要求 2 Mbit/s 以上；缺省的 1 MiB 只要求
	// 140 kbit/s。请求体只取决于发送方发得多快——本服务读它的时候不等任何别的东西（按密钥取 webhook 密钥的
	// 那一步在读请求体之前就做完了），所以过了这个时限还没发完的不是合法的慢速上传，而是想占着连接的客户端。
	// 服务一级的 ReadTimeout 不设：它是从收到请求头算起、把处理器前面的步骤也算进去的整段时间（见 cmd/ohpcd-scheduler
	// 的 newIngressServer）。var 而不是 const：测试里调小它。
	bodyReadTimeout = 60 * time.Second

	// bodyDrainGrace：处理器返回之后，net/http 替它读掉没读完的请求体时最多再等多久（见 buildHandler）。能走到这一步
	// 的都是处理器没要这个请求体的情形（没带令牌、验签没过、超限……），应答已经写出去了，再等下去对谁都没有好处：
	// 取 5 秒，留出让已经在路上的那一段发完的余量。var 而不是 const：测试里调小它。
	bodyDrainGrace = 5 * time.Second
)

// readBoundedBody：把请求体读进来，最多 max 字节。→ (原始字节, 是否继续)；没继续的已经回过 413。
//
// 上限在 io.ReadAll 分配内存之前就生效：
//   - 先看申报的长度（Content-Length）：超限的连接一个字节都不读（读完再判等于先替对方把内存占了）；
//   - 没申报、或申报得不实的，由 http.MaxBytesReader 边读边限——最多读到「上限 + 1」字节就停，
//     io.ReadAll 手里的永远只有这么多。
//
// 超限一律回 413 {"detail":"body too large"}。
func (r *Runtime) readBoundedBody(w http.ResponseWriter, req *http.Request, max int64) ([]byte, bool) {
	if req.ContentLength > max {
		writeError(w, http.StatusRequestEntityTooLarge, "body too large")
		return nil, false
	}
	// 从这一刻起给读请求体限时（bodyReadTimeout）。包过的 ResponseWriter 不一定支持设置读时限，不支持就照旧不限时
	_ = http.NewResponseController(w).SetReadDeadline(time.Now().Add(bodyReadTimeout))
	raw, err := io.ReadAll(http.MaxBytesReader(rawWriter(w), req.Body, max))
	if err != nil {
		var tooLarge *http.MaxBytesError
		if errors.As(err, &tooLarge) {
			writeError(w, http.StatusRequestEntityTooLarge, "body too large")
			return nil, false
		}
		panic(http.ErrAbortHandler)
	}
	return raw, true
}

// rawWriter：包在 trackingWriter 里的那个 ResponseWriter。http.MaxBytesReader 超限时要靠它——服务端自己的
// ResponseWriter 才带「请求体超限，应答之后关连接」的那一步，包了一层的没有。
func rawWriter(w http.ResponseWriter) http.ResponseWriter {
	if t, ok := w.(*trackingWriter); ok {
		return t.ResponseWriter
	}
	return w
}

// decodeWebhookPayload：验签之后的 JSON 校验。→ (顶层对象, 是否继续)；没继续的已经回过 400。
// 顶层不是对象时给 nil。
func (r *Runtime) decodeWebhookPayload(w http.ResponseWriter, raw []byte) (map[string]any, bool) {
	// JSON 解析失败 → 400；嵌套过深不走这一支，是 500
	decoded, err := decodeJSONLimit(raw, webhookBodyDepth)
	if err != nil {
		if errors.Is(err, errJSONTooDeep) {
			panic(recursionError(err))
		}
		writeError(w, http.StatusBadRequest, "payload is not JSON")
		return nil, false
	}
	payload, _ := decoded.(map[string]any)
	return payload, true
}

// acceptDelivery：验签、校验都过了：落账本、回 2xx。同一条投递重发 = replay（账本里已经有了）。
// 查重按「仓库 + 投递编号」（见 store.go 的 InsertWebhookDelivery）：repo 是这条投递所属的仓库，别的仓库先用过同一个
// 编号不算重发。应答里的 delivery_id 一直是调用方给的那个（没带投递编号时是按内容算出来的那个）。
// extra 是「webhook 收到」那行日志里紧跟着 source 的几个字段。
// 事件名与投递编号按来源读各自的请求头（AtomGit：X-GitCode-Event / X-GitCode-Delivery；GitHub：X-GitHub-Event /
// X-GitHub-Delivery）。落下的这一行带着平台（provider 列），引擎后面全靠它。
func (r *Runtime) acceptDelivery(w http.ResponseWriter, req *http.Request, source, repo string, raw []byte, extra ...any) {
	eventHeader, deliveryHeader := "X-GitCode-Event", "X-GitCode-Delivery"
	if source == SourceGitHub {
		eventHeader, deliveryHeader = GitHubEventHeader, GitHubDeliveryHeader
	}
	header := latin1String(req.Header.Get(eventHeader))
	delivery := latin1String(req.Header.Get(deliveryHeader))
	if delivery == "" {
		// 发送方没带投递 id：按内容指纹去重（同一投递重发 = 同一指纹）。
		// GitHub 的指纹前面带上平台——账本按编号查重，同一个编号不能落在两个平台的行上。
		// 这样算出来的编号同样按「仓库 + 编号」查重
		sum := sha1.Sum(raw)
		delivery = "sha1-" + hex.EncodeToString(sum[:])
		if source == SourceGitHub {
			delivery = SourceGitHub + "-" + delivery
		}
	}
	delivery = CleanDeliveryID(delivery)
	if reservedDeliveryID(delivery) {
		// recon- / schedule- 开头的编号是接入层自己用的（对账补建、定时触发），按内容算得出来。验签过的请求要是能
		// 拿请求头占了这样的编号，那一条补建（那一次定时触发）就落不进账本了
		r.log.Warn("webhook 被拒：投递编号用了保留的前缀", "source", source, "delivery", trunc(delivery, 24))
		writeError(w, http.StatusForbidden, "reserved delivery id")
		return
	}
	// 没撞上别的仓库时账本里就是调用方给的编号；撞上了时这一行落成「平台/仓库:原编号」，记的是账本里实际用的那个
	stored, inserted, err := r.store.InsertWebhookDelivery(DeliveryInsert{
		DeliveryID: delivery, Source: source, EventHeader: header, Provider: source,
		Payload: pyUTF8Replace(raw), // raw.decode("utf-8", errors="replace")
	}, repo)
	if err != nil {
		panic(err)
	}
	if inserted {
		r.engine.nudge() // 新的投递：投递处理循环立刻来处理它，不等下一轮兜底轮询
	}
	fields := append([]any{"source", source}, extra...)
	r.log.Info("webhook 收到", append(fields, "event", header, "delivery", stored, "replay", !inserted)...)
	status := "accepted"
	if !inserted {
		status = "replay"
	}
	writeJSON(w, http.StatusOK, newOD("status", status, "delivery_id", delivery))
}

// healthz：GET /healthz，不需要令牌。本机直接发来的请求得到运行模式与积压的投递数量（部署与核对脚本在服务器上
// 访问 127.0.0.1，正文不变）；别的机器发来的、或经同机反向代理转过来的请求只得到 {"ok":true}——运行模式和积压
// 数量是给运维看的，不对外说。
func (r *Runtime) healthz(w http.ResponseWriter, req *http.Request, _ []string) {
	if !localRequest(req) {
		writeJSON(w, http.StatusOK, newOD("ok", true))
		return
	}
	due, err := r.store.DueDeliveries(nowTS(), 500)
	if err != nil {
		panic(err)
	}
	writeJSON(w, http.StatusOK, newOD("ok", true, "forge", r.cfg.ForgeMode, "pending_deliveries", len(due)))
}

// localRequest：请求是不是本机直接发来的。两个条件：
//   - 对端地址是回环地址（127.0.0.0/8、::1）；
//   - 没带 X-Forwarded-For。这个头是反向代理替远端客户端加上的：同机代理转过来的请求对端地址也是回环的，
//     只看对端地址的话「只回给本机」就形同虚设。本机上的脚本、curl 不带这个头。
func localRequest(req *http.Request) bool {
	host, _, err := net.SplitHostPort(req.RemoteAddr)
	if err != nil || !net.ParseIP(host).IsLoopback() {
		return false
	}
	for _, v := range req.Header.Values("X-Forwarded-For") {
		if strings.TrimSpace(v) != "" {
			return false
		}
	}
	return true
}

// ── 管理端点 ───────────────────────────────────────────────

// requireAdmin：整个 Authorization 头（去首尾空白后）必须正好是 `Bearer <控制面令牌>`，常量时间比对。
// 令牌放在查询参数里不算：鉴权只读请求头。
func (r *Runtime) requireAdmin(w http.ResponseWriter, req *http.Request) bool {
	expected := r.cfg.ControlToken
	given := req.Header.Get("Authorization")
	if expected == "" || given == "" {
		writeError(w, http.StatusUnauthorized, "missing token")
		return false
	}
	if !hmac.Equal([]byte(pyStrip(latin1String(given))), []byte("Bearer "+expected)) {
		writeError(w, http.StatusUnauthorized, "invalid token")
		return false
	}
	return true
}

// dispatchBody：POST /v1/dispatch 的请求体校验完的样子。
type dispatchBody struct {
	repo       string
	ref        string
	workflow   string // 空 = None
	inputs     *od    // 值是字符串或 nil
	actor      string
	deliveryID string // 空 = None
	provider   string // 空 = 没给：按这个仓库在账本里最近一次投递的平台算（见 Engine.providerFor）
}

// readBody：管理端点的请求体 → pydantic 眼里的值（规矩见 parseDispatchBody）。max 是这条路由的请求体上限
// （readBoundedBody）。没继续的已经回过 400 / 413 / 422。调用之前必须先验过令牌。
func (r *Runtime) readBody(w http.ResponseWriter, req *http.Request, max int64) (any, bool) {
	raw, ok := r.readBoundedBody(w, req, max)
	if !ok {
		return nil, false
	}
	body, problems, bad := parseDispatchBody(raw, req.Header.Get("Content-Type"))
	switch {
	case bad != "":
		writeError(w, http.StatusBadRequest, bad)
		return nil, false
	case len(problems) > 0:
		writeProblems(w, problems)
		return nil, false
	}
	return body, true
}

// upstreamCode：上游出错的固定错误码：应答里只带它。按上游是哪一类给：托管平台 forge_error、
// 控制面 control_error、控制面返回里缺键 key_error、本地文件 os_error；都不是（不该出现）时是 upstream_error。
func upstreamCode(err error) string {
	var fe *ForgeError
	var ce *ControlError
	var ke *KeyError
	var oe *OSError
	switch {
	case errors.As(err, &fe):
		return "forge_error"
	case errors.As(err, &ce):
		return "control_error"
	case errors.As(err, &ke):
		return "key_error"
	case errors.As(err, &oe):
		return "os_error"
	}
	return "upstream_error"
}

// logUpstream：上游出错的原文写进服务端日志（原文只进日志，不回给调用方；日志里的密钥照常遮蔽）。
// 调用方交来的 error 字段先经 logError 收过：只留类别和一段简短摘要。
// 日志器没有接上时（测试里直接构造的运行时）什么都不做。
func (r *Runtime) logUpstream(msg string, kv ...any) {
	if r != nil && r.log != nil {
		r.log.Error(msg, kv...)
	}
}

// writeEngineError：引擎返回的错 → 应答。ValueError 是调用方的参数不对（400，文案是接入层自己的参数校验说明）；
// 上游（托管平台 / 控制面 / 本地文件）出错了：502，应答里只带固定的错误码（upstreamCode），上游的原文只写进服务端
// 日志（平台的报错、控制面信封里的错误、本地路径都不回给调用方）；其余是没预料的错，panic 出去
// 交顶层回 500。
func (r *Runtime) writeEngineError(w http.ResponseWriter, err error) {
	var ve *ValueError
	switch {
	case errors.As(err, &ve):
		writeError(w, http.StatusBadRequest, trunc(err.Error(), 300))
	case upstream(err):
		// 原文只进日志，并且只留类别和一段简短摘要（见 logError）：控制面的应答里可能带着接入层不知道的秘密
		r.logUpstream("管理接口：上游出错", "class", classOf(err), "code", upstreamCode(err), "error", logError(err))
		writeError(w, http.StatusBadGateway, upstreamCode(err))
	default:
		panic(err)
	}
}

func (r *Runtime) dispatch(w http.ResponseWriter, req *http.Request, _ []string) {
	// 先鉴权、后读请求体（同 rerun 与其余管理端点）：不带令牌或令牌不对的请求在读请求体之前就被拒绝，拿不到
	// 逐字段的校验明细，也不能让对方按请求体的大小占用内存。
	if !r.requireAdmin(w, req) {
		return
	}
	body, ok := r.readBody(w, req, maxDispatchBodyBytes)
	if !ok {
		return
	}
	parsed, problems := validateDispatch(body)
	if len(problems) > 0 {
		writeProblems(w, problems)
		return
	}
	// ref 的形状校验：不像分支 / 标签 / 提交号的（带 ..、以 - 开头、带空白或控制字符……）在去问
	// 托管平台之前就挡下。规矩用控制面那一份（domain.RefProblem），两边不各写一套。只有空白的 ref 按空串报
	// （「ref 不能为空」，与真值表里记的答复一致）
	shape := parsed.ref
	if pyStrip(shape) == "" {
		shape = ""
	}
	if problem := domain.RefProblemf(&shape); problem != "" {
		writeError(w, http.StatusBadRequest, problem)
		return
	}
	result, err := r.engine.DispatchFor(req.Context(), parsed.provider, parsed.repo, parsed.ref, parsed.workflow, parsed.inputs, parsed.actor, parsed.deliveryID)
	if err != nil {
		r.writeEngineError(w, err)
		return
	}
	writeJSON(w, http.StatusOK, result)
}

// parseDispatchBody：请求体 → pydantic 眼里的值，同 FastAPI 的规矩：
//   - 空体 → nil（校验时报 missing）；
//   - Content-Type 是 JSON → json.loads；JSONDecodeError → 422 的 json_invalid（bad 为空、problems 非空）；
//     其它任何异常（嵌套过深的 RecursionError、坏编码的 UnicodeDecodeError……）→ bad = 400 的那句话；
//   - 别的 Content-Type（包括没带——FastAPI 0.165 起 strict_content_type 缺省为真）→ 原始字节
//     （校验时报 model_attributes_type，input 回显解码后的文字）。
//     字节不是合法 UTF-8 时，回显这一步解码失败 → 500：这里 panic。
func parseDispatchBody(raw []byte, contentType string) (body any, problems []problem, bad string) {
	if len(raw) == 0 {
		return noBody{}, nil, ""
	}
	if contentType != "" && isJSONContentType(latin1String(contentType)) {
		v, err := decodeJSONOrderedLimit(raw, dispatchBodyDepth)
		if err == nil {
			return v, nil, ""
		}
		var je *pyJSONError
		if errors.As(err, &je) {
			return nil, []problem{{
				Type: "json_invalid", Loc: []any{"body", je.Pos}, Msg: "JSON decode error",
				Input: newOD(), Ctx: newOD("error", je.Msg),
			}}, ""
		}
		return nil, nil, "There was an error parsing the body"
	}
	if !utf8.Valid(raw) {
		panic(&internalError{Kind: "UnicodeDecodeError", Msg: "请求体不是合法的 UTF-8（回显到 422 的 input 里时解码失败）"})
	}
	return string(raw), nil, ""
}

// validateDispatch：按 DispatchBody 的字段顺序校验（pydantic 一次报全）：
// repo: str（必填，3–200）→ ref: str = "main"（1–200）→ workflow: str | None = None（≤200）→
// inputs: dict[str, str | None] = {} → actor: str = "manual"（≤200）→ delivery_id: str | None = None（≤200）。
// noBody：没有请求体。与请求体是 JSON 的 null 不一样——前者校验报 missing，后者报 model_attributes_type。
type noBody struct{}

// 请求体不是对象 → model_attributes_type，input 是这个值；没有请求体 → missing（FastAPI 对 None 的请求体报的）。
func validateDispatch(body any) (*dispatchBody, []problem) {
	if _, none := body.(noBody); none {
		return nil, []problem{{Type: "missing", Loc: []any{"body"}, Msg: "Field required", Input: nil}}
	}
	obj, ok := body.(*od)
	if !ok {
		return nil, []problem{{
			Type: "model_attributes_type", Loc: []any{"body"},
			Msg:   "Input should be a valid dictionary or object to extract fields from",
			Input: body,
		}}
	}
	var problems []problem
	out := &dispatchBody{ref: "main", actor: "manual", inputs: newOD()}
	out.repo, problems = strField(problems, obj, "repo", "", true, false, 3, 200)
	out.ref, problems = strField(problems, obj, "ref", "main", false, false, 1, 200)
	out.workflow, problems = strField(problems, obj, "workflow", "", false, true, 0, 200)
	if v, present := obj.Get("inputs"); present { // inputs 不可为 None：给了 null 是 dict_type
		if m, isDict := v.(*od); !isDict {
			problems = append(problems, problem{
				Type: "dict_type", Loc: []any{"body", "inputs"},
				Msg: "Input should be a valid dictionary", Input: v,
			})
		} else {
			for _, k := range m.Keys { // 按请求里的键序逐个报
				checkStrEncodable(k) // 键也是按 str 校验的
				item := m.Vals[k]
				if item == nil {
					out.inputs.Set(k, nil)
					continue
				}
				s, isStr := item.(string)
				if !isStr {
					problems = append(problems, problem{
						Type: "string_type", Loc: []any{"body", "inputs", k},
						Msg: "Input should be a valid string", Input: item,
					})
					continue
				}
				checkStrEncodable(s)
				out.inputs.Set(k, s)
			}
		}
	}
	out.actor, problems = strField(problems, obj, "actor", "manual", false, false, 0, 200)
	out.deliveryID, problems = strField(problems, obj, "delivery_id", "", false, true, 0, 200)
	// provider（排在最后）：str = ""。去空白、转小写后要合规（providerRe）；空白等于没给
	before := len(problems)
	out.provider, problems = strField(problems, obj, "provider", "", false, false, 0, 200)
	out.provider = strings.ToLower(pyStrip(out.provider))
	if len(problems) == before && out.provider != "" && !providerRe.MatchString(out.provider) {
		given, _ := obj.Get("provider")
		problems = append(problems, problem{
			Type: "string_pattern_mismatch", Loc: []any{"body", "provider"},
			Msg:   "String should match pattern '" + providerRe.String() + "'",
			Input: given, Ctx: newOD("pattern", providerRe.String()),
		})
	}
	return out, problems
}

// strField：一个 str 字段的校验。required 的字段缺了报 missing（input 是整个请求体）；有缺省值的缺了用缺省值。
// 给了值得是字符串（nullable 的另收 None）；长度按字符数算，minLen 为 0 表示没有下限。
// 文案里的 character 单复数跟着数走（pydantic）。
func strField(problems []problem, body *od, name, def string, required, nullable bool, minLen, maxLen int) (string, []problem) {
	at := []any{"body", name}
	v, present := body.Get(name)
	switch {
	case !present && required:
		return "", append(problems, problem{Type: "missing", Loc: at, Msg: "Field required", Input: body})
	case !present:
		return def, problems
	case v == nil && nullable:
		return "", problems
	}
	s, isStr := v.(string)
	if !isStr {
		return "", append(problems, problem{Type: "string_type", Loc: at, Msg: "Input should be a valid string", Input: v})
	}
	checkStrEncodable(s)
	if p := strLengthProblem(at, v, s, minLen, maxLen); p != nil {
		return "", append(problems, *p)
	}
	return s, problems
}

// strLengthProblem：str 的长度校验（按字符数；minLen 为 0 表示没有下限），文案里的 character 单复数跟着数走
// （pydantic）。合规返回 nil。
func strLengthProblem(at []any, input any, s string, minLen, maxLen int) *problem {
	if n := pyLen(s); n < minLen {
		return &problem{
			Type: "string_too_short", Loc: at,
			Msg:   fmt.Sprintf("String should have at least %d character%s", minLen, plural(minLen)),
			Input: input, Ctx: newOD("min_length", minLen),
		}
	} else if n > maxLen {
		return &problem{
			Type: "string_too_long", Loc: at,
			Msg:   fmt.Sprintf("String should have at most %d character%s", maxLen, plural(maxLen)),
			Input: input, Ctx: newOD("max_length", maxLen),
		}
	}
	return nil
}

func plural(n int) string {
	if n == 1 {
		return ""
	}
	return "s"
}

// checkStrEncodable：pydantic-core 校验 str 时先把值转成 UTF-8——值里有孤立代理字符就在这一步抛
// UnicodeEncodeError。不是校验错（不在 422 里），而是渲染响应之前就冒出去，成了 500，后面的字段也不再校验。
func checkStrEncodable(s string) {
	if err := encodeUTF8(s); err != nil {
		panic(err)
	}
}

// queryLimit：?limit= 的校验（缺省值与上下限同 FastAPI 的 Query）。键不存在才用缺省值——给了值但解析不了是 int_parsing。
// 量程是任意精度整数的比较，越界的那条 input 是原串。
func queryLimit(w http.ResponseWriter, req *http.Request, def, lo, hi int) (int, bool) {
	raw, present := queryParam(req.URL.RawQuery, "limit")
	if !present {
		return def, true
	}
	at := []any{"query", "limit"}
	n, ok := pyParseInt(raw)
	if !ok {
		writeProblems(w, []problem{{
			Type: "int_parsing", Loc: at,
			Msg: "Input should be a valid integer, unable to parse string as an integer", Input: raw,
		}})
		return 0, false
	}
	if n.Cmp(big.NewInt(int64(lo))) < 0 {
		writeProblems(w, []problem{{
			Type: "greater_than_equal", Loc: at,
			Msg: "Input should be greater than or equal to " + strconv.Itoa(lo), Input: raw, Ctx: newOD("ge", lo),
		}})
		return 0, false
	}
	if n.Cmp(big.NewInt(int64(hi))) > 0 {
		writeProblems(w, []problem{{
			Type: "less_than_equal", Loc: at,
			Msg: "Input should be less than or equal to " + strconv.Itoa(hi), Input: raw, Ctx: newOD("le", hi),
		}})
		return 0, false
	}
	return int(n.Int64()), true
}

func (r *Runtime) deliveries(w http.ResponseWriter, req *http.Request, _ []string) {
	if !r.requireAdmin(w, req) { // 先鉴权、后校验查询参数（同 POST /v1/dispatch）
		return
	}
	limit, ok := queryLimit(w, req, 50, 1, 500)
	if !ok {
		return
	}
	rows, err := r.store.ListDeliveries(limit)
	if err != nil {
		panic(err)
	}
	items := make([]DeliveryItem, 0, len(rows))
	for _, d := range rows {
		items = append(items, d.Item())
	}
	writeJSON(w, http.StatusOK, newOD("items", items))
}

func (r *Runtime) runs(w http.ResponseWriter, req *http.Request, _ []string) {
	if !r.requireAdmin(w, req) { // 先鉴权、后校验查询参数（同 POST /v1/dispatch）
		return
	}
	limit, ok := queryLimit(w, req, 100, 1, 500)
	if !ok {
		return
	}
	items, err := r.store.ListRuns(limit)
	if err != nil {
		panic(err)
	}
	if items == nil {
		items = []*Run{} // 空表是 []，不是 null
	}
	writeJSON(w, http.StatusOK, newOD("items", items))
}

func (r *Runtime) replay(w http.ResponseWriter, req *http.Request, args []string) {
	if !r.requireAdmin(w, req) {
		return
	}
	id := args[0]
	done, err := r.engine.Replay(id)
	if err != nil {
		panic(err)
	}
	if !done {
		writeError(w, http.StatusNotFound, "delivery not found")
		return
	}
	writeJSON(w, http.StatusOK, newOD("replayed", id))
}

// syncRun：立刻回写一条 run（不等轮询）。
func (r *Runtime) syncRun(w http.ResponseWriter, req *http.Request, args []string) {
	if !r.requireAdmin(w, req) {
		return
	}
	id := args[0]
	row, err := r.store.GetRun(id)
	if err != nil {
		panic(err)
	}
	if row == nil || row.Writeback != "pending" {
		writeError(w, http.StatusNotFound, "run not pending")
		return
	}
	r.engine.WritebackOne(req.Context(), row)
	row, err = r.store.GetRun(id)
	if err != nil {
		panic(err)
	}
	if row == nil {
		writeJSON(w, http.StatusOK, newOD())
		return
	}
	writeJSON(w, http.StatusOK, row)
}

// ── 漏事件对账（两条管理端点，见 reconcile.go）──────

// reconcileStatus：GET /v1/reconcile——对账开着没有、多久一轮、最近一轮的结果（还没对过账 last 是 null）。
func (r *Runtime) reconcileStatus(w http.ResponseWriter, req *http.Request, _ []string) {
	if !r.requireAdmin(w, req) {
		return
	}
	writeJSON(w, http.StatusOK, newOD("enabled", r.engine.canReconcile(),
		"interval_seconds", r.cfg.ReconcileSeconds, "last", r.engine.LastReconcile()))
}

// reconcileNow：POST /v1/reconcile——不等下一个间隔，立刻对一轮账，返回这一轮的结果。
// 已经有一轮在跑 → 409（不排队：再等一会儿重试就是了）；对账没启用（或这个部署没有能对账的平台）→ 409；
// 上一轮刚结束不到一分钟 → 429（每轮每个仓库两次平台调用，一轮接一轮地手动触发会挤占 webhook 处理的配额）。
func (r *Runtime) reconcileNow(w http.ResponseWriter, req *http.Request, _ []string) {
	if !r.requireAdmin(w, req) {
		return
	}
	if !r.engine.canReconcile() {
		writeError(w, http.StatusConflict, "reconcile disabled")
		return
	}
	report, err := r.engine.ReconcileNow(req.Context())
	if errors.Is(err, errReconcileTooSoon) {
		writeError(w, http.StatusTooManyRequests, "reconcile ran just now")
		return
	}
	if err != nil {
		writeError(w, http.StatusConflict, "reconcile already running")
		return
	}
	writeJSON(w, http.StatusOK, report)
}

// ── 手动触发入口（两条管理端点）──────────────────

// queryStr：一个查询参数的校验，规矩同 dispatch 请求体里的同名字段（str，按字符数限长）。
// required 的参数没给 → 422 missing；不要求的没给 → 空串。同名参数出现多次时取最后一个（同 Starlette）。
func queryStr(w http.ResponseWriter, req *http.Request, name string, required bool, minLen, maxLen int) (string, bool) {
	raw, present := queryParam(req.URL.RawQuery, name)
	at := []any{"query", name}
	if !present {
		if !required {
			return "", true
		}
		writeProblems(w, []problem{{Type: "missing", Loc: at, Msg: "Field required", Input: nil}})
		return "", false
	}
	if p := strLengthProblem(at, raw, raw, minLen, maxLen); p != nil {
		writeProblems(w, []problem{*p})
		return "", false
	}
	return raw, true
}

// queryProvider：可选的查询参数 provider——仓库在哪个托管平台上。没给 / 空白 → ""（按这个仓库在账本里最近一次投递的
// 平台算，见 Engine.providerFor）。给了就去空白、转小写，要合规（providerRe），否则 422 string_pattern_mismatch。
func queryProvider(w http.ResponseWriter, req *http.Request) (string, bool) {
	raw, present := queryParam(req.URL.RawQuery, "provider")
	if !present || pyStrip(raw) == "" {
		return "", true
	}
	at := []any{"query", "provider"}
	if p := strLengthProblem(at, raw, raw, 0, 200); p != nil {
		writeProblems(w, []problem{*p})
		return "", false
	}
	provider := strings.ToLower(pyStrip(raw))
	if !providerRe.MatchString(provider) {
		writeProblems(w, []problem{{
			Type: "string_pattern_mismatch", Loc: at,
			Msg:   "String should match pattern '" + providerRe.String() + "'",
			Input: raw, Ctx: newOD("pattern", providerRe.String()),
		}})
		return "", false
	}
	return provider, true
}

// repoWorkflows：GET /v1/repos/workflows?repo=<owner/name>&ref=<ref>[&provider=<平台>]——取仓库里的工作流文件（含全文），
// 见 Engine.WorkflowFiles。ref 可以不给（托管平台的默认分支）；provider 可以不给（按账本里这个仓库最近一次投递的平台）。
// 错误：401 鉴权；422 查询参数不合规矩（repo 没给 / 超长、provider 不合规）；400 repo 不是 owner/name、平台没启用、
// 给了的 ref 不像一个 ref（形状规矩同控制面，见 domain.RefProblem）；
// 404 仓库不存在、ref 不存在；502 平台取不到（连不上、拒绝、文件超过上限……）。
func (r *Runtime) repoWorkflows(w http.ResponseWriter, req *http.Request, _ []string) {
	if !r.requireAdmin(w, req) {
		return
	}
	repo, ok := queryStr(w, req, "repo", true, 3, 200)
	if !ok {
		return
	}
	ref, ok := queryStr(w, req, "ref", false, 0, 200)
	if !ok {
		return
	}
	provider, ok := queryProvider(w, req)
	if !ok {
		return
	}
	if pyStrip(ref) == "" {
		ref = "" // 空白等于没给：取默认分支
	}
	// 给了的 ref 就得像一个 ref：形状与 POST /v1/dispatch 同一条规矩（domain.RefProblem），不合格的 400，不去问托管平台。
	// 没给（空白）的 ref 是「取默认分支」，不算在内
	if ref != "" {
		if problem := domain.RefProblemf(&ref); problem != "" {
			writeError(w, http.StatusBadRequest, problem)
			return
		}
	}
	listing, err := r.engine.WorkflowFilesFor(req.Context(), provider, repo, ref)
	if err != nil {
		var nf *notFoundError
		if errors.As(err, &nf) {
			writeError(w, http.StatusNotFound, nf.Why)
			return
		}
		r.writeEngineError(w, err)
		return
	}
	writeJSON(w, http.StatusOK, listing)
}

// validateRerun：POST /v1/deliveries/{投递编号}/rerun 的请求体。没有请求体、空对象都行；其余同 dispatch——请求体得是
// 对象（JSON 的 null、数组……都是 model_attributes_type）。认三个可选的键，校验同 dispatch 里的同名字段
// （str | None，≤200 字符）：actor 是发起人，workflow 是只重新运行的那一个 workflow，rerun_of 是被重新运行的 run 的编号
// （不校验它指向的 run）。给了 null、空串或空白都算没给。其余的键不管。
func validateRerun(body any) (rerunOptions, []problem) {
	if _, none := body.(noBody); none {
		return rerunOptions{}, nil
	}
	obj, ok := body.(*od)
	if !ok {
		return rerunOptions{}, []problem{{
			Type: "model_attributes_type", Loc: []any{"body"},
			Msg:   "Input should be a valid dictionary or object to extract fields from",
			Input: body,
		}}
	}
	var problems []problem
	var opts rerunOptions
	opts.Actor, problems = strField(problems, obj, "actor", "", false, true, 0, 200)
	opts.Workflow, problems = strField(problems, obj, "workflow", "", false, true, 0, 200)
	opts.RerunOf, problems = strField(problems, obj, "rerun_of", "", false, true, 0, 200)
	return rerunOptions{Actor: pyStrip(opts.Actor), Workflow: pyStrip(opts.Workflow), RerunOf: pyStrip(opts.RerunOf)}, problems
}

// rerun：POST /v1/deliveries/{投递编号}/rerun——用这条投递当初的事件重新触发（新的投递编号、新的 run），
// 见 Engine.Rerun。请求体可省略；{"actor", "workflow", "rerun_of"} 三个键都可选。应答的形状同 POST /v1/dispatch。
// 错误：401 鉴权；422 请求体不合规矩；404 没有这条投递；409 这条投递现在不能重新运行（detail 以错误码开头：
// delivery not submitted / delivery cannot be rerun / delivery has no run for workflow）；
// 502 托管平台 / 控制面出错，包括「当初那个提交上的 workflow 文件已经取不到」。
func (r *Runtime) rerun(w http.ResponseWriter, req *http.Request, args []string) {
	if !r.requireAdmin(w, req) { // 先鉴权、后读请求体
		return
	}
	body, ok := r.readBody(w, req, maxRerunBodyBytes)
	if !ok {
		return
	}
	opts, problems := validateRerun(body)
	if len(problems) > 0 {
		writeProblems(w, problems)
		return
	}
	result, err := r.engine.Rerun(req.Context(), args[0], opts)
	if err != nil {
		var refused *rerunRefused
		if errors.As(err, &refused) {
			writeError(w, refused.Status, refused.Error())
			return
		}
		r.writeEngineError(w, err)
		return
	}
	writeJSON(w, http.StatusOK, result)
}
