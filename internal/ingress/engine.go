package ingress

// 引擎：把落库的投递变成控制面的 run，再把 run 的结果写回托管平台。
//
// 回写那一段（WritebackDue 往后）：合并请求的评论按「仓库 + 合并请求编号 + 头提交」
// 合并成一条，每个 workflow 一行，整组的构建都结束了才算「已完成」（见 writeback.go 的「按提交合并」）。
// 「每个构建一条评论」那一套渲染与 upsert（MarkerFor / Render / Upsert）只用于给按旧写法写下的评论收尾，以及钉住这部分行为的测试。
//
// 一个投递（一次 webhook）可以建出多个 run——仓库 `.github/workflows/` 下每个 workflow 一个；
// 触不触发由控制面按各 workflow 的 `on:` 判（不触发的不建任何东西，照样 200）。

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"errors"
	"fmt"
	"math"
	"strings"
	"sync"
	"time"

	"github.com/OpenHarmonyPCDeveloper/ohpcd-runner/pkg/logx"
)

// 平台 / 控制面明确说「这个请求本身不对」：重试多少次都一样，当场记失败，不占着队列。
// 401 / 403 不在内——令牌换了、权限补上之后同一个请求是能过的；408 / 429 是「等一等再来」。
var rejectedStatuses = map[int]bool{400: true, 404: true, 410: true, 413: true, 415: true, 422: true}

const (
	maxAttempts = 12
	maxReason   = 500
	// 回写连续失败多久才放弃。控制面重启、平台限流都会让回写暂时失败——这一步等得起，
	// 丢不起的是「最终状态」那条评论，所以不按次数收手，按连续失败的时长收手。
	writebackGiveupSeconds = 3600.0
	// 平台明确拒绝（4xx 且不是 429）：重试多少次都一样，试这么多次就收手
	writebackMaxRejections = 3
)

// BackoffSeconds：第 n 次失败后等多久：4s、8s、16s … 封顶 5 分钟。
func BackoffSeconds(attempts int) float64 {
	n := attempts
	if n > 7 {
		n = 7
	}
	wait := 2.0 * math.Pow(2, float64(n))
	if wait > 300.0 {
		wait = 300.0
	}
	return wait
}

// deliveryIDOK：控制面对 delivery_id 的字符集要求：[A-Za-z0-9._:/-]。
func deliveryIDOK(r rune) bool {
	return 'a' <= r && r <= 'z' || 'A' <= r && r <= 'Z' || '0' <= r && r <= '9' ||
		strings.ContainsRune("._:/-", r)
}

// CleanDeliveryID：控制面对 delivery_id 的要求：1–200 字符、[A-Za-z0-9._:/-]。
// 与 Python 的 re.sub(r"[^A-Za-z0-9._:/\-]", "_", value.strip())[:200] or "0" 同规矩：
// 先去首尾空白，别的字符（一个码点算一个）换成 _，再按字符截到 200。
func CleanDeliveryID(value string) string {
	var b strings.Builder
	for i, r := range pyRunes(pyStrip(value)) {
		if i == 200 {
			break
		}
		if deliveryIDOK(r) {
			b.WriteRune(r)
		} else {
			b.WriteByte('_')
		}
	}
	if b.Len() == 0 {
		return "0"
	}
	return b.String()
}

// isRejected：这个错是不是「对方拒绝了请求本身」（见 rejectedStatuses）。
func isRejected(err error) bool {
	var fe *ForgeError
	var ce *ControlError
	if errors.As(err, &fe) {
		return rejectedStatuses[fe.Status]
	}
	if errors.As(err, &ce) {
		return rejectedStatuses[ce.Status]
	}
	return false
}

// wallClock：进程里读墙上的钟只走这一个口（账本的时间戳、重试到期、投递 id 里的秒数）。测试里换成固定的。
var wallClock = time.Now

func nowTS() float64 { return float64(wallClock().UnixNano()) / 1e9 }

// reasonOf：账本里的原因串——「异常类名: 内容」，截到 maxReason。
func reasonOf(err error) string {
	var ie *internalError
	if errors.As(err, &ie) {
		return trunc(ie.Kind+": "+ie.Msg, maxReason)
	}
	return trunc(classOf(err)+": "+err.Error(), maxReason)
}

// must：小库写不进去属于「没预料的错」——往上抛，
// 由 ProcessDue / WritebackOne 的兜底接住记成 internal_error。只在有兜底的调用链里用。
func must(err error) {
	if err != nil {
		panic(asInternal(err))
	}
}

type wbFailure struct {
	first float64
	count int
}

type Engine struct {
	cfg   *Config
	store *Store
	forge Forge // 缺省的托管平台适配器：atomgit 模式是 AtomGit；local 模式是本地目录（两个平台共用它）
	// GitHub 的适配器（Go 版自己的）。nil = 没有这个平台（没配令牌、也没显式启用）：GitHub 的调用都落到 forge 上
	github  Forge
	control ControlAPI
	log     *logx.Logger

	wbMu       sync.Mutex            // 回写循环与「立刻回写」接口可能同时进同一个提交组的那条评论
	wbFailures map[string]*wbFailure // run_id → (首次失败时刻, 次数)
	// 下面两个是进程里的记忆（重启后从空开始：每个提交组头一回回写时多列一次评论，结果不变）
	wbWritten  map[commitKey]string // 提交组 → 上一次成功写到平台上的评论全文；与这次渲染出来的一样就不再打平台接口
	wbNoLegacy map[commitKey]bool   // 提交组 → 这个合并请求上已经没有旧版「每个构建一条」的评论要收尾

	// 给合并请求评论的标记算校验值用的密钥（见 writeback.go 的 commentSigner）
	signer *commentSigner

	// 定时触发（on: schedule）的状态：各仓库默认分支上的定时条目、上一次对到哪一分钟。见 schedule.go。
	sched             scheduleState
	listScheduleRepos func(context.Context) ([]string, error) // 留成字段是给测试换成固定的仓库清单（空 = 按运行模式自己列）

	// 漏事件对账（见 reconcile.go）：同一时间只对一轮账；最近一轮的结果给 GET /v1/reconcile 看
	reconMu        sync.Mutex // 一轮对账进行中时占着（后台循环等它，POST /v1/reconcile 不等）
	reconLastMu    sync.RWMutex
	reconLast      *ReconcileReport        // 还没对过账是 nil
	reconLastAt    time.Time               // 最近一轮开始的时刻（手动对账的最小间隔按它算）
	reconHoldUntil time.Time               // 平台限流之后：这个时刻之前不再对账（只在 reconMu 里读写）
	reconFail      map[string]reconFailure // 连续对不成的仓库 → 退避到什么时候（只在 reconMu 里读写）
	reconNoteMu    sync.Mutex
	reconNoted     map[string]time.Time // 对账的告警按原因限频：原因 → 上一次记的时刻

	// 投递处理循环的唤醒信号（见 server.go 的 loopWoken）：账本里多了等着处理的投递（webhook 收到、重新排队、
	// 对账补建）就叫它一下，循环立刻处理，不等下一轮兜底轮询。容量 1：连着来几条也只需要叫一次
	wake chan struct{}
}

func NewEngine(cfg *Config, store *Store, forge Forge, control ControlAPI, log *logx.Logger) *Engine {
	return &Engine{
		cfg: cfg, store: store, forge: forge, control: control, log: log,
		wbFailures: map[string]*wbFailure{},
		wbWritten:  map[commitKey]string{},
		wbNoLegacy: map[commitKey]bool{},
		signer:     newCommentSigner(cfg.Secrets, cfg.ControlToken),
		sched:      scheduleState{repos: map[scheduleTarget]*scheduleRepo{}, noted: map[string]time.Time{}},
		reconNoted: map[string]time.Time{},
		reconFail:  map[string]reconFailure{},
		wake:       make(chan struct{}, 1),
	}
}

// nudge：账本里多了等着处理的投递，叫醒投递处理循环。不阻塞：循环正忙着时这一下留着，它跑完手头这一轮
// 就会看到；已经叫过一回、还没被看到时就不用再叫。
func (e *Engine) nudge() {
	select {
	case e.wake <- struct{}{}:
	default:
	}
}

func (e *Engine) setState(did, state, reason string) {
	must(e.store.SetDelivery(did, map[string]any{"state": state, "reason": reason}))
}

// forgeFor：仓库所在平台的适配器。没有 GitHub 这个平台时一律用缺省的那个（local 模式两个平台共用本地目录）。
// 处理账本里的投递之前先看 platformAvailable——没有这个平台时不走到这里。
func (e *Engine) forgeFor(provider string) Forge {
	if providerOf(provider) == SourceGitHub && e.github != nil {
		return e.github
	}
	return e.forge
}

// platformAvailable：这个部署现在能不能处理 provider 这个平台上的仓库。本地目录模式两个平台共用本地目录；
// 其余情况下来源要启用着，GitHub 还要有它自己的适配器（没配令牌就没有）。账本里留着「后来关掉的平台」上的
// 投递时，靠它挡住——不落到别的平台的适配器上。
func (e *Engine) platformAvailable(provider string) bool {
	provider = providerOf(provider)
	if e.cfg.ForgeMode == "local" {
		return true
	}
	if provider == SourceGitHub {
		return e.github != nil
	}
	return e.cfg.SourceEnabled(provider)
}

// normalizeFor：按投递来自的平台把载荷归一化（两个平台归一化之后是同一个形状）。
func (e *Engine) normalizeFor(provider, eventHeader, deliveryID string, payload any, knownHead *string) (*Event, *Ignored, error) {
	if providerOf(provider) == SourceGitHub {
		return NormalizeGitHub(eventHeader, deliveryID, payload, knownHead)
	}
	return Normalize(eventHeader, deliveryID, payload, knownHead)
}

// providerFor：一次不带平台的调用（手动触发、取工作流、取源码包、定时触发）该按哪个平台处理。
// 显式给了平台就用给的（那个平台没启用 → ValueError，调用方的参数不对）；没给就按账本里这个仓库最近一次投递的平台，
// 再没有（新仓库）用配置的缺省平台。
func (e *Engine) providerFor(given, repo string) (string, error) {
	if given = strings.ToLower(strings.TrimSpace(given)); given != "" {
		if !e.cfg.SourceEnabled(given) {
			return "", &ValueError{Msg: "没有启用 " + given + " 这个平台"}
		}
		return given, nil
	}
	provider, seen, err := e.store.RepoProvider(repo)
	if err != nil {
		return "", asInternal(err)
	}
	if seen {
		return provider, nil
	}
	return providerOf(e.cfg.RepoProvider), nil
}

// providerForCommit：取源码包时定平台。显式给了平台同 providerFor；没给先看账本里这个提交号是在哪个平台上跑过的
// （两个平台上有同名仓库时，「仓库最近一次投递的平台」可能是另一个平台上的），再退到 providerFor 的规则。
// 账本说的那个平台这个部署没启用 → ValueError：不能悄悄拿别的平台的适配器去取（取到的会是另一个仓库）。
func (e *Engine) providerForCommit(given, repo, sha string) (string, error) {
	if strings.TrimSpace(given) != "" {
		return e.providerFor(given, repo)
	}
	provider, seen, err := e.store.CommitProvider(repo, sha)
	if err != nil {
		return "", asInternal(err)
	}
	if !seen {
		return e.providerFor("", repo)
	}
	if !e.cfg.SourceEnabled(provider) {
		return "", &ValueError{Msg: "没有启用 " + provider + " 这个平台"}
	}
	return provider, nil
}

// ── 投递 → run ─────────────────────────────────────────────

// ProcessDue 处理到期的投递（received / retry）。返回本次一共拿到的条数。
// 一条投递出了没预料的错，只让它自己失败：不能堵住排在后面的。
// 一批取满了（50 条）说明账本里多半还有：紧接着再取一批，不等下一轮。
func (e *Engine) ProcessDue(ctx context.Context) int {
	total := 0
	for {
		due, err := e.store.DueDeliveries(nowTS(), deliveryBatch)
		if err != nil {
			e.log.Error("取到期投递失败", "error", logError(err))
			return total
		}
		for _, d := range due {
			if ctx.Err() != nil {
				return total
			}
			did := d.DeliveryID
			if err := e.process(ctx, d); err != nil {
				e.log.Error("投递处理时出了没预料的错", "delivery", did, "error", logError(err))
				if serr := e.store.SetDelivery(did, map[string]any{
					"state": "failed", "reason": internalReason(err),
				}); serr != nil {
					e.log.Error("投递记失败也没成", "delivery", did, "error", logError(serr))
				}
			}
		}
		total += len(due)
		if len(due) < deliveryBatch || ctx.Err() != nil {
			return total
		}
	}
}

// deliveryBatch：处理投递时一次从账本里取多少条。
const deliveryBatch = 50

// prFacts：一条载荷里的合并请求编号与那条事件的时刻（两个平台放的位置不同：AtomGit 在 object_attributes 里，
// GitHub 在顶层的 pull_request 里）。不是合并请求事件的 → 编号是 nil。
func prFacts(provider string, payload map[string]any) (number any, eventAt string) {
	if providerOf(provider) == SourceGitHub {
		n, at := GitHubPRFacts(payload)
		return n, pyStr(or(at, ""))
	}
	attrs, ok := payload["object_attributes"].(map[string]any)
	if !ok {
		return nil, ""
	}
	return or(attrs["iid"], attrs["number"]), pyStr(or(attrs["updated_at"], ""))
}

// knownHead：这个 PR 上次见过的头 SHA（合并请求事件才有）。
func (e *Engine) knownHead(provider string, payload map[string]any) (*string, error) {
	number, _ := prFacts(provider, payload)
	// 与归一化读同一个字段（repoNameOf）：PR 头 SHA 是按「平台 + 仓库 + 编号」记的
	repo := repoNameOf(provider, payload)
	if truthy(number) && repo != "" {
		n, err := pyInt(number)
		if err != nil {
			return nil, err
		}
		return e.store.PRHead(provider, repo, n)
	}
	return nil, nil
}

// isStale：事件比已记的旧（发送方重投 / 乱序）：不建 run，也不把 PR 头 SHA 拨回去。
// 只在两边都有时间、且都解析得出来的时候判；拿不准就不拦（多跑一次好过漏跑）。
func (e *Engine) isStale(provider string, payload map[string]any, repo string, number int64) bool {
	var incoming *time.Time
	if _, eventAt := prFacts(provider, payload); eventAt != "" {
		if t, ok := parseTime(eventAt); ok {
			incoming = &t
		}
	}
	_, eventAt, ok, err := e.store.PRHeadRow(provider, repo, number)
	must(err)
	var known *time.Time
	if ok && eventAt != nil {
		if t, ok := parseTime(*eventAt); ok {
			known = &t
		}
	}
	return incoming != nil && known != nil && incoming.Before(*known)
}

// process：一条投递。返回的 error = 没预料的错。
func (e *Engine) process(ctx context.Context, d *Delivery) (err error) {
	did := d.DeliveryID
	defer func() {
		if r := recover(); r != nil {
			err = recovered(r)
		}
	}()
	if d.RerunRoot != "" {
		// 「重新运行」的投递（见 manual.go 的 Rerun）同样是同步建 run 的，走到这里只可能是进程在半路挂了，
		// 或者有人对它调了 replay。它当初的事件能从这一行还原：原样再交一遍，控制面按 delivery_id + 路径查重。
		return e.rerunAgain(ctx, d)
	}
	if d.Source == scheduleSource {
		// 定时触发的投递与 webhook 投递一样交给后台循环重试（建 run 时控制面正好在重启，这一刻不该丢）
		return e.scheduleAgain(ctx, d)
	}
	if d.Source == "dispatch" {
		// 手动触发是同步出结果的（调接口的人要立刻拿到 run）；走到这里只可能是进程
		// 在半路挂了。按中断记失败，不在这里补交（补交要当初的 workflow 清单；同 manual.go 的
		//「重新运行」那一类投递会把清单记全，所以能补交）。
		e.setState(did, "failed", "interrupted_dispatch")
		return nil
	}
	if !e.platformAvailable(d.Provider) {
		// 这条投递来自某个平台，而这个部署现在没有这个平台了（比如后来关掉了 GitHub 来源）。不拿别的平台的
		// 适配器去处理它——那会拿 AtomGit 的地址和令牌去查 GitHub 仓库名、读工作流文件
		e.setState(did, "failed", "platform_disabled: "+providerOf(d.Provider))
		return nil
	}
	payloadAny, perr := decodeJSONText(d.Payload)
	if perr != nil {
		if errors.Is(perr, errJSONTooDeep) {
			panic(recursionError(perr)) // 不算「坏 JSON」
		}
		e.setState(did, "failed", trunc("bad_json: "+perr.Error(), maxReason))
		return nil
	}
	payload, isDict := payloadAny.(map[string]any)
	if !isDict {
		// 载荷不是字典：按 AttributeError 处理，不在「载荷形状不对」
		// 那几类里——冒到 process_due 记成 internal_error
		panic(&internalError{Kind: "AttributeError", Msg: "'" + pyTypeName(payloadAny) + "' object has no attribute 'get'"})
	}
	knownHead, kerr := e.knownHead(d.Provider, obj(payload))
	if kerr != nil {
		var ve *ValueError
		if errors.As(kerr, &ve) {
			e.setState(did, "failed", trunc("bad_payload: "+kerr.Error(), maxReason))
			return nil
		}
		must(kerr)
	}
	ev, ignored, nerr := e.normalizeFor(d.Provider, d.EventHeader, did, payloadAny, knownHead)
	if nerr != nil {
		// 载荷形状不对（比如 iid 不是数字）：这不是「等一等再试」能好的
		e.setState(did, "failed", trunc("bad_payload: "+nerr.Error(), maxReason))
		return nil
	}
	if ignored != nil {
		e.setState(did, "ignored", ignored.Reason)
		return nil
	}
	if d.Source == reconcileSource {
		// 对账补建的事件（见 reconcile.go）：事件体里带上来源标记，交控制面的那一份也是
		markReconciled(ev, d.Provider)
	}
	if serr := e.handle(ctx, d, payload, ev); serr != nil {
		if retryable(serr) {
			e.retryOrFail(d, serr)
			return nil
		}
		return serr
	}
	return nil
}

// handle：建 run 这一步。可重试的错原样往上交给 process 记退避。
func (e *Engine) handle(ctx context.Context, d *Delivery, payload map[string]any, ev *Event) error {
	did := d.DeliveryID
	if ev.Name == EventRebuild {
		must(e.store.SetDelivery(did, map[string]any{
			"repo": ev.Repo, "pr_number": ev.PRNumber, "event_name": EventRebuild, "action": ev.Action,
		}))
		return e.rebuild(ctx, d, ev)
	}
	must(e.store.SetDelivery(did, map[string]any{
		"repo": ev.Repo, "event_name": ev.Name, "action": ev.Action,
		"head_sha": ev.HeadSHA(), "pr_number": ev.PRNumber,
	}))
	if ev.Name == EventPullRequest && ev.PRNumber != nil && e.isStale(d.Provider, payload, ev.Repo, *ev.PRNumber) {
		e.setState(did, "ignored", "stale_event")
		return nil
	}
	results, ignoredReason, err := e.submit(ctx, d, ev, nil, true)
	if err != nil {
		return err
	}
	if ev.Name == EventPullRequest && ev.PRNumber != nil {
		// 头 SHA 记在提交之后：提交失败进重试时，同一个 update 事件必须还翻译成
		// synchronize（记早了重试那一次会被当成「头 SHA 没变」→ edited → 漏跑）
		_, eventAt := prFacts(d.Provider, payload)
		must(e.store.SetPRHead(d.Provider, ev.Repo, *ev.PRNumber, ev.HeadSHA(), eventAt))
	}
	if ignoredReason != "" {
		e.setState(did, "ignored", ignoredReason)
	} else {
		must(e.store.SetDelivery(did, map[string]any{"state": "submitted", "reason": summary(results)}))
	}
	return nil
}

// retryOrFail：可重试的错——退避后再试；试满次数或对方明确拒绝就记失败。
func (e *Engine) retryOrFail(d *Delivery, exc error) {
	did := d.DeliveryID
	attempts := d.Attempts + 1
	reason := reasonOf(exc)
	if attempts >= maxAttempts || isRejected(exc) {
		e.log.Error("投递放弃", "delivery", did, "attempts", attempts, "reason", logText(reason))
		must(e.store.SetDelivery(did, map[string]any{"state": "failed", "attempts": attempts, "reason": reason}))
		return
	}
	wait := BackoffSeconds(int(attempts))
	e.log.Warn("投递处理失败，稍后重试", "delivery", did, "attempts", attempts, "wait_seconds", int64(wait), "reason", logText(reason))
	must(e.store.SetDelivery(did, map[string]any{
		"state": "retry", "attempts": attempts, "next_attempt_at": nowTS() + wait, "reason": reason,
	}))
}

// runItem：_submit 的结果里的一项，手动触发接口按这个形状回给调用方。
// 读不到的 workflow：{"workflow", "error"}；建了的：{"workflow", "created", "reason"}，
// 控制面给了 run 的再跟 "run_id"、"run_number"——键序就是这样，别挪。
type runItem struct {
	Workflow   string
	Created    bool
	Reason     any
	Unreadable bool
	hasRun     bool // run_id / run_number 两个键加没加
	RunID      any
	RunNumber  any
}

func (it *runItem) Custom() *od {
	if it.Unreadable {
		return newOD("workflow", it.Workflow, "error", "unreadable")
	}
	d := newOD("workflow", it.Workflow, "created", it.Created, "reason", it.Reason)
	if it.hasRun {
		d.Set("run_id", it.RunID)
		d.Set("run_number", it.RunNumber)
	}
	return d
}

// runRef：账本里的一条 run 在手动触发重调的返回里的形状（_runs_of）。
type runRef struct {
	Workflow  string `json:"workflow"`
	RunID     string `json:"run_id"`
	RunNumber *int64 `json:"run_number"`
}

// submit：取该 SHA 上的全部 workflow，逐个送控制面建 run。paths 给了就不去平台上列（手动触发 / 重新运行）。
// 平台取这条投递的（d.Provider）：列工作流、读文件走那个平台的适配器，建 run 时也向控制面报那个平台。
// 第二个返回值非空 = 这个投递不建任何东西的原因。
// cancelOlder：PR 事件建出新 run 后，要不要照常取消同一 PR 上别的 SHA 还没跑完的 run（见 supersede）。
func (e *Engine) submit(ctx context.Context, d *Delivery, ev *Event, paths []string, cancelOlder bool) ([]*runItem, string, error) {
	did := d.DeliveryID
	provider := providerOf(d.Provider)
	forge := e.forgeFor(provider)
	if paths == nil {
		var err error
		paths, err = forge.ListWorkflows(ctx, ev.Repo, ev.HeadSHA(), e.cfg.WorkflowDir)
		if err != nil {
			return nil, "", err
		}
	}
	if len(paths) == 0 {
		return []*runItem{}, "no_workflows:" + e.cfg.WorkflowDir, nil
	}
	if ev.Name == EventPullRequest {
		if err := e.fillPullRequestFacts(ctx, forge, ev); err != nil {
			return nil, "", err
		}
	}
	results := []*runItem{}
	for _, path := range paths {
		content, err := forge.ReadFile(ctx, ev.Repo, path, ev.HeadSHA())
		if err != nil {
			return nil, "", err
		}
		if content == nil {
			results = append(results, &runItem{Workflow: path, Unreadable: true})
			continue
		}
		created, reason, run, _, err := e.control.CreateRun(ctx, provider, ev.Repo, ev.Body, path, *content, e.cfg.TenantID)
		if err != nil {
			return nil, "", err
		}
		item := &runItem{Workflow: path, Created: created, Reason: reason}
		results = append(results, item)
		if run == nil {
			continue // on: 不匹配（或 workflow 写不进子集——控制面照样建 run，不会走到这）
		}
		runMap, ok := run.(map[string]any)
		if !ok {
			// 对非字典取下标：TypeError，不被接住 → 这条投递直接失败
			return nil, "", &internalError{Kind: "TypeError", Msg: "控制面返回的 run 不是对象: " + pyRepr(run)}
		}
		runID, hasID := runMap["run_id"]
		if !hasID {
			return nil, "", &KeyError{"run_id"}
		}
		runNumber, _ := runMap["run_number"]
		item.hasRun, item.RunID, item.RunNumber = true, runID, runNumber
		runIDStr := pyStr(runID)
		must(e.store.UpsertRun(RunInsert{
			RunID: runIDStr, DeliveryID: did, Repo: ev.Repo, WorkflowPath: path,
			RunNumber: asInt64(runMap["run_number"]), PRNumber: ev.PRNumber,
			HeadSHA: strp(ev.HeadSHA()), EventName: strp(ev.Name), Provider: provider,
		}))
		must(e.store.SetRun(runIDStr, map[string]any{"status": runMap["status"], "conclusion": runMap["conclusion"]}))
		if cancelOlder && ev.PRNumber != nil && e.cfg.CancelSuperseded {
			if err := e.supersede(ctx, provider, ev, runIDStr); err != nil {
				return nil, "", err
			}
		}
	}
	return results, "", nil
}

// fillPullRequestFacts：fork PR 一律要放行；其余查 **PR 作者**（代码是谁写的，不是谁触发了事件）的写权限。
// 查不到就保持 None（控制面：未知 = 要放行）。paths 过滤要的变更文件拿不到就不给（放行）。
func (e *Engine) fillPullRequestFacts(ctx context.Context, forge Forge, ev *Event) error {
	if fork, ok := ev.Body["fork"].(bool); ok && fork {
		ev.Body["write_access"] = false
	} else {
		who := ev.Author
		if who == "" {
			who = ev.Actor()
		}
		if who != "" {
			level, err := forge.UserPermission(ctx, ev.Repo, who)
			if err != nil {
				var fe *ForgeError
				if !errors.As(err, &fe) {
					return err
				}
				e.log.Warn("查权限失败", "who", who, "repo", ev.Repo, "error", logError(err))
				level = nil
			}
			ev.Body["write_access"] = writeAccessOf(level)
		}
	}
	if ev.PRNumber != nil {
		files, err := forge.PullRequestFiles(ctx, ev.Repo, *ev.PRNumber)
		if err != nil {
			var fe *ForgeError
			if !errors.As(err, &fe) {
				return err
			}
			e.log.Warn("取 PR 变更文件失败", "repo", ev.Repo, "pr", *ev.PRNumber, "error", logError(err))
			files = nil
		}
		if files != nil {
			if len(files) > MaxChangedFiles {
				files = files[:MaxChangedFiles]
			}
			ev.Body["changed_files"] = files
		}
	}
	return nil
}

// supersede：同一 PR 换了头 SHA：旧 SHA 上还没跑完的 run 取消掉（GitHub concurrency 的效果）。
// 同一 SHA 的重跑（/rebuild）不取消。只看同一个平台上这个仓库的 run（别的平台上可能有同名仓库、同一个 PR 号）。
func (e *Engine) supersede(ctx context.Context, provider string, ev *Event, keep string) error {
	rows, err := e.store.OpenRunsForPR(provider, ev.Repo, *ev.PRNumber, keep)
	must(err)
	for _, row := range rows {
		headSHA, status, conclusion := "", "", ""
		if row.HeadSHA != nil {
			headSHA = *row.HeadSHA
		}
		if row.Status != nil {
			status = *row.Status
		}
		if row.Conclusion != nil {
			conclusion = *row.Conclusion
		}
		if headSHA == ev.HeadSHA() || status == "completed" || conclusion == "cancelled" {
			continue // 取消过的不再取消：等回写循环把它收口
		}
		if _, err := e.control.CancelRun(ctx, row.RunID, "superseded_by_newer_run"); err != nil {
			var ce *ControlError
			if !errors.As(err, &ce) {
				return err
			}
			e.log.Warn("取消旧 run 失败", "run", row.RunID, "error", logError(err))
			continue
		}
		must(e.store.SetRun(row.RunID, map[string]any{"conclusion": "cancelled"}))
		e.log.Info("PR 换了头 SHA，取消旧 run", "pr", *ev.PRNumber, "run", row.RunID)
	}
	return nil
}

// rebuild：PR 评论 /rebuild：以该 PR 最近一次 pull_request 投递为蓝本重投一次。
// 新 delivery → 新 run。只认有写权限的人——否则任何人评论一句就能刷 CI。
func (e *Engine) rebuild(ctx context.Context, d *Delivery, ev *Event) error {
	did := d.DeliveryID
	forge := e.forgeFor(d.Provider)
	level, err := forge.UserPermission(ctx, ev.Repo, ev.Actor())
	if err != nil {
		return err
	}
	if write := isWritePermission(level); write == nil || !*write {
		who := ev.Actor()
		if who == "" {
			who = "?"
		}
		e.setState(did, "ignored", "unauthorized:"+who)
		return nil
	}
	if ev.PRNumber == nil {
		e.setState(did, "ignored", "missing_iid")
		return nil
	}
	prior, err := e.store.LatestPRDelivery(d.Provider, ev.Repo, *ev.PRNumber)
	must(err)
	if prior == nil {
		e.setState(did, "ignored", "no_prior_pull_request_event")
		return nil
	}
	priorPayload, perr := decodeJSONText(prior.Payload)
	var again *Event
	var ignored *Ignored
	if perr != nil {
		ignored = &Ignored{"bad_payload: " + perr.Error()}
	} else {
		var nerr error
		again, ignored, nerr = e.normalizeFor(d.Provider, prior.EventHeader, did, priorPayload, nil)
		if nerr != nil {
			again, ignored = nil, &Ignored{"bad_payload: " + nerr.Error()}
		}
	}
	if ignored != nil {
		e.setState(did, "ignored", "prior_event:"+ignored.Reason)
		return nil
	}
	results, ignoredReason, err := e.submit(ctx, d, again, nil, true)
	if err != nil {
		return err
	}
	if ignoredReason != "" {
		e.setState(did, "ignored", ignoredReason)
	} else {
		must(e.store.SetDelivery(did, map[string]any{"state": "submitted", "reason": summary(results)}))
	}
	return nil
}

// dispatchPaths：手动触发时要交的 workflow：给了名字（workflow）就在该提交上的全部 workflow 里筛出它
// （名字带不带 .github/workflows/ 前缀都行），没给就是全部。
func dispatchPaths(paths []string, workflow, workflowDir string) []string {
	if workflow == "" {
		return paths
	}
	wanted := workflowFullPath(workflow, workflowDir)
	filtered := []string{}
	for _, p := range paths {
		if p == wanted || p == workflow {
			filtered = append(filtered, p)
		}
	}
	return filtered
}

// workflowFullPath：请求里的 workflow 只写了文件名（ci.yml）时补上目录前缀；带了路径的原样返回。
func workflowFullPath(workflow, workflowDir string) string {
	if !strings.Contains(workflow, "/") {
		return strings.Trim(workflowDir, "/") + "/" + workflow
	}
	return workflow
}

// dispatchTitle：手动触发事件的标题。
func dispatchTitle(workflow string) string {
	if workflow == "" {
		return "手动触发 全部 workflow"
	}
	return "手动触发 " + workflow
}

// newDispatchResult：手动触发 / 重新运行的返回。created = 真建出来的 run 数：workflow 的 on: 里没有
// workflow_dispatch 时控制面不建（reason=event_name），照样 200——调用方看 created，不必逐条翻 runs。
func newDispatchResult(deliveryID, headSHA string, results []*runItem) *DispatchResult {
	created := 0
	for _, item := range results {
		if truthy(item.RunID) {
			created++
		}
	}
	return &DispatchResult{DeliveryID: deliveryID, HeadSHA: headSHA, Runs: results, Created: created}
}

// failSync：同步建 run 的投递（手动触发 / 重新运行）因上游出错没建成——账本里记失败。
// 记不上只记日志：错误照原样回给调用方。不是上游的错（没预料的错）不动账本，留给后台循环按中断处理。
func (e *Engine) failSync(did string, err error, what string) {
	if !upstream(err) {
		return
	}
	if serr := e.store.SetDelivery(did, map[string]any{"state": "failed", "reason": reasonOf(err)}); serr != nil {
		e.log.Error(what+"记失败也没成", "delivery", did, "error", logError(serr))
	}
}

// DispatchResult：手动触发的返回。Runs 是 []*runItem（新建）或 []*runRef（重调），按各自的键序写。
type DispatchResult struct {
	DeliveryID string `json:"delivery_id"`
	HeadSHA    string `json:"head_sha"`
	Runs       any    `json:"runs"`
	Created    int    `json:"created"`
	Replay     bool   `json:"replay,omitempty"` // 同一个幂等键再调一次时才有
}

// Dispatch：手动触发（托管平台不会发 workflow_dispatch，接入层自己合成等价事件）。按缺省平台处理
// （账本里这个仓库最近一次投递的平台，新仓库用配置的平台）；要指明平台用 DispatchFor。
// workflow 空 = 该 ref 上全部 workflow；deliveryID 是幂等键，空 = 每次新生成。
// inputs 是调用方给的输入，按请求里的键序（值是字符串或 nil）。
// ValueError → 调用方的参数不对（400）；ForgeError / ControlError / OSError / KeyError → 上游出错了（502）。
func (e *Engine) Dispatch(ctx context.Context, repo, ref, workflow string, inputs *od, actor, deliveryID string) (*DispatchResult, error) {
	return e.DispatchFor(ctx, "", repo, ref, workflow, inputs, actor, deliveryID)
}

// DispatchFor：同 Dispatch，provider 是仓库所在的平台（空 = 按缺省平台，见 providerFor；指明了一个没启用的平台是 ValueError）。
func (e *Engine) DispatchFor(ctx context.Context, provider, repo, ref, workflow string, inputs *od, actor, deliveryID string) (*DispatchResult, error) {
	if !strings.Contains(repo, "/") {
		return nil, &ValueError{Msg: "repo 要写成 owner/name"}
	}
	if pyStrip(ref) == "" {
		return nil, &ValueError{Msg: "ref 不能为空"}
	}
	provider, err := e.providerFor(provider, repo)
	if err != nil {
		return nil, err
	}
	forge := e.forgeFor(provider)
	sha, err := forge.ResolveSHA(ctx, repo, ref)
	if err != nil {
		return nil, err
	}
	if sha == nil {
		return nil, &ValueError{Msg: fmt.Sprintf("解析不了 ref %s", pyRepr(ref))}
	}
	paths, err := forge.ListWorkflows(ctx, repo, *sha, e.cfg.WorkflowDir)
	if err != nil {
		return nil, err
	}
	paths = dispatchPaths(paths, workflow, e.cfg.WorkflowDir)
	if len(paths) == 0 {
		which := ""
		if workflow != "" {
			which = "：" + workflow
		}
		return nil, &ValueError{Msg: fmt.Sprintf("%s 上没有可用的 workflow%s", pyRepr(ref), which)}
	}
	if deliveryID == "" {
		deliveryID = fmt.Sprintf("dispatch-%d-%s", wallClock().Unix(), randomHex8())
	}
	did := CleanDeliveryID(deliveryID)
	existing, err := e.store.GetDelivery(did)
	if err != nil {
		return nil, asInternal(err)
	}
	if existing != nil {
		// 同一个幂等键再调一次：不新建，回上次的 run
		runs, err := e.runsOf(did)
		if err != nil {
			return nil, err
		}
		head := ""
		if existing.HeadSHA != nil {
			head = *existing.HeadSHA
		}
		return &DispatchResult{DeliveryID: did, HeadSHA: head, Runs: runs, Created: len(runs), Replay: true}, nil
	}
	ev := DispatchEvent(did, repo, ref, *sha, actor, inputs, dispatchTitle(workflow))
	// 账本里存的是 json.dumps({"ref", "workflow", "inputs"}, ensure_ascii=False)（默认分隔符，带空格）。
	// 孤立代理字符到下面的 UTF-8 编码这一步才报错（不被接住 → 接口 500，账本里不留行）
	if inputs == nil || len(inputs.Keys) == 0 {
		inputs = newOD()
	}
	var workflowAny any
	if workflow != "" {
		workflowAny = workflow
	}
	payloadText, perr := pyDumpsSeps(newOD("ref", ref, "workflow", workflowAny, "inputs", inputs), spacedJSON)
	if perr != nil {
		panic(perr)
	}
	if uerr := encodeUTF8(payloadText); uerr != nil {
		panic(uerr)
	}
	// 触发人也记进账本（actor 列）：以后「重新运行」这条投递、又没说是谁重新运行的，沿用的就是它。
	// 平台也记进账本：之后「重新运行」这条投递时按它选适配器
	if _, err := e.store.InsertDelivery(DeliveryInsert{
		DeliveryID: did, Source: "dispatch", EventHeader: EventWorkflowDispatch, Repo: repo,
		EventName: EventWorkflowDispatch, HeadSHA: sha, Payload: payloadText, Actor: actor, Provider: provider,
	}); err != nil {
		return nil, asInternal(err)
	}
	results, _, err := e.submit(ctx, &Delivery{DeliveryID: did, Provider: provider}, ev, paths, true)
	if err != nil {
		e.failSync(did, err, "手动触发")
		return nil, err
	}
	if err := e.store.SetDelivery(did, map[string]any{"state": "submitted", "reason": summary(results)}); err != nil {
		return nil, asInternal(err)
	}
	return newDispatchResult(did, *sha, results), nil
}

// randomHex8：手动触发的投递 id 后缀（8 位十六进制）。留成变量是给测试换成固定序列。
var randomHex8 = func() string {
	var b [4]byte
	if _, err := rand.Read(b[:]); err != nil {
		return "00000000"
	}
	return hex.EncodeToString(b[:])
}

// runsOf：一个投递建出的 run（手动触发重调时回给调用方的形状）。
func (e *Engine) runsOf(deliveryID string) ([]*runRef, error) {
	rows, err := e.store.RunsForDelivery(deliveryID)
	if err != nil {
		return nil, asInternal(err)
	}
	out := make([]*runRef, 0, len(rows))
	for _, r := range rows {
		out = append(out, &runRef{Workflow: r.WorkflowPath, RunID: r.RunID, RunNumber: r.RunNumber})
	}
	return out, nil
}

// Replay：把一条投递重新排队（控制面按 delivery_id + 路径幂等：已建过的 run 原样返回）。
func (e *Engine) Replay(deliveryID string) (bool, error) {
	d, err := e.store.GetDelivery(deliveryID)
	if err != nil {
		return false, asInternal(err)
	}
	if d == nil {
		return false, nil
	}
	if err := e.store.SetDelivery(deliveryID, map[string]any{
		"state": "received", "attempts": int64(0), "next_attempt_at": float64(0), "reason": nil,
	}); err != nil {
		return false, asInternal(err)
	}
	e.nudge() // 这条投递又要处理一遍了：别等下一轮兜底轮询
	return true, nil
}

func summary(results []*runItem) string {
	parts := []string{}
	for _, item := range results {
		if truthy(item.RunID) {
			note := "created"
			if truthy(item.Reason) {
				note = pyStr(item.Reason)
			}
			parts = append(parts, item.Workflow+": #"+pyStr(item.RunNumber)+" "+note)
			continue
		}
		note := item.Reason
		if item.Unreadable {
			note = "unreadable"
		}
		parts = append(parts, item.Workflow+": "+pyStr(note))
	}
	return trunc(strings.Join(parts, "; "), maxReason)
}

// ── run → 回写 ─────────────────────────────────────────────

// commitKey：一条评论的归属键——仓库 + 合并请求编号 + 头提交号（见 writeback.go 的「按提交合并」）。
// 仓库名在这里是小写（见 runOwner）。
type commitKey struct {
	provider string // 仓库所在的平台：两个平台上同名仓库的同一个 PR 号是两个提交组
	repo     string
	prNumber int64
	headSHA  string
}

// WritebackDue 回写一轮还没收口的 run。返回本轮拿到的条数。
// 同一个提交上的几条 run 合成一条评论：同一轮里同一个提交组只回写一次，组里这一轮要处理的几条一起交过去。
func (e *Engine) WritebackDue(ctx context.Context) int {
	rows, err := e.store.PendingRuns(200)
	if err != nil {
		e.log.Error("取待回写 run 失败", "error", logError(err))
		return 0
	}
	owners := make([]commitKey, len(rows))
	onPR := make([]bool, len(rows))
	for i, row := range rows {
		owners[i], onPR[i] = e.runOwner(row)
	}
	done := map[commitKey]bool{}
	for i, row := range rows {
		if ctx.Err() != nil {
			break
		}
		batch := []*Run{row}
		if onPR[i] {
			if done[owners[i]] {
				continue // 这个提交组这一轮回写过了：组里的状态已经一并写进评论
			}
			done[owners[i]] = true
			for j := i + 1; j < len(rows); j++ {
				if onPR[j] && owners[j] == owners[i] {
					batch = append(batch, rows[j])
				}
			}
		}
		e.wbMu.Lock()
		e.writebackRows(ctx, batch)
		e.wbMu.Unlock()
	}
	return len(rows)
}

// WritebackOne：立刻回写一条 run（/v1/runs/{id}/sync）。它所在的那个提交组的那条评论按组里全部构建的当前状态重写一遍。
func (e *Engine) WritebackOne(ctx context.Context, row *Run) {
	e.wbMu.Lock()
	defer e.wbMu.Unlock()
	e.writebackRows(ctx, []*Run{row})
}

// runOwner：这条 run 属于哪个合并请求的哪个提交。账本查询那一侧有同样的回退（store.go 的 RunsForCommit）。
//
//   - 更早的账本里 run 这一行可能没记合并请求号 / 头提交号：退回去看它所属的那条投递。
//   - 仓库名统一成小写再比：控制面存的是小写，账本 / 平台这边可能带着大小写的写法，不能因为写法不同就算成两个提交组。
//     发给平台的仓库名照旧用 run 这一行原来的写法（writebackCommit）。
//   - 平台取 run 这一行记的（旧记录 = 缺省平台）：回写评论走那个平台的适配器。
//
// 第二个返回值：这条 run 是不是建在合并请求上——push / 手动触发的不是，不写合并请求评论。
func (e *Engine) runOwner(row *Run) (commitKey, bool) {
	owner := commitKey{provider: e.store.platform(row.Provider), repo: strings.ToLower(row.Repo)}
	onPR := row.PRNumber != nil
	if onPR {
		owner.prNumber = *row.PRNumber
	}
	if row.HeadSHA != nil {
		owner.headSHA = *row.HeadSHA
	}
	if onPR && owner.headSHA != "" {
		return owner, true
	}
	d, err := e.store.GetDelivery(row.DeliveryID)
	if err != nil || d == nil {
		e.log.Error("取 run 所属的投递失败", "run", row.RunID, "error", logError(err))
		return owner, onPR
	}
	if !onPR && d.PRNumber != nil {
		owner.prNumber, onPR = *d.PRNumber, true
	}
	if owner.headSHA == "" {
		owner.headSHA = textOf(d.HeadSHA)
	}
	return owner, onPR
}

// writebackRows：回写一批待回写的 run（调用方持有 wbMu）。rows 是同一个提交组里这一轮要处理的几条；没有 PR 的 run
// （push / 手动触发）和 /sync 一次只有一条。一条出了没预料的错，记在带头的那一条上。
func (e *Engine) writebackRows(ctx context.Context, rows []*Run) {
	trigger := rows[0].RunID
	defer func() {
		if r := recover(); r != nil {
			err := recovered(r)
			e.log.Error("run 回写时出了没预料的错", "run", trigger, "error", logError(err))
			e.writebackFailed(trigger, err)
		}
	}()
	// 这一批 run 自己的最新状态：每条向控制面查一次，记进账本
	fresh := map[string]map[string]any{}
	var active []*Run
	for _, row := range rows {
		run, err := e.control.GetRun(ctx, row.RunID)
		if err != nil {
			var ce *ControlError
			if !errors.As(err, &ce) {
				panic(asInternal(err))
			}
			e.writebackFailed(row.RunID, err)
			continue
		}
		fresh[row.RunID] = run
		must(e.store.SetRun(row.RunID, map[string]any{"status": run["status"], "conclusion": run["conclusion"]}))
		active = append(active, row)
	}
	if !e.cfg.WritebackEnabled || len(active) == 0 {
		return
	}
	if _, onPR := e.runOwner(active[0]); !onPR {
		for _, row := range active {
			if status, ok := fresh[row.RunID]["status"].(string); ok && status == "completed" {
				must(e.store.SetRun(row.RunID, map[string]any{"writeback": "skipped", "detail": "no_pull_request"}))
			}
		}
		return
	}
	e.writebackCommit(ctx, active, fresh)
}

// writebackCommit：一个提交组的那条评论（调用方持有 wbMu）。active 是这一轮要回写的几条 run，它们的最新的状态在 fresh 里。
func (e *Engine) writebackCommit(ctx context.Context, active []*Run, fresh map[string]map[string]any) {
	first := active[0]
	key, _ := e.runOwner(first)
	prNumber, headSHA := key.prNumber, key.headSHA
	repo := first.Repo // 发给平台的仓库名：账本里原来的写法
	forge := e.forgeFor(key.provider)
	members, err := e.store.RunsForCommit(key.provider, repo, prNumber, headSHA)
	must(err)
	members = withRuns(members, active)

	// 要列出来的每个构建的状态：这一批里的刚查过；其余的（已经收口的、回写放弃了的）现在各查一次
	shown := latestPerWorkflow(members)
	states := make([]map[string]any, 0, len(shown))
	mayBeStale := false
	for _, row := range shown {
		run, ok := fresh[row.RunID]
		if !ok {
			var fromControl bool
			run, fromControl = e.peerState(ctx, row)
			mayBeStale = mayBeStale || (!fromControl && runKind(run) != kindFinal)
		}
		states = append(states, run)
	}
	body := RenderCommit(headSHA, states, e.cfg.PublicBaseURL)
	level := tallyOf(states).level()
	// 评论的标记：发到真的托管平台上的带校验值，本地目录模式只凭标记认（见 writeback.go）
	scope := markerScope{provider: key.provider, repo: key.repo, prNumber: prNumber, headSHA: headSHA}
	marker, onPlatform, err := e.commentMarkerFor(forge, scope)
	if err != nil {
		e.writebackFailedGroup(active, err)
		return
	}
	full := WithMarkers(body, marker, level)

	// 这一批 run 各自走到了哪个阶段
	phases := make(map[string]string, len(active))
	closing, progressed := false, false
	for _, row := range active {
		run := fresh[row.RunID]
		phases[row.RunID] = PhaseOf(pyStr(or(run["status"], "")), run["conclusion"])
		if phases[row.RunID] != row.Phase {
			progressed = true
			closing = closing || phases[row.RunID] == PhaseFinal // 这一条这一刻刚结束
		}
	}

	outcome := "unchanged"
	if e.wbWritten[key] != full || (closing && !e.wbNoLegacy[key]) {
		// 要动平台上的评论了。光凭正文里的标记认不出「这是不是自己发的」——谁都能在评论里抄一段标记：真的托管平台上
		// 先弄清自己的账号，再按「作者 + 带校验值的标记」认；认不出自己的账号，这一轮不发也不改任何评论
		identity := markerIdentity(marker)
		if onPlatform {
			own, rerr := e.ownCommentIdentity(ctx, forge, scope)
			if rerr != nil {
				e.writebackFailedGroup(active, rerr)
				return
			}
			identity = own
		}
		comments, err := forge.ListPRComments(ctx, repo, prNumber)
		if err != nil {
			e.writebackFailedGroup(active, err)
			return
		}
		if e.wbWritten[key] != full {
			outcome, err = upsertOwn(ctx, forge, repo, prNumber, comments, identity, body, level, mayBeStale)
			if err != nil {
				e.writebackFailedGroup(active, err)
				return
			}
			if outcome != "skipped" {
				e.wbWritten[key] = full // skipped：平台上还是原来那份，不能记成这份已经写出去了
			}
		}
		// 换成按提交合并以前留下的、没写到「已完成」的那类评论：run 结束了就补成最终状态
		if err := e.closeLegacy(ctx, key, forge, repo, comments, identity, members, fresh); err != nil {
			e.writebackFailedGroup(active, err)
			return
		}
	}
	for _, row := range active {
		delete(e.wbFailures, row.RunID)
		writeback := "pending"
		if phases[row.RunID] == PhaseFinal {
			writeback = "done"
		}
		if progressed || row.Writeback != writeback || textOf(row.Detail) != outcome {
			must(e.store.SetRun(row.RunID, map[string]any{"phase": phases[row.RunID], "writeback": writeback, "detail": outcome}))
		}
	}
	if outcome != "unchanged" || progressed {
		e.log.Info("run → PR 回写", "pr", prNumber, "head_sha", trunc(headSHA, 10),
			"level", level, "outcome", outcome, "runs", len(states))
	}
}

// withRuns：把 batch 里不在 rows 的那几条接在后面（账本里按提交号查不到它们时至少把它们算上）。
func withRuns(rows []*Run, batch []*Run) []*Run {
	seen := make(map[string]bool, len(rows))
	for _, row := range rows {
		seen[row.RunID] = true
	}
	for _, row := range batch {
		if !seen[row.RunID] {
			rows = append(rows, row)
		}
	}
	return rows
}

// peerState：同一个提交上别的构建（不在这一批里的）的最新状态——向控制面查一次，变了就记进账本；控制面答不出来
// （404：这个 run 已经不在控制面里了）就按账本里记的最后状态算。第二个返回值：这份状态是不是控制面刚给的。
func (e *Engine) peerState(ctx context.Context, row *Run) (map[string]any, bool) {
	run, err := e.control.GetRun(ctx, row.RunID)
	if err == nil {
		if !sameState(row.Status, run["status"]) || !sameState(row.Conclusion, run["conclusion"]) {
			must(e.store.SetRun(row.RunID, map[string]any{"status": run["status"], "conclusion": run["conclusion"]}))
		}
		return run, true
	}
	var ce *ControlError
	if !errors.As(err, &ce) {
		panic(asInternal(err))
	}
	e.log.Warn("取同一提交上另一个构建的状态失败，按账本里记的最后状态算", "run", row.RunID, "error", logError(err))
	return runStateOf(row), false
}

// sameState：账本里记的状态 / 结论与控制面现在给的是不是一样（记进去的写法见 store.go 的 arg）。
func sameState(stored *string, now any) bool {
	if now == nil {
		return stored == nil
	}
	return stored != nil && *stored == pyStr(now)
}

// commentMarkerFor：这次写出去的评论带哪个标记（见 writeback.go 的「认出自己发的评论」）。
// 第二个返回值：这是不是真的托管平台——是的话，动评论之前还要先认出自己的账号（ownCommentIdentity）。
// 平台上的合并请求用带校验值的标记；本地目录模式照旧用不带校验值的旧写法——那里没有账号，评论日志里也只有接入层
// 自己写的评论，换了写法反而让日志里已经记下的评论对不上。
func (e *Engine) commentMarkerFor(forge Forge, scope markerScope) (string, bool, error) {
	if _, ok := forge.(ownLoginer); !ok {
		return CommitMarker(scope.prNumber, scope.headSHA), false, nil
	}
	if e.signer == nil || len(e.signer.keys) == 0 {
		return "", true, &ForgeError{0, "给评论标记算校验值：没有可用的密钥（webhook_secret 与 control_token 都没有配置）"}
	}
	return e.signer.signedMarker(scope, 0), true, nil
}

// ownCommentIdentity：真的托管平台上的那一套认法——作者是自己的账号，标记带着算得出来的校验值（signedIdentity）。
// 自己的账号在平台上叫什么，第一次用到时问一次平台、之后一直用（见 AtomGitForge.OwnLogin）；问不出来就给回错误，
// 调用方这一次不发也不改任何评论：不知道「自己」是谁，就没法保证不去改别人的评论。
func (e *Engine) ownCommentIdentity(ctx context.Context, forge Forge, scope markerScope) (commentIdentity, error) {
	// 按仓库取平台令牌的那一层（ADR-009）要按仓库问：仓库用自己的令牌时，发评论的账号是令牌的主人
	var login string
	var err error
	if byRepo, ok := forge.(repoOwnLoginer); ok {
		login, err = byRepo.OwnLoginFor(ctx, scope.repo)
	} else {
		login, err = forge.(ownLoginer).OwnLogin(ctx)
	}
	if err != nil {
		return commentIdentity{}, fmt.Errorf("认不出接入层自己在平台上的账号，这一轮不动合并请求上的评论: %w", err)
	}
	return signedIdentity(scope, login, e.signer), nil
}

// closeLegacy：接入层曾经给每个构建各发一条评论（marker 按构建编号，见 MarkerFor）。现在合并请求的评论按提交合并，
// 那些评论不再被更新，其中没写到「已完成」的（写出时构建还没跑完的）会一直停在「排队中 / 运行中」。
// 这里给它们收尾：run 已经结束的，按旧版的写法把那一条评论改成最终状态；还没结束的等它结束后的下一轮回写。
// 一个提交组里这样的评论一条都不剩了，记进 wbNoLegacy，以后不再找。repo：发给平台的仓库名（账本里原来的写法）；
// forge：这个提交组所在平台的适配器。
//
// identity：哪条评论算接入层自己发的。只凭标记认的本地目录模式下照旧收尾；真的托管平台上旧版的
// 那些评论不带校验值，认不出是不是接入层自己发的，不再去改它们——所以那里总是找不到要收尾的。
func (e *Engine) closeLegacy(ctx context.Context, key commitKey, forge Forge, repo string, comments []map[string]any, identity commentIdentity, members []*Run, fresh map[string]map[string]any) error {
	type stuck struct {
		row     *Run
		comment map[string]any
	}
	var open []stuck
	for _, row := range members {
		if row.RunNumber == nil {
			continue // 旧版对没有编号的构建用的 marker 分不出是哪一条，不动它
		}
		marker := MarkerFor(key.prNumber, row.RunNumber)
		if c := commentWith(comments, marker); c != nil && identity.owns(c) && commentLevel(pyStr(or(c["body"], ""))) < LevelFinal {
			open = append(open, stuck{row, c})
		}
	}
	if len(open) == 0 {
		e.wbNoLegacy[key] = true
		return nil
	}
	left := 0
	for _, s := range open {
		run, ok := fresh[s.row.RunID]
		if !ok {
			var err error
			run, err = e.control.GetRun(ctx, s.row.RunID)
			if err != nil {
				var ce *ControlError
				if !errors.As(err, &ce) {
					panic(asInternal(err))
				}
				if ce.Status != 404 {
					left++ // 控制面暂时答不出来：下一次列评论时再试
				} // 404：这个 run 已经不在控制面里了，没法替它写最终状态
				continue
			}
			fresh[s.row.RunID] = run
		}
		if runKind(run) != kindFinal {
			left++ // 还没结束：等它结束后的下一轮回写
			continue
		}
		id, _ := evInt(s.comment, "id")
		body := WithMarkers(Render(run, key.prNumber, s.row.WorkflowPath, PhaseFinal, e.cfg.PublicBaseURL),
			MarkerFor(key.prNumber, s.row.RunNumber), LevelFinal)
		if _, err := forge.UpdatePRComment(ctx, repo, key.prNumber, id, body); err != nil {
			return err
		}
		e.log.Info("旧版的单构建评论补成最终状态", "pr", key.prNumber, "run_number", s.row.RunNumber, "workflow", s.row.WorkflowPath)
	}
	if left == 0 {
		e.wbNoLegacy[key] = true
	}
	return nil
}

// writebackFailedGroup：这一批 run 共用的一次回写失败了——每一条各记一次（调用方持有 wbMu）。
func (e *Engine) writebackFailedGroup(rows []*Run, err error) {
	for _, row := range rows {
		e.writebackFailed(row.RunID, err)
	}
}

// writebackFailed：记一次回写失败，并决定还试不试（调用方持有 wbMu）。
//
//   - 控制面说没有这个 run（404）：没得回了，立刻收手。
//   - 平台明确拒绝（4xx 且不是 429）：试 writebackMaxRejections 次就收手。
//   - 其余（控制面连不上、平台 5xx / 限流）：一直试，
//     连续失败满 writebackGiveupSeconds 才收手。
func (e *Engine) writebackFailed(runID string, exc error) {
	now := nowTS()
	first, count := now, 0 // 第一次失败：计时从现在起（连续失败满 writebackGiveupSeconds 才收手）
	if f, ok := e.wbFailures[runID]; ok {
		first, count = f.first, f.count
	}
	count++
	e.wbFailures[runID] = &wbFailure{first: first, count: count}
	reason := reasonOf(exc)
	var fe *ForgeError
	var ce *ControlError
	rejected := errors.As(exc, &fe) && fe.Status >= 400 && fe.Status < 500 && fe.Status != 429
	vanished := errors.As(exc, &ce) && ce.Status == 404
	giveUp := vanished || (rejected && count >= writebackMaxRejections) || now-first >= writebackGiveupSeconds
	if giveUp {
		e.log.Error("run 回写放弃", "run", runID, "count", count, "reason", logText(reason))
		if err := e.store.SetRun(runID, map[string]any{"writeback": "failed", "detail": reason}); err != nil {
			e.log.Error("run 记回写失败也没成", "run", runID, "error", logError(err))
		}
		delete(e.wbFailures, runID)
	} else {
		e.log.Warn("run 回写失败", "run", runID, "count", count, "reason", logText(reason))
	}
}
