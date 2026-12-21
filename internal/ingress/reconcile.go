package ingress

// 漏事件对账。
//
// 托管平台的 webhook 可能丢：平台那边没发出来、网络断了、接入层正好在重启、推送地址配错。同一个分支后面
// 再有推送，新事件会把旧的盖过去；丢的是「最后一个」事件时，这个提交、这个合并请求就一直没有构建——
// 页面上停在过时的结果上。这里按固定间隔主动去平台上对一遍账（webhook 之外再定时重扫一遍仓库，是持续集成里常见的兜底
// 做法）：
// 看每个仓库各个分支当前指向的提交、打开着的合并请求当前的头提交，账本里没有对应事件的，补建一条。
//
// 规则：
//   - 对哪些仓库：账本里出现过的（收过事件、被手动触发过的），各在自己的平台上。只有托管平台的适配器
//     能对账（ForgeHeads）——本地目录模式没有事件源，不对账；
//   - 每个仓库两次只读调用：分支表的第一页（100 条）、打开着的合并请求的第一页（100 条）；
//   - 补什么：分支的当前提交在账本里没有 push 投递 → 补一条 push；合并请求的头提交与账本里记的不一样 → 补一条
//     synchronize，账本里没有这个合并请求 → 补一条 opened；
//   - 不补历史：每个仓库第一轮只把现状记成基线（打开这个功能之前推上去的提交不算「漏了」），之后才补
//     「基线之后变了、却没收到事件」的。新分支、新合并请求的第一条漏事件照样补得到；
//   - 补出来的投递与 webhook 投递走同一条路：载荷按那个平台的 webhook 格式拼出来，归一化、权限查询、旧事件判断、
//     失败重试、评论回写都不另写一遍。它没有签名可验——内容取自平台接口（带令牌的只读查询），不是来自请求体；
//   - 幂等：投递编号 = recon-<平台、仓库、对象、提交号的摘要>，账本主键挡住重复扫描、进程重启、多实例。
//     这个前缀是保留的：外来的 webhook 不许用 recon- / schedule- 开头的投递编号（见 reservedDeliveryID），
//     不然一条验签过的请求就能提前把某个编号占掉、让那一条补建落不进账本；
//   - 节奏：仓库之间停一小段时间；一轮有时间预算，到点时剩下的仓库下一轮接着对；平台回 429 时这一轮立刻停，
//     在它说的时间之内（Retry-After，没说就 15 分钟）不再对账；对不成的仓库（平台出错）连续失败越多，隔得越久再试。
//     这些记在进程里，重启后从空开始；
//   - 停用 / 到期的仓库：控制面建 run 时不建（与手动触发、按密钥的投递同一个口径），对账补建的事件到了控制面
//     一样不建 run。
//
// 不对账的：标签推送、合并请求关闭 / 合并、评论里的命令（/rebuild）、手动触发。
// 补出来的 push 事件不带变更文件表（控制面对按路径过滤的工作流放行，可能多跑一次）。

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"net/http"
	"strconv"
	"strings"
	"time"
)

const (
	// 账本里对账补建的投递：source 列记它。event_header 与载荷按那个平台的 webhook 事件来（见 synthesizePush / synthesizePull）
	reconcileSource = "reconcile"
	// 对账补建的投递编号的前缀（reconcileID）。外来的投递不许用（见 reservedDeliveryID）
	reconcileIDPrefix = "recon-"
	// recon_heads 里一行是哪一种对象
	reconcileKindBranch = "branch"
	reconcileKindPull   = "pull"
	// AtomGit 的合并请求事件名（Classify 按子串认；两个平台的 push 事件名都是 push，合并请求 GitHub 是 pull_request）
	reconcileHeaderPullAtomGit = "Merge Request Hook"
	// 事件体里的来源标记的键（见 markReconciled）
	reconcileMark = "ohpcd_reconcile"
	// 一轮最多补建多少条事件的缺省值（RECONCILE_MAX_SYNTH）
	reconcileMaxSynthDefault = 50
	// RECONCILE_MAX_SYNTH 允许配置的上限。一轮补进来的每一条事件，处理时都要再列工作流、读文件、建 run；
	// 上限开到几千等于允许一次性的平台调用突发，排在这些投递后面的真实 webhook 要等它们处理完
	reconcileMaxSynthLimit = 500
)

// 对账的节奏。留成变量是给测试改小；每个值的依据见下面的说明。
var (
	// 两个仓库之间停一下：每轮每仓库固定两次平台调用，连着打等于按仓库数瞬时占满配额
	reconcilePause = 200 * time.Millisecond
	// 一轮的时间预算。平台整体变慢时每个仓库都要等满超时，到点就停，剩下的仓库下一轮接着对
	reconcileBudget = 60 * time.Second
	// 一轮里连续这么多个仓库都是平台出错 → 当平台整体不可用，这一轮到此为止（时间预算之外的第二道闸）
	reconcileStreak = 3
	// 平台回 429 而没说等多久时，这么久之内不再对账
	reconcileRateLimitWait = 15 * time.Minute
	// 一个仓库连续对不成时，两次尝试之间最长隔多久（第一次隔一个对账间隔，之后每次翻倍）
	reconcileBackoffCap = 6 * time.Hour
	// 对不成的仓库要不要退避。测试里关掉——连着调 ReconcileDue 看每一轮的结果
	reconcileBackoff = true
)

// BranchHead：一个分支当前指向的提交。
type BranchHead struct {
	Name string // 分支名，不带 refs/heads/
	SHA  string
}

// PullHead：一个打开着的合并请求的头提交。
type PullHead struct {
	Number    int64
	Title     string
	Author    string // 合并请求的作者（平台上的用户名）；平台没给是空
	HeadSHA   string
	HeadRef   string // 源分支
	HeadRepo  string // 头提交所在的仓库（fork 上的合并请求是 fork 的仓库）；空 = 就是这个仓库
	BaseRef   string // 目标分支
	UpdatedAt string // 平台给的更新时刻（原样）；空 = 平台没给
}

// CommitFacts：一个提交的说明与作者——补建 push 事件时，事件的标题与触发人取自这里。
type CommitFacts struct {
	Message string // 提交说明
	Author  string // 提交人在平台上的用户名；平台没给是空
}

// ForgeHeads：对账要用的三个只读查询。托管平台适配器可选实现——本地目录模式没有「当前的分支头」
// （目录里是哪一份就是哪一份，也没有事件可漏），不实现它，对账就不做。
type ForgeHeads interface {
	// BranchHeads：分支表的第一页。仓库不存在（或令牌看不到它）→ 空表，不是错。
	BranchHeads(ctx context.Context, repo string) ([]BranchHead, error)
	// OpenPullHeads：打开着的合并请求的第一页。
	OpenPullHeads(ctx context.Context, repo string) ([]PullHead, error)
	// CommitFacts：提交的说明与作者；查不到 → (nil, nil)。
	CommitFacts(ctx context.Context, repo, sha string) (*CommitFacts, error)
}

// ReconcileReport：一轮对账的结果。
type ReconcileReport struct {
	At        string   `json:"at"`        // 这一轮开始的时刻
	Repos     int      `json:"repos"`     // 对过账的仓库数
	Baselined int      `json:"baselined"` // 其中是第一次对账、只记下现状的
	Pushes    int      `json:"pushes"`    // 补建的 push 事件
	Pulls     int      `json:"pulls"`     // 补建的合并请求事件
	Skipped   []string `json:"skipped"`   // 没能对账的仓库（平台出错、列不出分支头）：平台/仓库
	// 上几轮连续对不成、还在退避期里，这一轮没有再试的仓库数（见 reconFailure）
	Deferred int `json:"deferred"`
	// 平台限流：这一轮没开始或提前结束，在平台说的时间之内不再对账
	RateLimited bool `json:"rate_limited"`
}

func (r *ReconcileReport) skip(provider, repo string) {
	r.Skipped = append(r.Skipped, provider+"/"+repo)
}

func (r *ReconcileReport) synthesized() int { return r.Pushes + r.Pulls }

func (c *Config) maxSynth() int {
	if c.ReconcileMaxSynth <= 0 {
		return reconcileMaxSynthDefault
	}
	return c.ReconcileMaxSynth
}

// reconcileID：一条补建的投递的编号。同一个（平台、仓库、对象、提交号）永远算出同一个编号。
func reconcileID(provider, kind, repo, name, sha string) string {
	sum := sha256.Sum256([]byte(provider + "\x00" + kind + "\x00" + repo + "\x00" + name + "\x00" + sha))
	return reconcileIDPrefix + hex.EncodeToString(sum[:8])
}

// reservedDeliveryID：外来的投递（webhook 请求头里的投递编号）不许用的编号：接入层自己产生的投递用的前缀——
// 对账补建的（reconcileID）、定时触发的（schedule.go 的 scheduleID）。这两类编号按内容算出来、谁都能算；
// 要是能被外来的请求占掉，那一条补建（那一次定时触发）就落不进账本了。手动触发、重新运行时调用方自己
// 指定的编号不经这道检查（那两个接口要管理员令牌）。
func reservedDeliveryID(deliveryID string) bool {
	return strings.HasPrefix(deliveryID, reconcileIDPrefix) || strings.HasPrefix(deliveryID, "schedule-")
}

// ReconcileDue：对账的一轮（后台循环用）。没启用、或者没有能对账的适配器 → 空的结果。
// 一个仓库对不上账（平台出错）只跳过它，记进 Skipped，按退避等一段时间再看；别的仓库照常。
// 同一时间只跑一轮：后到的等前一个跑完（POST /v1/reconcile 用的是不等的那一个，见 ReconcileNow）。
func (e *Engine) ReconcileDue(ctx context.Context) *ReconcileReport {
	e.reconMu.Lock()
	defer e.reconMu.Unlock()
	return e.reconcileRun(ctx)
}

// reconcileMinGap：两次手动对账（POST /v1/reconcile）之间至少隔这么久——每轮每个仓库两次平台调用，
// 一轮接一轮地手动触发等于拿管理员令牌去挤占 webhook 处理要用的配额。
const reconcileMinGap = time.Minute

// ReconcileNow：立刻对一轮账。已经有一轮在跑、或者上一轮（不分后台的还是手动的）结束不到 reconcileMinGap
// → (nil, errReconcileRunning / errReconcileTooSoon)。
var (
	errReconcileRunning = errors.New("reconcile already running")
	errReconcileTooSoon = errors.New("reconcile ran just now")
)

func (e *Engine) ReconcileNow(ctx context.Context) (*ReconcileReport, error) {
	if !e.reconMu.TryLock() {
		return nil, errReconcileRunning
	}
	defer e.reconMu.Unlock()
	e.reconLastMu.RLock()
	lastAt := e.reconLastAt
	e.reconLastMu.RUnlock()
	// 刚对过一轮（后台循环对的也算）就不再连着打平台接口
	if !lastAt.IsZero() && wallClock().Sub(lastAt) < reconcileMinGap {
		return nil, errReconcileTooSoon
	}
	return e.reconcileRun(ctx), nil
}

// LastReconcile：最近一轮的结果；还没跑过 → nil。
func (e *Engine) LastReconcile() *ReconcileReport {
	e.reconLastMu.RLock()
	defer e.reconLastMu.RUnlock()
	return e.reconLast
}

// forgeHeads：某个平台上的仓库对账要用的适配器；这个部署里没有能对账的 → nil。
// GitHub 的仓库只认 GitHub 自己的适配器：没有它（没配令牌、或没启用这个来源）就不对账，不落到缺省的适配器上——
// 那会拿 AtomGit 的地址和令牌去查 GitHub 仓库名，把 AtomGit 上同名仓库的分支记成 GitHub 仓库的现状。
func (e *Engine) forgeHeads(provider string) ForgeHeads {
	if providerOf(provider) == SourceGitHub && e.github == nil {
		return nil
	}
	if heads, ok := e.forgeFor(provider).(ForgeHeads); ok {
		return heads
	}
	return nil
}

// canReconcile：对账开着，并且这个部署里至少有一个平台能对账（本地目录模式两个平台都是本地目录 → 不能）。
func (e *Engine) canReconcile() bool {
	return e.cfg.ReconcileEnabled && (e.forgeHeads(SourceAtomGit) != nil || e.forgeHeads(SourceGitHub) != nil)
}

func (e *Engine) reconcileRun(ctx context.Context) *ReconcileReport {
	started := wallClock()
	report := &ReconcileReport{At: now(), Skipped: []string{}}
	defer func() {
		e.reconLastMu.Lock()
		e.reconLast, e.reconLastAt = report, started
		e.reconLastMu.Unlock()
	}()
	if !e.canReconcile() {
		return report
	}
	if wait := e.reconHoldUntil.Sub(started); wait > 0 {
		// 平台刚才限流了：在它说的时间之内不再打平台接口
		e.reconNote("rate-limited", "漏事件对账：平台限流，过一会儿再对", "wait_seconds", int(wait.Seconds()))
		report.RateLimited = true
		return report
	}
	// 一轮的时间预算：平台整体变慢时每个仓库都要等满超时，到点就停，剩下的仓库下一轮接着对
	ctx, cancel := context.WithTimeout(ctx, reconcileBudget)
	defer cancel()
	refs, err := e.store.ListRepos()
	if err != nil {
		e.reconNote("ledger", "漏事件对账：列不出账本里的仓库", "error", logError(err))
		report.Skipped = append(report.Skipped, "ledger")
		return report
	}
	streak := 0 // 连续对不成的仓库数（平台出错才算）
	for i, ref := range refs {
		if ctx.Err() != nil {
			e.reconNote("budget", "漏事件对账：这一轮的时间用完了，剩下的仓库下一轮再对", "done", i)
			return report
		}
		if i > 0 && reconcilePause > 0 {
			select {
			case <-ctx.Done():
				return report
			case <-time.After(reconcilePause):
			}
		}
		key := ref.Provider + "/" + ref.Repo
		if wait := e.reconWaitLeft(key, started); wait > 0 {
			// 这个仓库前几轮连续对不成，还在退避期里：这一轮不试它
			report.Deferred++
			continue
		}
		heads := e.forgeHeads(ref.Provider)
		if heads == nil {
			e.reconNote("heads:"+ref.Provider, "漏事件对账：这个平台的适配器列不出分支头，跳过", "platform", ref.Provider)
			report.skip(ref.Provider, ref.Repo)
			continue
		}
		report.Repos++
		if err := e.reconcileRepo(ctx, heads, ref.Provider, ref.Repo, report); err != nil {
			if ctx.Err() != nil {
				// 时间预算用完（或者这次请求被取消）：不算这个仓库对不成，下一轮接着来
				return report
			}
			e.reconNote("repo:"+key, "漏事件对账：这个仓库这一轮没对成",
				"platform", ref.Provider, "repo", ref.Repo, "error", logError(err))
			report.skip(ref.Provider, ref.Repo)
			if wait, limited := rateLimitWait(err); limited {
				// 平台限流：这一轮到此为止，在它说的时间之内不再对账
				e.reconHoldUntil = wallClock().Add(wait)
				report.RateLimited = true
				e.log.Warn("漏事件对账：平台限流，这一轮到此为止", "platform", ref.Provider,
					"wait_seconds", int(wait.Seconds()))
				return report
			}
			e.reconFailed(key)
			var fe *ForgeError
			if errors.As(err, &fe) {
				// 连着几个仓库都是平台出错：当平台整体不可用，这一轮不再往下打
				if streak++; streak >= reconcileStreak {
					e.reconNote("streak:"+ref.Provider, "漏事件对账：平台连续出错，这一轮先停", "platform", ref.Provider)
					return report
				}
			}
			continue
		}
		streak = 0
		delete(e.reconFail, key)
	}
	if n := report.synthesized(); n > 0 || report.Baselined > 0 || len(report.Skipped) > 0 {
		e.log.Info("漏事件对账：这一轮结束", "repos", report.Repos, "baselined", report.Baselined,
			"pushes", report.Pushes, "pulls", report.Pulls, "skipped", len(report.Skipped), "deferred", report.Deferred)
	}
	return report
}

// reconWaitLeft：这个仓库前几轮连续对不成时，还要等多久才到下一次尝试（见 reconFailed）。
func (e *Engine) reconWaitLeft(key string, at time.Time) time.Duration {
	if f, ok := e.reconFail[key]; ok {
		return f.retryAt.Sub(at)
	}
	return 0
}

// reconFailed：这个仓库这一轮没对成。连续失败的次数加一，下一次尝试推后「对账间隔 × 2^(次数-1)」，最长
// reconcileBackoffCap——平台一直出错、或者这个仓库在平台上已经没了的时候，对它查得越来越稀。
// 平台整体不可用另有几道闸（限流之后的等待、连续出错就停、时间预算），这里管的是单个仓库。
// 记在进程里，重启后从空开始；只在 reconMu 里读写（一轮对账进行中）。
func (e *Engine) reconFailed(key string) {
	if !reconcileBackoff {
		return
	}
	f := e.reconFail[key]
	f.count++
	wait := time.Duration(e.cfg.ReconcileSeconds * float64(time.Second))
	for i := 1; i < f.count && wait < reconcileBackoffCap; i++ {
		wait *= 2
	}
	e.reconFail[key] = reconFailure{count: f.count, retryAt: wallClock().Add(wait)}
}

// reconFailure：一个仓库连续对不成的次数，与下一次可以再试的时刻（见 reconFailed）。
type reconFailure struct {
	count   int
	retryAt time.Time
}

// rateLimitWait：这个错是不是平台回的 429（见 rateLimited）；是的话给出该等多久——Retry-After 能解析就按它
// （最短 reconcileMinGap、最长一天），解析不了用 reconcileRateLimitWait。
func rateLimitWait(err error) (time.Duration, bool) {
	var fe *ForgeError
	if !errors.As(err, &fe) || fe.Status != http.StatusTooManyRequests {
		return 0, false
	}
	var rl *rateLimited
	if errors.As(err, &rl) {
		if d, ok := retryAfterDuration(rl.RetryAfter); ok {
			return min(max(d, reconcileMinGap), 24*time.Hour), true
		}
	}
	return reconcileRateLimitWait, true
}

// retryAfterDuration：Retry-After 的两种写法（RFC 9110 §10.2.3）：秒数，或者 HTTP 日期。别的 → false。
func retryAfterDuration(v string) (time.Duration, bool) {
	v = strings.TrimSpace(v)
	if secs, err := strconv.Atoi(v); err == nil && secs >= 0 {
		return time.Duration(secs) * time.Second, true
	}
	if at, err := http.ParseTime(v); err == nil {
		return at.Sub(wallClock()), true
	}
	return 0, false
}

// reconcileRepo：一个仓库的一轮对账。平台出错原样返回错误（调用方跳过这个仓库，不记基线：下一轮重来）。
func (e *Engine) reconcileRepo(ctx context.Context, heads ForgeHeads, provider, repo string, report *ReconcileReport) error {
	provider = e.store.platform(provider)
	branches, err := heads.BranchHeads(ctx, repo)
	if err != nil {
		return err
	}
	if len(branches) == 0 {
		// 仓库不存在了、或者令牌看不到它：没有什么可对账的，也不算对过
		return &ValueError{Msg: "列不出 " + repo + " 的分支"}
	}
	pulls, err := heads.OpenPullHeads(ctx, repo)
	if err != nil {
		return err
	}
	baselined, err := e.store.ReconBaselined(provider, repo)
	if err != nil {
		return asInternal(err)
	}
	// 这一轮平台上有的对象：其余的行（删掉的分支、关掉的合并请求）对完之后清掉
	seen := map[string]bool{}
	for _, b := range branches {
		if b.Name == "" || !LooksLikeSHA(b.SHA) {
			continue
		}
		ref := "refs/heads/" + b.Name
		seen[reconcileKey(reconcileKindBranch, ref)] = true
		prev, changed, err := e.reconcileHead(provider, repo, reconcileKindBranch, ref, b.SHA, baselined)
		if err != nil {
			return err
		}
		if !changed {
			continue
		}
		// 这个提交的 push 事件其实收到过（比如另一个分支指向同一个提交）：只把记着的现状拨到这个提交上
		covered, err := e.store.DeliveryAtHead(provider, repo, EventPush, b.SHA)
		if err != nil {
			return asInternal(err)
		}
		if covered {
			if err := e.store.PutReconHead(provider, repo, reconcileKindBranch, ref, b.SHA); err != nil {
				return asInternal(err)
			}
			continue
		}
		if report.synthesized() >= e.cfg.maxSynth() {
			continue // 这一轮补到上限了：不动记着的现状，下一轮接着补
		}
		inserted, err := e.synthesizePush(ctx, heads, provider, repo, ref, prev, b.SHA)
		if err != nil {
			return err
		}
		// 补过之后记着的现状拨到这个提交上（没补成——之前补过、账本里那一行还在——也一样：这一轮不用再补）
		if err := e.store.PutReconHead(provider, repo, reconcileKindBranch, ref, b.SHA); err != nil {
			return asInternal(err)
		}
		if inserted {
			report.Pushes++
		}
	}
	for _, p := range pulls {
		if p.Number <= 0 || !LooksLikeSHA(p.HeadSHA) {
			continue
		}
		name := strconv.FormatInt(p.Number, 10)
		seen[reconcileKey(reconcileKindPull, name)] = true
		_, changed, err := e.reconcileHead(provider, repo, reconcileKindPull, name, p.HeadSHA, baselined)
		if err != nil {
			return err
		}
		if !changed {
			continue
		}
		known, err := e.store.PRHead(provider, repo, p.Number)
		if err != nil {
			return asInternal(err)
		}
		// 账本里记的头提交就是平台现在的（这条 webhook 收到过、也处理过）：只对齐记着的现状
		if known != nil && strings.EqualFold(*known, p.HeadSHA) {
			if err := e.store.PutReconHead(provider, repo, reconcileKindPull, name, p.HeadSHA); err != nil {
				return asInternal(err)
			}
			continue
		}
		if report.synthesized() >= e.cfg.maxSynth() {
			continue
		}
		action := "opened" // 账本里没有这个合并请求
		if known != nil {
			action = "synchronize"
		}
		inserted, err := e.synthesizePull(provider, repo, p, action)
		if err != nil {
			return err
		}
		if err := e.store.PutReconHead(provider, repo, reconcileKindPull, name, p.HeadSHA); err != nil {
			return asInternal(err)
		}
		if inserted {
			report.Pulls++
		}
	}
	if err := e.store.PruneReconHeads(provider, repo, seen); err != nil {
		return asInternal(err)
	}
	if err := e.store.MarkReconScanned(provider, repo, !baselined); err != nil {
		return asInternal(err)
	}
	if !baselined {
		report.Baselined++
		e.log.Info("漏事件对账：记下现状", "platform", provider, "repo", repo, "branches", len(branches), "pulls", len(pulls))
	}
	return nil
}

func reconcileKey(kind, name string) string { return kind + "\x00" + name }

// reconcileHead：这个对象上一次对账时记的提交，以及它算不算「变了」。没记过 → 变了。
// 第一轮对账（还没有基线）什么都不算变了：只把现状记下来。
func (e *Engine) reconcileHead(provider, repo, kind, name, sha string, baselined bool) (prev string, changed bool, err error) {
	prev, had, err := e.store.ReconHead(provider, repo, kind, name)
	if err != nil {
		return "", false, asInternal(err)
	}
	if had && strings.EqualFold(prev, sha) {
		return prev, false, nil
	}
	if !baselined {
		if err := e.store.PutReconHead(provider, repo, kind, name, sha); err != nil {
			return prev, false, asInternal(err)
		}
		return prev, false, nil
	}
	return prev, true, nil
}

// synthesizePush：补一条 push 事件。标题与触发人取自提交本身（取不到就留空：标题空、触发人没有——
// push 本身不设放行，不影响建 run）。
func (e *Engine) synthesizePush(ctx context.Context, heads ForgeHeads, provider, repo, ref, before, sha string) (bool, error) {
	var facts *CommitFacts
	if got, err := heads.CommitFacts(ctx, repo, sha); err != nil {
		if ctx.Err() != nil {
			return false, err
		}
		e.log.Warn("漏事件对账：取不到提交的说明，事件的标题留空", "platform", provider, "repo", repo, "error", logError(err))
	} else {
		facts = got
	}
	actor := ""
	if facts != nil {
		actor = facts.Author
	}
	var payload *od
	if providerOf(provider) == SourceGitHub {
		head := newOD("id", sha)
		if facts != nil {
			head.Set("message", facts.Message)
		}
		payload = newOD("ref", ref, "before", before, "after", sha, "pusher", user(actor), "sender", user(actor),
			"repository", newOD("full_name", repo), "head_commit", head, "commits", []any{})
	} else {
		payload = newOD("ref", ref, "before", before, "after", sha, "user", user(actor),
			"project", newOD("path_with_namespace", repo), "commits", []any{})
		if facts != nil {
			// AtomGit 的归一化把整段 message 当标题：这里只给说明的第一行（与 GitHub 的取法一致）
			if lines := splitLines(facts.Message); len(lines) > 0 {
				payload.Set("message", strings.TrimSpace(lines[0]))
			}
		}
	}
	return e.insertReconciled(provider, reconcileKindBranch, repo, ref, sha, EventPush, payload, actor)
}

// synthesizePull：补一条合并请求事件。GitHub 的事件名直接给（opened / synchronize）；AtomGit 的载荷写成
// open / update，由归一化那一步按「账本里记的头提交」译成 opened / synchronize——与真事件同一条路。
// 事件的时刻用平台给的更新时刻（没给用现在）：归一化之后按它判新旧（见 isStale），平台列表比账本还旧时不会建出旧提交的 run。
func (e *Engine) synthesizePull(provider, repo string, p PullHead, action string) (bool, error) {
	updatedAt := p.UpdatedAt
	if updatedAt == "" {
		updatedAt = now()
	}
	header, payload := reconcileHeaderPullAtomGit, newOD()
	if providerOf(provider) == SourceGitHub {
		header = EventPullRequest
		payload = newOD("action", action, "number", p.Number,
			"pull_request", newOD("number", p.Number, "title", p.Title, "state", "open", "user", user(p.Author),
				"head", newOD("sha", p.HeadSHA, "ref", p.HeadRef, "repo", newOD("full_name", orString(p.HeadRepo, repo))),
				"base", newOD("ref", p.BaseRef, "repo", newOD("full_name", repo)),
				"updated_at", updatedAt),
			"repository", newOD("full_name", repo), "sender", user(p.Author))
	} else {
		rawAction := "update"
		if action == "opened" {
			rawAction = "open"
		}
		attrs := newOD("action", rawAction, "iid", p.Number, "last_commit", newOD("id", p.HeadSHA),
			"title", p.Title, "state", "open", "author", user(p.Author),
			"source_branch", p.HeadRef, "target_branch", p.BaseRef, "updated_at", updatedAt)
		if p.HeadRepo != "" && !strings.EqualFold(p.HeadRepo, repo) {
			attrs.Set("source", newOD("path_with_namespace", p.HeadRepo))
		}
		payload = newOD("object_attributes", attrs, "user", user(p.Author), "project", newOD("path_with_namespace", repo))
	}
	name := strconv.FormatInt(p.Number, 10)
	return e.insertReconciled(provider, reconcileKindPull, repo, name, p.HeadSHA, header, payload, p.Author)
}

// insertReconciled：落一条补建的投递（received：后台循环马上会处理它）。返回 false = 这个缺口之前补过
// （账本里已经有对账补的同一条），账本里没有再落一行。
// 编号撞上账本主键时不一定是对账自己补的：外来的投递现在不许用 recon- 开头的编号（reservedDeliveryID），
// 但早先落下的行、或者管理员手动触发时指定的编号仍可能占着它。占着的不是对账补的，就换一个带序号的编号
// （recon-<摘要>-2、-3 …）落进去——缺口不能因为编号被占就丢了。
func (e *Engine) insertReconciled(provider, kind, repo, name, sha, header string, payload *od, actor string) (bool, error) {
	text, err := pyDumpsSeps(payload, spacedJSON)
	if err != nil {
		return false, asInternal(err)
	}
	if err := encodeUTF8(text); err != nil {
		return false, asInternal(err)
	}
	did := reconcileID(provider, kind, repo, name, sha)
	insert := func(id string) (bool, error) {
		inserted, err := e.store.InsertDelivery(DeliveryInsert{
			DeliveryID: id, Source: reconcileSource, EventHeader: header, Repo: repo, Payload: text,
			Actor: actor, Provider: provider,
		})
		if err != nil {
			return false, asInternal(err)
		}
		if inserted {
			e.log.Info("漏事件对账：补建事件", "platform", provider, "repo", repo, "event", header, "delivery", id)
			e.nudge() // 补建的事件立刻交给投递处理循环，不等下一轮兜底轮询
		}
		return inserted, nil
	}
	inserted, err := insert(did)
	if inserted || err != nil {
		return inserted, err
	}
	for n := 2; n <= 9; n++ {
		if mine, err := e.store.ReconcileOwns(did); err != nil {
			return false, asInternal(err)
		} else if mine {
			return false, nil // 之前补过的那一条还在
		}
		alt := did + "-" + strconv.Itoa(n)
		if inserted, err := insert(alt); err != nil || inserted {
			return inserted, err
		}
	}
	return false, nil
}

// markReconciled：补建的事件在事件体里带上来源标记。raw 是原样交给控制面、存进 run 的事件 JSON 的那一份，
// 以后页面上据此分出「平台发来的」与「对账补建的」。
func markReconciled(ev *Event, provider string) {
	if ev == nil {
		return
	}
	if raw, ok := ev.Body["raw"].(map[string]any); ok {
		raw[reconcileMark] = map[string]any{"provider": providerOf(provider)}
	}
}

// reconNote：同一个原因 10 分钟内只记一次日志（同 schedNote）。
func (e *Engine) reconNote(key, msg string, kv ...any) {
	at := wallClock()
	e.reconNoteMu.Lock()
	defer e.reconNoteMu.Unlock()
	if last, seen := e.reconNoted[key]; seen && at.Sub(last) < scheduleNoteEvery {
		return
	}
	e.reconNoted[key] = at
	e.log.Warn(msg, kv...)
}

// ── 账本 ───────────────────────────────────────────────────

// reconSchema：对账自己的两张表。
//   - recon_repos：哪些仓库对过账——有行的就是已经记下过现状（基线），之后的变化才补建；
//   - recon_heads：上一次对账时各个对象（分支 / 合并请求）指向的提交。
const reconSchema = `
CREATE TABLE IF NOT EXISTS recon_repos (
    provider     TEXT NOT NULL,
    repo         TEXT NOT NULL,
    baselined_at TEXT NOT NULL,
    scanned_at   TEXT NOT NULL,
    PRIMARY KEY (provider, repo)
);
CREATE TABLE IF NOT EXISTS recon_heads (
    provider TEXT NOT NULL,
    repo     TEXT NOT NULL,
    kind     TEXT NOT NULL,
    name     TEXT NOT NULL,
    sha      TEXT NOT NULL,
    seen_at  TEXT NOT NULL,
    PRIMARY KEY (provider, repo, kind, name)
);
`

// ReconBaselined：这个仓库记下过现状没有。
func (s *Store) ReconBaselined(provider, repo string) (bool, error) {
	rows, err := s.query("SELECT 1 FROM recon_repos WHERE provider = ? AND repo = ?", s.platform(provider), repo)
	if err != nil {
		return false, err
	}
	return len(rows) > 0, nil
}

// MarkReconScanned：记下这一轮对过账；baseline 为真时同时记下「现状已记」（已经记过的不改那个时刻）。
func (s *Store) MarkReconScanned(provider, repo string, baseline bool) error {
	provider, ts := s.platform(provider), now()
	if baseline {
		_, err := s.exec("INSERT OR IGNORE INTO recon_repos (provider, repo, baselined_at, scanned_at) VALUES (?, ?, ?, ?)",
			provider, repo, ts, ts)
		return err
	}
	_, err := s.exec("INSERT INTO recon_repos (provider, repo, baselined_at, scanned_at) VALUES (?, ?, ?, ?) "+
		"ON CONFLICT(provider, repo) DO UPDATE SET scanned_at = excluded.scanned_at", provider, repo, ts, ts)
	return err
}

// ReconHead：上一次对账时这个对象指向的提交。
func (s *Store) ReconHead(provider, repo, kind, name string) (sha string, ok bool, err error) {
	rows, err := s.query("SELECT sha FROM recon_heads WHERE provider = ? AND repo = ? AND kind = ? AND name = ?",
		s.platform(provider), repo, kind, name)
	if err != nil || len(rows) == 0 {
		return "", false, err
	}
	return cellStr(rows[0], "sha"), true, nil
}

// PutReconHead：记下这个对象现在指向的提交。
func (s *Store) PutReconHead(provider, repo, kind, name, sha string) error {
	_, err := s.exec("INSERT INTO recon_heads (provider, repo, kind, name, sha, seen_at) VALUES (?, ?, ?, ?, ?, ?) "+
		"ON CONFLICT(provider, repo, kind, name) DO UPDATE SET sha = excluded.sha, seen_at = excluded.seen_at",
		s.platform(provider), repo, kind, name, sha, now())
	return err
}

// PruneReconHeads：清掉这个仓库里平台上已经没有的对象（keys 是这一轮见到的，见 reconcileKey）。
func (s *Store) PruneReconHeads(provider, repo string, keys map[string]bool) error {
	rows, err := s.query("SELECT kind, name FROM recon_heads WHERE provider = ? AND repo = ?", s.platform(provider), repo)
	if err != nil {
		return err
	}
	for _, row := range rows {
		if keys[reconcileKey(cellStr(row, "kind"), cellStr(row, "name"))] {
			continue
		}
		if _, err := s.exec("DELETE FROM recon_heads WHERE provider = ? AND repo = ? AND kind = ? AND name = ?",
			s.platform(provider), repo, cellStr(row, "kind"), cellStr(row, "name")); err != nil {
			return err
		}
	}
	return nil
}

// DeliveryAtHead：账本里有没有这个仓库在这个提交上的某一类事件的投递（对账自己补的不算）。event_name / head_sha
// 两列是处理投递时才填上的（见 handle），所以只有处理过的投递查得到。
func (s *Store) DeliveryAtHead(provider, repo, eventName, sha string) (bool, error) {
	rows, err := s.query("SELECT 1 FROM deliveries WHERE "+s.providerSQL("provider")+" = ? AND LOWER(repo) = LOWER(?) "+
		"AND LOWER(head_sha) = LOWER(?) AND event_name = ? AND source != ? LIMIT 1",
		s.platform(provider), repo, sha, eventName, reconcileSource)
	if err != nil {
		return false, err
	}
	return len(rows) > 0, nil
}

// ReconcileOwns：账本里这个编号的投递是不是对账自己补建的（source 列是 reconcile）；没有这一行 → false。
func (s *Store) ReconcileOwns(deliveryID string) (bool, error) {
	d, err := s.GetDelivery(deliveryID)
	return d != nil && d.Source == reconcileSource, err
}
