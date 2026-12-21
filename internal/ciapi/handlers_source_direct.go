package ciapi

// 源码直连在控制面一侧（Runner 协议次版本 1.2）：
//
//   - 认领应答里可选的顶层字段 source：这条任务可以让工位自己直接向托管平台取源码时才带（见 sourceDecision 与
//     handlers_runners.go 的 claimOnceReal）。条件不满足时没有这个键。
//   - POST /v1/runners/tasks/{task_id}/source-ticket：私有仓库的归档地址带着限时凭据，不宜放在认领应答里
//     （认领到真正取源码之间可能隔很久，地址早就过期了），工位取的时候经这条接口换一个（见 sourceTicket）。
//   - /result 请求体里可选的 source 对象：记录源码实际上是怎么取的（校验与记录在内核，见 handlers_result_source.go）。
//
// 要不要直连的规则是 sourcedirect.Decide（纯函数，不连库）。这里只做三件事：把决策要用的几项查好（工位组的
// 开关、仓库登记表上的公开 / 私有——都是刷新循环事先问过接入层记下来的，请求里不回调接入层）、向接入层换
// 限时下载地址、记审计。

import (
	"context"
	"net/http"

	"github.com/jackc/pgx/v5"

	"github.com/OpenHarmonyPCDeveloper/ohpcd-ci/internal/control/cifeature"
	"github.com/OpenHarmonyPCDeveloper/ohpcd-ci/internal/control/dispatch"
	"github.com/OpenHarmonyPCDeveloper/ohpcd-ci/internal/control/runs"
	"github.com/OpenHarmonyPCDeveloper/ohpcd-ci/internal/control/sourcedirect"
	"github.com/OpenHarmonyPCDeveloper/ohpcd-kernel/control"
	"github.com/OpenHarmonyPCDeveloper/ohpcd-kernel/control/api"
	"github.com/OpenHarmonyPCDeveloper/ohpcd-kernel/control/audit"
	"github.com/OpenHarmonyPCDeveloper/ohpcd-kernel/control/credential"
	"github.com/OpenHarmonyPCDeveloper/ohpcd-kernel/control/domain"
	"github.com/OpenHarmonyPCDeveloper/ohpcd-kernel/control/lease"
	"github.com/OpenHarmonyPCDeveloper/ohpcd-kernel/control/repos"
	"github.com/OpenHarmonyPCDeveloper/ohpcd-kernel/control/scheduler"
	"github.com/OpenHarmonyPCDeveloper/ohpcd-kernel/control/worker_groups"
	"github.com/OpenHarmonyPCDeveloper/ohpcd-kernel/py"
)

// 换限时下载地址的接口用到的几个取值。
const (
	// sourceTicketLimit：每条任务至多换几次限时下载地址——防止失控的工位把托管平台的限额用光。
	sourceTicketLimit = 20
	// CodeSourceModeConflict：控制面判定这条任务现在不能按直连处理（协议 1.2：工位按 fallback 处理）。
	CodeSourceModeConflict = "source_mode_conflict"
	// CodeUpstreamError：接入层（或它后面的托管平台）没有换出地址。错误文案由这里出，不透出接入层的原文
	// （协议 1.2 的错误表里有这一个）。
	CodeUpstreamError = "upstream_error"
	// CodeSourceTicketLimit：这条任务换地址的次数到了上限。协议 1.2 的错误表里没有这一个：
	// 工位按「直连取不到」处理即可。
	CodeSourceTicketLimit = "source_ticket_limit"
)

// sourceDirectStubs：源码直连要查库 / 出网 / 记审计的几步（测试口子；nil = 真函数）——同取源码包那条接口的做法。
type sourceDirectStubs struct {
	// groupSwitch：这台工位所在的工位组打没打开源码直连（worker_groups.WorkerSourceDirect）。
	groupSwitch func(ctx context.Context, tx pgx.Tx, workerID string) (bool, error)
	// repoFacts：仓库登记表上的公开 / 私有与接入层给的取法（repos.SourceDirectFor）。
	repoFacts func(ctx context.Context, tx pgx.Tx, tenantID, provider, fullName string) (*repos.SourceDirectFacts, error)
	// ticket：向接入层换一个限时下载地址（dispatch.Service.RepoSourceTicket）。
	ticket func(ctx context.Context, repo, sha, provider string) (*dispatch.SourceTicket, error)
	// count：这条任务已经签发过几次（不算等锁）。
	count func(ctx context.Context, tx pgx.Tx, taskID string) (int64, error)
	// issued：锁任务链、数次数、记一条「签发」审计（recordSourceTicket）。
	issued func(ctx context.Context, tx pgx.Tx, taskID string, e audit.Entry) error
}

// sourceJob：一条 CI 任务描述里与取源码有关的部分（入库时写进去的 job.source）与触发它的事件名。
type sourceJob struct {
	source *py.OD
	event  string
}

// sourceJobOf：任务描述里的 job.source 与事件名。不是 CI 作业（kind 是任务的类型；任务行上这一列是可空的指针，
// 调用方解引用之后再传进来——所以这里的参数是字符串，传指针进来编译不过）、没有可取的源码（没有 job.source，或它说
// 不可用）、或描述里没有事件名的 → nil。
func sourceJobOf(kind string, payload any) *sourceJob {
	dict, _ := payload.(*py.OD)
	if dict == nil || kind != runs.TaskType {
		return nil
	}
	job, _ := dict.Get("job")
	jobDict, _ := job.(*py.OD)
	if jobDict == nil {
		return nil
	}
	s, _ := jobDict.Get("source")
	source, _ := s.(*py.OD)
	if source == nil {
		return nil
	}
	available, _ := source.Get("available")
	if !py.Truthy(available) {
		return nil
	}
	context, _ := jobDict.Get("context")
	ctx, _ := context.(*py.OD)
	var github *py.OD
	if ctx != nil {
		g, _ := ctx.Get("github")
		github, _ = g.(*py.OD)
	}
	event := ""
	if github != nil {
		if name, _ := github.Get("event_name"); name != nil {
			event = py.Str(name)
		}
	}
	return &sourceJob{source: source, event: event}
}

// claimTail：认领之后加在应答末尾的项——协议 1.2 的 source。这条任务可以让工位自己直接向托管平台取源码时给出 source
// （见 sourceDecision）；不是 CI 的作业、或条件不满足时返回 nil，应答里没有这个键。由 CI 的登记交给内核（feature_ci.go）。
func (h *handlers) claimTail(ctx context.Context, tx pgx.Tx, claimed *lease.ClaimedTask, task *scheduler.Task,
	worker *credential.WorkerIdentity) (*api.ClaimSupplement, error) {
	// 任务类型在任务行上是可空的指针：没有类型就不是 CI 作业
	kind := ""
	if task.Type != nil {
		kind = *task.Type
	}
	job := sourceJobOf(kind, task.Payload)
	if job == nil {
		return nil, nil
	}
	decision, _, err := h.sourceDecision(ctx, tx, job, worker)
	if err != nil || decision == nil {
		return nil, err
	}
	return &api.ClaimSupplement{Tail: py.NewOD("source", decision.ClaimSource())}, nil
}

// sourceDirectOn：源码直连的总开关（OHPCD_CONTROL_SOURCE_DIRECT）开没开——每次请求时读 CI 服务对象上的那一个值
// （Services.SourceDirect）；不连库的单测里没有装，当作关着。
func (h *handlers) sourceDirectOn() bool {
	return h.services != nil && h.services.SourceDirect
}

func (h *handlers) groupSourceDirect(ctx context.Context, tx pgx.Tx, workerID string) (bool, error) {
	if h.sourceDirect != nil && h.sourceDirect.groupSwitch != nil {
		return h.sourceDirect.groupSwitch(ctx, tx, workerID)
	}
	return worker_groups.WorkerSourceDirect(ctx, tx, workerID)
}

func (h *handlers) repoSourceFacts(ctx context.Context, tx pgx.Tx, tenantID, provider, fullName string) (*repos.SourceDirectFacts, error) {
	if h.sourceDirect != nil && h.sourceDirect.repoFacts != nil {
		return h.sourceDirect.repoFacts(ctx, tx, tenantID, provider, fullName)
	}
	return repos.SourceDirectFor(ctx, tx, tenantID, provider, fullName)
}

// sourceDecision：这条任务、这台工位现在应不应该直连取源码（认领应答与换限时下载地址共用）。不该直连返回 nil
// 的决策；这时 facts 也是 nil。先做不查库的判断（总开关、工位的协议次版本、事件类型），成立了才去查工位组的
// 开关与仓库登记表——绝大多数认领（老工位、合并请求触发的任务）不会多出任何一次查询。
func (h *handlers) sourceDecision(ctx context.Context, tx pgx.Tx, job *sourceJob,
	identity *credential.WorkerIdentity) (*sourcedirect.Decision, *repos.SourceDirectFacts, error) {
	if job == nil || !h.sourceDirectOn() || identity.ProtocolMinor < sourcedirect.WorkerProtocolMinor ||
		!sourcedirect.DirectEvent(job.event) {
		return nil, nil, nil
	}
	on, err := h.groupSourceDirect(ctx, tx, identity.WorkerID)
	if err != nil || !on {
		return nil, nil, err
	}
	facts, err := h.repoSourceFacts(ctx, tx, identity.TenantID,
		sourceText(job.source, "provider"), sourceText(job.source, "repository"))
	if err != nil || facts == nil {
		return nil, nil, err // 没登记过这个仓库：当作不能直连
	}
	d := sourcedirect.Decide(sourcedirect.Input{
		Enabled:      true,
		GroupEnabled: true,
		WorkerMinor:  identity.ProtocolMinor,
		Event:        job.event,
		SHA:          sourceText(job.source, "sha"),
		Repo: sourcedirect.Repo{
			Provider: facts.Provider, Visibility: facts.Visibility, Supported: facts.Supported,
			Method: facts.Method, ArchiveURLPrefix: facts.ArchiveURLPrefix, GitURL: facts.GitURL,
		},
	})
	if d == nil {
		return nil, nil, nil
	}
	return d, facts, nil
}

// ─────────────────────────────────────────────────────────────
// 换限时下载地址
// ─────────────────────────────────────────────────────────────

// sourceTicketChain / sourceTicketLock / sourceTicketCount：记「签发」审计前后用的三条语句。前两条与
// audit.Record 里的同一个顺序（先保证任务链的链行在，再锁链头）：同一任务的并发签发在这里排队，数出来的次数
// 才是准的；行锁持有到这个事务结束，随后 audit.RecordTask 再取同一把锁不会被自己挡住。
var (
	sourceTicketChain = control.MustCompile(
		"INSERT INTO audit_chains (chain_id, chain_kind, last_seq, last_entry_hash) " +
			"VALUES (:chain_id, 'task', 0, :genesis) ON CONFLICT (chain_id) DO NOTHING")
	sourceTicketLock = control.MustCompile(
		"SELECT last_seq FROM audit_chains WHERE chain_id = :chain_id FOR UPDATE")
	sourceTicketCount = control.MustCompile(
		"SELECT count(*) FROM audit_events WHERE chain_id = :chain_id AND event_type = :event_type")
)

func sourceModeConflict() error {
	return domain.Conflict("这条任务现在不由工位直接向托管平台取源码").WithCode(CodeSourceModeConflict)
}

func sourceTicketLimitReached() error {
	return domain.NewError(http.StatusTooManyRequests, CodeSourceTicketLimit,
		"这条任务换限时下载地址的次数已到上限，按控制面转发处理")
}

// sourceTicketUpstream：接入层没换出地址——接入层没配置是 503（错误码照控制面现有的写法），其余一律是 502
// upstream_error。文案由这里出：不带上接入层应答的原文，更不带地址与令牌。
func sourceTicketUpstream(err error) error {
	if de, ok := domain.AsError(err); ok && de.Status == http.StatusServiceUnavailable {
		return domain.NewError(http.StatusServiceUnavailable, de.Code, "控制面没有配置接入层，换不了限时下载地址")
	}
	return domain.NewError(http.StatusBadGateway, CodeUpstreamError,
		"接入层没有换到限时下载地址（接入层不可达，或托管平台限流、故障）")
}

func sourceExec(ctx context.Context, tx pgx.Tx, stmt *control.Stmt, args map[string]any) error {
	values, err := stmt.Args(args)
	if err != nil {
		return err
	}
	_, err = tx.Exec(ctx, stmt.SQL, values...)
	return err
}

// countSourceTickets：这条任务已经签发过几次限时下载地址。
func countSourceTickets(ctx context.Context, tx pgx.Tx, taskID string) (int64, error) {
	values, err := sourceTicketCount.Args(map[string]any{"chain_id": taskID, "event_type": cifeature.TaskSourceTicketIssued})
	if err != nil {
		return 0, err
	}
	var n int64
	err = tx.QueryRow(ctx, sourceTicketCount.SQL, values...).Scan(&n)
	return n, err
}

func (h *handlers) countSourceTickets(ctx context.Context, tx pgx.Tx, taskID string) (int64, error) {
	if h.sourceDirect != nil && h.sourceDirect.count != nil {
		return h.sourceDirect.count(ctx, tx, taskID)
	}
	return countSourceTickets(ctx, tx, taskID)
}

// recordSourceTicket：记一条 task.source_ticket_issued。先锁任务链、数这条任务已经签发过几次，到了上限就回 429
// （这个事务里什么都不写）；没到才写。载荷只有仓库编号、取法与有效期——地址不进审计。
func recordSourceTicket(ctx context.Context, tx pgx.Tx, taskID string, e audit.Entry) error {
	if err := sourceExec(ctx, tx, sourceTicketChain, map[string]any{"chain_id": taskID, "genesis": domain.GenesisHash}); err != nil {
		return err
	}
	values, err := sourceTicketLock.Args(map[string]any{"chain_id": taskID})
	if err != nil {
		return err
	}
	if err := tx.QueryRow(ctx, sourceTicketLock.SQL, values...).Scan(new(int64)); err != nil {
		return err // 上一句刚保证链行在：查不到就是链行被人删了，不悄悄继续
	}
	n, err := countSourceTickets(ctx, tx, taskID)
	if err != nil {
		return err
	}
	if n >= sourceTicketLimit {
		return sourceTicketLimitReached()
	}
	_, err = audit.RecordTask(ctx, tx, taskID, e)
	return err
}

func (h *handlers) recordSourceTicket(ctx context.Context, tx pgx.Tx, taskID string, e audit.Entry) error {
	if h.sourceDirect != nil && h.sourceDirect.issued != nil {
		return h.sourceDirect.issued(ctx, tx, taskID, e)
	}
	return recordSourceTicket(ctx, tx, taskID, e)
}

func (h *handlers) exchangeSourceTicket(ctx context.Context, repo, sha, provider string) (*dispatch.SourceTicket, error) {
	if h.sourceDirect != nil && h.sourceDirect.ticket != nil {
		return h.sourceDirect.ticket(ctx, repo, sha, provider)
	}
	if h.Handlers == nil || h.Dispatch == nil {
		return nil, dispatch.IngressNotConfigured("控制面没有配置接入层")
	}
	return h.Dispatch.RepoSourceTicket(ctx, repo, sha, provider)
}

// sourceTicket：POST /v1/runners/tasks/{task_id}/source-ticket——私有仓库的限时下载地址。
//
//  1. task_id 不是 UUID → 422（先于查库）；
//  2. 任务不在这个工位手上（不是它认领的、租约被回收过、已经离开它）→ 409 fencing_conflict；
//  3. 这条任务此刻不该直连（开关关着、工位讲的是 1.2 之前的协议、合并请求触发的、仓库不能直连……），或者仓库
//     是公开的（地址已经在认领应答里给了最终的那个）→ 409 source_mode_conflict；
//  4. 向接入层换地址：接入层没配置 → 503；其余换不到（接入层不可达、托管平台限流或故障、换来的地址不在
//     工位的允许名单里、不是 https）→ 502 upstream_error；
//  5. 记一条 task.source_ticket_issued（不带地址）；这条任务已经签发过 20 次 → 429 source_ticket_limit。
//
// 调接入层时不开着数据库事务（它最长要等 10 秒）：查库与记审计各是前后两个很短的事务。
func (h *handlers) sourceTicket(ctx context.Context, req *api.Request) (any, error) {
	identity := api.WorkerOf(req)
	if req.Auth.Fencing == nil {
		panic(api.ErrWiring("身份依赖（fencing token）"))
	}
	taskID, err := asUUID(req.Path["task_id"])
	if err != nil {
		return nil, err
	}
	held, err := api.FencingOf(req)
	if err != nil {
		return nil, err
	}
	// 查库与审计用的都是规范写法的任务号
	held.TaskID = taskID.String()
	var (
		payload *py.OD
		job     *sourceJob
		d       *sourcedirect.Decision
		facts   *repos.SourceDirectFacts
	)
	if err = h.sourceSession(ctx, func(tx pgx.Tx) error {
		var err error
		if payload, err = h.heldPayload(ctx, tx, held); err != nil || payload == nil {
			return err
		}
		kind, _ := payload.Get("type")
		kindText, _ := kind.(string) // 类型不是文本的描述不是 CI 作业
		job = sourceJobOf(kindText, payload)
		if d, facts, err = h.sourceDecision(ctx, tx, job, identity); err != nil || d == nil {
			return err
		}
		if d.Visibility != sourcedirect.VisibilityPrivate || d.Method != sourcedirect.MethodArchive {
			d = nil // 公开仓库的地址在认领应答里；git 取法的地址不带凭据，都不必换
			return nil
		}
		// 已经到上限的不再去打扰接入层与托管平台（记审计时还会在锁里再数一遍）
		var n int64
		if n, err = h.countSourceTickets(ctx, tx, held.TaskID); err != nil {
			return err
		}
		if n >= sourceTicketLimit {
			return sourceTicketLimitReached()
		}
		return nil
	}); err != nil {
		return nil, err
	}
	if payload == nil {
		return nil, lease.FencingConflict("任务不在这个工位手上（租约已被回收，或任务已经离开这个工位）")
	}
	if d == nil {
		return nil, sourceModeConflict()
	}
	// sourceDecision 已经核对过 job.source.sha 是完整的 40 位提交号
	sha, _ := sourcedirect.FullSHA(sourceText(job.source, "sha"))
	ticket, err := h.exchangeSourceTicket(ctx, sourceText(job.source, "repository"), sha, sourceText(job.source, "provider"))
	if err != nil {
		return nil, sourceTicketUpstream(err)
	}
	if ticket == nil || !sourcedirect.URLAllowed(ticket.URL) {
		return nil, sourceTicketUpstream(nil) // 换来的地址不能交给工位：按上游出错处理，地址不进错误信息
	}
	// 有效期写成 RFC 3339 的文本：应答里给工位的是它，审计载荷里记的也是它（审计载荷只收 JSON 的那几种值，不收指针）
	expiresAt := ""
	if text := scheduler.ISO(&ticket.ExpiresAt); text != nil {
		expiresAt = *text
	}
	if err = h.sourceSession(ctx, func(tx pgx.Tx) error {
		return h.recordSourceTicket(ctx, tx, held.TaskID, audit.Entry{
			Type:    cifeature.TaskSourceTicketIssued,
			Actor:   "worker:" + identity.WorkerID,
			Payload: py.NewOD("repo_id", facts.RepoID, "method", d.Method, "expires_at", expiresAt),
		})
	}); err != nil {
		return nil, err
	}
	return py.NewOD("method", d.Method, "url", ticket.URL, "expires_at", expiresAt,
		"fallback", sourcedirect.FallbackRelay), nil
}
