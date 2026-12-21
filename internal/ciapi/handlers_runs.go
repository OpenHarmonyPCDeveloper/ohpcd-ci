package ciapi

// runs 的路由：建 run / 列表 / 详情 / 作业 / 作业日志 / 取消 / 放行。业务都在 runs 包——
// 控制面在这里当「Actions 服务端」：接入层把归一化事件 + 仓库里的 workflow 文件送进来，这里编译作业 DAG、
// 把作业落成 ci.actions 任务；任务终态回流后的推进在各处的结算里做（h.settleSafe）。
//
// 谁能看、谁能动（可见范围与仓库接入模块同一条约定，判定集中在 repos 包，换算在 h.viewer；ADR-008）：
//   - 建 run：管理员（门户 JWT）或服务令牌（CI 接入层）；
//   - 列表 / 详情 / 作业 / 作业日志：任何登录用户或服务令牌——管理员与服务令牌看全部，普通用户只看自己是成员的仓库
//     （成员表里有他，或他就是申请人）上的 run（列表按可见范围过滤，详情不可见一律 404）；
//   - 取消 / 放行：管理员、服务令牌，或该 run 所属仓库里有 operate 权限的成员（负责人、维护者）；不是成员 404（不可见），
//     是成员但角色不够 403 repository_role_insufficient。

import (
	"context"
	"reflect"

	"github.com/jackc/pgx/v5"

	"github.com/OpenHarmonyPCDeveloper/ohpcd-ci/internal/control/runs"
	"github.com/OpenHarmonyPCDeveloper/ohpcd-kernel/control/api"
	"github.com/OpenHarmonyPCDeveloper/ohpcd-kernel/control/domain"
	"github.com/OpenHarmonyPCDeveloper/ohpcd-kernel/py"
)

// bodyNone：请求体校验后的值里，Python 的 None。校验器给的 None 是不带类型的 nil；带类型的 nil 指针也认。
func bodyNone(v any) bool {
	if v == nil {
		return true
	}
	rv := reflect.ValueOf(v)
	return rv.Kind() == reflect.Pointer && rv.IsNil()
}

// excludeNone：model_dump(exclude_none=True)——去掉值是 None 的字段，其余保持原来的顺序；字典字段里面的
// None 值不动（pydantic 只看模型的字段）。
func excludeNone(model *py.OD) *py.OD {
	out := py.NewOD()
	for _, key := range model.Keys {
		if v := model.Vals[key]; !bodyNone(v) {
			out.Set(key, v)
		}
	}
	return out
}

// bodyModel：请求体里套着的子模型（校验后是保序的 *py.OD）。
func bodyModel(body *py.OD, key string) *py.OD {
	v := api.BodyGet(body, key)
	model, _ := v.(*py.OD)
	return model
}

// ─────────────────────────────────────────────────────────────
// runs
// ─────────────────────────────────────────────────────────────

// create_run：建 run。返回 {created, reason, run}：reason 是 duplicate / 不触发的原因 / 需要放行的原因。
// 重投（同一投递已经建过 run）带 X-Ohpcd-Idempotent-Replay: 1；`on` 不匹配的事件不建任何东西，照样 200。
//
// 构建归仓库所在的租户：tenant_id 没给就是没给（接口层不替它补默认租户、也不在接口层报 422），
// 规则见 runs.CreateRun。
func (h *handlers) createRun(ctx context.Context, req *api.Request) (any, error) {
	repo, repoID := api.BodyGet(req.Body, "repo"), api.BodyGet(req.Body, "repo_id")
	if bodyNone(repo) == bodyNone(repoID) {
		return nil, domain.Validation("repo 与 repo_id 必须且只能给一个")
	}
	var defaultTenant any // 没配默认租户时是 nil（不能是装进 any 的空指针，那样真值判断会当成有值）
	if d := h.Svc.Settings.DefaultTenantID; d != nil {
		defaultTenant = *d
	}
	workflow := bodyModel(req.Body, "workflow")
	in := runs.CreateRunInput{
		TenantID:        api.BodyGet(req.Body, "tenant_id"),
		DefaultTenantID: defaultTenant,
		Event:           excludeNone(bodyModel(req.Body, "event")),
		WorkflowPath:    py.Str(api.BodyGet(workflow, "path")),
		WorkflowContent: py.Str(api.BodyGet(workflow, "content")),
		Actor:           req.Auth.Principal.ActorName(),
		Repo:            repo,
		RepoID:          api.TextPtr(repoID),
	}
	var (
		created bool
		reason  *string
		run     *py.OD
	)
	err := h.Tx(ctx, func(tx pgx.Tx) error {
		var err error
		if created, reason, run, err = h.Runs.CreateRun(ctx, tx, in); err != nil {
			return err
		}
		if run != nil {
			run, err = h.Runs.GetRun(ctx, tx, py.Str(jsonGet(run, "run_id")), nil, nil) // 与详情同一形状
		}
		return err
	})
	if err != nil {
		return nil, err
	}
	if !created && reason != nil && *reason == "duplicate" {
		req.SetResponseHeader(api.ReplayHeader, "1")
	}
	return py.NewOD("created", created, "reason", reason, "run", run), nil
}

// list_runs：run 列表（新→旧）。非管理员只看自己是成员的仓库上的 run（total 也是过滤后的数）。
// status 里 in_progress 是读时派生的（有作业的任务正在工位上执行），其余三种按持久化值过滤。
func (h *handlers) listRuns(ctx context.Context, req *api.Request) (any, error) {
	repoID, status, conclusion := api.QStr(req, "repo_id"), api.QStr(req, "status"), api.QStr(req, "conclusion")
	workflowPath, branch, actor := api.QStr(req, "workflow_path"), api.QStr(req, "branch"), api.QStr(req, "actor")
	limit, offset := api.QInt(req, "limit"), api.QInt(req, "offset")
	viewer := h.Viewer(req.Auth.Principal)
	var (
		items []*py.OD
		total int64
	)
	err := h.Tx(ctx, func(tx pgx.Tx) error {
		var err error
		items, total, err = h.Runs.ListRuns(ctx, tx, runs.ListRunsInput{
			RepoID: &repoID, Status: &status, Conclusion: &conclusion,
			WorkflowPath: &workflowPath, Branch: &branch, Actor: &actor, Viewer: viewer,
			Limit: &limit, Offset: &offset,
		})
		return err
	})
	if err != nil {
		return nil, err
	}
	list := make([]any, len(items))
	for i := range items {
		list[i] = items[i]
	}
	return py.NewOD("items", list, "total", total, "limit", int64(limit), "offset", int64(offset)), nil
}

// get_run：run 详情（含作业明细、每一次尝试与归一化事件）。不可见 → 404。
//
// 作业只给每个作业当前的那一行（jobs[].attempt 小于 run_attempt 的是没有重新运行、沿用上一次尝试结果的
// 作业）。attempt 取某一次历史尝试时，作业、状态、结论、起止时间都是那一次的；尝试号不存在 → 404 not_found。
func (h *handlers) getRun(ctx context.Context, req *api.Request) (any, error) {
	viewer := h.Viewer(req.Auth.Principal)
	var run *py.OD
	attempt := qAttemptOf(req)
	err := h.runTx(ctx, func(tx pgx.Tx) error {
		var err error
		run, err = h.attemptStoreOf().getRun(ctx, tx, req.Path["run_id"], viewer, attempt)
		return err
	})
	if err != nil {
		return nil, err
	}
	return run, nil
}

// list_jobs：run 的作业列表（按展示顺序，每个作业只取当前的那一行）。不可见 → 404。
func (h *handlers) listJobs(ctx context.Context, req *api.Request) (any, error) {
	viewer := h.Viewer(req.Auth.Principal)
	var jobs []any
	attempt := qAttemptOf(req)
	err := h.runTx(ctx, func(tx pgx.Tx) error {
		var err error
		jobs, err = h.attemptStoreOf().listJobs(ctx, tx, req.Path["run_id"], viewer, attempt)
		return err
	})
	if err != nil {
		return nil, err
	}
	return py.NewOD("items", jobs), nil
}

// get_run_queue_reasons：一个 run 里还在排队的作业各卡在哪一项（只读的诊断）。
// 应答 {run_id, jobs: [{job_id, key, name, position, requirements: {capabilities, isolation, worker_group},
// state, queued_seconds, online, matched, idle, blockers}]}：blockers 是在线工位里没有一台能接它时卡住的项
// （worker_group / isolation / capability / combination），只有汇总的个数，不带任何一台工位的身份或隔离级别。
// 可见范围与详情相同：不可见 → 404。不改变任务的派发。
func (h *handlers) getRunQueueReasons(ctx context.Context, req *api.Request) (any, error) {
	viewer := h.Viewer(req.Auth.Principal)
	var out *py.OD
	err := h.Tx(ctx, func(tx pgx.Tx) error {
		var err error
		out, err = h.Runs.QueueReasons(ctx, tx, req.Path["run_id"], viewer)
		return err
	})
	if err != nil {
		return nil, err
	}
	return out, nil
}

// 作业日志接口分段取的三个数（一份日志最大 16 MiB，一次查看就可能把链路占满）。
const (
	// JobLogPageMaxLines：查询参数 limit 与 tail 的上限（超过回 422）。
	JobLogPageMaxLines = 5000
	// JobLogDefaultLines：不带任何分段参数时返回最后这么多行。
	JobLogDefaultLines = 2000
	// JobLogDefaultBytes：不带任何分段参数时一次最多返回这么多字节（与行数上限先到为准）。只按完整的行截：
	// 连最后一行都比它长时返回 0 行，要看这一行得用 offset / limit 显式取。
	JobLogDefaultBytes = 1 << 20
)

// get_job_log：某个作业的日志，按行分段取，原样流式返回。日志是工位经 PUT /v1/runners/tasks/{task_id}/logs 上传的
// ndjson（一行一个 JSON 对象）。
//
// 查询参数（都可以不带）：
//
//	offset  从第几行开始（从 0 起，缺省 0）
//	limit   最多返回多少行（缺省到最后一行；上限 JobLogPageMaxLines）
//	tail    只要最后这么多行（上限同上）；与 offset、limit 不能同时给，同时给了回 422
//
// 三个都不带时不返回整份：返回最后 JobLogDefaultLines 行，且不超过 JobLogDefaultBytes 字节（两个上限先到为准）；
// 要前面的内容用 offset / limit 分段取。
// 参数不是整数、是负数、超过上限 → 422（请求管线按路由表里登记的约束回，同别的查询参数）。
//
// 成功不是信封：响应体就是要返回的那几行的字节（完整的行，不会从一行中间切开），Content-Type 为
// application/x-ndjson。分段信息在响应头里（不写进正文：正文一行一个 JSON 对象，门户与测试按行解析）：
//
//	X-Ohpcd-Log-Bytes        日志文件一共多少字节
//	X-Ohpcd-Log-Truncated    0 / 1：文件最后一行的 truncated 字段——日志超过上限、上传前被截断过
//	X-Ohpcd-Log-Offset       这次实际从第几行开始
//	X-Ohpcd-Log-Returned     这次返回了多少行
//	X-Ohpcd-Log-Total-Lines  这份日志一共多少行
//	X-Ohpcd-Log-More         0 / 1：还有没返回的内容（前面或后面还有行）。只想知道后面还有没有，
//	                         用 offset + returned 与 total-lines 比
//
// 请求头 Accept-Encoding 里有 gzip 时正文用 gzip 压缩（Content-Encoding: gzip、Vary: Accept-Encoding）。
// 作业不属于这个 run、或还没排进任务 → 404 not_found；排进了任务但还没有日志 → 404 log_not_found。
//
// 行数与分段位置靠把文件顺序读一遍数出来（读过的块不留），发的时候只读要返回的那一段：不在内存里拼整份日志。
func (h *handlers) getJobLog(ctx context.Context, req *api.Request) (any, error) {
	viewer := h.Viewer(req.Auth.Principal)
	var taskID string
	err := h.Session(ctx, func(tx pgx.Tx) error {
		var err error
		taskID, err = h.JobLogTask(ctx, tx, req.Path["run_id"], req.Path["job_id"], viewer)
		return err
	})
	if err != nil {
		return nil, err
	}
	return h.JobLogResponse(ctx, req, taskID, JobLogDefaultLines, JobLogDefaultBytes)
}

// rerun_attempt：重新运行一个已结束的 run：同一次运行多出一次尝试（与 Actions 一致）→ {run}，形状同详情。
//
// 请求体 {scope, job_id} 可以省略（= 全部作业）。scope：all（全部作业）/ failed（失败的作业及依赖它们的
// 作业）/ job（job_id 指定的作业及依赖它的作业）。判定的先后、权限与取消 / 放行相同，见 runs.RerunRun。
// 与 POST /v1/runs/{run_id}/rerun（重新触发：接入层用原来的事件再建一个新的 run）不是一回事。
func (h *handlers) rerunAttempt(ctx context.Context, req *api.Request) (any, error) {
	scope, jobID := "all", (*string)(nil)
	if req.Body != nil {
		scope = py.Str(api.BodyGet(req.Body, "scope"))
		jobID = api.TextPtr(api.BodyGet(req.Body, "job_id"))
	}
	principal := req.Auth.Principal
	viewer := h.Viewer(principal)
	store := h.attemptStoreOf()
	var run *py.OD
	err := h.runTx(ctx, func(tx pgx.Tx) error {
		var err error
		run, err = store.rerunRun(ctx, tx, req.Path["run_id"], principal.ActorName(), viewer, scope, jobID)
		return err
	})
	if err != nil {
		return nil, err
	}
	return py.NewOD("run", run), nil
}

// cancel_run：取消 run（请求取消，与 Actions 一致）。已收尾的 run 原样返回（幂等）。
//
// 还在运行的作业先执行完收尾步骤（if: always()）再停，所以请求之后 run 可能仍未结束（响应里
// cancel_requested_at 非空），等那些作业上报后结论为 cancelled。还没开始的作业直接记 cancelled；
// 写了 always() / cancelled() 条件的收尾作业照常运行。
//
// 请求体可省；省了 reason 就是 cancelled_by_user。
// 管理员、服务令牌，或该 run 所属仓库里有 operate 权限的成员（负责人、维护者）可以取消；不是成员 404（不可见），
// 是成员但角色不够 403 repository_role_insufficient。
func (h *handlers) cancelRun(ctx context.Context, req *api.Request) (any, error) {
	reason := "cancelled_by_user"
	if req.Body != nil {
		reason = py.Str(api.BodyGet(req.Body, "reason"))
	}
	principal := req.Auth.Principal
	var run *py.OD
	err := h.Tx(ctx, func(tx pgx.Tx) error {
		done, err := h.Runs.CancelRun(ctx, tx, req.Path["run_id"], principal.ActorName(), &reason,
			h.Viewer(principal))
		if err != nil {
			return err
		}
		run, err = h.Runs.GetRun(ctx, tx, py.Str(jsonGet(done, "run_id")), nil, nil)
		return err
	})
	if err != nil {
		return nil, err
	}
	return run, nil
}

// approve_run：放行等待中的 run（fork PR / 首次贡献者 / 无写权限）。不在等待放行 → 409。
// 管理员、服务令牌，或该 run 所属仓库里有 operate 权限的成员（负责人、维护者）可以放行；不是成员 404（不可见），
// 是成员但角色不够 403 repository_role_insufficient。
func (h *handlers) approveRun(ctx context.Context, req *api.Request) (any, error) {
	principal := req.Auth.Principal
	var run *py.OD
	err := h.Tx(ctx, func(tx pgx.Tx) error {
		var err error
		run, err = h.Runs.ApproveRun(ctx, tx, req.Path["run_id"], principal.ActorName(), h.Viewer(principal))
		return err
	})
	if err != nil {
		return nil, err
	}
	return run, nil
}

// attemptStore：重新运行与带 attempt 的详情 / 作业列表用到的服务函数（测试口子，见 handlers 的 attemptStore 字段；
// 零值 = 真函数）。
type attemptStore struct {
	rerunRun func(ctx context.Context, tx pgx.Tx, runID, actor string, viewer *string, scope string, jobID *string) (*py.OD, error)
	getRun   func(ctx context.Context, tx pgx.Tx, runID string, viewer *string, attempt *int64) (*py.OD, error)
	listJobs func(ctx context.Context, tx pgx.Tx, runID string, viewer *string, attempt *int64) ([]any, error)
}

// attemptStoreOf：测试给了桩就用桩，否则落到真函数。
func (h *handlers) attemptStoreOf() *attemptStore {
	if h.attemptStore != nil {
		return h.attemptStore
	}
	return &attemptStore{
		rerunRun: h.Runs.RerunRun,
		getRun:   h.Runs.GetRun,
		listJobs: h.Runs.ListJobs,
	}
}

// runTx：重新运行与带 attempt 的详情 / 作业列表用的会话（同 tx；测试可以换）。
func (h *handlers) runTx(ctx context.Context, fn func(pgx.Tx) error) error {
	if h.attemptTx != nil {
		return h.attemptTx(ctx, fn)
	}
	return h.Tx(ctx, fn)
}

// qAttemptOf：查询参数 attempt（看第几次尝试）→ 服务层的指针参数；不给是 nil（最新一次尝试）。
func qAttemptOf(req *api.Request) *int64 {
	v := req.Query["attempt"]
	if v == nil {
		return nil
	}
	n, err := py.Int(v)
	if err != nil {
		panic(&py.InternalError{Kind: "RuntimeError", Msg: "查询参数 attempt 不是整数"})
	}
	return &n
}

// jsonGet：回包字典里一个键的值（服务自己拼的字典，键一定在）。
func jsonGet(od *py.OD, key string) any {
	v, _ := od.Get(key)
	return v
}
