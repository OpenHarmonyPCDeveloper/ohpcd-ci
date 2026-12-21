package ciapi

// 手动触发入口的三条路由（list_repo_workflows / dispatch_repo / rerun_run）：列出仓库里的工作流、手动触发一个、
// 把一个已结束的 run 重新触发。工作流的停用 / 启用（set_workflow_state）也挂在这里：状态记在控制面，工作流列表的
// 每一项带上它；停用后事件不再为这个工作流建 run，手动触发与重新运行在各自接口上拦。
//
// 工作流文件在托管平台上，由接入层去取；控制面只做鉴权、入参校验与解析，出站调用在 dispatch 包。
// 两条仓库路由的可见范围同仓库详情（管理员与服务令牌看全部，普通用户只看自己是成员的仓库，其余 404）；
// 重新触发的权限与取消 / 放行相同（由 runs.RerunTarget 按可见范围判，别人 404）；停用 / 启用的权限与
// 手动触发相同。
//
// 出站调用一律放在数据库会话之外：不占着连接等接入层应答。没配接入层时三条都是 503
// ingress_not_configured——可见范围的判定在它之前，所以别人的仓库 / run 仍回 404。

import (
	"context"
	"fmt"
	"log/slog"

	"github.com/jackc/pgx/v5"

	"github.com/OpenHarmonyPCDeveloper/ohpcd-ci/internal/control/dispatch"
	"github.com/OpenHarmonyPCDeveloper/ohpcd-ci/internal/control/runs"
	"github.com/OpenHarmonyPCDeveloper/ohpcd-kernel/control/api"
	"github.com/OpenHarmonyPCDeveloper/ohpcd-kernel/control/domain"
	"github.com/OpenHarmonyPCDeveloper/ohpcd-kernel/control/repos"
	"github.com/OpenHarmonyPCDeveloper/ohpcd-kernel/py"
)

// dispatchStore：这几条接口要查库的几步（测试口子；生产与库测试都用真函数）。
type dispatchStore struct {
	getRepo                func(ctx context.Context, tx pgx.Tx, repoID string, viewer *string) (*py.OD, error)
	requireActive          func(ctx context.Context, tx pgx.Tx, repoID string) error
	rerunTarget            func(ctx context.Context, tx pgx.Tx, runID string, viewer *string) (*runs.RerunTarget, error)
	getRun                 func(ctx context.Context, tx pgx.Tx, runID string, viewer *string) (*py.OD, error)
	disabledWorkflows      func(ctx context.Context, tx pgx.Tx, repoID string) (map[string]bool, error)
	requireWorkflowEnabled func(ctx context.Context, tx pgx.Tx, repoID, workflowPath, what string) error
	setWorkflowState       func(ctx context.Context, tx pgx.Tx, repoID string, in repos.SetWorkflowStateInput) (*py.OD, error)
	// requireOperate：手动触发是写操作，调用方得是仓库里有 operate 权限的成员（ADR-008 D2）。
	requireOperate func(ctx context.Context, tx pgx.Tx, repoID string, viewer *string) error
}

// dispatchCaller：三条接口用到的出站业务。
// *dispatch.Service 实现它；测试换成记调用的桩。
type dispatchCaller interface {
	ListWorkflows(ctx context.Context, repo string, ref *string, provider string) (*py.OD, error)
	Trigger(ctx context.Context, in dispatch.TriggerInput) (*dispatch.Result, error)
	Replay(ctx context.Context, in dispatch.ReplayInput) (*dispatch.Result, error)
}

// store：连库那几步——handlers 上的测试口子优先，没有就是真服务。
func (h *handlers) store() *dispatchStore {
	if h.dispatchStore != nil {
		return h.dispatchStore
	}
	return &dispatchStore{
		getRepo:                h.Svc.Repos.GetRepo,
		requireActive:          h.Svc.Repos.RequireActive,
		rerunTarget:            h.Runs.RerunTarget,
		getRun:                 h.latestRun,
		disabledWorkflows:      h.Svc.Repos.DisabledWorkflows,
		requireWorkflowEnabled: h.Svc.Repos.RequireWorkflowEnabled,
		requireOperate:         h.Svc.Repos.RequireOperate,
		setWorkflowState:       h.Svc.Repos.SetWorkflowState,
	}
}

// latestRun：读一个 run 的详情（最新一次尝试，不带 attempt）。
func (h *handlers) latestRun(ctx context.Context, tx pgx.Tx, runID string, viewer *string) (*py.OD, error) {
	return h.Runs.GetRun(ctx, tx, runID, viewer, nil)
}

// caller：出站业务——handlers 上的测试口子优先，没有就是真的出站服务。
func (h *handlers) caller() dispatchCaller {
	if h.dispatchCaller != nil {
		return h.dispatchCaller
	}
	return h.Dispatch
}

// dispatchSession：三条接口用的会话（同 tx；测试可以换）。
func (h *handlers) dispatchSession(ctx context.Context, fn func(pgx.Tx) error) error {
	if h.dispatchTx != nil {
		return h.dispatchTx(ctx, fn)
	}
	return h.Tx(ctx, fn)
}

// refOf：查询参数 ref——没给是 nil（= 托管平台的默认分支）。
func refOf(req *api.Request) *string {
	if s, ok := req.Query["ref"].(string); ok {
		return &s
	}
	return nil
}

// list_repo_workflows：仓库在 ref 上的工作流，以及每个工作流的手动触发声明。
// → {ref, head_sha, items: [{workflow_path, workflow_name, manual, inputs, error, state}]}。
// state = 这个工作流此刻是启用（active）还是已停用（disabled_manually）；停用的不能手动触发
// （dispatch 接口回 409 workflow_disabled）。
func (h *handlers) listRepoWorkflows(ctx context.Context, req *api.Request) (any, error) {
	// ref 的形状校验在查库之前（给了就必须是一个 ref，不当作「默认分支」）
	ref := refOf(req)
	if problem := domain.RefProblemf(ref); problem != "" {
		return nil, domain.Validation(problem)
	}
	// 仓库编号的写法同样在开会话之前校验：写法不对不用连库，直接回 422
	if _, err := repos.ParseUUIDArg(req.Path["repo_id"], "repo_id"); err != nil {
		return nil, err
	}
	viewer := h.Viewer(req.Auth.Principal)
	store := h.store()
	var (
		repo     *py.OD
		disabled map[string]bool
	)
	err := h.dispatchSession(ctx, func(tx pgx.Tx) error {
		var err error
		if repo, err = store.getRepo(ctx, tx, req.Path["repo_id"], viewer); err != nil {
			return err
		}
		repoID, _ := repo.Get("repo_id")
		disabled, err = store.disabledWorkflows(ctx, tx, py.Str(repoID))
		return err
	})
	if err != nil {
		return nil, err
	}
	// 出站调用放在会话之外：不占着数据库连接等接入层应答。带上仓库登记的平台——
	// 两个平台上有同名仓库时，接入层光凭仓库名分不出该问哪一个
	fullName, _ := repo.Get("full_name")
	provider, _ := repo.Get("provider")
	listing, err := h.caller().ListWorkflows(ctx, py.Str(fullName), ref, py.Str(provider))
	if err != nil {
		return nil, err
	}
	if items, ok := listing.Get("items"); ok {
		if list, ok := items.([]any); ok {
			for _, raw := range list {
				item, ok := raw.(*py.OD)
				if !ok || item == nil {
					continue
				}
				path, _ := item.Get("workflow_path")
				state := domain.WorkflowActive
				if disabled[domain.NormalizeWorkflowPath(path)] {
					state = domain.WorkflowDisabled
				}
				item.Set("state", state)
			}
		}
	}
	return listing, nil
}

// set_workflow_state：停用 / 启用一个工作流 → {repo_id, workflow_path, state, updated_by, updated_at}。
//
// 幂等：已经是这个状态时不改任何东西，照常返回 200。updated_by / updated_at 是停用它的人与时间；启用后
// 没有记录，这两项为 null（谁启用的记在审计里）。不去托管平台核对这个工作流在不在——停用不该因为
// 托管平台一时连不上而做不了。权限与手动触发相同：仓库里有 operate 权限的成员（负责人、维护者）、管理员、服务令牌；不是成员 404（不可见），是成员但角色不够 403（ADR-008）。
// 仓库编号的写法不在这里先查：交给服务函数，写法不对时它同样回 422。
func (h *handlers) setWorkflowState(ctx context.Context, req *api.Request) (any, error) {
	principal := req.Auth.Principal
	var out *py.OD
	err := h.dispatchSession(ctx, func(tx pgx.Tx) error {
		var err error
		out, err = h.store().setWorkflowState(ctx, tx, req.Path["repo_id"], repos.SetWorkflowStateInput{
			WorkflowPath: api.BodyGet(req.Body, "workflow_path"),
			State:        api.BodyGet(req.Body, "state"),
			Viewer:       h.Viewer(principal),
			Actor:        principal.ActorName(),
		})
		return err
	})
	if err != nil {
		return nil, err
	}
	return out, nil
}

// dispatch_repo：手动触发一个工作流 → {delivery_id, head_sha, created, runs}。能触发的：仓库里有 operate 权限的成员
// （维护者及以上）、管理员与服务令牌；仓库不可见 → 404，只是只读成员 → 403 repository_role_insufficient。
//
// 触发之前，控制面先按本次的 ref 向接入层取工作流文件，找到这个工作流并对照它声明的输入检查调用方给的 inputs
// （dispatch.Trigger）；触发人写当前登录用户（服务令牌调用时是 service:<名>）；幂等键每次都是新的 UUID。
// 仓库已停用 / 到期 → 409 repository_not_active；这个工作流已被停用 → 409 workflow_disabled。
func (h *handlers) dispatchRepo(ctx context.Context, req *api.Request) (any, error) {
	// 仓库编号的写法在开会话之前校验（同列出工作流那条）：写法不对时不用连库就回 422
	if _, err := repos.ParseUUIDArg(req.Path["repo_id"], "repo_id"); err != nil {
		return nil, err
	}
	principal := req.Auth.Principal
	viewer := h.Viewer(principal)
	store := h.store()
	var repo *py.OD
	err := h.dispatchSession(ctx, func(tx pgx.Tx) error {
		var err error
		if repo, err = store.getRepo(ctx, tx, req.Path["repo_id"], viewer); err != nil {
			return err
		}
		repoID, _ := repo.Get("repo_id")
		// 触发是写操作：仓库看得见还不够，得有 operate 权限（维护者及以上）；只是只读成员 → 403
		if err = store.requireOperate(ctx, tx, py.Str(repoID), viewer); err != nil {
			return err
		}
		if err = store.requireActive(ctx, tx, py.Str(repoID)); err != nil {
			return err
		}
		return store.requireWorkflowEnabled(ctx, tx, py.Str(repoID), py.Str(api.BodyGet(req.Body, "workflow_path")),
			"手动触发构建")
	})
	if err != nil {
		return nil, err
	}
	fullName, _ := repo.Get("full_name")
	provider, _ := repo.Get("provider")
	result, err := h.caller().Trigger(ctx, dispatch.TriggerInput{
		Repo:         py.Str(fullName),
		Ref:          py.Str(api.BodyGet(req.Body, "ref")),
		WorkflowPath: py.Str(api.BodyGet(req.Body, "workflow_path")),
		Inputs:       bodyModel(req.Body, "inputs"),
		Actor:        principal.ActorName(),
		Provider:     py.Str(provider),
	})
	if err != nil {
		return nil, err
	}
	return result.Dict(), nil
}

// rerun_run：重新触发一个已结束的 run → {run}，run 的形状同详情。请求体可为空（带了也不读）。
//
// 新 run 由接入层经 POST /v1/runs 建好之后才回来读；读不到时退一步把接入层给的引用原样返回（至少带着 run_id）。
func (h *handlers) rerunRun(ctx context.Context, req *api.Request) (any, error) {
	// run 编号的写法在开会话之前校验（权限与取消 / 放行相同，但写法不对时不用连库就回 422）
	if _, err := runs.ParseUUIDArg(req.Path["run_id"], "run_id"); err != nil {
		return nil, err
	}
	principal := req.Auth.Principal
	viewer := h.Viewer(principal)
	store := h.store()
	var target *runs.RerunTarget
	err := h.dispatchSession(ctx, func(tx pgx.Tx) error {
		var err error
		target, err = store.rerunTarget(ctx, tx, req.Path["run_id"], viewer)
		return err
	})
	if err != nil {
		return nil, err
	}
	// 出站调用放在会话之外
	replayed, err := h.caller().Replay(ctx, dispatch.ReplayInput{
		DeliveryID: target.DeliveryID,
		Actor:      principal.ActorName(),
		Workflow:   target.WorkflowPath,
		RerunOf:    target.RunID,
	})
	if err != nil {
		return nil, err
	}
	created, err := dispatch.NewRunRef(replayed, dispatch.ReplayBuiltNothing, &target.WorkflowPath)
	if err != nil {
		return nil, err
	}
	runID, _ := created.Get("run_id")
	var run *py.OD
	err = h.dispatchSession(ctx, func(tx pgx.Tx) error {
		var err error
		run, err = store.getRun(ctx, tx, py.Str(runID), viewer)
		return err
	})
	if err != nil {
		if e, ok := domain.AsError(err); !ok || e.Code != domain.CodeNotFound {
			return nil, err
		}
		// 不该发生（run 是刚刚建出来的）：退一步把接入层给的引用原样返回，至少带着 run_id
		slog.Warn(fmt.Sprintf("重新触发建出的 run %s 在库里读不到，按接入层给的引用返回", py.Str(runID)))
		run = created
	}
	return py.NewOD("run", run), nil
}
