package ciapi

// CI 功能包在接口层的登记（设计文档 docs/server-split.md 第 6.1、6.4 节）。CI 的 33 条路由与处理器在这里登记（ciRoutes；
// 工位侧取源码包、换限时下载地址两条任务级接口逐条标了 TaskLevel），装配时并进路由表（route_register.go）。

import (
	"context"
	_ "embed"
	"errors"

	"github.com/jackc/pgx/v5"

	"github.com/OpenHarmonyPCDeveloper/ohpcd-kernel/control/api"
	"github.com/OpenHarmonyPCDeveloper/ohpcd-kernel/control/lease"

	"github.com/OpenHarmonyPCDeveloper/ohpcd-ci/internal/control/cifeature"
	"github.com/OpenHarmonyPCDeveloper/ohpcd-ci/internal/control/dispatch"
	"github.com/OpenHarmonyPCDeveloper/ohpcd-ci/internal/control/environments"
	"github.com/OpenHarmonyPCDeveloper/ohpcd-ci/internal/control/runs"
	"github.com/OpenHarmonyPCDeveloper/ohpcd-kernel/py"
	"github.com/OpenHarmonyPCDeveloper/ohpcd-kernel/pydvalid"
)

// CIName：CI 功能包登记给内核时用的名字（取自 cifeature.Name，审计事件名等不依赖接口层的登记内容也在那里）。
const CIName = cifeature.Name

// Services：CI 的处理器要用的、CI 自己的服务。内核的服务（调度、登记、凭据、仓库登记、产物目录）在内核的
// api.Services 里，经处理器基类（*api.Handlers）交给处理器。
type Services struct {
	Runs         *runs.Service
	Dispatch     *dispatch.Service
	Environments *environments.Service
	// SourceDirect：源码直连的总开关开没开（cifeature.Settings.SourceDirect）。
	SourceDirect bool
}

// Feature：CI 在接口层登记的内容。装配层把它放进 CI 的登记（app.Feature）里，再交给 api.Services.RegisterFeature：
//   - 路由与处理器（ciRoutes）；
//   - CI 的任务（作业）终结之后的同步处理——完成、失败、取消、验收下了结论、审批被拒，都在同一个事务里把对应的作业与
//     运行收口（runs.Service.SettleSafe）；同步没做成的部分由 CI 自己的周期工作补上；
//   - 认领之后加在应答末尾的 source（协议 1.2），与开始执行时记作业的开始时间（见 api.Feature 的 Claimed、Started）；
//   - 构建记录的读取入口（RunReader）：内核的匿名只读接口经它读 CI 的表；
//   - CI 的 14 个请求体模型（body_models.go），按类名取模型的入口在内核。
//
// base 是内核的处理器基类（api.NewHandlerBase）；运行服务没接上时在这里报错。
func Feature(base *api.Handlers, svc *Services) (api.Feature, error) {
	if svc.Runs == nil {
		return api.Feature{}, errors.New("ciapi: 登记 CI 功能包之前要先接好运行服务（Services.Runs）")
	}
	h := newHandlers(base, svc)
	return ciFeature(h), nil
}

// newHandlers：CI 的处理器（见 handlers.go）。
func newHandlers(base *api.Handlers, svc *Services) *handlers {
	return &handlers{
		Handlers:     base,
		Runs:         svc.Runs,
		Dispatch:     svc.Dispatch,
		Environments: svc.Environments,
		services:     svc,
	}
}

// ciFeature：CI 向接口层登记的全部内容。不核对服务接没接（不连库的测试直接用它登记）。
func ciFeature(h *handlers) api.Feature {
	return api.Feature{
		Name: CIName,
		// 路由前缀：构建运行、仓库下的工作流 / 手动触发 / 环境，与匿名的构建汇总。前缀按路径的段写（/v1/runs 之下是 /v1/runs 与
		// /v1/runs/…，见 route_register.go 的 underPrefix）。/v1/repo-access/ 下面其余的接口是内核的仓库登记，所以前缀写到这几段
		// 为止；/v1/public/ 下的四条匿名只读接口处理器在 handlers_ci_portal.go，归内核（设计文档第 3.3 节），构建汇总这一条
		// 是例外——数字来自构建的表，归本功能包，所以前缀只写到它这一条路径
		RoutePrefixes: []string{
			"/v1/runs",
			"/v1/repo-access/{repo_id}/workflows",
			"/v1/repo-access/{repo_id}/dispatch",
			"/v1/repo-access/{repo_id}/environments",
			"/v1/public/runs/summary",
		},
		Routes: ciRoutes(h),
		Sync: []api.SyncFunc{func(ctx context.Context, tx pgx.Tx, change api.TaskChange) error {
			return h.Runs.SettleSafe(ctx, tx, change.TaskID, change.Conclusion)
		}},
		// 认领应答末尾的 source（协议 1.2）：这条任务能不能让工位直接向托管平台取源码（handlers_source_direct.go）
		Claimed: h.claimTail,
		// 开始执行：任务是 CI 的作业派出来的时，作业记下开始时间
		Started: []api.StartedFunc{func(ctx context.Context, tx pgx.Tx, f lease.Fenced) error {
			return h.Runs.MarkJobStarted(ctx, tx, f.TaskID)
		}},
		Runs:       runReader{runs: h.Runs},
		BodyModels: ciBodyModels,
		// 接口文档里 CI 的那一部分（static/openapi-ci.json，补充的写法见内核 openapi_overlay.go 开头的规矩）：构建的排队
		// 原因整条，作业日志接口后加的三个查询参数。其余 CI 的接口录在原文里（static/openapi.json）
		OpenAPI: ciOpenAPI,
	}
}

// ciOpenAPI：CI 登记的接口文档那一部分。
//
//go:embed static/openapi-ci.json
var ciOpenAPI []byte

// OpenAPI：CI 登记的接口文档那一部分。登记入口（ohpcd-ci/ci）在只给声明的情形里也要交出它，所以在这里给出。
func OpenAPI() []byte { return ciOpenAPI }

// runReader：构建记录的读取入口（api.RunReader）——内核的匿名只读接口经它读 CI 的表。形状与登录后的接口相同，只是不按人
// 过滤：可见范围已由调用方限定在一个对外展示的仓库里。
type runReader struct{ runs *runs.Service }

func (r runReader) RepoRuns(ctx context.Context, tx pgx.Tx, in api.RunListInput) ([]*py.OD, int64, error) {
	noActor := ""
	return r.runs.ListRuns(ctx, tx, runs.ListRunsInput{
		RepoID: &in.RepoID, Status: &in.Status, Conclusion: &in.Conclusion, WorkflowPath: &in.WorkflowPath,
		Branch: &in.Branch, Actor: &noActor, Viewer: nil, Limit: &in.Limit, Offset: &in.Offset,
	})
}

func (r runReader) Run(ctx context.Context, tx pgx.Tx, runID string, attempt *int64) (*py.OD, error) {
	return r.runs.GetRun(ctx, tx, runID, nil, attempt)
}

func (r runReader) JobTask(ctx context.Context, tx pgx.Tx, runID, jobID string, viewer *string) (string, error) {
	return r.runs.JobLogTask(ctx, tx, runID, jobID, viewer)
}

// ciRoutes：CI 登记的路由，按登记的先后。每条排在它的锚点（After，内核的一条路由）之后，
// 并进路由表之后的顺序与拆分之前相同（AI 仓库根包的 before_split_test.go 逐条比对）。参数的写法见 routes.go。
func ciRoutes(h *handlers) []api.Route {
	return []api.Route{
		// 手动触发入口：列出仓库里的工作流、手动触发一个（工作流文件在托管平台上，由接入层去取）
		{Name: "list_repo_workflows", Portal: true, Handler: h.listRepoWorkflows, After: "resume_repo_access",
			Path: "/v1/repo-access/{repo_id}/workflows", Methods: []string{"GET"}, InSchema: api.Documented,
			Deps:        []string{"require_user_or_service"},
			PathParams:  []api.Param{api.PathParam("repo_id")},
			QueryParams: []api.Param{{Name: "ref", Alias: "ref", Type: pydvalid.StrOf(1, 200).Opt()}}},
		// 工作流的停用 / 启用（Actions 的 Disable workflow / Enable workflow）：状态记在控制面
		{Name: "set_workflow_state", Portal: true, Handler: h.setWorkflowState, After: "resume_repo_access",
			BodyLimit: api.LimitSmall,
			Path:      "/v1/repo-access/{repo_id}/workflows/state", Methods: []string{"PUT"}, InSchema: api.Documented,
			Deps:       []string{"require_user_or_service"},
			PathParams: []api.Param{api.PathParam("repo_id")},
			Body:       api.RequiredBody("WorkflowStateBody")},
		{Name: "dispatch_repo", Portal: true, Handler: h.dispatchRepo, After: "resume_repo_access",
			BodyLimit: api.LimitBig,
			Path:      "/v1/repo-access/{repo_id}/dispatch", Methods: []string{"POST"}, InSchema: api.Documented,
			Deps:       []string{"require_user_or_service"},
			PathParams: []api.Param{api.PathParam("repo_id")},
			Body:       api.RequiredBody("RepoDispatchBody")},

		// 环境（Actions 的 deployment environment）：环境本身、必需的审查者、部署的分支与标签、环境密钥与环境变量。
		// 只有登录的门户用户能用；新建 / 修改 / 删除要有 operate 权限（负责人、维护者）或管理员（ADR-008）
		{Name: "list_environments", Portal: true, Handler: h.listEnvironments, After: "forge_token_for_ingress",
			Path: "/v1/repo-access/{repo_id}/environments", Methods: []string{"GET"}, InSchema: api.Documented,
			Deps:       []string{"require_user"},
			PathParams: []api.Param{api.PathParam("repo_id")}},
		{Name: "create_environment", Portal: true, Handler: h.createEnvironment, After: "forge_token_for_ingress",
			BodyLimit: api.LimitSmall,
			Path:      "/v1/repo-access/{repo_id}/environments", Methods: []string{"POST"}, InSchema: api.Documented,
			Deps:       []string{"require_user"},
			PathParams: []api.Param{api.PathParam("repo_id")},
			Body:       api.RequiredBody("EnvironmentBody")},
		{Name: "get_environment", Portal: true, Handler: h.getEnvironment, After: "forge_token_for_ingress",
			Path: "/v1/repo-access/{repo_id}/environments/{env_id}", Methods: []string{"GET"}, InSchema: api.Documented,
			Deps:       []string{"require_user"},
			PathParams: []api.Param{api.PathParam("repo_id"), api.PathParam("env_id")}},
		{Name: "update_environment", Portal: true, Handler: h.updateEnvironment, After: "forge_token_for_ingress",
			BodyLimit: api.LimitSmall,
			Path:      "/v1/repo-access/{repo_id}/environments/{env_id}", Methods: []string{"PATCH"}, InSchema: api.Documented,
			Deps:       []string{"require_user"},
			PathParams: []api.Param{api.PathParam("repo_id"), api.PathParam("env_id")},
			Body:       api.RequiredBody("EnvironmentUpdateBody")},
		{Name: "delete_environment", Portal: true, Handler: h.deleteEnvironment, After: "forge_token_for_ingress",
			Path: "/v1/repo-access/{repo_id}/environments/{env_id}", Methods: []string{"DELETE"}, InSchema: api.Documented,
			Deps:       []string{"require_user"},
			PathParams: []api.Param{api.PathParam("repo_id"), api.PathParam("env_id")}},
		{Name: "set_reviewers", Portal: true, Handler: h.setReviewers, After: "forge_token_for_ingress",
			BodyLimit: api.LimitSmall,
			Path:      "/v1/repo-access/{repo_id}/environments/{env_id}/reviewers", Methods: []string{"PUT"}, InSchema: api.Documented,
			Deps:       []string{"require_user"},
			PathParams: []api.Param{api.PathParam("repo_id"), api.PathParam("env_id")},
			Body:       api.RequiredBody("EnvironmentReviewersBody")},
		{Name: "add_branch_rule", Portal: true, Handler: h.addBranchRule, After: "forge_token_for_ingress",
			BodyLimit: api.LimitSmall,
			Path:      "/v1/repo-access/{repo_id}/environments/{env_id}/branch-rules", Methods: []string{"POST"}, InSchema: api.Documented,
			Deps:       []string{"require_user"},
			PathParams: []api.Param{api.PathParam("repo_id"), api.PathParam("env_id")},
			Body:       api.RequiredBody("EnvironmentBranchRuleBody")},
		{Name: "delete_branch_rule", Portal: true, Handler: h.deleteBranchRule, After: "forge_token_for_ingress",
			Path: "/v1/repo-access/{repo_id}/environments/{env_id}/branch-rules/{rule_id}", Methods: []string{"DELETE"}, InSchema: api.Documented,
			Deps:       []string{"require_user"},
			PathParams: []api.Param{api.PathParam("repo_id"), api.PathParam("env_id"), api.PathParam("rule_id")}},
		{Name: "list_secrets", Portal: true, Handler: h.listSecrets, After: "forge_token_for_ingress",
			Path: "/v1/repo-access/{repo_id}/environments/{env_id}/secrets", Methods: []string{"GET"}, InSchema: api.Documented,
			Deps:       []string{"require_user"},
			PathParams: []api.Param{api.PathParam("repo_id"), api.PathParam("env_id")}},
		{Name: "put_secret", Portal: true, Handler: h.putSecret, After: "forge_token_for_ingress",
			BodyLimit: api.LimitSecret,
			Path:      "/v1/repo-access/{repo_id}/environments/{env_id}/secrets/{name}", Methods: []string{"PUT"}, InSchema: api.Documented,
			Deps:       []string{"require_user"},
			PathParams: []api.Param{api.PathParam("repo_id"), api.PathParam("env_id"), api.PathParam("name")},
			Body:       api.RequiredBody("RepoSecretBody")},
		{Name: "delete_secret", Portal: true, Handler: h.deleteSecret, After: "forge_token_for_ingress",
			Path: "/v1/repo-access/{repo_id}/environments/{env_id}/secrets/{name}", Methods: []string{"DELETE"}, InSchema: api.Documented,
			Deps:       []string{"require_user"},
			PathParams: []api.Param{api.PathParam("repo_id"), api.PathParam("env_id"), api.PathParam("name")}},
		{Name: "list_variables", Portal: true, Handler: h.listVariables, After: "forge_token_for_ingress",
			Path: "/v1/repo-access/{repo_id}/environments/{env_id}/variables", Methods: []string{"GET"}, InSchema: api.Documented,
			Deps:       []string{"require_user"},
			PathParams: []api.Param{api.PathParam("repo_id"), api.PathParam("env_id")}},
		{Name: "put_variable", Portal: true, Handler: h.putVariable, After: "forge_token_for_ingress",
			BodyLimit: api.LimitSecret,
			Path:      "/v1/repo-access/{repo_id}/environments/{env_id}/variables/{name}", Methods: []string{"PUT"}, InSchema: api.Documented,
			Deps:       []string{"require_user"},
			PathParams: []api.Param{api.PathParam("repo_id"), api.PathParam("env_id"), api.PathParam("name")},
			Body:       api.RequiredBody("EnvironmentVariableBody")},
		{Name: "delete_variable", Portal: true, Handler: h.deleteVariable, After: "forge_token_for_ingress",
			Path: "/v1/repo-access/{repo_id}/environments/{env_id}/variables/{name}", Methods: []string{"DELETE"}, InSchema: api.Documented,
			Deps:       []string{"require_user"},
			PathParams: []api.Param{api.PathParam("repo_id"), api.PathParam("env_id"), api.PathParam("name")}},
		// 工位按任务取源码包（Runner 内置的 actions/checkout 向控制面要；控制面回调接入层去取，边读边转发）
		{Name: "source_archive", Handler: h.sourceArchive, After: "upload_job_log",
			TaskLevel: true,
			Path:      "/v1/runners/tasks/{task_id}/source/archive", Methods: []string{"GET"}, InSchema: api.Documented,
			Deps:       api.WorkerDeps,
			PathParams: []api.Param{api.PathParam("task_id")},
			QueryParams: []api.Param{
				{Name: "ref", Alias: "ref", Type: api.StrMax(200).Opt()},
				{Name: "sha", Alias: "sha", Type: api.StrMax(64).Opt()},
			}},
		// 换限时下载地址（Runner 协议 1.2 的任务级接口；处理器在 handlers_source_direct.go）。无请求体；
		// 做法同协议 1.1 的那五条：鉴权依赖相同、不进接口文档（静态文件），路由上标的是 TaskLevel 与 MinProtocolMinor: 2
		{Name: "source_ticket", Handler: h.sourceTicket, After: "upload_job_log",
			TaskLevel: true, MinProtocolMinor: 2,
			Path: "/v1/runners/tasks/{task_id}/source-ticket", Methods: []string{"POST"},
			Deps: api.WorkerDeps, PathParams: []api.Param{api.PathParam("task_id")}},

		// runs
		{Name: "create_run", Portal: true, Handler: h.createRun, After: "ask_approval",
			BodyLimit: api.LimitRun,
			Path:      "/v1/runs", Methods: []string{"POST"}, InSchema: api.Documented,
			Deps: []string{"require_admin_or_service"}, Body: api.RequiredBody("CreateRunBody")},
		{Name: "list_runs", Portal: true, Handler: h.listRuns, After: "ask_approval",
			Path: "/v1/runs", Methods: []string{"GET"}, InSchema: api.Documented,
			Deps: []string{"require_user_or_service"},
			QueryParams: []api.Param{api.OptStr("repo_id"), api.OptStr("status"), api.OptStr("conclusion"),
				api.OptStr("workflow_path"), api.OptStr("branch"), api.OptStr("actor"),
				api.QLimit(50, 1, 200), api.QOffset()}},
		// 详情与作业列表的 attempt：看第几次尝试；不给是最新一次（?attempt=0 / x / 1.5 都是 422）
		{Name: "get_run", Portal: true, Handler: h.getRun, After: "ask_approval",
			Path: "/v1/runs/{run_id}", Methods: []string{"GET"}, InSchema: api.Documented,
			Deps:        []string{"require_user_or_service"},
			PathParams:  []api.Param{api.PathParam("run_id")},
			QueryParams: []api.Param{api.QAttempt()}},
		{Name: "list_jobs", Portal: true, Handler: h.listJobs, After: "ask_approval",
			Path: "/v1/runs/{run_id}/jobs", Methods: []string{"GET"}, InSchema: api.Documented,
			Deps:        []string{"require_user_or_service"},
			PathParams:  []api.Param{api.PathParam("run_id")},
			QueryParams: []api.Param{api.QAttempt()}},
		// 作业日志接口有三个可选的分段查询参数（分段取，见 handlers_runs.go 的 getJobLog）。它们不在路由金样里，
		// 所以标成 newQuery——管线照常解析与校验（不是整数、负数、超上限都是 422），只是不与金样比对
		{Name: "get_job_log", Portal: true, Handler: h.getJobLog, After: "ask_approval",
			Path: "/v1/runs/{run_id}/jobs/{job_id}/log", Methods: []string{"GET"}, InSchema: api.Documented,
			Deps:        []string{"require_user_or_service"},
			PathParams:  []api.Param{api.PathParam("run_id"), api.PathParam("job_id")},
			QueryParams: []api.Param{api.OptIntAtLeast("offset", 0), api.OptInt("limit", 0, JobLogPageMaxLines), api.OptInt("tail", 0, JobLogPageMaxLines)},
			NewQuery:    3},
		// 取消 / 放行 / 重新运行 / 重新触发：管理员、服务令牌，或该 run 所属仓库里有 operate 权限的成员（可见范围在处理器里判，
		// 别人 404）
		{Name: "cancel_run", Portal: true, Handler: h.cancelRun, After: "ask_approval",
			BodyLimit: api.LimitSmall,
			Path:      "/v1/runs/{run_id}/cancel", Methods: []string{"POST"}, InSchema: api.Documented,
			Deps:       []string{"require_user_or_service"},
			PathParams: []api.Param{api.PathParam("run_id")},
			Body:       api.OptionalBody("CancelBody")},
		{Name: "approve_run", Portal: true, Handler: h.approveRun, After: "ask_approval",
			BodyLimit: api.LimitTiny,
			Path:      "/v1/runs/{run_id}/approve", Methods: []string{"POST"}, InSchema: api.Documented,
			Deps:       []string{"require_user_or_service"},
			PathParams: []api.Param{api.PathParam("run_id")}},
		// 重新运行（同一次运行多出一次尝试）：请求体 {scope, job_id} 可以省略（= 全部作业）
		{Name: "rerun_attempt", Portal: true, Handler: h.rerunAttempt, After: "ask_approval",
			BodyLimit: api.LimitSmall,
			Path:      "/v1/runs/{run_id}/attempts", Methods: []string{"POST"}, InSchema: api.Documented,
			Deps:       []string{"require_user_or_service"},
			PathParams: []api.Param{api.PathParam("run_id")},
			Body:       api.OptionalBody("RerunBody")},
		// 重新触发没有请求体参数（带了也不读）：建出新的 run 由接入层完成，见 handlers_dispatch.go
		{Name: "rerun_run", Portal: true, Handler: h.rerunRun, After: "ask_approval",
			BodyLimit: api.LimitSmall,
			Path:      "/v1/runs/{run_id}/rerun", Methods: []string{"POST"}, InSchema: api.Documented,
			Deps:       []string{"require_user_or_service"},
			PathParams: []api.Param{api.PathParam("run_id")}},
		// 待审的部署（环境的保护规则）：看要登录（按可见范围）；批准 / 拒绝要的是这个环境的必需审查者；绕过只要管理员
		{Name: "list_pending_deployments", Portal: true, Handler: h.listPendingDeployments, After: "ask_approval",
			Path: "/v1/runs/{run_id}/pending-deployments", Methods: []string{"GET"}, InSchema: api.Documented,
			Deps:       []string{"require_user"},
			PathParams: []api.Param{api.PathParam("run_id")}},
		{Name: "review_pending_deployments", Portal: true, Handler: h.reviewPendingDeployments, After: "ask_approval",
			BodyLimit: api.LimitSmall,
			Path:      "/v1/runs/{run_id}/pending-deployments", Methods: []string{"POST"}, InSchema: api.Documented,
			Deps:       []string{"require_user"},
			PathParams: []api.Param{api.PathParam("run_id")},
			Body:       api.RequiredBody("PendingDeploymentBody")},
		{Name: "bypass_pending_deployments", Portal: true, Handler: h.bypassPendingDeployments, After: "ask_approval",
			BodyLimit: api.LimitSmall,
			Path:      "/v1/runs/{run_id}/pending-deployments/bypass", Methods: []string{"POST"}, InSchema: api.Documented,
			Deps:       []string{"require_admin"},
			PathParams: []api.Param{api.PathParam("run_id")},
			Body:       api.RequiredBody("PendingDeploymentBypassBody")},

		// 构建的排队原因：还在排队的作业各卡在哪一项——只读的诊断，给运行页说明「为什么没有工位来领」。
		// 登录用户按可见范围看（与构建详情相同）。
		{Name: "get_run_queue_reasons", Portal: true, Handler: h.getRunQueueReasons, After: "get_public_job_log",
			Path: "/v1/runs/{run_id}/queue-reasons", Methods: []string{"GET"}, InSchema: api.Documented,
			Deps:       []string{"require_user"},
			PathParams: []api.Param{api.PathParam("run_id")}},

		// 对外展示的仓库的构建汇总：门户的总览页用。匿名（不要登录），只给汇总数字，不带仓库名
		// （handlers_run_summary.go）。路径的形状与构建详情（/v1/public/runs/{run_id}）相抵，而路由是先登记的先对上，
		// 所以这条排在公开仓库的构建列表之后——在构建详情之前；换锚点要先看它是不是还在构建详情之前。
		{Name: "public_run_summary", Portal: true, Handler: h.publicRunSummary, After: "list_public_repo_runs",
			Path: "/v1/public/runs/summary", Methods: []string{"GET"}, InSchema: api.Documented},
	}
}
