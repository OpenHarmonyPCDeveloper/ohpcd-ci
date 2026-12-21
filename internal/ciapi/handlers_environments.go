package ciapi

// 环境 API：环境本身、必需的审查者、部署的分支与标签、环境密钥与环境变量
// 的 14 条路由，加上 runs API 里待审部署的三条（看 / 批准或拒绝 / 管理员绕过）。
//
// 环境是 Actions 的 deployment environment：作业写了 `environment: <名字>`，要等这个环境的保护规则都过了才跑，
// 并且只拿到这个环境的密钥与变量。规则见 environments 包的说明。
//
// 谁能看、谁能动（可见范围与仓库接入模块是同一条约定，换算在 handlers_repo_access.go 的 viewer）：
//   - 只有登录的门户用户能用，服务令牌不行——环境的规则该由人来定；
//   - 看得到这个仓库的登录用户能列出环境、看它的设置与环境变量；
//   - 新建、修改、删除要有 operate 权限（负责人、维护者）或管理员（ADR-008）；不是成员 404（不可见），是成员但角色不够 403。

import (
	"context"

	"github.com/jackc/pgx/v5"

	"github.com/OpenHarmonyPCDeveloper/ohpcd-ci/internal/control/environments"
	"github.com/OpenHarmonyPCDeveloper/ohpcd-kernel/control/api"
	"github.com/OpenHarmonyPCDeveloper/ohpcd-kernel/py"
)

// ─────────────────────────────────────────────────────────────
// 环境本身
// ─────────────────────────────────────────────────────────────

// list_environments：某仓库的全部环境（按名字排序），每项带它的规则、审查者、分支规则、密钥与变量的个数。
// 仓库不存在 / 不可见 → 404。
func (h *handlers) listEnvironments(ctx context.Context, req *api.Request) (any, error) {
	viewer := h.Viewer(req.Auth.Principal)
	var items []*py.OD
	err := h.Tx(ctx, func(tx pgx.Tx) error {
		var err error
		items, err = h.Environments.ListEnvironments(ctx, tx, req.Path["repo_id"], viewer)
		return err
	})
	if err != nil {
		return nil, err
	}
	return py.NewOD("items", api.NonNil(items)), nil
}

// create_environment：新建一个环境（有 operate 权限的成员或管理员）→ 新环境的全部设置。
func (h *handlers) createEnvironment(ctx context.Context, req *api.Request) (any, error) {
	principal := req.Auth.Principal
	var item *py.OD
	err := h.Tx(ctx, func(tx pgx.Tx) error {
		var err error
		item, err = h.Environments.CreateEnvironment(ctx, tx, req.Path["repo_id"], api.BodyGet(req.Body, "name"),
			h.Viewer(principal), principal.ActorName())
		return err
	})
	if err != nil {
		return nil, err
	}
	return item, nil
}

// get_environment：一个环境的全部设置（规则、必需的审查者、部署的分支与标签、密钥与变量的个数）。不可见 → 404。
func (h *handlers) getEnvironment(ctx context.Context, req *api.Request) (any, error) {
	var item *py.OD
	err := h.Tx(ctx, func(tx pgx.Tx) error {
		var err error
		item, err = h.Environments.GetEnvironment(ctx, tx, req.Path["repo_id"], req.Path["env_id"],
			h.Viewer(req.Auth.Principal))
		return err
	})
	if err != nil {
		return nil, err
	}
	return item, nil
}

// update_environment：改环境的保护规则（有 operate 权限的成员或管理员）→ 改后的设置。
//
// 能改的四项：wait_timer_min（等待计时器，分钟；null = 不等待）、prevent_self_review（禁止批准自己触发的构建）、
// admin_bypass（允许管理员绕过）、branch_policy（none = 不限制 / selected = 选定的分支与标签）。请求体里没给的项
// 保持不变——哪些项是给了的看 Request.Given。
func (h *handlers) updateEnvironment(ctx context.Context, req *api.Request) (any, error) {
	principal := req.Auth.Principal
	in := environments.UpdateInput{}
	for _, key := range []string{"wait_timer_min", "prevent_self_review", "admin_bypass", "branch_policy"} {
		if req.Given[key] {
			value, _ := req.Body.Get(key)
			in[key] = value
		}
	}
	var item *py.OD
	err := h.Tx(ctx, func(tx pgx.Tx) error {
		var err error
		item, err = h.Environments.UpdateEnvironment(ctx, tx, req.Path["repo_id"], req.Path["env_id"], in,
			h.Viewer(principal), principal.ActorName())
		return err
	})
	if err != nil {
		return nil, err
	}
	return item, nil
}

// delete_environment：删除一个环境（有 operate 权限的成员或管理员）：连同它的环境密钥，不可恢复。
// → `{env_id, name, deleted, secrets_deleted}`。其他人 404（不可见）。
func (h *handlers) deleteEnvironment(ctx context.Context, req *api.Request) (any, error) {
	principal := req.Auth.Principal
	var item *py.OD
	err := h.Tx(ctx, func(tx pgx.Tx) error {
		var err error
		item, err = h.Environments.DeleteEnvironment(ctx, tx, req.Path["repo_id"], req.Path["env_id"],
			h.Viewer(principal), principal.ActorName())
		return err
	})
	if err != nil {
		return nil, err
	}
	return item, nil
}

// ─────────────────────────────────────────────────────────────
// 审查者与分支规则
// ─────────────────────────────────────────────────────────────

// set_reviewers：整个替换环境的必需审查者（有 operate 权限的成员或管理员）→ 改后的设置（同详情）。
func (h *handlers) setReviewers(ctx context.Context, req *api.Request) (any, error) {
	principal := req.Auth.Principal
	var item *py.OD
	err := h.Tx(ctx, func(tx pgx.Tx) error {
		var err error
		item, err = h.Environments.SetReviewers(ctx, tx, req.Path["repo_id"], req.Path["env_id"],
			api.BodyGet(req.Body, "reviewers"), h.Viewer(principal), principal.ActorName())
		return err
	})
	if err != nil {
		return nil, err
	}
	return item, nil
}

// add_branch_rule：加一条「选定的分支与标签」规则（有 operate 权限的成员或管理员）→ `{rule_id, env_id, ref_type, pattern}`。
func (h *handlers) addBranchRule(ctx context.Context, req *api.Request) (any, error) {
	principal := req.Auth.Principal
	var item *py.OD
	err := h.Tx(ctx, func(tx pgx.Tx) error {
		var err error
		item, err = h.Environments.AddBranchRule(ctx, tx, req.Path["repo_id"], req.Path["env_id"],
			api.BodyGet(req.Body, "ref_type"), api.BodyGet(req.Body, "pattern"), h.Viewer(principal), principal.ActorName())
		return err
	})
	if err != nil {
		return nil, err
	}
	return item, nil
}

// delete_branch_rule：删掉一条分支 / 标签规则（有 operate 权限的成员或管理员）。幂等 → `{rule_id, deleted}`。其他人 404。
func (h *handlers) deleteBranchRule(ctx context.Context, req *api.Request) (any, error) {
	principal := req.Auth.Principal
	var item *py.OD
	err := h.Tx(ctx, func(tx pgx.Tx) error {
		var err error
		item, err = h.Environments.DeleteBranchRule(ctx, tx, req.Path["repo_id"], req.Path["env_id"],
			req.Path["rule_id"], h.Viewer(principal), principal.ActorName())
		return err
	})
	if err != nil {
		return nil, err
	}
	return item, nil
}

// ─────────────────────────────────────────────────────────────
// 环境密钥与环境变量
// ─────────────────────────────────────────────────────────────

// list_secrets：某个环境的全部密钥，只有元数据（名字、更新时间、更新人）。看得到这个仓库的登录用户都能看。
func (h *handlers) listSecrets(ctx context.Context, req *api.Request) (any, error) {
	viewer := h.Viewer(req.Auth.Principal)
	var items []*py.OD
	err := h.Tx(ctx, func(tx pgx.Tx) error {
		var err error
		items, err = h.Environments.ListSecrets(ctx, tx, req.Path["repo_id"], req.Path["env_id"], viewer)
		return err
	})
	if err != nil {
		return nil, err
	}
	return py.NewOD("items", api.NonNil(items)), nil
}

// put_secret：新建或替换一个环境密钥（有 operate 权限的成员或管理员），同名即替换。值原样交给服务函数。
func (h *handlers) putSecret(ctx context.Context, req *api.Request) (any, error) {
	principal := req.Auth.Principal
	var item *py.OD
	err := h.Tx(ctx, func(tx pgx.Tx) error {
		var err error
		item, err = h.Environments.PutSecret(ctx, tx, req.Path["repo_id"], req.Path["env_id"], req.Path["name"],
			api.BodyGet(req.Body, "value"), h.Viewer(principal), principal.ActorName())
		return err
	})
	if err != nil {
		return nil, err
	}
	return item, nil
}

// delete_secret：删除一个环境密钥（有 operate 权限的成员或管理员）。幂等 → `{name, deleted}`。其他人 404。
func (h *handlers) deleteSecret(ctx context.Context, req *api.Request) (any, error) {
	principal := req.Auth.Principal
	var item *py.OD
	err := h.Tx(ctx, func(tx pgx.Tx) error {
		var err error
		item, err = h.Environments.DeleteSecret(ctx, tx, req.Path["repo_id"], req.Path["env_id"],
			req.Path["name"], h.Viewer(principal), principal.ActorName())
		return err
	})
	if err != nil {
		return nil, err
	}
	return item, nil
}

// list_variables：某个环境的全部变量（明文值）→ `{items: [{name, value}]}`。
func (h *handlers) listVariables(ctx context.Context, req *api.Request) (any, error) {
	viewer := h.Viewer(req.Auth.Principal)
	var items []*py.OD
	err := h.Tx(ctx, func(tx pgx.Tx) error {
		var err error
		items, err = h.Environments.ListVariables(ctx, tx, req.Path["repo_id"], req.Path["env_id"], viewer)
		return err
	})
	if err != nil {
		return nil, err
	}
	return py.NewOD("items", api.NonNil(items)), nil
}

// put_variable：新建或替换一个环境变量（有 operate 权限的成员或管理员），同名即替换 → `{name, value, created}`。
func (h *handlers) putVariable(ctx context.Context, req *api.Request) (any, error) {
	principal := req.Auth.Principal
	var item *py.OD
	err := h.Tx(ctx, func(tx pgx.Tx) error {
		var err error
		item, err = h.Environments.PutVariable(ctx, tx, req.Path["repo_id"], req.Path["env_id"], req.Path["name"],
			api.BodyGet(req.Body, "value"), h.Viewer(principal), principal.ActorName())
		return err
	})
	if err != nil {
		return nil, err
	}
	return item, nil
}

// delete_variable：删除一个环境变量（有 operate 权限的成员或管理员）。幂等 → `{name, deleted}`。其他人 404。
func (h *handlers) deleteVariable(ctx context.Context, req *api.Request) (any, error) {
	principal := req.Auth.Principal
	var item *py.OD
	err := h.Tx(ctx, func(tx pgx.Tx) error {
		var err error
		item, err = h.Environments.DeleteVariable(ctx, tx, req.Path["repo_id"], req.Path["env_id"],
			req.Path["name"], h.Viewer(principal), principal.ActorName())
		return err
	})
	if err != nil {
		return nil, err
	}
	return item, nil
}

// ─────────────────────────────────────────────────────────────
// 待审的部署（环境的保护规则）
// 作业写了 environment 时，它要等环境的必需审查者批准、等待计时器到了才跑（GitHub「Deployment protection
// rules」）。进展记在作业的 deployment 里（见 runs 包的部署闸门），这里是人来看、来批准 / 拒绝 / 绕过的入口。
// ─────────────────────────────────────────────────────────────

// list_pending_deployments：一个 run 里在等保护规则的部署（GitHub「Get pending deployments」）→ `{items}`，
// 按环境分组。
//
// 任何登录用户都能看，按可见范围：普通用户只看自己是成员的仓库上的 run，看不见 404。例外是必需的审查者——
// 这个 run 里有作业在等的环境，他是其必需审查者时，即使平时看不见这个仓库，也看得到那几个环境的待审部署。
// 服务令牌不行（身份依赖是 require_user）。
func (h *handlers) listPendingDeployments(ctx context.Context, req *api.Request) (any, error) {
	principal := req.Auth.Principal
	var items []*py.OD
	err := h.Tx(ctx, func(tx pgx.Tx) error {
		var err error
		items, err = h.Runs.PendingDeployments(ctx, tx, req.Path["run_id"], h.Viewer(principal), py.Strp(userName(principal)))
		return err
	})
	if err != nil {
		return nil, err
	}
	return py.NewOD("items", api.NonNil(items)), nil
}

// review_pending_deployments：必需的审查者批准 / 拒绝在等的部署（GitHub「Approve or reject pending deployments」）。
// 请求体：environment_ids（要处理的环境编号）、state（approved / rejected）、comment（评论，必填）。
// → `{items}`：处理之后还在等的部署（同 GET）；全部通过之后是空数组。
func (h *handlers) reviewPendingDeployments(ctx context.Context, req *api.Request) (any, error) {
	principal := req.Auth.Principal
	var items []*py.OD
	err := h.Tx(ctx, func(tx pgx.Tx) error {
		var err error
		items, err = h.Runs.ReviewPendingDeployments(ctx, tx, req.Path["run_id"],
			api.StrList(api.BodyGet(req.Body, "environment_ids")), py.Str(api.BodyGet(req.Body, "state")),
			py.Str(api.BodyGet(req.Body, "comment")), h.Viewer(principal), userName(principal))
		return err
	})
	if err != nil {
		return nil, err
	}
	return py.NewOD("items", api.NonNil(items)), nil
}

// bypass_pending_deployments：管理员绕过保护规则，让在等的作业直接开始（GitHub 的「Start all waiting jobs」）。
// 请求体：environment_ids、comment（必填）。→ `{items}`：处理之后还在等的部署。
func (h *handlers) bypassPendingDeployments(ctx context.Context, req *api.Request) (any, error) {
	principal := req.Auth.Principal
	var items []*py.OD
	err := h.Tx(ctx, func(tx pgx.Tx) error {
		var err error
		items, err = h.Runs.BypassPendingDeployments(ctx, tx, req.Path["run_id"],
			api.StrList(api.BodyGet(req.Body, "environment_ids")), py.Str(api.BodyGet(req.Body, "comment")), principal.ActorName())
		return err
	})
	if err != nil {
		return nil, err
	}
	return py.NewOD("items", api.NonNil(items)), nil
}

// userName：门户用户的用户名。用到它的路由身份依赖是 require_user，principal
// 只会是门户用户；别的东西走到这里说明路由表的身份依赖写错了。
func userName(principal api.Principal) string {
	user, ok := principal.(*api.User)
	if !ok {
		panic(&py.InternalError{Kind: "AttributeError", Msg: "'" + py.TypeName(principal) + "' object has no attribute 'username'"})
	}
	return user.Username
}
