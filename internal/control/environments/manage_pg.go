package environments

import (
	"context"
	"errors"
	"fmt"
	"sort"

	"github.com/jackc/pgx/v5"

	"github.com/OpenHarmonyPCDeveloper/ohpcd-ci/internal/control/cifeature"
	"github.com/OpenHarmonyPCDeveloper/ohpcd-kernel/control"
	"github.com/OpenHarmonyPCDeveloper/ohpcd-kernel/control/audit"
	"github.com/OpenHarmonyPCDeveloper/ohpcd-kernel/control/authz"
	"github.com/OpenHarmonyPCDeveloper/ohpcd-kernel/control/domain"
	"github.com/OpenHarmonyPCDeveloper/ohpcd-kernel/control/repos"
	"github.com/OpenHarmonyPCDeveloper/ohpcd-kernel/py"
)

// ─────────────────────────────────────────────────────────────
// SQL
// ─────────────────────────────────────────────────────────────

var (
	countEnvsStmt = control.MustCompile("SELECT count(*) FROM repo_environments WHERE repo_id = CAST(:repo_id AS uuid)")
	updateEnvStmt = control.MustCompile(
		"UPDATE repo_environments SET wait_timer_min = :wait_timer_min, prevent_self_review = :prevent_self_review, " +
			"admin_bypass = :admin_bypass, branch_policy = :branch_policy, updated_by = :updated_by, " +
			"updated_at = :updated_at WHERE env_id = CAST(:env_id AS uuid)")
	deleteEnvStmt = control.MustCompile("DELETE FROM repo_environments WHERE env_id = CAST(:env_id AS uuid) RETURNING name")

	deleteReviewersStmt = control.MustCompile("DELETE FROM repo_environment_reviewers WHERE env_id = CAST(:env_id AS uuid)")
	insertReviewerStmt  = control.MustCompile(
		"INSERT INTO repo_environment_reviewers (env_id, username) VALUES (CAST(:env_id AS uuid), :username)")

	insertRuleStmt = control.MustCompile(
		"INSERT INTO repo_environment_branch_rules (rule_id, env_id, ref_type, pattern, created_by) " +
			"VALUES (CAST(:rule_id AS uuid), CAST(:env_id AS uuid), :ref_type, :pattern, :created_by)")
	deleteRuleStmt = control.MustCompile(
		"DELETE FROM repo_environment_branch_rules WHERE env_id = CAST(:env_id AS uuid) " +
			"AND rule_id = CAST(:rule_id AS uuid) RETURNING rule_id")
)

// ─────────────────────────────────────────────────────────────
// 小工具
// ─────────────────────────────────────────────────────────────

// repos：仓库接入服务；没接线是程序错误。
func (s *Service) repos() (*repos.Service, error) {
	if s.Repos == nil {
		return nil, &py.InternalError{Kind: "RuntimeError", Msg: "environments.Service 没有接仓库接入服务（Repos）"}
	}
	return s.Repos, nil
}

// _repo：仓库行（按可见范围；不存在或不可见一律 404）。
func (s *Service) repo(ctx context.Context, tx pgx.Tx, repoID string, viewer *string, lock bool) (*repos.RepoView, error) {
	rs, err := s.repos()
	if err != nil {
		return nil, err
	}
	return rs.VisibleRepo(ctx, tx, repoID, viewer, lock)
}

// environment：_environment——这个仓库下的一个环境。读：按仓库的可见范围；配置（configure=true）：还要 E2 的权限。
func (s *Service) environment(ctx context.Context, tx pgx.Tx, repoID, envID string, viewer *string, lock, configure bool) (*Row, *repos.RepoView, error) {
	eid, err := repos.ParseUUIDArg(envID, "env_id")
	if err != nil {
		return nil, nil, err
	}
	repo, err := s.repo(ctx, tx, repoID, viewer, false)
	if err != nil {
		return nil, nil, err
	}
	stmt := getEnvStmt
	if lock {
		stmt = lockEnvStmt
	}
	row, err := envRow(ctx, tx, stmt, map[string]any{"repo_id": repo.RepoID, "env_id": eid})
	if err != nil {
		return nil, nil, err
	}
	if row == nil {
		return nil, nil, domain.NotFound("environment not found: " + envID)
	}
	if configure && !canConfigure(repo) {
		// 是成员但角色不够（只读成员）：403，错误码与仓库接入各入口一致，error 对象里带需要哪项权限
		return nil, nil, repos.RoleInsufficient(authz.PermOperate, repo.RepoID.String())
	}
	return row, repo, nil
}

// timerOf：wait_timer_min 的值 → 整数（nil 表示不等待）。调用前已经用 EnvWaitTimerProblem 校验过。
func timerOf(value any) (*int64, error) {
	if value == nil {
		return nil, nil
	}
	n, err := py.Int(value)
	if err != nil {
		return nil, err
	}
	return &n, nil
}

// ─────────────────────────────────────────────────────────────
// 环境本身
// ─────────────────────────────────────────────────────────────

// CreateEnvironment：create_environment——新建一个环境（有 operate 权限的成员或管理员）。同名（不分大小写）→
// 409 environment_exists。
//
// 仓库必须是已接入、未到期、未停用（409 repository_not_active）；名字不合规矩 → 422 validation_error；
// 这个仓库的环境已达上限 → 409 environment_limit。新建出来的环境没有任何规则、密钥与变量。
func (s *Service) CreateEnvironment(ctx context.Context, tx pgx.Tx, repoID string, name any, viewer *string,
	actor string) (*py.OD, error) {
	rid, err := repos.ParseUUIDArg(repoID, "repo_id")
	if err != nil {
		return nil, err
	}
	if problem := domain.EnvNameProblem(name); problem != "" {
		return nil, domain.Validation("name " + problem).WithCode("environment_name")
	}
	repo, err := s.repo(ctx, tx, rid.String(), viewer, true)
	if err != nil {
		return nil, err
	}
	if !canConfigure(repo) {
		return nil, repos.RoleInsufficient(authz.PermOperate, repo.RepoID.String())
	}
	if repo.State != "active" {
		return nil, domain.Conflict("仓库已停用或已到期，不能管理它的环境").WithCode("repository_not_active")
	}
	existing, err := envRow(ctx, tx, byNameStmt, map[string]any{"repo_id": rid, "fold": domain.EnvFold(name)})
	if err != nil {
		return nil, err
	}
	if existing != nil {
		return nil, domain.Conflict("已经有叫这个名字的环境了（名字不分大小写）").WithCode("environment_exists")
	}
	count, err := queryCount(ctx, tx, countEnvsStmt, map[string]any{"repo_id": rid})
	if err != nil {
		return nil, err
	}
	if count >= MaxEnvironmentsPerRepo {
		return nil, domain.Conflict(fmt.Sprintf("每个仓库最多 %d 个环境，请先删掉一个", MaxEnvironmentsPerRepo)).
			WithCode("environment_limit").WithDetailsOD("limit", MaxEnvironmentsPerRepo)
	}
	envID, err := control.NewUUID4()
	if err != nil {
		return nil, err
	}
	if err := execStmt(ctx, tx, insertEnvStmt, map[string]any{
		"env_id": envID, "tenant_id": repo.TenantID, "repo_id": repo.RepoID,
		"name": py.Strip(name.(string)), "created_by": actor,
	}); err != nil {
		return nil, err
	}
	if _, err := audit.RecordSystem(ctx, tx, audit.Entry{
		Type:    cifeature.EnvironmentCreated,
		Actor:   actor,
		Payload: py.NewOD("repo_id", rid.String(), "env_id", envID.String(), "name", py.Strip(name.(string))),
	}); err != nil {
		return nil, err
	}
	row, err := envRow(ctx, tx, getEnvStmt, map[string]any{"repo_id": repo.RepoID, "env_id": envID})
	if err != nil {
		return nil, err
	}
	if row == nil {
		// 刚写进去的行读不回：Python 那边是 .one() 抛 NoResultFound → 500
		return nil, &py.InternalError{Kind: "NoResultFound", Msg: "环境写入后读不回: " + envID.String()}
	}
	return s.envDict(ctx, tx, row, true)
}

// GetEnvironment：get_environment——一个环境的全部设置（审查者、分支规则、密钥与变量的个数）。不可见 → 404。
func (s *Service) GetEnvironment(ctx context.Context, tx pgx.Tx, repoID, envID string, viewer *string) (*py.OD, error) {
	row, _, err := s.environment(ctx, tx, repoID, envID, viewer, false, false)
	if err != nil {
		return nil, err
	}
	return s.envDict(ctx, tx, row, true)
}

// ListEnvironments：list_environments——某仓库的全部环境（不分大小写按名字排序），每项同详情。
// 停用 / 到期的仓库照样列得出。
func (s *Service) ListEnvironments(ctx context.Context, tx pgx.Tx, repoID string, viewer *string) ([]*py.OD, error) {
	repo, err := s.repo(ctx, tx, repoID, viewer, false)
	if err != nil {
		return nil, err
	}
	values, err := listEnvsStmt.Args(map[string]any{"repo_id": repo.RepoID})
	if err != nil {
		return nil, err
	}
	rows, err := tx.Query(ctx, listEnvsStmt.SQL, values...)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	// 先把行收齐、关掉游标，再逐个补审查者 / 分支规则 / 个数：同一条连接上游标还没读完时不能再发查询
	// （Python 那边是 .mappings().all() 一次取回全部行之后再逐行补）
	found := []*Row{}
	for rows.Next() {
		row, err := scanEnv(rows)
		if err != nil {
			return nil, err
		}
		found = append(found, row)
	}
	if err := rows.Err(); err != nil {
		return nil, err
	}
	rows.Close()
	out := []*py.OD{}
	for _, row := range found {
		item, err := s.envDict(ctx, tx, row, true)
		if err != nil {
			return nil, err
		}
		out = append(out, item)
	}
	return out, nil
}

// UpdateEnvironment：update_environment——改环境的保护规则（有 operate 权限的成员或管理员）。没给的项保持不变。
//
// wait_timer_min 给 nil = 不等待；1..43200 的整数，别的写法 → 422 validation_error。branch_policy 只收
// none / selected。返回改后的事实（同详情）。只有真正改了才写库、记审计。
func (s *Service) UpdateEnvironment(ctx context.Context, tx pgx.Tx, repoID, envID string, in UpdateInput,
	viewer *string, actor string) (*py.OD, error) {
	if value, given := in["wait_timer_min"]; given {
		if problem := domain.EnvWaitTimerProblem(value); problem != "" {
			return nil, domain.Validation("wait_timer_min " + problem).WithCode("environment_wait_timer")
		}
	}
	for _, key := range []string{"prevent_self_review", "admin_bypass"} {
		if value, given := in[key]; given {
			if _, isBool := value.(bool); !isBool {
				return nil, domain.Validation(key + " 必须是布尔值").WithCode("environment_flag")
			}
		}
	}
	if value, given := in["branch_policy"]; given {
		policy, isText := value.(string)
		if !isText || !containsString(domain.EnvBranchPolicies, policy) {
			return nil, domain.Validation("branch_policy 必须是 " + joinStrings(domain.EnvBranchPolicies, " 或 ") + " 之一").
				WithCode("environment_branch_policy")
		}
	}
	row, repo, err := s.environment(ctx, tx, repoID, envID, viewer, true, true)
	if err != nil {
		return nil, err
	}
	changed := py.NewOD()
	if value, given := in["wait_timer_min"]; given {
		want, err := timerOf(value)
		if err != nil {
			return nil, err
		}
		if !sameTimer(want, row.WaitTimerMin) {
			changed.Set("wait_timer_min", value)
		}
	}
	if value, given := in["prevent_self_review"]; given && value.(bool) != row.PreventSelfReview {
		changed.Set("prevent_self_review", value)
	}
	if value, given := in["admin_bypass"]; given && value.(bool) != row.AdminBypass {
		changed.Set("admin_bypass", value)
	}
	if value, given := in["branch_policy"]; given && value.(string) != row.BranchPolicy {
		changed.Set("branch_policy", value)
	}
	if len(changed.Keys) > 0 {
		// 以库里现有的值为底，只覆盖改了的那几项
		values := map[string]any{
			"env_id": row.EnvID, "wait_timer_min": row.WaitTimerMin, "prevent_self_review": row.PreventSelfReview,
			"admin_bypass": row.AdminBypass, "branch_policy": row.BranchPolicy, "updated_by": actor,
			"updated_at": s.clock(),
		}
		if v, ok := changed.Get("wait_timer_min"); ok {
			timer, err := timerOf(v)
			if err != nil {
				return nil, err
			}
			values["wait_timer_min"] = timer
		}
		if v, ok := changed.Get("prevent_self_review"); ok {
			values["prevent_self_review"] = v
		}
		if v, ok := changed.Get("admin_bypass"); ok {
			values["admin_bypass"] = v
		}
		if v, ok := changed.Get("branch_policy"); ok {
			values["branch_policy"] = v
		}
		if err := execStmt(ctx, tx, updateEnvStmt, values); err != nil {
			return nil, err
		}
		if _, err := audit.RecordSystem(ctx, tx, audit.Entry{
			Type: cifeature.EnvironmentUpdated, Actor: actor,
			Payload: py.NewOD("repo_id", repo.RepoID.String(), "env_id", row.EnvID.String(), "changed", changed),
		}); err != nil {
			return nil, err
		}
	}
	return s.GetEnvironment(ctx, tx, repoID, envID, viewer)
}

func sameTimer(want, stored *int64) bool {
	if want == nil || stored == nil {
		return want == nil && stored == nil
	}
	return *want == *stored
}

func containsString(list []string, s string) bool {
	for _, item := range list {
		if item == s {
			return true
		}
	}
	return false
}

func joinStrings(items []string, sep string) string {
	out := ""
	for i, item := range items {
		if i > 0 {
			out += sep
		}
		out += item
	}
	return out
}

// DeleteEnvironment：delete_environment——删除一个环境（有 operate 权限的成员或管理员）：连同它的环境密钥。
// 不可恢复。正因为它的规则在等待的作业会在下一轮推进时记失败（见 runs 包的部署闸门）。
func (s *Service) DeleteEnvironment(ctx context.Context, tx pgx.Tx, repoID, envID string, viewer *string,
	actor string) (*py.OD, error) {
	row, repo, err := s.environment(ctx, tx, repoID, envID, viewer, true, true)
	if err != nil {
		return nil, err
	}
	gone, err := deleteAllSecrets(ctx, tx, row.TenantID, domain.EnvSecretLabelPrefix(row.EnvID.String()))
	if err != nil {
		return nil, err
	}
	if err := execStmt(ctx, tx, deleteEnvStmt, map[string]any{"env_id": row.EnvID}); err != nil {
		return nil, err
	}
	if _, err := audit.RecordSystem(ctx, tx, audit.Entry{
		Type: cifeature.EnvironmentDeleted, Actor: actor,
		Payload: py.NewOD("repo_id", repo.RepoID.String(), "env_id", row.EnvID.String(), "name", row.Name,
			"secrets_deleted", int64(len(gone))),
	}); err != nil {
		return nil, err
	}
	return py.NewOD("env_id", row.EnvID.String(), "name", row.Name, "deleted", true,
		"secrets_deleted", int64(len(gone))), nil
}

// ─────────────────────────────────────────────────────────────
// 审查者与分支规则
// ─────────────────────────────────────────────────────────────

// SetReviewers：set_reviewers——整个替换环境的必需审查者（最多 6 个，重复的算一个）。返回改后的环境（同详情）。
func (s *Service) SetReviewers(ctx context.Context, tx pgx.Tx, repoID, envID string, usernames any, viewer *string,
	actor string) (*py.OD, error) {
	items, isList := usernames.([]any)
	if !isList {
		return nil, domain.Validation("reviewers 必须是用户名的数组").WithCode("environment_reviewers")
	}
	seen := map[string]bool{}
	names := []string{}
	for _, item := range items {
		name, err := reviewerName(item)
		if err != nil {
			return nil, err
		}
		if !seen[name] {
			seen[name] = true
			names = append(names, name)
		}
	}
	sort.Strings(names)
	if len(names) > domain.EnvMaxReviewers {
		return nil, domain.Validation(fmt.Sprintf("必需的审查者最多 %d 个", domain.EnvMaxReviewers)).
			WithCode("environment_reviewer_limit")
	}
	row, repo, err := s.environment(ctx, tx, repoID, envID, viewer, true, true)
	if err != nil {
		return nil, err
	}
	if err := execStmt(ctx, tx, deleteReviewersStmt, map[string]any{"env_id": row.EnvID}); err != nil {
		return nil, err
	}
	for _, name := range names {
		if err := execStmt(ctx, tx, insertReviewerStmt, map[string]any{"env_id": row.EnvID, "username": name}); err != nil {
			return nil, err
		}
	}
	if _, err := audit.RecordSystem(ctx, tx, audit.Entry{
		Type: cifeature.EnvironmentUpdated, Actor: actor,
		Payload: py.NewOD("repo_id", repo.RepoID.String(), "env_id", row.EnvID.String(),
			"changed", py.NewOD("reviewers", strsToAny(names))),
	}); err != nil {
		return nil, err
	}
	return s.GetEnvironment(ctx, tx, repoID, envID, viewer)
}

// AddBranchRule：add_branch_rule——加一条部署的分支 / 标签规则。同一种类、同一个模式已经有过 →
// 409 branch_rule_exists。规则只在环境的 branch_policy 是 selected 时起作用。
func (s *Service) AddBranchRule(ctx context.Context, tx pgx.Tx, repoID, envID string, refType, pattern any,
	viewer *string, actor string) (*py.OD, error) {
	if problem := domain.EnvPatternProblem(refType, pattern); problem != "" {
		return nil, domain.Validation(problem).WithCode("environment_branch_rule")
	}
	row, repo, err := s.environment(ctx, tx, repoID, envID, viewer, true, true)
	if err != nil {
		return nil, err
	}
	rules, err := s.BranchRules(ctx, tx, row.EnvID)
	if err != nil {
		return nil, err
	}
	for _, rule := range rules {
		sameType, _ := rule.Get("ref_type")
		samePattern, _ := rule.Get("pattern")
		if sameType == refType && samePattern == pattern {
			return nil, domain.Conflict("已经有这样一条规则了").WithCode("branch_rule_exists")
		}
	}
	if int64(len(rules)) >= domain.EnvMaxBranchRules {
		return nil, domain.Conflict(fmt.Sprintf("每个环境最多 %d 条分支与标签规则", domain.EnvMaxBranchRules)).
			WithCode("branch_rule_limit")
	}
	ruleID, err := control.NewUUID4()
	if err != nil {
		return nil, err
	}
	if err := execStmt(ctx, tx, insertRuleStmt, map[string]any{
		"rule_id": ruleID, "env_id": row.EnvID, "ref_type": refType, "pattern": pattern, "created_by": actor,
	}); err != nil {
		return nil, err
	}
	if _, err := audit.RecordSystem(ctx, tx, audit.Entry{
		Type: cifeature.EnvironmentUpdated, Actor: actor,
		Payload: py.NewOD("repo_id", repo.RepoID.String(), "env_id", row.EnvID.String(), "changed",
			py.NewOD("branch_rule_added", py.NewOD("ref_type", refType, "pattern", pattern))),
	}); err != nil {
		return nil, err
	}
	return py.NewOD("rule_id", ruleID.String(), "env_id", row.EnvID.String(), "ref_type", refType, "pattern", pattern), nil
}

// DeleteBranchRule：delete_branch_rule——删掉一条分支 / 标签规则（有 operate 权限的成员或管理员）。
// 幂等：没有这条规则也算成功 → {rule_id, deleted}。
func (s *Service) DeleteBranchRule(ctx context.Context, tx pgx.Tx, repoID, envID, ruleID string, viewer *string,
	actor string) (*py.OD, error) {
	row, repo, err := s.environment(ctx, tx, repoID, envID, viewer, true, true)
	if err != nil {
		return nil, err
	}
	rid, err := repos.ParseUUIDArg(ruleID, "rule_id")
	if err != nil {
		return nil, err
	}
	values, err := deleteRuleStmt.Args(map[string]any{"env_id": row.EnvID, "rule_id": rid})
	if err != nil {
		return nil, err
	}
	var gone control.UUID
	err = tx.QueryRow(ctx, deleteRuleStmt.SQL, values...).Scan(&gone)
	deleted := err == nil
	if err != nil && !errors.Is(err, pgx.ErrNoRows) {
		return nil, err
	}
	if deleted {
		if _, err := audit.RecordSystem(ctx, tx, audit.Entry{
			Type: cifeature.EnvironmentUpdated, Actor: actor,
			Payload: py.NewOD("repo_id", repo.RepoID.String(), "env_id", row.EnvID.String(),
				"changed", py.NewOD("branch_rule_deleted", rid.String())),
		}); err != nil {
			return nil, err
		}
	}
	return py.NewOD("rule_id", rid.String(), "deleted", deleted), nil
}

// deleteAllSecrets：_DELETE_ALL_SECRETS——删掉一个环境全部的环境密钥，返回被删的 secret_id。
func deleteAllSecrets(ctx context.Context, tx pgx.Tx, tenantID control.UUID, prefix string) ([]control.UUID, error) {
	values, err := deleteAllSecretsStmt.Args(map[string]any{"tenant_id": tenantID, "prefix": prefix})
	if err != nil {
		return nil, err
	}
	rows, err := tx.Query(ctx, deleteAllSecretsStmt.SQL, values...)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	out := []control.UUID{}
	for rows.Next() {
		var id control.UUID
		if err := rows.Scan(&id); err != nil {
			return nil, err
		}
		out = append(out, id)
	}
	return out, rows.Err()
}
