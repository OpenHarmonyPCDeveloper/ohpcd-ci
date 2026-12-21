package environments

import (
	"context"
	"errors"
	"sort"
	"strings"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgtype"

	"github.com/OpenHarmonyPCDeveloper/ohpcd-ci/internal/control/cifeature"
	"github.com/OpenHarmonyPCDeveloper/ohpcd-kernel/control"
	"github.com/OpenHarmonyPCDeveloper/ohpcd-kernel/control/audit"
	"github.com/OpenHarmonyPCDeveloper/ohpcd-kernel/control/domain"
	"github.com/OpenHarmonyPCDeveloper/ohpcd-kernel/control/repos"
	"github.com/OpenHarmonyPCDeveloper/ohpcd-kernel/py"
)

// ─────────────────────────────────────────────────────────────
// SQL
// ─────────────────────────────────────────────────────────────

// envCols：_ENV_COLS——环境行的各栏（各条查询在它后面接 WHERE / ORDER BY）。
const envCols = "SELECT e.env_id, e.tenant_id, e.repo_id, e.name, e.wait_timer_min, e.prevent_self_review, " +
	"e.admin_bypass, e.branch_policy, e.created_by, e.created_at, e.updated_by, e.updated_at FROM repo_environments e "

var (
	getEnvStmt = control.MustCompile(envCols +
		"WHERE e.repo_id = CAST(:repo_id AS uuid) AND e.env_id = CAST(:env_id AS uuid)")
	lockEnvStmt = control.MustCompile(envCols +
		"WHERE e.repo_id = CAST(:repo_id AS uuid) AND e.env_id = CAST(:env_id AS uuid) FOR UPDATE OF e")
	getEnvAnyRepoStmt = control.MustCompile(envCols + "WHERE e.env_id = CAST(:env_id AS uuid)")
	byNameStmt        = control.MustCompile(envCols +
		"WHERE e.repo_id = CAST(:repo_id AS uuid) AND lower(e.name) = :fold")
	listEnvsStmt = control.MustCompile(envCols +
		"WHERE e.repo_id = CAST(:repo_id AS uuid) ORDER BY lower(e.name), e.env_id")
	insertEnvStmt = control.MustCompile(
		"INSERT INTO repo_environments (env_id, tenant_id, repo_id, name, created_by) " +
			"VALUES (CAST(:env_id AS uuid), CAST(:tenant_id AS uuid), CAST(:repo_id AS uuid), :name, :created_by)")

	reviewersStmt = control.MustCompile(
		"SELECT username FROM repo_environment_reviewers WHERE env_id = CAST(:env_id AS uuid) ORDER BY username")

	// ruleCols：_RULE_COLS——分支规则的各栏。
	ruleCols      = "SELECT rule_id, ref_type, pattern, created_by, created_at FROM repo_environment_branch_rules WHERE env_id = CAST(:env_id AS uuid) "
	listRulesStmt = control.MustCompile(ruleCols + "ORDER BY ref_type, pattern, rule_id")
	variablesStmt = control.MustCompile(
		"SELECT name, value, updated_by, updated_at FROM repo_environment_variables " +
			"WHERE env_id = CAST(:env_id AS uuid) ORDER BY name")
	secretNamesStmt = control.MustCompile(
		"SELECT label FROM secrets WHERE tenant_id = CAST(:tenant_id AS uuid) AND starts_with(label, :prefix)")
	envCountsStmt = control.MustCompile(
		"SELECT (SELECT count(*) FROM secrets WHERE tenant_id = CAST(:tenant_id AS uuid) " +
			"AND starts_with(label, :prefix)) AS secrets, " +
			"(SELECT count(*) FROM repo_environment_variables WHERE env_id = CAST(:env_id AS uuid)) AS variables")
)

// ─────────────────────────────────────────────────────────────
// 查询小工具
// ─────────────────────────────────────────────────────────────

// execStmt：执行一条不取结果的语句。
func execStmt(ctx context.Context, tx pgx.Tx, stmt *control.Stmt, args map[string]any) error {
	values, err := stmt.Args(args)
	if err != nil {
		return err
	}
	_, err = tx.Exec(ctx, stmt.SQL, values...)
	return err
}

// queryCount：count 语句 → 总数。
func queryCount(ctx context.Context, tx pgx.Tx, stmt *control.Stmt, args map[string]any) (int64, error) {
	values, err := stmt.Args(args)
	if err != nil {
		return 0, err
	}
	var total int64
	err = tx.QueryRow(ctx, stmt.SQL, values...).Scan(&total)
	return total, err
}

// scanEnv：环境行各栏 → Row。
func scanEnv(row pgx.Row) (*Row, error) {
	var r Row
	var timer pgtype.Int4
	var created, updated pgtype.Timestamptz
	var updatedBy pgtype.Text
	err := row.Scan(&r.EnvID, &r.TenantID, &r.RepoID, &r.Name, &timer, &r.PreventSelfReview, &r.AdminBypass,
		&r.BranchPolicy, &r.CreatedBy, &created, &updatedBy, &updated)
	if err != nil {
		return nil, err
	}
	if timer.Valid {
		minutes := int64(timer.Int32)
		r.WaitTimerMin = &minutes
	}
	r.CreatedAt, r.UpdatedAt, r.UpdatedBy = timeOf(created), timeOf(updated), textOf(updatedBy)
	return &r, nil
}

func timeOf(ts pgtype.Timestamptz) *time.Time {
	if !ts.Valid {
		return nil
	}
	t := ts.Time
	return &t
}

func textOf(t pgtype.Text) *string {
	if !t.Valid {
		return nil
	}
	s := t.String
	return &s
}

// envRow：按语句读一行环境；没有 → nil, nil。
func envRow(ctx context.Context, tx pgx.Tx, stmt *control.Stmt, args map[string]any) (*Row, error) {
	values, err := stmt.Args(args)
	if err != nil {
		return nil, err
	}
	row, err := scanEnv(tx.QueryRow(ctx, stmt.SQL, values...))
	if errors.Is(err, pgx.ErrNoRows) {
		return nil, nil
	}
	return row, err
}

// ─────────────────────────────────────────────────────────────
// 调度闸门用的几个读函数（不按调用方的可见范围：调用方是控制面自己）
// ─────────────────────────────────────────────────────────────

// secretAndVariableCounts：_secret_and_variable_counts——这个环境有几个密钥、几个变量。
func (s *Service) secretAndVariableCounts(ctx context.Context, tx pgx.Tx, row *Row) (int64, int64, error) {
	values, err := envCountsStmt.Args(map[string]any{
		"tenant_id": row.TenantID, "prefix": domain.EnvSecretLabelPrefix(row.EnvID.String()), "env_id": row.EnvID,
	})
	if err != nil {
		return 0, 0, err
	}
	var secrets, variables int64
	if err := tx.QueryRow(ctx, envCountsStmt.SQL, values...).Scan(&secrets, &variables); err != nil {
		return 0, 0, err
	}
	return secrets, variables, nil
}

// ByID：by_id——按编号取环境；已删除返回 nil, nil。编号写法不对 → 422（env_id 必须是 UUID）。
func (s *Service) ByID(ctx context.Context, tx pgx.Tx, envID string) (*Row, error) {
	eid, err := repos.ParseUUIDArg(envID, "env_id")
	if err != nil {
		return nil, err
	}
	return envRow(ctx, tx, getEnvAnyRepoStmt, map[string]any{"env_id": eid})
}

// Resolve：resolve——工作流引用的环境：按名字找这个仓库的环境；没有就建一个（没有任何规则，见包说明）。
// 创建人是 workflow，审计载荷里带 auto: true。
func (s *Service) Resolve(ctx context.Context, tx pgx.Tx, tenantID, repoID control.UUID, name string) (*Row, error) {
	fold := domain.EnvFold(name)
	row, err := envRow(ctx, tx, byNameStmt, map[string]any{"repo_id": repoID, "fold": fold})
	if err != nil {
		return nil, err
	}
	if row != nil {
		return row, nil
	}
	envID, err := control.NewUUID4()
	if err != nil {
		return nil, err
	}
	created := false
	// 存档点：撞上唯一索引时只回滚这一条插入，外层事务（正在推进的 run）照常可用
	err = control.InSavepoint(ctx, tx, func(sp pgx.Tx) error {
		return execStmt(ctx, sp, insertEnvStmt, map[string]any{
			"env_id": envID, "tenant_id": tenantID, "repo_id": repoID,
			"name": py.Strip(name), "created_by": AutoCreatedBy,
		})
	})
	if err == nil {
		created = true
	} else if !control.IsIntegrityError(err) {
		return nil, err
	}
	// 撞上唯一索引：同一个仓库里同时有两个 run 引用了同一个还不存在的环境，另一个事务刚建好，
	// 下面按名字取它那一条
	if created {
		if _, err := audit.RecordSystem(ctx, tx, audit.Entry{
			Type:    cifeature.EnvironmentCreated,
			Actor:   AutoCreatedBy,
			Payload: py.NewOD("repo_id", repoID.String(), "env_id", envID.String(), "name", py.Strip(name), "auto", true),
		}); err != nil {
			return nil, err
		}
	}
	row, err = envRow(ctx, tx, byNameStmt, map[string]any{"repo_id": repoID, "fold": fold})
	if err != nil {
		return nil, err
	}
	if row == nil {
		return nil, domain.Conflict("环境 " + name + " 刚被建好又找不到了，请重试").WithCode("environment_missing")
	}
	return row, nil
}

// Reviewers：reviewers——必需的审查者（用户名，小写）。
func (s *Service) Reviewers(ctx context.Context, tx pgx.Tx, envID control.UUID) ([]string, error) {
	values, err := reviewersStmt.Args(map[string]any{"env_id": envID})
	if err != nil {
		return nil, err
	}
	rows, err := tx.Query(ctx, reviewersStmt.SQL, values...)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	out := []string{}
	for rows.Next() {
		var name string
		if err := rows.Scan(&name); err != nil {
			return nil, err
		}
		out = append(out, name)
	}
	return out, rows.Err()
}

// BranchRules：branch_rules——选定的分支与标签规则：[{rule_id, ref_type, pattern, created_by, created_at}]。
func (s *Service) BranchRules(ctx context.Context, tx pgx.Tx, envID control.UUID) ([]*py.OD, error) {
	values, err := listRulesStmt.Args(map[string]any{"env_id": envID})
	if err != nil {
		return nil, err
	}
	rows, err := tx.Query(ctx, listRulesStmt.SQL, values...)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	out := []*py.OD{}
	for rows.Next() {
		var ruleID control.UUID
		var refType, pattern, createdBy string
		var created pgtype.Timestamptz
		if err := rows.Scan(&ruleID, &refType, &pattern, &createdBy, &created); err != nil {
			return nil, err
		}
		out = append(out, py.NewOD("rule_id", ruleID.String(), "ref_type", refType, "pattern", pattern,
			"created_by", createdBy, "created_at", isoValue(timeOf(created))))
	}
	return out, rows.Err()
}

// SecretNames：secret_names——这个环境有哪些密钥（库里的大写名字）。
func (s *Service) SecretNames(ctx context.Context, tx pgx.Tx, tenantID, envID control.UUID) (map[string]bool, error) {
	values, err := secretNamesStmt.Args(map[string]any{
		"tenant_id": tenantID, "prefix": domain.EnvSecretLabelPrefix(envID.String()),
	})
	if err != nil {
		return nil, err
	}
	rows, err := tx.Query(ctx, secretNamesStmt.SQL, values...)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	out := map[string]bool{}
	for rows.Next() {
		var label string
		if err := rows.Scan(&label); err != nil {
			return nil, err
		}
		out[label[strings.LastIndex(label, ":")+1:]] = true
	}
	return out, rows.Err()
}

// Variables：variables——这个环境的变量：{大写名字: 值}。
func (s *Service) Variables(ctx context.Context, tx pgx.Tx, envID control.UUID) (map[string]string, error) {
	values, err := variablesStmt.Args(map[string]any{"env_id": envID})
	if err != nil {
		return nil, err
	}
	rows, err := tx.Query(ctx, variablesStmt.SQL, values...)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	out := map[string]string{}
	for rows.Next() {
		var name, value string
		var updatedBy pgtype.Text
		var updated pgtype.Timestamptz
		if err := rows.Scan(&name, &value, &updatedBy, &updated); err != nil {
			return nil, err
		}
		out[name] = value
	}
	return out, rows.Err()
}

// sortedNames：sorted(stored)——变量（或别的名字表）的名字按字典序。
func sortedNames(stored map[string]string) []string {
	names := make([]string, 0, len(stored))
	for name := range stored {
		names = append(names, name)
	}
	sort.Strings(names)
	return names
}
