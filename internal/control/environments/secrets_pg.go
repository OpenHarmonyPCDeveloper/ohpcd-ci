package environments

import (
	"context"
	"errors"
	"fmt"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgtype"

	"github.com/OpenHarmonyPCDeveloper/ohpcd-ci/internal/control/cifeature"
	"github.com/OpenHarmonyPCDeveloper/ohpcd-kernel/control"
	"github.com/OpenHarmonyPCDeveloper/ohpcd-kernel/control/audit"
	"github.com/OpenHarmonyPCDeveloper/ohpcd-kernel/control/credential"
	"github.com/OpenHarmonyPCDeveloper/ohpcd-kernel/control/domain"
	"github.com/OpenHarmonyPCDeveloper/ohpcd-kernel/py"
)

// 环境密钥存在租户凭证库（secrets 表）里，标签写成 env:<环境 id>:<名字>（domain.EnvSecretLabel）。
var (
	secretCols       = "SELECT label, created_at, updated_at, updated_by FROM secrets"
	listSecretsStmt  = control.MustCompile(secretCols + " WHERE tenant_id = CAST(:tenant_id AS uuid) AND starts_with(label, :prefix) ORDER BY label")
	countSecretsStmt = control.MustCompile(
		"SELECT count(*) FROM secrets WHERE tenant_id = CAST(:tenant_id AS uuid) AND starts_with(label, :prefix)")
	getSecretStmt = control.MustCompile(
		secretCols + " WHERE tenant_id = CAST(:tenant_id AS uuid) AND label = :label")
	deleteSecretStmt = control.MustCompile(
		"DELETE FROM secrets WHERE tenant_id = CAST(:tenant_id AS uuid) AND label = :label RETURNING secret_id")
	deleteAllSecretsStmt = control.MustCompile(
		"DELETE FROM secrets WHERE tenant_id = CAST(:tenant_id AS uuid) AND starts_with(label, :prefix) " +
			"RETURNING secret_id")

	putVariableStmt = control.MustCompile(
		"INSERT INTO repo_environment_variables (env_id, name, value, updated_by, updated_at) " +
			"VALUES (CAST(:env_id AS uuid), :name, :value, :updated_by, :updated_at) " +
			"ON CONFLICT (env_id, name) DO UPDATE SET value = EXCLUDED.value, " +
			"updated_by = EXCLUDED.updated_by, updated_at = EXCLUDED.updated_at")
	deleteVariableStmt = control.MustCompile(
		"DELETE FROM repo_environment_variables WHERE env_id = CAST(:env_id AS uuid) AND name = :name RETURNING name")
)

// credential：凭证库；没接线是程序错误。
func (s *Service) credential() (*credential.Service, error) {
	if s.Credential == nil {
		return nil, &py.InternalError{Kind: "RuntimeError", Msg: "environments.Service 没有接凭证库（Credential）"}
	}
	return s.Credential, nil
}

// secretRow：_SECRET_COLS 的一行。
type secretRow struct {
	Label     string
	CreatedAt *time.Time
	UpdatedAt *time.Time
	UpdatedBy *string
}

// secretRowOf：按语句读一行密钥元数据；没有 → nil, nil。
func secretRowOf(ctx context.Context, tx pgx.Tx, stmt *control.Stmt, args map[string]any) (*secretRow, error) {
	values, err := stmt.Args(args)
	if err != nil {
		return nil, err
	}
	var r secretRow
	var created, updated pgtype.Timestamptz
	var updatedBy pgtype.Text
	err = tx.QueryRow(ctx, stmt.SQL, values...).Scan(&r.Label, &created, &updated, &updatedBy)
	if errors.Is(err, pgx.ErrNoRows) {
		return nil, nil
	}
	if err != nil {
		return nil, err
	}
	r.CreatedAt, r.UpdatedAt, r.UpdatedBy = timeOf(created), timeOf(updated), textOf(updatedBy)
	return &r, nil
}

// PutSecret：put_secret——新建或替换一个环境密钥（有 operate 权限的成员或管理员），同名即替换。返回元数据——
// 值写入后读不回。
//
// 名字或值不合规矩 → 422 validation_error（规则同仓库密钥）；新建时这个环境的密钥已达上限 → 409
// environment_secret_limit（替换已有的不计）。值经凭证库加密落库（StoreSecret，不记那边的审计），这里记
// environment.secret_stored——载荷只有仓库 id、环境 id 与名字。
func (s *Service) PutSecret(ctx context.Context, tx pgx.Tx, repoID, envID, name string, value any,
	viewer *string, actor string) (*py.OD, error) {
	if problem := domain.RepoSecretNameProblem(name); problem != "" {
		return nil, domain.Validation("name " + problem).WithCode("environment_secret_name")
	}
	if problem := domain.RepoSecretValueProblem(value); problem != "" {
		return nil, domain.Validation("value " + problem).WithCode("environment_secret_value")
	}
	row, _, err := s.environment(ctx, tx, repoID, envID, viewer, true, true)
	if err != nil {
		return nil, err
	}
	tenant := row.TenantID
	label := domain.EnvSecretLabel(row.EnvID.String(), name)
	args := map[string]any{"tenant_id": tenant, "label": label}
	existing, err := secretRowOf(ctx, tx, getSecretStmt, args)
	if err != nil {
		return nil, err
	}
	exists := existing != nil
	if !exists {
		count, err := queryCount(ctx, tx, countSecretsStmt,
			map[string]any{"tenant_id": tenant, "prefix": domain.EnvSecretLabelPrefix(row.EnvID.String())})
		if err != nil {
			return nil, err
		}
		if count >= domain.EnvMaxSecretsPerEnvironment {
			return nil, domain.Conflict(fmt.Sprintf("每个环境最多 %d 个密钥，请先删掉一个", domain.EnvMaxSecretsPerEnvironment)).
				WithCode("environment_secret_limit").WithDetailsOD("limit", domain.EnvMaxSecretsPerEnvironment)
		}
	}
	cred, err := s.credential()
	if err != nil {
		return nil, err
	}
	plaintext, _ := value.(string)
	by := actor
	if _, err := cred.StoreSecret(ctx, tx, tenant.String(), label, plaintext, nil, &by); err != nil {
		return nil, err
	}
	if _, err := audit.RecordSystem(ctx, tx, audit.Entry{
		Type:  cifeature.EnvironmentSecretStored,
		Actor: actor,
		Payload: py.NewOD("repo_id", row.RepoID.String(), "env_id", row.EnvID.String(),
			"name", domain.RepoSecretStoredName(name), "created", !exists),
	}); err != nil {
		return nil, err
	}
	stored, err := secretRowOf(ctx, tx, getSecretStmt, args)
	if err != nil {
		return nil, err
	}
	if stored == nil {
		// 刚写进去的行读不回：Python 那边是 .one() 抛 NoResultFound → 500
		return nil, &py.InternalError{Kind: "NoResultFound", Msg: "环境密钥写入后读不回: " + label}
	}
	out := secretDict(stored.Label, stored.CreatedAt, stored.UpdatedAt, stored.UpdatedBy)
	out.Set("created", !exists)
	return out, nil
}

// ListSecrets：list_secrets——某个环境的全部密钥，只有元数据——值与密文都不在这里。
func (s *Service) ListSecrets(ctx context.Context, tx pgx.Tx, repoID, envID string, viewer *string) ([]*py.OD, error) {
	row, _, err := s.environment(ctx, tx, repoID, envID, viewer, false, false)
	if err != nil {
		return nil, err
	}
	values, err := listSecretsStmt.Args(map[string]any{
		"tenant_id": row.TenantID, "prefix": domain.EnvSecretLabelPrefix(row.EnvID.String()),
	})
	if err != nil {
		return nil, err
	}
	rows, err := tx.Query(ctx, listSecretsStmt.SQL, values...)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	out := []*py.OD{}
	for rows.Next() {
		var r secretRow
		var created, updated pgtype.Timestamptz
		var updatedBy pgtype.Text
		if err := rows.Scan(&r.Label, &created, &updated, &updatedBy); err != nil {
			return nil, err
		}
		out = append(out, secretDict(r.Label, timeOf(created), timeOf(updated), textOf(updatedBy)))
	}
	return out, rows.Err()
}

// DeleteSecret：delete_secret——删除一个环境密钥（有 operate 权限的成员或管理员）。幂等：没有这个密钥也算成功。
//
// 删掉之后：还没派出去的作业引用它取到空串；已经发出去的授权换不到明文。
func (s *Service) DeleteSecret(ctx context.Context, tx pgx.Tx, repoID, envID, name string, viewer *string,
	actor string) (*py.OD, error) {
	if problem := domain.RepoSecretNameProblem(name); problem != "" {
		return nil, domain.Validation("name " + problem).WithCode("environment_secret_name")
	}
	row, _, err := s.environment(ctx, tx, repoID, envID, viewer, false, true)
	if err != nil {
		return nil, err
	}
	values, err := deleteSecretStmt.Args(map[string]any{
		"tenant_id": row.TenantID, "label": domain.EnvSecretLabel(row.EnvID.String(), name),
	})
	if err != nil {
		return nil, err
	}
	var gone control.UUID
	err = tx.QueryRow(ctx, deleteSecretStmt.SQL, values...).Scan(&gone)
	deleted := err == nil
	if err != nil && !errors.Is(err, pgx.ErrNoRows) {
		return nil, err
	}
	if deleted {
		if _, err := audit.RecordSystem(ctx, tx, audit.Entry{
			Type:  cifeature.EnvironmentSecretDeleted,
			Actor: actor,
			Payload: py.NewOD("repo_id", row.RepoID.String(), "env_id", row.EnvID.String(),
				"name", domain.RepoSecretStoredName(name)),
		}); err != nil {
			return nil, err
		}
	}
	return py.NewOD("name", domain.RepoSecretStoredName(name), "deleted", deleted), nil
}

// ─────────────────────────────────────────────────────────────
// 环境变量
// ─────────────────────────────────────────────────────────────

// PutVariable：put_variable——新建或替换一个环境变量（有 operate 权限的成员或管理员），同名即替换。
// → `{name, value, created}`。
//
// 名字或值不合规矩 → 422 validation_error；新建时已达上限 → 409 environment_variable_limit。
func (s *Service) PutVariable(ctx context.Context, tx pgx.Tx, repoID, envID, name string, value any,
	viewer *string, actor string) (*py.OD, error) {
	if problem := domain.EnvVariableNameProblem(name); problem != "" {
		return nil, domain.Validation("name " + problem).WithCode("environment_variable_name")
	}
	if problem := domain.EnvVariableValueProblem(value); problem != "" {
		return nil, domain.Validation("value " + problem).WithCode("environment_variable_value")
	}
	row, _, err := s.environment(ctx, tx, repoID, envID, viewer, true, true)
	if err != nil {
		return nil, err
	}
	existing, err := s.Variables(ctx, tx, row.EnvID)
	if err != nil {
		return nil, err
	}
	stored := domain.EnvStoredName(name)
	created := false
	if _, known := existing[stored]; !known {
		if int64(len(existing)) >= domain.EnvMaxVariablesPerEnvironment {
			return nil, domain.Conflict(fmt.Sprintf("每个环境最多 %d 个变量，请先删掉一个", domain.EnvMaxVariablesPerEnvironment)).
				WithCode("environment_variable_limit").WithDetailsOD("limit", domain.EnvMaxVariablesPerEnvironment)
		}
		created = true
	}
	plaintext, _ := value.(string)
	if err := execStmt(ctx, tx, putVariableStmt, map[string]any{
		"env_id": row.EnvID, "name": stored, "value": plaintext, "updated_by": actor, "updated_at": s.clock(),
	}); err != nil {
		return nil, err
	}
	if _, err := audit.RecordSystem(ctx, tx, audit.Entry{
		Type:    cifeature.EnvironmentVariableStored,
		Actor:   actor,
		Payload: py.NewOD("repo_id", row.RepoID.String(), "env_id", row.EnvID.String(), "name", stored, "created", created),
	}); err != nil {
		return nil, err
	}
	return py.NewOD("name", stored, "value", plaintext, "created", created), nil
}

// ListVariables：list_variables——某个环境的全部变量（明文值；它是配置，不是密钥）。
func (s *Service) ListVariables(ctx context.Context, tx pgx.Tx, repoID, envID string, viewer *string) ([]*py.OD, error) {
	row, _, err := s.environment(ctx, tx, repoID, envID, viewer, false, false)
	if err != nil {
		return nil, err
	}
	stored, err := s.Variables(ctx, tx, row.EnvID)
	if err != nil {
		return nil, err
	}
	out := []*py.OD{}
	for _, name := range sortedNames(stored) {
		out = append(out, py.NewOD("name", name, "value", stored[name]))
	}
	return out, nil
}

// DeleteVariable：delete_variable——删除一个环境变量（有 operate 权限的成员或管理员）。幂等 → `{name, deleted}`。
func (s *Service) DeleteVariable(ctx context.Context, tx pgx.Tx, repoID, envID, name string, viewer *string,
	actor string) (*py.OD, error) {
	if problem := domain.EnvVariableNameProblem(name); problem != "" {
		return nil, domain.Validation("name " + problem).WithCode("environment_variable_name")
	}
	row, _, err := s.environment(ctx, tx, repoID, envID, viewer, true, true)
	if err != nil {
		return nil, err
	}
	stored := domain.EnvStoredName(name)
	values, err := deleteVariableStmt.Args(map[string]any{"env_id": row.EnvID, "name": stored})
	if err != nil {
		return nil, err
	}
	var gone string
	err = tx.QueryRow(ctx, deleteVariableStmt.SQL, values...).Scan(&gone)
	deleted := err == nil
	if err != nil && !errors.Is(err, pgx.ErrNoRows) {
		return nil, err
	}
	if deleted {
		if _, err := audit.RecordSystem(ctx, tx, audit.Entry{
			Type:    cifeature.EnvironmentVariableDeleted,
			Actor:   actor,
			Payload: py.NewOD("repo_id", row.RepoID.String(), "env_id", row.EnvID.String(), "name", stored),
		}); err != nil {
			return nil, err
		}
	}
	return py.NewOD("name", stored, "deleted", deleted), nil
}
