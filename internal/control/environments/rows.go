package environments

import (
	"context"
	"strings"
	"time"

	"github.com/jackc/pgx/v5"

	"github.com/OpenHarmonyPCDeveloper/ohpcd-kernel/control"
	"github.com/OpenHarmonyPCDeveloper/ohpcd-kernel/control/authz"
	"github.com/OpenHarmonyPCDeveloper/ohpcd-kernel/control/domain"
	"github.com/OpenHarmonyPCDeveloper/ohpcd-kernel/control/repos"
	"github.com/OpenHarmonyPCDeveloper/ohpcd-kernel/py"
)

// ─────────────────────────────────────────────────────────────
// 环境行与对外字典
// ─────────────────────────────────────────────────────────────

// Row：_ENV_COLS 的一行（repo_environments 的一行）。
type Row struct {
	EnvID             control.UUID
	TenantID          control.UUID
	RepoID            control.UUID
	Name              string
	WaitTimerMin      *int64 // nil = 不等待
	PreventSelfReview bool
	AdminBypass       bool
	BranchPolicy      string
	CreatedBy         string
	CreatedAt         *time.Time
	UpdatedBy         *string
	UpdatedAt         *time.Time
}

// iso：repos._iso——时间 → ISO8601、UTC、Z 结尾；nil → nil。
func iso(t *time.Time) *string {
	if t == nil {
		return nil
	}
	out := isoformat(*t)
	return &out
}

// isoformat：astimezone(UTC).isoformat().replace("+00:00", "Z")——微秒为 0 不带小数位，否则 6 位。
func isoformat(t time.Time) string {
	t = t.UTC()
	if t.Nanosecond() == 0 {
		return t.Format("2006-01-02T15:04:05Z")
	}
	return t.Format("2006-01-02T15:04:05.000000Z")
}

// isoValue：iso 的值形式（给字典用）：nil → nil（JSON 的 null），否则字符串。
func isoValue(t *time.Time) any {
	if t == nil {
		return nil
	}
	return isoformat(*t)
}

// textValue：可空文本的值形式：nil → nil（JSON 的 null），否则字符串。
func textValue(p *string) any {
	if p == nil {
		return nil
	}
	return *p
}

// canConfigure：_can_configure——能不能配置这个仓库的环境。要求「有 operate 权限」（ADR-008）：
// 管理员（viewer 为空）什么都能做，成员按仓库里的角色判（负责人、维护者能配置，只读成员不能），判定在 repos
// （Membership.Can → authz）。
func canConfigure(repo *repos.RepoView) bool {
	return repo.Membership.Can(authz.PermOperate)
}

// reviewerName：审查者的用户名：去掉首尾空白、限长、不许控制字符；库里一律小写存。
func reviewerName(value any) (string, error) {
	text, ok := value.(string)
	if !ok || py.Strip(text) == "" {
		return "", domain.Validation("审查者的用户名不能为空").WithCode("environment_reviewer")
	}
	name := py.Strip(text)
	if py.Len(name) > MaxUsernameChars || envHasControlChars(name) {
		return "", domain.Validation("审查者的用户名过长或含控制字符").WithCode("environment_reviewer")
	}
	return py.Lower(name), nil
}

// envHasControlChars：any(ord(c) < 32 or ord(c) == 127 for c in text)。
func envHasControlChars(text string) bool {
	for _, r := range text {
		if r < 0x20 || r == 0x7f {
			return true
		}
	}
	return false
}

// UpdateInput：UpdateEnvironment 的入参——有哪个键，就是调用方给了哪一项（Python 那边是
// **body.model_dump(exclude_unset=True)）；值是 JSON 形状（wait_timer_min 的 nil 表示不等待）。
type UpdateInput map[string]any

// timerValue：wait_timer_min 的 JSON 形状：整数，或 nil（不等待）。
func timerValue(timer *int64) any {
	if timer == nil {
		return nil
	}
	return *timer
}

// envDict：_env_dict——环境（列表项或详情）。detail=true 时带审查者与分支规则。
func (s *Service) envDict(ctx context.Context, tx pgx.Tx, row *Row, detail bool) (*py.OD, error) {
	secretsCount, variablesCount, err := s.secretAndVariableCounts(ctx, tx, row)
	if err != nil {
		return nil, err
	}
	out := py.NewOD(
		"env_id", row.EnvID.String(),
		"repo_id", row.RepoID.String(),
		"name", row.Name,
		"wait_timer_min", timerValue(row.WaitTimerMin),
		"prevent_self_review", row.PreventSelfReview,
		"admin_bypass", row.AdminBypass,
		"branch_policy", row.BranchPolicy,
		"secrets_count", secretsCount,
		"variables_count", variablesCount,
		"created_by", row.CreatedBy,
		"created_at", isoValue(row.CreatedAt),
		"updated_by", textValue(row.UpdatedBy),
		"updated_at", isoValue(row.UpdatedAt),
	)
	if detail {
		reviewers, err := s.Reviewers(ctx, tx, row.EnvID)
		if err != nil {
			return nil, err
		}
		out.Set("reviewers", strsToAny(reviewers))
		rules, err := s.BranchRules(ctx, tx, row.EnvID)
		if err != nil {
			return nil, err
		}
		out.Set("branch_rules", odsToAny(rules))
	}
	return out, nil
}

// secretDict：_secret_dict——环境密钥的元数据：标签的最后一段是密钥名（库里一律大写）。没有值，也不该有。
func secretDict(label string, createdAt, updatedAt *time.Time, updatedBy *string) *py.OD {
	return py.NewOD(
		"name", label[strings.LastIndex(label, ":")+1:],
		"created_at", isoValue(createdAt),
		"updated_at", isoValue(updatedAt),
		"updated_by", textValue(updatedBy),
	)
}

func strsToAny(items []string) []any {
	out := make([]any, 0, len(items))
	for _, item := range items {
		out = append(out, item)
	}
	return out
}

func odsToAny(items []*py.OD) []any {
	out := make([]any, 0, len(items))
	for _, item := range items {
		out = append(out, item)
	}
	return out
}
