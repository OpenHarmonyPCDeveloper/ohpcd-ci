package runs

// 构建记录页在控制面的只读部分（不连库）：run / 作业字典的字段、列表的筛选与可见范围、
// run 详情 / 作业 / 日志定位的可见范围判定。
//
// 走库的端到端（真 PG 上的列表过滤、取消 / 放行权限、日志上传与读取）在 api 包的 build_records_pgtest_test.go；
// 这里用一个小假事务按语句特征回预设的行，只为钉住服务层的判定与拼出来的 SQL。

import (
	"context"
	"encoding/json"
	"fmt"
	"reflect"
	"regexp"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgtype"

	"github.com/OpenHarmonyPCDeveloper/ohpcd-kernel/control"
	"github.com/OpenHarmonyPCDeveloper/ohpcd-kernel/control/domain"
	"github.com/OpenHarmonyPCDeveloper/ohpcd-kernel/control/repos"
	"github.com/OpenHarmonyPCDeveloper/ohpcd-kernel/py"
)

const (
	brRunID    = "11111111-2222-4334-8444-555555555555"
	brJobID    = "aaaaaaaa-bbbb-4ccc-8ddd-eeeeeeeeeeee"
	brTaskID   = "3f2a9c4e-5b1d-4e6f-8a7b-9c0d1e2f3a4b"
	brRepoID   = "0b1c2d3e-4f50-4a6b-8c7d-8e9f0a1b2c3d"
	brTenantID = "0000cafe-0000-4000-8000-000000000001"
)

var brNow = time.Date(2026, 12, 6, 12, 0, 0, 0, time.UTC)

// brUUID：样本里的 UUID。
func brUUID(t *testing.T, text string) control.UUID {
	t.Helper()
	id, err := control.ParseUUID(text)
	if err != nil {
		t.Fatalf("样本里的 UUID %q 解析不了：%v", text, err)
	}
	return id
}

// brEvent：一段 JSON 原文解成事件 / spec 这样的 JSON 形状。
func brEvent(t *testing.T, literal string) any {
	t.Helper()
	v, err := py.DecodeJSONOrdered([]byte(literal))
	if err != nil {
		t.Fatalf("样本不是合法 JSON：%v\n%s", err, literal)
	}
	return v
}

// brJSON：JSON 形状的值的紧凑写法（做相等断言用）。
func brJSON(t *testing.T, v any) string {
	t.Helper()
	text, err := py.Dumps(v)
	if err != nil {
		t.Fatalf("%s 编不成 JSON：%v", py.Repr(v), err)
	}
	return text
}

// brWant：断言 got == want（按 JSON 文本比）。
func brWant(t *testing.T, what string, got, want any) {
	t.Helper()
	if brJSON(t, got) != brJSON(t, want) {
		t.Errorf("%s：得到 %s，应为 %s", what, brJSON(t, got), brJSON(t, want))
	}
}

// brPick：取出 od 里的几个键（保持 od 的键序；od 里没有的键不出现）。
func brPick(od *py.OD, keys ...string) *py.OD {
	out := py.NewOD()
	for _, key := range keys {
		if v, ok := od.Get(key); ok {
			out.Set(key, v)
		}
	}
	return out
}

// brRunRow：Python 的 run_row(**over)。
func brRunRow(t *testing.T, over func(r *runRow)) *runRow {
	t.Helper()
	r := &runRow{
		runID:        brUUID(t, brRunID),
		tenantID:     brUUID(t, brTenantID),
		repoID:       brUUID(t, brRepoID),
		runNumber:    7,
		runAttempt:   1,
		provider:     "atomgit",
		deliveryID:   "d-1",
		eventName:    "push",
		event:        brEvent(t, `{"name": "push", "delivery_id": "d-1", "ref": "refs/heads/main", "actor": "octocat", "head_sha": "`+strings.Repeat("a", 40)+`"}`),
		workflowPath: ".github/workflows/ci.yml",
		workflowName: py.Strp("ci"),
		headSHA:      strings.Repeat("a", 40),
		headRef:      "refs/heads/main",
		displayTitle: py.Strp("feat: hello"),
		status:       "queued",
		createdBy:    "service:ingress",
		createdAt:    &brNow,
		startedAt:    &brNow,
		updatedAt:    &brNow,
		// 没有被请求取消、没有并发组是零值；排队方式缺省是 single
		concurrencyQueue: "single",
	}
	if over != nil {
		over(r)
	}
	return r
}

// brJobRow：Python 的 job_row(**over)。
func brJobRow(t *testing.T, over func(j *jobRow)) *jobRow {
	t.Helper()
	j := &jobRow{
		jobID:      brUUID(t, brJobID),
		runID:      brUUID(t, brRunID),
		tenantID:   brUUID(t, brTenantID),
		key:        "build",
		name:       "build (ubuntu-latest, 18)",
		taskID:     brUUID(t, brTaskID),
		spec:       brEvent(t, `{"key": "build", "matrix": {"os": "ubuntu-latest", "node": 18}, "strategy": {}}`),
		needs:      []any{},
		status:     "queued",
		outputs:    py.NewOD(),
		position:   0,
		startedAt:  &brNow,
		taskStatus: py.Strp("running"),
	}
	if over != nil {
		over(j)
	}
	return j
}

// ─────────────────────────────────────────────────────────────
// run 字典的新字段
// ─────────────────────────────────────────────────────────────

// brHeader：run 字典里的四个新字段。
func brHeader(t *testing.T, over func(r *runRow)) *py.OD {
	t.Helper()
	return brPick(runDict(brRunRow(t, over), nil, nil), "actor", "ref_name", "ref_type", "pull_number")
}

var (
	brOctocat = py.NewOD("actor", "octocat", "ref_name", "main", "ref_type", "branch", "pull_number", nil)
	brNoActor = py.NewOD("actor", nil, "ref_name", "feat/x", "ref_type", "branch", "pull_number", nil)
)

// Python：TestRunDictFields
func TestRunDictFields(t *testing.T) {
	brWant(t, "push 到分支", brHeader(t, nil), brOctocat)
	brWant(t, "push 标签", brHeader(t, func(r *runRow) {
		r.headRef = "refs/tags/v1.2.0"
		r.event = brEvent(t, `{"ref": "refs/tags/v1.2.0", "actor": "octocat"}`)
	}), py.NewOD("actor", "octocat", "ref_name", "v1.2.0", "ref_type", "tag", "pull_number", nil))
	// PR 用源分支名与 PR 号
	brWant(t, "PR", brHeader(t, func(r *runRow) {
		r.eventName, r.headRef, r.baseRef = "pull_request", "feat/x", py.Strp("main")
		r.event = brEvent(t, `{"name": "pull_request", "actor": "newbie", "pull_number": 7}`)
	}), py.NewOD("actor", "newbie", "ref_name", "feat/x", "ref_type", "branch", "pull_number", jsonNumber("7")))
	// PR 没给号
	brWant(t, "PR 没给号", brHeader(t, func(r *runRow) {
		r.eventName, r.headRef = "pull_request", "feat/x"
		r.event = brEvent(t, `{"pull_number": null}`)
	}), brNoActor)
	// PR 号只在 PR 事件里取
	if got := brVal(brHeader(t, func(r *runRow) {
		r.event = brEvent(t, `{"actor": "octocat", "pull_number": 7}`)
	}), "pull_number"); got != nil {
		t.Errorf("push 事件里的 pull_number 不该带出来，得到 %s", py.Repr(got))
	}
	// 触发人缺失或类型不对 → null
	for i, event := range []any{nil, brEvent(t, `{}`), brEvent(t, `{"actor": null}`), brEvent(t, `{"actor": ""}`),
		brEvent(t, `{"actor": {"login": "x"}}`)} {
		if got := brVal(brHeader(t, func(r *runRow) { r.event = event }), "actor"); got != nil {
			t.Errorf("第 %d 个事件：actor 应为 null，得到 %s", i, py.Repr(got))
		}
	}
	// workflow_dispatch 可能只给短名（没有 refs/heads/ 前缀）
	brWant(t, "短分支名", brHeader(t, func(r *runRow) {
		r.headRef = "main"
		r.event = brEvent(t, `{"actor": "octocat"}`)
	}), brOctocat)
	// 没有 ref：没有名字也没有种类（Python 那边还有 None 一种；Go 的列是非空字符串）
	brWant(t, "没有 ref", brHeader(t, func(r *runRow) { r.headRef = "" }),
		py.NewOD("actor", "octocat", "ref_name", nil, "ref_type", nil, "pull_number", nil))
	// 不是从库里读出来的行（没有 event）也能派生，不抛
	out := runDict(brRunRow(t, func(r *runRow) { r.event = nil }), nil, nil)
	brWant(t, "没有 event 的行", brPick(out, "actor", "pull_number", "ref_name", "ref_type"),
		py.NewOD("actor", nil, "pull_number", nil, "ref_name", "main", "ref_type", "branch"))
	// 新键挨着原有的键（triggering_actor / rerun_of 紧跟在 actor 之后，同 Python 的 _run_dict）
	brWant(t, "run 字典的前 16 个键", out.Keys[:16], []any{"run_id", "tenant_id", "repo_id", "repo_full_name", "run_number",
		"run_attempt", "provider", "delivery_id", "event_name", "actor", "triggering_actor", "rerun_of",
		"workflow_path", "workflow_name", "head_sha", "head_ref"})
	// 发起重新运行的人：事件里有就用它，没有就同 actor；被重新运行的 run：事件里没有就是 null
	brWant(t, "triggering_actor / rerun_of 缺省", brPick(out, "actor", "triggering_actor", "rerun_of"),
		py.NewOD("actor", nil, "triggering_actor", nil, "rerun_of", nil))
	brWant(t, "triggering_actor 取事件里的值、rerun_of 取事件里的 run", brPick(runDict(brRunRow(t, func(r *runRow) {
		r.event = brEvent(t, `{"actor": "octocat", "triggering_actor": "relancer", "rerun_of": "11111111-2222-4333-8444-555555555555"}`)
	}), nil, nil), "actor", "triggering_actor", "rerun_of"),
		py.NewOD("actor", "octocat", "triggering_actor", "relancer", "rerun_of", "11111111-2222-4333-8444-555555555555"))
	brWant(t, "不是重新运行的 run：triggering_actor 同 actor", brPick(runDict(brRunRow(t, nil), nil, nil), "actor", "triggering_actor"),
		py.NewOD("actor", "octocat", "triggering_actor", "octocat"))
	// 类型不对（不是字符串、空串）就当没有
	brWant(t, "triggering_actor / rerun_of 类型不对", brPick(runDict(brRunRow(t, func(r *runRow) {
		r.event = brEvent(t, `{"actor": "octocat", "triggering_actor": "", "rerun_of": 7}`)
	}), nil, nil), "actor", "triggering_actor", "rerun_of"),
		py.NewOD("actor", "octocat", "triggering_actor", "octocat", "rerun_of", nil))
	for _, key := range []string{"base_ref", "ref_name", "ref_type", "pull_number", "display_title", "status", "conclusion",
		"error", "created_by", "created_at", "started_at", "completed_at", "updated_at"} {
		if _, ok := out.Get(key); !ok {
			t.Errorf("run 字典缺键 %s", key)
		}
	}
	// 状态派生不变
	yes := true
	brWant(t, "queued", brVal(runDict(brRunRow(t, nil), nil, nil), "status"), "queued")
	brWant(t, "queued + 有任务在跑", brVal(runDict(brRunRow(t, nil), nil, &yes), "status"), "in_progress")
	brWant(t, "completed + 有任务在跑", brVal(runDict(brRunRow(t, func(r *runRow) { r.status = "completed" }), nil, &yes), "status"),
		"completed")
	brWant(t, "action_required + 有任务在跑",
		brVal(runDict(brRunRow(t, func(r *runRow) { r.status = "action_required" }), nil, &yes), "status"), "action_required")
}

// jsonNumber：整数（事件里的数字到字典里是 JSON 的 json.Number）。
func jsonNumber(text string) json.Number { return json.Number(text) }

// Python：TestRunDictFields::test_ref_info_helper
func TestRefInfo(t *testing.T) {
	name, kind := refInfo("push", "refs/heads/main")
	if name == nil || kind == nil || *name != "main" || *kind != "branch" {
		t.Errorf("push refs/heads/main：得到 (%v, %v)，应为 (main, branch)", name, kind)
	}
	if name, kind = refInfo("push", "refs/tags/v1"); name == nil || kind == nil || *name != "v1" || *kind != "tag" {
		t.Errorf("push refs/tags/v1：得到 (%v, %v)，应为 (v1, tag)", name, kind)
	}
	if name, kind = refInfo("schedule", "refs/heads/main"); name == nil || kind == nil || *name != "main" || *kind != "branch" {
		t.Errorf("schedule refs/heads/main：得到 (%v, %v)，应为 (main, branch)", name, kind)
	}
	if name, kind = refInfo("pull_request", "refs/heads/x"); name == nil || kind == nil || *name != "refs/heads/x" || *kind != "branch" {
		t.Errorf("pull_request refs/heads/x：得到 (%v, %v)，应为 (refs/heads/x, branch)", name, kind)
	}
	if name, kind = refInfo("push", ""); name != nil || kind != nil {
		t.Errorf("push 空串：得到 (%v, %v)，应为 (nil, nil)", name, kind)
	}
}

// ─────────────────────────────────────────────────────────────
// 作业字典的 matrix
// ─────────────────────────────────────────────────────────────

// Python：TestJobDictMatrix
func TestJobDictMatrix(t *testing.T) {
	out := jobDict(brJobRow(t, nil))
	brWant(t, "矩阵作业的 matrix", brVal(out, "matrix"), brEvent(t, `{"os": "ubuntu-latest", "node": 18}`))
	brWant(t, "矩阵作业的任务与状态", brPick(out, "task_id", "status"), py.NewOD("task_id", brTaskID, "status", "in_progress"))

	// 不是矩阵作业（matrix 是空字典）→ null
	brWant(t, "空 matrix", brVal(jobDict(brJobRow(t, func(j *jobRow) {
		j.spec = brEvent(t, `{"key": "build", "matrix": {}}`)
	})), "matrix"), nil)
	// spec 里没有 matrix 键、或 spec 不是字典 → null
	for i, spec := range []any{brEvent(t, `{"key": "build"}`), nil} {
		if got := brVal(jobDict(brJobRow(t, func(j *jobRow) { j.spec = spec })), "matrix"); got != nil {
			t.Errorf("第 %d 个 spec：matrix 应为 null，得到 %s", i, py.Repr(got))
		}
	}
	// matrix 是一份拷贝：改它不动 spec
	spec := brEvent(t, `{"key": "build", "matrix": {"os": "ubuntu-latest", "node": 18}}`).(*py.OD)
	matrix, _ := jobDict(brJobRow(t, func(j *jobRow) { j.spec = spec })).Get("matrix")
	matrix.(*py.OD).Set("os", "tampered")
	if inner, _ := spec.Get("matrix"); brJSON(t, brVal(inner.(*py.OD), "os")) != `"ubuntu-latest"` {
		t.Errorf("改作业字典里的 matrix 不该动 spec：%s", py.Repr(inner))
	}
	// 别的字段不变
	out = jobDict(brJobRow(t, nil))
	brWant(t, "作业字典的键序", out.Keys, []any{"job_id", "run_id", "key", "name", "attempt", "task_id", "needs", "matrix", "status",
		"conclusion", "outputs", "result", "position", "error", "runs_on_group", "deployment", "started_at", "completed_at"})
	if got := brVal(out, "runs_on_group"); got != nil {
		t.Errorf("没写 runs-on.group 的作业不指定工位组，得到 %s", py.Repr(got))
	}
	if got := brVal(out, "deployment"); got != nil {
		t.Errorf("没有引用环境的作业没有部署进展，得到 %s", py.Repr(got))
	}
	brWant(t, "没有尝试号列的旧数据按第 1 次尝试算", brVal(out, "attempt"), int64(1))
	brWant(t, "作业的其余字段", brPick(out, "needs", "outputs", "position"), py.NewOD("needs", []any{}, "outputs", py.NewOD(), "position", int64(0)))
	// Python：test_runs_on_group_is_reported_when_the_job_asked_for_one
	grouped := jobDict(brJobRow(t, func(j *jobRow) {
		j.spec = brEvent(t, `{"key": "build", "matrix": {"os": "ubuntu-latest", "node": 18}, "strategy": {}, "group": "big"}`)
	}))
	brWant(t, "作业写了 runs-on.group 时带出它要的工位组", brVal(grouped, "runs_on_group"), "big")
}

// ─────────────────────────────────────────────────────────────
// 列表：筛选与可见范围
// ─────────────────────────────────────────────────────────────

// brRow：假事务回的一行（值按语句的列序给）。
type brRow struct{ vals []any }

// brAssign：假行的一列赋给扫描目标（只认 runs / repos 两处扫描用到的几种目标）。
func brAssign(dst, src any) error {
	bad := func() error { return fmt.Errorf("假行的值是 %s，语句要扫进 %T", py.Repr(src), dst) }
	if src == nil || (reflect.ValueOf(src).Kind() == reflect.Pointer && reflect.ValueOf(src).IsNil()) {
		// NULL（typed nil 的指针，如 (*string)(nil)，也算 NULL）
		switch d := dst.(type) {
		case **string:
			*d = nil
		case **bool:
			*d = nil
		case *control.UUID:
			*d = control.UUID{}
		case *pgtype.Timestamptz:
			*d = pgtype.Timestamptz{}
		case *pgtype.Text:
			*d = pgtype.Text{}
		case *any:
			*d = nil
		default:
			return bad()
		}
		return nil
	}
	if at, ok := src.(time.Time); ok {
		d, ok := dst.(*pgtype.Timestamptz)
		if !ok {
			return bad()
		}
		*d = pgtype.Timestamptz{Time: at, Valid: true}
		return nil
	}
	switch d := dst.(type) {
	case *control.UUID:
		text, ok := src.(string)
		if !ok {
			return bad()
		}
		id, err := control.ParseUUID(text)
		if err != nil {
			return err
		}
		*d = id
	case **string:
		text, err := brText(src)
		if err != nil {
			return err
		}
		*d = &text
	case *string:
		text, err := brText(src)
		if err != nil {
			return err
		}
		*d = text
	case *int64:
		n, ok := src.(int64)
		if !ok {
			return bad()
		}
		*d = n
	case *bool:
		b, ok := src.(bool)
		if !ok {
			return bad()
		}
		*d = b
	case **bool:
		b, ok := src.(bool)
		if !ok {
			return bad()
		}
		*d = &b
	case *pgtype.Text:
		text, err := brText(src)
		if err != nil {
			return err
		}
		*d = pgtype.Text{String: text, Valid: true}
	default:
		return bad()
	}
	return nil
}

// brText：一列的文本——字符串原样；JSON 形状的值编回 JSON 文本（jsonb 列从库里读出来就是文本）。
func brText(src any) (string, error) {
	switch x := src.(type) {
	case string:
		return x, nil
	case *string:
		return *x, nil
	}
	return py.Dumps(src)
}

func (r brRow) Scan(dest ...any) error {
	for i, d := range dest {
		var src any
		if i < len(r.vals) {
			src = r.vals[i]
		}
		if err := brAssign(d, src); err != nil {
			return fmt.Errorf("第 %d 列：%w", i+1, err)
		}
	}
	return nil
}

// brRows：多行查询的假结果集。
type brRows struct {
	pgx.Rows
	rows []brRow
	i    int
}

func (r *brRows) Next() bool {
	if r.i+1 >= len(r.rows) {
		return false
	}
	r.i++
	return true
}

func (r *brRows) Scan(dest ...any) error { return r.rows[r.i].Scan(dest...) }
func (r *brRows) Close()                 {}
func (r *brRows) Err() error             { return nil }

// brCall：假事务收到的一条语句（$n 已还原成 :name）与具名实参。
type brCall struct {
	sql    string
	params *py.OD
}

// brTx：假事务——列表查询：计数语句回 total，其余回预设的行；单行查询按语句特征回 run / 仓库 / 作业行
// （nil = 没有这一行）。每条语句与参数都记下来。
type brTx struct {
	pgx.Tx
	t        *testing.T
	names    map[string][]string // 列表语句（$n 形式）→ 绑定名
	total    int64
	rows     []brRow // 列表的行
	run      *brRow  // FROM runs r
	repo     *brRow  // FROM repositories r
	job      *brRow  // j.job_id = CAST
	jobs     []brRow // FROM run_jobs j
	attempts []brRow // FROM run_attempts（没给就是「只有一次尝试」：照 run 行上此刻的值）
	workflow *brRow  // FROM workflow_states：工作流的状态记录；nil = 没有记录 = 启用
	calls    []brCall
}

var brPlaceholder = regexp.MustCompile(`\$(\d+)`)

// record：记下一条语句；列表语句与工作流状态语句的实参按绑定名记。
func (tx *brTx) record(sql string, args []any) {
	call := brCall{sql: sql, params: py.NewOD()}
	if names, ok := tx.names[normalizeSQL(sql)]; ok || strings.Contains(sql, "FROM workflow_states") {
		if !ok {
			names = repos.WorkflowStateStmt.Names
		}
		call.sql = brPlaceholder.ReplaceAllStringFunc(sql, func(m string) string {
			n := strings.TrimPrefix(m, "$")
			for i, name := range names {
				if fmt.Sprint(i+1) == n {
					return ":" + name
				}
			}
			return m
		})
		if len(args) != len(names) {
			tx.t.Fatalf("语句的实参 %d 个、绑定名 %d 个：%s", len(args), len(names), sql)
		}
		for i, name := range names {
			call.params.Set(name, brShape(args[i]))
		}
	}
	tx.calls = append(tx.calls, call)
}

func normalizeSQL(sql string) string { return " " + strings.Join(strings.Fields(sql), " ") + " " }

// brShape：实参的可比形状（UUID 记成字符串）。
func brShape(v any) any {
	if id, ok := v.(control.UUID); ok {
		return id.String()
	}
	return v
}

func (tx *brTx) QueryRow(_ context.Context, sql string, args ...any) pgx.Row {
	tx.record(sql, args)
	switch {
	case strings.Contains(sql, "SELECT count(*) FROM runs r"):
		return brRow{vals: []any{tx.total}}
	case strings.Contains(sql, "FROM runs r"):
		return tx.single(tx.run)
	case strings.Contains(sql, "FROM repositories r"):
		return tx.single(tx.repo)
	case strings.Contains(sql, "FROM workflow_states"):
		return tx.single(tx.workflow)
	case strings.Contains(sql, "j.job_id = CAST"):
		return tx.single(tx.job)
	case strings.Contains(sql, "FROM run_attempts"):
		// 查某一次尝试的那条语句带 attempt 实参；不带的是列出全部（走 Query）
		if len(args) > 1 {
			for _, row := range tx.attempts {
				if row.vals[0] == args[1] {
					return row
				}
			}
			return brMissing{}
		}
	case strings.Contains(sql, "FROM repo_members"):
		// 成员表（ADR-008）：查这个人在仓库里的角色。假事务里没有成员表——回「没有这一行」= 不是成员
		// （是成员的情形见 membersPg 的连库用例）
		return brMissing{}
	}
	tx.t.Fatalf("意料之外的语句：%s", sql[:min(len(sql), 120)])
	return nil
}

func (tx *brTx) single(row *brRow) pgx.Row {
	if row == nil {
		return brMissing{}
	}
	return *row
}

type brMissing struct{}

func (brMissing) Scan(...any) error { return pgx.ErrNoRows }

func (tx *brTx) Query(_ context.Context, sql string, args ...any) (pgx.Rows, error) {
	tx.record(sql, args)
	switch {
	case strings.Contains(sql, "AS jobs_total"):
		return &brRows{rows: tx.rows, i: -1}, nil
	case strings.Contains(sql, "FROM run_jobs j"):
		return &brRows{rows: tx.jobs, i: -1}, nil
	case strings.Contains(sql, "FROM run_attempts"):
		return &brRows{rows: tx.attempts, i: -1}, nil
	}
	tx.t.Fatalf("意料之外的语句：%s", sql[:min(len(sql), 120)])
	return nil, nil
}

// brTxOf：造假事务；列表语句的绑定名按七种过滤各有无（128 种组合）事先各编一遍建反查表。
func brTxOf(t *testing.T, tx *brTx) *brTx {
	t.Helper()
	type filter struct {
		text  string
		names []string
	}
	filters := []filter{
		{"r.repo_id = CAST(:repo_id AS uuid)", []string{"repo_id"}},
		{"r.status = :status", []string{"status"}},
		{busyRun, nil},
		{"r.conclusion = :conclusion", []string{"conclusion"}},
		{"r.workflow_path = :workflow_path", []string{"workflow_path"}},
		{"r.head_ref IN (:branch, :branch_head, :branch_tag)", []string{"branch", "branch_head", "branch_tag"}},
		{"lower(r.event->>'actor') = :actor", []string{"actor"}},
		{visibleRun, []string{"viewer"}},
	}
	tx.t, tx.names = t, map[string][]string{}
	for mask := 0; mask < 1<<len(filters); mask++ {
		var conds []string
		for bit, f := range filters {
			if mask&(1<<bit) != 0 {
				conds = append(conds, f.text)
			}
		}
		clause := ""
		if len(conds) > 0 {
			clause = " WHERE " + strings.Join(conds, " AND ")
		}
		pair, err := listStmtsFor(clause)
		if err != nil {
			t.Fatalf("按子句编列表语句（%d 号组合）：%v", mask, err)
		}
		tx.names[normalizeSQL(pair.count.SQL)] = pair.count.Names
		tx.names[normalizeSQL(pair.rows.SQL)] = pair.rows.Names
	}
	return tx
}

// brListing：Python 的 listing(**kwargs)：假事务上列一次 run。
func brListing(t *testing.T, in ListRunsInput, prepare func(tx *brTx)) (*brTx, []*py.OD, int64, error) {
	t.Helper()
	tx := brTxOf(t, &brTx{})
	if prepare != nil {
		prepare(tx)
	}
	items, total, err := (&Service{}).ListRuns(context.Background(), tx, in)
	return tx, items, total, err
}

func brStrp(v string) *string { return &v }

// Python：TestListRunsClauses
func TestListRunsClauses(t *testing.T) {
	// 没有过滤：两条语句都是不带过滤条件的原样（listRunsSQL 自己的子查询里有 WHERE，不能直接找 " WHERE "）
	tx, items, total, err := brListing(t, ListRunsInput{}, nil)
	if err != nil {
		t.Fatalf("list_runs：%v", err)
	}
	if len(tx.calls) != 2 {
		t.Fatalf("列表应发计数与列表两条语句，发了 %d 条", len(tx.calls))
	}
	for _, call := range tx.calls {
		if !brHasNoFilter(call.sql) {
			t.Errorf("没有过滤时语句不该带过滤条件：%s", call.sql)
		}
	}
	// 多次尝试后同一个作业有多行：列表上的作业数只数每个作业最新的那一行
	// （Go 版的语句是多行写法，比较前先把空白压成单个空格）
	join := normalizeSQL(tx.calls[1].sql)
	for _, want := range []string{"NOT EXISTS ( SELECT 1 FROM run_jobs j2", "j2.attempt > j.attempt"} {
		if !strings.Contains(join, want) {
			t.Errorf("列表语句应只数每个作业当前的那一行（缺 %q）：%s", want, join)
		}
	}
	if total != 0 || len(items) != 0 {
		t.Errorf("没有行：得到 total=%d、%d 项", total, len(items))
	}
	// 列表语句读出 event（actor / pull_number 在列表项里也要）
	if !strings.Contains(tx.calls[1].sql, "r.event") {
		t.Errorf("列表语句应读出 r.event：%s", tx.calls[1].sql)
	}

	// 可见范围：计数与列表两条语句都带，参数统一成小写
	tx, _, _, err = brListing(t, ListRunsInput{Viewer: brStrp("Alice")}, nil)
	if err != nil {
		t.Fatalf("list_runs（viewer=Alice）：%v", err)
	}
	for _, call := range tx.calls {
		if !strings.Contains(call.sql, "lower(rp.requested_by) = :viewer") ||
			!strings.Contains(call.sql, "repositories rp WHERE rp.repo_id = r.repo_id") {
			t.Errorf("语句应带可见范围：%s", call.sql)
		}
		if got, _ := call.params.Get("viewer"); got != "alice" {
			t.Errorf("比较不分大小写：参数应统一成小写，得到 %s", py.Repr(got))
		}
	}
	// 管理员与服务令牌（viewer 为空）不带可见范围
	tx, _, _, err = brListing(t, ListRunsInput{}, nil)
	if err != nil {
		t.Fatalf("list_runs：%v", err)
	}
	for _, call := range tx.calls {
		if strings.Contains(call.sql, "requested_by") {
			t.Errorf("viewer 为空不该带可见范围：%s", call.sql)
		}
	}
	// in_progress 用派生条件，没有可绑定的字面值
	tx, _, _, err = brListing(t, ListRunsInput{Status: brStrp("in_progress")}, nil)
	if err != nil {
		t.Fatalf("list_runs（status=in_progress）：%v", err)
	}
	for _, call := range tx.calls {
		if !strings.Contains(call.sql, "r.status = 'queued' AND EXISTS") ||
			!strings.Contains(call.sql, "bt.status IN ('claimed', 'running', 'verifying', 'waiting_human')") {
			t.Errorf("status=in_progress 应换成派生条件：%s", call.sql)
		}
		if _, has := call.params.Get("status"); has {
			t.Errorf("in_progress 没有可绑定的字面值：%s", py.Repr(call.params))
		}
	}
	// 持久化的状态按列过滤（queued 不在其中：它也是读时派生的，见下面两条）
	for _, status := range []string{"action_required", "completed"} {
		tx, _, _, err = brListing(t, ListRunsInput{Status: &status}, nil)
		if err != nil {
			t.Fatalf("list_runs（status=%s）：%v", status, err)
		}
		for _, call := range tx.calls {
			got, _ := call.params.Get("status")
			if !strings.Contains(call.sql, "r.status = :status") || got != status {
				t.Errorf("status=%s：语句 %s、参数 %s", status, call.sql, py.Repr(call.params))
			}
		}
	}
	// 不认识的状态 → 422
	if _, _, _, err = brListing(t, ListRunsInput{Status: brStrp("running")}, nil); !brIsValidation(err) {
		t.Errorf("status=running 应是 422，得到 %v", err)
	}

	// workflow_path：去首尾空白后精确匹配
	tx, _, _, err = brListing(t, ListRunsInput{WorkflowPath: brStrp("  .github/workflows/ci.yml ")}, nil)
	if err != nil {
		t.Fatalf("list_runs（workflow_path）：%v", err)
	}
	for _, call := range tx.calls {
		if got, _ := call.params.Get("workflow_path"); !strings.Contains(call.sql, "r.workflow_path = :workflow_path") ||
			got != ".github/workflows/ci.yml" {
			t.Errorf("workflow_path：语句 %s、参数 %s", call.sql, py.Repr(call.params))
		}
	}
	// branch：短名或完整 ref 都能匹配
	tx, _, _, err = brListing(t, ListRunsInput{Branch: brStrp("main")}, nil)
	if err != nil {
		t.Fatalf("list_runs（branch=main）：%v", err)
	}
	for _, call := range tx.calls {
		if !strings.Contains(call.sql, "r.head_ref IN (:branch, :branch_head, :branch_tag)") {
			t.Errorf("branch：语句 %s", call.sql)
		}
		brWant(t, "branch 的参数", brPick(call.params, "branch", "branch_head", "branch_tag"),
			py.NewOD("branch", "main", "branch_head", "refs/heads/main", "branch_tag", "refs/tags/main"))
	}
	// 完整 ref 照原样绑定，不抛
	if _, items, _, err = brListing(t, ListRunsInput{Branch: brStrp("refs/heads/release/1.x")}, nil); err != nil || len(items) != 0 {
		t.Errorf("branch=refs/heads/release/1.x：得到 %v、%d 项", err, len(items))
	}
	// actor：不分大小写
	tx, _, _, err = brListing(t, ListRunsInput{Actor: brStrp(" OctoCat ")}, nil)
	if err != nil {
		t.Fatalf("list_runs（actor）：%v", err)
	}
	for _, call := range tx.calls {
		if got, _ := call.params.Get("actor"); !strings.Contains(call.sql, "lower(r.event->>'actor') = :actor") || got != "octocat" {
			t.Errorf("actor：语句 %s、参数 %s", call.sql, py.Repr(call.params))
		}
	}
	// 空的过滤项等于没给
	tx, _, _, err = brListing(t, ListRunsInput{WorkflowPath: brStrp("   "), Branch: brStrp(""), Actor: brStrp("  ")}, nil)
	if err != nil {
		t.Fatalf("list_runs（空的过滤项）：%v", err)
	}
	for _, call := range tx.calls {
		if !brHasNoFilter(call.sql) {
			t.Errorf("空的过滤项等于没给，不该有过滤条件：%s", call.sql)
		}
	}
	// 超过上限 → 422
	for _, c := range []struct {
		field string
		value string
	}{
		{"workflow_path", strings.Repeat("x", 201)},
		{"branch", strings.Repeat("x", 401)},
		{"actor", strings.Repeat("x", 201)},
	} {
		in := ListRunsInput{}
		switch c.field {
		case "workflow_path":
			in.WorkflowPath = brStrp(c.value)
		case "branch":
			in.Branch = brStrp(c.value)
		case "actor":
			in.Actor = brStrp(c.value)
		}
		if _, _, _, err = brListing(t, in, nil); !brIsValidation(err) {
			t.Errorf("%s 过长应是 422，得到 %v", c.field, err)
		}
	}
	// 筛选值只作为参数绑定：带引号的输入不会改变语句本身
	tx, _, _, err = brListing(t, ListRunsInput{
		WorkflowPath: brStrp("a'b"), Branch: brStrp("x' OR '1"), Actor: brStrp("ro'bot"),
	}, nil)
	if err != nil {
		t.Fatalf("list_runs（带引号的值）：%v", err)
	}
	for _, call := range tx.calls {
		if strings.Contains(call.sql, "'b") {
			t.Errorf("筛选值不该出现在语句里：%s", call.sql)
		}
		for _, key := range []string{"workflow_path", "branch", "actor"} {
			if got, _ := call.params.Get(key); got == nil || got == "" {
				t.Errorf("%s 应作为参数绑定：%s", key, py.Repr(call.params))
			}
		}
	}
	// 仓库 + 结论的过滤照常
	tx, _, _, err = brListing(t, ListRunsInput{RepoID: brStrp(brRepoID), Conclusion: brStrp("failure")}, nil)
	if err != nil {
		t.Fatalf("list_runs（repo_id + conclusion）：%v", err)
	}
	for _, call := range tx.calls {
		if !strings.Contains(call.sql, "r.repo_id = CAST(:repo_id AS uuid)") || !strings.Contains(call.sql, "r.conclusion = :conclusion") {
			t.Errorf("repo_id / conclusion 过滤：%s", call.sql)
		}
	}
	if _, _, _, err = brListing(t, ListRunsInput{RepoID: brStrp("not-a-uuid")}, nil); !brIsValidation(err) {
		t.Errorf("repo_id 不是 UUID 应是 422，得到 %v", err)
	}
	if _, _, _, err = brListing(t, ListRunsInput{Conclusion: brStrp("oops")}, nil); !brIsValidation(err) {
		t.Errorf("conclusion=oops 应是 422，得到 %v", err)
	}
}

// brListTail：Python 的 _LIST_TAIL——列表语句去掉过滤条件之后固定带着的结尾。
const brListTail = " GROUP BY r.run_id, p.full_name ORDER BY r.created_at DESC, r.run_id LIMIT :limit OFFSET :offset"

// brHasNoFilter：Python 的 has_no_filter——语句就是不带过滤条件的原样。
func brHasNoFilter(sql string) bool {
	if strings.HasPrefix(sql, "SELECT count(*)") {
		return sql == "SELECT count(*) FROM runs r"
	}
	return normalizeSQL(sql) == normalizeSQL(listRunsSQL+brListTail)
}

// brAttemptRowOf：Python 的 attempt_row(run)——run_attempts 的一行（列序同 attemptsStmt），默认照 run 行上此刻的值。
// run 行的列序同 runCols。
func brAttemptRowOf(run *brRow) brRow {
	vals := run.vals
	return brRow{vals: []any{vals[4], vals[15], vals[16], vals[17], vals[20], vals[21], vals[18], vals[19]}}
}

// brIsValidation：这个错是不是 422 的入参错误。
func brIsValidation(err error) bool {
	de, ok := domain.AsError(err)
	return ok && de.Status == 422
}

// Python：TestListRunsClauses::test_waiting_uses_the_derived_condition
func TestListRunsWaitingUsesTheDerivedCondition(t *testing.T) {
	tx, _, _, err := brListing(t, ListRunsInput{Status: brStrp("waiting")}, nil)
	if err != nil {
		t.Fatalf("list_runs（status=waiting）：%v", err)
	}
	for _, call := range tx.calls {
		if !strings.Contains(call.sql, "r.concurrency_group IS NOT NULL AND r.status = 'queued'") {
			t.Errorf("status=waiting 应换成派生条件：%s", call.sql)
		}
		if !strings.Contains(call.sql, "r.started_at IS NULL AND r.cancel_requested_at IS NULL") {
			t.Errorf("status=waiting 应换成派生条件：%s", call.sql)
		}
		if _, has := call.params.Get("status"); has {
			t.Errorf("waiting 没有可绑定的字面值：%s", py.Repr(call.params))
		}
	}
}

// Python：TestListRunsClauses::test_queued_leaves_out_runs_that_read_as_in_progress_or_waiting
// 排队中、等待中、运行中互不重叠：按排队中筛时把另外两种排除（同 GitHub）。
func TestListRunsQueuedLeavesOutBusyAndWaiting(t *testing.T) {
	tx, _, _, err := brListing(t, ListRunsInput{Status: brStrp("queued")}, nil)
	if err != nil {
		t.Fatalf("list_runs（status=queued）：%v", err)
	}
	for _, call := range tx.calls {
		if !strings.Contains(call.sql, "(r.status = 'queued') AND NOT (") ||
			!strings.Contains(call.sql, "r.concurrency_group IS NOT NULL AND r.status = 'queued'") ||
			!strings.Contains(call.sql, "bt.status IN ('claimed', 'running', 'verifying', 'waiting_human')") {
			t.Errorf("status=queued 应把运行中与等待中的排除：%s", call.sql)
		}
		if _, has := call.params.Get("status"); has {
			t.Errorf("queued 没有可绑定的字面值：%s", py.Repr(call.params))
		}
	}
}

// Python：TestListRunsClauses::test_items_keep_job_counts_and_derived_status
func TestListRunsItems(t *testing.T) {
	busy := true
	tx, items, total, err := brListing(t, ListRunsInput{}, func(tx *brTx) {
		tx.total = 2
		tx.rows = []brRow{brListRunRow(eventPush, 3, 1, busy, false)}
	})
	if err != nil {
		t.Fatalf("list_runs：%v", err)
	}
	if total != 2 || len(items) != 1 {
		t.Fatalf("应得到 total=2、1 项：得到 %d、%d 项", total, len(items))
	}
	item := items[0]
	brWant(t, "列表项的状态与作业计数", brPick(item, "status", "jobs", "actor", "ref_name"),
		py.NewOD("status", "in_progress", "jobs", py.NewOD("total", int64(3), "completed", int64(1)),
			"actor", "octocat", "ref_name", "main"))
	if _, has := item.Get("event"); has {
		t.Error("事件载荷只在详情里给，列表项不该带 event")
	}
	if len(tx.calls) != 2 {
		t.Fatalf("列表应发计数与列表两条语句，发了 %d 条", len(tx.calls))
	}
}

// Python：TestListRunsClauses::test_a_run_waiting_on_protection_rules_is_waiting
// 有作业在等环境的保护规则的 run：库里是 queued，列表里给 waiting（同 GitHub）。
func TestListRunsAWaitingOnProtectionRulesRunIsWaiting(t *testing.T) {
	tx, items, _, err := brListing(t, ListRunsInput{}, func(tx *brTx) {
		tx.total = 1
		tx.rows = []brRow{brListRunRow(eventPush, 1, 0, false, true)}
	})
	if err != nil {
		t.Fatalf("list_runs：%v", err)
	}
	if len(items) != 1 {
		t.Fatalf("应得到 1 项，得到 %d 项", len(items))
	}
	brWant(t, "有作业在等保护规则的 run 在列表里是 waiting", brVal(items[0], "status"), "waiting")
	// 列表语句自己算出这一列：等价条件在语句里，三种派生状态互不重叠
	listingSQL := tx.calls[1].sql
	if !strings.Contains(listingSQL, "AS protected") || !strings.Contains(listingSQL, "deployment->>'state'") {
		t.Errorf("列表语句应自己算出 protected：%s", listingSQL)
	}
}

// eventPush：push 事件（列表行与详情行共用）。
var eventPush = `{"name": "push", "delivery_id": "d-1", "ref": "refs/heads/main", "actor": "octocat", "head_sha": "` + strings.Repeat("a", 40) + `"}`

// brListRunRow：列表语句的一行（列序同 listRunsSQL）：busy 是「有任务在跑」，protected 是「有作业在等环境的
// 保护规则」，jobsTotal / jobsDone 是作业计数。
func brListRunRow(event string, jobsTotal, jobsDone int64, busy, protected bool) brRow {
	row := brRunVals(event)
	return brRow{vals: append(slices.Clone(row), protected, jobsTotal, jobsDone, busy)}
}

// brRunVals：详情语句的一行（列序同 runCols；event 是 JSON 文本）。并发相关的三列：没有并发组、
// 不取消组里正在跑的、排队方式 single。
func brRunVals(event string) []any {
	return []any{
		brRunID, brTenantID, brRepoID, int64(7), int64(1), "atomgit",
		"d-1", "push", event, ".github/workflows/ci.yml", "ci",
		strings.Repeat("a", 40), "refs/heads/main", nil, "feat: hello", "queued", nil,
		nil, "service:ingress", brNow, brNow, nil, brNow, nil, nil, false, "single", "ohpcd/demo",
	}
}

// ─────────────────────────────────────────────────────────────
// 可见范围：详情 / 作业 / 日志定位
// ─────────────────────────────────────────────────────────────

// brRepoVals：仓库登记那一组语句的一行（列序同 repos 的 repoCols）；requestedBy 为 nil = 系统登记的仓库。
func brRepoVals(requestedBy *string) []any {
	return []any{brRepoID, brTenantID, "atomgit", "ohpcd/demo", brNow, "active", requestedBy, nil, nil, "strong",
		brNow, nil, "active", int64(0)}
}

// brScripted：Python 的 ScriptedSession(run=…, repo=…, jobs=…, job=…)。
func brScripted(run, repo, job *brRow, jobs ...brRow) *brTx {
	tx := &brTx{run: run, repo: repo, job: job, jobs: jobs}
	if tx.jobs == nil {
		tx.jobs = []brRow{}
	}
	// 没给就是「只有一次尝试」：照 run 行上此刻的值
	if run != nil {
		tx.attempts = []brRow{brAttemptRowOf(run)}
	}
	return tx
}

func brRunRowOf(event string) *brRow { return &brRow{vals: brRunVals(event)} }
func brJobRowOf(taskID any) *brRow {
	return &brRow{vals: []any{
		brJobID, brRunID, brTenantID, "build", "build (ubuntu-latest, 18)", int64(1), taskID,
		`{"key": "build", "matrix": {"os": "ubuntu-latest", "node": 18}, "strategy": {}}`, `[]`, "queued",
		nil, nil, `{}`, int64(0), nil, brNow, nil, nil, "running", nil, nil, nil, nil,
	}}
}

// brNotFound：这个错是不是 404 not_found。
func brNotFound(err error) bool {
	de, ok := domain.AsError(err)
	return ok && de.Code == "not_found" && de.Status == 404
}

// Python：TestRunVisibility
func TestRunVisibility(t *testing.T) {
	ctx := context.Background()
	svc := &Service{}
	var aliceRepo = &brRow{vals: brRepoVals(py.Strp("Alice"))}
	// 管理员 / 服务令牌、申请人本人（用户名不分大小写）都看得到
	for _, viewer := range []*string{nil, brStrp("alice"), brStrp("ALICE")} {
		tx := brScripted(brRunRowOf(eventPush), aliceRepo, brJobRowOf(brTaskID), *brJobRowOf(brTaskID))
		out, err := svc.GetRun(ctx, tx, brRunID, viewer, nil)
		if err != nil {
			t.Fatalf("get_run（viewer=%v）：%v", brDeref(viewer), err)
		}
		if brStr(out, "run_id") != brRunID || brStr(brODOf(t, brVal(out, "event"), "事件"), "delivery_id") != "d-1" {
			t.Errorf("get_run 的结果不对：%s", py.Repr(brPick(out, "run_id", "event")))
		}
		keys := []any{}
		for _, j := range brODs(brVal(out, "jobs")) {
			keys = append(keys, brStr(j, "key"))
		}
		brWant(t, "run 详情里的作业", keys, []any{"build"})
		if got := brVal(out, "workflow_state"); got != "active" {
			t.Errorf("没有停用记录就是启用：详情里的 workflow_state 是 %v", got)
		}
		jobs, err := svc.ListJobs(ctx, tx, brRunID, viewer, nil)
		if err != nil {
			t.Fatalf("list_jobs（viewer=%v）：%v", brDeref(viewer), err)
		}
		brWant(t, "作业的 matrix", brVal(jobs[0].(*py.OD), "matrix"), brEvent(t, `{"os": "ubuntu-latest", "node": 18}`))
		task, err := svc.JobLogTask(ctx, tx, brRunID, brJobID, viewer)
		if err != nil || task != brTaskID {
			t.Errorf("job_log_task（viewer=%v）：得到 %q、%v", brDeref(viewer), task, err)
		}
	}

	// 别人的仓库、系统登记的仓库（没有申请人）、仓库行不在：对普通用户都是 404
	alice := brStrp("alice")
	for i, repo := range []*brRow{{vals: brRepoVals(py.Strp("bob"))}, {vals: brRepoVals(nil)}, nil} {
		for what, call := range map[string]func(tx *brTx) error{
			"get_run":      func(tx *brTx) error { _, err := svc.GetRun(ctx, tx, brRunID, alice, nil); return err },
			"list_jobs":    func(tx *brTx) error { _, err := svc.ListJobs(ctx, tx, brRunID, alice, nil); return err },
			"job_log_task": func(tx *brTx) error { _, err := svc.JobLogTask(ctx, tx, brRunID, brJobID, alice); return err },
		} {
			tx := brScripted(brRunRowOf(eventPush), repo, brJobRowOf(brTaskID), *brJobRowOf(brTaskID))
			if err := call(tx); !brNotFound(err) {
				t.Errorf("第 %d 种仓库（对 alice 不可见）的 %s 应是 404，得到 %v", i, what, err)
			}
		}
	}
	// 404 的文案与 run 真的不存在时一字不差，不透露仓库或 run 是否存在
	hidden := brScripted(brRunRowOf(eventPush), &brRow{vals: brRepoVals(py.Strp("bob"))}, nil)
	_, seen := svc.GetRun(ctx, hidden, brRunID, alice, nil)
	_, gone := svc.GetRun(ctx, brScripted(nil, nil, nil), brRunID, alice, nil)
	if brMessage(seen) != "run not found: "+brRunID || brMessage(gone) != "run not found: "+brRunID {
		t.Errorf("不可见与不存在应一字不差：得到 %q 与 %q", brMessage(seen), brMessage(gone))
	}
	// 仓库行缺失（旧数据）：只有管理员与服务令牌看得到
	stale := brScripted(brRunRowOf(eventPush), nil, nil, *brJobRowOf(brTaskID))
	if out, err := svc.GetRun(ctx, stale, brRunID, nil, nil); err != nil || brStr(out, "run_id") != brRunID {
		t.Errorf("仓库行缺失时管理员应看得到 run：得到 %v、%v", out, err)
	}
	if _, err := svc.GetRun(ctx, brScripted(brRunRowOf(eventPush), nil, nil, *brJobRowOf(brTaskID)), brRunID, alice, nil); !brNotFound(err) {
		t.Errorf("仓库行缺失时普通用户应得 404，得到 %v", err)
	}
	// 取日志：作业得属于这个 run、并且已经排进了任务
	if _, err := svc.JobLogTask(ctx, brScripted(brRunRowOf(eventPush), aliceRepo, nil), brRunID, brJobID, alice); !brNotFound(err) {
		t.Errorf("作业不属于这个 run 应是 404，得到 %v", err)
	}
	if _, err := svc.JobLogTask(ctx, brScripted(brRunRowOf(eventPush), aliceRepo, brJobRowOf(nil)), brRunID, brJobID, nil); !brNotFound(err) {
		t.Errorf("作业还没排进任务应是 404（管理员也一样），得到 %v", err)
	}
	if task, err := svc.JobLogTask(ctx, brScripted(brRunRowOf(eventPush), &brRow{vals: brRepoVals(nil)}, brJobRowOf(brTaskID)),
		brRunID, brJobID, nil); err != nil || task != brTaskID {
		t.Errorf("系统登记的仓库上的作业日志，管理员应取得到：得到 %q、%v", task, err)
	}
	// 编号写不对 → 422
	bad := brScripted(brRunRowOf(eventPush), aliceRepo, nil)
	for what, err := range map[string]error{
		"get_run":      func() error { _, err := svc.GetRun(ctx, bad, "not-a-uuid", nil, nil); return err }(),
		"list_jobs":    func() error { _, err := svc.ListJobs(ctx, bad, "not-a-uuid", nil, nil); return err }(),
		"job_log_task": func() error { _, err := svc.JobLogTask(ctx, bad, brRunID, "not-a-uuid", nil); return err }(),
	} {
		if !brIsValidation(err) {
			t.Errorf("%s 遇到写不对的编号应是 422，得到 %v", what, err)
		}
	}
}

// Python：TestRunVisibility::test_the_detail_tells_whether_the_workflow_is_disabled
// 构建详情带工作流此刻的状态（页面据此决定给不给「重新运行 / 重新触发」）。
func TestRunDetailTellsWhetherTheWorkflowIsDisabled(t *testing.T) {
	ctx := context.Background()
	svc := &Service{}
	off := brRow{vals: []any{"disabled_manually", "bob", brNow}}
	s := brScripted(brRunRowOf(eventPush), &brRow{vals: brRepoVals(py.Strp("alice"))}, nil)
	s.workflow = &off
	out, err := svc.GetRun(ctx, s, brRunID, brStrp("alice"), nil)
	if err != nil {
		t.Fatalf("get_run：%v", err)
	}
	if got := brVal(out, "workflow_state"); got != "disabled_manually" {
		t.Errorf("工作流已停用时详情里的 workflow_state 应是 disabled_manually，得到 %v", got)
	}
	asked := 0
	for _, call := range s.calls {
		if strings.Contains(call.sql, "FROM workflow_states") {
			asked++
			brWant(t, "查工作流状态的实参", call.params, py.NewOD("repo_id", brRepoID, "path", ".github/workflows/ci.yml"))
		}
	}
	if asked != 1 {
		t.Errorf("读一次详情只查一次状态，实际 %d 次", asked)
	}
	// 列表不逐条去查：构建记录页不需要这个
	listing, _, _, err := brListing(t, ListRunsInput{}, nil)
	if err != nil {
		t.Fatalf("list_runs：%v", err)
	}
	for _, call := range listing.calls {
		if strings.Contains(call.sql, "workflow_states") {
			t.Errorf("列表不该逐条去查工作流状态：%s", call.sql)
		}
	}
}

// brDeref / brMessage / gStr / gODOf / gList：小工具。
func brDeref(s *string) string {
	if s == nil {
		return "<nil>"
	}
	return *s
}

func brMessage(err error) string {
	if de, ok := domain.AsError(err); ok {
		return de.Message
	}
	return fmt.Sprint(err)
}

func brStr(od *py.OD, key string) string {
	text, _ := brVal(od, key).(string)
	return text
}

func brVal(od *py.OD, key string) any {
	if od == nil {
		return nil
	}
	v, _ := od.Get(key)
	return v
}

func brODs(v any) []*py.OD {
	items, _ := v.([]any)
	out := []*py.OD{}
	for _, item := range items {
		out = append(out, item.(*py.OD))
	}
	return out
}

func brODOf(t *testing.T, v any, what string) *py.OD {
	t.Helper()
	od, ok := v.(*py.OD)
	if !ok {
		t.Fatalf("%s 不是对象：%s", what, py.Repr(v))
	}
	return od
}

// Python：TestRunVisibility::test_repo_visibility_rule_itself
func TestRequireVisibleRule(t *testing.T) {
	ctx := context.Background()
	reposvc := &repos.Service{}
	missing := "task not found"
	withRepo := func(requestedBy *string) *brTx {
		return &brTx{repo: &brRow{vals: brRepoVals(requestedBy)}}
	}
	// None 看全部；申请人本人（不分大小写）看得到
	for _, c := range []struct {
		tx     *brTx
		viewer *string
	}{
		{withRepo(py.Strp("alice")), nil},
		{withRepo(py.Strp("alice")), brStrp("Alice")},
	} {
		if err := reposvc.RequireVisible(ctx, c.tx, brStrp(brRepoID), c.viewer, missing); err != nil {
			t.Errorf("require_visible（viewer=%v）应放行：%v", brDeref(c.viewer), err)
		}
	}
	// 别人、不带仓库（repo_id 为空）→ 404
	for _, c := range []struct {
		tx     *brTx
		repoID *string
	}{
		{withRepo(py.Strp("alice")), brStrp(brRepoID)},
		{withRepo(py.Strp("alice")), nil},
	} {
		err := reposvc.RequireVisible(ctx, c.tx, c.repoID, brStrp("bob"), missing)
		if !brNotFound(err) || brMessage(err) != missing {
			t.Errorf("require_visible（bob）应是 404、文案取调用方的：%v", err)
		}
	}
	if err := reposvc.RequireVisible(ctx, withRepo(nil), nil, nil, missing); err != nil {
		t.Errorf("repo_id 为空、viewer 为空应放行：%v", err)
	}
	// 仓库行不在：普通用户 404（文案取调用方的），viewer 为空照常放行
	ghost := brStrp("11111111-1111-4111-8111-111111111111")
	if err := reposvc.RequireVisible(ctx, &brTx{}, ghost, brStrp("alice"), "run not found"); !brNotFound(err) ||
		brMessage(err) != "run not found" {
		t.Errorf("仓库行缺失时普通用户应得 404、文案取调用方的：%v", err)
	}
	if err := reposvc.RequireVisible(ctx, &brTx{}, ghost, nil, "run not found"); err != nil {
		t.Errorf("仓库行缺失时 viewer 为空应放行：%v", err)
	}
}
