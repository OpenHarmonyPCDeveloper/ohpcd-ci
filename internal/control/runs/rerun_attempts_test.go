package runs

// 重新运行 = 同一次运行多出一次尝试：不连库就能钉住的部分。
//
// 真流程（作业真的重跑、下游跟着重跑、在并发组里排队、审计链）在 service_rerun_pgtest_test.go 与冒烟脚本里。
// 这里用小假事务与桩，只验判定、挑作业与拼出来的语句：
//
//	TestLatest            同一个作业有多行时取尝试号最大的那一行
//	TestRerunSlots        三种范围（全部 / 失败的 / 指定的）与连带重跑的下游
//	TestWindow            期限
//	TestRerunRunWrites    判定的先后、写入的语句与参数、审计
//	TestRerunRunRefusals  拒绝的先后
//	TestClosing           作业与运行的审计里带尝试号；最新一次尝试的记录跟着收尾
//	TestReadingAttempts   attempt 查询参数、attempts 列表、状态换成那一次的

import (
	"context"
	"errors"
	"fmt"
	"math/big"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"

	"github.com/OpenHarmonyPCDeveloper/ohpcd-kernel/control"
	"github.com/OpenHarmonyPCDeveloper/ohpcd-kernel/control/audit"
	"github.com/OpenHarmonyPCDeveloper/ohpcd-kernel/control/domain"
	"github.com/OpenHarmonyPCDeveloper/ohpcd-kernel/control/repos"
	"github.com/OpenHarmonyPCDeveloper/ohpcd-kernel/py"
)

const (
	raRunID    = "11111111-2222-4333-8444-555555555555"
	raRepoID   = "0b1c2d3e-4f50-4a6b-8c7d-8e9f0a1b2c3d"
	raTenantID = "0000cafe-0000-4000-8000-000000000001"
	raBuild2   = "abababab-abab-4ccc-8ddd-eeeeeeeeeeee" // 同一个作业在第 2 次尝试里的那一行
	raTest2    = "acacacac-acac-4ccc-8ddd-eeeeeeeeeeee"
)

var raNow = time.Date(2026, 12, 7, 12, 0, 0, 0, time.UTC)

// 五个作业：build → test → ship 是一条链，lint 与 docs 各自独立（docs 只依赖 build）
var raOrder = []string{"build", "test", "ship", "lint", "docs"}

var raIDS = map[string]string{
	"build": "aaaaaaaa-bbbb-4ccc-8ddd-eeeeeeeeeeee",
	"test":  "bbbbbbbb-bbbb-4ccc-8ddd-eeeeeeeeeeee",
	"ship":  "cccccccc-cccc-4ccc-8ddd-eeeeeeeeeeee",
	"lint":  "dddddddd-dddd-4ccc-8ddd-eeeeeeeeeeee",
	"docs":  "eeeeeeee-eeee-4ccc-8ddd-eeeeeeeeeeee",
}

// ─────────────────────────────────────────────────────────────
// 样本
// ─────────────────────────────────────────────────────────────

// raRunRow：一条已经结束（结论是失败）的 run。
func raRunRow(over func(r *runRow)) *runRow {
	conclusion := "failure"
	now := raNow
	r := &runRow{
		runID:        raMustUUID(raRunID),
		tenantID:     raMustUUID(raTenantID),
		repoID:       raMustUUID(raRepoID),
		runNumber:    7,
		runAttempt:   1,
		provider:     "atomgit",
		deliveryID:   "d-1",
		eventName:    "push",
		event:        py.NewOD("name", "push", "delivery_id", "d-1", "ref", "refs/heads/main", "actor", "octocat"),
		workflowPath: ".github/workflows/ci.yml",
		workflowName: py.Strp("ci"),
		headSHA:      strings.Repeat("a", 40),
		headRef:      "refs/heads/main",
		displayTitle: py.Strp("feat: hello"),
		status:       "completed",
		conclusion:   &conclusion,
		createdBy:    "service:ingress",
		createdAt:    &now,
		startedAt:    &now,
		completedAt:  &now,
		updatedAt:    &now,
		// 没有被请求取消、没有并发组是零值；排队方式缺省是 single
		concurrencyQueue: "single",
		repoFullName:     py.Strp("ohpcd/demo"),
	}
	if over != nil {
		over(r)
	}
	return r
}

// raJobOpt：raJob 的可选项；零值即缺省。
type raJobOpt struct {
	name       string
	needs      []string
	conclusion string // "" = success
	position   *int64
	attempt    int64  // 0 = 1
	jobID      string // "" = raIDS[key]
}

// raJob：run_jobs 的一行（已经结束的作业）。
func raJob(key string, over func(o *raJobOpt)) *jobRow {
	var o raJobOpt
	if over != nil {
		over(&o)
	}
	attempt := o.attempt
	if attempt == 0 {
		attempt = 1
	}
	name, jobID := o.name, o.jobID
	if name == "" {
		name = key
	}
	if jobID == "" {
		jobID = raIDS[key]
	}
	position := int64(slices.Index(raOrder, key))
	if o.position != nil {
		position = *o.position
	}
	conclusion := o.conclusion
	if conclusion == "" {
		conclusion = "success"
	}
	needs := make([]any, 0, len(o.needs))
	for _, n := range o.needs {
		needs = append(needs, n)
	}
	spec := py.NewOD("key", key, "needs", append([]any(nil), needs...), "strategy", py.NewOD())
	now := raNow
	return &jobRow{
		jobID:       raMustUUID(jobID),
		runID:       raMustUUID(raRunID),
		tenantID:    raMustUUID(raTenantID),
		key:         key,
		name:        name,
		attempt:     attempt,
		spec:        spec,
		needs:       needs,
		status:      "completed",
		conclusion:  &conclusion,
		outputs:     py.NewOD(),
		position:    position,
		startedAt:   &now,
		completedAt: &now,
	}
}

// raAttempt：run_attempts 的一行。
func raAttempt(number int64, over func(a *attemptRow)) *attemptRow {
	conclusion := "success"
	a := &attemptRow{
		attempt:     number,
		status:      "completed",
		conclusion:  &conclusion,
		startedAt:   &raNow,
		completedAt: &raNow,
		createdBy:   "octocat",
		createdAt:   &raNow,
	}
	if over != nil {
		over(a)
	}
	return a
}

// raRepo：仓库行。requestedBy 为 nil = 系统登记的仓库；state 是 repos 算出来的那一列（active / suspended）。
func raRepo(requestedBy *string, state string) *brRow {
	vals := brRepoVals(requestedBy)
	vals[12] = state
	return &brRow{vals: vals}
}

// raUUID：空串 = 没给（零值）。
func raUUID(text string) control.UUID {
	if text == "" {
		return control.UUID{}
	}
	return raMustUUID(text)
}

// raMustUUID：样本里的 UUID（写错了是这份测试的错，直接崩）。
func raMustUUID(text string) control.UUID {
	id, err := control.ParseUUID(text)
	if err != nil {
		panic("样本里的 UUID " + text + " 解析不了：" + err.Error())
	}
	return id
}

// raTime：时间列的值（nil = NULL；其余给时刻本身）。
func raTime(at *time.Time) any {
	if at == nil {
		return nil
	}
	return *at
}

// raJSON：JSON 形状的值的紧凑写法（样本列、做相等断言用）。
func raJSON(v any) string {
	text, err := py.Dumps(v)
	if err != nil {
		panic("样本编不成 JSON：" + err.Error())
	}
	return text
}

// raVal：回包里的一个字段（没有就报错）。
func raVal(t *testing.T, od *py.OD, key string) any {
	t.Helper()
	v, ok := od.Get(key)
	if !ok {
		t.Fatalf("回包里没有 %q 这一项：%s", key, brJSON(t, od))
	}
	return v
}

// raItems：回包里的一项列表（attempts / jobs）。
func raItems(t *testing.T, od *py.OD, key string) []*py.OD {
	t.Helper()
	raw, ok := raVal(t, od, key).([]any)
	if !ok {
		t.Fatalf("回包里的 %q 不是列表：%s", key, brJSON(t, od))
	}
	out := make([]*py.OD, 0, len(raw))
	for _, item := range raw {
		entry, ok := item.(*py.OD)
		if !ok {
			t.Fatalf("回包里的 %q 有不是对象的一项：%s", key, brJSON(t, item))
		}
		out = append(out, entry)
	}
	return out
}

// raError：这个错是不是给定状态码的领域错误；是就把它交回去核对 code / 文案。
func raError(t *testing.T, err error, status int) *domain.Error {
	t.Helper()
	de, ok := domain.AsError(err)
	if !ok {
		t.Fatalf("应为 %d 的领域错误，得到：%v", status, err)
	}
	if de.Status != status {
		t.Fatalf("应为 %d，得到 %d（%s）：%v", status, de.Status, de.Code, err)
	}
	return de
}

// ─────────────────────────────────────────────────────────────
// 假会话
// ─────────────────────────────────────────────────────────────

// raNamed：语句 → 名字（核对执行顺序用）。
var raNamed = []struct {
	stmt *control.Stmt
	name string
}{
	{getRunStmt, "peek"},
	{lockNumberStmt, "lock_number"},
	{lockRunStmt, "lock_run"},
	{lockJobsStmt, "lock_jobs"},
	{finishAttemptStmt, "finish_attempt"},
	{reopenRunStmt, "reopen"},
	{insertAttemptStmt, "insert_attempt"},
	{setTriggeringActorStmt, "set_actor"},
	{insertJobStmt, "insert_job"},
	// 工作流是否被停用（repos.RequireWorkflowEnabled）
	{repos.WorkflowStateStmt, "workflow_state"},
	// 读历史尝试与收尾用到的
	{jobsStmt, "jobs"},
	{jobsUptoStmt, "jobs_upto"},
	{attemptsStmt, "attempts"},
	{attemptRowStmt, "attempt_row"},
	{finishRunStmt, "finish_run"},
	{closeAttemptStmt, "close_attempt"},
	{finishJobStmt, "finish_job"},
}

// raCall：假会话收到的一条语句（名字）与具名实参。
type raCall struct {
	name   string
	sql    string
	params *py.OD
}

// raTx：假事务——按语句回预设的行，记下每条语句与参数。
type raTx struct {
	pgx.Tx
	t        *testing.T
	run      *runRow       // peek / lock_run（nil = 没有这一行）
	repo     *brRow        // 仓库行：可见范围 / 是否在接入中
	jobs     []*jobRow     // lock_jobs / jobs / jobs_upto
	attempts []*attemptRow // attempts / attempt_row
	reopen   int64         // reopen 语句影响的行数（默认 1，见 raSession；0 = 锁上之后 run 已不是已结束的）
	workflow *brRow        // workflow_states 的一行；nil = 没有记录 = 启用
	calls    []raCall
}

// raSession：造一个 raTx（reopen 语句影响的行数记 1）。
func raSession(t *testing.T, run *runRow, repo *brRow, jobs []*jobRow, attempts []*attemptRow) *raTx {
	return &raTx{t: t, run: run, repo: repo, jobs: jobs, attempts: attempts, reopen: 1}
}

func raHead(sql string) string {
	if len(sql) > 120 {
		return sql[:120]
	}
	return sql
}

// raShape：实参的可比形状（UUID 记成字符串，时间按时刻比，typed nil 记成 NULL）。
func raShape(v any) any {
	switch x := v.(type) {
	case control.UUID:
		return x.String()
	case *time.Time:
		if x == nil {
			return nil
		}
		return *x
	case *string:
		if x == nil {
			return nil
		}
	}
	return v
}

// record：记下一条语句；实参按绑定名记。
func (tx *raTx) record(stmt *control.Stmt, name, sql string, args []any) {
	call := raCall{name: name, sql: sql, params: py.NewOD()}
	if stmt != nil {
		if len(args) != len(stmt.Names) {
			tx.t.Fatalf("语句 %s 的实参 %d 个、绑定名 %d 个：%s", name, len(args), len(stmt.Names), raHead(sql))
		}
		for i, n := range stmt.Names {
			call.params.Set(n, raShape(args[i]))
		}
	}
	tx.calls = append(tx.calls, call)
}

// names：执行过的语句，按先后（仓库查询按文本认）。
func (tx *raTx) names() []string {
	out := []string{}
	for _, c := range tx.calls {
		out = append(out, c.name)
	}
	return out
}

func (tx *raTx) ran(name string) bool {
	return slices.Contains(tx.names(), name)
}

// paramsOf：某个语句第一次执行时的实参。
func (tx *raTx) paramsOf(name string) *py.OD {
	tx.t.Helper()
	for _, c := range tx.calls {
		if c.name == name {
			return c.params
		}
	}
	tx.t.Fatalf("没有执行过 %s；执行过的是 %v", name, tx.names())
	return nil
}

// allParamsOf：某个语句每次执行时的实参。
func (tx *raTx) allParamsOf(name string) []*py.OD {
	out := []*py.OD{}
	for _, c := range tx.calls {
		if c.name == name {
			out = append(out, c.params)
		}
	}
	return out
}

// wroteAnything：写入类的语句有没有执行过。
func (tx *raTx) wroteAnything() bool {
	return tx.ran("finish_attempt") || tx.ran("reopen") || tx.ran("insert_attempt") ||
		len(tx.allParamsOf("insert_job")) > 0
}

func raLookup(sql string) (*control.Stmt, string) {
	for _, n := range raNamed {
		if n.stmt.SQL == sql {
			return n.stmt, n.name
		}
	}
	return nil, ""
}

func raRunVals(r *runRow) []any {
	eventText := any(nil)
	if r.event != nil {
		eventText = raJSON(r.event)
	}
	return []any{
		r.runID.String(), r.tenantID.String(), r.repoID.String(), r.runNumber, r.runAttempt, r.provider,
		r.deliveryID, r.eventName, eventText, r.workflowPath, r.workflowName, r.headSHA, r.headRef,
		r.baseRef, r.displayTitle, r.status, r.conclusion, r.errText, r.createdBy, raTime(r.createdAt),
		raTime(r.startedAt), raTime(r.completedAt), raTime(r.updatedAt), raTime(r.cancelRequestedAt),
		r.concurrencyGroup, r.concurrencyCancelInProgress, r.concurrencyQueue, r.repoFullName,
	}
}

func raJSONColumn(v any) any {
	if v == nil {
		return nil
	}
	return raJSON(v)
}

// raJobVals：run_jobs 的一行（列序同 jobCols）。
func raJobVals(j *jobRow) []any {
	taskID := any(nil)
	if j.taskID.Valid {
		taskID = j.taskID.String()
	}
	return []any{
		j.jobID.String(), j.runID.String(), j.tenantID.String(), j.key, j.name, j.attempt, taskID,
		raJSONColumn(j.spec), raJSONColumn(j.needs), j.status, j.conclusion, raJSONColumn(j.result),
		raJSONColumn(j.outputs), j.position, j.errText, raTime(j.startedAt), raTime(j.completedAt),
		j.taskStatus, j.taskError, raJSONColumn(j.taskResult), raTime(j.taskFinishedAt), raTime(j.taskCancelRequestedAt),
	}
}

// raAttemptVals：run_attempts 的一行（列序同 attemptsStmt）。
func raAttemptVals(a *attemptRow) []any {
	return []any{a.attempt, a.status, a.conclusion, a.errText, raTime(a.startedAt), raTime(a.completedAt),
		a.createdBy, raTime(a.createdAt)}
}

func (tx *raTx) rows(vals [][]any) pgx.Rows {
	rows := make([]brRow, 0, len(vals))
	for _, v := range vals {
		rows = append(rows, brRow{vals: v})
	}
	return &brRows{rows: rows, i: -1}
}

func (tx *raTx) QueryRow(_ context.Context, sql string, args ...any) pgx.Row {
	stmt, name := raLookup(sql)
	if stmt == nil {
		if strings.Contains(sql, "FROM repositories r") { // repos.RequireVisible / RequireActive
			tx.record(nil, "repo", sql, args)
			if tx.repo == nil {
				return brMissing{}
			}
			return *tx.repo
		}
		if strings.Contains(sql, "FROM repo_members") {
			// 成员表（ADR-008）：查这个人在仓库里的角色。假事务里没有成员表——回「没有这一行」= 不是成员
			return brMissing{}
		}
		tx.t.Fatalf("意料之外的查行语句：%s", raHead(sql))
	}
	tx.record(stmt, name, sql, args)
	switch name {
	case "peek", "lock_run":
		if tx.run == nil {
			return brMissing{}
		}
		return brRow{vals: raRunVals(tx.run)}
	case "attempt_row":
		upto, ok := args[1].(int64)
		if !ok {
			tx.t.Fatalf("attempt_row 的第 2 个实参不是尝试号：%T", args[1])
		}
		for _, a := range tx.attempts {
			if a.attempt == upto {
				return brRow{vals: raAttemptVals(a)}
			}
		}
		return brMissing{}
	case "workflow_state":
		if tx.workflow == nil {
			return brMissing{}
		}
		return *tx.workflow
	}
	tx.t.Fatalf("意料之外的查行语句：%s", raHead(sql))
	return nil
}

func (tx *raTx) Query(_ context.Context, sql string, args ...any) (pgx.Rows, error) {
	stmt, name := raLookup(sql)
	if stmt == nil {
		tx.t.Fatalf("意料之外的查询语句：%s", raHead(sql))
	}
	tx.record(stmt, name, sql, args)
	var vals [][]any
	switch name {
	case "lock_jobs", "jobs":
		for _, j := range tx.jobs {
			vals = append(vals, raJobVals(j))
		}
	case "jobs_upto":
		upto, ok := args[1].(int64)
		if !ok {
			tx.t.Fatalf("jobs_upto 的第 2 个实参不是尝试号：%T", args[1])
		}
		for _, j := range tx.jobs {
			if attemptOf(j) <= upto {
				vals = append(vals, raJobVals(j))
			}
		}
	case "attempts":
		for _, a := range tx.attempts {
			vals = append(vals, raAttemptVals(a))
		}
	default:
		tx.t.Fatalf("意料之外的查询语句：%s", raHead(sql))
	}
	return tx.rows(vals), nil
}

func (tx *raTx) Exec(_ context.Context, sql string, args ...any) (pgconn.CommandTag, error) {
	stmt, name := raLookup(sql)
	if stmt == nil {
		if strings.Contains(sql, "FROM repositories r") {
			tx.record(nil, "repo", sql, args)
			return pgconn.NewCommandTag("SELECT 1"), nil
		}
		tx.t.Fatalf("意料之外的写入语句：%s", raHead(sql))
	}
	tx.record(stmt, name, sql, args)
	if name == "reopen" {
		return pgconn.NewCommandTag(fmt.Sprintf("UPDATE %d", tx.reopen)), nil
	}
	return pgconn.NewCommandTag("INSERT 0 1"), nil
}

// ─────────────────────────────────────────────────────────────
// 桩：进并发组、写审计、回读详情换成记参数的
// ─────────────────────────────────────────────────────────────

type raAudit struct {
	runID, eventType, actor string
	payload                 *py.OD
}

type raLoaded struct {
	runID   string
	viewer  *string
	attempt *int64
}

type raStubs struct {
	arrive *runRow
	audit  []raAudit
	loaded *raLoaded
}

func raService(seen *raStubs) *Service {
	return &Service{
		Now: func() time.Time { return raNow },
		hookArrive: func(_ context.Context, _ pgx.Tx, run *runRow) (*runRow, error) {
			copied := *run
			seen.arrive = &copied
			return run, nil
		},
		hookRecordRun: func(_ context.Context, _ pgx.Tx, runID string, e audit.Entry) (*audit.Event, error) {
			payload, _ := e.Payload.(*py.OD)
			seen.audit = append(seen.audit, raAudit{runID: runID, eventType: e.Type, actor: e.Actor, payload: payload})
			return &audit.Event{}, nil
		},
		hookGetRun: func(_ context.Context, _ pgx.Tx, runID string, viewer *string, attempt *int64) (*py.OD, error) {
			seen.loaded = &raLoaded{runID: runID, viewer: viewer, attempt: attempt}
			return py.NewOD("run_id", runID, "detail", true), nil
		},
	}
}

// raWantParams：语句的具名实参是否与期望一致（键不看先后；时间按时刻比，其余按 JSON 比）。
func raWantParams(t *testing.T, what string, got, want *py.OD) {
	t.Helper()
	if !slices.Equal(slices.Sorted(slices.Values(got.Keys)), slices.Sorted(slices.Values(want.Keys))) {
		t.Errorf("%s：实参的键是 %v，应为 %v", what, got.Keys, want.Keys)
		return
	}
	for _, key := range want.Keys {
		g, w := got.Vals[key], want.Vals[key]
		if wt, ok := w.(time.Time); ok {
			if gt, ok := g.(time.Time); !ok || !gt.Equal(wt) {
				t.Errorf("%s：%s 得到 %v，应为 %v", what, key, g, w)
			}
			continue
		}
		if brJSON(t, g) != brJSON(t, w) {
			t.Errorf("%s：%s 得到 %s，应为 %s", what, key, brJSON(t, g), brJSON(t, w))
		}
	}
}

// raWantNames：执行过的语句是否正好是这个顺序。
func raWantNames(t *testing.T, tx *raTx, want ...string) {
	t.Helper()
	if got := tx.names(); !slices.Equal(got, want) {
		t.Errorf("执行过的语句是 %v，应为 %v", got, want)
	}
}

// raGraph：build 失败、test 被跳过（依赖 build）。
func raGraph() []*jobRow {
	return []*jobRow{
		raJob("build", func(o *raJobOpt) { o.conclusion = "failure" }),
		raJob("test", func(o *raJobOpt) { o.needs = []string{"build"}; o.conclusion = "skipped" }),
	}
}

// ─────────────────────────────────────────────────────────────
// 当前的那一行
// ─────────────────────────────────────────────────────────────

func TestLatest(t *testing.T) {
	pairs := func(rows []*jobRow) [][2]any {
		out := make([][2]any, 0, len(rows))
		for _, j := range rows {
			out = append(out, [2]any{j.key, attemptOf(j)})
		}
		return out
	}

	t.Run("每个作业只留尝试号最大的那一行", func(t *testing.T) {
		rows := []*jobRow{
			raJob("build", func(o *raJobOpt) { o.conclusion = "failure" }),
			raJob("test", func(o *raJobOpt) { o.conclusion = "skipped" }),
			raJob("test", func(o *raJobOpt) { o.jobID = raTest2; o.attempt = 2 }),
			raJob("build", func(o *raJobOpt) { o.jobID = raBuild2; o.attempt = 2 }),
		}
		out := latest(rows)
		brWant(t, "（作业 id，尝试号）", pairs(out), []any{[]any{"build", int64(2)}, []any{"test", int64(2)}})
		ids := []string{}
		for _, j := range out {
			ids = append(ids, j.jobID.String())
		}
		brWant(t, "取到的是第 2 次尝试里的那一行", ids, []string{raBuild2, raTest2})
		conclusions := []string{}
		for _, j := range out {
			conclusions = append(conclusions, *j.conclusion)
		}
		brWant(t, "结论取最新那一行的", conclusions, []string{"success", "success"})
	})

	t.Run("没重跑的作业沿用上一次的那一行", func(t *testing.T) {
		// 只重跑了 build：test 沿用第 1 次尝试的结果，不会从当前视图里消失
		out := latest([]*jobRow{
			raJob("build", func(o *raJobOpt) { o.jobID = raBuild2; o.attempt = 2 }),
			raJob("test", func(o *raJobOpt) { o.conclusion = "skipped" }),
		})
		brWant(t, "（作业 id，尝试号）", pairs(out), []any{[]any{"build", int64(2)}, []any{"test", int64(1)}})
	})

	t.Run("没有尝试号的行按第 1 次算", func(t *testing.T) {
		// 迁移之前的旧数据没有这一列（缺省 1）；内存里造的行 attempt 是 0
		out := latest([]*jobRow{raJob("build", func(o *raJobOpt) { o.attempt = 0 })})
		brWant(t, "（作业 id，尝试号）", pairs(out), []any{[]any{"build", int64(1)}})
	})

	t.Run("顺序先按 position 再按 job_id", func(t *testing.T) {
		rows := []*jobRow{raJob("lint", nil), raJob("docs", nil), raJob("build", nil)}
		keys := []string{}
		for _, j := range latest(rows) {
			keys = append(keys, j.key)
		}
		brWant(t, "展示顺序", keys, []string{"build", "lint", "docs"})
	})

	t.Run("作业字典带尝试号", func(t *testing.T) {
		brWant(t, "第 3 次尝试的作业", raVal(t, jobDict(raJob("build", func(o *raJobOpt) { o.attempt = 3 })), "attempt"), int64(3))
		brWant(t, "没有尝试号的行", raVal(t, jobDict(raJob("build", func(o *raJobOpt) { o.attempt = 0 })), "attempt"), int64(1))
	})
}

// ─────────────────────────────────────────────────────────────
// 下游的就绪判断
// ─────────────────────────────────────────────────────────────

// ndSpec：存下来的作业规格的完整形状（Job.ToDict）。
func ndSpec(t *testing.T, needs ...string) *Job {
	t.Helper()
	list := make([]any, 0, len(needs))
	for _, need := range needs {
		list = append(list, need)
	}
	steps := make([]any, 0)
	job, err := JobFromDict(newDict(
		"key", "test", "name", "test", "needs", &List{Items: list}, "capabilities", &List{Items: []any{"linux"}},
		"env", NewDict(), "defaults", NewDict(), "timeout_sec", big.NewInt(3600), "continue_on_error", false,
		"steps", &List{Items: steps}, "condition", nil, "outputs", NewDict(), "matrix", NewDict(), "strategy", NewDict(),
	))
	if err != nil {
		t.Fatalf("Job.from_dict：%v", err)
	}
	return job
}

// ndRow：run_jobs 的一行：已经结束、结论 success；status / conclusion 由 over 改。
// 作业编号每行一个，这里按先后编。
var ndSeq int

func ndRow(key string, over func(*jobRow)) *jobRow {
	ndSeq++
	success := "success"
	row := &jobRow{
		jobID: raMustUUID(fmt.Sprintf("11111111-2222-4333-8444-%012d", ndSeq)),
		key:   key, name: key, status: "completed", conclusion: &success,
		spec:  py.NewOD("key", key, "needs", []any{}),
		needs: []any{},
	}
	if over != nil {
		over(row)
	}
	return row
}

// TestNeedsDone：下游的就绪判断——依赖的作业 id 下全部行都有结论才算到齐（矩阵作业展开后有多行）。
func TestNeedsDone(t *testing.T) {
	t.Run("没有矩阵的作业：它那一行完成就算到齐", func(t *testing.T) {
		if !needsDone(ndSpec(t, "build"), []*jobRow{ndRow("build", nil)}) {
			t.Error("build 已完成，下游应当就绪")
		}
	})
	t.Run("矩阵作业有一行没结束就不算到齐", func(t *testing.T) {
		rows := []*jobRow{
			ndRow("build", func(j *jobRow) { j.name = "build (linux)" }),
			ndRow("build", func(j *jobRow) { j.name = "build (macos)"; j.status = "queued"; j.conclusion = nil }),
		}
		if needsDone(ndSpec(t, "build"), rows) {
			t.Error("矩阵还有一行在排队，下游不该就绪")
		}
	})
	t.Run("矩阵作业的全部行都有结论就算到齐", func(t *testing.T) {
		rows := []*jobRow{
			ndRow("build", func(j *jobRow) { j.name = "build (linux)" }),
			ndRow("build", func(j *jobRow) { j.name = "build (macos)"; failed := "failure"; j.conclusion = &failed }),
		}
		if !needsDone(ndSpec(t, "build"), rows) {
			t.Error("矩阵的行都已有结论（一行失败也算），下游应当就绪")
		}
	})
	t.Run("每个依赖的作业都要到齐", func(t *testing.T) {
		rows := []*jobRow{ndRow("build", nil), ndRow("build", nil), ndRow("lint", nil)}
		if needsDone(ndSpec(t, "build", "lint", "docs"), rows) {
			t.Error("docs 还没有任何一行，下游不该就绪")
		}
	})
	t.Run("不依赖任何作业的作业总是就绪", func(t *testing.T) {
		if !needsDone(ndSpec(t), nil) {
			t.Error("不依赖任何作业的作业应当总是就绪")
		}
	})
}

// ─────────────────────────────────────────────────────────────
// 挑要重跑的作业
// ─────────────────────────────────────────────────────────────

// raSlots：调 rerunSlots 按范围挑出要重跑的作业。
func raSlots(t *testing.T, current []*jobRow, scope, jobID string) []*jobRow {
	t.Helper()
	out, err := rerunSlots(current, scope, raUUID(jobID))
	if err != nil {
		t.Fatalf("_rerun_slots（%s）：%v", scope, err)
	}
	return out
}

func raKeys(t *testing.T, current []*jobRow, scope, jobID string) []string {
	t.Helper()
	keys := []string{}
	for _, j := range raSlots(t, current, scope, jobID) {
		keys = append(keys, j.key)
	}
	return keys
}

func TestRerunSlots(t *testing.T) {
	rows := func() []*jobRow {
		return []*jobRow{
			raJob("build", func(o *raJobOpt) { o.conclusion = "failure" }),
			raJob("test", func(o *raJobOpt) { o.needs = []string{"build"} }),
			raJob("ship", func(o *raJobOpt) { o.needs = []string{"test"} }),
			raJob("lint", nil),
			raJob("docs", func(o *raJobOpt) { o.needs = []string{"build"} }),
		}
	}

	t.Run("all 是全部作业", func(t *testing.T) {
		brWant(t, "all", raKeys(t, rows(), "all", ""), raOrder)
	})

	t.Run("failed 取失败的作业与依赖它们的", func(t *testing.T) {
		// build 失败：依赖它的 test、docs，以及再往下的 ship 都重跑；无关的 lint 不重跑
		brWant(t, "failed", raKeys(t, rows(), "failed", ""), []string{"build", "test", "ship", "docs"})
	})

	t.Run("靠下的一处失败只带它自己的下游", func(t *testing.T) {
		down := []*jobRow{
			raJob("build", nil),
			raJob("test", func(o *raJobOpt) { o.needs = []string{"build"}; o.conclusion = "failure" }),
			raJob("ship", func(o *raJobOpt) { o.needs = []string{"test"} }),
			raJob("docs", func(o *raJobOpt) { o.needs = []string{"build"} }),
		}
		brWant(t, "failed", raKeys(t, down, "failed", ""), []string{"test", "ship"})
	})

	t.Run("上游失败时被跳过的作业也重跑", func(t *testing.T) {
		// 被跳过的作业不算失败；但它依赖失败的那个，所以照样在重跑范围里
		skipped := []*jobRow{
			raJob("build", func(o *raJobOpt) { o.conclusion = "timed_out" }),
			raJob("test", func(o *raJobOpt) { o.needs = []string{"build"}; o.conclusion = "skipped" }),
		}
		brWant(t, "failed", raKeys(t, skipped, "failed", ""), []string{"build", "test"})
	})

	t.Run("没有失败的作业是 409", func(t *testing.T) {
		_, err := rerunSlots([]*jobRow{raJob("build", nil), raJob("test", func(o *raJobOpt) { o.conclusion = "skipped" })},
			"failed", control.UUID{})
		if de := raError(t, err, 409); de.Code != "no_failed_jobs" {
			t.Errorf("code 得到 %q，应为 no_failed_jobs", de.Code)
		}
	})

	t.Run("job 取它自己和它的下游", func(t *testing.T) {
		brWant(t, "docs", raKeys(t, rows(), "job", raIDS["docs"]), []string{"docs"})
		brWant(t, "build", raKeys(t, rows(), "job", raIDS["build"]), []string{"build", "test", "ship", "docs"})
	})

	t.Run("不在这个 run 里的作业是 404", func(t *testing.T) {
		_, err := rerunSlots(rows(), "job", raUUID(raBuild2))
		if de := raError(t, err, 404); de.Message != "job not found: "+raBuild2 {
			t.Errorf("文案得到 %q", de.Message)
		}
	})

	t.Run("矩阵作业按行挑", func(t *testing.T) {
		// 矩阵里只有失败的那一行重跑；依赖这个作业的下游照常算作下游
		matrix := []*jobRow{
			raJob("build", func(o *raJobOpt) { o.name = "build (ubuntu-latest)" }),
			raJob("build", func(o *raJobOpt) { o.name = "build (macos-latest)"; o.jobID = raBuild2; o.conclusion = "failure" }),
			raJob("test", func(o *raJobOpt) { o.needs = []string{"build"} }),
		}
		brWant(t, "failed（成功的那一行不重跑）", raKeys(t, matrix, "failed", ""), []string{"build", "test"})
		names := []string{}
		for _, j := range raSlots(t, matrix, "failed", "") {
			names = append(names, j.name)
		}
		brWant(t, "重跑的行", names, []string{"build (macos-latest)", "test"})
	})

	t.Run("needs 缺省也行", func(t *testing.T) {
		tolerant := []*jobRow{
			raJob("build", func(o *raJobOpt) { o.conclusion = "failure" }),
			raJob("test", nil),
		}
		tolerant[1].needs = nil
		brWant(t, "failed", raKeys(t, tolerant, "failed", ""), []string{"build"})
	})
}

// ─────────────────────────────────────────────────────────────
// 期限
// ─────────────────────────────────────────────────────────────

func TestWindow(t *testing.T) {
	t.Run("限制与 Actions 相同", func(t *testing.T) {
		if RerunWindow != 30*24*time.Hour || MaxReruns != 50 {
			t.Errorf("期限 %s、次数 %d，应为 30 天 / 50 次", RerunWindow, MaxReruns)
		}
		brWant(t, "范围", RerunScopes, []string{"all", "failed", "job"})
	})

	t.Run("从最初运行算 30 天", func(t *testing.T) {
		edge := raNow.Add(-30 * 24 * time.Hour)
		if expired(&edge, raNow) {
			t.Errorf("刚好 30 天：不应过期")
		}
		before := edge.Add(-time.Second)
		if !expired(&before, raNow) {
			t.Errorf("30 天零 1 秒之前：应已过期")
		}
	})

	t.Run("没有创建时间就不过期", func(t *testing.T) {
		if expired(nil, raNow) {
			t.Errorf("创建时间为空不应过期")
		}
	})
}

// ─────────────────────────────────────────────────────────────
// rerun_run：写入
// ─────────────────────────────────────────────────────────────

func TestRerunRunWrites(t *testing.T) {
	active := raRepo(py.Strp("alice"), "active")
	plain := py.Strp("alice")
	ctx := context.Background()

	t.Run("新的一次尝试该写的都写了", func(t *testing.T) {
		var seen raStubs
		s := raSession(t, raRunRow(nil), active, raGraph(), nil)
		out, err := raService(&seen).RerunRun(ctx, s, raRunID, "alice", plain, "all", nil)
		if err != nil {
			t.Fatalf("rerun_run：%v", err)
		}
		brWant(t, "返回的是回读的详情", out, py.NewOD("run_id", raRunID, "detail", true))
		if seen.loaded == nil || seen.loaded.runID != raRunID || seen.loaded.viewer == nil ||
			*seen.loaded.viewer != "alice" || seen.loaded.attempt != nil {
			t.Errorf("回读详情时沿用请求人的可见范围：得到 %+v", seen.loaded)
		}
		// 先不加锁看一眼 → 可见范围 → 仓库咨询锁 → run 行锁 → 仓库是否在接入中 → 工作流是否被停用 →
		// 作业行锁 → 写入
		raWantNames(t, s, "peek", "repo", "lock_number", "lock_run", "repo", "workflow_state", "lock_jobs",
			"finish_attempt", "reopen", "insert_attempt", "set_actor", "insert_job", "insert_job")
		raWantParams(t, "查工作流状态的实参", s.paramsOf("workflow_state"),
			py.NewOD("repo_id", raRepoID, "path", ".github/workflows/ci.yml"))
	})

	t.Run("先抄下刚结束的那一次，再重开 run", func(t *testing.T) {
		var seen raStubs
		s := raSession(t, raRunRow(nil), active, raGraph(), nil)
		if _, err := raService(&seen).RerunRun(ctx, s, raRunID, "alice", nil, "all", nil); err != nil {
			t.Fatalf("rerun_run：%v", err)
		}
		raWantParams(t, "finish_attempt 的实参", s.paramsOf("finish_attempt"), py.NewOD(
			"run_id", raRunID, "attempt", int64(1), "status", "completed", "conclusion", "failure",
			"error", nil, "started_at", raNow, "completed_at", raNow))
	})

	t.Run("新的尝试记录写明是谁发起的", func(t *testing.T) {
		var seen raStubs
		s := raSession(t, raRunRow(nil), active, raGraph(), nil)
		if _, err := raService(&seen).RerunRun(ctx, s, raRunID, "service:ingress", nil, "all", nil); err != nil {
			t.Fatalf("rerun_run：%v", err)
		}
		raWantParams(t, "insert_attempt 的实参", s.paramsOf("insert_attempt"), py.NewOD(
			"run_id", raRunID, "attempt", int64(2), "created_by", "service:ingress"))
	})

	t.Run("新的作业行照抄旧的", func(t *testing.T) {
		var seen raStubs
		graph := raGraph()
		s := raSession(t, raRunRow(nil), active, graph, nil)
		if _, err := raService(&seen).RerunRun(ctx, s, raRunID, "alice", nil, "all", nil); err != nil {
			t.Fatalf("rerun_run：%v", err)
		}
		written := s.allParamsOf("insert_job")
		keys := []string{}
		for _, w := range written {
			keys = append(keys, py.Str(raVal(t, w, "key")))
		}
		brWant(t, "插了哪些作业", keys, []string{"build", "test"})
		if len(written) != len(graph) {
			t.Fatalf("插了 %d 行，应为 %d 行", len(written), len(graph))
		}
		for i, w := range written {
			row := graph[i]
			what := "作业 " + row.key
			brWant(t, what+"：run_id", raVal(t, w, "run_id"), raRunID)
			brWant(t, what+"：tenant_id", raVal(t, w, "tenant_id"), raTenantID)
			brWant(t, what+"：name", raVal(t, w, "name"), row.name)
			brWant(t, what+"：position", raVal(t, w, "position"), row.position)
			brWant(t, what+"：spec", brEvent(t, py.Str(raVal(t, w, "spec"))), row.spec)
			brWant(t, what+"：needs", brEvent(t, py.Str(raVal(t, w, "needs"))), row.needs)
			brWant(t, what+"：记在新的尝试上", raVal(t, w, "attempt"), int64(2))
			id := py.Str(raVal(t, w, "job_id"))
			if parsed, err := control.ParseUUID(id); err != nil || parsed.String() != id {
				t.Errorf("%s：job_id %q 不是规范写法的 UUID", what, id)
			}
		}
		if brJSON(t, raVal(t, written[0], "job_id")) == brJSON(t, raVal(t, written[1], "job_id")) {
			t.Errorf("每次重跑的作业都是新的一行：两行的 job_id 相同")
		}
		// 旧行原样留着：没有重跑的作业靠它们沿用上一次的结果
		for _, c := range s.calls {
			if strings.Contains(c.sql, "DELETE") || strings.Contains(c.sql, "UPDATE run_jobs") {
				t.Errorf("不该动旧的作业行，却执行了：%s", raHead(c.sql))
			}
		}
	})

	t.Run("run 重开成下一次尝试", func(t *testing.T) {
		var seen raStubs
		s := raSession(t, raRunRow(func(r *runRow) { r.runAttempt = 7 }), active, raGraph(), nil)
		if _, err := raService(&seen).RerunRun(ctx, s, raRunID, "alice", nil, "all", nil); err != nil {
			t.Fatalf("rerun_run：%v", err)
		}
		raWantParams(t, "reopen 的实参", s.paramsOf("reopen"), py.NewOD("run_id", raRunID))
		brWant(t, "新尝试号", raVal(t, s.paramsOf("insert_attempt"), "attempt"), int64(8))
		if seen.arrive == nil {
			t.Fatalf("没有进并发组（_arrive 没被叫到）")
		}
		brWant(t, "进组时的 run_attempt", seen.arrive.runAttempt, int64(8))
		brWant(t, "进组时的 status", seen.arrive.status, "queued")
		if seen.arrive.startedAt != nil || seen.arrive.conclusion != nil || seen.arrive.completedAt != nil ||
			seen.arrive.cancelRequestedAt != nil {
			t.Errorf("进组时的 run 应是刚重开的样子：started_at=%v conclusion=%v completed_at=%v cancel_requested_at=%v",
				seen.arrive.startedAt, seen.arrive.conclusion, seen.arrive.completedAt, seen.arrive.cancelRequestedAt)
		}
	})

	t.Run("actor 不动，发起重新运行的人记在旁边", func(t *testing.T) {
		// 权限沿用最初触发人：事件里的 actor 不动，发起重新运行的人记在 triggering_actor 上
		var seen raStubs
		s := raSession(t, raRunRow(nil), active, raGraph(), nil)
		if _, err := raService(&seen).RerunRun(ctx, s, raRunID, "alice", nil, "all", nil); err != nil {
			t.Fatalf("rerun_run：%v", err)
		}
		raWantParams(t, "set_actor 的实参", s.paramsOf("set_actor"), py.NewOD("run_id", raRunID, "actor", "alice"))
		sql := setTriggeringActorStmt.SQL
		if !strings.Contains(sql, "{triggering_actor}") {
			t.Errorf("set_actor 的语句应写 {triggering_actor}：%s", sql)
		}
		if strings.Contains(strings.ReplaceAll(sql, "{triggering_actor}", ""), "actor}") {
			t.Errorf("set_actor 的语句只该改 triggering_actor，不该动 actor：%s", sql)
		}
		if seen.arrive == nil {
			t.Fatalf("没有进并发组（_arrive 没被叫到）")
		}
		brWant(t, "进组时的事件", seen.arrive.event, py.NewOD("name", "push", "delivery_id", "d-1", "ref", "refs/heads/main",
			"actor", "octocat", "triggering_actor", "alice"))
	})

	t.Run("没有事件载荷的 run 不记发起人", func(t *testing.T) {
		var seen raStubs
		s := raSession(t, raRunRow(func(r *runRow) { r.event = nil }), active, raGraph(), nil)
		if _, err := raService(&seen).RerunRun(ctx, s, raRunID, "alice", nil, "all", nil); err != nil {
			t.Fatalf("rerun_run：%v", err)
		}
		if s.ran("set_actor") {
			t.Errorf("没有事件载荷时不应执行 set_actor")
		}
	})

	t.Run("审计写明尝试号与重跑的作业", func(t *testing.T) {
		var seen raStubs
		s := raSession(t, raRunRow(func(r *runRow) { r.runAttempt = 3 }), active, raGraph(), nil)
		if _, err := raService(&seen).RerunRun(ctx, s, raRunID, "alice", nil, "failed", nil); err != nil {
			t.Fatalf("rerun_run：%v", err)
		}
		if len(seen.audit) != 1 {
			t.Fatalf("应记 1 条审计，记了 %d 条", len(seen.audit))
		}
		got := seen.audit[0]
		if got.runID != raRunID || got.eventType != "run.attempt_started" || got.actor != "alice" {
			t.Errorf("审计的 run_id / event_type / actor 得到 %q / %q / %q", got.runID, got.eventType, got.actor)
		}
		brWant(t, "审计的载荷", got.payload, py.NewOD("attempt", int64(4), "scope", "failed", "jobs", []any{"build", "test"}))
	})

	t.Run("只有挑中的作业插新行", func(t *testing.T) {
		var seen raStubs
		jobs := []*jobRow{
			raJob("build", nil),
			raJob("test", func(o *raJobOpt) { o.conclusion = "failure" }),
			raJob("ship", func(o *raJobOpt) { o.needs = []string{"test"} }),
			raJob("lint", nil),
		}
		keys := func(s *raTx) []string {
			out := []string{}
			for _, w := range s.allParamsOf("insert_job") {
				out = append(out, py.Str(raVal(t, w, "key")))
			}
			return out
		}
		s := raSession(t, raRunRow(nil), active, jobs, nil)
		if _, err := raService(&seen).RerunRun(ctx, s, raRunID, "alice", nil, "failed", nil); err != nil {
			t.Fatalf("rerun_run（failed）：%v", err)
		}
		brWant(t, "failed", keys(s), []string{"test", "ship"})

		s = raSession(t, raRunRow(nil), active, jobs, nil)
		lint := raIDS["lint"]
		if _, err := raService(&seen).RerunRun(ctx, s, raRunID, "alice", nil, "job", &lint); err != nil {
			t.Fatalf("rerun_run（job）：%v", err)
		}
		brWant(t, "job lint", keys(s), []string{"lint"})
	})

	t.Run("重开的语句只动已经结束的 run", func(t *testing.T) {
		sql := reopenRunStmt.SQL
		for _, want := range []string{"run_attempt = run_attempt + 1", "status = 'completed'", "conclusion = NULL",
			"cancel_requested_at = NULL"} {
			if !strings.Contains(sql, want) {
				t.Errorf("重开的语句应含 %q：%s", want, sql)
			}
		}
		if strings.Contains(sql, "concurrency_group") {
			t.Errorf("并发组的归属不动（重新运行之后照常进组），语句里不该有它：%s", sql)
		}
	})

	t.Run("管理员与服务令牌不查可见范围", func(t *testing.T) {
		var seen raStubs
		s := raSession(t, raRunRow(nil), active, raGraph(), nil)
		if _, err := raService(&seen).RerunRun(ctx, s, raRunID, "service:ingress", nil, "all", nil); err != nil {
			t.Fatalf("rerun_run：%v", err)
		}
		if names := s.names(); !slices.Equal(names[:min(5, len(names))],
			[]string{"peek", "lock_number", "lock_run", "repo", "workflow_state"}) {
			t.Errorf("前五条语句是 %v", names)
		}
	})

	t.Run("工作流被停用是 409，什么都不写", func(t *testing.T) {
		// 仓库还在接入中，拦在工作流这一道，作业行都没有去锁
		var seen raStubs
		off := brRow{vals: []any{"disabled_manually", "alice", raNow}}
		s := raSession(t, raRunRow(nil), active, raGraph(), nil)
		s.workflow = &off
		_, err := raService(&seen).RerunRun(ctx, s, raRunID, "alice", plain, "all", nil)
		if problem := raError(t, err, 409); problem.Code != "workflow_disabled" {
			t.Errorf("错误码是 %q", problem.Code)
		}
		if got := brMessage(err); got != "工作流已停用，不能重新运行" {
			t.Errorf("文案是 %q", got)
		}
		raWantNames(t, s, "peek", "repo", "lock_number", "lock_run", "repo", "workflow_state")
		if s.wroteAnything() {
			t.Errorf("被拒绝时什么都不该写，执行过的是 %v", s.names())
		}
	})

	t.Run("有并发组的照常进组", func(t *testing.T) {
		var seen raStubs
		run := raRunRow(func(r *runRow) { r.concurrencyGroup = py.Strp("ci-main") })
		s := raSession(t, run, active, raGraph(), nil)
		if _, err := raService(&seen).RerunRun(ctx, s, raRunID, "alice", nil, "all", nil); err != nil {
			t.Fatalf("rerun_run：%v", err)
		}
		if seen.arrive == nil || seen.arrive.concurrencyGroup == nil || *seen.arrive.concurrencyGroup != "ci-main" {
			t.Fatalf("进组时的并发组得到 %+v", seen.arrive)
		}
		if !s.ran("lock_number") {
			t.Errorf("进组之前要先拿仓库的咨询锁")
		}
	})
}

// ─────────────────────────────────────────────────────────────
// rerun_run：拒绝
// ─────────────────────────────────────────────────────────────

func TestRerunRunRefusals(t *testing.T) {
	active := raRepo(py.Strp("alice"), "active")
	suspended := raRepo(py.Strp("alice"), "suspended")
	alice := py.Strp("alice")
	ctx := context.Background()

	t.Run("看不见的 run 在任何锁之前就是 404", func(t *testing.T) {
		var seen raStubs
		s := raSession(t, raRunRow(nil), raRepo(py.Strp("bob"), "active"), raGraph(), nil)
		_, err := raService(&seen).RerunRun(ctx, s, raRunID, "alice", alice, "all", nil)
		if de := raError(t, err, 404); de.Message != "run not found: "+raRunID {
			t.Errorf("文案得到 %q", de.Message)
		}
		raWantNames(t, s, "peek", "repo")
	})

	t.Run("没结束的 run 是 409", func(t *testing.T) {
		for _, status := range []string{"queued", "action_required"} {
			var seen raStubs
			s := raSession(t, raRunRow(func(r *runRow) { r.status = status; r.conclusion = nil }), active, raGraph(), nil)
			_, err := raService(&seen).RerunRun(ctx, s, raRunID, "alice", nil, "all", nil)
			if de := raError(t, err, 409); de.Code != "run_not_completed" {
				t.Errorf("%s：code 得到 %q", status, de.Code)
			}
			if s.wroteAnything() {
				t.Errorf("%s：不该写任何东西", status)
			}
		}
	})

	t.Run("所属仓库已停用是 409", func(t *testing.T) {
		var seen raStubs
		s := raSession(t, raRunRow(nil), suspended, raGraph(), nil)
		_, err := raService(&seen).RerunRun(ctx, s, raRunID, "alice", nil, "all", nil)
		if de := raError(t, err, 409); de.Code != "repository_not_active" {
			t.Errorf("code 得到 %q", de.Code)
		}
		if s.wroteAnything() || s.ran("lock_jobs") {
			t.Errorf("仓库停用时不应写任何东西，也不该锁作业：%v", s.names())
		}
	})

	t.Run("期限在次数之前判定", func(t *testing.T) {
		var seen raStubs
		old := raNow.Add(-31 * 24 * time.Hour)
		s := raSession(t, raRunRow(func(r *runRow) { r.createdAt = &old; r.runAttempt = 51 }), active, raGraph(), nil)
		_, err := raService(&seen).RerunRun(ctx, s, raRunID, "alice", nil, "all", nil)
		de := raError(t, err, 409)
		if de.Code != "rerun_window_expired" {
			t.Errorf("code 得到 %q", de.Code)
		}
		if !strings.Contains(de.Message, "30 天前") {
			t.Errorf("文案得到 %q", de.Message)
		}
		if s.wroteAnything() {
			t.Errorf("超过期限不该写任何东西")
		}
	})

	t.Run("重新运行 50 次是上限", func(t *testing.T) {
		// 第 51 次尝试 = 重新运行了 50 次：到此为止
		var seen raStubs
		s := raSession(t, raRunRow(func(r *runRow) { r.runAttempt = 51 }), active, raGraph(), nil)
		_, err := raService(&seen).RerunRun(ctx, s, raRunID, "alice", nil, "all", nil)
		if de := raError(t, err, 409); de.Code != "rerun_limit" {
			t.Errorf("code 得到 %q", de.Code)
		}
		if s.wroteAnything() {
			t.Errorf("超过上限不该写任何东西")
		}

		s = raSession(t, raRunRow(func(r *runRow) { r.runAttempt = 50 }), active, raGraph(), nil)
		if _, err := raService(&seen).RerunRun(ctx, s, raRunID, "alice", nil, "all", nil); err != nil {
			t.Fatalf("第 50 次重新运行应被允许：%v", err)
		}
		brWant(t, "新的尝试号", raVal(t, s.paramsOf("insert_attempt"), "attempt"), int64(51))
	})

	t.Run("从来没有作业的 run 是 409", func(t *testing.T) {
		var seen raStubs
		s := raSession(t, raRunRow(nil), active, nil, nil)
		_, err := raService(&seen).RerunRun(ctx, s, raRunID, "alice", nil, "all", nil)
		if de := raError(t, err, 409); de.Code != "run_not_rerunnable" {
			t.Errorf("code 得到 %q", de.Code)
		}
		if s.wroteAnything() {
			t.Errorf("不该写任何东西")
		}
	})

	t.Run("没有失败的作业是 409", func(t *testing.T) {
		var seen raStubs
		cancelled := raJob("build", func(o *raJobOpt) { o.conclusion = "cancelled" })
		s := raSession(t, raRunRow(func(r *runRow) { r.conclusion = py.Strp("cancelled") }), active, []*jobRow{cancelled}, nil)
		_, err := raService(&seen).RerunRun(ctx, s, raRunID, "alice", nil, "failed", nil)
		if de := raError(t, err, 409); de.Code != "no_failed_jobs" {
			t.Errorf("code 得到 %q", de.Code)
		}
		if s.wroteAnything() {
			t.Errorf("不该写任何东西")
		}
	})

	t.Run("不认识的作业是 404", func(t *testing.T) {
		var seen raStubs
		lint := raIDS["lint"]
		s := raSession(t, raRunRow(nil), active, raGraph(), nil)
		_, err := raService(&seen).RerunRun(ctx, s, raRunID, "alice", nil, "job", &lint)
		if de := raError(t, err, 404); de.Message != "job not found: "+lint {
			t.Errorf("文案得到 %q", de.Message)
		}
		if s.wroteAnything() {
			t.Errorf("不该写任何东西")
		}
	})

	t.Run("被拒绝时不记审计", func(t *testing.T) {
		var seen raStubs
		s := raSession(t, raRunRow(func(r *runRow) { r.status = "in_progress" }), active, raGraph(), nil)
		// 进行中的 run 应被拒绝（不是 409 就在 raError 里报错）
		if _, err := raService(&seen).RerunRun(ctx, s, raRunID, "alice", nil, "all", nil); err == nil {
			t.Fatalf("进行中的 run 应被拒绝")
		} else {
			raError(t, err, 409)
		}
		if len(seen.audit) != 0 || seen.arrive != nil {
			t.Errorf("被拒绝时不应记审计、不应进并发组：审计 %d 条，arrive=%v", len(seen.audit), seen.arrive)
		}
	})

	t.Run("scope 与 job_id 要对得上", func(t *testing.T) {
		lint := raIDS["lint"]
		for _, c := range []struct {
			scope, jobID, why string
		}{
			{"everything", "", "范围不认识"},
			{"job", "", "指定作业却没给是哪个"},
			{"all", lint, "全部作业却指定了一个"},
			{"failed", lint, "失败的作业却指定了一个"},
		} {
			var seen raStubs
			s := raSession(t, raRunRow(nil), active, raGraph(), nil)
			var jobID *string
			if c.jobID != "" {
				jobID = &c.jobID
			}
			_, err := raService(&seen).RerunRun(ctx, s, raRunID, "alice", nil, c.scope, jobID)
			raError(t, err, 422) // c.why：这一条为什么不对
			if len(s.calls) != 0 {
				t.Errorf("%s：参数不对就不去碰数据库，却执行了 %v", c.why, s.names())
			}
		}
	})

	t.Run("编号必须是 UUID", func(t *testing.T) {
		var seen raStubs
		s := raSession(t, raRunRow(nil), active, raGraph(), nil)
		if _, err := raService(&seen).RerunRun(ctx, s, "not-a-uuid", "alice", nil, "all", nil); !brIsValidation(err) {
			t.Errorf("run 编号不是 UUID 应为 422，得到：%v", err)
		}
		bad := "not-a-uuid"
		if _, err := raService(&seen).RerunRun(ctx, s, raRunID, "alice", nil, "job", &bad); !brIsValidation(err) {
			t.Errorf("job 编号不是 UUID 应为 422，得到：%v", err)
		}
		if len(s.calls) != 0 {
			t.Errorf("编号不对就不去碰数据库，却执行了 %v", s.names())
		}
	})

	t.Run("锁上之后发现 run 已经不是已结束的，就不重开", func(t *testing.T) {
		var seen raStubs
		s := raSession(t, raRunRow(nil), active, raGraph(), nil)
		s.reopen = 0
		_, err := raService(&seen).RerunRun(ctx, s, raRunID, "alice", nil, "all", nil)
		var ie *py.InternalError
		if !errors.As(err, &ie) || ie.Kind != "AssertionError" {
			t.Fatalf("应为 AssertionError，得到：%v", err)
		}
		if s.ran("insert_attempt") || len(s.allParamsOf("insert_job")) > 0 {
			t.Errorf("重开没有生效时不应再插尝试记录与作业行：%v", s.names())
		}
	})
}

// ─────────────────────────────────────────────────────────────
// 收尾：审计带尝试号，最新一次尝试的记录跟着结束
// ─────────────────────────────────────────────────────────────

func TestClosing(t *testing.T) {
	t.Run("收尾时把最新一次尝试的记录也结束", func(t *testing.T) {
		var seen raStubs
		s := raSession(t, nil, nil, nil, nil) // 只记语句与参数
		if err := raService(&seen).closeRun(context.Background(), s, raRunRow(func(r *runRow) { r.runAttempt = 3 }),
			"cancelled", nil); err != nil {
			t.Fatalf("_close_run：%v", err)
		}
		raWantNames(t, s, "finish_run", "close_attempt")
		raWantParams(t, "close_attempt 的实参", s.paramsOf("close_attempt"),
			py.NewOD("run_id", raRunID, "conclusion", "cancelled", "error", nil))
		// 结束时间用库里的 now()、开始时间抄 runs 行上的：SQL 里不带这两个参数
		sql := closeAttemptStmt.SQL
		for _, want := range []string{"completed_at = now()", "started_at = (SELECT started_at FROM runs",
			"attempt = (SELECT run_attempt FROM runs"} {
			if !strings.Contains(sql, want) {
				t.Errorf("close_attempt 的语句应含 %q：%s", want, sql)
			}
		}
		if len(seen.audit) == 0 {
			t.Fatalf("收尾应记审计")
		}
		brWant(t, "结束事件的载荷", seen.audit[len(seen.audit)-1].payload, py.NewOD("conclusion", "cancelled", "attempt", int64(3)))
	})

	t.Run("作业事件写明是第几次尝试里跑的", func(t *testing.T) {
		var seen raStubs
		svc := raService(&seen)
		s := raSession(t, nil, nil, nil, nil)
		if err := svc.finishJob(context.Background(), s, raRunRow(nil),
			raJob("build", func(o *raJobOpt) { o.attempt = 2; o.conclusion = "failure" }), nil, nil, nil); err != nil {
			t.Fatalf("_finish_job：%v", err)
		}
		if err := svc.finishJob(context.Background(), s, raRunRow(nil),
			raJob("build", func(o *raJobOpt) { o.conclusion = "skipped" }), nil, nil, nil); err != nil {
			t.Fatalf("_finish_job：%v", err)
		}
		if len(seen.audit) != 2 {
			t.Fatalf("应记 2 条审计，记了 %d 条", len(seen.audit))
		}
		first, second := seen.audit[0], seen.audit[1]
		brWant(t, "第 1 条的尝试号", raVal(t, first.payload, "attempt"), int64(2))
		brWant(t, "第 2 条的尝试号", raVal(t, second.payload, "attempt"), int64(1))
		if first.eventType != "run.job_completed" || second.eventType != "run.job_skipped" {
			t.Errorf("事件名得到 %q / %q", first.eventType, second.eventType)
		}
	})
}

// ─────────────────────────────────────────────────────────────
// 读历史尝试
// ─────────────────────────────────────────────────────────────

// raTwiceRun：重新运行过一次的 run：build 重跑成功，test 沿用第 1 次的结果。
func raTwiceRun(t *testing.T) *raTx {
	return raSession(t,
		raRunRow(func(r *runRow) { r.runAttempt = 2; r.conclusion = py.Strp("success") }),
		nil,
		[]*jobRow{
			raJob("build", func(o *raJobOpt) { o.conclusion = "failure" }),
			raJob("test", func(o *raJobOpt) { o.needs = []string{"build"}; o.conclusion = "skipped" }),
			raJob("build", func(o *raJobOpt) { o.jobID = raBuild2; o.attempt = 2 }),
		},
		[]*attemptRow{
			raAttempt(1, func(a *attemptRow) { a.conclusion = py.Strp("failure"); a.createdBy = "service:ingress" }),
			raAttempt(2, func(a *attemptRow) {
				a.status = "queued"
				a.conclusion = nil
				a.completedAt = nil
				a.createdBy = "alice"
			}),
		})
}

func TestReadingAttempts(t *testing.T) {
	ctx := context.Background()

	t.Run("最新一次尝试里留着没重跑的作业", func(t *testing.T) {
		s := raTwiceRun(t)
		out, err := (&Service{}).GetRun(ctx, s, raRunID, nil, nil)
		if err != nil {
			t.Fatalf("get_run：%v", err)
		}
		pairs := []any{}
		for _, j := range raItems(t, out, "jobs") {
			pairs = append(pairs, []any{raVal(t, j, "key"), raVal(t, j, "attempt")})
		}
		brWant(t, "（作业，尝试号）", pairs, []any{[]any{"build", int64(2)}, []any{"test", int64(1)}})
		brWant(t, "run_attempt", raVal(t, out, "run_attempt"), int64(2))
		brWant(t, "conclusion", raVal(t, out, "conclusion"), "success")
		if s.ran("attempt_row") || s.ran("jobs_upto") {
			t.Errorf("不给尝试号时读的是最新一次，不该查单次记录：%v", s.names())
		}
	})

	t.Run("较早的一次尝试是它当时的样子", func(t *testing.T) {
		s := raTwiceRun(t)
		one := int64(1)
		out, err := (&Service{}).GetRun(ctx, s, raRunID, nil, &one)
		if err != nil {
			t.Fatalf("get_run(attempt=1)：%v", err)
		}
		raWantParams(t, "attempt_row 的实参", s.paramsOf("attempt_row"), py.NewOD("run_id", raRunID, "attempt", int64(1)))
		raWantParams(t, "jobs_upto 的实参", s.paramsOf("jobs_upto"), py.NewOD("run_id", raRunID, "attempt", int64(1)))
		brWant(t, "run_attempt", raVal(t, out, "run_attempt"), int64(1))
		brWant(t, "conclusion", raVal(t, out, "conclusion"), "failure")
		pairs := []any{}
		for _, j := range raItems(t, out, "jobs") {
			pairs = append(pairs, []any{raVal(t, j, "key"), raVal(t, j, "conclusion")})
		}
		brWant(t, "（作业，结论）", pairs, []any{[]any{"build", "failure"}, []any{"test", "skipped"}})
		event, ok := raVal(t, out, "event").(*py.OD)
		if !ok {
			t.Fatalf("event 不是对象：%s", brJSON(t, raVal(t, out, "event")))
		}
		brWant(t, "事件的 actor", raVal(t, event, "actor"), "octocat")
	})

	t.Run("尝试列表是详情的一部分", func(t *testing.T) {
		s := raTwiceRun(t)
		out, err := (&Service{}).GetRun(ctx, s, raRunID, nil, nil)
		if err != nil {
			t.Fatalf("get_run：%v", err)
		}
		attempts := raItems(t, out, "attempts")
		if len(attempts) != 2 {
			t.Fatalf("应有 2 次尝试，得到 %d 次", len(attempts))
		}
		brWant(t, "第 1 次尝试", attempts[0], py.NewOD(
			"attempt", int64(1), "status", "completed", "conclusion", "failure", "error", nil,
			"started_at", "2026-12-07T12:00:00Z", "completed_at", "2026-12-07T12:00:00Z",
			"created_by", "service:ingress", "created_at", "2026-12-07T12:00:00Z"))
		brWant(t, "第 2 次尝试的发起人", raVal(t, attempts[1], "created_by"), "alice")
		// 最新一次尝试以 runs 行上此刻的值为准
		brWant(t, "第 2 次尝试的状态与结论", brPick(attempts[1], "status", "conclusion"), py.NewOD("status", "completed", "conclusion", "success"))
	})

	t.Run("最新一次尝试也可以明说", func(t *testing.T) {
		s := raTwiceRun(t)
		two := int64(2)
		out, err := (&Service{}).GetRun(ctx, s, raRunID, nil, &two)
		if err != nil {
			t.Fatalf("get_run(attempt=2)：%v", err)
		}
		raWantParams(t, "attempt_row 的实参", s.paramsOf("attempt_row"), py.NewOD("run_id", raRunID, "attempt", int64(2)))
		brWant(t, "run_attempt", raVal(t, out, "run_attempt"), int64(2))
	})

	for _, number := range []int64{0, 3} {
		t.Run(fmt.Sprintf("没有第 %d 次尝试", number), func(t *testing.T) {
			s := raTwiceRun(t)
			n := number
			_, err := (&Service{}).GetRun(ctx, s, raRunID, nil, &n)
			if de := raError(t, err, 404); de.Message != fmt.Sprintf("attempt not found: %d", number) {
				t.Errorf("文案得到 %q", de.Message)
			}
			// 尝试号不对就不再去读别的
			raWantNames(t, s, "peek")
		})
	}

	t.Run("作业列表也接受 attempt", func(t *testing.T) {
		s := raTwiceRun(t)
		one := int64(1)
		jobs, err := (&Service{}).ListJobs(ctx, s, raRunID, nil, &one)
		if err != nil {
			t.Fatalf("list_jobs(attempt=1)：%v", err)
		}
		conclusions := []any{}
		for _, item := range jobs {
			j := item.(*py.OD)
			conclusions = append(conclusions, raVal(t, j, "conclusion"))
			brWant(t, "作业 "+py.Str(raVal(t, j, "key"))+" 的尝试号", raVal(t, j, "attempt"), int64(1))
		}
		brWant(t, "结论", conclusions, []any{"failure", "skipped"})
	})

	t.Run("可见范围对较早的尝试同样生效", func(t *testing.T) {
		s := raTwiceRun(t)
		s.repo = raRepo(py.Strp("bob"), "active")
		one := int64(1)
		if _, err := (&Service{}).GetRun(ctx, s, raRunID, py.Strp("alice"), &one); !brNotFound(err) {
			t.Errorf("别人仓库上的 run 应为 404，得到：%v", err)
		}
	})

	t.Run("没有尝试记录的 run 也读得出来", func(t *testing.T) {
		// 迁移之前的旧 run：记录靠迁移回填；万一缺了也不影响读详情
		s := raSession(t, raRunRow(nil), nil, []*jobRow{raJob("build", nil)}, []*attemptRow{})
		out, err := (&Service{}).GetRun(ctx, s, raRunID, nil, nil)
		if err != nil {
			t.Fatalf("get_run：%v", err)
		}
		brWant(t, "attempts", raVal(t, out, "attempts"), []any{})
		brWant(t, "run_attempt", raVal(t, out, "run_attempt"), int64(1))
	})
}
