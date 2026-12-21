package runs

// 排队原因（queue_reasons.go）的单元测试：合成回包的那一段不连库；读库的那一段用假事务
// （build_records_test.go 的 brTx，另给在线工位那一条语句回预设的行）。连库的用例见 handlers_ci_portal_pgtest_test.go。

import (
	"context"
	"strings"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"

	"github.com/OpenHarmonyPCDeveloper/ohpcd-kernel/control"
	"github.com/OpenHarmonyPCDeveloper/ohpcd-kernel/control/domain"
	"github.com/OpenHarmonyPCDeveloper/ohpcd-kernel/py"
)

const (
	qrGroupA = "0a000000-0000-4000-8000-00000000000a"
	qrGroupB = "0b000000-0000-4000-8000-00000000000b"
	qrJobID  = "0c000000-0000-4000-8000-00000000000c"
)

var qrNow = brNow.Add(2 * time.Minute)

// qrTask：一个还在排队的作业任务（缺省：要 linux 能力、强隔离、不指定工位组，建好两分钟了）。
func qrTask(t *testing.T, over func(q *queuedTask)) queuedTask {
	t.Helper()
	q := queuedTask{
		jobID:        brUUID(t, qrJobID),
		key:          "build",
		name:         "build",
		position:     1,
		capabilities: []string{"linux"},
		isolation:    "strong",
		createdAt:    brNow,
	}
	if over != nil {
		over(&q)
	}
	return q
}

// qrWorker：一台在线的工位（缺省：鸿蒙工位，强隔离，有空位，所在的组对全部仓库开放）。
func qrWorker(over func(w *domain.WorkerFacts)) domain.WorkerFacts {
	w := domain.WorkerFacts{
		Capabilities:   []string{"harmonyos", "shell"},
		Isolation:      "strong",
		Available:      true,
		MaxRunning:     2,
		WorkerGroupID:  qrGroupA,
		GroupOpen:      true,
		RepoAuthorized: true,
	}
	if over != nil {
		over(&w)
	}
	return w
}

// qrJSON：一段 JSON 文本（假行的文本列用）。
func qrJSON(t *testing.T, v any) string {
	t.Helper()
	text, err := py.Dumps(v)
	if err != nil {
		t.Fatalf("%s 编不成 JSON：%v", py.Repr(v), err)
	}
	return text
}

// qrFirst：回包里的第一个作业。
func qrFirst(t *testing.T, out []any) *py.OD {
	t.Helper()
	if len(out) != 1 {
		t.Fatalf("回包里应有 1 个作业，得到 %s", qrJSON(t, out))
	}
	return out[0].(*py.OD)
}

// qrOnly：回包里的 jobs（空数组或只有一个作业）。
func qrOnly(t *testing.T, out *py.OD) *py.OD {
	t.Helper()
	jobs := brODs(brVal(out, "jobs"))
	if len(jobs) != 1 {
		t.Fatalf("回包里应有 1 个作业，得到 %s", qrJSON(t, brVal(out, "jobs")))
	}
	return jobs[0]
}

func TestQueueReasonDicts(t *testing.T) {
	harmony := []domain.WorkerFacts{qrWorker(nil), qrWorker(nil)}

	// 要的能力没有工位具备：卡在能力；隔离级别与工位组都满足。任务的要求原样带出来。
	out := qrFirst(t, queueReasonDicts(qrNow, []queuedTask{qrTask(t, nil)}, harmony))
	brWant(t, "键序", out.Keys, []any{"job_id", "key", "name", "position", "requirements", "state", "queued_seconds",
		"online", "matched", "idle", "blockers"})
	brWant(t, "能力不够", brPick(out, "job_id", "requirements", "state", "queued_seconds", "online", "matched", "idle", "blockers"),
		py.NewOD("job_id", qrJobID,
			"requirements", py.NewOD("capabilities", []any{"linux"}, "isolation", "strong", "worker_group", nil),
			"state", "waiting", "queued_seconds", int64(120),
			"online", int64(2), "matched", int64(0), "idle", int64(0), "blockers", []any{"capability"}))

	// 隔离级别不够：工位是工作区隔离，任务要强隔离
	lower := []domain.WorkerFacts{qrWorker(func(w *domain.WorkerFacts) { w.Isolation = "workspace" })}
	out = qrFirst(t, queueReasonDicts(qrNow, []queuedTask{qrTask(t, func(q *queuedTask) { q.capabilities = []string{"harmonyos"} })}, lower))
	brWant(t, "隔离级别不够", brPick(out, "matched", "idle", "blockers"),
		py.NewOD("matched", int64(0), "idle", int64(0), "blockers", []any{"isolation"}))

	// 指定了工位组，在线的工位都不在那个组里：卡在工位组
	out = qrFirst(t, queueReasonDicts(qrNow, []queuedTask{qrTask(t, func(q *queuedTask) {
		q.capabilities = []string{"harmonyos"}
		q.workerGroup = brUUID(t, qrGroupB)
	})}, harmony))
	brWant(t, "工位组里没有在线工位", brPick(out, "requirements", "blockers"),
		py.NewOD("requirements", py.NewOD("capabilities", []any{"harmonyos"}, "isolation", "strong", "worker_group", qrGroupB),
			"blockers", []any{"worker_group"}))

	// 可用的工位组里一台在线的都没有
	out = qrFirst(t, queueReasonDicts(qrNow, []queuedTask{qrTask(t, nil)}, nil))
	brWant(t, "没有在线工位", brPick(out, "online", "matched", "idle", "blockers"),
		py.NewOD("online", int64(0), "matched", int64(0), "idle", int64(0), "blockers", []any{"worker_group"}))

	// 有工位三项都满足，只是都满了：不是「没有工位能接」
	busy := []domain.WorkerFacts{qrWorker(func(w *domain.WorkerFacts) { w.Running = 2 })}
	out = qrFirst(t, queueReasonDicts(qrNow, []queuedTask{qrTask(t, func(q *queuedTask) { q.capabilities = []string{"harmonyos"} })}, busy))
	brWant(t, "工位都满了", brPick(out, "matched", "idle", "blockers"),
		py.NewOD("matched", int64(1), "idle", int64(0), "blockers", []any{"busy"}))

	// 放权第二批：降级任务（属于仓库、隔离要求不是 strong）三项要求都有工位满足，但没有一台是降级任务可以派给的
	// （负责人自己登记的，或平台的公共机器）：卡在登记人（registrant），门户据此给出登记工位的提示
	low := qrWorker(func(w *domain.WorkerFacts) { w.Isolation = "degraded" })
	owned := low
	owned.RegisteredBy, owned.OwnerRegistered = "zhang-san", true
	for _, c := range []struct {
		name    string
		workers []domain.WorkerFacts
		want    *py.OD
	}{
		{"没有一台接得了降级任务", []domain.WorkerFacts{low}, py.NewOD("matched", int64(1), "idle", int64(0), "blockers", []any{"registrant"})},
		{"负责人自己登记的工位有空位", []domain.WorkerFacts{low, owned}, py.NewOD("matched", int64(2), "idle", int64(1), "blockers", []any{})},
	} {
		out = qrFirst(t, queueReasonDicts(qrNow, []queuedTask{qrTask(t, func(q *queuedTask) {
			q.capabilities = []string{"harmonyos"}
			q.isolation = "degraded"
		})}, c.workers))
		brWant(t, c.name, brPick(out, "matched", "idle", "blockers"), c.want)
	}

	// 处境：退避期里 / 过了截止时间 / 在等工位
	soon, past := qrNow.Add(time.Minute), qrNow.Add(-time.Minute)
	all := queueReasonDicts(qrNow, []queuedTask{
		qrTask(t, func(q *queuedTask) { q.nextRetryAt = &soon }),
		qrTask(t, func(q *queuedTask) { q.deadlineAt = &past }),
		qrTask(t, nil),
	}, harmony)
	states := []any{}
	for _, item := range all {
		states = append(states, brVal(item.(*py.OD), "state"))
	}
	brWant(t, "处境", states, []any{"backoff", "expired", "waiting"})

	// 没有排队中的作业：空数组
	if got := queueReasonDicts(qrNow, nil, harmony); qrJSON(t, got) != "[]" {
		t.Errorf("没有排队中的作业时应是 []，得到 %s", qrJSON(t, got))
	}
}

// qrWorkerRows：在线工位那一条语句的假结果集（列序同 repos.repoOnlineWorkerFactsStmt）。
type qrWorkerRows struct {
	pgx.Rows
	rows []domain.WorkerFacts
	i    int
}

func (r *qrWorkerRows) Next() bool {
	if r.i+1 >= len(r.rows) {
		return false
	}
	r.i++
	return true
}

func (r *qrWorkerRows) Scan(dest ...any) error {
	w := r.rows[r.i]
	visibility := "private"
	if w.GroupOpen {
		visibility = "all"
	}
	group, err := control.ParseUUID(w.WorkerGroupID)
	if err != nil {
		return err
	}
	caps, err := py.Dumps(w.Capabilities)
	if err != nil {
		return err
	}
	*dest[0].(*control.UUID) = group
	*dest[1].(*string) = visibility
	*dest[2].(*string) = caps
	*dest[3].(*string) = "[]"
	*dest[4].(*string) = w.Isolation
	*dest[5].(*bool) = w.Available
	*dest[6].(*int) = w.Running
	*dest[7].(*int) = w.MaxRunning
	*dest[8].(*bool) = w.RepoAuthorized
	if w.RegisteredBy == "" {
		*dest[9].(**string) = nil
	} else {
		registrant := w.RegisteredBy
		*dest[9].(**string) = &registrant
	}
	*dest[10].(*bool) = w.Cleaning
	return nil
}

func (r *qrWorkerRows) Close()     {}
func (r *qrWorkerRows) Err() error { return nil }

// qrTx：brTx 之外，再给在线工位那一条语句回预设的行。
type qrTx struct {
	*brTx
	workers       []domain.WorkerFacts
	workerQueries int
	ownersQueries int
}

func (tx *qrTx) Query(ctx context.Context, sql string, args ...any) (pgx.Rows, error) {
	if strings.Contains(sql, "FROM workers w") {
		tx.workerQueries++
		return &qrWorkerRows{rows: tx.workers, i: -1}, nil
	}
	return tx.brTx.Query(ctx, sql, args...)
}

// qrOwnersRow：仓库负责人那一条语句的假行（列序同 repos.repoOwnersStmt）：申请人、成员表里角色为 owner 的成员。
type qrOwnersRow struct {
	applicant *string
	owners    []string
}

func (r qrOwnersRow) Scan(dest ...any) error {
	*dest[0].(**string) = r.applicant
	*dest[1].(*[]string) = r.owners
	return nil
}

// QueryRow：仓库负责人的那一条语句（读完在线工位之后发）在这里答；其余照 brTx。
func (tx *qrTx) QueryRow(ctx context.Context, sql string, args ...any) pgx.Row {
	if strings.Contains(sql, "m.role = 'owner'") {
		tx.record(sql, args)
		tx.ownersQueries++
		return qrOwnersRow{}
	}
	return tx.brTx.QueryRow(ctx, sql, args...)
}

// qrQueuedRow：排队作业那一条语句的一行（列序同 queuedJobsStmt）。
func qrQueuedRow() brRow {
	return brRow{vals: []any{
		qrJobID, "build", "build", int64(1),
		`["linux"]`, "strong", nil, "ci.actions", brNow, nil, nil,
	}}
}

// 读库的那一段：按可见范围取 run、读排队中的作业、读在线工位，合成回包；没有排队的作业时不去读工位。
func TestQueueReasonsReadsQueuedJobsAndOnlineWorkers(t *testing.T) {
	ctx := context.Background()
	svc := &Service{Now: func() time.Time { return qrNow }}

	tx := &qrTx{brTx: brScripted(brRunRowOf(eventPush), &brRow{vals: brRepoVals(nil)}, nil, qrQueuedRow()),
		workers: []domain.WorkerFacts{qrWorker(nil)}}
	out, err := svc.QueueReasons(ctx, tx, brRunID, nil)
	if err != nil {
		t.Fatalf("queue_reasons：%v", err)
	}
	brWant(t, "run_id", brVal(out, "run_id"), brRunID)
	brWant(t, "作业的匹配结果", brPick(qrOnly(t, out), "job_id", "online", "matched", "idle", "blockers"),
		py.NewOD("job_id", qrJobID, "online", int64(1), "matched", int64(0), "idle", int64(0), "blockers", []any{"capability"}))

	// 两条语句都读过了：排队中的作业（按 run 编号）、在线工位（一次）
	sawQueued := false
	for _, call := range tx.calls {
		sawQueued = sawQueued || strings.Contains(call.sql, "FROM run_jobs j")
	}
	if !sawQueued || tx.workerQueries != 1 {
		t.Errorf("应读过排队中的作业与在线工位：作业 %v，工位 %d 次", sawQueued, tx.workerQueries)
	}

	// 没有排队中的作业：jobs 是空数组，不去读工位
	empty := &qrTx{brTx: brScripted(brRunRowOf(eventPush), &brRow{vals: brRepoVals(nil)}, nil), workers: []domain.WorkerFacts{qrWorker(nil)}}
	out, err = svc.QueueReasons(ctx, empty, brRunID, nil)
	if err != nil {
		t.Fatalf("queue_reasons（没有排队的作业）：%v", err)
	}
	if qrJSON(t, brVal(out, "jobs")) != "[]" || empty.workerQueries != 0 {
		t.Errorf("没有排队的作业时应是 []、不读工位：得到 %s，读了 %d 次工位", qrJSON(t, brVal(out, "jobs")), empty.workerQueries)
	}

	// run 不存在、编号写不对：与详情相同的 404 / 422
	if _, err = svc.QueueReasons(ctx, brScripted(nil, nil, nil), brRunID, nil); !brNotFound(err) {
		t.Errorf("run 不存在应是 404，得到 %v", err)
	}
	if _, err = svc.QueueReasons(ctx, brScripted(brRunRowOf(eventPush), nil, nil), "not-a-uuid", nil); !brIsValidation(err) {
		t.Errorf("编号写不对应是 422，得到 %v", err)
	}
}
