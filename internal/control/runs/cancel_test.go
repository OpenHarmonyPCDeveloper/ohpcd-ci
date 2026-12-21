package runs

// 「取消 = 请求取消」在 run 编排这一层的单测。不连库。

import (
	"context"
	"fmt"
	"math/big"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/jackc/pgx/v5/pgtype"

	"github.com/OpenHarmonyPCDeveloper/ohpcd-ci/internal/control/cifeature"
	"github.com/OpenHarmonyPCDeveloper/ohpcd-ci/internal/control/environments"
	"github.com/OpenHarmonyPCDeveloper/ohpcd-kernel/control"
	"github.com/OpenHarmonyPCDeveloper/ohpcd-kernel/control/audit"
	"github.com/OpenHarmonyPCDeveloper/ohpcd-kernel/control/lease"
	"github.com/OpenHarmonyPCDeveloper/ohpcd-kernel/control/scheduler"
	"github.com/OpenHarmonyPCDeveloper/ohpcd-kernel/py"
)

const (
	cancelRunID  = "11111111-2222-4333-8444-555555555555"
	cancelTaskID = "3f2a9c4e-5b1d-4e6f-8a7b-9c0d1e2f3a4b"
)

var cancelNow = time.Date(2026, 12, 7, 12, 0, 0, 0, time.UTC)

// cancelSpecJSON：Job.to_dict() 的 JSON 形状（run_jobs.spec 列读回来的样子）。
func cancelSpecJSON(t *testing.T, job *Job) *py.OD {
	t.Helper()
	text, err := DumpsJSON(job.ToDict())
	if err != nil {
		t.Fatalf("Job.to_dict()：%v", err)
	}
	decoded, err := py.DecodeJSONOrdered([]byte(text))
	if err != nil {
		t.Fatalf("解 Job.to_dict()：%v", err)
	}
	od, ok := decoded.(*py.OD)
	if !ok {
		t.Fatalf("Job.to_dict() 解出来是 %T，期望对象", decoded)
	}
	return od
}

func cancelJobRow(t *testing.T, job *Job, status string, position int64) *jobRow {
	t.Helper()
	return &jobRow{
		jobID: control.UUID{}, runID: control.UUID{}, key: job.Key, name: job.Name,
		spec: cancelSpecJSON(t, job), needs: nil, status: status, position: position,
	}
}

// ─────────────────────────────────────────────────────────────
// _run_dict 多出来的 cancel_requested_at
// ─────────────────────────────────────────────────────────────

// 没被请求取消的 run：cancel_requested_at 是 null；被请求取消、还有作业没收尾时给出时间，状态不因此改变。
func TestCancelRequestFieldsARunExposesWhenCancelling(t *testing.T) {
	plain := &runRow{runID: control.UUID{}, status: "queued", event: py.NewOD("name", "push")}
	// cancel_requested_at 是 *string（nil 即 null）
	got, _ := runDict(plain, nil, nil).Get("cancel_requested_at")
	if text, ok := got.(*string); !ok || text != nil {
		t.Fatalf("没被请求取消的 run 带出了 %v，期望 null", got)
	}
	cancelling := plain
	cancelling.cancelRequestedAt = &cancelNow
	out := runDict(cancelling, nil, nil)
	if got, _ := out.Get("cancel_requested_at"); py.Str(deref(got.(*string))) != *scheduler.ISO(&cancelNow) {
		t.Errorf("cancel_requested_at 是 %v，期望 %v", got, scheduler.ISO(&cancelNow))
	}
	if status, _ := out.Get("status"); status != "queued" {
		t.Errorf("状态是 %v，期望 queued（没有作业在跑时状态不因此改变）", status)
	}
	keys := out.Keys
	// error 与 cancel_requested_at 之间是 concurrency_group
	if i := slices.Index(keys, "cancel_requested_at"); i != slices.Index(keys, "error")+2 ||
		slices.Index(keys, "concurrency_group") != slices.Index(keys, "error")+1 {
		t.Errorf("error → concurrency_group → cancel_requested_at 应挨着，键序是 %v", keys)
	}
}

// 有并发组、还没有作业派出去、没有被请求取消：对外是 waiting（库里仍是 queued）。
func TestCancelRequestFieldsARunWaitingForItsConcurrencyGroupReadsAsWaiting(t *testing.T) {
	group := "deploy"
	row := &runRow{
		runID: control.UUID{}, status: "queued", event: py.NewOD("name", "push"),
		concurrencyGroup: &group, concurrencyQueue: "single",
	}
	out := runDict(row, nil, nil)
	if status, _ := out.Get("status"); status != "waiting" {
		t.Errorf("状态是 %v，期望 waiting", status)
	}
	if got, _ := out.Get("concurrency_group"); got != "deploy" {
		t.Errorf("concurrency_group 是 %v，期望 deploy", got)
	}
	// 一旦开始、被请求取消、或者没有并发组，就不是 waiting
	started := *row
	started.startedAt = &cancelNow
	if status, _ := runDict(&started, nil, nil).Get("status"); status != "queued" {
		t.Errorf("已经开始的 run 状态是 %v，期望 queued", status)
	}
	cancelling := *row
	cancelling.cancelRequestedAt = &cancelNow
	if status, _ := runDict(&cancelling, nil, nil).Get("status"); status != "queued" {
		t.Errorf("被请求取消的 run 状态是 %v，期望 queued", status)
	}
	ungrouped := *row
	ungrouped.concurrencyGroup = nil
	if status, _ := runDict(&ungrouped, nil, nil).Get("status"); status != "queued" {
		t.Errorf("没有并发组的 run 状态是 %v，期望 queued", status)
	}
}

// ─────────────────────────────────────────────────────────────
// _job_outcome：任务被请求取消之后才终结的作业按取消结案
// ─────────────────────────────────────────────────────────────

func cancelNoConditionJob(t *testing.T) *Job {
	t.Helper()
	job, err := JobFromDict(newDict(
		"key", "build", "name", "build", "needs", &List{}, "capabilities", strs("linux"),
		"env", NewDict(), "defaults", NewDict(), "timeout_sec", big.NewInt(60), "continue_on_error", false,
		"steps", list(newDict("run", "x")), "condition", nil, "outputs", NewDict(),
		"matrix", NewDict(), "strategy", NewDict(),
	))
	if err != nil {
		t.Fatalf("Job.from_dict：%v", err)
	}
	return job
}

func cancelOutcome(t *testing.T, j *jobRow) (string, any, *py.OD, *string) {
	t.Helper()
	conclusion, result, outputs, errText, err := (&Service{}).jobOutcome(j, nil)
	if err != nil {
		t.Fatalf("_job_outcome：%v", err)
	}
	return conclusion, result, outputs, errText
}

func TestJobOutcomeATaskThatEndedAfterACancelRequestMakesTheJobCancelled(t *testing.T) {
	job := cancelJobRow(t, cancelNoConditionJob(t), "queued", 0)
	job.taskStatus, job.taskError = py.Strp("dead_letter"), py.Strp("控制面不可达")
	job.taskCancelRequestedAt = &cancelNow
	conclusion, result, outputs, errText := cancelOutcome(t, job)
	if conclusion != "cancelled" || result != nil || len(outputs.Keys) != 0 || errText == nil || *errText != "控制面不可达" {
		t.Errorf("结论是 (%s, %v, %v, %v)，期望 (cancelled, None, {}, 控制面不可达)", conclusion, result, outputs, errText)
	}
}

func TestJobOutcomeTheCancelReasonIsWrittenWhenTheTaskHasNoError(t *testing.T) {
	job := cancelJobRow(t, cancelNoConditionJob(t), "queued", 0)
	job.taskStatus = py.Strp("dead_letter")
	job.taskCancelRequestedAt = &cancelNow
	conclusion, _, _, errText := cancelOutcome(t, job)
	if conclusion != "cancelled" || errText == nil || *errText != CancelReason {
		t.Errorf("结论是 (%s, %v)，期望 (cancelled, %s)", conclusion, errText, CancelReason)
	}
}

func TestJobOutcomeATaskThatFinishedSuccessfullyKeepsItsConclusion(t *testing.T) {
	job := cancelJobRow(t, cancelNoConditionJob(t), "queued", 0)
	job.taskStatus = py.Strp("completed")
	job.taskResult = py.NewOD("success", true, "result", py.NewOD("conclusion", "success"))
	job.taskCancelRequestedAt = &cancelNow // 取消来得太晚：作业已经跑完
	if conclusion, _, _, _ := cancelOutcome(t, job); conclusion != "success" {
		t.Errorf("结论是 %s，期望 success", conclusion)
	}
}

func TestJobOutcomeAnOrdinaryFailureIsStillAFailure(t *testing.T) {
	job := cancelJobRow(t, cancelNoConditionJob(t), "queued", 0)
	job.taskStatus, job.taskError = py.Strp("dead_letter"), py.Strp("exit code 1")
	if conclusion, _, _, _ := cancelOutcome(t, job); conclusion != "failure" {
		t.Errorf("结论是 %s，期望 failure", conclusion)
	}
}

func TestJobOutcomeTheTimeoutRuleStillComesFirstForUnrequestedTasks(t *testing.T) {
	job := cancelJobRow(t, cancelNoConditionJob(t), "queued", 0)
	job.taskStatus, job.taskError = py.Strp("dead_letter"), py.Strp("x (deadline_exceeded)")
	if conclusion, _, _, _ := cancelOutcome(t, job); conclusion != "timed_out" {
		t.Errorf("结论是 %s，期望 timed_out", conclusion)
	}
}

// ─────────────────────────────────────────────────────────────
// job_runs(cancelling=…)
// ─────────────────────────────────────────────────────────────

const cancelWorkflow = `
on: push
jobs:
  build:
    runs-on: linux
    steps: [{run: x}]
  test:
    needs: build
    runs-on: linux
    steps: [{run: x}]
  cleanup:
    needs: build
    if: ${{ always() }}
    runs-on: linux
    steps: [{run: x}]
  notify:
    needs: build
    if: ${{ cancelled() }}
    runs-on: linux
    steps: [{run: x}]
  only-when-not-cancelled:
    needs: build
    if: ${{ !cancelled() }}
    runs-on: linux
    steps: [{run: x}]
`

func cancelCompiled(t *testing.T) map[string]*Job {
	t.Helper()
	jobs := map[string]*Job{}
	for _, job := range compileText(t, cancelWorkflow).Jobs {
		jobs[job.Key] = job
	}
	return jobs
}

func cancelCancelledNeeds() *Dict {
	return newDict("build", newDict("result", "cancelled", "outputs", NewDict()))
}

func cancelRuns(t *testing.T, job *Job, needs *Dict, cancelling bool) bool {
	t.Helper()
	got, err := JobRuns(job, unitGithub(), needs, nil, cancelling, nil)
	if err != nil {
		t.Fatalf("job_runs（%s）：%v", job.Key, err)
	}
	return got
}

// 取消之后，没写收尾条件的作业一律不放行；平时（没有取消）的规矩不变。
func TestJobRunsWhileCancellingNothingNewRunsWithoutAnExplicitCleanupCondition(t *testing.T) {
	jobs := cancelCompiled(t)
	for _, key := range []string{"test", "only-when-not-cancelled"} {
		if cancelRuns(t, jobs[key], cancelCancelledNeeds(), true) {
			t.Errorf("%s 在 run 被取消之后被放行了", key)
		}
	}
	// 平时（没有取消）的规矩不变：依赖被取消，下游不放行；!cancelled() 不受影响
	if cancelRuns(t, jobs["test"], cancelCancelledNeeds(), false) {
		t.Error("依赖被取消，test 却被放行了")
	}
}

func TestJobRunsWhileCancellingCleanupJobsStillRun(t *testing.T) {
	jobs := cancelCompiled(t)
	for _, key := range []string{"cleanup", "notify"} {
		if !cancelRuns(t, jobs[key], cancelCancelledNeeds(), true) {
			t.Errorf("收尾作业 %s 在 run 被取消之后没有放行", key)
		}
	}
}

// run 还在等放行时被取消：不能反倒把根作业派出去，哪怕它写了 always()。
func TestJobRunsWhileCancellingARootJobNeverStartsAfterCancelling(t *testing.T) {
	jobs := cancelCompiled(t)
	cleanup := jobs["cleanup"].ToDict()
	if err := cleanup.Set("needs", &List{}); err != nil {
		t.Fatal(err)
	}
	if err := cleanup.Set("key", "root"); err != nil {
		t.Fatal(err)
	}
	root, err := JobFromDict(cleanup)
	if err != nil {
		t.Fatalf("Job.from_dict：%v", err)
	}
	for _, job := range []*Job{root, jobs["build"]} {
		if cancelRuns(t, job, NewDict(), true) {
			t.Errorf("根作业 %s 在 run 被取消之后被放行了", job.Key)
		}
	}
}

// ─────────────────────────────────────────────────────────────
// _advance：被请求取消的 run 只派发收尾作业
// ─────────────────────────────────────────────────────────────

// cancelExecTx：advance 里的写库语句（_finish_job）只记下原文。
type cancelExecTx struct {
	pgx.Tx
	sqls []string
}

func (tx *cancelExecTx) Exec(_ context.Context, sql string, _ ...any) (pgconn.CommandTag, error) {
	tx.sqls = append(tx.sqls, sql)
	return pgconn.NewCommandTag("UPDATE 1"), nil
}

type cancelScheduled struct {
	job    *jobRow
	spec   *Job
	needed *Dict
}

func cancelWaitingJobs(t *testing.T) []*jobRow {
	t.Helper()
	jobs := cancelCompiled(t)
	build := cancelJobRow(t, jobs["build"], "completed", 0)
	build.conclusion = py.Strp("cancelled")
	out := []*jobRow{build}
	for i, key := range []string{"test", "cleanup", "notify", "only-when-not-cancelled"} {
		out = append(out, cancelJobRow(t, jobs[key], "waiting", int64(i+1)))
	}
	return out
}

func cancelAdvance(t *testing.T, cancelling bool) ([]*cancelScheduled, map[string]*jobRow, []audit.Entry) {
	t.Helper()
	var scheduled []*cancelScheduled
	var events []audit.Entry
	run := &runRow{
		runID: control.UUID{}, eventName: "push",
		event:        py.NewOD("name", "push", "ref", "refs/heads/main", "head_sha", strings.Repeat("a", 40)),
		repoFullName: py.Strp("octo/demo"),
		workflowName: py.Strp("ci"),
		workflowPath: ".github/workflows/ci.yml",
		headSHA:      strings.Repeat("a", 40),
		runNumber:    1,
		runAttempt:   1,
	}
	if cancelling {
		run.cancelRequestedAt = &cancelNow
	}
	svc := &Service{
		// 仓库变量：_advance 放行作业前读一次；这里不连库，这个仓库没有变量
		hookRepoVariables: func(context.Context, pgx.Tx, string) (map[string]string, error) {
			return map[string]string{}, nil
		},
		hookSchedule: func(_ context.Context, _ pgx.Tx, _ *runRow, j *jobRow, spec *Job, needed *Dict,
			_ *Dict, _ *Dict, _ *Dict, _ *environments.Row, _ *string, _ map[string]string) error {
			scheduled = append(scheduled, &cancelScheduled{job: j, spec: spec, needed: needed})
			return nil
		},
		hookRecordRun: func(_ context.Context, _ pgx.Tx, _ string, e audit.Entry) (*audit.Event, error) {
			events = append(events, e)
			return nil, nil
		},
	}
	jobs := cancelWaitingJobs(t)
	if _, err := svc.advance(context.Background(), &cancelExecTx{}, run, jobs); err != nil {
		t.Fatalf("_advance：%v", err)
	}
	byKey := map[string]*jobRow{}
	for _, j := range jobs {
		byKey[j.key] = j
	}
	return scheduled, byKey, events
}

func TestAdvanceWhileCancellingOnlyCleanupJobsAreDispatched(t *testing.T) {
	scheduled, byKey, events := cancelAdvance(t, true)
	var keys []string
	for _, s := range scheduled {
		keys = append(keys, s.job.key)
	}
	slices.Sort(keys)
	if !slices.Equal(keys, []string{"cleanup", "notify"}) {
		t.Fatalf("派发了 %v，期望 cleanup 与 notify", keys)
	}
	for _, key := range []string{"test", "only-when-not-cancelled"} {
		job := byKey[key]
		if job.status != "completed" || job.conclusion == nil || *job.conclusion != "cancelled" {
			t.Errorf("%s 是 (%s, %v)，期望 completed / cancelled（不是 skipped：是被取消的）", key, job.status, job.conclusion)
		}
		if job.errText == nil || *job.errText != CancelReason {
			t.Errorf("%s 的 error 是 %v，期望 %s", key, job.errText, CancelReason)
		}
	}
	// 被 cancelled() 放行的作业看到上游是 cancelled
	for _, s := range scheduled {
		if s.job.key != "notify" {
			continue
		}
		if !slices.Equal(s.spec.Needs, []string{"build"}) {
			t.Errorf("notify 声明的依赖是 %v，期望只有 build", s.spec.Needs)
		}
		upstream, _ := s.needed.Get("build").(*Dict)
		upstreamResult, itemErr := dictItem(upstream, "result")
		if itemErr != nil {
			t.Fatalf("needs.build.result：%v", itemErr)
		}
		result, _ := upstreamResult.(string)
		if upstream == nil || result != "cancelled" {
			t.Errorf("notify 看到的 build 是 %s，期望 result=cancelled", canonJSON(s.needed.Get("build")))
		}
	}
	// 不放行的作业各记一条 run.job_completed（结论 cancelled，带原因）
	var finished []audit.Entry
	for _, e := range events {
		if e.Type == cifeature.RunJobCompleted {
			finished = append(finished, e)
		}
	}
	if len(finished) != 2 {
		t.Errorf("记了 %d 条 %s，期望 2 条（test、only-when-not-cancelled）", len(finished), cifeature.RunJobCompleted)
	}
}

func TestAdvanceWhileCancellingWithoutACancelRequestTheRulesAreUnchanged(t *testing.T) {
	scheduled, byKey, events := cancelAdvance(t, false)
	var keys []string
	for _, s := range scheduled {
		keys = append(keys, s.job.key)
	}
	slices.Sort(keys)
	if !slices.Equal(keys, []string{"cleanup", "notify"}) {
		t.Fatalf("派发了 %v，期望 cleanup 与 notify", keys)
	}
	test := byKey["test"]
	if test.conclusion == nil || *test.conclusion != "skipped" {
		t.Errorf("test 的结论是 %v，期望 skipped", test.conclusion)
	}
	if test.errText != nil {
		t.Errorf("test 的 error 是 %q，期望 null", *test.errText)
	}
	for _, e := range events {
		if e.Type == cifeature.RunJobCompleted {
			t.Errorf("没有取消请求却记了 %s", e.Type)
		}
	}
}

// ─────────────────────────────────────────────────────────────
// cancel_task_if_open
// ─────────────────────────────────────────────────────────────

// cancelScanRow / cancelTx：假行按扫描目标的类型赋值；语句只记原文。
type cancelScanRow struct{ vals []any }

func (r cancelScanRow) Scan(dest ...any) error {
	if len(dest) != len(r.vals) {
		return fmt.Errorf("假行有 %d 列，语句要扫 %d 列", len(r.vals), len(dest))
	}
	for i, d := range dest {
		v := r.vals[i]
		switch t := d.(type) {
		case *string:
			*t, _ = v.(string)
		case **string:
			if s, ok := v.(string); ok {
				*t = &s
			} else {
				*t = nil
			}
		case *int:
			n, _ := v.(int64)
			*t = int(n)
		case *int64:
			n, _ := v.(int64)
			*t = n
		case *control.UUID:
			if text, ok := v.(string); ok {
				id, err := control.ParseUUID(text)
				if err != nil {
					return err
				}
				*t = id
			} else {
				*t = control.UUID{}
			}
		case *pgtype.Timestamptz:
			if at, ok := v.(pgtype.Timestamptz); ok {
				*t = at
			} else {
				*t = pgtype.Timestamptz{}
			}
		case *any:
			*t = v
		default:
			return fmt.Errorf("假行的第 %d 列扫不进 %T", i, d)
		}
	}
	return nil
}

type cancelTx struct {
	pgx.Tx
	rows []cancelScanRow // 依次回给每一条 QueryRow；用完之后一直回最后一条
	sqls []string
}

func (tx *cancelTx) QueryRow(_ context.Context, sql string, _ ...any) pgx.Row {
	tx.sqls = append(tx.sqls, sql)
	if len(tx.rows) > 1 {
		row := tx.rows[0]
		tx.rows = tx.rows[1:]
		return row
	}
	return tx.rows[0]
}

func (tx *cancelTx) Exec(_ context.Context, sql string, _ ...any) (pgconn.CommandTag, error) {
	tx.sqls = append(tx.sqls, sql)
	return pgconn.NewCommandTag("UPDATE 1"), nil
}

// cancelTaskTx：读任务状态那一条回 running；之后是 lease._TASK_STATE 的 8 列（任务在工位手上、没被请求取消）。
func cancelTaskTx(cancelled bool) *cancelTx {
	row := cancelScanRow{vals: []any{"running", int64(0), int64(0), int64(1), pgtype.Timestamptz{},
		"0b1c2d3e-4f50-4a6b-8c7d-8e9f0a1b2c3d", pgtype.Timestamptz{}, nil}}
	if cancelled {
		row.vals[6] = pgtype.Timestamptz{Time: cancelNow, Valid: true}
	}
	return &cancelTx{rows: []cancelScanRow{{vals: []any{"running"}}, row}}
}

// 任务还在工位手上：只是请求取消（租约不动），记一条 task.cancel_requested，不吊销凭证。
func TestCancelEntriesRunCancellationOnlyRequestsItForABusyTask(t *testing.T) {
	var events []audit.Entry
	svc := &Service{hookRecordTask: func(_ context.Context, _ pgx.Tx, taskID string, e audit.Entry) (*audit.Event, error) {
		events = append(events, e)
		return nil, nil
	}}
	tx := cancelTaskTx(false)
	final, err := svc.CancelTaskIfOpen(context.Background(), tx, cancelTaskID, "octocat", CancelReason)
	if err != nil {
		t.Fatalf("cancel_task_if_open：%v", err)
	}
	if final != lease.CancelRequested {
		t.Errorf("返回 %q，期望 %s", final, lease.CancelRequested)
	}
	if len(events) != 1 || events[0].Type != audit.TaskCancelRequested {
		t.Fatalf("审计事件是 %+v，期望只有一条 %s", events, audit.TaskCancelRequested)
	}
	if events[0].Actor != "octocat" || odGet(payloadOf(events[0]), "reason") != CancelReason {
		t.Errorf("审计是 (%q, %v)", events[0].Actor, events[0].Payload)
	}
	// 只记下请求：没有收回租约，也没有碰凭证
	if slices.ContainsFunc(tx.sqls, func(sql string) bool { return strings.Contains(sql, "fencing_token = fencing_token + 1") }) {
		t.Errorf("请求取消却收回了租约：%q", tx.sqls)
	}
}

// 任务之前已经被请求过取消：原样返回，不再记审计。
func TestCancelEntriesRunCancellationRepeatsNoAuditEntryForATaskAlreadyAsked(t *testing.T) {
	var events []audit.Entry
	svc := &Service{hookRecordTask: func(_ context.Context, _ pgx.Tx, taskID string, e audit.Entry) (*audit.Event, error) {
		events = append(events, e)
		return nil, nil
	}}
	final, err := svc.CancelTaskIfOpen(context.Background(), cancelTaskTx(true), cancelTaskID, "octocat", CancelReason)
	if err != nil {
		t.Fatalf("cancel_task_if_open：%v", err)
	}
	if final != lease.CancelAlreadyRequested || len(events) != 0 {
		t.Errorf("返回 %q、记了 %+v 条审计，期望 %s 且不记", final, events, lease.CancelAlreadyRequested)
	}
}

// payloadOf：审计载荷（JSON 形状的对象）。
func payloadOf(e audit.Entry) *py.OD {
	od, _ := e.Payload.(*py.OD)
	return od
}
