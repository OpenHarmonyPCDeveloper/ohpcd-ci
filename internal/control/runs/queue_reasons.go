package runs

// 排队原因：只读的诊断，不参与调度。
//
// 作业处于 queued、它的任务也还在 queued，就是在等工位来领（lease/repo.go 的 pickTask）。任务一直没人领时
// 页面上只看得出「排队」。这里对每个还在排队的作业，把它对工位的要求（能力、任务类型、隔离级别、工位组）与
// 「本仓库可用的工位组里的在线工位」逐台比一遍（规则在 domain.WorkerBlocks，与 pickTask 是同一条），汇总成
// 「在线几台、几台三项都满足、几台此刻有空、卡在哪几项」。结论只有汇总的个数与卡住的项——不带任何一台工位的
// 身份或隔离级别（ADR-008 D7）。
//
// 有两处不在这里判断：工位的协议版本低于任务要求的最低版本时也不会来领（pickGate），这里读不出来；
// 任务在退避期里、或者已经过了截止时间，分别标成 backoff / expired——这两种情况不是「没有工位能接」。

import (
	"context"
	"encoding/json"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgtype"

	"github.com/OpenHarmonyPCDeveloper/ohpcd-kernel/control"
	"github.com/OpenHarmonyPCDeveloper/ohpcd-kernel/control/authz"
	"github.com/OpenHarmonyPCDeveloper/ohpcd-kernel/control/domain"
	"github.com/OpenHarmonyPCDeveloper/ohpcd-kernel/py"
)

// 还在排队的作业任务此刻的三种处境（回包里的 state）。
const (
	// QueueStateWaiting：在等工位来领——卡在哪几项（blockers）是给它的。
	QueueStateWaiting = "waiting"
	// QueueStateBackoff：上一次以基础设施错误失败，退避期还没到；到期后会重新可领，不是没有工位能接。
	QueueStateBackoff = "backoff"
	// QueueStateExpired：已经过了任务的截止时间，下一轮清理会按超时结案。
	QueueStateExpired = "expired"
)

// queuedJobsStmt：一个 run 里还在排队的作业，连同它们各自那条任务对工位的要求（每个作业一条任务，见 jobRow.taskID）。
// 作业与任务都是 queued 的才算在排队：作业 queued 而任务已被领走的是 in_progress（读时派生，见 jobDict），
// 任务还没提交的作业是 waiting。
var queuedJobsStmt = control.MustCompile(`
    SELECT j.job_id, j.key, j.name, j.position,
           t.capabilities_required::text, t.isolation_requirement, t.worker_group_id,
           t.payload->>'type', t.created_at, t.next_retry_at, t.deadline_at
    FROM run_jobs j
    JOIN tasks t ON t.task_id = j.task_id
    WHERE j.run_id = :run_id
      AND j.status = 'queued'
      AND t.status = 'queued'
    ORDER BY j.position, j.job_id
`)

// queuedTask：一个还在排队的作业，与它那条任务对工位的要求（queuedJobsStmt 的一行）。
type queuedTask struct {
	jobID    control.UUID
	key      string
	name     string
	position int64
	// capabilities / isolation / workerGroup / taskType：任务的要求（tasks 表上的几列）
	capabilities []string
	isolation    string
	workerGroup  control.UUID // Valid=false 即任务没有指定工位组
	taskType     *string      // 载荷里的 type；没有为 nil
	createdAt    time.Time
	nextRetryAt  *time.Time
	deadlineAt   *time.Time
}

// scanQueuedTask：读一行排队中的作业（queuedJobsStmt 的列序）。
func scanQueuedTask(row pgx.Row) (*queuedTask, error) {
	var (
		q         queuedTask
		caps      string
		taskType  *string
		created   pgtype.Timestamptz
		nextRetry pgtype.Timestamptz
		deadline  pgtype.Timestamptz
	)
	if err := row.Scan(&q.jobID, &q.key, &q.name, &q.position, &caps, &q.isolation, &q.workerGroup, &taskType,
		&created, &nextRetry, &deadline); err != nil {
		return nil, err
	}
	q.taskType = taskType
	q.createdAt = created.Time
	q.nextRetryAt, q.deadlineAt = timeOf(nextRetry), timeOf(deadline)
	if err := json.Unmarshal([]byte(caps), &q.capabilities); err != nil {
		q.capabilities = nil
	}
	return &q, nil
}

// state：这条任务此刻的处境（QueueState*）。
func (q *queuedTask) state(now time.Time) string {
	switch {
	case q.deadlineAt != nil && !q.deadlineAt.After(now):
		return QueueStateExpired
	case q.nextRetryAt != nil && q.nextRetryAt.After(now):
		return QueueStateBackoff
	}
	return QueueStateWaiting
}

// needs：这条任务对工位的要求。作业任务都属于某个仓库（HasRepo）。
func (q *queuedTask) needs() domain.TaskNeeds {
	needs := domain.TaskNeeds{Capabilities: q.capabilities, Isolation: q.isolation, HasRepo: true}
	if q.workerGroup.Valid {
		needs.WorkerGroupID = q.workerGroup.String()
	}
	if q.taskType != nil {
		needs.Type = *q.taskType
	}
	return needs
}

// stringList：回包里的字符串数组；空的也给 []，不给 null。
func stringList(items []string) []any {
	out := make([]any, 0, len(items))
	for _, item := range items {
		out = append(out, item)
	}
	return out
}

// queueReasonDicts：把排队中的作业与在线工位合成回包里的一条条（与库无关，单测在这里）。
func queueReasonDicts(now time.Time, queued []queuedTask, online []domain.WorkerFacts) []any {
	out := make([]any, 0, len(queued))
	for i := range queued {
		q := &queued[i]
		match := domain.SummarizeMatch(online, q.needs())
		var group any
		if q.workerGroup.Valid {
			group = q.workerGroup.String()
		}
		waited := int64(now.Sub(q.createdAt).Seconds())
		if waited < 0 {
			waited = 0
		}
		out = append(out, py.NewOD(
			"job_id", q.jobID.String(),
			"key", q.key,
			"name", q.name,
			"position", q.position,
			"requirements", py.NewOD(
				"capabilities", stringList(q.capabilities),
				"isolation", q.isolation,
				"worker_group", group,
			),
			"state", q.state(now),
			"queued_seconds", waited,
			"online", int64(match.Online),
			"matched", int64(match.Matched),
			"idle", int64(match.Idle),
			"blockers", stringList(match.Blockers),
		))
	}
	return out
}

// QueueReasons：排队原因——一个 run 里每个还在排队的作业，在线工位里有没有能接它的；没有的话卡在哪几项
// （工位组 / 隔离级别 / 能力，见 domain.Blocker*）。只读：不改任务、不参与调度。
// 在线工位与接入进度核对隔离级别用的是同一份（repos.OnlineWorkerFacts）。
// run 不存在 / 不可见 → 404（与详情相同的可见范围）。
func (s *Service) QueueReasons(ctx context.Context, tx pgx.Tx, runID string, viewer *string) (*py.OD, error) {
	run, err := s.visibleRunRow(ctx, tx, runID, viewer, authz.PermRead)
	if err != nil {
		return nil, err
	}
	values, err := queuedJobsStmt.Args(map[string]any{"run_id": run.runID})
	if err != nil {
		return nil, err
	}
	rows, err := tx.Query(ctx, queuedJobsStmt.SQL, values...)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	queued := []queuedTask{}
	for rows.Next() {
		q, err := scanQueuedTask(rows)
		if err != nil {
			return nil, err
		}
		queued = append(queued, *q)
	}
	if err := rows.Err(); err != nil {
		return nil, err
	}
	rows.Close()
	jobs := []any{}
	if len(queued) > 0 {
		online, err := s.repos().OnlineWorkerFacts(ctx, tx, run.repoID.String())
		if err != nil {
			return nil, err
		}
		jobs = queueReasonDicts(s.now(), queued, online)
	}
	return py.NewOD("run_id", run.runID.String(), "jobs", jobs), nil
}
