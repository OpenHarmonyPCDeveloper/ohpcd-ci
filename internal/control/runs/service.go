package runs

// run 编排：一次 workflow 执行 = 一个 run × 若干作业 × 每作业一条任务。
//
// 控制面在这里当「Actions 服务端」：
//
//	CreateRun   事件 + workflow → 编译作业 DAG → 建 run / 作业行 → 根作业落成任务
//	Settle      任务终态 → 作业结论 → 下游作业放行 / 跳过 → 全部有结论后 run 收尾（幂等，可重入）
//	Cancel / Approve / Get / List，以及重新触发之前的前置判定（RerunTarget；重新触发是接入层用原来的事件
//	           再建一个 run，见 dispatch 包）；重新运行（同一次构建多出一次尝试）见 RerunRun
//
// 状态（持久化的只有粗粒度的几种，in_progress 一律读时派生）：
//
//	run   queued ──→ action_required ──approve──→ queued ──→ completed
//	job   waiting ──→ queued（任务已提交）──→ completed（success|failure|cancelled|timed_out|skipped）
//
// 锁序永远是 任务行（按 task_id 升序）→ run 行 → 作业行。任务终态的快路径在已经持有任务行锁的事务里调
// SettleSafe；周期循环的 Sweep 先处理过期任务、再逐个 settle，同样不违反这个顺序。SettleSafe 包在保存点里：
// run 编排出错只回滚自己，不拖垮任务自身的生命周期，兜底由下一轮 sweep 完成。
//
// 矩阵的 fail-fast / max-parallel 在 advance 里执行（见 matrixFailFast）。
//
// 重新运行是「同一次运行多出一次尝试」（与 Actions 一致，见 RerunRun）：run 不变、run_attempt 加 1，
// 只为要重跑的作业插新的作业行（run_jobs.attempt 是新的尝试号），没有重跑的作业沿用上一次尝试的
// 那一行。所以一个作业「当前的结果」是它的作业名下尝试号最大的那一行（latest）；推进、跳过、
// 收尾都只看这些行，取消、过期、日志这类按整个 run 判断的仍然看全部行。每次尝试的结论与起止
// 时间记在 run_attempts（runs 表上只有最新一次尝试的值）。
//
// 这里的数据有两种形状：进出数据库、请求体、回包的都是 JSON 形状（*py.OD / []any / json.Number …）；
// 只有进编译与求值的才换成值模型（*Dict）。FromJSON 负责前者到后者。

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"maps"
	"math/big"
	"slices"
	"sort"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/jackc/pgx/v5/pgtype"
	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/OpenHarmonyPCDeveloper/ohpcd-ci/internal/control/cifeature"
	"github.com/OpenHarmonyPCDeveloper/ohpcd-ci/internal/control/environments"
	"github.com/OpenHarmonyPCDeveloper/ohpcd-kernel/control"
	"github.com/OpenHarmonyPCDeveloper/ohpcd-kernel/control/approval"
	"github.com/OpenHarmonyPCDeveloper/ohpcd-kernel/control/audit"
	"github.com/OpenHarmonyPCDeveloper/ohpcd-kernel/control/authz"
	"github.com/OpenHarmonyPCDeveloper/ohpcd-kernel/control/credential"
	"github.com/OpenHarmonyPCDeveloper/ohpcd-kernel/control/domain"
	"github.com/OpenHarmonyPCDeveloper/ohpcd-kernel/control/lease"
	"github.com/OpenHarmonyPCDeveloper/ohpcd-kernel/control/registry"
	"github.com/OpenHarmonyPCDeveloper/ohpcd-kernel/control/repos"
	"github.com/OpenHarmonyPCDeveloper/ohpcd-kernel/control/scheduler"
	"github.com/OpenHarmonyPCDeveloper/ohpcd-kernel/control/worker_groups"
	"github.com/OpenHarmonyPCDeveloper/ohpcd-kernel/py"
)

// 作业任务的总截止时间 = 排队等工位的时间 + 作业自己的 timeout-minutes + 余量；过了还没人认领就
// 以 timed_out 结案，不留永远排队的僵尸作业
const (
	QueueTimeout = 24 * time.Hour
	RunGrace     = 15 * time.Minute

	MaxResultBytes   = 64 * 1024
	MaxRawEventBytes = 64 * 1024
	MaxErrorChars    = 500
	// JobMaxAttempts：CI 作业失败不重试（与 Actions 一致）——非基础设施的 /fail 一次进死信；
	// 基础设施错误本来就不计次，仍会重排到截止时间为止
	JobMaxAttempts = 1

	CancelReason  = "run_cancelled"
	ExpiredReason = "deadline_exceeded"

	// FailFastReason：FAIL_FAST_REASON——矩阵 fail-fast 取消的作业 / 任务写的原因说明。
	FailFastReason = "matrix_fail_fast"

	// 并发组引起的取消的原因码（审计 run.cancelled 的 reason；写给页面的说明见 concurrencyNotes）。
	ConcurrencyInProgress = "concurrency_cancel_in_progress"
	ConcurrencyReplaced   = "concurrency_replaced"
	ConcurrencyQueueFull  = "concurrency_queue_full"

	// MaxGroupRuns：MAX_GROUP_RUNS——放行一个并发组时最多让多少个 run 开始（防呆：放进去的 run 没占住组
	// 也没结束时不至于空转）。
	MaxGroupRuns = 256

	// DefaultCancelReason：取消 run 时调用方没给理由的缺省值（cancel_run 的 reason="cancelled_by_user"）
	DefaultCancelReason = "cancelled_by_user"

	// 重新运行（多次尝试）的限制，与 GitHub 相同：最初运行之后这段时间内可以重新运行；一个运行最多
	// 重新运行这么多次（全部作业与部分作业都算）
	RerunWindow = 30 * 24 * time.Hour
	MaxReruns   = 50

	maxDeliveryChars    = 200
	headSHAClipForAudit = 64
)

// RerunScopes：RERUN_SCOPES——重新运行的三种范围：全部作业 / 失败的作业（含超时）及其下游 / 指定的一个作业
// 及其下游。
var RerunScopes = []string{"all", "failed", "job"}

// failedConclusions：_FAILED——算「失败」的两种作业结论（失败、超时）。
var failedConclusions = []string{"failure", "timed_out"}

// BusyStatuses：任务还在工位手里（或等审批）的几种状态——作业显示成 in_progress。
var BusyStatuses = []string{"claimed", "running", "verifying", "waiting_human"}

// Service：run 编排。Scheduler / Registry / Credentials / Repos 零值也行（各自落到真函数）；Now 给测试冻时钟。
type Service struct {
	Scheduler   *scheduler.Service // 作业任务（SubmitEx）
	Registry    *registry.Service  // 仓库登记与查找
	Credentials *credential.Service
	Repos       *repos.Service // 仓库接入设置：建任务时取仓库的最低隔离级别
	// Environments：环境（Actions 的 deployment environment）。写了 environment 的作业在派任务前先过这个
	// 环境的保护规则（deploymentGate）；受信任的运行另外拿到环境里被引用到的密钥与变量（schedule）。
	Environments *environments.Service
	Now          func() time.Time

	// IngressConfigured：配没配接入层（地址 + 服务令牌）。建任务时决定 job.source.available——
	// 源码包由控制面回调接入层取得（见 api 的 source_archive），没配时为 false，Runner 不必来取。
	// 每次建任务时现问；nil 按没配处理。
	IngressConfigured func() bool

	// FetchWorkflows：作业级 uses（调用另一个工作流）取被调用的工作流文件的那一步。dispatch 依赖本包做触发前的
	// 前置判定，本包不能反过来 import dispatch，所以由装配层接进来；返回 *domain.Error。provider 是这次构建的
	// 仓库登记的托管平台（空串 = 不给，由接入层推断）。
	FetchWorkflows func(ctx context.Context, repo string, ref *string, provider string) ([]CalledWorkflow, error)

	// settle：SettleSafe 里调的那一个。测试用它注入故障。
	// runID / taskID 为 nil 即空；nowait 即同名关键字参数。
	settle func(ctx context.Context, tx pgx.Tx, runID, taskID *string, taskConclusion *string, nowait bool) (string, error)

	// 下面三个同为本包单测的替换口：nil = 真函数。
	hookSchedule   func(ctx context.Context, tx pgx.Tx, run *runRow, j *jobRow, spec *Job, needed, github, inputs *Dict, aliases *Dict, environment *environments.Row, groupID *string, repoVariables map[string]string) error
	hookRecordRun  func(ctx context.Context, tx pgx.Tx, runID string, e audit.Entry) (*audit.Event, error)
	hookRecordTask func(ctx context.Context, tx pgx.Tx, taskID string, e audit.Entry) (*audit.Event, error)
	// 这两个也是：重新运行的单测里把「进并发组」与「回读详情」换成记参数的桩。nil = 真函数。
	hookArrive func(ctx context.Context, tx pgx.Tx, run *runRow) (*runRow, error)
	hookGetRun func(ctx context.Context, tx pgx.Tx, runID string, viewer *string, attempt *int64) (*py.OD, error)

	// 下面是部署保护（deployment.go）的单测替换口，同理。nil = 真函数。
	hookAdvance            func(ctx context.Context, tx pgx.Tx, run *runRow, jobs []*jobRow) (*runRow, error)
	hookLockPendingRun     func(ctx context.Context, tx pgx.Tx, runID string, viewer, user *string) (*runRow, []*jobRow, map[string]bool, error)
	hookPendingDeployments func(ctx context.Context, tx pgx.Tx, runID string, viewer, user *string) ([]*py.OD, error)
	hookPendingList        func(ctx context.Context, tx pgx.Tx, run *runRow, jobs []*jobRow, viewer, user *string, allowed map[string]bool) ([]*py.OD, error)
	// pendingRun 取 run 行与作业行的两步；lock 即同名关键字参数
	hookPendingRunRow   func(ctx context.Context, tx pgx.Tx, rid control.UUID, lock bool) (*runRow, error)
	hookPendingJobRows  func(ctx context.Context, tx pgx.Tx, rid control.UUID, lock bool) ([]*jobRow, error)
	hookRequireVisible  func(ctx context.Context, tx pgx.Tx, repoID *string, viewer *string, missing string) error
	hookEnvironmentName func(job *Job, github, needs, inputs, variables *Dict) (string, error)
	// hookRepoVariables：读触发构建的仓库的变量——建 run 时求并发组、推进时放行作业各读一次；nil = 真函数
	hookRepoVariables func(ctx context.Context, tx pgx.Tx, repoID string) (map[string]string, error)
	// 下面四个是 schedule 的单测替换口：nil = 真函数。
	hookMinIsolationLevel func(ctx context.Context, tx pgx.Tx, repoID string) (string, error)
	hookEnvSecretNames    func(ctx context.Context, tx pgx.Tx, tenantID, envID control.UUID) (map[string]bool, error)
	hookEnvVariables      func(ctx context.Context, tx pgx.Tx, envID control.UUID) (map[string]string, error)
	hookSubmit            func(ctx context.Context, tx pgx.Tx, in scheduler.SubmitInput) (string, bool, error)
	hookEnvByID           func(ctx context.Context, tx pgx.Tx, envID string) (*environments.Row, error)
	hookEnvResolve        func(ctx context.Context, tx pgx.Tx, tenantID, repoID control.UUID, name string) (*environments.Row, error)
	hookEnvReviewers      func(ctx context.Context, tx pgx.Tx, envID control.UUID) ([]string, error)
	hookEnvBranchRules    func(ctx context.Context, tx pgx.Tx, envID control.UUID) ([]*py.OD, error)
}

// recordRun / recordTask：审计入口（钩子在就用钩子）。
func (s *Service) recordRun(ctx context.Context, tx pgx.Tx, runID string, e audit.Entry) (*audit.Event, error) {
	if s.hookRecordRun != nil {
		return s.hookRecordRun(ctx, tx, runID, e)
	}
	return audit.RecordRun(ctx, tx, runID, e)
}

func (s *Service) recordTask(ctx context.Context, tx pgx.Tx, taskID string, e audit.Entry) (*audit.Event, error) {
	if s.hookRecordTask != nil {
		return s.hookRecordTask(ctx, tx, taskID, e)
	}
	return audit.RecordTask(ctx, tx, taskID, e)
}

func (s *Service) now() time.Time {
	if s.Now != nil {
		return s.Now()
	}
	return time.Now()
}

func (s *Service) ingressConfigured() bool {
	return s.IngressConfigured != nil && s.IngressConfigured()
}

func (s *Service) sched() *scheduler.Service {
	if s.Scheduler != nil {
		return s.Scheduler
	}
	return &scheduler.Service{}
}

func (s *Service) repo() *registry.Service {
	if s.Registry != nil {
		return s.Registry
	}
	return &registry.Service{}
}

func (s *Service) credentials() *credential.Service {
	if s.Credentials != nil {
		return s.Credentials
	}
	return &credential.Service{}
}

// repos：仓库接入服务。没接线时用零值——读仓库的最低隔离级别只用到 tx，零值就够（读不到一律 strong）。
func (s *Service) repos() *repos.Service {
	if s.Repos != nil {
		return s.Repos
	}
	return &repos.Service{}
}

// envs：环境服务。没接线时用零值——部署保护规则只用到 tx，零值就够。
func (s *Service) envs() *environments.Service {
	if s.Environments != nil {
		return s.Environments
	}
	return &environments.Service{}
}

// repoVariables：repos.variables——触发构建的仓库的变量 {大写名字: 值}（钩子在就用钩子）。建 run 时求并发组、
// 推进时放行作业各读一次：仓库变量在 run 的整个生命周期里都可能改，同 GitHub 取的是那一刻的值。
func (s *Service) repoVariables(ctx context.Context, tx pgx.Tx, repoID string) (map[string]string, error) {
	if s.hookRepoVariables != nil {
		return s.hookRepoVariables(ctx, tx, repoID)
	}
	return s.repos().Variables(ctx, tx, repoID)
}

// minIsolationLevel：repos.min_isolation_level——仓库的最低隔离级别（schedule 用；钩子在就用钩子）。
func (s *Service) minIsolationLevel(ctx context.Context, tx pgx.Tx, repoID string) (string, error) {
	if s.hookMinIsolationLevel != nil {
		return s.hookMinIsolationLevel(ctx, tx, repoID)
	}
	return s.repos().MinIsolationLevel(ctx, tx, repoID)
}

// envSecretNames：envs.secret_names——环境里有哪些密钥（schedule 用；钩子在就用钩子）。
func (s *Service) envSecretNames(ctx context.Context, tx pgx.Tx, tenantID, envID control.UUID) (map[string]bool, error) {
	if s.hookEnvSecretNames != nil {
		return s.hookEnvSecretNames(ctx, tx, tenantID, envID)
	}
	return s.envs().SecretNames(ctx, tx, tenantID, envID)
}

// envVariables：envs.variables——环境里有哪些变量（schedule 用；钩子在就用钩子）。
func (s *Service) envVariables(ctx context.Context, tx pgx.Tx, envID control.UUID) (map[string]string, error) {
	if s.hookEnvVariables != nil {
		return s.hookEnvVariables(ctx, tx, envID)
	}
	return s.envs().Variables(ctx, tx, envID)
}

// submit：scheduler.submit_ex——把任务交给队列（schedule 用；钩子在就用钩子）。
func (s *Service) submit(ctx context.Context, tx pgx.Tx, in scheduler.SubmitInput) (string, bool, error) {
	if s.hookSubmit != nil {
		return s.hookSubmit(ctx, tx, in)
	}
	return s.sched().SubmitEx(ctx, tx, in)
}

// varsDict：变量表（repos.variables / envs.variables 的结果）→ 保序的字典，键按名字的字典序
// （两条 SQL 都是 ORDER BY name）。
func varsDict(variables map[string]string) *Dict {
	out := NewDict()
	for _, name := range slices.Sorted(maps.Keys(variables)) {
		_ = out.Set(name, variables[name])
	}
	return out
}

// ─────────────────────────────────────────────────────────────
// SQL（:name 绑定，由 control.Stmt 展开成 $n）
// ─────────────────────────────────────────────────────────────

const runCols = `
    SELECT r.run_id, r.tenant_id, r.repo_id, r.run_number, r.run_attempt, r.provider,
           r.delivery_id, r.event_name, r.event, r.workflow_path, r.workflow_name,
           r.head_sha, r.head_ref, r.base_ref, r.display_title, r.status, r.conclusion,
           r.error, r.created_by, r.created_at, r.started_at, r.completed_at, r.updated_at,
           r.cancel_requested_at, r.concurrency_group, r.concurrency_cancel_in_progress,
           r.concurrency_queue,
           p.full_name AS repo_full_name
    FROM runs r
    LEFT JOIN repositories p ON p.repo_id = r.repo_id
`

const jobCols = `
    SELECT j.job_id, j.run_id, j.tenant_id, j.key, j.name, j.attempt, j.task_id, j.spec, j.needs,
           j.status, j.conclusion, j.result, j.outputs, j.position, j.error, j.started_at,
           j.completed_at, j.deployment,
           t.status AS task_status, t.error AS task_error, t.result_summary AS task_result,
           t.finished_at AS task_finished_at,
           t.cancel_requested_at AS task_cancel_requested_at
    FROM run_jobs j
    LEFT JOIN tasks t ON t.task_id = j.task_id
`

// listRunsSQL：主体是字符串而不是编译好的语句——list_runs 要按过滤条件拼 WHERE / GROUP BY，再整体编译。
// r.event 取出来是为了 actor / pull_number（与详情同一份派生逻辑，见 runDict）；protected 是「有作业在等
// 环境的保护规则」（见 runDict）。
const listRunsSQL = `
    SELECT r.run_id, r.tenant_id, r.repo_id, r.run_number, r.run_attempt, r.provider,
           r.delivery_id, r.event_name, r.event, r.workflow_path, r.workflow_name, r.head_sha,
           r.head_ref, r.base_ref, r.display_title, r.status, r.conclusion, r.error, r.created_by,
           r.created_at, r.started_at, r.completed_at, r.updated_at, r.cancel_requested_at,
           r.concurrency_group, r.concurrency_cancel_in_progress, r.concurrency_queue,
           p.full_name AS repo_full_name,
           (` + protectedRun + `) AS protected,
           count(j.job_id) AS jobs_total,
           count(j.job_id) FILTER (WHERE j.status = 'completed') AS jobs_done,
           bool_or(t.status IN ('claimed', 'running', 'verifying', 'waiting_human')) AS busy
    FROM runs r
    LEFT JOIN repositories p ON p.repo_id = r.repo_id
    LEFT JOIN run_jobs j ON j.run_id = r.run_id
      AND NOT EXISTS (
          SELECT 1 FROM run_jobs j2
          WHERE j2.run_id = j.run_id AND j2.name = j.name AND j2.attempt > j.attempt
      )
    LEFT JOIN tasks t ON t.task_id = j.task_id
`

// busyRun：_BUSY_RUN——status=in_progress 的等价条件：in_progress 是读时派生的（runDict：持久化 queued
// 且有作业的任务正在工位上执行，与列表里的 busy 列同一口径），计数与取行共用这一段。
const busyRun = "r.status = 'queued' AND EXISTS (SELECT 1 FROM run_jobs b " +
	"JOIN tasks bt ON bt.task_id = b.task_id " +
	"WHERE b.run_id = r.run_id AND bt.status IN ('claimed', 'running', 'verifying', 'waiting_human'))"

// waitingRun：_WAITING_RUN——status=waiting 的等价条件：在排队等并发组的 run（与 isWaiting 同一口径）。
// waiting 也是读时派生的（runDict：持久化 queued、有并发组、还没有作业被派出去、没有被请求取消）。
const waitingRun = "r.concurrency_group IS NOT NULL AND r.status = 'queued' AND r.started_at IS NULL " +
	"AND r.cancel_requested_at IS NULL"

// protectedRun：_PROTECTED_RUN——有作业在等环境的保护规则（必需的审查者 / 等待计时器）的 run：列表
// status=waiting 的第二个等价条件。只看每个作业当前的那一行（重新运行之前各次尝试的旧行不算，与 listRunsSQL
// 同一个写法）。
const protectedRun = "r.status = 'queued' AND r.cancel_requested_at IS NULL AND EXISTS (" +
	"SELECT 1 FROM run_jobs w WHERE w.run_id = r.run_id AND w.status = 'waiting' " +
	"AND w.deployment->>'state' IN ('waiting_review', 'waiting_timer') " +
	"AND NOT EXISTS (SELECT 1 FROM run_jobs w2 WHERE w2.run_id = w.run_id " +
	"AND w2.name = w.name AND w2.attempt > w.attempt))"

// visibleRun：_VISIBLE_RUN——可见范围：非管理员只看「自己申请接入的、或者自己是成员的仓库」上的 run
// （ADR-008 D3：条件是 registry.MemberVisible，用户名比较不分大小写）。仓库行不在的 run 不在里面；
// 申请人一栏为空的系统登记仓库，只有成员表里有这个人的才看得到。
var visibleRun = "EXISTS (SELECT 1 FROM repositories rp WHERE rp.repo_id = r.repo_id " +
	"AND " + registry.MemberVisible("rp") + ")"

// maxFilterChars：MAX_FILTER_CHARS——workflow_path / branch / actor 的长度上限：与建 run 时事件字段的上限一致。
var maxFilterChars = map[string]int{"workflow_path": 200, "branch": 400, "actor": 200}

var (
	lockRunStmt = control.MustCompile(runCols + "WHERE r.run_id = CAST(:run_id AS uuid) FOR UPDATE OF r")
	// lockRunNowaitStmt：_LOCK_RUN_NOWAIT——周期循环用：run 行被别的事务占着（多半是任务的处理事务正要
	// 推进它）就放弃这一轮，不去等（SQLSTATE 55P03，包在保存点里）
	lockRunNowaitStmt = control.MustCompile(runCols + "WHERE r.run_id = CAST(:run_id AS uuid) FOR UPDATE OF r NOWAIT")
	getRunStmt        = control.MustCompile(runCols + "WHERE r.run_id = CAST(:run_id AS uuid)")
	byDeliveryStmt    = control.MustCompile(runCols +
		"WHERE r.tenant_id = CAST(:tenant_id AS uuid) AND r.delivery_id = :delivery_id AND r.workflow_path = :path")
	lockJobsStmt = control.MustCompile(jobCols +
		"WHERE j.run_id = CAST(:run_id AS uuid) ORDER BY j.job_id FOR UPDATE OF j")
	jobsStmt = control.MustCompile(jobCols + "WHERE j.run_id = CAST(:run_id AS uuid) ORDER BY j.position, j.job_id")
	// jobsUptoStmt：_JOBS_UPTO——看某一次尝试当时的作业：只取那一次尝试（含）之前插入的行，再按 latest 取每个作业
	// 最新的那一行
	jobsUptoStmt = control.MustCompile(jobCols +
		"WHERE j.run_id = CAST(:run_id AS uuid) AND j.attempt <= :attempt ORDER BY j.position, j.job_id")
	// jobInRunStmt：_JOB_IN_RUN——某个 run 名下的一个作业（取作业日志前判定它属于这个 run）。
	jobInRunStmt = control.MustCompile(jobCols +
		"WHERE j.run_id = CAST(:run_id AS uuid) AND j.job_id = CAST(:job_id AS uuid)")

	insertRunStmt = control.MustCompile(`
    INSERT INTO runs (run_id, tenant_id, repo_id, run_number, run_attempt, provider, delivery_id,
                      event_name, event, workflow_path, workflow_name, head_sha, head_ref, base_ref,
                      display_title, status, created_by,
                      concurrency_group, concurrency_cancel_in_progress, concurrency_queue)
    VALUES (CAST(:run_id AS uuid), CAST(:tenant_id AS uuid), CAST(:repo_id AS uuid), :run_number, 1,
            :provider, :delivery_id, :event_name, CAST(:event AS jsonb), :workflow_path,
            :workflow_name, :head_sha, :head_ref, :base_ref, :display_title, :status, :created_by,
            :concurrency_group, :concurrency_cancel_in_progress, :concurrency_queue)
`)
	insertJobStmt = control.MustCompile(`
    INSERT INTO run_jobs (job_id, run_id, tenant_id, key, name, spec, needs, position, attempt)
    VALUES (CAST(:job_id AS uuid), CAST(:run_id AS uuid), CAST(:tenant_id AS uuid), :key, :name,
            CAST(:spec AS jsonb), CAST(:needs AS jsonb), :position, :attempt)
`)
	// 每一次尝试的记录（runs 表上只有最新一次尝试的值）。建 run 时记第 1 次，重新运行时记新的那一次；
	// 尝试结束时把结论与起止时间抄过来（closeRun），重新运行之前也把刚结束的那一次抄过来
	insertAttemptStmt = control.MustCompile(`
    INSERT INTO run_attempts (run_id, attempt, status, created_by)
    VALUES (CAST(:run_id AS uuid), :attempt, 'queued', :created_by)
`)
	finishAttemptStmt = control.MustCompile(`
    UPDATE run_attempts
    SET status = :status, conclusion = :conclusion, error = :error,
        started_at = :started_at, completed_at = :completed_at
    WHERE run_id = CAST(:run_id AS uuid) AND attempt = :attempt
`)
	// closeAttemptStmt：_CLOSE_ATTEMPT——尝试结束：结论、说明与起止时间按 runs 行上此刻的值抄到最新一次尝试上
	closeAttemptStmt = control.MustCompile(`
    UPDATE run_attempts
    SET status = 'completed', conclusion = :conclusion, error = :error, completed_at = now(),
        started_at = (SELECT started_at FROM runs WHERE run_id = CAST(:run_id AS uuid))
    WHERE run_id = CAST(:run_id AS uuid)
      AND attempt = (SELECT run_attempt FROM runs WHERE run_id = CAST(:run_id AS uuid))
`)
	attemptsStmt = control.MustCompile(`
    SELECT attempt, status, conclusion, error, started_at, completed_at, created_by, created_at
    FROM run_attempts WHERE run_id = CAST(:run_id AS uuid) ORDER BY attempt
`)
	attemptRowStmt = control.MustCompile(`
    SELECT attempt, status, conclusion, error, started_at, completed_at, created_by, created_at
    FROM run_attempts WHERE run_id = CAST(:run_id AS uuid) AND attempt = :attempt
`)
	// reopenRunStmt：_REOPEN_RUN——重新运行：run 重开成新的尝试。开始时间清掉——它表示「最新一次尝试的第一个作业
	// 派出去的时刻」，并发组也靠它区分「在排队」和「占着组」（见 isWaiting / isHolder）
	reopenRunStmt = control.MustCompile(`
    UPDATE runs
    SET run_attempt = run_attempt + 1, status = 'queued', conclusion = NULL, error = NULL,
        started_at = NULL, completed_at = NULL, cancel_requested_at = NULL, updated_at = now()
    WHERE run_id = CAST(:run_id AS uuid) AND status = 'completed'
`)
	// setTriggeringActorStmt：_SET_TRIGGERING_ACTOR——发起重新运行的人记在事件的 triggering_actor 上（actor 仍是
	// 最初触发构建的人：运行沿用它的权限）
	setTriggeringActorStmt = control.MustCompile(`
    UPDATE runs
    SET event = jsonb_set(event, '{triggering_actor}', to_jsonb(CAST(:actor AS text)))
    WHERE run_id = CAST(:run_id AS uuid)
`)
	// run_number 按仓库递增：同一仓库的并发建 run 由咨询锁串行分配
	lockNumberStmt = control.MustCompile(
		"SELECT pg_advisory_xact_lock(hashtext('ohpcd_control.runs.' || CAST(:repo_id AS text)))")
	nextNumberStmt = control.MustCompile(
		"SELECT coalesce(max(run_number), 0) + 1 FROM runs WHERE repo_id = CAST(:repo_id AS uuid)")

	finishJobStmt = control.MustCompile(`
    UPDATE run_jobs
    SET status = 'completed', conclusion = :conclusion, result = CAST(:result AS jsonb),
        outputs = CAST(:outputs AS jsonb), error = :error,
        completed_at = coalesce(completed_at, now())
    WHERE job_id = CAST(:job_id AS uuid)
`)
	// scheduleJobStmt：_SCHEDULE_JOB——给作业排上任务。作业的开始时间不在这里写：那是工位真正开始执行它的时刻
	// （与 GitHub 的 job.started_at 相同，不含排队等待），由 MarkJobStarted 在工位调 /start 时写
	scheduleJobStmt = control.MustCompile(`
    UPDATE run_jobs
    SET status = 'queued', task_id = CAST(:task_id AS uuid), started_at = NULL
    WHERE job_id = CAST(:job_id AS uuid)
    `)
	// jobStartedStmt：_JOB_STARTED——工位开始执行这个任务时，它所属的作业记下开始时间（已经记过就不覆盖）
	jobStartedStmt = control.MustCompile(
		"UPDATE run_jobs SET started_at = coalesce(started_at, now()) WHERE task_id = CAST(:task_id AS uuid)")
	touchRunStmt = control.MustCompile(
		"UPDATE runs SET started_at = coalesce(started_at, now()), updated_at = now() WHERE run_id = CAST(:run_id AS uuid)")
	// setDeploymentStmt：_SET_DEPLOYMENT——作业在环境的保护规则上的进展写回作业行（见 deploymentGate）
	setDeploymentStmt = control.MustCompile(
		"UPDATE run_jobs SET deployment = CAST(:deployment AS jsonb) WHERE job_id = CAST(:job_id AS uuid)")
	finishRunStmt = control.MustCompile(`
    UPDATE runs
    SET status = 'completed', conclusion = :conclusion, error = :error,
        completed_at = now(), updated_at = now()
    WHERE run_id = CAST(:run_id AS uuid)
`)
	setStatusStmt = control.MustCompile(
		"UPDATE runs SET status = :status, updated_at = now() WHERE run_id = CAST(:run_id AS uuid)")
	// 整个 run 被请求取消：只记时间，第一次请求之后不再覆盖（重复点取消是空操作）
	setCancelRequestedStmt = control.MustCompile(`
    UPDATE runs
    SET cancel_requested_at = coalesce(cancel_requested_at, now()), updated_at = now()
    WHERE run_id = CAST(:run_id AS uuid)
    `)
	// setRunErrorStmt：_SET_RUN_ERROR——并发组引起的取消：原因说明提前写进 error（收尾多半发生在后面的事务里，
	// 见 flagLocked）
	setRunErrorStmt = control.MustCompile(
		"UPDATE runs SET error = :error, updated_at = now() WHERE run_id = CAST(:run_id AS uuid)")

	expiredStmt = control.MustCompile(`
    SELECT j.task_id
    FROM run_jobs j
    JOIN runs r ON r.run_id = j.run_id
    JOIN tasks t ON t.task_id = j.task_id
    WHERE r.status <> 'completed' AND j.status = 'queued' AND t.status = 'queued'
      AND t.deadline_at IS NOT NULL AND t.deadline_at < :now
    ORDER BY j.task_id
`)
	openRunsStmt = control.MustCompile("SELECT run_id FROM runs WHERE status <> 'completed' ORDER BY run_id")
	taskOpenStmt = control.MustCompile("SELECT status FROM tasks WHERE task_id = CAST(:task_id AS uuid) FOR UPDATE")
	// taskOpenNowaitStmt：_TASK_OPEN_NOWAIT——任务行被别的事务占着就不等（持有 run 行锁的场合用）。
	taskOpenNowaitStmt = control.MustCompile(
		"SELECT status FROM tasks WHERE task_id = CAST(:task_id AS uuid) FOR UPDATE NOWAIT")
	runForTaskStmt   = control.MustCompile("SELECT run_id FROM run_jobs WHERE task_id = CAST(:task_id AS uuid)")
	pendingTasksStmt = control.MustCompile(`
    SELECT j.task_id
    FROM run_jobs j
    JOIN tasks t ON t.task_id = j.task_id
    WHERE j.run_id = CAST(:run_id AS uuid) AND j.status = 'queued'
      AND t.status NOT IN ('completed', 'dead_letter')
`)
)

// groupCols：_GROUP_COLS——同一个并发组里还在等组空出来的两类 run：正占着组的（已经开始、没被请求取消）、
// 在排队的。只取判断这两件事要用的几列（lockGroup 返回的 runRow 也只有这几列有值）。
// ORDER BY run_id 是加锁顺序；先放谁进来另按 run_number（建 run 的先后）排，见 admitNext。
const groupCols = `
    SELECT r.run_id, r.run_number, r.status, r.started_at, r.cancel_requested_at,
           r.concurrency_group
    FROM runs r
    WHERE r.repo_id = CAST(:repo_id AS uuid) AND r.concurrency_group = :group
      AND r.run_id <> CAST(:skip_run_id AS uuid)
      AND r.cancel_requested_at IS NULL
      AND ((r.started_at IS NOT NULL AND r.status <> 'completed')
           OR (r.started_at IS NULL AND r.status = 'queued'))
    ORDER BY r.run_id
`

// nilRunHex：_NIL_RUN——lockGroup 不跳过任何 run 时给的占位编号（全零的 uuid）。
const nilRunHex = "00000000-0000-0000-0000-000000000000"

// concurrencyNotes：_CONCURRENCY_NOTES——被并发组取消的 run 写在 error 里的说明（页面原样显示）。
// {group} / {limit} 占位。
var concurrencyNotes = map[string]string{
	ConcurrencyReplaced:   "等待并发组「{group}」时被新的运行取代（queue: single 只留一个等待的）",
	ConcurrencyQueueFull:  "并发组「{group}」排队已满（{limit} 个），这一个被取消（queue: max）",
	ConcurrencyInProgress: "并发组「{group}」里来了新的运行，这一个被取消（cancel-in-progress）",
}

var (
	// lockGroupStmt：_LOCK_GROUP——按 run_id 升序逐行加锁：与巡检事务逐个推进 run 的顺序一致，两个事务
	// 不会互相等对方手里的行
	lockGroupStmt = control.MustCompile(groupCols + "FOR UPDATE")
	// holdersStmt：_HOLDERS——组里正占着组的 run。
	holdersStmt = control.MustCompile(`
    SELECT run_id FROM runs
    WHERE repo_id = CAST(:repo_id AS uuid) AND concurrency_group = :group
      AND started_at IS NOT NULL AND status <> 'completed' AND cancel_requested_at IS NULL
    ORDER BY run_id
`)
	// waitingGroupsStmt：_WAITING_GROUPS——有 run 在排队的并发组（每一轮最多看这么多组）。随机取：排在后面的
	// 组不会被前面的长期占位者饿死
	waitingGroupsStmt = control.MustCompile(`
    SELECT * FROM (
        SELECT DISTINCT repo_id, concurrency_group FROM runs
        WHERE concurrency_group IS NOT NULL AND status = 'queued' AND started_at IS NULL
          AND cancel_requested_at IS NULL
    ) g
    ORDER BY random()
    LIMIT 128
`)
)

// listStmts：list_runs 按 WHERE 子句拼出来的两条语句（子句只有固定的几种组合），编译一次反复用。
type listStmts struct {
	count *control.Stmt
	rows  *control.Stmt
}

var (
	listCacheMu sync.Mutex
	listCache   = map[string]*listStmts{}
)

func listStmtsFor(clause string) (*listStmts, error) {
	listCacheMu.Lock()
	defer listCacheMu.Unlock()
	if cached, ok := listCache[clause]; ok {
		return cached, nil
	}
	count, err := control.Compile("SELECT count(*) FROM runs r" + clause)
	if err != nil {
		return nil, err
	}
	// p.full_name 来自别的表：PG 只认主键表的函数依赖，GROUP BY 得把它带上
	rows, err := control.Compile(listRunsSQL + clause +
		" GROUP BY r.run_id, p.full_name ORDER BY r.created_at DESC, r.run_id LIMIT :limit OFFSET :offset")
	if err != nil {
		return nil, err
	}
	out := &listStmts{count: count, rows: rows}
	listCache[clause] = out
	return out, nil
}

// ─────────────────────────────────────────────────────────────
// 行
// ─────────────────────────────────────────────────────────────

// runRow：runs 的一行（_RUN_COLS 的列）。event 是 JSON 形状（列是 NOT NULL）。
type runRow struct {
	runID, tenantID, repoID                      control.UUID
	runNumber, runAttempt                        int64
	provider                                     string
	deliveryID, eventName                        string
	event                                        any
	workflowPath                                 string
	workflowName                                 *string
	headSHA, headRef                             string
	baseRef, displayTitle                        *string
	status                                       string
	conclusion, errText                          *string
	createdBy                                    string
	createdAt, startedAt, completedAt, updatedAt *time.Time
	cancelRequestedAt                            *time.Time // 被请求取消的时间；没被请求取消为 nil
	// 并发组：组名（小写；没有并发组为 nil）、新来的运行是否取消组里正在跑的那个、排队方式
	// （single / max）
	concurrencyGroup            *string
	concurrencyCancelInProgress bool
	concurrencyQueue            string
	repoFullName                *string
}

// jobRow：run_jobs 的一行（_JOB_COLS 的列）。spec / needs / result / outputs / taskResult 是 JSON 形状。
// 推进过程中会改内存里的 status / conclusion / result / outputs / errText / taskID / taskStatus——
// 同一轮 _advance 里后面的作业读的就是这份内存副本，不是库。
type jobRow struct {
	jobID, runID, tenantID control.UUID
	key, name              string
	attempt                int64        // 这一行属于第几次尝试（内存里造的行可能是 0：按第 1 次算，见 attemptOf）
	taskID                 control.UUID // Valid=false 即 NULL
	spec, needs            any
	status                 string
	conclusion             *string
	result, outputs        any
	position               int64
	errText                *string
	startedAt, completedAt *time.Time
	taskStatus, taskError  *string
	taskResult             any
	// 写了 environment 的作业在环境的保护规则上的进展（见 deploymentGate）；JSON 形状，没有为 nil
	deployment     any
	taskFinishedAt *time.Time
	// 任务被请求取消的时间：非空 = 任务是被请求取消之后才终结的（作业按取消结案）
	taskCancelRequestedAt *time.Time
	parsed                *Job // spec 解析过一次之后缓存在这里
}

func decodeJSON(text *string) (any, error) {
	if text == nil {
		return nil, nil
	}
	return py.DecodeJSONOrdered([]byte(*text))
}

func timeOf(ts pgtype.Timestamptz) *time.Time {
	if !ts.Valid {
		return nil
	}
	t := ts.Time
	return &t
}

// scanRun：读一行 run（_RUN_COLS 的列序）。
func scanRun(row pgx.Row) (*runRow, error) {
	var (
		r                                    runRow
		event                                *string
		created, started, completed, updated pgtype.Timestamptz
		cancelRequested                      pgtype.Timestamptz
	)
	err := row.Scan(&r.runID, &r.tenantID, &r.repoID, &r.runNumber, &r.runAttempt, &r.provider,
		&r.deliveryID, &r.eventName, &event, &r.workflowPath, &r.workflowName,
		&r.headSHA, &r.headRef, &r.baseRef, &r.displayTitle, &r.status, &r.conclusion,
		&r.errText, &r.createdBy, &created, &started, &completed, &updated, &cancelRequested,
		&r.concurrencyGroup, &r.concurrencyCancelInProgress, &r.concurrencyQueue,
		&r.repoFullName)
	if err != nil {
		return nil, err
	}
	return finishRunScan(&r, event, created, started, completed, updated, cancelRequested)
}

// scanListRun：读一行列表。列表的语句在 _RUN_COLS 的中间多一列 event（actor / pull_number 在列表项里
// 也要派生），后面跟着三个统计列——按位置读，所以不能拿 scanRun 凑合。
func scanListRun(row pgx.Row) (*runRow, int64, int64, *bool, bool, error) {
	var (
		r                                    runRow
		event                                *string
		created, started, completed, updated pgtype.Timestamptz
		jobsTotal, jobsDone                  int64
		busy                                 *bool
		protected                            *bool
		cancelRequested                      pgtype.Timestamptz
	)
	err := row.Scan(&r.runID, &r.tenantID, &r.repoID, &r.runNumber, &r.runAttempt, &r.provider,
		&r.deliveryID, &r.eventName, &event, &r.workflowPath, &r.workflowName,
		&r.headSHA, &r.headRef, &r.baseRef, &r.displayTitle, &r.status, &r.conclusion,
		&r.errText, &r.createdBy, &created, &started, &completed, &updated, &cancelRequested,
		&r.concurrencyGroup, &r.concurrencyCancelInProgress, &r.concurrencyQueue,
		&r.repoFullName, &protected, &jobsTotal, &jobsDone, &busy)
	if err != nil {
		return nil, 0, 0, nil, false, err
	}
	run, err := finishRunScan(&r, event, created, started, completed, updated, cancelRequested)
	if err != nil {
		return nil, 0, 0, nil, false, err
	}
	// bool(r["protected"])
	return run, jobsTotal, jobsDone, busy, protected != nil && *protected, nil
}

// finishRunScan：scanRun / scanListRun 共用的后半段——解出事件、换算时间。
func finishRunScan(r *runRow, event *string, created, started, completed, updated, cancelRequested pgtype.Timestamptz) (*runRow, error) {
	var err error
	if r.event, err = decodeJSON(event); err != nil {
		return nil, err
	}
	r.createdAt = timeOf(created)
	r.startedAt = timeOf(started)
	r.completedAt = timeOf(completed)
	r.updatedAt = timeOf(updated)
	r.cancelRequestedAt = timeOf(cancelRequested)
	return r, nil
}

// scanJob：读一行作业（_JOB_COLS 的列序）。
func scanJob(row pgx.Row) (*jobRow, error) {
	var (
		j                                     jobRow
		spec, needs, result, outputs, summary *string
		deployment                            *string
		started, completed, finished          pgtype.Timestamptz
		cancelRequested                       pgtype.Timestamptz
	)
	err := row.Scan(&j.jobID, &j.runID, &j.tenantID, &j.key, &j.name, &j.attempt, &j.taskID, &spec, &needs,
		&j.status, &j.conclusion, &result, &outputs, &j.position, &j.errText, &started, &completed,
		&deployment, &j.taskStatus, &j.taskError, &summary, &finished, &cancelRequested)
	if err != nil {
		return nil, err
	}
	for _, col := range []struct {
		text *string
		into *any
	}{{spec, &j.spec}, {needs, &j.needs}, {result, &j.result}, {outputs, &j.outputs}, {summary, &j.taskResult},
		{deployment, &j.deployment}} {
		if *col.into, err = decodeJSON(col.text); err != nil {
			return nil, err
		}
	}
	for _, col := range []struct {
		ts   pgtype.Timestamptz
		into **time.Time
	}{
		{started, &j.startedAt}, {completed, &j.completedAt}, {finished, &j.taskFinishedAt},
	} {
		*col.into = timeOf(col.ts)
	}
	j.taskCancelRequestedAt = timeOf(cancelRequested)
	return &j, nil
}

func strOrNull(p *string) any {
	if p == nil {
		return nil
	}
	return *p
}

func taskIDOrNull(j *jobRow) any {
	if !j.taskID.Valid {
		return nil
	}
	return j.taskID.String()
}

// truthyJSON：JSON 形状的值的真值（None / 空串 / 空对象 / 空数组为假）。
func truthyJSON(v any) bool {
	switch x := v.(type) {
	case nil:
		return false
	case *py.OD:
		return len(x.Keys) > 0
	case []any:
		return len(x) > 0
	case string:
		return x != ""
	}
	return true
}

func outputsOrEmpty(v any) any {
	if !truthyJSON(v) {
		return py.NewOD()
	}
	return v
}

// modelDict：JSON 形状的对象换成值模型的字典；None / 不是对象 → nil。
func modelDict(v any) *Dict {
	if v == nil {
		return nil
	}
	d, _ := FromJSON(v).(*Dict)
	return d
}

// jsonText：_json——json.dumps(value, ensure_ascii=False, default=str)。只收 JSON 形状的值。
func jsonText(v any) (string, error) {
	return py.DumpsSeps(v, py.SpacedJSON)
}

// exec：执行一条不取结果的语句。
func exec(ctx context.Context, tx pgx.Tx, stmt *control.Stmt, args map[string]any) error {
	values, err := stmt.Args(args)
	if err != nil {
		return err
	}
	_, err = tx.Exec(ctx, stmt.SQL, values...)
	return err
}

// lockRun：_lock_run——锁一个 run 的行并读出全部列。run 不存在 → nil。
func lockRun(ctx context.Context, tx pgx.Tx, rid control.UUID) (*runRow, error) {
	row, err := scanRun(tx.QueryRow(ctx, lockRunStmt.SQL, rid))
	if errors.Is(err, pgx.ErrNoRows) {
		return nil, nil
	}
	return row, err
}

// lockRunNowait：_lock_run(nowait=True)——行被别的事务占着时不等，返回 nil——与 run 不存在同一个回答
// （周期循环两种情况都是跳过这一轮）。PG 在这条语句上的报错包在保存点里，外层事务照常可用。
func lockRunNowait(ctx context.Context, tx pgx.Tx, rid control.UUID) (*runRow, error) {
	var row *runRow
	err := control.InSavepoint(ctx, tx, func(sp pgx.Tx) error {
		r, err := scanRun(sp.QueryRow(ctx, lockRunNowaitStmt.SQL, rid))
		if errors.Is(err, pgx.ErrNoRows) {
			return nil
		}
		if err != nil {
			return err
		}
		row = r
		return nil
	})
	if err != nil {
		if lockBusy(err) {
			return nil, nil
		}
		return nil, err
	}
	return row, nil
}

// lockBusy：_lock_busy——FOR UPDATE NOWAIT 没拿到行锁（PG 的 lock_not_available，SQLSTATE 55P03）。
func lockBusy(err error) bool {
	var pgErr *pgconn.PgError
	return errors.As(err, &pgErr) && pgErr.Code == "55P03"
}

// isHolder：_is_holder——正占着并发组的 run：已经开始、还没结束、也没有被请求取消。
func isHolder(run *runRow) bool {
	return run.concurrencyGroup != nil && run.startedAt != nil && run.status != "completed" &&
		run.cancelRequestedAt == nil
}

// isWaiting：_is_waiting——在排队等并发组的 run：有并发组、还没有任何作业被派出去、没有被请求取消。
func isWaiting(run *runRow) bool {
	return run.concurrencyGroup != nil && run.startedAt == nil && run.status == "queued" &&
		run.cancelRequestedAt == nil
}

// nilRun：_NIL_RUN 的 uuid 值（Valid 必须为真：零值的 control.UUID 绑定出去是 SQL NULL）。
var nilRun = func() control.UUID {
	id, err := control.ParseUUID(nilRunHex)
	if err != nil {
		panic("runs: 全零的 uuid 解析失败: " + err.Error())
	}
	return id
}()

// lockGroup：_lock_group——锁住组里其它还没有结束的 run（占着组的 + 在排队的），按 run_id 升序。
//
// 调用方持有仓库的咨询锁。一条语句按 run_id 升序逐行加锁：与别的「锁多个 run」的事务同一个顺序，
// 互相之间不会等成环；被处理任务的事务占着的行要等它一下（那些事务很短，且不来等这里）。
// 返回的行只有 groupCols 那几列有值。
func lockGroup(ctx context.Context, tx pgx.Tx, repoID control.UUID, group string, skip *control.UUID) ([]*runRow, error) {
	skipID := nilRun
	if skip != nil {
		skipID = *skip
	}
	values, err := lockGroupStmt.Args(map[string]any{"repo_id": repoID, "group": group, "skip_run_id": skipID})
	if err != nil {
		return nil, err
	}
	rows, err := tx.Query(ctx, lockGroupStmt.SQL, values...)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	out := []*runRow{}
	for rows.Next() {
		var (
			r               runRow
			started         pgtype.Timestamptz
			cancelRequested pgtype.Timestamptz
		)
		if err := rows.Scan(&r.runID, &r.runNumber, &r.status, &started, &cancelRequested, &r.concurrencyGroup); err != nil {
			return nil, err
		}
		r.startedAt = timeOf(started)
		r.cancelRequestedAt = timeOf(cancelRequested)
		out = append(out, &r)
	}
	return out, rows.Err()
}

func getRun(ctx context.Context, tx pgx.Tx, rid control.UUID) (*runRow, error) {
	row, err := scanRun(tx.QueryRow(ctx, getRunStmt.SQL, rid))
	if errors.Is(err, pgx.ErrNoRows) {
		return nil, nil
	}
	return row, err
}

// lockJobs：锁一个 run 的全部作业行（按 job_id 升序加锁），返回按展示顺序排好的副本。先持有 run 行锁。
func lockJobs(ctx context.Context, tx pgx.Tx, rid control.UUID) ([]*jobRow, error) {
	rows, err := tx.Query(ctx, lockJobsStmt.SQL, rid)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	jobs := []*jobRow{}
	for rows.Next() {
		j, err := scanJob(rows)
		if err != nil {
			return nil, err
		}
		jobs = append(jobs, j)
	}
	if err := rows.Err(); err != nil {
		return nil, err
	}
	rows.Close()
	// 按 (position, job_id) 排：job_id 是 UUID，按 128 位整数比——与规范写法的字节序一致
	sort.SliceStable(jobs, func(a, b int) bool {
		if jobs[a].position != jobs[b].position {
			return jobs[a].position < jobs[b].position
		}
		return bytes.Compare(jobs[a].jobID.Bytes[:], jobs[b].jobID.Bytes[:]) < 0
	})
	return jobs, nil
}

func setStatus(ctx context.Context, tx pgx.Tx, rid control.UUID, status string) error {
	return exec(ctx, tx, setStatusStmt, map[string]any{"run_id": rid, "status": status})
}

func byDelivery(ctx context.Context, tx pgx.Tx, tenant control.UUID, deliveryID, path string) (*runRow, error) {
	row, err := scanRun(tx.QueryRow(ctx, byDeliveryStmt.SQL, tenant, deliveryID, path))
	if errors.Is(err, pgx.ErrNoRows) {
		return nil, nil
	}
	return row, err
}

// nextNumber：调用方已持有该仓库的 run_number 咨询锁。
func nextNumber(ctx context.Context, tx pgx.Tx, repo control.UUID) (int64, error) {
	var n int64
	err := tx.QueryRow(ctx, nextNumberStmt.SQL, repo).Scan(&n)
	return n, err
}

// ─────────────────────────────────────────────────────────────
// 建 run
// ─────────────────────────────────────────────────────────────

// CreateRunInput：create_run 的关键字参数。
type CreateRunInput struct {
	// TenantID：构建归哪个租户。nil = 没给（接入层的事件里只有「托管平台 + 仓库名」）；规则见 CreateRun
	TenantID        any
	Event           any // JSON 形状的对象（*py.OD）
	WorkflowPath    string
	WorkflowContent string
	Actor           string
	RepoID          *string
	Repo            any // JSON 形状的对象或 nil
	// DefaultTenantID：配置的默认租户（OHPCD_CONTROL_DEFAULT_TENANT_ID）；nil / 假值 = 没配。
	// 按仓库名建 run、又没给 tenant_id 时用它
	DefaultTenantID any
}

// workflowPathArg：_workflow_path——建 run 时存下来的工作流路径的规范写法。
// 规则只有一份（domain.workflowstate）：工作流的停用状态按这个路径记，两边必须算出同一个键。
func workflowPathArg(path string) (string, error) {
	if domain.WorkflowPathProblem(path) != "" {
		return "", domain.Validation("workflow.path 必须是仓库内的 .yml / .yaml 相对路径")
	}
	return domain.NormalizeWorkflowPath(path), nil
}

// checkEvent：_event——归一化事件落库前的形状与大小检查。
func checkEvent(v any) (*py.OD, error) {
	ev, ok := v.(*py.OD)
	if !ok || ev == nil {
		return nil, domain.Validation("event 必须是对象")
	}
	if raw, _ := ev.Get("raw"); raw != nil {
		rawOD, ok := raw.(*py.OD)
		if !ok || rawOD == nil {
			return nil, domain.Validation("event.raw 必须是对象")
		}
		text, err := jsonText(rawOD)
		if err != nil {
			return nil, err
		}
		if len(text) > MaxRawEventBytes {
			return nil, domain.Validation(fmt.Sprintf("event.raw 超过 %d 字节", MaxRawEventBytes))
		}
	}
	if name, _ := ev.Get("name"); !isEventName(name) {
		return nil, domain.Validation("event.name 必须是 " + pyListRepr(sortedEventNames()) + " 之一")
	}
	delivery, _ := ev.Get("delivery_id")
	if d, ok := delivery.(string); !ok || d == "" || len([]rune(d)) > maxDeliveryChars || strings.ContainsFunc(d, py.IsSpace) {
		return nil, domain.Validation("event.delivery_id 必须是 1-200 字符的非空标识（同一投递重发时保持不变）")
	}
	return ev, nil
}

func isEventName(v any) bool {
	s, ok := v.(string)
	return ok && EventNames[s]
}

func sortedEventNames() []string {
	names := make([]string, 0, len(EventNames))
	for name := range EventNames {
		names = append(names, name)
	}
	sort.Strings(names)
	return names
}

// pyListRepr：Python 的 str(list)——元素都是不含引号的字符串时与 repr 相同。
func pyListRepr(items []string) string {
	return "['" + strings.Join(items, "', '") + "']"
}

// needsApproval：_needs_approval——fork PR / 首次贡献者 / 没有写权限的 PR：代码不可信，等人放行。
//
// 对应 GitHub 的 action_required——不建任务，run 停在 action_required。write_access 没给（未知）也算没有：
// 拿不准就多等一次人。只对 pull_request 看——push / dispatch 本身就要求写权限。
func needsApproval(ev *py.OD) *string {
	if fork, _ := ev.Get("fork"); fork == true {
		return py.Strp("fork_pull_request")
	}
	if first, _ := ev.Get("first_contribution"); first == true {
		return py.Strp("first_contribution")
	}
	if name, _ := ev.Get("name"); name == "pull_request" {
		if access, _ := ev.Get("write_access"); access != true {
			return py.Strp("write_access_not_granted")
		}
	}
	return nil
}

// uuidArg：_uuid——uuid.UUID(str(value)) 的字符串形式；写法不合法是 422。
func uuidArg(value, name string) (control.UUID, error) {
	id, err := control.ParseUUID(value)
	if err != nil {
		return control.UUID{}, domain.Validation(name + " 必须是 UUID: " + py.ReprStr(value))
	}
	return id, nil
}

// ParseUUIDArg：uuidArg 给接口层用的版本——路径上的 run 编号在开会话之前先校验一遍：会话一开就要占
// 一个连接，编号写法不对时不用连库就回 422（查库的那几个函数里照旧再校验）。
func ParseUUIDArg(value, name string) (control.UUID, error) {
	return uuidArg(value, name)
}

// truncateRunes：s[:n]——按码点截。
func truncateRunes(s string, n int) string {
	if len(s) <= n {
		return s
	}
	runes := []rune(s)
	if len(runes) <= n {
		return s
	}
	return string(runes[:n])
}

func deref(p *string) string {
	if p == nil {
		return ""
	}
	return *p
}

// eventText：str(event.get(key) or "")——假值给空串，其余 str()。
func eventText(ev *py.OD, keys ...string) string {
	for _, key := range keys {
		v, _ := ev.Get(key)
		if truthyJSON(v) {
			return py.Str(v)
		}
	}
	return ""
}

// tenantForNamedRepo：_tenant_for_named_repo——按仓库名建 run 时这个仓库归哪个租户（规则见 CreateRun 的说明）。
//
// registered：登记了这个仓库的租户（空 = 还没登记过）。given / fallback 是调用方给的 tenant_id 与配置的
// 默认租户（nil = 没给 / 没配），都是规范写法的 UUID。返回之后 run 用的租户——调用方据此挑出已有的登记，
// 没有才登记。
func tenantForNamedRepo(registered []string, given, fallback *string, fullName string) (string, error) {
	if given != nil {
		if len(registered) > 0 && !containsString(registered, *given) {
			return "", domain.Validation("仓库 " + fullName + " 不属于该租户")
		}
		return *given, nil
	}
	if len(registered) == 0 {
		if fallback == nil {
			return "", domain.Validation("按仓库名建 run 必须给 tenant_id（或配置默认租户）")
		}
		return *fallback, nil
	}
	if fallback != nil && containsString(registered, *fallback) {
		return *fallback, nil
	}
	if len(registered) == 1 {
		return registered[0], nil
	}
	return "", domain.Validation("仓库 " + fullName + " 登记在多个租户下，建 run 必须指明 tenant_id")
}

// CreateRun：create_run——建一个 run。返回 (是否新建, 备注, run)。备注：duplicate / 不触发的原因 / nil。
//
// 幂等：同一 (租户, delivery_id, workflow 路径) 只建一个——重投返回已有 run（created=false, reason="duplicate"）。
// `on` 不匹配的事件不建任何东西（created=false, run=nil）。工作流被停用（见 repos.WorkflowState）时同样
// 不建任何东西，reason="workflow_disabled"；仓库被停用或已到期（见 repos.RepoState）也是，
// reason="repository_inactive"。workflow 写法不在子集内 → 照样建 run，但以 startup_failure 结案并写明原因。
//
// 租户（仓库归哪个租户，构建就归哪个租户）：
//   - 按 repo_id 建 run：用仓库自己的租户；调用方给了 tenant_id 就必须与仓库的一致（否则 422）；
//   - 按仓库名建 run、调用方给了 tenant_id：这个仓库已经登记过时，它必须登记在该租户下（否则
//     422）；没登记过就在该租户下登记；
//   - 按仓库名建 run、没给 tenant_id（接入层就是如此——事件里只有「托管平台 + 仓库名」）：
//     默认租户（DefaultTenantID）登记了这个仓库就归默认租户；否则只有一家租户登记了它时归那
//     一家；登记在多家租户下时分不清归谁，422；哪家都没登记时在默认租户下登记，没有默认租户
//     则 422。
func (s *Service) CreateRun(ctx context.Context, tx pgx.Tx, in CreateRunInput) (bool, *string, *py.OD, error) {
	var (
		tid   control.UUID
		given *string // 调用方给了的 tenant_id（规范写法）
		err   error
	)
	if in.TenantID != nil {
		id, err := uuidArg(py.Str(in.TenantID), "tenant_id")
		if err != nil {
			return false, nil, nil, err
		}
		tid, given = id, py.Strp(id.String())
	}
	ev, err := checkEvent(in.Event)
	if err != nil {
		return false, nil, nil, err
	}
	path, err := workflowPathArg(in.WorkflowPath)
	if err != nil {
		return false, nil, nil, err
	}
	if (in.RepoID == nil) == (in.Repo == nil) {
		return false, nil, nil, domain.Validation("repo 与 repo_id 必须且只能给一个")
	}
	var repo *registry.Repository
	if in.RepoID != nil {
		found, err := s.repo().GetRepository(ctx, tx, *in.RepoID)
		if err != nil {
			return false, nil, nil, err
		}
		// 构建归仓库所在的租户：给了 tenant_id 时必须与仓库的一致
		if given != nil && found.TenantID != *given {
			return false, nil, nil, domain.Validation("repo_id 不属于该租户: " + *in.RepoID)
		}
		if tid, err = control.ParseUUID(found.TenantID); err != nil {
			return false, nil, nil, err
		}
		repo = found
	} else {
		provider, err := repoField(in.Repo, "provider")
		if err != nil {
			return false, nil, nil, err
		}
		fullName, err := repoField(in.Repo, "full_name")
		if err != nil {
			return false, nil, nil, err
		}
		// 这个仓库已经登记过时，构建挂在它已有的那一行上（接入层按「托管平台 + 仓库名」建构建，
		// 不带租户）；没登记过才登记
		known, err := registry.RepositoriesNamed(ctx, tx, provider, fullName)
		if err != nil {
			return false, nil, nil, err
		}
		registered := make([]string, 0, len(known))
		for _, row := range known {
			registered = append(registered, row.TenantID)
		}
		var fallback *string
		if py.Truthy(in.DefaultTenantID) {
			id, err := uuidArg(py.Str(in.DefaultTenantID), "default_tenant_id")
			if err != nil {
				return false, nil, nil, err
			}
			fallback = py.Strp(id.String())
		}
		resolved, err := tenantForNamedRepo(registered, given, fallback, fullName)
		if err != nil {
			return false, nil, nil, err
		}
		if tid, err = control.ParseUUID(resolved); err != nil {
			return false, nil, nil, err
		}
		for i := range known {
			if known[i].TenantID == resolved {
				repo = &known[i]
				break
			}
		}
		if repo == nil {
			if repo, err = s.repo().UpsertRepository(ctx, tx, resolved, provider, fullName, in.Actor); err != nil {
				return false, nil, nil, err
			}
		}
	}
	delivery, _ := ev.Get("delivery_id")
	deliveryID, _ := delivery.(string) // checkEvent 已保证是非空字符串
	existing, err := byDelivery(ctx, tx, tid, deliveryID, path)
	if err != nil {
		return false, nil, nil, err
	}
	if existing != nil {
		out, err := s.withJobs(ctx, tx, existing)
		return false, py.Strp("duplicate"), out, err
	}
	// 工作流被停用：事件不再触发它（同 on: 不匹配，不建任何东西）。重投的投递在上面已经回到
	// 原来的 run，所以停用之前建出来的 run 不受影响
	if state, err := s.repos().WorkflowState(ctx, tx, repo.RepoID, path); err != nil {
		return false, nil, nil, err
	} else if state != domain.WorkflowActive {
		return false, py.Strp("workflow_disabled"), nil, nil
	}
	// 仓库被停用、或接入已到期：事件不再为它建 run。按仓库密钥的投递在接入层就被拒了（403），
	// 这里管的是另外两条路——用实例级密钥的投递（接入层不查仓库状态）、接入层对账补建的事件。
	// 重投的投递在上面已经回到原来的 run，所以停用之前建出来的 run 不受影响
	// （重新运行、看结果照旧，见各入口自己的检查）
	if state, err := s.repos().RepoState(ctx, tx, repo.RepoID); err != nil {
		return false, nil, nil, err
	} else if state != "active" {
		return false, py.Strp("repository_inactive"), nil, nil
	}

	// 编译与触发判定在拿锁之前做——不触发的事件不建 run（仓库登记是幂等的，留着无害）
	var (
		startupError *string
		compiled     *Workflow
		triggered    bool
		reason       *string
		compileErr   error
	)
	// 被调用的工作流到这次构建的仓库登记的那个平台上去取
	compiled, compileErr = s.compileRunWorkflow(ctx, in.WorkflowContent, ev, repo.FullName, repo.Provider)
	if compileErr == nil {
		triggered, reason, compileErr = MatchEvent(compiled.On, FromJSON(ev).(*Dict))
	}
	if compileErr != nil {
		// 只有 WorkflowError 落成 startup_failure；别的错误原样上抛
		var we *WorkflowError
		if !errors.As(compileErr, &we) {
			return false, nil, nil, compileErr
		}
		startupError, triggered, reason = py.Strp(we.Msg), true, nil
	}
	if !triggered {
		return false, reason, nil, nil
	}
	var approvalWhy *string
	if startupError == nil {
		approvalWhy = needsApproval(ev)
	}

	repoID, err := control.ParseUUID(repo.RepoID)
	if err != nil {
		return false, nil, nil, err
	}
	if err = exec(ctx, tx, lockNumberStmt, map[string]any{"repo_id": repo.RepoID}); err != nil {
		return false, nil, nil, err
	}
	// 同仓库的创建被上面的咨询锁串行化：拿到锁时赢家已提交，再查一次重投就不必靠唯一索引兜底
	if existing, err = byDelivery(ctx, tx, tid, deliveryID, path); err != nil {
		return false, nil, nil, err
	}
	if existing != nil {
		out, err := s.withJobs(ctx, tx, existing)
		return false, py.Strp("duplicate"), out, err
	}
	runID, err := control.NewUUID4()
	if err != nil {
		return false, nil, nil, err
	}
	number, err := nextNumber(ctx, tx, repoID)
	if err != nil {
		return false, nil, nil, err
	}
	nameValue, _ := ev.Get("name")
	eventName := py.Str(nameValue)
	eventJSON, err := jsonText(ev)
	if err != nil {
		return false, nil, nil, err
	}
	var workflowName any
	if compiled != nil {
		workflowName = compiled.Name
	}
	headSHA := eventText(ev, "head_sha")
	headRef := eventText(ev, "head_ref", "ref")
	baseRef, _ := ev.Get("base_ref")
	displayTitle, _ := ev.Get("display_title")
	// 并发组在这里求值：组名里可以引用 github.run_number / github.run_id，要等编号分配之后
	var (
		group  *string
		cancel bool
	)
	if startupError == nil {
		// 组名 / cancel-in-progress 里能引用 github.* 与 inputs.*：上下文与 run 行读到的是同一组键
		contextRun := &runRow{
			runID: runID, tenantID: tid, repoID: repoID, runNumber: number, runAttempt: 1,
			provider: repo.Provider, deliveryID: deliveryID, eventName: eventName, event: ev,
			workflowPath: path, headSHA: headSHA, headRef: headRef,
			status: "queued", createdBy: in.Actor, repoFullName: py.Strp(repo.FullName),
		}
		if name, ok := workflowName.(string); ok {
			contextRun.workflowName = &name
		}
		github, err := githubContext(contextRun)
		if err != nil {
			return false, nil, nil, err
		}
		// vars 取触发构建的仓库的变量（仓库变量在 run 的整个生命周期里都可能改，建 run 时读一次）
		repoVariables, err := s.repoVariables(ctx, tx, repoID.String())
		if err != nil {
			return false, nil, nil, err
		}
		name, flag, err := ConcurrencySettings(compiled.Concurrency, github, inputsOf(contextRun), varsDict(repoVariables))
		if err != nil {
			// 只有 WorkflowError 落成 startup_failure（与编译错误同一道处理）；别的错误原样上抛
			var we *WorkflowError
			if !errors.As(err, &we) {
				return false, nil, nil, err
			}
			startupError, approvalWhy = py.Strp(we.Msg), nil
		} else if compiled.Concurrency != nil {
			group, cancel = py.Strp(name), flag
		}
	}
	// 排队方式按 workflow 里的写法存；没有并发组的 run 一律是 single
	queue := "single"
	if compiled != nil && compiled.Concurrency != nil {
		queue = compiled.Concurrency.Queue
	}
	values, err := insertRunStmt.Args(map[string]any{
		"run_id": runID, "tenant_id": tid, "repo_id": repoID, "run_number": number,
		"provider": repo.Provider, "delivery_id": deliveryID, "event_name": eventName,
		"event": eventJSON, "workflow_path": path, "workflow_name": workflowName,
		"head_sha": headSHA, "head_ref": headRef, "base_ref": baseRef,
		"display_title": displayTitle, "status": "queued", "created_by": in.Actor,
		"concurrency_group": group, "concurrency_cancel_in_progress": cancel,
		"concurrency_queue": queue,
	})
	if err != nil {
		return false, nil, nil, err
	}
	// SAVEPOINT：并发重投撞 (租户, 投递, 路径) 唯一索引时只回滚这一段，外层还能回去查已有的 run
	err = control.InSavepoint(ctx, tx, func(sp pgx.Tx) error {
		if _, err := sp.Exec(ctx, insertRunStmt.SQL, values...); err != nil {
			return err
		}
		// 第 1 次尝试的发起人：事件里另有发起人时（重新触发产生的构建）是那位，否则是 actor。
		// 之后重新运行只改事件上的 triggering_actor，这一次是谁发起的要从这里才看得出
		firstBy, _ := ev.Get("triggering_actor")
		if name, ok := firstBy.(string); !ok || name == "" {
			firstBy = in.Actor
		}
		if err := exec(ctx, sp, insertAttemptStmt, map[string]any{
			"run_id": runID, "attempt": int64(1), "created_by": firstBy,
		}); err != nil {
			return err
		}
		jobs := 0
		if compiled != nil {
			jobs = len(compiled.Jobs)
		}
		payload := py.NewOD(
			"repo_id", repo.RepoID,
			"run_number", number,
			"event_name", eventName,
			"delivery_id", deliveryID,
			"workflow_path", path,
			"head_sha", truncateRunes(headSHA, headSHAClipForAudit),
			"jobs", jobs,
		)
		if approvalWhy != nil {
			payload.Set("approval_required", *approvalWhy)
		}
		if group != nil {
			payload.Set("concurrency_group", *group)
		}
		// 触发了但某条过滤没法判（拿不到变更文件 / cron 未求值）：记下来备查
		if startupError == nil && reason != nil && *reason != "" {
			payload.Set("trigger_note", *reason)
		}
		if _, err := audit.RecordRun(ctx, sp, runID.String(), audit.Entry{
			Type: cifeature.RunCreated, Actor: in.Actor, Payload: payload,
		}); err != nil {
			return err
		}
		run, err := lockRun(ctx, sp, runID)
		if err != nil {
			return err
		}
		if run == nil {
			return &py.InternalError{Kind: "AssertionError", Msg: "上面刚插入的行读不回来"}
		}
		if startupError != nil {
			return s.closeRun(ctx, sp, run, "startup_failure", startupError)
		}
		if err := insertJobs(ctx, sp, run, compiled); err != nil {
			return err
		}
		if approvalWhy != nil {
			return setStatus(ctx, sp, runID, "action_required")
		}
		// 进并发组：组空着就开始，组忙就排队（或按写法取消别的 / 取消自己）
		_, err = s.arrive(ctx, sp, run)
		return err
	})
	if err != nil {
		if !control.IsIntegrityError(err) {
			return false, nil, nil, err
		}
		existing, lookupErr := byDelivery(ctx, tx, tid, deliveryID, path)
		if lookupErr != nil {
			return false, nil, nil, lookupErr
		}
		if existing == nil {
			return false, nil, nil, err
		}
		out, err := s.withJobs(ctx, tx, existing)
		return false, py.Strp("duplicate"), out, err
	}
	final, err := getRun(ctx, tx, runID)
	if err != nil {
		return false, nil, nil, err
	}
	if final == nil {
		return false, nil, nil, &py.InternalError{Kind: "AssertionError", Msg: "刚建的 run 读不回来"}
	}
	note := approvalWhy
	if startupError != nil {
		note = py.Strp("startup_failure")
	}
	out, err := s.withJobs(ctx, tx, final)
	return true, note, out, err
}

// repoField：repo["key"]——没有这个键是 KeyError（不接住）。
func repoField(repo any, key string) (string, error) {
	od, ok := repo.(*py.OD)
	if !ok || od == nil {
		return "", &py.InternalError{Kind: "TypeError", Msg: "repo 必须是对象"}
	}
	v, ok := od.Get(key)
	if !ok {
		return "", &py.InternalError{Kind: "KeyError", Msg: py.ReprStr(key)}
	}
	return py.Str(v), nil
}

// insertJobs：_insert_jobs——按展示顺序落作业行（job_id 现生成）。
// 展示顺序 = 工作流文件里的顺序（被依赖的作业排在前面，见 OrderedJobs）；按 position 处理作业的循环
// （跳过传播等）拿到的仍是合法的拓扑序。
func insertJobs(ctx context.Context, tx pgx.Tx, run *runRow, compiled *Workflow) error {
	for position, job := range OrderedJobs(compiled.Jobs) {
		if err := insertJob(ctx, tx, run, job, int64(position)); err != nil {
			return err
		}
	}
	return nil
}

// insertJob：_insert_job——插一行作业，属于 run 当前的尝试（建 run 时是第 1 次，重新运行时是新的那一次）。
func insertJob(ctx context.Context, tx pgx.Tx, run *runRow, job *Job, position int64) error {
	jobID, err := control.NewUUID4()
	if err != nil {
		return err
	}
	specText, err := DumpsJSON(job.ToDict())
	if err != nil {
		return err
	}
	needsText, err := py.DumpsSeps(strsToAny(job.Needs), py.SpacedJSON)
	if err != nil {
		return err
	}
	return exec(ctx, tx, insertJobStmt, map[string]any{
		"job_id": jobID, "run_id": run.runID, "tenant_id": run.tenantID, "key": job.Key,
		"name": job.Name, "spec": specText, "needs": needsText, "position": position,
		"attempt": attemptNumberOf(run),
	})
}

// attemptNumberOf：run.get("run_attempt") or 1——run 当前的尝试号（内存里造的 run 行可能没带：按第 1 次算）。
func attemptNumberOf(run *runRow) int64 {
	if run.runAttempt == 0 {
		return 1
	}
	return run.runAttempt
}

// ─────────────────────────────────────────────────────────────
// 推进（幂等）
// ─────────────────────────────────────────────────────────────

// eventOf：run["event"] if isinstance(run["event"], dict) else {}
func eventOf(run *runRow) *py.OD {
	if od, ok := run.event.(*py.OD); ok {
		return od
	}
	return py.NewOD()
}

// githubContext：_github——job 级 if 与 Runner 共用的 `github` 上下文（能给的键对齐 Actions，给不了的宁缺）。
func githubContext(run *runRow) (*Dict, error) {
	event := eventOf(run)
	ref := eventText(event, "ref")
	raw, _ := event.Get("raw")
	eventValue, err := syntheticEvent(event)
	if err != nil {
		return nil, err
	}
	if rawOD, ok := raw.(*py.OD); ok && rawOD != nil {
		eventValue = FromJSON(rawOD).(*Dict)
	}
	owner := run.repoFullName
	ownerText := ""
	if owner != nil {
		ownerText, _, _ = strings.Cut(*owner, "/")
	}
	// actor / triggering_actor 是用户名（GitHub：string）；事件没带就都是 null
	actor, _ := event.Get("actor")
	if !truthyJSON(actor) {
		actor = nil
	}
	// 重新运行时 actor 保持最初触发构建的人（同 GitHub：运行沿用 actor 的权限），发起重新运行的人另记在
	// triggering_actor；事件没带 triggering_actor 时两者相同
	triggering, _ := event.Get("triggering_actor")
	if !truthyJSON(triggering) {
		triggering = actor
	}
	workflow := run.workflowPath
	if run.workflowName != nil && *run.workflowName != "" {
		workflow = *run.workflowName
	}
	headRef, _ := event.Get("head_ref")
	baseRef, _ := event.Get("base_ref")
	sha := run.headSHA
	refType := "branch"
	if strings.HasPrefix(ref, "refs/tags/") {
		refType = "tag"
	}
	var repository any
	if run.repoFullName != nil {
		repository = *run.repoFullName
	}
	return newDict(
		"event_name", run.eventName,
		"event", eventValue,
		"sha", eventText(event, "head_sha"),
		"ref", ref,
		"ref_name", ShortRef(ref),
		"ref_type", refType,
		"repository", repository,
		"repository_owner", ownerText,
		"workflow", workflow,
		"workflow_ref", run.workflowPath,
		"workflow_sha", sha,
		"run_id", run.runID.String(),
		"run_number", big.NewInt(run.runNumber),
		"run_attempt", big.NewInt(run.runAttempt),
		"actor", FromJSON(actor),
		"triggering_actor", FromJSON(triggering),
		"head_ref", FromJSON(headRef),
		"base_ref", FromJSON(baseRef),
	), nil
}

// syntheticEvent：_synthetic_event——接入层没送原始载荷时，按归一化字段拼一个最小的事件载荷
// （github.event.* 常用的键）。
func syntheticEvent(event *py.OD) (*Dict, error) {
	action, _ := event.Get("action")
	name, _ := event.Get("name")
	if name == "pull_request" {
		number, _ := event.Get("pull_number")
		sha, _ := event.Get("head_sha")
		headRef, _ := event.Get("head_ref")
		baseRef, _ := event.Get("base_ref")
		return newDict(
			"action", FromJSON(action),
			"pull_request", newDict(
				"number", FromJSON(number),
				"head", newDict("sha", FromJSON(sha), "ref", FromJSON(headRef)),
				"base", newDict("ref", FromJSON(baseRef)),
			),
		), nil
	}
	out := newDict("action", FromJSON(action))
	if name == "push" {
		ref, _ := event.Get("ref")
		after, _ := event.Get("head_sha")
		actor, _ := event.Get("actor")
		if err := out.Set("ref", FromJSON(ref)); err != nil {
			return nil, err
		}
		if err := out.Set("after", FromJSON(after)); err != nil {
			return nil, err
		}
		if truthyJSON(actor) {
			if err := out.Set("pusher", newDict("login", FromJSON(actor))); err != nil {
				return nil, err
			}
		}
	}
	return out, nil
}

// inputsOf：_inputs——事件的 inputs（不是对象就是空字典）。
func inputsOf(run *runRow) *Dict {
	inputs, _ := eventOf(run).Get("inputs")
	if d := modelDict(inputs); d != nil {
		return d
	}
	return NewDict()
}

// spec：Job.from_dict(job["spec"])——解析一次，之后复用（spec 是自己写进去的，形状稳定）。
func (j *jobRow) jobSpec() (*Job, error) {
	if j.parsed == nil {
		d, _ := FromJSON(j.spec).(*Dict)
		if d == nil {
			return nil, typeErr("Job.from_dict() 的实参必须是对象")
		}
		parsed, err := JobFromDict(d)
		if err != nil {
			return nil, err
		}
		j.parsed = parsed
	}
	return j.parsed, nil
}

// downstreamResult：_need_result——作业结论 → 下游眼里的结果（`needs.<job>.result` 与 run 结论都按它算）。
//
// 作业级 continue-on-error 的作业失败了，自己照样记 failure（页面上标红），但对下游呈现 success：
// 依赖它的作业照跑、run 不因此失败——GitHub 的规矩（actions/runner#1251 的实测记录）。
func downstreamResult(j *jobRow) (string, error) {
	conclusion := "skipped"
	if j.conclusion != nil {
		conclusion = py.Str(*j.conclusion)
	}
	if conclusion == "failure" || conclusion == "timed_out" {
		spec, err := j.jobSpec()
		if err != nil {
			return "", err
		}
		if spec.ContinueOnError {
			return "success", nil
		}
	}
	return conclusion, nil
}

// needsContextOf：_needs_context——已完成的作业按 key 聚合（矩阵行全部到齐），交给 NeedsContext。
func needsContextOf(jobs []*jobRow) (*Dict, error) {
	keyed := NewDict()
	for _, j := range jobs {
		if j.status != "completed" {
			continue
		}
		conclusion, err := downstreamResult(j)
		if err != nil {
			return nil, err
		}
		row := newDict("conclusion", conclusion, "outputs", FromJSON(outputsOrEmpty(j.outputs)))
		rows, ok := keyed.Get(j.key).(*List)
		if !ok {
			if err := keyed.Set(j.key, &List{Items: []any{row}}); err != nil {
				return nil, err
			}
			continue
		}
		rows.Items = append(rows.Items, row)
	}
	return NeedsContext(keyed)
}

// runConclusion：_run_conclusion——failure > cancelled > timed_out > success > skipped。
func runConclusion(conclusions []string) string {
	for _, candidate := range []string{"failure", "cancelled", "timed_out", "success"} {
		if slices.Contains(conclusions, candidate) {
			return candidate
		}
	}
	return "skipped"
}

// bounded：_bounded——作业结果文件的入库副本：注解先按不可信输入整理；太大就先去掉注解，还大就只留结论。
func bounded(result *py.OD) (any, error) {
	if result == nil {
		return nil, nil
	}
	result = tidyAnnotations(result)
	text, err := jsonText(result)
	if err != nil {
		return nil, err
	}
	if len(text) <= MaxResultBytes {
		return result, nil
	}
	// 太大：先去掉全部注解（去掉的条数计入丢弃数）
	gone := 0
	if items, ok := odGet(result, "annotations").([]any); ok {
		gone = len(items)
	}
	wasDropped := big.NewInt(0)
	if n, ok := annotationBig(odGet(result, "annotations_dropped")); ok && n.Sign() > 0 {
		wasDropped = n
	}
	rest := odWithout(result, annotationKeys)
	if gone > 0 {
		rest.Set("annotations_dropped", json.Number(new(big.Int).Add(big.NewInt(int64(gone)), wasDropped).String()))
	}
	if text, err = jsonText(rest); err != nil {
		return nil, err
	}
	if len(text) > MaxResultBytes {
		return py.NewOD("conclusion", odGet(rest, "conclusion"), "truncated", true), nil
	}
	return rest, nil
}

// jobOutcome：_job_outcome——任务终态 → 作业结论：(conclusion, 结果副本, outputs, error)。
//
// conclusionOnly 给调用方已知语义的场合（取消）：不看任务错误文本，直接按给定结论结案。
func (s *Service) jobOutcome(j *jobRow, conclusionOnly *string) (string, any, *py.OD, *string, error) {
	if conclusionOnly != nil {
		errText := truncateRunes(deref(j.taskError), MaxErrorChars)
		if errText == "" {
			errText = CancelReason
		}
		return *conclusionOnly, nil, py.NewOD(), &errText, nil
	}
	spec, err := j.jobSpec()
	if err != nil {
		return "", nil, nil, nil, err
	}
	if j.taskStatus != nil && *j.taskStatus == "completed" {
		summary := py.NewOD()
		if od, ok := j.taskResult.(*py.OD); ok && od != nil {
			summary = od
		}
		result, _ := summary.Get("result")
		resultDict, _ := result.(*py.OD)
		conclusion := "failure"
		if c, ok := conclusionOf(resultDict).(string); ok && slices.Contains(JobConclusion, c) {
			conclusion = c
		} else if success, _ := summary.Get("success"); success == true {
			conclusion = "success"
		}
		// 只留作业声明过的 outputs
		outputs := py.NewOD()
		if raw, ok := odGet(resultDict, "outputs").(*py.OD); ok && raw != nil {
			for _, k := range raw.Keys {
				if spec.Outputs.Has(k) {
					outputs.Set(k, raw.Vals[k])
				}
			}
		}
		boundedResult, err := bounded(resultDict)
		if err != nil {
			return "", nil, nil, nil, err
		}
		return conclusion, boundedResult, outputs, nil, nil
	}
	errText := truncateRunes(deref(j.taskError), MaxErrorChars)
	if j.taskCancelRequestedAt != nil {
		// 任务是被请求取消之后才终结的（工位执行完收尾步骤上报，或工位失联后被收回）：按取消结案
		if errText == "" {
			errText = CancelReason
		}
		return "cancelled", nil, py.NewOD(), &errText, nil
	}
	// lease 的两种写法：过截止后失败是「<原因> (deadline_exceeded)」（后缀），租约过期是前缀
	switch {
	case strings.Contains(errText, "deadline_exceeded"):
		return "timed_out", nil, py.NewOD(), &errText, nil
	case errText == CancelReason || errText == FailFastReason:
		// 被请求取消之后终结的、矩阵 fail-fast 取消的：都按取消结案
		return "cancelled", nil, py.NewOD(), &errText, nil
	}
	return "failure", nil, py.NewOD(), &errText, nil
}

// conclusionOf：result.get("conclusion") if result else None——空字典也是假值。
func conclusionOf(result *py.OD) any {
	if result == nil || len(result.Keys) == 0 {
		return nil
	}
	c, _ := result.Get("conclusion")
	return c
}

// odGet：d.get(key)——d 是 nil（None）时就是 None。
func odGet(od *py.OD, key string) any {
	if od == nil {
		return nil
	}
	v, _ := od.Get(key)
	return v
}

// finishJob：_finish_job——给作业定论并记审计。结论取 j.conclusion——调用方先把它写进 j 再调这里。
func (s *Service) finishJob(ctx context.Context, tx pgx.Tx, run *runRow, j *jobRow,
	result, outputs any, errText *string) error {
	conclusion := strOrNull(j.conclusion)
	resultText, err := jsonText(result)
	if err != nil {
		return err
	}
	outputsText, err := jsonText(outputsOrEmpty(outputs))
	if err != nil {
		return err
	}
	if err = exec(ctx, tx, finishJobStmt, map[string]any{
		"job_id": j.jobID, "conclusion": conclusion, "result": resultText, "outputs": outputsText,
		"error": errText,
	}); err != nil {
		return err
	}
	eventType := cifeature.RunJobCompleted
	if c, ok := conclusion.(string); ok && c == "skipped" {
		eventType = cifeature.RunJobSkipped
	}
	payload := py.NewOD("job", j.name, "key", j.key, "conclusion", conclusion, "task_id", taskIDOrNull(j),
		"attempt", attemptOf(j))
	if errText != nil && *errText != "" {
		payload.Set("error", *errText)
	}
	_, err = s.recordRun(ctx, tx, run.runID.String(), audit.Entry{
		Type: eventType, Actor: "control", Payload: payload,
	})
	return err
}

// closeRun：_close_run——run 收尾。
func (s *Service) closeRun(ctx context.Context, tx pgx.Tx, run *runRow, conclusion string, errText *string) error {
	if err := exec(ctx, tx, finishRunStmt, map[string]any{
		"run_id": run.runID, "conclusion": conclusion, "error": errText,
	}); err != nil {
		return err
	}
	// 最新一次尝试到此结束：结论与起止时间抄到它的记录上（重新运行之后 runs 行会被重开）
	if err := exec(ctx, tx, closeAttemptStmt, map[string]any{
		"run_id": run.runID, "conclusion": conclusion, "error": errText,
	}); err != nil {
		return err
	}
	payload := py.NewOD("conclusion", conclusion, "attempt", attemptNumberOf(run))
	if errText != nil && *errText != "" {
		payload.Set("error", *errText)
	}
	_, err := s.recordRun(ctx, tx, run.runID.String(), audit.Entry{
		Type: cifeature.RunCompleted, Actor: "control", Payload: payload,
	})
	return err
}

// schedule：_schedule——一个作业 → 一条 ci.actions 任务。
//
// 隔离要求取仓库的「最低隔离级别」（多仓接入里管理员可按仓库调低，缺省 strong）；需要人工放行的运行
// （fork 来源 / 无写权限）不受它影响，仍一律 strong。
//
// 凭证只给仓库密钥：作业里引用到的 `secrets.<名字>`（PROTOCOL §3.10 的 repo:<仓库 id>:<名字> 标签）逐个列进
// 授权范围，认领时照常发授权、Runner 在作业开始前换齐；需要人工放行的运行一个都不给——同 GitHub，fork 上的
// 构建拿不到仓库的密钥。别的凭证一律不给。
//
// needed 是 run 里全部已结束作业的结果（needsContextOf 的输出）：写进载荷的是这个作业自己的 needs 上下文
// （JobNeeds——由作业级 uses 展开出来的作业只含它在被调用的工作流内部的依赖）。aliases 是这样的作业的
// 密钥别名（AdmitJob 给的）：它写的是被调用的工作流里的密钥名，授权范围按别名里实际的仓库密钥名给。
//
// environment（deploymentGate 给的，nil 即没有）是作业引用的环境，它的保护规则已经通过。受信任的运行另外
// 拿到这个环境里、作业引用到的环境密钥（PROTOCOL §3.10 的 env:<环境 id>:<名字> 标签；Runner 上它覆盖
// 同名的仓库密钥——同 GitHub，环境密钥优先）与环境变量（写进载荷的 context.vars）。需要人工放行的运行
// 照旧一个密钥都不给，环境变量也不给。
//
// groupID：`runs-on.group` 指定的工位组（advance 核对过它用得上这个仓库）；nil = 没指定。
//
// repoVariables（_advance 读好的仓库变量）写进载荷的 context.vars：它是配置、不保密，
// 需要人工放行的运行也照给（GitHub 只对密钥限制 fork 上的构建）；同名的环境变量优先。nil = 这个仓库没有变量。
func (s *Service) schedule(ctx context.Context, tx pgx.Tx, run *runRow, j *jobRow, spec *Job,
	needed, github, inputs, aliases *Dict, environment *environments.Row, groupID *string,
	repoVariables map[string]string) error {
	runID := run.runID.String()
	// 只有不需要人工放行的运行才算受信任来源，才能用仓库调低后的级别（SubmitEx 要求非 strong 的任务必须带
	// trusted_source）；事件读不出来（不是 dict）时按不可信处理
	event, isDict := run.event.(*py.OD)
	trusted := isDict && event != nil && needsApproval(event) == nil
	level := "strong"
	if trusted {
		var err error
		if level, err = s.minIsolationLevel(ctx, tx, run.repoID.String()); err != nil {
			return err
		}
	}
	// 变量：先抄一份仓库变量；环境里有哪些密钥、有哪些变量只在受信任的运行引用了环境时取
	variables := map[string]string{}
	for name, value := range repoVariables {
		variables[name] = value
	}
	var (
		envVariables = map[string]string{}
		have         = map[string]bool{}
	)
	if environment != nil && trusted {
		var err error
		if have, err = s.envSecretNames(ctx, tx, run.tenantID, environment.EnvID); err != nil {
			return err
		}
		if envVariables, err = s.envVariables(ctx, tx, environment.EnvID); err != nil {
			return err
		}
		for name, value := range envVariables {
			variables[name] = value
		}
	}
	// 先后同字典的更新（对已有的键只改值、新键接在后面）：仓库变量在前，环境变量在后——
	// 同名的以环境变量为准；各组内按名字的字典序（两条 SQL 都是按名字排的；这里是保序的字典）
	vars := NewDict()
	for _, name := range slices.Sorted(maps.Keys(repoVariables)) {
		_ = vars.Set(name, variables[name])
	}
	for _, name := range slices.Sorted(maps.Keys(envVariables)) {
		_ = vars.Set(name, variables[name])
	}
	jobNeeds, err := JobNeeds(spec, needed)
	if err != nil {
		return err
	}
	// 源码包由控制面回调接入层取得：没配接入层时
	// available 为 false，Runner 不必来取。平台一起写进去：控制面取源码包时交给接入层，两个平台上有同名仓库时
	// 不用接入层按提交号去猜（库里没有这个键的任务照旧不带）
	// 工位名额不够时，同一次建出来的几条任务按工作流顺序被认领（与 GitHub 相同：矩阵作业按顺序开跑），
	// 不靠任务行在库里的物理位置
	position := j.position
	payload, err := BuildTaskPayloadWith(spec, github, jobNeeds, inputs, &PayloadExtras{
		Source:        JobSourceFor(github, s.ingressConfigured(), run.provider),
		Position:      &position,
		SecretAliases: aliases,
		Variables:     vars,
	})
	if err != nil {
		return err
	}
	// 任务 payload 存的是 json.dumps 的文本；形状换成 JSON 那一套再交给调度器（它自己再 dumps 一遍）
	payloadText, err := DumpsJSON(payload)
	if err != nil {
		return err
	}
	shape, err := py.DecodeJSONOrdered([]byte(payloadText))
	if err != nil {
		return err
	}
	timeout := time.Duration(spec.TimeoutSec.Int64()) * time.Second
	deadline := s.now().UTC().Add(QueueTimeout).Add(timeout).Add(RunGrace)
	createdBy := "run:" + runID
	idempotencyKey := "run:" + runID + ":" + j.jobID.String()
	repoID := run.repoID.String()
	// 授权范围：仓库密钥；引用了环境的受信任的运行另外有环境里存着的同名密钥（别名按它实际的仓库密钥名算）
	names := ReferencedSecretNamesWith(spec, aliases)
	scope := []any{}
	if trusted {
		for _, name := range names {
			scope = append(scope, domain.RepoSecretLabel(repoID, name))
		}
	}
	if environment != nil && trusted {
		for _, name := range names {
			if have[domain.RepoSecretStoredName(name)] {
				scope = append(scope, domain.EnvSecretLabel(environment.EnvID.String(), name))
			}
		}
	}
	// runs-on.group 指定的工位组（advance 核对过它用得上这个仓库）；没指定就是 nil，哪个组的工位都能领
	var workerGroup any
	if groupID != nil {
		workerGroup = *groupID
	}
	taskID, replayed, err := s.submit(ctx, tx, scheduler.SubmitInput{
		TenantID:             run.tenantID.String(),
		Payload:              shape,
		CapabilitiesRequired: spec.Capabilities,
		IsolationRequirement: level,
		TrustedSource:        level != "strong",
		CredentialsScope:     scope,
		MaxAttempts:          JobMaxAttempts,
		DeadlineAt:           &deadline,
		RepoID:               &repoID,
		CreatedBy:            &createdBy,
		IdempotencyKey:       &idempotencyKey,
		AuditExtra:           py.NewOD("run_id", runID, "job", spec.Name),
		WorkerGroupID:        workerGroup,
	})
	if err != nil {
		return err
	}
	taskUUID, err := control.ParseUUID(taskID)
	if err != nil {
		return err
	}
	if err = exec(ctx, tx, scheduleJobStmt, map[string]any{"job_id": j.jobID, "task_id": taskUUID}); err != nil {
		return err
	}
	if err = exec(ctx, tx, touchRunStmt, map[string]any{"run_id": run.runID}); err != nil {
		return err
	}
	j.status = "queued"
	j.taskID = taskUUID
	j.taskStatus = nil
	if run.startedAt == nil {
		// 与 touchRunStmt 同一口径：第一个作业派出去的时刻——run 从这一刻起占着它的并发组
		started := s.now().UTC()
		run.startedAt = &started
	}
	replay := ""
	if replayed {
		replay = " (replay)"
	}
	slog.Info("run " + runID + " job " + spec.Name + " scheduled as task " + taskID + replay)
	return nil
}

// MarkJobStarted：_mark_job_started——工位开始执行一个任务时，它所属的作业记下开始时间（started_at）。
// 认领接口（/v1/runners/claim）领到的任务还不一定开始跑；开始执行以工位调 /start 为准，那一刻才计时，
// 与 GitHub 的 job.started_at 相同。同一个任务重复调 /start 只记第一次。
func (s *Service) MarkJobStarted(ctx context.Context, tx pgx.Tx, taskID string) error {
	id, err := control.ParseUUID(taskID)
	if err != nil {
		return err
	}
	return exec(ctx, tx, jobStartedStmt, map[string]any{"task_id": id})
}

// attemptOf：_attempt_of——这一行作业属于第几次尝试（没带 attempt 的内存行按第 1 次算）。
func attemptOf(j *jobRow) int64 {
	if j.attempt == 0 {
		return 1
	}
	return j.attempt
}

// latest：_latest——每个作业当前的那一行：同一个作业名下尝试号最大的那一行（按展示顺序）。
//
// 重新运行只为重跑的作业插新行，没有重跑的作业沿用上一次尝试的那一行，所以「一个 run 的作业」
// 在推进、跳过、收尾时指的是这些行；上一次尝试留下的旧行不参与判断。
func latest(jobs []*jobRow) []*jobRow {
	sorted := append([]*jobRow(nil), jobs...)
	sort.SliceStable(sorted, func(a, b int) bool { return attemptOf(sorted[a]) < attemptOf(sorted[b]) })
	// (position, job_id) 并列时最后按键的先后排，
	// 所以这里把键的先后记下来
	type jobKey struct{ key, name string }
	newest := map[jobKey]*jobRow{}
	var order []jobKey
	for _, job := range sorted {
		k := jobKey{job.key, job.name}
		if _, seen := newest[k]; !seen {
			order = append(order, k)
		}
		newest[k] = job // 尝试号大的覆盖小的
	}
	out := make([]*jobRow, 0, len(order))
	for _, k := range order {
		out = append(out, newest[k])
	}
	sort.SliceStable(out, func(a, b int) bool {
		if out[a].position != out[b].position {
			return out[a].position < out[b].position
		}
		return bytes.Compare(out[a].jobID.Bytes[:], out[b].jobID.Bytes[:]) < 0
	})
	return out
}

// needsDone：_needs_done——spec 依赖的每个作业 id 都已有结论（矩阵行要全部到齐）。
//
// 矩阵作业展开后一个作业 id 有多行：这个作业 id 下还有没结束的行，就不算到齐——
// 下游拿到的上游输出和结论要由它的全部行算出（同 GitHub 的 needs）。
func needsDone(spec *Job, jobs []*jobRow) bool {
	done := map[string]bool{}
	unfinished := map[string]bool{}
	for _, j := range jobs {
		if j.status == "completed" {
			done[j.key] = true
		} else {
			unfinished[j.key] = true
		}
	}
	for _, need := range spec.Needs {
		if !done[need] || unfinished[need] {
			return false
		}
	}
	return true
}

// advance：_advance——作业结论 → 下游：依赖都齐了的 waiting 作业放行或跳过；全部有结论就收尾。
// 调用方持有 run 行锁。按 position（工作流文件里的顺序，被依赖的作业排在前面）逐个处理：同一轮里刚被跳过的上游，
// 它的结果要能传给紧随其后的下游。
//
// run 被请求取消之后（cancelRequestedAt 非空）：还没开始的作业里，只有写了 always() / cancelled() 条件的会放行
// （收尾作业照常运行）；其余一律记 cancelled——不是 skipped，因为它们是被取消的，不是被条件挡掉的。
//
// 写了 environment 的作业在放行之后、派任务之前先过这个环境的保护规则（deploymentGate）：还在等审查 /
// 计时器的保持 waiting，本轮到此为止；规则判它失败的记 failure。
//
// 返回推进后的 run（副本）：status / startedAt 是这一轮过后的值——调用方据此判断它是否开始占着并发组。
// 只看每个作业当前的那一行（latest）：重新运行之后，上一次尝试留下的旧行都是已结束的，不参与判断。
func (s *Service) advance(ctx context.Context, tx pgx.Tx, run *runRow, jobs []*jobRow) (*runRow, error) {
	if s.hookAdvance != nil {
		return s.hookAdvance(ctx, tx, run, jobs)
	}
	advanced := *run
	run = &advanced
	jobs = latest(jobs)
	github, err := githubContext(run)
	if err != nil {
		return nil, err
	}
	inputs := inputsOf(run)
	cancelling := run.cancelRequestedAt != nil
	groups, err := callerGroups(jobs)
	if err != nil {
		return nil, err
	}
	if !cancelling {
		// 整个 run 都在被取消时，剩下的作业按取消语义处理，不用再管矩阵
		if err := s.matrixFailFast(ctx, tx, run, jobs, groups); err != nil {
			return nil, err
		}
	}
	// max-parallel：同一个矩阵里「已经派出去、还没有结论」的作业数到了上限，后面的先不放行，
	// 等其中有结论了（下一次推进）再按顺序补位
	inflight := map[string]int{}
	for _, j := range jobs {
		if j.status == "queued" {
			inflight[j.key]++
		}
	}
	// 这个仓库的变量：有作业要放行时才读，同一次推进里共用。repoVars 是同一份变量的保序字典（求值用）
	var (
		repoVariables     = map[string]string{}
		repoVars          = NewDict()
		repoVariablesRead bool
	)
	ordered := append([]*jobRow(nil), jobs...)
	sort.SliceStable(ordered, func(a, b int) bool { return ordered[a].position < ordered[b].position })
	for _, j := range ordered {
		if j.status != "waiting" {
			continue
		}
		spec, err := j.jobSpec()
		if err != nil {
			return nil, err
		}
		if !needsDone(spec, jobs) {
			continue
		}
		if outer := OuterCaller(spec); outer != nil {
			// 矩阵调用方的 max-parallel 管的是「同时有几个组合在跑」：一个组合里的被调用的工作流没有全部结束，
			// 它就占着一个名额
			strategy, _ := dGet(outer, "strategy").(*Dict)
			limit, hasLimit := dGet(strategy, "max-parallel").(*big.Int)
			running := int64(combinationsRunning(groups, pyStr(dGet(outer, "key"))))
			if hasLimit && limit.Sign() > 0 && new(big.Int).SetInt64(running).Cmp(limit) >= 0 {
				continue
			}
		} else {
			limit, hasLimit := dGet(spec.Strategy, "max-parallel").(*big.Int)
			if hasLimit && limit.Sign() > 0 && new(big.Int).SetInt64(int64(inflight[j.key])).Cmp(limit) >= 0 {
				continue
			}
		}
		var (
			context      *Dict
			jobInputs    *Dict
			aliases      *Dict
			environment  *environments.Row
			runs         bool
			errText      *string
			deployFailed bool
			ctxErr       error
		)
		if !repoVariablesRead {
			// if / with 里引用的 vars 是仓库变量
			if repoVariables, ctxErr = s.repoVariables(ctx, tx, run.repoID.String()); ctxErr != nil {
				return nil, ctxErr
			}
			repoVars = varsDict(repoVariables)
			repoVariablesRead = true
		}
		if context, ctxErr = needsContextOf(jobs); ctxErr == nil {
			// AdmitJob 只看这个作业声明依赖的作业（GitHub 的 needs.<id> 只有直接依赖）：别的作业的成败不参与
			// 判断，否则旁支作业失败会把不相干的下游跳掉、让 failure() 凭空成立。由作业级 uses 展开出来的作业
			// 另外先看调用方作业的 if（AdmitJob 里做），放行时给出它用的 inputs 上下文与密钥别名
			runs, jobInputs, aliases, ctxErr = AdmitJob(spec, context, github, inputs, cancelling, repoVars)
		}
		if ctxErr != nil {
			// 编译期已校验过，走到这里说明上下文本身有问题
			var we *WorkflowError
			if !errors.As(ctxErr, &we) {
				return nil, ctxErr
			}
			runs, errText = false, py.Strp(we.Msg)
		}
		var groupID *string
		if runs && spec.Group != "" {
			// runs-on.group：组要在库里存在，而且用得上这个仓库。用不上的作业以失败
			// 结束并写明原因——同 GitHub 上作业找不到能用的 runner，这里不让它干等
			gid, why, groupErr := worker_groups.ResolveJobGroup(ctx, tx, run.tenantID.String(), run.repoID.String(), spec.Group)
			if groupErr != nil {
				return nil, groupErr
			}
			if why != "" {
				runs, errText, deployFailed = false, py.Strp("jobs."+spec.Key+".runs-on.group "+why), true
			} else {
				groupID = py.Strp(gid)
			}
		}
		if runs && spec.Environment != nil {
			if cancelling {
				// run 已被请求取消：等保护规则的作业同 GitHub 一样按取消处理，不再去等审查 / 计时器
				runs = false
			} else {
				var reason *string
				runs, environment, reason, ctxErr = s.deploymentGate(ctx, tx, run, j, spec, github, context, jobInputs, repoVars)
				if ctxErr != nil {
					return nil, ctxErr
				}
				if !runs && reason == nil {
					continue // 还在等环境的审查 / 计时器：作业保持 waiting，之后再推进
				}
				errText, deployFailed = reason, true
			}
		}
		if runs {
			dispatch := s.schedule
			if s.hookSchedule != nil {
				dispatch = s.hookSchedule
			}
			if err := dispatch(ctx, tx, run, j, spec, context, github, jobInputs, aliases, environment, groupID, repoVariables); err != nil {
				return nil, err
			}
			inflight[j.key]++
			continue
		}
		// 被取消的作业 error 写原因，与「任务被请求取消后终结」的作业同一个写法
		jobError := errText
		if cancelling && jobError == nil {
			jobError = py.Strp(CancelReason)
		}
		// 规则判它失败的（分支 / 标签不在允许的范围、被拒绝……）记 failure，不是 skipped
		conclusion := "skipped"
		if deployFailed {
			conclusion = "failure"
		} else if cancelling {
			conclusion = "cancelled"
		}
		j.status, j.conclusion, j.errText = "completed", &conclusion, jobError
		if err := s.finishJob(ctx, tx, run, j, nil, nil, jobError); err != nil {
			return nil, err
		}
	}
	for _, j := range jobs {
		if j.status != "completed" {
			return run, nil
		}
	}
	// continue-on-error 的失败不拖累 run（作业自己的结论不变）
	results := make([]string, 0, len(jobs))
	for _, j := range jobs {
		result, err := downstreamResult(j)
		if err != nil {
			return nil, err
		}
		results = append(results, result)
	}
	conclusion := runConclusion(results)
	// error 此时只可能是并发组取消的原因说明（flagLocked 写的）：收尾时原样留在 run 上
	if err := s.closeRun(ctx, tx, run, conclusion, run.errText); err != nil {
		return nil, err
	}
	run.status, run.conclusion = "completed", py.Strp(conclusion)
	return run, nil
}

// matrixFailFast：_matrix_fail_fast——矩阵的 fail-fast（strategy.fail-fast，缺省开）：矩阵里有一个作业失败
// （它自己不是 continue-on-error），同一个矩阵里还没开始的作业记 cancelled，已经派出去的请求取消。
//
// 只管同一个矩阵（同一个作业 id）里的作业；别的作业照常按 needs 的结果决定跑不跑。调用方持有
// run 行与作业行的锁，所以给在跑的任务请求取消时不能等任务行（requestCancelNowait）：
// 行被别的事务占着的，留给下一次推进再试。
//
// 写了矩阵的调用方作业（作业级 uses + strategy）同理：一个组合里的被调用的工作流有作业失败时，同一个
// 调用方的其余组合按它的 fail-fast 取消（groups 见 callerGroups）；这个组合自己的作业不在这里动，
// 照常按 needs 的结果决定跑不跑。groups 为 nil 时现算。
func (s *Service) matrixFailFast(ctx context.Context, tx pgx.Tx, run *runRow, jobs []*jobRow, groups *jobGroups) error {
	failed := map[string]bool{}
	for _, j := range jobs {
		if j.status != "completed" || j.conclusion == nil || (*j.conclusion != "failure" && *j.conclusion != "timed_out") {
			continue
		}
		spec, err := j.jobSpec()
		if err != nil {
			return err
		}
		if pyTruth(dGet(spec.Strategy, "fail-fast")) && !spec.ContinueOnError {
			failed[j.key] = true
		}
	}
	combos := groups
	if combos == nil {
		var err error
		if combos, err = callerGroups(jobs); err != nil {
			return err
		}
	}
	for _, combo := range combos.keys {
		failedCombo, err := combinationFailed(combos.members[combo])
		if err != nil {
			return err
		}
		if !failedCombo {
			continue
		}
		failedBase, _, _ := strings.Cut(combo, "[")
		for _, other := range combos.keys {
			base, _, _ := strings.Cut(other, "[")
			if other == combo || base != failedBase {
				continue
			}
			for _, row := range combos.members[other] {
				failed[row.key] = true
			}
		}
	}
	if len(failed) == 0 {
		return nil
	}
	settled := false
	for _, j := range jobs {
		if !failed[j.key] {
			continue
		}
		switch j.status {
		case "waiting":
			j.status, j.conclusion, j.errText = "completed", py.Strp("cancelled"), py.Strp(FailFastReason)
			if err := s.finishJob(ctx, tx, run, j, nil, nil, j.errText); err != nil {
				return err
			}
		case "queued":
			done, err := s.requestCancelNowait(ctx, tx, j)
			if err != nil {
				return err
			}
			settled = done || settled
		}
	}
	if settled {
		// 没人认领的任务已经当场终结：这里顺手定论，run 不必等到下一轮巡检
		return s.collect(ctx, tx, run, jobs, nil, nil)
	}
	return nil
}

// requestCancelNowait：_request_cancel_nowait——给一条已经派出去的作业任务请求取消。返回这条任务是否当场就到了
// 终态（还没人认领的才会）。
//
// 任务行被别的事务占着时什么都不做、返回 false：调用方持有 run 行锁，不能反过来等任务行。
func (s *Service) requestCancelNowait(ctx context.Context, tx pgx.Tx, j *jobRow) (bool, error) {
	status, busy, err := taskOpenStatus(ctx, tx, j.taskID, true)
	if err != nil {
		return false, err
	}
	if busy || status == nil || domain.IsTerminal(*status) {
		return false, nil // 已经结束的留给它自己的处理事务去定论
	}
	final, err := s.cancelTask(ctx, tx, j.taskID.String(), *status, "control", FailFastReason)
	if err != nil {
		return false, err
	}
	if domain.IsTerminal(final) {
		j.taskStatus, j.taskError = py.Strp(final), py.Strp(FailFastReason)
		return true, nil
	}
	return false, nil
}

// ─────────────────────────────────────────────────────────────
// 并发组（workflow 的 concurrency）
// ─────────────────────────────────────────────────────────────

// flagLocked：_flag_locked——给手里锁着的 run 记下「被并发组取消」并记审计。已经记过的不重复。
//
// 原因说明在这里就写进 error：正在跑的 run 多半由后面的事务收尾（工位收尾上报的那一个），
// 那时只读得到库里的值。用户取消的 run 不走这里，error 照旧留空。
func (s *Service) flagLocked(ctx context.Context, tx pgx.Tx, run *runRow, reason string) error {
	if run.cancelRequestedAt != nil {
		return nil
	}
	runID := run.runID
	group := ""
	if run.concurrencyGroup != nil {
		group = *run.concurrencyGroup
	}
	note := strings.NewReplacer("{group}", group, "{limit}", strconv.Itoa(MaxConcurrencyQueue)).
		Replace(concurrencyNotes[reason])
	if err := exec(ctx, tx, setCancelRequestedStmt, map[string]any{"run_id": runID}); err != nil {
		return err
	}
	if err := exec(ctx, tx, setRunErrorStmt, map[string]any{"run_id": runID, "error": note}); err != nil {
		return err
	}
	requested := s.now().UTC()
	run.cancelRequestedAt, run.errText = &requested, py.Strp(note)
	payload := py.NewOD("reason", reason, "concurrency_group", strOrNull(run.concurrencyGroup))
	_, err := s.recordRun(ctx, tx, runID.String(), audit.Entry{Type: cifeature.RunCancelled, Actor: "control", Payload: payload})
	return err
}

// cancelWaitingLocked：_cancel_waiting_locked——取消一个在排队的 run（它的行由调用方锁着）。
//
// 排队中的 run 还没有作业派出去：把作业记 cancelled、直接收尾。不走 advance——那里在取消语义
// 下仍会放行 always() 的作业，放行就等于开始了，它会反过来占住并发组。
func (s *Service) cancelWaitingLocked(ctx context.Context, tx pgx.Tx, run *runRow, reason string) error {
	if err := s.flagLocked(ctx, tx, run, reason); err != nil {
		return err
	}
	jobs, err := lockJobs(ctx, tx, run.runID)
	if err != nil {
		return err
	}
	for _, j := range jobs {
		if j.status != "waiting" {
			continue
		}
		j.status, j.conclusion, j.errText = "completed", py.Strp("cancelled"), py.Strp(reason)
		if err := s.finishJob(ctx, tx, run, j, nil, nil, j.errText); err != nil {
			return err
		}
	}
	if err := s.closeRun(ctx, tx, run, "cancelled", run.errText); err != nil {
		return err
	}
	run.status, run.conclusion = "completed", py.Strp("cancelled")
	return nil
}

// cancelRunTasks：_cancel_run_tasks——请求取消一个 run 名下还没终结的任务（按 task_id 升序；任务行被占着的跳过）。
func (s *Service) cancelRunTasks(ctx context.Context, tx pgx.Tx, runID control.UUID) error {
	pending, err := queryUUIDs(ctx, tx, pendingTasksStmt.SQL, runID)
	if err != nil {
		return err
	}
	for _, taskID := range sortedIDs(pending) {
		if _, err = s.cancelTaskIfOpen(ctx, tx, taskID.String(), "control", ConcurrencyInProgress, true); err != nil {
			return err
		}
	}
	return nil
}

// sortedIDs：sorted(str(r) for r in rows)——按 uuid 的字符串形式（小写带连字符）升序。
func sortedIDs(ids []control.UUID) []control.UUID {
	out := append([]control.UUID(nil), ids...)
	sort.Slice(out, func(a, b int) bool { return out[a].String() < out[b].String() })
	return out
}

// cancelHolders：_cancel_holders——cancel-in-progress：把组里正占着组的 run 都请求取消。返回锁住的组里其它 run
// （都不再占着组）。
//
// 顺序与处理任务的事务一致——先任务行、后 run 行：
//
//  1. 先给占位者名下的任务请求取消（只看不动 run 行；任务行拿不到锁的跳过）；
//  2. 锁住组里的 run，给占位者记下取消请求——此后它们不再派发新作业；
//  3. 再做一遍任务，把 1 与 2 之间刚派出去的补上；接着就地推进一次（没开始的作业记 cancelled，
//     没有任务在跑的 run 当场收尾），不必等下一轮巡检。
func (s *Service) cancelHolders(ctx context.Context, tx pgx.Tx, repoID control.UUID, group string, skip control.UUID) ([]*runRow, error) {
	values, err := holdersStmt.Args(map[string]any{"repo_id": repoID, "group": group})
	if err != nil {
		return nil, err
	}
	holders, err := queryUUIDs(ctx, tx, holdersStmt.SQL, values...)
	if err != nil {
		return nil, err
	}
	for _, runID := range sortedIDs(holders) {
		if err := s.cancelRunTasks(ctx, tx, runID); err != nil {
			return nil, err
		}
	}
	others, err := lockGroup(ctx, tx, repoID, group, &skip)
	if err != nil {
		return nil, err
	}
	var flagged []*runRow
	for _, other := range others {
		if isHolder(other) {
			flagged = append(flagged, other)
		}
	}
	for _, other := range flagged {
		if err := s.flagLocked(ctx, tx, other, ConcurrencyInProgress); err != nil {
			return nil, err
		}
	}
	for _, other := range flagged {
		runID := other.runID
		if err := s.cancelRunTasks(ctx, tx, runID); err != nil {
			return nil, err
		}
		// 上面只取了判断占位用的几列，这里取全部列（行已在 lockGroup 里锁住）
		run, err := lockRun(ctx, tx, runID)
		if err != nil {
			return nil, err
		}
		if run == nil {
			return nil, &py.InternalError{Kind: "AssertionError", Msg: "上面刚锁住的 run 行读不回来"}
		}
		jobs, err := lockJobs(ctx, tx, runID)
		if err != nil {
			return nil, err
		}
		if err := s.collect(ctx, tx, run, jobs, nil, nil); err != nil {
			return nil, err
		}
		advanced, err := s.advance(ctx, tx, run, jobs)
		if err != nil {
			return nil, err
		}
		// 这一行此后按推进后的状态算
		*other = *advanced
	}
	return others, nil
}

// admitNext：_admit_next——组里没有占位者时，让最早的排队 run 开始。调用方持有仓库的咨询锁。返回开始执行的 run 数。
//
// 放进去的 run 没有占住组（作业全被条件挡掉、当场结束）就接着让下一个，直到有一个占住组、
// 或者没有人排队。
func (s *Service) admitNext(ctx context.Context, tx pgx.Tx, repoID control.UUID, group string) (int, error) {
	started := 0
	for started < MaxGroupRuns {
		rows, err := lockGroup(ctx, tx, repoID, group, nil)
		if err != nil {
			return started, err
		}
		if anyHolder(rows) {
			break
		}
		waiting := make([]*runRow, 0, len(rows))
		for _, r := range rows {
			if isWaiting(r) {
				waiting = append(waiting, r)
			}
		}
		// 按 run_number（建 run 的先后）排；sorted 是稳定的
		sort.SliceStable(waiting, func(a, b int) bool { return waiting[a].runNumber < waiting[b].runNumber })
		if len(waiting) == 0 {
			break
		}
		runID := waiting[0].runID
		run, err := lockRun(ctx, tx, runID) // 行已在上面锁住，这里取全部列
		if err != nil {
			return started, err
		}
		if run == nil {
			return started, &py.InternalError{Kind: "AssertionError", Msg: "上面刚锁住的 run 行读不回来"}
		}
		jobs, err := lockJobs(ctx, tx, runID)
		if err != nil {
			return started, err
		}
		advanced, err := s.advance(ctx, tx, run, jobs)
		if err != nil {
			return started, err
		}
		if isHolder(advanced) {
			started++
			break
		}
		if advanced.status != "completed" {
			// 开始了却既不占组也没结束：不该出现，停下防止空转
			slog.Error("run " + runID.String() + " 加入了并发组但没有占住组，也没有结束")
			break
		}
	}
	return started, nil
}

// anyHolder：any(_is_holder(r) for r in rows)。
func anyHolder(rows []*runRow) bool {
	for _, r := range rows {
		if isHolder(r) {
			return true
		}
	}
	return false
}

// arrive：_arrive——一个 run 到达它的并发组：组空着就开始；组忙就排队，或者按写法取消别的 / 取消自己。
//
// 「让一个 run 开始」只有这里和 admitNext 两个地方，调用方都先拿到仓库的咨询锁
// （lockNumberStmt）和自己这个 run 的行锁，所以同一时刻只有一个事务在做「谁进组」的判断。
// 没有并发组的 run 直接开始。返回推进后的 run（没有开始时就是传进来的那一个）。
func (s *Service) arrive(ctx context.Context, tx pgx.Tx, run *runRow) (*runRow, error) {
	if s.hookArrive != nil {
		return s.hookArrive(ctx, tx, run)
	}
	if run.concurrencyGroup == nil {
		jobs, err := lockJobs(ctx, tx, run.runID)
		if err != nil {
			return nil, err
		}
		return s.advance(ctx, tx, run, jobs)
	}
	group := *run.concurrencyGroup
	var (
		others []*runRow
		err    error
	)
	if run.concurrencyCancelInProgress {
		others, err = s.cancelHolders(ctx, tx, run.repoID, group, run.runID)
	} else {
		others, err = lockGroup(ctx, tx, run.repoID, group, &run.runID)
	}
	if err != nil {
		return nil, err
	}
	if !anyHolder(others) {
		jobs, err := lockJobs(ctx, tx, run.runID)
		if err != nil {
			return nil, err
		}
		advanced, err := s.advance(ctx, tx, run, jobs)
		if err != nil {
			return nil, err
		}
		if !isHolder(advanced) {
			// 开始了却没有占住组（作业全被条件挡掉、当场结束）：组还是空的，让下一个
			if _, err = s.admitNext(ctx, tx, run.repoID, group); err != nil {
				return nil, err
			}
		}
		return advanced, nil
	}
	// 组里有人在跑
	waiting := make([]*runRow, 0, len(others))
	for _, other := range others {
		if isWaiting(other) {
			waiting = append(waiting, other)
		}
	}
	if run.concurrencyQueue == "single" {
		// 组里只留一个等待中的：新来的顶掉原先排着的
		for _, other := range waiting {
			if err := s.cancelWaitingLocked(ctx, tx, other, ConcurrencyReplaced); err != nil {
				return nil, err
			}
		}
	} else if len(waiting) >= MaxConcurrencyQueue {
		if err := s.cancelWaitingLocked(ctx, tx, run, ConcurrencyQueueFull); err != nil {
			return nil, err
		}
	}
	return run, nil
}

// AdmitWaiting：admit_waiting——放行循环的一轮：有 run 在排队的并发组，组空出来了就让最早的那个开始。
// 返回这一轮开始执行的 run 数。
//
// 处理任务结束的事务不去碰别的 run（见模块文档），组是什么时候空出来的由这里发现——每两秒
// 左右一轮，每轮先问「哪些组有人在排队」，没有就直接结束。一个组出问题只跳过这个组。
// 调用方负责事务。
func (s *Service) AdmitWaiting(ctx context.Context, tx pgx.Tx) (int, error) {
	admitted := 0
	type groupKey struct {
		repoID control.UUID
		group  string
	}
	groups, err := func() ([]groupKey, error) {
		rows, err := tx.Query(ctx, waitingGroupsStmt.SQL)
		if err != nil {
			return nil, err
		}
		defer rows.Close()
		var out []groupKey
		for rows.Next() {
			var g groupKey
			if err := rows.Scan(&g.repoID, &g.group); err != nil {
				return nil, err
			}
			out = append(out, g)
		}
		return out, rows.Err()
	}()
	if err != nil {
		return 0, err
	}
	for _, g := range groups {
		// 一个组的故障不拖垮别的组：包在保存点里，出错只记日志
		err := control.InSavepoint(ctx, tx, func(sp pgx.Tx) error {
			if err := exec(ctx, sp, lockNumberStmt, map[string]any{"repo_id": g.repoID.String()}); err != nil {
				return err
			}
			n, err := s.admitNext(ctx, sp, g.repoID, g.group)
			admitted += n
			return err
		})
		if err != nil {
			slog.Error(fmt.Sprintf("runs.admit failed (%s / %s)", g.repoID, g.group), "err", err)
		}
	}
	return admitted, nil
}

// Settle：settle——把一个 run 推进到当前能到的最远处（幂等、可重入）：收拢已终态任务的作业结论，再 advance。
//
// 返回推进过的 run_id；run 不存在、已收尾、在排队等并发组 → ""。调用方负责事务；要隔离故障用 SettleSafe。
// runID 为 nil 时按 taskID 反查所属的 run；taskConclusion 是调用方已知语义的结论（取消），
// 给了就直接赋给 taskID 对应的作业。等行锁的版本见 settleNowait(nowait=false)。
func (s *Service) Settle(ctx context.Context, tx pgx.Tx, runID, taskID, taskConclusion *string) (string, error) {
	return s.settleNowait(ctx, tx, runID, taskID, taskConclusion, false)
}

// settleNowait：settle 的完整签名。nowait：run 行被别的事务占着（多半是放行循环 / 建 run 的事务正拿着它）
// 就不等，返回 ""。
func (s *Service) settleNowait(ctx context.Context, tx pgx.Tx, runID, taskID, taskConclusion *string, nowait bool) (string, error) {
	rid := ""
	var err error
	if runID == nil {
		if taskID == nil {
			return "", nil
		}
		key, err := uuidArg(*taskID, "task_id")
		if err != nil {
			return "", err
		}
		var found control.UUID
		if err = tx.QueryRow(ctx, runForTaskStmt.SQL, key).Scan(&found); err != nil {
			if errors.Is(err, pgx.ErrNoRows) {
				return "", nil
			}
			return "", err
		}
		rid = found.String()
	} else {
		rid = *runID
	}
	runUUID, err := uuidArg(rid, "run_id")
	if err != nil {
		return "", err
	}
	var taskKey *string
	if taskConclusion != nil && py.Truthy(*taskConclusion) && taskID != nil {
		key, err := uuidArg(*taskID, "task_id")
		if err != nil {
			return "", err
		}
		taskKey = py.Strp(key.String())
	}
	var run *runRow
	if nowait {
		run, err = lockRunNowait(ctx, tx, runUUID)
	} else {
		run, err = lockRun(ctx, tx, runUUID)
	}
	if err != nil {
		return "", err
	}
	if run == nil || run.status != "queued" {
		// 已收尾的没东西可推进；等放行的还没有任务，更不能推进（放行是 ApproveRun 的事）
		return "", nil
	}
	if isWaiting(run) {
		// 在排队等并发组：开始与否由 arrive / admitNext 决定，这里一推进就等于越过并发组了
		return "", nil
	}
	jobs, err := lockJobs(ctx, tx, runUUID)
	if err != nil {
		return "", err
	}
	if err = s.collect(ctx, tx, run, jobs, taskKey, taskConclusion); err != nil {
		return "", err
	}
	if _, err = s.advance(ctx, tx, run, jobs); err != nil {
		return "", err
	}
	return rid, nil
}

// collect：_collect——任务已到终态的作业定论（结论写回内存副本，也写进库里——紧随其后的 advance 读的是内存副本）。
//
// taskKey / taskConclusion：调用方知道 taskKey 这条任务是怎么结束的（取消）时，直接给它的作业定这个结论。
// 任务还在工位上的作业（包括已被请求取消、等它执行完收尾步骤上报的）这里不动。
func (s *Service) collect(ctx context.Context, tx pgx.Tx, run *runRow, jobs []*jobRow, taskKey, taskConclusion *string) error {
	for _, j := range jobs {
		if j.status != "queued" || !j.taskID.Valid || j.taskStatus == nil {
			continue
		}
		if !domain.IsTerminal(*j.taskStatus) {
			continue
		}
		var override *string
		if taskKey != nil && j.taskID.String() == *taskKey {
			override = taskConclusion
		}
		conclusion, result, outputs, errText, err := s.jobOutcome(j, override)
		if err != nil {
			return err
		}
		// outputs 等也要写回内存副本：紧随其后的 advance 读的是它，不是库
		j.status, j.conclusion, j.result, j.outputs, j.errText = "completed", &conclusion, result, outputs, errText
		if err := s.finishJob(ctx, tx, run, j, result, outputs, errText); err != nil {
			return err
		}
	}
	return nil
}

// settleSafe：settle_safe——快路径：SAVEPOINT 隔离 + 只记日志。run 编排的 bug 不许拖垮任务自身的生命周期。
//
// 返回推进过的 run_id；出错返回空串（下一轮 sweep 会重做）。nowait 原样交给 settle（周期循环用）。
func (s *Service) settleSafe(ctx context.Context, tx pgx.Tx, runID, taskID, taskConclusion *string, nowait bool) string {
	settle := s.settle
	if settle == nil {
		settle = s.settleNowait
	}
	rid := ""
	err := control.InSavepoint(ctx, tx, func(sp pgx.Tx) error {
		var err error
		rid, err = settle(ctx, sp, runID, taskID, taskConclusion, nowait)
		return err
	})
	if err != nil {
		slog.Error("runs.settle failed; 下一轮 sweep 重试",
			"run_id", strOrNull(runID), "task_id", strOrNull(taskID),
			"task_conclusion", strOrNull(taskConclusion), "err", err)
		return ""
	}
	return rid
}

// SettleSafe：任务终态的快路径——验收 / 失败 / 取消 / 拒绝四个 handler 在已经持有任务行锁的事务里调。
// 永远不返回错误：出错只记日志，兜底由下一轮 sweep 完成。
func (s *Service) SettleSafe(ctx context.Context, tx pgx.Tx, taskID string, taskConclusion *string) error {
	s.settleSafe(ctx, tx, nil, &taskID, taskConclusion, false)
	return nil
}

// SweepResult：sweep 的计数。settled 是「本轮看过且推进逻辑没出错的 run 数」，不代表有状态变化。
type SweepResult struct {
	Expired int
	Settled int
}

// Dict：周期循环收到的返回值 {"expired": n, "settled": m}。
func (r SweepResult) Dict() *py.OD {
	return py.NewOD("expired", r.Expired, "settled", r.Settled)
}

// Sweep：周期兜底：① 排队超过截止时间仍无人认领的作业任务 → 取消（timed_out）；② 每个没收尾的 run
// 各推进一次。① 只动任务行且按 task_id 升序，② 才拿 run 锁——锁序仍是 任务 → run → 作业。
//
// ② 拿 run 锁不等（NOWAIT）：这个事务会依次碰很多 run，其中某个正被处理任务 / 放行的事务拿着
// 时如果等它，就可能反过来挡住对方要拿的别的行；跳过即可，下一轮（或对方的事务）会推进它。
func (s *Service) Sweep(ctx context.Context, tx pgx.Tx) (SweepResult, error) {
	out := SweepResult{}
	expired, err := queryUUIDs(ctx, tx, expiredStmt.SQL, s.now().UTC())
	if err != nil {
		return out, err
	}
	for _, taskID := range expired {
		final, err := s.CancelTaskIfOpen(ctx, tx, taskID.String(), "control", ExpiredReason)
		if err != nil {
			return out, err
		}
		if final != "" {
			out.Expired++
		}
	}
	open, err := queryUUIDs(ctx, tx, openRunsStmt.SQL)
	if err != nil {
		return out, err
	}
	for _, runID := range open {
		if s.settleSafe(ctx, tx, py.Strp(runID.String()), nil, nil, true) != "" {
			out.Settled++
		}
	}
	return out, nil
}

// SweepHook：CI 登记的随巡检做的周期工作（app 包的 ciFeature 把它登记成名字 runs 的 TickHook）：周期循环每一轮
// 在巡检的事务里调它，返回这一轮的统计。
func (s *Service) SweepHook(ctx context.Context, tx pgx.Tx) (any, error) {
	out, err := s.Sweep(ctx, tx)
	if err != nil {
		return nil, err
	}
	return out.Dict(), nil
}

// AdmitInterval：并发组放行循环的间隔：组空出来之后，等待中的 run 最多再等这么久就开始。巡检循环要几十秒一轮，
// 等它太慢；放行循环每一轮只先查「哪些并发组有人在排队」，没有人排队时只有一条查询。
const AdmitInterval = 2 * time.Second

// AdmitLoop：并发组的放行循环，CI 登记的功能包自己的循环（app 包的 ciFeature）。每一轮自己开事务：组空出来了，
// 就让排队里最早的那个 run 开始。一轮出错只记日志，下一轮再来。
func (s *Service) AdmitLoop(pool *pgxpool.Pool) scheduler.FeatureLoop {
	return scheduler.Every(AdmitInterval, "runs_admit", func(ctx context.Context) error {
		return control.InTx(ctx, pool, func(tx pgx.Tx) error {
			_, err := s.AdmitWaiting(ctx, tx)
			return err
		})
	})
}

// queryUUIDs：只取第一列（uuid）的查询。
func queryUUIDs(ctx context.Context, tx pgx.Tx, sql string, args ...any) ([]control.UUID, error) {
	rows, err := tx.Query(ctx, sql, args...)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var out []control.UUID
	for rows.Next() {
		var id control.UUID
		if err := rows.Scan(&id); err != nil {
			return nil, err
		}
		out = append(out, id)
	}
	return out, rows.Err()
}

// CancelTaskIfOpen：cancel_task_if_open——取消一条还没到终态的任务（已终态的原样放过，不写误导性的
// task.cancelled）。返回最终状态；任务不存在返回空串。
//
// 任务还在工位上时只是**请求取消**（返回 lease.CancelRequested）：租约不动、凭证留着给收尾步骤用，
// 工位执行完收尾步骤、上报之后任务才终结——那时由上报接口作废没人审的请求、撤销凭证，并记 task.cancelled。
// 还没人认领的任务立即终结。
//
// 调用方负责锁序：先锁任务行，再锁 run / 作业行。持有 run 行锁的场合用 cancelTaskIfOpen(nowait=true)。
func (s *Service) CancelTaskIfOpen(ctx context.Context, tx pgx.Tx, taskID, actor, reason string) (string, error) {
	return s.cancelTaskIfOpen(ctx, tx, taskID, actor, reason, false)
}

// cancelTaskIfOpen：cancel_task_if_open 的完整签名。nowait：任务行正被别的事务占着时不去等，返回空串、
// 什么都不做。
func (s *Service) cancelTaskIfOpen(ctx context.Context, tx pgx.Tx, taskID, actor, reason string, nowait bool) (string, error) {
	id, err := uuidArg(taskID, "task_id")
	if err != nil {
		return "", err
	}
	status, busy, err := taskOpenStatus(ctx, tx, id, nowait)
	if err != nil {
		return "", err
	}
	if busy || status == nil {
		return "", nil
	}
	if domain.IsTerminal(*status) {
		return *status, nil
	}
	return s.cancelTask(ctx, tx, taskID, *status, actor, reason)
}

// taskOpenStatus：_task_open_status——读一条任务的状态并锁住它的行。任务不存在 → status 为 nil。
//
// nowait：任务行被别的事务占着就返回 busy=true，不等（报错包在保存点里，外层事务照常可用）。
func taskOpenStatus(ctx context.Context, tx pgx.Tx, id control.UUID, nowait bool) (status *string, busy bool, err error) {
	if !nowait {
		err = tx.QueryRow(ctx, taskOpenStmt.SQL, id).Scan(&status)
		if errors.Is(err, pgx.ErrNoRows) {
			return nil, false, nil
		}
		return status, false, err
	}
	err = control.InSavepoint(ctx, tx, func(sp pgx.Tx) error {
		err := sp.QueryRow(ctx, taskOpenNowaitStmt.SQL, id).Scan(&status)
		if errors.Is(err, pgx.ErrNoRows) {
			return nil
		}
		return err
	})
	if err != nil {
		if lockBusy(err) {
			return nil, true, nil
		}
		return nil, false, err
	}
	return status, false, nil
}

// cancelTask：_cancel_task——取消一条已锁住、还没到终态的任务（cancel_task_if_open 的后半段）。返回任务的最终状态。
// status 是调用方刚读到的任务状态（函数体里用不到）。
func (s *Service) cancelTask(ctx context.Context, tx pgx.Tx, taskID string, _ string, actor, reason string) (string, error) {
	final, err := lease.Cancel(ctx, tx, taskID, reason, false)
	if err != nil {
		return "", err
	}
	if lease.IsCancelRequest(final) {
		// 之前已经请求过的不重复记；凭证与审批都留给任务终结的那一刻
		if final == lease.CancelRequested {
			if _, err = s.recordTask(ctx, tx, taskID, audit.Entry{
				Type: audit.TaskCancelRequested, Actor: actor, Payload: py.NewOD("reason", reason),
			}); err != nil {
				return "", err
			}
		}
		return final, nil
	}
	if _, err = (&approval.Service{}).CancelForTask(ctx, tx, taskID); err != nil {
		return "", err
	}
	if _, err = s.credentials().RevokeForTask(ctx, tx, taskID, "cancelled"); err != nil {
		return "", err
	}
	_, err = s.recordTask(ctx, tx, taskID, audit.Entry{
		Type: audit.TaskCancelled, Actor: actor,
		Payload: py.NewOD("reason", reason, "final_status", final),
	})
	return final, err
}

// ─────────────────────────────────────────────────────────────
// 查询 / 取消 / 放行
// ─────────────────────────────────────────────────────────────

// jobDict：_job_dict。in_progress 是读时派生的：任务还在工位手里（或等审批）的 queued 作业。
func jobDict(j *jobRow) *py.OD {
	status := j.status
	if status == "queued" && j.taskStatus != nil && slices.Contains(BusyStatuses, *j.taskStatus) {
		status = "in_progress"
	}
	return py.NewOD(
		"job_id", j.jobID.String(),
		"run_id", j.runID.String(),
		"key", j.key,
		"name", j.name,
		// 这一行属于第几次尝试：小于 run.run_attempt 的，是没有重新运行、沿用上一次结果的作业
		"attempt", attemptOf(j),
		"task_id", taskIDOrNull(j),
		"needs", j.needs,
		// 矩阵取值（如 {"os": "ubuntu-latest", "node": 18}）；不是矩阵作业为 null
		"matrix", jobMatrix(j.spec),
		"status", status,
		"conclusion", strOrNull(j.conclusion),
		"outputs", outputsOrEmpty(j.outputs),
		"result", j.result,
		"position", j.position,
		"error", strOrNull(j.errText),
		// 作业用 runs-on.group 指定的工位组名；没指定就是 null
		"runs_on_group", runsOnGroupValue(j),
		// 写了 environment 的作业在环境的保护规则上的进展（见 deploymentGate）；没有就是 null
		"deployment", deploymentValue(j),
		"started_at", scheduler.ISO(j.startedAt),
		"completed_at", scheduler.ISO(j.completedAt),
	)
}

// jobMatrix：_job_dict 的 matrix——spec.get("matrix")（spec 不是字典就是 None）；为假（None / 空字典）→ None，
// 否则是它的一份拷贝（dict(matrix)）。
// runsOnGroupValue：作业用 runs-on.group 指定的工位组名；没指定（或作业规格不是字典）就是 null。
func runsOnGroupValue(j *jobRow) any {
	od, ok := j.spec.(*py.OD)
	if !ok || od == nil {
		return nil
	}
	group, _ := od.Get("group")
	return group
}

func jobMatrix(spec any) any {
	od, ok := spec.(*py.OD)
	if !ok || od == nil {
		return nil
	}
	matrix, _ := od.Get("matrix")
	// 空的字典算假；py.Truthy 不认 *py.OD
	if item, ok := matrix.(*py.OD); ok {
		if len(item.Keys) == 0 {
			return nil
		}
		return odClone(item)
	}
	if !py.Truthy(matrix) {
		return nil
	}
	// spec 来自编译过的 workflow：matrix 只会是字典。别的真值（列表之类）原样给出——走不到的分支，不为它造一个 500。
	return matrix
}

// odClone：dict(d)——按原键序复制一份。
func odClone(d *py.OD) *py.OD {
	out := py.NewOD()
	for _, key := range d.Keys {
		out.Set(key, d.Vals[key])
	}
	return out
}

// refInfo：_ref_info——(ref_name, ref_type)：页头用的短分支名 / 标签名与它的种类（同 GitHub 的
// github.ref_name / github.ref_type）。
//
// push / workflow_dispatch / schedule 的 head_ref 是完整 ref（refs/heads/main、refs/tags/v1），去掉前缀就是短名；
// PR 的 head_ref 本来就是源分支名，按分支算。没有 ref 时是 (None, None)。
func refInfo(eventName, headRef string) (*string, *string) {
	if headRef == "" {
		return nil, nil
	}
	if eventName == "pull_request" {
		return &headRef, py.Strp("branch")
	}
	kind := "branch"
	if strings.HasPrefix(headRef, "refs/tags/") {
		kind = "tag"
	}
	name := ShortRef(headRef)
	return &name, &kind
}

// typeIsInt：type(value) is int——整数（不含布尔、不含浮点字面量）。事件里的数字到这里是 JSON 的 json.Number。
func typeIsInt(v any) bool {
	n, ok := v.(json.Number)
	return ok && !py.IsFloatLiteral(n.String())
}

// runDict：_run_dict。jobs 为 nil 时不带 jobs 键；busy 是列表查询里算好的
// 「有任务在跑」，给了 True 就显示 in_progress。
func runDict(r *runRow, jobs []any, busy *bool) *py.OD {
	return runDictProtected(r, jobs, busy, nil)
}

// runDictProtected：同 runDict，另外带 protected——列表查询里算好的「有作业在等环境的保护规则」
// （_run_dict 的 protected 关键字参数；nil 即没给）。
func runDictProtected(r *runRow, jobs []any, busy *bool, protected *bool) *py.OD {
	status := r.status
	running := busy != nil && *busy
	for _, item := range jobs {
		if od, ok := item.(*py.OD); ok {
			if st, _ := od.Get("status"); st == "in_progress" {
				running = true
			}
		}
	}
	if status == "queued" && running {
		status = "in_progress"
	} else if status == "queued" && (isWaiting(r) || (protected != nil && *protected) || isProtected(jobs)) {
		// 在排队等并发组、或有作业在等环境的保护规则（都是 GitHub 的 waiting）：持久化的状态仍是 queued
		status = "waiting"
	}
	// 触发人 / 发起重新运行的人 / 被重新运行的 run / PR 号取自归一化事件；没有（或类型不对）就是 null。event 只有
	// 详情对外给，这几项是列表也要的，所以在这里派生
	var actor, triggering, rerunOf, pullNumber any
	if event, ok := r.event.(*py.OD); ok && event != nil {
		actor, _ = event.Get("actor")
		triggering, _ = event.Get("triggering_actor")
		rerunOf, _ = event.Get("rerun_of")
		if r.eventName == "pull_request" {
			pullNumber, _ = event.Get("pull_number")
		}
	}
	if s, ok := actor.(string); !ok || s == "" {
		actor = nil
	}
	if s, ok := triggering.(string); !ok || s == "" {
		// 发起重新运行的人：重新运行时 actor 仍是最初触发构建的人；不是重新运行的 run 与 actor 相同
		triggering = actor
	}
	if s, ok := rerunOf.(string); !ok || s == "" {
		// 这次运行重新运行的是哪个 run；不是重新运行的为 null
		rerunOf = nil
	}
	if !typeIsInt(pullNumber) {
		pullNumber = nil
	}
	refName, refType := refInfo(r.eventName, r.headRef)
	out := py.NewOD(
		"run_id", r.runID.String(),
		"tenant_id", r.tenantID.String(),
		"repo_id", r.repoID.String(),
		"repo_full_name", strOrNull(r.repoFullName),
		"run_number", r.runNumber,
		"run_attempt", r.runAttempt,
		"provider", r.provider,
		"delivery_id", r.deliveryID,
		"event_name", r.eventName,
		"actor", actor,
		"triggering_actor", triggering,
		"rerun_of", rerunOf,
		"workflow_path", r.workflowPath,
		"workflow_name", strOrNull(r.workflowName),
		"head_sha", r.headSHA,
		"head_ref", r.headRef,
		"base_ref", strOrNull(r.baseRef),
		"ref_name", strOrNull(refName),
		"ref_type", strOrNull(refType),
		"pull_number", pullNumber,
		"display_title", strOrNull(r.displayTitle),
		"status", status,
		"conclusion", strOrNull(r.conclusion),
		"error", strOrNull(r.errText),
		// 所属的并发组（workflow 的 concurrency.group 求值之后的值，小写）；没有并发组为 null
		"concurrency_group", strOrNull(r.concurrencyGroup),
		// 被请求取消、但还有作业没收尾时非空：页面据此显示「取消中」
		"cancel_requested_at", scheduler.ISO(r.cancelRequestedAt),
		"created_by", r.createdBy,
		"created_at", scheduler.ISO(r.createdAt),
		"started_at", scheduler.ISO(r.startedAt),
		"completed_at", scheduler.ISO(r.completedAt),
		"updated_at", scheduler.ISO(r.updatedAt),
	)
	if jobs != nil {
		out.Set("jobs", jobs)
	}
	return out
}

// jobs：_jobs——一个 run 的作业（按展示顺序，每个作业只取当前的那一行）的回包形状。
//
// upto：看第 upto 次尝试当时的作业（nil 即不给）；不给是最新一次尝试。
func (s *Service) jobs(ctx context.Context, tx pgx.Tx, rid control.UUID, upto *int64) ([]any, error) {
	var (
		rows pgx.Rows
		err  error
	)
	if upto == nil {
		rows, err = tx.Query(ctx, jobsStmt.SQL, rid)
	} else {
		values, argsErr := jobsUptoStmt.Args(map[string]any{"run_id": rid, "attempt": *upto})
		if argsErr != nil {
			return nil, argsErr
		}
		rows, err = tx.Query(ctx, jobsUptoStmt.SQL, values...)
	}
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	locked := []*jobRow{}
	for rows.Next() {
		j, err := scanJob(rows)
		if err != nil {
			return nil, err
		}
		locked = append(locked, j)
	}
	if err := rows.Err(); err != nil {
		return nil, err
	}
	out := make([]any, 0)
	for _, j := range latest(locked) {
		out = append(out, jobDict(j))
	}
	return out, nil
}

// attemptRow：run_attempts 的一行（_ATTEMPTS / _ATTEMPT_ROW 的列）。
type attemptRow struct {
	attempt                           int64
	status                            string
	conclusion, errText               *string
	startedAt, completedAt, createdAt *time.Time
	createdBy                         string
}

// scanAttempt：读一行尝试记录（_ATTEMPTS 的列序）。
func scanAttempt(row pgx.Row) (*attemptRow, error) {
	var (
		a         attemptRow
		started   pgtype.Timestamptz
		completed pgtype.Timestamptz
		created   pgtype.Timestamptz
	)
	if err := row.Scan(&a.attempt, &a.status, &a.conclusion, &a.errText, &started, &completed,
		&a.createdBy, &created); err != nil {
		return nil, err
	}
	a.startedAt = timeOf(started)
	a.completedAt = timeOf(completed)
	a.createdAt = timeOf(created)
	return &a, nil
}

// attemptDict：_attempt_dict——一次尝试的回包形状。
func attemptDict(a *attemptRow) *py.OD {
	return py.NewOD(
		"attempt", a.attempt,
		"status", a.status,
		"conclusion", strOrNull(a.conclusion),
		"error", strOrNull(a.errText),
		"started_at", scheduler.ISO(a.startedAt),
		"completed_at", scheduler.ISO(a.completedAt),
		// 发起这一次尝试的人：第 1 次是触发构建的人，之后是点重新运行的人
		"created_by", a.createdBy,
		"created_at", scheduler.ISO(a.createdAt),
	)
}

// ListAttempts：list_attempts——一个 run 的每一次尝试（按尝试号升序）。最新一次尝试以 runs 行为准，调用方自己
// 覆盖。
func (s *Service) ListAttempts(ctx context.Context, tx pgx.Tx, rid control.UUID) ([]*py.OD, error) {
	rows, err := tx.Query(ctx, attemptsStmt.SQL, rid)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	out := []*py.OD{}
	for rows.Next() {
		a, err := scanAttempt(rows)
		if err != nil {
			return nil, err
		}
		out = append(out, attemptDict(a))
	}
	return out, rows.Err()
}

// attemptNumber：_attempt_number——把请求里的尝试号换成可以拿去查的值：不给 → nil（最新一次）；超出范围 → 404。
func attemptNumber(run *runRow, attempt *int64) (*int64, error) {
	if attempt == nil {
		return nil, nil
	}
	if *attempt < 1 || *attempt > run.runAttempt {
		return nil, domain.NotFound(fmt.Sprintf("attempt not found: %d", *attempt))
	}
	number := *attempt
	return &number, nil
}

// asOf：run 行在读某一次历史尝试时的样子：状态、结论、起止时间换成那一次尝试记录上的值（副本）。
func asOf(run *runRow, record *attemptRow) *runRow {
	out := *run
	out.runAttempt = record.attempt
	out.status = record.status
	out.conclusion = record.conclusion
	out.errText = record.errText
	out.startedAt = record.startedAt
	out.completedAt = record.completedAt
	out.cancelRequestedAt = nil
	return &out
}

// withAttempts：get_run 的后半段——附上每一次尝试与事件载荷。最新一次尝试可能还在进行中：以 runs 行上此刻的
// 值为准。
func (s *Service) withAttempts(ctx context.Context, tx pgx.Tx, run *runRow, out *py.OD) (*py.OD, error) {
	attempts, err := s.ListAttempts(ctx, tx, run.runID)
	if err != nil {
		return nil, err
	}
	if len(attempts) > 0 {
		last := attempts[len(attempts)-1]
		last.Set("status", run.status)
		last.Set("conclusion", strOrNull(run.conclusion))
		last.Set("error", strOrNull(run.errText))
		last.Set("started_at", scheduler.ISO(run.startedAt))
		last.Set("completed_at", scheduler.ISO(run.completedAt))
	}
	items := make([]any, 0, len(attempts))
	for _, a := range attempts {
		items = append(items, a)
	}
	out.Set("attempts", items)
	out.Set("event", run.event)
	// 工作流此刻是启用还是停用：页面据此决定给不给「重新运行 / 重新触发」（两个入口都会再拦一次）
	state, err := s.repos().WorkflowState(ctx, tx, run.repoID.String(), run.workflowPath)
	if err != nil {
		return nil, err
	}
	out.Set("workflow_state", state)
	return out, nil
}

func (s *Service) withJobs(ctx context.Context, tx pgx.Tx, run *runRow) (*py.OD, error) {
	jobs, err := s.jobs(ctx, tx, run.runID, nil)
	if err != nil {
		return nil, err
	}
	return runDict(run, jobs, nil), nil
}

// ─────────────────────────────────────────────────────────────
// 可见范围（与仓库接入模块同一条约定）：viewer 为 nil = 管理员 / 服务令牌，看全部；viewer 是用户名
// = 只看「自己是成员的仓库」上的 run（成员表与申请人，ADR-008 D3），别人的按 404 回答。列表在 SQL 里按成员过滤，
// 详情 / 作业 / 日志 / 待审的部署先判 run 所属的仓库可见不可见（repos.RequireVisible）；取消 / 放行 / 重新运行 /
// 重新触发是写操作，除了可见还要有 operate 权限（维护者及以上，requireOperate）：是成员但只是只读成员 → 403。
// ─────────────────────────────────────────────────────────────

// visibleRunRow：_visible_run——按可见范围取 run 行。run 不存在或不可见都是 404，文案相同（不透露它确实存在）。
// perm 是调用方还要的那项权限（读是 authz.PermRead，重新触发是 authz.PermOperate）。
func (s *Service) visibleRunRow(ctx context.Context, tx pgx.Tx, runID string, viewer *string, perm authz.Permission) (*runRow, error) {
	rid, err := uuidArg(runID, "run_id")
	if err != nil {
		return nil, err
	}
	run, err := getRun(ctx, tx, rid)
	if err != nil {
		return nil, err
	}
	if run == nil {
		return nil, domain.NotFound("run not found: " + runID)
	}
	repoID := run.repoID.String()
	if err = s.requirePermission(ctx, tx, &repoID, viewer, "run not found: "+runID, perm); err != nil {
		return nil, err
	}
	return run, nil
}

// GetRun：get_run——run 详情（含作业与每一次尝试）。事件载荷只在详情里给。run 不存在 / 不可见 → 404。
//
// attempt：看第几次尝试（nil 即不给 = 最新一次尝试）——作业是那一次尝试当时的，status / conclusion /
// 起止时间取自那一次尝试的记录。
func (s *Service) GetRun(ctx context.Context, tx pgx.Tx, runID string, viewer *string, attempt *int64) (*py.OD, error) {
	if s.hookGetRun != nil {
		return s.hookGetRun(ctx, tx, runID, viewer, attempt)
	}
	run, err := s.visibleRunRow(ctx, tx, runID, viewer, authz.PermRead)
	if err != nil {
		return nil, err
	}
	number, err := attemptNumber(run, attempt)
	if err != nil {
		return nil, err
	}
	var out *py.OD
	if number == nil {
		if out, err = s.withJobs(ctx, tx, run); err != nil {
			return nil, err
		}
	} else {
		record, err := s.attemptRow(ctx, tx, run.runID, *number)
		if err != nil {
			return nil, err
		}
		if record == nil { // 不该发生：建 run 时记下的那一条记录一直在
			return nil, domain.NotFound(fmt.Sprintf("attempt not found: %d", *number))
		}
		jobs, err := s.jobs(ctx, tx, run.runID, number)
		if err != nil {
			return nil, err
		}
		out = runDict(asOf(run, record), jobs, nil)
	}
	return s.withAttempts(ctx, tx, run, out)
}

// attemptRow：_ATTEMPT_ROW——某一次尝试的记录；没有 → nil。
func (s *Service) attemptRow(ctx context.Context, tx pgx.Tx, rid control.UUID, attempt int64) (*attemptRow, error) {
	values, err := attemptRowStmt.Args(map[string]any{"run_id": rid, "attempt": attempt})
	if err != nil {
		return nil, err
	}
	record, err := scanAttempt(tx.QueryRow(ctx, attemptRowStmt.SQL, values...))
	if errors.Is(err, pgx.ErrNoRows) {
		return nil, nil
	}
	return record, err
}

// ListJobs：list_jobs——一个 run 的作业列表（按展示顺序）。run 不存在 / 不可见 → 404。
//
// attempt：看第几次尝试当时的作业（nil 即不给 = 最新一次尝试）。
func (s *Service) ListJobs(ctx context.Context, tx pgx.Tx, runID string, viewer *string, attempt *int64) ([]any, error) {
	run, err := s.visibleRunRow(ctx, tx, runID, viewer, authz.PermRead)
	if err != nil {
		return nil, err
	}
	number, err := attemptNumber(run, attempt)
	if err != nil {
		return nil, err
	}
	return s.jobs(ctx, tx, run.runID, number)
}

// ListRunsInput：list_runs 的关键字参数。nil 即缺省（limit=50 / offset=0 / 不过滤）。
type ListRunsInput struct {
	RepoID       *string
	Status       *string // action_required / completed 按持久化的值；in_progress / waiting / queued 是读时派生的，各按自己的等价条件
	Conclusion   *string
	WorkflowPath *string
	Branch       *string
	Actor        *string
	Viewer       *string // nil = 看全部；用户名 = 只看自己是成员的仓库上的 run
	Limit        *int
	Offset       *int
}

// filterText：_filter_text——列表的文本过滤项：去首尾空白，空串等于没给；超过上限 → 422。
// 值只作为 SQL 参数绑定，不拼进语句。
func filterText(value, name string) (string, error) {
	clean := py.Strip(value)
	if py.Len(clean) > maxFilterChars[name] {
		return "", domain.Validation(fmt.Sprintf("%s 过长（> %d 字符）", name, maxFilterChars[name]))
	}
	return clean, nil
}

// ListRuns：run 列表（不含作业明细，带作业计数），连同总数。total 与 items 用同一组过滤条件。
func (s *Service) ListRuns(ctx context.Context, tx pgx.Tx, in ListRunsInput) ([]*py.OD, int64, error) {
	limit, offset := 50, 0
	if in.Limit != nil {
		limit = *in.Limit
	}
	if in.Offset != nil {
		offset = *in.Offset
	}
	limit = max(1, min(limit, 200))
	offset = max(0, offset)

	var where []string
	filters := map[string]any{}
	if in.RepoID != nil && *in.RepoID != "" {
		id, err := uuidArg(*in.RepoID, "repo_id")
		if err != nil {
			return nil, 0, err
		}
		where = append(where, "r.repo_id = CAST(:repo_id AS uuid)")
		filters["repo_id"] = id
	}
	if in.Status != nil && *in.Status != "" {
		switch *in.Status {
		case "in_progress":
			where = append(where, busyRun)
		case "waiting":
			// 排队等并发组的、有作业在等环境的保护规则的都算等待中：这两种都不会同时有作业的任务在工位上执行
			// （没有作业被派出去过）
			where = append(where, "(("+waitingRun+") OR ("+protectedRun+")) AND NOT ("+busyRun+")")
		case "queued":
			// 排队中、等待中、运行中互不重叠：按排队中筛时把另外两种排除（同 GitHub）
			where = append(where, "(r.status = 'queued') AND NOT ("+busyRun+") AND NOT ("+waitingRun+") AND NOT ("+protectedRun+")")
		case "action_required", "completed":
			where = append(where, "r.status = :status")
			filters["status"] = *in.Status
		default:
			return nil, 0, domain.Validation("status 必须是 queued / waiting / action_required / in_progress / completed")
		}
	}
	if in.Conclusion != nil && *in.Conclusion != "" {
		if !slices.Contains(RunConclusion, *in.Conclusion) {
			return nil, 0, domain.Validation("conclusion 必须是 " + pyListRepr(RunConclusion) + " 之一")
		}
		where = append(where, "r.conclusion = :conclusion")
		filters["conclusion"] = *in.Conclusion
	}
	if path, err := filterText(deref(in.WorkflowPath), "workflow_path"); err != nil {
		return nil, 0, err
	} else if path != "" {
		where = append(where, "r.workflow_path = :workflow_path")
		filters["workflow_path"] = path
	}
	if name, err := filterText(deref(in.Branch), "branch"); err != nil {
		return nil, 0, err
	} else if name != "" {
		// 短名或完整 ref 都能匹配：给短名时分支 / 标签的完整 ref 也算，给完整 ref 时只认它自己
		where = append(where, "r.head_ref IN (:branch, :branch_head, :branch_tag)")
		filters["branch"] = name
		filters["branch_head"] = "refs/heads/" + name
		filters["branch_tag"] = "refs/tags/" + name
	}
	if who, err := filterText(deref(in.Actor), "actor"); err != nil {
		return nil, 0, err
	} else if who = py.Lower(who); who != "" {
		// 触发人在归一化事件里；不分大小写
		where = append(where, "lower(r.event->>'actor') = :actor")
		filters["actor"] = who
	}
	if in.Viewer != nil {
		where = append(where, visibleRun)
		filters["viewer"] = py.Lower(*in.Viewer)
	}
	clause := ""
	if len(where) > 0 {
		clause = " WHERE " + strings.Join(where, " AND ")
	}
	stmts, err := listStmtsFor(clause)
	if err != nil {
		return nil, 0, err
	}
	countValues, err := stmts.count.Args(filters)
	if err != nil {
		return nil, 0, err
	}
	var total int64
	if err = tx.QueryRow(ctx, stmts.count.SQL, countValues...).Scan(&total); err != nil {
		return nil, 0, err
	}
	rowArgs := map[string]any{"limit": limit, "offset": offset}
	for key, value := range filters {
		rowArgs[key] = value
	}
	rowValues, err := stmts.rows.Args(rowArgs)
	if err != nil {
		return nil, 0, err
	}
	rows, err := tx.Query(ctx, stmts.rows.SQL, rowValues...)
	if err != nil {
		return nil, 0, err
	}
	defer rows.Close()
	items := []*py.OD{}
	for rows.Next() {
		r, jobsTotal, jobsDone, busy, protected, err := scanListRun(rows)
		if err != nil {
			return nil, 0, err
		}
		item := runDictProtected(r, nil, busy, &protected)
		item.Set("jobs", py.NewOD("total", jobsTotal, "completed", jobsDone))
		items = append(items, item)
	}
	return items, total, rows.Err()
}

// CancelRun：cancel_run——取消 run（与 Actions 一致的「请求取消」）。已收尾的 run 原样返回（幂等）。
// reason 缺省 "cancelled_by_user"。run 不存在 / 不可见 → 404；是成员但角色没有 operate 权限 → 403。
//
// 做了什么：
//  1. 记下「这个 run 被请求取消」——此后不再派发新作业，只有 always() / cancelled() 条件的收尾作业例外；
//  2. 逐个请求取消它名下还没终结的任务（按 task_id 升序）。任务还在工位上的只是记下请求：工位执行完收尾步骤
//     （if: always() 的步骤）再上报，任务那时才终结；
//  3. 还没开始的作业直接记 cancelled；任务已经结束的作业按它自己的结论定论。
//
// 还有作业没收尾时 run 保持未完成，等那些作业的上报把它推进到结束（结论 cancelled）。
func (s *Service) CancelRun(ctx context.Context, tx pgx.Tx, runID, actor string, reason *string, viewer *string) (*py.OD, error) {
	why := DefaultCancelReason
	if reason != nil {
		why = *reason
	}
	rid, err := uuidArg(runID, "run_id")
	if err != nil {
		return nil, err
	}
	run, err := getRun(ctx, tx, rid)
	if err != nil {
		return nil, err
	}
	if run == nil {
		return nil, domain.NotFound("run not found: " + runID)
	}
	repoID := run.repoID.String()
	if err = s.requireOperate(ctx, tx, &repoID, viewer, runID); err != nil {
		return nil, err
	}
	if run.status != "completed" {
		// 先看一眼要取消哪些任务（不带锁），再按 task_id 升序逐个处理——锁序：任务 → run → 作业
		pending, err := queryUUIDs(ctx, tx, pendingTasksStmt.SQL, rid)
		if err != nil {
			return nil, err
		}
		ids := make([]string, len(pending))
		for i, id := range pending {
			ids[i] = id.String()
		}
		sort.Strings(ids)
		for _, taskID := range ids {
			if _, err = s.CancelTaskIfOpen(ctx, tx, taskID, actor, CancelReason); err != nil {
				return nil, err
			}
		}
		if run, err = lockRun(ctx, tx, rid); err != nil {
			return nil, err
		}
		if run == nil {
			return nil, &py.InternalError{Kind: "AssertionError", Msg: "上面刚读到的 run 行加不上锁"}
		}
		if run.status != "completed" {
			if run.cancelRequestedAt == nil {
				if err = exec(ctx, tx, setCancelRequestedStmt, map[string]any{"run_id": rid}); err != nil {
					return nil, err
				}
				requested := s.now().UTC()
				run.cancelRequestedAt = &requested
				if _, err = audit.RecordRun(ctx, tx, rid.String(), audit.Entry{
					Type: cifeature.RunCancelled, Actor: actor, Payload: py.NewOD("reason", why),
				}); err != nil {
					return nil, err
				}
			}
			jobs, err := lockJobs(ctx, tx, rid)
			if err != nil {
				return nil, err
			}
			// 任务已经结束的作业定论；还没开始的作业按取消语义放行（收尾作业）或记 cancelled
			if err = s.collect(ctx, tx, run, jobs, nil, nil); err != nil {
				return nil, err
			}
			if _, err = s.advance(ctx, tx, run, jobs); err != nil {
				return nil, err
			}
			for _, j := range jobs {
				if j.status != "completed" {
					return s.withJobs(ctx, tx, run)
				}
			}
			// 全部有结论了（advance 已收尾）：回读收尾之后的 run
			if run, err = getRun(ctx, tx, rid); err != nil {
				return nil, err
			}
			if run == nil {
				return nil, &py.InternalError{Kind: "AssertionError", Msg: "刚收尾的 run 读不回来"}
			}
		}
	}
	return s.withJobs(ctx, tx, run)
}

// ApproveRun：approve_run——放行 action_required 的 run：根作业落成任务，开始执行。
//
// run 不存在 / 不可见 → 404（先于状态判断：不可见的 run 不透露它是不是在等放行）。
// 有并发组的 run 放行后要先进组（arrive）：组里有人在跑就转去排队。
func (s *Service) ApproveRun(ctx context.Context, tx pgx.Tx, runID, actor string, viewer *string) (*py.OD, error) {
	rid, err := uuidArg(runID, "run_id")
	if err != nil {
		return nil, err
	}
	// 先不加锁看一眼 run 在不在、属于哪个仓库：进组之前要先拿仓库的咨询锁，而咨询锁必须先于
	// run 行锁（与建 run 同一个顺序），所以不能一上来就锁这一行
	peek, err := getRun(ctx, tx, rid)
	if err != nil {
		return nil, err
	}
	if peek == nil {
		return nil, domain.NotFound("run not found: " + runID)
	}
	repoID := peek.repoID.String()
	if err = s.requireOperate(ctx, tx, &repoID, viewer, runID); err != nil {
		return nil, err
	}
	if err = exec(ctx, tx, lockNumberStmt, map[string]any{"repo_id": repoID}); err != nil {
		return nil, err
	}
	run, err := lockRun(ctx, tx, rid)
	if err != nil {
		return nil, err
	}
	if run == nil {
		// run 不删除，上面看到的那一行还在
		return nil, &py.InternalError{Kind: "AssertionError", Msg: "上面刚读到的 run 行加不上锁"}
	}
	if run.status != "action_required" {
		return nil, domain.Conflict(fmt.Sprintf("run %s 不在等待放行（status=%s）", runID, run.status)).
			WithCode("run_not_awaiting_approval")
	}
	if err = setStatus(ctx, tx, rid, "queued"); err != nil {
		return nil, err
	}
	run.status = "queued"
	if _, err = audit.RecordRun(ctx, tx, rid.String(), audit.Entry{
		Type: cifeature.RunApproved, Actor: actor, Payload: py.NewOD("approved", true),
	}); err != nil {
		return nil, err
	}
	if _, err = s.arrive(ctx, tx, run); err != nil {
		return nil, err
	}
	return s.GetRun(ctx, tx, rid.String(), nil, nil)
}

// RerunInProgress：RERUN_IN_PROGRESS——上一次重新触发还没结束时的文案。
const RerunInProgress = "上一次重新触发还没结束，等它结束后再重新触发"

// rerunInProgressStmt：_RERUN_IN_PROGRESS——上一次重新触发还没结束：同一个仓库里 rerun_of 指向这条 run、且没结束
// （status 不是 completed）的 run。event 上没有索引：先用 repo_id 缩小范围（idx_runs_repo），再看事件里的 rerun_of。
// 编号不分十六进制大小写（UUID 的写法不唯一）：事件里原样存着的 rerun_of 先 lower()，再与规范形式的小写比。
var rerunInProgressStmt = control.MustCompile(
	"SELECT EXISTS (" +
		"SELECT 1 FROM runs r" +
		" WHERE r.repo_id = CAST(:repo_id AS uuid)" +
		" AND lower(r.event->>'rerun_of') = :run_id" +
		" AND r.status <> 'completed'" +
		")")

// RerunTarget：rerun_target 的结果——要交给接入层的东西：投递编号、这个 run 的工作流路径、它的 run_id。
type RerunTarget struct {
	DeliveryID   string
	WorkflowPath string
	RunID        string
}

// RerunTarget：rerun_target——重新触发之前的判定。这里是「重新触发」：接入层用原来的事件再建
// 一个 run；同一次构建多出一次尝试的「重新运行」是 RerunRun。
//
// 重新触发 = 让接入层用原来那条投递的事件把**这一个工作流**再触发一遍，所以 run 必须是经接入层建出来的
// （有 delivery_id）。判定的先后：
//
//	run 不存在 / 不可见 → 404（先于状态判断：不可见的 run 不透露它是什么状态）；
//	没结束 → 409 run_not_completed；没有投递编号 → 409 run_not_replayable；
//	上一次重新触发还没结束 → 409 rerun_in_progress（同 GitHub：上一条重新运行还在跑的时候不再开新的，等它
//	结束——跑完或被取消——再重新触发）；
//	所属仓库已停用 / 到期 → 409 repository_not_active（与手动触发同一道闸，见 repos.RequireActive）；
//	这个工作流已被停用 → 409 workflow_disabled。
func (s *Service) RerunTarget(ctx context.Context, tx pgx.Tx, runID string, viewer *string) (*RerunTarget, error) {
	run, err := s.visibleRunRow(ctx, tx, runID, viewer, authz.PermOperate)
	if err != nil {
		return nil, err
	}
	if run.status != "completed" {
		return nil, domain.Conflict(fmt.Sprintf("run %s 还没结束（status=%s），不能重新触发", runID, run.status)).
			WithCode("run_not_completed")
	}
	if run.deliveryID == "" {
		return nil, domain.Conflict(fmt.Sprintf("run %s 没有投递编号，不能重新触发", runID)).WithCode("run_not_replayable")
	}
	// 两个绑定参数都传目标 run 的规范形式（小写、带连字符）
	values, err := rerunInProgressStmt.Args(map[string]any{"repo_id": run.repoID, "run_id": run.runID.String()})
	if err != nil {
		return nil, err
	}
	var pending bool
	if err = tx.QueryRow(ctx, rerunInProgressStmt.SQL, values...).Scan(&pending); err != nil {
		return nil, err
	}
	if pending {
		return nil, domain.Conflict(RerunInProgress).WithCode("rerun_in_progress")
	}
	if err = s.repos().RequireActive(ctx, tx, run.repoID.String()); err != nil {
		return nil, err
	}
	if err = s.repos().RequireWorkflowEnabled(ctx, tx, run.repoID.String(), run.workflowPath, "重新触发"); err != nil {
		return nil, err
	}
	return &RerunTarget{
		DeliveryID:   run.deliveryID,
		WorkflowPath: run.workflowPath,
		RunID:        run.runID.String(),
	}, nil
}

// rerunSlots：_rerun_slots——重新运行要重跑哪些作业（在 current = 每个作业当前的那一行里挑）。
//
// all：全部；failed：结论是失败或超时的作业；job：指定的那一个。后两种连带依赖它们的作业（传递闭包：依赖了
// 要重跑的作业的作业也要重跑，哪怕它上次是成功的）。矩阵作业按行算：只有失败的那几行重跑，依赖这个作业 id 的
// 作业照常算作下游。
func rerunSlots(current []*jobRow, scope string, jobID control.UUID) ([]*jobRow, error) {
	var seeds []*jobRow
	switch scope {
	case "job":
		for _, j := range current {
			if j.jobID == jobID {
				seeds = []*jobRow{j}
				break
			}
		}
		if len(seeds) == 0 {
			return nil, domain.NotFound(fmt.Sprintf("job not found: %s", jobID))
		}
	case "failed":
		for _, j := range current {
			if j.conclusion != nil && slices.Contains(failedConclusions, *j.conclusion) {
				seeds = append(seeds, j)
			}
		}
		if len(seeds) == 0 {
			return nil, domain.Conflict("这个运行没有失败的作业，没有需要重新运行的").WithCode("no_failed_jobs")
		}
	default:
		return append([]*jobRow(nil), current...), nil
	}
	picked := map[*jobRow]bool{}
	keys := map[string]bool{}
	for _, j := range seeds {
		picked[j] = true
		keys[j.key] = true
	}
	for changed := true; changed; {
		changed = false
		for _, job := range current {
			if picked[job] {
				continue
			}
			needed, _ := job.needs.([]any)
			for _, k := range needed {
				if name, ok := k.(string); ok && keys[name] {
					picked[job] = true
					keys[job.key] = true
					changed = true
					break
				}
			}
		}
	}
	out := make([]*jobRow, 0, len(picked))
	for _, j := range current {
		if picked[j] {
			out = append(out, j)
		}
	}
	return out, nil
}

// expired：最初运行至今是否已超过可以重新运行的期限（库里的时间带时区）。created 为 nil（没有建 run 的时间）不算过期。
func expired(createdAt *time.Time, now time.Time) bool {
	if createdAt == nil {
		return false
	}
	return createdAt.Before(now.Add(-RerunWindow))
}

// RerunRun：rerun_run——重新运行一个已结束的 run：同一次运行多出一次尝试（与 Actions 一致）。返回 run 详情。
//
// 与「重新触发」（RerunTarget，接入层用原来的事件再建一个 run）不是一回事：这里 run 不变、run_attempt 加 1，
// 只为要重跑的作业插新的作业行，没有重跑的作业沿用上一次尝试的结果，新跑的作业可以用它们的输出。
// 事件、提交、分支都是最初那一次的；权限仍是最初触发人（actor 不变），发起重新运行的人记在事件的
// triggering_actor 上。
//
// scope：all（全部作业）/ failed（失败的作业及其下游）/ job（jobID 指定的作业及其下游）。
//
// 判定的先后：
//
//	run 不存在 / 不可见 → 404；没结束 → 409 run_not_completed；所属仓库已停用 / 到期 →
//	409 repository_not_active；这个工作流已被停用 → 409 workflow_disabled；最初运行已超过 30 天 →
//	409 rerun_window_expired；已经重新运行过 50 次 → 409 rerun_limit；没有作业可重跑（启动就失败的
//	run）→ 409 run_not_rerunnable；范围里一个作业都没有 → 409 no_failed_jobs；指定的作业不在这个
//	run 里 → 404。
//
// 重新运行视同刚到达：有并发组的照常进组——组里有人在跑就排队，或者按写法取消进行中的（arrive，与建 run 同
// 一把仓库咨询锁下进行）。
func (s *Service) RerunRun(ctx context.Context, tx pgx.Tx, runID, actor string, viewer *string, scope string,
	jobID *string) (*py.OD, error) {
	rid, err := uuidArg(runID, "run_id")
	if err != nil {
		return nil, err
	}
	var jid control.UUID
	if jobID != nil {
		if jid, err = uuidArg(*jobID, "job_id"); err != nil {
			return nil, err
		}
	}
	if !slices.Contains(RerunScopes, scope) {
		return nil, domain.Validation("scope 必须是 " + strings.Join(RerunScopes, " / ") + " 之一")
	}
	if (scope == "job") != (jobID != nil) {
		return nil, domain.Validation("scope 是 job 时必须给 job_id；其余范围不能给 job_id")
	}
	// 先不加锁看一眼 run 在不在、属于哪个仓库：进并发组之前要先拿仓库的咨询锁，而咨询锁必须先于
	// run 行锁（与建 run / 放行同一个顺序），所以不能一上来就锁这一行
	peek, err := getRun(ctx, tx, rid)
	if err != nil {
		return nil, err
	}
	if peek == nil {
		return nil, domain.NotFound("run not found: " + runID)
	}
	peekRepo := peek.repoID.String()
	if err = s.requireOperate(ctx, tx, &peekRepo, viewer, runID); err != nil {
		return nil, err
	}
	if err = exec(ctx, tx, lockNumberStmt, map[string]any{"repo_id": peekRepo}); err != nil {
		return nil, err
	}
	run, err := lockRun(ctx, tx, rid)
	if err != nil {
		return nil, err
	}
	if run == nil {
		return nil, &py.InternalError{Kind: "AssertionError", Msg: "run 不删除，上面看到的那一行还在"}
	}
	if run.status != "completed" {
		return nil, domain.Conflict(fmt.Sprintf("run %s 还没结束（status=%s），不能重新运行", runID, run.status)).
			WithCode("run_not_completed")
	}
	if err = s.repos().RequireActive(ctx, tx, run.repoID.String()); err != nil {
		return nil, err
	}
	// 工作流被停用后不能重新运行（与 GitHub 相同）；停用不影响已经在跑的构建，所以放在「已结束」之后
	if err = s.repos().RequireWorkflowEnabled(ctx, tx, run.repoID.String(), run.workflowPath, "重新运行"); err != nil {
		return nil, err
	}
	if expired(run.createdAt, s.now()) {
		return nil, domain.Conflict(fmt.Sprintf("run %s 的最初运行已在 %d 天前，不能重新运行", runID,
			int(RerunWindow.Hours()/24))).WithCode("rerun_window_expired")
	}
	if run.runAttempt-1 >= MaxReruns {
		return nil, domain.Conflict(fmt.Sprintf("run %s 已经重新运行过 %d 次", runID, MaxReruns)).WithCode("rerun_limit")
	}
	locked, err := lockJobs(ctx, tx, rid)
	if err != nil {
		return nil, err
	}
	current := latest(locked)
	if len(current) == 0 {
		return nil, domain.Conflict(fmt.Sprintf("run %s 没有作业（启动就失败了），不能重新运行", runID)).
			WithCode("run_not_rerunnable")
	}
	chosen, err := rerunSlots(current, scope, jid)
	if err != nil {
		return nil, err
	}
	newAttempt := run.runAttempt + 1
	// 刚结束的那一次尝试：结论与起止时间从 runs 行抄到它的记录上（runs 行马上要被重开）
	if err = exec(ctx, tx, finishAttemptStmt, map[string]any{
		"run_id": rid, "attempt": run.runAttempt, "status": "completed", "conclusion": run.conclusion,
		"error": run.errText, "started_at": run.startedAt, "completed_at": run.completedAt,
	}); err != nil {
		return nil, err
	}
	reopened, err := tx.Exec(ctx, reopenRunStmt.SQL, rid)
	if err != nil {
		return nil, err
	}
	if reopened.RowsAffected() != 1 {
		return nil, &py.InternalError{Kind: "AssertionError", Msg: "上面已确认 status 是 completed，且 run 行锁在手"}
	}
	if err = exec(ctx, tx, insertAttemptStmt, map[string]any{
		"run_id": rid, "attempt": newAttempt, "created_by": actor,
	}); err != nil {
		return nil, err
	}
	event, hasEvent := run.event.(*py.OD)
	if hasEvent && event != nil {
		if err = exec(ctx, tx, setTriggeringActorStmt, map[string]any{"run_id": rid, "actor": actor}); err != nil {
			return nil, err
		}
	}
	for _, row := range chosen {
		newJobID, err := control.NewUUID4()
		if err != nil {
			return nil, err
		}
		specText, err := jsonText(row.spec)
		if err != nil {
			return nil, err
		}
		needs := row.needs
		if needs == nil {
			needs = []any{}
		}
		needsText, err := jsonText(needs)
		if err != nil {
			return nil, err
		}
		if err = exec(ctx, tx, insertJobStmt, map[string]any{
			"job_id": newJobID, "run_id": rid, "tenant_id": run.tenantID, "key": row.key, "name": row.name,
			"spec": specText, "needs": needsText, "position": row.position, "attempt": newAttempt,
		}); err != nil {
			return nil, err
		}
	}
	names := make([]any, 0, len(chosen))
	for _, row := range chosen {
		names = append(names, row.name)
	}
	if _, err = s.recordRun(ctx, tx, rid.String(), audit.Entry{
		Type: cifeature.RunAttemptStarted, Actor: actor,
		Payload: py.NewOD("attempt", newAttempt, "scope", scope, "jobs", names),
	}); err != nil {
		return nil, err
	}
	run.runAttempt, run.status, run.conclusion, run.errText = newAttempt, "queued", nil, nil
	run.startedAt, run.completedAt, run.cancelRequestedAt = nil, nil, nil
	if hasEvent && event != nil {
		updated := odClone(event)
		updated.Set("triggering_actor", actor)
		run.event = updated
	}
	// 新插的作业行要一起锁上、一起推进：重新读一遍（插入的行本事务里已经可见）
	if _, err = s.arrive(ctx, tx, run); err != nil {
		return nil, err
	}
	slog.Info(fmt.Sprintf("run %s re-run as attempt %d (%s, %d jobs)", rid.String(), newAttempt, scope, len(chosen)))
	return s.GetRun(ctx, tx, rid.String(), viewer, nil)
}

// JobLogTask：job_log_task——取一份作业日志之前的全部判定，返回日志所属的 task_id（日志文件的定位键）。
//
// run 不存在 / 不可见、作业不属于这个 run、作业还没排进任务（waiting，没有 task_id）→ 都是 404。
// 日志文件在不在由存储层回答（API 层另查），不在这里读盘。
func (s *Service) JobLogTask(ctx context.Context, tx pgx.Tx, runID, jobID string, viewer *string) (string, error) {
	run, err := s.visibleRunRow(ctx, tx, runID, viewer, authz.PermRead)
	if err != nil {
		return "", err
	}
	jid, err := uuidArg(jobID, "job_id")
	if err != nil {
		return "", err
	}
	values, err := jobInRunStmt.Args(map[string]any{"run_id": run.runID, "job_id": jid})
	if err != nil {
		return "", err
	}
	job, err := scanJob(tx.QueryRow(ctx, jobInRunStmt.SQL, values...))
	if errors.Is(err, pgx.ErrNoRows) {
		return "", domain.NotFound("job not found: " + jobID)
	}
	if err != nil {
		return "", err
	}
	if !job.taskID.Valid {
		return "", domain.NotFound("job not found: " + jobID)
	}
	return job.taskID.String(), nil
}
