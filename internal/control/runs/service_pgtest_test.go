package runs

// 真 PG 的 run 编排测试——设施（service_flow_pgtest_test.go 的用例共用）。
//
// 场景（全链路经 HTTP 时的后两段）：接入层送事件、假工位认领 /
// 上报、验收器推进任务，run 跟着走快路径。六条路由与验收器在本仓库是后两段，这里直接调服务函数——任务的生命周期
// 照 handlers 的顺序调 lease / scheduler 的真函数（认领 → running → 上报结果 → 验收通过 / 失败 / 取消），
// 推进 run 的仍是同一个 SettleSafe。经 HTTP 才看得到的那部分（鉴权、重投响应头、状态码）留给路由那一段的用例。
//
// 每个测试开头 TRUNCATE 那几张表（CASCADE 带走租户名下的一切）、再种一个租户——
// 绝不要指向有数据的库（pgtest 只认 *_test）。这些测试都不 t.Parallel：共享连接池、同一批表。

import (
	"context"
	"encoding/json"
	"os"
	"reflect"
	"slices"
	"strconv"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/OpenHarmonyPCDeveloper/ohpcd-ci/internal/cimigrations"
	"github.com/OpenHarmonyPCDeveloper/ohpcd-kernel/control"
	"github.com/OpenHarmonyPCDeveloper/ohpcd-kernel/control/approval"
	"github.com/OpenHarmonyPCDeveloper/ohpcd-kernel/control/audit"
	"github.com/OpenHarmonyPCDeveloper/ohpcd-kernel/control/domain"
	"github.com/OpenHarmonyPCDeveloper/ohpcd-kernel/control/lease"
	"github.com/OpenHarmonyPCDeveloper/ohpcd-kernel/control/scheduler"
	"github.com/OpenHarmonyPCDeveloper/ohpcd-kernel/pgtest"
	"github.com/OpenHarmonyPCDeveloper/ohpcd-kernel/py"
)

func TestMain(m *testing.M) {
	code := m.Run()
	pgtest.Close()
	os.Exit(code)
}

// 领域错误对应的错误码 / 状态码。这里钉字面量，不引用被测包的常量——常量被改错了，测试必须跟着红。
const (
	pyErrValidation = "validation_error" // Validation：422
	pyErrNotFound   = "not_found"        // NotFound：404

	pySHA = "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa" // Python 的 SHA："a" * 40

	svcActor   = "service:ingress" // 服务令牌（接入层）建 run / 取消 run 时的审计主体
	adminActor = "admin"           // ADMIN

	pyTenantName = "default"

	// 两个间隔的缺省值（reaper_interval_seconds / anchor_interval_seconds）：tick 用。
	pyReapInterval   = 45 * time.Second
	pyAnchorInterval = 600 * time.Second

	pyCancelGrace = 600 // settings.cancel_grace_seconds 的缺省值：请求取消的宽限期
)

// runCancelPending：还在工位手上的四种状态（api 包的 cancelPending）——请求取消对它们只是「记下请求」。
var runCancelPending = []string{domain.StatusClaimed, domain.StatusRunning, domain.StatusVerifying, domain.StatusWaitingHuman}

// cancelText：cancel_request.reason or "cancelled"（api 包的 cancelReasonText）。
func cancelText(reason *string) string {
	if reason == nil || *reason == "" {
		return "cancelled"
	}
	return *reason
}

// runTables：每个测试开头清空的表（CASCADE 带走任务 / 工位 / 仓库 / run / 作业 / 租约）。
var runTables = []string{"tenants", "audit_events", "audit_chains", "audit_anchor_leaves", "audit_anchors"}

// workflow 样本。
var (
	helloWF = `
on: push
jobs:
  hello:
    runs-on: ubuntu-latest
    steps:
      - run: echo hello
`

	// push 与 PR 都触发：同一个文件下对照「push 直接跑、PR 看可信度」
	bothWF = `
on: [push, pull_request]
jobs:
  hello:
    runs-on: ubuntu-latest
    steps:
      - run: echo hello
`

	// build → test → deploy：test 跟着 build 的结论走，deploy 无论如何都跑（always()）
	chainWF = `
on: push
jobs:
  build:
    runs-on: ubuntu-latest
    outputs:
      ver: "1.2.3"
    steps:
      - run: make build
  test:
    needs: build
    runs-on: ubuntu-latest
    steps:
      - run: make test
  deploy:
    needs: [build, test]
    if: always()
    runs-on: ubuntu-latest
    steps:
      - run: make deploy
`

	parallelWF = `
on: push
jobs:
  a:
    runs-on: ubuntu-latest
    steps:
      - run: echo a
  b:
    runs-on: ubuntu-latest
    steps:
      - run: echo b
`

	matrixWF = `
on: push
jobs:
  build:
    runs-on: ${{ matrix.os }}
    strategy:
      matrix:
        os: [ubuntu-latest, macos-latest]
        node: [18, 20]
    steps:
      - run: echo ${{ matrix.node }}
`

	// 作业级 continue-on-error：risky 失败仍标 failure，但对下游算 success——after 照跑，
	// failure() 不成立（on_failure 跳过），run 不因此失败
	softJobWF = `
on: push
jobs:
  risky:
    runs-on: ubuntu-latest
    continue-on-error: true
    steps:
      - run: make experimental
  after:
    needs: risky
    runs-on: ubuntu-latest
    steps:
      - run: make after
  on_failure:
    needs: risky
    if: failure()
    runs-on: ubuntu-latest
    steps:
      - run: make report
`

	// needs 只看声明的依赖：旁支作业（broken）失败不影响不相干的下游（after 只依赖 risky）
	sideJobWF = `
on: push
jobs:
  broken:
    runs-on: ubuntu-latest
    steps:
      - run: make broken
  risky:
    runs-on: ubuntu-latest
    continue-on-error: true
    steps:
      - run: make experimental
  after:
    needs: risky
    runs-on: ubuntu-latest
    steps:
      - run: make after
  on_broken:
    needs: broken
    if: failure()
    runs-on: ubuntu-latest
    steps:
      - run: make report
`

	onlyMainWF       = "on:\n  push:\n    branches: [main]\njobs:\n  hello:\n    runs-on: linux\n    steps: [{run: echo}]\n"
	jobConcurrencyWF = "on: push\njobs:\n  hello:\n    runs-on: ubuntu-latest\n    concurrency: {group: deploy}\n    steps: [{run: echo}]\n"
	pathsWF          = "on:\n  push:\n    paths: [src/**]\njobs:\n  hello:\n    runs-on: linux\n    steps: [{run: echo}]\n"
)

// runDB：一个测试的库，加上被测的 Service。
type runDB struct {
	t      *testing.T
	ctx    context.Context
	pool   *pgxpool.Pool
	shared *pgtest.DB
	svc    *Service
	tenant string
}

// newRunDB：取共享连接池（控制面同款配置），补上 CI 的迁移，清空全部表，种一个租户。没给连接串时整组跳过（pgtest.Open
// 自己 Skip）。
func newRunDB(t *testing.T) *runDB {
	t.Helper()
	db := pgtest.Open(t, cimigrations.Set())
	d := &runDB{t: t, ctx: db.Ctx, pool: db.Pool, shared: db}
	db.Reset(runTables...)
	d.tenant = pgtest.NewID(t)
	db.ExecSQL("INSERT INTO tenants (tenant_id, name) VALUES ($1, $2)", pgtest.MustUUID(t, d.tenant), pyTenantName)
	d.wire()
	return d
}

// wire：被测的 Service。Scheduler 之外的依赖都是真函数（零值）；取消任务时作废审批请求那一步接 approval 包的
// 真函数 CancelForTask。
func (d *runDB) wire() {
	approvals := &approval.Service{}
	d.svc = &Service{Scheduler: &scheduler.Service{
		CancelApprovals: func(ctx context.Context, tx pgx.Tx, taskID string) ([]string, error) {
			return approvals.CancelForTask(ctx, tx, taskID)
		},
	}}
}

func (d *runDB) must(err error) {
	d.t.Helper()
	pgtest.Check(d.t, err)
}

// tx：开一个事务跑 fn，正常结束提交；每一段各是一个事务。
// 被测函数报的错在 fn 里接住并断言，不回滚。
func (d *runDB) tx(fn func(tx pgx.Tx)) {
	d.t.Helper()
	d.shared.Tx(fn)
}

// ─────────────────────────────────────────────────────────────
// 事件与建 run
// ─────────────────────────────────────────────────────────────

// pushEvent：push 事件的载荷——键序照字面量；over 是覆盖项（已有的键原位替换，新键追加）。
func pushEvent(delivery string, over ...any) *py.OD {
	return withOver(py.NewOD(
		"delivery_id", delivery, "name", "push", "ref", "refs/heads/main", "head_sha", pySHA,
		"actor", "octocat", "write_access", true, "display_title", "feat: hello",
	), over)
}

// pullEvent：pull_request 事件的载荷。
func pullEvent(delivery string, over ...any) *py.OD {
	return withOver(py.NewOD(
		"delivery_id", delivery, "name", "pull_request", "action", "opened", "head_sha", pySHA,
		"head_ref", "feat/x", "base_ref", "main", "pull_number", 7, "actor", "newbie",
		"write_access", true,
	), over)
}

func withOver(event *py.OD, over []any) *py.OD {
	for i := 0; i+1 < len(over); i += 2 {
		event.Set(over[i].(string), over[i+1])
	}
	return event
}

// createOpts：body 里 workflow 与仓库那几个覆盖项。
type createOpts struct {
	path   string  // 缺省 .github/workflows/ci.yml
	repoID *string // 给了 repo_id 就不给 repo
	repo   *py.OD  // 换一个仓库登记（Python 的 repo=…）；nil 用缺省的 REPO
	noRepo bool    // Python 的 repo=None（与 repo_id=None 一起给 → 422）
	both   bool    // repo 与 repo_id 一起给（Python 的 create(…, repo_id=…) 不覆盖 repo）→ 422
	actor  string  // 建 run 的审计主体；缺省是服务令牌（接入层）
}

// input：CreateRun 的实参：仓库缺省是 REPO，主体是服务令牌（接入层）。
func (d *runDB) input(event *py.OD, content string, o createOpts) CreateRunInput {
	in := CreateRunInput{
		TenantID: d.tenant, Event: event, WorkflowPath: ".github/workflows/ci.yml", WorkflowContent: content,
		Actor: svcActor, Repo: py.NewOD("provider", "atomgit", "full_name", "ohpcd/demo"),
	}
	if o.repo != nil {
		in.Repo = o.repo
	}
	if o.path != "" {
		in.WorkflowPath = o.path
	}
	if o.actor != "" {
		in.Actor = o.actor
	}
	if (o.repoID != nil || o.noRepo) && !o.both {
		in.Repo = nil
	}
	in.RepoID = o.repoID
	return in
}

type createdRun struct {
	ok     bool
	reason *string
	run    *py.OD
}

// create：建一个 run（不该报错）。
func (d *runDB) create(event *py.OD, content string, o createOpts) createdRun {
	d.t.Helper()
	var out createdRun
	d.tx(func(tx pgx.Tx) {
		var err error
		out.ok, out.reason, out.run, err = d.svc.CreateRun(d.ctx, tx, d.input(event, content, o))
		d.must(err)
	})
	return out
}

// newRun：建一个 run，断言它确实建了；reason 为 nil 即不带。返回 run。
func (d *runDB) newRun(event *py.OD, content string, reason any, o createOpts) *py.OD {
	d.t.Helper()
	got := d.create(event, content, o)
	if !got.ok || !sameReason(got.reason, reason) {
		d.t.Fatalf("应当新建且备注为 %v：created=%v reason=%s", reason, got.ok, reasonText(got.reason))
	}
	if got.run == nil {
		d.t.Fatal("新建的 run 不该是 nil")
	}
	return got.run
}

func sameReason(got *string, want any) bool {
	text, isText := want.(string)
	return (got == nil && !isText) || (got != nil && isText && *got == text)
}

func reasonText(reason *string) string {
	if reason == nil {
		return "None"
	}
	return *reason
}

// detail：run 详情（含作业与事件）。
func (d *runDB) detail(runID string) *py.OD {
	d.t.Helper()
	var out *py.OD
	d.tx(func(tx pgx.Tx) {
		var err error
		out, err = d.svc.GetRun(d.ctx, tx, runID, nil, nil)
		d.must(err)
	})
	return out
}

// runTx：开一个事务调 fn，提交，把返回值与错误原样带回——被测函数报的错是用例的一部分时用。
func runTx[A any](d *runDB, fn func(tx pgx.Tx) (A, error)) (A, error) {
	d.t.Helper()
	return pgtest.Run(d.shared, fn)
}

// getRun：GET /v1/runs/{id}（不要它报错）。
func (d *runDB) getRun(runID string) (*py.OD, error) {
	d.t.Helper()
	return runTx(d, func(tx pgx.Tx) (*py.OD, error) {
		return d.svc.GetRun(d.ctx, tx, runID, nil, nil)
	})
}

type listedRuns struct {
	items []*py.OD
	total int64
}

// listRuns：GET /v1/runs?…——filters 是查询串（repo_id / status / conclusion / workflow_path /
// branch / actor / limit / offset），按管理员身份（不过滤可见范围）。
func (d *runDB) listRuns(filters map[string]string) (listedRuns, error) {
	d.t.Helper()
	in := ListRunsInput{}
	for key, value := range filters {
		v := value
		switch key {
		case "repo_id":
			in.RepoID = &v
		case "status":
			in.Status = &v
		case "conclusion":
			in.Conclusion = &v
		case "workflow_path":
			in.WorkflowPath = &v
		case "branch":
			in.Branch = &v
		case "actor":
			in.Actor = &v
		case "limit", "offset":
			n, err := strconv.Atoi(value)
			if err != nil {
				d.t.Fatalf("listRuns 的 %s=%q 不是整数：%v", key, value, err)
			}
			if key == "limit" {
				in.Limit = &n
			} else {
				in.Offset = &n
			}
		default:
			d.t.Fatalf("listRuns 不认过滤项 %q", key)
		}
	}
	return runTx(d, func(tx pgx.Tx) (listedRuns, error) {
		items, total, err := d.svc.ListRuns(d.ctx, tx, in)
		return listedRuns{items: items, total: total}, err
	})
}

// cancelRun：POST /v1/runs/{id}/cancel；reason 为 nil 即请求体没带（缺省 cancelled_by_user）。
func (d *runDB) cancelRun(runID, actor string, reason *string) (*py.OD, error) {
	d.t.Helper()
	return runTx(d, func(tx pgx.Tx) (*py.OD, error) {
		return d.svc.CancelRun(d.ctx, tx, runID, actor, reason, nil)
	})
}

// approve：POST /v1/runs/{id}/approve。
func (d *runDB) approve(runID, actor string) (*py.OD, error) {
	d.t.Helper()
	return runTx(d, func(tx pgx.Tx) (*py.OD, error) {
		return d.svc.ApproveRun(d.ctx, tx, runID, actor, nil)
	})
}

// listJobs：GET /v1/runs/{id}/jobs。
func (d *runDB) listJobs(runID string) ([]any, error) {
	d.t.Helper()
	return runTx(d, func(tx pgx.Tx) ([]any, error) {
		return d.svc.ListJobs(d.ctx, tx, runID, nil, nil)
	})
}

// sweep：周期兜底单独跑一轮。
func (d *runDB) sweep() SweepResult {
	d.t.Helper()
	var out SweepResult
	d.tx(func(tx pgx.Tx) {
		var err error
		out, err = d.svc.Sweep(d.ctx, tx)
		d.must(err)
	})
	return out
}

// tick：跑一轮循环（带不带推进 run 的周期工作）——不带时不碰 run。
func (d *runDB) tick(hooked bool) (scheduler.TickStats, error) {
	d.t.Helper()
	loops := &scheduler.Loops{
		Pool:               d.pool,
		ReapInterval:       pyReapInterval,
		AnchorInterval:     pyAnchorInterval,
		CancelGraceSeconds: pyCancelGrace,
		CancelApprovals:    d.svc.Scheduler.CancelApprovals,
		Monotonic:          func() float64 { return 100 },
	}
	if hooked {
		loops.TickHooks = []scheduler.TickHook{{Name: "runs", Run: d.svc.SweepHook}}
	}
	return loops.Tick(d.ctx, false)
}

// tickRuns：这一轮里推进 run 的周期工作（名字 runs）的统计。它出错时不在统计里，测试到这里就失败。
func tickRuns(t *testing.T, stats scheduler.TickStats) any {
	t.Helper()
	value, ok := stats.Hook("runs")
	if !ok {
		t.Fatal("这一轮的统计里没有推进 run 的周期工作")
	}
	return value
}

// rewindBackoff：把退避时间拨到过去。另开事务：PG 的 now() 是事务开始时间。
func (d *runDB) rewindBackoff(taskID string) {
	d.t.Helper()
	d.shared.ExecSQL("UPDATE tasks SET next_retry_at = now() - interval '1 second' WHERE task_id = $1",
		pgtest.MustUUID(d.t, taskID))
}

// ─────────────────────────────────────────────────────────────
// 假工位：任务的生命周期（照 handlers 的顺序调真函数）
// ─────────────────────────────────────────────────────────────

// seedWorker：认 ci.actions 的假工位（task_types 只写它；能力照给）。
func (d *runDB) seedWorker(tx pgx.Tx, caps []string, taskTypes string) string {
	d.t.Helper()
	capsJSON, err := control.JSONArg(caps)
	d.must(err)
	id := pgtest.NewID(d.t)
	// 每个工位都必须在一个工位组里：放进租户的默认组
	group := pgtest.DefaultGroup(d.t, d.ctx, tx, d.tenant)
	_, err = tx.Exec(d.ctx,
		"INSERT INTO workers (worker_id, tenant_id, hostname, os, capabilities, max_concurrent_tasks, version, "+
			"isolation_level, task_types, worker_group_id) VALUES ($1, $2, 'h', 'linux', CAST($3 AS jsonb), 1, 'test', 'strong', CAST($4 AS jsonb), $5)",
		pgtest.MustUUID(d.t, id), pgtest.MustUUID(d.t, d.tenant), capsJSON, taskTypes, pgtest.MustUUID(d.t, group))
	d.must(err)
	return id
}

// claim：认领一条任务；队列里没有它认的 → nil。
// 照 handlers.claim 的顺序：lease.claim → 记审计 task.claimed（颁发凭证那一步与 run 编排无关，这里不做）。
func (d *runDB) claim(workerID string) *lease.ClaimedTask {
	d.t.Helper()
	var got *lease.ClaimedTask
	d.tx(func(tx pgx.Tx) {
		var err error
		got, err = lease.Claim(d.ctx, tx, d.tenant, workerID)
		d.must(err)
		if got != nil {
			_, err = audit.RecordTask(d.ctx, tx, got.TaskID, audit.Entry{
				Type: audit.TaskClaimed, Actor: "worker:" + workerID, Payload: py.NewOD("fencing_token", got.FencingToken),
			})
			d.must(err)
		}
	})
	return got
}

// claimStart：认领并推进到 running——之后要看「正在跑」这个状态、或要走失败 / 取消
// 那几条路时用；跑完它用 claim + finish。队列空 → 测试失败。
func (d *runDB) claimStart(workerID string) *lease.ClaimedTask {
	d.t.Helper()
	got := d.claim(workerID)
	if got == nil {
		d.t.Fatal("队列里必须有可领的任务")
	}
	d.start(workerID, got)
	return got
}

// start：claimed → running（照 handlers.startTask：mark_running → 记审计 task.started）。
func (d *runDB) start(workerID string, c *lease.ClaimedTask) {
	d.t.Helper()
	d.tx(func(tx pgx.Tx) {
		f := fencedAt(c, workerID)
		d.must(lease.MarkRunning(d.ctx, tx, f))
		_, err := audit.RecordTask(d.ctx, tx, c.TaskID, audit.Entry{
			Type: audit.TaskStarted, Actor: "worker:" + workerID, Payload: py.NewOD("fencing_token", f.FencingToken),
		})
		d.must(err)
	})
}

func fencedAt(c *lease.ClaimedTask, workerID string) lease.Fenced {
	return lease.Fenced{TaskID: c.TaskID, WorkerID: workerID, FencingToken: c.FencingToken}
}

// submit：假工位上报结果（任务 → verifying），但不跑验收器。doc 是结果文件的内容
// （nil = 成功的缺省结果文件）。传进来的必须是刚认领、还没 start 的任务（MarkRunning 只认 claimed → running，不幂等）。
// 结果文件就是协议里 Runner 必写的 job-result.json；验收断言只核 conclusion / steps 存在。
func (d *runDB) submit(workerID string, c *lease.ClaimedTask, doc *py.OD) {
	d.t.Helper()
	d.start(workerID, c)
	if doc == nil {
		doc = py.NewOD(
			"conclusion", "success",
			"steps", []any{py.NewOD("name", "run", "conclusion", "success")},
		)
	}
	conclusion, _ := doc.Get("conclusion")
	d.tx(func(tx pgx.Tx) {
		// 上报结果（report_result）：mark_verifying → record_result
		d.must(lease.MarkVerifying(d.ctx, tx, fencedAt(c, workerID), "artifacts/"+c.TaskID+"/artifact.bin"))
		summary := py.NewOD("success", conclusion == "success", "conclusion", conclusion, "result", doc)
		d.must(d.svc.Scheduler.RecordResult(d.ctx, tx, c.TaskID, summary, py.NewOD()))
	})
}

// verify：验收器一轮：按结论推进任务（verifying → completed / dead_letter …），
// 再走 run 的快路径。返回任务的最终状态。
func (d *runDB) verify(workerID string, c *lease.ClaimedTask, passed bool) string {
	d.t.Helper()
	final := ""
	d.tx(func(tx pgx.Tx) {
		var err error
		// 验收（verification）：apply_verification → settle_safe
		final, err = d.svc.Scheduler.ApplyVerification(d.ctx, tx, scheduler.VerificationSubmission{
			TaskID: c.TaskID, Passed: passed, WorkerID: workerID, FencingToken: c.FencingToken,
			Detail: py.NewOD(), Attempts: 0,
		})
		d.must(err)
		d.must(d.svc.SettleSafe(d.ctx, tx, c.TaskID, nil))
	})
	return final
}

// finish：假工位跑完一个作业：上报结果（→ verifying）→ 验收通过 → run 走快路径。
// 结果文件就是协议里 Runner 必写的 job-result.json；extra 并进结果文件（键、值成对给）。
// 与 handlers 相比只少了传产物那一步与几条任务侧的审计事件——run 的结论只看任务行的状态、错误与结果摘要。
func (d *runDB) finish(workerID string, c *lease.ClaimedTask, conclusion string, extra ...any) {
	d.t.Helper()
	d.submit(workerID, c, withOver(py.NewOD(
		"conclusion", conclusion,
		"steps", []any{py.NewOD("name", "run", "conclusion", conclusion)},
	), extra))
	if final := d.verify(workerID, c, true); final != "completed" {
		d.t.Fatalf("验收通过后任务应是 completed，得到 %s", final)
	}
}

// fail：report_failure 的分流（任务已被请求取消时按取消终结；不做凭证撤销那一步——
// 它与 run 编排无关）。返回任务的最终状态。
func (d *runDB) fail(workerID string, c *lease.ClaimedTask, errorText string, isInfra bool) string {
	d.t.Helper()
	final := ""
	d.tx(func(tx pgx.Tx) {
		task, err := d.svc.Scheduler.Get(d.ctx, tx, c.TaskID)
		d.must(err)
		if cancel := task.CancelRequest; cancel != nil && slices.Contains(runCancelPending, task.Status) {
			// 工位执行完收尾步骤之后的收场：按取消终结（不重试、不计次），原因取请求取消时给的那个
			d.must(lease.FinishCancelled(d.ctx, tx, fencedAt(c, workerID), cancelText(cancel.Reason)))
			final = domain.StatusDeadLetter
		} else {
			var deadline *time.Time
			if task.DeadlineAt != nil {
				at, err := time.Parse(time.RFC3339, *task.DeadlineAt)
				d.must(err)
				deadline = &at
			}
			final, err = lease.MarkFailed(d.ctx, tx, lease.Failure{
				Fenced:       fencedAt(c, workerID),
				Error:        errorText,
				IsInfraError: isInfra,
				MaxAttempts:  int(task.MaxAttempts),
				DeadlineAt:   deadline,
				Attempts:     int(task.Attempts),
			})
			d.must(err)
			// 请求取消恰好落在上面读任务与这次更新之间：任务被重排回了队列——带着取消请求的任务不回队列，
			// 直接按取消终结
			if task, err = d.svc.Scheduler.Get(d.ctx, tx, c.TaskID); err != nil {
				d.must(err)
			}
			if final == domain.StatusQueued && task.CancelRequest != nil {
				final, err = lease.Cancel(d.ctx, tx, c.TaskID, cancelText(task.CancelRequest.Reason), false)
				d.must(err)
			}
		}
		// 按取消终结的：作废它名下还没人审的审批请求
		if final == domain.StatusDeadLetter && task.CancelRequest != nil {
			if _, err := (&approval.Service{}).CancelForTask(d.ctx, tx, c.TaskID); err != nil {
				d.must(err)
			}
		}
		// 审计：按取消终结的记 task.cancelled，其余 task.failed
		eventType := audit.TaskFailed
		if final == domain.StatusDeadLetter && task.CancelRequest != nil {
			eventType = audit.TaskCancelled
		}
		_, err = audit.RecordTask(d.ctx, tx, c.TaskID, audit.Entry{
			Type: eventType, Actor: "worker:" + workerID,
			Payload: py.NewOD("error", truncateRunes(errorText, 500), "is_infra_error", isInfra, "final", final),
		})
		d.must(err)
		// 进了死信就就地推进它所属的 run（重排回队列的不算终态，推进函数自己会跳过）
		d.must(d.svc.SettleSafe(d.ctx, tx, c.TaskID, nil))
	})
	return final
}

// staleWriteRejected：旧主（fencing 已作废的工位）再回写应当被拒。
func (d *runDB) staleWriteRejected(what string, workerID string, c *lease.ClaimedTask) {
	d.t.Helper()
	d.tx(func(tx pgx.Tx) {
		if err := lease.MarkRunning(d.ctx, tx, fencedAt(c, workerID)); err == nil {
			d.t.Fatalf("%s：旧主的回写应当被拒", what)
		}
	})
}

// cancelTask：取消单个任务——scheduler.cancel → settle_safe(task_conclusion="cancelled")。
func (d *runDB) cancelTask(taskID, actor, reason string) *scheduler.Task {
	d.t.Helper()
	var out *scheduler.Task
	d.tx(func(tx pgx.Tx) {
		var err error
		out, err = d.svc.Scheduler.Cancel(d.ctx, tx, taskID, actor, reason)
		d.must(err)
		cancelled := "cancelled"
		d.must(d.svc.SettleSafe(d.ctx, tx, taskID, &cancelled))
	})
	return out
}

// taskChain：任务审计链上的事件序列。
func (d *runDB) taskChain(taskID string) []string {
	d.t.Helper()
	return chainTypes(d.eventsOf(taskID, ""))
}

// task：取一条任务的详情。
func (d *runDB) task(taskID string) *scheduler.Task {
	d.t.Helper()
	var out *scheduler.Task
	d.tx(func(tx pgx.Tx) {
		var err error
		out, err = d.svc.Scheduler.Get(d.ctx, tx, taskID)
		d.must(err)
	})
	return out
}

// ─────────────────────────────────────────────────────────────
// 取证（不经被测的 runs 服务）
// ─────────────────────────────────────────────────────────────

type chainEvent struct {
	Seq       int64
	EventType string
	Actor     string
	Payload   any
}

// chain：run 审计链上的事件（chain_id = "run:<run_id>"），断言 seq 升序且连续。
func (d *runDB) chain(runID string) []chainEvent {
	d.t.Helper()
	return d.eventsOf("run:"+runID, "")
}

// taskEvents：任务链上某类事件（任务链的 chain_id 就是 task_id 本身，没有前缀）。
func (d *runDB) taskEvents(taskID, eventType string) []chainEvent {
	d.t.Helper()
	return d.eventsOf(taskID, eventType)
}

func (d *runDB) eventsOf(chainID, eventType string) []chainEvent {
	d.t.Helper()
	out := []chainEvent{}
	d.tx(func(tx pgx.Tx) {
		query := "SELECT seq, event_type, actor, payload FROM audit_events WHERE chain_id = $1"
		args := []any{chainID}
		if eventType != "" {
			query += " AND event_type = $2"
			args = append(args, eventType)
		}
		rows, err := tx.Query(d.ctx, query+" ORDER BY seq", args...)
		d.must(err)
		defer rows.Close()
		for rows.Next() {
			var (
				e       chainEvent
				payload *string
			)
			d.must(rows.Scan(&e.Seq, &e.EventType, &e.Actor, &payload))
			e.Payload, err = decodeJSON(payload)
			d.must(err)
			out = append(out, e)
		}
		d.must(rows.Err())
	})
	if eventType == "" {
		for i, e := range out {
			if e.Seq != int64(i+1) {
				d.t.Fatalf("链 %s 的轨迹应按 seq 升序且连续，第 %d 条是 seq=%d", chainID, i+1, e.Seq)
			}
		}
	}
	return out
}

// chainIntact：哈希链可验。
func (d *runDB) chainIntact(runID string) {
	d.t.Helper()
	d.tx(func(tx pgx.Tx) {
		verdict, err := audit.VerifyChain(d.ctx, tx, "run:"+runID)
		d.must(err)
		if verdict == nil || !verdict.OK || verdict.Checked < 1 {
			d.t.Fatalf("run:%s 的审计链应当完好且至少核到 1 条：%+v", runID, verdict)
		}
	})
}

// count：SELECT count(*) 的结果。
func (d *runDB) count(table string) int64 {
	d.t.Helper()
	var n int64
	d.tx(func(tx pgx.Tx) {
		d.must(tx.QueryRow(d.ctx, "SELECT count(*) FROM "+table).Scan(&n))
	})
	return n
}

func chainTypes(events []chainEvent) []string {
	out := make([]string, 0, len(events))
	for _, e := range events {
		out = append(out, e.EventType)
	}
	return out
}

func chainActors(events []chainEvent) []string {
	out := make([]string, 0, len(events))
	for _, e := range events {
		out = append(out, e.Actor)
	}
	return out
}

// ─────────────────────────────────────────────────────────────
// 断言辅助
// ─────────────────────────────────────────────────────────────

// canon：值的规范 JSON 文本——对象按键名排序（比较与键序无关）。这里数字是 json.Number、时间是 ISO 文本，
// 所以比规范化之后的文本。
func canon(t *testing.T, v any) string {
	t.Helper()
	text, err := py.Dumps(v)
	if err != nil {
		t.Fatalf("值写不成 JSON（%T）：%v", v, err)
	}
	var tree any
	if err := json.Unmarshal([]byte(text), &tree); err != nil {
		t.Fatalf("JSON 解不开：%v（%s）", err, text)
	}
	out, err := json.Marshal(tree)
	if err != nil {
		t.Fatalf("JSON 写不回：%v", err)
	}
	return string(out)
}

// decodeWant：预期值（JSON 文本）→ 值。
func decodeWant(t *testing.T, want string) any {
	t.Helper()
	v, err := py.DecodeJSONOrdered([]byte(want))
	if err != nil {
		t.Fatalf("预期值不是合法 JSON：%s（%v）", want, err)
	}
	return v
}

// wantEq：got == want（want 是 JSON 文本）。
func wantEq(t *testing.T, what string, got any, want string) {
	t.Helper()
	sameJSON(t, what, got, decodeWant(t, want))
}

// sameJSON：两个值相等。
func sameJSON(t *testing.T, what string, got, want any) {
	t.Helper()
	if canon(t, got) != canon(t, want) {
		t.Fatalf("%s：得到 %s，应为 %s", what, canon(t, got), canon(t, want))
	}
}

// wantFields：got（对象）里 want 的每个键都在、值相等（want 是 JSON 文本；没写到的键不比）——
// 逐键的相等断言。
func wantFields(t *testing.T, what string, got any, want string) {
	t.Helper()
	od, ok := got.(*py.OD)
	if !ok {
		t.Fatalf("%s：不是对象（%T）", what, got)
	}
	w, ok := decodeWant(t, want).(*py.OD)
	if !ok {
		t.Fatalf("%s：预期值应当是对象：%s", what, want)
	}
	for _, key := range w.Keys {
		have, exists := od.Get(key)
		if !exists {
			t.Fatalf("%s：缺键 %q", what, key)
		}
		if canon(t, have) != canon(t, w.Vals[key]) {
			t.Fatalf("%s.%s：得到 %s，应为 %s", what, key, canon(t, have), canon(t, w.Vals[key]))
		}
	}
}

// wantMissing：对象里没有这个键。
func wantMissing(t *testing.T, what string, got any, key string) {
	t.Helper()
	od, ok := got.(*py.OD)
	if !ok {
		t.Fatalf("%s：不是对象（%T）", what, got)
	}
	if _, exists := od.Get(key); exists {
		t.Fatalf("%s：不该有键 %q", what, key)
	}
}

// jsonDig：按路径取值（字符串是字典的键，整数是列表下标）；路径走不通即测试失败。
// （workflow_test.go 的 dig 走的是值模型 *Dict，这里走的是 JSON 形状。）
func jsonDig(t *testing.T, v any, path ...any) any {
	t.Helper()
	for _, p := range path {
		switch step := p.(type) {
		case string:
			od, ok := v.(*py.OD)
			if !ok {
				t.Fatalf("要取键 %q 的值不是对象（%T）", step, v)
			}
			var exists bool
			if v, exists = od.Get(step); !exists {
				t.Fatalf("对象里没有键 %q", step)
			}
		case int:
			list, ok := v.([]any)
			if !ok || step >= len(list) {
				t.Fatalf("要取下标 %d 的值不是足够长的数组（%T）", step, v)
			}
			v = list[step]
		default:
			t.Fatalf("路径里只能是键（字符串）或下标（整数），得到 %T", p)
		}
	}
	return v
}

// jobsOf：run["jobs"]，每项当作对象。
func jobsOf(t *testing.T, run *py.OD) []*py.OD {
	t.Helper()
	list, _ := jsonDig(t, run, "jobs").([]any)
	out := make([]*py.OD, 0, len(list))
	for _, item := range list {
		od, ok := item.(*py.OD)
		if !ok {
			t.Fatalf("作业不是对象（%T）", item)
		}
		out = append(out, od)
	}
	return out
}

// byKey：{作业 id: 作业}。
func byKey(t *testing.T, run *py.OD) map[string]*py.OD {
	t.Helper()
	out := map[string]*py.OD{}
	for _, j := range jobsOf(t, run) {
		out[py.Str(jsonDig(t, j, "key"))] = j
	}
	return out
}

// conclusions：{作业 id: 结论}。
func conclusions(t *testing.T, run *py.OD) map[string]any {
	t.Helper()
	out := map[string]any{}
	for _, j := range jobsOf(t, run) {
		out[py.Str(jsonDig(t, j, "key"))] = jsonDig(t, j, "conclusion")
	}
	return out
}

// jobStates：{作业 id: (status, conclusion)}。
func jobStates(t *testing.T, run *py.OD) map[string][]any {
	t.Helper()
	out := map[string][]any{}
	for key, j := range byKey(t, run) {
		out[key] = []any{jsonDig(t, j, "status"), jsonDig(t, j, "conclusion")}
	}
	return out
}

// statInt：周期循环收到的返回值（{"expired": n, "settled": m}）里的一个计数。
func statInt(t *testing.T, stats any, key string) int64 {
	t.Helper()
	od, ok := stats.(*py.OD)
	if !ok {
		t.Fatalf("周期循环的返回值应是对象，得到 %T", stats)
	}
	v, _ := od.Get(key)
	switch n := v.(type) {
	case int:
		return int64(n)
	case int64:
		return n
	case json.Number:
		out, err := n.Int64()
		if err != nil {
			t.Fatalf("计数读不出来：%v", err)
		}
		return out
	}
	t.Fatalf("周期循环返回值里的 %s 不是整数：%T", key, v)
	return 0
}

// isNone：值是不是空。JSON 形状里的空值除了裸 nil，还有类型化的 nil 指针（scheduler.ISO(nil) 给的是 (*string)(nil)）。
func isNone(v any) bool {
	if v == nil {
		return true
	}
	rv := reflect.ValueOf(v)
	return rv.Kind() == reflect.Pointer && rv.IsNil()
}

// wantSet：值应当有（非空）。
func wantSet(t *testing.T, what string, v any) {
	t.Helper()
	if isNone(v) || !truthyJSON(v) {
		t.Fatalf("%s 应当有值，得到 %v", what, v)
	}
}

// wantNil：值应当是空。
func wantNil(t *testing.T, what string, v any) {
	t.Helper()
	if !isNone(v) {
		t.Fatalf("%s 应当是 None，得到 %v", what, v)
	}
}

// expectRunCode：领域错误、状态码、错误码相符。
func expectRunCode(t *testing.T, err error, code string, status int) *domain.Error {
	t.Helper()
	e, ok := domain.AsError(err)
	if !ok {
		t.Fatalf("应当是业务错误，得到 %T：%v", err, err)
	}
	if e.Code != code || e.Status != status {
		t.Fatalf("应为 (%s, %d)，得到 (%s, %d)——%s", code, status, e.Code, e.Status, e.Message)
	}
	return e
}

// expectValidation：pytest.raises(Validation)——422 validation_error。
func expectValidation(t *testing.T, err error) *domain.Error {
	t.Helper()
	return expectRunCode(t, err, pyErrValidation, 422)
}

// expectNotFound：pytest.raises(NotFound)——404 not_found。
func expectNotFound(t *testing.T, err error) *domain.Error {
	t.Helper()
	return expectRunCode(t, err, pyErrNotFound, 404)
}
