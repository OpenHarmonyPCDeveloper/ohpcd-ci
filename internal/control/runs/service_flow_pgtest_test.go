package runs

// 真 PG 的 run 编排测试——用例。场景与期望值逐条移植自原实现的库测试
// （test_run2 … test_run10b）。经 HTTP 才看得到的那部分——test_run1 的鉴权、重投响应头、状态码——留给路由那一段。
// 设施见 service_pgtest_test.go。

import (
	"cmp"
	"context"
	"encoding/json"
	"errors"
	"slices"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"

	"github.com/OpenHarmonyPCDeveloper/ohpcd-kernel/control/lease"
	"github.com/OpenHarmonyPCDeveloper/ohpcd-kernel/pgtest"
	"github.com/OpenHarmonyPCDeveloper/ohpcd-kernel/py"
)

// ─────────────────────────────────────────────────────────────
// 用例共用的小工具
// ─────────────────────────────────────────────────────────────

// seedDefaultWorker：Python 的 worker(env, …)——认 ci.actions、能力 linux + shell 的假工位。
func (d *runDB) seedDefaultWorker() string {
	d.t.Helper()
	var id string
	d.tx(func(tx pgx.Tx) { id = d.seedWorker(tx, []string{"linux", "shell"}, `["ci.actions"]`) })
	return id
}

// createErr：建一个 run，只要它报的错（入参校验的用例用；没报错 → nil）。
func (d *runDB) createErr(event *py.OD, content string, o createOpts) error {
	_, err := runTx(d, func(tx pgx.Tx) (struct{}, error) {
		_, _, _, err := d.svc.CreateRun(d.ctx, tx, d.input(event, content, o))
		return struct{}{}, err
	})
	return err
}

func runIDOf(t *testing.T, run *py.OD) string {
	t.Helper()
	return py.Str(jsonDig(t, run, "run_id"))
}

func taskIDOf(t *testing.T, job *py.OD) string {
	t.Helper()
	return py.Str(jsonDig(t, job, "task_id"))
}

// jsonIs：值是否就等于这个预期（JSON 文本）。
func jsonIs(t *testing.T, got any, want string) bool {
	t.Helper()
	return canon(t, got) == canon(t, decodeWant(t, want))
}

// withoutKeys：对象的副本，去掉几个键——CreateRun / CancelRun 返回的 run 不带事件与每一次尝试的记录，
// 详情多一个 event 键和一个 attempts 键。
func withoutKeys(t *testing.T, od *py.OD, keys ...string) *py.OD {
	t.Helper()
	out := py.NewOD()
	for _, key := range od.Keys {
		if !slices.Contains(keys, key) {
			out.Set(key, od.Vals[key])
		}
	}
	return out
}

// numOf：JSON 形状里的整数（json.Number）。
func numOf(t *testing.T, v any) int64 {
	t.Helper()
	n, ok := v.(json.Number)
	if !ok {
		t.Fatalf("应当是数字，得到 %T：%v", v, v)
	}
	out, err := n.Int64()
	if err != nil {
		t.Fatalf("数字读不出来：%v", err)
	}
	return out
}

// jobBrief：[(作业 id, 状态, 有没有任务, 展示位置)]，按展示顺序——Python 里对 by_key(run).items() 的那串推导。
func jobBrief(t *testing.T, run *py.OD) []any {
	t.Helper()
	out := []any{}
	for _, j := range jobsOf(t, run) {
		out = append(out, []any{jsonDig(t, j, "key"), jsonDig(t, j, "status"), jsonDig(t, j, "task_id") != nil, jsonDig(t, j, "position")})
	}
	return out
}

// ─────────────────────────────────────────────────────────────
// R2 建 run → 跑完 → 重放
// ─────────────────────────────────────────────────────────────

func TestRun2_CreateExecuteCompleteAndReplay(t *testing.T) {
	d := newRunDB(t)
	worker := d.seedDefaultWorker()

	got := d.create(pushEvent("d-2a"), helloWF, createOpts{})
	if !got.ok || got.reason != nil {
		t.Fatalf("首次投递应当新建 run 且不带备注：created=%v reason=%s", got.ok, reasonText(got.reason))
	}
	run := got.run
	rid := runIDOf(t, run)
	wantFields(t, "新建的 run", run, `{
		"status": "queued", "conclusion": null, "run_number": 1,
		"repo_full_name": "ohpcd/demo", "provider": "atomgit",
		"event_name": "push", "workflow_path": ".github/workflows/ci.yml",
		"head_sha": "`+pySHA+`", "head_ref": "refs/heads/main",
		"completed_at": null
	}`)
	// 首个作业一排队 run 就算开始（同 GitHub 的 run_started_at）；等放行的 run 则先不算
	wantSet(t, "run.started_at", jsonDig(t, run, "started_at"))
	brief := []any{}
	for _, j := range jobsOf(t, run) {
		brief = append(brief, []any{jsonDig(t, j, "key"), jsonDig(t, j, "status"), jsonDig(t, j, "needs"), jsonDig(t, j, "position")})
	}
	wantEq(t, "新建 run 的作业", brief, `[["hello", "queued", [], 0]]`)
	job := jobsOf(t, run)[0]
	wantNil(t, "作业的结论", jsonDig(t, job, "conclusion"))
	wantNil(t, "作业的结果", jsonDig(t, job, "result"))

	// 作业 ↔ 任务：一条 ci.actions 任务，强隔离、不带凭证、不重试、幂等键挂在 run 上
	task := d.task(taskIDOf(t, job))
	if task.Type == nil || *task.Type != "ci.actions" || task.Status != "queued" {
		t.Fatalf("任务应是排队中的 ci.actions：type=%v status=%s", task.Type, task.Status)
	}
	if task.IsolationRequirement != "strong" || !jsonIs(t, task.CredentialsScope, `[]`) {
		t.Fatalf("任务应强隔离、不带凭证：%s %s", task.IsolationRequirement, canon(t, task.CredentialsScope))
	}
	if task.MaxAttempts != 1 || !jsonIs(t, task.CapabilitiesRequired, `["linux"]`) {
		t.Fatalf("任务不该重试、要 linux 能力：max_attempts=%d %s", task.MaxAttempts, canon(t, task.CapabilitiesRequired))
	}
	if task.IdempotencyKey == nil || *task.IdempotencyKey != "run:"+rid+":"+py.Str(jsonDig(t, job, "job_id")) {
		t.Fatalf("任务的幂等键应挂在 run 上：%v", task.IdempotencyKey)
	}
	// 排队 24h + 作业超时 6h + 余量 15min
	if task.DeadlineAt == nil {
		t.Fatal("任务必须带截止时间")
	}
	deadline, err := time.Parse(time.RFC3339, *task.DeadlineAt)
	d.must(err)
	if hours := deadline.Sub(time.Now().UTC()).Hours(); !(30 < hours && hours < 31) {
		t.Fatalf("截止时间应在 30–31 小时之后：%.2f 小时", hours)
	}
	wantFields(t, "任务的 github 上下文", jsonDig(t, task.Payload, "job", "context", "github"), `{
		"run_number": 1, "run_id": "`+rid+`", "repository": "ohpcd/demo",
		"ref": "refs/heads/main", "event_name": "push", "job": "hello"
	}`)
	wantEq(t, "作业要交的结果文件", jsonDig(t, task.Payload, "job", "artifact"), `{"path": ".ohpcd-ci/job-result.json"}`)
	wantEq(t, "验收断言", jsonDig(t, task.Payload, "acceptance", "artifact", "required"), `true`)
	created := d.taskEvents(task.TaskID, "task.created")
	if len(created) != 1 || created[0].Actor != "run:"+rid {
		t.Fatalf("task.created 应恰有一条、主体是 run：%d 条 %v", len(created), chainActors(created))
	}
	wantFields(t, "task.created 的载荷", created[0].Payload, `{"run_id": "`+rid+`", "job": "hello"}`)

	// 不认 ci.actions 的工位、没有 linux 能力的工位都领不到
	var oldTimer, windowsOnly string
	d.tx(func(tx pgx.Tx) {
		oldTimer = d.seedWorker(tx, []string{"linux", "shell"}, `["wish.adapt"]`)
		windowsOnly = d.seedWorker(tx, []string{"windows", "shell"}, `["ci.actions"]`)
	})
	if c := d.claim(oldTimer); c != nil {
		t.Fatal("不认 ci.actions 的工位领不到")
	}
	if c := d.claim(windowsOnly); c != nil {
		t.Fatal("没有 linux 能力的工位领不到")
	}

	// 假工位认领 → 作业 / run 都是 in_progress
	c := d.claim(worker)
	if c == nil || c.TaskID != task.TaskID {
		t.Fatalf("假工位应领到这个作业的任务：%v", c)
	}
	wantEq(t, "任务的步骤", jsonDig(t, c.Payload, "job", "steps", 0, "run"), `"echo hello"`)
	run = d.detail(rid)
	wantEq(t, "认领后的 run", jsonDig(t, run, "status"), `"in_progress"`)
	wantEq(t, "认领后的作业", jsonDig(t, jobsOf(t, run)[0], "status"), `"in_progress"`)

	d.finish(worker, c, "success")
	run = d.detail(rid)
	wantFields(t, "跑完的 run", run, `{"status": "completed", "conclusion": "success"}`)
	wantSet(t, "run.started_at", jsonDig(t, run, "started_at"))
	wantSet(t, "run.completed_at", jsonDig(t, run, "completed_at"))
	j := jobsOf(t, run)[0]
	wantFields(t, "跑完的作业", j, `{"status": "completed", "conclusion": "success"}`)
	wantEq(t, "作业结果的结论", jsonDig(t, j, "result", "conclusion"), `"success"`)
	wantEq(t, "作业的 outputs", jsonDig(t, j, "outputs"), `{}`)
	wantNil(t, "作业的 error", jsonDig(t, j, "error"))
	wantEq(t, "详情里的事件", jsonDig(t, run, "event", "delivery_id"), `"d-2a"`)
	// 任务侧：completed；attempts 计的是失败次数，一次跑完 = 0
	task = d.task(task.TaskID)
	if task.Status != "completed" || task.Attempts != 0 || task.Error != nil {
		t.Fatalf("任务应 completed、attempts=0、没有 error：%s %d %v", task.Status, task.Attempts, task.Error)
	}
	if got := d.claim(worker); got != nil {
		t.Fatal("跑完的作业不该再被领到")
	}

	// 审计：run 自己的链，三条，哈希链可验
	events := d.chain(rid)
	wantEq(t, "run 链", chainTypes(events), `["run.created", "run.job_completed", "run.completed"]`)
	wantEq(t, "run 链的主体", chainActors(events), `["service:ingress", "control", "control"]`)
	wantFields(t, "run.created 的载荷", events[0].Payload, `{"jobs": 1, "run_number": 1, "event_name": "push"}`)
	wantMissing(t, "run.created 的载荷", events[0].Payload, "approval_required")
	wantFields(t, "run.job_completed 的载荷", events[1].Payload,
		`{"job": "hello", "conclusion": "success", "task_id": "`+task.TaskID+`"}`)
	// 结束事件的载荷带尝试号：重新运行后同一次构建会有多条，靠它区分是第几次
	wantEq(t, "run.completed 的载荷", events[2].Payload, `{"conclusion": "success", "attempt": 1}`)
	d.chainIntact(rid)

	// 重放：同一投递 → 同一个 run、不再写审计；换谁重投都一样
	for _, actor := range []string{svcActor, adminActor} {
		again := d.create(pushEvent("d-2a"), helloWF, createOpts{actor: actor})
		if again.ok || !jsonIs(t, again.reason, `"duplicate"`) {
			t.Fatalf("%s 重投应当拿回同一个 run 而不是新建：created=%v reason=%s", actor, again.ok, reasonText(again.reason))
		}
		// Python 那边比的是 HTTP 应答（接口层建完 / 取消完会再读一次详情，形状同详情）；Go 这边直接调服务层，
		// 服务层的回包是 _with_jobs 的形状：不带事件，也不带每一次尝试的记录；工作流此刻是启用还是停用
		// （workflow_state）只在详情里有
		sameJSON(t, "重投拿回的 run", again.run, withoutKeys(t, run, "event", "attempts", "workflow_state"))
	}
	if d.count("runs") != 1 || d.count("tasks") != 1 || len(d.chain(rid)) != 3 {
		t.Fatalf("重投不该再写东西：runs=%d tasks=%d 审计=%d", d.count("runs"), d.count("tasks"), len(d.chain(rid)))
	}

	// 新投递 → run_number 递增；列表 / 过滤 / 作业列表
	third := d.newRun(pushEvent("d-2b"), helloWF, nil, createOpts{})
	wantEq(t, "新投递的 run_number", jsonDig(t, third, "run_number"), `2`)
	listing, err := d.listRuns(nil)
	d.must(err)
	if listing.total != 2 {
		t.Fatalf("列表总数应为 2：%d", listing.total)
	}
	brief = []any{}
	for _, item := range listing.items {
		brief = append(brief, []any{jsonDig(t, item, "run_number"), jsonDig(t, item, "status"), jsonDig(t, item, "conclusion"), jsonDig(t, item, "jobs")})
	}
	wantEq(t, "列表", brief, `[
		[2, "queued", null, {"total": 1, "completed": 0}],
		[1, "completed", "success", {"total": 1, "completed": 1}]
	]`)
	// 分页：limit / offset 照给；总数不受影响
	page, err := d.listRuns(map[string]string{"limit": "1", "offset": "1"})
	d.must(err)
	if page.total != 2 || len(page.items) != 1 || !jsonIs(t, jsonDig(t, page.items[0], "run_number"), `1`) {
		t.Fatalf("第二页应只剩最早的那个 run：total=%d items=%v", page.total, page.items)
	}
	jobs, err := d.listJobs(rid)
	d.must(err)
	names := []any{}
	for _, item := range jobs {
		names = append(names, jsonDig(t, item, "name"))
	}
	wantEq(t, "作业列表", names, `["hello"]`)
	_, err = d.getRun(pgtest.NewID(t))
	expectNotFound(t, err)
	_, err = d.listJobs(pgtest.NewID(t))
	expectNotFound(t, err)
	_, err = d.getRun("not-a-uuid")
	expectValidation(t, err)
	done, err := d.listRuns(map[string]string{"status": "completed"})
	d.must(err)
	if done.total != 1 || len(done.items) != 1 || runIDOf(t, done.items[0]) != rid {
		t.Fatalf("status=completed 应只剩跑完的那个：total=%d items=%v", done.total, done.items)
	}
	for filters, want := range map[string]string{"conclusion": "failure", "repo_id": pgtest.NewID(t)} {
		got, err := d.listRuns(map[string]string{filters: want})
		d.must(err)
		if got.total != 0 {
			t.Fatalf("%s=%s 不该有 run：%d", filters, want, got.total)
		}
	}
	// in_progress 是读时派生的，但可以单独过滤：此刻没有任务在工位手里，所以是 0 条
	running, err := d.listRuns(map[string]string{"status": "in_progress"})
	d.must(err)
	if running.total != 0 || len(running.items) != 0 {
		t.Fatalf("status=in_progress 此刻不该有 run：total=%d items=%v", running.total, running.items)
	}
	for filters, want := range map[string]string{"repo_id": "not-a-uuid", "status": "running", "conclusion": "oops"} {
		_, err = d.listRuns(map[string]string{filters: want})
		expectValidation(t, err)
	}
}

// R2b 同一投递并发重投：只建一个 run、一条任务、一条审计。
func TestRun2B_ConcurrentRedeliveriesMakeOneRun(t *testing.T) {
	d := newRunDB(t)
	worker := d.seedDefaultWorker()

	type outcome struct {
		ok     bool
		reason *string
		run    *py.OD
		err    error
	}
	outcomes := make([]outcome, 4)
	ctx, cancel := context.WithTimeout(d.ctx, 30*time.Second)
	defer cancel()
	var wg sync.WaitGroup
	for i := range outcomes {
		wg.Add(1)
		go func(i int) {
			defer wg.Done()
			// 各开各的事务（Python 那边是四个并发请求）
			tx, err := d.pool.Begin(ctx)
			if err != nil {
				outcomes[i].err = err
				return
			}
			ok, reason, run, err := d.svc.CreateRun(ctx, tx, d.input(pushEvent("d-2b"), helloWF, createOpts{}))
			if err != nil {
				_ = tx.Rollback(ctx)
				outcomes[i].err = err
				return
			}
			if err = tx.Commit(ctx); err != nil {
				outcomes[i].err = err
				return
			}
			outcomes[i] = outcome{ok: ok, reason: reason, run: run}
		}(i)
	}
	wg.Wait()

	ids := map[string]int{}
	createdCount := 0
	for i, o := range outcomes {
		d.must(o.err)
		if o.run == nil {
			t.Fatalf("第 %d 个重投没拿到 run：%+v", i, o)
		}
		ids[runIDOf(t, o.run)]++
		if o.ok {
			createdCount++
		} else if !jsonIs(t, o.reason, `"duplicate"`) {
			t.Fatalf("第 %d 个重投应当是 duplicate：created=%v reason=%s", i, o.ok, reasonText(o.reason))
		}
	}
	if len(ids) != 1 || createdCount != 1 {
		t.Fatalf("并发重投只该建一个 run：%d 个 run、%d 个 created", len(ids), createdCount)
	}
	for rid := range ids {
		if d.count("tasks") != 1 || len(d.chain(rid)) != 1 {
			t.Fatalf("并发重投只该有一条任务、一条审计：tasks=%d 审计=%d", d.count("tasks"), len(d.chain(rid)))
		}
		c := d.claim(worker)
		if c == nil {
			t.Fatal("假工位应领到任务")
		}
		d.finish(worker, c, "success")
		wantEq(t, "跑完的 run", jsonDig(t, d.detail(rid), "conclusion"), `"success"`)
	}
}

// 仓库停用、接入到期之后，事件不再为它建 run（reason=repository_inactive）；重投的投递回到原来的 run；
// 恢复之后照常。按仓库密钥的投递在接入层就被拒了，这里管的是另外两条路：用实例级密钥的投递
// （接入层不查仓库状态）、接入层对账补建的事件。
// Python：test_run2c_suspended_or_expired_repository_stops_new_runs
func TestRun2C_SuspendedOrExpiredRepositoryStopsNewRuns(t *testing.T) {
	d := newRunDB(t)
	first := d.newRun(pushEvent("d-2c-a"), helloWF, nil, createOpts{})
	rid := runIDOf(t, first)
	setRepo := func(setting string) {
		d.shared.ExecSQL("UPDATE repositories SET "+setting+
			" WHERE repo_id = (SELECT repo_id FROM runs WHERE run_id = $1)", rid)
	}

	// 管理员停用这个仓库：新事件不建 run、不建任务
	setRepo("status = 'suspended'")
	refused := d.create(pushEvent("d-2c-b"), helloWF, createOpts{})
	if refused.ok || refused.run != nil || !jsonIs(t, refused.reason, `"repository_inactive"`) {
		t.Fatalf("仓库停用后新事件不应建 run：created=%v reason=%s run=%v", refused.ok, reasonText(refused.reason), refused.run)
	}
	// 停用之前建出来的 run 不受影响：重投回到它，详情照旧看得到
	again := d.create(pushEvent("d-2c-a"), helloWF, createOpts{})
	if again.ok || !jsonIs(t, again.reason, `"duplicate"`) {
		t.Fatalf("停用后重投应当拿回原来的 run：created=%v reason=%s", again.ok, reasonText(again.reason))
	}
	// Python 那边比的是接口应答（详情的形状）；这里服务层的回包同上（见 TestRun2），比其余的键
	sameJSON(t, "重投拿回的 run", again.run, withoutKeys(t, d.detail(rid), "event", "attempts", "workflow_state"))
	if runIDOf(t, d.detail(rid)) != rid || d.count("runs") != 1 || d.count("tasks") != 1 {
		t.Fatalf("停用后重投不该再建东西：runs=%d tasks=%d", d.count("runs"), d.count("tasks"))
	}

	// 恢复之后照常
	setRepo("status = 'approved'")
	second := d.newRun(pushEvent("d-2c-c"), helloWF, nil, createOpts{})
	secondNumber, err := strconv.Atoi(py.Str(jsonDig(t, second, "run_number")))
	d.must(err)
	firstNumber, err := strconv.Atoi(py.Str(jsonDig(t, first, "run_number")))
	d.must(err)
	if secondNumber != firstNumber+1 {
		t.Fatalf("恢复后新建的 run_number 应为 %d（上一个 + 1），实际 %d", firstNumber+1, secondNumber)
	}

	// 接入到期：同样不建
	setRepo("expires_at = now() - interval '1 minute'")
	expired := d.create(pushEvent("d-2c-d"), helloWF, createOpts{})
	if expired.ok || expired.run != nil || !jsonIs(t, expired.reason, `"repository_inactive"`) {
		t.Fatalf("仓库到期后新事件不应建 run：created=%v reason=%s run=%v", expired.ok, reasonText(expired.reason), expired.run)
	}
	if d.count("runs") != 2 {
		t.Fatalf("到期后不该再建 run：runs=%d", d.count("runs"))
	}
}

// ─────────────────────────────────────────────────────────────
// R3 不触发 / 写法不支持 / 入参校验
// ─────────────────────────────────────────────────────────────

func TestRun3_FiltersStartupFailureAndValidation(t *testing.T) {
	d := newRunDB(t)

	// `on` 不匹配：不建任何东西，reason 说明是哪条过滤挡的
	for _, c := range []struct {
		event *py.OD
		why   string
	}{
		{pushEvent("d-3a", "ref", "refs/heads/dev"), "branches"},
		{pushEvent("d-3b", "name", "schedule"), "event_name"},
	} {
		got := d.create(c.event, onlyMainWF, createOpts{})
		if got.ok || !jsonIs(t, got.reason, `"`+c.why+`"`) || got.run != nil {
			t.Fatalf("被 %s 过滤挡下：created=%v reason=%s run=%v", c.why, got.ok, reasonText(got.reason), got.run)
		}
	}
	if d.count("runs") != 0 || d.count("tasks") != 0 {
		t.Fatalf("不触发不该建任何东西：runs=%d tasks=%d", d.count("runs"), d.count("tasks"))
	}

	// 写法不在子集内（作业级 concurrency）：照样建 run，startup_failure 结案并写明原因，不建任务
	run := d.newRun(pushEvent("d-3c"), jobConcurrencyWF, "startup_failure", createOpts{})
	rid := runIDOf(t, run)
	wantFields(t, "startup_failure 的 run", run, `{"status": "completed", "conclusion": "startup_failure", "jobs": []}`)
	wantNil(t, "run.started_at（没有作业开始过）", jsonDig(t, run, "started_at"))
	if errText := py.Str(jsonDig(t, run, "error")); !strings.Contains(errText, "jobs.hello.concurrency") {
		t.Fatalf("错误里应写明是 jobs.hello.concurrency 写法：%s", errText)
	}
	events := d.chain(rid)
	wantEq(t, "run 链", chainTypes(events), `["run.created", "run.completed"]`)
	wantFields(t, "run.created 的载荷", events[0].Payload, `{"jobs": 0}`)
	wantFields(t, "run.completed 的载荷", events[1].Payload, `{"conclusion": "startup_failure"}`)
	d.chainIntact(rid)
	if d.count("tasks") != 0 {
		t.Fatalf("startup_failure 不该建任务：%d", d.count("tasks"))
	}

	// 入参：事件形状、路径穿越、仓库二选一
	someRepo := pgtest.NewID(t)
	for _, c := range []struct {
		what  string
		event *py.OD
		opts  createOpts
	}{
		{"投递号带空格", pushEvent("d 3d"), createOpts{}},
		{"raw 事件体过大", pushEvent("d-3e", "raw", py.NewOD("big", strings.Repeat("x", 70000))), createOpts{}},
		{"路径穿越", pushEvent("d-3f"), createOpts{path: "../x.yml"}},
		{"绝对路径", pushEvent("d-3g"), createOpts{path: "/etc/x.yml"}},
		{"仓库给了两个", pushEvent("d-3h"), createOpts{repoID: &someRepo, both: true}},
		{"仓库没给", pushEvent("d-3i"), createOpts{noRepo: true}},
		{"repo_id 不是 UUID", pushEvent("d-3j"), createOpts{noRepo: true, repoID: py.Strp("not-a-uuid")}},
		{"事件名不在清单里", pushEvent("d-3l", "name", "check_run"), createOpts{}},
	} {
		err := d.createErr(c.event, helloWF, c.opts)
		if err == nil {
			t.Fatalf("%s：应当 422", c.what)
		}
		expectValidation(t, err)
	}
	ghost := pgtest.NewID(t)
	expectNotFound(t, d.createErr(pushEvent("d-3k"), helloWF, createOpts{noRepo: true, repoID: &ghost}))

	// paths 过滤：带变更文件就按文件判；事件没带变更文件判不了 → 照常触发，备注记进审计
	got := d.create(pushEvent("d-3m0", "changed_files", []any{"docs/a.md"}), pathsWF, createOpts{})
	if got.ok || !jsonIs(t, got.reason, `"paths"`) || got.run != nil {
		t.Fatalf("变更文件不在 paths 里不该触发：created=%v reason=%s", got.ok, reasonText(got.reason))
	}
	run = d.newRun(pushEvent("d-3n"), pathsWF, nil, createOpts{})
	wantFields(t, "run.created 的载荷", d.chain(runIDOf(t, run))[0].Payload, `{"trigger_note": "changed_files_unknown"}`)

	// repo_id 路径：先登记仓库，再引用
	var repoID string
	d.tx(func(tx pgx.Tx) {
		repo, err := d.svc.repo().UpsertRepository(d.ctx, tx, d.tenant, "atomgit", "ohpcd/demo", svcActor)
		d.must(err)
		repoID = repo.RepoID
	})
	run = d.newRun(pushEvent("d-3m"), helloWF, nil, createOpts{noRepo: true, repoID: &repoID})
	wantFields(t, "按 repo_id 建的 run", run, `{"repo_id": "`+repoID+`", "repo_full_name": "ohpcd/demo", "run_number": 3}`)
}

// ─────────────────────────────────────────────────────────────
// R4 作业依赖：needs / skipped / always()
// ─────────────────────────────────────────────────────────────

func TestRun4_NeedsChain(t *testing.T) {
	d := newRunDB(t)
	worker := d.seedDefaultWorker()

	run := d.newRun(pushEvent("d-4a"), chainWF, nil, createOpts{})
	rid := runIDOf(t, run)
	wantEq(t, "依赖链的初始状态", jobBrief(t, run), `[
		["build", "queued", true, 0], ["test", "waiting", false, 1], ["deploy", "waiting", false, 2]
	]`)

	// build 失败 → test 跟着跳过；deploy（always()）照跑
	c := d.claim(worker)
	if c == nil || c.TaskID != taskIDOf(t, byKey(t, run)["build"]) {
		t.Fatalf("假工位应先领到 build：%v", c)
	}
	d.finish(worker, c, "failure")
	run = d.detail(rid)
	// deploy 的任务已建、还没被领：没有作业在跑 → run 是 queued（同 GitHub：排队中）
	wantFields(t, "build 失败后的 run", run, `{"status": "queued", "conclusion": null}`)
	wantEq(t, "build 失败后的作业", jobStates(t, run), `{
		"build": ["completed", "failure"], "test": ["completed", "skipped"], "deploy": ["queued", null]
	}`)
	// 步骤失败不是任务失败：任务是 completed（结论在结果里），不计失败次数，也不重试
	task := d.task(c.TaskID)
	if task.Status != "completed" || task.Attempts != 0 {
		t.Fatalf("步骤失败的任务应 completed、attempts=0：%s %d", task.Status, task.Attempts)
	}
	wantEq(t, "结果摘要里的结论", jsonDig(t, task.ResultSummary, "conclusion"), `"failure"`)

	c = d.claim(worker)
	if c == nil || c.TaskID != taskIDOf(t, byKey(t, run)["deploy"]) { // run 是刚取的：deploy 这时才有任务
		t.Fatalf("假工位应接着领到 deploy：%v", c)
	}
	d.finish(worker, c, "success")
	run = d.detail(rid)
	wantFields(t, "跑完的 run", run, `{"status": "completed", "conclusion": "failure"}`)
	wantEq(t, "结论", conclusions(t, run), `{"build": "failure", "test": "skipped", "deploy": "success"}`)
	events := d.chain(rid)
	wantEq(t, "run 链", chainTypes(events), `[
		"run.created", "run.job_completed", "run.job_skipped", "run.job_completed", "run.completed"
	]`)
	wantFields(t, "run.job_skipped 的载荷", events[2].Payload, `{"job": "test", "conclusion": "skipped", "task_id": null}`)
	d.chainIntact(rid)

	// 全绿：上游声明的 outputs 传给下游（没声明的不留）
	run = d.newRun(pushEvent("d-4b"), chainWF, nil, createOpts{})
	rid = runIDOf(t, run)
	c = d.claim(worker)
	if c == nil || c.TaskID != taskIDOf(t, byKey(t, run)["build"]) {
		t.Fatalf("假工位应先领到 build：%v", c)
	}
	d.finish(worker, c, "success", "outputs", py.NewOD("ver", "1.2.3", "undeclared", "x"))
	run = d.detail(rid)
	wantEq(t, "只留声明过的 outputs", jsonDig(t, byKey(t, run)["build"], "outputs"), `{"ver": "1.2.3"}`)
	c = d.claim(worker)
	if c == nil || c.TaskID != taskIDOf(t, byKey(t, run)["test"]) {
		t.Fatalf("假工位应接着领到 test：%v", c)
	}
	// needs 上下文与 GitHub 同形：needs.<job>.result / .outputs，只含它依赖的作业
	wantEq(t, "test 任务的 needs 上下文", jsonDig(t, c.Payload, "job", "context", "needs"),
		`{"build": {"result": "success", "outputs": {"ver": "1.2.3"}}}`)
	d.finish(worker, c, "success")
	run = d.detail(rid) // test 跑完 deploy 才建任务
	c = d.claim(worker)
	if c == nil || c.TaskID != taskIDOf(t, byKey(t, run)["deploy"]) {
		t.Fatalf("假工位应最后领到 deploy：%v", c)
	}
	d.finish(worker, c, "success")
	run = d.detail(rid)
	wantFields(t, "全绿的 run", run, `{"status": "completed", "conclusion": "success"}`)
	wantEq(t, "结论", conclusions(t, run), `{"build": "success", "test": "success", "deploy": "success"}`)
}

// 作业级 continue-on-error：risky 失败仍标 failure，但对下游算 success——after 照跑，
// failure() 不成立（on_failure 跳过），run 不因此失败
func TestRun4B_ContinueOnErrorJobLetsDownstreamRun(t *testing.T) {
	newRunDB(t) // 没给连接串时整个测试按预期跳过
	for _, soft := range []string{"failure", "timed_out"} {
		t.Run(soft, func(t *testing.T) {
			d := newRunDB(t)
			worker := d.seedDefaultWorker()
			run := d.newRun(pushEvent("d-4b-"+soft), softJobWF, nil, createOpts{})
			rid := runIDOf(t, run)
			c := d.claim(worker)
			if c == nil || c.TaskID != taskIDOf(t, byKey(t, run)["risky"]) {
				t.Fatalf("假工位应先领到 risky：%v", c)
			}
			d.finish(worker, c, soft)
			run = d.detail(rid)
			wantFields(t, "risky 软失败后的 run", run, `{"status": "queued", "conclusion": null}`)
			wantEq(t, "risky 软失败后的作业", jobStates(t, run), `{
				"risky": ["completed", "`+soft+`"],
				"after": ["queued", null],
				"on_failure": ["completed", "skipped"]
			}`)
			c = d.claim(worker)
			if c == nil || c.TaskID != taskIDOf(t, byKey(t, run)["after"]) {
				t.Fatalf("假工位应接着领到 after：%v", c)
			}
			// 下游眼里的 needs.risky.result 是 success（GitHub 同形：失败被 continue-on-error 折成 success）
			wantEq(t, "after 任务的 needs 上下文", jsonDig(t, c.Payload, "job", "context", "needs"),
				`{"risky": {"result": "success", "outputs": {}}}`)
			d.finish(worker, c, "success")
			run = d.detail(rid)
			wantFields(t, "跑完的 run", run, `{"status": "completed", "conclusion": "success"}`)
			wantEq(t, "结论", conclusions(t, run), `{"risky": "`+soft+`", "after": "success", "on_failure": "skipped"}`)
			d.chainIntact(rid)
		})
	}
}

// needs 只看声明的依赖：旁支作业（broken）失败不影响不相干的下游（after 只依赖 risky）。
// 回归：_advance 曾把所有已完成作业的结果都塞进 needs，broken 一失败 after 就被跳掉
func TestRun4C_UnrelatedFailureDoesNotSkipDownstream(t *testing.T) {
	d := newRunDB(t)
	worker := d.seedDefaultWorker()

	run := d.newRun(pushEvent("d-4c"), sideJobWF, nil, createOpts{})
	rid := runIDOf(t, run)
	for range 2 { // 两个根作业各领一次，领到哪个就按哪个的身份失败
		c := d.claim(worker)
		if c == nil || !slices.Contains([]string{"broken", "risky"}, py.Str(jsonDig(t, c.Payload, "job", "id"))) {
			t.Fatalf("假工位应领到两个根作业之一：%v", c)
		}
		d.finish(worker, c, "failure")
	}
	run = d.detail(rid)
	wantEq(t, "两个根作业都失败后的作业", jobStates(t, run), `{
		"broken": ["completed", "failure"],
		"risky": ["completed", "failure"],
		"after": ["queued", null],
		"on_broken": ["queued", null]
	}`)
	seen := map[string]any{}
	for range 2 {
		c := d.claim(worker)
		if c == nil {
			t.Fatal("假工位应领到下游作业")
		}
		key := py.Str(jsonDig(t, c.Payload, "job", "id"))
		// needs 上下文只有各自声明的依赖：after 看不到 broken，on_broken 看不到 risky
		seen[key] = jsonDig(t, c.Payload, "job", "context", "needs")
		d.finish(worker, c, "success")
	}
	wantEq(t, "各自声明的 needs 上下文", seen, `{
		"after": {"risky": {"result": "success", "outputs": {}}},
		"on_broken": {"broken": {"result": "failure", "outputs": {}}}
	}`)
	run = d.detail(rid)
	wantFields(t, "跑完的 run", run, `{"status": "completed", "conclusion": "failure"}`)
	wantEq(t, "结论", conclusions(t, run),
		`{"broken": "failure", "risky": "failure", "after": "success", "on_broken": "success"}`)
	d.chainIntact(rid)
}

// ─────────────────────────────────────────────────────────────
// R5 /fail：作业失败不重试；基础设施错误照常重排
// ─────────────────────────────────────────────────────────────

func TestRun5_RunnerFailures(t *testing.T) {
	d := newRunDB(t)
	worker := d.seedDefaultWorker()

	run := d.newRun(pushEvent("d-5a"), helloWF, nil, createOpts{})
	rid, taskID := runIDOf(t, run), taskIDOf(t, jobsOf(t, run)[0])
	c := d.claimStart(worker)
	if final := d.fail(worker, c, "runner crashed", false); final != "dead_letter" {
		t.Fatalf("作业失败应进死信：%s", final)
	}
	run = d.detail(rid)
	wantFields(t, "run", run, `{"status": "completed", "conclusion": "failure"}`)
	wantFields(t, "作业", jobsOf(t, run)[0], `{"conclusion": "failure", "error": "runner crashed"}`)
	task := d.task(taskID)
	if task.Status != "dead_letter" || task.Attempts != 1 {
		t.Fatalf("任务应 dead_letter、attempts=1：%s %d", task.Status, task.Attempts)
	}
	if got := d.claim(worker); got != nil {
		t.Fatal("CI 作业失败不重试")
	}

	// 基础设施错误：任务回队列（不计次），作业不动
	run = d.newRun(pushEvent("d-5b"), helloWF, nil, createOpts{})
	rid, taskID = runIDOf(t, run), taskIDOf(t, jobsOf(t, run)[0])
	c = d.claimStart(worker)
	if final := d.fail(worker, c, "no disk", true); final != "queued" {
		t.Fatalf("基础设施错误应回队列：%s", final)
	}
	run = d.detail(rid)
	wantFields(t, "run", run, `{"status": "queued", "conclusion": null}`)
	wantFields(t, "作业", jobsOf(t, run)[0], `{"status": "queued", "conclusion": null}`)
	wantEq(t, "run 链", chainTypes(d.chain(rid)), `["run.created"]`)
	d.rewindBackoff(taskID)
	c = d.claim(worker)
	if c == nil || c.TaskID != taskID || c.FencingToken <= 1 {
		t.Fatalf("退避过后应能再领到同一个任务、fencing 递增：%+v", c)
	}
	d.finish(worker, c, "success")
	wantEq(t, "跑完的 run", jsonDig(t, d.detail(rid), "conclusion"), `"success"`)
}

// ─────────────────────────────────────────────────────────────
// R6 取消
// ─────────────────────────────────────────────────────────────

func TestRun6_Cancel(t *testing.T) {
	d := newRunDB(t)
	worker := d.seedDefaultWorker()

	run := d.newRun(pushEvent("d-6a"), parallelWF, nil, createOpts{})
	rid := runIDOf(t, run)
	c := d.claimStart(worker)
	// 先被认领的可能是 a 也可能是 b
	claimed := jobKeyOfTask(t, run, c.TaskID)
	other := "a"
	if claimed == "a" {
		other = "b"
	}

	// 取消 = 请求取消（与 Actions 一致）：被认领的作业还在工位手上，等它执行完收尾步骤再上报；
	// 没人认领的作业立即终结。run 此时还没结束
	cancelling, err := d.cancelRun(rid, svcActor, py.Strp("stale PR"))
	d.must(err)
	wantFields(t, "请求取消后的 run", cancelling, `{"status": "in_progress", "conclusion": null}`)
	wantSet(t, "run.cancel_requested_at", jsonDig(t, cancelling, "cancel_requested_at"))
	jobs := byKey(t, cancelling)
	wantFields(t, "被认领的作业 "+claimed, jobs[claimed], `{"status": "in_progress", "conclusion": null}`)
	wantFields(t, "没人认领的作业 "+other, jobs[other], `{"conclusion": "cancelled", "error": "run_cancelled"}`)
	task := d.task(c.TaskID)
	if task.Status != "running" { // attempts 在任务终结时才计（此刻还是 0）
		t.Fatalf("被认领的任务应仍在 running：%s", task.Status)
	}
	if task.CancelRequest == nil || task.CancelRequest.Reason == nil || *task.CancelRequest.Reason != "run_cancelled" ||
		task.CancelRequest.RequestedAt == nil {
		t.Fatalf("任务应带着取消请求（原因 run_cancelled、有时间）：%+v", task.CancelRequest)
	}
	if task.Lease.FencingToken != c.FencingToken || task.Lease.Owner == nil {
		t.Fatalf("请求取消不换 fencing、不换持有者（工位照常回写）：%+v", task.Lease)
	}
	idleTaskID := taskIDOf(t, jobs[other])
	idle := d.task(idleTaskID)
	if idle.Status != "dead_letter" || idle.Error == nil || *idle.Error != "run_cancelled" || idle.Attempts != 0 || idle.CancelRequest != nil {
		t.Fatalf("没人认领的任务应立即 dead_letter（error=run_cancelled、attempts=0、没有取消请求）：%s %v %d %+v",
			idle.Status, idle.Error, idle.Attempts, idle.CancelRequest)
	}
	events := d.chain(rid)
	wantEq(t, "run 链", chainTypes(events), `["run.created", "run.cancelled", "run.job_completed"]`)
	if events[1].Actor != svcActor {
		t.Fatalf("run.cancelled 的主体应是取消者：%s", events[1].Actor)
	}
	wantEq(t, "run.cancelled 的载荷", events[1].Payload, `{"reason": "stale PR"}`)
	if key := jsonDig(t, events[2].Payload, "key"); key != other {
		t.Fatalf("run.job_completed 记的应是作业 %s 的取消：%v", other, key)
	}
	wantFields(t, "run.job_completed 的载荷", events[2].Payload, `{"error": "run_cancelled"}`)
	notes := d.taskEvents(c.TaskID, "task.cancel_requested")
	if len(notes) != 1 || notes[0].Actor != svcActor {
		t.Fatalf("任务的 task.cancel_requested 应恰有一条、主体是取消者：%d 条 %v", len(notes), chainActors(notes))
	}
	wantEq(t, "task.cancel_requested 的载荷", notes[0].Payload, `{"reason": "run_cancelled"}`)
	notes = d.taskEvents(idleTaskID, "task.cancelled")
	if len(notes) != 1 {
		t.Fatalf("没人认领的任务应恰有一条 task.cancelled：%d 条", len(notes))
	}
	wantEq(t, "task.cancelled 的载荷", notes[0].Payload, `{"reason": "run_cancelled", "final_status": "dead_letter"}`)

	// 请求取消不换 fencing：租约仍然有效（心跳续租照常；心跳应答里的 task_status 见 api 包的连库测试）
	d.tx(func(tx pgx.Tx) {
		if _, renewErr := lease.Renew(d.ctx, tx, fencedAt(c, worker)); renewErr != nil {
			t.Fatalf("被请求取消的任务租约应当仍可续：%v", renewErr)
		}
	})

	// 工位执行完收尾步骤后上报：任务按取消终结（不重试、不计失败次数），run 随之结束
	if final := d.fail(worker, c, "操作已被取消", false); final != "dead_letter" {
		t.Fatalf("收场上报后任务应 dead_letter：%s", final)
	}
	done := d.detail(rid)
	wantFields(t, "run", done, `{"status": "completed", "conclusion": "cancelled"}`)
	wantEq(t, "结论", conclusions(t, done), `{"a": "cancelled", "b": "cancelled"}`)
	jobErrors := map[string]any{}
	for key, job := range byKey(t, done) {
		jobErrors[key] = jsonDig(t, job, "error")
	}
	wantEq(t, "作业的 error", jobErrors, `{"a": "run_cancelled", "b": "run_cancelled"}`)
	events = d.chain(rid)
	wantEq(t, "run 链", chainTypes(events), `[
		"run.created", "run.cancelled", "run.job_completed", "run.job_completed", "run.completed"
	]`)
	wantEq(t, "run.completed 的载荷", events[4].Payload, `{"conclusion": "cancelled", "attempt": 1}`)
	d.chainIntact(rid)
	task = d.task(c.TaskID)
	if task.Error == nil || *task.Error != "run_cancelled" {
		t.Fatalf("任务的 error 应是 run_cancelled：%v", task.Error)
	}
	// 工位按取消收场上报：不计失败次数；任务已终结，不再有没处理完的取消请求
	if task.Attempts != 0 || task.InfraFailures != 0 || task.CancelRequest != nil {
		t.Fatalf("按取消终结的任务 attempts=0、infra_failures=0、没有取消请求：%d %d %+v",
			task.Attempts, task.InfraFailures, task.CancelRequest)
	}
	if task.Lease.Owner != nil || task.Lease.FencingToken != c.FencingToken+1 {
		t.Fatalf("终结后租约持有者应为空、fencing 递增：%+v", task.Lease)
	}
	notes = d.taskEvents(c.TaskID, "task.cancelled")
	if len(notes) != 1 || notes[0].Actor != "worker:"+worker {
		t.Fatalf("task.cancelled 应恰有一条、主体是工位：%d 条 %v", len(notes), chainActors(notes))
	}
	wantEq(t, "task.cancelled 的载荷", notes[0].Payload,
		`{"error": "操作已被取消", "is_infra_error": false, "final": "dead_letter"}`)

	// 旧主的回写被拒（fencing 已换）；再取消一次原样返回，不再写审计
	d.staleWriteRejected("任务按取消终结后", worker, c)
	again, err := d.cancelRun(rid, adminActor, nil)
	d.must(err)
	sameJSON(t, "再取消一次", again, withoutKeys(t, done, "event", "attempts", "workflow_state"))
	if len(d.chain(rid)) != 5 {
		t.Fatalf("再取消不该再写审计：%d 条", len(d.chain(rid)))
	}
	if got := d.claim(worker); got != nil {
		t.Fatal("取消后不该还有可领的任务")
	}

	// 没跑过的 run 也能取消：没开始的作业记 cancelled，写了 if: always() 的收尾作业照常运行
	run = d.newRun(pushEvent("d-6b"), chainWF, nil, createOpts{})
	rid = runIDOf(t, run)
	cancelling, err = d.cancelRun(rid, adminActor, nil)
	d.must(err)
	wantFields(t, "取消后的 run", cancelling, `{"status": "queued", "conclusion": null}`)
	wantEq(t, "结论", conclusions(t, cancelling), `{"build": "cancelled", "test": "cancelled", "deploy": null}`)
	deploy := byKey(t, cancelling)["deploy"]
	wantFields(t, "收尾作业", deploy, `{"status": "queued"}`)
	wantSet(t, "收尾作业的任务", jsonDig(t, deploy, "task_id"))
	wantEq(t, "run 链", chainTypes(d.chain(rid)), `[
		"run.created", "run.cancelled", "run.job_completed", "run.job_completed"
	]`)
	c = d.claim(worker)
	if c == nil || c.TaskID != taskIDOf(t, deploy) {
		t.Fatalf("假工位应领到收尾作业的任务：%+v", c)
	}
	d.finish(worker, c, "success")
	done = d.detail(rid)
	// 收尾作业成功，run 的结论仍是取消
	wantFields(t, "run", done, `{"status": "completed", "conclusion": "cancelled"}`)
	wantEq(t, "结论", conclusions(t, done), `{"build": "cancelled", "test": "cancelled", "deploy": "success"}`)
	wantEq(t, "run 链", chainTypes(d.chain(rid)), `[
		"run.created", "run.cancelled", "run.job_completed", "run.job_completed",
		"run.job_completed", "run.completed"
	]`)
	d.chainIntact(rid)

	// 不存在 → 404；已成功的 run 取消 = 原样返回（没有被请求取消过）
	_, err = d.cancelRun(pgtest.NewID(t), svcActor, nil)
	expectNotFound(t, err)
	run = d.newRun(pushEvent("d-6c"), helloWF, nil, createOpts{})
	rid = runIDOf(t, run)
	c = d.claim(worker)
	if c == nil {
		t.Fatal("假工位应领到任务")
	}
	d.finish(worker, c, "success")
	ok := d.detail(rid)
	wantEq(t, "跑完的 run", jsonDig(t, ok, "conclusion"), `"success"`)
	wantNil(t, "跑完的 run 的 cancel_requested_at", jsonDig(t, ok, "cancel_requested_at"))
	again, err = d.cancelRun(rid, svcActor, nil)
	d.must(err)
	sameJSON(t, "已成功的 run 取消 = 原样返回", again, withoutKeys(t, ok, "event", "attempts", "workflow_state"))
}

// jobKeyOfTask：run 里挂着这条任务的作业 id（Python 的 c.task["payload"]["job"]["id"]）。
func jobKeyOfTask(t *testing.T, run *py.OD, taskID string) string {
	t.Helper()
	for key, job := range byKey(t, run) {
		if id := jsonDig(t, job, "task_id"); !isNone(id) && py.Str(id) == taskID {
			return key
		}
	}
	t.Fatalf("run 里没有挂着任务 %s 的作业", taskID)
	return ""
}

// 作业已经跑完、任务在验收时才被请求取消：验收通过也不再算完成。任务已被请求取消，验收通过这条路径与
// 「验收不通过」那条一样按取消终结。
func TestRun6B_VerificationPassAfterACancelRequestIsACancel(t *testing.T) {
	d := newRunDB(t)
	worker := d.seedDefaultWorker()

	run := d.newRun(pushEvent("d-6b"), helloWF, nil, createOpts{})
	rid, taskID := runIDOf(t, run), taskIDOf(t, jobsOf(t, run)[0])
	c := d.claim(worker)
	if c == nil {
		t.Fatal("假工位应领到任务")
	}
	d.submit(worker, c, nil)
	cancelling, err := d.cancelRun(rid, svcActor, nil)
	d.must(err)
	wantFields(t, "请求取消后的 run", cancelling, `{"status": "in_progress"}`)
	wantSet(t, "run.cancel_requested_at", jsonDig(t, cancelling, "cancel_requested_at"))
	task := d.task(taskID)
	// run 被取消 → 它的任务带的原因是 run_cancelled（run 自己的原因记在 run.cancelled 审计里）
	if task.Status != "verifying" || task.CancelRequest == nil || task.CancelRequest.Reason == nil || *task.CancelRequest.Reason != "run_cancelled" {
		t.Fatalf("任务应仍在 verifying 并带着取消请求：%s %+v", task.Status, task.CancelRequest)
	}
	if final := d.verify(worker, c, true); final != "dead_letter" {
		t.Fatalf("被请求取消的任务验收通过应按取消进死信，得到 %s", final)
	}
	task = d.task(taskID)
	if task.Status != "dead_letter" || task.Error == nil || *task.Error != "run_cancelled" {
		t.Fatalf("任务应 dead_letter、error=run_cancelled：%s %v", task.Status, task.Error)
	}
	if task.Attempts != 0 { // 按取消终结：验收通过与不通过都不计次、不重试
		t.Fatalf("按取消终结的任务 attempts 应为 0：%d", task.Attempts)
	}
	done := d.detail(rid)
	wantFields(t, "run", done, `{"status": "completed", "conclusion": "cancelled"}`)
	wantFields(t, "作业", jobsOf(t, done)[0], `{"conclusion": "cancelled"}`)
	wantEq(t, "结论", conclusions(t, done), `{"hello": "cancelled"}`)
	wantEq(t, "run 链", chainTypes(d.chain(rid)), `["run.created", "run.cancelled", "run.job_completed", "run.completed"]`)
	if got := d.claim(worker); got != nil {
		t.Fatal("被请求取消的任务验收通过不该重试")
	}
}

// 被请求取消后工位失联：任务不重派，直接按取消终结。
func TestRun6C_LeaseExpiryAfterACancelRequestEndsAsCancelled(t *testing.T) {
	d := newRunDB(t)
	worker := d.seedDefaultWorker()

	run := d.newRun(pushEvent("d-6c"), helloWF, nil, createOpts{})
	rid, taskID := runIDOf(t, run), taskIDOf(t, jobsOf(t, run)[0])
	c := d.claimStart(worker)
	_, err := d.cancelRun(rid, svcActor, nil)
	d.must(err)
	d.shared.ExecSQL("UPDATE tasks SET lease_expires_at = now() - interval '1 second' WHERE task_id = $1",
		pgtest.MustUUID(t, taskID))
	stats, err := d.tick(true)
	d.must(err)
	if stats.Reaped != 1 || stats.Requeued != 0 || stats.DeadLettered != 1 {
		t.Fatalf("应回收 1 个过期租约、重排 0 条、进死信 1 条：reaped=%d requeued=%d dead_lettered=%d",
			stats.Reaped, stats.Requeued, stats.DeadLettered)
	}
	wantEq(t, "周期循环里的 sweep", tickRuns(t, stats), `{"expired": 0, "settled": 1}`)
	task := d.task(taskID)
	if task.Status != "dead_letter" || task.Error == nil || *task.Error != "run_cancelled" {
		t.Fatalf("任务应 dead_letter、error=run_cancelled：%s %v", task.Status, task.Error)
	}
	run = d.detail(rid)
	wantFields(t, "run", run, `{"status": "completed", "conclusion": "cancelled"}`)
	wantFields(t, "作业", jobsOf(t, run)[0], `{"conclusion": "cancelled", "error": "run_cancelled"}`)
	wantEq(t, "任务链", d.taskChain(taskID), `[
		"task.created", "task.claimed", "task.started", "task.cancel_requested", "task.lease_expired", "task.cancelled"
	]`)
	d.staleWriteRejected("租约被收回后", worker, c)
	if got := d.claim(worker); got != nil {
		t.Fatal("被请求取消的任务失联后不该重派")
	}
}

// 工位在宽限期内没有收尾（卡住、或没认出取消请求）：到期由控制面直接收回。
func TestRun6D_CancelGracePeriodReclaimsAStuckWorker(t *testing.T) {
	d := newRunDB(t)
	worker := d.seedDefaultWorker()

	run := d.newRun(pushEvent("d-6d"), helloWF, nil, createOpts{})
	rid, taskID := runIDOf(t, run), taskIDOf(t, jobsOf(t, run)[0])
	c := d.claimStart(worker)
	_, err := d.cancelRun(rid, svcActor, nil)
	d.must(err)
	stats, err := d.tick(true)
	d.must(err)
	// 没收尾的 run 每轮都会被推进一次（settled 计的是看过的 run 数），但任务还在工位手上：不强制收回
	if runs := tickRuns(t, stats); stats.ForcedCancelled != 0 || statInt(t, runs, "expired") != 0 {
		t.Fatalf("宽限期内不动：forced_cancelled=%d runs=%v", stats.ForcedCancelled, runs)
	}
	if task := d.task(taskID); task.Status != "running" {
		t.Fatalf("宽限期内任务应仍在工位手上：%s", task.Status)
	}
	d.shared.ExecSQL("UPDATE tasks SET cancel_requested_at = now() - interval '1 hour' WHERE task_id = $1",
		pgtest.MustUUID(t, taskID))
	stats, err = d.tick(true)
	d.must(err)
	if stats.ForcedCancelled != 1 {
		t.Fatalf("过了宽限期应强制收回 1 条：%d", stats.ForcedCancelled)
	}
	wantEq(t, "周期循环里的 sweep", tickRuns(t, stats), `{"expired": 0, "settled": 1}`)
	stats, err = d.tick(true)
	d.must(err)
	if stats.ForcedCancelled != 0 {
		t.Fatalf("收过的不再收：%d", stats.ForcedCancelled)
	}
	task := d.task(taskID)
	if task.Status != "dead_letter" || task.Error == nil || *task.Error != "run_cancelled" {
		t.Fatalf("任务应 dead_letter、error=run_cancelled：%s %v", task.Status, task.Error)
	}
	if task.Lease.Owner != nil || task.Lease.FencingToken != c.FencingToken+1 {
		t.Fatalf("收回后租约持有者应为空、fencing 递增：%+v", task.Lease)
	}
	d.staleWriteRejected("被强制收回后", worker, c)
	run = d.detail(rid)
	wantFields(t, "run", run, `{"status": "completed", "conclusion": "cancelled"}`)
	wantFields(t, "作业", jobsOf(t, run)[0], `{"conclusion": "cancelled", "error": "run_cancelled"}`)
	notes := d.taskEvents(taskID, "task.cancelled")
	if len(notes) != 1 || notes[0].Actor != "control" {
		t.Fatalf("task.cancelled 应恰有一条、主体是 control：%d 条 %v", len(notes), chainActors(notes))
	}
	wantEq(t, "task.cancelled 的载荷", notes[0].Payload,
		`{"reason": "run_cancelled", "final_status": "dead_letter", "forced": true, "grace_seconds": 600}`)
}

// 验收不过时任务已被请求取消：不重试，按取消终结（验收失败不计次）。
func TestRun6E_VerificationFailureAfterACancelRequestIsACancel(t *testing.T) {
	d := newRunDB(t)
	worker := d.seedDefaultWorker()

	run := d.newRun(pushEvent("d-6e"), helloWF, nil, createOpts{})
	rid, taskID := runIDOf(t, run), taskIDOf(t, jobsOf(t, run)[0])
	c := d.claim(worker)
	if c == nil {
		t.Fatal("假工位应领到任务")
	}
	d.submit(worker, c, py.NewOD("conclusion", "success")) // 结果文件缺 steps：验收不过
	_, err := d.cancelRun(rid, svcActor, nil)
	d.must(err)
	if final := d.verify(worker, c, false); final != "dead_letter" {
		t.Fatalf("被请求取消的任务验收不过应按取消进死信，得到 %s", final)
	}
	task := d.task(taskID)
	if task.Status != "dead_letter" || task.Error == nil || *task.Error != "run_cancelled" {
		t.Fatalf("任务应 dead_letter、error=run_cancelled：%s %v", task.Status, task.Error)
	}
	if task.Attempts != 0 { // 按取消终结：验收失败不计次、不重试
		t.Fatalf("按取消终结的任务 attempts 应为 0：%d", task.Attempts)
	}
	run = d.detail(rid)
	wantFields(t, "run", run, `{"conclusion": "cancelled"}`)
	wantFields(t, "作业", jobsOf(t, run)[0], `{"conclusion": "cancelled"}`)
	if got := d.claim(worker); got != nil {
		t.Fatal("被请求取消的任务验收不过不该重试")
	}
}

// build 被取消之后：notify（if: cancelled()）照常运行，report（if: failure()）不运行
var onCancelWF = `
on: push
jobs:
  build:
    runs-on: ubuntu-latest
    steps:
      - run: make build
  notify:
    needs: build
    if: cancelled()
    runs-on: ubuntu-latest
    steps:
      - run: make notify
  report:
    needs: build
    if: failure()
    runs-on: ubuntu-latest
    steps:
      - run: make report
`

// 取消之后只放行写了 always() / cancelled() 的作业；它们跑完了，run 的结论仍是取消。
func TestRun6F_CleanupJobsStillRunAfterACancel(t *testing.T) {
	d := newRunDB(t)
	worker := d.seedDefaultWorker()

	run := d.newRun(pushEvent("d-6f"), onCancelWF, nil, createOpts{})
	rid := runIDOf(t, run)
	cancelling, err := d.cancelRun(rid, svcActor, nil)
	d.must(err)
	wantEq(t, "结论", conclusions(t, cancelling), `{"build": "cancelled", "notify": null, "report": "cancelled"}`)
	notify := byKey(t, cancelling)["notify"]
	c := d.claim(worker)
	if c == nil || c.TaskID != taskIDOf(t, notify) {
		t.Fatalf("假工位应领到收尾作业 notify 的任务：%+v", c)
	}
	wantEq(t, "收尾作业拿到的 needs", jsonDig(t, c.Payload, "job", "context", "needs"),
		`{"build": {"result": "cancelled", "outputs": {}}}`)
	d.finish(worker, c, "success")
	done := d.detail(rid)
	wantFields(t, "run", done, `{"status": "completed", "conclusion": "cancelled"}`)
	wantEq(t, "结论", conclusions(t, done), `{"build": "cancelled", "notify": "success", "report": "cancelled"}`)
	wantNil(t, "notify 的 error", jsonDig(t, byKey(t, done)["notify"], "error"))
}

// ─────────────────────────────────────────────────────────────
// R7 放行：fork PR / 首次贡献者 / 没有写权限
// ─────────────────────────────────────────────────────────────

func TestRun7_UntrustedPullRequestsWaitForApproval(t *testing.T) {
	d := newRunDB(t)
	worker := d.seedDefaultWorker()

	run := d.newRun(pullEvent("d-7a", "fork", true), bothWF, "fork_pull_request", createOpts{})
	rid := runIDOf(t, run)
	wantFields(t, "等放行的 run", run, `{"status": "action_required", "conclusion": null}`)
	wantNil(t, "run.started_at（没放行就不算开始）", jsonDig(t, run, "started_at"))
	job := jobsOf(t, run)[0]
	wantEq(t, "作业", jsonDig(t, job, "status"), `"waiting"`)
	wantNil(t, "作业的任务", jsonDig(t, job, "task_id"))
	if got := d.claim(worker); got != nil {
		t.Fatal("等放行的 run 不该有可领的任务")
	}
	events := d.chain(rid)
	wantEq(t, "run 链", chainTypes(events), `["run.created"]`)
	wantFields(t, "run.created 的载荷", events[0].Payload, `{"approval_required": "fork_pull_request"}`)

	approved, err := d.approve(rid, adminActor)
	d.must(err)
	wantFields(t, "放行后的 run", approved, `{"status": "queued"}`)
	wantSet(t, "run.started_at", jsonDig(t, approved, "started_at"))
	wantFields(t, "放行后的作业", jobsOf(t, approved)[0], `{"status": "queued"}`)
	wantSet(t, "放行后作业的任务", jsonDig(t, jobsOf(t, approved)[0], "task_id"))
	events = d.chain(rid)
	wantEq(t, "run 链", chainTypes(events), `["run.created", "run.approved"]`)
	if events[1].Actor != adminActor {
		t.Fatalf("run.approved 的主体应是放行的管理员：%s", events[1].Actor)
	}
	wantEq(t, "run.approved 的载荷", events[1].Payload, `{"approved": true}`)
	_, err = d.approve(rid, adminActor)
	expectRunCode(t, err, "run_not_awaiting_approval", 409)
	c := d.claim(worker)
	if c == nil {
		t.Fatal("放行后假工位应领到任务")
	}
	d.finish(worker, c, "success")
	wantEq(t, "跑完的 run", jsonDig(t, d.detail(rid), "conclusion"), `"success"`)

	// 首次贡献者、没有写权限的 PR：同样要放行；没给 write_access = 未知 = 要放行
	lastPR := ""
	for _, tc := range []struct {
		event *py.OD
		why   string
	}{
		{pullEvent("d-7b", "first_contribution", true), "first_contribution"},
		{pullEvent("d-7c", "write_access", false), "write_access_not_granted"},
		{pullEvent("d-7d", "write_access", nil), "write_access_not_granted"},
	} {
		run = d.newRun(tc.event, bothWF, tc.why, createOpts{})
		wantEq(t, "等放行的 run（"+tc.why+"）", jsonDig(t, run, "status"), `"action_required"`)
		lastPR = runIDOf(t, run)
	}
	// push 不看 write_access：能推本身就是有写权限
	run = d.newRun(pushEvent("d-7e", "write_access", nil), bothWF, nil, createOpts{})
	wantEq(t, "push 建的 run", jsonDig(t, run, "status"), `"queued"`)
	// 等放行的 run 直接取消
	cancelled, err := d.cancelRun(lastPR, svcActor, nil)
	d.must(err)
	wantFields(t, "取消后的 run", cancelled, `{"status": "completed", "conclusion": "cancelled"}`)
	wantFields(t, "取消后的作业", jobsOf(t, cancelled)[0], `{"conclusion": "cancelled"}`)
	wantNil(t, "取消后作业的任务", jsonDig(t, jobsOf(t, cancelled)[0], "task_id"))
	_, err = d.approve(lastPR, svcActor)
	expectRunCode(t, err, "run_not_awaiting_approval", 409)
}

// ─────────────────────────────────────────────────────────────
// R8 排队超时（sweep）与快路径隔离
// ─────────────────────────────────────────────────────────────

func TestRun8_QueuedPastDeadlineTimesOutViaSweep(t *testing.T) {
	d := newRunDB(t)

	run := d.newRun(pushEvent("d-8"), helloWF, nil, createOpts{})
	rid, taskID := runIDOf(t, run), taskIDOf(t, jobsOf(t, run)[0])
	// 另开事务：PG 的 now() 是事务开始时间
	d.shared.ExecSQL("UPDATE tasks SET deadline_at = now() - interval '1 hour' WHERE task_id = $1",
		pgtest.MustUUID(t, taskID))
	stats, err := d.tick(false)
	d.must(err)
	if _, ok := stats.Hook("runs"); ok {
		t.Fatal("没登记推进 run 的周期工作就不碰 run")
	}
	stats, err = d.tick(true)
	d.must(err)
	wantEq(t, "周期循环里的 sweep", tickRuns(t, stats), `{"expired": 1, "settled": 1}`)
	run = d.detail(rid)
	wantFields(t, "超时的 run", run, `{"status": "completed", "conclusion": "timed_out"}`)
	job := jobsOf(t, run)[0]
	wantEq(t, "超时的作业", jsonDig(t, job, "conclusion"), `"timed_out"`)
	if errText := py.Str(jsonDig(t, job, "error")); !strings.HasPrefix(errText, "deadline_exceeded") {
		t.Fatalf("作业的 error 应以 deadline_exceeded 开头：%s", errText)
	}
	if task := d.task(taskID); task.Status != "dead_letter" {
		t.Fatalf("超时的任务应 dead_letter：%s", task.Status)
	}
	wantEq(t, "run 链", chainTypes(d.chain(rid)), `["run.created", "run.job_completed", "run.completed"]`)
	notes := d.taskEvents(taskID, "task.cancelled")
	if len(notes) != 1 {
		t.Fatalf("task.cancelled 应恰有一条：%d", len(notes))
	}
	wantFields(t, "task.cancelled 的载荷", notes[0].Payload, `{"reason": "deadline_exceeded"}`)
	stats, err = d.tick(true)
	d.must(err)
	wantEq(t, "再跑一轮的 sweep", tickRuns(t, stats), `{"expired": 0, "settled": 0}`)
}

// 快路径隔离：推进 run 的代码出错只记日志，不许拖垮任务自身的生命周期；漏掉的由 sweep 补上。
func TestRun8B_FastPathFailureNeverBreaksTheTask(t *testing.T) {
	d := newRunDB(t)
	worker := d.seedDefaultWorker()

	run := d.newRun(pushEvent("d-8b"), helloWF, nil, createOpts{})
	rid, taskID := runIDOf(t, run), taskIDOf(t, jobsOf(t, run)[0])
	c := d.claim(worker)
	if c == nil {
		t.Fatal("假工位应领到任务")
	}
	d.svc.settle = func(context.Context, pgx.Tx, *string, *string, *string, bool) (string, error) {
		return "", errors.New("orchestrator bug")
	}
	d.finish(worker, c, "success") // 验收通过照常提交；run 推进出错只记日志
	if task := d.task(taskID); task.Status != "completed" {
		t.Fatalf("run 推进出错不该影响任务：%s", task.Status)
	}
	run = d.detail(rid)
	wantEq(t, "run", jsonDig(t, run, "status"), `"queued"`)
	wantEq(t, "作业", jsonDig(t, jobsOf(t, run)[0], "status"), `"queued"`)
	if len(d.chain(rid)) != 1 {
		t.Fatalf("run 没被推进，不该多写审计：%d 条", len(d.chain(rid)))
	}
	d.svc.settle = nil
	stats, err := d.tick(true)
	d.must(err)
	wantEq(t, "周期循环里的 sweep", tickRuns(t, stats), `{"expired": 0, "settled": 1}`)
	run = d.detail(rid)
	wantFields(t, "兜底后的 run", run, `{"status": "completed", "conclusion": "success"}`)
}

// ─────────────────────────────────────────────────────────────
// R9 矩阵
// ─────────────────────────────────────────────────────────────

func TestRun9_Matrix(t *testing.T) {
	d := newRunDB(t)
	var worker, linuxOnly string
	d.tx(func(tx pgx.Tx) {
		worker = d.seedWorker(tx, []string{"linux", "macos", "shell"}, `["ci.actions"]`)
	})

	run := d.newRun(pushEvent("d-9"), matrixWF, nil, createOpts{})
	rid := runIDOf(t, run)
	brief := []any{}
	for _, j := range jobsOf(t, run) {
		brief = append(brief, []any{jsonDig(t, j, "name"), jsonDig(t, j, "key"), jsonDig(t, j, "position")})
	}
	wantEq(t, "矩阵展开出的作业", brief, `[
		["build (ubuntu-latest, 18)", "build", 0],
		["build (ubuntu-latest, 20)", "build", 1],
		["build (macos-latest, 18)", "build", 2],
		["build (macos-latest, 20)", "build", 3]
	]`)
	caps := map[string]any{}
	for _, j := range jobsOf(t, run) {
		caps[py.Str(jsonDig(t, j, "name"))] = jsonDig(t, d.task(taskIDOf(t, j)).Payload, "job", "runs_on")
	}
	wantEq(t, "各行要的能力", caps, `{
		"build (ubuntu-latest, 18)": ["linux"], "build (ubuntu-latest, 20)": ["linux"],
		"build (macos-latest, 18)": ["macos"], "build (macos-latest, 20)": ["macos"]
	}`)

	// 只会 linux 的工位领得到 2 个；每个作业各跑一次
	d.tx(func(tx pgx.Tx) { linuxOnly = d.seedWorker(tx, []string{"linux", "shell"}, `["ci.actions"]`) })
	seen := []any{}
	for range 2 {
		c := d.claim(linuxOnly)
		if c == nil {
			t.Fatal("只会 linux 的工位应领到任务")
		}
		job := jsonDig(t, c.Payload, "job").(*py.OD)
		// github.job 是作业 id（同 GitHub），矩阵展开后的各行靠 strategy.job-index 区分
		wantEq(t, "github.job", jsonDig(t, job, "context", "github", "job"), `"build"`)
		if name := py.Str(jsonDig(t, job, "name")); !strings.HasPrefix(name, "build (ubuntu-latest, ") {
			t.Fatalf("只会 linux 的工位不该领到 macos 的行：%s", name)
		}
		seen = append(seen, jsonDig(t, job, "context", "strategy"))
		d.finish(linuxOnly, c, "success")
	}
	slices.SortFunc(seen, func(a, b any) int {
		return cmp.Compare(numOf(t, jsonDig(t, a, "job-index")), numOf(t, jsonDig(t, b, "job-index")))
	})
	wantEq(t, "各行拿到的 strategy", seen, `[
		{"fail-fast": true, "job-index": 0, "job-total": 4},
		{"fail-fast": true, "job-index": 1, "job-total": 4}
	]`)
	// 剩下两个 macos 作业还没被领：run 是 queued
	wantEq(t, "还有作业没领时的 run", jsonDig(t, d.detail(rid), "status"), `"queued"`)

	// 剩下两个 macos 作业由全能工位跑完
	for range 2 {
		c := d.claim(worker)
		if c == nil {
			t.Fatal("全能工位应领到剩下的作业")
		}
		d.finish(worker, c, "success")
	}
	run = d.detail(rid)
	wantFields(t, "跑完的 run", run, `{"status": "completed", "conclusion": "success"}`)
	wantEq(t, "结论", conclusions(t, run), `{"build": "success"}`)
	if len(jobsOf(t, run)) != 4 {
		t.Fatalf("矩阵应展开成 4 个作业：%d", len(jobsOf(t, run)))
	}
	events := d.chain(rid)
	wantEq(t, "run 链", chainTypes(events),
		`["run.created", "run.job_completed", "run.job_completed", "run.job_completed", "run.job_completed", "run.completed"]`)
	wantFields(t, "run.created 的载荷", events[0].Payload, `{"jobs": 4}`)
}

// ─────────────────────────────────────────────────────────────
// R10 单独取消任务 / 租约过期
// ─────────────────────────────────────────────────────────────

func TestRun10_CancellingTheTaskAloneRequestsAndTheWorkerFinishes(t *testing.T) {
	d := newRunDB(t)
	worker := d.seedDefaultWorker()

	run := d.newRun(pushEvent("d-10a"), helloWF, nil, createOpts{})
	rid, taskID := runIDOf(t, run), taskIDOf(t, jobsOf(t, run)[0])
	c := d.claimStart(worker)
	// 单独取消任务（不是取消 run）：也只是请求取消，任务还在工位手上，run 没有被标记取消
	task := d.cancelTask(taskID, adminActor, "operator stopped it")
	if task.Status != "running" || task.CancelRequest == nil || task.CancelRequest.Reason == nil ||
		*task.CancelRequest.Reason != "operator stopped it" {
		t.Fatalf("工位手上的任务被取消只是请求取消：%s %+v", task.Status, task.CancelRequest)
	}
	run = d.detail(rid)
	wantFields(t, "run", run, `{"status": "in_progress", "conclusion": null}`)
	wantNil(t, "run 的 cancel_requested_at", jsonDig(t, run, "cancel_requested_at"))
	// 工位收尾后上报：任务按取消终结，它的作业跟着取消，run 结束为 cancelled
	if final := d.fail(worker, c, "操作已被取消", false); final != "dead_letter" {
		t.Fatalf("收场上报后任务应 dead_letter：%s", final)
	}
	task = d.task(taskID)
	if task.Status != "dead_letter" || task.Error == nil || *task.Error != "operator stopped it" {
		t.Fatalf("任务应 dead_letter、error 是取消时给的原因：%s %v", task.Status, task.Error)
	}
	run = d.detail(rid)
	wantFields(t, "run", run, `{"status": "completed", "conclusion": "cancelled"}`)
	wantFields(t, "作业", jobsOf(t, run)[0], `{"conclusion": "cancelled", "error": "operator stopped it"}`)
	wantEq(t, "任务链", d.taskChain(taskID), `[
		"task.created", "task.claimed", "task.started", "task.cancel_requested", "task.cancelled"
	]`)
	// 取消的是任务不是 run：run 链上没有 run.cancelled
	wantEq(t, "run 链", chainTypes(d.chain(rid)), `["run.created", "run.job_completed", "run.completed"]`)
}

func TestRun10B_LeaseExpiryRequeuesInsteadOfFailingTheJob(t *testing.T) {
	d := newRunDB(t)
	worker := d.seedDefaultWorker()

	run := d.newRun(pushEvent("d-10b"), helloWF, nil, createOpts{})
	rid, taskID := runIDOf(t, run), taskIDOf(t, jobsOf(t, run)[0])
	d.claimStart(worker)
	d.shared.ExecSQL("UPDATE tasks SET lease_expires_at = now() - interval '1 second' WHERE task_id = $1",
		pgtest.MustUUID(t, taskID))
	stats, err := d.tick(true)
	d.must(err)
	if stats.Reaped != 1 || stats.Requeued != 1 {
		t.Fatalf("应回收 1 个过期租约、重排 1 条：reaped=%d requeued=%d", stats.Reaped, stats.Requeued)
	}
	wantEq(t, "周期循环里的 sweep", tickRuns(t, stats), `{"expired": 0, "settled": 1}`)
	run = d.detail(rid)
	wantFields(t, "run", run, `{"status": "queued", "conclusion": null}`)
	wantFields(t, "作业", jobsOf(t, run)[0], `{"status": "queued", "conclusion": null}`)
	d.rewindBackoff(taskID)
	c := d.claim(worker)
	if c == nil || c.TaskID != taskID {
		t.Fatalf("退避过后应能再领到同一个任务：%+v", c)
	}
	d.finish(worker, c, "success")
	wantEq(t, "跑完的 run", jsonDig(t, d.detail(rid), "conclusion"), `"success"`)
}

// ─────────────────────────────────────────────────────────────
// Settle / CancelTaskIfOpen 的边界
// ─────────────────────────────────────────────────────────────

func TestSettle_EdgeCases(t *testing.T) {
	d := newRunDB(t)
	worker := d.seedDefaultWorker()

	// 没东西可推进的几种情形：返回空串、不报错
	d.tx(func(tx pgx.Tx) {
		nothing := func(what string, runID, taskID, conclusion *string) {
			t.Helper()
			got, err := d.svc.Settle(d.ctx, tx, runID, taskID, conclusion)
			d.must(err)
			if got != "" {
				t.Fatalf("%s：不该推进任何 run，得到 %s", what, got)
			}
		}
		nothing("run_id 与 task_id 都没给", nil, nil, nil)
		nothing("任务不挂在任何作业上", nil, py.Strp(pgtest.NewID(t)), nil)
		nothing("run 不存在", py.Strp(pgtest.NewID(t)), nil, nil)
		// UUID 的形状在拿锁之前就校验
		_, err := d.svc.Settle(d.ctx, tx, py.Strp("not-a-uuid"), nil, nil)
		expectValidation(t, err)
		_, err = d.svc.Settle(d.ctx, tx, nil, py.Strp("x"), nil)
		expectValidation(t, err)
	})

	// 等放行的 run：还没有任务，推进函数不碰它（放行是 ApproveRun 的事）
	run := d.newRun(pullEvent("d-e1", "fork", true), bothWF, "fork_pull_request", createOpts{})
	rid := runIDOf(t, run)
	d.tx(func(tx pgx.Tx) {
		got, err := d.svc.Settle(d.ctx, tx, py.Strp(rid), nil, nil)
		d.must(err)
		if got != "" {
			t.Fatalf("等放行的 run 不该被推进：%s", got)
		}
	})

	// 取消任务那条路：任务还在工位手上 → scheduler.cancel 只是请求取消；带已知结论的推进
	// 不动还在工位上的作业（run 仍是进行中），但返回被推进的 run_id
	approved, err := d.approve(rid, adminActor)
	d.must(err)
	wantFields(t, "放行后的 run", approved, `{"status": "queued"}`)
	c := d.claimStart(worker)
	d.tx(func(tx pgx.Tx) {
		task, err := d.svc.Scheduler.Cancel(d.ctx, tx, c.TaskID, adminActor, "operator stopped it")
		if err != nil {
			t.Fatalf("取消任务：%v", err)
		}
		if task.Status != "running" || task.CancelRequest == nil {
			t.Fatalf("工位手上的任务被取消只是请求取消：%s %+v", task.Status, task.CancelRequest)
		}
		got, err := d.svc.Settle(d.ctx, tx, py.Strp(rid), py.Strp(c.TaskID), py.Strp("cancelled"))
		d.must(err)
		if got != rid {
			t.Fatalf("应返回被推进的 run_id：%s", got)
		}
	})
	run = d.detail(rid)
	wantFields(t, "run", run, `{"status": "in_progress", "conclusion": null}`)
	wantFields(t, "作业", jobsOf(t, run)[0], `{"status": "in_progress", "conclusion": null}`)
	// 工位收尾后上报：任务按取消终结，作业跟着取消——error 是任务自己的（请求取消时给的原因）
	if final := d.fail(worker, c, "操作已被取消", false); final != "dead_letter" {
		t.Fatalf("收场上报后任务应 dead_letter：%s", final)
	}
	run = d.detail(rid)
	wantFields(t, "run", run, `{"status": "completed", "conclusion": "cancelled"}`)
	wantEq(t, "结论", conclusions(t, run), `{"hello": "cancelled"}`)
	wantFields(t, "作业", jobsOf(t, run)[0], `{"error": "operator stopped it"}`)
	d.tx(func(tx pgx.Tx) {
		got, err := d.svc.Settle(d.ctx, tx, py.Strp(rid), nil, nil)
		d.must(err)
		if got != "" {
			t.Fatalf("已收尾的 run 没东西可推进：%s", got)
		}
	})
	// 周期兜底：已收尾的 run 不再计入
	wantEq(t, "sweep", d.sweep().Dict(), `{"expired": 0, "settled": 0}`)

	// SettleSafe 永远不返回错误——推进函数报错（这里是 422）只记日志
	d.tx(func(tx pgx.Tx) {
		if err := d.svc.SettleSafe(d.ctx, tx, "not-a-uuid", nil); err != nil {
			t.Fatalf("SettleSafe 不该返回错误：%v", err)
		}
	})

	// 取消一条还没到终态的任务（CancelTaskIfOpen）：已终态的原样放过、不写审计；不存在返回空串；形状不对 422
	d.tx(func(tx pgx.Tx) {
		final, err := d.svc.CancelTaskIfOpen(d.ctx, tx, c.TaskID, adminActor, "again")
		d.must(err)
		if final != "dead_letter" {
			t.Fatalf("已终态的任务应原样返回它的状态：%s", final)
		}
		if final, err = d.svc.CancelTaskIfOpen(d.ctx, tx, pgtest.NewID(t), adminActor, "x"); err != nil || final != "" {
			t.Fatalf("任务不存在应返回空串：%s %v", final, err)
		}
		_, err = d.svc.CancelTaskIfOpen(d.ctx, tx, "not-a-uuid", adminActor, "x")
		expectValidation(t, err)
	})
	if len(d.taskEvents(c.TaskID, "task.cancelled")) != 1 {
		t.Fatalf("已终态的任务再取消不该写审计：%d 条", len(d.taskEvents(c.TaskID, "task.cancelled")))
	}

	// 没人认领的任务：立即终结，任务的审计只有一条 task.cancelled；调用方已知语义的结论（取消）直接赋给它的
	// 作业——不看任务错误文本的失败语义
	run = d.newRun(pushEvent("d-e2"), helloWF, nil, createOpts{})
	rid = runIDOf(t, run)
	taskID := taskIDOf(t, jobsOf(t, run)[0])
	if task := d.cancelTask(taskID, adminActor, "operator stopped it"); task.Status != "dead_letter" {
		t.Fatalf("没人认领的任务取消后应 dead_letter：%s", task.Status)
	}
	run = d.detail(rid)
	wantFields(t, "run", run, `{"status": "completed", "conclusion": "cancelled"}`)
	wantFields(t, "作业", jobsOf(t, run)[0], `{"conclusion": "cancelled", "error": "operator stopped it"}`)
	wantEq(t, "run 链", chainTypes(d.chain(rid)), `["run.created", "run.job_completed", "run.completed"]`)
	wantEq(t, "任务链", d.taskChain(taskID), `["task.created", "task.cancelled"]`)

	// 任务还在工位手上：只请求取消（返回 cancel_requested），审计记 task.cancel_requested；再请求一次不重复记，
	// 也不改第一次的原因
	run = d.newRun(pushEvent("d-e3"), helloWF, nil, createOpts{})
	c = d.claimStart(worker)
	d.tx(func(tx pgx.Tx) {
		final, err := d.svc.CancelTaskIfOpen(d.ctx, tx, c.TaskID, adminActor, "first")
		if err != nil || final != lease.CancelRequested {
			t.Fatalf("工位手上的任务应只是请求取消：%s %v", final, err)
		}
		if final, err = d.svc.CancelTaskIfOpen(d.ctx, tx, c.TaskID, adminActor, "second"); err != nil || final != lease.CancelAlreadyRequested {
			t.Fatalf("重复请求应返回 cancel_requested_already：%s %v", final, err)
		}
	})
	notes := d.taskEvents(c.TaskID, "task.cancel_requested")
	if len(notes) != 1 {
		t.Fatalf("task.cancel_requested 应恰有一条：%d 条", len(notes))
	}
	wantEq(t, "task.cancel_requested 的载荷", notes[0].Payload, `{"reason": "first"}`)
	if last := d.task(c.TaskID); last.Status != "running" || last.CancelRequest == nil || last.CancelRequest.Reason == nil ||
		*last.CancelRequest.Reason != "first" {
		t.Fatalf("任务应仍在工位手上、保留第一次的取消请求：%s %+v", last.Status, last.CancelRequest)
	}
}
