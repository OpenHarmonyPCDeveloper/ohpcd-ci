package runs

// 真 PG 的 run 重新运行的编排测试——重新运行 = 同一次运行多出一次尝试（与 Actions 一致）。设施见
// service_pgtest_test.go；不连库就能钉住的判定在 rerun_attempts_test.go，接口那一层（不连库）在 api 包的
// handlers_attempts_test.go。
//
// 这里直接调服务函数 RerunRun（对外是 POST /v1/runs/{id}/attempts）——入参的缺省（scope=all、不带请求体）
// 在接口层补齐，这里按接口层补齐后的入参原样给。

import (
	"encoding/json"
	"slices"
	"strings"
	"testing"

	"github.com/jackc/pgx/v5"

	"github.com/OpenHarmonyPCDeveloper/ohpcd-kernel/pgtest"
	"github.com/OpenHarmonyPCDeveloper/ohpcd-kernel/py"
)

// build → test → deploy（没有 always()）加一个无关的 lint：重新运行失败的作业时 lint 不重跑
var fanWF = `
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
    runs-on: ubuntu-latest
    steps:
      - run: make deploy
  lint:
    runs-on: ubuntu-latest
    steps:
      - run: make lint
`

// runAll：Python 的 run_all——把队列里的任务一个个跑完（下游的任务是随着推进建出来的，所以循环到领不到为止）。
// taskID 在 failing 里的作业按失败上报。
func (d *runDB) runAll(workerID string, failing map[string]bool) {
	d.t.Helper()
	for {
		c := d.claim(workerID)
		if c == nil {
			return
		}
		conclusion := "success"
		if failing[c.TaskID] {
			conclusion = "failure"
		}
		d.finish(workerID, c, conclusion)
	}
}

// rerunR13：Python 的 rerun(e, run_id, who=ADMIN, body=None)——重新运行一次。
//
// who：adminActor = 管理员（看得到全部）、别的用户名 = 普通用户（只看自己申请接入的仓库）、"" = 服务令牌。
// body：nil 即 Python 的 None（不带请求体）；给了就取 scope / job_id。
func (d *runDB) rerunR13(runID, who string, body *py.OD) (*py.OD, error) {
	d.t.Helper()
	actor, viewer := who, (*string)(nil)
	switch who {
	case "":
		actor = svcActor
	case adminActor:
	default:
		viewer = &who
	}
	scope, jobID := "all", (*string)(nil)
	if body != nil {
		if v, ok := body.Get("scope"); ok {
			scope = py.Str(v)
		}
		if v, ok := body.Get("job_id"); ok && !isNone(v) {
			id := py.Str(v)
			jobID = &id
		}
	}
	return runTx(d, func(tx pgx.Tx) (*py.OD, error) {
		return d.svc.RerunRun(d.ctx, tx, runID, actor, viewer, scope, jobID)
	})
}

// jobRowsR13：Python 的 job_rows——run_jobs 里每一次尝试各有几行。
func (d *runDB) jobRowsR13(runID string) []any {
	d.t.Helper()
	out := []any{}
	d.tx(func(tx pgx.Tx) {
		rows, err := tx.Query(d.ctx,
			"SELECT attempt, count(*) FROM run_jobs WHERE run_id = $1 GROUP BY attempt ORDER BY attempt", runID)
		d.must(err)
		defer rows.Close()
		for rows.Next() {
			var attempt, n int64
			d.must(rows.Scan(&attempt, &n))
			out = append(out, py.NewOD("attempt", attempt, "n", n))
		}
		d.must(rows.Err())
	})
	return out
}

// attemptItems：详情里的 attempts（每一项当作对象）。
func attemptItems(t *testing.T, run *py.OD) []*py.OD {
	t.Helper()
	list, ok := jsonDig(t, run, "attempts").([]any)
	if !ok {
		t.Fatalf("attempts 不是列表：%s", canon(t, jsonDig(t, run, "attempts")))
	}
	out := make([]*py.OD, 0, len(list))
	for _, item := range list {
		od, ok := item.(*py.OD)
		if !ok {
			t.Fatalf("attempt 不是对象（%T）", item)
		}
		out = append(out, od)
	}
	return out
}

// attemptSummary：Python 的 [(a["attempt"], a[<a>], …) for a in run["attempts"]]。
func attemptSummary(t *testing.T, run *py.OD, keys ...string) []any {
	t.Helper()
	out := []any{}
	for _, a := range attemptItems(t, run) {
		row := []any{}
		for _, key := range keys {
			row = append(row, jsonDig(t, a, key))
		}
		out = append(out, row)
	}
	return out
}

// attemptNum：作业 / 尝试记录上的尝试号。回包里的这一项是 Go 的整数（int64），解码过的 JSON 里是 json.Number，
// 两种都认。
func attemptNum(t *testing.T, v any) int64 {
	t.Helper()
	switch n := v.(type) {
	case json.Number:
		out, err := n.Int64()
		if err != nil {
			t.Fatalf("尝试号读不出来：%v", err)
		}
		return out
	case int64:
		return n
	case int:
		return int64(n)
	}
	t.Fatalf("尝试号应当是数字，得到 %T：%v", v, v)
	return 0
}

// allAttempt：每个作业的尝试号（Python 的 all(j["attempt"] == n for j in run["jobs"])）。
func allAttempt(t *testing.T, run *py.OD, want int64) bool {
	t.Helper()
	for _, j := range jobsOf(t, run) {
		if attemptNum(t, jsonDig(t, j, "attempt")) != want {
			return false
		}
	}
	return true
}

func jobIDs(t *testing.T, run *py.OD) map[string]string {
	t.Helper()
	out := map[string]string{}
	for key, j := range byKey(t, run) {
		out[key] = py.Str(jsonDig(t, j, "job_id"))
	}
	return out
}

// timeText：run["started_at"] 这类时间项的文字。服务层的时间是 scheduler.ISO 给的 *string，py.Str 对它取不到
// 文字（fmt 打的是指针地址），所以先后关系只能按取出来的文字比。
func timeText(t *testing.T, v any) string {
	t.Helper()
	if p, ok := v.(*string); ok {
		if p == nil {
			t.Fatal("时间项是空的")
		}
		return *p
	}
	text, ok := v.(string)
	if !ok {
		t.Fatalf("时间项应当是文字，得到 %T", v)
	}
	return text
}

func TestRun13_RerunAllJobsMakesASecondAttempt(t *testing.T) {
	d := newRunDB(t)
	worker := d.seedDefaultWorker()
	run := d.newRun(pushEvent("d-13a"), chainWF, nil, createOpts{})
	rid := runIDOf(t, run)
	firstIDs := jobIDs(t, run)
	d.runAll(worker, map[string]bool{taskIDOf(t, byKey(t, run)["build"]): true}) // build 失败
	run = d.detail(rid)
	wantFields(t, "第 1 次尝试跑完", run, `{"status": "completed", "conclusion": "failure", "run_attempt": 1}`)
	if !allAttempt(t, run, 1) {
		t.Errorf("第 1 次尝试的作业应都记在第 1 次上：%s", canon(t, attemptSummary(t, run, "attempt")))
	}

	// 第 1 次尝试的记录：建 run 时记下、收尾时补上结论与起止时间
	sameJSON(t, "第 1 次尝试的记录", jsonDig(t, run, "attempts"), []any{py.NewOD(
		"attempt", int64(1), "status", "completed", "conclusion", "failure", "error", nil,
		"started_at", jsonDig(t, run, "started_at"), "completed_at", jsonDig(t, run, "completed_at"),
		"created_by", jsonDig(t, run, "created_by"), "created_at", jsonDig(t, run, "created_at"))})

	again, err := d.rerunR13(rid, adminActor, nil)
	d.must(err)
	wantFields(t, "重新运行之后", again, `{"run_id": "`+rid+`", "run_attempt": 2, "status": "queued", "conclusion": null}`)
	wantEq(t, "同一次运行多出一次尝试：编号不变", jsonDig(t, again, "run_number"), canon(t, jsonDig(t, run, "run_number")))
	// 开始时间重新计时（= 这一次尝试第一个作业派出去的时刻）；结束时间清空
	wantSet(t, "重新运行后的 started_at", jsonDig(t, again, "started_at"))
	if !(timeText(t, jsonDig(t, again, "started_at")) > timeText(t, jsonDig(t, run, "started_at"))) {
		t.Errorf("重新运行后的 started_at 应晚于第 1 次尝试的：得到 %s（第 1 次尝试的是 %s）",
			canon(t, jsonDig(t, again, "started_at")), canon(t, jsonDig(t, run, "started_at")))
	}
	wantNil(t, "重新运行后的 completed_at", jsonDig(t, again, "completed_at"))
	wantFields(t, "沿用原来的提交与分支", again, `{"head_sha": "`+pySHA+`", "head_ref": "refs/heads/main"}`)
	jobs := byKey(t, again)
	brief := []any{}
	for _, j := range jobsOf(t, again) {
		brief = append(brief, []any{jsonDig(t, j, "key"), jsonDig(t, j, "attempt"), jsonDig(t, j, "status"), jsonDig(t, j, "conclusion")})
	}
	wantEq(t, "第 2 次尝试的作业", brief,
		`[["build", 2, "queued", null], ["test", 2, "waiting", null], ["deploy", 2, "waiting", null]]`)
	for key, j := range jobs {
		if py.Str(jsonDig(t, j, "job_id")) == firstIDs[key] {
			t.Errorf("重跑的作业 %s 都是新的一行，编号却没变", key)
		}
	}
	wantSet(t, "重跑的 build 的任务", jsonDig(t, jobs["build"], "task_id"))
	if py.Str(jsonDig(t, jobs["build"], "task_id")) == taskIDOf(t, jobsOf(t, run)[0]) {
		t.Errorf("重跑的 build 应另建一个任务")
	}
	// 沿用原事件 / 提交 / 分支；权限仍是最初触发人（actor 不变），发起人另记
	event, _ := jsonDig(t, again, "event").(*py.OD)
	wantEq(t, "事件里的 actor 与发起人", pickJSON(event, "actor", "triggering_actor"),
		`{"actor": "octocat", "triggering_actor": "admin"}`)
	wantEq(t, "两次尝试的记录", attemptSummary(t, again, "attempt", "status", "conclusion", "created_by"),
		`[[1, "completed", "failure", "service:ingress"], [2, "queued", null, "admin"]]`)
	// 上一次尝试的作业行原样留着
	wantEq(t, "每一次尝试的作业行数", d.jobRowsR13(rid), `[{"attempt": 1, "n": 3}, {"attempt": 2, "n": 3}]`)

	// 历史尝试：作业、状态、结论都是那一次的
	one := int64(1)
	before, err := runTx(d, func(tx pgx.Tx) (*py.OD, error) { return d.svc.GetRun(d.ctx, tx, rid, nil, &one) })
	d.must(err)
	wantFields(t, "第 1 次尝试当时", before, `{"run_attempt": 1, "conclusion": "failure"}`)
	wantEq(t, "第 1 次尝试的开始时间", jsonDig(t, before, "started_at"), canon(t, jsonDig(t, run, "started_at")))
	wantEq(t, "第 1 次尝试的结论", conclusions(t, before), `{"build": "failure", "test": "skipped", "deploy": "success"}`)
	ids := []any{}
	for _, j := range jobsOf(t, before) {
		ids = append(ids, jsonDig(t, j, "job_id"))
	}
	sameJSON(t, "第 1 次尝试的作业行", ids, []any{firstIDs["build"], firstIDs["test"], firstIDs["deploy"]})
	wantEq(t, "此刻两次尝试的状态", attemptSummary(t, before, "attempt", "status"), `[[1, "completed"], [2, "queued"]]`)
	oldJobs, err := runTx(d, func(tx pgx.Tx) ([]any, error) { return d.svc.ListJobs(d.ctx, tx, rid, nil, &one) })
	d.must(err)
	for _, item := range oldJobs {
		if attemptNum(t, jsonDig(t, item, "attempt")) != 1 {
			t.Errorf("?attempt=1 的作业列表里不该有别的尝试的行：%s", canon(t, item))
		}
	}
	three := int64(3)
	if _, err = runTx(d, func(tx pgx.Tx) (*py.OD, error) { return d.svc.GetRun(d.ctx, tx, rid, nil, &three) }); err == nil {
		t.Fatal("没有第 3 次尝试：应报 404")
	} else {
		expectRunCode(t, err, pyErrNotFound, 404)
	}

	events := d.chain(rid)
	wantEq(t, "run 链", chainTypes(events), `["run.created", "run.job_completed", "run.job_skipped", "run.job_completed",
		"run.completed", "run.attempt_started"]`)
	wantEq(t, "作业事件带的尝试号", []any{jsonDig(t, events[2].Payload, "attempt"), jsonDig(t, events[4].Payload, "attempt")}, `[1, 1]`)
	wantEq(t, "run.attempt_started 的主体", events[5].Actor, `"admin"`)
	wantEq(t, "run.attempt_started 的载荷", events[5].Payload, `{"attempt": 2, "scope": "all", "jobs": ["build", "test", "deploy"]}`)
	d.chainIntact(rid)

	// 第 2 次尝试跑完：run 的结论是这一次的；第 1 次尝试的记录不变
	d.runAll(worker, nil)
	done := d.detail(rid)
	wantFields(t, "第 2 次尝试跑完", done, `{"status": "completed", "conclusion": "success"}`)
	wantEq(t, "结论", conclusions(t, done), `{"build": "success", "test": "success", "deploy": "success"}`)
	if !allAttempt(t, done, 2) {
		t.Errorf("第 2 次尝试跑完的作业应都记在第 2 次上：%s", canon(t, attemptSummary(t, done, "attempt")))
	}
	wantEq(t, "两次尝试的记录", attemptSummary(t, done, "attempt", "status", "conclusion"),
		`[[1, "completed", "failure"], [2, "completed", "success"]]`)
	records := attemptItems(t, done)
	wantEq(t, "第 1 次尝试的开始时间", jsonDig(t, records[0], "started_at"), canon(t, jsonDig(t, run, "started_at")))
	wantEq(t, "第 1 次尝试的结束时间", jsonDig(t, records[0], "completed_at"), canon(t, jsonDig(t, run, "completed_at")))
	wantSet(t, "第 2 次尝试的开始时间", jsonDig(t, records[1], "started_at"))
	if canon(t, jsonDig(t, records[1], "started_at")) == canon(t, jsonDig(t, run, "started_at")) {
		t.Errorf("第 2 次尝试有自己的开始时间")
	}
	last := d.chain(rid)
	wantEq(t, "run.completed 的载荷", last[len(last)-1].Payload, `{"conclusion": "success", "attempt": 2}`)
	d.chainIntact(rid)
	// 列表上的作业数只数每个作业当前的那一行
	listed, err := d.listRuns(map[string]string{"limit": "200"})
	d.must(err)
	found := false
	for _, item := range listed.items {
		if runIDOf(t, item) == rid {
			found = true
			wantEq(t, "列表上的作业数", jsonDig(t, item, "jobs"), `{"total": 3, "completed": 3}`)
		}
	}
	if !found {
		t.Fatalf("列表里应有这个 run：%s", rid)
	}
}

// pickJSON：对象里的几个键（Python 测试里 {k: event[k] for k in …} 的写法）。
func pickJSON(od *py.OD, keys ...string) *py.OD {
	out := py.NewOD()
	if od == nil {
		return out
	}
	for _, key := range keys {
		if v, ok := od.Get(key); ok {
			out.Set(key, v)
		}
	}
	return out
}

func TestRun13_RerunFailedJobsKeepsTheOthers(t *testing.T) {
	// 只重跑失败的作业和依赖它们的作业；无关的作业沿用上一次的结果（同一行、同一个任务）
	d := newRunDB(t)
	worker := d.seedDefaultWorker()
	run := d.newRun(pushEvent("d-13ba"), fanWF, nil, createOpts{})
	rid := runIDOf(t, run)
	d.runAll(worker, map[string]bool{taskIDOf(t, byKey(t, run)["build"]): true})
	run = d.detail(rid)
	wantFields(t, "第 1 次尝试", run, `{"conclusion": "failure"}`)
	wantEq(t, "第 1 次尝试的结论", conclusions(t, run),
		`{"build": "failure", "test": "skipped", "deploy": "skipped", "lint": "success"}`)
	lint := byKey(t, run)["lint"]
	oldIDs := jobIDs(t, run)

	again, err := d.rerunR13(rid, adminActor, py.NewOD("scope", "failed"))
	d.must(err)
	jobs := byKey(t, again)
	// 失败的 build 与它的下游（被跳过的 test、deploy）重跑；lint 是上次的那一行
	wantEq(t, "展示顺序不变", sortedJobField(t, again, "key"), canon(t, sortedJobField(t, run, "key")))
	state := map[string]any{}
	for key, j := range jobs {
		state[key] = []any{jsonDig(t, j, "attempt"), jsonDig(t, j, "status")}
	}
	wantEq(t, "哪些作业重跑了", state, `{
		"build": [2, "queued"], "test": [2, "waiting"], "deploy": [2, "waiting"], "lint": [1, "completed"]}`)
	for _, key := range []string{"build", "test", "deploy"} {
		if py.Str(jsonDig(t, jobs[key], "job_id")) == oldIDs[key] {
			t.Errorf("重跑的 %s 应是新的作业行", key)
		}
	}
	wantEq(t, "lint 还是上次的那一行", jsonDig(t, jobs["lint"], "job_id"), `"`+oldIDs["lint"]+`"`)
	sameJSON(t, "lint 的那一行", jobs["lint"], lint)
	wantEq(t, "每一次尝试的作业行数", d.jobRowsR13(rid), `[{"attempt": 1, "n": 4}, {"attempt": 2, "n": 3}]`)
	chain := d.chain(rid)
	wantEq(t, "重新运行的审计", chain[len(chain)-1].Payload,
		`{"attempt": 2, "scope": "failed", "jobs": ["build", "test", "deploy"]}`)

	d.runAll(worker, nil)
	done := d.detail(rid)
	wantFields(t, "第 2 次尝试跑完", done, `{"conclusion": "success"}`)
	wantEq(t, "结论", conclusions(t, done), `{"build": "success", "test": "success", "deploy": "success", "lint": "success"}`)
	sameJSON(t, "没有重跑的作业连任务都没再建", byKey(t, done)["lint"], lint)
	var tasks int64
	d.tx(func(tx pgx.Tx) {
		// 第 1 次尝试建了 2 个任务，重跑的 3 个作业各建了一个新任务，lint 没有再建
		d.must(tx.QueryRow(d.ctx, "SELECT count(*) FROM tasks t JOIN run_jobs j ON j.task_id = t.task_id WHERE j.run_id = $1",
			rid).Scan(&tasks))
	})
	if tasks != 5 {
		t.Errorf("这个 run 名下的任务应有 5 个，得到 %d 个", tasks)
	}

	// 历史尝试里 lint 的结果照旧看得到
	one := int64(1)
	before, err := runTx(d, func(tx pgx.Tx) (*py.OD, error) { return d.svc.GetRun(d.ctx, tx, rid, nil, &one) })
	d.must(err)
	wantEq(t, "第 1 次尝试的结论", conclusions(t, before),
		`{"build": "failure", "test": "skipped", "deploy": "skipped", "lint": "success"}`)
}

func TestRun13_RerunOneJobAndOneMatrixRow(t *testing.T) {
	d := newRunDB(t)
	worker := d.seedDefaultWorker()
	run := d.newRun(pushEvent("d-13ca"), chainWF, nil, createOpts{})
	rid := runIDOf(t, run)
	c := d.claim(worker)
	if c == nil || c.TaskID != taskIDOf(t, byKey(t, run)["build"]) {
		t.Fatalf("应领到 build 的任务：%v", c)
	}
	d.finish(worker, c, "success", "outputs", py.NewOD("ver", "1.2.3"))
	d.runAll(worker, nil)
	run = d.detail(rid)
	old := byKey(t, run)
	wantFields(t, "第 1 次尝试", run, `{"conclusion": "success"}`)
	wantEq(t, "build 的输出", jsonDig(t, old["build"], "outputs"), `{"ver": "1.2.3"}`)

	// 指定 test：它与依赖它的 deploy 重跑，build 沿用上一次的结果（输出还在）
	again, err := d.rerunR13(rid, adminActor, py.NewOD("scope", "job", "job_id", jsonDig(t, old["test"], "job_id")))
	d.must(err)
	jobs := byKey(t, again)
	brief := []any{}
	for _, j := range jobsOf(t, again) {
		brief = append(brief, []any{jsonDig(t, j, "key"), jsonDig(t, j, "attempt"), jsonDig(t, j, "status")})
	}
	wantEq(t, "指定作业重跑", brief, `[["build", 1, "completed"], ["test", 2, "queued"], ["deploy", 2, "waiting"]]`)
	sameJSON(t, "build 沿用上一次的那一行", jobs["build"], old["build"])
	chain := d.chain(rid)
	wantEq(t, "重新运行的审计", chain[len(chain)-1].Payload, `{"attempt": 2, "scope": "job", "jobs": ["test", "deploy"]}`)
	c = d.claim(worker)
	if c == nil || c.TaskID != taskIDOf(t, jobs["test"]) {
		t.Fatalf("应领到重跑的 test 的任务：%v", c)
	}
	// 下游拿到的 needs 上下文取每个作业当前的那一行：build 是上一次尝试的结果
	wantEq(t, "下游拿到的 needs 上下文", jsonDig(t, c.Payload, "job", "context", "needs"),
		`{"build": {"result": "success", "outputs": {"ver": "1.2.3"}}}`)
	d.finish(worker, c, "success")
	c = d.claim(worker)
	if c == nil || c.TaskID != taskIDOf(t, byKey(t, d.detail(rid))["deploy"]) {
		t.Fatalf("应领到重跑的 deploy 的任务：%v", c)
	}
	d.finish(worker, c, "success")
	done := d.detail(rid)
	wantFields(t, "第 2 次尝试跑完", done, `{"conclusion": "success"}`)
	sameJSON(t, "build 还是上一次的那一行", byKey(t, done)["build"], old["build"])

	// 不在这个 run 里的作业 → 404；没有作业行 → 409 run_not_rerunnable
	unknown := pgtest.NewID(t)
	if _, err = d.rerunR13(rid, adminActor, py.NewOD("scope", "job", "job_id", unknown)); err == nil {
		t.Fatal("不在这个 run 里的作业应报 404")
	} else {
		expectRunCode(t, err, pyErrNotFound, 404)
	}
	bad := "on: push\njobs:\n  hello:\n    runs-on: ubuntu-latest\n    concurrency: {group: deploy}\n    steps: [{run: echo}]\n"
	broken := d.newRun(pushEvent("d-13cb"), bad, "startup_failure", createOpts{})
	if _, err = d.rerunR13(runIDOf(t, broken), adminActor, nil); err == nil {
		t.Fatal("没有作业行的 run 应报 409")
	} else {
		expectRunCode(t, err, "run_not_rerunnable", 409)
	}
	brokenID := runIDOf(t, broken)
	sameJSON(t, "启动失败的 run 的尝试记录", jsonDig(t, d.detail(brokenID), "attempts"), []any{py.NewOD(
		"attempt", int64(1), "status", "completed", "conclusion", "startup_failure", "error", jsonDig(t, broken, "error"),
		"started_at", nil, "completed_at", jsonDig(t, broken, "completed_at"),
		"created_by", jsonDig(t, broken, "created_by"), "created_at", jsonDig(t, broken, "created_at"))})

	// 矩阵（关掉 fail-fast，四行各跑各的）：只有失败的那一行重跑
	content := strings.Replace(matrixWF, "    strategy:\n", "    strategy:\n      fail-fast: false\n", 1)
	run = d.newRun(pushEvent("d-13cc"), content, nil, createOpts{})
	mx := d.seedMatrixWorker() // 两种系统都能跑
	rid = runIDOf(t, run)
	rowsOf := map[string]*py.OD{}
	for _, j := range jobsOf(t, run) {
		rowsOf[py.Str(jsonDig(t, j, "name"))] = j
	}
	if len(rowsOf) != 4 {
		t.Fatalf("矩阵应展开成 4 个作业，得到 %d 个", len(rowsOf))
	}
	failed := sortedKeys(rowsOf)[0]
	d.runAll(mx, map[string]bool{taskIDOf(t, rowsOf[failed]): true})
	run = d.detail(rid)
	wantFields(t, "矩阵跑完", run, `{"conclusion": "failure"}`)
	wantEq(t, "失败的那一行", conclusionByName(t, run)[failed], `"failure"`)
	again, err = d.rerunR13(rid, adminActor, py.NewOD("scope", "failed"))
	d.must(err)
	if len(jobsOf(t, again)) != 4 {
		t.Fatalf("当前视图里还是 4 个作业，得到 %d 个", len(jobsOf(t, again)))
	}
	state := map[string]any{}
	for _, j := range jobsOf(t, again) {
		state[py.Str(jsonDig(t, j, "name"))] = []any{jsonDig(t, j, "attempt"), jsonDig(t, j, "status")}
	}
	wantEq(t, "失败的那一行重跑", state[failed], `[2, "queued"]`)
	for name, s := range state {
		if name != failed && canon(t, s) != `[1,"completed"]` {
			t.Errorf("没失败的 %s 不该重跑：%s", name, canon(t, s))
		}
	}
	wantEq(t, "每一次尝试的作业行数", d.jobRowsR13(rid), `[{"attempt": 1, "n": 4}, {"attempt": 2, "n": 1}]`)
	d.runAll(mx, nil)
	wantEq(t, "重跑之后的结论", jsonDig(t, d.detail(rid), "conclusion"), `"success"`)
}

func sortedKeys[M ~map[string]*py.OD](m M) []string {
	out := make([]string, 0, len(m))
	for key := range m {
		out = append(out, key)
	}
	slices.Sort(out)
	return out
}

// conclusionByName：{作业名: 结论}。
func conclusionByName(t *testing.T, run *py.OD) map[string]any {
	t.Helper()
	out := map[string]any{}
	for _, j := range jobsOf(t, run) {
		out[py.Str(jsonDig(t, j, "name"))] = jsonDig(t, j, "conclusion")
	}
	return out
}

func TestRun13_RerunRefusals(t *testing.T) {
	d := newRunDB(t)
	worker := d.seedDefaultWorker()
	run := d.newRun(pushEvent("d-13da"), helloWF, nil, createOpts{})
	rid := runIDOf(t, run)
	// Python 的 new_run 走的是 HTTP 建接口，拿回的 run 是完整的详情；Go 这边 CreateRun 的回包不带事件，
	// 所以建完立刻取一份详情当作「最初的样子」。
	created := d.detail(rid)
	if _, err := d.rerunR13(rid, adminActor, nil); err == nil {
		t.Fatal("没结束的 run 应报 409")
	} else {
		expectRunCode(t, err, "run_not_completed", 409)
	}
	d.runAll(worker, nil)
	if _, err := d.rerunR13(rid, adminActor, py.NewOD("scope", "failed")); err == nil {
		t.Fatal("没有失败的作业应报 409")
	} else {
		expectRunCode(t, err, "no_failed_jobs", 409)
	}

	// 普通用户看不到这个仓库上的 run
	if _, err := d.rerunR13(rid, "alice", nil); err == nil {
		t.Fatal("普通用户应报 404")
	} else {
		expectNotFound(t, err)
	}
	// 所属仓库已停用
	d.shared.ExecSQL("UPDATE repositories SET status = 'suspended' WHERE full_name = 'ohpcd/demo'")
	if _, err := d.rerunR13(rid, adminActor, nil); err == nil {
		t.Fatal("所属仓库已停用应报 409")
	} else {
		expectRunCode(t, err, "repository_not_active", 409)
	}
	d.shared.ExecSQL("UPDATE repositories SET status = 'approved' WHERE full_name = 'ohpcd/demo'")
	// 这个工作流已被停用（仓库在工作流之前：仓库停用时报的仍是上面那一个）
	d.shared.ExecSQL("INSERT INTO workflow_states (repo_id, workflow_path, state, updated_by)"+
		" SELECT r.repo_id, r.workflow_path, 'disabled_manually', 'admin' FROM runs r WHERE r.run_id = $1",
		pgtest.MustUUID(t, rid))
	if _, err := d.rerunR13(rid, adminActor, nil); err == nil {
		t.Fatal("工作流已停用应报 409")
	} else {
		expectRunCode(t, err, "workflow_disabled", 409)
	}
	if got := jsonDig(t, d.detail(rid), "workflow_state"); got != "disabled_manually" {
		t.Errorf("详情里的 workflow_state 应是 disabled_manually，得到 %v", got)
	}
	d.shared.ExecSQL("DELETE FROM workflow_states")
	if got := jsonDig(t, d.detail(rid), "workflow_state"); got != "active" {
		t.Errorf("删掉停用记录之后详情里的 workflow_state 应是 active，得到 %v", got)
	}
	// 最初运行在 30 天之前
	d.shared.ExecSQL("UPDATE runs SET created_at = now() - interval '31 days' WHERE run_id = $1", pgtest.MustUUID(t, rid))
	if _, err := d.rerunR13(rid, adminActor, nil); err == nil {
		t.Fatal("最初运行在 30 天之前应报 409")
	} else {
		expectRunCode(t, err, "rerun_window_expired", 409)
	}
	d.shared.ExecSQL("UPDATE runs SET created_at = now() WHERE run_id = $1", pgtest.MustUUID(t, rid))
	// 已经重新运行过 50 次
	d.shared.ExecSQL("UPDATE runs SET run_attempt = 51 WHERE run_id = $1", pgtest.MustUUID(t, rid))
	if _, err := d.rerunR13(rid, adminActor, nil); err == nil {
		t.Fatal("已经重新运行过 50 次应报 409")
	} else {
		expectRunCode(t, err, "rerun_limit", 409)
	}
	d.shared.ExecSQL("UPDATE runs SET run_attempt = 1 WHERE run_id = $1", pgtest.MustUUID(t, rid))
	// 参数不对
	unknown := pgtest.NewID(t)
	for i, body := range []*py.OD{
		py.NewOD("scope", "everything"), py.NewOD("scope", "job"), py.NewOD("scope", "all", "job_id", unknown),
	} {
		if _, err := d.rerunR13(rid, adminActor, body); err == nil {
			t.Fatalf("第 %d 份参数不对的请求应报 422", i+1)
		} else {
			expectValidation(t, err)
		}
	}
	if _, err := d.rerunR13("not-a-uuid", adminActor, nil); err == nil {
		t.Fatal("run 编号不是 UUID 应报 422")
	} else {
		expectValidation(t, err)
	}

	// 都被拦下了：run 没有被改动，也没有多出任何记录
	after := d.detail(rid)
	wantFields(t, "被拒绝之后", after, `{"run_attempt": 1, "status": "completed"}`)
	sameJSON(t, "事件", jsonDig(t, after, "event"), jsonDig(t, created, "event"))
	afterEvent, _ := jsonDig(t, after, "event").(*py.OD)
	wantMissing(t, "事件", afterEvent, "triggering_actor")
	wantEq(t, "尝试记录", attemptSummary(t, after, "attempt"), `[[1]]`)
	wantEq(t, "每一次尝试的作业行数", d.jobRowsR13(rid), `[{"attempt": 1, "n": 1}]`)
	if slices.Contains(chainTypes(d.chain(rid)), "run.attempt_started") {
		t.Errorf("被拒绝时不应记 run.attempt_started")
	}

	// 服务令牌也能调用；发起人记成 service:<名>
	again, err := d.rerunR13(rid, "", nil)
	d.must(err)
	againEvent, _ := jsonDig(t, again, "event").(*py.OD)
	wantEq(t, "服务令牌发起的重新运行", jsonDig(t, againEvent, "triggering_actor"), `"service:ingress"`)
	records := attemptItems(t, again)
	wantEq(t, "新尝试的发起人", jsonDig(t, records[len(records)-1], "created_by"), `"service:ingress"`)
}

func TestRun13_RerunJoinsTheConcurrencyGroupAgain(t *testing.T) {
	d := newRunDB(t)
	worker := d.seedDefaultWorker()
	content := grouped(t, "{group: deploy, queue: max}")
	first := d.newRun(pushEvent("d-13ea"), content, nil, createOpts{})
	second := d.newRun(pushEvent("d-13eb"), content, nil, createOpts{})
	firstID, secondID := runIDOf(t, first), runIDOf(t, second)
	wantEq(t, "second 一开始在等待", jsonDig(t, second, "status"), `"waiting"`)
	c := d.claim(worker)
	if c == nil || c.TaskID != taskIDOf(t, jobsOf(t, first)[0]) {
		t.Fatalf("应领到 first 的任务：%v", c)
	}
	d.finish(worker, c, "success")
	wantEq(t, "first 的结论", jsonDig(t, d.detail(firstID), "conclusion"), `"success"`)
	if n := d.admit(); n != 1 {
		t.Fatalf("放行循环应放行 1 个，得到 %d", n)
	}
	started := d.detail(secondID)
	wantFields(t, "放行之后的 second", started, `{"status": "queued"}`)
	wantSet(t, "second 的开始时间", jsonDig(t, started, "started_at"))

	// 组被 second 占着：重新运行的 first 排队等，不抢组
	again, err := d.rerunR13(firstID, adminActor, nil)
	d.must(err)
	wantFields(t, "重新运行的 first", again,
		`{"run_attempt": 2, "status": "waiting", "started_at": null, "concurrency_group": "deploy"}`)
	wantFields(t, "重新运行的 first 的作业", jobsOf(t, again)[0], `{"status": "waiting", "task_id": null}`)
	d.wantWaiting(firstID)
	if n := d.admit(); n != 0 {
		t.Fatalf("组被占着时不应放行，得到 %d", n)
	}
	c = d.claim(worker)
	if c == nil || c.TaskID != taskIDOf(t, jobsOf(t, started)[0]) { // 只有占着组的 run 有任务
		t.Fatalf("应领到 second 的任务：%v", c)
	}

	// second 跑完：重新运行的 first 接着进组
	d.finish(worker, c, "success")
	if n := d.admit(); n != 1 {
		t.Fatalf("second 跑完之后应放行 1 个，得到 %d", n)
	}
	resumed := d.detail(firstID)
	wantFields(t, "重新进组的 first", resumed, `{"status": "queued"}`)
	wantSet(t, "重新进组的开始时间", jsonDig(t, resumed, "started_at"))
	c = d.claim(worker)
	if c == nil || c.TaskID != taskIDOf(t, jobsOf(t, resumed)[0]) {
		t.Fatalf("应领到重新进组的 first 的任务：%v", c)
	}
	d.finish(worker, c, "success")
	done := d.detail(firstID)
	wantFields(t, "重新运行跑完", done, `{"run_attempt": 2, "conclusion": "success"}`)
	wantEq(t, "两次尝试的结论", attemptSummary(t, done, "attempt", "conclusion"), `[[1, "success"], [2, "success"]]`)
	if n := d.admit(); n != 0 {
		t.Fatalf("最后不应再有放行，得到 %d", n)
	}
	if c = d.claim(worker); c != nil {
		t.Fatalf("队列应当空了，却领到 %v", c)
	}
	d.chainIntact(firstID)
	d.chainIntact(secondID)
}
