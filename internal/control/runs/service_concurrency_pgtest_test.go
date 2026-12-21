package runs

// 真 PG 的 run 编排测试——并发组（concurrency）/ 矩阵的 fail-fast 与 max-parallel / 下游等矩阵的全部行。
// 设施见 service_pgtest_test.go。
//
// 直接调 AdmitWaiting（放行循环每轮调的就是它）。最后一条只看放行循环本身。

import (
	"context"
	"errors"
	"fmt"
	"maps"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"

	"github.com/OpenHarmonyPCDeveloper/ohpcd-kernel/control/lease"
	"github.com/OpenHarmonyPCDeveloper/ohpcd-kernel/control/scheduler"
	"github.com/OpenHarmonyPCDeveloper/ohpcd-kernel/pgtest"
	"github.com/OpenHarmonyPCDeveloper/ohpcd-kernel/py"
)

// ─────────────────────────────────────────────────────────────
// 用例共用的小工具
// ─────────────────────────────────────────────────────────────

// grouped：Python 的 grouped——给工作流加上工作流级 concurrency（顶层的 jobs 之前）；content 缺省是 HELLO。
func grouped(t *testing.T, block string, content ...string) string {
	t.Helper()
	text := helloWF
	if len(content) > 0 {
		text = content[0]
	}
	if strings.Count(text, "\njobs:\n") != 1 {
		t.Fatalf("样本里应恰有一个顶层的 jobs：\n%s", text)
	}
	return strings.Replace(text, "\njobs:\n", "\nconcurrency: "+block+"\njobs:\n", 1)
}

// admit：Python 的 admit()——放行循环的一轮（同一个函数，不经过定时）。
func (d *runDB) admit() int {
	d.t.Helper()
	n := 0
	d.tx(func(tx pgx.Tx) {
		var err error
		n, err = d.svc.AdmitWaiting(d.ctx, tx)
		d.must(err)
	})
	return n
}

// waitingIDs：Python 的 waiting_ids——按「等待中」列出来的 run，按 run_id 排序。
func (d *runDB) waitingIDs() []string {
	d.t.Helper()
	listed, err := d.listRuns(map[string]string{"status": "waiting"})
	d.must(err)
	out := []string{}
	for _, r := range listed.items {
		out = append(out, runIDOf(d.t, r))
	}
	slices.Sort(out)
	return out
}

// wantWaiting：等待中的 run 恰是这几个（Python 的 assert await waiting_ids(env) == [...]）。
func (d *runDB) wantWaiting(ids ...string) {
	d.t.Helper()
	sameJSON(d.t, "等待中的 run", d.waitingIDs(), append([]string{}, ids...))
}

// seedMatrixWorker：Python 的 worker(env, …, caps=["linux", "macos", "shell"])——矩阵各行都能领的假工位。
func (d *runDB) seedMatrixWorker() string {
	d.t.Helper()
	var id string
	d.tx(func(tx pgx.Tx) { id = d.seedWorker(tx, []string{"linux", "macos", "shell"}, `["ci.actions"]`) })
	return id
}

// failLikeCancelled：Python 的 fail_like_cancelled——工位按「被取消」收场上报，任务应进死信。
func (d *runDB) failLikeCancelled(workerID string, c *lease.ClaimedTask) {
	d.t.Helper()
	if final := d.fail(workerID, c, "操作已被取消", false); final != "dead_letter" {
		d.t.Fatalf("按取消收场上报后任务应 dead_letter，得到 %s", final)
	}
}

// jobStatuses：Python 的 [j["status"] for j in run["jobs"]]（不排序）。
func jobStatuses(t *testing.T, run *py.OD) []any {
	t.Helper()
	out := []any{}
	for _, j := range jobsOf(t, run) {
		out = append(out, jsonDig(t, j, "status"))
	}
	return out
}

// sortedJobField：Python 的 sorted(j[<key>] for j in run["jobs"])——用到它的几处该字段都有值。
func sortedJobField(t *testing.T, run *py.OD, key string) []string {
	t.Helper()
	out := []string{}
	for _, j := range jobsOf(t, run) {
		out = append(out, py.Str(jsonDig(t, j, key)))
	}
	slices.Sort(out)
	return out
}

// wantClaim：认领到一条任务，恰是这个 run 的第一个作业的；队列空了即测试失败。
func (d *runDB) wantClaim(what string, workerID string, run *py.OD) *lease.ClaimedTask {
	d.t.Helper()
	c := d.claim(workerID)
	if c == nil {
		d.t.Fatalf("%s：应领到任务，队列是空的", what)
	}
	if want := taskIDOf(d.t, jobsOf(d.t, run)[0]); c.TaskID != want {
		d.t.Fatalf("%s：领到的不是该 run 第一个作业的任务（得到 %s，应为 %s）", what, c.TaskID, want)
	}
	return c
}

// wantReason：任务上请求取消的原因（Python 的 task["cancel_request"]["reason"] == …）。
func wantReason(t *testing.T, task *scheduler.Task, reason string) {
	t.Helper()
	if task.CancelRequest == nil || task.CancelRequest.Reason == nil || *task.CancelRequest.Reason != reason {
		t.Fatalf("任务的取消原因应是 %q，得到 %+v", reason, task.CancelRequest)
	}
}

// wantErrorText：run 的 error 里含这几个片段（Python 的 assert "…" in run["error"]）。
func wantErrorText(t *testing.T, what string, run *py.OD, parts ...string) {
	t.Helper()
	text := py.Str(jsonDig(t, run, "error"))
	for _, part := range parts {
		if !strings.Contains(text, part) {
			t.Fatalf("%s 的 error 应含 %q，得到 %q", what, part, text)
		}
	}
}

// ─────────────────────────────────────────────────────────────
// 并发组
// ─────────────────────────────────────────────────────────────

// Python：test_run11_concurrency_group_queues_and_admits_in_order
func TestRun11_ConcurrencyGroupQueuesAndAdmitsInOrder(t *testing.T) {
	d := newRunDB(t)
	worker := d.seedDefaultWorker()
	content := grouped(t, "{group: deploy, queue: max}")
	first := d.newRun(pushEvent("d-11a"), content, nil, createOpts{})
	second := d.newRun(pushEvent("d-11b"), content, nil, createOpts{})
	third := d.newRun(pushEvent("d-11c"), content, nil, createOpts{})
	firstID, secondID, thirdID := runIDOf(t, first), runIDOf(t, second), runIDOf(t, third)
	wantFields(t, "第一个 run", first, `{"status": "queued", "concurrency_group": "deploy"}`)
	pending := []string{secondID, thirdID}
	slices.Sort(pending)
	for _, run := range []*py.OD{second, third} {
		wantFields(t, "排在后面的 run", run, `{"status": "waiting", "started_at": null, "concurrency_group": "deploy"}`)
		wantFields(t, "排在后面的 run 的作业", jobsOf(t, run)[0], `{"status": "waiting", "task_id": null}`)
	}
	d.wantWaiting(pending...)
	events := d.chain(secondID)
	wantEq(t, "排在后面的 run 的审计链", chainTypes(events), `["run.created"]`)
	wantEq(t, "run.created 载荷里的并发组", jsonDig(t, events[0].Payload, "concurrency_group"), `"deploy"`)
	// 按「排队中」筛：等待中的两个不算排队中（同 GitHub，排队中与等待中是两个筛选项）
	queued, err := d.listRuns(map[string]string{"status": "queued", "limit": "200"})
	d.must(err)
	queuedIDs := map[string]bool{}
	for _, r := range queued.items {
		queuedIDs[runIDOf(t, r)] = true
	}
	if !queuedIDs[firstID] || queuedIDs[secondID] || queuedIDs[thirdID] {
		t.Fatalf("按排队中筛：应有第一个 run、没有等待中的两个，得到 %v", queuedIDs)
	}

	// 组里有人在跑：放行循环不放人；巡检也不会越过并发组把等待中的 run 派出去
	if n := d.admit(); n != 0 {
		t.Fatalf("组里有人在跑，放行循环不该放人：%d", n)
	}
	stats, err := d.tick(true)
	d.must(err)
	wantEq(t, "巡检", tickRuns(t, stats), `{"expired": 0, "settled": 1}`)
	d.wantWaiting(pending...)
	c := d.wantClaim("只有占着组的 run 有任务", worker, first)
	d.finish(worker, c, "success")
	wantEq(t, "第一个 run 的结论", jsonDig(t, d.detail(firstID), "conclusion"), `"success"`)
	d.wantWaiting(pending...) // 放行之前两个人都还在排队

	// 组空出来了：最早排队的那个开始（按建 run 的先后）
	if n := d.admit(); n != 1 {
		t.Fatalf("组空出来了，放行循环应放一个：%d", n)
	}
	started := d.detail(secondID)
	wantEq(t, "第二个 run", jsonDig(t, started, "status"), `"queued"`)
	wantSet(t, "第二个 run 的 started_at", jsonDig(t, started, "started_at"))
	wantEq(t, "第二个 run 的作业", jsonDig(t, jobsOf(t, started)[0], "status"), `"queued"`)
	wantSet(t, "第二个 run 的作业的 task_id", jsonDig(t, jobsOf(t, started)[0], "task_id"))
	wantEq(t, "第三个 run", jsonDig(t, d.detail(thirdID), "status"), `"waiting"`)
	d.wantWaiting(thirdID)
	c = d.wantClaim("第二个 run 开始后", worker, started)
	d.finish(worker, c, "success")
	if n := d.admit(); n != 1 {
		t.Fatalf("组又空出来了，放行循环应放一个：%d", n)
	}
	started = d.detail(thirdID)
	wantEq(t, "第三个 run", jsonDig(t, started, "status"), `"queued"`)
	wantSet(t, "第三个 run 的 started_at", jsonDig(t, started, "started_at"))
	d.wantWaiting()
	c = d.wantClaim("第三个 run 开始后", worker, started)
	d.finish(worker, c, "success")
	wantEq(t, "第三个 run 的结论", jsonDig(t, d.detail(thirdID), "conclusion"), `"success"`)
	if n := d.admit(); n != 0 {
		t.Fatalf("没有人排队了，放行循环不该放人：%d", n)
	}
	if c := d.claim(worker); c != nil {
		t.Fatalf("队列应是空的，领到了 %s", c.TaskID)
	}
	for _, id := range []string{firstID, secondID, thirdID} {
		d.chainIntact(id)
	}
}

// Python：test_run11_concurrency_single_queue_replaces_the_pending_run
func TestRun11_ConcurrencySingleQueueReplacesThePendingRun(t *testing.T) {
	d := newRunDB(t)
	worker := d.seedDefaultWorker()
	content := grouped(t, "deploy")
	first := d.newRun(pushEvent("d-11ba"), content, nil, createOpts{})
	firstID := runIDOf(t, first)
	second := d.newRun(pushEvent("d-11bb"), content, nil, createOpts{})
	secondID := runIDOf(t, second)
	wantEq(t, "第二个 run", jsonDig(t, second, "status"), `"waiting"`)
	third := d.newRun(pushEvent("d-11bc"), content, nil, createOpts{})
	thirdID := runIDOf(t, third)
	// 缺省 queue: single——组里只留一个等待中的，新来的顶掉原先排着的
	wantEq(t, "第三个 run", jsonDig(t, third, "status"), `"waiting"`)
	replaced := d.detail(secondID)
	wantFields(t, "被顶掉的 run", replaced, `{"status": "completed", "conclusion": "cancelled", "started_at": null}`)
	wantSet(t, "被顶掉的 run 的 cancel_requested_at", jsonDig(t, replaced, "cancel_requested_at"))
	wantErrorText(t, "被顶掉的 run", replaced, "deploy", "取代")
	wantFields(t, "被顶掉的 run 的作业", jobsOf(t, replaced)[0], `{"conclusion": "cancelled", "error": "concurrency_replaced"}`)
	events := d.chain(secondID)
	wantEq(t, "被顶掉的 run 的审计链", chainTypes(events),
		`["run.created", "run.cancelled", "run.job_completed", "run.completed"]`)
	wantEq(t, "run.cancelled 的主体", events[1].Actor, `"control"`)
	wantEq(t, "run.cancelled 的载荷", events[1].Payload, `{"reason": "concurrency_replaced", "concurrency_group": "deploy"}`)
	wantEq(t, "run.completed 载荷里的结论", jsonDig(t, events[len(events)-1].Payload, "conclusion"), `"cancelled"`)
	d.chainIntact(secondID)
	d.wantWaiting(thirdID)
	wantNil(t, "第一个 run 的 cancel_requested_at", jsonDig(t, d.detail(firstID), "cancel_requested_at"))

	c := d.wantClaim("占着组的 run", worker, first)
	d.finish(worker, c, "success")
	if n := d.admit(); n != 1 {
		t.Fatalf("组空出来了，放行循环应放一个：%d", n)
	}
	started := d.detail(thirdID)
	wantEq(t, "第三个 run", jsonDig(t, started, "status"), `"queued"`)
	wantSet(t, "第三个 run 的 started_at", jsonDig(t, started, "started_at"))
	c = d.wantClaim("第三个 run 开始后", worker, started)
	d.finish(worker, c, "success")
	wantEq(t, "第三个 run 的结论", jsonDig(t, d.detail(thirdID), "conclusion"), `"success"`)
	wantEq(t, "被顶掉的不会复活", jsonDig(t, d.detail(secondID), "status"), `"completed"`)
}

// Python：test_run11_concurrency_cancel_in_progress
func TestRun11_ConcurrencyCancelInProgress(t *testing.T) {
	d := newRunDB(t)
	worker := d.seedDefaultWorker()
	content := grouped(t, "{group: deploy, cancel-in-progress: true}")
	first := d.newRun(pushEvent("d-11ca"), content, nil, createOpts{})
	firstID := runIDOf(t, first)
	c := d.claim(worker)
	if c == nil {
		t.Fatal("第一个 run 的作业应可认领")
	}
	d.start(worker, c)
	second := d.newRun(pushEvent("d-11cb"), content, nil, createOpts{})
	// 正在跑的那个被请求取消（租约不动，等工位收尾上报）；新来的立即开始
	old := d.detail(firstID)
	wantFields(t, "被请求取消的 run", old, `{"status": "in_progress", "conclusion": null}`)
	wantSet(t, "被请求取消的 run 的 cancel_requested_at", jsonDig(t, old, "cancel_requested_at"))
	task := d.task(c.TaskID)
	wantEq(t, "被请求取消的任务", task.Status, `"running"`)
	wantReason(t, task, "concurrency_cancel_in_progress")
	events := d.chain(firstID)
	wantEq(t, "run 链上的第二条", events[1].EventType, `"run.cancelled"`)
	wantEq(t, "run.cancelled 的主体", events[1].Actor, `"control"`)
	wantEq(t, "run.cancelled 的载荷", events[1].Payload,
		`{"reason": "concurrency_cancel_in_progress", "concurrency_group": "deploy"}`)
	notes := d.taskEvents(c.TaskID, "task.cancel_requested")
	if len(notes) != 1 || notes[0].Actor != "control" {
		t.Fatalf("task.cancel_requested 应恰有一条、由 control 记：%+v", notes)
	}
	wantEq(t, "task.cancel_requested 的载荷", notes[0].Payload, `{"reason": "concurrency_cancel_in_progress"}`)
	wantFields(t, "新来的 run", second, `{"status": "queued"}`)
	wantSet(t, "新来的 run 的 started_at", jsonDig(t, second, "started_at"))
	worker2 := d.seedDefaultWorker() // 工位容量是 1：旧任务还占着第一个工位
	fresh := d.claim(worker2)
	if fresh == nil || fresh.TaskID != taskIDOf(t, jobsOf(t, second)[0]) {
		t.Fatalf("第二个工位应领到新 run 的任务，得到 %+v", fresh)
	}

	d.failLikeCancelled(worker, c)
	done := d.detail(firstID)
	wantFields(t, "被取消的 run", done, `{"status": "completed", "conclusion": "cancelled"}`)
	wantErrorText(t, "被取消的 run", done, "cancel-in-progress")
	wantEq(t, "被取消的 run 的作业", jsonDig(t, jobsOf(t, done)[0], "conclusion"), `"cancelled"`)
	d.chainIntact(firstID)
	d.finish(worker2, fresh, "success")
	wantEq(t, "新来的 run 的结论", jsonDig(t, d.detail(runIDOf(t, second)), "conclusion"), `"success"`)
	if c := d.claim(worker); c != nil {
		t.Fatalf("第一个工位的队列应是空的，领到了 %s", c.TaskID)
	}
	if c := d.claim(worker2); c != nil {
		t.Fatalf("第二个工位的队列应是空的，领到了 %s", c.TaskID)
	}
}

// Python：test_run11_concurrency_queue_max_is_capped
func TestRun11_ConcurrencyQueueMaxIsCapped(t *testing.T) {
	d := newRunDB(t)
	worker := d.seedDefaultWorker()
	content := grouped(t, "{group: deploy, queue: max}")
	holder := d.newRun(pushEvent("d-11da"), content, nil, createOpts{})
	for i := range 100 {
		run := d.newRun(pushEvent(fmt.Sprintf("d-11dq-%d", i)), content, nil, createOpts{})
		if status := jsonDig(t, run, "status"); !jsonIs(t, status, `"waiting"`) {
			t.Fatalf("第 %d 个排队的 run 应是 waiting，得到 %v", i, status)
		}
	}
	extra := d.newRun(pushEvent("d-11dx"), content, nil, createOpts{})
	// 排满了（100 个）再来：新来的那一个被取消
	wantFields(t, "排满之后新来的 run", extra, `{"status": "completed", "conclusion": "cancelled"}`)
	wantErrorText(t, "排满之后新来的 run", extra, "100", "queue: max")
	wantEq(t, "它的作业的 error", jsonDig(t, jobsOf(t, extra)[0], "error"), `"concurrency_queue_full"`)
	listed, err := d.listRuns(map[string]string{"status": "waiting", "limit": "200"})
	d.must(err)
	if listed.total != 100 {
		t.Fatalf("等待中的 run 应有 100 个，得到 %d", listed.total)
	}
	c := d.wantClaim("占着组的 run", worker, holder)
	d.finish(worker, c, "success")
	if n := d.admit(); n != 1 {
		t.Fatalf("组空出来了，放行循环应放一个：%d", n)
	}
	listed, err = d.listRuns(map[string]string{"status": "waiting", "limit": "200"})
	d.must(err)
	if listed.total != 99 {
		t.Fatalf("放行一个之后等待中的 run 应有 99 个，得到 %d", listed.total)
	}
}

// Python：test_run11_concurrency_group_expression_and_startup_failures
func TestRun11_ConcurrencyGroupExpressionAndStartupFailures(t *testing.T) {
	d := newRunDB(t)
	first := d.newRun(pushEvent("d-11ea"), grouped(t, "'${{ github.ref_name }}-deploy'"), nil, createOpts{})
	wantEq(t, "组名里的表达式", jsonDig(t, first, "concurrency_group"), `"main-deploy"`)
	// 组名不分大小写：写法不同、求出来是同一个组，照常排队
	other := d.newRun(pushEvent("d-11eb"), grouped(t, "Main-Deploy"), nil, createOpts{})
	wantFields(t, "组名大小写不同的 run", other, `{"status": "waiting", "concurrency_group": "main-deploy"}`)
	// 求出来 queue: max 与 cancel-in-progress 为真：run 以 startup_failure 结案并写明原因
	bad := d.newRun(pushEvent("d-11ec"),
		grouped(t, "{group: a, queue: max, 'cancel-in-progress': '${{ true }}'}"), "startup_failure", createOpts{})
	wantFields(t, "queue 与 cancel-in-progress 冲突的 run", bad, `{"status": "completed", "conclusion": "startup_failure"}`)
	wantErrorText(t, "queue 与 cancel-in-progress 冲突的 run", bad, "cancel-in-progress")
	bad = d.newRun(pushEvent("d-11ed"), grouped(t, "'${{ inputs.nothing }}'"), "startup_failure", createOpts{})
	wantEq(t, "组名求出来是空的 run", jsonDig(t, bad, "conclusion"), `"startup_failure"`)
	wantErrorText(t, "组名求出来是空的 run", bad, "空")
	// 作业级 concurrency 这一代不支持：编译期就说明
	jobLevel := strings.Replace(helloWF, "    runs-on: ubuntu-latest\n", "    runs-on: ubuntu-latest\n    concurrency: a\n", 1)
	bad = d.newRun(pushEvent("d-11ee"), jobLevel, "startup_failure", createOpts{})
	wantEq(t, "作业级 concurrency 的 run", jsonDig(t, bad, "conclusion"), `"startup_failure"`)
	wantErrorText(t, "作业级 concurrency 的 run", bad, "jobs.hello.concurrency 暂不支持")
	d.wantWaiting(runIDOf(t, other))
	// 没有 startup_failure 的那两个照常：一个占着组，一个排队
	listed, err := d.listRuns(map[string]string{"limit": "200"})
	d.must(err)
	byID := map[string]*py.OD{}
	for _, r := range listed.items {
		byID[runIDOf(t, r)] = r
	}
	wantEq(t, "占着组的 run", jsonDig(t, byID[runIDOf(t, first)], "status"), `"queued"`)
	wantEq(t, "startup_failure 的 run", jsonDig(t, byID[runIDOf(t, bad)], "status"), `"completed"`)
}

// Python：test_run11_concurrency_groups_are_independent
func TestRun11_ConcurrencyGroupsAreIndependent(t *testing.T) {
	d := newRunDB(t)
	worker := d.seedDefaultWorker()
	otherRepo := py.NewOD("provider", "atomgit", "full_name", "ohpcd/other")
	a := d.newRun(pushEvent("d-11fa"), grouped(t, "deploy"), nil, createOpts{})
	b := d.newRun(pushEvent("d-11fb"), grouped(t, "test"), nil, createOpts{})
	c := d.newRun(pushEvent("d-11fc"), helloWF, nil, createOpts{})
	dd := d.newRun(pushEvent("d-11fd"), grouped(t, "deploy"), nil, createOpts{repo: otherRepo})
	// 不同的组、没有组的、别的仓库里的同名组：互不影响，各自开始
	runs := []*py.OD{a, b, c, dd}
	statuses := []any{}
	for _, run := range runs {
		statuses = append(statuses, jsonDig(t, run, "status"))
	}
	wantEq(t, "四个 run 的状态", statuses, `["queued", "queued", "queued", "queued"]`)
	wantEq(t, "前三个 run 的并发组", []any{
		jsonDig(t, a, "concurrency_group"), jsonDig(t, b, "concurrency_group"), jsonDig(t, c, "concurrency_group"),
	}, `["deploy", "test", null]`)
	wantEq(t, "别的仓库里的同名组", jsonDig(t, dd, "concurrency_group"), `"deploy"`)
	seen := map[string]bool{}
	for range 4 {
		cl := d.claim(worker)
		if cl == nil {
			t.Fatal("四个 run 各有一个作业应可认领")
		}
		seen[cl.TaskID] = true
		d.finish(worker, cl, "success")
	}
	want := map[string]bool{}
	for _, run := range runs {
		want[taskIDOf(t, jobsOf(t, run)[0])] = true
	}
	if !maps.Equal(seen, want) {
		t.Fatalf("领到的任务应是四个 run 各一个：得到 %v，应为 %v", slices.Sorted(maps.Keys(seen)), slices.Sorted(maps.Keys(want)))
	}
}

// Python：test_run11_concurrency_approved_run_joins_the_group_on_approval
func TestRun11_ConcurrencyApprovedRunJoinsTheGroupOnApproval(t *testing.T) {
	d := newRunDB(t)
	worker := d.seedDefaultWorker()
	content := grouped(t, "deploy", bothWF)
	holder := d.newRun(pushEvent("d-11ga"), grouped(t, "deploy"), nil, createOpts{})
	pending := d.newRun(pullEvent("d-11gb", "fork", true), content, "fork_pull_request", createOpts{})
	pendingID := runIDOf(t, pending)
	wantEq(t, "等审批的 run", jsonDig(t, pending, "status"), `"action_required"`)
	approved, err := d.approve(pendingID, adminActor)
	d.must(err)
	// 放行之后组里有人在跑：转去排队
	wantFields(t, "放行后的 run", approved, `{"status": "waiting", "started_at": null}`)
	wantFields(t, "放行后的 run 的作业", jobsOf(t, approved)[0], `{"status": "waiting", "task_id": null}`)
	d.wantWaiting(pendingID)
	c := d.wantClaim("占着组的 run", worker, holder)
	d.finish(worker, c, "success")
	if n := d.admit(); n != 1 {
		t.Fatalf("组空出来了，放行循环应放一个：%d", n)
	}
	started := d.detail(pendingID)
	wantEq(t, "开始之后的 run", jsonDig(t, started, "status"), `"queued"`)
	wantSet(t, "开始之后的 run 的 started_at", jsonDig(t, started, "started_at"))
	c = d.wantClaim("放行的 run 开始后", worker, started)
	d.finish(worker, c, "success")
	wantEq(t, "放行的 run 的结论", jsonDig(t, d.detail(pendingID), "conclusion"), `"success"`)
}

// Python：test_run11_concurrency_user_cancel_of_a_pending_run
func TestRun11_ConcurrencyUserCancelOfAPendingRun(t *testing.T) {
	d := newRunDB(t)
	worker := d.seedDefaultWorker()
	holder := d.newRun(pushEvent("d-11ha"), grouped(t, "deploy"), nil, createOpts{})
	pending := d.newRun(pushEvent("d-11hb"), grouped(t, "deploy", chainWF), nil, createOpts{})
	pendingID := runIDOf(t, pending)
	cancelled, err := d.cancelRun(pendingID, adminActor, nil)
	d.must(err)
	// 用户取消排队中的 run：没开始的作业记 cancelled，always() 的收尾作业照常运行
	wantEq(t, "被取消的 run", jsonDig(t, cancelled, "status"), `"queued"`)
	wantEq(t, "被取消的 run 的结论", conclusions(t, cancelled), `{"build": "cancelled", "test": "cancelled", "deploy": null}`)
	wantSet(t, "被取消的 run 的 cancel_requested_at", jsonDig(t, cancelled, "cancel_requested_at"))
	d.wantWaiting()
	// 收尾作业不算占着并发组：组里只有最初的那个占位者，新来的排在它后面
	later := d.newRun(pushEvent("d-11hc"), grouped(t, "deploy"), nil, createOpts{})
	wantEq(t, "后来排队的 run", jsonDig(t, later, "status"), `"waiting"`)
	if n := d.admit(); n != 0 {
		t.Fatalf("占位者还在跑，放行循环不该放人：%d", n)
	}
	seen := map[string]bool{}
	for range 2 { // 占位者的作业 + 被取消的 run 的收尾作业
		c := d.claim(worker)
		if c == nil {
			t.Fatal("应有占位者的作业与收尾作业各一条可认领")
		}
		seen[c.TaskID] = true
		d.finish(worker, c, "success")
	}
	want := map[string]bool{
		taskIDOf(t, jobsOf(t, holder)[0]):          true,
		taskIDOf(t, byKey(t, cancelled)["deploy"]): true,
	}
	if !maps.Equal(seen, want) {
		t.Fatalf("领到的任务应是占位者的作业与收尾作业：得到 %v，应为 %v", slices.Sorted(maps.Keys(seen)), slices.Sorted(maps.Keys(want)))
	}
	wantFields(t, "被取消的 run", d.detail(pendingID), `{"status": "completed", "conclusion": "cancelled"}`)
	if n := d.admit(); n != 1 {
		t.Fatalf("组空出来了，放行循环应放一个：%d", n)
	}
	wantSet(t, "后来排队的 run 的 started_at", jsonDig(t, d.detail(runIDOf(t, later)), "started_at"))
}

// ─────────────────────────────────────────────────────────────
// 矩阵的 max-parallel 与 fail-fast
// ─────────────────────────────────────────────────────────────

// Python：test_run11_max_parallel_limits_the_matrix
func TestRun11_MaxParallelLimitsTheMatrix(t *testing.T) {
	d := newRunDB(t)
	worker := d.seedMatrixWorker()
	content := strings.Replace(matrixWF, "    strategy:\n", "    strategy:\n      max-parallel: 2\n", 1)
	run := d.newRun(pushEvent("d-11ia"), content, nil, createOpts{})
	rid := runIDOf(t, run)
	wantEq(t, "矩阵作业的状态", jobStatuses(t, run), `["queued", "queued", "waiting", "waiting"]`)
	c := d.claim(worker)
	if c == nil {
		t.Fatal("矩阵的前两行应可认领")
	}
	wantEq(t, "任务载荷里的 strategy.max-parallel", jsonDig(t, c.Payload, "job", "context", "strategy", "max-parallel"), `2`)
	d.finish(worker, c, "success")
	// 有结论了就补位：同一时刻最多 2 个在跑
	run = d.detail(rid)
	wantEq(t, "补位之后的状态", sortedJobField(t, run, "status"), `["completed", "queued", "queued", "waiting"]`)
	for range 3 {
		c := d.claim(worker)
		if c == nil {
			t.Fatal("矩阵剩下的三行应可认领")
		}
		d.finish(worker, c, "success")
	}
	run = d.detail(rid)
	wantFields(t, "跑完的 run", run, `{"status": "completed", "conclusion": "success"}`)
	got := map[string]bool{}
	for _, v := range conclusions(t, run) {
		got[py.Str(v)] = true
	}
	if !maps.Equal(got, map[string]bool{"success": true}) {
		t.Fatalf("各行的结论应都是 success，得到 %v", got)
	}
	if c := d.claim(worker); c != nil {
		t.Fatalf("队列应是空的，领到了 %s", c.TaskID)
	}
}

// Python：test_run11_downstream_waits_for_every_matrix_row——下游要等矩阵作业的全部行都有结论才开始
// （同 GitHub 的 needs）：只有一行完成时不放行。
func TestRun11_DownstreamWaitsForEveryMatrixRow(t *testing.T) {
	d := newRunDB(t)
	worker := d.seedMatrixWorker()
	run := d.newRun(pushEvent("d-11ma"), matrixWF+`
  report:
    needs: build
    runs-on: linux
    steps:
      - run: echo done
`, nil, createOpts{})
	rid := runIDOf(t, run)
	// 四行矩阵一开始全部排队，下游在等
	wantEq(t, "一开始的状态", sortedJobField(t, run, "status"), `["queued", "queued", "queued", "queued", "waiting"]`)
	for range 3 {
		c := d.claim(worker)
		if c == nil {
			t.Fatal("矩阵的行应可认领")
		}
		d.finish(worker, c, "success")
		run = d.detail(rid)
		// 还有矩阵行没结束：下游继续等，没有为它建任务
		wantFields(t, "还有矩阵行没结束时的下游作业", byKey(t, run)["report"], `{"status": "waiting", "task_id": null}`)
		// 没有作业在执行、还有行排着队：这次运行是在排队，不是已经结束（同 GitHub 的 queued）
		wantEq(t, "还有矩阵行没结束时 run 的状态", jsonDig(t, run, "status"), `"queued"`)
	}
	c := d.claim(worker)
	if c == nil {
		t.Fatal("矩阵的最后一行应可认领")
	}
	d.finish(worker, c, "success")
	// 最后一行有结论，下游才放行；它拿到的上游结论由全部行算出
	run = d.detail(rid)
	report := byKey(t, run)["report"]
	wantFields(t, "最后一行完成后的下游作业", report, `{"status": "queued"}`)
	taskID := jsonDig(t, report, "task_id")
	if isNone(taskID) {
		t.Fatalf("最后一行完成后应为下游作业建任务：%s", canon(t, report))
	}
	c = d.claim(worker)
	if c == nil || c.TaskID != py.Str(taskID) {
		got := "空"
		if c != nil {
			got = c.TaskID
		}
		t.Fatalf("工位应领到下游作业的任务 %s，领到的是 %s", py.Str(taskID), got)
	}
	wantEq(t, "下游拿到的上游结论", jsonDig(t, c.Payload, "job", "context", "needs", "build", "result"), `"success"`)
	d.finish(worker, c, "success")
	run = d.detail(rid)
	wantFields(t, "跑完的 run", run, `{"status": "completed", "conclusion": "success"}`)
	if c := d.claim(worker); c != nil {
		t.Fatalf("队列应是空的，领到了 %s", c.TaskID)
	}
}

// Python：test_run11_matrix_fail_fast_cancels_waiting_and_running_siblings
func TestRun11_MatrixFailFastCancelsWaitingAndRunningSiblings(t *testing.T) {
	d := newRunDB(t)
	worker := d.seedMatrixWorker()
	worker2 := d.seedMatrixWorker() // 工位容量是 1：两条各用一个
	content := strings.Replace(matrixWF, "    strategy:\n", "    strategy:\n      max-parallel: 2\n", 1)
	run := d.newRun(pushEvent("d-11ja"), content, nil, createOpts{})
	rid := runIDOf(t, run)
	first, second := d.claim(worker), d.claim(worker2)
	if first == nil || second == nil {
		t.Fatal("两个工位应各领到矩阵的一行")
	}
	d.start(worker2, second) // 这一条先跑起来；另一条由 finish 自己启动
	d.finish(worker, first, "failure")
	// 缺省 fail-fast：没开始的记 cancelled；在跑的收到取消请求，等工位收尾上报
	run = d.detail(rid)
	jobs := jobsOf(t, run)
	byTask := map[string]*py.OD{}
	for _, j := range jobs {
		if id := jsonDig(t, j, "task_id"); !isNone(id) {
			byTask[py.Str(id)] = j
		}
	}
	wantEq(t, "失败的那一行", jsonDig(t, byTask[first.TaskID], "conclusion"), `"failure"`)
	wantFields(t, "正在跑的那一行", byTask[second.TaskID], `{"status": "in_progress", "conclusion": null}`)
	wantReason(t, d.task(second.TaskID), "matrix_fail_fast")
	untouched := []*py.OD{}
	for _, j := range jobs {
		if jsonIs(t, jsonDig(t, j, "status"), `"completed"`) && jsonIs(t, jsonDig(t, j, "conclusion"), `"cancelled"`) {
			untouched = append(untouched, j)
		}
	}
	if len(untouched) != 2 {
		t.Fatalf("还没开始的两行应记 cancelled：%d 行", len(untouched))
	}
	for _, j := range untouched {
		wantEq(t, "没开始的行的 error", jsonDig(t, j, "error"), `"matrix_fail_fast"`)
	}
	wantFields(t, "矩阵 run", run, `{"status": "in_progress", "conclusion": null}`)
	notes := d.taskEvents(second.TaskID, "task.cancel_requested")
	if len(notes) != 1 || notes[0].Actor != "control" {
		t.Fatalf("task.cancel_requested 应恰有一条、由 control 记：%+v", notes)
	}
	wantEq(t, "task.cancel_requested 的载荷", notes[0].Payload, `{"reason": "matrix_fail_fast"}`)
	d.failLikeCancelled(worker2, second)
	run = d.detail(rid)
	wantFields(t, "跑完的 run", run, `{"status": "completed", "conclusion": "failure"}`)
	wantEq(t, "各行的结论", sortedJobField(t, run, "conclusion"), `["cancelled", "cancelled", "cancelled", "failure"]`)
	if c := d.claim(worker); c != nil {
		t.Fatalf("队列应是空的，领到了 %s", c.TaskID)
	}
	d.chainIntact(rid)
}

// Python：test_run11_matrix_fail_fast_can_be_turned_off
func TestRun11_MatrixFailFastCanBeTurnedOff(t *testing.T) {
	d := newRunDB(t)
	worker := d.seedMatrixWorker()
	content := strings.Replace(matrixWF, "    strategy:\n", "    strategy:\n      fail-fast: false\n      max-parallel: 1\n", 1)
	run := d.newRun(pushEvent("d-11ka"), content, nil, createOpts{})
	rid := runIDOf(t, run)
	c := d.claim(worker)
	if c == nil {
		t.Fatal("矩阵的第一行应可认领")
	}
	d.finish(worker, c, "failure")
	run = d.detail(rid)
	// 关掉 fail-fast：其余的照常——max-parallel: 1，所以立刻补上了一个，另两个还在等
	wantEq(t, "关掉 fail-fast 之后的状态", sortedJobField(t, run, "status"), `["completed", "queued", "waiting", "waiting"]`)
	for range 3 {
		c := d.claim(worker)
		if c == nil {
			t.Fatal("矩阵剩下的三行应可认领")
		}
		d.finish(worker, c, "success")
	}
	run = d.detail(rid)
	wantEq(t, "关掉 fail-fast 的 run", jsonDig(t, run, "conclusion"), `"failure"`)
	wantEq(t, "各行的结论", sortedJobField(t, run, "conclusion"), `["failure", "success", "success", "success"]`)

	// continue-on-error 的作业失败不触发 fail-fast，也不拖累 run
	soft := strings.Replace(matrixWF, "    strategy:\n", "    continue-on-error: true\n    strategy:\n      max-parallel: 1\n", 1)
	run = d.newRun(pushEvent("d-11kb"), soft, nil, createOpts{})
	rid = runIDOf(t, run)
	c = d.claim(worker)
	if c == nil {
		t.Fatal("矩阵的第一行应可认领")
	}
	d.finish(worker, c, "failure")
	run = d.detail(rid)
	wantEq(t, "continue-on-error 时的状态", sortedJobField(t, run, "status"), `["completed", "queued", "waiting", "waiting"]`)
	for range 3 {
		c := d.claim(worker)
		if c == nil {
			t.Fatal("矩阵剩下的三行应可认领")
		}
		d.finish(worker, c, "success")
	}
	run = d.detail(rid)
	wantEq(t, "continue-on-error 的 run", jsonDig(t, run, "conclusion"), `"success"`)
	wantEq(t, "各行的结论", sortedJobField(t, run, "conclusion"), `["failure", "success", "success", "success"]`)
}

// Python：test_run11_sweep_skips_a_run_whose_row_is_locked
func TestRun11_SweepSkipsARunWhoseRowIsLocked(t *testing.T) {
	d := newRunDB(t)
	worker := d.seedDefaultWorker()
	run := d.newRun(pushEvent("d-11la"), helloWF, nil, createOpts{})
	rid, taskID := runIDOf(t, run), taskIDOf(t, jobsOf(t, run)[0])
	c := d.claim(worker)
	if c == nil {
		t.Fatal("假工位应领到任务")
	}

	d.svc.settle = func(context.Context, pgx.Tx, *string, *string, *string, bool) (string, error) {
		return "", errors.New("orchestrator bug")
	}
	d.finish(worker, c, "success") // 快路径被挡住：任务已完成，run 还没推进
	d.svc.settle = nil
	wantEq(t, "任务的最终状态", d.task(taskID).Status, `"completed"`)

	// 另一个事务占着 run 行：巡检不等它，直接跳过这一轮（不报错、不阻塞）
	holder := d.shared.Begin()
	_, err := holder.Tx.Exec(d.ctx, "SELECT 1 FROM runs WHERE run_id = CAST($1 AS uuid) FOR UPDATE", pgtest.MustUUID(t, rid))
	d.must(err)
	stats, err := d.tick(true)
	d.must(err)
	wantEq(t, "run 行被占着时的巡检", tickRuns(t, stats), `{"expired": 0, "settled": 0}`)
	wantEq(t, "run 行被占着时的 run", jsonDig(t, d.detail(rid), "status"), `"queued"`)
	holder.Rollback()
	// 行放开了：下一轮巡检推进它
	stats, err = d.tick(true)
	d.must(err)
	wantEq(t, "行放开后的巡检", jsonDig(t, tickRuns(t, stats), "settled"), `1`)
	wantFields(t, "兜底后的 run", d.detail(rid), `{"status": "completed", "conclusion": "success"}`)
}

// Go 侧补测（Python 没有对应用例）：CI 登记的放行循环（AdmitLoop）自己一轮一轮地做——组里有人在跑时什么都不放，
// 组空出来之后，下一轮之内把排队里的 run 放出去。
func TestRun11_RegisteredAdmitLoopAdmitsAWaitingRun(t *testing.T) {
	d := newRunDB(t)
	worker := d.seedDefaultWorker()
	content := grouped(t, "deploy")
	holder := d.newRun(pushEvent("d-11ma"), content, nil, createOpts{})
	pending := d.newRun(pushEvent("d-11mb"), content, nil, createOpts{})
	ctx, cancel := context.WithCancel(d.ctx)
	defer cancel()
	done := make(chan error, 1)
	go func() { done <- d.svc.AdmitLoop(d.pool).Run(ctx) }()
	// 组里有人在跑：循环转着，等待中的 run 不动
	d.wantWaiting(runIDOf(t, pending))
	d.finish(worker, d.wantClaim("占着组的 run", worker, holder), "success")
	// 组空出来了：等到循环把它放出去（每 AdmitInterval 一轮）
	deadline := time.Now().Add(10 * time.Second)
	for len(d.waitingIDs()) > 0 && time.Now().Before(deadline) {
		time.Sleep(50 * time.Millisecond)
	}
	d.wantWaiting()
	cancel()
	select {
	case err := <-done:
		if err != nil {
			t.Fatalf("ctx 取消后放行循环返回 %v，应为 nil", err)
		}
	case <-time.After(10 * time.Second):
		t.Fatal("ctx 取消后放行循环没有退出")
	}
	started := d.detail(runIDOf(t, pending))
	wantEq(t, "放行之后的 run", jsonDig(t, started, "status"), `"queued"`)
	wantSet(t, "放行之后的 run 的 started_at", jsonDig(t, started, "started_at"))
}
