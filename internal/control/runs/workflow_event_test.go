package runs

// `on` 过滤的各分支、needs 聚合、job 级 if、ci.actions 任务载荷的形状、与 Runner 的单位 / 路径契约。

import (
	"math/big"
	"strings"
	"testing"

	"github.com/OpenHarmonyPCDeveloper/ohpcd-kernel/py"
)

// list：测试里搭 YAML 读出来的那种数组。
func list(items ...any) *List { return &List{Items: items} }

func strs(items ...string) *List { return &List{Items: strsToAny(items)} }

// unitGithub：任务载荷用的 github 上下文。
func unitGithub() *Dict {
	return newDict("event_name", "push", "ref", "refs/heads/main", "job", "deploy")
}

// wantMatch：断言 match_event 的结果；note 为空串表示 None。
func wantMatch(t *testing.T, on any, ev *Dict, wantTriggered bool, wantNote string) {
	t.Helper()
	triggered, note, err := MatchEvent(on, ev)
	if err != nil {
		t.Fatalf("match_event(%s)：%v", canonJSON(on), err)
	}
	gotNote := ""
	if note != nil {
		gotNote = *note
	}
	if triggered != wantTriggered || gotNote != wantNote {
		t.Fatalf("match_event(%s, %s) = (%t, %q)，想要 (%t, %q)", canonJSON(on), canonJSON(ev), triggered, gotNote, wantTriggered, wantNote)
	}
}

// wantNotTriggered：只断言不触发（不钉备注是什么）。
func wantNotTriggered(t *testing.T, on any, ev *Dict) {
	t.Helper()
	triggered, _, err := MatchEvent(on, ev)
	if err != nil {
		t.Fatalf("match_event(%s)：%v", canonJSON(on), err)
	}
	if triggered {
		t.Fatalf("match_event(%s, %s) 触发了，想要不触发", canonJSON(on), canonJSON(ev))
	}
}

// jobWithIf：带 job 级 if 的单作业 workflow（condition 为空串就是不写 if）。
func jobWithIf(t *testing.T, condition string) *Job {
	t.Helper()
	raw := ""
	if condition != "" {
		raw = "    if: " + condition + "\n"
	}
	return one(t, "  build:\n    runs-on: linux\n"+raw+"    steps: [{run: x}]\n").Jobs[0]
}

func jobRuns(t *testing.T, job *Job, needs *Dict) bool {
	t.Helper()
	got, err := JobRuns(job, unitGithub(), needs, nil, false, nil)
	if err != nil {
		t.Fatalf("job_runs：%v", err)
	}
	return got
}

func failedNeeds() *Dict {
	return newDict("a", newDict("result", "failure", "outputs", NewDict()))
}

// ─────────────────────────────────────────────────────────────
// on：push
// ─────────────────────────────────────────────────────────────

func TestWorkflowPushBranchAndTagFilters(t *testing.T) {
	on := newDict("push", newDict("branches", strs("main", "releases/*")))
	wantMatch(t, on, unitEvent(), true, "")
	wantMatch(t, on, unitEvent("ref", "refs/heads/main"), true, "")
	wantMatch(t, on, unitEvent("ref", "refs/heads/dev"), false, "branches")
	wantMatch(t, on, unitEvent("ref", "refs/tags/v1"), false, "tags") // 只配 branches：tag 不触发

	on = newDict("push", newDict("tags", strs("v*")))
	wantMatch(t, on, unitEvent("ref", "refs/tags/v1.2"), true, "")
	wantNotTriggered(t, on, unitEvent()) // 只配 tags：分支不触发

	on = newDict("push", newDict("branches", strs("dev"), "tags", strs("v*")))
	wantMatch(t, on, unitEvent("ref", "refs/tags/v1"), true, "")
	wantNotTriggered(t, on, unitEvent())
}

func TestWorkflowPushIgnoreOnlyFilters(t *testing.T) {
	on := newDict("push", newDict("branches-ignore", strs("dev", "docs/**")))
	wantMatch(t, on, unitEvent(), true, "")
	wantMatch(t, on, unitEvent("ref", "refs/heads/dev"), false, "branches")
	wantNotTriggered(t, on, unitEvent("ref", "refs/heads/docs/a"))
	// 正模式里带 ! 的条目是二次排除：命中任一正模式之后，命中负模式仍然不触发
	on = newDict("push", newDict("branches", strs("main", "!main")))
	wantMatch(t, on, unitEvent(), false, "branches")
	on = newDict("push", newDict("branches", strs("releases/**", "!releases/**-rc")))
	wantMatch(t, on, unitEvent("ref", "refs/heads/releases/1.0"), true, "")
	wantNotTriggered(t, on, unitEvent("ref", "refs/heads/releases/1.0-rc"))
}

func TestWorkflowPushPathFilters(t *testing.T) {
	on := newDict("push", newDict("paths", strs("src/**", "!src/generated/**")))
	wantMatch(t, on, unitEvent("changed_files", strs("src/a.py")), true, "")
	// 一个被负模式排除、一个不匹配任何正模式 → 没有文件命中
	wantMatch(t, on, unitEvent("changed_files", strs("src/generated/x.py", "docs/r.md")), false, "paths")
	wantMatch(t, on, unitEvent("changed_files", strs("docs/r.md")), false, "paths")
	wantMatch(t, on, unitEvent("changed_files", nil), true, "changed_files_unknown")

	on = newDict("push", newDict("paths-ignore", strs("docs/**", "*.md")))
	wantMatch(t, on, unitEvent("changed_files", strs("src/a.py")), true, "")
	wantMatch(t, on, unitEvent("changed_files", strs("docs/r.md")), false, "paths_ignore")

	_, _, err := MatchEvent(newDict("push", newDict("paths", strs("a"), "paths-ignore", strs("b"))), unitEvent())
	wantWfErr(t, err, "不能同时写")
	_, _, err = MatchEvent(newDict("push", newDict("branches", strs("a"), "branches-ignore", strs("b"))), unitEvent())
	wantWfErr(t, err, "不能同时写")
}

func TestWorkflowOnWithoutFiltersTriggersForAnyRef(t *testing.T) {
	for _, on := range []any{"push", strs("push", "pull_request"), newDict("push", nil), newDict("push", NewDict())} {
		wantMatch(t, on, unitEvent(), true, "")
		wantMatch(t, on, unitEvent("ref", "refs/tags/v1"), true, "")
	}
}

func TestWorkflowEventNameMustBeListed(t *testing.T) {
	wantMatch(t, "push", unitEvent("name", "pull_request"), false, "event_name")
	wantMatch(t, newDict("push", newDict("branches", strs("main"))), unitEvent("name", "schedule"), false, "event_name")
}

func TestWorkflowOnListOfFilterObjects(t *testing.T) {
	on := newDict("pull_request", list(newDict("branches", strs("a")), newDict("branches", strs("b*"))))
	beta := func(base string) *Dict {
		return unitEvent("name", "pull_request", "action", "opened", "base_ref", base)
	}
	wantMatch(t, on, beta("refs/heads/beta"), true, "")
	wantMatch(t, on, beta("refs/heads/a"), true, "")
	wantMatch(t, on, beta("refs/heads/c"), false, "branches")
}

func TestWorkflowOnUnknownFilterKeyIsError(t *testing.T) {
	_, _, err := MatchEvent(newDict("push", newDict("types", strs("opened"))), unitEvent())
	wantWfErr(t, err, "on.push 不认识的键")
	_, _, err = MatchEvent(newDict("push", "x"), unitEvent())
	wantWfErr(t, err, "写法不认识")
}

// ─────────────────────────────────────────────────────────────
// on：pull_request / dispatch / schedule
// ─────────────────────────────────────────────────────────────

func TestWorkflowPullRequestTypesAndBranches(t *testing.T) {
	pr := func(action any, base string) *Dict {
		return unitEvent("name", "pull_request", "action", action, "base_ref", base)
	}
	wantMatch(t, "pull_request", pr("opened", "refs/heads/main"), true, "")
	for _, action := range PullRequestDefaultTypes {
		wantMatch(t, "pull_request", pr(action, "refs/heads/main"), true, "")
	}
	wantMatch(t, "pull_request", pr("closed", "refs/heads/main"), false, "types")
	wantMatch(t, "pull_request", pr(nil, "refs/heads/main"), false, "types")

	on := newDict("pull_request", newDict("types", strs("closed"), "branches", strs("main")))
	wantMatch(t, on, pr("closed", "refs/heads/main"), true, "")
	wantNotTriggered(t, on, pr("closed", "refs/heads/dev"))
	wantMatch(t, on, pr("opened", "refs/heads/main"), false, "types")
}

func TestWorkflowDispatchAndScheduleAreAcceptedVerbatim(t *testing.T) {
	wantMatch(t, newDict("workflow_dispatch", newDict("inputs", newDict("x", newDict("type", "string")))),
		unitEvent("name", "workflow_dispatch"), true, "")
	_, _, err := MatchEvent(newDict("workflow_dispatch", newDict("inputs", "x")), unitEvent("name", "workflow_dispatch"))
	wantWfErr(t, err, "inputs")
	wantMatch(t, newDict("schedule", list(newDict("cron", "0 0 * * *"))), unitEvent("name", "schedule"), true, "cron_not_evaluated")
}

// ─────────────────────────────────────────────────────────────
// 调度：needs 聚合、job 级 if、载荷
// ─────────────────────────────────────────────────────────────

func TestWorkflowWorstResultAndNeedsContext(t *testing.T) {
	for _, c := range []struct {
		results []string
		want    string
	}{
		{[]string{"success", "failure"}, "failure"},
		{[]string{"cancelled", "failure"}, "failure"},
		{[]string{"cancelled", "timed_out"}, "cancelled"},
		{[]string{"skipped", "timed_out"}, "timed_out"},
		{[]string{"skipped", "success"}, "success"},
		{[]string{}, "skipped"},
	} {
		if got := WorstResult(c.results); got != c.want {
			t.Errorf("worst_result(%v) = %q，想要 %q", c.results, got, c.want)
		}
	}
	ctx, err := NeedsContext(newDict(
		"a", list(
			newDict("conclusion", "success", "outputs", newDict("x", "1")),
			newDict("conclusion", "failure", "outputs", newDict("y", "2")),
		),
		"b", list(),
	))
	if err != nil {
		t.Fatalf("needs_context：%v", err)
	}
	wantJSON(t, "needs_context", ctx, newDict(
		"a", newDict("result", "failure", "outputs", newDict("x", "1", "y", "2")),
		"b", newDict("result", "skipped", "outputs", NewDict()),
	))
}

func TestWorkflowJobWithoutIfRunsOnlyWhenAllNeedsSucceed(t *testing.T) {
	job := jobWithIf(t, "")
	if !jobRuns(t, job, NewDict()) {
		t.Fatal("没有依赖时应运行")
	}
	if !jobRuns(t, job, newDict("a", newDict("result", "success", "outputs", NewDict()))) {
		t.Fatal("依赖成功时应运行")
	}
	if jobRuns(t, job, failedNeeds()) {
		t.Fatal("依赖失败时不应运行")
	}
	if jobRuns(t, job, newDict("a", newDict("result", "skipped", "outputs", NewDict()))) {
		t.Fatal("依赖被跳过时不应运行")
	}
}

func TestWorkflowJobIfWithStatusFunctions(t *testing.T) {
	failed := failedNeeds()
	if !jobRuns(t, jobWithIf(t, "always()"), failed) {
		t.Fatal("always()：依赖失败也应运行")
	}
	if !jobRuns(t, jobWithIf(t, "failure()"), failed) {
		t.Fatal("failure()：依赖失败应运行")
	}
	if jobRuns(t, jobWithIf(t, "failure()"), NewDict()) {
		t.Fatal("failure()：没有依赖失败不应运行")
	}
	if jobRuns(t, jobWithIf(t, "cancelled()"), failed) {
		t.Fatal("cancelled()：依赖失败（不是取消）不应运行")
	}
	cancelled := newDict("a", newDict("result", "cancelled", "outputs", NewDict()))
	if !jobRuns(t, jobWithIf(t, "cancelled()"), cancelled) {
		t.Fatal("cancelled()：依赖被取消应运行")
	}
	if !jobRuns(t, jobWithIf(t, "${{ always() && github.event_name == 'push' }}"), failed) {
		t.Fatal("always() && github.event_name == 'push'：应为真")
	}
}

func TestWorkflowJobIfWithoutStatusFunctionImpliesSuccess(t *testing.T) {
	failed := failedNeeds()
	if !jobRuns(t, jobWithIf(t, "github.event_name == 'push'"), NewDict()) {
		t.Fatal("没有依赖失败时应运行")
	}
	if jobRuns(t, jobWithIf(t, "github.event_name == 'push'"), failed) {
		t.Fatal("依赖失败时，不含状态函数的条件不应放行")
	}
	if jobRuns(t, jobWithIf(t, "true"), failed) {
		t.Fatal("依赖失败时，true 不应放行")
	}
	ok := newDict("a", newDict("result", "success", "outputs", NewDict()))
	if !jobRuns(t, jobWithIf(t, "needs.a.result == 'success'"), ok) {
		t.Fatal("needs.a.result == 'success'：依赖成功时应为真")
	}
	if !jobRuns(t, jobWithIf(t, "true"), ok) {
		t.Fatal("依赖成功时 true 应放行")
	}
}

func TestWorkflowBuildTaskPayloadShape(t *testing.T) {
	w := compileText(t, helloWorkflow)
	needs := newDict("build", newDict("result", "success", "outputs", newDict("ver", "1")))
	payload, err := BuildTaskPayload(w.Jobs[1], unitGithub(), needs, nil)
	if err != nil {
		t.Fatalf("build_task_payload：%v", err)
	}
	if got := dGet(payload, "type"); got != TaskType || TaskType != "ci.actions" {
		t.Fatalf("type = %v，想要 ci.actions", got)
	}
	job, ok := dGet(payload, "job").(*Dict)
	if !ok {
		t.Fatalf("payload.job 不是对象：%s", canonJSON(dGet(payload, "job")))
	}
	if dGet(job, "id") != "test" || dGet(job, "name") != "test" {
		t.Fatalf("job.id / job.name = %v / %v，想要 test / test", dGet(job, "id"), dGet(job, "name"))
	}
	wantJSON(t, "job.needs", dGet(job, "needs"), strs("build"))
	wantJSON(t, "job.runs_on", dGet(job, "runs_on"), strs("linux", "arm64"))
	if got := asBig(dGet(job, "timeout_sec")); got == nil || got.Int64() != 1200 {
		t.Fatalf("job.timeout_sec = %v，想要 1200", dGet(job, "timeout_sec"))
	}
	wantJSON(t, "job.steps", dGet(job, "steps"), list(newDict("run", "echo test", "shell", "bash", "working-directory", "pkg")))
	wantJSON(t, "job.context.github", dig(job, "context", "github"),
		newDict("event_name", "push", "ref", "refs/heads/main", "job", "test"))
	wantJSON(t, "job.context.needs", dig(job, "context", "needs"), needs)
	// 两条产物硬约束：声明了 Runner 必写的结果文件，且验收必须要求产物
	wantJSON(t, "job.artifact", dGet(job, "artifact"), newDict("path", ResultArtifactPath))
	if got := dig(payload, "acceptance", "artifact", "required"); got != true {
		t.Fatalf("acceptance.artifact.required = %v，想要 true", got)
	}
	assertions, err := pyIter(dig(payload, "acceptance", "assertions"))
	if err != nil {
		t.Fatalf("acceptance.assertions：%v", err)
	}
	found := false
	for _, a := range assertions {
		if d, ok := a.(*Dict); ok && dGet(d, "path") == "conclusion" && dGet(d, "op") == "exists" {
			found = true
		}
	}
	if !found {
		t.Fatalf("验收断言里没有 {path: conclusion, op: exists}：%s", canonJSON(dig(payload, "acceptance", "assertions")))
	}
	// 能进 JSONB：序列化再读回来还是同一个值
	text, err := DumpsJSON(payload)
	if err != nil {
		t.Fatalf("载荷序列化：%v", err)
	}
	v, err := py.DecodeJSONOrdered([]byte(text))
	if err != nil {
		t.Fatalf("载荷读回：%v", err)
	}
	wantJSON(t, "载荷经 JSON 往返", FromJSON(v), payload)
}

func TestWorkflowPayloadContextJobIsTheIdAndStrategyFollowsTheMatrix(t *testing.T) {
	// github.job 是作业 id，不是矩阵展开后的展示名（GitHub：job_id of the current job）
	w := compileText(t, "on: push\njobs:\n"+
		"  build:\n"+
		"    name: build it\n"+
		"    runs-on: linux\n"+
		"    strategy:\n"+
		"      fail-fast: false\n"+
		"      max-parallel: 2\n"+
		"      matrix:\n"+
		"        os: [a, b]\n"+
		"        v: [1, 2]\n"+
		"    steps: [{run: x}]\n")
	wantStrs(t, "作业名", jobNames(w), "build it (a, 1)", "build it (a, 2)", "build it (b, 1)", "build it (b, 2)")
	for index, job := range w.Jobs {
		payload, err := BuildTaskPayload(job, unitGithub(), NewDict(), nil)
		if err != nil {
			t.Fatalf("build_task_payload：%v", err)
		}
		context, ok := dGet(dGet(payload, "job").(*Dict), "context").(*Dict)
		if !ok {
			t.Fatalf("第 %d 个作业的 context 不是对象", index+1)
		}
		wantJSON(t, "context.github", dig(context, "github"), newDict("event_name", "push", "ref", "refs/heads/main", "job", "build"))
		wantJSON(t, "context.strategy", dig(context, "strategy"), newDict(
			"fail-fast", false, "job-index", big.NewInt(int64(index)), "job-total", big.NewInt(4), "max-parallel", big.NewInt(2),
		))
	}
	// 作业规格往返（进库再读出来）不丢 strategy
	for i, job := range w.Jobs {
		clone, err := JobFromDict(job.ToDict())
		if err != nil {
			t.Fatalf("第 %d 个作业规格往返：%v", i+1, err)
		}
		wantJSON(t, "往返后的 strategy", clone.Strategy, job.Strategy)
	}
}

func TestWorkflowStrategyContextDefaults(t *testing.T) {
	w := one(t, "  build:\n    runs-on: linux\n    strategy: {matrix: {os: [a, b]}}\n    steps: [{run: x}]\n")
	// 没写 fail-fast 就是 true；没写 max-parallel 就没有这个键
	wantJSON(t, "第一个作业的 strategy", w.Jobs[0].Strategy, newDict("fail-fast", true, "job-index", big.NewInt(0), "job-total", big.NewInt(2)))
	wantJSON(t, "第二个作业的 strategy", w.Jobs[1].Strategy, newDict("fail-fast", true, "job-index", big.NewInt(1), "job-total", big.NewInt(2)))
	// 没有 strategy 的作业：上下文是 {}（键还在）
	plain := one(t, "  build:\n    runs-on: linux\n    steps: [{run: x}]\n").Jobs[0]
	wantJSON(t, "没有 strategy 的作业", plain.Strategy, NewDict())
	payload, err := BuildTaskPayload(plain, unitGithub(), NewDict(), nil)
	if err != nil {
		t.Fatalf("build_task_payload：%v", err)
	}
	wantJSON(t, "context.strategy", dig(dGet(payload, "job").(*Dict), "context", "strategy"), NewDict())
}

// withoutKey：抄一份规格、去掉一个键。
func withoutKey(d *Dict, key string) *Dict {
	out := NewDict()
	for i, k := range d.keys {
		if k == key {
			continue
		}
		if err := out.Set(k, d.vals[i]); err != nil {
			panic(err)
		}
	}
	return out
}

func TestWorkflowJobSpecStoredBeforeStrategyExistedReadsAsNonMatrix(t *testing.T) {
	spec := withoutKey(compileText(t, helloWorkflow).Jobs[0].ToDict(), "strategy")
	job, err := JobFromDict(spec)
	if err != nil {
		t.Fatalf("Job.from_dict（没有 strategy 键）：%v", err)
	}
	wantJSON(t, "strategy", job.Strategy, NewDict())
}

func TestWorkflowStrategyFailFastAndMaxParallelAreValidated(t *testing.T) {
	_, err := tryOne("  build:\n    runs-on: linux\n    strategy: {fail-fast: 'no', matrix: {os: [a]}}\n" +
		"    steps: [{run: x}]\n")
	wantWfErr(t, err, "jobs.build.strategy.fail-fast 必须是 true / false")
	for _, bad := range []string{"0", "-1", "1.5", "true", "'2'"} {
		_, err := tryOne("  build:\n    runs-on: linux\n    strategy: {max-parallel: " + bad + ", matrix: {os: [a]}}\n" +
			"    steps: [{run: x}]\n")
		if _, _, ok := wfErrorIs(t, err, "jobs.build.strategy.max-parallel 必须是正整数"); !ok {
			t.Errorf("max-parallel: %s：%v", bad, err)
		}
	}
}

// ─────────────────────────────────────────────────────────────
// 与 Runner 的单位 / 路径契约
// ─────────────────────────────────────────────────────────────

const timeoutsWorkflow = `
on: push
jobs:
  build:
    runs-on: ubuntu-latest
    timeout-minutes: 5
    steps:
      - run: make
        timeout-minutes: 2
      - run: make test
        timeout-minutes: 0.5
      - run: make install
`

func TestWorkflowStepTimeoutIsSentInMinutesJobTimeoutInSeconds(t *testing.T) {
	// Runner 按键名理解：步骤 timeout-minutes × 60000、作业 timeout_sec × 1000。
	// 控制面曾把步骤值也换算成秒下发（5 分钟变成 5 小时）——这条钉住两边的单位。
	job := compileText(t, timeoutsWorkflow).Jobs[0]
	if got := asBig(job.TimeoutSec); got == nil || got.Int64() != 300 {
		t.Fatalf("作业级 timeout_sec = %v，想要 300（换算成秒）", job.TimeoutSec)
	}
	// 步骤级：原样下发分钟（小数也生效）；没写就不下发
	wantJSON(t, "步骤的 timeout-minutes", &List{Items: []any{
		dig(job.Steps[0], "timeout-minutes"), dig(job.Steps[1], "timeout-minutes"), dig(job.Steps[2], "timeout-minutes"),
	}}, list(big.NewInt(2), 0.5, nil))
	if pyTypeName(dig(job.Steps[0], "timeout-minutes")) != "int" || pyTypeName(dig(job.Steps[1], "timeout-minutes")) != "float" {
		t.Fatalf("步骤的 timeout-minutes 的类型变了：%s / %s",
			pyTypeName(dig(job.Steps[0], "timeout-minutes")), pyTypeName(dig(job.Steps[1], "timeout-minutes")))
	}
	if _, has := job.Steps[2].Find("timeout-minutes"); has {
		t.Fatal("没写 timeout-minutes 的步骤不该带上这个键")
	}
}

func TestWorkflowWorkingDirectoryMustBeARelativePathInsideTheWorkspace(t *testing.T) {
	// 沙箱里只有任务工作目录可写：越界 / 绝对路径在编译期就报错并写明位置，不等作业跑到第一步才失败。
	for _, c := range []struct{ fragment, reason string }{
		{"        working-directory: /abs\n", "相对路径"},
		{"        working-directory: ../up\n", "相对路径"},
		{"        working-directory: a/../../b\n", "相对路径"},
		{"        working-directory: C:\\out\n", "相对路径"},
		{"        working-directory: ''\n", "非空字符串"},
		{"        working-directory: 3\n", "非空字符串"},
		{"    defaults:\n      run:\n        working-directory: /abs\n", "相对路径"},
		{"    defaults:\n      run:\n        shell: [bash]\n", "非空字符串"},
	} {
		_, err := tryOne("  build:\n    runs-on: ubuntu-latest\n    steps:\n      - run: x\n" + c.fragment)
		if err == nil {
			t.Errorf("%q：想要 WorkflowError（文案含 %q），结果编译通过", c.fragment, c.reason)
			continue
		}
		msg, line, ok := wfErrorIs(t, err, c.reason)
		if !ok {
			t.Errorf("%q：%s", c.fragment, line)
			continue
		}
		if !strings.Contains(msg, "working-directory") && !strings.Contains(msg, "run.shell") {
			t.Errorf("%q：文案没有报到具体的键：%s", c.fragment, msg)
		}
	}
}

func TestWorkflowWorkingDirectoryErrorNamesTheExactKey(t *testing.T) {
	// 报错要报到具体的键：步骤级和 defaults 级各自的位置。
	_, err := tryOne("  build:\n    runs-on: linux\n    steps:\n      - run: x\n      - run: y\n        working-directory: /abs\n")
	wantWfErr(t, err, "jobs.build.steps[2].working-directory 必须是工作目录内的相对路径")
	_, err = tryOne("  build:\n    runs-on: linux\n    defaults:\n      run:\n        working-directory: ../up\n    steps:\n      - run: x\n")
	wantWfErr(t, err, "jobs.build.defaults.run.working-directory 必须是工作目录内的相对路径")
}

func TestWorkflowErrorPositionsCountFromOne(t *testing.T) {
	// 位置里的方括号序号从 1 起：steps[1] 是第一个步骤——与结果文件 steps[].number、Runner 报错里的序号
	// 是同一个数（GitHub 页面上的步骤号也是从 1 数）。
	_, err := tryOne("  build:\n    runs-on: linux\n    steps:\n      - run: x\n        timeout-minutes: 0\n")
	wantWfErr(t, err, "jobs.build.steps[1].timeout-minutes 必须是正数")
	_, err = tryOne("  build:\n    runs-on: linux\n    steps:\n      - run: x\n      - run: y\n        timeout-minutes: -1\n")
	wantWfErr(t, err, "jobs.build.steps[2].timeout-minutes 必须是正数")
	_, err = tryOne("  build:\n    runs-on: linux\n    strategy:\n      matrix:\n        os: [a, [b]]\n    steps: [{run: x}]\n")
	wantWfErr(t, err, "jobs.build.strategy.matrix.os[2] 必须是标量")
}

func TestWorkflowWorkingDirectoryRelativeAndExpressionPassThrough(t *testing.T) {
	w := one(t, "  build:\n    runs-on: ubuntu-latest\n"+
		"    defaults:\n"+
		"      run:\n"+
		"        shell: bash\n"+
		"        working-directory: ./pkg\n"+
		"    steps:\n"+
		"      - run: x\n"+
		"        working-directory: ${{ github.workspace }}/sub\n")
	job := w.Jobs[0]
	wantJSON(t, "defaults.run", dig(job.Defaults, "run"), newDict("shell", "bash", "working-directory", "./pkg"))
	// 表达式原样下发：求值后的值由 Runner 判
	if got := dig(job.Steps[0], "working-directory"); got != "${{ github.workspace }}/sub" {
		t.Fatalf("steps[0].working-directory = %q，想要原样的表达式", got)
	}
}

func TestWorkflowMatrixWholeValueKeepsItsType(t *testing.T) {
	// GitHub 的服务端展开矩阵时保留取值的类型：if / continue-on-error / timeout-minutes 里的
	// ${{ matrix.轴 }} 到 Runner 手里必须还是布尔 / 数字；夹在字符串里的才转成字符串。
	w := compileText(t, "\non: push\njobs:\n"+
		"  build:\n"+
		"    runs-on: ubuntu-latest\n"+
		"    strategy:\n"+
		"      matrix:\n"+
		"        node: [18, 20]\n"+
		"        experimental: [false, true]\n"+
		"    steps:\n"+
		"      - run: echo node-${{ matrix.node }}\n"+
		"        if: ${{ matrix.experimental }}\n"+
		"        continue-on-error: ${{ matrix.experimental }}\n"+
		"      - run: test\n"+
		"        timeout-minutes: ${{ matrix.node }}\n")
	find := func(node int64, experimental bool) *Job {
		t.Helper()
		for _, j := range w.Jobs {
			if asBig(dGet(j.Matrix, "node")).Int64() == node && dGet(j.Matrix, "experimental") == experimental {
				return j
			}
		}
		t.Fatalf("展开的作业里没有 node=%d、experimental=%t 的组合", node, experimental)
		return nil
	}
	wantJSON(t, "node-18 那个组合的第一步", find(18, false).Steps[0], newDict(
		"run", "echo node-18", "if", false, "continue-on-error", false,
	))
	exp := find(20, true).Steps[0]
	if dGet(exp, "if") != true || dGet(exp, "continue-on-error") != true {
		t.Fatalf("node-20 组合第一步的 if / continue-on-error = %v / %v，想要 true / true", dGet(exp, "if"), dGet(exp, "continue-on-error"))
	}
	tm := dGet(find(20, true).Steps[1], "timeout-minutes")
	if pyTypeName(tm) != "int" || asBig(tm).Int64() != 20 {
		t.Fatalf("node-20 组合第二步的 timeout-minutes = %v（%s），想要整数 20", tm, pyTypeName(tm))
	}
}

func TestWorkflowMatrixValuesAreValidatedAfterExpansion(t *testing.T) {
	// 矩阵取值先换进作业模板、再走同一条编译路径：换进来的具体值同样过校验——越界的
	// working-directory 在编译期就报出具体位置，而不是等其中一个作业跑到第一步才失败。
	_, err := tryOne("  build:\n    runs-on: linux\n" +
		"    strategy:\n      matrix:\n        dir: [pkg, /abs]\n" +
		"    steps:\n      - run: x\n        working-directory: ${{ matrix.dir }}\n")
	msg := wantWfErr(t, err, "相对路径")
	if !strings.Contains(msg, "jobs.build.steps[1].working-directory") || !strings.Contains(msg, "'/abs'") {
		t.Fatalf("文案里没有报到具体位置和取值：%s", msg)
	}
}

func TestWorkflowMatrixInJobLevelKeys(t *testing.T) {
	// 作业级的 continue-on-error / timeout-minutes / runs-on / env / outputs 也认矩阵（GitHub 的上下文
	// 可用性表）；作业级 if 是表里唯一不认矩阵的键，照旧按根不合法拦下。
	w := one(t, "  build:\n    runs-on: ${{ matrix.os }}\n"+
		"    continue-on-error: ${{ matrix.experimental }}\n"+
		"    timeout-minutes: ${{ matrix.minutes }}\n"+
		"    env:\n"+
		"      N: ${{ matrix.node }}\n"+
		"      M: node-${{ matrix.node }}\n"+
		"    outputs:\n"+
		"      which: ${{ matrix.os }}\n"+
		"    strategy:\n"+
		"      matrix:\n"+
		"        os: [ubuntu-latest, windows-latest]\n"+
		"        experimental: [false, true]\n"+
		"        minutes: [5, 1.5]\n"+
		"        node: [18]\n"+
		"    steps: [{run: x}]\n")
	ok, risky := w.Jobs[0], w.Jobs[len(w.Jobs)-1]
	wantJSON(t, "第一个组合的 matrix", ok.Matrix, newDict(
		"os", "ubuntu-latest", "experimental", false, "minutes", big.NewInt(5), "node", big.NewInt(18),
	))
	if ok.ContinueOnError || asBig(ok.TimeoutSec).Int64() != 300 {
		t.Fatalf("第一个组合的 continue_on_error / timeout_sec = %t / %v，想要 false / 300", ok.ContinueOnError, ok.TimeoutSec)
	}
	if !risky.ContinueOnError || asBig(risky.TimeoutSec).Int64() != 90 {
		t.Fatalf("最后一个组合的 continue_on_error / timeout_sec = %t / %v，想要 true / 90", risky.ContinueOnError, risky.TimeoutSec)
	}
	wantStrs(t, "第一个组合的 capabilities", ok.Capabilities, "linux")
	wantStrs(t, "最后一个组合的 capabilities", risky.Capabilities, "windows")
	// env 的值永远是字符串（整数取值也照常字符串化）
	wantJSON(t, "第一个组合的 env", ok.Env, newDict("N", "18", "M", "node-18"))
	wantJSON(t, "第一个组合的 outputs", ok.Outputs, newDict("which", "ubuntu-latest"))
	wantJSON(t, "最后一个组合的 outputs", risky.Outputs, newDict("which", "windows-latest"))
	_, err := tryOne("  build:\n    runs-on: linux\n    if: ${{ matrix.flag }}\n" +
		"    strategy:\n      matrix:\n        flag: [true]\n    steps: [{run: x}]\n")
	wantWfErr(t, err, "jobs.build.if")
}

func TestWorkflowStepIfAndContinueOnErrorTakeABooleanOrAnExpression(t *testing.T) {
	for _, value := range []string{"3", "''", "{run: x}"} {
		for _, key := range []string{"if", "continue-on-error"} {
			_, err := tryOne("  build:\n    runs-on: linux\n    steps:\n      - run: x\n        " + key + ": " + value + "\n")
			wantWfErr(t, err, "steps[1]."+key+" 必须是 true / false 或表达式")
		}
	}
}

func TestWorkflowJobLevelTimeoutRejectsExpressionsWithAReason(t *testing.T) {
	_, err := tryOne("  build:\n    runs-on: ubuntu-latest\n    timeout-minutes: ${{ inputs.timeout }}\n    steps:\n      - run: x\n")
	wantWfErr(t, err, "暂不支持表达式")
}
