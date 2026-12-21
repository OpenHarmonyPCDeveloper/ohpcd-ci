package runs

// 真 PG 的 run 编排测试——作业级 uses（调用另一个工作流）端到端（6 条用例）：被调用的工作流在编译时取回并展开成
// 普通作业，`with` 在调度时求值成为作业的 inputs 上下文，`secrets` 的改名映射成为密钥别名，下游的
// `needs.<调用方>` 由展开出来的作业合成；假工位把 ci.actions 任务跑完。设施见 service_pgtest_test.go。
//
// 这里照本包其余连库测试的做法直接调 runs 服务；本包不能反过来 import dispatch（它 import 本包），所以接入层换成
// 本包取被调用的工作流文件的那一步（Service.FetchWorkflows）上的替身，记下每次取的仓库与提交。请求行、查询串与
// 服务令牌是接入层客户端的事，由 dispatch 包的 TestFetchWorkflowsRequestLineParamsAndHeaders 把关；装配层把列表
// 转交给 run 编排的那一段见 app 包的 TestRuns_UsesFetchesTheCalledWorkflowThroughTheIngress。

import (
	"context"
	"maps"
	"slices"
	"strings"
	"testing"

	"github.com/OpenHarmonyPCDeveloper/ohpcd-kernel/control/domain"
	"github.com/OpenHarmonyPCDeveloper/ohpcd-kernel/control/lease"
	"github.com/OpenHarmonyPCDeveloper/ohpcd-kernel/py"
)

// 被调用的工作流：两个输入（一个必填、一个有缺省值）、一个必填的密钥、按作业输出声明的 outputs；build 之后的 test
const usesPGCalled = `
on:
  workflow_call:
    inputs:
      target:
        type: string
        required: true
      retries:
        type: number
        default: 2
    secrets:
      token:
        required: true
    outputs:
      version:
        value: ${{ jobs.build.outputs.v }}
jobs:
  build:
    runs-on: ubuntu-latest
    outputs:
      v: ${{ steps.out.outputs.v }}
    steps:
      - run: echo ${{ inputs.target }} ${{ secrets.token }}
      - id: out
        run: echo v=1 >> "$GITHUB_OUTPUT"
  test:
    needs: build
    runs-on: ubuntu-latest
    steps:
      - run: echo ${{ inputs.retries }}
`

// 调用方：deploy 调用同仓库的 called.yml，`with` 在调用方的上下文里求值，`secrets` 是改名映射
const usesPGTop = `
on: push
jobs:
  setup:
    runs-on: ubuntu-latest
    steps: [{run: x}]
  deploy:
    needs: setup
    uses: ./.github/workflows/called.yml
    with:
      target: ${{ github.ref_name }}
    secrets:
      token: ${{ secrets.DEPLOY_TOKEN }}
  notify:
    needs: [setup, deploy]
    runs-on: ubuntu-latest
    steps:
      - run: echo ${{ needs.deploy.outputs.version }} ${{ needs.deploy.result }}
`

// 矩阵调用方：每个组合调用一次；被调用的工作流只有一个作业
const usesPGSingle = `
on:
  workflow_call:
    inputs:
      target:
        type: string
jobs:
  build:
    runs-on: ubuntu-latest
    steps: [{run: x}]
`

const usesPGMatrixTop = `
on: push
jobs:
  deploy:
    uses: ./.github/workflows/called.yml
    strategy:
      matrix:
        os: [linux, macos]
      max-parallel: 1
    with:
      target: ${{ matrix.os }}
  notify:
    needs: deploy
    runs-on: ubuntu-latest
    steps: [{run: x}]
`

// ─────────────────────────────────────────────────────────────
// 设施
// ─────────────────────────────────────────────────────────────

// usesPGIngress：接入层在 FetchWorkflows 这一步上的替身。calls 记下每次取的仓库、提交与平台。status 不是 200 时
// 照那个状态报——仓库或分支在托管平台上不存在（接入层回 404）。
type usesPGIngress struct {
	calls   [][3]string
	content string
	status  int
}

func (f *usesPGIngress) fetch(_ context.Context, repo string, ref *string, provider string) ([]CalledWorkflow, error) {
	sha := ""
	if ref != nil {
		sha = *ref
	}
	f.calls = append(f.calls, [3]string{repo, sha, provider})
	if f.status != 200 {
		return nil, domain.NotFound("仓库或分支在托管平台上不存在")
	}
	return []CalledWorkflow{{Path: ".github/workflows/called.yml", Content: f.content}}, nil
}

// newUsesPGDB：每个测试一张白纸；接入层配好了，取被调用的工作流交给替身（缺省给出 CALLED）。
func newUsesPGDB(t *testing.T) (*runDB, *usesPGIngress) {
	t.Helper()
	d := newRunDB(t)
	f := &usesPGIngress{content: usesPGCalled, status: 200}
	d.svc.IngressConfigured = func() bool { return true }
	d.svc.FetchWorkflows = f.fetch
	return d, f
}

// usesPGJobOf：认领到的任务的载荷里的作业。
func usesPGJobOf(t *testing.T, c *lease.ClaimedTask) *py.OD {
	t.Helper()
	job, ok := jsonDig(t, c.Payload, "job").(*py.OD)
	if !ok {
		t.Fatalf("任务载荷里的 job 不是对象（%T）", jsonDig(t, c.Payload, "job"))
	}
	return job
}

// usesPGClaim：认领一条任务并断言它是 job 这个作业的；队列空或不是它 → 测试失败。
func usesPGClaim(d *runDB, worker, job string) *lease.ClaimedTask {
	d.t.Helper()
	c := d.claim(worker)
	if c == nil {
		d.t.Fatalf("队列里应有 %s 的任务，领不到", job)
	}
	if got := py.Str(jsonDig(d.t, usesPGJobOf(d.t, c), "id")); got != job {
		d.t.Fatalf("应先领到 %s，领到 %s", job, got)
	}
	return c
}

// usesPGQueueEmpty：断言这个工位已经认领不到任务。
func usesPGQueueEmpty(d *runDB, worker string) {
	d.t.Helper()
	if c := d.claim(worker); c != nil {
		d.t.Fatalf("队列应当空了，领到了 %s", py.Str(jsonDig(d.t, usesPGJobOf(d.t, c), "id")))
	}
}

type usesPGKeyStatus struct{ key, status string }

// usesPGOrder：run 里的作业按顺序列成 (作业 id, 状态)。
func usesPGOrder(t *testing.T, run *py.OD) []usesPGKeyStatus {
	t.Helper()
	out := []usesPGKeyStatus{}
	for _, j := range jobsOf(t, run) {
		out = append(out, usesPGKeyStatus{py.Str(jsonDig(t, j, "key")), py.Str(jsonDig(t, j, "status"))})
	}
	return out
}

// usesPGStatuses：{作业 id: 状态}。
func usesPGStatuses(t *testing.T, run *py.OD) map[string]string {
	t.Helper()
	out := map[string]string{}
	for _, j := range jobsOf(t, run) {
		out[py.Str(jsonDig(t, j, "key"))] = py.Str(jsonDig(t, j, "status"))
	}
	return out
}

// usesPGText：对象里某个文本键的值（run["error"] 这种）。
func usesPGText(t *testing.T, od *py.OD, key string) string {
	t.Helper()
	value, exists := od.Get(key)
	if !exists {
		t.Fatalf("对象里没有键 %q", key)
	}
	return py.Str(value)
}

// ─────────────────────────────────────────────────────────────
// 用例
// ─────────────────────────────────────────────────────────────

func TestUsesPGJobsAreInlinedFetchedThroughTheIngressAndRunInOrder(t *testing.T) {
	d, ingress := newUsesPGDB(t)
	worker := d.seedDefaultWorker()
	run := d.newRun(pushEvent("d-uses-1"), usesPGTop, nil, createOpts{})
	rid := runIDOf(t, run)
	// 展开出来的作业挂在调用方名下；被调用的工作流的根作业等调用方等的作业
	want := []usesPGKeyStatus{
		{"setup", "queued"}, {"deploy/build", "waiting"}, {"deploy/test", "waiting"}, {"notify", "waiting"},
	}
	if got := usesPGOrder(t, run); !slices.Equal(got, want) {
		t.Fatalf("作业是 %v，应为 %v", got, want)
	}
	names := map[string]string{}
	for _, j := range jobsOf(t, run) {
		names[py.Str(jsonDig(t, j, "key"))] = py.Str(jsonDig(t, j, "name"))
	}
	if names["deploy/build"] != "deploy / build" || names["deploy/test"] != "deploy / test" {
		t.Errorf("展开出来的作业名是 %q / %q", names["deploy/build"], names["deploy/test"])
	}
	// 取被调用的工作流：同仓库、触发这次构建的那个提交、仓库登记的那个托管平台；经接入层的服务令牌
	if want := [][3]string{{"ohpcd/demo", pySHA, "atomgit"}}; !slices.Equal(ingress.calls, want) {
		t.Fatalf("取被调用的工作流的请求是 %v，应为 %v", ingress.calls, want)
	}

	c := usesPGClaim(d, worker, "setup")
	d.finish(worker, c, "success")

	c = usesPGClaim(d, worker, "deploy/build")
	job := usesPGJobOf(t, c)
	// with 在调用方的上下文里求值；没传的用被调用的工作流声明的默认值
	wantEq(t, "deploy/build 的 inputs", jsonDig(t, job, "context", "inputs"), `{"target": "main", "retries": 2}`)
	// github.job 是它在被调用的工作流里的作业 id（由 called_job_id 带给 Runner）；needs 只含被调用的工作流内部的依赖
	wantEq(t, "called_job_id", jsonDig(t, job, "called_job_id"), `"build"`)
	wantEq(t, "deploy/build 的 needs", jsonDig(t, job, "needs"), `[]`)
	// 密钥改名映射 → 别名：被调用的工作流里的 token 取仓库密钥 DEPLOY_TOKEN
	wantEq(t, "密钥别名", jsonDig(t, job, "secret_aliases"), `{"token": {"secret": "DEPLOY_TOKEN"}}`)
	scope, ok := d.task(c.TaskID).CredentialsScope.([]any)
	if !ok || len(scope) != 1 {
		t.Fatalf("任务的 credentials_scope 应有 1 项：%s", canon(t, d.task(c.TaskID).CredentialsScope))
	}
	if label, isText := scope[0].(string); !isText || !strings.HasSuffix(label, ":DEPLOY_TOKEN") {
		t.Errorf("授权范围是 %s，应是仓库密钥 DEPLOY_TOKEN 的标签", canon(t, scope))
	}
	d.finish(worker, c, "success", "outputs", py.NewOD("v", "1.2.3"))

	c = usesPGClaim(d, worker, "deploy/test")
	job = usesPGJobOf(t, c)
	wantEq(t, "deploy/test 的 needs 上下文", jsonDig(t, job, "context", "needs"),
		`{"build": {"result": "success", "outputs": {"v": "1.2.3"}}}`)
	wantEq(t, "deploy/test 的 needs", jsonDig(t, job, "needs"), `["deploy/build"]`)
	d.finish(worker, c, "success")

	c = usesPGClaim(d, worker, "notify")
	job = usesPGJobOf(t, c)
	// 下游的 needs.<调用方>：结果取展开出来的作业里最差的，输出按被调用的工作流声明的 outputs
	wantEq(t, "notify 的 needs 上下文", jsonDig(t, job, "context", "needs"), `{
		"setup": {"result": "success", "outputs": {}},
		"deploy": {"result": "success", "outputs": {"version": "1.2.3"}}
	}`)
	d.finish(worker, c, "success")

	run = d.detail(rid)
	wantFields(t, "跑完的 run", run, `{"status": "completed", "conclusion": "success"}`)
	for key, conclusion := range conclusions(t, run) {
		if conclusion != "success" {
			t.Errorf("%s 的结论是 %v，应为 success", key, conclusion)
		}
	}
	usesPGQueueEmpty(d, worker)
}

func TestUsesPGWithoutTheIngressIsAStartupFailure(t *testing.T) {
	d, _ := newUsesPGDB(t)
	d.svc.IngressConfigured = func() bool { return false }
	run := d.newRun(pushEvent("d-uses-2"), usesPGTop, "startup_failure", createOpts{})
	wantFields(t, "没配接入层的 run", run, `{"status": "completed", "conclusion": "startup_failure"}`)
	errText := usesPGText(t, run, "error")
	if !strings.Contains(errText, "jobs.deploy.uses") || !strings.Contains(errText, "需要接入层") {
		t.Errorf("错误里应写明是 jobs.deploy.uses 需要接入层：%s", errText)
	}
	wantEq(t, "没建作业", jsonDig(t, run, "jobs"), `[]`)
}

func TestUsesPGThatCannotBeFetchedIsAStartupFailure(t *testing.T) {
	d, ingress := newUsesPGDB(t)
	ingress.status = 404
	run := d.newRun(pushEvent("d-uses-3"), usesPGTop, "startup_failure", createOpts{})
	wantFields(t, "取不到被调用的工作流的 run", run, `{"conclusion": "startup_failure"}`)
	errText := usesPGText(t, run, "error")
	if !strings.Contains(errText, "jobs.deploy.uses 取不到被调用的工作流") {
		t.Errorf("错误里应写明取不到被调用的工作流：%s", errText)
	}
	if !strings.Contains(errText, "ohpcd/demo@"+pySHA) {
		t.Errorf("错误里应写明是哪个仓库的哪个提交：%s", errText)
	}
	// 同一个被调用的工作流只取一次：这个 run 只发了一个请求
	if len(ingress.calls) != 1 {
		t.Errorf("取了 %d 次，应为 1 次", len(ingress.calls))
	}
}

func TestUsesPGMatrixCallerRunsOneCombinationAtATime(t *testing.T) {
	d, ingress := newUsesPGDB(t)
	ingress.content = usesPGSingle
	worker := d.seedDefaultWorker()
	run := d.newRun(pushEvent("d-uses-4"), usesPGMatrixTop, nil, createOpts{})
	rid := runIDOf(t, run)
	// max-parallel: 1 → 第二个组合先不放行
	want := []usesPGKeyStatus{
		{"deploy[0]/build", "queued"}, {"deploy[1]/build", "waiting"}, {"notify", "waiting"},
	}
	if got := usesPGOrder(t, run); !slices.Equal(got, want) {
		t.Fatalf("作业是 %v，应为 %v", got, want)
	}
	c := usesPGClaim(d, worker, "deploy[0]/build")
	job := usesPGJobOf(t, c)
	// 矩阵取值在调用方求出来，成为这一个组合里作业的 inputs
	wantEq(t, "deploy (linux) / build 的 inputs", jsonDig(t, job, "context", "inputs"), `{"target": "linux"}`)
	wantEq(t, "deploy (linux) / build 的作业名", jsonDig(t, job, "name"), `"deploy (linux) / build"`)
	d.finish(worker, c, "success")
	run = d.detail(rid)
	wantStatuses := map[string]string{
		"deploy[0]/build": "completed", "deploy[1]/build": "queued", "notify": "waiting",
	}
	if got := usesPGStatuses(t, run); !maps.Equal(got, wantStatuses) {
		t.Errorf("作业状态是 %v，应为 %v", got, wantStatuses)
	}
	c = usesPGClaim(d, worker, "deploy[1]/build")
	wantEq(t, "deploy (macos) / build 的 inputs", jsonDig(t, usesPGJobOf(t, c), "context", "inputs"), `{"target": "macos"}`)
	d.finish(worker, c, "success")
	c = usesPGClaim(d, worker, "notify")
	wantEq(t, "notify 的 needs.deploy", jsonDig(t, usesPGJobOf(t, c), "context", "needs", "deploy"),
		`{"result": "success", "outputs": {}}`)
	d.finish(worker, c, "success")
	wantFields(t, "跑完的 run", d.detail(rid), `{"conclusion": "success"}`)
}

func TestUsesPGMatrixCallerFailFastCancelsTheOtherCombinations(t *testing.T) {
	d, ingress := newUsesPGDB(t)
	ingress.content = usesPGSingle
	worker := d.seedDefaultWorker()
	run := d.newRun(pushEvent("d-uses-5"), usesPGMatrixTop, nil, createOpts{})
	rid := runIDOf(t, run)
	c := usesPGClaim(d, worker, "deploy[0]/build")
	d.finish(worker, c, "failure")
	run = d.detail(rid)
	// 缺省 fail-fast：另一个组合记 cancelled（原因是 matrix_fail_fast）；下游按 needs 的结果跳过
	wantFields(t, "run", run, `{"status": "completed", "conclusion": "failure"}`)
	by := byKey(t, run)
	wantFields(t, "deploy[1]/build", by["deploy[1]/build"], `{"conclusion": "cancelled", "error": "matrix_fail_fast"}`)
	wantEq(t, "notify 的结论", jsonDig(t, by["notify"], "conclusion"), `"skipped"`)
	usesPGQueueEmpty(d, worker)
}

func TestUsesPGMatrixCallerFailFastCanBeTurnedOff(t *testing.T) {
	d, ingress := newUsesPGDB(t)
	ingress.content = usesPGSingle
	worker := d.seedDefaultWorker()
	top := strings.Replace(usesPGMatrixTop, "      max-parallel: 1\n", "      max-parallel: 1\n      fail-fast: false\n", 1)
	run := d.newRun(pushEvent("d-uses-6"), top, nil, createOpts{})
	rid := runIDOf(t, run)
	c := d.claim(worker)
	if c == nil {
		t.Fatal("队列里应有 deploy[0]/build 的任务")
	}
	d.finish(worker, c, "failure")
	run = d.detail(rid)
	// 关掉 fail-fast：另一个组合照常补位
	if got := usesPGStatuses(t, run)["deploy[1]/build"]; got != "queued" {
		t.Fatalf("deploy[1]/build 是 %q，应为 queued", got)
	}
	// notify 等的调用方作业整体上失败了，照旧跳过（关掉 fail-fast 不改变这一点）
	c = usesPGClaim(d, worker, "deploy[1]/build")
	d.finish(worker, c, "success")
	usesPGQueueEmpty(d, worker)
	run = d.detail(rid)
	wantFields(t, "跑完的 run", run, `{"conclusion": "failure"}`)
	got := conclusions(t, run)
	if got["deploy[1]/build"] != "success" || got["notify"] != "skipped" {
		t.Errorf("结论是 deploy[1]/build=%v、notify=%v，应为 success、skipped", got["deploy[1]/build"], got["notify"])
	}
}
