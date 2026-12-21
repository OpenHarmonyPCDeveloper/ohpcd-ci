package ciapi_test

import (
	"github.com/OpenHarmonyPCDeveloper/ohpcd-kernel/control/apitest"
	"github.com/OpenHarmonyPCDeveloper/ohpcd-kernel/pgtest"
	"github.com/OpenHarmonyPCDeveloper/ohpcd-kernel/py"
	"net/http"
	"net/url"
	"testing"
)

// 从内核的 repo_variables_pgtest_test.go 挪来（归本功能包的测试，经接口层走 HTTP、真库）。

// rvRepo：建 run 的请求体里的仓库（rsConnect 不给名字时接的也是它）。
var rvRepo = py.NewOD("provider", "atomgit", "full_name", "ohpcd/secret-demo")

// rvWithVars：作业写了环境——任务载荷里的 vars 应当是仓库变量 + 环境变量（同名以环境变量为准）+ 补上的空串。
const rvWithVars = `
on: [push, pull_request]
jobs:
  ship:
    runs-on: ubuntu-latest
    environment: prod
    env:
      APP: ${{ vars.APP }}
    steps:
      - run: echo "${{ vars.region }} ${{ vars.Missing }}"
`

// rvGated：并发组名与取消标志读仓库变量；deploy 要仓库打开了开关才运行。
const rvGated = `
on: push
concurrency:
  group: ${{ vars.app }}-ci
  cancel-in-progress: ${{ vars.CANCEL == 'on' }}
jobs:
  build:
    runs-on: ubuntu-latest
    steps: [{run: echo}]
  deploy:
    if: ${{ vars.DEPLOY == 'on' }}
    runs-on: ubuntu-latest
    steps: [{run: echo}]
`

// rvPut：PUT /v1/repo-access/{repo_id}/variables/{name}，请求体 {"value": value}。名字在路径里：与 httpx 一样先做
// 百分号编码（带空格的、非 ASCII 的名字），服务端解回来再核规则。
func rvPut(e *apitest.Env, rid, name string, value any, who string) apitest.Resp {
	return raCall(e, http.MethodPut, rvVariablePath(rid)+"/"+url.PathEscape(name), e.UserHeaders(who), py.NewOD("value", value))
}

// rvEnvironmentVariable：建一个叫 prod 的环境（没有审查者、没有计时器），给它一个变量。
func rvEnvironmentVariable(e *apitest.Env, rid, name, value string) {
	e.T.Helper()
	pid := apitest.Str(depMakeEnv(e, rid, "prod", nil), "env_id")
	raObj(e, raCall(e, http.MethodPut, depBase(rid)+"/"+pid+"/variables/"+name, e.UserHeaders(apitest.Admin), py.NewOD("value", value)))
}

// rvNewRun：以接入层身份给 ohpcd/secret-demo 建一个 run；断言它确实建了、原因与期望相同；返回 run。
func rvNewRun(e *apitest.Env, delivery string, content string, reason any, over *py.OD) *py.OD {
	e.T.Helper()
	data := runData(e, runCreate(e, rvEvent(delivery, over), content, svcHeaders(e), py.NewOD("repo", rvRepo)))
	if apitest.Val(data, "created") != true || !apitest.Eq(apitest.Val(data, "reason"), reason) {
		e.T.Fatalf("run 没有按期望建出来：应为 created=true、reason=%s，得到 %s", py.Repr(reason), py.Repr(data))
	}
	return apitest.OD(e.T, apitest.Val(data, "run"), "run")
}

// rvTaskVars：任务载荷里作业拿到的 vars（库里是 jsonb，取成文本再解）。
func rvTaskVars(e *apitest.Env, taskID string) *py.OD {
	e.T.Helper()
	payload, err := py.DecodeJSONTextOrdered(accText(e.T,
		e.Scalar("SELECT payload::text FROM tasks WHERE task_id = CAST($1 AS uuid)", taskID), "任务载荷"))
	if err != nil {
		e.T.Fatalf("任务载荷不是 JSON：%v", err)
	}
	return runDig(e.T, apitest.OD(e.T, payload, "任务载荷"), "job", "context", "vars")
}

// test_rv7_job_payload_carries_the_repository_variables
func TestRV7_JobPayloadCarriesTheRepositoryVariables(t *testing.T) {
	e := newRAEnv(t)
	rid := rsConnect(e, apitest.Plain, apitest.Str(rvRepo, "full_name")) // 与 rvNewRun 用的是同一个仓库
	raObj(e, rvPut(e, rid, "app", "shop", apitest.Plain))
	raObj(e, rvPut(e, rid, "region", "cn-north", apitest.Admin))
	rvEnvironmentVariable(e, rid, "region", "cn-north-1")

	run := rvNewRun(e, "d-rv7", rvWithVars, nil, nil)
	if apitest.Str(run, "repo_id") != rid || apitest.Str(run, "status") != "queued" {
		t.Fatalf("run 不对：%s", py.Repr(runPick(run, "repo_id", "status")))
	}
	job := runByID(t, run)["ship"]
	if apitest.Str(job, "status") != "queued" || apitest.Str(job, "task_id") == "" {
		t.Fatalf("作业应排队、有任务：%s", py.Repr(job))
	}
	first := apitest.Str(job, "task_id")
	// 全部仓库变量都带上（键一律大写）；同名的以环境变量为准；引用到、没设置的补成空串
	apitest.Want(t, "任务载荷里的 vars", rvTaskVars(e, first),
		py.NewOD("APP", "shop", "REGION", "cn-north-1", "MISSING", ""))

	// 改了变量：之后调度的作业用新值；已经派出去的任务用的是派它那一刻的值
	raObj(e, rvPut(e, rid, "APP", "mall", apitest.Admin))
	later := rvNewRun(e, "d-rv7b", rvWithVars, nil, nil)
	apitest.Want(t, "改了变量之后派出的任务里的 vars",
		rvTaskVars(e, apitest.Str(runByID(t, later)["ship"], "task_id")),
		py.NewOD("APP", "mall", "REGION", "cn-north-1", "MISSING", ""))
	if got := apitest.Str(rvTaskVars(e, first), "APP"); got != "shop" {
		t.Errorf("已经派出去的任务里的 APP 是 %q，应为派它那一刻的值 shop", got)
	}
}

// test_rv8_fork_pull_request_gets_repository_variables_but_not_environment_ones
func TestRV8_ForkPullRequestGetsRepositoryVariablesButNotEnvironmentOnes(t *testing.T) {
	e := newRAEnv(t)
	rid := rsConnect(e, apitest.Plain, apitest.Str(rvRepo, "full_name"))
	raObj(e, rvPut(e, rid, "app", "shop", apitest.Admin))
	raObj(e, rvPut(e, rid, "region", "cn-north", apitest.Admin))
	rvEnvironmentVariable(e, rid, "region", "cn-north-1")
	fork := rvNewRun(e, "d-rv8", rvWithVars, "fork_pull_request", py.NewOD("name", "pull_request", "action", "opened",
		"head_ref", "feat/x", "base_ref", "main", "pull_number", apitest.Num(7), "actor", "newbie", "fork", true))
	if apitest.Str(fork, "status") != "action_required" || apitest.Val(runJobs(t, fork)[0], "task_id") != nil {
		t.Fatalf("fork 的合并请求应建出等放行的 run、还没有任务：%s", py.Repr(runPick(fork, "status", "jobs")))
	}

	approved := raObj(e, raCall(e, http.MethodPost, "/v1/runs/"+apitest.Str(fork, "run_id")+"/approve", e.UserHeaders(apitest.Admin), nil))
	job := runJobs(t, approved)[0]
	if apitest.Str(job, "status") != "queued" || apitest.Str(job, "task_id") == "" {
		t.Fatalf("放行后作业应排队、有任务：%s", py.Repr(job))
	}
	// 仓库变量是配置、不保密：需要人工放行的运行也拿得到（GitHub 只对密钥限制 fork 上的构建）
	apitest.Want(t, "放行后任务载荷里的 vars", rvTaskVars(e, apitest.Str(job, "task_id")),
		py.NewOD("APP", "shop", "REGION", "cn-north", "MISSING", ""))
}

// test_rv9_control_plane_evaluations_read_repository_variables
func TestRV9_ControlPlaneEvaluationsReadRepositoryVariables(t *testing.T) {
	e := newRAEnv(t)
	rid := rsConnect(e, apitest.Plain, apitest.Str(rvRepo, "full_name"))

	// concurrencyOf：某个 run 的 (并发组名, 取消标志)
	concurrencyOf := func(runID string) *py.OD {
		rows := e.Values("SELECT concurrency_group, concurrency_cancel_in_progress FROM runs WHERE run_id = CAST($1 AS uuid)",
			pgtest.MustUUID(e.T, runID))
		if len(rows) != 1 {
			t.Fatalf("runs 表里应恰有 run %s 这一行，得到 %d 行", runID, len(rows))
		}
		return py.NewOD("group", rows[0][0], "cancel", rows[0][1])
	}
	wantConcurrency := func(group string, cancel bool) *py.OD {
		return py.NewOD("group", group, "cancel", cancel)
	}

	// 没设置的变量取到空串：组名只剩后面的字面量；deploy 的 if 不放行
	run := rvNewRun(e, "d-rv9a", rvGated, nil, nil)
	apitest.Want(t, "没有仓库变量时的并发组", concurrencyOf(apitest.Str(run, "run_id")), wantConcurrency("-ci", false))
	jobs := runByID(t, runDetail(e, apitest.Str(run, "run_id"), apitest.Admin))
	if got := apitest.Str(jobs["build"], "status"); got != "queued" {
		t.Errorf("build 的状态是 %q，应为 queued", got)
	}
	apitest.Want(t, "开关没打开时的 deploy", runPick(jobs["deploy"], "status", "conclusion", "task_id"),
		py.NewOD("status", "completed", "conclusion", "skipped", "task_id", nil))

	// 引用不分大小写：app 与 APP 是同一个变量
	raObj(e, rvPut(e, rid, "app", "alpha", apitest.Admin))
	raObj(e, rvPut(e, rid, "cancel", "on", apitest.Admin))
	run = rvNewRun(e, "d-rv9b", rvGated, nil, nil)
	apitest.Want(t, "设了 app 与 cancel 之后的并发组", concurrencyOf(apitest.Str(run, "run_id")), wantConcurrency("alpha-ci", true))
	if got := apitest.Str(runByID(t, runDetail(e, apitest.Str(run, "run_id"), apitest.Admin))["deploy"], "conclusion"); got != "skipped" {
		t.Errorf("deploy 的结论是 %q，应为 skipped", got)
	}

	raObj(e, rvPut(e, rid, "APP", "beta", apitest.Admin))
	raObj(e, rvPut(e, rid, "cancel", "off", apitest.Admin))
	raObj(e, rvPut(e, rid, "deploy", "on", apitest.Admin))
	run = rvNewRun(e, "d-rv9c", rvGated, nil, nil)
	apitest.Want(t, "换成大写名字再写之后的并发组", concurrencyOf(apitest.Str(run, "run_id")), wantConcurrency("beta-ci", false))
	deploy := runByID(t, runDetail(e, apitest.Str(run, "run_id"), apitest.Admin))["deploy"]
	if apitest.Str(deploy, "status") != "queued" || apitest.Str(deploy, "task_id") == "" {
		t.Errorf("开关打开之后 deploy 应排队、有任务：%s", py.Repr(deploy))
	}
}
