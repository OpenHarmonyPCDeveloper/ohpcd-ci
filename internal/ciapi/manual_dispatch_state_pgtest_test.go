package ciapi_test

// 工作流的停用 / 启用（Actions 的 Disable workflow）的端到端连库测试。夹具见 manual_dispatch_fixture_pgtest_test.go。
//
//	仓库申请人本人、管理员、服务令牌能改，别人 404；幂等；表里只留停用的记录；审计记 workflow.disabled / workflow.enabled
//	被停用的工作流：事件不再为它建 run，不能手动触发、重新触发、重新运行（409 workflow_disabled）；
//	     已经建出来的 run 不受影响；同仓库别的 workflow 照常；启用后恢复。判定的先后是仓库在工作流之前

import (
	"fmt"
	"github.com/OpenHarmonyPCDeveloper/ohpcd-kernel/control/apitest"
	"github.com/OpenHarmonyPCDeveloper/ohpcd-kernel/control/audit"
	"github.com/OpenHarmonyPCDeveloper/ohpcd-kernel/pgtest"
	"github.com/OpenHarmonyPCDeveloper/ohpcd-kernel/py"
	pgx "github.com/jackc/pgx/v5"
	"net/http"
	"testing"
)

const (
	mdNightly = ".github/workflows/nightly.yml"
	mdOff     = "disabled_manually"
	mdOn      = "active"
)

// mdSetState：who 停用 / 启用一个工作流。who 为空串是服务令牌。
func mdSetState(e *apitest.Env, repoID, path, state, who string) apitest.Resp {
	return e.Call(http.MethodPut, mdBase(repoID)+"/workflows/state", mdHeaders(e, who),
		py.NewOD("workflow_path", path, "state", state))
}

// mdSetStateOK：停用 / 启用、断言成功，返回应答的 data。
func mdSetStateOK(e *apitest.Env, repoID, path, state, who string) *py.OD {
	e.T.Helper()
	return apitest.OD(e.T, e.OK(mdSetState(e, repoID, path, state, who), 200), "停用 / 启用的应答")
}

// mdAttempt：who 对这条 run 发起重新运行（同一次运行多出一次尝试）。who 为空串是服务令牌。
func mdAttempt(e *apitest.Env, runID, who string) apitest.Resp {
	return e.Send(http.MethodPost, "/v1/runs/"+runID+"/attempts", mdHeaders(e, who), nil, "")
}

// mdAttemptOK：发起重新运行、断言成功，返回应答的 data（{run}，形状同详情）。
func mdAttemptOK(e *apitest.Env, runID, who string) *py.OD {
	e.T.Helper()
	return apitest.OD(e.T, e.OK(mdAttempt(e, runID, who), 200), "重新运行的应答")
}

// mdPick：从 od 里挑出几个键，按给出的顺序组成新对象。
// 少了哪个键即测试失败。
func mdPick(t *testing.T, od *py.OD, keys ...string) *py.OD {
	t.Helper()
	out := py.NewOD()
	for _, key := range keys {
		value, ok := od.Get(key)
		if !ok {
			t.Fatalf("应答里没有 %q：%s", key, py.Repr(od))
		}
		out.Set(key, value)
	}
	return out
}

// mdPushRun：接入层建 run 的做法：一条 push 事件，跑 CI 这个工作流（只有 push 才触发的那个）。
// 返回应答的 data（{created, reason, run}）。
func mdPushRun(e *apitest.Env, repoID, deliveryID string) *py.OD {
	e.T.Helper()
	body := py.NewOD(
		"repo_id", repoID,
		"event", py.NewOD("delivery_id", deliveryID, "name", "push", "ref", "refs/heads/main",
			"head_sha", mdSHA, "actor", "octocat", "write_access", true),
		"workflow", py.NewOD("path", mdCI, "content", mdPushOnly),
	)
	return apitest.OD(e.T, e.OK(e.Call(http.MethodPost, "/v1/runs", mdSvcHeaders(), body), 200), "接入层建 run 的应答")
}

// mdStoredStates：workflow_states 表里的记录（按工作流路径排）。
func mdStoredStates(e *apitest.Env) [][]any {
	e.T.Helper()
	return e.Values("SELECT repo_id::text AS repo_id, workflow_path, state, updated_by FROM workflow_states" +
		" ORDER BY workflow_path")
}

func TestMD12_WhoMayDisableAWorkflowAndWhatIsRecorded(t *testing.T) {
	e, _ := newMDEnv(t)
	aliceRepo := mdConnected(e, apitest.Plain, "ohpcd/alice")
	mdConnected(e, mdBob, "ohpcd/bob")
	ghost := pgtest.NewID(t)

	// 别人的仓库、不存在的仓库：404（不透露它存不存在）；不带令牌：401
	for _, c := range []struct{ who, repo string }{{mdBob, aliceRepo}, {apitest.Plain, ghost}, {mdBob, ghost}} {
		e.Fail(mdSetState(e, c.repo, mdRelease, mdOff, c.who), 404, "not_found")
	}
	e.Fail(e.Call(http.MethodPut, mdBase(aliceRepo)+"/workflows/state", nil,
		py.NewOD("workflow_path", mdRelease, "state", mdOff)), 401, "auth_required")
	// 写法不对：422。以上都没有落库
	for _, c := range []struct{ path, state string }{{"ci.yml", mdOff}, {mdRelease, "disabled"}, {mdRelease, "ACTIVE"}} {
		e.Fail(mdSetState(e, aliceRepo, c.path, c.state, apitest.Plain), 422, "validation_error")
	}
	if rows := mdStoredStates(e); len(rows) != 0 {
		t.Errorf("以上都不该落库，workflow_states 里有 %d 行", len(rows))
	}

	// 本人停用：回显的就是库里的那一条
	off := mdSetStateOK(e, aliceRepo, mdRelease, mdOff, apitest.Plain)
	apitest.Want(t, "本人停用的应答", off, py.NewOD("repo_id", aliceRepo, "workflow_path", mdRelease, "state", mdOff,
		"updated_by", apitest.Plain, "updated_at", apitest.Val(off, "updated_at")))
	apitest.Want(t, "表里的记录", mdStoredStates(e), [][]any{{aliceRepo, mdRelease, mdOff, apitest.Plain}})
	// 幂等：已经是停用，再停一次什么都没变（还是当初那个人、那个时间）
	apitest.Want(t, "再停一次的应答", mdSetStateOK(e, aliceRepo, mdRelease, mdOff, apitest.Plain), off)

	// 管理员启用：表里不再留记录；服务令牌停用：记的是 service:<名>
	on := mdSetStateOK(e, aliceRepo, mdRelease, mdOn, apitest.Admin)
	apitest.Want(t, "管理员启用的应答", on, py.NewOD("repo_id", aliceRepo, "workflow_path", mdRelease, "state", mdOn,
		"updated_by", nil, "updated_at", nil))
	if rows := mdStoredStates(e); len(rows) != 0 {
		t.Errorf("启用之后表里不该再有记录，实际 %d 行", len(rows))
	}
	apitest.Want(t, "再启用一次的应答", mdSetStateOK(e, aliceRepo, mdRelease, mdOn, apitest.Admin), on)
	byService := mdSetStateOK(e, aliceRepo, mdRelease, mdOff, "")
	apitest.Want(t, "服务令牌停用时记下的更新人", apitest.Val(byService, "updated_by"), "service:ingress")
	apitest.Want(t, "本人再启用", apitest.Val(mdSetStateOK(e, aliceRepo, mdRelease, mdOn, apitest.Plain), "state"), mdOn)

	// 审计（系统链）：只记真正改动了的那几次，带改之前的状态
	events := e.Values("SELECT event_type, actor, payload::text FROM audit_events" +
		" WHERE event_type LIKE 'workflow.%' ORDER BY seq")
	want := [][2]string{
		{"workflow.disabled", apitest.Plain}, {"workflow.enabled", apitest.Admin},
		{"workflow.disabled", "service:ingress"}, {"workflow.enabled", apitest.Plain},
	}
	if len(events) != len(want) {
		t.Fatalf("审计里应有 %d 条 workflow.* 事件，实际 %d 条", len(want), len(events))
	}
	previous := make([]any, 0, len(events))
	for i, row := range events {
		apitest.Want(t, fmt.Sprintf("第 %d 条审计的事件类型", i+1), row[0], want[i][0])
		apitest.Want(t, fmt.Sprintf("第 %d 条审计的主体", i+1), row[1], want[i][1])
		previous = append(previous, apitest.Val(runPayload(e, row[2]), "previous"))
	}
	apitest.Want(t, "第一条审计的载荷", runPayload(e, events[0][2]), mdObj(t,
		`{"repo_id": "`+aliceRepo+`", "workflow_path": "`+mdRelease+`", "previous": "active", "full_name": "ohpcd/alice"}`))
	apitest.Want(t, "每条审计记的之前的状态", previous, []any{mdOn, mdOff, mdOn, mdOff})
	intact, err := pgtest.Run(e.DB, func(tx pgx.Tx) (bool, error) {
		verdict, err := audit.VerifyChain(e.Ctx, tx, "system")
		if err != nil {
			return false, err
		}
		return verdict.OK, nil
	})
	e.DB.Must(err)
	if !intact {
		t.Error("系统审计链应当完整")
	}
}

func TestMD13_ADisabledWorkflowGetsNoNewRuns(t *testing.T) {
	e, fake := newMDEnv(t)
	aliceRepo := mdConnected(e, apitest.Plain, "ohpcd/alice")
	fake.addRepo("ohpcd/alice", map[string]string{mdCI: mdPushOnly, mdRelease: mdManual, mdNightly: mdManual})
	w := mdWorker(e, "w-md13")

	// 停用之前建出来的三条 run：一条已经跑完，一条正在工位上跑，一条排在队列里
	finished := mdDispatchFirst(e, aliceRepo, apitest.Plain, py.NewOD("inputs", mdReleaseInputs()))
	finishedID := apitest.Str(finished, "run_id")
	mdRunNextJob(e, w)
	apitest.Want(t, "第一条 run 跑完后的状态", apitest.Val(mdDetail(e, finishedID, apitest.Plain), "status"), "completed")
	running := apitest.OD(t, apitest.Val(mdPushRun(e, aliceRepo, "push-running"), "run"), "正在跑的 run")
	c := mdClaim(e, w)
	apitest.Want(t, "工位领到的任务", c.TaskID, apitest.Val(apitest.OD(t, apitest.List(t, running, "jobs")[0], "第一个作业"), "task_id"))
	w.Start(c)
	queued := apitest.OD(t, apitest.Val(mdPushRun(e, aliceRepo, "push-queued"), "run"), "排在队列里的 run")

	for _, path := range []string{mdCI, mdRelease} {
		e.OK(mdSetState(e, aliceRepo, path, mdOff, apitest.Plain), 200)
	}

	// 事件不再为它建 run：接入层照常来调 POST /v1/runs，控制面回答「工作流已停用」
	answered := mdPushRun(e, aliceRepo, "push-after")
	apitest.Want(t, "停用之后事件的应答", mdPick(t, answered, "created", "reason", "run"),
		mdObj(t, `{"created": false, "reason": "workflow_disabled", "run": null}`))
	// 幂等那一道在停用之前：停用之前的投递重投，仍回到原来的 run
	replayed := mdPushRun(e, aliceRepo, "push-queued")
	apitest.Want(t, "停用之前的投递重投", mdPick(t, replayed, "created", "reason"), mdObj(t, `{"created": false, "reason": "duplicate"}`))
	if apitest.Str(apitest.OD(t, apitest.Val(replayed, "run"), "重投回到的 run"), "run_id") == "" {
		t.Error("重投应回到原来的 run")
	}

	// 手动触发：409 workflow_disabled，本人、管理员、服务令牌都一样；接入层没被叫到
	asked := len(fake.calls)
	for _, who := range []string{apitest.Plain, apitest.Admin, ""} {
		rejected := e.Fail(mdDispatch(e, aliceRepo, who, nil), http.StatusConflict, "workflow_disabled")
		apitest.Want(t, "工作流停用后手动触发的文案", apitest.Str(rejected, "message"), "工作流已停用，不能手动触发构建")
	}
	if len(fake.calls) != asked {
		t.Errorf("工作流停用后接入层不应被叫到，实际多收到 %d 个请求", len(fake.calls)-asked)
	}

	// 重新触发、重新运行：同样 409；没有多出 run，也没有多出尝试
	asked = len(fake.calls)
	for _, who := range []string{apitest.Plain, apitest.Admin, ""} {
		e.Fail(mdRerun(e, finishedID, who), http.StatusConflict, "workflow_disabled")
		e.Fail(mdAttempt(e, finishedID, who), http.StatusConflict, "workflow_disabled")
	}
	if len(fake.calls) != asked {
		t.Errorf("工作流停用后接入层不应被叫到，实际多收到 %d 个请求", len(fake.calls)-asked)
	}
	kept := mdDetail(e, finishedID, apitest.Plain)
	apitest.Want(t, "这条 run 仍是最初那一次尝试", apitest.Val(kept, "run_attempt"), apitest.Num(1))
	attempts := make([]any, 0)
	for _, item := range apitest.List(t, kept, "attempts") {
		attempts = append(attempts, []any{apitest.Val(apitest.OD(t, item, "尝试记录"), "attempt")})
	}
	apitest.Want(t, "这条 run 的尝试记录", attempts, []any{[]any{apitest.Num(1)}})
	apitest.Want(t, "runs 表的行数", e.Scalar("SELECT count(*) FROM runs"), int64(3))

	// 仓库停用的那一道在工作流之前：两个都不满足时，报的是仓库
	e.OK(e.Send(http.MethodPost, mdBase(aliceRepo)+"/suspend", e.UserHeaders(apitest.Admin), nil, ""), 200)
	e.Fail(mdDispatch(e, aliceRepo, apitest.Plain, nil), http.StatusConflict, "repository_not_active")
	e.Fail(mdRerun(e, finishedID, apitest.Plain), http.StatusConflict, "repository_not_active")
	e.Fail(mdAttempt(e, finishedID, apitest.Plain), http.StatusConflict, "repository_not_active")
	e.OK(e.Send(http.MethodPost, mdBase(aliceRepo)+"/resume", e.UserHeaders(apitest.Admin), nil, ""), 200)

	// 已经建出来的 run 不受影响：正在跑的照常跑完，排队的还在队列里（并且照常可以取消）
	mdFinishStarted(e, w, c)
	done := mdDetail(e, apitest.Str(running, "run_id"), apitest.Plain)
	apitest.Want(t, "正在跑的那条 run 跑完", mdPick(t, done, "status", "conclusion"), mdObj(t, `{"status": "completed", "conclusion": "success"}`))
	apitest.Want(t, "详情照实报告这个工作流此刻是停用的", apitest.Val(done, "workflow_state"), mdOff)
	waiting := apitest.Str(queued, "run_id")
	apitest.Want(t, "排队的那条 run 还在队列里", apitest.Val(mdDetail(e, waiting, apitest.Plain), "status"), "queued")
	apitest.Want(t, "排队的那条 run 照常可以取消", apitest.Val(mdCancel(e, waiting, apitest.Plain), "conclusion"), "cancelled")

	// 同一仓库里没被停用的另一个工作流照常
	nightly := mdDispatchFirst(e, aliceRepo, apitest.Plain, py.NewOD("workflow_path", mdNightly, "inputs", mdReleaseInputs()))
	apitest.Want(t, "另一个工作流照常建出 run", py.NewOD("workflow", apitest.Val(nightly, "workflow"), "created", apitest.Val(nightly, "created"),
		"has_run", apitest.Str(nightly, "run_id") != ""), mdObj(t, `{"workflow": "`+mdNightly+`", "created": true, "has_run": true}`))
	apitest.Want(t, "另一个工作流的 run 排着队", apitest.Val(mdDetail(e, apitest.Str(nightly, "run_id"), apitest.Plain), "status"), "queued")

	// 工作流列表：每一项带状态
	page := apitest.OD(e.T, e.OK(e.Send(http.MethodGet, mdBase(aliceRepo)+"/workflows", e.UserHeaders(apitest.Plain), nil, ""), 200),
		"工作流列表")
	states := py.NewOD()
	for _, raw := range apitest.List(t, page, "items") {
		item := apitest.OD(t, raw, "工作流列表的一项")
		states.Set(apitest.Str(item, "workflow_path"), apitest.Val(item, "state"))
	}
	apitest.Want(t, "工作流列表里每一项的状态", states, mdObj(t,
		`{"`+mdCI+`": "`+mdOff+`", "`+mdNightly+`": "`+mdOn+`", "`+mdRelease+`": "`+mdOff+`"}`))

	// 启用之后一切照常：事件又能建 run，重新触发、重新运行也恢复。
	// 先重新触发再重新运行：重新运行之后这次构建就不再处于「已结束」，那之后不能再重新触发
	for _, path := range []string{mdCI, mdRelease} {
		e.OK(mdSetState(e, aliceRepo, path, mdOn, apitest.Plain), 200)
	}
	apitest.Want(t, "启用之后事件又能建 run", apitest.Val(mdPushRun(e, aliceRepo, "push-again"), "created"), true)
	again := mdRerunRun(e, finishedID, apitest.Plain)
	apitest.Want(t, "启用之后的重新触发", mdPick(t, again, "rerun_of", "status"), mdObj(t,
		`{"rerun_of": "`+finishedID+`", "status": "queued"}`))
	apitest.Want(t, "启用之后的重新运行", apitest.Val(apitest.OD(t, apitest.Val(mdAttemptOK(e, finishedID, apitest.Plain), "run"), "重新运行建出的状态"), "run_attempt"), apitest.Num(2))
	apitest.Want(t, "启用之后详情里的状态", apitest.Val(mdDetail(e, finishedID, apitest.Plain), "workflow_state"), mdOn)
	if rows := mdStoredStates(e); len(rows) != 0 {
		t.Errorf("启用之后表里不该再有记录，实际 %d 行", len(rows))
	}
}
