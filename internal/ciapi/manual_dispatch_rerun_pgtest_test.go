package ciapi_test

// 手动触发入口的端到端连库测试，第二段：重新运行、接入层配置与输入校验（MD5–MD11）。
// 夹具（假接入层、环境、工位）见 manual_dispatch_fixture_pgtest_test.go。
// 没给 OHPCD_CONTROL_TEST_DB_URL 时整组跳过（本机 gate）；交叉测试带上 env 文件才跑。
//
// 钉住的规则：
//   MD5 已结束的 run 能重新运行，建出一个新的 run；没结束的 409；没有投递编号的 409；别人 404；
//      新 run 的触发人仍是原 run 的触发人，发起人记在 triggering_actor，rerun_of 指向原 run
//   MD6 没配接入层：三个接口一律 503
//   MD7 回调接入层带的令牌是服务令牌表里名为 ingress 的那一枚
//   MD8 输入对照工作流的声明：没声明的参数名、缺必填、类型不对 → 422，不调接入层的 dispatch；
//      漏填的参数取默认值，工位领到的作业里是补齐后的输入
//   MD9 重新运行出来的作业里 github.actor 是原触发人，github.triggering_actor 是发起重新运行的人
//   MD10 上一次重新触发还没结束（排队中 / 运行中）时不能再次重新运行：409 rerun_in_progress；
//      只看同一个仓库；判定的先后是 404 → 没结束 → 没有投递编号 → 上一次重新运行未结束
//   MD11 上一次重新运行跑完、或者被取消之后，可以再次重新运行

import (
	"github.com/OpenHarmonyPCDeveloper/ohpcd-ci/internal/control/dispatch"
	"github.com/OpenHarmonyPCDeveloper/ohpcd-kernel/control/apitest"
	"github.com/OpenHarmonyPCDeveloper/ohpcd-kernel/pgtest"
	"github.com/OpenHarmonyPCDeveloper/ohpcd-kernel/py"
	"net/http"
	"strings"
	"testing"
)

// ─────────────────────────────────────────────────────────────
// MD5 重新运行
// ─────────────────────────────────────────────────────────────

func TestMD5_RerunBuildsANewRun(t *testing.T) {
	e, fake := newMDEnv(t)
	aliceRepo := mdConnected(e, apitest.Plain, "ohpcd/alice")
	fake.addRepo("ohpcd/alice", map[string]string{mdCI: mdPushOnly, mdUnrunnable: mdUnrunnableContent})

	// 直接建出来、没有工位去跑的 run：还没结束 → 409
	created := apitest.OD(t, e.OK(e.Call(http.MethodPost, "/v1/runs", mdSvcHeaders(), py.NewOD(
		"repo_id", aliceRepo,
		"event", py.NewOD("delivery_id", "push-1", "name", "push", "ref", "refs/heads/main",
			"head_sha", mdSHA, "actor", "octocat", "write_access", true),
		"workflow", py.NewOD("path", mdCI, "content", mdPushOnly))), 200), "建 run 的应答")
	queued := apitest.OD(t, apitest.Val(created, "run"), "直接建出来的 run")
	apitest.Want(t, "直接建出来的 run 的状态", apitest.Val(queued, "status"), "queued")
	queuedID := apitest.Str(queued, "run_id")
	rejected := e.Fail(mdRerun(e, queuedID, apitest.Plain), http.StatusConflict, "run_not_completed")
	mdContains(t, "没结束的 run 不能重新触发时的文案", apitest.Str(rejected, "message"), "还没结束")

	// 一个已经结束的 run（手动触发后立刻以 startup_failure 结案）
	first := mdDispatchFirst(e, aliceRepo, apitest.Plain, py.NewOD("workflow_path", mdUnrunnable))
	firstID := apitest.Str(first, "run_id")
	firstRun := mdDetail(e, firstID, apitest.Plain)
	apitest.Want(t, "手动触发 unrunnable.yml 建出的 run 的状态", apitest.Val(firstRun, "status"), "completed")
	firstDelivery := apitest.Str(firstRun, "delivery_id")

	// 别人：404，接入层没被叫到
	asked := len(fake.calls)
	for _, who := range []string{mdBob, mdCarol} {
		e.Fail(mdRerun(e, firstID, who), 404, "not_found")
	}
	e.Fail(mdRerun(e, queuedID, mdBob), 404, "not_found")
	e.Fail(mdRerun(e, pgtest.NewID(t), apitest.Plain), 404, "not_found")
	e.Fail(mdRerun(e, "not-a-uuid", apitest.Plain), http.StatusNotFound, "not_found")
	e.Fail(e.Send(http.MethodPost, "/v1/runs/"+firstID+"/rerun", nil, nil, ""), 401, "auth_required")
	if len(fake.calls) != asked {
		t.Errorf("别人重新运行时接入层不应被叫到，实际多收到 %d 个请求", len(fake.calls)-asked)
	}

	// 本人重新运行：建出一个新的 run，形状同详情
	asked = len(fake.calls)
	data := apitest.OD(t, e.OK(mdRerun(e, firstID, apitest.Plain), 200), "重新运行的应答")
	if !apitest.HasKeys(data, "run") {
		t.Errorf("重新运行的应答的键集应为 {run}，实际是 %d 个键：%v", len(data.Keys), data.Keys)
	}
	newRun := apitest.OD(t, apitest.Val(data, "run"), "重新运行建出的 run")
	for _, key := range []string{"jobs", "event"} {
		if _, has := newRun.Get(key); !has {
			t.Errorf("重新运行建出的 run 里应有 %s", key)
		}
	}
	newID := apitest.Str(newRun, "run_id")
	apitest.Want(t, "重新运行建出的 run 与它的详情", newRun, mdDetail(e, newID, apitest.Plain))
	if newID == firstID {
		t.Errorf("重新运行应建出新的 run，run_id 却没有变")
	}
	newDelivery := apitest.Str(newRun, "delivery_id")
	if newDelivery == firstDelivery || !strings.HasPrefix(newDelivery, "rerun-") {
		t.Errorf("重新运行应是新的投递（以 rerun- 开头），实际是 %q", newDelivery)
	}
	apitest.Want(t, "重新运行的 run 序号", apitest.Val(newRun, "run_number"), apitest.Num(int64(apitest.IntAt(t, firstRun, "run_number")+1)))
	// 同一个工作流、同一个提交、同样的输入 → 结果相同
	apitest.Want(t, "重新运行的 run 的状态", apitest.Val(newRun, "status"), "completed")
	apitest.Want(t, "重新运行的 run 的结论", apitest.Val(newRun, "conclusion"), "startup_failure")
	apitest.Want(t, "重新运行的 run 的事件名", apitest.Val(newRun, "event_name"), "workflow_dispatch")
	apitest.Want(t, "重新运行的 run 所在的仓库", apitest.Val(newRun, "repo_id"), aliceRepo)
	apitest.Want(t, "重新运行的 run 的提交", apitest.Val(newRun, "head_sha"), apitest.Val(firstRun, "head_sha"))
	apitest.Want(t, "重新运行的 run 的工作流路径", apitest.Val(newRun, "workflow_path"), mdUnrunnable)
	apitest.Want(t, "重新运行的 run 事件里的输入", apitest.Val(runDig(t, newRun, "event"), "inputs"), py.NewOD())
	// 重新运行不改写事件：触发人还是原来那一个；发起人与「重新运行自哪条 run」另记（同 GitHub）
	apitest.Want(t, "重新运行的 run 的触发人", apitest.Val(newRun, "actor"), apitest.Plain)
	apitest.Want(t, "原 run 的触发人", apitest.Val(firstRun, "actor"), apitest.Plain)
	apitest.Want(t, "重新运行的 run 的发起人", apitest.Val(newRun, "triggering_actor"), apitest.Plain)
	apitest.Want(t, "重新运行的 run 的 rerun_of", apitest.Val(newRun, "rerun_of"), firstID)
	apitest.Want(t, "重新运行的 run 事件里的触发人", apitest.Val(runDig(t, newRun, "event"), "actor"), apitest.Plain)
	// 出站请求：指名只重新运行原 run 的那个工作流。接入层随即回调 POST /v1/runs 建 run，建 run 时为了展开
	// unrunnable.yml 的作业级 uses 再向接入层取一次被调用的工作流（someone/repo@v1；接入层回 404，
	// 所以新 run 以 startup_failure 结案）。取被调用的工作流时带着 run 所在仓库登记的平台。
	calls := fake.calls[asked:]
	if len(calls) != 2 {
		t.Fatalf("重新运行一次接入层应恰好收到 2 个请求（重新运行、取被调用的工作流），实际 %d 个", len(calls))
	}
	if calls[0].method != http.MethodPost || calls[0].path != "/v1/deliveries/"+firstDelivery+"/rerun" {
		t.Errorf("重新运行的请求应是 POST /v1/deliveries/<投递编号>/rerun，实际是 %s %s", calls[0].method, calls[0].path)
	}
	apitest.Want(t, "重新运行的请求体", calls[0].body,
		py.NewOD("actor", apitest.Plain, "workflow", mdUnrunnable, "rerun_of", firstID))
	mdWantCall(t, "取被调用的工作流的请求", calls[1],
		`{"method": "GET", "path": "/v1/repos/workflows", "params": {"repo": "someone/repo", "ref": "v1", "provider": "atomgit"}, "json": null}`)
	// 原 run 不动
	apitest.Want(t, "原 run 的详情", mdDetail(e, firstID, apitest.Plain), firstRun)

	// 管理员与服务令牌也能重新运行：新 run 的触发人仍是原 run 的触发人，发起人记在 triggering_actor
	asAdmin := mdRerunRun(e, firstID, apitest.Admin)
	asService := mdRerunRun(e, firstID, "")
	asAdminID, asServiceID := apitest.Str(asAdmin, "run_id"), apitest.Str(asService, "run_id")
	for _, c := range []struct {
		run *py.OD
		who string
	}{{asAdmin, apitest.Admin}, {asService, "service:ingress"}} {
		event := runDig(t, c.run, "event")
		apitest.Want(t, c.who+" 重新运行建出的 run 的触发人", apitest.Val(c.run, "actor"), apitest.Plain)
		apitest.Want(t, c.who+" 重新运行建出的 run 的发起人", apitest.Val(c.run, "triggering_actor"), c.who)
		apitest.Want(t, c.who+" 重新运行建出的 run 的 rerun_of", apitest.Val(c.run, "rerun_of"), firstID)
		apitest.Want(t, c.who+" 重新运行建出的 run 事件里的触发人", apitest.Val(event, "actor"), apitest.Plain)
		apitest.Want(t, c.who+" 重新运行建出的 run 事件里的发起人", apitest.Val(event, "triggering_actor"), c.who)
	}
	// 只看重新运行的那些 POST（每次之后跟着一次取被调用的工作流的 GET）：最后两次是管理员与服务令牌的
	rerunCalls := []mdCall{}
	for _, call := range fake.calls {
		if call.method == http.MethodPost && strings.HasSuffix(call.path, "/rerun") {
			rerunCalls = append(rerunCalls, call)
		}
	}
	if len(rerunCalls) < 2 {
		t.Fatalf("接入层应至少收到 2 次重新运行的请求，实际 %d 次", len(rerunCalls))
	}
	apitest.Want(t, "管理员与服务令牌重新运行时的请求体", []any{rerunCalls[len(rerunCalls)-2].body, rerunCalls[len(rerunCalls)-1].body}, []any{
		py.NewOD("actor", apitest.Admin, "workflow", mdUnrunnable, "rerun_of", firstID),
		py.NewOD("actor", "service:ingress", "workflow", mdUnrunnable, "rerun_of", firstID),
	})

	// 没有投递编号的 run（不是经接入层建出来的）：409
	e.Exec("UPDATE runs SET delivery_id = '' WHERE run_id = CAST($1 AS uuid)", asServiceID)
	e.Fail(mdRerun(e, asServiceID, apitest.Plain), http.StatusConflict, "run_not_replayable")

	// 接入层那头：投递不存在 → 404；投递不能重新运行 → 409
	delete(fake.deliveries, firstDelivery)
	gone := e.Fail(mdRerun(e, firstID, apitest.Plain), 404, "not_found")
	mdContains(t, "投递在接入层不存在时的文案", apitest.Str(gone, "message"), "接入层不存在")
	fake.deliveries["kept"] = py.NewOD("repo", "ohpcd/alice", "ref", "main", "head_sha", mdSHA, "workflow", mdUnrunnable,
		"actor", apitest.Plain, "inputs", py.NewOD())
	e.Exec("UPDATE runs SET delivery_id = 'kept' WHERE run_id = CAST($1 AS uuid)", asAdminID)
	fake.refuseRerun = true
	refused := e.Fail(mdRerun(e, asAdminID, apitest.Plain), http.StatusConflict, "run_not_replayable")
	mdContains(t, "投递不能重新运行时的文案", apitest.Str(refused, "message"), "not rerunnable")
	fake.refuseRerun = false

	// 指名的工作流这条投递当初没建过 run（接入层 409）→ 409，文案带上接入层的说明
	fake.deliveries["kept"].Set("workflow", mdCI)
	refused = e.Fail(mdRerun(e, asAdminID, apitest.Plain), http.StatusConflict, "run_not_replayable")
	mdContains(t, "投递里没有这个工作流的 run 时的文案", apitest.Str(refused, "message"), "has no run for workflow")
	fake.deliveries["kept"].Set("workflow", mdUnrunnable)

	// 接入层不可用 → 502
	fake.outage = mdOutage(func() (*http.Response, error) {
		return mdDetailReply(http.StatusServiceUnavailable, "overloaded"), nil
	})
	e.Fail(mdRerun(e, asAdminID, apitest.Plain), http.StatusBadGateway, "ingress_unreachable")
	fake.outage = nil

	// 所属仓库停用后不能重新运行
	e.OK(e.Send(http.MethodPost, mdBase(aliceRepo)+"/suspend", e.UserHeaders(apitest.Admin), nil, ""), 200)
	e.Fail(mdRerun(e, asAdminID, apitest.Plain), http.StatusConflict, "repository_not_active")
}

// ─────────────────────────────────────────────────────────────
// MD6 没配接入层
// ─────────────────────────────────────────────────────────────

func TestMD6_WithoutAnIngressTheEntryAnswers503(t *testing.T) {
	e, fake := newMDEnv(t)
	aliceRepo := mdConnected(e, apitest.Plain, "ohpcd/alice")
	fake.addRepo("ohpcd/alice", map[string]string{mdRelease: mdManual, mdUnrunnable: mdUnrunnableContent})
	// 一个已经结束的 run：重新运行的前置判定能过，才会走到「问接入层」那一步
	runID := apitest.Str(mdDispatchFirst(e, aliceRepo, apitest.Plain, py.NewOD("workflow_path", mdUnrunnable)), "run_id")
	if runID == "" {
		t.Fatalf("触发 unrunnable.yml 没有建出 run")
	}

	// 没配接入层：地址清空，再丢掉注入的客户端
	calls := ciOf(e).Dispatch
	calls.Close()
	saved := calls.Config
	calls.Config = &dispatch.Config{IngressServiceName: saved.IngressServiceName}
	t.Cleanup(func() { calls.Config = saved })

	for _, who := range []string{apitest.Plain, apitest.Admin} {
		headers := e.UserHeaders(who)
		e.Fail(e.Send(http.MethodGet, mdBase(aliceRepo)+"/workflows", headers, nil, ""),
			http.StatusServiceUnavailable, "ingress_not_configured")
		e.Fail(e.Call(http.MethodPost, mdBase(aliceRepo)+"/dispatch", headers,
			py.NewOD("ref", "main", "workflow_path", mdRelease)), http.StatusServiceUnavailable, "ingress_not_configured")
		e.Fail(e.Send(http.MethodPost, "/v1/runs/"+runID+"/rerun", headers, nil, ""),
			http.StatusServiceUnavailable, "ingress_not_configured")
	}
	// 仓库不可见的人得到的仍是 404（可见范围的判定在「有没有接入层」之前）
	e.Fail(e.Send(http.MethodGet, mdBase(aliceRepo)+"/workflows", e.UserHeaders(mdBob), nil, ""), 404, "not_found")
}

// 回调接入层带的是服务令牌表里名为 ingress 的那一枚（假接入层不认别的：一律 401 → 502）。
func TestMD7_TheIngressTokenIsTheOneNamedIngress(t *testing.T) {
	e, fake := newMDEnv(t)
	aliceRepo := mdConnected(e, apitest.Plain, "ohpcd/alice")
	fake.addRepo("ohpcd/alice", map[string]string{mdRelease: mdManual})
	e.OK(e.Send(http.MethodGet, mdBase(aliceRepo)+"/workflows", e.UserHeaders(apitest.Plain), nil, ""), 200)

	wrong, err := dispatch.NewClient(mdIngressURL, mdWrongToken, mdTransport{fake: fake})
	if err != nil {
		t.Fatalf("带错令牌的出站客户端没建起来：%v", err)
	}
	defer wrong.Close()
	ciOf(e).Dispatch.UseClient(wrong)
	e.Fail(e.Send(http.MethodGet, mdBase(aliceRepo)+"/workflows", e.UserHeaders(apitest.Admin), nil, ""),
		http.StatusBadGateway, "ingress_unreachable")
}

// ─────────────────────────────────────────────────────────────
// MD8 输入对照工作流的声明：校验、补默认值
// ─────────────────────────────────────────────────────────────

func TestMD8_InputsAreCheckedAgainstTheDeclaration(t *testing.T) {
	e, fake := newMDEnv(t)
	aliceRepo := mdConnected(e, apitest.Plain, "ohpcd/alice")
	fake.addRepo("ohpcd/alice", map[string]string{
		mdRelease: mdManual, mdNumbered: mdNumberedContent, mdUnrunnable: mdUnrunnableContent,
	})
	w := mdWorker(e, "w-md8")
	// 工位领走排在最前面的那个作业并跑完；返回作业任务里的上下文
	claimAndFinish := func() *py.OD {
		c := mdClaim(e, w)
		w.Start(c)
		context := runDig(t, c.Task, "payload", "job", "context")
		mdFinishStarted(e, w, c)
		return context
	}
	lastDispatched := func() *py.OD {
		sent := mdDispatched(fake)
		if len(sent) == 0 {
			t.Fatalf("接入层应至少收到 1 次触发，实际 0 次")
		}
		return sent[len(sent)-1]
	}

	// 只填必填的那一个：其余取声明里的默认值，全部以字符串送到接入层（布尔 false → "false"）
	e.OK(mdDispatch(e, aliceRepo, apitest.Plain, py.NewOD("inputs", mdReleaseInputs())), 200)
	if n := len(mdDispatched(fake)); n != 1 {
		t.Fatalf("接入层应恰好收到 1 次触发，实际 %d 次", n)
	}
	filled := mdObj(t, `{"environment": "staging", "debug": "false", "target": "staging"}`)
	apitest.Want(t, "只填必填参数时送给接入层的 inputs", apitest.Val(lastDispatched(), "inputs"), filled)
	// 漏填的参数在作业里取到默认值
	apitest.Want(t, "只填必填参数时作业里的 inputs", apitest.Val(claimAndFinish(), "inputs"), filled)

	// 没有默认值又没填的选填参数：不给值（null），作业照样跑得完
	e.OK(mdDispatch(e, aliceRepo, apitest.Plain, py.NewOD("workflow_path", mdNumbered, "inputs", py.NewOD())), 200)
	apitest.Want(t, "numbered.yml 不填参数时送给接入层的 inputs", apitest.Val(lastDispatched(), "inputs"),
		mdObj(t, `{"retries": null, "ratio": "0.5"}`))
	apitest.Want(t, "numbered.yml 不填参数时作业里的 inputs", apitest.Val(claimAndFinish(), "inputs"),
		mdObj(t, `{"retries": null, "ratio": "0.5"}`))

	// 显式传 null 同样算没给；布尔不分大小写；数字接受数字，也接受数字的字符串写法
	e.OK(mdDispatch(e, aliceRepo, apitest.Plain,
		py.NewOD("inputs", py.NewOD("environment", "production", "debug", nil))), 200)
	apitest.Want(t, "debug 显式传 null 时送给接入层的 inputs", apitest.Val(lastDispatched(), "inputs"),
		mdObj(t, `{"environment": "production", "debug": "false", "target": "staging"}`))
	e.OK(mdDispatch(e, aliceRepo, apitest.Plain,
		py.NewOD("inputs", mdObj(t, `{"environment": "prod", "debug": "FALSE"}`))), 200)
	apitest.Want(t, "debug 写 FALSE 时送给接入层的值", apitest.Val(runDig(t, lastDispatched(), "inputs"), "debug"), "false")
	for _, c := range []struct {
		retries any
		want    string
	}{{apitest.Num(2), "2"}, {"1e3", "1e3"}, {-0.5, "-0.5"}} {
		e.OK(mdDispatch(e, aliceRepo, apitest.Plain,
			py.NewOD("workflow_path", mdNumbered, "inputs", py.NewOD("retries", c.retries))), 200)
		apitest.Want(t, "retries 取 "+c.want+" 时送给接入层的 inputs", apitest.Val(lastDispatched(), "inputs"),
			mdObj(t, `{"retries": "`+c.want+`", "ratio": "0.5"}`))
	}

	// 每一种参数错误各一条：422 validation_error，文案点名出问题的参数；
	// 每次被拒的请求只向接入层取了一次工作流文件（对照声明用），dispatch 没被叫到，也没建 run
	sent, before := len(mdDispatched(fake)), runCount(e, "runs")
	apitest.Want(t, "写了没声明的参数名时的文案",
		mdRefused(e, aliceRepo, mdObj(t, `{"environment": "staging", "zone": "b", "alpha": "a"}`), nil),
		"inputs 里有工作流没有声明的参数：alpha、zone")
	apitest.Want(t, "缺必填参数时的文案", mdRefused(e, aliceRepo, py.NewOD(), nil), "缺少必填的输入参数：environment")
	apitest.Want(t, "布尔参数类型不对时的文案",
		mdRefused(e, aliceRepo, mdObj(t, `{"environment": "staging", "debug": "yes"}`), nil),
		"输入参数 debug 必须是布尔值（true / false）")
	apitest.Want(t, "选项参数不在候选里时的文案",
		mdRefused(e, aliceRepo, mdObj(t, `{"environment": "staging", "target": "qa"}`), nil),
		"输入参数 target 必须是以下之一：staging、production")
	for _, bad := range []any{"two", true} {
		apitest.Want(t, "数字参数类型不对时的文案",
			mdRefused(e, aliceRepo, py.NewOD("retries", bad), py.NewOD("workflow_path", mdNumbered)),
			"输入参数 retries 必须是数字")
	}
	// 几处同时不对：一次报全，按声明的顺序
	apitest.Want(t, "几处同时不对时的文案",
		mdRefused(e, aliceRepo, mdObj(t, `{"debug": "yes", "target": "qa"}`), nil),
		"缺少必填的输入参数：environment；输入参数 debug 必须是布尔值（true / false）；"+
			"输入参数 target 必须是以下之一：staging、production")
	// 没有声明任何输入的工作流：写了任何参数都算没声明的名字
	apitest.Want(t, "没声明输入的工作流带了参数时的文案",
		mdRefused(e, aliceRepo, mdObj(t, `{"x": "1"}`), py.NewOD("workflow_path", mdUnrunnable)),
		"inputs 里有工作流没有声明的参数：x")
	if n := len(mdDispatched(fake)); n != sent {
		t.Errorf("被拒的请求不应调接入层的 dispatch，实际多收到 %d 次", n-sent)
	}
	if n := runCount(e, "runs"); n != before {
		t.Errorf("被拒的请求不应建出 run，实际多出 %d 行", n-before)
	}
}

// ─────────────────────────────────────────────────────────────
// MD9 重新运行出来的作业：github.actor 是原触发人，triggering_actor 是发起人
// ─────────────────────────────────────────────────────────────

func TestMD9_TheRerunJobKeepsTheOriginalActor(t *testing.T) {
	e, fake := newMDEnv(t)
	aliceRepo := mdConnected(e, apitest.Plain, "ohpcd/alice")
	fake.addRepo("ohpcd/alice", map[string]string{mdRelease: mdManual})
	w := mdWorker(e, "w-md9")
	firstID := apitest.Str(mdDispatchFirst(e, aliceRepo, apitest.Plain, py.NewOD("inputs", mdReleaseInputs())), "run_id")

	// 工位领走排在最前面的那个作业并跑完；返回作业任务里的 github 上下文
	runNextJob := func() *py.OD {
		c := mdClaim(e, w)
		w.Start(c)
		github := runDig(t, c.Task, "payload", "job", "context", "github")
		mdFinishStarted(e, w, c)
		return github
	}

	github := runNextJob()
	apitest.Want(t, "手动触发的作业里 github.actor", apitest.Val(github, "actor"), apitest.Plain)
	apitest.Want(t, "手动触发的作业里 github.triggering_actor", apitest.Val(github, "triggering_actor"), apitest.Plain)

	// 管理员对这条跑完的 run 发起重新运行：新作业的 github.actor 还是申请人，triggering_actor 才是管理员
	// （运行沿用 actor 的权限，同 GitHub）
	again := mdRerunRun(e, firstID, apitest.Admin)
	github = runNextJob()
	apitest.Want(t, "重新运行的作业里 github.actor", apitest.Val(github, "actor"), apitest.Plain)
	apitest.Want(t, "重新运行的作业里 github.triggering_actor", apitest.Val(github, "triggering_actor"), apitest.Admin)
	apitest.Want(t, "重新运行的 run 的触发人", apitest.Val(again, "actor"), apitest.Plain)
	apitest.Want(t, "重新运行的 run 的发起人", apitest.Val(again, "triggering_actor"), apitest.Admin)
	apitest.Want(t, "重新运行的 run 的 rerun_of", apitest.Val(again, "rerun_of"), firstID)
	done := mdDetail(e, apitest.Str(again, "run_id"), apitest.Admin)
	apitest.Want(t, "重新运行的 run 跑完后的状态", apitest.Val(done, "status"), "completed")
	apitest.Want(t, "重新运行的 run 跑完后的结论", apitest.Val(done, "conclusion"), "success")
}

// ─────────────────────────────────────────────────────────────
// MD10 / MD11 上一次重新触发还没结束时不再次重新运行
// ─────────────────────────────────────────────────────────────

func TestMD10_ARunningRerunBlocksAnotherRerun(t *testing.T) {
	e, fake := newMDEnv(t)
	_, _, first := mdFinishedManualRun(e, fake, apitest.Plain, "ohpcd/alice")
	firstID := apitest.Str(first, "run_id")

	// 第一次重新运行：新 run 排着队（工位不去领，它就一直没结束）
	again := mdRerunRun(e, firstID, apitest.Plain)
	apitest.Want(t, "第一次重新运行的 run 的状态", apitest.Val(again, "status"), "queued")
	apitest.Want(t, "第一次重新运行的 run 的 rerun_of", apitest.Val(again, "rerun_of"), firstID)

	// 上一次重新触发还没结束：本人、管理员、服务令牌一律 409；接入层没被叫到，也没多出 run
	asked := len(fake.calls)
	for _, who := range []string{apitest.Plain, apitest.Admin, ""} {
		rejected := e.Fail(mdRerun(e, firstID, who), http.StatusConflict, "rerun_in_progress")
		apitest.Want(t, "上一次重新触发还没结束时的文案", apitest.Str(rejected, "message"), "上一次重新触发还没结束，等它结束后再重新触发")
	}
	if len(fake.calls) != asked {
		t.Errorf("上一次重新运行还没结束时接入层不应被叫到，实际多收到 %d 个请求", len(fake.calls)-asked)
	}
	if n := runCount(e, "runs"); n != 2 {
		t.Errorf("runs 表应有 2 行，实际 %d 行", n)
	}

	// 判定的先后：别人仍是 404；正在排队的那一条自己还不能重新运行（没结束）
	e.Fail(mdRerun(e, firstID, mdCarol), 404, "not_found")
	e.Fail(mdRerun(e, apitest.Str(again, "run_id"), apitest.Plain), http.StatusConflict, "run_not_completed")
	// 没有投递编号的 run 轮不到这一条：仍是 run_not_replayable
	delivery := apitest.Str(mdDetail(e, firstID, apitest.Admin), "delivery_id")
	setDelivery := "UPDATE runs SET delivery_id = $1 WHERE run_id = CAST($2 AS uuid)"
	e.Exec(setDelivery, "", firstID)
	e.Fail(mdRerun(e, firstID, apitest.Plain), http.StatusConflict, "run_not_replayable")
	e.Exec(setDelivery, delivery, firstID)
	if len(fake.calls) != asked {
		t.Errorf("上一次重新运行还没结束时接入层不应被叫到，实际多收到 %d 个请求", len(fake.calls)-asked)
	}
}

func TestMD11_AfterThePreviousRerunEndsItCanBeRerunAgain(t *testing.T) {
	e, fake := newMDEnv(t)
	_, w, first := mdFinishedManualRun(e, fake, apitest.Plain, "ohpcd/alice")
	target := apitest.Str(first, "run_id")
	again := mdRerunRun(e, target, apitest.Plain)
	againID := apitest.Str(again, "run_id")

	// bob 的仓库里一条没结束的 run，把它的 rerun_of 改成指向 alice 的原 run
	bobRepo := mdConnected(e, mdBob, "ohpcd/bob")
	fake.addRepo("ohpcd/bob", map[string]string{mdRelease: mdManual})
	foreignRunPointingAtTarget := func() *py.OD {
		other := mdDispatchFirst(e, bobRepo, mdBob, py.NewOD("inputs", mdReleaseInputs()))
		otherID := apitest.Str(other, "run_id")
		e.Exec("UPDATE runs SET event = event || CAST($1 AS jsonb) WHERE run_id = CAST($2 AS uuid)",
			`{"rerun_of": "`+target+`"}`, otherID)
		return mdDetail(e, otherID, mdBob)
	}

	other := foreignRunPointingAtTarget()
	otherID := apitest.Str(other, "run_id")
	apitest.Want(t, "bob 仓库里那条 run 的状态", apitest.Val(other, "status"), "queued")
	apitest.Want(t, "bob 仓库里那条 run 的 rerun_of", apitest.Val(other, "rerun_of"), target)
	asked := len(fake.calls)
	e.Fail(mdRerun(e, target, apitest.Plain), http.StatusConflict, "rerun_in_progress") // 本仓库那条还没结束
	if len(fake.calls) != asked {
		t.Errorf("上一次重新运行还没结束时接入层不应被叫到，实际多收到 %d 个请求", len(fake.calls)-asked)
	}
	// 它排在队列里会占住工位：先取消掉，让工位接着去跑本仓库的那一条
	apitest.Want(t, "取消 bob 仓库里那条 run 的结论", apitest.Val(mdCancel(e, otherID, mdBob), "conclusion"), "cancelled")

	// 上一次重新运行跑完了：可以再次重新运行——哪怕别的仓库里有一条 rerun_of 指向它的 run 没结束
	mdRunNextJob(e, w)
	apitest.Want(t, "第一次重新运行的 run 跑完后的状态", apitest.Val(mdDetail(e, againID, apitest.Admin), "status"), "completed")
	other = foreignRunPointingAtTarget()
	otherID = apitest.Str(other, "run_id")
	third := mdRerunRun(e, target, apitest.Plain)
	thirdID := apitest.Str(third, "run_id")
	if thirdID == target || thirdID == againID {
		t.Errorf("第二次重新运行应建出新的 run，run_id 却与已有的相同")
	}
	apitest.Want(t, "第二次重新运行的 run 的 rerun_of", apitest.Val(third, "rerun_of"), target)
	apitest.Want(t, "第二次重新运行的 run 序号", apitest.Val(third, "run_number"), apitest.Num(int64(apitest.IntAt(t, again, "run_number")+1)))
	apitest.Want(t, "取消 bob 仓库里那条 run 的结论", apitest.Val(mdCancel(e, otherID, mdBob), "conclusion"), "cancelled")

	// 正在工位上跑的那一条同样算「没结束」（读出来的 status 是 in_progress）
	c := mdClaim(e, w)
	w.Start(c)
	apitest.Want(t, "第二次重新运行的 run 在工位上跑时的状态", apitest.Val(mdDetail(e, thirdID, apitest.Admin), "status"), "in_progress")
	e.Fail(mdRerun(e, target, apitest.Plain), http.StatusConflict, "rerun_in_progress")
	mdFinishStarted(e, w, c)
	fourth := mdRerunRun(e, target, apitest.Plain)

	// 上一次重新运行被取消也算结束：可以再次重新运行
	apitest.Want(t, "取消第三次重新运行的结论", apitest.Val(mdCancel(e, apitest.Str(fourth, "run_id"), apitest.Plain), "conclusion"), "cancelled")
	fifth := mdRerunRun(e, target, apitest.Plain)
	apitest.Want(t, "第四次重新运行的 run 的 rerun_of", apitest.Val(fifth, "rerun_of"), target)
	apitest.Want(t, "第四次重新运行的 run 的状态", apitest.Val(fifth, "status"), "queued")

	// 每一条重新运行出来的 run 都记着同一个原 run，触发人仍是原触发人
	mine := mdRunList(e, apitest.Plain)
	apitest.Want(t, "申请人看得到的 run 数", apitest.Val(mine, "total"), apitest.Num(5))
	actors := map[string]bool{}
	rerunOfs := map[any]bool{}
	for _, item := range apitest.List(t, mine, "items") {
		run := apitest.OD(t, item, "run 列表的一项")
		actors[apitest.Str(run, "actor")] = true
		rerunOfs[apitest.Val(run, "rerun_of")] = true
	}
	apitest.Want(t, "申请人看得到的 run 的触发人集合", actors, map[string]bool{accPlain: true})
	apitest.Want(t, "申请人看得到的 run 的 rerun_of 集合", rerunOfs, map[any]bool{nil: true, target: true})
}
