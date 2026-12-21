package ciapi_test

// 手动触发入口的端到端连库测试，第一段：列出工作流与手动触发（MD1–MD4）。
// 逐条移植 Python 版的 test_md1…test_md4；
// 夹具（假接入层、环境、工位）见 manual_dispatch_fixture_pgtest_test.go。
// 没给 OHPCD_CONTROL_TEST_DB_URL 时整组跳过（本机 gate）；交叉测试带上 env 文件才跑。
//
// 钉住的规则：
//   MD1 仓库申请人能列出自己仓库的工作流与手动触发声明；别人 404；管理员与服务令牌看全部
//   MD2 仓库申请人能手动触发：run 建在自己的仓库上，触发人与输入都在，工位真的把作业跑完；
//       每点一次是一次新的构建
//   MD3 这个分支上没有这个工作流、工作流不能手动触发 → 422，不调接入层的 dispatch；接入层回了成功
//       却没建出 run、或拒绝了这次触发 → 422；接入层不可用 → 502
//   MD4 停用 / 到期的仓库不能手动触发（与「停用的仓库不建 run」同一口径）

import (
	"fmt"
	"github.com/OpenHarmonyPCDeveloper/ohpcd-ci/internal/control/dispatch"
	"github.com/OpenHarmonyPCDeveloper/ohpcd-kernel/control"
	"github.com/OpenHarmonyPCDeveloper/ohpcd-kernel/control/apitest"
	"github.com/OpenHarmonyPCDeveloper/ohpcd-kernel/pgtest"
	"github.com/OpenHarmonyPCDeveloper/ohpcd-kernel/py"
	"net/http"
	"strings"
	"testing"
)

// ─────────────────────────────────────────────────────────────
// MD1 列出工作流
// ─────────────────────────────────────────────────────────────

// test_md1_the_requester_lists_her_workflows
func TestMD1_TheRequesterListsHerWorkflows(t *testing.T) {
	e, fake := newMDEnv(t)
	aliceRepo := mdConnected(e, apitest.Plain, "ohpcd/alice")
	bobRepo := mdConnected(e, mdBob, "ohpcd/bob")
	ghost := pgtest.NewID(t)
	fake.addRepo("ohpcd/alice", map[string]string{mdCI: mdPushOnly, mdRelease: mdManual, mdBroken: "on: [\n"})
	fake.addRepo("ohpcd/bob", nil)
	fake.forgetIdentification() // 下面数的是「列一次工作流」接入层收到的请求
	listWorkflows := func(repoID string, headers map[string]string, query string) apitest.Resp {
		return e.Send(http.MethodGet, mdBase(repoID)+"/workflows"+query, headers, nil, "")
	}

	page := apitest.OD(t, e.OK(listWorkflows(aliceRepo, e.UserHeaders(apitest.Plain), "?ref=main"), 200), "工作流列表")
	items := apitest.List(t, page, "items")
	if len(items) != 3 {
		t.Fatalf("工作流列表应有 3 项，实际 %d 项", len(items))
	}
	broken := apitest.OD(t, items[0], "列表的第 1 项")
	ci := apitest.OD(t, items[1], "列表的第 2 项")
	release := apitest.OD(t, items[2], "列表的第 3 项")
	if !apitest.HasKeys(page, "ref", "head_sha", "items") {
		t.Errorf("工作流列表的键集应为 {ref, head_sha, items}，实际是 %d 个键：%v", len(page.Keys), page.Keys)
	}
	apitest.Want(t, "列表的 ref", apitest.Val(page, "ref"), "main")
	apitest.Want(t, "列表的 head_sha", apitest.Val(page, "head_sha"), mdSHA)
	// 读不了的文件不拖垮列表：照样占一项，写明原因
	wantBroken := mdObj(t, `{"workflow_path": ".github/workflows/broken.yml", "workflow_name": null, "manual": false,
		"inputs": [], "error": null, "state": "active"}`)
	wantBroken.Set("error", apitest.Val(broken, "error"))
	apitest.Want(t, "broken.yml 那一项", broken, wantBroken)
	mdContains(t, "broken.yml 的 error", apitest.Str(broken, "error"), "YAML")
	apitest.Want(t, "ci.yml 那一项", ci, mdObj(t, `{"workflow_path": ".github/workflows/ci.yml", "workflow_name": "CI",
		"manual": false, "inputs": [], "error": null, "state": "active"}`))
	// release.yml 的三项声明（Python 的 release_inputs()）
	apitest.Want(t, "release.yml 那一项", release, mdObj(t, `{"workflow_path": ".github/workflows/release.yml", "workflow_name": "Release",
		"manual": true, "error": null, "state": "active", "inputs": [
			{"name": "environment", "description": "部署到哪个环境", "required": true, "default": null,
			 "type": "environment", "options": null},
			{"name": "debug", "description": null, "required": false, "default": false, "type": "boolean", "options": null},
			{"name": "target", "description": null, "required": false, "default": "staging", "type": "choice",
			 "options": ["staging", "production"]}
		]}`))
	if len(fake.calls) != 1 {
		t.Fatalf("列一次工作流接入层应恰好收到 1 个请求，实际 %d 个", len(fake.calls))
	}
	// repo 参数是仓库的 owner/name，provider 是仓库登记的托管平台
	mdWantCall(t, "接入层收到的请求", fake.calls[0], `{"method": "GET", "path": "/v1/repos/workflows",
		"params": {"repo": "ohpcd/alice", "ref": "main", "provider": "atomgit"}, "json": null}`)

	// 不给 ref：列默认分支，应答里的 ref 是接入层解析出来的名字
	page = apitest.OD(t, e.OK(listWorkflows(aliceRepo, e.UserHeaders(apitest.Plain), ""), 200), "工作流列表（不给 ref）")
	apitest.Want(t, "不给 ref 时应答里的 ref", apitest.Val(page, "ref"), "main")
	if n := len(apitest.List(t, page, "items")); n != 3 {
		t.Errorf("不给 ref 时列表应有 3 项，实际 %d 项", n)
	}
	apitest.Want(t, "不给 ref 时传给接入层的查询参数", fake.calls[len(fake.calls)-1].paramsDict(),
		mdObj(t, `{"repo": "ohpcd/alice", "provider": "atomgit"}`))

	// 别人的仓库、不存在的仓库：404，接入层没被叫到
	asked := len(fake.calls)
	for _, c := range []struct{ who, repoID string }{
		{mdBob, aliceRepo}, {apitest.Plain, bobRepo}, {mdCarol, aliceRepo}, {apitest.Plain, ghost},
	} {
		e.Fail(listWorkflows(c.repoID, e.UserHeaders(c.who), ""), 404, "not_found")
	}
	e.Fail(listWorkflows(ghost, e.UserHeaders(apitest.Admin), ""), 404, "not_found")
	if len(fake.calls) != asked {
		t.Errorf("别人的仓库 / 不存在的仓库：接入层不应被叫到，实际多收到 %d 个请求", len(fake.calls)-asked)
	}
	e.Fail(listWorkflows(aliceRepo, nil, ""), 401, "auth_required")
	e.Fail(listWorkflows("not-a-uuid", e.UserHeaders(apitest.Admin), ""), 404, "not_found")

	// 参数不对：422，接入层没被叫到
	for _, ref := range []string{"a%20b", "-main", ""} {
		e.Fail(listWorkflows(aliceRepo, e.UserHeaders(apitest.Plain), "?ref="+ref), 422, "validation_error")
	}
	if len(fake.calls) != asked {
		t.Errorf("ref 的形状不对时接入层不应被叫到，实际多收到 %d 个请求", len(fake.calls)-asked)
	}

	// 管理员与服务令牌看全部
	bobPage := apitest.OD(t, e.OK(listWorkflows(bobRepo, e.UserHeaders(apitest.Admin), ""), 200), "管理员列 bob 的仓库")
	if n := len(apitest.List(t, bobPage, "items")); n != 0 {
		t.Errorf("bob 的仓库里没有工作流，管理员列出来应有 0 项，实际 %d 项", n)
	}
	alicePage := apitest.OD(t, e.OK(listWorkflows(aliceRepo, mdSvcHeaders(), ""), 200), "服务令牌列 alice 的仓库")
	if n := len(apitest.List(t, alicePage, "items")); n != 3 {
		t.Errorf("服务令牌列 alice 的仓库应有 3 项，实际 %d 项", n)
	}

	// 托管平台上没有的分支：接入层 404 → 404，文案说明是仓库或分支不存在
	gone := e.Fail(listWorkflows(aliceRepo, e.UserHeaders(apitest.Plain), "?ref=nope"), 404, "not_found")
	message := apitest.Str(gone, "message")
	mdContains(t, "托管平台上没有的分支时的文案", message, "托管平台")
	mdContains(t, "托管平台上没有的分支时的文案", message, "nope")
}

// ─────────────────────────────────────────────────────────────
// MD2 手动触发
// ─────────────────────────────────────────────────────────────

// test_md2_the_requester_dispatches_and_a_worker_runs_it
func TestMD2_TheRequesterDispatchesAndAWorkerRunsIt(t *testing.T) {
	e, fake := newMDEnv(t)
	aliceRepo := mdConnected(e, apitest.Plain, "ohpcd/alice")
	bobRepo := mdConnected(e, mdBob, "ohpcd/bob")
	fake.addRepo("ohpcd/alice", map[string]string{mdCI: mdPushOnly, mdRelease: mdManual})
	fake.addRepo("ohpcd/bob", map[string]string{mdRelease: mdManual})
	fake.forgetIdentification() // 下面从「别人的仓库：接入层不应被叫到」数起

	// 别人：404，接入层没被叫到，什么都没建
	for _, c := range []struct{ who, repoID string }{{mdBob, aliceRepo}, {apitest.Plain, bobRepo}, {mdCarol, aliceRepo}} {
		e.Fail(mdDispatch(e, c.repoID, c.who, nil), 404, "not_found")
	}
	if n := len(fake.calls); n != 0 {
		t.Errorf("别人的仓库：接入层不应被叫到，实际收到 %d 个请求", n)
	}
	if n := runCount(e, "runs"); n != 0 {
		t.Errorf("别人的仓库：不应建出 run，实际 %d 行", n)
	}

	inputs := mdObj(t, `{"environment": "production", "debug": true, "target": "staging"}`)
	data := apitest.OD(t, e.OK(mdDispatch(e, aliceRepo, apitest.Plain, py.NewOD("inputs", inputs)), 200), "手动触发的应答")
	if !apitest.HasKeys(data, "delivery_id", "head_sha", "created", "runs") {
		t.Errorf("手动触发的应答的键集应为 {delivery_id, head_sha, created, runs}，实际是 %d 个键：%v", len(data.Keys), data.Keys)
	}
	apitest.Want(t, "created", apitest.Val(data, "created"), apitest.Num(1))
	apitest.Want(t, "head_sha", apitest.Val(data, "head_sha"), mdSHA)
	deliveryID := apitest.Str(data, "delivery_id")
	if _, err := control.ParseUUID(deliveryID); err != nil {
		t.Errorf("delivery_id 应是一个 UUID（幂等键），解析不了（长度 %d）", len(deliveryID))
	}
	refs := apitest.List(t, data, "runs")
	if len(refs) != 1 {
		t.Fatalf("runs 应恰有一项，实际 %d 项", len(refs))
	}
	ref := apitest.OD(t, refs[0], "runs 的第一项")
	apitest.Want(t, "run 引用的工作流", apitest.Val(ref, "workflow"), mdRelease)
	apitest.Want(t, "run 引用的 created", apitest.Val(ref, "created"), true)

	// 出站调用有两次：先按这次的 ref 取工作流文件（对照声明用），再触发。
	// 触发的请求体：键名以接入层的 POST /v1/dispatch 为准；布尔按 GitHub 的写法转成字符串；
	// 两次都带着仓库登记的托管平台
	if len(fake.calls) != 2 {
		t.Fatalf("触发一次接入层应收到 2 个请求（取工作流文件、触发），实际 %d 个", len(fake.calls))
	}
	listingCall, dispatchCall := fake.calls[0], fake.calls[1]
	if listingCall.method != http.MethodGet || listingCall.path != "/v1/repos/workflows" {
		t.Errorf("第一个请求应是 GET /v1/repos/workflows，实际是 %s %s", listingCall.method, listingCall.path)
	}
	apitest.Want(t, "取工作流文件时的查询参数", listingCall.paramsDict(),
		mdObj(t, `{"repo": "ohpcd/alice", "ref": "main", "provider": "atomgit"}`))
	if dispatchCall.method != http.MethodPost || dispatchCall.path != "/v1/dispatch" {
		t.Errorf("第二个请求应是 POST /v1/dispatch，实际是 %s %s", dispatchCall.method, dispatchCall.path)
	}
	apitest.Want(t, "触发的请求体", dispatchCall.body, py.NewOD(
		"repo", "ohpcd/alice", "ref", "main", "workflow", mdRelease,
		"inputs", mdObj(t, `{"environment": "production", "debug": "true", "target": "staging"}`),
		"actor", apitest.Plain, "delivery_id", deliveryID, "provider", "atomgit"))

	// run 建在自己的仓库上；触发人、输入、投递编号都在
	runID := apitest.Str(ref, "run_id")
	run := mdDetail(e, runID, apitest.Plain)
	event := runDig(t, run, "event")
	apitest.Want(t, "run 所在的仓库", apitest.Val(run, "repo_id"), aliceRepo)
	apitest.Want(t, "run 的事件名", apitest.Val(run, "event_name"), "workflow_dispatch")
	apitest.Want(t, "run 的触发人", apitest.Val(run, "actor"), apitest.Plain)
	apitest.Want(t, "run 的建立者", apitest.Val(run, "created_by"), "service:ingress")
	apitest.Want(t, "run 的发起人", apitest.Val(run, "triggering_actor"), apitest.Plain)
	apitest.Want(t, "run 的 rerun_of（不是重新运行出来的）", apitest.Val(run, "rerun_of"), nil)
	apitest.Want(t, "run 的投递编号", apitest.Val(run, "delivery_id"), deliveryID)
	apitest.Want(t, "run 的提交", apitest.Val(run, "head_sha"), mdSHA)
	apitest.Want(t, "事件里的输入", apitest.Val(event, "inputs"), mdObj(t, `{"environment": "production", "debug": "true", "target": "staging"}`))
	apitest.Want(t, "run 的工作流路径", apitest.Val(run, "workflow_path"), mdRelease)
	apitest.Want(t, "run 的工作流名", apitest.Val(run, "workflow_name"), "Release")
	apitest.Want(t, "run 的分支名", apitest.Val(run, "ref_name"), "main")
	apitest.Want(t, "run 的 ref 类型", apitest.Val(run, "ref_type"), "branch")
	apitest.Want(t, "run 的状态", apitest.Val(run, "status"), "queued")
	keys := make([]string, 0)
	for _, job := range runJobs(t, run) {
		keys = append(keys, apitest.Str(job, "key"))
	}
	mdWantStrings(t, "run 的作业 key", keys, "build")

	// 工位真的把它跑完：输入一路传到作业任务
	w := mdWorker(e, "w-md2")
	c := mdClaim(e, w)
	w.Start(c)
	context := runDig(t, c.Task, "payload", "job", "context")
	apitest.Want(t, "作业任务里的输入", apitest.Val(context, "inputs"),
		mdObj(t, `{"environment": "production", "debug": "true", "target": "staging"}`))
	github := runDig(t, context, "github")
	apitest.Want(t, "作业里 github.actor", apitest.Val(github, "actor"), apitest.Plain)
	apitest.Want(t, "作业里 github.triggering_actor", apitest.Val(github, "triggering_actor"), apitest.Plain)
	mdFinishStarted(e, w, c)
	done := mdDetail(e, runID, apitest.Plain)
	apitest.Want(t, "跑完后 run 的状态", apitest.Val(done, "status"), "completed")
	apitest.Want(t, "跑完后 run 的结论", apitest.Val(done, "conclusion"), "success")

	// 每点一次「运行工作流」是一次新的构建：新的投递、新的 run
	againData := apitest.OD(t, e.OK(mdDispatch(e, aliceRepo, apitest.Plain, py.NewOD("inputs", inputs)), 200), "再触发一次的应答")
	again := mdFirstRun(t, againData)
	if apitest.Str(againData, "delivery_id") == deliveryID {
		t.Errorf("再触发一次应是新的投递，delivery_id 却没有变")
	}
	if apitest.Str(again, "run_id") == runID {
		t.Errorf("再触发一次应建出新的 run，run_id 却没有变")
	}
	apitest.Want(t, "再触发一次的 run 序号", apitest.Val(again, "run_number"), apitest.Num(int64(apitest.IntAt(t, ref, "run_number")+1)))

	// 管理员与服务令牌也能触发；触发人写它们自己的名字
	asAdmin := apitest.OD(t, e.OK(mdDispatch(e, bobRepo, apitest.Admin, py.NewOD("inputs", mdReleaseInputs())), 200), "管理员触发的应答")
	asService := apitest.OD(t, e.OK(mdDispatch(e, aliceRepo, "", py.NewOD("inputs", mdReleaseInputs())), 200), "服务令牌触发的应答")
	sent := mdDispatched(fake)
	if len(sent) < 2 {
		t.Fatalf("接入层应至少收到 2 次触发，实际 %d 次", len(sent))
	}
	apitest.Want(t, "管理员与服务令牌触发时的 actor", []any{apitest.Val(sent[len(sent)-2], "actor"), apitest.Val(sent[len(sent)-1], "actor")},
		[]any{apitest.Admin, "service:ingress"})
	adminRunID := apitest.Str(mdFirstRun(t, asAdmin), "run_id")
	apitest.Want(t, "管理员触发的 run 的触发人", apitest.Val(mdDetail(e, adminRunID, apitest.Admin), "actor"), apitest.Admin)
	apitest.Want(t, "服务令牌触发的 run 的建立者",
		apitest.Val(mdDetail(e, apitest.Str(mdFirstRun(t, asService), "run_id"), apitest.Admin), "created_by"), "service:ingress")

	// 申请人只看得到自己仓库上的；管理员看全部
	mine := mdRunList(e, apitest.Plain)
	apitest.Want(t, "申请人看得到的 run 数", apitest.Val(mine, "total"), apitest.Num(3))
	actors := map[string]bool{}
	for _, item := range apitest.List(t, mine, "items") {
		actors[apitest.Str(apitest.OD(t, item, "run 列表的一项"), "actor")] = true
	}
	apitest.Want(t, "申请人看得到的 run 的触发人集合", actors, map[string]bool{accPlain: true, "service:ingress": true})
	apitest.Want(t, "bob 看管理员建的 run 时的触发人", apitest.Val(mdDetail(e, adminRunID, mdBob), "actor"), apitest.Admin)
	e.Fail(e.Send(http.MethodGet, "/v1/runs/"+adminRunID, e.UserHeaders(apitest.Plain), nil, ""), 404, "not_found")

	// 请求体不合法：422，接入层没被叫到
	asked := len(fake.calls)
	for _, patch := range []*py.OD{
		py.NewOD("ref", "a b"), py.NewOD("ref", ""), py.NewOD("workflow_path", "release.yml"),
		py.NewOD("workflow_path", ".github/workflows/../release.yml"), py.NewOD("inputs", []any{}),
		py.NewOD("inputs", py.NewOD("x", py.NewOD("nested", apitest.Num(1)))),
	} {
		body := runWith(py.NewOD("ref", "main", "workflow_path", mdRelease), patch)
		e.Fail(e.Call(http.MethodPost, mdBase(aliceRepo)+"/dispatch", e.UserHeaders(apitest.Plain), body),
			http.StatusUnprocessableEntity, "validation_error")
	}
	e.Fail(e.Call(http.MethodPost, mdBase(aliceRepo)+"/dispatch", e.UserHeaders(mdCarol),
		py.NewOD("ref", "nope", "workflow_path", mdRelease)), 404, "not_found")
	if len(fake.calls) != asked {
		t.Errorf("请求体不合法时接入层不应被叫到，实际多收到 %d 个请求", len(fake.calls)-asked)
	}
	e.Fail(e.Call(http.MethodPost, mdBase(aliceRepo)+"/dispatch", nil,
		py.NewOD("ref", "main", "workflow_path", mdRelease)), 401, "auth_required")
}

// ─────────────────────────────────────────────────────────────
// MD3 被拒绝的触发 / 接入层不可用
// ─────────────────────────────────────────────────────────────

// test_md3_dispatch_that_builds_nothing_or_is_refused_is_an_error
func TestMD3_DispatchThatBuildsNothingOrIsRefusedIsAnError(t *testing.T) {
	e, fake := newMDEnv(t)
	aliceRepo := mdConnected(e, apitest.Plain, "ohpcd/alice")
	fake.addRepo("ohpcd/alice", map[string]string{
		mdCI: mdPushOnly, mdRelease: mdManual, mdBroken: "on: [\n", mdUnrunnable: mdUnrunnableContent,
	})
	releaseInputs := mdReleaseInputs()

	// 控制面先对照声明，这三种不问接入层的 dispatch 就回 422（只多了那一次取工作流文件的 GET）
	asked := len(fake.calls)
	for _, c := range []struct{ path, message string }{
		{mdCI, dispatch.NotManual}, // on: 里没有 workflow_dispatch
		{mdGhost, "main 上没有这个工作流：" + mdGhost},
	} {
		rejected := e.Fail(mdDispatch(e, aliceRepo, apitest.Plain,
			py.NewOD("workflow_path", c.path, "inputs", releaseInputs)), http.StatusUnprocessableEntity, "dispatch_rejected")
		apitest.Want(t, "被拒绝的文案", apitest.Str(rejected, "message"), c.message)
		mdWantPaths(t, "被拒绝的那次触发", fake.calls[asked:], "/v1/repos/workflows")
		asked = len(fake.calls)
	}
	rejected := e.Fail(mdDispatch(e, aliceRepo, apitest.Plain,
		py.NewOD("workflow_path", mdBroken, "inputs", releaseInputs)), http.StatusUnprocessableEntity, "dispatch_rejected")
	if message := apitest.Str(rejected, "message"); !strings.HasPrefix(message, "这个工作流不能手动运行（") {
		t.Errorf("broken.yml 的文案应以「这个工作流不能手动运行（」开头，实际是 %q", message)
	}
	mdWantPaths(t, "broken.yml 的那次触发", fake.calls[asked:], "/v1/repos/workflows")
	if n := runCount(e, "runs"); n != 0 {
		t.Errorf("被拒绝的触发不应建出 run，实际 %d 行", n)
	}

	// 接入层回了成功却一个 run 都没建（created=0）：不回成功，原因取它给的 runs[].reason
	fake.loseRuns = true
	rejected = e.Fail(mdDispatch(e, aliceRepo, apitest.Plain, py.NewOD("inputs", releaseInputs)),
		http.StatusUnprocessableEntity, "dispatch_rejected")
	apitest.Want(t, "接入层没建出 run 时的文案", apitest.Str(rejected, "message"),
		dispatch.NotManual+"（"+mdRelease+"：not triggerable）")
	fake.loseRuns = false
	if n := runCount(e, "runs"); n != 0 {
		t.Errorf("接入层没建出 run 时库里不应有 run，实际 %d 行", n)
	}

	// 托管平台上没有的分支：取不到工作流文件 → 对这次触发来说是「被拒绝」，文案带上接入层的说明
	rejected = e.Fail(mdDispatch(e, aliceRepo, apitest.Plain, py.NewOD("ref", "nope")),
		http.StatusUnprocessableEntity, "dispatch_rejected")
	message := apitest.Str(rejected, "message")
	mdContains(t, "托管平台上没有的分支时的文案", message, "托管平台上不存在")
	mdContains(t, "托管平台上没有的分支时的文案", message, "ref not found")

	// 接入层自己拒绝了这次触发：说明文字放进文案
	fake.outage = func(req *http.Request) (*http.Response, error) {
		if req.URL.Path == "/v1/dispatch" {
			return mdDetailReply(http.StatusBadRequest, mdRelease+" 现在不让跑"), nil
		}
		return nil, nil
	}
	rejected = e.Fail(mdDispatch(e, aliceRepo, apitest.Plain, py.NewOD("inputs", releaseInputs)),
		http.StatusUnprocessableEntity, "dispatch_rejected")
	mdContains(t, "接入层拒绝这次触发时的文案", apitest.Str(rejected, "message"), mdRelease+" 现在不让跑")
	fake.outage = nil
	if n := runCount(e, "runs"); n != 0 {
		t.Errorf("接入层拒绝的触发不应建出 run，实际 %d 行", n)
	}

	// 写法不在子集里的工作流照样建出 run（以 startup_failure 结案）——那算建成了；它没有声明输入，inputs 给空
	built := apitest.OD(t, e.OK(mdDispatch(e, aliceRepo, apitest.Plain, py.NewOD("workflow_path", mdUnrunnable)), 200), "触发 unrunnable.yml 的应答")
	apitest.Want(t, "触发 unrunnable.yml 的 created", apitest.Val(built, "created"), apitest.Num(1))
	apitest.Want(t, "unrunnable.yml 的 run 的结论",
		apitest.Val(mdDetail(e, apitest.Str(mdFirstRun(t, built), "run_id"), apitest.Plain), "conclusion"), "startup_failure")

	// 接入层不可用：5xx、连不上、应答不是 JSON → 502（取工作流文件那一步就断了）
	for _, answer := range []func() (*http.Response, error){
		func() (*http.Response, error) {
			return mdDetailReply(http.StatusInternalServerError, "forge exploded"), nil
		},
		func() (*http.Response, error) {
			return mdRespond(http.StatusOK, "text/html; charset=utf-8", "<html>not json</html>"), nil
		},
		func() (*http.Response, error) { // 形状不对
			return mdRespond(http.StatusOK, "application/json", `{"delivery_id": "d"}`), nil
		},
		mdConnectError,
	} {
		fake.outage = mdOutage(answer)
		e.Fail(mdDispatch(e, aliceRepo, apitest.Plain, py.NewOD("inputs", releaseInputs)),
			http.StatusBadGateway, "ingress_unreachable")
	}
	fake.outage = nil
	e.OK(mdDispatch(e, aliceRepo, apitest.Plain, py.NewOD("inputs", releaseInputs)), 200) // 接入层恢复后照常
}

// ─────────────────────────────────────────────────────────────
// MD4 停用 / 到期的仓库不能手动触发
// ─────────────────────────────────────────────────────────────

// test_md4_suspended_or_expired_repository_cannot_be_triggered
func TestMD4_SuspendedOrExpiredRepositoryCannotBeTriggered(t *testing.T) {
	e, fake := newMDEnv(t)
	aliceRepo := mdConnected(e, apitest.Plain, "ohpcd/alice")
	fake.addRepo("ohpcd/alice", map[string]string{mdRelease: mdManual})
	expire := "UPDATE repositories SET expires_at = now() %s WHERE repo_id = CAST($1 AS uuid)"

	e.Exec(fmt.Sprintf(expire, "- interval '1 hour'"), aliceRepo)
	e.Fail(mdDispatch(e, aliceRepo, apitest.Plain, nil), http.StatusConflict, "repository_not_active")
	e.Exec(fmt.Sprintf(expire, "+ interval '1 day'"), aliceRepo)
	e.OK(mdDispatch(e, aliceRepo, apitest.Plain, py.NewOD("inputs", mdReleaseInputs())), 200)

	e.OK(e.Send(http.MethodPost, mdBase(aliceRepo)+"/suspend", e.UserHeaders(apitest.Admin), nil, ""), 200)
	asked := len(fake.calls)
	for _, who := range []string{apitest.Plain, apitest.Admin, ""} {
		e.Fail(mdDispatch(e, aliceRepo, who, nil), http.StatusConflict, "repository_not_active")
	}
	if len(fake.calls) != asked { // 停用的仓库：不调接入层
		t.Errorf("停用的仓库：接入层不应被叫到，实际多收到 %d 个请求", len(fake.calls)-asked)
	}
	// 列表是只读的，照常可读；别人仍是 404
	e.OK(e.Send(http.MethodGet, mdBase(aliceRepo)+"/workflows", e.UserHeaders(apitest.Plain), nil, ""), 200)
	e.Fail(e.Send(http.MethodGet, mdBase(aliceRepo)+"/workflows", e.UserHeaders(mdBob), nil, ""), 404, "not_found")

	e.OK(e.Send(http.MethodPost, mdBase(aliceRepo)+"/resume", e.UserHeaders(apitest.Admin), nil, ""), 200)
	e.OK(mdDispatch(e, aliceRepo, apitest.Plain, py.NewOD("inputs", mdReleaseInputs())), 200)
}
