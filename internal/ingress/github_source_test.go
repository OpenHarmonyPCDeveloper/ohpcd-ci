package ingress

// GitHub 来源整条链（Go 版自己的，Python 版只认 AtomGit）：
//   - 投递地址 /webhook/github 与 /webhook/github/{密钥编号}：按 GitHub 的请求头读事件名与投递编号、验签看 X-Hub-Signature-256；
//   - 账本里这一行记着平台 github，引擎后面的每一步（解析、取 workflow、建 run、回写、重新运行）都按它走；
//   - 本地目录模式下两个平台的仓库都是本地目录，所以整条链不依赖外网就能走通；
//   - atomgit 模式下 GitHub 的仓库走 GitHub 的适配器（另一套接口），AtomGit 的适配器一个请求都不该收到；
//   - 管理端点上可选的 provider 参数：手动触发、取工作流文件、取源码包。

import (
	"bytes"
	"context"
	"crypto/sha1"
	"encoding/hex"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/OpenHarmonyPCDeveloper/ohpcd-runner/pkg/logx"
)

// githubPushBody：一条 GitHub push 载荷——仓库是 repo、头提交是 sha（其余字段照官方文档的形状）。
func githubPushBody(t *testing.T, repo, sha string) []byte {
	t.Helper()
	return jsonBytes(t, map[string]any{
		"ref": "refs/heads/main", "before": strings.Repeat("0", 40), "after": sha,
		"repository":  map[string]any{"full_name": repo, "default_branch": "main"},
		"pusher":      map[string]any{"login": "octocat"},
		"sender":      map[string]any{"login": "octocat"},
		"head_commit": map[string]any{"id": sha, "message": "Say hello to everyone\n\nAnd explain why\n"},
	})
}

// githubPRBody：一条 GitHub pull_request 载荷（action 给 opened / synchronize），头提交在仓库自己身上（不是 fork）。
func githubPRBody(t *testing.T, repo, action string, number int64, headSHA string) []byte {
	t.Helper()
	return jsonBytes(t, map[string]any{
		"action": action, "number": number,
		"pull_request": map[string]any{
			"number": number, "state": "open", "title": "Update the README",
			"user":       map[string]any{"login": "hubot"},
			"updated_at": updatedAt,
			"head": map[string]any{"ref": "patch-1", "sha": headSHA,
				"repo": map[string]any{"full_name": repo, "fork": false}},
			"base": map[string]any{"ref": "main", "sha": pushHead,
				"repo": map[string]any{"full_name": repo}},
		},
		"repository": map[string]any{"full_name": repo, "default_branch": "main"},
		"sender":     map[string]any{"login": "hubot"},
	})
}

// postGitHub：往 GitHub 的投递地址发一条按实例级密钥真实签名的投递。
func postGitHub(t *testing.T, rt *Runtime, path, event, delivery string, body []byte) *httptest.ResponseRecorder {
	t.Helper()
	return postGitHubSigned(t, rt, path, event, delivery, testSecret, body)
}

// postGitHubSigned：同上，按给定的密钥签名（每仓密钥的地址按那把密钥的值验签）。
func postGitHubSigned(t *testing.T, rt *Runtime, path, event, delivery, secret string, body []byte) *httptest.ResponseRecorder {
	t.Helper()
	req := httptest.NewRequest(http.MethodPost, path, bytes.NewReader(body))
	req.Header.Set(GitHubEventHeader, event)
	req.Header.Set(GitHubDeliveryHeader, delivery)
	req.Header.Set(HubSignatureHeader, Signature(secret, body))
	rec := httptest.NewRecorder()
	rt.handler.ServeHTTP(rec, req)
	return rec
}

// localRuntime：harness 上的接入层 HTTP 入口（本地目录模式）。
func localRuntime(t *testing.T, h *harness) *Runtime {
	t.Helper()
	rt := &Runtime{
		cfg: h.cfg, log: testLogger(t), red: logx.NewRedactor(),
		store: h.store, forge: h.forge, control: h.control, engine: h.engine,
	}
	rt.handler = rt.buildHandler()
	return rt
}

// contentFingerprint：发送方没带投递编号时，按内容指纹生成的编号里 sha1 那一段（见 acceptDelivery）。
func contentFingerprint(body []byte) string {
	sum := sha1.Sum(body)
	return hex.EncodeToString(sum[:])
}

func TestGitHubDeliveryRunsTheWholeChainInLocalMode(t *testing.T) {
	rt, h, _ := newKeyServer(t)

	// push：验签 → 落账本（带着平台）→ 后台建 run 时向控制面报 github
	body := githubPushBody(t, testRepo, pushHead)
	wantEqual(t, "push 的答复", postGitHub(t, rt, "/webhook/github", "push", "gh-1", body).Body.String(),
		`{"status":"accepted","delivery_id":"gh-1"}`)
	wantEqual(t, "同一条重发 = replay", postGitHub(t, rt, "/webhook/github", "push", "gh-1", body).Body.String(),
		`{"status":"replay","delivery_id":"gh-1"}`)
	row := mustDelivery(t, h, "gh-1")
	wantEqual(t, "投递的平台", row.Provider, SourceGitHub)
	wantEqual(t, "投递的来源", row.Source, SourceGitHub)
	wantEqual(t, "事件名 = X-GitHub-Event 的原值", row.EventHeader, "push")
	tick(t, h)
	row = wantState(t, h, "gh-1", "submitted")
	wantEqual(t, "处理后账本里的仓库名", row.Repo, testRepo)
	wantEqual(t, "处理后账本里的事件名", row.EventName, "push")
	wantEqual(t, "处理后账本里的头提交", deref(row.HeadSHA), pushHead)
	wantEqual(t, "处理后账本里的平台没变", row.Provider, SourceGitHub)
	call := h.control.created[0]
	wantEqual(t, "建 run 报的平台", call["provider"], SourceGitHub)
	wantEqual(t, "建 run 报的仓库", call["repo"], testRepo)
	wantEqual(t, "建 run 报的路径", call["path"], ciWorkflow)
	ev := eventOf(t, call)
	wantEqual(t, "事件名", ev["name"], "push")
	wantEqual(t, "头提交", ev["head_sha"], pushHead)
	wantEqual(t, "投递编号", ev["delivery_id"], "gh-1")
	wantEqual(t, "标题取头提交说明的第一行", ev["display_title"], "Say hello to everyone")
	wantEqual(t, "run 记的平台", mustRun(t, h, "run-1").Provider, SourceGitHub)

	// 重新运行这条投递：新投递、新 run，仍然是 GitHub 平台
	out, err := h.engine.Rerun(testCtx, "gh-1", rerunOptions{})
	wantNoError(t, "重新运行", err)
	wantEqual(t, "重新运行的投递记的平台", mustDelivery(t, h, out.DeliveryID).Provider, SourceGitHub)
	last := h.control.created[len(h.control.created)-1]
	wantEqual(t, "重新运行建 run 报的平台", last["provider"], SourceGitHub)
	// 账本里这个仓库最近一次投递在 GitHub 上：不带平台的手动触发也跟着走 GitHub
	provider, ok, err := h.store.RepoProvider(testRepo)
	wantNoError(t, "查仓库的平台", err)
	wantBool(t, "仓库出现过", ok, true)
	wantEqual(t, "仓库的平台", provider, SourceGitHub)

	// 合并请求：头提交记在 GitHub 这边；AtomGit 那边同一个 PR 号什么都没有
	pr := githubPRBody(t, testRepo, "opened", 2, prHead1)
	wantEqual(t, "pull_request 的答复", postGitHub(t, rt, "/webhook/github", "pull_request", "gh-2", pr).Body.String(),
		`{"status":"accepted","delivery_id":"gh-2"}`)
	tick(t, h)
	wantState(t, h, "gh-2", "submitted")
	head, err := h.store.PRHead(SourceGitHub, testRepo, 2)
	wantNoError(t, "读 GitHub 上这个 PR 的头提交", err)
	if head == nil {
		t.Fatal("GitHub 上这个 PR 的头提交没记")
	}
	wantEqual(t, "GitHub 上这个 PR 的头提交", *head, prHead1)
	other, err := h.store.PRHead(SourceAtomGit, testRepo, 2)
	wantNoError(t, "读 AtomGit 上同一个 PR 号的头提交", err)
	wantNilPtr(t, "AtomGit 上没有这个 PR", other)
	prRuns, err := h.store.OpenRunsForPR(SourceGitHub, testRepo, 2, "")
	wantNoError(t, "GitHub 上这个 PR 的 run", err)
	wantEqual(t, "GitHub 上这个 PR 的 run", runIDListOf(prRuns), []string{"run-3"})
	// 事件体与 AtomGit 的合并请求事件同一个形状：编号在 pull_number 里（PR 号在载荷的顶层，不在 object_attributes 里）
	ev = eventOf(t, h.control.created[len(h.control.created)-1])
	wantEqual(t, "事件名", ev["name"], "pull_request")
	wantEqual(t, "动作", ev["action"], "opened")
	wantBool(t, "不是 fork", ev["fork"], false)
	wantNumber(t, "PR 号", ev["pull_number"], 2)
	wantNumber(t, "原始载荷里的 PR 号", obj(obj(ev["raw"])["pull_request"])["number"], 2)

	// 回写：评论写在 GitHub 这个平台的 PR 上（本地目录模式下落在仓库目录的评论日志里）
	h.control.finish("run-3", "success")
	writebackDue(h)
	wantEqual(t, "回写收口", mustRun(t, h, "run-3").Writeback, "done")
	comments := prComments(t, h, 2)
	if len(comments) != 1 {
		t.Fatalf("PR 2 现在有 %d 条评论（要 1 条）", len(comments))
	}
	wantContains(t, "评论", pyStr(comments[0]["body"]), "✅ 全部通过")

	// 同一个 PR 换了头提交：还是 GitHub 这边的记录在变
	again := githubPRBody(t, testRepo, "synchronize", 2, prHead2)
	wantEqual(t, "synchronize 的答复", postGitHub(t, rt, "/webhook/github", "pull_request", "gh-3", again).Body.String(),
		`{"status":"accepted","delivery_id":"gh-3"}`)
	tick(t, h)
	wantState(t, h, "gh-3", "submitted")
	head, err = h.store.PRHead(SourceGitHub, testRepo, 2)
	wantNoError(t, "再读头提交", err)
	if head == nil {
		t.Fatal("头提交没读到")
	}
	wantEqual(t, "头提交换了", *head, prHead2)
	other, err = h.store.PRHead(SourceAtomGit, testRepo, 2)
	wantNoError(t, "再读 AtomGit 那边", err)
	wantNilPtr(t, "AtomGit 那边仍然没有", other)
}

func TestGitHubKeyedDeliveryNeedsAGitHubKey(t *testing.T) {
	rt, h, fk := newKeyServer(t)
	ghKey := activeKey(keyUUID(4), testRepo, testKeySecret)
	ghKey.Provider = SourceGitHub
	fk.keys[keyUUID(4)] = ghKey
	body := githubPushBody(t, testRepo, pushHead)

	// GitHub 的密钥用在 GitHub 的地址上：按这把密钥的值签名，验签通过，落下的投递记着 github
	rec := postGitHubSigned(t, rt, "/webhook/github/"+keyUUID(4), "push", "gh-keyed-1", testKeySecret, body)
	wantEqual(t, "答复", rec.Body.String(), `{"status":"accepted","delivery_id":"gh-keyed-1"}`)
	wantEqual(t, "投递的平台", mustDelivery(t, h, "gh-keyed-1").Provider, SourceGitHub)
	wantEqual(t, "控制面被问的次数", fk.askCount(), 1)

	// 同一把密钥放到 AtomGit 的地址上：不认（密钥是属于某个平台的）
	rec = postKeyed(t, rt, "/webhook/atomgit/"+keyUUID(4), keyRequest{body: body, event: "Push Hook",
		headers: map[string]string{SignatureHeader: Signature(testKeySecret, body)}})
	wantRefused(t, rec, http.StatusForbidden, "unknown webhook key")
	// AtomGit 的密钥放到 GitHub 的地址上：同样不认
	fk.keys[testKeyID] = activeKey(testKeyID, testRepo, testKeySecret)
	rec = postGitHub(t, rt, "/webhook/github/"+testKeyID, "push", "gh-keyed-2", body)
	wantRefused(t, rec, http.StatusForbidden, "unknown webhook key")

	// GitHub 的地址只认 X-Hub-Signature-256：拿 AtomGit 的签名头签的不算
	rec = postKeyed(t, rt, "/webhook/github/"+keyUUID(4), keyRequest{body: body,
		headers: map[string]string{SignatureHeader: Signature(testKeySecret, body), GitHubEventHeader: "push"}})
	wantRefused(t, rec, http.StatusForbidden, "invalid signature or token")

	// 没有投递编号：按内容指纹生成（前面带着平台）；同一条再发一次是 replay
	unsigned := keyRequest{body: body, headers: map[string]string{
		HubSignatureHeader: Signature(testKeySecret, body), GitHubEventHeader: "push"}}
	fingerprinted := `{"status":"accepted","delivery_id":"github-sha1-` + contentFingerprint(body) + `"}`
	wantEqual(t, "没带投递编号的答复", postKeyed(t, rt, "/webhook/github/"+keyUUID(4), unsigned).Body.String(), fingerprinted)
	wantEqual(t, "重发的答复", postKeyed(t, rt, "/webhook/github/"+keyUUID(4), unsigned).Body.String(),
		strings.Replace(fingerprinted, `"accepted"`, `"replay"`, 1))
	wantEqual(t, "账本里落下的投递条数", len(mustListDeliveries(t, h)), 2)
}

func mustListDeliveries(t *testing.T, h *harness) []*Delivery {
	t.Helper()
	rows, err := h.store.ListDeliveries(50)
	wantNoError(t, "读账本", err)
	return rows
}

func TestGitHubSourceCanBeSwitchedOff(t *testing.T) {
	// 本地目录模式下缺省两个来源都启用；配置里只开 atomgit 时 GitHub 的地址回 404，请求体都不读
	h := newHarness(t, map[string]string{"OHPCD_WEBHOOK_SOURCES": "atomgit"})
	rt := localRuntime(t, h)
	body := githubPushBody(t, testRepo, pushHead)
	wantRefused(t, postGitHub(t, rt, "/webhook/github", "push", "gh-off", body), http.StatusNotFound, "unknown webhook source")
	wantEqual(t, "账本里没有落下投递", len(mustListDeliveries(t, h)), 0)
	// 指明了一个没启用的平台：是调用方的参数不对（ValueError → 接口上 400）
	_, err := h.engine.DispatchFor(testCtx, SourceGitHub, testRepo, "main", "", newOD(), "manual", "")
	wantError(t, "手动触发指明没启用的平台", "ValueError", err)
	wantEqual(t, "报错", err.Error(), "没有启用 github 这个平台")
	_, err = h.engine.WorkflowFilesFor(testCtx, SourceGitHub, testRepo, "")
	wantError(t, "取工作流文件指明没启用的平台", "ValueError", err)

	// atomgit 模式、没配 GitHub 令牌：缺省只有 atomgit（GitHub 的接口不带令牌限流很紧，要显式打开）
	h = newHarness(t, map[string]string{"OHPCD_WEBHOOK_FORGE_MODE": "atomgit"})
	wantBool(t, "atomgit 模式缺省不开 GitHub", h.cfg.SourceEnabled(SourceGitHub), false)
	// 配了令牌就有；也可以用 SOURCES 显式指定
	h = newHarness(t, map[string]string{"OHPCD_WEBHOOK_FORGE_MODE": "atomgit", "OHPCD_WEBHOOK_GITHUB_TOKEN": githubTokenOK})
	wantBool(t, "配了令牌", h.cfg.SourceEnabled(SourceGitHub), true)
	h = newHarness(t, map[string]string{"OHPCD_WEBHOOK_FORGE_MODE": "atomgit", "OHPCD_WEBHOOK_SOURCES": "github"})
	wantBool(t, "只开 github", h.cfg.SourceEnabled(SourceGitHub), true)
	wantBool(t, "显式关掉 atomgit", h.cfg.SourceEnabled(SourceAtomGit), false)
}

// newGitHubModeRuntime：atomgit 模式、GitHub 来源启用——按 NewRuntime 的做法组装：AtomGit 与 GitHub 各一个适配器。
// 两个平台都是假接口（按顺序回放应答、记下请求），小库与假控制面是 harness 的。
func newGitHubModeRuntime(t *testing.T, atomReplies, ghReplies []func(http.ResponseWriter, *http.Request)) (*Runtime, *harness, *fakeForge, *fakeGitHub) {
	t.Helper()
	h := newHarness(t, nil)
	f := newFakeForge(t, atomReplies...)
	gh := newFakeGitHub(t, ghReplies...)
	cfg := *h.cfg
	cfg.ForgeMode = "atomgit"
	cfg.GitHubToken = githubTokenOK
	atom := f.client("tok-1")
	engine := NewEngine(&cfg, h.store, atom, h.control, testLogger(t))
	rt := &Runtime{
		cfg: &cfg, log: testLogger(t), red: logx.NewRedactor(),
		store: h.store, forge: atom, control: h.control, engine: engine,
	}
	rt.github = gh.forge(t, githubTokenOK)
	engine.github = rt.github
	rt.handler = rt.buildHandler()
	return rt, h, f, gh
}

func TestEachDeliveryGoesToItsOwnPlatformAdapter(t *testing.T) {
	rt, h, f, gh := newGitHubModeRuntime(t, atomFiles(pushHead), atomFiles(pushHead))
	const ctx = "/repos/ohpcd-demo/hello"

	// GitHub 的投递：取 workflow 文件走 GitHub 的接口（同一个路径，带 GitHub 的请求头）
	body := githubPushBody(t, testRepo, pushHead)
	wantEqual(t, "GitHub 投递的答复", postGitHub(t, rt, "/webhook/github", "push", "gh-1", body).Body.String(),
		`{"status":"accepted","delivery_id":"gh-1"}`)
	// 这个 Runtime 自己有一个引擎（两个平台各一个适配器）；h.engine 是 harness 那个（本地目录适配器），不是它
	rt.engine.ProcessDue(testCtx)
	wantState(t, h, "gh-1", "submitted")
	gh.wantRequests(t,
		"GET "+ctx+"/contents/.github/workflows?ref="+pushHead,
		"GET "+ctx+"/contents/.github/workflows/ci.yml?ref="+pushHead,
		"GET "+ctx+"/contents/.github/workflows/release.yml?ref="+pushHead)
	f.wantRequests(t, nil)
	wantEqual(t, "建 run 报的平台", h.control.created[0]["provider"], SourceGitHub)

	// 同名仓库的 AtomGit 投递：走 AtomGit 的地址，用的还是 AtomGit 的适配器；GitHub 的接口没有多收到请求
	atomBody := jsonBytes(t, fixture(t, "push"))
	rec := postKeyed(t, rt, "/webhook/atomgit", keyRequest{body: atomBody, event: "Push Hook", headers: map[string]string{
		SignatureHeader: Signature(testSecret, atomBody), "X-GitCode-Delivery": "ag-1"}})
	wantEqual(t, "AtomGit 投递的答复", rec.Body.String(), `{"status":"accepted","delivery_id":"ag-1"}`)
	rt.engine.ProcessDue(testCtx)
	wantState(t, h, "ag-1", "submitted")
	f.wantRequests(t, []string{
		"GET " + ctx + "/contents/.github/workflows?ref=" + pushHead,
		"GET " + ctx + "/contents/.github/workflows/ci.yml?ref=" + pushHead,
		"GET " + ctx + "/contents/.github/workflows/release.yml?ref=" + pushHead,
	})
	gh.wantRequests(t,
		"GET "+ctx+"/contents/.github/workflows?ref="+pushHead,
		"GET "+ctx+"/contents/.github/workflows/ci.yml?ref="+pushHead,
		"GET "+ctx+"/contents/.github/workflows/release.yml?ref="+pushHead)
	created := h.control.created[len(h.control.created)-1]
	wantEqual(t, "AtomGit 投递建 run 报的平台", created["provider"], SourceAtomGit)
	wantEqual(t, "两边的 run 各记各的平台", []string{mustRun(t, h, "run-1").Provider, mustRun(t, h, "run-2").Provider},
		[]string{SourceGitHub, SourceAtomGit})
}

func TestArchivePlatformComesFromTheCommitThatRanThere(t *testing.T) {
	rt, h, _ := newKeyServer(t)
	// 这个提交是在 GitHub 上跑的；之后同名仓库在 AtomGit 上又来了投递（账本里最近一条）
	insertDelivery(t, h.store, "gh-run", func(d *DeliveryInsert) {
		d.Repo, d.HeadSHA, d.Provider = testRepo, strp(pushHead), SourceGitHub
	})
	wantNoError(t, "落 GitHub 上的 run", h.store.UpsertRun(RunInsert{
		RunID: "r-gh", DeliveryID: "gh-run", Repo: testRepo, HeadSHA: strp(pushHead), Provider: SourceGitHub,
	}))
	insertDelivery(t, h.store, "ag-latest", func(d *DeliveryInsert) { d.Repo = testRepo })
	for _, c := range []struct{ given, sha, what, want string }{
		{"", pushHead, "这个提交在 GitHub 上跑过", SourceGitHub},
		{"", prHead1, "没跑过的提交退到仓库最近一次投递的平台", SourceAtomGit},
		{SourceAtomGit, pushHead, "显式给了平台", SourceAtomGit},
	} {
		provider, err := h.engine.providerForCommit(c.given, testRepo, c.sha)
		wantNoError(t, c.what, err)
		wantEqual(t, c.what, provider, c.want)
	}
	// HTTP 入口：不带 provider 取这个提交的源码包，走的是 GitHub 的适配器（这里换成一个只回一段标记的）
	rt.github = &stubForge{archive: func(_ context.Context, _, sha, _ string, _ int64) (*Archive, error) {
		return &Archive{Body: io.NopCloser(strings.NewReader("from-github")), Size: 12, SHA: sha, Cache: "disabled"}, nil
	}}
	rec := apiCall(t, rt, http.MethodGet, "/v1/repos/archive?repo="+testRepo+"&sha="+pushHead, adminHeader, nil)
	if rec.Code != http.StatusOK {
		t.Fatalf("取源码包 = %d %s", rec.Code, trunc(rec.Body.String(), 300))
	}
	wantEqual(t, "源码包来自 GitHub 的适配器", rec.Body.String(), "from-github")

	// 账本说这个提交在 GitHub 上跑过，可这个部署没启用 GitHub：不拿别的平台的适配器去取（那会取到另一个仓库）
	off := newHarness(t, map[string]string{"OHPCD_WEBHOOK_SOURCES": "atomgit"})
	insertDelivery(t, off.store, "gh-run", func(d *DeliveryInsert) {
		d.Repo, d.HeadSHA, d.Provider = testRepo, strp(pushHead), SourceGitHub
	})
	wantNoError(t, "落 GitHub 上的 run", off.store.UpsertRun(RunInsert{
		RunID: "r-gh", DeliveryID: "gh-run", Repo: testRepo, HeadSHA: strp(pushHead), Provider: SourceGitHub,
	}))
	archive := "/v1/repos/archive?repo=" + testRepo + "&sha=" + pushHead
	wantBody(t, "账本里的平台没启用", apiCall(t, localRuntime(t, off), http.MethodGet, archive, adminHeader, nil),
		http.StatusBadRequest, `{"detail":"没有启用 github 这个平台"}`)
}

func TestProviderParameterOnTheAdminEndpoints(t *testing.T) {
	rt, h := newTruthServer(t) // 本地目录模式
	call := func(body string) *httptest.ResponseRecorder {
		return apiCall(t, rt, http.MethodPost, "/v1/dispatch", jsonHeader, []byte(body))
	}
	problem := func(what string, rec *httptest.ResponseRecorder, status int, kind string, at []any) {
		t.Helper()
		if rec.Code != status {
			t.Fatalf("%s = %d %s（要 %d）", what, rec.Code, trunc(rec.Body.String(), 300), status)
		}
		detail := decodeMap(t, rec.Body.Bytes(), what+" 的应答")
		items, _ := detail["detail"].([]any)
		if len(items) != 1 {
			t.Fatalf("%s 的问题清单 = %s（要 1 条）", what, trunc(rec.Body.String(), 400))
		}
		first, _ := items[0].(map[string]any)
		wantEqual(t, what+" 的问题类型", first["type"], kind)
		wantJSON(t, what+" 的问题位置", first["loc"], at)
	}

	// 手动触发：指明 github——投递记着 github，建 run 报的也是 github
	rec := call(`{"repo":"` + testRepo + `","provider":"github","delivery_id":"disp-gh"}`)
	if rec.Code != http.StatusOK {
		t.Fatalf("指明 github 的手动触发 = %d %s", rec.Code, trunc(rec.Body.String(), 300))
	}
	out := decodeMap(t, rec.Body.Bytes(), "手动触发的应答")
	wantNumber(t, "建出的 run 数", out["created"], 1)
	wantEqual(t, "投递记的平台", mustDelivery(t, h, "disp-gh").Provider, SourceGitHub)
	wantEqual(t, "建 run 报的平台", h.control.created[0]["provider"], SourceGitHub)
	// 去空白、转小写；空白等于没给
	rec = call(`{"repo":"` + testRepo + `","provider":" GitHub ","delivery_id":"disp-gh-2"}`)
	if rec.Code != http.StatusOK {
		t.Fatalf("带空白的平台名 = %d %s", rec.Code, trunc(rec.Body.String(), 300))
	}
	wantEqual(t, "投递记的平台", mustDelivery(t, h, "disp-gh-2").Provider, SourceGitHub)
	rec = call(`{"repo":"` + testRepo + `","delivery_id":"disp-blank"}`)
	if rec.Code != http.StatusOK {
		t.Fatalf("平台名是空白 = %d %s", rec.Code, trunc(rec.Body.String(), 300))
	}
	// 这个仓库最近一次投递在 GitHub 上：没指明平台的手动触发跟着走 GitHub
	wantEqual(t, "投递记的平台", mustDelivery(t, h, "disp-blank").Provider, SourceGitHub)

	// 不合规的平台名：422（同其余字段一样一次报全，位置在 body.provider）
	problem("带空格的平台名", call(`{"repo":"`+testRepo+`","provider":"Git Hub"}`), http.StatusUnprocessableEntity,
		"string_pattern_mismatch", []any{"body", "provider"})
	problem("平台名不是字符串", call(`{"repo":"`+testRepo+`","provider":5}`), http.StatusUnprocessableEntity,
		"string_type", []any{"body", "provider"})
	problem("平台名是 null", call(`{"repo":"`+testRepo+`","provider":null}`), http.StatusUnprocessableEntity,
		"string_type", []any{"body", "provider"})
	// 合规但没有启用的平台：400
	wantBody(t, "没有启用的平台", call(`{"repo":"`+testRepo+`","provider":"gitlab"}`), http.StatusBadRequest,
		`{"detail":"没有启用 gitlab 这个平台"}`)
	wantEqual(t, "这些都没落下投递", len(mustListDeliveries(t, h)), 3)

	// 取工作流文件：provider 可选
	plain := apiCall(t, rt, http.MethodGet, "/v1/repos/workflows?repo="+testRepo, adminHeader, nil)
	withGitHub := apiCall(t, rt, http.MethodGet, "/v1/repos/workflows?repo="+testRepo+"&provider=github", adminHeader, nil)
	wantEqual(t, "带了 github 的结果与不带一样（本地目录模式下两个平台共用本地目录）", withGitHub.Body.String(), plain.Body.String())
	if plain.Code != http.StatusOK {
		t.Fatalf("取工作流文件 = %d %s", plain.Code, trunc(plain.Body.String(), 300))
	}
	problem("取工作流文件的平台名不合规",
		apiCall(t, rt, http.MethodGet, "/v1/repos/workflows?repo="+testRepo+"&provider=bad!", adminHeader, nil),
		http.StatusUnprocessableEntity, "string_pattern_mismatch", []any{"query", "provider"})
	wantBody(t, "取工作流文件指明没启用的平台",
		apiCall(t, rt, http.MethodGet, "/v1/repos/workflows?repo="+testRepo+"&provider=gitlab", adminHeader, nil),
		http.StatusBadRequest, `{"detail":"没有启用 gitlab 这个平台"}`)

	// 取源码包：同上（先鉴权）
	archive := "/v1/repos/archive?repo=" + testRepo + "&sha=" + pushHead
	wantBody(t, "取源码包指明没启用的平台", apiCall(t, rt, http.MethodGet, archive+"&provider=gitlab", adminHeader, nil),
		http.StatusBadRequest, `{"detail":"没有启用 gitlab 这个平台"}`)
	wantRefused(t, apiCall(t, rt, http.MethodGet, archive+"&provider=gitlab", nil, nil), http.StatusUnauthorized, "missing token")
	problem("取源码包的平台名不合规", apiCall(t, rt, http.MethodGet, archive+"&provider=bad!", adminHeader, nil),
		http.StatusUnprocessableEntity, "string_pattern_mismatch", []any{"query", "provider"})
}

// 账本里留着某个平台上的投递，而这个部署已经没有那个平台了（后来关掉了 GitHub 来源，或者令牌被拿掉了）：
// 处理到它时不拿另一个平台的适配器去列工作流——那是在另一个平台上读同名仓库。投递按失败结案，原因写明平台没启用。
func TestDeliveriesFromAPlatformThisDeploymentNoLongerHasFailWithoutTouchingAnotherPlatform(t *testing.T) {
	rt, h, atom, _ := newGitHubModeRuntime(t, nil, nil)
	insertDelivery(t, h.store, "gh-old", func(d *DeliveryInsert) {
		d.Source, d.EventHeader, d.EventName = SourceGitHub, "push", "push"
		d.Repo, d.HeadSHA, d.Provider = testRepo, strp(pushHead), SourceGitHub
		d.Payload = string(githubPushBody(t, testRepo, pushHead))
	})
	// 后来这个部署关掉了 GitHub 来源、也没有 GitHub 的适配器
	rt.cfg.Sources = []string{SourceAtomGit}
	rt.engine.github = nil
	rt.engine.ProcessDue(testCtx)
	row := wantState(t, h, "gh-old", "failed")
	wantReason(t, "结案原因", row.Reason, "platform_disabled: github")
	atom.wantRequests(t, nil) // 没有拿 AtomGit 的适配器去读 GitHub 上的仓库
	wantEqual(t, "没有建 run", len(h.control.created), 0)
}
