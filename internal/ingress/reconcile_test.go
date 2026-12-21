package ingress

// 漏事件对账（见 reconcile.go）。两层：引擎这一层用替身平台（要什么给什么）验规则；适配器那一层用真的
// AtomGitForge / GitHubForge 对着假接口验请求路径与应答字段的读法。

import (
	"context"
	"net/http"
	"net/http/httptest"
	"sort"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"
)

// ── 夹具 ─────────────────────────────────────────────────────

// reconPlatform：替身上的平台现状——分支头、打开着的合并请求、提交的说明。对账时适配器就回这些。
type reconPlatform struct {
	branches  []BranchHead
	pulls     []PullHead
	facts     map[string]*CommitFacts // 提交号 → 说明
	branchErr error                   // 设了：列分支时报它
	pullErr   error                   // 设了：列合并请求时报它
	asked     []string                // 对账问过哪些提交的说明
}

// enableReconcile：打开对账，并把替身的三个查询接到 reconPlatform 上。
func enableReconcile(t *testing.T, forge *stubForge) *reconPlatform {
	t.Helper()
	paceReconcileOff(t)
	p := &reconPlatform{facts: map[string]*CommitFacts{}}
	forge.branchHeads = func(context.Context, string) ([]BranchHead, error) { return p.branches, p.branchErr }
	forge.openPulls = func(context.Context, string) ([]PullHead, error) { return p.pulls, p.pullErr }
	forge.commitFacts = func(_ context.Context, _, sha string) (*CommitFacts, error) {
		p.asked = append(p.asked, sha)
		return p.facts[sha], nil
	}
	return p
}

// paceReconcileOff：关掉对账的节奏控制（仓库之间的停顿、单个仓库的退避）——这些测试连着调 ReconcileDue
// 看每一轮的结果。专门验节奏的测试不调它。
func paceReconcileOff(t *testing.T) {
	t.Helper()
	pause, backoff := reconcilePause, reconcileBackoff
	reconcilePause, reconcileBackoff = 0, false
	t.Cleanup(func() { reconcilePause, reconcileBackoff = pause, backoff })
}

// seenRepo：账本里出现过 testRepo（收到过一条 push、也处理过）。
func seenRepo(t *testing.T, h *harness) {
	t.Helper()
	feedFixture(t, h, "push", "push-1")
	tick(t, h)
}

// reconRows：对账补建的投递，按编号排序。
func reconRows(t *testing.T, h *harness) []*Delivery {
	t.Helper()
	rows, err := h.store.ListDeliveries(500)
	if err != nil {
		t.Fatalf("列投递: %v", err)
	}
	var out []*Delivery
	for _, row := range rows {
		if row.Source == reconcileSource {
			out = append(out, row)
		}
	}
	sort.Slice(out, func(i, j int) bool { return out[i].DeliveryID < out[j].DeliveryID })
	return out
}

func adminCall(t *testing.T, rt *Runtime, method, path string) *httptest.ResponseRecorder {
	t.Helper()
	req := httptest.NewRequest(method, path, nil)
	req.Header.Set("Authorization", "Bearer "+testToken)
	rec := httptest.NewRecorder()
	rt.handler.ServeHTTP(rec, req)
	return rec
}

var openPull = PullHead{Number: 27, Title: "Update the README", Author: "zhangsan", HeadSHA: prHead1,
	HeadRef: "patch-1", BaseRef: "main", UpdatedAt: updatedAt}

// ── 引擎这一层 ───────────────────────────────────────────────

func TestReconcileFirstRoundOnlyRecordsTheBaseline(t *testing.T) {
	h := newHarness(t, nil)
	seenRepo(t, h)
	p := enableReconcile(t, h.forge)
	// 平台上有两个分支：feature 是 webhook 从没提过的——打开对账之前推上去的，不算漏了
	p.branches = []BranchHead{{Name: "main", SHA: pushHead}, {Name: "feature", SHA: prHead1}}
	report := h.engine.ReconcileDue(testCtx)
	wantEqual(t, "对过账的仓库", report.Repos, 1)
	wantEqual(t, "记基线的仓库", report.Baselined, 1)
	wantEqual(t, "补建的 push", report.Pushes, 0)
	wantEqual(t, "补建的合并请求事件", report.Pulls, 0)
	if rows := reconRows(t, h); len(rows) != 0 {
		t.Fatalf("第一轮不该补建任何事件，补了 %d 条", len(rows))
	}
	// 平台没变：之后每一轮都不补
	report = h.engine.ReconcileDue(testCtx)
	wantEqual(t, "第二轮记基线的仓库", report.Baselined, 0)
	wantEqual(t, "第二轮补建的 push", report.Pushes, 0)
	wantEqual(t, "最近一轮的结果", h.engine.LastReconcile(), report)
}

func TestReconcileBackfillsAPushTheWebhookLost(t *testing.T) {
	h := newHarness(t, nil)
	seenRepo(t, h)
	p := enableReconcile(t, h.forge)
	p.branches = []BranchHead{{Name: "main", SHA: pushHead}}
	h.engine.ReconcileDue(testCtx)
	// main 前进了一个提交，这条 webhook 丢了
	p.branches = []BranchHead{{Name: "main", SHA: prHead1}}
	p.facts[prHead1] = &CommitFacts{Message: "Fix the build", Author: "zhangsan"}
	report := h.engine.ReconcileDue(testCtx)
	wantEqual(t, "补建的 push", report.Pushes, 1)
	wantEqual(t, "问过说明的提交", p.asked, []string{prHead1})
	rows := reconRows(t, h)
	if len(rows) != 1 {
		t.Fatalf("应当补建一条投递，补了 %d 条", len(rows))
	}
	did := rows[0].DeliveryID
	if !strings.HasPrefix(did, "recon-") {
		t.Fatalf("对账补建的投递编号 = %q", did)
	}
	wantEqual(t, "投递来自", mustDelivery(t, h, did).Source, reconcileSource)
	wantEqual(t, "投递的平台", mustDelivery(t, h, did).Provider, SourceAtomGit)

	// 补出来的投递走处理投递的那条路：按 push 事件建 run
	tick(t, h)
	wantState(t, h, did, "submitted")
	wantReason(t, did+".reason", mustDelivery(t, h, did).Reason, ciWorkflow+": #2 created; .github/workflows/release.yml: branches")
	ev := lastEvent(t, h)
	wantEqual(t, "name", ev["name"], EventPush)
	wantEqual(t, "ref", ev["ref"], "refs/heads/main")
	wantEqual(t, "head_sha", ev["head_sha"], prHead1)
	wantEqual(t, "display_title", ev["display_title"], "Fix the build")
	wantEqual(t, "actor", ev["actor"], "zhangsan")
	wantEqual(t, "delivery_id", ev["delivery_id"], did)
	raw, _ := ev["raw"].(map[string]any)
	wantJSON(t, "事件体里的来源标记", raw[reconcileMark], map[string]any{"provider": SourceAtomGit})

	// 同一个缺口不会再补
	report = h.engine.ReconcileDue(testCtx)
	wantEqual(t, "再对一轮补建的 push", report.Pushes, 0)
	if rows := reconRows(t, h); len(rows) != 1 {
		t.Fatalf("同一个缺口补了 %d 次", len(rows))
	}
	// 「重新运行」这条投递：事件还是当初的那一份，来源标记照旧带上
	// （假控制面每次建 run 的调用都记，包括按 on: 不触发的那一个工作流——所以按事件里的投递编号找）
	if _, err := h.engine.Rerun(testCtx, did, rerunOptions{Actor: "alice"}); err != nil {
		t.Fatalf("重新运行对账补建的投递: %v", err)
	}
	var again map[string]any
	for _, call := range h.control.created {
		if event, _ := call["event"].(map[string]any); event != nil && strings.HasSuffix(pyStr(event["delivery_id"]), ".rerun-1") {
			again = event
		}
	}
	if again == nil {
		t.Fatalf("重新运行没有到控制面：%s", pyRepr(h.control.created))
	}
	wantEqual(t, "重新运行的 ref", again["ref"], "refs/heads/main")
	wantEqual(t, "重新运行的 head_sha", again["head_sha"], prHead1)
	raw, _ = again["raw"].(map[string]any)
	wantJSON(t, "重新运行的事件体里的来源标记", raw[reconcileMark], map[string]any{"provider": SourceAtomGit})
}

func TestReconcileDoesNotBackfillACommitTheWebhookAlreadyCovered(t *testing.T) {
	h := newHarness(t, nil)
	seenRepo(t, h)
	p := enableReconcile(t, h.forge)
	p.branches = []BranchHead{{Name: "main", SHA: pushHead}}
	h.engine.ReconcileDue(testCtx)
	// 基线之后多了一个分支，指向 webhook 已经覆盖过的那个提交
	p.branches = append(p.branches, BranchHead{Name: "release/1.0", SHA: pushHead})
	report := h.engine.ReconcileDue(testCtx)
	wantEqual(t, "补建的 push", report.Pushes, 0)
	if rows := reconRows(t, h); len(rows) != 0 {
		t.Fatalf("同一个提交的 push 事件收到过，不该再补，补了 %d 条", len(rows))
	}
}

func TestReconcileBackfillsAMissedPullRequestUpdate(t *testing.T) {
	h := newHarness(t, nil)
	feedFixture(t, h, "merge_request_open", "mr-1")
	tick(t, h)
	p := enableReconcile(t, h.forge)
	p.branches = []BranchHead{{Name: "main", SHA: pushHead}}
	p.pulls = []PullHead{openPull}
	h.engine.ReconcileDue(testCtx)
	// 合并请求上推了新提交，这条 update 事件丢了
	p.pulls = []PullHead{{Number: 27, Title: openPull.Title, Author: "zhangsan", HeadSHA: prHead2,
		HeadRef: "patch-1", BaseRef: "main", UpdatedAt: "2026-12-08T10:00:00+08:00"}}
	report := h.engine.ReconcileDue(testCtx)
	wantEqual(t, "补建的合并请求事件", report.Pulls, 1)
	rows := reconRows(t, h)
	if len(rows) != 1 {
		t.Fatalf("应当补建一条投递，补了 %d 条", len(rows))
	}
	did := rows[0].DeliveryID
	wantEqual(t, "事件头", mustDelivery(t, h, did).EventHeader, reconcileHeaderPullAtomGit)
	tick(t, h)
	wantState(t, h, did, "submitted")
	ev := lastEvent(t, h)
	wantEqual(t, "action", ev["action"], "synchronize") // 不是 edited：账本里记的头提交是旧的那个
	wantEqual(t, "head_sha", ev["head_sha"], prHead2)
	wantEqual(t, "pull_number", ev["pull_number"], int64(27))
	raw, _ := ev["raw"].(map[string]any)
	wantJSON(t, "事件体里的来源标记", raw[reconcileMark], map[string]any{"provider": SourceAtomGit})
	wantEqual(t, "PR 头", prHead(t, h, 27), prHead2)
}

func TestReconcileBackfillsANewPullRequestAsOpened(t *testing.T) {
	h := newHarness(t, nil)
	seenRepo(t, h)
	p := enableReconcile(t, h.forge)
	p.branches = []BranchHead{{Name: "main", SHA: pushHead}}
	h.engine.ReconcileDue(testCtx)
	p.pulls = []PullHead{openPull} // 基线之后开的合并请求，opened 事件丢了
	report := h.engine.ReconcileDue(testCtx)
	wantEqual(t, "补建的合并请求事件", report.Pulls, 1)
	did := reconRows(t, h)[0].DeliveryID
	tick(t, h)
	wantState(t, h, did, "submitted")
	ev := lastEvent(t, h)
	wantEqual(t, "action", ev["action"], "opened")
	wantEqual(t, "head_sha", ev["head_sha"], prHead1)
	wantEqual(t, "display_title", ev["display_title"], openPull.Title)
	wantEqual(t, "actor", ev["actor"], "zhangsan")
	// fork 上的合并请求：头提交所在的仓库带在事件里（写权限按它判）
	wantEqual(t, "fork", ev["fork"], false)
}

func TestReconcileKeepsUpWithTheLedgerWhenTheWebhookWasMerelyLate(t *testing.T) {
	// 对账记着的现状落后于账本（webhook 到了、也处理了，对账还没轮到）：这是对齐现状，不是缺口
	h := newHarness(t, nil)
	p := enableReconcile(t, h.forge)
	p.branches = []BranchHead{{Name: "main", SHA: pushHead}}
	p.pulls = []PullHead{openPull}
	seenRepo(t, h)
	feedFixture(t, h, "merge_request_update", "mr-2") // 头提交 prHead2
	tick(t, h)
	h.engine.ReconcileDue(testCtx) // 基线（平台还报着旧的头提交）
	p.pulls = []PullHead{{Number: 27, Title: openPull.Title, Author: "zhangsan", HeadSHA: prHead2,
		HeadRef: "patch-1", BaseRef: "main", UpdatedAt: updatedAt}}
	report := h.engine.ReconcileDue(testCtx)
	wantEqual(t, "补建的合并请求事件", report.Pulls, 0)
	if rows := reconRows(t, h); len(rows) != 0 {
		t.Fatalf("账本里已经是这个头提交了，不该再补，补了 %d 条", len(rows))
	}
}

func TestReconcileSkipsARepoThePlatformCannotAnswerFor(t *testing.T) {
	h := newHarness(t, nil)
	seenRepo(t, h)
	p := enableReconcile(t, h.forge)
	p.branches = []BranchHead{{Name: "main", SHA: pushHead}}
	p.branchErr = &ForgeError{503, "GET /repos: 平台维护中"}
	report := h.engine.ReconcileDue(testCtx)
	wantEqual(t, "对过账的仓库", report.Repos, 1)
	wantEqual(t, "记基线的仓库", report.Baselined, 0)
	wantJSON(t, "没对成的仓库", report.Skipped, []string{"atomgit/" + testRepo})
	if baselined, err := h.store.ReconBaselined(SourceAtomGit, testRepo); err != nil || baselined {
		t.Fatalf("没对成的仓库不该记基线: baselined=%v err=%v", baselined, err)
	}
	// 平台恢复了：这一轮才记基线
	p.branchErr = nil
	report = h.engine.ReconcileDue(testCtx)
	wantEqual(t, "记基线的仓库", report.Baselined, 1)
	wantJSON(t, "没对成的仓库", report.Skipped, []string{})
	// 仓库没了（列不出分支）：同样跳过，也不动记着的现状
	p.branches = nil
	report = h.engine.ReconcileDue(testCtx)
	wantJSON(t, "仓库没了", report.Skipped, []string{"atomgit/" + testRepo})
	p.branches = []BranchHead{{Name: "main", SHA: prHead1}} // 回来时头提交变了：照旧补
	report = h.engine.ReconcileDue(testCtx)
	wantEqual(t, "补建的 push", report.Pushes, 1)
}

func TestReconcileStopsAtThePerRoundLimitAndContinuesNextRound(t *testing.T) {
	h := newHarness(t, nil)
	seenRepo(t, h)
	p := enableReconcile(t, h.forge)
	p.branches = []BranchHead{{Name: "main", SHA: pushHead}}
	h.cfg.ReconcileMaxSynth = 1
	h.engine.ReconcileDue(testCtx)
	// 两个分支各漏了一条 webhook
	p.branches = []BranchHead{{Name: "main", SHA: prHead1}, {Name: "feature", SHA: prHead2}}
	report := h.engine.ReconcileDue(testCtx)
	wantEqual(t, "这一轮补建的 push", report.Pushes, 1)
	report = h.engine.ReconcileDue(testCtx)
	wantEqual(t, "下一轮补建的 push", report.Pushes, 1)
	if rows := reconRows(t, h); len(rows) != 2 {
		t.Fatalf("两轮一共该补两条，补了 %d 条", len(rows))
	}
}

func TestReconcileIsOffWithoutTheSwitchOrWithALocalDirectoryForge(t *testing.T) {
	// 本地目录模式：目录里是哪一份就是哪一份，没有事件可漏——替身没有配对账用的查询也不算数
	h := newHarness(t, nil)
	seenRepo(t, h)
	h.cfg.ReconcileEnabled = true
	local := NewEngine(h.cfg, h.store, h.local, h.control, testLogger(t))
	wantBool(t, "本地目录适配器能不能对账", local.canReconcile(), false)
	report := local.ReconcileDue(testCtx)
	wantEqual(t, "对过账的仓库", report.Repos, 0)
	wantJSON(t, "跳过的仓库", report.Skipped, []string{})
	if rows := reconRows(t, h); len(rows) != 0 {
		t.Fatalf("本地目录模式不该补建，补了 %d 条", len(rows))
	}
	// 开关关着：平台能对账也不做
	p := enableReconcile(t, h.forge)
	p.branches = []BranchHead{{Name: "main", SHA: prHead1}}
	h.cfg.ReconcileEnabled = false
	wantBool(t, "开关关着", h.engine.canReconcile(), false)
	report = h.engine.ReconcileDue(testCtx)
	wantEqual(t, "对过账的仓库", report.Repos, 0)
}

func TestReconcileAsksEachPlatformForItsOwnRepos(t *testing.T) {
	h := newHarness(t, nil)
	rt := localRuntime(t, h)
	// 账本里两个平台上有同名仓库：各收到过一条 push
	seenRepo(t, h)
	postGitHub(t, rt, "/webhook/github", "push", "gh-1", githubPushBody(t, testRepo, pushHead))
	tick(t, h)
	atom := enableReconcile(t, h.forge) // 缺省的适配器：AtomGit 的仓库走它
	ghForge := &stubForge{Forge: h.local}
	github := enableReconcile(t, ghForge)
	h.engine.github = ghForge // GitHub 的仓库走 GitHub 的适配器
	atom.branches = []BranchHead{{Name: "main", SHA: pushHead}}
	github.branches = []BranchHead{{Name: "main", SHA: pushHead}}
	github.pulls = []PullHead{openPull}
	report := h.engine.ReconcileDue(testCtx)
	wantEqual(t, "对过账的仓库", report.Repos, 2)
	wantEqual(t, "记基线的仓库", report.Baselined, 2)
	// 之后两个仓库各漏一条：AtomGit 的 main 前进了，GitHub 上多了一个合并请求
	atom.branches = []BranchHead{{Name: "main", SHA: prHead1}}
	atom.facts[prHead1] = &CommitFacts{Message: "Fix the build", Author: "zhangsan"}
	github.pulls = append(github.pulls, PullHead{Number: 28, Title: "Add a guide", Author: "zhangsan", HeadSHA: prHead2,
		HeadRef: "docs", HeadRepo: "octocat/hello", BaseRef: "main", UpdatedAt: updatedAt})
	report = h.engine.ReconcileDue(testCtx)
	wantEqual(t, "补建的 push", report.Pushes, 1)
	wantEqual(t, "补建的合并请求事件", report.Pulls, 1)
	wantEqual(t, "问过说明的提交（只有补 push 才要）", atom.asked, []string{prHead1})
	tick(t, h)
	// GitHub 上补出来的事件按 GitHub 的 webhook 形状归一化，run 记在 GitHub 那个仓库上
	var ghEvent map[string]any
	for _, call := range h.control.created {
		if call["provider"] == SourceGitHub && call["repo"] == testRepo && pyStr(call["path"]) == ciWorkflow {
			ghEvent, _ = call["event"].(map[string]any)
		}
	}
	if ghEvent == nil {
		t.Fatal("GitHub 仓库上没有为新事件建 run")
	}
	wantEqual(t, "name", ghEvent["name"], EventPullRequest)
	wantEqual(t, "action", ghEvent["action"], "opened")
	wantEqual(t, "head_sha", ghEvent["head_sha"], prHead2)
	wantEqual(t, "pull_number", ghEvent["pull_number"], int64(28))
	raw, _ := ghEvent["raw"].(map[string]any)
	wantJSON(t, "来源标记", raw[reconcileMark], map[string]any{"provider": SourceGitHub})
	// fork 上的合并请求：头提交所在的仓库带在事件里，写权限按它查
	pr, _ := raw["pull_request"].(map[string]any)
	head, _ := pr["head"].(map[string]any)
	wantJSON(t, "头提交所在的仓库", head["repo"], map[string]any{"full_name": "octocat/hello"})
}

// ── 管理接口 ─────────────────────────────────────────────────

func TestReconcileEndpointsNeedTheAdminToken(t *testing.T) {
	h := newHarness(t, nil)
	rt := localRuntime(t, h)
	for _, method := range []string{http.MethodGet, http.MethodPost} {
		rec := httptest.NewRecorder()
		rt.handler.ServeHTTP(rec, httptest.NewRequest(method, "/v1/reconcile", nil))
		wantEqual(t, method+" 不带令牌", rec.Code, http.StatusUnauthorized)
	}
}

func TestReconcileEndpointsReportThatReconcileIsOffWhileSwitchedOff(t *testing.T) {
	h := newHarness(t, nil)
	h.cfg.ReconcileEnabled = false
	rt := localRuntime(t, h)
	seenRepo(t, h)
	wantBody(t, "GET /v1/reconcile", adminCall(t, rt, http.MethodGet, "/v1/reconcile"), http.StatusOK,
		`{"enabled":false,"interval_seconds":900.0,"last":null}`)
	wantBody(t, "POST /v1/reconcile", adminCall(t, rt, http.MethodPost, "/v1/reconcile"), http.StatusConflict,
		`{"detail":"reconcile disabled"}`)
}

func TestReconcileNowRunsARoundAtOnceAndReportsIt(t *testing.T) {
	h := newHarness(t, nil)
	seenRepo(t, h)
	p := enableReconcile(t, h.forge)
	p.branches = []BranchHead{{Name: "main", SHA: pushHead}}
	rt := localRuntime(t, h)
	rec := adminCall(t, rt, http.MethodPost, "/v1/reconcile")
	if rec.Code != http.StatusOK {
		t.Fatalf("POST /v1/reconcile = %d %s", rec.Code, rec.Body.String())
	}
	got := decodeMap(t, rec.Body.Bytes(), "这一轮的结果")
	wantJSON(t, "这一轮的结果", got, map[string]any{"at": got["at"], "repos": 1, "baselined": 1, "pushes": 0, "pulls": 0,
		"skipped": []any{}, "deferred": 0, "rate_limited": false})
	if _, ok := got["at"].(string); !ok {
		t.Fatalf("结果里没有这一轮开始的时刻: %s", rec.Body.String())
	}
	// GET 给的就是刚才那一轮
	status := decodeMap(t, adminCall(t, rt, http.MethodGet, "/v1/reconcile").Body.Bytes(), "对账状态")
	wantBool(t, "enabled", status["enabled"], true)
	wantNumber(t, "interval_seconds", status["interval_seconds"], 900)
	wantJSON(t, "last", status["last"], got)
}

func TestReconcileNowDoesNotQueueBehindARunningRound(t *testing.T) {
	h := newHarness(t, nil)
	seenRepo(t, h)
	p := enableReconcile(t, h.forge)
	rt := localRuntime(t, h)
	entered, release := make(chan struct{}), make(chan struct{})
	var once sync.Once
	h.forge.branchHeads = func(context.Context, string) ([]BranchHead, error) {
		once.Do(func() { close(entered) })
		<-release
		return p.branches, nil
	}
	done := make(chan *ReconcileReport, 1)
	go func() { done <- h.engine.ReconcileDue(testCtx) }()
	<-entered
	// 后台循环正对着一轮：接口不等它
	rec := adminCall(t, rt, http.MethodPost, "/v1/reconcile")
	wantBody(t, "进行中时 POST", rec, http.StatusConflict, `{"detail":"reconcile already running"}`)
	// 查状态不用等
	wantBody(t, "进行中时 GET", adminCall(t, rt, http.MethodGet, "/v1/reconcile"), http.StatusOK,
		`{"enabled":true,"interval_seconds":900.0,"last":null}`)
	close(release)
	select {
	case <-done:
	case <-time.After(10 * time.Second):
		t.Fatal("对账那一轮没有结束")
	}
	// 上一轮刚结束：一分钟之内不再连着打平台接口（这一轮是后台循环对的，也算）
	rec = adminCall(t, rt, http.MethodPost, "/v1/reconcile")
	wantBody(t, "刚对过一轮时 POST", rec, http.StatusTooManyRequests, `{"detail":"reconcile ran just now"}`)
	// 过了一分钟：能再对一轮
	clock := freezeClock(t, wallClock())
	*clock = clock.Add(2 * time.Minute)
	rec = adminCall(t, rt, http.MethodPost, "/v1/reconcile")
	wantEqual(t, "隔了一分钟再 POST", rec.Code, http.StatusOK)
}

// ── 节奏：单个仓库的退避、平台限流、连续出错 ─────────────────────

// ledgerRepo：账本里再放一个仓库（对账按账本里出现过的仓库去查平台）。
func ledgerRepo(t *testing.T, h *harness, id, repo string) {
	t.Helper()
	inserted, err := h.store.InsertDelivery(DeliveryInsert{DeliveryID: id, Source: SourceAtomGit, EventHeader: "push",
		Repo: repo, Payload: "{}", Provider: SourceAtomGit})
	wantNoError(t, "往账本里放 "+repo, err)
	wantBool(t, "放进去 "+repo, inserted, true)
}

// 一个仓库连续对不成（平台出错、仓库在平台上没了）：隔一个对账间隔再试，之后每次翻倍，最长 6 小时；对成了就清掉。
func TestReconcileBacksOffARepoThePlatformKeepsFailingFor(t *testing.T) {
	clock := freezeClock(t, time.Date(2026, 12, 8, 9, 0, 0, 0, time.UTC))
	h := newHarness(t, nil)
	seenRepo(t, h)
	p := enableReconcile(t, h.forge) // 它关掉了退避；这个测试要验退避，打开
	reconcileBackoff = true
	asked := 0
	failing := func(context.Context, string) ([]BranchHead, error) {
		asked++
		return nil, &ForgeError{503, "GET /repos: 平台维护中"}
	}
	h.forge.branchHeads = failing
	interval := time.Duration(h.cfg.ReconcileSeconds * float64(time.Second))
	report := h.engine.ReconcileDue(testCtx)
	wantEqual(t, "没对成的仓库", report.Skipped, []string{"atomgit/" + testRepo})
	wantEqual(t, "问平台", asked, 1)

	// 平台还没好：隔一个对账间隔之内不再去问它，算进「退避中」
	report = h.engine.ReconcileDue(testCtx)
	wantEqual(t, "退避中没有再试的仓库数", report.Deferred, 1)
	wantEqual(t, "这一轮没有问平台", asked, 1)

	// 过了一个对账间隔：再试一次；又不成，下一次要等两个间隔
	*clock = clock.Add(interval + time.Second)
	h.engine.ReconcileDue(testCtx)
	wantEqual(t, "隔一个间隔后再试", asked, 2)
	*clock = clock.Add(interval + time.Second)
	h.engine.ReconcileDue(testCtx)
	wantEqual(t, "第二次失败后要等两个间隔，这时还不试", asked, 2)
	*clock = clock.Add(interval + time.Second)
	h.engine.ReconcileDue(testCtx)
	wantEqual(t, "两个间隔之后再试", asked, 3)

	// 平台恢复：对成了，退避清掉，下一轮照常
	h.forge.branchHeads = func(context.Context, string) ([]BranchHead, error) {
		asked++
		return []BranchHead{{Name: "main", SHA: pushHead}}, nil
	}
	*clock = clock.Add(4*interval + time.Second) // 第三次失败后要等四个间隔
	report = h.engine.ReconcileDue(testCtx)
	wantEqual(t, "恢复之后记下基线", report.Baselined, 1)
	wantEqual(t, "恢复之后没有退避中的仓库", report.Deferred, 0)
	h.engine.ReconcileDue(testCtx)
	wantEqual(t, "退避已清：下一轮照常", asked, 5)
	_ = p
}

// 平台回 429：这一轮立刻停，在它说的时间之内（Retry-After）不再对账、不再打平台接口。
func TestReconcileStopsTheRoundWhenThePlatformSaysToSlowDown(t *testing.T) {
	clock := freezeClock(t, time.Date(2026, 12, 8, 9, 0, 0, 0, time.UTC))
	h := newHarness(t, nil)
	seenRepo(t, h)
	ledgerRepo(t, h, "other-1", "ohpcd-demo/other")
	enableReconcile(t, h.forge)
	asked := map[string]int{}
	limited := true
	h.forge.branchHeads = func(_ context.Context, repo string) ([]BranchHead, error) {
		asked[repo]++
		if repo == testRepo && limited {
			return nil, &rateLimited{&ForgeError{http.StatusTooManyRequests, "GET /repos"}, "120"}
		}
		return []BranchHead{{Name: "main", SHA: pushHead}}, nil
	}
	report := h.engine.ReconcileDue(testCtx)
	wantBool(t, "平台限流", report.RateLimited, true)
	wantEqual(t, "限流之后这一轮不再往下打", asked["ohpcd-demo/other"], 0)
	wantEqual(t, "没对成的仓库", report.Skipped, []string{"atomgit/" + testRepo})

	// 它说的 120 秒之内：不对账，也不打平台接口
	*clock = clock.Add(119 * time.Second)
	report = h.engine.ReconcileDue(testCtx)
	wantBool(t, "等待期间", report.RateLimited, true)
	wantEqual(t, "等待期间没有打平台接口", asked[testRepo], 1)

	// 过了它说的时间：接着对。限流不算这个仓库对不成，不留下退避
	limited = false
	*clock = clock.Add(2 * time.Second)
	report = h.engine.ReconcileDue(testCtx)
	wantBool(t, "过了等待期", report.RateLimited, false)
	wantEqual(t, "接着对另一个仓库", asked["ohpcd-demo/other"], 1)
	wantEqual(t, "这一轮两个仓库都记下基线", report.Baselined, 2)
}

// 平台回 429 却没说等多久：15 分钟之内不再对账。
func TestReconcileRateLimitWithoutRetryAfterWaitsFifteenMinutes(t *testing.T) {
	clock := freezeClock(t, time.Date(2026, 12, 8, 9, 0, 0, 0, time.UTC))
	h := newHarness(t, nil)
	seenRepo(t, h)
	p := enableReconcile(t, h.forge)
	p.branchErr = &ForgeError{http.StatusTooManyRequests, "GET /repos"}
	wantBool(t, "限流", h.engine.ReconcileDue(testCtx).RateLimited, true)
	p.branchErr = nil
	p.branches = []BranchHead{{Name: "main", SHA: pushHead}}
	*clock = clock.Add(14 * time.Minute)
	wantBool(t, "14 分钟时还在等", h.engine.ReconcileDue(testCtx).RateLimited, true)
	*clock = clock.Add(2 * time.Minute)
	wantEqual(t, "16 分钟后接着对", h.engine.ReconcileDue(testCtx).Baselined, 1)
}

// 一轮里连续三个仓库都是平台出错：当平台整体不可用，这一轮到此为止，后面的仓库下一轮再说。
func TestReconcileStopsTheRoundAfterSeveralPlatformFailuresInARow(t *testing.T) {
	h := newHarness(t, nil)
	seenRepo(t, h)
	for i, repo := range []string{"ohpcd-demo/a", "ohpcd-demo/b", "ohpcd-demo/c", "ohpcd-demo/d"} {
		ledgerRepo(t, h, "lead-"+strconv.Itoa(i), repo)
	}
	enableReconcile(t, h.forge)
	asked := 0
	h.forge.branchHeads = func(context.Context, string) ([]BranchHead, error) {
		asked++
		return nil, &ForgeError{503, "GET /repos: 平台维护中"}
	}
	report := h.engine.ReconcileDue(testCtx)
	wantEqual(t, "连续三个出错就停，不再问第四个", asked, 3)
	wantEqual(t, "没对成的仓库", report.Skipped, []string{"atomgit/ohpcd-demo/a", "atomgit/ohpcd-demo/b", "atomgit/ohpcd-demo/c"})
}

// 补建要用的那个编号已经被别的投递占着（早先落下的行）：换一个带序号的编号落进去，这一条缺口不丢。
func TestReconcileBackfillsEvenWhenItsDeliveryIDWasAlreadyTaken(t *testing.T) {
	h := newHarness(t, nil)
	seenRepo(t, h)
	p := enableReconcile(t, h.forge)
	p.branches = []BranchHead{{Name: "main", SHA: pushHead}}
	h.engine.ReconcileDue(testCtx)
	p.branches = []BranchHead{{Name: "main", SHA: prHead1}}
	p.facts[prHead1] = &CommitFacts{Message: "Fix the build", Author: "zhangsan"}
	taken := reconcileID(SourceAtomGit, reconcileKindBranch, testRepo, "refs/heads/main", prHead1)
	ledgerRepo(t, h, taken, testRepo)
	report := h.engine.ReconcileDue(testCtx)
	wantEqual(t, "补建的 push", report.Pushes, 1)
	rows := reconRows(t, h)
	if len(rows) != 1 || rows[0].DeliveryID != taken+"-2" {
		t.Fatalf("补建的投递 = %d 行（要 1 行，编号 %q）", len(rows), taken+"-2")
	}
}

// ── 适配器这一层：请求路径与应答字段 ───────────────────────────

func TestReconcileReadsEachPlatformInItsOwnShape(t *testing.T) {
	paceReconcileOff(t)
	const ctx = "/repos/ohpcd-demo/hello"
	atomPull := map[string]any{ // GitLab 风格（AtomGit 的合并请求在文档里是这一种）
		"iid": 27, "title": "Update the README", "author": map[string]any{"username": "zhangsan"},
		"last_commit": map[string]any{"id": prHead1}, "source_branch": "patch-1", "target_branch": "main",
		"updated_at": updatedAt,
	}
	ghPull := map[string]any{ // GitHub REST 的形状
		"number": 27, "title": "Update the README", "user": map[string]any{"login": "zhangsan"},
		"head": map[string]any{"sha": prHead1, "ref": "patch-1", "repo": map[string]any{"full_name": testRepo}},
		"base": map[string]any{"ref": "main"}, "updated_at": updatedAt,
	}
	heads := func(sha string) func(http.ResponseWriter, *http.Request) {
		return replyJSON(200, []map[string]any{{"name": "main", "commit": map[string]any{"sha": sha}}})
	}
	atomReplies := append(atomFiles(pushHead),
		heads(pushHead), replyJSON(200, []any{atomPull}), // 第一轮：记现状
		heads(prHead1), replyJSON(200, []any{atomPull}), // 第二轮：main 前进了
		replyJSON(200, map[string]any{ // → 问这个提交的说明（GitLab 风格：说明在顶层，作者在 author.username）
			"message": "Fix the build\n\nAnd explain why", "author": map[string]any{"username": "zhangsan"}}),
	)
	ghReplies := append(atomFiles(pushHead),
		heads(pushHead), replyJSON(200, []any{ghPull}),
		heads(pushHead), replyJSON(200, []any{ghPull, map[string]any{ // 第二轮：多了一个 fork 上的合并请求
			"number": 28, "title": "Add a guide", "user": map[string]any{"login": "hubot"},
			"head": map[string]any{"sha": prHead2, "ref": "docs", "repo": map[string]any{"full_name": "octocat/hello"}},
			"base": map[string]any{"ref": "main"}, "updated_at": updatedAt}}),
	)
	rt, _, f, gh := newGitHubModeRuntime(t, atomReplies, ghReplies)

	// 两个平台上同名仓库各收到过一条 push（账本里才有这两个仓库）
	postGitHub(t, rt, "/webhook/github", "push", "gh-1", githubPushBody(t, testRepo, pushHead))
	atomBody := jsonBytes(t, fixture(t, "push"))
	postKeyed(t, rt, "/webhook/atomgit", keyRequest{body: atomBody, event: "Push Hook", headers: map[string]string{
		SignatureHeader: Signature(testSecret, atomBody), "X-GitCode-Delivery": "ag-1"}})
	rt.engine.ProcessDue(testCtx)

	rt.engine.ReconcileDue(testCtx)
	rt.engine.ReconcileDue(testCtx)
	gh.wantRequests(t,
		"GET "+ctx+"/contents/.github/workflows?ref="+pushHead,
		"GET "+ctx+"/contents/.github/workflows/ci.yml?ref="+pushHead,
		"GET "+ctx+"/contents/.github/workflows/release.yml?ref="+pushHead,
		"GET "+ctx+"/branches?per_page=100",
		"GET "+ctx+"/pulls?per_page=100&state=open",
		"GET "+ctx+"/branches?per_page=100",
		"GET "+ctx+"/pulls?per_page=100&state=open",
	)
	f.wantRequests(t, []string{
		"GET " + ctx + "/contents/.github/workflows?ref=" + pushHead,
		"GET " + ctx + "/contents/.github/workflows/ci.yml?ref=" + pushHead,
		"GET " + ctx + "/contents/.github/workflows/release.yml?ref=" + pushHead,
		"GET " + ctx + "/branches?per_page=100",
		"GET " + ctx + "/pulls?per_page=100&state=open",
		"GET " + ctx + "/branches?per_page=100",
		"GET " + ctx + "/pulls?per_page=100&state=open",
		"GET " + ctx + "/commits/" + prHead1, // 只有发现缺口的那个仓库多问这一次
	})
	report := rt.engine.LastReconcile()
	wantEqual(t, "补建的 push", report.Pushes, 1)
	wantEqual(t, "补建的合并请求事件", report.Pulls, 1)

	// 落进账本的载荷按各自平台的 webhook 形状拼出来
	rows, err := rt.store.ListDeliveries(500)
	if err != nil {
		t.Fatalf("列投递: %v", err)
	}
	var atomPush, ghPullEvent map[string]any
	for _, row := range rows {
		if row.Source != reconcileSource {
			continue
		}
		full, err := rt.store.GetDelivery(row.DeliveryID)
		if err != nil {
			t.Fatalf("取投递 %s: %v", row.DeliveryID, err)
		}
		payload := decodeMap(t, []byte(full.Payload), "补建事件的载荷")
		if full.Provider == SourceGitHub {
			ghPullEvent = payload
		} else {
			atomPush = payload
		}
	}
	wantJSON(t, "AtomGit 的 push 载荷", atomPush, map[string]any{
		"ref": "refs/heads/main", "before": pushHead, "after": prHead1, "user": map[string]any{"login": "zhangsan"},
		"project": map[string]any{"path_with_namespace": testRepo}, "commits": []any{},
		"message": "Fix the build", // 只取说明的第一行当标题（与 GitHub 的取法一致）
	})
	pr := obj(obj(ghPullEvent["pull_request"])["head"])
	wantJSON(t, "GitHub 合并请求事件的 action", ghPullEvent["action"], "opened")
	wantJSON(t, "GitHub 合并请求事件的编号", ghPullEvent["number"], 28)
	wantEqual(t, "头提交", pr["sha"], prHead2)
	wantEqual(t, "头提交所在的仓库（fork）", obj(pr["repo"])["full_name"], "octocat/hello")
	wantEqual(t, "事件的时刻", obj(ghPullEvent["pull_request"])["updated_at"], updatedAt)
}

func TestReconcileConfigDefaultsAndLimits(t *testing.T) {
	cfg := loadConfigOK(t, nil)
	wantBool(t, "reconcile_enabled 缺省", cfg.ReconcileEnabled, true)
	wantEqual(t, "reconcile_seconds 缺省", cfg.ReconcileSeconds, 900.0)
	wantEqual(t, "reconcile_max_synth 缺省", cfg.ReconcileMaxSynth, 50)
	wantEqual(t, "一轮补建上限没经配置时", (&Config{}).maxSynth(), 50)
	wantEqual(t, "一轮补建上限配了 0", (&Config{ReconcileMaxSynth: 3}).maxSynth(), 3)
	cfg = loadConfigOK(t, map[string]string{"OHPCD_WEBHOOK_RECONCILE_ENABLED": "off", "OHPCD_WEBHOOK_RECONCILE_SECONDS": " 3600 ",
		"OHPCD_WEBHOOK_RECONCILE_MAX_SYNTH": "5"})
	wantBool(t, "reconcile_enabled=off", cfg.ReconcileEnabled, false)
	wantEqual(t, "reconcile_seconds（带空白）", cfg.ReconcileSeconds, 3600.0)
	wantEqual(t, "reconcile_max_synth", cfg.ReconcileMaxSynth, 5)
	for _, c := range []struct{ name, value, want string }{
		{"OHPCD_WEBHOOK_RECONCILE_SECONDS", "59", "reconcile_seconds 不能小于 60"},
		{"OHPCD_WEBHOOK_RECONCILE_SECONDS", "soon", "reconcile_seconds 要是数字"},
		{"OHPCD_WEBHOOK_RECONCILE_MAX_SYNTH", "0", "reconcile_max_synth 不能小于 1"},
		{"OHPCD_WEBHOOK_RECONCILE_MAX_SYNTH", "501", "reconcile_max_synth 不能大于 500"},
		{"OHPCD_WEBHOOK_RECONCILE_ENABLED", "maybe", "reconcile_enabled 只能是 true / false"},
	} {
		wantContains(t, c.name+"="+c.value, loadConfigErr(t, map[string]string{c.name: c.value}).Error(), c.want)
	}
}
