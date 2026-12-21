package ingress

// 按提交合并的评论：归属键、总览行、每个 workflow 取最近一次、整组等级、
// 内容不变不发请求、新提交另起一条而旧提交那条收尾、旧版单构建评论的收尾、账本旧行的兼容。
// 托管平台是本地目录（LocalForge），控制面是假的，同 engine_test.go。

import (
	"context"
	"encoding/json"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"sync"
	"testing"
)

const extraWorkflow = ".github/workflows/zz-extra.yml"

// addWorkflow：往本地仓库副本里再放一个 workflow 文件——假控制面对它按 ci.yml 的 on: 判（合并请求事件触发），
// 这样一个合并请求事件会建出两个 run。
func addWorkflow(t *testing.T, h *harness, name string) {
	t.Helper()
	path := filepath.Join(h.cfg.LocalRoot, filepath.FromSlash(testRepo), filepath.FromSlash(".github/workflows/"+name))
	if err := os.WriteFile(path, []byte("name: extra\non: [push, pull_request]\njobs: {}\n"), 0o644); err != nil {
		t.Fatalf("写 workflow %s: %v", name, err)
	}
}

// countLists：数接入层向托管平台列了多少次评论（LocalForge 的评论日志只记发与改，列不记）。
func countLists(h *harness) *int {
	n := 0
	inner := h.forge.Forge
	h.forge.listPRComments = func(ctx context.Context, repo string, number int64) ([]map[string]any, error) {
		n++
		return inner.ListPRComments(ctx, repo, number)
	}
	return &n
}

// eventsFor：评论日志里针对某一条评论的事件（post / patch），按先后。
func eventsFor(t *testing.T, h *harness, id int64) []map[string]any {
	t.Helper()
	var out []map[string]any
	for _, ev := range commentEvents(t, h) {
		if got, ok := evInt(ev, "id"); ok && got == id {
			out = append(out, ev)
		}
	}
	return out
}

// platformComments：直接问本地托管平台要某个 PR 当前的评论——不经接入层那层适配器（数接入层列了几次评论时，
// 测试自己查评论的那几次不掺进去）。
func platformComments(t *testing.T, h *harness, number int64) []map[string]any {
	t.Helper()
	comments, err := h.local.ListPRComments(testCtx, testRepo, number)
	wantNoError(t, "取 PR 评论", err)
	return comments
}

// commentByID：某个 PR 上指定 id 的那条评论的正文；没有 → 空串。
func commentByID(t *testing.T, h *harness, number, id int64) string {
	t.Helper()
	for _, c := range platformComments(t, h, number) {
		if got, ok := evInt(c, "id"); ok && got == id {
			return pyStr(c["body"])
		}
	}
	return ""
}

// groupBody：某个 PR 上「这个提交的那条评论」的正文（带这个提交的 marker 的那条）；没有 → 空串。
func groupBody(t *testing.T, h *harness, number int64, headSHA string) string {
	t.Helper()
	marker := CommitMarker(number, headSHA)
	for _, c := range platformComments(t, h, number) {
		if body, _ := c["body"].(string); strings.Contains(body, marker) {
			return body
		}
	}
	return ""
}

// cr：一份最小的 run 状态（控制面 GET /v1/runs/{id} 的形状里渲染评论用得到的那几项）。
func cr(workflow, runID string, number int64, status string, conclusion any) map[string]any {
	return map[string]any{
		"workflow_path": workflow, "run_id": runID, "run_number": number, "status": status, "conclusion": conclusion,
	}
}

// ── 归属键与取数 ───────────────────────────────────────────────

func TestCommitMarkerIsOnePerCommit(t *testing.T) {
	wantEqual(t, "marker(27, 提交)", CommitMarker(27, prHead1), "<!-- CI-BOT:pr-27-"+prHead1+" -->")
	// 与旧版接入层（按构建编号）、旧网关（按 buildid / 降级标记）的标记都不一样，谁也不会认错谁的评论
	for _, other := range []string{
		MarkerFor(27, i64p(1)), "<!-- CI-BOT:pr-27-b12345 -->", "<!-- CI-BOT:pr-27-pending-0123abcd -->",
		CommitMarker(28, prHead1), CommitMarker(27, prHead2),
	} {
		if strings.Contains(CommitMarker(27, prHead1), other) || strings.Contains(other, CommitMarker(27, prHead1)) {
			t.Fatalf("marker %q 与 %q 有包含关系", CommitMarker(27, prHead1), other)
		}
	}
	// 账本里没记提交号的 run：分不出是哪个提交的，同一个合并请求的归到同一条里
	wantEqual(t, "marker(27, 没有提交号)", CommitMarker(27, ""), "<!-- CI-BOT:pr-27-unknown -->")
}

func TestRunsForCommitGroupsRunsByPullRequestAndHeadSHA(t *testing.T) {
	h := newHarness(t, nil)
	ins := func(did string, pr *int64, head *string) {
		t.Helper()
		inserted, err := h.store.InsertDelivery(DeliveryInsert{
			DeliveryID: did, Source: "atomgit", EventHeader: "Merge Request Hook", Repo: testRepo,
			EventName: "pull_request", HeadSHA: head, PRNumber: pr, Payload: "{}",
		})
		wantNoError(t, "落投递 "+did, err)
		wantEqual(t, "落投递 "+did, inserted, true)
	}
	run := func(rid, did, workflow string, number *int64, pr *int64, head *string) {
		t.Helper()
		wantNoError(t, "落 run "+rid, h.store.UpsertRun(RunInsert{
			RunID: rid, DeliveryID: did, Repo: testRepo, WorkflowPath: workflow, RunNumber: number,
			PRNumber: pr, HeadSHA: head, EventName: strp("pull_request"),
		}))
	}
	ins("d-open", i64p(27), strp(prHead1))
	ins("d-rebuild", i64p(27), nil) // /rebuild 建的投递：投递这一行没记提交号，run 那一行记了
	ins("d-other-pr", i64p(28), strp(prHead1))
	ins("d-new-head", i64p(27), strp(prHead2))

	run("r1", "d-open", ciWorkflow, i64p(1), i64p(27), strp(prHead1))
	run("r2", "d-rebuild", ciWorkflow, i64p(2), i64p(27), strp(prHead1))
	// 账本里的旧行：run 这一行没记提交号 / PR 号，退回去看它所属的那条投递
	run("r3", "d-open", ciWorkflow, i64p(3), nil, nil)
	run("r4", "d-other-pr", ciWorkflow, i64p(4), i64p(28), strp(prHead1))
	run("r5", "d-new-head", ciWorkflow, i64p(5), i64p(27), strp(prHead2))

	ids := func(rows []*Run) string {
		out := make([]string, 0, len(rows))
		for _, r := range rows {
			out = append(out, r.RunID)
		}
		return strings.Join(out, ",")
	}
	rows, err := h.store.RunsForCommit(SourceAtomGit, testRepo, 27, prHead1)
	wantNoError(t, "按提交取 run", err)
	wantEqual(t, "提交 1 上的 run（按建立顺序）", ids(rows), "r1,r2,r3")
	rows, err = h.store.RunsForCommit(SourceAtomGit, testRepo, 27, prHead2)
	wantNoError(t, "按提交取 run", err)
	wantEqual(t, "提交 2 上的 run", ids(rows), "r5")
	rows, err = h.store.RunsForCommit(SourceAtomGit, testRepo, 28, prHead1)
	wantNoError(t, "按提交取 run", err)
	wantEqual(t, "另一个合并请求上同一个提交的 run", ids(rows), "r4")
	rows, err = h.store.RunsForCommit(SourceAtomGit, "other/repo", 27, prHead1)
	wantNoError(t, "按提交取 run", err)
	wantEqual(t, "别的仓库", len(rows), 0)
}

func TestRunsForCommitIgnoresTheCaseOfTheRepoName(t *testing.T) {
	// 控制面存仓库名统一小写；账本这边是事件里带来的写法，同一个仓库的写法可能不一样。按哪种写法查都要认成同一个仓库
	h := newHarness(t, nil)
	feedFixture(t, h, "merge_request_open", "mr-1")
	tick(t, h) // run-1：仓库名是小写的 ohpcd-demo/hello
	_, err := h.store.db.Exec("UPDATE runs SET repo = ? WHERE run_id = 'run-1'", "Ohpcd-Demo/Hello")
	wantNoError(t, "把 run-1 的仓库名改成带大小写的写法", err)
	wantNoError(t, "再落一条小写写法的 run", h.store.UpsertRun(RunInsert{
		RunID: "r2", DeliveryID: "mr-1", Repo: testRepo, WorkflowPath: releaseWorkflow, RunNumber: i64p(9),
		PRNumber: i64p(27), HeadSHA: strp(prHead1), EventName: strp("pull_request"),
	}))
	for _, spelled := range []string{testRepo, "OHPCD-DEMO/HELLO", "Ohpcd-Demo/hello"} {
		rows, err := h.store.RunsForCommit(SourceAtomGit, spelled, 27, prHead1)
		wantNoError(t, "按 "+spelled+" 查", err)
		wantEqual(t, "按 "+spelled+" 查：两种写法的 run 都在这一组里", len(rows), 2)
	}
	rows, err := h.store.RunsForCommit(SourceAtomGit, "OHPCD-DEMO/OTHER", 27, prHead1)
	wantNoError(t, "别的仓库", err)
	wantEqual(t, "别的仓库", len(rows), 0)
}

func TestLatestPerWorkflowKeepsTheHighestRunNumber(t *testing.T) {
	row := func(rid, workflow string, number *int64) *Run {
		return &Run{RunID: rid, WorkflowPath: workflow, RunNumber: number}
	}
	latest := latestPerWorkflow([]*Run{
		row("r1", ciWorkflow, i64p(1)), row("r2", releaseWorkflow, i64p(2)),
		row("r3", ciWorkflow, i64p(3)), row("r4", ciWorkflow, i64p(3)), // 编号相同：后建的算最近
		row("r5", releaseWorkflow, nil), row("r6", releaseWorkflow, i64p(6)),
		row("r7", extraWorkflow, nil),
	})
	got := make([]string, 0, len(latest))
	for _, r := range latest {
		got = append(got, r.RunID)
	}
	// 每个 workflow 一条、按路径排序（ci.yml < release.yml < zz-extra.yml）；没编号的排在有编号的前面
	wantEqual(t, "每个 workflow 最近的一次", strings.Join(got, ","), "r4,r6,r7")
	wantEqual(t, "只有一条时", len(latestPerWorkflow([]*Run{row("r1", ciWorkflow, nil)})), 1)
	wantEqual(t, "空", len(latestPerWorkflow(nil)), 0)
}

// ── 总览行与明细 ───────────────────────────────────────────────

func TestCommitOverviewLineHasOneFormPerSituation(t *testing.T) {
	ok := func(n int64) map[string]any { return cr("w", "r"+strconv.FormatInt(n, 10), n, "completed", "success") }
	failed := func(n int64) map[string]any {
		return cr("w", "r"+strconv.FormatInt(n, 10), n, "completed", "failure")
	}
	cancelled := func(n int64) map[string]any {
		return cr("w", "r"+strconv.FormatInt(n, 10), n, "completed", "cancelled")
	}
	skipped := func(n int64) map[string]any {
		return cr("w", "r"+strconv.FormatInt(n, 10), n, "completed", "skipped")
	}
	queued := func(n int64) map[string]any {
		return cr("w", "r"+strconv.FormatInt(n, 10), n, "queued", nil)
	}
	for _, c := range []struct {
		name  string
		runs  []map[string]any
		want  string
		level int
	}{
		{"全部成功", []map[string]any{ok(1), ok(2), ok(3)}, "✅ 全部通过", LevelFinal},
		{"成功加跳过（跳过也算通过的状态）", []map[string]any{ok(1), ok(2), skipped(3)}, "✅ 全部通过 · 2 个成功 · 1 个已跳过", LevelFinal},
		{"全部跳过", []map[string]any{skipped(1), skipped(2)}, "➖ 全部已跳过", LevelFinal},
		{"全部取消", []map[string]any{cancelled(1), cancelled(2)}, "🚫 全部已取消", LevelFinal},
		{"取消加跳过", []map[string]any{cancelled(1), skipped(2), cancelled(3)}, "🚫 全部已取消或已跳过 · 1 个已跳过 · 2 个已取消", LevelFinal},
		{"成功加取消", []map[string]any{ok(1), cancelled(2), cancelled(3)}, "⚠️ 1 个成功，2 个已取消", LevelFinal},
		{"成功加取消加跳过", []map[string]any{ok(1), cancelled(2), skipped(3)}, "⚠️ 1 个成功，1 个已取消 · 1 个已跳过", LevelFinal},
		{"有失败：同时写明成功几个", []map[string]any{failed(1), ok(2), ok(3)}, "❌ 1 个失败 · 2 个成功", LevelFinal},
		{"只有失败", []map[string]any{failed(1)}, "❌ 1 个失败", LevelFinal},
		{"失败加取消", []map[string]any{failed(1), cancelled(2)}, "❌ 1 个失败 · 1 个已取消", LevelFinal},
		{"失败加跳过", []map[string]any{failed(1), skipped(2), skipped(3)}, "❌ 1 个失败 · 2 个已跳过", LevelFinal},
		{"超时算失败", []map[string]any{cr("w", "r1", 1, "completed", "timed_out"), ok(2)}, "❌ 1 个失败 · 1 个成功", LevelFinal},
		{"启动失败算失败", []map[string]any{cr("w", "r1", 1, "completed", "startup_failure")}, "❌ 1 个失败", LevelFinal},
		{"失败且还有在跑的", []map[string]any{failed(1), cr("w", "r2", 2, "in_progress", nil), ok(3)}, "❌ 1 个失败 · 1 个成功 · 1 个进行中", LevelRunning},
		{"失败且有等待确认的", []map[string]any{failed(1), cr("w", "r2", 2, "action_required", nil)}, "❌ 1 个失败 · 1 个等待确认", LevelQueued},
		{"结束了却没有结论", []map[string]any{cr("w", "r1", 1, "completed", nil), ok(2)}, "❔ 1 个结果未知 · 1 个成功", LevelFinal},
		{"结论不认识", []map[string]any{cr("w", "r1", 1, "completed", "weird")}, "❔ 1 个结果未知", LevelFinal},
		{"都在排队", []map[string]any{queued(1), queued(2), queued(3)}, "⏳ 检查进行中", LevelQueued},
		{"有运行中的", []map[string]any{cr("w", "r1", 1, "in_progress", nil), queued(2)}, "⏳ 检查进行中", LevelRunning},
		{"成功加没跑完的", []map[string]any{ok(1), queued(2), cr("w", "r3", 3, "in_progress", nil)}, "⏳ 检查进行中 · 1 个成功 · 2 个进行中", LevelRunning},
		{"都在等待确认", []map[string]any{cr("w", "r1", 1, "action_required", nil)}, "⏳ 等待确认", LevelQueued},
		{"成功加等待确认", []map[string]any{ok(1), cr("w", "r2", 2, "action_required", nil), cr("w", "r3", 3, "action_required", nil)}, "⏳ 等待确认 · 1 个成功 · 2 个等待确认", LevelQueued},
		{"等待确认加在跑的", []map[string]any{cr("w", "r1", 1, "action_required", nil), cr("w", "r2", 2, "in_progress", nil)}, "⏳ 检查进行中 · 1 个进行中 · 1 个等待确认", LevelRunning},
		{"不认识的状态按排队算", []map[string]any{ok(1), cr("w", "r2", 2, "weird", nil)}, "⏳ 检查进行中 · 1 个成功 · 1 个进行中", LevelQueued},
		{"空的", nil, "— 没有检查", LevelQueued},
	} {
		got := tallyOf(c.runs)
		wantEqual(t, "总览行（"+c.name+"）", got.overview(), c.want)
		wantEqual(t, "等级（"+c.name+"）", got.level(), c.level)
	}
}

func TestCommitLevelIsCalculatedOverTheWholeGroup(t *testing.T) {
	// 先结束的那一个不能把评论算成「已完成」：组里还有排队 / 运行中的，等级就不到 2
	first := cr("ci", "r1", 1, "completed", "success")
	wantEqual(t, "只有它自己", tallyOf([]map[string]any{first}).level(), LevelFinal)
	wantEqual(t, "另有排队的", tallyOf([]map[string]any{first, cr("edge", "r2", 2, "queued", nil)}).level(), LevelQueued)
	wantEqual(t, "另有运行中的", tallyOf([]map[string]any{first, cr("edge", "r2", 2, "in_progress", nil)}).level(), LevelRunning)
	wantEqual(t, "另有等待确认的", tallyOf([]map[string]any{first, cr("edge", "r2", 2, "action_required", nil)}).level(), LevelQueued)
	// 都结束了才算「已完成」——不管结论是什么
	all := []map[string]any{first, cr("edge", "r2", 2, "completed", "failure"), cr("harm", "r3", 3, "completed", "cancelled")}
	wantEqual(t, "都结束了", tallyOf(all).level(), LevelFinal)
}

func TestRenderCommitListsOneRowPerWorkflow(t *testing.T) {
	// runs 按 workflow 路径排好序（引擎里由 latestPerWorkflow 排）；构建编号是 json.Number 也认（控制面客户端解 JSON 的形状）
	runs := []map[string]any{
		map[string]any{
			"workflow_path": ciWorkflow, "run_id": "abc", "run_number": int64(12), "status": "completed", "conclusion": "success",
			"started_at": "2026-12-03T02:00:00+00:00", "completed_at": "2026-12-03T02:01:05+00:00", "display_title": "feat: hello",
		},
		cr(releaseWorkflow, "ghi", 3, "action_required", nil),
		map[string]any{
			"workflow_path": extraWorkflow, "run_id": "def", "run_number": json.Number("7"), "status": "in_progress", "conclusion": nil,
			"started_at": "2026-12-03T02:00:00+00:00",
		},
	}
	// 公网地址前缀不带路径：链接拼成 <前缀>/runs/<run_id>（门户的按编号跳转页）
	body := RenderCommit(prHead1, runs, "https://ci.example.com")
	wantEqual(t, "整条评论", body,
		"**OHPCD CI** · `"+prHead1[:10]+"` · feat: hello\n\n"+
			"⏳ 检查进行中 · 1 个成功 · 1 个进行中 · 1 个等待确认\n\n"+
			waitingNote+"\n\n"+
			"| 工作流 | 状态 | 耗时 |\n|---|---|---|\n"+
			"| [.github/workflows/ci.yml](https://ci.example.com/runs/abc) #12 | ✅ 成功 | 1m05s |\n"+
			"| [.github/workflows/release.yml](https://ci.example.com/runs/ghi) #3 | ⏳ 等待确认 | — |\n"+
			"| [.github/workflows/zz-extra.yml](https://ci.example.com/runs/def) #7 | 🏃 运行中 | — |")
	// 没配公网地址：workflow 名不放链接（与旧版「查看详情」同一规矩），路径照旧版放在反引号里
	plain := RenderCommit(prHead1, runs[:1], "")
	wantEqual(t, "没有公网地址", plain,
		"**OHPCD CI** · `"+prHead1[:10]+"` · feat: hello\n\n✅ 全部通过\n\n"+
			"| 工作流 | 状态 | 耗时 |\n|---|---|---|\n| `.github/workflows/ci.yml` #12 | ✅ 成功 | 1m05s |")
	// 没有等待确认的构建：不带那句说明；标题取第一份带了 display_title 的构建上的
	plain = RenderCommit("", []map[string]any{cr("w", "x", 4, "queued", nil)}, "")
	wantEqual(t, "排队中的一条", plain,
		"**OHPCD CI**\n\n⏳ 检查进行中\n\n| 工作流 | 状态 | 耗时 |\n|---|---|---|\n| `w` #4 | ⏳ 排队中 | — |")
	// 结论图标与文字同旧版（conclusionCell）；没有构建编号时不写编号
	failed := RenderCommit(prHead2, []map[string]any{cr("w", "x", 0, "completed", "timed_out")}, "")
	wantContains(t, "失败的明细", failed, "| `w` | ⏱ 超时 | — |")
	wantContains(t, "带提交号", failed, "`"+prHead2[:10]+"`")
	if strings.Contains(failed, "#0") {
		t.Fatalf("构建编号是 0（假值）时不该写出来: %q", failed)
	}
}

// ── 评论的发送：不变不发、等级保护与重新打开 ─────────────────────

func TestUpsertListedOnlyCallsThePlatformWhenSomethingChanged(t *testing.T) {
	ctx := context.Background()
	marker := CommitMarker(27, prHead1)
	forge := newWbStubForge()
	// 平台上还没有这个提交的评论：新发
	got, err := upsertListed(ctx, forge, "a/b", 27, nil, marker, "排队", LevelQueued, false)
	wantNoError(t, "第一次", err)
	wantEqual(t, "第一次", got, "posted")
	wantEqual(t, "调用", forge.calls, []string{"post 27"})
	wantEqual(t, "发出去的正文", forge.bodies[0], WithMarkers("排队", marker, 0))

	// 同一级别、正文变了：改
	forge = newWbStubForge(map[string]any{"id": int64(101), "body": WithMarkers("排队", marker, 0)})
	got, err = upsertListed(ctx, forge, "a/b", 27, forge.comments, marker, "跑", LevelQueued, false)
	wantNoError(t, "同级改", err)
	wantEqual(t, "同级改", got, "updated")
	wantEqual(t, "调用", forge.calls, []string{"patch 27 101"})

	// 平台上已经是这份正文：不发请求
	forge = newWbStubForge(map[string]any{"id": int64(101), "body": WithMarkers("跑", marker, 0)})
	got, err = upsertListed(ctx, forge, "a/b", 27, forge.comments, marker, "跑", LevelQueued, false)
	wantNoError(t, "不变", err)
	wantEqual(t, "不变", got, "unchanged")
	wantNoCalls(t, forge)

	// 平台上那条的等级更高，而这次的正文可能过时（有构建的状态是拿账本里的旧状态顶的）：不覆盖
	forge = newWbStubForge(map[string]any{"id": int64(101), "body": WithMarkers("完", marker, 2)})
	got, err = upsertListed(ctx, forge, "a/b", 27, forge.comments, marker, "又在跑", LevelRunning, true)
	wantNoError(t, "不让覆盖", err)
	wantEqual(t, "不让覆盖", got, "skipped")
	wantNoCalls(t, forge)
	// 等级低了但正文是按控制面的当前状态渲染的（重新运行以后从「已完成」回到「进行中」，或者一个构建跑完了、
	// 其余的还在排队）：照常改
	got, err = upsertListed(ctx, forge, "a/b", 27, forge.comments, marker, "又在跑", LevelRunning, false)
	wantNoError(t, "重新打开", err)
	wantEqual(t, "重新打开", got, "updated")
	wantEqual(t, "调用", forge.calls, []string{"patch 27 101"})
	forge = newWbStubForge(map[string]any{"id": int64(101), "body": WithMarkers("跑", marker, 1)})
	got, err = upsertListed(ctx, forge, "a/b", 27, forge.comments, marker, "其余的在排队", LevelQueued, false)
	wantNoError(t, "等级落回去", err)
	wantEqual(t, "等级落回去", got, "updated")
	// 等级不低于平台上那条：照常改（这里是从排队到已完成）
	forge = newWbStubForge(map[string]any{"id": int64(101), "body": WithMarkers("跑", marker, 1)})
	got, err = upsertListed(ctx, forge, "a/b", 27, forge.comments, marker, "完", LevelFinal, false)
	wantNoError(t, "收口", err)
	wantEqual(t, "收口", got, "updated")
	// 没有整数 id 的那条改不了：不算数，另发一条
	forge = newWbStubForge(map[string]any{"body": WithMarkers("x", marker, 2)})
	got, err = upsertListed(ctx, forge, "a/b", 27, forge.comments, marker, "y", LevelQueued, false)
	wantNoError(t, "没有 id", err)
	wantEqual(t, "没有 id", got, "posted")
}

// ── 引擎：一个合并请求事件一条评论 ──────────────────────────────

func TestOnePullRequestEventProducesOneCommentListingEveryWorkflow(t *testing.T) {
	h := newHarness(t, nil)
	addWorkflow(t, h, "zz-extra.yml")
	feedFixture(t, h, "merge_request_open", "mr-1")
	tick(t, h)
	wantEqual(t, "建出的 run", len(h.control.runs), 2)

	writebackDue(h) // 两条都排队：一条评论，列出两个 workflow
	wantEqual(t, "评论条数", len(prComments(t, h, 27)), 1)
	body := commentBody(t, h, 27)
	wantContains(t, "排队时的评论", body,
		"⏳ 检查进行中\n\n| 工作流 | 状态 | 耗时 |\n|---|---|---|\n"+
			"| `.github/workflows/ci.yml` #1 | ⏳ 排队中 | — |\n| `.github/workflows/zz-extra.yml` #2 | ⏳ 排队中 | — |")
	wantEqual(t, "事件", ops(commentEvents(t, h)), []string{"post"})

	h.control.start("run-1")
	writebackDue(h) // 其中一条开始跑：改这一条
	body = commentBody(t, h, 27)
	wantContains(t, "运行中之后", body, "| `.github/workflows/ci.yml` #1 | 🏃 运行中 | — |")
	wantContains(t, "运行中之后", body, "| `.github/workflows/zz-extra.yml` #2 | ⏳ 排队中 | — |")
	wantContains(t, "运行中之后", body, "<!-- LVL:1 -->")

	h.control.finish("run-1", "success")
	writebackDue(h) // 先结束的那一条：评论不能被锁成「已完成」
	wantEqual(t, "评论条数", len(prComments(t, h, 27)), 1)
	body = commentBody(t, h, 27)
	wantContains(t, "一条结束之后", body, "⏳ 检查进行中 · 1 个成功 · 1 个进行中")
	wantContains(t, "一条结束之后", body, "<!-- LVL:0 -->") // 另一条还在排队：整组算「排队中」
	if strings.Contains(body, "<!-- LVL:2 -->") {
		t.Fatalf("还有构建没跑完，评论不该是「已完成」: %q", body)
	}
	wantEqual(t, "先结束的那条 run 的台账", mustRun(t, h, "run-1").Writeback, "done")

	h.control.finish("run-2", "failure")
	writebackDue(h) // 另一条也结束了：改成最终状态
	wantEqual(t, "评论条数", len(prComments(t, h, 27)), 1)
	body = commentBody(t, h, 27)
	wantContains(t, "都结束之后", body, "❌ 1 个失败 · 1 个成功")
	wantContains(t, "都结束之后", body, "| `.github/workflows/ci.yml` #1 | ✅ 成功 | — |")
	wantContains(t, "都结束之后", body, "| `.github/workflows/zz-extra.yml` #2 | ❌ 失败 | — |")
	wantContains(t, "都结束之后", body, "<!-- LVL:2 -->")
	wantEqual(t, "事件", ops(commentEvents(t, h)), []string{"post", "patch", "patch", "patch"})
	wantEqual(t, "两条 run 都收口", []string{mustRun(t, h, "run-1").Writeback, mustRun(t, h, "run-2").Writeback}, []string{"done", "done"})
	if n := writebackDue(h); n != 0 {
		t.Fatalf("都收口了还捞到 %d 条待回写", n)
	}
}

func TestAnUnchangedCommentIsNotSentAgain(t *testing.T) {
	h := newHarness(t, nil)
	lists := countLists(h)
	feedFixture(t, h, "merge_request_open", "mr-1")
	tick(t, h)
	writebackDue(h)
	writebackDue(h)
	writebackDue(h) // 状态没变：列都不列
	wantEqual(t, "列评论的次数", *lists, 1)
	wantEqual(t, "事件", ops(commentEvents(t, h)), []string{"post"})
	wantEqual(t, "台账上的备注（记的是最近一次回写的结果）", deref(mustRun(t, h, "run-1").Detail), "unchanged")

	// 进程重启（「上次写出去的正文」那份记忆没了）：先列一遍，平台上已经是这份正文，就不再改
	h.engine = NewEngine(h.cfg, h.store, h.forge, h.control, testLogger(t))
	writebackDue(h)
	wantEqual(t, "重启后列评论的次数", *lists, 2)
	wantEqual(t, "重启后的事件", ops(commentEvents(t, h)), []string{"post"})
	wantEqual(t, "台账上的备注", deref(mustRun(t, h, "run-1").Detail), "unchanged")

	h.control.start("run-1")
	writebackDue(h)
	wantEqual(t, "状态变了", ops(commentEvents(t, h)), []string{"post", "patch"})
}

func TestANewCommitGetsItsOwnCommentAndClosesTheOldOne(t *testing.T) {
	h := newHarness(t, nil)
	addWorkflow(t, h, "zz-extra.yml")
	feedFixture(t, h, "merge_request_open", "mr-1")
	tick(t, h)
	h.control.finish("run-1", "success")
	writebackDue(h)
	wantContains(t, "新提交之前", commentBody(t, h, 27), "⏳ 检查进行中 · 1 个成功 · 1 个进行中")
	oldID, _ := evInt(prComments(t, h, 27)[0], "id")

	feedFixture(t, h, "merge_request_update", "mr-2") // 新提交：旧提交上没跑完的 run-2 被取消
	tick(t, h)
	wantEqual(t, "cancelled", h.control.cancelled, []string{"run-2"})
	writebackDue(h)

	comments := prComments(t, h, 27)
	wantEqual(t, "每个提交一条评论", len(comments), 2)
	newID := int64(0)
	for _, c := range comments {
		if id, _ := evInt(c, "id"); id != oldID {
			newID = id
		}
	}
	// 旧提交那条：更新到最终状态，不再新增，也不跟着新提交变
	old := commentByID(t, h, 27, oldID)
	wantContains(t, "旧提交的评论", old, "⚠️ 1 个成功，1 个已取消")
	wantContains(t, "旧提交的评论", old, "| `.github/workflows/ci.yml` #1 | ✅ 成功 | — |")
	wantContains(t, "旧提交的评论", old, "| `.github/workflows/zz-extra.yml` #2 | 🚫 已取消 | — |")
	if !strings.HasSuffix(old, "<!-- LVL:2 -->\n"+CommitMarker(27, prHead1)) {
		t.Fatalf("旧提交评论的结尾不对: %q", old)
	}
	// 新提交那条：另起一条，列的是新提交上的构建
	fresh := commentByID(t, h, 27, newID)
	wantContains(t, "新提交的评论", fresh, "`"+prHead2[:10]+"`")
	wantContains(t, "新提交的评论", fresh, "| `.github/workflows/ci.yml` #3 | ⏳ 排队中 | — |")
	if !strings.HasSuffix(fresh, "<!-- LVL:0 -->\n"+CommitMarker(27, prHead2)) {
		t.Fatalf("新提交评论的结尾不对: %q", fresh)
	}

	h.control.finish("run-3", "success")
	writebackDue(h)
	wantEqual(t, "旧提交那条只被改过一次", ops(eventsFor(t, h, oldID)), []string{"post", "patch"})
	wantEqual(t, "新提交那条跟着变", ops(eventsFor(t, h, newID)), []string{"post", "patch"})
	wantContains(t, "新提交的评论", commentByID(t, h, 27, newID), "⏳ 检查进行中 · 1 个成功 · 1 个进行中")
	wantEqual(t, "旧提交上两条 run 都收口", []string{mustRun(t, h, "run-1").Writeback, mustRun(t, h, "run-2").Writeback},
		[]string{"done", "done"})
}

func TestRebuildingTheSameCommitUpdatesItsCommentInsteadOfAddingOne(t *testing.T) {
	h := newHarness(t, nil)
	feedFixture(t, h, "merge_request_open", "mr-1")
	tick(t, h)
	h.control.finish("run-1", "success")
	writebackDue(h)
	wantContains(t, "重建之前", commentBody(t, h, 27), "✅ 全部通过")
	wantContains(t, "重建之前", commentBody(t, h, 27), "<!-- LVL:2 -->")

	feed(t, h, "note-1", "Note Hook", byWriter(t, "zhangsan")) // /rebuild：同一个提交上再建一个 run
	tick(t, h)
	wantEqual(t, "runs", len(h.control.runs), 2)
	writebackDue(h)
	// 还是那一条评论（已完成 → 进行中），列的是编号最大的那一次构建
	wantEqual(t, "评论条数", len(prComments(t, h, 27)), 1)
	body := commentBody(t, h, 27)
	wantContains(t, "重建之后", body, "⏳ 检查进行中")
	wantContains(t, "重建之后", body, "| `.github/workflows/ci.yml` #2 | ⏳ 排队中 | — |")
	if strings.Contains(body, "#1 ") {
		t.Fatalf("同一提交上同一 workflow 只列最近的一次构建，旧的 #1 不该再出现: %q", body)
	}
	wantContains(t, "重建之后", body, "<!-- LVL:0 -->")

	h.control.finish("run-2", "failure")
	writebackDue(h)
	body = commentBody(t, h, 27)
	wantContains(t, "重建的 run 结束之后", body, "❌ 1 个失败")
	wantContains(t, "重建的 run 结束之后", body, "| `.github/workflows/ci.yml` #2 | ❌ 失败 | — |")
	wantEqual(t, "始终是同一条评论（发一次、改两次）", ops(commentEvents(t, h)), []string{"post", "patch", "patch"})
}

func TestSyncingOneRunRewritesTheCommentForItsWholeCommit(t *testing.T) {
	// /v1/runs/{id}/sync 只点名一条 run：那条评论照样按这个提交上全部构建的当前状态写
	h := newHarness(t, nil)
	addWorkflow(t, h, "zz-extra.yml")
	feedFixture(t, h, "merge_request_open", "mr-1")
	tick(t, h)
	h.engine.WritebackOne(testCtx, mustRun(t, h, "run-2"))
	body := commentBody(t, h, 27)
	wantContains(t, "评论", body, "| `.github/workflows/ci.yml` #1 | ⏳ 排队中 | — |")
	wantContains(t, "评论", body, "| `.github/workflows/zz-extra.yml` #2 | ⏳ 排队中 | — |")
	wantEqual(t, "被点名的那条", deref(mustRun(t, h, "run-2").Detail), "posted")
	wantEqual(t, "没被点名的那条（下一轮轮询时补记）", mustRun(t, h, "run-1").Phase, "")
}

// ageRunRows：把几条 run 这一行改回更早的账本的样子——没记合并请求号 / 头提交号，只有它所属的那条投递记着
// （SetRun 的白名单不认这两列，这里直接改库）。
func ageRunRows(t *testing.T, h *harness, runIDs ...string) {
	t.Helper()
	for _, id := range runIDs {
		if _, err := h.store.db.Exec("UPDATE runs SET pr_number = NULL, head_sha = NULL WHERE run_id = ?", id); err != nil {
			t.Fatalf("把 run %s 改成旧行: %v", id, err)
		}
	}
}

func TestOldLedgerRowsWithoutPullRequestOrHeadStillGetTheirComment(t *testing.T) {
	// 更早的账本：run 这一行没记合并请求号 / 头提交号。这样的 run 不能被当成「没有 PR」而漏掉评论——退回去看它所属的投递，
	// 并且与新写法的行归进同一个提交组、合成同一条评论
	for _, c := range []struct {
		name string
		aged []string
	}{
		{"只有带头的那一条是旧行", []string{"run-1"}},
		{"两条都是旧行", []string{"run-1", "run-2"}},
	} {
		t.Run(c.name, func(t *testing.T) {
			h := newHarness(t, nil)
			addWorkflow(t, h, "zz-extra.yml")
			feedFixture(t, h, "merge_request_open", "mr-1")
			tick(t, h)
			ageRunRows(t, h, c.aged...)

			writebackDue(h)
			wantEqual(t, "评论条数", len(prComments(t, h, 27)), 1)
			body := commentBody(t, h, 27)
			wantContains(t, "旧行的评论", body, "⏳ 检查进行中\n\n| 工作流 | 状态 | 耗时 |\n|---|---|---|\n"+
				"| `.github/workflows/ci.yml` #1 | ⏳ 排队中 | — |\n| `.github/workflows/zz-extra.yml` #2 | ⏳ 排队中 | — |")
			if !strings.HasSuffix(body, "<!-- LVL:0 -->\n"+CommitMarker(27, prHead1)) {
				t.Fatalf("评论结尾不对（应当是提交 1 的那一条）: %q", body)
			}
			for _, id := range []string{"run-1", "run-2"} {
				row := mustRun(t, h, id)
				if row.Writeback == "skipped" || deref(row.Detail) == "no_pull_request" {
					t.Fatalf("%s 被当成了没有合并请求的 run: writeback=%s detail=%s", id, row.Writeback, deref(row.Detail))
				}
				wantEqual(t, id+" 的备注", deref(row.Detail), "posted")
			}

			h.control.finish("run-1", "success")
			h.control.finish("run-2", "failure")
			writebackDue(h)
			wantEqual(t, "评论条数", len(prComments(t, h, 27)), 1)
			body = commentBody(t, h, 27)
			wantContains(t, "都结束之后", body, "❌ 1 个失败 · 1 个成功")
			wantContains(t, "都结束之后", body, "<!-- LVL:2 -->")
			wantEqual(t, "两条 run 都收口", []string{mustRun(t, h, "run-1").Writeback, mustRun(t, h, "run-2").Writeback},
				[]string{"done", "done"})
			wantEqual(t, "始终是同一条评论（发一次、改一次）", ops(commentEvents(t, h)), []string{"post", "patch"})
		})
	}
}

func TestSyncingAnOldLedgerRowAlsoFindsItsPullRequest(t *testing.T) {
	// /v1/runs/{id}/sync 点名的是一条旧行：同样退回去看投递，评论照发
	h := newHarness(t, nil)
	feedFixture(t, h, "merge_request_open", "mr-1")
	tick(t, h)
	ageRunRows(t, h, "run-1")
	h.engine.WritebackOne(testCtx, mustRun(t, h, "run-1"))
	wantEqual(t, "评论条数", len(prComments(t, h, 27)), 1)
	wantContains(t, "评论", groupBody(t, h, 27, prHead1), "| `.github/workflows/ci.yml` #1 | ⏳ 排队中 | — |")
	wantEqual(t, "没被当成没有合并请求的 run", deref(mustRun(t, h, "run-1").Detail), "posted")
}

func TestRunsWithoutAPullRequestAreStillLeftWithoutAComment(t *testing.T) {
	// 回退到投递也没有合并请求号的（push / 手动触发）：照旧不写合并请求评论
	h := newHarness(t, nil)
	feedFixture(t, h, "push", "push-1")
	tick(t, h)
	ageRunRows(t, h, "run-1")
	h.control.finish("run-1", "success")
	writebackDue(h)
	wantEqual(t, "台账", mustRun(t, h, "run-1").Writeback, "skipped")
	wantEqual(t, "备注", deref(mustRun(t, h, "run-1").Detail), "no_pull_request")
	noComments(t, h)
}

// reposOfCalls：记下接入层向托管平台发 / 改评论时用的仓库名（按先后；列评论不记——测试自己查评论也走这一个入口）。
func reposOfCalls(h *harness) *[]string {
	got := &[]string{}
	inner := h.forge.Forge
	h.forge.postPRComment = func(ctx context.Context, repo string, number int64, body string) (*int64, error) {
		*got = append(*got, repo)
		return inner.PostPRComment(ctx, repo, number, body)
	}
	h.forge.updatePRComment = func(ctx context.Context, repo string, number, commentID int64, body string) (bool, error) {
		*got = append(*got, repo)
		return inner.UpdatePRComment(ctx, repo, number, commentID, body)
	}
	return got
}

func TestRepoNameCaseDoesNotSplitACommitIntoTwoComments(t *testing.T) {
	// 同一个提交的两条 run，仓库名一条是小写、一条带大小写（账本旧行 / 事件里带来的写法）：算同一个提交组，合成一条评论
	h := newHarness(t, nil)
	addWorkflow(t, h, "zz-extra.yml")
	feedFixture(t, h, "merge_request_open", "mr-1")
	tick(t, h)
	_, err := h.store.db.Exec("UPDATE runs SET repo = ? WHERE run_id = 'run-2'", "Ohpcd-Demo/Hello")
	wantNoError(t, "把 run-2 的仓库名改成带大小写的写法", err)
	repos := reposOfCalls(h)

	writebackDue(h)
	wantEqual(t, "评论条数", len(prComments(t, h, 27)), 1)
	body := commentBody(t, h, 27)
	wantContains(t, "评论", body, "| `.github/workflows/ci.yml` #1 | ⏳ 排队中 | — |")
	wantContains(t, "评论", body, "| `.github/workflows/zz-extra.yml` #2 | ⏳ 排队中 | — |")

	h.control.finish("run-1", "success")
	h.control.finish("run-2", "failure")
	writebackDue(h)
	wantEqual(t, "评论条数", len(prComments(t, h, 27)), 1)
	wantContains(t, "都结束之后", commentBody(t, h, 27), "❌ 1 个失败 · 1 个成功")
	// 发给平台的仓库名用账本里原来的写法（带头那条 run 的），不因为归组时统一了大小写而改掉
	wantEqual(t, "发 / 改评论用的仓库名", *repos, []string{testRepo, testRepo})
}

// ── 平台接口失败与并发 ─────────────────────────────────────────

func TestAFailedPlatformCallIsRetriedWithoutDuplicatingTheComment(t *testing.T) {
	h := newHarness(t, nil)
	addWorkflow(t, h, "zz-extra.yml")
	feedFixture(t, h, "merge_request_open", "mr-1")
	tick(t, h)

	h.forge.postPRComment = rejectComments(&ForgeError{503, "发评论"})
	writebackDue(h)
	wantEqual(t, "发失败：平台上还没有评论", len(prComments(t, h, 27)), 0)
	wantEqual(t, "发失败：两条 run 都还待回写", []string{mustRun(t, h, "run-1").Writeback, mustRun(t, h, "run-2").Writeback},
		[]string{"pending", "pending"})

	h.forge.postPRComment = nil // 平台恢复：下一轮重来
	writebackDue(h)
	wantEqual(t, "评论条数", len(prComments(t, h, 27)), 1)
	wantEqual(t, "事件", ops(commentEvents(t, h)), []string{"post"})

	// 改评论失败：平台上还是原来那份，这一组不记成写过了
	h.control.finish("run-1", "success")
	h.forge.updatePRComment = func(context.Context, string, int64, int64, string) (bool, error) {
		return false, &ForgeError{503, "改评论"}
	}
	writebackDue(h)
	wantEqual(t, "改失败时的事件", ops(commentEvents(t, h)), []string{"post"})
	wantEqual(t, "改失败：run-1 还没收口", mustRun(t, h, "run-1").Writeback, "pending")
	wantContains(t, "改失败时平台上还是原来那份", commentBody(t, h, 27), "| `.github/workflows/ci.yml` #1 | ⏳ 排队中 | — |")

	// 列评论失败：同样不发不改
	h.forge.updatePRComment = nil
	h.forge.listPRComments = func(context.Context, string, int64) ([]map[string]any, error) {
		return nil, &ForgeError{503, "列评论"}
	}
	writebackDue(h)
	wantEqual(t, "列失败时的事件", ops(commentEvents(t, h)), []string{"post"})

	h.forge.listPRComments = nil
	writebackDue(h) // 重来：先列，找到那一条再改，不另发
	wantEqual(t, "事件", ops(commentEvents(t, h)), []string{"post", "patch"})
	wantContains(t, "评论", commentBody(t, h, 27), "⏳ 检查进行中 · 1 个成功 · 1 个进行中")
	wantEqual(t, "先结束的那条收口", mustRun(t, h, "run-1").Writeback, "done")
}

func TestConcurrentWritebacksOfOneCommitStillProduceASingleComment(t *testing.T) {
	// 后台轮询和 /v1/runs/{id}/sync 同时回写同一个提交：串行化之后平台上只有一条评论，只发一次
	h := newHarness(t, nil)
	addWorkflow(t, h, "zz-extra.yml")
	feedFixture(t, h, "merge_request_open", "mr-1")
	tick(t, h)
	row := mustRun(t, h, "run-1")
	var wg sync.WaitGroup
	for i := 0; i < 16; i++ {
		wg.Add(1)
		go func(i int) {
			defer wg.Done()
			if i%2 == 0 {
				h.engine.WritebackDue(testCtx)
			} else {
				h.engine.WritebackOne(testCtx, row)
			}
		}(i)
	}
	wg.Wait()
	wantEqual(t, "评论条数", len(prComments(t, h, 27)), 1)
	wantEqual(t, "事件", ops(commentEvents(t, h)), []string{"post"})
	wantContains(t, "评论", commentBody(t, h, 27), "| `.github/workflows/zz-extra.yml` #2 | ⏳ 排队中 | — |")
}

func TestAPeerTheControlPlaneNoLongerHasIsTakenFromTheLedger(t *testing.T) {
	h := newHarness(t, nil)
	addWorkflow(t, h, "zz-extra.yml")
	feedFixture(t, h, "merge_request_open", "mr-1")
	tick(t, h)
	h.control.finish("run-1", "success")
	writebackDue(h)
	wantContains(t, "之前", commentBody(t, h, 27), "⏳ 检查进行中 · 1 个成功 · 1 个进行中")

	// 控制面里已经没有 run-1 了（404）：按账本里记的最后状态算，不影响另一条 run 的回写
	h.control.getRun = func(_ context.Context, runID string) (map[string]any, error) {
		if runID == "run-1" {
			return nil, &ControlError{404, "run 不存在"}
		}
		run, ok := h.control.runs[runID]
		if !ok {
			return nil, &ControlError{404, "run 不存在"}
		}
		return publicRun(run), nil
	}
	h.control.finish("run-2", "failure")
	writebackDue(h)
	body := commentBody(t, h, 27)
	wantContains(t, "之后", body, "❌ 1 个失败 · 1 个成功")
	wantContains(t, "之后", body, "| `.github/workflows/ci.yml` #1 | ✅ 成功 | — |")
	wantEqual(t, "run-2 的台账", mustRun(t, h, "run-2").Writeback, "done")
}

func TestARenderThatReliesOnAStaleStateDoesNotReplaceAFinalComment(t *testing.T) {
	// 防御性的保护：平台上那条已经是「已完成」，而这次渲染出来的等级更低、低的原因是某个构建的状态控制面答不出来、
	// 只有账本里的旧状态可用——这份正文可能不是现状，不拿它覆盖
	h := newHarness(t, nil)
	addWorkflow(t, h, "zz-extra.yml")
	feedFixture(t, h, "merge_request_open", "mr-1")
	tick(t, h)
	h.control.finish("run-1", "success")
	h.control.finish("run-2", "success")
	writebackDue(h)
	wantContains(t, "之前", commentBody(t, h, 27), "✅ 全部通过")

	// run-1 在控制面里没有了，账本里记的却还是「运行中」；run-2 这一条又回到待回写
	h.control.getRun = func(_ context.Context, runID string) (map[string]any, error) {
		if runID == "run-1" {
			return nil, &ControlError{404, "run 不存在"}
		}
		return publicRun(h.control.runs[runID]), nil
	}
	wantNoError(t, "改账本", h.store.SetRun("run-1", map[string]any{"status": "in_progress", "conclusion": nil}))
	wantNoError(t, "改账本", h.store.SetRun("run-2", map[string]any{"writeback": "pending"}))
	writebackDue(h)
	wantEqual(t, "平台上那条没动（仍然只有发的那一次）", ops(commentEvents(t, h)), []string{"post"})
	wantEqual(t, "台账上的备注", deref(mustRun(t, h, "run-2").Detail), "skipped")
	wantEqual(t, "run-2 自己的回写收口", mustRun(t, h, "run-2").Writeback, "done")
}

// ── 旧版留下的「每个构建一条」评论 ──────────────────────────────

func TestLegacyPerRunCommentsLeftByTheOldVersionAreClosedOut(t *testing.T) {
	h := newHarness(t, nil)
	feedFixture(t, h, "merge_request_open", "mr-1")
	tick(t, h)
	// 换版本之前的状态：旧版已经给 run-1 发过一条「排队中」的评论，账本上也记着回写到了排队
	legacy := MarkerFor(27, i64p(1))
	legacyID, err := h.forge.PostPRComment(testCtx, testRepo, 27, WithMarkers("旧版的排队中", legacy, LevelQueued))
	wantNoError(t, "发旧版评论", err)
	wantNoError(t, "记台账", h.store.SetRun("run-1", map[string]any{"phase": PhaseQueued, "detail": "posted"}))

	h.control.finish("run-1", "success")
	writebackDue(h)
	comments := prComments(t, h, 27)
	wantEqual(t, "评论条数（旧的那条 + 这个提交的一条）", len(comments), 2)
	old := commentByID(t, h, 27, *legacyID)
	// 旧的那条按旧版的写法补成最终状态，不再停在「排队中」
	final := h.control.runs["run-1"]
	wantEqual(t, "旧版评论补成的正文", old, WithMarkers(Render(final, 27, ciWorkflow, PhaseFinal, ""), legacy, LevelFinal))
	wantContains(t, "旧版评论", old, "✅ 成功")
	wantContains(t, "旧版评论", old, "| 作业 | 结论 | 耗时 |")
	// 这个提交的那条评论照常发出来
	group := groupBody(t, h, 27, prHead1)
	wantContains(t, "这个提交的评论", group, "✅ 全部通过")
	if !strings.HasSuffix(group, "<!-- LVL:2 -->\n"+CommitMarker(27, prHead1)) {
		t.Fatalf("评论结尾不对: %q", group)
	}
	// 这个合并请求上已经没有要收尾的旧评论了：以后不用再为它多列一遍评论
	key := commitKey{SourceAtomGit, testRepo, 27, prHead1}
	wantEqual(t, "记下「没有旧评论要收尾」", h.engine.wbNoLegacy[key], true)
}

func TestALegacyCommentWhoseRunIsStillRunningIsClosedLater(t *testing.T) {
	h := newHarness(t, nil)
	feedFixture(t, h, "merge_request_open", "mr-1")
	tick(t, h)
	legacy := MarkerFor(27, i64p(1))
	legacyID, err := h.forge.PostPRComment(testCtx, testRepo, 27, WithMarkers("旧版的排队中", legacy, LevelQueued))
	wantNoError(t, "发旧版评论", err)
	wantNoError(t, "记台账", h.store.SetRun("run-1", map[string]any{"phase": PhaseQueued, "detail": "posted"}))

	writebackDue(h) // run 还在排队：旧评论先不动
	wantEqual(t, "旧评论", ops(eventsFor(t, h, *legacyID)), []string{"post"})
	wantEqual(t, "还没收完", h.engine.wbNoLegacy[commitKey{SourceAtomGit, testRepo, 27, prHead1}], false)
	lists := countLists(h)

	h.control.finish("run-1", "success")
	writebackDue(h) // run 结束了：补成最终状态
	wantEqual(t, "这次回写列了几次评论", *lists, 1)
	wantEqual(t, "旧评论", ops(eventsFor(t, h, *legacyID)), []string{"post", "patch"})
	wantContains(t, "旧评论的正文", commentByID(t, h, 27, *legacyID), "✅ 成功")
	wantEqual(t, "收完了", h.engine.wbNoLegacy[commitKey{SourceAtomGit, testRepo, 27, prHead1}], true)
}

func TestNoExtraPlatformCallOnceThePullRequestHasNoLegacyComments(t *testing.T) {
	// 评论里不列出来的旧构建（同一个 workflow 后来又重新运行过）结束时正文不变。旧版给它留过的评论还没收尾时，
	// 这样的一次结束要为找那条评论多列一次；确认收完了，这个提交组里再有这样的事就不列了
	h := newHarness(t, nil)
	feedFixture(t, h, "merge_request_open", "mr-1")
	tick(t, h)
	legacy := MarkerFor(27, i64p(1))
	legacyID, err := h.forge.PostPRComment(testCtx, testRepo, 27, WithMarkers("旧版的排队中", legacy, LevelQueued))
	wantNoError(t, "发旧版评论", err)
	wantNoError(t, "记台账", h.store.SetRun("run-1", map[string]any{"phase": PhaseQueued, "detail": "posted"}))
	feed(t, h, "note-1", "Note Hook", byWriter(t, "zhangsan")) // 第一次 /rebuild：run-2
	tick(t, h)
	feed(t, h, "note-2", "Note Hook", byWriter(t, "zhangsan")) // 第二次 /rebuild：run-3 顶替前两次，评论只列它
	tick(t, h)
	wantEqual(t, "runs", len(h.control.runs), 3)
	lists := countLists(h)

	writebackDue(h) // 发这个提交的评论（只列 run-3）
	wantEqual(t, "列评论的次数", *lists, 1)
	wantEqual(t, "旧评论还没法收（run-1 没结束）", h.engine.wbNoLegacy[commitKey{SourceAtomGit, testRepo, 27, prHead1}], false)

	h.control.finish("run-1", "success")
	writebackDue(h) // run-1 不在评论里：正文没变；为找旧版评论列一次，并把那条补成最终状态
	wantEqual(t, "列评论的次数", *lists, 2)
	wantEqual(t, "旧评论", ops(eventsFor(t, h, *legacyID)), []string{"post", "patch"})
	wantEqual(t, "已经没有要收尾的旧评论", h.engine.wbNoLegacy[commitKey{SourceAtomGit, testRepo, 27, prHead1}], true)

	h.control.finish("run-2", "success")
	writebackDue(h) // 再有不在评论里的构建结束：不再列
	wantEqual(t, "列评论的次数", *lists, 2)
	wantEqual(t, "事件", ops(commentEvents(t, h)), []string{"post", "post", "patch"})

	h.control.finish("run-3", "success")
	writebackDue(h) // 评论里列着的那一条结束：改评论
	wantEqual(t, "列评论的次数", *lists, 3)
	wantEqual(t, "事件", ops(commentEvents(t, h)), []string{"post", "post", "patch", "patch"})
	wantContains(t, "评论", groupBody(t, h, 27, prHead1), "| `.github/workflows/ci.yml` #3 | ✅ 成功 | — |")
	wantEqual(t, "三条 run 都收口", []string{
		mustRun(t, h, "run-1").Writeback, mustRun(t, h, "run-2").Writeback, mustRun(t, h, "run-3").Writeback,
	}, []string{"done", "done", "done"})
}
