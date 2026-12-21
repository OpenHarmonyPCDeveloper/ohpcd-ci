package ingress

// 回写评论：评论正文、marker、等级保护（迟到的「排队中」盖不掉「已完成」）。

import (
	"context"
	"encoding/json"
	"strings"
	"testing"
)

// wbStubForge：只记调用的托管平台；comments 里给什么就列什么。
type wbStubForge struct {
	*stubForge
	comments []map[string]any
	calls    []string // "post 27" / "patch 27 101"
	bodies   []string
	fail     bool
}

func newWbStubForge(comments ...map[string]any) *wbStubForge {
	s := &wbStubForge{comments: comments}
	s.stubForge = &stubForge{
		listPRComments: func(context.Context, string, int64) ([]map[string]any, error) {
			return s.comments, nil
		},
		postPRComment: func(_ context.Context, _ string, number int64, body string) (*int64, error) {
			if s.fail {
				return nil, &ForgeError{503, "发评论"}
			}
			s.calls = append(s.calls, "post "+pyStr(number))
			s.bodies = append(s.bodies, body)
			id := int64(101)
			return &id, nil
		},
		updatePRComment: func(_ context.Context, _ string, number, commentID int64, body string) (bool, error) {
			if s.fail {
				return false, &ForgeError{503, "改评论"}
			}
			s.calls = append(s.calls, "patch "+pyStr(number)+" "+pyStr(commentID))
			s.bodies = append(s.bodies, body)
			return true, nil
		},
	}
	return s
}

func wantNoCalls(t *testing.T, forge *wbStubForge) {
	t.Helper()
	if len(forge.calls) != 0 {
		t.Fatalf("不该动平台，实际调了: %v", forge.calls)
	}
}

func TestMarkerIsOnePerTrigger(t *testing.T) {
	wantEqual(t, "marker(27, 12)", MarkerFor(27, i64p(12)), "<!-- CI-BOT:pr-27-r12 -->")
	wantEqual(t, "marker(27, None)", MarkerFor(27, nil), "<!-- CI-BOT:pr-27-rx -->")
	if MarkerFor(3, i64p(1)) == MarkerFor(3, i64p(2)) {
		t.Fatal("不同 run 编号的 marker 不该一样")
	}
}

func TestPhaseOf(t *testing.T) {
	wantEqual(t, "queued", PhaseOf("queued", nil), "queued")
	wantEqual(t, "action_required", PhaseOf("action_required", nil), "queued") // 等待放行也是一种排队
	wantEqual(t, "in_progress", PhaseOf("in_progress", nil), "running")
	wantEqual(t, "completed/success", PhaseOf("completed", "success"), "final")
	wantEqual(t, "completed/None", PhaseOf("completed", nil), "final")
	wantEqual(t, "不认识的状态", PhaseOf("weird", nil), "queued")
	for phase, level := range map[string]int{"queued": LevelQueued, "running": LevelRunning, "final": LevelFinal} {
		wantEqual(t, "LevelOf("+phase+")", LevelOf(phase), level)
	}
	wantEqual(t, "LevelOf(不认识的)", LevelOf("weird"), LevelQueued)
}

// wbRun：控制面 GET /v1/runs/{id} 的形状。
func wbRun(status string, conclusion any, extra map[string]any) map[string]any {
	jobStatus := "queued"
	if status == "completed" || status == "in_progress" {
		jobStatus = status
	}
	var jobConclusion any
	var completedAt any
	if jobStatus == "completed" {
		jobConclusion, completedAt = conclusion, "2026-12-03T02:01:05+00:00"
	}
	run := map[string]any{
		"run_id": "abc", "run_number": 12, "status": status, "conclusion": conclusion,
		"head_sha": "0123456789abcdef", "display_title": "feat: hello",
		"jobs": []any{map[string]any{
			"name": "hello", "status": jobStatus, "conclusion": jobConclusion,
			"started_at": "2026-12-03T02:00:00+00:00", "completed_at": completedAt,
		}},
	}
	for k, v := range extra {
		run[k] = v
	}
	return run
}

func TestRenderQueuedRunningFinal(t *testing.T) {
	queued := Render(wbRun("queued", nil, nil), 27, ".github/workflows/ci.yml", PhaseQueued, "")
	wantContains(t, "排队中评论的开头", queued, "**OHPCD CI** · run #12 · `.github/workflows/ci.yml`")
	wantContains(t, "排队中评论", queued, "排队中")
	wantContains(t, "排队中的作业行", queued, "| hello | ⏳ 排队中 | — |")
	wantContains(t, "尾部", queued, "0123456789 · feat: hello")
	if strings.Contains(queued, "查看详情") {
		t.Fatalf("没配公网地址不该有详情链接: %q", queued)
	}

	running := Render(wbRun("in_progress", nil, nil), 27, "w", PhaseRunning, "")
	wantContains(t, "运行中评论", running, "运行中")
	wantContains(t, "运行中的作业行", running, "| hello | 🏃 运行中 | — |")

	final := Render(wbRun("completed", "failure", map[string]any{"error": "boom"}), 27, "w", PhaseFinal, "https://ci.example.com/runs/")
	wantContains(t, "完成评论", final, "❌ 失败")
	wantContains(t, "完成的作业行", final, "| hello | ❌ 失败 | 1m05s |")
	wantContains(t, "错误块", final, "```\nboom\n```")
	wantContains(t, "详情链接", final, "[查看详情](https://ci.example.com/runs/abc)")
}

func TestRenderEdges(t *testing.T) {
	// 没有结论 / 不认识的结论原样给；别的类型按 str() 给
	wantContains(t, "没有结论", Render(wbRun("completed", nil, nil), 1, "w", PhaseFinal, ""), "❔ 未知")
	wantContains(t, "空结论", Render(wbRun("completed", "", nil), 1, "w", PhaseFinal, ""), "❔ 未知")
	wantContains(t, "不认识的结论", Render(wbRun("completed", "weird", nil), 1, "w", PhaseFinal, ""), "❔ weird")
	wantContains(t, "别的类型的结论", Render(wbRun("completed", json.Number("5"), nil), 1, "w", PhaseFinal, ""), "❔ 5")
	for conclusion, want := range map[string]string{
		"success": "✅ 成功", "cancelled": "🚫 已取消", "timed_out": "⏱ 超时", "skipped": "➖ 已跳过",
		"startup_failure": "💥 启动失败（workflow 写法不在支持范围内）",
	} {
		wantContains(t, "结论 "+conclusion, Render(wbRun("completed", conclusion, nil), 1, "w", PhaseFinal, ""), want)
	}
	// 整条评论的形状（排队、一个作业、没有详情链接）：逐字钉住
	wantEqual(t, "完整的排队评论", Render(wbRun("queued", nil, nil), 27, "w", PhaseQueued, ""),
		"**OHPCD CI** · run #12 · `w`\n\n⏳ 排队中\n\n| 作业 | 结论 | 耗时 |\n|---|---|---|\n| hello | ⏳ 排队中 | — |\n\n0123456789 · feat: hello")
	// 错误块截到 600 字（按字符，不按字节）；头 SHA 截到 10 字；没 run_id 时 f-string 给 None
	long := strings.Repeat("错", 700)
	body := Render(map[string]any{"status": "completed", "conclusion": "failure", "error": long, "head_sha": "0123456789abcdef"}, 1, "w", PhaseFinal, "https://ci.example.com/runs/")
	wantEqual(t, "错误块长度", strings.Count(body, "错"), 600)
	wantContains(t, "错误块两侧", body, "```\n"+strings.Repeat("错", 600)+"\n```")
	wantContains(t, "地址末尾的斜杠只留一个", body, "[查看详情](https://ci.example.com/runs/None)")
	// 没有 head_sha / 标题 / 作业：尾部是空行（和 Python 的 join 结果一致）
	empty := Render(map[string]any{"status": "queued"}, 1, "w", PhaseQueued, "")
	wantEqual(t, "缺字段的评论", empty, "**OHPCD CI** · run #None · `w`\n\n⏳ 排队中\n\n")
	// 作业不是对象：跳过（Python 那边会在 job.get 上抛 AttributeError）
	skipped := Render(map[string]any{"jobs": []any{"x", map[string]any{"name": "build"}}}, 1, "w", PhaseQueued, "")
	wantContains(t, "非对象作业被跳过", skipped, "| build | ⏳ 排队中 | — |")
	// 耗时：59 秒 / 整分 / 负数（时钟回拨照实给）/ 解析不了 → —
	wantEqual(t, "秒", seconds("2026-12-03T02:00:00Z", "2026-12-03T02:00:59Z"), "59s")
	wantEqual(t, "分秒", seconds("2026-12-03T02:00:00Z", "2026-12-03T02:01:05Z"), "1m05s")
	wantEqual(t, "没时区当 UTC", seconds("2026-12-03 02:00:00", "2026-12-03 02:01:05"), "1m05s")
	wantEqual(t, "带小数秒", seconds("2026-12-03T02:00:00.500Z", "2026-12-03T02:00:01.750Z"), "1s")
	wantEqual(t, "回拨", seconds("2026-12-03T02:01:05Z", "2026-12-03T02:00:00Z"), "-65s")
	wantEqual(t, "解析不了", seconds("昨天", "2026-12-03T02:01:05Z"), "—")
	wantEqual(t, "缺一端", seconds(nil, "2026-12-03T02:01:05Z"), "—")
	wantEqual(t, "空串", seconds("", "2026-12-03T02:01:05Z"), "—")
	wantEqual(t, "数字 0 是假值", seconds(0, "2026-12-03T02:01:05Z"), "—")
}

func TestRenderHintsWhenApprovalIsNeeded(t *testing.T) {
	body := Render(wbRun("action_required", nil, nil), 27, "w", PhaseQueued, "")
	wantContains(t, "等待放行的评论", body, "等待放行")
	wantContains(t, "等待放行的作业行", body, "| hello | ⏳ 排队中 | — |")
}

func TestWithMarkers(t *testing.T) {
	wantEqual(t, "with_markers", WithMarkers("正文\n\n", "<!-- CI-BOT:x -->", 2), "正文\n\n<!-- LVL:2 -->\n<!-- CI-BOT:x -->")
	wantEqual(t, "空正文", WithMarkers(" \n\t", "<!-- CI-BOT:x -->", 0), "\n\n<!-- LVL:0 -->\n<!-- CI-BOT:x -->")
}

func TestUpsertPostsOnceThenPatches(t *testing.T) {
	ctx := context.Background()
	forge := newWbStubForge()
	marker := MarkerFor(27, i64p(12))
	got, err := Upsert(ctx, forge, "a/b", 27, marker, "排队", LevelQueued)
	wantNoError(t, "第一次 upsert", err)
	wantEqual(t, "第一次", got, "posted")
	wantEqual(t, "调用", forge.calls, []string{"post 27"})
	wantEqual(t, "发出去的正文", forge.bodies[0], "排队\n\n<!-- LVL:0 -->\n"+marker)

	forge.comments = []map[string]any{{"id": int64(101), "body": WithMarkers("排队", marker, 0)}}
	got, err = Upsert(ctx, forge, "a/b", 27, marker, "跑", LevelRunning)
	wantNoError(t, "第二次 upsert", err)
	wantEqual(t, "第二次", got, "updated")
	wantEqual(t, "最后一次调用", forge.calls[len(forge.calls)-1], "patch 27 101")
	wantEqual(t, "改成的正文", forge.bodies[len(forge.bodies)-1], "跑\n\n<!-- LVL:1 -->\n"+marker)

	forge.comments = []map[string]any{{"id": int64(101), "body": WithMarkers("跑", marker, 1)}}
	got, err = Upsert(ctx, forge, "a/b", 27, marker, "完", LevelFinal)
	wantNoError(t, "第三次 upsert", err)
	wantEqual(t, "第三次", got, "updated")
	// 同一等级再来一次：不改（已经是这个等级了）
	forge.comments = []map[string]any{{"id": int64(101), "body": WithMarkers("完", marker, 2)}}
	got, err = Upsert(ctx, forge, "a/b", 27, marker, "完（重复）", LevelFinal)
	wantNoError(t, "第四次 upsert", err)
	wantEqual(t, "同级重复", got, "skipped")
}

func TestLowerLevelNeverOverwritesAHigherOne(t *testing.T) {
	ctx := context.Background()
	marker := MarkerFor(27, i64p(12))
	forge := newWbStubForge(map[string]any{"id": int64(7), "body": WithMarkers("完", marker, 2)})
	for _, c := range []struct {
		level int
		body  string
	}{{LevelQueued, "迟到"}, {LevelRunning, "迟到"}, {LevelFinal, "又完"}} {
		got, err := Upsert(ctx, forge, "a/b", 27, marker, c.body, c.level)
		wantNoError(t, "upsert", err)
		wantEqual(t, "等级 "+pyStr(c.level), got, "skipped")
	}
	wantNoCalls(t, forge)
	// 已有评论没带等级标记（旧网关发的那种）：按 -1 级算，这次只要 ≥ 0 就覆盖
	forge = newWbStubForge(map[string]any{"id": int64(7), "body": "旧网关 " + marker})
	got, err := Upsert(ctx, forge, "a/b", 27, marker, "x", 0)
	wantNoError(t, "upsert", err)
	wantEqual(t, "没等级标记", got, "updated")
	// 标记里的等级大到溢出：按很高算，不覆盖（Python 那边是任意精度整数，结果一样）
	forge = newWbStubForge(map[string]any{"id": int64(7), "body": strings.Replace(WithMarkers("x", marker, 0), "LVL:0", "LVL:99999999999", 1)})
	got, err = Upsert(ctx, forge, "a/b", 27, marker, "y", 2)
	wantNoError(t, "upsert", err)
	wantEqual(t, "等级溢出", got, "skipped")
}

func TestOtherRunsCommentsAreLeftAlone(t *testing.T) {
	ctx := context.Background()
	forge := newWbStubForge(
		map[string]any{"id": int64(1), "body": "人写的"},
		map[string]any{"id": int64(2), "body": WithMarkers("别的 run", MarkerFor(27, i64p(11)), 2)},
		map[string]any{"id": int64(3), "body": WithMarkers("旧网关", "", 2)}, // 没我们的 marker
	)
	got, err := Upsert(ctx, forge, "a/b", 27, MarkerFor(27, i64p(12)), "x", 1)
	wantNoError(t, "upsert", err)
	wantEqual(t, "结果", got, "posted")
	wantEqual(t, "调用", forge.calls, []string{"post 27"})
}

func TestCommentWithoutAnIdIsNotPatched(t *testing.T) {
	ctx := context.Background()
	marker := MarkerFor(27, i64p(12))
	forge := newWbStubForge(map[string]any{"body": WithMarkers("x", marker, 2)})
	// 没有 id 改不了：宁可重发一条，也不在 PATCH 时才炸
	got, err := Upsert(ctx, forge, "a/b", 27, marker, "y", 1)
	wantNoError(t, "upsert", err)
	wantEqual(t, "结果", got, "posted")
	// id 是浮点 / 字符串 / 空 也不算（Python 的 isinstance(x, int)）
	for _, id := range []any{json.Number("101.0"), "101", nil} {
		forge = newWbStubForge(map[string]any{"id": id, "body": WithMarkers("x", marker, 2)})
		got, err = Upsert(ctx, forge, "a/b", 27, marker, "y", 1)
		wantNoError(t, "upsert", err)
		wantEqual(t, "id = "+pyRepr(id), got, "posted")
	}
	// id 是整数：改
	for _, id := range []any{json.Number("101"), int64(101)} {
		forge = newWbStubForge(map[string]any{"id": id, "body": WithMarkers("x", marker, 0)})
		got, err = Upsert(ctx, forge, "a/b", 27, marker, "y", 1)
		wantNoError(t, "upsert", err)
		wantEqual(t, "整数 id "+pyRepr(id), got, "updated")
		wantEqual(t, "调用", forge.calls, []string{"patch 27 101"})
	}
	// 多条里带 marker 的那条不是第一条：跳过前面的照常找，取第一条带 marker 的
	forge = newWbStubForge(
		map[string]any{"id": int64(1), "body": "人写的"},
		map[string]any{"id": json.Number("5"), "body": WithMarkers("x", marker, 0)},
		map[string]any{"id": int64(9), "body": WithMarkers("x", marker, 2)},
	)
	got, err = Upsert(ctx, forge, "a/b", 27, marker, "y", 1)
	wantNoError(t, "upsert", err)
	wantEqual(t, "第二条才是", got, "updated")
	wantEqual(t, "调用", forge.calls, []string{"patch 27 5"})
	// 评论正文不是字符串：按 str() 转了再找
	forge = newWbStubForge(map[string]any{"id": int64(4), "body": nil})
	got, err = Upsert(ctx, forge, "a/b", 27, marker, "y", 1)
	wantNoError(t, "upsert", err)
	wantEqual(t, "正文为空", got, "posted")
}

func TestPlatformErrorsPropagate(t *testing.T) {
	ctx := context.Background()
	forge := newWbStubForge()
	forge.fail = true
	_, err := Upsert(ctx, forge, "a/b", 27, "m", "x", 0)
	wantError(t, "发评论失败", "ForgeError", err)
	// 列评论 / 改评论失败同样原样抛（回写循环按可重试处理）
	listErr := newWbStubForge()
	listErr.stubForge.listPRComments = func(context.Context, string, int64) ([]map[string]any, error) {
		return nil, &ForgeError{502, "列评论"}
	}
	_, err = Upsert(ctx, listErr, "a/b", 27, "m", "x", 0)
	wantError(t, "列评论失败", "ForgeError", err)
	patchErr := newWbStubForge(map[string]any{"id": int64(1), "body": WithMarkers("x", "m", 0)})
	patchErr.fail = true
	_, err = Upsert(ctx, patchErr, "a/b", 27, "m", "x", 2)
	wantError(t, "改评论失败", "ForgeError", err)
}
