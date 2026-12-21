package ingress

// 引擎：投递 → 控制面 run → 回写。
// 控制面是假的，托管平台是本地目录；断言只看账本、假控制面收到的调用和本地评论日志。

import (
	"context"
	"crypto/sha1"
	"encoding/hex"
	"errors"
	"strconv"
	"strings"
	"testing"
)

// runDue：引擎处理一格到期投递，返回拿到的条数。
func runDue(h *harness) int { return h.engine.ProcessDue(testCtx) }

func writebackDue(h *harness) int { return h.engine.WritebackDue(testCtx) }

// setNextAttempt：把一条投递的重试时间拨到「立刻」（等真退避太慢）。
func setNextAttempt(t *testing.T, h *harness, did string) {
	t.Helper()
	wantNoError(t, "清 "+did+" 的 next_attempt_at", h.store.SetDelivery(did, map[string]any{"next_attempt_at": float64(0)}))
}

// commentBody：某个 PR 当前那一条评论的正文。
func commentBody(t *testing.T, h *harness, number int64) string {
	t.Helper()
	comments := prComments(t, h, number)
	if len(comments) != 1 {
		t.Fatalf("PR %d 现在有 %d 条评论（要 1 条）", number, len(comments))
	}
	body, ok := comments[0]["body"].(string)
	if !ok {
		t.Fatalf("评论正文不是字符串: %s", pyRepr(comments[0]["body"]))
	}
	return body
}

// byWriter：note_rebuild 夹具，评论人换成指定的人。
func byWriter(t *testing.T, username string) map[string]any {
	t.Helper()
	payload := fixture(t, "note_rebuild")
	payload["user"].(map[string]any)["username"] = username
	return payload
}

// dispatchText：手动触发的返回按接口上的样子写出来（键序也在内）。
func dispatchText(t *testing.T, v any) string {
	t.Helper()
	text, err := pyDumps(v)
	if err != nil {
		t.Fatalf("序列化 %T: %v", v, err)
	}
	return text
}

// noComments：这一轮没打平台 API。
func noComments(t *testing.T, h *harness) {
	t.Helper()
	if n := len(commentEvents(t, h)); n != 0 {
		t.Fatalf("不该打平台 API，日志里有 %d 条评论事件", n)
	}
}

func TestPushCreatesRunsAndNeverWritesBack(t *testing.T) {
	h := newHarness(t, nil)
	feedFixture(t, h, "push", "push-1")
	tick(t, h)
	row := wantState(t, h, "push-1", "submitted")
	// release.yml 只配了 tags：分支的 push 不触发（控制面按 on: 判）——不建 run，原因记在账本里
	wantReason(t, "push-1", row.Reason, ".github/workflows/ci.yml: #1 created; .github/workflows/release.yml: branches")
	call := h.control.created[0]
	wantEqual(t, "provider", call["provider"], "atomgit") // 控制面按 (provider, owner/repo) 登记
	wantEqual(t, "repo", call["repo"], testRepo)
	wantEqual(t, "path", call["path"], ciWorkflow)
	wantContains(t, "content", pyStr(call["content"]), "hello from ohpcd")
	ev := eventOf(t, call)
	wantEqual(t, "name", ev["name"], "push")
	wantEqual(t, "ref", ev["ref"], "refs/heads/main")
	wantEqual(t, "head_sha", ev["head_sha"], pushHead)
	wantEqual(t, "delivery_id", ev["delivery_id"], "push-1")
	wantJSON(t, "changed_files", ev["changed_files"], []string{"src/main.c", "README.md"})
	// push 事件没有 PR 可评论：跑完直接收口，不打平台 API
	h.control.finish("run-1", "success")
	writebackDue(h)
	run := mustRun(t, h, "run-1")
	wantEqual(t, "writeback", run.Writeback, "skipped")
	wantEqual(t, "detail", deref(run.Detail), "no_pull_request")
	noComments(t, h)
}

// 评论按提交合并：一个提交一条评论、总览行 + 每个 workflow 一行（见 writeback_commit_test.go）。
func TestPullRequestLifecycleUpdatesOneComment(t *testing.T) {
	h := newHarness(t, nil)
	feedFixture(t, h, "merge_request_open", "mr-1")
	tick(t, h)
	wantState(t, h, "mr-1", "submitted")
	ev := lastEvent(t, h)
	wantEqual(t, "name", ev["name"], "pull_request")
	wantEqual(t, "action", ev["action"], "opened")
	wantBool(t, "fork", ev["fork"], false)
	wantBool(t, "write_access", ev["write_access"], true) // zhangsan 在 local_writers 里
	wantNumber(t, "raw.pull_request.number", obj(obj(ev["raw"])["pull_request"])["number"], 27)
	wantEqual(t, "pr_head", prHead(t, h, 27), prHead1)

	writebackDue(h) // 排队中
	body := commentBody(t, h, 27)
	wantContains(t, "评论", body, "⏳ 检查进行中")
	wantContains(t, "评论", body, "| `.github/workflows/ci.yml` #1 | ⏳ 排队中 | — |")
	if !strings.HasSuffix(body, "<!-- LVL:0 -->\n"+CommitMarker(27, prHead1)) {
		t.Fatalf("评论结尾不对: %q", body)
	}
	wantEqual(t, "writeback", mustRun(t, h, "run-1").Writeback, "pending")

	writebackDue(h) // 状态没变：不打平台 API
	if n := len(commentEvents(t, h)); n != 1 {
		t.Fatalf("状态没变却又打了平台 API（%d 条事件）", n)
	}

	h.control.start("run-1")
	writebackDue(h) // 运行中：改同一条
	body = commentBody(t, h, 27)
	wantContains(t, "评论", body, "🏃 运行中")
	wantContains(t, "评论", body, "<!-- LVL:1 -->")

	h.control.finish("run-1", "success")
	writebackDue(h) // 已完成：改同一条，台账收口
	body = commentBody(t, h, 27)
	wantContains(t, "评论", body, "✅ 全部通过")
	wantContains(t, "评论", body, "| `.github/workflows/ci.yml` #1 | ✅ 成功 | — |")
	wantContains(t, "评论", body, "<!-- LVL:2 -->")
	run := mustRun(t, h, "run-1")
	wantEqual(t, "writeback", run.Writeback, "done")
	wantEqual(t, "phase", run.Phase, PhaseFinal)
	wantEqual(t, "status", deref(run.Status), "completed")
	wantEqual(t, "conclusion", deref(run.Conclusion), "success")
	wantEqual(t, "ops", ops(commentEvents(t, h)), []string{"post", "patch", "patch"})
}

func TestNewHeadSHAIsSynchronizeAndSupersedesTheOpenRun(t *testing.T) {
	h := newHarness(t, nil)
	feedFixture(t, h, "merge_request_open", "mr-1")
	tick(t, h)
	feedFixture(t, h, "merge_request_update", "mr-2")
	tick(t, h)
	ev := lastEvent(t, h)
	wantEqual(t, "action", ev["action"], "synchronize")
	wantEqual(t, "head_sha", ev["head_sha"], prHead2)
	wantEqual(t, "cancelled", h.control.cancelled, []string{"run-1"})
	wantEqual(t, "run-1.conclusion", deref(mustRun(t, h, "run-1").Conclusion), "cancelled")
	wantEqual(t, "pr_head", prHead(t, h, 27), prHead2)
}

// openThenUpdate：先一条 open、再一条新提交的 update（各处理一格）。
func openThenUpdate(t *testing.T, h *harness) {
	t.Helper()
	for _, c := range []struct{ name, did string }{{"merge_request_open", "mr-1"}, {"merge_request_update", "mr-2"}} {
		feedFixture(t, h, c.name, c.did)
		tick(t, h)
	}
}

func TestACancelledRunIsNotCancelledAgain(t *testing.T) {
	h := newHarness(t, nil)
	openThenUpdate(t, h)
	feed(t, h, "note-1", "Note Hook", byWriter(t, "zhangsan"))
	tick(t, h) // 同一 SHA 重跑：run-1（旧 SHA）已经取消过，不再取消
	wantEqual(t, "cancelled", h.control.cancelled, []string{"run-1"})
}

func TestSameHeadSHAUpdateIsEditedAndKeepsTheOpenRun(t *testing.T) {
	h := newHarness(t, nil)
	feedFixture(t, h, "merge_request_open", "mr-1")
	tick(t, h)
	feedFixture(t, h, "merge_request_update_same_sha", "mr-2")
	tick(t, h)
	ev := lastEvent(t, h)
	wantEqual(t, "action", ev["action"], "edited")
	wantEqual(t, "head_sha", ev["head_sha"], prHead1)
	if len(h.control.cancelled) != 0 {
		t.Fatalf("同一 SHA 不该取消任何 run: %s", pyRepr(h.control.cancelled))
	}
}

func TestRetryDoesNotRewriteTheEvent(t *testing.T) {
	// update 事件提交失败进重试：重试那一次必须还是 synchronize（头 SHA 不能记早了）。
	h := newHarness(t, nil)
	feedFixture(t, h, "merge_request_open", "mr-1")
	tick(t, h)
	h.control.failTimes = 1
	feedFixture(t, h, "merge_request_update", "mr-2")
	tick(t, h)
	row := wantState(t, h, "mr-2", "retry")
	wantEqual(t, "attempts", row.Attempts, int64(1))
	wantContains(t, "mr-2.reason", deref(row.Reason), "模拟控制面不可用")
	if !(row.NextAttemptAt > nowTS()) {
		t.Fatalf("next_attempt_at = %v，应当在现在（%v）之后", row.NextAttemptAt, nowTS())
	}
	if n := runDue(h); n != 0 {
		t.Fatalf("没到期不该处理，处理了 %d 条", n)
	}
	setNextAttempt(t, h, "mr-2")
	tick(t, h)
	ev := lastEvent(t, h)
	wantEqual(t, "action", ev["action"], "synchronize")
	wantEqual(t, "head_sha", ev["head_sha"], prHead2)
	wantState(t, h, "mr-2", "submitted")
	wantEqual(t, "cancelled", h.control.cancelled, []string{"run-1"})
	wantEqual(t, "pr_head", prHead(t, h, 27), prHead2)
}

func TestLateOlderEventDoesNotMoveTheHeadBack(t *testing.T) {
	// 发送方重投 / 乱序：比已记的旧的事件不建 run，也不把 PR 头 SHA 拨回去。
	h := newHarness(t, nil)
	feedFixture(t, h, "merge_request_update", "mr-2")
	tick(t, h)
	feedFixture(t, h, "merge_request_open", "mr-1-late")
	tick(t, h)
	row := wantState(t, h, "mr-1-late", "ignored")
	wantReason(t, "mr-1-late", row.Reason, "stale_event")
	wantEqual(t, "pr_head", prHead(t, h, 27), prHead2)
	wantEqual(t, "runs", len(h.control.runs), 1)
	// 没带时间的旧事件拦不住（拿不准就不拦）：照常处理
	undated := fixture(t, "merge_request_open")
	oa := undated["object_attributes"].(map[string]any)
	delete(oa, "updated_at")
	oa["last_commit"].(map[string]any)["id"] = prHead1
	feed(t, h, "mr-undated", "Merge Request Hook", undated)
	tick(t, h)
	wantState(t, h, "mr-undated", "submitted")
}

func TestParseTimeAcceptsCommonISOForms(t *testing.T) {
	want, ok := parseTime(updatedAt)
	if !ok {
		t.Fatalf("_parse_time(%q) 解析不了", updatedAt)
	}
	for _, when := range []string{"2026-12-03T02:40:00Z", "2026-12-03 02:40:00", "2026-12-03T02:40:00+00:00"} {
		got, ok := parseTime(when) // 同一时刻的三种写法（没有时区的当 UTC）
		if !ok || !got.Equal(want) {
			t.Errorf("_parse_time(%q) = %v, %v；要等于 _parse_time(%q) = %v", when, got, ok, updatedAt, want)
		}
	}
	for _, bad := range []string{"yesterday", ""} {
		if got, ok := parseTime(bad); ok {
			t.Errorf("_parse_time(%q) = %v，要 None", bad, got)
		}
	}
}

func TestForkAndNonWriterPullRequestsNeedApproval(t *testing.T) {
	h := newHarness(t, nil)
	forked := fixture(t, "merge_request_open")
	obj(forked["object_attributes"])["source_project_id"] = int64(999)
	feed(t, h, "mr-fork", "", forked)
	tick(t, h)
	ev := lastEvent(t, h)
	wantBool(t, "fork", ev["fork"], true)
	wantBool(t, "write_access", ev["write_access"], false)

	outsider := fixture(t, "merge_request_open")
	oa := outsider["object_attributes"].(map[string]any)
	oa["iid"] = int64(28)
	oa["author"].(map[string]any)["username"] = "stranger"
	feed(t, h, "mr-stranger", "", outsider)
	tick(t, h)
	ev = lastEvent(t, h)
	// 权限按 PR 作者判（代码是谁写的），不按触发人
	wantBool(t, "write_access", ev["write_access"], false)
	wantEqual(t, "raw.pull_request.user.login", obj(obj(obj(ev["raw"])["pull_request"])["user"])["login"], "stranger")
}

// wantUnknown：事件体里 write_access 这个键在，值是 None（控制面：未知 = 要放行）。
func wantUnknown(t *testing.T, ev map[string]any) {
	t.Helper()
	v, has := ev["write_access"]
	if !has || v != nil {
		t.Fatalf("write_access = %s（键在不在：%v；要 None）", pyRepr(v), has)
	}
}

func TestUnknownPermissionStaysUnknown(t *testing.T) {
	h := newHarness(t, nil)
	var seen []string
	h.forge.userPermission = func(_ context.Context, _, username string) (*string, error) {
		seen = append(seen, username)
		return nil, nil
	}
	feedFixture(t, h, "merge_request_open", "mr-1")
	tick(t, h)
	wantEqual(t, "seen", seen, []string{"zhangsan"})
	wantUnknown(t, lastEvent(t, h))
}

func TestPermissionLookupFailureIsNotAPermission(t *testing.T) {
	h := newHarness(t, nil)
	h.forge.userPermission = func(context.Context, string, string) (*string, error) {
		return nil, &ForgeError{403, "collaborators"}
	}
	feedFixture(t, h, "merge_request_open", "mr-1")
	tick(t, h)
	wantUnknown(t, lastEvent(t, h))
}

func TestRebuildRerunsTheLatestHeadForWritersOnly(t *testing.T) {
	h := newHarness(t, nil)
	openThenUpdate(t, h)

	feedFixture(t, h, "note_rebuild", "note-1") // lisi 不在 writers 里
	tick(t, h)
	row := wantState(t, h, "note-1", "ignored")
	wantReason(t, "note-1", row.Reason, "unauthorized:lisi")
	wantEqual(t, "runs", len(h.control.runs), 2)

	feed(t, h, "note-2", "Note Hook", byWriter(t, "zhangsan"))
	tick(t, h)
	wantState(t, h, "note-2", "submitted")
	ev := lastEvent(t, h)
	wantEqual(t, "head_sha", ev["head_sha"], prHead2)
	wantEqual(t, "delivery_id", ev["delivery_id"], "note-2")
	wantEqual(t, "action", ev["action"], "synchronize")
}

func TestRebuildUsesTheNewestHeadEvenIfThatPushDidNotTrigger(t *testing.T) {
	h := newHarness(t, nil)
	feedFixture(t, h, "merge_request_open", "mr-1")
	tick(t, h)
	h.control.declined = map[string]bool{ciWorkflow: true, releaseWorkflow: true}
	feedFixture(t, h, "merge_request_update", "mr-2")
	tick(t, h) // 新提交一个 workflow 都没触发（on: 不匹配）
	wantEqual(t, "runs", len(h.control.runs), 1)
	wantReason(t, "mr-2", mustDelivery(t, h, "mr-2").Reason,
		".github/workflows/ci.yml: declined; .github/workflows/release.yml: declined")
	h.control.declined = map[string]bool{releaseWorkflow: true}
	feed(t, h, "note-1", "Note Hook", byWriter(t, "zhangsan"))
	tick(t, h)
	ev := lastEvent(t, h)
	wantEqual(t, "head_sha", ev["head_sha"], prHead2)
	wantEqual(t, "action", ev["action"], "synchronize")
	wantEqual(t, "runs", len(h.control.runs), 2)
}

func TestTagPushRunsTheReleaseWorkflowOnly(t *testing.T) {
	h := newHarness(t, nil)
	feedFixture(t, h, "tag_push", "tag-1")
	tick(t, h)
	n := 0
	for _, c := range h.control.created {
		if strings.HasSuffix(pyStr(c["path"]), "release.yml") {
			n++
		}
	}
	wantEqual(t, "release.yml 被建的次数", n, 1)
	ev := lastEvent(t, h)
	wantEqual(t, "ref", ev["ref"], "refs/tags/v1.0.0")
	if _, has := ev["changed_files"]; has {
		t.Fatal("标签的 push 不该带 changed_files")
	}
	// ci.yml 只配了 branches：标签的 push 不触发，照样算提交成功
	wantReason(t, "tag-1", mustDelivery(t, h, "tag-1").Reason,
		".github/workflows/ci.yml: tags; .github/workflows/release.yml: #1 created")
	wantEqual(t, "runs", len(h.control.runs), 1)
	for _, run := range h.control.runs {
		wantEqual(t, "workflow_path", run["workflow_path"], releaseWorkflow)
	}
}

func TestRebuildWithoutAPriorEventIsIgnored(t *testing.T) {
	h := newHarness(t, nil)
	feed(t, h, "note-1", "Note Hook", byWriter(t, "zhangsan")) // 有权限的人
	tick(t, h)
	wantReason(t, "note-1", mustDelivery(t, h, "note-1").Reason, "no_prior_pull_request_event")
	wantEqual(t, "created", len(h.control.created), 0)
}

func TestRepoWithoutWorkflowsIsIgnored(t *testing.T) {
	h := newHarness(t, nil)
	payload := fixture(t, "push")
	obj(payload["repository"])["full_name"] = "ohpcd-demo/empty"
	obj(payload["project"])["path_with_namespace"] = "ohpcd-demo/empty"
	feed(t, h, "push-empty", "", payload)
	tick(t, h)
	row := wantState(t, h, "push-empty", "ignored")
	wantReason(t, "push-empty", row.Reason, "no_workflows:.github/workflows")
	wantEqual(t, "created", len(h.control.created), 0)
}

func TestCommentsWithoutACommandNeverReachTheControlPlane(t *testing.T) {
	h := newHarness(t, nil)
	plain := fixture(t, "note_rebuild")
	obj(plain["object_attributes"])["note"] = "看起来不错"
	bot := fixture(t, "note_rebuild")
	obj(bot["object_attributes"])["note"] = "<!-- CI-BOT:pr-27-r1 --> 已完成"
	feed(t, h, "note-plain", "", plain)
	feed(t, h, "note-bot", "", bot)
	tick(t, h)
	wantReason(t, "note-plain", mustDelivery(t, h, "note-plain").Reason, "no_command")
	wantReason(t, "note-bot", mustDelivery(t, h, "note-bot").Reason, "bot_comment")
	wantEqual(t, "created", len(h.control.created), 0)
}

// 等级是排队（0）：评论按提交合并，总览行写「等待确认」并带一句说明。
func TestActionRequiredRunIsWrittenAsQueuedWithAHint(t *testing.T) {
	h := newHarness(t, nil)
	feedFixture(t, h, "merge_request_open", "mr-1")
	tick(t, h)
	h.control.runs["run-1"]["status"] = "action_required"
	writebackDue(h)
	body := commentBody(t, h, 27)
	wantContains(t, "评论", body, "⏳ 等待确认")
	wantContains(t, "评论", body, waitingNote)
	wantContains(t, "评论", body, "| `.github/workflows/ci.yml` #1 | ⏳ 等待确认 | — |")
	wantContains(t, "评论", body, "<!-- LVL:0 -->")
	wantEqual(t, "writeback", mustRun(t, h, "run-1").Writeback, "pending")
}

// rejectComments：发评论一律报这个错。
func rejectComments(err error) func(context.Context, string, int64, string) (*int64, error) {
	return func(context.Context, string, int64, string) (*int64, error) { return nil, err }
}

func TestWritebackPlatformRejectionGivesUpAfterAFewTries(t *testing.T) {
	h := newHarness(t, nil)
	feedFixture(t, h, "merge_request_open", "mr-1")
	tick(t, h)
	h.forge.postPRComment = rejectComments(&ForgeError{403, "发评论"})
	for i := 0; i < writebackMaxRejections-1; i++ {
		writebackDue(h)
	}
	wantEqual(t, "writeback", mustRun(t, h, "run-1").Writeback, "pending")
	writebackDue(h)
	run := mustRun(t, h, "run-1")
	wantEqual(t, "writeback", run.Writeback, "failed")
	wantContains(t, "detail", deref(run.Detail), "发评论")
	if n := writebackDue(h); n != 0 {
		t.Fatalf("回写已放弃，不该再捞起来（拿到 %d 条）", n)
	}
}

func TestWritebackTransientFailureWaitsAFullHourBeforeGivingUp(t *testing.T) {
	// 平台 5xx / 限流不等于「这条 run 回不去了」：按连续失败的时长收手，不按次数。
	h := newHarness(t, nil)
	feedFixture(t, h, "merge_request_open", "mr-1")
	tick(t, h)
	h.forge.postPRComment = rejectComments(&ForgeError{503, "发评论"})
	for i := 0; i < 60; i++ {
		writebackDue(h)
	}
	wantEqual(t, "writeback", mustRun(t, h, "run-1").Writeback, "pending")
	// 把首次失败拨到一小时前：再失败一次就该收手了
	h.engine.wbFailures["run-1"] = &wbFailure{first: nowTS() - writebackGiveupSeconds - 1, count: 60}
	writebackDue(h)
	wantEqual(t, "writeback", mustRun(t, h, "run-1").Writeback, "failed")
}

func TestWritebackGivesUpAtOnceIfTheControlPlaneLostTheRun(t *testing.T) {
	h := newHarness(t, nil)
	feedFixture(t, h, "merge_request_open", "mr-1")
	tick(t, h)
	h.control.getRun = func(context.Context, string) (map[string]any, error) {
		return nil, &ControlError{404, "run not found"}
	}
	writebackDue(h)
	run := mustRun(t, h, "run-1")
	wantEqual(t, "writeback", run.Writeback, "failed")
	wantContains(t, "detail", deref(run.Detail), "404")
	if n := writebackDue(h); n != 0 {
		t.Fatalf("回写已放弃，不该再捞起来（拿到 %d 条）", n)
	}
}

func TestWritebackSurvivesAControlPlaneRestart(t *testing.T) {
	h := newHarness(t, nil)
	feedFixture(t, h, "merge_request_open", "mr-1")
	tick(t, h)
	h.control.getRun = func(context.Context, string) (map[string]any, error) {
		return nil, &ControlError{0, "ConnectError"}
	}
	for i := 0; i < 60; i++ {
		writebackDue(h)
	}
	wantEqual(t, "writeback", mustRun(t, h, "run-1").Writeback, "pending")
	h.control.getRun = nil // 控制面回来了
	h.control.finish("run-1", "success")
	writebackDue(h)
	wantContains(t, "评论", commentBody(t, h, 27), "成功")
	wantEqual(t, "writeback", mustRun(t, h, "run-1").Writeback, "done")
}

// poisonControl：对某一条投递建 run 时冒出一个没预料的错。
type poisonControl struct {
	*fakeControl
	poison string
}

func (c *poisonControl) CreateRun(ctx context.Context, provider, repo string, event map[string]any, workflowPath, workflowContent, tenantID string) (bool, any, any, bool, error) {
	if pyStr(event["delivery_id"]) == c.poison {
		return false, nil, nil, false, errors.New("炸了")
	}
	return c.fakeControl.CreateRun(ctx, provider, repo, event, workflowPath, workflowContent, tenantID)
}

func TestACrashingDeliveryFailsAloneAndDoesNotBlockTheQueue(t *testing.T) {
	// 一条投递出了没预料的错：只让它自己失败，排在后面的照常处理。
	h := newHarness(t, nil)
	h.engine.control = &poisonControl{fakeControl: h.control, poison: "poison"}
	feedFixture(t, h, "push", "poison")
	feedFixture(t, h, "push", "after-poison")
	tick(t, h)
	row := wantState(t, h, "poison", "failed")
	if reason := deref(row.Reason); !strings.HasPrefix(reason, "internal_error: ") || !strings.Contains(reason, "炸了") {
		t.Fatalf("poison 的 reason = %q（要 internal_error: …: 炸了）", reason)
	}
	wantState(t, h, "after-poison", "submitted")
	wantEqual(t, "runs", len(h.control.runs), 1)
	if n := runDue(h); n != 0 {
		t.Fatalf("坏的那条不该再被捞起来（拿到 %d 条）", n)
	}
}

func TestMalformedPayloadFailsWithoutRetrying(t *testing.T) {
	h := newHarness(t, nil)
	broken := fixture(t, "merge_request_open")
	obj(broken["object_attributes"])["iid"] = "not-a-number"
	feed(t, h, "mr-bad", "", broken)
	tick(t, h)
	row := wantState(t, h, "mr-bad", "failed")
	if reason := deref(row.Reason); !strings.HasPrefix(reason, "bad_payload") {
		t.Fatalf("mr-bad 的 reason = %q（要 bad_payload 开头）", reason)
	}
	if n := runDue(h); n != 0 {
		t.Fatalf("坏载荷不重试（拿到 %d 条）", n)
	}
	wantEqual(t, "created", len(h.control.created), 0)
}

func TestSubObjectsOfTheWrongTypeDoNotCrash(t *testing.T) {
	h := newHarness(t, nil)
	odd := fixture(t, "merge_request_open")
	obj(odd["object_attributes"])["last_commit"] = "c3d4e5f6" // 平台把对象换成了字符串
	feed(t, h, "mr-odd", "", odd)
	tick(t, h)
	row := wantState(t, h, "mr-odd", "ignored")
	wantReason(t, "mr-odd", row.Reason, "missing_head_sha")
}

func TestRebuildDoesNotUseAStaleEventAsItsBlueprint(t *testing.T) {
	h := newHarness(t, nil)
	openThenUpdate(t, h)
	feedFixture(t, h, "merge_request_open", "mr-1-late") // 晚到的旧事件：头 SHA 过时
	tick(t, h)
	wantReason(t, "mr-1-late", mustDelivery(t, h, "mr-1-late").Reason, "stale_event")
	feed(t, h, "note-1", "Note Hook", byWriter(t, "zhangsan"))
	tick(t, h)
	wantEqual(t, "head_sha", lastEvent(t, h)["head_sha"], prHead2)
}

func TestControlPlaneOutageBacksOffThenGivesUp(t *testing.T) {
	h := newHarness(t, nil)
	feedFixture(t, h, "push", "push-1")
	h.control.failTimes = maxAttempts
	tick(t, h)
	for i := 0; i < maxAttempts-1; i++ {
		wantState(t, h, "push-1", "retry")
		setNextAttempt(t, h, "push-1")
		tick(t, h)
	}
	row := wantState(t, h, "push-1", "failed")
	wantEqual(t, "attempts", row.Attempts, int64(maxAttempts))
	wantContains(t, "push-1.reason", deref(row.Reason), "模拟控制面不可用")
	if n := runDue(h); n != 0 {
		t.Fatalf("放弃后不该再捞起来（拿到 %d 条）", n)
	}
}

// contentsDown：取 workflow 列表一律连不上（托管平台不可用）。
func contentsDown(context.Context, string, string, string) ([]string, error) {
	return nil, &ForgeError{0, "GET /contents: ConnectTimeout"}
}

func TestPlatformOutageFollowsTheBackoffSchedule(t *testing.T) {
	h := newHarness(t, nil)
	h.forge.listWorkflows = contentsDown
	feedFixture(t, h, "push", "push-1")
	tick(t, h)
	row := mustDelivery(t, h, "push-1")
	wantEqual(t, "state", row.State, "retry")
	wantEqual(t, "attempts", row.Attempts, int64(1))
	wantContains(t, "reason", deref(row.Reason), "ConnectTimeout")
	if d := row.NextAttemptAt - nowTS(); !(3.5 < d && d < 5) {
		t.Fatalf("next_attempt_at - now = %v（第一次失败等 4 秒）", d)
	}
}

func TestReplayRequeuesAFailedDelivery(t *testing.T) {
	h := newHarness(t, nil)
	h.forge.listWorkflows = contentsDown
	feedFixture(t, h, "push", "push-1")
	wantNoError(t, "改账本", h.store.SetDelivery("push-1", map[string]any{
		"attempts": int64(maxAttempts), "state": "failed", "reason": "x",
	}))
	ok, err := h.engine.Replay("push-1")
	if err != nil || !ok {
		t.Fatalf("replay(push-1) = %v, %v（要 True）", ok, err)
	}
	row := mustDelivery(t, h, "push-1")
	wantEqual(t, "state", row.State, "received")
	wantEqual(t, "attempts", row.Attempts, int64(0))
	wantNilPtr(t, "reason", row.Reason)
	tick(t, h)
	wantState(t, h, "push-1", "retry") // 平台还没恢复
	h.forge.listWorkflows = nil
	setNextAttempt(t, h, "push-1")
	tick(t, h)
	wantState(t, h, "push-1", "submitted")
	if ok, err := h.engine.Replay("nope"); err != nil || ok {
		t.Fatalf("replay(nope) = %v, %v（要 False）", ok, err)
	}
}

func TestInterruptedDispatchIsMarkedFailed(t *testing.T) {
	h := newHarness(t, nil)
	inserted, err := h.store.InsertDelivery(DeliveryInsert{
		DeliveryID: "d-x", Source: "dispatch", EventHeader: "workflow_dispatch", Payload: "{}",
	})
	if err != nil || !inserted {
		t.Fatalf("落投递 d-x: inserted=%v err=%v", inserted, err)
	}
	tick(t, h)
	row := wantState(t, h, "d-x", "failed")
	wantReason(t, "d-x", row.Reason, "interrupted_dispatch")
}

func TestDispatchSynthesizesWorkflowDispatch(t *testing.T) {
	h := newHarness(t, nil)
	out, err := h.engine.Dispatch(testCtx, testRepo, "main", "ci.yml", newOD("who", "tester"), "", "disp-1")
	wantNoError(t, "dispatch", err)
	sum := sha1.Sum([]byte("main"))
	head := hex.EncodeToString(sum[:]) // LocalForge 的假 SHA
	wantEqual(t, "返回", dispatchText(t, out),
		`{"delivery_id":"disp-1","head_sha":"`+head+`","runs":[{"workflow":".github/workflows/ci.yml","created":true,`+
			`"reason":null,"run_id":"run-1","run_number":1}],"created":1}`)
	wantEqual(t, "created", out.Created, 1)
	ev := lastEvent(t, h)
	wantEqual(t, "name", ev["name"], "workflow_dispatch")
	wantEqual(t, "ref", ev["ref"], "refs/heads/main")
	wantEqual(t, "inputs", dispatchText(t, ev["inputs"]), `{"who":"tester"}`)
	wantEqual(t, "delivery_id", ev["delivery_id"], "disp-1")
	wantState(t, h, "disp-1", "submitted")

	// 同一个幂等键再调一次：不新建，回上次的 run
	again, err := h.engine.Dispatch(testCtx, testRepo, "main", "ci.yml", nil, "", "disp-1")
	wantNoError(t, "再调一次", err)
	wantEqual(t, "再调的返回", dispatchText(t, again),
		`{"delivery_id":"disp-1","head_sha":"`+head+`","runs":[{"workflow":".github/workflows/ci.yml","run_id":"run-1",`+
			`"run_number":1}],"created":1,"replay":true}`)
	wantEqual(t, "created 调用次数", len(h.control.created), 1)
}

func TestDispatchingAWorkflowWithoutTheTriggerCreatesNothing(t *testing.T) {
	// GitHub 的「Run workflow」只列带 workflow_dispatch 的 workflow；指名要别的，控制面不建 run。
	h := newHarness(t, nil)
	out, err := h.engine.Dispatch(testCtx, testRepo, "main", "release.yml", nil, "", "disp-2")
	wantNoError(t, "dispatch", err)
	wantEqual(t, "created", out.Created, 0)
	wantEqual(t, "runs", dispatchText(t, out.Runs),
		`[{"workflow":".github/workflows/release.yml","created":false,"reason":"event_name"}]`)
	wantEqual(t, "runs", len(h.control.runs), 0)
	wantReason(t, "disp-2", mustDelivery(t, h, "disp-2").Reason, ".github/workflows/release.yml: event_name")

	again, err := h.engine.Dispatch(testCtx, testRepo, "main", "release.yml", nil, "", "disp-2")
	wantNoError(t, "再调一次", err)
	if !again.Replay || again.Created != 0 {
		t.Fatalf("再调的返回 replay=%v created=%d（要 true / 0）", again.Replay, again.Created)
	}
	wantEqual(t, "再调的 runs", dispatchText(t, again.Runs), `[]`)
}

func TestDispatchRefusesBadInputAndReportsPlatformErrors(t *testing.T) {
	h := newHarness(t, nil)
	_, err := h.engine.Dispatch(testCtx, "no-slash", "main", "", nil, "", "")
	wantContains(t, "dispatch(no-slash)", wantError(t, "dispatch(no-slash)", "ValueError", err).Error(), "owner/name")
	_, err = h.engine.Dispatch(testCtx, testRepo, " ", "", nil, "", "")
	wantContains(t, "dispatch(ref=' ')", wantError(t, "dispatch(ref=' ')", "ValueError", err).Error(), "不能为空")
	_, err = h.engine.Dispatch(testCtx, testRepo, "main", "nope.yml", nil, "", "")
	wantContains(t, "dispatch(nope.yml)", wantError(t, "dispatch(nope.yml)", "ValueError", err).Error(), "没有可用的 workflow")
	h.control.failTimes = 1
	_, err = h.engine.Dispatch(testCtx, testRepo, prHead1, "ci.yml", nil, "", "disp-x")
	wantError(t, "dispatch（控制面不可用）", "ControlError", err)
	wantState(t, h, "disp-x", "failed")
}

func TestARequestTheControlPlaneRejectsIsNotRetried(t *testing.T) {
	// 422（请求本身不对）重试多少次都一样：当场记失败，不占着队列、不刷 35 分钟的重试日志。
	for _, status := range []int{400, 404, 413, 422} {
		t.Run(strconv.Itoa(status), func(t *testing.T) {
			h := newHarness(t, nil)
			h.control.rejectWith = &ControlError{status, "请求被拒"}
			feedFixture(t, h, "push", "push-rejected")
			tick(t, h)
			row := wantState(t, h, "push-rejected", "failed")
			wantEqual(t, "attempts", row.Attempts, int64(1))
			wantContains(t, "reason", deref(row.Reason), "ControlError")
			wantContains(t, "reason", deref(row.Reason), strconv.Itoa(status))
			wantEqual(t, "runs", len(h.control.runs), 0)
		})
	}
}

func TestAuthAndRateLimitErrorsAreStillRetried(t *testing.T) {
	// 令牌换了 / 权限补上 / 限流过去之后同一个请求能过：这些照常退避重试。
	for _, status := range []int{401, 403, 429} {
		t.Run(strconv.Itoa(status), func(t *testing.T) {
			h := newHarness(t, nil)
			h.control.rejectWith = &ControlError{status, "暂时不行"}
			feedFixture(t, h, "push", "push-later")
			tick(t, h)
			row := wantState(t, h, "push-later", "retry")
			wantEqual(t, "attempts", row.Attempts, int64(1))
			h.control.rejectWith = nil
			setNextAttempt(t, h, "push-later")
			tick(t, h)
			wantState(t, h, "push-later", "submitted")
		})
	}
}

func TestSupersedeCanBeSwitchedOff(t *testing.T) {
	h := newHarness(t, map[string]string{"OHPCD_WEBHOOK_CANCEL_SUPERSEDED": "false"})
	openThenUpdate(t, h)
	wantEqual(t, "runs", len(h.control.runs), 2)
	if len(h.control.cancelled) != 0 {
		t.Fatalf("关掉 supersede 后不该取消任何 run: %s", pyRepr(h.control.cancelled))
	}
}
