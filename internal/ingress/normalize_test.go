package ingress

// 载荷翻译的用例。

import (
	"strings"
	"testing"
)

// outcome：Normalize 的三个返回值打成包，方便直接喂给断言。
type outcome struct {
	ev  *Event
	ig  *Ignored
	err error
}

func normalize1(header, did string, payload any, lastHead *string) outcome {
	ev, ig, err := Normalize(header, did, payload, lastHead)
	return outcome{ev, ig, err}
}

func mustEvent(t *testing.T, o outcome) *Event {
	t.Helper()
	if o.err != nil {
		t.Fatalf("没料到出错: %v", o.err)
	}
	if o.ev == nil {
		t.Fatalf("没料到被忽略: Ignored(%q)", deref(&o.ig.Reason))
	}
	return o.ev
}

func mustIgnored(t *testing.T, o outcome, reason string) {
	t.Helper()
	if o.err != nil {
		t.Fatalf("要 Ignored(%q)，没料到出错: %v", reason, o.err)
	}
	if o.ev != nil || o.ig == nil || o.ig.Reason != reason {
		t.Fatalf("要 Ignored(%q)，得到 ev=%v ig=%+v", reason, o.ev != nil, o.ig)
	}
}

// mr：merge_request_open 夹具改几个 object_attributes 字段。
func mr(t *testing.T, changes map[string]any) map[string]any {
	t.Helper()
	payload := fixture(t, "merge_request_open")
	oa := payload["object_attributes"].(map[string]any)
	for k, v := range changes {
		oa[k] = v
	}
	return payload
}

func TestPushMapsToTheGithubShape(t *testing.T) {
	ev := mustEvent(t, normalize1("Push Hook", "d1", fixture(t, "push"), nil))
	wantEqual(t, "repo", ev.Repo, testRepo)
	wantEqual(t, "head_sha", ev.HeadSHA(), pushHead)
	wantEqual(t, "name", ev.Body["name"], "push")
	wantEqual(t, "ref", ev.Body["ref"], "refs/heads/main")
	wantEqual(t, "actor", ev.Body["actor"], "zhangsan")
	wantEqual(t, "delivery_id", ev.Body["delivery_id"], "d1")
	wantBool(t, "write_access", ev.Body["write_access"], true)
	wantJSON(t, "changed_files", ev.Body["changed_files"], []string{"src/main.c", "README.md"})
	raw := obj(ev.Body["raw"])
	wantEqual(t, "raw.after", raw["after"], pushHead)
	wantEqual(t, "raw.before", raw["before"], baseSHA)
	wantEqual(t, "raw.pusher.login", obj(raw["pusher"])["login"], "zhangsan")
	wantEqual(t, "raw.head_commit.id", obj(raw["head_commit"])["id"], pushHead)
	wantEqual(t, "display_title", ev.DisplayTitle, "feat: say hello")
}

func TestPushWithoutFileListsLeavesChangedFilesUnknown(t *testing.T) {
	ev := mustEvent(t, normalize1("Tag Push Hook", "d1", fixture(t, "tag_push"), nil))
	wantEqual(t, "ref", ev.Body["ref"], "refs/tags/v1.0.0")
	if _, has := ev.Body["changed_files"]; has {
		t.Fatalf("载荷没带文件表 = 未知（控制面对 paths 过滤放行），不该有 changed_files: %s", pyRepr(ev.Body["changed_files"]))
	}
}

func TestDeletingARefIsIgnored(t *testing.T) {
	payload := fixture(t, "push")
	payload["after"] = "0000000000000000000000000000000000000000"
	mustIgnored(t, normalize1("Push Hook", "d1", payload, nil), "ref_deleted")
	// 删标签同理
	payload = fixture(t, "tag_push")
	payload["after"] = strings.Repeat("0", 40)
	payload["checkout_sha"] = prHead1 // after 优先：全 0 就是删了，不回落 checkout_sha
	mustIgnored(t, normalize1("Tag Push Hook", "d1", payload, nil), "ref_deleted")
	// after 与 checkout_sha 都为空 = 没法建 run
	payload["after"] = ""
	payload["checkout_sha"] = ""
	mustIgnored(t, normalize1("Tag Push Hook", "d1", payload, nil), "missing_ref_or_sha")
}

func TestPushFallsBackToCheckoutShaAndProjectName(t *testing.T) {
	payload := fixture(t, "push")
	delete(payload, "after")
	delete(payload, "repository")
	ev := mustEvent(t, normalize1("Push Hook", "d1", payload, nil))
	wantEqual(t, "head_sha", ev.HeadSHA(), pushHead)
	wantEqual(t, "repo", ev.Repo, testRepo)
	// ref / 仓库都没有：各自的原因
	delete(payload, "ref")
	mustIgnored(t, normalize1("Push Hook", "d1", payload, nil), "missing_ref_or_sha")
	payload["ref"] = "refs/heads/main"
	delete(payload, "project")
	mustIgnored(t, normalize1("Push Hook", "d1", payload, nil), "missing_repository")
}

func TestClassify(t *testing.T) {
	cases := []struct {
		header, kind string
	}{
		{"Push Hook", "push"}, {"push", "push"}, {"Tag Push Hook", "tag_push"}, {"Merge Request Hook", "merge_request"},
		{"Note Hook", "note"}, {"Issue Hook", "other"}, {"", "other"},
	}
	for _, c := range cases {
		wantEqual(t, "classify("+c.header+")", Classify(c.header), c.kind)
	}
}

func TestMergeRequestActionMapping(t *testing.T) {
	cases := []struct {
		action, expected string
		lastHead         *string
	}{
		{"open", "opened", nil},
		{"opened", "opened", nil},
		{"reopen", "reopened", nil},
		{"reopened", "reopened", nil},
		{"update", "synchronize", nil}, // 没见过这个 PR：多跑一次好过漏掉新提交
		{"update", "synchronize", strp(pushHead)},
		{"update", "edited", strp(prHead1)}, // 头 SHA 没变 = 只是改了标题 / 打了标签
		{"merge", "closed", nil},
		{"merged", "closed", nil},
		{"close", "closed", nil},
		{"closed", "closed", nil},
	}
	for _, c := range cases {
		ev := mustEvent(t, normalize1("Merge Request Hook", "d1", mr(t, map[string]any{"action": c.action}), c.lastHead))
		wantEqual(t, "action="+c.action+" body.action", ev.Body["action"], c.expected)
		wantEqual(t, "action="+c.action+" ev.action", deref(ev.Action), c.expected)
		if ev.PRNumber == nil {
			t.Fatalf("action=%s: pr_number 是 None", c.action)
		}
		wantNumber(t, "action="+c.action+" pr_number", *ev.PRNumber, 27)
		wantNumber(t, "action="+c.action+" pull_number", ev.Body["pull_number"], 27)
		wantEqual(t, "action="+c.action+" head_sha", ev.HeadSHA(), prHead1)
		wantEqual(t, "action="+c.action+" head_ref", ev.Body["head_ref"], "feat/hello")
		wantEqual(t, "action="+c.action+" base_ref", ev.Body["base_ref"], "main")
		wantEqual(t, "action="+c.action+" author", ev.Author, "zhangsan")
		wantEqual(t, "action="+c.action+" actor", ev.Actor(), "zhangsan")
		wantBool(t, "action="+c.action+" fork", ev.Body["fork"], false)
		wantNil(t, "action="+c.action+" write_access（由引擎查平台后回填）", ev.Body["write_access"])
		wantBool(t, "action="+c.action+" first_contribution", ev.Body["first_contribution"], false)
	}
}

func TestMergedPullRequestIsFlaggedInRaw(t *testing.T) {
	ev := mustEvent(t, normalize1("Merge Request Hook", "d1", mr(t, map[string]any{"action": "merge"}), nil))
	wantBool(t, "raw.pull_request.merged", obj(ev.Raw["pull_request"])["merged"], true)
	wantEqual(t, "raw.pull_request.state", obj(ev.Raw["pull_request"])["state"], "closed")
	wantEqual(t, "raw.repository.full_name", obj(ev.Raw["repository"])["full_name"], testRepo)
	// github.event 是给 workflow 表达式用的，必须塞得进控制面的 64KB 上限
	raw, err := marshalBody(ev.Raw)
	wantNoError(t, "序列化 raw", err)
	if len(raw) >= 64*1024 {
		t.Fatalf("raw 有 %d 字节，超过 64KB", len(raw))
	}
	// state=merged 而 action 不是 merge：也算合过
	ev = mustEvent(t, normalize1("Merge Request Hook", "d1", mr(t, map[string]any{"action": "close", "state": "merged"}), nil))
	wantBool(t, "state=merged 时 raw.pull_request.merged", obj(ev.Raw["pull_request"])["merged"], true)
}

func TestAuthorAndTriggeringUserCanDiffer(t *testing.T) {
	payload := fixture(t, "merge_request_open")
	obj(payload["user"])["username"] = "reviewer"
	ev := mustEvent(t, normalize1("Merge Request Hook", "d1", payload, nil))
	wantEqual(t, "author", ev.Author, "zhangsan")
	wantEqual(t, "actor", ev.Actor(), "reviewer")
	wantEqual(t, "raw.sender.login", obj(ev.Raw["sender"])["login"], "reviewer")
	wantEqual(t, "body.actor", ev.Body["actor"], "reviewer")
}

func TestForkIsDetectedByProjectIdOrByPath(t *testing.T) {
	byID := fixture(t, "merge_request_open")
	obj(byID["object_attributes"])["source_project_id"] = 999
	ev := mustEvent(t, normalize1("Merge Request Hook", "d1", byID, nil))
	wantBool(t, "按 source_project_id 判", ev.Body["fork"], true)

	byPath := fixture(t, "merge_request_open")
	oa := byPath["object_attributes"].(map[string]any)
	delete(oa, "source_project_id")
	obj(oa["source"])["path_with_namespace"] = "someone/hello"
	ev = mustEvent(t, normalize1("Merge Request Hook", "d1", byPath, nil))
	wantBool(t, "按 source 路径判", ev.Body["fork"], true)
	wantEqual(t, "raw.pull_request.head.repo.full_name", obj(obj(ev.Raw["pull_request"])["head"])["repo"].(map[string]any)["full_name"], "someone/hello")
}

func TestMergeRequestWithMissingFieldsIsIgnored(t *testing.T) {
	dropIID := mr(t, nil)
	delete(dropIID["object_attributes"].(map[string]any), "iid")
	mustIgnored(t, normalize1("Merge Request Hook", "d1", dropIID, nil), "missing_iid")

	dropHead := mr(t, nil)
	delete(dropHead["object_attributes"].(map[string]any), "last_commit")
	mustIgnored(t, normalize1("Merge Request Hook", "d1", dropHead, nil), "missing_head_sha")

	dropRepo := mr(t, nil)
	delete(dropRepo, "project")
	delete(dropRepo, "repository")
	delete(dropRepo["object_attributes"].(map[string]any), "target")
	mustIgnored(t, normalize1("Merge Request Hook", "d1", dropRepo, nil), "missing_repository")
}

func TestMissingKeysNeverBecomeTheStringNone(t *testing.T) {
	// Python 的写法是 `x.get("a") or x.get("b") or ""`：都没给就是空串。Go 这边 pyStr(nil) 是 "None"
	// 而且是真值——少一个兜底就会把 "None" 当 SHA / 当仓库名 / 当权限用
	payload := fixture(t, "merge_request_open")
	oa := payload["object_attributes"].(map[string]any)
	delete(oa, "last_commit")
	oa["last_commit_id"] = "" // 空串也是假值
	mustIgnored(t, normalize1("Merge Request Hook", "d1", payload, nil), "missing_head_sha")

	// source 没带路径名：不是 fork，头仓库名回落目标仓库
	payload = mr(t, map[string]any{"source": map[string]any{"id": 301, "name": "hello"}})
	ev := mustEvent(t, normalize1("Merge Request Hook", "d1", payload, nil))
	wantBool(t, "source 没有路径名时的 fork", ev.Body["fork"], false)
	wantEqual(t, "head.repo.full_name", obj(obj(ev.Raw["pull_request"])["head"])["repo"].(map[string]any)["full_name"], testRepo)

	// user 对象里没有用户名：触发人回落作者
	payload = fixture(t, "merge_request_open")
	payload["user"] = map[string]any{"id": 12}
	ev = mustEvent(t, normalize1("Merge Request Hook", "d1", payload, nil))
	wantEqual(t, "user 没有用户名时的 actor", ev.Actor(), "zhangsan")
	payload["object_attributes"].(map[string]any)["author"] = []any{"不是对象"}
	ev = mustEvent(t, normalize1("Merge Request Hook", "d1", payload, nil))
	wantEqual(t, "author 不是对象", ev.Author, "")
	wantNil(t, "作者与触发人都没有 → actor", ev.Body["actor"])

	// 仓库名：第一个候选对象没有名字字段就往下找，不能停在 "None"
	wantEqual(t, "repo_name（project 无名、repository 有名）", RepoName(map[string]any{
		"project": map[string]any{"id": 1}, "repository": map[string]any{"full_name": "x/y"},
	}), "x/y")
	wantEqual(t, "repo_name（都没有名字）", RepoName(map[string]any{"project": map[string]any{"id": 1}}), "")

	// push：夹具只有 user_username、没有 user 对象——两个来源都没有 → actor 为空（不是 "None"）
	payload = fixture(t, "push")
	delete(payload, "user_username")
	payload["user"] = map[string]any{"id": 12}
	ev = mustEvent(t, normalize1("Push Hook", "d1", payload, nil))
	wantNil(t, "push 没有 actor", ev.Body["actor"])
	wantNil(t, "raw.pusher", obj(ev.Body["raw"])["pusher"])
	payload["user"] = map[string]any{"login": "lisi"}
	wantEqual(t, "user 对象只有 login 也认", mustEvent(t, normalize1("Push Hook", "d1", payload, nil)).Actor(), "lisi")
}

func TestUnknownMergeRequestActionIsIgnored(t *testing.T) {
	mustIgnored(t, normalize1("Merge Request Hook", "d1", mr(t, map[string]any{"action": "approved"}), nil), "unsupported_action:approved")
	mustIgnored(t, normalize1("Merge Request Hook", "d1", mr(t, map[string]any{"action": ""}), nil), "unsupported_action:empty")
	// 大小写与空白不影响
	wantEqual(t, "OPEN →", mustEvent(t, normalize1("Merge Request Hook", "d1", mr(t, map[string]any{"action": " Open "}), nil)).Body["action"], "opened")
}

func TestRebuildCommentBecomesARebuildEvent(t *testing.T) {
	ev := mustEvent(t, normalize1("Note Hook", "d1", fixture(t, "note_rebuild"), nil))
	wantEqual(t, "name", ev.Name, "rebuild")
	wantEqual(t, "action", deref(ev.Action), "rebuild")
	wantNumber(t, "pr_number", *ev.PRNumber, 27)
	wantEqual(t, "repo", ev.Repo, testRepo)
	wantEqual(t, "actor", ev.Actor(), "lisi")
	wantEqual(t, "display_title", ev.DisplayTitle, "feat: say hello")
	wantJSON(t, "body", ev.Body, map[string]any{"delivery_id": "d1", "name": "workflow_dispatch", "actor": "lisi"})
}

func TestRebuildInsideAQuoteStillCounts(t *testing.T) {
	// 用户回复 bot 评论时，被引用的原文（含 marker）会被拼进新评论
	payload := fixture(t, "note_rebuild")
	obj(payload["object_attributes"])["note"] = "> <!-- LVL:2 --> 旧评论\n\n/rebuild"
	wantEqual(t, "name", mustEvent(t, normalize1("Note Hook", "d1", payload, nil)).Name, "rebuild")
}

func TestNoteCommandParsing(t *testing.T) {
	cases := []struct{ note, expected string }{
		{"+1", "no_command"},
		{"<!-- CI-BOT:pr-27-r1 --> 已完成", "bot_comment"},
		{"> /rebuild", "no_command"},
		{"/rebuildish", "rebuild"}, // 与现网旧网关一致：按前缀认
		{"  \n\n  /rebuild  ", "rebuild"},
		{"看了，\n/rebuild\n辛苦", "rebuild"},
		{"<!-- OHPCD-BOT:x -->", "bot_comment"},
		{"<!-- LVL:2 -->", "bot_comment"},
		{"谢谢", "no_command"},
		{"", "no_command"},
	}
	for _, c := range cases {
		want := ""
		if c.expected == "rebuild" {
			want = "rebuild"
		}
		wantEqual(t, "parse_command("+c.note+")", ParseCommand(c.note), want)
		payload := fixture(t, "note_rebuild")
		obj(payload["object_attributes"])["note"] = c.note
		o := normalize1("Note Hook", "d1", payload, nil)
		if c.expected == "rebuild" {
			mustEvent(t, o)
		} else {
			mustIgnored(t, o, c.expected)
		}
	}
}

func TestSystemNotesAndIssueCommentsAreIgnored(t *testing.T) {
	payload := fixture(t, "note_rebuild")
	obj(payload["object_attributes"])["system"] = true
	mustIgnored(t, normalize1("Note Hook", "d1", payload, nil), "system_note")

	payload = fixture(t, "note_rebuild")
	obj(payload["object_attributes"])["noteable_type"] = "Issue"
	delete(payload, "merge_request")
	mustIgnored(t, normalize1("Note Hook", "d1", payload, nil), "not_pull_request_comment")
	// 带 merge_request 的评论不看 noteable_type；system 只认 True
	payload = fixture(t, "note_rebuild")
	obj(payload["object_attributes"])["system"] = "true"
	wantEqual(t, "system 是字符串", mustEvent(t, normalize1("Note Hook", "d1", payload, nil)).Name, "rebuild")
}

func TestRepoNameVariants(t *testing.T) {
	cases := []struct {
		payload map[string]any
		want    string
	}{
		{map[string]any{"repository": map[string]any{"full_name": "/a/b"}}, "a/b"},
		{map[string]any{"project": map[string]any{"path_with_namespace": "a/b"}}, "a/b"},
		{map[string]any{"object_attributes": map[string]any{"target": map[string]any{"path_with_namespace": "a/b"}}}, "a/b"},
		{map[string]any{}, ""},
		{map[string]any{"project": "not-an-object", "repository": map[string]any{"path_with_namespace": "", "full_name": " c/d "}}, "c/d"},
	}
	for i, c := range cases {
		wantEqual(t, "repo_name 第 "+pyStr(i+1)+" 例", RepoName(c.payload), c.want)
	}
}

func TestDispatchEventRefRules(t *testing.T) {
	ev := DispatchEvent("x", "a/b", "main", prHead1, "manual", nil, "")
	wantEqual(t, "分支名 → refs/heads/", ev.Body["ref"], "refs/heads/main")
	wantEqual(t, "release →", DispatchEvent("x", "a/b", "release", prHead1, "manual", nil, "").Body["ref"], "refs/heads/release")
	wantEqual(t, "完整 tag ref 原样", DispatchEvent("x", "a/b", "refs/tags/v1", prHead1, "manual", nil, "").Body["ref"], "refs/tags/v1")
	wantEqual(t, "提交 SHA 原样", DispatchEvent("x", "a/b", prHead2, prHead1, "manual", nil, "").Body["ref"], prHead2)
	who := "t"
	ev = DispatchEvent("x", "a/b", "main", prHead1, "manual", newOD("who", who, "none", nil), "标题")
	wantJSON(t, "body.inputs", ev.Body["inputs"], newOD("who", "t", "none", nil))
	wantJSON(t, "raw.inputs", ev.Raw["inputs"], newOD("who", "t", "none", nil))
	wantBool(t, "write_access", ev.Body["write_access"], true)
	wantEqual(t, "name", ev.Name, "workflow_dispatch")
	wantEqual(t, "display_title", ev.DisplayTitle, "标题")
	wantNil(t, "raw.action", ev.Raw["action"])
	// inputs 没给 = 空表（不是 None）
	wantJSON(t, "没给 inputs", DispatchEvent("x", "a/b", "main", prHead1, "", nil, "").Body["inputs"], newOD())
	wantNil(t, "actor 为空", DispatchEvent("x", "a/b", "main", prHead1, "", nil, "").Body["actor"])
}

func TestUnprocessableDeliveriesAreIgnored(t *testing.T) {
	mustIgnored(t, normalize1("Issue Hook", "d1", map[string]any{"x": 1}, nil), "unsupported_event:Issue Hook")
	mustIgnored(t, normalize1("Push Hook", "d1", []any{1, 2}, nil), "payload_not_object")
	mustIgnored(t, normalize1("Merge Request Hook", "d1", map[string]any{}, nil), "missing_object_attributes")
	mustIgnored(t, normalize1("Note Hook", "d1", map[string]any{}, nil), "missing_object_attributes")
	mustIgnored(t, normalize1("", "d1", map[string]any{"x": 1}, nil), "unsupported_event:empty")
	mustIgnored(t, normalize1("", "d1", nil, nil), "payload_not_object")
}

func TestALookalikeShaIsDetectedLoosely(t *testing.T) {
	for s, want := range map[string]bool{"abc1234": true, "ABCDEF1234567890abcdef1234567890abcdef12": true, "abc12": false, "zzz": false, "": false} {
		wantEqual(t, "looks_like_sha("+s+")", LooksLikeSHA(s), want)
	}
}
