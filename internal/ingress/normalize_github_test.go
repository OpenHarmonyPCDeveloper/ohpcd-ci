package ingress

// GitHub 载荷的归一化。夹具在 ghfixtures/（不能放进 testdata/：那里的子目录要与 Python 版夹具一一对应）。
// 形状以 GitHub 文档「Webhook events and payloads」的示例为准；逐项断言之外，
// 还与 AtomGit 的同一类事件比键集合——控制面只有一个事件体的形状，两个平台归一化之后必须一样。

import (
	"os"
	"path/filepath"
	"sort"
	"strings"
	"testing"
)

func ghFixture(t *testing.T, name string) map[string]any {
	t.Helper()
	raw, err := os.ReadFile(filepath.Join("ghfixtures", name+".json"))
	if err != nil {
		t.Fatalf("读 GitHub 夹具 %s: %v", name, err)
	}
	return decodeMap(t, raw, "GitHub 夹具 "+name)
}

func gh1(t *testing.T, header, did string, payload any) outcome {
	ev, ig, err := NormalizeGitHub(header, did, payload, nil)
	return outcome{ev, ig, err}
}

func i64(p *int64) any {
	if p == nil {
		return nil
	}
	return *p
}

func sortedKeys(m map[string]any) []string {
	out := make([]string, 0, len(m))
	for k := range m {
		out = append(out, k)
	}
	sort.Strings(out)
	return out
}

func sameKeys(t *testing.T, what string, a, b map[string]any) {
	t.Helper()
	ka, kb := sortedKeys(a), sortedKeys(b)
	if strings.Join(ka, ",") != strings.Join(kb, ",") {
		t.Fatalf("%s 的键不一样：\n  %v\n  %v", what, ka, kb)
	}
}

func TestGitHubPushMapsToTheSameShapeAsAtomGit(t *testing.T) {
	ev := mustEvent(t, gh1(t, "push", "d-gh-1", ghFixture(t, "push")))
	wantEqual(t, "repo", ev.Repo, "octocat/hello-world")
	wantEqual(t, "name", ev.Body["name"], EventPush)
	wantEqual(t, "delivery_id", ev.Body["delivery_id"], "d-gh-1")
	wantEqual(t, "ref", ev.Body["ref"], "refs/heads/main")
	wantEqual(t, "head_sha", ev.HeadSHA(), "0d1a26e67d8f5eaf1f6ba5c57fc3c7d91ac0fd1c")
	wantEqual(t, "actor", ev.Body["actor"], "octocat")
	wantEqual(t, "write_access", ev.Body["write_access"], true)
	// 标题取头提交（commits 里最后一个，不是第一个）说明的第一行
	wantEqual(t, "display_title", ev.Body["display_title"], "Say hello to everyone")
	wantEqual(t, "PRNumber", ev.PRNumber, (*int64)(nil))

	raw := obj(ev.Body["raw"])
	wantEqual(t, "raw.before", raw["before"], "9049f1265b7d61be4a89044a2dc07f698e91a249")
	wantEqual(t, "raw.after", raw["after"], ev.HeadSHA())
	wantEqual(t, "raw.pusher.login", obj(raw["pusher"])["login"], "octocat")
	wantEqual(t, "raw.repository.full_name", obj(raw["repository"])["full_name"], "octocat/hello-world")
	commits := list(raw["commits"])
	if len(commits) != 2 {
		t.Fatalf("raw.commits 应有 2 项，得到 %d", len(commits))
	}
	wantEqual(t, "raw.commits[0].id", obj(commits[0])["id"], "a10867b14bb761a232cd80139fbd4c0d33264240")
	wantEqual(t, "raw.head_commit.id", obj(raw["head_commit"])["id"], ev.HeadSHA())
	// GitHub 的推送载荷里各提交不带文件表（即便带了也不读：以文档为准）
	if _, has := ev.Body["changed_files"]; has {
		t.Fatalf("GitHub 的 push 不该给 changed_files")
	}

	// 与 AtomGit 的 push 归一化之后键集合相同
	other := mustEvent(t, normalize1("Push Hook", "d1", fixture(t, "push"), nil))
	delete(other.Body, "changed_files") // 可选键：载荷带了文件表才有（AtomGit 的带，GitHub 的不带）
	sameKeys(t, "push 的 body", ev.Body, other.Body)
	sameKeys(t, "push 的 raw", raw, obj(other.Body["raw"]))
}

func TestGitHubPushActorFallsBackWhenThePusherHasNoLogin(t *testing.T) {
	payload := ghFixture(t, "push")
	delete(obj(payload["pusher"]), "login") // 旧一些的载荷只有 name / email
	ev := mustEvent(t, gh1(t, "push", "d", payload))
	wantEqual(t, "actor", ev.Body["actor"], "octocat")

	payload = ghFixture(t, "push")
	payload["pusher"] = map[string]any{"email": "x@example.com"} // 连 name 也没有：退到 sender
	ev = mustEvent(t, gh1(t, "push", "d", payload))
	wantEqual(t, "actor", ev.Body["actor"], "octocat")

	payload = ghFixture(t, "push")
	delete(payload, "pusher")
	delete(payload, "sender")
	ev = mustEvent(t, gh1(t, "push", "d", payload))
	if ev.Body["actor"] != nil {
		t.Fatalf("没有触发人时 actor 应为空，得到 %v", ev.Body["actor"])
	}
}

func TestGitHubPushIgnoredCases(t *testing.T) {
	payload := ghFixture(t, "push")
	payload["after"] = "0000000000000000000000000000000000000000"
	mustIgnored(t, gh1(t, "push", "d", payload), "ref_deleted")

	payload = ghFixture(t, "push")
	delete(payload, "repository")
	mustIgnored(t, gh1(t, "push", "d", payload), "missing_repository")

	payload = ghFixture(t, "push")
	delete(payload, "ref")
	mustIgnored(t, gh1(t, "push", "d", payload), "missing_ref_or_sha")

	// 事件名大小写与首尾空白不计
	payload = ghFixture(t, "push")
	if ev := mustEvent(t, gh1(t, " Push ", "d", payload)); ev.Repo != "octocat/hello-world" {
		t.Fatalf("事件名大小写不同也应认出 push：%q", ev.Repo)
	}
}

func TestGitHubPullRequestOpened(t *testing.T) {
	ev := mustEvent(t, gh1(t, "pull_request", "d-gh-2", ghFixture(t, "pull_request_opened")))
	wantEqual(t, "repo", ev.Repo, "octocat/hello-world")
	wantEqual(t, "name", ev.Body["name"], EventPullRequest)
	wantEqual(t, "action", ev.Body["action"], "opened")
	wantEqual(t, "pull_number", i64(ev.PRNumber), int64(2))
	wantEqual(t, "head_sha", ev.HeadSHA(), "ec26c3e57ca3a959ca5aad62de7213c562f8c821")
	wantEqual(t, "head_ref", ev.Body["head_ref"], "patch-1")
	wantEqual(t, "base_ref", ev.Body["base_ref"], "main")
	wantEqual(t, "fork", ev.Body["fork"], false)
	wantEqual(t, "actor", ev.Body["actor"], "hubot")
	wantEqual(t, "author", ev.Author, "hubot")
	// 写权限不由归一化判：留给引擎查平台后回填
	if _, has := ev.Body["write_access"]; !has || ev.Body["write_access"] != nil {
		t.Fatalf("write_access 应为空（未知），得到 %v", ev.Body["write_access"])
	}
	wantEqual(t, "display_title", ev.Body["display_title"], "Update the README with new information")

	pr := obj(obj(ev.Body["raw"])["pull_request"])
	wantEqual(t, "raw.pull_request.number", pr["number"], int64(2))
	wantEqual(t, "raw.pull_request.head.sha", obj(pr["head"])["sha"], ev.HeadSHA())
	wantEqual(t, "raw.pull_request.head.repo.full_name", obj(obj(pr["head"])["repo"])["full_name"], "octocat/hello-world")
	wantEqual(t, "raw.pull_request.base.ref", obj(pr["base"])["ref"], "main")
	wantEqual(t, "raw.pull_request.base.sha", obj(pr["base"])["sha"], "9049f1265b7d61be4a89044a2dc07f698e91a249")
	wantEqual(t, "raw.pull_request.state", pr["state"], "open")
	wantEqual(t, "raw.pull_request.merged", pr["merged"], false)
	wantEqual(t, "raw.pull_request.html_url", pr["html_url"], "https://github.com/octocat/hello-world/pull/2")
	wantEqual(t, "raw.number", obj(ev.Body["raw"])["number"], int64(2))
	wantEqual(t, "raw.sender.login", obj(obj(ev.Body["raw"])["sender"])["login"], "hubot")

	// 与 AtomGit 的合并请求归一化之后键集合相同
	other := mustEvent(t, normalize1("Merge Request Hook", "d1", fixture(t, "merge_request_open"), nil))
	sameKeys(t, "pull_request 的 body", ev.Body, other.Body)
	sameKeys(t, "pull_request 的 raw", obj(ev.Body["raw"]), obj(other.Body["raw"]))
	sameKeys(t, "raw.pull_request", pr, obj(other.Body["raw"].(map[string]any)["pull_request"]))
}

func TestGitHubPullRequestFromAFork(t *testing.T) {
	ev := mustEvent(t, gh1(t, "pull_request", "d", ghFixture(t, "pull_request_fork")))
	wantEqual(t, "fork", ev.Body["fork"], true)
	wantEqual(t, "head_ref", ev.Body["head_ref"], "patch-1")
	wantEqual(t, "action", ev.Body["action"], "synchronize")
	wantEqual(t, "actor", ev.Body["actor"], "contributor")
	headRepo := obj(obj(obj(ev.Body["raw"])["pull_request"])["head"])["repo"]
	wantEqual(t, "raw.pull_request.head.repo.full_name", obj(headRepo)["full_name"], "contributor/hello-world")
	// 引擎记 PR 头提交 / 判断新旧时读的字段
	n, at := GitHubPRFacts(ghFixture(t, "pull_request_fork"))
	wantNumber(t, "facts.number", n, 7) // 夹具直接解出来是 json.Number，按数值比
	wantEqual(t, "facts.updated_at", at, "2026-12-08T02:00:00Z")
}

func TestGitHubPullRequestActionIsPassedThrough(t *testing.T) {
	for _, action := range []string{"opened", "synchronize", "reopened", "closed", "edited", "labeled", "ready_for_review"} {
		payload := ghFixture(t, "pull_request_opened")
		payload["action"] = action
		ev := mustEvent(t, gh1(t, "pull_request", "d", payload))
		// 这个动作要不要建 run 由控制面按 on.pull_request.types 判断，接入层原样交上去
		wantEqual(t, "action "+action, ev.Body["action"], action)
		wantEqual(t, "Event.Action "+action, deref(ev.Action), action)
	}
	// 关闭并合并：状态与 merged 跟着载荷走
	payload := ghFixture(t, "pull_request_opened")
	payload["action"] = "closed"
	pr := obj(payload["pull_request"])
	pr["state"], pr["merged"], pr["merged_at"] = "closed", true, "2026-12-08T03:00:00Z"
	ev := mustEvent(t, gh1(t, "pull_request", "d", payload))
	wantEqual(t, "state", obj(obj(ev.Body["raw"])["pull_request"])["state"], "closed")
	wantEqual(t, "merged", obj(obj(ev.Body["raw"])["pull_request"])["merged"], true)
}

func TestGitHubPullRequestIgnoredCases(t *testing.T) {
	payload := ghFixture(t, "pull_request_opened")
	delete(payload, "pull_request")
	mustIgnored(t, gh1(t, "pull_request", "d", payload), "missing_pull_request")

	payload = ghFixture(t, "pull_request_opened")
	delete(payload, "action")
	mustIgnored(t, gh1(t, "pull_request", "d", payload), "missing_action")

	payload = ghFixture(t, "pull_request_opened")
	delete(obj(payload["pull_request"]), "head")
	mustIgnored(t, gh1(t, "pull_request", "d", payload), "missing_head_sha")

	payload = ghFixture(t, "pull_request_opened")
	payload["number"] = "not-a-number"
	delete(obj(payload["pull_request"]), "number")
	if o := gh1(t, "pull_request", "d", payload); o.err == nil {
		t.Fatalf("编号不是数字应当作载荷形状不对（出错），得到 ev=%v", o.ev != nil)
	}
}

func TestGitHubCommentRebuild(t *testing.T) {
	ev := mustEvent(t, gh1(t, "issue_comment", "d-gh-3", ghFixture(t, "issue_comment_rebuild")))
	if ev.Name != EventRebuild {
		t.Fatalf("应当是 rebuild 事件，得到 %q", ev.Name)
	}
	wantEqual(t, "repo", ev.Repo, "octocat/hello-world")
	wantEqual(t, "pull_number", i64(ev.PRNumber), int64(1))
	wantEqual(t, "action", deref(ev.Action), "rebuild")
	wantEqual(t, "actor", ev.Body["actor"], "octocat")
	wantEqual(t, "display_title", ev.DisplayTitle, "Spelling error in the README file")
	wantEqual(t, "body.name", ev.Body["name"], EventWorkflowDispatch)

	// 与 AtomGit 的 /rebuild 归一化之后一样
	other := mustEvent(t, normalize1("Note Hook", "d1", fixture(t, "note_rebuild"), nil))
	sameKeys(t, "rebuild 的 body", ev.Body, other.Body)
	wantEqual(t, "action", ev.Body["action"], nil) // 这一类事件的 body 不带 action（与 AtomGit 相同）
}

func TestGitHubCommentIgnoredCases(t *testing.T) {
	// 普通评论
	payload := ghFixture(t, "issue_comment_rebuild")
	obj(payload["comment"])["body"] = "Looks good to me"
	mustIgnored(t, gh1(t, "issue_comment", "d", payload), "no_command")

	// 机器人自己的评论（带标记、没有命令——先看有没有命令，与 AtomGit 的评论一样）
	payload = ghFixture(t, "issue_comment_rebuild")
	obj(payload["comment"])["body"] = "<!-- CI-BOT:1-abc --> build passed"
	mustIgnored(t, gh1(t, "issue_comment", "d", payload), "bot_comment")

	// 议题上的评论（不是合并请求）
	payload = ghFixture(t, "issue_comment_rebuild")
	delete(obj(payload["issue"]), "pull_request")
	mustIgnored(t, gh1(t, "issue_comment", "d", payload), "not_pull_request_comment")

	// 删掉的评论
	payload = ghFixture(t, "issue_comment_rebuild")
	payload["action"] = "deleted"
	mustIgnored(t, gh1(t, "issue_comment", "d", payload), "comment_deleted")

	// 触发人退到评论作者
	payload = ghFixture(t, "issue_comment_rebuild")
	delete(payload, "sender")
	ev := mustEvent(t, gh1(t, "issue_comment", "d", payload))
	wantEqual(t, "actor", ev.Body["actor"], "octocat")
}

func TestGitHubOtherEventsAreIgnored(t *testing.T) {
	mustIgnored(t, gh1(t, "ping", "d", map[string]any{"zen": "Keep it logically awesome."}), "unsupported_event:ping")
	mustIgnored(t, gh1(t, "create", "d", map[string]any{"ref": "x"}), "unsupported_event:create")
	mustIgnored(t, gh1(t, "", "d", map[string]any{}), "unsupported_event:empty")
	// 顶层不是对象
	if o := gh1(t, "push", "d", []any{1, 2}); o.ig == nil || o.ig.Reason != "payload_not_object" {
		t.Fatalf("顶层不是对象应忽略为 payload_not_object，得到 %+v", o)
	}
}

// 两个平台各自的归一化入口：AtomGit 的入口不认 GitHub 的事件名（保持原样），GitHub 的入口不认 AtomGit 的请求头。
func TestTheTwoNormalizersDoNotCrossOver(t *testing.T) {
	mustIgnored(t, normalize1("pull_request", "d", ghFixture(t, "pull_request_opened"), nil), "unsupported_event:pull_request")
	mustIgnored(t, normalize1("issue_comment", "d", ghFixture(t, "issue_comment_rebuild"), nil), "missing_object_attributes")
	mustIgnored(t, gh1(t, "Merge Request Hook", "d", fixture(t, "merge_request_open")), "unsupported_event:Merge Request Hook")
}

// repoNameOf：比对密钥所属的仓库、记对账基线时读的仓库名，与归一化实际用的是同一个字段——GitHub 读
// repository.full_name，AtomGit 读 project（见 RepoName）。
func TestRepoNameOfReadsTheFieldEachPlatformIsNormalizedFrom(t *testing.T) {
	gh := map[string]any{"repository": map[string]any{"full_name": " /" + strings.ToUpper(testRepo) + "/ "},
		"project": map[string]any{"path_with_namespace": "ohpcd-demo/other"}}
	wantEqual(t, "GitHub", repoNameOf(SourceGitHub, gh), strings.ToUpper(testRepo)) // 原样，不转大小写
	wantEqual(t, "GitHub（空的来源名按缺省的适配器分不出平台）", repoNameOf("", gh), "ohpcd-demo/other")
	atom := map[string]any{"project": map[string]any{"path_with_namespace": testRepo},
		"repository": map[string]any{"full_name": "ohpcd-demo/other"}}
	wantEqual(t, "AtomGit", repoNameOf(SourceAtomGit, atom), testRepo)
	wantEqual(t, "来源名不分大小写", repoNameOf("GitHub", gh), strings.ToUpper(testRepo))
}
