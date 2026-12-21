package ingress

// GitHub 适配器的单测：假的 GitHub 接口（按顺序回放响应、记下每个请求）+ 本机的 git 假仓库
// （与 AtomGit 按提交取源码包的测试共用 newGitRemotes 这套夹具）。

import (
	"context"
	"encoding/base64"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"
)

// ghReq：假 GitHub 接口记下的一条请求。
type ghReq struct {
	method, path, query string
	auth, accept        string
	version, ctype      string
	body                string
}

func (r ghReq) label() string {
	s := r.method + " " + r.path
	if r.query != "" {
		s += "?" + r.query
	}
	return s
}

// fakeGitHub：按顺序回放给定的响应，并记下每个实际请求（含 GitHub 特有的接口版本请求头）。
// 回放完了还来请求，说明适配器多发或发错了请求。
type fakeGitHub struct {
	t    *testing.T
	srv  *httptest.Server
	reqs []ghReq
	next []func(w http.ResponseWriter, r *http.Request)
}

func newFakeGitHub(t *testing.T, replies ...func(http.ResponseWriter, *http.Request)) *fakeGitHub {
	t.Helper()
	f := &fakeGitHub{t: t, next: replies}
	f.srv = httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		raw, _ := io.ReadAll(r.Body)
		f.reqs = append(f.reqs, ghReq{
			method: r.Method, path: r.URL.Path, query: r.URL.RawQuery,
			auth:    r.Header.Get("Authorization"),
			accept:  r.Header.Get("Accept"),
			version: r.Header.Get("X-GitHub-Api-Version"),
			ctype:   r.Header.Get("Content-Type"),
			body:    string(raw),
		})
		if len(f.next) == 0 {
			t.Errorf("GitHub 收到多余的请求: %s %s", r.Method, r.URL)
			w.WriteHeader(http.StatusInternalServerError)
			return
		}
		f.next[0](w, r)
		f.next = f.next[1:]
	}))
	t.Cleanup(f.srv.Close)
	return f
}

// forge：指向这个假接口的 GitHub 适配器。
func (f *fakeGitHub) forge(t *testing.T, token string) *GitHubForge {
	t.Helper()
	forge := NewGitHubForge(f.srv.URL+"/", token, 10*time.Second)
	t.Cleanup(func() { _ = forge.Close() })
	return forge
}

func (f *fakeGitHub) wantRequests(t *testing.T, want ...string) {
	t.Helper()
	got := make([]string, 0, len(f.reqs))
	for _, r := range f.reqs {
		got = append(got, r.label())
	}
	wantEqual(t, "GitHub 收到的请求", strings.Join(got, "\n"), strings.Join(want, "\n"))
}

func TestGitHubRequestsCarryGitHubHeaders(t *testing.T) {
	workflow := "name: hello\non: push\n"
	const sha = "0123456789abcdef0123456789abcdef01234567"
	api := newFakeGitHub(t,
		replyJSON(200, []map[string]any{
			{"name": "README.md", "type": "file"},
			{"name": "notes", "type": "dir"},
			{"name": "hello.yml", "type": "file"},
		}),
		replyJSON(200, map[string]any{"type": "file", "encoding": "base64",
			"content": base64.StdEncoding.EncodeToString([]byte(workflow))}),
		replyJSON(200, []map[string]any{{"filename": "a.txt"}, {"filename": "b.txt"}}),
		replyJSON(200, map[string]any{"permission": "write"}),
		replyJSON(200, map[string]any{"sha": sha}),
	)
	forge := api.forge(t, fakeForgeToken)
	ctx := context.Background()

	// 与 AtomGit 同形的那几条接口：路径与查询串都不变
	names, err := forge.ListWorkflows(ctx, testRepo, "main", ".github/workflows")
	wantNoError(t, "取工作流清单", err)
	wantEqual(t, "工作流清单", names, []string{".github/workflows/hello.yml"})
	content, err := forge.ReadFile(ctx, testRepo, ".github/workflows/hello.yml", "main")
	wantNoError(t, "取文件", err)
	wantEqual(t, "文件内容", deref(content), workflow)
	files, err := forge.PullRequestFiles(ctx, testRepo, 7)
	wantNoError(t, "取变更文件", err)
	wantEqual(t, "变更文件", files, []string{"a.txt", "b.txt"})
	level, err := forge.UserPermission(ctx, testRepo, "alice")
	wantNoError(t, "查权限", err)
	wantEqual(t, "权限", deref(level), "write")
	got, err := forge.ResolveSHA(ctx, testRepo, "main")
	wantNoError(t, "解析分支", err)
	wantEqual(t, "提交号", deref(got), sha)

	api.wantRequests(t,
		"GET /repos/ohpcd-demo/hello/contents/.github/workflows?ref=main",
		"GET /repos/ohpcd-demo/hello/contents/.github/workflows/hello.yml?ref=main",
		"GET /repos/ohpcd-demo/hello/pulls/7/files?page=1&per_page=100",
		"GET /repos/ohpcd-demo/hello/collaborators/alice/permission",
		"GET /repos/ohpcd-demo/hello/commits/main")
	// 每个请求都按 GitHub 的惯例带请求头：媒体类型、钉住的接口版本、令牌
	for _, r := range api.reqs {
		wantEqual(t, r.label()+"：Accept", r.accept, "application/vnd.github+json")
		wantEqual(t, r.label()+"：接口版本", r.version, githubAPIVersion)
		wantEqual(t, r.label()+"：令牌交法", r.auth, "Bearer "+fakeForgeToken)
	}
}

func TestGitHubRepoLookupReadsTheRepositoryDetails(t *testing.T) {
	const sha = "0123456789abcdef0123456789abcdef01234567"
	ctx := context.Background()

	// 仓库在：默认分支来自仓库详情（GitHub 的分支表不标记默认分支），提交号再按分支名解析
	api := newFakeGitHub(t,
		replyJSON(200, map[string]any{"full_name": testRepo, "default_branch": "main"}),
		replyJSON(200, map[string]any{"sha": sha}),
	)
	info, err := api.forge(t, fakeForgeToken).RepoLookup(ctx, testRepo)
	wantNoError(t, "查仓库", err)
	wantEqual(t, "默认分支", info.DefaultBranch, "main")
	wantEqual(t, "默认分支的提交号", info.DefaultSHA, sha)
	api.wantRequests(t, "GET /repos/ohpcd-demo/hello", "GET /repos/ohpcd-demo/hello/commits/main")

	// 仓库不在（或令牌看不到它）：404 → 没有这个仓库，不去列分支表
	api = newFakeGitHub(t, replyJSON(404, map[string]any{"message": "Not Found"}))
	info, err = api.forge(t, fakeForgeToken).RepoLookup(ctx, testRepo)
	wantNoError(t, "查不在的仓库", err)
	wantNilPtr(t, "仓库不在", info)
	api.wantRequests(t, "GET /repos/ohpcd-demo/hello")

	// 空仓库：有默认分支的名字，但解析不出提交号
	api = newFakeGitHub(t,
		replyJSON(200, map[string]any{"default_branch": "main"}),
		replyJSON(404, map[string]any{"message": "Not Found"}), // commits/main
		replyJSON(404, map[string]any{"message": "Not Found"}), // branches/main
	)
	info, err = api.forge(t, fakeForgeToken).RepoLookup(ctx, testRepo)
	wantNoError(t, "查空仓库", err)
	wantEqual(t, "空仓库的默认分支", info.DefaultBranch, "main")
	wantEqual(t, "空仓库没有提交号", info.DefaultSHA, "")
	api.wantRequests(t, "GET /repos/ohpcd-demo/hello",
		"GET /repos/ohpcd-demo/hello/commits/main", "GET /repos/ohpcd-demo/hello/branches/main")

	// 平台侧拒绝（令牌没有权限等）：交引擎退避
	api = newFakeGitHub(t, reply(403, `{"message":"Forbidden"}`))
	_, err = api.forge(t, fakeForgeToken).RepoLookup(ctx, testRepo)
	wantError(t, "403", "ForgeError", err)

	// 仓库名不合规矩：不发请求
	api = newFakeGitHub(t)
	_, err = api.forge(t, fakeForgeToken).RepoLookup(ctx, "not-a-repo-name")
	wantError(t, "仓库的名字", "ForgeError", err)
	api.wantRequests(t)
}

func TestGitHubCommentsUseTheIssueEndpoints(t *testing.T) {
	api := newFakeGitHub(t,
		replyJSON(200, []map[string]any{{"id": 11, "body": "old"}, {"id": 12, "body": "x"}}),
		replyJSON(201, map[string]any{"id": 13, "body": "new"}),
		replyJSON(200, map[string]any{"id": 13, "body": "newer"}),
	)
	forge := api.forge(t, fakeForgeToken)
	ctx := context.Background()

	// 合并请求在 GitHub 的接口里也是议题：评论走 issues 那一组地址
	comments, err := forge.ListPRComments(ctx, testRepo, 7)
	wantNoError(t, "取 PR 评论", err)
	wantEqual(t, "评论条数", len(comments), 2)
	wantNumber(t, "第一条评论的编号", comments[0]["id"], 11)
	id, err := forge.PostPRComment(ctx, testRepo, 7, "new")
	wantNoError(t, "发 PR 评论", err)
	wantNumber(t, "新评论的编号", id, 13) // GitHub 新建评论回 201
	ok, err := forge.UpdatePRComment(ctx, testRepo, 7, 13, "newer")
	wantNoError(t, "更新 PR 评论", err)
	wantEqual(t, "更新成功", ok, true)

	api.wantRequests(t,
		"GET /repos/ohpcd-demo/hello/issues/7/comments?page=1&per_page=100",
		"POST /repos/ohpcd-demo/hello/issues/7/comments",
		"PATCH /repos/ohpcd-demo/hello/issues/comments/13")
	wantEqual(t, "发评论带的请求体", api.reqs[1].body, `{"body":"new"}`)
	wantEqual(t, "改评论带的请求体", api.reqs[2].body, `{"body":"newer"}`)
	for _, r := range api.reqs[1:] {
		wantEqual(t, r.label()+"：请求体类型", r.ctype, "application/json")
	}
}

func TestGitHubGitTokenGoesInExtraHeader(t *testing.T) {
	// git 走 HTTPS 时令牌的交法：x-access-token:<令牌> 的基本认证（actions/checkout 也是这一种）；
	// AtomGit 的适配器是基本认证的 oauth2:<令牌>（两个平台的 git 接口都不接受 Bearer）
	wantEqual(t, "GitHub 的 http.extraHeader", NewGitHubForge("https://api.github.com", fakeForgeToken, time.Second).gitHeader(),
		"Authorization: Basic "+base64.StdEncoding.EncodeToString([]byte("x-access-token:"+fakeForgeToken)))
	wantEqual(t, "GitHub 没配令牌", NewGitHubForge("https://api.github.com", "", time.Second).gitHeader(), "")
	wantEqual(t, "AtomGit 的 http.extraHeader", NewAtomGitForge("https://api.atomgit.com/api/v5", fakeForgeToken, time.Second).gitHeader(),
		"Authorization: Basic "+base64.StdEncoding.EncodeToString([]byte("oauth2:"+fakeForgeToken)))
	wantEqual(t, "AtomGit 没配令牌", NewAtomGitForge("https://api.atomgit.com/api/v5", "", time.Second).gitHeader(), "")
}

func TestGitHubArchiveFetchesByCommit(t *testing.T) {
	remotes := newGitRemotes(t)
	api := newFakeGitHub(t,
		replyJSON(200, map[string]any{"default_branch": "main"}), // 仓库详情：仓库在
		replyJSON(200, map[string]any{"sha": remotes.oldSHA}),    // 默认分支当前的提交号
		replyJSON(200, map[string]any{"sha": remotes.oldSHA}),    // 这个提交在
	)
	forge := api.forge(t, fakeForgeToken)
	forge.archiveBase = remotes.base // git 地址指到本机的临时仓库
	spy := &gitSpy{}
	forge.archiveHook = spy.hook

	arc, err := forge.Archive(context.Background(), testRepo, remotes.oldSHA, "", 0)
	_, rows := readArchive(t, "按提交取源码包", arc, err)
	wantEqual(t, "提交号", arc.SHA, remotes.oldSHA)
	wantEqual(t, "较早那个提交上的文件", tarFiles(rows), remotes.oldFiles)
	// 与 AtomGit 同一套三步：确认仓库（GitHub 走仓库详情）→ 确认提交 → git 按提交号浅取
	api.wantRequests(t,
		"GET /repos/ohpcd-demo/hello",
		"GET /repos/ohpcd-demo/hello/commits/main",
		"GET /repos/ohpcd-demo/hello/commits/"+remotes.oldSHA)
	fetch := spy.find("fetch")
	if fetch == nil {
		t.Fatalf("没有跑 git fetch；跑过的命令条数 %d", spy.count())
	}
	wantContains(t, "git fetch 的参数", strings.Join(fetch.Args, " "),
		" fetch --quiet --no-tags --depth=1 "+remotes.base+"/ohpcd-demo/hello.git "+remotes.oldSHA)
	// 令牌只经 GIT_CONFIG_* 交给 git，交法是 GitHub 的那一种；不进命令行参数。
	// 进程环境里原有的 GIT_* / HOME 都不带进去，其余与 AtomGit 的取回相同
	wantGitEnv(t, "git fetch", fetch.Env, "GIT_TERMINAL_PROMPT=0", "GIT_CONFIG_NOSYSTEM=1", "GIT_CONFIG_COUNT=1",
		"GIT_CONFIG_KEY_0=http.extraHeader",
		"GIT_CONFIG_VALUE_0=Authorization: Basic "+base64.StdEncoding.EncodeToString([]byte("x-access-token:"+fakeForgeToken)))
	for _, cmd := range spy.snapshot() {
		if strings.Contains(strings.Join(cmd.Args, " "), fakeForgeToken) {
			t.Fatalf("令牌进了命令行参数: %v", cmd.Args)
		}
	}

	// 仓库不在（或令牌看不到它）：不去取
	api = newFakeGitHub(t, replyJSON(404, map[string]any{"message": "Not Found"}))
	forge = api.forge(t, fakeForgeToken)
	_, err = forge.Archive(context.Background(), testRepo, remotes.oldSHA, "", 0)
	wantEqual(t, "仓库不在的原因", err.Error(), "repo not found")
	api.wantRequests(t, "GET /repos/ohpcd-demo/hello")
}

func TestGitHubArchiveFetchesForkCommits(t *testing.T) {
	remotes := newGitRemotes(t)
	// fork 上的合并请求：先问平台头提交在哪个仓库，再从那个仓库取
	api := newFakeGitHub(t,
		replyJSON(200, map[string]any{"head": map[string]any{"repo": map[string]any{"full_name": "alice/hello-fork"}}}),
		replyJSON(200, map[string]any{"sha": remotes.forkSHA}),
	)
	forge := api.forge(t, fakeForgeToken)
	forge.archiveBase = remotes.base
	spy := &gitSpy{}
	forge.archiveHook = spy.hook

	arc, err := forge.Archive(context.Background(), testRepo, remotes.forkSHA, "", 7)
	_, rows := readArchive(t, "取 fork 上的提交", arc, err)
	wantEqual(t, "fork 那个提交上的文件", tarFiles(rows), remotes.forkFiles)
	api.wantRequests(t,
		"GET /repos/ohpcd-demo/hello/pulls/7",
		"GET /repos/alice/hello-fork/commits/"+remotes.forkSHA)
	wantContains(t, "git fetch 的参数", strings.Join(spy.find("fetch").Args, " "),
		" fetch --quiet --no-tags --depth=1 "+remotes.base+"/alice/hello-fork.git "+remotes.forkSHA)
}

func TestGitHubArchiveReportsMissingCommits(t *testing.T) {
	remotes := newGitRemotes(t)
	api := newFakeGitHub(t,
		replyJSON(200, map[string]any{"default_branch": "main"}),
		replyJSON(200, map[string]any{"sha": remotes.newSHA}),
		replyJSON(404, map[string]any{"message": "No commit found for SHA: 0000000000000000000000000000000000000000"}),
	)
	forge := api.forge(t, "")
	forge.archiveBase = remotes.base
	spy := &gitSpy{}
	forge.archiveHook = spy.hook

	// 提交不在：404 →「没有这个提交」，不跑 git
	_, err := forge.Archive(context.Background(), testRepo, "0000000000000000000000000000000000000000", "", 0)
	wantEqual(t, "提交不在的原因", err.Error(), "commit not found")
	api.wantRequests(t,
		"GET /repos/ohpcd-demo/hello",
		"GET /repos/ohpcd-demo/hello/commits/main",
		"GET /repos/ohpcd-demo/hello/commits/0000000000000000000000000000000000000000")
	wantEqual(t, "没有跑 git", spy.count(), 0)

	// 平台限流：原样往上抛（调用方按 Retry-After 等）
	api = newFakeGitHub(t, func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("Retry-After", "7")
		w.WriteHeader(http.StatusTooManyRequests)
		_, _ = io.WriteString(w, `{"message":"API rate limit exceeded"}`)
	})
	forge = api.forge(t, "")
	forge.archiveBase = remotes.base
	_, err = forge.Archive(context.Background(), testRepo, remotes.oldSHA, "", 0)
	wantError(t, "限流", "ForgeError", err) // 与其它平台故障同类：交引擎退避
}
