package ingress

// GitHub 来源同样按仓库取令牌（forge_token.go）：处理某个仓库的请求时先向控制面取这个仓库自己的 GitHub 令牌，
// 取不到时用配置里那一枚。取令牌的四条规矩与 AtomGit 的用例（forge_token_test.go）一一对应；另核对换令牌造出来的
// GitHub 适配器、源码直连的两个管理接口也按仓库取令牌。都是假的 GitHub 接口，不连真实的 GitHub。

import (
	"bytes"
	"context"
	"net/http"
	"strings"
	"testing"
	"time"

	"github.com/OpenHarmonyPCDeveloper/ohpcd-runner/pkg/logx"
)

// githubTokenForge：给配置里那一枚令牌的 GitHub 适配器包上按仓库取令牌的一层（平台名 github，与 NewRuntime 的做法相同）。
// 向控制面取令牌由 answer 回答；日志落进缓冲区。
func githubTokenForge(t *testing.T, base *GitHubForge, answer func(repo string) (*ForgeToken, error)) (*perRepoForge, *fakeTokenSource, *bytes.Buffer) {
	t.Helper()
	src := &fakeTokenSource{answer: answer}
	var buf bytes.Buffer
	red := logx.NewRedactor()
	p := newPerRepoForge(base, SourceGitHub, func(token string) Forge { return base.withToken(token) }, src, red, logx.New(&buf, logx.Info, red))
	return p, src, &buf
}

// ghReadWorkflow：经适配器读一次 repo 的工作流文件，返回 GitHub 这一次收到的认证头。
func ghReadWorkflow(t *testing.T, p *perRepoForge, api *fakeGitHub, repo string) string {
	t.Helper()
	api.next = append(api.next, fileJSON("base64", b64("x")))
	_, err := p.ReadFile(context.Background(), repo, ".github/workflows/ci.yml", "main")
	wantNoError(t, "读 "+repo+" 的工作流文件", err)
	return api.reqs[len(api.reqs)-1].auth
}

// 取到就用仓库自己的令牌；仓库名不分大小写；没有自己的令牌时用配置里那一枚；取到的令牌进脱敏表。
func TestPerRepoGitHubForgeUsesTheRepoOwnToken(t *testing.T) {
	freezeClock(t, time.Unix(1796287724, 0).UTC())
	api := newFakeGitHub(t)
	p, src, buf := githubTokenForge(t, api.forge(t, platformToken), func(repo string) (*ForgeToken, error) {
		if repo == "alice/one" {
			return &ForgeToken{RepoID: repoUUID, Token: repoToken}, nil
		}
		return nil, nil
	})
	wantEqual(t, "alice/one 带的是自己的令牌", ghReadWorkflow(t, p, api, "alice/one"), "Bearer "+repoToken)
	wantEqual(t, "仓库名不分大小写", ghReadWorkflow(t, p, api, "Alice/One"), "Bearer "+repoToken)
	wantEqual(t, "另一个仓库没有自己的令牌", ghReadWorkflow(t, p, api, "bob/two"), "Bearer "+platformToken)
	wantEqual(t, "向控制面问的（平台 + 仓库名）", strings.Join(src.asked, ";"), "github alice/one;github bob/two")
	wantEqual(t, "缓存里的条数", p.size(), 2)

	// 取到的令牌进脱敏表：日志里不出现原文
	p.log.Warn("试一下", "value", repoToken)
	if strings.Contains(buf.String(), repoToken) {
		t.Fatal("日志里出现了仓库自己的 GitHub 访问令牌")
	}
}

// 控制面答「这个仓库没有自己的令牌」：用配置里那一枚，「没有」也缓存，不记告警。
func TestPerRepoGitHubForgeFallsBackToThePlatformToken(t *testing.T) {
	freezeClock(t, time.Unix(1796287724, 0).UTC())
	api := newFakeGitHub(t)
	p, src, buf := githubTokenForge(t, api.forge(t, platformToken), func(string) (*ForgeToken, error) { return nil, nil })
	for i := 0; i < 3; i++ {
		wantEqual(t, "没有自己的令牌时用配置里那一枚", ghReadWorkflow(t, p, api, "alice/one"), "Bearer "+platformToken)
	}
	wantEqual(t, "「没有」也缓存：只问了一次", len(src.asked), 1)
	if buf.Len() != 0 {
		t.Fatalf("退回配置里的令牌不该记告警，记了：%s", buf.String())
	}
}

// 配置里也没有令牌、仓库也没有：请求不带认证头（只能读公开仓库）；GitHub 自己的请求头照旧。
func TestPerRepoGitHubForgeWithoutAnyTokenSendsNoAuthorization(t *testing.T) {
	api := newFakeGitHub(t)
	p, _, _ := githubTokenForge(t, api.forge(t, ""), func(string) (*ForgeToken, error) { return nil, nil })
	wantEqual(t, "没有带任何令牌", ghReadWorkflow(t, p, api, "alice/one"), "")
	wantEqual(t, "GitHub 的请求头照旧", api.reqs[0].accept+"|"+api.reqs[0].version,
		"application/vnd.github+json|"+githubAPIVersion)
}

// 向控制面没取到（连不上、超时）：不缓存，这一次先用配置里那一枚，下一次再问；告警一个缓存周期里只记一次。
func TestPerRepoGitHubForgeDoesNotKeepLookupFailures(t *testing.T) {
	freezeClock(t, time.Unix(1796287724, 0).UTC())
	api := newFakeGitHub(t)
	p, src, buf := githubTokenForge(t, api.forge(t, platformToken), func(string) (*ForgeToken, error) {
		return nil, &ControlError{0, "ConnectError"}
	})
	for i := 0; i < 3; i++ {
		wantEqual(t, "没取到时这一次先用配置里那一枚", ghReadWorkflow(t, p, api, "alice/one"), "Bearer "+platformToken)
	}
	wantEqual(t, "没取到不缓存：每次都再问", len(src.asked), 3)
	wantEqual(t, "缓存里什么都没记", p.size(), 0)
	lines := strings.Count(strings.TrimSpace(buf.String()), "\n") + 1
	if strings.TrimSpace(buf.String()) == "" {
		t.Fatal("没取到令牌应当记一条告警")
	}
	wantEqual(t, "3 次失败只记 1 条告警", lines, 1)
	if !strings.Contains(buf.String(), "alice/one") || strings.Contains(buf.String(), platformToken) {
		t.Fatalf("告警的内容不对：%s", buf.String())
	}
}

// 控制面答「没有这个接口」（控制面比接入层旧）：30 秒内不再问，一律用配置里那一枚；30 秒之后再问。
func TestPerRepoGitHubForgeQuietsDownWhenTheControlPlaneLacksTheRoute(t *testing.T) {
	at := freezeClock(t, time.Unix(1796287724, 0).UTC())
	api := newFakeGitHub(t)
	p, src, _ := githubTokenForge(t, api.forge(t, platformToken), func(string) (*ForgeToken, error) {
		return nil, &ControlError{http.StatusNotFound, "没有这个接口"}
	})
	wantEqual(t, "alice/one", ghReadWorkflow(t, p, api, "alice/one"), "Bearer "+platformToken)
	wantEqual(t, "bob/two", ghReadWorkflow(t, p, api, "bob/two"), "Bearer "+platformToken)
	wantEqual(t, "控制面没有这个接口：只问一次", len(src.asked), 1)
	*at = at.Add(30 * time.Second)
	wantEqual(t, "30 秒后", ghReadWorkflow(t, p, api, "bob/two"), "Bearer "+platformToken)
	wantEqual(t, "30 秒后再问", len(src.asked), 2)
}

// withToken：同一个 GitHub 换一枚令牌——请求头里的令牌、git 的认证头、「取源码包前确认仓库在」的查询都换成新令牌；
// 接口地址、超时、源码包的地址与缓存、GitHub 的请求头与原来共用；令牌相同就返回自己。
func TestGitHubForgeWithTokenSharesEverythingButTheToken(t *testing.T) {
	api := newFakeGitHub(t)
	base := api.forge(t, platformToken)
	base.archiveBase = "https://github.example.test"
	base.archiveCache = newArchiveCache(t.TempDir(), 1<<20, testLogger(t))
	ctx := context.Background()
	other := base.withToken(repoToken)
	if other == base {
		t.Fatal("令牌不同应当是另一个适配器")
	}
	wantEqual(t, "原来的适配器不改", base.token, platformToken)
	wantEqual(t, "新的令牌", other.token, repoToken)

	// 请求头里的令牌
	api.next = append(api.next, replyJSON(200, map[string]any{"private": true, "visibility": "private"}))
	vis, err := other.RepoVisibility(ctx, "alice/one")
	wantNoError(t, "查公开 / 私有", err)
	wantEqual(t, "私有的", vis, "private")
	wantEqual(t, "认证头", api.reqs[0].auth, "Bearer "+repoToken)
	wantEqual(t, "GitHub 的请求头", api.reqs[0].accept+"|"+api.reqs[0].version,
		"application/vnd.github+json|"+githubAPIVersion)

	// 取源码包前确认仓库在（仓库详情 → 默认分支 → 它的提交号）：查询指到新造的这一个上，带的是新的令牌
	const sha = "0123456789abcdef0123456789abcdef01234567"
	lookup := func(f *GitHubForge) {
		t.Helper()
		api.next = append(api.next, replyJSON(200, map[string]any{"default_branch": "main"}),
			replyJSON(200, map[string]any{"sha": sha}))
		info, err := f.archiveLookup(ctx, "alice/one")
		wantNoError(t, "确认仓库在", err)
		if info == nil || info.DefaultSHA != sha {
			t.Fatalf("确认仓库在的结果不对: %+v", info)
		}
	}
	lookup(other)
	wantEqual(t, "确认仓库在时带的令牌", api.reqs[len(api.reqs)-1].path+" "+api.reqs[len(api.reqs)-1].auth,
		"/repos/alice/one/commits/main Bearer "+repoToken)
	lookup(base)
	wantEqual(t, "原来那一个仍带原来的令牌", api.reqs[len(api.reqs)-1].path+" "+api.reqs[len(api.reqs)-1].auth,
		"/repos/alice/one/commits/main Bearer "+platformToken)

	// git 取源码包用的认证头：GitHub 的交法；没有令牌时不带
	wantEqual(t, "git 的认证头", other.gitHeader(), basicAuthHeader("x-access-token", repoToken))
	wantEqual(t, "没有令牌时 git 不带认证头", base.withToken("").gitHeader(), "")
	wantEqual(t, "原来那一个的认证头不改", base.gitHeader(), basicAuthHeader("x-access-token", platformToken))

	// 共用的部分；与令牌对应的账号有关的两项各自一份
	if other.client != base.client || other.archiveCache != base.archiveCache || other.base != base.base ||
		other.archiveBase != base.archiveBase {
		t.Fatal("HTTP 客户端、源码包缓存、接口基址、源码包地址应当共用")
	}
	if len(other.extraHeaders) != len(base.extraHeaders) {
		t.Fatal("GitHub 的请求头应当照旧")
	}
	if len(other.prHeads.entries) != 0 || other.ownLogin != "" {
		t.Fatal("「头提交在哪个仓库」与「本账号」应当各自一份、从空开始")
	}
	if base.withToken(platformToken) != base {
		t.Fatal("令牌相同应当返回自己")
	}
}

// ── 源码直连的两个管理接口 ───────────────────────────────────────

// sdRepoTokenRuntime：与 newGitHubModeRuntime 相同，只是 GitHub 的适配器外面按 NewRuntime 的做法包上了按仓库取令牌的
// 一层，向控制面取令牌由 answer 回答。日志写进缓冲区。
func sdRepoTokenRuntime(t *testing.T, answer func(repo string) (*ForgeToken, error), ghReplies ...func(http.ResponseWriter, *http.Request)) (*Runtime, *harness, *fakeGitHub, *bytes.Buffer) {
	t.Helper()
	rt, h, _, gh := newGitHubModeRuntime(t, nil, ghReplies)
	var logs bytes.Buffer
	rt.log = logx.New(&logs, logx.Info, rt.red)
	base := gh.forge(t, githubTokenOK)
	rt.github = newPerRepoForge(base, SourceGitHub, func(token string) Forge { return base.withToken(token) }, &fakeTokenSource{answer: answer}, rt.red, rt.log)
	rt.engine.github = rt.github
	return rt, h, gh, &logs
}

// 问公开还是私有：仓库有自己的令牌时带着它去问；没有时带配置里那一枚。应答与日志里不出现仓库自己的令牌。
func TestSourceDirectGitHubAsksWithTheRepoOwnToken(t *testing.T) {
	rt, _, gh, logs := sdRepoTokenRuntime(t, func(repo string) (*ForgeToken, error) {
		if repo == sdRepo {
			return &ForgeToken{RepoID: repoUUID, Token: repoToken}, nil
		}
		return nil, nil
	}, reply(http.StatusOK, `{"private":true,"visibility":"private"}`),
		reply(http.StatusOK, `{"private":false,"visibility":"public"}`))
	rec := sdCall(t, rt, "/v1/repos/source-direct", sdGitHubBody)
	wantBody(t, "有自己的令牌的私有仓库", rec, http.StatusOK,
		`{"provider":"github","visibility":"private","supported":true,"method":"archive",`+
			`"archive_url_prefix":"https://codeload.github.com/`+sdRepo+`/tar.gz/","git_url":""}`)
	wantEqual(t, "问 GitHub 时带的 Authorization", gh.reqs[0].auth, "Bearer "+repoToken)
	rec = sdCall(t, rt, "/v1/repos/source-direct", `{"repo":"someone/public","provider":"github"}`)
	wantBody(t, "没有自己的令牌的公开仓库", rec, http.StatusOK,
		`{"provider":"github","visibility":"public","supported":true,"method":"archive",`+
			`"archive_url_prefix":"https://codeload.github.com/someone/public/tar.gz/","git_url":""}`)
	wantEqual(t, "没有自己的令牌时带配置里那一枚", gh.reqs[1].auth, "Bearer "+githubTokenOK)
	gh.wantRequests(t, "GET /repos/"+sdRepo, "GET /repos/someone/public")
	for _, text := range []string{rec.Body.String(), logs.String()} {
		if strings.Contains(text, repoToken) || strings.Contains(text, githubTokenOK) {
			t.Error("应答或日志里出现了访问令牌")
		}
	}
}

// 换限时下载地址：向 GitHub 请求时带的是仓库自己的令牌；仓库自己的令牌不进应答与日志。
func TestSourceTicketUsesTheRepoOwnToken(t *testing.T) {
	rt, h, gh, logs := sdRepoTokenRuntime(t, func(string) (*ForgeToken, error) {
		return &ForgeToken{RepoID: repoUUID, Token: repoToken}, nil
	}, sdRedirect(sdLocation))
	insertDelivery(t, h.store, "sd-ticket", func(d *DeliveryInsert) { d.Repo, d.Provider = sdRepo, SourceGitHub })
	rec := sdCall(t, rt, "/v1/repos/source-ticket", sdTicketBody)
	if rec.Code != http.StatusOK {
		t.Fatalf("状态 %d，正文 %s（要 200）", rec.Code, trunc(rec.Body.String(), 300))
	}
	if !strings.Contains(rec.Body.String(), sdLocation) {
		t.Error("应答里没有平台回的跳转地址")
	}
	gh.wantRequests(t, "GET /repos/"+sdRepo+"/tarball/"+sdSHA)
	wantEqual(t, "向 GitHub 换地址时带的 Authorization", gh.reqs[0].auth, "Bearer "+repoToken)
	for _, text := range []string{rec.Body.String(), logs.String()} {
		if strings.Contains(text, repoToken) || strings.Contains(text, githubTokenOK) {
			t.Error("应答或日志里出现了访问令牌")
		}
	}
}
