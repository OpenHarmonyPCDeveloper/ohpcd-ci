package ingress

// 按仓库取平台访问令牌（forge_token.go）：处理某个仓库的请求时用这个仓库自己的令牌；没有、或者没取到时
// 用配置里那一枚；取到的结果缓存一小段时间；取到的令牌进日志脱敏表。

import (
	"bytes"
	"context"
	"errors"
	"net/http"
	"strings"
	"testing"
	"time"

	"github.com/OpenHarmonyPCDeveloper/ohpcd-runner/pkg/logx"
)

const (
	platformToken = "platform-token-0001"
	repoToken     = "repo-token-00000002"
	otherToken    = "other-token-0000003"
	repoUUID      = "11111111-2222-4333-8444-555555555555"
)

// fakeTokenSource：按仓库回答的假来源。记下每次被问的（平台, 仓库名）。
type fakeTokenSource struct {
	asked  []string
	answer func(repo string) (*ForgeToken, error)
}

func (s *fakeTokenSource) LookupForgeToken(_ context.Context, provider, repo string) (*ForgeToken, error) {
	s.asked = append(s.asked, provider+" "+repo)
	return s.answer(repo)
}

// tokenForge：假平台 + 配置里那一枚令牌的适配器 + 按仓库取令牌的一层。日志落进 buf，脱敏表是 red。
func tokenForge(t *testing.T, answer func(repo string) (*ForgeToken, error)) (*perRepoForge, *fakeTokenSource, *fakeForge, *bytes.Buffer, *logx.Redactor) {
	t.Helper()
	f := newFakeForge(t)
	base := f.client(platformToken)
	src := &fakeTokenSource{answer: answer}
	var buf bytes.Buffer
	red := logx.NewRedactor()
	p := newPerRepoForge(base, SourceAtomGit, func(token string) Forge { return base.withToken(token) }, src, red, logx.New(&buf, logx.Info, red))
	return p, src, f, &buf, red
}

func auths(f *fakeForge) []string {
	out := make([]string, 0, len(f.reqs))
	for _, r := range f.reqs {
		out = append(out, r.auth)
	}
	return out
}

// authList：n 个请求都带同一枚令牌时，认证头清单的期望值。
func authList(n int, token string) string {
	parts := make([]string, n)
	for i := range parts {
		parts[i] = "Bearer " + token
	}
	return strings.Join(parts, ",")
}

func TestPerRepoForgeUsesTheRepoOwnToken(t *testing.T) {
	at := freezeClock(t, time.Unix(1796287724, 0).UTC())
	p, src, f, buf, _ := tokenForge(t, func(repo string) (*ForgeToken, error) {
		if repo == "alice/one" {
			return &ForgeToken{RepoID: repoUUID, Token: repoToken}, nil
		}
		return nil, nil
	})
	ctx := context.Background()
	for i := 0; i < 3; i++ {
		for j := 0; j < 3; j++ {
			f.next = append(f.next, fileJSON("base64", b64("name: CI\n")))
		}
		// 仓库名不分大小写：大小写不同的写法都是同一个仓库（带首尾斜杠的写法适配器本身不收）
		for _, name := range []string{"alice/one", "Alice/One", "ALICE/ONE"} {
			_, err := p.ReadFile(ctx, name, ".ohpcd/workflows/ci.yml", "main")
			wantNoError(t, "读工作流文件 "+name, err)
		}
	}
	wantEqual(t, "平台收到的认证头（3 轮 × 3 种写法）", strings.Join(auths(f), ","),
		authList(9, repoToken))
	wantEqual(t, "向控制面只问一次", len(src.asked), 1)
	wantEqual(t, "问的时候仓库名是小写、不带斜杠", src.asked[0], "atomgit alice/one")
	wantEqual(t, "缓存里的条数", p.size(), 1)

	// 取到的令牌进脱敏表：日志里不出现原文
	p.log.Warn("试一下", "value", repoToken)
	if strings.Contains(buf.String(), repoToken) {
		t.Fatal("日志里出现了仓库自己的访问令牌")
	}

	// 另一个仓库用自己的令牌；两个适配器互不影响
	src.answer = func(repo string) (*ForgeToken, error) {
		return map[string]*ForgeToken{"alice/one": {RepoID: repoUUID, Token: repoToken}, "bob/two": {Token: otherToken}}[repo], nil
	}
	f.next = append(f.next, fileJSON("base64", b64("x")), fileJSON("base64", b64("y")))
	_, err := p.ReadFile(ctx, "bob/two", "a", "main")
	wantNoError(t, "读 bob/two", err)
	_, err = p.ReadFile(ctx, "alice/one", "a", "main")
	wantNoError(t, "再读 alice/one", err)
	got := auths(f)
	wantEqual(t, "bob/two 用自己那一枚", got[len(got)-2], "Bearer "+otherToken)
	wantEqual(t, "alice/one 仍是自己那一枚", got[len(got)-1], "Bearer "+repoToken)

	// 30 秒之后重新问：仓库在设置里换了令牌，这一次拿到的就是新的
	*at = at.Add(30 * time.Second)
	src.answer = func(string) (*ForgeToken, error) { return &ForgeToken{RepoID: repoUUID, Token: otherToken}, nil }
	f.next = append(f.next, fileJSON("base64", b64("z")))
	_, err = p.ReadFile(ctx, "alice/one", "a", "main")
	wantNoError(t, "过期后读 alice/one", err)
	got = auths(f)
	wantEqual(t, "30 秒后用的是换过的令牌", got[len(got)-1], "Bearer "+otherToken)
}

func TestPerRepoForgeFallsBackToThePlatformToken(t *testing.T) {
	freezeClock(t, time.Unix(1796287724, 0).UTC())
	p, src, f, buf, _ := tokenForge(t, func(string) (*ForgeToken, error) { return nil, nil })
	ctx := context.Background()
	for i := 0; i < 4; i++ {
		f.next = append(f.next, fileJSON("base64", b64("x")))
		_, err := p.ReadFile(ctx, "alice/one", "a", "main")
		wantNoError(t, "读工作流文件", err)
	}
	wantEqual(t, "没有自己的令牌时用配置里那一枚", strings.Join(auths(f), ","), authList(4, platformToken))
	wantEqual(t, "「没有」也缓存：只问了一次", len(src.asked), 1)
	// 没出任何告警
	if buf.Len() != 0 {
		t.Fatalf("退回配置里的令牌不该记告警，记了：%s", buf.String())
	}
}

func TestPerRepoForgeDoesNotKeepLookupFailures(t *testing.T) {
	freezeClock(t, time.Unix(1796287724, 0).UTC())
	p, src, f, buf, _ := tokenForge(t, func(string) (*ForgeToken, error) {
		return nil, &ControlError{0, "ConnectError"}
	})
	ctx := context.Background()
	for i := 0; i < 5; i++ {
		f.next = append(f.next, fileJSON("base64", b64("x")))
		_, err := p.ReadFile(ctx, "alice/one", "a", "main")
		wantNoError(t, "读工作流文件", err)
	}
	wantEqual(t, "没取到时这一次先用配置里那一枚", strings.Join(auths(f), ","), authList(5, platformToken))
	wantEqual(t, "没取到不缓存：每次都再问", len(src.asked), 5)
	wantEqual(t, "缓存里什么都没记", p.size(), 0)
	// 告警一个缓存周期里只记一次，只记状态码与错误的种类，不记仓库名以外的输入
	lines := strings.Count(strings.TrimSpace(buf.String()), "\n") + 1
	if strings.TrimSpace(buf.String()) == "" {
		t.Fatal("没取到令牌应当记一条告警")
	}
	wantEqual(t, "5 次失败只记 1 条告警", lines, 1)
	if !strings.Contains(buf.String(), "alice/one") || strings.Contains(buf.String(), platformToken) {
		t.Fatalf("告警的内容不对：%s", buf.String())
	}
}

func TestPerRepoForgeQuietsDownWhenTheControlPlaneLacksTheRoute(t *testing.T) {
	at := freezeClock(t, time.Unix(1796287724, 0).UTC())
	p, src, f, _, _ := tokenForge(t, func(string) (*ForgeToken, error) {
		return nil, &ControlError{http.StatusNotFound, "没有这个接口"}
	})
	ctx := context.Background()
	for i := 0; i < 3; i++ {
		f.next = append(f.next, fileJSON("base64", b64("x")))
		_, err := p.ReadFile(ctx, "alice/one", "a", "main")
		wantNoError(t, "读工作流文件", err)
	}
	wantEqual(t, "控制面没有这个接口：只问一次", len(src.asked), 1)
	wantEqual(t, "全用配置里那一枚", strings.Join(auths(f), ","), authList(3, platformToken))
	// 换一个仓库也不问；30 秒之后再问
	f.next = append(f.next, fileJSON("base64", b64("x")))
	_, err := p.ReadFile(ctx, "bob/two", "a", "main")
	wantNoError(t, "读 bob/two", err)
	wantEqual(t, "这一轮里换仓库也不问", len(src.asked), 1)
	*at = at.Add(30 * time.Second)
	f.next = append(f.next, fileJSON("base64", b64("x")))
	_, err = p.ReadFile(ctx, "bob/two", "a", "main")
	wantNoError(t, "30 秒后读 bob/two", err)
	wantEqual(t, "30 秒后再问", len(src.asked), 2)
}

func TestPerRepoForgeWithoutASourceUsesThePlatformToken(t *testing.T) {
	f := newFakeForge(t)
	red := logx.NewRedactor()
	base := f.client(platformToken)
	p := newPerRepoForge(base, SourceAtomGit, func(token string) Forge { return base.withToken(token) }, nil, red, nil)
	ctx := context.Background()
	f.next = append(f.next, fileJSON("base64", b64("x")))
	_, err := p.ReadFile(ctx, "alice/one", "a", "main")
	wantNoError(t, "读工作流文件", err)
	wantEqual(t, "认证头", auths(f)[0], "Bearer "+platformToken)
	wantEqual(t, "缓存里什么都没记", p.size(), 0)
}

func TestPerRepoForgeEvictsWhenFull(t *testing.T) {
	at := freezeClock(t, time.Unix(1796287724, 0).UTC())
	p, _, f, _, _ := tokenForge(t, func(repo string) (*ForgeToken, error) {
		return &ForgeToken{RepoID: repoUUID, Token: repoToken}, nil
	})
	p.limit = 2
	ctx := context.Background()
	for _, name := range []string{"a/one", "b/two", "c/three"} {
		f.next = append(f.next, fileJSON("base64", b64("x")))
		_, err := p.ReadFile(ctx, name, "f", "main")
		wantNoError(t, "读 "+name, err)
	}
	wantEqual(t, "满了只留 2 条", p.size(), 2)
	// 过期的先清：把 a/one 的时刻拨回去之后再来一个新仓库，腾位置的就是它
	p.mu.Lock()
	for k, e := range p.entries {
		e.at = at.Add(-time.Minute)
		p.entries[k] = e
	}
	p.mu.Unlock()
	f.next = append(f.next, fileJSON("base64", b64("x")))
	_, err := p.ReadFile(ctx, "d/four", "f", "main")
	wantNoError(t, "读 d/four", err)
	wantEqual(t, "过期的两条都清掉、只剩新来的这一条", p.size(), 1)
}

// 可选能力（对账、公开 / 私有、本账号）同样按仓库挑适配器。
func TestPerRepoForgeOptionalAbilitiesFollowTheRepoToken(t *testing.T) {
	freezeClock(t, time.Unix(1796287724, 0).UTC())
	p, _, f, _, _ := tokenForge(t, func(string) (*ForgeToken, error) {
		return &ForgeToken{RepoID: repoUUID, Token: repoToken}, nil
	})
	ctx := context.Background()

	// 公开 / 私有：GET /repos/alice/one
	f.next = append(f.next, replyJSON(200, map[string]any{"private": true, "visibility": "private"}))
	vis, err := p.RepoVisibility(ctx, "alice/one")
	wantNoError(t, "查公开 / 私有", err)
	wantEqual(t, "私有的", vis, "private")
	wantEqual(t, "认证头", f.reqs[len(f.reqs)-1].auth, "Bearer "+repoToken)

	// 本账号：GET /user
	f.next = append(f.next, replyJSON(200, map[string]any{"login": "alice-bot"}))
	login, err := p.OwnLoginFor(ctx, "alice/one")
	wantNoError(t, "取本账号", err)
	wantEqual(t, "用户名", login, "alice-bot")
	wantEqual(t, "认证头", f.reqs[len(f.reqs)-1].path+" "+f.reqs[len(f.reqs)-1].auth, "/user Bearer "+repoToken)
	// 再问一次不问平台（适配器里记着）
	f.next = nil
	login, err = p.OwnLoginFor(ctx, "alice/one")
	wantNoError(t, "再取本账号", err)
	wantEqual(t, "用户名", login, "alice-bot")

	// 不带仓库的问法按配置里那一枚令牌回答
	f.next = append(f.next, replyJSON(200, map[string]any{"login": "platform-bot"}))
	login, err = p.OwnLogin(ctx)
	wantNoError(t, "按配置里的令牌取本账号", err)
	wantEqual(t, "用户名", login, "platform-bot")
	wantEqual(t, "认证头", f.reqs[len(f.reqs)-1].auth, "Bearer "+platformToken)
}

// withToken：同一个平台换一枚令牌——HTTP 客户端、源码包的地址与缓存都共用；令牌相同就返回自己。
func TestAtomGitForgeWithTokenSharesEverythingButTheToken(t *testing.T) {
	f := newFakeForge(t)
	base := f.client(platformToken)
	base.archiveBase = "https://git.example.test"
	base.archiveCache = newArchiveCache(t.TempDir(), 1<<20, testLogger(t))
	other := base.withToken(repoToken)
	if other == base {
		t.Fatal("令牌不同应当是另一个适配器")
	}
	wantEqual(t, "原来的适配器不改", base.token, platformToken)
	wantEqual(t, "新的令牌", other.token, repoToken)
	if other.client != base.client || other.archiveCache != base.archiveCache || other.base != base.base {
		t.Fatal("HTTP 客户端、源码包缓存、接口基址应当共用")
	}
	wantEqual(t, "源码包的地址", other.archiveBase, "https://git.example.test")
	if len(other.prHeads.entries) != 0 || other.ownLogin != "" {
		t.Fatal("「头提交在哪个仓库」与「本账号」应当各自一份、从空开始")
	}
	if base.withToken(platformToken) != base {
		t.Fatal("令牌相同应当返回自己")
	}
}

// NewRuntime 在 atomgit 模式下给配置里那一个适配器包上这一层，来源是控制面客户端。
func TestNewRuntimeWrapsTheAtomGitForgePerRepo(t *testing.T) {
	rt, err := NewRuntime(makeConfig(t, t.TempDir(), map[string]string{"OHPCD_WEBHOOK_FORGE_MODE": "atomgit"}))
	wantNoError(t, "起接入层", err)
	defer rt.Stop()
	p, ok := rt.forge.(*perRepoForge)
	if !ok {
		t.Fatalf("AtomGit 模式下应当是按仓库取令牌的一层: %T", rt.forge)
	}
	src, ok := p.src.(*ControlClient)
	if !ok || src != rt.control.(*ControlClient) {
		t.Fatal("按仓库取令牌的来源应当是这个运行时的控制面客户端")
	}
	wantEqual(t, "向控制面报的平台名", p.provider, SourceAtomGit)
	inner, ok := p.base.(*AtomGitForge)
	if !ok {
		t.Fatalf("内层应当是 AtomGit 的适配器: %T", p.base)
	}
	wantEqual(t, "内层适配器用的是配置里的令牌", inner.token, rt.cfg.AtomgitToken)
}

// NewRuntime 在 atomgit 模式下 GitHub 来源启用时，给 GitHub 的适配器同样包上按仓库取令牌的一层：平台名是 github，
// 来源是控制面客户端，内层是 GitHub 的适配器、用的是配置里的 GitHub 令牌。
func TestNewRuntimeWrapsTheGitHubForgePerRepo(t *testing.T) {
	rt, err := NewRuntime(makeConfig(t, t.TempDir(), map[string]string{
		"OHPCD_WEBHOOK_FORGE_MODE": "atomgit", "OHPCD_WEBHOOK_GITHUB_TOKEN": githubTokenOK,
	}))
	wantNoError(t, "起接入层", err)
	defer rt.Stop()
	if rt.github == nil {
		t.Fatal("配了 GitHub 令牌时 GitHub 来源应当启用")
	}
	p, ok := rt.github.(*perRepoForge)
	if !ok {
		t.Fatalf("GitHub 的适配器外面应当是按仓库取令牌的一层: %T", rt.github)
	}
	wantEqual(t, "向控制面报的平台名", p.provider, SourceGitHub)
	src, ok := p.src.(*ControlClient)
	if !ok || src != rt.control.(*ControlClient) {
		t.Fatal("按仓库取令牌的来源应当是这个运行时的控制面客户端")
	}
	inner, ok := p.base.(*GitHubForge)
	if !ok {
		t.Fatalf("内层应当是 GitHub 的适配器: %T", p.base)
	}
	wantEqual(t, "内层适配器用的是配置里的 GitHub 令牌", inner.token, rt.cfg.GitHubToken)
	if p.newWith("another-token-0004") == nil {
		t.Fatal("换令牌的函数不应当交回空")
	}
}

// ── 控制面客户端 ─────────────────────────────────────────────

func TestControlClientLooksUpAForgeToken(t *testing.T) {
	ctx := context.Background()
	h := newControlHarness(t, func(*http.Request) (*http.Response, error) {
		return okEnvelope(`{"repo_id": "` + repoUUID + `", "token": "` + repoToken + `"}`), nil
	})
	token, err := h.c.LookupForgeToken(ctx, " AtomGit ", "/Alice/One/")
	wantNoError(t, "取令牌", err)
	wantEqual(t, "发出去的地址", h.seen[0].URL.RequestURI(), "/v1/forge-token?full_name=alice%2Fone&provider=atomgit")
	wantEqual(t, "方法", h.seen[0].Method, http.MethodGet)
	wantEqual(t, "带的是服务令牌", h.seen[0].Header.Get("Authorization"), "Bearer "+controlToken)
	if token == nil || token.Token != repoToken || token.RepoID != repoUUID {
		t.Fatalf("取到的令牌不对: %+v", token)
	}
}

func TestControlClientForgeTokenTreatsMissingAsNone(t *testing.T) {
	ctx := context.Background()
	for name, data := range map[string]string{
		"data 为 null": `null`,
		"应答里没有令牌":     `{}`,
		"令牌不是文字":      `{"token": 7}`,
		"令牌是空串":       `{"token": ""}`,
	} {
		t.Run(name, func(t *testing.T) {
			h := newControlHarness(t, func(*http.Request) (*http.Response, error) { return okEnvelope(data), nil })
			token, err := h.c.LookupForgeToken(ctx, "atomgit", "alice/one")
			wantNoError(t, name, err)
			if token != nil {
				t.Errorf("%s：取到了 %+v（要 nil）", name, token)
			}
		})
	}
}

func TestControlClientForgeTokenReportsWhatTheControlPlaneSaid(t *testing.T) {
	ctx := context.Background()
	cases := []struct {
		name   string
		handle func(*http.Request) (*http.Response, error)
		status int
	}{
		{"控制面拒绝了请求", func(*http.Request) (*http.Response, error) {
			return jsonResponse(404, `{"ok": false, "error": {"code": "not_found", "message": "没有"}}`, nil), nil
		}, 404},
		{"data 不是对象", func(*http.Request) (*http.Response, error) {
			return jsonResponse(200, `{"ok": true, "data": [1]}`, nil), nil
		}, 200},
		{"连不上", func(*http.Request) (*http.Response, error) {
			return nil, errors.New("connection refused")
		}, 0},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			h := newControlHarness(t, c.handle)
			token, err := h.c.LookupForgeToken(ctx, "atomgit", "alice/one")
			if token != nil {
				t.Errorf("出错时取到了令牌 %+v", token)
			}
			var ce *ControlError
			if !errors.As(err, &ce) {
				t.Fatalf("err = %v（要 ControlError）", err)
			}
			wantEqual(t, "Status", ce.Status, c.status)
		})
	}
}
