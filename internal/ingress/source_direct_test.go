package ingress

// 源码直连的两个管理接口（source_direct.go）：POST /v1/repos/source-direct、POST /v1/repos/source-ticket。
// 两个平台都是假接口（按顺序回放应答、记下请求）。鉴权先于读请求体、请求体上限那两类用例在 security_test.go
// （同其余管理端点的那两张表）。

import (
	"bytes"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/OpenHarmonyPCDeveloper/ohpcd-runner/pkg/logx"
)

const (
	sdRepo = testRepo
	sdSHA  = "0123456789abcdef0123456789abcdef01234567"
	// 平台回的跳转地址：私有仓库的归档地址，查询串里带着只对这一次下载有效的凭据
	sdToken    = "FAKE-TICKET-TOKEN-0123456789"
	sdLocation = "https://codeload.github.com/" + sdRepo + "/legacy.tar.gz/refs/heads/main?token=" + sdToken

	sdUnknown = `,"visibility":"unknown","supported":false,"method":"","archive_url_prefix":"","git_url":""}`
	// sdRest：不能直连的应答里 visibility 后面的那一段
	sdRest        = `,"supported":false,"method":"","archive_url_prefix":"","git_url":""}`
	sdGitHubBody  = `{"repo":"` + sdRepo + `","provider":"github"}`
	sdTicketBody  = `{"repo":"` + sdRepo + `","sha":"` + sdSHA + `","provider":"github"}`
	sdUnsupported = `{"detail":"source_ticket_unsupported: 只有 GitHub（github.com）上的仓库能换限时下载地址"}`
)

func sdCall(t *testing.T, rt *Runtime, path, body string) *httptest.ResponseRecorder {
	t.Helper()
	return apiCall(t, rt, http.MethodPost, path, jsonHeader, []byte(body))
}

// sdRedirect：平台回的跳转（302 + Location）。
func sdRedirect(loc string) func(http.ResponseWriter, *http.Request) {
	return func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("Location", loc)
		w.WriteHeader(http.StatusFound)
	}
}

// sdNoSecrets：一段文字（应答或日志）里不该出现的东西——平台令牌、下载地址里的凭据、地址本身。
func sdNoSecrets(t *testing.T, what, text string) {
	t.Helper()
	for _, secret := range []string{githubTokenOK, "tok-1", sdToken, "?token="} {
		if strings.Contains(text, secret) {
			t.Errorf("%s 里出现了不该出现的内容（长度 %d）", what, len(secret))
		}
	}
}

// ── 这个仓库能不能直连 ─────────────────────────────────────────

// GitHub（公开的 github.com）：公开与私有仓库都能直连，取法是归档，地址前缀按仓库拼；平台令牌只在接入层进程里用
func TestSourceDirectGitHubPublicAndPrivate(t *testing.T) {
	rt, _, f, gh := newGitHubModeRuntime(t, nil, []func(http.ResponseWriter, *http.Request){
		reply(http.StatusOK, `{"private":false,"visibility":"public","default_branch":"main"}`),
		reply(http.StatusOK, `{"private":true,"visibility":"private","default_branch":"main"}`),
	})
	rec := sdCall(t, rt, "/v1/repos/source-direct", sdGitHubBody)
	wantBody(t, "公开仓库", rec, http.StatusOK,
		`{"provider":"github","visibility":"public","supported":true,"method":"archive",`+
			`"archive_url_prefix":"https://codeload.github.com/`+sdRepo+`/tar.gz/","git_url":""}`)
	sdNoSecrets(t, "公开仓库的应答", rec.Body.String())
	rec = sdCall(t, rt, "/v1/repos/source-direct", sdGitHubBody)
	wantBody(t, "私有仓库", rec, http.StatusOK,
		`{"provider":"github","visibility":"private","supported":true,"method":"archive",`+
			`"archive_url_prefix":"https://codeload.github.com/`+sdRepo+`/tar.gz/","git_url":""}`)
	sdNoSecrets(t, "私有仓库的应答", rec.Body.String())
	// 向平台问的是仓库详情（带平台令牌）；AtomGit 的接口没有被碰
	gh.wantRequests(t, "GET /repos/"+sdRepo, "GET /repos/"+sdRepo)
	if gh.reqs[0].auth != "Bearer "+githubTokenOK {
		t.Errorf("问 GitHub 时带的 Authorization 不对")
	}
	f.wantRequests(t, nil)
}

// GitHub：仓库不存在或令牌无权看到它（404）、平台的返回里看不出公开还是私有——都回答不知道，不能直连
func TestSourceDirectGitHubUnknown(t *testing.T) {
	rt, _, _, gh := newGitHubModeRuntime(t, nil, []func(http.ResponseWriter, *http.Request){
		reply(http.StatusNotFound, `{"message":"Not Found"}`),
		reply(http.StatusOK, `{"default_branch":"main"}`),
	})
	wantBody(t, "404", sdCall(t, rt, "/v1/repos/source-direct", sdGitHubBody), http.StatusOK, `{"provider":"github"`+sdUnknown)
	wantBody(t, "看不出公开还是私有", sdCall(t, rt, "/v1/repos/source-direct", sdGitHubBody), http.StatusOK, `{"provider":"github"`+sdUnknown)
	gh.wantRequests(t, "GET /repos/"+sdRepo, "GET /repos/"+sdRepo)
}

// GitHub 企业版（接口基址或 git 地址基址不是 github.com 的那两个）：不能直连，也不去问平台
func TestSourceDirectGitHubEnterpriseIsNotSupported(t *testing.T) {
	for _, c := range []struct{ name, key, value string }{
		{"接口基址是企业版的", "GitHubAPIBase", "https://ghe.example/api/v3"},
		{"接口基址带路径前缀", "GitHubAPIBase", "https://api.github.com/api/v3"},
		{"git 地址基址是别的", "GitHubGitBaseURL", "https://ghe.example"},
	} {
		t.Run(c.name, func(t *testing.T) {
			rt, _, _, gh := newGitHubModeRuntime(t, nil, nil)
			if c.key == "GitHubAPIBase" {
				rt.cfg.GitHubAPIBase = c.value
			} else {
				rt.cfg.GitHubGitBaseURL = c.value
			}
			wantBody(t, c.name, sdCall(t, rt, "/v1/repos/source-direct", sdGitHubBody), http.StatusOK, `{"provider":"github"`+sdUnknown)
			gh.wantRequests(t) // 没有去问平台
		})
	}
}

// AtomGit：公开仓库能直连，取法是 git，地址与接入层自己取源码包时用的同一个写法；私有仓库不能
func TestSourceDirectAtomGit(t *testing.T) {
	rt, _, f, gh := newGitHubModeRuntime(t, []func(http.ResponseWriter, *http.Request){
		reply(http.StatusOK, `{"public":true,"private":false}`),
		reply(http.StatusOK, `{"public":false,"private":true}`),
		reply(http.StatusOK, `{"name":"hello"}`),
	}, nil)
	const body = `{"repo":"` + sdRepo + `","provider":"atomgit"}`
	wantBody(t, "公开仓库", sdCall(t, rt, "/v1/repos/source-direct", body), http.StatusOK,
		`{"provider":"atomgit","visibility":"public","supported":true,"method":"git",`+
			`"archive_url_prefix":"","git_url":"https://atomgit.com/`+sdRepo+`.git"}`)
	wantBody(t, "私有仓库", sdCall(t, rt, "/v1/repos/source-direct", body), http.StatusOK,
		`{"provider":"atomgit","visibility":"private"`+sdRest)
	wantBody(t, "看不出公开还是私有", sdCall(t, rt, "/v1/repos/source-direct", body), http.StatusOK,
		`{"provider":"atomgit"`+sdUnknown)
	f.wantRequests(t, []string{"GET /repos/" + sdRepo, "GET /repos/" + sdRepo, "GET /repos/" + sdRepo})
	if f.reqs[0].auth != "Bearer tok-1" {
		t.Errorf("问 AtomGit 时带的 Authorization 不对")
	}
	gh.wantRequests(t)
}

// 本地目录模式：没有托管平台可问，一律不能直连
func TestSourceDirectLocalMode(t *testing.T) {
	rt, _, _ := newKeyServer(t)
	wantBody(t, "本地目录模式", sdCall(t, rt, "/v1/repos/source-direct", sdGitHubBody), http.StatusOK,
		`{"provider":"github"`+sdUnknown)
	wantBody(t, "本地目录模式、不带平台", sdCall(t, rt, "/v1/repos/source-direct", `{"repo":"`+sdRepo+`"}`), http.StatusOK,
		`{"provider":"atomgit"`+sdUnknown)
}

// 平台出错：限流回 429（detail 以类名开头，同其余管理端点），故障回 502（detail 只有固定的错误码，
// 上游原文只写日志）；应答里没有令牌
func TestSourceDirectPlatformErrors(t *testing.T) {
	rt, _, _, gh := newGitHubModeRuntime(t, nil, []func(http.ResponseWriter, *http.Request){
		func(w http.ResponseWriter, _ *http.Request) {
			w.Header().Set("Retry-After", "30")
			reply(http.StatusTooManyRequests, `{"message":"API rate limit exceeded"}`)(w, nil)
		},
		reply(http.StatusInternalServerError, `{"message":"boom"}`),
	})
	rec := sdCall(t, rt, "/v1/repos/source-direct", sdGitHubBody)
	wantBody(t, "平台限流", rec, http.StatusTooManyRequests, `{"detail":"ForgeError: GET /repos/`+sdRepo+`: HTTP 429"}`)
	if rec.Header().Get("Retry-After") != "30" {
		t.Errorf("平台限流时没有透传 Retry-After（%q）", rec.Header().Get("Retry-After"))
	}
	sdNoSecrets(t, "平台限流的应答", rec.Body.String())
	rec = sdCall(t, rt, "/v1/repos/source-direct", sdGitHubBody)
	wantBody(t, "平台故障", rec, http.StatusBadGateway, `{"detail":"forge_error"}`)
	sdNoSecrets(t, "平台故障的应答", rec.Body.String())
	gh.wantRequests(t, "GET /repos/"+sdRepo, "GET /repos/"+sdRepo)
}

// 仓库详情里公开 / 私有的各种写法：只认真正的布尔值与那几个固定的写法
func TestVisibilityOf(t *testing.T) {
	cases := []struct {
		fields string
		want   string
	}{
		{`{}`, ""},
		{`{"private":false}`, visibilityPublic}, // GitHub 公开仓库的写法
		{`{"private":true}`, visibilityPrivate},
		{`{"private":true,"visibility":"internal"}`, visibilityPrivate},
		{`{"public":true}`, visibilityPublic},
		{`{"public":false,"private":false,"internal":true}`, visibilityPrivate},
		{`{"visibility":"public"}`, visibilityPublic},
		{`{"visibility":"private"}`, visibilityPrivate},
		{`{"visibility":"internal"}`, visibilityPrivate},
		{`{"visibility":"whatever"}`, ""},
		{`{"private":"true"}`, ""},
		{`{"private":null,"public":null}`, ""},
		{`{"public":"false","private":0}`, ""},
	}
	for _, c := range cases {
		var m map[string]any
		if err := json.Unmarshal([]byte(c.fields), &m); err != nil {
			t.Fatalf("测试自己没造对：%v", err)
		}
		if got := visibilityOf(m); got != c.want {
			t.Errorf("visibilityOf(%s) = %q，应为 %q", c.fields, got, c.want)
		}
	}
}

// ── 换限时下载地址 ────────────────────────────────────────────

// sdTicketServer：账本里有这个 GitHub 仓库的 Runtime，日志写进缓冲区（核对日志里没有地址与令牌）。
func sdTicketServer(t *testing.T, ghReplies ...func(http.ResponseWriter, *http.Request)) (*Runtime, *fakeGitHub, *bytes.Buffer) {
	t.Helper()
	rt, h, _, gh := newGitHubModeRuntime(t, nil, ghReplies)
	insertDelivery(t, h.store, "sd-ticket", func(d *DeliveryInsert) { d.Repo, d.Provider = sdRepo, SourceGitHub })
	var logs bytes.Buffer
	rt.log = logx.New(&logs, logx.Info, nil)
	return rt, gh, &logs
}

// 换到了：向 GitHub 请求 tarball，不跟随跳转，把跳转地址交给控制面；地址与平台令牌不进日志
func TestSourceTicketReturnsTheRedirectWithoutFollowingIt(t *testing.T) {
	before := time.Now().UTC()
	rt, gh, logs := sdTicketServer(t, sdRedirect(sdLocation))
	rec := sdCall(t, rt, "/v1/repos/source-ticket", sdTicketBody)
	if rec.Code != http.StatusOK {
		t.Fatalf("状态 %d，正文 %s（要 200）", rec.Code, trunc(rec.Body.String(), 300))
	}
	var out struct {
		URL       string `json:"url"`
		ExpiresAt string `json:"expires_at"`
	}
	if err := json.Unmarshal(rec.Body.Bytes(), &out); err != nil {
		t.Fatalf("应答不是 JSON：%v", err)
	}
	if out.URL != sdLocation {
		t.Errorf("换来的地址 = %q，应为平台回的跳转地址", out.URL)
	}
	expires, err := time.Parse(time.RFC3339, out.ExpiresAt)
	if err != nil || expires.Before(before.Add(sourceTicketTTL-time.Second)) || expires.After(time.Now().UTC().Add(sourceTicketTTL+time.Second)) {
		t.Errorf("expires_at = %q（%v），应为现在加 %s", out.ExpiresAt, err, sourceTicketTTL)
	}
	// 平台只收到一个请求（tarball），带着平台令牌；跳转没有被跟随（跟了就会再去连 codeload.github.com）
	gh.wantRequests(t, "GET /repos/"+sdRepo+"/tarball/"+sdSHA)
	if gh.reqs[0].auth != "Bearer "+githubTokenOK {
		t.Errorf("向 GitHub 换地址时带的 Authorization 不对")
	}
	// 平台令牌不出现在应答里；应答与日志里都没有平台令牌（下载地址里的凭据是交给控制面的，另算）
	sdNoSecretsAllowingTicket(t, "应答", rec.Body.String())
	sdNoSecretsAllowingTicket(t, "日志", logs.String())
	if strings.Contains(logs.String(), sdLocation) || strings.Contains(logs.String(), sdToken) {
		t.Error("下载地址（带着凭据）进了日志")
	}
	if !strings.Contains(logs.String(), "codeload.github.com") {
		t.Errorf("日志里应记下跳转地址的主机名：%s", trunc(logs.String(), 300))
	}
}

// sdNoSecretsAllowingTicket：平台令牌（接入层自己的那一枚）不得出现；下载地址里的凭据不在这一条里（上一个用例另查）。
func sdNoSecretsAllowingTicket(t *testing.T, what, text string) {
	t.Helper()
	for _, secret := range []string{githubTokenOK, "tok-1", testToken} {
		if strings.Contains(text, secret) {
			t.Errorf("%s 里出现了平台令牌或控制面令牌（长度 %d）", what, len(secret))
		}
	}
}

// 提交不存在 → 404；平台限流 → 429（透传 Retry-After）；平台故障 → 502。应答与日志里没有地址与令牌
func TestSourceTicketPlatformErrors(t *testing.T) {
	rt, _, logs := sdTicketServer(t,
		reply(http.StatusNotFound, `{"message":"Not Found"}`),
		func(w http.ResponseWriter, _ *http.Request) {
			w.Header().Set("Retry-After", "30")
			reply(http.StatusTooManyRequests, `{"message":"rate limited"}`)(w, nil)
		},
		reply(http.StatusInternalServerError, `{"message":"boom"}`))
	wantBody(t, "提交不存在", sdCall(t, rt, "/v1/repos/source-ticket", sdTicketBody), http.StatusNotFound, `{"detail":"commit not found"}`)
	rec := sdCall(t, rt, "/v1/repos/source-ticket", sdTicketBody)
	if rec.Code != http.StatusTooManyRequests || rec.Header().Get("Retry-After") != "30" {
		t.Errorf("平台限流 = %d %s（要 429，带 Retry-After: 30）", rec.Code, trunc(rec.Body.String(), 200))
	}
	rec = sdCall(t, rt, "/v1/repos/source-ticket", sdTicketBody)
	if rec.Code != http.StatusBadGateway {
		t.Errorf("平台故障 = %d %s（要 502）", rec.Code, trunc(rec.Body.String(), 200))
	}
	sdNoSecrets(t, "日志", logs.String())
}

// 平台回的跳转地址不是 https、带着用户名口令，或者根本没有跳转地址 → 502，不交给控制面，也不进日志
func TestSourceTicketRefusesBadRedirect(t *testing.T) {
	for _, loc := range []string{"http://codeload.github.com/x/y/legacy.tar.gz?token=" + sdToken, "https://u:p@" + "codeload.github.com/x/y", ""} {
		rt, _, logs := sdTicketServer(t, sdRedirect(loc))
		rec := sdCall(t, rt, "/v1/repos/source-ticket", sdTicketBody)
		if rec.Code != http.StatusBadGateway {
			t.Errorf("跳转地址 %q = %d %s（要 502）", loc[:8], rec.Code, trunc(rec.Body.String(), 200))
		}
		sdNoSecrets(t, "日志", logs.String())
	}
}

// 不能换地址的情形：AtomGit 上的仓库、GitHub 企业版、本地目录模式——都是 400，不去问平台
func TestSourceTicketOnlyForGitHub(t *testing.T) {
	rt, gh, _ := sdTicketServer(t)
	rec := sdCall(t, rt, "/v1/repos/source-ticket", `{"repo":"`+sdRepo+`","sha":"`+sdSHA+`","provider":"atomgit"}`)
	wantBody(t, "AtomGit 上的仓库", rec, http.StatusBadRequest, sdUnsupported)
	rt.cfg.GitHubAPIBase = "https://ghe.example/api/v3"
	wantBody(t, "GitHub 企业版", sdCall(t, rt, "/v1/repos/source-ticket", sdTicketBody), http.StatusBadRequest, sdUnsupported)
	gh.wantRequests(t) // 两种都没有去问平台

	local, _, _ := newKeyServer(t)
	wantBody(t, "本地目录模式", sdCall(t, local, "/v1/repos/source-ticket", sdTicketBody), http.StatusBadRequest, sdUnsupported)
}

// 账本里没有这个仓库（没收过事件、没被手动触发过）：404，不去问平台
func TestSourceTicketNeedsARegisteredRepo(t *testing.T) {
	rt, _, _, gh := newGitHubModeRuntime(t, nil, nil)
	wantBody(t, "账本里没有", sdCall(t, rt, "/v1/repos/source-ticket", `{"repo":"someone/private","sha":"`+sdSHA+`","provider":"github"}`),
		http.StatusNotFound, `{"detail":"repo not found"}`)
	gh.wantRequests(t)
}

// 请求体不合规矩：没有请求体、不是对象、不是 JSON、缺字段、提交号不是完整的 40 位、平台不合规、仓库不是 owner/name
func TestSourceBodyValidation(t *testing.T) {
	rt, _, _, _ := newGitHubModeRuntime(t, nil, nil)
	cases := []struct {
		name, path, body string
		status           int
		want             string
	}{
		{"没有请求体", "/v1/repos/source-direct", "", 422, `"type":"missing"`},
		{"不是对象", "/v1/repos/source-direct", `[1,2]`, 422, `"type":"model_attributes_type"`},
		{"不是 JSON", "/v1/repos/source-direct", `{`, 422, `"type":"json_invalid"`},
		{"缺 repo", "/v1/repos/source-direct", `{"provider":"github"}`, 422, `"loc":["body","repo"],"msg":"Field required"`},
		{"repo 太短", "/v1/repos/source-direct", `{"repo":"a"}`, 422, `"type":"string_too_short","loc":["body","repo"]`},
		{"平台不合规", "/v1/repos/source-direct", `{"repo":"` + sdRepo + `","provider":"Git Hub"}`, 422, `"type":"string_pattern_mismatch","loc":["body","provider"]`},
		{"仓库不是 owner/name", "/v1/repos/source-direct", `{"repo":"hello"}`, 400, `{"detail":"repo 要写成 owner/name"}`},
		{"仓库带路径穿越", "/v1/repos/source-direct", `{"repo":"../` + sdRepo + `"}`, 400, `{"detail":"repo 要写成 owner/name"}`},
		{"缺 sha", "/v1/repos/source-ticket", `{"repo":"` + sdRepo + `"}`, 422, `"loc":["body","sha"],"msg":"Field required"`},
		{"提交号太短", "/v1/repos/source-ticket", `{"repo":"` + sdRepo + `","sha":"abc123"}`, 422, `"type":"string_pattern_mismatch","loc":["body","sha"]`},
		{"提交号 64 位", "/v1/repos/source-ticket", `{"repo":"` + sdRepo + `","sha":"` + sdSHA + sdSHA[:24] + `"}`, 422, `"type":"string_pattern_mismatch","loc":["body","sha"]`},
		{"提交号不是字符串", "/v1/repos/source-ticket", `{"repo":"` + sdRepo + `","sha":123}`, 422, `"type":"string_type","loc":["body","sha"]`},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			rec := sdCall(t, rt, c.path, c.body)
			if rec.Code != c.status || !strings.Contains(rec.Body.String(), c.want) {
				t.Errorf("应答 %d %s（要 %d，含 %s）", rec.Code, trunc(rec.Body.String(), 300), c.status, c.want)
			}
		})
	}
}

// 大写的提交号照常受理（拼进平台接口路径之前转成小写）
func TestSourceTicketLowercasesTheSHA(t *testing.T) {
	rt, gh, _ := sdTicketServer(t, sdRedirect(sdLocation))
	rec := sdCall(t, rt, "/v1/repos/source-ticket", `{"repo":"`+sdRepo+`","sha":"`+strings.ToUpper(sdSHA)+`","provider":"github"}`)
	if rec.Code != http.StatusOK {
		t.Fatalf("状态 %d，正文 %s（要 200）", rec.Code, trunc(rec.Body.String(), 300))
	}
	gh.wantRequests(t, "GET /repos/"+sdRepo+"/tarball/"+sdSHA)
}
