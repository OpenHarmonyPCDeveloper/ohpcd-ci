package dispatch

// 源码直连的两条出站调用（source_direct.go）的线格式与应答映射。假接入层同 client_test.go。
//
// 钉住四件事：请求行 / 头 / 体逐字节正确（provider 给了才带）；接入层的应答怎么整理成 SourceDirect / SourceTicket；
// 接入层的各种坏应答一律 502；换来的下载地址是机密——出错的路径上既不进错误文案，也不进日志。

import (
	"context"
	"errors"
	"net/http"
	"sort"
	"strings"
	"testing"
	"time"

	"github.com/OpenHarmonyPCDeveloper/ohpcd-kernel/py"
)

const (
	// 单元测试用的占位值：仓库、提交号、换来的地址（地址里的查询串是编的凭据，不是真令牌）。
	sdRepo   = "ohpcd-demo/hello"
	sdSHA    = "0123456789abcdef0123456789abcdef01234567"
	sdTicket = "https://codeload.github.com/ohpcd-demo/hello/legacy.tar.gz/refs/head/main?token=FAKE-TICKET-VALUE"
)

func sourceDirectBody(over ...any) string {
	body := py.NewOD("provider", "github", "visibility", "private", "supported", true, "method", "archive",
		"archive_url_prefix", "https://codeload.github.com/ohpcd-demo/hello/tar.gz/", "git_url", "")
	for i := 0; i < len(over); i += 2 {
		body.Set(over[i].(string), over[i+1])
	}
	text, err := py.Dumps(body)
	if err != nil {
		panic(err)
	}
	return text
}

func sourceTicketBody() string {
	return `{"url": "` + sdTicket + `", "expires_at": "2026-12-10T05:05:00Z"}`
}

// ─────────────────────────────────────────────────────────────
// 这个仓库能不能直连
// ─────────────────────────────────────────────────────────────

func TestRepoSourceDirectRequestAndAnswer(t *testing.T) {
	client, fake := newTestClient(t, func(seenRequest) *http.Response { return jsonReply(200, sourceDirectBody()) })
	out, err := client.RepoSourceDirect(context.Background(), sdRepo, "github")
	if err != nil {
		t.Fatalf("查询源码直连能力: %v", err)
	}
	requests := fake.requests()
	if len(requests) != 1 {
		t.Fatalf("接入了 %d 个请求，应为 1 个", len(requests))
	}
	one := requests[0]
	if one.method != "POST" || one.target != "/v1/repos/source-direct" {
		t.Errorf("请求行是 %s %s", one.method, one.target)
	}
	if one.auth != "Bearer "+testToken || one.ctype != "application/json" {
		t.Errorf("请求头：鉴权 %q，内容类型 %q", one.auth, one.ctype)
	}
	if want := `{"repo":"` + sdRepo + `","provider":"github"}`; one.body != want {
		t.Errorf("请求体是 %s，应为 %s", one.body, want)
	}
	want := &SourceDirect{Provider: "github", Visibility: "private", Supported: true, Method: "archive",
		ArchiveURLPrefix: "https://codeload.github.com/ohpcd-demo/hello/tar.gz/"}
	if *out != *want {
		t.Errorf("应答整理成了 %+v，应为 %+v", *out, *want)
	}
}

// provider 不给就没有这个键（由接入层按账本推断）；unknown 整理成空串。
func TestRepoSourceDirectProviderIsOmittedWhenNotGiven(t *testing.T) {
	client, fake := newTestClient(t, func(seenRequest) *http.Response {
		return jsonReply(200, sourceDirectBody("provider", "atomgit", "visibility", "unknown", "supported", false,
			"method", "", "archive_url_prefix", ""))
	})
	out, err := client.RepoSourceDirect(context.Background(), sdRepo, "")
	if err != nil {
		t.Fatalf("查询源码直连能力: %v", err)
	}
	if body := fake.requests()[0].body; body != `{"repo":"`+sdRepo+`"}` {
		t.Errorf("请求体是 %s", body)
	}
	want := &SourceDirect{Provider: "atomgit", Supported: false, GitURL: ""}
	if *out != *want {
		t.Errorf("应答整理成了 %+v，应为 %+v", *out, *want)
	}
}

// git 取法（AtomGit 的公开仓库）：地址原样交给控制面，由它再按允许名单核对。
func TestRepoSourceDirectGitAnswer(t *testing.T) {
	client, _ := newTestClient(t, func(seenRequest) *http.Response {
		return jsonReply(200, sourceDirectBody("provider", "atomgit", "visibility", "public", "method", "git",
			"archive_url_prefix", "", "git_url", "https://atomgit.com/ohpcd-demo/hello.git"))
	})
	out, err := client.RepoSourceDirect(context.Background(), sdRepo, "atomgit")
	if err != nil {
		t.Fatalf("查询源码直连能力: %v", err)
	}
	if out.Method != "git" || out.GitURL != "https://atomgit.com/ohpcd-demo/hello.git" || out.ArchiveURLPrefix != "" ||
		out.Visibility != "public" || !out.Supported {
		t.Errorf("应答整理成了 %+v", *out)
	}
}

// 应答的形状不对：六个键缺一个、类型不对、公开 / 私有写了别的词，都是 502。
func TestRepoSourceDirectBadAnswersAre502(t *testing.T) {
	base := sourceDirectBody()
	cases := map[string]string{
		"not json":          "<html>login</html>",
		"json array":        `[1, 2]`,
		"empty object":      `{}`,
		"no provider":       strings.Replace(base, `"provider":"github",`, "", 1),
		"provider not text": strings.Replace(base, `"provider":"github"`, `"provider":1`, 1),
		"provider empty":    strings.Replace(base, `"provider":"github"`, `"provider":""`, 1),
		"no visibility":     strings.Replace(base, `"visibility":"private",`, "", 1),
		"visibility other":  strings.Replace(base, `"visibility":"private"`, `"visibility":"internal"`, 1),
		"visibility null":   strings.Replace(base, `"visibility":"private"`, `"visibility":null`, 1),
		"no supported":      strings.Replace(base, `"supported":true,`, "", 1),
		"supported text":    strings.Replace(base, `"supported":true`, `"supported":"yes"`, 1),
		"no method":         strings.Replace(base, `"method":"archive",`, "", 1),
		"no prefix":         strings.Replace(base, `"archive_url_prefix":"https://codeload.github.com/ohpcd-demo/hello/tar.gz/",`, "", 1),
		"prefix not text":   strings.Replace(base, `"archive_url_prefix":"https://codeload.github.com/ohpcd-demo/hello/tar.gz/"`, `"archive_url_prefix":[]`, 1),
		"no git_url":        strings.Replace(base, `,"git_url":""`, "", 1),
	}
	names := make([]string, 0, len(cases))
	for name := range cases {
		names = append(names, name)
	}
	sort.Strings(names)
	for _, name := range names {
		t.Run(name, func(t *testing.T) {
			client, _ := newTestClient(t, func(seenRequest) *http.Response { return jsonReply(200, cases[name]) })
			_, err := client.RepoSourceDirect(context.Background(), sdRepo, "")
			e := wantError(t, err, 502, CodeIngressUnreachable)
			if e.Message != "接入层的源码直连应答形状不对" && e.Message != "接入层的应答不是 JSON" &&
				e.Message != "接入层的应答不是 JSON 对象" {
				t.Errorf("文案是 %q", e.Message)
			}
		})
	}
}

// ─────────────────────────────────────────────────────────────
// 换限时下载地址
// ─────────────────────────────────────────────────────────────

func TestRepoSourceTicketRequestAndAnswer(t *testing.T) {
	client, fake := newTestClient(t, func(seenRequest) *http.Response { return jsonReply(200, sourceTicketBody()) })
	out, err := client.RepoSourceTicket(context.Background(), sdRepo, sdSHA, "github")
	if err != nil {
		t.Fatalf("换限时下载地址: %v", err)
	}
	one := fake.requests()[0]
	if one.method != "POST" || one.target != "/v1/repos/source-ticket" {
		t.Errorf("请求行是 %s %s", one.method, one.target)
	}
	if one.auth != "Bearer "+testToken || one.ctype != "application/json" {
		t.Errorf("请求头：鉴权 %q，内容类型 %q", one.auth, one.ctype)
	}
	if want := `{"repo":"` + sdRepo + `","sha":"` + sdSHA + `","provider":"github"}`; one.body != want {
		t.Errorf("请求体是 %s，应为 %s", one.body, want)
	}
	if out.URL != sdTicket {
		t.Errorf("换来的地址不对：%q", out.URL)
	}
	if want, _ := time.Parse(time.RFC3339, "2026-12-10T05:05:00Z"); !out.ExpiresAt.Equal(want) {
		t.Errorf("有效期是 %v", out.ExpiresAt)
	}
}

func TestRepoSourceTicketProviderIsOmittedWhenNotGiven(t *testing.T) {
	client, fake := newTestClient(t, func(seenRequest) *http.Response { return jsonReply(200, sourceTicketBody()) })
	if _, err := client.RepoSourceTicket(context.Background(), sdRepo, sdSHA, ""); err != nil {
		t.Fatalf("换限时下载地址: %v", err)
	}
	if want := `{"repo":"` + sdRepo + `","sha":"` + sdSHA + `"}`; fake.requests()[0].body != want {
		t.Errorf("请求体是 %s", fake.requests()[0].body)
	}
}

// 地址在、别的不对（有效期写坏了）时也是 502，而且错误文案里不回显应答的正文——正文里带着地址。
func TestRepoSourceTicketBadAnswersAre502AndNeverEchoTheAddress(t *testing.T) {
	cases := map[string]string{
		"not json":         "<html>login</html>",
		"json array":       `[]`,
		"empty object":     `{}`,
		"no url":           `{"expires_at": "2026-12-10T05:05:00Z"}`,
		"url empty":        `{"url": "", "expires_at": "2026-12-10T05:05:00Z"}`,
		"url not text":     `{"url": 5, "expires_at": "2026-12-10T05:05:00Z"}`,
		"no expires_at":    `{"url": "` + sdTicket + `"}`,
		"expires not rfc":  `{"url": "` + sdTicket + `", "expires_at": "5 minutes"}`,
		"expires not text": `{"url": "` + sdTicket + `", "expires_at": 300}`,
	}
	names := make([]string, 0, len(cases))
	for name := range cases {
		names = append(names, name)
	}
	sort.Strings(names)
	for _, name := range names {
		t.Run(name, func(t *testing.T) {
			logs := captureLogs(t)
			client, _ := newTestClient(t, func(seenRequest) *http.Response { return jsonReply(200, cases[name]) })
			_, err := client.RepoSourceTicket(context.Background(), sdRepo, sdSHA, "")
			e := wantError(t, err, 502, CodeIngressUnreachable)
			if strings.Contains(e.Message, "FAKE-TICKET-VALUE") || strings.Contains(logs.String(), "FAKE-TICKET-VALUE") {
				t.Errorf("换来的地址漏进了错误文案或日志：%q / %s", e.Message, logs.String())
			}
		})
	}
}

// 接入层回的不是 2xx（平台限流、提交不存在、这个仓库不能换地址、两边令牌不一致、它自己的故障）或根本连不上：
// 两条调用一律 502，调用方不必区分；令牌不进错误文案，也不进日志。
func TestSourceDirectCallsTurnEveryIngressFailureInto502(t *testing.T) {
	answers := map[string]func() *http.Response{
		"400": func() *http.Response { return jsonReply(400, `{"detail": "repo 要写成 owner/name"}`) },
		"404": func() *http.Response { return jsonReply(404, `{"detail": "commit not found"}`) },
		"413": func() *http.Response { return jsonReply(413, `{"detail": "request body too large"}`) },
		"422": func() *http.Response {
			return jsonReply(422, `{"detail": [{"loc": ["body", "repo"], "msg": "Field required"}]}`)
		},
		"429":      func() *http.Response { return jsonReply(429, `{"detail": "rate limited"}`) },
		"500":      func() *http.Response { return jsonReply(500, `{"detail": "forge exploded"}`) },
		"302":      func() *http.Response { return redirectReply(302, "http://other.example/x") },
		"401":      func() *http.Response { return jsonReply(401, `{"detail": "invalid token"}`) },
		"not json": func() *http.Response { return textReply(200, "<html>login</html>") },
		"unusable": unusableAnswers()["502"],
	}
	names := make([]string, 0, len(answers))
	for name := range answers {
		names = append(names, name)
	}
	sort.Strings(names)
	for _, name := range names {
		t.Run(name, func(t *testing.T) {
			logs := captureLogs(t)
			answer := answers[name]
			client, _ := newTestClient(t, func(seenRequest) *http.Response { return answer() })
			ctx := context.Background()
			_, err := client.RepoSourceDirect(ctx, sdRepo, "")
			wantError(t, err, 502, CodeIngressUnreachable)
			_, err = client.RepoSourceTicket(ctx, sdRepo, sdSHA, "")
			wantError(t, err, 502, CodeIngressUnreachable)
			if strings.Contains(logs.String(), testToken) {
				t.Errorf("日志里漏出了令牌：%s", logs.String())
			}
		})
	}
	// 网络层失败
	client, fake := newTestClient(t, func(seenRequest) *http.Response { return jsonReply(200, sourceTicketBody()) })
	fake.failure = errors.New("boom")
	wantError(t, errOf(func() error { _, e := client.RepoSourceDirect(context.Background(), sdRepo, ""); return e }),
		502, CodeIngressUnreachable)
	wantError(t, errOf(func() error { _, e := client.RepoSourceTicket(context.Background(), sdRepo, sdSHA, ""); return e }),
		502, CodeIngressUnreachable)
}

// 调用方已经取消了请求：不发出去，取消的原因原样交回。
func TestSourceDirectCallsPassCancellationThrough(t *testing.T) {
	client, fake := newTestClient(t, func(seenRequest) *http.Response { return jsonReply(200, sourceTicketBody()) })
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	if _, err := client.RepoSourceDirect(ctx, sdRepo, ""); !errors.Is(err, context.Canceled) {
		t.Errorf("查询：错误是 %v", err)
	}
	if _, err := client.RepoSourceTicket(ctx, sdRepo, sdSHA, ""); !errors.Is(err, context.Canceled) {
		t.Errorf("换地址：错误是 %v", err)
	}
	if len(fake.requests()) != 0 {
		t.Errorf("取消之后还是发出了 %d 个请求", len(fake.requests()))
	}
}

// ─────────────────────────────────────────────────────────────
// 经 Service 调用
// ─────────────────────────────────────────────────────────────

// 没配接入层：503 ingress_not_configured（同手动触发入口与取源码包）。
func TestServiceSourceDirectCallsWithoutIngressAre503(t *testing.T) {
	s := &Service{Config: settingsWith("url", "")}
	_, err := s.RepoSourceDirect(context.Background(), sdRepo, "")
	wantError(t, err, 503, CodeIngressNotConfigured)
	_, err = s.RepoSourceTicket(context.Background(), sdRepo, sdSHA, "")
	wantError(t, err, 503, CodeIngressNotConfigured)
	if s.built != nil {
		t.Error("没配接入层却建了客户端")
	}
}

// 注入的客户端没有这两条调用（只有手动触发那三条的桩）：报 TypeError，不去碰配置。
func TestServiceSourceDirectCallsNeedACapableClient(t *testing.T) {
	s := stubbed(&stubIngress{})
	for _, call := range []func() error{
		func() error { _, err := s.RepoSourceDirect(context.Background(), sdRepo, ""); return err },
		func() error { _, err := s.RepoSourceTicket(context.Background(), sdRepo, sdSHA, ""); return err },
	} {
		err := call()
		var internal *py.InternalError
		if !errors.As(err, &internal) || internal.Kind != "TypeError" {
			t.Errorf("错误是 %T（%v），想要 TypeError", err, err)
		}
	}
	if s.built != nil {
		t.Error("注入了桩却按配置建了客户端")
	}
}

// sourceCapableStub：手动触发那三条的桩，再加上源码直连的两条。
type sourceCapableStub struct {
	stubIngress
	direct *SourceDirect
	ticket *SourceTicket
	err    error
	calls  []string
}

func (s *sourceCapableStub) RepoSourceDirect(_ context.Context, repo, provider string) (*SourceDirect, error) {
	s.calls = append(s.calls, "direct "+repo+" "+provider)
	return s.direct, s.err
}

func (s *sourceCapableStub) RepoSourceTicket(_ context.Context, repo, sha, provider string) (*SourceTicket, error) {
	s.calls = append(s.calls, "ticket "+repo+" "+sha+" "+provider)
	return s.ticket, s.err
}

// 按配置建的那一个客户端实现了这两条；注入的桩有这两条时就用它，参数原样递过去。
func TestServiceSourceDirectCallsUseTheInjectedClient(t *testing.T) {
	direct := &SourceDirect{Provider: "github", Visibility: "private", Supported: true, Method: "archive"}
	ticket := &SourceTicket{URL: sdTicket}
	stub := &sourceCapableStub{direct: direct, ticket: ticket}
	s := &Service{Config: settingsWith(), GetIngress: func() (Ingress, error) { return stub, nil }}
	out, err := s.RepoSourceDirect(context.Background(), sdRepo, "github")
	if err != nil || out != direct {
		t.Fatalf("查询：%v / %v", out, err)
	}
	got, err := s.RepoSourceTicket(context.Background(), sdRepo, sdSHA, "")
	if err != nil || got != ticket {
		t.Fatalf("换地址：%v / %v", got, err)
	}
	want := []string{"direct " + sdRepo + " github", "ticket " + sdRepo + " " + sdSHA + " "}
	if strings.Join(stub.calls, "|") != strings.Join(want, "|") {
		t.Errorf("调用是 %v，应为 %v", stub.calls, want)
	}
	// 真的客户端（按配置惰性创建的那一个）也实现了这两条
	real := &Service{Config: settingsWith()}
	t.Cleanup(real.Close)
	client, err := real.ingress()
	if err != nil {
		t.Fatal(err)
	}
	if _, ok := client.(SourceDirectQuerier); !ok {
		t.Errorf("%T 没有源码直连能力的查询", client)
	}
	if _, ok := client.(SourceTicketExchanger); !ok {
		t.Errorf("%T 没有换限时下载地址的调用", client)
	}
}
