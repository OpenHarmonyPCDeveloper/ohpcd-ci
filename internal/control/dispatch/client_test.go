package dispatch

// client.go 的线格式契约（原实现的单元测试的移植；httpx.MockTransport 在这里是一个记请求、
// 按预设应答的假接入层，不依赖真实接入层）。
//
// 钉住四件事：请求行 / 头 / 体逐字节正确；进程内只有一个客户端、不跟随重定向、不读环境里的代理；接入层各种应答
// 怎么映射成控制面的错误码；令牌不会从任何一条错误路径漏出来（错误文案与日志都查）。

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"io"
	"log/slog"
	"net"
	"net/http"
	"net/http/httptest"
	"net/url"
	"sort"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/OpenHarmonyPCDeveloper/ohpcd-kernel/control/domain"
	"github.com/OpenHarmonyPCDeveloper/ohpcd-kernel/py"
)

const (
	testBase = "http://ingress.test:8093"
	headSHA  = "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa"
	runID    = "11111111-2222-4333-8444-555555555555"
	ciPath   = ".github/workflows/ci.yml"
)

var (
	testToken  = "ing-" + strings.Repeat("T", 45) // 单元测试用的占位令牌
	otherToken = "ing-" + strings.Repeat("O", 45)
)

// seenRequest：假接入层收到的一个请求（请求行、鉴权头、内容类型、Accept-Encoding、正文原文）。
type seenRequest struct {
	method, target, auth, ctype string
	accept                      string
	body                        string
}

// fakeIngress：httpx.MockTransport 的对应物——每个请求先记下来，再交给 answer 应答；failure 非空时是网络层的失败。
type fakeIngress struct {
	mu      sync.Mutex
	seen    []seenRequest
	answer  func(seenRequest) *http.Response
	failure error
}

func (f *fakeIngress) RoundTrip(req *http.Request) (*http.Response, error) {
	var raw []byte
	if req.Body != nil {
		raw, _ = io.ReadAll(req.Body)
	}
	one := seenRequest{method: req.Method, target: req.URL.RequestURI(),
		auth: req.Header.Get("Authorization"), ctype: req.Header.Get("Content-Type"),
		accept: req.Header.Get("Accept-Encoding"), body: string(raw)}
	f.mu.Lock()
	f.seen = append(f.seen, one)
	f.mu.Unlock()
	if f.failure != nil {
		return nil, f.failure
	}
	if f.answer == nil {
		return nil, errors.New("the fake ingress has no answer")
	}
	return f.answer(one), nil
}

func (f *fakeIngress) requests() []seenRequest {
	f.mu.Lock()
	defer f.mu.Unlock()
	return append([]seenRequest(nil), f.seen...)
}

func newTestClient(t *testing.T, answer func(seenRequest) *http.Response) (*Client, *fakeIngress) {
	t.Helper()
	fake := &fakeIngress{answer: answer}
	client, err := NewClient(testBase, testToken, fake)
	if err != nil {
		t.Fatalf("NewClient: %v", err)
	}
	t.Cleanup(client.Close)
	return client, fake
}

func jsonReply(status int, body string) *http.Response {
	return &http.Response{StatusCode: status, Header: http.Header{"Content-Type": {"application/json"}},
		Body: io.NopCloser(strings.NewReader(body)), ContentLength: -1}
}

func textReply(status int, body string) *http.Response {
	return &http.Response{StatusCode: status, Header: http.Header{"Content-Type": {"text/plain"}},
		Body: io.NopCloser(strings.NewReader(body)), ContentLength: -1}
}

func okResult(over ...any) string {
	body := py.NewOD("delivery_id", "dispatch-1", "head_sha", headSHA,
		"runs", []any{runRefDict("run_id", runID)}, "created", json.Number("1"))
	for i := 0; i < len(over); i += 2 {
		body.Set(over[i].(string), over[i+1])
	}
	text, err := py.Dumps(body)
	if err != nil {
		panic(err)
	}
	return text
}

// runRefDict：接入层给的一个 run 引用（新建那一种形状）。
func runRefDict(over ...any) *py.OD {
	dict := py.NewOD("workflow", ciPath, "created", true, "reason", nil, "run_id", runID, "run_number", json.Number("3"))
	for i := 0; i < len(over); i += 2 {
		dict.Set(over[i].(string), over[i+1])
	}
	return dict
}

func listingBody(items ...[2]string) string {
	files := make([]any, 0, len(items))
	for _, it := range items {
		files = append(files, py.NewOD("path", it[0], "content", it[1]))
	}
	text, err := py.Dumps(py.NewOD("repo", "ohpcd/demo", "ref", "main", "head_sha", headSHA, "items", files))
	if err != nil {
		panic(err)
	}
	return text
}

// wantError：err 必须是给定状态码与错误码的业务错误；返回它供进一步断言文案。
func wantError(t *testing.T, err error, status int, code string) *domain.Error {
	t.Helper()
	if err == nil {
		t.Fatalf("想要 %d %s，没有得到错误", status, code)
	}
	e, ok := domain.AsError(err)
	if !ok {
		t.Fatalf("错误类型是 %T（%v），想要业务错误 %d %s", err, err, status, code)
	}
	if e.Status != status || e.Code != code {
		t.Fatalf("错误是 %d %s（%q），想要 %d %s", e.Status, e.Code, e.Message, status, code)
	}
	return e
}

// captureLogs：把进程的日志收进缓冲区（换掉 slog 的缺省 handler），测试结束恢复。等级开到 Debug：一条都不漏。
func captureLogs(t *testing.T) *bytes.Buffer {
	t.Helper()
	var buf bytes.Buffer
	previous := slog.Default()
	slog.SetDefault(slog.New(slog.NewTextHandler(&buf, &slog.HandlerOptions{Level: slog.LevelDebug})))
	t.Cleanup(func() { slog.SetDefault(previous) })
	return &buf
}

func dispatchCall() DispatchCall {
	return DispatchCall{Repo: "ohpcd/demo", Ref: "main", Workflow: ciPath, Inputs: py.NewOD(), Actor: "a", DeliveryID: "d"}
}

func rerunCall() RerunCall { return RerunCall{Actor: "alice", Workflow: ciPath, RerunOf: runID} }

// ─────────────────────────────────────────────────────────────
// 请求的形状
// ─────────────────────────────────────────────────────────────

func TestFetchWorkflowsRequestLineParamsAndHeaders(t *testing.T) {
	client, fake := newTestClient(t, func(seenRequest) *http.Response {
		return jsonReply(200, listingBody([2]string{ciPath, "on: push"}))
	})
	out, err := client.FetchWorkflows(context.Background(), "ohpcd/demo", strp("main"), "")
	if err != nil {
		t.Fatalf("fetch_workflows: %v", err)
	}
	requests := fake.requests()
	if len(requests) != 1 {
		t.Fatalf("接入了 %d 个请求，应为 1 个", len(requests))
	}
	one := requests[0]
	if one.method != "GET" || one.target != "/v1/repos/workflows?repo=ohpcd%2Fdemo&ref=main" {
		t.Errorf("请求行是 %s %s", one.method, one.target)
	}
	if one.auth != "Bearer "+testToken {
		t.Errorf("鉴权头是 %q", one.auth)
	}
	// 没有请求体就不带内容类型
	if one.ctype != "" || one.body != "" {
		t.Errorf("GET 不该有正文：%q %q", one.ctype, one.body)
	}
	if out.HeadSHA != headSHA || out.Ref == nil || *out.Ref != "main" || len(out.Items) != 1 ||
		out.Items[0].Path != ciPath || out.Items[0].Content != "on: push" {
		t.Errorf("列表应答整理成了 %+v", out)
	}
}

func TestFetchWorkflowsRefIsOmittedWhenNotGiven(t *testing.T) {
	for _, ref := range []*string{nil, strp("")} {
		client, fake := newTestClient(t, func(seenRequest) *http.Response { return jsonReply(200, listingBody()) })
		if _, err := client.FetchWorkflows(context.Background(), "ohpcd/demo", ref, ""); err != nil {
			t.Fatalf("fetch_workflows: %v", err)
		}
		if got := fake.requests()[0].target; got != "/v1/repos/workflows?repo=ohpcd%2Fdemo" {
			t.Errorf("没给 ref 时请求行是 %s", got)
		}
	}
}

// 原样交给接入层：有特殊字符也只是一个查询参数的值，不拼进 URL（写法同 httpx：空格是 +、/ 是 %2F）。
func TestFetchWorkflowsRefIsPassedThroughAsAQueryValue(t *testing.T) {
	for _, ref := range []string{"feature/x", "release 1.0", "refs/heads/中文分支", "a?b&c=d", "a+b", "~x"} {
		client, fake := newTestClient(t, func(seenRequest) *http.Response { return jsonReply(200, listingBody()) })
		if _, err := client.FetchWorkflows(context.Background(), "ohpcd/demo", &ref, ""); err != nil {
			t.Fatalf("fetch_workflows(%q): %v", ref, err)
		}
		target := fake.requests()[0].target
		if !strings.HasPrefix(target, "/v1/repos/workflows?repo=ohpcd%2Fdemo&ref=") {
			t.Errorf("ref=%q：请求行是 %s", ref, target)
		}
		query := strings.SplitN(target, "?", 2)[1]
		if got := queryValue(t, query, "ref"); got != ref {
			t.Errorf("ref=%q：接入层解出来是 %q（%s）", ref, got, query)
		}
	}
}

// queryValue：查询串里某个参数的值（按 application/x-www-form-urlencoded 的规矩解）。
func queryValue(t *testing.T, query, name string) string {
	t.Helper()
	for _, pair := range strings.Split(query, "&") {
		k, v, _ := strings.Cut(pair, "=")
		if k == name {
			got, err := url.QueryUnescape(v)
			if err != nil {
				t.Fatalf("参数 %s 解不出来：%v", name, err)
			}
			return got
		}
	}
	t.Fatalf("查询串里没有参数 %s：%s", name, query)
	return ""
}

func strp(s string) *string { return &s }

// 仓库登记的平台（atomgit / github）作为一个查询参数交给接入层；不给就不带这个键。键序：repo、ref、provider。
func TestFetchWorkflowsProviderIsAQueryValueAndIsOmittedWhenNotGiven(t *testing.T) {
	client, fake := newTestClient(t, func(seenRequest) *http.Response {
		return jsonReply(200, listingBody())
	})
	if _, err := client.FetchWorkflows(context.Background(), "ohpcd/demo", strp("main"), "github"); err != nil {
		t.Fatalf("fetch_workflows: %v", err)
	}
	if _, err := client.FetchWorkflows(context.Background(), "ohpcd/demo", strp("main"), ""); err != nil {
		t.Fatalf("fetch_workflows（不给平台）: %v", err)
	}
	targets := []string{}
	for _, one := range fake.requests() {
		targets = append(targets, one.target)
	}
	if targets[0] != "/v1/repos/workflows?repo=ohpcd%2Fdemo&ref=main&provider=github" {
		t.Errorf("给了平台的请求行是 %s", targets[0])
	}
	if targets[1] != "/v1/repos/workflows?repo=ohpcd%2Fdemo&ref=main" {
		t.Errorf("没给平台的请求行是 %s", targets[1])
	}
}

func TestDispatchRequestBodyUsesTheIngressKeyNames(t *testing.T) {
	client, fake := newTestClient(t, func(seenRequest) *http.Response {
		return jsonReply(200, okResult("replay", false))
	})
	out, err := client.Dispatch(context.Background(), DispatchCall{Repo: "ohpcd/demo", Ref: "main", Workflow: ciPath,
		Inputs: py.NewOD("x", "1", "y", nil), Actor: "alice", DeliveryID: "d-1"})
	if err != nil {
		t.Fatalf("dispatch: %v", err)
	}
	requests := fake.requests()
	if len(requests) != 1 {
		t.Fatalf("接入了 %d 个请求，应为 1 个", len(requests))
	}
	one := requests[0]
	if one.method != "POST" || one.target != "/v1/dispatch" {
		t.Errorf("请求行是 %s %s", one.method, one.target)
	}
	if one.auth != "Bearer "+testToken || one.ctype != "application/json" {
		t.Errorf("请求头：鉴权 %q，内容类型 %q", one.auth, one.ctype)
	}
	// 正文逐字节：键序、紧凑的分隔符、null（httpx 的 json= 的写法）
	want := `{"repo":"ohpcd/demo","ref":"main","workflow":".github/workflows/ci.yml","inputs":{"x":"1","y":null},` +
		`"actor":"alice","delivery_id":"d-1"}`
	if one.body != want {
		t.Errorf("请求体是 %s，应为 %s", one.body, want)
	}
	// 应答只取约定的四个键（接入层附带 replay 之类的键不往外传）
	dict, err := py.Dumps(out.Dict())
	if err != nil {
		t.Fatal(err)
	}
	if dict != `{"delivery_id":"dispatch-1","head_sha":"`+headSHA+`","runs":[{"workflow":"`+ciPath+`","created":true,"reason":null,"run_id":"`+runID+`","run_number":3}],"created":1}` {
		t.Errorf("应答整理成了 %s", dict)
	}
}

func TestDispatchEmptyInputsAreStillAnObject(t *testing.T) {
	for _, inputs := range []*py.OD{nil, py.NewOD()} {
		client, fake := newTestClient(t, func(seenRequest) *http.Response { return jsonReply(200, okResult()) })
		if _, err := client.Dispatch(context.Background(), DispatchCall{Repo: "ohpcd/demo", Ref: "main", Workflow: ciPath,
			Inputs: inputs, Actor: "alice", DeliveryID: "d-1"}); err != nil {
			t.Fatalf("dispatch: %v", err)
		}
		if body := fake.requests()[0].body; !strings.Contains(body, `"inputs":{}`) {
			t.Errorf("inputs=%v：请求体是 %s，inputs 应是一个空对象", inputs, body)
		}
	}
}

// provider 给了才进请求体，排在最后；不给就没有这个键（不写 null）。
func TestDispatchProviderJoinsTheBodyOnlyWhenGiven(t *testing.T) {
	client, fake := newTestClient(t, func(seenRequest) *http.Response { return jsonReply(200, okResult()) })
	common := DispatchCall{Repo: "ohpcd/demo", Ref: "main", Workflow: ciPath, Inputs: py.NewOD(), Actor: "alice"}
	first := common
	first.DeliveryID, first.Provider = "d-1", "github"
	if _, err := client.Dispatch(context.Background(), first); err != nil {
		t.Fatalf("dispatch（给了平台）: %v", err)
	}
	second := common
	second.DeliveryID = "d-2"
	if _, err := client.Dispatch(context.Background(), second); err != nil {
		t.Fatalf("dispatch（不给平台）: %v", err)
	}
	bodies := []string{}
	for _, one := range fake.requests() {
		bodies = append(bodies, one.body)
	}
	if want := `{"repo":"ohpcd/demo","ref":"main","workflow":"` + ciPath + `","inputs":{},"actor":"alice","delivery_id":"d-1","provider":"github"}`; bodies[0] != want {
		t.Errorf("给了平台的请求体是 %s", bodies[0])
	}
	if want := `{"repo":"ohpcd/demo","ref":"main","workflow":"` + ciPath + `","inputs":{},"actor":"alice","delivery_id":"d-2"}`; bodies[1] != want {
		t.Errorf("没给平台的请求体是 %s", bodies[1])
	}
}

func TestRerunRequestLineAndBody(t *testing.T) {
	client, fake := newTestClient(t, func(seenRequest) *http.Response {
		return jsonReply(200, okResult("delivery_id", "dispatch-2"))
	})
	out, err := client.Rerun(context.Background(), "dispatch-1", rerunCall())
	if err != nil {
		t.Fatalf("rerun: %v", err)
	}
	requests := fake.requests()
	if len(requests) != 1 {
		t.Fatalf("接入了 %d 个请求，应为 1 个", len(requests))
	}
	one := requests[0]
	if one.method != "POST" || one.target != "/v1/deliveries/dispatch-1/rerun" {
		t.Errorf("请求行是 %s %s", one.method, one.target)
	}
	if one.body != `{"actor":"alice","workflow":".github/workflows/ci.yml","rerun_of":"`+runID+`"}` {
		t.Errorf("请求体是 %s", one.body)
	}
	if one.auth != "Bearer "+testToken {
		t.Errorf("鉴权头是 %q", one.auth)
	}
	if out.DeliveryID != "dispatch-2" {
		t.Errorf("delivery_id = %q", out.DeliveryID)
	}
}

// 投递编号来自库里的 run 行：整体转义，不让其中的 / 或 .. 改变请求打到哪条路由。
func TestRerunDeliveryIdIsEscapedAsOnePathSegment(t *testing.T) {
	for _, c := range []struct{ deliveryID, path string }{
		{"atomgit/owner/repo/push/1", "/v1/deliveries/atomgit%2Fowner%2Frepo%2Fpush%2F1/rerun"},
		{"..", "/v1/deliveries/%2E%2E/rerun"},
		{"a.b/..", "/v1/deliveries/a%2Eb%2F%2E%2E/rerun"},
		{"a b", "/v1/deliveries/a%20b/rerun"},
		{"a?b#c%d", "/v1/deliveries/a%3Fb%23c%25d/rerun"},
		{"投递/1", "/v1/deliveries/%E6%8A%95%E9%80%92%2F1/rerun"},
		{"-a_b~", "/v1/deliveries/-a_b~/rerun"},
	} {
		client, fake := newTestClient(t, func(seenRequest) *http.Response { return jsonReply(200, okResult()) })
		if _, err := client.Rerun(context.Background(), c.deliveryID, rerunCall()); err != nil {
			t.Fatalf("rerun(%q): %v", c.deliveryID, err)
		}
		if got := fake.requests()[0].target; got != c.path {
			t.Errorf("delivery_id=%q：请求行是 %s，应为 %s", c.deliveryID, got, c.path)
		}
	}
}

// pathSegment：除了字母数字与 _ - ~ 之外一律写成 %XX（按 UTF-8 的字节，十六进制大写）。
func TestPathSegment(t *testing.T) {
	for s, want := range map[string]string{"abcXYZ09_-~": "abcXYZ09_-~", "": "", ".": "%2E", "/": "%2F", "%2F": "%252F", "é": "%C3%A9"} {
		if got := pathSegment(s); got != want {
			t.Errorf("pathSegment(%q) = %s，应为 %s", s, got, want)
		}
	}
}

// ─────────────────────────────────────────────────────────────
// 客户端的设置
// ─────────────────────────────────────────────────────────────

// 超时是 10 秒，各阶段都是；连接池不读环境里的代理。
func TestClientSetupTimeoutsAndProxy(t *testing.T) {
	if RequestTimeout != 10*time.Second {
		t.Errorf("超时是 %s，应为 10 秒", RequestTimeout)
	}
	tr := defaultTransport()
	if tr.Proxy != nil {
		t.Error("连接池读了环境里的代理（Proxy 应为空：只连配置里的那一个地址）")
	}
	if tr.TLSHandshakeTimeout != RequestTimeout || tr.ResponseHeaderTimeout != RequestTimeout {
		t.Errorf("TLS 握手 / 等响应头的超时是 %s / %s", tr.TLSHandshakeTimeout, tr.ResponseHeaderTimeout)
	}
	if tr == http.DefaultTransport {
		t.Error("不该复用 http.DefaultTransport（它会读环境里的代理）")
	}
	// 地址写不对时建客户端就报错（配置已校验时不会发生）
	for _, base := range []string{"", "127.0.0.1:8093", "http://"} {
		if _, err := NewClient(base, testToken, nil); err == nil {
			t.Errorf("地址 %q 不该建得出客户端", base)
		}
	}
	c, err := NewClient(testBase+"/", testToken, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer c.Close()
	if c.base != testBase {
		t.Errorf("末尾的 / 去掉后是 %q", c.base)
	}
	// 客户端的字符串形式只给地址
	if s := c.String(); s != "IngressClient("+testBase+")" || strings.Contains(s, testToken) {
		t.Errorf("客户端的字符串形式是 %q", s)
	}
}

// 进程环境里配了代理也不改道：出站只连配置里的那一个地址。
//
// 说明：Go 的 ProxyFromEnvironment 本来就不代理回环地址，所以只靠「请求照常到达」查不出回归——
// 真正钉住这条的是上面那段结构上的检查（连接池的 Proxy 为空）；这里再走一遍真实连接，确认设置照常生效。
func TestAmbientProxySettingsAreIgnored(t *testing.T) {
	for _, name := range []string{"HTTP_PROXY", "http_proxy", "HTTPS_PROXY", "https_proxy"} {
		t.Setenv(name, "http://proxy.invalid:3128")
	}
	t.Setenv("NO_PROXY", "")
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		io.WriteString(w, listingBody())
	}))
	defer server.Close()
	client, err := NewClient(server.URL, testToken, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer client.Close()
	if _, err := client.FetchWorkflows(context.Background(), "ohpcd/demo", nil, ""); err != nil {
		t.Fatalf("配了环境代理之后请求没有到达接入层：%v", err)
	}
}

// 接入层回了 3xx：不跟着去别的主机（哪怕是同一台），按「没有正常应答」处理。
func TestRedirectsAreNotFollowed(t *testing.T) {
	captureLogs(t)
	var elsewhere atomic.Int32
	other := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		elsewhere.Add(1)
		w.WriteHeader(200)
	}))
	defer other.Close()
	var seenPaths []string
	var mu sync.Mutex
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		mu.Lock()
		seenPaths = append(seenPaths, r.URL.Path)
		mu.Unlock()
		http.Redirect(w, r, other.URL+"/collect", http.StatusFound)
	}))
	defer server.Close()
	client, err := NewClient(server.URL, testToken, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer client.Close()
	wantError(t, errOf(func() error { _, e := client.FetchWorkflows(context.Background(), "ohpcd/demo", nil, ""); return e }),
		502, CodeIngressUnreachable)
	if len(seenPaths) != 1 || seenPaths[0] != "/v1/repos/workflows" {
		t.Errorf("接入层收到的请求：%v", seenPaths)
	}
	if n := elsewhere.Load(); n != 0 {
		t.Errorf("跟着重定向去别的主机发了 %d 个请求", n)
	}
}

// 连接池复用：三条调用走同一个客户端时只建一条连接。
func TestConnectionsAreReusedAcrossCalls(t *testing.T) {
	var connections atomic.Int32
	server := httptest.NewUnstartedServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == "/v1/repos/workflows" {
			io.WriteString(w, listingBody())
			return
		}
		io.WriteString(w, okResult())
	}))
	server.Config.ConnState = func(c net.Conn, state http.ConnState) {
		if state == http.StateNew {
			connections.Add(1)
		}
	}
	server.Start()
	defer server.Close()
	client, err := NewClient(server.URL, testToken, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer client.Close()
	ctx := context.Background()
	for i := 0; i < 2; i++ {
		if _, err := client.FetchWorkflows(ctx, "ohpcd/demo", nil, ""); err != nil {
			t.Fatalf("fetch_workflows: %v", err)
		}
		if _, err := client.Dispatch(ctx, dispatchCall()); err != nil {
			t.Fatalf("dispatch: %v", err)
		}
		if _, err := client.Rerun(ctx, "dispatch-1", rerunCall()); err != nil {
			t.Fatalf("rerun: %v", err)
		}
	}
	if n := connections.Load(); n != 1 {
		t.Errorf("六次请求建了 %d 条连接，应为 1 条", n)
	}
}

// errOf：跑一次调用，把它的错误交出来（便于 wantError 内联断言）。
func errOf(call func() error) error { return call() }

// 调用方已经取消了请求：不发出去，取消的原因原样交回（不换成 502）。
func TestCancelledCallsPassTheCancellationThrough(t *testing.T) {
	client, fake := newTestClient(t, func(seenRequest) *http.Response { return jsonReply(200, okResult()) })
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	_, err := client.Dispatch(ctx, dispatchCall())
	if !errors.Is(err, context.Canceled) {
		t.Errorf("取消之后得到的错误是 %v", err)
	}
	if n := len(fake.requests()); n != 0 {
		t.Errorf("取消之后还是发出了 %d 个请求", n)
	}
}

// ─────────────────────────────────────────────────────────────
// 接入层各种应答的映射
// ─────────────────────────────────────────────────────────────

func unusableAnswers() map[string]func() *http.Response {
	return map[string]func() *http.Response{
		"500":               func() *http.Response { return jsonReply(500, `{"detail": "forge exploded"}`) },
		"502":               func() *http.Response { return textReply(502, "bad gateway") },
		"503":               func() *http.Response { return jsonReply(503, `{"detail": "overloaded"}`) },
		"302":               func() *http.Response { return redirectReply(302, "http://other.example/x") },
		"401":               func() *http.Response { return jsonReply(401, `{"detail": "invalid token"}`) },
		"403":               func() *http.Response { return jsonReply(403, `{"detail": "missing token"}`) },
		"not json":          func() *http.Response { return textReply(200, "<html>login</html>") },
		"json array":        func() *http.Response { return jsonReply(200, `[1, 2]`) },
		"no runs":           func() *http.Response { return jsonReply(200, `{"delivery_id": "d", "head_sha": "`+headSHA+`"}`) },
		"runs not a list":   func() *http.Response { return jsonReply(200, `{"delivery_id": "d", "runs": {"a": 1}}`) },
		"run not an object": func() *http.Response { return jsonReply(200, `{"delivery_id": "d", "runs": [1]}`) },
		"no delivery_id":    func() *http.Response { return jsonReply(200, `{"runs": [], "head_sha": "`+headSHA+`"}`) },
		"empty delivery_id": func() *http.Response { return jsonReply(200, `{"delivery_id": "", "runs": []}`) },
		"items missing":     func() *http.Response { return jsonReply(200, `{"head_sha": "`+headSHA+`"}`) },
		"item without path": func() *http.Response { return jsonReply(200, `{"items": [{"content": "on: push"}]}`) },
	}
}

func redirectReply(status int, location string) *http.Response {
	return &http.Response{StatusCode: status, Header: http.Header{"Location": {location}},
		Body: io.NopCloser(strings.NewReader("")), ContentLength: -1}
}

// 连不上 / 超时 / 5xx / 3xx / 401 / 403 / 不是 JSON / 形状不对：三条调用一律 502，且不漏令牌。
func TestUnusableAnswersAre502ForEveryCall(t *testing.T) {
	answers := unusableAnswers()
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
			_, err := client.FetchWorkflows(ctx, "ohpcd/demo", nil, "")
			wantError(t, err, 502, CodeIngressUnreachable)
			_, err = client.Dispatch(ctx, dispatchCall())
			wantError(t, err, 502, CodeIngressUnreachable)
			_, err = client.Rerun(ctx, "dispatch-1", rerunCall())
			wantError(t, err, 502, CodeIngressUnreachable)
			if strings.Contains(logs.String(), testToken) {
				t.Errorf("日志里漏出了令牌：%s", logs.String())
			}
		})
	}
}

func TestNetworkFailuresAre502(t *testing.T) {
	logs := captureLogs(t)
	for _, cause := range []struct {
		name string
		err  error
	}{
		{"ConnectError", &net.OpError{Op: "dial", Err: errors.New("boom")}},
		{"ReadTimeout", &timeoutError{}},
		{"RemoteProtocolError", io.ErrUnexpectedEOF},
	} {
		client, fake := newTestClient(t, func(seenRequest) *http.Response { return jsonReply(200, okResult()) })
		fake.failure = cause.err
		ctx := context.Background()
		_, err := client.FetchWorkflows(ctx, "ohpcd/demo", nil, "")
		e := wantError(t, err, 502, CodeIngressUnreachable)
		if strings.Contains(e.Message, testToken) {
			t.Errorf("错误文案里漏出了令牌：%q", e.Message)
		}
		wantError(t, errOf(func() error { _, e := client.Dispatch(ctx, dispatchCall()); return e }), 502, CodeIngressUnreachable)
		wantError(t, errOf(func() error { _, e := client.Rerun(ctx, "dispatch-1", rerunCall()); return e }), 502, CodeIngressUnreachable)
		// 日志只记异常类型与请求行
		if text := logs.String(); !strings.Contains(text, cause.name) || strings.Contains(text, testToken) || strings.Contains(text, "boom") {
			t.Errorf("%s：日志里应只有异常类型与请求行，得到 %q", cause.name, text)
		}
	}
}

// 真连不上（端口上没有人听）也是 502，不带着操作系统的报错原文往外走。
func TestConnectionRefusedIs502(t *testing.T) {
	server := httptest.NewServer(http.HandlerFunc(func(http.ResponseWriter, *http.Request) {}))
	base := server.URL
	server.Close()
	client, err := NewClient(base, testToken, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer client.Close()
	e := wantError(t, errOf(func() error { _, e := client.FetchWorkflows(context.Background(), "ohpcd/demo", nil, ""); return e }),
		502, CodeIngressUnreachable)
	if e.Message != "接入层不可达或没有按时应答" {
		t.Errorf("文案是 %q", e.Message)
	}
}

func TestFetchWorkflowsAnswers(t *testing.T) {
	// 404：仓库或分支在托管平台上不存在，说明文字取自接入层
	client, _ := newTestClient(t, func(seenRequest) *http.Response {
		return jsonReply(404, `{"detail": "repository not found"}`)
	})
	e := wantError(t, errOf(func() error {
		_, e := client.FetchWorkflows(context.Background(), "ohpcd/ghost", strp("nope"), "")
		return e
	}),
		404, domain.CodeNotFound)
	if e.Message != "仓库或分支在托管平台上不存在（接入层：repository not found）" {
		t.Errorf("文案是 %q", e.Message)
	}
	// 接入层没给说明文字：还是说清缺的是什么
	client, _ = newTestClient(t, func(seenRequest) *http.Response { return textReply(404, "404 page not found") })
	e = wantError(t, errOf(func() error { _, e := client.FetchWorkflows(context.Background(), "ohpcd/ghost", nil, ""); return e }),
		404, domain.CodeNotFound)
	if e.Message != "仓库或分支在托管平台上不存在" {
		t.Errorf("文案是 %q", e.Message)
	}
	// 应答形状不对：502
	for _, body := range []string{`{"items": [{"path": "` + ciPath + `"}]}`, `{"items": [{"path": "", "content": "x"}]}`, `{"items": "x"}`, `{"items": [null]}`} {
		client, _ = newTestClient(t, func(seenRequest) *http.Response { return jsonReply(200, body) })
		e = wantError(t, errOf(func() error { _, e := client.FetchWorkflows(context.Background(), "ohpcd/demo", nil, ""); return e }),
			502, CodeIngressUnreachable)
		if e.Message != "接入层的工作流列表应答形状不对" {
			t.Errorf("%s：文案是 %q", body, e.Message)
		}
	}
}

func TestDispatchAnswers(t *testing.T) {
	ctx := context.Background()
	// 接入层拒绝（4xx 里除了 401 / 403 的都算）：说明文字带上它给的原因
	for _, status := range []int{400, 404, 409, 422} {
		client, _ := newTestClient(t, func(seenRequest) *http.Response {
			return jsonReply(status, `{"detail": "解析不了 ref 'nope'"}`)
		})
		e := wantError(t, errOf(func() error {
			_, e := client.Dispatch(ctx, DispatchCall{Repo: "ohpcd/demo", Ref: "nope",
				Workflow: ciPath, Inputs: py.NewOD(), Actor: "a", DeliveryID: "d"})
			return e
		}), 422, CodeDispatchRejected)
		if e.Message != "手动触发被接入层拒绝：解析不了 ref 'nope'" {
			t.Errorf("HTTP %d：文案是 %q", status, e.Message)
		}
	}
	// 请求体校验失败：接入层回「问题列表」——只取每条的 loc 与 msg，input 不回显。
	problems := `[{"type": "string_type", "loc": ["body", "inputs", "x"], "msg": "Input should be a valid string",` +
		`"input": {"private": "do-not-echo-me"}}, {"type": "missing", "loc": ["body", "ref"], "msg": "Field required", "input": {}}]`
	client, _ := newTestClient(t, func(seenRequest) *http.Response { return jsonReply(400, `{"detail": `+problems+`}`) })
	e := wantError(t, errOf(func() error { _, e := client.Dispatch(ctx, dispatchCall()); return e }), 422, CodeDispatchRejected)
	if e.Message != "手动触发被接入层拒绝：inputs.x: Input should be a valid string; ref: Field required" {
		t.Errorf("文案是 %q", e.Message)
	}
	if strings.Contains(e.Message, "do-not-echo-me") {
		t.Errorf("文案里回显了 input：%q", e.Message)
	}
	// 接入层没给看得懂的说明：报出状态码
	client, _ = newTestClient(t, func(seenRequest) *http.Response { return textReply(400, "bad request") })
	e = wantError(t, errOf(func() error { _, e := client.Dispatch(ctx, dispatchCall()); return e }), 422, CodeDispatchRejected)
	if e.Message != "手动触发被接入层拒绝（接入层返回 HTTP 400）" {
		t.Errorf("文案是 %q", e.Message)
	}
	// created 接入层没给：按带 run_id 的引用数算；给了别的类型（布尔、浮点、字符串）也一样按引用数算
	for _, created := range []string{``, `,"created": true`, `,"created": 1.0`, `,"created": "1"`, `,"created": null`} {
		client, _ = newTestClient(t, func(seenRequest) *http.Response {
			return jsonReply(200, `{"delivery_id": "d-1", "head_sha": "`+headSHA+`","runs": [{"workflow": "`+ciPath+
				`","run_id": "`+runID+`"}, {"workflow": "x", "run_id": ""}, {"workflow": "y"}]`+created+`}`)
		})
		out := errlessDispatch(t, client)
		if out.Created != json.Number("1") || out.HeadSHA != headSHA {
			t.Errorf("created=%q：整理成了 %+v", created, out)
		}
	}
	// 应答形状不对：502
	for _, body := range []string{`{"delivery_id": "d"}`, `{"delivery_id": 7, "runs": []}`, `{"delivery_id": "d", "runs": [null]}`} {
		client, _ = newTestClient(t, func(seenRequest) *http.Response { return jsonReply(200, body) })
		e = wantError(t, errOf(func() error { _, e := client.Dispatch(ctx, dispatchCall()); return e }), 502, CodeIngressUnreachable)
		if e.Message != "接入层的触发应答形状不对" {
			t.Errorf("%s：文案是 %q", body, e.Message)
		}
	}
}

func errlessDispatch(t *testing.T, client *Client) *Result {
	t.Helper()
	out, err := client.Dispatch(context.Background(), dispatchCall())
	if err != nil {
		t.Fatalf("dispatch: %v", err)
	}
	return out
}

func TestRerunAnswers(t *testing.T) {
	ctx := context.Background()
	// 投递不存在：404
	client, _ := newTestClient(t, func(seenRequest) *http.Response { return jsonReply(404, `{"detail": "delivery not found"}`) })
	e := wantError(t, errOf(func() error { _, e := client.Rerun(ctx, "dispatch-1", rerunCall()); return e }), 404, domain.CodeNotFound)
	if e.Message != "这条运行所属的投递在接入层不存在，不能重新触发（接入层：delivery not found）" {
		t.Errorf("文案是 %q", e.Message)
	}
	// 投递不能重新触发：409 run_not_replayable
	client, _ = newTestClient(t, func(seenRequest) *http.Response { return jsonReply(409, `{"detail": "delivery is not rerunnable"}`) })
	e = wantError(t, errOf(func() error { _, e := client.Rerun(ctx, "dispatch-1", rerunCall()); return e }), 409, "run_not_replayable")
	if e.Message != "这条运行不能重新触发（接入层：delivery is not rerunnable）" {
		t.Errorf("文案是 %q", e.Message)
	}
	// 接入层没给说明文字的两条
	client, _ = newTestClient(t, func(seenRequest) *http.Response { return textReply(404, "nope") })
	e = wantError(t, errOf(func() error { _, e := client.Rerun(ctx, "dispatch-1", rerunCall()); return e }), 404, domain.CodeNotFound)
	if e.Message != "这条运行所属的投递在接入层不存在，不能重新触发" {
		t.Errorf("文案是 %q", e.Message)
	}
	client, _ = newTestClient(t, func(seenRequest) *http.Response { return textReply(409, "nope") })
	e = wantError(t, errOf(func() error { _, e := client.Rerun(ctx, "dispatch-1", rerunCall()); return e }), 409, "run_not_replayable")
	if e.Message != "这条运行不能重新触发" {
		t.Errorf("文案是 %q", e.Message)
	}
	// 其它拒绝：422
	for _, status := range []int{400, 422} {
		client, _ = newTestClient(t, func(seenRequest) *http.Response { return jsonReply(status, `{"detail": "nope"}`) })
		e = wantError(t, errOf(func() error { _, e := client.Rerun(ctx, "dispatch-1", rerunCall()); return e }), 422, CodeDispatchRejected)
		if e.Message != "重新触发被接入层拒绝：nope" {
			t.Errorf("HTTP %d：文案是 %q", status, e.Message)
		}
	}
}

// explain：接入层错误应答里的说明文字，各种形状都认得；取不到就是空串。
func TestExplainHandlesEveryShape(t *testing.T) {
	detail := func(body string) string {
		got, err := explain(&reply{status: 400, body: []byte(body)})
		if err != nil {
			var internal *py.InternalError
			if errors.As(err, &internal) {
				return "class:" + internal.Kind + " " + internal.Msg
			}
			return "error: " + err.Error()
		}
		return got
	}
	if got := detail(`{"detail": "  plain  "}`); got != "plain" {
		t.Errorf("纯文本的 detail：%q", got)
	}
	if got := detail(`{"detail": [{"loc": ["body", "a"], "msg": "m"}, "loose string"]}`); got != "a: m; loose string" {
		t.Errorf("问题列表：%q", got)
	}
	if got := detail(`{"detail": [{"msg": "no loc"}]}`); got != "no loc" {
		t.Errorf("没有 loc 的问题：%q", got)
	}
	if got := detail(`{"detail": [{"loc": ["body", "x"], "msg": "m"}], "other": 1}`); got != "x: m" {
		t.Errorf("带别的键：%q", got)
	}
	// 非 loc / msg 的内容一律不取（input、type、ctx 都不回显）
	if got := detail(`{"detail": [{"type": "string_type", "loc": ["body", "inputs", "x"], "msg": "m", "input": "secret", "ctx": "secret"}]}`); got != "inputs.x: m" {
		t.Errorf("问题列表里只取 loc 与 msg：%q", got)
	}
	// loc 不是列表时 Python 那边照样按元素遍历（同 for 循环）：字符串逐个字符（"body" → b.o.d.y），对象逐个键
	if got := detail(`{"detail": [{"loc": "body", "msg": "m"}]}`); got != "b.o.d.y: m" {
		t.Errorf("loc 是字符串的问题：%q", got)
	}
	if got := detail(`{"detail": [{"loc": {"body": 1, "inputs": 2}, "msg": "m"}]}`); got != "inputs: m" {
		t.Errorf("loc 是对象的问题：%q", got)
	}
	// loc 的各项与 msg 按 Python 的 str() 写：数字、布尔、null 照 str()，数组与对象是 Python 的写法（不是 JSON）
	if got := detail(`{"detail": [{"loc": ["body", 7, 1.5, true, null, ["a", 1], {"k": "v"}], "msg": ["m", 2]}]}`); got != `7.1.5.True.None.['a', 1].{'k': 'v'}: ['m', 2]` {
		t.Errorf("loc 的各项与 msg 是数组 / 对象：%q", got)
	}
	if got := detail(`{"detail": [{"loc": ["x"], "msg": {"nested": {"n": 1}}}]}`); got != `x: {'nested': {'n': 1}}` {
		t.Errorf("msg 是对象：%q", got)
	}
	if got := detail(`{"detail": [{"loc": ["x"], "msg": null}]}`); got != "x: None" {
		t.Errorf("msg 是 null：%q", got)
	}
	// loc 是数字 / 布尔 / null：Python 遍历不了，抛的是没人接住的 TypeError（→ 500）；这里照样报出来
	for _, c := range []struct{ body, want string }{
		{`{"detail": [{"loc": null, "msg": "m"}]}`, "class:TypeError 'NoneType' object is not iterable"},
		{`{"detail": [{"loc": 7, "msg": "m"}]}`, "class:TypeError 'int' object is not iterable"},
		{`{"detail": [{"loc": 1.5, "msg": "m"}]}`, "class:TypeError 'float' object is not iterable"},
		{`{"detail": [{"loc": true, "msg": "m"}]}`, "class:TypeError 'bool' object is not iterable"},
	} {
		if got := detail(c.body); got != c.want {
			t.Errorf("%s：得到 %q，应为 %q", c.body, got, c.want)
		}
	}
	for _, body := range []string{`{"detail": {"nested": "object"}}`, `{"message": "no detail key"}`, `{"detail": 7}`, `{"detail": [7, null]}`, `not json`, `[]`} {
		if got := detail(body); got != "" {
			t.Errorf("%s：说明文字是 %q，应为空", body, got)
		}
	}
	// 说明文字截到 300 个字符（按字符数算，不按字节）
	if got := detail(`{"detail": "` + strings.Repeat("x", 1000) + `"}`); got != strings.Repeat("x", MaxDetailChars) {
		t.Errorf("长说明文字截到了 %d 个字符", len([]rune(got)))
	}
	if got := detail(`{"detail": [{"loc": ["body", "a"], "msg": "` + strings.Repeat("y", 400) + `"}]}`); got != "a: "+strings.Repeat("y", 297) {
		t.Errorf("问题列表的说明没有截断：%d 个字符", len([]rune(got)))
	}
	// withDetail / rejected：有说明文字就接上，没有就只有原文 / 状态码
	r := &reply{status: 503, body: []byte(`{"detail": "overloaded"}`)}
	if got, err := withDetail("接入层不可用", r); err != nil || got != "接入层不可用（接入层：overloaded）" {
		t.Errorf("withDetail：%q %v", got, err)
	}
	if got, err := rejected("被拒绝", r); err != nil || got != "被拒绝：overloaded" {
		t.Errorf("rejected：%q %v", got, err)
	}
	r = &reply{status: 503, body: []byte(`<html>`)}
	if got, err := withDetail("接入层不可用", r); err != nil || got != "接入层不可用" {
		t.Errorf("withDetail：%q %v", got, err)
	}
	if got, err := rejected("被拒绝", r); err != nil || got != "被拒绝（接入层返回 HTTP 503）" {
		t.Errorf("rejected：%q %v", got, err)
	}
	r = &reply{status: 400, body: []byte(`{"detail": [{"loc": null, "msg": "m"}]}`)}
	if _, err := withDetail("接入层不可用", r); err == nil {
		t.Errorf("loc 遍历不了时 withDetail 应当报 TypeError")
	}
}

// 接入层的错误应答里问题列表的 loc 遍历不了（数字 / 布尔 / null）：三条调用都以 TypeError 收场（500），不按
// 状态码映射成 404 / 422 / 502；401 / 403 不读说明文字，仍是 502。
func TestUnreadableProblemListIsATypeError(t *testing.T) {
	ctx := context.Background()
	for _, status := range []int{404, 409, 422, 500} {
		client, _ := newTestClient(t, func(seenRequest) *http.Response {
			return jsonReply(status, `{"detail": [{"loc": null, "msg": "m"}]}`)
		})
		for name, err := range map[string]error{
			"fetch":  errOf(func() error { _, e := client.FetchWorkflows(ctx, "ohpcd/demo", nil, ""); return e }),
			"rerun":  errOf(func() error { _, e := client.Rerun(ctx, "dispatch-1", rerunCall()); return e }),
			"launch": errOf(func() error { _, e := client.Dispatch(ctx, dispatchCall()); return e }),
		} {
			var internal *py.InternalError
			if !errors.As(err, &internal) || internal.Kind != "TypeError" || internal.Msg != "'NoneType' object is not iterable" {
				t.Errorf("HTTP %d %s：得到 %v，应为 TypeError", status, name, err)
			}
		}
	}
	client, _ := newTestClient(t, func(seenRequest) *http.Response {
		return jsonReply(401, `{"detail": [{"loc": null, "msg": "m"}]}`)
	})
	wantError(t, errOf(func() error { _, e := client.Dispatch(ctx, dispatchCall()); return e }), 502, CodeIngressUnreachable)
}

// 日志：401 / 403 是「两边的令牌不一致」（Error 级）；4xx 是接入层拒绝了这次请求（Info 级）；其余才告警（Warn 级）。
// 说明文字进日志，令牌不进。
func TestLogsNameTheProblemWithoutTheToken(t *testing.T) {
	logs := captureLogs(t)
	client, _ := newTestClient(t, func(seenRequest) *http.Response { return jsonReply(401, `{"detail": "invalid token"}`) })
	_, _ = client.FetchWorkflows(context.Background(), "ohpcd/demo", nil, "")
	client, _ = newTestClient(t, func(seenRequest) *http.Response { return jsonReply(403, `{"detail": "missing token"}`) })
	_, _ = client.Dispatch(context.Background(), dispatchCall())
	client, _ = newTestClient(t, func(seenRequest) *http.Response { return jsonReply(400, `{"detail": "bad request"}`) })
	_, _ = client.Rerun(context.Background(), "dispatch-1", rerunCall())
	client, _ = newTestClient(t, func(seenRequest) *http.Response { return jsonReply(500, `{"detail": "forge exploded"}`) })
	_, _ = client.FetchWorkflows(context.Background(), "ohpcd/demo", nil, "")
	text := logs.String()
	for _, want := range []string{
		"level=ERROR", "接入层拒绝了控制面的令牌（GET /v1/repos/workflows?repo=ohpcd%2Fdemo → HTTP 401）：两边配置的令牌不一致",
		"接入层拒绝了控制面的令牌（POST /v1/dispatch → HTTP 403）",
		"level=INFO", "接入层应答异常：POST /v1/deliveries/dispatch-1/rerun → HTTP 400（接入层：bad request）",
		"level=WARN", "接入层应答异常：GET /v1/repos/workflows?repo=ohpcd%2Fdemo → HTTP 500（接入层：forge exploded）",
	} {
		if !strings.Contains(text, want) {
			t.Errorf("日志里没有 %q：%s", want, text)
		}
	}
	if strings.Contains(text, testToken) {
		t.Errorf("日志里漏出了令牌：%s", text)
	}
}
