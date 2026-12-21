package ingress

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"net/url"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/OpenHarmonyPCDeveloper/ohpcd-runner/pkg/logx"
)

// HTTP 层的真值表回放：真值表里的请求按录制顺序打 Go 版的 handler，答复与真值表逐字节对照。
//
// 逐字节可比的前提是两次运行的状态一样。账本列表按 (created_at, delivery_id) 倒序，录制那次
// 整张表落在同一秒；手动触发的投递 id 带秒数和随机后缀。所以这里把钟钉在录制那一刻，随机后缀按录制时的
// 生成顺序重放——真值表里是什么答复，这里就该答出什么，不用抹任何值。
// HEAD 的响应体是传输层丢的，录制时记不到，另拿真服务器测（TestHEADOnRealServer）。

// truthBaseHost：录制时（httpx TestClient）的 base_url 主机名。真值表里的 307 把它拼进 Location（取自 Host 头）；
// Go 版的 Location 只有路径（不带主机，见 starlette.RedirectLocation），对照时只比路径与查询串（wantTruthResponse）。
const (
	truthBaseHost = "testserver"
	truthUnix     = 1796287724 // 钟钉在录制那一刻（Unix 秒）
)

// truthSuffixes：录制那次 uuid4().hex[:8] 依次生成的五个后缀（按生成顺序）。
var truthSuffixes = []string{"6f5f4301", "4a91a5b8", "2e43d910", "693c6006", "79345745"}

// freezeTruthClock：钟与随机后缀换成录制时的，测试结束还原。
func freezeTruthClock(t *testing.T) {
	t.Helper()
	origClock, origHex := wallClock, randomHex8
	at := time.Unix(truthUnix, 0).UTC()
	wallClock = func() time.Time { return at }
	n := 0
	randomHex8 = func() string {
		if n >= len(truthSuffixes) {
			t.Fatalf("手动触发的投递 id 生成到第 %d 次（录制时只有 %d 次）", n+1, len(truthSuffixes))
		}
		s := truthSuffixes[n]
		n++
		return s
	}
	t.Cleanup(func() { wallClock, randomHex8 = origClock, origHex })
}

// newTruthServer：与录制时同一套夹具（harness）的 Runtime，后台循环关着。
func newTruthServer(t *testing.T) (*Runtime, *harness) {
	t.Helper()
	h := newHarness(t, nil)
	rt := &Runtime{
		cfg: h.cfg, log: testLogger(t), red: logx.NewRedactor(),
		store: h.store, forge: h.forge, control: h.control, engine: h.engine,
	}
	rt.handler = rt.buildHandler()
	return rt, h
}

// truthTarget：真值里记的路径是 httpx 发出去之前的样子——查询串里不能直接放的字符（空格等）它发的时候
// 才转成 %XX。这里照它的规矩补上；已经写成的 %XX 不动（百分号不转义）。
func truthTarget(target string) string {
	path, query, found := strings.Cut(target, "?")
	if !found {
		return target
	}
	const safe = "!#$%&'()*+,/:;=?@[]~"
	var b strings.Builder
	for i := 0; i < len(query); i++ {
		c := query[i]
		if 'a' <= c && c <= 'z' || 'A' <= c && c <= 'Z' || '0' <= c && c <= '9' ||
			c == '-' || c == '_' || c == '.' || strings.IndexByte(safe, c) >= 0 {
			b.WriteByte(c)
			continue
		}
		fmt.Fprintf(&b, "%%%02X", c)
	}
	return path + "?" + b.String()
}

// truthRequest：按真值表里的一条造请求。
func truthRequest(c truthCase, target string) *http.Request {
	var body io.Reader
	if c.Content != "" {
		body = bytes.NewReader(c.body())
	}
	req := httptest.NewRequest(c.Method, truthTarget(target), body)
	req.Host = truthBaseHost
	// 录制是进程内发出来的（httpx 的 TestClient），等于本机直接发来的请求：对端地址按回环地址给。
	// 只回给本机的那部分应答（/healthz 的运行模式与积压数量）因此照常对照；别的机器发来的请求见 TestHealthz。
	req.RemoteAddr = "127.0.0.1:1234"
	for _, h := range c.Headers {
		req.Header.Add(h[0], h[1])
	}
	// 申报的长度头与实际请求体无关（declared_too_big 就是申报一个超限的长度、体是正常的）
	if v, ok := c.header("content-length"); ok {
		if n, err := strconv.ParseInt(v, 10, 64); err == nil {
			req.ContentLength = n
		}
	}
	return req
}

// serveTruth：发一条请求；录的时候跟随了重定向就跟着走——同方法、同头、同体重发到 Location 的路径
// （httpx 的 follow_redirects 对 307 就是这么做的）。返回最后一次的响应。
func serveTruth(t *testing.T, h http.Handler, c truthCase) *httptest.ResponseRecorder {
	t.Helper()
	target := c.Path
	var rec *httptest.ResponseRecorder
	for hop := 0; ; hop++ {
		if hop > 10 {
			t.Fatalf("%s: 重定向超过 10 次", c.Name)
		}
		rec = httptest.NewRecorder()
		h.ServeHTTP(rec, truthRequest(c, target))
		loc := rec.Header().Get("Location")
		if !c.Follow || rec.Code < 300 || rec.Code >= 400 || loc == "" {
			return rec
		}
		u, err := url.Parse(loc)
		if err != nil {
			t.Fatalf("%s: Location 解析不了: %v", c.Name, err)
		}
		target = u.Path
		if u.RawQuery != "" {
			target += "?" + u.RawQuery
		}
	}
}

// setTruthHook / clearTruthHook：录制时在个别请求前后改过的状态，这里照做。
func setTruthHook(h *harness, name string) {
	switch name {
	case "dispatch_forge_down":
		h.forge.listWorkflows = func(context.Context, string, string, string) ([]string, error) {
			return nil, &ForgeError{0, "GET /contents: ConnectTimeout"}
		}
	case "dispatch_control_down":
		h.control.failTimes = 1
	}
}

func clearTruthHook(h *harness, name string) {
	if name == "dispatch_forge_down" {
		h.forge.listWorkflows = nil
	}
}

// truthRawBody：真值里不是 JSON 的响应体（真值表里记成 {"_raw": …, "_content_type": …}）。
func (c truthCase) truthRawBody() (string, bool) {
	var wrapped struct {
		Raw *string `json:"_raw"`
	}
	if err := json.Unmarshal(c.Body, &wrapped); err != nil || wrapped.Raw == nil {
		return "", false
	}
	return *wrapped.Raw, true
}

// truthLocation：真值里的 Location（scheme://主机 + 路径 + 查询串）→ Go 版应有的 Location（只有路径与
// 查询串）。真值里没有 Location（空串）就是空串。
func truthLocation(pyLoc string) string {
	if pyLoc == "" {
		return ""
	}
	u, err := url.Parse(pyLoc)
	if err != nil {
		return pyLoc // 解析不了就原样比，让对照报出来
	}
	return u.RequestURI()
}

// wantTruthResponse：Go 版的答复与真值里的逐项对照。HEAD 只比头（体是传输层丢的）。
func wantTruthResponse(t *testing.T, c truthCase, rec *httptest.ResponseRecorder) {
	t.Helper()
	if rec.Code != c.Status {
		t.Errorf("status = %d（Python %d）；响应体 %s", rec.Code, c.Status, trunc(rec.Body.String(), 300))
	}
	if got := rec.Header().Get("Content-Type"); got != c.Ctype {
		t.Errorf("Content-Type = %q（Python %q）", got, c.Ctype)
	}
	if got := rec.Header().Get("Allow"); got != c.Allow {
		t.Errorf("Allow = %q（Python %q）", got, c.Allow)
	}
	// 307 的 Location：Go 版只有路径与查询串（相对地址，不回显 Host 头），真值表里前面还带着 scheme://主机。
	// 路径与查询串要一致，而且 Go 版的 Location 里不许出现协议或主机。
	if got := rec.Header().Get("Location"); got != truthLocation(c.Loc) {
		t.Errorf("Location = %q（Python %q，Go 版只取它的路径与查询串）", got, c.Loc)
	} else if got != "" {
		if u, err := url.Parse(got); err != nil || u.IsAbs() || u.Host != "" {
			t.Errorf("Location = %q 不是不带主机的相对地址", got)
		}
	}
	if c.Method == http.MethodHead {
		return
	}
	got := rec.Body.String()
	if raw, ok := c.truthRawBody(); ok {
		if got != raw {
			t.Errorf("响应体 = %q（Python %q）", trunc(got, 300), trunc(raw, 300))
		}
		return
	}
	if got == c.Raw {
		return
	}
	// 不逐字节一样时分清是内容不同还是只是写法不同
	msg := fmt.Sprintf("响应体不一致\nGo     %s\nPython %s", trunc(got, 600), trunc(c.Raw, 600))
	if equalMasked(got, c.Raw) {
		msg += "\n（抹掉时间戳 / 投递 id / 主机名之后相同）"
	}
	t.Error(msg)
}

// goOnlyTruth：Go 版多一条路由（每仓 webhook 密钥的地址 POST /webhook/{source}/{密钥编号}），
// 与真值故意不一样的条目。真值表里路径多一段是 404；Go 版把多出来的那段当密钥编号，不是 UUID 就按
// 「没有这把密钥」拒（403）。地址本身的行为在 webhook_key_test 里测。
//
// GitHub 来源也是：真值表里只认 AtomGit，/webhook/github 回 404；Go 版在本地目录模式下把这个来源启用着，
// 同一条请求（没带有效签名）走到验签那一步回 403——同 /webhook/atomgit 对它的答复。地址本身的行为在 github_source_test 里测。
//
// 仓库名的写法也是 Go 版多的一道检查（repoParts）：每一小段只能是字母、数字、. _ -（两个平台的仓库名都只能这么起）。
// 真值表里没有这道检查：照常去问平台，由平台回「没有可用的 workflow」（400）。规则本身在 forge_test 里测。
//
// 还有两类与真值故意不一样（安全修复，行为本身在 security_test.go 里测）：
//
//   - POST /v1/dispatch 不带令牌：真值表里先解请求体，请求体不合法就回 422（带逐字段的明细）；Go 版先验令牌，
//     一律回 401 missing token。带令牌的条目仍与真值逐字节一致。
//   - 307 的 Location 只有不带主机的相对地址：不在这里列，由 wantTruthResponse 按规则折算后对照。
//
// 还有一类：管理接口的上游出错时，502 的 detail 只带固定的错误码（forge_error /
// control_error，见 upstreamCode），上游的报错原文只写进服务端日志。真值表里回的是「类名: 原文」。取源码包接口的
// 同一类改动（git 的报错原文不回给调用方）不在真值表里——那个接口是 Go 版独有的。
var goOnlyTruth = map[string]struct {
	status int
	body   string
}{
	"extra_segment":            {http.StatusForbidden, `{"detail":"unknown webhook key"}`},
	"unknown_source":           {http.StatusForbidden, `{"detail":"invalid signature or token"}`},
	"dispatch_json_utf8_4byte": {http.StatusBadGateway, `{"detail":"forge_error"}`},
	// 平台 / 控制面出错：Go 版只回固定的错误码
	"dispatch_forge_down":   {http.StatusBadGateway, `{"detail":"forge_error"}`},
	"dispatch_control_down": {http.StatusBadGateway, `{"detail":"control_error"}`},
	// 不带令牌的派发：请求体不合法（1 字节）、没带内容类型，真值表里都是 422；Go 版不读请求体，直接 401
	"dispatch_no_auth_bad_body": {http.StatusUnauthorized, `{"detail":"missing token"}`},
	"dispatch_no_auth_no_ct":    {http.StatusUnauthorized, `{"detail":"missing token"}`},
}

func TestServerTruth(t *testing.T) {
	checkTruthRecording(t, loadTruthRaw(t)) // 先确认真值与 truthUnix / truthSuffixes 是同一组
	cases := loadTruth(t)
	if len(cases) < 390 { // 真值表里是 395 条
		t.Fatalf("真值表只有 %d 条，不对", len(cases))
	}
	freezeTruthClock(t)
	rt, h := newTruthServer(t)
	for i, c := range cases {
		t.Run(fmt.Sprintf("%03d_%s", i, c.Name), func(t *testing.T) {
			setTruthHook(h, c.Name)
			defer clearTruthHook(h, c.Name)
			rec := serveTruth(t, rt.handler, c)
			if want, ok := goOnlyTruth[c.Name]; ok {
				if rec.Code != want.status || rec.Body.String() != want.body ||
					rec.Header().Get("Content-Type") != "application/json" {
					t.Errorf("Go 版自己的答复 = %d %s %q（要 %d application/json %s）", rec.Code,
						rec.Header().Get("Content-Type"), trunc(rec.Body.String(), 300), want.status, want.body)
				}
				return
			}
			wantTruthResponse(t, c, rec)
		})
	}
}

// HEAD：真服务器（uvicorn / net/http）丢掉响应体、保留头和 Content-Length。期望值是在部署环境里拿 uvicorn
// 起真服务器的实测——这个接口没有哪条路由收 HEAD，所以一律是 405（31 是 Method Not Allowed 那段 JSON 的长度）。
func TestHEADOnRealServer(t *testing.T) {
	freezeTruthClock(t)
	rt, _ := newTruthServer(t)
	srv := httptest.NewServer(rt.Handler())
	defer srv.Close()
	client := &http.Client{CheckRedirect: func(*http.Request, []*http.Request) error {
		return http.ErrUseLastResponse // 重定向不跟，看第一跳
	}}
	cases := []struct {
		target, allow, ctype, location string
		status                         int
		contentLength                  int64
	}{
		{"/healthz", "GET", "application/json", "", 405, 31},
		{"/webhook/atomgit", "POST", "application/json", "", 405, 31},
		{"/v1/deliveries", "GET", "application/json", "", 405, 31},
		// Location 只有路径：不带监听地址里的主机（伪造的 Host 头也到不了跳转地址里，见 TestRedirectIgnoresHostHeader）
		{"/healthz/", "", "", "/healthz", 307, 0},
	}
	for _, c := range cases {
		resp, err := client.Head(srv.URL + c.target)
		if err != nil {
			t.Fatalf("HEAD %s: %v", c.target, err)
		}
		body, _ := io.ReadAll(resp.Body)
		resp.Body.Close()
		if len(body) != 0 {
			t.Errorf("HEAD %s 带了响应体 %q", c.target, body)
		}
		if resp.StatusCode != c.status || resp.Header.Get("Allow") != c.allow ||
			resp.Header.Get("Content-Type") != c.ctype || resp.Header.Get("Location") != c.location ||
			resp.ContentLength != c.contentLength {
			t.Errorf("HEAD %s → %d allow=%q content-type=%q location=%q content-length=%d（要 %d %q %q %q %d）",
				c.target, resp.StatusCode, resp.Header.Get("Allow"), resp.Header.Get("Content-Type"),
				resp.Header.Get("Location"), resp.ContentLength,
				c.status, c.allow, c.ctype, c.location, c.contentLength)
		}
	}
}
