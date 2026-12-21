package ingress

// 安全修复的回归测试（接入层的部分）：
//   - 管理端点先验令牌：不带令牌 / 令牌不对的请求在读请求体、校验查询参数之前就被拒；
//   - 请求体上限：每条读请求体的路由都有上限，超限回 413；
//   - 慢请求体：发到一半不再发的请求体有上限，占不住连接；
//   - 跳转地址不回显 Host 头——规矩在 starlette 包里测，这里看接入层经真服务器给出的应答；
//   - 健康检查只对回环地址多说运行模式与积压数量。
//
// 真值表（TestServerTruth）里带有效令牌的条目照旧逐字节对照；这里测的是真值表没有的那一面：
// 不带令牌的请求不许拿到别的东西，超大与停滞的请求体不许占用资源。

import (
	"bufio"
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"os"
	"strings"
	"sync"
	"testing"
	"time"
)

// ── 先验令牌 ────────────────────────────────────────────────

// jsonOnly：带内容类型、不带令牌的请求头。
var jsonOnly = map[string]string{"Content-Type": "application/json"}

// 管理端点不带令牌：不论请求是什么，应答都是同一个 401——请求体没被读过，查询参数也没被校验过。
func TestAdminRoutesRefuseWithoutReadingTheRequest(t *testing.T) {
	rt, _ := newTruthServer(t)
	routes := []struct{ name, method, target string }{
		{"派发", http.MethodPost, "/v1/dispatch"},
		{"投递账本", http.MethodGet, "/v1/deliveries"},
		{"run 台账", http.MethodGet, "/v1/runs"},
		{"重放投递", http.MethodPost, "/v1/deliveries/d1/replay"},
		{"立刻回写", http.MethodPost, "/v1/runs/r1/sync"},
		{"工作流文件", http.MethodGet, "/v1/repos/workflows?repo=" + testRepo},
		{"源码包", http.MethodGet, "/v1/repos/archive?repo=" + testRepo + "&sha=" + pushHead},
		{"重新触发", http.MethodPost, "/v1/deliveries/d1/rerun"},
		{"对账状态", http.MethodGet, "/v1/reconcile"},
		{"立刻对账", http.MethodPost, "/v1/reconcile"},
		{"源码直连能力", http.MethodPost, "/v1/repos/source-direct"},
		{"限时下载地址", http.MethodPost, "/v1/repos/source-ticket"},
	}
	withQuery := func(target, extra string) string {
		if strings.Contains(target, "?") {
			return target + "&" + extra
		}
		return target + "?" + extra
	}
	refusals := []struct {
		name, target, detail string
		headers              map[string]string
	}{
		{"不带令牌", "{t}", "missing token", jsonOnly},
		{"令牌不对", "{t}", "invalid token", map[string]string{"Authorization": "Bearer " + strings.Repeat("x", 48)}},
		{"令牌只写在地址里", withQuery("{t}", "token="+testToken), "missing token", jsonOnly},
	}
	for _, route := range routes {
		for _, refusal := range refusals {
			t.Run(route.name+"·"+refusal.name, func(t *testing.T) {
				body := &countingBody{} // 请求体：谁读它都会留下记录
				rec := rawCall(rt, route.method, strings.ReplaceAll(refusal.target, "{t}", route.target), refusal.headers, body, -1)
				wantRefused(t, rec, http.StatusUnauthorized, refusal.detail)
				if body.reads != 0 {
					t.Errorf("请求体被读了 %d 次：应当先拒绝、不碰请求体", body.reads)
				}
			})
		}
	}
}

// POST /v1/dispatch 不带令牌：空请求体、乱码请求体、格式正确的请求体……应答完全相同（401），请求体一次都没读。
// 改之前这条路由同 FastAPI，先解请求体再验令牌：请求体不合法回 422（带逐字段的明细），嵌套过深还会回 400 / 500。
func TestDispatchRefusesBeforeLookingAtTheBody(t *testing.T) {
	rt, _ := newTruthServer(t)
	const wellFormed = `{"repo":"` + testRepo + `","ref":"main","workflow":"ci","inputs":{"a":"b"},"actor":"zhangsan"}`
	bodies := []struct {
		name string
		body string
	}{
		{"空请求体", ""},
		{"乱码请求体", `{"repo":`},
		{"格式正确的请求体", wellFormed},
		{"不是 JSON 的请求体", strings.Repeat("x", 4096)},
		{"嵌套得很深的请求体", `{"inputs":{"k":` + strings.Repeat("[", 12000) + strings.Repeat("]", 12000) + `}}`},
	}
	for _, b := range bodies {
		t.Run(b.name, func(t *testing.T) {
			spy := &spyBody{data: []byte(b.body)}
			rec := rawCall(rt, http.MethodPost, "/v1/dispatch", jsonOnly, spy, int64(len(b.body)))
			wantRefused(t, rec, http.StatusUnauthorized, "missing token")
			if spy.served != 0 {
				t.Errorf("请求体被读了 %d 字节：应当先验令牌、不碰请求体", spy.served)
			}
		})
	}

	// 带令牌时同一批请求体照旧校验：校验的明细还在（逐字节的对照在真值表里）
	withToken := func(body string) *httptest.ResponseRecorder {
		return apiCall(t, rt, http.MethodPost, "/v1/dispatch", jsonHeader, []byte(body))
	}
	if rec := withToken(""); rec.Code != http.StatusUnprocessableEntity || !strings.Contains(rec.Body.String(), `"type":"missing"`) {
		t.Errorf("带令牌、空请求体 = %d %s（要 422，带 missing）", rec.Code, trunc(rec.Body.String(), 200))
	}
	if rec := withToken(`{"repo":`); rec.Code != http.StatusUnprocessableEntity || !strings.Contains(rec.Body.String(), `"json_invalid"`) {
		t.Errorf("带令牌、乱码请求体 = %d %s（要 422，带 json_invalid）", rec.Code, trunc(rec.Body.String(), 200))
	}
	if rec := withToken(wellFormed); rec.Code == http.StatusUnauthorized || rec.Code == http.StatusUnprocessableEntity {
		t.Errorf("带令牌、格式正确的请求体 = %d %s（应当过了鉴权与校验，进到引擎）", rec.Code, trunc(rec.Body.String(), 200))
	}
}

// GET /v1/deliveries、GET /v1/runs 的 ?limit=：不带令牌时不校验（401）；带令牌时校验的应答照旧（422）。
func TestListRoutesAuthenticateBeforeValidatingTheLimit(t *testing.T) {
	rt, _ := newTruthServer(t)
	for _, target := range []string{"/v1/deliveries?limit=abc", "/v1/runs?limit=abc"} {
		wantRefused(t, apiCall(t, rt, http.MethodGet, target, nil, nil), http.StatusUnauthorized, "missing token")
		if rec := apiCall(t, rt, http.MethodGet, target, adminHeader, nil); rec.Code != http.StatusUnprocessableEntity ||
			!strings.Contains(rec.Body.String(), `"int_parsing"`) {
			t.Errorf("带令牌 GET %s = %d %s（要 422，带 int_parsing）", target, rec.Code, trunc(rec.Body.String(), 200))
		}
	}
}

// ── 请求体上限 ──────────────────────────────────────────────

// spyBody：一段请求体，按块给，记下一共给了多少字节。它不是 httptest 认得的那几种类型，请求就按「没申报长度」算——
// 上限只能靠边读边限来守。
type spyBody struct {
	data   []byte
	served int
}

func (b *spyBody) Read(p []byte) (int, error) {
	if b.served >= len(b.data) {
		return 0, io.EOF
	}
	n := copy(p, b.data[b.served:])
	b.served += n
	return n, nil
}

func (b *spyBody) Close() error { return nil }

// rawCall：打接入层的 HTTP 入口。请求体原样给；length < 0 = 没申报长度。
func rawCall(rt *Runtime, method, target string, headers map[string]string, body io.Reader, length int64) *httptest.ResponseRecorder {
	req := httptest.NewRequest(method, target, body)
	req.ContentLength = length
	for k, v := range headers {
		req.Header.Set(k, v)
	}
	rec := httptest.NewRecorder()
	rt.handler.ServeHTTP(rec, req)
	return rec
}

// padded：在 base（一个 JSON 对象）里加一个 pad 键（值是一串 x），让整个请求体正好 size 字节。
func padded(base []byte, size int64) []byte {
	const frame = len(`,"pad":""}`) - 1 // 去掉 base 末尾的 }，接上 ,"pad":"…"}：一共多出来的字节数
	pad := size - int64(len(base)) - int64(frame)
	if pad < 0 {
		panic(fmt.Sprintf("padded：%d 字节放不下 %q", size, base))
	}
	out := append([]byte{}, base[:len(base)-1]...)
	out = append(out, `,"pad":"`...)
	out = append(out, bytes.Repeat([]byte("x"), int(pad))...)
	return append(out, `"}`...)
}

// stringBody：只有一个键的 JSON 对象，值是一串 x，整个请求体正好 size 字节。
func stringBody(key string, size int64) []byte {
	const frame = len(`{"":""}`) // 键名之外多出来的字节数
	pad := size - int64(frame+len(key))
	if pad < 0 {
		panic(fmt.Sprintf("stringBody：%d 字节放不下", size))
	}
	out := []byte(`{"` + key + `":"`)
	out = append(out, bytes.Repeat([]byte("x"), int(pad))...)
	return append(out, `"}`...)
}

// wantLongField：422，字段太长；回显的 input 正是那一整串（长度对得上 = 请求体是完整读进来的，没有被截断）。
func wantLongField(field string, size int64) func(*testing.T, *httptest.ResponseRecorder) {
	return func(t *testing.T, rec *httptest.ResponseRecorder) {
		t.Helper()
		var got struct {
			Detail []struct {
				Type  string   `json:"type"`
				Loc   []string `json:"loc"`
				Input *string  `json:"input"`
			} `json:"detail"`
		}
		if err := json.Unmarshal(rec.Body.Bytes(), &got); err != nil {
			t.Fatalf("422 的应答不是 JSON：%v（%s）", err, trunc(rec.Body.String(), 200))
		}
		for _, p := range got.Detail {
			if len(p.Loc) == 2 && p.Loc[0] == "body" && p.Loc[1] == field {
				if p.Type != "string_too_long" || p.Input == nil || int64(len(*p.Input)) != size {
					t.Errorf("字段 %s 的校验明细不对：type=%q，回显的 input 有 %d 字节（要 %d）",
						field, p.Type, len(*p.Input), size)
				}
				return
			}
		}
		t.Errorf("422 的应答里没有字段 %s 的 string_too_long：%s", field, trunc(rec.Body.String(), 300))
	}
}

// checkBodyLimit：一条读请求体的路由的上限。
//   - 正好在上限内（atLimit 的长度必须等于 limit）：请求体完整读进来，走到后面的校验（看 wantWithin 的应答）；
//   - 申报的长度超限：413，请求体一个字节都不读；
//   - 没申报长度、实际超限：413，最多读到「上限 + 1」字节——io.ReadAll 手里的从来不会超过这个数。
func checkBodyLimit(t *testing.T, rt *Runtime, path string, headers map[string]string, limit int64, atLimit []byte, wantWithin func(*testing.T, *httptest.ResponseRecorder)) {
	t.Helper()
	if int64(len(atLimit)) != limit {
		t.Fatalf("测试自己没造对：atLimit 有 %d 字节，上限是 %d", len(atLimit), limit)
	}
	rec := apiCall(t, rt, http.MethodPost, path, headers, atLimit)
	if rec.Code == http.StatusRequestEntityTooLarge {
		t.Fatalf("正好在上限内的请求体被拒了：%s", trunc(rec.Body.String(), 200))
	}
	wantWithin(t, rec)

	spy := &countingBody{}
	wantRefused(t, rawCall(rt, http.MethodPost, path, headers, spy, limit+1), http.StatusRequestEntityTooLarge, "body too large")
	if spy.reads != 0 {
		t.Errorf("申报的长度超限：请求体还是被读了 %d 次", spy.reads)
	}

	spy2 := &spyBody{data: append(append([]byte{}, atLimit...), 'x')}
	wantRefused(t, rawCall(rt, http.MethodPost, path, headers, spy2, -1), http.StatusRequestEntityTooLarge, "body too large")
	if int64(spy2.served) > limit+1 {
		t.Errorf("没申报长度、实际超限：读了 %d 字节才停（最多应当是上限 + 1 = %d）", spy2.served, limit+1)
	}
}

// 每条读请求体的路由都有上限，三类各四个数：
//   - webhook 的两条路由（实例级密钥 / 每仓密钥）：配置的上限（缺省 1 MiB），与 Python 版相同；
//   - POST /v1/dispatch：maxDispatchBodyBytes（2 MiB）；
//   - POST /v1/deliveries/{编号}/rerun：maxRerunBodyBytes（64 KiB）；
//   - POST /v1/repos/source-direct、POST /v1/repos/source-ticket：maxSourceDirectBodyBytes（8 KiB）。
func TestBodyLimitByRoute(t *testing.T) {
	rt, _, fk := newKeyServer(t)
	fk.keys[testKeyID] = activeKey(testKeyID, testRepo, testKeySecret)
	webhookLimit := rt.webhookBodyLimit()
	accepted := func(delivery string) func(*testing.T, *httptest.ResponseRecorder) {
		return func(t *testing.T, rec *httptest.ResponseRecorder) {
			t.Helper()
			wantBody(t, "webhook", rec, http.StatusOK, `{"status":"accepted","delivery_id":"`+delivery+`"}`)
		}
	}

	instanceBody := padded([]byte(`{"ref":"refs/heads/main"}`), webhookLimit)
	instanceHeaders := map[string]string{
		"Content-Type":       "application/json",
		"X-GitCode-Event":    "Push Hook",
		"X-GitCode-Delivery": "limit-instance-1",
		SignatureHeader:      Signature(testSecret, instanceBody),
	}
	keyedBody := padded(pushBody(t, testRepo), webhookLimit)
	keyedHeaders := map[string]string{
		"Content-Type":       "application/json",
		"X-GitCode-Event":    "Push Hook",
		"X-GitCode-Delivery": "limit-keyed-1",
		SignatureHeader:      Signature(testKeySecret, keyedBody),
	}
	t.Run("webhook（实例级密钥）", func(t *testing.T) {
		checkBodyLimit(t, rt, "/webhook/atomgit", instanceHeaders, webhookLimit, instanceBody, accepted("limit-instance-1"))
	})
	t.Run("webhook（每仓密钥）", func(t *testing.T) {
		checkBodyLimit(t, rt, "/webhook/atomgit/"+testKeyID, keyedHeaders, webhookLimit, keyedBody, accepted("limit-keyed-1"))
	})
	t.Run("派发", func(t *testing.T) {
		pad := maxDispatchBodyBytes - int64(len(`{"repo":""}`))
		checkBodyLimit(t, rt, "/v1/dispatch", jsonHeader, maxDispatchBodyBytes, stringBody("repo", maxDispatchBodyBytes), wantLongField("repo", pad))
	})
	t.Run("重新触发", func(t *testing.T) {
		pad := maxRerunBodyBytes - int64(len(`{"actor":""}`))
		checkBodyLimit(t, rt, "/v1/deliveries/limit-rerun-1/rerun", jsonHeader, maxRerunBodyBytes, stringBody("actor", maxRerunBodyBytes), wantLongField("actor", pad))
	})
	// 源码直连的两条（source_direct.go）：正好在上限内的请求体完整读进来、走到字段校验
	t.Run("源码直连能力", func(t *testing.T) {
		pad := maxSourceDirectBodyBytes - int64(len(`{"repo":""}`))
		checkBodyLimit(t, rt, "/v1/repos/source-direct", jsonHeader, maxSourceDirectBodyBytes, stringBody("repo", maxSourceDirectBodyBytes), wantLongField("repo", pad))
	})
	t.Run("限时下载地址", func(t *testing.T) {
		// 请求体带着合法的 repo 与 sha，用一个多余的键填到上限：完整读进来之后走到后面的判断（这个部署没有 GitHub，400）
		atLimit := padded([]byte(`{"repo":"`+testRepo+`","sha":"`+pushHead+`"}`), maxSourceDirectBodyBytes)
		checkBodyLimit(t, rt, "/v1/repos/source-ticket", jsonHeader, maxSourceDirectBodyBytes, atLimit,
			func(t *testing.T, rec *httptest.ResponseRecorder) {
				wantBody(t, "限时下载地址", rec, http.StatusBadRequest,
					`{"detail":"source_ticket_unsupported: 只有 GitHub（github.com）上的仓库能换限时下载地址"}`)
			})
	})
}

// 上限的取值本身：数字与依据见 server.go 里的说明，这里钉住不让它被无意改掉。
func TestBodyLimitValues(t *testing.T) {
	wantEqual(t, "派发的请求体上限", maxDispatchBodyBytes, int64(2<<20))
	wantEqual(t, "重新触发的请求体上限", maxRerunBodyBytes, int64(64<<10))
	wantEqual(t, "源码直连两条接口的请求体上限", maxSourceDirectBodyBytes, int64(8<<10))
	// 派发的上限要装得下调用方（控制面的手动触发）按它自己的规矩能发出来的最大请求体：64 项 × 每项 4096 字符 × 每个字符最多 4 字节
	const callerMax = 64 * 4096 * 4
	if maxDispatchBodyBytes <= callerMax {
		t.Errorf("派发的上限 %d 字节装不下调用方的最大请求体（约 %d 字节）", maxDispatchBodyBytes, callerMax)
	}
}

// 经真服务器、没申报长度（分块传输）的超限请求体：413，应答之后连接随即关闭（请求体没读完的连接不留着复用）。
func TestOversizedBodyWithoutALengthIsRefusedOnTheWire(t *testing.T) {
	rt, _ := newTruthServer(t)
	srv := httptest.NewServer(rt.handler)
	defer srv.Close()
	req, err := http.NewRequest(http.MethodPost, srv.URL+"/v1/dispatch",
		&spyBody{data: bytes.Repeat([]byte("x"), int(maxDispatchBodyBytes)+1)})
	if err != nil {
		t.Fatalf("造请求: %v", err)
	}
	req.Header.Set("Authorization", "Bearer "+testToken)
	req.Header.Set("Content-Type", "application/json")
	resp, err := srv.Client().Do(req)
	if err != nil {
		t.Fatalf("发请求: %v", err)
	}
	defer resp.Body.Close()
	body, _ := io.ReadAll(resp.Body)
	if resp.StatusCode != http.StatusRequestEntityTooLarge || string(body) != `{"detail":"body too large"}` {
		t.Errorf("应答 = %d %s（要 413 {\"detail\":\"body too large\"}）", resp.StatusCode, trunc(string(body), 200))
	}
	if !resp.Close {
		t.Errorf("应答之后连接没有关闭：请求体没读完的连接不该留着复用")
	}
}

// ── 慢请求体 ────────────────────────────────────────────────

// 请求头发完、请求体只发一部分就不再发的连接：
//   - 带了令牌（处理器要读请求体）：读请求体有时限（bodyReadTimeout），过了时限连接关掉，不回任何东西；
//   - 没带令牌（处理器不读请求体）：401 立刻回；应答之后 net/http 替处理器收尾请求体的一步有时限（bodyDrainGrace），
//     过了时限连接关掉。改之前这一步没有时限，一条连接能这样一直占着。
func TestStalledRequestBodyDoesNotHoldTheConnection(t *testing.T) {
	oldRead, oldDrain := bodyReadTimeout, bodyDrainGrace
	bodyReadTimeout, bodyDrainGrace = 300*time.Millisecond, 300*time.Millisecond
	t.Cleanup(func() { bodyReadTimeout, bodyDrainGrace = oldRead, oldDrain })

	rt, _ := newTruthServer(t)
	srv := httptest.NewServer(rt.handler)
	defer srv.Close()
	addr := strings.TrimPrefix(srv.URL, "http://")

	// 发一条 POST /v1/dispatch：申报 40 字节，请求体只发开头的 11 字节
	open := func(t *testing.T, withToken bool) (net.Conn, *bufio.Reader) {
		t.Helper()
		conn, err := net.DialTimeout("tcp", addr, 5*time.Second)
		if err != nil {
			t.Fatalf("连服务器: %v", err)
		}
		t.Cleanup(func() { _ = conn.Close() })
		var sb strings.Builder
		fmt.Fprintf(&sb, "POST /v1/dispatch HTTP/1.1\r\nHost: %s\r\nContent-Type: application/json\r\nContent-Length: 40\r\n", addr)
		if withToken {
			fmt.Fprintf(&sb, "Authorization: Bearer %s\r\n", testToken)
		}
		sb.WriteString("\r\n{\"repo\":\"a\"")
		if _, err := io.WriteString(conn, sb.String()); err != nil {
			t.Fatalf("发请求: %v", err)
		}
		return conn, bufio.NewReader(conn)
	}

	t.Run("带了令牌：读请求体有时限", func(t *testing.T) {
		conn, _ := open(t, true)
		started := time.Now()
		_ = conn.SetReadDeadline(started.Add(5 * time.Second))
		raw, err := io.ReadAll(conn)
		if errors.Is(err, os.ErrDeadlineExceeded) {
			t.Fatalf("过了 5 秒服务器还占着这条连接，等请求体等到自己的读时限：读到 %q", trunc(string(raw), 200))
		}
		if len(raw) != 0 {
			t.Fatalf("停滞的请求体得到了应答 %q（应当直接断连接）", trunc(string(raw), 200))
		}
		if elapsed := time.Since(started); elapsed > 3*time.Second {
			t.Errorf("过了 %v 连接才关（读请求体的时限是 300 毫秒）", elapsed)
		}
	})

	t.Run("没带令牌：先回 401，随后关连接", func(t *testing.T) {
		conn, br := open(t, false)
		started := time.Now()
		_ = conn.SetReadDeadline(started.Add(5 * time.Second))
		resp, err := http.ReadResponse(br, nil)
		if err != nil {
			t.Fatalf("读应答: %v", err)
		}
		body, _ := io.ReadAll(resp.Body)
		if resp.StatusCode != http.StatusUnauthorized || string(body) != `{"detail":"missing token"}` {
			t.Errorf("应答 = %d %s（要 401 {\"detail\":\"missing token\"}）", resp.StatusCode, trunc(string(body), 200))
		}
		if elapsed := time.Since(started); elapsed > 2*time.Second {
			t.Errorf("401 等了 %v 才回（请求体还没发完，不应当等它）", elapsed)
		}
		// 应答之后剩下的请求体一直不来：服务器过了收尾的时限就把连接关掉
		rest, err := io.ReadAll(br)
		if errors.Is(err, os.ErrDeadlineExceeded) {
			t.Fatalf("过了 5 秒服务器还占着这条连接，等剩下的请求体：%q", trunc(string(rest), 200))
		}
		if len(rest) != 0 {
			t.Errorf("401 之后又收到了 %q", trunc(string(rest), 200))
		}
		if elapsed := time.Since(started); elapsed > 3*time.Second {
			t.Errorf("过了 %v 连接才关（收尾请求体的时限是 300 毫秒）", elapsed)
		}
	})
}

// 正常的请求体不受上面两个时限的影响：时限只在读请求体时生效，读完就不再管这条连接上后面的读写。
func TestBodyDeadlinesLeaveNormalRequestsAlone(t *testing.T) {
	oldRead, oldDrain := bodyReadTimeout, bodyDrainGrace
	bodyReadTimeout, bodyDrainGrace = 300*time.Millisecond, 300*time.Millisecond
	t.Cleanup(func() { bodyReadTimeout, bodyDrainGrace = oldRead, oldDrain })

	rt, _ := newTruthServer(t)
	var mu sync.Mutex
	peers := map[string]int{} // 每条连接（对端地址）各处理了几个请求
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, req *http.Request) {
		mu.Lock()
		peers[req.RemoteAddr]++
		mu.Unlock()
		rt.handler.ServeHTTP(w, req)
	}))
	defer srv.Close()
	client := srv.Client()
	post := func(what string) {
		t.Helper()
		resp, err := client.Post(srv.URL+"/v1/dispatch", "application/json",
			strings.NewReader(`{"repo":"`+testRepo+`","ref":"main","actor":"zhangsan"}`))
		if err != nil {
			t.Fatalf("%s: %v", what, err)
		}
		body, _ := io.ReadAll(resp.Body)
		resp.Body.Close()
		if resp.Close {
			t.Errorf("%s：应答之后连接被关了（%d %s）", what, resp.StatusCode, trunc(string(body), 120))
		}
	}
	post("第一条请求")
	// 同一条连接：空闲的时间超过这两个时限之和，再用它发一次
	time.Sleep(700 * time.Millisecond)
	post("空闲之后的第二条请求")
	mu.Lock()
	defer mu.Unlock()
	if len(peers) != 1 {
		t.Errorf("两条请求用了 %d 条连接（%v）：第二条没有复用第一条的连接", len(peers), peers)
	}
}

// ── 跳转地址 ────────────────────────────────────────────────

// 路径差一个斜杠时的 307：Location 只有路径与查询串。请求里伪造的 Host 头到不了跳转的目的地。
func TestRedirectIgnoresHostHeader(t *testing.T) {
	rt, _ := newTruthServer(t)
	srv := httptest.NewServer(rt.handler)
	defer srv.Close()
	client := &http.Client{CheckRedirect: func(*http.Request, []*http.Request) error {
		return http.ErrUseLastResponse
	}}
	cases := []struct{ target, want string }{
		{"/healthz/", "/healthz"},
		{"/v1/deliveries/", "/v1/deliveries"},
		{"/v1/deliveries/?limit=1", "/v1/deliveries?limit=1"},
		{"/v1/runs/", "/v1/runs"},
	}
	for _, c := range cases {
		req, err := http.NewRequest(http.MethodGet, srv.URL+c.target, nil)
		if err != nil {
			t.Fatalf("造请求: %v", err)
		}
		req.Host = "r5sec.example" // 伪造的 Host 头
		resp, err := client.Do(req)
		if err != nil {
			t.Fatalf("GET %s: %v", c.target, err)
		}
		resp.Body.Close()
		if got := resp.Header.Get("Location"); got != c.want {
			t.Errorf("GET %s → %d，Location = %q（要 %q）", c.target, resp.StatusCode, got, c.want)
		}
	}
}

// ── 健康检查 ────────────────────────────────────────────────

const (
	healthzFull  = `{"ok":true,"forge":"local","pending_deliveries":0}`
	healthzBrief = `{"ok":true}`
)

// GET /healthz：运行模式与积压的投递数量只回给本机直接发来的请求（对端是回环地址、没带 X-Forwarded-For）；
// 别的机器发来的、经同机反向代理转过来的只得到 {"ok":true}。两种应答的状态码都是 200，探测脚本不受影响。
func TestHealthzTellsDetailsOnlyToLoopbackRequests(t *testing.T) {
	rt, _ := newTruthServer(t)
	cases := []struct {
		name, remote, forwarded string
		want                    string
	}{
		{"IPv4 回环", "127.0.0.1:54321", "", healthzFull},
		{"IPv4 回环的另一个地址（127.0.0.0/8）", "127.9.9.9:54321", "", healthzFull},
		{"IPv6 回环", "[::1]:54321", "", healthzFull},
		{"别的机器", "192.0.2.1:54321", "", healthzBrief},
		{"对端地址解析不出 IP", "", "", healthzBrief},
		{"对端地址里没有端口", "127.0.0.1", "", healthzBrief},
		{"同机反向代理转过来的", "127.0.0.1:54321", "203.0.113.9", healthzBrief},
		{"反向代理头是空白的", "127.0.0.1:54321", "  ", healthzFull},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			req := httptest.NewRequest(http.MethodGet, "/healthz", nil)
			req.RemoteAddr = c.remote
			if c.forwarded != "" {
				req.Header.Set("X-Forwarded-For", c.forwarded)
			}
			rec := httptest.NewRecorder()
			rt.handler.ServeHTTP(rec, req)
			wantBody(t, "GET /healthz", rec, http.StatusOK, c.want)
		})
	}

	// 经真服务器（对端地址由 net/http 按连接填）：本机直接访问得到完整的应答，带上反向代理头就只剩 ok
	srv := httptest.NewServer(rt.handler)
	defer srv.Close()
	resp, err := srv.Client().Get(srv.URL + "/healthz")
	if err != nil {
		t.Fatalf("GET /healthz: %v", err)
	}
	body, _ := io.ReadAll(resp.Body)
	resp.Body.Close()
	if resp.StatusCode != http.StatusOK || string(body) != healthzFull {
		t.Errorf("真服务器上的 GET /healthz = %d %s（要 200 %s）", resp.StatusCode, trunc(string(body), 200), healthzFull)
	}
	req, _ := http.NewRequest(http.MethodGet, srv.URL+"/healthz", nil)
	req.Header.Set("X-Forwarded-For", "203.0.113.9")
	resp, err = srv.Client().Do(req)
	if err != nil {
		t.Fatalf("GET /healthz（带 X-Forwarded-For）: %v", err)
	}
	body, _ = io.ReadAll(resp.Body)
	resp.Body.Close()
	if resp.StatusCode != http.StatusOK || string(body) != healthzBrief {
		t.Errorf("真服务器上带 X-Forwarded-For 的 GET /healthz = %d %s（要 200 %s）", resp.StatusCode, trunc(string(body), 200), healthzBrief)
	}
}
