package ingress

// 发出去的请求形状、响应信封怎么解、出错时抛什么。
//
// 请求形状是对面的入参契约（控制面 CreateRunBody 里的 RunRepoBody / RunEventBody 等子模型）。
// 这里用假的 RoundTripper 抓下**实际发出去的请求**逐项核对，正则照对面的抄——
// 「owner 被当成 provider、full_name 只剩仓库名」就是这么漏过一次，对面会直接 422。
// （关于 control_base_url / repo_provider 的两条用例在 config_test.go 里。）

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"net"
	"net/http"
	"regexp"
	"strings"
	"testing"
	"time"
)

const (
	controlToken = "unit-test-control-token-0123456789abcdef0123456789abcdef"
	controlBase  = "http://control.invalid"
)

var (
	controlEvent = map[string]any{"delivery_id": "d-1", "name": "push", "ref": "refs/heads/main", "head_sha": strings.Repeat("a", 40)}
	controlFlow  = "name: CI\non: push\njobs: {}\n"
	controlRun   = map[string]any{"run_id": "run-1", "run_number": 1, "status": "queued", "conclusion": nil, "jobs": []any{}}

	// 与控制面 RunRepoBody 的 provider / full_name 校验相同
	ctlProviderRe = regexp.MustCompile(`^[A-Za-z0-9][A-Za-z0-9_-]*$`)
	ctlFullNameRe = regexp.MustCompile(`^[A-Za-z0-9_.\-]+(/[A-Za-z0-9_.\-]+)+$`)
)

// roundTripFunc：把假的传输层塞进 http.Client。
type roundTripFunc func(*http.Request) (*http.Response, error)

func (f roundTripFunc) RoundTrip(r *http.Request) (*http.Response, error) { return f(r) }

type controlHarness struct {
	t    *testing.T
	c    *ControlClient
	seen []*http.Request
	raw  [][]byte // 每个请求实际发出去的请求体
}

// newControlHarness：handler 之外再记下每个实际发出去的请求。
func newControlHarness(t *testing.T, handler func(*http.Request) (*http.Response, error)) *controlHarness {
	t.Helper()
	h := &controlHarness{t: t}
	h.c = NewControlClient(controlBase, controlToken, 5*time.Second)
	h.c.client.Transport = roundTripFunc(func(r *http.Request) (*http.Response, error) {
		h.seen = append(h.seen, r)
		var raw []byte
		if r.Body != nil {
			raw, _ = io.ReadAll(r.Body)
			r.Body.Close()
			r.Body = io.NopCloser(strings.NewReader(string(raw)))
		}
		h.raw = append(h.raw, raw)
		return handler(r)
	})
	t.Cleanup(func() { _ = h.c.Close() })
	return h
}

func (h *controlHarness) body(t *testing.T, i int) map[string]any {
	t.Helper()
	raw := h.raw[i]
	var m map[string]any
	if err := json.Unmarshal(raw, &m); err != nil {
		t.Fatalf("请求体不是 JSON: %v (%q)", err, raw)
	}
	return m
}

// jsonResponse：控制面信封形状的响应。
func jsonResponse(status int, body string, header map[string]string) *http.Response {
	hdr := http.Header{}
	hdr.Set("Content-Type", "application/json")
	for k, v := range header {
		hdr.Set(k, v)
	}
	return &http.Response{StatusCode: status, Header: hdr, Body: io.NopCloser(strings.NewReader(body))}
}

func okEnvelope(data string) *http.Response {
	return jsonResponse(200, `{"ok": true, "data": `+data+`}`, nil)
}

func TestCreateRunSendsTheRepoTheWayTheControlPlaneReadsIt(t *testing.T) {
	ctx := context.Background()
	h := newControlHarness(t, func(*http.Request) (*http.Response, error) {
		return okEnvelope(`{"created": true, "reason": null, "run": {"run_id": "run-1", "run_number": 1, "status": "queued", "conclusion": null, "jobs": []}}`), nil
	})
	created, reason, run, replay, err := h.c.CreateRun(ctx, "atomgit", testRepo, controlEvent, ".github/workflows/ci.yml", controlFlow, "")
	wantNoError(t, "create_run", err)
	wantBool(t, "created", created, true)
	wantNil(t, "reason", reason)
	wantBool(t, "replay", replay, false)
	wantEqual(t, "run", string(jsonBytes(t, run)), string(jsonBytes(t, controlRun)))

	req := h.seen[0]
	wantEqual(t, "方法", req.Method, "POST")
	wantEqual(t, "地址", req.URL.String(), controlBase+"/v1/runs")
	wantEqual(t, "authorization", req.Header.Get("Authorization"), "Bearer "+controlToken)
	wantEqual(t, "content-type", req.Header.Get("Content-Type"), "application/json")
	body := h.body(t, 0)
	// provider = 托管平台；full_name = 完整的 owner/repo（不是只剩斜杠后面那段）
	wantEqual(t, "repo", string(jsonBytes(t, body["repo"])), `{"full_name":"`+testRepo+`","provider":"atomgit"}`)
	repo := obj(body["repo"])
	if !ctlProviderRe.MatchString(pyStr(repo["provider"])) || !ctlFullNameRe.MatchString(pyStr(repo["full_name"])) {
		t.Fatalf("repo 不符合对面的正则: %s", pyRepr(repo))
	}
	wantEqual(t, "event", string(jsonBytes(t, body["event"])), string(jsonBytes(t, controlEvent)))
	wantEqual(t, "workflow", string(jsonBytes(t, body["workflow"])), `{"content":"name: CI\non: push\njobs: {}\n","path":".github/workflows/ci.yml"}`)
	if _, has := body["tenant_id"]; has {
		t.Fatal("没给 tenant_id 就不该带：让控制面用它自己的缺省租户")
	}
	// 发出去的字节：紧凑、UTF-8 原样（< > & 不转义），和 httpx 的 json= 一个样
	raw := h.raw[0]
	wantContains(t, "请求体", string(raw), `"content":"name: CI\non: push\njobs: {}\n","path":".github/workflows/ci.yml"`)
	if strings.Contains(string(raw), "\\u") || strings.Contains(string(raw), ", ") {
		t.Fatalf("请求体该是紧凑且不转义的 UTF-8: %q", raw)
	}
}

func TestRequestBodyKeepsUnicodeAndAngleBracketsRaw(t *testing.T) {
	h := newControlHarness(t, func(*http.Request) (*http.Response, error) {
		return okEnvelope(`{"created": true, "reason": null, "run": null}`), nil
	})
	event := map[string]any{"title": "改了 <b> & \"引号\"", "n": json.Number("1.50"), "big": json.Number("12345678901234567890123")}
	_, _, _, _, err := h.c.CreateRun(context.Background(), "atomgit", testRepo, event, "w", "x", "")
	wantNoError(t, "create_run", err)
	raw := h.raw[0]
	wantContains(t, "请求体", string(raw), `"title":"改了 <b> & \"引号\""`)
	// 数字保留原文（1.50 不会写成 1.5，大整数一位不差）
	wantContains(t, "请求体", string(raw), `"big":12345678901234567890123`)
}

func TestTenantIdIsSentOnlyWhenGiven(t *testing.T) {
	h := newControlHarness(t, func(*http.Request) (*http.Response, error) {
		return okEnvelope(`{"created": true, "reason": null, "run": null}`), nil
	})
	_, _, _, _, err := h.c.CreateRun(context.Background(), "local", testRepo, controlEvent, "w", "x", "t-1")
	wantNoError(t, "create_run", err)
	wantEqual(t, "tenant_id", h.body(t, 0)["tenant_id"], "t-1")
}

func TestNotTriggeredAndReplayedAnswersAreToldApart(t *testing.T) {
	ctx := context.Background()
	h := newControlHarness(t, func(*http.Request) (*http.Response, error) {
		return okEnvelope(`{"created": false, "reason": "tags", "run": null}`), nil
	})
	created, reason, run, replay, err := h.c.CreateRun(ctx, "atomgit", testRepo, controlEvent, "w", "x", "")
	wantNoError(t, "create_run", err)
	wantBool(t, "created", created, false) // on: 不匹配：不建 run，原因照传
	wantEqual(t, "reason", reason, "tags")
	wantNil(t, "run", run)
	wantBool(t, "replay", replay, false)

	h = newControlHarness(t, func(*http.Request) (*http.Response, error) {
		return jsonResponse(200, `{"ok": true, "data": {"created": false, "reason": "duplicate", "run": {"run_id": "run-1"}}}`,
			map[string]string{ReplayHeader: "1"}), nil
	})
	created, reason, run, replay, err = h.c.CreateRun(ctx, "atomgit", testRepo, controlEvent, "w", "x", "")
	wantNoError(t, "create_run", err)
	wantBool(t, "created", created, false)
	wantEqual(t, "reason", reason, "duplicate")
	wantEqual(t, "run", string(jsonBytes(t, run)), `{"run_id":"run-1"}`)
	wantBool(t, "replay", replay, true) // 重投：回已有的 run
}

func TestGetAndCancelHitTheirOwnRoutes(t *testing.T) {
	ctx := context.Background()
	h := newControlHarness(t, func(*http.Request) (*http.Response, error) {
		return okEnvelope(`{"run_id": "run-1", "run_number": 1, "status": "queued", "conclusion": null, "jobs": []}`), nil
	})
	got, err := h.c.GetRun(ctx, "run-1")
	wantNoError(t, "get_run", err)
	wantEqual(t, "get_run", string(jsonBytes(t, got)), string(jsonBytes(t, controlRun)))
	got, err = h.c.CancelRun(ctx, "run-1", "superseded_by_newer_run")
	wantNoError(t, "cancel_run", err)
	wantEqual(t, "cancel_run", string(jsonBytes(t, got)), string(jsonBytes(t, controlRun)))
	var routes []string
	for _, r := range h.seen {
		routes = append(routes, r.Method+" "+r.URL.Path)
	}
	wantEqual(t, "路由", routes, []string{"GET /v1/runs/run-1", "POST /v1/runs/run-1/cancel"})
	wantEqual(t, "cancel 的请求体", string(jsonBytes(t, h.body(t, 1))), `{"reason":"superseded_by_newer_run"}`)
	// GET 不带请求体 / Content-Type；每个请求都带令牌
	if h.seen[0].ContentLength != 0 || h.seen[0].Header.Get("Content-Type") != "" {
		t.Fatalf("GET 不该带请求体: len=%d type=%q", h.seen[0].ContentLength, h.seen[0].Header.Get("Content-Type"))
	}
	for i, r := range h.seen {
		wantEqual(t, "第 "+pyStr(i)+" 个请求的令牌", r.Header.Get("Authorization"), "Bearer "+controlToken)
	}
	// run 编号里的特殊字符转义后再进地址（编号是控制面给的）
	h = newControlHarness(t, func(*http.Request) (*http.Response, error) { return okEnvelope(`{}`), nil })
	_, err = h.c.GetRun(ctx, "a/b c")
	wantNoError(t, "get_run", err)
	wantEqual(t, "转义后的地址", h.seen[0].URL.RequestURI(), "/v1/runs/a%2Fb%20c")
}

func TestEveryFailureBecomesAControlErrorWithAStatus(t *testing.T) {
	ctx := context.Background()
	cases := []struct {
		name   string
		handle func(*http.Request) (*http.Response, error)
		status int
		errIs  string // Err 的 pyRepr
		text   string
	}{
		// 拒绝了请求本身：状态码原样带出来，引擎据此当场记失败、不重试
		{"422", func(*http.Request) (*http.Response, error) {
			return jsonResponse(422, `{"ok": false, "error": {"code": "validation", "message": "bad"}}`, nil), nil
		}, 422, `{'code': 'validation', 'message': 'bad'}`, "控制面 HTTP 422: {'code': 'validation', 'message': 'bad'}"},
		// 503 但响应体不是 JSON（网关的 HTML 错误页）：连状态码都不可信，按「没拿到响应」算
		{"503 非 JSON", func(*http.Request) (*http.Response, error) {
			return &http.Response{StatusCode: 503, Header: http.Header{}, Body: io.NopCloser(strings.NewReader("<html>down</html>"))}, nil
		}, 0, "'响应不是 JSON: /v1/runs/run-1'", "控制面 HTTP 0: 响应不是 JSON: /v1/runs/run-1"},
		// 200 但信封残缺 / ok=false：状态码照带（不是拒绝，照常重试），引擎看 error 文本排查
		{"200 缺 data", func(*http.Request) (*http.Response, error) { return jsonResponse(200, `{"ok": true}`, nil), nil },
			200, "'响应缺 data: /v1/runs/run-1'", "控制面 HTTP 200: 响应缺 data: /v1/runs/run-1"},
		{"200 data 不是对象", func(*http.Request) (*http.Response, error) {
			return jsonResponse(200, `{"ok": true, "data": [1]}`, nil), nil
		},
			200, "'响应缺 data: /v1/runs/run-1'", ""},
		{"200 ok=false", func(*http.Request) (*http.Response, error) {
			return jsonResponse(200, `{"ok": false, "error": "nope"}`, nil), nil
		},
			200, "'nope'", "控制面 HTTP 200: nope"},
		{"200 信封不是对象", func(*http.Request) (*http.Response, error) { return jsonResponse(200, `[1, 2]`, nil), nil },
			200, "[1, 2]", "控制面 HTTP 200: [1, 2]"},
		{"空响应体", func(*http.Request) (*http.Response, error) { return jsonResponse(200, ``, nil), nil }, 0, "'响应不是 JSON: /v1/runs/run-1'", ""},
		{"JSON 后面拖了东西", func(*http.Request) (*http.Response, error) {
			return jsonResponse(200, `{"ok": true, "data": {}} x`, nil), nil
		},
			0, "'响应不是 JSON: /v1/runs/run-1'", ""},
		{"不是 UTF-8", func(*http.Request) (*http.Response, error) {
			return &http.Response{StatusCode: 200, Header: http.Header{}, Body: io.NopCloser(strings.NewReader("{\"ok\": \"\xff\"}"))}, nil
		}, 0, "'响应不是 JSON: /v1/runs/run-1'", ""},
		{"500", func(*http.Request) (*http.Response, error) {
			return jsonResponse(500, `{"ok": false, "error": "boom"}`, nil), nil
		},
			500, "'boom'", "控制面 HTTP 500: boom"},
		{"连不上", func(*http.Request) (*http.Response, error) {
			return nil, &net.OpError{Op: "dial", Err: errors.New("refused")}
		}, 0, "'ConnectError: /v1/runs/run-1'", "控制面 HTTP 0: ConnectError: /v1/runs/run-1"},
		{"建连超时", func(*http.Request) (*http.Response, error) {
			return nil, &net.OpError{Op: "dial", Err: osDeadline}
		}, 0, "'ConnectTimeout: /v1/runs/run-1'", "控制面 HTTP 0: ConnectTimeout: /v1/runs/run-1"},
		{"等响应超时", func(*http.Request) (*http.Response, error) {
			return nil, &net.DNSError{Err: "i/o timeout", IsTimeout: true}
		}, 0, "'ReadTimeout: /v1/runs/run-1'", "控制面 HTTP 0: ReadTimeout: /v1/runs/run-1"},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			h := newControlHarness(t, c.handle)
			_, err := h.c.GetRun(ctx, "run-1")
			cerr := wantError(t, "get_run", "ControlError", err).(*ControlError)
			wantEqual(t, "status", cerr.Status, c.status)
			wantEqual(t, "error", pyRepr(cerr.Err), c.errIs)
			if c.text != "" {
				wantEqual(t, "str()", cerr.Error(), c.text)
			}
		})
	}
}

// osDeadline：模拟 sys.ETIMEDOUT（errKind 靠 net.Error.Timeout() 认超时）。
var osDeadline = timeoutErr{}

type timeoutErr struct{}

func (timeoutErr) Error() string   { return "i/o timeout" }
func (timeoutErr) Timeout() bool   { return true }
func (timeoutErr) Temporary() bool { return true }

func TestARejectionCarriesTheStatusAndTheErrorObject(t *testing.T) {
	h := newControlHarness(t, func(*http.Request) (*http.Response, error) {
		return jsonResponse(422, `{"ok": false, "error": {"message": "full_name must be owner/repo"}}`, nil), nil
	})
	_, err := h.c.GetRun(context.Background(), "run-1")
	cerr := wantError(t, "get_run", "ControlError", err).(*ControlError)
	wantEqual(t, "status", cerr.Status, 422)
	wantEqual(t, "error", cerr.Err, map[string]any{"message": "full_name must be owner/repo"})
	wantContains(t, "str()", cerr.Error(), "422")
	wantContains(t, "str()", cerr.Error(), "控制面 HTTP 422: {'message': 'full_name must be owner/repo'}")
	// 超长的 error 文本截到 300 字
	h = newControlHarness(t, func(*http.Request) (*http.Response, error) {
		return jsonResponse(400, `{"ok": false, "error": "`+strings.Repeat("长", 400)+`"}`, nil), nil
	})
	_, err = h.c.GetRun(context.Background(), "run-1")
	cerr = wantError(t, "get_run", "ControlError", err).(*ControlError)
	wantEqual(t, "截断后的长度", len([]rune(cerr.Error())), len([]rune("控制面 HTTP 400: "))+300)
}

func TestCreateRunNeedsTheThreeAnswerKeys(t *testing.T) {
	for _, body := range []string{
		`{"reason": null, "run": null}`,
		`{"created": true, "run": null}`,
		`{"created": true, "reason": null}`,
	} {
		h := newControlHarness(t, func(*http.Request) (*http.Response, error) { return okEnvelope(body), nil })
		_, _, _, _, err := h.c.CreateRun(context.Background(), "atomgit", testRepo, controlEvent, "w", "x", "")
		wantError(t, "create_run（"+body+"）", "KeyError", err)
	}
	// created 按真值判：字符串 "yes" / 1 都算新建，空串 / 0 / null 不算
	for _, c := range []struct {
		answer string
		want   bool
	}{
		{`{"created": "yes", "reason": null, "run": null}`, true},
		{`{"created": 1, "reason": null, "run": null}`, true},
		{`{"created": "", "reason": null, "run": null}`, false},
		{`{"created": 0, "reason": null, "run": null}`, false},
		{`{"created": null, "reason": "x", "run": null}`, false},
	} {
		h := newControlHarness(t, func(*http.Request) (*http.Response, error) { return okEnvelope(c.answer), nil })
		created, _, _, _, err := h.c.CreateRun(context.Background(), "atomgit", testRepo, controlEvent, "w", "x", "")
		wantNoError(t, "create_run", err)
		wantBool(t, "created = "+c.answer, created, c.want)
	}
}

func TestRedirectsAreNotFollowed(t *testing.T) {
	// 令牌不该跟着 3xx 送到别的地址去：3xx 原样当响应处理（多半不是 JSON → 当没拿到响应，交给引擎退避）
	calls := 0
	h := newControlHarness(t, func(*http.Request) (*http.Response, error) {
		calls++
		return &http.Response{StatusCode: 302, Header: http.Header{"Location": []string{"http://evil.invalid/v1/runs"}}, Body: io.NopCloser(strings.NewReader(""))}, nil
	})
	_, err := h.c.GetRun(context.Background(), "run-1")
	cerr := wantError(t, "get_run", "ControlError", err).(*ControlError)
	wantEqual(t, "status", cerr.Status, 0)
	wantEqual(t, "只发了一次", calls, 1)
	wantEqual(t, "地址", h.seen[0].URL.Host, "control.invalid")
}

func TestBaseURLTrailingSlashIsTrimmed(t *testing.T) {
	c := NewControlClient(controlBase+"/", controlToken, time.Second)
	defer c.Close()
	wantEqual(t, "base", c.base, controlBase)
}

func TestMarshalBodyMatchesHttpxJSON(t *testing.T) {
	// 紧凑、键排序（Go 的 map 序列化按键排序；httpx 按插入序——对面解析后无差别）、不转义 < > &
	b, err := marshalBody(map[string]any{"b": 1, "a": "<x>&", "c": map[string]any{"d": "中文"}})
	wantNoError(t, "marshalBody", err)
	wantEqual(t, "JSON", string(b), `{"a":"<x>&","b":1,"c":{"d":"中文"}}`)
	var v any
	if err := json.Unmarshal(b, &v); err != nil {
		t.Fatalf("自己发出去的 JSON 自己解不开: %v", err)
	}
}

func TestRequestCreationErrorsBecomeControlErrorZero(t *testing.T) {
	// 基址坏了拼不出请求：不是 panic，是 ControlError(0)（类名同建连失败）
	h := newControlHarness(t, func(*http.Request) (*http.Response, error) { return okEnvelope(`{}`), nil })
	h.c.base = "http://[::1"
	_, err := h.c.GetRun(context.Background(), "run-1")
	cerr := wantError(t, "get_run", "ControlError", err).(*ControlError)
	wantEqual(t, "status", cerr.Status, 0)
	wantEqual(t, "error", pyText(cerr.Err), "ConnectError: /v1/runs/run-1")
	// run 编号里的换行会被转义，照样发得出去
	h = newControlHarness(t, func(*http.Request) (*http.Response, error) { return okEnvelope(`{}`), nil })
	_, err = h.c.GetRun(context.Background(), "a\nb")
	wantNoError(t, "get_run", err)
	wantEqual(t, "转义后的地址", h.seen[0].URL.RequestURI(), "/v1/runs/a%0Ab")
	// 被取消的请求：类名 Canceled
	h = newControlHarness(t, func(*http.Request) (*http.Response, error) { return nil, context.Canceled })
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	_, err = h.c.GetRun(ctx, "run-1")
	cerr = wantError(t, "get_run", "ControlError", err).(*ControlError)
	wantEqual(t, "status", cerr.Status, 0)
	wantEqual(t, "error", pyText(cerr.Err), "Canceled: /v1/runs/run-1")
	if errors.Is(err, context.Canceled) {
		t.Fatal("ControlError 不该包住 context.Canceled（引擎靠错误类型分类，不看原因）")
	}
}
