package ingress

import (
	"bytes"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
)

// 深嵌套的请求体在各条路由上分成几段（经 uvicorn + 真应用实测）：
//
//	路由            层数         Python 的答复
//	/v1/dispatch    ≤ 973        422（校验错误，input 原样回显）
//	/v1/dispatch    974 – 9991   500（回显 input 时 FastAPI 的 jsonable_encoder 撞上解释器的递归上限）
//	/v1/dispatch    ≥ 9992       400 There was an error parsing the body（json.loads 报 RecursionError）
//	/webhook/{源}   ≤ 9992       200
//	/webhook/{源}   ≥ 9993       500（处理函数里的 json.loads 报 RecursionError，没人接）
//
// 真值表里只有 9997 / 9998 两档；这几条边界是另外量的，写在这里钉住。
func TestDeepBodyBands(t *testing.T) {
	rt, _ := newTruthServer(t)
	if len(rt.cfg.Secrets) == 0 {
		t.Fatal("夹具里没有 webhook 密钥")
	}
	deep := func(open, close string, n int) []byte {
		return []byte(strings.Repeat(open, n) + "null" + strings.Repeat(close, n))
	}
	internal := http.StatusInternalServerError
	for _, c := range []struct {
		route  string
		depth  int
		status int
		body   string // 响应体开头
	}{
		{"/v1/dispatch", 3, http.StatusUnprocessableEntity, `{"detail":[{"type":"model_attributes_type"`},
		{"/v1/dispatch", 973, http.StatusUnprocessableEntity, `{"detail":[{"type":"model_attributes_type"`},
		{"/v1/dispatch", 974, internal, "Internal Server Error"},
		{"/v1/dispatch", 5000, internal, "Internal Server Error"},
		{"/v1/dispatch", 9991, internal, "Internal Server Error"},
		{"/v1/dispatch", 9992, http.StatusBadRequest, `{"detail":"There was an error parsing the body"}`},
		{"/v1/dispatch", 9997, http.StatusBadRequest, `{"detail":"There was an error parsing the body"}`},
		// 对象嵌套与数组嵌套的分界相同
		{"/v1/dispatch", -974, internal, "Internal Server Error"}, // 负数 = 对象嵌套
		{"/v1/dispatch", -975, internal, "Internal Server Error"},
		{"/v1/dispatch", -973, http.StatusUnprocessableEntity, `{"detail":[{"type":"missing"`},
		{"/webhook/atomgit", 9992, http.StatusOK, `{"status":"accepted"`},
		{"/webhook/atomgit", 9993, internal, "Internal Server Error"},
	} {
		n, open, close := c.depth, "[", "]"
		if n < 0 {
			n, open, close = -n, `{"a":`, "}"
		}
		var body []byte
		if c.route == "/webhook/atomgit" {
			body = deep("[", "]", n)
		} else {
			body = deep(open, close, n)
		}
		req := httptest.NewRequest(http.MethodPost, c.route, bytes.NewReader(body))
		req.Header.Set("Content-Type", "application/json")
		if c.route == "/webhook/atomgit" {
			req.Header.Set("X-GitCode-Token", rt.cfg.Secrets[0])
		} else {
			req.Header.Set("Authorization", "Bearer "+rt.cfg.ControlToken)
		}
		rec := httptest.NewRecorder()
		rt.handler.ServeHTTP(rec, req)
		if rec.Code != c.status {
			t.Errorf("%s 深度 %d：status = %d（Python %d）；响应体 %s", c.route, c.depth, rec.Code, c.status, trunc(rec.Body.String(), 120))
		}
		if !strings.HasPrefix(rec.Body.String(), c.body) {
			t.Errorf("%s 深度 %d：响应体开头 = %s（Python %s）", c.route, c.depth, trunc(rec.Body.String(), 120), c.body)
		}
		wantType := "application/json"
		if c.status == internal {
			wantType = "text/plain; charset=utf-8"
		}
		if got := rec.Header().Get("Content-Type"); got != wantType {
			t.Errorf("%s 深度 %d：Content-Type = %q（Python %q）", c.route, c.depth, got, wantType)
		}
	}
}

// nestingDepth：容器嵌套的最深层数。
func TestNestingDepth(t *testing.T) {
	od1 := newOD("a", []any{[]any{"x"}})
	for _, c := range []struct {
		v    any
		want int
	}{
		{nil, 0}, {"x", 0}, {true, 0}, {[]any{}, 1}, {[]any{[]any{}}, 2},
		{newOD(), 1}, {od1, 3}, {map[string]any{"a": []any{1}}, 2},
	} {
		if got := nestingDepth(c.v); got != c.want {
			t.Errorf("nestingDepth(%v) = %d，要 %d", c.v, got, c.want)
		}
	}
}
