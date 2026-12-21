package ingress

import (
	"encoding/hex"
	"encoding/json"
	"errors"
	"math"
	"math/big"
	"net/http/httptest"
	"strings"
	"testing"
)

// 文本这一组的真值同 pyvals_test.go 开头的说明（testdata/text_truth.json）。

func TestTextTruthDecodeReplace(t *testing.T) {
	for i, row := range truthRows(t, textTruth(t), "decode_replace", 50) {
		m := rowMap(t, row)
		in := rowStr(t, m, "in")
		b, err := hex.DecodeString(in)
		if err != nil {
			t.Fatalf("decode_replace[%d]: %s 不是十六进制", i, in)
		}
		want := rowStr(t, m, "out")
		if got := pyUTF8Replace(b); got != want {
			t.Errorf("decode_replace[%d] %s: Go %s，Python %s", i, in, pyRepr(got), pyRepr(want))
		}
	}
}

// 查询串：Starlette 的 request.query_params（parse_qsl + unquote_plus）。原始查询串的每个字节是一个 latin-1
// 码点，真值里按十六进制记。除了直接调 queryParam，再走一遍 /v1/deliveries?limit=… 看解码出来的值原样
// 进 422 的 input（或者能解析就 200）。
func TestTextTruthQuery(t *testing.T) {
	rt, _ := newTruthServer(t)
	for i, row := range truthRows(t, textTruth(t), "query", 80) {
		m := rowMap(t, row)
		rawBytes, err := hex.DecodeString(rowStr(t, m, "raw"))
		if err != nil {
			t.Fatalf("query[%d]: raw 不是十六进制", i)
		}
		raw, key := string(rawBytes), rowStr(t, m, "key")
		present, ok := m["present"].(bool)
		if !ok {
			t.Fatalf("query[%d]: present 不是布尔", i)
		}
		got, found := queryParam(raw, key)
		if found != present || present && got != m["value"] {
			t.Errorf("query[%d] %x key=%q: Go (%s, %v)，Python (%v, %v)", i, rawBytes, key, pyRepr(got), found,
				pyRepr(m["value"]), present)
		}

		// 查询串原样塞进 RawQuery（真服务器上 net/http 就是这么放的），不经 URL 解析——有的行里有空格
		if key != "limit" {
			continue // 这几行验的是别的键怎么解码，接口上只认 limit
		}
		req := httptest.NewRequest("GET", "/v1/deliveries", nil)
		req.URL.RawQuery = raw
		req.Header.Set("Authorization", "Bearer "+testToken)
		rec := httptest.NewRecorder()
		rt.handler.ServeHTTP(rec, req)
		body, err := decodeJSON(rec.Body.Bytes())
		if err != nil {
			t.Fatalf("query[%d] %x: 答复不是 JSON: %v", i, rawBytes, err)
		}
		resp := body.(map[string]any)
		n, okNum := pyParseInt(got)
		if !present || okNum && n.Cmp(big.NewInt(1)) >= 0 && n.Cmp(big.NewInt(500)) <= 0 {
			if rec.Code != 200 {
				t.Errorf("query[%d] %x: 状态 %d（要 200）；答复 %s", i, rawBytes, rec.Code, trunc(rec.Body.String(), 200))
			}
			continue
		}
		if rec.Code != 422 {
			t.Errorf("query[%d] %x: 状态 %d（要 422）；答复 %s", i, rawBytes, rec.Code, trunc(rec.Body.String(), 200))
			continue
		}
		d := resp["detail"].([]any)[0].(map[string]any)
		if d["input"] != got {
			t.Errorf("query[%d] %x: 422 的 input = %s，解码出来的值是 %s", i, rawBytes, pyRepr(d["input"].(string)), pyRepr(got))
		}
	}
}

func TestTextTruthStrip(t *testing.T) {
	for i, row := range truthRows(t, textTruth(t), "strip", 15) {
		m := rowMap(t, row)
		in, want := rowStr(t, m, "in"), rowStr(t, m, "out")
		if got := pyStrip(in); got != want {
			t.Errorf("strip[%d]: Go %s，Python %s", i, pyRepr(got), pyRepr(want))
		}
	}
}

func TestTextTruthIsspace(t *testing.T) {
	for i, row := range truthRows(t, textTruth(t), "isspace", 25) {
		m := rowMap(t, row)
		in, want := rowStr(t, m, "in"), m["out"].(bool)
		got := in != "" && strings.TrimFunc(in, isPySpace) == ""
		if got != want {
			t.Errorf("isspace[%d] %s: Go %v，Python %v", i, pyRepr(in), got, want)
		}
		// 单字符的裁定直接落在 isPySpace 上
		if pyLen(in) == 1 {
			if isPySpace(pyRunes(in)[0]) != want {
				t.Errorf("isPySpace(%s) 与 Python 的 isspace 不一致", pyRepr(in))
			}
		}
	}
}

// str.encode("utf-8")：孤立代理字符是 UnicodeEncodeError，位置按字符数计。
func TestEncodeUTF8(t *testing.T) {
	for _, s := range []string{"", "abc", "中文 😀 \x7f\x00", "\uFFFD", "\U0010FFFF"} {
		if err := encodeUTF8(s); err != nil {
			t.Errorf("encodeUTF8(%q) 报了 %v", s, err)
		}
	}
	for _, c := range []struct{ s, want string }{
		{"\xed\xa0\x80", "'utf-8' codec can't encode character '\\ud800' in position 0: surrogates not allowed"},
		{"a\xed\xa0\x80", "'utf-8' codec can't encode character '\\ud800' in position 1: surrogates not allowed"},
		{"中文\xed\xb0\x80", "'utf-8' codec can't encode character '\\udc00' in position 2: surrogates not allowed"},
		{"\xed\xbf\xbf", "'utf-8' codec can't encode character '\\udfff' in position 0: surrogates not allowed"},
		{"😀\xed\xbf\xbf", "'utf-8' codec can't encode character '\\udfff' in position 1: surrogates not allowed"},
	} {
		err := encodeUTF8(c.s)
		var ie *internalError
		if !errors.As(err, &ie) || ie.Kind != "UnicodeEncodeError" || ie.Msg != c.want {
			t.Errorf("encodeUTF8(%q) = %#v；要 UnicodeEncodeError: %s", c.s, err, c.want)
		}
	}
}

// 「一个字符」按 Python 的码点数：孤立代理算一个，不能按字节也不能按 Go 的 utf8.RuneCount。
func TestPyLenRunesString(t *testing.T) {
	for _, c := range []struct {
		s    string
		want int
	}{
		{"", 0}, {"abc", 3}, {"中文", 2}, {"😀", 1}, {"\xed\xa0\x80", 1}, {"a\xed\xa0\x80\xed\xbf\xbfb", 4},
		{"\xed\xa0\x80😀", 2},
	} {
		if got := pyLen(c.s); got != c.want {
			t.Errorf("len(%q) = %d，要 %d", c.s, got, c.want)
		}
		rs := pyRunes(c.s)
		if len(rs) != c.want || pyString(rs) != c.s {
			t.Errorf("pyRunes/pyString 往返不对: %q → %U → %q", c.s, rs, pyString(rs))
		}
	}
	if rs := pyRunes("a\xed\xa0\x80\xed\xbf\xbf"); rs[1] != 0xd800 || rs[2] != 0xdfff {
		t.Errorf("孤立代理的码点不对: %U", rs)
	}
	if !isWTF8Surrogate("\xed\xa0\x80", 0) || isWTF8Surrogate("\xed\x9f\xbf", 0) || isWTF8Surrogate("\xed\xa0", 0) {
		t.Error("isWTF8Surrogate 不对")
	}
	// latin-1：原始查询串的字节 → 码点
	if got := latin1String("a\xc3\xa9\xff"); got != "a\u00c3\u00a9\u00ff" || pyLen(got) != 4 {
		t.Errorf("latin1String 不对: %q", got)
	}
}

// json.dumps：转义、浮点写法、NaN 报错、结构体的字段序与 omitempty、嵌入字段拒绝。
func TestPyDumps(t *testing.T) {
	cases := []struct {
		v    any
		want string
	}{
		{map[string]any{"b": json.Number("1"), "a": "x", "c": nil}, `{"a":"x","b":1,"c":null}`},
		{newOD("z", 1.5, "a", nil), `{"z":1.5,"a":null}`},
		{newOD("k", "v").Set("k", "w"), `{"k":"w"}`},
		{[]any{json.Number("1"), true, "s"}, `[1,true,"s"]`},
		{[]any{}, `[]`}, {[]int(nil), `null`}, {(*od)(nil), `null`}, {nil, `null`},
		// 0x7F 原样输出：ensure_ascii=False 只转义 0x20 以下的控制字符（\u007f 是 ensure_ascii=True 的写法）
		{"a\"b\\c\n\b\f\r\t\x00\x1f\x1b\x7f é 😀 \xed\xa0\x80", "\"a\\\"b\\\\c\\n\\b\\f\\r\\t\\u0000\\u001f\\u001b\x7f é 😀 \xed\xa0\x80\""},
		{"</script>&", "\"</script>&\""},
		{0.1, "0.1"}, {1e16, "1e+16"}, {100.0, "100.0"}, {1e-7, "1e-07"}, {math.Copysign(0, -1), "-0.0"}, {float32(1.5), "1.5"},
		{json.Number("1E5"), "100000.0"}, {json.Number("-0"), "0"}, {json.Number("12"), "12"}, {json.Number("1.0"), "1.0"},
		{json.RawMessage(` {"x": 1} `), ` {"x": 1} `},
		{int64(-5), "-5"}, {uint8(200), "200"},
		{struct {
			A int    `json:"a"`
			B string `json:"b,omitempty"`
			C []int  `json:"c"`
			D bool   `json:"d,omitempty"`
			E *int   `json:"e,omitempty"`
			F int    `json:"-"`
			g int
		}{1, "", []int{}, false, nil, 0, 0}, `{"a":1,"c":[]}`},
		{struct {
			X int `json:"x"`
		}{3}, `{"x":3}`},
	}
	for _, c := range cases {
		got, err := pyDumps(c.v)
		if err != nil || got != c.want {
			t.Errorf("json.dumps(%#v) = %q, %v；要 %q", c.v, got, err, c.want)
		}
	}
	// 默认分隔符（账本里存原文用的那个）
	got, err := pyDumpsSeps(newOD("a", json.Number("1"), "b", "x y"), spacedJSON)
	if err != nil || got != `{"a": 1, "b": "x y"}` {
		t.Errorf("json.dumps 默认分隔符 = %q, %v", got, err)
	}
	// NaN / Inf：ValueError，文案带 Python 的 repr
	for _, c := range []struct {
		v    any
		want string
	}{
		{math.NaN(), "Out of range float values are not JSON compliant: nan"},
		{math.Inf(1), "Out of range float values are not JSON compliant: inf"},
		{math.Inf(-1), "Out of range float values are not JSON compliant: -inf"},
		{json.Number("1e400"), "Out of range float values are not JSON compliant: inf"},
		{json.Number("-1e400"), "Out of range float values are not JSON compliant: -inf"},
	} {
		_, err := pyDumps(c.v)
		var ie *internalError
		if !errors.As(err, &ie) || ie.Kind != "ValueError" || ie.Msg != c.want {
			t.Errorf("json.dumps(%v) 抛 %#v；要 ValueError: %s", c.v, err, c.want)
		}
	}
	// 嵌入字段键序说不清：拒绝
	type Embedded struct {
		Name string
	}
	_, err = pyDumps(struct{ Embedded }{Embedded{"x"}})
	if err == nil || !strings.Contains(err.Error(), "嵌入字段") {
		t.Errorf("嵌入字段应报错，得到 %v", err)
	}
	_, err = pyDumps(map[int]string{1: "x"})
	if err == nil {
		t.Error("非字符串键应报错")
	}
	_, err = pyDumps(make(chan int))
	if err == nil {
		t.Error("chan 应报错")
	}
}
