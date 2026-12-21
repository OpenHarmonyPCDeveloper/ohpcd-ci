package ingress

import (
	"encoding/json"
	"errors"
	"math"
	"math/big"
	"net/http/httptest"
	"net/url"
	"os"
	"path/filepath"
	"strings"
	"testing"
)

// 这一组是「模拟 Python 语义的小函数」的独立证据：期望值不是照着 Go 的实现写的，是真解释器（CPython 3.12.3）
// 跑出来的——真值文件是 Go 模块自己的固定回归基线：
//   - testdata/text_truth.json：录 repr(float)、
//     str.splitlines()、bytes.decode("utf-8", "replace")、repr(str)、str.strip()、str.isspace()、
//     Starlette 解查询串、int()；
//   - testdata/int_truth.json：pydantic 的 int 字段（FastAPI 的 Query 校验用的那一个）对字符串的裁定。
//
// 真值文件要用包内的 decodeJSON 读：里面有孤立代理字符（"\ud800"），encoding/json 会把它换成 U+FFFD。

func textTruth(t *testing.T) map[string]any {
	t.Helper()
	raw, err := os.ReadFile(filepath.Join(testdataDir, "text_truth.json"))
	if err != nil {
		t.Fatalf("读真值: %v", err)
	}
	v, err := decodeJSON(raw)
	if err != nil {
		t.Fatalf("text_truth.json 不是合法 JSON: %v", err)
	}
	m, ok := v.(map[string]any)
	if !ok {
		t.Fatal("text_truth.json 顶层不是对象")
	}
	if m["python"] != "3.12.3" || m["starlette"] != "1.10.0" {
		t.Fatalf("text_truth.json 记的是 Python %v / starlette %v，正式的真值是 3.12.3 / 1.10.0 上录的：换了版本录的要先核对这一组的规矩有没有变",
			m["python"], m["starlette"])
	}
	return m
}

func truthRows(t *testing.T, m map[string]any, section string, min int) []any {
	t.Helper()
	rows, ok := m[section].([]any)
	if !ok || len(rows) < min {
		t.Fatalf("真值 %s 段只有 %d 条（至少 %d）", section, len(rows), min)
	}
	return rows
}

func rowMap(t *testing.T, row any) map[string]any {
	t.Helper()
	m, ok := row.(map[string]any)
	if !ok {
		t.Fatalf("真值的一行不是对象: %#v", row)
	}
	return m
}

func rowStr(t *testing.T, m map[string]any, key string) string {
	t.Helper()
	s, ok := m[key].(string)
	if !ok {
		t.Fatalf("真值里的 %q 不是字符串: %#v", key, m[key])
	}
	return s
}

func TestTextTruthFloatRepr(t *testing.T) {
	for i, row := range truthRows(t, textTruth(t), "float_repr", 40) {
		m := rowMap(t, row)
		lit, want := rowStr(t, m, "in"), rowStr(t, m, "out")
		if got := pyFloatRepr(pyParseFloat(lit)); got != want {
			t.Errorf("float_repr[%d] %s: Go %q，Python %q", i, lit, got, want)
		}
		// json.loads 出来的浮点，str() 也是这个
		if got := pyNumberStr(lit); got != want {
			t.Errorf("str(json.loads(%s)): Go %q，Python %q", lit, got, want)
		}
	}
}

func TestTextTruthSplitlines(t *testing.T) {
	for i, row := range truthRows(t, textTruth(t), "splitlines", 40) {
		m := rowMap(t, row)
		in := rowStr(t, m, "in")
		want, ok := m["out"].([]any)
		if !ok {
			t.Fatalf("splitlines[%d]: out 不是数组", i)
		}
		got := splitLines(in)
		if len(got) != len(want) {
			t.Errorf("splitlines[%d] %q: Go %d 行 %q，Python %d 行 %q", i, in, len(got), got, len(want), want)
			continue
		}
		for j := range want {
			if got[j] != want[j].(string) {
				t.Errorf("splitlines[%d] %q 第 %d 行: Go %q，Python %q", i, in, j, got[j], want[j])
			}
		}
	}
}

func TestTextTruthRepr(t *testing.T) {
	for i, row := range truthRows(t, textTruth(t), "repr", 50) {
		m := rowMap(t, row)
		in, want := rowStr(t, m, "in"), rowStr(t, m, "out")
		if got := pyRepr(in); got != want {
			t.Errorf("repr[%d]: Go %s，Python %s", i, got, want)
		}
	}
}

// int()：输入是 JSON 文本（解析出来的类型才是接入层手里拿到的类型）。Python 的整数是任意精度的，
// 超出 int64 的 Go 装不下、提前报 OverflowError——这是已知近似，只在这里放行。
func TestTextTruthInt(t *testing.T) {
	for i, row := range truthRows(t, textTruth(t), "int", 100) {
		m := rowMap(t, row)
		in := rowStr(t, m, "in")
		v, err := decodeJSON([]byte(in))
		if err != nil {
			t.Fatalf("int[%d]: %s 不是合法 JSON: %v", i, trunc(in, 40), err)
		}
		got, err := pyInt(v)
		if want, has := m["ok"]; has {
			wantText := want.(json.Number).String()
			if err != nil {
				var ie *internalError
				n, _ := new(big.Int).SetString(wantText, 10)
				if errors.As(err, &ie) && ie.Kind == "OverflowError" && n != nil && !n.IsInt64() {
					continue
				}
				t.Errorf("int[%d] %s: Go 报错 %v，Python 给 %s", i, trunc(in, 40), err, wantText)
				continue
			}
			if big.NewInt(got).String() != wantText {
				t.Errorf("int[%d] %s: Go %d，Python %s", i, trunc(in, 40), got, wantText)
			}
			continue
		}
		wantType, wantMsg := rowStr(t, m, "type"), rowStr(t, m, "msg")
		if err == nil {
			t.Errorf("int[%d] %s: Go 给 %d，Python 抛 %s: %s", i, trunc(in, 40), got, wantType, wantMsg)
			continue
		}
		switch wantType {
		case "ValueError":
			var ve *ValueError
			if !errors.As(err, &ve) || ve.Msg != wantMsg {
				t.Errorf("int[%d] %s: Go 抛 %#v，Python 抛 %s: %s", i, trunc(in, 40), err, wantType, wantMsg)
			}
		case "TypeError", "OverflowError":
			// Python 里这两类不在 RETRYABLE 里，引擎按「没预料的错」记；Go 用 internalError 带着类名
			var ie *internalError
			if !errors.As(err, &ie) || ie.Kind != wantType || ie.Msg != wantMsg {
				t.Errorf("int[%d] %s: Go 抛 %#v，Python 抛 %s: %s", i, trunc(in, 40), err, wantType, wantMsg)
			}
		default:
			t.Fatalf("int[%d]: 真值里没有过的异常类 %s", i, wantType)
		}
	}
}

// int_truth.json：pydantic 的 int 字段对字符串的裁定。两处用到的行为都过一遍：
// 直接调 pyParseInt，以及走一遍 /v1/deliveries?limit=… 看 FastAPI 那个 422 的形状。
func TestIntTruth(t *testing.T) {
	raw, err := os.ReadFile(filepath.Join(testdataDir, "int_truth.json"))
	if err != nil {
		t.Fatalf("读真值: %v", err)
	}
	v, err := decodeJSON(raw)
	if err != nil {
		t.Fatalf("int_truth.json 不是合法 JSON: %v", err)
	}
	rows, ok := v.([]any)
	if !ok || len(rows) < 120 { // 录的时候是 125 条
		t.Fatalf("int_truth.json 不是 120 条以上的数组")
	}
	rt, _ := newTruthServer(t)
	for i, row := range rows {
		m := rowMap(t, row)
		in := rowStr(t, m, "in")
		okWant, hasOK := m["ok"]
		n, got := pyParseInt(in)
		if hasOK {
			if !got || n.String() != okWant.(json.Number).String() {
				t.Errorf("int_truth[%d] %q: pyParseInt 给 (%v, %v)，pydantic 给 %s", i, in, n, got, okWant)
			}
		} else if m["type"] == "int_parsing" {
			if got {
				t.Errorf("int_truth[%d] %q: pyParseInt 给 %v，pydantic 判解析不了", i, in, n)
			}
		} else if !got || n.Cmp(big.NewInt(1)) >= 0 && n.Cmp(big.NewInt(500)) <= 0 {
			// greater_than_equal / less_than_equal：解析得出来，只是越界
			t.Errorf("int_truth[%d] %q: pyParseInt 给 (%v, %v)，pydantic 判 %s", i, in, n, got, m["type"])
		}

		req := httptest.NewRequest("GET", "/v1/deliveries?limit="+url.QueryEscape(in), nil)
		req.Header.Set("Authorization", "Bearer "+testToken)
		rec := httptest.NewRecorder()
		rt.handler.ServeHTTP(rec, req)
		body, err := decodeJSON(rec.Body.Bytes())
		if err != nil {
			t.Fatalf("int_truth[%d] %q: 答复不是 JSON: %v", i, in, err)
		}
		resp, ok := body.(map[string]any)
		if !ok {
			t.Fatalf("int_truth[%d] %q: 答复不是对象", i, in)
		}
		if hasOK {
			if rec.Code != 200 {
				t.Errorf("int_truth[%d] %q: 状态 %d（Python 200）；答复 %s", i, in, rec.Code, trunc(rec.Body.String(), 200))
			}
			if items, ok := resp["items"].([]any); !ok || len(items) != 0 {
				t.Errorf("int_truth[%d] %q: 账本是空的，items 应为 []，得到 %v", i, in, resp["items"])
			}
			continue
		}
		if rec.Code != 422 {
			t.Errorf("int_truth[%d] %q: 状态 %d（Python 422）；答复 %s", i, in, rec.Code, trunc(rec.Body.String(), 200))
			continue
		}
		detail, ok := resp["detail"].([]any)
		if !ok || len(detail) != 1 {
			t.Errorf("int_truth[%d] %q: detail 应是一条，得到 %v", i, in, resp["detail"])
			continue
		}
		d := detail[0].(map[string]any)
		if d["type"] != m["type"] || d["msg"] != m["msg"] || d["input"] != in {
			t.Errorf("int_truth[%d] %q: detail = %v，Python {%s %s input=%q}", i, in, d, m["type"], m["msg"], in)
		}
		if want, _ := pyDumps(m["ctx"]); want != "null" {
			got, _ := pyDumps(d["ctx"])
			if got != want {
				t.Errorf("int_truth[%d] %q: ctx = %s，Python %s", i, in, got, want)
			}
		} else if _, has := d["ctx"]; has {
			t.Errorf("int_truth[%d] %q: 不该有 ctx，得到 %v", i, in, d["ctx"])
		}
		if loc, _ := pyDumps(d["loc"]); loc != `["query","limit"]` {
			t.Errorf("int_truth[%d] %q: loc = %s", i, in, loc)
		}
	}
}

// 真值里没有的那几类值（手写，期望值是 CPython 3.12 的行为）。
func TestPyVals(t *testing.T) {
	// truthy / or：None、False、0、0.0、""、[]、{} 是假
	for _, v := range []any{nil, false, json.Number("0"), json.Number("0.0"), json.Number("-0"), "", []any{}, map[string]any{}} {
		if truthy(v) {
			t.Errorf("truthy(%#v) 应为假", v)
		}
		if or(v, "fallback") != "fallback" {
			t.Errorf("%#v or 'fallback' 应为 'fallback'", v)
		}
	}
	for _, v := range []any{true, json.Number("-1"), json.Number("0.5"), json.Number("nan"), "0", " ", []any{nil}, map[string]any{"a": nil}} {
		if !truthy(v) {
			t.Errorf("truthy(%#v) 应为真", v)
		}
		if _, isList := v.([]any); !isList { // 容器不能拿 == 比
			if _, isMap := v.(map[string]any); !isMap && or(v, "fallback") != v {
				t.Errorf("%#v or 'fallback' 应为原值", v)
			}
		}
	}
	// obj / list：不是对象 / 数组就当空的
	if got := obj([]any{"x"}); len(got) != 0 || len(obj(nil)) != 0 || obj(map[string]any{"a": json.Number("1")})["a"] != json.Number("1") {
		t.Errorf("obj 不对: %v", got)
	}
	if got := list(map[string]any{}); got != nil || len(list([]any{json.Number("1")})) != 1 {
		t.Errorf("list 不对: %v", got)
	}

	// type(x).__name__
	cases := []struct {
		v    any
		want string
	}{
		{nil, "NoneType"}, {true, "bool"}, {"s", "str"}, {json.Number("1"), "int"}, {json.Number("-0"), "int"},
		{json.Number("1.0"), "float"}, {json.Number("1e5"), "float"}, {json.Number("1E+5"), "float"},
		{3.5, "float"}, {int64(3), "int"}, {[]any{}, "list"}, {map[string]any{}, "dict"},
	}
	for _, c := range cases {
		if got := pyTypeName(c.v); got != c.want {
			t.Errorf("type(%#v).__name__ = %s，要 %s", c.v, got, c.want)
		}
	}

	// str()
	strs := []struct {
		v    any
		want string
	}{
		{nil, "None"}, {true, "True"}, {false, "False"}, {"x", "x"}, {json.Number("-0"), "0"},
		{json.Number("42"), "42"}, {json.Number("1E5"), "100000.0"}, {json.Number("0.1"), "0.1"},
		{json.Number("1e16"), "1e+16"}, {3.0, "3.0"}, {int64(-7), "-7"},
	}
	for _, c := range strs {
		if got := pyStr(c.v); got != c.want {
			t.Errorf("str(%#v) = %q，要 %q", c.v, got, c.want)
		}
	}

	// ==：数字按数值比（301 == 301.0），别的按类型和值；容器逐项比（里面 1 和 1.0 Python 算相等、这里算不等，
	// 只影响载荷字段被换成离谱类型的场合——不能像 == 那样对容器直接比，那会 panic）
	if !pyEq(json.Number("301"), json.Number("301.0")) || pyEq(json.Number("301"), json.Number("302")) ||
		pyEq(json.Number("1"), "1") || !pyEq("a", "a") || pyEq("a", "b") || !pyEq(nil, nil) || pyEq(nil, false) ||
		pyEq([]any{}, map[string]any{}) || pyEq([]any{json.Number("1")}, "x") || pyEq(map[string]any{"a": "b"}, []any{}) ||
		!pyEq([]any{json.Number("1"), "s"}, []any{json.Number("1"), "s"}) ||
		!pyEq(map[string]any{"a": json.Number("1"), "b": nil}, map[string]any{"b": nil, "a": json.Number("1")}) ||
		pyEq([]any{json.Number("1")}, []any{json.Number("2")}) {
		t.Error("pyEq 有一处不对")
	}

	// 按字符截断（下标按 Python 的码点数，孤立代理算一个）
	for _, c := range []struct{ s, want string }{
		{"abcdef", "ab"}, {"ab", "ab"}, {"", ""}, {"中文中文", "中文"},
		{"\U0001F600\U0001F600\U0001F600", "\U0001F600\U0001F600"},
		{"a\xed\xa0\x80b\xed\xa0\x80", "a\xed\xa0\x80"}, {"\xed\xa0\x80\xed\xa0\x80", "\xed\xa0\x80\xed\xa0\x80"},
	} {
		if got := trunc(c.s, 2); got != c.want {
			t.Errorf("trunc(%q, 2) = %q，要 %q", c.s, got, c.want)
		}
	}
	// 已知近似：Python [1] == [1.0]，这里不等
	if pyEq([]any{json.Number("1")}, []any{json.Number("1.0")}) {
		t.Error("容器里的 1 与 1.0：这里的近似是不等")
	}

	// 小库里的值 → *int64 / *string
	if asInt64(nil) != nil || *asInt64(int64(5)) != 5 || *asInt64(json.Number("5")) != 5 || *asInt64("5") != 5 ||
		*asInt64(5.9) != 5 || asInt64("x") != nil || asInt64([]any{}) != nil {
		t.Error("asInt64 有一处不对")
	}
	if asString(nil) != nil || *asString("a") != "a" || *asString([]byte("b")) != "b" || *asString(int64(3)) != "3" {
		t.Error("asString 有一处不对")
	}
}

// int() 对浮点：向零截断；±inf 是 OverflowError、nan 是 ValueError；量程按 int64。
func TestPyIntFloats(t *testing.T) {
	for _, c := range []struct {
		f    float64
		want int64
	}{
		{-2.5, -2}, {1.9, 1}, {2.9, 2}, {-1e18, -1000000000000000000}, {1e18, 1000000000000000000},
		{-9223372036854775808.0, -9223372036854775808}, {0.9, 0},
	} {
		got, err := pyInt(c.f)
		if err != nil || got != c.want {
			t.Errorf("int(%v) = %d, %v；要 %d", c.f, got, err, c.want)
		}
	}
	for _, f := range []float64{9223372036854775808.0, -9223372040000000000.0, 1e19} {
		_, err := pyInt(f)
		var ie *internalError
		if !errors.As(err, &ie) || ie.Kind != "OverflowError" || ie.Msg != "Python int too large to convert to SQLite INTEGER" {
			t.Errorf("int(%v) 抛 %#v；要 OverflowError: Python int too large to convert to SQLite INTEGER", f, err)
		}
	}
	for _, f := range []float64{math.Inf(1), math.Inf(-1)} {
		_, err := pyInt(f)
		var ie *internalError
		if !errors.As(err, &ie) || ie.Kind != "OverflowError" || ie.Msg != "cannot convert float infinity to integer" {
			t.Errorf("int(%v) 抛 %#v；要 OverflowError: cannot convert float infinity to integer", f, err)
		}
	}
	_, err := pyInt(math.NaN())
	var ve *ValueError
	if !errors.As(err, &ve) || ve.Msg != "cannot convert float NaN to integer" {
		t.Errorf("int(nan) 抛 %#v；要 ValueError: cannot convert float NaN to integer", err)
	}
	// json 里的字面量走的是同一条路
	for in, want := range map[string]string{
		"-2.5": "-2", "9007199254740993.0": "9007199254740992", "9223372036854775807": "9223372036854775807", "-0": "0",
		"2.0e0": "2", "5e-324": "0",
	} {
		v, _ := decodeJSON([]byte(in))
		got, err := pyInt(v)
		if err != nil || big.NewInt(got).String() != want {
			t.Errorf("int(json %s) = %d, %v；要 %s", in, got, err, want)
		}
	}
	// 已知近似：1e19 在 Python 里是整数 10000000000000000000，int64 装不下
	v, _ := decodeJSON([]byte("1e19"))
	_, err = pyInt(v)
	var ie *internalError
	if !errors.As(err, &ie) || ie.Kind != "OverflowError" {
		t.Errorf("int(json 1e19) = %v；要 OverflowError（超出 int64 的近似）", err)
	}
}

// int() 的错就是 Python 抛的那一个：ValueError 可重试，TypeError / OverflowError 是「没预料的错」。
func TestPyIntErrorKinds(t *testing.T) {
	for _, v := range []any{nil, []any{json.Number("1")}, map[string]any{}} {
		_, err := pyInt(v)
		var ie *internalError
		want := "int() argument must be a string, a bytes-like object or a real number, not '" + pyTypeName(v) + "'"
		if !errors.As(err, &ie) || ie.Kind != "TypeError" || ie.Msg != want {
			t.Errorf("int(%#v) 抛 %#v；要 TypeError: %s", v, err, want)
		}
		if retryable(err) {
			t.Errorf("int(%#v) 的 TypeError 不该可重试", v)
		}
		if got, want := internalReason(err), "internal_error: TypeError: "+want; got != want {
			t.Errorf("原因串 %q，要 %q", got, want)
		}
	}
	for _, s := range []string{"", "abc", "1.5", " 2x "} {
		_, err := pyInt(s)
		var ve *ValueError
		want := "invalid literal for int() with base 10: " + pyRepr(s)
		if !errors.As(err, &ve) || ve.Msg != want || !retryable(err) {
			t.Errorf("int(%q) 抛 %#v（可重试 %v）；要 ValueError: %s", s, err, retryable(err), want)
		}
	}
	// repr 截到 200 个字符
	_, err := pyInt(strings.Repeat("x", 1000))
	want := "invalid literal for int() with base 10: '" + strings.Repeat("x", 199)
	var ve *ValueError
	if !errors.As(err, &ve) || ve.Msg != want {
		t.Errorf("长串的文案长度 %d，要 %d", len(err.Error()), len(want))
	}
	// 引擎里三处 int() 直接把这个错抛上去
	h := newHarness(t, nil)
	_, err = h.engine.knownHead(SourceAtomGit, map[string]any{"object_attributes": map[string]any{"iid": []any{json.Number("1")}}, "repository": map[string]any{"path_with_namespace": "a/b"}})
	var ie *internalError
	if !errors.As(err, &ie) || ie.Kind != "TypeError" {
		t.Errorf("knownHead 对 iid 是数组应抛 TypeError，得到 %#v", err)
	}
}

// 容器的 repr：键排序、嵌套（那边是插入序，只影响可读性）。
func TestPyReprContainers(t *testing.T) {
	if got, want := pyRepr(map[string]any{"b": json.Number("1"), "a": "x"}), `{'a': 'x', 'b': 1}`; got != want {
		t.Errorf("repr = %s，要 %s", got, want)
	}
	if got, want := pyRepr([]any{nil, true, "it's", []any{}}), `[None, True, "it's", []]`; got != want {
		t.Errorf("repr = %s，要 %s", got, want)
	}
	if got, want := pyRepr(map[string]any{"message": "控制面 HTTP 502"}), `{'message': '控制面 HTTP 502'}`; got != want {
		t.Errorf("repr = %s，要 %s", got, want)
	}
}
