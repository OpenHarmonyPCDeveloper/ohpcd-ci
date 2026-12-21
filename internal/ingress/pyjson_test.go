package ingress

import (
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"math/rand"
	"strconv"
	"strings"
	"testing"
	"unicode/utf8"
)

// JSON 解析器对照两路参照：
//   - 真值表：部署环境里 Python 版对同一批请求体的答复——那边收下的这里必须收下，那边拒的位置和文案必须一样；
//   - Go 标准库：标准库认的这里必须认、值必须一样（数字原文、空白、转义……两边对 JSON 的理解不能有偏差）。
//
// Python 版的递归上限随解释器变（部署环境里九千多层），深嵌套用例只要求两边都拒。
// 标准库与 Python 有两处规矩本来就不同，差分不比：坏字节（标准库换成 U+FFFD 照收，Python 报错）、
// 代理码点（\ud800 这种转义或原始字节里的代理编码，Python 留在字符串里，标准库换成 U+FFFD）。

func TestPyJSONWebhookTruth(t *testing.T) {
	n := 0
	for _, c := range loadTruth(t) {
		if c.Path != "/webhook/atomgit" || c.Method != "POST" || c.Content == "" {
			continue
		}
		n++
		t.Run(c.Name, func(t *testing.T) {
			data := c.body()
			_, _, err := decodeJSONCheckedLimit(data, webhookBodyDepth) // 与处理函数里那次 json.loads 同一个上限
			if maxDepth(data) > webhookBodyDepth {
				if !errors.Is(err, errJSONTooDeep) {
					t.Fatalf("深嵌套应该拒（Python 是 RecursionError）: %v", err)
				}
				return
			}
			switch {
			case c.Status == 200:
				if err != nil {
					t.Fatalf("Python 收下了，这里拒了: %v", err)
				}
			case c.Status == 400 && c.detail() == "payload is not JSON":
				if err == nil || errors.Is(err, errJSONTooDeep) {
					t.Fatalf("Python 拒了（payload is not JSON），这里: %v", err)
				}
			default:
				// 403 / 413 / 500：Python 没走到解析，或走到了解释器的递归上限，这里不比结论
			}
		})
	}
	if n < 60 { // 真值表里是 64 条
		t.Fatalf("真值表里 webhook 请求体用例只有 %d 条，不对", n)
	}
}

func TestPyJSONDispatchTruth(t *testing.T) {
	n := 0
	for _, c := range loadTruth(t) {
		if c.Path != "/v1/dispatch" || c.Method != "POST" || c.Content == "" || !c.jsonContentType() {
			continue
		}
		n++
		t.Run(c.Name, func(t *testing.T) {
			data := c.body()
			_, lone, err := decodeJSONCheckedLimit(data, dispatchBodyDepth) // 与 FastAPI 读请求体那次 json.loads 同一个上限
			if maxDepth(data) > dispatchBodyDepth {
				if !errors.Is(err, errJSONTooDeep) {
					t.Fatalf("深嵌套应该拒（Python 是 RecursionError）: %v", err)
				}
				return
			}
			var je *pyJSONError
			switch {
			case c.Status == 422 && c.firstError(t)["type"] == "json_invalid":
				e := c.firstError(t)
				if !errors.As(err, &je) {
					t.Fatalf("Python 报了 JSON 语法错，这里: %v", err)
				}
				loc := e["loc"].([]any)
				ctx := e["ctx"].(map[string]any)
				if je.Pos != int(loc[1].(float64)) || je.Msg != ctx["error"] {
					t.Fatalf("语法错不一致: 这里 pos=%d msg=%q；Python pos=%v msg=%q", je.Pos, je.Msg, loc[1], ctx["error"])
				}
			case c.Status == 400 && c.detail() == "There was an error parsing the body":
				if err == nil || errors.As(err, &je) {
					t.Fatalf("Python 在解析时抛了 JSONDecodeError 以外的错（编码 / 递归上限），这里: %v", err)
				}
			default:
				if err != nil {
					t.Fatalf("Python 解析成功，这里: %v", err)
				}
				wantLone := c.Status == 500 && strings.Contains(c.Name, "surrogate")
				if lone != wantLone {
					t.Fatalf("孤立代理字符: 这里 %v，Python 这条答复 %d", lone, c.Status)
				}
			}
		})
	}
	if n < 100 {
		t.Fatalf("真值表里 dispatch 的 JSON 请求体用例只有 %d 条，不对", n)
	}
}

// Python 的数字在 422 回显里的写法：整数原样、浮点按 repr。拿真值表里所有 string_type 的 input 核对。
func TestPyNumberStrAgainstPython(t *testing.T) {
	n := 0
	for _, c := range loadTruth(t) {
		if c.Status != 422 || c.Content == "" || !c.jsonContentType() {
			continue
		}
		var resp struct {
			Detail []struct {
				Type  string          `json:"type"`
				Loc   []any           `json:"loc"`
				Input json.RawMessage `json:"input"`
			} `json:"detail"`
		}
		if err := json.Unmarshal(c.Body, &resp); err != nil {
			t.Fatalf("%s: %v", c.Name, err)
		}
		v, err := decodeJSON(c.body())
		if err != nil {
			continue // 语法错的用例没有回显
		}
		for _, d := range resp.Detail {
			if d.Type != "string_type" {
				continue
			}
			cur := v
			for _, k := range d.Loc[1:] {
				m, ok := cur.(map[string]any)
				if !ok {
					break
				}
				cur = m[k.(string)]
			}
			num, ok := cur.(json.Number)
			if !ok {
				continue
			}
			n++
			if got := pyNumberStr(num.String()); got != string(d.Input) {
				t.Errorf("%s: %s → %q，Python %q", c.Name, num.String(), got, string(d.Input))
			}
		}
	}
	if n < 10 {
		t.Fatalf("真值表里数字回显只有 %d 处，不对", n)
	}
}

func TestPyJSONAgainstStdlib(t *testing.T) {
	t.Run("truth", func(t *testing.T) {
		for _, c := range loadTruth(t) {
			data := c.body()
			if len(data) == 0 {
				continue
			}
			differentialOnce(t, data)
		}
	})
	t.Run("random", func(t *testing.T) {
		rng := rand.New(rand.NewSource(20261203))
		alphabet := []byte(`{}[]",:\/+- .eE0123456789tfnNaIyulsr\x`)
		var seeds [][]byte
		for _, c := range loadTruth(t) {
			if b := c.body(); 0 < len(b) && len(b) < 120 {
				seeds = append(seeds, b)
			}
		}
		for i := 0; i < 30000; i++ {
			var b []byte
			if i%2 == 0 {
				b = make([]byte, rng.Intn(20))
				for j := range b {
					b[j] = alphabet[rng.Intn(len(alphabet))]
				}
			} else {
				// 真值体上做一两处小改动
				b = append([]byte(nil), seeds[rng.Intn(len(seeds))]...)
				for k := 0; k < 1+rng.Intn(2); k++ {
					pos := rng.Intn(len(b) + 1)
					switch rng.Intn(3) {
					case 0:
						b = append(b[:pos], append([]byte{alphabet[rng.Intn(len(alphabet))]}, b[pos:]...)...)
					case 1:
						if pos < len(b) {
							b = append(b[:pos], b[pos+1:]...)
						}
					default:
						if pos < len(b) {
							b[pos] = alphabet[rng.Intn(len(alphabet))]
						}
					}
				}
			}
			differentialOnce(t, b)
		}
	})
}

// differentialOnce：标准库接受的，这里必须接受且值相等；标准库拒绝的，这里报的位置要落在范围内。
func differentialOnce(t *testing.T, data []byte) {
	t.Helper()
	if detectEncoding(data) != "utf-8" {
		return // BOM / UTF-16 / UTF-32：标准库不认这些
	}
	if !utf8.Valid(data) {
		// 标准库把坏字节换成 U+FFFD 照收。这里只钉一条：字节里没有代理编码（WTF-8）却不是合法 UTF-8 的，必须拒、
		// 而且拒在解码那一步（Python 是 UnicodeDecodeError，不是 JSONDecodeError）
		_, lone, err := decodeJSONChecked(data)
		if !lone && err != errNotUTF8 {
			t.Fatalf("不是 UTF-8 却没有报 errNotUTF8: lone=%v err=%v\n%q", lone, err, data)
		}
		return
	}
	if hasSurrogateEscape(data) {
		return // Python 把孤立代理字符留在字符串里，标准库换成 U+FFFD
	}
	dec := json.NewDecoder(bytes.NewReader(data))
	dec.UseNumber()
	var std any
	stdErr := dec.Decode(&std)
	if stdErr == nil {
		if dec.More() {
			stdErr = fmt.Errorf("标准库报告尾部还有内容")
		} else if _, err := dec.Token(); err != io.EOF {
			stdErr = fmt.Errorf("标准库报告尾部还有内容")
		}
	}
	mine, err := decodeJSON(data)
	if stdErr != nil {
		var je *pyJSONError
		if errors.As(err, &je) && (je.Pos < 0 || je.Pos > len([]rune(string(data)))) {
			t.Fatalf("报错位置越界 pos=%d: %q", je.Pos, data)
		}
		return
	}
	if maxDepth(data) > jsonDepthLimit {
		return
	}
	if err != nil {
		t.Fatalf("标准库接受、这里拒了: %v\n%q", err, data)
	}
	if !equalPyValues(std, mine) {
		t.Fatalf("值不一样:\n标准库 %s\n这里   %s", mustJSON(std), mustJSON(mine))
	}
}

// hasSurrogateEscape：\u 转义里写着代理码点（D800–DFFF）。成对的与不成对的都算——成对的两边都合成一个字符，
// 不成对的才有差别；多跳过几条比对无妨。
func hasSurrogateEscape(data []byte) bool {
	for i := 0; i+6 <= len(data); i++ {
		if data[i] != '\\' || data[i+1] != 'u' {
			continue
		}
		v, err := strconv.ParseUint(string(data[i+2:i+6]), 16, 32)
		if err == nil && v >= 0xd800 && v <= 0xdfff {
			return true
		}
	}
	return false
}

func equalPyValues(a, b any) bool {
	switch x := a.(type) {
	case nil:
		return b == nil
	case bool:
		y, ok := b.(bool)
		return ok && x == y
	case string:
		y, ok := b.(string)
		return ok && x == y
	case json.Number:
		y, ok := b.(json.Number)
		return ok && normZero(x.String()) == normZero(y.String())
	case []any:
		y, ok := b.([]any)
		if !ok || len(x) != len(y) {
			return false
		}
		for i := range x {
			if !equalPyValues(x[i], y[i]) {
				return false
			}
		}
		return true
	case map[string]any:
		y, ok := b.(map[string]any)
		if !ok || len(x) != len(y) {
			return false
		}
		for k, v := range x {
			if !equalPyValues(v, y[k]) {
				return false
			}
		}
		return true
	}
	return false
}

// Python 的 int("-0") 是 0；解析器已经把这个字面量归一了。
func normZero(s string) string {
	if s == "-0" {
		return "0"
	}
	return s
}

func mustJSON(v any) string {
	b, err := json.Marshal(v)
	if err != nil {
		return fmt.Sprintf("%v", err)
	}
	return string(b)
}
