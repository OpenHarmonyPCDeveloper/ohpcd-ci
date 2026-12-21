package runs

// json.dumps 在 Go 里的等价实现（金样里 rw_json 的写法）：控制面把 workflow 里的值写进 run.job_spec、
// 记日志、回包，用的都是 json.dumps(value, ensure_ascii=False, default=str) 这一种——值模型里的值
// 照 Python 的规矩转成文字：浮点是 repr(float)，字典键保持插入序，日期 / 集合 / 二进制先 str() 再当字符串。

import (
	"bytes"
	"encoding/json"
	"math"
	"math/big"
	"strings"

	"github.com/OpenHarmonyPCDeveloper/ohpcd-kernel/py"
)

// DumpsJSON：json.dumps(value, ensure_ascii=False, default=str)——分隔符是缺省的 (", ", ": ")。
func DumpsJSON(v any) (string, error) { return dumpsJSON(v, false) }

// DumpsJSONCompact：json.dumps(value, ensure_ascii=False, default=str, separators=(",", ":"))。
// 注意表达式里的 toJSON() 不是这一种——它按 GitHub 的写法输出带 2 空格缩进的多行 JSON，见 expr_func.go
// 的 toJSONText。
func DumpsJSONCompact(v any) (string, error) { return dumpsJSON(v, true) }

type jsonEncoder struct {
	b       strings.Builder
	compact bool
	inside  map[any]bool // 正在编码中的容器（Python 按 id 记，查循环引用）
}

func dumpsJSON(v any, compact bool) (string, error) {
	e := &jsonEncoder{compact: compact, inside: map[any]bool{}}
	if err := e.encode(v); err != nil {
		return "", err
	}
	return e.b.String(), nil
}

// itemSep / keySep：json.dumps 的分隔符——缺省是 (", ", ": ")，紧凑写法是 (",", ":")。
func (e *jsonEncoder) itemSep() string {
	if e.compact {
		return ","
	}
	return ", "
}

func (e *jsonEncoder) keySep() string {
	if e.compact {
		return ":"
	}
	return ": "
}

// enter：进容器。同一个容器对象还在编码中又被引用到 = 循环引用（ValueError）。
func (e *jsonEncoder) enter(c any) error {
	if e.inside[c] {
		return valueErr("Circular reference detected")
	}
	e.inside[c] = true
	return nil
}

func (e *jsonEncoder) encode(v any) error {
	switch x := v.(type) {
	case nil:
		e.b.WriteString("null")
	case bool:
		if x {
			e.b.WriteString("true")
		} else {
			e.b.WriteString("false")
		}
	case *big.Int:
		e.b.WriteString(x.String())
	case float64:
		e.b.WriteString(jsonFloatText(x))
	case string:
		var buf bytes.Buffer
		py.Quote(&buf, x)
		e.b.WriteString(buf.String())
	case *List:
		return e.encodeSeq(x.Items, x)
	case *Tuple:
		return e.encodeSeq(x.Items, x)
	case *Dict:
		return e.encodeDict(x)
	case *Set, []byte, Date, DateTime:
		// default=str：先 str()，再按字符串写
		var buf bytes.Buffer
		py.Quote(&buf, pyStr(v))
		e.b.WriteString(buf.String())
	default:
		return typeErr("Object of type %s is not JSON serializable", pyTypeName(v))
	}
	return nil
}

func (e *jsonEncoder) encodeSeq(items []any, self any) error {
	if err := e.enter(self); err != nil {
		return err
	}
	e.b.WriteByte('[')
	for i, item := range items {
		if i > 0 {
			e.b.WriteString(e.itemSep())
		}
		if err := e.encode(item); err != nil {
			return err
		}
	}
	e.b.WriteByte(']')
	delete(e.inside, self)
	return nil
}

func (e *jsonEncoder) encodeDict(d *Dict) error {
	if err := e.enter(d); err != nil {
		return err
	}
	e.b.WriteByte('{')
	for i, key := range d.keys {
		if i > 0 {
			e.b.WriteString(e.itemSep())
		}
		// 键的规矩：str 原样；float 写 repr；True / False / None 写 true / false / null；int 写十进制；
		// 别的类型是 TypeError
		switch k := key.(type) {
		case string:
			var buf bytes.Buffer
			py.Quote(&buf, k)
			e.b.WriteString(buf.String())
		case float64:
			e.b.WriteString(jsonQuoteText(jsonFloatText(k)))
		case bool:
			if k {
				e.b.WriteString(`"true"`)
			} else {
				e.b.WriteString(`"false"`)
			}
		case nil:
			e.b.WriteString(`"null"`)
		case *big.Int:
			e.b.WriteString(jsonQuoteText(k.String()))
		default:
			return typeErr("keys must be str, int, float, bool or None, not %s", pyTypeName(key))
		}
		e.b.WriteString(e.keySep())
		if err := e.encode(d.vals[i]); err != nil {
			return err
		}
	}
	e.b.WriteByte('}')
	delete(e.inside, d)
	return nil
}

// jsonFloatText：json.dumps 里浮点的写法——有限的是 repr(float)，非有限的写成 NaN / Infinity / -Infinity。
func jsonFloatText(f float64) string {
	switch {
	case math.IsNaN(f):
		return "NaN"
	case math.IsInf(f, 1):
		return "Infinity"
	case math.IsInf(f, -1):
		return "-Infinity"
	}
	return py.FloatRepr(f)
}

func jsonQuoteText(s string) string {
	var buf bytes.Buffer
	py.Quote(&buf, s)
	return buf.String()
}

// FromJSON：py.DecodeJSONOrdered 解出来的值（*py.OD / []any / json.Number / 字符串 / 布尔 / nil）换成值模型。
// 控制面从请求体、数据库里读出来的 job 规格、事件对象进编译与求值之前都先过这一道。
func FromJSON(v any) any {
	switch x := v.(type) {
	case nil, bool, string, float64:
		return x
	case *py.OD:
		d := NewDict()
		for _, k := range x.Keys {
			val, _ := x.Get(k)
			_ = d.Set(k, FromJSON(val)) // 键是字符串，不会不可哈希
		}
		return d
	case []any:
		items := make([]any, 0, len(x))
		for _, item := range x {
			items = append(items, FromJSON(item))
		}
		return &List{Items: items}
	case json.Number:
		return jsonNumberValue(x)
	case *Dict, *List, *Tuple, *Set, []byte, Date, DateTime, *big.Int:
		return x
	}
	return v
}

// jsonNumberValue：JSON 数字——整数字面量是不限位数的整数，带小数点 / 指数的是浮点。
func jsonNumberValue(n json.Number) any {
	lit := n.String()
	if !py.IsFloatLiteral(lit) {
		if b, ok := new(big.Int).SetString(lit, 10); ok {
			return b
		}
	}
	return py.ParseFloat(lit)
}
