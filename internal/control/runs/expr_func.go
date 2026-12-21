package runs

// 表达式里的函数。
// 值的判定、取成员、比较、求值主干在 expr_eval.go，字符串模板在 expr_template.go。

import (
	"bytes"
	"math/big"
	"strings"

	"github.com/OpenHarmonyPCDeveloper/ohpcd-kernel/py"
)

// exprOutputTooLong：format、join、toJSON 的结果超过了 maxExprOutput。
func exprOutputTooLong(what string) error {
	return exprErrCode("argument", "%s 的结果太长了（上限 %d 字节）", what, maxExprOutput)
}

// ─────────────────────────────────────────────────────────────
// toJSON / fromJSON
// ─────────────────────────────────────────────────────────────

// toJSONText：_to_json——toJSON 的写法：带 2 空格缩进和换行的 JSON，末尾不带换行；空对象 {}、空数组 []。
//
// 结果至多 maxExprOutput 字节：字符串转义完、数组与对象每拼进一个子项之后各看一次长度，超过就返回 argument 错误。
func toJSONText(v any, level int) (string, error) {
	switch x := v.(type) {
	case nil:
		return "null", nil
	case bool:
		if x {
			return "true", nil
		}
		return "false", nil
	case *big.Int, float64:
		return formatNumber(x), nil
	case string:
		var buf bytes.Buffer
		py.Quote(&buf, x)
		if buf.Len() > maxExprOutput {
			return "", exprOutputTooLong("toJSON")
		}
		return buf.String(), nil
	}
	pad := strings.Repeat("  ", level+1)
	if items, ok := exprItems(v); ok {
		if len(items) == 0 {
			return "[]", nil
		}
		var b strings.Builder
		b.WriteString("[\n")
		for i, item := range items {
			if i > 0 {
				b.WriteString(",\n")
			}
			b.WriteString(pad)
			text, err := toJSONText(item, level+1)
			if err != nil {
				return "", err
			}
			b.WriteString(text)
			if b.Len() > maxExprOutput {
				return "", exprOutputTooLong("toJSON")
			}
		}
		b.WriteString("\n" + strings.Repeat("  ", level) + "]")
		if b.Len() > maxExprOutput {
			return "", exprOutputTooLong("toJSON")
		}
		return b.String(), nil
	}
	if d, ok := v.(*Dict); ok {
		if d.Len() == 0 {
			return "{}", nil
		}
		var b strings.Builder
		b.WriteString("{\n")
		for i, key := range d.keys {
			if i > 0 {
				b.WriteString(",\n")
			}
			var quoted bytes.Buffer
			py.Quote(&quoted, pyStr(key))
			b.WriteString(pad + quoted.String() + ": ")
			text, err := toJSONText(d.vals[i], level+1)
			if err != nil {
				return "", err
			}
			b.WriteString(text)
			if b.Len() > maxExprOutput {
				return "", exprOutputTooLong("toJSON")
			}
		}
		b.WriteString("\n" + strings.Repeat("  ", level) + "}")
		if b.Len() > maxExprOutput {
			return "", exprOutputTooLong("toJSON")
		}
		return b.String(), nil
	}
	return "", exprErrCode("argument", "toJSON 不支持的值：%s", pyTypeName(v))
}

// hasJSONConstant：解出来的 JSON 里有没有 NaN / Infinity / -Infinity。这三个不是标准 JSON；py 层的解析器认它们、
// 解成 float64——JSON 数字不会解成 float64
// （都留着原文），所以结果里出现 float64 就说明遇到了这三个写法。
func hasJSONConstant(v any) bool {
	switch x := v.(type) {
	case float64:
		return true
	case []any:
		for _, item := range x {
			if hasJSONConstant(item) {
				return true
			}
		}
	case *py.OD:
		for _, key := range x.Keys {
			if value, ok := x.Get(key); ok && hasJSONConstant(value) {
				return true
			}
		}
	}
	return false
}

// dedupeKeys：_dedupe_keys——fromJSON 的结果里只差大小写的键算同一个（后写入的生效，保留先写入的写法）。
func dedupeKeys(v any) any {
	switch x := v.(type) {
	case *List:
		items := make([]any, len(x.Items))
		for i, item := range x.Items {
			items[i] = dedupeKeys(item)
		}
		return &List{Items: items}
	case *Dict:
		out := NewDict()
		// 小写键 → 它在 out 里第一次出现时的位置。记下这张表，就不用每写入一个键都把已有的键扫一遍
		// （那样键多的时候耗时按平方增长）。
		first := make(map[string]int, x.Len())
		for i, key := range x.keys {
			item := dedupeKeys(x.vals[i])
			low := py.Lower(pyStr(key))
			if at, ok := first[low]; ok {
				out.vals[at] = item
				continue
			}
			_ = out.Set(key, item) // 键是 JSON 字符串，不会不可哈希
			first[low] = len(out.keys) - 1
		}
		return out
	}
	return v
}

// fromJSONValue：fromJSON 的参数 → 值。不是合法 JSON（含 NaN / Infinity 这三个写法）→ argument 错。
func fromJSONValue(text string) (any, error) {
	decoded, err := py.DecodeJSONTextOrdered(text)
	if err != nil || hasJSONConstant(decoded) {
		return nil, exprErrCode("argument", "fromJSON 的参数不是合法 JSON")
	}
	return dedupeKeys(FromJSON(decoded)), nil
}

// ─────────────────────────────────────────────────────────────
// format / case 与函数分派
// ─────────────────────────────────────────────────────────────

// formatString：_format_string——format 的格式串：{{ 与 }} 是转义；{n} 是第 n 个参数（从 0 数）；
// 其它花括号写法都是错的。
//
// 结果至多 maxExprOutput 字节：每写一段之前先看长度，超过就不再写，立刻返回 argument 错误。格式串里反复引用
// 同一个参数时只求值一次（参数的求值没有副作用，结果不变）；用不到的参数仍然不求值。
func formatString(format string, thunks []func() (any, error)) (string, error) {
	var out strings.Builder
	written := 0 // 已经写进 out 的字节数
	write := func(piece string) error {
		if written+len(piece) > maxExprOutput {
			return exprOutputTooLong("format")
		}
		out.WriteString(piece)
		written += len(piece)
		return nil
	}
	done := make([]bool, len(thunks))  // 第 i 个参数是否已经求过值
	values := make([]any, len(thunks)) // 第 i 个参数的值
	i, n := 0, len(format)
	for i < n {
		ch := format[i]
		if ch == '{' {
			if strings.HasPrefix(format[i:], "{{") {
				if err := write("{"); err != nil {
					return "", err
				}
				i += 2
				continue
			}
			j := i + 1
			for j < n && '0' <= format[j] && format[j] <= '9' {
				j++
			}
			index := format[i+1 : j]
			if index == "" || j >= n || format[j] != '}' {
				return "", exprErrCode("argument", "format 的格式串写错了：%s", py.ReprStr(py.Trunc(format, 40)))
			}
			ref, ok := new(big.Int).SetString(index, 10)
			if !ok || !ref.IsInt64() || ref.Int64() >= int64(len(thunks)) {
				return "", exprErrCode("argument", "format 引用了第 %s 个参数，但没有这么多参数", index)
			}
			at := int(ref.Int64())
			if !done[at] {
				value, err := thunks[at]()
				if err != nil {
					return "", err
				}
				values[at], done[at] = value, true
			}
			if err := write(toText(values[at])); err != nil {
				return "", err
			}
			i = j + 1
			continue
		}
		if ch == '}' {
			if strings.HasPrefix(format[i:], "}}") {
				if err := write("}"); err != nil {
					return "", err
				}
				i += 2
				continue
			}
			return "", exprErrCode("argument", "format 的格式串写错了：%s", py.ReprStr(py.Trunc(format, 40)))
		}
		// 普通字符：一次写到下一个花括号为止（多字节字符的各个字节都不等于花括号，按字节切不会切坏）
		j := i
		for j < n && format[j] != '{' && format[j] != '}' {
			j++
		}
		if err := write(format[i:j]); err != nil {
			return "", err
		}
		i = j
	}
	return out.String(), nil
}

// callFunction：_call——按函数求值（name 已转成小写）。thunks[i]() 求第 i 个参数。
//
// 用不到的参数不求值（case、format、join 的分隔符、&& / || 都是惰性的）。
func callFunction(name string, thunks []func() (any, error), status Status) (any, error) {
	if StatusFunctions[name] {
		switch name {
		case "always":
			return true, nil
		case "success":
			return status.Success, nil
		case "failure":
			return status.Failure, nil
		}
		return status.Cancelled, nil
	}
	switch name {
	case "contains":
		haystack, err := thunks[0]()
		if err != nil {
			return nil, err
		}
		needle, err := thunks[1]()
		if err != nil {
			return nil, err
		}
		if isScalar(haystack) && isScalar(needle) {
			return strings.Contains(py.Lower(toText(haystack)), py.Lower(toText(needle))), nil
		}
		if items, ok := exprItems(haystack); ok && len(items) > 0 {
			for _, item := range items {
				if looseEq(item, needle) {
					return true, nil
				}
			}
		}
		return false, nil
	case "startswith", "endswith":
		text, err := thunks[0]()
		if err != nil {
			return nil, err
		}
		part, err := thunks[1]()
		if err != nil {
			return nil, err
		}
		if !isScalar(text) || !isScalar(part) {
			return false, nil
		}
		whole, piece := py.Lower(toText(text)), py.Lower(toText(part))
		if name == "startswith" {
			return strings.HasPrefix(whole, piece), nil
		}
		return strings.HasSuffix(whole, piece), nil
	case "format":
		first, err := thunks[0]()
		if err != nil {
			return nil, err
		}
		return formatString(toText(first), thunks[1:])
	case "join":
		items, err := thunks[0]()
		if err != nil {
			return nil, err
		}
		separator := ","
		if len(thunks) > 1 {
			given, err := thunks[1]()
			if err != nil {
				return nil, err
			}
			if isScalar(given) {
				separator = toText(given)
			}
		}
		if list, ok := exprItems(items); ok {
			if len(list) == 0 {
				return "", nil
			}
			// 结果的长度是「各项的长度之和 + 分隔符的长度 ×（项数 - 1）」：拼之前先把它算出来，
			// 超过 maxExprOutput 就不拼了，返回 argument 错误。逐项累加、每加一项判断一次，所以累加的过程中不会溢出。
			texts := make([]string, len(list))
			total := 0
			for i, item := range list {
				texts[i] = toText(item)
				total += len(texts[i])
				if i > 0 {
					total += len(separator)
				}
				if total > maxExprOutput {
					return nil, exprOutputTooLong("join")
				}
			}
			return strings.Join(texts, separator), nil
		}
		if isExprDict(items) {
			return "", nil
		}
		return toText(items), nil
	case "tojson":
		value, err := thunks[0]()
		if err != nil {
			return nil, err
		}
		return toJSONText(value, 0)
	case "fromjson":
		value, err := thunks[0]()
		if err != nil {
			// 参数求值出的错与解析失败在这里换成同一句
			return nil, exprErrCode("argument", "fromJSON 的参数不是合法 JSON")
		}
		return fromJSONValue(toText(value))
	case "case":
		// case(条件1, 值1, 条件2, 值2, …, 缺省值)：条件依次求值，第一个为真的条件对应的值就是结果
		position := 0
		for position+1 < len(thunks) {
			matched, err := thunks[position]()
			if err != nil {
				return nil, err
			}
			if flag, ok := matched.(bool); ok {
				if flag {
					return thunks[position+1]()
				}
			} else {
				return nil, exprErrCode("argument", "case 的条件必须是布尔值")
			}
			position += 2
		}
		return thunks[len(thunks)-1]()
	}
	return nil, exprErrCode("function", "不支持的函数：%s()", name)
}
