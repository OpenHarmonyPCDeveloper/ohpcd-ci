package runs

// 字符串模板：`${{ … }}` 与字面量混排（run / env / name 这些位置）。

import "strings"

// TemplatePart：模板里的一个片段——字面量（Node 为 nil）或表达式。
type TemplatePart struct {
	Literal string
	Node    *Node
}

// templateEnd：_template_end——从 start 起找表达式收尾的 `}}`——字符串字面量里的 `}}` 不算
// （字符串里连续两个引号是一个引号；反斜杠是普通字符，不转义引号）。
func templateEnd(text string, start int) (int, bool) {
	var quote byte
	for i := start; i < len(text); i++ {
		ch := text[i]
		if quote != 0 {
			if ch == quote {
				if i+1 < len(text) && text[i+1] == quote {
					i++ // 连续两个引号是一个引号
					continue
				}
				quote = 0
			}
		} else if ch == '\'' || ch == '"' {
			quote = ch
		} else if ch == '}' && i+1 < len(text) && text[i+1] == '}' {
			return i, true
		}
	}
	return 0, false
}

// ParseTemplate：带 `${{ … }}` 的字符串 → 交替的片段：字面量与表达式（AST 节点）。
//
// 没有表达式的字符串就是它自己这一段字面量。字符串字面量里的 `}}` 不结束表达式
// （`${{ 'a}}b' }}` 渲染成 `a}}b`）；`$ {{ }}` 中间有空格的不是表达式，原样保留。
// 结尾那段字面量为空时不占片段：整段恰好是一个表达式的模板只有表达式这一个片段。
func ParseTemplate(text any) ([]TemplatePart, error) {
	s, ok := text.(string)
	if !ok {
		return nil, exprErr("模板必须是字符串，得到 %s", pyTypeName(text))
	}
	var parts []TemplatePart
	i := 0
	for {
		start := strings.Index(s[i:], "${{")
		if start < 0 {
			break
		}
		start += i
		end, ok := templateEnd(s, start+3)
		if !ok {
			return nil, exprErr("${{ 没有对应的 }}")
		}
		if start > i {
			parts = append(parts, TemplatePart{Literal: s[i:start]})
		}
		node, err := Parse(s[start+3 : end])
		if err != nil {
			return nil, err
		}
		parts = append(parts, TemplatePart{Node: node})
		i = end + 2
	}
	if s[i:] != "" || len(parts) == 0 {
		parts = append(parts, TemplatePart{Literal: s[i:]})
	}
	return parts, nil
}

// ValidateTemplate：validate_template——校验：模板里的每个表达式都要只引用 allowedRoots 里的上下文根、
// 只调用认识的函数。
func ValidateTemplate(text any, allowedRoots map[string]bool) error {
	parts, err := ParseTemplate(text)
	if err != nil {
		return err
	}
	for _, part := range parts {
		if part.Node != nil {
			if err := Validate(part.Node, allowedRoots); err != nil {
				return err
			}
		}
	}
	return nil
}

// EvaluateTemplate：evaluate_template——求值一个模板。整段恰好是一个表达式时保留它原来的类型；
// 与文字混排时每个表达式的结果转成文本后拼起来（数组 → Array，对象 → Object）。
//
// 结果是字符串时至多 maxExprOutput 字节，两个分支都一样：整段是一个表达式时，结果是字符串而不能原样放进
// 这个长度的，返回 argument 错误（数组、对象不受影响）；与文字混排时每写一段之前先看长度，超过就不再写。
//
// 总预算（maxExprCalls、maxExprTotalOutput）按整个模板一份计：各个片段里的表达式共用，所以片段多、每个片段
// 各自不超限的模板同样受约束。混排的文本是模板自己拼出来的，渲染完按它的长度计入 maxExprTotalOutput；
// 整段是一个表达式时模板没有拼出新的字符串（结果里的字符串来自表达式里的函数调用，已经计入过），不再计。
func EvaluateTemplate(text string, context *Dict, status Status, allowedRoots, caseSensitiveRoots map[string]bool) (any, error) {
	parts, err := ParseTemplate(text)
	if err != nil {
		return nil, err
	}
	budget := &exprBudget{}
	if len(parts) == 1 && parts[0].Node != nil {
		value, err := evaluateWithBudget(parts[0].Node, context, status, allowedRoots, caseSensitiveRoots, budget)
		if err != nil {
			return nil, err
		}
		if s, ok := value.(string); ok && len(s) > maxExprOutput {
			return nil, exprErrCode("argument", "表达式的结果太长了（上限 %d 字节）", maxExprOutput)
		}
		return value, nil
	}
	var out strings.Builder
	written := 0 // 已经写进 out 的字节数
	for _, part := range parts {
		piece := part.Literal
		if part.Node != nil {
			value, err := evaluateWithBudget(part.Node, context, status, allowedRoots, caseSensitiveRoots, budget)
			if err != nil {
				return nil, err
			}
			piece = toText(value)
		}
		if written+len(piece) > maxExprOutput {
			return nil, exprErrCode("argument", "字符串模板的结果太长了（上限 %d 字节）", maxExprOutput)
		}
		out.WriteString(piece)
		written += len(piece)
	}
	if err := budget.chargeString(out.String()); err != nil {
		return nil, err
	}
	return out.String(), nil
}

// RenderTemplate：render_template——`${{ … }}` 与字面量混排 → 字符串。整段是一个表达式而结果是数组或对象时
// → ExprError（argument）。
func RenderTemplate(text string, context *Dict, status Status, allowedRoots, caseSensitiveRoots map[string]bool) (string, error) {
	value, err := EvaluateTemplate(text, context, status, allowedRoots, caseSensitiveRoots)
	if err != nil {
		return "", err
	}
	if isExprList(value) || isExprDict(value) {
		return "", exprErrCode("argument", "这里需要一个字符串，表达式的结果是数组或对象")
	}
	return toText(value), nil
}
