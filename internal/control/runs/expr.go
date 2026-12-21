package runs

// GitHub Actions 表达式的求值器（求值与模板在 expr_eval.go）。
//
// 控制面只在没有运行时就无法决定的地方求表达式：job 级 `jobs.<id>.if`（依赖结果只有调度时
// 才知道）、`concurrency.group` 等。步骤级 `if` / `${{ }}` 的上下文只有 Runner 运行时才有，
// 由 Runner 侧的求值器求。三份实现（Python 版、这里的 Go 版、Runner 的 Go 版）遵守同一份语义：
// 规则另有专门的规格说明，可执行的规格是语料
// ohpcd-runner/protocol/expr-cases.json——三份实现都必须对每一条给出同样的结果。
// 要改语义，先改语料，再让三边同时过（runner 协议 PROTOCOL.md §3.13）。
//
// 语言：
//
//	字面量      null / true / false / NaN / Infinity / 数字（.5、0x1F、0o17、1e3）/ 字符串
//	上下文取值  github.event_name、needs.build.result、a['b']、a[0]、a[b]、a.*、a[*]；
//	            上下文名、属性名不分大小写；取不到一律 null
//	运算        !  <  <=  >  >=  ==  !=  &&  ||（优先级与结合性与 Actions 一致；没有算术）
//	函数        contains / startsWith / endsWith / format / join / toJSON / fromJSON / case
//	状态函数    success() / failure() / cancelled() / always()——由调用方按 needs 结果提供
//	字符串模板  ${{ … }} 与文字混排
//
// 求不出来的表达式一律返回 ExprError：不许猜成 true 也不许猜成 false，由调用方决定怎么处置
// （run 编排 = startup_failure）。控制面不实现 hashFiles()（同 GitHub：它只能用在 Runner 上求值的位置）。
//
// 与 Actions 一致的几个细节：
//   - 字符串字面量里反斜杠是普通字符，连续两个引号表示一个引号
//   - 字符串比较不分大小写（== / < / contains / startsWith / endsWith 都一样）
//   - 相等前先做类型转换：数字与字符串比时字符串转成数字；布尔、null 转成数字；NaN 不等于任何值
//   - && / || 返回的是操作数的值而不是布尔；假值只有 null、false、等于 0 的数字、空串
//   - 数字转文本按 15 位有效数字（1e15 写成 1E+15）

import (
	"math"
	"math/big"
	"regexp"
	"sort"
	"strings"

	"github.com/OpenHarmonyPCDeveloper/ohpcd-kernel/py"
)

// StatusFunctions：STATUS_FUNCTIONS——状态函数的名字（小写）。
var StatusFunctions = keySet("success", "failure", "cancelled", "always")

// ExprFunctions：FUNCTIONS——普通函数的名字（一律按小写保存与比较：函数名不区分大小写）。
var ExprFunctions = keySet("contains", "startswith", "endswith", "format", "join", "tojson", "fromjson", "case")

// exprArity：_ARITY——各函数的参数个数（最少，最多）；case 另外要求奇数个。
var exprArity = map[string][2]int{
	"contains": {2, 2}, "startswith": {2, 2}, "endswith": {2, 2}, "format": {1, 255},
	"fromjson": {1, 1}, "join": {1, 2}, "tojson": {1, 1}, "case": {3, 255},
	"success": {0, 0}, "failure": {0, 0}, "cancelled": {0, 0}, "always": {0, 0},
}

// 表达式长度与嵌套深度的上限（与上游相同），超限按语法错误处理。
const (
	maxExprLength = 21000
	maxExprDepth  = 50
	exprInt32Max  = 2147483647
)

// maxExprOutput：一个运算产生的字符串至多这么长（字节）——format、join、toJSON 的结果，以及字符串模板的结果。
// 超限是 argument 错误。取值与 Runner 一侧的 expr.MaxOutput 相同（两份实现共用同一份语料，规则要一样）：
// 与 Runner 给单步输出、环境变量文件的上限相同，上下文里的一个值原样放进模板放得下；要挡的是层层放大——
// 嵌套的 format 一层放大四倍，嵌套的 toJSON 每层把引号与反斜杠再转义一遍。
const maxExprOutput = 1048576

// 一次求值的总预算。maxExprOutput 只管单个运算的结果，管不了运算的个数：把几百个「结果刚好不到 1 MiB」的运算用
// `&&` 串起来，每个都要把 1 MiB 的字符串真正拼出来，单次求值就要花掉数秒的处理器时间。两个数与 Runner 一侧的
// expr.MaxCalls、expr.MaxTotalOutput 相同，计法也一样（同一段表达式在两边必须得到同样的结果），见 exprBudget。
// 「一次求值」指一次最外层的 Evaluate / EvaluateTemplate（EvaluateCondition 经由 Evaluate）：嵌套的函数调用、模板里的
// 各个表达式共用一份，下一次求值重新计。超过都是 argument 错误。
const (
	// maxExprCalls：一次求值里至多调用这么多次函数。求值时走到的每次函数调用都算一次（状态函数也算）；&& / || 短路掉的
	// 一边、case 与 format 用不到的参数里的调用没有求值，不算。
	maxExprCalls = 1000
	// maxExprTotalOutput：一次求值里产生的字符串累计至多这么长（字节）。计入的只有两处：函数调用返回的字符串
	// （新拼出来的 format / join / toJSON 的结果，与原样返回参数的 case 的结果、join 的标量，一样计入）、与文字混排的
	// 字符串模板渲染出的文本。引用上下文的值、字面量不经过求值器拼装，不计。
	maxExprTotalOutput = 4194304
)

// Node：一个节点：Kind 决定其余字段怎么读。Args 里的每个节点都是它的子节点。
//
//	literal  Value
//	ref      Root（上下文根名，照写法保存）
//	prop     Args[0] 是基对象，Name 是属性名（照写法保存）
//	index    Args[0] 是基对象，Args[1] 是下标表达式
//	wild     Args[0] 是基对象；取它的全部值（对象筛选 a.*、a[*]）
//	group    Args[0]；括号括起来的主表达式（括号之后可以继续取属性）
//	call     Name（照写法保存）、Args
//	unary    Op（"!"）、Args[0]
//	binary   Op、Args（比较与逻辑都是二元）
type Node struct {
	Kind  string
	Value any
	Root  string
	Name  string
	Op    string
	Args  []*Node
}

// Status：状态函数的取值，由调用方按 needs 的结果给出。
type Status struct {
	Success   bool
	Failure   bool
	Cancelled bool
}

// ─────────────────────────────────────────────────────────────
// 词法
// ─────────────────────────────────────────────────────────────

// token：kind 是 str / num / ident / sym / eof；val 是字符串字面量的值或符号、名字的原文，
// 数字记号的数值另放在 num 里（Python 那边记号里直接放数值，报错文案按数值的 repr 写）。
type token struct {
	kind string
	val  string
	num  any
}

// repr：Python 报错文案里记号的 {val!r}——数字记号是数值的 repr，其余是原文的 repr。
func (t token) repr() string {
	switch x := t.num.(type) {
	case *big.Int:
		return x.String()
	case float64:
		return py.FloatRepr(x)
	}
	return py.ReprStr(t.val)
}

var (
	exprSymbols = []string{"&&", "||", "==", "!=", "<=", ">=", "<", ">", "!", "(", ")", "[", "]", ".", ",", "*"}
	// exprLogical：_LOGICAL——这些运算符之后的 "." 开始一个数字（.5）
	exprLogical = []string{"!", "==", "!=", "<", "<=", ">", ">=", "&&", "||"}
	// exprNumberStop：_NUMBER_STOP——数字记号一直读到这些字符或空白之前为止（"." 不算：它可以出现在数字里）
	exprNumberStop = "[](),!<>=&|"
	// exprDecimal：_DECIMAL——十进制数字的写法（首尾都要对上）
	exprDecimal = regexp.MustCompile(`^[+-]?(?:[0-9]+\.?[0-9]*|\.[0-9]+)(?:[eE][+-]?[0-9]+)?$`)
)

// readString：_read_string——从 start（引号）读到字符串结束：连续两个相同引号表示一个引号，反斜杠是普通字符。
// 给出字符串的值与结束后的位置。
func readString(rs []rune, start int) (string, int, error) {
	quote := rs[start]
	i, n := start+1, len(rs)
	var buf strings.Builder
	for i < n {
		if rs[i] == quote {
			if i+1 < n && rs[i+1] == quote {
				buf.WriteRune(quote)
				i += 2
				continue
			}
			return buf.String(), i + 1, nil
		}
		buf.WriteRune(rs[i])
		i++
	}
	return "", 0, exprErr("字符串没有闭合")
}

// numberLiteral：_number_literal——数字记号的文本 → 数值（*big.Int 或 float64）；解析不出时 ok 为假
// （调用方转成语法错误）。
//
// 十六进制、八进制和不带指数的整值按整数保存，其余按浮点数保存。
func numberLiteral(text string) (any, bool) {
	if strings.HasPrefix(text, "0x") || strings.HasPrefix(text, "0o") {
		digits := text[2:]
		radix := 8
		if text[1] == 'x' {
			radix = 16
		}
		if digits == "" {
			return nil, false
		}
		for _, ch := range digits {
			if radix == 16 {
				if !isHex(ch) {
					return nil, false
				}
			} else if ch < '0' || ch > '7' {
				return nil, false
			}
		}
		if radix == 16 && len(digits) > 8 {
			return nil, false // 超出 32 位
		}
		value, ok := new(big.Int).SetString(digits, radix)
		if !ok {
			return nil, false
		}
		value.And(value, new(big.Int).SetUint64(0xFFFFFFFF))
		if value.Bit(31) == 1 {
			value.Sub(value, new(big.Int).SetUint64(0x100000000))
		}
		return value, true
	}
	if exprDecimal.MatchString(text) {
		if !strings.ContainsAny(text, "eE") {
			if !strings.Contains(text, ".") {
				// int(text)：同 Python，位数有上限（py.IntBigFromString 里）；这里只可能是 ASCII 数字与正负号
				n, err := py.IntBigFromString(text)
				if err != nil {
					return nil, false
				}
				return n, true
			}
			value := py.ParseFloat(text)
			if isPyInteger(value) {
				return bigFromFloat(value), true
			}
			return value, true
		}
		return py.ParseFloat(text), true
	}
	if text == "Infinity" {
		return math.Inf(1), true
	}
	if text == "-Infinity" {
		return math.Inf(-1), true
	}
	return nil, false
}

// hasPrefixAt：rs[i:] 是不是以 s 开头。
func hasPrefixAt(rs []rune, i int, s string) bool {
	ps := []rune(s)
	if i+len(ps) > len(rs) {
		return false
	}
	for k, c := range ps {
		if rs[i+k] != c {
			return false
		}
	}
	return true
}

func tokenize(src string) ([]token, error) {
	rs := []rune(src)
	out := make([]token, 0, 16)
	i, n := 0, len(rs)
	for i < n {
		ch := rs[i]
		if py.IsSpace(ch) {
			i++
			continue
		}
		if ch == '\'' || ch == '"' {
			value, next, err := readString(rs, i)
			if err != nil {
				return nil, err
			}
			out = append(out, token{kind: "str", val: value})
			i = next
			continue
		}
		// 以 "." 开头的数字只在「表达式开头、逗号、左括号、左下标、逻辑运算符之后」才算数字
		dotStartsNumber := len(out) == 0
		if last := len(out) - 1; last >= 0 && out[last].kind == "sym" {
			dotStartsNumber = containsString([]string{",", "(", "["}, out[last].val) || containsString(exprLogical, out[last].val)
		}
		if py.IsDigit(ch) || ch == '+' || ch == '-' || (ch == '.' && dotStartsNumber) {
			j := i
			for j < n && !py.IsSpace(rs[j]) && !strings.ContainsRune(exprNumberStop, rs[j]) {
				j++
			}
			text := string(rs[i:j])
			value, ok := numberLiteral(text)
			if !ok {
				return nil, exprErr("写错的数字：%s", py.ReprStr(py.Trunc(text, 20)))
			}
			out = append(out, token{kind: "num", val: text, num: value})
			i = j
			continue
		}
		if isASCIILetter(ch) || ch == '_' {
			j := i + 1
			for j < n && (isASCIILetter(rs[j]) || isASCIIDigit(rs[j]) || rs[j] == '_' || rs[j] == '-') {
				j++
			}
			out = append(out, token{kind: "ident", val: string(rs[i:j])})
			i = j
			continue
		}
		matched := false
		for _, sym := range exprSymbols {
			if hasPrefixAt(rs, i, sym) {
				out = append(out, token{kind: "sym", val: sym})
				i += len([]rune(sym))
				matched = true
				break
			}
		}
		if matched {
			continue
		}
		return nil, exprErr("无法识别的字符 %s（位置 %d）", py.ReprStr(string(ch)), i)
	}
	out = append(out, token{kind: "eof"})
	return out, nil
}

// ─────────────────────────────────────────────────────────────
// 语法（递归下降，优先级从松到紧：|| → && → 相等 → 比较 → ! → 后缀 → 主表达式）
// ─────────────────────────────────────────────────────────────

type exprParser struct {
	toks  []token
	pos   int
	depth int
}

// peek / take：记号读完了停在 eof 上（Python 那边越过末尾会 IndexError，被 parse 兜成同一种语法错误）。
func (p *exprParser) peek() token {
	if p.pos >= len(p.toks) {
		return token{kind: "eof"}
	}
	return p.toks[p.pos]
}

func (p *exprParser) take() token {
	t := p.peek()
	if p.pos < len(p.toks) {
		p.pos++
	}
	return t
}

func (p *exprParser) atSym(sym string) bool {
	t := p.peek()
	return t.kind == "sym" && t.val == sym
}

func (p *exprParser) expectSym(sym string) error {
	t := p.take()
	if t.kind != "sym" || t.val != sym {
		return exprErr("期望 %s，得到 %s", py.ReprStr(sym), t.repr())
	}
	return nil
}

func (p *exprParser) parse() (*Node, error) {
	node, err := p.orExpr()
	if err != nil {
		return nil, err
	}
	if t := p.peek(); t.kind != "eof" {
		return nil, exprErr("%s 之后还有多余的内容", t.repr())
	}
	return node, nil
}

// nested：带深度计数的子表达式（括号、函数参数、下标都从这里进来）。
func (p *exprParser) nested() (*Node, error) {
	p.depth++
	if p.depth > maxExprDepth {
		p.depth--
		return nil, exprErr("表达式嵌套超过 %d 层", maxExprDepth)
	}
	node, err := p.orExpr()
	p.depth--
	return node, err
}

func (p *exprParser) orExpr() (*Node, error) {
	node, err := p.andExpr()
	if err != nil {
		return nil, err
	}
	for p.atSym("||") {
		p.take()
		right, err := p.andExpr()
		if err != nil {
			return nil, err
		}
		node = &Node{Kind: "binary", Op: "||", Args: []*Node{node, right}}
	}
	return node, nil
}

func (p *exprParser) andExpr() (*Node, error) {
	node, err := p.equality()
	if err != nil {
		return nil, err
	}
	for p.atSym("&&") {
		p.take()
		right, err := p.equality()
		if err != nil {
			return nil, err
		}
		node = &Node{Kind: "binary", Op: "&&", Args: []*Node{node, right}}
	}
	return node, nil
}

// equality：左结合，可以连写：1 < 2 == true 先算 1 < 2。
func (p *exprParser) equality() (*Node, error) {
	node, err := p.comparison()
	if err != nil {
		return nil, err
	}
	for {
		t := p.peek()
		if t.kind != "sym" || (t.val != "==" && t.val != "!=") {
			return node, nil
		}
		p.take()
		right, err := p.comparison()
		if err != nil {
			return nil, err
		}
		node = &Node{Kind: "binary", Op: t.val, Args: []*Node{node, right}}
	}
}

func (p *exprParser) comparison() (*Node, error) {
	node, err := p.unary()
	if err != nil {
		return nil, err
	}
	for {
		t := p.peek()
		if t.kind != "sym" || !containsString([]string{"<", "<=", ">", ">="}, t.val) {
			return node, nil
		}
		p.take()
		right, err := p.unary()
		if err != nil {
			return nil, err
		}
		node = &Node{Kind: "binary", Op: t.val, Args: []*Node{node, right}}
	}
}

func (p *exprParser) unary() (*Node, error) {
	if p.atSym("!") {
		p.take()
		operand, err := p.unary()
		if err != nil {
			return nil, err
		}
		return &Node{Kind: "unary", Op: "!", Args: []*Node{operand}}, nil
	}
	return p.postfix()
}

func (p *exprParser) postfix() (*Node, error) {
	node, err := p.primary()
	if err != nil {
		return nil, err
	}
	for {
		if p.atSym(".") {
			p.take()
			t := p.take()
			var step *Node
			switch {
			case t.kind == "sym" && t.val == "*":
				step = &Node{Kind: "wild", Args: []*Node{node}}
			case t.kind == "ident":
				step = &Node{Kind: "prop", Name: t.val, Args: []*Node{node}}
			default:
				return nil, exprErr(". 之后应该是属性名或 *，得到 %s", t.repr())
			}
			if err := literalBase(node); err != nil {
				return nil, err
			}
			node = step
			continue
		}
		if p.atSym("[") {
			p.take()
			var step *Node
			if p.atSym("*") {
				p.take()
				step = &Node{Kind: "wild", Args: []*Node{node}}
			} else {
				index, err := p.nested()
				if err != nil {
					return nil, err
				}
				step = &Node{Kind: "index", Args: []*Node{node, index}}
			}
			if err := p.expectSym("]"); err != nil {
				return nil, err
			}
			if err := literalBase(node); err != nil {
				return nil, err
			}
			node = step
			continue
		}
		return node, nil
	}
}

// literalBase：取属性、取下标只能接在上下文名、函数调用、括号、下标、*、属性名之后。
func literalBase(node *Node) error {
	if node.Kind == "literal" {
		return exprErr("字面量后面不能直接取属性或下标，要加括号")
	}
	return nil
}

func (p *exprParser) primary() (*Node, error) {
	t := p.take()
	switch {
	case t.kind == "str":
		return &Node{Kind: "literal", Value: t.val}, nil
	case t.kind == "num":
		return &Node{Kind: "literal", Value: t.num}, nil
	case t.kind == "sym" && t.val == "(":
		node, err := p.nested()
		if err != nil {
			return nil, err
		}
		if err := p.expectSym(")"); err != nil {
			return nil, err
		}
		return &Node{Kind: "group", Args: []*Node{node}}, nil
	case t.kind == "ident":
		switch t.val {
		case "true":
			return &Node{Kind: "literal", Value: true}, nil
		case "false":
			return &Node{Kind: "literal", Value: false}, nil
		case "null":
			return &Node{Kind: "literal"}, nil
		case "NaN":
			return &Node{Kind: "literal", Value: exprNaN()}, nil
		case "Infinity":
			return &Node{Kind: "literal", Value: math.Inf(1)}, nil
		}
		if p.atSym("(") {
			p.take()
			var args []*Node
			if !p.atSym(")") {
				first, err := p.nested()
				if err != nil {
					return nil, err
				}
				args = append(args, first)
				for p.atSym(",") {
					p.take()
					next, err := p.nested()
					if err != nil {
						return nil, err
					}
					args = append(args, next)
				}
			}
			if err := p.expectSym(")"); err != nil {
				return nil, err
			}
			if err := checkArity(t.val, len(args)); err != nil {
				return nil, err
			}
			return &Node{Kind: "call", Name: t.val, Args: args}, nil
		}
		return &Node{Kind: "ref", Root: t.val}, nil
	}
	if t.val == "" {
		return nil, exprErr("表达式是空的")
	}
	return nil, exprErr("无法识别的记号 %s", py.ReprStr(t.val))
}

// checkArity：_Parser._check_arity——函数的参数个数在解析时检查。不认识的函数名由 Validate 报 function。
func checkArity(name string, count int) error {
	limits, known := exprArity[py.Lower(name)]
	if !known {
		return nil
	}
	if count < limits[0] || count > limits[1] || (py.Lower(name) == "case" && count%2 == 0) {
		return exprErrCode("argument", "%s() 的参数个数不对（得到 %d 个）", name, count)
	}
	return nil
}

// isPyInteger：float.is_integer()（inf / NaN 不是）。
func isPyInteger(f float64) bool {
	return !math.IsInf(f, 0) && !math.IsNaN(f) && f == math.Trunc(f)
}

// bigFromFloat：int(浮点)——整数值的浮点精确转成整数。
func bigFromFloat(f float64) *big.Int {
	n, _ := new(big.Float).SetFloat64(f).Int(nil)
	return n
}

// ─────────────────────────────────────────────────────────────
// 入口
// ─────────────────────────────────────────────────────────────

// Parse：把一个表达式解析成 AST；语法错误是 ExprError。
func Parse(src any) (node *Node, err error) {
	s, ok := src.(string)
	if !ok {
		return nil, exprErr("表达式必须是字符串，得到 %s", pyTypeName(src))
	}
	if py.Len(s) > maxExprLength {
		return nil, exprErr("表达式超过 %d 个字符", maxExprLength)
	}
	defer func() {
		// 词法 / 语法里的任何意外都归成同一种错
		if r := recover(); r != nil {
			node, err = nil, exprErr("表达式解析失败：%v", r)
		}
	}()
	toks, err := tokenize(s)
	if err != nil {
		return nil, err
	}
	return (&exprParser{toks: toks}).parse()
}

// ParseCondition：`if:` 的取值 → AST。接受布尔字面量、裸表达式、或整段 `${{ … }}`。
//
// 文本里既有 `${{ }}` 又有别的字符（上下文插值混排）不是条件——那是字符串模板。
func ParseCondition(raw any) (*Node, error) {
	if b, ok := raw.(bool); ok {
		return &Node{Kind: "literal", Value: b}, nil
	}
	s, ok := raw.(string)
	if !ok || py.Strip(s) == "" {
		return nil, exprErr("if 必须是非空字符串或布尔值")
	}
	text := py.Strip(s)
	if strings.HasPrefix(text, "${{") && strings.HasSuffix(text, "}}") {
		return Parse(text[3 : len(text)-2])
	}
	if strings.Contains(text, "${{") || strings.Contains(text, "}}") {
		// Python 那边这条文案写在 f-string 里，{{ / }} 输出成单个花括号——实际文案是「${ } 插值」
		return nil, exprErrCode("mixed", "if 里混排了 ${ } 插值：%s", py.ReprStr(py.Trunc(text, 60)))
	}
	return Parse(text)
}

// CalledStatusFunctions：status_functions——条件里显式调用了哪些状态函数（小写名字的集合）。
// 静态扫 AST，理由见 UsesStatusFunction。没有就是空集。
func CalledStatusFunctions(node *Node) map[string]bool {
	into := map[string]bool{}
	var walk func(n *Node)
	walk = func(n *Node) {
		if n.Kind == "call" && StatusFunctions[py.Lower(n.Name)] {
			into[py.Lower(n.Name)] = true
		}
		for _, a := range n.Args {
			walk(a)
		}
	}
	walk(node)
	return into
}

// UsesStatusFunction：uses_status_function——条件里有没有显式调用状态函数。
//
// Actions 的规则：`if` 不含任何状态函数时自动等价于 `success() && (<条件>)`。
// 必须静态扫 AST，不能靠「求值时有没有调到」——`false && failure()` 短路后根本不会调。
func UsesStatusFunction(node *Node) bool {
	return len(CalledStatusFunctions(node)) > 0
}

// Roots：collect_roots——表达式引用了哪些上下文根（github / needs / …，照写法），按字典序。
func Roots(node *Node) []string {
	into := map[string]bool{}
	collectRoots(node, into)
	out := make([]string, 0, len(into))
	for r := range into {
		out = append(out, r)
	}
	sort.Strings(out)
	return out
}

func collectRoots(node *Node, into map[string]bool) {
	if node.Kind == "ref" && node.Root != "" {
		into[node.Root] = true
	}
	for _, arg := range node.Args {
		collectRoots(arg, into)
	}
}

// SecretNames：secret_names——表达式里引用了哪些仓库密钥的名字（`secrets.<名字>`、`secrets['<名字>']`），照写法收进 into。
//
// 只看跟在 secrets 后面的第一段：`secrets.A.B`、裸的 `secrets` 都只说明用到了名字 A
// （或什么都没说明）；下标不是字面量字符串的（`secrets[github.ref]`）算不出名字，不计数。
// 调度 ci.actions 作业时据此决定给它哪些仓库密钥（ReferencedSecretNames）。
func SecretNames(node *Node, into map[string]bool) {
	firstSegmentNames(node, isSecretsRef, into)
}

// isSecretsRef：_is_secrets_ref——上下文名是 secrets（不分大小写）。
func isSecretsRef(node *Node) bool {
	return node.Kind == "ref" && py.Lower(node.Root) == "secrets"
}

// VariableNames：variable_names——表达式里引用了哪些配置变量的名字（`vars.<名字>`、`vars['<名字>']`），照写法
// 收进 into。
//
// 规则同 SecretNames。调度 ci.actions 作业时据此补上引用到、却没有设置的变量（取空串，同 GitHub），
// 见 BuildTaskPayload。
func VariableNames(node *Node, into map[string]bool) {
	firstSegmentNames(node, isVarsRef, into)
}

// isVarsRef：_is_vars_ref——上下文名是 vars（不分大小写）。
func isVarsRef(node *Node) bool {
	return node.Kind == "ref" && py.Lower(node.Root) == "vars"
}

// firstSegmentNames：_first_segment_names——`<根>.<名字>`、`<根>['<名字>']` 里跟在 isRef 认出的根后面的第一段名字
// （照写法），收进 into。
//
// `根.A.B`、裸的 `根` 都只说明用到了名字 A；下标不是字面量字符串的算不出名字，不计数。
func firstSegmentNames(node *Node, isRef func(*Node) bool, into map[string]bool) {
	if name, ok := firstSegmentNameOf(node, isRef); ok {
		into[name] = true
	}
	for _, arg := range node.Args {
		firstSegmentNames(arg, isRef, into)
	}
}

// firstSegmentNameOf：这个节点是不是 `<根>.<名字>` / `<根>['<名字>']`（根由 isRef 认）；是就给出名字（照写法）。
func firstSegmentNameOf(node *Node, isRef func(*Node) bool) (string, bool) {
	switch {
	case node.Kind == "prop" && len(node.Args) == 1 && isRef(node.Args[0]) && node.Name != "":
		return node.Name, true
	case node.Kind == "index" && len(node.Args) == 2 && isRef(node.Args[0]):
		if name, ok := node.Args[1].Value.(string); ok && node.Args[1].Kind == "literal" && name != "" {
			return name, true
		}
	}
	return "", false
}

// secretNamesInOrder：同一个表达式里的密钥名，按语法树里出现的先后（深度优先），同一个名字只留第一次。
// Python 那边对 set 迭代，一个表达式里出现两个不同名字时先后随进程而定；这里固定成出现的先后。
func secretNamesInOrder(node *Node) []string { return segmentNamesInOrder(node, isSecretsRef) }

// variableNamesInOrder：同 secretNamesInOrder，收的是变量名（expr.variable_names）。
func variableNamesInOrder(node *Node) []string { return segmentNamesInOrder(node, isVarsRef) }

// segmentNamesInOrder：表达式的各节点里 isRef 认出的那种名字（见 firstSegmentNameOf），深度优先、去重。
func segmentNamesInOrder(node *Node, isRef func(*Node) bool) []string {
	seen := map[string]bool{}
	var out []string
	var walk func(n *Node)
	walk = func(n *Node) {
		if name, ok := firstSegmentNameOf(n, isRef); ok && !seen[name] {
			seen[name] = true
			out = append(out, name)
		}
		for _, arg := range n.Args {
			walk(arg)
		}
	}
	walk(node)
	return out
}
