package runs

// 表达式求值的前半部分；函数在 expr_func.go，字符串模板在 expr_template.go，词法与语法在 expr.go。
//
// 与 Actions 一致的几个细节：
//   - 字符串比较不分大小写（== / < / contains / startsWith / endsWith 都一样）
//   - 相等与排序之前先做同样的类型转换：数字与字符串比时字符串转成数字；布尔、null 转成数字；NaN 不等于任何值
//   - && / || 返回的是操作数的值而不是布尔；假值只有 null、false、等于 0 的数字、空串
//   - 上下文名、属性名不分大小写；只有 caseSensitiveRoots 列出的那些根下面第一层的键区分大小写

import (
	"math"
	"math/big"
	"sort"
	"strconv"
	"strings"

	"github.com/OpenHarmonyPCDeveloper/ohpcd-kernel/py"
)

// ─────────────────────────────────────────────────────────────
// 值的判定与转换
// ─────────────────────────────────────────────────────────────

// filteredList：对象筛选（a.*、a[*]）的结果。在它上面继续取成员时逐个元素处理再平铺
// （见 filteredMember）；其余场合与数组一样看待。
type filteredList struct {
	items []any
}

// isExprList：isinstance(value, list)——数组与筛选结果都算。
func isExprList(v any) bool {
	switch v.(type) {
	case *List, *filteredList:
		return true
	}
	return false
}

// exprItems：数组与筛选结果的元素；不是数组时 ok 为假。
func exprItems(v any) ([]any, bool) {
	switch x := v.(type) {
	case *List:
		return x.Items, true
	case *filteredList:
		return x.items, true
	}
	return nil, false
}

// isExprDict：值是不是字典。
func isExprDict(v any) bool {
	_, ok := v.(*Dict)
	return ok
}

// isExprNumber：整数或浮点（布尔不算）。
func isExprNumber(v any) bool {
	switch v.(type) {
	case *big.Int, float64:
		return true
	}
	return false
}

// isExprString / isExprBool。
func isExprString(v any) bool {
	_, ok := v.(string)
	return ok
}

func isExprBool(v any) bool {
	_, ok := v.(bool)
	return ok
}

// isScalar：不是数组、对象就是标量（null、布尔、数字、字符串都在内）。
func isScalar(v any) bool {
	return !isExprList(v) && !isExprDict(v)
}

// isContainer：数组、对象（含筛选结果）。
func isContainer(v any) bool {
	return isExprList(v) || isExprDict(v)
}

// exprTruthy：truthy——假值：null、false、等于 0 的数字（含 NaN、-0）、空串。其余都为真（包括空数组、空对象）。
func exprTruthy(v any) bool {
	switch x := v.(type) {
	case nil:
		return false
	case bool:
		return x
	case *big.Int:
		return x.Sign() != 0
	case float64:
		return x == x && x != 0
	case string:
		return x != ""
	}
	return true
}

// exprNaN：表达式里的 NaN——math.nan、float('nan')、把不是数字的字符串转成数字时得到的 NaN 都取这一种：尾数位为 0
// 的安静 NaN。Go 的 math.NaN() 尾数最低位是 1：按 repr、按比较都看不出分别，但金样是按位比的，
// 所以表达式里各处造 NaN 都用这一种（同 py 层的 nanBits）。
func exprNaN() float64 { return math.Float64frombits(0x7ff8000000000000) }

// numFloat：float(value)——整数与浮点转成 float64，超出范围的得 ±Inf。
// 中间用任意精度，转出来的浮点是正确舍入的。
func numFloat(v any) float64 {
	switch x := v.(type) {
	case *big.Int:
		f, _ := new(big.Float).SetInt(x).Float64()
		return f
	case float64:
		return x
	}
	return exprNaN()
}

// formatNumber：format_number——数字 → 文本：15 位有效数字（与 GitHub 相同的写法）。
func formatNumber(v any) string {
	number := numFloat(v)
	if math.IsNaN(number) {
		return "NaN"
	}
	if math.IsInf(number, 1) {
		return "Infinity"
	}
	if math.IsInf(number, -1) {
		return "-Infinity"
	}
	if number == 0 {
		return "0" // -0 也写成 0
	}
	sign := ""
	if number < 0 {
		sign = "-"
	}
	// 15 位有效数字：写成 d.dddddddddddddd e±xx 后去掉末尾的 0
	mantissa, exponent := splitExp(strconv.FormatFloat(math.Abs(number), 'e', 14, 64))
	digits := strings.TrimRight(mantissa, "0")
	exp, err := strconv.Atoi(exponent)
	if err != nil {
		return "NaN"
	}
	if -5 <= exp && exp <= 14 {
		if exp >= 0 {
			whole := digits[:min(exp+1, len(digits))]
			whole += strings.Repeat("0", exp+1-len(whole))
			if len(digits) > exp+1 {
				whole += "." + digits[exp+1:]
			}
			return sign + whole
		}
		return sign + "0." + strings.Repeat("0", -exp-1) + digits
	}
	text := digits[:1]
	if len(digits) > 1 {
		text += "." + digits[1:]
	}
	mark := "+"
	if exp < 0 {
		mark = "-"
		exp = -exp
	}
	return sign + text + "E" + mark + fmt02(exp)
}

// splitExp：strconv 的 e 记法（d.ddde±xx）拆成不带小数点与末尾 0 的数字串和指数两段。
func splitExp(text string) (string, string) {
	i := strings.IndexByte(text, 'e')
	return strings.ReplaceAll(text[:i], ".", ""), text[i+1:]
}

// fmt02：至少两位，前面补 0。
func fmt02(n int) string {
	if n < 10 {
		return "0" + strconv.Itoa(n)
	}
	return strconv.Itoa(n)
}

// parseNumber：字符串 → 数字（比较、数组下标、join 的分隔符等位置用）。解析不出得 NaN。
func parseNumber(text string) float64 {
	stripped := py.Strip(text)
	if stripped == "" {
		return 0
	}
	value, ok := numberLiteral(stripped)
	if !ok {
		return exprNaN()
	}
	return numFloat(value)
}

// numValue：值 → 数字（数组下标、类型转换用）：null → 0，true → 1，false → 0，字符串按数字规则解析，
// 其余（数组、对象……）是 NaN。
func numValue(v any) float64 {
	switch x := v.(type) {
	case nil:
		return 0
	case bool:
		if x {
			return 1
		}
		return 0
	case *big.Int, float64:
		return numFloat(v)
	case string:
		return parseNumber(x)
	}
	return exprNaN()
}

// toText：值 → 文本：null → 空串；数字按 formatNumber；数组 → Array；对象 → Object。
func toText(v any) string {
	switch x := v.(type) {
	case nil:
		return ""
	case bool:
		if x {
			return "true"
		}
		return "false"
	case *big.Int, float64:
		return formatNumber(x)
	case string:
		return x
	}
	if isExprList(v) {
		return "Array"
	}
	return "Object"
}

// keyText：下标值 → 对象的键：与 toText 相同，但数组、对象取不到键。
func keyText(v any) (string, bool) {
	if !isScalar(v) {
		return "", false
	}
	return toText(v), true
}

// ─────────────────────────────────────────────────────────────
// 作用域与取成员
// ─────────────────────────────────────────────────────────────

// exprScope：一次求值用到的上下文。
type exprScope struct {
	values    map[string]any // 键是小写的上下文根名；只差大小写的几个根里先写入的生效
	status    Status
	sensitive map[*Dict]bool // 第一层的键区分大小写的那些根的对象
	budget    *exprBudget    // 这次最外层求值的总预算（模板的各个片段共用同一个）
}

// newExprScope：根名一律转小写后比较。
func newExprScope(context *Dict, status Status, caseSensitiveRoots map[string]bool, budget *exprBudget) *exprScope {
	scope := &exprScope{values: map[string]any{}, status: status, sensitive: map[*Dict]bool{}, budget: budget}
	sensitiveRoots := map[string]bool{}
	for root := range caseSensitiveRoots {
		sensitiveRoots[py.Lower(root)] = true
	}
	if context == nil {
		return scope
	}
	for i, key := range context.keys {
		name := py.Lower(pyStr(key))
		if _, exists := scope.values[name]; !exists {
			scope.values[name] = context.vals[i]
		}
		// 这些上下文根下面第一层的键区分大小写（GitHub 的 env 在 Linux / macOS 工位上如此）
		if sensitiveRoots[name] {
			if d, ok := context.vals[i].(*Dict); ok {
				scope.sensitive[d] = true
			}
		}
	}
	return scope
}

// dictGet：按键取值，取不到时 found 为假。不区分大小写时，只差大小写的几个键里取后写入的那个。
func dictGet(d *Dict, key string, sensitive bool) (any, bool) {
	if sensitive {
		if i, ok := d.Find(key); ok {
			return d.vals[i], true
		}
		return nil, false
	}
	low := py.Lower(key)
	var found any
	ok := false
	for i, name := range d.keys {
		if s, isStr := name.(string); isStr && (s == key || py.Lower(s) == low) {
			found, ok = d.vals[i], true
		}
	}
	return found, ok
}

// wildcard：a.*、a[*]：对象取全部值，数组取全部元素，其它得空数组。
//
// 在筛选结果上再筛选时逐个元素处理：对象取全部值，数组取全部元素，null 与标量元素跳过。
func wildcard(base any) *filteredList {
	if f, ok := base.(*filteredList); ok {
		var flattened []any
		for _, item := range f.items {
			switch x := item.(type) {
			case *Dict:
				flattened = append(flattened, x.vals...)
			case *List:
				flattened = append(flattened, x.Items...)
			case *filteredList:
				flattened = append(flattened, x.items...)
			}
		}
		return &filteredList{items: flattened}
	}
	switch x := base.(type) {
	case *Dict:
		return &filteredList{items: append([]any(nil), x.vals...)}
	case *List:
		return &filteredList{items: append([]any(nil), x.Items...)}
	}
	return &filteredList{}
}

// filteredMember：在筛选结果上继续取成员：逐个元素处理，结果平铺；null、标量元素跳过。
//
// key 是下标表达式的值——即使它等于字符串 "*" 也按普通的键处理，通配符只认写出来的 *。
func filteredMember(items *filteredList, key any, scope *exprScope) *filteredList {
	var out []any
	text, hasText := keyText(key)
	for _, item := range items.items {
		switch x := item.(type) {
		case *Dict:
			if hasText {
				if found, ok := dictGet(x, text, scope.sensitive[x]); ok {
					out = append(out, found)
				}
			}
		case *List:
			if index, ok := listIndex(x.Items, key); ok {
				out = append(out, x.Items[index])
			}
		}
	}
	return &filteredList{items: out}
}

// listIndex：数组下标：只有标量能当索引，转成数字后 NaN、负数、超过 32 位上限的都取不到；向下取整。
func listIndex(items []any, key any) (int, bool) {
	if !isScalar(key) {
		return 0, false
	}
	number := numValue(key)
	if math.IsNaN(number) || number < 0 || number > exprInt32Max {
		return 0, false
	}
	index := int64(math.Floor(number))
	if index < int64(len(items)) {
		return int(index), true
	}
	return 0, false
}

// member：取一个成员：key 是属性名、下标表达式的值，或写出来的通配符 "*"（当字符串）。
func member(base, key any, scope *exprScope) any {
	if f, ok := base.(*filteredList); ok {
		return filteredMember(f, key, scope)
	}
	switch x := base.(type) {
	case *List:
		if index, ok := listIndex(x.Items, key); ok {
			return x.Items[index]
		}
	case *Dict:
		if text, ok := keyText(key); ok {
			if found, ok := dictGet(x, text, scope.sensitive[x]); ok {
				return found
			}
		}
	}
	return nil
}

// ─────────────────────────────────────────────────────────────
// 相等与排序
// ─────────────────────────────────────────────────────────────

// coercePair：比较之前把两边转成同一类：数字与字符串比时字符串转成数字；布尔、null 转成数字。
func coercePair(a, b any) (any, any) {
	for range 4 {
		switch {
		case isExprNumber(a) && isExprString(b):
			b = parseNumber(b.(string))
		case isExprNumber(b) && isExprString(a):
			a = parseNumber(a.(string))
		case isExprBool(a):
			a = numValue(a)
		case isExprBool(b):
			b = numValue(b)
		case a == nil:
			a = 0.0
		case b == nil:
			b = 0.0
		default:
			return a, b
		}
	}
	return a, b
}

// looseEq：== 的规则：先转换类型再比较；NaN 不等于任何值；字符串不分大小写。
//
// 数组、对象只在是同一个对象时相等。
func looseEq(a, b any) bool {
	a, b = coercePair(a, b)
	if a == nil || b == nil {
		return a == nil && b == nil
	}
	if isExprBool(a) || isExprBool(b) {
		return a == b
	}
	if isExprNumber(a) && isExprNumber(b) {
		return numValue(a) == numValue(b)
	}
	if as, ok := a.(string); ok {
		if bs, ok := b.(string); ok {
			return py.Lower(as) == py.Lower(bs)
		}
	}
	if isContainer(a) || isContainer(b) {
		return a == b
	}
	return false
}

// exprCompare：== / != 走宽松相等；其余运算：排序只在两边是同一类时才有意义，有 NaN 时四个结果都是假。
func exprCompare(op string, a, b any) bool {
	switch op {
	case "==":
		return looseEq(a, b)
	case "!=":
		return !looseEq(a, b)
	}
	a, b = coercePair(a, b)
	if as, ok := a.(string); ok {
		if bs, ok := b.(string); ok {
			left, right := py.Lower(as), py.Lower(bs)
			switch op {
			case "<":
				return left < right
			case "<=":
				return left <= right
			case ">":
				return left > right
			}
			return left >= right
		}
		return false
	}
	if !isExprNumber(a) || !isExprNumber(b) {
		return false
	}
	left, right := numValue(a), numValue(b)
	if math.IsNaN(left) || math.IsNaN(right) {
		return false
	}
	switch op {
	case "<":
		return left < right
	case "<=":
		return left <= right
	case ">":
		return left > right
	}
	return left >= right
}

// ─────────────────────────────────────────────────────────────
// 求值
// ─────────────────────────────────────────────────────────────

// exprBudget：一次最外层求值的总预算——函数调用的次数、产生的字符串的累计长度（上限与计法见 expr.go 的
// maxExprCalls、maxExprTotalOutput）。嵌套的函数调用、模板里的各个表达式共用同一个 exprBudget。
// 计法与 Runner 一侧的 budget 相同，两处要一起改。
type exprBudget struct {
	calls  int // 已经开始的函数调用次数
	output int // 函数调用返回的字符串、混排的模板渲染出的文本，累计的字节数
}

// exprCallsExceeded / exprOutputExceeded：总预算用完时的 argument 错误（与单个结果超限同一类）。文案与 Runner 一侧相同。
func exprCallsExceeded() error {
	return exprErrCode("argument", "一次求值里的函数调用超过 %d 次", maxExprCalls)
}

func exprOutputExceeded() error {
	return exprErrCode("argument", "一次求值里产生的字符串合计太长了（上限 %d 字节）", maxExprTotalOutput)
}

// startCall：一次函数调用开始之前记一次；超过 maxExprCalls 时返回错误，这一次调用不再执行。
func (b *exprBudget) startCall() error {
	b.calls++
	if b.calls > maxExprCalls {
		return exprCallsExceeded()
	}
	return nil
}

// chargeString：把一段刚产生的字符串计入；累计超过 maxExprTotalOutput 时返回错误。
// 每计入一段就判断一次，累计数至多超出上限一段的长度，相加不会溢出。
func (b *exprBudget) chargeString(s string) error {
	b.output += len(s)
	if b.output > maxExprTotalOutput {
		return exprOutputExceeded()
	}
	return nil
}

// evalNode：按节点求值。
func evalNode(node *Node, scope *exprScope) (any, error) {
	switch node.Kind {
	case "literal":
		return node.Value, nil
	case "group":
		return evalNode(node.Args[0], scope)
	case "prop":
		base, err := evalNode(node.Args[0], scope)
		if err != nil {
			return nil, err
		}
		return member(base, node.Name, scope), nil
	case "index":
		base, err := evalNode(node.Args[0], scope)
		if err != nil {
			return nil, err
		}
		key, err := evalNode(node.Args[1], scope)
		if err != nil {
			return nil, err
		}
		return member(base, key, scope), nil
	case "wild":
		base, err := evalNode(node.Args[0], scope)
		if err != nil {
			return nil, err
		}
		return wildcard(base), nil
	case "ref":
		value, ok := scope.values[py.Lower(node.Root)]
		if !ok {
			return nil, exprErrCode("root", "未知的上下文：%s", node.Root)
		}
		return value, nil
	case "call":
		name := py.Lower(node.Name)
		thunks := make([]func() (any, error), len(node.Args))
		for i, arg := range node.Args {
			thunks[i] = func() (any, error) { return evalNode(arg, scope) }
		}
		// 先记次数再调用：超过 maxExprCalls 的那一次不执行，它的参数（里面可能还有调用）也就不求值
		if err := scope.budget.startCall(); err != nil {
			return nil, err
		}
		value, err := callFunction(name, thunks, scope.status)
		if err != nil {
			return nil, err
		}
		// 返回的是字符串就计入总长度。不区分是新拼出来的还是原样返回参数的：只按「函数调用返回了字符串」
		// 这一条计，不必逐个函数记住哪些分支算新拼的——那条清单在两份实现里迟早对不上。
		if s, ok := value.(string); ok {
			if err := scope.budget.chargeString(s); err != nil {
				return nil, err
			}
		}
		return value, nil
	case "unary":
		value, err := evalNode(node.Args[0], scope)
		if err != nil {
			return nil, err
		}
		return !exprTruthy(value), nil
	}
	// binary
	left, err := evalNode(node.Args[0], scope)
	if err != nil {
		return nil, err
	}
	if node.Op == "&&" {
		if exprTruthy(left) {
			return evalNode(node.Args[1], scope)
		}
		return left, nil
	}
	if node.Op == "||" {
		if exprTruthy(left) {
			return left, nil
		}
		return evalNode(node.Args[1], scope)
	}
	right, err := evalNode(node.Args[1], scope)
	if err != nil {
		return nil, err
	}
	return exprCompare(node.Op, left, right), nil
}

// checkCalls：整棵表达式里的函数都得是认识的。
func checkCalls(node *Node) error {
	if node.Kind == "call" && !ExprFunctions[py.Lower(node.Name)] && !StatusFunctions[py.Lower(node.Name)] {
		return exprErrCode("function", "不支持的函数：%s()", node.Name)
	}
	for _, arg := range node.Args {
		if err := checkCalls(arg); err != nil {
			return err
		}
	}
	return nil
}

// Validate：validate——校验：引用的上下文根必须在 allowedRoots 内（不分大小写），调用的函数必须认识。
//
// 求值之前先过这一关，workflow 里写了我们不支持的东西就能在建 run 时报 startup_failure，
// 而不是等到某个作业调度时才炸。
func Validate(node *Node, allowedRoots map[string]bool) error {
	allowed := map[string]bool{}
	for root := range allowedRoots {
		allowed[py.Lower(root)] = true
	}
	into := map[string]bool{}
	collectRoots(node, into)
	roots := make([]string, 0, len(into))
	for root := range into {
		if !allowed[py.Lower(root)] {
			roots = append(roots, root)
		}
	}
	if len(roots) > 0 {
		sort.Strings(roots)
		return exprErrCode("root", "此处不可用的上下文：%s", strings.Join(roots, ", "))
	}
	return checkCalls(node)
}

// Evaluate：在给定上下文下求值。引用了 allowedRoots 之外的上下文根 → ExprError。
//
// `&&` / `||` 返回操作数的值——要布尔由调用方套 exprTruthy。
// caseSensitiveRoots：这些上下文根下面第一层的键区分大小写（其余都不区分）；nil 表示都不区分。
// 每次调用各有一份总预算（maxExprCalls、maxExprTotalOutput），用完是 argument 错误。
func Evaluate(node *Node, context *Dict, status Status, allowedRoots, caseSensitiveRoots map[string]bool) (any, error) {
	return evaluateWithBudget(node, context, status, allowedRoots, caseSensitiveRoots, &exprBudget{})
}

// evaluateWithBudget：用一份已有的预算求值。Evaluate 与 EvaluateTemplate 都从这里进来：模板的各个片段各求值一次，
// 但共用同一份预算（一次最外层求值一份）。
func evaluateWithBudget(node *Node, context *Dict, status Status, allowedRoots, caseSensitiveRoots map[string]bool, budget *exprBudget) (any, error) {
	if err := Validate(node, allowedRoots); err != nil {
		return nil, err
	}
	return evalNode(node, newExprScope(context, status, caseSensitiveRoots, budget))
}

// EvaluateCondition：`if:` 的完整求值：解析 →（没有状态函数就补 success() &&）→ 求值 → 真值。
//
// 布尔字面量也不含状态函数：Actions 里 `if: true` 同样等价于 `success() && true`。
func EvaluateCondition(raw any, context *Dict, status Status, allowedRoots, caseSensitiveRoots map[string]bool) (bool, error) {
	node, err := ParseCondition(raw)
	if err != nil {
		return false, err
	}
	if !UsesStatusFunction(node) && !status.Success {
		return false, nil
	}
	value, err := Evaluate(node, context, status, allowedRoots, caseSensitiveRoots)
	if err != nil {
		return false, err
	}
	return exprTruthy(value), nil
}
