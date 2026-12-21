package runs

// 一次求值的总预算（maxExprCalls、maxExprTotalOutput）。expr_output_limit_test.go 管的是单个运算的结果，这里管一次
// 求值的总量：运算的个数、产生的字符串的累计长度。上限与计法必须与 Runner 一侧（pkg/expr 的 expr_budget_test.go）
// 相同：budgetCases 这张表两边各有一份一模一样的，每一条在两边的结果都必须相同——那边的表改了，这边要跟着改。

import (
	"strconv"
	"strings"
	"testing"
	"time"
)

// ─────────────────────────────────────────────────────────────
// 两边共用的用例表
// ─────────────────────────────────────────────────────────────

// budgetCalls：n 次 success() 用 && 串起来。success() 为真，所以每一次都会求值。
func budgetCalls(n int) string {
	return strings.TrimSuffix(strings.Repeat("success() && ", n), " && ")
}

// budgetChain：n 个 piece 用 && 串起来（表里的 piece 结果都是真值，所以都会求值）。
func budgetChain(n int, piece string) string {
	return strings.TrimSuffix(strings.Repeat(piece+" && ", n), " && ")
}

// budgetCase 是两边共用的一条用例，字段依次是：名字；上下文（根 a 下的值，nil 表示没有）；src 是不是模板文本；
// 表达式或模板文本；期望的结果（布尔、较短的字符串按值比，整数表示「正好这么长、内容全是 v 的字符串」，出错时为 nil）；
// 期望用完的预算（"calls" 是函数调用次数，"output" 是字符串总长度，为空表示应当正常返回）。
type budgetCase struct {
	name     string
	ctx      map[string]int
	template bool
	src      string
	want     any
	wantErr  string
}

// 表里用到的上下文：根 a 下的值（名字 → 字节数，内容全是 v）。
var (
	// budgetBig：big 是 5 MiB，比字符串总预算还长。
	budgetBig = map[string]int{"big": 5 << 20}
	// budgetFull：full 正好 1 MiB。
	budgetFull = map[string]int{"full": 1 << 20}
	// budgetQuarter：q 是 1/4 MiB。
	budgetQuarter = map[string]int{"q": 1 << 18}
	// budgetTail：q 是 1/4 MiB，tail 比 1/4 MiB 少 64 个字节。
	budgetTail = map[string]int{"q": 1 << 18, "tail": 1<<18 - 64}
)

// budgetPart：模板里的一个片段。里面的 format 返回 1/4 MiB 的字符串（计入字符串长度），片段渲染出 4 个字节（true）。
var budgetPart = "${{ contains(format('{0}', a.q), 'v') }}"

// budgetCases：两份实现共用的用例表（Runner 一侧有一张一模一样的）。
var budgetCases = []budgetCase{
	// 引用上下文的值不经过求值器：不计入，也不受上限约束
	{"上下文里的值不计入", budgetBig, false, "a.big", 5 << 20, ""},

	// 函数调用返回的字符串计入总长度：新拼出来的（format）与原样返回参数的（join 的标量）一样
	{"四次调用各返回 1 MiB，正好用完", budgetFull, false, budgetChain(4, "format('{0}', a.full)"), 1 << 20, ""},
	{"四次调用各返回 1 MiB，再多一个字节", budgetFull, false, budgetChain(4, "format('{0}', a.full)") + " && format('x')", nil, "output"},
	{"五次调用各返回 1 MiB", budgetFull, false, budgetChain(5, "format('{0}', a.full)"), nil, "output"},
	{"原样返回参数的调用也计入", budgetFull, false, budgetChain(4, "join(a.full)"), 1 << 20, ""},
	{"原样返回参数的调用再多一个字节", budgetFull, false, budgetChain(4, "join(a.full)") + " && format('x')", nil, "output"},
	{"fromJSON 返回的字符串也计入", budgetFull, false, budgetChain(4, "format('{0}', a.full)") + " && fromJSON('\"x\"')", nil, "output"},
	{"返回布尔的调用不产生字符串", budgetFull, false, budgetChain(4, "contains(format('{0}', a.full), 'v')"), true, ""},

	// 函数调用的次数：正好 1000 次通过，第 1001 次报错；求值时走不到的调用不算
	{"正好 1000 次调用", nil, false, budgetCalls(1000), true, ""},
	{"第 1001 次调用", nil, false, budgetCalls(1001), nil, "calls"},
	{"短路掉的一边不求值，不计", nil, false, "false && " + budgetCalls(1001), false, ""},
	{"case 没选中的值不求值，不计", nil, false, "case(true, 'hit', " + budgetCalls(1001) + ")", "hit", ""},
	{"次数先用完：那一次调用不执行，它的结果也不计入", budgetFull, false, budgetCalls(1000) + " && format('{0}', a.full)", nil, "calls"},

	// 模板：各个片段共用一份预算。混排渲染出的文本计入；整段是一个表达式时模板没有拼出新的字符串，不计
	{"整段是一个表达式的模板：只有里面的调用计入", budgetFull, true, "${{ " + budgetChain(4, "contains(format('{0}', a.full), 'v')") + " }}", true, ""},
	{"同样的调用，后面多一个字符成了混排：渲染出的文本也计入", budgetFull, true, "${{ " + budgetChain(4, "contains(format('{0}', a.full), 'v')") + " }}x", nil, "output"},
	{"混排模板：片段里的调用与渲染出的文本合计正好用完", budgetTail, true, strings.Repeat(budgetPart, 15) + strings.Replace(budgetPart, "a.q", "a.tail", 1), strings.Repeat("true", 16), ""},
	{"混排模板：多一个字符", budgetTail, true, strings.Repeat(budgetPart, 15) + strings.Replace(budgetPart, "a.q", "a.tail", 1) + "x", nil, "output"},
	{"混排模板：多一个片段", budgetQuarter, true, strings.Repeat(budgetPart, 16), nil, "output"},

	// 许多个「结果正好 1 MiB」的运算串在一起：第 5 个运算就到了总预算
	{"许多个各返回 1 MiB 的运算串在一起", budgetQuarter, false, budgetChain(677, "format('{0}{0}{0}{0}', a.q)"), nil, "output"},
}

var budgetRoots = map[string]bool{"a": true}

// budgetMessages：两种预算用完时的文案（与 Runner 一侧的相同）。
var budgetMessages = map[string]string{
	"calls":  "一次求值里的函数调用超过 1000 次",
	"output": "一次求值里产生的字符串合计太长了（上限 4194304 字节）",
}

// budgetContext：上下文根 a 下放给出的值。根名、键名与 Runner 一侧的测试相同，表里的表达式才能两边通用。
func budgetContext(values map[string]int) *Dict {
	items := make([]any, 0, 2*len(values))
	for name, size := range values {
		items = append(items, name, strings.Repeat("v", size))
	}
	return newDict("a", newDict(items...))
}

// budgetEval：在根 a 的上下文里求值一个表达式，返回结果与错误（不断言求值的结果）。
func budgetEval(t *testing.T, src string, context *Dict) (any, error) {
	t.Helper()
	return Evaluate(mustParse(t, src), context, unitStatusOK, budgetRoots, nil)
}

// budgetTemplate：在根 a 的上下文里求值一个模板，返回结果与错误（不断言求值的结果）。
func budgetTemplate(text string, context *Dict) (any, error) {
	return EvaluateTemplate(text, context, unitStatusOK, budgetRoots, nil)
}

// budgetCode：断言 err 是用完 kind 这一种预算（"calls" / "output"）的 argument 错误，文案与上限都写对了。
func budgetCode(t *testing.T, err error, what, kind string) {
	t.Helper()
	if err == nil {
		t.Fatalf("%s：想要总预算用完的 ExprError，结果正常返回", what)
	}
	if code := exprErrorCode(t, err, what); code != "argument" {
		t.Fatalf("%s：想要 argument 错误，得到 %s（%v）", what, code, err)
	}
	if text := exprErrorText(t, err, what); text != budgetMessages[kind] {
		t.Fatalf("%s：想要 %q，得到 %q", what, budgetMessages[kind], text)
	}
}

// budgetSame：结果与期望是否相同。期望是整数时，结果应当是一个正好这么长、内容全是 v 的字符串。
func budgetSame(got, want any) bool {
	switch want := want.(type) {
	case int:
		s, ok := got.(string)
		return ok && len(s) == want && strings.Trim(s, "v") == ""
	case string:
		s, ok := got.(string)
		return ok && s == want
	case bool:
		b, ok := got.(bool)
		return ok && b == want
	}
	return false
}

// budgetDescribe：结果或期望值的简短写法（字符串只写长度，不把上 MiB 的内容打印出来）。
func budgetDescribe(v any) string {
	if s, ok := v.(string); ok {
		return "字符串（" + strconv.Itoa(len(s)) + " 个字节）"
	}
	return pyRepr(v)
}

// TestExprBudgetRules：两边共用的用例表——计法、上限、报错条件与 Runner 一侧相同。
func TestExprBudgetRules(t *testing.T) {
	for _, c := range budgetCases {
		var got any
		var err error
		what := "用例「" + c.name + "」"
		if c.template {
			got, err = budgetTemplate(c.src, budgetContext(c.ctx))
		} else {
			got, err = budgetEval(t, c.src, budgetContext(c.ctx))
		}
		if c.wantErr != "" {
			budgetCode(t, err, what, c.wantErr)
			continue
		}
		if err != nil {
			t.Errorf("%s：应当正常返回，得到 %v", what, err)
		} else if !budgetSame(got, c.want) {
			t.Errorf("%s：期望 %s，得到 %s", what, budgetDescribe(c.want), budgetDescribe(got))
		}
	}
}

// ─────────────────────────────────────────────────────────────
// 上限的边界与「到上限就停」
// ─────────────────────────────────────────────────────────────

// TestExprCallBudget：正好 1000 次函数调用通过；第 1001 次是 argument 错误，文案写明是哪一种预算、上限多少。
func TestExprCallBudget(t *testing.T) {
	if got := evOK(t, budgetCalls(maxExprCalls), nil, Status{}); got != true {
		t.Fatalf("%d 次函数调用：想要 true，得到 %s", maxExprCalls, budgetDescribe(got))
	}
	budgetCode(t, evalError(t, budgetCalls(maxExprCalls+1)), "第 1001 次函数调用", "calls")
}

// TestExprCallBudgetCountsOnlyEvaluatedCalls：求值时走不到的调用不算——&& 短路掉的一边、case 没选中的值；
// 次数用完之后的那一次调用不执行，报的是「调用次数」。
func TestExprCallBudgetCountsOnlyEvaluatedCalls(t *testing.T) {
	if got := evOK(t, "false && "+budgetCalls(maxExprCalls+1), nil, Status{}); got != false {
		t.Fatalf("短路掉的一边：想要 false，得到 %s", budgetDescribe(got))
	}
	if got := evOK(t, "case(true, 'hit', "+budgetCalls(maxExprCalls+1)+")", nil, Status{}); got != "hit" {
		t.Fatalf("case 没选中的值：想要 hit，得到 %s", budgetDescribe(got))
	}
	_, err := budgetEval(t, budgetCalls(maxExprCalls)+" && format('{0}', a.full)", budgetContext(budgetFull))
	budgetCode(t, err, "次数先用完", "calls")
}

// TestExprOutputBudget：函数调用返回的字符串累计正好 4 MiB（四次调用各 1 MiB）通过；再多一个字节是 argument 错误。
func TestExprOutputBudget(t *testing.T) {
	if maxExprTotalOutput != 4*maxExprOutput {
		t.Fatalf("这个测试按「四个 1 MiB 的结果正好用完预算」写的：预算 %d，单个结果的上限 %d", maxExprTotalOutput, maxExprOutput)
	}
	ctx := budgetContext(budgetFull)
	four := budgetChain(4, "format('{0}', a.full)")
	got, err := budgetEval(t, four, ctx)
	if s, ok := got.(string); err != nil || !ok || len(s) != maxExprOutput {
		t.Fatalf("四次调用各返回 1 MiB：应当通过，err=%v，得到 %s", err, budgetDescribe(got))
	}
	_, err = budgetEval(t, four+" && format('x')", ctx)
	budgetCode(t, err, "四次调用各返回 1 MiB，再多一个字节", "output")
	_, err = budgetEval(t, budgetChain(5, "format('{0}', a.full)"), ctx)
	budgetCode(t, err, "五次调用各返回 1 MiB", "output")
}

// TestExprTemplateOutputBudget：模板的各个片段共用一份预算。整段是一个表达式时模板自己不拼字符串，后面的调用
// 返回了多少只有它们自己计入；后面多一个字符就成了混排，渲染出的文本也要计入。
func TestExprTemplateOutputBudget(t *testing.T) {
	ctx := budgetContext(budgetFull)
	single := "${{ " + budgetChain(4, "contains(format('{0}', a.full), 'v')") + " }}"
	if got, err := budgetTemplate(single, ctx); err != nil || got != true {
		t.Fatalf("整段是一个表达式的模板：应当返回 true，err=%v，得到 %s", err, budgetDescribe(got))
	}
	// 同样的四次调用（共 4 MiB），再加上渲染出的 truex（5 个字节）
	_, err := budgetTemplate(single+"x", ctx)
	budgetCode(t, err, "混排的模板", "output")
}

// TestExprBudgetIsPerEvaluation：预算按一次最外层求值计——下一次求值重新开始，条件求值也各有一份。
func TestExprBudgetIsPerEvaluation(t *testing.T) {
	for i := 1; i <= 3; i++ {
		if got := evOK(t, budgetCalls(maxExprCalls), nil, Status{}); got != true {
			t.Fatalf("第 %d 次求值：想要 true，得到 %s", i, budgetDescribe(got))
		}
		if got, err := EvaluateCondition(budgetCalls(maxExprCalls), NewDict(), unitStatusOK, JobConditionRoots, nil); err != nil || got != true {
			t.Fatalf("第 %d 次条件求值：想要 true，err=%v，得到 %t", i, err, got)
		}
	}
}

// TestExprOutputBudgetStopsEarly：677 个「结果正好 1 MiB」的 format 用 && 串起来（没有超过长度上限），第 5 个运算就到了总预算。
// 只给宽松的时间上限，慢机器上也不该误报。
func TestExprOutputBudgetStopsEarly(t *testing.T) {
	src := budgetChain(677, "format('{0}{0}{0}{0}', a.q)")
	if len(src) > maxExprLength {
		t.Fatalf("测试用的表达式应该在长度上限之内：%d 个字符", len(src))
	}
	start := time.Now()
	_, err := budgetEval(t, src, budgetContext(budgetQuarter))
	budgetCode(t, err, "677 个运算串在一起", "output")
	if d := time.Since(start); d > 2*time.Second {
		t.Fatalf("到总预算就该停，用了 %s", d)
	}
}
