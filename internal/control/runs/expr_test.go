package runs

// 表达式求值器的单测（原实现的单元测试的移植，不连库）——逐项钉住：字面量 / 取值 / 运算优先级 /
// 函数 / 状态函数 / 模板，以及与 Actions 一致、容易写错的几处规则（字符串字面量里反斜杠是普通字符、
// 不分大小写、比较前先转换类型、NaN 不等于任何值、&& || 返回操作数）。求不出来的表达式必须返回 ExprError——
// 不许猜成 true 也不许猜成 false。与另外两份实现共享的用例在 expr_corpus_test.go（语料）。

import (
	"errors"
	"math"
	"math/big"
	"strings"
	"testing"
)

var (
	unitStatusOK     = Status{Success: true}
	unitStatusFailed = Status{Failure: true}
)

// unitExprContext：单测用的上下文 CTX。
func unitExprContext() *Dict {
	return newDict(
		"github", newDict(
			"event_name", "push", "ref", "refs/heads/main",
			"event", newDict("action", "opened"),
			"pr", newDict("number", big.NewInt(7), "labels", &List{Items: []any{
				newDict("name", "bug"), newDict("name", "docs"),
			}}),
		),
		"needs", newDict("build", newDict("result", "failure", "outputs", newDict("ver", "1.2"))),
	)
}

// evOK：Python 测试里的 ev()——parse + evaluate；出错即测试失败（调用处断言的是「不该出错」）。
// context 为 nil 时用空上下文，status 为零值时用 success() 为真的状态。
func evOK(t *testing.T, src string, context *Dict, status Status) any {
	t.Helper()
	if context == nil {
		context = NewDict()
	}
	if status == (Status{}) {
		status = unitStatusOK
	}
	v, err := Evaluate(mustParse(t, src), context, status, JobConditionRoots, nil)
	if err != nil {
		t.Fatalf("evaluate(%q)：%v", src, err)
	}
	return v
}

// evErr：断言求值返回 ExprError，并给出它的错误类别码。
func evErr(t *testing.T, src string, context *Dict, status Status) string {
	t.Helper()
	if context == nil {
		context = NewDict()
	}
	if status == (Status{}) {
		status = unitStatusOK
	}
	node, err := Parse(src)
	if err != nil {
		return exprErrorCode(t, err, src)
	}
	_, err = Evaluate(node, context, status, JobConditionRoots, nil)
	if err == nil {
		t.Fatalf("evaluate(%q)：想要 ExprError，结果正常返回", src)
	}
	return exprErrorCode(t, err, src)
}

func exprErrorCode(t *testing.T, err error, src string) string {
	t.Helper()
	var ee *ExprError
	if !errors.As(err, &ee) {
		t.Fatalf("%s：想要 ExprError，得到 %T：%v", src, err, err)
	}
	return ee.Code
}

func exprErrorText(t *testing.T, err error, src string) string {
	t.Helper()
	var ee *ExprError
	if !errors.As(err, &ee) {
		t.Fatalf("%s：想要 ExprError，得到 %T：%v", src, err, err)
	}
	return ee.Msg
}

// condOK：evaluate_condition——出错即测试失败。
func condOK(t *testing.T, raw any, context *Dict, status Status) bool {
	t.Helper()
	if context == nil {
		context = NewDict()
	}
	if status == (Status{}) {
		status = unitStatusOK
	}
	got, err := EvaluateCondition(raw, context, status, JobConditionRoots, nil)
	if err != nil {
		t.Fatalf("evaluate_condition(%v)：%v", raw, err)
	}
	return got
}

// renderOK：render_template——出错即测试失败。
func renderOK(t *testing.T, text string, context *Dict) string {
	t.Helper()
	if context == nil {
		context = NewDict()
	}
	got, err := RenderTemplate(text, context, unitStatusOK, JobConditionRoots, nil)
	if err != nil {
		t.Fatalf("render_template(%q)：%v", text, err)
	}
	return got
}

// exprEq：Python 测试里的 `==`——按值模型的相等比；对象筛选的结果（_Filtered 是 list 的子类）按数组比。
func exprEq(got, want any) bool {
	if f, ok := got.(*filteredList); ok {
		got = &List{Items: f.items}
	}
	return pyEq(got, want)
}

// wantValue：断言求值结果等于 want。
func wantValue(t *testing.T, src string, context *Dict, status Status, want any) {
	t.Helper()
	if got := evOK(t, src, context, status); !exprEq(got, want) {
		t.Fatalf("%s = %s，想要 %s", src, pyRepr(got), pyRepr(want))
	}
}

// wantBool：断言求值结果是布尔 want（是 bool，不是别的真值 / 假值）。
func wantBool(t *testing.T, src string, context *Dict, status Status, want bool) {
	t.Helper()
	if got := evOK(t, src, context, status); got != want {
		t.Fatalf("%s = %s，想要 %t", src, pyRepr(got), want)
	}
}

func mustParse(t *testing.T, src string) *Node {
	t.Helper()
	node, err := Parse(src)
	if err != nil {
		t.Fatalf("parse(%q)：%v", src, err)
	}
	return node
}

// ── 字面量与取值 ────────────────────────────────────────────────

func TestExprLiterals(t *testing.T) {
	for _, c := range []struct {
		src  string
		want any
	}{
		{"true", true}, {"false", false}, {"null", nil},
		{"1", big.NewInt(1)}, {"2.5", 2.5}, {"0x1A", big.NewInt(26)}, {"-1", big.NewInt(-1)}, {"1e2", 100.0},
		{".5", 0.5}, {"-.5", -0.5}, {"1.", big.NewInt(1)}, {"0o17", big.NewInt(15)}, {"1e309", math.Inf(1)},
		{"toJSON(NaN)", "NaN"}, {"toJSON(Infinity)", "Infinity"}, {"toJSON(-Infinity)", "-Infinity"},
		{"toJSON(1e15)", "1E+15"}, {"toJSON(1e14)", "100000000000000"}, {"toJSON(1e-07)", "1E-07"},
		{"toJSON(1.0)", "1"}, {"toJSON(2.5)", "2.5"},
		{"'it''s'", "it's"}, {`"say ""hi"""`, `say "hi"`},
		{`'a\nb'`, `a\nb`}, // 反斜杠是普通字符：a、\、n、b 四个字符
	} {
		wantValue(t, c.src, nil, unitStatusOK, c.want)
	}
}

func TestExprNaNAndInfinityKeywordsAreCaseSensitive(t *testing.T) {
	if got, ok := evOK(t, "NaN", nil, unitStatusOK).(float64); !ok || !math.IsNaN(got) {
		t.Fatalf("NaN = %s，想要 NaN", pyRepr(got))
	}
	wantBool(t, "NaN == NaN", nil, unitStatusOK, false)
	wantBool(t, "NaN != NaN", nil, unitStatusOK, true)
	wantBool(t, "!NaN", nil, unitStatusOK, true)
	wantBool(t, "Infinity == 1e309", nil, unitStatusOK, true)
	for _, bad := range []string{"True", "nan", "infinity", "0X1A", "0b101", "1_000", "1..5", "+ 2", "-x"} {
		if code := evErr(t, bad, nil, unitStatusOK); code != "syntax" && code != "root" {
			t.Fatalf("%s 报的错误类别是 %s，应为 syntax 或 root", bad, code)
		}
	}
}

func TestExprContextLookupPaths(t *testing.T) {
	ctx := unitExprContext()
	wantValue(t, "github.event_name", ctx, unitStatusOK, "push")
	wantValue(t, "needs.build.result", ctx, unitStatusOK, "failure")
	wantValue(t, "needs['build'].outputs.ver", ctx, unitStatusOK, "1.2")
	wantValue(t, "github.pr.number", ctx, unitStatusOK, big.NewInt(7))
	wantValue(t, "github.pr.labels[1].name", ctx, unitStatusOK, "docs")
	wantValue(t, "github.pr.labels['1'].name", ctx, unitStatusOK, "docs")           // 数组下标先转成数字
	wantValue(t, "github.pr.labels[1.9].name", ctx, unitStatusOK, "docs")           // 向下取整
	wantValue(t, `github.event[fromJSON('"action"')]`, ctx, unitStatusOK, "opened") // 下标可以是表达式
}

func TestExprNamesAreCaseInsensitive(t *testing.T) {
	ctx := unitExprContext()
	wantValue(t, "GITHUB.event_name", ctx, unitStatusOK, "push")
	wantValue(t, "github.EVENT.ACTION", ctx, unitStatusOK, "opened")
	wantValue(t, "NEEDS.Build.Outputs.VER", ctx, unitStatusOK, "1.2")
	wantValue(t, "TOJSON(true)", nil, unitStatusOK, "true")
	wantBool(t, "Contains('abc', 'B')", nil, unitStatusOK, true)
	wantBool(t, "ALWAYS()", ctx, unitStatusFailed, true)
}

func TestExprEnvFirstLevelKeysAreCaseSensitiveOnlyWhenAsked(t *testing.T) {
	context := newDict("env", newDict("FOO", "1"))
	roots := keySet("env")
	look := func(src string, caseSensitive bool) any {
		t.Helper()
		var sensitive map[string]bool
		if caseSensitive {
			sensitive = roots
		}
		got, err := Evaluate(mustParse(t, src), context, unitStatusOK, roots, sensitive)
		if err != nil {
			t.Fatalf("evaluate(%q)：%v", src, err)
		}
		return got
	}
	want := func(src string, caseSensitive bool, expected any) {
		t.Helper()
		if got := look(src, caseSensitive); !exprEq(got, expected) {
			t.Fatalf("%s（区分大小写=%t）= %s，想要 %s", src, caseSensitive, pyRepr(got), pyRepr(expected))
		}
	}
	want("env.FOO", false, "1")
	want("env.foo", false, "1") // 默认不分大小写
	want("env.FOO", true, "1")
	want("env.foo", true, nil) // GitHub 的 env 在 Linux 工位上区分大小写
}

func TestExprMissingLookupIsNull(t *testing.T) {
	ctx := unitExprContext()
	wantValue(t, "github.nope", ctx, unitStatusOK, nil)
	wantValue(t, "github.pr.labels[9].name", ctx, unitStatusOK, nil)
	wantValue(t, "github.pr.labels[-1]", ctx, unitStatusOK, nil)
	wantValue(t, "github.pr.labels['x']", ctx, unitStatusOK, nil)
	wantValue(t, "github.pr['nope']", ctx, unitStatusOK, nil)
	wantValue(t, "github.event_name.x", ctx, unitStatusOK, nil)   // 字符串没有属性
	wantValue(t, "github.pr.labels.name", ctx, unitStatusOK, nil) // 数组没有属性
	wantValue(t, "('a').x", ctx, unitStatusOK, nil)               // 括号括起来的字面量可以取属性
}

func TestExprUnknownRootRejected(t *testing.T) {
	if code := evErr(t, "env.FOO", unitExprContext(), unitStatusOK); code != "root" {
		t.Fatalf("env.FOO 报的错误类别是 %s，应为 root", code)
	}
}

func TestExprObjectFilterAndDynamicIndex(t *testing.T) {
	ctx := unitExprContext()
	labels := &List{Items: []any{"bug", "docs"}}
	wantValue(t, "github.pr.labels[*].name", ctx, unitStatusOK, labels)
	wantValue(t, "github.pr.labels.*.name", ctx, unitStatusOK, labels)
	wantValue(t, "github.event.*", ctx, unitStatusOK, &List{Items: []any{"opened"}})
	wantValue(t, `fromJSON('{"a":1,"b":2}').*`, nil, unitStatusOK, &List{Items: []any{big.NewInt(1), big.NewInt(2)}})
	wantValue(t, `fromJSON('[{"n":1},null,{"m":2},5]').*.n`, nil, unitStatusOK, &List{Items: []any{big.NewInt(1)}})
	wantValue(t, "github.nope.*", ctx, unitStatusOK, &List{}) // 基值不是集合：得到空数组
	wantBool(t, "contains(github.pr.labels[*].name, 'bug')", ctx, unitStatusOK, true)
}

// ── 运算 ────────────────────────────────────────────────────────

func TestExprOperatorPrecedence(t *testing.T) {
	wantBool(t, "!false && true || false", nil, unitStatusOK, true)
	wantBool(t, "1 < 2 && 2 < 3", nil, unitStatusOK, true)
	wantBool(t, "1 < 2 && 3 < 2", nil, unitStatusOK, false)
	wantBool(t, "false || true && false", nil, unitStatusOK, false) // && 比 || 紧
	wantBool(t, "(false || true) && true", nil, unitStatusOK, true)
	wantBool(t, "!!'x'", nil, unitStatusOK, true)
	wantBool(t, "!null", nil, unitStatusOK, true)
	wantBool(t, "!''", nil, unitStatusOK, true)
	wantBool(t, "!0", nil, unitStatusOK, true)
}

func TestExprComparisonsChainLeftToRight(t *testing.T) {
	wantBool(t, "1 < 2 == true", nil, unitStatusOK, true) // 先算 1 < 2
	wantBool(t, "1 == 1 == true", nil, unitStatusOK, true)
	wantBool(t, "1 < 2 < 3", nil, unitStatusOK, true)
	wantBool(t, "1 == 2 != false", nil, unitStatusOK, false)
}

func TestExprLogicReturnsOperandValueNotBool(t *testing.T) {
	wantValue(t, "'x' || 'y'", nil, unitStatusOK, "x")
	wantValue(t, "null || 'y'", nil, unitStatusOK, "y")
	wantValue(t, "'a' && 'b'", nil, unitStatusOK, "b")
	wantValue(t, "false && 'b'", nil, unitStatusOK, false)
	wantValue(t, "0 || 'z'", nil, unitStatusOK, "z")
}

func TestExprShortCircuitDoesNotEvaluateRightSide(t *testing.T) {
	// 右边是会报错的表达式；短路了就不会碰到
	wantBool(t, "false && fromJSON('{bad')", nil, unitStatusOK, false)
	wantValue(t, "'a' || fromJSON('{bad')", nil, unitStatusOK, "a")
	wantValue(t, "format('{0}', 'a', fromJSON('{bad'))", nil, unitStatusOK, "a") // format 用不到的参数不求值
	wantValue(t, "case(false, fromJSON('{bad'), true, 'ok', 'd')", nil, unitStatusOK, "ok")
}

func TestExprStringCompareIsCaseInsensitive(t *testing.T) {
	wantBool(t, "'ABC' == 'abc'", nil, unitStatusOK, true)
	wantBool(t, "'ABC' != 'abc'", nil, unitStatusOK, false)
	wantBool(t, "'b' >= 'A'", nil, unitStatusOK, true)
	wantBool(t, "'b' < 'A'", nil, unitStatusOK, false)
	wantBool(t, "'B' <= 'b'", nil, unitStatusOK, true)
	wantBool(t, "'10' < '9'", nil, unitStatusOK, true)
}

func TestExprLooseEquality(t *testing.T) {
	wantBool(t, "null == 0", nil, unitStatusOK, true)
	wantBool(t, "null == ''", nil, unitStatusOK, true) // 两边都转成 0
	wantBool(t, "null == false", nil, unitStatusOK, true)
	wantBool(t, "true == 1", nil, unitStatusOK, true)
	wantBool(t, "'1' == 1", nil, unitStatusOK, true)
	wantBool(t, "'abc' == 1", nil, unitStatusOK, false) // 字符串解析不成数字是 NaN
	wantBool(t, "'abc' != 1", nil, unitStatusOK, true)
	wantBool(t, "null == null", nil, unitStatusOK, true)
	wantBool(t, "fromJSON('[1]') == 1", nil, unitStatusOK, false)
	wantBool(t, "fromJSON('[1]') == fromJSON('[1]')", nil, unitStatusOK, false) // 两个数组不是同一个对象
	wantBool(t, "true == 'true'", nil, unitStatusOK, false)
}

func TestExprCompareWithNonNumericStringIsFalse(t *testing.T) {
	wantBool(t, "'abc' < 5", nil, unitStatusOK, false)
	wantBool(t, "'abc' >= 5", nil, unitStatusOK, false)
	wantBool(t, "NaN < 1", nil, unitStatusOK, false)
	wantBool(t, "NaN >= NaN", nil, unitStatusOK, false)
	wantBool(t, "null < 1", nil, unitStatusOK, true)
	wantBool(t, "false < true", nil, unitStatusOK, true)
}

// ── 函数 ────────────────────────────────────────────────────────

func TestExprStringFunctions(t *testing.T) {
	wantBool(t, "contains('Hello World', 'LLO W')", nil, unitStatusOK, true)
	wantBool(t, "contains('Hello', '')", nil, unitStatusOK, true)
	wantBool(t, "contains('Hello', 'x')", nil, unitStatusOK, false)
	wantBool(t, "contains(1200, '20')", nil, unitStatusOK, true) // 两边都是标量时转成文本
	wantBool(t, "startsWith('Hello', 'he')", nil, unitStatusOK, true)
	wantBool(t, "endsWith('Hello', 'LO')", nil, unitStatusOK, true)
	wantBool(t, "endsWith('Hello', 'x')", nil, unitStatusOK, false)
	wantBool(t, "startsWith('Hello', 1)", nil, unitStatusOK, false) // 有一边不是标量：为假，不报错
}

func TestExprContainsOnArrays(t *testing.T) {
	wantBool(t, `contains(fromJSON('["x","y"]'), 'Y')`, nil, unitStatusOK, true)
	wantBool(t, "contains(fromJSON('[1,2]'), '2')", nil, unitStatusOK, true) // 宽松相等
	wantBool(t, "contains(fromJSON('[]'), 'x')", nil, unitStatusOK, false)
}

func TestExprFormatJoinJSON(t *testing.T) {
	ctx := unitExprContext()
	wantValue(t, "format('{0} and {{}}', 'x')", nil, unitStatusOK, "x and {}")
	wantValue(t, "format('{{{{ {0} }}}}', 'a')", nil, unitStatusOK, "{{ a }}")
	wantValue(t, "format('{0}', github.pr.labels)", ctx, unitStatusOK, "Array")
	wantValue(t, "format('{0}', github.pr)", ctx, unitStatusOK, "Object")
	wantValue(t, "format('{0}', null)", nil, unitStatusOK, "")
	wantValue(t, `join(fromJSON('["a","b"]'), '-')`, nil, unitStatusOK, "a-b")
	wantValue(t, "join(fromJSON('[1,2]'))", nil, unitStatusOK, "1,2")
	wantValue(t, "join('abc')", nil, unitStatusOK, "abc") // 标量：它的文本
	wantValue(t, "join(fromJSON('[]'), '-')", nil, unitStatusOK, "")
	wantValue(t, "toJSON(github.pr.labels[0])", ctx, unitStatusOK, "{\n  \"name\": \"bug\"\n}")
	wantValue(t, `toJSON(fromJSON('{"b":1,"a":[1,2]}'))`, nil, unitStatusOK,
		"{\n  \"b\": 1,\n  \"a\": [\n    1,\n    2\n  ]\n}")
	wantValue(t, "toJSON(fromJSON('[]'))", nil, unitStatusOK, "[]")
	wantValue(t, "toJSON(fromJSON('{}'))", nil, unitStatusOK, "{}")
	wantValue(t, `fromJSON('{"k": 2}').k`, nil, unitStatusOK, big.NewInt(2)) // 函数结果还能继续取属性
	wantValue(t, "toJSON(null)", nil, unitStatusOK, "null")
	wantValue(t, "fromJSON(5)", nil, unitStatusOK, big.NewInt(5)) // 参数先转成文本
}

func TestExprCaseFunction(t *testing.T) {
	wantValue(t, "case(false, 1, true, 2, 3)", nil, unitStatusOK, big.NewInt(2))
	wantValue(t, "case(true, 1, false, 2, 3)", nil, unitStatusOK, big.NewInt(1))
	wantValue(t, "case(false, 1, false, 2, 'd')", nil, unitStatusOK, "d")
	wantValue(t, "case(true, 'x', 'y')", nil, unitStatusOK, "x")
}

func TestExprFunctionArgumentErrors(t *testing.T) {
	for _, bad := range []string{
		"format()", "format('{0}')", "format('}')", "format('{-1}', 'x')",
		"fromJSON('not json')", "fromJSON(null)", "success(1)", "contains('a')",
		"join('a', ',', 'b')", "toJSON()", "case(true, 1, false, 2)", "case(true, 1)",
		"case(1, 'a', 'b')",
	} {
		if code := evErr(t, bad, nil, unitStatusOK); code != "argument" {
			t.Fatalf("%s 报的错误类别是 %s，应为 argument", bad, code)
		}
	}
}

func TestExprUnknownFunctionRejected(t *testing.T) {
	// 控制面不计算文件摘要：hashFiles 当作不认识的函数（Runner 上才有）
	if code := evErr(t, "hashFiles('**/*.py')", nil, unitStatusOK); code != "function" {
		t.Fatalf("hashFiles 报的错误类别是 %s，应为 function", code)
	}
}

func TestExprErrorsInUnevaluatedBranchesAreStillFoundStatically(t *testing.T) {
	// 整棵表达式先校验再求值：写错的上下文名即使求值时走不到也会报出来
	if code := evErr(t, "case(true, 'a', nope.x)", nil, unitStatusOK); code != "root" {
		t.Fatalf("case(true, 'a', nope.x) 报的错误类别是 %s，应为 root", code)
	}
}

// ── 语法错误 ────────────────────────────────────────────────────

func TestExprSyntaxErrors(t *testing.T) {
	for _, src := range []string{
		"'abc",  // 字符串没闭合
		"a @ b", // 不认识的字符
		"a . 1", // . 后面不是属性名
		"a[1",   // 下标没有收尾
		"(a b)", // 多余的内容
		"a & b", // 单个 & 不认识
		"1 + 2", // 没有算术
		"a - b",
		"1 * 2",
		"'a'.b", // 字面量后面不能直接取属性
		"null.x",
		"", // 空表达式
		"   ",
	} {
		_, err := Parse(src)
		if err == nil {
			t.Fatalf("parse(%q)：想要 ExprError，结果解析成功", src)
		}
		if code := exprErrorCode(t, err, src); code != "syntax" {
			t.Fatalf("parse(%q) 报的错误类别是 %s，应为 syntax", src, code)
		}
	}
}

func TestExprDepthAndLengthLimits(t *testing.T) {
	if _, err := Parse(strings.Repeat("(", maxExprDepth+2) + "1" + strings.Repeat(")", maxExprDepth+2)); err == nil {
		t.Fatalf("嵌套 %d 层：想要 ExprError，结果解析成功", maxExprDepth+2)
	} else {
		exprErrorCode(t, err, "嵌套过深")
	}
	if _, err := Parse("1" + strings.Repeat(" ", maxExprLength)); err == nil {
		t.Fatal("超过长度上限：想要 ExprError，结果解析成功")
	} else {
		exprErrorCode(t, err, "超长")
	}
	mustParse(t, strings.Repeat("(", maxExprDepth-2)+"1"+strings.Repeat(")", maxExprDepth-2)) // 没到上限的可以
}

func TestExprParseRejectsNonString(t *testing.T) {
	if _, err := Parse(3); err == nil {
		t.Fatal("parse(3)：想要 ExprError，结果解析成功")
	} else {
		exprErrorCode(t, err, "3")
	}
}

// ── parse_condition：if 的三种写法 ───────────────────────────────

func TestExprParseConditionAcceptsThreeForms(t *testing.T) {
	ctx := unitExprContext()
	for _, raw := range []any{true, false} {
		node, err := ParseCondition(raw)
		if err != nil {
			t.Fatalf("parse_condition(%v)：%v", raw, err)
		}
		if node.Kind != "literal" || node.Value != raw {
			t.Fatalf("parse_condition(%v) 得到 %s/%v，想要字面量 %v", raw, node.Kind, node.Value, raw)
		}
	}
	if !condOK(t, "github.event_name == 'push'", ctx, unitStatusOK) {
		t.Fatal("裸表达式应为真")
	}
	if !condOK(t, "${{ github.event_name == 'push' }}", ctx, unitStatusOK) {
		t.Fatal("带空格的 ${{ }} 写法应为真")
	}
	if !condOK(t, "${{github.event_name == 'push'}}", ctx, unitStatusOK) {
		t.Fatal("不带空格的 ${{ }} 写法应为真")
	}
}

func TestExprParseConditionRejectsMixedInterpolation(t *testing.T) {
	_, err := ParseCondition("run-${{ github.ref }}")
	if err == nil {
		t.Fatal("混排写法：想要 ExprError")
	}
	if code := exprErrorCode(t, err, "混排"); code != "mixed" {
		t.Fatalf("混排写法报的错误类别是 %s，应为 mixed", code)
	}
}

func TestExprParseConditionRejectsBadInput(t *testing.T) {
	for _, raw := range []any{"", "   ", 3, nil, "${{ }}"} {
		if _, err := ParseCondition(raw); err == nil {
			t.Fatalf("parse_condition(%v)：想要 ExprError", raw)
		} else {
			exprErrorCode(t, err, "")
		}
	}
}

// ── 状态函数与自动 success() ─────────────────────────────────────

func TestExprStatusFunctions(t *testing.T) {
	ctx := unitExprContext()
	cancelled := Status{Cancelled: true}
	wantBool(t, "success()", ctx, unitStatusOK, true)
	wantBool(t, "success()", ctx, unitStatusFailed, false)
	wantBool(t, "failure()", ctx, unitStatusOK, false)
	wantBool(t, "failure()", ctx, unitStatusFailed, true)
	wantBool(t, "cancelled()", ctx, cancelled, true)
	wantBool(t, "always()", ctx, unitStatusFailed, true)
}

func TestExprUsesStatusFunctionIsStatic(t *testing.T) {
	// 必须静态扫 AST，不能靠「求值时有没有调到」——false && failure() 短路后根本不会调
	for raw, want := range map[string]bool{
		"always() && x":      true,
		"false && failure()": true,
		"!cancelled()":       true,
		"ALWAYS() && x":      true,
		"x == 'a'":           false,
	} {
		if got := UsesStatusFunction(mustParseCondition(t, raw)); got != want {
			t.Fatalf("uses_status_function(%q) = %t，想要 %t", raw, got, want)
		}
	}
	if UsesStatusFunction(mustParseCondition(t, true)) {
		t.Fatal("布尔字面量不含状态函数")
	}
}

func mustParseCondition(t *testing.T, raw any) *Node {
	t.Helper()
	node, err := ParseCondition(raw)
	if err != nil {
		t.Fatalf("parse_condition(%v)：%v", raw, err)
	}
	return node
}

func TestExprConditionWithoutStatusFunctionImpliesSuccess(t *testing.T) {
	ctx := unitExprContext()
	// 依赖失败时，不含状态函数的条件一律不放行——与 Actions 的 `success() && (...)` 一致
	if condOK(t, "github.event_name == 'push'", ctx, unitStatusFailed) {
		t.Fatal("依赖失败：不含状态函数的条件不应放行")
	}
	if condOK(t, "true", ctx, unitStatusFailed) {
		t.Fatal("依赖失败：true 不应放行")
	}
	if !condOK(t, "always()", ctx, unitStatusFailed) {
		t.Fatal("always() 在依赖失败时也应放行")
	}
	if !condOK(t, "${{ always() && github.event_name == 'push' }}", ctx, unitStatusFailed) {
		t.Fatal("always() && github.event_name == 'push' 应为真")
	}
	if condOK(t, "always() && github.event_name == 'pull_request'", ctx, unitStatusFailed) {
		t.Fatal("always() && github.event_name == 'pull_request' 应为假")
	}
	if condOK(t, "failure()", ctx, unitStatusOK) {
		t.Fatal("依赖成功时 failure() 应为假")
	}
	if !condOK(t, "failure()", ctx, unitStatusFailed) {
		t.Fatal("依赖失败时 failure() 应为真")
	}
}

func TestExprConditionReturnsBool(t *testing.T) {
	// evaluate_condition 的返回值就是 bool 类型
	if !condOK(t, "'x'", unitExprContext(), unitStatusOK) {
		t.Fatal("'x' 应为真")
	}
	if condOK(t, "null", unitExprContext(), unitStatusOK) {
		t.Fatal("null 应为假")
	}
}

// ── 字符串模板 ──────────────────────────────────────────────────

func TestExprRenderTemplate(t *testing.T) {
	ctx := unitExprContext()
	for text, want := range map[string]string{
		"plain text":                   "plain text",
		"run-${{ github.event_name }}": "run-push",
		"${{ github.event_name }}":     "push",
		"n=${{ fromJSON('1e-06') }}":   "n=1E-06",
		"${{ 'it''s }} ok' }}":         "it's }} ok", // 字符串里的 }} 不结束表达式
		"${{ 'a}}b' }}":                "a}}b",
		"x ${{ github.pr.labels }}":    "x Array", // 混排：转成文本
		"${{ github.pr }}!":            "Object!",
		"a${{ github.nope }}b":         "ab",
		"$ {{ github.event_name }}":    "$ {{ github.event_name }}", // 不是表达式
	} {
		if got := renderOK(t, text, ctx); got != want {
			t.Errorf("render_template(%q) = %q，应为 %q", text, got, want)
		}
	}
}

func TestExprEvaluateTemplateKeepsTypeForSingleExpression(t *testing.T) {
	evaluate := func(text string, context *Dict) any {
		t.Helper()
		got, err := EvaluateTemplate(text, context, unitStatusOK, JobConditionRoots, nil)
		if err != nil {
			t.Fatalf("evaluate_template(%q)：%v", text, err)
		}
		return got
	}
	ctx := unitExprContext()
	if got := evaluate("${{ fromJSON('[1]') }}", NewDict()); !exprEq(got, &List{Items: []any{big.NewInt(1)}}) {
		t.Fatalf("fromJSON('[1]') = %s，应为数组 [1]", pyRepr(got))
	}
	github, _ := dGet(ctx, "github").(*Dict)
	pr, _ := dGet(github, "pr").(*Dict)
	if got := evaluate("${{ github.pr }}", ctx); !exprEq(got, pr) {
		t.Fatalf("github.pr = %s，应为上下文里的那个对象", pyRepr(got))
	}
	if got := evaluate("${{ fromJSON('1.0') }}", NewDict()); !exprEq(got, big.NewInt(1)) {
		t.Fatalf("fromJSON('1.0') = %s，应为 1", pyRepr(got))
	}
	if got := evaluate("${{ github.event_name }}", ctx); !exprEq(got, "push") {
		t.Fatalf("github.event_name = %s，应为 push", pyRepr(got))
	}
}

func TestExprRenderTemplateRejectsArrayOrObjectResult(t *testing.T) {
	ctx := unitExprContext()
	for _, text := range []string{"${{ github.pr.labels }}", "${{ github.pr }}", "${{ github.pr.labels[*].name }}"} {
		_, err := RenderTemplate(text, ctx, unitStatusOK, JobConditionRoots, nil)
		if err == nil {
			t.Fatalf("render_template(%q)：想要 ExprError，结果正常返回", text)
		}
		if code := exprErrorCode(t, err, text); code != "argument" {
			t.Fatalf("render_template(%q) 报的错误类别是 %s，应为 argument", text, code)
		}
	}
}

func TestExprTemplateSyntaxErrors(t *testing.T) {
	for _, text := range []string{`${{ 'it\'s }} ok' }}`, "${{ 1 + }}", "no closing ${{ ", "${{ }}"} {
		_, err := RenderTemplate(text, unitExprContext(), unitStatusOK, JobConditionRoots, nil)
		if err == nil {
			t.Fatalf("render_template(%q)：想要 ExprError，结果正常返回", text)
		}
		if code := exprErrorCode(t, err, text); code != "syntax" {
			t.Fatalf("render_template(%q) 报的错误类别是 %s，应为 syntax", text, code)
		}
	}
}

// ── validate：编译期把关 ─────────────────────────────────────────

func TestExprValidateReportsUnknownRootsAndFunctions(t *testing.T) {
	err := Validate(mustParse(t, "env.A == runner.os"), JobConditionRoots)
	if err == nil {
		t.Fatal("env / runner 不是允许的根")
	}
	if code := exprErrorCode(t, err, "env.A == runner.os"); code != "root" {
		t.Fatalf("env / runner 报的错误类别是 %s，应为 root", code)
	}
	if msg := exprErrorText(t, err, "env.A == runner.os"); !strings.Contains(msg, "env, runner") {
		t.Fatalf("文案里没有「env, runner」：%s", msg)
	}
	err = Validate(mustParse(t, "toLower('x')"), JobConditionRoots)
	if err == nil {
		t.Fatal("toLower 不在支持的函数里")
	}
	if code := exprErrorCode(t, err, "toLower('x')"); code != "function" {
		t.Fatalf("toLower 报的错误类别是 %s，应为 function", code)
	}
	if err := Validate(mustParse(t, "needs.build.result == 'success'"), JobConditionRoots); err != nil {
		t.Fatalf("needs 是允许的根：%v", err)
	}
	if err := Validate(mustParse(t, "GITHUB.x"), JobConditionRoots); err != nil { // 上下文名不分大小写
		t.Fatalf("GITHUB 是允许的根：%v", err)
	}
}

func TestExprCollectRoots(t *testing.T) {
	want := []string{"github", "inputs", "needs"}
	if got := Roots(mustParse(t, "github.a == needs.b.c || inputs.d")); strings.Join(got, ",") != strings.Join(want, ",") {
		t.Fatalf("collect_roots = %v，想要 %v", got, want)
	}
	if got := Roots(mustParse(t, "1 == 1")); len(got) != 0 {
		t.Fatalf("1 == 1 不引用任何根，得到 %v", got)
	}
	want = []string{"github", "needs"}
	if got := Roots(mustParse(t, "github[needs.x]")); strings.Join(got, ",") != strings.Join(want, ",") {
		t.Fatalf("collect_roots = %v，想要 %v", got, want)
	}
}
