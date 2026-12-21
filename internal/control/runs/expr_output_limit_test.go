package runs

// 字符串结果的上限（maxExprOutput）：format、join、toJSON 与字符串模板的结果都不能超过它，超过是 argument 错误。
// 判断放在拼之前或边拼边判断，不会先拼出超长的字符串再判断。与 Runner 一侧（pkg/expr）的口径相同。

import (
	"math/big"
	"math/rand"
	"strings"
	"testing"

	"github.com/OpenHarmonyPCDeveloper/ohpcd-kernel/py"
)

// nestedFormat：把 'x' 套 layers 层 format('{0}{0}{0}{0}', …)，每层放大四倍。
func nestedFormat(layers int) string {
	src := "'x'"
	for i := 0; i < layers; i++ {
		src = "format('{0}{0}{0}{0}', " + src + ")"
	}
	return src
}

// nestedToJSON：把一个由 quotes 个双引号组成的字符串字面量套 layers 层 tojson——每层把引号与反斜杠再转义一遍，
// 引号多的字符串每层大约长一倍。
func nestedToJSON(layers, quotes int) string {
	src := "'" + strings.Repeat(`"`, quotes) + "'"
	for i := 0; i < layers; i++ {
		src = "tojson(" + src + ")"
	}
	return src
}

// limitContext：把给出的键值放进上下文的 github.event 之下。
func limitContext(values ...any) *Dict {
	return newDict("github", newDict("event", newDict(values...)))
}

func outputLimitCode(t *testing.T, err error, what string) string {
	t.Helper()
	code := exprErrorCode(t, err, what)
	if code != "argument" {
		t.Fatalf("%s：想要 argument 错误，得到 %s（%v）", what, code, err)
	}
	if !strings.Contains(exprErrorText(t, err, what), "1048576") {
		t.Fatalf("%s：错误文案里应当写明上限的字节数，得到 %q", what, err)
	}
	return code
}

// TestExprFormatOutputLimit：嵌套的 format 第 10 层正好等于上限、通过；第 11 层超过上限，是 argument 错误。
func TestExprFormatOutputLimit(t *testing.T) {
	got, ok := evOK(t, nestedFormat(10), nil, Status{}).(string)
	if !ok || len(got) != maxExprOutput {
		t.Fatalf("嵌套 10 层的 format：想要 %d 个字节，得到 %d", maxExprOutput, len(got))
	}
	outputLimitCode(t, evalError(t, nestedFormat(11)), nestedFormat(11))
}

// evalError：求值一个表达式，断言它出错，并返回这个错误。
func evalError(t *testing.T, src string) error {
	t.Helper()
	_, err := Evaluate(mustParse(t, src), NewDict(), unitStatusOK, JobConditionRoots, nil)
	if err == nil {
		t.Fatalf("evaluate(%q)：想要 ExprError，结果正常返回", src)
	}
	return err
}

// TestExprFormatStopsBeforeBuilding：格式串里把一个很大的值引用了很多次——写满上限就停，不会先把结果整个拼出来。
func TestExprFormatStopsBeforeBuilding(t *testing.T) {
	big := strings.Repeat("b", maxExprOutput/2+1)
	value := func() (any, error) { return big, nil }
	_, err := formatString(strings.Repeat("{0}", 2000000), []func() (any, error){value})
	outputLimitCode(t, err, "format with two million references")
}

// TestExprFormatOutputBoundary：结果正好等于上限时通过，多一个字节是 argument 错误。
func TestExprFormatOutputBoundary(t *testing.T) {
	exact := strings.Repeat("a", maxExprOutput/2)
	value := func() (any, error) { return exact, nil }
	got, err := formatString("{0}{0}", []func() (any, error){value})
	if err != nil || len(got) != maxExprOutput {
		t.Fatalf("结果正好等于上限时应当通过：err=%v，长度 %d", err, len(got))
	}
	over := strings.Repeat("a", maxExprOutput/2+1)
	bigger := func() (any, error) { return over, nil }
	_, err = formatString("{0}{0}", []func() (any, error){bigger})
	outputLimitCode(t, err, "format one byte over")
	// 字面量与参数的文本都算在结果里
	_, err = formatString("x{0}{0}", []func() (any, error){value})
	outputLimitCode(t, err, "format with a literal")
}

// TestExprFormatArgumentEvaluatedOnce：反复引用的参数只求值一次，用不到的参数不求值。
func TestExprFormatArgumentEvaluatedOnce(t *testing.T) {
	calls := [3]int{}
	counting := func(i int) func() (any, error) {
		return func() (any, error) { calls[i]++; return "ab", nil }
	}
	thunks := []func() (any, error){counting(0), counting(1), counting(2)}
	got, err := formatString("{0}{0}{0}{2}{2}", thunks)
	if err != nil || got != "ababababab" {
		t.Fatalf("format 的结果不对：err=%v，得到 %q", err, got)
	}
	if calls != [3]int{1, 0, 1} {
		t.Fatalf("各参数的求值次数：想要 [1 0 1]，得到 %v", calls)
	}
}

// TestExprJoinOutputLimit：join 的结果长度是各项与分隔符的总和；正好等于上限通过，多一个字符是 argument 错误。
func TestExprJoinOutputLimit(t *testing.T) {
	pair := func() (any, error) { return &List{Items: []any{"1", "2"}}, nil }
	separator := func(n int) func() (any, error) {
		return func() (any, error) { return strings.Repeat("-", n), nil }
	}
	// 两项各 1 个字符，分隔符 maxExprOutput-2 个字符：1 + (maxExprOutput-2) + 1
	got, err := callFunction("join", []func() (any, error){pair, separator(maxExprOutput - 2)}, Status{})
	if text, ok := got.(string); err != nil || !ok || len(text) != maxExprOutput {
		t.Fatalf("结果正好等于上限时应当通过：err=%v，得到 %v", err, got)
	}
	_, err = callFunction("join", []func() (any, error){pair, separator(maxExprOutput - 1)}, Status{})
	outputLimitCode(t, err, "join one byte over")

	// 项多、分隔符长：拼之前就判断。这两项要是先拼再判断，会先拼出 40 MB。
	many := func() (any, error) {
		return &List{Items: make([]any, 20000)}, nil
	}
	_, err = callFunction("join", []func() (any, error){many, separator(2048)}, Status{})
	outputLimitCode(t, err, "join with a long separator")

	// 没有分隔符参数时按逗号连接，同样受上限约束：项数比上限多，逗号就比上限多
	ctx := limitContext("items", &List{Items: make([]any, maxExprOutput+2)})
	_, err = Evaluate(mustParse(t, "join(github.event.items)"), ctx, unitStatusOK, JobConditionRoots, nil)
	outputLimitCode(t, err, "join with the default separator")
}

// TestExprToJSONOutputLimit：字符串加上两端的引号正好等于上限时通过，多一个字节是 argument 错误；
// 数组每拼进一项判断一次；嵌套的 tojson 超过上限时是 argument 错误。
func TestExprToJSONOutputLimit(t *testing.T) {
	text, err := toJSONText(strings.Repeat("c", maxExprOutput-2), 0)
	if err != nil || len(text) != maxExprOutput {
		t.Fatalf("结果正好等于上限时应当通过：err=%v，长度 %d", err, len(text))
	}
	_, err = toJSONText(strings.Repeat("c", maxExprOutput-1), 0)
	outputLimitCode(t, err, "toJSON one byte over")

	// 两项的数组：每项是「两个空格的缩进 + 带引号的内容」，项之间是逗号和换行，两端是方括号和换行，固定占 14 个字节
	per := (maxExprOutput - 14) / 2
	two := func(size int) *List {
		item := strings.Repeat("d", size)
		return &List{Items: []any{item, item}}
	}
	if text, err = toJSONText(two(per), 0); err != nil || len(text) != maxExprOutput {
		t.Fatalf("两项的数组：err=%v，长度 %d（想要 %d）", err, len(text), maxExprOutput)
	}
	_, err = toJSONText(two(per+1), 0)
	outputLimitCode(t, err, "toJSON of a long array")

	// 嵌套：6 层还在上限之内，7 层超过
	if _, err = Evaluate(mustParse(t, nestedToJSON(6, 10000)), NewDict(), unitStatusOK, JobConditionRoots, nil); err != nil {
		t.Fatalf("嵌套 6 层的 tojson 应当通过：%v", err)
	}
	outputLimitCode(t, evalError(t, nestedToJSON(7, 10000)), "toJSON nested seven times")
}

// TestExprTemplateOutputLimit：整段是一个表达式时，结果字符串不能超过上限（数组、对象不受影响）；
// 与文字混排时按同样的上限判断。
func TestExprTemplateOutputLimit(t *testing.T) {
	exact := strings.Repeat("e", maxExprOutput)
	ctx := limitContext(
		"exact", exact, "over", exact+"!", "half", exact[:maxExprOutput/2],
		"labels", &List{Items: []any{"bug"}},
	)
	got, err := EvaluateTemplate("${{ github.event.exact }}", ctx, unitStatusOK, JobConditionRoots, nil)
	if text, ok := got.(string); err != nil || !ok || len(text) != maxExprOutput {
		t.Fatalf("结果正好等于上限时应当通过：err=%v，得到 %s", err, pyRepr(got))
	}
	_, err = EvaluateTemplate("${{ github.event.over }}", ctx, unitStatusOK, JobConditionRoots, nil)
	outputLimitCode(t, err, "a single expression one byte over")
	_, err = RenderTemplate("${{ github.event.over }}", ctx, unitStatusOK, JobConditionRoots, nil)
	outputLimitCode(t, err, "render of a single expression one byte over")

	// 与文字混排：两段正好等于上限；前面多一个字符就超过
	if text := renderOK(t, "${{ github.event.half }}${{ github.event.half }}", ctx); len(text) != maxExprOutput {
		t.Fatalf("混排模板：想要 %d 个字节，得到 %d", maxExprOutput, len(text))
	}
	_, err = EvaluateTemplate("x${{ github.event.half }}${{ github.event.half }}", ctx, unitStatusOK, JobConditionRoots, nil)
	outputLimitCode(t, err, "a mixed template one byte over")

	// 结果是数组或对象时不受这个限制
	got, err = EvaluateTemplate("${{ github.event.labels }}", ctx, unitStatusOK, JobConditionRoots, nil)
	if err != nil || !isExprList(got) {
		t.Fatalf("结果是数组的模板应当原样返回数组：err=%v，得到 %s", err, pyRepr(got))
	}
}

// dedupeKeysReference：dedupeKeys 改之前的写法（每写入一个键都把已有的键扫一遍），用来核对新写法的结果没有变。
func dedupeKeysReference(v any) any {
	switch x := v.(type) {
	case *List:
		items := make([]any, len(x.Items))
		for i, item := range x.Items {
			items[i] = dedupeKeysReference(item)
		}
		return &List{Items: items}
	case *Dict:
		out := NewDict()
		for i, key := range x.keys {
			item := dedupeKeysReference(x.vals[i])
			low := py.Lower(pyStr(key))
			replaced := false
			for j, name := range out.keys {
				if py.Lower(pyStr(name)) == low {
					out.vals[j] = item
					replaced = true
					break
				}
			}
			if !replaced {
				_ = out.Set(key, item)
			}
		}
		return out
	}
	return v
}

// TestDedupeKeysMatchesReference：fromJSON 的结果里只差大小写的键算同一个（后写入的生效，保留先写入的写法）；
// 随机对象上的结果与参考实现 dedupeKeysReference 逐个相同。
func TestDedupeKeysMatchesReference(t *testing.T) {
	merged := dedupeKeys(newDict("A", big.NewInt(1), "a", big.NewInt(2), "b", big.NewInt(3)))
	if !pyEq(merged, newDict("A", big.NewInt(2), "b", big.NewInt(3))) {
		t.Fatalf("只差大小写的键应当合并成一个、后写入的生效：%s", pyRepr(merged))
	}
	names := []string{"a", "A", "ab", "AB", "Ab", "aB", "b", "Key", "kEY", "x.y"}
	rng := rand.New(rand.NewSource(20261212))
	for round := 0; round < 400; round++ {
		d := NewDict()
		for i, n := 0, rng.Intn(30); i < n; i++ {
			_ = d.Set(names[rng.Intn(len(names))], big.NewInt(int64(i)))
		}
		wrapped := &List{Items: []any{d, newDict("A", big.NewInt(1), "a", big.NewInt(2))}}
		if !pyEq(dedupeKeys(wrapped), dedupeKeysReference(wrapped)) {
			t.Fatalf("第 %d 轮：新旧写法的结果不同：%s", round, pyRepr(wrapped))
		}
	}
}
