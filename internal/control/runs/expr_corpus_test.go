package runs

// 表达式一致性语料（testdata/expr-cases.json）。
//
// 同一份语料喂给两份实现：控制面的 Go 版（这个包）与 Runner 的 Go 版（ohpcd-runner/native/pkg/expr），
// 每一条都必须给出同样的结果。正本在 ohpcd-runner/protocol/expr-cases.json，
// 这里的一份是逐字节相同的副本（TestCorpusCanonicalCopyIsInSync 盯着）。改任何一份实现的行为，先改正本，
// 再让各边同时过（PROTOCOL.md §3.13）。断言只看错误的类别码，不看报错原文（各边的报错语言不一样）。

import (
	"bytes"
	"errors"
	"math/big"
	"os"
	"sort"
	"testing"

	"github.com/OpenHarmonyPCDeveloper/ohpcd-kernel/py"
)

const (
	corpusPath      = "testdata/expr-cases.json"
	corpusCanonical = "../../../../ohpcd-runner/protocol/expr-cases.json"
)

// corpusCaseSensitive：GitHub 的 env 上下文在 Linux / macOS 工位上第一层的键区分大小写，其余上下文都不区分。
var corpusCaseSensitive = keySet("env")

// corpusDoc：语料里的上下文（allowed_roots 就是上下文的全部根）。
type corpusDoc struct {
	context *Dict
	roots   map[string]bool
}

func loadCorpus(t *testing.T) (*Dict, *corpusDoc) {
	t.Helper()
	data, err := os.ReadFile(corpusPath)
	if err != nil {
		t.Fatalf("读语料：%v", err)
	}
	v, err := py.DecodeJSONOrdered(data)
	if err != nil {
		t.Fatalf("语料不是合法 JSON：%v", err)
	}
	doc, ok := FromJSON(v).(*Dict)
	if !ok {
		t.Fatal("语料顶层不是对象")
	}
	context, ok := dGet(doc, "context").(*Dict)
	if !ok {
		t.Fatal("语料里没有 context")
	}
	roots := map[string]bool{}
	for _, k := range context.Keys() {
		if s, ok := k.(string); ok {
			roots[s] = true
		}
	}
	return doc, &corpusDoc{context: context, roots: roots}
}

// corpusStatus：状态函数的取值，缺省 success=true；用例里的 status 覆盖同名键。
func corpusStatus(t *testing.T, row *Dict) Status {
	t.Helper()
	values := map[string]bool{"success": true, "failure": false, "cancelled": false}
	if override, ok := dGet(row, "status").(*Dict); ok {
		for _, k := range override.Keys() {
			if s, ok := k.(string); ok {
				if b, ok := dGet(override, s).(bool); ok {
					values[s] = b
				} else {
					t.Fatalf("用例 status.%s 不是布尔：%s", s, canonJSON(dGet(override, s)))
				}
			}
		}
	}
	return Status{Success: values["success"], Failure: values["failure"], Cancelled: values["cancelled"]}
}

// corpusSame：值相等；布尔与数值分开比（true 不算等于 1），数值按值比（1 与 1.0 不分），对象 / 数组逐项比。
func corpusSame(actual, expected any) bool {
	switch e := expected.(type) {
	case bool:
		a, ok := actual.(bool)
		return ok && a == e
	case *big.Int, float64:
		af, aok := corpusNumber(actual)
		ef, _ := corpusNumber(expected)
		return aok && af.Cmp(ef) == 0
	case *Dict:
		a, ok := actual.(*Dict)
		if !ok || a.Len() != e.Len() {
			return false
		}
		for i, k := range e.keys {
			j, found := a.Find(k)
			if !found || !corpusSame(a.vals[j], e.vals[i]) {
				return false
			}
		}
		return true
	case nil:
		return actual == nil
	}
	if items, ok := corpusItems(expected); ok {
		got, ok2 := corpusItems(actual)
		if !ok2 || len(got) != len(items) {
			return false
		}
		for i := range items {
			if !corpusSame(got[i], items[i]) {
				return false
			}
		}
		return true
	}
	return pyTypeName(actual) == pyTypeName(expected) && pyEq(actual, expected)
}

// corpusNumber：整数或浮点 → 任意精度浮点；布尔不算数字。
func corpusNumber(v any) (*big.Float, bool) {
	switch x := v.(type) {
	case *big.Int:
		return new(big.Float).SetInt(x), true
	case float64:
		return new(big.Float).SetFloat64(x), true
	}
	return nil, false
}

// corpusItems：数组（含对象筛选的结果）/ 元组 → 元素序列。
func corpusItems(v any) ([]any, bool) {
	switch x := v.(type) {
	case *List:
		return x.Items, true
	case *filteredList:
		return x.items, true
	case *Tuple:
		return x.Items, true
	case []any:
		return x, true
	}
	return nil, false
}

// corpusRow：语料里的一条用例（name + 整行）。
type corpusRow struct {
	name string
	row  *Dict
}

// corpusRows：语料的一段，按 name 排好序（报错时指名道姓）。
func corpusRows(t *testing.T, doc *Dict, section string) []corpusRow {
	t.Helper()
	items, err := pyIter(dGet(doc, section))
	if err != nil {
		t.Fatalf("语料的 %s 段不是数组：%v", section, err)
	}
	out := make([]corpusRow, 0, len(items))
	for _, item := range items {
		row, ok := item.(*Dict)
		if !ok {
			t.Fatalf("语料的 %s 段里有不是对象的条目", section)
		}
		name, _ := dGet(row, "name").(string)
		out = append(out, corpusRow{name, row})
	}
	sort.Slice(out, func(i, j int) bool { return out[i].name < out[j].name })
	return out
}

func corpusErrorCode(t *testing.T, err error, what string) string {
	t.Helper()
	var ee *ExprError
	if !errors.As(err, &ee) {
		t.Fatalf("%s：想要 ExprError，得到 %v", what, err)
	}
	return ee.Code
}

func TestCorpusCanonicalCopyIsInSync(t *testing.T) {
	// 按内容比较，不比行尾：Windows 检出（core.autocrlf=true）会把 LF 换成 CRLF。
	// 交叉测试的暂存目录里没有正本——那时只验副本自身（TestCorpusEvaluate 等会读到它）。
	canonical, err := os.ReadFile(corpusCanonical)
	if err != nil {
		t.Skipf("仓库里找不到语料正本（%s），跳过同步检查", corpusCanonical)
	}
	copyBytes, err := os.ReadFile(corpusPath)
	if err != nil {
		t.Fatalf("读语料副本：%v", err)
	}
	if !bytes.Equal(bytes.ReplaceAll(canonical, []byte("\r\n"), []byte("\n")), bytes.ReplaceAll(copyBytes, []byte("\r\n"), []byte("\n"))) {
		t.Fatal("两份 expr-cases.json 不一致：先改 ohpcd-runner/protocol/expr-cases.json，再把这个副本换成逐字节相同的一份")
	}
}

func TestCorpusCoversEveryContextRoot(t *testing.T) {
	doc, c := loadCorpus(t)
	used := map[string]bool{}
	for _, item := range corpusRows(t, doc, "cases") {
		node, err := Parse(dGet(item.row, "expr"))
		if err != nil {
			continue // 语法不对的用例没有根可数
		}
		for _, r := range Roots(node) {
			used[r] = true
		}
	}
	var missing []string
	for r := range c.roots {
		if !used[r] {
			missing = append(missing, r)
		}
	}
	if len(missing) > 0 {
		sort.Strings(missing)
		t.Fatalf("语料没覆盖到的上下文根：%v", missing)
	}
}

func TestCorpusEvaluate(t *testing.T) {
	doc, c := loadCorpus(t)
	for _, item := range corpusRows(t, doc, "cases") {
		src, _ := dGet(item.row, "expr").(string)
		what := "用例 " + item.name + "（" + src + "）"
		node, err := Parse(src)
		if err == nil {
			var got any
			got, err = Evaluate(node, c.context, corpusStatus(t, item.row), c.roots, corpusCaseSensitive)
			if err == nil {
				if code, has := dGet(item.row, "error").(string); has {
					t.Errorf("%s：语料要求报 %s，结果正常返回 %s", what, code, pyRepr(got))
				} else if !corpusSame(got, dGet(item.row, "expect")) {
					t.Errorf("%s = %s（%s），语料期望 %s（%s）", what, pyRepr(got), pyTypeName(got),
						pyRepr(dGet(item.row, "expect")), pyTypeName(dGet(item.row, "expect")))
				}
				continue
			}
		}
		code, has := dGet(item.row, "error").(string)
		if !has {
			t.Errorf("%s：语料期望正常返回 %s，结果报错 %v", what, pyRepr(dGet(item.row, "expect")), err)
			continue
		}
		if got := corpusErrorCode(t, err, what); got != code {
			t.Errorf("%s：报的错误类别是 %s，语料要求 %s（%v）", what, got, code, err)
		}
	}
}

func TestCorpusRenderTemplate(t *testing.T) {
	doc, c := loadCorpus(t)
	for _, item := range corpusRows(t, doc, "templates") {
		text, _ := dGet(item.row, "text").(string)
		what := "模板用例 " + item.name
		got, err := RenderTemplate(text, c.context, corpusStatus(t, item.row), c.roots, corpusCaseSensitive)
		if err == nil {
			if code, has := dGet(item.row, "error").(string); has {
				t.Errorf("%s：语料要求报 %s，结果渲染成 %q", what, code, got)
			} else if want, _ := dGet(item.row, "expect").(string); got != want {
				t.Errorf("%s = %q，语料期望 %q", what, got, want)
			}
			continue
		}
		code, has := dGet(item.row, "error").(string)
		if !has {
			t.Errorf("%s：语料期望渲染成 %q，结果报错 %v", what, dGet(item.row, "expect"), err)
			continue
		}
		if got := corpusErrorCode(t, err, what); got != code {
			t.Errorf("%s：报的错误类别是 %s，语料要求 %s（%v）", what, got, code, err)
		}
	}
}

func TestCorpusCondition(t *testing.T) {
	doc, c := loadCorpus(t)
	for _, item := range corpusRows(t, doc, "conditions") {
		raw := dGet(item.row, "raw")
		what := "条件用例 " + item.name + "（" + canonJSON(raw) + "）"
		got, err := EvaluateCondition(raw, c.context, corpusStatus(t, item.row), c.roots, corpusCaseSensitive)
		if err == nil {
			if code, has := dGet(item.row, "error").(string); has {
				t.Errorf("%s：语料要求报 %s，结果正常返回 %t", what, code, got)
			} else if want := dGet(item.row, "expect") == true; got != want {
				t.Errorf("%s = %t，语料期望 %t", what, got, want)
			}
			continue
		}
		code, has := dGet(item.row, "error").(string)
		if !has {
			t.Errorf("%s：语料期望正常返回 %s，结果报错 %v", what, canonJSON(dGet(item.row, "expect")), err)
			continue
		}
		if got := corpusErrorCode(t, err, what); got != code {
			t.Errorf("%s：报的错误类别是 %s，语料要求 %s（%v）", what, got, code, err)
		}
	}
}

func TestCorpusValidateTemplateReportsUnknownRootAndFunction(t *testing.T) {
	_, c := loadCorpus(t)
	err := ValidateTemplate("v${{ nope.x }}", c.roots)
	if got := corpusErrorCode(t, err, "nope.x"); got != "root" {
		t.Fatalf("未知根报的错误类别是 %s，想要 root", got)
	}
	err = ValidateTemplate("v${{ hashFiles('**') }}", c.roots)
	if got := corpusErrorCode(t, err, "hashFiles"); got != "function" {
		t.Fatalf("未知函数报的错误类别是 %s，想要 function", got)
	}
	if err := ValidateTemplate("v${{ matrix.node }}", c.roots); err != nil {
		t.Fatalf("matrix.node 是允许的根：%v", err)
	}
	if err := ValidateTemplate("plain text", map[string]bool{}); err != nil {
		t.Fatalf("不含表达式的文本不该看根：%v", err)
	}
	if _, err := ParseTemplate(3); err == nil {
		t.Fatal("parse_template(3)：想要 ExprError")
	} else {
		corpusErrorCode(t, err, "parse_template(3)")
	}
}
