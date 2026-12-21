package runs

// 工作流与表达式（expr）求值的金样回放——比对设施。
//
// testdata/python_workflow_golden.json 是固定的回归基线。比法按金样里记的形式：
//   - 结果：rw_tag（带类型的形状）或 rw_json（json.dumps 的文本）或调用处给的形状
//   - 业务错误（WorkflowError / ExprError）：文案逐字比；非法 YAML 的报错只比前缀（两边的解析器不同）
//   - 没接住的异常：只比类名
// 各段的回放在 golden_sections_test.go。行为是有意改动时，按新的预期更新金样里对应的条目（不改 meta）。

import (
	"bytes"
	"encoding/base64"
	"encoding/hex"
	"errors"
	"fmt"
	"math"
	"math/big"
	"os"
	"sort"
	"strconv"
	"strings"
	"testing"

	"github.com/OpenHarmonyPCDeveloper/ohpcd-kernel/py"
)

const goldenPath = "testdata/python_workflow_golden.json"

type goldenRow = *Dict

func loadGolden(t *testing.T) *Dict {
	t.Helper()
	data, err := os.ReadFile(goldenPath)
	if err != nil {
		if os.IsNotExist(err) {
			t.Skipf("金样没有随公开仓导出，跳过：%s", goldenPath)
		}
		t.Fatalf("读金样：%v", err)
	}
	v, err := py.DecodeJSONOrdered(data)
	if err != nil {
		t.Fatalf("金样不是合法 JSON：%v", err)
	}
	doc, ok := FromJSON(v).(*Dict)
	if !ok {
		t.Fatalf("金样顶层不是对象")
	}
	return doc
}

func goldenSection(doc *Dict, name string) []goldenRow {
	l, ok := dGet(doc, name).(*List)
	if !ok {
		return nil
	}
	rows := make([]goldenRow, 0, len(l.Items))
	for _, item := range l.Items {
		rows = append(rows, item.(*Dict))
	}
	return rows
}

// ─────────────────────────────────────────────────────────────
// rw_tag 在 Go 这边的对应物
// ─────────────────────────────────────────────────────────────

// tagOf：rw_tag——值模型 → 带类型的 JSON 形状。
func tagOf(v any) any {
	switch x := v.(type) {
	case nil:
		return map[string]any{"kind": "none"}
	case bool:
		return map[string]any{"kind": "bool", "value": x}
	case *big.Int:
		return map[string]any{"kind": "int", "value": x.String()}
	case float64:
		return map[string]any{"kind": "float", "value": py.FloatRepr(x), "bits": hex.EncodeToString(bytesOf(x))}
	case string:
		// 带孤立代理字符的字符串（fromJSON 解出来的 "\ud800"）：Python 把它留在 str 里，rw_tag 记成码位清单
		// （str_wtf）。Go 这边解析器按 WTF-8 带着它，照 Python 的码点数出来即可。
		if rs := py.Runes(x); hasSurrogateRune(rs) {
			return map[string]any{"kind": "str_wtf", "value": runeCodes(rs)}
		}
		return map[string]any{"kind": "str", "value": x}
	case *List:
		return map[string]any{"kind": "list", "value": tagList(x.Items)}
	case *filteredList:
		// 对象筛选的结果是 list 的子类（_Filtered），rw_tag 按 list 记
		return map[string]any{"kind": "list", "value": tagList(x.items)}
	case *Tuple:
		return map[string]any{"kind": "tuple", "value": tagList(x.Items)}
	case *Dict:
		pairs := make([]any, 0, x.Len())
		for i, k := range x.keys {
			pairs = append(pairs, []any{tagOf(k), tagOf(x.vals[i])})
		}
		return map[string]any{"kind": "dict", "value": pairs}
	case *Set:
		items := tagList(x.items)
		// 集合的迭代顺序取决于哈希——按内容的文本排好再比
		sort.Slice(items, func(i, j int) bool { return canonJSON(items[i]) < canonJSON(items[j]) })
		return map[string]any{"kind": "set", "value": items}
	case []byte:
		return map[string]any{"kind": "bytes", "value": base64Text(x)}
	case Date:
		return map[string]any{"kind": "datetime", "class": "date", "value": x.iso()}
	case DateTime:
		return map[string]any{"kind": "datetime", "class": "datetime", "value": x.iso()}
	}
	return map[string]any{"kind": "other", "class": pyTypeName(v), "value": pyStr(v)}
}

// hasSurrogateRune / runeCodes：rw_tag 里 str_wtf 的两条——字符里有没有孤立代理字符（U+D800–U+DFFF）、
// 有的话把每个字符的码位记成清单。
func hasSurrogateRune(rs []rune) bool {
	for _, r := range rs {
		if 0xd800 <= r && r <= 0xdfff {
			return true
		}
	}
	return false
}

func runeCodes(rs []rune) []any {
	out := make([]any, 0, len(rs))
	for _, r := range rs {
		out = append(out, big.NewInt(int64(r)))
	}
	return out
}

func tagList(items []any) []any {
	out := make([]any, 0, len(items))
	for _, item := range items {
		out = append(out, tagOf(item))
	}
	return out
}

// fromTag：rw_tag 的逆——金样里记下来的值还原成值模型（job_runs / payload / condition 段的输入）。
func fromTag(t *testing.T, v any) any {
	t.Helper()
	d, ok := v.(*Dict)
	if !ok {
		t.Fatalf("金样里的标签不是对象：%s", canonJSON(v))
	}
	kind, _ := dGet(d, "kind").(string)
	val := dGet(d, "value")
	switch kind {
	case "none":
		return nil
	case "bool":
		b, _ := val.(bool)
		return b
	case "int":
		s, _ := val.(string)
		n, ok := new(big.Int).SetString(s, 10)
		if !ok {
			t.Fatalf("金样里的整数标签不对：%q", s)
		}
		return n
	case "float":
		raw, _ := dGet(d, "bits").(string)
		b, err := hex.DecodeString(raw)
		if err != nil || len(b) != 8 {
			t.Fatalf("金样里的浮点标签不对：%q", raw)
		}
		var bits uint64
		for i := 7; i >= 0; i-- {
			bits = bits<<8 | uint64(b[i])
		}
		return math.Float64frombits(bits)
	case "str":
		s, _ := val.(string)
		return s
	case "str_wtf":
		l, ok := val.(*List)
		if !ok {
			t.Fatalf("金样里的字符串标签不对：%s", canonJSON(val))
		}
		rs := make([]rune, 0, len(l.Items))
		for _, item := range l.Items {
			code := asBig(item)
			if code == nil || !code.IsInt64() || code.Int64() < 0 || code.Int64() > 0x10ffff {
				t.Fatalf("金样里的字符串标签的码位不对：%s", canonJSON(item))
			}
			rs = append(rs, rune(code.Int64()))
		}
		return py.String(rs)
	case "list", "tuple":
		l, ok := val.(*List)
		if !ok {
			t.Fatalf("金样里的列表标签不对：%s", canonJSON(val))
		}
		items := make([]any, 0, len(l.Items))
		for _, item := range l.Items {
			items = append(items, fromTag(t, item))
		}
		if kind == "tuple" {
			return &Tuple{Items: items}
		}
		return &List{Items: items}
	case "dict":
		out := NewDict()
		pairs, ok := val.(*List)
		if !ok {
			t.Fatalf("金样里的字典标签不对：%s", canonJSON(val))
		}
		for _, pair := range pairs.Items {
			p, ok := pair.(*List)
			if !ok || len(p.Items) != 2 {
				t.Fatalf("金样里的字典标签的键值对不对：%s", canonJSON(pair))
			}
			_ = out.Set(fromTag(t, p.Items[0]), fromTag(t, p.Items[1]))
		}
		return out
	}
	t.Fatalf("回放测试没实现这种标签类型：%s", kind)
	return nil
}

// ─────────────────────────────────────────────────────────────
// 规范化文本（比较用）
// ─────────────────────────────────────────────────────────────

// canonJSON：比较用的规范化文本——对象的键按文字排序，浮点按 repr，整数原样十进制，字符串按 JSON 写法。
func canonJSON(v any) string {
	var b strings.Builder
	writeCanon(&b, v)
	return b.String()
}

type canonPair struct {
	sort string // 排序用的文字
	key  string // 写出来的键（已经是 JSON 文本）
	val  any
}

func writeCanon(b *strings.Builder, v any) {
	switch x := v.(type) {
	case nil:
		b.WriteString("null")
	case bool:
		b.WriteString(strconv.FormatBool(x))
	case *big.Int:
		b.WriteString(x.String())
	case float64:
		b.WriteString(py.FloatRepr(x))
	case string:
		var buf bytes.Buffer
		py.Quote(&buf, x)
		b.WriteString(buf.String())
	case []any:
		writeCanonList(b, x)
	case *List:
		writeCanonList(b, x.Items)
	case *Tuple:
		b.WriteString(`["tuple"`)
		for _, item := range x.Items {
			b.WriteByte(',')
			writeCanon(b, item)
		}
		b.WriteByte(']')
	case *Dict:
		pairs := make([]canonPair, 0, x.Len())
		for i, k := range x.keys {
			text := canonJSON(k) // 键可能是布尔 / 数字这类，按它的规范化文本写
			pairs = append(pairs, canonPair{sort: text, key: text, val: x.vals[i]})
		}
		writeCanonObject(b, pairs)
	case map[string]any:
		pairs := make([]canonPair, 0, len(x))
		for k, item := range x {
			pairs = append(pairs, canonPair{sort: k, key: strconv.Quote(k), val: item})
		}
		writeCanonObject(b, pairs)
	default:
		var buf bytes.Buffer
		py.Quote(&buf, fmt.Sprintf("<%s %s>", pyTypeName(v), pyStr(v)))
		b.WriteString(buf.String())
	}
}

func writeCanonList(b *strings.Builder, items []any) {
	b.WriteByte('[')
	for i, item := range items {
		if i > 0 {
			b.WriteByte(',')
		}
		writeCanon(b, item)
	}
	b.WriteByte(']')
}

func writeCanonObject(b *strings.Builder, pairs []canonPair) {
	sort.Slice(pairs, func(i, j int) bool { return pairs[i].sort < pairs[j].sort })
	b.WriteByte('{')
	for i, p := range pairs {
		if i > 0 {
			b.WriteByte(',')
		}
		b.WriteString(p.key)
		b.WriteByte(':')
		writeCanon(b, p.val)
	}
	b.WriteByte('}')
}

func clip(s string, n int) string {
	r := []rune(s)
	if len(r) <= n {
		return s
	}
	return string(r[:n]) + "…"
}

// caughtOf：rw_caught——err 归成 {"error": 文案}（业务错误）或 {"raised": …}（那边的 500）。
func caughtOf(err error) *Dict {
	var ee *ExprError
	if errors.As(err, &ee) {
		return newDict("error", newDict("code", ee.Code, "message", ee.Msg))
	}
	var we *WorkflowError
	if errors.As(err, &we) {
		return newDict("error", we.Msg)
	}
	var ie *py.InternalError
	if errors.As(err, &ie) {
		return newDict("raised", newDict("class", ie.Kind, "message", ie.Msg))
	}
	return newDict("raised", newDict("class", "GoError", "message", err.Error()))
}

// ─────────────────────────────────────────────────────────────
// 一行的结果比对
// ─────────────────────────────────────────────────────────────

const maxReportsPerSection = 12

// sectionCheck：一段金样的比对进度（总行数、不一致的行数、其中属于已知差别的行数、已报告的条数）。
type sectionCheck struct {
	t        *testing.T
	name     string
	rows     int
	bad      int
	known    int
	reported int
}

func (c *sectionCheck) fail(index int, input, want, got string) {
	c.bad++
	if c.reported >= maxReportsPerSection {
		return
	}
	c.reported++
	c.t.Errorf("%s[%d] %s\n  want %s\n  got  %s", c.name, index, clip(input, 200), clip(want, 500), clip(got, 500))
}

// run：调一次 fn，结果对照 outcome——金样里那一次调用的结果（整行，或者行里的某一项：
// {"ok": …} / {"error": …} / {"raised": …}）。fn 把结果按金样里的写法编码好再返回；
// 编码这一步出错也要从 fn 里返回 err：金样里编码出错是算在这一次调用里的。
func (c *sectionCheck) run(outcome any, index int, input string, fn func() (any, error)) {
	got, err := callSafe(fn)
	c.compare(outcome, index, input, got, err)
}

// callSafe：Go 这边的 panic（比如空指针）记成一种异常——比对时算作不一致并报告出来，
// 不让一次 panic 中断整轮回放。
func callSafe(fn func() (any, error)) (got any, err error) {
	defer func() {
		if r := recover(); r != nil {
			got, err = nil, raised("GoPanic", "%v", r)
		}
	}()
	return fn()
}

// outcomeOf：行里某一项的结果。金样里写成字面量 "ok" 的（没有返回值的调用）包成 {"ok": "ok"}。
func outcomeOf(v any) *Dict {
	if d, ok := v.(*Dict); ok {
		return d
	}
	return newDict("ok", v)
}

// compare：Go 的结果（got / err）对照金样里记下的那一次调用。
func (c *sectionCheck) compare(outcome any, index int, input string, got any, err error) {
	if c.excuse(outcome, index, input, got, err) {
		return
	}
	row := outcomeOf(outcome)
	switch {
	case err == nil && dHas(row, "ok"):
		c.same(index, input, dGet(row, "ok"), got)
	case err != nil && dHas(row, "error"):
		c.compareError(row, index, input, caughtOf(err))
	case err != nil && dHas(row, "raised"):
		c.compareRaised(row, index, input, caughtOf(err))
	case err == nil:
		c.fail(index, input+"（Python 那边出了错）", canonJSON(dGet(row, "error"))+canonJSON(dGet(row, "raised")), "ok "+clip(canonJSON(got), 300))
	default:
		c.fail(index, input+"（Python 那边是正常结果）", "ok "+clip(canonJSON(dGet(row, "ok")), 300), canonJSON(caughtOf(err)))
	}
}

func (c *sectionCheck) same(index int, input string, want, got any) {
	if canonJSON(want) != canonJSON(got) {
		c.fail(index, input, canonJSON(want), canonJSON(got))
	}
}

// yamlErrorPrefix：parse_workflow 包在 YAML 解析错误外面的前缀。
const yamlErrorPrefix = "workflow 不是合法 YAML："

// compareError：两边都是业务错误：文案逐字比。标了 approx 的（非法 YAML 的报错——两边的解析器不同，
// 原文对不上）只要求两边都是这个前缀开头。
func (c *sectionCheck) compareError(row goldenRow, index int, input string, caught *Dict) {
	if dHas(caught, "raised") {
		c.fail(index, input+"（Python 是业务错误，Go 这边是没接住的异常）", canonJSON(dGet(row, "error")), canonJSON(dGet(caught, "raised")))
		return
	}
	want, got := dGet(row, "error"), dGet(caught, "error")
	if pyTruth(dGet(row, "approx")) {
		ws, wOK := want.(string)
		gs, gOK := got.(string)
		if wOK && gOK && strings.HasPrefix(ws, yamlErrorPrefix) && strings.HasPrefix(gs, yamlErrorPrefix) {
			return
		}
	}
	c.same(index, input, want, got)
}

// compareRaised：两边都是没接住的异常：只比类名。
func (c *sectionCheck) compareRaised(row goldenRow, index int, input string, caught *Dict) {
	want := dGet(row, "raised").(*Dict)
	if dHas(caught, "error") {
		c.fail(index, input+"（Python 那边是没接住的异常，Go 这边是业务错误）", canonJSON(want), canonJSON(dGet(caught, "error")))
		return
	}
	c.same(index, input+"（只比异常类名）", want.Get("class"), dGet(caught, "raised").(*Dict).Get("class"))
}

func (c *sectionCheck) done() {
	if c.bad > maxReportsPerSection {
		c.t.Errorf("%s：共 %d 行不一致，上面只列了前 %d 行", c.name, c.bad, maxReportsPerSection)
	}
	c.t.Logf("%s：%d 行，%d 行不一致，%d 行属于已知差别", c.name, c.rows, c.bad, c.known)
}

// ─────────────────────────────────────────────────────────────
// 与金样的已知差别
// ─────────────────────────────────────────────────────────────
//
// 这些地方 Go 版的行为与金样不同，而且不打算改成一样（两边的 YAML 解析器不是同一个）。
// 回放时对上的行单独计数、不算失败；清单里的某一条一轮下来没有对上任何行时会提醒——
// 那说明 Go 版已经和金样一致，核实后把这一条删掉。

type knownDiff struct {
	section string
	why     string
	hit     func(outcome any, got any, err error) bool

	count   int
	samples []string
}

var knownDiffs = []knownDiff{
	{
		section: "yaml",
		why:     "PyYAML 6.0.4 拒绝、yaml.v3 接受的写法（制表符出现在值与注释之间、日期与时间之间）：Python 版对这种 workflow 回 500，Go 版照常解析",
		hit:     pythonYamlErrorGoAccepts,
	},
	{
		section: "yaml",
		why:     "文件开头连着两个 BOM：PyYAML 把第二个 BOM 当成一个标量（报「顶层必须是映射」），yaml.v3 跳过它（报「文件是空的」）；两边都是业务错误，文案不同",
		hit:     doubleBOM,
	},
}

// pythonYamlErrorGoAccepts：金样里是 YAML 解析错误，Go 这边没有报 YAML 解析错误。
func pythonYamlErrorGoAccepts(outcome, got any, err error) bool {
	row := outcomeOf(outcome)
	if !pyTruth(dGet(row, "approx")) {
		return false
	}
	return !(err != nil && strings.HasPrefix(err.Error(), yamlErrorPrefix))
}

var doubleBOMText = "\ufeff\ufeff"

func doubleBOM(outcome, got any, err error) bool {
	row := outcomeOf(outcome)
	return dGet(row, "text") == doubleBOMText && err != nil && dHas(row, "error")
}

// excuse：这一行的结果对不上，但属于清单里的已知差别——记到那一条上。
func (c *sectionCheck) excuse(outcome any, index int, input string, got any, err error) bool {
	for i := range knownDiffs {
		kd := &knownDiffs[i]
		if kd.section != c.name || !kd.hit(outcome, got, err) {
			continue
		}
		kd.count++
		if len(kd.samples) < 6 {
			kd.samples = append(kd.samples, clip(input, 120))
		}
		c.known++
		return true
	}
	return false
}

// reportKnownDiffs：全量回放之后汇总已知差别：每一条对上了多少行；一条都没对上的提醒核实。
func reportKnownDiffs(t *testing.T) {
	t.Helper()
	for i := range knownDiffs {
		kd := &knownDiffs[i]
		if kd.count == 0 {
			t.Errorf("已知差别清单里的这一条没有对上任何一行——Go 版可能已经和金样一致，核实后删掉它：%s", kd.why)
			continue
		}
		t.Logf("已知差别（%d 行）：%s\n  例如 %s", kd.count, kd.why, strings.Join(kd.samples, " ｜ "))
	}
}

// newCheck：一段的比对器。rows 是这一段的总行数（写进汇总）。
func newCheck(t *testing.T, name string, rows int) *sectionCheck {
	t.Helper()
	return &sectionCheck{t: t, name: name, rows: rows}
}

// wantSections：OHPCD_RW_SECTIONS=yaml,compile 只跑这几段（逐段排查用）；没设就全跑。
func wantSections(t *testing.T) map[string]bool {
	t.Helper()
	out := map[string]bool{}
	for _, s := range strings.Split(os.Getenv("OHPCD_RW_SECTIONS"), ",") {
		if s = strings.TrimSpace(s); s != "" {
			out[s] = true
		}
	}
	return out
}

// base64Text：标准 base64（带填充），同 Python 的 base64.b64encode。
func base64Text(b []byte) string {
	return base64.StdEncoding.EncodeToString(b)
}
