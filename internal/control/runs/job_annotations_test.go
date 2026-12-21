package runs

// 作业结果里的注解在入库时按不可信输入整理（不连库）：原实现的单元测试的移植。
//
// Runner 怎么记注解见 ohpcd-runner 的执行器测试与 PROTOCOL §3.13；真流程（工位上报 → 入库 → 接口输出）
// 在连库测试里（runs 包的 TestRun12、api 包的 TestRun12Jobs）。

import (
	"encoding/json"
	"fmt"
	"slices"
	"strings"
	"testing"

	"github.com/OpenHarmonyPCDeveloper/ohpcd-kernel/py"
)

// jaDecode：一段 JSON 原文解成 JSON 形状的值。
func jaDecode(t *testing.T, literal string) any {
	t.Helper()
	v, err := py.DecodeJSONOrdered([]byte(literal))
	if err != nil {
		t.Fatalf("样本不是合法 JSON：%v\n%s", err, literal)
	}
	return v
}

// jaTidy：Python 的 tidy(result)——runs._bounded(result)。literal 是结果的 JSON 原文。
func jaTidy(t *testing.T, literal string) any {
	t.Helper()
	got, err := bounded(jaDecode(t, literal).(*py.OD))
	if err != nil {
		t.Fatalf("_bounded(%s) 报错：%v", literal, err)
	}
	return got
}

// jaAnnotation：Python 的 annotation(**over)——缺省值在前，覆盖与新加的键按 over 的顺序排在后头。
// 给出的是这条注解的 JSON 原文；over 是空串表示不覆盖。
func jaAnnotation(t *testing.T, over string) string {
	t.Helper()
	d := py.NewOD("annotation_level", "warning", "message", "careful", "step", json.Number("1"), "source", "command")
	if over != "" {
		changes := jaDecode(t, over).(*py.OD)
		for _, key := range changes.Keys {
			d.Set(key, changes.Vals[key])
		}
	}
	return jaJSON(t, d)
}

// jaStepSource：Python 的 dict(base, step=step, source=source)——step / source 是 JSON 原文
// （与 Python 的入参一一对应，None 写 null）。
func jaStepSource(step, source string) string {
	return `{"annotation_level": "notice", "message": "x", "step": ` + step + `, "source": ` + source + `}`
}

// jaJSON：JSON 形状的值的紧凑写法。
func jaJSON(t *testing.T, v any) string {
	t.Helper()
	text, err := py.Dumps(v)
	if err != nil {
		t.Fatalf("%s 编不成 JSON：%v", py.Repr(v), err)
	}
	return text
}

// jaCanon：按键名排序后的写法——Python 的 == 比字典不看键序，这里也不看。
func jaCanon(t *testing.T, v any) string {
	t.Helper()
	dec := json.NewDecoder(strings.NewReader(jaJSON(t, v)))
	dec.UseNumber()
	var tree any
	if err := dec.Decode(&tree); err != nil {
		t.Fatalf("解不开 %s：%v", jaJSON(t, v), err)
	}
	return jaCanonText(tree)
}

func jaCanonText(v any) string {
	switch x := v.(type) {
	case map[string]any:
		keys := make([]string, 0, len(x))
		for key := range x {
			keys = append(keys, key)
		}
		slices.Sort(keys)
		parts := make([]string, 0, len(keys))
		for _, key := range keys {
			parts = append(parts, key+":"+jaCanonText(x[key]))
		}
		return "{" + strings.Join(parts, ",") + "}"
	case []any:
		parts := make([]string, 0, len(x))
		for _, item := range x {
			parts = append(parts, jaCanonText(item))
		}
		return "[" + strings.Join(parts, ",") + "]"
	case nil:
		return "null"
	case string:
		return fmt.Sprintf("%q", x)
	default:
		return fmt.Sprint(x)
	}
}

// jaWant：断言 got == want（want 是 JSON 原文；不看键序）。
func jaWant(t *testing.T, what string, got any, want string) {
	t.Helper()
	if jaCanon(t, got) != jaCanon(t, jaDecode(t, want)) {
		t.Errorf("%s：得到 %s，应为 %s", what, jaJSON(t, got), want)
	}
}

// jaItems：整理后的结果里某个键上的列表。
func jaItems(t *testing.T, got any, key string) []any {
	t.Helper()
	items, ok := got.(*py.OD).Vals[key].([]any)
	if !ok {
		t.Fatalf("结果里的 %s 不是列表：%s", key, jaJSON(t, got))
	}
	return items
}

// jaField：整理后的结果里某个键上的值。
func jaField(t *testing.T, got any, key string) any {
	t.Helper()
	return got.(*py.OD).Vals[key]
}

// jaPick：取出对象里的几个键（保持键序；没有的键不出现）。
func jaPick(od *py.OD, keys ...string) *py.OD {
	out := py.NewOD()
	for _, key := range od.Keys {
		if slices.Contains(keys, key) {
			out.Set(key, od.Vals[key])
		}
	}
	return out
}

// ─────────────────────────────────────────────────────────────
// 一条注解
// ─────────────────────────────────────────────────────────────

func TestWellFormedAnnotationIsKeptAsWritten(t *testing.T) {
	one := jaAnnotation(t, `{"path": "src/app.js", "start_line": 3, "end_line": 4, "start_column": 1,
		"end_column": 9, "title": "Boom", "code": "E1"}`)
	got := jaTidy(t, `{"conclusion": "success", "annotations": [`+one+`]}`)
	jaWant(t, "annotations", jaItems(t, got, "annotations"), "["+one+"]")
	first := jaItems(t, got, "annotations")[0].(*py.OD)
	// 字段的顺序照协议：等级、说明、文件、行、列、标题、代码、步骤、来源
	wantKeys := []string{
		"annotation_level", "message", "path", "start_line", "end_line", "start_column", "end_column",
		"title", "code", "step", "source",
	}
	if !slices.Equal(first.Keys, wantKeys) {
		t.Errorf("注解的键序：得到 %v，应为 %v", first.Keys, wantKeys)
	}
	if level := first.Vals["annotation_level"]; level != "warning" {
		t.Errorf("annotation_level：得到 %v，应为 warning", level)
	}
}

func TestEmptyMessageIsStillAnAnnotation(t *testing.T) {
	// `::warning::` 没写说明：Runner 记一条说明为空的注解，日志里也有这一行，照存
	got := jaTidy(t, `{"annotations": [`+jaAnnotation(t, `{"message": ""}`)+`]}`)
	jaWant(t, "annotations", jaItems(t, got, "annotations"),
		`[{"annotation_level": "warning", "message": "", "step": 1, "source": "command"}]`)
}

func TestEntriesThatAreNotAnnotationsAreDroppedAndCounted(t *testing.T) {
	lit := `{"conclusion": "failure", "annotations": [
		"just a string",
		["not", "a", "dict"],
		null,
		` + jaAnnotation(t, `{"annotation_level": "fatal"}`) + `,
		` + jaAnnotation(t, `{"annotation_level": null}`) + `,
		` + jaAnnotation(t, `{"message": 42}`) + `,
		` + jaAnnotation(t, `{"message": null}`) + `,
		{},
		` + jaAnnotation(t, "") + `
	]}`
	jaWant(t, "整理后的结果", jaTidy(t, lit), `{"conclusion": "failure", "annotations": [`+jaAnnotation(t, "")+`],
		"annotations_dropped": 8}`)
}

func TestLongTextIsClipped(t *testing.T) {
	got := jaTidy(t, `{"annotations": [`+jaAnnotation(t, fmt.Sprintf(
		`{"message": %q, "path": %q, "title": %q, "code": %q}`,
		strings.Repeat("m", MaxAnnotationChars+5), strings.Repeat("p", MaxAnnotationFieldChars+5),
		strings.Repeat("t", MaxAnnotationFieldChars+5), strings.Repeat("c", MaxAnnotationChars+5),
	))+`]}`)
	first := jaItems(t, got, "annotations")[0].(*py.OD)
	// Python 的断言是 len(...) == MAX_ANNOTATION_CHARS == 4096：上限本身也是 4096
	if MaxAnnotationChars != 4096 || MaxAnnotationFieldChars != 1024 {
		t.Fatalf("上限变了：MAX_ANNOTATION_CHARS=%d，MAX_ANNOTATION_FIELD_CHARS=%d", MaxAnnotationChars, MaxAnnotationFieldChars)
	}
	if n := py.Len(first.Vals["message"].(string)); n != MaxAnnotationChars {
		t.Errorf("message 的长度：得到 %d，应为 %d", n, MaxAnnotationChars)
	}
	if n := py.Len(first.Vals["code"].(string)); n != MaxAnnotationChars {
		t.Errorf("code 的长度：得到 %d，应为 %d", n, MaxAnnotationChars)
	}
	if p, ti := py.Len(first.Vals["path"].(string)), py.Len(first.Vals["title"].(string)); p != MaxAnnotationFieldChars || ti != MaxAnnotationFieldChars {
		t.Errorf("path / title 的长度：得到 %d / %d，应为 %d", p, ti, MaxAnnotationFieldChars)
	}
}

func TestTextFieldsThatAreNotStringsAreOmitted(t *testing.T) {
	got := jaTidy(t, `{"annotations": [`+jaAnnotation(t, `{"path": 12, "title": ["x"], "code": {"a": 1}, "path2": "ignored"}`)+`]}`)
	first := jaItems(t, got, "annotations")[0].(*py.OD)
	for _, key := range []string{"path", "title", "code", "path2"} {
		if _, ok := first.Vals[key]; ok {
			t.Errorf("%s 不该留下：%s", key, jaJSON(t, first))
		}
	}
}

func TestLinesAndColumnsMustBeIntegers(t *testing.T) {
	lines := func(over string) string {
		got := jaTidy(t, `{"annotations": [`+jaAnnotation(t, over)+`]}`)
		first := jaItems(t, got, "annotations")[0].(*py.OD)
		return jaCanon(t, jaPick(first, "start_line", "end_line", "start_column", "end_column"))
	}
	want := func(literal string) string { return jaCanon(t, jaDecode(t, literal)) }
	for _, tc := range []struct{ name, over, want string }{
		// 布尔值在 Python 里也是整数：不算
		{"start_line 是 true", `{"start_line": true}`, `{}`},
		// 数字写成的字符串不算
		{"start_line 是字符串", `{"start_line": "12"}`, `{}`},
		{"start_line 是 1.0", `{"start_line": 1.0}`, `{}`},
		// 负号照存（Runner 那边与 actions/runner 一致，不拦负数）
		{"start_line 是负数", `{"start_line": -7}`, `{"start_line": -7}`},
		// 没有起始行：结束行、列都不成立
		{"没有起始行", `{"end_line": 4, "start_column": 2, "end_column": 3}`, `{}`},
		// 有起始行：其余几个各看各的
		{"有起始行、结束行是字符串", `{"start_line": 4, "end_line": "5", "start_column": 2, "end_column": null}`,
			`{"start_line": 4, "start_column": 2}`},
		{"行列齐全", `{"start_line": 4, "end_line": 5, "start_column": 2, "end_column": 3}`,
			`{"start_line": 4, "end_line": 5, "start_column": 2, "end_column": 3}`},
	} {
		if got := lines(tc.over); got != want(tc.want) {
			t.Errorf("%s：得到 %s，应为 %s", tc.name, got, tc.want)
		}
	}
}

func TestStepAndSourceAreKeptOnlyWhenKnown(t *testing.T) {
	for _, tc := range []struct {
		name, step, source, want string
	}{
		{"步骤 2、matcher", `2`, `"matcher"`, `{"step": 2, "source": "matcher"}`},
		{"步骤 0、runner", `0`, `"runner"`, `{"step": 0, "source": "runner"}`},
		// 步骤号是负的、来源不认识：这一项不留
		{"步骤是负的、来源不认识", `-1`, `"tool"`, `{}`},
		{"步骤是 true、没有来源", `true`, `null`, `{}`},
		{"步骤是字符串", `"3"`, `"command"`, `{"source": "command"}`},
	} {
		got := jaTidy(t, `{"annotations": [`+jaStepSource(tc.step, tc.source)+`]}`)
		jaWant(t, tc.name, jaItems(t, got, "annotations")[0],
			jaMerge(`{"annotation_level": "notice", "message": "x"}`, tc.want))
	}
}

// jaMerge：Python 的 dict(base, **extra)——两段都是对象的 JSON 原文，extra 是 {} 就原样返回 base。
func jaMerge(base, extra string) string {
	if extra == "{}" {
		return base
	}
	return strings.TrimSuffix(base, "}") + ", " + strings.TrimPrefix(extra, "{")
}

// ─────────────────────────────────────────────────────────────
// 整个结果
// ─────────────────────────────────────────────────────────────

func TestAtMostMaxAnnotationsAreKept(t *testing.T) {
	items := make([]string, 0, MaxAnnotations+7)
	for i := range MaxAnnotations + 7 {
		items = append(items, jaAnnotation(t, fmt.Sprintf(`{"message": "m%d"}`, i)))
	}
	lit := `{"annotations": [` + strings.Join(items, ",") + `]}`
	got := jaTidy(t, lit)
	// Python 的断言是 len(...) == MAX_ANNOTATIONS == 50：上限本身也是 50
	if MaxAnnotations != 50 {
		t.Fatalf("上限变了：MAX_ANNOTATIONS=%d", MaxAnnotations)
	}
	if n := len(jaItems(t, got, "annotations")); n != MaxAnnotations {
		t.Errorf("留下的注解：得到 %d 条，应为 %d", n, MaxAnnotations)
	}
	kept := jaItems(t, got, "annotations")
	if first, last := kept[0].(*py.OD).Vals["message"], kept[len(kept)-1].(*py.OD).Vals["message"]; first != "m0" || last != "m49" {
		t.Errorf("留下的注解：首尾是 %v / %v，应为 m0 / m49", first, last)
	}
	if dropped := jaField(t, got, "annotations_dropped"); dropped != json.Number("7") {
		t.Errorf("annotations_dropped：得到 %v，应为 7", dropped)
	}
	// Runner 已经记下丢弃数的：与这边丢的相加
	got = jaTidy(t, `{"annotations": [`+strings.Join(items, ",")+`], "annotations_dropped": 3}`)
	if dropped := jaField(t, got, "annotations_dropped"); dropped != json.Number("10") {
		t.Errorf("annotations_dropped：得到 %v，应为 10", dropped)
	}
}

func TestResultWithoutAnnotationsIsReturnedUntouched(t *testing.T) {
	for _, literal := range []string{`{}`, `{"conclusion": "success", "steps": [{"name": "run"}]}`} {
		result := jaDecode(t, literal).(*py.OD)
		if got, err := bounded(result); err != nil || got != any(result) {
			t.Errorf("%s：没有注解的结果应当原样返回（同一个对象），得到 %s（%v）", literal, jaJSON(t, got), err)
		}
	}
	// Python 还有 tidy("not a dict") is None：Go 这边 _bounded 只收对象（不是对象的结果到不了这里，按 None 处理）
	jaWant(t, "annotations_dropped 为 0", jaTidy(t, `{"annotations_dropped": 0}`), `{}`)
	if got, err := bounded(nil); err != nil || got != nil {
		t.Errorf("None：得到 %v（%v），应为 None", got, err)
	}
}

func TestAnnotationsThatAreNotAListAreRemoved(t *testing.T) {
	jaWant(t, "annotations 是对象", jaTidy(t, `{"conclusion": "success", "annotations": {"message": "x"}}`),
		`{"conclusion": "success"}`)
	jaWant(t, "annotations 是字符串", jaTidy(t, `{"conclusion": "success", "annotations": "x", "annotations_dropped": 4}`),
		`{"conclusion": "success"}`)
}

func TestDroppedCountMustBeAPositiveInteger(t *testing.T) {
	for _, bad := range []string{`"3"`, `0`, `-2`, `true`, `null`, `1.5`} {
		jaWant(t, "annotations_dropped 是 "+bad,
			jaTidy(t, `{"conclusion": "success", "annotations_dropped": `+bad+`}`), `{"conclusion": "success"}`)
	}
	// 没有留下的注解就没有丢弃数（有丢弃数就一定有留下的注解）
	jaWant(t, "只有丢弃数", jaTidy(t, `{"annotations_dropped": 5}`), `{}`)
}

func TestNothingLeftMeansNoKeys(t *testing.T) {
	// 一条都不剩：两项都不出现（与没有注解的结果写法一致）
	jaWant(t, "一条都不剩", jaTidy(t, `{"conclusion": "success", "annotations": ["x"], "annotations_dropped": 0}`),
		`{"conclusion": "success"}`)
}

// ─────────────────────────────────────────────────────────────
// 入库上限
// ─────────────────────────────────────────────────────────────

func TestResultTooBigLosesAnnotationsFirst(t *testing.T) {
	// Runner 给的结果文件至多 56 KiB，到不了入库上限（64 KiB）；这里构造别的来源
	bigText := strings.Repeat("x", 2000)
	items := make([]string, 40)
	for i := range items {
		items[i] = jaAnnotation(t, fmt.Sprintf(`{"message": %q}`, bigText))
	}
	lit := `{"conclusion": "failure", "steps": [{"name": "run", "conclusion": "failure"}],
		"annotations": [` + strings.Join(items, ",") + `], "annotations_dropped": 2}`
	if text, err := jsonText(jaDecode(t, lit)); err != nil || len(text) <= MaxResultBytes {
		t.Fatalf("样本应当超过入库上限（%d 字节，%v）", len(text), err)
	}
	got := jaTidy(t, lit)
	jaWant(t, "steps", jaField(t, got, "steps"), `[{"name": "run", "conclusion": "failure"}]`)
	if conclusion := jaField(t, got, "conclusion"); conclusion != "failure" {
		t.Errorf("conclusion：得到 %v，应为 failure", conclusion)
	}
	if _, has := got.(*py.OD).Vals["annotations"]; has {
		t.Errorf("annotations 应当去掉：%s", jaJSON(t, got))
	}
	if dropped := jaField(t, got, "annotations_dropped"); dropped != json.Number("42") {
		t.Errorf("annotations_dropped：得到 %v，应为 42", dropped)
	}
}

func TestResultTooBigWithoutAnnotationsKeepsOnlyTheConclusion(t *testing.T) {
	jaWant(t, "没有注解、太大", jaTidy(t, `{"conclusion": "failure", "steps": [{"name": "run"}],
		"summary": "`+strings.Repeat("s", MaxResultBytes)+`"}`), `{"conclusion": "failure", "truncated": true}`)
	// 注解丢光了还是太大：同样只留结论
	bigText := strings.Repeat("x", 2000)
	items := make([]string, 60)
	for i := range items {
		items[i] = jaAnnotation(t, fmt.Sprintf(`{"message": %q}`, bigText))
	}
	jaWant(t, "注解丢光了还是太大", jaTidy(t, `{"conclusion": "failure", "steps": [{"name": "run"}],
		"summary": "`+strings.Repeat("s", MaxResultBytes)+`", "annotations": [`+strings.Join(items, ",")+`]}`),
		`{"conclusion": "failure", "truncated": true}`)
}
