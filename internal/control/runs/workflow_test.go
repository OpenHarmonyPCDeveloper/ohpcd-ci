package runs

// workflow 的解析、编译、runs-on → 能力、矩阵展开、排序、通配。
// 编译正反例与金样逐条对应：不支持的写法必须是带原因的 WorkflowError，而不是静默跳过。
//
// 几处说明：
//   - 上限是常量，超限的用例按真实上限构造超限的输入（体积 / 步骤数 / 作业数）。
//   - 入参是 string，字节串入参不在覆盖范围内。
//   - 与 api 包的请求体契约（事件名枚举、path 校验）在 api 包的测试里（schemas_runs_test.go）。

import (
	"errors"
	"math/big"
	"strconv"
	"strings"
	"testing"
)

const helloWorkflow = `
name: hello
on: push
jobs:
  build:
    runs-on: ubuntu-latest
    steps:
      - name: say
        run: echo hello
  test:
    needs: build
    runs-on: [self-hosted, linux, arm64]
    timeout-minutes: 20
    steps:
      - run: echo test
        shell: bash
        working-directory: pkg
`

// tryCompile：parse + compile，错误原样返回（给断言报错的测试用）。
func tryCompile(text string) (*Workflow, error) {
	doc, err := ParseWorkflow(text)
	if err != nil {
		return nil, err
	}
	return CompileWorkflow(doc)
}

// tryOne：把一段 jobs.<id> 片段包进最小 workflow 再 parse + compile（片段以两格缩进给出）。
func tryOne(snippet string) (*Workflow, error) {
	return tryCompile("on: push\njobs:\n" + snippet)
}

func compileText(t *testing.T, text string) *Workflow {
	t.Helper()
	w, err := tryCompile(text)
	if err != nil {
		t.Fatalf("compile_workflow：%v", err)
	}
	return w
}

func one(t *testing.T, snippet string) *Workflow {
	t.Helper()
	return compileText(t, "on: push\njobs:\n"+snippet)
}

// unitEvent：match_event 用的事件（缺省是一次推到 main）；成对的参数覆盖同名键。
func unitEvent(kv ...any) *Dict {
	ev := newDict("name", "push", "action", nil, "ref", "refs/heads/main", "base_ref", nil, "changed_files", nil)
	for i := 0; i+1 < len(kv); i += 2 {
		if err := ev.Set(kv[i], kv[i+1]); err != nil {
			panic(err)
		}
	}
	return ev
}

// wantWfErr：断言 err 是 WorkflowError 且文案里有 why；返回整条文案（调用处还要看别的子串时用）。
func wantWfErr(t *testing.T, err error, why string) string {
	t.Helper()
	var we *WorkflowError
	if !errors.As(err, &we) {
		t.Fatalf("想要 WorkflowError（文案含 %q），得到 %v", why, err)
	}
	if !strings.Contains(we.Msg, why) {
		t.Fatalf("WorkflowError 的文案里没有 %q：%s", why, we.Msg)
	}
	return we.Msg
}

// wantJSON：按规范化 JSON 比较（与键序无关）——对应 Python 的 dict / list 相等。
func wantJSON(t *testing.T, what string, got, want any) {
	t.Helper()
	if canonJSON(got) != canonJSON(want) {
		t.Fatalf("%s = %s，想要 %s", what, canonJSON(got), canonJSON(want))
	}
}

// wantStrs：字符串序列相等——对应 Python 的 tuple 相等。
func wantStrs(t *testing.T, what string, got []string, want ...string) {
	t.Helper()
	if strings.Join(got, "\x00") != strings.Join(want, "\x00") {
		t.Fatalf("%s = %q，想要 %q", what, got, want)
	}
}

// dig：按路径取嵌套字典里的值；中途不是字典或没有这个键就是 nil。
func dig(d *Dict, keys ...string) any {
	var cur any = d
	for _, k := range keys {
		dd, ok := cur.(*Dict)
		if !ok {
			return nil
		}
		cur = dd.Get(k)
	}
	return cur
}

// ─────────────────────────────────────────────────────────────
// 解析
// ─────────────────────────────────────────────────────────────

func TestWorkflowBareOnKeyIsNormalized(t *testing.T) {
	// YAML 1.1 把裸键 `on` 读成布尔 True——GitHub 自己的解析器按字符串处理
	doc, err := ParseWorkflow("on: push\njobs: {}\n")
	if err != nil {
		t.Fatalf("parse_workflow：%v", err)
	}
	if !doc.Has("on") || dGet(doc, "on") != "push" {
		t.Fatalf("裸键 on 没有归一成字符串：%s", canonJSON(doc))
	}
	for _, k := range doc.Keys() {
		if k == true {
			t.Fatalf("裸键 on 被读成了布尔：%s", canonJSON(doc))
		}
	}
}

func TestWorkflowParseRejectsBadDocuments(t *testing.T) {
	for _, c := range []struct{ text, why string }{
		{"", "空的"},
		{"- a\n- b", "顶层"},
		{"a: [", "YAML"},
	} {
		_, err := ParseWorkflow(c.text)
		wantWfErr(t, err, c.why)
	}
}

func TestWorkflowParseRejectsOversizedDocument(t *testing.T) {
	text := strings.Repeat("on: push\n", MaxWorkflowBytes/len("on: push\n")+1)
	if len(text) <= MaxWorkflowBytes {
		t.Fatal("构造的输入没有超过上限")
	}
	_, err := ParseWorkflow(text)
	wantWfErr(t, err, "超过")
	// 正好等于上限的通过
	if _, err := ParseWorkflow("on: push\n" + strings.Repeat("#", MaxWorkflowBytes-len("on: push\n"))); err != nil {
		t.Fatalf("等于上限的输入被拒了：%v", err)
	}
}

// ─────────────────────────────────────────────────────────────
// 编译：正例
// ─────────────────────────────────────────────────────────────

func TestWorkflowCompileHappyPath(t *testing.T) {
	w := compileText(t, helloWorkflow)
	if w.Name != "hello" {
		t.Fatalf("name = %v，想要 hello", w.Name)
	}
	if len(w.Jobs) != 2 || w.Jobs[0].Key != "build" || w.Jobs[1].Key != "test" {
		t.Fatalf("作业键 = %s，想要 [build test]", testJobKeys(w))
	}
	build, test := w.Jobs[0], w.Jobs[1]
	if build.Name != "build" || len(build.Needs) != 0 {
		t.Fatalf("build.name = %q，build.needs = %q", build.Name, build.Needs)
	}
	wantStrs(t, "build.capabilities", build.Capabilities, "linux")
	wantStrs(t, "test.capabilities", test.Capabilities, "linux", "arm64")
	wantStrs(t, "test.needs", test.Needs, "build")
	if asBig(test.TimeoutSec).Int64() != 20*60 {
		t.Fatalf("test.timeout_sec = %v，想要 1200", test.TimeoutSec)
	}
	if asBig(build.TimeoutSec).Int64() != DefaultTimeoutMinutes*60 {
		t.Fatalf("build.timeout_sec = %v，想要 %d", build.TimeoutSec, DefaultTimeoutMinutes*60)
	}
	if len(build.Steps) != 1 {
		t.Fatalf("build.steps 有 %d 项，想要 1 项", len(build.Steps))
	}
	wantJSON(t, "build.steps[0]", build.Steps[0], newDict("name", "say", "run", "echo hello"))
	if got := dig(test.Steps[0], "shell"); got != "bash" {
		t.Fatalf("test.steps[0].shell = %v，想要 bash", got)
	}
	if got := dig(test.Steps[0], "working-directory"); got != "pkg" {
		t.Fatalf("test.steps[0].working-directory = %v，想要 pkg", got)
	}
	if build.ContinueOnError || test.ContinueOnError {
		t.Fatal("没写 continue-on-error 的作业应为 false")
	}
}

func testJobKeys(w *Workflow) string {
	keys := make([]string, 0, len(w.Jobs))
	for _, j := range w.Jobs {
		keys = append(keys, j.Key)
	}
	return strings.Join(keys, " ")
}

func TestWorkflowEnvAndDefaultsMergeWorkflowThenJob(t *testing.T) {
	w := compileText(t, "on: push\n"+
		"env: {A: w, B: w, N: 3, F: false}\n"+
		"defaults: {run: {shell: sh, working-directory: w}}\n"+
		"jobs:\n"+
		"  build:\n"+
		"    runs-on: linux\n"+
		"    env: {B: j, C: j}\n"+
		"    defaults: {run: {shell: bash}}\n"+
		"    steps: [{run: pwd}]\n")
	job := w.Jobs[0]
	wantJSON(t, "job.env", job.Env, newDict("A", "w", "B", "j", "C", "j", "N", "3", "F", "false"))
	wantJSON(t, "job.defaults", job.Defaults, newDict("run", newDict("shell", "bash", "working-directory", "w")))
	wantJSON(t, "job.steps[0]", job.Steps[0], newDict("run", "pwd"))
}

func TestWorkflowStepFieldsAreCopiedNotAliased(t *testing.T) {
	job := one(t, "  build:\n    runs-on: linux\n    steps:\n      - run: x\n").Jobs[0]
	d := job.ToDict()
	steps, ok := d.Get("steps").(*List)
	if !ok || len(steps.Items) != 1 {
		t.Fatalf("to_dict().steps 的形状不对：%s", canonJSON(d.Get("steps")))
	}
	first, ok := steps.Items[0].(*Dict)
	if !ok {
		t.Fatalf("to_dict().steps[0] 不是映射：%s", canonJSON(steps.Items[0]))
	}
	if err := first.Set("run", "changed"); err != nil {
		t.Fatalf("改 to_dict() 的拷贝：%v", err)
	}
	if got := dGet(job.Steps[0], "run"); got != "x" {
		t.Fatalf("改了 to_dict() 的拷贝，作业自己的步骤跟着变了：%v", got)
	}
}

func TestWorkflowJobRoundtrip(t *testing.T) {
	job := compileText(t, helloWorkflow).Jobs[1]
	clone, err := JobFromDict(job.ToDict())
	if err != nil {
		t.Fatalf("Job.from_dict(job.to_dict())：%v", err)
	}
	wantJSON(t, "往返后的作业规格", clone.ToDict(), job.ToDict())
}

func TestWorkflowOutputsAndContinueOnErrorKept(t *testing.T) {
	w := compileText(t, "on: push\njobs:\n"+
		"  build:\n"+
		"    runs-on: linux\n"+
		"    continue-on-error: true\n"+
		"    outputs:\n"+
		"      ver: ${{ steps.v.outputs.ver }}\n"+
		"    steps: [{run: x, id: v}]\n")
	if !w.Jobs[0].ContinueOnError {
		t.Fatal("continue-on-error: true 没有保留")
	}
	wantJSON(t, "outputs", w.Jobs[0].Outputs, newDict("ver", "${{ steps.v.outputs.ver }}"))
}

// ─────────────────────────────────────────────────────────────
// 编译：不支持的写法
// ─────────────────────────────────────────────────────────────

func TestWorkflowMissingTopLevelKeys(t *testing.T) {
	_, err := CompileWorkflow(newDict("jobs", NewDict()))
	wantWfErr(t, err, "缺 on")
	_, err = CompileWorkflow(newDict("on", "push"))
	wantWfErr(t, err, "缺 jobs")
	_, err = CompileWorkflow(newDict("on", "push", "jobs", NewDict(), "build", NewDict()))
	wantWfErr(t, err, "顶层不认识")
}

// 作业容器 / 服务容器 / 环境已支持，各自的写法另有测试。
func TestWorkflowJobLevelUsesWithoutIngressNamesTheReason(t *testing.T) {
	doc := newDict("on", "push", "jobs", newDict("deploy", newDict("uses", "./.github/workflows/x.yml")))
	_, err := CompileWorkflow(doc)
	wantWfErr(t, err, "事件里没有仓库或提交号")
	_, err = CompileWorkflowWith(doc, nil, "octo/demo", "abc1234")
	// 正则「作业级 uses.*需要接入层」：两个片段都有，且前一个在前
	text := wantWfErr(t, err, "作业级 uses")
	if i, j := strings.Index(text, "作业级 uses"), strings.Index(text, "需要接入层"); j < 0 || i > j {
		t.Fatalf("想要「作业级 uses…需要接入层」，得到 %s", text)
	}
	doc = newDict("on", "push", "jobs", newDict("a", newDict(
		"concurrency", "x", "runs-on", "linux", "steps", &List{Items: []any{newDict("run", "x")}},
	)))
	_, err = CompileWorkflow(doc)
	wantWfErr(t, err, "jobs.a.concurrency 暂不支持（并发组")
}

func TestWorkflowJobValidationErrors(t *testing.T) {
	for _, c := range []struct{ snippet, why string }{
		{"  build: []\n", "必须是映射"},
		{"  'my job':\n    runs-on: linux\n    steps: [{run: x}]\n", "作业 id 不合法"},
		{"  build:\n    runs-on: linux\n    steps: [{run: x}]\n    mystery: 1\n", "不认识的键"},
		{"  build:\n    steps: [{run: x}]\n", "缺 runs-on"},
		{"  build:\n    runs-on: {group: big, labels: []}\n    steps: [{run: x}]\n", "runs-on"},           // 组 + 空标签：作业既不按标签挑、也不按组挑
		{"  build:\n    runs-on: {group: '${{ github.ref }}'}\n    steps: [{run: x}]\n", "runs-on.group"}, // 组名不能写表达式
		{"  build:\n    runs-on: []\n    steps: [{run: x}]\n", "runs-on"},
		{"  build:\n    runs-on: linux\n", "steps"},
		{"  build:\n    runs-on: linux\n    steps: []\n", "至少"},
		{"  build:\n    runs-on: linux\n    steps: [{run: x, uses: a/b}]\n", "之一"},
		{"  build:\n    runs-on: linux\n    steps: [{name: x}]\n", "之一"},
		{"  build:\n    runs-on: linux\n    steps: [{run: x, mystery: 1}]\n", "不认识的键"},
		{"  build:\n    runs-on: linux\n    steps: [{run: x, id: 'bad id'}]\n", "id 不合法"},
		{"  build:\n    runs-on: linux\n    steps: [{run: ''}]\n", "非空字符串"},
		{"  build:\n    runs-on: linux\n    steps: [{run: x, with: {a: [1]}}]\n", "标量"},
		{"  build:\n    runs-on: linux\n    steps: [{run: x, continue-on-error: 1}]\n", "continue-on-error"},
		{"  build:\n    runs-on: linux\n    timeout-minutes: 0\n    steps: [{run: x}]\n", "正数"},
		{"  build:\n    runs-on: linux\n    continue-on-error: 'yes'\n    steps: [{run: x}]\n", "true / false"},
		{"  build:\n    runs-on: linux\n    name: ''\n    steps: [{run: x}]\n", "name"},
		{"  build:\n    runs-on: linux\n    needs: [nope]\n    steps: [{run: x}]\n", "不存在的作业"},
		{"  build:\n    runs-on: linux\n    needs: build\n    steps: [{run: x}]\n", "依赖自己"},
		{"  build:\n    runs-on: linux\n    env: {'bad-key': v}\n    steps: [{run: x}]\n", "键不合法"},
		{"  build:\n    runs-on: linux\n    env: {A: {b: 1}}\n    steps: [{run: x}]\n", "标量"},
		{"  build:\n    runs-on: linux\n    defaults: {run: {shell: sh, other: 1}}\n    steps: [{run: x}]\n", "只支持"},
		{"  build:\n    runs-on: linux\n    strategy: {matrix: 1}\n    steps: [{run: x}]\n", "matrix 必须是映射"},
		{"  build:\n    runs-on: linux\n    strategy: {matrix: {os: []}}\n    steps: [{run: x}]\n", "非空数组"},
		{"  build:\n    runs-on: linux\n    if: env.FOO == 'x'\n    steps: [{run: x}]\n", "此处不可用的上下文"},
		{"  build:\n    runs-on: linux\n    if: hashFiles('a')\n    steps: [{run: x}]\n", "不支持的函数"},
		{"  build:\n    runs-on: linux\n    if: 'a-'\n    steps: [{run: x}]\n", "if"},
		{"  build:\n    runs-on: linux\n    steps: [{run: x}]\n  test:\n    runs-on: linux\n    name: build\n    steps: [{run: x}]\n", "重名"},
	} {
		_, err := tryOne(c.snippet)
		if err == nil {
			// 单独报出来，不然表格里看不出是哪一行漏了
			t.Errorf("%q：想要 WorkflowError（文案含 %q），结果编译通过", c.snippet, c.why)
			continue
		}
		if _, line, ok := wfErrorIs(t, err, c.why); !ok {
			t.Errorf("%q：想要 WorkflowError（文案含 %q），%s", c.snippet, c.why, line)
		}
	}
}

// wfErrorIs：wantWfErr 的不中断版——给表格驱动的测试用；ok 为假时 line 是一句说明。
func wfErrorIs(t *testing.T, err error, why string) (msg, line string, ok bool) {
	t.Helper()
	var we *WorkflowError
	if !errors.As(err, &we) {
		return "", "得到的不是 WorkflowError：" + err.Error(), false
	}
	if !strings.Contains(we.Msg, why) {
		return we.Msg, "文案里没有想要的子串：" + we.Msg, false
	}
	return we.Msg, "", true
}

func TestWorkflowNeedsCycleIsDetected(t *testing.T) {
	_, err := tryOne("  a:\n    runs-on: linux\n    needs: b\n    steps: [{run: x}]\n" +
		"  b:\n    runs-on: linux\n    needs: a\n    steps: [{run: x}]\n")
	wantWfErr(t, err, "成环")
}

func TestWorkflowStepCountLimit(t *testing.T) {
	steps := strings.Repeat("{run: x}, ", MaxSteps) + "{run: one too many}"
	_, err := tryOne("  build:\n    runs-on: linux\n    steps: [" + steps + "]\n")
	wantWfErr(t, err, "上限")
	// 正好到上限的通过
	if w, err := tryOne("  build:\n    runs-on: linux\n    steps: [" + strings.TrimSuffix(steps, ", {run: one too many}") + "]\n"); err != nil {
		t.Fatalf("正好 %d 步的作业被拒了：%v", MaxSteps, err)
	} else if len(w.Jobs[0].Steps) != MaxSteps {
		t.Fatalf("steps 有 %d 项，想要 %d 项", len(w.Jobs[0].Steps), MaxSteps)
	}
}

func TestWorkflowJobCountLimit(t *testing.T) {
	// 上限按矩阵展开后的作业数算
	values := make([]string, MaxJobs+1)
	for i := range values {
		values[i] = strconv.Itoa(i + 1)
	}
	_, err := tryCompile("on: push\njobs:\n  build:\n    runs-on: linux\n" +
		"    strategy: {matrix: {v: [" + strings.Join(values, ", ") + "]}}\n    steps: [{run: x}]\n")
	wantWfErr(t, err, "上限")
	if w, err := tryCompile("on: push\njobs:\n  build:\n    runs-on: linux\n" +
		"    strategy: {matrix: {v: [" + strings.Join(values[:MaxJobs], ", ") + "]}}\n    steps: [{run: x}]\n"); err != nil {
		t.Fatalf("正好 %d 个作业被拒了：%v", MaxJobs, err)
	} else if len(w.Jobs) != MaxJobs {
		t.Fatalf("展开后 %d 个作业，想要 %d 个", len(w.Jobs), MaxJobs)
	}
}

// ─────────────────────────────────────────────────────────────
// runs-on → 能力
// ─────────────────────────────────────────────────────────────

func TestWorkflowRunsOnMapping(t *testing.T) {
	list := func(items ...string) *List { return &List{Items: strsToAny(items)} }
	for _, c := range []struct {
		label any
		caps  []string
	}{
		{"ubuntu-latest", []string{"linux"}},
		{"ubuntu-22.04", []string{"linux"}},
		{"macos-14", []string{"macos"}},
		{"windows-latest", []string{"windows"}},
		{"LINUX", []string{"linux"}},
		{"self-hosted", []string{}},
		{list("self-hosted"), []string{}},
		{list("self-hosted", "linux", "arm64"), []string{"linux", "arm64"}},
		{list("linux", "linux"), []string{"linux"}},
		{"harmonyos", []string{"harmonyos"}},
		{newDict("labels", list("self-hosted", "ohpcd")), []string{"ohpcd"}},
	} {
		caps, err := LabelsToCapabilities(c.label)
		if err != nil {
			t.Errorf("labels_to_capabilities(%s)：%v", canonJSON(c.label), err)
			continue
		}
		wantStrs(t, "labels_to_capabilities("+canonJSON(c.label)+")", caps, c.caps...)
	}
}

// ─────────────────────────────────────────────────────────────
// 矩阵
// ─────────────────────────────────────────────────────────────

type namedMatrix struct {
	name string
	row  *Dict
}

// matrixOf：模板不引用矩阵轴——各用例自己的矩阵里不一定有 os 轴（引用了不存在的轴是编译错误）。
func matrixOf(t *testing.T, text string) ([]string, []*Dict) {
	t.Helper()
	w := one(t, "  build:\n    runs-on: linux\n    strategy:\n      matrix:\n"+text+"    steps: [{run: x}]\n")
	names := make([]string, 0, len(w.Jobs))
	rows := make([]*Dict, 0, len(w.Jobs))
	for _, j := range w.Jobs {
		names = append(names, j.Name)
		rows = append(rows, j.Matrix)
	}
	return names, rows
}

func wantMatrix(t *testing.T, names []string, rows []*Dict, want ...namedMatrix) {
	t.Helper()
	if len(names) != len(want) || len(rows) != len(want) {
		t.Fatalf("展开成 %d 个作业（%q），想要 %d 个", len(names), names, len(want))
	}
	for i := range want {
		if names[i] != want[i].name {
			t.Errorf("第 %d 个作业叫 %q，想要 %q", i+1, names[i], want[i].name)
		}
		wantJSON(t, "第 "+strconv.Itoa(i+1)+" 个作业的 matrix", rows[i], want[i].row)
	}
}

func TestWorkflowMatrixProductAndDefaultNames(t *testing.T) {
	names, rows := matrixOf(t, "        os: [ubuntu, windows]\n        node: [18, 20]\n")
	wantMatrix(t, names, rows,
		namedMatrix{"build (ubuntu, 18)", newDict("os", "ubuntu", "node", big.NewInt(18))},
		namedMatrix{"build (ubuntu, 20)", newDict("os", "ubuntu", "node", big.NewInt(20))},
		namedMatrix{"build (windows, 18)", newDict("os", "windows", "node", big.NewInt(18))},
		namedMatrix{"build (windows, 20)", newDict("os", "windows", "node", big.NewInt(20))},
	)
}

func TestWorkflowMatrixExcludeThenInclude(t *testing.T) {
	names, rows := matrixOf(t, "        os: [ubuntu, windows]\n"+
		"        exclude: [{os: windows}]\n"+
		"        include: [{os: macos, env: prod}]\n")
	wantMatrix(t, names, rows,
		namedMatrix{"build (ubuntu)", newDict("os", "ubuntu")},
		namedMatrix{"build (macos, prod)", newDict("os", "macos", "env", "prod")},
	)
}

func TestWorkflowMatrixIncludeMergesIntoMatchingAndAll(t *testing.T) {
	names, rows := matrixOf(t, "        os: [ubuntu, windows]\n"+
		"        include:\n"+
		"          - {os: ubuntu, extra: u}\n"+ // 命中轴取值 → 并入 ubuntu 组合
		"          - {note: shared}\n") // 不含轴 → 并入全部组合
	// 显式写了 name 也一样追加矩阵取值——与 Actions 的显示一致
	wantMatrix(t, names, rows,
		namedMatrix{"build (ubuntu, u, shared)", newDict("os", "ubuntu", "extra", "u", "note", "shared")},
		namedMatrix{"build (windows, shared)", newDict("os", "windows", "note", "shared")},
	)
}

func TestWorkflowMatrixIncludeOnlyMakesStandaloneCombinations(t *testing.T) {
	names, rows := matrixOf(t, "        include:\n          - {os: a}\n          - {os: b, x: 1}\n")
	wantMatrix(t, names, rows,
		namedMatrix{"build (a)", newDict("os", "a")},
		namedMatrix{"build (b, 1)", newDict("os", "b", "x", big.NewInt(1))},
	)
}

func TestWorkflowMatrixDisplayNameSubstitutionAndErrors(t *testing.T) {
	w := one(t, "  build:\n    runs-on: linux\n    name: test on ${{ matrix.os }} (${{ matrix.v }})\n"+
		"    strategy:\n      matrix:\n        os: [a, b]\n        v: [1]\n    steps: [{run: x}]\n")
	wantStrs(t, "作业名", jobNames(w), "test on a (1) (a, 1)", "test on b (1) (b, 1)")
	_, err := tryOne("  build:\n    runs-on: linux\n    name: ${{ matrix.nope }}\n" +
		"    strategy:\n      matrix:\n        os: [a]\n    steps: [{run: x}]\n")
	wantWfErr(t, err, "没有的轴")
	_, err = tryOne("  build:\n    runs-on: linux\n    name: ${{ github.ref }}\n" +
		"    strategy:\n      matrix:\n        os: [a]\n    steps: [{run: x}]\n")
	wantWfErr(t, err, "不认识的表达式")
}

func jobNames(w *Workflow) []string {
	names := make([]string, 0, len(w.Jobs))
	for _, j := range w.Jobs {
		names = append(names, j.Name)
	}
	return names
}

func TestWorkflowMatrixBooleansRenderAsWords(t *testing.T) {
	names, _ := matrixOf(t, "        flag: [true, false]\n")
	wantStrs(t, "作业名", names, "build (true)", "build (false)")
}

func TestWorkflowMatrixValuesAreSubstitutedIntoRunsOnEnvDefaultsSteps(t *testing.T) {
	// 矩阵取值是编译期常量：runs-on / env / defaults / 步骤里的 ${{ matrix.轴 }} 在展开时换进去
	// （runs-on 的能力要求因此按组合各算一次）；别的表达式原样留给 Runner 运行时。
	w := one(t, "  build:\n    runs-on: ${{ matrix.os }}\n"+
		"    strategy:\n      matrix:\n        os: [ubuntu-latest, macos-latest]\n        node: [18]\n"+
		"    env:\n"+
		"      N: ${{ matrix.node }}\n"+
		"    defaults:\n"+
		"      run:\n"+
		"        working-directory: d-${{ matrix.node }}\n"+
		"    steps:\n"+
		"      - run: echo ${{ matrix.node }} on ${{ runner.os }}\n"+
		"        working-directory: w-${{ matrix.os }}\n")
	build, mac := w.Jobs[0], w.Jobs[1]
	wantStrs(t, "build.capabilities", build.Capabilities, "linux")
	wantStrs(t, "mac.capabilities", mac.Capabilities, "macos")
	if got := dig(build.Env, "N"); got != "18" {
		t.Fatalf("build.env.N = %v，想要 \"18\"", got)
	}
	if got := dig(build.Defaults, "run", "working-directory"); got != "d-18" {
		t.Fatalf("build.defaults.run.working-directory = %v，想要 d-18", got)
	}
	if got := dig(build.Steps[0], "run"); got != "echo 18 on ${{ runner.os }}" {
		t.Fatalf("build.steps[0].run = %q，想要 \"echo 18 on ${{ runner.os }}\"", got)
	}
	if got := dig(build.Steps[0], "working-directory"); got != "w-ubuntu-latest" {
		t.Fatalf("build.steps[0].working-directory = %q，想要 w-ubuntu-latest", got)
	}
	if got := dig(mac.Steps[0], "working-directory"); got != "w-macos-latest" {
		t.Fatalf("mac.steps[0].working-directory = %q，想要 w-macos-latest", got)
	}
	_, err := tryOne("  build:\n    runs-on: ${{ matrix.nope }}\n    strategy:\n      matrix:\n        os: [a]\n" +
		"    steps: [{run: x}]\n")
	wantWfErr(t, err, "jobs.build.runs-on 引用了矩阵里没有的轴 matrix.nope")
}

func TestWorkflowMatrixScalarsRenderLikeGitHubExpressions(t *testing.T) {
	w := one(t, "  build:\n    runs-on: linux\n    strategy:\n      matrix:\n        v: [true, false, null]\n"+
		"    steps: [{run: 'x=${{ matrix.v }}'}]\n")
	if len(w.Jobs) != 3 {
		t.Fatalf("展开成 %d 个作业，想要 3 个", len(w.Jobs))
	}
	for i, want := range []string{"x=true", "x=false", "x="} {
		if got := dig(w.Jobs[i].Steps[0], "run"); got != want {
			t.Errorf("第 %d 个作业的 run = %v，想要 %q", i+1, got, want)
		}
	}
}

// ─────────────────────────────────────────────────────────────
// 排序
// ─────────────────────────────────────────────────────────────

func TestWorkflowOrderedJobsIsTopologicalAndStable(t *testing.T) {
	w := compileText(t, "on: push\njobs:\n"+
		"  c:\n    runs-on: linux\n    needs: b\n    steps: [{run: x}]\n"+
		"  b:\n    runs-on: linux\n    needs: a\n    steps: [{run: x}]\n"+
		"  a:\n    runs-on: linux\n    strategy: {matrix: {v: [1, 2]}}\n    steps: [{run: x}]\n")
	wantStrs(t, "ordered_jobs", jobNames(&Workflow{Jobs: OrderedJobs(w.Jobs)}), "a (1)", "a (2)", "b", "c")
}

// test_ordered_jobs_keeps_file_order
func TestWorkflowOrderedJobsKeepsFileOrder(t *testing.T) {
	// 文件顺序与依赖不冲突时就是文件顺序：不依赖别人的 lint 写在最后，不能因为「层级浅」排到 test 前面
	// （GitHub 的作业列表是文件顺序）
	w := compileText(t, "on: push\njobs:\n"+
		"  build:\n    runs-on: linux\n    steps: [{run: x}]\n"+
		"  test:\n    runs-on: linux\n    needs: build\n    steps: [{run: x}]\n"+
		"  lint:\n    runs-on: linux\n    steps: [{run: x}]\n")
	wantStrs(t, "ordered_jobs", jobNames(&Workflow{Jobs: OrderedJobs(w.Jobs)}), "build", "test", "lint")
	// 多夹一层：deploy 依赖 test，lint 仍留在文件里的位置
	w = compileText(t, "on: push\njobs:\n"+
		"  build:\n    runs-on: linux\n    steps: [{run: x}]\n"+
		"  test:\n    runs-on: linux\n    needs: build\n    steps: [{run: x}]\n"+
		"  lint:\n    runs-on: linux\n    steps: [{run: x}]\n"+
		"  deploy:\n    runs-on: linux\n    needs: [test, lint]\n    steps: [{run: x}]\n")
	wantStrs(t, "ordered_jobs（多夹一层）", jobNames(&Workflow{Jobs: OrderedJobs(w.Jobs)}),
		"build", "test", "lint", "deploy")
}

// test_ordered_jobs_does_not_hang_on_a_bad_graph
func TestWorkflowOrderedJobsDoesNotHangOnABadGraph(t *testing.T) {
	// 成环 / 依赖不存在在编译阶段已经拒绝；排序函数自己遇到时不该循环：
	// 环上的、依赖落空的，连同剩下的都按文件顺序接在后面（Python 用 dataclasses.replace 改 needs，这里是复制一份作业）
	w := compileText(t, "on: push\njobs:\n"+
		"  a:\n    runs-on: linux\n    steps: [{run: x}]\n"+
		"  b:\n    runs-on: linux\n    steps: [{run: x}]\n")
	a, b := *w.Jobs[0], *w.Jobs[1]
	a.Needs, b.Needs = []string{"b"}, []string{"a"}
	wantStrs(t, "ordered_jobs（成环）", jobNames(&Workflow{Jobs: OrderedJobs([]*Job{&a, &b})}), "a", "b")
	orphan, plain := *w.Jobs[1], *w.Jobs[0]
	orphan.Needs = []string{"ghost"}
	wantStrs(t, "ordered_jobs（依赖不存在）", jobNames(&Workflow{Jobs: OrderedJobs([]*Job{&orphan, &plain})}), "b", "a")
}

// ─────────────────────────────────────────────────────────────
// 通配
// ─────────────────────────────────────────────────────────────

func TestWorkflowGlobMatch(t *testing.T) {
	for _, c := range []struct {
		pattern, value string
		want           bool
	}{
		{"main", "main", true},
		{"main", "Main", true},
		{"main", "dev", false},
		{"releases/*", "releases/1.0", true},
		{"releases/*", "releases/a/b", false},
		{"releases/**", "releases/a/b", true},
		{"feat?re", "feature", true},
		{"feat?ure", "feat/xure", false},
		{"v[0-9]+", "v1+", true},
		{"v[0-9]+", "va+", false},
		{"*.md", "docs/a.md", false}, // * 不跨 /
		{"**.md", "docs/a.md", true},
	} {
		got, err := GlobMatch(c.pattern, c.value)
		if err != nil {
			t.Errorf("glob_match(%q, %q)：%v", c.pattern, c.value, err)
			continue
		}
		if got != c.want {
			t.Errorf("glob_match(%q, %q) = %t，想要 %t", c.pattern, c.value, got, c.want)
		}
	}
}
