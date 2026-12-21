package runs

// manual_dispatch：手动触发的声明怎么读（原实现的单元测试里 manual_dispatch 的几条，
// 外加声明写坏时逐条的文案）。

import (
	"errors"
	"math/big"
	"strings"
	"testing"

	"github.com/OpenHarmonyPCDeveloper/ohpcd-kernel/py"
	"github.com/OpenHarmonyPCDeveloper/ohpcd-kernel/pydjson"
)

// dispatchJSON：声明列表按接口应答的写法（pydantic 的 JSON 模式）写出来。
func dispatchJSON(t *testing.T, inputs []*DispatchInput) string {
	t.Helper()
	list := make([]any, 0, len(inputs))
	for _, one := range inputs {
		list = append(list, one.ToDict())
	}
	text, err := pydjson.MarshalString(list)
	if err != nil {
		t.Fatal(err)
	}
	return text
}

func parseDoc(t *testing.T, text string) *Dict {
	t.Helper()
	doc, err := ParseWorkflow(text)
	if err != nil {
		t.Fatalf("parse_workflow：%v", err)
	}
	return doc
}

func TestManualDispatchReadsTheDeclaration(t *testing.T) {
	doc := parseDoc(t, "name: CI\non:\n  workflow_dispatch:\n    inputs:\n      target:\n        description: 部署到哪\n"+
		"        type: choice\n        options: [staging, production]\n        default: staging\njobs: {}\n")
	manual, inputs, err := ManualDispatch(doc)
	if err != nil {
		t.Fatalf("manual_dispatch：%v", err)
	}
	if !manual {
		t.Fatal("应当能手动触发")
	}
	if got := dispatchJSON(t, inputs); got != `[{"name":"target","description":"部署到哪","required":false,"default":"staging",`+
		`"type":"choice","options":["staging","production"]}]` {
		t.Errorf("声明读出来是 %s", got)
	}
}

// 列表说「能手动触发」的，送一个 workflow_dispatch 事件来就一定触发；说不能的一定不触发。
func TestManualDispatchAgreesWithMatchEvent(t *testing.T) {
	for _, text := range []string{
		"on: push\njobs: {}\n",
		"on: workflow_dispatch\njobs: {}\n",
		"on: [push, workflow_dispatch]\njobs: {}\n",
	} {
		doc := parseDoc(t, text)
		triggered, _, err := MatchEvent(dGet(doc, "on"), unitEvent("name", "workflow_dispatch"))
		if err != nil {
			t.Fatalf("%q：%v", text, err)
		}
		manual, _, err := ManualDispatch(doc)
		if err != nil {
			t.Fatalf("%q：%v", text, err)
		}
		if manual != triggered {
			t.Errorf("%q：manual_dispatch 说 %t，match_event 说 %t", text, manual, triggered)
		}
	}
}

// 作业写得再离谱也不影响「能不能手动触发」——那是建 run 时的事。
func TestManualDispatchDoesNotCompileJobs(t *testing.T) {
	doc := parseDoc(t, "on: workflow_dispatch\njobs:\n  a:\n    uses: someone/repo/.github/workflows/x.yml@v1\n")
	manual, inputs, err := ManualDispatch(doc)
	if err != nil || !manual || len(inputs) != 0 {
		t.Errorf("得到 (%t, %v, %v)", manual, inputs, err)
	}
}

func TestManualDispatchReportsBrokenDeclarations(t *testing.T) {
	broken := parseDoc(t, "on:\n  workflow_dispatch:\n    inputs:\n      a:\n        type: choice\njobs: {}\n")
	wantWfErr(t, errOfDispatch(broken), "on.workflow_dispatch.inputs.a.options")
	doc := NewDict()
	if err := doc.Set("jobs", NewDict()); err != nil {
		t.Fatal(err)
	}
	wantWfErr(t, errOfDispatch(doc), "缺 on")
}

func errOfDispatch(doc *Dict) error {
	_, _, err := ManualDispatch(doc)
	return err
}

// 声明写坏时的文案逐条对（位置写全，原因说清）。
func TestManualDispatchErrorTexts(t *testing.T) {
	const inputs = "on:\n  workflow_dispatch:\n    inputs:\n"
	for _, c := range []struct{ tail, want string }{
		{"      a: 7\njobs: {}\n", "on.workflow_dispatch.inputs.a 必须是映射"},
		{"      a b:\n        type: string\njobs: {}\n", "on.workflow_dispatch.inputs 的输入名不合法：'a b'"},
		{"      1:\n        type: string\njobs: {}\n", "on.workflow_dispatch.inputs 的输入名不合法：'1'"},
		{"      a:\n        label: x\n        zeta: y\njobs: {}\n", "on.workflow_dispatch.inputs.a 不认识的键：label, zeta"},
		{"      a:\n        description: [x]\njobs: {}\n", "on.workflow_dispatch.inputs.a.description 必须是字符串"},
		{"      a:\n        required: yes please\njobs: {}\n", "on.workflow_dispatch.inputs.a.required 必须是 true / false"},
		{"      a:\n        type: text\njobs: {}\n", "on.workflow_dispatch.inputs.a.type 必须是 ['string', 'boolean', 'choice', 'number', 'environment'] 之一"},
		{"      a:\n        type: 7\njobs: {}\n", "on.workflow_dispatch.inputs.a.type 必须是 ['string', 'boolean', 'choice', 'number', 'environment'] 之一"},
		{"      a:\n        type: string\n        options: [x]\njobs: {}\n", "on.workflow_dispatch.inputs.a.options 只用于 type: choice"},
		{"      a:\n        type: choice\njobs: {}\n", "on.workflow_dispatch.inputs.a.options 必须是非空的选项数组（type: choice 必须给）"},
		{"      a:\n        type: choice\n        options: []\njobs: {}\n", "on.workflow_dispatch.inputs.a.options 必须是非空的选项数组（type: choice 必须给）"},
		{"      a:\n        type: choice\n        options: [x, '  ']\njobs: {}\n", "on.workflow_dispatch.inputs.a.options 必须是非空的选项数组（type: choice 必须给）"},
		{"      a:\n        type: choice\n        options: [x, 1]\njobs: {}\n", "on.workflow_dispatch.inputs.a.options 必须是非空的选项数组（type: choice 必须给）"},
		{"      a:\n        type: choice\n        options: [x, y]\n        default: z\njobs: {}\n", "on.workflow_dispatch.inputs.a.default 与 type: choice 不符"},
		{"      a:\n        type: string\n        default: 1\njobs: {}\n", "on.workflow_dispatch.inputs.a.default 与 type: string 不符"},
		{"      a:\n        type: string\n        default: true\njobs: {}\n", "on.workflow_dispatch.inputs.a.default 与 type: string 不符"},
		{"      a:\n        type: environment\n        default: 1.5\njobs: {}\n", "on.workflow_dispatch.inputs.a.default 与 type: environment 不符"},
		{"      a:\n        type: boolean\n        default: 1\njobs: {}\n", "on.workflow_dispatch.inputs.a.default 与 type: boolean 不符"},
		{"      a:\n        type: boolean\n        default: 'true'\njobs: {}\n", "on.workflow_dispatch.inputs.a.default 与 type: boolean 不符"},
		{"      a:\n        type: number\n        default: abc\njobs: {}\n", "on.workflow_dispatch.inputs.a.default 与 type: number 不符"},
		{"      a:\n        type: number\n        default: true\njobs: {}\n", "on.workflow_dispatch.inputs.a.default 与 type: number 不符"},
		{"      a:\n        type: number\n        default: .nan\njobs: {}\n", "on.workflow_dispatch.inputs.a.default 与 type: number 不符"},
		{"      a:\n        type: number\n        default: .inf\njobs: {}\n", "on.workflow_dispatch.inputs.a.default 与 type: number 不符"},
	} {
		_, _, err := ManualDispatch(parseDoc(t, inputs+c.tail))
		if got := wantWfErr(t, err, c.want); got != c.want {
			t.Errorf("%q：文案是 %q", c.tail, got)
		}
	}
	// inputs 本身不是映射；顶层缺 on；name 不是字符串
	_, _, err := ManualDispatch(parseDoc(t, "on:\n  workflow_dispatch:\n    inputs: x\njobs: {}\n"))
	if got := wantWfErr(t, err, "on.workflow_dispatch.inputs 必须是映射"); got != "on.workflow_dispatch.inputs 必须是映射" {
		t.Errorf("文案是 %q", got)
	}
	_, _, err = ManualDispatch(parseDoc(t, "name: [a, b]\non: workflow_dispatch\njobs: {}\n"))
	if got := wantWfErr(t, err, "name 必须是字符串"); got != "name 必须是字符串" {
		t.Errorf("文案是 %q", got)
	}
	_, _, err = ManualDispatch(parseDoc(t, "jobs: {}\n"))
	if got := wantWfErr(t, err, "缺 on（触发事件）"); got != "缺 on（触发事件）" {
		t.Errorf("文案是 %q", got)
	}
}

// 缺省值的写法：声明里是什么类型，接口应答里就是什么类型（整数、浮点、布尔、字符串、null）。
func TestDispatchInputDefaultsAreWrittenAsTheyWereDeclared(t *testing.T) {
	doc := parseDoc(t, "on:\n  workflow_dispatch:\n    inputs:\n"+
		"      i:\n        type: number\n        default: 2\n"+
		"      f:\n        type: number\n        default: 2.5\n"+
		"      e:\n        type: number\n        default: 1.0e+3\n"+
		"      big:\n        type: number\n        default: 100000000000000000000000000000000000000000000000000000000000000000\n"+
		"      b:\n        type: boolean\n        default: true\n"+
		"      s:\n        type: string\n        default: ' x '\n"+
		"      none:\n        type: string\n"+
		"      env:\n        type: environment\n        description: 环境\n        required: true\njobs: {}\n")
	_, inputs, err := ManualDispatch(doc)
	if err != nil {
		t.Fatal(err)
	}
	if got := dispatchJSON(t, inputs); got != `[{"name":"i","description":null,"required":false,"default":2,"type":"number","options":null},`+
		`{"name":"f","description":null,"required":false,"default":2.5,"type":"number","options":null},`+
		`{"name":"e","description":null,"required":false,"default":1000.0,"type":"number","options":null},`+
		`{"name":"big","description":null,"required":false,"default":100000000000000000000000000000000000000000000000000000000000000000,"type":"number","options":null},`+
		`{"name":"b","description":null,"required":false,"default":true,"type":"boolean","options":null},`+
		`{"name":"s","description":null,"required":false,"default":" x ","type":"string","options":null},`+
		`{"name":"none","description":null,"required":false,"default":null,"type":"string","options":null},`+
		`{"name":"env","description":"环境","required":true,"default":null,"type":"environment","options":null}]` {
		t.Errorf("声明读出来是 %s", got)
	}
	// 每个声明的键值在 Go 这边的类型
	if n, ok := inputs[0].Default.(*big.Int); !ok || n.String() != "2" {
		t.Errorf("整数缺省值的类型是 %T", inputs[0].Default)
	}
	if f, ok := inputs[1].Default.(float64); !ok || f != 2.5 {
		t.Errorf("浮点缺省值的类型是 %T", inputs[1].Default)
	}
	if inputs[2].Default.(float64) != 1000 {
		t.Errorf("1e3 读成了 %v", inputs[2].Default)
	}
	if inputs[6].Required || !inputs[7].Required {
		t.Errorf("required：%t %t", inputs[7].Required, inputs[8].Required)
	}
}

// 放不进浮点范围的整数缺省值：Python 那边 math.isfinite 抛的是没被接住的 OverflowError（不是 WorkflowError），
// 这里保持同一形状——调用方按 500 处理，不把它当成「声明读不了」。
func TestDispatchDefaultHugeIntIsAnOverflowNotAWorkflowError(t *testing.T) {
	zeros := strings.Repeat("0", 400)
	_, _, err := ManualDispatch(parseDoc(t, "on:\n  workflow_dispatch:\n    inputs:\n      a:\n        type: number\n        default: 1"+zeros+"\njobs: {}\n"))
	var we *WorkflowError
	if errors.As(err, &we) {
		t.Fatalf("巨大的整数缺省值被当成了声明错误：%v", err)
	}
	var ie *py.InternalError
	if !errors.As(err, &ie) || ie.Kind != "OverflowError" {
		t.Fatalf("想要 OverflowError，得到 %v", err)
	}
	// 刚好放得下的（2 的 1023 次方）没问题
	_, inputs, err := ManualDispatch(parseDoc(t, "on:\n  workflow_dispatch:\n    inputs:\n      a:\n        type: number\n        default: "+
		new(big.Int).Lsh(big.NewInt(1), 1023).String()+"\njobs: {}\n"))
	if err != nil {
		t.Fatalf("2^1023：%v", err)
	}
	if n, ok := inputs[0].Default.(*big.Int); !ok || n.BitLen() != 1024 {
		t.Errorf("2^1023 读成了 %v", inputs[0].Default)
	}
}
