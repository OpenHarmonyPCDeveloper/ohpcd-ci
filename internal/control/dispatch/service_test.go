package dispatch

// service.go 的业务整理（不连库、不联网——接入层用桩替）。
//
// 四块：接入层给的工作流文件怎么读成「能不能手动触发 + 要填哪些输入」（含读不了的文件）；调用方给的输入
// 怎么对照声明校验、补默认值（ResolveInputs）；触发之前怎么先找到要触发的工作流；接入层说成功却没建出
// run 时为什么必须报错。外加进程内那一个客户端的来去。

import (
	"context"
	"encoding/json"
	"strings"
	"testing"

	"github.com/OpenHarmonyPCDeveloper/ohpcd-ci/internal/control/runs"
	"github.com/OpenHarmonyPCDeveloper/ohpcd-kernel/control"
	"github.com/OpenHarmonyPCDeveloper/ohpcd-kernel/control/domain"
	"github.com/OpenHarmonyPCDeveloper/ohpcd-kernel/py"
)

const (
	releasePath = ".github/workflows/release.yml"
	originRunID = "99999999-8888-4777-8666-555555555555" // 被重新运行的 run
)

var manual = `
name: CI
on:
  push:
    branches: [main]
  workflow_dispatch:
    inputs:
      environment:
        description: 部署到哪个环境
        required: true
        type: environment
      debug:
        type: boolean
        default: false
      retries:
        type: number
        default: 2
      target:
        type: choice
        options: [staging, production]
        default: staging
      note:
        description: 备注
jobs:
  build:
    runs-on: ubuntu-latest
    steps:
      - run: echo build
`

// manualInputsJSON：上面那份声明读出来之后的写法（接口应答里的 inputs）。
const manualInputsJSON = `[{"name":"environment","description":"部署到哪个环境","required":true,"default":null,"type":"environment","options":null},` +
	`{"name":"debug","description":null,"required":false,"default":false,"type":"boolean","options":null},` +
	`{"name":"retries","description":null,"required":false,"default":2,"type":"number","options":null},` +
	`{"name":"target","description":null,"required":false,"default":"staging","type":"choice","options":["staging","production"]},` +
	`{"name":"note","description":"备注","required":false,"default":null,"type":"string","options":null}]`

// 调用方给的（必填的给了，布尔给的是 JSON 的 true）→ 发给接入层的：声明的每个参数都在、全是字符串
func given() *py.OD {
	return py.NewOD("environment", "production", "debug", true, "target", "staging")
}

const resolvedJSON = `{"environment":"production","debug":"true","retries":"2","target":"staging","note":null}`

// listingOf：接入层给的「取工作流文件」的应答（ref 是 main）。
func stubListing(items ...[2]string) *Listing {
	ref := "main"
	out := &Listing{HeadSHA: headSHA, Ref: &ref}
	for _, it := range items {
		out.Items = append(out.Items, WorkflowFile{Path: it[0], Content: it[1]})
	}
	return out
}

// resultOf：接入层给的「手动触发 / 重新运行」的应答（缺省 created=0）。
func stubResult(runs ...*py.OD) *Result {
	list := make([]any, 0, len(runs))
	for _, r := range runs {
		list = append(list, r)
	}
	return &Result{DeliveryID: "dispatch-1", HeadSHA: headSHA, Runs: list, Created: json.Number("0")}
}

// runRef：接入层给的一个 run 引用（新建那一种形状）。
func runRef(over ...any) *py.OD {
	dict := runRefDict("run_id", runID)
	for i := 0; i < len(over); i += 2 {
		dict.Set(over[i].(string), over[i+1])
	}
	return dict
}

// stubIngress：替身接入层——记下每次调用，按预设应答（或返回预设的错误）。
//
// files 是「取工作流文件」的应答，answer 是「手动触发 / 重新运行」的应答；err 对三条调用都生效，
// listingError 只对取文件生效。
type stubIngress struct {
	files        *Listing
	answer       *Result
	err          error
	listingError error
	calls        []string
	bodies       []DispatchCall
	reruns       []string
	providers    []string // 每次取文件时交给接入层的平台（与 calls 里的 fetch_workflows 一一对应）
}

func (s *stubIngress) FetchWorkflows(_ context.Context, _ string, _ *string, provider string) (*Listing, error) {
	s.calls = append(s.calls, "fetch_workflows")
	s.providers = append(s.providers, provider)
	if s.listingError != nil {
		return nil, s.listingError
	}
	if s.err != nil {
		return nil, s.err
	}
	return s.files, nil
}

func (s *stubIngress) Dispatch(_ context.Context, in DispatchCall) (*Result, error) {
	s.calls = append(s.calls, "dispatch")
	s.bodies = append(s.bodies, in)
	if s.err != nil {
		return nil, s.err
	}
	return s.answer, nil
}

func (s *stubIngress) Rerun(_ context.Context, deliveryID string, in RerunCall) (*Result, error) {
	s.calls = append(s.calls, "rerun")
	s.reruns = append(s.reruns, strings.Join([]string{deliveryID, in.Actor, in.Workflow, in.RerunOf}, " "))
	if s.err != nil {
		return nil, s.err
	}
	return s.answer, nil
}

// stubbed：手动触发的业务，接入层换成桩。
func stubbed(stub *stubIngress) *Service {
	return &Service{GetIngress: func() (Ingress, error) { return stub, nil }}
}

// trigger：在 main 上触发 ci.yml，输入用 given()；over 覆盖其中任意一项。
func trigger(s *Service, over ...any) (*Result, error) {
	in := TriggerInput{Repo: "ohpcd/demo", Ref: "main", WorkflowPath: ciPath, Inputs: given(), Actor: "alice"}
	for i := 0; i < len(over); i += 2 {
		switch over[i].(string) {
		case "ref":
			in.Ref = over[i+1].(string)
		case "workflow_path":
			in.WorkflowPath = over[i+1].(string)
		case "inputs":
			in.Inputs = over[i+1].(*py.OD)
		case "actor":
			in.Actor = over[i+1].(string)
		case "provider":
			in.Provider = over[i+1].(string)
		}
	}
	return s.Trigger(context.Background(), in)
}

// dumps：校验通过的结果按 JSON 写出来（键序照声明的顺序）。
func dumps(t *testing.T, out *py.OD) string {
	t.Helper()
	text, err := py.Dumps(out)
	if err != nil {
		t.Fatal(err)
	}
	return text
}

// ─────────────────────────────────────────────────────────────
// 工作流文件 → 手动触发的声明
// ─────────────────────────────────────────────────────────────

func TestDescribeManualWorkflowWithEveryInputType(t *testing.T) {
	out, items, err := describe(stubListing([2]string{ciPath, manual}), strp("main"))
	if err != nil {
		t.Fatal(err)
	}
	if len(items) != 1 {
		t.Fatalf("列表里有 %d 项", len(items))
	}
	if got := dumps(t, out); got != `{"ref":"main","head_sha":"`+headSHA+`","items":[{"workflow_path":"`+ciPath+
		`","workflow_name":"CI","manual":true,"inputs":`+manualInputsJSON+`,"error":null}]}` {
		t.Errorf("列表的应答是 %s", got)
	}
}

func TestDescribeManualWithoutInputs(t *testing.T) {
	for _, content := range []string{
		"on: workflow_dispatch\njobs: {}\n",
		// YAML 1.1 把裸键 on 读成布尔 True（解析器会改回字符串键，这里也要认）
		"on:\n  workflow_dispatch:\njobs: {}\n",
		"on: [push, workflow_dispatch]\njobs: {}\n",
	} {
		out, _, err := describe(stubListing([2]string{ciPath, content}), nil)
		if err != nil {
			t.Fatalf("%q: %v", content, err)
		}
		if got := dumps(t, out); got != `{"ref":"main","head_sha":"`+headSHA+`","items":[{"workflow_path":"`+ciPath+
			`","workflow_name":null,"manual":true,"inputs":[],"error":null}]}` {
			t.Errorf("%q：列表的应答是 %s", content, got)
		}
	}
}

func TestDescribePlainPushWorkflowIsNotManual(t *testing.T) {
	out, _, err := describe(stubListing([2]string{ciPath, "on: push\njobs: {}\n"}), nil)
	if err != nil {
		t.Fatal(err)
	}
	if got := dumps(t, out); got != `{"ref":"main","head_sha":"`+headSHA+`","items":[{"workflow_path":"`+ciPath+
		`","workflow_name":null,"manual":false,"inputs":[],"error":null}]}` {
		t.Errorf("列表的应答是 %s", got)
	}
}

// 读不了的文件照样占一项：manual=false、inputs 为空、error 写明原因；别的文件不受影响。
func TestDescribeUnreadableFilesDoNotBreakTheListing(t *testing.T) {
	for _, c := range []struct{ content, why string }{
		{"on: [\n", "YAML"},
		{"- a\n- b\n", "顶层"},
		{"jobs: {}\n", "缺 on"},
		{"name: [a, b]\non: workflow_dispatch\njobs: {}\n", "name 必须是字符串"},
		{"on: 7\njobs: {}\n", "on 必须是"},
		{"on:\n  workflow_dispatch:\n    inputs: x\njobs: {}\n", "inputs 必须是映射"},
		{"on:\n  workflow_dispatch:\n    inputs:\n      a b:\n        type: string\njobs: {}\n", "输入名不合法"},
		{"on:\n  workflow_dispatch:\n    inputs:\n      a: text\njobs: {}\n", "必须是映射"},
		{"on:\n  workflow_dispatch:\n    inputs:\n      a:\n        type: text\njobs: {}\n", "type 必须是"},
		{"on:\n  workflow_dispatch:\n    inputs:\n      a:\n        type: string\n        label: x\njobs: {}\n", "不认识的键：label"},
		{"on:\n  workflow_dispatch:\n    inputs:\n      a:\n        type: choice\njobs: {}\n", "options 必须是非空的选项数组"},
		{"on:\n  workflow_dispatch:\n    inputs:\n      a:\n        type: string\n        options: [x]\njobs: {}\n", "options 只用于 type: choice"},
		{"on:\n  workflow_dispatch:\n    inputs:\n      a:\n        type: choice\n        options: [x, y]\n        default: z\njobs: {}\n", "default 与 type: choice 不符"},
		{"on:\n  workflow_dispatch:\n    inputs:\n      a:\n        type: number\n        default: abc\njobs: {}\n", "default 与 type: number 不符"},
		{"on:\n  workflow_dispatch:\n    inputs:\n      a:\n        type: boolean\n        default: 1\njobs: {}\n", "default 与 type: boolean 不符"},
		{"on:\n  workflow_dispatch:\n    inputs:\n      a:\n        required: yes please\njobs: {}\n", "required 必须是 true / false"},
	} {
		out, items, err := describe(stubListing([2]string{ciPath, c.content}, [2]string{releasePath, manual}), nil)
		if err != nil {
			t.Fatalf("%q: %v", c.content, err)
		}
		if len(items) != 2 {
			t.Fatalf("%q：列表里有 %d 项", c.content, len(items))
		}
		broken, good := items[0], items[1]
		if broken.path != ciPath || broken.manual || len(broken.inputs) != 0 || broken.errText == nil ||
			!strings.Contains(*broken.errText, c.why) {
			t.Errorf("%q：读不了的文件整理成了 %+v", c.content, broken)
		}
		if !good.manual || good.errText != nil {
			t.Errorf("%q：别的文件受了影响：%+v", c.content, good)
		}
		if out.Vals["head_sha"] != headSHA {
			t.Errorf("%q：head_sha 是 %v", c.content, out.Vals["head_sha"])
		}
		// error 截到 300 个字符
		if n := len([]rune(*broken.errText)); n > MaxErrorChars {
			t.Errorf("%q：error 有 %d 个字符", c.content, n)
		}
	}
}

func TestDescribeEmptyRepository(t *testing.T) {
	out, _, err := describe(stubListing(), nil)
	if err != nil {
		t.Fatal(err)
	}
	if got := dumps(t, out); got != `{"ref":"main","head_sha":"`+headSHA+`","items":[]}` {
		t.Errorf("空仓库的应答是 %s", got)
	}
}

func TestDescribeOrderAndNamesFollowTheFiles(t *testing.T) {
	out, _, err := describe(stubListing(
		[2]string{releasePath, "name: Release\non: workflow_dispatch\njobs: {}\n"},
		[2]string{ciPath, "on: workflow_dispatch\njobs: {}\n"},
		[2]string{".github/workflows/x/y.yml", manual},
	), nil)
	if err != nil {
		t.Fatal(err)
	}
	if got := dumps(t, out); got != `{"ref":"main","head_sha":"`+headSHA+`","items":[`+
		`{"workflow_path":"`+releasePath+`","workflow_name":"Release","manual":true,"inputs":[],"error":null},`+
		`{"workflow_path":"`+ciPath+`","workflow_name":null,"manual":true,"inputs":[],"error":null},`+
		`{"workflow_path":".github/workflows/x/y.yml","workflow_name":"CI","manual":true,"inputs":`+manualInputsJSON+`,"error":null}]}` {
		t.Errorf("列表的应答是 %s", got)
	}
}

func TestDescribeRefEchoesTheRequestOrFallsBackToWhatTheIngressResolved(t *testing.T) {
	given := stubListing([2]string{ciPath, manual})
	out, _, err := describe(given, strp("dev"))
	if err != nil {
		t.Fatal(err)
	}
	if out.Vals["ref"] != "dev" {
		t.Errorf("给了 ref 时应原样回，得到 %v", out.Vals["ref"])
	}
	out, _, err = describe(given, nil)
	if err != nil {
		t.Fatal(err)
	}
	if out.Vals["ref"] != "main" {
		t.Errorf("没给 ref 时应回接入层解析出来的，得到 %v", out.Vals["ref"])
	}
	withoutRef := stubListing([2]string{ciPath, manual})
	withoutRef.Ref = nil
	out, _, err = describe(withoutRef, nil)
	if err != nil {
		t.Fatal(err)
	}
	if v, has := out.Get("ref"); !has || v != nil {
		t.Errorf("接入层没说 ref 时应是 null，得到 %v", v)
	}
	// 接入层给的是空串：同样当没说
	empty := stubListing([2]string{ciPath, manual})
	empty.Ref = strp("")
	out, _, err = describe(empty, nil)
	if err != nil {
		t.Fatal(err)
	}
	if v, _ := out.Get("ref"); v != nil {
		t.Errorf("接入层给了空串的 ref 时应是 null，得到 %v", v)
	}
}

// ─────────────────────────────────────────────────────────────
// 输入：对照声明校验、补默认值
// ─────────────────────────────────────────────────────────────

// manualDeclared：MANUAL 这份声明解析出来的输入（ResolveInputs 的对照表）。
func manualDeclared(t *testing.T) []*runs.DispatchInput {
	t.Helper()
	doc, err := runs.ParseWorkflow(manual)
	if err != nil {
		t.Fatal(err)
	}
	_, declared, err := runs.ManualDispatch(doc)
	if err != nil {
		t.Fatal(err)
	}
	return declared
}

func resolve(t *testing.T, given *py.OD) (*py.OD, error) {
	t.Helper()
	return ResolveInputs(manualDeclared(t), given)
}

func num(text string) json.Number { return json.Number(text) }

func TestResolveInputsEveryDeclaredParameterIsPresentAsAString(t *testing.T) {
	out, err := resolve(t, py.NewOD("environment", "production", "debug", true, "retries", num("3"), "target", "staging", "note", "hi"))
	if err != nil {
		t.Fatal(err)
	}
	if got := dumps(t, out); got != `{"environment":"production","debug":"true","retries":"3","target":"staging","note":"hi"}` {
		t.Errorf("得到 %s", got)
	}
}

func TestResolveInputsOmittedParametersTakeTheirDefaultsAsStrings(t *testing.T) {
	// 漏填的取声明里的默认值；布尔 false 是 "false"，数字 2 是 "2"；没有默认值的是 null。
	out, err := resolve(t, py.NewOD("environment", "production"))
	if err != nil {
		t.Fatal(err)
	}
	if got := dumps(t, out); got != `{"environment":"production","debug":"false","retries":"2","target":"staging","note":null}` {
		t.Errorf("得到 %s（键序应照声明的顺序）", got)
	}
}

func TestResolveInputsAnExplicitNullCountsAsNotGiven(t *testing.T) {
	out, err := resolve(t, py.NewOD("environment", "production", "debug", nil))
	if err != nil {
		t.Fatal(err)
	}
	if out.Vals["debug"] != "false" {
		t.Errorf("debug = %v", out.Vals["debug"])
	}
	_, err = resolve(t, py.NewOD("environment", nil))
	e := wantError(t, err, 422, domain.CodeValidation)
	if e.Message != "缺少必填的输入参数：environment" {
		t.Errorf("文案是 %q", e.Message)
	}
}

func TestResolveInputsNamesTheDeclarationDoesNotHaveAreRejected(t *testing.T) {
	e := wantError(t, errOf(func() error {
		_, err := resolve(t, py.NewOD("environment", "production", "zeta", num("1"), "alpha", num("2")))
		return err
	}),
		422, domain.CodeValidation)
	if e.Message != "inputs 里有工作流没有声明的参数：alpha、zeta" {
		t.Errorf("文案是 %q", e.Message)
	}
}

func TestResolveInputsAWorkflowWithoutDeclaredInputsAcceptsNone(t *testing.T) {
	e := wantError(t, errOf(func() error { _, err := ResolveInputs(nil, py.NewOD("x", "1")); return err }), 422, domain.CodeValidation)
	if e.Message != "inputs 里有工作流没有声明的参数：x" {
		t.Errorf("文案是 %q", e.Message)
	}
	out, err := ResolveInputs(nil, py.NewOD())
	if err != nil {
		t.Fatal(err)
	}
	if got := dumps(t, out); got != "{}" {
		t.Errorf("得到 %s", got)
	}
	// 没给 inputs 也一样
	out, err = ResolveInputs(nil, nil)
	if err != nil {
		t.Fatal(err)
	}
	if got := dumps(t, out); got != "{}" {
		t.Errorf("得到 %s", got)
	}
}

func TestResolveInputsAMissingRequiredParameterIsReportedByName(t *testing.T) {
	e := wantError(t, errOf(func() error { _, err := resolve(t, py.NewOD()); return err }), 422, domain.CodeValidation)
	if e.Message != "缺少必填的输入参数：environment" {
		t.Errorf("文案是 %q", e.Message)
	}
}

func TestResolveInputsBooleanValues(t *testing.T) {
	for value, stored := range map[any]string{true: "true", false: "false", "TRUE": "true", " False ": "false", "True": "true"} {
		out, err := resolve(t, py.NewOD("environment", "x", "debug", value))
		if err != nil {
			t.Fatalf("debug=%#v: %v", value, err)
		}
		if out.Vals["debug"] != stored {
			t.Errorf("debug=%#v → %v，应为 %q", value, out.Vals["debug"], stored)
		}
	}
}

func TestResolveInputsValuesThatAreNotBooleanAreRejected(t *testing.T) {
	for _, value := range []any{"yes", "1", num("1"), num("0"), "", "truee"} {
		_, err := resolve(t, py.NewOD("environment", "x", "debug", value))
		e := wantError(t, err, 422, domain.CodeValidation)
		if e.Message != "输入参数 debug 必须是布尔值（true / false）" {
			t.Errorf("debug=%#v：文案是 %q", value, e.Message)
		}
	}
}

func TestResolveInputsNumberValues(t *testing.T) {
	for value, stored := range map[any]string{
		num("3"): "3", num("2.5"): "2.5", "3": "3", " 1e3 ": "1e3", "-0.5": "-0.5",
		num("100000000000000000000"): "100000000000000000000", float64(2.5): "2.5", num("1.0"): "1.0", "+7": "+7",
	} {
		out, err := resolve(t, py.NewOD("environment", "x", "retries", value))
		if err != nil {
			t.Fatalf("retries=%#v: %v", value, err)
		}
		if out.Vals["retries"] != stored {
			t.Errorf("retries=%#v → %v，应为 %q", value, out.Vals["retries"], stored)
		}
	}
}

func TestResolveInputsValuesThatAreNotNumbersAreRejected(t *testing.T) {
	for _, value := range []any{"abc", "", "3_000", "NaN", "inf", "1e", true, "3x", " 3 4 ", num("1e999")} {
		_, err := resolve(t, py.NewOD("environment", "x", "retries", value))
		e := wantError(t, err, 422, domain.CodeValidation)
		if e.Message != "输入参数 retries 必须是数字" {
			t.Errorf("retries=%#v：文案是 %q", value, e.Message)
		}
	}
}

func TestResolveInputsAChoiceMustBeOneOfTheOptions(t *testing.T) {
	out, err := resolve(t, py.NewOD("environment", "x", "target", "production"))
	if err != nil {
		t.Fatal(err)
	}
	if out.Vals["target"] != "production" {
		t.Errorf("target=production → %v", out.Vals["target"])
	}
	e := wantError(t, errOf(func() error { _, err := resolve(t, py.NewOD("environment", "x", "target", "prod")); return err }),
		422, domain.CodeValidation)
	if e.Message != "输入参数 target 必须是以下之一：staging、production" {
		t.Errorf("文案是 %q", e.Message)
	}
}

func TestResolveInputsStringsAndEnvironmentsTakeStringsNumbersAndBooleans(t *testing.T) {
	out, err := resolve(t, py.NewOD("environment", "production", "note", num("3")))
	if err != nil {
		t.Fatal(err)
	}
	if out.Vals["note"] != "3" {
		t.Errorf("note=3 → %v", out.Vals["note"])
	}
	out, err = resolve(t, py.NewOD("environment", "production", "note", false))
	if err != nil {
		t.Fatal(err)
	}
	if out.Vals["note"] != "false" {
		t.Errorf("note=False → %v", out.Vals["note"])
	}
	out, err = resolve(t, py.NewOD("environment", true, "note", "ok"))
	if err != nil {
		t.Fatal(err)
	}
	if out.Vals["environment"] != "true" {
		t.Errorf("environment=True → %v", out.Vals["environment"])
	}
}

func TestResolveInputsEveryProblemIsReportedTogetherInDeclarationOrder(t *testing.T) {
	_, err := resolve(t, py.NewOD("debug", "maybe", "retries", "abc", "target", "prod"))
	e := wantError(t, err, 422, domain.CodeValidation)
	want := "缺少必填的输入参数：environment；输入参数 debug 必须是布尔值（true / false）；" +
		"输入参数 retries 必须是数字；输入参数 target 必须是以下之一：staging、production"
	if e.Message != want {
		t.Errorf("文案是 %q", e.Message)
	}
}

// ─────────────────────────────────────────────────────────────
// 触发 / 重新运行
// ─────────────────────────────────────────────────────────────

func TestTriggerFetchesTheWorkflowFirstAndTheInputsArriveResolved(t *testing.T) {
	stub := &stubIngress{files: stubListing([2]string{ciPath, manual}), answer: stubResult(runRef())}
	stub.answer.Created = json.Number("1")
	svc := stubbed(stub)
	out, err := trigger(svc)
	if err != nil {
		t.Fatalf("trigger: %v", err)
	}
	// 先按本次的 ref 取工作流文件（与列工作流接口是同一个调用），再触发
	if strings.Join(stub.calls, ",") != "fetch_workflows,dispatch" {
		t.Errorf("调用顺序是 %v", stub.calls)
	}
	if len(stub.bodies) != 1 {
		t.Fatalf("触发了 %d 次", len(stub.bodies))
	}
	body := stub.bodies[0]
	// 幂等键是一个 UUID
	if _, err := control.ParseUUID(body.DeliveryID); err != nil {
		t.Errorf("delivery_id %q 不是 UUID：%v", body.DeliveryID, err)
	}
	if body.Repo != "ohpcd/demo" || body.Ref != "main" || body.Workflow != ciPath || body.Actor != "alice" {
		t.Errorf("请求体：%+v", body)
	}
	// 没给平台：原样交下去（空串；客户端不往请求体里写这个键）
	if body.Provider != "" {
		t.Errorf("没给平台时交给接入层的是 %q", body.Provider)
	}
	if got := dumps(t, body.Inputs); got != resolvedJSON {
		t.Errorf("发给接入层的 inputs 是 %s", got)
	}
	if out != stub.answer {
		t.Error("接入层的应答应原样交给路由层")
	}
}

// 仓库登记的平台交给接入层：取文件与触发都带着它；不给就不带（由接入层按账本推断）。
func TestTriggerTheRegisteredPlatformTravelsWithBothCalls(t *testing.T) {
	stub := &stubIngress{files: stubListing([2]string{ciPath, manual}), answer: stubResult(runRef())}
	stub.answer.Created = json.Number("1")
	svc := stubbed(stub)
	if _, err := trigger(svc, "provider", "github"); err != nil {
		t.Fatalf("trigger: %v", err)
	}
	if len(stub.providers) != 1 || stub.providers[0] != "github" {
		t.Fatalf("取文件时交给接入层的平台是 %v", stub.providers)
	}
	if len(stub.bodies) != 1 {
		t.Fatalf("触发了 %d 次", len(stub.bodies))
	}
	body := stub.bodies[0]
	if body.Provider != "github" {
		t.Errorf("请求体里的平台是 %q", body.Provider)
	}
	rest := body
	rest.Provider = ""
	if rest.Repo != "ohpcd/demo" || rest.Ref != "main" || rest.Workflow != ciPath || rest.Actor != "alice" ||
		dumps(t, rest.Inputs) != resolvedJSON {
		t.Errorf("请求体的其余部分：%+v", rest)
	}

	if _, err := trigger(svc); err != nil {
		t.Fatalf("trigger（不给平台）: %v", err)
	}
	if len(stub.providers) != 2 || stub.providers[1] != "" {
		t.Errorf("取文件时交给接入层的平台是 %v", stub.providers)
	}
	if len(stub.bodies) != 2 || stub.bodies[1].Provider != "" {
		t.Errorf("不给平台时请求体里的平台是 %+v", stub.bodies)
	}
}

func TestTriggerEveryClickIsANewBuild(t *testing.T) {
	// 用户每点一次「运行工作流」就是一次新的构建：幂等键每次都是新的。
	stub := &stubIngress{files: stubListing([2]string{ciPath, manual}), answer: stubResult(runRef())}
	svc := stubbed(stub)
	if _, err := trigger(svc); err != nil {
		t.Fatal(err)
	}
	if _, err := trigger(svc); err != nil {
		t.Fatal(err)
	}
	first, second := stub.bodies[0].DeliveryID, stub.bodies[1].DeliveryID
	if first == "" || first == second {
		t.Errorf("两次触发的幂等键是 %q 与 %q", first, second)
	}
}

func TestTriggerAWorkflowMissingFromThisRefIsRejected(t *testing.T) {
	stub := &stubIngress{files: stubListing([2]string{releasePath, manual}), answer: stubResult(runRef())}
	_, err := trigger(stubbed(stub), "ref", "dev")
	e := wantError(t, err, 422, CodeDispatchRejected)
	if e.Message != "dev 上没有这个工作流："+ciPath {
		t.Errorf("文案是 %q", e.Message)
	}
	if len(stub.bodies) != 0 {
		t.Errorf("还是向接入层发起了 %d 次触发", len(stub.bodies))
	}
}

// on: 里没有 workflow_dispatch，或声明本身读不了：不交给接入层触发。
func TestTriggerWorkflowsThatCannotBeRunManuallyAreRejected(t *testing.T) {
	for _, c := range []struct{ content, why string }{
		{"on: push\njobs: {}\n", NotManual},
		{"on:\n  workflow_dispatch:\n    inputs: 7\njobs: {}\n", "这个工作流不能手动运行（on.workflow_dispatch.inputs 必须是映射）"},
	} {
		stub := &stubIngress{files: stubListing([2]string{ciPath, c.content}), answer: stubResult(runRef())}
		_, err := trigger(stubbed(stub))
		if e := wantError(t, err, 422, CodeDispatchRejected); e.Message != c.why {
			t.Errorf("%q：文案是 %q，应为 %q", c.content, e.Message, c.why)
		}
		if len(stub.bodies) != 0 {
			t.Errorf("%q：还是向接入层发起了 %d 次触发", c.content, len(stub.bodies))
		}
	}
}

func TestTriggerAnUnknownRefIsARejectionNotANotFound(t *testing.T) {
	// 分支在托管平台上不存在：取文件时接入层回 404。对这个接口来说仍是「触发被拒绝」。
	stub := &stubIngress{listingError: domain.NotFound("仓库或分支在托管平台上不存在（接入层：ref not found）")}
	_, err := trigger(stubbed(stub), "ref", "nope")
	e := wantError(t, err, 422, CodeDispatchRejected)
	if e.Message != "手动触发被拒绝：仓库或分支在托管平台上不存在（接入层：ref not found）" {
		t.Errorf("文案是 %q", e.Message)
	}
	if len(stub.bodies) != 0 {
		t.Errorf("还是向接入层发起了 %d 次触发", len(stub.bodies))
	}
}

func TestTriggerBadInputsNeverReachTheIngressDispatch(t *testing.T) {
	stub := &stubIngress{files: stubListing([2]string{ciPath, manual}), answer: stubResult(runRef())}
	svc := stubbed(stub)
	for _, bad := range []string{
		`{"environment": "x", "surprise": 1}`,
		`{"debug": "maybe"}`,
		`{"retries": "abc"}`,
	} {
		given, err := py.DecodeJSONOrdered([]byte(bad))
		if err != nil {
			t.Fatal(err)
		}
		_, err = trigger(svc, "inputs", given.(*py.OD))
		if _, ok := domain.AsError(err); !ok {
			t.Errorf("%s：得到的错误是 %v，应为业务错误（422）", bad, err)
		} else if e, _ := domain.AsError(err); e.Status != 422 {
			t.Errorf("%s：状态码是 %d", bad, e.Status)
		}
	}
	if len(stub.bodies) != 0 {
		t.Errorf("还是向接入层发起了 %d 次触发", len(stub.bodies))
	}
}

// 接入层回 200 但一个 run 都没建：不能回成功（哪怕前面的检查都过了）。
func TestTriggerSuccessWithoutARunIsRejected(t *testing.T) {
	stub := &stubIngress{files: stubListing([2]string{ciPath, manual}),
		answer: stubResult(py.NewOD("workflow", ciPath, "created", false, "reason", "event_name"))}
	_, err := trigger(stubbed(stub))
	e := wantError(t, err, 422, CodeDispatchRejected)
	if e.Message != "这个工作流不能手动运行（"+ciPath+"：event_name）" {
		t.Errorf("文案是 %q", e.Message)
	}
}

// 取文件时还在、接入层提交时却读不到了（两步之间被删）：它是「成功但没建出 run」。
func TestTriggerAnUnreadableWorkflowAtSubmitTimeIsRejectedWithItsReason(t *testing.T) {
	stub := &stubIngress{files: stubListing([2]string{ciPath, manual}),
		answer: stubResult(py.NewOD("workflow", releasePath, "error", "unreadable"))}
	_, err := trigger(stubbed(stub))
	e := wantError(t, err, 422, CodeDispatchRejected)
	if e.Message != "这个工作流不能手动运行（"+releasePath+"：unreadable）" {
		t.Errorf("文案是 %q", e.Message)
	}
}

func TestTriggerNoReadableReasonStillExplains(t *testing.T) {
	for _, runs := range [][]*py.OD{nil, {py.NewOD("workflow", ciPath, "created", false)}} {
		stub := &stubIngress{files: stubListing([2]string{ciPath, manual}), answer: stubResult(runs...)}
		_, err := trigger(stubbed(stub))
		e := wantError(t, err, 422, CodeDispatchRejected)
		if e.Message != NotManual {
			t.Errorf("文案是 %q", e.Message)
		}
	}
}

func TestTriggerCreatedCountsOnlyRunsThatExist(t *testing.T) {
	// created 说建了，但 runs 里没有任何带 run_id 的引用：同样按没建出来处理。
	stub := &stubIngress{files: stubListing([2]string{ciPath, manual}),
		answer: stubResult(py.NewOD("workflow", ciPath, "created", false, "reason", "event_name"))}
	stub.answer.Created = json.Number("1")
	_, err := trigger(stubbed(stub))
	wantError(t, err, 422, CodeDispatchRejected)
}

func TestTriggerIngressRefusalAndOutagePassThrough(t *testing.T) {
	stub := &stubIngress{files: stubListing([2]string{ciPath, manual}), err: DispatchRejected("手动触发被接入层拒绝：工作流文件取不到")}
	e := wantError(t, errOf(func() error { _, err := trigger(stubbed(stub)); return err }), 422, CodeDispatchRejected)
	if e.Message != "手动触发被接入层拒绝：工作流文件取不到" {
		t.Errorf("文案是 %q", e.Message)
	}
	stub = &stubIngress{listingError: IngressUnreachable("接入层不可达或没有按时应答")}
	wantError(t, errOf(func() error { _, err := trigger(stubbed(stub)); return err }), 502, CodeIngressUnreachable)
	// 没配接入层
	svc := &Service{GetIngress: func() (Ingress, error) { return nil, IngressNotConfigured("没配接入层") }}
	e = wantError(t, errOf(func() error { _, err := trigger(svc); return err }), 503, CodeIngressNotConfigured)
	if e.Message != "没配接入层" {
		t.Errorf("文案是 %q", e.Message)
	}
}

func TestReplayRequestToTheIngress(t *testing.T) {
	stub := &stubIngress{answer: stubResult(runRef("run_id", "77777777-7777-4777-8777-777777777777"))}
	out, err := stubbed(stub).Replay(context.Background(), ReplayInput{DeliveryID: "dispatch-1", Actor: "bob", Workflow: ciPath, RerunOf: originRunID})
	if err != nil {
		t.Fatalf("replay: %v", err)
	}
	if len(stub.reruns) != 1 || stub.reruns[0] != "dispatch-1 bob "+ciPath+" "+originRunID {
		t.Errorf("发给接入层的重新运行：%v", stub.reruns)
	}
	if out != stub.answer {
		t.Error("接入层的应答应原样交给路由层")
	}
}

// 应答里有别的工作流的 run 引用：要的是原 run 的那个工作流建出来的。
func TestNewRunRefPicksTheRunOfTheRerunWorkflow(t *testing.T) {
	other := runRef("workflow", releasePath)
	mine := runRef("run_id", originRunID)
	ref, err := NewRunRef(stubResult(other, mine), "x", strp(ciPath))
	if err != nil || ref != mine {
		t.Errorf("挑出来的是 %v（%v）", ref, err)
	}
}

// 应答里没有原工作流的引用（或没说要哪个工作流）：退到第一个带 run_id 的。
func TestNewRunRefFallsBackToTheFirstBuiltRun(t *testing.T) {
	other := runRef("workflow", releasePath)
	ref, err := NewRunRef(stubResult(other), "x", strp(ciPath))
	if err != nil || ref != other {
		t.Errorf("挑出来的是 %v（%v）", ref, err)
	}
	ref, err = NewRunRef(stubResult(other), "x", nil)
	if err != nil || ref != other {
		t.Errorf("挑出来的是 %v（%v）", ref, err)
	}
}

func TestReplayFirstRunReferenceWins(t *testing.T) {
	created := runRef("run_id", originRunID)
	stub := &stubIngress{answer: stubResult(py.NewOD("workflow", releasePath, "created", false, "reason", "event_name"), created)}
	out, err := stubbed(stub).Replay(context.Background(), ReplayInput{DeliveryID: "dispatch-1", Actor: "bob", Workflow: ciPath, RerunOf: originRunID})
	if err != nil {
		t.Fatalf("replay: %v", err)
	}
	ref, err := NewRunRef(out, "x", nil)
	if err != nil || ref != created {
		t.Errorf("挑出来的是 %v（%v）", ref, err)
	}
}

func TestReplayThatBuiltNothingIsRejected(t *testing.T) {
	stub := &stubIngress{answer: stubResult()}
	_, err := stubbed(stub).Replay(context.Background(), ReplayInput{DeliveryID: "dispatch-1", Actor: "bob", Workflow: ciPath, RerunOf: originRunID})
	e := wantError(t, err, 422, CodeDispatchRejected)
	if e.Message != ReplayBuiltNothing {
		t.Errorf("文案是 %q", e.Message)
	}
}

func TestReplayIngressOutagePassesThrough(t *testing.T) {
	stub := &stubIngress{err: IngressUnreachable("接入层不可达或没有按时应答")}
	_, err := stubbed(stub).Replay(context.Background(), ReplayInput{DeliveryID: "dispatch-1", Actor: "bob", Workflow: ciPath, RerunOf: originRunID})
	wantError(t, err, 502, CodeIngressUnreachable)
}

// ─────────────────────────────────────────────────────────────
// 进程内那一个客户端
// ─────────────────────────────────────────────────────────────

// settingsWith：进程内那一个客户端用的配置；overrides 成对给出（url / tokens / name）。回调用的那枚令牌在内核的
// 服务令牌表里，按装配时的做法从表里取（package ci 的 NewServices）。
func settingsWith(overrides ...any) *Config {
	cfg := &Config{IngressURL: testBase, IngressServiceName: "ingress"}
	tokens := "ingress:" + testToken
	for i := 0; i < len(overrides); i += 2 {
		switch overrides[i].(string) {
		case "url":
			cfg.IngressURL = overrides[i+1].(string)
		case "tokens":
			tokens = overrides[i+1].(string)
		case "name":
			cfg.IngressServiceName = overrides[i+1].(string)
		}
	}
	if cfg.IngressServiceName == "" {
		cfg.IngressServiceName = "ingress"
	}
	table, err := (&control.Settings{ServiceTokens: tokens}).ServiceTokenMap()
	if err != nil {
		panic(err)
	}
	cfg.IngressToken = table[cfg.IngressServiceName]
	return cfg
}

// 连接池不随请求重建：每次拿到的都是同一个对象。
func TestServiceReusesOneClientPerProcess(t *testing.T) {
	s := &Service{Config: settingsWith()}
	first, err := s.ingress()
	if err != nil {
		t.Fatal(err)
	}
	second, err := s.ingress()
	if err != nil {
		t.Fatal(err)
	}
	if first != second {
		t.Error("两次拿到的客户端不是同一个")
	}
	if _, ok := first.(*Client); !ok {
		t.Errorf("客户端的类型是 %T", first)
	}
	if s.built.token != testToken || s.built.base != testBase {
		t.Errorf("按配置建的客户端用的地址 / 令牌不对")
	}
	if !s.IngressConfigured() {
		t.Error("地址与令牌都齐，应当算配好了")
	}
	t.Cleanup(s.Close)
}

func TestServiceWithoutIngressIs503(t *testing.T) {
	// 没有地址
	s := &Service{Config: settingsWith("url", "")}
	_, err := s.ingress()
	e := wantError(t, err, 503, CodeIngressNotConfigured)
	if e.Message != "控制面没有配置接入层（OHPCD_CONTROL_INGRESS_URL 为空），手动触发入口不可用" {
		t.Errorf("文案是 %q", e.Message)
	}
	// 有地址、令牌表里没有这个名字
	s = &Service{Config: settingsWith("tokens", "other:"+otherToken)}
	_, err = s.ingress()
	e = wantError(t, err, 503, CodeIngressNotConfigured)
	want := "控制面的服务令牌表里没有名为 'ingress' 的令牌（OHPCD_CONTROL_SERVICE_TOKENS），无法回调接入层，手动触发入口不可用"
	if e.Message != want {
		t.Errorf("文案是 %q", e.Message)
	}
	if strings.Contains(e.Message, otherToken) {
		t.Errorf("文案里漏出了别的令牌：%q", e.Message)
	}
	if s.IngressConfigured() || s.built != nil {
		t.Error("没配接入层却建了客户端")
	}
	// 令牌名字可以改：文案里的名字跟着改
	s = &Service{Config: settingsWith("name", "gateway", "tokens", "other:"+otherToken)}
	_, err = s.ingress()
	e = wantError(t, err, 503, CodeIngressNotConfigured)
	if !strings.Contains(e.Message, "名为 'gateway' 的令牌") {
		t.Errorf("文案是 %q", e.Message)
	}
}

func TestServiceTokenNameIsConfigurable(t *testing.T) {
	s := &Service{Config: settingsWith("name", "gateway", "tokens", "gateway:"+otherToken)}
	defer s.Close()
	if _, err := s.ingress(); err != nil {
		t.Fatal(err)
	}
	if s.built.token != otherToken {
		t.Error("回调用的令牌不是令牌表里名为 gateway 的那一枚")
	}
}

func TestServiceInjectedClientWinsAndCloseRestoresTheDefault(t *testing.T) {
	// 注入期间不看配置
	injected := &stubIngress{}
	s := &Service{Config: settingsWith("url", "")}
	s.UseClient(injected)
	got, err := s.ingress()
	if err != nil || got != injected {
		t.Fatalf("注入的客户端没有生效：%v（%v）", got, err)
	}
	s.UseClient(nil)
	_, err = s.ingress()
	wantError(t, err, 503, CodeIngressNotConfigured)
	// Close：换下注入的，之后按配置重建；关停之后再拿是一个新的客户端
	s = &Service{Config: settingsWith()}
	first, err := s.ingress()
	if err != nil {
		t.Fatal(err)
	}
	s.Close()
	second, err := s.ingress()
	if err != nil {
		t.Fatal(err)
	}
	if first == second {
		t.Error("关停之后拿到的还是原来那个客户端")
	}
	s.Close()
}

func TestStartupNoticeNamesTheMissingToken(t *testing.T) {
	if _, ok := StartupNotice(settingsWith()); ok {
		t.Error("地址与令牌都齐，不该有告警")
	}
	notice, ok := StartupNotice(settingsWith("tokens", "other:"+otherToken))
	if !ok || !strings.Contains(notice, "ingress") || strings.Contains(notice, otherToken) {
		t.Errorf("告警是 %q（%t）", notice, ok)
	}
	// 有令牌、没有地址：也没什么可说的
	if _, ok := StartupNotice(settingsWith("url", "")); ok {
		t.Error("没有配接入层，不该有告警")
	}
}
