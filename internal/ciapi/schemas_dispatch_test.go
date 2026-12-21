package ciapi

// 请求体模型里手动触发 / 重新运行的部分：RepoDispatchBody 的字段级约束与 inputs 的联合类型，RunEventBody 的
// triggering_actor / rerun_of。

import (
	"encoding/json"
	"math"
	"strconv"
	"strings"
	"testing"

	"github.com/OpenHarmonyPCDeveloper/ohpcd-kernel/py"
)

func TestRepoDispatchBodyModel(t *testing.T) {
	const name = "RepoDispatchBody"
	// 缺省：inputs 是空对象；键序照声明序（ref、workflow_path、inputs）；多出的键不要
	if got := raJSON(t, name, py.NewOD("workflow_path", dsCI, "ref", "main", "extra", json.Number("1"))); got !=
		`{"ref":"main","workflow_path":".github/workflows/ci.yml","inputs":{}}` {
		t.Fatalf("缺省请求体 = %s", got)
	}
	// 允许的几种值原样保留（字符串 / 布尔 / 整数 / 浮点 / null），键序照请求体里的顺序
	if got := raJSON(t, name, py.NewOD("ref", "main", "workflow_path", dsCI,
		"inputs", py.NewOD("s", "x", "b", true, "i", json.Number("3"), "f", json.Number("1.5"), "n", nil))); got !=
		`{"ref":"main","workflow_path":".github/workflows/ci.yml","inputs":{"s":"x","b":true,"i":3,"f":1.5,"n":null}}` {
		t.Fatalf("带 inputs 的请求体 = %s", got)
	}
	// 必填的两个字段缺了就报错（按声明序）；inputs 给了 null 不是对象
	raRejected(t, name, py.NewOD(), "ref", "workflow_path")
	raRejected(t, name, py.NewOD("ref", "main", "workflow_path", dsCI, "inputs", nil), "inputs")
	raRejected(t, name, py.NewOD("ref", "main", "workflow_path", dsCI, "inputs", []any{}), "inputs")

	// 联合类型不过的值：每个成员各报一条，位置是 inputs.<键>.<成员名>；这个字段的校验器不再跑
	out, issues := raValidate(t, name, py.NewOD("ref", "main", "workflow_path", dsCI,
		"inputs", py.NewOD("env", []any{"a"}, "ok", "x", "cfg", py.NewOD("y", json.Number("1")))))
	if out != nil || len(issues) != 8 {
		t.Fatalf("应当报 8 条错误，得到 %d 条：%v", len(issues), issues)
	}
	for i, is := range issues {
		key := []string{"env", "cfg"}[i/4]
		member := inputUnionMembers[i%4]
		if len(is.Loc) != 3 || is.Loc[0] != "inputs" || is.Loc[1] != key || is.Loc[2] != member.tag ||
			is.Type != member.typ || is.Msg != member.msg {
			t.Errorf("第 %d 条错误是 %+v", i, is)
		}
	}

	// 字段级校验器：数量、名字、长度、控制字符、NaN
	for _, c := range []struct {
		inputs *py.OD
		why    string
	}{
		{tooManyInputs(65), "最多 64 项"},
		{py.NewOD("a b", "x"), `输入名不合法：'a b'`},
		{py.NewOD("1x", "x"), `输入名不合法：'1x'`},
		{py.NewOD("env", strings.Repeat("x", 4097)), "env 的值过长（> 4096 字符）"},
		{py.NewOD("env", "a\x00b"), "env 的值含控制字符"},
		{py.NewOD("env", "a\x7fb"), "env 的值含控制字符"},
		{py.NewOD("env", math.NaN()), "env 的值不能是 NaN / Infinity"},
		{py.NewOD("env", math.Inf(1)), "env 的值不能是 NaN / Infinity"},
		// 超出 double 范围的字面量：Python 的 json 读成 inf，同样是这一条（1e-400 下溢成 0.0，不受影响）
		{py.NewOD("env", json.Number("1e400")), "env 的值不能是 NaN / Infinity"},
		{py.NewOD("env", json.Number("-1e400")), "env 的值不能是 NaN / Infinity"},
	} {
		_, issues := raValidate(t, name, py.NewOD("ref", "main", "workflow_path", dsCI, "inputs", c.inputs))
		if len(issues) != 1 || issues[0].Type != "value_error" || len(issues[0].Loc) != 1 || issues[0].Loc[0] != "inputs" ||
			issues[0].Msg != "Value error, "+c.why {
			t.Errorf("%v：报的是 %+v", c.inputs, issues)
		}
	}
	// 正好 64 项、正好 4096 个字符可以；换行 / 制表 / 回车不算控制字符；下溢的浮点（1e-400 → 0.0）是有限值
	if got := raJSON(t, name, py.NewOD("ref", "main", "workflow_path", dsCI, "inputs",
		py.NewOD("a", "x\n\t\r", "b", strings.Repeat("x", 4096), "c", json.Number("1e-400")))); got !=
		`{"ref":"main","workflow_path":".github/workflows/ci.yml","inputs":{"a":"x\n\t\r","b":"`+strings.Repeat("x", 4096)+`","c":0.0}}` {
		t.Errorf("边界上的 inputs 被拒了：%s", got)
	}
	// 正好 64 项可以
	if got := raJSON(t, name, py.NewOD("ref", "main", "workflow_path", dsCI, "inputs", tooManyInputs(64))); got !=
		`{"ref":"main","workflow_path":".github/workflows/ci.yml","inputs":`+dsJSON(t, tooManyInputs(64))+`}` {
		t.Errorf("64 项的 inputs 被改了：%s", got)
	}

	// ref：给了就必须是一个 ref（空串先被长度约束挡下）；workflow_path：.github/workflows/ 下的 .yml / .yaml
	_, issues = raValidate(t, name, dsBodyFields("ref", ""))
	if len(issues) != 1 || issues[0].Type != "string_too_short" || issues[0].Loc[0] != "ref" {
		t.Errorf("ref 为空串时报的是 %+v", issues)
	}
	for _, c := range []struct {
		patch []any
		why   string
	}{
		{[]any{"ref", "a b"}, "ref 含不允许的字符 ' '"},
		{[]any{"workflow_path", "ci.yml"}, badWorkflowPathText},
		{[]any{"workflow_path", ".github/workflows/ci.txt"}, badWorkflowPathText},
		{[]any{"workflow_path", ".github/workflows/../ci.yml"}, badWorkflowPathText},
		{[]any{"workflow_path", ".github/workflows/a\\b.yml"}, badWorkflowPathText},
	} {
		_, issues := raValidate(t, name, dsBodyFields(c.patch...))
		if len(issues) != 1 || issues[0].Type != "value_error" || issues[0].Msg != "Value error, "+c.why {
			t.Errorf("%v：报的是 %+v", c.patch, issues)
		}
	}
	if got := raJSON(t, name, py.NewOD("ref", "refs/heads/feature/x", "workflow_path", ".github/workflows/a.yaml")); got !=
		`{"ref":"refs/heads/feature/x","workflow_path":".github/workflows/a.yaml","inputs":{}}` {
		t.Errorf("合法的请求体被改了：%s", got)
	}
}

// tooManyInputs：n 项输入（名字都是合法的）。
func tooManyInputs(n int) *py.OD {
	inputs := py.NewOD()
	for i := 0; i < n; i++ {
		inputs.Set("i"+strconv.Itoa(i), "x")
	}
	return inputs
}

// dsBodyFields：RepoDispatchBody 的一份输入（ref、workflow_path 合法、inputs 为空），改掉给出的字段。
func dsBodyFields(patch ...any) *py.OD {
	body := py.NewOD("ref", "main", "workflow_path", dsCI, "inputs", py.NewOD())
	for i := 0; i+1 < len(patch); i += 2 {
		body.Set(patch[i].(string), patch[i+1])
	}
	return body
}

// ─────────────────────────────────────────────────────────────
// RunEventBody：重新运行的两个事件字段
// ─────────────────────────────────────────────────────────────

const dsOriginRun = "11111111-2222-4333-8444-555555555555"

func TestRunEventRerunFields(t *testing.T) {
	const name = "RunEventBody"
	event := func(kv ...any) *py.OD {
		return py.NewOD(append([]any{"delivery_id", "d1", "name", "workflow_dispatch"}, kv...)...)
	}
	// triggering_actor 与 actor 同样的长度上限；rerun_of 必须是 UUID，通过校验后原样保存
	out, issues := raValidate(t, name, event("actor", "alice", "triggering_actor", strings.Repeat("b", 200), "rerun_of", dsOriginRun))
	if len(issues) != 0 {
		t.Fatalf("不应报错：%v", issues)
	}
	if out.Vals["actor"] != "alice" || out.Vals["triggering_actor"] != strings.Repeat("b", 200) || out.Vals["rerun_of"] != dsOriginRun {
		t.Errorf("校验后的值：%s", raJSON(t, name, event("actor", "alice", "triggering_actor", strings.Repeat("b", 200), "rerun_of", dsOriginRun)))
	}
	// 规范形式之外的写法也不改（大写、花括号）
	out, issues = raValidate(t, name, event("rerun_of", "{"+strings.ToUpper(dsOriginRun)+"}"))
	if len(issues) != 0 || out.Vals["rerun_of"] != "{"+strings.ToUpper(dsOriginRun)+"}" {
		t.Errorf("rerun_of 的原样保存：%v %v", out.Vals["rerun_of"], issues)
	}
	// 没给就是 None（两个键都在校验后的值里，值是 null）
	out, issues = raValidate(t, name, py.NewOD("delivery_id", "d1", "name", "push"))
	if len(issues) != 0 {
		t.Fatalf("不应报错：%v", issues)
	}
	for _, key := range []string{"triggering_actor", "rerun_of"} {
		if v, has := out.Get(key); !has || v != nil {
			t.Errorf("没给 %s 时校验后的值应是 null，得到 %v（%t）", key, v, has)
		}
	}
	// 校验不过：按字段报
	for _, c := range []struct {
		kv   []any
		typ  string
		loc  string
		want string
	}{
		{[]any{"triggering_actor", strings.Repeat("b", 201)}, "string_too_long", "triggering_actor", ""},
		{[]any{"actor", strings.Repeat("a", 201)}, "string_too_long", "actor", ""},
		{[]any{"rerun_of", "not-a-uuid"}, "value_error", "rerun_of", "Value error, rerun_of 必须是 run 的 UUID"},
		{[]any{"rerun_of", ""}, "value_error", "rerun_of", "Value error, rerun_of 必须是 run 的 UUID"},
		{[]any{"rerun_of", "d-1"}, "value_error", "rerun_of", "Value error, rerun_of 必须是 run 的 UUID"},
		{[]any{"rerun_of", json.Number("7")}, "string_type", "rerun_of", ""},
	} {
		_, issues := raValidate(t, name, py.NewOD("delivery_id", "d1", "name", "push", c.kv[0], c.kv[1]))
		if len(issues) != 1 || issues[0].Type != c.typ || len(issues[0].Loc) != 1 || issues[0].Loc[0] != c.loc ||
			(c.want != "" && issues[0].Msg != c.want) {
			t.Errorf("%v：报的是 %+v", c.kv, issues)
		}
	}
}
