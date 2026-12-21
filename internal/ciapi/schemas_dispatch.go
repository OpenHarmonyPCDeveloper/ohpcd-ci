package ciapi

// 手动触发的请求体 RepoDispatchBody 的字段级校验器，与它那个联合类型字段的模型级补充核对（pydvalid.Model.Check）。
//
// RepoDispatchBody.inputs 的类型是 dict[str, str | bool | int | float | None]：值是联合类型。pydvalid 没有联合类型，
// 所以这一个字段分两步：模型里按「字典 + 字段级校验器」声明（inputsAreBounded），联合类型那一步由
// inputUnionIssues 逐项核对。pydantic 对联合类型不过的值报的是每个成员各一条的错误（位置是 inputs.<键>.<成员名>），
// 而且这个字段的校验器不再跑——dispatchInputsCheck 把两边合起来，顺序、位置、文案与 pydantic 的结果逐条相同
//（金样 python_schemas_golden.json 盯着）。请求体模型的校验入口在内核（api.validateBody）。

import (
	"encoding/json"
	"errors"
	"fmt"
	"math"
	"regexp"
	"strings"
	"unicode"

	"github.com/OpenHarmonyPCDeveloper/ohpcd-kernel/control"
	"github.com/OpenHarmonyPCDeveloper/ohpcd-kernel/control/domain"
	"github.com/OpenHarmonyPCDeveloper/ohpcd-kernel/py"
	"github.com/OpenHarmonyPCDeveloper/ohpcd-kernel/pydvalid"
)

// 手动触发的输入：名字同 workflow_dispatch 输入声明的写法（见 runs.ManualDispatch）。
const (
	MaxDispatchInputs   = 64
	MaxInputValueChars  = 4096
	badRerunOfMessage   = "rerun_of 必须是 run 的 UUID"
	badWorkflowPathText = "workflow_path 必须是 .github/workflows/ 下的 .yml / .yaml 相对路径"
)

var reInputName = regexp.MustCompile(`^[A-Za-z_][A-Za-z0-9_\-]*$`)

// dispatchInputsCheck：RepoDispatchBody 的模型级补充核对（见上面的说明）。
func dispatchInputsCheck(obj *py.OD, issues []pydvalid.Issue) []pydvalid.Issue {
	union := inputUnionIssues(obj)
	if len(union) == 0 {
		return issues
	}
	// 有联合类型不过的值：pydantic 不跑这个字段的校验器，报的是逐个成员的错误。inputs 是最后一个字段，
	// 这些错误接在别的字段的错误之后
	merged := make([]pydvalid.Issue, 0, len(issues)+len(union))
	for _, is := range issues {
		if len(is.Loc) > 0 && is.Loc[0] == "inputs" {
			continue
		}
		merged = append(merged, is)
	}
	return append(merged, union...)
}

// inputUnionIssues：inputs 的值按联合类型 str | bool | int | float | None 逐项核对——字符串、布尔、数字、null 都
// 原样通过（智能联合：按原类型各归各的成员，不做转换）；其余的值（数组、对象）每个成员报一条错，位置是
// inputs.<键>.<成员名>，与 pydantic 2.14 的写法相同。inputs 不是对象时这里不报（由字典类型自己报 dict_type）。
func inputUnionIssues(obj *py.OD) []pydvalid.Issue {
	if obj == nil {
		return nil
	}
	raw, present := obj.Get("inputs")
	if !present {
		return nil
	}
	inputs, ok := raw.(*py.OD)
	if !ok || inputs == nil {
		return nil
	}
	var issues []pydvalid.Issue
	for _, key := range inputs.Keys {
		switch inputs.Vals[key].(type) {
		case string, bool, json.Number, float64, nil:
			continue
		case *py.OD:
			if inputs.Vals[key].(*py.OD) == nil {
				continue
			}
		}
		for _, member := range inputUnionMembers {
			issues = append(issues, pydvalid.Issue{Type: member.typ, Loc: []any{"inputs", key, member.tag}, Msg: member.msg})
		}
	}
	return issues
}

// inputUnionMembers：联合类型的四个非 None 成员——pydantic 报错时的名字与各自的类型错误。
var inputUnionMembers = []struct{ tag, typ, msg string }{
	{"str", "string_type", "Input should be a valid string"},
	{"bool", "bool_type", "Input should be a valid boolean"},
	{"int", "int_type", "Input should be a valid integer"},
	{"float", "float_type", "Input should be a valid number"},
}

// refIsWellformed：RepoDispatchBody 的字段级校验器（_ref_is_wellformed）——只做基本的长度与字符校验；
// 存不存在由接入层问托管平台。
func refIsWellformed(v any) error {
	if problem := domain.RefProblem(v.(string)); problem != "" {
		return errors.New("ref " + problem)
	}
	return nil
}

// workflowPathInWorkflowsDir：_workflow_path_is_in_workflows_dir——会原样交给接入层去仓库里取这个文件：只收
// .github/workflows/ 下的 .yml / .yaml。
func workflowPathInWorkflowsDir(v any) error {
	value := v.(string)
	bad := !strings.HasPrefix(value, ".github/workflows/") ||
		!strings.HasSuffix(value, ".yml") && !strings.HasSuffix(value, ".yaml")
	for _, part := range strings.Split(value, "/") {
		if part == "" || part == "." || part == ".." {
			bad = true
		}
	}
	if !bad {
		for _, c := range py.Runes(value) {
			// 判这四个条件：空白、c == "\\"、c < 32、c == 127；前 32 个码位把 isspace() 比 unicode.IsSpace 多认的
			// U+001C 到 U+001F 也盖住了，所以空白直接按 unicode.IsSpace（即 White_Space）判
			if unicode.IsSpace(c) || c == '\\' || c < 32 || c == 127 {
				bad = true
				break
			}
		}
	}
	if bad {
		return errors.New(badWorkflowPathText)
	}
	return nil
}

// inputsAreBounded：数量、名字、长度有上限；字符串里不许有 NUL 这类控制字符（换行 / 制表 /
// 回车除外），也不能是编不成 UTF-8 的文本——这些到了入库那一步才炸的话就是 500。
func inputsAreBounded(v any) error {
	inputs := v.(*py.OD)
	if len(inputs.Keys) > MaxDispatchInputs {
		return fmt.Errorf("最多 %d 项", MaxDispatchInputs)
	}
	for _, key := range inputs.Keys {
		if !reInputName.MatchString(key) {
			return fmt.Errorf("输入名不合法：%s", py.ReprStr(key))
		}
		switch item := inputs.Vals[key].(type) {
		case string:
			if py.Len(item) > MaxInputValueChars {
				return fmt.Errorf("%s 的值过长（> %d 字符）", key, MaxInputValueChars)
			}
			for _, c := range py.Runes(item) {
				if (c < 32 && c != '\n' && c != '\r' && c != '\t') || c == 127 {
					return fmt.Errorf("%s 的值含控制字符", key)
				}
			}
			if py.EncodeUTF8(item) != nil {
				return fmt.Errorf("%s 的值不是合法的 Unicode 文本", key)
			}
		case float64:
			// JSON 里的 NaN / Infinity（解码器接受它们）：不能让它流到接入层
			if math.IsNaN(item) || math.IsInf(item, 0) {
				return fmt.Errorf("%s 的值不能是 NaN / Infinity", key)
			}
		case json.Number:
			// 超出 double 范围的字面量（1e400）解码成 inf，同样是 NaN / Infinity 那一条
			if py.IsFloatLiteral(string(item)) {
				if f := py.ParseFloat(string(item)); math.IsNaN(f) || math.IsInf(f, 0) {
					return fmt.Errorf("%s 的值不能是 NaN / Infinity", key)
				}
			}
		}
	}
	return nil
}

// rerunOfIsRunID：RunEventBody 的字段级校验器——被重新运行的 run 的编号必须是 UUID；
// 给了但不是 → 422。通过后原样保存（规范形式之外的写法也不改）。
func rerunOfIsRunID(v any) error {
	if v == nil {
		return nil
	}
	if _, err := control.ParseUUID(v.(string)); err != nil {
		return errors.New(badRerunOfMessage)
	}
	return nil
}
