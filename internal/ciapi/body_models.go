package ciapi

// CI 的请求体模型（字段按声明序；约束、缺省值照 Field(...) 的参数）。经功能包登记（api.Feature.BodyModels），按类名取
// （api.BodyModel）与内核的模型是同一个入口；顺序同金样 bases / base_dumps 的记法（录制时的 _API_BODY_MODELS），
// 金样回放测试（golden_schemas_test.go）逐个字段盯着。
//
// 多出来的键直接忽略。

import (
	"errors"
	"strings"
	"unicode"

	"github.com/OpenHarmonyPCDeveloper/ohpcd-kernel/control/api"
	"github.com/OpenHarmonyPCDeveloper/ohpcd-kernel/py"
	"github.com/OpenHarmonyPCDeveloper/ohpcd-kernel/pydvalid"
)

// 套在 CreateRunBody 里的三个子模型（总表里也各占一行）。
var (
	runRepoBody = &pydvalid.Model{Name: "RunRepoBody", Fields: []pydvalid.Field{
		pydvalid.Req("provider", pydvalid.StrRe(api.PatternProvider, 1, 32)),
		pydvalid.Req("full_name", pydvalid.StrRe(api.PatternFullName, 3, 200)),
	}}
	runEventBody = &pydvalid.Model{Name: "RunEventBody", Fields: []pydvalid.Field{
		pydvalid.Req("delivery_id", pydvalid.StrRe(api.PatternKey, 1, 200)),
		pydvalid.Req("name", pydvalid.LiteralOf("push", "pull_request", "workflow_dispatch", "schedule")),
		pydvalid.Def("action", api.StrMax(64).Opt(), nil),
		pydvalid.Def("actor", api.StrMax(200).Opt(), nil),
		// 发起重新运行的人。重新运行时 actor 保持最初触发构建的那个人（运行沿用 actor 的权限，
		// 同 GitHub），发起人记在这里；没带时读出来与 actor 相同
		pydvalid.Def("triggering_actor", api.StrMax(200).Opt(), nil),
		// 这次运行重新运行的是哪个 run（它的 run_id）；不是重新运行的不带。必须是 UUID，通过了原样保存
		pydvalid.Def("rerun_of", api.TOptStr, nil).Checked(rerunOfIsRunID),
		pydvalid.Def("ref", api.StrMax(400).Opt(), nil),
		pydvalid.Def("head_sha", api.StrMax(64).Opt(), nil),
		pydvalid.Def("head_ref", api.StrMax(400).Opt(), nil),
		pydvalid.Def("base_ref", api.StrMax(400).Opt(), nil),
		pydvalid.Def("pull_number", api.IntMin(1).Opt(), nil),
		pydvalid.Def("fork", pydvalid.BoolOf(), false),
		pydvalid.Def("first_contribution", pydvalid.BoolOf(), false),
		pydvalid.Def("write_access", pydvalid.BoolOf().Opt(), nil),
		pydvalid.Def("changed_files", pydvalid.ListOf(api.TStr, 1000).Opt(), nil),
		pydvalid.Def("display_title", api.StrMax(500).Opt(), nil),
		pydvalid.DefFactory("inputs", pydvalid.DictOf(api.TOptStr), api.EmptyDict),
		pydvalid.Def("raw", api.TOptAnyDict, nil),
	}}
	runWorkflowBody = &pydvalid.Model{Name: "RunWorkflowBody", Fields: []pydvalid.Field{
		pydvalid.Def("path", pydvalid.StrOf(1, 200), ".github/workflows/ci.yml").Checked(workflowPathIsRelative),
		pydvalid.Req("content", api.StrMin(1)),
	}}
)

// ciBodyModels：CI 的 14 个请求体模型。RepoDispatchBody 的 inputs 是联合类型，逐项核对是它的模型级补充核对
// （dispatchInputsCheck，schemas_dispatch.go）。
var ciBodyModels = []*pydvalid.Model{
	// 环境（Actions 的 deployment environment）。名字、计时器、分支规则、密钥与变量的细则在
	// domain 的 environments 与 environments 包；这里只按长度与类型粗拦一道
	{Name: "EnvironmentBody", Fields: []pydvalid.Field{
		pydvalid.Req("name", pydvalid.StrOf(1, 255)),
	}},
	// 改环境的保护规则。没给的项保持不变；wait_timer_min 给 null 表示不等待（哪些项是给了的见 Request.Given）
	{Name: "EnvironmentUpdateBody", Fields: []pydvalid.Field{
		pydvalid.Def("wait_timer_min", pydvalid.IntOf(pydvalid.I64(1), pydvalid.I64(43_200)).Opt(), nil),
		pydvalid.Def("prevent_self_review", pydvalid.BoolOf().Opt(), nil),
		pydvalid.Def("admin_bypass", pydvalid.BoolOf().Opt(), nil),
		pydvalid.Def("branch_policy", pydvalid.LiteralOf("none", "selected").Opt(), nil),
	}},
	{Name: "EnvironmentReviewersBody", Fields: []pydvalid.Field{
		pydvalid.Req("reviewers", pydvalid.ListOf(api.TStr, 6)).Checked(reviewersAreShortText),
	}},
	{Name: "EnvironmentBranchRuleBody", Fields: []pydvalid.Field{
		pydvalid.Req("ref_type", pydvalid.LiteralOf("branch", "tag")),
		pydvalid.Req("pattern", pydvalid.StrOf(1, 200)),
	}},
	// 新建或替换一个环境变量。名字在路径里；值在这里只按字符数粗拦一道——48 KB 是按 UTF-8 编码后的字节数
	// 算的，由服务层核对
	{Name: "EnvironmentVariableBody", Fields: []pydvalid.Field{
		pydvalid.Req("value", pydvalid.StrOf(0, 48*1024)),
	}},
	// 待审的部署：必需的审查者批准 / 拒绝在等的部署；管理员绕过保护规则
	{Name: "PendingDeploymentBody", Fields: []pydvalid.Field{
		pydvalid.Req("environment_ids", pydvalid.ListOfRange(api.TStr, 1, 100)),
		pydvalid.Req("state", pydvalid.LiteralOf("approved", "rejected")),
		pydvalid.Req("comment", pydvalid.StrOf(1, 1000)),
	}},
	{Name: "PendingDeploymentBypassBody", Fields: []pydvalid.Field{
		pydvalid.Req("environment_ids", pydvalid.ListOfRange(api.TStr, 1, 100)),
		pydvalid.Req("comment", pydvalid.StrOf(1, 1000)),
	}},
	// 手动触发一个工作流。触发人与幂等键由控制面定，调用方给不了。inputs 的值是联合类型
	// str | bool | int | float | None——pydvalid 没有联合类型，逐项核对是这个模型的补充核对（dispatchInputsCheck）
	{Name: "RepoDispatchBody", Fields: []pydvalid.Field{
		pydvalid.Req("ref", pydvalid.StrOf(1, 200)).Checked(refIsWellformed),
		pydvalid.Req("workflow_path", pydvalid.StrOf(1, 200)).Checked(workflowPathInWorkflowsDir),
		pydvalid.DefFactory("inputs", api.TAnyDict, api.EmptyDict).Checked(inputsAreBounded),
	}, Check: dispatchInputsCheck},
	// 停用 / 启用一个工作流（Actions 的 Disable workflow / Enable workflow）。谁改的由控制面定
	// （当前登录用户，服务令牌调用时是 service:<名>），调用方给不了。路径的写法同手动触发（同一个校验器）
	{Name: "WorkflowStateBody", Fields: []pydvalid.Field{
		pydvalid.Req("workflow_path", pydvalid.StrOf(1, 200)).Checked(workflowPathInWorkflowsDir),
		pydvalid.Req("state", pydvalid.LiteralOf("active", "disabled_manually")),
	}},
	// 重新运行（同一次运行多出一次尝试）的范围。scope 是 job 时 job_id 必填；其余范围不能带
	{Name: "RerunBody", Fields: []pydvalid.Field{
		pydvalid.Def("scope", api.TStr, "all"),
		pydvalid.Def("job_id", api.TOptStr, nil),
	}},
	runRepoBody,
	runEventBody,
	runWorkflowBody,
	{Name: "CreateRunBody", Fields: []pydvalid.Field{
		pydvalid.Def("repo", pydvalid.SubOf(runRepoBody).Opt(), nil),
		pydvalid.Def("repo_id", api.TOptStr, nil),
		pydvalid.Def("tenant_id", api.TOptStr, nil),
		pydvalid.Req("event", pydvalid.SubOf(runEventBody)),
		pydvalid.Req("workflow", pydvalid.SubOf(runWorkflowBody)),
	}}}

// reviewersAreShort_text：EnvironmentReviewersBody 的字段级校验——每个用户名去掉首尾空白后不能是空的、最多 64 个字符；
// 错误定位在整个 reviewers 字段上。
func reviewersAreShortText(v any) error {
	for _, item := range v.([]any) {
		name := item.(string)
		if py.Strip(name) == "" || py.Len(name) > 64 {
			return errors.New("审查者的用户名要写 1..64 个字符")
		}
	}
	return nil
}

// workflowPathIsRelative：RunWorkflowBody 的字段级校验——相对仓库根的路径：不能以 / 开头，
// 不能有空的、`.`、`..` 的段，不能有空白、反斜杠、控制字符。
func workflowPathIsRelative(value any) error {
	s := value.(string)
	bad := strings.HasPrefix(s, "/")
	for _, part := range strings.Split(s, "/") {
		if part == "" || part == "." || part == ".." {
			bad = true
		}
	}
	if !bad {
		for _, c := range py.Runes(s) {
			// 三个条件是 c.isspace()、c == "\\"、ord(c) < 32；前 32 个码位把 str.isspace() 多认的
			// U+001C 到 U+001F 也盖住了，所以空白直接按 unicode.IsSpace（即 White_Space）判
			if c < 32 || c == '\\' || unicode.IsSpace(c) {
				bad = true
				break
			}
		}
	}
	if bad {
		return errors.New("workflow 路径必须是仓库内的相对路径（不含 . 或 .. 段、反斜杠、空白）")
	}
	return nil
}
