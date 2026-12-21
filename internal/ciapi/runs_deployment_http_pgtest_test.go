package ciapi_test

// 环境的保护规则（Actions 的 deployment environment）端到端——经 HTTP、真服务、连库测试用的数据库：环境的管理接口、作业等
// 审查 / 等计时器、环境密钥与环境变量的下发、待审部署的批准 / 拒绝 / 绕过。设施见 acceptance_pgtest_test.go
// （accEnv）与 runs_http_pgtest_test.go（建 run、假工位）。
//
// 钉住的规则：
//   身份：环境的管理接口只认门户用户（服务令牌 401）；仓库申请人本人与管理员能建 / 改 / 删，别人 404；
//       看得到仓库的登录用户能列、能看。
//   写法：环境名、必需的审查者（最多 6 个）、等待计时器（1..43200 分钟或不设）、分支规则、密钥的名字与值、
//       环境变量的名字与值；不合规矩一律 422，库里不落行。
//   作业写了环境：依赖齐了先过保护规则。有必需的审查者时作业保持 waiting、run 读作 waiting、没有任务；
//       run 列表里 waiting 与 queued 互不重叠；其中一个审查者批准之后作业才派出去，任务拿到环境密钥
//       （覆盖同名的仓库密钥）与环境变量；密钥的值不进任何审计。
//   拒绝：作业以失败收尾，原因里带着是谁、留了什么评论。
//   等待计时器：审查通过（或没有审查者）之后开始计时，到了才派任务；等审查超过 30 天作业失败。
//   绕过：只有管理员能绕过，环境可以关掉这个口子；是谁绕过的、留了什么评论都记下来。
//   部署的分支与标签：规则只在「选定的分支与标签」下起作用，写法同 GitHub（* 不跨 /）。
//   删除环境：正因为它的规则在等待的作业自动失败，它的密钥一并删掉。
//   禁止批准自己触发的构建：发起这次运行的人不能批准（拒绝不受限）。
//   需要人工放行的运行（fork 的合并请求）放行后照样过保护规则，但拿不到环境密钥与环境变量。
//   工作流引用了还不存在的环境时自动建一个；等保护规则的运行占着自己的并发组，同组的下一个排队。
//   取消：run 被请求取消后，等保护规则的作业按取消处理。
//   重新运行：新的尝试重新过一遍保护规则。
//   签发的闸：不是构建编排为「保护规则已通过的作业」排出的任务，写了环境密钥的标签也拿不到。
//   审查者不一定是仓库申请人：平时看不见这个仓库的必需审查者，看得到、批准 / 拒绝得了自己是审查者
//       的环境的待审部署；别的环境、运行的详情与日志对他仍是 404。

import (
	"fmt"
	"github.com/OpenHarmonyPCDeveloper/ohpcd-ci/internal/control/cifeature"
	"github.com/OpenHarmonyPCDeveloper/ohpcd-kernel/control/apitest"
	"github.com/OpenHarmonyPCDeveloper/ohpcd-kernel/control/audit"
	"github.com/OpenHarmonyPCDeveloper/ohpcd-kernel/control/scheduler"
	"github.com/OpenHarmonyPCDeveloper/ohpcd-kernel/pgtest"
	"github.com/OpenHarmonyPCDeveloper/ohpcd-kernel/py"
	pgx "github.com/jackc/pgx/v5"
	"net/http"
	"slices"
	"strings"
	"testing"
	"time"
)

// 用户：bob 既不是管理员，也没有申请过任何仓库（raBob）；vera 是环境的必需审查者；仓库申请人本人是 accPlain
// （alice）；depActor 是 push 事件的触发人（runPush 的 actor）。
const (
	depVera  = "vera"
	depActor = "octocat"
	depTed   = "ted"
)

// depValue：环境密钥的值；断言它不出现在任何元数据与审计里。depRepoValue：同名的仓库密钥的值，应当被环境密钥盖住。
// 单元测试夹具值，不是凭证。
var (
	depValue      = "env_" + strings.Repeat("e", 24)
	depRepoValue  = "repo_" + strings.Repeat("r", 23)
	depNobodyEnv  = "00000000-0000-4000-8000-000000000000"
	depReviewPath = "/pending-deployments"
)

// depWorkflow：一个作业，写了环境 prod，引用了两把密钥与一个环境变量
const depWorkflow = `
on: push
jobs:
  deploy:
    runs-on: ubuntu-latest
    environment: prod
    steps:
      - run: echo "${{ secrets.DEPLOY_KEY }} ${{ secrets.ONLY_REPO }} ${{ vars.REGION }}"
`

// depTwo：两个作业各写一个环境
const depTwo = `
on: push
jobs:
  ship:
    runs-on: ubuntu-latest
    environment: prod
    steps: [{run: echo}]
  stage:
    runs-on: ubuntu-latest
    environment: staging
    steps: [{run: echo}]
`

// depGrouped：同一个并发组——前一个运行没结束，后一个排队
const depGrouped = `
on: push
concurrency:
  group: deploy
jobs:
  deploy:
    runs-on: ubuntu-latest
    environment: prod
    steps: [{run: x}]
`

// ─────────────────────────────────────────────────────────────
// 辅助
// ─────────────────────────────────────────────────────────────

// newDepEnv：验收套件的环境 + 接入层的服务令牌。
func newDepEnv(t *testing.T) *apitest.Env {
	t.Helper()
	return newRAEnv(t)
}

// depHeaders：某个门户用户的请求头（这个用户还没有令牌就现签一枚）；who 为空 = 接入层的服务令牌。
func depHeaders(e *apitest.Env, who string) map[string]string {
	if who == "" {
		return svcHeaders(e)
	}
	if _, ok := e.Tokens[who]; !ok {
		e.Tokens[who] = apitest.MakeToken(e.T, who, apitest.PortalSecret, 3600)
	}
	return e.UserHeaders(who)
}

// depConnect：申请 + 管理员批准（用途 environments、租期 30 天）；返回仓库编号（run 用的也是这个仓库）。
func depConnect(e *apitest.Env) string {
	e.T.Helper()
	return apitest.Str(raConnected(e, apitest.Plain, apitest.Str(runRepo, "full_name"),
		py.NewOD("purpose", "environments", "term_days", apitest.Num(30))), "repo_id")
}

// depBase：某个仓库的环境接口的路径。
func depBase(rid string) string { return "/v1/repo-access/" + rid + "/environments" }

// depCall：某个用户（缺省管理员）的一条 JSON 请求（body 为 nil 时不带请求体）。
func depCall(e *apitest.Env, method, path string, body *py.OD, who string) apitest.Resp {
	if who == "" {
		who = apitest.Admin
	}
	return raCall(e, method, path, depHeaders(e, who), body)
}

// depMakeEnv：新建一个环境（缺省名字 prod、管理员操作）；extra 并进请求体。
func depMakeEnv(e *apitest.Env, rid, name string, extra *py.OD) *py.OD {
	e.T.Helper()
	return raObj(e, depCall(e, http.MethodPost, depBase(rid), runWith(py.NewOD("name", name), extra), ""))
}

// depPatchEnv：修改一个环境；请求体里没给的项保持不变。
func depPatchEnv(e *apitest.Env, rid, envID string, body *py.OD) *py.OD {
	e.T.Helper()
	return raObj(e, depCall(e, http.MethodPatch, depBase(rid)+"/"+envID, body, ""))
}

// depReviewers：设置必需的审查者。
func depReviewers(e *apitest.Env, rid, envID string, names []any) *py.OD {
	e.T.Helper()
	return raObj(e, depCall(e, http.MethodPut, depBase(rid)+"/"+envID+"/reviewers", py.NewOD("reviewers", names), ""))
}

// depPutEnvSecret：PUT …/secrets/{name}，请求体 {"value": value}。
func depPutEnvSecret(e *apitest.Env, rid, envID, name, value string) *py.OD {
	e.T.Helper()
	return raObj(e, depCall(e, http.MethodPut, depBase(rid)+"/"+envID+"/secrets/"+name, py.NewOD("value", value), ""))
}

// depPending：待审的部署（GET /v1/runs/{id}/pending-deployments）里的各个分组。
func depPending(e *apitest.Env, runID, who string) []*py.OD {
	e.T.Helper()
	return raItems(e.T, raObj(e, raCall(e, http.MethodGet, "/v1/runs/"+runID+depReviewPath, depHeaders(e, who), nil)))
}

// depDecide：POST /v1/runs/{id}/pending-deployments。state 缺省 approved、评论缺省 go、操作人缺省 vera。
func depDecide(e *apitest.Env, runID string, ids []any, state, comment, who string) apitest.Resp {
	if state == "" {
		state = "approved"
	}
	if comment == "" {
		comment = "go"
	}
	if who == "" {
		who = depVera
	}
	return raCall(e, http.MethodPost, "/v1/runs/"+runID+depReviewPath, depHeaders(e, who),
		py.NewOD("environment_ids", ids, "state", state, "comment", comment))
}

// depBypass：管理员绕过；返回处理后还在等的部署。
func depBypass(e *apitest.Env, runID string, ids []any, comment, who string) []*py.OD {
	e.T.Helper()
	if who == "" {
		who = apitest.Admin
	}
	return raItems(e.T, raObj(e, raCall(e, http.MethodPost, "/v1/runs/"+runID+depReviewPath+"/bypass", depHeaders(e, who),
		py.NewOD("environment_ids", ids, "comment", comment))))
}

// depSweep：跑一轮周期兜底——每个没收尾的 run 各推进一次（计时器到期、环境被删这类变化靠它发现）。
func depSweep(e *apitest.Env) {
	e.T.Helper()
	_, err := pgtest.Run(e.DB, func(tx pgx.Tx) (struct{}, error) {
		_, err := ciOf(e).Runs.Sweep(e.Ctx, tx)
		return struct{}{}, err
	})
	e.DB.Must(err)
}

// depAdmit：并发组放行循环的一轮（同一个函数，不经过定时）。
func depAdmit(e *apitest.Env) int {
	e.T.Helper()
	n, err := pgtest.Run(e.DB, func(tx pgx.Tx) (int, error) {
		return ciOf(e).Runs.AdmitWaiting(e.Ctx, tx)
	})
	e.DB.Must(err)
	return n
}

// depRunEvents：run 审计链上的某类事件（actor 与载荷）。
func depRunEvents(e *apitest.Env, runID, eventType string) []*py.OD {
	e.T.Helper()
	return runTaskEvents(e, "run:"+runID, eventType)
}

// depRuleError：写法不合规矩——422，错误码指出是哪一条（接口层的格式错误统一是 validation_error）。
func depRuleError(e *apitest.Env, r apitest.Resp) string {
	e.T.Helper()
	errPart := apitest.OptOD(r.Body, "error")
	if r.Status != http.StatusUnprocessableEntity || errPart == nil {
		e.T.Fatalf("写法不合规矩应回 422：得到 %d", r.Status)
	}
	code := apitest.Str(errPart, "code")
	if code != "validation_error" && !strings.HasPrefix(code, "environment_") && !strings.HasPrefix(code, "deployment_") {
		e.T.Fatalf("错误码 %q 应是 validation_error 或指出是哪一条规则", code)
	}
	return code
}

// depListed：这个仓库的 run 里按状态筛出来的编号（新→旧），管理员身份。
func depListed(e *apitest.Env, rid, status string) []string {
	e.T.Helper()
	data := runData(e, e.Send(http.MethodGet, "/v1/runs?repo_id="+rid+"&status="+status, depHeaders(e, apitest.Admin), nil, ""))
	items := raItems(e.T, data)
	if got := apitest.IntAt(e.T, data, "total"); got != len(items) {
		e.T.Fatalf("按 %s 筛出来的 total 是 %d，列表里却有 %d 项", status, got, len(items))
	}
	out := make([]string, 0, len(items))
	for _, item := range items {
		out = append(out, apitest.Str(item, "run_id"))
	}
	return out
}

// depEnvIDs：一组待审分组各自的环境编号（按顺序）。
func depEnvIDs(groups []*py.OD) []string {
	out := make([]string, 0, len(groups))
	for _, group := range groups {
		out = append(out, apitest.Str(apitest.OptOD(group, "environment"), "id"))
	}
	return out
}

// depNames：一组对象里某个文本字段的值（按顺序）。
func depNames(items []*py.OD, key string) []string {
	out := make([]string, 0, len(items))
	for _, item := range items {
		out = append(out, apitest.Str(item, key))
	}
	return out
}

// depClaimOrDie：认领一条任务；队列里没有可领的就测试失败。
func depClaimOrDie(e *apitest.Env, w *apitest.Worker, what string) *apitest.Claimed {
	e.T.Helper()
	c := w.Claim()
	if c == nil {
		e.T.Fatalf("工位应当领到%s，队列却是空的", what)
	}
	return c
}

// ─────────────────────────────────────────────────────────────
// D1 身份
// ─────────────────────────────────────────────────────────────

// test_d1_who_may_manage_environments
func TestD1_WhoMayManageEnvironments(t *testing.T) {
	e := newDepEnv(t)
	rid := depConnect(e)
	url := depBase(rid)
	// 只有登录的门户用户能用：匿名、服务令牌都不行
	for _, headers := range []map[string]string{nil, svcHeaders(e)} {
		if r := raCall(e, http.MethodGet, url, headers, nil); r.Status != 401 {
			t.Errorf("没带门户令牌的 GET 应回 401，得到 %d", r.Status)
		}
	}
	// 别人看不见这个仓库：列、建都是 404
	e.Fail(raCall(e, http.MethodGet, url, depHeaders(e, raBob), nil), 404, "not_found")
	e.Fail(depCall(e, http.MethodPost, url, py.NewOD("name", "prod"), raBob), 404, "not_found")
	// 申请人本人与管理员能新建；名字去掉首尾空白；新建出来的环境没有任何规则
	made := raObj(e, depCall(e, http.MethodPost, url, py.NewOD("name", "  Prod  "), apitest.Plain))
	envID := apitest.Str(made, "env_id")
	apitest.Want(t, "新建的环境", runPick(made, "name", "created_by", "reviewers", "branch_rules", "wait_timer_min", "branch_policy",
		"prevent_self_review", "admin_bypass", "secrets_count", "variables_count"),
		apitest.JSON(t, `{"name": "Prod", "created_by": "alice", "reviewers": [], "branch_rules": [], "wait_timer_min": null,
			"branch_policy": "none", "prevent_self_review": false, "admin_bypass": true, "secrets_count": 0, "variables_count": 0}`))
	// 同名（不分大小写）不能重建
	e.Fail(depCall(e, http.MethodPost, url, py.NewOD("name", "PROD"), ""), 409, "environment_exists")
	// 看得到仓库的人能列、能看；列表按名字排序
	for _, name := range []string{"staging", "dev"} {
		depMakeEnv(e, rid, name, nil)
	}
	runWantStrings(t, "环境列表", depNames(raItems(t, raObj(e, depCall(e, http.MethodGet, url, nil, apitest.Plain))), "name"),
		"dev", "Prod", "staging")
	if one := raObj(e, depCall(e, http.MethodGet, url+"/"+envID, nil, apitest.Plain)); apitest.Str(one, "name") != "Prod" {
		t.Errorf("读到的环境是 %s", py.Repr(one))
	}
	// 改：只有申请人本人与管理员；请求体里没给的项保持不变
	changed := raObj(e, depCall(e, http.MethodPatch, url+"/"+envID, py.NewOD("wait_timer_min", apitest.Num(5)), apitest.Plain))
	apitest.Want(t, "修改后的环境", runPick(changed, "wait_timer_min", "updated_by", "admin_bypass", "name"),
		apitest.JSON(t, `{"wait_timer_min": 5, "updated_by": "alice", "admin_bypass": true, "name": "Prod"}`))
	e.Fail(depCall(e, http.MethodPatch, url+"/"+envID, py.NewOD("wait_timer_min", apitest.Num(1)), raBob), 404, "not_found")
	// 删：申请人本人可以；删掉之后读不到
	gone := raObj(e, depCall(e, http.MethodDelete, url+"/"+envID, nil, apitest.Plain))
	apitest.Want(t, "删除环境的应答", gone, apitest.JSON(t, fmt.Sprintf(
		`{"env_id": %q, "name": "Prod", "deleted": true, "secrets_deleted": 0}`, envID)))
	e.Fail(depCall(e, http.MethodGet, url+"/"+envID, nil, ""), 404, "not_found")
	// 环境的增删改都记在系统链上（只记名字与编号）
	var kinds []string
	for _, row := range e.Values("SELECT event_type FROM audit_events WHERE chain_id = 'system' ORDER BY seq") {
		if eventType, ok := row[0].(string); ok && strings.HasPrefix(eventType, "environment.") {
			kinds = append(kinds, eventType)
		}
	}
	runWantStrings(t, "系统链上的环境事件", kinds, "environment.created", "environment.created", "environment.created",
		"environment.updated", "environment.deleted")
}

// ─────────────────────────────────────────────────────────────
// 写法
// ─────────────────────────────────────────────────────────────

// test_d2_rules_are_validated
func TestD2_RulesAreValidated(t *testing.T) {
	e := newDepEnv(t)
	rid := depConnect(e)
	url := depBase(rid)
	for _, name := range []string{"", "   ", strings.Repeat("x", 256), "pro\nd"} {
		depRuleError(e, depCall(e, http.MethodPost, url, py.NewOD("name", name), ""))
	}
	long := strings.Repeat("x", 255)
	if made := depMakeEnv(e, rid, long, nil); apitest.Str(made, "name") != long {
		t.Errorf("255 个字符的名字应当收下，得到 %q", apitest.Str(made, "name"))
	}
	pid := apitest.Str(depMakeEnv(e, rid, "prod", nil), "env_id")
	mine := url + "/" + pid
	// 等待计时器：1..43200 分钟，或不设
	for _, minutes := range []any{apitest.Num(0), apitest.Num(-1), apitest.Num(43201), 1.5} {
		depRuleError(e, depCall(e, http.MethodPatch, mine, py.NewOD("wait_timer_min", minutes), ""))
	}
	if changed := depPatchEnv(e, rid, pid, py.NewOD("wait_timer_min", apitest.Num(43200))); apitest.IntAt(t, changed, "wait_timer_min") != 43200 {
		t.Errorf("等待计时器应是 43200 分钟，得到 %v", apitest.Val(changed, "wait_timer_min"))
	}
	if changed := depPatchEnv(e, rid, pid, py.NewOD("wait_timer_min", nil)); apitest.Val(changed, "wait_timer_min") != nil {
		t.Errorf("不设计时器应是 null，得到 %v", apitest.Val(changed, "wait_timer_min"))
	}
	// 其余三项（布尔的写法按接口层的规矩：yes / no / on / off 这类拼法都认，别的字符串不行）
	for _, body := range []*py.OD{
		py.NewOD("branch_policy", "any"),
		py.NewOD("admin_bypass", "maybe"),
		py.NewOD("prevent_self_review", "perhaps"),
		py.NewOD("admin_bypass", 1.5),
	} {
		depRuleError(e, depCall(e, http.MethodPatch, mine, body, ""))
	}
	// 审查者：最多 6 个用户名；重复的算一个；一律小写存
	depRuleError(e, depCall(e, http.MethodPut, mine+"/reviewers",
		py.NewOD("reviewers", []any{"a", "a", "a", "a", "a", "a", "a"}), ""))
	depRuleError(e, depCall(e, http.MethodPut, mine+"/reviewers", py.NewOD("reviewers", []any{"a", " "}), ""))
	apitest.Want(t, "审查者（去重、一律小写）", apitest.Val(raObj(e, depCall(e, http.MethodPut, mine+"/reviewers",
		py.NewOD("reviewers", []any{"Vera", "bob", "vera"}), "")), "reviewers"), apitest.JSON(t, `["bob", "vera"]`))
	// 分支规则：种类只有 branch / tag；写法要能编译；同一种类同一个模式只留一条
	for _, body := range []*py.OD{
		py.NewOD("ref_type", "pull", "pattern", "main"),
		py.NewOD("ref_type", "branch", "pattern", "releases-["),
		py.NewOD("ref_type", "branch", "pattern", ""),
	} {
		depRuleError(e, depCall(e, http.MethodPost, mine+"/branch-rules", body, ""))
	}
	rule := raObj(e, depCall(e, http.MethodPost, mine+"/branch-rules",
		py.NewOD("ref_type", "branch", "pattern", "main"), ""))
	ruleID := apitest.Str(rule, "rule_id")
	apitest.Want(t, "新建的分支规则", runPick(rule, "ref_type", "pattern", "env_id"),
		apitest.JSON(t, fmt.Sprintf(`{"ref_type": "branch", "pattern": "main", "env_id": %q}`, pid)))
	e.Fail(depCall(e, http.MethodPost, mine+"/branch-rules", py.NewOD("ref_type", "branch", "pattern", "main"), ""),
		409, "branch_rule_exists")
	removed := raObj(e, depCall(e, http.MethodDelete, mine+"/branch-rules/"+ruleID, nil, ""))
	apitest.Want(t, "删除分支规则的应答", removed, apitest.JSON(t, fmt.Sprintf(`{"rule_id": %q, "deleted": true}`, ruleID)))
	// 环境密钥：名字与值的规矩同仓库密钥；接口只回元数据
	for _, pair := range [][2]any{{"2x", "v"}, {"GITHUB_TOKEN", "v"}, {"ok", ""}, {"ok", apitest.Num(5)}} {
		depRuleError(e, depCall(e, http.MethodPut, mine+"/secrets/"+pair[0].(string), py.NewOD("value", pair[1]), ""))
	}
	stored := raObj(e, depCall(e, http.MethodPut, mine+"/secrets/deploy_key", py.NewOD("value", depValue), ""))
	apitest.Want(t, "存进去的环境密钥（只有元数据）", stored,
		py.NewOD("name", "DEPLOY_KEY", "created", true, "created_at", apitest.Val(stored, "created_at"),
			"updated_at", apitest.Val(stored, "updated_at"), "updated_by", apitest.Admin))
	runWantStrings(t, "环境密钥的名字", depNames(raItems(t, raObj(e, depCall(e, http.MethodGet, mine+"/secrets", nil, apitest.Plain))), "name"),
		"DEPLOY_KEY")
	if changed := depPatchEnv(e, rid, pid, py.NewOD()); apitest.IntAt(t, changed, "secrets_count") != 1 {
		t.Errorf("secrets_count 应是 1，得到 %v", apitest.Val(changed, "secrets_count"))
	}
	// 环境变量：名字同密钥；值可以空、最大 48 KB
	for _, pair := range [][2]any{{"a-b", "v"}, {"GITHUB_ID", "v"}, {"ok", strings.Repeat("v", 48*1024+1)}} {
		depRuleError(e, depCall(e, http.MethodPut, mine+"/variables/"+pair[0].(string), py.NewOD("value", pair[1]), ""))
	}
	put := raObj(e, depCall(e, http.MethodPut, mine+"/variables/region", py.NewOD("value", "cn-north"), ""))
	apitest.Want(t, "存进去的环境变量", put, apitest.JSON(t, `{"name": "REGION", "value": "cn-north", "created": true}`))
	shown := raObj(e, depCall(e, http.MethodGet, mine+"/variables", nil, apitest.Plain))
	apitest.Want(t, "环境变量的列表", apitest.Val(shown, "items"), apitest.JSON(t, `[{"name": "REGION", "value": "cn-north"}]`))
	// 删密钥、删变量：幂等
	apitest.Want(t, "删除环境密钥的应答", raObj(e, depCall(e, http.MethodDelete, mine+"/secrets/deploy_key", nil, "")),
		apitest.JSON(t, `{"name": "DEPLOY_KEY", "deleted": true}`))
	apitest.Want(t, "再删一次环境密钥的应答", raObj(e, depCall(e, http.MethodDelete, mine+"/secrets/deploy_key", nil, "")),
		apitest.JSON(t, `{"name": "DEPLOY_KEY", "deleted": false}`))
	apitest.Want(t, "删除环境变量的应答", raObj(e, depCall(e, http.MethodDelete, mine+"/variables/region", nil, "")),
		apitest.JSON(t, `{"name": "REGION", "deleted": true}`))
	// 密钥的值不进任何审计（变量是配置，值本来就读得回）
	if strings.Contains(rsAuditText(e), depValue) {
		t.Fatal("环境密钥的值不能进审计")
	}
}

// ─────────────────────────────────────────────────────────────
// 等审查 → 批准 → 派任务
// ─────────────────────────────────────────────────────────────

// test_d3_a_job_waits_for_a_reviewer_then_runs_with_environment_secrets
func TestD3_AJobWaitsForAReviewerThenRunsWithEnvironmentSecrets(t *testing.T) {
	e := newDepEnv(t)
	rid := depConnect(e)
	pid := apitest.Str(depMakeEnv(e, rid, "prod", nil), "env_id")
	depReviewers(e, rid, pid, []any{depVera})
	depPutEnvSecret(e, rid, pid, "deploy_key", depValue)
	raObj(e, depCall(e, http.MethodPut, depBase(rid)+"/"+pid+"/variables/region", py.NewOD("value", "cn-north"), ""))
	// 同名的仓库密钥：应当被环境密钥盖住；ONLY_REPO 只有仓库里有
	raObj(e, rsPut(e, rid, "DEPLOY_KEY", depRepoValue, apitest.Admin))
	raObj(e, rsPut(e, rid, "ONLY_REPO", "only-repo", apitest.Admin))
	w := runWorker(e, "w-d3")

	run := runNew(e, runPush("d-d3", nil), depWorkflow, nil, nil)
	ridRun := ridOf(t, run)
	job := runJobs(t, run)[0]
	deployment := runDig(t, job, "deployment")
	if apitest.Str(run, "status") != "waiting" {
		t.Errorf("在等保护规则的 run 读作 waiting，得到 %q", apitest.Str(run, "status"))
	}
	if apitest.Str(job, "status") != "waiting" || apitest.Val(job, "task_id") != nil {
		t.Errorf("作业应在等、没有任务：%s", py.Repr(runPick(job, "status", "task_id")))
	}
	apitest.Want(t, "作业的进展", runPick(deployment, "state", "environment", "env_id", "reviews"),
		apitest.JSON(t, fmt.Sprintf(`{"state": "waiting_review", "environment": "prod", "env_id": %q, "reviews": []}`, pid)))
	if apitest.Str(deployment, "since") == "" {
		t.Error("在等的作业应记下从什么时候开始等")
	}
	if c := w.Claim(); c != nil {
		t.Fatalf("规则没过：不该有任务可认领，领到了 %s", c.TaskID)
	}
	// 列表：waiting 与 queued 互不重叠
	runWantStrings(t, "waiting 的 run", depListed(e, rid, "waiting"), ridRun)
	if queued := depListed(e, rid, "queued"); len(queued) != 0 {
		t.Errorf("queued 的 run 应当没有，得到 %v", queued)
	}

	// 待审的部署：谁能看、谁能批准
	path := "/v1/runs/" + ridRun + depReviewPath
	for _, headers := range []map[string]string{nil, svcHeaders(e)} {
		if r := raCall(e, http.MethodGet, path, headers, nil); r.Status != 401 {
			t.Errorf("没带门户令牌的 GET 应回 401，得到 %d", r.Status)
		}
	}
	e.Fail(raCall(e, http.MethodGet, path, depHeaders(e, raBob), nil), 404, "not_found")
	asAlice := depPending(e, ridRun, apitest.Plain)
	if len(asAlice) != 1 {
		t.Fatalf("申请人应看到 1 组待审的部署，得到 %d 组", len(asAlice))
	}
	group := asAlice[0]
	apitest.Want(t, "待审分组的 environment", apitest.Val(group, "environment"), apitest.JSON(t, fmt.Sprintf(`{"id": %q, "name": "prod"}`, pid)))
	apitest.Want(t, "待审分组", runPick(group, "state", "wait_timer", "wait_timer_started_at", "current_user_can_approve", "can_bypass",
		"reviewers", "reviews", "jobs"),
		apitest.JSON(t, `{"state": "waiting_review", "wait_timer": null, "wait_timer_started_at": null,
			"current_user_can_approve": false, "can_bypass": false,
			"reviewers": [{"type": "User", "reviewer": {"username": "vera"}}], "reviews": [],
			"jobs": [{"id": "deploy", "name": "deploy", "state": "waiting_review"}]}`))
	apitest.Want(t, "分组里开始等的时刻", apitest.Val(group, "since"), apitest.Val(deployment, "since"))
	apitest.Want(t, "审查者看到的", runPick(depPending(e, ridRun, depVera)[0], "current_user_can_approve", "can_bypass"),
		apitest.JSON(t, `{"current_user_can_approve": true, "can_bypass": false}`))
	apitest.Want(t, "管理员看到的", runPick(depPending(e, ridRun, apitest.Admin)[0], "current_user_can_approve", "can_bypass"),
		apitest.JSON(t, `{"current_user_can_approve": false, "can_bypass": true}`))

	// 不是必需审查者的人不能批准；评论必填；state 只有两种
	e.Fail(depDecide(e, ridRun, []any{pid}, "approved", "go", apitest.Plain), 403, "deployment_not_reviewer")
	e.Fail(depDecide(e, ridRun, []any{pid}, "approved", "   ", depVera), 422, "deployment_comment")
	depRuleError(e, depDecide(e, ridRun, []any{pid}, "maybe", "go", depVera))
	if job := runByID(t, runDetail(e, ridRun, apitest.Admin))["deploy"]; apitest.Str(job, "status") != "waiting" {
		t.Errorf("没批准成，作业应还在等，得到 %q", apitest.Str(job, "status"))
	}

	// 必需的审查者批准（环境编号不分大小写）：作业派出去
	apitest.Want(t, "处理后还在等的部署", apitest.Val(raObj(e, depDecide(e, ridRun, []any{strings.ToUpper(pid)}, "approved", "可以上线", depVera)), "items"),
		[]any{})
	run = runDetail(e, ridRun, apitest.Admin)
	job = runByID(t, run)["deploy"]
	deployment = runDig(t, job, "deployment")
	apitest.Want(t, "批准后的 run 与作业", py.NewOD("run", apitest.Val(run, "status"), "job", apitest.Val(job, "status"), "state", apitest.Val(deployment, "state")),
		apitest.JSON(t, `{"run": "queued", "job": "queued", "state": "passed"}`))
	reviews := apitest.List(t, deployment, "reviews")
	if len(reviews) != 1 {
		t.Fatalf("应有 1 条审查记录，得到 %d 条", len(reviews))
	}
	first := apitest.OD(t, reviews[0], "reviews[0]")
	apitest.Want(t, "审查记录", runPick(first, "user", "state", "comment"), apitest.JSON(t, `{"user": "vera", "state": "approved", "comment": "可以上线"}`))
	tid := apitest.Str(job, "task_id")
	// 授权范围：引用到的密钥各一条仓库标签 + 环境里有的那一条环境标签
	stored, onlyRepo := fmt.Sprintf("repo:%s:DEPLOY_KEY", rid), fmt.Sprintf("repo:%s:ONLY_REPO", rid)
	envLabel := fmt.Sprintf("env:%s:DEPLOY_KEY", pid)
	apitest.Want(t, "任务的 credentials_scope", rsScope(e, tid), []any{stored, onlyRepo, envLabel})
	c := depClaimOrDie(e, w, "作业 deploy")
	// 失败信息里只报任务号：认领应答里有授权令牌
	if c.TaskID != tid {
		t.Fatalf("工位应当领到作业 %s，领到的却是 %s", tid, c.TaskID)
	}
	labels := depGrantLabels(t, c)
	slices.Sort(labels)
	apitest.Want(t, "认领拿到的授权标签（排序后）", depAnyOf(labels), []any{envLabel, stored, onlyRepo})
	// 换明文：环境密钥换到的是环境的值，不是仓库里同名的那个
	var envGrant *py.OD
	for i, grant := range c.Grants {
		if od := apitest.OD(t, grant, fmt.Sprintf("grants[%d]", i)); strings.HasPrefix(apitest.Str(od, "label"), "env:") {
			envGrant = od
		}
	}
	if envGrant == nil {
		t.Fatal("认领应答里应有环境密钥的授权")
	}
	resolved := e.OK(e.Send(http.MethodPost, "/v1/credentials/resolve",
		map[string]string{"authorization": "Bearer " + apitest.Str(envGrant, "token")}, nil, ""), 200)
	apitest.Want(t, "换明文的应答", resolved, py.NewOD("label", envLabel, "value", depValue))
	// 环境变量只经 vars 上下文给这个作业
	apitest.Want(t, "作业的 vars 上下文", apitest.Val(runDig(t, c.Task, "payload", "job", "context"), "vars"), apitest.JSON(t, `{"REGION": "cn-north"}`))
	notes := depRunEvents(e, ridRun, cifeature.RunDeploymentReviewed)
	apitest.Want(t, "run.deployment_reviewed", []any{py.NewOD("actor", depVera, "payload",
		py.NewOD("environments", []any{"prod"}, "state", "approved", "comment", "可以上线"))}, depAuditRows(notes))
	runFinish(e, w, c)
	run = runDetail(e, ridRun, apitest.Admin)
	apitest.Want(t, "跑完的 run", runPick(run, "status", "conclusion"), apitest.JSON(t, `{"status": "completed", "conclusion": "success"}`))
	if state := apitest.Str(runDig(t, runByID(t, run)["deploy"], "deployment"), "state"); state != "passed" {
		t.Errorf("跑完之后进展应是 passed，得到 %q", state)
	}
	if left := depPending(e, ridRun, apitest.Admin); len(left) != 0 {
		t.Errorf("运行结束了就没有在等的部署，得到 %d 组", len(left))
	}
	// 失败信息里不回显审计全文
	everything := rsAuditText(e)
	if strings.Contains(everything, depValue) || strings.Contains(everything, depRepoValue) {
		t.Fatal("密钥的值不能进审计")
	}
}

// depGrantLabels：认领应答里 grants 各项的 label（按顺序）。
func depGrantLabels(t *testing.T, c *apitest.Claimed) []string {
	t.Helper()
	out := make([]string, 0, len(c.Grants))
	for i, grant := range c.Grants {
		out = append(out, apitest.Str(apitest.OD(t, grant, fmt.Sprintf("grants[%d]", i)), "label"))
	}
	return out
}

// depAnyOf：字符串切片 → JSON 形状的数组。
func depAnyOf(items []string) []any {
	out := make([]any, 0, len(items))
	for _, item := range items {
		out = append(out, item)
	}
	return out
}

// depAuditRows：一组审计行（actor 与载荷）按 runTaskEvents 的形状取出来，拿来做逐行相等的断言。
func depAuditRows(events []*py.OD) []any {
	out := make([]any, 0, len(events))
	for _, event := range events {
		out = append(out, py.NewOD("actor", apitest.Val(event, "actor"), "payload", apitest.Val(event, "payload")))
	}
	return out
}

// ─────────────────────────────────────────────────────────────
// 拒绝
// ─────────────────────────────────────────────────────────────

// test_d4_a_rejection_fails_the_job
func TestD4_ARejectionFailsTheJob(t *testing.T) {
	e := newDepEnv(t)
	rid := depConnect(e)
	pid := apitest.Str(depMakeEnv(e, rid, "prod", nil), "env_id")
	depReviewers(e, rid, pid, []any{depVera})
	w := runWorker(e, "w-d4")
	run := runNew(e, runPush("d-d4", nil), depWorkflow, nil, nil)
	ridRun := ridOf(t, run)
	if apitest.Str(run, "status") != "waiting" {
		t.Fatalf("在等审查的 run 读作 waiting，得到 %q", apitest.Str(run, "status"))
	}

	raObj(e, depDecide(e, ridRun, []any{pid}, "rejected", "还没准备好", depVera))
	run = runDetail(e, ridRun, apitest.Admin)
	job := runByID(t, run)["deploy"]
	apitest.Want(t, "被拒绝的 run 与作业", py.NewOD("run", apitest.Val(run, "status"), "conclusion", apitest.Val(run, "conclusion"),
		"job", apitest.Val(job, "status"), "job_conclusion", apitest.Val(job, "conclusion"),
		"state", apitest.Val(runDig(t, job, "deployment"), "state")),
		apitest.JSON(t, `{"run": "completed", "conclusion": "failure", "job": "completed", "job_conclusion": "failure", "state": "rejected"}`))
	if errText := apitest.Str(job, "error"); !strings.Contains(errText, "vera") || !strings.Contains(errText, "还没准备好") {
		t.Errorf("原因里应带着是谁、留了什么评论：%q", errText)
	}
	if c := w.Claim(); c != nil {
		t.Fatalf("作业以失败收尾，不该有任务可认领，领到了 %s", c.TaskID)
	}
	notes := depRunEvents(e, ridRun, cifeature.RunDeploymentReviewed)
	if len(notes) != 1 || apitest.Str(notes[0], "actor") != depVera || apitest.Str(apitest.OptOD(notes[0], "payload"), "state") != "rejected" {
		t.Errorf("run.deployment_reviewed 应是 vera 的一条拒绝：%s", py.Repr(notes))
	}
	// 运行已结束：平时看得到这个 run 的人再去批准 → 409
	e.Fail(depDecide(e, ridRun, []any{pid}, "approved", "go", apitest.Plain), 409, "run_not_waiting")
	// 审查者手上已经没有在等的环境：这个 run 对她回到不存在
	e.Fail(depDecide(e, ridRun, []any{pid}, "approved", "go", depVera), 404, "not_found")
}

// ─────────────────────────────────────────────────────────────
// 等待计时器 / 等审查的时限
// ─────────────────────────────────────────────────────────────

// depRewind：把某个 run 的全部作业的进展里某一个时刻拨到过去（直接改库：UPDATE … jsonb_set）。
// 时刻按 RFC 3339 写（本服务写的就是这个写法）。
func depRewind(e *apitest.Env, runID, field string, at time.Time) {
	e.T.Helper()
	e.Exec("UPDATE run_jobs SET deployment = jsonb_set(deployment, '{"+field+"}', to_jsonb(CAST($1 AS text))) "+
		"WHERE run_id = CAST($2 AS uuid)", at.Format(time.RFC3339Nano), runID)
}

// test_d5_the_wait_timer_starts_once_the_rules_are_satisfied
func TestD5_TheWaitTimerStartsOnceTheRulesAreSatisfied(t *testing.T) {
	e := newDepEnv(t)
	rid := depConnect(e)
	pid := apitest.Str(depMakeEnv(e, rid, "prod", nil), "env_id")
	depPatchEnv(e, rid, pid, py.NewOD("wait_timer_min", apitest.Num(1)))
	w := runWorker(e, "w-d5")
	run := runNew(e, runPush("d-d5", nil), depWorkflow, nil, nil)
	ridRun := ridOf(t, run)
	deploy := runByID(t, run)["deploy"]
	deployment := runDig(t, deploy, "deployment")
	// 没有审查者：计时器从到闸门这一刻开始
	if apitest.Str(deployment, "state") != "waiting_timer" || apitest.Str(deployment, "timer_started_at") == "" {
		t.Errorf("没有审查者时应在等计时器、记下开始计时的时刻：%s", py.Repr(deployment))
	}
	if apitest.Str(deploy, "status") != "waiting" {
		t.Errorf("等计时器的作业读作 waiting，得到 %q", apitest.Str(deploy, "status"))
	}
	if c := w.Claim(); c != nil {
		t.Fatalf("计时器没到期：不该有任务可认领，领到了 %s", c.TaskID)
	}
	group := depPending(e, ridRun, apitest.Admin)[0]
	apitest.Want(t, "等计时器的分组", runPick(group, "state", "wait_timer", "wait_timer_started_at"),
		py.NewOD("state", "waiting_timer", "wait_timer", apitest.Num(1), "wait_timer_started_at", apitest.Val(deployment, "timer_started_at")))
	// 还没到期：再推进一轮也不派
	depSweep(e)
	if job := runByID(t, runDetail(e, ridRun, apitest.Admin))["deploy"]; apitest.Str(job, "status") != "waiting" {
		t.Fatalf("计时器没到期，作业应还在等，得到 %q", apitest.Str(job, "status"))
	}
	// 把开始计时的时刻拨回两分钟前：到期了，周期兜底把它派出去
	depRewind(e, ridRun, "timer_started_at", time.Now().UTC().Add(-2*time.Minute))
	depSweep(e)
	job := runByID(t, runDetail(e, ridRun, apitest.Admin))["deploy"]
	apitest.Want(t, "计时器到期之后", py.NewOD("status", apitest.Val(job, "status"), "state", apitest.Val(runDig(t, job, "deployment"), "state")),
		apitest.JSON(t, `{"status": "queued", "state": "passed"}`))
	if left := depPending(e, ridRun, apitest.Admin); len(left) != 0 {
		t.Errorf("规则过了就没有在等的部署，得到 %d 组", len(left))
	}
	c := depClaimOrDie(e, w, "计时器到期的作业")
	if c.TaskID != apitest.Str(job, "task_id") {
		t.Fatalf("工位应当领到作业 %s，领到的却是 %s", apitest.Str(job, "task_id"), c.TaskID)
	}
	runFinish(e, w, c)
	if conclusion := apitest.Str(runDetail(e, ridRun, apitest.Admin), "conclusion"); conclusion != "success" {
		t.Errorf("跑完的结论应是 success，得到 %q", conclusion)
	}
}

// test_d5b_a_review_that_nobody_gives_for_30_days_fails_the_job
func TestD5B_AReviewThatNobodyGivesFor30DaysFailsTheJob(t *testing.T) {
	e := newDepEnv(t)
	rid := depConnect(e)
	pid := apitest.Str(depMakeEnv(e, rid, "prod", nil), "env_id")
	depReviewers(e, rid, pid, []any{depVera})
	run := runNew(e, runPush("d-d5b", nil), depWorkflow, nil, nil)
	depRewind(e, ridOf(t, run), "since", time.Now().UTC().Add(-30*24*time.Hour-time.Minute))
	depSweep(e)
	job := runByID(t, runDetail(e, ridOf(t, run), apitest.Admin))["deploy"]
	if apitest.Str(job, "conclusion") != "failure" || !strings.Contains(apitest.Str(job, "error"), "30 天") {
		t.Errorf("等审查超过 30 天的作业应以失败收尾、原因里写明 30 天：%s", py.Repr(runPick(job, "conclusion", "error")))
	}
}

// ─────────────────────────────────────────────────────────────
// 绕过
// ─────────────────────────────────────────────────────────────

// test_d6_only_an_admin_may_bypass_and_an_environment_may_forbid_it
func TestD6_OnlyAnAdminMayBypassAndAnEnvironmentMayForbidIt(t *testing.T) {
	e := newDepEnv(t)
	rid := depConnect(e)
	pid := apitest.Str(depMakeEnv(e, rid, "prod", nil), "env_id")
	depReviewers(e, rid, pid, []any{depVera})
	w := runWorker(e, "w-d6")
	run := runNew(e, runPush("d-d6", nil), depWorkflow, nil, nil)
	ridRun := ridOf(t, run)
	path := "/v1/runs/" + ridRun + depReviewPath + "/bypass"
	ids := []any{pid}
	body := py.NewOD("environment_ids", ids, "comment", "紧急修复")
	// 服务令牌、普通用户不行；评论必填；点到的必须是这个运行里在等的环境
	if r := raCall(e, http.MethodPost, path, svcHeaders(e), body); r.Status != 401 {
		t.Errorf("服务令牌不能绕过：应回 401，得到 %d", r.Status)
	}
	if r := raCall(e, http.MethodPost, path, depHeaders(e, depVera), body); r.Status != 403 {
		t.Errorf("普通用户不能绕过：应回 403，得到 %d", r.Status)
	}
	e.Fail(raCall(e, http.MethodPost, path, depHeaders(e, apitest.Admin), py.NewOD("environment_ids", ids, "comment", " ")),
		422, "deployment_comment")
	e.Fail(raCall(e, http.MethodPost, path, depHeaders(e, apitest.Admin),
		py.NewOD("environment_ids", []any{depNobodyEnv}, "comment", "go")), 404, "not_found")
	if job := runByID(t, runDetail(e, ridRun, apitest.Admin))["deploy"]; apitest.Str(job, "status") != "waiting" {
		t.Fatalf("绕过没成，作业应还在等，得到 %q", apitest.Str(job, "status"))
	}

	if left := depBypass(e, ridRun, ids, "紧急修复", ""); len(left) != 0 {
		t.Errorf("绕过之后还在等的部署应是空的，得到 %d 组", len(left))
	}
	run = runDetail(e, ridRun, apitest.Admin)
	job := runByID(t, run)["deploy"]
	deployment := runDig(t, job, "deployment")
	apitest.Want(t, "绕过之后", py.NewOD("status", apitest.Val(job, "status"), "state", apitest.Val(deployment, "state"), "reviews", apitest.Val(deployment, "reviews")),
		apitest.JSON(t, `{"status": "queued", "state": "passed", "reviews": []}`))
	bypass := apitest.OptOD(deployment, "bypass")
	if bypass == nil {
		t.Fatalf("绕过应记下是谁、留了什么评论：%s", py.Repr(deployment))
	}
	apitest.Want(t, "记下的绕过", bypass,
		py.NewOD("user", apitest.Admin, "comment", "紧急修复", "at", apitest.Val(bypass, "at")))
	notes := depRunEvents(e, ridRun, cifeature.RunDeploymentBypassed)
	apitest.Want(t, "run.deployment_bypassed", []any{py.NewOD("actor", apitest.Admin, "payload",
		py.NewOD("environments", []any{"prod"}, "comment", "紧急修复"))}, depAuditRows(notes))
	runFinish(e, w, depClaimOrDie(e, w, "绕过之后的作业"))

	// 环境关掉了「允许管理员绕过」：管理员也绕不过去
	strict := apitest.Str(depMakeEnv(e, rid, "strict", nil), "env_id")
	depPatchEnv(e, rid, strict, py.NewOD("admin_bypass", false))
	depReviewers(e, rid, strict, []any{depVera})
	run = runNew(e, runPush("d-d6b", nil), strings.Replace(depWorkflow, "environment: prod", "environment: strict", 1), nil, nil)
	ridStrict := ridOf(t, run)
	if apitest.Str(run, "status") != "waiting" {
		t.Fatalf("在等审查的 run 读作 waiting，得到 %q", apitest.Str(run, "status"))
	}
	if can := apitest.Val(depPending(e, ridStrict, apitest.Admin)[0], "can_bypass"); can != false {
		t.Errorf("环境关掉了绕过：can_bypass 应是 false，得到 %v", can)
	}
	e.Fail(raCall(e, http.MethodPost, "/v1/runs/"+ridStrict+depReviewPath+"/bypass", depHeaders(e, apitest.Admin),
		py.NewOD("environment_ids", []any{strict}, "comment", "go")), 403, "deployment_bypass_disabled")
	if job := runByID(t, runDetail(e, ridStrict, apitest.Admin))["deploy"]; apitest.Str(job, "status") != "waiting" {
		t.Errorf("绕过被拒绝，作业应还在等，得到 %q", apitest.Str(job, "status"))
	}
}

// ─────────────────────────────────────────────────────────────
// 部署的分支与标签
// ─────────────────────────────────────────────────────────────

// test_d7_selected_branches_and_tags
func TestD7_SelectedBranchesAndTags(t *testing.T) {
	e := newDepEnv(t)
	rid := depConnect(e)
	pid := apitest.Str(depMakeEnv(e, rid, "prod", nil), "env_id")
	mine := depBase(rid) + "/" + pid
	for _, body := range []*py.OD{
		py.NewOD("ref_type", "branch", "pattern", "releases/*"),
		py.NewOD("ref_type", "tag", "pattern", "v*"),
	} {
		raObj(e, depCall(e, http.MethodPost, mine+"/branch-rules", body, ""))
	}
	w := runWorker(e, "w-d7")
	// 规则是「不限制」时写了规则也不看
	run := runNew(e, runPush("d-d7a", nil), depWorkflow, nil, nil)
	if status := apitest.Str(runByID(t, run)["deploy"], "status"); status != "queued" {
		t.Fatalf("规则是「不限制」时作业应直接派出，得到 %q", status)
	}
	depPatchEnv(e, rid, pid, py.NewOD("branch_policy", "selected"))

	// main 不在选定的范围里：作业失败，原因里带着这次运行的 ref
	run = runNew(e, runPush("d-d7b", nil), depWorkflow, nil, nil)
	job := runByID(t, run)["deploy"]
	errText := apitest.Str(job, "error")
	if apitest.Str(job, "conclusion") != "failure" || !strings.Contains(errText, "选定的分支与标签") || !strings.Contains(errText, "refs/heads/main") {
		t.Errorf("main 不在选定的范围里：作业应失败、原因里带着这次运行的 ref：%s", py.Repr(runPick(job, "conclusion", "error")))
	}
	if conclusion := apitest.Str(runDetail(e, ridOf(t, run), apitest.Admin), "conclusion"); conclusion != "failure" {
		t.Errorf("run 的结论应是 failure，得到 %q", conclusion)
	}
	// * 不跨 /：releases/1.0/hotfix 不算
	run = runNew(e, runPush("d-d7c", py.NewOD("ref", "refs/heads/releases/1.0/hotfix")), depWorkflow, nil, nil)
	if conclusion := apitest.Str(runByID(t, run)["deploy"], "conclusion"); conclusion != "failure" {
		t.Errorf("releases/1.0/hotfix 不匹配 releases/*：作业应失败，得到 %q", conclusion)
	}
	// releases/1.0、标签 v1.2.0 可以
	for _, pair := range [][2]string{{"d-d7d", "refs/heads/releases/1.0"}, {"d-d7e", "refs/tags/v1.2.0"}} {
		run = runNew(e, runPush(pair[0], py.NewOD("ref", pair[1])), depWorkflow, nil, nil)
		if status := apitest.Str(runByID(t, run)["deploy"], "status"); status != "queued" {
			t.Errorf("%s：作业应排队，得到 %q", pair[1], status)
		}
		runFinish(e, w, depClaimOrDie(e, w, pair[1]+" 的作业"))
	}
	shown := raObj(e, depCall(e, http.MethodGet, mine, nil, ""))
	var rules []any
	for _, rule := range apitest.List(t, shown, "branch_rules") {
		od := apitest.OD(t, rule, "branch_rules")
		rules = append(rules, py.NewOD("ref_type", apitest.Val(od, "ref_type"), "pattern", apitest.Val(od, "pattern")))
	}
	apitest.Want(t, "环境的分支规则", rules, apitest.JSON(t, `[{"ref_type": "branch", "pattern": "releases/*"}, {"ref_type": "tag", "pattern": "v*"}]`))
}

// ─────────────────────────────────────────────────────────────
// 删除环境
// ─────────────────────────────────────────────────────────────

// test_d8_deleting_the_environment_fails_the_jobs_waiting_on_it
func TestD8_DeletingTheEnvironmentFailsTheJobsWaitingOnIt(t *testing.T) {
	e := newDepEnv(t)
	rid := depConnect(e)
	pid := apitest.Str(depMakeEnv(e, rid, "prod", nil), "env_id")
	depReviewers(e, rid, pid, []any{depVera})
	depPutEnvSecret(e, rid, pid, "deploy_key", depValue)
	run := runNew(e, runPush("d-d8", nil), depWorkflow, nil, nil)
	ridRun := ridOf(t, run)
	if apitest.Str(run, "status") != "waiting" {
		t.Fatalf("在等审查的 run 读作 waiting，得到 %q", apitest.Str(run, "status"))
	}
	if deleted := apitest.IntAt(t, raObj(e, depCall(e, http.MethodDelete, depBase(rid)+"/"+pid, nil, "")), "secrets_deleted"); deleted != 1 {
		t.Errorf("删环境应连带删掉 1 把密钥，得到 %d", deleted)
	}
	label := fmt.Sprintf("env:%s:DEPLOY_KEY", pid)
	if n, ok := apitest.Int(e.Scalar("SELECT count(*) FROM secrets WHERE label = $1", label)); !ok || n != 0 {
		t.Errorf("环境密钥应已删掉：secrets 里还有 %v 行", n)
	}
	if left := depPending(e, ridRun, apitest.Admin); len(left) != 0 {
		t.Errorf("环境没了就不再列为待审，得到 %d 组", len(left))
	}
	e.Fail(depDecide(e, ridRun, []any{pid}, "approved", "go", depVera), 404, "not_found")
	depSweep(e)
	run = runDetail(e, ridRun, apitest.Admin)
	job := runByID(t, run)["deploy"]
	if apitest.Str(run, "conclusion") != "failure" || apitest.Str(job, "conclusion") != "failure" || !strings.Contains(apitest.Str(job, "error"), "已被删除") {
		t.Errorf("等它的作业应以失败收尾、原因里写明环境已被删除：%s", py.Repr(runPick(job, "conclusion", "error")))
	}
}

// ─────────────────────────────────────────────────────────────
// 禁止批准自己触发的构建
// ─────────────────────────────────────────────────────────────

// test_d9_the_person_who_started_the_run_may_not_approve_a_strict_environment
func TestD9_ThePersonWhoStartedTheRunMayNotApproveAStrictEnvironment(t *testing.T) {
	e := newDepEnv(t)
	rid := depConnect(e)
	pid := apitest.Str(depMakeEnv(e, rid, "prod", nil), "env_id")
	depPatchEnv(e, rid, pid, py.NewOD("prevent_self_review", true))
	depReviewers(e, rid, pid, []any{depActor})
	run := runNew(e, runPush("d-d9", nil), depWorkflow, nil, nil)
	ridRun := ridOf(t, run)
	if can := apitest.Val(depPending(e, ridRun, depActor)[0], "current_user_can_approve"); can != false {
		t.Errorf("发起这次运行的人不能批准严格环境：current_user_can_approve 应是 false，得到 %v", can)
	}
	e.Fail(depDecide(e, ridRun, []any{pid}, "approved", "go", depActor), 403, "deployment_self_review")
	// 拒绝不受这条限制
	raObj(e, depDecide(e, ridRun, []any{pid}, "rejected", "no", depActor))
	if conclusion := apitest.Str(runByID(t, runDetail(e, ridRun, apitest.Admin))["deploy"], "conclusion"); conclusion != "failure" {
		t.Errorf("被拒绝的作业应以失败收尾，得到 %q", conclusion)
	}

	// 没开这条规则时，发起人自己批准是可以的
	depPatchEnv(e, rid, pid, py.NewOD("prevent_self_review", false))
	run = runNew(e, runPush("d-d9b", nil), depWorkflow, nil, nil)
	ridRun = ridOf(t, run)
	if can := apitest.Val(depPending(e, ridRun, depActor)[0], "current_user_can_approve"); can != true {
		t.Errorf("没开这条规则时发起人可以批准：current_user_can_approve 应是 true，得到 %v", can)
	}
	raObj(e, depDecide(e, ridRun, []any{pid}, "approved", "go", depActor))
	if status := apitest.Str(runByID(t, runDetail(e, ridRun, apitest.Admin))["deploy"], "status"); status != "queued" {
		t.Errorf("发起人批准之后作业应排队，得到 %q", status)
	}
}

// ─────────────────────────────────────────────────────────────
// D10 需要人工放行的运行
// ─────────────────────────────────────────────────────────────

// test_d10_a_run_that_needed_approval_gets_no_environment_secrets
func TestD10_ARunThatNeededApprovalGetsNoEnvironmentSecrets(t *testing.T) {
	e := newDepEnv(t)
	rid := depConnect(e)
	pid := apitest.Str(depMakeEnv(e, rid, "prod", nil), "env_id")
	depPutEnvSecret(e, rid, pid, "deploy_key", depValue)
	raObj(e, depCall(e, http.MethodPut, depBase(rid)+"/"+pid+"/variables/region", py.NewOD("value", "cn-north"), ""))
	w := runWorker(e, "w-d10")
	onPR := strings.Replace(depWorkflow, "on: push\n", "on: [push, pull_request]\n", 1)
	run := runNew(e, runPull("d-d10", py.NewOD("fork", true)), onPR, "fork_pull_request", nil)
	if apitest.Str(run, "status") != "action_required" {
		t.Fatalf("fork 的合并请求应建出等放行的 run，得到 %q", apitest.Str(run, "status"))
	}
	approved := raObj(e, raCall(e, http.MethodPost, "/v1/runs/"+ridOf(t, run)+"/approve", depHeaders(e, apitest.Admin), nil))
	job := runByID(t, approved)["deploy"]
	// 没有审查者：保护规则照常通过、作业照常派出；但环境密钥与环境变量一个都不给
	apitest.Want(t, "放行后的作业", py.NewOD("status", apitest.Val(job, "status"), "state", apitest.Val(runDig(t, job, "deployment"), "state")),
		apitest.JSON(t, `{"status": "queued", "state": "passed"}`))
	apitest.Want(t, "放行后任务的 credentials_scope", rsScope(e, apitest.Str(job, "task_id")), []any{})
	c := depClaimOrDie(e, w, "放行后的作业")
	// 失败信息里只报授权的个数：认领应答里有授权令牌
	if len(c.Grants) != 0 {
		t.Errorf("放行后的运行一个环境密钥都不该给，拿到了 %d 个授权", len(c.Grants))
	}
	// 工作流里引用到的变量名照 GitHub 的算法带着、值是空串：环境变量 region 的值没有带进来
	apitest.Want(t, "作业的 vars 上下文", apitest.Val(runDig(t, c.Task, "payload", "job", "context"), "vars"), apitest.JSON(t, `{"REGION": ""}`))
	if n := runCount(e, "credential_grants"); n != 0 {
		t.Errorf("credential_grants 应是 0 行，得到 %d 行", n)
	}
}

// ─────────────────────────────────────────────────────────────
// D11 自动建的环境；等保护规则的运行占着并发组
// ─────────────────────────────────────────────────────────────

// test_d11_a_workflow_may_reference_a_new_environment_and_holds_its_group
func TestD11_AWorkflowMayReferenceANewEnvironmentAndHoldsItsGroup(t *testing.T) {
	e := newDepEnv(t)
	rid := depConnect(e)
	w := runWorker(e, "w-d11")
	first := runNew(e, runPush("d-d11a", nil), depGrouped, nil, nil)
	job := runByID(t, first)["deploy"]
	deployment := runDig(t, job, "deployment")
	pid := apitest.Str(deployment, "env_id")
	// 工作流引用了还不存在的环境：自动建一个，没有规则 → 作业直接派出
	apitest.Want(t, "自动建的环境里的作业", py.NewOD("state", apitest.Val(deployment, "state"), "status", apitest.Val(job, "status")),
		apitest.JSON(t, `{"state": "passed", "status": "queued"}`))
	made := raObj(e, depCall(e, http.MethodGet, depBase(rid)+"/"+pid, nil, ""))
	apitest.Want(t, "自动建出来的环境", runPick(made, "name", "created_by"), apitest.JSON(t, `{"name": "prod", "created_by": "workflow"}`))
	c := depClaimOrDie(e, w, "第一个运行的作业")
	if c.TaskID != apitest.Str(job, "task_id") {
		t.Fatalf("工位应当领到作业 %s，领到的却是 %s", apitest.Str(job, "task_id"), c.TaskID)
	}
	runFinish(e, w, c)

	// 之后给它加必需的审查者：同组的下一个运行过不了规则，从此占着组
	depReviewers(e, rid, pid, []any{depVera})
	third := runNew(e, runPush("d-d11c", nil), depGrouped, nil, nil)
	ridThird := ridOf(t, third)
	if apitest.Str(third, "status") != "waiting" || apitest.Str(runDig(t, runByID(t, third)["deploy"], "deployment"), "state") != "waiting_review" {
		t.Errorf("加了审查者之后同组的下一个运行应在等审查：%s", py.Repr(runPick(third, "status", "jobs")))
	}
	// 等保护规则的运行算已开始：同组的下一个运行排队，等它结束
	fourth := runNew(e, runPush("d-d11d", nil), depGrouped, nil, nil)
	ridFourth := ridOf(t, fourth)
	apitest.Want(t, "同组的下一个运行", py.NewOD("status", apitest.Val(fourth, "status"), "deployment", apitest.Val(runByID(t, fourth)["deploy"], "deployment")),
		apitest.JSON(t, `{"status": "waiting", "deployment": null}`))
	waiting := depListed(e, rid, "waiting")
	wantWaiting := []string{ridThird, ridFourth}
	slices.Sort(waiting)
	slices.Sort(wantWaiting)
	runWantStrings(t, "waiting 的 run", waiting, wantWaiting...)
	if n := depAdmit(e); n != 0 {
		t.Errorf("组里有人在等保护规则：不放人，放行了 %d 个", n)
	}
	if c := w.Claim(); c != nil {
		t.Fatalf("不该有任务可认领，领到了 %s", c.TaskID)
	}

	raObj(e, depDecide(e, ridThird, []any{pid}, "approved", "go", depVera))
	job = runByID(t, runDetail(e, ridThird, apitest.Admin))["deploy"]
	if apitest.Str(job, "status") != "queued" {
		t.Fatalf("审查通过之后作业应排队，得到 %q", apitest.Str(job, "status"))
	}
	c = depClaimOrDie(e, w, "第三个运行的作业")
	if c.TaskID != apitest.Str(job, "task_id") {
		t.Fatalf("工位应当领到作业 %s，领到的却是 %s", apitest.Str(job, "task_id"), c.TaskID)
	}
	runFinish(e, w, c)
	if conclusion := apitest.Str(runDetail(e, ridThird, apitest.Admin), "conclusion"); conclusion != "success" {
		t.Errorf("第三个运行的结论应是 success，得到 %q", conclusion)
	}
	// 组空出来了：下一个运行开始，过规则时也要等审查
	if n := depAdmit(e); n != 1 {
		t.Fatalf("组空出来了应放行 1 个，得到 %d", n)
	}
	started := runDetail(e, ridFourth, apitest.Admin)
	if apitest.Val(started, "started_at") == nil {
		t.Error("排队中的 run 开始之后应记下 started_at")
	}
	if state := apitest.Str(runDig(t, runByID(t, started)["deploy"], "deployment"), "state"); state != "waiting_review" {
		t.Errorf("过规则时也要等审查，得到 %q", state)
	}
	if n := len(depPending(e, ridFourth, depVera)); n != 1 {
		t.Errorf("第四个运行的待审部署应有 1 组，得到 %d 组", n)
	}
}

// ─────────────────────────────────────────────────────────────
// D12 取消
// ─────────────────────────────────────────────────────────────

// test_d12_a_cancelled_run_does_not_wait_for_the_rules
func TestD12_ACancelledRunDoesNotWaitForTheRules(t *testing.T) {
	e := newDepEnv(t)
	rid := depConnect(e)
	depReviewers(e, rid, apitest.Str(depMakeEnv(e, rid, "prod", nil), "env_id"), []any{depVera})
	w := runWorker(e, "w-d12")
	run := runNew(e, runPush("d-d12", nil), depWorkflow, nil, nil)
	ridRun := ridOf(t, run)
	cancelling := raObj(e, raCall(e, http.MethodPost, "/v1/runs/"+ridRun+"/cancel", svcHeaders(e), py.NewOD("reason", "stale")))
	job := runByID(t, cancelling)["deploy"]
	apitest.Want(t, "请求取消之后", py.NewOD("job", apitest.Val(job, "conclusion"), "task_id", apitest.Val(job, "task_id"),
		"status", apitest.Val(cancelling, "status"), "conclusion", apitest.Val(cancelling, "conclusion")),
		apitest.JSON(t, `{"job": "cancelled", "task_id": null, "status": "completed", "conclusion": "cancelled"}`))
	if c := w.Claim(); c != nil {
		t.Fatalf("等保护规则的作业按取消处理，不该有任务可认领，领到了 %s", c.TaskID)
	}
	if waiting := depListed(e, rid, "waiting"); len(waiting) != 0 {
		t.Errorf("waiting 的 run 应当没有，得到 %v", waiting)
	}
	if left := depPending(e, ridRun, apitest.Admin); len(left) != 0 {
		t.Errorf("取消之后没有在等的部署，得到 %d 组", len(left))
	}
}

// ─────────────────────────────────────────────────────────────
// D13 重新运行
// ─────────────────────────────────────────────────────────────

// test_d13_rerunning_goes_through_the_rules_again
func TestD13_RerunningGoesThroughTheRulesAgain(t *testing.T) {
	e := newDepEnv(t)
	rid := depConnect(e)
	pid := apitest.Str(depMakeEnv(e, rid, "prod", nil), "env_id")
	depReviewers(e, rid, pid, []any{depVera})
	w := runWorker(e, "w-d13")
	run := runNew(e, runPush("d-d13", nil), depWorkflow, nil, nil)
	ridRun := ridOf(t, run)
	raObj(e, depDecide(e, ridRun, []any{pid}, "rejected", "no", depVera))
	again := apitest.OD(t, raObj(e, raCall(e, http.MethodPost, "/v1/runs/"+ridRun+"/attempts", depHeaders(e, apitest.Admin),
		py.NewOD("scope", "failed"))), "重新运行的应答")
	again = apitest.OD(t, apitest.Val(again, "run"), "run")
	if attempt := apitest.IntAt(t, again, "run_attempt"); attempt != 2 {
		t.Fatalf("重新运行应是第 2 次尝试，得到 %d", attempt)
	}
	job := runByID(t, again)["deploy"]
	deployment := runDig(t, job, "deployment")
	// 新的尝试重新等审查：上一次的拒绝不带到这一次
	apitest.Want(t, "新的尝试里的作业", py.NewOD("status", apitest.Val(job, "status"), "state", apitest.Val(deployment, "state"), "reviews", apitest.Val(deployment, "reviews")),
		apitest.JSON(t, `{"status": "waiting", "state": "waiting_review", "reviews": []}`))
	if apitest.Str(again, "status") != "waiting" {
		t.Errorf("新的尝试应在等审查，得到 %q", apitest.Str(again, "status"))
	}
	var listed []any
	for _, group := range depPending(e, ridRun, depVera) {
		listed = append(listed, apitest.Val(group, "jobs"))
	}
	apitest.Want(t, "审查者看到的待审部署", listed,
		apitest.JSON(t, `[[{"id": "deploy", "name": "deploy", "state": "waiting_review"}]]`))
	raObj(e, depDecide(e, ridRun, []any{pid}, "approved", "now", depVera))
	c := depClaimOrDie(e, w, "新的尝试的作业")
	if want := apitest.Str(runByID(t, runDetail(e, ridRun, apitest.Admin))["deploy"], "task_id"); c.TaskID != want {
		t.Fatalf("工位应当领到作业 %s，领到的却是 %s", want, c.TaskID)
	}
	runFinish(e, w, c)
	if conclusion := apitest.Str(runDetail(e, ridRun, apitest.Admin), "conclusion"); conclusion != "success" {
		t.Errorf("重新运行之后的结论应是 success，得到 %q", conclusion)
	}
}

// ─────────────────────────────────────────────────────────────
// D14 签发的闸
// ─────────────────────────────────────────────────────────────

// test_d14_environment_secrets_go_only_to_jobs_whose_rules_passed
func TestD14_EnvironmentSecretsGoOnlyToJobsWhoseRulesPassed(t *testing.T) {
	e := newDepEnv(t)
	rid := depConnect(e)
	pid := apitest.Str(depMakeEnv(e, rid, "prod", nil), "env_id")
	label := fmt.Sprintf("env:%s:DEPLOY_KEY", pid)
	depPutEnvSecret(e, rid, pid, "deploy_key", depValue)
	// 不限任务类型的工位：三个任务按提交的先后依次认领
	w := e.RegisterWorker("w-d14", func(r *apitest.RegisterOptions) {
		r.Capabilities = []any{"linux", "shell"}
		r.MaxConcurrent = 3
	})
	run := runNew(e, runPush("d-d14", nil), depWorkflow, nil, nil)
	scheduled := apitest.Str(runByID(t, run)["deploy"], "task_id")
	// ① 别的类型的任务，在授权范围里写了环境密钥的标签
	other, err := pgtest.Run(e.DB, func(tx pgx.Tx) (string, error) {
		id, _, err := e.Svc.Scheduler.SubmitEx(e.Ctx, tx, scheduler.SubmitInput{
			TenantID: apitest.DefaultTenant, Payload: apitest.Wish(nil, nil),
			CapabilitiesRequired: []any{"linux", "shell"}, CredentialsScope: []any{label}, RepoID: &rid,
		})
		return id, err
	})
	e.DB.Must(err)
	// ② 类型是 Actions 作业、仓库也对，但不是构建编排排出的
	payload := runPayload(e, accText(t, e.Scalar("SELECT payload::text FROM tasks WHERE task_id = CAST($1 AS uuid)", scheduled), "任务载荷"))
	by := "someone"
	forged, err := pgtest.Run(e.DB, func(tx pgx.Tx) (string, error) {
		id, _, err := e.Svc.Scheduler.SubmitEx(e.Ctx, tx, scheduler.SubmitInput{
			TenantID: apitest.DefaultTenant, Payload: payload,
			CapabilitiesRequired: []any{"linux", "shell"}, CredentialsScope: []any{label}, RepoID: &rid, CreatedBy: &by,
		})
		return id, err
	})
	e.DB.Must(err)

	got := map[string][]any{}
	for i := 0; i < 3; i++ {
		c := w.Claim()
		if c == nil {
			t.Fatalf("三个任务都在排队，不该认领到空（第 %d 次）", i+1)
		}
		got[c.TaskID] = rsGrantLabels(t, c)
	}
	apitest.Want(t, "三个任务各自拿到的授权", got, map[string][]any{scheduled: {label}, other: {}, forged: {}})
	// 拒绝的原因写在 credential.missing 的载荷里
	for _, pair := range [][2]string{{other, "任务不是 Actions 作业"}, {forged, "任务不是保护规则已通过的环境作业"}} {
		missing := runTaskEvents(e, pair[0], audit.CredentialMissing)
		if len(missing) != 1 {
			t.Fatalf("任务 %s 应恰有 1 条 credential.missing，得到 %d 条", pair[0], len(missing))
		}
		apitest.Want(t, "credential.missing 的原因", apitest.Val(runPayloadOf(t, missing, 0, "credential.missing"), "reason"), pair[1])
	}
	if n := runCount(e, "credential_grants"); n != 1 {
		t.Errorf("credential_grants 应是 1 行，得到 %d 行", n)
	}
	if strings.Contains(rsAuditText(e), depValue) {
		t.Fatal("环境密钥的值不能进审计")
	}
}

// ─────────────────────────────────────────────────────────────
// D15 审查者不一定是仓库申请人
// ─────────────────────────────────────────────────────────────

// depJobIDs：待审分组里各个作业的 id（按顺序）。
func depJobIDs(t *testing.T, group *py.OD) []string {
	t.Helper()
	items := apitest.List(t, group, "jobs")
	out := make([]string, 0, len(items))
	for i, item := range items {
		out = append(out, apitest.Str(apitest.OD(t, item, fmt.Sprintf("jobs[%d]", i)), "id"))
	}
	return out
}

// test_d15_a_reviewer_who_cannot_see_the_repository_still_gets_her_reviews
func TestD15_AReviewerWhoCannotSeeTheRepositoryStillGetsHerReviews(t *testing.T) {
	e := newDepEnv(t)
	rid := depConnect(e)
	mine := apitest.Str(depMakeEnv(e, rid, "prod", nil), "env_id")
	other := apitest.Str(depMakeEnv(e, rid, "staging", nil), "env_id")
	depReviewers(e, rid, mine, []any{depVera})
	depReviewers(e, rid, other, []any{raBob})
	run := runNew(e, runPush("d-d15", nil), depTwo, nil, nil)
	ridRun := ridOf(t, run)
	var envs []string
	for _, job := range runJobs(t, run) {
		envs = append(envs, apitest.Str(runDig(t, job, "deployment"), "env_id"))
	}
	want := []string{mine, other}
	slices.Sort(envs)
	slices.Sort(want)
	runWantStrings(t, "两个作业各写一个环境", envs, want...)

	// 平时看不见这个仓库的审查者：待审的部署里只有自己是审查者的那一个环境
	e.Fail(raCall(e, http.MethodGet, "/v1/runs/"+ridRun+"/jobs", depHeaders(e, depVera), nil), 404, "not_found")
	seen := depPending(e, ridRun, depVera)
	if len(seen) != 1 {
		t.Fatalf("审查者应只看到自己是审查者的那一个环境，得到 %d 组", len(seen))
	}
	runWantStrings(t, "审查者看到的环境", depEnvIDs(seen), mine)
	runWantStrings(t, "这一组里的作业", depJobIDs(t, seen[0]), "ship")
	apitest.Want(t, "审查者能批准、不能绕过", runPick(seen[0], "current_user_can_approve", "can_bypass"),
		apitest.JSON(t, `{"current_user_can_approve": true, "can_bypass": false}`))
	// 仓库申请人本人、管理员照旧看得到全部
	if n := len(depPending(e, ridRun, apitest.Plain)); n != 2 {
		t.Errorf("仓库申请人本人应看到 2 组待审的部署，得到 %d 组", n)
	}
	if n := len(depPending(e, ridRun, apitest.Admin)); n != 2 {
		t.Errorf("管理员应看到 2 组待审的部署，得到 %d 组", n)
	}
	// 谁的审查者都不是的人：这个 run 仍然是不存在的
	e.Fail(raCall(e, http.MethodGet, "/v1/runs/"+ridRun+depReviewPath, depHeaders(e, depTed), nil), 404, "not_found")
	// 点到不是自己审查的环境 → 404（不是 403：那个环境对他来说不在这个 run 里）
	e.Fail(depDecide(e, ridRun, []any{other}, "approved", "go", depVera), 404, "not_found")
	if status := apitest.Str(runByID(t, runDetail(e, ridRun, apitest.Admin))["stage"], "status"); status != "waiting" {
		t.Errorf("没批准成，stage 应还在等，得到 %q", status)
	}
	// 自己审查的环境：批准之后作业派出去
	runWantStrings(t, "批准之前审查者看到的环境", depEnvIDs(depPending(e, ridRun, depVera)), mine)
	left := raObj(e, depDecide(e, ridRun, []any{mine}, "approved", "go", depVera))
	if n := len(raItems(t, left)); n != 0 {
		t.Errorf("他看得到的那一个已经处理完了，还在等的应是 0 组，得到 %d 组", n)
	}
	run = runDetail(e, ridRun, apitest.Admin)
	apitest.Want(t, "批准之后的作业", py.NewOD("ship", apitest.Val(runByID(t, run)["ship"], "status"), "stage", apitest.Val(runByID(t, run)["stage"], "status")),
		apitest.JSON(t, `{"ship": "queued", "stage": "waiting"}`))
	notes := depRunEvents(e, ridRun, cifeature.RunDeploymentReviewed)
	if len(notes) != 1 || apitest.Str(notes[0], "actor") != depVera ||
		!apitest.Eq(apitest.Val(apitest.OptOD(notes[0], "payload"), "environments"), apitest.JSON(t, `["prod"]`)) {
		t.Errorf("run.deployment_reviewed 应是 vera 批准 prod 的一条：%s", py.Repr(notes))
	}
	// 运行的详情对他仍然不可见
	e.Fail(raCall(e, http.MethodGet, "/v1/runs/"+ridRun, depHeaders(e, depVera), nil), 404, "not_found")
	// bob 是另一个环境的审查者：对他来说在等的是 staging
	var names []string
	for _, group := range depPending(e, ridRun, raBob) {
		names = append(names, apitest.Str(apitest.OptOD(group, "environment"), "name"))
	}
	runWantStrings(t, "bob 看到的环境", names, "staging")
}
