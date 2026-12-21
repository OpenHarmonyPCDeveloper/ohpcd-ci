package ciapi_test

import (
	"fmt"
	"github.com/OpenHarmonyPCDeveloper/ohpcd-kernel/control/apitest"
	"github.com/OpenHarmonyPCDeveloper/ohpcd-kernel/control/audit"
	"github.com/OpenHarmonyPCDeveloper/ohpcd-kernel/control/scheduler"
	"github.com/OpenHarmonyPCDeveloper/ohpcd-kernel/pgtest"
	"github.com/OpenHarmonyPCDeveloper/ohpcd-kernel/py"
	pgx "github.com/jackc/pgx/v5"
	"net/http"
	"net/url"
	"strings"
	"testing"
)

// 从内核的 repo_secrets_pgtest_test.go 挪来（归本功能包的测试，经接口层走 HTTP、真库）。

// rsValue：一个像令牌的假值；断言它不出现在任何元数据与审计里。单元测试夹具值，不是凭证。
var rsValue = "ghp_" + strings.Repeat("v", 20)

// rsConnect：申请接入（用途 secrets、租期 30 天）+ 管理员批准；返回仓库编号（Python 的 connect）。
func rsConnect(e *apitest.Env, who, name string) string {
	e.T.Helper()
	return apitest.Str(raConnected(e, who, name, py.NewOD("purpose", "secrets", "term_days", apitest.Num(30))), "repo_id")
}

// rsPut：PUT /v1/repo-access/{repo_id}/secrets/{name}，请求体 {"value": value}。名字在路径里：与 httpx 一样先做
// 百分号编码（带空格的、非 ASCII 的名字），服务端解回来再核规则。
func rsPut(e *apitest.Env, rid, name string, value any, who string) apitest.Resp {
	return raCall(e, http.MethodPut, rsSecretPath(rid)+"/"+url.PathEscape(name), e.UserHeaders(who), py.NewOD("value", value))
}

// rsAuditText：全部审计载荷拼成一串，用来断言「值没有进任何一条审计」。失败信息里不回显它。
func rsAuditText(e *apitest.Env) string {
	e.T.Helper()
	parts := make([]string, 0)
	for _, row := range e.Values("SELECT payload::text FROM audit_events") {
		parts = append(parts, accText(e.T, row[0], "审计载荷"))
	}
	return strings.Join(parts, " ")
}

// rsNewRun：以接入层身份给 ohpcd/secret-demo 建一个 run（工作流引用了两把密钥）；断言它确实建了、原因与期望
// 相同；返回 run。
func rsNewRun(e *apitest.Env, delivery string, reason any, over *py.OD) *py.OD {
	e.T.Helper()
	data := runData(e, runCreate(e, rsEvent(delivery, over), rsWithSecrets, svcHeaders(e), py.NewOD("repo", rsRepo)))
	if apitest.Val(data, "created") != true || !apitest.Eq(apitest.Val(data, "reason"), reason) {
		e.T.Fatalf("run 没有按期望建出来：应为 created=true、reason=%s，得到 %s", py.Repr(reason), py.Repr(data))
	}
	return apitest.OD(e.T, apitest.Val(data, "run"), "run")
}

// rsScope：任务的 credentials_scope（库里是 jsonb 数组；取成文本再解，顺序不变）。
func rsScope(e *apitest.Env, taskID string) []any {
	e.T.Helper()
	text := accText(e.T, e.Scalar("SELECT credentials_scope::text FROM tasks WHERE task_id = CAST($1 AS uuid)", taskID),
		"credentials_scope")
	v, err := py.DecodeJSONTextOrdered(text)
	if err != nil {
		e.T.Fatalf("credentials_scope 不是 JSON：%v", err)
	}
	list, ok := v.([]any)
	if !ok {
		e.T.Fatalf("credentials_scope 不是数组：%s", text)
	}
	return list
}

// rsGrantLabels：认领应答里 grants 各项的 label（按顺序）。
func rsGrantLabels(t *testing.T, c *apitest.Claimed) []any {
	t.Helper()
	out := make([]any, 0, len(c.Grants))
	for i, grant := range c.Grants {
		out = append(out, apitest.Str(apitest.OD(t, grant, fmt.Sprintf("grants[%d]", i)), "label"))
	}
	return out
}

// rsPayloads：一组审计行（runTaskEvents 的形状）的载荷，按顺序。
func rsPayloads(t *testing.T, events []*py.OD, what string) []any {
	t.Helper()
	out := make([]any, 0, len(events))
	for i := range events {
		out = append(out, runPayloadOf(t, events, i, what))
	}
	return out
}

// test_rs8_run_jobs_get_the_secrets_they_reference
func TestRS8_RunJobsGetTheSecretsTheyReference(t *testing.T) {
	e := newRAEnv(t)
	rid := rsConnect(e, apitest.Plain, "ohpcd/secret-demo")
	raObj(e, rsPut(e, rid, "deploy_token", rsValue, apitest.Admin))
	w := runWorker(e, "w-rs8")

	run := rsNewRun(e, "d-rs8", nil, nil)
	if apitest.Str(run, "repo_id") != rid || apitest.Str(run, "status") != "queued" {
		t.Fatalf("run 不对：%s", py.Repr(run))
	}
	job := runJobs(t, run)[0]
	if apitest.Str(job, "status") != "queued" || apitest.Str(job, "task_id") == "" {
		t.Fatalf("作业应排队、有任务：%s", py.Repr(job))
	}
	tid := apitest.Str(job, "task_id")
	// 名字不分大小写：deploy_token 与 DEPLOY_TOKEN 是同一把；仓库里没有的 missing_one 照样列进去
	stored, absent := fmt.Sprintf("repo:%s:DEPLOY_TOKEN", rid), fmt.Sprintf("repo:%s:MISSING_ONE", rid)
	want := []any{stored, absent}
	apitest.Want(t, "任务的 credentials_scope", rsScope(e, tid), want)
	created := runTaskEvents(e, tid, audit.TaskCreated)
	if len(created) != 1 {
		t.Fatalf("task.created 应恰有 1 条，得到 %d 条", len(created))
	}
	apitest.Want(t, "task.created 载荷里的 credentials_scope", apitest.Val(runPayloadOf(t, created, 0, "task.created"), "credentials_scope"), want)

	c := w.Claim()
	if c == nil || c.TaskID != tid {
		// 失败信息里不回显认领应答：里面有授权令牌
		gotTask := "空"
		if c != nil {
			gotTask = c.TaskID
		}
		t.Fatalf("工位应当领到作业 %s，领到的却是 %s", tid, gotTask)
	}
	// 认领时只给仓库里确实有的
	apitest.Want(t, "认领拿到的授权标签", rsGrantLabels(t, c), []any{stored})
	issued := runTaskEvents(e, tid, audit.CredentialIssued)
	if len(issued) != 1 {
		t.Fatalf("credential.issued 应恰有 1 条，得到 %d 条", len(issued))
	}
	apitest.Want(t, "credential.issued 的标签", apitest.Val(runPayloadOf(t, issued, 0, "credential.issued"), "label"), stored)
	// 仓库里没有的那个：不给，记一条 missing（载荷的形状一直是 task_id + label，不带 reason）
	apitest.Want(t, "credential.missing 的载荷", rsPayloads(t, runTaskEvents(e, tid, audit.CredentialMissing), "credential.missing"),
		[]any{py.NewOD("task_id", tid, "label", absent)})
	// 换明文：换到的就是存进去的值；每次换取记一条 credential.used，审计里没有值
	scoped := apitest.Str(apitest.OD(t, c.Grants[0], "grants[0]"), "token")
	resolved := apitest.OD(t, e.OK(e.Send(http.MethodPost, "/v1/credentials/resolve",
		map[string]string{"authorization": "Bearer " + scoped}, nil, ""), 200), "resolve")
	apitest.Want(t, "换明文的应答", resolved, py.NewOD("label", stored, "value", rsValue))
	if used := runTaskEvents(e, tid, audit.CredentialUsed); len(used) != 1 {
		t.Fatalf("credential.used 应恰有 1 条，得到 %d 条", len(used))
	}
	everything := rsAuditText(e)
	if strings.Contains(everything, rsValue) || strings.Contains(everything, "ghp_") {
		t.Fatal("密钥的值不能进审计")
	}
}

// test_rs8b_fork_pull_request_gets_no_secrets_even_after_approval
func TestRS8B_ForkPullRequestGetsNoSecretsEvenAfterApproval(t *testing.T) {
	e := newRAEnv(t)
	rid := rsConnect(e, apitest.Plain, "ohpcd/secret-demo")
	raObj(e, rsPut(e, rid, "deploy_token", rsValue, apitest.Admin))
	w := runWorker(e, "w-rs8b")
	fork := rsNewRun(e, "d-rs8b", "fork_pull_request", py.NewOD("name", "pull_request", "action", "opened",
		"head_ref", "feat/x", "base_ref", "main", "pull_number", apitest.Num(7), "actor", "newbie", "fork", true))
	if apitest.Str(fork, "status") != "action_required" || apitest.Val(runJobs(t, fork)[0], "task_id") != nil {
		t.Fatalf("fork 的合并请求应建出等放行的 run、还没有任务：%s", py.Repr(runPick(fork, "status", "jobs")))
	}
	if c := w.Claim(); c != nil {
		t.Fatalf("等放行的 run 不该派任务，却领到了 %s", c.TaskID)
	}

	approved := raObj(e, raCall(e, http.MethodPost, "/v1/runs/"+apitest.Str(fork, "run_id")+"/approve", e.UserHeaders(apitest.Admin), nil))
	job := runJobs(t, approved)[0]
	if apitest.Str(job, "status") != "queued" || apitest.Str(job, "task_id") == "" {
		t.Fatalf("放行后作业应排队、有任务：%s", py.Repr(job))
	}
	apitest.Want(t, "放行后任务的 credentials_scope", rsScope(e, apitest.Str(job, "task_id")), []any{})
	c := w.Claim()
	if c == nil || c.TaskID != apitest.Str(job, "task_id") || len(c.Grants) != 0 {
		// 失败信息里只报任务号与授权的个数：认领应答里有授权令牌
		gotTask, gotGrants := "空", 0
		if c != nil {
			gotTask, gotGrants = c.TaskID, len(c.Grants)
		}
		t.Fatalf("放行后认领应拿到作业 %s、一个授权都不给，领到的是 %s、%d 个授权", apitest.Str(job, "task_id"), gotTask, gotGrants)
	}
	if n := runCount(e, "credential_grants"); n != 0 {
		t.Fatalf("credential_grants 应是 0 行，得到 %d 行", n)
	}
	if n, ok := apitest.Int(e.Scalar("SELECT count(*) FROM audit_events WHERE event_type IN ('credential.issued', 'credential.missing')")); !ok || n != 0 {
		t.Fatalf("credential.issued / credential.missing 应当一条都没有，得到 %v 条", n)
	}
}

// test_rs9_only_jobs_scheduled_by_a_run_get_repo_secrets
func TestRS9_OnlyJobsScheduledByARunGetRepoSecrets(t *testing.T) {
	e := newRAEnv(t)
	rid := rsConnect(e, apitest.Plain, "ohpcd/secret-demo") // 与 rsNewRun 用的是同一个仓库
	raObj(e, rsPut(e, rid, "deploy_token", rsValue, apitest.Admin))
	run := rsNewRun(e, "d-rs9", nil, nil)
	if apitest.Str(run, "repo_id") != rid {
		t.Fatalf("run 的仓库应是 %s，得到 %s", rid, apitest.Str(run, "repo_id"))
	}
	scheduled := apitest.Str(runJobs(t, run)[0], "task_id")
	label := fmt.Sprintf("repo:%s:DEPLOY_TOKEN", rid)
	// 不限任务类型的工位：三类任务按提交的先后依次认领
	w := e.RegisterWorker("w-rs9", func(r *apitest.RegisterOptions) {
		r.Capabilities = []any{"linux", "shell"}
		r.MaxConcurrent = 3
	})

	// ① 别的类型的任务，在授权范围里写了仓库密钥的标签
	other, err := pgtest.Run(e.DB, func(tx pgx.Tx) (string, error) {
		id, _, err := e.Svc.Scheduler.SubmitEx(e.Ctx, tx, scheduler.SubmitInput{
			TenantID: apitest.DefaultTenant, Payload: apitest.Wish(nil, nil),
			CapabilitiesRequired: []any{"linux", "shell"}, CredentialsScope: []any{label}, RepoID: &rid,
		})
		return id, err
	})
	e.DB.Must(err)
	// ② 类型是 Actions 作业、仓库也对，但不是构建编排排出的（run_jobs 里没有它）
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
	otherMissing := runTaskEvents(e, other, audit.CredentialMissing)
	if len(otherMissing) != 1 {
		t.Fatalf("别的类型的任务应恰有 1 条 credential.missing，得到 %d 条", len(otherMissing))
	}
	if reason := apitest.Str(runPayloadOf(t, otherMissing, 0, "credential.missing"), "reason"); !strings.Contains(reason, "不是 Actions 作业") {
		t.Fatalf("别的类型的任务的 missing 原因不对：%q", reason)
	}
	forgedMissing := runTaskEvents(e, forged, audit.CredentialMissing)
	if len(forgedMissing) != 1 {
		t.Fatalf("伪造的任务应恰有 1 条 credential.missing，得到 %d 条", len(forgedMissing))
	}
	if reason := apitest.Str(runPayloadOf(t, forgedMissing, 0, "credential.missing"), "reason"); !strings.Contains(reason, "构建编排") {
		t.Fatalf("伪造的任务的 missing 原因不对：%q", reason)
	}
	// 换明文只认发出去的授权
	if n := runCount(e, "credential_grants"); n != 1 {
		t.Fatalf("credential_grants 应是 1 行，得到 %d 行", n)
	}
	if strings.Contains(rsAuditText(e), rsValue) {
		t.Fatal("密钥的值不能进审计")
	}
}
