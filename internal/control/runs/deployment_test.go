package runs

// 环境的保护规则在调度里怎么起作用（原实现的单元测试）——纯逻辑，不连库：闸门
// （deploymentGate）的放行 / 等待 / 失败、推进时闸门接在放行之后、待审部署的分组与批准 / 拒绝 / 绕过。
// 连库的整体表现（真表、真事务、真审计）在 deployment_pgtest_test.go。库与环境服务都换成记参数的替身。

import (
	"context"
	"encoding/json"
	"errors"
	"maps"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"

	"github.com/OpenHarmonyPCDeveloper/ohpcd-ci/internal/control/cifeature"
	"github.com/OpenHarmonyPCDeveloper/ohpcd-ci/internal/control/environments"
	"github.com/OpenHarmonyPCDeveloper/ohpcd-kernel/control"
	"github.com/OpenHarmonyPCDeveloper/ohpcd-kernel/control/audit"
	"github.com/OpenHarmonyPCDeveloper/ohpcd-kernel/control/domain"
	"github.com/OpenHarmonyPCDeveloper/ohpcd-kernel/py"
)

const (
	depEnv    = "11111111-1111-4111-8111-111111111111"
	depOther  = "22222222-2222-4222-8222-222222222222"
	depTenant = "33333333-3333-4333-8333-333333333333"
	depRepo   = "44444444-4444-4444-8444-444444444444"
	depRun    = "55555555-5555-4555-8555-555555555555"
	depJob    = "66666666-6666-4666-8666-666666666666"
)

// depNow：闸门里的「现在」（定住不取当前时间，计时器的比较才稳定）。
var depNow = time.Date(2026, 12, 8, 12, 0, 0, 0, time.UTC)

var depGithub = newDict("ref", "refs/heads/main")

const depDeployText = `
on: push
jobs:
  deploy:
    runs-on: ubuntu-latest
    environment: prod
    steps:
      - run: echo "${{ secrets.DEPLOY_KEY }} ${{ vars.REGION }}"
`

func depUUID(id string) control.UUID {
	parsed, err := control.ParseUUID(id)
	if err != nil {
		panic(err)
	}
	return parsed
}

// compileDeploy：Python 的 compile_deploy。
func compileDeploy(t *testing.T, extra, environment string) *Job {
	t.Helper()
	text := strings.Replace(depDeployText, "    environment: prod\n", "    environment: "+environment+"\n"+extra, 1)
	return compileText(t, text).Jobs[0]
}

// depEnvRow：Python 的 environment_row()。
func depEnvRow() *environments.Row {
	return &environments.Row{EnvID: depUUID(depEnv), Name: "prod", AdminBypass: true, BranchPolicy: "none"}
}

// depRunRow：Python 的 run_row()——够 run_dict 用的 run 行（持久化状态 queued、还没有任何作业被派出去）。
func depRunRow() *runRow {
	now := depNow
	return &runRow{
		runID: depUUID(depRun), tenantID: depUUID(depTenant), repoID: depUUID(depRepo),
		repoFullName: py.Strp("ohpcd/demo"), runNumber: 7, runAttempt: 1, provider: "atomgit",
		deliveryID: "d-1", eventName: "push",
		event: py.NewOD("name", "push", "delivery_id", "d-1", "ref", "refs/heads/main", "actor", "octocat",
			"head_sha", strings.Repeat("a", 40)),
		workflowPath: ".github/workflows/ci.yml", workflowName: py.Strp("ci"),
		headSHA: strings.Repeat("a", 40), headRef: "refs/heads/main",
		displayTitle: py.Strp("feat: hello"), status: "queued", createdBy: "service:ingress",
		createdAt: &now, updatedAt: &now, concurrencyQueue: "single",
	}
}

// depJobRow：Python 的 job_row()——deploy 作业、在等规则（waiting）。
func depJobRow(t *testing.T, spec *Job) *jobRow {
	t.Helper()
	return &jobRow{
		jobID: depUUID(depJob), key: "deploy", name: "deploy", spec: cancelSpecJSON(t, spec), needs: []any{},
		status: "waiting", attempt: 1, outputs: py.NewOD(),
	}
}

// depWaiting：Python 的 waiting()——作业行上「第一次到闸门」之后记下的进展；成对的参数覆盖同名键。
func depWaiting(over ...any) *py.OD {
	out := py.NewOD("environment", "prod", "env_id", depEnv, "state", "waiting_review",
		"since", isoText(depNow), "reviews", []any{})
	for i := 0; i+1 < len(over); i += 2 {
		out.Set(over[i].(string), over[i+1])
	}
	return out
}

// depPendingJob：Python 的 pending_job()——一个在等保护规则的作业行。
func depPendingJob(key, envID, state, status string) *jobRow {
	return &jobRow{
		key: key, name: key + " (prod)", status: status, position: 0,
		deployment: depWaiting("env_id", envID, "state", state),
	}
}

func depText(p *string) string {
	if p == nil {
		return "<nil>"
	}
	return *p
}

func depState(job *jobRow) string { return odText(odOf(job.deployment), "state") }

// ─────────────────────────────────────────────────────────────
// 替身
// ─────────────────────────────────────────────────────────────

// depRecorder：够用的假事务（Python 的 Recorder）：闸门只执行写回语句，不看结果。记下每条语句与参数。
type depCall struct {
	sql  string
	args []any
}

type depRecorder struct {
	pgx.Tx
	calls []depCall
}

func (tx *depRecorder) Exec(_ context.Context, sql string, args ...any) (pgconn.CommandTag, error) {
	tx.calls = append(tx.calls, depCall{sql: sql, args: args})
	return pgconn.NewCommandTag("UPDATE 1"), nil
}

// count：Python 的 Recorder.statements(fragment) 的条数。
func (tx *depRecorder) count(fragment string) int {
	n := 0
	for _, call := range tx.calls {
		if strings.Contains(call.sql, fragment) {
			n++
		}
	}
	return n
}

// depAsked：闸门按环境名找环境时问到的 (租户, 仓库, 名字)。
type depAsked struct {
	tenantID, repoID control.UUID
	name             string
}

// depEnvs：Python 的 Envs——environments.service 里闸门用到的几个读函数的替身。
type depEnvs struct {
	row       *environments.Row
	reviewers []string
	rules     []*py.OD
	resolved  []depAsked
}

func (e *depEnvs) install(svc *Service) {
	svc.hookEnvResolve = func(_ context.Context, _ pgx.Tx, tenantID, repoID control.UUID, name string) (*environments.Row, error) {
		e.resolved = append(e.resolved, depAsked{tenantID, repoID, name})
		return e.row, nil
	}
	svc.hookEnvByID = func(_ context.Context, _ pgx.Tx, envID string) (*environments.Row, error) {
		if e.row != nil && e.row.EnvID.String() == envID {
			return e.row, nil
		}
		return nil, nil
	}
	svc.hookEnvReviewers = func(context.Context, pgx.Tx, control.UUID) ([]string, error) { return e.reviewers, nil }
	svc.hookEnvBranchRules = func(context.Context, pgx.Tx, control.UUID) ([]*py.OD, error) { return e.rules, nil }
}

// depGate：Python 的 gate()——装好替身，对一个作业行跑一遍闸门（tune 另外调整 Service）。
func depGate(t *testing.T, envs *depEnvs, session *depRecorder, run *runRow, job *jobRow, github *Dict, tune func(*Service)) (bool, *environments.Row, *string) {
	t.Helper()
	svc := &Service{Now: func() time.Time { return depNow }}
	envs.install(svc)
	if tune != nil {
		tune(svc)
	}
	spec, err := job.jobSpec()
	if err != nil {
		t.Fatalf("作业规格：%v", err)
	}
	ok, environment, reason, err := svc.deploymentGate(context.Background(), session, run, job, spec, github, NewDict(), NewDict(), nil)
	if err != nil {
		t.Fatalf("闸门：%v", err)
	}
	return ok, environment, reason
}

// ─────────────────────────────────────────────────────────────
// 闸门：放行、等待、失败
// ─────────────────────────────────────────────────────────────

// Python：TestDeploymentGate::test_an_environment_without_rules_lets_the_job_through
func TestDeploymentGateAnEnvironmentWithoutRulesLetsTheJobThrough(t *testing.T) {
	envs := &depEnvs{row: depEnvRow()}
	session := &depRecorder{}
	job := depJobRow(t, compileDeploy(t, "", "prod"))
	ok, environment, reason := depGate(t, envs, session, depRunRow(), job, depGithub, nil)
	if !ok || environment != envs.row || reason != nil {
		t.Errorf("得到 (%v, 环境 %v, %s)，应为放行并带上这个环境", ok, environment != nil, depText(reason))
	}
	if want := []depAsked{{depUUID(depTenant), depUUID(depRepo), "prod"}}; !slices.Equal(envs.resolved, want) {
		t.Errorf("应按环境名找一次（没有就自动建一个）：%+v", envs.resolved)
	}
	if state := depState(job); state != "passed" {
		t.Errorf("进展的状态是 %q，应为 passed", state)
	}
	if got := odText(odOf(job.deployment), "environment"); got != "prod" {
		t.Errorf("进展上的环境名是 %q", got)
	}
	if got := odList(odOf(job.deployment), "reviews"); len(got) != 0 {
		t.Errorf("没有审查记录，得到 %v", got)
	}
	if n := session.count("UPDATE run_jobs SET deployment"); n != 1 {
		t.Errorf("写回进展的语句有 %d 条，应为 1", n)
	}
	// run 从这一刻算开始（它从此占着自己的并发组）
	if n := session.count("UPDATE runs SET started_at"); n != 1 {
		t.Errorf("记 run 开始的语句有 %d 条，应为 1", n)
	}
}

// Python：TestDeploymentGate::test_a_run_that_already_started_is_not_touched
func TestDeploymentGateARunThatAlreadyStartedIsNotTouched(t *testing.T) {
	started := depNow.Add(-5 * time.Minute)
	run := depRunRow()
	run.startedAt = &started
	envs := &depEnvs{row: depEnvRow()}
	session := &depRecorder{}
	depGate(t, envs, session, run, depJobRow(t, compileDeploy(t, "", "prod")), depGithub, nil)
	if n := session.count("UPDATE runs SET started_at"); n != 0 {
		t.Errorf("已经开始的 run 不该再写开始时间，写了 %d 次", n)
	}
}

// Python：TestDeploymentGate::test_required_reviewers_hold_the_job_until_one_of_them_approves
func TestDeploymentGateRequiredReviewersHoldTheJobUntilOneOfThemApproves(t *testing.T) {
	envs := &depEnvs{row: depEnvRow(), reviewers: []string{"alice", "bob"}}
	run := depRunRow()
	job := depJobRow(t, compileDeploy(t, "", "prod"))
	ok, environment, reason := depGate(t, envs, &depRecorder{}, run, job, depGithub, nil)
	if ok || environment != nil || reason != nil {
		t.Errorf("没人批准时应是「还在等」，得到 (%v, %v, %s)", ok, environment != nil, depText(reason))
	}
	if state := depState(job); state != "waiting_review" {
		t.Errorf("进展的状态是 %q", state)
	}
	// 其中一个审查者批准之后放行
	approved := depWaiting("reviews", []any{
		py.NewOD("user", "bob", "state", "approved", "comment", "go", "at", "2026-12-08T00:00:00Z"),
	})
	job.deployment = approved
	ok, environment, reason = depGate(t, envs, &depRecorder{}, run, job, depGithub, nil)
	if !ok || environment == nil || reason != nil || depState(job) != "passed" {
		t.Errorf("一个必需的审查者批准后应放行，得到 (%v, %v, %s)，进展 %s", ok, environment != nil, depText(reason), depState(job))
	}
}

// Python：TestDeploymentGate::test_waiting_without_a_change_writes_nothing
func TestDeploymentGateWaitingWithoutAChangeWritesNothing(t *testing.T) {
	envs := &depEnvs{row: depEnvRow(), reviewers: []string{"alice"}}
	run := depRunRow()
	job := depJobRow(t, compileDeploy(t, "", "prod"))
	depGate(t, envs, &depRecorder{}, run, job, depGithub, nil)
	session := &depRecorder{}
	ok, environment, reason := depGate(t, envs, session, run, job, depGithub, nil)
	if ok || environment != nil || reason != nil || depState(job) != "waiting_review" {
		t.Errorf("应是「还在等审查」，得到 (%v, %v, %s)，进展 %s", ok, environment != nil, depText(reason), depState(job))
	}
	if len(session.calls) != 0 {
		t.Errorf("进展没变就不写库（周期巡检每一轮都会经过这里），写了 %d 条", len(session.calls))
	}
}

// Python：TestDeploymentGate::test_removing_the_last_reviewer_releases_the_job
func TestDeploymentGateRemovingTheLastReviewerReleasesTheJob(t *testing.T) {
	// 等待期间规则改了以改后的为准：审查者都被撤掉，作业不用再等审查
	envs := &depEnvs{row: depEnvRow()}
	run := depRunRow()
	job := depJobRow(t, compileDeploy(t, "", "prod"))
	job.deployment = depWaiting()
	ok, _, reason := depGate(t, envs, &depRecorder{}, run, job, depGithub, nil)
	if !ok || reason != nil || depState(job) != "passed" {
		t.Errorf("审查者都撤掉之后应放行，得到 (%v, %s)，进展 %s", ok, depText(reason), depState(job))
	}
}

// Python：TestDeploymentGate::test_the_wait_timer_starts_when_the_rules_are_satisfied
func TestDeploymentGateTheWaitTimerStartsWhenTheRulesAreSatisfied(t *testing.T) {
	five := int64(5)
	row := depEnvRow()
	row.WaitTimerMin = &five
	envs := &depEnvs{row: row}
	run := depRunRow()
	job := depJobRow(t, compileDeploy(t, "", "prod"))
	ok, environment, reason := depGate(t, envs, &depRecorder{}, run, job, depGithub, nil)
	if ok || environment != nil || reason != nil || depState(job) != "waiting_timer" {
		t.Errorf("应是在等计时器，得到 (%v, %v, %s)，进展 %s", ok, environment != nil, depText(reason), depState(job))
	}
	startedAt := deploymentTime(odOf(job.deployment).Vals["timer_started_at"])
	if startedAt == nil || startedAt.After(depNow) {
		t.Errorf("计时器应从现在开始计，得到 %v", startedAt)
	}
	// 还没到时间：继续等，不写库
	state := odClone(odOf(job.deployment))
	session := &depRecorder{}
	job.deployment = state
	ok, environment, reason = depGate(t, envs, session, run, job, depGithub, nil)
	if ok || environment != nil || reason != nil || len(session.calls) != 0 {
		t.Errorf("还没到时间应继续等且不写库，得到 (%v, %v, %s)，写了 %d 条", ok, environment != nil, depText(reason), len(session.calls))
	}
	// 到了时间：通过；开始计的时刻原样留着
	due := withKey(state, "timer_started_at", isoText(depNow.Add(-6*time.Minute)))
	job.deployment = due
	ok, environment, reason = depGate(t, envs, &depRecorder{}, run, job, depGithub, nil)
	if !ok || environment == nil || reason != nil || depState(job) != "passed" {
		t.Errorf("到了时间应通过，得到 (%v, %v, %s)，进展 %s", ok, environment != nil, depText(reason), depState(job))
	}
	if got := odText(odOf(job.deployment), "timer_started_at"); got != odText(due, "timer_started_at") {
		t.Errorf("timer_started_at 是 %q，应为 %q", got, odText(due, "timer_started_at"))
	}
}

// Python：TestDeploymentGate::test_the_timer_waits_for_the_review_first
func TestDeploymentGateTheTimerWaitsForTheReviewFirst(t *testing.T) {
	// 有审查者时，计时器从审查通过之后才开始计（GitHub 没写明，本平台这样定）
	five := int64(5)
	row := depEnvRow()
	row.WaitTimerMin = &five
	envs := &depEnvs{row: row, reviewers: []string{"alice"}}
	job := depJobRow(t, compileDeploy(t, "", "prod"))
	depGate(t, envs, &depRecorder{}, depRunRow(), job, depGithub, nil)
	if state := depState(job); state != "waiting_review" {
		t.Errorf("进展的状态是 %q，应为 waiting_review", state)
	}
	if _, has := odOf(job.deployment).Get("timer_started_at"); has {
		t.Error("审查通过之前不该开始计计时器")
	}
}

// Python：TestDeploymentGate::test_a_rejected_review_fails_the_job_with_the_reason
func TestDeploymentGateARejectedReviewFailsTheJobWithTheReason(t *testing.T) {
	state := depWaiting("state", "rejected", "reviews", []any{
		py.NewOD("user", "bob", "state", "approved", "comment", "go", "at", "x"),
		py.NewOD("user", "alice", "state", "rejected", "comment", "还没准备好", "at", "y"),
	})
	envs := &depEnvs{row: depEnvRow()}
	job := depJobRow(t, compileDeploy(t, "", "prod"))
	job.deployment = state
	ok, _, reason := depGate(t, envs, &depRecorder{}, depRunRow(), job, depGithub, nil)
	if ok || reason == nil {
		t.Fatalf("被拒绝的部署应判失败，得到 (%v, %v)", ok, reason)
	}
	if text := *reason; !strings.Contains(text, "alice") || !strings.Contains(text, "还没准备好") {
		t.Errorf("原因里应有是谁、为什么：%q", text)
	}
}

// Python：TestDeploymentGate::test_waiting_more_than_30_days_fails_the_job
func TestDeploymentGateWaitingMoreThan30DaysFailsTheJob(t *testing.T) {
	envs := &depEnvs{row: depEnvRow(), reviewers: []string{"alice"}}
	run := depRunRow()
	job := depJobRow(t, compileDeploy(t, "", "prod"))
	job.deployment = depWaiting("since", isoText(depNow.Add(-(30*24*time.Hour + time.Minute))))
	ok, environment, reason := depGate(t, envs, &depRecorder{}, run, job, depGithub, nil)
	if ok || environment != nil || reason == nil || !strings.Contains(*reason, "30 天") {
		t.Errorf("等了 30 天零 1 分钟应判失败并写明 30 天，得到 (%v, %v, %s)", ok, environment != nil, depText(reason))
	}
	// 差一分钟不到 30 天：还在等
	job.deployment = depWaiting("since", isoText(depNow.Add(-(30*24*time.Hour - time.Minute))))
	ok, environment, reason = depGate(t, envs, &depRecorder{}, run, job, depGithub, nil)
	if ok || environment != nil || reason != nil {
		t.Errorf("等了 29 天 23 小时 59 分钟应还在等，得到 (%v, %v, %s)", ok, environment != nil, depText(reason))
	}
}

// Python：TestDeploymentGate::test_selected_branches_and_tags_must_match_the_run_ref
func TestDeploymentGateSelectedBranchesAndTagsMustMatchTheRunRef(t *testing.T) {
	rules := []*py.OD{py.NewOD("rule_id", "r", "ref_type", "branch", "pattern", "releases/*")}
	row := depEnvRow()
	row.BranchPolicy = "selected"
	envs := &depEnvs{row: row, rules: rules}
	job := depJobRow(t, compileDeploy(t, "", "prod"))
	ok, _, reason := depGate(t, envs, &depRecorder{}, depRunRow(), job, depGithub, nil)
	if ok || reason == nil {
		t.Fatalf("main 不在选定的分支里应判失败，得到 (%v, %v)", ok, reason)
	}
	if text := *reason; strings.Contains(text, "releases") || !strings.Contains(text, "refs/heads/main") {
		t.Errorf("原因应写这次的 ref、不写规则：%q", text)
	}
	// 规则的写法同 GitHub：* 不跨 /，releases/1.0/hotfix 不算
	for ref, want := range map[string]bool{"refs/heads/releases/1.0": true, "refs/heads/releases/1.0/hotfix": false} {
		ok, _, reason = depGate(t, envs, &depRecorder{}, depRunRow(), depJobRow(t, compileDeploy(t, "", "prod")), newDict("ref", ref), nil)
		if ok != want || (ok && reason != nil) || (!ok && reason == nil) {
			t.Errorf("ref 为 %s 时放行与否是 %v（%s），应为 %v", ref, ok, depText(reason), want)
		}
	}
	// 规则是「不限制」时写了规则也不看
	plain := &depEnvs{row: depEnvRow(), rules: rules}
	if ok, _, reason = depGate(t, plain, &depRecorder{}, depRunRow(), depJobRow(t, compileDeploy(t, "", "prod")), depGithub, nil); !ok || reason != nil {
		t.Errorf("不限制分支时应放行，得到 (%v, %s)", ok, depText(reason))
	}
}

// Python：TestDeploymentGate::test_a_deleted_environment_fails_the_job
func TestDeploymentGateADeletedEnvironmentFailsTheJob(t *testing.T) {
	envs := &depEnvs{}
	job := depJobRow(t, compileDeploy(t, "", "prod"))
	job.deployment = depWaiting()
	ok, _, reason := depGate(t, envs, &depRecorder{}, depRunRow(), job, depGithub, nil)
	if ok || reason == nil || !strings.Contains(*reason, "已被删除") {
		t.Errorf("环境被删除应判失败并写明，得到 (%v, %s)", ok, depText(reason))
	}
	if len(envs.resolved) != 0 {
		t.Errorf("已经在等的环境不按名字再找一遍：%+v", envs.resolved)
	}
}

// Python：TestDeploymentGate::test_an_admin_bypass_skips_reviewers_and_the_timer
func TestDeploymentGateAnAdminBypassSkipsReviewersAndTheTimer(t *testing.T) {
	thirty := int64(30)
	row := depEnvRow()
	row.WaitTimerMin = &thirty
	envs := &depEnvs{row: row, reviewers: []string{"alice"}}
	job := depJobRow(t, compileDeploy(t, "", "prod"))
	job.deployment = depWaiting("bypass", py.NewOD("user", "root", "comment", "紧急修复", "at", "x"))
	ok, environment, reason := depGate(t, envs, &depRecorder{}, depRunRow(), job, depGithub, nil)
	if !ok || environment == nil || reason != nil || depState(job) != "passed" {
		t.Errorf("管理员绕过后应直接放行，得到 (%v, %v, %s)，进展 %s", ok, environment != nil, depText(reason), depState(job))
	}
	if got := odText(odOf(odOf(job.deployment).Vals["bypass"]), "user"); got != "root" {
		t.Errorf("绕过的人是 %q，应为 root", got)
	}
}

// Python：TestDeploymentGate::test_the_environment_name_may_be_an_expression
func TestDeploymentGateTheEnvironmentNameMayBeAnExpression(t *testing.T) {
	row := depEnvRow()
	row.Name = "refs/heads/main"
	envs := &depEnvs{row: row}
	job := depJobRow(t, compileDeploy(t, "", "${{ github.ref }}"))
	depGate(t, envs, &depRecorder{}, depRunRow(), job, depGithub, nil)
	if want := []depAsked{{depUUID(depTenant), depUUID(depRepo), "refs/heads/main"}}; !slices.Equal(envs.resolved, want) {
		t.Errorf("环境名是表达式时按求出来的值找：%+v", envs.resolved)
	}
}

// Python：TestDeploymentGate::test_a_name_that_cannot_be_evaluated_fails_the_job
func TestDeploymentGateANameThatCannotBeEvaluatedFailsTheJob(t *testing.T) {
	envs := &depEnvs{row: depEnvRow()}
	job := depJobRow(t, compileDeploy(t, "", "prod"))
	refuse := func(*Job, *Dict, *Dict, *Dict, *Dict) (string, error) {
		return "", &WorkflowError{Msg: "jobs.deploy.environment.name 求不出来：没有这个上下文"}
	}
	ok, _, reason := depGate(t, envs, &depRecorder{}, depRunRow(), job, depGithub, func(svc *Service) { svc.hookEnvironmentName = refuse })
	if ok || reason == nil || !strings.Contains(*reason, "求不出来") {
		t.Errorf("环境名求不出来应判失败并写明原因，得到 (%v, %s)", ok, depText(reason))
	}
	if len(envs.resolved) != 0 || job.deployment != nil {
		t.Errorf("不该去找环境、也不该记进展：找过 %+v，进展 %v", envs.resolved, job.deployment)
	}
}

// Python：TestDeploymentGate::test_an_empty_name_is_refused
func TestDeploymentGateAnEmptyNameIsRefused(t *testing.T) {
	envs := &depEnvs{row: depEnvRow()}
	job := depJobRow(t, compileDeploy(t, "", "prod"))
	blank := func(*Job, *Dict, *Dict, *Dict, *Dict) (string, error) { return "", nil }
	ok, _, reason := depGate(t, envs, &depRecorder{}, depRunRow(), job, depGithub, func(svc *Service) { svc.hookEnvironmentName = blank })
	if ok || reason == nil || !strings.Contains(*reason, "environment.name") {
		t.Errorf("环境名为空应判失败并写明 environment.name，得到 (%v, %s)", ok, depText(reason))
	}
	if len(envs.resolved) != 0 {
		t.Errorf("环境名为空不该去找环境：%+v", envs.resolved)
	}
}

// ─────────────────────────────────────────────────────────────
// 这次运行的 ref（分支规则拿去比对的）
// ─────────────────────────────────────────────────────────────

// Python：TestDeploymentRef::test_the_event_ref_comes_first
func TestDeploymentRefTheEventRefComesFirst(t *testing.T) {
	run := &runRow{eventName: "push", headRef: "refs/heads/x", event: py.NewOD()}
	if got := deploymentRef(run, newDict("ref", "refs/heads/main")); got != "refs/heads/main" {
		t.Errorf("得到 %q，应为事件里的 ref", got)
	}
}

// Python：TestDeploymentRef::test_a_pull_request_run_uses_its_merge_ref
func TestDeploymentRefAPullRequestRunUsesItsMergeRef(t *testing.T) {
	run := &runRow{eventName: "pull_request", headRef: "feat", event: py.NewOD("pull_number", json.Number("7"))}
	if got := deploymentRef(run, NewDict()); got != "refs/pull/7/merge" {
		t.Errorf("得到 %q，应为 refs/pull/7/merge", got)
	}
}

// Python：TestDeploymentRef::test_falls_back_to_the_head_branch_then_to_nothing
func TestDeploymentRefFallsBackToTheHeadBranchThenToNothing(t *testing.T) {
	run := &runRow{eventName: "pull_request", headRef: "feat", event: py.NewOD()}
	if got := deploymentRef(run, NewDict()); got != "refs/heads/feat" {
		t.Errorf("没有合并 ref 时应退回头分支的完整 ref，得到 %q", got)
	}
	if got := deploymentRef(&runRow{eventName: "push"}, NewDict()); got != "" {
		t.Errorf("什么都没有时应是空串，得到 %q", got)
	}
}

// ─────────────────────────────────────────────────────────────
// 推进：闸门接在放行之后
// ─────────────────────────────────────────────────────────────

type depScheduled struct {
	job         *jobRow
	environment *environments.Row
	// repoVariables：_advance 读到的仓库变量，原样交给 _schedule（Python 测试看的是 scheduled.keywords）
	repoVariables map[string]string
}

// depAdvance：Python 的 TestAdvanceWithEnvironment.arrange——推进一轮，记下派给了 _schedule 的作业；
// 返回推进后的 run（started_at 等是这一轮过后的值）。这个仓库没有变量。
func depAdvance(t *testing.T, envs *depEnvs, run *runRow, job *jobRow) ([]depScheduled, *runRow) {
	t.Helper()
	return depAdvanceWith(t, envs, run, job, nil)
}

// depAdvanceWith：同 depAdvance，另外给出这个仓库的变量（Python 的 arrange(repo_variables=…)；nil = 没有）。
func depAdvanceWith(t *testing.T, envs *depEnvs, run *runRow, job *jobRow,
	repoVariables map[string]string) ([]depScheduled, *runRow) {
	t.Helper()
	var scheduled []depScheduled
	given := repoVariables
	if given == nil {
		given = map[string]string{}
	}
	svc := &Service{
		Now:           func() time.Time { return depNow },
		hookRecordRun: func(context.Context, pgx.Tx, string, audit.Entry) (*audit.Event, error) { return nil, nil },
		// 仓库变量：_advance 放行作业前读一次；这里不连库，由测试给
		hookRepoVariables: func(context.Context, pgx.Tx, string) (map[string]string, error) { return given, nil },
	}
	svc.hookSchedule = func(_ context.Context, _ pgx.Tx, _ *runRow, j *jobRow, _ *Job, _ *Dict, _ *Dict, _ *Dict, _ *Dict,
		environment *environments.Row, _ *string, variables map[string]string) error {
		scheduled = append(scheduled, depScheduled{job: j, environment: environment, repoVariables: variables})
		return nil
	}
	envs.install(svc)
	out, err := svc.advance(context.Background(), &depRecorder{}, run, []*jobRow{job})
	if err != nil {
		t.Fatalf("_advance：%v", err)
	}
	return scheduled, out
}

func depConclusion(job *jobRow) string { return depText(job.conclusion) }

// Python：TestAdvanceWithEnvironment::test_repository_variables_are_handed_to_the_scheduler
func TestAdvanceWithEnvironmentRepositoryVariablesAreHandedToTheScheduler(t *testing.T) {
	vars := map[string]string{"APP": "from-repo", "ONLY_REPO": "r"}
	// Python 那边另外把环境变量换成 {"APP": "from-env"}：_advance 不读环境变量（合并与优先级都在 _schedule 里做，
	// 见 TestScheduleVariables…），这里用不上
	job := depJobRow(t, compileDeploy(t, "", "prod"))
	scheduled, _ := depAdvanceWith(t, &depEnvs{row: depEnvRow()}, depRunRow(), job, vars)
	// 仓库变量原样交给 _schedule：与环境变量合并、同名的环境变量优先，都在那边做
	if len(scheduled) != 1 {
		t.Fatalf("应派出 deploy 一个作业：%d 个", len(scheduled))
	}
	if got := scheduled[0].repoVariables; !maps.Equal(got, vars) {
		t.Errorf("交给 _schedule 的仓库变量是 %v，应为 %v", got, vars)
	}
	// 状态由 _schedule 改，这里被桩掉了
	if job.status != "waiting" {
		t.Errorf("作业的状态是 %s，_schedule 被桩掉时应仍是 waiting", job.status)
	}
}

// Python：TestAdvanceWithEnvironment::test_a_job_waiting_for_review_stays_waiting
func TestAdvanceWithEnvironmentAJobWaitingForReviewStaysWaiting(t *testing.T) {
	job := depJobRow(t, compileDeploy(t, "", "prod"))
	scheduled, run := depAdvance(t, &depEnvs{row: depEnvRow(), reviewers: []string{"alice"}}, depRunRow(), job)
	if len(scheduled) != 0 {
		t.Errorf("在等审查的作业不该派出去，派了 %d 个", len(scheduled))
	}
	if job.status != "waiting" || depState(job) != "waiting_review" {
		t.Errorf("作业是 (%s, %s)，应为 waiting / waiting_review", job.status, depState(job))
	}
	// 开始等保护规则的 run 占着自己的并发组
	if run.startedAt == nil {
		t.Error("有作业在等保护规则的 run 应已记为开始")
	}
}

// Python：TestAdvanceWithEnvironment::test_once_the_rules_pass_the_job_is_scheduled_with_the_environment
func TestAdvanceWithEnvironmentOnceTheRulesPassTheJobIsScheduledWithTheEnvironment(t *testing.T) {
	row := depEnvRow()
	job := depJobRow(t, compileDeploy(t, "", "prod"))
	job.deployment = depWaiting("reviews", []any{
		py.NewOD("user", "alice", "state", "approved", "comment", "go", "at", "x"),
	})
	scheduled, _ := depAdvance(t, &depEnvs{row: row, reviewers: []string{"alice"}}, depRunRow(), job)
	if len(scheduled) != 1 || scheduled[0].job.key != "deploy" {
		t.Fatalf("应派出 deploy 一个作业：%d 个", len(scheduled))
	}
	if scheduled[0].environment != row {
		t.Errorf("环境应交给 _schedule 取密钥与变量，得到 %v", scheduled[0].environment)
	}
	// 状态由 _schedule 改，这里被桩掉了
	if job.status != "waiting" {
		t.Errorf("作业的状态是 %s，_schedule 被桩掉时应仍是 waiting", job.status)
	}
}

// Python：TestAdvanceWithEnvironment::test_a_rejected_deployment_fails_the_job
func TestAdvanceWithEnvironmentARejectedDeploymentFailsTheJob(t *testing.T) {
	job := depJobRow(t, compileDeploy(t, "", "prod"))
	job.deployment = depWaiting("state", "rejected")
	scheduled, _ := depAdvance(t, &depEnvs{row: depEnvRow()}, depRunRow(), job)
	if len(scheduled) != 0 {
		t.Errorf("被拒绝的部署不该派出去，派了 %d 个", len(scheduled))
	}
	if job.status != "completed" || depConclusion(job) != "failure" {
		t.Errorf("作业是 (%s, %s)，应为 completed / failure", job.status, depConclusion(job))
	}
	if job.errText == nil || !strings.Contains(*job.errText, "拒绝") {
		t.Errorf("原因里应写明被拒绝：%s", depText(job.errText))
	}
}

// Python：TestAdvanceWithEnvironment::test_a_job_outside_the_selected_branches_fails
func TestAdvanceWithEnvironmentAJobOutsideTheSelectedBranchesFails(t *testing.T) {
	row := depEnvRow()
	row.BranchPolicy = "selected"
	job := depJobRow(t, compileDeploy(t, "", "prod"))
	scheduled, _ := depAdvance(t, &depEnvs{row: row}, depRunRow(), job)
	if len(scheduled) != 0 {
		t.Errorf("不在选定分支里的部署不该派出去，派了 %d 个", len(scheduled))
	}
	if depConclusion(job) != "failure" || job.errText == nil || !strings.Contains(*job.errText, "选定的分支与标签") {
		t.Errorf("结论是 %s，原因 %s；应为 failure 并写明选定的分支与标签", depConclusion(job), depText(job.errText))
	}
}

// Python：TestAdvanceWithEnvironment::test_a_cancelled_run_does_not_wait_for_the_rules
func TestAdvanceWithEnvironmentACancelledRunDoesNotWaitForTheRules(t *testing.T) {
	// run 被请求取消：等保护规则的作业按取消处理（同 GitHub），不去等审查
	job := depJobRow(t, compileDeploy(t, "    if: ${{ always() }}\n", "prod"))
	run := depRunRow()
	now := depNow
	run.cancelRequestedAt = &now
	scheduled, _ := depAdvance(t, &depEnvs{row: depEnvRow(), reviewers: []string{"alice"}}, run, job)
	if len(scheduled) != 0 {
		t.Errorf("被取消的 run 不该派出去，派了 %d 个", len(scheduled))
	}
	if depConclusion(job) != "cancelled" || job.deployment != nil {
		t.Errorf("结论是 %s，进展 %v；应为 cancelled 且没有进展", depConclusion(job), job.deployment)
	}
}

// Python：TestAdvanceWithEnvironment::test_a_job_blocked_by_its_if_never_reaches_the_rules
func TestAdvanceWithEnvironmentAJobBlockedByItsIfNeverReachesTheRules(t *testing.T) {
	job := depJobRow(t, compileDeploy(t, "    if: 'false'\n", "prod"))
	scheduled, _ := depAdvance(t, &depEnvs{row: depEnvRow()}, depRunRow(), job)
	if len(scheduled) != 0 {
		t.Errorf("if 不放行的作业不该派出去，派了 %d 个", len(scheduled))
	}
	if depConclusion(job) != "skipped" || job.deployment != nil {
		t.Errorf("结论是 %s，进展 %v；应为 skipped 且没有进展", depConclusion(job), job.deployment)
	}
}

// Python：TestAdvanceWithEnvironment::test_the_run_reads_as_waiting_while_a_job_waits
func TestAdvanceWithEnvironmentTheRunReadsAsWaitingWhileAJobWaits(t *testing.T) {
	started := depNow
	run := depRunRow()
	run.startedAt = &started
	status := func(jobs []any) string {
		got, _ := runDict(run, jobs, nil).Get("status")
		return py.Str(got)
	}
	job := py.NewOD("status", "waiting", "key", "deploy",
		"deployment", py.NewOD("state", "waiting_review", "environment", "prod"))
	if got := status([]any{job}); got != "waiting" {
		t.Errorf("有作业在等保护规则时 run 的状态是 %q，应为 waiting", got)
	}
	passed := py.NewOD("status", "in_progress", "key", "deploy", "deployment", py.NewOD("state", "passed"))
	if got := status([]any{passed}); got != "in_progress" {
		t.Errorf("作业在跑时 run 的状态是 %q，应为 in_progress", got)
	}
	done := py.NewOD("status", "completed", "key", "deploy", "deployment", nil)
	if got := status([]any{done}); got != "queued" {
		t.Errorf("作业都结束了、run 还没收尾时状态是 %q，应为 queued", got)
	}
	if got := status(nil); got != "queued" {
		t.Errorf("不给作业明细时只看并发组，状态是 %q，应为 queued", got)
	}
}

// ─────────────────────────────────────────────────────────────
// 待审的部署：分组、能不能批准、批准 / 拒绝 / 绕过
// ─────────────────────────────────────────────────────────────

// odJSON：按写出来的 JSON 比（键序保留）。
func odJSON(t *testing.T, v any) string {
	t.Helper()
	text, err := jsonText(v)
	if err != nil {
		t.Fatalf("序列化：%v", err)
	}
	return text
}

// wantDomainErr：断言 err 是 HTTP 状态相符的 domain.Error，返回它（调用处再看 code）。
func wantDomainErr(t *testing.T, err error, status int) *domain.Error {
	t.Helper()
	var de *domain.Error
	if !errors.As(err, &de) || de.Status != status {
		t.Fatalf("想要 HTTP %d 的 domain.Error，得到 %v", status, err)
	}
	return de
}

func wantCode(t *testing.T, err error, status int, code string) {
	t.Helper()
	if de := wantDomainErr(t, err, status); de.Code != code {
		t.Errorf("code 是 %q，应为 %q", de.Code, code)
	}
}

func jobKeysOf(jobs []*jobRow) []string {
	out := make([]string, 0, len(jobs))
	for _, job := range jobs {
		out = append(out, job.key)
	}
	return out
}

// Python：TestPendingDeployments::test_jobs_are_grouped_by_environment
func TestPendingDeploymentsJobsAreGroupedByEnvironment(t *testing.T) {
	plain := depPendingJob("plain", depEnv, "waiting_review", "waiting")
	plain.deployment = nil
	groups := pendingGroups([]*jobRow{
		depPendingJob("deploy", depEnv, "waiting_review", "waiting"),
		depPendingJob("migrate", depEnv, "waiting_timer", "waiting"),
		depPendingJob("other", depOther, "waiting_review", "waiting"),
		depPendingJob("gone", depEnv, "waiting_review", "completed"),
		plain,
	})
	if len(groups.keys) != 2 || !groups.has(depEnv) || !groups.has(depOther) {
		t.Errorf("分组是 %v，应只有两个环境", groups.keys)
	}
	if got := jobKeysOf(groups.members[depEnv]); !slices.Equal(got, []string{"deploy", "migrate"}) {
		t.Errorf("prod 这一组是 %v，应只有还在等的 deploy 与 migrate", got)
	}
}

// Python：TestPendingDeployments::test_who_can_approve
func TestPendingDeploymentsWhoCanApprove(t *testing.T) {
	row := depEnvRow()
	if !canApprove(row, []string{"alice"}, "Alice", "octocat") {
		t.Error("必需的审查者能批准（用户名不分大小写）")
	}
	if canApprove(row, []string{"alice"}, "bob", "octocat") {
		t.Error("不是审查者的人不能批准")
	}
	strict := depEnvRow()
	strict.PreventSelfReview = true
	if canApprove(strict, []string{"octocat"}, "octocat", "octocat") {
		t.Error("开了「禁止批准自己触发的构建」时发起人不能批准")
	}
	if !canApprove(row, []string{"octocat"}, "octocat", "octocat") {
		t.Error("没开「禁止批准自己触发的构建」时发起人可以批准")
	}
}

// Python：TestPendingDeployments::test_the_group_dict_matches_the_github_shape
func TestPendingDeploymentsTheGroupDictMatchesTheGithubShape(t *testing.T) {
	migrate := depPendingJob("migrate", depEnv, "waiting_timer", "waiting")
	migrate.deployment = depWaiting("state", "waiting_timer", "timer_started_at", "2026-12-08T01:00:00Z",
		"reviews", []any{py.NewOD("user", "alice", "state", "approved", "comment", "go", "at", "t")})
	members := []*jobRow{depPendingJob("deploy", depEnv, "waiting_review", "waiting"), migrate}
	five := int64(5)
	row := depEnvRow()
	row.WaitTimerMin = &five
	alice := "alice"
	out := deploymentGroupDict(row, []string{"alice"}, members, &alice, false, "octocat")
	if got := odJSON(t, out.Vals["environment"]); got != odJSON(t, py.NewOD("id", depEnv, "name", "prod")) {
		t.Errorf("environment 是 %s", got)
	}
	if got := odText(out, "state"); got != "waiting_review" {
		t.Errorf("组里还有作业在等审查，state 是 %q", got)
	}
	if got := out.Vals["wait_timer"]; got != any(five) {
		t.Errorf("wait_timer 是 %v，应为 5", got)
	}
	if got := out.Vals["wait_timer_started_at"]; got != any("2026-12-08T01:00:00Z") {
		t.Errorf("wait_timer_started_at 是 %v", got)
	}
	if out.Vals["current_user_can_approve"] != true || out.Vals["can_bypass"] != false {
		t.Errorf("current_user_can_approve / can_bypass 是 %v / %v，应为 true / false",
			out.Vals["current_user_can_approve"], out.Vals["can_bypass"])
	}
	if got, want := odJSON(t, out.Vals["reviewers"]),
		odJSON(t, []any{py.NewOD("type", "User", "reviewer", py.NewOD("username", "alice"))}); got != want {
		t.Errorf("reviewers 是 %s", got)
	}
	want := odJSON(t, []any{py.NewOD("user", "alice", "state", "approved", "comment", "go", "at", "t")})
	if got := odJSON(t, out.Vals["reviews"]); got != want {
		t.Errorf("reviews 是 %s", got)
	}
	var states []string
	for _, item := range odList(out, "jobs") {
		states = append(states, odText(odOf(item), "state"))
	}
	if !slices.Equal(states, []string{"waiting_review", "waiting_timer"}) {
		t.Errorf("各作业的状态是 %v", states)
	}
	// 管理员：能绕过；不是审查者就不能批准；环境没设计时器时 wait_timer 是 null
	root := "root"
	admin := deploymentGroupDict(depEnvRow(), nil, members, &root, true, "")
	if admin.Vals["can_bypass"] != true || admin.Vals["current_user_can_approve"] != false {
		t.Errorf("管理员的 can_bypass / current_user_can_approve 是 %v / %v",
			admin.Vals["can_bypass"], admin.Vals["current_user_can_approve"])
	}
	if got := admin.Vals["wait_timer"]; got != nil {
		t.Errorf("wait_timer 是 %v，应为 null", got)
	}
}

// Python：TestPendingDeployments::test_which_environments_were_asked_for
func TestPendingDeploymentsWhichEnvironmentsWereAskedFor(t *testing.T) {
	groups := newJobGroups()
	groups.add(depEnv, depPendingJob("deploy", depEnv, "waiting_review", "waiting"))
	if got, err := wantedEnvironments([]string{depEnv, depEnv}, groups); err != nil || !slices.Equal(got, []string{depEnv}) {
		t.Errorf("点到的环境去重、保序：得到 %v（%v）", got, err)
	}
	if _, err := wantedEnvironments(nil, groups); err == nil {
		t.Error("一个环境都没点应报 Validation")
	} else {
		wantCode(t, err, 422, "deployment_environments")
	}
	// （Python 另有一条「不是列表」的用例：Go 这边参数类型就是字符串列表，由接口层解码时把关。）
	if _, err := wantedEnvironments([]string{depOther}, groups); err == nil {
		t.Error("点到不在这个 run 里的环境应报 NotFound")
	} else {
		wantCode(t, err, 404, domain.CodeNotFound)
	}
}

// ─────────────────────────────────────────────────────────────
// 谁取得到有作业在等保护规则的 run：可见范围照旧，必需的审查者是唯一的例外
// ─────────────────────────────────────────────────────────────

// depPendingRunSetup：两个作业分别等两个环境；visible 为假时仓库对
// 平时看不见它的登录用户不可见。
type depPendingRunSetup struct {
	svc    *Service
	jobs   []*jobRow
	locked []string
}

func depPendingRunArrange(t *testing.T, visible bool) *depPendingRunSetup {
	t.Helper()
	me := &depPendingRunSetup{}
	me.jobs = []*jobRow{
		depPendingJob("deploy", depEnv, "waiting_review", "waiting"),
		depPendingJob("ship", depOther, "waiting_review", "waiting"),
	}
	envUUIDValue, otherUUIDValue := depUUID(depEnv), depUUID(depOther)
	me.svc = &Service{
		hookPendingRunRow: func(_ context.Context, _ pgx.Tx, _ control.UUID, lock bool) (*runRow, error) {
			if lock {
				me.locked = append(me.locked, "run")
			}
			return depRunRow(), nil
		},
		hookPendingJobRows: func(_ context.Context, _ pgx.Tx, _ control.UUID, lock bool) ([]*jobRow, error) {
			if lock {
				me.locked = append(me.locked, "jobs")
			}
			return slices.Clone(me.jobs), nil
		},
		hookRequireVisible: func(_ context.Context, _ pgx.Tx, _ *string, _ *string, missing string) error {
			if !visible {
				return domain.NotFound(missing)
			}
			return nil
		},
		hookEnvReviewers: func(_ context.Context, _ pgx.Tx, envID control.UUID) ([]string, error) {
			if envID == envUUIDValue {
				return []string{"alice"}, nil
			}
			return []string{"bob"}, nil
		},
		hookEnvByID: func(_ context.Context, _ pgx.Tx, envID string) (*environments.Row, error) {
			row := depEnvRow()
			if envID != depEnv {
				row.EnvID, row.Name = otherUUIDValue, "ship"
			}
			return row, nil
		},
	}
	return me
}

// Python：TestPendingRun::test_whoever_can_see_the_run_is_not_restricted
func TestPendingRunWhoeverCanSeeTheRunIsNotRestricted(t *testing.T) {
	me := depPendingRunArrange(t, true)
	octocat, root := "octocat", "root"
	for _, who := range [][2]*string{{&octocat, &octocat}, {nil, &root}, {nil, nil}} {
		run, jobs, allowed, err := me.svc.pendingRun(context.Background(), nil, depRun, who[0], who[1], false)
		if err != nil {
			t.Fatalf("_pending_run：%v", err)
		}
		if run.runID != depUUID(depRun) || allowed != nil {
			t.Errorf("看得见这个 run 的人应不受限：run %v，allowed %v", run.runID, allowed)
		}
		if got := jobKeysOf(jobs); !slices.Equal(got, []string{"deploy", "ship"}) {
			t.Errorf("作业是 %v", got)
		}
	}
}

// Python：TestPendingRun::test_a_required_reviewer_gets_her_own_environments_only
func TestPendingRunARequiredReviewerGetsHerOwnEnvironmentsOnly(t *testing.T) {
	me := depPendingRunArrange(t, false)
	alice := "Alice"
	run, _, allowed, err := me.svc.pendingRun(context.Background(), nil, depRun, &alice, &alice, false)
	if err != nil {
		t.Fatalf("_pending_run：%v", err)
	}
	if run.runID != depUUID(depRun) || len(allowed) != 1 || !allowed[depEnv] {
		t.Errorf("审查者应只拿到自己是审查者的环境（用户名不分大小写）：run %v，allowed %v", run.runID, allowed)
	}
}

// Python：TestPendingRun::test_anyone_else_gets_nothing
func TestPendingRunAnyoneElseGetsNothing(t *testing.T) {
	me := depPendingRunArrange(t, false)
	mallory := "mallory"
	if _, _, allowed, err := me.svc.pendingRun(context.Background(), nil, depRun, &mallory, &mallory, false); err != nil || allowed == nil || len(allowed) != 0 {
		t.Errorf("不是任何在等环境的审查者的人应得到空集：allowed %v（%v）", allowed, err)
	}
	// 请求里没有用户名就没有「审查者」这回事：照旧 404
	if _, _, _, err := me.svc.pendingRun(context.Background(), nil, depRun, &mallory, nil, false); err == nil {
		t.Error("没有用户名时应是 404")
	} else {
		wantCode(t, err, 404, domain.CodeNotFound)
	}
}

// Python：TestPendingRun::test_locking_takes_the_run_row_before_the_job_rows
func TestPendingRunLockingTakesTheRunRowBeforeTheJobRows(t *testing.T) {
	me := depPendingRunArrange(t, false)
	alice := "alice"
	if _, _, _, err := me.svc.pendingRun(context.Background(), nil, depRun, &alice, &alice, true); err != nil {
		t.Fatalf("_pending_run（lock）：%v", err)
	}
	if !slices.Equal(me.locked, []string{"run", "jobs"}) {
		t.Errorf("加锁的先后是 %v，应为先 run 行、后作业行", me.locked)
	}
}

// Python：TestPendingRun::test_pending_deployments_list_only_the_reviewers_environments
func TestPendingRunPendingDeploymentsListOnlyTheReviewersEnvironments(t *testing.T) {
	me := depPendingRunArrange(t, false)
	alice, Alice := "alice", "Alice"
	out, err := me.svc.PendingDeployments(context.Background(), nil, depRun, &alice, &Alice)
	if err != nil {
		t.Fatalf("pending_deployments：%v", err)
	}
	var names []string
	for _, group := range out {
		names = append(names, odText(odOf(group.Vals["environment"]), "name"))
	}
	if !slices.Equal(names, []string{"prod"}) {
		t.Fatalf("列出的是 %v，应只有她是审查者的 prod", names)
	}
	if out[0].Vals["current_user_can_approve"] != true || out[0].Vals["can_bypass"] != false {
		t.Errorf("current_user_can_approve / can_bypass 是 %v / %v，应为 true / false",
			out[0].Vals["current_user_can_approve"], out[0].Vals["can_bypass"])
	}
	mallory := "mallory"
	if _, err := me.svc.PendingDeployments(context.Background(), nil, depRun, &mallory, &mallory); err == nil {
		t.Error("不是审查者的人应得到 404")
	} else {
		wantCode(t, err, 404, domain.CodeNotFound)
	}
}

// Python：TestPendingRun::test_a_missing_run_is_not_found_for_everyone
func TestPendingRunAMissingRunIsNotFoundForEveryone(t *testing.T) {
	me := depPendingRunArrange(t, true)
	me.svc.hookPendingRunRow = func(context.Context, pgx.Tx, control.UUID, bool) (*runRow, error) { return nil, nil }
	alice := "alice"
	if _, _, _, err := me.svc.pendingRun(context.Background(), nil, depRun, &alice, &alice, false); err == nil {
		t.Error("run 不存在应是 404")
	} else {
		wantCode(t, err, 404, domain.CodeNotFound)
	}
	if _, _, _, err := me.svc.pendingRun(context.Background(), nil, depRun, nil, nil, true); err == nil {
		t.Error("run 不存在（加锁取）应是 404")
	} else {
		wantCode(t, err, 404, domain.CodeNotFound)
	}
}

// ─────────────────────────────────────────────────────────────
// 审查 / 绕过在等的部署
// ─────────────────────────────────────────────────────────────

// depReview：Python 的 TestReviewPendingDeployments / TestBypassPendingDeployments 的替身——记下写库、审计、
// 推进；取 run 行、取作业行、列出待审部署都换成桩。
type depReview struct {
	svc      *Service
	session  *depRecorder
	audited  []audit.Entry
	advanced int
}

func newDepReview(row *environments.Row, reviewers []string, jobs []*jobRow, allowed map[string]bool) *depReview {
	me := &depReview{session: &depRecorder{}}
	me.svc = &Service{
		Now: func() time.Time { return depNow },
		hookLockPendingRun: func(context.Context, pgx.Tx, string, *string, *string) (*runRow, []*jobRow, map[string]bool, error) {
			return depRunRow(), slices.Clone(jobs), allowed, nil
		},
		hookRecordRun: func(_ context.Context, _ pgx.Tx, _ string, e audit.Entry) (*audit.Event, error) {
			me.audited = append(me.audited, e)
			return nil, nil
		},
		hookAdvance: func(context.Context, pgx.Tx, *runRow, []*jobRow) (*runRow, error) {
			me.advanced++
			return depRunRow(), nil
		},
		hookPendingJobRows: func(context.Context, pgx.Tx, control.UUID, bool) ([]*jobRow, error) {
			return slices.Clone(jobs), nil
		},
		hookPendingList: func(context.Context, pgx.Tx, *runRow, []*jobRow, *string, *string, map[string]bool) ([]*py.OD, error) {
			return []*py.OD{}, nil
		},
	}
	(&depEnvs{row: row, reviewers: reviewers}).install(me.svc)
	return me
}

// decide：Python 的 decide()——默认批准 prod、评论 go、操作人 alice。
func (me *depReview) decide(state, comment, user string, ids []string) ([]*py.OD, error) {
	if len(ids) == 0 {
		ids = []string{depEnv}
	}
	return me.svc.ReviewPendingDeployments(context.Background(), me.session, depRun, ids, state, comment, nil, user)
}

func reviewCount(job *jobRow) int { return len(odList(odOf(job.deployment), "reviews")) }

// Python：TestReviewPendingDeployments::test_an_approval_is_recorded_on_every_waiting_job_of_the_environment
func TestReviewPendingDeploymentsAnApprovalIsRecordedOnEveryWaitingJobOfTheEnvironment(t *testing.T) {
	jobs := []*jobRow{depPendingJob("deploy", depEnv, "waiting_review", "waiting"),
		depPendingJob("migrate", depEnv, "waiting_review", "waiting")}
	me := newDepReview(depEnvRow(), []string{"alice"}, jobs, nil)
	if _, err := me.decide("approved", "go", "alice", nil); err != nil {
		t.Fatalf("review_pending_deployments：%v", err)
	}
	for _, job := range jobs {
		reviews := odList(odOf(job.deployment), "reviews")
		if len(reviews) == 0 {
			t.Fatalf("%s 没有记下审查", job.key)
		}
		review := odOf(reviews[len(reviews)-1])
		if got, want := odJSON(t, review),
			odJSON(t, py.NewOD("user", "alice", "state", "approved", "comment", "go", "at", review.Vals["at"])); got != want {
			t.Errorf("%s 的审查记录是 %s", job.key, got)
		}
		// 是等计时器还是直接过，由闸门判
		if state := depState(job); state != "waiting_review" {
			t.Errorf("%s 的进展是 %q，应为 waiting_review", job.key, state)
		}
	}
	if n := len(me.session.calls); n != 2 {
		t.Errorf("写库 %d 条，应为 2 条（每个作业一条）", n)
	}
	if len(me.audited) == 0 {
		t.Fatal("没有记审计")
	}
	if me.audited[0].Type != cifeature.RunDeploymentReviewed || me.audited[0].Actor != "alice" {
		t.Errorf("审计是 %s / %q", me.audited[0].Type, me.audited[0].Actor)
	}
	if got, want := odJSON(t, me.audited[0].Payload),
		odJSON(t, py.NewOD("environments", []any{"prod"}, "state", "approved", "comment", "go")); got != want {
		t.Errorf("审计载荷是 %s", got)
	}
	if me.advanced != 1 {
		t.Errorf("批准之后应马上推进一次，推进了 %d 次", me.advanced)
	}
}

// Python：TestReviewPendingDeployments::test_a_rejection_is_recorded_and_the_job_will_fail
func TestReviewPendingDeploymentsARejectionIsRecordedAndTheJobWillFail(t *testing.T) {
	jobs := []*jobRow{depPendingJob("deploy", depEnv, "waiting_review", "waiting")}
	me := newDepReview(depEnvRow(), []string{"alice"}, jobs, nil)
	if _, err := me.decide("rejected", "还没准备好", "alice", nil); err != nil {
		t.Fatalf("review_pending_deployments：%v", err)
	}
	reviews := odList(odOf(jobs[0].deployment), "reviews")
	if depState(jobs[0]) != "rejected" || len(reviews) == 0 ||
		odText(odOf(reviews[len(reviews)-1]), "state") != "rejected" {
		t.Errorf("进展是 %s，审查记录 %v", depState(jobs[0]), reviews)
	}
}

// Python：TestReviewPendingDeployments::test_jobs_already_approved_keep_waiting_for_their_timer
func TestReviewPendingDeploymentsJobsAlreadyApprovedKeepWaitingForTheirTimer(t *testing.T) {
	// 同一个环境里先到的作业已经批准、在等计时器：再点批准只动还在等审查的
	waitingReview := depPendingJob("deploy", depEnv, "waiting_review", "waiting")
	onTimer := depPendingJob("migrate", depEnv, "waiting_timer", "waiting")
	me := newDepReview(depEnvRow(), []string{"alice"}, []*jobRow{waitingReview, onTimer}, nil)
	if _, err := me.decide("approved", "go", "alice", nil); err != nil {
		t.Fatalf("review_pending_deployments：%v", err)
	}
	if reviewCount(onTimer) != 0 || reviewCount(waitingReview) != 1 {
		t.Errorf("在等计时器的作业有 %d 条审查记录（应为 0），在等审查的作业有 %d 条（应为 1）",
			reviewCount(onTimer), reviewCount(waitingReview))
	}
}

// Python：TestReviewPendingDeployments::test_only_a_required_reviewer_can_decide
func TestReviewPendingDeploymentsOnlyARequiredReviewerCanDecide(t *testing.T) {
	me := newDepReview(depEnvRow(), []string{"alice"},
		[]*jobRow{depPendingJob("d", depEnv, "waiting_review", "waiting")}, nil)
	if _, err := me.decide("approved", "go", "mallory", nil); err == nil {
		t.Fatal("不是审查者的人应被拒绝")
	} else {
		wantCode(t, err, 403, "deployment_not_reviewer")
	}
	if len(me.session.calls) != 0 || len(me.audited) != 0 {
		t.Errorf("被拒绝的请求不该写库、不该记审计：写了 %d 条，记了 %d 条", len(me.session.calls), len(me.audited))
	}
}

// Python：TestReviewPendingDeployments::test_the_person_who_started_the_run_cannot_approve_a_strict_environment
func TestReviewPendingDeploymentsThePersonWhoStartedTheRunCannotApproveAStrictEnvironment(t *testing.T) {
	strict := depEnvRow()
	strict.PreventSelfReview = true
	me := newDepReview(strict, []string{"octocat"},
		[]*jobRow{depPendingJob("d", depEnv, "waiting_review", "waiting")}, nil)
	if _, err := me.decide("approved", "go", "octocat", nil); err == nil {
		t.Fatal("发起这次运行的人批准严格环境应被拒绝")
	} else {
		wantCode(t, err, 403, "deployment_self_review")
	}
	// 拒绝不受这条限制
	if _, err := me.decide("rejected", "no", "octocat", nil); err != nil {
		t.Errorf("发起人可以拒绝：%v", err)
	}
}

// Python：TestReviewPendingDeployments::test_bad_requests
func TestReviewPendingDeploymentsBadRequests(t *testing.T) {
	me := newDepReview(depEnvRow(), []string{"alice"},
		[]*jobRow{depPendingJob("d", depEnv, "waiting_review", "waiting")}, nil)
	if _, err := me.decide("maybe", "go", "alice", nil); err == nil {
		t.Error("state 不是 approved / rejected 应报 Validation")
	} else {
		wantCode(t, err, 422, "deployment_state")
	}
	if _, err := me.decide("approved", "  ", "alice", nil); err == nil {
		t.Error("空评论应报 Validation")
	} else {
		wantCode(t, err, 422, "deployment_comment")
	}
	if _, err := me.decide("approved", "go", "alice", []string{depOther}); err == nil {
		t.Error("点到不在这个 run 里的环境应是 404")
	} else {
		wantCode(t, err, 404, domain.CodeNotFound)
	}
}

// Python：TestReviewPendingDeployments::test_a_reviewer_who_cannot_see_the_repository_decides_her_own_environments
func TestReviewPendingDeploymentsAReviewerWhoCannotSeeTheRepositoryDecidesHerOwnEnvironments(t *testing.T) {
	jobs := []*jobRow{depPendingJob("deploy", depEnv, "waiting_review", "waiting"),
		depPendingJob("ship", depOther, "waiting_review", "waiting")}
	me := newDepReview(depEnvRow(), []string{"alice"}, jobs, map[string]bool{depEnv: true})
	if _, err := me.decide("approved", "go", "alice", []string{depOther}); err == nil {
		t.Error("点到自己不是审查者的环境，与点到不在这个 run 里的环境一样是 404")
	} else {
		wantCode(t, err, 404, domain.CodeNotFound)
	}
	if _, err := me.decide("approved", "go", "alice", nil); err != nil {
		t.Fatalf("review_pending_deployments：%v", err)
	}
	if reviewCount(jobs[0]) != 1 || reviewCount(jobs[1]) != 0 {
		t.Errorf("审查记录：deploy %d 条（应为 1），ship %d 条（应为 0）", reviewCount(jobs[0]), reviewCount(jobs[1]))
	}
}

// Python：TestReviewPendingDeployments::test_a_reviewer_with_nothing_left_gets_an_empty_list_not_not_found
func TestReviewPendingDeploymentsAReviewerWithNothingLeftGetsAnEmptyListNotFound(t *testing.T) {
	// 审查者处理完自己那几个环境之后，待审部署的查询对他回到 404；处理的返回值不能跟着 404
	// （否则整个批准都被回滚），要给空数组。
	me := newDepReview(depEnvRow(), []string{"alice"},
		[]*jobRow{depPendingJob("deploy", depEnv, "waiting_review", "waiting")}, map[string]bool{depEnv: true})
	me.svc.hookPendingDeployments = func(context.Context, pgx.Tx, string, *string, *string) ([]*py.OD, error) {
		t.Error("处理的返回值不该再走 pending_deployments")
		return nil, nil
	}
	out, err := me.decide("approved", "go", "alice", nil)
	if err != nil {
		t.Fatalf("review_pending_deployments：%v", err)
	}
	if len(out) != 0 {
		t.Errorf("返回值是 %d 个分组，应为空数组", len(out))
	}
	if me.advanced != 1 || len(me.audited) != 1 {
		t.Errorf("推进 %d 次、记审计 %d 条，应为 1 次、1 条", me.advanced, len(me.audited))
	}
}

// Python：TestReviewPendingDeployments::test_a_deleted_environment_is_reported
func TestReviewPendingDeploymentsADeletedEnvironmentIsReported(t *testing.T) {
	me := newDepReview(nil, []string{"alice"}, []*jobRow{depPendingJob("d", depEnv, "waiting_review", "waiting")}, nil)
	if _, err := me.decide("approved", "go", "alice", nil); err == nil {
		t.Error("环境已被删除应报 Conflict")
	} else {
		wantCode(t, err, 409, "environment_deleted")
	}
}

// Python：TestBypassPendingDeployments::test_an_admin_can_force_the_waiting_jobs_through
func TestBypassPendingDeploymentsAnAdminCanForceTheWaitingJobsThrough(t *testing.T) {
	jobs := []*jobRow{depPendingJob("deploy", depEnv, "waiting_review", "waiting"),
		depPendingJob("migrate", depEnv, "waiting_review", "waiting")}
	me := &depReview{session: &depRecorder{}}
	me.svc = &Service{
		Now: func() time.Time { return depNow },
		hookLockPendingRun: func(_ context.Context, _ pgx.Tx, _ string, viewer, _ *string) (*runRow, []*jobRow, map[string]bool, error) {
			if viewer != nil {
				t.Error("绕过不看可见范围：能走到这里的只有管理员")
			}
			return depRunRow(), slices.Clone(jobs), nil, nil
		},
		hookRecordRun: func(_ context.Context, _ pgx.Tx, _ string, e audit.Entry) (*audit.Event, error) {
			me.audited = append(me.audited, e)
			return nil, nil
		},
		hookAdvance: func(context.Context, pgx.Tx, *runRow, []*jobRow) (*runRow, error) {
			me.advanced++
			return depRunRow(), nil
		},
	}
	me.svc.hookPendingDeployments = func(_ context.Context, _ pgx.Tx, _ string, _ *string, user *string) ([]*py.OD, error) {
		if user == nil || *user != "root" {
			t.Errorf("处理之后应以操作人 %v 的身份列出还在等的部署", user)
		}
		return []*py.OD{}, nil
	}
	(&depEnvs{row: depEnvRow()}).install(me.svc)
	if _, err := me.svc.BypassPendingDeployments(context.Background(), me.session, depRun,
		[]string{depEnv}, "紧急修复", "root"); err != nil {
		t.Fatalf("bypass_pending_deployments：%v", err)
	}
	for _, job := range jobs {
		if depState(job) != "passed" {
			t.Errorf("%s 的进展是 %s，应为 passed", job.key, depState(job))
		}
		if got := odText(odOf(odOf(job.deployment).Vals["bypass"]), "comment"); got != "紧急修复" {
			t.Errorf("%s 记下的绕过评论是 %q", job.key, got)
		}
	}
	if len(me.audited) == 0 {
		t.Fatal("没有记审计")
	}
	if me.audited[0].Type != cifeature.RunDeploymentBypassed || me.audited[0].Actor != "root" {
		t.Errorf("审计是 %s / %q", me.audited[0].Type, me.audited[0].Actor)
	}
	if me.advanced != 1 || len(me.session.calls) != 2 {
		t.Errorf("推进 %d 次、写库 %d 条，应为 1 次、2 条", me.advanced, len(me.session.calls))
	}
}

// Python：TestBypassPendingDeployments::test_an_environment_may_forbid_bypass
func TestBypassPendingDeploymentsAnEnvironmentMayForbidBypass(t *testing.T) {
	me := &depReview{}
	me.svc = &Service{
		hookLockPendingRun: func(context.Context, pgx.Tx, string, *string, *string) (*runRow, []*jobRow, map[string]bool, error) {
			return depRunRow(), []*jobRow{depPendingJob("deploy", depEnv, "waiting_review", "waiting")}, nil, nil
		},
	}
	row := depEnvRow()
	row.AdminBypass = false
	(&depEnvs{row: row}).install(me.svc)
	if _, err := me.svc.BypassPendingDeployments(context.Background(), nil, depRun,
		[]string{depEnv}, "go", "root"); err == nil {
		t.Error("环境不允许绕过时应被拒绝")
	} else {
		wantCode(t, err, 403, "deployment_bypass_disabled")
	}
}
