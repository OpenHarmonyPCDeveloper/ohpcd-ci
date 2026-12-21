package runs

// 仓库变量（Actions 的 vars 上下文的仓库一级）——规则之外的几组（原实现的单元测试）：
// 表达式里引用到的变量名、控制面求值的四处（并发组名、作业级 if、环境名、复用工作流的调用方 if 与 with）、
// 任务载荷里的 context.vars、调度时仓库变量与环境变量的合并。纯逻辑，不连库。规则本身在 domain 包的单测里
// （repovariables_test.go）；连库的端到端在 api 包的 repo_variables_pgtest_test.go（RV1–RV9）。

import (
	"context"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"

	"github.com/OpenHarmonyPCDeveloper/ohpcd-ci/internal/control/environments"
	"github.com/OpenHarmonyPCDeveloper/ohpcd-kernel/control"
	"github.com/OpenHarmonyPCDeveloper/ohpcd-kernel/control/scheduler"
	"github.com/OpenHarmonyPCDeveloper/ohpcd-kernel/py"
)

// rvGithub：Python 的 GITHUB。
func rvGithub() *Dict {
	return newDict("ref", "refs/heads/main", "ref_name", "main", "event_name", "push", "actor", "alice")
}

// rvVars：{名字: 值} → 保序的字典（按给出的先后）。
func rvVars(kv ...string) *Dict {
	out := NewDict()
	for i := 0; i+1 < len(kv); i += 2 {
		_ = out.Set(kv[i], kv[i+1])
	}
	return out
}

// rvNames：Python 的 names()——一段模板里引用到的变量名（照写法），按字典序（Python 那边比的是集合）。
func rvNames(t *testing.T, template string) []string {
	t.Helper()
	parts, err := ParseTemplate(template)
	if err != nil {
		t.Fatalf("parse_template(%q)：%v", template, err)
	}
	found := map[string]bool{}
	for _, part := range parts {
		if part.Node != nil {
			VariableNames(part.Node, found)
		}
	}
	out := make([]string, 0, len(found))
	for name := range found {
		out = append(out, name)
	}
	slices.Sort(out)
	return out
}

// rvConcurrency：Python 的 concurrency_of()——`concurrency` 的一段的块写法（两格缩进）。
func rvConcurrency(t *testing.T, block string) *Concurrency {
	t.Helper()
	return compileText(t, "on: push\nconcurrency:\n"+block+"jobs:\n  build:\n    runs-on: linux\n    steps: [{run: x}]\n").Concurrency
}

// ── 表达式里引用到的变量名 ─────────────────────────────────────────

// Python：test_variable_names_in_expressions
func TestRepoVariablesVariableNamesInExpressions(t *testing.T) {
	wantStrs(t, "属性与下标两种写法", rvNames(t, "${{ vars.App == 'x' && vars['B'] }}"), "App", "B")
	// 裸的 vars、不是字面量的下标算不出名字；再往下的字段只说明用到了第一段
	wantStrs(t, "裸的 vars", rvNames(t, "${{ toJSON(vars) }}"))
	wantStrs(t, "下标不是字面量", rvNames(t, "${{ vars[github.ref] }}"))
	wantStrs(t, "再往下的字段", rvNames(t, "${{ vars.A.B }}"), "A")
	// 别的上下文根的名字不计
	wantStrs(t, "别的上下文根", rvNames(t, "${{ secrets.A }} ${{ env.B }}"))
}

// ── 控制面求值的四处 ───────────────────────────────────────────────

// Python：test_concurrency_group_and_flag_read_repository_variables
func TestRepoVariablesConcurrencyGroupAndFlagReadRepositoryVariables(t *testing.T) {
	c := rvConcurrency(t, "  group: ${{ vars.app }}-ci\n")
	// 引用不分大小写：仓库变量一律大写存
	group, cancel, err := ConcurrencySettings(c, rvGithub(), NewDict(), rvVars("APP", "shop"))
	if err != nil {
		t.Fatalf("concurrency_settings：%v", err)
	}
	if group != "shop-ci" || cancel {
		t.Errorf("有仓库变量时是 (%q, %v)，应为 (shop-ci, false)", group, cancel)
	}
	// 没设置的变量取到空串（不是 null）：组名里只剩后面的字面量
	group, cancel, err = ConcurrencySettings(c, rvGithub(), NewDict(), nil)
	if err != nil {
		t.Fatalf("concurrency_settings：%v", err)
	}
	if group != "-ci" || cancel {
		t.Errorf("没有仓库变量时是 (%q, %v)，应为 (-ci, false)", group, cancel)
	}

	c = rvConcurrency(t, "  group: deploy\n  cancel-in-progress: ${{ vars.CANCEL == 'on' }}\n")
	for _, tc := range []struct {
		what   string
		vars   *Dict
		cancel bool
	}{
		{"cancel-in-progress 读仓库变量", rvVars("CANCEL", "on"), true},
		{"没设置的变量不等于 on", nil, false},
	} {
		_, cancel, err := ConcurrencySettings(c, rvGithub(), NewDict(), tc.vars)
		if err != nil {
			t.Fatalf("%s：%v", tc.what, err)
		}
		if cancel != tc.cancel {
			t.Errorf("%s：cancel-in-progress 求出来是 %v，应为 %v", tc.what, cancel, tc.cancel)
		}
	}
	c = rvConcurrency(t, "  group: deploy\n  cancel-in-progress: ${{ vars.CANCEL == '' }}\n")
	for _, tc := range []struct {
		what   string
		vars   *Dict
		cancel bool
	}{
		{"没设置的变量等于空串", nil, true},
		{"设置了的变量不等于空串", rvVars("CANCEL", "on"), false},
	} {
		_, cancel, err := ConcurrencySettings(c, rvGithub(), NewDict(), tc.vars)
		if err != nil {
			t.Fatalf("%s：%v", tc.what, err)
		}
		if cancel != tc.cancel {
			t.Errorf("%s：cancel-in-progress 求出来是 %v，应为 %v", tc.what, cancel, tc.cancel)
		}
	}
}

// Python：test_job_condition_reads_repository_variables
func TestRepoVariablesJobConditionReadsRepositoryVariables(t *testing.T) {
	job := one(t, "  build:\n    if: ${{ vars.FEATURE == 'on' }}\n    runs-on: linux\n    steps: [{run: x}]\n").Jobs[0]
	for _, tc := range []struct {
		what string
		vars *Dict
		want bool
	}{
		{"打开了", rvVars("FEATURE", "on"), true},
		{"关着", rvVars("FEATURE", "off"), false},
		// 没设置的变量取到空串
		{"没设置", nil, false},
	} {
		got, err := JobRuns(job, rvGithub(), NewDict(), nil, false, tc.vars)
		if err != nil {
			t.Fatalf("%s：%v", tc.what, err)
		}
		if got != tc.want {
			t.Errorf("%s：job_runs 是 %v，应为 %v", tc.what, got, tc.want)
		}
	}
	job = one(t, "  build:\n    if: ${{ vars.FEATURE == '' }}\n    runs-on: linux\n    steps: [{run: x}]\n").Jobs[0]
	for _, tc := range []struct {
		what string
		vars *Dict
		want bool
	}{
		{"没设置的变量等于空串", nil, true},
		{"设置了的变量不等于空串", rvVars("FEATURE", "on"), false},
	} {
		got, err := JobRuns(job, rvGithub(), NewDict(), nil, false, tc.vars)
		if err != nil {
			t.Fatalf("%s：%v", tc.what, err)
		}
		if got != tc.want {
			t.Errorf("%s：job_runs 是 %v，应为 %v", tc.what, got, tc.want)
		}
	}
}

// Python：test_environment_name_reads_repository_variables
func TestRepoVariablesEnvironmentNameReadsRepositoryVariables(t *testing.T) {
	job := one(t, "  build:\n    runs-on: linux\n    environment: ${{ vars.ENV }}\n    steps: [{run: x}]\n").Jobs[0]
	for _, tc := range []struct {
		what string
		vars *Dict
		want string
	}{
		{"读仓库变量", rvVars("ENV", "prod"), "prod"},
		{"没设置的变量取到空串", nil, ""},
	} {
		got, err := EnvironmentName(job, rvGithub(), NewDict(), NewDict(), tc.vars)
		if err != nil {
			t.Fatalf("%s：%v", tc.what, err)
		}
		if got != tc.want {
			t.Errorf("%s：环境名是 %q，应为 %q", tc.what, got, tc.want)
		}
	}
}

const rvCalled = `
on:
  workflow_call:
    inputs:
      target:
        type: string
        required: true
jobs:
  build:
    runs-on: linux
    steps:
      - run: echo ${{ inputs.target }}
`

const rvTop = `
on: push
jobs:
  setup:
    runs-on: linux
    steps: [{run: x}]
  deploy:
    needs: setup
    if: ${{ vars.DEPLOY == 'on' }}
    uses: ./.github/workflows/called.yml
    with:
      target: ${{ vars.TARGET }}-web
`

// Python：test_reusable_workflow_reads_the_caller_repository_variables
func TestRepoVariablesReusableWorkflowReadsTheCallerRepositoryVariables(t *testing.T) {
	job := usesByKey(mustCompileTop(t, rvTop, rvCalled))["deploy/build"]
	context := contextOf("setup", "success")
	// 被调用的工作流用的是调用方仓库的变量（同 GitHub）：调用方的 if 与 with 都取得到
	runs, inputs, aliases, err := AdmitJob(job, context, rvGithub(), NewDict(), false, rvVars("DEPLOY", "on", "TARGET", "shop"))
	if err != nil {
		t.Fatalf("admit_job：%v", err)
	}
	if !runs {
		t.Error("调用方的 if 与 with 都读得到仓库变量，作业应放行")
	}
	checkEq(t, "with 求出来的 inputs", inputs, newDict("target", "shop-web"))
	if aliases != nil && aliases.Len() != 0 {
		t.Errorf("没有密钥别名，得到 %s", cvv(aliases))
	}
	// 调用方的 if 不放行：被调用的工作流的作业都不运行
	runs, inputs, aliases, err = AdmitJob(job, context, rvGithub(), NewDict(), false, rvVars("DEPLOY", "off"))
	if err != nil {
		t.Fatalf("admit_job：%v", err)
	}
	if runs || aliases != nil || inputs == nil || inputs.Len() != 0 {
		t.Errorf("调用方的 if 不放行时应是 (false, {}, nil)，得到 (%v, %s, %v)", runs, cvv(inputs), aliases)
	}
	// with 里引用到、没设置的变量取空串
	_, inputs, _, err = AdmitJob(job, context, rvGithub(), NewDict(), false, rvVars("DEPLOY", "on"))
	if err != nil {
		t.Fatalf("admit_job：%v", err)
	}
	checkEq(t, "with 里没设置的变量", inputs, newDict("target", "-web"))
}

// ── 任务载荷里的 vars ──────────────────────────────────────────────

// Python：test_payload_carries_the_variables_and_blanks_the_unset_ones
func TestRepoVariablesPayloadCarriesTheVariablesAndBlanksTheUnsetOnes(t *testing.T) {
	job := one(t, "  build:\n    runs-on: linux\n    env:\n      APP: ${{ vars.APP }}\n    steps:\n"+
		"      - run: echo ${{ vars.Missing }} ${{ vars['Quoted'] }}\n").Jobs[0]
	payload, err := BuildTaskPayloadWith(job, rvGithub(), NewDict(), nil,
		&PayloadExtras{Variables: rvVars("APP", "from-repo", "QUOTED", "q", "UNUSED", "x")})
	if err != nil {
		t.Fatalf("build_task_payload：%v", err)
	}
	// 给了的全都带上（同 GitHub：vars 是整个对象）；引用到、没设置的补成空串；键一律大写
	wantJSON(t, "context.vars", dig(payload, "job", "context", "vars"),
		map[string]any{"APP": "from-repo", "QUOTED": "q", "UNUSED": "x", "MISSING": ""})
}

// Python：test_payload_vars_without_variables
func TestRepoVariablesPayloadVarsWithoutVariables(t *testing.T) {
	plain := one(t, "  build:\n    runs-on: linux\n    steps: [{run: x}]\n").Jobs[0]
	payload, err := BuildTaskPayload(plain, rvGithub(), NewDict(), nil)
	if err != nil {
		t.Fatalf("build_task_payload：%v", err)
	}
	if vars := dig(payload, "job", "context", "vars").(*Dict); vars.Len() != 0 {
		t.Errorf("没给变量、也没引用的作业 vars 应是空的，得到 %s", cvv(vars))
	}
	// 只引用了没设置的变量：vars 里只有补上的空串
	referenced := one(t, "  build:\n    runs-on: linux\n    steps: [{run: 'echo ${{ vars.A }}'}]\n").Jobs[0]
	payload, err = BuildTaskPayload(referenced, rvGithub(), NewDict(), nil)
	if err != nil {
		t.Fatalf("build_task_payload：%v", err)
	}
	wantJSON(t, "只引用了没设置的变量", dig(payload, "job", "context", "vars"), map[string]any{"A": ""})
}

// ── 调度：仓库变量与环境变量合并 ───────────────────────────────────

// rvSchedule：Python 的 schedule()——跑一遍 Service.schedule（读库的几个函数换成替身），返回它交给队列的载荷里的
// context.vars；第二个返回值是 vars 的键序。
func rvSchedule(t *testing.T, event *py.OD, environment *environments.Row, repoVariables map[string]string) (map[string]any, []any) {
	t.Helper()
	var seen scheduler.SubmitInput
	svc := &Service{
		Now:                   func() time.Time { return depNow },
		IngressConfigured:     func() bool { return false },
		hookMinIsolationLevel: func(context.Context, pgx.Tx, string) (string, error) { return "strong", nil },
		hookEnvSecretNames: func(context.Context, pgx.Tx, control.UUID, control.UUID) (map[string]bool, error) {
			return map[string]bool{}, nil
		},
		hookEnvVariables: func(context.Context, pgx.Tx, control.UUID) (map[string]string, error) {
			return map[string]string{"APP": "from-env", "ONLY_ENV": "e"}, nil
		},
		hookSubmit: func(_ context.Context, _ pgx.Tx, in scheduler.SubmitInput) (string, bool, error) {
			seen = in
			return "3f2a9c4e-5b1d-4e6f-8a7b-9c0d1e2f3a4b", false, nil
		},
	}
	run := &runRow{
		runID: depUUID("11111111-2222-4333-8444-555555555555"), repoID: depUUID("11111111-2222-4333-8444-555555555556"),
		tenantID: depUUID("11111111-2222-4333-8444-555555555557"), event: event, provider: "atomgit",
	}
	job := &jobRow{jobID: depUUID("11111111-2222-4333-8444-555555555558"), position: 1}
	spec := one(t, "  build:\n    runs-on: linux\n    steps: [{run: 'echo ${{ vars.APP }}'}]\n").Jobs[0]
	err := svc.schedule(context.Background(), &depRecorder{}, run, job, spec, NewDict(), rvGithub(), NewDict(), nil,
		environment, nil, repoVariables)
	if err != nil {
		t.Fatalf("_schedule：%v", err)
	}
	vars := odOf(odOf(odOf(odOf(seen.Payload).Vals["job"]).Vals["context"]).Vals["vars"])
	if vars == nil {
		t.Fatal("交给队列的载荷里没有 job.context.vars")
	}
	out := map[string]any{}
	for _, key := range vars.Keys {
		out[key] = vars.Vals[key]
	}
	keys := make([]any, 0, len(vars.Keys))
	for _, key := range vars.Keys {
		keys = append(keys, key)
	}
	return out, keys
}

// Python：test_the_environment_variable_wins_over_the_repository_variable
func TestRepoVariablesTheEnvironmentVariableWinsOverTheRepositoryVariable(t *testing.T) {
	repoVariables := map[string]string{"APP": "from-repo", "ONLY_REPO": "r"}
	env := &environments.Row{EnvID: depUUID("11111111-2222-4333-8444-555555555559")}
	// 受信任的构建：仓库变量与环境变量合并，同名的以环境变量为准（同 GitHub）
	vars, keys := rvSchedule(t, py.NewOD("name", "push"), env, repoVariables)
	wantJSON(t, "受信任的构建引用了环境", vars,
		map[string]any{"APP": "from-env", "ONLY_REPO": "r", "ONLY_ENV": "e"})
	// 先后同 Python 的 dict.update：同名的环境变量改值不挪位置，环境里新名字接在后面
	if strings.Join(anyStrings(keys), ",") != "APP,ONLY_REPO,ONLY_ENV" {
		t.Errorf("vars 的键序是 %v，应为 [APP ONLY_REPO ONLY_ENV]", keys)
	}
	// 没引用环境的作业：只有仓库变量
	vars, _ = rvSchedule(t, py.NewOD("name", "push"), nil, repoVariables)
	wantJSON(t, "没引用环境的作业", vars, map[string]any{"APP": "from-repo", "ONLY_REPO": "r"})
}

// Python：test_an_untrusted_run_still_gets_repository_variables
func TestRepoVariablesAnUntrustedRunStillGetsRepositoryVariables(t *testing.T) {
	// 需要人工放行的运行（fork 上的合并请求）拿不到环境变量，但仓库变量是配置、不保密，照给
	// （GitHub 只对密钥限制 fork 上的构建）
	env := &environments.Row{EnvID: depUUID("11111111-2222-4333-8444-555555555559")}
	vars, _ := rvSchedule(t, py.NewOD("name", "pull_request", "fork", true), env,
		map[string]string{"APP": "from-repo", "ONLY_REPO": "r"})
	wantJSON(t, "需要人工放行的运行", vars, map[string]any{"APP": "from-repo", "ONLY_REPO": "r"})
}

func anyStrings(items []any) []string {
	out := make([]string, 0, len(items))
	for _, item := range items {
		text, _ := item.(string)
		out = append(out, text)
	}
	return out
}
