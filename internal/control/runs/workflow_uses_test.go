package runs

// 作业级 `uses`（调用另一个工作流）的展开与调度求值（原实现的单元测试）。
// 纯函数，不连库。三组：编译时把被调用的工作流展开成普通作业（键、依赖、名字、复用块）、调度时在调用方的
// 上下文里求 with / secrets、写错时的 WorkflowError 原文。规则对照 GitHub Docs「Reuse workflows」。

import (
	"errors"
	"fmt"
	"math/big"
	"reflect"
	"slices"
	"strings"
	"testing"
)

const (
	usesRepo = "octo/demo"
	usesSHA  = "abc1234"
)

var usesCalled = `
on:
  workflow_call:
    inputs:
      target:
        type: string
        required: true
      retries:
        type: number
        default: 2
      verbose:
        type: boolean
    secrets:
      token:
        required: true
      extra: {}
    outputs:
      version:
        value: ${{ jobs.build.outputs.v }}
jobs:
  build:
    runs-on: linux
    outputs:
      v: ${{ steps.out.outputs.v }}
    steps:
      - run: echo ${{ inputs.target }} ${{ secrets.token }} ${{ secrets.extra }}
      - id: out
        run: echo v=1 >> "$GITHUB_OUTPUT"
  test:
    needs: build
    runs-on: linux
    steps:
      - run: echo ${{ inputs.retries }} ${{ inputs.verbose }}
`

var usesTop = `
on: push
env:
  TOP_ONLY: from-top
jobs:
  setup:
    runs-on: linux
    steps: [{run: x}]
  deploy:
    needs: setup
    uses: ./.github/workflows/called.yml
    with:
      target: ${{ github.ref_name }}
    secrets:
      token: ${{ secrets.DEPLOY_TOKEN }}
  notify:
    needs: [setup, deploy]
    runs-on: linux
    steps: [{run: x}]
`

var usesMatrixTop = `
on: push
jobs:
  setup:
    runs-on: linux
    steps: [{run: x}]
  deploy:
    needs: setup
    uses: ./.github/workflows/called.yml
    strategy:
      matrix:
        os: [linux, macos]
    with:
      target: ${{ matrix.os }}-${{ github.ref_name }}
    secrets:
      token: ${{ secrets.DEPLOY_TOKEN }}
  notify:
    needs: [setup, deploy]
    runs-on: linux
    steps: [{run: x}]
`

// 被调用的那个工作流没有声明 workflow_call（写错用例默认用它）
const notCallable = "on: push\njobs:\n  x:\n    runs-on: linux\n    steps: [{run: x}]\n"

// usesLoader：Python 的 loader(*files)——接入层给的那个仓库在那个提交上的工作流文件 {路径: 内容}，
// files 依次是 called.yml、second.yml、third.yml……
func usesLoader(files ...string) WorkflowLoader {
	names := []string{"called.yml", "second.yml", "third.yml"}
	return func(string, *string) (*Dict, error) {
		out := NewDict()
		for i, content := range files {
			out.Set(".github/workflows/"+names[i], content)
		}
		return out, nil
	}
}

// compileTop：Python 的 compile_top——files 依次是被调用的那几个工作流文件（不给就是 CALLED）。
func compileTop(text string, files ...string) (*Workflow, error) {
	if len(files) == 0 {
		files = []string{usesCalled}
	}
	doc, err := ParseWorkflow(text)
	if err != nil {
		return nil, err
	}
	return CompileWorkflowWith(doc, usesLoader(files...), usesRepo, usesSHA)
}

// compileTopDoc：同 compileTop，loader 由调用方给。
func compileTopDoc(text string, loader WorkflowLoader) (*Workflow, error) {
	doc, err := ParseWorkflow(text)
	if err != nil {
		return nil, err
	}
	return CompileWorkflowWith(doc, loader, usesRepo, usesSHA)
}

func mustCompileTop(t *testing.T, text string, files ...string) *Workflow {
	t.Helper()
	compiled, err := compileTop(text, files...)
	if err != nil {
		t.Fatalf("compile_workflow：%v", err)
	}
	return compiled
}

func usesByKey(compiled *Workflow) map[string]*Job {
	out := map[string]*Job{}
	for _, job := range compiled.Jobs {
		out[job.Key] = job
	}
	return out
}

func usesJobKeys(compiled *Workflow) []string {
	out := make([]string, 0, len(compiled.Jobs))
	for _, job := range compiled.Jobs {
		out = append(out, job.Key)
	}
	return out
}

// contextOf：Python 的 context_of——各作业的结果 → needs_context 的输出形状（{键: {result, outputs}}）。
func contextOf(kv ...string) *Dict {
	out := NewDict()
	for i := 0; i+1 < len(kv); i += 2 {
		out.Set(kv[i], newDict("result", kv[i+1], "outputs", NewDict()))
	}
	return out
}

// ctxRow：{result, outputs}。
func ctxRow(result string, outputs *Dict) *Dict { return newDict("result", result, "outputs", outputs) }

var (
	usesGitHub = newDict("ref_name", "main", "actor", "alice", "repository", "octo/demo")
	usesInputs = newDict("run_input", "x")
)

// admit：Python 的 admit——在 GITHUB 与 run 级 inputs 的上下文里求 job_runs / with / secrets。
func admit(job *Job, context *Dict) (bool, *Dict, *Dict, error) {
	return AdmitJob(job, context, usesGitHub, usesInputs, false, nil)
}

// cvv：比较用的规范化文本；Go 侧的 []string 之类的切片先换成列表。
func cvv(v any) string { return canonJSON(normSlices(v)) }

func normSlices(v any) any {
	switch x := v.(type) {
	case []string:
		return strsToAny(x)
	case *Dict:
		out := NewDict()
		for i, key := range x.keys {
			out.Set(key, normSlices(x.vals[i]))
		}
		return out
	case []any:
		out := make([]any, len(x))
		for i, item := range x {
			out[i] = normSlices(item)
		}
		return out
	}
	rv := reflect.ValueOf(v)
	if rv.IsValid() && rv.Kind() == reflect.Slice {
		out := make([]any, rv.Len())
		for i := range out {
			out[i] = normSlices(rv.Index(i).Interface())
		}
		return out
	}
	return v
}

// at：按路径取嵌套对象里的值；中途哪一层不是对象就是 nil。
func at(v any, path ...string) any {
	for _, key := range path {
		d, ok := v.(*Dict)
		if !ok {
			return nil
		}
		v = d.Get(key)
	}
	return v
}

// checkEq：两个值按规范化文本相等（对应 Python 的 ==）。
func checkEq(t *testing.T, what string, got, want any) {
	t.Helper()
	g, w := cvv(got), cvv(want)
	if g != w {
		t.Errorf("%s：得到 %s，应为 %s", what, g, w)
	}
}

// ── 编译：展开 ──────────────────────────────────────────────────

// Python：test_called_jobs_are_inlined_under_the_caller
func TestUsesCalledJobsAreInlinedUnderTheCaller(t *testing.T) {
	compiled := mustCompileTop(t, usesTop)
	jobs := usesByKey(compiled)
	if got := usesJobKeys(compiled); !slices.Equal(got, []string{"setup", "deploy/build", "deploy/test", "notify"}) {
		t.Fatalf("展开后的作业键：%v", got)
	}
	build, test := jobs["deploy/build"], jobs["deploy/test"]
	// 被调用工作流的根作业继承调用方的依赖；它内部的依赖指向同样展开出来的作业
	if !slices.Equal(build.Needs, []string{"setup"}) || !slices.Equal(test.Needs, []string{"deploy/build"}) {
		t.Errorf("依赖：%v / %v", build.Needs, test.Needs)
	}
	if build.Name != "deploy / build" || test.Name != "deploy / test" {
		t.Errorf("名字：%q / %q", build.Name, test.Name)
	}
	// 复用块：调用方的 with / secrets / 条件 / 依赖 / 矩阵取值
	checkEq(t, "job_id", at(build.Reuse, "job_id"), "build")
	checkEq(t, "build 的 own_needs", at(build.Reuse, "own_needs"), []string{})
	checkEq(t, "test 的 own_needs", at(test.Reuse, "own_needs"), []string{"deploy/build"})
	checkEq(t, "inputs", at(build.Reuse, "inputs"), newDict("target", "${{ github.ref_name }}"))
	checkEq(t, "secrets", at(build.Reuse, "secrets"), newDict("token", "${{ secrets.DEPLOY_TOKEN }}"))
	checkEq(t, "caller", at(build.Reuse, "caller"), newDict("key", "deploy", "if", nil, "needs", []string{"setup"},
		"calls", nil, "matrix", NewDict(), "strategy", NewDict()))
	checkEq(t, "outer", at(build.Reuse, "outer"), nil)
	if jobs["setup"].Reuse != nil {
		t.Error("普通作业没有复用块")
	}
	// 被调用工作流的作业原样带过来（步骤里的 inputs / secrets 表达式留给 Runner）
	checkEq(t, "outputs", build.Outputs, newDict("v", "${{ steps.out.outputs.v }}"))
}

// Python：test_jobs_depending_on_the_caller_depend_on_its_leaf_jobs
func TestUsesJobsDependingOnTheCallerDependOnItsLeafJobs(t *testing.T) {
	notify := usesByKey(mustCompileTop(t, usesTop))["notify"]
	if !slices.Equal(notify.Needs, []string{"setup", "deploy/test"}) {
		t.Errorf("notify 的依赖：%v", notify.Needs)
	}
	checkEq(t, "notify 的 calls", notify.Calls, newDict("deploy", newDict(
		"jobs", []string{"deploy/test"},
		"outputs", newDict("version", newDict("name", "v", "jobs", []string{"deploy/build"})),
	)))
}

// Python：test_called_workflow_env_applies_but_caller_env_does_not_carry_over
func TestUsesCalledWorkflowEnvAppliesButCallerEnvDoesNotCarryOver(t *testing.T) {
	called := "env:\n  CALLED_ONLY: '1'\n" + usesCalled
	jobs := usesByKey(mustCompileTop(t, usesTop, called))
	checkEq(t, "被调用的工作流的 env", jobs["deploy/build"].Env, newDict("CALLED_ONLY", "1"))
	checkEq(t, "顶层工作流的 env", jobs["setup"].Env, newDict("TOP_ONLY", "from-top"))
}

// Python：test_matrix_caller_gets_one_copy_per_combination
func TestUsesMatrixCallerGetsOneCopyPerCombination(t *testing.T) {
	compiled := mustCompileTop(t, usesMatrixTop)
	want := []string{"setup", "deploy[0]/build", "deploy[0]/test", "deploy[1]/build", "deploy[1]/test", "notify"}
	if got := usesJobKeys(compiled); !slices.Equal(got, want) {
		t.Fatalf("展开后的作业键：%v", got)
	}
	jobs := usesByKey(compiled)
	if jobs["deploy[0]/build"].Name != "deploy (linux) / build" {
		t.Errorf("名字：%q", jobs["deploy[0]/build"].Name)
	}
	checkEq(t, "inputs", at(jobs["deploy[0]/build"].Reuse, "inputs"),
		newDict("target", "${{ matrix.os }}-${{ github.ref_name }}"))
	checkEq(t, "调用方的 matrix", at(jobs["deploy[0]/build"].Reuse, "caller", "matrix"), newDict("os", "linux"))
	checkEq(t, "调用方的 job-total", at(jobs["deploy[1]/test"].Reuse, "caller", "strategy", "job-total"), big.NewInt(2))
	// 被调用工作流内部的依赖带上组合的序号，各组合互不串
	checkEq(t, "own_needs", at(jobs["deploy[1]/test"].Reuse, "own_needs"), []string{"deploy[1]/build"})
	// 下游依赖每个组合的叶子作业
	if !slices.Equal(jobs["notify"].Needs, []string{"setup", "deploy[0]/test", "deploy[1]/test"}) {
		t.Errorf("notify 的依赖：%v", jobs["notify"].Needs)
	}
	checkEq(t, "notify 的 calls.deploy.jobs", at(jobs["notify"].Calls, "deploy", "jobs"),
		[]string{"deploy[0]/test", "deploy[1]/test"})
}

// Python：test_called_job_keeps_its_own_matrix
func TestUsesCalledJobKeepsItsOwnMatrix(t *testing.T) {
	called := strings.Replace(usesCalled, "  build:\n    runs-on: linux\n",
		"  build:\n    runs-on: linux\n    strategy:\n      matrix:\n        n: [1, 2]\n", 1)
	var rows []*Job
	for _, j := range mustCompileTop(t, usesTop, called).Jobs {
		if j.Key == "deploy/build" {
			rows = append(rows, j)
		}
	}
	if len(rows) != 2 || rows[0].Name != "deploy / build (1)" || rows[1].Name != "deploy / build (2)" {
		t.Fatalf("名字：%v", rows)
	}
	checkEq(t, "第一个组合的 matrix", rows[0].Matrix, newDict("n", big.NewInt(1)))
	checkEq(t, "第二个组合的 matrix", rows[1].Matrix, newDict("n", big.NewInt(2)))
}

// Python：test_nested_calls_stack_reuse_blocks
func TestUsesNestedCallsStackReuseBlocks(t *testing.T) {
	second := `
on:
  workflow_call:
    inputs:
      target:
        type: string
    secrets:
      token: {}
jobs:
  inner:
    uses: ./.github/workflows/called.yml
    with:
      target: ${{ inputs.target }}
    secrets:
      token: ${{ secrets.token }}
`
	top := strings.Replace(usesTop, "uses: ./.github/workflows/called.yml", "uses: $/.github/workflows/second.yml", 1)
	compiled := mustCompileTop(t, top, usesCalled, second)
	if got := usesJobKeys(compiled); !slices.Equal(got, []string{"setup", "deploy/inner/build", "deploy/inner/test", "notify"}) {
		t.Fatalf("展开后的作业键：%v", got)
	}
	jobs := usesByKey(compiled)
	deep := jobs["deploy/inner/build"]
	checkEq(t, "outer.job_id", at(deep.Reuse, "outer", "job_id"), "inner")
	checkEq(t, "caller.key", at(deep.Reuse, "caller", "key"), "deploy/inner")
	checkEq(t, "inputs", at(deep.Reuse, "inputs"), newDict("target", "${{ inputs.target }}"))
	checkEq(t, "own_needs", at(deep.Reuse, "own_needs"), []string{})
	if !slices.Equal(jobs["notify"].Needs, []string{"setup", "deploy/inner/test"}) {
		t.Errorf("notify 的依赖：%v", jobs["notify"].Needs)
	}
}

// askedRepoRef：接入层被问到 (仓库, ref) 的记录。
type askedRepoRef struct {
	repo string
	ref  *string
}

// Python：test_cross_repository_reference
func TestUsesCrossRepositoryReference(t *testing.T) {
	var seen []askedRepoRef
	top := strings.Replace(usesTop, "./.github/workflows/called.yml", "octo/tools/.github/workflows/called.yml@v1", 1)
	compiled, err := compileTopDoc(top, func(repo string, ref *string) (*Dict, error) {
		seen = append(seen, askedRepoRef{repo, ref})
		return usesLoader(usesCalled)(repo, ref)
	})
	if err != nil {
		t.Fatalf("compile_workflow：%v", err)
	}
	if len(seen) != 1 || seen[0].repo != "octo/tools" || seen[0].ref == nil || *seen[0].ref != "v1" {
		t.Errorf("别的仓库的调用应向 octo/tools@v1 取：%+v", seen)
	}
	if got := usesJobKeys(compiled); !slices.Equal(got, []string{"setup", "deploy/build", "deploy/test", "notify"}) {
		t.Errorf("展开后的作业键：%v", got)
	}
}

// Python：test_same_repository_reference_is_loaded_at_the_triggering_commit
func TestUsesSameRepositoryReferenceIsLoadedAtTheTriggeringCommit(t *testing.T) {
	var seen []askedRepoRef
	files := map[string]string{"ci.yml": usesCalled} // 只写了文件名：目录里同名的文件恰好一个时也算
	top := strings.Replace(usesTop, "./.github/workflows/called.yml", "$/ci.yml", 1)
	if _, err := compileTopDoc(top, func(repo string, ref *string) (*Dict, error) {
		seen = append(seen, askedRepoRef{repo, ref})
		out := NewDict()
		for name, content := range files {
			out.Set(name, content)
		}
		return out, nil
	}); err != nil {
		t.Fatalf("compile_workflow：%v", err)
	}
	if len(seen) != 1 || seen[0].repo != usesRepo || seen[0].ref == nil || *seen[0].ref != usesSHA {
		t.Errorf("同仓库的调用应向 %s@%s 取：%+v", usesRepo, usesSHA, seen)
	}
}

// Python：test_spec_roundtrip_keeps_reuse_and_calls
func TestUsesSpecRoundtripKeepsReuseAndCalls(t *testing.T) {
	jobs := usesByKey(mustCompileTop(t, usesTop))
	for _, key := range []string{"deploy/build", "notify"} {
		clone, err := JobFromDict(jobs[key].ToDict())
		if err != nil {
			t.Fatalf("Job.from_dict（%s）：%v", key, err)
		}
		checkEq(t, key+" 往返之后", clone.ToDict(), jobs[key].ToDict())
	}
}

// ── 调度：在调用方的上下文里求 with / secrets ──────────────────────

// Python：test_with_values_become_the_job_inputs_context
func TestUsesWithValuesBecomeTheJobInputsContext(t *testing.T) {
	top := strings.Replace(usesTop, "      target: ${{ github.ref_name }}\n",
		"      target: ${{ github.ref_name }}\n      retries: '3'\n      verbose: true\n", 1)
	job := usesByKey(mustCompileTop(t, top))["deploy/build"]
	runs, inputs, aliases, err := admit(job, contextOf("setup", "success"))
	if err != nil {
		t.Fatalf("admit_job：%v", err)
	}
	if !runs {
		t.Error("依赖成功时这个作业应运行")
	}
	// 字符串 / 数字 / 布尔按被调用的工作流声明的类型转换；没传的用默认值
	checkEq(t, "inputs", inputs, newDict("target", "main", "retries", big.NewInt(3), "verbose", true))
	// 别名：token 在里面叫 token，取的是仓库密钥 DEPLOY_TOKEN；extra 声明了但没传 → 空串
	checkEq(t, "aliases", aliases, newDict("token", newDict("secret", "DEPLOY_TOKEN"), "extra", newDict("value", "")))
	if got := ReferencedSecretNamesWith(job, aliases); !slices.Equal(got, []string{"DEPLOY_TOKEN"}) {
		t.Errorf("引用到的密钥：得到 %v", got)
	}
}

// Python：test_inputs_default_to_the_type_when_neither_passed_nor_declared
func TestUsesInputsDefaultToTheTypeWhenNeitherPassedNorDeclared(t *testing.T) {
	job := usesByKey(mustCompileTop(t, usesTop))["deploy/test"]
	_, inputs, _, err := admit(job, contextOf("setup", "success", "deploy/build", "success"))
	if err != nil {
		t.Fatalf("admit_job：%v", err)
	}
	checkEq(t, "inputs", inputs, newDict("target", "main", "retries", big.NewInt(2), "verbose", false))
	// 声明成不必填、调用方也没传：按类型的默认值
	optional := strings.Replace(usesCalled, "        type: string\n        required: true\n", "        type: string\n", 1)
	job = usesByKey(mustCompileTop(t, strings.Replace(usesTop, "      target: ${{ github.ref_name }}\n", "", 1), optional))["deploy/build"]
	if _, inputs, _, err = admit(job, contextOf("setup", "success")); err != nil {
		t.Fatalf("admit_job：%v", err)
	}
	if got := at(inputs, "target"); got != "" {
		t.Errorf("没声明必填也没传的字符串输入应是空串，得到 %s", cvv(got))
	}
	if got := cvv(at(inputs, "retries")); got != "2" {
		t.Errorf("数字输入的默认值应是 2，得到 %s", got)
	}
}

// Python：test_caller_condition_gates_every_inlined_job
func TestUsesCallerConditionGatesEveryInlinedJob(t *testing.T) {
	// 作业级 if 不含状态函数时隐含 success()：依赖失败了也不运行（同 GitHub），所以写 failure()
	top := strings.Replace(usesTop, "    needs: setup\n    uses:", "    needs: setup\n    if: ${{ failure() }}\n    uses:", 1)
	// 调用方的 if 不放行：被调用工作流里写了 always() 的作业也不运行
	called := strings.Replace(usesCalled, "    needs: build\n", "    needs: build\n    if: always()\n", 1)
	jobs := usesByKey(mustCompileTop(t, top, called))
	for _, setup := range []string{"success", "failure"} {
		for _, key := range []string{"deploy/build", "deploy/test"} {
			runs, _, _, err := admit(jobs[key], contextOf("setup", setup))
			if err != nil {
				t.Fatalf("admit_job（%s，setup=%s）：%v", key, setup, err)
			}
			if runs != (setup == "failure") {
				t.Errorf("setup 为 %s 时 %s 运行与否的判定是 %v", setup, key, runs)
			}
		}
	}
}

// Python：test_matrix_values_resolve_per_combination
func TestUsesMatrixValuesResolvePerCombination(t *testing.T) {
	jobs := usesByKey(mustCompileTop(t, usesMatrixTop))
	if !slices.Equal(jobs["deploy[0]/build"].Needs, []string{"setup"}) {
		t.Errorf("deploy[0]/build 的依赖：%v", jobs["deploy[0]/build"].Needs)
	}
	_, inputs, _, err := admit(jobs["deploy[1]/build"], contextOf("setup", "success"))
	if err != nil {
		t.Fatalf("admit_job：%v", err)
	}
	if got := at(inputs, "target"); got != "macos-main" {
		t.Errorf("第二个组合的 target：得到 %s", cvv(got))
	}
	// 调用方作业没写 if：与普通作业一样，等它等的作业都成功才运行（被调用工作流跟着不运行）
	if runs, _, _, err := admit(jobs["deploy[1]/build"], contextOf("setup", "failure")); err != nil || runs {
		t.Errorf("setup 失败时不应运行：runs=%v err=%v", runs, err)
	}
	// 作业自己的 needs 上下文只含被调用的工作流内部的依赖：根作业是空的
	needs, err := JobNeeds(jobs["deploy[1]/build"], contextOf("setup", "success"))
	if err != nil {
		t.Fatalf("job_needs：%v", err)
	}
	checkEq(t, "deploy[1]/build 的 needs 上下文", needs, NewDict())
}

// Python：test_called_jobs_see_their_needs_under_the_ids_written_in_that_file
func TestUsesCalledJobsSeeTheirNeedsUnderTheIdsWrittenInThatFile(t *testing.T) {
	// 被调用的工作流里写的是 needs.build：上下文的键就是 build（与 github.job 取 called_job_id 同理），
	// 不带调用方的名字；矩阵调用方的各组合看自己那一份
	context := newDict("setup", ctxRow("success", NewDict()), "deploy/build", ctxRow("success", newDict("v", "1.2.3")))
	needs, err := JobNeeds(usesByKey(mustCompileTop(t, usesTop))["deploy/test"], context)
	if err != nil {
		t.Fatalf("job_needs：%v", err)
	}
	checkEq(t, "deploy/test 的 needs 上下文", needs, newDict("build", ctxRow("success", newDict("v", "1.2.3"))))

	matrix := usesByKey(mustCompileTop(t, usesMatrixTop))
	context = newDict("deploy[0]/build", ctxRow("failure", NewDict()), "deploy[1]/build", ctxRow("success", NewDict()))
	for key, want := range map[string]string{"deploy[1]/test": "success", "deploy[0]/test": "failure"} {
		needs, err = JobNeeds(matrix[key], context)
		if err != nil {
			t.Fatalf("job_needs（%s）：%v", key, err)
		}
		checkEq(t, key+" 的 needs 上下文", needs, newDict("build", ctxRow(want, NewDict())))
	}

	// 作业级 if 也按这个上下文判：调用方与被调用的工作流里的作业都写了 always()（不写的话 if 隐含
	// success()，依赖失败就一律不放行），这个作业按 needs.build 的结果决定
	top := strings.Replace(usesTop, "    needs: setup\n    uses:", "    needs: setup\n    if: ${{ always() }}\n    uses:", 1)
	called := strings.Replace(usesCalled, "    needs: build\n",
		"    needs: build\n    if: always() && needs.build.result == 'failure'\n", 1)
	test := usesByKey(mustCompileTop(t, top, called))["deploy/test"]
	for _, result := range []string{"failure", "success"} {
		failed := newDict("setup", ctxRow("success", NewDict()), "deploy/build", ctxRow(result, NewDict()))
		runs, _, _, err := admit(test, failed)
		if err != nil {
			t.Fatalf("admit_job：%v", err)
		}
		if runs != (result == "failure") {
			t.Errorf("needs.build 为 %s 时运行与否的判定是 %v", result, runs)
		}
	}
}

// Python：test_inherit_passes_repo_secrets_through_by_name
func TestUsesInheritPassesRepoSecretsThroughByName(t *testing.T) {
	top := strings.Replace(usesTop, "      token: ${{ secrets.DEPLOY_TOKEN }}\n", "      inherit\n", 1)
	job := usesByKey(mustCompileTop(t, top))["deploy/build"]
	if _, _, aliases, err := admit(job, contextOf("setup", "success")); err != nil {
		t.Fatalf("admit_job：%v", err)
	} else {
		checkEq(t, "aliases", aliases, newDict("token", newDict("secret", "token"), "extra", newDict("secret", "extra")))
	}
}

// Python：test_literal_secret_and_expression_secret_mapping
func TestUsesLiteralSecretAndExpressionSecretMapping(t *testing.T) {
	top := strings.Replace(usesTop, "      token: ${{ secrets.DEPLOY_TOKEN }}\n",
		"      token: ${{ secrets.DEPLOY_TOKEN }}\n      extra: token-${{ github.actor }}\n", 1)
	job := usesByKey(mustCompileTop(t, top))["deploy/build"]
	_, _, aliases, err := admit(job, contextOf("setup", "success"))
	if err != nil {
		t.Fatalf("admit_job：%v", err)
	}
	checkEq(t, "aliases", aliases, newDict("token", newDict("secret", "DEPLOY_TOKEN"), "extra", newDict("value", "token-alice")))
	if got := ReferencedSecretNamesWith(job, aliases); !slices.Equal(got, []string{"DEPLOY_TOKEN"}) {
		t.Errorf("引用到的密钥：得到 %v", got)
	}
}

// Python：test_nested_secret_mapping_follows_the_chain
func TestUsesNestedSecretMappingFollowsTheChain(t *testing.T) {
	second := `
on:
  workflow_call:
    inputs:
      target:
        type: string
    secrets:
      token: {}
jobs:
  inner:
    uses: ./.github/workflows/called.yml
    with:
      target: ${{ inputs.target }}
    secrets:
      token: ${{ secrets.token }}
      extra: fixed
`
	top := strings.Replace(usesTop, "uses: ./.github/workflows/called.yml", "uses: ./.github/workflows/second.yml", 1)
	job := usesByKey(mustCompileTop(t, top, usesCalled, second))["deploy/inner/build"]
	if _, _, aliases, err := admit(job, contextOf("setup", "success")); err != nil {
		t.Fatalf("admit_job：%v", err)
	} else {
		checkEq(t, "aliases", aliases, newDict("token", newDict("secret", "DEPLOY_TOKEN"), "extra", newDict("value", "fixed")))
	}
}

// Python：test_caller_that_needs_another_caller_waits_for_its_leaf_jobs
func TestUsesCallerThatNeedsAnotherCallerWaitsForItsLeafJobs(t *testing.T) {
	second := "on: workflow_call\njobs:\n  check:\n    runs-on: linux\n    steps: [{run: x}]\n"
	top := strings.Replace(usesTop, "  deploy:\n    needs: setup\n",
		"  lint:\n    uses: ./.github/workflows/second.yml\n  deploy:\n    needs: [setup, lint]\n", 1)
	jobs := usesByKey(mustCompileTop(t, top, usesCalled, second))
	build := jobs["deploy/build"]
	// 调度先后：等调用方等的那些作业（另一个调用方作业换成它展开出来的作业）
	if !slices.Equal(build.Needs, []string{"setup", "lint/check"}) {
		t.Errorf("deploy/build 的依赖：%v", build.Needs)
	}
	checkEq(t, "调用方的 needs", at(build.Reuse, "caller", "needs"), []string{"setup", "lint/check"})
	checkEq(t, "调用方的 calls.lint.jobs", at(build.Reuse, "caller", "calls", "lint", "jobs"), []string{"lint/check"})
	// 作业自己的 needs 上下文只含被调用的工作流内部的依赖（根作业是空的），不带调用方的依赖
	context := contextOf("setup", "success", "lint/check", "failure")
	if needs, err := JobNeeds(build, context); err != nil {
		t.Fatalf("job_needs：%v", err)
	} else {
		checkEq(t, "deploy/build 的 needs 上下文", needs, NewDict())
	}
	// 调用方作业没写 if：与普通作业一样，它等的作业都成功才运行（被调用的工作流跟着不运行）
	if runs, _, _, err := admit(build, context); err != nil || runs {
		t.Errorf("lint/check 失败时不应运行：runs=%v err=%v", runs, err)
	}
	// 最外层的调用方：顶层工作流里那个写了 uses 的作业
	if got := at(OuterCaller(build), "key"); got != "deploy" {
		t.Errorf("最外层的调用方：%s", cvv(got))
	}
	if OuterCaller(jobs["setup"]) != nil {
		t.Error("普通作业没有最外层的调用方")
	}
	matrix := usesByKey(mustCompileTop(t, usesMatrixTop))["deploy[1]/build"]
	if got := at(OuterCaller(matrix), "key"); got != "deploy[1]" {
		t.Errorf("矩阵调用方：得到 %s，应为 deploy[1]", cvv(got))
	}
	checkEq(t, "矩阵调用方的 job-index", at(OuterCaller(matrix), "strategy", "job-index"), big.NewInt(1))
}

// Python：test_payload_carries_inputs_aliases_and_the_called_job_id
func TestUsesPayloadCarriesInputsAliasesAndTheCalledJobID(t *testing.T) {
	top := strings.Replace(usesTop, "      target: ${{ github.ref_name }}\n", "      target: prod\n", 1)
	job := usesByKey(mustCompileTop(t, top))["deploy/build"]
	_, inputs, aliases, err := admit(job, contextOf("setup", "success"))
	if err != nil {
		t.Fatalf("admit_job：%v", err)
	}
	payload, err := BuildTaskPayloadWith(job, usesGitHub, NewDict(), inputs, &PayloadExtras{SecretAliases: aliases})
	if err != nil {
		t.Fatalf("build_task_payload：%v", err)
	}
	checkEq(t, "载荷里的 inputs", at(payload, "job", "context", "inputs"),
		newDict("target", "prod", "retries", big.NewInt(2), "verbose", false))
	// github.job 是它在被调用的工作流里的作业 id：由 called_job_id 带下去，Runner 以它为准
	// （载荷里的 context.github.job 仍是作业自己的键，Runner 不读）
	checkEq(t, "called_job_id", at(payload, "job", "called_job_id"), "build")
	checkEq(t, "context.github.job", at(payload, "job", "context", "github", "job"), "deploy/build")
	checkEq(t, "needs", at(payload, "job", "needs"), []string{})
	checkEq(t, "id", at(payload, "job", "id"), "deploy/build")
	checkEq(t, "secret_aliases", at(payload, "job", "secret_aliases"),
		newDict("token", newDict("secret", "DEPLOY_TOKEN"), "extra", newDict("value", "")))
	// 普通作业：没有别名与 called_job_id 这两个键，github.job 是它自己的键
	plain, err := BuildTaskPayload(usesByKey(mustCompileTop(t, usesTop))["setup"], usesGitHub, NewDict(), NewDict())
	if err != nil {
		t.Fatalf("build_task_payload：%v", err)
	}
	jobPart := at(plain, "job").(*Dict)
	if jobPart.Has("secret_aliases") || jobPart.Has("called_job_id") {
		t.Errorf("普通作业的载荷不该有 secret_aliases / called_job_id：%s", cvv(jobPart))
	}
	checkEq(t, "普通作业的 context.github.job", at(plain, "job", "context", "github", "job"), "setup")
}

// Python：test_needs_of_the_caller_job_is_synthesized_from_its_leaf_jobs
func TestUsesNeedsOfTheCallerJobIsSynthesizedFromItsLeafJobs(t *testing.T) {
	notify := usesByKey(mustCompileTop(t, usesTop))["notify"]
	context := newDict(
		"setup", ctxRow("success", NewDict()),
		"deploy/test", ctxRow("failure", NewDict()),
		"deploy/build", ctxRow("success", newDict("v", "1.2.3")),
	)
	needs, err := JobNeeds(notify, context)
	if err != nil {
		t.Fatalf("job_needs：%v", err)
	}
	// 调用方作业的结果取叶子作业里最差的；输出按被调用的工作流声明的 outputs，从提供它的那个作业取
	checkEq(t, "needs.deploy", at(needs, "deploy"), ctxRow("failure", newDict("version", "1.2.3")))
	if needs.Has("deploy/test") || needs.Has("deploy/build") {
		t.Errorf("needs 上下文里不该有展开出来的作业：%s", cvv(needs))
	}
	// 普通作业的 needs 上下文只含它声明的依赖
	if needs, err = JobNeeds(usesByKey(mustCompileTop(t, usesTop))["setup"], context); err != nil {
		t.Fatalf("job_needs：%v", err)
	} else {
		checkEq(t, "setup 的 needs 上下文", needs, NewDict())
	}
}

// Python：test_matrix_caller_outputs_take_the_last_successful_combination
func TestUsesMatrixCallerOutputsTakeTheLastSuccessfulCombination(t *testing.T) {
	notify := usesByKey(mustCompileTop(t, usesMatrixTop))["notify"]
	context := newDict(
		"deploy[0]/test", ctxRow("success", NewDict()),
		"deploy[1]/test", ctxRow("success", NewDict()),
		"deploy[0]/build", ctxRow("success", newDict("v", "linux-1")),
		"deploy[1]/build", ctxRow("success", newDict("v", "")),
	)
	needs, err := JobNeeds(notify, context)
	if err != nil {
		t.Fatalf("job_needs：%v", err)
	}
	checkEq(t, "needs.deploy", at(needs, "deploy"), ctxRow("success", newDict("version", "linux-1")))
}

// ── 写错时的原因 ─────────────────────────────────────────────────

// topWith：Python 的 top_with——顶层工作流只有一个调用方作业 deploy，lines 是它的那几行。
func topWith(lines ...string) string {
	out := "on: push\njobs:\n  deploy:\n"
	for _, line := range lines {
		out += "    " + line + "\n"
	}
	return out
}

// Python：test_caller_writings_are_rejected_with_the_reason
func TestUsesCallerWritingsAreRejectedWithTheReason(t *testing.T) {
	cases := []struct {
		lines  []string
		reason string
		files  []string
	}{
		{[]string{"uses: ./.github/workflows/called.yml", "runs-on: linux"}, "多写了：runs-on", []string{notCallable}},
		{[]string{"uses: ./.github/workflows/called.yml", "steps: [{run: x}]"}, "多写了：steps", []string{notCallable}},
		{[]string{"uses: ./.github/workflows/called.yml", "environment: prod"}, "多写了：environment", []string{notCallable}},
		{[]string{"uses: ${{ github.ref }}/.github/workflows/called.yml"}, "uses 里不能写表达式", []string{notCallable}},
		{[]string{"uses: called.yml"}, "uses 的写法不对", []string{notCallable}},
		{[]string{"uses: ./called.yml@main"}, "uses 的写法不对", []string{notCallable}},
		{[]string{"uses: octo/tools/.github/workflows/called.yml@refs/heads/main"}, "不能带 refs/ 前缀", []string{notCallable}},
		{[]string{"uses: ./.github/workflows/missing.yml"}, "找不到被调用的工作流", []string{notCallable}},
		{[]string{"uses: ./.github/workflows/second.yml"}, "second.yml 的 on.workflow_call：被调用的工作流要在 on 里写 workflow_call",
			[]string{usesCalled, notCallable}},
	}
	for _, c := range cases {
		_, err := compileTop(topWith(c.lines...), c.files...)
		wantWfErr(t, err, c.reason)
	}
	// 第一条：调用方作业能写的只有 name / uses / with / secrets / strategy / needs / if / permissions
	_, err := compileTop(topWith("uses: ./.github/workflows/called.yml", "runs-on: linux"), notCallable)
	wantWfErr(t, err, "只能写 name / uses")
}

// Python：test_with_errors
func TestUsesWithErrors(t *testing.T) {
	cases := []struct{ block, reason string }{
		{"    with:\n      nope: '1'\n", "with.nope：被调用的工作流没有声明这个输入"},
		{"    secrets:\n      token: x\n", "with 缺少必填的输入 target"},
	}
	for _, c := range cases {
		text := strings.Replace(usesTop, "      target: ${{ github.ref_name }}\n", "", 1)
		text = strings.Replace(text, "    secrets:\n      token: ${{ secrets.DEPLOY_TOKEN }}\n", c.block, 1)
		_, err := compileTop(text)
		wantWfErr(t, err, c.reason)
	}
}

// Python：test_secret_mapping_errors
func TestUsesSecretMappingErrors(t *testing.T) {
	cases := []struct{ block, reason string }{
		{"    secrets:\n      nope: x\n", "secrets.nope：被调用的工作流没有声明这个密钥"},
		{"    secrets:\n      extra: x\n", "secrets 缺少必填的密钥 token"},
		{"    secrets:\n      token: prefix-${{ secrets.DEPLOY_TOKEN }}\n", "只能传一个密钥本身"},
		{"    secrets:\n      token: ${{ secrets.A || secrets.B }}\n", "只能传一个密钥本身"},
		{"    secrets:\n      token: ${{ steps.x.outputs.y }}\n", "不可用的上下文"},
		{"    secrets: everything\n", "secrets 只能写 inherit 或映射"},
		{"    secrets:\n      token: [a, b]\n", "secrets.token 必须是字符串、数字或 true / false"},
	}
	for _, c := range cases {
		text := strings.Replace(usesTop, "    secrets:\n      token: ${{ secrets.DEPLOY_TOKEN }}\n", c.block, 1)
		_, err := compileTop(text)
		wantWfErr(t, err, c.reason)
	}
}

// Python：test_called_workflow_contract_errors
func TestUsesCalledWorkflowContractErrors(t *testing.T) {
	plainJob := "jobs:\n  build:\n    runs-on: linux\n    steps: [{run: x}]\n"
	cases := []struct{ called, reason string }{
		{"on: push\n" + plainJob, "要在 on 里写 workflow_call"},
		// on: workflow_call 这种简写：没有输入、密钥、输出，照常展开
		{"on: workflow_call\n" + plainJob, ""},
		{"on:\n  workflow_call:\n    inputs:\n      target:\n        type: text\n" + plainJob,
			"inputs.target.type 必填，只能是 boolean / number / string"},
		{"on:\n  workflow_call:\n    inputs:\n      target:\n        type: string\n    secrets:\n      token:\n        required: 'nope'\n" + plainJob,
			"secrets.token.required 必须是 true / false"},
		{"on:\n  workflow_call:\n    outputs:\n      version:\n        value: ${{ steps.x.outputs.y }}\n" + plainJob,
			"outputs.version.value 要写成"},
		{"on:\n  workflow_call:\n    outputs:\n      version:\n        value: ${{ jobs.nope.outputs.y }}\n" + plainJob,
			"outputs 指向了它里面不存在的作业"},
		{"on: workflow_call\njobs: []\n", "被调用的工作流缺 jobs"},
	}
	top := strings.Replace(usesTop, "      target: ${{ github.ref_name }}\n", "", 1)
	top = strings.Replace(top, "    secrets:\n      token: ${{ secrets.DEPLOY_TOKEN }}\n", "", 1)
	for i, c := range cases {
		compiled, err := compileTop(top, c.called)
		if c.reason == "" {
			if err != nil {
				t.Fatalf("用例 %d：on: workflow_call 的简写应照常展开，得到 %v", i, err)
			}
			var deploy []string
			for _, key := range usesJobKeys(compiled) {
				if strings.HasPrefix(key, "deploy/") {
					deploy = append(deploy, key)
				}
			}
			if !slices.Equal(deploy, []string{"deploy/build"}) {
				t.Errorf("用例 %d：展开出来的作业 %v", i, deploy)
			}
			continue
		}
		wantWfErr(t, err, c.reason)
	}
}

// Python：test_cycle_and_depth_are_rejected
func TestUsesCycleAndDepthAreRejected(t *testing.T) {
	// 成环 / 层数的检查先于输入与密钥的核对，但顶层工作流里不写 with / secrets 才走得到那一步
	bare := strings.Replace(usesTop, "    with:\n      target: ${{ github.ref_name }}\n", "", 1)
	bare = strings.Replace(bare, "    secrets:\n      token: ${{ secrets.DEPLOY_TOKEN }}\n", "", 1)
	selfCall := "on: workflow_call\njobs:\n  build:\n    uses: ./.github/workflows/called.yml\n"
	_, err := compileTop(bare, selfCall)
	wantWfErr(t, err, "成环")
	// a → b → a
	a := "on: workflow_call\njobs:\n  build:\n    uses: ./.github/workflows/second.yml\n"
	b := "on: workflow_call\njobs:\n  build:\n    uses: ./.github/workflows/called.yml\n"
	if _, err = compileTop(bare, a, b); err == nil {
		t.Fatal("a → b → a 应报成环")
	} else {
		wantWfErr(t, err, "成环")
	}
	// 顶层 + 最多 9 层被调用的工作流：第 10 层不再展开
	chain := "on: workflow_call\njobs:\n  build:\n    uses: ./.github/workflows/{next}.yml\n"
	files := map[string]string{".github/workflows/called.yml": strings.ReplaceAll(chain, "{next}", "l2")}
	for n := 2; n <= 13; n++ {
		files[fmt.Sprintf(".github/workflows/l%d.yml", n)] = strings.ReplaceAll(chain, "{next}", fmt.Sprintf("l%d", n+1))
	}
	load := func(string, *string) (*Dict, error) {
		out := NewDict()
		for name, content := range files {
			out.Set(name, content)
		}
		return out, nil
	}
	_, err = compileTopDoc(bare, load)
	wantWfErr(t, err, "嵌套超过 9 层")
	// 正好 10 层（顶层 + called、l2 … l9）是允许的
	files[".github/workflows/l9.yml"] = "on: workflow_call\njobs:\n  leaf:\n    runs-on: linux\n    steps: [{run: x}]\n"
	compiled, err := compileTopDoc(bare, load)
	if err != nil {
		t.Fatalf("正好 10 层应能编译：%v", err)
	}
	// 键 = 调用方作业 / 被调用的工作流里的作业：deploy + 8 层 build + leaf
	var deep []string
	for _, job := range compiled.Jobs {
		if strings.HasPrefix(job.Key, "deploy/") {
			deep = append(deep, job.Key)
		}
	}
	if want := []string{"deploy/" + strings.Repeat("build/", 8) + "leaf"}; !slices.Equal(deep, want) {
		t.Errorf("10 层的作业键：得到 %v，应为 %v", deep, want)
	}
}

// Python：test_at_most_fifty_distinct_called_workflows
func TestUsesAtMostFiftyDistinctCalledWorkflows(t *testing.T) {
	const leaf = "on: workflow_call\njobs:\n  build:\n    runs-on: linux\n    steps: [{run: x}]\n"
	files := NewDict()
	var jobs strings.Builder
	for n := 0; n < 60; n++ {
		files.Set(fmt.Sprintf(".github/workflows/w%d.yml", n), leaf)
	}
	for n := 0; n < 51; n++ {
		fmt.Fprintf(&jobs, "  call%d:\n    uses: ./.github/workflows/w%d.yml\n", n, n)
	}
	_, err := compileTopDoc("on: push\njobs:\n"+jobs.String(), func(string, *string) (*Dict, error) {
		return files, nil
	})
	wantWfErr(t, err, "最多调用 50 个不同的工作流")
}

// Python：test_ingress_failure_becomes_a_startup_error
func TestUsesIngressFailureBecomesAStartupError(t *testing.T) {
	_, err := compileTopDoc(usesTop, func(string, *string) (*Dict, error) {
		return nil, errors.New("接入层没应答")
	})
	wantWfErr(t, err, "jobs.deploy.uses 取不到被调用的工作流：接入层没应答")
}

// Python：test_fetch_request_propagates_for_the_caller_to_fill
func TestUsesFetchRequestPropagatesForTheCallerToFill(t *testing.T) {
	var asked []askedRepoRef
	_, err := compileTopDoc(usesTop, func(repo string, ref *string) (*Dict, error) {
		asked = append(asked, askedRepoRef{repo, ref})
		return nil, &WorkflowFetch{Repo: repo, Ref: ref}
	})
	var want *WorkflowFetch
	if !errors.As(err, &want) {
		t.Fatalf("想要 WorkflowFetch，得到 %v", err)
	}
	if want.Repo != usesRepo || want.Ref == nil || *want.Ref != usesSHA {
		t.Errorf("WorkflowFetch 应带着 %s@%s：得到 %+v", usesRepo, usesSHA, want)
	}
	if len(asked) != 1 || asked[0].repo != usesRepo || asked[0].ref == nil || *asked[0].ref != usesSHA {
		t.Errorf("应先向接入层要 %s@%s：%+v", usesRepo, usesSHA, asked)
	}
}
