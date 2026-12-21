package runs

// 工作流级 concurrency（并发组）：写法的校验（编译期）与建 run 时的求值——Python
// 原实现的单元测试「工作流级 concurrency」一节的移植。不连库。
//
// 与 Python 版的出入：Python 用 pytest.raises(match=…) 匹配报错文案，这里按子串断言（用到的匹配串
// 按子串找结论相同）。

import (
	"strings"
	"testing"
)

// concurrencyOf：Python 的 concurrency_of——把一段 `concurrency:` 的值编译出来（包进最小 workflow）。
func concurrencyOf(text string) (*Concurrency, error) {
	w, err := tryCompile("on: push\nconcurrency: " + text + "\njobs:\n  build:\n    runs-on: linux\n" +
		"    steps: [{run: x}]\n")
	if err != nil {
		return nil, err
	}
	return w.Concurrency, nil
}

// cGitHub：Python 的 GITHUB——建 run 时 github 上下文的最小样本。
func cGitHub() *Dict {
	return newDict("ref", "refs/heads/main", "ref_name", "Main", "event_name", "push")
}

// wantConcurrency：断言 (group, cancel-in-progress, queue) 三个值——Python 的元组相等。
func wantConcurrency(t *testing.T, what string, c *Concurrency, group string, cancel any, queue string) {
	t.Helper()
	if c == nil {
		t.Fatalf("%s：没有编译出并发组，想要组名 %q", what, group)
	}
	if c.Group != group || c.CancelInProgress != cancel || c.Queue != queue {
		t.Errorf("%s：(group, cancel-in-progress, queue) = (%q, %v, %q)，想要 (%q, %v, %q)",
			what, c.Group, c.CancelInProgress, c.Queue, group, cancel, queue)
	}
}

// cSettings：建 run 时的求值（Python 的 wf.concurrency_settings(c, github=…, inputs={})）。
func cSettings(c *Concurrency, github *Dict) (string, bool, error) {
	return ConcurrencySettings(c, github, NewDict(), nil)
}

// Python：test_concurrency_string_is_the_group_name_shorthand
func TestConcurrencyStringIsTheGroupNameShorthand(t *testing.T) {
	c, err := concurrencyOf("deploy")
	if err != nil {
		t.Fatalf("concurrency: deploy 编译不过：%v", err)
	}
	wantConcurrency(t, "字符串简写", c, "deploy", false, "single")
	wantJSON(t, "to_dict()", c.ToDict(),
		newDict("group", "deploy", "cancel-in-progress", false, "queue", "single"))
}

// Python：test_concurrency_mapping_keeps_queue_and_cancel_flag
func TestConcurrencyMappingKeepsQueueAndCancelFlag(t *testing.T) {
	c, err := concurrencyOf("{group: deploy, cancel-in-progress: true}")
	if err != nil {
		t.Fatalf("concurrency（cancel-in-progress: true）：%v", err)
	}
	wantConcurrency(t, "cancel-in-progress: true", c, "deploy", true, "single")
	c, err = concurrencyOf("{group: deploy, queue: max}")
	if err != nil {
		t.Fatalf("concurrency（queue: max）：%v", err)
	}
	if c.CancelInProgress != false || c.Queue != "max" {
		t.Errorf("(cancel-in-progress, queue) = (%v, %q)，想要 (false, \"max\")", c.CancelInProgress, c.Queue)
	}
	// 表达式原样留着，建 run 时求值
	c, err = concurrencyOf("{group: '${{ github.ref_name }}', 'cancel-in-progress': '${{ github.ref }}'}")
	if err != nil {
		t.Fatalf("concurrency（表达式）：%v", err)
	}
	if c.Group != "${{ github.ref_name }}" || c.CancelInProgress != "${{ github.ref }}" {
		t.Errorf("(group, cancel-in-progress) = (%q, %v)，表达式应原样留着", c.Group, c.CancelInProgress)
	}
}

// Python：test_no_concurrency_means_none
func TestNoConcurrencyMeansNone(t *testing.T) {
	if c := compileText(t, helloWorkflow).Concurrency; c != nil {
		t.Errorf("没写 concurrency 的话不该有并发组，得到 %+v", c)
	}
}

// Python：test_concurrency_rejected_writings
func TestConcurrencyRejectedWritings(t *testing.T) {
	for _, c := range []struct{ text, why string }{
		{"3", "必须是字符串（组名）或映射"},
		{"{}", "group 必填"},
		{"''", "group 必须是非空字符串"},
		{"{group: a, cancel: true}", "不认识的键：cancel"},
		{"{group: a, queue: unlimited}", "queue 必须是 single 或 max"},
		{"{group: a, 'cancel-in-progress': 1}", "cancel-in-progress 必须是 true / false 或表达式"},
		{"{group: a, 'cancel-in-progress': '  '}", "cancel-in-progress 必须是 true / false 或表达式"},
		// GitHub：queue: max 与 cancel-in-progress: true 不能同用（工作流校验错误）
		{"{group: a, queue: max, 'cancel-in-progress': true}", "不能与 cancel-in-progress: true 同用"},
		// 组名的表达式只能用 github / inputs / vars
		{"${{ matrix.os }}", "concurrency.group"},
		{"${{ needs.build.outputs.g }}", "concurrency.group"},
		{"${{ secrets.env }}", "concurrency.group"},
		{"${{ github.ref_name }", "concurrency.group"},
	} {
		_, err := concurrencyOf(c.text)
		if _, line, ok := wfErrorIs(t, err, c.why); !ok {
			t.Errorf("concurrency: %q：想要 WorkflowError（文案含 %q），%s", c.text, c.why, line)
		}
	}
}

// Python：test_job_level_concurrency_is_rejected_with_a_reason
func TestJobLevelConcurrencyIsRejectedWithAReason(t *testing.T) {
	_, err := tryOne("  build:\n    runs-on: linux\n    concurrency: deploy\n    steps: [{run: x}]\n")
	wantWfErr(t, err, "jobs.build.concurrency 暂不支持")
}

// Python：test_concurrency_cancel_flag_expression_is_limited_to_the_same_contexts
func TestConcurrencyCancelFlagExpressionIsLimitedToTheSameContexts(t *testing.T) {
	for _, text := range []string{
		"{group: a, 'cancel-in-progress': '${{ matrix.flag }}'}",
		"{group: a, 'cancel-in-progress': 'matrix.flag'}",
	} {
		_, err := concurrencyOf(text)
		wantWfErr(t, err, "cancel-in-progress")
	}
}

// Python：test_concurrency_settings_none_without_group
func TestConcurrencySettingsNoneWithoutGroup(t *testing.T) {
	group, cancel, err := cSettings(nil, cGitHub())
	if err != nil || group != "" || cancel {
		t.Errorf("没有并发组：得到 (%q, %v, %v)，想要什么都没有", group, cancel, err)
	}
}

// Python：test_concurrency_settings_evaluates_the_group_and_lowercases_it
func TestConcurrencySettingsEvaluatesTheGroupAndLowercasesIt(t *testing.T) {
	c, err := concurrencyOf("{group: '${{ github.ref_name }}-deploy'}")
	if err != nil {
		t.Fatalf("concurrency：%v", err)
	}
	if group, cancel, err := cSettings(c, cGitHub()); err != nil || group != "main-deploy" || cancel {
		t.Errorf("组名里的表达式：得到 (%q, %v, %v)，想要 (\"main-deploy\", false)", group, cancel, err)
	}
	// 字面量组名也不分大小写
	c, err = concurrencyOf("Prod-Deploy")
	if err != nil {
		t.Fatalf("concurrency: Prod-Deploy：%v", err)
	}
	if group, cancel, err := cSettings(c, cGitHub()); err != nil || group != "prod-deploy" || cancel {
		t.Errorf("字面量组名：得到 (%q, %v, %v)，想要 (\"prod-deploy\", false)", group, cancel, err)
	}
}

// Python：test_concurrency_settings_cancel_in_progress_expression
func TestConcurrencySettingsCancelInProgressExpression(t *testing.T) {
	c, err := concurrencyOf("{group: deploy, 'cancel-in-progress': '${{ github.ref == ''refs/heads/main'' }}'}")
	if err != nil {
		t.Fatalf("concurrency：%v", err)
	}
	if _, cancel, err := cSettings(c, cGitHub()); err != nil || !cancel {
		t.Errorf("推到 main：cancel-in-progress = %v（%v），想要 true", cancel, err)
	}
	other := newDict("ref", "refs/heads/dev", "ref_name", "Main", "event_name", "push")
	if _, cancel, err := cSettings(c, other); err != nil || cancel {
		t.Errorf("推到 dev：cancel-in-progress = %v（%v），想要 false", cancel, err)
	}
	// 整个值就是一个表达式：按表达式的原值判真假（`${{ false }}` 是假，不是非空字符串）
	c, err = concurrencyOf("{group: deploy, 'cancel-in-progress': '${{ false }}'}")
	if err != nil {
		t.Fatalf("concurrency（${{ false }}）：%v", err)
	}
	if _, cancel, err := cSettings(c, cGitHub()); err != nil || cancel {
		t.Errorf("${{ false }}：cancel-in-progress = %v（%v），想要 false", cancel, err)
	}
	// 不带 ${{ }} 的字符串整个当表达式
	c, err = concurrencyOf("{group: deploy, 'cancel-in-progress': 'github.event_name == ''push'''}")
	if err != nil {
		t.Fatalf("concurrency（不带 ${{ }} 的表达式）：%v", err)
	}
	if _, cancel, err := cSettings(c, cGitHub()); err != nil || !cancel {
		t.Errorf("github.event_name == 'push'：cancel-in-progress = %v（%v），想要 true", cancel, err)
	}
}

// Python：test_concurrency_settings_rejects_a_group_that_evaluates_to_nothing
func TestConcurrencySettingsRejectsAGroupThatEvaluatesToNothing(t *testing.T) {
	c, err := concurrencyOf("${{ inputs.nothing }}")
	if err != nil {
		t.Fatalf("concurrency：%v", err)
	}
	_, _, err = cSettings(c, cGitHub())
	wantWfErr(t, err, "求出来是空的")
}

// Python：test_concurrency_settings_rejects_an_overlong_group
func TestConcurrencySettingsRejectsAnOverlongGroup(t *testing.T) {
	// 上限按求值之后的组名算：这里求出来是 280 个字符（超过上限 256）
	c, err := concurrencyOf(strings.Repeat("${{ github.ref_name }}", 70))
	if err != nil {
		t.Fatalf("concurrency：%v", err)
	}
	if c == nil {
		t.Fatal("写法上合法，应编译出并发组")
	}
	_, _, err = cSettings(c, cGitHub())
	wantWfErr(t, err, "超过")
}

// Python：test_concurrency_settings_rejects_queue_max_with_a_true_cancel_flag
func TestConcurrencySettingsRejectsQueueMaxWithATrueCancelFlag(t *testing.T) {
	// 写法上合法（表达式），求出来 cancel-in-progress 为真时仍然不允许
	c, err := concurrencyOf("{group: deploy, queue: max, 'cancel-in-progress': '${{ true }}'}")
	if err != nil {
		t.Fatalf("concurrency：%v", err)
	}
	_, _, err = cSettings(c, cGitHub())
	wantWfErr(t, err, "不能与 cancel-in-progress: true 同用")
}
