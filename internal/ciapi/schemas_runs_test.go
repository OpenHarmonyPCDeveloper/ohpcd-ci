package ciapi

// 与 runs 包的两条请求体契约（原实现的单元测试里「API 契约」一节的移植）：
// 事件名枚举与编译器认的事件名是同一份；workflow 的 path 只要是仓库内的相对路径就收、越界的拒绝。

import (
	"testing"

	"github.com/OpenHarmonyPCDeveloper/ohpcd-ci/internal/control/runs"
	"github.com/OpenHarmonyPCDeveloper/ohpcd-kernel/py"
)

func TestRunEventNameLiteralMatchesWorkflowEventNames(t *testing.T) {
	// 两边各写一遍，这里盯着
	var choices []string
	for _, f := range runEventBody.Fields {
		if f.Name == "name" {
			choices = append(choices, f.Type.Choices...)
		}
	}
	if len(choices) == 0 {
		t.Fatal("RunEventBody.name 不是枚举")
	}
	if len(choices) != len(runs.EventNames) {
		t.Fatalf("RunEventBody.name 的枚举有 %d 个值，编译器认的事件名有 %d 个", len(choices), len(runs.EventNames))
	}
	for _, c := range choices {
		if !runs.EventNames[c] {
			t.Errorf("RunEventBody.name 接受 %q，但编译器不认这个事件", c)
		}
	}
	if _, issues := runEventBody.Validate(py.NewOD("delivery_id", "d1", "name", "check_run")); len(issues) == 0 {
		t.Fatal("RunEventBody 接受了 name=check_run")
	}
	out, issues := runEventBody.Validate(py.NewOD("delivery_id", "d1", "name", "push"))
	if len(issues) != 0 {
		t.Fatalf("RunEventBody 拒绝了 name=push：%v", issues)
	}
	if got, _ := out.Get("name"); got != "push" {
		t.Fatalf("校验后的 name = %v，想要 push", got)
	}
}

func TestWorkflowPathAcceptsAnyInRepoRelativePath(t *testing.T) {
	// 不绑死目录约定（AtomGit 的 workflow 目录待核实），只要是仓库内的相对路径就收。
	for _, path := range []string{"ci.yml", ".github/workflows/ci.yml", ".atomgit/workflows/a.b/c.yaml", "nested/dir/x"} {
		out, issues := runWorkflowBody.Validate(py.NewOD("path", path, "content", "on: push\n"))
		if len(issues) != 0 {
			t.Errorf("path=%q 被拒绝：%v", path, issues)
			continue
		}
		if got, _ := out.Get("path"); got != path {
			t.Errorf("校验后的 path = %q，想要 %q", got, path)
		}
	}
}

func TestWorkflowPathRejectsEscapeAndJunk(t *testing.T) {
	// path 进幂等键、进页面、进回写：穿越段、绝对路径、反斜杠、空白一律 422。
	for _, path := range []string{"../x.yml", "/etc/x.yml", "a/../b.yml", "a/./b.yml", "a//b.yml", "a\\b.yml", "a b.yml", "a\nb", ""} {
		if _, issues := runWorkflowBody.Validate(py.NewOD("path", path, "content", "on: push\n")); len(issues) == 0 {
			t.Errorf("path=%q 被接受", path)
		}
	}
	// 缺省值也要过同一个校验器（缺省是合法路径）
	out, issues := runWorkflowBody.Validate(py.NewOD("content", "on: push\n"))
	if len(issues) != 0 {
		t.Fatalf("缺省的 path 被拒绝：%v", issues)
	}
	if got, _ := out.Get("path"); got != ".github/workflows/ci.yml" {
		t.Fatalf("缺省的 path = %q，想要 .github/workflows/ci.yml", got)
	}
}
