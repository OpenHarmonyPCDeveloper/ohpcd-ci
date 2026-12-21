package runs

// 建 run 时存下来的工作流路径过的是 domain.workflowstate 的那一份规则（规则只有一份：工作流的停用状态按这个
// 路径记，两边必须算出同一个键）。原实现的单元测试里要调 runs 包的两处断言落在这里；
// 其余用例（取值、路径的问题各怎么说）在 domain/workflowstate_test.go。

import (
	"strings"
	"testing"
)

// Python：test_the_key_is_normalized_the_same_way_everywhere 的最后一行
func TestWorkflowPathArgNormalizesLikeTheWorkflowStateKey(t *testing.T) {
	// 建 run 时存下来的 workflow_path 也过了规范化：去首尾空白、反斜杠当正斜杠
	got, err := workflowPathArg(" .github\\workflows\\ci.yml ")
	if err != nil {
		t.Fatalf("workflowPathArg：%v", err)
	}
	if got != ".github/workflows/ci.yml" {
		t.Errorf("规范化之后是 %q", got)
	}
}

// Python：test_bad_paths_say_why 的后半段——不合规的路径让建 run 报 422。
// （None 与 42 两种写法在 Go 里传不进字符串参数，那两条只在 domain 的测试里核对。）
func TestWorkflowPathArgRejectsBadPaths(t *testing.T) {
	for _, path := range []string{
		"", "   ", strings.Repeat("x", 197) + ".yml",
		"/ci.yml", "../ci.yml", "a/../b/ci.yml",
		"ci.txt", "ci", "ci.yml.bak",
		"a b/ci.yml", "a\tb/ci.yml", "a\x00b/ci.yml",
	} {
		if _, err := workflowPathArg(path); !brIsValidation(err) {
			t.Errorf("路径 %q 不合规，应报 422，得到 %v", path, err)
		}
	}
}
