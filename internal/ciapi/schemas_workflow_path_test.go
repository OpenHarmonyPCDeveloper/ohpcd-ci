package ciapi

import "testing"

// RunWorkflowBody 的字段级校验器：workflow_path 必须是相对路径（从内核的同名测试挪来：校验器在 CI 的请求体模型里）。
func TestWorkflowPathIsRelative(t *testing.T) {
	for _, s := range []string{".github/workflows/ci.yml", "a/b.yml", "中文/文件.yml", "a-b_c.d/e.yaml"} {
		if err := workflowPathIsRelative(s); err != nil {
			t.Errorf("%q 应当通过：%v", s, err)
		}
	}
	for _, s := range []string{"/abs.yml", "a//b", "./a", "a/./b", "../x", "a/../b", "a/", "a b", "a\tb", "a\\b", "a\nb", "\x00", "a\u00a0b"} {
		if err := workflowPathIsRelative(s); err == nil {
			t.Errorf("%q 应当被拒", s)
		}
	}
}
