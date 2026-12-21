package depcheck

import (
	"errors"
	"io/fs"
	"os"
	"path/filepath"
	"strings"
	"testing"
)

// envInterfaceDoc 指出「内核的代码接口」清单的位置；没有设置时用内核仓库里的位置。
const envInterfaceDoc = "OHPCD_KERNEL_INTERFACE_DOC"

// TestRepository 用内核仓库的「内核的代码接口」清单检查本仓库自己的导入。
func TestRepository(t *testing.T) {
	root := repoRoot(t)
	checkRepository(t, root, kernelInterfaceDoc(t, root))
}

// checkRepository 收集 root 下全部非测试文件的导入并检查，有违反项就判失败。
func checkRepository(t *testing.T, root string, doc []byte) {
	t.Helper()
	imports, err := CollectImports(root)
	if err != nil {
		t.Fatalf("收集本仓库的导入: %v", err)
	}
	violations := Check(imports, KernelImports(doc), moduleName(t, root))
	if len(violations) == 0 {
		return
	}
	lines := make([]string, len(violations))
	for i, v := range violations {
		lines[i] = v.String()
	}
	t.Fatalf("本仓库的导入有 %d 处违反：\n%s", len(violations), strings.Join(lines, "\n"))
}

// kernelInterfaceDoc 读「内核的代码接口」清单。清单的位置优先取环境变量，没有时用仓库同级的内核仓库；
// 默认位置上没有清单说明同级的目录里没有内核仓库，这时跳过检查。
func kernelInterfaceDoc(t *testing.T, root string) []byte {
	t.Helper()
	name := os.Getenv(envInterfaceDoc)
	if name == "" {
		name = filepath.Join(root, "..", "ohpcd-kernel", "docs", "kernel-code-interface.md")
	}
	doc, err := os.ReadFile(name)
	switch {
	case err == nil:
	case errors.Is(err, fs.ErrNotExist) && os.Getenv(envInterfaceDoc) == "":
		t.Skipf("找不到内核的代码接口清单 %s（同级的目录里没有内核仓库），本仓库的依赖检查没有做", name)
	default:
		t.Fatalf("读不到内核的代码接口清单 %s: %v", name, err)
	}
	return doc
}

// repoRoot 从测试的工作目录向上找到带 go.mod 的目录。
func repoRoot(t *testing.T) string {
	t.Helper()
	dir, err := os.Getwd()
	if err != nil {
		t.Fatal(err)
	}
	for {
		if _, err := os.Stat(filepath.Join(dir, "go.mod")); err == nil {
			return dir
		}
		parent := filepath.Dir(dir)
		if parent == dir {
			t.Fatal("从测试的工作目录向上找不到 go.mod")
		}
		dir = parent
	}
}

// moduleName 读 go.mod 里的模块名。
func moduleName(t *testing.T, root string) string {
	t.Helper()
	data, err := os.ReadFile(filepath.Join(root, "go.mod"))
	if err != nil {
		t.Fatal(err)
	}
	for _, line := range strings.Split(string(data), "\n") {
		if name, ok := strings.CutPrefix(line, "module "); ok {
			return strings.TrimSpace(name)
		}
	}
	t.Fatal("go.mod 里没有 module 行")
	return ""
}
