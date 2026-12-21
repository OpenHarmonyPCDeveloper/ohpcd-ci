// Package depcheck 检查一个目录树里的 Go 导入有没有越过仓库之间的约定。
//
// 用法分三步：CollectImports 收集导入表，KernelImports 从「内核的代码接口」清单里取出允许引用的
// 内核包，Check 再按三条规则检查。对本仓库自身的检查见 repo_test.go。只用标准库。
package depcheck

import (
	"fmt"
	"go/parser"
	"go/token"
	"io/fs"
	"path"
	"path/filepath"
	"regexp"
	"sort"
	"strconv"
	"strings"
)

// KernelModule 是内核仓库的模块名；shortKernelModule 是清单里省略了前面的域与组织名的写法。
const (
	orgPrefix         = "github.com/OpenHarmonyPCDeveloper/"
	shortKernelModule = "ohpcd-kernel"
	KernelModule      = orgPrefix + shortKernelModule
)

// 三条规则的名字。
const (
	// RuleKernelNotListed：引用的内核包不在「内核的代码接口」清单里。
	RuleKernelNotListed = "kernel-not-listed"
	// RuleForeignInternal：引用了别的模块的 internal 包。
	RuleForeignInternal = "foreign-internal"
	// RulePgtestOutsideTest：非 _test.go 的文件引用了 pgtest。
	RulePgtestOutsideTest = "pgtest-outside-test"
)

// RuleDescriptions 说明每条规则查什么。
var RuleDescriptions = map[string]string{
	RuleKernelNotListed:   "引用的内核包不在「内核的代码接口」清单里",
	RuleForeignInternal:   "引用了别的模块的 internal 包",
	RulePgtestOutsideTest: "非 _test.go 的文件引用了 pgtest",
}

// Imports 是导入路径到引用它的文件的映射。文件路径相对于所查的目录，用斜杠分隔，已排序。
type Imports map[string][]string

// ImportSet 是一组导入路径。
type ImportSet map[string]bool

// Violation 是一条违反项。
type Violation struct {
	Rule   string   // 规则名
	Import string   // 违规的导入路径
	Files  []string // 引用它的文件，写法同 Imports
}

// String 把违反项写成一行：规则名、说明、导入路径和引用它的文件。
func (v Violation) String() string {
	return fmt.Sprintf("[%s] %s：%s（%s）", v.Rule, RuleDescriptions[v.Rule], v.Import, strings.Join(v.Files, "、"))
}

// CollectImports 遍历 root 目录树下所有不是 _test.go 的 .go 文件，收集导入路径到文件列表的映射。
// 不进 vendor、testdata 和名字以 . 或 _ 开头的目录。文件不用能编译，只读导入声明。
func CollectImports(root string) (Imports, error) {
	imports := Imports{}
	err := filepath.WalkDir(root, func(name string, entry fs.DirEntry, err error) error {
		if err != nil {
			return err
		}
		if entry.IsDir() {
			if name != root && skippedDir(entry.Name()) {
				return fs.SkipDir
			}
			return nil
		}
		if !strings.HasSuffix(name, ".go") || strings.HasSuffix(name, "_test.go") {
			return nil
		}
		file, err := parser.ParseFile(token.NewFileSet(), name, nil, parser.ImportsOnly)
		if err != nil {
			return fmt.Errorf("读不出 %s 的导入声明: %w", relative(name, root), err)
		}
		for _, spec := range file.Imports {
			imported, err := strconv.Unquote(spec.Path.Value)
			if err != nil {
				return fmt.Errorf("读不出 %s 的导入声明: %w", relative(name, root), err)
			}
			imports[imported] = append(imports[imported], relative(name, root))
		}
		return nil
	})
	if err != nil {
		return nil, err
	}
	for imported := range imports {
		sort.Strings(imports[imported])
	}
	return imports, nil
}

// KernelImports 从「内核的代码接口」清单的内容里取出允许引用的内核包，不看清单的版式。清单里的路径有两种写法：
// 完整的导入路径（内核模块名加斜杠开头），或者按内核仓库那份文档的约定省略了前面的域与组织名（ohpcd-kernel/...）。
func KernelImports(doc []byte) ImportSet {
	allowed := ImportSet{}
	for _, run := range importPathRun.FindAllString(string(doc), -1) {
		// 清单是一份文档：句末的句点、多写的斜杠不属于导入路径
		run = strings.TrimRight(run, "/.")
		switch {
		case strings.HasPrefix(run, KernelModule+"/"):
		case strings.HasPrefix(run, shortKernelModule+"/"):
			run = orgPrefix + run
		default:
			continue
		}
		allowed[run] = true
	}
	return allowed
}

// Check 按三条规则检查导入表，返回违反项：按规则的先后排，同一条规则里按导入路径排。
//
//  1. 引用的内核包要在允许集合里。内核包是导入路径等于内核模块名、或者以它加斜杠开头的包。
//  2. 不引用别的模块的 internal 包：导入路径里有一节是 internal，而它前面那一段不属于本模块。
//     本模块自己的 internal 包不算。
//  3. 导入路径最后一节是 pgtest 的包只能由 _test.go 文件引用。导入表里没有测试文件，所以一出现就是违反。
func Check(imports Imports, allowed ImportSet, module string) []Violation {
	imported := make([]string, 0, len(imports))
	for name := range imports {
		imported = append(imported, name)
	}
	sort.Strings(imported)

	var violations []Violation
	for _, rule := range rules {
		for _, name := range imported {
			if rule.broken(name, allowed, module) {
				violations = append(violations, Violation{Rule: rule.name, Import: name, Files: imports[name]})
			}
		}
	}
	return violations
}

// rules 按先后列出三条规则。broken 报告一个导入路径是否违反这条规则。
var rules = []struct {
	name   string
	broken func(imported string, allowed ImportSet, module string) bool
}{
	{RuleKernelNotListed, kernelNotListed},
	{RuleForeignInternal, foreignInternal},
	{RulePgtestOutsideTest, pgtestOutsideTest},
}

func kernelNotListed(imported string, allowed ImportSet, module string) bool {
	return inModule(imported, KernelModule) && !allowed[imported]
}

func foreignInternal(imported string, allowed ImportSet, module string) bool {
	parts := strings.Split(imported, "/")
	for i, part := range parts {
		if part == "internal" && !inModule(strings.Join(parts[:i], "/"), module) {
			return true
		}
	}
	return false
}

func pgtestOutsideTest(imported string, allowed ImportSet, module string) bool {
	return path.Base(imported) == "pgtest"
}

// inModule 报告一个导入路径是否属于 module：等于模块名，或者以模块名加斜杠开头。
func inModule(imported, module string) bool {
	return imported == module || strings.HasPrefix(imported, module+"/")
}

// skippedDir 报告一个目录是否不在检查范围内。
func skippedDir(name string) bool {
	if name == "vendor" || name == "testdata" {
		return true
	}
	return strings.HasPrefix(name, ".") || strings.HasPrefix(name, "_")
}

// relative 把 name 写成相对于 root 的路径，用斜杠分隔。
func relative(name, root string) string {
	rel, err := filepath.Rel(root, name)
	if err != nil {
		return filepath.ToSlash(name)
	}
	return filepath.ToSlash(rel)
}

// importPathRun 是导入路径的写法：字母、数字和 /、-、_、. 组成的一串。
var importPathRun = regexp.MustCompile(`[A-Za-z0-9/._-]+`)
