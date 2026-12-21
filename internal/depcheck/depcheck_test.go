package depcheck

import (
	"os"
	"path/filepath"
	"reflect"
	"testing"
)

// 夹具里的源码树属于这个模块。
const fixtureModule = "github.com/OpenHarmonyPCDeveloper/ohpcd-ci"

func TestCollectImports(t *testing.T) {
	got, err := CollectImports(filepath.Join("testdata", "tree"))
	if err != nil {
		t.Fatal(err)
	}
	want := Imports{
		"github.com/OpenHarmonyPCDeveloper/ohpcd-ci/internal/own":       {"allowed.go"},
		"github.com/OpenHarmonyPCDeveloper/ohpcd-kernel/kernel/allowed": {"allowed.go"},
		// 同一个包被两个文件引用。被跳过的目录（vendor、testdata、_skip、.hidden）里的文件和
		// everything_test.go 都没有收进来
		"github.com/OpenHarmonyPCDeveloper/ohpcd-kernel/kernel/not-listed": {"kernel_not_listed.go", "sub/also_not_listed.go"},
		"example.com/other/db/pgtest":                                      {"pgtest.go"},
		"example.com/other/internal/hidden":                                {"foreign_internal.go"},
	}
	if !reflect.DeepEqual(got, want) {
		t.Fatalf("收集到的导入不对\n得到：%v\n想要：%v", got, want)
	}
}

func TestCollectImportsMissingDir(t *testing.T) {
	if _, err := CollectImports(filepath.Join("testdata", "no-such-dir")); err == nil {
		t.Fatal("目录不存在时应当返回错误")
	}
}

// TestKernelImports 从夹具清单里取内核包：认完整的导入路径（夹具清单用的是这种写法），不看版式，重复的算一个。
func TestKernelImports(t *testing.T) {
	want := ImportSet{
		"github.com/OpenHarmonyPCDeveloper/ohpcd-kernel/kernel/allowed": true,
		"github.com/OpenHarmonyPCDeveloper/ohpcd-kernel/kernel/second":  true,
		"github.com/OpenHarmonyPCDeveloper/ohpcd-kernel/kernel/third":   true,
	}
	if got := KernelImports(fixtureDoc(t)); !reflect.DeepEqual(got, want) {
		t.Fatalf("清单里取出的内核包不对\n得到：%v\n想要：%v", got, want)
	}
}

// TestKernelImportsShortForm 清单里的路径省略了前面的域与组织名时（内核仓库那份文档的约定：ohpcd-kernel/...）也认；
// 别的仓库的路径不算。
func TestKernelImportsShortForm(t *testing.T) {
	doc := []byte("| `ohpcd-kernel/control/api` | 接口层 |\n| ohpcd-kernel/py. | 句末的句点 |\n| `ohpcd-ci/control/api` | 别的仓库 |\n")
	want := ImportSet{KernelModule + "/control/api": true, KernelModule + "/py": true}
	if got := KernelImports(doc); !reflect.DeepEqual(got, want) {
		t.Fatalf("清单里取出的内核包不对\n得到：%v\n想要：%v", got, want)
	}
}

func TestKernelImportsEmptyDoc(t *testing.T) {
	if got := KernelImports(nil); len(got) != 0 {
		t.Fatalf("空的清单里不应当取出内核包，得到：%v", got)
	}
}

// TestCheck 逐条测三条规则的「报」和「不报」。
func TestCheck(t *testing.T) {
	allowed := ImportSet{"github.com/OpenHarmonyPCDeveloper/ohpcd-kernel/kernel/allowed": true}
	files := []string{"a.go"}

	cases := []struct {
		name    string
		imports Imports
		want    []Violation
	}{
		// 规则一：引用的内核包要在清单里
		{"清单里的内核包不报", Imports{"github.com/OpenHarmonyPCDeveloper/ohpcd-kernel/kernel/allowed": files}, nil},
		{"不在清单里的内核包要报", Imports{"github.com/OpenHarmonyPCDeveloper/ohpcd-kernel/kernel/not-listed": files},
			[]Violation{{RuleKernelNotListed, "github.com/OpenHarmonyPCDeveloper/ohpcd-kernel/kernel/not-listed", files}}},
		{"内核模块名本身不在清单里，引用它也要报", Imports{KernelModule: files},
			[]Violation{{RuleKernelNotListed, KernelModule, files}}},
		{"标准库和第三方的包不受这条规则约束", Imports{"fmt": files, "example.com/thirdparty/pkg": files}, nil},
		{"名字相近的别的模块不算内核包", Imports{"github.com/OpenHarmonyPCDeveloper/ohpcd-kernel-extra/pkg": files}, nil},

		// 规则二：不引用别的模块的 internal 包
		{"本模块自己的 internal 包不报", Imports{
			"github.com/OpenHarmonyPCDeveloper/ohpcd-ci/internal/own":                 files,
			"github.com/OpenHarmonyPCDeveloper/ohpcd-ci/internal/own/internal/nested": files,
		}, nil},
		{"别的模块的 internal 包要报", Imports{"example.com/other/internal/hidden": files},
			[]Violation{{RuleForeignInternal, "example.com/other/internal/hidden", files}}},
		{"名字以本模块名开头的别的模块，它的 internal 包也要报",
			Imports{"github.com/OpenHarmonyPCDeveloper/ohpcd-ci-extra/internal/hidden": files},
			[]Violation{{RuleForeignInternal, "github.com/OpenHarmonyPCDeveloper/ohpcd-ci-extra/internal/hidden", files}}},
		{"internal 只是目录名的一部分时不算", Imports{"example.com/other/internals": files}, nil},
		{"没有内部包的导入不报", Imports{"example.com/other/pkg": files}, nil},

		// 规则三：非 _test.go 的文件不引用 pgtest
		{"引用 pgtest 要报", Imports{"example.com/other/db/pgtest": files},
			[]Violation{{RulePgtestOutsideTest, "example.com/other/db/pgtest", files}}},
		{"名字里带着 pgtest 而最后一节不是它的包不报", Imports{"example.com/other/pgtestutil": files}, nil},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			if got := Check(c.imports, allowed, fixtureModule); !reflect.DeepEqual(got, c.want) {
				t.Fatalf("违反项不对\n得到：%v\n想要：%v", got, c.want)
			}
		})
	}
}

func TestCheckReportsEveryRuleAndSorts(t *testing.T) {
	// 同一个导入可以同时违反两条规则。违反项先按规则的先后、再按导入路径排；
	// 引用它的文件沿用导入表里的顺序（CollectImports 已经排好）。
	got := Check(Imports{
		"github.com/OpenHarmonyPCDeveloper/ohpcd-kernel/kernel/pgtest": {"a.go", "b.go"},
		"example.com/other/internal/hidden":                            {"c.go"},
		"github.com/OpenHarmonyPCDeveloper/ohpcd-kernel/kernel/z":      {"d.go"},
		"github.com/OpenHarmonyPCDeveloper/ohpcd-kernel/kernel/a":      {"e.go"},
	}, ImportSet{}, fixtureModule)
	want := []Violation{
		{RuleKernelNotListed, "github.com/OpenHarmonyPCDeveloper/ohpcd-kernel/kernel/a", []string{"e.go"}},
		{RuleKernelNotListed, "github.com/OpenHarmonyPCDeveloper/ohpcd-kernel/kernel/pgtest", []string{"a.go", "b.go"}},
		{RuleKernelNotListed, "github.com/OpenHarmonyPCDeveloper/ohpcd-kernel/kernel/z", []string{"d.go"}},
		{RuleForeignInternal, "example.com/other/internal/hidden", []string{"c.go"}},
		{RulePgtestOutsideTest, "github.com/OpenHarmonyPCDeveloper/ohpcd-kernel/kernel/pgtest", []string{"a.go", "b.go"}},
	}
	if !reflect.DeepEqual(got, want) {
		t.Fatalf("违反项不对\n得到：%v\n想要：%v", got, want)
	}
}

// TestTree 对夹具里的源码树做一遍完整的检查：三条规则各有一处要报；清单里的内核包、本模块自己的
// internal 包、_test.go 文件里的导入都不报。
func TestTree(t *testing.T) {
	imports, err := CollectImports(filepath.Join("testdata", "tree"))
	if err != nil {
		t.Fatal(err)
	}
	got := Check(imports, KernelImports(fixtureDoc(t)), fixtureModule)
	want := []Violation{
		{RuleKernelNotListed, "github.com/OpenHarmonyPCDeveloper/ohpcd-kernel/kernel/not-listed",
			[]string{"kernel_not_listed.go", "sub/also_not_listed.go"}},
		{RuleForeignInternal, "example.com/other/internal/hidden", []string{"foreign_internal.go"}},
		{RulePgtestOutsideTest, "example.com/other/db/pgtest", []string{"pgtest.go"}},
	}
	if !reflect.DeepEqual(got, want) {
		t.Fatalf("夹具里的违反项不对\n得到：%v\n想要：%v", got, want)
	}
}

// TestTreeWithoutKernelImports 对应本仓库现在的样子：清单在，但代码里没有引用任何内核包，也没有别的违反。
func TestTreeWithoutKernelImports(t *testing.T) {
	imports := Imports{"fmt": {"main.go"}, fixtureModule + "/internal/own": {"main.go"}}
	if got := Check(imports, KernelImports(fixtureDoc(t)), fixtureModule); got != nil {
		t.Fatalf("不应当有违反项，得到：%v", got)
	}
}

func TestViolationString(t *testing.T) {
	got := Violation{RulePgtestOutsideTest, "example.com/other/db/pgtest", []string{"a.go", "sub/b.go"}}.String()
	want := "[pgtest-outside-test] 非 _test.go 的文件引用了 pgtest：example.com/other/db/pgtest（a.go、sub/b.go）"
	if got != want {
		t.Fatalf("得到：%s\n想要：%s", got, want)
	}
}

func fixtureDoc(t *testing.T) []byte {
	t.Helper()
	doc, err := os.ReadFile(filepath.Join("testdata", "kernel-code-interface.md"))
	if err != nil {
		t.Fatal(err)
	}
	return doc
}
