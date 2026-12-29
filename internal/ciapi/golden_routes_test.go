package ciapi_test

import (
	"bytes"
	"os"
	"sort"
	"strings"
	"testing"

	"github.com/OpenHarmonyPCDeveloper/ohpcd-ci/internal/ciapi"
	"github.com/OpenHarmonyPCDeveloper/ohpcd-ci/internal/control/runs"
	"github.com/OpenHarmonyPCDeveloper/ohpcd-kernel/control/api"
	"github.com/OpenHarmonyPCDeveloper/ohpcd-kernel/control/apitest"
	"github.com/OpenHarmonyPCDeveloper/ohpcd-kernel/py"
)

// routesGolden：Python 版控制面的路由表（接口文档开着时录的）。文件从内核仓库原样复制过来（内核的
// control/api/testdata/python_routes_golden.json，字节相同）；内核比它自己的那一些，这里比 CI 登记的那一些。
const routesGolden = "testdata/python_routes_golden.json"

// goldenNewCIRoutes：CI 登记而金样里没有的路由（Go 版新增的，Python 版没有）。CI 登记的共 33 条：金样里的 30 条
// （其中取源码包那一条不在 CI 的前缀之下）与这里的 3 条。
var goldenNewCIRoutes = []string{
	"get_run_queue_reasons GET /v1/runs/{run_id}/queue-reasons",
	"public_run_summary GET /v1/public/runs/summary",
	"source_ticket POST /v1/runners/tasks/{task_id}/source-ticket",
}

// goldenCIRoutes：CI 登记的路由条数（路由表里一条是一项「方法 + 路径」）。
const goldenCIRoutes = 33

// goldenSplitMark：金样里拆开存的字符串用的分隔符（U+E000，专用区字符，录下来的内容里没有）。
const goldenSplitMark = "\uE000"

// goldenRestore：金样里拆开存的字符串，读入时删掉分隔符拼回原值。
func goldenRestore(raw []byte) []byte {
	return bytes.ReplaceAll(raw, []byte(goldenSplitMark), nil)
}

// TestGoldenRoutes_CI：CI 登记的路由对金样——金样里路径由 CI 登记的行逐条核对路径与方法；金样里没有的逐条点名；
// 登记的总数钉住（去掉 Go 版新增的那几条之后，与金样一样多）。
func TestGoldenRoutes_CI(t *testing.T) {
	data, err := os.ReadFile(routesGolden)
	if err != nil {
		t.Fatal(err)
	}
	decoded, err := py.DecodeJSONOrdered(goldenRestore(data))
	if err != nil {
		t.Fatal(err)
	}
	doc, ok := decoded.(*py.OD)
	if !ok {
		t.Fatal("金样不是对象")
	}
	part, err := ciapi.Feature(api.NewHandlerBase(&api.Services{}), &ciapi.Services{Runs: &runs.Service{}})
	if err != nil {
		t.Fatal(err)
	}
	registered := map[string]bool{}
	paths := map[string]bool{}
	for _, rt := range part.Routes {
		paths[rt.Path] = true
		for _, m := range rt.Methods {
			registered[m+" "+rt.Path] = true
		}
	}
	inGolden := map[string]bool{}
	rows := 0
	for i, item := range apitest.List(t, doc, "routes") {
		row := apitest.OD(t, item, "routes 的元素")
		path := apitest.Str(row, "path")
		if !paths[path] {
			continue
		}
		inGolden[path] = true
		rows++
		var methods []string
		for _, m := range apitest.List(t, row, "methods") {
			methods = append(methods, m.(string))
		}
		for _, m := range methods {
			if !registered[m+" "+path] {
				t.Errorf("routes[%d]：金样里的 %s %s 没有登记", i, m, path)
			}
		}
	}
	var added []string
	for _, rt := range part.Routes {
		if !inGolden[rt.Path] {
			added = append(added, rt.Name+" "+strings.Join(rt.Methods, ",")+" "+rt.Path)
		}
	}
	sort.Strings(added)
	apitest.Want(t, "CI 登记而金样里没有的路由", added, goldenNewCIRoutes)
	if n := len(registered); n != goldenCIRoutes {
		t.Errorf("CI 登记的路由有 %d 条，应为 %d 条", n, goldenCIRoutes)
	}
	// 金样里 CI 的行：登记的条数去掉新增的那几条
	if want := len(registered) - len(goldenNewCIRoutes); rows != want {
		t.Errorf("金样里属于 CI 的路由有 %d 条，CI 登记的 %d 条去掉新增的 %d 条之后是 %d 条", rows, len(registered), len(goldenNewCIRoutes), want)
	}
}
