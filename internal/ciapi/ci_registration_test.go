package ciapi

// CI 登记内容的核对（不连库）：路由上的请求体上限、请求体模型（次序与停用 / 启用那一个）、接口文档里补充的那一部分。
// 内核的 control/api 里同名的测试只核对内核自己的那一些（设计文档 docs/server-split.md）。

import (
	"encoding/json"
	"fmt"
	"strings"
	"testing"

	"github.com/OpenHarmonyPCDeveloper/ohpcd-kernel/control/api"
	"github.com/OpenHarmonyPCDeveloper/ohpcd-kernel/py"
	"github.com/OpenHarmonyPCDeveloper/ohpcd-kernel/pydvalid"

	"github.com/OpenHarmonyPCDeveloper/ohpcd-ci/internal/control/runs"
)

// ciFeatureForCheck：不连库时 CI 的登记内容（处理器不接服务）。
func ciFeatureForCheck(t *testing.T) api.Feature {
	t.Helper()
	part, err := Feature(api.NewHandlerBase(&api.Services{}), &Services{Runs: &runs.Service{}})
	if err != nil {
		t.Fatal(err)
	}
	return part
}

// TestCIBodyLimits：带请求体参数的 CI 路由都登记了上限；几条没有请求体参数、上限照样管着的路由也登记了；几个类别的取值。
// 各类上限的字节数由内核定（内核的 TestBodyLimits_Values）。
func TestCIBodyLimits(t *testing.T) {
	part := ciFeatureForCheck(t)
	withBody := 0
	for _, rt := range part.Routes {
		if rt.Body != nil {
			withBody++
			if rt.BodyLimit == api.LimitDefault {
				t.Errorf("路由 %s 带请求体参数，却没有登记上限", rt.Name)
			}
		}
	}
	if withBody == 0 {
		t.Fatal("CI 没有带请求体参数的路由")
	}
	for name, want := range map[string]api.BodyLimit{
		"put_secret": api.LimitSecret, "put_variable": api.LimitSecret,
		"dispatch_repo": api.LimitBig, "create_run": api.LimitRun,
		// 没有请求体参数、上限照样管着的几条
		"approve_run": api.LimitTiny, "rerun_run": api.LimitSmall,
	} {
		var found *api.Route
		for i := range part.Routes {
			if part.Routes[i].Name == name {
				found = &part.Routes[i]
			}
		}
		if found == nil {
			t.Errorf("CI 没有登记路由 %s", name)
			continue
		}
		if found.BodyLimit != want {
			t.Errorf("路由 %s 的上限类别是 %d，应为 %d", name, found.BodyLimit, want)
		}
	}
}

// ciBodyModel：CI 的请求体模型按名字取。
func ciBodyModel(t *testing.T, name string) *pydvalid.Model {
	t.Helper()
	for _, m := range ciBodyModels {
		if m.Name == name {
			return m
		}
	}
	t.Fatalf("CI 没有请求体模型 %s", name)
	return nil
}

// TestCIBodyModelsOrder：CI 的 14 个请求体模型的名字与顺序（接口文档金样 bases / base_dumps 里 CI 的那一些按这个顺序记）。
func TestCIBodyModelsOrder(t *testing.T) {
	want := []string{
		"EnvironmentBody", "EnvironmentUpdateBody", "EnvironmentReviewersBody", "EnvironmentBranchRuleBody",
		// 仓库变量紧跟环境变量
		"EnvironmentVariableBody",
		"PendingDeploymentBody", "PendingDeploymentBypassBody",
		"RepoDispatchBody",
		"WorkflowStateBody",
		"RerunBody",
		"RunRepoBody", "RunEventBody", "RunWorkflowBody", "CreateRunBody",
	}
	if len(ciBodyModels) != len(want) {
		t.Fatalf("模型有 %d 个，想要 %d 个", len(ciBodyModels), len(want))
	}
	for i, name := range want {
		if ciBodyModels[i].Name != name {
			t.Errorf("第 %d 个模型是 %s，想要 %s", i, ciBodyModels[i].Name, name)
		}
	}
}

// TestWorkflowStateBodyModel：停用 / 启用的请求体（路径的写法同手动触发，状态只有 GitHub 的那两个叫法）。
func TestWorkflowStateBodyModel(t *testing.T) {
	m := ciBodyModel(t, "WorkflowStateBody")
	dump := func(body *py.OD) string {
		out, issues := m.Validate(body)
		if len(issues) > 0 {
			t.Fatalf("WorkflowStateBody 不应报错：%v", issues)
		}
		text, err := py.Dumps(out)
		if err != nil {
			t.Fatal(err)
		}
		return string(text)
	}
	if got := dump(py.NewOD("workflow_path", ".github/workflows/ci.yml", "state", "disabled_manually")); got !=
		`{"workflow_path":".github/workflows/ci.yml","state":"disabled_manually"}` {
		t.Errorf("WorkflowStateBody(…disabled_manually) = %s", got)
	}
	if got := dump(py.NewOD("workflow_path", ".github/workflows/ci.yaml", "state", "active")); got !=
		`{"workflow_path":".github/workflows/ci.yaml","state":"active"}` {
		t.Errorf("WorkflowStateBody(…active) = %s", got)
	}
	for _, c := range []struct {
		key   string
		value any
	}{
		{"state", "disabled"}, {"state", "enabled"}, {"state", "ACTIVE"}, {"state", json.Number("1")},
		{"workflow_path", "ci.yml"}, {"workflow_path", "src/.github/workflows/ci.yml"},
		{"workflow_path", ".github/workflows/ci.yml/"}, {"workflow_path", ".github/workflows/ci.yml\n"},
		{"workflow_path", ".github/workflows/" + strings.Repeat("a", 190) + ".yml"},
	} {
		body := py.NewOD("workflow_path", ".github/workflows/ci.yml", "state", "disabled_manually")
		body.Set(c.key, c.value)
		assertRejectedOn(t, m, body, c.key)
	}
	for _, missing := range []string{"workflow_path", "state"} {
		body := py.NewOD()
		if missing != "workflow_path" {
			body.Set("workflow_path", ".github/workflows/ci.yml")
		}
		if missing != "state" {
			body.Set("state", "disabled_manually")
		}
		assertRejectedOn(t, m, body, missing)
	}
}

// assertRejectedOn：这份请求体被模型拒绝，错误恰好 fields 里各一条（按位置的最后一段认）。
func assertRejectedOn(t *testing.T, m *pydvalid.Model, body *py.OD, fields ...string) {
	t.Helper()
	out, issues := m.Validate(body)
	if out != nil || len(issues) != len(fields) {
		t.Fatalf("%s 应当拒绝 %#v：结果 %#v、错误 %v", m.Name, body, out, issues)
	}
	for i, is := range issues {
		if len(is.Loc) == 0 || fmt.Sprint(is.Loc[len(is.Loc)-1]) != fields[i] {
			t.Fatalf("%s 第 %d 条错误的位置是 %v，应为 %s", m.Name, i, is.Loc, fields[i])
		}
	}
}

// TestCIOpenAPIPart：CI 登记的接口文档那一部分只有三条路径（构建的排队原因整条、作业日志接口后加的查询参数、公开的构建
// 汇总整条），内核按补充的写法接受它（登记时不报错）；作业日志接口后加的三个查询参数是 offset、limit、tail。
func TestCIOpenAPIPart(t *testing.T) {
	part := ciFeatureForCheck(t)
	var svc api.Services
	if err := svc.RegisterFeature(part); err != nil {
		t.Fatalf("内核没有接受 CI 登记的接口文档：%v", err)
	}
	docs := svc.FeatureDocs()
	if len(docs) != 1 || string(docs[0]) != string(ciOpenAPI) {
		t.Fatalf("CI 登记的接口文档应当是 %d 份里的唯一一份，得到 %d 份", 1, len(docs))
	}
	var doc struct {
		Paths map[string]map[string]struct {
			Parameters []struct {
				In   string `json:"in"`
				Name string `json:"name"`
			} `json:"parameters"`
		} `json:"paths"`
	}
	if err := json.Unmarshal(ciOpenAPI, &doc); err != nil {
		t.Fatal(err)
	}
	if len(doc.Paths) != 3 {
		t.Errorf("CI 的接口文档里有 %d 条路径，应为 3 条", len(doc.Paths))
	}
	log, ok := doc.Paths["/v1/runs/{run_id}/jobs/{job_id}/log"]
	if !ok {
		t.Fatalf("CI 的接口文档里没有作业日志接口：%v", doc.Paths)
	}
	var names []string
	for _, p := range log["get"].Parameters {
		names = append(names, p.In+" "+p.Name)
	}
	if got, want := strings.Join(names, ", "), "query offset, query limit, query tail"; got != want {
		t.Errorf("作业日志接口的查询参数是 %s，应为 %s", got, want)
	}
	if _, ok := doc.Paths["/v1/runs/{run_id}/queue-reasons"]["get"]; !ok {
		t.Error("CI 的接口文档里没有构建的排队原因接口")
	}
	if _, ok := doc.Paths["/v1/public/runs/summary"]["get"]; !ok {
		t.Error("CI 的接口文档里没有公开的构建汇总接口")
	}
}
