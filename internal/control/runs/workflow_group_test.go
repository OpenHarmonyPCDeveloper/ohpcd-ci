package runs

// runs-on.group 的写法：
// 组把作业派给哪个工位组，组名在编译时就要定下来。

import (
	"slices"
	"strings"
	"testing"
)

func TestWorkflowGroupAloneMeansNoLabelConstraint(t *testing.T) {
	// 只写组、不写标签：作业不按标签挑工位，由组决定谁来领
	job := one(t, "  build:\n    runs-on: {group: big}\n    steps: [{run: x}]\n").Jobs[0]
	if job.Group != "big" {
		t.Errorf("group = %q，应为 big", job.Group)
	}
	wantStrs(t, "只写组时的 capabilities", job.Capabilities)
}

func TestWorkflowGroupWithLabelsKeepsTheLabelsAsCapabilities(t *testing.T) {
	job := one(t, "  build:\n    runs-on: {group: Big, labels: [self-hosted, ubuntu-latest]}\n"+
		"    steps: [{run: x}]\n").Jobs[0]
	if job.Group != "Big" {
		t.Errorf("组名保留原大小写：group = %q，应为 Big", job.Group)
	}
	wantStrs(t, "组 + 标签时的 capabilities", job.Capabilities, "linux")
}

func TestWorkflowRunsOnWithoutGroupLeavesItUnset(t *testing.T) {
	for _, runsOn := range []string{"linux", "[self-hosted, arm64]", "{labels: linux}"} {
		job := one(t, "  build:\n    runs-on: "+runsOn+"\n    steps: [{run: x}]\n").Jobs[0]
		if job.Group != "" {
			t.Errorf("runs-on %s：group = %q，应为空", runsOn, job.Group)
		}
	}
}

// 矩阵取值在编译时就替换掉了：每个组合各是自己那个组。
func TestWorkflowGroupNameCanComeFromAMatrixValue(t *testing.T) {
	text := "on: push\njobs:\n  build:\n" +
		"    strategy: {matrix: {pool: [small, large]}}\n" +
		"    runs-on: {group: '${{ matrix.pool }}', labels: [linux]}\n" +
		"    steps: [{run: x}]\n"
	var groups []string
	for _, job := range compileText(t, text).Jobs {
		groups = append(groups, job.Group)
	}
	slices.Sort(groups)
	wantStrs(t, "各组合的组", groups, "large", "small")
}

func TestWorkflowBadGroupNamesAreCompileErrors(t *testing.T) {
	for _, c := range []struct{ group, why string }{
		{"''", "必须是工位组的名字"},
		{"7", "必须是工位组的名字"},
		{"' big'", "必须是工位组的名字"},
		{`"a\tb"`, "不能含控制字符"},
		{"'" + strings.Repeat("g", 65) + "'", "长度须 ≤ 64"},
		{"'${{ github.ref }}'", "不能写表达式"},
	} {
		_, err := tryOne("  build:\n    runs-on: {group: " + c.group + "}\n    steps: [{run: x}]\n")
		msg := wantWfErr(t, err, "jobs.build.runs-on.group")
		if !strings.Contains(msg, c.why) {
			t.Errorf("group = %s：文案 %q 里没有 %q", c.group, msg, c.why)
		}
	}
}

func TestWorkflowGroupSurvivesStoringAndReadingTheJobSpec(t *testing.T) {
	job := one(t, "  build:\n    runs-on: {group: big}\n    steps: [{run: x}]\n").Jobs[0]
	stored := job.ToDict()
	if got := stored.Get("group"); got != "big" {
		t.Fatalf("存下来的规格里 group = %v，应为 big", got)
	}
	clone, err := JobFromDict(stored)
	if err != nil {
		t.Fatalf("Job.from_dict：%v", err)
	}
	wantJSON(t, "往返后的作业规格", clone.ToDict(), stored)
}

func TestWorkflowSpecsStoredBeforeGroupsExistedReadAsNoGroup(t *testing.T) {
	job := one(t, "  build:\n    runs-on: linux\n    steps: [{run: x}]\n").Jobs[0]
	stored := job.ToDict()
	if stored.Has("group") {
		t.Error("没写组的作业，存下来的规格形状不变（不该多出 group 键）")
	}
	clone, err := JobFromDict(stored)
	if err != nil {
		t.Fatalf("Job.from_dict：%v", err)
	}
	if clone.Group != "" {
		t.Errorf("工位组出现之前存下的规格读出来不该有组：group = %q", clone.Group)
	}
}
