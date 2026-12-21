package runs

// 建 run 的那一层：被调用的工作流经接入层取回（原实现的单元测试末尾两条，
// 9768961a 增）。不连库：接入层配好了（换成替身），看它被问到什么。

import (
	"context"
	"slices"
	"testing"

	"github.com/OpenHarmonyPCDeveloper/ohpcd-kernel/py"
)

// usesCompileIngress：接入层替身——记下取工作流文件时的仓库、ref、平台，回一份被调用的工作流。
type usesCompileIngress struct {
	asked []usesAsked
}

type usesAsked struct {
	repo     string
	ref      *string
	provider string
}

func (f *usesCompileIngress) fetch(_ context.Context, repo string, ref *string, provider string) ([]CalledWorkflow, error) {
	f.asked = append(f.asked, usesAsked{repo: repo, ref: ref, provider: provider})
	return []CalledWorkflow{{Path: ".github/workflows/called.yml", Content: usesCalled}}, nil
}

// ingressReady：接入层配好了（换成替身）；返回替身，事后看它被问到什么。
func ingressReady() (*Service, *usesCompileIngress) {
	stub := &usesCompileIngress{}
	svc := &Service{IngressConfigured: func() bool { return true }, FetchWorkflows: stub.fetch}
	return svc, stub
}

var usesPush = py.NewOD("name", "push", "delivery_id", "d-1", "head_sha", usesSHA)

// 仓库登记的平台跟着取被调用的工作流的那次调用走：两个平台上有同名仓库时才分得清。
func TestTheCalledWorkflowIsFetchedOnTheRegisteredPlatform(t *testing.T) {
	svc, stub := ingressReady()

	compiled, err := svc.compileRunWorkflow(context.Background(), usesTop, usesPush, usesRepo, "github")
	if err != nil {
		t.Fatalf("编译：%v", err)
	}

	if want := []string{"setup", "deploy/build", "deploy/test", "notify"}; !slices.Equal(usesJobKeys(compiled), want) {
		t.Errorf("作业是 %v，应为 %v", usesJobKeys(compiled), want)
	}
	// 同仓库的调用取触发这次构建的那个提交上的文件，平台是这次构建的仓库登记的那个
	if len(stub.asked) != 1 || stub.asked[0].repo != usesRepo || stub.asked[0].ref == nil || *stub.asked[0].ref != usesSHA ||
		stub.asked[0].provider != "github" {
		t.Errorf("向接入层要的是 %+v，应为 %s@%s（平台 github）", stub.asked, usesRepo, usesSHA)
	}
}

// 没给平台（调用方拿不到仓库登记信息时）：不往请求里写平台，由接入层按账本推断。
func TestWithoutAPlatformTheChoiceIsLeftToTheIngress(t *testing.T) {
	svc, stub := ingressReady()

	compiled, err := svc.compileRunWorkflow(context.Background(), usesTop, usesPush, usesRepo, "")
	if err != nil {
		t.Fatalf("编译：%v", err)
	}

	if want := []string{"setup", "deploy/build", "deploy/test", "notify"}; !slices.Equal(usesJobKeys(compiled), want) {
		t.Errorf("作业是 %v，应为 %v", usesJobKeys(compiled), want)
	}
	if len(stub.asked) != 1 || stub.asked[0].repo != usesRepo || stub.asked[0].ref == nil || *stub.asked[0].ref != usesSHA ||
		stub.asked[0].provider != "" {
		t.Errorf("向接入层要的是 %+v，应为 %s@%s（不给平台）", stub.asked, usesRepo, usesSHA)
	}
}
