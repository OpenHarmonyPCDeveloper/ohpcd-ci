package runs

// 建 run 时的工作流编译。

import (
	"context"
	"errors"
	"fmt"

	"github.com/OpenHarmonyPCDeveloper/ohpcd-kernel/control/domain"
	"github.com/OpenHarmonyPCDeveloper/ohpcd-kernel/py"
)

// CalledWorkflow：接入层给的一个工作流文件（dispatch.Listing 里的一项）。dispatch 依赖本包做触发前的前置
// 判定，本包不能反过来 import dispatch，所以由装配层把列表转成这个形状交给 FetchWorkflows。
type CalledWorkflow struct {
	Path    string
	Content string
}

// compileRunWorkflow：_compile_run_workflow——编译触发这次构建的工作流。有作业级 uses（调用另一个工作流）
// 的：被调用的工作流经接入层取回来再编译。
//
// CompileWorkflowWith 自己不做 IO：缺哪个仓库在哪个 ref 上的文件就返回 *WorkflowFetch，这里取回、记下、
// 重新编译（每轮取回一个文件；整个编译最多用到 MaxCalledWorkflows 个不同的工作流）。同仓库的调用取触发
// 这次构建的那个提交上的文件。取不到（没配接入层、仓库或分支不存在、接入层没应答）→ WorkflowError，run 以
// startup_failure 结案并写明是哪个作业的 uses。
//
// provider 是这次构建的仓库登记的托管平台：被调用的工作流到同一个平台上去取（跨仓库的调用也是——两个平台上
// 有同名仓库时才分得清）。空串 = 不给，由接入层按账本推断。
func (s *Service) compileRunWorkflow(ctx context.Context, content string, event *py.OD, repo, provider string) (*Workflow, error) {
	// 已经取回的文件：按 (仓库, ref) 记。ref 为 nil（默认分支）与空串是两个键，与 Python 的元组一样
	cache := map[string][]CalledWorkflow{}
	loader := func(target string, ref *string) (*Dict, error) {
		files, ok := cache[fmt.Sprintf("%s\x00%t\x00%s", target, ref == nil, RefOrEmpty(ref))]
		if !ok {
			return nil, &WorkflowFetch{Repo: target, Ref: ref}
		}
		filesOf := NewDict()
		for _, item := range files {
			_ = filesOf.Set(item.Path, item.Content)
		}
		return filesOf, nil
	}
	doc, err := ParseWorkflow(content)
	if err != nil {
		return nil, err
	}
	sha := eventText(event, "head_sha") // str(event.get("head_sha") or "")
	for range MaxCalledWorkflows + 2 {
		compiled, err := CompileWorkflowWith(doc, loader, repo, sha)
		var fetch *WorkflowFetch
		if !errors.As(err, &fetch) {
			return compiled, err
		}
		at := "jobs.<id>.uses"
		if fetch.At != "" {
			at = fetch.At + ".uses"
		}
		where := fetch.Repo + "@" + RefOrDefault(fetch.Ref)
		if !s.ingressConfigured() {
			return nil, wfErr("%s 调用另一个工作流（%s），取被调用的工作流需要接入层", at, where)
		}
		if s.FetchWorkflows == nil {
			return nil, &py.InternalError{Kind: "RuntimeError", Msg: "取被调用的工作流文件的那一步没有接进来（FetchWorkflows）"}
		}
		listed, err := s.FetchWorkflows(ctx, fetch.Repo, fetch.Ref, provider)
		if err != nil {
			// 接入层给的业务错误（ControlError：仓库或分支不存在、接入层没应答……）写明是哪个作业的 uses；
			// 别的错误原样上抛
			var de *domain.Error
			if !errors.As(err, &de) {
				return nil, err
			}
			return nil, wfErr("%s 取不到被调用的工作流（%s）：%s", at, where, py.Trunc(de.Message, 200))
		}
		cache[fmt.Sprintf("%s\x00%t\x00%s", fetch.Repo, fetch.Ref == nil, RefOrEmpty(fetch.Ref))] = listed
	}
	return nil, wfErr("取被调用的工作流的次数超过上限（%d 个不同的工作流）", MaxCalledWorkflows)
}
