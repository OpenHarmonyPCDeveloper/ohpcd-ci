package ingress

// 管理接口收到的 ref 要像一个 ref。
//
// POST /v1/dispatch 的 ref 和 GET /v1/repos/workflows 的 ref 会被原样交给托管平台去解析（取工作流文件、解析提交号）。
// 这两条直接用控制面那一份形状校验（内核 ohpcd-kernel/control/domain 的 RefProblem，两边不各写一套）：带 ..、以 - 开头、
// 带空白或控制字符的不合格，直接回 400，不去问托管平台。

import (
	"context"
	"net/http"
	"net/http/httptest"
	"net/url"
	"strings"
	"testing"

	"github.com/OpenHarmonyPCDeveloper/ohpcd-kernel/control/domain"
)

// notRefs：不像分支 / 标签 / 提交号的 ref，以及各自坏在哪。超长的不在里面——那一条按长度校验，回 422。
var notRefs = []struct{ name, ref string }{
	{"带 ..", "main..other"},
	{"以 - 开头（命令行里会被当成选项）", "-force"},
	{"看着像一个选项", "--upload-pack=evil"},
	{"带空格", "a b"},
	{"前后带空格", " main "},
	{"带制表符", "a\tb"},
	{"带换行", "a\nb"},
	{"带控制字符", "a\x01b"},
	{"带删除符", "a\x7fb"},
	{"带 @{}", "main@{1}"},
	{"带冒号", "a:b"},
	{"带问号", "a?b"},
	{"带星号", "a*b"},
	{"带反斜杠", "a\\b"},
	{"带波浪号", "a~b"},
}

// lookLikeRefs：正常的分支名、标签名、提交号（最长的那个正好是长度上限）。
var lookLikeRefs = []string{"main", "feature/patch-1", "v1.0", "release-1.0", strings.Repeat("a", domain.MaxRefChars)}

// dispatchCall：POST /v1/dispatch，请求体只给仓库和 ref。
func dispatchCall(t *testing.T, rt *Runtime, ref string) *httptest.ResponseRecorder {
	t.Helper()
	return apiCall(t, rt, http.MethodPost, "/v1/dispatch", jsonHeader, jsonBytes(t, map[string]any{"repo": testRepo, "ref": ref}))
}

func TestDispatch_RefIsCheckedForShapeBeforeAskingThePlatform(t *testing.T) {
	h := newHarness(t, nil)
	rt := localRuntime(t, h)
	asked := 0 // 托管平台被问了几次
	h.forge.listWorkflows = func(context.Context, string, string, string) ([]string, error) { asked++; return nil, nil }
	h.forge.resolveSHA = func(context.Context, string, string) (*string, error) { asked++; return nil, nil }

	for _, c := range notRefs {
		rec := dispatchCall(t, rt, c.ref)
		wantBody(t, c.name, rec, http.StatusBadRequest, `{"detail":`+jsonQuote(t, domain.RefProblemf(&c.ref))+`}`)
	}
	wantEqual(t, "不合格的 ref 没有去问托管平台", asked, 0)
	wantEqual(t, "账本里没有多出投递", len(h.control.created), 0)
	// 只给了空白的 ref：报「ref 不能为空」（与真值表里记的答复一致）
	wantBody(t, "空白的 ref", dispatchCall(t, rt, " "), http.StatusBadRequest, `{"detail":"ref 不能为空"}`)

	// 像分支 / 标签 / 提交号的照常交给托管平台，走完整个手动触发（存不存在由托管平台说了算，这里不拦）
	workflow := "name: ci\non: workflow_dispatch\njobs:\n  build:\n    runs-on: [self-hosted]\n    steps:\n      - run: echo hello\n"
	sha := pushHead
	h.forge.listWorkflows = func(context.Context, string, string, string) ([]string, error) { return []string{ciWorkflow}, nil }
	h.forge.readFile = func(context.Context, string, string, string) (*string, error) { return &workflow, nil }
	h.forge.resolveSHA = func(context.Context, string, string) (*string, error) { return &sha, nil }
	for _, ref := range lookLikeRefs {
		wantEqual(t, "ref "+ref+" 的应答码", dispatchCall(t, rt, ref).Code, http.StatusOK)
	}
	wantEqual(t, "合格的 ref 各建了一个 run", len(h.control.created), len(lookLikeRefs))
}

func TestRepoWorkflows_RefIsCheckedForShapeBeforeAskingThePlatform(t *testing.T) {
	h := newHarness(t, nil)
	rt := localRuntime(t, h)
	var seen []string // 托管平台被问到的 ref
	h.forge.listWorkflows = func(_ context.Context, _ string, ref, _ string) ([]string, error) {
		seen = append(seen, ref)
		return nil, nil
	}

	for _, c := range notRefs {
		rec := apiCall(t, rt, http.MethodGet, "/v1/repos/workflows?repo="+testRepo+"&ref="+url.QueryEscape(c.ref), adminHeader, nil)
		wantBody(t, c.name, rec, http.StatusBadRequest, `{"detail":`+jsonQuote(t, domain.RefProblemf(&c.ref))+`}`)
	}
	wantEqual(t, "不合格的 ref 没有去问托管平台", len(seen), 0)

	// 像分支 / 标签 / 提交号的照常
	for _, ref := range lookLikeRefs {
		rec := apiCall(t, rt, http.MethodGet, "/v1/repos/workflows?repo="+testRepo+"&ref="+url.QueryEscape(ref), adminHeader, nil)
		if rec.Code == http.StatusBadRequest {
			t.Errorf("ref %q 被拒了: %s", ref, trunc(rec.Body.String(), 200))
		}
	}
	wantEqual(t, "合格的 ref 原样交给托管平台", seen, lookLikeRefs)

	// 没给 ref、或者只给了空白：还是「取默认分支」
	for _, target := range []string{"/v1/repos/workflows?repo=" + testRepo, "/v1/repos/workflows?repo=" + testRepo + "&ref=%20%20"} {
		wantEqual(t, "不带 ref 的应答码", apiCall(t, rt, http.MethodGet, target, adminHeader, nil).Code, http.StatusOK)
	}
	wantEqual(t, "默认分支那两次没有 ref", seen[len(seen)-2:], []string{"", ""})
}
