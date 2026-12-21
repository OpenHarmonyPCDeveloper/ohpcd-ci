package ingress

// 管理接口的上游出错时，应答里只有固定的错误码，上游的报错原文只写进服务端日志。
// 真值表里对应的三条登记在 goOnlyTruth（TestServerTruth）；这里看应答与日志两面，以及参数不对（400）时的文案。

import (
	"bytes"
	"context"
	"errors"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/OpenHarmonyPCDeveloper/ohpcd-runner/pkg/logx"

	"github.com/OpenHarmonyPCDeveloper/ohpcd-kernel/py"
)

// s07Runtime：与 newTruthServer 相同的运行时，日志器换成能读回来的一只。
func s07Runtime(t *testing.T) (*Runtime, *harness, *bytes.Buffer) {
	t.Helper()
	rt, h := newTruthServer(t)
	var logs bytes.Buffer
	rt.log = logx.New(&logs, logx.Error, rt.red)
	return rt, h, &logs
}

// s07Want：应答逐字是「502 + 固定的错误码」，里面没有上游的原文；日志里有上游的原文。
func s07Want(t *testing.T, what string, rec *httptest.ResponseRecorder, code string, logs *bytes.Buffer, upstream string) {
	t.Helper()
	wantBody(t, what, rec, http.StatusBadGateway, `{"detail":"`+code+`"}`)
	if strings.Contains(rec.Body.String(), upstream) {
		t.Errorf("%s：应答里带着上游的原文 %q", what, upstream)
	}
	if !strings.Contains(logs.String(), upstream) {
		t.Errorf("%s：服务端日志里没有上游的原文 %q", what, upstream)
	}
}

// 平台、控制面、本地文件出错：应答只有错误码，原文只进日志。
func TestS07_UpstreamErrorsReplyWithACodeOnly(t *testing.T) {
	// 平台出错（列 workflow 文件）
	rt, h, logs := s07Runtime(t)
	forgeMarker := "GET /repos/ohpcd-demo/hello/contents: HTTP 500"
	h.forge.listWorkflows = func(context.Context, string, string, string) ([]string, error) {
		return nil, &ForgeError{Status: http.StatusInternalServerError, What: forgeMarker}
	}
	s07Want(t, "平台出错", apiCall(t, rt, http.MethodGet, "/v1/repos/workflows?repo=ohpcd-demo/hello", adminHeader, nil),
		"forge_error", logs, forgeMarker)

	// 本地文件出错（读 workflow 文件）。每一个场景各用一套运行时：前一个场景换掉的桩不带到后一个场景里
	rt, h, logs = s07Runtime(t)
	fileMarker := "open /srv/repos/ohpcd-demo/hello/.github/workflows/ci.yml: permission denied"
	h.forge.readFile = func(context.Context, string, string, string) (*string, error) {
		return nil, &OSError{errors.New(fileMarker)}
	}
	s07Want(t, "本地文件出错", apiCall(t, rt, http.MethodGet, "/v1/repos/workflows?repo=ohpcd-demo/hello", adminHeader, nil),
		"os_error", logs, fileMarker)

	// 控制面出错（重新运行一条投递）
	rt, h, logs = s07Runtime(t)
	feedFixture(t, h, "push", "push-1")
	tick(t, h)
	h.control.failTimes = 1
	s07Want(t, "控制面出错", rerunCall(t, rt, "push-1", nil), "control_error", logs, "控制面 HTTP 503")

	// 参数不对（ValueError）：还是 400，文案是接入层自己的参数校验说明
	rec := httptest.NewRecorder()
	rt.writeEngineError(rec, &py.ValueError{Msg: "ref 写得不对"})
	wantBody(t, "参数不对", rec, http.StatusBadRequest, `{"detail":"ref 写得不对"}`)
}

// 上游是哪一类就回哪个错误码；都不是时兜底。
func TestS07_UpstreamCode(t *testing.T) {
	for _, c := range []struct {
		err  error
		code string
	}{
		{&ForgeError{What: "平台"}, "forge_error"},
		{&ControlError{Status: 502, Err: "控制面"}, "control_error"},
		{&KeyError{Key: "runs"}, "key_error"},
		{&OSError{Err: errors.New("本地文件")}, "os_error"},
		{errors.New("不在分类里的错"), "upstream_error"},
	} {
		if got := upstreamCode(c.err); got != c.code {
			t.Errorf("%T 的错误码是 %q，应为 %q", c.err, got, c.code)
		}
	}
	// 包在别的错误里也认得出
	wrapped := errors.Join(errors.New("外层"), &ControlError{Status: 503, Err: "控制面"})
	if got := upstreamCode(wrapped); got != "control_error" {
		t.Errorf("包了一层的控制面错误：错误码是 %q，应为 control_error", got)
	}
}

// git 出错：应答是「错误码 + 固定说明」，git 的报错原文只进日志。
func TestS07_GitErrorsKeepTheirTextInTheLog(t *testing.T) {
	isolateArchiveTemp(t)
	remotes := newGitRemotes(t)
	// 平台说提交在、git 那边取不到
	forge, _ := newArchiveForge(t, remotes, "")
	forge.archiveExists = func(context.Context, string, string) (bool, error) { return true, nil }
	_, err := forge.Archive(context.Background(), "ohpcd-demo/hello", strings.Repeat("0", 40), "", 0)
	var ae *archiveError
	if !errors.As(err, &ae) {
		t.Fatalf("取不到的提交：错误的类型不对（要 archiveError）：%T %v", err, err)
	}
	wantEqual(t, "状态码", ae.Status, http.StatusBadGateway)
	wantEqual(t, "稳定短语", ae.Code, "git_fetch_failed")
	wantEqual(t, "回给调用方的说明", ae.Why, gitFailedWhy)
	if ae.Log == "" {
		t.Error("git 的报错原文没有留下来（应当写进服务端日志）")
	}
	wantEqual(t, "回给调用方的整句", ae.Error(), "git_fetch_failed: "+gitFailedWhy)
	if first := firstLine(ae.Log); first != "" && first != gitFailedWhy && strings.Contains(ae.Error(), first) {
		t.Errorf("应答里带着 git 的报错原文：%q（原文是 %q）", ae.Error(), ae.Log)
	}

	// 经 HTTP：应答逐字是「错误码 + 固定说明」，日志里有 git 的报错原文
	rt, _ := newArchiveServer(t, forge)
	var logs bytes.Buffer
	rt.log = logx.New(&logs, logx.Error, rt.red)
	registerRepo(t, rt.store, "ohpcd-demo/hello")
	rec := apiCall(t, rt, http.MethodGet, "/v1/repos/archive?"+
		archiveQuery("repo", "ohpcd-demo/hello", "sha", strings.Repeat("0", 40)), adminHeader, nil)
	wantBody(t, "取不到的提交", rec, http.StatusBadGateway, `{"detail":"git_fetch_failed: `+gitFailedWhy+`"}`)
	// git 对同一个取不到的提交有两种报法（「fatal: git upload-pack: not our ref …」与「fatal: remote error: upload-pack: not our ref …」），
	// 机器负载高时经接口的那一次可能是后一种；所以核对日志时去掉报法的前缀，只看后面共同的部分
	core := strings.TrimPrefix(strings.TrimPrefix(strings.TrimPrefix(firstLine(ae.Log), "fatal: "), "git "), "remote error: ")
	if core != "" && !strings.Contains(logs.String(), core) {
		t.Errorf("服务端日志里没有 git 的报错原文 %q（日志：%q）", core, logs.String())
	}

	// 日志器没有接上（测试里直接构造的运行时）：应答照常，不崩
	bare := &Runtime{}
	rec = httptest.NewRecorder()
	bare.writeArchiveError(rec, gitFailed("git_init_failed", "fatal: 原文"))
	wantBody(t, "没接日志器", rec, http.StatusBadGateway, `{"detail":"git_init_failed: `+gitFailedWhy+`"}`)
	rec = httptest.NewRecorder()
	bare.writeEngineError(rec, &ControlError{Status: 500, Err: "控制面的内部描述"})
	wantBody(t, "没接日志器（管理接口）", rec, http.StatusBadGateway, `{"detail":"control_error"}`)
}

// gitErrText 是给日志用的那一句：取标准错误的第一行，去掉控制字符本身，最多 200 个字符（
// 终端颜色转义序列里除控制字符以外的字符照旧留着——它只进日志，不回给调用方）。
func TestS07_GitErrTextIsForTheLog(t *testing.T) {
	got := gitErrText("fatal: unable to access 'http://platform.invalid/x'\r\nmore\n", "", nil, "fetch")
	wantEqual(t, "日志里的一句", got, "fatal: unable to access 'http://platform.invalid/x'")
	if n := len([]rune(gitErrText("fatal: "+strings.Repeat("x", 300)+"\n", "", nil, "fetch"))); n != 200 {
		t.Errorf("日志里的一句有 %d 个字符，应为 200", n)
	}
}
