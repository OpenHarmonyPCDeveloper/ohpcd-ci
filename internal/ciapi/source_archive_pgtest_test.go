package ciapi_test

// 工位按任务取源码包的端到端（原实现的库测试的移植）：真库、真租约、真审计链，
// 接入层用假服务器代替（经出站客户端的测试注入口 GetIngress）。用例与 Python 一一对应，名字前加 SA。
// 没给 OHPCD_CONTROL_TEST_DB_URL 时整组跳过（本机 gate）；交叉测试带上 env 文件才跑。
//
// 整条回路走一遍：接入层送来推送 / 合并请求事件 → 控制面建 run、排作业 → 工位认领 → 工位带着任务来取源码包 →
// 控制面回调（假）接入层 → 边读边转发给工位 → 审计链上记一条 task.source_fetched。假接入层只应答
// GET /v1/repos/archive，并验「Bearer 是不是服务令牌表里名为 ingress 的那一枚」。

import (
	"archive/tar"
	"bytes"
	"compress/gzip"
	"github.com/OpenHarmonyPCDeveloper/ohpcd-ci/internal/control/dispatch"
	"github.com/OpenHarmonyPCDeveloper/ohpcd-kernel/control/apitest"
	"github.com/OpenHarmonyPCDeveloper/ohpcd-kernel/pgtest"
	"github.com/OpenHarmonyPCDeveloper/ohpcd-kernel/py"
	"io"
	"net/http"
	"net/url"
	"reflect"
	"strconv"
	"strings"
	"testing"
)

// 与 Python 的夹具同一套取值（都是测试夹具值，不是凭证）。
// 服务令牌表里名为 ingress 的那一枚：回调接入层时带的也是它。与 runs_http 那组夹具是同一枚——runNew 建 run 时带的就是它。
var srcSvcToken = runSvcToken

const (
	srcIngressURL = "http://ingress.test"
	srcSHA        = "a1b2c3d4e5f60718293a4b5c6d7e8f9012345678"
	srcOtherSHA   = "0000000000000000000000000000000000000000"
	srcRepo       = "ohpcd/checkout-demo"
	srcCheckout   = `
name: CI
on: [push, pull_request]
jobs:
  build:
    runs-on: ubuntu-latest
    steps:
      - uses: actions/checkout@v4
      - run: ls
`
)

// ── 假接入层 ─────────────────────────────────────────────────────────────────

// srcTarGz：一个真的 tar.gz——README、带执行位的脚本、一个符号链接（接入层打包时要保住后两者）。
func srcTarGz() []byte {
	var buf bytes.Buffer
	gz := gzip.NewWriter(&buf)
	tw := tar.NewWriter(gz)
	add := func(name, body string, mode int64) {
		if err := tw.WriteHeader(&tar.Header{Name: name, Mode: mode, Size: int64(len(body))}); err != nil {
			panic(err)
		}
		if _, err := tw.Write([]byte(body)); err != nil {
			panic(err)
		}
	}
	add("README.md", "# demo\n", 0o644)
	add("build.sh", "#!/bin/sh\necho hi\n", 0o755)
	if err := tw.WriteHeader(&tar.Header{Name: "latest", Typeflag: tar.TypeSymlink, Linkname: "README.md"}); err != nil {
		panic(err)
	}
	for _, c := range []interface{ Close() error }{tw, gz} {
		if err := c.Close(); err != nil {
			panic(err)
		}
	}
	return buf.Bytes()
}

var srcArchive = srcTarGz()

// srcArchiveReply：假接入层正常回了一个源码包。
func srcArchiveReply() *http.Response {
	header := http.Header{}
	header.Set("Content-Type", "application/gzip")
	header.Set("Content-Length", strconv.Itoa(len(srcArchive)))
	header.Set("Content-Disposition", `attachment; filename="demo.tar.gz"`)
	header.Set("X-Ohpcd-Archive-Sha", srcSHA)
	header.Set("X-Ohpcd-Archive-Cache", "miss")
	return saResponse(200, string(srcArchive), header)
}

// srcCall：假接入层收到的一个请求。
type srcCall struct {
	method, path   string
	params         map[string]string
	tokenOK        bool
	acceptEncoding string
}

// srcIngress：假接入层——只应答 GET /v1/repos/archive，并记下收到的每个请求。answer 可按测试替换。
type srcIngress struct {
	calls  []srcCall
	answer func() *http.Response
}

func (f *srcIngress) RoundTrip(req *http.Request) (*http.Response, error) {
	auth := req.Header.Get("Authorization")
	f.calls = append(f.calls, srcCall{method: req.Method, path: req.URL.Path, params: saParams(req),
		tokenOK: auth == "Bearer "+srcSvcToken, acceptEncoding: req.Header.Get("Accept-Encoding")})
	switch {
	case auth != "Bearer "+srcSvcToken:
		return saJSON(401, `{"detail": "invalid token"}`), nil
	case req.Method == http.MethodGet && req.URL.Path == "/v1/repos/archive":
		return f.answer(), nil
	}
	return saJSON(404, `{"detail": "no route: `+req.URL.Path+`"}`), nil
}

// ── 夹具与小工具 ─────────────────────────────────────────────────────────────

// newSrcEnv：验收套件的环境 + 服务令牌表（只有接入层这一枚，名字 ingress）+ 接入层地址；接入层换成假服务器
// （经出站客户端的测试注入口）。withIngress 为假时不配接入层地址（SA6：作业里 available=false）。
func newSrcEnv(t *testing.T, withIngress bool) (*apitest.Env, *srcIngress) {
	t.Helper()
	extra := map[string]string{"OHPCD_CONTROL_SERVICE_TOKENS": "ingress:" + srcSvcToken}
	if withIngress {
		extra["OHPCD_CONTROL_INGRESS_URL"] = srcIngressURL
	}
	e := newCIEnv(t, extra)
	fake := &srcIngress{answer: srcArchiveReply}
	client, err := dispatch.NewClient(srcIngressURL, srcSvcToken, fake)
	if err != nil {
		t.Fatalf("建接入层客户端：%v", err)
	}
	t.Cleanup(client.Close)
	ciOf(e).Dispatch.GetIngress = func() (dispatch.Ingress, error) { return client, nil }
	return e, fake
}

// srcPush：推送事件。
func srcPush(delivery string) *py.OD {
	return py.NewOD("delivery_id", delivery, "name", "push", "ref", "refs/heads/main", "head_sha", srcSHA,
		"actor", "octocat", "write_access", true, "display_title", "feat: checkout")
}

// srcPull：本仓的合并请求。载荷（raw）里写了一个 fork 仓库名：它不可以被当成取源码的仓库。
func srcPull(delivery string) *py.OD {
	return py.NewOD("delivery_id", delivery, "name", "pull_request", "action", "opened", "head_sha", srcSHA,
		"head_ref", "feat/x", "base_ref", "main", "pull_number", apitest.Num(7),
		"actor", "octocat", "write_access", true, "display_title", "pr: checkout",
		"raw", py.NewOD("pull_request", py.NewOD("number", apitest.Num(7),
			"head", py.NewOD("sha", srcSHA, "ref", "feat/x", "repo", py.NewOD("full_name", "victim/private")))))
}

// srcJob：一个已经在工位手上的作业。
type srcJob struct {
	w   *apitest.Worker
	c   *apitest.Claimed
	run *py.OD
}

// srcClaimed：注册工位 → 建 run（仓库按 full_name 自动登记）→ 认领它的作业（→ 开始执行）。
func srcClaimed(t *testing.T, e *apitest.Env, event func(string) *py.OD, begin bool) *srcJob {
	t.Helper()
	tag := strings.ReplaceAll(pgtest.NewIDOrPanic(), "-", "")[:8]
	w := runWorker(e, "w-sa-"+tag)
	run := runNew(e, event("d-"+tag), srcCheckout, nil, py.NewOD("repo", py.NewOD("provider", "atomgit", "full_name", srcRepo)))
	c := runClaimAny(t, w)
	if first := apitest.Str(runJobs(t, run)[0], "task_id"); c.TaskID != first {
		t.Fatalf("认领到的应是这个 run 的作业：认领到 %s，run 的第一个作业是 %s", c.TaskID, first)
	}
	if begin {
		w.Start(c)
	}
	return &srcJob{w: w, c: c, run: run}
}

// fetch：以工位的身份取这个任务的源码包。who 换成别的工位（nil 是持有它的那个）；fencing 为 nil 时不带 fencing 头。
func (j *srcJob) fetch(e *apitest.Env, who *apitest.Worker, fencing *int64, params ...[2]string) apitest.Resp {
	w := j.w
	if who != nil {
		w = who
	}
	headers := w.Headers()
	if fencing != nil {
		headers["x-ohpcd-fencing-token"] = strconv.FormatInt(*fencing, 10)
	}
	query := url.Values{}
	for _, p := range params {
		query.Set(p[0], p[1])
	}
	return e.Send(http.MethodGet, "/v1/runners/tasks/"+j.c.TaskID+"/source/archive?"+query.Encode(), headers, nil, "")
}

// srcStatus：任务此刻的状态（直接查库）。
func srcStatus(e *apitest.Env, taskID string) string {
	e.T.Helper()
	return accText(e.T, e.Scalar("SELECT status FROM tasks WHERE task_id = $1", pgtest.MustUUID(e.T, taskID)), "任务状态")
}

// srcLastEvent：任务审计链上的最后一条事件。
func srcLastEvent(e *apitest.Env, taskID string) *py.OD {
	e.T.Helper()
	data := apitest.OD(e.T, e.OK(e.Send(http.MethodGet, "/v1/audit/tasks/"+taskID+"/events", e.UserHeaders(apitest.Admin), nil, ""), 200), "events")
	items := apitest.List(e.T, data, "items")
	return apitest.OD(e.T, items[len(items)-1], "items")
}

// srcWantArchive：应答就是假接入层给的那份源码包。
func srcWantArchive(t *testing.T, r apitest.Resp, what string) {
	t.Helper()
	if r.Status != 200 {
		t.Fatalf("%s：得到 %d %s", what, r.Status, r.Text)
	}
	content := []byte(r.Text)
	if !bytes.Equal(content, srcArchive) {
		t.Fatalf("%s：应答体是 %d 字节，与接入层给的不一样", what, len(content))
	}
}

// srcWantTarContents：包里的内容原样可读：README、带执行位的 build.sh、指向 README.md 的符号链接 latest
// （接入层打包时要保住后两者）。
func srcWantTarContents(t *testing.T, content []byte) {
	t.Helper()
	gz, err := gzip.NewReader(bytes.NewReader(content))
	if err != nil {
		t.Fatalf("源码包不是 gzip：%v", err)
	}
	var names []string
	tr := tar.NewReader(gz)
	for {
		hdr, err := tr.Next()
		if err == io.EOF {
			break
		}
		if err != nil {
			t.Fatalf("读 tar：%v", err)
		}
		names = append(names, hdr.Name)
		switch hdr.Name {
		case "build.sh":
			body, err := io.ReadAll(tr)
			if err != nil {
				t.Fatalf("读 build.sh：%v", err)
			}
			if hdr.Mode != 0o755 || string(body) != "#!/bin/sh\necho hi\n" {
				t.Errorf("build.sh 的权限是 %o、内容是 %q", hdr.Mode, body)
			}
		case "latest":
			if hdr.Typeflag != tar.TypeSymlink || hdr.Linkname != "README.md" {
				t.Errorf("latest 应是指向 README.md 的符号链接：类型 %d、目标 %q", hdr.Typeflag, hdr.Linkname)
			}
		}
	}
	if got := strings.Join(names, ","); got != "README.md,build.sh,latest" {
		t.Errorf("包里的文件是 %s", got)
	}
}

// srcWantSource：认领到的作业里的 job.source（平台取自仓库登记的那一个：控制面取源码包时交给接入层）。
func srcWantSource(t *testing.T, job *srcJob, available bool, ref string) {
	t.Helper()
	apitest.Want(t, "job.source", runDig(t, job.c.Task, "payload", "job", "source"), apitest.JSON(t,
		`{"available": `+strconv.FormatBool(available)+`, "repository": "`+srcRepo+`", "ref": "`+ref+`", "sha": "`+srcSHA+
			`", "provider": "atomgit"}`))
}

// ═════════════════════════════════════════════════════════════
// 用例
// ═════════════════════════════════════════════════════════════

// SA1 推送事件建出的 run：工位认领到的作业里 job.source 齐全——仓库是触发构建的仓库，提交号是事件的头提交，
// ref 是触发的那个分支。
func TestSA1_TheClaimedJobNamesItsOwnSource(t *testing.T) {
	e, _ := newSrcEnv(t, true)
	job := srcClaimed(t, e, srcPush, false)
	srcWantSource(t, job, true, "refs/heads/main")
}

// SA2 工位取源码：字节与假接入层给的完全一致（真 tar.gz，可执行位与符号链接都在），请求带服务令牌与
// repo / ref / sha；审计链上恰一条 task.source_fetched；任务状态不变。
func TestSA2_TheWorkerGetsTheIngressBytesAndOneAuditEvent(t *testing.T) {
	e, fake := newSrcEnv(t, true)
	job := srcClaimed(t, e, srcPush, true)
	before := e.EventTypes(job.c.TaskID)
	r := job.fetch(e, nil, &job.c.Fencing, [2]string{"ref", "refs/heads/main"}, [2]string{"sha", srcSHA})
	srcWantArchive(t, r, "取源码包")
	if got := r.Header.Get("Content-Type"); got != "application/gzip" {
		t.Errorf("Content-Type 是 %q", got)
	}
	if got := r.Header.Get("X-Ohpcd-Archive-Sha"); got != srcSHA {
		t.Errorf("X-Ohpcd-Archive-Sha 是 %q", got)
	}
	if got := r.Header.Get("Cache-Control"); got != "no-store" {
		t.Errorf("Cache-Control 是 %q", got)
	}
	// 包里的内容原样可读：可执行位与符号链接都在
	srcWantTarContents(t, []byte(r.Text))
	// 控制面回调接入层：路径、查询参数、服务令牌、不收压缩编码
	call := fake.calls[len(fake.calls)-1]
	if call.method != "GET" || call.path != "/v1/repos/archive" {
		t.Errorf("接入层收到的请求是 %s %s", call.method, call.path)
	}
	if want := map[string]string{"repo": srcRepo, "ref": "refs/heads/main", "sha": srcSHA, "provider": "atomgit"}; !reflect.DeepEqual(call.params, want) {
		t.Errorf("接入层收到的查询参数是 %v，应为 %v", call.params, want)
	}
	if !call.tokenOK || call.acceptEncoding != "identity" {
		t.Errorf("接入层收到的鉴权对不对：%t；Accept-Encoding：%q", call.tokenOK, call.acceptEncoding)
	}
	// 审计链上多了恰一条：取的是哪个仓库的哪个提交、按哪个平台取的、取到了
	runWantStrings(t, "任务链上的事件", e.EventTypes(job.c.TaskID), append(append([]string(nil), before...), "task.source_fetched")...)
	event := srcLastEvent(e, job.c.TaskID)
	if apitest.Str(event, "event_type") != "task.source_fetched" {
		t.Fatalf("最后一条事件是 %s", py.Repr(event))
	}
	apitest.Want(t, "task.source_fetched 的载荷", apitest.Val(event, "payload"), apitest.JSON(t,
		`{"repository": "`+srcRepo+`", "ref": "refs/heads/main", "sha": "`+srcSHA+`", "ok": true, "provider": "atomgit"}`))
	// 取源码只是读：不改任务状态
	if got := srcStatus(e, job.c.TaskID); got != "running" {
		t.Errorf("取源码之后任务状态是 %q，应仍是 running", got)
	}
}

// SA3 别的工位、错的 fencing → 409；没有工位令牌 → 401；任务号不是 UUID → 422；审计链不变。
func TestSA3_OnlyTheHoldingWorkerCanFetch(t *testing.T) {
	e, fake := newSrcEnv(t, true)
	job := srcClaimed(t, e, srcPush, true)
	before := e.EventTypes(job.c.TaskID)
	other := runWorker(e, "w-sa-other")
	e.Fail(job.fetch(e, other, &job.c.Fencing), 409, "fencing_conflict")
	wrong := job.c.Fencing + 1
	e.Fail(job.fetch(e, nil, &wrong), 409, "fencing_conflict")
	e.Fail(job.fetch(e, nil, nil), 422, "validation_error")
	e.Fail(e.Send(http.MethodGet, "/v1/runners/tasks/"+job.c.TaskID+"/source/archive", nil, nil, ""), 401, "auth_required")
	e.Fail(e.Send(http.MethodGet, "/v1/runners/tasks/not-a-uuid/source/archive", job.w.FencedHeaders(job.c.Fencing), nil, ""),
		422, "validation_error")
	runWantStrings(t, "任务链上的事件", e.EventTypes(job.c.TaskID), before...)
	if len(fake.calls) != 0 {
		t.Errorf("这些请求都不该问到接入层，接入层却收到了 %d 个", len(fake.calls))
	}
}

// SA4 要别的提交 / 别的版本 → 422，不调接入层。
func TestSA4_AnotherCommitOrVersionIsRefusedWithoutAskingTheIngress(t *testing.T) {
	e, fake := newSrcEnv(t, true)
	job := srcClaimed(t, e, srcPush, true)
	before := e.EventTypes(job.c.TaskID)
	e.Fail(job.fetch(e, nil, &job.c.Fencing, [2]string{"sha", srcOtherSHA}), 422, "source_mismatch")
	e.Fail(job.fetch(e, nil, &job.c.Fencing, [2]string{"ref", "v1.0"}), 422, "source_mismatch")
	e.Fail(job.fetch(e, nil, &job.c.Fencing, [2]string{"ref", "refs/heads/release"}, [2]string{"sha", srcSHA}), 422, "source_mismatch")
	if len(fake.calls) != 0 {
		t.Errorf("要别的提交 / 版本时不该问接入层，接入层却收到了 %d 个", len(fake.calls))
	}
	runWantStrings(t, "任务链上的事件", e.EventTypes(job.c.TaskID), before...)
}

// SA5 接入层取不到 / 出错 / 限流 → 404 / 502 / 429，审计各记一条（ok=false、带错误码）；
// 之后接入层恢复，同一个任务照样能取。
func TestSA5_IngressFailuresAreReportedAndAuditedThenItRecovers(t *testing.T) {
	e, fake := newSrcEnv(t, true)
	job := srcClaimed(t, e, srcPush, true)
	answers := []struct {
		ingress int
		body    string
		status  int
		code    string
	}{
		{404, `{"detail": "git_fetch_failed: no such commit"}`, 404, "archive_unavailable"},
		{500, `{"detail": "forge exploded"}`, 502, "ingress_unreachable"},
		{429, `{"detail": "slow down"}`, 429, "archive_rate_limited"},
		{422, `{"detail": "sha is not a commit"}`, 422, "archive_rejected"},
	}
	for _, a := range answers {
		fake.answer = func() *http.Response { return saJSON(a.ingress, a.body) }
		e.Fail(job.fetch(e, nil, &job.c.Fencing, [2]string{"sha", srcSHA}), a.status, a.code)
		event := srcLastEvent(e, job.c.TaskID)
		if apitest.Str(event, "event_type") != "task.source_fetched" {
			t.Fatalf("接入层回 %d 之后，最后一条事件是 %s", a.ingress, py.Repr(event))
		}
		auditPayload := runDig(t, event, "payload")
		if apitest.Val(auditPayload, "ok") != false || apitest.Str(auditPayload, "error") != a.code || apitest.Str(auditPayload, "sha") != srcSHA {
			t.Errorf("接入层回 %d：审计载荷是 %s", a.ingress, py.Repr(auditPayload))
		}
	}
	// 接入层恢复：同一个任务照样能取，任务自始至终在这个工位手上
	fake.answer = srcArchiveReply
	srcWantArchive(t, job.fetch(e, nil, &job.c.Fencing, [2]string{"sha", srcSHA}), "接入层恢复之后取源码包")
	if got := srcStatus(e, job.c.TaskID); got != "running" {
		t.Errorf("任务状态是 %q，应仍是 running", got)
	}
	fetched := 0
	for _, eventType := range e.EventTypes(job.c.TaskID) {
		if eventType == "task.source_fetched" {
			fetched++
		}
	}
	if fetched != len(answers)+1 {
		t.Errorf("审计链上应有 %d 条 task.source_fetched（取不到 %d 次 + 取到 1 次），得到 %d 条", len(answers)+1, len(answers), fetched)
	}
}

// SA6 没配接入层：作业里 available=false；工位来取 → 404 source_unavailable。
func TestSA6_WithoutAnIngressConfiguredThereIsNoSourceToGive(t *testing.T) {
	e, fake := newSrcEnv(t, false)
	job := srcClaimed(t, e, srcPush, true)
	srcWantSource(t, job, false, "refs/heads/main")
	e.Fail(job.fetch(e, nil, &job.c.Fencing, [2]string{"sha", srcSHA}), 404, "source_unavailable")
	if len(fake.calls) != 0 {
		t.Errorf("没配接入层时不该问接入层，接入层却收到了 %d 个", len(fake.calls))
	}
}

// SA7 合并请求事件：仓库是目标仓库，合并请求编号交给接入层；载荷里的 fork 仓库名不外传。
func TestSA7_AMergeRequestHandsThePullNumberToTheIngress(t *testing.T) {
	e, fake := newSrcEnv(t, true)
	job := srcClaimed(t, e, srcPull, true)
	srcWantSource(t, job, true, "refs/heads/feat/x")
	// 工位把 with.ref 写成分支短写（github.head_ref 的写法）也要认
	srcWantArchive(t, job.fetch(e, nil, &job.c.Fencing, [2]string{"ref", "feat/x"}, [2]string{"sha", srcSHA}), "取源码包")
	call := fake.calls[len(fake.calls)-1]
	want := map[string]string{"repo": srcRepo, "ref": "refs/heads/feat/x", "sha": srcSHA, "pr": "7", "provider": "atomgit"}
	if !reflect.DeepEqual(call.params, want) {
		t.Errorf("接入层收到的查询参数是 %v，应为 %v（仓库是目标仓库；fork 仓库名不外传）", call.params, want)
	}
}

// SA8 等待审批期间也能取（不回 409）；任务上报结果、离开工位之后再取 → 409。
func TestSA8_WaitingForAPersonIsStillHeldButLeavingTheWorkerIsNot(t *testing.T) {
	e, _ := newSrcEnv(t, true)
	job := srcClaimed(t, e, srcPush, true)
	asked := apitest.OD(t, e.OK(e.Call(http.MethodPost, "/v1/runners/tasks/"+job.c.TaskID+"/ask-approval", job.w.FencedHeaders(job.c.Fencing),
		py.NewOD("action", "publish", "target", "registry/ohpcd/demo")), 200), "ask-approval")
	if apitest.Str(asked, "status") != "pending" || srcStatus(e, job.c.TaskID) != "waiting_human" {
		t.Fatalf("申请审批之后：status 是 %q，任务状态是 %q", apitest.Str(asked, "status"), srcStatus(e, job.c.TaskID))
	}
	// 等待审批期间任务还在这个工位手上：不能回 409（工位会丢掉本地状态）
	srcWantArchive(t, job.fetch(e, nil, &job.c.Fencing, [2]string{"sha", srcSHA}), "等待审批期间取源码包")
	// 审批只能由审批人名单里的人点：管理员也不行
	e.OK(accDecide(e, apitest.Str(asked, "request_id"), apitest.Approver, py.NewOD("approve", true)), 200)
	if got := srcStatus(e, job.c.TaskID); got != "running" {
		t.Fatalf("审批通过之后任务状态是 %q，应为 running", got)
	}
	srcWantArchive(t, job.fetch(e, nil, &job.c.Fencing, [2]string{"sha", srcSHA}), "审批通过之后取源码包")
	// 上报结果：任务离开工位（verifying）→ 再来取就是 409
	apitest.Want(t, "报结果的应答", job.w.Result(job.c, py.NewOD("conclusion", "success"), "mem://r/1", py.NewOD()),
		apitest.JSON(t, `{"status": "verifying"}`))
	e.Fail(job.fetch(e, nil, &job.c.Fencing, [2]string{"sha", srcSHA}), 409, "fencing_conflict")
}
