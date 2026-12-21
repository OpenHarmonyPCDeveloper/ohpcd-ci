package ciapi_test

// 手动触发入口的端到端连库测试的夹具：环境、假接入层与各处小工具。用例 MD1–MD11 在 manual_dispatch_entry_pgtest_test.go（MD1–MD4）与
// manual_dispatch_rerun_pgtest_test.go（MD5–MD11）里；MD12–MD13（工作流的停用 / 启用）在
// manual_dispatch_state_pgtest_test.go 里。
//
// 整条回路走一遍：用户 → 控制面 →（假）接入层 → 控制面自己的 POST /v1/runs → 库 → 工位把作业跑完。
// 全部经 HTTP（直接调 ServeHTTP）、真库。假接入层 mdFakeIngress 按契约应答控制面的三条出站调用，并且验
// 「Bearer 是不是服务令牌表里名为 ingress 的那一枚」；手动触发 / 重新运行时它照真接入层的做法合成
// workflow_dispatch 事件去调控制面的 POST /v1/runs。
//
// 接入层不出进程：用真的出站客户端（dispatch.Client），只把传输层换成一个进程内的 http.RoundTripper。
// 走真客户端而不是给 dispatch.Service 装一个桩，是为了让 MD7
//（回调带的令牌不对 → 接入层 401 → 502）也照真实路径跑到。
//
// 环境同验收套件（newAccEnvWith），另设服务令牌表与接入层地址。没给 OHPCD_CONTROL_TEST_DB_URL 时整组跳过
// （本机 gate）；交叉测试带上 env 文件才跑。夹具里的令牌、地址都是单元测试夹具值，不是凭证。

import (
	"errors"
	"fmt"
	"github.com/OpenHarmonyPCDeveloper/ohpcd-ci/internal/control/dispatch"
	"github.com/OpenHarmonyPCDeveloper/ohpcd-kernel/control"
	"github.com/OpenHarmonyPCDeveloper/ohpcd-kernel/control/apitest"
	"github.com/OpenHarmonyPCDeveloper/ohpcd-kernel/py"
	"io"
	"net/http"
	"net/url"
	"sort"
	"strings"
	"testing"
)

var (
	// mdSvcToken：SVC_TOKEN——服务令牌表里名为 ingress 的那一枚：回调接入层时带的也是它（单元测试夹具值）
	mdSvcToken = "md-svc-" + strings.Repeat("M", 45)
	// mdWrongToken：MD7 换上的那枚错令牌（假接入层不认：一律 401 → 502）
	mdWrongToken = "not-the-ingress-token-" + strings.Repeat("x", 40)
)

const (
	mdIngressURL = "http://ingress.test"
	mdSHA        = "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa"
	// 另外两个普通用户
	mdBob   = "bob"
	mdCarol = "carol"
	// 仓库里的工作流路径
	mdCI         = ".github/workflows/ci.yml"
	mdRelease    = ".github/workflows/release.yml"
	mdNumbered   = ".github/workflows/numbered.yml"
	mdGhost      = ".github/workflows/ghost.yml"
	mdBroken     = ".github/workflows/broken.yml"
	mdUnrunnable = ".github/workflows/unrunnable.yml"
)

// ── 托管平台上的工作流文件 ────────────────────────────

// mdPushOnly：只有 push 才触发的工作流（不能手动运行）。
const mdPushOnly = `
name: CI
on: push
jobs:
  build:
    runs-on: ubuntu-latest
    steps:
      - run: echo build
`

// mdManual：release.yml——声明了三个手动触发输入（一个必填）。
const mdManual = `
name: Release
on:
  workflow_dispatch:
    inputs:
      environment:
        description: 部署到哪个环境
        required: true
        type: environment
      debug:
        type: boolean
        default: false
      target:
        type: choice
        options: [staging, production]
        default: staging
jobs:
  build:
    runs-on: ubuntu-latest
    steps:
      - run: echo "$ENVIRONMENT"
        env:
          ENVIRONMENT: ${{ inputs.environment }}
`

// mdNumberedContent：numbered.yml——数字参数：retries 没有默认值（不填就不给值），ratio 有。
const mdNumberedContent = `
name: Numbered
on:
  workflow_dispatch:
    inputs:
      retries:
        description: 重试几次
        type: number
      ratio:
        type: number
        default: 0.5
jobs:
  build:
    runs-on: ubuntu-latest
    steps:
      - run: echo "$RETRIES"
        env:
          RETRIES: ${{ inputs.retries }}
`

// mdUnrunnableContent：unrunnable.yml——作业级 uses 指向接入层上取不到的仓库（someone/repo@v1）：建 run 时
// 取被调用的工作流，接入层回 404，run 一建出来就以 startup_failure 结案，不用工位就有一个「已结束」的 run。
const mdUnrunnableContent = `
on: workflow_dispatch
jobs:
  a:
    uses: someone/repo/.github/workflows/x.yml@v1
`

// mdReleaseInputs：RELEASE_INPUTS——release.yml 只声明了一个必填参数；其余的靠默认值。
func mdReleaseInputs() *py.OD { return py.NewOD("environment", "staging") }

// ── 假接入层 ───────────────────────────────────────────────────────────────────

// mdCall：假接入层收到的每一个请求。
type mdCall struct {
	method string
	path   string
	params map[string]string
	body   *py.OD // 请求体解出来的对象；没有请求体时是 nil
}

// dict：形状是 {method, path, params, json}（做相等断言用）。
// 没有请求体时 json 是不带类型的 nil（accEq 分不清带类型的空指针与 nil）。
func (c mdCall) dict() *py.OD {
	var body any
	if c.body != nil {
		body = c.body
	}
	return py.NewOD("method", c.method, "path", c.path, "params", c.paramsDict(), "json", body)
}

// mdWantCall：断言接入层收到的一个请求与字面量一致（{method, path, params, json}）。
// 逐键比较，不相等时按 JSON 报出不同的那一项——整体比较的失败信息里嵌套对象只显示成内存地址，看不出差在哪。
func mdWantCall(t *testing.T, what string, call mdCall, wantLiteral string) {
	t.Helper()
	want := apitest.OD(t, apitest.JSON(t, wantLiteral), "接入层请求的字面量")
	got := call.dict()
	if !apitest.HasKeys(got, want.Keys...) {
		t.Errorf("%s：键集应为 %v，实际是 %v", what, want.Keys, got.Keys)
		return
	}
	for _, key := range want.Keys {
		gotVal, wantVal := apitest.Val(got, key), apitest.Val(want, key)
		if !apitest.Eq(gotVal, wantVal) {
			t.Errorf("%s：%s 得到 %s，应为 %s", what, key, mdJSON(t, gotVal), mdJSON(t, wantVal))
		}
	}
}

// mdJSON：断言失败信息里用的 JSON 文本（排不出来的退回 Go 的写法）。
func mdJSON(t *testing.T, v any) string {
	t.Helper()
	text, err := py.Dumps(v)
	if err != nil {
		return fmt.Sprintf("%#v", v)
	}
	return text
}

// paramsDict：查询参数（同名取最后一个）。
func (c mdCall) paramsDict() *py.OD {
	out := py.NewOD()
	keys := make([]string, 0, len(c.params))
	for key := range c.params {
		keys = append(keys, key)
	}
	sort.Strings(keys)
	for _, key := range keys {
		out.Set(key, c.params[key])
	}
	return out
}

// mdFakeIngress：假接入层——按契约应答控制面的出站调用，并记下收到的每个请求。
type mdFakeIngress struct {
	e          *apitest.Env
	files      map[string]map[string]string // full_name → {工作流路径: 文件内容}
	heads      map[[2]string]string         // (full_name, 分支) → head_sha
	deliveries map[string]*py.OD            // delivery_id → 这一次手动触发的账
	calls      []mdCall
	// outage：预设故障——给出接入层的应答（或一个连接错误）；返回 (nil, nil) = 这次不故障，照常应答
	outage func(*http.Request) (*http.Response, error)
	// refuseRerun：投递不能重新运行（接入层 409）
	refuseRerun bool
	// loseRuns：触发时回成功，却一个 run 都不建（created=0）
	loseRuns bool
	// visibility：假接入层知道的「仓库在托管平台上是公开还是私有」（full_name → public / private / unknown），给
	// POST /v1/repos/source-direct 应答用（ADR-008 D5：批准接入、手动重新识别时控制面会问）。表里没有的仓库，
	// 这条路由照旧回 404 no route——控制面把它当作识别失败，不影响批准。
	visibility map[string]string
}

// forgetIdentification：把夹具里「接入仓库」那一步留下的请求从账上去掉。管理员批准接入时控制面会向接入层问一次
// 这个仓库在托管平台上是不是公开的（POST /v1/repos/source-direct，ADR-008 D5）；用例数的是被测的那一次操作
// 让接入层收到几个请求，夹具自己的这一次不算。
func (f *mdFakeIngress) forgetIdentification() {
	kept := f.calls[:0]
	for _, call := range f.calls {
		if call.method == http.MethodPost && call.path == "/v1/repos/source-direct" {
			continue
		}
		kept = append(kept, call)
	}
	f.calls = kept
}

// addRepo：托管平台上加一个仓库（分支缺省 main，头提交是 mdSHA）。
func (f *mdFakeIngress) addRepo(fullName string, files map[string]string) {
	if files == nil {
		files = map[string]string{}
	}
	f.files[fullName] = files
	f.heads[[2]string{fullName, "main"}] = mdSHA
}

// resolve：_resolve——仓库在这个 ref 上的头提交；解析不了 ok 为 false。
func (f *mdFakeIngress) resolve(repo, ref string) (string, bool) {
	if sha, ok := f.heads[[2]string{repo, ref}]; ok {
		return sha, true
	}
	if ref == mdSHA {
		return mdSHA, true
	}
	return "", false
}

// mdTransport：把出站请求交给假接入层的传输层（httpx.MockTransport 的对应物）。
type mdTransport struct{ fake *mdFakeIngress }

func (t mdTransport) RoundTrip(req *http.Request) (*http.Response, error) { return t.fake.handle(req) }

// handle：handler——每个请求都先记下来，再验令牌、看有没有预设故障，最后按路径分派。
// 控制面的出站客户端在测试自己的协程里同步调用它，所以这里可以直接用 t.Fatalf。
func (f *mdFakeIngress) handle(req *http.Request) (*http.Response, error) {
	var body *py.OD
	if req.Body != nil {
		raw, err := io.ReadAll(req.Body)
		if err != nil {
			return nil, err
		}
		if len(raw) > 0 {
			value, err := py.DecodeJSONOrdered(raw)
			if err != nil {
				return nil, err
			}
			body, _ = value.(*py.OD)
		}
	}
	f.calls = append(f.calls, mdCall{method: req.Method, path: req.URL.Path, params: mdQueryOf(req), body: body})
	if req.Header.Get("Authorization") != "Bearer "+mdSvcToken {
		return mdDetailReply(http.StatusUnauthorized, "invalid token"), nil
	}
	if f.outage != nil {
		if down, err := f.outage(req); down != nil || err != nil {
			return down, err
		}
	}
	switch {
	case req.Method == http.MethodGet && req.URL.Path == "/v1/repos/workflows":
		return f.listing(req.URL.Query())
	case req.Method == http.MethodPost && req.URL.Path == "/v1/dispatch":
		return f.dispatch(body), nil
	case req.Method == http.MethodPost && req.URL.Path == "/v1/repos/source-direct" && body != nil:
		if vis, known := f.visibility[apitest.Str(body, "repo")]; known {
			// 契约见 dispatch.Client.RepoSourceDirect：六个键都要有；不能直连时取法与地址是空串
			answer := py.NewOD("provider", "atomgit", "visibility", vis, "supported", vis == "public",
				"method", "", "archive_url_prefix", "", "git_url", "")
			if vis == "public" {
				answer.Set("method", "archive")
				answer.Set("archive_url_prefix", "https://atomgit.example.test/archive/")
			}
			return f.reply(http.StatusOK, answer), nil
		}
	}
	parts := strings.Split(req.URL.Path, "/")
	if req.Method == http.MethodPost && len(parts) == 5 && parts[4] == "rerun" {
		return f.rerun(parts[3], body)
	}
	return mdDetailReply(http.StatusNotFound, "no route: "+req.URL.Path), nil
}

// mdQueryOf：请求的查询参数 → 字符串字典（同名取最后一个）。
func mdQueryOf(req *http.Request) map[string]string {
	out := map[string]string{}
	for key, values := range req.URL.Query() {
		if len(values) > 0 {
			out[key] = values[len(values)-1]
		}
	}
	return out
}

// listing：_listing——该仓库在 ref 上的全部工作流文件（按路径排序）；仓库或 ref 解析不了 → 404。
func (f *mdFakeIngress) listing(params url.Values) (*http.Response, error) {
	repo := params.Get("repo")
	ref := params.Get("ref")
	if ref == "" {
		ref = "main"
	}
	files, known := f.files[repo]
	if _, ok := f.resolve(repo, ref); !known || !ok {
		return mdDetailReply(http.StatusNotFound, "ref not found: "+repo+"@"+ref), nil
	}
	paths := make([]string, 0, len(files))
	for path := range files {
		paths = append(paths, path)
	}
	sort.Strings(paths)
	items := make([]any, 0, len(paths))
	for _, path := range paths {
		items = append(items, py.NewOD("path", path, "content", files[path]))
	}
	return f.reply(http.StatusOK, py.NewOD("repo", repo, "ref", ref, "head_sha", mdSHA, "items", items)), nil
}

// dispatch：_dispatch——手动触发：记下这次的账，合成事件回调控制面，回 {delivery_id, head_sha, created, runs}。
func (f *mdFakeIngress) dispatch(body *py.OD) *http.Response {
	repo, ref, workflow := apitest.Str(body, "repo"), apitest.Str(body, "ref"), apitest.Str(body, "workflow")
	sha, ok := f.resolve(repo, ref)
	if !ok {
		return mdDetailReply(http.StatusBadRequest, fmt.Sprintf("解析不了 ref %s", py.ReprStr(ref)))
	}
	if _, has := f.files[repo][workflow]; !has {
		return mdDetailReply(http.StatusBadRequest,
			fmt.Sprintf("%s 上没有可用的 workflow：%s", py.ReprStr(ref), workflow))
	}
	deliveryID := apitest.Str(body, "delivery_id")
	f.deliveries[deliveryID] = py.NewOD("repo", repo, "ref", ref, "head_sha", sha, "workflow", workflow,
		"actor", apitest.Val(body, "actor"), "inputs", apitest.Val(body, "inputs"))
	return f.result(deliveryID, sha, []any{f.submit(deliveryID)})
}

// rerun：_rerun——把一条投递里的工作流再触发一遍：新的投递号、新的 run；事件不改写（触发人还是当初那一个）。
func (f *mdFakeIngress) rerun(deliveryID string, body *py.OD) (*http.Response, error) {
	old, has := f.deliveries[deliveryID]
	if !has {
		return mdDetailReply(http.StatusNotFound, "delivery not found: "+deliveryID), nil
	}
	if f.refuseRerun {
		return mdDetailReply(http.StatusConflict, "delivery is not rerunnable"), nil
	}
	workflow := apitest.Str(body, "workflow")
	if workflow == "" {
		workflow = apitest.Str(old, "workflow")
	}
	// 同真接入层：指名的 workflow 必须是这条投递当初建出过 run 的那一个
	if workflow != apitest.Str(old, "workflow") {
		return mdDetailReply(http.StatusConflict, "delivery has no run for workflow: "+workflow), nil
	}
	id, err := control.NewUUID4()
	if err != nil {
		return nil, err
	}
	newID := "rerun-" + id.String() // 新的投递：新的 run
	next := py.NewOD()
	for _, key := range old.Keys {
		next.Set(key, old.Vals[key])
	}
	// 发起人、重新运行自哪条 run 另记（见 submit）
	next.Set("triggering_actor", apitest.Val(body, "actor"))
	next.Set("rerun_of", apitest.Val(body, "rerun_of"))
	f.deliveries[newID] = next
	return f.result(newID, apitest.Str(old, "head_sha"), []any{f.submit(newID)}), nil
}

// submit：_submit——照真接入层的做法：合成 workflow_dispatch 事件，调控制面的 POST /v1/runs。
func (f *mdFakeIngress) submit(deliveryID string) *py.OD {
	d := f.deliveries[deliveryID]
	if f.loseRuns { // 工作流跑了，却什么都没建出来
		return py.NewOD("workflow", apitest.Val(d, "workflow"), "created", false, "reason", "not triggerable")
	}
	ref := apitest.Str(d, "ref")
	if ref != mdSHA {
		ref = "refs/heads/" + ref
	}
	var actor any
	if name := apitest.Str(d, "actor"); name != "" {
		actor = name
	}
	event := py.NewOD("delivery_id", deliveryID, "name", "workflow_dispatch", "ref", ref, "head_sha", apitest.Val(d, "head_sha"),
		"actor", actor, "write_access", true, "display_title", "手动触发 "+apitest.Str(d, "workflow"), "inputs", apitest.Val(d, "inputs"))
	for _, key := range []string{"triggering_actor", "rerun_of"} { // 重新运行的投递才有
		if v := apitest.Val(d, key); v != nil {
			event.Set(key, v)
		}
	}
	// 回调不经过 handle，不计入 calls
	r := f.e.Call(http.MethodPost, "/v1/runs", mdSvcHeaders(),
		py.NewOD("repo", py.NewOD("provider", "atomgit", "full_name", apitest.Val(d, "repo")), "event", event,
			"workflow", py.NewOD("path", apitest.Val(d, "workflow"), "content", f.files[apitest.Str(d, "repo")][apitest.Str(d, "workflow")])))
	data := apitest.OD(f.e.T, f.e.OK(r, http.StatusOK), "POST /v1/runs 的应答")
	item := py.NewOD("workflow", apitest.Val(d, "workflow"), "created", apitest.Val(data, "created"), "reason", apitest.Val(data, "reason"))
	if run, _ := apitest.Val(data, "run").(*py.OD); run != nil {
		item.Set("run_id", apitest.Val(run, "run_id"))
		item.Set("run_number", apitest.Val(run, "run_number"))
	}
	return item
}

// result：_result——{delivery_id, head_sha, runs, created}；created 是带 run_id 的引用数。
func (f *mdFakeIngress) result(deliveryID, headSHA string, runs []any) *http.Response {
	created := 0
	for _, ref := range runs {
		if apitest.Str(ref.(*py.OD), "run_id") != "" {
			created++
		}
	}
	return f.reply(http.StatusOK, py.NewOD("delivery_id", deliveryID, "head_sha", headSHA, "runs", runs,
		"created", apitest.Num(int64(created))))
}

// reply：接入层的一次 JSON 应答。
func (f *mdFakeIngress) reply(status int, body *py.OD) *http.Response {
	text, err := py.Dumps(body)
	if err != nil {
		f.e.T.Fatalf("假接入层的应答编码不了：%v", err)
	}
	return mdRespond(status, "application/json", text)
}

// mdRespond：一个应答的原始形态（预设故障用：可以不是 JSON）。
func mdRespond(status int, contentType, text string) *http.Response {
	return &http.Response{
		StatusCode:    status,
		Header:        http.Header{"Content-Type": []string{contentType}},
		Body:          io.NopCloser(strings.NewReader(text)),
		Proto:         "HTTP/1.1",
		ProtoMajor:    1,
		ProtoMinor:    1,
		ContentLength: int64(len(text)),
	}
}

// mdDetailReply：接入层错误应答的常见写法 {"detail": "…"}。
func mdDetailReply(status int, detail string) *http.Response {
	text, _ := py.Dumps(py.NewOD("detail", detail))
	return mdRespond(status, "application/json", text)
}

// mdOutage：对每个请求都回同一个应答。
func mdOutage(answer func() (*http.Response, error)) func(*http.Request) (*http.Response, error) {
	return func(*http.Request) (*http.Response, error) { return answer() }
}

// mdConnectError：连接不上接入层（传输层直接报错）。
func mdConnectError() (*http.Response, error) {
	return nil, errors.New("connection refused")
}

// ── 环境 ─────────────────────────────────────────────────────────────────────

// newMDEnv：每个用例一张白纸（同验收套件）+ 服务令牌表 + 接入层地址；接入层换成假服务器：进程内唯一的那个出站
// 客户端经 UseClient 注入。令牌是门户签的四枚 JWT（管理员 / alice / bob / carol）。
func newMDEnv(t *testing.T) (*apitest.Env, *mdFakeIngress) {
	t.Helper()
	e := newCIEnv(t, map[string]string{
		"OHPCD_CONTROL_SERVICE_TOKENS": "ingress:" + mdSvcToken,
		"OHPCD_CONTROL_INGRESS_URL":    mdIngressURL,
	})
	for _, who := range []string{mdBob, mdCarol} {
		e.Tokens[who] = apitest.MakeToken(t, who, apitest.PortalSecret, 3600)
	}
	fake := &mdFakeIngress{
		e:          e,
		files:      map[string]map[string]string{},
		heads:      map[[2]string]string{},
		deliveries: map[string]*py.OD{},
		visibility: map[string]string{},
	}
	client, err := dispatch.NewClient(mdIngressURL, mdSvcToken, mdTransport{fake: fake})
	if err != nil {
		t.Fatalf("接入层出站客户端没建起来：%v", err)
	}
	ciOf(e).Dispatch.UseClient(client)
	// 用例结束：丢掉注入的客户端
	t.Cleanup(func() {
		ciOf(e).Dispatch.Close()
		client.Close()
	})
	return e, fake
}

// ── HTTP 小件 ────────────────────────────────────────────────────────────────

// mdSvcHeaders：接入层身份（服务令牌）的请求头。
func mdSvcHeaders() map[string]string {
	return map[string]string{"authorization": "Bearer " + mdSvcToken}
}

// mdBase：仓库接入接口的前缀。
func mdBase(repoID string) string { return "/v1/repo-access/" + repoID }

// mdHeaders：who 是空串时是服务令牌，否则是那个用户的门户令牌。
func mdHeaders(e *apitest.Env, who string) map[string]string {
	if who == "" {
		return mdSvcHeaders()
	}
	return e.UserHeaders(who)
}

// mdConnected：connected——who 申请接入一个仓库，管理员批准；返回 repo_id（申请人记在 repositories.requested_by 上）。
func mdConnected(e *apitest.Env, who, name string) string {
	e.T.Helper()
	req := apitest.OD(e.T, e.OK(e.Call(http.MethodPost, "/v1/repo-access-requests", e.UserHeaders(who),
		py.NewOD("provider", "atomgit", "full_name", name)), 200), "接入申请")
	decided := apitest.OD(e.T, e.OK(e.Call(http.MethodPost, "/v1/repo-access-requests/"+apitest.Str(req, "request_id")+"/decide",
		e.UserHeaders(apitest.Admin), py.NewOD("approve", true)), 200), "审批结果")
	return apitest.Str(decided, "repo_id")
}

// mdDispatch：dispatch——手动触发 release.yml（workflow_path 可以经 over 改）。who 为空串是服务令牌。
// inputs 默认给空：release.yml 有一个必填参数，指望它成功的那几次要自己带（mdReleaseInputs()）。
func mdDispatch(e *apitest.Env, repoID, who string, over *py.OD) apitest.Resp {
	body := runWith(py.NewOD("ref", "main", "workflow_path", mdRelease, "inputs", py.NewOD()), over)
	return e.Call(http.MethodPost, mdBase(repoID)+"/dispatch", mdHeaders(e, who), body)
}

// mdRerun：ask_rerun / rerun——who 对这条 run 发起重新运行。who 为空串是服务令牌。
func mdRerun(e *apitest.Env, runID, who string) apitest.Resp {
	return e.Send(http.MethodPost, "/v1/runs/"+runID+"/rerun", mdHeaders(e, who), nil, "")
}

// mdRerunRun：发起重新运行、断言成功，返回应答里的 run。
func mdRerunRun(e *apitest.Env, runID, who string) *py.OD {
	e.T.Helper()
	data := apitest.OD(e.T, e.OK(mdRerun(e, runID, who), 200), "重新运行的应答")
	return apitest.OD(e.T, apitest.Val(data, "run"), "重新运行建出的 run")
}

// mdDispatchFirst：手动触发、断言成功，返回接入层应答里 runs 的第一项。
func mdDispatchFirst(e *apitest.Env, repoID, who string, over *py.OD) *py.OD {
	e.T.Helper()
	data := apitest.OD(e.T, e.OK(mdDispatch(e, repoID, who, over), 200), "手动触发的应答")
	return mdFirstRun(e.T, data)
}

// mdDetail：detail——run 详情（形状同取消 / 重新运行的应答里的 run）。
func mdDetail(e *apitest.Env, runID, who string) *py.OD {
	e.T.Helper()
	return apitest.OD(e.T, e.OK(e.Send(http.MethodGet, "/v1/runs/"+runID, e.UserHeaders(who), nil, ""), 200), "run 详情")
}

// mdRunList：GET /v1/runs 的 data（{items, total, limit, offset}）。
func mdRunList(e *apitest.Env, who string) *py.OD {
	e.T.Helper()
	return apitest.OD(e.T, e.OK(e.Send(http.MethodGet, "/v1/runs", e.UserHeaders(who), nil, ""), 200), "run 列表")
}

// mdCancel：取消一条 run（请求体为空）→ data 就是这条 run。
func mdCancel(e *apitest.Env, runID, who string) *py.OD {
	e.T.Helper()
	return apitest.OD(e.T, e.OK(e.Send(http.MethodPost, "/v1/runs/"+runID+"/cancel", e.UserHeaders(who), nil, ""), 200), "取消的应答")
}

// mdDispatched：dispatched(fake)——接入层收到的 POST /v1/dispatch 请求体（一次触发在它之前还有一次列工作流的 GET）。
func mdDispatched(fake *mdFakeIngress) []*py.OD {
	out := []*py.OD{}
	for _, call := range fake.calls {
		if call.path == "/v1/dispatch" {
			out = append(out, call.body)
		}
	}
	return out
}

// mdRefused：refused——触发一次、断言是 422 validation_error，返回文案。
func mdRefused(e *apitest.Env, repoID string, inputs, over *py.OD) string {
	e.T.Helper()
	rejected := e.Fail(mdDispatch(e, repoID, apitest.Plain, runWith(py.NewOD("inputs", inputs), over)),
		http.StatusUnprocessableEntity, "validation_error")
	return apitest.Str(rejected, "message")
}

// ── 工位 ─────────────────────────────────────────────────────────────────────

// mdWorker：worker——认 ci.actions 的工位（有 linux 能力）。
func mdWorker(e *apitest.Env, hostname string) *apitest.Worker {
	e.T.Helper()
	return e.RegisterWorker(hostname, func(r *apitest.RegisterOptions) {
		r.Capabilities = []any{"linux", "shell"}
		r.TaskTypes = []any{"ci.actions"}
	})
}

// mdFinish：finish——假工位跑完一个作业：结果文件当产物上传 → 报结果 → 验收器一轮（真验收器，经
// /internal/verifications 交回结论）。
func mdFinish(e *apitest.Env, w *apitest.Worker, c *apitest.Claimed) {
	e.T.Helper()
	w.Start(c)
	mdFinishStarted(e, w, c)
}

// mdFinishStarted：mdFinish 去掉第一步——作业已经在工位手里。结果文件就是协议里 Runner 必写的 job-result.json。
func mdFinishStarted(e *apitest.Env, w *apitest.Worker, c *apitest.Claimed) {
	e.T.Helper()
	doc := py.NewOD("conclusion", "success", "steps", []any{py.NewOD("name", "run", "conclusion", "success")})
	text, err := py.Dumps(doc)
	if err != nil {
		e.T.Fatalf("结果文件编码不了：%v", err)
	}
	ref := w.Upload(c, []byte(text))
	apitest.Want(e.T, "报结果的应答", w.Result(c, py.NewOD("success", true, "conclusion", "success", "result", doc), ref, nil),
		apitest.JSON(e.T, `{"status": "verifying"}`))
	verify(e)
}

// mdClaim：工位领到一个任务（没领到即测试失败）。
func mdClaim(e *apitest.Env, w *apitest.Worker) *apitest.Claimed {
	e.T.Helper()
	c := w.Claim()
	if c == nil {
		e.T.Fatalf("工位 %s 应当领到作业，却没领到", w.Hostname)
	}
	return c
}

// mdRunNextJob：run_next_job——工位领走排在最前面的那个作业并跑完；返回作业任务里的 job（payload.job）。
func mdRunNextJob(e *apitest.Env, w *apitest.Worker) *py.OD {
	e.T.Helper()
	c := mdClaim(e, w)
	w.Start(c)
	job := runDig(e.T, c.Task, "payload", "job")
	mdFinishStarted(e, w, c)
	return job
}

// mdFinishedManualRun：finished_manual_run——who 的仓库里一条已经跑完的手动触发 run，外加一个闲下来的工位。
// 返回 (repo_id, 工位, run 引用)。
func mdFinishedManualRun(e *apitest.Env, fake *mdFakeIngress, who, name string) (string, *apitest.Worker, *py.OD) {
	e.T.Helper()
	repoID := mdConnected(e, who, name)
	fake.addRepo(name, map[string]string{mdRelease: mdManual})
	w := mdWorker(e, "w-"+who)
	first := mdDispatchFirst(e, repoID, who, py.NewOD("inputs", mdReleaseInputs()))
	mdRunNextJob(e, w)
	return repoID, w, first
}

// ── 断言的小件 ───────────────────────────────────────────────────────────────

// mdFirstRun：接入层的应答里 runs 的第一项。
func mdFirstRun(t *testing.T, data *py.OD) *py.OD {
	t.Helper()
	refs := apitest.List(t, data, "runs")
	if len(refs) == 0 {
		t.Fatalf("应答的 runs 里应当有 run 的引用，实际 %d 项", len(refs))
	}
	return apitest.OD(t, refs[0], "runs 的第一项")
}

// mdObj：按 Python 写法写的 JSON 原文 → 与应答正文同一形状的对象（做相等断言的期望值、或请求体里的 inputs）。
func mdObj(t *testing.T, literal string) *py.OD {
	t.Helper()
	return apitest.OD(t, apitest.JSON(t, literal), "JSON 原文")
}

// mdWantPaths：接入层收到的一串请求的路径依次是 want。
func mdWantPaths(t *testing.T, what string, calls []mdCall, want ...string) {
	t.Helper()
	got := make([]string, 0, len(calls))
	for _, call := range calls {
		got = append(got, call.path)
	}
	if len(got) != len(want) {
		t.Errorf("%s：接入层应收到 %d 个请求，实际 %d 个", what, len(want), len(got))
		return
	}
	for i := range want {
		if got[i] != want[i] {
			t.Errorf("%s：接入层收到的请求路径是 %v，应为 %v", what, got, want)
			return
		}
	}
}

// mdWantStrings：一串字符串依次是 want。
func mdWantStrings(t *testing.T, what string, got []string, want ...string) {
	t.Helper()
	if len(got) != len(want) {
		t.Errorf("%s：得到 %d 项，应为 %d 项", what, len(got), len(want))
		return
	}
	for i := range want {
		if got[i] != want[i] {
			t.Errorf("%s：得到 %v，应为 %v", what, got, want)
			return
		}
	}
}

// mdContains：文案里要含有一段文字。
func mdContains(t *testing.T, what, text, part string) {
	t.Helper()
	if !strings.Contains(text, part) {
		t.Errorf("%s：应包含 %q，实际是 %q", what, part, text)
	}
}
