package ciapi

// 手动触发入口的三条路由怎么接可见范围与参数校验（不连库、不联网）。
// 工作流停用 / 启用的那条路由（PUT …/workflows/state）自己的用例在 handlers_workflow_state_test.go；停用的工作流在
// 列出工作流、手动触发两条路由上的表现是这两个测试里的子测试。
//
// 仓库 / run 的服务函数与出站调用都换成桩：这里只盯路由层自己的事——谁调得到、换算出的 viewer 与 actor 是什么、
// 参数不合法在哪一步被挡、下游的错误码怎么原样出去、没配接入层时是 503。真 PG 上的端到端在
// manual_dispatch_pgtest_test.go。

import (
	"context"
	"encoding/json"
	"github.com/OpenHarmonyPCDeveloper/ohpcd-kernel/control/api"
	"io"
	"net/http"
	"net/http/httptest"
	"slices"
	"strconv"
	"strings"
	"testing"

	"github.com/jackc/pgx/v5"

	"github.com/OpenHarmonyPCDeveloper/ohpcd-ci/internal/control/dispatch"
	"github.com/OpenHarmonyPCDeveloper/ohpcd-ci/internal/control/runs"
	"github.com/OpenHarmonyPCDeveloper/ohpcd-kernel/control/domain"
	"github.com/OpenHarmonyPCDeveloper/ohpcd-kernel/control/repos"
	"github.com/OpenHarmonyPCDeveloper/ohpcd-kernel/py"
)

const (
	dsRepo       = "12345678-1234-4343-8444-555555555555" // alice 申请接入的仓库
	dsOtherRepo  = "87654321-4321-4343-8444-555555555555" // bob 的仓库：alice 看不到
	dsSuspended  = "11111111-1111-4111-8111-111111111111" // 已停用的仓库
	dsDisabled   = "12121212-1212-4212-8212-121212121212" // ci.yml 被停用的仓库
	dsGhost      = "00000000-0000-4000-8000-000000000000" // 谁申请的都不是
	dsDone       = "aaaaaaaa-aaaa-4aaa-8aaa-aaaaaaaaaaaa" // 已结束、经接入层建出来的 run
	dsRunning    = "bbbbbbbb-bbbb-4bbb-8bbb-bbbbbbbbbbbb" // 还没结束
	dsNoDelivery = "cccccccc-cccc-4ccc-8ccc-cccccccccccc" // 没有投递编号
	dsBusyRerun  = "abababab-abab-4bab-8bab-abababababab" // 上一次重新触发还没结束
	dsNewRun     = "dddddddd-dddd-4ddd-8ddd-dddddddddddd" // 重新运行建出的新 run
	dsOtherRun   = "eeeeeeee-eeee-4eee-8eee-eeeeeeeeeeee" // 别的工作流的 run
	dsCI         = ".github/workflows/ci.yml"
	dsWorkflows  = ".github/workflows/"
	dsHeadSHA    = "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa"
	dsIngress    = "http://127.0.0.1:8093"
)

// dsSvcToken：服务令牌 ingress 的占位值（单元测试用，不是凭证）。
var dsSvcToken = "dispatch-svc-" + strings.Repeat("S", 40)

// dsActors：三种门户用户与服务令牌的请求头（管理员名单里只有 admin）。
type dsActors struct{ alice, bob, admin, service string }

func dsActorsOf(t *testing.T) dsActors {
	t.Helper()
	user := func(sub, username string) string {
		return "Bearer " + makeToken(t, tokenPayload(map[string]any{"sub": sub, "username": username}), testSecret, "HS256")
	}
	return dsActors{alice: user("1", "alice"), bob: user("3", "bob"), admin: user("2", "admin"), service: "Bearer " + dsSvcToken}
}

// dsDeclaration：ci.yml 声明的输入——environment 必填；debug 可省，默认 false。
const dsDeclaration = "on:\n  workflow_dispatch:\n    inputs:\n      environment:\n        required: true\n" +
	"        type: environment\n      debug:\n        type: boolean\n        default: false\njobs: {}\n"

// dsMode：出站那一层怎么替。
type dsMode int

const (
	dsStubService dsMode = iota // 路由层测试：出站业务的三个函数换成桩
	dsStubIngress               // 路由 → 真的出站业务 → 替身接入层
	dsRealIngress               // 真的出站业务，按配置建客户端（没配接入层 → 503）
)

// dsViewer：桩收到的 viewer 换成文字（nil = 看全部）。
func dsViewer(viewer *string) string {
	if viewer == nil {
		return "<all>"
	}
	return *viewer
}

func dsRef(ref *string) string {
	if ref == nil {
		return "<nil>"
	}
	return *ref
}

// dispatchEnv：处理器 + 记调用的桩。仓库 / run 的查库几步记进 seen；出站那一层按模式记下实参
// （listed / triggered / replayed）与先后的调用（calls）。outboundErr 非空时出站那一层报这个错。
// 环境自己既是出站业务的桩，也是替身接入层。
type dispatchEnv struct {
	srv   *api.Server
	h     *handlers
	seen  map[string]string
	calls []string // 出站调用的先后（只有替身接入层那一层记）

	outboundErr error
	listing     *dispatch.Listing // 替身接入层：「取工作流文件」的应答
	listItems   []any             // 出站业务的桩：「取工作流文件」应答里的 items（nil = 空列表）
	dispatched  *dispatch.Result  // 替身接入层：「手动触发」的应答（nil = 建出了一个 run）
	replayed    *dispatch.Result  // 「重新运行」的应答
	replayIn    dispatch.ReplayInput
	runRow      *py.OD // 读新 run 时给的行
	loadErr     error  // 读新 run 时报的错（nil = 给 runRow）
	setStateErr error  // 停用 / 启用工作流时桩报的错（nil = 成功）
}

// newDispatchEnv：有接入层、令牌表里有 ingress 这一枚的配置；overrides 覆盖其中任意一项（值为 unset 的删掉）。
func newDispatchEnv(t *testing.T, overrides map[string]string, mode dsMode) *dispatchEnv {
	t.Helper()
	env := map[string]string{
		"OHPCD_CONTROL_ADMIN_USERNAMES": "admin",
		"OHPCD_CONTROL_SERVICE_TOKENS":  "ingress:" + dsSvcToken,
		"OHPCD_CONTROL_INGRESS_URL":     dsIngress,
	}
	for k, v := range overrides {
		if v == unset {
			delete(env, k)
			continue
		}
		env[k] = v
	}
	auth := testAuth(t, env)
	e := &dispatchEnv{seen: map[string]string{}}
	e.listing = &dispatch.Listing{HeadSHA: dsHeadSHA}
	e.replayed = &dispatch.Result{DeliveryID: "dispatch-2", HeadSHA: dsHeadSHA, Created: json.Number("1"),
		Runs: []any{py.NewOD("workflow", dsCI, "run_id", dsNewRun, "run_number", json.Number("4"))}}
	e.runRow = py.NewOD("run_id", dsNewRun, "status", "queued", "jobs", []any{})
	outbound := &dispatch.Service{Config: dispatchConfig(t, auth, env)}
	if mode == dsStubIngress {
		outbound.GetIngress = func() (dispatch.Ingress, error) {
			if e.outboundErr != nil {
				return nil, e.outboundErr
			}
			return e, nil
		}
	}
	svc := &api.Services{Settings: auth.Settings, Repos: &repos.Service{}}
	h := newHandlers(api.NewHandlerBase(svc), &Services{Runs: &runs.Service{}, Dispatch: outbound})
	if mode == dsStubService {
		h.dispatchCaller = e
	}
	h.dispatchTx = func(_ context.Context, fn func(pgx.Tx) error) error { return fn(nil) }
	h.dispatchStore = &dispatchStore{
		// alice 申请接入的只有 dsRepo：别的仓库对她按不存在回答；管理员与服务令牌（viewer 为 nil）看全部
		getRepo: func(_ context.Context, _ pgx.Tx, repoID string, viewer *string) (*py.OD, error) {
			e.seen["repo"] = repoID + "|" + dsViewer(viewer)
			if repoID == dsGhost || (viewer != nil && !(repoID == dsRepo && *viewer == "alice")) {
				return nil, domain.NotFound("repository not found: " + repoID)
			}
			fullName := "ohpcd/other"
			if repoID == dsRepo {
				fullName = "ohpcd/demo"
			}
			// dsRepo 登记在 AtomGit 上，dsOtherRepo 登记在 GitHub 上（同一个接入层接两个平台）
			provider := "github"
			if repoID != dsOtherRepo {
				provider = "atomgit"
			}
			state := "active"
			if repoID == dsSuspended {
				state = "suspended"
			}
			return py.NewOD("repo_id", repoID, "provider", provider, "full_name", fullName, "state", state), nil
		},
		requireActive: func(_ context.Context, _ pgx.Tx, repoID string) error {
			e.seen["active"] = repoID
			if repoID == dsSuspended {
				return domain.Conflict("仓库已停用或已到期，不能手动触发构建").WithCode("repository_not_active")
			}
			return nil
		},
		// 只有 dsDisabled 这个仓库停用了 ci.yml
		disabledWorkflows: func(_ context.Context, _ pgx.Tx, repoID string) (map[string]bool, error) {
			e.seen["disabled"] = repoID
			if repoID == dsDisabled {
				return map[string]bool{dsCI: true}, nil
			}
			return map[string]bool{}, nil
		},
		// alice 是 dsRepo 的负责人：她在 dsRepo 上什么都能做；别的仓库她连看都看不到（上面 getRepo 已经回 404）
		requireOperate: func(_ context.Context, _ pgx.Tx, repoID string, viewer *string) error {
			e.seen["operate"] = repoID + "|" + dsViewer(viewer)
			if viewer != nil && !(repoID == dsRepo && *viewer == "alice") {
				return domain.NotFound("repository not found: " + repoID)
			}
			return nil
		},
		requireWorkflowEnabled: func(_ context.Context, _ pgx.Tx, repoID, workflowPath, what string) error {
			e.seen["workflow"] = repoID + "|" + workflowPath + "|" + what
			if repoID == dsDisabled && workflowPath == dsCI {
				return domain.Conflict("工作流已停用，不能" + what).WithCode("workflow_disabled")
			}
			return nil
		},
		// alice 申请接入的只有 dsRepo：别的仓库对她按不存在回答；启用之后没有记录（updated_by / updated_at 为 null）
		setWorkflowState: func(_ context.Context, _ pgx.Tx, repoID string, in repos.SetWorkflowStateInput) (*py.OD, error) {
			e.seen["set"] = repoID + "|" + py.Str(in.WorkflowPath) + "|" + py.Str(in.State) + "|" + dsViewerNil(in.Viewer) +
				"|" + in.Actor
			if e.setStateErr != nil {
				return nil, e.setStateErr
			}
			hers := repoID == dsRepo && in.Viewer != nil && *in.Viewer == "alice"
			if repoID == dsGhost || (in.Viewer != nil && !hers) {
				return nil, domain.NotFound("repository not found: " + repoID)
			}
			var by, at any
			if py.Str(in.State) == "disabled_manually" {
				by, at = in.Actor, "2026-12-07T12:00:00Z"
			}
			return py.NewOD("repo_id", repoID, "workflow_path", in.WorkflowPath, "state", in.State,
				"updated_by", by, "updated_at", at), nil
		},
		// dsDone 属于 alice 的仓库
		rerunTarget: func(_ context.Context, _ pgx.Tx, runID string, viewer *string) (*runs.RerunTarget, error) {
			e.seen["target"] = runID + "|" + dsViewer(viewer)
			if viewer != nil && *viewer != "alice" {
				return nil, domain.NotFound("run not found: " + runID)
			}
			switch runID {
			case dsRunning:
				return nil, domain.Conflict("run 还没结束").WithCode("run_not_completed")
			case dsNoDelivery:
				return nil, domain.Conflict("run 没有投递编号").WithCode("run_not_replayable")
			case dsBusyRerun:
				return nil, domain.Conflict("上一次重新触发还没结束，等它结束后再重新触发").WithCode("rerun_in_progress")
			}
			return &runs.RerunTarget{DeliveryID: "delivery-of-" + runID[:8], WorkflowPath: dsCI, RunID: runID}, nil
		},
		getRun: func(_ context.Context, _ pgx.Tx, runID string, viewer *string) (*py.OD, error) {
			e.seen["loaded"] = runID + "|" + dsViewer(viewer)
			if e.loadErr != nil {
				return nil, e.loadErr
			}
			if e.runRow != nil {
				return e.runRow, nil
			}
			return py.NewOD("run_id", runID, "status", "queued", "jobs", []any{}), nil
		},
	}
	e.srv = newTestServer(t, auth, svc, h)
	e.srv.OnPanic = func(_ *http.Request, v any) {
		t.Helper()
		t.Errorf("处理器抛了没预料到的异常：%v", v)
	}
	e.h = h
	return e
}

// dsWire：记请求的假接入层（httpx.MockTransport 的对应物）——不替出站业务，只看线上格式。取工作流文件回一份
// 声明了输入的 ci.yml，触发回「建出了一个 run」。
type dsWire struct {
	seen []dsWireRequest
}

type dsWireRequest struct{ method, target, body string }

func (w *dsWire) RoundTrip(req *http.Request) (*http.Response, error) {
	var raw []byte
	if req.Body != nil {
		raw, _ = io.ReadAll(req.Body)
	}
	w.seen = append(w.seen, dsWireRequest{method: req.Method, target: req.URL.RequestURI(), body: string(raw)})
	var answer *py.OD
	if req.Method == http.MethodGet {
		answer = py.NewOD("repo", "ohpcd/demo", "ref", "main", "head_sha", dsHeadSHA,
			"items", []any{py.NewOD("path", dsCI, "content", dsDeclaration)})
	} else {
		answer = py.NewOD("delivery_id", "dispatch-1", "head_sha", dsHeadSHA,
			"runs", []any{py.NewOD("workflow", dsCI, "created", true, "reason", nil, "run_id", dsNewRun)},
			"created", json.Number("1"))
	}
	text, err := py.Dumps(answer)
	if err != nil {
		return nil, err
	}
	return &http.Response{StatusCode: http.StatusOK, Header: http.Header{"Content-Type": {"application/json"}},
		Body: io.NopCloser(strings.NewReader(text)), ContentLength: -1}, nil
}

// dsViewerNil：桩收到的 viewer 换成文字（nil 记成 <nil>）。
func dsViewerNil(viewer *string) string {
	if viewer == nil {
		return "<nil>"
	}
	return *viewer
}

// 出站业务的三个函数（路由层测试的桩）：记下实参，按预设应答。

func (e *dispatchEnv) ListWorkflows(_ context.Context, repo string, ref *string, provider string) (*py.OD, error) {
	e.seen["listed"] = repo + "|" + dsRef(ref)
	e.seen["listed_provider"] = provider
	if e.outboundErr != nil {
		return nil, e.outboundErr
	}
	var echo any
	if ref != nil {
		echo = *ref
	}
	items := e.listItems
	if items == nil {
		items = []any{}
	}
	return py.NewOD("ref", echo, "head_sha", dsHeadSHA, "items", items), nil
}

func (e *dispatchEnv) Trigger(_ context.Context, in dispatch.TriggerInput) (*dispatch.Result, error) {
	e.seen["triggered"] = dsTriggered(in.Repo, in.Ref, in.WorkflowPath, in.Inputs, in.Actor)
	e.seen["triggered_provider"] = in.Provider
	if e.outboundErr != nil {
		return nil, e.outboundErr
	}
	return &dispatch.Result{DeliveryID: "dispatch-1", HeadSHA: dsHeadSHA, Created: json.Number("1")}, nil
}

func (e *dispatchEnv) Replay(_ context.Context, in dispatch.ReplayInput) (*dispatch.Result, error) {
	e.seen["replayed"] = in.DeliveryID + "|" + in.Actor + "|" + in.Workflow + "|" + in.RerunOf
	if e.outboundErr != nil {
		return nil, e.outboundErr
	}
	return e.replayed, nil
}

// dsTriggered：一次手动触发的实参写成一行文字（仓库、ref、工作流、发给接入层的 inputs、触发人）。
func dsTriggered(repo, ref, workflow string, inputs *py.OD, actor string) string {
	var given any = inputs
	if inputs == nil {
		given = py.NewOD()
	}
	return repo + "|" + ref + "|" + workflow + "|" + dsJSON(nil, given) + "|" + actor
}

// 替身接入层（路由 → 真的出站业务 → 这里）：出站的三条调用。

func (e *dispatchEnv) FetchWorkflows(_ context.Context, repo string, ref *string, provider string) (*dispatch.Listing, error) {
	e.calls = append(e.calls, "fetch_workflows")
	e.seen["listed"] = repo + "|" + dsRef(ref)
	e.seen["listed_provider"] = provider
	if e.outboundErr != nil {
		return nil, e.outboundErr
	}
	return e.listing, nil
}

func (e *dispatchEnv) Dispatch(_ context.Context, in dispatch.DispatchCall) (*dispatch.Result, error) {
	e.calls = append(e.calls, "dispatch")
	e.seen["triggered"] = dsTriggered(in.Repo, in.Ref, in.Workflow, in.Inputs, in.Actor)
	e.seen["triggered_provider"] = in.Provider
	if e.outboundErr != nil {
		return nil, e.outboundErr
	}
	if e.dispatched == nil {
		return &dispatch.Result{DeliveryID: "dispatch-1", HeadSHA: dsHeadSHA, Created: json.Number("1"),
			Runs: []any{py.NewOD("workflow", dsCI, "created", true, "reason", nil, "run_id", dsNewRun)}}, nil
	}
	return e.dispatched, nil
}

func (e *dispatchEnv) Rerun(_ context.Context, deliveryID string, in dispatch.RerunCall) (*dispatch.Result, error) {
	e.calls = append(e.calls, "rerun")
	e.replayIn = dispatch.ReplayInput{DeliveryID: deliveryID, Actor: in.Actor, Workflow: in.Workflow, RerunOf: in.RerunOf}
	e.seen["replayed"] = deliveryID + "|" + in.Actor + "|" + in.Workflow + "|" + in.RerunOf
	if e.outboundErr != nil {
		return nil, e.outboundErr
	}
	return e.replayed, nil
}

// dsBody：手动触发的请求体（ref=main、workflow_path=ci.yml、inputs={"env": "staging"}）；over 成对给出要改的键与值
// （值为 drop 的键不要；inputs 的值可以给 *py.OD、[]any 等任意 JSON 形状）。
func dsBody(over ...any) []byte {
	fields := []struct {
		key string
		val any
	}{{"ref", "main"}, {"workflow_path", dsCI}, {"inputs", py.NewOD("env", "staging")}}
	for i := 0; i+1 < len(over); i += 2 {
		for j := range fields {
			if fields[j].key == over[i] {
				fields[j].val = over[i+1]
			}
		}
	}
	body := py.NewOD()
	for _, f := range fields {
		if isDrop(f.val) {
			continue
		}
		body.Set(f.key, f.val)
	}
	text, err := py.Dumps(body)
	if err != nil {
		panic(err)
	}
	return []byte(text)
}

// isDrop：dsBody 的 over 里表示「这个键不要」。
func isDrop(v any) bool {
	_, ok := v.(*struct{})
	return ok
}

// dsReply：一次应答——状态码、成功时的 data、失败时的错误码与文案。
type dsReply struct {
	status  int
	data    *py.OD
	code    string
	message string
}

func dsParse(t *testing.T, rec *httptest.ResponseRecorder) dsReply {
	t.Helper()
	value, err := py.DecodeJSONOrdered(rec.Body.Bytes())
	if err != nil {
		t.Fatalf("应答不是 JSON（%d）：%s", rec.Code, rec.Body.String())
	}
	envelope, ok := value.(*py.OD)
	if !ok {
		t.Fatalf("应答不是一个对象（%d）：%s", rec.Code, rec.Body.String())
	}
	reply := dsReply{status: rec.Code}
	data, _ := envelope.Get("data")
	if succeeded, _ := envelope.Get("ok"); succeeded == true {
		if data != nil {
			reply.data = data.(*py.OD)
		}
		return reply
	}
	if data != nil {
		t.Fatalf("失败信封的 data 应为 null：%s", rec.Body.String())
	}
	problem, _ := envelope.Get("error")
	problemDict, ok := problem.(*py.OD)
	if !ok {
		t.Fatalf("失败信封里没有 error：%s", rec.Body.String())
	}
	code, _ := problemDict.Get("code")
	reply.code, _ = code.(string)
	message, _ := problemDict.Get("message")
	reply.message, _ = message.(string)
	return reply
}

func dsGet(srv *api.Server, path, authorization string) *httptest.ResponseRecorder {
	return serve(srv, http.MethodGet, path, dsHeaders(authorization), nil)
}

// dsPost：发一个 POST。带了请求体就按 JSON 发（Content-Type: application/json，同 httpx 的 json=）。
func dsPost(srv *api.Server, path, authorization string, body []byte) *httptest.ResponseRecorder {
	headers := dsHeaders(authorization)
	if len(body) > 0 {
		headers = append(headers, [2]string{"content-type", "application/json"})
	}
	return serve(srv, http.MethodPost, path, headers, body)
}

func dsHeaders(authorization string) [][2]string {
	if authorization == "" {
		return nil
	}
	return [][2]string{{"authorization", authorization}}
}

// dsWant：断言一次应答的状态码与错误码（成功时 code 留空），返回解析出来的信封。
func dsWant(t *testing.T, rec *httptest.ResponseRecorder, status int, code string) dsReply {
	t.Helper()
	reply := dsParse(t, rec)
	if reply.status != status || reply.code != code {
		t.Fatalf("想要 %d %q，得到 %d %q（%s）：%s", status, code, reply.status, reply.code, reply.message, rec.Body.String())
	}
	return reply
}

func dsJSON(t *testing.T, v any) string {
	if t != nil {
		t.Helper()
	}
	text, err := py.Dumps(v)
	if err != nil {
		if t == nil {
			panic(err)
		}
		t.Fatal(err)
	}
	return text
}

// dsNotSeen：这几步都没有发生过。
func (e *dispatchEnv) dsNotSeen(t *testing.T, keys ...string) {
	t.Helper()
	for _, key := range keys {
		if _, has := e.seen[key]; has {
			t.Errorf("不该发生的一步发生了：%s = %q", key, e.seen[key])
		}
	}
}

// ─────────────────────────────────────────────────────────────
// GET /v1/repo-access/{repo_id}/workflows
// ─────────────────────────────────────────────────────────────

func TestListWorkflowsRoute(t *testing.T) {
	who := dsActorsOf(t)
	listPath := "/v1/repo-access/" + dsRepo + "/workflows"

	t.Run("申请人列得出自己的仓库", func(t *testing.T) {
		e := newDispatchEnv(t, nil, dsStubService)
		reply := dsWant(t, dsGet(e.srv, listPath+"?ref=dev", who.alice), 200, "")
		if got := dsJSON(t, reply.data); got != `{"ref":"dev","head_sha":"`+dsHeadSHA+`","items":[]}` {
			t.Errorf("应答是 %s", got)
		}
		if e.seen["repo"] != dsRepo+"|alice" || e.seen["listed"] != "ohpcd/demo|dev" {
			t.Errorf("查库 / 出站的实参：%v", e.seen)
		}
		// 仓库登记的平台跟着一起交给接入层（这个仓库登记在 AtomGit 上）
		if e.seen["listed_provider"] != "atomgit" {
			t.Errorf("交给接入层的平台是 %q", e.seen["listed_provider"])
		}
	})

	t.Run("ref 可省，省了就是默认分支", func(t *testing.T) {
		e := newDispatchEnv(t, nil, dsStubService)
		reply := dsWant(t, dsGet(e.srv, listPath, who.alice), 200, "")
		if ref, _ := reply.data.Get("ref"); ref != nil {
			t.Errorf("没给 ref 时应答里的 ref 应为 null，得到 %v", ref)
		}
		if e.seen["listed"] != "ohpcd/demo|<nil>" {
			t.Errorf("出站的实参：%v", e.seen)
		}
	})

	t.Run("管理员与服务令牌看得到每个仓库", func(t *testing.T) {
		for _, c := range []struct{ name, auth string }{{"admin", who.admin}, {"service", who.service}} {
			e := newDispatchEnv(t, nil, dsStubService)
			dsWant(t, dsGet(e.srv, "/v1/repo-access/"+dsOtherRepo+"/workflows", c.auth), 200, "")
			if e.seen["repo"] != dsOtherRepo+"|<all>" || e.seen["listed"] != "ohpcd/other|<nil>" {
				t.Errorf("%s：查库 / 出站的实参：%v", c.name, e.seen)
			}
			// 这个仓库登记在 GitHub 上：交给接入层的就是 github
			if e.seen["listed_provider"] != "github" {
				t.Errorf("%s：交给接入层的平台是 %q", c.name, e.seen["listed_provider"])
			}
		}
	})

	t.Run("别人的仓库是 404，接入层没有被问", func(t *testing.T) {
		for _, c := range []struct{ who, auth, repo string }{
			{"bob", who.bob, dsRepo}, {"alice", who.alice, dsOtherRepo}, {"alice", who.alice, dsGhost}, {"bob", who.bob, dsGhost},
		} {
			e := newDispatchEnv(t, nil, dsStubService)
			dsWant(t, dsGet(e.srv, "/v1/repo-access/"+c.repo+"/workflows", c.auth), 404, domain.CodeNotFound)
			e.dsNotSeen(t, "listed")
		}
	})

	t.Run("不带令牌是 401", func(t *testing.T) {
		e := newDispatchEnv(t, nil, dsStubService)
		dsWant(t, dsGet(e.srv, listPath, ""), 401, domain.CodeAuthRequired)
	})

	t.Run("ref 不合法是 422，且在查库之前", func(t *testing.T) {
		for _, c := range []struct{ ref, why string }{
			{"a%20b", "含不允许的字符"},  // 空白
			{"main~x", "含不允许的字符"}, // git 不认的字符
			{"-main", "不能以 - 开头"},
			{"a..b", "不能含 .."},
			{strings.Repeat("x", 201), "200"}, // 过长：查询参数的长度约束
			{"", "1"},                         // 空：给了就必须是一个 ref，不当作「默认分支」
		} {
			e := newDispatchEnv(t, nil, dsStubService)
			reply := dsWant(t, dsGet(e.srv, listPath+"?ref="+c.ref, who.alice), 422, domain.CodeValidation)
			if !strings.Contains(reply.message, c.why) {
				t.Errorf("ref=%q：文案是 %q，应含 %q", c.ref, reply.message, c.why)
			}
			e.dsNotSeen(t, "repo", "listed")
		}
	})

	t.Run("没配接入层是 503", func(t *testing.T) {
		e := newDispatchEnv(t, map[string]string{"OHPCD_CONTROL_INGRESS_URL": ""}, dsRealIngress)
		reply := dsWant(t, dsGet(e.srv, listPath, who.alice), 503, dispatch.CodeIngressNotConfigured)
		if !strings.Contains(reply.message, "OHPCD_CONTROL_INGRESS_URL") {
			t.Errorf("文案是 %q", reply.message)
		}
		if _, has := e.seen["repo"]; !has {
			t.Error("仓库可见范围的判定应在 503 之前")
		}
	})

	t.Run("可见范围的判定在 503 之前", func(t *testing.T) {
		e := newDispatchEnv(t, map[string]string{"OHPCD_CONTROL_INGRESS_URL": ""}, dsRealIngress)
		dsWant(t, dsGet(e.srv, "/v1/repo-access/"+dsOtherRepo+"/workflows", who.alice), 404, domain.CodeNotFound)
		e.dsNotSeen(t, "listed")
	})

	t.Run("列表的每一项带 state", func(t *testing.T) {
		// 停用的那个是 disabled_manually，其余 active
		items := []any{
			py.NewOD("workflow_path", dsCI, "workflow_name", "CI", "manual", true, "inputs", []any{}),
			py.NewOD("workflow_path", dsWorkflows+"release.yml", "manual", false, "inputs", []any{}),
		}
		statesOf := func(e *dispatchEnv, path, auth string) []any {
			t.Helper()
			reply := dsWant(t, dsGet(e.srv, path, auth), 200, "")
			raw, _ := reply.data.Get("items")
			list, _ := raw.([]any)
			states := []any{}
			for _, item := range list {
				state, _ := item.(*py.OD).Get("state")
				states = append(states, state)
			}
			return states
		}
		e := newDispatchEnv(t, nil, dsStubService)
		e.listItems = items
		if got := statesOf(e, "/v1/repo-access/"+dsDisabled+"/workflows", who.admin); !slices.Equal(got, []any{"disabled_manually", "active"}) {
			t.Errorf("停用了 ci.yml 的仓库：每一项的状态是 %v", got)
		}
		if e.seen["disabled"] != dsDisabled {
			t.Errorf("查停用记录的仓库：%q", e.seen["disabled"])
		}
		// 别的仓库没有停用记录：全部启用
		e = newDispatchEnv(t, nil, dsStubService)
		e.listItems = items
		if got := statesOf(e, listPath, who.alice); !slices.Equal(got, []any{"active", "active"}) {
			t.Errorf("没有停用记录的仓库：每一项的状态是 %v", got)
		}
	})

	t.Run("下游的错误码原样出去", func(t *testing.T) {
		for _, c := range []struct {
			err    error
			status int
			code   string
		}{
			{dispatch.IngressUnreachable("接入层不可达或没有按时应答"), 502, dispatch.CodeIngressUnreachable},
			{domain.NotFound("仓库或分支在托管平台上不存在"), 404, domain.CodeNotFound},
		} {
			e := newDispatchEnv(t, nil, dsStubService)
			e.outboundErr = c.err
			dsWant(t, dsGet(e.srv, listPath, who.alice), c.status, c.code)
		}
	})
}

// ─────────────────────────────────────────────────────────────
// POST /v1/repo-access/{repo_id}/dispatch
// ─────────────────────────────────────────────────────────────

func TestDispatchRoute(t *testing.T) {
	who := dsActorsOf(t)
	const dispatchPath = "/v1/repo-access/" + dsRepo + "/dispatch"

	t.Run("申请人用她自己的名字触发", func(t *testing.T) {
		e := newDispatchEnv(t, nil, dsStubService)
		reply := dsWant(t, dsPost(e.srv, dispatchPath, who.alice, dsBody()), 200, "")
		if got, _ := reply.data.Get("delivery_id"); got != "dispatch-1" {
			t.Errorf("应答是 %s", dsJSON(t, reply.data))
		}
		if e.seen["repo"] != dsRepo+"|alice" || e.seen["active"] != dsRepo {
			t.Errorf("查库的实参：%v", e.seen)
		}
		if e.seen["triggered"] != `ohpcd/demo|main|`+dsCI+`|{"env":"staging"}|alice` {
			t.Errorf("发给接入层的：%q", e.seen["triggered"])
		}
		// 仓库登记在哪个托管平台，原样交给接入层（这个仓库登记在 AtomGit 上）
		if e.seen["triggered_provider"] != "atomgit" {
			t.Errorf("交给接入层的平台是 %q", e.seen["triggered_provider"])
		}
	})

	t.Run("管理员与服务令牌可以触发任何仓库", func(t *testing.T) {
		for _, c := range []struct{ name, auth, actor, viewer string }{
			{"admin", who.admin, "admin", "<all>"}, {"service", who.service, "service:ingress", "<all>"},
		} {
			e := newDispatchEnv(t, nil, dsStubService)
			dsWant(t, dsPost(e.srv, "/v1/repo-access/"+dsOtherRepo+"/dispatch", c.auth, dsBody()), 200, "")
			if e.seen["repo"] != dsOtherRepo+"|"+c.viewer {
				t.Errorf("%s：查库的实参：%v", c.name, e.seen)
			}
			if e.seen["triggered"] != `ohpcd/other|main|`+dsCI+`|{"env":"staging"}|`+c.actor {
				t.Errorf("%s：发给接入层的：%q", c.name, e.seen["triggered"])
			}
			// 另一个仓库登记在 GitHub 上：交给接入层的就是 github
			if e.seen["triggered_provider"] != "github" {
				t.Errorf("%s：交给接入层的平台是 %q", c.name, e.seen["triggered_provider"])
			}
		}
	})

	t.Run("允许的几种值原样交给下游", func(t *testing.T) {
		e := newDispatchEnv(t, nil, dsStubService)
		inputs := py.NewOD("s", "x", "b", true, "i", json.Number("3"), "f", json.Number("1.5"), "n", nil)
		dsWant(t, dsPost(e.srv, dispatchPath, who.alice, dsBody("inputs", inputs)), 200, "")
		if e.seen["triggered"] != `ohpcd/demo|main|`+dsCI+`|{"s":"x","b":true,"i":3,"f":1.5,"n":null}|alice` {
			t.Errorf("发给接入层的：%q", e.seen["triggered"])
		}
	})

	t.Run("inputs 可以不给", func(t *testing.T) {
		e := newDispatchEnv(t, nil, dsStubService)
		dsWant(t, dsPost(e.srv, dispatchPath, who.alice, dsBody("inputs", drop)), 200, "")
		if !strings.HasSuffix(e.seen["triggered"], `|{}|alice`) {
			t.Errorf("发给接入层的：%q", e.seen["triggered"])
		}
	})

	t.Run("别人的仓库是 404，什么都没有触发", func(t *testing.T) {
		for _, c := range []struct{ auth, repo string }{
			{who.bob, dsRepo}, {who.alice, dsOtherRepo}, {who.alice, dsGhost},
		} {
			e := newDispatchEnv(t, nil, dsStubService)
			dsWant(t, dsPost(e.srv, "/v1/repo-access/"+c.repo+"/dispatch", c.auth, dsBody()), 404, domain.CodeNotFound)
			e.dsNotSeen(t, "active", "triggered")
		}
	})

	t.Run("已停用的仓库是 409", func(t *testing.T) {
		e := newDispatchEnv(t, nil, dsStubService)
		dsWant(t, dsPost(e.srv, "/v1/repo-access/"+dsSuspended+"/dispatch", who.admin, dsBody()), 409, "repository_not_active")
		e.dsNotSeen(t, "workflow", "triggered")
	})

	t.Run("工作流被停用是 409，什么都没有触发", func(t *testing.T) {
		// 仓库是好的（已接入），拦在工作流这一层，接入层没有被要求触发
		e := newDispatchEnv(t, nil, dsStubService)
		reply := dsWant(t, dsPost(e.srv, "/v1/repo-access/"+dsDisabled+"/dispatch", who.admin, dsBody()), 409,
			"workflow_disabled")
		if !strings.Contains(reply.message, "手动触发构建") {
			t.Errorf("文案是 %q", reply.message)
		}
		if e.seen["workflow"] != dsDisabled+"|"+dsCI+"|手动触发构建" {
			t.Errorf("查工作流状态的实参：%q", e.seen["workflow"])
		}
		e.dsNotSeen(t, "triggered")
	})

	t.Run("启用的工作流不挡路", func(t *testing.T) {
		e := newDispatchEnv(t, nil, dsStubService)
		dsWant(t, dsPost(e.srv, dispatchPath, who.alice, dsBody()), 200, "")
		if e.seen["workflow"] != dsRepo+"|"+dsCI+"|手动触发构建" {
			t.Errorf("查工作流状态的实参：%q", e.seen["workflow"])
		}
	})

	t.Run("不带令牌是 401", func(t *testing.T) {
		e := newDispatchEnv(t, nil, dsStubService)
		dsWant(t, dsPost(e.srv, dispatchPath, "", dsBody()), 401, domain.CodeAuthRequired)
	})

	t.Run("请求体不合法是 422，且什么都不查", func(t *testing.T) {
		tooMany := py.NewOD()
		for n := 0; n < 65; n++ {
			tooMany.Set("i"+strconv.Itoa(n), "x")
		}
		for _, c := range []struct {
			patch []any
			why   string
		}{
			{[]any{"ref", nil}, "ref"},
			{[]any{"ref", ""}, "ref"},
			{[]any{"ref", "a b"}, "ref"},
			{[]any{"ref", "main\n"}, "ref"},
			{[]any{"workflow_path", nil}, "workflow_path"},
			{[]any{"workflow_path", "ci.yml"}, "workflow_path"},     // 不在 .github/workflows/ 下
			{[]any{"workflow_path", "src/ci.yml"}, "workflow_path"}, //
			{[]any{"workflow_path", ".github/workflows/ci.txt"}, "workflow_path"},
			{[]any{"workflow_path", ".github/workflows/../ci.yml"}, "workflow_path"},
			{[]any{"workflow_path", ".github/workflows//ci.yml"}, "workflow_path"},
			{[]any{"workflow_path", ".github/workflows/\\ci.yml"}, "workflow_path"}, // 反斜杠
			{[]any{"workflow_path", "/.github/workflows/ci.yml"}, "workflow_path"},
			{[]any{"inputs", []any{}}, "inputs"},
			{[]any{"inputs", py.NewOD("env", []any{"a"})}, "inputs"}, // 值只能是字符串 / 布尔 / 数字 / null
			{[]any{"inputs", py.NewOD("env", py.NewOD("x", json.Number("1")))}, "inputs"},
			{[]any{"inputs", py.NewOD("a b", "x")}, "输入名"}, // 输入名不合法
			{[]any{"inputs", py.NewOD("env", "a\x00b")}, "控制字符"},
			{[]any{"inputs", py.NewOD("env", strings.Repeat("x", 4097))}, "过长"},
			{[]any{"inputs", tooMany}, "最多 64 项"},
		} {
			e := newDispatchEnv(t, nil, dsStubService)
			reply := dsWant(t, dsPost(e.srv, dispatchPath, who.alice, dsBody(c.patch...)), 422, domain.CodeValidation)
			if !strings.Contains(reply.message, c.why) {
				t.Errorf("%v：文案是 %q，应含 %q", c.patch, reply.message, c.why)
			}
			e.dsNotSeen(t, "repo", "triggered")
		}
	})

	t.Run("NaN 是 422", func(t *testing.T) {
		// JSON 里的 NaN 能被解析出来（请求体的 JSON 解析与 Python 的 json 一样接受它）：不能让它流到接入层。
		e := newDispatchEnv(t, nil, dsStubService)
		content := []byte(`{"ref": "main", "workflow_path": ".github/workflows/ci.yml", "inputs": {"x": NaN}}`)
		reply := dsWant(t, dsPost(e.srv, dispatchPath, who.alice, content), 422, domain.CodeValidation)
		if !strings.Contains(reply.message, "NaN") {
			t.Errorf("文案是 %q", reply.message)
		}
		e.dsNotSeen(t, "triggered")
	})

	t.Run("下游的错误码原样出去", func(t *testing.T) {
		for _, c := range []struct {
			err    error
			status int
			code   string
		}{
			{dispatch.DispatchRejected("手动触发被接入层拒绝：解析不了 ref 'nope'"), 422, dispatch.CodeDispatchRejected},
			{domain.Validation("缺少必填的输入参数：environment"), 422, domain.CodeValidation},
			{dispatch.IngressUnreachable("接入层不可达或没有按时应答"), 502, dispatch.CodeIngressUnreachable},
		} {
			e := newDispatchEnv(t, nil, dsStubService)
			e.outboundErr = c.err
			reply := dsWant(t, dsPost(e.srv, dispatchPath, who.alice, dsBody()), c.status, c.code)
			if !strings.Contains(reply.message, c.err.Error()) {
				t.Errorf("文案是 %q，应含 %q", reply.message, c.err.Error())
			}
		}
	})

	// 路由 → 真的 Trigger → 桩接入层：输入对照工作流的声明校验、补上默认值之后才交给接入层。
	t.Run("输入先对照工作流的声明校验，再交给接入层", func(t *testing.T) {
		e := newDispatchEnv(t, nil, dsStubIngress)
		e.listing = &dispatch.Listing{HeadSHA: dsHeadSHA, Ref: strPtr("main"),
			Items: []dispatch.WorkflowFile{{Path: dsCI, Content: dsDeclaration}}}
		reply := dsWant(t, dsPost(e.srv, dispatchPath, who.alice, dsBody("inputs", py.NewOD("environment", "production"))), 200, "")
		if got, _ := reply.data.Get("delivery_id"); got != "dispatch-1" {
			t.Errorf("应答是 %s", dsJSON(t, reply.data))
		}
		if strings.Join(e.calls, ",") != "fetch_workflows,dispatch" || e.seen["listed"] != "ohpcd/demo|main" {
			t.Errorf("出站的调用：%v %v", e.calls, e.seen)
		}
		// 仓库登记的平台（这个仓库在 AtomGit 上）两次调用都带着
		if e.seen["listed_provider"] != "atomgit" || e.seen["triggered_provider"] != "atomgit" {
			t.Errorf("两次出站调用交给接入层的平台：%q / %q", e.seen["listed_provider"], e.seen["triggered_provider"])
		}
		// 漏填的 debug 取声明里的默认值，写成字符串
		if e.seen["triggered"] != `ohpcd/demo|main|`+dsCI+`|{"environment":"production","debug":"false"}|alice` {
			t.Errorf("发给接入层的：%q", e.seen["triggered"])
		}

		// 写了声明里没有的参数名：422 validation_error，接入层没有被要求触发
		e.calls, e.seen["triggered"] = nil, ""
		reply = dsWant(t, dsPost(e.srv, dispatchPath, who.alice,
			dsBody("inputs", py.NewOD("environment", "production", "surprise", "x"))), 422, domain.CodeValidation)
		if !strings.Contains(reply.message, "surprise") {
			t.Errorf("文案是 %q", reply.message)
		}
		if strings.Join(e.calls, ",") != "fetch_workflows" {
			t.Errorf("出站的调用：%v", e.calls)
		}

		// 这个分支上没有这个工作流：422 dispatch_rejected
		reply = dsWant(t, dsPost(e.srv, dispatchPath, who.alice, dsBody("workflow_path", dsWorkflows+"ghost.yml")), 422, dispatch.CodeDispatchRejected)
		if !strings.Contains(reply.message, "ghost.yml") {
			t.Errorf("文案是 %q", reply.message)
		}
	})

	// 路由 → 真的出站业务 → 真的出站客户端 → 记请求的假接入层：仓库登记的平台在两条调用的线上格式里——取文件是
	// 查询参数（排在 repo、ref 之后），触发是请求体的最后一个键。
	t.Run("线上格式带着仓库登记的平台", func(t *testing.T) {
		wire := &dsWire{}
		e := newDispatchEnv(t, nil, dsStubIngress)
		token := e.h.Dispatch.Config.IngressToken
		client, err := dispatch.NewClient(dsIngress, token, wire)
		if err != nil {
			t.Fatalf("NewClient: %v", err)
		}
		t.Cleanup(client.Close)
		e.h.Dispatch = &dispatch.Service{Config: e.h.Dispatch.Config,
			GetIngress: func() (dispatch.Ingress, error) { return client, nil }}

		dsWant(t, dsPost(e.srv, dispatchPath, who.alice, dsBody("inputs", py.NewOD("environment", "production"))), 200, "")
		if len(wire.seen) != 2 {
			t.Fatalf("接入层收到了 %d 个请求：%v", len(wire.seen), wire.seen)
		}
		if wire.seen[0].method != "GET" || wire.seen[0].target != "/v1/repos/workflows?repo=ohpcd%2Fdemo&ref=main&provider=atomgit" {
			t.Errorf("取工作流文件的请求行是 %s %s", wire.seen[0].method, wire.seen[0].target)
		}
		var body *py.OD
		if value, err := py.DecodeJSONOrdered([]byte(wire.seen[1].body)); err != nil {
			t.Fatalf("触发的请求体不是 JSON：%v", err)
		} else if body, _ = value.(*py.OD); body == nil {
			t.Fatalf("触发的请求体不是一个对象：%s", wire.seen[1].body)
		}
		if wire.seen[1].method != "POST" || wire.seen[1].target != "/v1/dispatch" {
			t.Errorf("触发的请求行是 %s %s", wire.seen[1].method, wire.seen[1].target)
		}
		if provider, _ := body.Get("provider"); provider != "atomgit" {
			t.Errorf("触发的请求体里平台是 %v", provider)
		}
		// provider 是最后一个键；漏填的 debug 取声明里的默认值，写成字符串
		if keys := body.Keys; strings.Join(keys, ",") != "repo,ref,workflow,inputs,actor,delivery_id,provider" {
			t.Errorf("触发的请求体的键序是 %v", keys)
		}
		if inputs, _ := body.Get("inputs"); dsJSON(t, inputs) != `{"environment":"production","debug":"false"}` {
			t.Errorf("触发的请求体里 inputs 是 %s", dsJSON(t, inputs))
		}
	})

	t.Run("没配接入层是 503（可见范围的判定在前）", func(t *testing.T) {
		e := newDispatchEnv(t, map[string]string{"OHPCD_CONTROL_INGRESS_URL": ""}, dsRealIngress)
		dsWant(t, dsPost(e.srv, dispatchPath, who.alice, dsBody()), 503, dispatch.CodeIngressNotConfigured)
		dsWant(t, dsPost(e.srv, "/v1/repo-access/"+dsOtherRepo+"/dispatch", who.alice, dsBody()), 404, domain.CodeNotFound)
	})
}

// ─────────────────────────────────────────────────────────────
// POST /v1/runs/{run_id}/rerun
// ─────────────────────────────────────────────────────────────

func TestRerunRoute(t *testing.T) {
	who := dsActorsOf(t)
	const donePath = "/v1/runs/" + dsDone + "/rerun"

	t.Run("申请人重新运行，拿到新的 run", func(t *testing.T) {
		e := newDispatchEnv(t, nil, dsStubService)
		reply := dsWant(t, dsPost(e.srv, donePath, who.alice, nil), 200, "")
		if got := dsJSON(t, reply.data); got != `{"run":{"run_id":"`+dsNewRun+`","status":"queued","jobs":[]}}` {
			t.Errorf("应答是 %s", got)
		}
		if e.seen["target"] != dsDone+"|alice" {
			t.Errorf("查库的实参：%v", e.seen)
		}
		// 发起人、只重新触发原 run 的那个工作流、被重新运行的 run：都交给接入层
		want := "delivery-of-" + dsDone[:8] + "|alice|" + dsCI + "|" + dsDone
		if e.seen["replayed"] != want {
			t.Errorf("发给接入层的：%q，应为 %q", e.seen["replayed"], want)
		}
		if e.seen["loaded"] != dsNewRun+"|alice" {
			t.Errorf("读新 run 的实参：%v", e.seen)
		}
	})

	t.Run("返回的是原 run 的那个工作流建出来的 run", func(t *testing.T) {
		// 接入层的应答里有别的工作流的 run
		e := newDispatchEnv(t, nil, dsStubService)
		e.replayed = &dispatch.Result{DeliveryID: "dispatch-2", HeadSHA: dsHeadSHA, Created: json.Number("2"), Runs: []any{
			py.NewOD("workflow", dsWorkflows+"other.yml", "run_id", dsOtherRun),
			py.NewOD("workflow", dsCI, "run_id", dsNewRun, "run_number", json.Number("4")),
		}}
		e.runRow = py.NewOD("run_id", dsNewRun, "status", "queued", "jobs", []any{})
		reply := dsWant(t, dsPost(e.srv, donePath, who.alice, nil), 200, "")
		run, _ := reply.data.Get("run")
		if got, _ := run.(*py.OD).Get("run_id"); got != dsNewRun {
			t.Errorf("返回的 run 是 %s", dsJSON(t, reply.data))
		}
		if e.seen["loaded"] != dsNewRun+"|alice" {
			t.Errorf("读新 run 的实参：%v", e.seen)
		}
	})

	t.Run("空请求体也行", func(t *testing.T) {
		e := newDispatchEnv(t, nil, dsStubService)
		dsWant(t, dsPost(e.srv, donePath, who.alice, []byte(`{}`)), 200, "")
	})

	t.Run("管理员与服务令牌可以重新运行", func(t *testing.T) {
		for _, c := range []struct{ name, auth, actor string }{{"admin", who.admin, "admin"}, {"service", who.service, "service:ingress"}} {
			e := newDispatchEnv(t, nil, dsStubService)
			dsWant(t, dsPost(e.srv, donePath, c.auth, nil), 200, "")
			if e.seen["target"] != dsDone+"|<all>" || e.seen["replayed"] != "delivery-of-"+dsDone[:8]+"|"+c.actor+"|"+dsCI+"|"+dsDone ||
				e.seen["loaded"] != dsNewRun+"|<all>" {
				t.Errorf("%s：查库 / 出站的实参：%v", c.name, e.seen)
			}
		}
	})

	t.Run("别人的 run 是 404，接入层没有被问", func(t *testing.T) {
		e := newDispatchEnv(t, nil, dsStubService)
		dsWant(t, dsPost(e.srv, donePath, who.bob, nil), 404, domain.CodeNotFound)
		e.dsNotSeen(t, "loaded")
		if len(e.calls) != 0 {
			t.Errorf("出站的调用：%v", e.calls)
		}
	})

	t.Run("不带令牌是 401", func(t *testing.T) {
		e := newDispatchEnv(t, nil, dsStubService)
		dsWant(t, dsPost(e.srv, donePath, "", nil), 401, domain.CodeAuthRequired)
	})

	t.Run("不能重新运行的 run 是 409", func(t *testing.T) {
		for _, c := range []struct{ runID, code, why string }{
			{dsRunning, "run_not_completed", "还没结束"},
			{dsNoDelivery, "run_not_replayable", "投递编号"},
			{dsBusyRerun, "rerun_in_progress", "上一次重新触发还没结束"},
		} {
			e := newDispatchEnv(t, nil, dsStubService)
			reply := dsWant(t, dsPost(e.srv, "/v1/runs/"+c.runID+"/rerun", who.admin, nil), 409, c.code)
			if !strings.Contains(reply.message, c.why) {
				t.Errorf("文案是 %q，应含 %q", reply.message, c.why)
			}
			if len(e.calls) != 0 {
				t.Errorf("%s：接入层被要求重新运行：%v", c.code, e.calls)
			}
		}
	})

	t.Run("下游的错误码原样出去", func(t *testing.T) {
		for _, c := range []struct {
			err    error
			status int
			code   string
		}{
			{domain.NotFound("投递在接入层不存在"), 404, domain.CodeNotFound},
			{domain.Conflict("不能重新运行").WithCode("run_not_replayable"), 409, "run_not_replayable"},
			{dispatch.DispatchRejected("重新运行被接入层拒绝：nope"), 422, dispatch.CodeDispatchRejected},
			{dispatch.IngressUnreachable("接入层不可达或没有按时应答"), 502, dispatch.CodeIngressUnreachable},
		} {
			e := newDispatchEnv(t, nil, dsStubService)
			e.outboundErr = c.err
			dsWant(t, dsPost(e.srv, donePath, who.alice, nil), c.status, c.code)
		}
	})

	// 兜底：接入层说建成了、库里却读不到——至少把接入层给的引用原样返回（带着 run_id）。
	t.Run("新 run 读不到时按接入层给的引用返回", func(t *testing.T) {
		e := newDispatchEnv(t, nil, dsStubService)
		e.loadErr = domain.NotFound("run not found: " + dsNewRun)
		reply := dsWant(t, dsPost(e.srv, donePath, who.alice, nil), 200, "")
		if got := dsJSON(t, reply.data); got != `{"run":{"workflow":"`+dsCI+`","run_id":"`+dsNewRun+`","run_number":4}}` {
			t.Errorf("应答是 %s", got)
		}
		// 读新 run 时的其它错误原样出去
		e = newDispatchEnv(t, nil, dsStubService)
		e.loadErr = &py.InternalError{Kind: "OperationalError", Msg: "boom"}
		e.srv.OnPanic = nil // 这一条就是要它抛：没预料到的异常 → 500
		rec := dsPost(e.srv, donePath, who.alice, nil)
		if rec.Code != 500 {
			t.Errorf("读新 run 出错时状态码是 %d，应为 500：%s", rec.Code, rec.Body.String())
		}
	})

	t.Run("没配接入层是 503", func(t *testing.T) {
		e := newDispatchEnv(t, map[string]string{"OHPCD_CONTROL_INGRESS_URL": ""}, dsRealIngress)
		dsWant(t, dsPost(e.srv, donePath, who.alice, nil), 503, dispatch.CodeIngressNotConfigured)
	})
}
