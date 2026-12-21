package ciapi

// 工位按任务取源码包（不连库）：原实现的单元测试的移植——GET /v1/runners/tasks/{task_id}/source/archive。
//
// 控制面 → 接入层那一段走真的 dispatch.Client（假的 RoundTripper 当接入层，同 Python 那边的 httpx.MockTransport）；
// 鉴权里要查库的部分（工位令牌、租约持有判定）与审计落库用 handlers 的测试口子换成记调用的桩。
// 真流程（真租约、真审计链）在 source_archive_pgtest_test.go。
//
// 钉住的事：字节原样转发、不读进内存；给的永远是这条任务自己的提交（别的提交 / 别的版本一律 422）；
// 合并请求只把编号交给接入层，载荷里的 fork 仓库名不被使用；任务描述里写了平台时把它一起交给接入层；
// 接入层各种应答怎么映射；每次取都记审计。
//
// 与 Python 那边逐项对应，共 40 项（带参数化的按参数个数计）：
//   - TestSourceArchive_Success 系列（12）：转发与应答头、ref / sha 可不给、任务号大小写、ref 的几种写法 ×6、
//     接入层没说 Content-Type、任务描述里的平台交给接入层、没有平台时不带
//   - TestSourceArchive_MergeRequest 系列（7）：合并请求编号交给接入层、fork 仓库名不外传、编号不成样 ×5
//   - TestSourceArchive_Guards 系列（11）：缺 fencing 头、不在手上 409、任务号不是 UUID、没有可取的源码 ×4、
//     别的提交、别的版本 ×3
//   - TestSourceArchive_IngressAnswers 系列（10）：七种应答 ×7、接入层的说明进错误、连不上 502、没配接入层 503

import (
	"bytes"
	"context"
	"errors"
	"github.com/OpenHarmonyPCDeveloper/ohpcd-kernel/control/api"
	"github.com/OpenHarmonyPCDeveloper/ohpcd-kernel/control/apitest"
	"io"
	"net/http"
	"net/http/httptest"
	"net/url"
	"reflect"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"

	"github.com/OpenHarmonyPCDeveloper/ohpcd-ci/internal/control/cifeature"
	"github.com/OpenHarmonyPCDeveloper/ohpcd-ci/internal/control/dispatch"
	"github.com/OpenHarmonyPCDeveloper/ohpcd-kernel/control/audit"
	"github.com/OpenHarmonyPCDeveloper/ohpcd-kernel/control/credential"
	"github.com/OpenHarmonyPCDeveloper/ohpcd-kernel/control/lease"
	"github.com/OpenHarmonyPCDeveloper/ohpcd-kernel/py"
)

const (
	saTask   = "3f2a9c4e-5b1d-4e6f-8a7b-9c0d1e2f3a4b"
	saWorker = "0b1c2d3e-4f50-4a6b-8c7d-8e9f0a1b2c3d"
	saSHA    = "a1b2c3d4e5f60718293a4b5c6d7e8f9012345678"
	saRepo   = "ohpcd/demo"
	saBase   = "http://ingress.test:8093"
	saPath   = "/v1/runners/tasks/" + saTask + "/source/archive"
)

var (
	// saToken：单元测试用的占位令牌（不是凭证）
	saToken    = "ing-" + strings.Repeat("T", 45)
	saOtherSHA = strings.Repeat("0", 40)
	// saArchive：不必是真 gzip，这里只看字节是否原样
	saArchive = append([]byte("\x1f\x8b\x08\x00"), bytes.Repeat([]byte("tar-bytes"), 64)...)
)

// saStr：取一个字符串的指针（saFetch 的参数要区分「没给」与空串）。
func saStr(s string) *string { return &s }

// saPayloadOpts：Python 那边 payload() 的关键字参数；零值就是那边的缺省（缺省值在 saPayload 里补）。
type saPayloadOpts struct {
	unavailable bool // available=False
	noSource    bool // with_source=False
	sha, ref    string
	repo, typ   string
	eventName   string
	number      any    // nil = 不是合并请求事件
	fork        string // 事件里 head.repo.full_name（fork 仓库名）
}

// saPayload：一条 ci.actions 任务的描述；job.context.github 是事件上下文，job.source 说这次构建的提交在哪。
func saPayload(o saPayloadOpts) *py.OD {
	sha, ref, repo, typ, eventName := o.sha, o.ref, o.repo, o.typ, o.eventName
	if sha == "" {
		sha = saSHA
	}
	if ref == "" {
		ref = "refs/heads/main"
	}
	if repo == "" {
		repo = saRepo
	}
	if typ == "" {
		typ = "ci.actions"
	}
	if eventName == "" {
		eventName = "push"
	}
	event := py.NewOD()
	if o.number != nil {
		head := py.NewOD("sha", sha, "ref", "feat/x")
		if o.fork != "" {
			head.Set("repo", py.NewOD("full_name", o.fork))
		}
		event.Set("pull_request", py.NewOD("number", o.number, "head", head))
	}
	job := py.NewOD("id", "build", "context", py.NewOD("github",
		py.NewOD("event_name", eventName, "repository", repo, "event", event)))
	if !o.noSource {
		job.Set("source", py.NewOD("available", !o.unavailable, "repository", repo, "ref", ref, "sha", sha))
	}
	return py.NewOD("type", typ, "job", job, "acceptance", py.NewOD())
}

// saChunks：接入层分几块给的应答体（每次 Read 只给一块）。
type saChunks struct {
	chunks [][]byte
	next   int
}

func (c *saChunks) Read(p []byte) (int, error) {
	if c.next >= len(c.chunks) {
		return 0, io.EOF
	}
	n := copy(p, c.chunks[c.next])
	c.next++
	return n, nil
}

func (c *saChunks) Close() error { return nil }

// saResponse：接入层的一次应答（header 为 nil 时没有任何应答头）。
func saResponse(status int, body string, header http.Header) *http.Response {
	if header == nil {
		header = http.Header{}
	}
	return &http.Response{StatusCode: status, Header: header, Body: io.NopCloser(strings.NewReader(body)),
		ContentLength: int64(len(body))}
}

// saJSON：接入层的 JSON 应答（httpx 的 json=）。
func saJSON(status int, body string) *http.Response {
	return saResponse(status, body, http.Header{"Content-Type": {"application/json"}})
}

// saArchiveResponse：接入层给的一份源码包：分三块，带着它自己的几个应答头。
func saArchiveResponse() *http.Response {
	header := http.Header{}
	header.Set("Content-Type", "application/gzip")
	header.Set("Content-Length", strconv.Itoa(len(saArchive)))
	header.Set("Content-Disposition", `attachment; filename="demo-main.tar.gz"`)
	header.Set("X-Ohpcd-Archive-Sha", saSHA)
	header.Set("X-Ohpcd-Archive-Cache", "hit")
	return &http.Response{
		StatusCode: http.StatusOK,
		Header:     header,
		Body:       &saChunks{chunks: [][]byte{saArchive[:9], saArchive[9:40], saArchive[40:]}},
		// 分块给的流：不预告长度（httpx 那边用 stream= 时同样不另补 Content-Length）
		ContentLength: -1,
	}
}

// saHeldCall：一次「这条任务在不在这个工位手上」的判定（桩记下的实参）。
type saHeldCall struct {
	taskID, workerID string
	fencing          int64
}

// saAudit：一次审计落库（桩记下的实参）。
type saAudit struct {
	taskID string
	entry  audit.Entry
}

// saEnv：处理器 + 记调用的桩 + 假接入层。held 是判定的结果（nil = 不在这个工位手上）；answer 是假接入层的应答；
// seen 是它收到的请求。
type saEnv struct {
	t         *testing.T
	srv       *api.Server
	svc       *api.Services
	h         *handlers
	held      *py.OD
	heldCalls []saHeldCall
	audits    []saAudit
	seen      []*http.Request
	answer    func() (*http.Response, error)
	clients   []*dispatch.Client
}

// saIngress：假接入层——记下收到的请求，按 answer 应答。
type saIngress struct{ e *saEnv }

func (f *saIngress) RoundTrip(req *http.Request) (*http.Response, error) {
	f.e.seen = append(f.e.seen, req)
	return f.e.answer()
}

// newSA：每次调用现建一个接入层客户端（进程内复用的那一个要连真地址；这里要的是它的 open_archive 这一段），
// 经 dispatch.Service 的测试注入口交出去——处理器那一步走的仍是真函数（svc.Dispatch.OpenArchive）。
func newSA(t *testing.T) *saEnv {
	t.Helper()
	auth := testAuth(t, nil)
	e := &saEnv{t: t, held: saPayload(saPayloadOpts{}),
		answer: func() (*http.Response, error) { return saArchiveResponse(), nil }}
	e.svc = &api.Services{Settings: auth.Settings}
	h := newHandlers(api.NewHandlerBase(e.svc), &Services{})
	e.h = h
	h.sourceTx = func(ctx context.Context, fn func(pgx.Tx) error) error { return fn(nil) }
	h.sourceHeld = func(_ context.Context, _ pgx.Tx, f lease.Fenced) (*py.OD, error) {
		e.heldCalls = append(e.heldCalls, saHeldCall{f.TaskID, f.WorkerID, f.FencingToken})
		return e.held, nil
	}
	h.sourceAudit = func(_ context.Context, _ pgx.Tx, taskID string, en audit.Entry) (*audit.Event, error) {
		e.audits = append(e.audits, saAudit{taskID, en})
		return nil, nil
	}
	e.h.Dispatch = &dispatch.Service{Config: dispatchConfig(t, auth, nil), GetIngress: func() (dispatch.Ingress, error) {
		client, err := dispatch.NewClient(saBase, saToken, &saIngress{e})
		if err != nil {
			return nil, err
		}
		e.clients = append(e.clients, client)
		return client, nil
	}}
	t.Cleanup(func() {
		for _, c := range e.clients {
			c.Close()
		}
	})
	e.srv = newTestServer(t, auth, e.svc, h)
	// 工位身份依赖在这里换成固定的那个工位（Python 那边是 dependency_overrides），不看请求头
	e.srv.AuthenticateWorker = func(context.Context, *string) (*credential.WorkerIdentity, error) {
		return &credential.WorkerIdentity{WorkerID: saWorker, TenantID: "t", JTI: "jti", ExpiresAt: time.Now().Add(time.Hour)}, nil
	}
	return e
}

// saSend：发一条请求，收回状态、应答头、正文原文与解出来的信封。
func (e *saEnv) saSend(path string, headers map[string]string) jlResp {
	e.t.Helper()
	rawPath, rawQuery, _ := strings.Cut(path, "?")
	req := &http.Request{
		Method:     http.MethodGet,
		URL:        &url.URL{Path: rawPath, RawQuery: rawQuery},
		Proto:      "HTTP/1.1",
		ProtoMajor: 1,
		ProtoMinor: 1,
		RequestURI: path,
		Host:       "testserver",
		Header:     make(http.Header),
		Body:       http.NoBody,
	}
	for key, value := range headers {
		req.Header.Set(key, value)
	}
	rec := httptest.NewRecorder()
	e.srv.ServeHTTP(rec, req)
	r := jlResp{status: rec.Code, header: rec.Header(), raw: rec.Body.Bytes()}
	if v, err := py.DecodeJSONOrdered(r.raw); err == nil {
		r.body, _ = v.(*py.OD)
	}
	return r
}

// saFetch：以工位的身份取源码包。taskID 为 nil 取夹具里那条任务；fencing 为 nil 表示不带 fencing 头；
// params 是查询参数（给了的键才带上，值可以是空串）。
func (e *saEnv) saFetch(taskID, fencing *string, params ...[2]string) jlResp {
	e.t.Helper()
	path := saPath
	if taskID != nil {
		path = "/v1/runners/tasks/" + *taskID + "/source/archive"
	}
	if len(params) > 0 {
		values := url.Values{}
		for _, kv := range params {
			values.Add(kv[0], kv[1])
		}
		path += "?" + values.Encode()
	}
	headers := map[string]string{}
	if fencing != nil {
		headers["X-Ohpcd-Fencing-Token"] = *fencing
	}
	return e.saSend(path, headers)
}

// saFencing：带 fencing 头（值为 5）去取——多数用例的写法。
func (e *saEnv) saFencing(params ...[2]string) jlResp {
	return e.saFetch(nil, saStr("5"), params...)
}

// saParams：接入层收到的那一次请求的查询参数（每个键取第一个值）。
func saParams(req *http.Request) map[string]string {
	out := map[string]string{}
	for key, values := range req.URL.Query() {
		out[key] = values[0]
	}
	return out
}

// saAuditPayload：第几条审计的载荷，写成 JSON 原文（比对用）。
func saAuditPayload(t *testing.T, a saAudit) string {
	t.Helper()
	text, err := py.Dumps(a.entry.Payload)
	if err != nil {
		t.Fatalf("审计载荷编不成 JSON：%v", err)
	}
	return text
}

func saWithSHA() [2]string { return [2]string{"sha", saSHA} }

// ═════════════════════════════════════════════════════════════
// TestSuccess
// ═════════════════════════════════════════════════════════════

// Python：TestSuccess::test_bytes_are_forwarded_as_is_with_the_ingress_headers
func TestSourceArchive_BytesAreForwardedAsIs(t *testing.T) {
	e := newSA(t)
	r := e.saFencing([2]string{"ref", "refs/heads/main"}, saWithSHA())
	if r.status != http.StatusOK {
		t.Fatalf("取源码包：状态 %d，正文 %s", r.status, r.raw)
	}
	if !bytes.Equal(r.raw, saArchive) {
		t.Errorf("应答体应与接入层给的字节相同（%d 字节），得到 %d 字节", len(saArchive), len(r.raw))
	}
	for name, want := range map[string]string{
		"Content-Type":           "application/gzip",
		"Content-Length":         strconv.Itoa(len(saArchive)),
		"X-Ohpcd-Archive-Sha":    saSHA,
		"Content-Disposition":    `attachment; filename="demo-main.tar.gz"`,
		"Cache-Control":          "no-store",
		"X-Content-Type-Options": "nosniff",
	} {
		if got := r.header.Get(name); got != want {
			t.Errorf("应答头 %s 是 %q，应为 %q", name, got, want)
		}
	}
	// 发给接入层的请求：路径、查询参数、服务令牌、不收压缩编码
	if len(e.seen) != 1 {
		t.Fatalf("接入层应收到 1 个请求，得到 %d 个", len(e.seen))
	}
	request := e.seen[0]
	if request.Method != http.MethodGet || request.URL.Path != "/v1/repos/archive" {
		t.Errorf("发给接入层的应是 GET /v1/repos/archive，得到 %s %s", request.Method, request.URL.Path)
	}
	wantParams := map[string]string{"repo": saRepo, "ref": "refs/heads/main", "sha": saSHA}
	if got := saParams(request); !reflect.DeepEqual(got, wantParams) {
		t.Errorf("发给接入层的查询参数应为 %v，得到 %v", wantParams, got)
	}
	if got := request.Header.Get("Authorization"); got != "Bearer "+saToken {
		t.Errorf("发给接入层的 Authorization 应是服务令牌，得到 %q", got)
	}
	if got := request.Header.Get("Accept-Encoding"); got != "identity" {
		t.Errorf("发给接入层的 Accept-Encoding 应是 identity，得到 %q", got)
	}
	// 先判持有（规范成 UUID 的任务号、本工位、fencing），再取；取到记一条审计
	wantHeld := []saHeldCall{{saTask, saWorker, 5}}
	if !reflect.DeepEqual(e.heldCalls, wantHeld) {
		t.Errorf("租约持有判定应只做一次、带 %v，得到 %+v", wantHeld, e.heldCalls)
	}
	if len(e.audits) != 1 {
		t.Fatalf("应记一条审计，得到 %d 条", len(e.audits))
	}
	a := e.audits[0]
	if a.entry.Type != cifeature.TaskSourceFetched || a.entry.Actor != "worker:"+saWorker || a.taskID != saTask {
		t.Errorf("审计应为 %s / worker:%s / %s，得到 %s / %s / %s", cifeature.TaskSourceFetched, saWorker, saTask,
			a.entry.Type, a.entry.Actor, a.taskID)
	}
	wantPayload := `{"repository":"` + saRepo + `","ref":"refs/heads/main","sha":"` + saSHA + `","ok":true}`
	if got := saAuditPayload(t, a); got != wantPayload {
		t.Errorf("审计载荷应为 %s，得到 %s", wantPayload, got)
	}
}

// Python：TestSuccess::test_ref_and_sha_params_are_optional
func TestSourceArchive_RefAndShaAreOptional(t *testing.T) {
	e := newSA(t)
	r := e.saFencing()
	if r.status != http.StatusOK || !bytes.Equal(r.raw, saArchive) {
		t.Fatalf("不给 ref / sha：状态 %d，正文 %d 字节", r.status, len(r.raw))
	}
	want := map[string]string{"repo": saRepo, "ref": "refs/heads/main", "sha": saSHA}
	if len(e.seen) != 1 || !reflect.DeepEqual(saParams(e.seen[0]), want) {
		t.Errorf("发给接入层的查询参数应为 %v，得到 %+v", want, e.seen)
	}
}

// Python：TestSuccess::test_the_platform_from_the_task_is_passed_to_the_ingress
// （任务描述里写了平台：一起交给接入层——两个平台上有同名仓库、提交号又相同时，不让它按提交号去猜）
func TestSourceArchive_PlatformFromTheTaskIsPassedToTheIngress(t *testing.T) {
	e := newSA(t)
	source, _ := e.held.Get("job")
	job, _ := source.(*py.OD).Get("source")
	_ = job.(*py.OD).Set("provider", "github")
	r := e.saFencing()
	if r.status != http.StatusOK {
		t.Fatalf("任务描述里写了平台：状态 %d，正文 %s", r.status, r.raw)
	}
	want := map[string]string{"repo": saRepo, "ref": "refs/heads/main", "sha": saSHA, "provider": "github"}
	if len(e.seen) != 1 || !reflect.DeepEqual(saParams(e.seen[0]), want) {
		t.Errorf("发给接入层的查询参数应为 %v，得到 %+v", want, e.seen)
	}
	wantPayload := `{"repository":"` + saRepo + `","ref":"refs/heads/main","sha":"` + saSHA + `","ok":true,"provider":"github"}`
	if len(e.audits) != 1 || saAuditPayload(t, e.audits[0]) != wantPayload {
		t.Errorf("审计载荷应为 %s，得到 %d 条审计", wantPayload, len(e.audits))
	}
}

// 任务描述里没有平台这个键：照旧不带，接入层自己定；审计里也不记平台。
func TestSourceArchive_WithoutAPlatformTheIngressChooses(t *testing.T) {
	e := newSA(t)
	r := e.saFencing()
	if r.status != http.StatusOK {
		t.Fatalf("任务描述里没有平台：状态 %d，正文 %s", r.status, r.raw)
	}
	if _, sent := saParams(e.seen[0])["provider"]; sent {
		t.Errorf("任务描述里没有平台，不应把 provider 发给接入层：%v", saParams(e.seen[0]))
	}
	wantPayload := `{"repository":"` + saRepo + `","ref":"refs/heads/main","sha":"` + saSHA + `","ok":true}`
	if len(e.audits) != 1 || saAuditPayload(t, e.audits[0]) != wantPayload {
		t.Errorf("审计载荷应为 %s，得到 %d 条审计", wantPayload, len(e.audits))
	}
}

// Python：TestSuccess::test_task_id_case_and_braces_do_not_matter（UUID 的别的写法——大写——规范成同一条任务）
func TestSourceArchive_TaskIDCaseDoesNotMatter(t *testing.T) {
	e := newSA(t)
	r := e.saFetch(saStr(strings.ToUpper(saTask)), saStr("5"), [2]string{"ref", "refs/heads/main"},
		[2]string{"sha", strings.ToUpper(saSHA)})
	if r.status != http.StatusOK {
		t.Fatalf("大写的任务号：状态 %d，正文 %s", r.status, r.raw)
	}
	if len(e.heldCalls) != 1 || e.heldCalls[0].taskID != saTask {
		t.Errorf("查库用的应是规范写法的任务号 %s，得到 %+v", saTask, e.heldCalls)
	}
	if len(e.seen) != 1 || saParams(e.seen[0])["sha"] != saSHA {
		t.Errorf("发给接入层的提交号应是任务描述里的小写写法，得到 %+v", e.seen)
	}
}

// Python：TestSuccess::test_the_runner_may_name_the_ref_in_several_ways（×6）
func TestSourceArchive_RefMayBeNamedInSeveralWays(t *testing.T) {
	for _, c := range []struct {
		name string
		ref  *string
	}{
		{"None", nil},
		{"空串", saStr("")},
		{"全名", saStr("refs/heads/main")},
		{"短名", saStr("main")},
		{"提交号", saStr(saSHA)},
		{"大写的提交号", saStr(strings.ToUpper(saSHA))},
	} {
		t.Run(c.name, func(t *testing.T) {
			e := newSA(t)
			var params [][2]string
			if c.ref != nil {
				params = append(params, [2]string{"ref", *c.ref})
			}
			r := e.saFencing(params...)
			if r.status != http.StatusOK {
				t.Errorf("ref=%v：状态 %d，正文 %s", c.ref, r.status, r.raw)
			}
		})
	}
}

// Python：TestSuccess::test_default_content_type_when_the_ingress_omits_it
func TestSourceArchive_DefaultContentTypeWhenTheIngressOmitsIt(t *testing.T) {
	e := newSA(t)
	e.answer = func() (*http.Response, error) { return saResponse(http.StatusOK, string(saArchive), nil), nil }
	r := e.saFencing()
	if r.status != http.StatusOK || r.header.Get("Content-Type") != "application/gzip" {
		t.Errorf("接入层没说 Content-Type：状态 %d，Content-Type %q", r.status, r.header.Get("Content-Type"))
	}
	if _, has := r.header["X-Ohpcd-Archive-Sha"]; has {
		t.Errorf("接入层没给 X-Ohpcd-Archive-Sha，不应凭空带上：%v", r.header)
	}
}

// ═════════════════════════════════════════════════════════════
// TestMergeRequest
// ═════════════════════════════════════════════════════════════

// Python：TestMergeRequest::test_the_pull_number_is_passed_to_the_ingress
func TestSourceArchive_PullNumberIsPassedToTheIngress(t *testing.T) {
	e := newSA(t)
	e.held = saPayload(saPayloadOpts{eventName: "pull_request", number: 7, ref: "refs/heads/feat/x"})
	r := e.saFencing([2]string{"ref", "feat/x"}, saWithSHA())
	if r.status != http.StatusOK {
		t.Fatalf("合并请求触发的任务：状态 %d，正文 %s", r.status, r.raw)
	}
	want := map[string]string{"repo": saRepo, "ref": "refs/heads/feat/x", "sha": saSHA, "pr": "7"}
	if len(e.seen) != 1 || !reflect.DeepEqual(saParams(e.seen[0]), want) {
		t.Errorf("发给接入层的查询参数应为 %v，得到 %+v", want, e.seen)
	}
}

// Python：TestMergeRequest::test_a_fork_name_in_the_event_is_never_sent_to_the_ingress
// （载荷里的 fork 仓库名可以伪造：发给接入层的 repo 永远是任务自己的仓库）
func TestSourceArchive_ForkNameIsNeverSentToTheIngress(t *testing.T) {
	e := newSA(t)
	e.held = saPayload(saPayloadOpts{eventName: "pull_request", number: 7, fork: "victim/private"})
	r := e.saFencing(saWithSHA())
	if r.status != http.StatusOK {
		t.Fatalf("合并请求触发的任务：状态 %d，正文 %s", r.status, r.raw)
	}
	if len(e.seen) != 1 || saParams(e.seen[0])["repo"] != saRepo {
		t.Errorf("发给接入层的 repo 应是任务自己的仓库 %s，得到 %+v", saRepo, e.seen)
	}
}

// Python：TestMergeRequest::test_a_bogus_pull_number_is_simply_not_sent（×5）
func TestSourceArchive_BogusPullNumberIsSimplyNotSent(t *testing.T) {
	for _, c := range []struct {
		name   string
		number any
	}{
		{"0", 0},
		{"-3", -3},
		{"abc", "abc"},
		{"None", nil},
		{"True", true},
	} {
		t.Run(c.name, func(t *testing.T) {
			e := newSA(t)
			e.held = saPayload(saPayloadOpts{eventName: "pull_request", number: 1})
			// 编号换成不成样的那一个（同 Python 那边直接改载荷）
			job, _ := e.held.Get("job")
			context, _ := job.(*py.OD).Get("context")
			github, _ := context.(*py.OD).Get("github")
			event, _ := github.(*py.OD).Get("event")
			pull, _ := event.(*py.OD).Get("pull_request")
			pull.(*py.OD).Set("number", c.number)
			r := e.saFencing(saWithSHA())
			if r.status != http.StatusOK {
				t.Fatalf("编号 %v：状态 %d，正文 %s", c.number, r.status, r.raw)
			}
			if _, sent := saParams(e.seen[0])["pr"]; sent {
				t.Errorf("编号 %v 不成样，不应把 pr 发给接入层：%v", c.number, saParams(e.seen[0]))
			}
		})
	}
}

// ═════════════════════════════════════════════════════════════
// TestGuards
// ═════════════════════════════════════════════════════════════

// Python：TestGuards::test_without_the_fencing_header_nothing_is_touched
func TestSourceArchive_WithoutTheFencingHeaderNothingIsTouched(t *testing.T) {
	e := newSA(t)
	r := e.saFetch(nil, nil)
	jlWantCode(t, "缺 fencing 头", r, http.StatusUnprocessableEntity, "validation_error")
	if len(e.heldCalls) != 0 || len(e.seen) != 0 || len(e.audits) != 0 {
		t.Errorf("缺 fencing 头：不查库（%d 次）、不问接入层（%d 个请求）、不记审计（%d 条）",
			len(e.heldCalls), len(e.seen), len(e.audits))
	}
}

// Python：TestGuards::test_a_task_the_worker_does_not_hold_is_409
func TestSourceArchive_TaskTheWorkerDoesNotHoldIs409(t *testing.T) {
	e := newSA(t)
	e.held = nil
	r := e.saFencing(saWithSHA())
	jlWantCode(t, "任务不在这个工位手上", r, http.StatusConflict, "fencing_conflict")
	if len(e.seen) != 0 || len(e.audits) != 0 {
		t.Errorf("不在手上：不问接入层（%d 个请求）、不记审计（%d 条）", len(e.seen), len(e.audits))
	}
}

// Python：TestGuards::test_a_non_uuid_task_id_is_422_before_any_lookup
func TestSourceArchive_NonUUIDTaskIDIs422BeforeAnyLookup(t *testing.T) {
	e := newSA(t)
	r := e.saFetch(saStr("not-a-uuid"), saStr("5"))
	jlWantCode(t, "任务号不是 UUID", r, http.StatusUnprocessableEntity, "validation_error")
	if len(e.heldCalls) != 0 {
		t.Errorf("任务号不是 UUID：不应查库，却查了 %d 次", len(e.heldCalls))
	}
}

// Python：TestGuards::test_without_source_it_is_404_and_the_ingress_is_not_asked（×4）
func TestSourceArchive_WithoutSourceItIs404AndTheIngressIsNotAsked(t *testing.T) {
	malformed := py.NewOD("type", "ci.actions", "job", "not-an-object", "acceptance", py.NewOD())
	for _, c := range []struct {
		name    string
		payload *py.OD
	}{
		{"not-available", saPayload(saPayloadOpts{unavailable: true})},
		{"no-source", saPayload(saPayloadOpts{noSource: true})},
		{"not-a-ci-job", saPayload(saPayloadOpts{typ: "shell"})},
		{"malformed", malformed},
	} {
		t.Run(c.name, func(t *testing.T) {
			e := newSA(t)
			e.held = c.payload
			r := e.saFencing(saWithSHA())
			jlWantCode(t, "没有可取的源码", r, http.StatusNotFound, "source_unavailable")
			if len(e.seen) != 0 || len(e.audits) != 0 {
				t.Errorf("没有可取的源码：不问接入层（%d 个请求）、不记审计（%d 条）", len(e.seen), len(e.audits))
			}
		})
	}
}

// Python：TestGuards::test_another_commit_is_422
func TestSourceArchive_AnotherCommitIs422(t *testing.T) {
	e := newSA(t)
	r := e.saFencing([2]string{"sha", saOtherSHA})
	jlWantCode(t, "别的提交", r, http.StatusUnprocessableEntity, "source_mismatch")
	if len(e.seen) != 0 || len(e.audits) != 0 {
		t.Errorf("别的提交：不问接入层（%d 个请求）、不记审计（%d 条）", len(e.seen), len(e.audits))
	}
}

// Python：TestGuards::test_another_version_is_422_rather_than_silently_ignored（×3）
// （ref 写了别的分支 / 标签：给不出那个版本，就明说，不悄悄给成这次构建的提交）
func TestSourceArchive_AnotherVersionIs422RatherThanSilentlyIgnored(t *testing.T) {
	for _, ref := range []string{"v1.0", "refs/tags/v1.0", "refs/heads/release"} {
		t.Run(ref, func(t *testing.T) {
			e := newSA(t)
			r := e.saFencing([2]string{"ref", ref})
			jlWantCode(t, "别的版本", r, http.StatusUnprocessableEntity, "source_mismatch")
			if !strings.Contains(apitest.Str(apitest.OptOD(r.body, "error"), "message"), saSHA[:12]) {
				t.Errorf("错误文案里应带上这次构建的提交号（前 12 位）：%s", r.raw)
			}
			if len(e.seen) != 0 || len(e.audits) != 0 {
				t.Errorf("别的版本：不问接入层（%d 个请求）、不记审计（%d 条）", len(e.seen), len(e.audits))
			}
		})
	}
}

// ═════════════════════════════════════════════════════════════
// TestIngressAnswers
// ═════════════════════════════════════════════════════════════

// Python：TestIngressAnswers::test_each_answer_maps_to_one_error_and_is_audited（×7）
func TestSourceArchive_EachIngressAnswerMapsToOneErrorAndIsAudited(t *testing.T) {
	for _, c := range []struct {
		name   string
		answer func() *http.Response
		status int
		code   string
	}{
		{"404", func() *http.Response { return saJSON(404, `{"detail": "git_fetch_failed: no such commit"}`) },
			http.StatusNotFound, dispatch.CodeArchiveUnavailable},
		{"429", func() *http.Response { return saJSON(429, `{"detail": "slow down"}`) },
			http.StatusTooManyRequests, dispatch.CodeArchiveRateLimited},
		{"422", func() *http.Response { return saJSON(422, `{"detail": "sha is not a commit"}`) },
			http.StatusUnprocessableEntity, dispatch.CodeArchiveRejected},
		{"400", func() *http.Response { return saJSON(400, `{"detail": "bad request"}`) },
			http.StatusUnprocessableEntity, dispatch.CodeArchiveRejected},
		{"500", func() *http.Response { return saJSON(500, `{"detail": "forge exploded"}`) },
			http.StatusBadGateway, dispatch.CodeIngressUnreachable},
		{"503", func() *http.Response {
			return saResponse(503, "git missing", http.Header{"Content-Type": {"text/plain; charset=utf-8"}})
		}, http.StatusBadGateway, dispatch.CodeIngressUnreachable},
		{"302", func() *http.Response {
			return saResponse(302, "", http.Header{"Location": {"http://other.example/x"}})
		}, http.StatusBadGateway, dispatch.CodeIngressUnreachable},
	} {
		t.Run(c.name, func(t *testing.T) {
			e := newSA(t)
			e.answer = func() (*http.Response, error) { return c.answer(), nil }
			r := e.saFencing(saWithSHA())
			jlWantCode(t, "接入层的应答 "+c.name, r, c.status, c.code)
			wantPayload := `{"repository":"` + saRepo + `","ref":"refs/heads/main","sha":"` + saSHA + `","ok":false,"error":"` +
				c.code + `"}`
			if len(e.audits) != 1 || saAuditPayload(t, e.audits[0]) != wantPayload {
				t.Errorf("应记一条带错误码的审计（载荷 %s），得到 %d 条：%+v", wantPayload, len(e.audits), e.audits)
			}
		})
	}
}

// Python：TestIngressAnswers::test_the_ingress_explanation_reaches_the_error
func TestSourceArchive_IngressExplanationReachesTheError(t *testing.T) {
	e := newSA(t)
	e.answer = func() (*http.Response, error) {
		return saJSON(404, `{"detail": "git_fetch_failed: no such commit"}`), nil
	}
	r := e.saFencing(saWithSHA())
	if !strings.Contains(apitest.Str(apitest.OptOD(r.body, "error"), "message"), "git_fetch_failed") {
		t.Errorf("接入层给的说明应带进错误文案：%s", r.raw)
	}
}

// Python：TestIngressAnswers::test_an_unreachable_ingress_is_502
func TestSourceArchive_UnreachableIngressIs502(t *testing.T) {
	e := newSA(t)
	e.answer = func() (*http.Response, error) { return nil, errors.New("refused") }
	r := e.saFencing(saWithSHA())
	jlWantCode(t, "接入层连不上", r, http.StatusBadGateway, dispatch.CodeIngressUnreachable)
	if strings.Contains(r.text(), saToken) {
		t.Errorf("应答里不应出现服务令牌：%s", r.raw)
	}
	if len(e.audits) != 1 || !strings.Contains(saAuditPayload(t, e.audits[0]), `"error":"ingress_unreachable"`) {
		t.Errorf("应记一条审计、带错误码 ingress_unreachable，得到 %+v", e.audits)
	}
}

// Python：TestIngressAnswers::test_without_an_ingress_configured_it_is_503
// （任务排进来时配了接入层、之后配置被拿走：明说没配接入层，不去连任何地址）
func TestSourceArchive_WithoutAnIngressConfiguredItIs503(t *testing.T) {
	e := newSA(t)
	// 按配置建客户端的那条路（这里不配接入层）：不去连任何地址，所以假接入层收不到请求
	e.h.Dispatch = &dispatch.Service{Config: &dispatch.Config{}}
	e.answer = func() (*http.Response, error) {
		t.Errorf("没配接入层却去连了接入层")
		return saArchiveResponse(), nil
	}
	r := e.saFencing()
	jlWantCode(t, "没配接入层", r, http.StatusServiceUnavailable, dispatch.CodeIngressNotConfigured)
	wantPayload := `{"repository":"` + saRepo + `","ref":"refs/heads/main","sha":"` + saSHA +
		`","ok":false,"error":"ingress_not_configured"}`
	if len(e.audits) != 1 || saAuditPayload(t, e.audits[0]) != wantPayload {
		t.Errorf("应记一条带错误码的审计（载荷 %s），得到 %d 条：%+v", wantPayload, len(e.audits), e.audits)
	}
}
