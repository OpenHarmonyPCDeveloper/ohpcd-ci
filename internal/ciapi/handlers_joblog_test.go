package ciapi

// 作业日志读取这一条接口（不连库）：读取 GET /v1/runs/{run_id}/jobs/{job_id}/log。
//
// 鉴权里要查库的部分（工位令牌、run 的可见范围判定）用桩替掉；日志文件是真的（临时产物目录里摆好的）。
// 真流程在 build_records_pgtest_test.go。鉴权依赖本身（没带令牌 401）走真的 Server，不连库就能回答。
// 上传那一条接口归内核，它的测试在内核仓库里（control/api/handlers_joblog_upload_test.go）。

import (
	"context"
	"io"
	"net/http"
	"net/http/httptest"
	"net/url"
	"os"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"

	"github.com/OpenHarmonyPCDeveloper/ohpcd-kernel/control/api"
	"github.com/OpenHarmonyPCDeveloper/ohpcd-kernel/control/apitest"
	"github.com/OpenHarmonyPCDeveloper/ohpcd-kernel/control/credential"
	"github.com/OpenHarmonyPCDeveloper/ohpcd-kernel/control/domain"
	"github.com/OpenHarmonyPCDeveloper/ohpcd-kernel/control/storage"
	"github.com/OpenHarmonyPCDeveloper/ohpcd-kernel/py"
)

const (
	jlTask = "3f2a9c4e-5b1d-4e6f-8a7b-9c0d1e2f3a4b"
	jlRun  = "11111111-2222-4334-8444-555555555555"
	jlJob  = "aaaaaaaa-bbbb-4ccc-8ddd-eeeeeeeeeeee"
	// jlLogRel：日志落在产物目录里的位置
	jlLogRel = "3f/" + jlTask + "/job.log"
)

// jlSvcToken：服务令牌（单元测试用的占位令牌，不是凭证）。
var jlSvcToken = "s" + strings.Repeat("s", 47) + "A1!~"

var jlLog = []byte(`{"step": 1, "text": "hello"}` + "\n" + `{"step": 1, "state": "success"}` + "\n")

// jlLookup：读取接口调「取日志所属的任务」时给的实参。
type jlLookup struct {
	runID, jobID string
	viewer       *string
}

// jlEnv：处理器 + 临时产物目录 + 记调用的桩。limit 是单个日志的上限（OHPCD_CONTROL_JOB_LOG_MAX_BYTES）；0 = 用缺省值。
type jlEnv struct {
	t         *testing.T
	srv       *api.Server
	svc       *api.Services
	root      string
	lookups   []jlLookup
	lookupErr error // 取日志所属任务这一步要报的错（nil = 找得到，返回 jlTask）
}

func newJL(t *testing.T, limit int) *jlEnv {
	t.Helper()
	root := filepath.Join(t.TempDir(), "artifacts")
	overrides := map[string]string{
		"OHPCD_CONTROL_ADMIN_USERNAMES": "admin",
		"OHPCD_CONTROL_ARTIFACT_DIR":    root,
		"OHPCD_CONTROL_SERVICE_TOKENS":  "ingress:" + jlSvcToken,
	}
	if limit > 0 {
		overrides["OHPCD_CONTROL_JOB_LOG_MAX_BYTES"] = strconv.Itoa(limit)
	}
	auth := testAuth(t, overrides)
	e := &jlEnv{t: t, root: root}
	e.svc = &api.Services{Settings: auth.Settings, ArtifactDir: root}
	h := newHandlers(api.NewHandlerBase(e.svc), &Services{})
	h.JobLogTx = func(ctx context.Context, fn func(pgx.Tx) error) error { return fn(nil) }
	h.JobLogLookup = func(_ context.Context, _ pgx.Tx, runID, jobID string, viewer *string) (string, error) {
		e.lookups = append(e.lookups, jlLookup{runID: runID, jobID: jobID, viewer: viewer})
		if e.lookupErr != nil {
			return "", e.lookupErr
		}
		return jlTask, nil
	}
	e.srv = newTestServer(t, auth, e.svc, h)
	// 工位令牌本身要查库：这里只验请求头合不合规格（没有令牌照样 401），合规格就当成那个工位
	e.srv.AuthenticateWorker = func(_ context.Context, authorization *string) (*credential.WorkerIdentity, error) {
		if _, err := api.BearerToken(authorization, "工位令牌"); err != nil {
			return nil, err
		}
		return &credential.WorkerIdentity{WorkerID: "0b1c2d3e-4f50-4a6b-8c7d-8e9f0a1b2c3d", TenantID: "t", JTI: "jti", ExpiresAt: time.Now().Add(time.Hour)}, nil
	}
	return e
}

// jlResp：一次应答——状态、头、正文原文、解出来的信封（不是 JSON 对象时为 nil）。
type jlResp struct {
	status int
	header http.Header
	raw    []byte
	body   *py.OD
}

func (r jlResp) code() string { return apitest.Str(apitest.OptOD(r.body, "error"), "code") }
func (r jlResp) data() *py.OD { return apitest.OptOD(r.body, "data") }
func (r jlResp) text() string { return string(r.raw) }

// jlSend：发一条请求。headers 里带了 content-length 就照声明的发给接口（请求体可以与声明不符）。
func (e *jlEnv) jlSend(method, path string, headers map[string]string, body io.Reader) jlResp {
	e.t.Helper()
	rawPath, rawQuery, _ := strings.Cut(path, "?")
	req := &http.Request{
		Method:     method,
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
	if body != nil {
		if rc, ok := body.(io.ReadCloser); ok {
			// 本来就能关的请求体原样交出去（端点关没关，测试里看得见）
			req.Body = rc
		} else {
			req.Body = io.NopCloser(body)
		}
	}
	rec := httptest.NewRecorder()
	e.srv.ServeHTTP(rec, req)
	r := jlResp{status: rec.Code, header: rec.Header(), raw: rec.Body.Bytes()}
	if v, err := py.DecodeJSONOrdered(r.raw); err == nil {
		r.body, _ = v.(*py.OD)
	}
	return r
}

// jlToken：门户 JWT（HS256，密钥是夹具里的 testSecret）。
func jlToken(t *testing.T, username, role string) string {
	t.Helper()
	return makeToken(t, tokenPayload(map[string]any{"sub": "u-" + username, "username": username, "role": role}), testSecret, "HS256")
}

func jlBearer(token string) map[string]string {
	return map[string]string{"authorization": "Bearer " + token}
}

// jlWantCode：断言应答是「status + error.code」的失败信封。
func jlWantCode(t *testing.T, what string, r jlResp, status int, code string) {
	t.Helper()
	if r.status != status || r.code() != code {
		t.Errorf("%s：得到 %d %s，应为 %d %s", what, r.status, r.raw, status, code)
	}
}

// ═════════════════════════════════════════════════════════════
// 读取
// ═════════════════════════════════════════════════════════════

// jlSeed：先在产物目录里放一份日志。
func jlSeed(t *testing.T, e *jlEnv, data []byte) {
	t.Helper()
	store, err := storage.NewArtifactStore(e.root)
	if err != nil {
		t.Fatal(err)
	}
	if _, err = store.PutJobLog(jlTask, [][]byte{data}, nil); err != nil {
		t.Fatalf("摆日志：%v", err)
	}
}

// jlGet：某个身份读日志。
func (e *jlEnv) jlGet(headers map[string]string) jlResp {
	e.t.Helper()
	return e.jlSend(http.MethodGet, "/v1/runs/"+jlRun+"/jobs/"+jlJob+"/log", headers, nil)
}

func TestJobLogDownload_ReturnsFileBytesWithHeaders(t *testing.T) {
	e := newJL(t, 0)
	blob := append(slices.Clone(jlLog), `{"type": "trailer", "truncated": false}`+"\n"...)
	jlSeed(t, e, blob)
	alice := jlBearer(jlToken(t, "alice", "user"))
	r := e.jlGet(alice)
	if r.status != 200 || r.text() != string(blob) {
		t.Fatalf("读日志：状态 %d，正文 %d 字节；要 200 与文件字节相同（%d 字节）", r.status, len(r.raw), len(blob))
	}
	for name, want := range map[string]string{
		"content-type":          "application/x-ndjson",
		"x-ohpcd-log-bytes":     strconv.Itoa(len(blob)),
		"content-length":        strconv.Itoa(len(blob)),
		"x-ohpcd-log-truncated": "0",
		// 日志来自不可信的作业代码：不缓存、不嗅探
		"cache-control":          "no-store",
		"x-content-type-options": "nosniff",
	} {
		if got := r.header.Get(name); got != want {
			t.Errorf("读日志的 %s 是 %q，应为 %q", name, got, want)
		}
	}
	if len(e.lookups) != 1 || e.lookups[0].runID != jlRun || e.lookups[0].jobID != jlJob || jlDeref(e.lookups[0].viewer) != "alice" {
		t.Errorf("取日志所属任务时应带 run / job 与读者：%+v", e.lookups)
	}
}

func TestJobLogDownload_TruncatedFlag(t *testing.T) {
	e := newJL(t, 0)
	jlSeed(t, e, append(slices.Clone(jlLog), `{"type": "trailer", "truncated": true}`+"\n"...))
	if got := e.jlGet(jlBearer(jlToken(t, "alice", "user"))).header.Get("x-ohpcd-log-truncated"); got != "1" {
		t.Errorf("最后一行的 truncated 是 true 时标记应为 1，得到 %q", got)
	}
}

func TestJobLogDownload_AdminAndServicePassNoViewer(t *testing.T) {
	e := newJL(t, 0)
	jlSeed(t, e, jlLog)
	for _, headers := range []map[string]string{jlBearer(jlSvcToken), jlBearer(jlToken(t, "ADMIN", "user"))} {
		if r := e.jlGet(headers); r.status != 200 || r.text() != string(jlLog) {
			t.Errorf("管理员 / 服务令牌读日志：状态 %d，正文 %q", r.status, r.text())
		}
	}
	for _, lookup := range e.lookups {
		if lookup.viewer != nil {
			t.Errorf("管理员与服务令牌不受可见范围限制，服务层收到的 viewer 应为空：%v", *lookup.viewer)
		}
	}
}

func TestJobLogDownload_NoLogYet(t *testing.T) {
	e := newJL(t, 0)
	store, err := storage.NewArtifactStore(e.root)
	if err != nil {
		t.Fatal(err)
	}
	if _, err = store.Put(jlTask, []byte("only the result file is there"), nil); err != nil {
		t.Fatal(err)
	}
	r := e.jlGet(jlBearer(jlToken(t, "alice", "user")))
	jlWantCode(t, "还没有日志", r, 404, "log_not_found")
}

func TestJobLogDownload_VisibilityErrorsPassThrough(t *testing.T) {
	for _, c := range []struct{ code, message string }{
		{"not_found", "run not found"},
		{"log_not_found", "job log not found"},
	} {
		e := newJL(t, 0)
		e.lookupErr = domain.NotFound(c.message).WithCode(c.code)
		r := e.jlGet(jlBearer(jlToken(t, "alice", "user")))
		jlWantCode(t, "服务层的 "+c.code, r, 404, c.code)
	}
}

// 大日志：钉住原样返回、字节数对得上（没有可以换成计数器的口子）。
//
// 不带参数不返回整份，而是最后一段（最后 2000 行、最多 1 MiB，先到为准）：这份日志有 4097 行，
// 不带参数取到的是最后 2000 行；要整份得显式分段取（上限 5000 行）。分段的各种情况另见 handlers_joblog_page_test.go。
func TestJobLogDownload_LargeLog(t *testing.T) {
	e := newJL(t, 0)
	pattern := make([]byte, 256)
	for i := range pattern {
		pattern[i] = byte(i)
	}
	blob := make([]byte, 0, 1024*1024) // bytes(range(256)) * 4096：1 MiB
	for len(blob) < 1024*1024 {
		blob = append(blob, pattern...)
	}
	jlSeed(t, e, blob)
	alice := jlBearer(jlToken(t, "alice", "user"))
	r := e.jlGet(alice)
	if tail := jlTailLines(blob, 2000); r.status != 200 || r.text() != string(tail) {
		t.Fatalf("读大日志：状态 %d，正文 %d 字节；要 200 与最后 2000 行相同（%d 字节）", r.status, len(r.raw), len(tail))
	}
	for name, want := range map[string]string{
		"x-ohpcd-log-bytes":       strconv.Itoa(len(blob)),
		"x-ohpcd-log-total-lines": "4097",
		"x-ohpcd-log-offset":      "2097",
		"x-ohpcd-log-returned":    "2000",
		"x-ohpcd-log-more":        "1",
		"content-length":          strconv.Itoa(len(jlTailLines(blob, 2000))),
	} {
		if got := r.header.Get(name); got != want {
			t.Errorf("不带参数读大日志的 %s 是 %q，应为 %q", name, got, want)
		}
	}
	// 显式分段：一次要 5000 行，取到整份，没有剩下的
	r = e.jlSend(http.MethodGet, "/v1/runs/"+jlRun+"/jobs/"+jlJob+"/log?offset=0&limit=5000", alice, nil)
	if r.status != 200 || r.text() != string(blob) {
		t.Fatalf("分段读大日志：状态 %d，正文 %d 字节；要 200 与文件字节相同（%d 字节）", r.status, len(r.raw), len(blob))
	}
	if got := r.header.Get("x-ohpcd-log-bytes"); got != strconv.Itoa(len(blob)) {
		t.Errorf("x-ohpcd-log-bytes 是 %q，应为 %d", got, len(blob))
	}
	if r.header.Get("x-ohpcd-log-more") != "0" || r.header.Get("x-ohpcd-log-returned") != "4097" {
		t.Errorf("分段读整份：more %q、returned %q，应为 0 与 4097", r.header.Get("x-ohpcd-log-more"), r.header.Get("x-ohpcd-log-returned"))
	}
}

// 让 job.log 的位置被一个目录占着，打开 / 读取同样失败。
func TestJobLogDownload_StorageFailureIs503(t *testing.T) {
	e := newJL(t, 0)
	path := filepath.Join(e.root, jlTask[:2], jlTask, storage.JobLogName)
	if err := os.MkdirAll(path, 0o777); err != nil {
		t.Fatal(err)
	}
	r := e.jlGet(jlBearer(jlToken(t, "alice", "user")))
	jlWantCode(t, "存储故障", r, 503, "storage_error")
}

// 路径里的编号不是 UUID 时，请求管线直接回 404，不进端点（见 server.go 的 pathIDNotUUID）。
func TestJobLogDownload_BadRunIDIsNotFound(t *testing.T) {
	e := newJL(t, 0)
	h := newHandlers(api.NewHandlerBase(e.svc), &Services{})
	h.JobLogTx = func(ctx context.Context, fn func(pgx.Tx) error) error { return fn(nil) }
	e.srv.Handlers["get_job_log"] = h.getJobLog
	r := e.jlSend(http.MethodGet, "/v1/runs/not-a-uuid/jobs/"+jlJob+"/log", jlBearer(jlToken(t, "alice", "user")), nil)
	jlWantCode(t, "run_id 不是 UUID", r, 404, domain.CodeNotFound)
}

func TestJobLogDownload_CredentialsAreRequired(t *testing.T) {
	e := newJL(t, 0)
	jlSeed(t, e, jlLog)
	// 不带令牌 401；门户 JWT 与服务令牌都可读
	jlWantCode(t, "不带令牌", e.jlGet(nil), 401, "auth_required")
	for _, headers := range []map[string]string{jlBearer(jlToken(t, "alice", "user")), jlBearer(jlSvcToken)} {
		if r := e.jlGet(headers); r.status != 200 || r.text() != string(jlLog) {
			t.Errorf("带令牌读日志：状态 %d，正文 %q", r.status, r.text())
		}
	}
}

// jlDeref：指针的字符串值（nil 显示成 <nil>）。
func jlDeref(s *string) string {
	if s == nil {
		return "<nil>"
	}
	return *s
}
