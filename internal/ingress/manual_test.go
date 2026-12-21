package ingress

// 手动触发入口（两条管理接口）：取仓库里的工作流文件、用原投递重新触发。
// 这两条不在真值表里，这里直接把行为钉住：应答的每个字节、账本里多了什么、控制面收到了什么。

import (
	"bytes"
	"context"
	"crypto/sha1"
	"encoding/hex"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"reflect"
	"strings"
	"sync"
	"testing"

	"github.com/OpenHarmonyPCDeveloper/ohpcd-runner/pkg/logx"
)

var (
	adminHeader = map[string]string{"Authorization": "Bearer " + testToken}
	jsonHeader  = map[string]string{"Authorization": "Bearer " + testToken, "Content-Type": "application/json"}
)

// apiCall：打接入层的 HTTP 入口（body 为 nil 就不带请求体）。
func apiCall(t *testing.T, rt *Runtime, method, target string, headers map[string]string, body []byte) *httptest.ResponseRecorder {
	t.Helper()
	var rdr io.Reader
	if body != nil {
		rdr = bytes.NewReader(body)
	}
	req := httptest.NewRequest(method, target, rdr)
	for k, v := range headers {
		req.Header.Set(k, v)
	}
	rec := httptest.NewRecorder()
	rt.handler.ServeHTTP(rec, req)
	return rec
}

// rerunCall：POST /v1/deliveries/{id}/rerun。
func rerunCall(t *testing.T, rt *Runtime, id string, body []byte) *httptest.ResponseRecorder {
	t.Helper()
	if body == nil {
		return apiCall(t, rt, http.MethodPost, "/v1/deliveries/"+id+"/rerun", adminHeader, nil)
	}
	return apiCall(t, rt, http.MethodPost, "/v1/deliveries/"+id+"/rerun", jsonHeader, body)
}

// wantBody：状态码与应答的每个字节。
func wantBody(t *testing.T, what string, rec *httptest.ResponseRecorder, status int, body string) {
	t.Helper()
	if rec.Code != status || rec.Body.String() != body {
		t.Fatalf("%s = %d %s（要 %d %s）", what, rec.Code, trunc(rec.Body.String(), 500), status, trunc(body, 500))
	}
}

// jsonQuote：一段文本写成 JSON 的字符串（与应答里的写法同一个序列化器）。
func jsonQuote(t *testing.T, s string) string {
	t.Helper()
	text, err := pyDumps(s)
	if err != nil {
		t.Fatalf("序列化字符串: %v", err)
	}
	return text
}

// writeRepoFile：往本地仓库根目录下的某个仓库里放一个文件（目录不存在就建）。
func writeRepoFile(t *testing.T, h *harness, rel string, content []byte) {
	t.Helper()
	target := filepath.Join(h.cfg.LocalRoot, filepath.FromSlash(rel))
	if err := os.MkdirAll(filepath.Dir(target), 0o755); err != nil {
		t.Fatalf("建目录 %s: %v", filepath.Dir(target), err)
	}
	if err := os.WriteFile(target, content, 0o644); err != nil {
		t.Fatalf("写文件 %s: %v", target, err)
	}
}

// ── 取工作流文件：本地目录模式 ─────────────────────────────────

func TestRepoWorkflowsListsEveryWorkflowFileWithItsContent(t *testing.T) {
	rt, h := newTruthServer(t)
	read := func(rel string) string {
		raw, err := os.ReadFile(filepath.Join(h.cfg.LocalRoot, filepath.FromSlash(rel)))
		if err != nil {
			t.Fatalf("读 %s: %v", rel, err)
		}
		return string(raw)
	}
	// 多放两个文件：带中文、带坏字节的 workflow；一个不是 workflow 的
	writeRepoFile(t, h, testRepo+"/.github/workflows/notes.yaml", []byte("name: 备注 ✓\n\xff\n"))
	writeRepoFile(t, h, testRepo+"/.github/workflows/notes.txt", []byte("not a workflow\n"))
	want := `{"repo":"ohpcd-demo/hello","ref":"","head_sha":null,"items":[` +
		`{"path":".github/workflows/ci.yml","content":` + jsonQuote(t, read(testRepo+"/"+ciWorkflow)) + `},` +
		`{"path":".github/workflows/notes.yaml","content":` + jsonQuote(t, "name: 备注 ✓\n\uFFFD\n") + `},` +
		`{"path":".github/workflows/release.yml","content":` + jsonQuote(t, read(testRepo+"/"+releaseWorkflow)) + `}]}`
	wantBody(t, "没给 ref", apiCall(t, rt, http.MethodGet, "/v1/repos/workflows?repo=ohpcd-demo/hello", adminHeader, nil),
		http.StatusOK, want)

	// 本地目录模式只有一份检出：ref 给什么都忽略（原样回显），提交号给不出（null）
	ignored := strings.Replace(want, `"ref":""`, `"ref":"feature/x"`, 1)
	wantBody(t, "给了 ref", apiCall(t, rt, http.MethodGet, "/v1/repos/workflows?repo=ohpcd-demo/hello&ref=feature%2Fx", adminHeader, nil),
		http.StatusOK, ignored)

	// 仓库在、只是没有 workflow 目录：空清单，不是错
	if err := os.MkdirAll(filepath.Join(h.cfg.LocalRoot, "ohpcd-demo", "empty", ".github"), 0o755); err != nil {
		t.Fatalf("建空仓库目录: %v", err)
	}
	wantBody(t, "没有 workflow 的仓库", apiCall(t, rt, http.MethodGet, "/v1/repos/workflows?repo=ohpcd-demo/empty", adminHeader, nil),
		http.StatusOK, `{"repo":"ohpcd-demo/empty","ref":"","head_sha":null,"items":[]}`)
}

func TestRepoWorkflowsRefusesWhatItCannotRead(t *testing.T) {
	rt, h := newTruthServer(t)
	writeRepoFile(t, h, "ohpcd-demo/notdir", []byte("这是个文件，不是仓库目录\n"))
	writeRepoFile(t, h, "ohpcd-demo/huge/.github/workflows/big.yml", bytes.Repeat([]byte("x"), maxFileBytes+1))
	long := strings.Repeat("r", 201)
	cases := []struct {
		name, target string
		status       int
		body         string
	}{
		{"仓库不存在", "/v1/repos/workflows?repo=ohpcd-demo/nope", http.StatusNotFound, `{"detail":"repo not found"}`},
		{"仓库的位置是个文件", "/v1/repos/workflows?repo=ohpcd-demo/notdir", http.StatusNotFound, `{"detail":"repo not found"}`},
		{"单个文件超过上限", "/v1/repos/workflows?repo=ohpcd-demo/huge", http.StatusBadGateway,
			`{"detail":"forge_error"}`},
		{"没给 repo", "/v1/repos/workflows", http.StatusUnprocessableEntity,
			`{"detail":[{"type":"missing","loc":["query","repo"],"msg":"Field required","input":null}]}`},
		{"repo 太短", "/v1/repos/workflows?repo=ab", http.StatusUnprocessableEntity,
			`{"detail":[{"type":"string_too_short","loc":["query","repo"],"msg":"String should have at least 3 characters","input":"ab","ctx":{"min_length":3}}]}`},
		{"repo 不是 owner/name", "/v1/repos/workflows?repo=abcdefgh", http.StatusBadRequest, `{"detail":"repo 要写成 owner/name"}`},
		{"ref 太长", "/v1/repos/workflows?repo=a/b&ref=" + long, http.StatusUnprocessableEntity,
			`{"detail":[{"type":"string_too_long","loc":["query","ref"],"msg":"String should have at most 200 characters","input":"` +
				long + `","ctx":{"max_length":200}}]}`},
	}
	for _, c := range cases {
		wantBody(t, c.name, apiCall(t, rt, http.MethodGet, c.target, adminHeader, nil), c.status, c.body)
	}
}

func TestRepoWorkflowsAuthenticatesBeforeItLooksAtTheQuery(t *testing.T) {
	rt, _ := newTruthServer(t)
	wantRefused(t, apiCall(t, rt, http.MethodGet, "/v1/repos/workflows?repo=ohpcd-demo/hello", nil, nil),
		http.StatusUnauthorized, "missing token")
	wantRefused(t, apiCall(t, rt, http.MethodGet, "/v1/repos/workflows?repo=ohpcd-demo/hello",
		map[string]string{"Authorization": "Bearer nope"}, nil), http.StatusUnauthorized, "invalid token")
	// 先鉴权、后看查询串：没有令牌的请求，参数不合规也只回 401
	wantRefused(t, apiCall(t, rt, http.MethodGet, "/v1/repos/workflows", nil, nil), http.StatusUnauthorized, "missing token")
	// 实例级的 webhook 密钥不是管理端点的凭据
	wantRefused(t, apiCall(t, rt, http.MethodGet, "/v1/repos/workflows?repo=ohpcd-demo/hello",
		map[string]string{"Authorization": "Bearer " + testSecret}, nil), http.StatusUnauthorized, "invalid token")
}

func TestRepoWorkflowsBlankRefMeansTheDefaultAndRoutingFollowsTheHouseRules(t *testing.T) {
	rt, _ := newTruthServer(t)
	for _, target := range []string{"/v1/repos/workflows?repo=ohpcd-demo/hello&ref=", "/v1/repos/workflows?repo=ohpcd-demo/hello&ref=%20%20"} {
		rec := apiCall(t, rt, http.MethodGet, target, adminHeader, nil)
		if rec.Code != http.StatusOK || !strings.HasPrefix(rec.Body.String(), `{"repo":"ohpcd-demo/hello","ref":"","head_sha":null,`) {
			t.Fatalf("%s = %d %s（要 200，ref 为空串）", target, rec.Code, trunc(rec.Body.String(), 200))
		}
	}
	rec := apiCall(t, rt, http.MethodPost, "/v1/repos/workflows?repo=a/b", adminHeader, nil)
	if rec.Code != http.StatusMethodNotAllowed || rec.Header().Get("Allow") != http.MethodGet {
		t.Fatalf("POST = %d Allow=%q（要 405 Allow=GET）", rec.Code, rec.Header().Get("Allow"))
	}
	rec = apiCall(t, rt, http.MethodGet, "/v1/repos/workflows/?repo=a/b", adminHeader, nil)
	if rec.Code != http.StatusTemporaryRedirect || !strings.HasSuffix(rec.Header().Get("Location"), "/v1/repos/workflows?repo=a/b") {
		t.Fatalf("多一个斜杠 = %d Location=%q（要 307 到去掉斜杠的地址）", rec.Code, rec.Header().Get("Location"))
	}
}

// 控制面登记的仓库名统一是小写，回调接入层时传的也是小写；磁盘上的目录名可以是别的写法。
// 取工作流文件、手动触发、重新运行解析仓库目录走的是同一个函数，
// 写法对不上也找得到；交给控制面、记进账本的仓库名还是请求 / 载荷里的原样。
func TestLocalRepoNamesFindTheirDirectoryWhateverTheCase(t *testing.T) {
	rt, h := newTruthServer(t)
	const dir = "OpenHarmonyPCDeveloper/ohpcd-webhook-runner-test"
	const lower = "openharmonypcdeveloper/ohpcd-webhook-runner-test"
	copyTree(t, filepath.Join(testdataDir, "repos", filepath.FromSlash(testRepo)),
		filepath.Join(h.cfg.LocalRoot, filepath.FromSlash(dir)))
	files := dir + "/.github/workflows/"
	wantBody(t, "取工作流文件", apiCall(t, rt, http.MethodGet, "/v1/repos/workflows?repo="+lower, adminHeader, nil), http.StatusOK,
		`{"repo":"`+lower+`","ref":"","head_sha":null,"items":[`+
			`{"path":".github/workflows/ci.yml","content":`+jsonQuote(t, readRepoFile(t, h, files+"ci.yml"))+`},`+
			`{"path":".github/workflows/release.yml","content":`+jsonQuote(t, readRepoFile(t, h, files+"release.yml"))+`}]}`)

	// 手动触发
	sum := sha1.Sum([]byte("main"))
	head := hex.EncodeToString(sum[:])
	wantBody(t, "手动触发", apiCall(t, rt, http.MethodPost, "/v1/dispatch", jsonHeader, jsonBytes(t, newOD(
		"repo", lower, "ref", "main", "delivery_id", "disp-lower",
	))), http.StatusOK, `{"delivery_id":"disp-lower","head_sha":"`+head+`","runs":[`+
		`{"workflow":".github/workflows/ci.yml","created":true,"reason":null,"run_id":"run-1","run_number":1},`+
		`{"workflow":".github/workflows/release.yml","created":false,"reason":"event_name"}],"created":1}`)
	wantEqual(t, "交给控制面的仓库名照请求原样", h.control.created[0]["repo"], lower)
	wantEqual(t, "账本里的仓库名照请求原样", mustDelivery(t, h, "disp-lower").Repo, lower)

	// 重新运行：这条 webhook 投递的载荷里仓库也是小写，处理它的时候就是靠回退找到的目录
	payload := fixture(t, "push")
	payload["repository"].(map[string]any)["full_name"] = lower
	feed(t, h, "push-lower", "Push Hook", payload)
	tick(t, h)
	wantState(t, h, "push-lower", "submitted")
	wantEqual(t, "两条投递建出的 run", len(h.control.runs), 2)
	wantBody(t, "重新运行", rerunCall(t, rt, "push-lower", nil), http.StatusOK,
		`{"delivery_id":"push-lower.rerun-1","head_sha":"`+pushHead+`","runs":[`+
			`{"workflow":".github/workflows/ci.yml","created":true,"reason":null,"run_id":"run-3","run_number":3},`+
			`{"workflow":".github/workflows/release.yml","created":false,"reason":"branches"}],"created":1}`)
}

// ── 取工作流文件：AtomGit ────────────────────────────────────

// newAtomGitServer：接入层走真的 AtomGit 适配器，平台是 httptest 假平台（按顺序回放给定的应答）。
func newAtomGitServer(t *testing.T, replies ...func(http.ResponseWriter, *http.Request)) (*Runtime, *fakeForge, *harness) {
	t.Helper()
	h := newHarness(t, nil)
	f := newFakeForge(t, replies...)
	cfg := *h.cfg
	cfg.ForgeMode = "atomgit"
	forge := f.client("tok-1")
	engine := NewEngine(&cfg, h.store, forge, h.control, testLogger(t))
	rt := &Runtime{
		cfg: &cfg, log: testLogger(t), red: logx.NewRedactor(),
		store: h.store, forge: forge, control: h.control, engine: engine,
	}
	rt.handler = rt.buildHandler()
	return rt, f, h
}

const (
	atomBranch = "5e48f84ad26bbd4f71e6d0e5b37700ff31fc1d94"
	atomFeat   = "c3d4e5f60718293a4b5c6d7e8f901234567890a"
)

// atomDir / atomFile：假平台上一段固定的应答——列 workflow 目录、读两个文件。
func atomFiles(sha string) []func(http.ResponseWriter, *http.Request) {
	return []func(http.ResponseWriter, *http.Request){
		replyJSON(200, []any{
			map[string]any{"name": "release.yml", "type": "file"},
			map[string]any{"name": "ci.yml", "type": "file"},
		}),
		fileJSON("base64", b64("name: CI\n")),
		fileJSON("base64", b64("name: Release\n")),
	}
}

func TestAtomGitRepoWorkflowsResolvesTheRefAndPinsTheFilesToThatCommit(t *testing.T) {
	ctx := "/repos/ohpcd-demo/hello"
	replies := append([]func(http.ResponseWriter, *http.Request){
		replyJSON(200, []any{
			map[string]any{"name": "dev", "commit": map[string]any{"sha": "1111111111111111111111111111111111111111"}, "default_branch": false},
			map[string]any{"name": "main", "commit": map[string]any{"sha": atomBranch}, "default_branch": true},
		}),
	}, atomFiles(atomBranch)...)
	rt, f, _ := newAtomGitServer(t, replies...)
	wantBody(t, "没给 ref（默认分支）",
		apiCall(t, rt, http.MethodGet, "/v1/repos/workflows?repo=ohpcd-demo/hello", adminHeader, nil), http.StatusOK,
		`{"repo":"ohpcd-demo/hello","ref":"main","head_sha":"`+atomBranch+`","items":[`+
			`{"path":".github/workflows/ci.yml","content":"name: CI\n"},`+
			`{"path":".github/workflows/release.yml","content":"name: Release\n"}]}`)
	f.wantRequests(t, []string{
		"GET " + ctx + "/branches?page=1&per_page=100",
		"GET " + ctx + "/contents/.github/workflows?ref=" + atomBranch,
		"GET " + ctx + "/contents/.github/workflows/ci.yml?ref=" + atomBranch,
		"GET " + ctx + "/contents/.github/workflows/release.yml?ref=" + atomBranch,
	})

	// 给了分支名：先解析成提交号，文件都按提交号取
	rt, f, _ = newAtomGitServer(t, append([]func(http.ResponseWriter, *http.Request){
		replyJSON(200, map[string]any{"sha": atomFeat}),
	}, atomFiles(atomFeat)...)...)
	wantBody(t, "给了分支名",
		apiCall(t, rt, http.MethodGet, "/v1/repos/workflows?repo=ohpcd-demo/hello&ref=feature", adminHeader, nil), http.StatusOK,
		`{"repo":"ohpcd-demo/hello","ref":"feature","head_sha":"`+atomFeat+`","items":[`+
			`{"path":".github/workflows/ci.yml","content":"name: CI\n"},`+
			`{"path":".github/workflows/release.yml","content":"name: Release\n"}]}`)
	f.wantRequests(t, []string{
		"GET " + ctx + "/commits/feature",
		"GET " + ctx + "/contents/.github/workflows?ref=" + atomFeat,
		"GET " + ctx + "/contents/.github/workflows/ci.yml?ref=" + atomFeat,
		"GET " + ctx + "/contents/.github/workflows/release.yml?ref=" + atomFeat,
	})

	// 直接给提交号：不用解析
	rt, f, _ = newAtomGitServer(t, atomFiles(atomBranch)...)
	wantBody(t, "给了提交号",
		apiCall(t, rt, http.MethodGet, "/v1/repos/workflows?repo=ohpcd-demo/hello&ref="+atomBranch, adminHeader, nil), http.StatusOK,
		`{"repo":"ohpcd-demo/hello","ref":"`+atomBranch+`","head_sha":"`+atomBranch+`","items":[`+
			`{"path":".github/workflows/ci.yml","content":"name: CI\n"},`+
			`{"path":".github/workflows/release.yml","content":"name: Release\n"}]}`)
	f.wantRequests(t, []string{
		"GET " + ctx + "/contents/.github/workflows?ref=" + atomBranch,
		"GET " + ctx + "/contents/.github/workflows/ci.yml?ref=" + atomBranch,
		"GET " + ctx + "/contents/.github/workflows/release.yml?ref=" + atomBranch,
	})
}

func TestAtomGitRepoWorkflowsTellsAMissingRepoFromAMissingRef(t *testing.T) {
	ctx := "/repos/ohpcd-demo/hello"
	branches := "GET " + ctx + "/branches?page=1&per_page=100"
	cases := []struct {
		name    string
		target  string
		replies []func(http.ResponseWriter, *http.Request)
		status  int
		body    string
		asks    []string // 平台收到的请求
	}{
		{
			name: "没给 ref，仓库不存在", target: "/v1/repos/workflows?repo=ohpcd-demo/hello",
			replies: []func(http.ResponseWriter, *http.Request){reply(404, `{"message":"Project not found"}`)},
			status:  http.StatusNotFound, body: `{"detail":"repo not found"}`, asks: []string{branches},
		},
		{
			name: "仓库不存在（给了分支名）", target: "/v1/repos/workflows?repo=ohpcd-demo/hello&ref=main",
			replies: []func(http.ResponseWriter, *http.Request){
				reply(404, `{"message":"Project not found"}`), reply(404, `{"message":"Project not found"}`),
				reply(404, `{"message":"Project not found"}`),
			},
			status: http.StatusNotFound, body: `{"detail":"repo not found"}`,
			asks: []string{"GET " + ctx + "/commits/main", "GET " + ctx + "/branches/main", branches},
		},
		{
			name: "分支不存在", target: "/v1/repos/workflows?repo=ohpcd-demo/hello&ref=nope",
			replies: []func(http.ResponseWriter, *http.Request){
				reply(404, `{"message":"404 Not Found Commit"}`), reply(404, `{"message":"Project not found"}`),
				replyJSON(200, []any{map[string]any{"name": "main"}}),
			},
			status: http.StatusNotFound, body: `{"detail":"ref not found"}`,
			asks: []string{"GET " + ctx + "/commits/nope", "GET " + ctx + "/branches/nope", branches},
		},
		{
			name: "提交号不存在", target: "/v1/repos/workflows?repo=ohpcd-demo/hello&ref=deadbeefdeadbeefdeadbeefdeadbeefdeadbeef",
			replies: []func(http.ResponseWriter, *http.Request){
				reply(404, `{"message":"Project or file not found"}`),
				replyJSON(200, []any{map[string]any{"name": "main"}}),
				reply(404, `{"message":"404 Not Found Commit"}`),
			},
			status: http.StatusNotFound, body: `{"detail":"ref not found"}`,
			asks: []string{
				"GET " + ctx + "/contents/.github/workflows?ref=deadbeefdeadbeefdeadbeefdeadbeefdeadbeef",
				branches,
				"GET " + ctx + "/commits/deadbeefdeadbeefdeadbeefdeadbeefdeadbeef",
			},
		},
		{
			name: "提交号存在，只是没有 workflow 目录", target: "/v1/repos/workflows?repo=ohpcd-demo/hello&ref=deadbeefdeadbeefdeadbeefdeadbeefdeadbeef",
			replies: []func(http.ResponseWriter, *http.Request){
				reply(404, `{"message":"Project or file not found"}`),
				replyJSON(200, []any{map[string]any{"name": "main"}}),
				replyJSON(200, map[string]any{"sha": "deadbeefdeadbeefdeadbeefdeadbeefdeadbeef"}),
			},
			status: http.StatusOK,
			body:   `{"repo":"ohpcd-demo/hello","ref":"deadbeefdeadbeefdeadbeefdeadbeefdeadbeef","head_sha":"deadbeefdeadbeefdeadbeefdeadbeefdeadbeef","items":[]}`,
		},
		{
			name: "仓库是空的（没有默认分支）", target: "/v1/repos/workflows?repo=ohpcd-demo/hello",
			replies: []func(http.ResponseWriter, *http.Request){
				replyJSON(200, []any{}), reply(404, `{"message":"Project or file not found"}`),
			},
			status: http.StatusOK, body: `{"repo":"ohpcd-demo/hello","ref":"","head_sha":null,"items":[]}`,
		},
		{
			name: "平台 5xx", target: "/v1/repos/workflows?repo=ohpcd-demo/hello&ref=main",
			replies: []func(http.ResponseWriter, *http.Request){reply(500, `{"message":"boom"}`)},
			status:  http.StatusBadGateway, body: `{"detail":"forge_error"}`,
		},
		{
			name: "仓库是私有的、令牌不够", target: "/v1/repos/workflows?repo=ohpcd-demo/hello",
			replies: []func(http.ResponseWriter, *http.Request){reply(403, `{"message":"forbidden"}`)},
			status:  http.StatusBadGateway, body: `{"detail":"forge_error"}`,
		},
	}
	for _, c := range cases {
		rt, f, _ := newAtomGitServer(t, c.replies...)
		wantBody(t, c.name, apiCall(t, rt, http.MethodGet, c.target, adminHeader, nil), c.status, c.body)
		if c.asks != nil {
			f.wantRequests(t, c.asks)
		}
	}
}

func TestAtomGitRepoLookupAndCommitExists(t *testing.T) {
	ctx := context.Background()
	// 分支表翻页：默认分支在第二页上也能找到
	f := newFakeForge(t,
		replyJSON(200, branchesPage(100)),
		replyJSON(200, []any{
			map[string]any{"name": "dev", "default_branch": false},
			map[string]any{"name": "main", "commit": map[string]any{"sha": atomBranch}, "default_branch": true},
			"junk",
		}),
	)
	forge := f.client("")
	info, err := forge.RepoLookup(ctx, testRepo)
	wantNoError(t, "查仓库", err)
	wantEqual(t, "默认分支", info, &RepoInfo{DefaultBranch: "main", DefaultSHA: atomBranch})
	f.wantRequests(t, []string{
		"GET /repos/ohpcd-demo/hello/branches?page=1&per_page=100",
		"GET /repos/ohpcd-demo/hello/branches?page=2&per_page=100",
	})

	f = newFakeForge(t, replyJSON(200, branchesPage(100)), replyJSON(200, map[string]any{"message": "不是数组"}))
	info, err = f.client("").RepoLookup(ctx, testRepo)
	wantNoError(t, "查仓库（第二页坏了）", err)
	wantEqual(t, "找不到默认分支", info, &RepoInfo{})

	f = newFakeForge(t, reply(404, `{"message":"Project not found"}`))
	info, err = f.client("").RepoLookup(ctx, testRepo)
	wantNoError(t, "查仓库（404）", err)
	wantNilPtr(t, "仓库不存在", info)

	f = newFakeForge(t, reply(404, `{"message":"x"}`), replyJSON(200, map[string]any{"sha": atomBranch}))
	got, err := f.client("").CommitExists(ctx, testRepo, atomBranch)
	wantNoError(t, "查提交（404）", err)
	wantBool(t, "提交不存在", got, false)
	got, err = f.client("").CommitExists(ctx, testRepo, atomBranch)
	wantNoError(t, "查提交（200）", err)
	wantBool(t, "提交存在", got, true)

	// 仓库名不对：不发请求就报错
	f = newFakeForge(t)
	_, err = f.client("").RepoLookup(ctx, "hello")
	wantError(t, "RepoLookup 仓库名", "ForgeError", err)
	_, err = f.client("").CommitExists(ctx, "hello", atomBranch)
	wantError(t, "CommitExists 仓库名", "ForgeError", err)
	f.wantRequests(t, nil)
}

// branchesPage：一页（n 条）分支，都不是默认分支。
func branchesPage(n int) []any {
	out := make([]any, 0, n)
	for i := 0; i < n; i++ {
		out = append(out, map[string]any{"name": fmt.Sprintf("b%03d", i), "default_branch": false})
	}
	return out
}

// ── 重新运行 ─────────────────────────────────────────────────

// withoutKey：去掉一个键的副本（比较事件体时抹掉 delivery_id）。
func withoutKey(m map[string]any, key string) map[string]any {
	out := make(map[string]any, len(m))
	for k, v := range m {
		if k != key {
			out[k] = v
		}
	}
	return out
}

func TestRerunOfAWebhookDeliveryCreatesNewRunsUnderANewDeliveryID(t *testing.T) {
	rt, h := newTruthServer(t)
	feedFixture(t, h, "push", "push-1")
	tick(t, h)
	before := *mustDelivery(t, h, "push-1")
	original := eventOf(t, h.control.created[0])

	wantBody(t, "重新运行 push-1", rerunCall(t, rt, "push-1", nil), http.StatusOK,
		`{"delivery_id":"push-1.rerun-1","head_sha":"`+pushHead+`","runs":[`+
			`{"workflow":".github/workflows/ci.yml","created":true,"reason":null,"run_id":"run-2","run_number":2},`+
			`{"workflow":".github/workflows/release.yml","created":false,"reason":"branches"}],"created":1}`)

	// 控制面收到的是当初那个事件，只换了投递编号
	wantEqual(t, "控制面被调用的次数（两次提交 × 两个 workflow）", len(h.control.created), 4)
	wantEqual(t, "run 的个数", len(h.control.runs), 2)
	call := h.control.created[2]
	wantEqual(t, "路径", call["path"], ciWorkflow)
	ev := eventOf(t, call)
	wantEqual(t, "delivery_id", ev["delivery_id"], "push-1.rerun-1")
	wantJSON(t, "事件体（除 delivery_id）", withoutKey(ev, "delivery_id"), withoutKey(original, "delivery_id"))

	// 账本：新的一条投递照原投递的样子落下来，记着它是谁的哪一次重新运行；原投递一个字节没动
	row := mustDelivery(t, h, "push-1.rerun-1")
	wantState(t, h, "push-1.rerun-1", "submitted")
	wantReason(t, "push-1.rerun-1", row.Reason, ".github/workflows/ci.yml: #2 created; .github/workflows/release.yml: branches")
	wantEqual(t, "来源", row.Source, "atomgit")
	wantEqual(t, "事件头", row.EventHeader, "Push Hook")
	wantEqual(t, "载荷", row.Payload, before.Payload)
	wantEqual(t, "仓库", row.Repo, before.Repo)
	wantEqual(t, "提交号", *row.HeadSHA, pushHead)
	wantEqual(t, "根投递", row.RerunRoot, "push-1")
	wantEqual(t, "序号", row.RerunSeq, int64(1))
	wantEqual(t, "webhook 投递的触发人在载荷里，账本不另记", row.Actor, "")
	wantEqual(t, "没带可选项", row.RerunOpts, "")
	wantEqual(t, "run 记在哪条投递上", mustRun(t, h, "run-2").DeliveryID, "push-1.rerun-1")
	if !reflect.DeepEqual(*mustDelivery(t, h, "push-1"), before) {
		t.Fatalf("原投递被动过了：\n之前 %s\n之后 %s", pyRepr(before), pyRepr(*mustDelivery(t, h, "push-1")))
	}

	// 账本列表接口的应答形状不变：新投递与别的投递同样的字段，不多不少
	listed := decodeMap(t, apiCall(t, rt, http.MethodGet, "/v1/deliveries", adminHeader, nil).Body.Bytes(), "账本列表")
	for _, item := range listed["items"].([]any) {
		wantEqual(t, "账本列表每一项的键", len(item.(map[string]any)), 13)
	}
}

func TestRerunIDsAreDistinctPerRootAndSurviveBeingResubmitted(t *testing.T) {
	rt, h := newTruthServer(t)
	feedFixture(t, h, "push", "push-1")
	tick(t, h)
	for i, want := range []string{"push-1.rerun-1", "push-1.rerun-2", "push-1.rerun-3"} {
		// 第三次重新运行的是一条「重新运行」的投递：编号还是记在根投递名下
		src := "push-1"
		if i == 2 {
			src = "push-1.rerun-1"
		}
		rec := rerunCall(t, rt, src, nil)
		if rec.Code != http.StatusOK || decodeMap(t, rec.Body.Bytes(), "应答")["delivery_id"] != want {
			t.Fatalf("第 %d 次重新运行 = %d %s（要 delivery_id=%s）", i+1, rec.Code, trunc(rec.Body.String(), 300), want)
		}
	}
	wantEqual(t, "run 的个数（每次重新运行建一个）", len(h.control.runs), 4)

	// 同一个新编号再交一遍，控制面查重、不重复建 run。所以对一条「重新运行」的投递调 replay 是安全的：
	// 后台循环把它自己的事件原样再交一遍（比如同步接口那一回没走完）
	runs, calls := len(h.control.runs), len(h.control.created)
	ok, err := h.engine.Replay("push-1.rerun-2")
	wantNoError(t, "replay 一条重新运行的投递", err)
	wantBool(t, "replay", ok, true)
	tick(t, h)
	wantState(t, h, "push-1.rerun-2", "submitted")
	wantEqual(t, "又交了一遍", len(h.control.created), calls+2)
	wantEqual(t, "没有多出 run", len(h.control.runs), runs)
	wantContains(t, "原因里写明是重投", deref(mustDelivery(t, h, "push-1.rerun-2").Reason), "duplicate")

	// 对照：对原投递调 replay 不会建新 run（控制面按 delivery_id + 路径查重）——这就是「重新运行」要换编号的原因
	ok, err = h.engine.Replay("push-1")
	wantNoError(t, "replay 原投递", err)
	wantBool(t, "replay", ok, true)
	tick(t, h)
	wantEqual(t, "replay 原投递没有多出 run", len(h.control.runs), runs)

	// 编号被别的投递占了就顺延：发送方凑巧送来一条叫 push-1.rerun-4 的投递
	feedFixture(t, h, "push", "push-1.rerun-4")
	rec := rerunCall(t, rt, "push-1", nil)
	wantEqual(t, "顺延后的编号", decodeMap(t, rec.Body.Bytes(), "应答")["delivery_id"], "push-1.rerun-5")
}

// lockedControl：给假控制面加一把锁——并发重新运行的测试里引擎会同时调它。
type lockedControl struct {
	*fakeControl
	mu sync.Mutex
}

func (c *lockedControl) CreateRun(ctx context.Context, provider, repo string, event map[string]any, workflowPath, workflowContent, tenantID string) (bool, any, any, bool, error) {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.fakeControl.CreateRun(ctx, provider, repo, event, workflowPath, workflowContent, tenantID)
}

func TestConcurrentRerunsOfOneDeliveryGetDifferentIDs(t *testing.T) {
	_, h := newTruthServer(t)
	h.engine.control = &lockedControl{fakeControl: h.control}
	feedFixture(t, h, "push", "push-1")
	tick(t, h)
	const n = 8
	ids := make([]string, n)
	var wg sync.WaitGroup
	for i := 0; i < n; i++ {
		wg.Add(1)
		go func(i int) {
			defer wg.Done()
			out, err := h.engine.Rerun(testCtx, "push-1", rerunOptions{Actor: "alice"})
			if err != nil {
				t.Errorf("第 %d 个重新运行出错: %v", i, err)
				return
			}
			ids[i] = out.DeliveryID
		}(i)
	}
	wg.Wait()
	seen := map[string]bool{}
	for _, id := range ids {
		if seen[id] {
			t.Fatalf("编号重复：%s", pyRepr(ids))
		}
		seen[id] = true
	}
	for seq := int64(1); seq <= n; seq++ {
		wantState(t, h, "push-1.rerun-"+pyStr(seq), "submitted")
	}
	wantEqual(t, "run 的个数", len(h.control.runs), n+1)
}

func TestRerunRefusesDeliveriesThatAreNotSubmitted(t *testing.T) {
	rt, h := newTruthServer(t)
	payload := fixture(t, "push")
	obj(payload["repository"])["full_name"] = "ohpcd-demo/empty"
	obj(payload["project"])["path_with_namespace"] = "ohpcd-demo/empty"
	feed(t, h, "push-ignored", "", payload) // 会被忽略：这个仓库没有 workflow
	tick(t, h)
	feedFixture(t, h, "push", "push-1") // 落了账本、还没轮到处理
	wantState(t, h, "push-1", "received")
	wantState(t, h, "push-ignored", "ignored")
	calls := len(h.control.created)
	rows := func() int {
		list, err := h.store.ListDeliveries(500)
		wantNoError(t, "列账本", err)
		return len(list)
	}
	count := rows()
	refusals := []struct {
		did    string
		status int
		detail string
	}{
		{"push-1", http.StatusConflict, "delivery not submitted: state=received"},
		{"push-ignored", http.StatusConflict, "delivery not submitted: state=ignored"},
		{"nope", http.StatusNotFound, "delivery not found"},
	}
	for _, r := range refusals {
		wantRefused(t, rerunCall(t, rt, r.did, nil), r.status, r.detail)
	}
	for _, state := range []string{"retry", "failed"} {
		wantNoError(t, "改账本", h.store.SetDelivery("push-1", map[string]any{"state": state, "reason": "x"}))
		wantRefused(t, rerunCall(t, rt, "push-1", nil), http.StatusConflict, "delivery not submitted: state="+state)
	}
	wantEqual(t, "没有向控制面建 run", len(h.control.created), calls)
	wantEqual(t, "账本里没有多出投递", rows(), count)
}

func TestRerunKeepsTheEventActorAndPassesTheInitiatorSeparately(t *testing.T) {
	rt, h := newTruthServer(t)
	var checked []string
	h.forge.userPermission = func(ctx context.Context, repo, username string) (*string, error) {
		checked = append(checked, username)
		return h.local.UserPermission(ctx, repo, username)
	}
	feedFixture(t, h, "push", "push-1")
	tick(t, h)

	// 给了发起人：事件的 actor 还是当初的那个人（raw 里的 pusher 也不动），发起人走事件体上的 triggering_actor；
	// 账本记下这次的可选项
	wantEqual(t, "重新运行", rerunCall(t, rt, "push-1", jsonBytes(t, map[string]any{"actor": "alice"})).Code, http.StatusOK)
	ev := lastEvent(t, h)
	wantEqual(t, "事件的 actor 保持原值", ev["actor"], "zhangsan")
	wantEqual(t, "raw.pusher 不动", obj(obj(ev["raw"])["pusher"])["login"], "zhangsan")
	wantEqual(t, "发起人", ev["triggering_actor"], "alice")
	if _, has := ev["rerun_of"]; has {
		t.Fatalf("没给 rerun_of 却带了：%s", pyRepr(ev["rerun_of"]))
	}
	wantEqual(t, "账本记下的可选项", mustDelivery(t, h, "push-1.rerun-1").RerunOpts, `{"actor":"alice"}`)

	// 重新运行一条「重新运行」的投递、没说是谁：不带 triggering_actor（发起人不沿袭）
	rerunCall(t, rt, "push-1.rerun-1", nil)
	if _, has := lastEvent(t, h)["triggering_actor"]; has {
		t.Fatalf("没给发起人却带了 triggering_actor：%s", pyRepr(lastEvent(t, h)["triggering_actor"]))
	}
	wantEqual(t, "账本里没有可选项", mustDelivery(t, h, "push-1.rerun-2").RerunOpts, "")
	// 空串、空白、null 都算没给
	for _, body := range []string{`{"actor":""}`, `{"actor":null}`, `{"actor":"   "}`} {
		rec := rerunCall(t, rt, "push-1", []byte(body))
		if rec.Code != http.StatusOK {
			t.Fatalf("请求体 %s → %d %s", body, rec.Code, trunc(rec.Body.String(), 300))
		}
		if _, has := lastEvent(t, h)["triggering_actor"]; has {
			t.Fatalf("请求体 %s：没给发起人却带了 triggering_actor", body)
		}
	}
	// 认不得的键不管
	rec := rerunCall(t, rt, "push-1", []byte(`{"actor":"dave","zzz":1}`))
	wantEqual(t, "带着认不得的键", rec.Code, http.StatusOK)
	wantEqual(t, "认不得的键不影响发起人", lastEvent(t, h)["triggering_actor"], "dave")

	// rerun_of：被重新运行的那个 run 的编号，原样带进事件体，不校验
	wantEqual(t, "带 rerun_of", rerunCall(t, rt, "push-1", []byte(`{"rerun_of":"run-404"}`)).Code, http.StatusOK)
	wantEqual(t, "事件里的 rerun_of", lastEvent(t, h)["rerun_of"], "run-404")
	wantEqual(t, "账本记下", mustDelivery(t, h, "push-1.rerun-7").RerunOpts, `{"rerun_of":"run-404"}`)

	// 合并请求：事件还是当初那个人的（raw.sender 不动），发起人另给；PR 作者不变，写权限照旧按 PR 作者查
	feedFixture(t, h, "merge_request_open", "mr-1")
	tick(t, h)
	checked = nil
	rerunCall(t, rt, "mr-1", jsonBytes(t, map[string]any{"actor": "bob", "rerun_of": "run-9"}))
	ev = lastEvent(t, h)
	wantEqual(t, "事件的 actor 保持原值", ev["actor"], "zhangsan")
	wantEqual(t, "raw.sender 不动", obj(obj(ev["raw"])["sender"])["login"], "zhangsan")
	wantEqual(t, "发起人", ev["triggering_actor"], "bob")
	wantEqual(t, "rerun_of", ev["rerun_of"], "run-9")
	wantEqual(t, "PR 作者不变", obj(obj(obj(ev["raw"])["pull_request"])["user"])["login"], "zhangsan")
	wantEqual(t, "写权限按谁查", checked, []string{"zhangsan"})
	wantBool(t, "write_access", ev["write_access"], true)

	// 手动触发的投递：事件的触发人当初请求里的 actor，账本记着，重新运行时原样带过去
	sum := sha1.Sum([]byte("main"))
	head := hex.EncodeToString(sum[:])
	rec = apiCall(t, rt, http.MethodPost, "/v1/dispatch", jsonHeader, jsonBytes(t, map[string]any{
		"repo": testRepo, "ref": "main", "workflow": "ci.yml", "actor": "carol", "delivery_id": "disp-1",
	}))
	wantEqual(t, "手动触发", rec.Code, http.StatusOK)
	wantEqual(t, "手动触发的投递记下触发人", mustDelivery(t, h, "disp-1").Actor, "carol")
	rerunCall(t, rt, "disp-1", nil)
	wantEqual(t, "重新运行手动触发的投递：事件的 actor 还是当初的", lastEvent(t, h)["actor"], "carol")
	wantEqual(t, "raw.sender.login", obj(obj(lastEvent(t, h)["raw"])["sender"])["login"], "carol")
	wantEqual(t, "重新运行的投递照样记着事件触发人", mustDelivery(t, h, "disp-1.rerun-1").Actor, "carol")

	// 这次改动之前落账本的手动触发没有记触发人：按接口的缺省值算
	wantNoError(t, "落一条旧的手动触发", func() error {
		_, err := h.store.InsertDelivery(DeliveryInsert{
			DeliveryID: "disp-old", Source: "dispatch", EventHeader: EventWorkflowDispatch, Repo: testRepo,
			EventName: EventWorkflowDispatch, HeadSHA: strp(head), Payload: `{"ref": "main", "workflow": "ci.yml", "inputs": {}}`,
		})
		return err
	}())
	wantNoError(t, "标成已提交", h.store.SetDelivery("disp-old", map[string]any{"state": "submitted", "reason": "x"}))
	rerunCall(t, rt, "disp-old", nil)
	wantEqual(t, "旧记录没记触发人", lastEvent(t, h)["actor"], "manual")
	wantEqual(t, "输入参数还是空对象", dispatchText(t, lastEvent(t, h)["inputs"]), `{}`)
}

func TestRerunCanTargetOneWorkflow(t *testing.T) {
	rt, h := newTruthServer(t)
	feedFixture(t, h, "push", "push-1")
	tick(t, h) // push-1：ci.yml 建了 run-1；release.yml 没触发（branches）
	wantEqual(t, "run 的个数", len(h.control.runs), 1)

	// 指名一个（只写文件名也行）：只交这一个 workflow；同一事件触发的其他工作流不动
	rec := rerunCall(t, rt, "push-1", jsonBytes(t, map[string]any{"workflow": "ci.yml", "actor": "alice", "rerun_of": "run-1"}))
	wantBody(t, "只重新运行 ci.yml", rec, http.StatusOK,
		`{"delivery_id":"push-1.rerun-1","head_sha":"`+pushHead+`","runs":[`+
			`{"workflow":".github/workflows/ci.yml","created":true,"reason":null,"run_id":"run-2","run_number":2}],"created":1}`)
	wantEqual(t, "控制面只被调了一次", len(h.control.created), 3)
	wantEqual(t, "交的是 ci.yml", h.control.created[2]["path"], ciWorkflow)
	ev := lastEvent(t, h)
	wantEqual(t, "rerun_of", ev["rerun_of"], "run-1")
	wantEqual(t, "发起人", ev["triggering_actor"], "alice")
	wantEqual(t, "账本记下的可选项（workflow 记完整路径）", mustDelivery(t, h, "push-1.rerun-1").RerunOpts,
		`{"actor":"alice","workflow":".github/workflows/ci.yml","rerun_of":"run-1"}`)

	// 完整路径的写法也认
	rec = rerunCall(t, rt, "push-1", jsonBytes(t, map[string]any{"workflow": ciWorkflow}))
	wantEqual(t, "完整路径", rec.Code, http.StatusOK)
	wantEqual(t, "交的是 ci.yml", h.control.created[3]["path"], ciWorkflow)

	// 不给 workflow：该投递涉及的全部工作流
	rec = rerunCall(t, rt, "push-1", nil)
	wantJSON(t, "不给 workflow：该投递涉及的全部工作流", decodeMap(t, rec.Body.Bytes(), "应答")["runs"], []any{
		map[string]any{"workflow": ciWorkflow, "created": true, "reason": nil, "run_id": "run-4", "run_number": int64(4)},
		map[string]any{"workflow": releaseWorkflow, "created": false, "reason": "branches"},
	})
	wantEqual(t, "控制面被调用的次数", len(h.control.created), 6)

	// 这个投递当初没为它建出 run 的 workflow（没触发 / 名字不对）：不能重新运行
	for _, c := range []struct{ workflow, detail string }{
		{"release.yml", "delivery has no run for workflow: release.yml"},
		{"nope.yml", "delivery has no run for workflow: nope.yml"},
	} {
		wantRefused(t, rerunCall(t, rt, "push-1", jsonBytes(t, map[string]any{"workflow": c.workflow})),
			http.StatusConflict, c.detail)
	}
	wantEqual(t, "被拒绝时没有多交", len(h.control.created), 6)

	// 手动触发「全部 workflow」的投递：也可以只重新运行其中一个
	rec = apiCall(t, rt, http.MethodPost, "/v1/dispatch", jsonHeader, jsonBytes(t, map[string]any{
		"repo": testRepo, "ref": "main", "delivery_id": "disp-1",
	}))
	wantEqual(t, "手动触发", rec.Code, http.StatusOK) // ci.yml 建了 run-5；release.yml 没有 workflow_dispatch
	rec = rerunCall(t, rt, "disp-1", jsonBytes(t, map[string]any{"workflow": "ci.yml"}))
	wantNumber(t, "只交 ci.yml", decodeMap(t, rec.Body.Bytes(), "应答")["created"], 1)
	wantEqual(t, "路径", h.control.created[len(h.control.created)-1]["path"], ciWorkflow)
	wantRefused(t, rerunCall(t, rt, "disp-1", jsonBytes(t, map[string]any{"workflow": "release.yml"})),
		http.StatusConflict, "delivery has no run for workflow: release.yml")

	// 后台循环补交一条只重新运行了一个 workflow 的投递：还是只交那一个，可选项原样带上
	calls := len(h.control.created)
	wantNoError(t, "拨回 received", h.store.SetDelivery("push-1.rerun-1", map[string]any{
		"state": "received", "attempts": int64(0), "next_attempt_at": float64(0), "reason": nil,
	}))
	tick(t, h)
	wantState(t, h, "push-1.rerun-1", "submitted")
	wantEqual(t, "只补交了一次", len(h.control.created), calls+1)
	wantEqual(t, "补交的还是 ci.yml", h.control.created[calls]["path"], ciWorkflow)
	ev = eventOf(t, h.control.created[calls])
	wantEqual(t, "补交时 triggering_actor 还在", ev["triggering_actor"], "alice")
	wantEqual(t, "补交时 rerun_of 还在", ev["rerun_of"], "run-1")
	wantEqual(t, "没有建重", len(h.control.runs), 6)
}

func TestRerunTakesTheWorkflowFilesAtTheOriginalCommit(t *testing.T) {
	rt, h := newTruthServer(t)
	var asked []string
	inner := h.forge.Forge
	h.forge.listWorkflows = func(ctx context.Context, repo, ref, dir string) ([]string, error) {
		asked = append(asked, "list "+ref)
		return inner.ListWorkflows(ctx, repo, ref, dir)
	}
	h.forge.readFile = func(ctx context.Context, repo, path, ref string) (*string, error) {
		asked = append(asked, "read "+path+"@"+ref)
		return inner.ReadFile(ctx, repo, path, ref)
	}
	feedFixture(t, h, "push", "push-1")
	tick(t, h)
	asked = nil
	wantEqual(t, "重新运行 push-1", rerunCall(t, rt, "push-1", nil).Code, http.StatusOK)
	wantEqual(t, "webhook 投递：按事件里的头提交号取", asked, []string{
		"list " + pushHead, "read " + ciWorkflow + "@" + pushHead, "read " + releaseWorkflow + "@" + pushHead,
	})

	// 手动触发的投递：按当初解析出来的提交号取，只取当初指定的那个 workflow
	sum := sha1.Sum([]byte("main"))
	head := hex.EncodeToString(sum[:])
	rec := apiCall(t, rt, http.MethodPost, "/v1/dispatch", jsonHeader, jsonBytes(t, map[string]any{
		"repo": testRepo, "ref": "main", "workflow": "ci.yml", "delivery_id": "disp-1",
	}))
	wantEqual(t, "手动触发", rec.Code, http.StatusOK)
	asked = nil
	wantEqual(t, "重新运行 disp-1", rerunCall(t, rt, "disp-1", nil).Code, http.StatusOK)
	wantEqual(t, "手动触发的投递", asked, []string{"list " + head, "read " + ciWorkflow + "@" + head})

	// 那个提交上的文件已经取不到：回 502 forge_error，不拿最新代码凑数；账本里不留东西、控制面不被调用
	calls, runs := len(h.control.created), len(h.control.runs)
	h.forge.listWorkflows = func(context.Context, string, string, string) ([]string, error) { return []string{}, nil }
	wantBody(t, "重新运行 push-1", rerunCall(t, rt, "push-1", nil), http.StatusBadGateway,
		`{"detail":"forge_error"}`)
	wantBody(t, "重新运行 disp-1", rerunCall(t, rt, "disp-1", nil), http.StatusBadGateway,
		`{"detail":"forge_error"}`)
	h.forge.listWorkflows = contentsDown
	wantBody(t, "平台连不上", rerunCall(t, rt, "push-1", nil), http.StatusBadGateway,
		`{"detail":"forge_error"}`)
	wantEqual(t, "控制面没被调用", len(h.control.created), calls)
	wantEqual(t, "没有建 run", len(h.control.runs), runs)
	list, err := h.store.ListDeliveries(500)
	wantNoError(t, "列账本", err)
	wantEqual(t, "账本里没有留下重新运行的投递", len(list), 4) // push-1、push-1.rerun-1、disp-1、disp-1.rerun-1
}

func TestRerunOfAPullRequestDeliveryNeverMovesTheHeadBack(t *testing.T) {
	rt, h := newTruthServer(t)
	openThenUpdate(t, h) // mr-1（prHead1）建的 run-1 被 mr-2（prHead2）取消
	wantEqual(t, "之前的取消", h.control.cancelled, []string{"run-1"})

	// 重新运行旧的那条：新 run 建在旧提交上；PR 记着的头不动；新提交上的 run 不能被当成旧的取消
	rec := rerunCall(t, rt, "mr-1", nil)
	wantEqual(t, "重新运行 mr-1", rec.Code, http.StatusOK)
	out := decodeMap(t, rec.Body.Bytes(), "应答")
	wantEqual(t, "新投递", out["delivery_id"], "mr-1.rerun-1")
	wantEqual(t, "头提交号", out["head_sha"], prHead1)
	wantEqual(t, "pr_head", prHead(t, h, 27), prHead2)
	wantEqual(t, "没有取消新提交上的 run", h.control.cancelled, []string{"run-1"})
	ev := lastEvent(t, h)
	wantEqual(t, "action 用账本里记的", ev["action"], "opened")
	wantEqual(t, "head_sha", ev["head_sha"], prHead1)
	wantEqual(t, "事件", ev["name"], "pull_request")
	wantEqual(t, "新 run 记在重新运行的投递上", mustRun(t, h, "run-3").DeliveryID, "mr-1.rerun-1")

	// 重新运行最新的那条：照常取消同一 PR 上别的提交还没跑完的 run（上面那个旧提交上的）
	rec = rerunCall(t, rt, "mr-2", nil)
	wantEqual(t, "重新运行 mr-2", rec.Code, http.StatusOK)
	wantEqual(t, "取消旧的", h.control.cancelled, []string{"run-1", "run-3"})
	wantEqual(t, "pr_head", prHead(t, h, 27), prHead2)
	wantEqual(t, "action", lastEvent(t, h)["action"], "synchronize")
}

func TestRerunKeepsAnEditedEventEdited(t *testing.T) {
	// 只改了描述的 update 事件当初是 edited（没有 workflow 触发）。重新运行时「上一次见过的头 SHA」早就不是当时的了，
	// 不钉住的话会被算成 synchronize，建出当初并没有建的 run。
	rt, h := newTruthServer(t)
	feedFixture(t, h, "merge_request_open", "mr-1")
	tick(t, h)
	feedFixture(t, h, "merge_request_update_same_sha", "mr-edited")
	tick(t, h)
	row := wantState(t, h, "mr-edited", "submitted")
	wantEqual(t, "账本里记的 action", *row.Action, "edited")
	calls := len(h.control.created)

	rec := rerunCall(t, rt, "mr-edited", nil)
	wantEqual(t, "重新运行", rec.Code, http.StatusOK)
	wantEqual(t, "action 还是 edited", lastEvent(t, h)["action"], "edited")
	wantEqual(t, "raw.action 也还是 edited", obj(lastEvent(t, h)["raw"])["action"], "edited")
	wantBody(t, "应答", rec, http.StatusOK,
		`{"delivery_id":"mr-edited.rerun-1","head_sha":"`+prHead1+`","runs":[`+
			`{"workflow":".github/workflows/ci.yml","created":false,"reason":"types"},`+
			`{"workflow":".github/workflows/release.yml","created":false,"reason":"event_name"}],"created":0}`)
	wantEqual(t, "没有建出 run", len(h.control.runs), 1)
	wantEqual(t, "两个 workflow 各交了一次", len(h.control.created), calls+2)
}

func TestRerunOfADispatchDeliveryReplaysTheSameRequest(t *testing.T) {
	rt, h := newTruthServer(t)
	sum := sha1.Sum([]byte("feature/x"))
	head := hex.EncodeToString(sum[:])
	runs := `[{"workflow":".github/workflows/ci.yml","created":true,"reason":null,"run_id":"run-%d","run_number":%d},` +
		`{"workflow":".github/workflows/release.yml","created":false,"reason":"event_name"}]`
	rec := apiCall(t, rt, http.MethodPost, "/v1/dispatch", jsonHeader, jsonBytes(t, newOD(
		"repo", testRepo, "ref", "feature/x", "inputs", newOD("z", "1", "a", nil), "actor", "carol", "delivery_id", "disp-1",
	)))
	wantBody(t, "手动触发", rec, http.StatusOK,
		`{"delivery_id":"disp-1","head_sha":"`+head+`","runs":`+fmt.Sprintf(runs, 1, 1)+`,"created":1}`)
	original := eventOf(t, h.control.created[0])

	rec = rerunCall(t, rt, "disp-1", nil)
	wantBody(t, "重新运行（应答的形状同 dispatch）", rec, http.StatusOK,
		`{"delivery_id":"disp-1.rerun-1","head_sha":"`+head+`","runs":`+fmt.Sprintf(runs, 2, 2)+`,"created":1}`)
	ev := lastEvent(t, h)
	wantJSON(t, "事件体（除 delivery_id）", withoutKey(ev, "delivery_id"), withoutKey(original, "delivery_id"))
	wantEqual(t, "输入参数的键序同当初", dispatchText(t, ev["inputs"]), `{"z":"1","a":null}`)
	wantEqual(t, "ref", ev["ref"], "refs/heads/feature/x")
	wantEqual(t, "name", ev["name"], "workflow_dispatch")
	wantEqual(t, "display_title", ev["display_title"], "手动触发 全部 workflow")
	wantEqual(t, "账本里的载荷原样抄过来", mustDelivery(t, h, "disp-1.rerun-1").Payload, mustDelivery(t, h, "disp-1").Payload)
}

func TestRerunOfARebuildDeliveryRunsTheSameCommitAgain(t *testing.T) {
	rt, h := newTruthServer(t)
	openThenUpdate(t, h)
	feed(t, h, "note-1", "Note Hook", byWriter(t, "zhangsan"))
	tick(t, h)
	wantState(t, h, "note-1", "submitted")
	wantEqual(t, "/rebuild 建的 run", mustRun(t, h, "run-3").DeliveryID, "note-1")
	wantNilPtr(t, "/rebuild 那一行没有记提交号", mustDelivery(t, h, "note-1").HeadSHA)

	rec := rerunCall(t, rt, "note-1", jsonBytes(t, map[string]any{"actor": "alice"}))
	wantEqual(t, "重新运行 /rebuild 那条投递", rec.Code, http.StatusOK)
	out := decodeMap(t, rec.Body.Bytes(), "应答")
	wantEqual(t, "新投递", out["delivery_id"], "note-1.rerun-1")
	wantEqual(t, "头提交号是当初那个", out["head_sha"], prHead2)
	ev := lastEvent(t, h)
	wantEqual(t, "事件", ev["name"], "pull_request")
	wantEqual(t, "action", ev["action"], "synchronize")
	wantEqual(t, "head_sha", ev["head_sha"], prHead2)
	wantEqual(t, "事件的 actor 还是当初那个人的", ev["actor"], "zhangsan")
	wantEqual(t, "发起人另给", ev["triggering_actor"], "alice")
	wantEqual(t, "新 run 记在重新运行的投递上", mustRun(t, h, "run-4").DeliveryID, "note-1.rerun-1")
	wantEqual(t, "重新运行的投递自己记下了提交号", *mustDelivery(t, h, "note-1.rerun-1").HeadSHA, prHead2)
	wantEqual(t, "pr_head", prHead(t, h, 27), prHead2)

	// 再重新运行它：编号还记在根投递名下，提交号沿用；没给发起人就不带 triggering_actor
	rec = rerunCall(t, rt, "note-1.rerun-1", nil)
	wantEqual(t, "再重新运行", decodeMap(t, rec.Body.Bytes(), "应答")["delivery_id"], "note-1.rerun-2")
	wantEqual(t, "头提交号", lastEvent(t, h)["head_sha"], prHead2)
	if _, has := lastEvent(t, h)["triggering_actor"]; has {
		t.Fatalf("没给发起人却带了 triggering_actor：%s", pyRepr(lastEvent(t, h)["triggering_actor"]))
	}

	// /rebuild 一个 run 都没建出来（两个 workflow 都没触发）：当初是哪个提交无从查起，拒绝
	rt2, h2 := newTruthServer(t)
	openThenUpdate(t, h2)
	h2.control.declined = map[string]bool{ciWorkflow: true, releaseWorkflow: true}
	feed(t, h2, "note-1", "Note Hook", byWriter(t, "zhangsan"))
	tick(t, h2)
	wantState(t, h2, "note-1", "submitted")
	wantRefused(t, rerunCall(t, rt2, "note-1", nil), http.StatusConflict, "delivery cannot be rerun: no run to rerun")
}

func TestRerunReportsUpstreamFailuresAndTheLoopFinishesWhatWasLeft(t *testing.T) {
	rt, h := newTruthServer(t)
	feedFixture(t, h, "push", "push-1")
	tick(t, h)
	requeue := func(did string) {
		wantNoError(t, "拨回 received", h.store.SetDelivery(did, map[string]any{
			"state": "received", "attempts": int64(0), "next_attempt_at": float64(0), "reason": nil,
		}))
	}

	// 控制面不可用：接口回 502 control_error（原因只在服务端日志与账本里），新投递记失败，原投递不动。对它调 replay，后台循环按同一个编号补交——
	// 控制面查重，建过的不会建重
	h.control.failTimes = 1
	wantBody(t, "控制面不可用", rerunCall(t, rt, "push-1", nil), http.StatusBadGateway,
		`{"detail":"control_error"}`)
	row := wantState(t, h, "push-1.rerun-1", "failed")
	wantReason(t, "push-1.rerun-1", row.Reason, "ControlError: 控制面 HTTP 503: 模拟控制面不可用")
	wantState(t, h, "push-1", "submitted")
	ok, err := h.engine.Replay("push-1.rerun-1")
	wantNoError(t, "replay", err)
	wantBool(t, "replay", ok, true)
	tick(t, h)
	wantState(t, h, "push-1.rerun-1", "submitted")
	wantEqual(t, "补交后建的 run 记在它名下", mustRun(t, h, "run-2").DeliveryID, "push-1.rerun-1")

	// 同步接口走到一半进程挂了：账本里那条投递还停在 received，后台循环接着把它交完，不会建重
	wantEqual(t, "重新运行", rerunCall(t, rt, "push-1", nil).Code, http.StatusOK)
	requeue("push-1.rerun-2")
	tick(t, h)
	wantState(t, h, "push-1.rerun-2", "submitted")
	wantEqual(t, "没有建重", len(h.control.runs), 3)

	// 取不到当初提交上的 workflow 文件（不是暂时的错）：不重试，直接记失败
	requeue("push-1.rerun-2")
	h.forge.listWorkflows = func(context.Context, string, string, string) ([]string, error) { return []string{}, nil }
	tick(t, h)
	row = wantState(t, h, "push-1.rerun-2", "failed")
	wantContains(t, "原因", deref(row.Reason), "rerun: ForgeError: 提交 "+pushHead+" 上取不到 workflow 文件")

	// 平台暂时连不上：同其它投递一样退避重试
	requeue("push-1.rerun-2")
	h.forge.listWorkflows = contentsDown
	tick(t, h)
	wantState(t, h, "push-1.rerun-2", "retry")
	h.forge.listWorkflows = nil
	setNextAttempt(t, h, "push-1.rerun-2")
	tick(t, h)
	wantState(t, h, "push-1.rerun-2", "submitted")

	// 手动触发的投递重新运行到一半挂了：同样由后台循环按同一个编号补完，事件还是当初那个
	rec := apiCall(t, rt, http.MethodPost, "/v1/dispatch", jsonHeader, jsonBytes(t, map[string]any{
		"repo": testRepo, "ref": "main", "delivery_id": "disp-1",
	}))
	wantEqual(t, "手动触发", rec.Code, http.StatusOK)
	wantEqual(t, "重新运行", rerunCall(t, rt, "disp-1", nil).Code, http.StatusOK)
	requeue("disp-1.rerun-1")
	tick(t, h)
	wantState(t, h, "disp-1.rerun-1", "submitted")
	wantEqual(t, "事件", lastEvent(t, h)["name"], "workflow_dispatch")
	wantEqual(t, "沿用的触发人（接口的缺省值）", lastEvent(t, h)["actor"], "manual")
	wantEqual(t, "没有建重", len(h.control.runs), 5)
}

func TestRerunHTTPRules(t *testing.T) {
	rt, h := newTruthServer(t)
	feedFixture(t, h, "push", "push-1")
	tick(t, h)
	path := "/v1/deliveries/push-1/rerun"

	// 先鉴权、后读请求体：没有令牌的请求，请求体一个字节都不读，也不看它合不合规
	for _, c := range []struct{ name, auth, detail string }{
		{"没带令牌", "", "missing token"},
		{"令牌不对", "Bearer nope", "invalid token"},
		{"实例级 webhook 密钥不是管理端点的凭据", "Bearer " + testSecret, "invalid token"},
	} {
		counter := &countingBody{}
		req := httptest.NewRequest(http.MethodPost, path, counter)
		if c.auth != "" {
			req.Header.Set("Authorization", c.auth)
		}
		rec := httptest.NewRecorder()
		rt.handler.ServeHTTP(rec, req)
		wantRefused(t, rec, http.StatusUnauthorized, c.detail)
		wantEqual(t, c.name+"：请求体读取次数", counter.reads, 0)
	}

	const notObject = `[{"type":"model_attributes_type","loc":["body"],` +
		`"msg":"Input should be a valid dictionary or object to extract fields from","input":%s}]`
	long := strings.Repeat("a", 201)
	cases := []struct {
		name, ctype, body string
		status            int
		detail            string // 应答里 detail 的原文；json_invalid 只看类型
	}{
		{"空对象", "application/json", `{}`, http.StatusOK, ""},
		{"请求体不是 JSON", "text/plain", `abc`, http.StatusUnprocessableEntity, fmt.Sprintf(notObject, `"abc"`)},
		{"坏 JSON", "application/json", `{`, http.StatusUnprocessableEntity, "json_invalid"},
		{"数组", "application/json", `[]`, http.StatusUnprocessableEntity, fmt.Sprintf(notObject, `[]`)},
		{"null", "application/json", `null`, http.StatusUnprocessableEntity, fmt.Sprintf(notObject, `null`)},
		{"actor 不是字符串", "application/json", `{"actor":5}`, http.StatusUnprocessableEntity,
			`[{"type":"string_type","loc":["body","actor"],"msg":"Input should be a valid string","input":5}]`},
		{"actor 太长", "application/json", `{"actor":"` + long + `"}`, http.StatusUnprocessableEntity,
			`[{"type":"string_too_long","loc":["body","actor"],"msg":"String should have at most 200 characters","input":"` +
				long + `","ctx":{"max_length":200}}]`},
		{"workflow 不是字符串", "application/json", `{"workflow":["ci.yml"]}`, http.StatusUnprocessableEntity,
			`[{"type":"string_type","loc":["body","workflow"],"msg":"Input should be a valid string","input":["ci.yml"]}]`},
		{"rerun_of 不是字符串", "application/json", `{"rerun_of":7}`, http.StatusUnprocessableEntity,
			`[{"type":"string_type","loc":["body","rerun_of"],"msg":"Input should be a valid string","input":7}]`},
		{"几个字段同时不对：一次报全", "application/json", `{"actor":1,"workflow":2,"rerun_of":3}`, http.StatusUnprocessableEntity,
			`[{"type":"string_type","loc":["body","actor"],"msg":"Input should be a valid string","input":1},` +
				`{"type":"string_type","loc":["body","workflow"],"msg":"Input should be a valid string","input":2},` +
				`{"type":"string_type","loc":["body","rerun_of"],"msg":"Input should be a valid string","input":3}]`},
	}
	for _, c := range cases {
		headers := map[string]string{"Authorization": "Bearer " + testToken}
		if c.ctype != "" {
			headers["Content-Type"] = c.ctype
		}
		rec := apiCall(t, rt, http.MethodPost, path, headers, []byte(c.body))
		if rec.Code != c.status {
			t.Fatalf("%s = %d %s（要 %d）", c.name, rec.Code, trunc(rec.Body.String(), 400), c.status)
		}
		switch c.detail {
		case "":
		case "json_invalid":
			first := decodeMap(t, rec.Body.Bytes(), "应答")["detail"].([]any)[0].(map[string]any)
			wantEqual(t, c.name, first["type"], "json_invalid")
		default:
			wantBody(t, c.name, rec, c.status, `{"detail":`+c.detail+`}`)
		}
	}

	rec := apiCall(t, rt, http.MethodGet, path, adminHeader, nil)
	if rec.Code != http.StatusMethodNotAllowed || rec.Header().Get("Allow") != http.MethodPost {
		t.Fatalf("GET = %d Allow=%q（要 405 Allow=POST）", rec.Code, rec.Header().Get("Allow"))
	}
	rec = apiCall(t, rt, http.MethodPost, path+"/", adminHeader, nil)
	if rec.Code != http.StatusTemporaryRedirect || !strings.HasSuffix(rec.Header().Get("Location"), path) {
		t.Fatalf("多一个斜杠 = %d Location=%q（要 307 到去掉斜杠的地址）", rec.Code, rec.Header().Get("Location"))
	}
}

func TestRerunKeepsNewIDsWithinTheControlPlaneLimit(t *testing.T) {
	_, h := newTruthServer(t)
	// 控制面对 delivery_id 的要求：1–200 个字符、没有空白
	root := strings.Repeat("a", deliveryIDMax)
	feedFixture(t, h, "push", root)
	tick(t, h)
	out, err := h.engine.Rerun(testCtx, root, rerunOptions{})
	wantNoError(t, "重新运行", err)
	wantEqual(t, "编号长度", len(out.DeliveryID), deliveryIDMax)
	wantBool(t, "后缀", strings.HasSuffix(out.DeliveryID, ".rerun-1"), true)
	wantEqual(t, "根投递记的是完整的那一个", mustDelivery(t, h, out.DeliveryID).RerunRoot, root)

	// 另一个根编号只在最后一位不同：截短后第一个序号撞上了，顺延
	twin := strings.Repeat("a", deliveryIDMax-1) + "b"
	feedFixture(t, h, "push", twin)
	tick(t, h)
	out, err = h.engine.Rerun(testCtx, twin, rerunOptions{})
	wantNoError(t, "重新运行", err)
	wantEqual(t, "顺延后的编号", out.DeliveryID, strings.Repeat("a", deliveryIDMax-len(".rerun-1"))+".rerun-2")
}

func TestOpeningAnOlderLedgerAddsTheGoColumns(t *testing.T) {
	path := filepath.Join(t.TempDir(), "engine.db")
	s, err := OpenStore(path)
	wantNoError(t, "打开小库", err)
	insertDelivery(t, s, "old-1", nil)
	for _, c := range goColumns { // 退回没有 Go 版那几列的表结构（两张表各去各的）
		_, err := s.db.Exec("ALTER TABLE " + c.table + " DROP COLUMN " + c.name)
		wantNoError(t, "去掉列 "+c.table+"."+c.name, err)
	}
	wantNoError(t, "关小库", s.Close())

	s, err = OpenStore(path)
	wantNoError(t, "再打开", err)
	old, err := s.GetDelivery("old-1")
	wantNoError(t, "读旧记录", err)
	wantEqual(t, "旧记录的触发人", old.Actor, "")
	wantEqual(t, "旧记录的根投递", old.RerunRoot, "")
	wantEqual(t, "旧记录的序号", old.RerunSeq, int64(0))
	wantEqual(t, "旧记录的平台 = 缺省平台", old.Provider, SourceAtomGit)
	insertDelivery(t, s, "new-1", func(d *DeliveryInsert) {
		d.Actor, d.RerunRoot, d.RerunSeq = "alice", "old-1", 1
	})
	fresh, err := s.GetDelivery("new-1")
	wantNoError(t, "读新记录", err)
	wantEqual(t, "新记录", []string{fresh.Actor, fresh.RerunRoot, pyStr(fresh.RerunSeq)}, []string{"alice", "old-1", "1"})
	wantNoError(t, "关小库", s.Close())

	s, err = OpenStore(path) // 补过一次就不再动
	wantNoError(t, "第三次打开", err)
	defer s.Close()

	// 建表语句原样还在：新列是另起一步补上去的（SQLite 把它们接在建表语句的末尾），不改动原有的列
	rows := mustQuery(t, s, "SELECT sql FROM sqlite_master WHERE name = 'deliveries'")
	start := strings.Index(schema, "CREATE TABLE IF NOT EXISTS deliveries (")
	want := "CREATE TABLE" + schema[start+len("CREATE TABLE IF NOT EXISTS"):start+strings.Index(schema[start:], ");")]
	stored := pyStr(rows[0]["sql"])
	if !strings.HasPrefix(stored, want) || !strings.HasSuffix(stored, ")") {
		t.Fatalf("deliveries 的建表语句 = %s（要以 Python 版的那一段开头，结尾是 …%s）", trunc(stored, 600), trunc(want[len(want)-40:], 60))
	}
	wantEqual(t, "接在后面的只有 Go 版那几列", stored[len(want):],
		", actor TEXT, rerun_root TEXT, rerun_seq INTEGER, rerun_opts TEXT, provider TEXT)")
	for _, table := range []string{"deliveries", "runs"} {
		have := map[string]bool{}
		for _, m := range mustQuery(t, s, "PRAGMA table_info("+table+")") {
			have[pyStr(m["name"])] = true
		}
		for _, c := range goColumns {
			if c.table == table {
				wantBool(t, table+" 的列 "+c.name, have[c.name], true)
			}
		}
	}
}

func mustQuery(t *testing.T, s *Store, sqlText string) []map[string]any {
	t.Helper()
	rows, err := s.query(sqlText)
	wantNoError(t, sqlText, err)
	return rows
}
