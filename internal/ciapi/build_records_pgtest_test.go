package ciapi_test

// 构建记录页的控制面部分（经 HTTP，真 PG）。日志保留期的规则在 scheduler 包的库测试里——那一段直接调周期循环。
//
// 钉住的规则：
//   可见范围：run / 任务 / 任务轨迹只给「仓库申请人本人」看，管理员与服务令牌看全部；别人的、系统登记的
//      （没有申请人）、不带仓库的、不存在的，对普通用户一律 404，文案与对象真的不存在时相同。
//   取消 / 放行：申请人本人可以；别人 404（run 不动）；看得到但状态不对仍是 409。
//   run 的 actor / ref_name / ref_type / pull_number 字段、作业的 matrix 与列表筛选
//      （workflow_path / branch / actor / status=in_progress）。
//   作业日志的上传（流式落盘、上限、摘要、没传完、存储故障）与读取（原样返回文件字节、应答头）。
//   同一条可见范围在任务列表、任务链校验、仓库登记接口上的落地。
//
// 验收结论由用例自己经 /internal/verifications 提交（同 runs_http_pgtest_test.go）。
// 没给 OHPCD_CONTROL_TEST_DB_URL 时整组跳过（本机 gate）；交叉测试带上 env 文件才跑。

import (
	"github.com/OpenHarmonyPCDeveloper/ohpcd-ci/internal/ciapi"

	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"github.com/OpenHarmonyPCDeveloper/ohpcd-kernel/control/apitest"
	"github.com/OpenHarmonyPCDeveloper/ohpcd-kernel/control/domain"
	"github.com/OpenHarmonyPCDeveloper/ohpcd-kernel/control/storage"
	"github.com/OpenHarmonyPCDeveloper/ohpcd-kernel/pgtest"
	"github.com/OpenHarmonyPCDeveloper/ohpcd-kernel/py"
	pgx "github.com/jackc/pgx/v5"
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
)

// ── 样本与夹具 ───────────────────────────────────────────────────────────────

const (
	brBob   = "bob"
	brCarol = "carol"
	// brAliceCaps：申请时用户名写的是 Alice（大写 A）——比较不分大小写，alice（accPlain）读得到
	brAliceCaps = "Alice"
	// brDefaultPath：run 的 workflow 路径缺省值
	brDefaultPath = ".github/workflows/ci.yml"
)

// on: workflow_dispatch（HELLO 换掉触发器）
const brDispatch = `
on: workflow_dispatch
jobs:
  hello:
    runs-on: ubuntu-latest
    steps:
      - run: echo hello
`

// 矩阵：os × node 四个作业
const brMatrix = `
on: push
jobs:
  build:
    runs-on: ${{ matrix.os }}
    strategy:
      matrix:
        os: [ubuntu-latest, macos-latest]
        node: [18, 20]
    steps:
      - run: echo ${{ matrix.node }}
`

var brLog = []byte(`{"step": 1, "text": "hello"}` + "\n" + `{"step": 1, "state": "success"}` + "\n")

// newBREnv：run 用例的环境 + 另外三个门户令牌（bob / carol / Alice）。
func newBREnv(t *testing.T) *apitest.Env {
	t.Helper()
	e := newRunEnv(t)
	for _, who := range []string{brBob, brCarol, brAliceCaps} {
		e.Tokens[who] = apitest.MakeToken(t, who, apitest.PortalSecret, 3600)
	}
	return e
}

// brCreate：服务令牌建一个 run，断言它确实建了。不给 repo_id 时按 full_name 自动登记仓库（系统登记的仓库：
// 没有申请人）；path 是 workflow 路径（空 = ci.yml）；reason 是需要放行的原因（fork PR 等），缺省没有。
func brCreate(e *apitest.Env, event *py.OD, content string, repoID *string, path string, reason any) *py.OD {
	e.T.Helper()
	if path == "" {
		path = brDefaultPath
	}
	over := py.NewOD("workflow", py.NewOD("path", path, "content", content))
	if repoID == nil {
		over.Set("repo", py.NewOD("provider", "atomgit", "full_name", "ohpcd/system-"+apitest.Str(event, "delivery_id")))
	} else {
		over.Set("repo", nil)
		over.Set("repo_id", *repoID)
	}
	return runNew(e, event, content, reason, over)
}

// brConnected：who 申请接入一个仓库，管理员批准；返回 repo_id（申请人记在 repositories.requested_by 上）。
func brConnected(e *apitest.Env, who, name string) string {
	e.T.Helper()
	return apitest.Str(raConnected(e, who, name, nil), "repo_id")
}

// brWorker：认 ci.actions 的假工位（slots 个并发位）。
func brWorker(e *apitest.Env, hostname string, slots int) *apitest.Worker {
	e.T.Helper()
	return e.RegisterWorker(hostname, func(r *apitest.RegisterOptions) {
		r.Capabilities = []any{"linux", "shell"}
		r.TaskTypes = []any{"ci.actions"}
		r.MaxConcurrent = slots
	})
}

// brHeaders：某个身份的请求头。who 为空是服务令牌；brAnon 是不带令牌。
func brHeaders(e *apitest.Env, who string) map[string]string {
	switch who {
	case brAnon:
		return nil
	case "":
		return svcHeaders(e)
	}
	return e.UserHeaders(who)
}

// brAnon：不带 Authorization 的请求（Python 那边不传 headers）。
const brAnon = "unauthenticated"

// brWho：日志里用的身份名（空 = 服务令牌）。
func brWho(who string) string {
	if who == "" {
		return "服务令牌"
	}
	return who
}

// brQuery：查询串规整成 ?a=b 的形态（空串原样）。
func brQuery(query string) string {
	if query == "" {
		return ""
	}
	return "?" + strings.TrimPrefix(query, "?")
}

// brGet：某个身份发一条 GET（不带请求体）。
func brGet(e *apitest.Env, path, who string) apitest.Resp {
	e.T.Helper()
	return e.Send(http.MethodGet, path, brHeaders(e, who), nil, "")
}

// brListing：run 列表（成功信封 200 里的 data）。query 是 URL 查询串（带不带前导 ? 都行）。
func brListing(e *apitest.Env, who, query string) *py.OD {
	e.T.Helper()
	return apitest.OD(e.T, e.OK(brGet(e, "/v1/runs"+brQuery(query), who), 200), "run 列表")
}

// brStrField：一页 items（对象数组）里某个字段的字符串值，按顺序。
func brStrField(t *testing.T, page *py.OD, key string) []string {
	t.Helper()
	out := []string{}
	for _, item := range apitest.List(t, page, "items") {
		out = append(out, apitest.Str(apitest.OD(t, item, "列表项"), key))
	}
	return out
}

// brSortedIDs：几段编号升序排好，装进 []any（做相等断言的期望值：与 accJSON 解出来的值、brIDs 的返回值同一类型；
// 空的是空数组，不是 nil）。
func brSortedIDs(ids ...string) []any {
	slices.Sort(ids)
	out := make([]any, len(ids))
	for i, id := range ids {
		out[i] = id
	}
	return out
}

// brIDs：一页 run 的 run_id（升序）。
func brIDs(t *testing.T, page *py.OD) []any {
	t.Helper()
	return brSortedIDs(brStrField(t, page, "run_id")...)
}

// brTaskIDs：一页任务的 task_id（升序）。
func brTaskIDs(t *testing.T, page *py.OD) []any {
	t.Helper()
	return brSortedIDs(brStrField(t, page, "task_id")...)
}

// brSHA256：一段字节的 sha256（十六进制）。
func brSHA256(data []byte) string {
	sum := sha256.Sum256(data)
	return hex.EncodeToString(sum[:])
}

// brReadFile：读一个文件的全部字节；文件不在即测试失败。
func brReadFile(t *testing.T, path string) []byte {
	t.Helper()
	data, err := os.ReadFile(path)
	if err != nil {
		t.Fatalf("读 %s：%v", path, err)
	}
	return data
}

// brNDJSON：几行 ndjson（每行按 Python json.dumps 的写法编码）。
func brNDJSON(t *testing.T, lines ...string) []byte {
	t.Helper()
	var out []byte
	for _, line := range lines {
		text, err := py.Dumps(apitest.JSON(t, line))
		if err != nil {
			t.Fatalf("ndjson 的一行编码不了：%v", err)
		}
		out = append(out, []byte(text+"\n")...)
	}
	return out
}

// brPutLog：工位上传作业日志（原始字节体）。extra 并进请求头（Content-Type、X-Ohpcd-Sha256、Content-Length 这些）。
func brPutLog(e *apitest.Env, w *apitest.Worker, taskID string, fencing int64, body []byte, extra map[string]string) apitest.Resp {
	e.T.Helper()
	return e.Send(http.MethodPut, "/v1/runners/tasks/"+taskID+"/logs", brWith(w.FencedHeaders(fencing), extra), body, extra["content-type"])
}

// brWith：请求头的副本并上几项（content-type 单独作为参数给 send，不进请求头表——send 会按需补上）。
func brWith(base, extra map[string]string) map[string]string {
	out := make(map[string]string, len(base)+len(extra))
	for key, value := range base {
		out[key] = value
	}
	for key, value := range extra {
		if key != "content-type" {
			out[key] = value
		}
	}
	return out
}

// brChunks：「有人迭代才给下一块」的请求体——每次 Read 只给一块，记下给出去过几块（断言接口读没读请求体、
// 读到哪一块）。
type brChunks struct {
	chunks [][]byte
	seen   int
}

func (c *brChunks) Read(p []byte) (int, error) {
	if c.seen >= len(c.chunks) {
		return 0, io.EOF
	}
	chunk := c.chunks[c.seen]
	c.seen++
	return copy(p, chunk), nil
}

// brSendChunks：发一条请求体是 brChunks 的请求。headers 里可以带 content-length（声明的字节数）。
func brSendChunks(e *apitest.Env, path string, headers map[string]string, body *brChunks) apitest.Resp {
	e.T.Helper()
	rawPath, rawQuery, _ := strings.Cut(path, "?")
	req := &http.Request{
		Method:     http.MethodPut,
		URL:        &url.URL{Path: rawPath, RawQuery: rawQuery},
		Proto:      "HTTP/1.1",
		ProtoMajor: 1,
		ProtoMinor: 1,
		RequestURI: path,
		Host:       "testserver",
		Header:     make(http.Header),
		Body:       io.NopCloser(body),
	}
	for key, value := range headers {
		req.Header.Set(key, value)
	}
	rec := httptest.NewRecorder()
	e.Srv.ServeHTTP(rec, req)
	r := apitest.Resp{Status: rec.Code, Text: rec.Body.String(), Header: rec.Header()}
	if v, err := py.DecodeJSONOrdered(rec.Body.Bytes()); err == nil {
		r.Body, _ = v.(*py.OD)
	}
	return r
}

// brLogPath：<产物目录>/<task_id 前 2 位>/<task_id>/job.log。
func brLogPath(e *apitest.Env, taskID string) string {
	return filepath.Join(e.Svc.ArtifactDir, taskID[:2], taskID, storage.JobLogName)
}

// brFilesUnder：目录下全部文件的相对路径（POSIX 写法，升序）；目录不在就是空。
func brFilesUnder(t *testing.T, root string) []string {
	t.Helper()
	var out []string
	err := filepath.WalkDir(root, func(path string, d os.DirEntry, err error) error {
		if err != nil {
			return err
		}
		if d.IsDir() {
			return nil
		}
		rel, err := filepath.Rel(root, path)
		if err != nil {
			return err
		}
		out = append(out, filepath.ToSlash(rel))
		return nil
	})
	if err != nil && !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("遍历 %s：%v", root, err)
	}
	slices.Sort(out)
	return out
}

// brVerifyPass：验收器一轮的替身——经 /internal/verifications 提交「通过」的结论（同 runFinish 的最后一步）。
func brVerifyPass(e *apitest.Env, w *apitest.Worker, c *apitest.Claimed) {
	e.T.Helper()
	verdict := py.NewOD("task_id", c.TaskID, "worker_id", w.WorkerID, "fencing_token", apitest.Num(c.Fencing),
		"passed", true, "detail", py.NewOD("checks", []any{}), "attempts", apitest.Num(0))
	e.OK(e.Call(http.MethodPost, "/internal/verifications", e.Internal(), verdict), 200)
}

// ═════════════════════════════════════════════════════════════
// 可见范围
// ═════════════════════════════════════════════════════════════

// Python：test_br1_runs_tasks_and_trails_are_scoped_to_the_requester
func TestBR1_RunsTasksAndTrailsAreScopedToTheRequester(t *testing.T) {
	e := newBREnv(t)
	aliceRepo := brConnected(e, brAliceCaps, "ohpcd/alice")
	bobRepo := brConnected(e, brBob, "ohpcd/bob")
	mine := brCreate(e, runPush("d-1", nil), runHello, &aliceRepo, "", nil)
	theirs := brCreate(e, runPush("d-2", nil), runHello, &bobRepo, "", nil)
	system := brCreate(e, runPush("d-3", nil), runHello, nil, "", nil) // 建 run 时自动登记的仓库：系统登记，没有申请人
	ghost := pgtest.NewID(t)
	rid := func(run *py.OD) string { return apitest.Str(run, "run_id") }

	// 申请人本人：列表只有自己仓库上的 run（total 也是过滤后的数）
	page := brListing(e, apitest.Plain, "")
	if got := brIDs(t, page); apitest.IntAt(t, page, "total") != 1 || !apitest.Eq(got, brSortedIDs(rid(mine))) {
		t.Fatalf("alice 的 run 列表应只有自己仓库上的那一个：%s", py.Repr(runPick(page, "total", "items")))
	}
	for _, query := range []string{"status=queued", "actor=OCTOCAT", "branch=main", "limit=1"} {
		if got := apitest.IntAt(t, brListing(e, apitest.Plain, query), "total"); got != 1 {
			t.Fatalf("alice 按 %s 筛选应还是 1 条，得到 %d 条", query, got)
		}
	}
	if got := apitest.IntAt(t, brListing(e, apitest.Plain, "repo_id="+bobRepo), "total"); got != 0 {
		t.Fatalf("别人的仓库：alice 的列表应是空的，得到 %d 条", got)
	}
	if got := apitest.IntAt(t, brListing(e, apitest.Plain, "repo_id="+aliceRepo), "total"); got != 1 {
		t.Fatalf("alice 按自己的仓库筛选应是 1 条，得到 %d 条", got)
	}
	e.OK(brGet(e, "/v1/runs/"+rid(mine), apitest.Plain), 200)
	jobs := apitest.OD(t, e.OK(brGet(e, "/v1/runs/"+rid(mine)+"/jobs", apitest.Plain), 200), "作业列表")
	keys := make([]any, 0)
	for _, item := range apitest.List(t, jobs, "items") {
		keys = append(keys, apitest.Str(apitest.OD(t, item, "作业"), "key"))
	}
	apitest.Want(t, "alice 看自己 run 的作业", keys, apitest.JSON(t, `["hello"]`))

	// 别人的仓库、系统登记的仓库、不存在的 run：一律 404；文案与 run 真的不存在时一字不差（只差 run 编号），
	// 不提仓库、不透露 run 是否存在
	for _, id := range []string{rid(theirs), rid(system), ghost} {
		for _, path := range []string{"/v1/runs/" + id, "/v1/runs/" + id + "/jobs"} {
			errPart := e.Fail(brGet(e, path, apitest.Plain), 404, "not_found")
			if strings.HasSuffix(path, "/jobs") {
				continue
			}
			if got := apitest.Str(errPart, "message"); got != "run not found: "+id {
				t.Fatalf("run %s 对 alice 不可见，应按「run 不存在」回答：得到 %q", id, got)
			}
		}
	}

	// 另一个申请人只看自己的；没有申请过任何仓库的人什么也看不到
	apitest.Want(t, "bob 的 run 列表", brIDs(t, brListing(e, brBob, "")), brSortedIDs(rid(theirs)))
	empty := brListing(e, brCarol, "")
	if apitest.IntAt(t, empty, "total") != 0 || len(apitest.List(t, empty, "items")) != 0 {
		t.Fatalf("没申请过仓库的人 run 列表应是空的：%s", py.Repr(empty))
	}
	e.Fail(brGet(e, "/v1/runs/"+rid(mine), brCarol), 404, "not_found")

	// 管理员与服务令牌看全部
	for _, who := range []string{apitest.Admin, ""} {
		page := brListing(e, who, "")
		if got := brIDs(t, page); apitest.IntAt(t, page, "total") != 3 || !apitest.Eq(got, brSortedIDs(rid(mine), rid(theirs), rid(system))) {
			t.Fatalf("%s 的 run 列表应是全部 3 个：%s", brWho(who), py.Repr(runPick(page, "total", "items")))
		}
		e.OK(brGet(e, "/v1/runs/"+rid(system), who), 200)
	}
	e.Fail(brGet(e, "/v1/runs", "unauthenticated"), 401, "auth_required")

	// 任务详情带完整 payload：同一条可见范围
	mineTask, theirsTask := apitest.Str(runJobs(t, mine)[0], "task_id"), apitest.Str(runJobs(t, theirs)[0], "task_id")
	got := apitest.OD(t, e.OK(brGet(e, "/v1/tasks/"+mineTask, apitest.Plain), 200), "任务详情")
	if apitest.Str(apitest.OptOD(got, "payload"), "type") != "ci.actions" || apitest.Str(got, "repo_id") != aliceRepo {
		t.Fatalf("alice 看自己仓库上的任务应带完整 payload 与仓库号：%s", py.Repr(runPick(got, "payload", "repo_id")))
	}
	e.Fail(brGet(e, "/v1/tasks/"+theirsTask, apitest.Plain), 404, "not_found")
	e.Fail(brGet(e, "/v1/tasks/"+apitest.Str(runJobs(t, system)[0], "task_id"), apitest.Plain), 404, "not_found")
	for _, who := range []string{brBob, apitest.Admin, ""} {
		e.OK(brGet(e, "/v1/tasks/"+theirsTask, who), 200)
	}
	// 不带仓库提交的任务：只有管理员与服务令牌看得到
	bare := e.Submit(nil, nil)
	e.Fail(brGet(e, "/v1/tasks/"+bare, apitest.Plain), 404, "not_found")
	e.OK(brGet(e, "/v1/tasks/"+bare, apitest.Admin), 200)
	e.OK(brGet(e, "/v1/tasks/"+bare, ""), 200)

	// 任务轨迹：仍然只认门户 JWT；普通用户只能看自己仓库上任务的
	trail := apitest.OD(t, e.OK(brGet(e, "/v1/audit/tasks/"+mineTask+"/events", apitest.Plain), 200), "任务轨迹")
	if apitest.IntAt(t, trail, "total") < 1 || apitest.Str(apitest.OD(t, apitest.List(t, trail, "items")[0], "轨迹项"), "event_type") != "task.created" {
		t.Fatalf("alice 看自己仓库上任务的轨迹应至少有一条、第一条是 task.created：%s", py.Repr(trail))
	}
	for _, taskID := range []string{theirsTask, bare, pgtest.NewID(t)} {
		e.Fail(brGet(e, "/v1/audit/tasks/"+taskID+"/events", apitest.Plain), 404, "not_found")
	}
	e.OK(brGet(e, "/v1/audit/tasks/"+theirsTask+"/events", brBob), 200)
	e.Fail(brGet(e, "/v1/audit/tasks/"+mineTask+"/events", ""), 401, "auth_invalid_token")
	// 管理员对不存在的任务：空页
	gone := apitest.OD(t, e.OK(brGet(e, "/v1/audit/tasks/"+pgtest.NewID(t)+"/events", apitest.Admin), 200), "任务轨迹")
	apitest.Want(t, "管理员看不存在的任务的轨迹", gone, apitest.JSON(t, `{"items": [], "total": 0, "limit": 200, "offset": 0}`))

	// 仓库行缺失（库里不可能出现——runs.repo_id 有外键——所以直接对服务层验证这条规则）：普通用户 404，
	// 管理员与服务令牌（viewer=None）照常看得到
	viewer := apitest.Plain
	type outcome struct {
		hidden bool // 对普通用户：NotFound
		runID  string
	}
	checks, err := pgtest.Run(e.DB, func(tx pgx.Tx) (outcome, error) {
		var out outcome
		if err := e.Svc.Repos.RequireVisible(e.Ctx, tx, &ghost, &viewer, "x not found"); domainNotFound(err) {
			out.hidden = true
		} else {
			e.T.Errorf("require_visible：仓库行缺失、普通用户应得 404，得到 %v", err)
		}
		if err := e.Svc.Repos.RequireVisible(e.Ctx, tx, &ghost, nil, "x not found"); err != nil {
			return out, fmt.Errorf("require_visible：viewer 为空应放行：%w", err)
		}
		if _, err := ciOf(e).Runs.GetRun(e.Ctx, tx, rid(system), &viewer, nil); !domainNotFound(err) {
			e.T.Errorf("get_run：系统登记的仓库、普通用户应得 404，得到 %v", err)
		}
		run, err := ciOf(e).Runs.GetRun(e.Ctx, tx, rid(system), nil, nil)
		if err != nil {
			return out, err
		}
		out.runID = apitest.Str(run, "run_id")
		return out, nil
	})
	e.DB.Must(err)
	if !checks.hidden || checks.runID != rid(system) {
		t.Fatalf("服务层的可见范围不对：%+v", checks)
	}
}

// domainNotFound：这个错是不是领域错误里的 404 not_found。
func domainNotFound(err error) bool {
	de, ok := domain.AsError(err)
	return ok && de.Code == "not_found" && de.Status == 404
}

// ═════════════════════════════════════════════════════════════
// 取消 / 放行的权限
// ═════════════════════════════════════════════════════════════

// Python：test_br2_cancel_and_approve
func TestBR2_CancelAndApprove(t *testing.T) {
	e := newBREnv(t)
	aliceRepo := brConnected(e, apitest.Plain, "ohpcd/alice")
	bobRepo := brConnected(e, brBob, "ohpcd/bob")
	queued := brCreate(e, runPush("d-1", nil), runHello, &aliceRepo, "", nil)
	waiting := brCreate(e, runPull("d-2", py.NewOD("fork", true)), runBoth, &aliceRepo, "", "fork_pull_request")
	bobs := brCreate(e, runPush("d-3", nil), runHello, &bobRepo, "", nil)
	system := brCreate(e, runPush("d-4", nil), runHello, nil, "", nil)
	if got := apitest.Str(waiting, "status"); got != "action_required" {
		t.Fatalf("fork PR 的 run 应在等放行，得到 %q", got)
	}
	rid := func(run *py.OD) string { return apitest.Str(run, "run_id") }
	post := func(run *py.OD, verb, who string, body *py.OD) apitest.Resp {
		if body == nil {
			return e.Send(http.MethodPost, "/v1/runs/"+rid(run)+"/"+verb, brHeaders(e, who), nil, "")
		}
		return e.Call(http.MethodPost, "/v1/runs/"+rid(run)+"/"+verb, brHeaders(e, who), body)
	}
	detail := func(run *py.OD) *py.OD { return runDetail(e, rid(run), apitest.Admin) }

	// 其他人：404（不可见），run 不动
	for _, c := range []struct {
		who  string
		run  *py.OD
		verb string
	}{
		{brBob, queued, "cancel"},
		{brBob, waiting, "approve"},
		{apitest.Plain, bobs, "cancel"},
		{apitest.Plain, system, "cancel"},
		{apitest.Plain, system, "approve"},
	} {
		e.Fail(post(c.run, c.verb, c.who, nil), 404, "not_found")
	}
	if got := apitest.Str(detail(queued), "status"); got != "queued" {
		t.Fatalf("别人取消之后 run 不该动，得到 %q", got)
	}
	if got := apitest.Str(detail(waiting), "status"); got != "action_required" {
		t.Fatalf("别人放行之后 run 不该动，得到 %q", got)
	}

	// 仓库的申请人本人：可以取消，也可以放行；审计里记的是本人
	approved := apitest.OD(t, e.OK(post(waiting, "approve", apitest.Plain, nil), 200), "放行后的 run")
	if apitest.Str(approved, "status") != "queued" || !py.Truthy(apitest.Val(approved, "started_at")) {
		t.Fatalf("申请人放行后 run 应排队、算作已开始：%s", py.Repr(runPick(approved, "status", "started_at")))
	}
	cancelled := apitest.OD(t, e.OK(post(queued, "cancel", apitest.Plain, py.NewOD("reason", "stale branch")), 200), "取消后的 run")
	if apitest.Str(cancelled, "status") != "completed" || apitest.Str(cancelled, "conclusion") != "cancelled" {
		t.Fatalf("申请人取消后 run 应以 cancelled 收尾：%s", py.Repr(runPick(cancelled, "status", "conclusion")))
	}
	var cancelledRows []any
	for _, row := range e.Values("SELECT event_type, actor, payload::text FROM audit_events WHERE chain_id = $1 AND event_type IN "+
		"('run.approved', 'run.cancelled') ORDER BY seq", "run:"+rid(queued)) {
		cancelledRows = append(cancelledRows, py.NewOD("event_type", row[0], "actor", row[1], "payload", runPayload(e, row[2])))
	}
	apitest.Want(t, "申请人取消的审计", cancelledRows, []any{py.NewOD("event_type", "run.cancelled", "actor", apitest.Plain,
		"payload", py.NewOD("reason", "stale branch"))})
	raWantRows(t, "申请人放行的审计",
		e.Values("SELECT event_type, actor FROM audit_events WHERE chain_id = $1 AND event_type = 'run.approved'", "run:"+rid(waiting)),
		[][]any{{"run.approved", apitest.Plain}})

	// 申请人对自己可见、但状态不对的 run：仍是 409（不是 404——看得到才谈得上状态）
	e.Fail(post(queued, "approve", apitest.Plain, nil), 409, "run_not_awaiting_approval")

	// 管理员与服务令牌不受限
	e.OK(post(bobs, "cancel", apitest.Admin, nil), 200)
	e.OK(post(system, "cancel", "", nil), 200)
	if got := apitest.Str(detail(bobs), "conclusion"); got != "cancelled" {
		t.Fatalf("管理员取消 bob 的 run 后结论应是 cancelled，得到 %q", got)
	}

	// 不存在的 run：404
	ghost := pgtest.NewID(t)
	for _, who := range []string{apitest.Plain, apitest.Admin, ""} {
		e.Fail(e.Send(http.MethodPost, "/v1/runs/"+ghost+"/cancel", brHeaders(e, who), nil, ""), 404, "not_found")
	}
	e.Fail(e.Send(http.MethodPost, "/v1/runs/"+ghost+"/approve", brHeaders(e, ""), nil, ""), 404, "not_found")
	e.Fail(e.Send(http.MethodPost, "/v1/runs/not-a-uuid/cancel", brHeaders(e, ""), nil, ""), 404, "not_found")
}

// ═════════════════════════════════════════════════════════════
// run 的字段与筛选
// ═════════════════════════════════════════════════════════════

// Python：test_br3_new_fields_and_filters
func TestBR3_NewFieldsAndFilters(t *testing.T) {
	e := newBREnv(t)
	w := brWorker(e, "w-br-3", 1)
	repo := brConnected(e, apitest.Plain, "ohpcd/filters")
	main := brCreate(e, runPush("d-main", nil), runHello, &repo, "", nil) // push 到 main，触发人 octocat
	tag := brCreate(e, runPush("d-tag", py.NewOD("ref", "refs/tags/v1.2")), runHello, &repo, "", nil)
	pr := brCreate(e, runPull("d-pr", py.NewOD("actor", "NewBie", "pull_number", apitest.Num(42))), runBoth, &repo, "", nil)
	nightly := brCreate(e, runPush("d-nightly", py.NewOD("actor", brCarol)), runHello, &repo, ".github/workflows/nightly.yml", nil)
	dispatch := brCreate(e, py.NewOD("delivery_id", "d-dispatch", "name", "workflow_dispatch", "ref", "main",
		"head_sha", runSHA, "actor", apitest.Plain), brDispatch, &repo, "", nil)
	matrix := brCreate(e, runPush("d-matrix", nil), brMatrix, &repo, ".github/workflows/matrix.yml", nil)
	rid := func(run *py.OD) string { return apitest.Str(run, "run_id") }

	// 详情里的四个新字段
	header := func(run *py.OD) *py.OD { return runPick(run, "actor", "ref_name", "ref_type", "pull_number") }
	apitest.Want(t, "push 到 main 的 run", header(runDetail(e, rid(main), apitest.Admin)),
		apitest.JSON(t, `{"actor": "octocat", "ref_name": "main", "ref_type": "branch", "pull_number": null}`))
	apitest.Want(t, "标签上的 run", header(runDetail(e, rid(tag), apitest.Admin)),
		apitest.JSON(t, `{"actor": "octocat", "ref_name": "v1.2", "ref_type": "tag", "pull_number": null}`))
	apitest.Want(t, "PR 的 run", header(runDetail(e, rid(pr), apitest.Admin)),
		apitest.JSON(t, `{"actor": "NewBie", "ref_name": "feat/x", "ref_type": "branch", "pull_number": 42}`))
	apitest.Want(t, "手动触发的 run", header(runDetail(e, rid(dispatch), apitest.Admin)),
		apitest.JSON(t, `{"actor": "alice", "ref_name": "main", "ref_type": "branch", "pull_number": null}`))

	// 列表项带同样的四个字段
	page := brListing(e, apitest.Plain, "")
	byID := map[string]*py.OD{}
	for _, item := range apitest.List(t, page, "items") {
		run := apitest.OD(t, item, "列表项")
		byID[rid(run)] = run
	}
	if apitest.IntAt(t, page, "total") != 6 {
		t.Fatalf("alice 的 run 列表应有 6 条，得到 %d 条", apitest.IntAt(t, page, "total"))
	}
	apitest.Want(t, "列表里的 push", header(byID[rid(main)]),
		apitest.JSON(t, `{"actor": "octocat", "ref_name": "main", "ref_type": "branch", "pull_number": null}`))
	apitest.Want(t, "列表里的标签", header(byID[rid(tag)]),
		apitest.JSON(t, `{"actor": "octocat", "ref_name": "v1.2", "ref_type": "tag", "pull_number": null}`))
	apitest.Want(t, "列表里的 PR", header(byID[rid(pr)]),
		apitest.JSON(t, `{"actor": "NewBie", "ref_name": "feat/x", "ref_type": "branch", "pull_number": 42}`))
	apitest.Want(t, "列表项的 jobs", apitest.Val(byID[rid(main)], "jobs"), apitest.JSON(t, `{"total": 1, "completed": 0}`))

	// 作业的矩阵取值
	var jobMatrix []any
	for _, job := range runJobs(t, runDetail(e, rid(matrix), apitest.Admin)) {
		jobMatrix = append(jobMatrix, []any{apitest.Val(job, "name"), apitest.Val(job, "matrix")})
	}
	apitest.Want(t, "矩阵作业", jobMatrix, apitest.JSON(t, `[
		["build (ubuntu-latest, 18)", {"os": "ubuntu-latest", "node": 18}],
		["build (ubuntu-latest, 20)", {"os": "ubuntu-latest", "node": 20}],
		["build (macos-latest, 18)", {"os": "macos-latest", "node": 18}],
		["build (macos-latest, 20)", {"os": "macos-latest", "node": 20}]]`))
	if got := apitest.Val(runJobs(t, runDetail(e, rid(main), apitest.Admin))[0], "matrix"); got != nil {
		t.Fatalf("非矩阵作业的 matrix 应为 null，得到 %s", py.Repr(got))
	}

	matched := func(query url.Values) []any {
		return brIDs(t, brListing(e, apitest.Plain, query.Encode()))
	}
	none := brSortedIDs()
	// workflow_path：精确匹配（手动触发的 run 也走 ci.yml）
	apitest.Want(t, "workflow_path=ci.yml", matched(url.Values{"workflow_path": {brDefaultPath}}),
		brSortedIDs(rid(main), rid(tag), rid(pr), rid(dispatch)))
	apitest.Want(t, "workflow_path=nightly.yml", matched(url.Values{"workflow_path": {".github/workflows/nightly.yml"}}),
		brSortedIDs(rid(nightly)))
	apitest.Want(t, "workflow_path=nope.yml", matched(url.Values{"workflow_path": {".github/workflows/nope.yml"}}), none)
	// branch：短名或完整 ref 都能匹配（标签同理）；PR 是源分支名。推送事件的 head_ref 是完整 ref（refs/heads/main），
	// 手动触发只给了短名 main
	apitest.Want(t, "branch=main", matched(url.Values{"branch": {"main"}}),
		brSortedIDs(rid(main), rid(nightly), rid(matrix), rid(dispatch)))
	apitest.Want(t, "branch=refs/heads/main", matched(url.Values{"branch": {"refs/heads/main"}}),
		brSortedIDs(rid(main), rid(nightly), rid(matrix)))
	apitest.Want(t, "branch=refs/tags/v1.2", matched(url.Values{"branch": {"refs/tags/v1.2"}}), brSortedIDs(rid(tag)))
	apitest.Want(t, "branch=v1.2", matched(url.Values{"branch": {"v1.2"}}), brSortedIDs(rid(tag)))
	apitest.Want(t, "branch=feat/x", matched(url.Values{"branch": {"feat/x"}}), brSortedIDs(rid(pr)))
	apitest.Want(t, "branch=dev", matched(url.Values{"branch": {"dev"}}), none)
	// actor：不分大小写
	apitest.Want(t, "actor=octocat", matched(url.Values{"actor": {"octocat"}}), brSortedIDs(rid(main), rid(tag), rid(matrix)))
	apitest.Want(t, "actor=  OCTOCAT ", matched(url.Values{"actor": {"  OCTOCAT "}}), brSortedIDs(rid(main), rid(tag), rid(matrix)))
	apitest.Want(t, "actor=newbie", matched(url.Values{"actor": {"newbie"}}), brSortedIDs(rid(pr)))
	apitest.Want(t, "actor=nobody", matched(url.Values{"actor": {"nobody"}}), none)
	// 组合条件
	apitest.Want(t, "actor=octocat + branch=v1.2", matched(url.Values{"actor": {"octocat"}, "branch": {"v1.2"}}), brSortedIDs(rid(tag)))
	apitest.Want(t, "branch=main + workflow_path=nightly.yml",
		matched(url.Values{"branch": {"main"}, "workflow_path": {".github/workflows/nightly.yml"}}), brSortedIDs(rid(nightly)))

	// in_progress：有作业的任务正在工位上执行的 run。此时还没有 → 0 条
	apitest.Want(t, "此刻 in_progress", matched(url.Values{"status": {"in_progress"}}), none)
	c := accClaimTask(t, w, apitest.Str(runJobs(t, main)[0], "task_id")) // 先建的任务先被领
	w.Start(c)
	running := brListing(e, apitest.Plain, "status=in_progress")
	if apitest.IntAt(t, running, "total") != 1 || !apitest.Eq(brIDs(t, running), brSortedIDs(rid(main))) ||
		apitest.Str(apitest.OD(t, apitest.List(t, running, "items")[0], "列表项"), "status") != "in_progress" {
		t.Fatalf("工位接手后应只有 main 这一个 run 在进行：%s", py.Repr(running))
	}
	// 排队中与运行中互不重叠（同 GitHub）：正在跑的那个不在「排队中」里，还没开始的还在
	if got := matched(url.Values{"status": {"queued"}}); slices.Contains(got, any(rid(main))) {
		t.Fatalf("正在跑的 main 不该在 queued 里：%v", got)
	}
	if got := matched(url.Values{"status": {"queued"}}); !slices.Contains(got, any(rid(tag))) {
		t.Fatalf("还没开始的 tag 应在 queued 里：%v", got)
	}
	runFinishStarted(e, w, c)
	apitest.Want(t, "跑完后 in_progress", matched(url.Values{"status": {"in_progress"}}), none)
	if got := matched(url.Values{"status": {"completed"}}); !slices.Contains(got, any(rid(main))) {
		t.Fatalf("跑完后 main 应在 completed 里：%v", got)
	}
	apitest.Want(t, "completed + success", matched(url.Values{"status": {"completed"}, "conclusion": {"success"}}), brSortedIDs(rid(main)))

	// 不合法的参数 → 422
	for _, query := range []url.Values{
		{"status": {"running"}}, {"status": {"in-progress"}}, {"conclusion": {"oops"}},
		{"workflow_path": {strings.Repeat("x", 201)}}, {"branch": {strings.Repeat("x", 401)}}, {"actor": {strings.Repeat("x", 201)}},
	} {
		e.Fail(brGet(e, "/v1/runs?"+query.Encode(), apitest.Admin), 422, "validation_error")
	}
	// 可见范围与筛选叠加：别人仓库上的 run 即使符合筛选条件也不出现
	other := brConnected(e, brBob, "ohpcd/bob-filters")
	brCreate(e, runPush("d-bob", nil), runHello, &other, "", nil)
	for _, c := range []struct {
		who  string
		want int
	}{
		{apitest.Plain, 3}, {brBob, 1}, {apitest.Admin, 4},
	} {
		if got := apitest.IntAt(t, brListing(e, c.who, "actor=octocat"), "total"); got != c.want {
			t.Fatalf("%s 按 actor=octocat 筛选应得 %d 条，得到 %d 条", brWho(c.who), c.want, got)
		}
	}
}

// ═════════════════════════════════════════════════════════════
// 作业日志：上传
// ═════════════════════════════════════════════════════════════

// Python：test_br4_job_log_upload
func TestBR4_JobLogUpload(t *testing.T) {
	e := newBREnv(t)
	w := brWorker(e, "w-br-4", 1)
	run := brCreate(e, runPush("d-1", nil), runHello, nil, "", nil)
	taskID := apitest.Str(runJobs(t, run)[0], "task_id")
	path := "/v1/runners/tasks/" + taskID + "/logs"

	// 鉴权与前置检查同产物上传：工位令牌 + fencing 头
	e.Fail(e.Send(http.MethodPut, path, nil, brLog, ""), 401, "auth_required")
	e.Fail(e.Send(http.MethodPut, path, w.Headers(), brLog, ""), 422, "validation_error")
	c := accClaimTask(t, w, taskID)
	w.Start(c)

	// 成功：返回字节数与摘要；落在 <产物目录>/<task_id 前 2 位>/<task_id>/job.log
	digest := brSHA256(brLog)
	ok := apitest.OD(t, e.OK(brPutLog(e, w, taskID, c.Fencing, brLog, map[string]string{
		"content-type": "application/x-ndjson", "x-ohpcd-sha256": digest}), 200), "上传日志的应答")
	apitest.Want(t, "上传日志的应答", ok, apitest.JSON(t, fmt.Sprintf(`{"bytes": %d, "sha256": %q}`, len(brLog), digest)))
	if got := brReadFile(t, brLogPath(e, taskID)); string(got) != string(brLog) {
		t.Fatalf("日志落盘的内容不对：%q", got)
	}
	// 进度里记着日志的位置、字节数与摘要
	apitest.Want(t, "上传日志后的进度", apitest.OptOD(e.TaskDetail(taskID, apitest.Admin), "progress"), apitest.JSON(t, fmt.Sprintf(
		`{"log": %q, "bytes": %d, "sha256": %q}`, taskID[:2]+"/"+taskID+"/job.log", len(brLog), digest)))

	// 重复上传：覆盖同一个文件
	shorter := []byte(`{"step": 1, "state": "success"}` + "\n")
	e.OK(brPutLog(e, w, taskID, c.Fencing, shorter, nil), 200)
	if got := brReadFile(t, brLogPath(e, taskID)); string(got) != string(shorter) {
		t.Fatalf("重复上传应覆盖同一个文件：%q", got)
	}

	// 摘要不符 → 422，已有的日志不动
	e.Fail(brPutLog(e, w, taskID, c.Fencing, []byte("replaced?"), map[string]string{"x-ohpcd-sha256": strings.Repeat("0", 64)}),
		422, "log_sha256_mismatch")
	e.Fail(brPutLog(e, w, taskID, c.Fencing, []byte("x"), map[string]string{"x-ohpcd-sha256": "not-hex"}), 422, "log_invalid_sha256")
	if got := brReadFile(t, brLogPath(e, taskID)); string(got) != string(shorter) {
		t.Fatalf("被拒的上传不该动已有的日志：%q", got)
	}

	// 空请求体 → 422
	e.Fail(brPutLog(e, w, taskID, c.Fencing, []byte{}, nil), 422, "log_empty")
	// 声明的字节数没有传完（连接中途断开）：半截日志不落盘
	e.Fail(brPutLog(e, w, taskID, c.Fencing, []byte("cut"), map[string]string{"content-length": "500"}), 400, "log_incomplete")
	if got := brReadFile(t, brLogPath(e, taskID)); string(got) != string(shorter) {
		t.Fatalf("没传完的日志不该落盘：%q", got)
	}

	// Content-Length 已超过上限（缺省 16 MiB）→ 413，不读请求体
	over := &brChunks{chunks: [][]byte{[]byte(strings.Repeat("x", 1024))}}
	declared := map[string]string{"content-length": fmt.Sprint(storage.DefaultJobLogMaxBytes + 1)}
	e.Fail(brSendChunks(e, path, brWith(w.FencedHeaders(c.Fencing), declared), over), 413, "log_too_large")
	if over.seen != 0 {
		t.Fatalf("声明的大小已超限：请求体一个字节都不读，却读了 %d 块", over.seen)
	}

	// 没有 Content-Length：边读边计数，超过上限就停止读取（这里把上限调小到 1 KiB）
	limit := e.Svc.Settings.JobLogMaxBytes
	e.Svc.Settings.JobLogMaxBytes = 1024
	body := &brChunks{chunks: [][]byte{
		[]byte(strings.Repeat("x", 400)), []byte(strings.Repeat("x", 400)),
		[]byte(strings.Repeat("x", 400)), []byte(strings.Repeat("x", 400))}}
	e.Fail(brSendChunks(e, path, w.FencedHeaders(c.Fencing), body), 413, "log_too_large")
	e.Svc.Settings.JobLogMaxBytes = limit
	if body.seen != 3 {
		t.Fatalf("第三块让它超过上限：读到就停，第四块不再读；读了 %d 块", body.seen)
	}
	if got := brReadFile(t, brLogPath(e, taskID)); string(got) != string(shorter) {
		t.Fatalf("被拒的上传不动已有的日志：%q", got)
	}
	if tmp := slices.DeleteFunc(brFilesUnder(t, e.Svc.ArtifactDir), func(p string) bool { return !strings.HasSuffix(p, ".tmp") }); len(tmp) != 0 {
		t.Fatalf("被拒的上传不该留临时文件：%v", tmp)
	}

	// 存储故障 → 503 storage_error（产物目录指向一个建不了目录的位置）
	blocker := filepath.Join(e.Svc.ArtifactDir, "not-a-directory")
	if err := os.WriteFile(blocker, []byte("file, not a directory"), 0o666); err != nil {
		t.Fatalf("%v", err)
	}
	root := e.Svc.ArtifactDir
	e.Svc.ArtifactDir = filepath.Join(blocker, "artifacts")
	e.Fail(brPutLog(e, w, taskID, c.Fencing, brLog, nil), 503, "storage_error")
	e.Svc.ArtifactDir = root

	// 结果文件照常上传、验收照常通过：日志与产物各占一个文件位，互不影响
	doc := py.NewOD("conclusion", "success", "steps", []any{py.NewOD("name", "run", "conclusion", "success")})
	docText, err := py.Dumps(doc)
	if err != nil {
		t.Fatalf("%v", err)
	}
	ref := w.Upload(c, []byte(docText))
	if got := brReadFile(t, filepath.Join(root, filepath.FromSlash(ref))); string(got) != docText {
		t.Fatalf("产物文件的内容不对：%q", got)
	}
	if got := brReadFile(t, brLogPath(e, taskID)); string(got) != string(shorter) {
		t.Fatalf("传产物不该动日志：%q", got)
	}
	apitest.Want(t, "报结果的应答", w.Result(c, py.NewOD("success", true, "conclusion", "success", "result", doc), ref, nil),
		apitest.JSON(t, `{"status": "verifying"}`))
	// /result 之后租约不再属于工位：日志必须在它之前传完 → 409
	e.Fail(brPutLog(e, w, taskID, c.Fencing, brLog, nil), 409, "fencing_conflict")
	brVerifyPass(e, w, c)
	run = runDetail(e, apitest.Str(run, "run_id"), apitest.Admin)
	if apitest.Str(run, "status") != "completed" || apitest.Str(run, "conclusion") != "success" {
		t.Fatalf("验收通过后 run 应 completed / success：%s", py.Repr(runPick(run, "status", "conclusion")))
	}
}

// ═════════════════════════════════════════════════════════════
// 作业日志：读取
// ═════════════════════════════════════════════════════════════

// Python：test_br5_job_log_read
func TestBR5_JobLogRead(t *testing.T) {
	e := newBREnv(t)
	w := brWorker(e, "w-br-5", 2)
	repo := brConnected(e, apitest.Plain, "ohpcd/logs")
	run := brCreate(e, runPush("d-1", nil), runParallel, &repo, "", nil)
	jobA, jobB := runJobs(t, run)[0], runJobs(t, run)[1]
	other := brCreate(e, runPush("d-2", nil), runHello, &repo, "", nil)
	waiting := brCreate(e, runPull("d-3", py.NewOD("fork", true)), runBoth, &repo, "", "fork_pull_request")
	c := accClaimTask(t, w, apitest.Str(jobA, "task_id"))
	w.Start(c)
	log := brNDJSON(t,
		`{"type": "output", "stream": "stdout", "text": "hello\n"}`,
		`{"type": "trailer", "bytes": 4096, "truncated": true}`,
	)
	e.OK(brPutLog(e, w, c.TaskID, c.Fencing, log, nil), 200)
	rid := apitest.Str(run, "run_id")
	jobLog := func(runID, jobID string) string { return "/v1/runs/" + runID + "/jobs/" + jobID + "/log" }
	urlA, urlB := jobLog(rid, apitest.Str(jobA, "job_id")), jobLog(rid, apitest.Str(jobB, "job_id"))

	// 有日志：原样返回文件字节
	r := brGet(e, urlA, apitest.Plain)
	if r.Status != 200 || r.Text != string(log) {
		t.Fatalf("读日志：状态 %d，正文 %q；要 200 与文件字节相同", r.Status, r.Text)
	}
	for header, want := range map[string]string{
		"content-type":          "application/x-ndjson",
		"x-ohpcd-log-bytes":     fmt.Sprint(len(log)),
		"x-ohpcd-log-truncated": "1", // 最后一行的 truncated 字段是 true
		"content-length":        fmt.Sprint(len(log)),
	} {
		if got := r.Header.Get(header); got != want {
			t.Errorf("读日志的 %s 是 %q，应为 %q", header, got, want)
		}
	}
	// 管理员不受限；服务令牌也能读
	for _, who := range []string{apitest.Admin, ""} {
		if r := brGet(e, urlA, who); r.Status != 200 || r.Text != string(log) {
			t.Fatalf("%s 读日志：状态 %d，正文 %q；要 200 与文件字节相同", brWho(who), r.Status, r.Text)
		}
	}
	// 越权：别人 404（不可见），与 run 不存在同一回答；未登录 401
	e.Fail(brGet(e, urlA, brBob), 404, "not_found")
	e.Fail(brGet(e, urlA, brCarol), 404, "not_found")
	e.Fail(brGet(e, urlA, "unauthenticated"), 401, "auth_required")

	// 作业已排进任务、但还没有日志 → 404 log_not_found
	e.Fail(brGet(e, urlB, apitest.Plain), 404, "log_not_found")
	// 作业不属于这个 run / 作业还没有任务（等放行）/ run 或 job 不存在 → 404 not_found
	e.Fail(brGet(e, jobLog(apitest.Str(other, "run_id"), apitest.Str(jobA, "job_id")), apitest.Plain), 404, "not_found")
	e.Fail(brGet(e, jobLog(apitest.Str(waiting, "run_id"), apitest.Str(runJobs(t, waiting)[0], "job_id")), apitest.Admin), 404, "not_found")
	e.Fail(brGet(e, jobLog(pgtest.NewID(t), apitest.Str(jobA, "job_id")), apitest.Admin), 404, "not_found")
	e.Fail(brGet(e, jobLog(rid, pgtest.NewID(t)), apitest.Admin), 404, "not_found")
	e.Fail(brGet(e, jobLog("not-a-uuid", apitest.Str(jobA, "job_id")), apitest.Admin), 404, "not_found")

	// 重新上传后读到的是最新的一份；截断标记随文件内容变
	plain := brNDJSON(t, `{"type": "output", "stream": "stdout", "text": "again\n"}`)
	e.OK(brPutLog(e, w, c.TaskID, c.Fencing, plain, nil), 200)
	r = brGet(e, urlA, apitest.Plain)
	if r.Text != string(plain) || r.Header.Get("x-ohpcd-log-truncated") != "0" {
		t.Fatalf("重新上传后应读到最新的一份、截断标记为 0：状态 %d、标记 %q", r.Status, r.Header.Get("x-ohpcd-log-truncated"))
	}

	// 大文件（约 3 MiB、3000 行）：不带分段参数时只返回最后一段——最多 2000 行、1 MiB（按完整的行截，先到为准），
	// 应答头说明还有没返回的内容；整份要分段取，不一次返回整份（部署环境的出站带宽只有 1 Mbps）。
	bigLine := `{"type": "output", "text": "` + strings.Repeat("x", 1000) + `"}` + "\n"
	big := []byte(strings.Repeat(bigLine, 3000)) // 约 3 MiB
	if !(len(big) > 2*1024*1024 && len(big) < storage.DefaultJobLogMaxBytes) {
		t.Fatalf("大文件的样本大小不对：%d 字节", len(big))
	}
	e.OK(brPutLog(e, w, c.TaskID, c.Fencing, big, nil), 200)
	lines := strings.Split(strings.TrimSuffix(string(big), "\n"), "\n")
	r = brGet(e, urlA, apitest.Plain)
	returned, err := strconv.Atoi(r.Header.Get("x-ohpcd-log-returned"))
	if r.Status != 200 || err != nil || returned <= 0 || returned >= ciapi.JobLogDefaultLines {
		t.Fatalf("读大日志不带分段参数：状态 %d，返回行数 %q；应是一段（不到 %d 行）", r.Status, r.Header.Get("x-ohpcd-log-returned"), ciapi.JobLogDefaultLines)
	}
	if want := strings.Join(lines[len(lines)-returned:], "\n") + "\n"; r.Text != want {
		t.Fatalf("不带分段参数应返回日志的最后一段（按完整的行）：正文 %d 字节", len(r.Text))
	}
	if len(r.Text) > ciapi.JobLogDefaultBytes || len(r.Text)+len(lines[len(lines)-returned-1])+1 <= ciapi.JobLogDefaultBytes {
		t.Fatalf("不带分段参数的字节数 %d 应不超过 %d，且再多一行就超过", len(r.Text), ciapi.JobLogDefaultBytes)
	}
	if h := r.Header; h.Get("x-ohpcd-log-more") != "1" || h.Get("x-ohpcd-log-offset") != fmt.Sprint(len(lines)-returned) ||
		h.Get("x-ohpcd-log-total-lines") != fmt.Sprint(len(lines)) || h.Get("x-ohpcd-log-returned") != fmt.Sprint(returned) ||
		h.Get("x-ohpcd-log-bytes") != fmt.Sprint(len(big)) || h.Get("content-length") != fmt.Sprint(len(r.Text)) {
		t.Fatalf("读大日志的分段信息不对：offset=%q returned=%q total=%q more=%q bytes=%q content-length=%q",
			h.Get("x-ohpcd-log-offset"), h.Get("x-ohpcd-log-returned"), h.Get("x-ohpcd-log-total-lines"),
			h.Get("x-ohpcd-log-more"), h.Get("x-ohpcd-log-bytes"), h.Get("content-length"))
	}
	// 分段取：两段拼回来就是整份。「还有没返回的内容」对两段都为 1——第一段后面还有，第二段前面还有；
	// tail 的行数没超过上限（5000）时一次取全，这时才是 0
	first := brGet(e, urlA+"?offset=0&limit=2000", apitest.Plain)
	second := brGet(e, urlA+"?offset=2000&limit=2000", apitest.Plain)
	if first.Status != 200 || second.Status != 200 || first.Text+second.Text != string(big) ||
		first.Header.Get("x-ohpcd-log-more") != "1" || second.Header.Get("x-ohpcd-log-more") != "1" ||
		first.Header.Get("x-ohpcd-log-offset") != "0" || second.Header.Get("x-ohpcd-log-offset") != "2000" {
		t.Fatalf("分段取大日志：状态 %d / %d，正文 %d + %d 字节，应为 %d 字节；more=%q / %q，offset=%q / %q",
			first.Status, second.Status, len(first.Text), len(second.Text), len(big),
			first.Header.Get("x-ohpcd-log-more"), second.Header.Get("x-ohpcd-log-more"),
			first.Header.Get("x-ohpcd-log-offset"), second.Header.Get("x-ohpcd-log-offset"))
	}
	if r = brGet(e, urlA+"?tail=3000", apitest.Plain); r.Status != 200 || r.Text != string(big) || r.Header.Get("x-ohpcd-log-more") != "0" {
		t.Fatalf("tail=3000 应一次取全 %d 字节：状态 %d，正文 %d 字节", len(big), r.Status, len(r.Text))
	}
}

// ═════════════════════════════════════════════════════════════
// 同一条可见范围：任务列表、任务链校验、仓库登记接口
// ═════════════════════════════════════════════════════════════

// Python：test_br7_task_list_is_scoped_to_the_requester
func TestBR7_TaskListIsScopedToTheRequester(t *testing.T) {
	e := newBREnv(t)
	aliceRepo := brConnected(e, brAliceCaps, "ohpcd/alice") // 申请时写的是 Alice：不分大小写
	bobRepo := brConnected(e, brBob, "ohpcd/bob")
	mine := brCreate(e, runPush("d-1", nil), runParallel, &aliceRepo, "", nil) // 两个作业 → 两个任务
	theirs := brCreate(e, runPush("d-2", nil), runHello, &bobRepo, "", nil)
	system := brCreate(e, runPush("d-3", nil), runHello, nil, "", nil) // 建 run 时自动登记的仓库：系统登记，没有申请人
	mineA, mineB := apitest.Str(runJobs(t, mine)[0], "task_id"), apitest.Str(runJobs(t, mine)[1], "task_id")
	theirsTask, systemTask := apitest.Str(runJobs(t, theirs)[0], "task_id"), apitest.Str(runJobs(t, system)[0], "task_id")
	bare := e.Submit(nil, nil) // 不带仓库提交的任务
	bothMine := brSortedIDs(mineA, mineB)
	every := brSortedIDs(mineA, mineB, theirsTask, systemTask, bare)
	tasks := func(who, query string) *py.OD {
		return apitest.OD(t, e.OK(brGet(e, "/v1/tasks"+brQuery(query), who), 200), "任务列表")
	}

	// 申请人本人：列表只有自己仓库上的任务，total 也是过滤后的数；列表项不带 payload
	page := tasks(apitest.Plain, "")
	if got := brTaskIDs(t, page); apitest.IntAt(t, page, "total") != 2 || !apitest.Eq(got, bothMine) {
		t.Fatalf("alice 的任务列表应只有自己仓库上的两个：%s", py.Repr(runPick(page, "total", "items")))
	}
	if apitest.IntAt(t, page, "limit") != 50 || apitest.IntAt(t, page, "offset") != 0 {
		t.Fatalf("任务列表缺省应是 limit=50、offset=0：%s", py.Repr(runPick(page, "limit", "offset")))
	}
	var repoIDs []any
	for _, item := range raItems(t, page) {
		repoIDs = append(repoIDs, apitest.Str(item, "repo_id"))
		if _, has := item.Get("payload"); has {
			t.Fatalf("任务列表项不该带 payload：%s", py.Repr(runPick(item, "task_id", "payload")))
		}
	}
	apitest.Want(t, "alice 的任务所在的仓库", repoIDs, apitest.JSON(t, fmt.Sprintf(`[%q, %q]`, aliceRepo, aliceRepo)))
	// 筛选是在可见范围之内再筛：怎么筛都不会冒出别人的任务
	for _, query := range []string{"status=queued", "q=ci.actions", "tenant_id=" + apitest.DefaultTenant} {
		if got := brTaskIDs(t, tasks(apitest.Plain, query)); apitest.IntAt(t, tasks(apitest.Plain, query), "total") != 2 || !apitest.Eq(got, bothMine) {
			t.Fatalf("alice 按 %s 筛选应还是自己的两个任务：%v", query, got)
		}
	}
	first, second := tasks(apitest.Plain, "limit=1"), tasks(apitest.Plain, "limit=1&offset=1")
	if apitest.IntAt(t, first, "total") != 2 || apitest.IntAt(t, second, "total") != 2 ||
		!apitest.Eq(brSortedIDs(apitest.Str(raItems(t, first)[0], "task_id"), apitest.Str(raItems(t, second)[0], "task_id")),
			bothMine) {
		t.Fatalf("limit=1 的两页合起来应是 alice 的两个任务：%s / %s", py.Repr(first), py.Repr(second))
	}
	if got := apitest.Str(raItems(t, tasks(apitest.Plain, "q="+bothMine[0].(string)[:8]))[0], "task_id"); got != bothMine[0] {
		t.Fatalf("按编号搜自己的任务：得到 %q，应为 %v", got, bothMine[0])
	}
	if got := apitest.IntAt(t, tasks(apitest.Plain, "q="+theirsTask[:8]), "total"); got != 0 {
		t.Fatalf("按编号搜别人的任务：搜不到，得到 %d 条", got)
	}
	if got := apitest.IntAt(t, tasks(apitest.Plain, "q="+bare[:8]), "total"); got != 0 {
		t.Fatalf("按编号搜不带仓库的任务：搜不到，得到 %d 条", got)
	}
	for _, query := range []string{"status=completed", "tenant_id=" + pgtest.NewID(t), "worker_id=" + pgtest.NewID(t)} {
		if got := apitest.IntAt(t, tasks(apitest.Plain, query), "total"); got != 0 {
			t.Fatalf("alice 按 %s 筛选应是 0 条，得到 %d 条", query, got)
		}
	}

	// 别的申请人只看自己的；没申请过仓库的人什么也看不到
	apitest.Want(t, "bob 的任务列表", brTaskIDs(t, tasks(brBob, "")), brSortedIDs(theirsTask))
	apitest.Want(t, "carol 的任务列表", tasks(brCarol, ""), apitest.JSON(t, `{"items": [], "total": 0, "limit": 50, "offset": 0}`))

	// 管理员与服务令牌看全部，包括不带仓库的那个任务
	for _, who := range []string{apitest.Admin, ""} {
		if got := brTaskIDs(t, tasks(who, "")); apitest.IntAt(t, tasks(who, ""), "total") != 5 || !apitest.Eq(got, every) {
			t.Fatalf("%s 的任务列表应是全部 5 个：%v", brWho(who), got)
		}
	}
	apitest.Want(t, "管理员按 status=queued", brTaskIDs(t, tasks(apitest.Admin, "status=queued")), every)
	apitest.Want(t, "服务令牌按编号搜不带仓库的任务", brTaskIDs(t, tasks("", "q="+bare[:8])), brSortedIDs(bare))
	e.Fail(brGet(e, "/v1/tasks", "unauthenticated"), 401, "auth_required")
	// 可见范围之外，参数校验照旧
	e.Fail(brGet(e, "/v1/tasks?limit=201", apitest.Plain), 422, "validation_error")
}

// Python：test_br7_chain_verify_is_scoped_to_the_requester
func TestBR7_ChainVerifyIsScopedToTheRequester(t *testing.T) {
	e := newBREnv(t)
	aliceRepo := brConnected(e, apitest.Plain, "ohpcd/alice")
	bobRepo := brConnected(e, brBob, "ohpcd/bob")
	mine := apitest.Str(runJobs(t, brCreate(e, runPush("d-1", nil), runHello, &aliceRepo, "", nil))[0], "task_id")
	theirs := apitest.Str(runJobs(t, brCreate(e, runPush("d-2", nil), runHello, &bobRepo, "", nil))[0], "task_id")
	system := apitest.Str(runJobs(t, brCreate(e, runPush("d-3", nil), runHello, nil, "", nil))[0], "task_id")
	bare := e.Submit(nil, nil)
	get := func(taskID, who string) apitest.Resp {
		return brGet(e, "/v1/audit/tasks/"+taskID+"/verify", who)
	}

	// 自己仓库上的任务：校验结果照常返回，与管理员看到的相同
	data := apitest.OD(t, e.OK(get(mine, apitest.Plain), 200), "链校验")
	if apitest.Val(data, "ok") != true || apitest.Str(data, "chain_id") != mine || apitest.IntAt(t, data, "checked") < 1 ||
		apitest.Val(data, "broken_at_seq") != nil || apitest.Val(data, "broken_reason") != nil {
		t.Fatalf("alice 校验自己仓库上任务的链：%s", py.Repr(data))
	}
	apitest.Want(t, "与管理员看到的一致", data, apitest.OD(t, e.OK(get(mine, apitest.Admin), 200), "链校验"))

	// 别人的仓库、系统登记的仓库、不带仓库的任务、不存在的任务：都是 404，文案与任务真的不存在时一字不差（只差任务编号）
	for _, taskID := range []string{theirs, system, bare, pgtest.NewID(t)} {
		errPart := e.Fail(get(taskID, apitest.Plain), 404, "not_found")
		if got := apitest.Str(errPart, "message"); got != "task not found: "+taskID {
			t.Fatalf("不可见任务的链校验应按「任务不存在」回答：得到 %q", got)
		}
	}
	e.Fail(get("not-a-uuid", apitest.Plain), 404, "not_found")

	// 另一个申请人：自己的可以，alice 的不行
	ok := apitest.OD(t, e.OK(get(theirs, brBob), 200), "链校验")
	if apitest.Val(ok, "ok") != true || apitest.Str(ok, "chain_id") != theirs {
		t.Fatalf("bob 校验自己仓库上任务的链：%s", py.Repr(ok))
	}
	e.Fail(get(mine, brBob), 404, "not_found")

	// 管理员不受限；对不存在的任务仍是 404
	for _, taskID := range []string{theirs, system, bare} {
		ok := apitest.OD(t, e.OK(get(taskID, apitest.Admin), 200), "链校验")
		if apitest.Val(ok, "ok") != true || apitest.Str(ok, "chain_id") != taskID {
			t.Fatalf("管理员校验 %s 的链：%s", taskID, py.Repr(ok))
		}
	}
	for _, taskID := range []string{pgtest.NewID(t), "not-a-uuid"} {
		e.Fail(get(taskID, apitest.Admin), 404, "not_found")
	}
	// 仍然只认门户 JWT：服务令牌调不了，未登录 401
	e.Fail(get(mine, ""), 401, "auth_invalid_token")
	e.Fail(get(mine, "unauthenticated"), 401, "auth_required")
}

// Python：test_br7_repository_registry_is_scoped_to_the_requester
func TestBR7_RepositoryRegistryIsScopedToTheRequester(t *testing.T) {
	e := newBREnv(t)
	aliceRepo := brConnected(e, brAliceCaps, "ohpcd/alice")
	bobRepo := brConnected(e, brBob, "ohpcd/bob")
	system := apitest.Str(brCreate(e, runPush("d-1", nil), runHello, nil, "", nil), "repo_id") // 建 run 时自动登记：系统仓库，没有申请人
	repos := func(who, query string) *py.OD {
		return apitest.OD(t, e.OK(brGet(e, "/v1/repositories"+brQuery(query), who), 200), "仓库列表")
	}

	// 申请人本人：列表里只有自己的仓库，详情 200
	page := repos(apitest.Plain, "")
	if !apitest.HasKeys(page, "items", "total", "limit", "offset") || apitest.IntAt(t, page, "total") != 1 {
		t.Fatalf("alice 的仓库列表应恰有 items / total / limit / offset 四个键、total=1：%s", py.Repr(page))
	}
	items := raItems(t, page)
	if len(items) != 1 || apitest.Str(items[0], "repo_id") != aliceRepo || apitest.Str(items[0], "full_name") != "ohpcd/alice" {
		t.Fatalf("alice 的仓库列表应只有 ohpcd/alice：%s", py.Repr(apitest.Val(page, "items")))
	}
	mine := apitest.OD(t, e.OK(brGet(e, "/v1/repositories/"+aliceRepo, apitest.Plain), 200), "仓库详情")
	apitest.Want(t, "列表项与详情相同", mine, items[0])
	for _, query := range []string{"q=ohpcd/alice", "q=ohpcd/ALI", "provider=atomgit", "tenant_id=" + apitest.DefaultTenant, "limit=1"} {
		if got := apitest.IntAt(t, repos(apitest.Plain, query), "total"); got != 1 {
			t.Fatalf("alice 按 %s 筛选应还是 1 条，得到 %d 条", query, got)
		}
	}
	for _, query := range []string{"q=ohpcd/bob", "q=ohpcd/system", "q=ohpcd/alice&provider=github", "provider=github",
		"tenant_id=" + pgtest.NewID(t)} {
		if got := apitest.IntAt(t, repos(apitest.Plain, query), "total"); got != 0 {
			t.Fatalf("alice 按 %s 筛选应是 0 条，得到 %d 条", query, got)
		}
	}

	// 别人的仓库、系统登记的仓库、不存在的仓库：详情 404，文案与仓库真的不存在时相同
	for _, repoID := range []string{bobRepo, system, pgtest.NewID(t)} {
		errPart := e.Fail(brGet(e, "/v1/repositories/"+repoID, apitest.Plain), 404, "not_found")
		if got := apitest.Str(errPart, "message"); got != "repository not found: "+repoID {
			t.Fatalf("不可见仓库的详情应按「仓库不存在」回答：得到 %q", got)
		}
	}

	// 别的申请人只看自己的；没申请过仓库的人什么也看不到
	apitest.Want(t, "bob 的仓库列表", raPick(raItems(t, repos(brBob, "")), "repo_id"), []any{bobRepo})
	if got := apitest.IntAt(t, repos(brCarol, ""), "total"); got != 0 {
		t.Fatalf("carol 的仓库列表应是空的，得到 %d 条", got)
	}
	e.Fail(brGet(e, "/v1/repositories/"+aliceRepo, brBob), 404, "not_found")

	// 管理员与服务令牌看全部（含系统登记的仓库）
	want := brSortedIDs(aliceRepo, bobRepo, system)
	for _, who := range []string{apitest.Admin, ""} {
		page := repos(who, "")
		if got := brSortedIDs(brStrField(t, page, "repo_id")...); apitest.IntAt(t, page, "total") != 3 || !apitest.Eq(got, want) {
			t.Fatalf("%s 的仓库列表应是全部 3 个：%s", brWho(who), py.Repr(runPick(page, "total", "items")))
		}
	}
	e.OK(brGet(e, "/v1/repositories/"+system, apitest.Admin), 200)
	e.OK(brGet(e, "/v1/repositories/"+system, ""), 200)
	if got := apitest.IntAt(t, repos("", "q=ohpcd/system"), "total"); got != 1 {
		t.Fatalf("服务令牌按 q=ohpcd/system 搜应是 1 条，得到 %d 条", got)
	}
	if got := apitest.IntAt(t, repos(apitest.Admin, "provider=github"), "total"); got != 0 {
		t.Fatalf("管理员按 provider=github 筛选应是 0 条，得到 %d 条", got)
	}
	e.Fail(brGet(e, "/v1/repositories", "unauthenticated"), 401, "auth_required")
	e.Fail(brGet(e, "/v1/repositories/"+pgtest.NewID(t), ""), 404, "not_found")
	e.Fail(brGet(e, "/v1/repositories/not-a-uuid", apitest.Plain), 404, "not_found")
	// 登记仍是管理员 / 服务令牌的事（没有变）
	e.Fail(e.Call(http.MethodPost, "/v1/repositories", e.UserHeaders(apitest.Plain),
		py.NewOD("provider", "atomgit", "full_name", "ohpcd/nope")), 403, "forbidden")
}
