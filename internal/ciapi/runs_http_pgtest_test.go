package ciapi_test

// run 编排经 HTTP 的用例：六条 /v1/runs 路由，工位把 ci.actions
// 任务跑完后 run 的推进（快路径：报失败 / 取消任务 / 提交验收结论这三处回流），以及服务层库测试看不到的东西
// （鉴权矩阵、重投头、应答形状、状态码）。作业依赖、矩阵、周期兜底这些纯编排行为在 runs 包的库测试里
// （service_flow_pgtest_test.go），这里不重复。
//
// 这里不由验收器出结论：用例自己经 /internal/verifications 提交「通过」的结论，控制面这一侧的路径
// （apply_verification → 结算）与验收器提交时相同。
// 没给 OHPCD_CONTROL_TEST_DB_URL 时整组跳过。

import (
	"fmt"
	"github.com/OpenHarmonyPCDeveloper/ohpcd-kernel/control/api"
	"github.com/OpenHarmonyPCDeveloper/ohpcd-kernel/control/apitest"
	"github.com/OpenHarmonyPCDeveloper/ohpcd-kernel/control/audit"
	"github.com/OpenHarmonyPCDeveloper/ohpcd-kernel/pgtest"
	"github.com/OpenHarmonyPCDeveloper/ohpcd-kernel/py"
	pgx "github.com/jackc/pgx/v5"
	"net/http"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"
)

// ── 样本 ─────────────────────────────────────────────────────────────────────

// runSvcToken：接入层的服务令牌。是单元测试夹具值，不是凭证。
var runSvcToken = "run-svc-" + strings.Repeat("R", 45)

const runSHA = "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa"

// runRepo：请求体里的仓库（没登记过时随请求一起给）。
var runRepo = py.NewOD("provider", "atomgit", "full_name", "ohpcd/demo")

const runHello = `
on: push
jobs:
  hello:
    runs-on: ubuntu-latest
    steps:
      - run: echo hello
`

// push 与 PR 都触发：同一个文件下对照「push 直接跑、PR 看可信度」
const runBoth = `
on: [push, pull_request]
jobs:
  hello:
    runs-on: ubuntu-latest
    steps:
      - run: echo hello
`

// build → test → deploy：test 跟着 build 的结论走，deploy 无论如何都跑（always()）
const runChain = `
on: push
jobs:
  build:
    runs-on: ubuntu-latest
    outputs:
      ver: "1.2.3"
    steps:
      - run: make build
  test:
    needs: build
    runs-on: ubuntu-latest
    steps:
      - run: make test
  deploy:
    needs: [build, test]
    if: always()
    runs-on: ubuntu-latest
    steps:
      - run: make deploy
`

const runParallel = `
on: push
jobs:
  a:
    runs-on: ubuntu-latest
    steps:
      - run: echo a
  b:
    runs-on: ubuntu-latest
    steps:
      - run: echo b
`

const runOnlyMain = `
on:
  push:
    branches: [main]
jobs:
  hello:
    runs-on: linux
    steps: [{run: echo}]
`

// 写法不在子集内（作业级 concurrency）
const runUnsupported = `
on: push
jobs:
  hello:
    runs-on: ubuntu-latest
    concurrency: {group: deploy}
    steps: [{run: echo}]
`

const runPaths = `
on:
  push:
    paths: [src/**]
jobs:
  hello:
    runs-on: linux
    steps: [{run: echo}]
`

// ── 环境 ─────────────────────────────────────────────────────────────────────

// newRunEnv：验收套件的环境 + 服务令牌表（只有接入层这一枚，名字 ingress，审计里记作 service:ingress）。
func newRunEnv(t *testing.T) *apitest.Env {
	t.Helper()
	return newCIEnv(t, map[string]string{"OHPCD_CONTROL_SERVICE_TOKENS": "ingress:" + runSvcToken})
}

// svcHeaders：接入层（服务令牌）的请求头。
func svcHeaders(e *apitest.Env) map[string]string {
	return map[string]string{"authorization": "Bearer " + runSvcToken}
}

// runWith：把 over 里的键并进 base（值可以是 nil）。
func runWith(base, over *py.OD) *py.OD {
	if over != nil {
		for _, key := range over.Keys {
			base.Set(key, over.Vals[key])
		}
	}
	return base
}

// runPush：push 事件。
func runPush(delivery string, over *py.OD) *py.OD {
	return runWith(py.NewOD("delivery_id", delivery, "name", "push", "ref", "refs/heads/main", "head_sha", runSHA,
		"actor", "octocat", "write_access", true, "display_title", "feat: hello"), over)
}

// runPull：PR 事件（已 opened）。
func runPull(delivery string, over *py.OD) *py.OD {
	return runWith(py.NewOD("delivery_id", delivery, "name", "pull_request", "action", "opened", "head_sha", runSHA,
		"head_ref", "feat/x", "base_ref", "main", "pull_number", apitest.Num(7), "actor", "newbie", "write_access", true), over)
}

// runBody：POST /v1/runs 的请求体。
func runBody(event *py.OD, content string, over *py.OD) *py.OD {
	return runWith(py.NewOD("repo", runRepo, "event", event,
		"workflow", py.NewOD("path", ".github/workflows/ci.yml", "content", content)), over)
}

// runCreate：POST /v1/runs。请求体在调用它的协程里编码——并发重投的用例从多个协程同时调它。
func runCreate(e *apitest.Env, event *py.OD, content string, headers map[string]string, over *py.OD) apitest.Resp {
	body, err := py.Dumps(runBody(event, content, over))
	if err != nil {
		panic("POST /v1/runs 的请求体编码不了：" + err.Error())
	}
	return e.Send(http.MethodPost, "/v1/runs", headers, []byte(body), "application/json")
}

// runData：成功信封（200）里的 data。
func runData(e *apitest.Env, r apitest.Resp) *py.OD {
	e.T.Helper()
	return apitest.OD(e.T, e.OK(r, 200), "应答的 data")
}

// runNew：建一个 run（接入层身份），断言它确实建了、原因与期望相同；返回 run。
func runNew(e *apitest.Env, event *py.OD, content string, reason any, over *py.OD) *py.OD {
	e.T.Helper()
	data := runData(e, runCreate(e, event, content, svcHeaders(e), over))
	if apitest.Val(data, "created") != true || !apitest.Eq(apitest.Val(data, "reason"), reason) {
		e.T.Fatalf("run 没有按期望建出来：应为 created=true、reason=%s，得到 %s", py.Repr(reason), py.Repr(data))
	}
	return apitest.OD(e.T, apitest.Val(data, "run"), "run")
}

// runDetail：run 详情。
func runDetail(e *apitest.Env, runID, who string) *py.OD {
	e.T.Helper()
	return apitest.OD(e.T, e.OK(e.Send(http.MethodGet, "/v1/runs/"+runID, e.UserHeaders(who), nil, ""), 200), "run 详情")
}

// runPayload：审计载荷（库里是 jsonb，取出来时已转成文本）解成有序对象。
func runPayload(e *apitest.Env, v any) *py.OD {
	e.T.Helper()
	payload, err := py.DecodeJSONOrdered([]byte(accText(e.T, v, "审计载荷")))
	if err != nil {
		e.T.Fatalf("审计载荷不是 JSON：%v", err)
	}
	return apitest.OD(e.T, payload, "审计载荷")
}

// runChain：run 审计链上的事件（chain_id = 'run:<run_id>'），顺带钉住 seq 从 1 起连续。
func runChainOf(e *apitest.Env, runID string) []*py.OD {
	e.T.Helper()
	rows := e.Values("SELECT seq, event_type, actor, payload::text FROM audit_events WHERE chain_id = $1 ORDER BY seq",
		"run:"+runID)
	out := make([]*py.OD, 0, len(rows))
	for i, row := range rows {
		if seq, ok := apitest.Int(row[0]); !ok || seq != int64(i+1) {
			e.T.Fatalf("run 链应按 seq 升序且从 1 起连续：第 %d 项的 seq 是 %v", i, row[0])
		}
		out = append(out, py.NewOD("event_type", row[1], "actor", row[2], "payload", runPayload(e, row[3])))
	}
	return out
}

// runChainIntact：run 自己的审计链重算一遍，哈希链要能对上（至少核了一条）。
func runChainIntact(e *apitest.Env, runID string) {
	e.T.Helper()
	intact, err := pgtest.Run(e.DB, func(tx pgx.Tx) (bool, error) {
		verdict, err := audit.VerifyChain(e.Ctx, tx, "run:"+runID)
		if err != nil {
			return false, err
		}
		return verdict.OK && verdict.Checked >= 1, nil
	})
	e.DB.Must(err)
	if !intact {
		e.T.Fatalf("run %s 的审计链应当完整", runID)
	}
}

// runTaskEvents：任务链上某类事件（任务链的 chain_id 就是 task_id 本身，没有前缀）。
func runTaskEvents(e *apitest.Env, taskID, eventType string) []*py.OD {
	e.T.Helper()
	rows := e.Values("SELECT actor, payload::text FROM audit_events WHERE chain_id = $1 AND event_type = $2 ORDER BY seq",
		taskID, eventType)
	out := make([]*py.OD, 0, len(rows))
	for _, row := range rows {
		out = append(out, py.NewOD("actor", row[0], "payload", runPayload(e, row[1])))
	}
	return out
}

// runCount：一张表里有几行。
func runCount(e *apitest.Env, table string) int64 {
	e.T.Helper()
	n, ok := apitest.Int(e.Scalar("SELECT count(*) FROM " + table))
	if !ok {
		e.T.Fatalf("%s 的行数不是整数：%v", table, e.Scalar("SELECT count(*) FROM "+table))
	}
	return n
}

// runWorker：认 ci.actions 的工位（有 linux 能力）。
func runWorker(e *apitest.Env, hostname string) *apitest.Worker {
	e.T.Helper()
	return e.RegisterWorker(hostname, func(r *apitest.RegisterOptions) {
		r.Capabilities = []any{"linux", "shell"}
		r.TaskTypes = []any{"ci.actions"}
	})
}

// runFinish：工位跑完一个作业——start → 结果文件当产物上传 → 报结果（→ verifying）→ 提交「验收通过」的结论
// （走 /internal/verifications，与验收器提交结论是同一条接口）。结果文件就是协议里 Runner 必写的
// job-result.json。
func runFinish(e *apitest.Env, w *apitest.Worker, c *apitest.Claimed) {
	e.T.Helper()
	w.Start(c)
	runFinishStarted(e, w, c)
}

// runFinishStarted：runFinish 去掉第一步——作业已经在工位手里（调用方自己 start 过，中途要看 in_progress 的那些用例）。
func runFinishStarted(e *apitest.Env, w *apitest.Worker, c *apitest.Claimed) {
	e.T.Helper()
	doc := py.NewOD("conclusion", "success", "steps", []any{py.NewOD("name", "run", "conclusion", "success")})
	text, err := py.Dumps(doc)
	if err != nil {
		e.T.Fatalf("结果文件编码不了：%v", err)
	}
	ref := w.Upload(c, []byte(text))
	apitest.Want(e.T, "报结果的应答", w.Result(c, py.NewOD("success", true, "conclusion", "success", "result", doc), ref, nil),
		apitest.JSON(e.T, `{"status": "verifying"}`))
	verdict := py.NewOD("task_id", c.TaskID, "worker_id", w.WorkerID, "fencing_token", apitest.Num(c.Fencing),
		"passed", true, "detail", py.NewOD("checks", []any{}), "attempts", apitest.Num(0))
	apitest.Want(e.T, "提交验收结论的应答", e.OK(e.Call(http.MethodPost, "/internal/verifications", e.Internal(), verdict), 200),
		apitest.JSON(e.T, `{"accepted": true, "status": "completed"}`))
}

// runRewindBackoff：把退避时间拨到过去。必须另开事务：PG 的 now() 是事务开始时间。
func runRewindBackoff(e *apitest.Env, taskID string) {
	e.Exec("UPDATE tasks SET next_retry_at = now() - interval '1 second' WHERE task_id = $1", pgtest.MustUUID(e.T, taskID))
}

// runPick：取出 od 里的几个键（做局部相等断言用；od 里没有的键不出现，断言自然对不上）。
func runPick(od *py.OD, keys ...string) *py.OD {
	out := py.NewOD()
	for _, key := range keys {
		if v, ok := od.Get(key); ok {
			out.Set(key, v)
		}
	}
	return out
}

// runDig：顺着键一路取下去的对象。
func runDig(t *testing.T, od *py.OD, keys ...string) *py.OD {
	t.Helper()
	for _, key := range keys {
		od = apitest.OD(t, apitest.Val(od, key), key)
	}
	return od
}

// runJobs：run 详情里的作业（数组）。
func runJobs(t *testing.T, run *py.OD) []*py.OD {
	t.Helper()
	items := apitest.List(t, run, "jobs")
	jobs := make([]*py.OD, 0, len(items))
	for _, item := range items {
		jobs = append(jobs, apitest.OD(t, item, "作业"))
	}
	return jobs
}

// runByID：作业按 key 索引。
func runByID(t *testing.T, run *py.OD) map[string]*py.OD {
	t.Helper()
	by := map[string]*py.OD{}
	for _, job := range runJobs(t, run) {
		by[apitest.Str(job, "key")] = job
	}
	return by
}

// runReplay：应答上的重投头（X-Ohpcd-Idempotent-Replay）；没带时是空串。端点加的头不转大小写，
// 所以按小写名字直接取（Header.Get 会先转成规范写法，取不到）。
func runReplay(r apitest.Resp) string {
	if values := r.Header[api.ReplayHeader]; len(values) > 0 {
		return values[0]
	}
	return ""
}

// runConclusions：各作业的结论（按 key）。
func runConclusions(t *testing.T, run *py.OD) *py.OD {
	t.Helper()
	out := py.NewOD()
	for key, job := range runByID(t, run) {
		out.Set(key, apitest.Val(job, "conclusion"))
	}
	return out
}

// runEventTypes：审计链上的事件类型序列。
func runEventTypes(events []*py.OD) []string {
	out := make([]string, 0, len(events))
	for _, event := range events {
		out = append(out, apitest.Str(event, "event_type"))
	}
	return out
}

// runPayloadOf：审计链上第 i 条事件的载荷。
func runPayloadOf(t *testing.T, events []*py.OD, i int, what string) *py.OD {
	t.Helper()
	if i >= len(events) {
		t.Fatalf("run 链上没有第 %d 条事件（共 %d 条）：%v", i+1, len(events), runEventTypes(events))
	}
	return apitest.OD(t, apitest.Val(events[i], "payload"), what)
}

// runWantStrings：断言字符串序列相等。
func runWantStrings(t *testing.T, what string, got []string, want ...string) {
	t.Helper()
	if len(got) != len(want) {
		t.Errorf("%s：得到 %v，应为 %v", what, got, want)
		return
	}
	for i := range want {
		if got[i] != want[i] {
			t.Errorf("%s：得到 %v，应为 %v", what, got, want)
			return
		}
	}
}

// ═════════════════════════════════════════════════════════════
// 鉴权
// ═════════════════════════════════════════════════════════════

// test_run1_who_may_create_read_cancel_approve
func TestRun1_WhoMayCreateReadCancelApprove(t *testing.T) {
	e := newRunEnv(t)
	svc := svcHeaders(e)
	first := runPush("d-auth-1", nil)
	e.Fail(runCreate(e, first, runHello, nil, nil), 401, "auth_required")
	e.Fail(runCreate(e, first, runHello, map[string]string{"authorization": "Bearer not-a-token"}, nil), 401, "auth_invalid_token")
	e.Fail(runCreate(e, first, runHello, map[string]string{"authorization": "Bearer " + runSvcToken[:len(runSvcToken)-1]}, nil),
		401, "auth_invalid_token")
	// 普通用户、审批人都不是管理员
	for _, who := range []string{apitest.Plain, apitest.Approver} {
		e.Fail(runCreate(e, first, runHello, e.UserHeaders(who), nil), 403, "forbidden")
	}
	// 工位令牌拿不到服务权限
	w := runWorker(e, "w-run-1")
	e.Fail(runCreate(e, first, runHello, w.Headers(), nil), 401, "auth_invalid_token")

	// 建：服务令牌（接入层）或管理员
	run := apitest.OD(t, apitest.Val(runData(e, runCreate(e, first, runHello, svc, nil)), "run"), "接入层建的 run")
	adminRun := apitest.OD(t, apitest.Val(runData(e, runCreate(e, runPush("d-auth-2", nil), runHello, e.UserHeaders(apitest.Admin), nil)), "run"),
		"管理员建的 run")
	rid := apitest.Str(run, "run_id")
	if events := runChainOf(e, rid); len(events) == 0 || apitest.Str(events[0], "actor") != "service:ingress" {
		t.Fatalf("接入层建的 run，链上第一条的 actor 应是 service:ingress：%s", py.Repr(events))
	}
	if events := runChainOf(e, apitest.Str(adminRun, "run_id")); len(events) == 0 || apitest.Str(events[0], "actor") != apitest.Admin {
		t.Fatalf("管理员建的 run，链上第一条的 actor 应是 %s：%s", apitest.Admin, py.Repr(events))
	}

	// 读：管理员与服务令牌看全部。这里的仓库是建 run 时自动登记的（系统登记，没有申请人），普通用户看不到：
	// 列表是空的，详情 / 作业按 404 回答（可见范围的完整用例在 build_records_pgtest_test.go）
	get := func(path string, headers map[string]string) apitest.Resp {
		return e.Send(http.MethodGet, path, headers, nil, "")
	}
	for _, path := range []string{"/v1/runs", "/v1/runs/" + rid, "/v1/runs/" + rid + "/jobs"} {
		e.OK(get(path, e.UserHeaders(apitest.Admin)), 200)
	}
	plainList := runData(e, get("/v1/runs", e.UserHeaders(apitest.Plain)))
	if apitest.IntAt(t, plainList, "total") != 0 || len(apitest.List(t, plainList, "items")) != 0 {
		t.Fatalf("系统登记的仓库上的 run，普通用户的列表应是空的：%s", py.Repr(plainList))
	}
	e.Fail(get("/v1/runs/"+rid, e.UserHeaders(apitest.Plain)), 404, "not_found")
	e.Fail(get("/v1/runs/"+rid+"/jobs", e.UserHeaders(apitest.Plain)), 404, "not_found")
	e.OK(get("/v1/runs/"+rid, svc), 200)
	e.Fail(get("/v1/runs", nil), 401, "auth_required")

	// 取消 / 放行：管理员、服务令牌，或该仓库的申请人本人。系统登记的仓库没有申请人，
	// 普通用户对它是不可见的 → 404（与仓库接入模块「别人的按不存在回答」同一口径）
	for _, verb := range []string{"cancel", "approve"} {
		e.Fail(e.Send(http.MethodPost, "/v1/runs/"+rid+"/"+verb, e.UserHeaders(apitest.Plain), nil, ""), 404, "not_found")
	}
	e.OK(e.Send(http.MethodPost, "/v1/runs/"+rid+"/cancel", e.UserHeaders(apitest.Admin), nil, ""), 200)
	e.OK(e.Send(http.MethodPost, "/v1/runs/"+apitest.Str(adminRun, "run_id")+"/cancel", svc, nil, ""), 200)
}

// ═════════════════════════════════════════════════════════════
// 建 run → 跑完 → 重放
// ═════════════════════════════════════════════════════════════

// test_run2_create_execute_complete_and_replay
func TestRun2_CreateExecuteCompleteAndReplay(t *testing.T) {
	e := newRunEnv(t)
	w := runWorker(e, "w-run-2")
	r := runCreate(e, runPush("d-2a", nil), runHello, svcHeaders(e), nil)
	if got := runReplay(r); got != "" {
		t.Fatalf("首次建 run 不该带重投头，得到 %q", got)
	}
	data := runData(e, r)
	if !apitest.HasKeys(data, "created", "reason", "run") {
		t.Fatalf("建 run 的应答应恰有 created / reason / run 三个键：%s", py.Repr(data))
	}
	apitest.Want(t, "建 run 的应答", runPick(data, "created", "reason"), apitest.JSON(t, `{"created": true, "reason": null}`))
	run := apitest.OD(t, apitest.Val(data, "run"), "run")
	rid := apitest.Str(run, "run_id")
	apitest.Want(t, "新建的 run", runPick(run, "status", "conclusion", "run_number", "repo_full_name", "provider", "event_name",
		"workflow_path", "head_sha", "head_ref"), apitest.JSON(t, `{"status": "queued", "conclusion": null, "run_number": 1,
		"repo_full_name": "ohpcd/demo", "provider": "atomgit", "event_name": "push",
		"workflow_path": ".github/workflows/ci.yml", "head_sha": "`+runSHA+`", "head_ref": "refs/heads/main"}`))
	// 首个作业一排队 run 就算开始（同 GitHub 的 run_started_at）；等放行的 run 则先不算
	if !py.Truthy(apitest.Val(run, "started_at")) || apitest.Val(run, "completed_at") != nil {
		t.Fatalf("排队中的 run 应已开始、未结束：started_at=%s completed_at=%s", py.Repr(apitest.Val(run, "started_at")),
			py.Repr(apitest.Val(run, "completed_at")))
	}
	jobs := runJobs(t, run)
	if len(jobs) != 1 {
		t.Fatalf("应只有一个作业，得到 %d 个", len(jobs))
	}
	job := jobs[0]
	apitest.Want(t, "作业", runPick(job, "key", "status", "needs", "position"),
		apitest.JSON(t, `{"key": "hello", "status": "queued", "needs": [], "position": 0}`))
	if apitest.Str(job, "task_id") == "" || apitest.Val(job, "conclusion") != nil || apitest.Val(job, "result") != nil {
		t.Fatalf("排队中的作业应有任务号、没有结论与结果：%s", py.Repr(job))
	}

	// 作业 ↔ 任务：一条 ci.actions 任务，强隔离、不带凭证、不重试、幂等键挂在 run 上
	taskID := apitest.Str(job, "task_id")
	task := e.TaskDetail(taskID, "")
	apitest.Want(t, "作业对应的任务", runPick(task, "type", "status", "isolation_requirement", "credentials_scope", "max_attempts",
		"capabilities_required", "idempotency_key"), apitest.JSON(t, fmt.Sprintf(`{"type": "ci.actions", "status": "queued",
		"isolation_requirement": "strong", "credentials_scope": [], "max_attempts": 1, "capabilities_required": ["linux"],
		"idempotency_key": "run:%s:%s"}`, rid, apitest.Str(job, "job_id"))))
	// 排队 24h + 作业超时 6h + 余量 15min
	deadline, err := time.Parse(time.RFC3339Nano, apitest.Str(task, "deadline_at"))
	if err != nil {
		t.Fatalf("任务的 deadline_at 不是时间：%v", err)
	}
	if hours := time.Until(deadline).Hours(); hours < 30 || hours > 31 {
		t.Fatalf("任务的截止时间应在 30–31 小时之后，得到 %.2f 小时", hours)
	}
	apitest.Want(t, "任务的 github 上下文", runPick(runDig(t, task, "payload", "job", "context", "github"),
		"run_number", "run_id", "repository", "ref", "event_name", "job"), apitest.JSON(t, fmt.Sprintf(`{"run_number": 1,
		"run_id": %q, "repository": "ohpcd/demo", "ref": "refs/heads/main", "event_name": "push", "job": "hello"}`, rid)))
	apitest.Want(t, "作业要交的结果文件", runDig(t, task, "payload", "job", "artifact"), apitest.JSON(t, `{"path": ".ohpcd-ci/job-result.json"}`))
	if apitest.Val(runDig(t, task, "payload", "acceptance", "artifact"), "required") != true {
		t.Fatalf("ci.actions 任务的验收应要求产物：%s", py.Repr(runDig(t, task, "payload", "acceptance")))
	}
	created := runTaskEvents(e, taskID, "task.created")
	if len(created) != 1 || apitest.Str(created[0], "actor") != "run:"+rid {
		t.Fatalf("task.created 应恰有一条、actor 是 run:<run_id>：%s", py.Repr(created))
	}
	apitest.Want(t, "task.created 的载荷", runPick(apitest.OD(t, apitest.Val(created[0], "payload"), "载荷"), "run_id", "job"),
		apitest.JSON(t, fmt.Sprintf(`{"run_id": %q, "job": "hello"}`, rid)))

	// 不认 ci.actions 的工位、没有 linux 能力的工位都领不到
	if c := e.RegisterWorker("w-run-2-old", func(r *apitest.RegisterOptions) { r.TaskTypes = []any{"wish.adapt"} }).Claim(); c != nil {
		t.Fatalf("只认 wish.adapt 的工位不该领到 CI 任务：%s", c.TaskID)
	}
	if c := e.RegisterWorker("w-run-2-win", func(r *apitest.RegisterOptions) {
		r.Capabilities = []any{"windows", "shell"}
		r.TaskTypes = []any{"ci.actions"}
	}).Claim(); c != nil {
		t.Fatalf("没有 linux 能力的工位不该领到 CI 任务：%s", c.TaskID)
	}

	// 工位认领 → 作业 / run 都是 in_progress
	c := accClaimTask(t, w, taskID)
	steps := apitest.List(t, runDig(t, c.Task, "payload", "job"), "steps")
	if len(steps) != 1 || apitest.Str(apitest.OD(t, steps[0], "步骤"), "run") != "echo hello" {
		t.Fatalf("任务的第一个步骤应是 echo hello：%s", py.Repr(steps))
	}
	run = runDetail(e, rid, apitest.Admin)
	if apitest.Str(run, "status") != "in_progress" || apitest.Str(runJobs(t, run)[0], "status") != "in_progress" {
		t.Fatalf("认领后 run 与作业都应 in_progress：%s", py.Repr(runPick(run, "status")))
	}

	runFinish(e, w, c)
	run = runDetail(e, rid, apitest.Admin)
	apitest.Want(t, "跑完的 run", runPick(run, "status", "conclusion"), apitest.JSON(t, `{"status": "completed", "conclusion": "success"}`))
	if !py.Truthy(apitest.Val(run, "started_at")) || !py.Truthy(apitest.Val(run, "completed_at")) {
		t.Fatalf("跑完的 run 应有 started_at 与 completed_at：%s", py.Repr(runPick(run, "started_at", "completed_at")))
	}
	j := runJobs(t, run)[0]
	apitest.Want(t, "跑完的作业", runPick(j, "status", "conclusion"), apitest.JSON(t, `{"status": "completed", "conclusion": "success"}`))
	if apitest.Str(runDig(t, j, "result"), "conclusion") != "success" || !apitest.Eq(apitest.Val(j, "outputs"), apitest.JSON(t, `{}`)) ||
		apitest.Val(j, "error") != nil {
		t.Fatalf("跑完的作业：结果 conclusion 应是 success、outputs 为空、没有 error：%s", py.Repr(j))
	}
	if got := apitest.Str(runDig(t, run, "event"), "delivery_id"); got != "d-2a" {
		t.Fatalf("run 详情应带归一化事件：delivery_id 是 %q", got)
	}
	// 任务侧：completed；attempts 计的是失败次数，一次跑完 = 0
	task = e.TaskDetail(taskID, "")
	apitest.Want(t, "跑完的任务", runPick(task, "status", "attempts", "error"),
		apitest.JSON(t, `{"status": "completed", "attempts": 0, "error": null}`))
	if c := w.Claim(); c != nil {
		t.Fatalf("跑完的作业不该再派出去：%s", c.TaskID)
	}

	// 审计：run 自己的链，三条，哈希链可验
	events := runChainOf(e, rid)
	runWantStrings(t, "run 链的事件", runEventTypes(events), "run.created", "run.job_completed", "run.completed")
	actors := make([]string, 0, len(events))
	for _, event := range events {
		actors = append(actors, apitest.Str(event, "actor"))
	}
	runWantStrings(t, "run 链的 actor", actors, "service:ingress", "control", "control")
	apitest.Want(t, "run.created 的载荷", runPick(runPayloadOf(t, events, 0, "run.created"), "jobs", "run_number", "event_name"),
		apitest.JSON(t, `{"jobs": 1, "run_number": 1, "event_name": "push"}`))
	if _, has := runPayloadOf(t, events, 0, "run.created").Get("approval_required"); has {
		t.Fatal("push 触发的 run，run.created 的载荷里不该有 approval_required")
	}
	apitest.Want(t, "run.job_completed 的载荷", runPick(runPayloadOf(t, events, 1, "run.job_completed"), "job", "conclusion", "task_id"),
		apitest.JSON(t, fmt.Sprintf(`{"job": "hello", "conclusion": "success", "task_id": %q}`, taskID)))
	apitest.Want(t, "run.completed 的载荷", runPayloadOf(t, events, 2, "run.completed"),
		apitest.JSON(t, `{"conclusion": "success", "attempt": 1}`))
	runChainIntact(e, rid)

	// 重放：同一投递 → 同一个 run、带重投头、不再写审计；换谁重投都一样
	for _, headers := range []map[string]string{svcHeaders(e), e.UserHeaders(apitest.Admin)} {
		again := runCreate(e, runPush("d-2a", nil), runHello, headers, nil)
		if got := runReplay(again); got != "1" {
			t.Fatalf("重投应带 %s: 1，得到 %q", api.ReplayHeader, got)
		}
		apitest.Want(t, "重投的应答", runData(e, again), py.NewOD("created", false, "reason", "duplicate", "run", run))
	}
	if n := runCount(e, "runs"); n != 1 {
		t.Fatalf("重投不该再建 run：runs 表有 %d 行", n)
	}
	if n := runCount(e, "tasks"); n != 1 {
		t.Fatalf("重投不该再建任务：tasks 表有 %d 行", n)
	}
	if n := len(runChainOf(e, rid)); n != 3 {
		t.Fatalf("重投不该再写审计：run 链有 %d 条", n)
	}

	// 新投递 → run_number 递增；列表 / 过滤 / 作业列表（用管理员读：这个仓库是系统登记的，普通用户看不到它的 run）
	third := runNew(e, runPush("d-2b", nil), runHello, nil, nil)
	if got := apitest.IntAt(t, third, "run_number"); got != 2 {
		t.Fatalf("同一仓库的第二个 run，run_number 应是 2，得到 %d 个", got)
	}
	reader := e.UserHeaders(apitest.Admin)
	listing := runData(e, e.Send(http.MethodGet, "/v1/runs", reader, nil, ""))
	if !apitest.HasKeys(listing, "items", "total", "limit", "offset") {
		t.Fatalf("列表的应答应恰有 items / total / limit / offset：%s", py.Repr(listing))
	}
	if apitest.IntAt(t, listing, "total") != 2 || apitest.IntAt(t, listing, "limit") != 50 || apitest.IntAt(t, listing, "offset") != 0 {
		t.Fatalf("列表缺省应是 total=2、limit=50、offset=0：%s", py.Repr(runPick(listing, "total", "limit", "offset")))
	}
	items := apitest.List(t, listing, "items")
	got := make([]any, 0, len(items))
	for _, item := range items {
		got = append(got, runPick(apitest.OD(t, item, "列表项"), "run_number", "status", "conclusion", "jobs"))
	}
	apitest.Want(t, "run 列表（新→旧）", got, apitest.JSON(t, `[
		{"run_number": 2, "status": "queued", "conclusion": null, "jobs": {"total": 1, "completed": 0}},
		{"run_number": 1, "status": "completed", "conclusion": "success", "jobs": {"total": 1, "completed": 1}}]`))
	if _, has := apitest.OD(t, items[0], "列表项").Get("event"); has {
		t.Fatal("列表项不该带归一化事件（详情才带）")
	}
	jobsDoc := runData(e, e.Send(http.MethodGet, "/v1/runs/"+rid+"/jobs", reader, nil, ""))
	if !apitest.HasKeys(jobsDoc, "items") {
		t.Fatalf("作业列表的应答应恰有 items：%s", py.Repr(jobsDoc))
	}
	names := make([]any, 0, len(jobs))
	for _, item := range apitest.List(t, jobsDoc, "items") {
		names = append(names, apitest.Str(apitest.OD(t, item, "作业"), "name"))
	}
	apitest.Want(t, "作业列表", names, apitest.JSON(t, `["hello"]`))

	ghost := pgtest.NewID(t)
	e.Fail(e.Send(http.MethodGet, "/v1/runs/"+ghost, reader, nil, ""), 404, "not_found")
	e.Fail(e.Send(http.MethodGet, "/v1/runs/"+ghost+"/jobs", reader, nil, ""), 404, "not_found")
	e.Fail(e.Send(http.MethodGet, "/v1/runs/not-a-uuid", e.UserHeaders(apitest.Admin), nil, ""), 404, "not_found")
	ok := runData(e, e.Send(http.MethodGet, "/v1/runs?status=completed", reader, nil, ""))
	if apitest.IntAt(t, ok, "total") != 1 || len(apitest.List(t, ok, "items")) != 1 ||
		apitest.Str(apitest.OD(t, apitest.List(t, ok, "items")[0], "列表项"), "run_id") != rid {
		t.Fatalf("status=completed 应只列出跑完的那个 run：%s", py.Repr(ok))
	}
	if got := apitest.IntAt(t, runData(e, e.Send(http.MethodGet, "/v1/runs?conclusion=failure", reader, nil, "")), "total"); got != 0 {
		t.Fatalf("conclusion=failure 应没有 run，得到 %d 个", got)
	}
	if got := apitest.IntAt(t, runData(e, e.Send(http.MethodGet, "/v1/runs?repo_id="+ghost, reader, nil, "")), "total"); got != 0 {
		t.Fatalf("别的仓库应没有 run，得到 %d 个", got)
	}
	e.Fail(e.Send(http.MethodGet, "/v1/runs?repo_id=not-a-uuid", reader, nil, ""), 422, "validation_error")
	// in_progress 是读时派生的，但可以单独过滤：此刻没有任务在工位手里，所以是 0 条
	running := runData(e, e.Send(http.MethodGet, "/v1/runs?status=in_progress", reader, nil, ""))
	if apitest.IntAt(t, running, "total") != 0 || len(apitest.List(t, running, "items")) != 0 {
		t.Fatalf("status=in_progress 此刻应是 0 条：%s", py.Repr(running))
	}
	e.Fail(e.Send(http.MethodGet, "/v1/runs?status=running", reader, nil, ""), 422, "validation_error")
	// 分页
	page := runData(e, e.Send(http.MethodGet, "/v1/runs?limit=1&offset=1", reader, nil, ""))
	if apitest.IntAt(t, page, "total") != 2 || apitest.IntAt(t, page, "limit") != 1 || apitest.IntAt(t, page, "offset") != 1 ||
		len(apitest.List(t, page, "items")) != 1 || apitest.Str(apitest.OD(t, apitest.List(t, page, "items")[0], "列表项"), "run_id") != rid {
		t.Fatalf("limit=1&offset=1 应只给出较早的那个 run：%s", py.Repr(page))
	}
}

// test_run2b_concurrent_redeliveries_make_one_run
func TestRun2B_ConcurrentRedeliveriesMakeOneRun(t *testing.T) {
	e := newRunEnv(t)
	w := runWorker(e, "w-run-2b")
	body, err := py.Dumps(runBody(runPush("d-2b", nil), runHello, nil))
	if err != nil {
		t.Fatalf("请求体编码不了：%v", err)
	}
	headers, content := svcHeaders(e), []byte(body)
	responses := make([]apitest.Resp, 4)
	var wg sync.WaitGroup
	for i := range responses {
		wg.Add(1)
		go func(i int) {
			defer wg.Done()
			responses[i] = e.Send(http.MethodPost, "/v1/runs", headers, content, "application/json")
		}(i)
	}
	wg.Wait()
	ids, created, flagged := map[string]bool{}, 0, 0
	var rid string
	for _, r := range responses {
		data := runData(e, r)
		run := apitest.OD(t, apitest.Val(data, "run"), "run")
		rid = apitest.Str(run, "run_id")
		ids[rid] = true
		if apitest.Val(data, "created") == true {
			created++
		}
		switch runReplay(r) {
		case "1":
			flagged++
		case "":
		default:
			t.Fatalf("重投头的值应为 1 或不带，得到 %q", runReplay(r))
		}
	}
	if len(ids) != 1 || created != 1 || flagged != 3 {
		t.Fatalf("四次并发重投应只建出一个 run：run %d 个、created 为真的 %d 次、带重投头的 %d 次",
			len(ids), created, flagged)
	}
	if n := runCount(e, "tasks"); n != 1 {
		t.Fatalf("应只建一条任务，得到 %d 条", n)
	}
	if n := len(runChainOf(e, rid)); n != 1 {
		t.Fatalf("run 链应只有 run.created 一条，得到 %d 条", n)
	}
	runFinish(e, w, runClaimAny(t, w))
	if got := apitest.Str(runDetail(e, rid, apitest.Admin), "conclusion"); got != "success" {
		t.Fatalf("跑完后 run 的结论应是 success，得到 %q", got)
	}
}

// runClaimAny：工位领到一个任务（没领到即测试失败），不限定是哪个任务。
func runClaimAny(t *testing.T, w *apitest.Worker) *apitest.Claimed {
	t.Helper()
	c := w.Claim()
	if c == nil {
		t.Fatalf("工位 %s 应当领到任务，却没领到", w.Hostname)
	}
	return c
}

// ═════════════════════════════════════════════════════════════
// 不触发 / 写法不支持 / 入参校验
// ═════════════════════════════════════════════════════════════

// test_run3_filters_startup_failure_and_validation
func TestRun3_FiltersStartupFailureAndValidation(t *testing.T) {
	e := newRunEnv(t)
	// `on` 不匹配：不建任何东西，照样 200，reason 说明是哪条过滤挡的
	for _, c := range []struct {
		name  string
		event *py.OD
		why   string
	}{
		{"分支不匹配", runPush("d-3a", py.NewOD("ref", "refs/heads/dev")), "branches"},
		{"事件类型不触发", runPush("d-3b", py.NewOD("name", "schedule")), "event_name"},
	} {
		apitest.Want(t, c.name, runData(e, runCreate(e, c.event, runOnlyMain, svcHeaders(e), nil)),
			py.NewOD("created", false, "reason", c.why, "run", nil))
	}
	if runCount(e, "runs") != 0 || runCount(e, "tasks") != 0 {
		t.Fatalf("被过滤挡掉的事件不该建任何东西：runs %d 行、tasks %d 行", runCount(e, "runs"), runCount(e, "tasks"))
	}

	// 写法不在子集内：照样建 run，startup_failure 结案并写明原因，不建任务
	run := runNew(e, runPush("d-3c", nil), runUnsupported, "startup_failure", nil)
	apitest.Want(t, "写法不支持的 run", runPick(run, "status", "conclusion", "started_at"),
		apitest.JSON(t, `{"status": "completed", "conclusion": "startup_failure", "started_at": null}`))
	if errText := apitest.Str(run, "error"); !strings.Contains(errText, "jobs.hello.concurrency") || !apitest.Eq(apitest.Val(run, "jobs"), apitest.JSON(t, `[]`)) {
		t.Fatalf("写法不支持的 run 应写明原因、没有作业：%s", py.Repr(runPick(run, "error", "jobs")))
	}
	events := runChainOf(e, apitest.Str(run, "run_id"))
	runWantStrings(t, "写法不支持的 run 链", runEventTypes(events), "run.created", "run.completed")
	apitest.Want(t, "run.created 的载荷", runPick(runPayloadOf(t, events, 0, "run.created"), "jobs"), apitest.JSON(t, `{"jobs": 0}`))
	apitest.Want(t, "run.completed 的载荷（结论）", runPick(runPayloadOf(t, events, 1, "run.completed"), "conclusion"),
		apitest.JSON(t, `{"conclusion": "startup_failure"}`))
	runChainIntact(e, apitest.Str(run, "run_id"))
	if n := runCount(e, "tasks"); n != 0 {
		t.Fatalf("写法不支持的 run 不该建任务，得到 %d 条", n)
	}

	// 入参：事件形状、路径穿越、仓库二选一
	ghost := pgtest.NewID(t)
	workflow := func(path string) *py.OD { return py.NewOD("workflow", py.NewOD("path", path, "content", runHello)) }
	for _, c := range []struct {
		name string
		over *py.OD
	}{
		{"投递号里有空格", py.NewOD("event", runPush("d 3d", nil))},
		{"原始载荷过大", py.NewOD("event", runPush("d-3e", py.NewOD("raw", py.NewOD("big", strings.Repeat("x", 70000)))))},
		{"路径穿越", workflow("../x.yml")},
		{"绝对路径", workflow("/etc/x.yml")},
		{"仓库与仓库号都给", py.NewOD("repo_id", ghost)},
		{"仓库与仓库号都不给", py.NewOD("repo", nil, "repo_id", nil)},
		{"仓库号不是 uuid", py.NewOD("repo", nil, "repo_id", "not-a-uuid")},
		{"事件类型不在协议里", py.NewOD("event", runPush("d-3l", py.NewOD("name", "check_run")))},
	} {
		e.Fail(runCreate(e, runPush("d-3x", nil), runHello, svcHeaders(e), c.over), 422, "validation_error")
	}
	e.Fail(runCreate(e, runPush("d-3k", nil), runHello, svcHeaders(e), py.NewOD("repo", nil, "repo_id", ghost)),
		404, "not_found")

	// paths 过滤：带变更文件就按文件判；事件没带变更文件判不了 → 照常触发，备注记进审计
	apitest.Want(t, "paths 不匹配", runData(e, runCreate(e, runPush("d-3m0", py.NewOD("changed_files", []any{"docs/a.md"})),
		runPaths, svcHeaders(e), nil)), py.NewOD("created", false, "reason", "paths", "run", nil))
	run = runNew(e, runPush("d-3n", nil), runPaths, nil, nil)
	apitest.Want(t, "变更文件未知的备注", runPick(runPayloadOf(t, runChainOf(e, apitest.Str(run, "run_id")), 0, "run.created"), "trigger_note"),
		apitest.JSON(t, `{"trigger_note": "changed_files_unknown"}`))

	// repo_id 路径：先登记仓库，再引用
	repo := runData(e, e.Call(http.MethodPost, "/v1/repositories", svcHeaders(e), runRepo))
	run = runNew(e, runPush("d-3m", nil), runHello, nil, py.NewOD("repo", nil, "repo_id", apitest.Str(repo, "repo_id")))
	apitest.Want(t, "按仓库号建的 run", runPick(run, "repo_id", "repo_full_name", "run_number"), apitest.JSON(t, fmt.Sprintf(
		`{"repo_id": %q, "repo_full_name": "ohpcd/demo", "run_number": 3}`, apitest.Str(repo, "repo_id"))))
}

// ═════════════════════════════════════════════════════════════
// /fail：作业失败不重试；基础设施错误照常重排
// ═════════════════════════════════════════════════════════════

// test_run5_runner_failures
func TestRun5_RunnerFailures(t *testing.T) {
	e := newRunEnv(t)
	w := runWorker(e, "w-run-5")
	run := runNew(e, runPush("d-5a", nil), runHello, nil, nil)
	rid, taskID := apitest.Str(run, "run_id"), apitest.Str(runJobs(t, run)[0], "task_id")
	c := accClaimTask(t, w, taskID)
	w.Start(c)
	apitest.Want(t, "报失败的应答", runData(e, e.Call(http.MethodPost, "/v1/runners/tasks/"+taskID+"/fail", w.FencedHeaders(c.Fencing),
		py.NewOD("error", "runner crashed", "is_infra_error", false))), apitest.JSON(t, `{"status": "dead_letter"}`))
	run = runDetail(e, rid, apitest.Admin)
	apitest.Want(t, "作业失败后的 run", runPick(run, "status", "conclusion"), apitest.JSON(t, `{"status": "completed", "conclusion": "failure"}`))
	apitest.Want(t, "失败的作业", runPick(runJobs(t, run)[0], "conclusion", "error"),
		apitest.JSON(t, `{"conclusion": "failure", "error": "runner crashed"}`))
	task := e.TaskDetail(taskID, "")
	if apitest.Str(task, "status") != "dead_letter" || apitest.IntAt(t, task, "attempts") != 1 {
		t.Fatalf("失败的任务应 dead_letter、计一次失败：%s", py.Repr(runPick(task, "status", "attempts")))
	}
	if c := w.Claim(); c != nil {
		t.Fatalf("CI 作业失败不重试，却又派了出去：%s", c.TaskID)
	}

	// 基础设施错误：任务回队列（不计次），作业不动
	run = runNew(e, runPush("d-5b", nil), runHello, nil, nil)
	rid, taskID = apitest.Str(run, "run_id"), apitest.Str(runJobs(t, run)[0], "task_id")
	c = accClaimTask(t, w, taskID)
	w.Start(c)
	apitest.Want(t, "报基础设施错误的应答", runData(e, e.Call(http.MethodPost, "/v1/runners/tasks/"+taskID+"/fail", w.FencedHeaders(c.Fencing),
		py.NewOD("error", "no disk", "is_infra_error", true))), apitest.JSON(t, `{"status": "queued"}`))
	run = runDetail(e, rid, apitest.Admin)
	apitest.Want(t, "基础设施错误后的 run", runPick(run, "status", "conclusion"),
		apitest.JSON(t, `{"status": "queued", "conclusion": null}`))
	apitest.Want(t, "基础设施错误后的作业", runPick(runJobs(t, run)[0], "status", "conclusion"),
		apitest.JSON(t, `{"status": "queued", "conclusion": null}`))
	runWantStrings(t, "基础设施错误后的 run 链", runEventTypes(runChainOf(e, rid)), "run.created")
	runRewindBackoff(e, taskID)
	again := accClaimTask(t, w, taskID)
	if again.Fencing <= c.Fencing {
		t.Fatalf("重排后再领到，fencing 应变大：%d → %d", c.Fencing, again.Fencing)
	}
	runFinish(e, w, again)
	if got := apitest.Str(runDetail(e, rid, apitest.Admin), "conclusion"); got != "success" {
		t.Fatalf("重排后跑完，run 的结论应是 success，得到 %q", got)
	}
}

// ═════════════════════════════════════════════════════════════
// 取消
// ═════════════════════════════════════════════════════════════

// test_run6_cancel
func TestRun6_Cancel(t *testing.T) {
	e := newRunEnv(t)
	svc, admin := svcHeaders(e), e.UserHeaders(apitest.Admin)
	w := runWorker(e, "w-run-6")
	run := runNew(e, runPush("d-6a", nil), runParallel, nil, nil)
	rid := apitest.Str(run, "run_id")
	c := runClaimAny(t, w)
	// 先被认领的可能是 a 也可能是 b
	claimed := runJobKeyOf(t, run, c.TaskID)
	other := "a"
	if claimed == "a" {
		other = "b"
	}
	w.Start(c)

	// 取消 = 请求取消（与 Actions 一致）：被认领的作业还在工位手上，等它执行完收尾步骤再上报；
	// 没人认领的作业立即终结。run 此时还没结束
	cancelling := apitest.OD(t, e.OK(e.Call(http.MethodPost, "/v1/runs/"+rid+"/cancel", svc, py.NewOD("reason", "stale PR")), 200),
		"请求取消 run 的应答")
	apitest.Want(t, "请求取消后的 run", runPick(cancelling, "status", "conclusion"),
		apitest.JSON(t, `{"status": "in_progress", "conclusion": null}`))
	if !py.Truthy(apitest.Val(cancelling, "cancel_requested_at")) {
		t.Fatalf("请求取消之后 run.cancel_requested_at 应有值：%s", py.Repr(runPick(cancelling, "cancel_requested_at")))
	}
	jobs := runByID(t, cancelling)
	apitest.Want(t, "被认领的作业 "+claimed, runPick(jobs[claimed], "status", "conclusion"),
		apitest.JSON(t, `{"status": "in_progress", "conclusion": null}`))
	apitest.Want(t, "没人认领的作业 "+other, runPick(jobs[other], "conclusion", "error"),
		apitest.JSON(t, `{"conclusion": "cancelled", "error": "run_cancelled"}`))
	task := e.TaskDetail(c.TaskID, "")
	if apitest.Str(task, "status") != "running" { // attempts 在任务终结时才计（此刻还是 0）
		t.Fatalf("被认领的任务应仍在 running：%s", py.Repr(runPick(task, "status")))
	}
	runCancelRequestWant(t, task, "run_cancelled")
	apitest.Want(t, "请求取消不换 fencing（工位照常回写）", runPick(apitest.OD(t, apitest.Val(task, "lease"), "lease"), "fencing_token"),
		apitest.JSON(t, `{"fencing_token": `+strconv.FormatInt(c.Fencing, 10)+`}`))
	idleTaskID := apitest.Str(jobs[other], "task_id")
	idle := e.TaskDetail(idleTaskID, "")
	apitest.Want(t, "没人认领的任务立即终结", runPick(idle, "status", "error", "attempts", "cancel_request"),
		apitest.JSON(t, `{"status": "dead_letter", "error": "run_cancelled", "attempts": 0, "cancel_request": null}`))
	events := runChainOf(e, rid)
	runWantStrings(t, "请求取消后的 run 链", runEventTypes(events), "run.created", "run.cancelled", "run.job_completed")
	if actor := apitest.Str(events[1], "actor"); actor != "service:ingress" {
		t.Fatalf("run.cancelled 的 actor 应是取消的人（service:ingress），得到 %q", actor)
	}
	apitest.Want(t, "run.cancelled 的载荷", runPayloadOf(t, events, 1, "run.cancelled"), apitest.JSON(t, `{"reason": "stale PR"}`))
	// 没人认领的作业：载荷照 _finish_job（job / key / conclusion / task_id / attempt / error）
	apitest.Want(t, "run.job_completed 的载荷", runPayloadOf(t, events, 2, "run.job_completed"),
		apitest.JSON(t, `{"job": "`+other+`", "key": "`+other+`", "conclusion": "cancelled", "task_id": "`+idleTaskID+
			`", "attempt": 1, "error": "run_cancelled"}`))
	notes := runTaskEvents(e, c.TaskID, "task.cancel_requested")
	if len(notes) != 1 || apitest.Str(notes[0], "actor") != "service:ingress" {
		t.Fatalf("被请求取消的任务上应恰有一条 task.cancel_requested、actor 是取消的人：%s", py.Repr(notes))
	}
	apitest.Want(t, "task.cancel_requested 的载荷", apitest.OD(t, apitest.Val(notes[0], "payload"), "载荷"), apitest.JSON(t, `{"reason": "run_cancelled"}`))
	notes = runTaskEvents(e, idleTaskID, "task.cancelled")
	if len(notes) != 1 {
		t.Fatalf("没人认领的任务上应恰有一条 task.cancelled：%s", py.Repr(notes))
	}
	apitest.Want(t, "task.cancelled 的载荷", apitest.OD(t, apitest.Val(notes[0], "payload"), "载荷"),
		apitest.JSON(t, `{"reason": "run_cancelled", "final_status": "dead_letter"}`))

	// 工位从心跳应答里看到取消请求（租约仍然有效）；收尾步骤执行期间照常上报进度
	beat := runData(e, e.Call(http.MethodPost, "/v1/runners/heartbeat", w.Headers(),
		py.NewOD("task_id", c.TaskID, "fencing_token", apitest.Num(c.Fencing), "running_tasks", apitest.Num(1))))
	apitest.Want(t, "心跳应答的 task_status / renewed", runPick(beat, "task_status", "renewed"),
		apitest.JSON(t, `{"task_status": "cancel_requested", "renewed": true}`))
	if !py.Truthy(apitest.Val(beat, "lease_expires_at")) {
		t.Fatalf("心跳应答应带 lease_expires_at：%s", py.Repr(beat))
	}
	e.OK(w.ReportRaw(c, py.NewOD("step", "cleanup"), nil), 200)

	// 工位执行完收尾步骤后上报：任务按取消终结（不重试、不计失败次数），run 随之结束
	r := runData(e, e.Call(http.MethodPost, "/v1/runners/tasks/"+c.TaskID+"/fail", w.FencedHeaders(c.Fencing),
		py.NewOD("error", "操作已被取消", "is_infra_error", false)))
	apitest.Want(t, "收场上报的应答", r, apitest.JSON(t, `{"status": "dead_letter"}`))
	done := runDetail(e, rid, apitest.Admin)
	apitest.Want(t, "收场后的 run", runPick(done, "status", "conclusion"), apitest.JSON(t, `{"status": "completed", "conclusion": "cancelled"}`))
	apitest.Want(t, "收场后各作业的结论", runConclusions(t, done), apitest.JSON(t, `{"a": "cancelled", "b": "cancelled"}`))
	jobErrors := py.NewOD()
	for key, job := range runByID(t, done) {
		jobErrors.Set(key, apitest.Val(job, "error"))
	}
	apitest.Want(t, "收场后各作业的 error", jobErrors, apitest.JSON(t, `{"a": "run_cancelled", "b": "run_cancelled"}`))
	events = runChainOf(e, rid)
	runWantStrings(t, "收场后的 run 链", runEventTypes(events), "run.created", "run.cancelled", "run.job_completed",
		"run.job_completed", "run.completed")
	apitest.Want(t, "run.completed 的载荷", runPayloadOf(t, events, 4, "run.completed"),
		apitest.JSON(t, `{"conclusion": "cancelled", "attempt": 1}`))
	runChainIntact(e, rid)
	task = e.TaskDetail(c.TaskID, "")
	// 工位按取消收场上报：不计失败次数；任务已终结，不再有没处理完的取消请求
	apitest.Want(t, "按取消终结的任务", runPick(task, "status", "error", "attempts", "infra_failures", "cancel_request"),
		apitest.JSON(t, `{"status": "dead_letter", "error": "run_cancelled", "attempts": 0, "infra_failures": 0, "cancel_request": null}`))
	apitest.Want(t, "终结后的租约", runPick(apitest.OD(t, apitest.Val(task, "lease"), "lease"), "owner", "fencing_token"),
		apitest.JSON(t, `{"owner": null, "fencing_token": `+strconv.FormatInt(c.Fencing+1, 10)+`}`))
	notes = runTaskEvents(e, c.TaskID, "task.cancelled")
	if len(notes) != 1 || apitest.Str(notes[0], "actor") != "worker:"+w.WorkerID {
		t.Fatalf("收场的任务上应恰有一条 task.cancelled、actor 是工位：%s", py.Repr(notes))
	}
	apitest.Want(t, "task.cancelled 的载荷", apitest.OD(t, apitest.Val(notes[0], "payload"), "载荷"),
		apitest.JSON(t, `{"error": "操作已被取消", "is_infra_error": false, "final": "dead_letter"}`))

	// 旧主的回写被拒（fencing 已换）；再取消一次原样返回，不再写审计
	if got := w.ReportRaw(c, py.NewOD("step", "too late"), nil).Status; got != http.StatusConflict {
		t.Fatalf("旧主的回写应被拒（409），得到 %d", got)
	}
	again := apitest.OD(t, e.OK(e.Send(http.MethodPost, "/v1/runs/"+rid+"/cancel", admin, nil, ""), 200), "再取消一次的应答")
	apitest.Want(t, "再取消一次应原样返回", again, done)
	if n := len(runChainOf(e, rid)); n != 5 {
		t.Fatalf("再取消一次不该再写审计：run 链有 %d 条", n)
	}
	if c := w.Claim(); c != nil {
		t.Fatalf("取消后不该再派任务：%s", c.TaskID)
	}

	// 没跑过的 run 也能取消：没开始的作业记 cancelled，写了 if: always() 的收尾作业照常运行
	run = runNew(e, runPush("d-6b", nil), runChain, nil, nil)
	rid = ridOf(t, run)
	cancelling = apitest.OD(t, e.OK(e.Send(http.MethodPost, "/v1/runs/"+rid+"/cancel", admin, nil, ""), 200), "取消没跑过的 run 的应答")
	apitest.Want(t, "取消没跑过的 run", runPick(cancelling, "status", "conclusion"), apitest.JSON(t, `{"status": "queued", "conclusion": null}`))
	apitest.Want(t, "各作业的结论", runConclusions(t, cancelling), apitest.JSON(t, `{"build": "cancelled", "test": "cancelled", "deploy": null}`))
	deployJob := runByID(t, cancelling)["deploy"]
	apitest.Want(t, "收尾作业", runPick(deployJob, "status"), apitest.JSON(t, `{"status": "queued"}`))
	if apitest.Str(deployJob, "task_id") == "" {
		t.Fatalf("收尾作业应有任务：%s", py.Repr(runPick(deployJob, "status", "task_id")))
	}
	runWantStrings(t, "取消没跑过的 run 后的链", runEventTypes(runChainOf(e, rid)), "run.created", "run.cancelled",
		"run.job_completed", "run.job_completed")
	c = accClaimTask(t, w, apitest.Str(deployJob, "task_id"))
	runFinish(e, w, c)
	done = runDetail(e, rid, apitest.Admin)
	// 收尾作业成功，run 的结论仍是取消
	apitest.Want(t, "收尾作业跑完后的 run", runPick(done, "status", "conclusion"), apitest.JSON(t, `{"status": "completed", "conclusion": "cancelled"}`))
	apitest.Want(t, "收尾作业跑完后的结论", runConclusions(t, done),
		apitest.JSON(t, `{"build": "cancelled", "test": "cancelled", "deploy": "success"}`))
	runWantStrings(t, "收尾作业跑完后的链", runEventTypes(runChainOf(e, rid)), "run.created", "run.cancelled", "run.job_completed",
		"run.job_completed", "run.job_completed", "run.completed")
	runChainIntact(e, rid)

	// 不存在 → 404；已成功的 run 取消 = 原样返回（没有被请求取消过）
	e.Fail(e.Send(http.MethodPost, "/v1/runs/"+pgtest.NewID(t)+"/cancel", svc, nil, ""), 404, "not_found")
	run = runNew(e, runPush("d-6c", nil), runHello, nil, nil)
	runFinish(e, w, runClaimAny(t, w))
	ok := runDetail(e, ridOf(t, run), apitest.Admin)
	if apitest.Str(ok, "conclusion") != "success" || apitest.Val(ok, "cancel_requested_at") != nil {
		t.Fatalf("跑完的 run 结论应是 success、没有被请求取消过：%s", py.Repr(runPick(ok, "conclusion", "cancel_requested_at")))
	}
	apitest.Want(t, "取消已成功的 run 应原样返回", runData(e, e.Send(http.MethodPost, "/v1/runs/"+ridOf(t, run)+"/cancel", svc, nil, "")), ok)
}

// runJobKeyOf：run 里挂着这条任务的作业 id。
func runJobKeyOf(t *testing.T, run *py.OD, taskID string) string {
	t.Helper()
	for key, job := range runByID(t, run) {
		if apitest.Str(job, "task_id") == taskID {
			return key
		}
	}
	t.Fatalf("run 里没有挂着任务 %s 的作业", taskID)
	return ""
}

// test_run6e_verification_failure_after_a_cancel_request_is_a_cancel
// 验收不过时任务已被请求取消：不重试，按取消终结（验收失败不计次）。
func TestRun6E_VerificationFailureAfterACancelRequestIsACancel(t *testing.T) {
	e := newRunEnv(t)
	w := runWorker(e, "w-run-6e")
	run := runNew(e, runPush("d-6e", nil), runHello, nil, nil)
	rid, taskID := ridOf(t, run), apitest.Str(runJobs(t, run)[0], "task_id")
	c := accClaimTask(t, w, taskID)
	w.Start(c)
	// 作业跑完、任务进入验收
	doc := py.NewOD("conclusion", "success", "steps", []any{py.NewOD("name", "run", "conclusion", "success")})
	text, err := py.Dumps(doc)
	if err != nil {
		t.Fatalf("结果文件编码不了：%v", err)
	}
	ref := w.Upload(c, []byte(text))
	apitest.Want(t, "报结果的应答", w.Result(c, py.NewOD("success", true, "conclusion", "success", "result", doc), ref, nil),
		apitest.JSON(t, `{"status": "verifying"}`))
	e.OK(e.Send(http.MethodPost, "/v1/runs/"+rid+"/cancel", svcHeaders(e), nil, ""), 200)

	// 验收不过：任务已被请求取消 → 按取消终结
	verdict := py.NewOD("task_id", taskID, "worker_id", w.WorkerID, "fencing_token", apitest.Num(c.Fencing),
		"passed", false, "detail", py.NewOD("error", "结果文件缺 steps"), "attempts", apitest.Num(0))
	apitest.Want(t, "提交验收结论的应答", e.OK(e.Call(http.MethodPost, "/internal/verifications", e.Internal(), verdict), 200),
		apitest.JSON(t, `{"accepted": true, "status": "dead_letter"}`))
	task := e.TaskDetail(taskID, "")
	apitest.Want(t, "按取消终结的任务", runPick(task, "status", "error", "attempts"),
		apitest.JSON(t, `{"status": "dead_letter", "error": "run_cancelled", "attempts": 0}`))
	run = runDetail(e, rid, apitest.Admin)
	apitest.Want(t, "run", runPick(run, "conclusion"), apitest.JSON(t, `{"conclusion": "cancelled"}`))
	apitest.Want(t, "作业", runPick(runJobs(t, run)[0], "conclusion"), apitest.JSON(t, `{"conclusion": "cancelled"}`))
	if again := w.Claim(); again != nil {
		t.Fatalf("被请求取消的任务验收不过不该重试，却又派了出去：%s", again.TaskID)
	}
}

// ridOf：run 的 run_id。
func ridOf(t *testing.T, run *py.OD) string {
	t.Helper()
	return apitest.Str(run, "run_id")
}

// ═════════════════════════════════════════════════════════════
// 放行：fork PR / 首次贡献者 / 没有写权限
// ═════════════════════════════════════════════════════════════

// test_run7_untrusted_pull_requests_wait_for_approval
func TestRun7_UntrustedPullRequestsWaitForApproval(t *testing.T) {
	e := newRunEnv(t)
	w := runWorker(e, "w-run-7")
	run := runNew(e, runPull("d-7a", py.NewOD("fork", true)), runBoth, "fork_pull_request", nil)
	rid := ridOf(t, run)
	apitest.Want(t, "等放行的 run", runPick(run, "status", "conclusion", "started_at"),
		apitest.JSON(t, `{"status": "action_required", "conclusion": null, "started_at": null}`))
	jobs := runJobs(t, run)
	if len(jobs) != 1 || apitest.Str(jobs[0], "status") != "waiting" || apitest.Val(jobs[0], "task_id") != nil {
		t.Fatalf("等放行的 run：作业应是 waiting、还没有任务：%s", py.Repr(runPick(run, "jobs")))
	}
	if c := w.Claim(); c != nil {
		t.Fatalf("等放行的 run 不该派任务：%s", c.TaskID)
	}
	events := runChainOf(e, rid)
	runWantStrings(t, "等放行的 run 链", runEventTypes(events), "run.created")
	apitest.Want(t, "run.created 的载荷", runPick(runPayloadOf(t, events, 0, "run.created"), "approval_required"),
		apitest.JSON(t, `{"approval_required": "fork_pull_request"}`))

	approve := "/v1/runs/" + rid + "/approve"
	// 放行：管理员、服务令牌，或该仓库的申请人本人；普通用户对系统登记的仓库不可见 → 404
	e.Fail(e.Send(http.MethodPost, approve, e.UserHeaders(apitest.Plain), nil, ""), 404, "not_found")
	approved := apitest.OD(t, e.OK(e.Send(http.MethodPost, approve, e.UserHeaders(apitest.Admin), nil, ""), 200), "放行后的 run")
	if apitest.Str(approved, "status") != "queued" || !py.Truthy(apitest.Val(approved, "started_at")) {
		t.Fatalf("放行后 run 应排队、算作已开始：%s", py.Repr(runPick(approved, "status", "started_at")))
	}
	aj := runJobs(t, approved)
	if len(aj) != 1 || apitest.Str(aj[0], "status") != "queued" || apitest.Str(aj[0], "task_id") == "" {
		t.Fatalf("放行后作业应排队、有任务号：%s", py.Repr(runPick(approved, "jobs")))
	}
	events = runChainOf(e, rid)
	runWantStrings(t, "放行后的 run 链", runEventTypes(events), "run.created", "run.approved")
	if actor := apitest.Str(events[1], "actor"); actor != apitest.Admin {
		t.Fatalf("run.approved 的 actor 应是放行的人，得到 %q", actor)
	}
	apitest.Want(t, "run.approved 的载荷", runPayloadOf(t, events, 1, "run.approved"), apitest.JSON(t, `{"approved": true}`))
	e.Fail(e.Send(http.MethodPost, approve, e.UserHeaders(apitest.Admin), nil, ""), 409, "run_not_awaiting_approval")
	runFinish(e, w, accClaimTask(t, w, apitest.Str(aj[0], "task_id")))
	if got := apitest.Str(runDetail(e, rid, apitest.Admin), "conclusion"); got != "success" {
		t.Fatalf("放行并跑完后 run 的结论应是 success，得到 %q", got)
	}

	// 首次贡献者、没有写权限的 PR：同样要放行；没给 write_access = 未知 = 要放行
	for i, c := range []struct {
		event *py.OD
		why   string
	}{
		{runPull("d-7b", py.NewOD("first_contribution", true)), "first_contribution"},
		{runPull("d-7c", py.NewOD("write_access", false)), "write_access_not_granted"},
		{runPull("d-7d", py.NewOD("write_access", nil)), "write_access_not_granted"},
	} {
		run = runNew(e, c.event, runBoth, c.why, nil)
		if got := apitest.Str(run, "status"); got != "action_required" {
			t.Fatalf("第 %d 个事件应建出等放行的 run，得到 %q", i, got)
		}
	}
	// push 不看 write_access：能推本身就是有写权限
	if got := apitest.Str(runNew(e, runPush("d-7e", py.NewOD("write_access", nil)), runBoth, nil, nil), "status"); got != "queued" {
		t.Fatalf("没给 write_access 的 push 应直接排队，得到 %q", got)
	}
	// 等放行的 run 直接取消
	cancelled := apitest.OD(t, e.OK(e.Send(http.MethodPost, "/v1/runs/"+ridOf(t, run)+"/cancel", svcHeaders(e), nil, ""), 200),
		"取消等放行的 run")
	jobs = runJobs(t, cancelled)
	if apitest.Str(cancelled, "status") != "completed" || apitest.Str(cancelled, "conclusion") != "cancelled" || len(jobs) != 1 ||
		apitest.Val(jobs[0], "conclusion") != "cancelled" || apitest.Val(jobs[0], "task_id") != nil {
		t.Fatalf("等放行的 run 取消后应以 cancelled 收尾、作业 cancelled 且没有任务：%s", py.Repr(cancelled))
	}
	e.Fail(e.Send(http.MethodPost, "/v1/runs/"+ridOf(t, run)+"/approve", svcHeaders(e), nil, ""), 409, "run_not_awaiting_approval")
}

// ═════════════════════════════════════════════════════════════
// 单独取消任务
// ═════════════════════════════════════════════════════════════

// test_run10_cancelling_the_task_alone_requests_and_the_worker_finishes
func TestRun10_CancellingTheTaskAloneRequestsAndTheWorkerFinishes(t *testing.T) {
	e := newRunEnv(t)
	w := runWorker(e, "w-run-10")
	run := runNew(e, runPush("d-10a", nil), runHello, nil, nil)
	rid, taskID := ridOf(t, run), apitest.Str(runJobs(t, run)[0], "task_id")
	c := accClaimTask(t, w, taskID)
	w.Start(c)
	// 单独取消任务（不是取消 run）：也只是请求取消，任务还在工位手上，run 没有被标记取消
	task := apitest.OD(t, e.OK(e.Call(http.MethodPost, "/v1/tasks/"+taskID+"/cancel", e.UserHeaders(apitest.Admin),
		py.NewOD("reason", "operator stopped it")), 200), "取消任务的应答")
	if apitest.Str(task, "status") != "running" {
		t.Fatalf("工位手上的任务被取消只是请求取消，应仍在 running：%s", py.Repr(runPick(task, "status")))
	}
	runCancelRequestWant(t, task, "operator stopped it")
	run = runDetail(e, rid, apitest.Admin)
	apitest.Want(t, "单独取消任务后的 run", runPick(run, "status", "conclusion", "cancel_requested_at"),
		apitest.JSON(t, `{"status": "in_progress", "conclusion": null, "cancel_requested_at": null}`))
	beat := runData(e, e.Call(http.MethodPost, "/v1/runners/heartbeat", w.Headers(),
		py.NewOD("task_id", taskID, "fencing_token", apitest.Num(c.Fencing), "running_tasks", apitest.Num(1))))
	apitest.Want(t, "心跳应答的 task_status", apitest.Val(beat, "task_status"), "cancel_requested")
	// 工位收尾后上报：任务按取消终结，它的作业跟着取消，run 结束为 cancelled
	apitest.Want(t, "收场上报的应答",
		runData(e, e.Call(http.MethodPost, "/v1/runners/tasks/"+taskID+"/fail", w.FencedHeaders(c.Fencing),
			py.NewOD("error", "操作已被取消", "is_infra_error", false))), apitest.JSON(t, `{"status": "dead_letter"}`))
	task = e.TaskDetail(taskID, "")
	apitest.Want(t, "按取消终结的任务", runPick(task, "status", "error"), apitest.JSON(t, `{"status": "dead_letter", "error": "operator stopped it"}`))
	run = runDetail(e, rid, apitest.Admin)
	apitest.Want(t, "收场后的 run", runPick(run, "status", "conclusion"), apitest.JSON(t, `{"status": "completed", "conclusion": "cancelled"}`))
	apitest.Want(t, "收场后的作业", runPick(runJobs(t, run)[0], "conclusion", "error"),
		apitest.JSON(t, `{"conclusion": "cancelled", "error": "operator stopped it"}`))
	runWantTaskChain(e, taskID, "task.created", "task.claimed", "task.started", "task.cancel_requested", "task.cancelled")
	// 取消的是任务不是 run：run 链上没有 run.cancelled
	runWantStrings(t, "收场后的 run 链", runEventTypes(runChainOf(e, rid)), "run.created", "run.job_completed", "run.completed")
}

// runCancelRequestWant：任务上的取消请求——原因相符、时间有值。
func runCancelRequestWant(t *testing.T, task *py.OD, reason string) {
	t.Helper()
	request := apitest.OD(t, apitest.Val(task, "cancel_request"), "cancel_request")
	apitest.Want(t, "取消请求的原因", apitest.Val(request, "reason"), reason)
	if !py.Truthy(apitest.Val(request, "requested_at")) {
		t.Fatalf("取消请求应带时间：%s", py.Repr(request))
	}
}

// runWantTaskChain：任务审计链上的事件序列（任务链的 chain_id 就是 task_id 本身）。
func runWantTaskChain(e *apitest.Env, taskID string, want ...string) {
	e.T.Helper()
	var got []string
	for _, row := range e.Values("SELECT event_type FROM audit_events WHERE chain_id = $1 ORDER BY seq", taskID) {
		got = append(got, accText(e.T, row[0], "事件类型"))
	}
	runWantStrings(e.T, "任务链", got, want...)
}
