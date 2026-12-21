package ciapi_test

import (
	"fmt"
	"github.com/OpenHarmonyPCDeveloper/ohpcd-kernel/control"
	"github.com/OpenHarmonyPCDeveloper/ohpcd-kernel/control/apitest"
	"github.com/OpenHarmonyPCDeveloper/ohpcd-kernel/control/storage"
	"github.com/OpenHarmonyPCDeveloper/ohpcd-kernel/control/verifier"
	"github.com/OpenHarmonyPCDeveloper/ohpcd-kernel/py"
	pgx "github.com/jackc/pgx/v5"
	"io"
	"net/http"
	"reflect"
	"slices"
	"strings"
	"testing"
	"time"
)

// 测试辅助：原来 api 包的测试文件里几个文件共用的那一些，按需要取来；在这个仓库里只在这里定义一次。

// accClaimTask：领到指定的那个任务（没领到、领到的不是它，都是测试失败）。
func accClaimTask(t *testing.T, w *apitest.Worker, taskID string) *apitest.Claimed {
	t.Helper()
	c := w.Claim()
	if c == nil {
		t.Fatalf("工位 %s 应当领到任务 %s，却没领到", w.Hostname, taskID)
	}
	if c.TaskID != taskID {
		t.Fatalf("工位 %s 应当领到任务 %s，领到的却是 %s", w.Hostname, taskID, c.TaskID)
	}
	return c
}

// accText：查库查出来的文本标量（string_agg 之类）；不是文本即测试失败。
func accText(t *testing.T, v any, what string) string {
	t.Helper()
	text, ok := v.(string)
	if !ok {
		t.Fatalf("%s 不是文本：%T", what, v)
	}
	return text
}

// accDecide：某个用户对一条审批请求给出结论，收回来的应答。
func accDecide(e *apitest.Env, requestID, who string, body *py.OD) apitest.Resp {
	return e.Call(http.MethodPost, "/v1/approvals/"+requestID+"/decide", e.UserHeaders(who), body)
}

// accVerifierID：验收器的 ID。
const accVerifierID = "acc-test"

// accTransport：验收器交结论用的传输层：请求不出进程，直接交给这个
// 环境里的控制面（与 accEnv.send 走同一个 serve）。
type accTransport struct{ e *apitest.Env }

// verify：跑一轮验收器，处理所有 verifying 任务，返回统计。
//
// 独立进程形态：RunOnce 把每个任务的证据写进自己的事务（从连接池开）并提交，再经 commit 把结论交回控制面——
// 这里是真实的 verifier.Reporter：POST /internal/verifications，由控制面在**另一个数据库连接**里推进状态。
func verify(e *apitest.Env) verifier.Stats {
	e.T.Helper()
	token := apitest.InternalToken
	reporter, err := verifier.NewReporter("http://test", &token, accTransport{e: e}, 0)
	if err != nil {
		e.T.Fatalf("ControlReporter 没建起来：%v", err)
	}
	store, err := storage.NewArtifactStore(e.Svc.ArtifactDir)
	if err != nil {
		e.T.Fatalf("打不开产物库：%v", err)
	}
	svc := &verifier.Service{Pool: e.DB.Pool}
	var stats verifier.Stats
	// 传给 RunOnce 的事务只用来读任务清单：证据与状态都不在这里写
	err = control.InTx(e.Ctx, e.DB.Pool, func(tx pgx.Tx) error {
		var inner error
		stats, inner = svc.RunOnce(e.Ctx, tx, store, accVerifierID, reporter.Commit)
		return inner
	})
	e.DB.Must(err)
	return stats
}

// raRegisterWith：用一张已经签好的票据经 HTTP 登记一台 strong 的工位——登记人就是签票据的那个人。
// 认 CI 作业：有 linux 能力、接 ci.actions 类型的任务；slots 是同时最多跑几个任务。
func raRegisterWith(e *apitest.Env, secret, hostname string, slots int64) *apitest.Worker {
	e.T.Helper()
	data := apitest.OD(e.T, e.OK(e.Call(http.MethodPost, "/v1/runners/register", nil, py.NewOD(
		"ticket_secret", secret, "hostname", hostname, "os", "linux",
		"capabilities", []any{"linux", "shell"}, "task_types", []any{"ci.actions"},
		"max_concurrent_tasks", apitest.Num(slots), "version", apitest.Version, "isolation_level", "strong")), 200), "register")
	if apitest.Str(data, "tenant_id") != apitest.DefaultTenant || apitest.Str(data, "worker_token") == "" {
		e.T.Fatalf("register 的应答不对：%s", py.Repr(data))
	}
	return &apitest.Worker{Env: e, WorkerID: apitest.Str(data, "worker_id"), Token: apitest.Str(data, "worker_token"),
		Hostname: hostname, Isolation: "strong"}
}

// raPublicMachine：平台运营的公共机器——平台管理员（夹具里的管理员）签一张登记票据、登记一台 strong 的工位。
// 不指定工位组，落进租户的默认组（对全部仓库可用）：登记人是平台管理员、所在的组又对全部仓库开放，按规则它就是
// 公共机器，能接各个仓库的降级任务。降最低隔离级别的前提也把它算作能接降级任务的工位。
func raPublicMachine(e *apitest.Env, hostname string) *apitest.Worker {
	e.T.Helper()
	ticket := apitest.OD(e.T, e.OK(e.Call(http.MethodPost, "/v1/runners/join-tickets", e.UserHeaders(apitest.Admin), py.NewOD()), 200),
		"平台管理员签发的登记票据")
	return raRegisterWith(e, apitest.Str(ticket, "secret"), hostname, 1)
}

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

// saParams：接入层收到的那一次请求的查询参数（每个键取第一个值）。
func saParams(req *http.Request) map[string]string {
	out := map[string]string{}
	for key, values := range req.URL.Query() {
		out[key] = values[0]
	}
	return out
}

// raBaseURL：OHPCD_CONTROL_WEBHOOK_BASE_URL 的夹具值。
const raBaseURL = "https://ci.example.test/hook"

// raBob：第二个普通用户：既不是管理员，也没有申请过任何仓库。
const raBob = "bob"

// raBody：接入申请的请求体 {"provider": "atomgit", "full_name": name, **extra}。
func raBody(name string, extra *py.OD) *py.OD {
	return runWith(py.NewOD("provider", "atomgit", "full_name", name), extra)
}

// raData：成功信封（200）里的 data。
func raData(e *apitest.Env, r apitest.Resp) any {
	e.T.Helper()
	return e.OK(r, 200)
}

// raItems：列表应答的 items（对象数组）。
func raItems(t *testing.T, v any) []*py.OD {
	t.Helper()
	items, _ := apitest.Val(apitest.OD(t, v, "列表应答"), "items").([]any)
	out := make([]*py.OD, 0, len(items))
	for i, item := range items {
		out = append(out, apitest.OD(t, item, fmt.Sprintf("items[%d]", i)))
	}
	return out
}

// raPick：一组对象里某个字段的值（按顺序）。
func raPick(items []*py.OD, key string) []any {
	out := make([]any, 0, len(items))
	for _, item := range items {
		out = append(out, apitest.Val(item, key))
	}
	return out
}

// raWithout：去掉几个键的副本。
func raWithout(od *py.OD, drop ...string) *py.OD {
	out := py.NewOD()
	for _, key := range od.Keys {
		if !slices.Contains(drop, key) {
			out.Set(key, apitest.Val(od, key))
		}
	}
	return out
}

// raAudit：某类审计事件的行（actor 与 payload，payload 解成对象），按 seq。
func raAudit(e *apitest.Env, eventType string) []*py.OD {
	e.T.Helper()
	rows := e.Values("SELECT actor, payload::text FROM audit_events WHERE event_type = $1 ORDER BY seq", eventType)
	out := make([]*py.OD, 0, len(rows))
	for _, row := range rows {
		out = append(out, py.NewOD("actor", row[0], "payload", runPayload(e, row[1])))
	}
	return out
}

// raWantAudit：审计行（actor 与载荷）与期望逐行相同（对象不看键序）。
func raWantAudit(t *testing.T, what string, got []*py.OD, want ...*py.OD) {
	t.Helper()
	if len(got) != len(want) {
		t.Errorf("%s：有 %d 行，应为 %d 行", what, len(got), len(want))
		return
	}
	for i := range want {
		if !apitest.Eq(got[i], want[i]) {
			t.Errorf("%s：第 %d 行是 %s，应为 %s", what, i+1, py.Repr(got[i]), py.Repr(want[i]))
		}
	}
}

// raParse：应答里的 ISO8601 时间（UTC、Z 结尾）。
func raParse(t *testing.T, stamp string) time.Time {
	t.Helper()
	ts, err := time.Parse(time.RFC3339Nano, stamp)
	if err != nil {
		t.Fatalf("时间 %q 解析不了：%v", stamp, err)
	}
	return ts
}

// raWantRows：直接查库的行与期望逐行相同。
func raWantRows(t *testing.T, what string, got, want [][]any) {
	t.Helper()
	if !reflect.DeepEqual(got, want) {
		t.Errorf("%s：得到 %v，应为 %v", what, got, want)
	}
}

// raRequest：提交一条接入申请，断言确实新建了；返回申请。
func raRequest(e *apitest.Env, who, name string, extra *py.OD) *py.OD {
	e.T.Helper()
	data := raObj(e, raCall(e, http.MethodPost, "/v1/repo-access-requests", e.UserHeaders(who), raBody(name, extra)))
	if apitest.Val(data, "created") != true || apitest.Str(data, "status") != "pending" {
		e.T.Fatalf("接入申请没有新建：应为 created=true、status=pending，得到 %s", py.Repr(data))
	}
	return data
}

const rsSHA = "bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb"

// rsRepo：建 run 的请求体里的仓库。
var rsRepo = py.NewOD("provider", "atomgit", "full_name", "ohpcd/secret-demo")

// rsWithSecrets：引用了两把密钥的工作流——deploy_token 与 DEPLOY_TOKEN 是同一把，missing_one 是仓库里没有的。
const rsWithSecrets = `
on: [push, pull_request]
jobs:
  deploy:
    runs-on: ubuntu-latest
    env:
      TOKEN: ${{ secrets.deploy_token }}
    outputs:
      note: "used ${{ secrets.DEPLOY_TOKEN }}"
    steps:
      - run: echo "${{ secrets['missing_one'] }}"
      - run: echo done
`

// rsSecretPath：某仓库的密钥接口（列表）的路径；单把密钥的路径在它后面接 /名字。
func rsSecretPath(rid string) string {
	return "/v1/repo-access/" + rid + "/secrets"
}

// rsEvent：push 事件（Python 的 _event；over 里的键覆盖进来）。
func rsEvent(delivery string, over *py.OD) *py.OD {
	return runWith(py.NewOD("delivery_id", delivery, "name", "push", "ref", "refs/heads/main", "head_sha", rsSHA,
		"actor", "octocat", "write_access", true, "display_title", "feat: secrets"), over)
}

// rvSHA：样本里的提交号。
const rvSHA = "bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb"

// rvVariablePath：某仓库的变量接口（列表）的路径；单个变量的路径在它后面接 /名字。
func rvVariablePath(rid string) string {
	return "/v1/repo-access/" + rid + "/variables"
}

// rvEvent：push 事件（over 里的键覆盖进来）。
func rvEvent(delivery string, over *py.OD) *py.OD {
	return runWith(py.NewOD("delivery_id", delivery, "name", "push", "ref", "refs/heads/main", "head_sha", rvSHA,
		"actor", "octocat", "write_access", true, "display_title", "feat: variables"), over)
}

// tcrClaim：一次认领——验收夹具的 accClaim，加上认领应答的整个 data 与下发的任务级凭据（没下发时 credential 为空）。
type tcrClaim struct {
	*apitest.Claimed
	data       *py.OD
	credential string // 任务级凭据的明文；没下发时为空
	jti        string // 凭据里的签发编号
}

// wgListGroups：工位组列表。
func wgListGroups(e *apitest.Env) []*py.OD {
	e.T.Helper()
	data := apitest.OD(e.T, e.OK(wgGet(e, wgBase, e.UserHeaders(apitest.Admin)), 200), "工位组列表")
	return wgGroups(e.T, data)
}

func wgGroups(t *testing.T, data *py.OD) []*py.OD {
	t.Helper()
	items := apitest.List(t, data, "items")
	out := make([]*py.OD, 0, len(items))
	for _, item := range items {
		out = append(out, apitest.OD(t, item, "工位组"))
	}
	return out
}

// wgGroupEvents：系统链上与工位组有关的事件（按先后）。
func wgGroupEvents(e *apitest.Env) []*py.OD {
	e.T.Helper()
	rows := e.Values("SELECT event_type, actor, payload::text FROM audit_events " +
		"WHERE chain_id = 'system' AND event_type LIKE 'worker_group.%' ORDER BY seq")
	out := make([]*py.OD, 0, len(rows))
	for _, row := range rows {
		out = append(out, py.NewOD("event_type", row[0], "actor", row[1], "payload", runPayload(e, row[2])))
	}
	return out
}
