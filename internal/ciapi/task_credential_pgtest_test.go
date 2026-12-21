package ciapi_test

import (
	"github.com/OpenHarmonyPCDeveloper/ohpcd-kernel/control/apitest"
	"github.com/OpenHarmonyPCDeveloper/ohpcd-kernel/pgtest"
	"github.com/OpenHarmonyPCDeveloper/ohpcd-kernel/py"
	"net/http"
	"strconv"
	"strings"
	"testing"
	"time"
)

// 从内核的 task_credential_pgtest_test.go 挪来（归本功能包的测试，经接口层走 HTTP、真库）。

const (
	tcrIssued   = "task_credential.issued"
	tcrRevoked  = "task_credential.revoked"
	tcrRejected = "task_credential.rejected"

	tcrInvalid    = "auth_invalid_token"
	tcrExpired    = "auth_token_expired"
	tcrRevoked401 = "auth_token_revoked"
	tcrMismatch   = "task_credential_mismatch"
	tcrNotAllowed = "worker_token_not_allowed"
	tcrFencing    = "fencing_conflict"
)

// tcrRegister：登记工位的参数（验收夹具的 register 不带 protocol_version）。
type tcrRegister struct {
	protocol      string // Runner 协议版本；空串 = 不带这个键（按 1.0）
	capabilities  []any
	taskTypes     []any
	maxConcurrent int
}

// tcrRegister：经 HTTP 登记一个工位，拿到 worker_token。
func tcrRegisterOf(e *apitest.Env, hostname string, r tcrRegister) *apitest.Worker {
	e.T.Helper()
	body := py.NewOD("ticket_secret", e.Ticket(8), "hostname", hostname, "os", "linux", "capabilities", r.capabilities,
		"max_concurrent_tasks", apitest.Num(int64(r.maxConcurrent)), "version", apitest.Version, "isolation_level", "strong")
	if len(r.taskTypes) > 0 {
		body.Set("task_types", r.taskTypes)
	}
	if r.protocol != "" {
		body.Set("protocol_version", r.protocol)
	}
	data := apitest.OD(e.T, e.OK(e.Call(http.MethodPost, "/v1/runners/register", nil, body), 200), "register")
	if apitest.Str(data, "tenant_id") != apitest.DefaultTenant || apitest.Str(data, "worker_token") == "" {
		e.T.Fatalf("register 的应答不对")
	}
	return &apitest.Worker{Env: e, WorkerID: apitest.Str(data, "worker_id"), Token: apitest.Str(data, "worker_token"),
		Hostname: hostname, Isolation: "strong"}
}

func tcrClaimOf(w *apitest.Worker, t *testing.T) *tcrClaim {
	t.Helper()
	r := w.ClaimRaw()
	// 没领到时只报状态码与错误码：认领应答的原文里带凭据明文，不进失败信息
	if r.Status != 200 || r.Body == nil {
		t.Fatalf("工位 %s 应当领到任务，却得到 %d %s", w.Hostname, r.Status, tcrErrorCode(r))
	}
	c := w.Env.ParseClaim(r)
	if c == nil {
		t.Fatalf("工位 %s 应当领到任务，却没领到", w.Hostname)
	}
	out := &tcrClaim{Claimed: c, data: apitest.OD(t, apitest.Val(r.Body, "data"), "claim")}
	if issued := apitest.OptOD(out.data, "task_credential"); issued != nil {
		out.credential = apitest.Str(issued, "token")
		out.jti = apitest.Str(apitest.Claims(t, out.credential), "jti")
	}
	return out
}

// cred：任务级凭据的请求头——凭据，加上这一代任务的栅栏代数。
func (c *tcrClaim) cred() map[string]string {
	return map[string]string{"authorization": "Bearer " + c.credential, "x-ohpcd-fencing-token": strconv.FormatInt(c.Fencing, 10)}
}

// path：这条任务的任务级接口路径。
func (c *tcrClaim) path(suffix string) string { return "/v1/runners/tasks/" + c.TaskID + suffix }

// 取源码包：CI 作业的工位带任务级凭据取到接入层给的源码包；带工位令牌是 401 worker_token_not_allowed。
func TestTaskCredentialFetchesTheSourceArchive(t *testing.T) {
	e, _ := newSrcEnv(t, true)
	e.Svc.Credentials.TaskCredentialTTL = time.Duration(e.Svc.Settings.TaskCredentialTTLSeconds) * time.Second
	e.Srv.AuthenticateTask = e.Svc.AuthenticateTask
	w := tcrRegisterOf(e, "w-src", tcrRegister{protocol: "1.3", capabilities: []any{"linux", "shell"},
		taskTypes: []any{"ci.actions"}, maxConcurrent: 1})
	tag := strings.ReplaceAll(pgtest.NewIDOrPanic(), "-", "")[:8]
	run := runNew(e, srcPush("d-"+tag), srcCheckout, nil, py.NewOD("repo", py.NewOD("provider", "atomgit", "full_name", srcRepo)))
	c := tcrClaimOf(w, t)
	if first := apitest.Str(runJobs(t, run)[0], "task_id"); c.TaskID != first {
		t.Fatalf("认领到的应是这个 run 的作业")
	}
	path := "/v1/runners/tasks/" + c.TaskID + "/source/archive"
	e.Fail(e.Send(http.MethodGet, path, w.FencedHeaders(c.Fencing), nil, ""), 401, tcrNotAllowed)
	srcWantArchive(t, e.Send(http.MethodGet, path, c.cred(), nil, ""), "带任务级凭据取源码包")
}
