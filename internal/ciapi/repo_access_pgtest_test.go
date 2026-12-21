package ciapi_test

import (
	"github.com/OpenHarmonyPCDeveloper/ohpcd-kernel/control/apitest"
	"github.com/OpenHarmonyPCDeveloper/ohpcd-kernel/py"
	"net/http"
	"strings"
	"testing"
)

// 从内核的 repo_access_pgtest_test.go 挪来（归本功能包的测试，经接口层走 HTTP、真库）。

// newRAEnv：验收套件的环境 + 接入层的服务令牌（沿用 run 用例那一枚，名字 ingress）+ 接入地址前缀；
// 另给 bob 签一枚令牌。
func newRAEnv(t *testing.T) *apitest.Env {
	t.Helper()
	e := newCIEnv(t, map[string]string{
		"OHPCD_CONTROL_SERVICE_TOKENS":   "ingress:" + runSvcToken,
		"OHPCD_CONTROL_WEBHOOK_BASE_URL": raBaseURL,
	})
	e.Tokens[raBob] = apitest.MakeToken(t, raBob, apitest.PortalSecret, 3600)
	return e
}

// raCall：带 JSON 请求体的请求（body 为 nil 时不带请求体）。
func raCall(e *apitest.Env, method, path string, headers map[string]string, body *py.OD) apitest.Resp {
	if body == nil {
		return e.Send(method, path, headers, nil, "")
	}
	return e.Call(method, path, headers, body)
}

// raObj：成功信封（200）里是对象的 data。
func raObj(e *apitest.Env, r apitest.Resp) *py.OD {
	e.T.Helper()
	return apitest.OD(e.T, raData(e, r), "应答的 data")
}

// raConnected：申请 + 管理员批准；返回申请人视角的仓库接入。
func raConnected(e *apitest.Env, who, name string, extra *py.OD) *py.OD {
	e.T.Helper()
	req := raRequest(e, who, name, extra)
	decided := raObj(e, raCall(e, http.MethodPost,
		"/v1/repo-access-requests/"+apitest.Str(req, "request_id")+"/decide", e.UserHeaders(apitest.Admin), py.NewOD("approve", true)))
	return raObj(e, raCall(e, http.MethodGet, "/v1/repo-access/"+apitest.Str(decided, "repo_id"), e.UserHeaders(who), nil))
}

// raNewRun：以接入层身份给 ohpcd/level 建一个 run。
func raNewRun(t *testing.T, e *apitest.Env, event *py.OD) *py.OD {
	t.Helper()
	data := runData(e, runCreate(e, event, runBoth, svcHeaders(e),
		py.NewOD("repo", py.NewOD("provider", "atomgit", "full_name", "ohpcd/level"))))
	if apitest.Val(data, "created") != true {
		t.Fatalf("run 没有建出来：%s", py.Repr(data))
	}
	return apitest.OD(t, apitest.Val(data, "run"), "run")
}

// raRunLevels：run_id → 这个 run 的作业任务的隔离要求（作业任务的幂等键 = run:<run_id>:<作业 id>）。
func raRunLevels(e *apitest.Env) map[string]string {
	e.T.Helper()
	out := map[string]string{}
	for _, row := range e.Values("SELECT idempotency_key, isolation_requirement FROM tasks WHERE idempotency_key LIKE 'run:%'") {
		parts := strings.Split(accText(e.T, row[0], "幂等键"), ":")
		out[parts[1]] = accText(e.T, row[1], "隔离要求")
	}
	return out
}

func TestRA8_RunJobsTakeTheRepositoryIsolationLevel(t *testing.T) {
	e := newRAEnv(t)
	repo := raConnected(e, apitest.Plain, "ohpcd/level", nil)
	// 缺省：strong（与多仓接入之前一致）
	plain := raNewRun(t, e, runPush("d-r1", nil))
	if apitest.Str(plain, "status") != "queued" {
		t.Fatalf("run 的状态 = %s，应为 queued", apitest.Str(plain, "status"))
	}
	apitest.Want(t, "作业任务的隔离要求", raRunLevels(e), map[string]string{apitest.Str(plain, "run_id"): "strong"})
	// 管理员把这个仓库调低后：受信任的 push 用仓库的级别（调低之前先有一台能接降级任务的工位）
	raPublicMachine(e, "host-public-ra8")
	raObj(e, raCall(e, http.MethodPatch, "/v1/repo-access/"+apitest.Str(repo, "repo_id"), e.UserHeaders(apitest.Admin),
		py.NewOD("min_isolation_level", "workspace")))
	lowered := raNewRun(t, e, runPush("d-r2", nil))
	apitest.Want(t, "作业任务的隔离要求", raRunLevels(e), map[string]string{
		apitest.Str(plain, "run_id"): "strong", apitest.Str(lowered, "run_id"): "workspace",
	})
	// 需要人工放行的运行（fork PR）不受影响：放行后仍是 strong
	fork := raNewRun(t, e, runPull("d-r3", py.NewOD("fork", true, "actor", "octocat")))
	if apitest.Str(fork, "status") != "action_required" {
		t.Fatalf("fork PR 的 run 状态 = %s，应为 action_required", apitest.Str(fork, "status"))
	}
	approved := raObj(e, raCall(e, http.MethodPost, "/v1/runs/"+apitest.Str(fork, "run_id")+"/approve", e.UserHeaders(apitest.Admin), nil))
	if apitest.Str(approved, "status") != "queued" {
		t.Fatalf("放行后的 run 状态 = %s，应为 queued", apitest.Str(approved, "status"))
	}
	apitest.Want(t, "作业任务的隔离要求", raRunLevels(e), map[string]string{
		apitest.Str(plain, "run_id"): "strong", apitest.Str(lowered, "run_id"): "workspace", apitest.Str(fork, "run_id"): "strong",
	})
}
