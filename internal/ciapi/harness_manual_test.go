package ciapi_test

import (
	"bytes"
	"fmt"
	"io"
	"net/http"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/OpenHarmonyPCDeveloper/ohpcd-kernel/control/apitest"
	"github.com/OpenHarmonyPCDeveloper/ohpcd-kernel/py"
)

func (t accTransport) RoundTrip(req *http.Request) (*http.Response, error) {
	body, err := io.ReadAll(req.Body)
	if err != nil {
		return nil, err
	}
	var headers [][2]string
	for name, values := range req.Header {
		for _, value := range values {
			headers = append(headers, [2]string{strings.ToLower(name), value})
		}
	}
	rec := apitest.Serve(t.e.Srv, req.Method, req.URL.Path, headers, body)
	return &http.Response{
		StatusCode:    rec.Code,
		Header:        rec.Header(),
		Body:          io.NopCloser(bytes.NewReader(rec.Body.Bytes())),
		Proto:         "HTTP/1.1",
		ProtoMajor:    1,
		ProtoMinor:    1,
		ContentLength: int64(rec.Body.Len()),
	}, nil
}

// wgGet / wgSend：不带请求体的请求（GET、DELETE）。
func wgGet(e *apitest.Env, path string, headers map[string]string) apitest.Resp {
	return e.Send(http.MethodGet, path, headers, nil, "")
}
func wgSend(e *apitest.Env, method, path string, headers map[string]string) apitest.Resp {
	return e.Send(method, path, headers, nil, "")
}

// tcrEnv：验收套件的环境，接上任务级凭据（与 app.go 的装配一致）。enforce 是总开关 task_credential_enforce。
func tcrEnv(t *testing.T, enforce bool) *apitest.Env {
	t.Helper()
	extra := map[string]string{}
	if !enforce {
		extra["OHPCD_CONTROL_TASK_CREDENTIAL_ENFORCE"] = "false"
	}
	e := newCIEnv(t, extra)
	e.Svc.Credentials.TaskCredentialTTL = time.Duration(e.Svc.Settings.TaskCredentialTTLSeconds) * time.Second
	e.Srv.AuthenticateTask = e.Svc.AuthenticateTask
	// 任务树也接上（与 app.go 的装配一致）。委派、交还工位、取子任务产物这三条接口在没有任务树时是接线错误，
	// 而且那个错误抛在事务里面：这里的用例要的是它们验过身份之后的真实应答，不要那种 500。

	return e
}

// tcrHeld：提交一个任务，让一台讲 1.3 的工位（并发 4）认领它；应答里必须带任务级凭据。
func tcrHeld(t *testing.T, e *apitest.Env, hostname string) (*apitest.Worker, *tcrClaim) {
	t.Helper()
	w := tcr13(e, hostname, 4)
	e.Submit(nil, nil)
	c := tcrClaimOf(w, t)
	if c.credential == "" {
		t.Fatalf("讲 1.3 的工位认领时应答里带 task_credential")
	}
	return w, c
}

// tcrErrorCode：失败信封的 error.code（不是失败信封时为空）。
func tcrErrorCode(r apitest.Resp) string {
	if errPart := apitest.OptOD(r.Body, "error"); errPart != nil {
		return apitest.Str(errPart, "code")
	}
	return ""
}

// wgTicket：管理员签一张注册票据（max_uses 缺省 8）。over 并进请求体；模型不认识的键被忽略（同 pydantic 的缺省）。
func wgTicket(e *apitest.Env, over *py.OD) *py.OD {
	e.T.Helper()
	return apitest.OD(e.T, e.OK(e.Call(http.MethodPost, "/v1/runners/join-tickets", e.UserHeaders(apitest.Admin),
		runWith(py.NewOD("max_uses", apitest.Num(8)), over)), 200), "注册票据")
}

// wgRegisterWith：凭一张票据登记一个认 ci.actions 的工位，返回登记应答。
func wgRegisterWith(e *apitest.Env, secret, hostname string, slots int) *py.OD {
	e.T.Helper()
	body := py.NewOD("ticket_secret", secret, "hostname", hostname, "os", "linux",
		"capabilities", []any{"linux", "shell"}, "max_concurrent_tasks", apitest.Num(int64(slots)),
		"version", "wg-test", "isolation_level", "strong", "task_types", []any{"ci.actions"})
	return apitest.OD(e.T, e.OK(e.Call(http.MethodPost, "/v1/runners/register", nil, body), 200), "登记的应答")
}

// wgPush：push 事件（投递号全文件共用一个计数器）。
func wgPush(e *apitest.Env) *py.OD {
	n := wgDelivery.Add(1)
	return py.NewOD("delivery_id", fmt.Sprintf("d-wg-%d", n), "name", "push", "ref", "refs/heads/main",
		"head_sha", wgSHA, "actor", "octocat", "write_access", true, "display_title", "feat: groups")
}

// tcr13：登记一台讲协议 1.3 的工位（验收夹具的能力，并发 n）。
func tcr13(e *apitest.Env, hostname string, maxConcurrent int) *apitest.Worker {
	e.T.Helper()
	return tcrRegisterOf(e, hostname, tcrRegister{protocol: "1.3", capabilities: apitest.Caps, maxConcurrent: maxConcurrent})
}

var wgDelivery atomic.Int64
