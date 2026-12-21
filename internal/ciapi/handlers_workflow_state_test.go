package ciapi

// 工作流的停用 / 启用那条路由（PUT /v1/repo-access/{repo_id}/workflows/state）怎么接可见范围与参数校验
// （原实现的单元测试里 TestWorkflowStateRoute 的移植；不连库、不联网）。夹具同
// handlers_dispatch_test.go；停用的工作流在列出工作流、手动触发两条路由上的表现是那两个测试里的子测试。

import (
	"github.com/OpenHarmonyPCDeveloper/ohpcd-kernel/control/api"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/OpenHarmonyPCDeveloper/ohpcd-kernel/control/domain"
	"github.com/OpenHarmonyPCDeveloper/ohpcd-kernel/py"
)

// dsStateBody：停用 / 启用的请求体（workflow_path=ci.yml、state=disabled_manually）；over 成对给出要改的键与值。
func dsStateBody(over ...any) []byte {
	body := py.NewOD("workflow_path", dsCI, "state", "disabled_manually")
	for i := 0; i+1 < len(over); i += 2 {
		body.Set(over[i].(string), over[i+1])
	}
	text, err := py.Dumps(body)
	if err != nil {
		panic(err)
	}
	return []byte(text)
}

// dsPut：发一个 PUT。带了请求体就按 JSON 发（Content-Type: application/json，同 httpx 的 json=）。
func dsPut(srv *api.Server, path, authorization string, body []byte) *httptest.ResponseRecorder {
	headers := dsHeaders(authorization)
	if len(body) > 0 {
		headers = append(headers, [2]string{"content-type", "application/json"})
	}
	return serve(srv, http.MethodPut, path, headers, body)
}

func TestWorkflowStateRoute(t *testing.T) {
	who := dsActorsOf(t)
	statePath := "/v1/repo-access/" + dsRepo + "/workflows/state"

	t.Run("申请人用她自己的名字停用", func(t *testing.T) {
		e := newDispatchEnv(t, nil, dsStubService)
		reply := dsWant(t, dsPut(e.srv, statePath, who.alice, dsStateBody()), 200, "")
		want := `{"repo_id":"` + dsRepo + `","workflow_path":"` + dsCI +
			`","state":"disabled_manually","updated_by":"alice","updated_at":"2026-12-07T12:00:00Z"}`
		if got := dsJSON(t, reply.data); got != want {
			t.Errorf("应答是 %s", got)
		}
		if e.seen["set"] != dsRepo+"|"+dsCI+"|disabled_manually|alice|alice" {
			t.Errorf("查库的实参：%q", e.seen["set"])
		}
	})

	t.Run("管理员与服务令牌可以改任何仓库", func(t *testing.T) {
		for _, c := range []struct{ name, auth, actor, viewer string }{
			{"admin", who.admin, "admin", "<nil>"}, {"service", who.service, "service:ingress", "<nil>"},
		} {
			e := newDispatchEnv(t, nil, dsStubService)
			reply := dsWant(t, dsPut(e.srv, "/v1/repo-access/"+dsOtherRepo+"/workflows/state", c.auth,
				dsStateBody("state", "active")), 200, "")
			if got, _ := reply.data.Get("state"); got != "active" {
				t.Errorf("%s：应答里的 state 是 %v", c.name, got)
			}
			if got, present := reply.data.Get("updated_by"); !present || got != nil {
				t.Errorf("%s：启用之后应答里的 updated_by 应为 null，得到 %v（在不在：%v）", c.name, got, present)
			}
			if e.seen["set"] != dsOtherRepo+"|"+dsCI+"|active|"+c.viewer+"|"+c.actor {
				t.Errorf("%s：查库的实参：%q", c.name, e.seen["set"])
			}
		}
	})

	t.Run("别人的仓库是 404", func(t *testing.T) {
		for _, c := range []struct{ auth, repo string }{
			{who.bob, dsRepo}, {who.alice, dsOtherRepo}, {who.alice, dsGhost},
		} {
			e := newDispatchEnv(t, nil, dsStubService)
			dsWant(t, dsPut(e.srv, "/v1/repo-access/"+c.repo+"/workflows/state", c.auth, dsStateBody()), 404, domain.CodeNotFound)
		}
	})

	t.Run("不带令牌是 401", func(t *testing.T) {
		e := newDispatchEnv(t, nil, dsStubService)
		dsWant(t, dsPut(e.srv, statePath, "", dsStateBody()), 401, domain.CodeAuthRequired)
	})

	t.Run("请求体不合法是 422，且什么都不查", func(t *testing.T) {
		for _, c := range []struct {
			patch []any
			why   string
		}{
			{[]any{"workflow_path", "ci.yml"}, "workflow_path"},                      // 不在 .github/workflows/ 下
			{[]any{"workflow_path", ".github/workflows/../ci.yml"}, "workflow_path"}, //
			{[]any{"workflow_path", ".github/workflows/ci.txt"}, "workflow_path"},    //
			{[]any{"workflow_path", nil}, "workflow_path"},                           //
			{[]any{"state", "disabled"}, "state"},                                    // 只有 GitHub 的那两个叫法
			{[]any{"state", "DISABLED"}, "state"},                                    //
			{[]any{"state", nil}, "state"},                                           //
		} {
			e := newDispatchEnv(t, nil, dsStubService)
			reply := dsWant(t, dsPut(e.srv, statePath, who.alice, dsStateBody(c.patch...)), 422, domain.CodeValidation)
			if !strings.Contains(reply.message, c.why) {
				t.Errorf("%v：文案是 %q，应含 %q", c.patch, reply.message, c.why)
			}
			e.dsNotSeen(t, "set")
		}
	})

	t.Run("调用方给不了的字段写了也不起作用", func(t *testing.T) {
		// 改状态的人由控制面定：请求体里写了 updated_by 也不起作用。
		e := newDispatchEnv(t, nil, dsStubService)
		dsWant(t, dsPut(e.srv, statePath, who.alice, dsStateBody("updated_by", "admin")), 200, "")
		if !strings.HasSuffix(e.seen["set"], "|alice") {
			t.Errorf("查库的实参：%q", e.seen["set"])
		}
	})

	t.Run("下游的错误码原样出去", func(t *testing.T) {
		for _, c := range []struct {
			err    error
			status int
			code   string
		}{
			{domain.Validation("workflow_path 不能是绝对路径"), 422, domain.CodeValidation},
			{domain.Conflict("仓库已停用或已到期").WithCode("repository_not_active"), 409, "repository_not_active"},
		} {
			e := newDispatchEnv(t, nil, dsStubService)
			e.setStateErr = c.err
			reply := dsWant(t, dsPut(e.srv, statePath, who.alice, dsStateBody()), c.status, c.code)
			if !strings.Contains(reply.message, c.err.Error()) {
				t.Errorf("文案是 %q，应含 %q", reply.message, c.err.Error())
			}
		}
	})
}
