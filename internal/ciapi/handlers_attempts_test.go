package ciapi

// 重新运行那条路由（POST /v1/runs/{run_id}/attempts）与带 attempt 的详情 / 作业列表怎么接可见范围与参数
// （不连库、不联网）。
//
// 服务函数换成桩：这里只盯路由层自己的事——谁调得到、换算出的 viewer 与 actor 是什么、范围与作业是否原样传下去、
// 查询参数 attempt 怎么解析。真服务函数在碰数据库之前就挡下的那几条判定也在这里走一遍：会话给的是 nil，
// 碰了库就会抛异常、被记成失败。真 PG 上的端到端在 runs 包的 service_rerun_pgtest_test.go。

import (
	"context"
	"encoding/json"
	"github.com/OpenHarmonyPCDeveloper/ohpcd-kernel/control/api"
	"net/http"
	"strconv"
	"strings"
	"testing"

	"github.com/jackc/pgx/v5"

	"github.com/OpenHarmonyPCDeveloper/ohpcd-ci/internal/control/runs"
	"github.com/OpenHarmonyPCDeveloper/ohpcd-kernel/control/domain"
	"github.com/OpenHarmonyPCDeveloper/ohpcd-kernel/control/repos"
	"github.com/OpenHarmonyPCDeveloper/ohpcd-kernel/py"
)

// raPathIDNotFoundText：路径里的编号不是 UUID 写法时，请求管线固定回的文案——不回显请求里的原样
// （与内核 server.go 里的那条常量相同；那个常量在内核的包外看不到）。
const raPathIDNotFoundText = "resource not found"

// raOneJob：范围是 job 时指定的那个作业。
const raOneJob = "12121212-1212-4121-8121-121212121212"

// attemptEnv：处理器 + 记调用的桩。seen 是重新运行那一步收到的实参，reads 是详情 / 作业列表收到的实参（按先后）。
type attemptEnv struct {
	srv   *api.Server
	seen  map[string]string
	reads []string
}

// newAttemptEnv：管理员名单里只有 admin，令牌表里有 ingress 这一枚。stub = false 时用真的服务函数（会话是 nil）。
func newAttemptEnv(t *testing.T, stub bool) *attemptEnv {
	t.Helper()
	auth := testAuth(t, map[string]string{
		"OHPCD_CONTROL_ADMIN_USERNAMES": "admin",
		"OHPCD_CONTROL_SERVICE_TOKENS":  "ingress:" + dsSvcToken,
	})
	e := &attemptEnv{seen: map[string]string{}}
	svc := &api.Services{Settings: auth.Settings, Repos: &repos.Service{}}
	h := newHandlers(api.NewHandlerBase(svc), &Services{Runs: &runs.Service{}})
	h.attemptTx = func(_ context.Context, fn func(pgx.Tx) error) error { return fn(nil) }
	if stub {
		// dsDone 属于 alice 的仓库：别人的仓库对她按不存在回答；管理员与服务令牌（viewer 为 nil）看全部
		h.attemptStore = &attemptStore{
			rerunRun: func(_ context.Context, _ pgx.Tx, runID, actor string, viewer *string, scope string, jobID *string) (*py.OD, error) {
				e.seen["rerun"] = runID + "|" + actor + "|" + dsViewer(viewer) + "|" + scope + "|" + dsRef(jobID)
				if viewer != nil && *viewer != "alice" {
					return nil, domain.NotFound("run not found: " + runID)
				}
				if runID == dsRunning {
					return nil, domain.Conflict("run 还没结束").WithCode("run_not_completed")
				}
				return py.NewOD("run_id", runID, "run_attempt", json.Number("2"), "status", "queued", "jobs", []any{}), nil
			},
			getRun: func(_ context.Context, _ pgx.Tx, runID string, viewer *string, attempt *int64) (*py.OD, error) {
				e.reads = append(e.reads, "run|"+runID+"|"+dsViewer(viewer)+"|"+dsAttempt(attempt))
				return py.NewOD("run_id", runID, "run_attempt", dsAttemptNumber(attempt)), nil
			},
			listJobs: func(_ context.Context, _ pgx.Tx, runID string, viewer *string, attempt *int64) ([]any, error) {
				e.reads = append(e.reads, "jobs|"+runID+"|"+dsViewer(viewer)+"|"+dsAttempt(attempt))
				return []any{py.NewOD("key", "build", "attempt", json.Number("1"))}, nil
			},
		}
	}
	e.srv = newTestServer(t, auth, svc, h)
	e.srv.OnPanic = func(_ *http.Request, v any) {
		t.Helper()
		t.Errorf("处理器抛了没预料到的异常：%v", v)
	}
	return e
}

// dsAttempt / dsAttemptNumber：查询参数 attempt 换成文字 / 应答里的值（nil = 没给，即最新一次尝试）。
func dsAttempt(attempt *int64) string {
	if attempt == nil {
		return "<nil>"
	}
	return strconv.FormatInt(*attempt, 10)
}

func dsAttemptNumber(attempt *int64) any {
	if attempt == nil {
		return nil
	}
	return json.Number(strconv.FormatInt(*attempt, 10))
}

// ─────────────────────────────────────────────────────────────
// POST /v1/runs/{run_id}/attempts（重新运行 = 同一次运行多出一次尝试）
// ─────────────────────────────────────────────────────────────

func TestRerunAttemptRoute(t *testing.T) {
	who := dsActorsOf(t)
	const donePath = "/v1/runs/" + dsDone + "/attempts"
	// 重新运行之后拿回的还是同一次运行，只是多了一次尝试
	const again = `{"run_id":"` + dsDone + `","run_attempt":2,"status":"queued","jobs":[]}`

	t.Run("申请人重新运行，拿回的是同一次运行", func(t *testing.T) {
		e := newAttemptEnv(t, true)
		reply := dsWant(t, dsPost(e.srv, donePath, who.alice, nil), 200, "")
		if got := dsJSON(t, reply.data); got != `{"run":`+again+`}` {
			t.Errorf("应答是 %s", got)
		}
		if e.seen["rerun"] != dsDone+"|alice|alice|all|<nil>" {
			t.Errorf("服务函数收到的实参：%v", e.seen)
		}
	})

	t.Run("空请求体就是全部作业", func(t *testing.T) {
		e := newAttemptEnv(t, true)
		dsWant(t, dsPost(e.srv, donePath, who.alice, []byte(`{}`)), 200, "")
		if e.seen["rerun"] != dsDone+"|alice|alice|all|<nil>" {
			t.Errorf("服务函数收到的实参：%v", e.seen)
		}
	})

	t.Run("范围与作业原样传下去", func(t *testing.T) {
		for _, c := range []struct{ body, want string }{
			{`{"scope":"failed"}`, "failed|<nil>"},
			{`{"scope":"all"}`, "all|<nil>"},
			{`{"scope":"job","job_id":"` + raOneJob + `"}`, "job|" + raOneJob},
		} {
			e := newAttemptEnv(t, true)
			dsWant(t, dsPost(e.srv, donePath, who.alice, []byte(c.body)), 200, "")
			if got := e.seen["rerun"]; got != dsDone+"|alice|alice|"+c.want {
				t.Errorf("%s：服务函数收到的实参是 %q，范围与作业应为 %q", c.body, got, c.want)
			}
		}
	})

	t.Run("管理员与服务令牌可以重新运行", func(t *testing.T) {
		for _, c := range []struct{ name, auth, actor string }{{"admin", who.admin, "admin"}, {"service", who.service, "service:ingress"}} {
			e := newAttemptEnv(t, true)
			dsWant(t, dsPost(e.srv, donePath, c.auth, nil), 200, "")
			if e.seen["rerun"] != dsDone+"|"+c.actor+"|<all>|all|<nil>" {
				t.Errorf("%s：服务函数收到的实参：%v", c.name, e.seen)
			}
		}
	})

	t.Run("别人的 run 是 404", func(t *testing.T) {
		e := newAttemptEnv(t, true)
		dsWant(t, dsPost(e.srv, donePath, who.bob, nil), 404, domain.CodeNotFound)
	})

	t.Run("不带令牌是 401", func(t *testing.T) {
		e := newAttemptEnv(t, true)
		dsWant(t, dsPost(e.srv, donePath, "", nil), 401, domain.CodeAuthRequired)
	})

	t.Run("还没结束的 run 是 409", func(t *testing.T) {
		e := newAttemptEnv(t, true)
		dsWant(t, dsPost(e.srv, "/v1/runs/"+dsRunning+"/attempts", who.alice, nil), 409, "run_not_completed")
	})

	t.Run("说不通的范围在碰数据库之前就是 422", func(t *testing.T) {
		const oneJob = `"job_id":"` + raOneJob + `"`
		for _, c := range []struct{ body, why string }{
			{`{"scope":"everything"}`, "scope 必须是"},
			{`{"scope":"job"}`, "必须给 job_id"},
			{`{"scope":"all",` + oneJob + `}`, "不能给 job_id"},
			{`{"scope":"failed",` + oneJob + `}`, "不能给 job_id"},
		} {
			e := newAttemptEnv(t, false)
			reply := dsWant(t, dsPost(e.srv, donePath, who.admin, []byte(c.body)), 422, domain.CodeValidation)
			if !strings.Contains(reply.message, c.why) {
				t.Errorf("%s：文案是 %q，应含 %q", c.body, reply.message, c.why)
			}
			if len(e.reads) != 0 {
				t.Errorf("%s：不该读库", c.body)
			}
		}
	})

	t.Run("请求体的形状不对是 422", func(t *testing.T) {
		e := newAttemptEnv(t, false)
		dsWant(t, dsPost(e.srv, donePath, who.admin, []byte(`{"scope":3}`)), 422, domain.CodeValidation)
	})

	// 路径里的编号不是 UUID 写法时请求管线直接回 404，不进端点
	t.Run("run 号不是 UUID 是 404", func(t *testing.T) {
		e := newAttemptEnv(t, false)
		reply := dsWant(t, dsPost(e.srv, "/v1/runs/not-a-uuid/attempts", who.admin, nil), 404, domain.CodeNotFound)
		if reply.message != raPathIDNotFoundText {
			t.Errorf("文案是 %q，应为固定的 %q", reply.message, raPathIDNotFoundText)
		}
	})
}

// ─────────────────────────────────────────────────────────────
// GET /v1/runs/{run_id} 与 GET /v1/runs/{run_id}/jobs 的 ?attempt=
// ─────────────────────────────────────────────────────────────

func TestAttemptQueryParameter(t *testing.T) {
	who := dsActorsOf(t)
	e := newAttemptEnv(t, true)
	const base = "/v1/runs/" + dsDone

	reply := dsWant(t, dsGet(e.srv, base+"?attempt=2", who.alice), 200, "")
	if got := dsJSON(t, reply.data); got != `{"run_id":"`+dsDone+`","run_attempt":2}` {
		t.Errorf("详情是 %s", got)
	}
	reply = dsWant(t, dsGet(e.srv, base+"/jobs?attempt=1", who.alice), 200, "")
	if got := dsJSON(t, reply.data); got != `{"items":[{"key":"build","attempt":1}]}` {
		t.Errorf("作业列表是 %s", got)
	}
	want := []string{"run|" + dsDone + "|alice|2", "jobs|" + dsDone + "|alice|1"}
	if len(e.reads) != len(want) || e.reads[0] != want[0] || e.reads[1] != want[1] {
		t.Errorf("服务函数收到的实参：%v，应为 %v", e.reads, want)
	}

	// 不给就是最新一次尝试
	dsWant(t, dsGet(e.srv, base, who.alice), 200, "")
	if last := e.reads[len(e.reads)-1]; last != "run|"+dsDone+"|alice|<nil>" {
		t.Errorf("不给 attempt 时服务函数收到的实参是 %q", last)
	}

	for _, url := range []string{"?attempt=0", "/jobs?attempt=0", "?attempt=x", "/jobs?attempt=1.5"} {
		dsWant(t, dsGet(e.srv, base+url, who.alice), 422, domain.CodeValidation)
	}
}
