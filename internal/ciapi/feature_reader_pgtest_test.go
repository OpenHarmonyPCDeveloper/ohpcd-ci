package ciapi_test

import (
	"github.com/OpenHarmonyPCDeveloper/ohpcd-kernel/control"
	"github.com/OpenHarmonyPCDeveloper/ohpcd-kernel/control/api"
	"github.com/OpenHarmonyPCDeveloper/ohpcd-kernel/control/apitest"
	"github.com/OpenHarmonyPCDeveloper/ohpcd-kernel/control/repos"
	"github.com/OpenHarmonyPCDeveloper/ohpcd-kernel/pgtest"
	"github.com/OpenHarmonyPCDeveloper/ohpcd-kernel/py"
	pgx "github.com/jackc/pgx/v5"
	"net/http"
	"testing"
)

// 从内核的 feature_reader_pgtest_test.go 挪来（归本功能包的测试，经接口层走 HTTP、真库）。

func TestRunReader_WithoutAFeatureThePublicRoutesAnswerNoRuns(t *testing.T) {
	e, fake := newMDEnv(t)
	fake.visibility["org/open"] = "public"
	fake.addRepo("org/open", map[string]string{mdRelease: mdManual})
	open := mdConnected(e, apitest.Plain, "org/open")
	runID := apitest.Str(mdDispatchFirst(e, open, apitest.Plain, py.NewOD("inputs", mdReleaseInputs())), "run_id")
	// 触发出来的构建带着作业（取一个作业的编号，等会儿取它的日志）
	var jobID string
	if err := control.InTx(e.Ctx, e.DB.Pool, func(tx pgx.Tx) error {
		run, err := ciOf(e).Runs.GetRun(e.Ctx, tx, runID, nil, nil)
		if err != nil {
			return err
		}
		jobs, _ := run.Get("jobs")
		list, _ := jobs.([]any)
		if len(list) == 0 {
			t.Fatalf("刚触发的构建应当带着作业：%s", py.Repr(run))
		}
		jobID = apitest.Str(apitest.OD(t, list[0], "jobs[0]"), "job_id")
		return nil
	}); err != nil {
		t.Fatal(err)
	}

	// 处理器看到的服务与夹具的只差一处：没有登记任何功能包（读取入口与构建情况都由功能包登记），仓库服务也是没有
	// 登记过构建情况的一份
	bare := api.Services{Pool: e.Svc.Pool, Settings: e.Svc.Settings, Scheduler: e.Svc.Scheduler,
		Registry: e.Svc.Registry, Approval: e.Svc.Approval, Credentials: e.Svc.Credentials,
		ArtifactDir: e.Svc.ArtifactDir,
		Repos: &repos.Service{Registry: e.Svc.Registry, Credential: e.Svc.Credentials,
			DefaultTenantID: e.Svc.Repos.DefaultTenantID, PlatformAdmins: e.Svc.Repos.PlatformAdmins}}
	bareSrv := &api.Server{Auth: e.Auth, Ping: e.Srv.Ping, AuthenticateWorker: e.Srv.AuthenticateWorker,
		AuthenticateScoped: e.Srv.AuthenticateScoped, Handlers: api.NewHandlers(&bare), Routes: bare.FeatureRoutes()}
	get := func(path string, headers map[string]string) apitest.Resp {
		return apitest.SendTo(bareSrv, http.MethodGet, path, headers, nil, "")
	}
	anonymous := func(path string) apitest.Resp { return get(path, nil) }

	// 目录：仓库还在，构建次数是 0，没有最近一次构建
	listed := apitest.OD(t, e.OK(anonymous("/v1/public/repos"), http.StatusOK), "没有功能包时的公开仓库目录")
	apitest.Want(t, "没有功能包时的公开仓库目录", listed, py.NewOD("items", []any{py.NewOD(
		"repo_id", open, "provider", "atomgit", "full_name", "org/open",
		"last_run_status", nil, "last_run_conclusion", nil, "last_run_created_at", nil, "run_count", apitest.Num(0))},
		"total", apitest.Num(1)))
	// 构建列表：空的
	runsList := apitest.OD(t, e.OK(anonymous("/v1/public/repos/"+open+"/runs"), http.StatusOK), "没有功能包时的构建列表")
	apitest.Want(t, "没有功能包时的构建列表（分页两项之外）", raWithout(runsList, "limit", "offset"),
		py.NewOD("items", []any{}, "total", apitest.Num(0)))

	// 详情与日志：404，与构建真的不存在时一字不差
	missingRun := pgtest.NewID(t)
	ciWantHidden(t, "没有功能包时的构建详情", anonymous("/v1/public/runs/"+runID),
		anonymous("/v1/public/runs/"+missingRun), runID, missingRun)
	e.Fail(anonymous("/v1/public/runs/"+runID+"/jobs/"+jobID+"/log"), http.StatusNotFound, "not_found")
	// 登录后取作业日志的那条是 CI 功能包登记的路由（feature_ci.go）：没有功能包时没有这条路由，路由器回 404
	if got := get("/v1/runs/"+runID+"/jobs/"+jobID+"/log", e.UserHeaders(apitest.Plain)).Status; got != http.StatusNotFound {
		t.Fatalf("没有功能包时登录后取作业日志应是 404（没有这条路由），实际 %d", got)
	}
}
