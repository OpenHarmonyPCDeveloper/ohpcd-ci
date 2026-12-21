package ciapi_test

// 公开的构建汇总接口（GET /v1/public/runs/summary）的 HTTP 用例。服务层的对应用例在 runs 包的 run_summary_pgtest_test.go。

import (
	"net/http"
	"testing"

	pgx "github.com/jackc/pgx/v5"

	"github.com/OpenHarmonyPCDeveloper/ohpcd-kernel/control"
	"github.com/OpenHarmonyPCDeveloper/ohpcd-kernel/control/apitest"
	"github.com/OpenHarmonyPCDeveloper/ohpcd-kernel/pgtest"
	"github.com/OpenHarmonyPCDeveloper/ohpcd-kernel/py"
)

// 一个窗口的数字（应答正文解出来的形状：整数是 json.Number）：over 里给了的项按给的值（键与值成对），其余是 0、成功率是空。
func summaryWindow(over ...any) *py.OD {
	keys := []string{"runs", "completed", "success", "failure", "cancelled", "timed_out", "startup_failure", "skipped",
		"in_progress", "queued", "action_required"}
	args := make([]any, 0, 2*len(keys)+2)
	for _, k := range keys {
		args = append(args, k, apitest.Num(0))
	}
	od := py.NewOD(append(args, "success_rate", nil)...)
	for i := 0; i+1 < len(over); i += 2 {
		od.Set(over[i].(string), apitest.Num(over[i+1].(int64)))
	}
	return od
}

// TestCIPortal_AnonymousRunsSummaryCountsListedRepositoriesOnly：
//   - 匿名可取，不要登录；应答里只有生成时间与三个窗口，每个窗口十二个数，不带仓库名；
//   - 只算对外展示的仓库：平台上是私有的仓库的构建不算；负责人关掉对外展示之后也不算；
//   - 工位认领了作业的任务之后，这次构建从「排队中」挪到「进行中」。
func TestCIPortal_AnonymousRunsSummaryCountsListedRepositoriesOnly(t *testing.T) {
	e, fake := newMDEnv(t)
	fake.visibility["org/open"] = "public"
	fake.addRepo("org/open", map[string]string{mdRelease: mdManual})
	fake.visibility["org/secret"] = "private"
	fake.addRepo("org/secret", map[string]string{mdRelease: mdManual})
	open := mdConnected(e, apitest.Plain, "org/open")
	secret := mdConnected(e, mdBob, "org/secret")
	anonymous := func() *py.OD {
		return apitest.OD(t, e.OK(e.Send(http.MethodGet, "/v1/public/runs/summary", nil, nil, ""), 200), "公开的构建汇总")
	}
	windows := func() map[string]*py.OD {
		data := anonymous()
		ciWantKeys(t, "公开的构建汇总", data, "generated_at", "windows")
		raParse(t, apitest.Str(data, "generated_at"))
		all := apitest.OD(t, apitest.Val(data, "windows"), "windows")
		ciWantKeys(t, "三个窗口", all, "24h", "7d", "all")
		out := map[string]*py.OD{}
		for _, name := range []string{"24h", "7d", "all"} {
			w := apitest.OD(t, apitest.Val(all, name), "窗口 "+name)
			ciWantKeys(t, "窗口 "+name, w, "runs", "completed", "success", "failure", "cancelled", "timed_out",
				"startup_failure", "skipped", "in_progress", "queued", "action_required", "success_rate")
			out[name] = w
		}
		return out
	}
	inputs := py.NewOD("inputs", mdReleaseInputs())
	openRun := apitest.Str(mdDispatchFirst(e, open, apitest.Plain, inputs), "run_id")
	mdDispatchFirst(e, secret, mdBob, inputs)

	// 两次构建都在排队，只有对外展示的仓库的那一次算进来；三个窗口里都看得见它
	for name, w := range windows() {
		apitest.Want(t, "窗口 "+name, w, summaryWindow("runs", int64(1), "queued", int64(1)))
	}

	// 负责人关掉对外展示：什么都不算了
	e.OK(ciSend(e, http.MethodPut, ciBase(open)+"/visibility", apitest.Plain, py.NewOD("public_listing", false)), 200)
	for name, w := range windows() {
		apitest.Want(t, "关掉对外展示之后的窗口 "+name, w, summaryWindow())
	}

	// 重新开出来；登记一台工位，认领这次构建的作业：构建从「排队中」挪到「进行中」
	e.OK(ciSend(e, http.MethodPut, ciBase(open)+"/visibility", apitest.Plain, py.NewOD("public_listing", true)), 200)
	detail := apitest.OD(t, e.OK(e.Send(http.MethodGet, "/v1/public/runs/"+openRun, nil, nil, ""), 200), "匿名的构建详情")
	jobs := apitest.List(t, detail, "jobs")
	if len(jobs) == 0 {
		t.Fatalf("刚触发的构建应当带着作业：%s", py.Repr(detail))
	}
	jobID := apitest.Str(apitest.OD(t, jobs[0], "jobs[0]"), "job_id")
	var taskID string
	pgtest.Check(e.T, control.InTx(e.Ctx, e.DB.Pool, func(tx pgx.Tx) error {
		var err error
		taskID, err = ciOf(e).Runs.JobLogTask(e.Ctx, tx, openRun, jobID, nil)
		return err
	}))
	accClaimTask(t, raPublicMachine(e, "ci-summary-1"), taskID)
	for name, w := range windows() {
		apitest.Want(t, "工位认领之后的窗口 "+name, w, summaryWindow("runs", int64(1), "in_progress", int64(1)))
	}
}
