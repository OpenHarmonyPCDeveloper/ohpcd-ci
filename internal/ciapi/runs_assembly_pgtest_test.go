package ciapi_test

// 经装配出来的控制面（内核 + CI，接线见 newCIEnv）走一遍构建运行的两条路（真库）：周期循环里 CI 登记的兜底把超时的
// run 收尾；作业级 uses 经接入层取被调用的工作流。这两条在服务层的用例在 runs 包（TestRun8_*、TestUsesPG*），这里看的是
// 装配：周期工作取自 CI 的登记，取工作流走的是登记时建的那个出站客户端。

import (
	"slices"
	"sort"
	"strings"
	"testing"
	"time"

	"github.com/OpenHarmonyPCDeveloper/ohpcd-kernel/control/apitest"
	"github.com/OpenHarmonyPCDeveloper/ohpcd-kernel/control/scheduler"
	"github.com/OpenHarmonyPCDeveloper/ohpcd-kernel/py"
)

// tickWithRegisteredWork：跑一轮周期循环，带上 CI 登记的周期工作（随巡检做的与巡检之后做的）；其余接线同装配。
// 功能包自己的循环（并发组的放行）是另一条协程，这里不起。
func tickWithRegisteredWork(t *testing.T, e *apitest.Env) scheduler.TickStats {
	t.Helper()
	f := ciFeatureOf(e)
	if len(f.TickHooks) == 0 {
		t.Fatal("CI 的登记里没有随巡检做的周期工作")
	}
	loops := &scheduler.Loops{
		Pool:               e.DB.Pool,
		ReapInterval:       45 * time.Second,
		AnchorInterval:     600 * time.Second,
		CancelGraceSeconds: 600,
		CancelApprovals:    e.Svc.Scheduler.CancelApprovals,
		Monotonic:          func() float64 { return 100 },
		TickHooks:          f.TickHooks,
		AfterTickHooks:     f.AfterTickHooks,
	}
	stats, err := loops.Tick(e.Ctx, false)
	if err != nil {
		t.Fatalf("周期循环的一轮失败：%v", err)
	}
	return stats
}

// hookSummary：一轮里某个周期工作的统计（键按字母序排过的紧凑写法 {expired:1,settled:1}，好比对；这一轮没有它时是 null）。
func hookSummary(t *testing.T, stats scheduler.TickStats, name string) string {
	t.Helper()
	v, _ := stats.Hook(name)
	if v == nil {
		return "null"
	}
	od, ok := v.(*py.OD)
	if !ok {
		t.Fatalf("周期工作 %s 的统计应是有序对象，得到 %T", name, v)
	}
	keys := append([]string(nil), od.Keys...)
	sort.Strings(keys)
	parts := make([]string, 0, len(keys))
	for _, key := range keys {
		text, err := py.Dumps(od.Vals[key])
		if err != nil {
			t.Fatalf("周期工作 %s 的统计里 %s 编码不了：%v", name, key, err)
		}
		parts = append(parts, key+":"+text)
	}
	return "{" + strings.Join(parts, ",") + "}"
}

// 周期循环里的 run 编排兜底（CI 登记的周期工作 runs → runs.Sweep）：排队超过截止时间的任务被收掉，run 跟着以
// timed_out 收尾。周期工作是 CI 登记的，这里带着登记里的那一份跑一轮（建 run 走 HTTP）。
func TestLoops_RegisteredRunSweepSettlesExpiredRuns(t *testing.T) {
	e := newRunEnv(t)
	run := runNew(e, runPush("d-app-8", nil), runHello, nil, nil)
	jobs := runJobs(t, run)
	if len(jobs) != 1 {
		t.Fatalf("应建出一个作业的 run，得到 %d 个作业", len(jobs))
	}
	taskID := apitest.Str(jobs[0], "task_id")
	if taskID == "" {
		t.Fatal("作业没有对应的任务")
	}
	runID := ridOf(t, run)
	// 另开事务：PG 的 now() 是事务开始时间
	e.Exec("UPDATE tasks SET deadline_at = now() - interval '1 hour' WHERE task_id = CAST($1 AS uuid)", taskID)

	if got := hookSummary(t, tickWithRegisteredWork(t, e), "runs"); got != "{expired:1,settled:1}" {
		t.Fatalf("这一轮的 run 兜底应是 expired=1、settled=1，得到 %s", got)
	}
	rows := e.Values("SELECT status, conclusion FROM runs WHERE run_id = CAST($1 AS uuid)", runID)
	if len(rows) != 1 {
		t.Fatalf("读不到 run %s", runID)
	}
	if status, conclusion := rows[0][0], rows[0][1]; status != "completed" || conclusion != "timed_out" {
		t.Fatalf("超时的 run 应以 completed / timed_out 收尾，得到 %v / %v", status, conclusion)
	}
	// 再跑一轮：没有可收的了
	if got := hookSummary(t, tickWithRegisteredWork(t, e), "runs"); got != "{expired:0,settled:0}" {
		t.Fatalf("第二轮的 run 兜底应是 expired=0、settled=0，得到 %s", got)
	}
}

// 作业级 uses（调用另一个工作流）：装配层把「取被调用的工作流文件」接在接入层的出站客户端上。这里经装配出来的
// 控制面走一遍——假接入层记下收到的请求，run 编排把取回的工作流展开成普通作业。
func TestRuns_UsesFetchesTheCalledWorkflowThroughTheIngress(t *testing.T) {
	e, fake := newMDEnv(t)
	fake.addRepo("ohpcd/demo", map[string]string{".github/workflows/called.yml": "on:\n  workflow_call:\n    inputs:\n      target:\n        type: string\njobs:\n  build:\n    runs-on: ubuntu-latest\n    steps: [{run: x}]\n"})
	if !ciOf(e).Runs.IngressConfigured() {
		t.Fatal("地址与令牌都配了，run 编排应看得到接入层")
	}
	// 这个环境里接入层身份用的令牌是假接入层认的那一枚（newMDEnv），不是 runNew 用的那枚
	data := runData(e, runCreate(e, runPush("d-app-uses", py.NewOD("head_sha", mdSHA)),
		"on: push\njobs:\n  setup:\n    runs-on: ubuntu-latest\n    steps: [{run: x}]\n  deploy:\n    needs: setup\n    uses: ./.github/workflows/called.yml\n    with:\n      target: ${{ github.ref_name }}\n  notify:\n    needs: deploy\n    runs-on: ubuntu-latest\n    steps: [{run: x}]\n", mdSvcHeaders(), nil))
	if apitest.Val(data, "created") != true {
		t.Fatalf("run 没有建出来：%s", py.Repr(data))
	}
	run := apitest.OD(t, apitest.Val(data, "run"), "run")
	// 被调用的工作流展开成 deploy/build，挂在调用方名下
	var order []string
	for _, job := range runJobs(t, run) {
		order = append(order, apitest.Str(job, "key")+":"+apitest.Str(job, "status"))
	}
	if !slices.Equal(order, []string{"setup:queued", "deploy/build:waiting", "notify:waiting"}) {
		t.Fatalf("应建出 setup / deploy/build / notify 三个作业的 run，得到 %v", order)
	}
	// 取被调用的工作流：同仓库、触发这次构建的那个提交、仓库登记的那个托管平台，经接入层的服务令牌；只取一次
	// （令牌不对时假接入层回 401，上面就建不出 run）
	if len(fake.calls) != 1 {
		t.Fatalf("接入层收到 %d 个请求，应只有一条 GET /v1/repos/workflows：%+v", len(fake.calls), fake.calls)
	}
	call := fake.calls[0]
	if call.method != "GET" || call.path != "/v1/repos/workflows" || len(call.params) != 3 ||
		call.params["repo"] != "ohpcd/demo" || call.params["ref"] != mdSHA || call.params["provider"] != "atomgit" {
		t.Errorf("接入层收到的请求是 %+v，应是 GET /v1/repos/workflows（repo、ref 与 provider）", call)
	}
}
