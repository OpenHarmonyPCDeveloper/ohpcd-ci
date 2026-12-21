package ciapi_test

import (
	"github.com/OpenHarmonyPCDeveloper/ohpcd-kernel/control/apitest"
	"github.com/OpenHarmonyPCDeveloper/ohpcd-kernel/pgtest"
	"github.com/OpenHarmonyPCDeveloper/ohpcd-kernel/py"
	"testing"
	"time"
)

// 从内核的 claim_long_poll_pgtest_test.go 挪来（归本功能包的测试，经接口层走 HTTP、真库）。

func TestPGJobStartIsRecordedWhenTheWorkerStarts(t *testing.T) {
	e := newRunEnv(t)
	run := runNew(e, runPush("job-start-1", nil), runPaths, nil, nil)
	runID := apitest.Str(run, "run_id")
	jobStarted := func() any {
		return e.Scalar("SELECT started_at FROM run_jobs WHERE run_id = $1", pgtest.MustUUID(t, runID))
	}

	// 排上任务的那一刻不记开始时间（那时还在排队）
	if jobStarted() != nil {
		t.Fatalf("刚排上任务的作业不该有开始时间：%v", jobStarted())
	}
	w := runWorker(e, "job-start-worker")
	c := runClaimAny(t, w)
	if jobStarted() != nil {
		t.Fatalf("领到了、还没开始执行，不该有开始时间：%v", jobStarted())
	}

	before := time.Now().UTC()
	w.Start(c)
	startedAt, _ := jobStarted().(time.Time)
	if jobStarted() == nil {
		t.Fatal("工位开始执行之后作业没有记下开始时间")
	}
	if startedAt.Before(before) {
		t.Fatalf("作业的开始时间 %s 早于工位开始执行的时刻 %s", startedAt.Format(time.RFC3339Nano), before.Format(time.RFC3339Nano))
	}
	jobs := runJobs(t, runDetail(e, runID, apitest.Admin))
	if len(jobs) != 1 || apitest.Str(jobs[0], "started_at") == "" {
		t.Fatalf("开始执行之后构建详情里作业的开始时间还是空的：%s", py.Repr(runDetail(e, runID, apitest.Admin)))
	}
}
