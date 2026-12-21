package ciapi_test

// 作业结果里的注解经 HTTP 的那一层（部署环境里的真 PG）：原实现的 test_run12 里
// GET /v1/runs/{id}/jobs 的那一段——存进库的注解随作业信息原样输出。服务层的那一段在 runs 包的
// TestRun12（同一个 Python 用例的移植），这里不重复断言整理规则。
// 没给 OHPCD_CONTROL_TEST_DB_URL 时整组跳过（本机 gate）；交叉测试带上 env 文件才跑。

import (
	"encoding/json"
	"github.com/OpenHarmonyPCDeveloper/ohpcd-ci/internal/control/runs"
	"github.com/OpenHarmonyPCDeveloper/ohpcd-kernel/control/apitest"
	"github.com/OpenHarmonyPCDeveloper/ohpcd-kernel/py"
	"net/http"
	"strings"
	"testing"
)

// runFinishWith：runFinishStarted 换一份结果文件——其余步骤相同（结果文件当产物上传 → 报结果 → 提交验收通过）。
func runFinishWith(e *apitest.Env, w *apitest.Worker, c *apitest.Claimed, doc *py.OD) {
	e.T.Helper()
	text, err := py.Dumps(doc)
	if err != nil {
		e.T.Fatalf("结果文件编码不了：%v", err)
	}
	ref := w.Upload(c, []byte(text))
	apitest.Want(e.T, "报结果的应答", w.Result(c, py.NewOD("success", true, "conclusion", "success", "result", doc), ref, nil),
		apitest.JSON(e.T, `{"status": "verifying"}`))
	verdict := py.NewOD("task_id", c.TaskID, "worker_id", w.WorkerID, "fencing_token", apitest.Num(c.Fencing),
		"passed", true, "detail", py.NewOD("checks", []any{}), "attempts", apitest.Num(0))
	apitest.Want(e.T, "提交验收结论的应答", e.OK(e.Call(http.MethodPost, "/internal/verifications", e.Internal(), verdict), 200),
		apitest.JSON(e.T, `{"accepted": true, "status": "completed"}`))
}

// test_run12_job_result_annotations_are_stored_tidied（经 HTTP 的那一段）
func TestRun12Jobs(t *testing.T) {
	e := newRunEnv(t)
	w := runWorker(e, "w-run-12")
	run := runNew(e, runPush("d-12a", nil), runHello, nil, nil)
	rid := apitest.Str(run, "run_id")
	c := runClaimAny(t, w)
	w.Start(c)
	good := py.NewOD("annotation_level", "failure", "message", "cannot find name 'x'", "path", "src/app.ts",
		"start_line", json.Number("12"), "start_column", json.Number("5"), "step", json.Number("1"), "source", "matcher")
	doc := py.NewOD("conclusion", "success", "steps", []any{py.NewOD("name", "run", "conclusion", "success")},
		"annotations", []any{
			good,
			py.NewOD("annotation_level", "fatal", "message", "等级不认识：不存"),
			py.NewOD("annotation_level", "warning", "message", "列不是整数", "start_line", "3", "start_column", json.Number("1")),
			py.NewOD("annotation_level", "warning", "message", strings.Repeat("m", runs.MaxAnnotationChars+500)),
		},
		"annotations_dropped", json.Number("2"),
	)
	runFinishWith(e, w, c, doc)
	jobs := apitest.OD(t, e.OK(e.Send(http.MethodGet, "/v1/runs/"+rid+"/jobs", e.UserHeaders(apitest.Admin), nil, ""), 200), "作业列表")
	items, ok := apitest.Val(jobs, "items").([]any)
	if !ok || len(items) != 1 {
		t.Fatalf("作业列表应当恰有一项：%s", py.Repr(jobs))
	}
	result := apitest.OD(t, apitest.Val(apitest.OD(t, items[0], "作业"), "result"), "作业的结果")
	annotations, ok := apitest.Val(result, "annotations").([]any)
	if !ok || len(annotations) == 0 {
		t.Fatalf("作业的结果里应当有 annotations：%s", py.Repr(result))
	}
	apitest.Want(t, "作业信息里的第一条注解", annotations[0], good)
}
