package runs

// 作业结果里的注解随结果副本入库、随作业信息输出（部署环境里的真 PG）：原实现的库测试里
// test_run12 的移植。Runner 交回的内容按不可信输入整理（整理规则的单测在 job_annotations_test.go）。
// 经 HTTP 的那一层（GET /v1/runs/{id}/jobs）在 api 包的 TestRun12Jobs。

import (
	"encoding/json"
	"strings"
	"testing"

	"github.com/OpenHarmonyPCDeveloper/ohpcd-kernel/py"
)

func TestRun12_JobResultAnnotationsAreStoredTidied(t *testing.T) {
	d := newRunDB(t)
	worker := d.seedDefaultWorker()
	run := d.newRun(pushEvent("d-12a"), helloWF, nil, createOpts{})
	rid := runIDOf(t, run)
	c := d.claim(worker)
	if c == nil || c.TaskID != taskIDOf(t, jobsOf(t, run)[0]) {
		t.Fatalf("工位应当认领到这个 run 的作业：claim=%v", c)
	}
	good := `{"annotation_level": "failure", "message": "cannot find name 'x'", "path": "src/app.ts",
		"start_line": 12, "start_column": 5, "step": 1, "source": "matcher"}`
	goodOD := decodeWant(t, good)
	d.finish(worker, c, "success",
		"annotations", []any{
			goodOD,
			py.NewOD("annotation_level", "fatal", "message", "等级不认识：不存"),
			// 行号不是整数：行号丢掉，这一条留着
			py.NewOD("annotation_level", "warning", "message", "列不是整数", "start_line", "3", "start_column", json.Number("1")),
			py.NewOD("annotation_level", "warning", "message", strings.Repeat("m", MaxAnnotationChars+500)),
		},
		"annotations_dropped", json.Number("2"),
	)
	run = d.detail(rid)
	wantEq(t, "run 的状态", jsonDig(t, run, "status"), `"completed"`)
	wantEq(t, "run 的结论", jsonDig(t, run, "conclusion"), `"success"`)
	wantEq(t, "存下的注解", jsonDig(t, jobsOf(t, run)[0], "result", "annotations"), `[
		`+good+`,
		{"annotation_level": "warning", "message": "列不是整数"},
		{"annotation_level": "warning", "message": "`+strings.Repeat("m", MaxAnnotationChars)+`"}
	]`)
	// 丢弃数 = Runner 自己记的 2 + 这里整理掉的 1
	wantEq(t, "存下的丢弃数", jsonDig(t, jobsOf(t, run)[0], "result", "annotations_dropped"), `3`)
	jobs, err := d.listJobs(rid)
	d.must(err)
	wantEq(t, "作业信息里的第一条注解", jsonDig(t, jobs[0], "result", "annotations", 0), good)

	// 没有注解的作业：结果里没有这两项（与加注解之前的结果写法一致）
	run = d.newRun(pushEvent("d-12b"), helloWF, nil, createOpts{})
	c = d.claim(worker)
	if c == nil || c.TaskID != taskIDOf(t, jobsOf(t, run)[0]) {
		t.Fatalf("工位应当认领到这个 run 的作业：claim=%v", c)
	}
	d.finish(worker, c, "success")
	result := jobsOf(t, d.detail(runIDOf(t, run)))[0]
	if v, has := result.Vals["result"].(*py.OD).Vals["annotations"]; has || v != nil {
		t.Errorf("没有注解的作业，结果里不该有 annotations：%s", result.Vals["result"])
	}
	if v, has := result.Vals["result"].(*py.OD).Vals["annotations_dropped"]; has || v != nil {
		t.Errorf("没有注解的作业，结果里不该有 annotations_dropped：%s", result.Vals["result"])
	}
}
