package runs

// 金样回放的作业这一半（ordered / needs_ctx / worst / job_runs / payload / job_dict）。

import (
	"math/big"
	"strings"
	"testing"
)

// goldenJob：录制时的 rw_job——矩阵用例之外的作业输入。
func goldenJob(key string, needs []string, condition any) *Job {
	return &Job{
		Key: key, Name: key, Needs: needs, Capabilities: []string{"linux"},
		Env: NewDict(), Defaults: NewDict(), TimeoutSec: big.NewInt(360), ContinueOnError: false,
		Steps:     []*Dict{newDict("run", "x")},
		Condition: condition,
		Outputs:   NewDict(),
		Matrix:    NewDict(),
		Strategy:  NewDict(),
	}
}

// fromTagDict：金样里记成 rw_tag 的一个映射（None 也是合法的——调用处按缺省处理）。
func fromTagDict(t *testing.T, v any) *Dict {
	t.Helper()
	x := fromTag(t, v)
	if x == nil {
		return nil
	}
	d, ok := x.(*Dict)
	if !ok {
		t.Fatalf("金样里这一项记的不是映射：%s", canonJSON(v))
	}
	return d
}

// ─────────────────────────────────────────────────────────────
// ordered：ordered_jobs(jobs)
// ─────────────────────────────────────────────────────────────

func replayOrdered(t *testing.T, rows []goldenRow) {
	c := newCheck(t, "ordered", len(rows))
	defer c.done()
	for i, row := range rows {
		spec, ok := dGet(row, "jobs").(*List)
		if !ok {
			t.Fatalf("ordered[%d]：jobs 不是数组", i)
		}
		jobs := make([]*Job, 0, len(spec.Items))
		var names []string
		for _, item := range spec.Items {
			pair, ok := item.(*List)
			if !ok || len(pair.Items) != 2 {
				t.Fatalf("ordered[%d]：jobs 里的一项不是 [作业键, needs]", i)
			}
			key, _ := pair.Items[0].(string)
			var needs []string
			if needList, ok := pair.Items[1].(*List); ok {
				for _, n := range needList.Items {
					needs = append(needs, n.(string))
				}
			}
			jobs = append(jobs, goldenJob(key, needs, nil))
			names = append(names, key)
		}
		c.run(row, i, "ordered_jobs "+strings.Join(names, " "), func() (any, error) {
			keys := make([]any, 0, len(jobs))
			for _, job := range OrderedJobs(jobs) {
				keys = append(keys, job.Key)
			}
			return keys, nil
		})
	}
}

// ─────────────────────────────────────────────────────────────
// needs_ctx：needs_context(keyed) → json 文本（这一段不包 ok / error）
// ─────────────────────────────────────────────────────────────

func replayNeedsCtx(t *testing.T, rows []goldenRow) {
	c := newCheck(t, "needs_ctx", len(rows))
	defer c.done()
	for i, row := range rows {
		keyed, ok := dGet(row, "keyed").(*Dict)
		if !ok {
			t.Fatalf("needs_ctx[%d]：keyed 不是对象", i)
		}
		input := "needs_context " + canonJSON(keyed)
		out, err := NeedsContext(keyed)
		if err != nil {
			c.fail(i, input, canonJSON(dGet(row, "out")), canonJSON(caughtOf(err)))
			continue
		}
		text, err := DumpsJSON(out)
		if err != nil {
			c.fail(i, input, canonJSON(dGet(row, "out")), canonJSON(caughtOf(err)))
			continue
		}
		c.same(i, input, dGet(row, "out"), text)
	}
}

// ─────────────────────────────────────────────────────────────
// worst：worst_result(results)
// ─────────────────────────────────────────────────────────────

func replayWorst(t *testing.T, rows []goldenRow) {
	c := newCheck(t, "worst", len(rows))
	defer c.done()
	for i, row := range rows {
		var items []any
		if results, ok := dGet(row, "results").(*List); ok {
			items = results.Items
		}
		input := "worst_result " + canonJSON(dGet(row, "results"))
		want, _ := dGet(row, "out").(string)
		if got := worstResultAny(items); got != want {
			c.fail(i, input, want, got)
		}
	}
}

// ─────────────────────────────────────────────────────────────
// job_runs：job_runs(job, github=…, needs=…, inputs=…[, cancelling=…])
// ─────────────────────────────────────────────────────────────

func replayJobRuns(t *testing.T, rows []goldenRow) {
	c := newCheck(t, "job_runs", len(rows))
	defer c.done()
	for i, row := range rows {
		condition := fromTag(t, dGet(row, "condition"))
		needs := fromTagDict(t, dGet(row, "needs"))
		inputs := fromTagDict(t, dGet(row, "inputs"))
		github := fromTagDict(t, dGet(row, "github"))
		job := goldenJob("a", nil, condition)
		input := "job_runs condition=" + canonJSON(dGet(row, "condition")) + " needs=" + canonJSON(dGet(row, "needs"))
		// cancelling：行里记了才取 true，没记的行按 false
		cancelling, _ := dGet(row, "cancelling").(bool)
		if cancelling {
			input += " cancelling=true"
		}
		c.run(row, i, input, func() (any, error) {
			ok, err := JobRuns(job, github, needs, inputs, cancelling, nil)
			if err != nil {
				return nil, err
			}
			return tagOf(ok), nil
		})
	}
}

// ─────────────────────────────────────────────────────────────
// payload：build_task_payload(Job.from_dict(spec), github=…, needs=…, inputs=…[, source=…, actions_base_url=…]) → json 文本
// ─────────────────────────────────────────────────────────────

func replayPayload(t *testing.T, rows []goldenRow) {
	c := newCheck(t, "payload", len(rows))
	defer c.done()
	for i, row := range rows {
		spec, ok := dGet(row, "spec").(*Dict)
		if !ok {
			t.Fatalf("payload[%d]：spec 不是对象", i)
		}
		github := fromTagDict(t, dGet(row, "github"))
		needs := fromTagDict(t, dGet(row, "needs"))
		inputs := fromTagDict(t, dGet(row, "inputs"))
		// source / actions_base_url 两个关键字参数：行里记了才传（没记的行不传，
		// 顺带钉住「不传 source 时的载荷」）
		var extra *PayloadExtras
		if dHas(row, "source") || dHas(row, "actions_base_url") {
			extra = &PayloadExtras{}
			if dHas(row, "source") {
				extra.Source = fromTagDict(t, dGet(row, "source"))
			}
			if base, ok := fromTag(t, dGet(row, "actions_base_url")).(string); ok {
				extra.ActionsBaseURL = &base
			}
		}
		c.run(row, i, "build_task_payload "+canonJSON(dGet(row, "spec")), func() (any, error) {
			job, err := JobFromDict(spec)
			if err != nil {
				return nil, err
			}
			var payload *Dict
			if extra == nil {
				payload, err = BuildTaskPayload(job, github, needs, inputs)
			} else {
				payload, err = BuildTaskPayloadWith(job, github, needs, inputs, extra)
			}
			if err != nil {
				return nil, err
			}
			return DumpsJSON(payload)
		})
	}
}

// ─────────────────────────────────────────────────────────────
// job_dict：Job.from_dict(spec).to_dict() → json 文本
// ─────────────────────────────────────────────────────────────

func replayJobDict(t *testing.T, rows []goldenRow) {
	c := newCheck(t, "job_dict", len(rows))
	defer c.done()
	for i, row := range rows {
		spec, ok := dGet(row, "spec").(*Dict)
		if !ok {
			t.Fatalf("job_dict[%d]：spec 不是对象", i)
		}
		c.run(row, i, "Job.from_dict "+canonJSON(dGet(row, "spec")), func() (any, error) {
			job, err := JobFromDict(spec)
			if err != nil {
				return nil, err
			}
			return DumpsJSON(job.ToDict())
		})
	}
}
