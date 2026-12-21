package runs

// 金样回放：仓库变量（Actions 的 vars 上下文的仓库一级）——表达式里引用到的变量名、求值用的 vars 上下文，
// 以及控制面求值的四处带了 variables 之后的取值（并发组名、作业级 if、环境名、任务载荷里的 context.vars）。
// 照录制时 variable_names / vars_context /
// concurrency_settings_vars / job_runs_vars / environment_name_vars / payload_vars 六段同样的调用方式再调一次 Go 版：
// 输入是金样里记下的 Python 值（不经 YAML 文本）。

import (
	"maps"
	"slices"
	"testing"
)

// ─────────────────────────────────────────────────────────────
// variable_names：expr.variable_names(expr.parse(src)) → 名字按字典序的列表（解析不了的是错误）
// ─────────────────────────────────────────────────────────────

func replayVariableNames(t *testing.T, rows []goldenRow) {
	c := newCheck(t, "variable_names", len(rows))
	defer c.done()
	for i, row := range rows {
		src, _ := dGet(row, "src").(string)
		c.run(dGet(row, "names"), i, "variable_names "+src, func() (any, error) {
			node, err := Parse(src)
			if err != nil {
				return nil, err
			}
			found := map[string]bool{}
			VariableNames(node, found)
			return strsToAny(slices.Sorted(maps.Keys(found))), nil
		})
	}
}

// ─────────────────────────────────────────────────────────────
// vars_context：_vars_context(sources, variables) → json 文本（这一段不包 ok / error）
// ─────────────────────────────────────────────────────────────

func replayVarsContext(t *testing.T, rows []goldenRow) {
	c := newCheck(t, "vars_context", len(rows))
	defer c.done()
	for i, row := range rows {
		sources, ok := dGet(row, "sources").(*List)
		if !ok {
			t.Fatalf("vars_context[%d]：sources 不是数组", i)
		}
		// 这一段的 variables 是直接记的 JSON 值（不是 rw_tag 的标签）：没给的是 null
		variables, _ := dGet(row, "variables").(*Dict)
		input := "_vars_context " + canonJSON(dGet(row, "sources")) + " variables=" + canonJSON(dGet(row, "variables"))
		text, err := DumpsJSON(varsContext(sources.Items, variables))
		if err != nil {
			c.fail(i, input, canonJSON(dGet(row, "out")), canonJSON(caughtOf(err)))
			continue
		}
		c.same(i, input, dGet(row, "out"), text)
	}
}

// ─────────────────────────────────────────────────────────────
// concurrency_settings_vars：concurrency_settings(c, github=…, inputs=…, variables=…) → (组名, 是否取消进行中的)
// ─────────────────────────────────────────────────────────────

func replayConcurrencySettingsVars(t *testing.T, rows []goldenRow) {
	c := newCheck(t, "concurrency_settings_vars", len(rows))
	defer c.done()
	for i, row := range rows {
		raw := fromTag(t, dGet(row, "raw"))
		github, _ := fromTag(t, dGet(row, "github")).(*Dict)
		inputs, _ := fromTag(t, dGet(row, "inputs")).(*Dict)
		variables := fromTagDict(t, dGet(row, "variables"))
		input := "concurrency_settings " + canonJSON(dGet(row, "raw")) + " variables=" + canonJSON(dGet(row, "variables"))
		c.run(dGet(row, "settings"), i, input, func() (any, error) {
			parsed, err := parseConcurrency(raw)
			if err != nil {
				return nil, err
			}
			group, cancel, err := ConcurrencySettings(parsed, github, inputs, variables)
			if err != nil {
				return nil, err
			}
			if parsed == nil {
				return tagOf(nil), nil
			}
			return tagOf(&Tuple{Items: []any{group, cancel}}), nil
		})
	}
}

// ─────────────────────────────────────────────────────────────
// job_runs_vars：job_runs(job, github=…, needs=…, inputs=…, variables=…)
// ─────────────────────────────────────────────────────────────

func replayJobRunsVars(t *testing.T, rows []goldenRow) {
	c := newCheck(t, "job_runs_vars", len(rows))
	defer c.done()
	for i, row := range rows {
		condition := fromTag(t, dGet(row, "condition"))
		needs := fromTagDict(t, dGet(row, "needs"))
		inputs := fromTagDict(t, dGet(row, "inputs"))
		github := fromTagDict(t, dGet(row, "github"))
		variables := fromTagDict(t, dGet(row, "variables"))
		job := goldenJob("a", nil, condition)
		input := "job_runs condition=" + canonJSON(dGet(row, "condition")) + " variables=" + canonJSON(dGet(row, "variables"))
		c.run(row, i, input, func() (any, error) {
			ok, err := JobRuns(job, github, needs, inputs, false, variables)
			if err != nil {
				return nil, err
			}
			return tagOf(ok), nil
		})
	}
}

// ─────────────────────────────────────────────────────────────
// environment_name_vars：environment_name(job, github=…, needs=…, inputs=…, variables=…)
// ─────────────────────────────────────────────────────────────

func replayEnvironmentNameVars(t *testing.T, rows []goldenRow) {
	c := newCheck(t, "environment_name_vars", len(rows))
	defer c.done()
	for i, row := range rows {
		github := fromTagDict(t, dGet(row, "github"))
		needs := fromTagDict(t, dGet(row, "needs"))
		inputs := fromTagDict(t, dGet(row, "inputs"))
		variables := fromTagDict(t, dGet(row, "variables"))
		job := goldenJob("a", nil, nil)
		job.Environment = fromTagDict(t, dGet(row, "environment"))
		input := "environment_name " + canonJSON(dGet(row, "environment")) + " variables=" + canonJSON(dGet(row, "variables"))
		c.run(row, i, input, func() (any, error) {
			return EnvironmentName(job, github, needs, inputs, variables)
		})
	}
}

// ─────────────────────────────────────────────────────────────
// payload_vars：build_task_payload(Job.from_dict(spec), github=…, needs=…, inputs=…, variables=…) → json 文本
// ─────────────────────────────────────────────────────────────

func replayPayloadVars(t *testing.T, rows []goldenRow) {
	c := newCheck(t, "payload_vars", len(rows))
	defer c.done()
	for i, row := range rows {
		spec, ok := dGet(row, "spec").(*Dict)
		if !ok {
			t.Fatalf("payload_vars[%d]：spec 不是对象", i)
		}
		github := fromTagDict(t, dGet(row, "github"))
		needs := fromTagDict(t, dGet(row, "needs"))
		inputs := fromTagDict(t, dGet(row, "inputs"))
		// variables 为 None（没给）与 {}（给了、是空的）在金样里是两种标签：前者 Go 这边传 nil
		variables := fromTagDict(t, dGet(row, "variables"))
		input := "build_task_payload " + canonJSON(dGet(row, "spec")) + " variables=" + canonJSON(dGet(row, "variables"))
		c.run(row, i, input, func() (any, error) {
			job, err := JobFromDict(spec)
			if err != nil {
				return nil, err
			}
			payload, err := BuildTaskPayloadWith(job, github, needs, inputs, &PayloadExtras{Variables: variables})
			if err != nil {
				return nil, err
			}
			return DumpsJSON(payload)
		})
	}
}
