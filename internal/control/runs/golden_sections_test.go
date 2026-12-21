package runs

// 金样回放的总入口与 workflow 编译这一半（yaml / compile / match / glob / caps）。每一行照录制时同样的调用方式
// 再调一次 Go 版，结果按录制时的写法编码后对照。

import (
	"encoding/json"
	"math/big"
	"strings"
	"testing"

	"github.com/OpenHarmonyPCDeveloper/ohpcd-kernel/py"
)

// goldenContext：录制时的 RW_CONTEXT——表达式求值用的上下文。
func goldenContext() *Dict {
	return newDict(
		"github", newDict(
			"event_name", "push",
			"ref", "refs/heads/main",
			"event", newDict("a", big.NewInt(1), "list", &List{Items: []any{big.NewInt(1), "two", nil}}, "s", "x"),
			"missing", nil,
			"n", 1.5,
			"b", true,
			"zero", big.NewInt(0),
		),
		"needs", newDict(
			"a", newDict("result", "success", "outputs", newDict("x", "1", "n", big.NewInt(2), "j", `{"k": "v"}`)),
			"b", newDict("result", "failure"),
		),
		"inputs", newDict("flag", true, "x", nil, "s", "abc", "n", 0.125, "neg", big.NewInt(-3)),
		"vars", newDict("V", "v"),
	)
}

// goldenSections：金样的每一段与它的回放。
var goldenSections = []struct {
	name   string
	replay func(*testing.T, []goldenRow)
}{
	{"yaml", replayYAML},
	{"compile", replayCompile},
	{"match", replayMatch},
	{"schedule_timezone", replayScheduleTimezone},
	{"glob", replayGlob},
	{"caps", replayCaps},
	{"ordered", replayOrdered},
	{"needs_ctx", replayNeedsCtx},
	{"worst", replayWorst},
	{"job_runs", replayJobRuns},
	{"payload", replayPayload},
	{"job_source", replayJobSource},
	{"job_dict", replayJobDict},
	{"expr", replayExpr},
	{"condition", replayCondition},
	{"template", replayTemplate},
	{"parse_template", replayParseTemplate},
	{"validate_template", replayValidateTemplate},
	{"expr_sensitive", replayExprSensitive},
	{"template_eval", replayTemplateEval},
	{"manual_dispatch", replayManualDispatch},
	{"concurrency", replayConcurrency},
	{"concurrency_settings", replayConcurrencySettings},
	// 仓库变量：见 golden_variables_test.go
	{"variable_names", replayVariableNames},
	{"vars_context", replayVarsContext},
	{"concurrency_settings_vars", replayConcurrencySettingsVars},
	{"job_runs_vars", replayJobRunsVars},
	{"environment_name_vars", replayEnvironmentNameVars},
	{"payload_vars", replayPayloadVars},
}

// goldenDoc：正在回放的那一份金样——expr_sensitive 段用的上下文记在金样的 expr_sensitive_context 里。
var goldenDoc *Dict

// statusRow：录制时的 status_row——expr.Status(success=True, failure=False, cancelled=False)。
var statusRow = Status{Success: true}

func TestGoldenWorkflow(t *testing.T) {
	doc := loadGolden(t)
	goldenDoc = doc
	counts, ok := dGet(doc, "counts").(*Dict)
	if !ok {
		t.Fatalf("金样里没有 meta.counts")
	}
	want := wantSections(t)
	for i := range knownDiffs {
		knownDiffs[i].count, knownDiffs[i].samples = 0, nil
	}
	for _, sec := range goldenSections {
		if len(want) > 0 && !want[sec.name] {
			continue
		}
		rows := goldenSection(doc, sec.name)
		if n := asBig(counts.Get(sec.name)); n == nil || n.Int64() != int64(len(rows)) {
			t.Errorf("%s：金样 counts 记的行数与这一段的实际行数对不上（counts 记的是 %s，这一段实际 %d 行；改金样里的行时 counts 要一起改）",
				sec.name, canonJSON(counts.Get(sec.name)), len(rows))
		}
		sec.replay(t, rows)
	}
	if len(want) == 0 {
		reportKnownDiffs(t)
	}
	for name := range want {
		found := false
		for _, sec := range goldenSections {
			found = found || sec.name == name
		}
		if !found {
			t.Errorf("OHPCD_RW_SECTIONS 里的 %s 不是金样的一段", name)
		}
	}
}

// ─────────────────────────────────────────────────────────────
// yaml：parse_workflow(text)
// ─────────────────────────────────────────────────────────────

func replayYAML(t *testing.T, rows []goldenRow) {
	c := newCheck(t, "yaml", len(rows))
	defer c.done()
	for i, row := range rows {
		text, _ := dGet(row, "text").(string)
		c.run(row, i, "parse_workflow "+text, func() (any, error) {
			doc, err := ParseWorkflow(text)
			if err != nil {
				return nil, err
			}
			return tagOf(doc), nil
		})
	}
}

// ─────────────────────────────────────────────────────────────
// compile：compile_workflow(parse_workflow(text)) 的形状
// ─────────────────────────────────────────────────────────────

func replayCompile(t *testing.T, rows []goldenRow) {
	c := newCheck(t, "compile", len(rows))
	defer c.done()
	for i, row := range rows {
		text, _ := dGet(row, "text").(string)
		c.run(row, i, "compile_workflow "+text, func() (any, error) {
			doc, err := ParseWorkflow(text)
			if err != nil {
				return nil, err
			}
			wf, err := CompileWorkflow(doc)
			if err != nil {
				return nil, err
			}
			return compiledShape(wf)
		})
	}
}

// compiledShape：录制时 _compiled 的形状——name / on / env / defaults 各是一段 json.dumps 文本，
// jobs 是每个作业 to_dict() 的 json.dumps 文本。
func compiledShape(wf *Workflow) (any, error) {
	env, defaults := wf.Env, wf.Defaults
	if env == nil {
		env = NewDict()
	}
	if defaults == nil {
		defaults = NewDict()
	}
	out := map[string]any{}
	for _, item := range []struct {
		key string
		v   any
	}{{"name", wf.Name}, {"on", wf.On}, {"env", env}, {"defaults", defaults}} {
		text, err := DumpsJSON(item.v)
		if err != nil {
			return nil, err
		}
		out[item.key] = text
	}
	jobs := make([]any, 0, len(wf.Jobs))
	for _, job := range wf.Jobs {
		text, err := DumpsJSON(job.ToDict())
		if err != nil {
			return nil, err
		}
		jobs = append(jobs, text)
	}
	out["jobs"] = jobs
	return out, nil
}

// ─────────────────────────────────────────────────────────────
// match：match_event(on, event)
// ─────────────────────────────────────────────────────────────

func replayMatch(t *testing.T, rows []goldenRow) {
	c := newCheck(t, "match", len(rows))
	defer c.done()
	for i, row := range rows {
		onText, _ := dGet(row, "on").(string)
		event, _ := dGet(row, "event").(*Dict)
		input := "match_event on=" + onText + " event=" + canonJSON(dGet(row, "event"))
		c.run(row, i, input, func() (any, error) {
			doc, err := ParseWorkflow(onText)
			if err != nil {
				return nil, err
			}
			wf, err := CompileWorkflow(doc)
			if err != nil {
				return nil, err
			}
			triggered, why, err := MatchEvent(wf.On, event)
			if err != nil {
				return nil, err
			}
			var note any
			if why != nil {
				note = *why
			}
			return map[string]any{"triggered": triggered, "note": note}, nil
		})
	}
}

// ─────────────────────────────────────────────────────────────
// glob：glob_match(pattern, value)
// ─────────────────────────────────────────────────────────────

func replayGlob(t *testing.T, rows []goldenRow) {
	c := newCheck(t, "glob", len(rows))
	defer c.done()
	for i, row := range rows {
		input := "glob_match pattern=" + canonJSON(dGet(row, "pattern")) + " value=" + canonJSON(dGet(row, "value"))
		c.run(row, i, input, func() (any, error) {
			ok, err := globMatchAny(dGet(row, "pattern"), dGet(row, "value"))
			if err != nil {
				return nil, err
			}
			return tagOf(ok), nil
		})
	}
}

// ─────────────────────────────────────────────────────────────
// caps：labels_to_capabilities(yaml.safe_load(runs_on), "jobs.<id>")
// ─────────────────────────────────────────────────────────────

func replayCaps(t *testing.T, rows []goldenRow) {
	c := newCheck(t, "caps", len(rows))
	defer c.done()
	for i, row := range rows {
		text, _ := dGet(row, "runs_on").(string)
		c.run(row, i, "labels_to_capabilities "+strings.TrimSpace(text), func() (any, error) {
			runsOn, err := LoadYAML(text)
			if err != nil {
				return nil, err
			}
			caps, err := LabelsToCapabilities(runsOn)
			if err != nil {
				return nil, err
			}
			return strsToAny(caps), nil
		})
	}
}

// ─────────────────────────────────────────────────────────────
// manual_dispatch：workflow.manual_dispatch(parse_workflow(text)) 的形状
// ─────────────────────────────────────────────────────────────

// replayManualDispatch：能不能手动触发、输入声明列表——记成一个两元的列表 [manual, [声明.to_dict(), …]]。
// 非法 YAML 的报错只比前缀（行上标了 approx，同 yaml 段）。
func replayManualDispatch(t *testing.T, rows []goldenRow) {
	c := newCheck(t, "manual_dispatch", len(rows))
	defer c.done()
	for i, row := range rows {
		text, _ := dGet(row, "text").(string)
		c.run(row, i, "manual_dispatch "+text, func() (any, error) {
			doc, err := ParseWorkflow(text)
			if err != nil {
				return nil, err
			}
			manual, declared, err := ManualDispatch(doc)
			if err != nil {
				return nil, err
			}
			inputs := make([]any, 0, len(declared))
			for _, one := range declared {
				inputs = append(inputs, tagOfJSON(one.ToDict()))
			}
			return map[string]any{"kind": "list", "value": []any{tagOf(manual),
				map[string]any{"kind": "list", "value": inputs}}}, nil
		})
	}
}

// tagOfJSON：JSON 形状的值（*py.OD / []any / json.Number）按 rw_tag 的写法编码——DispatchInput.ToDict() 给的是
// 接口应答的形状，不是值模型；映射记成键值对的数组，整数还原成 *big.Int（str() 是规范化后的十进制）。
func tagOfJSON(v any) any {
	switch x := v.(type) {
	case json.Number:
		if n, ok := new(big.Int).SetString(x.String(), 10); ok {
			return tagOf(n)
		}
		return tagOf(py.ParseFloat(x.String()))
	case *py.OD:
		pairs := make([]any, 0, len(x.Keys))
		for _, key := range x.Keys {
			pairs = append(pairs, []any{tagOf(key), tagOfJSON(x.Vals[key])})
		}
		return map[string]any{"kind": "dict", "value": pairs}
	case []any:
		items := make([]any, 0, len(x))
		for _, item := range x {
			items = append(items, tagOfJSON(item))
		}
		return map[string]any{"kind": "list", "value": items}
	}
	return tagOf(v)
}
