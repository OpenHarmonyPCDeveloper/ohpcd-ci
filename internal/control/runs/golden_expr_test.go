package runs

// 金样回放的表达式这一半（expr / condition / template / parse_template / validate_template）。

import "testing"

// ─────────────────────────────────────────────────────────────
// expr：parse → uses_status_function / collect_roots / validate / evaluate
// ─────────────────────────────────────────────────────────────

func replayExpr(t *testing.T, rows []goldenRow) {
	c := newCheck(t, "expr", len(rows))
	defer c.done()
	ctx := goldenContext()
	for i, row := range rows {
		var src any
		if s, ok := dGet(row, "src").(string); ok {
			src = s
		} else {
			src = fromTag(t, dGet(row, "src"))
		}
		input := "expr " + pyRepr(src)
		node, err := Parse(src)
		var parsed any
		if err == nil {
			parsed = "ok"
		}
		c.compare(dGet(row, "parse"), i, input+" → parse", parsed, err)
		if err != nil {
			continue // 解析不出来就只有 parse 这一项
		}
		c.run(dGet(row, "uses"), i, input+" → uses_status_function", func() (any, error) {
			return tagOf(UsesStatusFunction(node)), nil
		})
		c.run(dGet(row, "roots"), i, input+" → collect_roots", func() (any, error) {
			return strsToAny(Roots(node)), nil
		})
		c.run(dGet(row, "validate"), i, input+" → validate", func() (any, error) {
			if err := Validate(node, JobConditionRoots); err != nil {
				return nil, err
			}
			return "ok", nil
		})
		c.run(dGet(row, "validate_none"), i, input+" → validate（一个根都不允许）", func() (any, error) {
			if err := Validate(node, map[string]bool{}); err != nil {
				return nil, err
			}
			return "ok", nil
		})
		c.run(dGet(row, "value"), i, input+" → evaluate", func() (any, error) {
			v, err := Evaluate(node, ctx, statusRow, JobConditionRoots, nil)
			if err != nil {
				return nil, err
			}
			return tagOf(v), nil
		})
	}
}

// ─────────────────────────────────────────────────────────────
// condition：evaluate_condition(raw, context, status=…)
// ─────────────────────────────────────────────────────────────

func replayCondition(t *testing.T, rows []goldenRow) {
	c := newCheck(t, "condition", len(rows))
	defer c.done()
	ctx := goldenContext()
	for i, row := range rows {
		raw := fromTag(t, dGet(row, "raw"))
		st, ok := dGet(row, "status").(*Dict)
		if !ok {
			t.Fatalf("condition[%d]：status 不是对象", i)
		}
		status := Status{
			Success:   pyTruth(st.Get("success")),
			Failure:   pyTruth(st.Get("failure")),
			Cancelled: pyTruth(st.Get("cancelled")),
		}
		input := "evaluate_condition " + pyRepr(raw) + " status=" + canonJSON(st)
		c.run(row, i, input, func() (any, error) {
			ok, err := EvaluateCondition(raw, ctx, status, JobConditionRoots, nil)
			if err != nil {
				return nil, err
			}
			return tagOf(ok), nil
		})
	}
}

// ─────────────────────────────────────────────────────────────
// template：render_template(text, context, status=…)
// ─────────────────────────────────────────────────────────────

func replayTemplate(t *testing.T, rows []goldenRow) {
	c := newCheck(t, "template", len(rows))
	defer c.done()
	ctx := goldenContext()
	for i, row := range rows {
		text, _ := dGet(row, "text").(string)
		c.run(row, i, "render_template "+text, func() (any, error) {
			return RenderTemplate(text, ctx, statusRow, JobConditionRoots, nil)
		})
	}
}

// ─────────────────────────────────────────────────────────────
// parse_template：parse_template(text) → 片段清单
// ─────────────────────────────────────────────────────────────

func replayParseTemplate(t *testing.T, rows []goldenRow) {
	c := newCheck(t, "parse_template", len(rows))
	defer c.done()
	for i, row := range rows {
		text, _ := dGet(row, "text").(string)
		c.run(row, i, "parse_template "+text, func() (any, error) {
			parts, err := ParseTemplate(text)
			if err != nil {
				return nil, err
			}
			out := make([]any, 0, len(parts))
			for _, part := range parts {
				if part.Node == nil {
					out = append(out, []any{"str", part.Literal})
					continue
				}
				out = append(out, []any{"node", UsesStatusFunction(part.Node), strsToAny(Roots(part.Node))})
			}
			return out, nil
		})
	}
}

// ─────────────────────────────────────────────────────────────
// validate_template：validate_template(text)
// ─────────────────────────────────────────────────────────────

func replayValidateTemplate(t *testing.T, rows []goldenRow) {
	c := newCheck(t, "validate_template", len(rows))
	defer c.done()
	for i, row := range rows {
		text, _ := dGet(row, "text").(string)
		c.run(row, i, "validate_template "+text, func() (any, error) {
			if err := ValidateTemplate(text, JobConditionRoots); err != nil {
				return nil, err
			}
			return "ok", nil
		})
	}
}

// ─────────────────────────────────────────────────────────────
// expr_sensitive：evaluate(node, 上下文, status=…, allowed_roots=上下文的根, case_sensitive_roots={"env"})
//（上下文记在金样的 expr_sensitive_context 里；只有 env 下面第一层的键区分大小写）
// ─────────────────────────────────────────────────────────────

func replayExprSensitive(t *testing.T, rows []goldenRow) {
	c := newCheck(t, "expr_sensitive", len(rows))
	defer c.done()
	ctx, ok := fromTag(t, dGet(goldenDoc, "expr_sensitive_context")).(*Dict)
	if !ok {
		t.Fatal("金样里没有 expr_sensitive_context")
	}
	roots := map[string]bool{}
	for _, key := range ctx.Keys() {
		roots[pyStr(key)] = true
	}
	for i, row := range rows {
		src, _ := dGet(row, "src").(string)
		c.run(dGet(row, "value"), i, "expr "+src+"（env 区分大小写）", func() (any, error) {
			node, err := Parse(src)
			if err != nil {
				return nil, err
			}
			v, err := Evaluate(node, ctx, statusRow, roots, keySet("env"))
			if err != nil {
				return nil, err
			}
			return tagOf(v), nil
		})
	}
}

// ─────────────────────────────────────────────────────────────
// template_eval：evaluate_template(text, context, status=…)
// ─────────────────────────────────────────────────────────────

func replayTemplateEval(t *testing.T, rows []goldenRow) {
	c := newCheck(t, "template_eval", len(rows))
	defer c.done()
	ctx := goldenContext()
	for i, row := range rows {
		text, _ := dGet(row, "text").(string)
		c.run(row, i, "evaluate_template "+text, func() (any, error) {
			v, err := EvaluateTemplate(text, ctx, statusRow, JobConditionRoots, nil)
			if err != nil {
				return nil, err
			}
			return tagOf(v), nil
		})
	}
}
