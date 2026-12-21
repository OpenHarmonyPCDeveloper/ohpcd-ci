package runs

// 金样回放：on.schedule[].timezone（定时触发的时区键）与 job.source（工位按任务取源码包）。每一行照录制时
// 同样的调用方式再调一次 Go 版。

import "testing"

// goldenScheduleEvent：录制时 RW_EVENTS 里 name == "schedule" 的那一个事件。
func goldenScheduleEvent() *Dict {
	return unitEvent("name", "schedule")
}

// replayScheduleTimezone：match_event(compile_workflow(parse_workflow(text)).on, schedule 事件)。
// cron 不在这里算（到点了由调度器自己触发），走到这一段的只有时区校验：不写按 UTC；写法不对、名字不可用各报
// 各的错。记成 {"triggered": …, "note": …}（同 match 段的写法）。
func replayScheduleTimezone(t *testing.T, rows []goldenRow) {
	c := newCheck(t, "schedule_timezone", len(rows))
	defer c.done()
	for i, row := range rows {
		onText, _ := dGet(row, "on").(string)
		event := goldenScheduleEvent()
		c.run(row, i, "match_event on="+onText+" event="+canonJSON(event), func() (any, error) {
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

// replayJobSource：job_source(github, available=…[, provider=…]) → json 文本（runs.service._json 的写法）。
// 行是平铺的：github（标签）、available（真值）、provider（给了才有这个键）、out（Python 那边写出来的 json 文本）。
func replayJobSource(t *testing.T, rows []goldenRow) {
	c := newCheck(t, "job_source", len(rows))
	defer c.done()
	for i, row := range rows {
		github := fromTagDict(t, dGet(row, "github"))
		available := pyTruth(dGet(row, "available"))
		provider := orEmptyText(dGet(row, "provider"))
		want, _ := dGet(row, "out").(string)
		label := "job_source " + canonJSON(dGet(row, "github")) + " available=" + canonJSON(dGet(row, "available"))
		if dHas(row, "provider") {
			label += " provider=" + canonJSON(dGet(row, "provider"))
		}
		c.run(newDict("ok", want), i, label, func() (any, error) {
			return DumpsJSON(JobSourceFor(github, available, provider))
		})
	}
}
