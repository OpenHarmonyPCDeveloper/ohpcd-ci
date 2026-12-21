package runs

// 公开的构建汇总（GET /v1/public/runs/summary）读的数字：对外展示的仓库的构建，按三个时间窗口各一组。门户的总览页用。
//
// 只给汇总数字，不带仓库名。统计的范围与匿名的构建列表相同——只算对外展示的仓库（条件取内核的 repos.PubliclyListed，
// 与公开仓库目录是同一条）。三个窗口按建立时间切：最近 24 小时、最近 7 天、不限时间；窗口里的每个数都是「在这个窗口里
// 建立的构建」此刻的状态或结论，所以 runs = completed + in_progress + queued + action_required。
// 一条汇总语句读出来，不逐个仓库查；现在的数据量不需要另建索引。

import (
	"context"
	"math"
	"strings"
	"time"

	"github.com/jackc/pgx/v5"

	"github.com/OpenHarmonyPCDeveloper/ohpcd-kernel/control"
	"github.com/OpenHarmonyPCDeveloper/ohpcd-kernel/control/repos"
	"github.com/OpenHarmonyPCDeveloper/ohpcd-kernel/py"
)

// RunCounts：一个时间窗口里的一组数字。
type RunCounts struct {
	Runs           int64 // 这个窗口里建立的构建次数（按建立时间算）
	Completed      int64 // 其中已经结束的
	Success        int64 // 已经结束的构建按结论分类
	Failure        int64
	Cancelled      int64
	TimedOut       int64
	StartupFailure int64
	Skipped        int64
	InProgress     int64 // 排队中、并且已经有作业在工位上执行（与构建列表里的「进行中」是同一个口径，busyRun）
	Queued         int64 // 其余排队中的，含构建列表里单列为「等待中」的那两种（等并发组、等环境的保护规则）
	ActionRequired int64 // 等待处理的
}

// SuccessRate：success 除以 completed，保留四位小数；completed 为 0 时是 nil。
func (c RunCounts) SuccessRate() *float64 {
	if c.Completed == 0 {
		return nil
	}
	rate := math.Round(float64(c.Success)/float64(c.Completed)*10000) / 10000
	return &rate
}

// Dict：一个窗口的对外表示，键的次序固定。
func (c RunCounts) Dict() *py.OD {
	return py.NewOD("runs", c.Runs, "completed", c.Completed, "success", c.Success, "failure", c.Failure,
		"cancelled", c.Cancelled, "timed_out", c.TimedOut, "startup_failure", c.StartupFailure, "skipped", c.Skipped,
		"in_progress", c.InProgress, "queued", c.Queued, "action_required", c.ActionRequired, "success_rate", c.SuccessRate())
}

// RunSummary：三个窗口的数字。
type RunSummary struct {
	H24 RunCounts // 最近 24 小时
	D7  RunCounts // 最近 7 天
	All RunCounts // 不限时间
}

// Dict：汇总的对外表示：{generated_at, windows: {24h, 7d, all}}。generatedAt 是生成时间，按 UTC 写成 ISO 8601。
func (s RunSummary) Dict(generatedAt time.Time) *py.OD {
	return py.NewOD("generated_at", generatedAt.UTC().Format("2006-01-02T15:04:05Z"),
		"windows", py.NewOD("24h", s.H24.Dict(), "7d", s.D7.Dict(), "all", s.All.Dict()))
}

// targets：汇总语句各列落的地方，与 summaryColumns 的次序相同。
func (s *RunSummary) targets() []any {
	one := func(c *RunCounts) []any {
		return []any{&c.Runs, &c.Completed, &c.Success, &c.Failure, &c.Cancelled, &c.TimedOut, &c.StartupFailure, &c.Skipped,
			&c.InProgress, &c.Queued, &c.ActionRequired}
	}
	out := one(&s.All)
	out = append(out, one(&s.D7)...)
	return append(out, one(&s.H24)...)
}

// summaryColumns：汇总语句的列——三个窗口（不限时间、最近 7 天、最近 24 小时）各十一项，次序同 targets。
func summaryColumns() string {
	var b strings.Builder
	for _, since := range []string{"", ":since_7d", ":since_24h"} {
		in := func(cond string) string {
			if since == "" {
				return cond
			}
			return "r.created_at >= " + since + " AND (" + cond + ")"
		}
		write := func(cond string) { b.WriteString("count(*) FILTER (WHERE " + in(cond) + "),\n") }
		write("TRUE")
		for _, cond := range []string{
			"r.status = 'completed'",
			"r.conclusion = 'success'", "r.conclusion = 'failure'", "r.conclusion = 'cancelled'",
			"r.conclusion = 'timed_out'", "r.conclusion = 'startup_failure'", "r.conclusion = 'skipped'",
			"(" + busyRun + ")",
			"(r.status = 'queued' AND NOT (" + busyRun + "))",
			"r.status = 'action_required'",
		} {
			write(cond)
		}
	}
	return strings.TrimSuffix(b.String(), ",\n")
}

var publicRunSummaryStmt = control.MustCompile(`
    SELECT ` + summaryColumns() + `
    FROM runs r
    JOIN repositories p ON p.repo_id = r.repo_id
    WHERE ` + repos.PubliclyListed("p"))

// PublicRunSummary：对外展示的仓库的构建汇总。now 是各个窗口的基准时间。
func PublicRunSummary(ctx context.Context, tx pgx.Tx, now time.Time) (RunSummary, error) {
	var out RunSummary
	values, err := publicRunSummaryStmt.Args(map[string]any{
		"since_24h": now.Add(-24 * time.Hour),
		"since_7d":  now.Add(-7 * 24 * time.Hour),
	})
	if err != nil {
		return out, err
	}
	err = tx.QueryRow(ctx, publicRunSummaryStmt.SQL, values...).Scan(out.targets()...)
	return out, err
}
