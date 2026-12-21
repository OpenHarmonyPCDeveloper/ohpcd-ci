package runs

// 重新触发之前的判定（RerunTarget）的单元测试（不连库）。
//
// 假会话 rtTx 按语句特征回预设的行：run 行、仓库行、上一次重新运行是否还没结束、工作流的状态记录；每条语句与
// 参数都记下来。

import (
	"context"
	"fmt"
	"slices"
	"strings"
	"testing"

	"github.com/jackc/pgx/v5"

	"github.com/OpenHarmonyPCDeveloper/ohpcd-kernel/control/repos"
	"github.com/OpenHarmonyPCDeveloper/ohpcd-kernel/py"
)

// rtTx：Python 的 RerunSession——rerun_target 用的假事务。run / repo / workflow 为 nil = 没有这一行。
type rtTx struct {
	pgx.Tx
	t        *testing.T
	run      *runRow
	repo     *brRow
	pending  bool
	workflow *brRow // workflow_states 的一行；nil = 没有记录 = 启用
	calls    []brCall
}

func rtSingle(row *brRow) pgx.Row {
	if row == nil {
		return brMissing{}
	}
	return *row
}

// rtNamed：把展开后的 $n 还原成 :name（假会话记下的语句是展开后的文本，比对时按绑定名）。
func rtNamed(sql string, names []string) string {
	return brPlaceholder.ReplaceAllStringFunc(sql, func(m string) string {
		n := strings.TrimPrefix(m, "$")
		for i, name := range names {
			if fmt.Sprint(i+1) == n {
				return ":" + name
			}
		}
		return m
	})
}

// QueryRow：按语句特征应答（顺序同 Python 的 RerunSession.execute）；实参按绑定名记。
func (tx *rtTx) QueryRow(_ context.Context, sql string, args ...any) pgx.Row {
	var names []string
	switch {
	case strings.Contains(sql, "SELECT EXISTS"):
		names = rerunInProgressStmt.Names
	case strings.Contains(sql, "FROM repositories r"):
		// 这条路径上查仓库只带仓库编号一个实参（repos.visibleRepo / RequireActive）
		names = []string{"repo_id"}
	case strings.Contains(sql, "FROM workflow_states"):
		names = repos.WorkflowStateStmt.Names
	default:
		names = getRunStmt.Names
	}
	text := sql
	call := brCall{sql: normalizeSQL(sql), params: py.NewOD()}
	if len(args) == len(names) {
		text = rtNamed(sql, names)
		call.sql = normalizeSQL(text)
		for i, name := range names {
			call.params.Set(name, brShape(args[i]))
		}
	}
	tx.calls = append(tx.calls, call)
	switch {
	case strings.Contains(sql, "SELECT EXISTS"):
		return brRow{vals: []any{tx.pending}}
	case strings.Contains(sql, "FROM repositories r"):
		return rtSingle(tx.repo)
	case strings.Contains(sql, "FROM workflow_states"):
		return rtSingle(tx.workflow)
	}
	if tx.run == nil {
		return brMissing{}
	}
	return brRow{vals: raRunVals(tx.run)}
}

// asked：有没有执行过含这一段文字的语句。
func (tx *rtTx) asked(piece string) bool {
	return slices.ContainsFunc(tx.calls, func(c brCall) bool { return strings.Contains(c.sql, piece) })
}

// rtCallsWith：执行过的含这一段文字的语句。
func (tx *rtTx) callsWith(piece string) []brCall {
	out := []brCall{}
	for _, c := range tx.calls {
		if strings.Contains(c.sql, piece) {
			out = append(out, c)
		}
	}
	return out
}

// rtFinishedRun：Python 的 finished_run(**over)——一条已经结束、经接入层建出来的 run。
func rtFinishedRun(t *testing.T, over func(r *runRow)) *runRow {
	t.Helper()
	return brRunRow(t, func(r *runRow) {
		success := "success"
		r.status, r.conclusion = "completed", &success
		if over != nil {
			over(r)
		}
	})
}

func TestRerunTarget(t *testing.T) {
	ctx := context.Background()
	alice := "alice"
	repoRow := func(requestedBy *string, state string) *brRow { return raRepo(requestedBy, state) }
	target := &Service{}
	wantTarget := &RerunTarget{DeliveryID: "d-1", WorkflowPath: ".github/workflows/ci.yml", RunID: brRunID}

	t.Run("已结束的 run 交出接入层要的东西", func(t *testing.T) {
		for _, viewer := range []*string{nil, &alice} {
			s := &rtTx{t: t, run: rtFinishedRun(t, nil), repo: repoRow(&alice, "active")}
			out, err := target.RerunTarget(ctx, s, brRunID, viewer)
			if err != nil {
				t.Fatalf("viewer=%v：%v", brDeref(viewer), err)
			}
			brWant(t, "viewer="+brDeref(viewer), out, wantTarget)
		}
	})

	t.Run("上一次重新触发还没结束就拦下新的", func(t *testing.T) {
		s := &rtTx{t: t, run: rtFinishedRun(t, nil), repo: repoRow(&alice, "active"), pending: true}
		_, err := target.RerunTarget(ctx, s, brRunID, nil)
		if problem := raError(t, err, 409); problem.Code != "rerun_in_progress" {
			t.Errorf("错误码是 %q", problem.Code)
		}
		if got := brMessage(err); got != "上一次重新触发还没结束，等它结束后再重新触发" {
			t.Errorf("文案是 %q", got)
		}
		// 这一道在「仓库是否在接入中」之前：拦下之后就不再查仓库
		if s.asked("FROM repositories") {
			t.Errorf("拦下之后不该再查仓库，执行过的是 %v", s.calls)
		}
	})

	t.Run("查询只看同一个仓库里没结束的 run", func(t *testing.T) {
		// event 上没有索引：先按仓库缩小范围，再比事件里的 rerun_of，且只看没结束的。
		s := &rtTx{t: t, run: rtFinishedRun(t, nil), repo: repoRow(&alice, "active")}
		if _, err := target.RerunTarget(ctx, s, brRunID, nil); err != nil {
			t.Fatal(err)
		}
		asked := s.callsWith("SELECT EXISTS")
		if len(asked) != 1 {
			t.Fatalf("应只查一次上一次重新运行，实际 %d 次", len(asked))
		}
		for _, piece := range []string{"r.repo_id = CAST(:repo_id AS uuid)", "lower(r.event->>'rerun_of') = :run_id", "r.status <> 'completed'"} {
			if !strings.Contains(asked[0].sql, piece) {
				t.Errorf("语句里应有 %q：%s", piece, asked[0].sql)
			}
		}
		brWant(t, "查询的实参", asked[0].params, py.NewOD("repo_id", brRepoID, "run_id", brRunID))
	})

	t.Run("判定的先后", func(t *testing.T) {
		invisible := &rtTx{t: t, run: rtFinishedRun(t, func(r *runRow) { r.deliveryID = "" }),
			repo: repoRow(brStrp("bob"), "active"), pending: true}
		if _, err := target.RerunTarget(ctx, invisible, brRunID, &alice); !brNotFound(err) {
			t.Fatalf("别人的 run 应是 404，得到 %v", err)
		}
		// 先看 run 在不在、可不可见；拦下之后状态、投递编号、上一次重新运行都没有去碰
		if len(invisible.calls) == 0 || invisible.calls[0].sql != normalizeSQL(rtNamed(getRunStmt.SQL, getRunStmt.Names)) {
			t.Fatalf("第一条语句应是读 run：%v", invisible.calls)
		}
		brWant(t, "读 run 的实参", invisible.calls[0].params, py.NewOD("run_id", brRunID))
		if invisible.asked("SELECT EXISTS") {
			t.Errorf("不可见的 run 拦下之后不该去查上一次重新运行：%v", invisible.calls)
		}

		stillRunning := &rtTx{t: t, run: brRunRow(t, nil), repo: repoRow(&alice, "active"), pending: true}
		_, err := target.RerunTarget(ctx, stillRunning, brRunID, nil)
		if problem := raError(t, err, 409); problem.Code != "run_not_completed" {
			t.Errorf("错误码是 %q", problem.Code)
		}

		noDelivery := &rtTx{t: t, run: rtFinishedRun(t, func(r *runRow) { r.deliveryID = "" }),
			repo: repoRow(&alice, "active"), pending: true}
		_, err = target.RerunTarget(ctx, noDelivery, brRunID, nil)
		if problem := raError(t, err, 409); problem.Code != "run_not_replayable" {
			t.Errorf("错误码是 %q", problem.Code)
		}
		// 前三道拦下时都没有去查上一次重新运行
		if stillRunning.asked("SELECT EXISTS") || noDelivery.asked("SELECT EXISTS") {
			t.Errorf("前三道拦下时都不该去查上一次重新运行")
		}

		suspended := repoRow(nil, "suspended")
		busy := &rtTx{t: t, run: rtFinishedRun(t, nil), repo: suspended, pending: true}
		_, err = target.RerunTarget(ctx, busy, brRunID, nil)
		if problem := raError(t, err, 409); problem.Code != "rerun_in_progress" {
			t.Errorf("错误码是 %q", problem.Code)
		}

		idle := &rtTx{t: t, run: rtFinishedRun(t, nil), repo: suspended}
		_, err = target.RerunTarget(ctx, idle, brRunID, nil)
		if problem := raError(t, err, 409); problem.Code != "repository_not_active" {
			t.Errorf("错误码是 %q", problem.Code)
		}
	})

	t.Run("工作流被停用就拦下", func(t *testing.T) {
		// 仓库还在接入中，拦在工作流这一道，文案说的是「重新触发」。
		off := &brRow{vals: []any{"disabled_manually", "alice", brNow}}
		s := &rtTx{t: t, run: rtFinishedRun(t, nil), repo: repoRow(&alice, "active"), workflow: off}
		_, err := target.RerunTarget(ctx, s, brRunID, nil)
		if problem := raError(t, err, 409); problem.Code != "workflow_disabled" {
			t.Errorf("错误码是 %q", problem.Code)
		}
		if got := brMessage(err); got != "工作流已停用，不能重新触发" {
			t.Errorf("文案是 %q", got)
		}
		asked := s.callsWith("FROM workflow_states")
		if len(asked) != 1 {
			t.Fatalf("应只查一次工作流状态，实际 %d 次", len(asked))
		}
		if !strings.Contains(asked[0].sql, "repo_id = CAST(:repo_id AS uuid) AND workflow_path = :path") {
			t.Errorf("语句是 %s", asked[0].sql)
		}
		brWant(t, "查工作流状态的实参", asked[0].params, py.NewOD("repo_id", brRepoID, "path", ".github/workflows/ci.yml"))
	})
}
