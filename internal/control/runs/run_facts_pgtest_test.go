package runs

// 构建情况的读取入口（run_facts.go）：真的入口读 CI 自己的表——一批仓库的构建次数、工作流个数、最近一次构建，
// 以及一次构建属于哪个仓库。

import (
	"errors"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"

	"github.com/OpenHarmonyPCDeveloper/ohpcd-kernel/control"
	"github.com/OpenHarmonyPCDeveloper/ohpcd-kernel/pgtest"
	"github.com/OpenHarmonyPCDeveloper/ohpcd-kernel/py"
)

// TestRunFacts_ReadsTheRunTables：
//   - 一批仓库一次问完：每个仓库的构建次数、工作流个数（按工作流路径去重）、最近一次构建（创建时间最新的那次）；
//     一次构建都没有的仓库不在结果里；列表为空时结果是空的、不查库；
//   - 一次构建属于哪个仓库；构建不存在时是 pgx.ErrNoRows。
func TestRunFacts_ReadsTheRunTables(t *testing.T) {
	d := newRunDB(t)
	first := d.newRun(pushEvent(pgtest.NewID(t)), helloWF, nil, createOpts{})
	second := d.newRun(pushEvent(pgtest.NewID(t)), helloWF, nil, createOpts{path: ".github/workflows/release.yml"})
	third := d.newRun(pushEvent(pgtest.NewID(t)), helloWF, nil, createOpts{repo: py.NewOD("provider", "atomgit", "full_name", "ohpcd/other")})

	// idOf：字典里某个键的值，按 UUID 读进来。
	idOf := func(od *py.OD, key string) control.UUID {
		t.Helper()
		v, ok := od.Get(key)
		if !ok {
			t.Fatalf("字典里没有 %q（键：%v）", key, od.Keys)
		}
		return pgtest.MustUUID(t, py.Str(v))
	}
	runIDOf := func(od *py.OD) control.UUID { return idOf(od, "run_id") }
	// repoOf：一次构建属于哪个仓库（直接读表，不经过被测的函数）。
	repoOf := func(tx pgx.Tx, runID control.UUID) control.UUID {
		t.Helper()
		var repoID control.UUID
		d.must(tx.QueryRow(d.ctx, "SELECT repo_id FROM runs WHERE run_id = $1", runID).Scan(&repoID))
		return repoID
	}

	reader := RunFacts{}
	d.tx(func(tx pgx.Tx) {
		main, other := repoOf(tx, runIDOf(first)), repoOf(tx, runIDOf(third))
		missing := pgtest.MustUUID(t, pgtest.NewID(t))

		byRepo, err := reader.OfRepos(d.ctx, tx, []control.UUID{main, other, missing})
		d.must(err)
		if len(byRepo) != 2 {
			t.Fatalf("结果里应当只有有过构建的 2 个仓库，实际 %d 个", len(byRepo))
		}
		got := byRepo[main]
		if got.RunCount != 2 || got.WorkflowCount != 2 {
			t.Fatalf("仓库 ohpcd/demo 应有 2 次构建、2 个工作流，实际 %d / %d", got.RunCount, got.WorkflowCount)
		}
		if got.LastRunStatus == nil || got.LastRunCreatedAt == nil {
			t.Fatalf("最近一次构建的状态、时间应当有：%+v", got)
		}
		// 它还没结束：结论在表里是空的，读进来也是空
		if got.LastRunConclusion != nil {
			t.Fatalf("还没结束的构建不应有结论，实际 %s", *got.LastRunConclusion)
		}
		// 最近一次构建：这个仓库里后建的那一次（状态与建它时的应答相同）
		want, _ := second.Get("status")
		if got.LastRunStatus == nil || *got.LastRunStatus != py.Str(want) {
			t.Fatalf("最近一次构建应是后建的那一次（状态 %v），实际 %v", want, got.LastRunStatus)
		}
		// 最近一次构建的创建时间：这个仓库里最新的那个创建时间（直接读表）
		var latest time.Time
		d.must(tx.QueryRow(d.ctx, "SELECT max(created_at) FROM runs WHERE repo_id = $1", main).Scan(&latest))
		if got.LastRunCreatedAt == nil || !got.LastRunCreatedAt.Equal(latest) {
			t.Fatalf("最近一次构建的创建时间应是 %v，实际 %v", latest, got.LastRunCreatedAt)
		}
		if other := byRepo[other]; other.RunCount != 1 || other.WorkflowCount != 1 || other.LastRunStatus == nil {
			t.Fatalf("仓库 ohpcd/other 应有 1 次构建、1 个工作流，实际 %+v", other)
		}

		// 列表为空：结果是空的
		none, err := reader.OfRepos(d.ctx, tx, nil)
		d.must(err)
		if len(none) != 0 {
			t.Fatalf("列表为空时结果应为空，实际 %d 项", len(none))
		}

		// 一次构建属于哪个仓库
		who, err := reader.RepoOfRun(d.ctx, tx, runIDOf(second))
		d.must(err)
		if who != main {
			t.Fatalf("这次构建应属于 ohpcd/demo（%s），实际 %s", main, who)
		}
		if _, err := reader.RepoOfRun(d.ctx, tx, missing); !errors.Is(err, pgx.ErrNoRows) {
			t.Fatalf("构建不存在时应是 pgx.ErrNoRows，实际 %v", err)
		}
	})
}
