package runs

// 仓库这一块要的构建情况（repos.RunFacts 的实现，设计文档 docs/server-split.md 第 6.8 节）。
//
// 内核的表里没有构建。公开仓库目录里每个仓库的「最近一次构建」与构建次数、接入进度里的工作流个数、匿名只读的构建
// 页面的可见范围（一次构建属于哪个仓库）都要读构建的表，那几张表是 CI 功能包带来的；内核经功能包登记的入口来问，
// 不自己读。这里就是那个入口，由 CI 的登记交给内核（app.ciFeature）。

import (
	"context"

	"github.com/jackc/pgx/v5"

	"github.com/OpenHarmonyPCDeveloper/ohpcd-kernel/control"
	"github.com/OpenHarmonyPCDeveloper/ohpcd-kernel/control/repos"
)

// RunFacts：构建情况的读取入口。不持有状态，零值就能用；登记时交给内核（repos.Service.SetRunFacts）。
type RunFacts struct{}

var (
	// 一批仓库的构建情况。最近一次按创建时间倒序（同一次创建的按构建号）。已结束的构建 status 一律是 completed，
	// 成功还是失败在 conclusion 里（success / failure / …；没结束的为空）——目录要能分出成功与失败，所以两个都带。
	repoFactsStmt = control.MustCompile(`
    SELECT c.repo_id, c.run_count, c.workflow_count, lr.status, lr.conclusion, lr.created_at
    FROM (
        SELECT r.repo_id, count(*) AS run_count, count(DISTINCT r.workflow_path) AS workflow_count
        FROM runs r WHERE r.repo_id = ANY(CAST(:ids AS uuid[]))
        GROUP BY r.repo_id
    ) c
    LEFT JOIN LATERAL (
        SELECT x.status, x.conclusion, x.created_at FROM runs x
        WHERE x.repo_id = c.repo_id ORDER BY x.created_at DESC, x.run_number DESC LIMIT 1
    ) lr ON TRUE`)

	runRepoStmt = control.MustCompile(`
    SELECT repo_id FROM runs WHERE run_id = CAST(:run_id AS uuid)`)
)

// OfRepos：一批仓库的构建情况，按仓库编号；一次构建都没有的仓库不在返回的表里。列表为空时不查库。
func (RunFacts) OfRepos(ctx context.Context, tx pgx.Tx, repoIDs []control.UUID) (map[control.UUID]repos.RepoRunFacts, error) {
	out := make(map[control.UUID]repos.RepoRunFacts, len(repoIDs))
	if len(repoIDs) == 0 {
		return out, nil
	}
	values, err := repoFactsStmt.Args(map[string]any{"ids": repoIDs})
	if err != nil {
		return nil, err
	}
	rows, err := tx.Query(ctx, repoFactsStmt.SQL, values...)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	for rows.Next() {
		var (
			id     control.UUID
			facts  repos.RepoRunFacts
			status *string
		)
		if err := rows.Scan(&id, &facts.RunCount, &facts.WorkflowCount, &status, &facts.LastRunConclusion,
			&facts.LastRunCreatedAt); err != nil {
			return nil, err
		}
		facts.LastRunStatus = status
		out[id] = facts
	}
	if err := rows.Err(); err != nil {
		return nil, err
	}
	return out, nil
}

// RepoOfRun：一次构建属于哪个仓库；构建不存在时返回 pgx.ErrNoRows。
func (RunFacts) RepoOfRun(ctx context.Context, tx pgx.Tx, runID control.UUID) (control.UUID, error) {
	values, err := runRepoStmt.Args(map[string]any{"run_id": runID})
	if err != nil {
		return control.UUID{}, err
	}
	var repoID control.UUID
	// 构建不存在时原样交回 pgx.ErrNoRows，调用方按「不存在」处理
	err = tx.QueryRow(ctx, runRepoStmt.SQL, values...).Scan(&repoID)
	return repoID, err
}
