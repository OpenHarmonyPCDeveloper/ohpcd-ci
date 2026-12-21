package runs

// 待审的部署（GitHub「Pending deployments」）：在等环境的保护规则的
// 作业按环境分组列出来，必需的审查者批准 / 拒绝，管理员绕过。进展的形状见 deployment.go。

import (
	"context"
	"errors"
	"fmt"
	"slices"

	"github.com/jackc/pgx/v5"

	"github.com/OpenHarmonyPCDeveloper/ohpcd-ci/internal/control/environments"
	"github.com/OpenHarmonyPCDeveloper/ohpcd-kernel/control"
	"github.com/OpenHarmonyPCDeveloper/ohpcd-kernel/control/authz"
	"github.com/OpenHarmonyPCDeveloper/ohpcd-kernel/control/domain"
	"github.com/OpenHarmonyPCDeveloper/ohpcd-kernel/py"
)

// DeploymentDecisions：审查的两种决定。
var DeploymentDecisions = []string{"approved", "rejected"}

// pendingGroups：在等环境的保护规则的作业，按环境编号分组（只看每个作业当前的那一行）。
//
// 同一个 run 里先后到达同一个环境的作业各有各的进展：先到的已经批准、在等计时器，后到的还在等审查。
// 所以组里各作业的状态可以不同，审查 / 绕过只动还在等审查的那一些。
func pendingGroups(jobs []*jobRow) *jobGroups {
	groups := newJobGroups()
	for _, job := range jobs {
		state := odOf(job.deployment)
		if job.status != "waiting" || state == nil {
			continue
		}
		if pyTruth(state.Vals["env_id"]) && containsString(deploymentWaiting, odText(state, "state")) {
			groups.add(pyStr(state.Vals["env_id"]), job)
		}
	}
	return groups
}

// canApprove：这个人能不能批准这个环境：是必需的审查者；开了「禁止批准自己触发的构建」时
// 还得不是发起人。
func canApprove(environment *environments.Row, reviewers []string, user, triggering string) bool {
	me := py.Lower(user)
	if !slices.Contains(reviewers, me) {
		return false
	}
	return !(environment.PreventSelfReview && me == triggering)
}

// deploymentGroupDict：一个在等的环境：GitHub「Get pending deployments」返回项的
// 形状，另带本平台自己的 can_bypass 与 reviews。
func deploymentGroupDict(environment *environments.Row, reviewers []string, members []*jobRow,
	user *string, admin bool, triggering string) *py.OD {
	records := make([]*py.OD, 0, len(members))
	for _, job := range members {
		records = append(records, odOf(job.deployment))
	}
	// 各作业的审查记录合在一起，同一个人在同一时刻的同一决定只留一份（先见到的那份）
	var reviews []any
	seen := map[string]bool{}
	for _, record := range records {
		for _, item := range odList(record, "reviews") {
			review := odOf(item)
			if review == nil {
				continue
			}
			key := fmt.Sprintf("%q|%q|%q|%q", pyStr(review.Vals["user"]), pyStr(review.Vals["state"]),
				pyStr(review.Vals["comment"]), pyStr(review.Vals["at"]))
			if !seen[key] {
				seen[key] = true
				reviews = append(reviews, odClone(review))
			}
		}
	}
	var started []string
	for _, record := range records {
		if pyTruth(record.Vals["timer_started_at"]) {
			started = append(started, pyStr(record.Vals["timer_started_at"]))
		}
	}
	state := "waiting_timer"
	since, first := "", true
	for _, record := range records {
		if odText(record, "state") == "waiting_review" {
			state = "waiting_review" // 组里有作业还在等审查
		}
		text := orEmptyText(record.Vals["since"])
		if first || text < since {
			since, first = text, false
		}
	}
	var sinceValue, startedValue, timerValue any
	if !first && since != "" {
		sinceValue = since
	}
	if len(started) > 0 {
		startedValue = slices.Min(started)
	}
	if environment.WaitTimerMin != nil {
		timerValue = *environment.WaitTimerMin
	}
	var canApproveValue bool
	if user != nil {
		canApproveValue = canApprove(environment, reviewers, *user, triggering)
	}
	reviewerItems := make([]any, 0, len(reviewers))
	for _, name := range reviewers {
		reviewerItems = append(reviewerItems, py.NewOD("type", "User", "reviewer", py.NewOD("username", name)))
	}
	jobItems := make([]any, 0, len(members))
	for _, job := range members {
		jobItems = append(jobItems, py.NewOD("id", job.key, "name", job.name,
			"state", odOf(job.deployment).Vals["state"]))
	}
	if reviews == nil {
		reviews = []any{}
	}
	return py.NewOD(
		"environment", py.NewOD("id", environment.EnvID.String(), "name", environment.Name),
		"state", state,
		"since", sinceValue,
		"wait_timer", timerValue,
		"wait_timer_started_at", startedValue,
		"current_user_can_approve", canApproveValue,
		"can_bypass", admin && environment.AdminBypass,
		"reviewers", reviewerItems,
		"reviews", reviews,
		"jobs", jobItems,
	)
}

// pendingRun：取 run 行与它的作业行（每个作业当前的那一行），并给出请求的人可以过问的环境。
//
// 第三项 nil 表示不受限：管理员、服务令牌、这个仓库的成员，他们本来就看得见这个 run。平时看不见这个 run 的
// 登录用户，只有是这个 run 里有作业在等的环境的必需审查者时才取得到，这时第三项是那几个环境的编号（可能是
// 空集，调用方见到空集就按不存在处理）。必需的审查者不一定是仓库申请人，但得能看到待审的部署、能批准或
// 拒绝，所以只在这几个入口上按审查者放行；运行的详情、作业、日志对他们照旧是不可见的。
//
// 不存在或不可见都是 404，文案相同。lock 为真时顺带锁住 run 行与作业行（先 run 行）。
func (s *Service) pendingRun(ctx context.Context, tx pgx.Tx, runID string, viewer, user *string, lock bool) (
	*runRow, []*jobRow, map[string]bool, error) {
	rid, err := uuidArg(runID, "run_id")
	if err != nil {
		return nil, nil, nil, err
	}
	var run *runRow
	if s.hookPendingRunRow != nil {
		run, err = s.hookPendingRunRow(ctx, tx, rid, lock)
	} else if lock {
		run, err = lockRun(ctx, tx, rid)
	} else {
		run, err = getRun(ctx, tx, rid)
	}
	if err != nil {
		return nil, nil, nil, err
	}
	if run == nil {
		return nil, nil, nil, domain.NotFound("run not found: " + runID)
	}
	jobs, err := s.pendingJobRows(ctx, tx, run.runID, lock)
	if err != nil {
		return nil, nil, nil, err
	}
	repoID := run.repoID.String()
	if err := s.requireVisible(ctx, tx, &repoID, viewer, "run not found: "+runID); err != nil {
		var de *domain.Error
		if !errors.As(err, &de) || de.Status != 404 {
			return nil, nil, nil, err
		}
		if viewer == nil || user == nil {
			return nil, nil, nil, err
		}
		me := py.Lower(*user)
		mine := map[string]bool{}
		for _, envID := range pendingGroups(latest(jobs)).keys {
			id, err := envUUID(envID)
			if err != nil {
				return nil, nil, nil, err
			}
			reviewers, err := s.envReviewers(ctx, tx, id)
			if err != nil {
				return nil, nil, nil, err
			}
			if slices.Contains(reviewers, me) {
				mine[envID] = true
			}
		}
		return run, jobs, mine, nil
	}
	return run, jobs, nil, nil
}

// pendingJobRows：pendingRun 取作业行的两步——锁着取（_lock_jobs）或不锁（_jobs：按展示顺序，每个作业当前的
// 那一行）。
func (s *Service) pendingJobRows(ctx context.Context, tx pgx.Tx, rid control.UUID, lock bool) ([]*jobRow, error) {
	if s.hookPendingJobRows != nil {
		return s.hookPendingJobRows(ctx, tx, rid, lock)
	}
	if lock {
		return lockJobs(ctx, tx, rid)
	}
	rows, err := tx.Query(ctx, jobsStmt.SQL, rid)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	all := []*jobRow{}
	for rows.Next() {
		j, err := scanJob(rows)
		if err != nil {
			return nil, err
		}
		all = append(all, j)
	}
	if err := rows.Err(); err != nil {
		return nil, err
	}
	return latest(all), nil
}

// requireVisible：repos.require_visible——按可见范围判（本包单测的替换口）。
func (s *Service) requireVisible(ctx context.Context, tx pgx.Tx, repoID *string, viewer *string, missing string) error {
	return s.requirePermission(ctx, tx, repoID, viewer, missing, authz.PermRead)
}

// requirePermission：按可见范围判之外，还要这个人在仓库里有 perm 这项权限（ADR-008 D2 的权限表）。不是成员 → 404
// （文案同 run 不存在）；是成员但角色不够 → 403 repository_role_insufficient。管理员与服务令牌（viewer 为空）一律通过。
// 单测换掉可见范围判定的那个口子（hookRequireVisible）同样管它。
func (s *Service) requirePermission(ctx context.Context, tx pgx.Tx, repoID *string, viewer *string, missing string,
	perm authz.Permission) error {
	if s.hookRequireVisible != nil {
		return s.hookRequireVisible(ctx, tx, repoID, viewer, missing)
	}
	return s.repos().RequirePermission(ctx, tx, repoID, viewer, missing, perm)
}

// requireOperate：取消 / 放行 / 重新运行 / 重新触发 / 审查与绕过待审的部署这些写操作要的权限（维护者及以上）。
func (s *Service) requireOperate(ctx context.Context, tx pgx.Tx, repoID *string, viewer *string, runID string) error {
	return s.requirePermission(ctx, tx, repoID, viewer, "run not found: "+runID, authz.PermOperate)
}

// triggeringActor：发起这次运行的人（小写）。
func triggeringActor(run *runRow, jobs []*jobRow) string {
	var dicts []any
	if jobs != nil {
		dicts = make([]any, 0, len(jobs))
		for _, j := range jobs {
			dicts = append(dicts, jobDict(j))
		}
	}
	return py.Lower(orEmptyText(runDict(run, dicts, nil).Vals["triggering_actor"]))
}

// pendingList：在等的部署按环境分组（形状见 deploymentGroupDict）。allowed 见 pendingRun：
// 不受限的人（nil）看全部。
func (s *Service) pendingList(ctx context.Context, tx pgx.Tx, run *runRow, jobs []*jobRow, viewer, user *string,
	allowed map[string]bool) ([]*py.OD, error) {
	if s.hookPendingList != nil {
		return s.hookPendingList(ctx, tx, run, jobs, viewer, user, allowed)
	}
	triggering := triggeringActor(run, jobs)
	admin := viewer == nil && user != nil
	out := []*py.OD{}
	groups := pendingGroups(jobs)
	for _, envID := range groups.keys {
		if allowed != nil && !allowed[envID] {
			continue
		}
		environment, err := s.envByID(ctx, tx, envID)
		if err != nil {
			return nil, err
		}
		if environment == nil {
			continue // 环境已被删除的不列（等它的作业下一轮推进时记失败）
		}
		reviewers, err := s.envReviewers(ctx, tx, environment.EnvID)
		if err != nil {
			return nil, err
		}
		out = append(out, deploymentGroupDict(environment, reviewers, groups.members[envID], user, admin, triggering))
	}
	return out, nil
}

// PendingDeployments：一个 run 里在等环境的保护规则的部署，按环境分组。run 不存在 /
// 不可见 → 404。
//
// user 是发请求的门户用户名（nil 即没有）：据此给出 current_user_can_approve。管理员（用户请求且不受可见
// 范围限制）另得到 can_bypass。环境已被删除的不列（等它的作业下一轮推进时记失败）。平时看不见这个 run 的
// 必需审查者只列得到自己是审查者的环境，一个都不是 → 404（见 pendingRun）。
func (s *Service) PendingDeployments(ctx context.Context, tx pgx.Tx, runID string, viewer, user *string) ([]*py.OD, error) {
	if s.hookPendingDeployments != nil {
		return s.hookPendingDeployments(ctx, tx, runID, viewer, user)
	}
	run, jobs, allowed, err := s.pendingRun(ctx, tx, runID, viewer, user, false)
	if err != nil {
		return nil, err
	}
	out, err := s.pendingList(ctx, tx, run, jobs, viewer, user, allowed)
	if err != nil {
		return nil, err
	}
	if allowed != nil && len(out) == 0 {
		return nil, domain.NotFound("run not found: " + runID)
	}
	return out, nil
}

// lockPendingRun：审查 / 绕过之前的检查：锁 run 与作业行，按可见范围取（必需的审查者见
// pendingRun），它必须没收尾、也不在排队等并发组。平时看不见这个 run、又不是任何在等环境的审查者的人 → 404。
func (s *Service) lockPendingRun(ctx context.Context, tx pgx.Tx, runID string, viewer, user *string) (
	*runRow, []*jobRow, map[string]bool, error) {
	if s.hookLockPendingRun != nil {
		return s.hookLockPendingRun(ctx, tx, runID, viewer, user)
	}
	run, jobs, allowed, err := s.pendingRun(ctx, tx, runID, viewer, user, true)
	if err != nil {
		return nil, nil, nil, err
	}
	if allowed != nil && len(allowed) == 0 {
		return nil, nil, nil, domain.NotFound("run not found: " + runID)
	}
	// 审查是写操作，要 operate 权限（ADR-008 D2 的权限表）：按可见范围进来的（成员，含申请人）得是维护者及以上——
	// 只是只读成员 403。平时看不见这个 run、按必需审查者身份放行进来的人（上面第三项非空）不是成员，他的权限来自
	// 环境的审查者名单（由有 operate 权限的人维护），不在上面再叠一层角色判定；能不能审由下面的名单核对决定
	if viewer != nil && allowed == nil {
		repoID := run.repoID.String()
		if err := s.requireOperate(ctx, tx, &repoID, viewer, runID); err != nil {
			return nil, nil, nil, err
		}
	}
	if run.status != "queued" || isWaiting(run) || run.cancelRequestedAt != nil {
		return nil, nil, nil, domain.Conflict("这个运行没有在等环境的保护规则的作业").WithCode("run_not_waiting")
	}
	return run, jobs, allowed, nil
}

// wantedEnvironments：请求里点到的环境编号（去重、保序）；不是这个 run 里在等的环境 → 404。
func wantedEnvironments(environmentIDs []string, groups *jobGroups) ([]string, error) {
	if len(environmentIDs) == 0 {
		return nil, domain.Validation("environment_ids 要写至少一个环境编号").WithCode("deployment_environments")
	}
	ids := []string{}
	seen := map[string]bool{}
	for _, item := range environmentIDs {
		id, err := uuidArg(item, "environment_ids")
		if err != nil {
			return nil, err
		}
		if text := id.String(); !seen[text] {
			seen[text] = true
			ids = append(ids, text)
		}
	}
	for _, wanted := range ids {
		if !groups.has(wanted) {
			return nil, domain.NotFound("environment not pending: " + wanted)
		}
	}
	return ids, nil
}

// namesValue：审计载荷里的 environments（名字的列表）。
func namesValue(names []string) any {
	out := make([]any, 0, len(names))
	for _, name := range names {
		out = append(out, name)
	}
	return out
}
