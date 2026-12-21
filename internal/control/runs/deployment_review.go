package runs

// 审查 / 绕过在等的部署。进展的形状见 deployment.go。

import (
	"context"
	"fmt"
	"slices"

	"github.com/jackc/pgx/v5"

	"github.com/OpenHarmonyPCDeveloper/ohpcd-ci/internal/control/cifeature"
	"github.com/OpenHarmonyPCDeveloper/ohpcd-kernel/control/audit"
	"github.com/OpenHarmonyPCDeveloper/ohpcd-kernel/control/domain"
	"github.com/OpenHarmonyPCDeveloper/ohpcd-kernel/py"
)

// commentProblem：environments.comment_problem → Validation（code deployment_comment）；评论没有问题返回 nil。
func commentProblem(comment string) error {
	if problem := domain.EnvCommentProblem(comment); problem != "" {
		return domain.Validation("comment " + problem).WithCode("deployment_comment")
	}
	return nil
}

// ReviewPendingDeployments：review_pending_deployments——必需的审查者批准 / 拒绝在等的部署（GitHub「Approve or
// reject pending deployments」）。
//
// 只能动这个 run 里在等审查的作业；请求里点到别的环境 → 404。做这件事的人必须是被点到的每个环境的必需
// 审查者（否则 403 deployment_not_reviewer）；环境开了「禁止批准自己触发的构建」时，发起这次运行的人不能
// 批准（403 deployment_self_review）。评论必填。
//
// 平时看不见这个 run 的审查者（见 pendingRun）只能处理他是审查者的环境：点到别的环境，与点到不在这个 run
// 里的环境一样是 404。
//
// 批准之后作业不一定马上跑：环境还设了等待计时器，就从批准这一刻开始等。拒绝之后作业在紧接着的推进里以
// 失败收尾。返回处理之后还在等的部署（同 PendingDeployments）。
func (s *Service) ReviewPendingDeployments(ctx context.Context, tx pgx.Tx, runID string, environmentIDs []string,
	state, comment string, viewer *string, user string) ([]*py.OD, error) {
	if !slices.Contains(DeploymentDecisions, state) {
		return nil, domain.Validation("state 必须是 approved 或 rejected").WithCode("deployment_state")
	}
	if err := commentProblem(comment); err != nil {
		return nil, err
	}
	run, jobs, allowed, err := s.lockPendingRun(ctx, tx, runID, viewer, &user)
	if err != nil {
		return nil, err
	}
	groups := pendingGroups(latest(jobs))
	if allowed != nil {
		// 平时看不见这个 run 的审查者：只有他是审查者的环境才对他存在
		groups = groups.only(allowed)
	}
	ids, err := wantedEnvironments(environmentIDs, groups)
	if err != nil {
		return nil, err
	}
	triggering := triggeringActor(run, nil)
	me := py.Lower(user)
	now := s.now().UTC()
	names := []string{}
	for _, envID := range ids {
		environment, err := s.envByID(ctx, tx, envID)
		if err != nil {
			return nil, err
		}
		if environment == nil {
			return nil, domain.Conflict("环境已被删除，等它的作业会自动失败").WithCode("environment_deleted")
		}
		reviewers, err := s.envReviewers(ctx, tx, environment.EnvID)
		if err != nil {
			return nil, err
		}
		if !slices.Contains(reviewers, me) {
			return nil, domain.Forbidden(fmt.Sprintf("你不是环境 %s 的必需审查者", environment.Name)).
				WithCode("deployment_not_reviewer")
		}
		if state == "approved" && !canApprove(environment, []string{me}, me, triggering) {
			return nil, domain.Forbidden(fmt.Sprintf("环境 %s 禁止批准自己触发的构建", environment.Name)).
				WithCode("deployment_self_review")
		}
		names = append(names, environment.Name)
		for _, job := range groups.members[envID] {
			record := odOf(job.deployment)
			if odText(record, "state") != "waiting_review" {
				continue // 已经批准过、在等计时器的作业不动
			}
			next := odClone(record)
			if state == "rejected" {
				// 拒绝立刻记下（下一轮推进作业失败）；批准后是等计时器还是直接通过由闸门判
				next.Set("state", "rejected")
			}
			reviews := append([]any{}, odList(record, "reviews")...)
			reviews = append(reviews, py.NewOD("user", user, "state", state, "comment", comment, "at", isoText(now)))
			next.Set("reviews", reviews)
			text, err := jsonText(next)
			if err != nil {
				return nil, err
			}
			if err := exec(ctx, tx, setDeploymentStmt, map[string]any{
				"job_id": job.jobID, "deployment": text,
			}); err != nil {
				return nil, err
			}
			job.deployment = next
		}
	}
	if _, err := s.recordRun(ctx, tx, run.runID.String(), audit.Entry{
		Type:    cifeature.RunDeploymentReviewed,
		Actor:   user,
		Payload: py.NewOD("environments", namesValue(names), "state", state, "comment", comment),
	}); err != nil {
		return nil, err
	}
	// 批准（且不用等计时器）的作业马上派出去；被拒绝的马上记失败
	if _, err := s.advance(ctx, tx, run, jobs); err != nil {
		return nil, err
	}
	// 处理之后还在等的部署。平时看不见这个 run 的审查者处理完自己那几个环境之后得到的是空数组（待审部署的
	// 查询对他回到 404，所以这里不再走 PendingDeployments）
	fresh, err := s.pendingJobRows(ctx, tx, run.runID, false)
	if err != nil {
		return nil, err
	}
	return s.pendingList(ctx, tx, run, fresh, viewer, &user, allowed)
}

// BypassPendingDeployments：bypass_pending_deployments——管理员绕过环境的保护规则，让在等的作业直接跑
// （GitHub 的「Start all waiting jobs」）。
//
// 只有环境允许管理员绕过时才行（否则 403 deployment_bypass_disabled）；评论必填，连同是谁绕过的一起留在
// 作业的进展里。分支 / 标签规则不在这里绕：没通过的作业已经失败了，不在等待之中。
// 调用方保证 actor 是管理员。返回处理之后还在等的部署。
func (s *Service) BypassPendingDeployments(ctx context.Context, tx pgx.Tx, runID string, environmentIDs []string,
	comment, actor string) ([]*py.OD, error) {
	if err := commentProblem(comment); err != nil {
		return nil, err
	}
	run, jobs, _, err := s.lockPendingRun(ctx, tx, runID, nil, nil)
	if err != nil {
		return nil, err
	}
	groups := pendingGroups(latest(jobs))
	ids, err := wantedEnvironments(environmentIDs, groups)
	if err != nil {
		return nil, err
	}
	now := s.now().UTC()
	names := []string{}
	for _, envID := range ids {
		environment, err := s.envByID(ctx, tx, envID)
		if err != nil {
			return nil, err
		}
		if environment == nil {
			return nil, domain.Conflict("环境已被删除，等它的作业会自动失败").WithCode("environment_deleted")
		}
		if !environment.AdminBypass {
			return nil, domain.Forbidden(fmt.Sprintf("环境 %s 不允许绕过保护规则", environment.Name)).
				WithCode("deployment_bypass_disabled")
		}
		names = append(names, environment.Name)
		for _, job := range groups.members[envID] {
			next := odClone(odOf(job.deployment))
			next.Set("state", "passed")
			next.Set("bypass", py.NewOD("user", actor, "comment", comment, "at", isoText(now)))
			text, err := jsonText(next)
			if err != nil {
				return nil, err
			}
			if err := exec(ctx, tx, setDeploymentStmt, map[string]any{
				"job_id": job.jobID, "deployment": text,
			}); err != nil {
				return nil, err
			}
			job.deployment = next
		}
	}
	if _, err := s.recordRun(ctx, tx, run.runID.String(), audit.Entry{
		Type:    cifeature.RunDeploymentBypassed,
		Actor:   actor,
		Payload: py.NewOD("environments", namesValue(names), "comment", comment),
	}); err != nil {
		return nil, err
	}
	if _, err := s.advance(ctx, tx, run, jobs); err != nil {
		return nil, err
	}
	return s.PendingDeployments(ctx, tx, run.runID.String(), nil, py.Strp(actor))
}
