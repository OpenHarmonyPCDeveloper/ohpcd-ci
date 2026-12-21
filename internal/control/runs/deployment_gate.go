package runs

// deploymentGate：_deployment_gate——写了 environment 的作业在派任务之前先过这个环境的保护规则。
// 进展的形状见 deployment.go。

import (
	"context"
	"errors"
	"fmt"
	"time"

	"github.com/jackc/pgx/v5"

	"github.com/OpenHarmonyPCDeveloper/ohpcd-ci/internal/control/environments"
	"github.com/OpenHarmonyPCDeveloper/ohpcd-kernel/control"
	"github.com/OpenHarmonyPCDeveloper/ohpcd-kernel/control/domain"
	"github.com/OpenHarmonyPCDeveloper/ohpcd-kernel/py"
)

// 环境服务的几步与本包的 environmentName：单测可以整步替换（Service 上的替换口），nil = 真函数。
func (s *Service) envByID(ctx context.Context, tx pgx.Tx, envID string) (*environments.Row, error) {
	if s.hookEnvByID != nil {
		return s.hookEnvByID(ctx, tx, envID)
	}
	return s.envs().ByID(ctx, tx, envID)
}

func (s *Service) envResolve(ctx context.Context, tx pgx.Tx, tenantID, repoID control.UUID, name string) (*environments.Row, error) {
	if s.hookEnvResolve != nil {
		return s.hookEnvResolve(ctx, tx, tenantID, repoID, name)
	}
	return s.envs().Resolve(ctx, tx, tenantID, repoID, name)
}

func (s *Service) envReviewers(ctx context.Context, tx pgx.Tx, envID control.UUID) ([]string, error) {
	if s.hookEnvReviewers != nil {
		return s.hookEnvReviewers(ctx, tx, envID)
	}
	return s.envs().Reviewers(ctx, tx, envID)
}

func (s *Service) envBranchRules(ctx context.Context, tx pgx.Tx, envID control.UUID) ([]*py.OD, error) {
	if s.hookEnvBranchRules != nil {
		return s.hookEnvBranchRules(ctx, tx, envID)
	}
	return s.envs().BranchRules(ctx, tx, envID)
}

func (s *Service) environmentName(spec *Job, github, needs, inputs, variables *Dict) (string, error) {
	if s.hookEnvironmentName != nil {
		return s.hookEnvironmentName(spec, github, needs, inputs, variables)
	}
	return EnvironmentName(spec, github, needs, inputs, variables)
}

// deploymentGate：写了 environment 的作业，依赖齐了之后先过这个环境的保护规则（GitHub「Deployment
// protection rules」），通过了才派任务。
//
// 返回 (通过没有, 环境, 没通过的原因)：
//   - (true, 环境, nil)：规则全部通过，按这个环境的密钥与变量派任务；
//   - (false, nil, nil)：还在等（必需的审查者批准、等待计时器），作业保持 waiting，进展记在作业行的
//     deployment 里，下一次推进再看；
//   - (false, nil, 原因)：规则判它失败：部署的分支 / 标签不在允许的范围、被审查者拒绝、等审查超过 30 天、
//     环境已被删除、环境名求不出来。
//
// 顺序：环境的「选定的分支与标签」→ 必需的审查者（其中一个批准即可）→ 等待计时器。管理员绕过（bypass）
// 之后不再看审查者与计时器。每次推进都按环境当前的规则重新判一遍：等待期间规则改了，以改后的为准。
// 等待计时器从审查通过（或没有审查者）的那一刻开始计——GitHub 没有写明从何时起算，这是本平台自己定的。
// variables 是触发构建的仓库的变量（nil = 没有）：环境名里引用的 vars 取它。
func (s *Service) deploymentGate(ctx context.Context, tx pgx.Tx, run *runRow, job *jobRow, spec *Job,
	github, context, inputs, variables *Dict) (bool, *environments.Row, *string, error) {
	now := s.now().UTC()
	state := odOf(job.deployment)
	var environment *environments.Row
	if state == nil || !pyTruth(state.Vals["env_id"]) {
		needs, err := JobNeeds(spec, context)
		if err != nil {
			return false, nil, nil, err
		}
		name, err := s.environmentName(spec, github, needs, inputs, variables)
		if err != nil {
			// 求不出来 → WorkflowError：原因原样给页面
			var we *WorkflowError
			if !errors.As(err, &we) {
				return false, nil, nil, err
			}
			return false, nil, py.Strp(we.Msg), nil
		}
		if problem := domain.EnvNameProblem(name); problem != "" {
			return false, nil, py.Strp(fmt.Sprintf("jobs.%s.environment.name %s", spec.Key, problem)), nil
		}
		environment, err = s.envResolve(ctx, tx, run.tenantID, run.repoID, name)
		if err != nil {
			return false, nil, nil, err
		}
		state = py.NewOD(
			"environment", environment.Name,
			"env_id", environment.EnvID.String(),
			"state", "waiting_review",
			"since", isoText(now),
			"reviews", []any{},
		)
	} else {
		var err error
		if environment, err = s.envByID(ctx, tx, orEmptyText(state.Vals["env_id"])); err != nil {
			return false, nil, nil, err
		}
		if environment == nil {
			return false, nil, py.Strp(fmt.Sprintf("环境 %s 已被删除，等它的作业自动失败", pyStr(state.Vals["environment"]))), nil
		}
	}
	name := environment.Name
	envID := environment.EnvID
	var reviews []*py.OD
	for _, item := range odList(state, "reviews") {
		if review := odOf(item); review != nil {
			reviews = append(reviews, review)
		}
	}
	approved := false
	var rejected []*py.OD
	for _, review := range reviews {
		switch odText(review, "state") {
		case "approved":
			approved = true
		case "rejected":
			rejected = append(rejected, review)
		}
	}
	if len(rejected) > 0 || odText(state, "state") == "rejected" {
		// 进展上记着 rejected 就算被拒绝：审查记录被裁掉时结论也不丢
		last := &py.OD{}
		if len(rejected) > 0 {
			last = rejected[len(rejected)-1]
		}
		who := orEmptyText(last.Vals["user"])
		if who == "" {
			who = "审查者"
		}
		why := ""
		if pyTruth(last.Vals["comment"]) {
			why = "：" + pyStr(last.Vals["comment"])
		}
		return false, nil, py.Strp(fmt.Sprintf("部署到环境 %s 的请求被 %s 拒绝%s", name, who, why)), nil
	}
	var passed *py.OD
	if pyTruth(state.Vals["bypass"]) {
		passed = withKey(state, "state", "passed")
	} else {
		ref := deploymentRef(run, github)
		// 规则是「选定的分支与标签」时才取规则来比（没写的不看）
		if environment.BranchPolicy == "selected" {
			rules, err := s.envBranchRules(ctx, tx, envID)
			if err != nil {
				return false, nil, nil, err
			}
			if !domain.EnvRefAllowed(refRulesOf(rules), ref) {
				shown := ref
				if shown == "" {
					shown = "空"
				}
				return false, nil, py.Strp(fmt.Sprintf(
					"环境 %s 只允许从选定的分支与标签部署，这次运行的 ref（%s）不在其中", name, shown)), nil
			}
		}
		required, err := s.envReviewers(ctx, tx, envID)
		if err != nil {
			return false, nil, nil, err
		}
		if len(required) > 0 && !approved {
			since := deploymentTime(state.Vals["since"])
			if since == nil {
				since = &now
			}
			if now.Sub(*since) >= deploymentReviewTimeout {
				return false, nil, py.Strp(fmt.Sprintf("等待环境 %s 的审查超过 30 天，作业自动失败", name)), nil
			}
			if odText(state, "state") != "waiting_review" || !deploymentEqual(job.deployment, state) {
				if err := s.setDeployment(ctx, tx, run, job, withKey(state, "state", "waiting_review")); err != nil {
					return false, nil, nil, err
				}
			}
			return false, nil, nil, nil
		}
		minutes := 0
		if environment.WaitTimerMin != nil {
			minutes = int(*environment.WaitTimerMin)
		}
		started := state.Vals["timer_started_at"]
		if minutes != 0 && !pyTruth(started) {
			// 计时器从这一刻开始计
			timer := odClone(state)
			timer.Set("state", "waiting_timer")
			timer.Set("timer_started_at", isoText(now))
			if err := s.setDeployment(ctx, tx, run, job, timer); err != nil {
				return false, nil, nil, err
			}
			return false, nil, nil, nil
		}
		if minutes != 0 {
			startedAt := deploymentTime(started)
			if startedAt == nil {
				startedAt = &now
			}
			if now.Before(startedAt.Add(time.Duration(minutes) * time.Minute)) {
				if odText(state, "state") != "waiting_timer" || !deploymentEqual(job.deployment, state) {
					if err := s.setDeployment(ctx, tx, run, job, withKey(state, "state", "waiting_timer")); err != nil {
						return false, nil, nil, err
					}
				}
				return false, nil, nil, nil
			}
		}
		passed = withKey(state, "state", "passed")
	}
	if !deploymentEqual(job.deployment, passed) {
		if err := s.setDeployment(ctx, tx, run, job, passed); err != nil {
			return false, nil, nil, err
		}
	}
	return true, environment, nil, nil
}
