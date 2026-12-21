package runs

// 仓库密钥、环境密钥该不该发给一个任务的判定——CI 登记给内核的那一份（设计文档 docs/server-split.md 第 6.5 节）。接口与
// 标签写法的核对在凭证服务里（credential.ScopedSecretJudge）；这里只管与 CI 的表有关的部分。
//
// 这两种密钥只经工作流里的 `secrets.<名字>` 使用，所以只发给「构建编排为某个作业排出的 Actions 作业」：
//   - 任务得是 Actions 作业（载荷的 type 是 ci.actions）；
//   - 仓库密钥：任务还得就在密钥所属的那个仓库，并且是编排为这个仓库的某次构建排出的；
//   - 环境密钥：这个作业写的就是这个环境，并且它的保护规则已经通过（作业行上的 deployment.state 是 passed）——规则没过的
//     作业不该拿到环境的密钥。
//
// 「是不是编排排出的」看 run_jobs：它的 task_id 只有本包的 schedule 会写。判定的回答是不该发的原因，内核把它写进
// credential.missing 的 reason、不发令牌；别的任务即使在 credentials_scope 里写了这种标签（提交任务的接口收得到），
// 签发时也当它不存在。

import (
	"context"
	"errors"
	"fmt"

	"github.com/jackc/pgx/v5"

	"github.com/OpenHarmonyPCDeveloper/ohpcd-kernel/control"
	"github.com/OpenHarmonyPCDeveloper/ohpcd-kernel/control/credential"
)

// 判定给出的原因（写进 credential.missing 的 reason）。
const (
	// ScopedSecretNotActionsJob：任务不是 Actions 作业。
	ScopedSecretNotActionsJob = "任务不是 Actions 作业"
	// ScopedSecretOtherRepo：仓库密钥不属于任务所在的仓库，或任务没有仓库。
	ScopedSecretOtherRepo = "密钥不属于任务所在的仓库"
	// ScopedSecretNotScheduled：任务不是编排为这个仓库的某次构建排出的。
	ScopedSecretNotScheduled = "任务不是由构建编排建出的"
	// ScopedSecretEnvNotPassed：环境密钥所属的环境不是这个作业写的环境，或它的保护规则还没有通过。
	ScopedSecretEnvNotPassed = "任务不是保护规则已通过的环境作业"
)

// 这个任务是不是某次构建（仓库 repo_id）为它的某个作业排出的
var runJobOfTask = control.MustCompile("SELECT 1 FROM run_jobs rj JOIN runs r ON r.run_id = rj.run_id " +
	"WHERE rj.task_id = CAST(:task_id AS uuid) AND r.repo_id = CAST(:repo_id AS uuid)")

// 这个任务是不是构建为「写了环境 env_id、保护规则已通过」的作业排出的
var envJobOfTask = control.MustCompile("SELECT 1 FROM run_jobs WHERE task_id = CAST(:task_id AS uuid) " +
	"AND deployment->>'env_id' = :env_id AND deployment->>'state' = 'passed'")

// ScopedSecretJudge：CI 的判定，经功能包的登记交给内核（app 的 ciFeature）。参数的含义见 credential.ScopedSecretJudge；
// id 是内核核对过的仓库 / 环境编号（规范的 UUID 串）。
func ScopedSecretJudge(ctx context.Context, tx pgx.Tx, task credential.ScopedSecretTask, kind, id, _ string) (string, error) {
	if task.Type == nil || *task.Type != TaskType {
		return ScopedSecretNotActionsJob, nil
	}
	switch kind {
	case credential.ScopedSecretRepo:
		return repoSecretProblem(ctx, tx, task, id)
	case credential.ScopedSecretEnv:
		return envSecretProblem(ctx, tx, task.ID, id)
	}
	return "", fmt.Errorf("runs: 判定任务范围时收到不认识的密钥类别 %q", kind)
}

// repoSecretProblem：仓库密钥。任务没有仓库、或仓库与密钥的不是同一个，不问编排就拒绝。
func repoSecretProblem(ctx context.Context, tx pgx.Tx, task credential.ScopedSecretTask, repoID string) (string, error) {
	if !task.Repo.Valid || task.Repo.String() != repoID {
		return ScopedSecretOtherRepo, nil
	}
	repo, err := control.ParseUUID(repoID)
	if err != nil {
		return ScopedSecretNotScheduled, nil
	}
	values, err := runJobOfTask.Args(map[string]any{"task_id": task.ID, "repo_id": repo})
	if err != nil {
		return "", err
	}
	if err := oneRow(ctx, tx, runJobOfTask.SQL, values); err != nil {
		if errors.Is(err, pgx.ErrNoRows) {
			return ScopedSecretNotScheduled, nil
		}
		return "", err
	}
	return "", nil
}

// envSecretProblem：环境密钥。作业行上写的环境是它、保护规则已通过（deployment.state 是 passed）才发。
func envSecretProblem(ctx context.Context, tx pgx.Tx, task control.UUID, envID string) (string, error) {
	values, err := envJobOfTask.Args(map[string]any{"task_id": task, "env_id": envID})
	if err != nil {
		return "", err
	}
	if err := oneRow(ctx, tx, envJobOfTask.SQL, values); err != nil {
		if errors.Is(err, pgx.ErrNoRows) {
			return ScopedSecretEnvNotPassed, nil
		}
		return "", err
	}
	return "", nil
}

// oneRow：语句查到一行返回 nil，一行都没有返回 pgx.ErrNoRows。
func oneRow(ctx context.Context, tx pgx.Tx, sql string, values []any) error {
	var one int
	return tx.QueryRow(ctx, sql, values...).Scan(&one)
}
