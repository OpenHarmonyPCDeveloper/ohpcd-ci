package runs

// CI 的任务范围的判定（scoped_secret.go）里不碰库的那几步。要查 run_jobs 的两步是连库的用例，在接口层
// （api 的 repo_secrets_pgtest_test.go、runs_deployment_http_pgtest_test.go）；这里没有事务，走到查库那一步会崩。

import (
	"context"
	"strings"
	"testing"

	"github.com/OpenHarmonyPCDeveloper/ohpcd-kernel/control"
	"github.com/OpenHarmonyPCDeveloper/ohpcd-kernel/control/credential"
	"github.com/OpenHarmonyPCDeveloper/ohpcd-kernel/py"
)

const (
	ssTestRepoID = "11111111-2222-4333-8444-555555555555"
	ssTestEnvID  = "66666666-7777-4888-9999-000000000000"
)

func TestScopedSecretJudgeBeforeTheDatabase(t *testing.T) {
	repo, err := control.ParseUUID(ssTestRepoID)
	if err != nil {
		t.Fatalf("解析测试用的仓库编号失败：%v", err)
	}
	actions := py.Strp(TaskType)
	// 任务不是 Actions 作业（没有类型，或别的类型）：两类密钥都不发
	for _, taskType := range []*string{nil, py.Strp("ci.generic")} {
		task := credential.ScopedSecretTask{ID: repo, Repo: repo, Type: taskType}
		for _, c := range []struct{ kind, id string }{{credential.ScopedSecretRepo, ssTestRepoID}, {credential.ScopedSecretEnv, ssTestEnvID}} {
			problem, err := ScopedSecretJudge(context.Background(), nil, task, c.kind, c.id, "TOKEN")
			if err != nil || problem != ScopedSecretNotActionsJob {
				t.Errorf("任务类型 %v、密钥类别 %s 得到 %q, %v，应为 %q", taskType, c.kind, problem, err, ScopedSecretNotActionsJob)
			}
		}
	}
	// 仓库密钥：任务没有仓库，或仓库与密钥的不是同一个
	var other control.UUID // 全零的仓库编号：有效，但不是密钥所属的那个
	other.Valid = true
	for _, taskRepo := range []control.UUID{{}, other} {
		task := credential.ScopedSecretTask{ID: repo, Repo: taskRepo, Type: actions}
		problem, err := ScopedSecretJudge(context.Background(), nil, task, credential.ScopedSecretRepo, ssTestRepoID, "TOKEN")
		if err != nil || problem != ScopedSecretOtherRepo {
			t.Errorf("任务仓库 %v 得到 %q, %v，应为 %q", taskRepo, problem, err, ScopedSecretOtherRepo)
		}
	}
}

// 内核只会交给判定内核自己认识的两类密钥；别的类别是登记与内核对不上，报错而不是放行或拒绝。
func TestScopedSecretJudgeRefusesUnknownKind(t *testing.T) {
	repo, err := control.ParseUUID(ssTestRepoID)
	if err != nil {
		t.Fatalf("解析测试用的仓库编号失败：%v", err)
	}
	task := credential.ScopedSecretTask{ID: repo, Repo: repo, Type: py.Strp(TaskType)}
	problem, err := ScopedSecretJudge(context.Background(), nil, task, "team", ssTestRepoID, "TOKEN")
	if err == nil || problem != "" || !strings.Contains(err.Error(), "密钥类别") {
		t.Errorf("不认识的密钥类别得到 %q, %v，应报错并写明是密钥类别", problem, err)
	}
}
