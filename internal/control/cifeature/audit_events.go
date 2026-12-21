// Package cifeature：CI 功能包登记给内核的内容里不依赖接口层的那一部分——现在只有审计事件名（设计文档
// docs/server-split.md 第 6.1、6.5 节）。路由、处理器与回调的登记在接口层（internal/ciapi 的 feature_ci.go），
// 任务范围的判定在 control/runs；登记入口把它们合成一份登记（package ci 的 Register）。
//
// 这里只有登记的内容，不依赖内核的任何一个业务包。内核的包都不引用这里；CI 自己的包（runs、environments）与接口层里
// CI 的处理器从这里取事件名。
package cifeature

import "github.com/OpenHarmonyPCDeveloper/ohpcd-kernel/control/domain"

// Name：CI 功能包登记给内核时用的名字。
const Name = "ci"

// CI 的审计事件名。常量的值就是入链的 event_type 字符串。
const (
	// 环境（Actions 的 deployment environment；payload 只放编号、名字与改了什么，不放密钥值）。记在系统链上。
	EnvironmentCreated         = "environment.created"
	EnvironmentUpdated         = "environment.updated"
	EnvironmentDeleted         = "environment.deleted"
	EnvironmentSecretStored    = "environment.secret_stored"
	EnvironmentSecretDeleted   = "environment.secret_deleted"
	EnvironmentVariableStored  = "environment.variable_stored"
	EnvironmentVariableDeleted = "environment.variable_deleted"

	// 构建运行：按 run 分链，chain_id = 'run:<run_id>'。新建、批准、取消、结束；重新运行（同一次运行多出一次尝试，
	// payload 带尝试号与重跑的作业名）；一个作业结束或被跳过。
	RunCreated        = "run.created"
	RunApproved       = "run.approved"
	RunCancelled      = "run.cancelled"
	RunCompleted      = "run.completed"
	RunAttemptStarted = "run.attempt_started"
	RunJobCompleted   = "run.job_completed"
	RunJobSkipped     = "run.job_skipped"
	// 部署保护（环境的必需审查者批准 / 拒绝，管理员绕过；payload 带环境与评论）。
	RunDeploymentReviewed = "run.deployment_reviewed"
	RunDeploymentBypassed = "run.deployment_bypassed"

	// 源码包取回（工位在任务里取回源码包之后记一条）与源码直连（Runner 协议 1.2）。都记在任务链上；换到私有仓库的
	// 限时下载地址时记后一条，载荷只有仓库编号、取法与有效期——换来的地址是机密，不进审计。
	TaskSourceFetched      = "task.source_fetched"
	TaskSourceTicketIssued = "task.source_ticket_issued"
)

// AuditEvents：CI 功能包登记的审计事件名，按上面的先后。目前没有标成「只供程序使用」的。
func AuditEvents() []domain.EventTypeDecl {
	names := []string{
		EnvironmentCreated, EnvironmentUpdated, EnvironmentDeleted,
		EnvironmentSecretStored, EnvironmentSecretDeleted,
		EnvironmentVariableStored, EnvironmentVariableDeleted,

		RunCreated, RunApproved, RunCancelled, RunCompleted, RunAttemptStarted,
		RunJobCompleted, RunJobSkipped,
		RunDeploymentReviewed, RunDeploymentBypassed,

		TaskSourceFetched, TaskSourceTicketIssued,
	}
	decls := make([]domain.EventTypeDecl, len(names))
	for i, name := range names {
		decls[i] = domain.EventTypeDecl{Name: name}
	}
	return decls
}
