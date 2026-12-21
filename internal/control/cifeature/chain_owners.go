// CI 功能包登记的链的归属查询（设计文档 docs/server-split.md 第 6.5 节）。装配时由 app.register 交给内核的审计包
// （audit.RegisterChainOwners），要在登记审计事件名之后；看板按登记的内容生成取事件的语句，CI 的表（runs）只出现在
// 这里登记的条件里。
//
// 不经过装配层的测试程序（看板的连库测试）要先自己登记一次：
// audit.RegisterChainOwners(cifeature.Name, cifeature.ChainOwners())。
package cifeature

import (
	"strconv"

	"github.com/OpenHarmonyPCDeveloper/ohpcd-kernel/control/domain"
)

// RunChainPrefix：构建链的链编号 = 这个前缀 + 构建编号（审计包的 RecordRun 按它记）。
const RunChainPrefix = "run:"

// runChainOwner：构建链的归属条件：构建链的链编号是「run:」加构建的编号，构建属于哪个租户，它的事件就属于哪个租户。
var runChainOwner = "substr(e.chain_id, " + strconv.Itoa(len(RunChainPrefix)+1) + ") IN" +
	" (SELECT r.run_id::text FROM runs r WHERE r.tenant_id = CAST(:tenant_id AS uuid))"

// RunEventTypes：看板取的构建链上的事件——新建、批准、取消、一次尝试开始、结束。作业级的构建事件（一个作业结束或被
// 跳过）与部署保护的审查不取。
func RunEventTypes() []string {
	return []string{RunCreated, RunApproved, RunCancelled, RunAttemptStarted, RunCompleted}
}

// ChainOwners：CI 登记的链的归属查询——构建链。
func ChainOwners() []domain.ChainOwnerDecl {
	return []domain.ChainOwnerDecl{{Kind: "run", Rules: []domain.ChainOwnerRule{{Events: RunEventTypes(), Owner: runChainOwner}}}}
}
