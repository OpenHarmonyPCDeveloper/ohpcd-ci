package environments

import (
	"github.com/OpenHarmonyPCDeveloper/ohpcd-ci/internal/control/cifeature"
	"github.com/OpenHarmonyPCDeveloper/ohpcd-kernel/control/audit"
)

// 这个包的测试不经过装配层，而经业务代码会记 CI 的审计事件：先把 CI 的审计事件名与链的归属登记上
// （正式运行时由装配层登记，见 package ci 的 Register）。AI 的那一部分不在这里登记：CI 不依赖 AI。
func init() {
	if err := audit.RegisterEventTypes(cifeature.Name, cifeature.AuditEvents()); err != nil {
		panic(err)
	}
	if err := audit.RegisterChainOwners(cifeature.Name, cifeature.ChainOwners()); err != nil {
		panic(err)
	}
}
