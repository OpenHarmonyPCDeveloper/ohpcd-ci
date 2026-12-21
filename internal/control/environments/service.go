// Package environments 是环境（Actions 的 deployment environment）的管理：环境本身、部署保护规则、
// 环境密钥与环境变量。
//
// 规则（对照 GitHub 文档「Deployments and environments」「Managing environments for
// deployment」；名字、计时器、分支规则、密钥与变量的纯规则在 domain 包的 environments.go）：
//   - E1 环境属于仓库：名字不分大小写、最长 255 个字符、仓库内唯一。每个仓库最多 100 个环境
//     （GitHub 没有写明上限，这是本平台自己的）。
//   - E2 配置环境的是有 operate 权限的成员（负责人、维护者）与管理员（ADR-008）（GitHub：仓库所有者 / 组织仓库的管理员）；读取的可见范围
//     同仓库——普通用户只看自己是成员的仓库，别人的按「不存在」回答（404）。
//   - E3 必需的审查者是最多 6 个门户用户名，其中一个批准即可；可以禁止批准自己触发的构建。
//     控制面没有用户目录，审查者写的是谁只能按用户名原样记，不核对这个人存不存在。
//   - E4 等待计时器 1..43200 分钟；管理员缺省可以绕过保护规则，环境可以关掉这个允许。
//   - E5 部署的分支与标签只有两种：不限制 / 选定的分支与标签（分支、标签分别写名字模式）。
//   - E6 环境密钥最多 100 个，名字与大小同仓库密钥（domain 的 reposecrets.go），值写入后读不回。
//     存在租户凭证库里，标签写成 env:<环境 id>:<密钥名>。
//   - E7 环境变量最多 100 个、每个 48 KB，明文存储（同 GitHub 的配置变量），只经 vars 上下文可用。
//   - E8 删除环境时连同它的环境密钥一起删；正因为它的规则在等待的作业由调度闸门（runs 包）在下一轮
//     推进时记失败。
//
// 工作流引用了不存在的环境时会自动建一个（没有任何规则与密钥）——同 GitHub：能改工作流的人都能这样
// 创建，但只有 E2 里的人能配置它。创建人记成 workflow。
//
// 事务边界由调用方负责：本包的函数只在传入的 tx 上执行语句、记审计，不 commit。
// 审计载荷里不出现密钥明文与密文，只有环境编号与密钥名。
//
// 文件：service.go 是依赖与小工具；rows.go 是环境行与对外字典；gate.go 是调度闸门用的读函数；
// manage_pg.go 是管理接口的全部 SQL 与连库函数。
package environments

import (
	"time"

	"github.com/OpenHarmonyPCDeveloper/ohpcd-kernel/control/credential"
	"github.com/OpenHarmonyPCDeveloper/ohpcd-kernel/control/repos"
)

const (
	// MaxEnvironmentsPerRepo：每个仓库最多几个环境。
	MaxEnvironmentsPerRepo = 100
	// MaxUsernameChars：审查者用户名的长度上限。
	MaxUsernameChars = 64
	// AutoCreatedBy：工作流引用了还不存在的环境时自动建出来的那个环境，创建人记成它。
	AutoCreatedBy = "workflow"
)

// Service：环境管理的依赖。Repos 用来按可见范围取仓库行、判断有没有配置环境的权限（按成员角色，ADR-008）；Credential 用来把
// 环境密钥加密落库（StoreSecret，不记那边的审计）。Now 是应用时钟，nil → time.Now()。
// 只做闸门那几个读函数（ByID、Reviewers、BranchRules、SecretNames、Variables）时零值就能用。
type Service struct {
	Repos      *repos.Service
	Credential *credential.Service
	Now        func() time.Time
}

// clock：应用时钟（UTC），微秒精度。
func (s *Service) clock() time.Time {
	if s.Now != nil {
		return s.Now().UTC().Truncate(time.Microsecond)
	}
	return time.Now().UTC().Truncate(time.Microsecond)
}
