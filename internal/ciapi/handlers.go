package ciapi

// CI 的处理器：嵌入内核的处理器基类（*api.Handlers——内核的服务、会话、可见范围等），CI 自己的服务与测试口子放在这个
// 结构里。各条路由的业务处理在 handlers_runs.go（构建运行）、handlers_dispatch.go（手动触发）、handlers_environments.go
// （环境）、handlers_source_archive.go 与 handlers_source_direct.go（取源码包、换限时下载地址）；路由与登记见 feature_ci.go。

import (
	"context"

	"github.com/jackc/pgx/v5"

	"github.com/OpenHarmonyPCDeveloper/ohpcd-ci/internal/control/dispatch"
	"github.com/OpenHarmonyPCDeveloper/ohpcd-ci/internal/control/environments"
	"github.com/OpenHarmonyPCDeveloper/ohpcd-ci/internal/control/runs"
	"github.com/OpenHarmonyPCDeveloper/ohpcd-kernel/control/api"
	"github.com/OpenHarmonyPCDeveloper/ohpcd-kernel/control/audit"
	"github.com/OpenHarmonyPCDeveloper/ohpcd-kernel/control/lease"
	"github.com/OpenHarmonyPCDeveloper/ohpcd-kernel/py"
)

// handlers：CI 各条路由的处理器。除服务之外的字段都是测试口子（nil = 真函数），不连库的单测换成记调用的桩——
// 生产与库测试都用零值。
type handlers struct {
	*api.Handlers

	// CI 自己的服务（见 Services）
	Runs         *runs.Service
	Dispatch     *dispatch.Service
	Environments *environments.Service
	// services：建这组处理器时给的 CI 服务。源码直连的总开关（Services.SourceDirect）每次请求时从它读
	services *Services

	// 手动触发三条接口的测试口子：开会话、查库的四步、出站业务，见 handlers_dispatch.go。
	dispatchTx     func(ctx context.Context, fn func(pgx.Tx) error) error
	dispatchStore  *dispatchStore
	dispatchCaller dispatchCaller

	// 重新运行（多次尝试）与带 attempt 的详情 / 作业列表的测试口子：会话与服务函数，见 handlers_runs.go。
	attemptTx    func(ctx context.Context, fn func(pgx.Tx) error) error
	attemptStore *attemptStore

	// 取源码包那条接口的测试口子：会话、查「任务在不在这个工位手上」、向接入层取、记审计，
	// 见 handlers_source_archive.go。
	sourceTx    func(ctx context.Context, fn func(pgx.Tx) error) error
	sourceHeld  func(ctx context.Context, tx pgx.Tx, f lease.Fenced) (*py.OD, error)
	sourceOpen  func(ctx context.Context, in dispatch.ArchiveCall) (*dispatch.ArchiveStream, error)
	sourceAudit func(ctx context.Context, tx pgx.Tx, taskID string, e audit.Entry) (*audit.Event, error)

	// 源码直连的测试口子：工位组的开关、仓库登记表上的几项、向接入层换地址、记「签发」审计，
	// 见 handlers_source_direct.go。
	sourceDirect *sourceDirectStubs
}
