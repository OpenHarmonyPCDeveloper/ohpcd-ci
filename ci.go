// Package ci：CI 功能包的登记入口。
//
// 这个包是 CI 仓库对外公开的全部：发行入口（ohpcd 的 cmd/ohpcd-scheduler）用它把 CI 登记进内核（Feature），接入层子命令
// 经它取得接入层的配置与运行时（LoadIngressConfig、NewIngressRuntime）。CI 的其余代码都在 internal 之下，只有本仓库自己用。
//
// CI 带来的东西：构建运行（任务编排、并发组、部署保护规则）、工作流与手动触发、环境、源码直连与接入层。
package ci

import (
	"context"
	"fmt"
	"io"
	"strconv"

	"github.com/OpenHarmonyPCDeveloper/ohpcd-kernel/control"
	"github.com/OpenHarmonyPCDeveloper/ohpcd-kernel/control/api"
	"github.com/OpenHarmonyPCDeveloper/ohpcd-kernel/control/app"
	"github.com/OpenHarmonyPCDeveloper/ohpcd-kernel/control/repos"
	"github.com/OpenHarmonyPCDeveloper/ohpcd-kernel/control/scheduler"

	"github.com/OpenHarmonyPCDeveloper/ohpcd-ci/internal/ciapi"
	"github.com/OpenHarmonyPCDeveloper/ohpcd-ci/internal/cimigrations"
	"github.com/OpenHarmonyPCDeveloper/ohpcd-ci/internal/control/cifeature"
	"github.com/OpenHarmonyPCDeveloper/ohpcd-ci/internal/control/dispatch"
	"github.com/OpenHarmonyPCDeveloper/ohpcd-ci/internal/control/environments"
	"github.com/OpenHarmonyPCDeveloper/ohpcd-ci/internal/control/runs"
	"github.com/OpenHarmonyPCDeveloper/ohpcd-ci/internal/ingress"
)

// Feature：CI 的登记函数（app.FeatureFunc）。内核建好自己的服务之后调用它，它按内核的服务对象建好 CI 自己的服务
// （环境、接入层出站客户端、构建运行），再把 CI 的全部登记交给内核：
//
//   - 声明（不依赖服务对象）：审计事件名、链的归属查询、配置项在 cifeature，迁移在 cimigrations；CI 没有任务状态、认领的
//     附加条件与验收规则，接口文档只登记补充的那一部分（构建的排队原因、作业日志接口后加的查询参数），其余在录下来的
//     原文里；
//   - 路由、处理器与同步处理（ciapi.Feature）：CI 的任务（作业）终结之后，在同一个事务里把对应的作业与运行收口；
//   - 任务范围的判定是 CI 的那一份（仓库密钥、环境密钥只发给构建编排为某个作业排出的 Actions 作业）；
//   - 构建情况的读取入口与构建记录的读取入口：构建的记录在 CI 的表里，内核经这两个入口来问，自己不读那些表；
//   - 周期工作：构建运行的推进（随巡检做）与并发组的放行（CI 自己的循环——巡检一轮要几十秒，等它太慢）；
//   - 问接入层的入口（api.Services.SourceAsker）：批准接入、手动重新识别与仓库目录的刷新循环经它问接入层；
//   - 启动摘要里的 ingress（接入层配齐了没有）与 source_direct（源码直连的总开关）、启动告警（配了接入层地址、服务令牌表里
//     却没有回调用的那枚令牌）、关停时收回出站客户端。
//
// 配置各归各读：CI 的三项配置项（接入层地址、回调用的服务令牌叫什么、源码直连的总开关）在这里读（cifeature.LoadSettings）；
// 回调用的那枚令牌本身在内核的服务令牌表里（OHPCD_CONTROL_SERVICE_TOKENS，多方引用的配置项，由内核读、经配置交给 CI）。
//
// 服务对象为空（svc 是 nil）时只给出声明（见 app.FeatureFunc 的约定）；服务对象没建全时（导出路由登记清单，见
// api.Services.Wired）只建处理器——不读配置、不建服务，登记的周期工作与启动摘要也都是空的。
func Feature(svc *api.Services) (app.Feature, error) {
	if svc == nil {
		return declarationOnly(), nil
	}
	if !svc.Wired() {
		part, err := ciapi.Feature(api.NewHandlerBase(svc), &ciapi.Services{
			Runs: &runs.Service{}, Dispatch: &dispatch.Service{Config: &dispatch.Config{}}, Environments: &environments.Service{},
		})
		if err != nil {
			return app.Feature{}, err
		}
		f := fromAPI(part)
		declarations(&f)
		return f, nil
	}
	deps, err := NewServices(svc)
	if err != nil {
		return app.Feature{}, err
	}
	return Register(svc, deps)
}

// Services：CI 的服务对象——运行（任务编排）、手动触发的出站客户端、环境。与接口层登记用的那个是同一个类型；在这里给出，
// 是为了测试能拿着它们的引用：先 NewServices、换成替身，再 Register。
type Services = ciapi.Services

// NewServices：按内核的服务对象与 CI 的配置建好 CI 的服务，不登记。Feature 用它；测试要换掉其中某一个之后再登记时也用它。
func NewServices(svc *api.Services) (*Services, error) {
	st, err := cifeature.LoadSettings()
	if err != nil {
		return nil, err
	}
	// 手动触发入口：回调接入层的出站客户端按配置惰性创建（没配接入层时三条接口回 503）
	tokens, err := svc.Settings.ServiceTokenMap()
	if err != nil {
		return nil, fmt.Errorf("服务令牌表：%w", err)
	}
	calls := &dispatch.Service{Config: &dispatch.Config{
		IngressURL: st.IngressURL, IngressServiceName: st.IngressServiceName, IngressToken: tokens[st.IngressServiceName],
	}}
	// 环境（Actions 的 deployment environment）：run 编排的保护规则与 /v1/repo-access/{repo_id}/environments… 的接口共用
	envs := &environments.Service{Repos: svc.Repos, Credential: svc.Credentials}
	// run 编排用到调度器（落任务）、登记表（仓库）、凭证（任务级令牌）、仓库接入设置（每仓最低隔离级别）与「配没配接入层」
	// （决定任务载荷里 job.source.available）；取被调用的工作流文件（作业级 uses）时回到同一个出站客户端
	orchestrator := &runs.Service{
		Scheduler: svc.Scheduler, Registry: svc.Registry, Credentials: svc.Credentials, Repos: svc.Repos,
		Environments:      envs,
		IngressConfigured: calls.IngressConfigured,
		FetchWorkflows: func(ctx context.Context, repo string, ref *string, provider string) ([]runs.CalledWorkflow, error) {
			listed, err := calls.FetchWorkflows(ctx, repo, ref, provider)
			if err != nil {
				return nil, err
			}
			items := make([]runs.CalledWorkflow, 0, len(listed.Items))
			for _, item := range listed.Items {
				items = append(items, runs.CalledWorkflow(item))
			}
			return items, nil
		},
	}
	return &Services{Runs: orchestrator, Dispatch: calls, Environments: envs, SourceDirect: st.SourceDirect}, nil
}

// Register：把建好的 CI 服务登记进内核——路由、处理器与同步处理（ciapi.Feature），周期工作，问接入层的入口，启动摘要与关停。
// 服务对象为空（svc 是 nil）时只给出声明；服务对象没建全时只建处理器，不登记（那一种登记见 Feature）。
func Register(svc *api.Services, deps *Services) (app.Feature, error) {
	part, err := ciapi.Feature(api.NewHandlerBase(svc), deps)
	if err != nil {
		deps.Dispatch.Close()
		return app.Feature{}, err
	}
	f := fromAPI(part)
	declarations(&f)
	f.ScopedSecretJudge = runs.ScopedSecretJudge
	// 构建的记录在 CI 的表里：内核经这个入口读公开仓库目录、接入进度与匿名只读的构建页面要的几项
	f.RunFacts = runs.RunFacts{}
	f.TickHooks = []scheduler.TickHook{{Name: "runs", Run: deps.Runs.SweepHook}}
	// 并发组的放行：组空出来了，就让排队里最早的那个 run 开始
	f.Loops = []scheduler.FeatureLoop{deps.Runs.AdmitLoop(svc.Pool)}
	// 问接入层的入口交给内核：接口由内核定，实现是上面同一个出站客户端的转接
	svc.SourceAsker = sourceAsker{calls: deps.Dispatch}
	f.CheckSummary = []app.SummaryItem{{Name: "source_direct", Value: strconv.FormatBool(deps.SourceDirect)}}
	f.ListenSummary = []app.SummaryItem{{Name: "ingress", Value: strconv.FormatBool(deps.Dispatch.IngressConfigured())}}
	if notice, ok := dispatch.StartupNotice(deps.Dispatch.Config); ok {
		f.StartupNotices = []string{notice}
	}
	f.Close = func() error {
		deps.Dispatch.Close()
		return nil
	}
	return f, nil
}

// declarations：CI 的登记里不依赖服务对象的部分。
func declarations(f *app.Feature) {
	f.AuditEvents = cifeature.AuditEvents()
	f.ChainOwners = cifeature.ChainOwners()
	f.Config = cifeature.Config()
	f.OpenAPI = ciapi.OpenAPI()
	f.Migrations = []control.MigrationSet{cimigrations.Set()}
}

// declarationOnly：服务对象为空时的登记——只有名字、配置的校验与声明。
func declarationOnly() app.Feature {
	f := app.Feature{
		Name: cifeature.Name,
		CheckConfig: func() error {
			_, err := cifeature.LoadSettings()
			return err
		},
	}
	declarations(&f)
	return f
}

// fromAPI：接口层的登记内容放进 CI 的登记，名字取自它。
func fromAPI(part api.Feature) app.Feature {
	return app.Feature{
		Name: part.Name, RoutePrefixes: part.RoutePrefixes, Routes: part.Routes, OpenAPI: part.OpenAPI,
		Claimed: part.Claimed, Started: part.Started, Cancel: part.Cancel, Result: part.Result, Sync: part.Sync, Notify: part.Notify,
		Runs: part.Runs, BodyModels: part.BodyModels,
	}
}

// sourceAsker：内核「问接入层」的接口（repos.SourceDirectAsker）接到 CI 的出站客户端上。另实现 repos.SourceAskReady：
// 接入层配齐了，仓库目录的刷新循环才去问。
// sourceQuerier：问接入层的那一步与「接入层配齐了没有」——出站客户端（*dispatch.Service）满足它；不连库的测试换成桩。
type sourceQuerier interface {
	dispatch.SourceDirectQuerier
	IngressConfigured() bool
}

type sourceAsker struct{ calls sourceQuerier }

func (s sourceAsker) RepoSourceDirect(ctx context.Context, repo, provider string) (*repos.SourceDirectAnswer, error) {
	answer, err := s.calls.RepoSourceDirect(ctx, repo, provider)
	if err != nil {
		return nil, err
	}
	if answer == nil {
		return nil, nil
	}
	return &repos.SourceDirectAnswer{
		Provider:         answer.Provider,
		Visibility:       answer.Visibility,
		Supported:        answer.Supported,
		Method:           answer.Method,
		ArchiveURLPrefix: answer.ArchiveURLPrefix,
		GitURL:           answer.GitURL,
	}, nil
}

func (s sourceAsker) SourceAskReady() bool { return s.calls.IngressConfigured() }

// ─────────────────────────────────────────────────────────────
// 接入层（发行入口的 ingress 子命令用）
// ─────────────────────────────────────────────────────────────

// 接入层的配置与运行时。类型是 internal/ingress 里那两个的别名：发行入口的 ingress 子命令经这里读配置、起服务，
// 不必引用 CI 的内部包。
type (
	IngressConfig  = ingress.Config
	IngressRuntime = ingress.Runtime
)

// LoadIngressConfig：读接入层的配置（环境变量 OHPCD_WEBHOOK_*），启动即校验；错误一项一行、不带任何值。
func LoadIngressConfig(lookup func(key string) (string, bool)) (*IngressConfig, error) {
	return ingress.LoadConfig(lookup)
}

// NewIngressRuntime：按配置建接入层的运行时（HTTP 处理器与后台循环；日志写标准错误）。
func NewIngressRuntime(cfg *IngressConfig) (*IngressRuntime, error) { return ingress.NewRuntime(cfg) }

// NewIngressRuntimeLoggingTo：同 NewIngressRuntime，日志（含启动告警）写到 w。
func NewIngressRuntimeLoggingTo(cfg *IngressConfig, w io.Writer) (*IngressRuntime, error) {
	return ingress.NewRuntimeLoggingTo(cfg, w)
}
