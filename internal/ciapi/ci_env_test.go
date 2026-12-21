package ciapi_test

import (
	"testing"

	"github.com/OpenHarmonyPCDeveloper/ohpcd-ci"
	"github.com/OpenHarmonyPCDeveloper/ohpcd-ci/internal/cimigrations"
	"github.com/OpenHarmonyPCDeveloper/ohpcd-kernel/control"
	"github.com/OpenHarmonyPCDeveloper/ohpcd-kernel/control/apitest"
	"github.com/OpenHarmonyPCDeveloper/ohpcd-kernel/control/app"
	"github.com/OpenHarmonyPCDeveloper/ohpcd-kernel/pgtest"
)

// CI 的连库测试怎么拿到 CI 自己的服务对象（运行、手动触发的出站客户端）与登记（周期工作）：测试环境是内核的小件，
// 只认内核的服务；建环境时经 CI 的登记入口把 CI 的服务建出来（同装配：先建服务、再登记），记在下面两张表里，用例经
// ciOf、ciFeatureOf 取。

// accPlain：验收用例里那个普通用户（占位的用户名，不是真实账号）。
const accPlain = "alice"

// ciServices / ciFeatures：每个测试环境对应的 CI 服务对象与 CI 的登记。
var (
	ciServices = map[*apitest.Env]*ci.Services{}
	ciFeatures = map[*apitest.Env]app.Feature{}
)

// ciOf：这个测试环境里 CI 的服务对象。
func ciOf(e *apitest.Env) *ci.Services { return ciServices[e] }

// ciFeatureOf：这个测试环境里 CI 的登记（登记了哪些周期工作等）。
func ciFeatureOf(e *apitest.Env) app.Feature { return ciFeatures[e] }

// newCIEnv：建接了 CI 的测试环境（同 apptest.NewWith(t, extra, ci.Feature)），并记下 CI 的服务对象与登记。
func newCIEnv(t *testing.T, extra map[string]string) *apitest.Env {
	return newCIEnvOpts(t, apitest.Options{Env: extra, EnsureTenant: true})
}

// newCIEnvOpts：同上，选项见 apitest.Options。测试库带上 CI 的迁移（内核的测试小件默认只装内核的库）。
func newCIEnvOpts(t *testing.T, opts apitest.Options) *apitest.Env {
	t.Helper()
	opts.Migrations = append(opts.Migrations, cimigrations.Set())
	var ours *ci.Services
	var feature app.Feature
	e := apitest.NewOpts(t, opts, func(settings *control.Settings, db *pgtest.DB) (apitest.Wiring, error) {
		svc, err := app.NewServices(db.Pool, settings)
		if err != nil {
			return apitest.Wiring{}, err
		}
		if ours, err = ci.NewServices(svc); err != nil {
			return apitest.Wiring{}, err
		}
		f, err := ci.Register(svc, ours)
		if err != nil {
			return apitest.Wiring{}, err
		}
		if err := app.Register(svc, f); err != nil {
			return apitest.Wiring{}, err
		}
		srv := app.NewServer(svc)
		feature = f
		return apitest.Wiring{Svc: svc, Auth: srv.Auth, Srv: srv}, nil
	})
	ciServices[e] = ours
	ciFeatures[e] = feature
	return e
}
