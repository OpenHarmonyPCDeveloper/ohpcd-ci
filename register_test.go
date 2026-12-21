package ci

// 登记入口这一层不连库的核对：登记把「问接入层」的入口交给内核的服务对象；配置各归各读。

import (
	"slices"
	"strings"
	"testing"

	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/OpenHarmonyPCDeveloper/ohpcd-ci/internal/control/cifeature"
	"github.com/OpenHarmonyPCDeveloper/ohpcd-kernel/control"
	"github.com/OpenHarmonyPCDeveloper/ohpcd-kernel/control/api"
	"github.com/OpenHarmonyPCDeveloper/ohpcd-kernel/control/app"
	"github.com/OpenHarmonyPCDeveloper/ohpcd-kernel/control/repos"
)

// 配置各归各读：CI 登记的 3 个配置项，CI 自己的配置（cifeature.SettingsFromEnv）逐个读，别的名字不读；内核的配置一个
// 也不读。三项都是可选的，没有密钥（回调接入层用的那枚令牌本身在内核的服务令牌表里，由内核读）。
func TestFeatureConfig_NamesMatchWhatTheSettingsRead(t *testing.T) {
	var kernelRead, ciRead []string
	_, _ = control.SettingsFromEnv(func(key string) (string, bool) {
		kernelRead = append(kernelRead, key)
		return "", false
	})
	_, _ = cifeature.SettingsFromEnv(func(key string) (string, bool) {
		ciRead = append(ciRead, strings.TrimPrefix(key, control.EnvPrefix))
		return "", false
	})

	declared, err := Feature(nil)
	if err != nil {
		t.Fatalf("取 CI 的声明失败：%v", err)
	}
	var names []string
	for _, d := range declared.Config {
		names = append(names, strings.TrimPrefix(d.Env, control.EnvPrefix))
		if slices.Contains(kernelRead, d.Env) {
			t.Errorf("内核的配置读了 CI 的配置项 %s", d.Env)
		}
		if d.Required || d.Sensitive {
			t.Errorf("%s 的声明不对：%+v（应是可选的，不是密钥）", d.Env, d)
		}
	}
	slices.Sort(names)
	if want := []string{"INGRESS_SERVICE_NAME", "INGRESS_URL", "SOURCE_DIRECT"}; !slices.Equal(names, want) {
		t.Errorf("CI 登记的配置项是 %v，应为 %v", names, want)
	}
	slices.Sort(ciRead)
	if got := slices.Compact(ciRead); !slices.Equal(got, names) {
		t.Errorf("CI 的配置读的环境变量（去掉前缀）是 %v，应为登记的 %v", got, names)
	}
}

// kernelServices：内核建全的服务对象（给定的配置；CI 的配置从进程环境变量读）；连接池只占个位置（不连库）。
func kernelServices(t *testing.T, settings *control.Settings) *api.Services {
	t.Helper()
	svc, err := app.NewServices(&pgxpool.Pool{}, settings)
	if err != nil {
		t.Fatalf("建内核的服务对象：%v", err)
	}
	return svc
}

// 登记（Register）把「问接入层」的入口交给内核的服务对象：登记之前没有，登记之后有，接的就是登记时建的那个出站客户端；
// 接入层配没配齐，入口的说法与出站客户端一致（配齐 = 地址、令牌名与那一枚令牌都有）。用这个入口的仓库目录刷新循环在
// 内核里装配，由内核的测试核对。
func TestRegister_GivesTheKernelTheSourceAsker(t *testing.T) {
	svc := kernelServices(t, &control.Settings{})
	if svc.SourceAsker != nil {
		t.Fatal("还没登记 CI，服务对象上就有了「问接入层」的入口")
	}
	deps, err := NewServices(svc)
	if err != nil {
		t.Fatalf("建 CI 的服务：%v", err)
	}
	f, err := Register(svc, deps)
	if err != nil {
		t.Fatalf("登记 CI：%v", err)
	}
	defer f.Close()
	asker, ok := svc.SourceAsker.(sourceAsker)
	if !ok || asker.calls != sourceQuerier(deps.Dispatch) {
		t.Fatalf("服务对象上的入口是 %T，应接到登记时建的那个出站客户端上", svc.SourceAsker)
	}
	if deps.Runs.IngressConfigured() || repos.AskReady(svc.SourceAsker) {
		t.Error("没配接入层时入口不应当说「可以去问」")
	}

	t.Setenv("OHPCD_CONTROL_INGRESS_URL", "http://ingress.invalid")
	t.Setenv("OHPCD_CONTROL_INGRESS_SERVICE_NAME", "ingress")
	configured := kernelServices(t, &control.Settings{ServiceTokens: "ingress:unit-test-ingress-token-0123456789abcdef"})
	deps, err = NewServices(configured)
	if err != nil {
		t.Fatalf("建 CI 的服务：%v", err)
	}
	f, err = Register(configured, deps)
	if err != nil {
		t.Fatalf("登记 CI：%v", err)
	}
	defer f.Close()
	if !deps.Runs.IngressConfigured() || !repos.AskReady(configured.SourceAsker) {
		t.Error("配齐了接入层，入口应当说「可以去问」")
	}
}
