package cifeature

// CI 的三个配置项（cifeature.Config）的读法与校验：手动触发入口的地址（OHPCD_CONTROL_INGRESS_URL）、回调用的服务令牌在
// 内核服务令牌表里的名字（OHPCD_CONTROL_INGRESS_SERVICE_NAME）、源码直连的总开关（OHPCD_CONTROL_SOURCE_DIRECT）。
// 地址与令牌都齐了才算配好、配了地址却没有令牌时的启动告警，在 dispatch 包的测试里（IngressConfigured、StartupNotice）。

import (
	"strings"
	"testing"

	"github.com/OpenHarmonyPCDeveloper/ohpcd-kernel/control"
)

// fromMap：按给定的环境变量取值（没给的键与「没设置」是一回事）。
func fromMap(env map[string]string) func(string) (string, bool) {
	return func(key string) (string, bool) {
		v, ok := env[key]
		return v, ok
	}
}

// wantSettings：配置合法时把值交回来；不合法直接让测试失败。
func wantSettings(t *testing.T, env map[string]string) *Settings {
	t.Helper()
	s, err := SettingsFromEnv(fromMap(env))
	if err != nil {
		t.Fatalf("配置 %v 应当合法，实际报错：%v", env, err)
	}
	return s
}

// wantConfigError：配置不合法时把配置错误交回来；合法直接让测试失败。
func wantConfigError(t *testing.T, env map[string]string) *control.ConfigError {
	t.Helper()
	s, err := SettingsFromEnv(fromMap(env))
	if err == nil {
		t.Fatalf("配置 %v 应当报错，实际装配出了 %+v", env, s)
	}
	cfgErr, ok := err.(*control.ConfigError)
	if !ok {
		t.Fatalf("配置 %v 的报错应当是配置错误，实际 %T：%v", env, err, err)
	}
	return cfgErr
}

// 手动触发入口的地址：只接受 http(s)://<主机>[:端口]——首尾空白与末尾的 / 去掉后原样存（协议与主机的大小写不动）；
// 空白当于没有接入层；除了协议、主机、端口，多一点都不收，报错里不回显地址（带用户信息的地址里有口令）。
func TestIngressURLIsAnOriginOnly(t *testing.T) {
	for raw, want := range map[string]string{
		"   ":                              "",
		"/":                                "",
		"http://127.0.0.1:8093":            "http://127.0.0.1:8093",
		"https://ingress.example.com":      "https://ingress.example.com",
		"http://127.0.0.1:8093/":           "http://127.0.0.1:8093",
		"  http://127.0.0.1:8093  ":        "http://127.0.0.1:8093",
		"http://127.0.0.1:8093///":         "http://127.0.0.1:8093",
		"http://[::1]:8093":                "http://[::1]:8093",
		"HTTP://Ingress.Example.COM:8093/": "HTTP://Ingress.Example.COM:8093",
	} {
		if got := wantSettings(t, map[string]string{"OHPCD_CONTROL_INGRESS_URL": raw}).IngressURL; got != want {
			t.Errorf("ingress_url=%q 规范化后是 %q，应为 %q", raw, got, want)
		}
	}
	for _, raw := range []string{
		"127.0.0.1:8093",           // 没有协议
		"localhost:8093",           //
		"ftp://127.0.0.1:8093",     // 协议不对
		"http://127.0.0.1:8093/v1", // 带路径
		"http://127.0.0.1:8093/x/../y",
		"http://127.0.0.1:8093?x=1",          // 带查询串（空的也不行）
		"http://127.0.0.1:8093?",             //
		"http://127.0.0.1:8093#top",          // 带片段
		"http://user:pw@" + "127.0.0.1:8093", // 带用户信息（口令会进配置和日志）
		"http://user@127.0.0.1:8093",         //
		"http://",                            // 没有主机
		"http:///v1",                         //
		"http://127.0.0.1:99999",             // 端口越界
		"http://127.0.0.1:0",                 // 端口 0
		"http://127.0.0.1:-1",                // 端口为负
		"http://127.0.0.1:80\t93",            // 控制字符
		"http://127.0.0.1 :8093",             // 空白
		"http://[::1:8093",                   // IPv6 的方括号不配对
	} {
		cfgErr := wantConfigError(t, map[string]string{"OHPCD_CONTROL_INGRESS_URL": raw})
		if len(cfgErr.Errors) != 1 || cfgErr.Errors[0] != "ingress_url: "+IngressURLBad {
			t.Errorf("ingress_url=%q 报了 %q，应当只有「%s」一条", raw, cfgErr.Errors, "ingress_url: "+IngressURLBad)
		}
		if strings.Contains(cfgErr.Error(), strings.TrimSpace(raw)) {
			t.Errorf("ingress_url=%q：报错回显了输入值 %q", raw, cfgErr.Error())
		}
	}
}

// 回调用的服务令牌在内核服务令牌表里的名字：缺省是 ingress；去空白、转小写；写法同服务令牌表里的名字
// （小写字母开头的标识符），写错了报错里点名字段、不回显输入值。
func TestIngressServiceName(t *testing.T) {
	if got := wantSettings(t, nil).IngressServiceName; got != DefaultIngressServiceName {
		t.Errorf("不给时名字是 %q，应为 %q", got, DefaultIngressServiceName)
	}
	if got := wantSettings(t, map[string]string{"OHPCD_CONTROL_INGRESS_SERVICE_NAME": " Ingress "}).IngressServiceName; got != "ingress" {
		t.Errorf("名字去空白、转小写后是 %q，应为 ingress", got)
	}
	for _, name := range []string{"Gate way", "", "1ingress", strings.Repeat("a", 33)} {
		cfgErr := wantConfigError(t, map[string]string{"OHPCD_CONTROL_INGRESS_SERVICE_NAME": name})
		if len(cfgErr.Errors) != 1 || !strings.HasPrefix(cfgErr.Errors[0], "ingress_service_name: ") {
			t.Errorf("名字 %q 报了 %q，应当只有点名字段的一条", name, cfgErr.Errors)
		}
		if name != "" && strings.Contains(cfgErr.Error(), name) {
			t.Errorf("名字 %q：报错回显了输入值 %q", name, cfgErr.Error())
		}
	}
	// 两项都写错：两条都报
	if cfgErr := wantConfigError(t, map[string]string{
		"OHPCD_CONTROL_INGRESS_URL":          "ftp://h",
		"OHPCD_CONTROL_INGRESS_SERVICE_NAME": "Gate way",
	}); len(cfgErr.Errors) != 2 {
		t.Errorf("两项都写错时应报两条，实际 %q", cfgErr.Errors)
	}
}

// 源码直连的总开关是出问题时的全局回退开关，所以不按布尔解析：只有值恰好是 0（首尾空白不计）才关，没设、空串、
// 写成别的都算开——不会因为一个拼错的值悄悄把功能关掉。写什么都不会报配置错误。
func TestSourceDirectSwitch(t *testing.T) {
	for _, raw := range []string{"0", " 0 ", "\t0\n"} {
		if wantSettings(t, map[string]string{"OHPCD_CONTROL_SOURCE_DIRECT": raw}).SourceDirect {
			t.Errorf("%q：开关应当关上", raw)
		}
	}
	for _, raw := range []string{"", "1", "true", "false", "off", "no", "00", "0.0", "flase"} {
		if !wantSettings(t, map[string]string{"OHPCD_CONTROL_SOURCE_DIRECT": raw}).SourceDirect {
			t.Errorf("%q：开关应当是开的", raw)
		}
	}
	if !wantSettings(t, nil).SourceDirect {
		t.Error("没设时开关应当是开的")
	}
}
