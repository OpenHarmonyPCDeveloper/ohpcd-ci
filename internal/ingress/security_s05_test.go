package ingress

// 接入层到控制面的地址不在本机时必须用 https——接入层用服务令牌调控制面（它的权限
// 与管理员基本相当），明文 http 等于把它交给路上看得到流量的人。确有必要时用 OHPCD_WEBHOOK_ALLOW_INSECURE_HTTP=1
// 明确放行，启动时提醒一次。Runner 那边是同一条规矩。

import (
	"bytes"
	"path/filepath"
	"strings"
	"testing"
)

// s05Env：除控制面地址之外都能通过校验的一组变量（控制面地址由各个用例自己给）。
func s05Env() map[string]string {
	return map[string]string{
		"OHPCD_WEBHOOK_ENV":            "test",
		"OHPCD_WEBHOOK_CONTROL_TOKEN":  testToken,
		"OHPCD_WEBHOOK_WEBHOOK_SECRET": testSecret,
	}
}

// 本机（回环地址）上的 http 不出本机，照旧可以；缺省值也是。
func TestS05_LoopbackPlainHTTPStaysAllowed(t *testing.T) {
	for _, base := range []string{"", "http://127.0.0.1:8091", "http://localhost:8091", "http://LOCALHOST:8091",
		"http://[::1]:8091", "http://127.9.9.9:8091"} {
		env := s05Env()
		if base != "" {
			env["OHPCD_WEBHOOK_CONTROL_BASE_URL"] = base
		}
		cfg := loadConfigOK(t, env)
		wantBool(t, "control_base_url="+base, cfg.InsecureHTTP, false)
	}
}

// s05Host：地址里的主机那一段（小写），用来核对报错有没有回显它。
func s05Host(base string) string {
	host := strings.TrimPrefix(strings.ToLower(base), "http://")
	if i := strings.LastIndex(host, ":"); i >= 0 && !strings.HasSuffix(host, "]") {
		host = host[:i]
	}
	return host
}

// 不在本机（别的地址、别的主机名、0.0.0.0、任意地址）的明文 http：配置错误。报错里说清怎么放行，也不回显地址。
func TestS05_PlainHTTPOffTheLoopbackIsRefused(t *testing.T) {
	for _, base := range []string{
		"http://10.0.0.5:8091", "http://192.168.0.20:8091", "http://control.invalid", "http://0.0.0.0:8091",
		"http://[::]:8091", "HTTP://example.invalid",
	} {
		err := loadConfigErr(t, with(s05Env(), "OHPCD_WEBHOOK_CONTROL_BASE_URL", base))
		what := "control_base_url=" + base
		wantContains(t, what, err.Error(), "控制面不在本机，必须用 https")
		wantContains(t, what, err.Error(), "OHPCD_WEBHOOK_ALLOW_INSECURE_HTTP=1")
		if host := s05Host(base); strings.Contains(strings.ToLower(err.Error()), host) {
			t.Errorf("%s：报错里回显了地址 %q", what, err.Error())
		}
	}
}

// 放行的开关只认 1（前后空白不要紧）；别的写法都等于没放行。
func TestS05_TheSwitchOnlyAcceptsOne(t *testing.T) {
	const remote = "http://10.0.0.5:8091"
	for _, raw := range []string{"", " ", "true", "yes", "on", "01", "0", "2"} {
		loadConfigErr(t, with(s05Env(), "OHPCD_WEBHOOK_CONTROL_BASE_URL", remote,
			"OHPCD_WEBHOOK_ALLOW_INSECURE_HTTP", raw))
	}
	for _, raw := range []string{"1", " 1 ", "1\n"} {
		cfg := loadConfigOK(t, with(s05Env(), "OHPCD_WEBHOOK_CONTROL_BASE_URL", remote,
			"OHPCD_WEBHOOK_ALLOW_INSECURE_HTTP", raw))
		wantBool(t, "开关="+raw, cfg.AllowInsecureHTTP, true)
		wantBool(t, "开关="+raw, cfg.InsecureHTTP, true)
	}
}

// https 不是明文：开关打开也不算放行的明文连接，启动时不提醒。
func TestS05_HTTPSIsNotPlainHTTP(t *testing.T) {
	cfg := loadConfigOK(t, with(s05Env(), "OHPCD_WEBHOOK_CONTROL_BASE_URL", "https://10.0.0.5:8091",
		"OHPCD_WEBHOOK_ALLOW_INSECURE_HTTP", "1"))
	wantBool(t, "https 的控制面地址", cfg.InsecureHTTP, false)
}

// 启动提醒：放行了「不在本机的明文 http」时日志里有一条警告；回环地址与 https 没有这条。
func TestS05_StartupWarnsAboutPlainHTTP(t *testing.T) {
	start := func(t *testing.T, base, allow string) string {
		t.Helper()
		root := t.TempDir()
		var logs bytes.Buffer
		cfg := loadConfigOK(t, with(s05Env(),
			"OHPCD_WEBHOOK_DB_PATH", filepath.Join(root, "engine.db"),
			"OHPCD_WEBHOOK_FORGE_MODE", "local",
			"OHPCD_WEBHOOK_LOCAL_ROOT", filepath.Join(root, "forge"),
			"OHPCD_WEBHOOK_CONTROL_BASE_URL", base,
			"OHPCD_WEBHOOK_ALLOW_INSECURE_HTTP", allow,
		))
		rt, err := NewRuntimeLoggingTo(cfg, &logs)
		if err != nil {
			t.Fatalf("控制面地址 %s：运行时没建起来：%v", base, err)
		}
		rt.Stop()
		return logs.String()
	}
	const warning = "控制面不在本机，却用着明文 http"
	logs := start(t, "http://10.0.0.5:8091", "1")
	wantContains(t, "放行的明文 http", logs, warning)
	wantContains(t, "放行的明文 http", logs, "OHPCD_WEBHOOK_ALLOW_INSECURE_HTTP=1")
	// 告警里不写控制面的地址，也不带令牌
	if strings.Contains(logs, "10.0.0.5") || strings.Contains(logs, testToken) {
		t.Errorf("启动告警里带了地址或令牌：%q", logs)
	}
	for _, c := range []struct{ base, allow string }{
		{"http://127.0.0.1:8091", ""}, {"http://localhost:8091", "1"}, {"https://10.0.0.5:8091", "1"},
	} {
		if logs := start(t, c.base, c.allow); strings.Contains(logs, warning) {
			t.Errorf("控制面地址 %s（开关 %q）不该有明文 http 的告警：%q", c.base, c.allow, logs)
		}
	}
}
