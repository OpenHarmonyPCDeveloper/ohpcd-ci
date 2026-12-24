package ingress

// 配置的读取与校验：缺省值、设了但为空、密钥质量、地址的写法、报错不回显值。

import (
	"strings"
	"testing"
)

func envLookup(env map[string]string) func(string) (string, bool) {
	return func(name string) (string, bool) {
		v, ok := env[name]
		return v, ok
	}
}

// with：在 base 上改几个变量（不改 base）。
func with(base map[string]string, kv ...string) map[string]string {
	out := map[string]string{}
	for k, v := range base {
		out[k] = v
	}
	for i := 0; i+1 < len(kv); i += 2 {
		out[kv[i]] = kv[i+1]
	}
	return out
}

func loadConfigErr(t *testing.T, env map[string]string) error {
	t.Helper()
	_, err := LoadConfig(envLookup(env))
	if err == nil {
		t.Fatal("配置应当报错，却通过了")
	}
	return err
}

func loadConfigOK(t *testing.T, env map[string]string) *Config {
	t.Helper()
	cfg, err := LoadConfig(envLookup(env))
	if err != nil {
		t.Fatalf("配置应当可用，却报错: %v", err)
	}
	return cfg
}

func TestLoadConfigDefaults(t *testing.T) {
	cfg := loadConfigOK(t, nil)
	wantEqual(t, "env", cfg.Env, "dev")
	wantEqual(t, "host", cfg.Host, "127.0.0.1")
	wantEqual(t, "port", cfg.Port, 8092)
	wantEqual(t, "db_path", cfg.DBPath, "/var/lib/ohpcd-webhook/engine.db")
	wantEqual(t, "log_level", cfg.LogLevel, "INFO")
	wantEqual(t, "control_base_url", cfg.ControlBaseURL, "http://127.0.0.1:8091")
	wantEqual(t, "repo_provider", cfg.RepoProvider, "atomgit")
	wantEqual(t, "secrets", len(cfg.Secrets), 0)
	wantEqual(t, "max_body_bytes", cfg.MaxBodyBytes, 1<<20)
	wantEqual(t, "workflow_dir", cfg.WorkflowDir, ".github/workflows")
	wantEqual(t, "forge_mode", cfg.ForgeMode, "atomgit")
	wantEqual(t, "atomgit_api_base", cfg.AtomgitAPIBase, "https://api.atomgit.com/api/v5")
	wantEqual(t, "local_writers", len(cfg.LocalWriters), 0)
	wantEqual(t, "loops_enabled", cfg.LoopsEnabled, true)
	// 投递处理的兜底间隔（新投递落账本时循环被叫醒，不等它）；结果回写按自己的间隔转
	wantEqual(t, "poll_interval_seconds", cfg.PollIntervalSeconds, 2.0)
	wantEqual(t, "writeback_interval_seconds", cfg.WritebackIntervalSeconds, 1.0)
	wantEqual(t, "writeback_enabled", cfg.WritebackEnabled, true)
	wantEqual(t, "cancel_superseded", cfg.CancelSuperseded, true)
	wantEqual(t, "public_base_url", cfg.PublicBaseURL, "")
}

func TestEmptyVariablesCountAsUnset(t *testing.T) {
	// env 文件里写 `OHPCD_WEBHOOK_PORT=`：systemd 的 EnvironmentFile 没法「取消设置」，空值就是没设
	cfg := loadConfigOK(t, map[string]string{
		"OHPCD_WEBHOOK_PORT":           "",
		"OHPCD_WEBHOOK_DB_PATH":        "",
		"OHPCD_WEBHOOK_WEBHOOK_SECRET": "",
	})
	wantEqual(t, "port", cfg.Port, 8092)
	wantEqual(t, "db_path", cfg.DBPath, "/var/lib/ohpcd-webhook/engine.db")
	wantEqual(t, "secrets", len(cfg.Secrets), 0)
}

func TestSecretQualityIsCheckedPerSecret(t *testing.T) {
	const controlOK = "OHPCD_WEBHOOK_CONTROL_TOKEN"
	const secretKey = "OHPCD_WEBHOOK_WEBHOOK_SECRET"
	control := map[string]string{controlOK: strings.Repeat("x", 40)}
	secret := map[string]string{secretKey: strings.Repeat("a", 20)}

	wantContains(t, "过短的 webhook_secret", loadConfigErr(t,
		with(control, secretKey, "short-secret")).Error(), "太短")
	wantContains(t, "过短的 control_token", loadConfigErr(t,
		with(secret, controlOK, "tooshort")).Error(), "太短")
	wantContains(t, "不足 16 字节的 webhook_secret", loadConfigErr(t,
		with(control, secretKey, strings.Repeat("a", 15))).Error(), "太短")
	// 示例值：出现在任何环境都意味着有人照抄了示例配置
	for weak := range knownInsecureSecrets {
		wantContains(t, "示例值密钥被拒", loadConfigErr(t,
			with(control, secretKey, weak)).Error(), "示例值")
	}
	// 每一把单独查：多把密钥里夹一把短的也不行
	wantContains(t, "多把里夹一把短的", loadConfigErr(t,
		with(control, secretKey, strings.Repeat("a", 20)+",short")).Error(), "太短")
	// control_token 是我们自己的服务令牌：32 字节
	wantContains(t, "31 字节的 control_token", loadConfigErr(t,
		with(secret, controlOK, strings.Repeat("x", 31))).Error(), "control_token 太短")
	// 托管平台的个人令牌多长由平台定（AtomGit 实测 24 字节）：够 16 字节就收，残缺的仍拒
	cfg := loadConfigOK(t, with(secret, controlOK, strings.Repeat("x", 40), "OHPCD_WEBHOOK_ATOMGIT_TOKEN", strings.Repeat("t", 24)))
	wantEqual(t, "atomgit_token", cfg.AtomgitToken, strings.Repeat("t", 24))
	wantContains(t, "过短的 atomgit_token", loadConfigErr(t,
		with(secret, controlOK, strings.Repeat("x", 40), "OHPCD_WEBHOOK_ATOMGIT_TOKEN", strings.Repeat("t", 15))).Error(),
		"atomgit_token 太短")
}

func TestProdRequiresTokensAndLocalModeRequiresARoot(t *testing.T) {
	prod := map[string]string{"OHPCD_WEBHOOK_ENV": "prod"}
	wantContains(t, "prod 缺 control_token", loadConfigErr(t,
		with(prod, "OHPCD_WEBHOOK_WEBHOOK_SECRET", strings.Repeat("a", 20))).Error(), "prod 环境必须配置 control_token")
	wantContains(t, "prod 缺 webhook_secret", loadConfigErr(t,
		with(prod, "OHPCD_WEBHOOK_CONTROL_TOKEN", strings.Repeat("x", 40))).Error(), "prod 环境必须配置 webhook_secret")
	wantContains(t, "local 缺 root", loadConfigErr(t,
		map[string]string{"OHPCD_WEBHOOK_FORGE_MODE": "local"}).Error(), "forge_mode=local")

	ok := loadConfigOK(t, with(prod,
		"OHPCD_WEBHOOK_CONTROL_TOKEN", strings.Repeat("x", 40),
		"OHPCD_WEBHOOK_WEBHOOK_SECRET", strings.Repeat("a", 20)))
	wantEqual(t, "secrets", ok.Secrets, []string{strings.Repeat("a", 20)})
	wantEqual(t, "secrets（逗号分隔、带空白与空项）", loadConfigOK(t, map[string]string{
		"OHPCD_WEBHOOK_WEBHOOK_SECRET": strings.Repeat("a", 20) + ", " + strings.Repeat("b", 20) + " ,",
	}).Secrets, []string{strings.Repeat("a", 20), strings.Repeat("b", 20)})
	writers := loadConfigOK(t, map[string]string{"OHPCD_WEBHOOK_LOCAL_WRITERS": " a, b ,, "}).LocalWriters
	wantEqual(t, "local_writers", writers, map[string]bool{"a": true, "b": true})
}

// prod 环境里四个平台地址都必须是 https：平台令牌放在请求头里交给它们，走 http 等于明文传输。
func TestProdRequiresThePlatformAddressesToBeHTTPS(t *testing.T) {
	prod := with(map[string]string{"OHPCD_WEBHOOK_ENV": "prod"},
		"OHPCD_WEBHOOK_CONTROL_TOKEN", strings.Repeat("x", 40),
		"OHPCD_WEBHOOK_WEBHOOK_SECRET", strings.Repeat("a", 20))
	loadConfigOK(t, prod) // 缺省的四个地址都是 https
	for _, name := range []string{"ATOMGIT_API_BASE", "GIT_BASE_URL", "GITHUB_API_BASE", "GITHUB_GIT_BASE_URL"} {
		wantContains(t, "prod 下 "+name+" 走 http", loadConfigErr(t,
			with(prod, "OHPCD_WEBHOOK_"+name, "http://forge.example.test")).Error(),
			"prod 环境的 "+strings.ToLower(name)+" 必须是 https")
	}
	// 测试环境、内网里的实例不强制
	loadConfigOK(t, with(map[string]string{"OHPCD_WEBHOOK_ENV": "test", "OHPCD_WEBHOOK_GIT_BASE_URL": "http://192.0.2.10:3000"}))
}

func TestControlBaseURLMustNotCarryAPath(t *testing.T) {
	// 客户端自己拼 /v1/...：配置里再带一截 /v1 就成了 /v1/v1，启动时就该拦下
	good := loadConfigOK(t, map[string]string{"OHPCD_WEBHOOK_CONTROL_BASE_URL": "http://127.0.0.1:8091/"})
	wantEqual(t, "control_base_url（尾部斜杠去掉）", good.ControlBaseURL, "http://127.0.0.1:8091")
	for _, bad := range []string{"http://127.0.0.1:8091/v1", "127.0.0.1:8091", "http://host/api?x=1", "ftp://host", "http://host/#frag"} {
		wantContains(t, "control_base_url="+bad, loadConfigErr(t,
			map[string]string{"OHPCD_WEBHOOK_CONTROL_BASE_URL": bad}).Error(), "control_base_url")
	}
}

func TestRepoProviderIsNormalisedAndChecked(t *testing.T) {
	wantEqual(t, "repo_provider", loadConfigOK(t,
		map[string]string{"OHPCD_WEBHOOK_REPO_PROVIDER": " AtomGit "}).RepoProvider, "atomgit")
	wantEqual(t, "repo_provider 缺省", loadConfigOK(t, nil).RepoProvider, "atomgit")
	for _, bad := range []string{"ohpcd-demo/hello", "-x", "a b", "Atom/Git"} {
		wantContains(t, "repo_provider", loadConfigErr(t,
			map[string]string{"OHPCD_WEBHOOK_REPO_PROVIDER": bad}).Error(), "repo_provider")
	}
	// 设了但为空 = 没设 = 缺省
	loadConfigOK(t, map[string]string{"OHPCD_WEBHOOK_REPO_PROVIDER": ""})
}

func TestNumericAndFlagFields(t *testing.T) {
	cases := []struct {
		name, value, want string
	}{
		{"OHPCD_WEBHOOK_PORT", "abc", "port 要是整数"},
		{"OHPCD_WEBHOOK_PORT", "1000", "port 不能小于 1024"},
		{"OHPCD_WEBHOOK_PORT", "70000", "port 不能大于 65535"},
		{"OHPCD_WEBHOOK_MAX_BODY_BYTES", "1023", "max_body_bytes 不能小于 1024"},
		{"OHPCD_WEBHOOK_MAX_BODY_BYTES", "16777217", "max_body_bytes 不能大于 16777216"},
		{"OHPCD_WEBHOOK_POLL_INTERVAL_SECONDS", "x", "poll_interval_seconds 要是数字"},
		{"OHPCD_WEBHOOK_POLL_INTERVAL_SECONDS", "0.1", "poll_interval_seconds 不能小于 0.2"},
		{"OHPCD_WEBHOOK_WRITEBACK_INTERVAL_SECONDS", "x", "writeback_interval_seconds 要是数字"},
		{"OHPCD_WEBHOOK_WRITEBACK_INTERVAL_SECONDS", "0.1", "writeback_interval_seconds 不能小于 0.2"},
		{"OHPCD_WEBHOOK_LOOPS_ENABLED", "maybe", "loops_enabled 只能是 true / false"},
		{"OHPCD_WEBHOOK_ENV", "staging", "env 只能是 dev / test / prod"},
		{"OHPCD_WEBHOOK_LOG_LEVEL", "verbose", "log_level 只能是 DEBUG / INFO / WARNING / ERROR"},
		{"OHPCD_WEBHOOK_FORGE_MODE", "gitlab", "forge_mode 只能是 atomgit / local"},
	}
	for _, c := range cases {
		wantContains(t, c.name+"="+c.value, loadConfigErr(t, map[string]string{c.name: c.value}).Error(), c.want)
	}
	// pydantic 认的布尔多写法
	for value, want := range map[string]bool{"1": true, "true": true, "TRUE": true, "yes": true, "on": true, "0": false, "false": false, "no": false, "OFF": false} {
		cfg := loadConfigOK(t, map[string]string{
			"OHPCD_WEBHOOK_LOOPS_ENABLED":     value,
			"OHPCD_WEBHOOK_CANCEL_SUPERSEDED": value,
			"OHPCD_WEBHOOK_WRITEBACK_ENABLED": value,
		})
		wantEqual(t, "loops_enabled="+value, cfg.LoopsEnabled, want)
		wantEqual(t, "cancel_superseded="+value, cfg.CancelSuperseded, want)
		wantEqual(t, "writeback_enabled="+value, cfg.WritebackEnabled, want)
	}
	cfg := loadConfigOK(t, map[string]string{"OHPCD_WEBHOOK_PORT": " 9100 ", "OHPCD_WEBHOOK_POLL_INTERVAL_SECONDS": "2.5",
		"OHPCD_WEBHOOK_WRITEBACK_INTERVAL_SECONDS": " 3 ", "OHPCD_WEBHOOK_LOG_LEVEL": "debug"})
	wantEqual(t, "port（带空白）", cfg.Port, 9100)
	wantEqual(t, "poll_interval_seconds", cfg.PollIntervalSeconds, 2.5)
	wantEqual(t, "writeback_interval_seconds（带空白）", cfg.WritebackIntervalSeconds, 3.0)
	wantEqual(t, "log_level（统一大写）", cfg.LogLevel, "DEBUG")
	// 设了但为空 = 没设 = 缺省
	cfg = loadConfigOK(t, map[string]string{"OHPCD_WEBHOOK_WRITEBACK_INTERVAL_SECONDS": ""})
	wantEqual(t, "writeback_interval_seconds 空值按缺省", cfg.WritebackIntervalSeconds, 1.0)
}

func TestValidationErrorsDoNotEchoTheValues(t *testing.T) {
	// 报错会进 journal：不能把密钥、令牌带出去
	const secretValue = "short-sec-9"
	const tokenValue = "token-value-7"
	err := loadConfigErr(t, map[string]string{
		"OHPCD_WEBHOOK_WEBHOOK_SECRET":   secretValue,
		"OHPCD_WEBHOOK_ATOMGIT_TOKEN":    tokenValue,
		"OHPCD_WEBHOOK_PORT":             "not-a-port",
		"OHPCD_WEBHOOK_CONTROL_BASE_URL": "http://user:pw@" + "host/v1",
	})
	msg := err.Error()
	for _, secret := range []string{secretValue, tokenValue, "not-a-port", "user:pw"} {
		if strings.Contains(msg, secret) {
			t.Fatalf("报错回显了输入值 %q: %s", secret, msg)
		}
	}
	// 一次报全（与 pydantic 一样）：四个变量都该有自己的那一条
	for _, name := range []string{"webhook_secret", "atomgit_token", "port", "control_base_url"} {
		wantContains(t, "报错里应当有 "+name, msg, name)
	}
}
