package cifeature

import (
	"net/url"
	"strconv"
	"strings"
	"unicode"

	"github.com/OpenHarmonyPCDeveloper/ohpcd-kernel/control"
	"github.com/OpenHarmonyPCDeveloper/ohpcd-kernel/control/domain"
	"github.com/OpenHarmonyPCDeveloper/ohpcd-kernel/py"
)

// Config：CI 读的配置项（进程环境变量）：手动触发入口的地址、回调接入层用的服务令牌在内核的服务令牌表里的名字、
// 源码直连的总开关。三项都是可选的；读法与校验见 LoadSettings。
func Config() []domain.ConfigDecl {
	return []domain.ConfigDecl{
		{Env: "OHPCD_CONTROL_INGRESS_URL"},
		{Env: "OHPCD_CONTROL_INGRESS_SERVICE_NAME"},
		{Env: "OHPCD_CONTROL_SOURCE_DIRECT"},
	}
}

// DefaultIngressServiceName：OHPCD_CONTROL_INGRESS_SERVICE_NAME 的缺省值。
const DefaultIngressServiceName = "ingress"

// IngressURLBad：OHPCD_CONTROL_INGRESS_URL 校验不过时的那一句。
const IngressURLBad = "ingress_url 必须是 http(s)://<主机>[:端口] 的绝对地址，不带路径、查询串或用户信息"

// Settings：CI 的配置——Config 里那三项的值。
type Settings struct {
	// IngressURL：手动触发入口——本进程出站回调 CI 接入层的地址（OHPCD_CONTROL_INGRESS_URL）。存规范形式（首尾空白与
	// 末尾的 / 去掉）；空串 = 没有接入层。
	IngressURL string
	// IngressServiceName：回调接入层用的服务令牌在内核的服务令牌表里的名字（OHPCD_CONTROL_INGRESS_SERVICE_NAME）；
	// 缺省 DefaultIngressServiceName。存规范形式（首尾空白去掉、转小写）。
	IngressServiceName string
	// SourceDirect：源码直连的总开关（OHPCD_CONTROL_SOURCE_DIRECT，缺省开）。
	SourceDirect bool
}

// LoadSettings：读 CI 的配置，规矩同内核的 control.LoadSettings——进程环境变量优先，其次当前目录的 .env 文件；
// 首次调用即校验，配置错误在启动时报出来，不留到第一个请求。校验失败返回 *control.ConfigError（只列「字段： 原因」）。
func LoadSettings() (*Settings, error) { return SettingsFromEnv(control.Lookup()) }

// SettingsFromEnv：从给定的取值函数装配并校验 CI 的配置。key 是带前缀的全名；第二个返回值表示「有没有设置」
// （设置了但为空串与「没设置」是两回事，同内核）。
func SettingsFromEnv(lookup func(key string) (string, bool)) (*Settings, error) {
	s := &Settings{IngressServiceName: DefaultIngressServiceName, SourceDirect: true}
	var errs []string
	get := func(field string) (string, bool) {
		return lookup(control.EnvPrefix + strings.ToUpper(field))
	}
	fail := func(field, msg string) {
		errs = append(errs, field+": "+msg)
	}
	if v, ok := get("ingress_url"); ok {
		cleaned, msg := CheckIngressURL(v)
		if msg != "" {
			fail("ingress_url", msg)
		} else {
			s.IngressURL = cleaned
		}
	}
	if v, ok := get("ingress_service_name"); ok {
		name, msg := control.CheckServiceName(v)
		if msg != "" {
			fail("ingress_service_name", "ingress_service_name "+msg)
		} else {
			s.IngressServiceName = name
		}
	}
	// 源码直连的总开关不按布尔解析：只有值恰好是 "0"（首尾空白不计）才关，其余（没设、空串、写成别的）都是开
	if v, ok := get("source_direct"); ok && strings.TrimSpace(v) == "0" {
		s.SourceDirect = false
	}
	if len(errs) > 0 {
		return nil, &control.ConfigError{Errors: errs}
	}
	return s, nil
}

// CheckIngressURL：接入层的地址只能是 http(s)://<主机>[:端口]，仅此而已——路径、查询串、片段、用户信息一律不要
// （出站只连这一个地址；带用户信息的地址会把口令写进配置和日志）。首尾空白与末尾的 / 去掉后是存下来的规范形式，
// 空串 = 没有接入层。返回 (规范形式, 报错文案)；文案为空表示通过。
func CheckIngressURL(raw string) (string, string) {
	cleaned := strings.TrimRight(py.Strip(raw), "/")
	if cleaned == "" {
		return "", ""
	}
	for _, ch := range py.Runes(cleaned) {
		// 拒收控制字符与空白：码位小于 32、等于 127，或者空白字符（按 unicode.IsSpace，即 White_Space 判）
		if ch < 32 || ch == 127 || unicode.IsSpace(ch) {
			return "", IngressURLBad
		}
	}
	u, err := url.Parse(cleaned)
	if err != nil {
		// 地址解析不了（IPv6 地址的方括号不配对、端口不是数字）同样不收
		return "", IngressURLBad
	}
	if port := u.Port(); port != "" {
		n, err := strconv.Atoi(port)
		// 端口 0 与超出 16 位范围的都不收
		if err != nil || n < 1 || n > 65535 {
			return "", IngressURLBad
		}
	}
	if (u.Scheme != "http" && u.Scheme != "https") || u.Hostname() == "" || u.User != nil ||
		u.Path != "" || u.RawQuery != "" || u.Fragment != "" || strings.ContainsAny(cleaned, "?#") {
		return "", IngressURLBad
	}
	return cleaned, ""
}
