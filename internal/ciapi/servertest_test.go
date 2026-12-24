package ciapi

// 不连库的单测用的小件：验签的设置、签令牌、发一条请求收回来的应答，以及只登记 CI 这一个功能包的服务端。
// 与内核 api 包里的同名小件是同一个写法（那边的在包外看不到）。

import (
	"bytes"
	"crypto/hmac"
	"crypto/sha256"
	"encoding/base64"
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"net/url"
	"strings"
	"testing"

	"github.com/OpenHarmonyPCDeveloper/ohpcd-kernel/control"
	"github.com/OpenHarmonyPCDeveloper/ohpcd-kernel/control/api"
	"github.com/OpenHarmonyPCDeveloper/ohpcd-kernel/control/domain"
	"github.com/OpenHarmonyPCDeveloper/ohpcd-kernel/py"
	"github.com/OpenHarmonyPCDeveloper/ohpcd-kernel/pydvalid"

	"github.com/OpenHarmonyPCDeveloper/ohpcd-ci/internal/control/cifeature"
	"github.com/OpenHarmonyPCDeveloper/ohpcd-ci/internal/control/dispatch"
)

const (
	testNow = 1_800_000_000.0

	// unset：夹具里表示「这个环境变量删掉」。
	unset = "\x00unset"
)

// 密钥与单元测试夹具同一套取值："p" * 48 + "Q1!~"（个数照 Python 那边数着写——金样里的令牌是拿它签的）。
var testSecret = strings.Repeat("p", 48) + "Q1!~"

func b64url(data []byte) string { return base64.RawURLEncoding.EncodeToString(data) }

func hmacSHA256(key, data []byte) []byte {
	m := hmac.New(sha256.New, key)
	m.Write(data)
	return m.Sum(nil)
}

// makeToken：与单测里的 make_token 同一个写法——头部 {"alg", "typ"}，载荷按 json.dumps 的缺省写法，HS256。
func makeToken(t *testing.T, payload *py.OD, secret, alg string) string {
	t.Helper()
	head, err := py.Dumps(py.NewOD("alg", alg, "typ", "JWT"))
	if err != nil {
		t.Fatal(err)
	}
	body, err := py.Dumps(payload)
	if err != nil {
		t.Fatal(err)
	}
	signing := b64url([]byte(head)) + "." + b64url([]byte(body))
	return signing + "." + b64url(hmacSHA256([]byte(secret), []byte(signing)))
}

// drop：tokenPayload 的 over 里表示「这个键不要」。
var drop = &struct{}{}

// tokenPayload：单测里的 payload()；over 里给出的键覆盖缺省的。
func tokenPayload(over map[string]any) *py.OD {
	d := py.NewOD("sub", "42", "username", "alice", "role", "admin", "iat", json.Number("1799999999"),
		"exp", json.Number("1800000600"), "jti", "x")
	for _, k := range []string{"sub", "username", "role", "iat", "exp", "jti"} {
		if v, ok := over[k]; ok {
			if v == drop {
				delete(d.Vals, k)
				for i, key := range d.Keys {
					if key == k {
						d.Keys = append(d.Keys[:i], d.Keys[i+1:]...)
						break
					}
				}
				continue
			}
			d.Set(k, v)
		}
	}
	return d
}

func strPtr(s string) *string { return &s }

// testSettings：单测夹具里的环境——管理员 alice / Bob，审批人 carol，缺省没有服务令牌。
func testSettings(t *testing.T, overrides map[string]string) *control.Settings {
	t.Helper()
	env := map[string]string{
		"OHPCD_CONTROL_DB_URL":             "postgresql+asyncpg://u:p@" + "127.0.0.1:5432/x",
		"OHPCD_CONTROL_PORTAL_JWT_SECRET":  testSecret,
		"OHPCD_CONTROL_ADMIN_USERNAMES":    "alice, Bob",
		"OHPCD_CONTROL_APPROVER_USERNAMES": "carol",
	}
	for k, v := range overrides {
		if v == unset {
			delete(env, k)
			continue
		}
		env[k] = v
	}
	s, err := control.SettingsFromEnv(func(key string) (string, bool) {
		val, ok := env[key]
		return val, ok
	})
	if err != nil {
		t.Fatal(err)
	}
	return s
}

func testAuth(t *testing.T, overrides map[string]string) *api.Auth {
	return &api.Auth{Settings: testSettings(t, overrides), Now: func() float64 { return testNow }}
}

// wantErr：断言 err 是指定状态码与 code 的业务错误，文案包含 contains（空串不查）。
func wantErr(t *testing.T, err error, status int, code, contains string) *domain.Error {
	t.Helper()
	e, ok := domain.AsError(err)
	if !ok {
		t.Fatalf("想要业务错误 %d %s，得到 %v", status, code, err)
	}
	if e.Status != status || e.Code != code {
		t.Fatalf("想要 %d %s，得到 %d %s（%s）", status, code, e.Status, e.Code, e.Message)
	}
	if contains != "" && !strings.Contains(e.Message, contains) {
		t.Fatalf("文案里没有 %q：%s", contains, e.Message)
	}
	return e
}

// serve：发一条请求、收回来的应答（方法、路径（可带查询串）、请求头、请求体）。
func serve(srv *api.Server, method, path string, headers [][2]string, content []byte) *httptest.ResponseRecorder {
	rawPath, rawQuery, _ := strings.Cut(path, "?")
	req := &http.Request{
		Method:     method,
		URL:        &url.URL{Path: rawPath, RawQuery: rawQuery},
		Proto:      "HTTP/1.1",
		ProtoMajor: 1,
		ProtoMinor: 1,
		RequestURI: path,
		Host:       "testserver",
		Header:     make(http.Header),
		Body:       http.NoBody,
	}
	for _, h := range headers {
		req.Header.Add(h[0], h[1])
	}
	if len(content) > 0 {
		req.Body = io.NopCloser(bytes.NewReader(content))
		req.ContentLength = int64(len(content))
	}
	rec := httptest.NewRecorder()
	srv.ServeHTTP(rec, req)
	return rec
}

// newTestServer：不连库的服务端——内核的处理器基类加上 CI 的处理器，路由表里只有内核的与 CI 登记的接口。
// 内核的服务 svc 由调用方给（多数是零值加上设置）；工位身份那一项由调用方按需换掉（见 api.Server）。
func newTestServer(t *testing.T, auth *api.Auth, svc *api.Services, h *handlers) *api.Server {
	t.Helper()
	if err := svc.RegisterFeature(ciFeature(h)); err != nil {
		t.Fatal(err)
	}
	srv := &api.Server{
		Auth:        auth,
		Handlers:    api.NewHandlers(svc),
		Routes:      svc.FeatureRoutes(),
		FeatureDocs: svc.FeatureDocs(),
		DocsEnabled: control.DocsEnabled(func(string) (string, bool) { return "", false }),
		OnPanic:     func(_ *http.Request, v any) {},
	}
	return srv
}

// dispatchConfig：手动触发入口的配置——CI 自己的两项配置（接入层地址、回调用的服务令牌叫什么）从给定的一份环境里读，
// 令牌本身取自内核的服务令牌表。做法同 ci.Feature 装配时的那几步。env 里没有接入层地址就是没配接入层。
func dispatchConfig(t *testing.T, auth *api.Auth, env map[string]string) *dispatch.Config {
	t.Helper()
	st, err := cifeature.SettingsFromEnv(func(key string) (string, bool) {
		v, ok := env[key]
		return v, ok
	})
	if err != nil {
		t.Fatal(err)
	}
	tokens, err := auth.Settings.ServiceTokenMap()
	if err != nil {
		t.Fatal(err)
	}
	return &dispatch.Config{IngressURL: st.IngressURL, IngressServiceName: st.IngressServiceName, IngressToken: tokens[st.IngressServiceName]}
}

// registerBodyModels：把 CI 的请求体模型登记进内核的登记表。装配时这一步由 Services.RegisterFeature 经 Feature.BodyModels
// 做；不经过装配的测试自己登记（同一个功能包重复登记同一个类名不算错）。
func registerBodyModels(t *testing.T) {
	t.Helper()
	svc := &api.Services{}
	part := ciFeature(newHandlers(api.NewHandlerBase(svc), &Services{}))
	if err := api.RegisterBodyModels(part.Name, part.BodyModels...); err != nil {
		t.Fatal(err)
	}
}

// raValidate：按类名取 CI 的请求体模型，核对一份请求体。
func raValidate(t *testing.T, name string, body *py.OD) (*py.OD, []pydvalid.Issue) {
	t.Helper()
	registerBodyModels(t)
	m := api.BodyModel(name)
	if m == nil {
		t.Fatalf("没有请求体模型 %s", name)
	}
	return m.Validate(body)
}

// raJSON：校验后的值按 JSON 写出来（键序照模型声明序，缺省的补上，可空值是 null）。
func raJSON(t *testing.T, name string, body *py.OD) string {
	t.Helper()
	out, issues := raValidate(t, name, body)
	if len(issues) > 0 {
		t.Fatalf("%s 不应报错：%v", name, issues)
	}
	text, err := py.Dumps(out)
	if err != nil {
		t.Fatal(err)
	}
	return string(text)
}

// raRejected：请求体应当被指定模型拒绝（至少一条错误）；每条错误的 loc 都以给出的字段名开头。
func raRejected(t *testing.T, name string, body *py.OD, fields ...string) {
	t.Helper()
	out, issues := raValidate(t, name, body)
	if out != nil || len(issues) == 0 {
		t.Fatalf("%s 应当拒绝 %#v", name, body)
	}
	if len(fields) > 0 && len(issues) != len(fields) {
		t.Fatalf("%s 报了 %d 条错误（%v），应为 %d 条", name, len(issues), issues, len(fields))
	}
	for i, is := range issues {
		if len(is.Loc) == 0 {
			t.Fatalf("%s 第 %d 条错误没有 loc：%v", name, i, is)
		}
		if len(fields) > 0 && is.Loc[0] != fields[i] {
			t.Fatalf("%s 第 %d 条错误落在 %v，应为 %q", name, i, is.Loc, fields[i])
		}
	}
}
