package cifeature_test

import (
	"bytes"
	"errors"
	"os"
	"strings"
	"testing"

	"github.com/OpenHarmonyPCDeveloper/ohpcd-ci/internal/control/cifeature"
	"github.com/OpenHarmonyPCDeveloper/ohpcd-ci/internal/control/dispatch"
	"github.com/OpenHarmonyPCDeveloper/ohpcd-kernel/control"
	"github.com/OpenHarmonyPCDeveloper/ohpcd-kernel/control/apitest"
	"github.com/OpenHarmonyPCDeveloper/ohpcd-kernel/py"
)

// 接入层三项配置的金样重放（python_auth_golden.json 的 ingress 一节）。这个文件从内核仓库原样复制过来（内核的
// control/api/testdata/python_auth_golden.json，字节相同）：其余几节是内核的配置，还在内核里重放；ingress 这一节的
// 三项现在归 CI 读（cifeature.SettingsFromEnv），回调用的那枚令牌在内核的服务令牌表里，按装配时的做法取
// （package ci 的 NewServices）。
const authGolden = "testdata/python_auth_golden.json"

// 夹具里的两枚服务令牌与令牌表（占位值，不是凭证）。金样只记令牌在夹具里的名字。
const (
	goldenGatewayToken = "test-gateway-token"
	goldenIngressToken = "test-ingress-token"
)

var goldenIngressTables = map[string]string{
	"none":    "",
	"gateway": "gateway:" + goldenGatewayToken,
	"ingress": "Ingress:" + goldenIngressToken,
	"both":    "gateway:" + goldenGatewayToken + ",Ingress:" + goldenIngressToken,
}

var goldenIngressNames = map[string]string{goldenGatewayToken: "gateway", goldenIngressToken: "ingress"}

// goldenSplitMark：金样里拆开存的字符串用的分隔符（U+E000，专用区字符，录下来的内容里没有）。
const goldenSplitMark = "\uE000"

// goldenRestore：金样里拆开存的字符串，读入时删掉分隔符拼回原值。
func goldenRestore(raw []byte) []byte {
	return bytes.ReplaceAll(raw, []byte(goldenSplitMark), nil)
}

// TestGoldenAuthIngress：换几套环境变量各读一次配置——ingress_url / ingress_service_name 的规范形式、回调用的令牌是
// 令牌表里的哪一枚、接入层算不算配齐了；两项不合法时报的是哪个字段、哪一句。
func TestGoldenAuthIngress(t *testing.T) {
	data, err := os.ReadFile(authGolden)
	if err != nil {
		t.Fatal(err)
	}
	decoded, err := py.DecodeJSONOrdered(goldenRestore(data))
	if err != nil {
		t.Fatal(err)
	}
	doc, ok := decoded.(*py.OD)
	if !ok {
		t.Fatal("金样不是对象")
	}
	rows := apitest.List(t, doc, "ingress")
	if len(rows) == 0 {
		t.Fatal("金样里没有 ingress 一节")
	}
	for _, item := range rows {
		row := apitest.OD(t, item, "ingress 的元素")
		what := "ingress[" + apitest.Str(row, "case") + "]"
		table, known := goldenIngressTables[apitest.Str(row, "tokens")]
		if !known {
			t.Fatalf("%s：金样里的令牌表 %s 不认识", what, apitest.Str(row, "tokens"))
		}
		// 没记的这一项就不设（与「设了空串」是两回事）
		env := map[string]string{"OHPCD_CONTROL_SERVICE_TOKENS": table}
		if address, ok := apitest.Val(row, "url").(string); ok {
			env["OHPCD_CONTROL_INGRESS_URL"] = address
		}
		if name, ok := apitest.Val(row, "name").(string); ok {
			env["OHPCD_CONTROL_INGRESS_SERVICE_NAME"] = name
		}
		lookup := func(key string) (string, bool) {
			value, has := env[key]
			return value, has
		}
		st, err := cifeature.SettingsFromEnv(lookup)
		result := apitest.OD(t, apitest.Val(row, "result"), "result")
		if want := apitest.OptOD(result, "ok"); want != nil {
			if err != nil {
				t.Errorf("%s：得到 %v，金样是正常返回", what, err)
				continue
			}
			tokens, err := (&control.Settings{ServiceTokens: table}).ServiceTokenMap()
			if err != nil {
				t.Fatalf("%s：服务令牌表读不出来：%v", what, err)
			}
			calls := &dispatch.Service{Config: &dispatch.Config{
				IngressURL: st.IngressURL, IngressServiceName: st.IngressServiceName, IngressToken: tokens[st.IngressServiceName],
			}}
			var tokenName any
			if token, has := tokens[st.IngressServiceName]; has {
				tokenName = goldenIngressNames[token]
			}
			got := py.NewOD("ingress_url", st.IngressURL, "ingress_service_name", st.IngressServiceName,
				"ingress_token", tokenName, "ingress_configured", calls.IngressConfigured())
			apitest.Want(t, what, got, want)
			continue
		}
		raised := apitest.OptOD(result, "raised")
		if raised == nil || apitest.Str(raised, "class") != "ValidationError" {
			t.Fatalf("%s：金样里的结果既不是正常返回也不是 ValidationError", what)
		}
		var cfgErr *control.ConfigError
		if !errors.As(err, &cfgErr) {
			t.Errorf("%s：得到 %v，金样是配置校验不通过", what, err)
			continue
		}
		// 每一条是「字段、文案」：凑成 [[[字段], 文案], …] 再比（顺序也要一样）。pydantic 给校验器里抛的 ValueError 的
		// 文案加了一截「Value error, 」——那是 pydantic 自己的写法，不进控制面的任何应答，比较前去掉。
		fields := make([]any, 0, len(cfgErr.Errors))
		for _, one := range cfgErr.Errors {
			field, message, _ := strings.Cut(one, ": ")
			fields = append(fields, []any{[]any{field}, message})
		}
		want := make([]any, 0)
		for _, item := range apitest.List(t, raised, "errors") {
			pair, ok := item.([]any)
			if !ok || len(pair) != 2 {
				t.Fatalf("%s：ValidationError 的 errors 里有一项不是「[字段], 文案」", what)
			}
			message, _ := pair[1].(string)
			want = append(want, []any{pair[0], strings.TrimPrefix(message, "Value error, ")})
		}
		apitest.Want(t, what, py.NewOD("class", "ValidationError", "errors", fields), py.NewOD("class", "ValidationError", "errors", want))
	}
}
