package runs

// 按仓库名建 run 时仓库归哪个租户。接入层的事件里只有「托管平台 + 仓库名」。

import (
	"strings"
	"testing"

	"github.com/OpenHarmonyPCDeveloper/ohpcd-kernel/control/domain"
)

var (
	ntTenant = "22222222-2222-4222-8222-222222222222" // 默认租户
	ntOther  = "55555555-5555-4555-8555-555555555555" // 另一家
	ntThird  = "66666666-6666-4666-8666-666666666666" // 第三家
)

// ntOpt：空串 = 没给（nil）。
func ntOpt(s string) *string {
	if s == "" {
		return nil
	}
	return &s
}

func TestTenantForNamedRepoFollowsTheRegistration(t *testing.T) {
	for _, c := range []struct {
		registered []string
		tenantID   string // 调用方指明的租户（空 = 没给）
		defaultID  string // 配置的默认租户（空 = 没配）
		want       string
	}{
		// 只有默认租户登记了：归默认租户
		{[]string{ntTenant}, "", ntTenant, ntTenant},
		// 默认租户没有、只有另一家登记了：归那一家的仓库
		{[]string{ntOther}, "", ntTenant, ntOther},
		// 两家都登记了：默认租户优先
		{[]string{ntOther, ntTenant}, "", ntTenant, ntTenant},
		// 没配默认租户、只有一家登记：归那一家
		{[]string{ntOther}, "", "", ntOther},
		// 调用方指明了租户：按它（仓库登记过就要求登记在该租户下）
		{[]string{ntTenant, ntOther}, ntOther, ntTenant, ntOther},
		// 还没登记过：在指明的（或默认的）租户下登记
		{nil, ntOther, ntTenant, ntOther},
		{nil, "", ntTenant, ntTenant},
	} {
		got, err := tenantForNamedRepo(c.registered, ntOpt(c.tenantID), ntOpt(c.defaultID), "o/r")
		if err != nil {
			t.Errorf("登记 %v / 指明 %q / 默认 %q：%v", c.registered, c.tenantID, c.defaultID, err)
			continue
		}
		if got != c.want {
			t.Errorf("登记 %v / 指明 %q / 默认 %q：得到 %s，应为 %s", c.registered, c.tenantID, c.defaultID, got, c.want)
		}
	}
}

func TestTenantForNamedRepoRefusesWhenTheTenantIsUnclear(t *testing.T) {
	for _, c := range []struct {
		registered []string
		tenantID   string
		defaultID  string
		why        string
	}{
		// 登记在两家租户下、又没指明归谁：不猜
		{[]string{ntTenant, ntOther}, "", "", "多个租户"},
		{[]string{ntOther, ntThird}, "", ntTenant, "多个租户"},
		// 指明的租户没有登记这个仓库
		{[]string{ntOther}, ntTenant, ntTenant, "不属于该租户"},
		// 谁都没登记、又没有默认租户可用
		{nil, "", "", "必须给 tenant_id"},
	} {
		_, err := tenantForNamedRepo(c.registered, ntOpt(c.tenantID), ntOpt(c.defaultID), "o/r")
		de, ok := domain.AsError(err)
		if !ok || de.Status != 422 || de.Code != domain.CodeValidation {
			t.Errorf("登记 %v / 指明 %q / 默认 %q：想要 422 validation_error，得到 %v", c.registered, c.tenantID, c.defaultID, err)
			continue
		}
		if !strings.Contains(de.Message, c.why) {
			t.Errorf("登记 %v / 指明 %q / 默认 %q：文案 %q 里没有 %q", c.registered, c.tenantID, c.defaultID, de.Message, c.why)
		}
	}
}
