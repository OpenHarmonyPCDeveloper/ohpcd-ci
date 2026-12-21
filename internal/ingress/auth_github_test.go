package ingress

// GitHub 投递的验签：只认 X-Hub-Signature-256。AtomGit 的验签（Verify）原样不动。

import (
	"net/http"
	"strings"
	"testing"
)

func TestGitHubDeliveryAcceptsTheHubSignature(t *testing.T) {
	sig := Signature(authSecret, authBody)
	h := headers(map[string]string{HubSignatureHeader: sig})
	wantBool(t, "合法签名", VerifySource(SourceGitHub, authBody, h, []string{authSecret}), true)
	wantBool(t, "两把密钥里的第二把", VerifySource(SourceGitHub, authBody,
		headers(map[string]string{HubSignatureHeader: Signature(authOther, authBody)}),
		[]string{authSecret, authOther}), true)
	// 请求头名字不分大小写、值两端空白不计、十六进制不分大小写
	h = http.Header{}
	h.Set("x-hub-signature-256", "  "+strings.ToUpper(sig)+" \t")
	wantBool(t, "头名小写 + 大写十六进制 + 两端空白", VerifySource(SourceGitHub, authBody, h, []string{authSecret}), true)
}

func TestGitHubDeliveryRejectsEverythingElse(t *testing.T) {
	cases := []struct {
		name    string
		headers map[string]string
		secrets []string
	}{
		{"没带签名头", nil, []string{authSecret}},
		{"签名不对", map[string]string{HubSignatureHeader: Signature(authOther, authBody)}, []string{authSecret}},
		{"签名是别的内容的", map[string]string{HubSignatureHeader: Signature(authSecret, []byte("{}"))}, []string{authSecret}},
		{"只带了 AtomGit 的密码头", map[string]string{TokenHeader: authSecret}, []string{authSecret}},
		{"只带了 AtomGit 的签名头（算法相同、头名不同）", map[string]string{SignatureHeader: Signature(authSecret, authBody)}, []string{authSecret}},
		{"没有 sha256= 前缀", map[string]string{HubSignatureHeader: strings.TrimPrefix(Signature(authSecret, authBody), "sha256=")}, []string{authSecret}},
		{"没配密钥", map[string]string{HubSignatureHeader: Signature(authSecret, authBody)}, nil},
		{"只配了空串", map[string]string{HubSignatureHeader: Signature("", authBody)}, []string{""}},
	}
	for _, c := range cases {
		wantBool(t, c.name, VerifySource(SourceGitHub, authBody, headers(c.headers), c.secrets), false)
	}
}

// AtomGit 的地址照旧：签名与密码都认，GitHub 的签名头在这个地址上不算。
func TestAtomGitDeliveryKeepsItsOwnRules(t *testing.T) {
	wantBool(t, "AtomGit 地址：密码头照旧算", VerifySource(SourceAtomGit, authBody,
		headers(map[string]string{TokenHeader: authSecret}), []string{authSecret}), true)
	wantBool(t, "AtomGit 地址：GitHub 的签名头不算", VerifySource(SourceAtomGit, authBody,
		headers(map[string]string{HubSignatureHeader: Signature(authSecret, authBody)}), []string{authSecret}), false)
}
