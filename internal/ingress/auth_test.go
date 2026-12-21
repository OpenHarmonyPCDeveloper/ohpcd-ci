package ingress

// 验签（Settings 那两段在 config_test 里）。

import (
	"crypto/hmac"
	"crypto/sha256"
	"encoding/hex"
	"net/http"
	"strings"
	"testing"
)

var (
	authBody   = []byte(`{"object_attributes":{"iid":27}}`)
	authSecret = "unit-test-webhook-secret-0123456789"
	authOther  = "another-webhook-secret-9876543210"
)

func headers(kv map[string]string) http.Header {
	h := http.Header{}
	for k, v := range kv {
		h.Set(k, v)
	}
	return h
}

func TestSignatureIsHmacSha256OfTheRawBody(t *testing.T) {
	mac := hmac.New(sha256.New, []byte(authSecret))
	mac.Write(authBody)
	wantEqual(t, "signature", Signature(authSecret, authBody), "sha256="+hex.EncodeToString(mac.Sum(nil)))
	if Signature(authSecret, authBody) == Signature(authSecret, append(append([]byte{}, authBody...), ' ')) {
		t.Fatal("请求体多一个空格，签名不应当相同")
	}
}

func TestValidSignatureAndTokenAreAccepted(t *testing.T) {
	wantBool(t, "合法签名", Verify(authBody, headers(map[string]string{SignatureHeader: Signature(authSecret, authBody)}), []string{authSecret}), true)
	wantBool(t, "合法密码", Verify(authBody, headers(map[string]string{TokenHeader: authSecret}), []string{authSecret}), true)
}

func TestAnyConfiguredSecretMatches(t *testing.T) {
	// 轮换密钥期间新旧两把并存：任何一把对上就算过
	h := headers(map[string]string{SignatureHeader: Signature(authOther, authBody)})
	wantBool(t, "签名：第二把", Verify(authBody, h, []string{authSecret, authOther}), true)
	wantBool(t, "签名：第一把（顺序反过来）", Verify(authBody, h, []string{authOther, authSecret}), true)
	h = headers(map[string]string{TokenHeader: authOther})
	wantBool(t, "密码：第二把", Verify(authBody, h, []string{authSecret, authOther}), true)
}

func TestEverythingElseIsRejected(t *testing.T) {
	tampered := append(append([]byte{}, authBody...), ' ')
	cases := []struct {
		name    string
		headers map[string]string
	}{
		{"没带头", map[string]string{}},
		{"全 0 签名", map[string]string{SignatureHeader: "sha256=" + strings.Repeat("0", 64)}},
		{"篡改请求体", map[string]string{SignatureHeader: Signature(authSecret, tampered)}},
		{"sha1= 前缀", map[string]string{SignatureHeader: "sha1=deadbeef"}},
		{"空头", map[string]string{SignatureHeader: ""}},
		{"错密码", map[string]string{TokenHeader: "wrong"}},
		{"空密码", map[string]string{TokenHeader: ""}},
		// 令牌只认 AtomGit 自己的请求头：塞进 Authorization 不算
		{"Authorization Bearer", map[string]string{"Authorization": "Bearer " + authSecret}},
		{"其它签名头名", map[string]string{"X-Hub-Signature-256": Signature(authSecret, authBody)}},
	}
	for _, c := range cases {
		wantBool(t, c.name, Verify(authBody, headers(c.headers), []string{authSecret}), false)
	}
}

func TestNoConfiguredSecretMeansRejectEverything(t *testing.T) {
	// 空密钥算出来的签名谁都能伪造：没配密钥 = 拒绝一切（而不是「按空密钥验」）
	h := headers(map[string]string{SignatureHeader: Signature("", authBody)})
	wantBool(t, "没配密钥", Verify(authBody, h, nil), false)
	wantBool(t, "只配了空串", Verify(authBody, h, []string{""}), false)
	h = headers(map[string]string{TokenHeader: ""})
	wantBool(t, "空密码 + 没配密钥", Verify(authBody, h, []string{""}), false)
}

func TestNonAsciiHeadersDoNotRaise(t *testing.T) {
	// 请求头里塞非 ASCII：验不过就是了，不能崩
	h := headers(map[string]string{SignatureHeader: "sha256=签名"})
	wantBool(t, "非 ASCII 签名头", Verify(authBody, h, []string{authSecret}), false)
	h = headers(map[string]string{TokenHeader: "密码"})
	wantBool(t, "非 ASCII 密码头", Verify(authBody, h, []string{authSecret}), false)
}

func TestSignatureTakesPrecedenceOverToken(t *testing.T) {
	// 两个头都带：以签名为准（签名错了就算令牌对也拒绝，不给人绕的余地）
	h := headers(map[string]string{
		SignatureHeader: Signature(authOther, authBody),
		TokenHeader:     authSecret,
	})
	wantBool(t, "签名错 + 令牌对", Verify(authBody, h, []string{authSecret}), false)
	h = headers(map[string]string{
		SignatureHeader: Signature(authSecret, authBody),
		TokenHeader:     "wrong",
	})
	wantBool(t, "签名对 + 令牌错", Verify(authBody, h, []string{authSecret}), true)
}

func TestHeaderNamesAreCaseInsensitiveAndValuesAreTrimmed(t *testing.T) {
	// AtomGit 发出来的头名大小写不保证；net/http 读请求时会把键规范化，这里用 Set 模拟同一条路径
	h := http.Header{}
	h.Set("x-gitcode-signature-256", "  "+Signature(authSecret, authBody)+"\t")
	wantBool(t, "小写头名 + 两端空白", Verify(authBody, h, []string{authSecret}), true)
	h = http.Header{}
	h.Set("X-GITCODE-TOKEN", " "+authSecret+" ")
	wantBool(t, "令牌两端空白", Verify(authBody, h, []string{authSecret}), true)
}
