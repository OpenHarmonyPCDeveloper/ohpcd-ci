package ingress

// webhook 验签。AtomGit 配置 webhook 时二选一（官方文档「配置WebHook」）：
//
//   - 签名密钥：请求头 X-GitCode-Signature-256: sha256=<HMAC-SHA256(密钥, 请求体)>
//     （与 GitHub 的 X-Hub-Signature-256 同构）——优先用它。
//   - WebHook 密码：请求头 X-GitCode-Token: <密码>，常量时间比对（现网旧网关用的就是这种）。
//
// 没配密钥 = 拒绝一切投递；两种头都没带 = 拒绝。比对一律常量时间。
//
// GitHub 的投递（地址 /webhook/github）只有签名这一种验证方式，见 VerifySource。

import (
	"crypto/hmac"
	"crypto/sha256"
	"encoding/hex"
	"net/http"
	"strings"
)

const (
	SignatureHeader = "X-GitCode-Signature-256"
	TokenHeader     = "X-GitCode-Token"
)

// Signature 算签名头的值。
func Signature(secret string, rawBody []byte) string {
	mac := hmac.New(sha256.New, []byte(secret))
	mac.Write(rawBody)
	return "sha256=" + hex.EncodeToString(mac.Sum(nil))
}

// Verify 验一个投递。请求头大小写不敏感（HTTP 本来如此）。
func Verify(rawBody []byte, headers http.Header, secrets []string) bool {
	var active []string
	for _, s := range secrets {
		if s != "" { // 空串不算密钥（空密钥算出来的签名谁都能伪造）
			active = append(active, s)
		}
	}
	if len(active) == 0 {
		return false
	}
	// 请求头的字节按 latin-1 变成字符串（Starlette 的规矩），再按 Python 的空白集去首尾、按 UTF-8 编回字节
	if given := headers.Get(SignatureHeader); given != "" {
		given = pyStrip(latin1String(given))
		for _, s := range active {
			// 比字节不比字符串：请求头里可能有非 ASCII 的东西
			if hmac.Equal([]byte(Signature(s, rawBody)), []byte(given)) {
				return true
			}
		}
		return false // 带了签名头就只认签名（签名优先于密码）
	}
	if given := headers.Get(TokenHeader); given != "" {
		given = pyStrip(latin1String(given))
		for _, s := range active {
			if hmac.Equal([]byte(s), []byte(given)) {
				return true
			}
		}
	}
	return false
}

// VerifySource：按投递的来源（地址 /webhook/<来源> 里那一段）验签。
//   - GitHub：只认 X-Hub-Signature-256: sha256=<HMAC-SHA256(密钥, 请求体)>。GitHub 配置 webhook 时只有
//     「密钥」这一种验证方式，没有「密码」请求头——AtomGit 的那两个头在 GitHub 的地址上带了也不算。
//   - 其余来源：同 Verify。
//
// 密钥表两边的地址共用（实例级密钥在配置里，每仓密钥按编号向控制面取，都不分平台）。
func VerifySource(source string, rawBody []byte, headers http.Header, secrets []string) bool {
	if source == SourceGitHub {
		return verifyHubSignature(rawBody, headers, secrets)
	}
	return Verify(rawBody, headers, secrets)
}

// verifyHubSignature：GitHub 的签名验证（官方文档「Validating webhook deliveries」）。
// 签名是十六进制，不分大小写地比；没带签名头 = 拒绝。
func verifyHubSignature(rawBody []byte, headers http.Header, secrets []string) bool {
	given := headers.Get(HubSignatureHeader)
	if given == "" {
		return false
	}
	given = strings.ToLower(pyStrip(latin1String(given)))
	for _, s := range secrets {
		if s != "" && hmac.Equal([]byte(Signature(s, rawBody)), []byte(given)) {
			return true
		}
	}
	return false
}
