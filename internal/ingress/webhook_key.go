package ingress

// 每仓 webhook 密钥（多仓接入）。仓库的接入人自己给仓库生成密钥，投递地址是
//
//	<接入层对外前缀>/webhook/<来源>/<密钥编号>
//
// 密钥明文只在生成那一刻给接入人看过一次，之后控制面里只有密文；接入层的配置里没有它。
// 所以带编号的地址收到投递时，接入层按编号向控制面取验签密钥（服务令牌），这一层是它的进程内缓存。
//
// 缓存留多久，就是「吊销密钥 / 停用仓库 / 租期到期」最迟多久对接入层生效：控制面改了之后的 30 秒内，
// 旧的状态还可能被认。反过来，控制面连不上时不缓存——回 503，让发送方按它自己的重试再来。
//
// 编号不是凭证（猜到编号也签不出签名），地址里带着它没有安全问题；但它出现在 URL 上，谁都能往这个
// 地址发请求，而验签之前先得取一次密钥。所以这里有两道闸：编号不是 UUID 的不问控制面；问控制面的
// 次数限速。限速是两个桶：全进程一个（兜底），每个来源地址再各有一个小桶——全进程的桶谁都能占，
// 一个地址就能把它占满，别的仓库恰好这时要查密钥的投递只好等（见 keyLookupPerAddressPerSecond）。

import (
	"context"
	"errors"
	"net"
	"net/http"
	"strings"
	"sync"
	"time"
)

const (
	// KeyCacheTTL：一次查询结果最多留多久（「没有这把密钥」也一样留）。
	KeyCacheTTL = 30 * time.Second
	// keyCacheLimit：缓存里最多记多少个编号。超了先清过期的，还满就挤掉最久之前查的那条。
	// 30 秒内限速放行的查询最多 keyLookupPerSecond × 30 次，到不了这个数——正常的密钥不会被挤出去。
	keyCacheLimit = 1024
	// keyLookupPerSecond：没命中缓存、要问控制面的查询，全进程每秒最多这么多次（开工头一秒也是这个数）。
	// 正常用量是「每个在用的密钥 30 秒一次」；超出的回 503，等发送方重投。这是兜底的那道，每个来源地址
	// 另有一道（keyLookupPerAddressPerSecond）。
	keyLookupPerSecond = 30
	// keyLookupPerAddressPerSecond：同一个来源地址每秒最多问控制面这么多次（全进程那道之外再加的一道）。
	// 按密钥编号的地址不带凭证就能打，打得再准也签不出签名——所以只需要保证一个地址占不光全进程的额度。
	// 正常用量离这个数很远：每个在用的密钥 30 秒才查一次，一次问不到的发送方过一会儿会重投。
	keyLookupPerAddressPerSecond = 5
	// keyAddrLimit / keyAddrIdle：按来源地址记账的表最多记多少个地址；一个地址这么久没来查过，它那一行就回收
	// （不然换着地址来打，这张表就一直长大）。
	keyAddrLimit = 4096
	keyAddrIdle  = 5 * time.Minute
)

// WebhookKey：控制面 GET /v1/webhook-keys/{编号} 的应答。Secret 只在仓库可用（State == "active"）时有。
type WebhookKey struct {
	KeyID    string
	RepoID   string
	TenantID string
	Provider string
	FullName string
	State    string // active | suspended | expired
	Secret   string
}

// errLookupLimited：这一秒问控制面的次数用完了。
var errLookupLimited = errors.New("webhook 密钥查询超出限速")

// keySource：按编号取密钥，不带缓存。控制面客户端实现它；测试里换假的。
type keySource interface {
	LookupWebhookKey(ctx context.Context, keyID string) (*WebhookKey, error)
}

type keyEntry struct {
	key *WebhookKey // nil = 控制面说没有这把密钥（编号不对，或已吊销）
	at  time.Time
}

// tokenBucket：限速用的令牌桶，容量与补足速率都是 rate 次每秒。
type tokenBucket struct {
	rate   float64
	tokens float64   // 桶里剩下的次数
	refill time.Time // 上一次往桶里加令牌的时刻
}

// tokensAt：把到 now 为止该补的令牌加进去，返回桶里现在有多少。桶是空的（进程刚起来或限速刚触发过）就只认补了
// 多少。时钟往回走按没走来算。
func (b *tokenBucket) tokensAt(now time.Time) float64 {
	if b.refill.IsZero() {
		b.refill = now
		b.tokens = b.rate
	} else if elapsed := now.Sub(b.refill); elapsed > 0 {
		b.tokens += float64(elapsed) / float64(time.Second) * b.rate
		if b.tokens > b.rate {
			b.tokens = b.rate
		}
		b.refill = now
	}
	return b.tokens
}

// addrBucket：一个来源地址的小桶。seen 是这个地址最近一次来查的时刻，回收时用。
type addrBucket struct {
	tokenBucket
	seen time.Time
}

// keyCache：keySource 外面的一层进程内缓存 + 限速。ttl / limit / addrLimit / addrIdle 测试里可以改小。
type keyCache struct {
	src   keySource
	ttl   time.Duration
	limit int
	// addrLimit：按来源地址记账的表最多记多少个地址；addrIdle：地址多久没来查就回收（缺省见 keyAddrLimit / keyAddrIdle）
	addrLimit int
	addrIdle  time.Duration

	mu      sync.Mutex
	entries map[string]keyEntry
	global  tokenBucket // 全进程的桶（兜底）
	addrs   map[string]*addrBucket
	swept   time.Time // 上一次回收长时间没来的地址的时刻
}

func newKeyCache(src keySource) *keyCache {
	return &keyCache{
		src: src, ttl: KeyCacheTTL, limit: keyCacheLimit,
		addrLimit: keyAddrLimit, addrIdle: keyAddrIdle,
		entries: map[string]keyEntry{},
		global:  tokenBucket{rate: keyLookupPerSecond},
		addrs:   map[string]*addrBucket{},
	}
}

// LookupWebhookKey：→ (密钥, nil)；没有这把密钥（或已吊销）→ (nil, nil)；控制面连不上 / 超出限速 → error。
// 编号先规范成小写再查（同一个编号大小写不同是同一把密钥）；不是 UUID 的编号直接当没有，不问控制面。
// 只按全进程的限速算；收到的请求用 LookupWebhookKeyFrom。
func (c *keyCache) LookupWebhookKey(ctx context.Context, keyID string) (*WebhookKey, error) {
	return c.LookupWebhookKeyFrom(ctx, keyID, "")
}

// LookupWebhookKeyFrom：同 LookupWebhookKey。addr 是这次请求的来源地址（见 clientAddr）：知道来源地址时，
// 问控制面还得过了这个地址自己的那道限速。addr 为空 = 不知道来源地址，只按全进程的算。
func (c *keyCache) LookupWebhookKeyFrom(ctx context.Context, keyID, addr string) (*WebhookKey, error) {
	id, ok := normalizeKeyID(keyID)
	if !ok {
		return nil, nil
	}
	now := wallClock()
	c.mu.Lock()
	if e, hit := c.entries[id]; hit && now.Sub(e.at) < c.ttl {
		c.mu.Unlock()
		return e.key, nil
	}
	if !c.allowLocked(now, addr) {
		c.mu.Unlock()
		return nil, errLookupLimited
	}
	c.mu.Unlock()

	key, err := c.src.LookupWebhookKey(ctx, id)
	if err != nil {
		return nil, err
	}

	c.mu.Lock()
	c.putLocked(id, key, wallClock())
	c.mu.Unlock()
	return key, nil
}

// allowLocked：要问控制面一次，得从两个桶里各拿一个令牌——来源地址的小桶（知道来源地址时）和全进程的桶。
// 有一个拿不出就不问，另一个也不扣：被限掉的请求不该再占全进程的额度。
func (c *keyCache) allowLocked(now time.Time, addr string) bool {
	var perAddr *addrBucket
	if addr != "" {
		perAddr = c.addrBucketLocked(addr, now)
		if perAddr.tokensAt(now) < 1 {
			return false
		}
	}
	if c.global.tokensAt(now) < 1 {
		return false
	}
	if perAddr != nil {
		perAddr.tokens--
	}
	c.global.tokens--
	return true
}

// addrBucketLocked：addr 那个小桶（没有就建）。建新的之前看看表满了没有：满了先回收长时间没来的地址，还满
// （同时活跃的地址真有这么多）就挤掉最久没来的那个——表的条数不能没有上限。
func (c *keyCache) addrBucketLocked(addr string, now time.Time) *addrBucket {
	b, ok := c.addrs[addr]
	if !ok {
		if len(c.addrs) >= c.addrLimit || now.Sub(c.swept) >= c.addrIdle {
			c.sweepAddrsLocked(now)
		}
		if len(c.addrs) >= c.addrLimit {
			oldest := ""
			for other, e := range c.addrs {
				if oldest == "" || e.seen.Before(c.addrs[oldest].seen) {
					oldest = other
				}
			}
			delete(c.addrs, oldest)
		}
		b = &addrBucket{tokenBucket: tokenBucket{rate: keyLookupPerAddressPerSecond}}
		c.addrs[addr] = b
	}
	b.seen = now
	return b
}

// sweepAddrsLocked：回收长时间没来查的地址。
func (c *keyCache) sweepAddrsLocked(now time.Time) {
	for addr, b := range c.addrs {
		if now.Sub(b.seen) >= c.addrIdle {
			delete(c.addrs, addr)
		}
	}
	c.swept = now
}

// ── 来源地址 ──────────────────────────────────────────────────

// clientAddr：按来源地址限速时，这个请求算哪个地址。返回空串 = 不知道（只按全进程的限速算）。
//
// 部署里接入层前面是同机的反向代理，它用 proxy_add_x_forwarded_for 往 X-Forwarded-For 的末尾**追加**自己看到的
// 对方地址（不是替换）。所以：
//   - 直连对方是回环地址（请求确实是本机上的代理转来的）时才认这个头，并且取最后一个地址——那是代理自己追加的；
//     前面的值是客户端带来的，想写什么都行；
//   - 别的情形不认这个头，按直连地址算：没经过代理直连接入层的请求、代理在别的机器上的请求。
func clientAddr(req *http.Request) string {
	if peerIsLoopback(req.RemoteAddr) {
		if ip := lastForwardedFor(req.Header); ip != "" {
			return ip
		}
	}
	return remoteIP(req.RemoteAddr)
}

// peerIsLoopback：req.RemoteAddr 的对端是不是回环地址。
func peerIsLoopback(remoteAddr string) bool {
	host, _, err := net.SplitHostPort(remoteAddr)
	return err == nil && net.ParseIP(host).IsLoopback()
}

// remoteIP：直连对方的地址（规范写法）。不是「地址:端口」里的一个 IP 地址时给空串。
func remoteIP(remoteAddr string) string {
	host, _, err := net.SplitHostPort(remoteAddr)
	if err != nil {
		return ""
	}
	ip := net.ParseIP(host)
	if ip == nil {
		return ""
	}
	return ip.String()
}

// lastForwardedFor：X-Forwarded-For 里最后一个地址（规范写法）。可能分成几个请求头、每行里逗号分开——最后一个
// 就是反向代理追加的那个。它不是一个 IP 地址（没带这个头，或者代理没按规矩写）时给空串，调用方按直连地址算。
func lastForwardedFor(h http.Header) string {
	lines := h.Values("X-Forwarded-For")
	if len(lines) == 0 {
		return ""
	}
	parts := strings.Split(strings.Join(lines, ","), ",")
	last := strings.Trim(strings.TrimSpace(parts[len(parts)-1]), `"`)
	if host, _, err := net.SplitHostPort(last); err == nil {
		last = host
	}
	ip := net.ParseIP(last)
	if ip == nil {
		return ""
	}
	return ip.String()
}

// putLocked：记下一次查询结果；满了先清过期的，还满就挤掉最久之前查的那条。
func (c *keyCache) putLocked(id string, key *WebhookKey, at time.Time) {
	if len(c.entries) >= c.limit {
		var oldestID string
		var oldestAt time.Time
		found := false
		for k, e := range c.entries {
			if age := at.Sub(e.at); age >= c.ttl {
				delete(c.entries, k)
			} else if !found || e.at.Before(oldestAt) {
				oldestID, oldestAt, found = k, e.at, true
			}
		}
		if len(c.entries) >= c.limit && found {
			delete(c.entries, oldestID)
		}
	}
	c.entries[id] = keyEntry{key: key, at: at}
}

// normalizeKeyID：编号是 8-4-4-4-12 的十六进制 UUID（大小写都认）→ 规范成小写；别的一律不是。
func normalizeKeyID(s string) (string, bool) {
	const n = 36
	if len(s) != n {
		return "", false
	}
	out := []byte(s)
	for i := 0; i < n; i++ {
		c := s[i]
		switch {
		case i == 8 || i == 13 || i == 18 || i == 23:
			if c != '-' {
				return "", false
			}
		case '0' <= c && c <= '9' || 'a' <= c && c <= 'f':
		case 'A' <= c && c <= 'F':
			out[i] = c + ('a' - 'A')
		default:
			return "", false
		}
	}
	return string(out), true
}

// webhookKeyOf：控制面的应答 → WebhookKey。应答里该是字符串的字段走了样就当空（仓库 / 密钥对不上，
// 这把密钥之后按「仓库不可用」或「签名不对」被拒，不会放宽）。
func webhookKeyOf(data map[string]any) *WebhookKey {
	str := func(key string) string {
		s, _ := data[key].(string)
		return s
	}
	return &WebhookKey{
		KeyID: str("key_id"), RepoID: str("repo_id"), TenantID: str("tenant_id"),
		Provider: str("provider"), FullName: strings.Trim(str("full_name"), "/"),
		State: str("state"), Secret: str("secret"),
	}
}

// keyRefusal：这把密钥不能用在 source 这个来源上时的原因（空串 = 可用），写进日志用——对外一律回
// 「unknown webhook key」，不区分是哪一种（见 webhookByKey）。
// 仓库可用但没有密钥明文，控制面的应答就是坏的，同样拒。
func keyRefusal(key *WebhookKey, source string) string {
	switch {
	case key == nil || key.Provider != source || key.FullName == "":
		return "unknown webhook key"
	case key.State == "suspended":
		return "repository suspended"
	case key.State == "expired":
		return "repository expired"
	case key.State != "active" || key.Secret == "":
		return "repository not active"
	}
	return ""
}

// keyUnavailable：取密钥这一步失败时的应答。连不上和限速对发送方是一回事：过一会儿再来。
func keyUnavailable(w http.ResponseWriter) {
	writeError(w, http.StatusServiceUnavailable, "control plane unavailable")
}
