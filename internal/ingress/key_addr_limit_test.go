package ingress

// 查密钥的限速按来源地址再分一道（安全审查 F2）。
//
// 按密钥编号的地址不带凭证就能打，打得再准也签不出签名；所以这里管的是「一个来源占不光全进程的额度」：
//   - 每个来源地址有自己的小桶（每秒 keyLookupPerAddressPerSecond 次），全进程的桶（每秒 30 次）留着兜底；
//   - 来源地址：直连对方是回环地址（同机反向代理转来的）时才认 X-Forwarded-For，并且只取最后一个地址；
//     别的情形按直连地址算；
//   - 按地址记账的表有条数上限，长时间没来的地址回收。

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/OpenHarmonyPCDeveloper/ohpcd-runner/pkg/logx"
)

// 下面用的地址都在文档专用的网段里（RFC 5737），是编的。
const (
	attackerAddr = "198.51.100.7:40000"
	otherAddr    = "203.0.113.9:40000"
)

// postKeyedFrom：按密钥编号的地址上发一条投递。直连对方是 remoteAddr（「地址:端口」），请求头自定。
func postKeyedFrom(t *testing.T, rt *Runtime, remoteAddr, path string, headers map[string]string, body []byte) *httptest.ResponseRecorder {
	t.Helper()
	req := httptest.NewRequest(http.MethodPost, path, bytes.NewReader(body))
	req.RemoteAddr = remoteAddr
	for k, v := range headers {
		req.Header.Set(k, v)
	}
	rec := httptest.NewRecorder()
	rt.handler.ServeHTTP(rec, req)
	return rec
}

func TestWebhookKeyRoute_RateLimitIsPerSourceAddress(t *testing.T) {
	at := freezeClock(t, time.Unix(1796287724, 0).UTC())
	var logs bytes.Buffer
	rt, _, fk := newKeyServer(t)
	rt.log = logx.New(&logs, logx.Info, rt.red)
	keyB, keyC := keyUUID(31), keyUUID(32)
	fk.keys[testKeyID] = activeKey(testKeyID, testRepo, testKeySecret)
	fk.keys[keyB] = activeKey(keyB, testRepo, testKeySecret)
	fk.keys[keyC] = activeKey(keyC, testRepo, testKeySecret)
	signed := func(delivery string) ([]byte, map[string]string) {
		body := pushBody(t, testRepo)
		return body, map[string]string{SignatureHeader: Signature(testKeySecret, body), "X-GitCode-Delivery": delivery}
	}

	// 仓库 A 的密钥先进缓存
	body := pushBody(t, testRepo)
	rec := postKeyedFrom(t, rt, otherAddr, "/webhook/atomgit/"+testKeyID,
		map[string]string{SignatureHeader: Signature(testKeySecret, body), "X-GitCode-Delivery": "a-1"}, body)
	wantEqual(t, "仓库 A 的投递", rec.Body.String(), `{"status":"accepted","delivery_id":"a-1"}`)
	// A 的密钥在缓存里：同一个地址再发多少次都不问控制面，也不用掉这个地址的额度
	for i := 0; i < 40; i++ {
		postKeyedFrom(t, rt, attackerAddr, "/webhook/atomgit/"+testKeyID,
			map[string]string{SignatureHeader: Signature(testKeySecret, body), "X-GitCode-Delivery": fmt.Sprintf("a-%d", i+2)}, body)
	}
	wantEqual(t, "命中缓存不问控制面", fk.askCount(), 1)

	// 一个地址换着编号打了 60 次，都不带凭证：只有这个地址那一小桶的次数问到了控制面，其余的被它自己的限速挡下
	limited := 0
	for i := 100; i < 160; i++ {
		rec := postKeyedFrom(t, rt, attackerAddr, "/webhook/atomgit/"+keyUUID(i), nil, nil)
		switch rec.Code {
		case http.StatusForbidden: // 问到了控制面：没有这把密钥
		case http.StatusServiceUnavailable: // 这个地址这一秒的次数用完了
			limited++
		default:
			t.Fatalf("第 %d 次的答复 = %d %s（要 403 或 503）", i-99, rec.Code, trunc(rec.Body.String(), 200))
		}
	}
	wantEqual(t, "控制面被问的次数", fk.askCount(), 1+keyLookupPerAddressPerSecond)
	wantEqual(t, "被这个地址自己的限速挡下的", limited, 60-keyLookupPerAddressPerSecond)

	// 仓库 B 的密钥还不在缓存里。同一条带正确签名的投递从刚才被打的那个地址来：那个地址的次数用完了 → 503
	bodyB, headersB := signed("b-1")
	wantRefused(t, postKeyedFrom(t, rt, attackerAddr, "/webhook/atomgit/"+keyB, headersB, bodyB),
		http.StatusServiceUnavailable, "control plane unavailable")
	// 从别的地址来：那个地址有自己的小桶，全进程的额度也还在 → 照常收下
	wantEqual(t, "仓库 B 从别的地址投递", postKeyedFrom(t, rt, otherAddr, "/webhook/atomgit/"+keyB, headersB, bodyB).Body.String(),
		`{"status":"accepted","delivery_id":"b-1"}`)

	// 过了一秒，那个地址的次数补回来了：仓库 C 的投递收下
	*at = at.Add(time.Second)
	bodyC, headersC := signed("c-1")
	wantEqual(t, "一秒后仓库 C 从那个地址投递",
		postKeyedFrom(t, rt, attackerAddr, "/webhook/atomgit/"+keyC, headersC, bodyC).Body.String(),
		`{"status":"accepted","delivery_id":"c-1"}`)

	// 被限速时日志里记着来源地址
	if !strings.Contains(logs.String(), "198.51.100.7") {
		t.Errorf("限速的日志里没有来源地址：%s", trunc(logs.String(), 400))
	}
}

func TestClientAddr_OnlyTheProxyAppendedAddressCounts(t *testing.T) {
	one := func(lines ...string) http.Header {
		h := http.Header{}
		for _, line := range lines {
			h.Add("X-Forwarded-For", line)
		}
		return h
	}
	cases := []struct {
		name       string
		remoteAddr string
		forwarded  http.Header
		want       string
	}{
		{"直连，没带这个头", "192.0.2.10:51000", nil, "192.0.2.10"},
		{"直连对方不是回环地址：这个头不认（谁都能自己填）", "192.0.2.10:51000", one("203.0.113.1"), "192.0.2.10"},
		{"本机代理转来的：取最后一个地址（代理追加的那个）", "127.0.0.1:51000", one("203.0.113.1, 203.0.113.2"), "203.0.113.2"},
		{"前面几个是客户端伪造的：不算", "127.0.0.1:51000", one("198.51.100.1, 198.51.100.2, 198.51.100.3, 203.0.113.9"), "203.0.113.9"},
		{"最后一个地址带端口", "127.0.0.1:51000", one("203.0.113.9:4321"), "203.0.113.9"},
		{"头分成几行：取最后一行里的最后一个", "127.0.0.1:51000", one("203.0.113.1, 203.0.113.2", "203.0.113.3"), "203.0.113.3"},
		{"IPv6 的客户端", "[::1]:51000", one("2001:db8::1, 2001:db8::2"), "2001:db8::2"},
		{"本机代理转来的，但头里没有地址：按直连地址算", "127.0.0.1:51000", one("unknown"), "127.0.0.1"},
		{"本机代理转来的，没带这个头：按直连地址算", "127.0.0.1:51000", nil, "127.0.0.1"},
		{"IPv6 的回环地址也是本机", "[::1]:51000", nil, "::1"},
		{"地址的写法规范成一种（同一个地址只有一行）", "[::ffff:127.0.0.1]:51000", one("::ffff:203.0.113.9"), "203.0.113.9"},
		{"直连地址不是 IP 地址：不知道来源地址", "", nil, ""},
		{"直连地址不是 IP 地址（没有端口）", "example.invalid", nil, ""},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			req := httptest.NewRequest(http.MethodPost, "/webhook/atomgit/x", nil)
			req.RemoteAddr = c.remoteAddr
			if c.forwarded != nil {
				req.Header = c.forwarded
			}
			wantEqual(t, "来源地址", clientAddr(req), c.want)
		})
	}
}

func TestWebhookKeyRoute_ForgedForwardedAddressesDoNotGetTheirOwnBucket(t *testing.T) {
	freezeClock(t, time.Unix(1796287724, 0).UTC())
	rt, _, fk := newKeyServer(t)
	// 经同机代理来的请求：每次在 X-Forwarded-For 最前面换一个地址，代理追加在最后的那个不变
	for i := 100; i < 130; i++ {
		forwarded := fmt.Sprintf("198.51.100.%d, 203.0.113.9", i)
		rec := postKeyedFrom(t, rt, "127.0.0.1:51000", "/webhook/atomgit/"+keyUUID(i),
			map[string]string{"X-Forwarded-For": forwarded}, nil)
		if rec.Code != http.StatusForbidden && rec.Code != http.StatusServiceUnavailable {
			t.Fatalf("答复 = %d %s（要 403 或 503）", rec.Code, trunc(rec.Body.String(), 200))
		}
	}
	// 只按最后一个地址算一个来源：问控制面的次数就是那一个小桶的数
	wantEqual(t, "控制面被问的次数", fk.askCount(), keyLookupPerAddressPerSecond)
}

func TestWebhookKeyRoute_DirectRequestsAreLimitedByTheDirectAddress(t *testing.T) {
	freezeClock(t, time.Unix(1796287724, 0).UTC())
	rt, _, fk := newKeyServer(t)
	// 没经过代理、直连接入层：自己在请求头里写别的地址没有用，按直连地址算
	for i := 160; i < 190; i++ {
		rec := postKeyedFrom(t, rt, "192.0.2.10:51000", "/webhook/atomgit/"+keyUUID(i),
			map[string]string{"X-Forwarded-For": fmt.Sprintf("198.51.100.%d", i)}, nil)
		if rec.Code != http.StatusForbidden && rec.Code != http.StatusServiceUnavailable {
			t.Fatalf("答复 = %d %s（要 403 或 503）", rec.Code, trunc(rec.Body.String(), 200))
		}
	}
	wantEqual(t, "控制面被问的次数", fk.askCount(), keyLookupPerAddressPerSecond)
}

func TestWebhookKeyRoute_ProcessWideBucketStillApplies(t *testing.T) {
	at := freezeClock(t, time.Unix(1796287724, 0).UTC())
	rt, _, fk := newKeyServer(t)
	ask := func(remoteAddr string, i int) int {
		t.Helper()
		return postKeyedFrom(t, rt, remoteAddr, "/webhook/atomgit/"+keyUUID(i), nil, nil).Code
	}
	address := func(n int) string { return fmt.Sprintf("198.51.100.%d:4000", n) }

	// 每个地址用自己的小桶：换着地址来打，加起来还是受全进程那道限制
	n := keyLookupPerSecond / keyLookupPerAddressPerSecond
	i := 200
	for a := 1; a <= n; a++ {
		for k := 0; k < keyLookupPerAddressPerSecond; k++ {
			wantEqual(t, "换地址打", ask(address(a), i), http.StatusForbidden)
			i++
		}
	}
	wantEqual(t, "全进程这一秒的额度用完了", fk.askCount(), keyLookupPerSecond)
	// 再来一个地址：它自己的小桶是空的，但全进程的额度没了 → 503，不问控制面
	wantEqual(t, "全进程限速", ask(address(n+1), i), http.StatusServiceUnavailable)
	wantEqual(t, "超出全进程限速后没再问控制面", fk.askCount(), keyLookupPerSecond)

	// 被来源地址的限速挡下的请求不占全进程的额度
	*at = at.Add(time.Second)
	for k := 0; k < keyLookupPerAddressPerSecond; k++ {
		wantEqual(t, "一个地址用自己的小桶", ask(address(n+2), i), http.StatusForbidden)
		i++
	}
	for k := 0; k < 10; k++ {
		wantEqual(t, "这个地址的次数用完了", ask(address(n+2), i), http.StatusServiceUnavailable)
		i++
	}
	for a := n + 3; a <= 2*n+1; a++ { // 其余的额度（keyLookupPerSecond - 小桶的数）都还在
		for k := 0; k < keyLookupPerAddressPerSecond; k++ {
			wantEqual(t, "别的地址接着用剩下的额度", ask(address(a), i), http.StatusForbidden)
			i++
		}
	}
	wantEqual(t, "这一秒一共问了控制面的次数", fk.askCount(), 2*keyLookupPerSecond)
	wantEqual(t, "这一秒的额度用完了", ask(address(2*n+2), i), http.StatusServiceUnavailable)
}

func TestKeyCache_AddressTableIsBoundedAndReclaimsIdleAddresses(t *testing.T) {
	at := freezeClock(t, time.Unix(1796287724, 0).UTC())
	fk := newFakeKeys()
	c := newKeyCache(fk)
	c.addrLimit, c.addrIdle = 3, time.Minute // 缩小了好测；条数上限与回收的规矩不变
	ctx := context.Background()
	lookup := func(addr string, i int) {
		t.Helper()
		*at = at.Add(time.Second) // 每次隔一秒：全进程的桶每次都是满的，这里只看按地址记的那张表
		_, err := c.LookupWebhookKeyFrom(ctx, keyUUID(i), addr)
		wantNoError(t, "从 "+addr+" 查", err)
	}
	tracked := func() map[string]bool {
		c.mu.Lock()
		defer c.mu.Unlock()
		out := map[string]bool{}
		for addr := range c.addrs {
			out[addr] = true
		}
		return out
	}

	lookup("192.0.2.1", 1)
	lookup("192.0.2.2", 2)
	lookup("192.0.2.3", 3)
	wantEqual(t, "来查过的地址都记着", tracked(), map[string]bool{"192.0.2.1": true, "192.0.2.2": true, "192.0.2.3": true})

	// 表满了又来一个地址：最久没来的那个让出位置，条数还是上限
	lookup("192.0.2.4", 4)
	wantEqual(t, "表满了之后", tracked(), map[string]bool{"192.0.2.2": true, "192.0.2.3": true, "192.0.2.4": true})
	// 让出位置的地址再回来：重新记上，照常能查
	lookup("192.0.2.1", 5)
	wantBool(t, "回来的地址重新记上", tracked()["192.0.2.1"], true)
	wantEqual(t, "条数还是上限", len(tracked()), c.addrLimit)

	// 到了回收的时候：长时间（addrIdle）没来的地址都回收掉，只留下这次来的
	*at = at.Add(c.addrIdle)
	lookup("192.0.2.5", 6)
	wantEqual(t, "长时间没来的地址回收了", tracked(), map[string]bool{"192.0.2.5": true})
}

func TestKeyCache_WithoutAKnownAddressOnlyTheProcessWideBucketApplies(t *testing.T) {
	freezeClock(t, time.Unix(1796287724, 0).UTC())
	fk := newFakeKeys()
	c := newKeyCache(fk)
	ctx := context.Background()
	// 不知道来源地址（空串）：不记地址，按全进程的算——LookupWebhookKey 就是这么查的
	for i := 0; i < keyLookupPerSecond; i++ {
		_, err := c.LookupWebhookKeyFrom(ctx, keyUUID(300+i), "")
		wantNoError(t, "不知道来源地址的查询", err)
	}
	if _, err := c.LookupWebhookKeyFrom(ctx, keyUUID(400), ""); !errors.Is(err, errLookupLimited) {
		t.Fatalf("超出全进程限速时 err = %v（要 errLookupLimited）", err)
	}
	c.mu.Lock()
	n := len(c.addrs)
	c.mu.Unlock()
	wantEqual(t, "按地址记的表里没有记东西", n, 0)
}
