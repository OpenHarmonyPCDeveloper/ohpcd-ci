package ingress

// 每仓 webhook 密钥的投递地址（POST /webhook/{source}/{密钥编号}）。
//
// 这条地址上要钉住的事：
//   - 验签只认这把密钥：实例级密钥（配置里的）在这里不算；
//   - 取不到密钥（编号不是 UUID / 不存在 / 已吊销）、仓库停用 / 到期 → 403，而且不读请求体；
//   - 控制面连不上 / 查询超出限速 → 503，不猜、不回落；
//   - 载荷里的仓库必须就是密钥所属的仓库；
//   - 过了这些之后与实例级密钥的地址同一条处理线：落账本、回 2xx、后台照常建 run。
// 缓存与限速的数（30 秒 / 1024 条 / 每秒 30 次）是控制面「停用 / 吊销最迟生效时间」的依据，单独测。

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/OpenHarmonyPCDeveloper/ohpcd-runner/pkg/logx"
)

const (
	testKeyID     = "0f1e2d3c-4b5a-6978-8796-a5b4c3d2e1f0"
	testKeySecret = "012" + "3456789abcdef01" + "23456789abcdef" // 控制面生成的密钥就是这个形状：32 个十六进制字符
)

// fakeKeys：假的控制面（只实现「按编号取密钥」）。keys 里没有的编号 = 没有这把密钥；err 设了就每次都报错。
type fakeKeys struct {
	mu    sync.Mutex
	keys  map[string]*WebhookKey
	err   error
	asked []string // 被问过的编号，按顺序
}

func newFakeKeys() *fakeKeys { return &fakeKeys{keys: map[string]*WebhookKey{}} }

func (f *fakeKeys) LookupWebhookKey(_ context.Context, keyID string) (*WebhookKey, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.asked = append(f.asked, keyID)
	if f.err != nil {
		return nil, f.err
	}
	return f.keys[keyID], nil
}

func (f *fakeKeys) askCount() int {
	f.mu.Lock()
	defer f.mu.Unlock()
	return len(f.asked)
}

func activeKey(id, repo, secret string) *WebhookKey {
	return &WebhookKey{
		KeyID: id, RepoID: "11111111-2222-4333-8444-555555555555", TenantID: "default", Provider: "atomgit",
		FullName: repo, State: "active", Secret: secret,
	}
}

// newKeyServer：带密钥缓存的接入层（缓存后面是 fakeKeys）。
func newKeyServer(t *testing.T) (*Runtime, *harness, *fakeKeys) {
	t.Helper()
	h := newHarness(t, nil)
	fk := newFakeKeys()
	rt := &Runtime{
		cfg: h.cfg, log: testLogger(t), red: logx.NewRedactor(),
		store: h.store, forge: h.forge, control: h.control, engine: h.engine,
		keys: newKeyCache(fk),
	}
	rt.handler = rt.buildHandler()
	return rt, h, fk
}

// countingBody：记一下请求体被读过没有——该拒的请求在验签之前就得拒，不该碰请求体。
type countingBody struct{ reads int }

func (b *countingBody) Read([]byte) (int, error) { b.reads++; return 0, io.EOF }
func (b *countingBody) Close() error             { return nil }

type keyRequest struct {
	body    []byte
	read    *countingBody // 设了就用它当请求体（并记读过几次）
	event   string
	headers map[string]string
}

func postKeyed(t *testing.T, rt *Runtime, path string, q keyRequest) *httptest.ResponseRecorder {
	t.Helper()
	var rdr io.Reader = bytes.NewReader(q.body)
	if q.read != nil {
		rdr = q.read
	}
	req := httptest.NewRequest(http.MethodPost, path, rdr)
	if q.read != nil {
		req.ContentLength = int64(len(q.body))
	}
	for k, v := range q.headers {
		req.Header.Set(k, v)
	}
	if q.event != "" {
		req.Header.Set("X-GitCode-Event", q.event)
	}
	rec := httptest.NewRecorder()
	rt.handler.ServeHTTP(rec, req)
	return rec
}

// pushBody：最小的 push 载荷，仓库是 repo。
func pushBody(t *testing.T, repo string) []byte {
	t.Helper()
	payload := map[string]any{"ref": "refs/heads/main", "after": pushHead}
	if repo != "" {
		payload["project"] = map[string]any{"path_with_namespace": repo}
	}
	return jsonBytes(t, payload)
}

func wantRefused(t *testing.T, rec *httptest.ResponseRecorder, status int, detail string) {
	t.Helper()
	if rec.Code != status || rec.Body.String() != `{"detail":"`+detail+`"}` {
		t.Fatalf("答复 = %d %s（要 %d，detail 为 %q）", rec.Code, trunc(rec.Body.String(), 200), status, detail)
	}
}

func freezeClock(t *testing.T, at time.Time) *time.Time {
	t.Helper()
	orig := wallClock
	wallClock = func() time.Time { return at }
	t.Cleanup(func() { wallClock = orig })
	return &at
}

// keyUUID：第 i 个测试用编号（都是合法 UUID）。
func keyUUID(i int) string { return fmt.Sprintf("00000000-0000-4000-8000-%012d", i) }

// ── 地址 ─────────────────────────────────────────────────────

func TestWebhookKeyRouteAcceptsDeliveriesSignedWithTheRepoKey(t *testing.T) {
	rt, h, fk := newKeyServer(t)
	fk.keys[testKeyID] = activeKey(testKeyID, testRepo, testKeySecret)
	path := "/webhook/atomgit/" + testKeyID

	body := jsonBytes(t, fixture(t, "push"))
	rec := postKeyed(t, rt, path, keyRequest{body: body, event: "Push Hook",
		headers: map[string]string{SignatureHeader: Signature(testKeySecret, body), "X-GitCode-Delivery": "keyed-1"}})
	if rec.Code != http.StatusOK {
		t.Fatalf("用本仓库密钥签的投递被拒: %d %s", rec.Code, rec.Body.String())
	}
	wantEqual(t, "第一次的答复", rec.Body.String(), `{"status":"accepted","delivery_id":"keyed-1"}`)
	// 同一条投递重发：replay
	rec = postKeyed(t, rt, path, keyRequest{body: body, event: "Push Hook",
		headers: map[string]string{SignatureHeader: Signature(testKeySecret, body), "X-GitCode-Delivery": "keyed-1"}})
	wantEqual(t, "重发的答复", rec.Body.String(), `{"status":"replay","delivery_id":"keyed-1"}`)
	wantEqual(t, "控制面被问的次数", fk.askCount(), 1) // 第二次命中缓存

	// 落进账本的投递与实例级密钥的地址一样处理：后台照常取 workflow、建 run
	tick(t, h)
	row := wantState(t, h, "keyed-1", "submitted")
	wantEqual(t, "投递的来源", row.Source, "atomgit")
	if len(h.control.created) == 0 {
		t.Fatal("后台没有向控制面建 run")
	}
	wantEqual(t, "建 run 用的仓库", h.control.created[0]["repo"], testRepo)
	wantEqual(t, "建 run 用的 provider", h.control.created[0]["provider"], "atomgit")

	// 编号大小写不同是同一把密钥（缓存按规范后的小写编号记，不再问控制面）
	rec = postKeyed(t, rt, "/webhook/atomgit/"+strings.ToUpper(testKeyID), keyRequest{
		body: body, event: "Push Hook",
		headers: map[string]string{SignatureHeader: Signature(testKeySecret, body), "X-GitCode-Delivery": "keyed-1"},
	})
	wantEqual(t, "编号大写时的答复", rec.Body.String(), `{"status":"replay","delivery_id":"keyed-1"}`)
	wantEqual(t, "编号大写没再问控制面", fk.askCount(), 1)
}

func TestWebhookKeyRouteRefusesBeforeReadingTheBody(t *testing.T) {
	rt, _, fk := newKeyServer(t)
	fk.keys[testKeyID] = activeKey(testKeyID, testRepo, testKeySecret)
	suspended := activeKey(keyUUID(1), testRepo, testKeySecret)
	suspended.State = "suspended"
	fk.keys[keyUUID(1)] = suspended
	expired := activeKey(keyUUID(2), testRepo, testKeySecret)
	expired.State = "expired"
	fk.keys[keyUUID(2)] = expired
	other := activeKey(keyUUID(3), testRepo, testKeySecret)
	other.Provider = "github"
	fk.keys[keyUUID(3)] = other

	cases := []struct {
		name, path, detail string
		status             int
		asks               int // 这一轮过后控制面一共被问过几次
	}{
		// github 在本地目录模式下是启用着的来源（见 Config.SourceEnabled）：不认识的来源拿一个别的名字
		{"来源不认识", "/webhook/gitlab/" + testKeyID, "unknown webhook source", http.StatusNotFound, 0},
		{"编号不是 UUID", "/webhook/atomgit/not-a-uuid", "unknown webhook key", http.StatusForbidden, 0},
		{"编号是实例级地址上的名字", "/webhook/atomgit/extra", "unknown webhook key", http.StatusForbidden, 0},
		{"编号不存在", "/webhook/atomgit/" + keyUUID(9), "unknown webhook key", http.StatusForbidden, 1},
		{"已吊销（控制面答没有）", "/webhook/atomgit/" + keyUUID(8), "unknown webhook key", http.StatusForbidden, 2},
		// 仓库停用 / 到期对外与「没有这把密钥」是同一句回答（原因只进日志，见 TestWebhookKeyRoute_RefusalsDoNotRevealTheReason）
		{"仓库停用", "/webhook/atomgit/" + keyUUID(1), "unknown webhook key", http.StatusForbidden, 3},
		{"租期到期", "/webhook/atomgit/" + keyUUID(2), "unknown webhook key", http.StatusForbidden, 4},
		{"密钥是别的托管平台的", "/webhook/atomgit/" + keyUUID(3), "unknown webhook key", http.StatusForbidden, 5},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			body := &countingBody{}
			// 签名是对的也没用：这几条都拒在验签之前
			rec := postKeyed(t, rt, c.path, keyRequest{
				body: pushBody(t, testRepo), read: body, event: "Push Hook",
				headers: map[string]string{SignatureHeader: Signature(testKeySecret, pushBody(t, testRepo))},
			})
			wantRefused(t, rec, c.status, c.detail)
			if body.reads != 0 {
				t.Errorf("请求体被读了 %d 次（该拒在验签之前，不该碰请求体）", body.reads)
			}
			if n := fk.askCount(); n != c.asks {
				t.Errorf("控制面被问了 %d 次（要 %d）", n, c.asks)
			}
		})
	}
	// 一条都没落进账本
	rows, err := rt.store.ListDeliveries(50)
	wantNoError(t, "读账本", err)
	if len(rows) != 0 {
		t.Errorf("账本里多了 %d 条投递", len(rows))
	}
}

func TestWebhookKeyRouteOnlyTrustsThisKey(t *testing.T) {
	rt, _, fk := newKeyServer(t)
	fk.keys[testKeyID] = activeKey(testKeyID, testRepo, testKeySecret)
	path := "/webhook/atomgit/" + testKeyID
	body := pushBody(t, testRepo)

	cases := []struct {
		name    string
		headers map[string]string
		status  int
	}{
		{"用本仓库密钥签的名", map[string]string{SignatureHeader: Signature(testKeySecret, body)}, http.StatusOK},
		{"用实例级密钥签的名", map[string]string{SignatureHeader: Signature(testSecret, body)}, http.StatusForbidden},
		{"没带签名", nil, http.StatusForbidden},
		{"签名被改过", map[string]string{SignatureHeader: "sha256=" + strings.Repeat("0", 64)}, http.StatusForbidden},
		{"请求头带本仓库密钥", map[string]string{TokenHeader: testKeySecret}, http.StatusOK},
		{"请求头带实例级密钥", map[string]string{TokenHeader: testSecret}, http.StatusForbidden},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			rec := postKeyed(t, rt, path, keyRequest{body: body, event: "Push Hook", headers: c.headers})
			if rec.Code != c.status {
				t.Fatalf("答复 = %d %s（要 %d）", rec.Code, trunc(rec.Body.String(), 200), c.status)
			}
			if c.status == http.StatusForbidden && rec.Body.String() != `{"detail":"invalid signature or token"}` {
				t.Errorf("拒绝的理由 = %s", rec.Body.String())
			}
		})
	}
}

func TestWebhookKeyRouteBindsTheKeyToItsRepository(t *testing.T) {
	rt, _, fk := newKeyServer(t)
	fk.keys[testKeyID] = activeKey(testKeyID, testRepo, testKeySecret)
	path := "/webhook/atomgit/" + testKeyID
	ok := func(t *testing.T, body []byte) int {
		t.Helper()
		return postKeyed(t, rt, path, keyRequest{body: body, event: "Push Hook",
			headers: map[string]string{SignatureHeader: Signature(testKeySecret, body)}}).Code
	}
	// 大小写不同、首尾多空白或斜杠，还是同一个仓库
	for _, same := range []string{testRepo, "OHPCD-DEMO/Hello", " ohpcd-demo/hello ", "/ohpcd-demo/hello/"} {
		if code := ok(t, pushBody(t, same)); code != http.StatusOK {
			t.Errorf("仓库 %q 的投递被拒: %d", same, code)
		}
	}
	for _, other := range []struct {
		name string
		body []byte
	}{
		{"别的仓库", pushBody(t, "ohpcd-demo/other")},
		{"载荷里没有仓库", pushBody(t, "")},
		{"载荷不是对象", []byte(`[1, 2]`)},
		{"仓库字段不是字符串", jsonBytes(t, map[string]any{"project": 7})},
	} {
		t.Run(other.name, func(t *testing.T) {
			body := other.body
			rec := postKeyed(t, rt, path, keyRequest{body: body, event: "Push Hook",
				headers: map[string]string{SignatureHeader: Signature(testKeySecret, body)}})
			wantRefused(t, rec, http.StatusForbidden, "repository does not match this key")
		})
	}
	// 仓库对不上的投递一条都没落进账本
	rows, err := rt.store.ListDeliveries(50)
	wantNoError(t, "读账本", err)
	if n := len(rows); n != 4 { // 上面 4 个「同一个仓库」的写法各落一条
		t.Errorf("账本里有 %d 条投递（要 4）", n)
	}
}

// GitHub 的载荷只认 repository.full_name（归一化读的就是它）。比对密钥所属的仓库时读的也必须是这个字段：
// 要是读的是 project（AtomGit 的写法），一份载荷里把两个仓库分别写进这两个字段，就能拿 A 仓库的密钥
// 给 B 仓库塞投递、建 run。
func TestWebhookKeyRouteBindsTheKeyToItsRepositoryForGitHub(t *testing.T) {
	rt, h, fk := newKeyServer(t)
	key := activeKey(testKeyID, testRepo, testKeySecret)
	key.Provider = SourceGitHub
	fk.keys[testKeyID] = key
	post := func(t *testing.T, payload map[string]any) *httptest.ResponseRecorder {
		t.Helper()
		body := jsonBytes(t, payload)
		req := httptest.NewRequest(http.MethodPost, "/webhook/github/"+testKeyID, bytes.NewReader(body))
		req.Header.Set(HubSignatureHeader, Signature(testKeySecret, body))
		req.Header.Set(GitHubEventHeader, "push")
		rec := httptest.NewRecorder()
		rt.handler.ServeHTTP(rec, req)
		return rec
	}
	ghPush := func(repo string) map[string]any {
		return map[string]any{"ref": "refs/heads/main", "after": pushHead,
			"repository": map[string]any{"full_name": repo}, "pusher": map[string]any{"login": "x"}}
	}
	other := "ohpcd-demo/other"

	// 真实的 GitHub 载荷：仓库只写在 repository.full_name（大小写不同也是同一个仓库）
	for _, same := range []string{testRepo, "OHPCD-DEMO/Hello"} {
		if rec := post(t, ghPush(same)); rec.Code != http.StatusOK {
			t.Errorf("仓库 %q 的投递被拒: %d %s", same, rec.Code, rec.Body.String())
		}
	}
	// project 写自己的仓库、repository.full_name 写别的仓库：归一化之后是别的仓库，必须拒
	spoof := ghPush(other)
	spoof["project"] = map[string]any{"path_with_namespace": testRepo}
	wantRefused(t, post(t, spoof), http.StatusForbidden, "repository does not match this key")

	// 仓库对不上的投递没有落进账本：账本里只有上面两条。账本的仓库列要处理投递时才填上，所以看处理之后建的 run：
	// 每一份都记在密钥所属的仓库上
	rows, err := rt.store.ListDeliveries(50)
	wantNoError(t, "读账本", err)
	if len(rows) != 2 {
		t.Fatalf("账本里有 %d 条投递（要 2）", len(rows))
	}
	tick(t, h)
	if len(h.control.created) == 0 {
		t.Fatal("两条自己仓库的投递没有建出 run")
	}
	for _, call := range h.control.created {
		if !strings.EqualFold(pyStr(call["repo"]), testRepo) {
			t.Errorf("有一份 run 记在了别的仓库上: %s", pyStr(call["repo"]))
		}
	}
}

func TestWebhookKeyRouteWhenTheControlPlaneIsDown(t *testing.T) {
	rt, _, fk := newKeyServer(t)
	fk.keys[testKeyID] = activeKey(testKeyID, testRepo, testKeySecret)
	fk.err = &ControlError{0, "ConnectError: /v1/webhook-keys/" + testKeyID}
	path := "/webhook/atomgit/" + testKeyID
	body := pushBody(t, testRepo)

	// 控制面连不上：503，不回落到实例级密钥
	rec := postKeyed(t, rt, path, keyRequest{body: body, event: "Push Hook",
		headers: map[string]string{SignatureHeader: Signature(testSecret, body)}})
	wantRefused(t, rec, http.StatusServiceUnavailable, "control plane unavailable")
	// 失败不缓存：下一次接着问
	rec = postKeyed(t, rt, path, keyRequest{body: body, event: "Push Hook",
		headers: map[string]string{SignatureHeader: Signature(testKeySecret, body)}})
	wantRefused(t, rec, http.StatusServiceUnavailable, "control plane unavailable")
	wantEqual(t, "控制面被问的次数", fk.askCount(), 2)

	// 控制面回来了：同一个编号、同一条投递，这次收下
	fk.err = nil
	rec = postKeyed(t, rt, path, keyRequest{body: body, event: "Push Hook",
		headers: map[string]string{SignatureHeader: Signature(testKeySecret, body)}})
	if rec.Code != http.StatusOK {
		t.Fatalf("控制面恢复后仍被拒: %d %s", rec.Code, rec.Body.String())
	}
	wantEqual(t, "控制面被问的次数", fk.askCount(), 3)
}

func TestWebhookKeyRouteChecksBodySize(t *testing.T) {
	rt, _, fk := newKeyServer(t)
	fk.keys[testKeyID] = activeKey(testKeyID, testRepo, testKeySecret)
	path := "/webhook/atomgit/" + testKeyID
	body := pushBody(t, testRepo)

	// 申报的长度超限：不读请求体
	req := httptest.NewRequest(http.MethodPost, path, &countingBody{})
	req.ContentLength = int64(rt.cfg.MaxBodyBytes) + 1
	req.Header.Set(SignatureHeader, Signature(testKeySecret, body))
	rec := httptest.NewRecorder()
	rt.handler.ServeHTTP(rec, req)
	wantRefused(t, rec, http.StatusRequestEntityTooLarge, "body too large")

	// 实际体超限（申报的长度正常）
	big := append([]byte(`{"pad":"`), bytes.Repeat([]byte("x"), rt.cfg.MaxBodyBytes)...)
	rec = postKeyed(t, rt, path, keyRequest{body: big, event: "Push Hook",
		headers: map[string]string{SignatureHeader: Signature(testKeySecret, big)}})
	wantRefused(t, rec, http.StatusRequestEntityTooLarge, "body too large")
}

func TestWebhookKeyRouteHidesTheSecretFromLogs(t *testing.T) {
	h := newHarness(t, nil)
	fk := newFakeKeys()
	fk.keys[testKeyID] = activeKey(testKeyID, testRepo, testKeySecret)
	// 日志接到缓冲区：密钥明文不管从哪儿冒出来都不该出现在里面
	var logs bytes.Buffer
	rt := &Runtime{cfg: h.cfg, red: logx.NewRedactor(), store: h.store, forge: h.forge, control: h.control,
		engine: h.engine, keys: newKeyCache(fk)}
	rt.log = logx.New(&logs, logx.Info, rt.red)
	rt.handler = rt.buildHandler()
	body := pushBody(t, testRepo)
	postKeyed(t, rt, "/webhook/atomgit/"+strings.ToUpper(testKeyID), keyRequest{body: body, event: "Push Hook",
		headers: map[string]string{SignatureHeader: Signature(testKeySecret, body)}})
	if out := logs.String(); !strings.Contains(out, "webhook 收到") {
		t.Fatalf("没记「webhook 收到」那行日志：%s", trunc(out, 300))
	}
	if strings.Contains(logs.String(), testKeySecret) {
		t.Errorf("日志里出现了密钥明文")
	}
	if rt.red.Scrub("x "+testKeySecret+" y") == "x "+testKeySecret+" y" {
		t.Errorf("取到的密钥明文没有登记进日志遮蔽器")
	}
}

// ── 缓存与限速 ───────────────────────────────────────────────

func TestKeyCacheTTLAndNegativeEntries(t *testing.T) {
	at := freezeClock(t, time.Unix(1796287724, 0).UTC())
	fk := newFakeKeys()
	fk.keys[testKeyID] = activeKey(testKeyID, testRepo, testKeySecret)
	c := newKeyCache(fk)
	ctx := context.Background()

	// 命中缓存不再问控制面；大小写不同是同一个编号
	for i := 0; i < 5; i++ {
		id := testKeyID
		if i%2 == 1 {
			id = strings.ToUpper(testKeyID)
		}
		key, err := c.LookupWebhookKey(ctx, id)
		wantNoError(t, "取密钥", err)
		if key == nil || key.Secret != testKeySecret {
			t.Fatalf("取到的密钥不对: %+v", key)
		}
	}
	wantEqual(t, "控制面被问的次数", fk.askCount(), 1)

	// 「没有这把密钥」也缓存：30 秒内同一个编号不再问
	for i := 0; i < 3; i++ {
		key, err := c.LookupWebhookKey(ctx, keyUUID(50))
		wantNoError(t, "取不存在的密钥", err)
		if key != nil {
			t.Fatalf("不存在的编号取到了密钥 %+v", key)
		}
	}
	wantEqual(t, "问不存在编号的次数", fk.askCount(), 2)

	// 29 秒：还是缓存里的
	*at = at.Add(29 * time.Second)
	_, err := c.LookupWebhookKey(ctx, testKeyID)
	wantNoError(t, "29 秒时取密钥", err)
	wantEqual(t, "29 秒时被问的次数", fk.askCount(), 2)

	// 30 秒：过期，再问一次——控制面那边吊销了，这次取到的就是「没有」
	*at = at.Add(1 * time.Second)
	delete(fk.keys, testKeyID)
	key, err := c.LookupWebhookKey(ctx, testKeyID)
	wantNoError(t, "30 秒时取密钥", err)
	if key != nil {
		t.Fatalf("吊销之后仍取到了密钥 %+v", key)
	}
	wantEqual(t, "30 秒时被问的次数", fk.askCount(), 3)

	// 编号不是 UUID：直接当没有，不问控制面，也不占缓存
	for _, bad := range []string{"", "not-a-uuid", testKeyID + "0", strings.ReplaceAll(testKeyID, "-", ""),
		"0f1e2d3c-4b5a-6978-8796-a5b4c3d2e1g0", " 0f1e2d3c-4b5a-6978-8796-a5b4c3d2e1f0"} {
		key, err := c.LookupWebhookKey(ctx, bad)
		wantNoError(t, "编号 "+bad, err)
		if key != nil {
			t.Errorf("编号 %q 取到了密钥", bad)
		}
	}
	wantEqual(t, "非 UUID 编号不问控制面", fk.askCount(), 3)
	wantEqual(t, "缓存里的条数", len(c.entries), 2)
}

func TestKeyCacheDoesNotKeepFailures(t *testing.T) {
	freezeClock(t, time.Unix(1796287724, 0).UTC())
	fk := newFakeKeys()
	fk.err = &ControlError{0, "ConnectError"}
	c := newKeyCache(fk)
	ctx := context.Background()

	_, err := c.LookupWebhookKey(ctx, testKeyID)
	wantError(t, "控制面连不上", "ControlError", err) // 失败的类型原样往上抛
	_, err = c.LookupWebhookKey(ctx, testKeyID)
	wantError(t, "第二次", "ControlError", err)
	wantEqual(t, "控制面被问的次数", fk.askCount(), 2)
	if len(c.entries) != 0 {
		t.Errorf("失败也被记进了缓存（%d 条）", len(c.entries))
	}
}

func TestKeyCacheLimitsQueriesToTheControlPlane(t *testing.T) {
	at := freezeClock(t, time.Unix(1796287724, 0).UTC())
	fk := newFakeKeys()
	fk.keys[testKeyID] = activeKey(testKeyID, testRepo, testKeySecret)
	c := newKeyCache(fk)
	ctx := context.Background()
	lookup := func(i int) error {
		_, err := c.LookupWebhookKey(ctx, keyUUID(i))
		return err
	}

	// 先把一把真密钥记进缓存
	_, err := c.LookupWebhookKey(ctx, testKeyID)
	wantNoError(t, "取真密钥", err)
	for i := 0; i < keyLookupPerSecond-1; i++ { // 这一秒的额度用完
		wantNoError(t, "这一秒内的查询", lookup(i))
	}
	wantEqual(t, "这一秒问了控制面的次数", fk.askCount(), keyLookupPerSecond)

	// 超出限速：不问控制面，报错；已缓存的不受影响
	if err := lookup(keyLookupPerSecond); !errors.Is(err, errLookupLimited) {
		t.Fatalf("超出限速时 err = %v（要 errLookupLimited）", err)
	}
	wantEqual(t, "超出限速后没再问控制面", fk.askCount(), keyLookupPerSecond)
	_, err = c.LookupWebhookKey(ctx, testKeyID)
	wantNoError(t, "已缓存的密钥不受限速影响", err)

	// 半秒后桶里补了一半：再问 15 次可以，第 16 次不行
	*at = at.Add(500 * time.Millisecond)
	for i := keyLookupPerSecond; i < keyLookupPerSecond+15; i++ {
		wantNoError(t, "半秒后的查询", lookup(i))
	}
	wantEqual(t, "半秒后又问了 15 次", fk.askCount(), keyLookupPerSecond+15)
	if err := lookup(keyLookupPerSecond + 15); !errors.Is(err, errLookupLimited) {
		t.Fatalf("半秒后第 16 次 err = %v（要 errLookupLimited）", err)
	}

	// 再过一秒桶是满的；超出限速的那几次没被当成结果记下来，同一个编号现在能取到
	*at = at.Add(time.Second)
	wantNoError(t, "一秒后的查询", lookup(keyLookupPerSecond+15))
	wantEqual(t, "一秒后又问了一次", fk.askCount(), keyLookupPerSecond+16)
}

func TestKeyCacheEvictsWhenFull(t *testing.T) {
	at := freezeClock(t, time.Unix(1796287724, 0).UTC())
	fk := newFakeKeys()
	c := newKeyCache(fk)
	c.limit, c.ttl = 4, time.Hour // 缩小了好测；条数上限与过期先后的规矩不变
	ctx := context.Background()
	lookup := func(i int) {
		t.Helper()
		_, err := c.LookupWebhookKey(ctx, keyUUID(i))
		wantNoError(t, "查 "+keyUUID(i), err)
		*at = at.Add(time.Second) // 每条的时间戳错开，「最久之前查的」才有唯一答案
	}

	for i := 0; i < 4; i++ {
		lookup(i)
	}
	wantEqual(t, "缓存满了", len(c.entries), 4)

	// 满了再记一条：挤掉最久之前查的那条（0 号），其余都在
	lookup(4)
	if _, ok := c.entries[keyUUID(0)]; ok {
		t.Errorf("最久之前查的那条没被挤出去")
	}
	for i := 1; i < 5; i++ {
		if _, ok := c.entries[keyUUID(i)]; !ok {
			t.Errorf("%d 号不该被挤掉", i)
		}
	}
	wantEqual(t, "挤掉一条再记一条，还是满的", len(c.entries), 4)

	// 0 号被挤掉了：再问它得重新问控制面
	before := fk.askCount()
	lookup(0)
	wantEqual(t, "0 号重新问了控制面", fk.askCount(), before+1)

	// 过期的先清：全部过期之后记一条新的，缓存里只剩这一条
	*at = at.Add(2 * time.Hour)
	lookup(9)
	wantEqual(t, "过期条目清掉之后的条数", len(c.entries), 1)
	if _, ok := c.entries[keyUUID(9)]; !ok {
		t.Errorf("新条目没记进去")
	}
}

// ── 控制面客户端 ─────────────────────────────────────────────

func TestControlClientLooksUpAWebhookKey(t *testing.T) {
	ctx := context.Background()
	h := newControlHarness(t, func(*http.Request) (*http.Response, error) {
		return okEnvelope(`{"key_id": "` + testKeyID + `", "repo_id": "11111111-2222-4333-8444-555555555555",
			"tenant_id": "default", "provider": "atomgit", "full_name": "ohpcd-demo/hello",
			"state": "active", "secret": "` + testKeySecret + `"}`), nil
	})
	key, err := h.c.LookupWebhookKey(ctx, testKeyID)
	wantNoError(t, "取密钥", err)
	wantEqual(t, "发出去的地址", h.seen[0].URL.RequestURI(), "/v1/webhook-keys/"+testKeyID)
	wantEqual(t, "方法", h.seen[0].Method, http.MethodGet)
	wantEqual(t, "带的是服务令牌", h.seen[0].Header.Get("Authorization"), "Bearer "+controlToken)
	wantEqual(t, "密钥", key, activeKey(testKeyID, testRepo, testKeySecret))
}

func TestControlClientLookupTreatsNullDataAsNoSuchKey(t *testing.T) {
	ctx := context.Background()
	h := newControlHarness(t, func(*http.Request) (*http.Response, error) { return okEnvelope(`null`), nil })
	key, err := h.c.LookupWebhookKey(ctx, testKeyID)
	wantNoError(t, "data 为 null", err)
	if key != nil {
		t.Errorf("data 为 null 时取到了 %+v（要 nil）", key)
	}
}

func TestControlClientLookupReportsWhatTheControlPlaneSaid(t *testing.T) {
	ctx := context.Background()
	cases := []struct {
		name   string
		handle func(*http.Request) (*http.Response, error)
		status int
		errIs  string
	}{
		{"控制面拒绝了请求", func(*http.Request) (*http.Response, error) {
			return jsonResponse(404, `{"ok": false, "error": {"code": "not_found", "message": "没有这把密钥"}}`, nil), nil
		}, 404, `{'code': 'not_found', 'message': '没有这把密钥'}`},
		{"data 不是对象", func(*http.Request) (*http.Response, error) {
			return jsonResponse(200, `{"ok": true, "data": [1]}`, nil), nil
		}, 200, "'响应缺 data: /v1/webhook-keys/" + testKeyID + "'"},
		{"响应不是 JSON", func(*http.Request) (*http.Response, error) {
			return &http.Response{StatusCode: 502, Header: http.Header{}, Body: io.NopCloser(strings.NewReader("<html/>"))}, nil
		}, 0, "'响应不是 JSON: /v1/webhook-keys/" + testKeyID + "'"},
		{"连不上", func(*http.Request) (*http.Response, error) {
			return nil, &net.OpError{Op: "dial", Err: errors.New("connection refused")}
		}, 0, "'ConnectError: /v1/webhook-keys/" + testKeyID + "'"},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			h := newControlHarness(t, c.handle)
			key, err := h.c.LookupWebhookKey(ctx, testKeyID)
			if key != nil {
				t.Errorf("出错时取到了密钥 %+v", key)
			}
			var ce *ControlError
			if !errors.As(err, &ce) {
				t.Fatalf("err = %v（要 ControlError）", err)
			}
			if ce.Status != c.status {
				t.Errorf("Status = %d（要 %d）", ce.Status, c.status)
			}
			wantEqual(t, "Err", pyRepr(ce.Err), c.errIs)
		})
	}
}

// ── 小工具 ───────────────────────────────────────────────────

func TestNormalizeKeyID(t *testing.T) {
	for good, want := range map[string]string{
		testKeyID:                              testKeyID,
		strings.ToUpper(testKeyID):             testKeyID,
		"0F1E2D3C-4B5A-6978-8796-A5B4C3D2E1F0": testKeyID,
	} {
		if got, ok := normalizeKeyID(good); !ok || got != want {
			t.Errorf("normalizeKeyID(%q) = %q, %v（要 %q, true）", good, got, ok, want)
		}
	}
	for _, bad := range []string{"", "not-a-uuid", testKeyID[:35], testKeyID + "0", testKeyID + "\n",
		"0f1e2d3c4b5a69788796a5b4c3d2e1f0", "0f1e2d3c-4b5a-6978-8796-a5b4c3d2e1g0",
		"0f1e2d3c_4b5a-6978-8796-a5b4c3d2e1f0", " 0f1e2d3c-4b5a-6978-8796-a5b4c3d2e1f0"} {
		if got, ok := normalizeKeyID(bad); ok {
			t.Errorf("normalizeKeyID(%q) 被当成了编号 %q", bad, got)
		}
	}
}

// keyInState：atomgit 来源、仓库对得上的一把密钥，状态和明文由调用方给。
func keyInState(state, secret string) *WebhookKey {
	return &WebhookKey{Provider: "atomgit", FullName: testRepo, State: state, Secret: secret}
}

func TestKeyRefusalReasons(t *testing.T) {
	cases := []struct {
		key    *WebhookKey
		reason string
	}{
		{nil, "unknown webhook key"},
		{keyInState("suspended", ""), "repository suspended"},
		{keyInState("expired", ""), "repository expired"},
		{keyInState("active", ""), "repository not active"}, // 可用却没有密钥明文：应答是坏的
		{keyInState("weird", "x"), "repository not active"},
		// 不知道是哪个仓库的密钥
		{&WebhookKey{Provider: "atomgit", State: "active", Secret: "x"}, "unknown webhook key"},
		{keyInState("active", testKeySecret), ""},
		// 密钥是给别的托管平台的仓库的：不能用在 atomgit 这个来源上
		{&WebhookKey{Provider: "github", FullName: testRepo, State: "active", Secret: "x"}, "unknown webhook key"},
	}
	for _, c := range cases {
		if got := keyRefusal(c.key, "atomgit"); got != c.reason {
			t.Errorf("keyRefusal(%+v) = %q（要 %q）", c.key, got, c.reason)
		}
	}
}

func TestWebhookKeyOfIgnoresValuesThatAreNotStrings(t *testing.T) {
	key := webhookKeyOf(map[string]any{
		"key_id": testKeyID, "repo_id": 7, "tenant_id": nil, "provider": "atomgit",
		"full_name": "/ohpcd-demo/hello/", "state": true, "secret": testKeySecret,
	})
	wantEqual(t, "编号", key.KeyID, testKeyID)
	wantEqual(t, "不是字符串的字段当空", key.RepoID, "")
	wantEqual(t, "首尾斜杠去掉", key.FullName, testRepo)
	wantEqual(t, "状态", key.State, "")
	// 状态走样的密钥不会被当成可用
	if keyRefusal(key, "atomgit") == "" {
		t.Errorf("状态不是字符串的密钥被当成了可用")
	}
}

// ── 投递编号的保留前缀 ─────────────────────────────────────────

// 外来的投递（验签过了的也一样）不许用 recon- / schedule- 开头的投递编号：对账补建、定时触发的投递编号是
// 按内容算出来的，谁都能算；能被外来的请求占掉的话，那一条补建、那一次定时触发就落不进账本了。
func TestWebhookRefusesDeliveryIDsWithReservedPrefixes(t *testing.T) {
	rt, h, _ := newKeyServer(t)
	atomBody := pushBody(t, testRepo)
	ghBody := jsonBytes(t, map[string]any{"ref": "refs/heads/main", "after": pushHead,
		"repository": map[string]any{"full_name": testRepo}})
	cases := []struct{ path, event, delivery, signature, body string }{
		{"/webhook/atomgit", "Push Hook", "recon-0123456789abcdef", SignatureHeader, string(atomBody)},
		{"/webhook/atomgit", "Push Hook", "schedule-0123456789abcdef", SignatureHeader, string(atomBody)},
		{"/webhook/atomgit", "Push Hook", "recon-x.rerun-1", SignatureHeader, string(atomBody)},
		{"/webhook/github", "push", "recon-0123456789abcdef", HubSignatureHeader, string(ghBody)},
	}
	for _, c := range cases {
		body := []byte(c.body)
		rec := postKeyed(t, rt, c.path, keyRequest{body: body, event: c.event, headers: map[string]string{
			c.signature:          Signature(testSecret, body),
			"X-GitCode-Delivery": c.delivery,
			GitHubDeliveryHeader: c.delivery,
		}})
		wantRefused(t, rec, http.StatusForbidden, "reserved delivery id")
	}
	if rows, err := h.store.ListDeliveries(50); err != nil || len(rows) != 0 {
		t.Fatalf("被拒的投递进了账本: %d 行, %v", len(rows), err)
	}
	// 普通的编号照常收下
	body := pushBody(t, testRepo)
	rec := postKeyed(t, rt, "/webhook/atomgit", keyRequest{body: body, event: "Push Hook", headers: map[string]string{
		SignatureHeader: Signature(testSecret, body), "X-GitCode-Delivery": "8f14e45f-ceea-467f-a8e0-9a2d3f1b0c11"}})
	wantEqual(t, "普通编号的投递", rec.Code, http.StatusOK)
	if rows, err := h.store.ListDeliveries(50); err != nil || len(rows) != 1 {
		t.Fatalf("账本里应该只有收下的那一条: %d 行, %v", len(rows), err)
	}
}
