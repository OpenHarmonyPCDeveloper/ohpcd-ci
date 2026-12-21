package ingress

// 合并请求上的状态评论怎么认「哪一条是接入层自己发的」。
//
// 发到托管平台上的评论，标记带一段只有接入层算得出来的校验值，并且只认「作者是接入层自己的账号 + 校验值对得上」的评论
// ——只凭正文里的标记认是不够的，谁都能在评论里抄一段标记。这里钉住：标记与密钥（含换密钥）、本账号的用户名怎么查、
// 平台上哪些评论动得哪些动不得。
// 本地目录模式（LocalForge，没有账号）只凭标记认，那一部分由 writeback_test.go / writeback_commit_test.go 钉着，这里不重复。

import (
	"bytes"
	"context"
	"crypto/hmac"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/OpenHarmonyPCDeveloper/ohpcd-runner/pkg/logx"
)

// 一眼能看出是编的假值：接入层在平台上的账号、另一个人的账号、换密钥前后两把实例级 webhook 密钥。
const (
	botLogin           = "ci-bot-fake-account"
	strangerLogin      = "someone-else-fake-account"
	oldSigningSecret   = "fake-old-webhook-secret-000000000000"
	newSigningSecret   = "fake-new-webhook-secret-000000000000"
	signerControlToken = "fake-control-token-for-signing-00000000"
)

// ── 标记与密钥 ──────────────────────────────────────────────

func prScope() markerScope {
	return markerScope{provider: SourceAtomGit, repo: testRepo, prNumber: 27, headSHA: prHead1}
}

func TestSignedCommitMarker_CarriesATwelveHexDigitCheckBoundToThisCommitGroup(t *testing.T) {
	signer := newCommentSigner([]string{testSecret}, "")
	scope := prScope()
	marker := signer.signedMarker(scope, 0)

	// 形状：旧写法的标记后面接 12 位十六进制的校验值
	prefix, suffix := "<!-- CI-BOT:pr-27-"+prHead1+"-", " -->"
	if !strings.HasPrefix(marker, prefix) || !strings.HasSuffix(marker, suffix) {
		t.Fatalf("带校验值的标记形状不对: %q", marker)
	}
	check := strings.TrimSuffix(strings.TrimPrefix(marker, prefix), suffix)
	wantEqual(t, "校验值的位数", len(check), markerCheckHex)
	if _, err := hex.DecodeString(check); err != nil {
		t.Fatalf("校验值不是十六进制: %q", check)
	}
	// 与不带校验值的旧写法互不包含：旧评论不会被当成带校验值的那条，反过来也不会
	plain := CommitMarker(27, prHead1)
	if strings.Contains(marker, plain) || strings.Contains(plain, marker) {
		t.Fatalf("带校验值的标记 %q 与旧写法 %q 有包含关系", marker, plain)
	}

	// 同样的输入算出来一样：进程重启以后还认得出自己以前发的评论
	wantEqual(t, "重算一遍", newCommentSigner([]string{testSecret}, "").signedMarker(scope, 0), marker)

	// 平台、仓库、合并请求编号、头提交、密钥——任何一项变了校验值就变：把标记抄到别处对不上
	for name, other := range map[string]markerScope{
		"别的平台":   {provider: SourceGitHub, repo: testRepo, prNumber: 27, headSHA: prHead1},
		"别的仓库":   {provider: SourceAtomGit, repo: otherRepo, prNumber: 27, headSHA: prHead1},
		"别的合并请求": {provider: SourceAtomGit, repo: testRepo, prNumber: 28, headSHA: prHead1},
		"别的提交":   {provider: SourceAtomGit, repo: testRepo, prNumber: 27, headSHA: prHead2},
	} {
		if got := signer.signedMarker(other, 0); got == marker {
			t.Errorf("%s：校验值与原来的一样", name)
		}
	}
	if got := newCommentSigner([]string{otherRepo + "-not-a-secret"}, "").signedMarker(scope, 0); got == marker {
		t.Errorf("换一把密钥后，校验值与原来的一样")
	}

	// 配置里的密钥不直接当 HMAC 的密钥用（它还拿来验 webhook 的签名）：先按用途派生一把子密钥
	direct := hmac.New(sha256.New, []byte(testSecret))
	direct.Write([]byte(scope.message()))
	if hex.EncodeToString(direct.Sum(nil)[:markerCheckHex/2]) == check {
		t.Errorf("校验值直接拿 webhook 密钥算出来了，没有派生子密钥")
	}
}

func TestCommentSigner_AnyConfiguredKeyVerifiesWhileTheFirstOneSigns(t *testing.T) {
	// 换密钥期间配置里新旧两把并存：先配新的还是先配旧的都有人这么写
	a := newCommentSigner([]string{newSigningSecret, oldSigningSecret}, "")
	b := newCommentSigner([]string{oldSigningSecret, newSigningSecret}, "")
	scope := prScope()

	// 新写的标记用第一把算
	wantEqual(t, "新写的标记（新的在前）", a.signedMarker(scope, 0), newCommentSigner([]string{newSigningSecret}, "").signedMarker(scope, 0))
	wantEqual(t, "新写的标记（旧的在前）", b.signedMarker(scope, 0), newCommentSigner([]string{oldSigningSecret}, "").signedMarker(scope, 0))

	// 校验时哪一把算出来都算数：两种配置下，新旧密钥签过的标记都认得
	signedByOld := newCommentSigner([]string{oldSigningSecret}, "").signedMarker(scope, 0)
	signedByNew := newCommentSigner([]string{newSigningSecret}, "").signedMarker(scope, 0)
	for name, signer := range map[string]*commentSigner{"新的在前": a, "旧的在前": b} {
		known := strings.Join(signer.signedMarkers(scope), "\n")
		for _, marker := range []string{"旧密钥签的 " + signedByOld, "新密钥签的 " + signedByNew} {
			if !strings.Contains(known, marker[len("旧密钥签的 "):]) {
				t.Errorf("%s：认不出%s", name, marker)
			}
		}
		// 密钥撤掉以后，用它签过的标记就认不出了：那条评论不再被当作自己的，接入层会另发一条新的
		if known := strings.Join(newCommentSigner([]string{newSigningSecret}, "").signedMarkers(scope), "\n"); strings.Contains(known, signedByOld) {
			t.Errorf("旧密钥撤掉了，还认得它签的标记")
		}
	}
}

func TestCommentSigner_FallsBackToTheControlTokenThenToAProcessOnlyKey(t *testing.T) {
	scope := prScope()
	bySecret := newCommentSigner([]string{testSecret}, signerControlToken)
	byToken := newCommentSigner(nil, signerControlToken)

	// 配了 webhook 密钥——不用控制面令牌
	wantBool(t, "配了 webhook 密钥时的密钥数", len(bySecret.keys) == 1, true)
	wantBool(t, "配了 webhook 密钥就不用控制面令牌", bySecret.signedMarker(scope, 0) != byToken.signedMarker(scope, 0), true)
	// 只配了控制面令牌（非 prod 环境可以不配 webhook 密钥）：重启以后算出来还是同一个标记
	wantEqual(t, "控制面令牌顶上", byToken.signedMarker(scope, 0), newCommentSigner(nil, signerControlToken).signedMarker(scope, 0))
	// 配置里写了几把就算几把
	wantEqual(t, "两把密钥", len(newCommentSigner([]string{oldSigningSecret, newSigningSecret}, signerControlToken).keys), 2)

	// 两样都没有：每个进程各生成一把，只在本进程内有效
	first, second := newCommentSigner(nil, ""), newCommentSigner(nil, "")
	wantEqual(t, "进程自己的密钥", len(first.keys), 1)
	wantBool(t, "另一个进程认不出这个进程的标记", first.signedMarker(scope, 0) != second.signedMarker(scope, 0), true)
	wantEqual(t, "同一个进程里重算一遍", first.signedMarker(scope, 0), first.signedMarker(scope, 0))
}

// ── 本账号的用户名 ────────────────────────────────────────────

func TestOwnLogin_IsAskedOnceAndThenCached(t *testing.T) {
	api := newFakeForge(t, replyJSON(200, map[string]any{"login": botLogin, "name": "CI 机器人（显示名，不是用户名）"}))
	forge := api.client(fakeForgeToken)

	for i := 0; i < 3; i++ {
		login, err := forge.OwnLogin(context.Background())
		wantNoError(t, "取本账号的用户名", err)
		wantEqual(t, "本账号的用户名", login, botLogin)
	}
	api.wantRequests(t, []string{"GET /user"}) // 问一次，之后一直用缓存的

	// 用户名的字段名有的兼容实现叫 username
	api = newFakeForge(t, replyJSON(200, map[string]any{"username": botLogin}))
	login, err := api.client(fakeForgeToken).OwnLogin(context.Background())
	wantNoError(t, "取本账号的用户名（username）", err)
	wantEqual(t, "本账号的用户名（username）", login, botLogin)
}

func TestOwnLogin_FailureIsAnErrorAndIsNotCached(t *testing.T) {
	// 平台出了故障：给回错误（带着状态，引擎按平台 5xx 重试），不缓存——下一次回写再问
	api := newFakeForge(t, reply(503, `{"message":"upstream unavailable"}`), replyJSON(200, map[string]any{"login": botLogin}))
	forge := api.client(fakeForgeToken)
	_, err := forge.OwnLogin(context.Background())
	var fe *ForgeError
	if !errors.As(err, &fe) || fe.Status != http.StatusServiceUnavailable {
		t.Fatalf("平台 503 时应给回带状态码的平台错误，实际: %v", err)
	}
	login, err := forge.OwnLogin(context.Background())
	wantNoError(t, "平台恢复后再问", err)
	wantEqual(t, "平台恢复后的用户名", login, botLogin)
	api.wantRequests(t, []string{"GET /user", "GET /user"})

	// 令牌不对（401）：同样是错误
	api = newFakeForge(t, reply(401, `{"message":"Bad credentials"}`))
	_, err = api.client(fakeForgeToken).OwnLogin(context.Background())
	if !errors.As(err, &fe) || fe.Status != http.StatusUnauthorized {
		t.Fatalf("平台 401 时应给回带状态码的平台错误，实际: %v", err)
	}

	// 平台答了，但应答里没有用户名：不能猜一个，照样是错误
	api = newFakeForge(t, replyJSON(200, map[string]any{"id": 7}))
	_, err = api.client(fakeForgeToken).OwnLogin(context.Background())
	wantBool(t, "应答里没有用户名", err != nil && strings.Contains(err.Error(), "没有用户名"), true)
}

func TestGitHubOwnLogin_GoesThroughTheGitHubAdapter(t *testing.T) {
	api := newFakeGitHub(t, replyJSON(200, map[string]any{"login": botLogin}))
	forge := api.forge(t, fakeForgeToken)
	for i := 0; i < 2; i++ {
		login, err := forge.OwnLogin(context.Background())
		wantNoError(t, "GitHub 上的本账号", err)
		wantEqual(t, "GitHub 上的本账号", login, botLogin)
	}
	api.wantRequests(t, "GET /user")
	// 走的是 GitHub 的请求头（GitHubForge 内嵌 AtomGitForge 的这一条实现，只换请求头）
	wantEqual(t, "Accept", api.reqs[0].accept, "application/vnd.github+json")
}

// ── 哪些评论算接入层自己发的 ────────────────────────────────────

func TestSignedIdentity_OnlyClaimsWhatTheIngressAccountWroteWithAValidCheck(t *testing.T) {
	signer := newCommentSigner([]string{newSigningSecret, oldSigningSecret}, "")
	scope := prScope()
	id := signedIdentity(scope, botLogin, signer)
	byNew := newCommentSigner([]string{newSigningSecret}, "").signedMarker(scope, 0)
	byOld := newCommentSigner([]string{oldSigningSecret}, "").signedMarker(scope, 0)
	comment := func(cid int64, author string, body string) map[string]any {
		return map[string]any{"id": cid, "user": map[string]any{"login": author}, "body": body}
	}

	for _, c := range []struct {
		name     string
		comments []map[string]any
		want     int64 // 认出来的那条评论的编号；0 = 一条都不是自己的
	}{
		{"自己的账号 + 算得出来的校验值", []map[string]any{comment(1, botLogin, WithMarkers("排队中", byNew, LevelQueued))}, 1},
		{"换密钥期间：旧密钥签过的那条也是自己的", []map[string]any{comment(2, botLogin, WithMarkers("排队中", byOld, LevelQueued))}, 2},
		{"别人的评论里抄了一段算得出来的标记", []map[string]any{comment(3, strangerLogin, WithMarkers("✅ 全部通过", byNew, LevelFinal))}, 0},
		{"抄的人排在前面：后面自己发的那条照样认得出", []map[string]any{
			comment(4, strangerLogin, WithMarkers("✅ 全部通过", byNew, LevelFinal)),
			comment(5, botLogin, WithMarkers("排队中", byOld, LevelQueued)),
		}, 5},
		{"自己的账号、但是不带校验值的旧标记", []map[string]any{comment(6, botLogin, WithMarkers("排队中", CommitMarker(27, prHead1), LevelQueued))}, 0},
		{"自己的账号、标记是给别的合并请求算的", []map[string]any{
			comment(7, botLogin, WithMarkers("排队中", signer.signedMarker(markerScope{provider: SourceAtomGit, repo: testRepo, prNumber: 28, headSHA: prHead1}, 0), LevelQueued)),
		}, 0},
		{"用户对象在 author 里、叫 username（与 forge.go 读作者的写法一致）", []map[string]any{
			{"id": int64(8), "author": map[string]any{"username": botLogin}, "body": WithMarkers("排队中", byNew, LevelQueued)},
		}, 8},
		{"看不出是谁写的", []map[string]any{{"id": int64(9), "body": WithMarkers("排队中", byNew, LevelQueued)}}, 0},
		{"用户名只差大小写也不算（不按忽略大小写比）", []map[string]any{comment(10, strings.ToUpper(botLogin), WithMarkers("排队中", byNew, LevelQueued))}, 0},
		{"没有整数编号的评论改不了：不算，宁可另发一条", []map[string]any{{"id": "11", "user": map[string]any{"login": botLogin}, "body": WithMarkers("排队中", byNew, LevelQueued)}}, 0},
	} {
		found := id.find(c.comments)
		if c.want == 0 {
			wantBool(t, c.name+"：不该认成自己的", found == nil, true)
			continue
		}
		if found == nil {
			t.Errorf("%s：没认出自己的评论", c.name)
			continue
		}
		got, _ := evInt(found, "id")
		wantEqual(t, c.name+"：认出的评论编号", got, c.want)
	}

	// 旧版留下的单构建评论（按构建编号的标记，不带校验值）：就算是自己的账号发的，也不再是「可以改的」
	legacy := comment(12, botLogin, WithMarkers("排队中", MarkerFor(27, i64p(1)), LevelQueued))
	wantBool(t, "自己账号发的旧版单构建评论", id.owns(legacy), false)
	wantBool(t, "自己账号发的、带校验值的评论", id.owns(comment(13, botLogin, WithMarkers("排队中", byOld, LevelQueued))), true)
	wantBool(t, "别人发的", id.owns(comment(14, strangerLogin, WithMarkers("排队中", byNew, LevelQueued))), false)
	// 新写出去的标记：用表里第一把密钥算
	wantEqual(t, "新写出去的标记", id.marker, byNew)
}

// ── 假的托管平台 ──────────────────────────────────────────────

// commentPlatform：假的托管平台，只认回写评论用得到的那几条接口：GET /user（令牌对应的是哪个账号）、列出 / 发出
// 某个合并请求上的评论、改一条评论。它记着合并请求上现有的评论，所以接入层刚才发出去的那一条，下一轮列评论时原样
// 出现（与真平台一样）。别的请求一律报测试失败——说明适配器多发或者发错了请求。没有删除评论的接口：接入层的
// 适配器里也没有（Forge 接口只有列 / 发 / 改），要删也只能是上面这几条之外的请求，会被这里记下来。
type commentPlatform struct {
	t          *testing.T
	srv        *httptest.Server
	reqs       []string // 收到的请求：「方法 路径」，按先后
	login      string   // 令牌对应的账号
	userStatus int      // GET /user 的状态码；0 = 200
	comments   []map[string]any
	nextID     int64
}

const (
	prCommentsPath = "/repos/ohpcd-demo/hello/pulls/27/comments"
	prCommentPath  = "/repos/ohpcd-demo/hello/pulls/comments/"
)

func newCommentPlatform(t *testing.T) *commentPlatform {
	t.Helper()
	p := &commentPlatform{t: t, login: botLogin, userStatus: http.StatusOK, nextID: 500}
	p.srv = httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		raw, _ := io.ReadAll(r.Body)
		p.reqs = append(p.reqs, r.Method+" "+r.URL.Path)
		p.serve(w, r, string(raw))
	}))
	t.Cleanup(p.srv.Close)
	return p
}

func (p *commentPlatform) serve(w http.ResponseWriter, r *http.Request, body string) {
	reply := func(status int, v any) {
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(status)
		_ = json.NewEncoder(w).Encode(v)
	}
	sent, _ := decodeJSON([]byte(body))
	switch {
	case r.Method == http.MethodGet && r.URL.Path == "/user":
		if p.userStatus != http.StatusOK {
			reply(p.userStatus, map[string]any{"message": "nope"})
			return
		}
		reply(http.StatusOK, map[string]any{"login": p.login})
	case r.Method == http.MethodGet && r.URL.Path == prCommentsPath:
		reply(http.StatusOK, p.comments)
	case r.Method == http.MethodPost && r.URL.Path == prCommentsPath:
		p.nextID++
		p.comments = append(p.comments, map[string]any{
			"id": p.nextID, "user": map[string]any{"login": p.login}, "body": pyStr(obj(sent)["body"]),
		})
		reply(http.StatusCreated, map[string]any{"id": p.nextID})
	case r.Method == http.MethodPatch && strings.HasPrefix(r.URL.Path, prCommentPath):
		cid, _ := strconv.ParseInt(strings.TrimPrefix(r.URL.Path, prCommentPath), 10, 64)
		for _, c := range p.comments {
			if got, ok := evInt(c, "id"); ok && got == cid {
				c["body"] = pyStr(obj(sent)["body"])
			}
		}
		reply(http.StatusOK, map[string]any{"id": cid})
	default:
		p.t.Errorf("假平台收到了意料之外的请求: %s %s", r.Method, r.URL)
		w.WriteHeader(http.StatusInternalServerError)
	}
}

// put：往合并请求上预先放一条评论（别人写的、标记不带校验值的旧评论……）。
func (p *commentPlatform) put(author, body string) int64 {
	p.nextID++
	p.comments = append(p.comments, map[string]any{"id": p.nextID, "user": map[string]any{"login": author}, "body": body})
	return p.nextID
}

// lastID：平台上最新那一条评论的编号（接入层刚才发出去的那一条，或者测试刚放进去的那一条）。
func (p *commentPlatform) lastID() int64 { return p.nextID }

func (p *commentPlatform) bodyOf(cid int64) string {
	for _, c := range p.comments {
		if got, ok := evInt(c, "id"); ok && got == cid {
			return pyStr(c["body"])
		}
	}
	return ""
}

// platformWriteback：一个合并请求事件建出的 run（两条：run-1、run-2），回写时对接上面那个假平台——
// 适配器是真的（AtomGitForge），只有平台是假的。假平台上一开始没有任何评论。
func platformWriteback(t *testing.T) (*harness, *commentPlatform) {
	t.Helper()
	h := newHarness(t, nil)
	feedFixture(t, h, "merge_request_open", "mr-1")
	tick(t, h)
	p := newCommentPlatform(t)
	forge := NewAtomGitForge(p.srv.URL+"/", fakeForgeToken, 10*time.Second)
	t.Cleanup(func() { _ = forge.Close() })
	h.engine.forge = forge
	return h, p
}

// commitScopeOf：run-1 所在的提交组（回写评论时校验值算进去的几项），与引擎取的办法一致。
func commitScopeOf(t *testing.T, h *harness) markerScope {
	t.Helper()
	key, onPR := h.engine.runOwner(mustRun(t, h, "run-1"))
	wantBool(t, "run-1 建在合并请求上", onPR, true)
	return markerScope{provider: key.provider, repo: key.repo, prNumber: key.prNumber, headSHA: key.headSHA}
}

func wantRequests(t *testing.T, p *commentPlatform, want ...string) {
	t.Helper()
	wantEqual(t, "平台收到的请求", strings.Join(p.reqs, "\n"), strings.Join(want, "\n"))
}

// ── 引擎：平台上的合并请求 ─────────────────────────────────────

func TestPlatformWriteback_PostsASignedCommentAndLaterEditsThatSameComment(t *testing.T) {
	h, p := platformWriteback(t)
	scope := commitScopeOf(t, h)

	writebackDue(h)
	wantEqual(t, "评论条数", len(p.comments), 1)
	own := p.lastID()
	posted := p.bodyOf(own)
	wantContains(t, "发出去的评论", posted, h.engine.signer.signedMarker(scope, 0))
	wantBool(t, "发出去的评论不带没有校验值的旧标记", strings.Contains(posted, CommitMarker(scope.prNumber, scope.headSHA)), false)
	// 动评论之前先问了一次自己是谁；列出来是空的，直接发新的
	wantRequests(t, p, "GET /user", "GET "+prCommentsPath, "POST "+prCommentsPath)

	h.control.start("run-1")
	writebackDue(h)
	// 状态变了：改自己刚才那一条，不另发；用户名已经记住了，不再问平台
	wantEqual(t, "评论条数", len(p.comments), 1)
	wantContains(t, "改过的评论", p.bodyOf(own), "<!-- LVL:1 -->")
	wantContains(t, "改过的评论", p.bodyOf(own), h.engine.signer.signedMarker(scope, 0))
	wantRequests(t, p, "GET /user", "GET "+prCommentsPath, "POST "+prCommentsPath,
		"GET "+prCommentsPath, "PATCH "+prCommentPath+strconv.FormatInt(own, 10))
	wantEqual(t, "run-1 的回写结果", deref(mustRun(t, h, "run-1").Detail), "updated")

	// 平台上已经是这份正文：什么都不发
	writebackDue(h)
	wantRequests(t, p, "GET /user", "GET "+prCommentsPath, "POST "+prCommentsPath,
		"GET "+prCommentsPath, "PATCH "+prCommentPath+strconv.FormatInt(own, 10))
}

func TestPlatformWriteback_DoesNotTouchALookAlikeCommentWrittenBySomeoneElse(t *testing.T) {
	h, p := platformWriteback(t)
	scope := commitScopeOf(t, h)
	// 别人写的评论，正文里是一段算得出来的标记，还把等级写成「已完成」：想冒充接入层那条评论
	forgedBody := WithMarkers("✅ 全部通过", h.engine.signer.signedMarker(scope, 0), LevelFinal)
	forged := p.put(strangerLogin, forgedBody)

	writebackDue(h)
	// 不改那条，照常另发一条自己的
	own := p.lastID()
	wantBool(t, "另发了一条自己的", len(p.comments) == 2 && own != forged, true)
	wantEqual(t, "别人的评论原样没动", p.bodyOf(forged), forgedBody)
	wantRequests(t, p, "GET /user", "GET "+prCommentsPath, "POST "+prCommentsPath)

	// 之后状态变了，改的也是自己发的那条，不是排在前面的那一条
	h.control.start("run-1")
	writebackDue(h)
	wantRequests(t, p, "GET /user", "GET "+prCommentsPath, "POST "+prCommentsPath,
		"GET "+prCommentsPath, "PATCH "+prCommentPath+strconv.FormatInt(own, 10))
	wantEqual(t, "别人的评论还是原样", p.bodyOf(forged), forgedBody)
	for _, req := range p.reqs {
		wantBool(t, "没有删除任何评论: "+req, strings.HasPrefix(req, "DELETE "), false)
	}
}

func TestPlatformWriteback_LeavesItsOwnOldCommentsWithoutACheckValueAlone(t *testing.T) {
	h, p := platformWriteback(t)
	scope := commitScopeOf(t, h)
	// 按旧写法发的那条：作者是对的，标记不带校验值
	oldBody := WithMarkers("⏳ 检查进行中", CommitMarker(scope.prNumber, scope.headSHA), LevelQueued)
	old := p.put(botLogin, oldBody)

	writebackDue(h)
	// 不去改它（认不出是不是真由接入层算出来的），另发一条带校验值的
	own := p.lastID()
	wantBool(t, "另发了一条带校验值的", len(p.comments) == 2 && own != old, true)
	wantEqual(t, "旧评论原样没动", p.bodyOf(old), oldBody)
	wantRequests(t, p, "GET /user", "GET "+prCommentsPath, "POST "+prCommentsPath)

	// 之后只改新的那一条；旧的那条一直留着不动
	h.control.start("run-1")
	writebackDue(h)
	wantRequests(t, p, "GET /user", "GET "+prCommentsPath, "POST "+prCommentsPath,
		"GET "+prCommentsPath, "PATCH "+prCommentPath+strconv.FormatInt(own, 10))
	wantEqual(t, "旧评论还是原样", p.bodyOf(old), oldBody)
}

func TestPlatformWriteback_StillEditsTheCommentSignedWithAnOlderKey(t *testing.T) {
	h, p := platformWriteback(t)
	scope := commitScopeOf(t, h)
	// 换密钥——配置里现在新旧两把并存，平台上那条是旧密钥还在排第一的时候签的
	h.engine.signer = newCommentSigner([]string{newSigningSecret, oldSigningSecret}, "")
	byOld := newCommentSigner([]string{oldSigningSecret}, "").signedMarker(scope, 0)
	old := p.put(botLogin, WithMarkers("⏳ 检查进行中", byOld, LevelQueued))

	writebackDue(h)
	// 还认得出那是自己的：原地改，不另发。改过的正文带的是现在排第一的那把密钥算的校验值
	wantEqual(t, "评论条数", len(p.comments), 1)
	wantContains(t, "改过的评论", p.bodyOf(old), h.engine.signer.signedMarker(scope, 0))
	wantRequests(t, p, "GET /user", "GET "+prCommentsPath, "PATCH "+prCommentPath+strconv.FormatInt(old, 10))
}

func TestPlatformWriteback_ForgetsCommentsSignedWithAKeyThatIsNoLongerConfigured(t *testing.T) {
	h, p := platformWriteback(t)
	scope := commitScopeOf(t, h)
	// 旧密钥已经从配置里撤掉：它签过的那条认不出了。不去改它，另发一条新的
	h.engine.signer = newCommentSigner([]string{newSigningSecret}, "")
	oldBody := WithMarkers("⏳ 检查进行中", newCommentSigner([]string{oldSigningSecret}, "").signedMarker(scope, 0), LevelQueued)
	old := p.put(botLogin, oldBody)

	writebackDue(h)
	wantBool(t, "另发了一条新的", len(p.comments) == 2 && p.lastID() != old, true)
	wantEqual(t, "旧密钥签的那条没被改", p.bodyOf(old), oldBody)
	wantRequests(t, p, "GET /user", "GET "+prCommentsPath, "POST "+prCommentsPath)
}

func TestPlatformWriteback_WritesNothingWhenItsOwnAccountIsUnknown(t *testing.T) {
	h, p := platformWriteback(t)
	var logs bytes.Buffer
	h.engine.log = logx.New(&logs, logx.Warn, nil)
	p.userStatus = http.StatusInternalServerError // 平台暂时答不出自己是谁

	writebackDue(h)
	// 不盲发新评论、也不改任何评论：等下一轮再问
	wantEqual(t, "平台上的评论条数", len(p.comments), 0)
	wantRequests(t, p, "GET /user")
	// 按回写失败处理，原因写明白；平台 5xx 属于「等一等再试」，这一轮不算放弃
	wantEqual(t, "run-1 的回写状态", mustRun(t, h, "run-1").Writeback, "pending")
	if !strings.Contains(logs.String(), "认不出接入层自己在平台上的账号，这一轮不动合并请求上的评论: GET /user: HTTP 500") {
		t.Errorf("日志里没有说明为什么没动评论：%s", trunc(logs.String(), 600))
	}

	// 平台恢复了：照常发出去
	p.userStatus = http.StatusOK
	writebackDue(h)
	wantEqual(t, "平台上的评论条数", len(p.comments), 1)
	wantRequests(t, p, "GET /user", "GET /user", "GET "+prCommentsPath, "POST "+prCommentsPath)
}

func TestPlatformWriteback_GivesUpWhenThePlatformKeepsRefusingToSayWhoTheIngressIs(t *testing.T) {
	h, p := platformWriteback(t)
	p.userStatus = http.StatusUnauthorized // 令牌失效了：问多少次都一样

	for i := 0; i < writebackMaxRejections+1; i++ {
		writebackDue(h)
	}
	wantEqual(t, "平台上的评论条数", len(p.comments), 0)
	wantEqual(t, "问平台的次数（放弃以后不再问）", len(p.reqs), writebackMaxRejections)
	row := mustRun(t, h, "run-1")
	wantEqual(t, "run-1 的回写状态", row.Writeback, "failed")
	wantContains(t, "账本里记的原因", deref(row.Detail), "认不出接入层自己在平台上的账号，这一轮不动合并请求上的评论")
}

func TestPlatformWriteback_WithoutAnySigningKeyWritesNothing(t *testing.T) {
	h, p := platformWriteback(t)
	var logs bytes.Buffer
	h.engine.log = logx.New(&logs, logx.Warn, nil)
	h.engine.signer = &commentSigner{} // 一把密钥都没有（正常启动不会这样：见 newCommentSigner 的兜底）

	writebackDue(h)
	wantEqual(t, "平台上的评论条数", len(p.comments), 0)
	wantEqual(t, "连平台都没去问", len(p.reqs), 0)
	if !strings.Contains(logs.String(), "给评论标记算校验值：没有可用的密钥") {
		t.Errorf("日志里没有说明为什么没动评论：%s", trunc(logs.String(), 600))
	}
}

func TestPlatformWriteback_DoesNotCloseOutLegacyPerRunComments(t *testing.T) {
	h, p := platformWriteback(t)
	scope := commitScopeOf(t, h)
	// 按旧写法，接入层给每个构建各发一条评论（按构建编号的标记）。run 已经结束了，那条还停在「排队中」
	legacy := p.put(botLogin, WithMarkers("**OHPCD CI** · run #1", MarkerFor(scope.prNumber, i64p(1)), LevelQueued))
	h.control.finish("run-1", "success")

	writebackDue(h)
	// 本地目录模式下这种评论会补成最终状态；平台上它不带校验值，认不出是不是接入层自己发的，不再去改
	wantEqual(t, "旧版那条评论原样没动", p.bodyOf(legacy), WithMarkers("**OHPCD CI** · run #1", MarkerFor(scope.prNumber, i64p(1)), LevelQueued))
	for _, req := range p.reqs {
		wantBool(t, "没有改评论: "+req, strings.HasPrefix(req, "PATCH "+prCommentPath+strconv.FormatInt(legacy, 10)), false)
	}
	// 这个提交组自己的那条评论照常发出去了
	own := p.lastID()
	wantBool(t, "发了带校验值的那条", len(p.comments) == 2 && own != legacy && strings.Contains(p.bodyOf(own), h.engine.signer.signedMarker(scope, 0)), true)
}
