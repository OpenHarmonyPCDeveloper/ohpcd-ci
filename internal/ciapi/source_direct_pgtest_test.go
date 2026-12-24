package ciapi_test

// 源码直连在控制面一侧的连库用例（Runner 协议 1.2）：真库、真租约、真审计链，接入层换成假服务器
// （经出站客户端的测试注入口 GetIngress）；问接入层、换地址走的都是控制面真实的出站客户端，仓库的记录与刷新用的
// 是真实的刷新循环（repos.SourceRefresh）。用例名前加 SDPg。
//
// 覆盖：仓库的公开 / 私有与取法怎么记下来、怎么刷新（至多 24 小时一次、每轮有上限、问不到保留旧值）；工位组的开关
// （建组、改组、查询应答、工位所在组的开关）；认领应答什么时候带 source（讲 1.2 与讲 1.1 的工位领同一类任务）、
// 什么时候不带；换限时下载地址（换到、409 两种、502 / 503、每条任务 20 次上限、审计里没有地址）；/result 的 source
// 写进审计；这条接口核对调用者的身份。没给 OHPCD_CONTROL_TEST_DB_URL 时整组跳过。

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"github.com/OpenHarmonyPCDeveloper/ohpcd-ci/internal/ciapi"
	"github.com/OpenHarmonyPCDeveloper/ohpcd-ci/internal/control/dispatch"
	"github.com/OpenHarmonyPCDeveloper/ohpcd-ci/internal/control/runs"
	"github.com/OpenHarmonyPCDeveloper/ohpcd-kernel/control"
	"github.com/OpenHarmonyPCDeveloper/ohpcd-kernel/control/apitest"
	"github.com/OpenHarmonyPCDeveloper/ohpcd-kernel/control/repos"
	"github.com/OpenHarmonyPCDeveloper/ohpcd-kernel/control/worker_groups"
	"github.com/OpenHarmonyPCDeveloper/ohpcd-kernel/pgtest"
	"github.com/OpenHarmonyPCDeveloper/ohpcd-kernel/py"
	pgx "github.com/jackc/pgx/v5"
	"io"
	"net/http"
	"sort"
	"strings"
	"sync"
	"testing"
	"time"
)

// 夹具取值都是占位值，不是凭证、不是真实的仓库。
const (
	sdPublicRepo  = "octo/hello-public"
	sdPrivateRepo = "octo/hello-private"
	sdAtomRepo    = "octo/hello-atom"
	sdUnknownRepo = "octo/hello-unknown"

	// AtomGit 的公开仓库：接入层给的 git 地址（主机名是接入层现在取源码时用的那一个）
	sdAtomGitURL = "https://atomgit.com/" + sdAtomRepo + ".git"
	// GitHub 的公开仓库：地址前缀 + 事件里的提交号
	sdPublicURL = "https://codeload.github.com/" + sdPublicRepo + "/tar.gz/" + srcSHA

	sdTicketIssued = "task.source_ticket_issued"
	sdResultEvent  = "task.result_reported"
	// 换出来的限时下载地址里带的那段凭据：明显的占位值（与不连库的那组用例同一枚）
	sdTicketValue = "FAKE-TICKET-VALUE"
)

// 假接入层换出来的限时下载地址：主机名与路径的写法同真实的那一种，令牌是明显的占位值（与不连库的那组用例同一枚）。
var (
	sdPgTicketURL  = "https://codeload.github.com/" + sdPrivateRepo + "/legacy.tar.gz/refs/heads/main?token=" + sdTicketValue
	sdPgTicketJSON = `{"url": "` + sdPgTicketURL + `", "expires_at": "2026-12-10T09:00:00Z"}`
)

// ── 假接入层 ─────────────────────────────────────────────────────────────────

type sdAskCall struct{ repo, provider, method, path string }

type sdTicketCall struct{ repo, sha, provider, method, path string }

// sdIngress：假接入层——只应答源码直连的两条管理端点（都要求服务令牌），并记下收到的每个请求。
type sdIngress struct {
	mu      sync.Mutex
	answers map[string]*py.OD // 仓库名 → POST /v1/repos/source-direct 的应答
	askErr  error             // 非 nil：接入层连不上（问「能不能直连」时）
	asks    []sdAskCall
	tickets []sdTicketCall
	// ticket：第 n 次换地址请求（从 1 起）的应答（err 非 nil = 接入层连不上）；nil → 正常换到一个占位的地址
	ticket func(n int) (*http.Response, error)
}

func (f *sdIngress) RoundTrip(req *http.Request) (*http.Response, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	if req.Header.Get("Authorization") != "Bearer "+srcSvcToken {
		return saJSON(401, `{"detail": "invalid token"}`), nil
	}
	raw, err := io.ReadAll(req.Body)
	if err != nil {
		return nil, err
	}
	decoded, err := py.DecodeJSONOrdered(raw)
	if err != nil {
		return saJSON(422, `{"detail": "body is not JSON"}`), nil
	}
	body, _ := decoded.(*py.OD)
	if body == nil {
		return saJSON(422, `{"detail": "body is not an object"}`), nil
	}
	repo, provider := apitest.Str(body, "repo"), apitest.Str(body, "provider")
	switch {
	case req.Method == http.MethodPost && req.URL.Path == "/v1/repos/source-direct":
		if f.askErr != nil {
			return nil, f.askErr
		}
		f.asks = append(f.asks, sdAskCall{repo: repo, provider: provider, method: req.Method, path: req.URL.Path})
		answer, ok := f.answers[repo]
		if !ok {
			return saJSON(500, `{"detail": "no answer prepared for this repository"}`), nil
		}
		text, err := py.Dumps(answer)
		if err != nil {
			return nil, err
		}
		return saJSON(200, text), nil
	case req.Method == http.MethodPost && req.URL.Path == "/v1/repos/source-ticket":
		n := len(f.tickets) + 1
		f.tickets = append(f.tickets, sdTicketCall{repo: repo, sha: apitest.Str(body, "sha"), provider: provider,
			method: req.Method, path: req.URL.Path})
		if f.ticket != nil {
			return f.ticket(n)
		}
		return saJSON(200, sdPgTicketJSON), nil
	}
	return saJSON(404, `{"detail": "no route: `+req.Method+` `+req.URL.Path+`"}`), nil
}

func (f *sdIngress) setTicket(reply func(int) (*http.Response, error)) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.ticket = reply
}

func (f *sdIngress) setAskErr(err error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.askErr = err
}

func (f *sdIngress) askCalls() []sdAskCall {
	f.mu.Lock()
	defer f.mu.Unlock()
	return append([]sdAskCall(nil), f.asks...)
}

func (f *sdIngress) ticketCalls() []sdTicketCall {
	f.mu.Lock()
	defer f.mu.Unlock()
	return append([]sdTicketCall(nil), f.tickets...)
}

// sdUpstream：接入层回的一个错误应答。detail 是只有接入层才会说的原文——控制面的错误信息里不该出现它。
func sdUpstream(status int, detail string) func(int) (*http.Response, error) {
	return func(int) (*http.Response, error) { return saJSON(status, `{"detail": "`+detail+`"}`), nil }
}

// sdGitHubAnswer：接入层对 GitHub（github.com）仓库的回答。
func sdGitHubAnswer(visibility string) *py.OD {
	prefix := ""
	if visibility == "public" {
		prefix = "https://codeload.github.com/" + sdPublicRepo + "/tar.gz/"
	}
	return py.NewOD("provider", "github", "visibility", visibility, "supported", true, "method", "archive",
		"archive_url_prefix", prefix, "git_url", "")
}

// sdAnswers：四个夹具仓库的回答。
func sdAnswers() map[string]*py.OD {
	return map[string]*py.OD{
		sdPrivateRepo: sdGitHubAnswer("private"),
		sdPublicRepo:  sdGitHubAnswer("public"),
		// 公开 / 私有还不知道（仓库不存在、令牌无权看到它……）：接入层说不能直连
		sdUnknownRepo: py.NewOD("provider", "github", "visibility", "unknown", "supported", false, "method", "",
			"archive_url_prefix", "", "git_url", ""),
		// AtomGit：公开仓库用 git 取，地址是接入层自己取源码时用的那一个；平台不提供带限时凭据的地址
		sdAtomRepo: py.NewOD("provider", "atomgit", "visibility", "public", "supported", true, "method", "git",
			"archive_url_prefix", "", "git_url", sdAtomGitURL),
	}
}

// ── 夹具与小工具 ─────────────────────────────────────────────────────────────

// newSDPgEnv：验收套件的环境 + 接入层（服务令牌表里名为 ingress 的那一枚 + 接入层地址），接入层换成假服务器；
// 任务级接口认任务级凭据（与 app.go 的装配一致）。extra 是额外的环境变量。
func newSDPgEnv(t *testing.T, extra map[string]string) (*apitest.Env, *sdIngress) {
	t.Helper()
	env := map[string]string{
		"OHPCD_CONTROL_SERVICE_TOKENS": "ingress:" + srcSvcToken,
		"OHPCD_CONTROL_INGRESS_URL":    srcIngressURL,
	}
	for key, value := range extra {
		env[key] = value
	}
	e := newCIEnv(t, env)
	fake := &sdIngress{answers: sdAnswers()}
	client, err := dispatch.NewClient(srcIngressURL, srcSvcToken, fake)
	if err != nil {
		t.Fatalf("建接入层客户端：%v", err)
	}
	t.Cleanup(client.Close)
	ciOf(e).Dispatch.GetIngress = func() (dispatch.Ingress, error) { return client, nil }
	e.Svc.Credentials.TaskCredentialTTL = time.Duration(e.Svc.Settings.TaskCredentialTTLSeconds) * time.Second
	e.Srv.AuthenticateTask = e.Svc.AuthenticateTask
	return e, fake
}

// sdAsker：刷新循环要的「问接入层」的那一步，接控制面的出站客户端（同 app 包的装配：这里转一道是因为 repos
// 包不 import dispatch）。
type sdAsker struct{ calls *dispatch.Service }

func (s sdAsker) RepoSourceDirect(ctx context.Context, repo, provider string) (*repos.SourceDirectAnswer, error) {
	answer, err := s.calls.RepoSourceDirect(ctx, repo, provider)
	if err != nil {
		return nil, err
	}
	return &repos.SourceDirectAnswer{
		Provider: answer.Provider, Visibility: answer.Visibility, Supported: answer.Supported,
		Method: answer.Method, ArchiveURLPrefix: answer.ArchiveURLPrefix, GitURL: answer.GitURL,
	}, nil
}

// sdRefreshOf：接好线的刷新循环（每轮至多 batch 个仓库）。
func sdRefreshOf(e *apitest.Env, fake *sdIngress, batch int) *repos.SourceRefresh {
	e.T.Helper()
	refresh := &repos.SourceRefresh{Pool: e.DB.Pool, Ask: sdAsker{calls: ciOf(e).Dispatch}, Batch: batch}
	if err := refresh.Validate(); err != nil {
		e.T.Fatalf("刷新循环没有接好：%v", err)
	}
	return refresh
}

// sdRefreshOnce：刷新一轮，断言没有出错，返回（问了几个、记下几个、失败几个）。
func sdRefreshOnce(e *apitest.Env, fake *sdIngress) (int, int, int) {
	e.T.Helper()
	asked, refreshed, failed, err := sdRefreshOf(e, fake, 50).Once(e.Ctx)
	e.DB.Must(err)
	return asked, refreshed, failed
}

// sdRegisterRepo：登记一个仓库，返回 repo_id。
func sdRegisterRepo(e *apitest.Env, provider, fullName string) string {
	e.T.Helper()
	id, err := pgtest.Run(e.DB, func(tx pgx.Tx) (string, error) {
		repo, err := e.Svc.Registry.UpsertRepository(e.Ctx, tx, apitest.DefaultTenant, provider, fullName, "sd-test")
		if err != nil {
			return "", err
		}
		return repo.RepoID, nil
	})
	e.DB.Must(err)
	return id
}

// sdFacts：认领与换限时下载地址时读到的仓库源码直连信息（没登记过 → nil）。
func sdFacts(e *apitest.Env, provider, fullName string) *repos.SourceDirectFacts {
	e.T.Helper()
	facts, err := pgtest.Run(e.DB, func(tx pgx.Tx) (*repos.SourceDirectFacts, error) {
		return repos.SourceDirectFor(e.Ctx, tx, apitest.DefaultTenant, provider, fullName)
	})
	e.DB.Must(err)
	return facts
}

// sdRepoID：一个仓库的编号。
func sdRepoID(e *apitest.Env, provider, fullName string) string {
	e.T.Helper()
	return wgText(e, "SELECT repo_id::text FROM repositories WHERE provider = $1 AND full_name = $2", "仓库编号", provider, fullName)
}

// sdWorkerOf：登记一台认 ci.actions 的工位，讲协议 protocol（空串 = 不带 protocol_version，按 1.0），并发位 8。
func sdWorkerOf(e *apitest.Env, hostname, protocol string) *apitest.Worker {
	e.T.Helper()
	body := py.NewOD("ticket_secret", e.Ticket(8), "hostname", hostname, "os", "linux",
		"capabilities", []any{"linux", "shell"}, "max_concurrent_tasks", apitest.Num(8),
		"version", "sd-test", "isolation_level", "strong", "task_types", []any{runs.TaskType})
	if protocol != "" {
		body.Set("protocol_version", protocol)
	}
	data := apitest.OD(e.T, e.OK(e.Call(http.MethodPost, "/v1/runners/register", nil, body), 200), "登记的应答")
	return &apitest.Worker{Env: e, WorkerID: apitest.Str(data, "worker_id"), Token: apitest.Str(data, "worker_token"),
		Hostname: hostname, Isolation: "strong"}
}

// sdDefaultGroup：把租户的默认组（不指定组的工位都进它）的源码直连开关改成 on。
func sdDefaultGroup(e *apitest.Env, on bool) {
	e.T.Helper()
	var id string
	for _, group := range wgListGroups(e) {
		if apitest.Val(group, "is_default") == true {
			id = apitest.Str(group, "group_id")
		}
	}
	if id == "" {
		e.T.Fatalf("租户还没有默认组（工位登记时才建）")
	}
	changed := apitest.OD(e.T, e.OK(e.Call(http.MethodPatch, wgBase+"/"+id, e.UserHeaders(apitest.Admin),
		py.NewOD("source_direct", on)), 200), "改后的组")
	apitest.Want(e.T, "默认组的源码直连开关", apitest.Val(changed, "source_direct"), on)
}

// sdNewRun：建一个在 fullName 这个仓库上、由推送事件触发的 run（仓库随之登记），再把仓库的源码直连信息刷新一遍。
func sdNewRun(e *apitest.Env, fake *sdIngress, provider, fullName string) {
	e.T.Helper()
	sdNewRunEvent(e, fake, provider, fullName, srcPush)
}

// sdNewRunEvent：同 sdNewRun，事件由 event 给（合并请求等）。
func sdNewRunEvent(e *apitest.Env, fake *sdIngress, provider, fullName string, event func(string) *py.OD) {
	e.T.Helper()
	tag := strings.ReplaceAll(pgtest.NewIDOrPanic(), "-", "")[:8]
	runNew(e, event("d-sd-"+tag), srcCheckout, nil, py.NewOD("repo", py.NewOD("provider", provider, "full_name", fullName)))
	sdRefreshOnce(e, fake)
}

// sdClaim：工位认领一个任务，返回认领应答的 data 与解析出来的任务（没领到即测试失败）。
func sdClaim(e *apitest.Env, w *apitest.Worker) (*py.OD, *apitest.Claimed) {
	e.T.Helper()
	r := w.ClaimRaw()
	data := apitest.OD(e.T, e.OK(r, 200), "认领应答")
	c := e.ParseClaim(r)
	if c == nil {
		e.T.Fatalf("工位 %s 应当领到任务，却没领到", w.Hostname)
	}
	return data, c
}

// sdClaimData：同 sdClaim，只要认领应答的 data（核对应答里有没有 source 的用例用）。
func sdClaimData(e *apitest.Env, w *apitest.Worker) *py.OD {
	e.T.Helper()
	data, _ := sdClaim(e, w)
	return data
}

// sdHeld：建一个由推送事件触发的 run（仓库随之登记并刷新），让工位 w 认领它的作业。
func sdHeld(e *apitest.Env, fake *sdIngress, w *apitest.Worker, provider, fullName string) *apitest.Claimed {
	e.T.Helper()
	return sdHeldEvent(e, fake, w, provider, fullName, srcPush)
}

func sdHeldEvent(e *apitest.Env, fake *sdIngress, w *apitest.Worker, provider, fullName string, event func(string) *py.OD) *apitest.Claimed {
	e.T.Helper()
	sdNewRunEvent(e, fake, provider, fullName, event)
	_, c := sdClaim(e, w)
	return c
}

// sdTicket：以工位的身份给这条任务换限时下载地址。
func sdTicket(e *apitest.Env, c *apitest.Claimed, headers map[string]string) apitest.Resp {
	e.T.Helper()
	return e.Send(http.MethodPost, "/v1/runners/tasks/"+c.TaskID+"/source-ticket", headers, nil, "")
}

// sdIssued：一条任务的审计链上「签发」事件的载荷原文（库里存的 JSON），以及它们的条数。
func sdIssuedTexts(e *apitest.Env, taskID string) []string {
	e.T.Helper()
	rows := e.Values("SELECT payload::text FROM audit_events WHERE chain_id = $1 AND event_type = $2 ORDER BY seq",
		taskID, sdTicketIssued)
	out := make([]string, 0, len(rows))
	for _, row := range rows {
		out = append(out, row[0].(string))
	}
	return out
}

// sdShape：一份应答的形状——对象的键序原样保留，数组看次序，叶子值只看类型（任务号、租约这些每条任务都不同，
// 不比它们的值）。两份应答的形状相同 = 键与键序逐层相同、只在叶子值上可能不同。
func sdShape(v any) string {
	switch x := v.(type) {
	case *py.OD:
		parts := make([]string, 0, len(x.Keys))
		for _, key := range x.Keys {
			parts = append(parts, key+": "+sdShape(x.Vals[key]))
		}
		return "{" + strings.Join(parts, ", ") + "}"
	case []any:
		parts := make([]string, 0, len(x))
		for _, item := range x {
			parts = append(parts, sdShape(item))
		}
		return "[" + strings.Join(parts, ", ") + "]"
	case string:
		return "string"
	case json.Number:
		return "number"
	}
	return fmt.Sprintf("%T", v)
}

// sdWhyNoSource：认领应答里应当有 source 却没有时，把决策用到的几项打出来（哪一条没成立一目了然）。
func sdWhyNoSource(e *apitest.Env, w *apitest.Worker, taskID string) {
	e.T.Helper()
	id := pgtest.MustUUID(e.T, taskID)
	e.T.Logf("工位行（协议次版本、所在组、所在组的开关）：%v", e.Values(`SELECT w.protocol_minor, w.worker_group_id::text,
		COALESCE(g.source_direct, FALSE) FROM workers w LEFT JOIN worker_groups g ON g.group_id = w.worker_group_id
		WHERE w.worker_id = $1`, pgtest.MustUUID(e.T, w.WorkerID)))
	e.T.Logf("总开关：%t；接入层已配置：%t", ciOf(e).SourceDirect, ciOf(e).Dispatch.IngressConfigured())
	e.T.Logf("任务里的 job.source：%s；事件名：%q",
		fmt.Sprint(e.Scalar("SELECT (payload->'job'->'source')::text FROM tasks WHERE task_id = $1", id)),
		fmt.Sprint(e.Scalar("SELECT payload->'job'->'context'->'github'->>'event_name' FROM tasks WHERE task_id = $1", id)))
	e.T.Logf("仓库行：%v", e.Values(`SELECT provider, full_name, visibility, source_supported, source_method, source_archive_prefix,
		visibility_checked_at::text FROM repositories`))
}

// sdWithout：去掉一个键之后的对象（其余键序不变）。
func sdWithout(od *py.OD, drop string) *py.OD {
	out := py.NewOD()
	for _, key := range od.Keys {
		if key != drop {
			out.Set(key, od.Vals[key])
		}
	}
	return out
}

// ═════════════════════════════════════════════════════════════
// 仓库登记表：记下接入层的回答，并定时刷新
// ═════════════════════════════════════════════════════════════

func TestSDPg1_RepositoriesRememberWhatTheIngressAnswered(t *testing.T) {
	e, fake := newSDPgEnv(t, nil)
	fake.answers = sdAnswers()

	// 登记一个新仓库会叫醒刷新循环（事务提交之后才叫）；仓库早就在了时不叫
	wake := control.SourceRefreshWake()
	drain := func() {
		select {
		case <-wake:
		default:
		}
	}
	expectWake := func(what string) {
		t.Helper()
		select {
		case <-wake:
		case <-time.After(10 * time.Second):
			t.Errorf("%s：没有叫醒刷新循环", what)
		}
	}
	drain()
	public := sdRegisterRepo(e, "github", sdPublicRepo)
	expectWake("登记新仓库之后")
	drain()
	sdRegisterRepo(e, "github", sdPublicRepo)
	select {
	case <-wake:
		t.Error("仓库没有新登记时不应再叫醒刷新循环")
	case <-time.After(300 * time.Millisecond):
	}
	private := sdRegisterRepo(e, "github", sdPrivateRepo)
	unknown := sdRegisterRepo(e, "github", sdUnknownRepo)
	// 信号只留一份、不叠加：连着登记两个，叫醒一次
	expectWake("又登记了新仓库之后")

	// 还没问过：几列都是空的，认领时读到的是「不知道、不能直连」
	for _, what := range []struct{ id, name string }{{public, sdPublicRepo}, {private, sdPrivateRepo}, {unknown, sdUnknownRepo}} {
		apitest.Want(t, what.name+"：还没问过的仓库", e.Values(
			"SELECT visibility IS NULL, visibility_checked_at IS NULL, source_supported IS NULL FROM repositories WHERE repo_id = $1",
			pgtest.MustUUID(t, what.id)), [][]any{{true, true, true}})
		facts := sdFacts(e, "github", what.name)
		if facts == nil || facts.RepoID != what.id || facts.Visibility != "" || facts.Supported || facts.Method != "" {
			t.Errorf("%s：还没问过时应读到「不知道、不能直连」，得到 %+v", what.name, facts)
		}
	}
	if sdFacts(e, "github", "octo/never-registered") != nil {
		t.Error("没登记过的仓库不该有源码直连信息")
	}

	// 一轮至多问一批（这里一批一个）：从没问过的按仓库名排在前面的先问
	slow := sdRefreshOf(e, fake, 1)
	for _, name := range []string{sdPrivateRepo, sdPublicRepo, sdUnknownRepo} {
		asked, refreshed, failed, err := slow.Once(e.Ctx)
		if err != nil || asked != 1 || refreshed != 1 || failed != 0 {
			t.Fatalf("一批一个的一轮：问了 %d、记下 %d、失败 %d（%v），应为 1、1、0", asked, refreshed, failed, err)
		}
		calls := fake.askCalls()
		if last := calls[len(calls)-1]; last.repo != name || last.provider != "github" ||
			last.method != http.MethodPost || last.path != "/v1/repos/source-direct" {
			t.Errorf("接入层收到的是 %+v，应为 POST /v1/repos/source-direct 问 %s", last, name)
		}
	}
	if asked, refreshed, failed, _ := slow.Once(e.Ctx); asked != 0 || refreshed != 0 || failed != 0 {
		t.Errorf("都问过之后不该再问：问了 %d、记下 %d、失败 %d", asked, refreshed, failed)
	}

	// 问到的答案记在仓库行上；公开 / 私有还不知道的，这一列留空
	apitest.Want(t, "公开仓库的记录", e.Values(`SELECT visibility, source_supported, source_method, source_archive_prefix, source_git_url,
		visibility_checked_at > now() - interval '1 hour' FROM repositories WHERE repo_id = $1`, pgtest.MustUUID(t, public)),
		[][]any{{"public", true, "archive", "https://codeload.github.com/" + sdPublicRepo + "/tar.gz/", "", true}})
	apitest.Want(t, "私有仓库的记录", e.Values(`SELECT visibility, source_supported, source_method, source_archive_prefix, source_git_url,
		visibility_checked_at > now() - interval '1 hour' FROM repositories WHERE repo_id = $1`, pgtest.MustUUID(t, private)),
		[][]any{{"private", true, "archive", "", "", true}})
	apitest.Want(t, "公开 / 私有还不知道的仓库的记录", e.Values(`SELECT visibility, source_supported, source_method, source_archive_prefix, source_git_url,
		visibility_checked_at > now() - interval '1 hour' FROM repositories WHERE repo_id = $1`, pgtest.MustUUID(t, unknown)),
		[][]any{{nil, false, "", "", "", true}})
	facts := sdFacts(e, "github", sdPublicRepo)
	if facts == nil || facts.Visibility != "public" || !facts.Supported || facts.Method != "archive" ||
		facts.ArchiveURLPrefix != "https://codeload.github.com/"+sdPublicRepo+"/tar.gz/" {
		t.Errorf("公开仓库读出来的源码直连信息不对：%+v", facts)
	}

	// 24 小时内不再问；把公开仓库的上次询问时间拨回 25 小时前，它才再次被问（接入层这时说它是私有的）
	rewind := func() {
		e.Exec("UPDATE repositories SET visibility_checked_at = now() - interval '25 hours' WHERE repo_id = $1",
			pgtest.MustUUID(t, public))
	}
	rewind()
	fake.mu.Lock()
	fake.answers[sdPublicRepo] = sdGitHubAnswer("private")
	fake.mu.Unlock()
	if asked, refreshed, failed := sdRefreshOnce(e, fake); asked != 1 || refreshed != 1 || failed != 0 {
		t.Fatalf("到期的只有一个仓库：问了 %d、记下 %d、失败 %d，应为 1、1、0", asked, refreshed, failed)
	}
	if calls := fake.askCalls(); calls[len(calls)-1].repo != sdPublicRepo {
		t.Errorf("这一轮只该问到期的那一个仓库，接入层最后收到的是 %+v", calls[len(calls)-1])
	}
	if facts := sdFacts(e, "github", sdPublicRepo); facts == nil || facts.Visibility != "private" {
		t.Errorf("刷新之后应当按接入层新的回答记（私有），得到 %+v", facts)
	}

	// 问不到时上一次的答案原样留着：接入层连不上
	rewind()
	fake.setAskErr(errors.New("占位：接入层连不上"))
	if asked, refreshed, failed := sdRefreshOnce(e, fake); asked != 1 || refreshed != 0 || failed != 1 {
		t.Fatalf("接入层连不上：问了 %d、记下 %d、失败 %d，应为 1、0、1", asked, refreshed, failed)
	}
	if facts := sdFacts(e, "github", sdPublicRepo); facts == nil || facts.Visibility != "private" || !facts.Supported {
		t.Errorf("问不到时应当保留上一次的答案，得到 %+v", facts)
	}
	// 上次询问的时间也没有动（所以它还是到期的，之后会再问）
	apitest.Want(t, "问不到时上次询问时间不变", e.Values(
		"SELECT visibility_checked_at < now() - interval '24 hours' FROM repositories WHERE repo_id = $1",
		pgtest.MustUUID(t, public)), [][]any{{true}})

	// 接入层恢复之后补上
	fake.setAskErr(nil)
	if asked, refreshed, failed := sdRefreshOnce(e, fake); asked != 1 || refreshed != 1 || failed != 0 {
		t.Fatalf("接入层恢复之后：问了 %d、记下 %d、失败 %d，应为 1、1、0", asked, refreshed, failed)
	}
	apitest.Want(t, "补上之后上次询问时间是新的", e.Values(
		"SELECT visibility_checked_at > now() - interval '1 hour' FROM repositories WHERE repo_id = $1",
		pgtest.MustUUID(t, public)), [][]any{{true}})
}

// ═════════════════════════════════════════════════════════════
// 工位组的开关
// ═════════════════════════════════════════════════════════════

func TestSDPg2_TheGroupSwitchIsOffUntilAnAdminTurnsItOn(t *testing.T) {
	e, _ := newSDPgEnv(t, nil)
	admin := e.UserHeaders(apitest.Admin)
	patch := func(group *py.OD, over *py.OD) apitest.Resp {
		return e.Call(http.MethodPatch, wgBase+"/"+apitest.Str(group, "group_id"), admin, over)
	}

	// 建组时不给：关；给了就照给的记
	off := wgAddGroup(e, "Relay only", nil)
	apitest.Want(t, "不带 source_direct 建的组", apitest.Val(off, "source_direct"), false)
	on := wgAddGroup(e, "Direct", py.NewOD("source_direct", true))
	apitest.Want(t, "带 source_direct 建的组", apitest.Val(on, "source_direct"), true)
	apitest.Want(t, "库里的列", e.Scalar("SELECT source_direct FROM worker_groups WHERE group_id = $1",
		pgtest.MustUUID(t, apitest.Str(on, "group_id"))), true)
	for _, group := range wgListGroups(e) {
		apitest.Want(t, "列表里的 "+apitest.Str(group, "name"), apitest.Val(group, "source_direct"),
			apitest.Str(group, "group_id") == apitest.Str(on, "group_id"))
	}
	shown := apitest.OD(t, e.OK(wgGet(e, wgBase+"/"+apitest.Str(on, "group_id"), admin), 200), "工位组详情")
	apitest.Want(t, "详情里的开关", apitest.Val(shown, "source_direct"), true)

	// 改组：打开、关上；没给这一项时保持不变
	apitest.Want(t, "打开", apitest.Val(apitest.OD(t, e.OK(patch(off, py.NewOD("source_direct", true)), 200), "改后的组"), "source_direct"), true)
	apitest.Want(t, "没给这一项时保持不变", apitest.Val(apitest.OD(t, e.OK(patch(off, py.NewOD("description", "构建机")), 200), "改后的组"), "source_direct"), true)
	apitest.Want(t, "null 等于没给", apitest.Val(apitest.OD(t, e.OK(patch(off, py.NewOD("source_direct", nil)), 200), "改后的组"), "source_direct"), true)
	apitest.Want(t, "关上", apitest.Val(apitest.OD(t, e.OK(patch(off, py.NewOD("source_direct", false)), 200), "改后的组"), "source_direct"), false)
	// 改组时开关从什么改成什么，记在系统链的改组事件里（changes.source_direct）；没改的那次不带这一项
	changes := make([]string, 0, 4)
	for _, event := range wgGroupEvents(e) {
		if change := apitest.OptOD(apitest.OptOD(event, "payload"), "changes"); change != nil {
			if _, has := change.Get("source_direct"); has {
				text, err := py.Dumps(apitest.Val(change, "source_direct"))
				if err != nil {
					t.Fatalf("changes.source_direct 编不成 JSON：%v", err)
				}
				changes = append(changes, text)
			}
		}
	}
	apitest.Want(t, "改组事件里记下的开关变化", changes, []string{`[false,true]`, `[true,false]`})

	// 不是布尔值 → 422，开关不变
	for _, bad := range []any{"yes", "false", apitest.Num(1), []any{true}} {
		e.Fail(patch(on, py.NewOD("source_direct", bad)), 422, "validation_error")
	}
	apitest.Want(t, "被拒绝的改动不留痕", e.Scalar("SELECT source_direct FROM worker_groups WHERE group_id = $1",
		pgtest.MustUUID(t, apitest.Str(on, "group_id"))), true)

	// 工位所在组的开关：认领时读的就是它；默认组（不指定组的工位进的）是关的
	inGroup := wgJoin(e, "sd-host-group", apitest.Str(on, "group_id"), 1)
	apitest.Want(t, "打开了开关的组里的工位", sdGroupSwitch(e, inGroup), true)
	inDefault := e.RegisterWorker("sd-host-default")
	apitest.Want(t, "默认组里的工位", sdGroupSwitch(e, inDefault), false)
}

// sdGroupSwitch：这台工位所在组的源码直连开关（认领时读的那一条语句）。
func sdGroupSwitch(e *apitest.Env, w *apitest.Worker) bool {
	e.T.Helper()
	on, err := pgtest.Run(e.DB, func(tx pgx.Tx) (bool, error) {
		return worker_groups.WorkerSourceDirect(e.Ctx, tx, w.WorkerID)
	})
	e.DB.Must(err)
	return on
}

// ═════════════════════════════════════════════════════════════
// 认领应答里的 source
// ═════════════════════════════════════════════════════════════

// 讲 1.2 的工位只有在全部条件都成立时才在认领应答里拿到 source；讲 1.1 的工位领同一类任务永远没有。条件不满足时
// 应答与老工位的应答同一个形状（没有 source 这个键）。
func TestSDPg3_TheClaimCarriesSourceOnlyWhenEverythingAllowsIt(t *testing.T) {
	e, fake := newSDPgEnv(t, nil)
	new12 := sdWorkerOf(e, "sd-w-12", "1.2")
	old11 := sdWorkerOf(e, "sd-w-11", "1.1")
	source := func(data *py.OD) *py.OD { return apitest.OptOD(data, "source") }

	// 老工位的应答是基准：没有 source
	sdNewRun(e, fake, "github", sdPublicRepo)
	baseline := sdClaimData(e, old11)
	if _, has := baseline.Get("source"); has {
		t.Fatalf("讲 1.1 的工位的认领应答里不该有 source：%s", py.Repr(baseline))
	}
	// 工位组的开关缺省是关的：讲 1.2 的工位也没有
	sdNewRun(e, fake, "github", sdPublicRepo)
	apitest.Want(t, "组开关关着时的认领应答", sdShape(sdClaimData(e, new12)), sdShape(baseline))

	// 打开默认组的开关
	sdDefaultGroup(e, true)
	sdNewRun(e, fake, "github", sdPublicRepo)
	direct, held := sdClaim(e, new12)
	if source(direct) == nil {
		sdWhyNoSource(e, new12, held.TaskID)
		t.Fatal("组开关打开之后，讲 1.2 的工位领公开仓库的推送任务，认领应答里应当有 source")
	}
	apitest.Want(t, "公开仓库的 source", source(direct), apitest.JSON(t, `{"mode": "direct", "provider": "github", "method": "archive",
		"url": "`+sdPublicURL+`", "fallback": "relay"}`))
	// source 是与 grants 并列的顶层字段，排在最后；除了它，应答的其余部分与老工位的同一个形状
	if keys := direct.Keys; keys[len(keys)-1] != "source" {
		t.Errorf("认领应答的键序是 %v，source 应在最后", keys)
	}
	apitest.Want(t, "去掉 source 之后的认领应答", sdShape(sdWithout(direct, "source")), sdShape(baseline))

	// 讲 1.1 的工位领同一类任务（同一个仓库、同一种事件、同一个组）：仍然没有 source
	sdNewRun(e, fake, "github", sdPublicRepo)
	apitest.Want(t, "讲 1.1 的工位的认领应答", sdShape(sdClaimData(e, old11)), sdShape(baseline))

	// AtomGit 的公开仓库：git 取法，地址是接入层给的那一个（主机名 atomgit.com）
	sdNewRun(e, fake, "atomgit", sdAtomRepo)
	apitest.Want(t, "AtomGit 公开仓库的 source", source(sdClaimData(e, new12)), apitest.JSON(t, `{"mode": "direct", "provider": "atomgit",
		"method": "git", "url": "`+sdAtomGitURL+`", "fallback": "relay"}`))

	// GitHub 的私有仓库：给直连但不给地址（工位换限时地址）
	sdNewRun(e, fake, "github", sdPrivateRepo)
	apitest.Want(t, "私有仓库的 source", source(sdClaimData(e, new12)), apitest.JSON(t,
		`{"mode": "direct", "provider": "github", "method": "archive", "fallback": "relay"}`))

	// 公开 / 私有还不知道（接入层说不能直连）：没有 source
	sdNewRun(e, fake, "github", sdUnknownRepo)
	apitest.Want(t, "公开 / 私有还不知道的仓库", sdShape(sdClaimData(e, new12)), sdShape(baseline))

	// 合并请求触发的作业：提交可能在 fork 上，一律经控制面转发。任务描述随事件不同（合并请求的事件体是另一个形状），
	// 所以这里只比认领应答的顶层键：与老工位的应答相同，没有 source
	sdNewRunEvent(e, fake, "github", sdPublicRepo, srcPull)
	pull := sdClaimData(e, new12)
	if _, has := pull.Get("source"); has {
		t.Errorf("合并请求触发的作业，认领应答里不该有 source：%s", py.Repr(apitest.OptOD(pull, "source")))
	}
	apitest.Want(t, "合并请求触发的作业：认领应答的顶层键", strings.Join(pull.Keys, ","), strings.Join(baseline.Keys, ","))
}

// 总开关关着（OHPCD_CONTROL_SOURCE_DIRECT=0）时，组开关打开、仓库能直连、工位讲 1.2，也一律回到转发。
// 只有值恰好是 0 才算关：false、off 都算开。
func TestSDPg3B_TheMasterSwitchTurnsEverythingBackToRelay(t *testing.T) {
	for _, c := range []struct {
		value  string
		direct bool
	}{
		{"0", false},
		{"false", true},
		{"off", true},
	} {
		e, fake := newSDPgEnv(t, map[string]string{"OHPCD_CONTROL_SOURCE_DIRECT": c.value})
		w := sdWorkerOf(e, "sd-w-switch", "1.2")
		sdDefaultGroup(e, true)
		sdNewRun(e, fake, "github", sdPublicRepo)
		data := sdClaimData(e, w)
		if _, has := data.Get("source"); has != c.direct {
			t.Errorf("OHPCD_CONTROL_SOURCE_DIRECT=%q：认领应答里有没有 source = %t，应为 %t", c.value, has, c.direct)
		}
	}
}

// ═════════════════════════════════════════════════════════════
// 换限时下载地址
// ═════════════════════════════════════════════════════════════

// 私有仓库的作业：工位带着任务来，换到接入层给的地址；审计链上记一条「签发」，载荷里没有地址。
func TestSDPg4_APrivateRepositoryGetsItsAddressPerTask(t *testing.T) {
	e, fake := newSDPgEnv(t, nil)
	w := sdWorkerOf(e, "sd-w-ticket", "1.2")
	sdDefaultGroup(e, true)
	// 认领应答里给了直连、但没有地址——所以工位才来换
	sdNewRun(e, fake, "github", sdPrivateRepo)
	claim, c := sdClaim(e, w)
	apitest.Want(t, "认领应答里的 source", apitest.OptOD(claim, "source"), apitest.JSON(t,
		`{"mode": "direct", "provider": "github", "method": "archive", "fallback": "relay"}`))

	// 没有凭据 → 401；栅栏请求头不对 → 409；任务号不是 UUID → 422。这些都不去问接入层
	e.Fail(sdTicket(e, c, nil), 401, "auth_required")
	wrong := c.Fencing + 1
	e.Fail(sdTicket(e, c, w.FencedHeaders(wrong)), 409, "fencing_conflict")
	e.Fail(e.Send(http.MethodPost, "/v1/runners/tasks/not-a-uuid/source-ticket", w.FencedHeaders(c.Fencing), nil, ""),
		422, "validation_error")
	if n := len(fake.ticketCalls()); n != 0 {
		t.Fatalf("被拒绝的请求不该去问接入层，接入层却收到了 %d 个", n)
	}

	// 换到地址
	data := apitest.OD(t, e.OK(sdTicket(e, c, w.FencedHeaders(c.Fencing)), 200), "换限时下载地址")
	apitest.Want(t, "换限时下载地址的应答", data, apitest.JSON(t, `{"method": "archive", "url": "`+sdPgTicketURL+`",
		"expires_at": "2026-12-10T09:00:00Z", "fallback": "relay"}`))

	// 控制面回调接入层：POST /v1/repos/source-ticket，仓库、提交号、平台
	calls := fake.ticketCalls()
	if len(calls) != 1 {
		t.Fatalf("接入层应当收到 1 个换地址请求，收到 %d 个", len(calls))
	}
	apitest.Want(t, "接入层收到的换地址请求", calls[0], sdTicketCall{repo: sdPrivateRepo, sha: srcSHA, provider: "github",
		method: http.MethodPost, path: "/v1/repos/source-ticket"})

	// 审计：恰一条 task.source_ticket_issued，操作人是这台工位，载荷只有仓库编号、取法与有效期
	events := runTaskEvents(e, c.TaskID, sdTicketIssued)
	if len(events) != 1 {
		t.Fatalf("任务链上应恰有一条 %s，得到 %d 条", sdTicketIssued, len(events))
	}
	apitest.Want(t, "签发事件的操作人", apitest.Str(events[0], "actor"), "worker:"+w.WorkerID)
	apitest.Want(t, "签发事件的载荷", apitest.OptOD(events[0], "payload"), apitest.JSON(t, `{"repo_id": "`+sdRepoID(e, "github", sdPrivateRepo)+
		`", "method": "archive", "expires_at": "2026-12-10T09:00:00Z"}`))
	// 地址（令牌那一段、主机名）不出现在这条任务的任何一条审计事件里
	for _, text := range sdAuditTexts(e, c.TaskID) {
		for _, secret := range []string{sdTicketValue, "codeload.github.com", "token=", sdPrivateRepo + "/legacy"} {
			if strings.Contains(text, secret) {
				t.Errorf("审计事件里出现了不该记的内容（第 %d 条事件里有一段 %d 个字符的地址片段）", len(secret), len(text))
			}
		}
	}
	// 整条任务链校验得过
	if verified := e.ChainVerify(c.TaskID); apitest.Val(verified, "ok") != true {
		t.Errorf("记了签发事件之后任务链应当完整：%s", py.Repr(verified))
	}
}

// sdAuditTexts：一条任务链上全部事件的载荷原文与操作人（查「有没有把地址记进去」）。
func sdAuditTexts(e *apitest.Env, taskID string) []string {
	e.T.Helper()
	rows := e.Values("SELECT actor || ' ' || payload::text FROM audit_events WHERE chain_id = $1 ORDER BY seq", taskID)
	out := make([]string, 0, len(rows))
	for _, row := range rows {
		out = append(out, row[0].(string))
	}
	return out
}

// 这条任务此刻不该按直连处理 → 409 source_mode_conflict；不是这个工位的任务 → 409 fencing_conflict。两种都不问接入层。
func TestSDPg4B_TheTaskEndpointRefusesWhenTheTaskIsNotMeantToFetchDirectly(t *testing.T) {
	e, fake := newSDPgEnv(t, nil)
	w := sdWorkerOf(e, "sd-w-refuse", "1.2")
	sdDefaultGroup(e, true)
	private := sdHeld(e, fake, w, "github", sdPrivateRepo)
	public := sdHeld(e, fake, w, "github", sdPublicRepo)
	asked := func() int { return len(fake.ticketCalls()) }

	// 公开仓库的作业：地址已经在认领应答里给了，不必换
	e.Fail(sdTicket(e, public, w.FencedHeaders(public.Fencing)), 409, ciapi.CodeSourceModeConflict)
	// 合并请求触发的作业：一律经控制面转发
	pull := sdHeldEvent(e, fake, w, "github", sdPublicRepo, srcPull)
	e.Fail(sdTicket(e, pull, w.FencedHeaders(pull.Fencing)), 409, ciapi.CodeSourceModeConflict)
	// 不是 CI 作业的任务
	plain := e.RegisterWorker("sd-w-plain")
	e.Submit(nil, nil)
	wish := runClaimAny(t, plain)
	e.Fail(sdTicket(e, wish, plain.FencedHeaders(wish.Fencing)), 409, ciapi.CodeSourceModeConflict)
	// 工位组的开关关了；总开关关了
	sdDefaultGroup(e, false)
	e.Fail(sdTicket(e, private, w.FencedHeaders(private.Fencing)), 409, ciapi.CodeSourceModeConflict)
	sdDefaultGroup(e, true)
	ciOf(e).SourceDirect = false
	e.Fail(sdTicket(e, private, w.FencedHeaders(private.Fencing)), 409, ciapi.CodeSourceModeConflict)
	ciOf(e).SourceDirect = true
	// 别的工位、错的栅栏代数：任务不在这个工位手上
	other := sdWorkerOf(e, "sd-w-other", "1.2")
	e.Fail(sdTicket(e, private, other.FencedHeaders(private.Fencing)), 409, "fencing_conflict")
	wrong := private.Fencing + 1
	e.Fail(sdTicket(e, private, w.FencedHeaders(wrong)), 409, "fencing_conflict")
	// 任务跑完离开工位之后
	runFinish(e, w, public)
	e.Fail(sdTicket(e, public, w.FencedHeaders(public.Fencing)), 409, "fencing_conflict")
	if n := asked(); n != 0 {
		t.Fatalf("这些请求都不该去问接入层，接入层却收到了 %d 个", n)
	}
	// 恢复之后同一条任务又能换了
	e.OK(sdTicket(e, private, w.FencedHeaders(private.Fencing)), 200)
	if n := asked(); n != 1 {
		t.Errorf("接入层应当收到 1 个换地址请求，收到 %d 个", n)
	}
	apitest.Want(t, "被拒绝的那些请求不留审计", len(sdIssuedTexts(e, public.TaskID))+len(sdIssuedTexts(e, pull.TaskID))+
		len(sdIssuedTexts(e, wish.TaskID)), 0)
}

// 接入层换不到地址 → 502 upstream_error（文案是控制面自己的，不带接入层的原文、不带地址）；控制面没有配置接入层 → 503。
// 这些都不记审计。
func TestSDPg4C_UpstreamFailuresAreReportedWithoutTheirDetails(t *testing.T) {
	e, fake := newSDPgEnv(t, nil)
	w := sdWorkerOf(e, "sd-w-upstream", "1.2")
	sdDefaultGroup(e, true)
	c := sdHeld(e, fake, w, "github", sdPrivateRepo)
	secrets := []string{"FAKE-UPSTREAM-DETAIL", sdTicketValue, "codeload.github.com", "evil.example", "user:pass"}

	want502 := func(what string) {
		t.Helper()
		errPart := e.Fail(sdTicket(e, c, w.FencedHeaders(c.Fencing)), 502, ciapi.CodeUpstreamError)
		message := apitest.Str(errPart, "message")
		for _, secret := range secrets {
			if strings.Contains(message, secret) {
				t.Errorf("%s：错误信息里出现了不该出现的内容（%q）", what, secret)
			}
		}
	}
	// 接入层回错误（托管平台限流、接入层内部出错）
	for _, c := range []struct {
		what   string
		status int
		detail string
	}{{"托管平台限流", 429, "FAKE-UPSTREAM-DETAIL rate limited"}, {"接入层内部出错", 500, "FAKE-UPSTREAM-DETAIL boom"},
		{"提交不存在", 404, "FAKE-UPSTREAM-DETAIL no such commit"}} {
		fake.setTicket(sdUpstream(c.status, c.detail))
		want502(c.what)
	}
	// 接入层连不上
	fake.setTicket(func(int) (*http.Response, error) { return nil, errors.New("占位：连接被重置") })
	want502("接入层连不上")
	// 换来的地址不能交给工位：主机名不在工位的允许名单里、不是 https、带着用户名口令；应答的形状不对
	for i, body := range []string{
		`{"url": "https://evil.example/octo/hello-private.tar.gz?token=` + sdTicketValue + `", "expires_at": "2026-12-10T09:00:00Z"}`,
		`{"url": "http://codeload.github.com/octo/hello-private/legacy.tar.gz?token=` + sdTicketValue + `", "expires_at": "2026-12-10T09:00:00Z"}`,
		`{"url": "https://user:pass@` + `codeload.github.com/octo/hello-private/legacy.tar.gz", "expires_at": "2026-12-10T09:00:00Z"}`,
		`{"url": "", "expires_at": "2026-12-10T09:00:00Z"}`,
		`{"url": "https://codeload.github.com/octo/hello-private/legacy.tar.gz?token=` + sdTicketValue + `"}`,
		`not json`,
	} {
		fake.setTicket(func(int) (*http.Response, error) { return saJSON(200, body), nil })
		want502(fmt.Sprintf("第 %d 个不能交给工位的地址", i+1))
	}
	if n := len(sdIssuedTexts(e, c.TaskID)); n != 0 {
		t.Errorf("换不到地址时不该记签发事件，任务链上有 %d 条", n)
	}

	// 控制面没有配置接入层：503（这条任务是在配着接入层的时候认领的，所以作业里 source 是可用的）
	calls := ciOf(e).Dispatch
	savedConfig, savedGet := calls.Config, calls.GetIngress
	calls.Config = &dispatch.Config{IngressServiceName: calls.Config.IngressServiceName}
	calls.GetIngress = nil
	e.Fail(sdTicket(e, c, w.FencedHeaders(c.Fencing)), 503, dispatch.CodeIngressNotConfigured)
	calls.Config, calls.GetIngress = savedConfig, savedGet

	// 接入层恢复正常之后，同一条任务能换到
	fake.setTicket(nil)
	e.OK(sdTicket(e, c, w.FencedHeaders(c.Fencing)), 200)
	apitest.Want(t, "签发事件的条数", len(sdIssuedTexts(e, c.TaskID)), 1)
}

// 每条任务至多换 20 次：第 21 次回 429，不再去打扰接入层；多个请求同时到时，换得到的恰好 20 个。
func TestSDPg4D_ATaskGetsAtMostTwentyAddresses(t *testing.T) {
	e, fake := newSDPgEnv(t, nil)
	w := sdWorkerOf(e, "sd-w-many", "1.2")
	sdDefaultGroup(e, true)
	first := sdHeld(e, fake, w, "github", sdPrivateRepo)
	second := sdHeld(e, fake, w, "github", sdPrivateRepo)

	for i := 1; i <= ciapi.SourceTicketLimit; i++ {
		e.OK(sdTicket(e, first, w.FencedHeaders(first.Fencing)), 200)
	}
	e.Fail(sdTicket(e, first, w.FencedHeaders(first.Fencing)), 429, ciapi.CodeSourceTicketLimit)
	if n := len(fake.ticketCalls()); n != ciapi.SourceTicketLimit {
		t.Errorf("到了上限的请求不该再问接入层：接入层收到 %d 个，应为 %d 个", n, ciapi.SourceTicketLimit)
	}
	apitest.Want(t, "第一条任务的签发事件", len(sdIssuedTexts(e, first.TaskID)), ciapi.SourceTicketLimit)

	// 另一条任务：30 个请求同时到
	const concurrent = 30
	results := make(chan apitest.Resp, concurrent)
	for range concurrent {
		go func() { results <- sdTicket(e, second, w.FencedHeaders(second.Fencing)) }()
	}
	var ok, limited, other int
	for range concurrent {
		r := <-results
		switch {
		case r.Status == 200:
			ok++
		case r.Status == 429 && tcrErrorCode(r) == ciapi.CodeSourceTicketLimit:
			limited++
		default:
			other++
		}
	}
	if ok != ciapi.SourceTicketLimit || limited != concurrent-ciapi.SourceTicketLimit || other != 0 {
		t.Errorf("同时到的 %d 个请求：换到 %d 个、到上限 %d 个、别的 %d 个；应为 %d、%d、0", concurrent, ok, limited, other,
			ciapi.SourceTicketLimit, concurrent-ciapi.SourceTicketLimit)
	}
	apitest.Want(t, "第二条任务的签发事件", len(sdIssuedTexts(e, second.TaskID)), ciapi.SourceTicketLimit)
	for _, c := range []*apitest.Claimed{first, second} {
		if verified := e.ChainVerify(c.TaskID); apitest.Val(verified, "ok") != true {
			t.Errorf("任务链应当完整：%s", py.Repr(verified))
		}
	}
}

// ═════════════════════════════════════════════════════════════
// /result 里的 source
// ═════════════════════════════════════════════════════════════

// 工位报结果时说明源码实际是怎么取的：校验通过后随结果事件记进审计；不合规回 422，任务还在工位手上。
func TestSDPg5_TheResultRecordsHowTheSourceWasFetched(t *testing.T) {
	e, fake := newSDPgEnv(t, nil)
	w := sdWorkerOf(e, "sd-w-result", "1.2")
	// 报结果：传一份产物（协议要求带 result_ref），再报结果（任务已经报告过开始）；source 为 nil 时不带这个键
	report := func(held *apitest.Claimed, source any) apitest.Resp {
		e.T.Helper()
		body := py.NewOD("result_summary", apitest.JSON(t, apitest.Good), "result_ref", w.Upload(held, apitest.Artifact), "cost", py.NewOD())
		if source != nil {
			body.Set("source", source)
		}
		return e.Call(http.MethodPost, "/v1/runners/tasks/"+held.TaskID+"/result", w.FencedHeaders(held.Fencing), body)
	}
	resultPayloadOf := func(taskID string) *py.OD {
		e.T.Helper()
		events := runTaskEvents(e, taskID, sdResultEvent)
		if len(events) != 1 {
			e.T.Fatalf("任务链上应恰有一条 %s，得到 %d 条", sdResultEvent, len(events))
		}
		return apitest.OptOD(events[0], "payload")
	}

	// 不合规的 source → 422；这时什么都不记，任务还在工位手上，之后报一个合规的结果照常
	c := sdHeld(e, fake, w, "github", sdPublicRepo)
	w.Start(c)
	for _, bad := range []string{
		`{"mode": "fast", "method": "archive", "fallback": false}`,
		`{"mode": "direct", "method": "ftp", "fallback": false}`,
		`{"mode": "direct", "method": "archive", "fallback": "false"}`,
		`{"mode": "direct", "method": "archive", "fallback": false, "archive_bytes": 1.5}`,
		`{"mode": "direct", "method": "archive", "fallback": false, "error": "` + strings.Repeat("因", 201) + `"}`,
	} {
		e.Fail(report(c, apitest.JSON(t, bad)), 422, "validation_error")
	}
	if got := srcStatus(e, c.TaskID); got != "running" {
		t.Errorf("报结果被拒绝之后任务应当还在执行，状态是 %q", got)
	}
	if n := len(runTaskEvents(e, c.TaskID, sdResultEvent)); n != 0 {
		t.Errorf("被拒绝的报结果不该留审计，任务链上有 %d 条 %s", n, sdResultEvent)
	}

	// 直连取到：怎么取的、归档的校验和与字节数随结果一起记下
	direct := py.NewOD("mode", "direct", "method", "archive", "archive_sha256", strings.Repeat("ab", 32),
		"archive_bytes", apitest.Num(123456), "fallback", false)
	apitest.Want(t, "报结果的应答", e.OK(report(c, direct), 200), apitest.JSON(t, `{"status": "verifying"}`))
	payload := resultPayloadOf(c.TaskID)
	if ref := apitest.Str(payload, "result_ref"); ref == "" {
		t.Errorf("结果事件里应当记着 result_ref：%s", py.Repr(payload))
	}
	apitest.Want(t, "结果事件里的 source", apitest.OptOD(payload, "source"), direct)
	// 库里的载荷是 jsonb，读出来时不保留键序：只核对结果事件里恰好有这两个键
	keys := append([]string(nil), payload.Keys...)
	sort.Strings(keys)
	apitest.Want(t, "结果事件里的键", strings.Join(keys, ","), "result_ref,source")

	// 直连没取到、退回控制面转发：记下退回了，以及一句不带地址的原因
	relay := py.NewOD("mode", "relay", "method", "control", "fallback", true, "error", "托管平台返回 HTTP 429")
	fallback := sdHeld(e, fake, w, "github", sdPublicRepo)
	w.Start(fallback)
	e.OK(report(fallback, relay), 200)
	apitest.Want(t, "退回转发的那条任务的结果事件里的 source", apitest.OptOD(resultPayloadOf(fallback.TaskID), "source"), relay)

	// 不带 source 的报结果照旧：结果事件里只有 result_ref
	plain := sdHeld(e, fake, w, "github", sdPublicRepo)
	w.Start(plain)
	e.OK(report(plain, nil), 200)
	if _, has := resultPayloadOf(plain.TaskID).Get("source"); has {
		t.Errorf("不带 source 的报结果，结果事件里不该有 source：%s", py.Repr(resultPayloadOf(plain.TaskID)))
	}
}

// ═════════════════════════════════════════════════════════════
// 身份核对
// ═════════════════════════════════════════════════════════════

// 换限时下载地址与其余任务级接口一样：不带凭据 → 401；讲 1.3 的工位带长期工位令牌 → 401 worker_token_not_allowed；
// 带任务级凭据才进到处理器里（这里的任务不是 CI 作业，所以处理器回的是 409 source_mode_conflict）。
func TestSDPg6_TheTaskEndpointChecksWhoIsCalling(t *testing.T) {
	e := tcrEnv(t, true)
	w, c := tcrHeld(t, e, "sd-w-13")
	e.Fail(e.Send(http.MethodPost, c.path("/source-ticket"), nil, nil, ""), 401, "auth_required")
	e.Fail(e.Send(http.MethodPost, c.path("/source-ticket"), w.FencedHeaders(c.Fencing), nil, ""), 401, tcrNotAllowed)
	e.Fail(e.Send(http.MethodPost, c.path("/source-ticket"), c.cred(), nil, ""), 409, ciapi.CodeSourceModeConflict)
}
