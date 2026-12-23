package ingress

// 按仓库取平台访问令牌（ADR-009）。
//
// 接入层要拿托管平台（AtomGit、GitHub）的访问令牌才能读一个仓库的工作流文件、取源码包、回写合并请求评论，以及回答控制面
// 「这个仓库在平台上是公开还是私有」。每个接入的仓库在自己的平台上有自己的令牌：接入仓库的人在门户里填写，控制面按仓库加密
// 保存；接入层处理某个仓库的请求之前，按平台与仓库名向控制面取（GET /v1/forge-token，服务令牌）。配置里那一枚是兜底：
// 仓库没有自己的令牌、或者向控制面没取到时用它。
//
// perRepoForge 包在配置里那一个适配器外面，Forge 的每个方法都先按仓库名挑适配器再转过去；对账要用的三个
// 查询（ForgeHeads）、公开 / 私有的查询（repoVisor）、「本账号在平台上是谁」（ownLoginer）与换限时下载地址
// （archiveTicketor）也一样按仓库挑。AtomGit 与 GitHub 的适配器都包在这一层里，各自按自己的平台名向控制面取。
// 取到的结果在进程里缓存一小段时间（forgeTokenCacheTTL）：替换、删除令牌与仓库停用最迟这么久对接入层生效。
// 取到的令牌登记进日志脱敏表。

import (
	"context"
	"errors"
	"net/http"
	"net/url"
	"strings"
	"sync"
	"time"

	"github.com/OpenHarmonyPCDeveloper/ohpcd-runner/pkg/logx"
)

const (
	// ForgeTokenCacheTTL：向控制面查一次的结果最多留多久（「这个仓库没有自己的令牌」也一样留）。
	ForgeTokenCacheTTL = 30 * time.Second
	// forgeTokenCacheLimit：缓存里最多记多少个仓库。超了先清过期的，还满就挤掉最久之前查的那条。
	forgeTokenCacheLimit = 1024
)

// ForgeToken：控制面 GET /v1/forge-token 的应答。RepoID 在令牌来自一条待审的申请时为空。
type ForgeToken struct {
	RepoID string
	Token  string
}

// forgeTokenSource：按仓库取这个仓库自己的访问令牌，不带缓存。控制面客户端实现它；测试里换假的。
type forgeTokenSource interface {
	LookupForgeToken(ctx context.Context, provider, repo string) (*ForgeToken, error)
}

// LookupForgeToken：按平台与仓库名向控制面取这个仓库自己的访问令牌（GET /v1/forge-token，服务令牌）。
// → (令牌, nil)；控制面答 data 为 null，或者应答里没有令牌 → (nil, nil)；连不上 / 超时 / 应答坏了 → ControlError。
func (c *ControlClient) LookupForgeToken(ctx context.Context, provider, repo string) (*ForgeToken, error) {
	query := url.Values{"provider": {strings.ToLower(strings.TrimSpace(provider))}}
	query.Set("full_name", strings.ToLower(strings.Trim(strings.TrimSpace(repo), "/")))
	path := "/v1/forge-token?" + query.Encode()
	status, data, _, err := c.do(ctx, http.MethodGet, path, nil)
	if err != nil {
		return nil, err
	}
	if data == nil {
		return nil, nil
	}
	dict, isDict := data.(map[string]any)
	if !isDict {
		return nil, &ControlError{Status: status, Err: "响应缺 data: " + path}
	}
	token, _ := dict["token"].(string)
	if token == "" {
		return nil, nil
	}
	repoID, _ := dict["repo_id"].(string)
	return &ForgeToken{RepoID: repoID, Token: token}, nil
}

// withToken：同一个平台、换一枚令牌的适配器。共用 HTTP 客户端（连接池、超时）与源码包缓存；「合并请求的头提交在
// 哪个仓库」与「本账号的用户名」各自一份——它们与令牌对应的账号有关。调用方拿到的这一个不再改，可以并发用。
func (f *AtomGitForge) withToken(token string) *AtomGitForge {
	if token == f.token {
		return f
	}
	return &AtomGitForge{
		base: f.base, client: f.client, token: token,
		archiveGit: f.archiveGit, archiveBase: f.archiveBase,
		archiveLookup: f.archiveLookup, archiveExists: f.archiveExists,
		archivePull: f.archivePull, archiveHook: f.archiveHook,
		archiveCache: f.archiveCache,
		extraHeaders: f.extraHeaders, gitAuth: f.gitAuth,
	}
}

// forgeTokenEntry：缓存里的一条——这个仓库该用的适配器（没有自己的令牌时就是 base）。
type forgeTokenEntry struct {
	forge Forge
	at    time.Time
}

// perRepoForge：见文件头的说明。base 是配置里那一个适配器；provider 是它在控制面那边的平台名；newWith 用另一枚令牌
// 造一个同平台的适配器。
type perRepoForge struct {
	// base：配置里那一个适配器（用配置里的平台级令牌）。仓库没有自己的令牌、或者没取到时用它。
	base     Forge
	src      forgeTokenSource
	provider string
	newWith  func(token string) Forge
	red      *logx.Redactor
	log      *logx.Logger

	ttl   time.Duration
	limit int

	mu      sync.Mutex
	entries map[string]forgeTokenEntry
	// quietUntil：控制面答「没有这个接口」（接入层比控制面新）之后，到这个时刻之前不再问，一律用 base。
	quietUntil time.Time
	// warnedAt：上一次记「向控制面取令牌没有成功」的时刻；同一个缓存周期里只记一次，控制面长时间连不上时不刷屏。
	warnedAt time.Time
}

// newPerRepoForge：给配置里那一个适配器（AtomGit 或 GitHub）包上按仓库取令牌的一层。provider 是这个平台在控制面那边的
// 名字；newWith 用另一枚令牌造一个同平台的适配器。src 可以是 nil（测试里不接控制面）：那时就永远用 base。
func newPerRepoForge(base Forge, provider string, newWith func(token string) Forge, src forgeTokenSource, red *logx.Redactor, log *logx.Logger) *perRepoForge {
	return &perRepoForge{
		base: base, src: src, provider: provider, red: red, log: log, newWith: newWith,
		ttl: ForgeTokenCacheTTL, limit: forgeTokenCacheLimit,
		entries: map[string]forgeTokenEntry{},
	}
}

// repoKey：缓存键：仓库名不分大小写、不带首尾的斜杠（与控制面那边按仓库名找令牌的写法相同）。
func repoKey(repo string) string { return strings.ToLower(strings.Trim(repo, "/")) }

// pick：处理 repo 这个仓库该用的适配器。向控制面没取到（连不上、超时、应答坏了）时不缓存，这一次先用 base，
// 下一次再问——仓库自己的令牌取不到时不能把「用 base」记上半分钟。
func (f *perRepoForge) pick(ctx context.Context, repo string) Forge {
	key := repoKey(repo)
	now := wallClock()
	f.mu.Lock()
	if e, hit := f.entries[key]; hit && now.Sub(e.at) < f.ttl {
		f.mu.Unlock()
		return e.forge
	}
	quiet := now.Before(f.quietUntil)
	f.mu.Unlock()
	if quiet || f.src == nil {
		return f.base
	}
	token, err := f.src.LookupForgeToken(ctx, f.provider, key)
	if err != nil {
		var ce *ControlError
		if errors.As(err, &ce) && (ce.Status == http.StatusNotFound || ce.Status == http.StatusMethodNotAllowed) {
			// 控制面比接入层旧，没有这个接口：这一轮不再问，全用配置里那一枚
			f.mu.Lock()
			f.quietUntil = wallClock().Add(f.ttl)
			f.mu.Unlock()
			return f.base
		}
		f.warnLookup(repo, err)
		return f.base
	}
	if token == nil || token.Token == "" {
		f.put(key, f.base, wallClock())
		return f.base
	}
	f.red.Add(token.Token)
	forge := f.newWith(token.Token)
	f.put(key, forge, wallClock())
	return forge
}

// warnLookup：记一次「没取到」。只记错误的种类与状态码，不记应答的原文。
func (f *perRepoForge) warnLookup(repo string, err error) {
	now := wallClock()
	f.mu.Lock()
	fresh := now.Sub(f.warnedAt) >= f.ttl
	if fresh {
		f.warnedAt = now
	}
	f.mu.Unlock()
	if !fresh || f.log == nil {
		return
	}
	status := 0
	var ce *ControlError
	if errors.As(err, &ce) {
		status = ce.Status
	}
	f.log.Warn("向控制面取这个仓库自己的访问令牌没有成功，这一次先用配置里的平台级令牌",
		"repo", repo, "status", status, "error", logError(err))
}

// put：记下一次查询结果；满了先清过期的，还满就挤掉最久之前查的那条（与 webhook 密钥的缓存同一个办法）。
func (f *perRepoForge) put(key string, forge Forge, at time.Time) {
	f.mu.Lock()
	defer f.mu.Unlock()
	if len(f.entries) >= f.limit {
		var oldestKey string
		var oldestAt time.Time
		found := false
		for k, e := range f.entries {
			if age := at.Sub(e.at); age >= f.ttl {
				delete(f.entries, k)
			} else if !found || e.at.Before(oldestAt) {
				oldestKey, oldestAt, found = k, e.at, true
			}
		}
		if len(f.entries) >= f.limit && found {
			delete(f.entries, oldestKey)
		}
	}
	f.entries[key] = forgeTokenEntry{forge: forge, at: at}
}

// tokenForges：缓存里用仓库自己的令牌造出来的那几个适配器（测试用：看脱敏表与缓存的内容）。base 不算。
func (f *perRepoForge) size() int {
	f.mu.Lock()
	defer f.mu.Unlock()
	return len(f.entries)
}

// ── Forge ────────────────────────────────────────────────────
// 每个方法：先按仓库名挑适配器，再原样转过去。

func (f *perRepoForge) ListWorkflows(ctx context.Context, repo, ref, workflowDir string) ([]string, error) {
	return f.pick(ctx, repo).ListWorkflows(ctx, repo, ref, workflowDir)
}

func (f *perRepoForge) ReadFile(ctx context.Context, repo, path, ref string) (*string, error) {
	return f.pick(ctx, repo).ReadFile(ctx, repo, path, ref)
}

func (f *perRepoForge) PullRequestFiles(ctx context.Context, repo string, number int64) ([]string, error) {
	return f.pick(ctx, repo).PullRequestFiles(ctx, repo, number)
}

func (f *perRepoForge) UserPermission(ctx context.Context, repo, username string) (*string, error) {
	return f.pick(ctx, repo).UserPermission(ctx, repo, username)
}

func (f *perRepoForge) ResolveSHA(ctx context.Context, repo, ref string) (*string, error) {
	return f.pick(ctx, repo).ResolveSHA(ctx, repo, ref)
}

func (f *perRepoForge) RepoLookup(ctx context.Context, repo string) (*RepoInfo, error) {
	return f.pick(ctx, repo).RepoLookup(ctx, repo)
}

func (f *perRepoForge) CommitExists(ctx context.Context, repo, sha string) (bool, error) {
	return f.pick(ctx, repo).CommitExists(ctx, repo, sha)
}

func (f *perRepoForge) ListPRComments(ctx context.Context, repo string, number int64) ([]map[string]any, error) {
	return f.pick(ctx, repo).ListPRComments(ctx, repo, number)
}

func (f *perRepoForge) PostPRComment(ctx context.Context, repo string, number int64, body string) (*int64, error) {
	return f.pick(ctx, repo).PostPRComment(ctx, repo, number, body)
}

func (f *perRepoForge) UpdatePRComment(ctx context.Context, repo string, number, commentID int64, body string) (bool, error) {
	return f.pick(ctx, repo).UpdatePRComment(ctx, repo, number, commentID, body)
}

func (f *perRepoForge) Archive(ctx context.Context, repo, sha, ref string, pr int64) (*Archive, error) {
	return f.pick(ctx, repo).Archive(ctx, repo, sha, ref, pr)
}

func (f *perRepoForge) Close() error { return f.base.Close() }

// ── 可选能力 ──────────────────────────────────────────────────
// 对账（ForgeHeads）、公开 / 私有（repoVisor）、本账号的用户名（ownLoginer）、换限时下载地址（archiveTicketor）：同样按仓库
// 挑适配器。挑出来的那一个没有这项能力（只可能是测试里的替身）时，查询类按「没有」处理——与没有包这一层时类型断言
// 失败同一个结果；换限时下载地址按出错回答。

func (f *perRepoForge) BranchHeads(ctx context.Context, repo string) ([]BranchHead, error) {
	if heads, ok := f.pick(ctx, repo).(ForgeHeads); ok {
		return heads.BranchHeads(ctx, repo)
	}
	return nil, nil
}

func (f *perRepoForge) OpenPullHeads(ctx context.Context, repo string) ([]PullHead, error) {
	if heads, ok := f.pick(ctx, repo).(ForgeHeads); ok {
		return heads.OpenPullHeads(ctx, repo)
	}
	return nil, nil
}

func (f *perRepoForge) CommitFacts(ctx context.Context, repo, sha string) (*CommitFacts, error) {
	if heads, ok := f.pick(ctx, repo).(ForgeHeads); ok {
		return heads.CommitFacts(ctx, repo, sha)
	}
	return nil, nil
}

func (f *perRepoForge) RepoVisibility(ctx context.Context, repo string) (string, error) {
	if visor, ok := f.pick(ctx, repo).(repoVisor); ok {
		return visor.RepoVisibility(ctx, repo)
	}
	return "", nil
}

// OwnLoginFor：按仓库问「这套令牌在平台上是哪个账号」——仓库用自己的令牌时，发评论的账号是令牌的主人。
func (f *perRepoForge) OwnLoginFor(ctx context.Context, repo string) (string, error) {
	if own, ok := f.pick(ctx, repo).(ownLoginer); ok {
		return own.OwnLogin(ctx)
	}
	return "", &ForgeError{0, "这个平台的适配器说不出本账号是谁"}
}

// OwnLogin：不带仓库的问法。调用方（engine.ownCommentIdentity）遇到这一层时会改用 OwnLoginFor；直接问到这里的
// 按配置里那一枚令牌回答。
func (f *perRepoForge) OwnLogin(ctx context.Context) (string, error) {
	if own, ok := f.base.(ownLoginer); ok {
		return own.OwnLogin(ctx)
	}
	return "", &ForgeError{0, "这个平台的适配器说不出本账号是谁"}
}

// ArchiveTicket：换限时下载地址（只有 GitHub 的适配器有，见 source_direct.go）。同样按仓库挑适配器——请求带的是
// 这个仓库自己的令牌。
func (f *perRepoForge) ArchiveTicket(ctx context.Context, repo, sha string) (string, error) {
	if tickets, ok := f.pick(ctx, repo).(archiveTicketor); ok {
		return tickets.ArchiveTicket(ctx, repo, sha)
	}
	return "", &ForgeError{0, "这个平台的适配器不能换限时下载地址"}
}

// repoOwnLoginer：按仓库说得出「本账号在平台上是谁」的适配器（perRepoForge）。
type repoOwnLoginer interface {
	OwnLoginFor(ctx context.Context, repo string) (string, error)
}
