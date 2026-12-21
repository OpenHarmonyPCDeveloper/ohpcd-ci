// 源码直连的两条出站调用（Go 版自己的，Python 版没有；接入层那一侧的实现见 internal/ingress/source_direct.go）。
//
//	POST /v1/repos/source-direct   {repo[, provider]}       这个仓库能不能让工位直接向托管平台取源码、用什么取法
//	POST /v1/repos/source-ticket   {repo, sha[, provider]}  为 GitHub 的私有仓库换一个限时下载地址
//
// 两条都是接入层的管理端点：同一个出站客户端、同一枚服务令牌、同样的 10 秒超时（RequestTimeout），应答都是
// 很小的 JSON，所以走 request——不像取源码包那一条要流式地读。
//
// 限时下载地址是机密（地址里带着只对这一次下载有效的凭据）：客户端只在成功时把它交给调用方，不进日志、不进
// 错误文案。接入层出错时它的 detail 里也不会有地址（接入层自己不往错误信息里写）。

package dispatch

import (
	"context"
	"net/http"
	"time"

	"github.com/OpenHarmonyPCDeveloper/ohpcd-kernel/py"
)

// SourceDirect：这个仓库能不能让工位直连取源码——接入层 POST /v1/repos/source-direct 的应答
// {provider, visibility, supported, method, archive_url_prefix, git_url}。
type SourceDirect struct {
	// Provider：接入层认定的托管平台（github / atomgit；本地目录模式下是账本里那个名字）。
	Provider string
	// Visibility：public / private。接入层回答 unknown（仓库不存在、令牌无权看到它、本地目录模式）时是空串——
	// 控制面把「不知道」当作不能直连。
	Visibility string
	// Supported：能不能直连。为假时下面三项都是空串。
	Supported        bool
	Method           string // archive（按提交号取归档）/ git（用 git 按提交号浅取）
	ArchiveURLPrefix string
	GitURL           string
}

// SourceTicket：换来的限时下载地址——接入层 POST /v1/repos/source-ticket 的应答 {url, expires_at}。
type SourceTicket struct {
	// URL：限时下载地址，**是机密**：只交给工位的这一次取源码，不写日志、不进错误文案、不进审计事件。
	URL string
	// ExpiresAt：接入层报的有效期上限。托管平台的跳转应答里没有说明地址何时失效，接入层按 5 分钟报——这是一个
	// 上限，地址提前失效时工位取不到，按「直连取不到」退回控制面转发。
	ExpiresAt time.Time
}

// RepoSourceDirect：问接入层这个仓库能不能直连取源码。provider 是仓库登记的托管平台；空串 = 不带这个键，
// 由接入层按这个仓库在账本里最近一次投递的平台推断。
//
// 错误：没配接入层（经 Service 调用时）→ 503 ingress_not_configured；接入层连不上、超时、应答不是 2xx、
// 应答的形状不对 → 502 ingress_unreachable。仓库不存在或令牌无权看到它不是错——应答里 visibility 是 unknown。
func (c *Client) RepoSourceDirect(ctx context.Context, repo, provider string) (*SourceDirect, error) {
	body := py.NewOD("repo", repo)
	if provider != "" {
		body.Set("provider", provider)
	}
	r, err := c.request(ctx, http.MethodPost, "/v1/repos/source-direct", body)
	if err != nil {
		return nil, err
	}
	if err := ensureOK(r); err != nil {
		return nil, err
	}
	decoded, err := jsonObject(r)
	if err != nil {
		return nil, err
	}
	return sourceDirectOf(decoded)
}

// sourceDirectOf：应答 → SourceDirect。六个键都必须在、类型都必须对；visibility 只认 public / private / unknown；
// supported 为假时取法与地址按空串收（接入层本来就回空串）。别的形状一律 502。
func sourceDirectOf(body *py.OD) (*SourceDirect, error) {
	bad := IngressUnreachable("接入层的源码直连应答形状不对")
	text := func(key string) (string, bool) {
		v, has := body.Get(key)
		s, isStr := v.(string)
		return s, has && isStr
	}
	provider, ok := text("provider")
	if !ok || provider == "" {
		return nil, bad
	}
	visibility, ok := text("visibility")
	if !ok || (visibility != "" && visibility != "unknown" && visibility != "public" && visibility != "private") {
		return nil, bad
	}
	rawSupported, has := body.Get("supported")
	supported, isBool := rawSupported.(bool)
	if !has || !isBool {
		return nil, bad
	}
	method, ok := text("method")
	if !ok {
		return nil, bad
	}
	prefix, ok := text("archive_url_prefix")
	if !ok {
		return nil, bad
	}
	gitURL, ok := text("git_url")
	if !ok {
		return nil, bad
	}
	if visibility == "unknown" {
		visibility = ""
	}
	return &SourceDirect{
		Provider: provider, Visibility: visibility, Supported: supported,
		Method: method, ArchiveURLPrefix: prefix, GitURL: gitURL,
	}, nil
}

// RepoSourceTicket：为 GitHub 的私有仓库换一个限时下载地址。sha 是完整的 40 位提交号；provider 同上。
//
// 错误：没配接入层（经 Service 调用时）→ 503 ingress_not_configured；其余——接入层连不上、超时，或者回的不是 2xx
// （平台限流、提交不存在、这个仓库不能换地址……），或者应答的形状不对——都是 502 ingress_unreachable。
// 调用方不必区分：一律当作「此刻换不出地址」。
func (c *Client) RepoSourceTicket(ctx context.Context, repo, sha, provider string) (*SourceTicket, error) {
	body := py.NewOD("repo", repo, "sha", sha)
	if provider != "" {
		body.Set("provider", provider)
	}
	r, err := c.request(ctx, http.MethodPost, "/v1/repos/source-ticket", body)
	if err != nil {
		return nil, err
	}
	if err := ensureOK(r); err != nil {
		return nil, err
	}
	decoded, err := jsonObject(r)
	if err != nil {
		return nil, err
	}
	return sourceTicketOf(decoded)
}

// sourceTicketOf：应答 → SourceTicket。url 必须是非空字符串，expires_at 必须是 RFC 3339 的时间；别的形状 502。
// 错误文案里只有一句结论：不回显应答的正文（正文里带着地址）。
func sourceTicketOf(body *py.OD) (*SourceTicket, error) {
	bad := IngressUnreachable("接入层的限时下载地址应答形状不对")
	rawURL, has := body.Get("url")
	target, isStr := rawURL.(string)
	if !has || !isStr || target == "" {
		return nil, bad
	}
	rawExpiry, has := body.Get("expires_at")
	expiry, isStr := rawExpiry.(string)
	if !has || !isStr {
		return nil, bad
	}
	when, err := time.Parse(time.RFC3339, expiry)
	if err != nil {
		return nil, bad
	}
	return &SourceTicket{URL: target, ExpiresAt: when}, nil
}

// ─────────────────────────────────────────────────────────────
// 经 Service 调用
// ─────────────────────────────────────────────────────────────

// SourceDirectQuerier / SourceTicketExchanger：出站调用的第五、第六条（*Client 实现它们）。与取源码包那条一样
// 是可选能力：手动触发入口用的三条见 Ingress；测试里替它的桩没有这两条时，经 Service 调用会报 TypeError。
type SourceDirectQuerier interface {
	RepoSourceDirect(ctx context.Context, repo, provider string) (*SourceDirect, error)
}

type SourceTicketExchanger interface {
	RepoSourceTicket(ctx context.Context, repo, sha, provider string) (*SourceTicket, error)
}

// RepoSourceDirect：经进程内那一个出站客户端问接入层。没配接入层 → 503 ingress_not_configured。
func (s *Service) RepoSourceDirect(ctx context.Context, repo, provider string) (*SourceDirect, error) {
	client, err := s.ingress()
	if err != nil {
		return nil, err
	}
	querier, ok := client.(SourceDirectQuerier)
	if !ok {
		return nil, &py.InternalError{Kind: "TypeError", Msg: "注入的接入层客户端没有源码直连能力的查询"}
	}
	return querier.RepoSourceDirect(ctx, repo, provider)
}

// RepoSourceTicket：经进程内那一个出站客户端换限时下载地址。没配接入层 → 503 ingress_not_configured。
func (s *Service) RepoSourceTicket(ctx context.Context, repo, sha, provider string) (*SourceTicket, error) {
	client, err := s.ingress()
	if err != nil {
		return nil, err
	}
	exchanger, ok := client.(SourceTicketExchanger)
	if !ok {
		return nil, &py.InternalError{Kind: "TypeError", Msg: "注入的接入层客户端没有换限时下载地址的调用"}
	}
	return exchanger.RepoSourceTicket(ctx, repo, sha, provider)
}

var (
	_ SourceDirectQuerier   = (*Client)(nil)
	_ SourceTicketExchanger = (*Client)(nil)
)
