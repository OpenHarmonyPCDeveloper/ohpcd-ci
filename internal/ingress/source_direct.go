package ingress

// 源码直连的两个管理接口。Runner 协议次版本 1.2 起控制面可以让工位自己直接向
// 代码托管平台取源码，不再经控制面转发；接入层在这条路上只做两件事——平台令牌只在这个进程里用，不出现在给控制面的
// 应答里（限时下载地址里带着的凭据除外，那是平台签给这一次下载的，本来就是要交出去的）：
//
//	POST /v1/repos/source-direct   这个仓库能不能让工位直连取源码、用什么取法（问托管平台公开还是私有）
//	POST /v1/repos/source-ticket   为 GitHub 的私有仓库换一个限时下载地址（平台回的跳转地址）
//
// 两个平台各自能直连到什么程度（工位一侧的允许名单是 github.com、codeload.github.com、atomgit.com、gitcode.com，
// 控制面与工位都按它检查地址）：
//   - GitHub（公开的 github.com）：公开与私有仓库都能直连，取法是归档。地址前缀是
//     https://codeload.github.com/<所有者>/<仓库>/tar.gz/，控制面拼上提交号就是公开仓库的完整地址；私有仓库的地址
//     带着限时凭据，由 source-ticket 现换（见下）。接口基址或 git 地址基址改成了别的（GitHub 企业版）就不算能直连：
//     归档地址落在企业自己的主机名上，不在工位的允许名单里。
//   - AtomGit：平台的接口没有按提交号取归档的那一条，公开仓库用 git 按提交号浅取，地址的写法与接入层自己取源码包
//     时用的相同（archiveRemote）。私有仓库不直连：平台不提供带限时凭据的下载地址。
//   - 本地目录模式：没有托管平台可问，一律不能直连。
//
// 公开还是私有向托管平台的仓库详情接口问（GET /repos/{owner}/{repo}）。仓库不存在、令牌无权看到它、平台的返回里
// 没有这几个字段，都回答「不知道」——控制面把不知道当作不能直连。
//
// 两条接口与其余管理端点一样：先验令牌、后读请求体，请求体有上限。错误应答沿用 {"detail": …} 的形状。

import (
	"context"
	"net/http"
	"net/url"
	"regexp"
	"strings"
	"time"
)

// sha40Re：source-ticket 的提交号——完整的 40 位十六进制（大小写都行）。
var sha40Re = regexp.MustCompile(`^[0-9a-fA-F]{40}$`)

// maxSourceDirectBodyBytes：POST /v1/repos/source-direct 与 POST /v1/repos/source-ticket 的请求体上限。请求体只有
// repo（不超过 200 字符）、provider（不超过 200 字符）、sha（40 字符）三个键。取 8 KiB。
const maxSourceDirectBodyBytes int64 = 8 << 10

// sourceTicketTTL：换来的限时下载地址按多长时间有效报给控制面。托管平台的跳转应答里没有说明地址何时失效，
// 这里按经验取 5 分钟：报给控制面的是一个上限，地址提前失效时工位取不到，按「直连取不到」退回控制面转发。
// var 而不是 const：测试里调小它。
var sourceTicketTTL = 5 * time.Minute

// githubArchivePrefix：GitHub 公开云上按提交号取归档的地址前缀（后面拼提交号）。
const githubArchivePrefix = "https://codeload.github.com/"

// 公开 / 私有在这两个接口里的写法。
const (
	visibilityPublic  = "public"
	visibilityPrivate = "private"
	visibilityUnknown = "unknown"
)

// ── 请求体 ──────────────────────────────────────────────────────

// sourceRepoBody：两条接口的请求体校验完的样子。provider 空 = 按这个仓库在账本里最近一次投递的平台
// （同手动触发与取源码包的规矩）；sha 只有 source-ticket 带它。
type sourceRepoBody struct {
	repo     string
	provider string
	sha      string
}

// validateSourceBody：请求体的校验（pydantic 的形状：一次报全）。needSHA 为真时还要 sha（完整的 40 位提交号）。
// 其余同 dispatch 里的同名字段：repo 是必填的字符串（3–200 字符）；provider 可省略，给了要去空白、转小写后合规。
func validateSourceBody(body any, needSHA bool) (sourceRepoBody, []problem) {
	if _, none := body.(noBody); none {
		return sourceRepoBody{}, []problem{{Type: "missing", Loc: []any{"body"}, Msg: "Field required", Input: nil}}
	}
	obj, ok := body.(*od)
	if !ok {
		return sourceRepoBody{}, []problem{{
			Type: "model_attributes_type", Loc: []any{"body"},
			Msg:   "Input should be a valid dictionary or object to extract fields from",
			Input: body,
		}}
	}
	var out sourceRepoBody
	var problems []problem
	out.repo, problems = strField(problems, obj, "repo", "", true, false, 3, 200)
	if needSHA {
		// sha：必填的字符串，还要是完整的 40 位提交号（大小写都行）
		before := len(problems)
		out.sha, problems = strField(problems, obj, "sha", "", true, false, 0, 200)
		if len(problems) == before && !sha40Re.MatchString(out.sha) {
			given, _ := obj.Get("sha")
			problems = append(problems, problem{
				Type: "string_pattern_mismatch", Loc: []any{"body", "sha"},
				Msg:   "String should match pattern '" + sha40Re.String() + "'",
				Input: given, Ctx: newOD("pattern", sha40Re.String()),
			})
			out.sha = ""
		}
	}
	// provider（Go 版自己的字段，排在最后）：同 dispatch
	before := len(problems)
	out.provider, problems = strField(problems, obj, "provider", "", false, false, 0, 200)
	out.provider = strings.ToLower(pyStrip(out.provider))
	if len(problems) == before && out.provider != "" && !providerRe.MatchString(out.provider) {
		given, _ := obj.Get("provider")
		problems = append(problems, problem{
			Type: "string_pattern_mismatch", Loc: []any{"body", "provider"},
			Msg:   "String should match pattern '" + providerRe.String() + "'",
			Input: given, Ctx: newOD("pattern", providerRe.String()),
		})
	}
	return out, problems
}

// ── 这个仓库能不能直连 ─────────────────────────────────────────

// repoSourceDirect：POST /v1/repos/source-direct——这个仓库能不能让工位直连取源码。请求体 {"repo", "provider"?}。
// 应答 {"provider", "visibility", "supported", "method", "archive_url_prefix", "git_url"}：visibility 是 public / private /
// unknown；supported 为假时其余三项是空串。
// 错误：401 鉴权；413 请求体超限；422 请求体不合规矩；400 repo 不是 owner/name、平台没启用；502 平台出错（限流、故障、
// 连不上）；仓库不存在或令牌无权看到它不算错——回答 unknown。
//
// 这条接口的用途是「仓库登记之前先问一下」：控制面登记一个仓库时要先知道它是公开的还是私有的（只有公开仓库能让
// 工位直连取源码），而那时这个仓库可能还没有向接入层投递过，账本里没有它。所以这里**有意**不查账本——请求体里的
// 仓库名直接拿去问托管平台（sourceDirectFor），没登记过的仓库照样能问。另外两条取源码的接口（archive、source-ticket）
// 是查账本的，仓库没登记过就答不了；那两条的规矩不搬到这里，否则登记这一步问不出来。
//
// 代价要说清楚：持有接入层管理令牌的人，可以让接入层拿实例的平台令牌去问任何一个仓库是公开还是私有。问得出来的只有
// 这一项（公开 / 私有 / 不知道），不带仓库内容；这个令牌的持有者本来就能用它请求任何仓库的 archive 和 workflows，
// 所以这里没有再另加限制。接口只认管理令牌（上面的 requireAdmin），仓库名不合规矩的请求不会去问平台。
func (r *Runtime) repoSourceDirect(w http.ResponseWriter, req *http.Request, _ []string) {
	if !r.requireAdmin(w, req) { // 先鉴权、后读请求体
		return
	}
	body, ok := r.readBody(w, req, maxSourceDirectBodyBytes)
	if !ok {
		return
	}
	parsed, problems := validateSourceBody(body, false)
	if len(problems) > 0 {
		writeProblems(w, problems)
		return
	}
	owner, name, ok := plainRepoName(parsed.repo)
	if !ok {
		writeError(w, http.StatusBadRequest, "repo 要写成 owner/name")
		return
	}
	answer, err := r.sourceDirectFor(req.Context(), parsed.provider, parsed.repo, owner, name)
	if err != nil {
		r.writeSourceDirectError(w, err)
		return
	}
	writeJSON(w, http.StatusOK, answer)
}

// sourceDirectFor：问平台这个仓库公开还是私有，按结果给出能不能直连与取法（见文件头的说明）。
// repo 已经是 owner/name 两段普通目录名（owner / name 由调用方拆好递进来）。
func (r *Runtime) sourceDirectFor(ctx context.Context, given, repo, owner, name string) (*od, error) {
	provider, err := r.engine.providerFor(given, repo)
	if err != nil {
		return nil, err
	}
	// 不知道能不能直连时的应答：visibility 是 unknown，supported 为假，取法与地址都是空串
	unknown := func() *od {
		return newOD("provider", provider, "visibility", visibilityUnknown, "supported", false,
			"method", "", "archive_url_prefix", "", "git_url", "")
	}
	if r.cfg.ForgeMode == "local" {
		// 本地目录模式：没有托管平台可问
		out := unknown()
		if r.store != nil {
			out.Set("provider", r.store.platform(provider))
		}
		return out, nil
	}
	// 问平台公开还是私有：仓库不存在、令牌无权看到它、平台的返回里看不出来都算不知道（空串）
	visibility := func(forge Forge) (string, error) {
		visor, ok := forge.(repoVisor)
		if !ok {
			return "", nil
		}
		return visor.RepoVisibility(ctx, repo)
	}
	if providerOf(provider) == SourceGitHub {
		out := unknown()
		if r.github == nil || !publicGitHubCloud(r.cfg) {
			return out, nil // GitHub 企业版：归档地址落在企业自己的主机名上，工位取不了
		}
		seen, err := visibility(r.github)
		if err != nil {
			return nil, err
		}
		if seen == "" {
			return out, nil
		}
		out.Set("visibility", seen)
		out.Set("supported", true)
		out.Set("method", "archive")
		out.Set("archive_url_prefix", githubArchivePrefix+owner+"/"+name+"/tar.gz/")
		return out, nil
	}
	// AtomGit（配置里那一个平台）
	out := unknown()
	seen, err := visibility(r.forge)
	if err != nil {
		return nil, err
	}
	if seen == "" {
		return out, nil
	}
	out.Set("visibility", seen)
	if seen != visibilityPublic {
		return out, nil // 私有仓库不直连
	}
	out.Set("supported", true)
	out.Set("method", "git")
	out.Set("git_url", archiveRemote(r.cfg.GitBaseURL, owner, name))
	return out, nil
}

// repoVisor：能问出仓库公开还是私有的适配器（AtomGitForge 有，GitHubForge 继承它的实现）。
type repoVisor interface {
	RepoVisibility(ctx context.Context, repo string) (string, error)
}

// archiveTicketor：能换出限时下载地址的适配器（只有 GitHub 的适配器有；按仓库取令牌的那一层转发它，所以两个都算）。
type archiveTicketor interface {
	ArchiveTicket(ctx context.Context, repo, sha string) (string, error)
}

// publicGitHubCloud：这个部署的 GitHub 是不是公开的 github.com（接口基址 api.github.com、不带路径前缀，git 地址基址
// github.com）。改成了自己的 GitHub 企业版实例就不算。
func publicGitHubCloud(cfg *Config) bool {
	api, errAPI := url.Parse(cfg.GitHubAPIBase)
	git, errGit := url.Parse(cfg.GitHubGitBaseURL)
	if errAPI != nil || errGit != nil {
		return false
	}
	return strings.EqualFold(api.Host, "api.github.com") && (api.Path == "" || api.Path == "/") &&
		strings.EqualFold(git.Host, "github.com")
}

// ── 换限时下载地址 ────────────────────────────────────────────

// repoSourceTicket：POST /v1/repos/source-ticket——为 GitHub 的私有仓库换一个限时下载地址。请求体 {"repo", "sha", "provider"?}。
// 向 GitHub 请求 GET /repos/{owner}/{repo}/tarball/{sha}，不跟随跳转，把平台回的跳转地址交给控制面：
// {"url", "expires_at"}。地址里带着只对这一次下载有效的凭据，是机密：不写日志（日志里只记主机名），不出现在错误信息里。
// 错误：401 鉴权；413 请求体超限；422 请求体不合规矩；400 repo 不是 owner/name、平台没启用、这个仓库不能换地址
// （不是 GitHub 公开云上的仓库）；404 仓库不在这个平台的账本里、提交不存在；429 平台限流（平台给了 Retry-After 就透传）；
// 502 其余上游出错（平台回了别的状态码、跳转地址不是 https）。
func (r *Runtime) repoSourceTicket(w http.ResponseWriter, req *http.Request, _ []string) {
	if !r.requireAdmin(w, req) { // 先鉴权、后读请求体
		return
	}
	body, ok := r.readBody(w, req, maxSourceDirectBodyBytes)
	if !ok {
		return
	}
	parsed, problems := validateSourceBody(body, true)
	if len(problems) > 0 {
		writeProblems(w, problems)
		return
	}
	if _, _, ok := plainRepoName(parsed.repo); !ok {
		writeError(w, http.StatusBadRequest, "repo 要写成 owner/name")
		return
	}
	const unsupported = "source_ticket_unsupported: 只有 GitHub（github.com）上的仓库能换限时下载地址"
	tickets, canTicket := r.github.(archiveTicketor)
	if r.cfg.ForgeMode == "local" || !canTicket {
		writeError(w, http.StatusBadRequest, unsupported)
		return
	}
	provider, err := r.engine.providerFor(parsed.provider, parsed.repo)
	if err != nil {
		r.writeEngineError(w, err)
		return
	}
	if providerOf(provider) != SourceGitHub || !publicGitHubCloud(r.cfg) {
		writeError(w, http.StatusBadRequest, unsupported)
		return
	}
	// 同取源码包：AtomGit 模式下只认账本里出现过的仓库——这个接口交出去的是能下载私有仓库源码的地址
	if !r.repoRegistered(provider, parsed.repo) {
		writeError(w, http.StatusNotFound, "repo not found")
		return
	}
	location, err := tickets.ArchiveTicket(req.Context(), parsed.repo, parsed.sha)
	if err != nil {
		r.writeArchiveError(w, err)
		return
	}
	target, err := url.Parse(location)
	if err != nil || target.Scheme != "https" || target.Host == "" || target.User != nil {
		// 平台给的跳转地址不合规矩：不交给控制面（带上去的就是一个工位取不了的地址）
		writeError(w, http.StatusBadGateway, "source_ticket_redirect: 平台给的跳转地址不是 https 地址")
		return
	}
	// 日志里只记主机名：地址里带着凭据
	r.log.Info("为私有仓库换限时下载地址", "platform", r.store.platform(provider), "repo", pyRepr(parsed.repo),
		"sha", strings.ToLower(parsed.sha), "host", target.Host)
	writeJSON(w, http.StatusOK, newOD("url", location, "expires_at", time.Now().UTC().Add(sourceTicketTTL).Format(time.RFC3339)))
}

// writeSourceDirectError：source-direct 的错 → 应答，同取源码包的那一张表（writeArchiveError）：平台限流回 429
// （平台给了 Retry-After 就透传）；其余同手动触发接口（400 / 502 / 500）。
func (r *Runtime) writeSourceDirectError(w http.ResponseWriter, err error) {
	r.writeArchiveError(w, err)
}

// ── 托管平台一侧 ────────────────────────────────────────────────

// RepoVisibility：仓库是公开还是私有——仓库详情（GET /repos/{owner}/{repo}），带令牌问。GitHub 与 AtomGit 同路径，
// GitHubForge 直接用这一份实现（GitHub 的应答里是 private 与 visibility 两个键，AtomGit 的待实发核实，两种写法都认）。
// 公开 → public，私有 → private；仓库不存在或令牌无权看到它（404）、平台的返回里看不出公开还是私有 → 空串（不知道）。
// 平台限流 / 故障 / 连不上原样往上抛（ForgeError）。
func (f *AtomGitForge) RepoVisibility(ctx context.Context, repo string) (string, error) {
	owner, name, err := repoParts(repo)
	if err != nil {
		return "", err
	}
	resp, err := f.request(ctx, http.MethodGet, "/repos/"+owner+"/"+name, nil, nil)
	if err != nil {
		return "", err
	}
	data, err := readJSON(resp, "查仓库 "+repo)
	if err != nil || data == nil {
		return "", err // 404：仓库不存在，或令牌无权看到它
	}
	m, _ := data.(map[string]any)
	return visibilityOf(m), nil
}

// visibilityOf：仓库详情里的公开 / 私有。只认真正的布尔值与那几个固定的写法——private 为真、或者 internal 为真、
// 或者 visibility 写的是 private / internal，算私有；public 为真、或者 visibility 写的是 public，算公开；
// 只有 private 为假、别的都没说（GitHub 的公开仓库就是这样）算公开；其余算不知道。
func visibilityOf(m map[string]any) string {
	isTrue := func(key string) bool {
		v, ok := m[key].(bool)
		return ok && v
	}
	switch {
	case isTrue("private"), isTrue("internal"):
		return visibilityPrivate
	case isTrue("public"):
		return visibilityPublic
	}
	switch strings.ToLower(pyStrip(pyStr(or(m["visibility"], "")))) {
	case visibilityPublic:
		return visibilityPublic
	case visibilityPrivate, "internal":
		return visibilityPrivate
	}
	if v, ok := m["private"].(bool); ok && !v {
		return visibilityPublic
	}
	return ""
}

// ArchiveTicket：向 GitHub 要一个按提交号取归档的地址——GET /repos/{owner}/{repo}/tarball/{sha}，不跟随跳转，返回平台
// 回的跳转地址（Location）。请求带这个仓库自己的访问令牌（仓库没有时带配置里的平台级令牌，都没有时不带），跳转地址里带着
// 只对这一次下载有效的凭据。提交不存在（或令牌无权看到
// 这个仓库）→ notFoundError；平台回的不是跳转 → ForgeError；限流 / 5xx / 连不上同 request。
func (f *GitHubForge) ArchiveTicket(ctx context.Context, repo, sha string) (string, error) {
	owner, name, err := repoParts(repo)
	if err != nil {
		return "", err
	}
	what := "查归档地址 " + trunc(sha, 12)
	resp, err := f.request(ctx, http.MethodGet, "/repos/"+owner+"/"+name+"/tarball/"+strings.ToLower(sha), nil, nil)
	if err != nil {
		return "", err
	}
	defer drain(resp)
	if resp.StatusCode >= 300 && resp.StatusCode < 400 {
		location := resp.Header.Get("Location")
		if location == "" {
			return "", &ForgeError{resp.StatusCode, what + ": 平台没有给跳转地址"}
		}
		return location, nil
	}
	if resp.StatusCode == http.StatusNotFound {
		return "", &notFoundError{"commit not found"}
	}
	return "", &ForgeError{resp.StatusCode, what}
}

// archiveRemote：AtomGit 模式下按提交号浅取用的仓库地址——基址 + /<owner>/<repo>.git（见 fetchArchive）。源码直连把
// 同一个写法交给控制面，工位用 git 取的时候用的就是接入层自己在用的那个地址。
func archiveRemote(base, owner, name string) string {
	return strings.TrimRight(orString(base, defaultArchiveGitBase), "/") + "/" + url.PathEscape(owner) + "/" + url.PathEscape(name) + ".git"
}
