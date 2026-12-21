package ingress

// 托管平台适配器：取 workflow 文件 / 查权限 / 取变更文件 / PR 评论 upsert。
//
// 接口形状以 AtomGit 的 OpenAPI（v5）为准：docs.gitcode.com/docs/apis/。
//   - 取文件：GET /repos/{owner}/{repo}/contents/{path}?ref=<分支|tag|sha>（内容 base64；公共仓不带令牌也 200）
//   - PR 变更文件：GET /repos/{owner}/{repo}/pulls/{number}/files
//   - 用户权限：GET /repos/{owner}/{repo}/collaborators/{username}/permission
//   - PR 评论：GET / POST …/pulls/{number}/comments、PATCH …/pulls/comments/{id}
//   - 分支表（手动触发入口用）：GET /repos/{owner}/{repo}/branches——每项带 name、
//     default_branch（是不是默认分支）与 commit.sha。不带令牌时仓库不存在回 404，
//     所以这一条同时用来判「仓库在不在」；仓库详情那条接口（GET /repos/{owner}/{repo}）不带令牌一律 401，没用它。
//
// 标「待实发核实」的字段名文档没写全或旧网关没出现过。
// AtomGit 没有 commit statuses / check-runs 接口（文档里没有，请求回 404），
// 所以回写只有 PR 评论这一条路。
//
// 按提交取源码包（Archive）不走平台的 HTTP 接口：v5 没有归档接口，AtomGit 模式用 git 按提交号浅取
// （见 archive.go）。

import (
	"bytes"
	"context"
	"crypto/sha1"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"net"
	"net/http"
	"net/url"
	"os"
	"path/filepath"
	"sort"
	"strconv"
	"strings"
	"sync"
	"time"
	"unicode/utf8"
)

var (
	workflowSuffixes = []string{".yml", ".yaml"}
	writePermissions = map[string]bool{"push": true, "write": true, "admin": true, "maintain": true, "owner": true}
)

const (
	maxFileBytes  = 256 * 1024 // 与控制面 MAX_WORKFLOW_BYTES 一致
	commentPages  = 5
	forgeBodyRead = 32 << 20 // 平台单次响应的读取上限（只防把内存吃光）
)

// Forge：托管平台适配器。
type Forge interface {
	// ListWorkflows：某个 ref 上 workflow 目录下的文件（.yml / .yaml），形如 .github/workflows/ci.yml。
	ListWorkflows(ctx context.Context, repo, ref, workflowDir string) ([]string, error)
	// ReadFile：取文件内容；不是文件（或不存在）→ nil。
	ReadFile(ctx context.Context, repo, path, ref string) (*string, error)
	// PullRequestFiles：PR 的变更文件；平台不给 → nil（未知）。
	PullRequestFiles(ctx context.Context, repo string, number int64) ([]string, error)
	// UserPermission：权限字符串（交 isWritePermission 映射）；查不出来 → nil。
	UserPermission(ctx context.Context, repo, username string) (*string, error)
	// ResolveSHA：分支 / tag / 提交 → 提交 SHA；解析不了 → nil。
	ResolveSHA(ctx context.Context, repo, ref string) (*string, error)
	// RepoLookup：仓库在不在、默认分支是什么。仓库不存在 → (nil, nil)。
	// AtomGit 查分支表；本地目录看仓库目录在不在（没有「默认分支」，两个值都空）。
	RepoLookup(ctx context.Context, repo string) (*RepoInfo, error)
	// CommitExists：某个提交号在仓库里存不存在（直接给提交号当 ref 时没有「解析」这一步，靠它判）。
	// 本地目录模式没有提交的概念，一律算存在。
	CommitExists(ctx context.Context, repo, sha string) (bool, error)
	// PR 评论：list 的每一项至少有 id 与 body（AtomGit 原样返回，LocalForge 重放日志）。
	ListPRComments(ctx context.Context, repo string, number int64) ([]map[string]any, error)
	PostPRComment(ctx context.Context, repo string, number int64, body string) (*int64, error)
	UpdatePRComment(ctx context.Context, repo string, number int64, commentID int64, body string) (bool, error)
	// Archive：某个提交上的全部文件，打成 tar.gz（仓库根在顶层、不带 .git）。调用方负责 Close。
	// pr > 0：提交号按这个合并请求的头提交所在的仓库取（fork 上的合并请求从 fork 取，见 archive.go）；
	// pr = 0：就从 repo 取。仓库 / 合并请求 / 提交不存在 → notFoundError（合并请求不存在的那个是
	// detail 以 pull_request_not_found 开头的 404，见 archive.go）。本地目录模式没有提交的概念，sha / ref / pr 都不参与。
	Archive(ctx context.Context, repo, sha, ref string, pr int64) (*Archive, error)
	Close() error
}

// RepoInfo：RepoLookup 的结果。DefaultBranch / DefaultSHA 是平台默认分支的名字和它当前的提交号；
// 查不到（空仓库、平台的返回里没有、本地目录模式）时为空。
type RepoInfo struct {
	DefaultBranch string
	DefaultSHA    string
}

// repoParts：仓库名按第一个斜杠拆成 owner / name（多余的斜杠留在 name 里，
// group/subgroup/repo 这样的写法因此可用）。要求两段里斜杠分开的每一小段都是普通的名字——字母、数字、. _ -，
// 不是空的，也不是 . 或 ..。仓库名会被拼进平台的接口路径：带着 ../ 请求就可能落到别的仓库的接口上
// （查权限、发评论都从这里过）。
func repoParts(repo string) (string, string, error) {
	owner, name, _ := strings.Cut(repo, "/")
	if name == "" || !plainPath(owner) || !plainPath(name) {
		return "", "", &ForgeError{0, "仓库名要写成 owner/name，得到 " + pyRepr(repo)}
	}
	return owner, name, nil
}

// plainPath：仓库名里斜杠分开的一段或几段，每一小段都是普通的名字（见 plainName）；空串算（owner 可以没有）。
func plainPath(s string) bool {
	if s == "" {
		return true
	}
	for _, seg := range strings.Split(s, "/") {
		if !plainName(seg) {
			return false
		}
	}
	return true
}

// plainName：仓库名的一小段——字母、数字、. _ -，不是空的，也不是 . 或 ..。
func plainName(s string) bool {
	if s == "" || s == "." || s == ".." {
		return false
	}
	for _, r := range s {
		if !('a' <= r && r <= 'z' || 'A' <= r && r <= 'Z' || '0' <= r && r <= '9' || r == '.' || r == '_' || r == '-') {
			return false
		}
	}
	return true
}

// usernameOK：查用户的写权限时，能拼进接口路径的用户名。空的、. 与 ..、带空白或控制字符的、带路径分隔符
// （/ 与 \）、查询串与片段的起始符（? 与 #）、转义符（%）的都不行——这些写法会被平台那边的路由解释成
// 别的路径或别的参数（比如 ../ 让它查到另一个仓库的协作者）。平台用户名里其余的文字（包括中文）照常接受。
func usernameOK(s string) bool {
	if s == "" || s == "." || s == ".." {
		return false
	}
	for _, r := range s {
		if r <= ' ' || r == 0x7f || strings.ContainsRune("/\\?#%", r) {
			return false
		}
	}
	return true
}

func hasWorkflowSuffix(name string) bool {
	for _, s := range workflowSuffixes {
		if strings.HasSuffix(name, s) {
			return true
		}
	}
	return false
}

// noRedirectClient：不跟随重定向（httpx 的缺省行为）——令牌不该跟着 3xx 送到别的地址去。
func noRedirectClient(timeout time.Duration) *http.Client {
	return &http.Client{
		Timeout:   timeout,
		Transport: http.DefaultTransport.(*http.Transport).Clone(),
		CheckRedirect: func(*http.Request, []*http.Request) error {
			return http.ErrUseLastResponse
		},
	}
}

// errKind：传输层错误的类名（取 httpx 异常的类名）——账本里的原因串是同一种记法，可以照着看：连不上 ConnectError、建连超时 ConnectTimeout、等响应超时 ReadTimeout、
// 其余读写错误 ReadError、被取消 Canceled。
func errKind(err error) string {
	if errors.Is(err, context.Canceled) {
		return "Canceled"
	}
	var oe *net.OpError
	if errors.As(err, &oe) && oe.Op == "dial" {
		if isTimeout(err) {
			return "ConnectTimeout"
		}
		return "ConnectError"
	}
	if isTimeout(err) {
		return "ReadTimeout"
	}
	var ue *url.Error
	if errors.As(err, &ue) {
		// 建连阶段的其它失败（TLS 校验、协议不认识 …）：httpx 都归 ConnectError
		return "ConnectError"
	}
	return "ReadError"
}

func isTimeout(err error) bool {
	var ne net.Error
	return errors.As(err, &ne) && ne.Timeout()
}

// drain：把没打算读的响应体读掉再关（连接能复用；上限防恶意超长体）。
func drain(resp *http.Response) {
	_, _ = io.Copy(io.Discard, io.LimitReader(resp.Body, 64<<10))
	_ = resp.Body.Close()
}

// decodeBase64：与 Python 的 base64.b64decode（缺省不校验）同一套规矩：
//   - 字母表（含 =）以外的字符丢掉（换行、空格、URL 安全字母表的 -_ 都算）；非 ASCII 字符直接算错；
//   - 数据字符按 4 个一组解；= 不占位，只是计数——给当前这组凑够了补位就收尾，后面的内容一律丢掉
//     （"YQ==YQ==" 只解出一个字节）；凑不够就继续读；
//   - 数据字符会把补位计数清零（"AA=A" 结尾缺补位 → 错）；
//   - 结尾只剩 1 个数据字符、或补位不够 → 错；末尾多余的位不查。
func decodeBase64(s string) ([]byte, error) {
	var out []byte
	var quad [4]byte
	pos, pad := 0, 0
	tail := func() ([]byte, error) {
		switch pos {
		case 2:
			return append(out, quad[0]<<2|quad[1]>>4), nil
		case 3:
			return append(out, quad[0]<<2|quad[1]>>4, quad[1]<<4|quad[2]>>2), nil
		}
		return nil, errBadBase64
	}
	for i := 0; i < len(s); i++ {
		c := s[i]
		if c >= utf8.RuneSelf {
			return nil, errBadBase64
		}
		if c == '=' {
			pad++
			if pos > 0 && pad >= 4-pos {
				return tail()
			}
			continue
		}
		v := b64Value[c]
		if v < 0 {
			continue
		}
		quad[pos] = byte(v)
		pos++
		pad = 0
		if pos == 4 {
			out = append(out, quad[0]<<2|quad[1]>>4, quad[1]<<4|quad[2]>>2, quad[2]<<6|quad[3])
			pos = 0
		}
	}
	if pos == 0 {
		return out, nil
	}
	if pad < 4-pos {
		return nil, errBadBase64
	}
	return tail()
}

var errBadBase64 = errors.New("base64 解不开")

// b64Value：标准字母表每个字节的取值；不在字母表里的（含 =）是 -1。
var b64Value = func() (t [256]int8) {
	for i := range t {
		t[i] = -1
	}
	for c := byte(0); c < 26; c++ {
		t['A'+c] = int8(c)
		t['a'+c] = int8(c) + 26
	}
	for c := byte(0); c < 10; c++ {
		t['0'+c] = int8(c) + 52
	}
	t['+'], t['/'] = 62, 63
	return t
}()

// ── AtomGit ────────────────────────────────────────────────

type AtomGitForge struct {
	base   *url.URL // 解析好的 API 基址（路径前缀保留，每次请求只换 Path）
	client *http.Client
	token  string

	// 取源码包用的几项（见 archive.go）。地址基址与 git 可执行文件留空取缺省；三个函数留空时就是
	// RepoLookup / CommitExists / pullHead 本身。都留给测试换。
	archiveGit    string
	archiveBase   string
	archiveLookup func(ctx context.Context, repo string) (*RepoInfo, error)
	archiveExists func(ctx context.Context, repo, sha string) (bool, error)
	archivePull   func(ctx context.Context, repo string, pr int64) (string, error)
	archiveHook   archiveHook
	archiveCache  *archiveCache // nil = 不缓存
	prHeads       prHeadCache   // 合并请求的头提交在哪个仓库：按编号缓存一小段时间（见 archive.go）

	// 下面两项给 GitHub 的适配器（GitHubForge，见 forge_github.go）用，AtomGit 自己不留空（gitAuth 留空时
	// AtomGit 用基本认证的 oauth2:<平台令牌>，见 archive.go 的 gitHeader）：
	extraHeaders map[string]string // 每个请求都带的请求头（GitHub 的 Accept / 接口版本）
	gitAuth      string            // git 取源码包时 http.extraHeader 的值；空 = 基本认证的「oauth2:<平台令牌>」

	// 本账号在平台上的用户名：第一次回写合并请求评论时问一次平台（见 OwnLogin），之后一直用。令牌不变账号就不变；
	// 问失败了不记，下一次回写再问。
	ownMu    sync.Mutex
	ownLogin string
}

func NewAtomGitForge(apiBase, token string, timeout time.Duration) *AtomGitForge {
	// 配置阶段校验过 base_url；这里解析失败只会让每个请求都报「建连失败」，不会崩
	base, err := url.Parse(strings.TrimRight(apiBase, "/"))
	if err != nil || base.Scheme == "" || base.Host == "" {
		base = &url.URL{Opaque: strings.TrimRight(apiBase, "/")}
	}
	return &AtomGitForge{
		base:   base,
		client: noRedirectClient(timeout),
		token:  token,
	}
}

func (f *AtomGitForge) Close() error {
	f.client.CloseIdleConnections()
	return nil
}

// forgeURL：基址 + 接口路径 + 查询串。路径里的空格 / 中文 / # ? 按字符转义（httpx 拼地址也是这么做的），
// `/` 原样保留。
func (f *AtomGitForge) forgeURL(path string, query url.Values) string {
	u := *f.base
	if u.Opaque != "" {
		u.Opaque += path
	} else {
		u.Path = u.Path + path
		u.RawPath = ""
	}
	u.RawQuery = ""
	u.Fragment = ""
	if len(query) > 0 {
		u.RawQuery = query.Encode()
	}
	return u.String()
}

// request：发一个请求。连不上 / 超时 / 限流 / 平台 5xx 都包成 ForgeError，交给引擎按退避重试。
func (f *AtomGitForge) request(ctx context.Context, method, path string, query url.Values, body []byte) (*http.Response, error) {
	u := f.forgeURL(path, query)
	var rdr io.Reader
	if body != nil {
		rdr = bytes.NewReader(body)
	}
	req, err := http.NewRequestWithContext(ctx, method, u, rdr)
	if err != nil {
		return nil, &ForgeError{0, method + " " + path + ": " + errKind(err)}
	}
	req.Header.Set("Accept", "application/json")
	for k, v := range f.extraHeaders {
		req.Header.Set(k, v)
	}
	if body != nil {
		req.Header.Set("Content-Type", "application/json")
	}
	if f.token != "" {
		req.Header.Set("Authorization", "Bearer "+f.token) // 旧网关与 SDK 都是 Bearer
	}
	resp, err := f.client.Do(req)
	if err != nil {
		return nil, &ForgeError{0, method + " " + path + ": " + errKind(err)}
	}
	if resp.StatusCode == http.StatusTooManyRequests || resp.StatusCode >= 500 {
		// 限流 / 平台侧故障：交给引擎按退避重试
		what := method + " " + path
		if resp.StatusCode == http.StatusTooManyRequests {
			if retryAfter := cleanRetryAfter(resp.Header.Get("Retry-After")); retryAfter != "" {
				// 平台说了等多久：带在错上，按提交取源码包的接口把它透传给调用方（见 rateLimited）。
				// 它还是一个 ForgeError，引擎那边看不出区别；没给 Retry-After 的 429 就是普通的 ForgeError。
				drain(resp)
				return nil, &rateLimited{&ForgeError{resp.StatusCode, what}, retryAfter}
			}
		}
		drain(resp)
		return nil, &ForgeError{resp.StatusCode, what}
	}
	return resp, nil
}

// readJSON：读完响应体并解析。404 → (nil, nil)；其它 4xx → ForgeError；不是 JSON → ForgeError。
// 调用后响应体已关闭。
func readJSON(resp *http.Response, what string) (any, error) {
	defer resp.Body.Close()
	if resp.StatusCode == http.StatusNotFound {
		return nil, nil
	}
	if resp.StatusCode >= 400 {
		return nil, &ForgeError{resp.StatusCode, what}
	}
	data, err := io.ReadAll(io.LimitReader(resp.Body, forgeBodyRead))
	if err != nil {
		return nil, &ForgeError{0, what + ": " + errKind(err)}
	}
	if len(data) >= forgeBodyRead {
		return nil, &ForgeError{resp.StatusCode, what + ": 响应过大"}
	}
	v, err := decodeJSON(data)
	if err != nil {
		return nil, &ForgeError{resp.StatusCode, what + ": 响应不是 JSON"}
	}
	return v, nil
}

func (f *AtomGitForge) ListDir(ctx context.Context, repo, path, ref string) ([]map[string]any, error) {
	owner, name, err := repoParts(repo)
	if err != nil {
		return nil, err
	}
	resp, err := f.request(ctx, http.MethodGet, "/repos/"+owner+"/"+name+"/contents/"+path,
		url.Values{"ref": {ref}}, nil)
	if err != nil {
		return nil, err
	}
	data, err := readJSON(resp, fmt.Sprintf("列目录 %s@%s", path, trunc(ref, 12)))
	if err != nil || data == nil {
		return nil, err
	}
	switch x := data.(type) {
	case map[string]any:
		return []map[string]any{x}, nil
	case []any:
		out := []map[string]any{}
		for _, item := range x {
			if m, ok := item.(map[string]any); ok {
				out = append(out, m)
			}
		}
		return out, nil
	}
	return []map[string]any{}, nil
}

func (f *AtomGitForge) ListWorkflows(ctx context.Context, repo, ref, workflowDir string) ([]string, error) {
	entries, err := f.ListDir(ctx, repo, workflowDir, ref)
	if err != nil {
		return nil, err
	}
	var names []string
	for _, e := range entries {
		if pyStr(or(e["type"], "file")) == "dir" {
			continue
		}
		name := pyStr(or(e["name"], ""))
		if hasWorkflowSuffix(strings.ToLower(name)) {
			names = append(names, name)
		}
	}
	sort.Strings(names)
	out := []string{}
	folder := strings.Trim(workflowDir, "/")
	for _, n := range names {
		if n != "" {
			out = append(out, folder+"/"+n)
		}
	}
	return out, nil
}

func (f *AtomGitForge) ReadFile(ctx context.Context, repo, path, ref string) (*string, error) {
	owner, name, err := repoParts(repo)
	if err != nil {
		return nil, err
	}
	resp, err := f.request(ctx, http.MethodGet, "/repos/"+owner+"/"+name+"/contents/"+path,
		url.Values{"ref": {ref}}, nil)
	if err != nil {
		return nil, err
	}
	data, err := readJSON(resp, fmt.Sprintf("取文件 %s@%s", path, trunc(ref, 12)))
	if err != nil {
		return nil, err
	}
	m, isMap := data.(map[string]any)
	if !isMap || m["type"] == "dir" {
		return nil, nil
	}
	content := pyStr(or(m["content"], ""))
	var raw []byte
	if strings.ToLower(pyStr(or(m["encoding"], ""))) == "base64" {
		raw, err = decodeBase64(content)
		if err != nil {
			return nil, &ForgeError{0, "取文件 " + path + ": base64 解不开"}
		}
	} else {
		raw = []byte(content)
	}
	if len(raw) > maxFileBytes {
		return nil, &ForgeError{0, fmt.Sprintf("取文件 %s: 超过 %d 字节", path, maxFileBytes)}
	}
	s := pyUTF8Replace(raw)
	return &s, nil
}

func (f *AtomGitForge) PullRequestFiles(ctx context.Context, repo string, number int64) ([]string, error) {
	owner, name, err := repoParts(repo)
	if err != nil {
		return nil, err
	}
	out := []string{}
	for page := 1; page <= commentPages; page++ {
		resp, err := f.request(ctx, http.MethodGet, fmt.Sprintf("/repos/%s/%s/pulls/%d/files", owner, name, number),
			url.Values{"per_page": {"100"}, "page": {strconv.Itoa(page)}}, nil)
		if err != nil {
			return nil, err
		}
		data, err := readJSON(resp, fmt.Sprintf("取 PR #%d 变更文件", number))
		if err != nil {
			return nil, err
		}
		arr, isList := data.([]any)
		if !isList {
			if page == 1 {
				return nil, nil
			}
			return out, nil
		}
		for _, item := range arr {
			m, ok := item.(map[string]any)
			if !ok {
				continue
			}
			path := or(or(or(m["filename"], m["path"]), m["file_name"]), m["new_path"])
			if truthy(path) {
				s := pyStr(path) // 待实发核实：字段名
				if !containsString(out, s) {
					out = append(out, s)
				}
			}
		}
		if len(arr) < 100 {
			break
		}
	}
	return out, nil
}

// UserPermission：→ 权限字符串（交 isWritePermission 映射成 write_access）；查不出来 → nil。
// 不是协作者（404）= 没有写权限，给 "read"——这是确定的「没有」，不是未知。
// 待实发核实：返回体的字段名与取值（文档页只有路径）。
func (f *AtomGitForge) UserPermission(ctx context.Context, repo, username string) (*string, error) {
	owner, name, err := repoParts(repo)
	if err != nil {
		return nil, err
	}
	// 用户名会被拼进接口路径：带着路径分隔符、查询串的起始符、转义符的用户名不去问平台，直接当「没有写权限」
	// （见 usernameOK）。中文等别的文字照常去问——平台上确实有中文用户名
	if !usernameOK(username) {
		s := "read"
		return &s, nil
	}
	resp, err := f.request(ctx, http.MethodGet,
		"/repos/"+owner+"/"+name+"/collaborators/"+username+"/permission", nil, nil)
	if err != nil {
		return nil, err
	}
	defer drain(resp)
	if resp.StatusCode == http.StatusNotFound {
		s := "read" // 不是协作者 = 没有写权限
		return &s, nil
	}
	if resp.StatusCode >= 400 {
		return nil, nil
	}
	data, err := io.ReadAll(io.LimitReader(resp.Body, forgeBodyRead))
	if err != nil {
		return nil, nil
	}
	v, err := decodeJSON(data)
	if err != nil {
		return nil, nil
	}
	m, ok := v.(map[string]any)
	if !ok {
		return nil, nil
	}
	level := or(or(m["permission"], m["permission_level"]), m["access_level"])
	if truthy(level) {
		s := strings.ToLower(pyStr(level))
		return &s, nil
	}
	return nil, nil
}

func (f *AtomGitForge) ResolveSHA(ctx context.Context, repo, ref string) (*string, error) {
	if LooksLikeSHA(ref) {
		return &ref, nil
	}
	owner, name, err := repoParts(repo)
	if err != nil {
		return nil, err
	}
	resp, err := f.request(ctx, http.MethodGet, "/repos/"+owner+"/"+name+"/commits/"+ref, nil, nil)
	if err != nil {
		return nil, err
	}
	data, err := readJSON(resp, "解析 "+ref)
	if err != nil {
		return nil, err
	}
	var sha any
	if m, ok := data.(map[string]any); ok {
		sha = m["sha"]
	}
	if !truthy(sha) {
		resp, err = f.request(ctx, http.MethodGet, "/repos/"+owner+"/"+name+"/branches/"+ref, nil, nil)
		if err != nil {
			return nil, err
		}
		branch, err := readJSON(resp, "解析分支 "+ref)
		if err != nil {
			return nil, err
		}
		if bm, ok := branch.(map[string]any); ok {
			sha = obj(bm["commit"])["sha"]
		} else {
			sha = nil
		}
	}
	if truthy(sha) {
		s := pyStr(sha)
		return &s, nil
	}
	return nil, nil
}

// branchPages：查默认分支时分支表最多翻几页（每页 100 条）。默认分支通常排在前面，翻满还没找到就当没有。
const branchPages = 5

// RepoLookup：查分支表，找出默认分支。分支表回 404 = 仓库不存在。
func (f *AtomGitForge) RepoLookup(ctx context.Context, repo string) (*RepoInfo, error) {
	owner, name, err := repoParts(repo)
	if err != nil {
		return nil, err
	}
	info := &RepoInfo{}
	for page := 1; page <= branchPages; page++ {
		resp, err := f.request(ctx, http.MethodGet, "/repos/"+owner+"/"+name+"/branches",
			url.Values{"per_page": {"100"}, "page": {strconv.Itoa(page)}}, nil)
		if err != nil {
			return nil, err
		}
		data, err := readJSON(resp, "查仓库 "+repo)
		if err != nil || data == nil {
			return nil, err // 404：仓库不存在（data 为 nil）
		}
		arr, isList := data.([]any)
		if !isList {
			break
		}
		for _, item := range arr {
			m, isMap := item.(map[string]any)
			if !isMap || !truthy(m["default_branch"]) {
				continue
			}
			info.DefaultBranch = pyStr(or(m["name"], ""))
			info.DefaultSHA = pyStr(or(obj(m["commit"])["sha"], ""))
		}
		if len(arr) < 100 {
			break
		}
	}
	return info, nil
}

// CommitExists：GET /repos/{owner}/{repo}/commits/{sha}，404 = 没有这个提交。
func (f *AtomGitForge) CommitExists(ctx context.Context, repo, sha string) (bool, error) {
	owner, name, err := repoParts(repo)
	if err != nil {
		return false, err
	}
	resp, err := f.request(ctx, http.MethodGet, "/repos/"+owner+"/"+name+"/commits/"+sha, nil, nil)
	if err != nil {
		return false, err
	}
	data, err := readJSON(resp, "查提交 "+trunc(sha, 12))
	if err != nil {
		return false, err
	}
	return data != nil, nil
}

// ── 漏事件对账要用的三个只读查询（ForgeHeads，见 reconcile.go）──────
//
// 三条路径 AtomGit 与 GitHub 同形，所以 GitHubForge 直接用这一份实现（两个平台只差请求头）。
// 合并请求列表与提交详情的应答里，两个平台叫法不同的字段（编号 iid / number、作者 username / login、头提交
// last_commit.id / head.sha …）按候选逐个读。AtomGit 这两条接口的应答里取到的都是每个候选里的第一个。

// headsPage：对账只看每个列表的第一页（每页 100 条）——分支、打开着的合并请求超过 100 个的仓库，后面的不对账。
const headsPage = "100"

// BranchHeads：GET /repos/{owner}/{repo}/branches?per_page=100——每个分支当前指向的提交。
// 仓库不存在（或令牌看不到它）→ 空表，不是错。
func (f *AtomGitForge) BranchHeads(ctx context.Context, repo string) ([]BranchHead, error) {
	owner, name, err := repoParts(repo)
	if err != nil {
		return nil, err
	}
	resp, err := f.request(ctx, http.MethodGet, "/repos/"+owner+"/"+name+"/branches",
		url.Values{"per_page": {headsPage}}, nil)
	if err != nil {
		return nil, err
	}
	data, err := readJSON(resp, "列分支 "+repo)
	if err != nil || data == nil {
		return nil, err
	}
	items, _ := data.([]any)
	out := make([]BranchHead, 0, len(items))
	for _, item := range items {
		m, _ := item.(map[string]any)
		if branch := firstText(m["name"]); branch != "" {
			out = append(out, BranchHead{Name: branch, SHA: firstText(obj(m["commit"])["sha"])})
		}
	}
	return out, nil
}

// OpenPullHeads：GET /repos/{owner}/{repo}/pulls?state=open&per_page=100——打开着的合并请求当前的头提交。
func (f *AtomGitForge) OpenPullHeads(ctx context.Context, repo string) ([]PullHead, error) {
	owner, name, err := repoParts(repo)
	if err != nil {
		return nil, err
	}
	resp, err := f.request(ctx, http.MethodGet, "/repos/"+owner+"/"+name+"/pulls",
		url.Values{"state": {"open"}, "per_page": {headsPage}}, nil)
	if err != nil {
		return nil, err
	}
	data, err := readJSON(resp, "列合并请求 "+repo)
	if err != nil || data == nil {
		return nil, err
	}
	items, _ := data.([]any)
	out := make([]PullHead, 0, len(items))
	for _, item := range items {
		m, _ := item.(map[string]any)
		number, nerr := pyInt(or(m["number"], m["iid"]))
		if nerr != nil || number <= 0 {
			continue
		}
		head, base := obj(m["head"]), obj(m["base"])
		author := obj(or(m["user"], m["author"]))
		headRepo := obj(head["repo"])
		out = append(out, PullHead{
			Number:    number,
			Title:     firstText(m["title"]),
			Author:    firstText(author["login"], author["username"]),
			HeadSHA:   firstText(head["sha"], obj(m["last_commit"])["id"], m["last_commit_id"]),
			HeadRef:   firstText(head["ref"], m["source_branch"]),
			HeadRepo:  strings.Trim(firstText(headRepo["full_name"], headRepo["path_with_namespace"]), "/"),
			BaseRef:   firstText(base["ref"], m["target_branch"]),
			UpdatedAt: firstText(m["updated_at"]),
		})
	}
	return out, nil
}

// CommitFacts：GET /repos/{owner}/{repo}/commits/{sha}——提交的说明与作者；404 → (nil, nil)。
func (f *AtomGitForge) CommitFacts(ctx context.Context, repo, sha string) (*CommitFacts, error) {
	owner, name, err := repoParts(repo)
	if err != nil {
		return nil, err
	}
	if !LooksLikeSHA(sha) {
		return nil, &ValueError{Msg: "提交号的格式不对"}
	}
	resp, err := f.request(ctx, http.MethodGet, "/repos/"+owner+"/"+name+"/commits/"+sha, nil, nil)
	if err != nil {
		return nil, err
	}
	data, err := readJSON(resp, "查提交 "+trunc(sha, 12))
	if err != nil || data == nil {
		return nil, err
	}
	m, _ := data.(map[string]any)
	detail := obj(m["commit"])
	author := obj(or(m["author"], detail["author"]))
	return &CommitFacts{
		Message: firstText(detail["message"], m["message"], m["title"]),
		Author:  firstText(author["login"], author["username"], m["author_username"]),
	}, nil
}

// firstText：按顺序取第一个非空字符串（只有空白的也当空）。
func firstText(vals ...any) string {
	for _, v := range vals {
		if s := strings.TrimSpace(pyStr(or(v, ""))); s != "" {
			return s
		}
	}
	return ""
}

// commentAPI：一个平台的合并请求评论接口——列出一个合并请求上的评论、改其中一条（带评论编号）的接口路径。
// 发评论与列出是同一个路径。AtomGit 与 GitHub 的这两条路径不同（见 atomgitComments / githubComments），
// 请求与应答的形状一样，所以三个动作的实现在 listComments / postComment / patchComment 里共用。
type commentAPI struct {
	list  func(owner, name string, number int64) string
	patch func(owner, name string, commentID int64) string
}

var atomgitComments = commentAPI{
	list: func(owner, name string, number int64) string {
		return fmt.Sprintf("/repos/%s/%s/pulls/%d/comments", owner, name, number)
	},
	patch: func(owner, name string, commentID int64) string {
		return fmt.Sprintf("/repos/%s/%s/pulls/comments/%d", owner, name, commentID)
	},
}

func (f *AtomGitForge) ListPRComments(ctx context.Context, repo string, number int64) ([]map[string]any, error) {
	return f.listComments(ctx, repo, number, atomgitComments)
}

// listComments：列出一个合并请求上的评论，每页 100 条、最多翻 commentPages 页。每一项原样给回（至少有 id 与 body）。
func (f *AtomGitForge) listComments(ctx context.Context, repo string, number int64, api commentAPI) ([]map[string]any, error) {
	owner, name, err := repoParts(repo)
	if err != nil {
		return nil, err
	}
	out := []map[string]any{}
	for page := 1; page <= commentPages; page++ {
		resp, err := f.request(ctx, http.MethodGet, api.list(owner, name, number),
			url.Values{"per_page": {"100"}, "page": {strconv.Itoa(page)}}, nil)
		if err != nil {
			return nil, err
		}
		data, err := readJSON(resp, fmt.Sprintf("取 PR #%d 评论", number))
		if err != nil {
			return nil, err
		}
		arr, ok := data.([]any)
		if !ok {
			break
		}
		for _, item := range arr {
			if m, ok := item.(map[string]any); ok {
				out = append(out, m)
			}
		}
		if len(arr) < 100 {
			break
		}
	}
	return out, nil
}

// sendBody：POST / PATCH 带 {"body": …}，返回没读的响应（调用方自己关）。
func (f *AtomGitForge) sendBody(ctx context.Context, method, path string, body string) (*http.Response, error) {
	payload, err := marshalBody(map[string]any{"body": body})
	if err != nil {
		return nil, &ForgeError{0, method + " " + path + ": " + errKind(err)}
	}
	return f.request(ctx, method, path, nil, payload)
}

func (f *AtomGitForge) PostPRComment(ctx context.Context, repo string, number int64, body string) (*int64, error) {
	return f.postComment(ctx, repo, number, atomgitComments, body)
}

// postComment：在合并请求上发一条评论。应答解析不出来（没有 id、不是 JSON……）时评论已经发出去了，
// 所以给回 (nil, nil)——调用方下一次列评论时能看见它。
func (f *AtomGitForge) postComment(ctx context.Context, repo string, number int64, api commentAPI, body string) (*int64, error) {
	owner, name, err := repoParts(repo)
	if err != nil {
		return nil, err
	}
	resp, err := f.sendBody(ctx, http.MethodPost, api.list(owner, name, number), body)
	if err != nil {
		return nil, err
	}
	defer drain(resp)
	if resp.StatusCode != http.StatusOK && resp.StatusCode != http.StatusCreated {
		return nil, &ForgeError{resp.StatusCode, fmt.Sprintf("发 PR #%d 评论", number)}
	}
	data, err := io.ReadAll(io.LimitReader(resp.Body, forgeBodyRead))
	if err != nil {
		return nil, nil
	}
	v, err := decodeJSON(data)
	if err != nil {
		return nil, nil
	}
	m, ok := v.(map[string]any)
	if !ok {
		return nil, nil
	}
	cid, present := m["id"]
	if !present || cid == nil {
		return nil, nil
	}
	if n, err := pyInt(cid); err == nil {
		return &n, nil
	}
	return nil, nil
}

func (f *AtomGitForge) UpdatePRComment(ctx context.Context, repo string, number int64, commentID int64, body string) (bool, error) {
	return f.patchComment(ctx, repo, number, commentID, atomgitComments, body)
}

// patchComment：改一条已经发出去的评论。
func (f *AtomGitForge) patchComment(ctx context.Context, repo string, number, commentID int64, api commentAPI, body string) (bool, error) {
	owner, name, err := repoParts(repo)
	if err != nil {
		return false, err
	}
	resp, err := f.sendBody(ctx, http.MethodPatch, api.patch(owner, name, commentID), body)
	if err != nil {
		return false, err
	}
	defer drain(resp)
	if resp.StatusCode != http.StatusOK && resp.StatusCode != http.StatusNoContent {
		return false, &ForgeError{resp.StatusCode, fmt.Sprintf("更新 PR #%d 评论 %d", number, commentID)}
	}
	return true, nil
}

// OwnLogin：这套令牌在平台上是哪个账号（用户名）。回写合并请求评论时要按作者认出自己以前发的评论（见 writeback.go 的 commentIdentity），所以先要知道「自己」是谁。第一次用到时问平台一次，之后一直用缓存的；
// 平台没答出来时给回错误、不缓存——调用方拿不到用户名就一条评论都不改，下一次回写再来问。
// GitHub 的适配器沿用这一条：接口路径相同，只是请求头不一样（extraHeaders）。
func (f *AtomGitForge) OwnLogin(ctx context.Context) (string, error) {
	f.ownMu.Lock()
	defer f.ownMu.Unlock()
	if f.ownLogin != "" {
		return f.ownLogin, nil
	}
	const what = "取本账号在平台上的用户名"
	resp, err := f.request(ctx, http.MethodGet, "/user", nil, nil)
	if err != nil {
		return "", err
	}
	data, err := readJSON(resp, what)
	if err != nil {
		return "", err
	}
	m, _ := data.(map[string]any)
	// 用户名的字段名以平台的文档为准：AtomGit 与 GitHub 都是 login；有的兼容实现叫 username
	login := firstText(or(m["login"], m["username"]))
	if login == "" {
		return "", &ForgeError{0, what + "：平台的应答里没有用户名"}
	}
	f.ownLogin = login
	return login, nil
}

// ── 本地目录（测试用） ──────────────────────────────────────

// LocalForge：仓库就是本地目录 <root>/<owner>/<name>（忽略 ref，目录里只有一份检出）。
// 仓库目录先按 owner/name 原样找，目录不在时按不分大小写的目录名回退一次（见 repoDir）。
// 评论不真发，落到 <root>/_comments.jsonl：每次 post / patch 追加一行事件，读取时重放出当前状态。
// 写权限：用户名在 writers 里 = push，否则 read。
type LocalForge struct {
	root    string
	writers map[string]bool
	mu      sync.Mutex
	log     string
	// subdirs：列一个目录下的子目录名，仓库目录回退时用。留成字段是给测试换成固定的清单
	// （Windows 的目录不分大小写，造不出「只差大小写」的两个目录）。
	subdirs func(dir string) ([]string, error)
}

func NewLocalForge(root string, writers map[string]bool) *LocalForge {
	return &LocalForge{root: root, writers: writers, log: filepath.Join(root, "_comments.jsonl"), subdirs: realSubdirs}
}

func (f *LocalForge) Close() error { return nil }

func resolvePath(p string) string {
	abs, err := filepath.Abs(p)
	if err != nil {
		abs = filepath.Clean(p)
	}
	if real, err := filepath.EvalSymlinks(abs); err == nil {
		return real
	}
	return abs // 不存在：Python 的 resolve(strict=False) 也是原样的绝对路径
}

func withinDir(base, target string) bool {
	rel, err := filepath.Rel(base, target)
	if err != nil {
		return false
	}
	return rel != ".." && !strings.HasPrefix(rel, ".."+string(filepath.Separator))
}

// repoDir：仓库对应的本地目录。先按请求里的写法原样找，目录在就用它；不在时，repo 是 owner/name 两段普通目录名的，
// 在根目录下按不分大小写的目录名回退一次（foldRepoDir）——控制面登记的仓库名统一存成小写，回调接入层时传来的
// 也就是小写，而磁盘上的目录名可以是别的写法（OpenHarmonyPCDeveloper/…）。
// 回退也找不到、或者说不准是哪个时，照旧给出原样的路径，调用方各自按「仓库不存在」办。
// 越界的护栏不变：原样的路径与回退找到的目录都要落在根目录里。
func (f *LocalForge) repoDir(repo string) (string, error) {
	rel := filepath.FromSlash(repo)
	target := resolvePath(filepath.Join(f.root, rel))
	if strings.HasPrefix(rel, string(filepath.Separator)) {
		// 与 pathlib 一致：绝对路径不拼在 root 后面
		target = resolvePath(rel)
	}
	_, _, nameErr := repoParts(repo)
	if nameErr != nil && !strings.Contains(repo, "/") {
		// 没有斜杠的写法（单独一个名字、".."、空）先按仓库名报
		return "", nameErr
	}
	base := resolvePath(f.root)
	if base != target && !withinDir(base, target) {
		return "", &ForgeError{0, "仓库路径越界: " + repo}
	}
	// 越界的先按越界报；其余不合规矩的写法（带 ./ 或 ../ 的段、空的小段）与其它入口同一个说法
	if nameErr != nil {
		return "", nameErr
	}
	if isDir(target) {
		return target, nil
	}
	if dir, ok := f.foldRepoDir(base, repo); ok {
		return dir, nil
	}
	return target, nil
}

// foldRepoDir：在 base 下给 owner、name 各找一次「不分大小写同名」的子目录，给出实际那个目录（符号链接解开以后的）。
// 只有恰好 owner/name 两段、两段都是普通目录名的写法才回退；每一层恰好一个候选才算找到——同一层有多个目录名
// 只差大小写时说不准是哪个，不挑。
func (f *LocalForge) foldRepoDir(base, repo string) (string, bool) {
	owner, name, ok := plainRepoName(repo)
	if !ok {
		return "", false
	}
	ownerDir, ok := oneFoldedSubdir(base, owner, f.subdirs)
	if !ok {
		return "", false
	}
	dir, ok := oneFoldedSubdir(ownerDir, name, f.subdirs)
	if !ok {
		return "", false
	}
	real := resolvePath(dir)
	if base != real && !withinDir(base, real) {
		return "", false
	}
	return real, true
}

// oneFoldedSubdir：dir 下名字与 want 不分大小写相同的子目录，恰好一个时给出它的路径。
// 没有、不止一个、目录列不出来，都算没有。
func oneFoldedSubdir(dir, want string, subdirs func(string) ([]string, error)) (string, bool) {
	names, err := subdirs(dir)
	if err != nil {
		return "", false
	}
	var hit string
	n := 0
	for _, name := range names {
		if !strings.EqualFold(name, want) {
			continue
		}
		hit, n = name, n+1
	}
	if n != 1 {
		return "", false
	}
	return filepath.Join(dir, hit), true
}

// plainRepoName：repo 恰好是 owner/name 两段、两段都是普通目录名（不空，不是 . 或 ..，里面没有路径分隔符）时给出这两段。
func plainRepoName(repo string) (owner, name string, ok bool) {
	owner, name, err := repoParts(repo)
	if err != nil || !plainDirName(owner) || !plainDirName(name) {
		return "", "", false
	}
	return owner, name, true
}

func plainDirName(s string) bool {
	return s != "" && s != "." && s != ".." && !strings.ContainsAny(s, `/\`)
}

// realSubdirs：一个目录下的子目录名（符号链接跟过去看）。
func realSubdirs(dir string) ([]string, error) {
	entries, err := os.ReadDir(dir)
	if err != nil {
		return nil, err
	}
	names := make([]string, 0, len(entries))
	for _, e := range entries {
		if isDir(filepath.Join(dir, e.Name())) {
			names = append(names, e.Name())
		}
	}
	return names, nil
}

// isDir：这个路径是一个目录（符号链接跟过去看）。
func isDir(path string) bool {
	info, err := os.Stat(path)
	return err == nil && info.IsDir()
}

func (f *LocalForge) ListWorkflows(ctx context.Context, repo, ref, workflowDir string) ([]string, error) {
	dir, err := f.repoDir(repo)
	if err != nil {
		return nil, err
	}
	folder := filepath.Join(dir, filepath.FromSlash(strings.Trim(workflowDir, "/")))
	entries, err := os.ReadDir(folder)
	if err != nil {
		return []string{}, nil // 不是目录 / 不存在
	}
	var names []string
	for _, e := range entries {
		info, err := os.Stat(filepath.Join(folder, e.Name()))
		if err != nil || !info.Mode().IsRegular() {
			continue
		}
		if hasWorkflowSuffix(strings.ToLower(e.Name())) {
			names = append(names, e.Name())
		}
	}
	sort.Strings(names)
	out := make([]string, 0, len(names))
	for _, n := range names {
		out = append(out, strings.Trim(workflowDir, "/")+"/"+n)
	}
	return out, nil
}

func (f *LocalForge) ReadFile(ctx context.Context, repo, path, ref string) (*string, error) {
	dir, err := f.repoDir(repo)
	if err != nil {
		return nil, err
	}
	target := filepath.Join(dir, filepath.FromSlash(path))
	info, err := os.Stat(target)
	if err != nil || !info.Mode().IsRegular() {
		return nil, nil
	}
	// 先按文件大小判上限，再读。
	// stat 之后、读之前文件被换大的那一种由下面的复核兜住。
	if info.Size() > maxFileBytes {
		return nil, &ForgeError{0, fmt.Sprintf("取文件 %s: 超过 %d 字节", path, maxFileBytes)}
	}
	raw, err := os.ReadFile(target)
	if err != nil {
		return nil, &OSError{err}
	}
	if len(raw) > maxFileBytes {
		return nil, &ForgeError{0, fmt.Sprintf("取文件 %s: 超过 %d 字节", path, maxFileBytes)}
	}
	s := pyUTF8Replace(raw)
	return &s, nil
}

func (f *LocalForge) PullRequestFiles(ctx context.Context, repo string, number int64) ([]string, error) {
	return nil, nil
}

func (f *LocalForge) UserPermission(ctx context.Context, repo, username string) (*string, error) {
	s := "read"
	if f.writers[username] {
		s = "push"
	}
	return &s, nil
}

func (f *LocalForge) ResolveSHA(ctx context.Context, repo, ref string) (*string, error) {
	if LooksLikeSHA(ref) {
		return &ref, nil
	}
	sum := sha1.Sum([]byte(ref))
	s := hex.EncodeToString(sum[:])
	return &s, nil
}

// RepoLookup：仓库目录在就是存在；本地目录只有一份检出，没有「默认分支」。
func (f *LocalForge) RepoLookup(ctx context.Context, repo string) (*RepoInfo, error) {
	dir, err := f.repoDir(repo)
	if err != nil {
		return nil, err
	}
	info, err := os.Stat(dir)
	if err != nil || !info.IsDir() {
		return nil, nil
	}
	return &RepoInfo{}, nil
}

// CommitExists：本地目录模式不按提交取文件（ref 一律忽略），没有「提交不存在」这回事。
func (f *LocalForge) CommitExists(context.Context, string, string) (bool, error) {
	return true, nil
}

// events：评论日志的全部事件（一行一个 JSON）。
func (f *LocalForge) events() ([]map[string]any, error) {
	data, err := os.ReadFile(f.log)
	if errors.Is(err, fs.ErrNotExist) {
		return nil, nil
	}
	if err != nil {
		return nil, &OSError{err}
	}
	var out []map[string]any
	for _, line := range splitLines(string(data)) {
		if strings.TrimSpace(line) == "" {
			continue
		}
		v, err := decodeJSON([]byte(line))
		if err != nil {
			return nil, &ValueError{Msg: "评论日志里有解不开的行: " + err.Error()}
		}
		m, ok := v.(map[string]any)
		if !ok {
			return nil, &ValueError{Msg: "评论日志里有不是对象的行: " + trunc(line, 200)}
		}
		out = append(out, m)
	}
	return out, nil
}

// evInt：事件里的整数字段——只认整数（Python 的 isinstance(ev.get("id"), int)：1.0 这样的浮点不算）。
func evInt(ev map[string]any, key string) (int64, bool) {
	v, ok := ev[key]
	if !ok {
		return 0, false
	}
	switch x := v.(type) {
	case json.Number:
		if n, err := strconv.ParseInt(x.String(), 10, 64); err == nil {
			return n, true
		}
	case int64:
		return x, true
	}
	return 0, false
}

func (f *LocalForge) ListPRComments(ctx context.Context, repo string, number int64) ([]map[string]any, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	events, err := f.events()
	if err != nil {
		return nil, err
	}
	type current struct {
		id   int64
		body any
	}
	order := []int64{}
	currentByID := map[int64]*current{}
	for _, ev := range events {
		if _, ok := ev["repo"]; !ok || !pyEq(ev["repo"], repo) {
			continue
		}
		n, ok := evInt(ev, "number")
		if !ok || n != number {
			continue
		}
		id, hasID := evInt(ev, "id")
		if !hasID {
			continue
		}
		switch pyStr(or(ev["op"], "")) {
		case "post":
			if _, seen := currentByID[id]; !seen {
				order = append(order, id)
			}
			currentByID[id] = &current{id: id, body: ev["body"]}
		case "patch":
			if c, ok := currentByID[id]; ok {
				c.body = ev["body"]
			}
		}
	}
	out := make([]map[string]any, 0, len(order))
	for _, id := range order {
		out = append(out, map[string]any{"id": id, "body": currentByID[id].body})
	}
	return out, nil
}

type commentEvent struct {
	Op     string `json:"op"`
	Repo   string `json:"repo"`
	Number int64  `json:"number"`
	ID     int64  `json:"id"`
	Body   string `json:"body"`
	At     int64  `json:"at"`
}

func (f *LocalForge) append(rec commentEvent) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	if err := os.MkdirAll(filepath.Dir(f.log), 0o755); err != nil {
		return &OSError{err}
	}
	var buf bytes.Buffer
	enc := json.NewEncoder(&buf)
	enc.SetEscapeHTML(false) // 与 json.dumps(ensure_ascii=False) 一致：中文和 emoji 原样写
	if err := enc.Encode(rec); err != nil {
		return &OSError{err}
	}
	fh, err := os.OpenFile(f.log, os.O_APPEND|os.O_CREATE|os.O_WRONLY, 0o644)
	if err != nil {
		return &OSError{err}
	}
	defer fh.Close()
	if _, err := fh.Write(buf.Bytes()); err != nil { // Encode 自带换行
		return &OSError{err}
	}
	return nil
}

func (f *LocalForge) PostPRComment(ctx context.Context, repo string, number int64, body string) (*int64, error) {
	f.mu.Lock()
	events, err := f.events()
	if err != nil {
		f.mu.Unlock()
		return nil, err
	}
	cid := int64(1)
	anyID := false
	for _, ev := range events {
		if id, ok := evInt(ev, "id"); ok && (!anyID || id >= cid) {
			cid = id + 1
			anyID = true
		}
	}
	f.mu.Unlock()
	if err := f.append(commentEvent{
		Op: "post", Repo: repo, Number: number, ID: cid, Body: body, At: wallClock().Unix(),
	}); err != nil {
		return nil, err
	}
	return &cid, nil
}

func (f *LocalForge) UpdatePRComment(ctx context.Context, repo string, number int64, commentID int64, body string) (bool, error) {
	if err := f.append(commentEvent{
		Op: "patch", Repo: repo, Number: number, ID: commentID, Body: body, At: wallClock().Unix(),
	}); err != nil {
		return false, err
	}
	return true, nil
}

// isWritePermission：权限字符串 → write_access：push / admin 类 = true，其余已知值 = false，nil = 未知。
func isWritePermission(level *string) *bool {
	if level == nil {
		return nil
	}
	ok := writePermissions[strings.ToLower(*level)]
	return &ok
}

// writeAccessOf：同上，给的是事件体里要放的值（true / false / nil=未知），省得调用方再解一次指针。
func writeAccessOf(level *string) any {
	if level == nil {
		return nil
	}
	return writePermissions[strings.ToLower(*level)]
}

func containsString(list []string, s string) bool {
	for _, x := range list {
		if x == s {
			return true
		}
	}
	return false
}
