// Package dispatch 是控制面回调 CI 接入层的 HTTP 客户端与手动触发入口的三段业务。
//
// 托管平台不会发 workflow_dispatch。用户在页面上点「运行工作流 / 重新触发」时，控制面自己合成不了事件
// （工作流文件在托管平台上，控制面取不到），所以反过来调接入层：由它取文件、合成事件，再照常调
// POST /v1/runs 把 run 建起来。四条出站调用：
//
//	GET  /v1/repos/workflows?repo=<owner/name>&ref=<ref>[&provider=<平台>]
//	                                                        该 ref 上的全部工作流文件；provider 是仓库
//	                                                        登记的托管平台（可选）
//	POST /v1/dispatch                                      手动触发（接入层合成事件；请求体可带 provider）
//	POST /v1/deliveries/{delivery_id}/rerun                把一条投递里的某个工作流重新跑一遍（建出新的 run）
//	GET  /v1/repos/archive?repo=…&ref=…&sha=…[&pr=…]       按任务取源码包（工位向控制面要源码时控制面回调，边读边转发）
//	POST /v1/repos/source-direct                            这个仓库能不能让工位直连取源码（Go 版自己的，见 source_direct.go）
//	POST /v1/repos/source-ticket                            为 GitHub 的私有仓库换限时下载地址（同上）
//
// 鉴权是服务令牌表里名为 ingress 的那一枚（OHPCD_CONTROL_INGRESS_SERVICE_NAME 可改）；接入层那边的
// 配置键是 OHPCD_WEBHOOK_CONTROL_TOKEN，两边是同一枚令牌。
//
// 四个文件：client.go 是出站 HTTP 与应答映射（不碰业务），archive.go 是取源码包的那一条出站调用（应答体是
// 流式的二进制，不在客户端里读），source_direct.go 是源码直连的两条查询，service.go 是列出工作流 / 触发 / 重新触发的整理。
package dispatch

import (
	"bytes"
	"context"
	"encoding/json"
	"io"
	"log/slog"
	"math/big"
	"net"
	"net/http"
	"net/url"
	"strconv"
	"strings"
	"sync/atomic"
	"time"

	"github.com/OpenHarmonyPCDeveloper/ohpcd-kernel/control/domain"
	"github.com/OpenHarmonyPCDeveloper/ohpcd-kernel/py"
)

// 三个业务错误的码（Python 的三个 ControlError 子类）。
const (
	// CodeIngressNotConfigured：没配接入层——地址为空，或服务令牌表里没有回调用的那枚令牌。
	CodeIngressNotConfigured = "ingress_not_configured"
	// CodeIngressUnreachable：接入层连不上、超时，或者应答不是 JSON / 形状不对 / 5xx / 3xx / 401 / 403。
	CodeIngressUnreachable = "ingress_unreachable"
	// CodeDispatchRejected：接入层拒绝了这次触发 / 重新触发：请求本身有问题（ref 解析不了、工作流不能手动运行……）。
	CodeDispatchRejected = "dispatch_rejected"
)

// RequestTimeout：超时（httpx.Timeout(10.0)）——连接 / TLS / 等响应头 / 读响应体各阶段都是 10 秒。
const RequestTimeout = 10 * time.Second

// MaxDetailChars：接入层错误应答里的说明文字进日志与错误文案时的截断长度（字符数）。
const MaxDetailChars = 300

func IngressNotConfigured(message string) *domain.Error {
	return domain.NewError(http.StatusServiceUnavailable, CodeIngressNotConfigured, message)
}

func IngressUnreachable(message string) *domain.Error {
	return domain.NewError(http.StatusBadGateway, CodeIngressUnreachable, message)
}

func DispatchRejected(message string) *domain.Error {
	return domain.NewError(http.StatusUnprocessableEntity, CodeDispatchRejected, message)
}

// ─────────────────────────────────────────────────────────────
// 客户端
// ─────────────────────────────────────────────────────────────

// Client：IngressClient——`NewClient(base_url, token, transport)`。base_url 只能是协议 + 主机 + 端口，路径在各方法里给；
// transport 仅供测试注入，用完调 Close()。进程内只建一个（见 Service），连接池不随请求重建。
//
// 约束（照 Python 版）：
//   - 超时 10 秒；不跟随重定向——只连配置里的那一个地址，不跟着 3xx 去别的主机；
//   - 不读环境里的代理设置（httpx 那边是 trust_env=False）：Transport 的 Proxy 留空，不用 http.DefaultTransport；
//   - 令牌只放在 Authorization 头，不进日志、不进错误文案。
type Client struct {
	base  string // 规范化后的地址（不带尾斜杠）
	token string
	http  *http.Client
	// archive：取源码包专用的那一个客户端（见 OpenArchive）。等响应头的超时放宽到 ArchiveTimeout——Go 的
	// ResponseHeaderTimeout 是传输层的设置、不能按请求给，所以它用自己的连接池；注入的 transport 两边共用。
	archive *http.Client
}

// NewClient：base_url 写不对时在这里报错（配置已校验时不会发生；Python 那边是 httpx 的 InvalidURL 没被接住）。
func NewClient(baseURL, token string, transport http.RoundTripper) (*Client, error) {
	u, err := url.Parse(baseURL)
	if err != nil || u.Scheme == "" || u.Host == "" {
		return nil, &py.InternalError{Kind: "InvalidURL", Msg: "接入层地址不合法"}
	}
	injected := transport != nil
	if transport == nil {
		transport = defaultTransport()
	}
	archiveTransport := transport
	if !injected {
		archiveTransport = defaultArchiveTransport()
	}
	return &Client{
		base:  strings.TrimRight(baseURL, "/"),
		token: token,
		http: &http.Client{
			Transport: transport,
			// 不跟随重定向：3xx 原样交给调用方，当成接入层没有正常应答；绝不跟着去别的主机
			CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse },
		},
		archive: &http.Client{
			Transport:     archiveTransport,
			CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse },
		},
	}, nil
}

// defaultTransport：按配置建的那一个客户端的连接池。
func defaultTransport() *http.Transport {
	return &http.Transport{
		// Proxy 留空：不读环境里的 HTTP(S)_PROXY（进程环境里配了代理也不改道），也不读 .netrc
		Proxy:                 nil,
		DialContext:           (&net.Dialer{Timeout: RequestTimeout, KeepAlive: 30 * time.Second}).DialContext,
		TLSHandshakeTimeout:   RequestTimeout,
		ResponseHeaderTimeout: RequestTimeout,
		IdleConnTimeout:       90 * time.Second,
		MaxIdleConns:          100,
	}
}

// defaultArchiveTransport：取源码包那一个连接池——建连 / TLS 仍是 10 秒，等响应头放宽到 ArchiveTimeout
// （接入层是取回、打包之后才回响应头）。响应体开始传之后的超时另由 stallBody 按两次收到数据之间算。
func defaultArchiveTransport() *http.Transport {
	t := defaultTransport()
	t.ResponseHeaderTimeout = ArchiveTimeout
	return t
}

// Close：释放空闲连接（Python 的 aclose()）。
func (c *Client) Close() {
	c.http.CloseIdleConnections()
	c.archive.CloseIdleConnections()
}

// String：只给地址——令牌不进客户端的字符串形式（日志里打印客户端时用得上）。
func (c *Client) String() string { return "IngressClient(" + c.base + ")" }

// reply：接入层的一次应答——状态码与读出来的正文。
type reply struct {
	status int
	body   []byte
}

// request：发一个请求并读回应答。网络层的失败在这里就换成 502；非 2xx 的应答照常交给各方法映射，
// 这里只负责按状态码记日志（说明文字取自应答里的 detail，见 explain）。
func (c *Client) request(ctx context.Context, method, path string, body *py.OD) (*reply, error) {
	// 调用方已经取消了：不发请求，原样交回取消的原因（Python 那边是 asyncio.CancelledError 穿透）
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	var reader io.Reader
	if body != nil {
		// httpx 的 json=：json.dumps(ensure_ascii=False, allow_nan=False) 再 encode("utf-8")
		text, err := py.Dumps(body)
		if err != nil {
			return nil, err
		}
		reader = bytes.NewReader([]byte(text))
	}
	req, err := http.NewRequestWithContext(ctx, method, c.base+path, reader)
	if err != nil {
		return nil, &py.InternalError{Kind: "InvalidURL", Msg: "接入层地址拼不出请求"}
	}
	req.Header.Set("Authorization", "Bearer "+c.token)
	if body != nil {
		req.Header.Set("Content-Type", "application/json")
	}
	resp, err := c.http.Do(req)
	if err != nil {
		if ctx.Err() != nil {
			// 调用方取消了请求：原样交回去
			return nil, ctx.Err()
		}
		// 只记异常类型与请求行：定位问题够用，又不会带出请求内容
		slog.Warn("接入层不可达：" + method + " " + path + "（" + py.HTTPXCause(err) + "）")
		return nil, IngressUnreachable("接入层不可达或没有按时应答")
	}
	stalled := newStallBody(resp.Body)
	defer stalled.Close()
	raw, readErr := io.ReadAll(stalled)
	if readErr != nil {
		if ctx.Err() != nil {
			return nil, ctx.Err()
		}
		slog.Warn("接入层不可达：" + method + " " + path + "（" + py.HTTPXCause(readErr) + "）")
		return nil, IngressUnreachable("接入层不可达或没有按时应答")
	}
	r := &reply{status: resp.StatusCode, body: raw}
	if err := note(ctx, method, path, r); err != nil {
		return nil, err
	}
	return r, nil
}

// note：_note——接入层的应答不是 2xx 时记一笔（请求行与状态码，不记内容）。说明文字取自应答里的 detail；
// 读不出来（问题列表的形状不对）时返回 TypeError，这一次调用就以它收场（→ 500），不再往下映射状态码。
func note(ctx context.Context, method, path string, r *reply) error {
	switch {
	case r.status == http.StatusUnauthorized || r.status == http.StatusForbidden:
		slog.Error("接入层拒绝了控制面的令牌（" + method + " " + path + " → HTTP " +
			strconv.Itoa(r.status) + "）：两边配置的令牌不一致")
	case r.status < 200 || r.status >= 300:
		// 4xx 是接入层拒绝了这次请求（仓库不存在、ref 解析不了……），不是故障；其余才值得告警
		level := slog.LevelWarn
		if r.status >= 400 && r.status < 500 {
			level = slog.LevelInfo
		}
		detail, err := withDetail("", r)
		if err != nil {
			return err
		}
		slog.Log(ctx, level, "接入层应答异常："+method+" "+path+" → HTTP "+strconv.Itoa(r.status)+detail)
	}
	return nil
}

// stallBody：读响应体时两次收到数据之间不能超过给定的时限（httpx 的 read 超时是按这个算的；Go 的
// 标准库只管等响应头的那一段）。到点就关掉底层连接，正在进行的读以超时结束。与模型网关客户端同一个做法。
type stallBody struct {
	io.ReadCloser
	timer    *time.Timer
	timedOut atomic.Bool
	timeout  time.Duration
}

// newStallBody：普通调用的响应体——两次收到数据之间不超过 RequestTimeout。
func newStallBody(rc io.ReadCloser) *stallBody {
	return newStallBodyTimeout(rc, RequestTimeout)
}

func newStallBodyTimeout(rc io.ReadCloser, timeout time.Duration) *stallBody {
	body := &stallBody{ReadCloser: rc, timeout: timeout}
	body.timer = time.AfterFunc(timeout, func() {
		body.timedOut.Store(true)
		_ = rc.Close()
	})
	return body
}

func (b *stallBody) Read(p []byte) (int, error) {
	b.timer.Reset(b.timeout)
	n, err := b.ReadCloser.Read(p)
	if err != nil && b.timedOut.Load() {
		return n, timeoutError{}
	}
	return n, err
}

func (b *stallBody) Close() error {
	b.timer.Stop()
	return b.ReadCloser.Close()
}

type timeoutError struct{}

func (timeoutError) Error() string   { return "读取接入层的响应超时" }
func (timeoutError) Timeout() bool   { return true }
func (timeoutError) Temporary() bool { return true }

// explain：接入层错误应答里的说明文字；取不到返回空串（Python 的 explain）。
//
// 认三种写法：`{"detail": "…"}`；`{"detail": [{loc, msg, …}, …]}`（请求体校验的问题列表，逐条取 loc 与 msg，
// 不回显 input——那可能是请求内容的原文）；都不是就是空串——调用方退到「接入层返回 HTTP <状态码>」。
//
// 问题条目里的 loc 应当是列表。不是的话 Python 那边照样按元素遍历：字符串逐个字符、对象逐个键；数字、布尔、
// null 遍历不了，是没人接住的 TypeError（→ 500 internal_error）——这里照样报出来，不悄悄落空。
func explain(r *reply) (string, error) {
	value, err := py.DecodeJSONOrdered(r.body)
	if err != nil {
		// response.json() 抛的 ValueError
		return "", nil
	}
	body, ok := value.(*py.OD)
	if !ok || body == nil || !odHas(body, "detail") {
		return "", nil
	}
	detail, _ := body.Get("detail")
	switch x := detail.(type) {
	case string:
		return py.Trunc(py.Strip(x), MaxDetailChars), nil
	case []any:
		var parts []string
		for _, item := range x {
			switch it := item.(type) {
			case string:
				parts = append(parts, py.Strip(it))
			case *py.OD:
				// Python 那边是 `".".join(str(p) for p in item.get("loc", ()) if p != "body")`
				segments, has := it.Get("loc")
				kept, err := locSegments(segments, has)
				if err != nil {
					return "", err
				}
				loc := strings.Join(kept, ".")
				msg := ""
				if raw, has := it.Get("msg"); has {
					msg = py.Strip(pyStr(raw))
				}
				if loc != "" {
					parts = append(parts, loc+": "+msg)
				} else {
					parts = append(parts, msg)
				}
			}
		}
		var kept []string
		for _, p := range parts {
			if p != "" {
				kept = append(kept, p)
			}
		}
		return py.Trunc(strings.Join(kept, "; "), MaxDetailChars), nil
	}
	return "", nil
}

// locSegments：问题条目里的 loc 按 Python 的 for 循环遍历（去掉 "body"）：列表逐项、字符串逐字符、对象逐个键，
// 每一项按 str() 写。数字 / 布尔 / null 遍历不了——Python 在这里抛 TypeError（没人接住 → 500）。
// loc 没写时是空的（item.get("loc", ())）。
func locSegments(segments any, present bool) ([]string, error) {
	if !present {
		return nil, nil
	}
	notIterable := &py.InternalError{Kind: "TypeError", Msg: "'" + py.TypeName(segments) + "' object is not iterable"}
	var kept []string
	switch seq := segments.(type) {
	case []any:
		for _, p := range seq {
			if s, isStr := p.(string); isStr && s == "body" {
				continue
			}
			kept = append(kept, pyStr(p))
		}
	case string:
		for _, p := range py.Runes(seq) {
			// 逐个字符（一个字符不可能是 "body"；比较照 Python 的写法留着）
			if string(p) != "body" {
				kept = append(kept, string(p))
			}
		}
	case *py.OD:
		if seq == nil {
			// JSON 的 null
			return nil, &py.InternalError{Kind: "TypeError", Msg: "'NoneType' object is not iterable"}
		}
		for _, key := range seq.Keys {
			if key != "body" {
				kept = append(kept, key)
			}
		}
	default:
		return nil, notIterable
	}
	return kept, nil
}

// pyStr：Python 的 str()。对象是接入层 JSON 应答里的值，除了标量还可能是数组、对象——这两类 Python 是按
// 元素的 repr 写的（字符串带引号，对象按插入序），与 py.Str 给的 JSON 写法不同。explain 里 loc 的各项与 msg 用它。
func pyStr(v any) string {
	switch x := v.(type) {
	case []any:
		parts := make([]string, 0, len(x))
		for _, item := range x {
			parts = append(parts, pyRepr(item))
		}
		return "[" + strings.Join(parts, ", ") + "]"
	case *py.OD:
		if x == nil {
			return "None" // JSON 的 null
		}
		parts := make([]string, 0, len(x.Keys))
		for _, key := range x.Keys {
			parts = append(parts, pyRepr(key)+": "+pyRepr(x.Vals[key]))
		}
		return "{" + strings.Join(parts, ", ") + "}"
	}
	return py.Str(v)
}

// pyRepr：Python 的 repr()——只有字符串与 str() 不同（带引号、转义）。
func pyRepr(v any) string {
	if s, ok := v.(string); ok {
		return py.ReprStr(s)
	}
	return pyStr(v)
}

func odHas(od *py.OD, key string) bool {
	_, ok := od.Get(key)
	return ok
}

// withDetail：_with_detail——`f"{text}（接入层：{detail}）"`，没有说明文字就是原文。
// 说明文字读不出来（问题列表的形状不对，见 explain）时 err 非空。
func withDetail(text string, r *reply) (string, error) {
	detail, err := explain(r)
	if err != nil {
		return "", err
	}
	if detail != "" {
		return text + "（接入层：" + detail + "）", nil
	}
	return text, nil
}

// rejected：_rejected——`f"{prefix}：{detail}"`，没有说明文字就是 `f"{prefix}（接入层返回 HTTP <状态码>）"`。
func rejected(prefix string, r *reply) (string, error) {
	detail, err := explain(r)
	if err != nil {
		return "", err
	}
	if detail != "" {
		return prefix + "：" + detail, nil
	}
	return prefix + "（接入层返回 HTTP " + strconv.Itoa(r.status) + "）", nil
}

// isRejection：_is_rejection——接入层说「你这个请求不行」：4xx，但 401 / 403 除外（那是两边的令牌没对上）。
func isRejection(status int) bool {
	return status >= 400 && status < 500 && status != http.StatusUnauthorized && status != http.StatusForbidden
}

// ensureOK：_ensure_ok——本接口专门映射过的状态（404 / 409 / 其它 4xx）之外，只要不是 2xx 都算接入层不可用。
func ensureOK(r *reply) error {
	if r.status < 200 || r.status >= 300 {
		return IngressUnreachable("接入层没有正常应答（HTTP " + strconv.Itoa(r.status) + "）")
	}
	return nil
}

// jsonObject：_json_object——应答必须是一个 JSON 对象。
func jsonObject(r *reply) (*py.OD, error) {
	value, err := py.DecodeJSONOrdered(r.body)
	if err != nil {
		return nil, IngressUnreachable("接入层的应答不是 JSON")
	}
	body, ok := value.(*py.OD)
	if !ok || body == nil {
		return nil, IngressUnreachable("接入层的应答不是 JSON 对象")
	}
	return body, nil
}

func isText(v any) bool {
	s, ok := v.(string)
	return ok && s != ""
}

// ─────────────────────────────────────────────────────────────
// 三条调用
// ─────────────────────────────────────────────────────────────

// WorkflowFile：接入层给的一个工作流文件。
type WorkflowFile struct {
	Path    string
	Content string
}

// Listing：工作流列表的应答（_listing 的结果）：该 ref 上的全部工作流文件。
type Listing struct {
	HeadSHA string
	Ref     *string // 接入层解析出来的 ref；它没说就是 nil
	Items   []WorkflowFile
}

// FetchWorkflows：该仓库在 ref 上的全部工作流文件。ref 为 nil（或空串）= 托管平台的默认分支。
// 仓库或 ref 在托管平台上不存在 → 404 not_found（接入层回 404）。
//
// provider：仓库登记在哪个托管平台（atomgit / github），接入层按它选适配器。空串 = 不给，由接入层按账本推断
// （这个仓库最近一次投递的平台，再退到它配置的缺省平台）；两个平台上有同名仓库时得给。查询串的键序是
// repo、ref、provider（Python 那边字典的插入序），provider 给了才有。
func (c *Client) FetchWorkflows(ctx context.Context, repo string, ref *string, provider string) (*Listing, error) {
	// 查询串按 Python 那边的顺序拼（repo 在前、ref 在后）；值里的特殊字符只是一个查询参数的值
	query := "repo=" + url.QueryEscape(repo)
	if ref != nil && *ref != "" {
		query += "&ref=" + url.QueryEscape(*ref)
	}
	if provider != "" {
		query += "&provider=" + url.QueryEscape(provider)
	}
	r, err := c.request(ctx, http.MethodGet, "/v1/repos/workflows?"+query, nil)
	if err != nil {
		return nil, err
	}
	if r.status == http.StatusNotFound {
		msg, err := withDetail("仓库或分支在托管平台上不存在", r)
		if err != nil {
			return nil, err
		}
		return nil, domain.NotFound(msg)
	}
	if err := ensureOK(r); err != nil {
		return nil, err
	}
	body, err := jsonObject(r)
	if err != nil {
		return nil, err
	}
	return listingOf(body)
}

// listingOf：_listing——工作流列表的应答 → {head_sha, ref, items}；形状不对 → 502。
func listingOf(body *py.OD) (*Listing, error) {
	bad := IngressUnreachable("接入层的工作流列表应答形状不对")
	items, _ := body.Get("items")
	list, ok := items.([]any)
	if !ok {
		return nil, bad
	}
	out := &Listing{Items: make([]WorkflowFile, 0, len(list))}
	for _, entry := range list {
		d, isDict := entry.(*py.OD)
		if !isDict || d == nil {
			return nil, bad
		}
		path, _ := d.Get("path")
		content, _ := d.Get("content")
		if !isText(path) {
			return nil, bad
		}
		text, isStr := content.(string)
		if !isStr {
			return nil, bad
		}
		out.Items = append(out.Items, WorkflowFile{Path: path.(string), Content: text})
	}
	head, _ := body.Get("head_sha")
	if s, isStr := head.(string); isStr {
		out.HeadSHA = s
	}
	// 与 Python 的 _listing 一致：是字符串就照收（空串也算，由调用方按「有没有」再判）
	if raw, _ := body.Get("ref"); raw != nil {
		if s, isStr := raw.(string); isStr {
			out.Ref = &s
		}
	}
	return out, nil
}

// Result：手动触发 / 重新运行的应答（_result 的结果）。Runs 是接入层给的 run 引用列表，原样透传。
type Result struct {
	DeliveryID string
	HeadSHA    string
	Runs       []any // 每一项是 *py.OD
	Created    any   // 接入层给的整数（json.Number）；它没给或不是整数时按「带 run_id 的引用数」算
}

// Dict：{delivery_id, head_sha, runs, created}——接口应答的形状（只取约定的四个键，接入层附带的别的键不往外传）。
func (r *Result) Dict() *py.OD {
	runs := make([]any, 0, len(r.Runs))
	runs = append(runs, r.Runs...)
	return py.NewOD("delivery_id", r.DeliveryID, "head_sha", r.HeadSHA, "runs", runs, "created", r.Created)
}

// DispatchCall：POST /v1/dispatch 的请求体。Inputs 的值只能是字符串或 nil（空表也要是一个对象）。
// Provider 空串 = 不给（请求体里没有这个键）；给了就排在最后。
type DispatchCall struct {
	Repo       string
	Ref        string
	Workflow   string
	Inputs     *py.OD
	Actor      string
	DeliveryID string
	Provider   string
}

// Dispatch：手动触发一个工作流。请求体的键名以接入层的 POST /v1/dispatch 为准：
// `{repo, ref, workflow, inputs, actor, delivery_id[, provider]}`。接入层的 404 与其它 4xx → 422 dispatch_rejected。
func (c *Client) Dispatch(ctx context.Context, in DispatchCall) (*Result, error) {
	inputs := in.Inputs
	if inputs == nil {
		inputs = py.NewOD()
	}
	body := py.NewOD("repo", in.Repo, "ref", in.Ref, "workflow", in.Workflow, "inputs", inputs,
		"actor", in.Actor, "delivery_id", in.DeliveryID)
	if in.Provider != "" {
		body.Set("provider", in.Provider)
	}
	r, err := c.request(ctx, http.MethodPost, "/v1/dispatch", body)
	if err != nil {
		return nil, err
	}
	if isRejection(r.status) {
		msg, err := rejected("手动触发被接入层拒绝", r)
		if err != nil {
			return nil, err
		}
		return nil, DispatchRejected(msg)
	}
	if err := ensureOK(r); err != nil {
		return nil, err
	}
	decoded, err := jsonObject(r)
	if err != nil {
		return nil, err
	}
	return resultOf(decoded)
}

// RerunCall：POST /v1/deliveries/{delivery_id}/rerun 的请求体 `{actor, workflow, rerun_of}`：actor 是发起重新触发的人，
// workflow 是只重新触发这一个工作流，rerun_of 是被重新触发的 run 的编号——接入层把它们放进新 run 的事件。
type RerunCall struct {
	Actor    string
	Workflow string
	RerunOf  string
}

// Rerun：把一条投递里的某个工作流重新跑一遍。应答形状同 Dispatch。
//
// 投递不存在 → 404 not_found；投递不能重新运行 → 409 run_not_replayable；其它 4xx → 422 dispatch_rejected。
func (c *Client) Rerun(ctx context.Context, deliveryID string, in RerunCall) (*Result, error) {
	// 投递编号进 URL 路径：整体转义（含 "."，免得 .. 被当成路径的上一级），不留给 URL 解析器猜
	path := "/v1/deliveries/" + pathSegment(deliveryID) + "/rerun"
	body := py.NewOD("actor", in.Actor, "workflow", in.Workflow, "rerun_of", in.RerunOf)
	r, err := c.request(ctx, http.MethodPost, path, body)
	if err != nil {
		return nil, err
	}
	switch r.status {
	case http.StatusNotFound:
		msg, err := withDetail("这条运行所属的投递在接入层不存在，不能重新触发", r)
		if err != nil {
			return nil, err
		}
		return nil, domain.NotFound(msg)
	case http.StatusConflict:
		msg, err := withDetail("这条运行不能重新触发", r)
		if err != nil {
			return nil, err
		}
		return nil, domain.Conflict(msg).WithCode("run_not_replayable")
	}
	if isRejection(r.status) {
		msg, err := rejected("重新触发被接入层拒绝", r)
		if err != nil {
			return nil, err
		}
		return nil, DispatchRejected(msg)
	}
	if err := ensureOK(r); err != nil {
		return nil, err
	}
	decoded, err := jsonObject(r)
	if err != nil {
		return nil, err
	}
	return resultOf(decoded)
}

// pathSegment：urllib.parse.quote(s, safe=”) 再把 "." 也转义——除了字母数字与 _ - ~ 之外一律写成 %XX
// （按 UTF-8 的字节，十六进制大写）。
func pathSegment(s string) string {
	const hex = "0123456789ABCDEF"
	var b strings.Builder
	for i := 0; i < len(s); i++ {
		c := s[i]
		switch {
		case 'a' <= c && c <= 'z', 'A' <= c && c <= 'Z', '0' <= c && c <= '9', c == '_', c == '-', c == '~':
			b.WriteByte(c)
		default:
			b.WriteByte('%')
			b.WriteByte(hex[c>>4])
			b.WriteByte(hex[c&15])
		}
	}
	return b.String()
}

// resultOf：_result——手动触发 / 重新运行的应答 → {delivery_id, head_sha, runs, created}；形状不对 → 502。
//
// runs 原样透传（接入层给的 run 引用列表）；created 缺了或不是整数就按「带 run_id 的引用数」算。
func resultOf(body *py.OD) (*Result, error) {
	deliveryID, _ := body.Get("delivery_id")
	rawRuns, _ := body.Get("runs")
	runs, isList := rawRuns.([]any)
	if !isText(deliveryID) || !isList {
		return nil, IngressUnreachable("接入层的触发应答形状不对")
	}
	for _, r := range runs {
		if d, ok := r.(*py.OD); !ok || d == nil {
			return nil, IngressUnreachable("接入层的触发应答形状不对")
		}
	}
	head, _ := body.Get("head_sha")
	created, _ := body.Get("created")
	return newResult(deliveryID.(string), head, runs, created)
}

// newResult：各字段的收拾——head_sha 不是字符串就当空串；created 是整数（type(x) is int，布尔与浮点都不算）就照用，
// 否则数一数 runs 里带 run_id 的引用。
func newResult(deliveryID string, head any, runs []any, created any) (*Result, error) {
	out := &Result{DeliveryID: deliveryID, Runs: runs}
	if s, ok := head.(string); ok {
		out.HeadSHA = s
	}
	if n, ok := created.(json.Number); ok && !py.IsFloatLiteral(n.String()) {
		if _, valid := new(big.Int).SetString(n.String(), 10); valid {
			out.Created = n
			return out, nil
		}
	}
	count := 0
	for _, r := range runs {
		if d, ok := r.(*py.OD); ok {
			if id, _ := d.Get("run_id"); isText(id) {
				count++
			}
		}
	}
	out.Created = json.Number(strconv.Itoa(count))
	return out, nil
}
