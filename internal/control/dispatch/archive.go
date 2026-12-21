// 取源码包：控制面回调接入层的第四条出站调用。
//
//	GET /v1/repos/archive?repo=<owner/name>&ref=<ref>&sha=<提交号>[&pr=<合并请求编号>]
//
// Runner 内置的 actions/checkout 向控制面要源码包，控制面反过来向
// 接入层取：它在托管平台上取回、打成 tar.gz 再回。应答体不在客户端里读——调用方边读边转发（线上字节原样）。

package dispatch

import (
	"context"
	"io"
	"log/slog"
	"math/big"
	"net/http"
	"net/url"
	"strconv"
	"time"

	"github.com/OpenHarmonyPCDeveloper/ohpcd-kernel/control/domain"
	"github.com/OpenHarmonyPCDeveloper/ohpcd-kernel/py"
)

const (
	// ArchiveTimeout：ARCHIVE_TIMEOUT_SECONDS——取源码包这一次调用的读超时。接入层是取回、打包之后才回响应头，
	// 大仓库要等一会儿：等响应头、以及响应体开始传之后两次收到数据之间，都放宽到 10 分钟；建连 / 写请求 /
	// 等连接仍是 10 秒（RequestTimeout）。
	ArchiveTimeout = 630 * time.Second

	// OpenArchive 的三个业务错误的码。
	CodeArchiveUnavailable = "archive_unavailable"  // 仓库或提交在托管平台上取不到（接入层回 404）
	CodeArchiveRateLimited = "archive_rate_limited" // 托管平台限流（接入层回 429）：过一会儿再取就行
	CodeArchiveRejected    = "archive_rejected"     // 接入层拒绝了这次请求（其余 4xx）
)

// ArchiveCall：OpenArchive 的五个参数。
type ArchiveCall struct {
	Repo string // 一律是触发构建的仓库（合并请求就是目标仓库）
	Ref  string
	SHA  string
	// PR：合并请求编号——给了它，接入层会向托管平台确认头提交在哪个仓库（可能是 fork）再去取；
	// nil = 不带这个参数。
	PR *big.Int
	// Provider：这次构建的仓库登记在哪个托管平台（github / atomgit）。给了，接入层按它去取；空串 = 不带这个参数，
	// 接入层按提交号反查（两个平台上有同名仓库时要多问一次）。
	Provider string
}

// ArchiveStream：OpenArchive 的结果——接入层的原始应答，**响应体还没读**。
//
// 成功时是 application/gzip 的 tar.gz（仓库根在顶层、不带 .git）。调用方边读边转发（它是一个 io.Reader），
// 用完 Close——读完之后上游连接才归还。两次收到数据之间超过 ArchiveTimeout，读以超时结束。
type ArchiveStream struct {
	Status int
	Header http.Header
	body   *stallBody
}

// Read：读一段线上字节（不透明地解压——请求里声明了 Accept-Encoding: identity）。
func (a *ArchiveStream) Read(p []byte) (int, error) { return a.body.Read(p) }

// Close：关掉这条应答，连接归还（没读完就关，连接不再复用）。
func (a *ArchiveStream) Close() error { return a.body.Close() }

// OpenArchive：取某个提交的源码包 → 原始应答（响应体还没读）。
//
// 错误：仓库或提交在托管平台上取不到 → 404 archive_unavailable；托管平台限流 → 429 archive_rate_limited
// （稍后可重取）；接入层拒绝了这次请求 → 422 archive_rejected；其余（5xx / 3xx / 401 / 403 / 连不上 / 超时）
// 一律 502 ingress_unreachable。令牌不进日志、不进错误文案。
func (c *Client) OpenArchive(ctx context.Context, in ArchiveCall) (*ArchiveStream, error) {
	const method, path = http.MethodGet, "/v1/repos/archive"
	// 调用方已经取消了：不发请求，原样交回取消的原因
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	// 参数顺序：repo、ref、sha，合并请求编号、平台给了才带（ref 是空串也照样带——接入层按提交号取）
	query := "repo=" + url.QueryEscape(in.Repo) + "&ref=" + url.QueryEscape(in.Ref) + "&sha=" + url.QueryEscape(in.SHA)
	if in.PR != nil {
		query += "&pr=" + url.QueryEscape(in.PR.String()) // str(pr)
	}
	if in.Provider != "" {
		query += "&provider=" + url.QueryEscape(in.Provider)
	}
	req, err := http.NewRequestWithContext(ctx, method, c.base+path+"?"+query, nil)
	if err != nil {
		return nil, &py.InternalError{Kind: "InvalidURL", Msg: "接入层地址拼不出请求"}
	}
	req.Header.Set("Authorization", "Bearer "+c.token)
	// 应答体本身已经是 gzip：声明不收压缩编码，路上就没有谁会再压一层（转发的要是线上字节）
	req.Header.Set("Accept-Encoding", "identity")
	resp, err := c.archive.Do(req)
	if err != nil {
		if ctx.Err() != nil {
			// 调用方取消了请求：原样交回去
			return nil, ctx.Err()
		}
		// 只记异常类型与请求行：定位问题够用，又不会带出请求内容
		slog.Warn("接入层不可达：" + method + " " + path + "（" + py.HTTPXCause(err) + "）")
		return nil, IngressUnreachable("接入层不可达或没有按时应答")
	}
	stream := &ArchiveStream{Status: resp.StatusCode, Header: resp.Header, body: newStallBodyTimeout(resp.Body, ArchiveTimeout)}
	status := resp.StatusCode
	if status >= 200 && status < 300 {
		return stream, nil
	}
	// 出错的应答很小：读出来，说明文字才记得到日志、带得到错误里，然后关掉
	raw, readErr := io.ReadAll(stream.body)
	_ = stream.Close()
	if readErr != nil {
		if ctx.Err() != nil {
			return nil, ctx.Err()
		}
		// 读出错应答本身失败：按内部错误报出（→ 500）
		return nil, &py.InternalError{Kind: py.HTTPXCause(readErr), Msg: "读取接入层的出错应答失败"}
	}
	r := &reply{status: status, body: raw}
	if err := note(ctx, method, path, r); err != nil {
		return nil, err
	}
	switch {
	case status == http.StatusNotFound:
		message, err := withDetail("仓库或提交在托管平台上取不到", r)
		if err != nil {
			return nil, err
		}
		return nil, domain.NotFound(message).WithCode(CodeArchiveUnavailable)
	case status == http.StatusTooManyRequests:
		// 限流（托管平台连续下载会回这个，接入层自己的并发闸也回这个）：过一会儿再取就行，不是这次请求有错
		message, err := rejected("取源码被接入层限流，请稍后再取", r)
		if err != nil {
			return nil, err
		}
		return nil, domain.NewError(http.StatusTooManyRequests, CodeArchiveRateLimited, message)
	case isRejection(status):
		message, err := rejected("取源码包被接入层拒绝", r)
		if err != nil {
			return nil, err
		}
		return nil, domain.Validation(message).WithCode(CodeArchiveRejected)
	}
	return nil, IngressUnreachable("接入层没有正常应答（HTTP " + strconv.Itoa(status) + "）")
}

// ArchiveOpener：出站调用的第四条（*Client 实现它；手动触发入口用的三条见 Ingress）。
type ArchiveOpener interface {
	OpenArchive(ctx context.Context, in ArchiveCall) (*ArchiveStream, error)
}

// OpenArchive：ingress.get_client().open_archive(...)——工位取源码包时控制面向接入层取。
// 没配接入层 → 503 ingress_not_configured（同手动触发入口的那三条）。
func (s *Service) OpenArchive(ctx context.Context, in ArchiveCall) (*ArchiveStream, error) {
	client, err := s.ingress()
	if err != nil {
		return nil, err
	}
	opener, ok := client.(ArchiveOpener)
	if !ok {
		return nil, &py.InternalError{Kind: "TypeError", Msg: "注入的接入层客户端没有 open_archive"}
	}
	return opener.OpenArchive(ctx, in)
}
