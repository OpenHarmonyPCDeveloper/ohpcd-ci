package dispatch

// archive.go 的线格式契约（假接入层同 client_test.go：一个记请求、按预设应答的假接入层，不依赖真实接入层）。
//
// 钉住五件事：请求行 / 查询参数 / 头逐项正确；应答体不在客户端里读（调用方边读边转发，读完才归还连接）；
// 只有读超时放宽；接入层各种应答怎么映射成控制面的错误码；令牌不会从任何一条错误路径漏出来（错误文案与
// 日志都查）。接入层实际回的各种应答与 Go 这边整理出来的结果逐项对照在 golden_archive_test.go。

import (
	"bytes"
	"context"
	"errors"
	"io"
	"math/big"
	"net"
	"net/http"
	"net/url"
	"reflect"
	"strconv"
	"strings"
	"testing"
	"time"
)

// archiveBytes：不必是真 gzip——这里只看字节是否原样、有没有被读进内存。
var archiveBytes = append([]byte("\x1f\x8b\x08\x00"), bytes.Repeat([]byte("tar-bytes"), 32)...)

// archiveHeaders：接入层回源码包时带的应答头。
func archiveHeaders() http.Header {
	header := http.Header{}
	header.Set("Content-Type", "application/gzip")
	header.Set("Content-Length", strconv.Itoa(len(archiveBytes)))
	header.Set("Content-Disposition", `attachment; filename="demo-main.tar.gz"`)
	header.Set("X-Ohpcd-Archive-Sha", headSHA)
	header.Set("X-Ohpcd-Archive-Cache", "hit")
	return header
}

// archiveResponse：假接入层的一次应答。应答体不预告长度（线上是分块传的）；是一个分几块给的流时由调用方给
// （见 trackedBody）。
func archiveResponse(status int, header http.Header, body io.ReadCloser) *http.Response {
	return &http.Response{StatusCode: status, Header: header, Body: body, ContentLength: -1}
}

// archiveOK：接入层正常回了一个源码包。
func archiveOK(seenRequest) *http.Response {
	return archiveResponse(200, archiveHeaders(), io.NopCloser(bytes.NewReader(archiveBytes)))
}

// archiveCall：open_archive 最常见的一种调用：合并请求事件里没有分支名，ref 是空串（接入层按提交号取）。
func archiveCall() ArchiveCall { return ArchiveCall{Repo: "ohpcd/demo", Ref: "", SHA: headSHA} }

// trackedBody：分几块给的应答体，记下它有没有被关。
type trackedBody struct {
	chunks [][]byte
	next   int // 读到第几块
	offset int // 当前这一块读到哪里
	closed bool
}

func (b *trackedBody) Read(p []byte) (int, error) {
	for b.next < len(b.chunks) {
		chunk := b.chunks[b.next][b.offset:]
		if len(chunk) == 0 {
			b.next++
			b.offset = 0
			continue
		}
		n := copy(p, chunk)
		b.offset += n
		return n, nil
	}
	return 0, io.EOF
}

func (b *trackedBody) Close() error {
	b.closed = true
	return nil
}

// openAndClose：取一次源码包、不读应答体就关掉。
func openAndClose(t *testing.T, client *Client, call ArchiveCall) {
	t.Helper()
	stream, err := client.OpenArchive(context.Background(), call)
	if err != nil {
		t.Fatalf("open_archive：%v", err)
	}
	if err := stream.Close(); err != nil {
		t.Fatalf("关掉应答：%v", err)
	}
}

// archiveParams：请求行里的查询参数（同 dict(request.url.params)：同名参数取最后一个）。
func archiveParams(t *testing.T, query string) map[string]string {
	t.Helper()
	values, err := url.ParseQuery(query)
	if err != nil {
		t.Fatalf("查询串 %q 解不出来：%v", query, err)
	}
	params := map[string]string{}
	for name, list := range values {
		params[name] = list[len(list)-1]
	}
	return params
}

// archiveTarget：假接入层收到的请求（应当只有 1 个），连同它的查询串。
func archiveTarget(t *testing.T, fake *fakeIngress) (seenRequest, string) {
	t.Helper()
	requests := fake.requests()
	if len(requests) != 1 {
		t.Fatalf("接入层收到了 %d 个请求，应为 1 个", len(requests))
	}
	_, query, _ := strings.Cut(requests[0].target, "?")
	return requests[0], query
}

// 仓库 / ref / 提交号逐个作为查询参数；令牌照常带上；声明不收压缩编码（体已经是 gzip）。
func TestOpenArchiveRequestLineParamsAndHeaders(t *testing.T) {
	client, fake := newTestClient(t, archiveOK)
	openAndClose(t, client, ArchiveCall{Repo: "ohpcd/demo", Ref: "refs/heads/main", SHA: headSHA})
	first, query := archiveTarget(t, fake)
	if path, _, _ := strings.Cut(first.target, "?"); first.method != "GET" || path != "/v1/repos/archive" {
		t.Errorf("请求行是 %s %s", first.method, first.target)
	}
	if got := archiveParams(t, query); !reflect.DeepEqual(got, map[string]string{
		"repo": "ohpcd/demo", "ref": "refs/heads/main", "sha": headSHA,
	}) {
		t.Errorf("查询参数是 %v（%s）", got, query)
	}
	if first.auth != "Bearer "+testToken {
		t.Errorf("鉴权头是 %q", first.auth)
	}
	if first.accept != "identity" {
		t.Errorf("Accept-Encoding 是 %q，应为 identity", first.accept)
	}
	if strings.Contains(first.target, testToken) {
		t.Errorf("令牌出现在请求行里：%s", first.target)
	}
}

// 合并请求事件带编号：接入层按编号向托管平台确认头提交在哪个仓库（可能是 fork）。
func TestOpenArchivePrIsPassedThroughAsAQueryValue(t *testing.T) {
	client, fake := newTestClient(t, archiveOK)
	call := archiveCall()
	call.PR = big.NewInt(17)
	openAndClose(t, client, call)
	_, query := archiveTarget(t, fake)
	if got := archiveParams(t, query); !reflect.DeepEqual(got, map[string]string{
		"repo": "ohpcd/demo", "ref": "", "sha": headSHA, "pr": "17",
	}) {
		t.Errorf("查询参数是 %v（%s）", got, query)
	}
}

// 控制面知道这次构建来自哪个平台时把它一起带上：两个平台上有同名仓库时接入层不必按提交号去猜；
// 不知道（空串）就不带这个参数，接入层照旧按提交号反查。顺序在合并请求编号之后。
func TestOpenArchiveProviderIsSentOnlyWhenTheCallerKnowsIt(t *testing.T) {
	client, fake := newTestClient(t, archiveOK)
	call := archiveCall()
	call.PR = big.NewInt(17)
	call.Provider = "github"
	openAndClose(t, client, call)
	_, query := archiveTarget(t, fake)
	if got := archiveParams(t, query); !reflect.DeepEqual(got, map[string]string{
		"repo": "ohpcd/demo", "ref": "", "sha": headSHA, "pr": "17", "provider": "github",
	}) {
		t.Errorf("查询参数是 %v（%s）", got, query)
	}
	if !strings.HasSuffix(query, "&pr=17&provider=github") {
		t.Errorf("查询串里平台应在合并请求编号之后：%s", query)
	}
	client, fake = newTestClient(t, archiveOK)
	openAndClose(t, client, archiveCall())
	if _, query = archiveTarget(t, fake); strings.Contains(query, "provider") {
		t.Errorf("没给平台时不应带 provider：%s", query)
	}
}

// 合并请求事件里没有分支名时 ref 是空串：照样带上这个参数（接入层按提交号取）。
func TestOpenArchiveEmptyRefIsStillSentAsAQueryValue(t *testing.T) {
	client, fake := newTestClient(t, archiveOK)
	openAndClose(t, client, archiveCall())
	_, query := archiveTarget(t, fake)
	if got := archiveParams(t, query); !reflect.DeepEqual(got, map[string]string{
		"repo": "ohpcd/demo", "ref": "", "sha": headSHA,
	}) {
		t.Errorf("查询参数是 %v（%s）", got, query)
	}
}

// 响应体不在客户端里读：调用方边读边转发（线上字节原样），读完上游连接才归还。
func TestOpenArchiveBodyIsNotReadUntilTheCallerStreamsIt(t *testing.T) {
	body := &trackedBody{chunks: [][]byte{archiveBytes[:7], archiveBytes[7:31], archiveBytes[31:]}}
	client, _ := newTestClient(t, func(seenRequest) *http.Response { return archiveResponse(200, archiveHeaders(), body) })
	stream, err := client.OpenArchive(context.Background(), archiveCall())
	if err != nil {
		t.Fatalf("open_archive：%v", err)
	}
	if body.closed {
		t.Error("刚拿到响应头：上游的应答体已经被关了")
	}
	if got := stream.Header.Get("X-Ohpcd-Archive-Sha"); got != headSHA {
		t.Errorf("X-Ohpcd-Archive-Sha 是 %q", got)
	}
	raw, err := io.ReadAll(stream)
	if err != nil {
		t.Fatalf("读应答体：%v", err)
	}
	if err := stream.Close(); err != nil {
		t.Fatalf("关掉应答：%v", err)
	}
	if !bytes.Equal(raw, archiveBytes) {
		t.Errorf("读出来 %d 字节，与接入层给的不一样", len(raw))
	}
	if !body.closed {
		t.Error("读完、关掉之后上游的应答体还没有关（连接没有归还）")
	}
}

// 接入层取回、打包之后才回响应头：读超时放宽到 10 分钟；建连 / TLS 仍是 10 秒。
//
// 超时是连接池这一层的设置、请求上看不到，所以这里看的是：取源码包专用的那一个连接池（等响应头放宽，TLS 握手不变，同样不读
// 环境里的代理）；拿回来的应答体两次收到数据之间的时限；另外三条调用的连接池不变。写请求、等空闲连接没有对应的设置
// （见 README 的已知差异）。
func TestOpenArchiveOnlyTheReadTimeoutIsRelaxed(t *testing.T) {
	if ArchiveTimeout != 630*time.Second {
		t.Errorf("取源码包的读超时是 %s，应为 630 秒", ArchiveTimeout)
	}
	pool := defaultArchiveTransport()
	if pool.ResponseHeaderTimeout != ArchiveTimeout {
		t.Errorf("取源码包等响应头的超时是 %s，应为 %s", pool.ResponseHeaderTimeout, ArchiveTimeout)
	}
	if pool.TLSHandshakeTimeout != RequestTimeout {
		t.Errorf("取源码包的 TLS 握手超时是 %s，应为 %s", pool.TLSHandshakeTimeout, RequestTimeout)
	}
	if pool.Proxy != nil {
		t.Error("取源码包的连接池读了环境里的代理（Proxy 应为空：只连配置里的那一个地址）")
	}
	if got := defaultTransport().ResponseHeaderTimeout; got != RequestTimeout {
		t.Errorf("另外三条调用等响应头的超时是 %s，应为 %s", got, RequestTimeout)
	}
	// 响应体开始传之后：两次收到数据之间不超过 10 分钟
	client, _ := newTestClient(t, archiveOK)
	stream, err := client.OpenArchive(context.Background(), archiveCall())
	if err != nil {
		t.Fatalf("open_archive：%v", err)
	}
	if stream.body.timeout != ArchiveTimeout {
		t.Errorf("读应答体的时限是 %s，应为 %s", stream.body.timeout, ArchiveTimeout)
	}
	stream.Close()
	// 注入了传输层时，两边的客户端共用它
	if client.archive.Transport != client.http.Transport {
		t.Errorf("注入的传输层没有被两边的客户端共用：%T / %T", client.archive.Transport, client.http.Transport)
	}
	// 线上（没有注入）：取源码包的客户端用自己的连接池，另外三条调用仍是 10 秒
	online, err := NewClient(testBase, testToken, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer online.Close()
	archivePool, isPool := online.archive.Transport.(*http.Transport)
	if !isPool || archivePool.ResponseHeaderTimeout != ArchiveTimeout {
		t.Errorf("线上取源码包的连接池是 %T，等响应头的超时不是 %s", online.archive.Transport, ArchiveTimeout)
	}
	plainPool, isPool := online.http.Transport.(*http.Transport)
	if !isPool || plainPool.ResponseHeaderTimeout != RequestTimeout {
		t.Errorf("线上另外三条调用的连接池是 %T，等响应头的超时不是 %s", online.http.Transport, RequestTimeout)
	}
}

// 仓库或提交在托管平台上取不到：404 archive_unavailable，说明文字取自接入层。
func TestOpenArchive404IsArchiveUnavailableWithTheIngressExplanation(t *testing.T) {
	client, _ := newTestClient(t, func(seenRequest) *http.Response {
		return jsonReply(404, `{"detail": "git_fetch_failed: not our ref"}`)
	})
	call := archiveCall()
	call.Repo = "ohpcd/ghost"
	e := wantError(t, errOf(func() error { _, err := client.OpenArchive(context.Background(), call); return err }),
		404, CodeArchiveUnavailable)
	if !strings.Contains(e.Message, "托管平台") || !strings.Contains(e.Message, "git_fetch_failed") {
		t.Errorf("文案是 %q", e.Message)
	}
}

// 托管平台限流：429 archive_rate_limited（过一会儿再取就行），说明文字取自接入层。
func TestOpenArchive429IsRateLimitedAndRetryable(t *testing.T) {
	client, _ := newTestClient(t, func(seenRequest) *http.Response { return jsonReply(429, `{"detail": "slow down"}`) })
	e := wantError(t, errOf(func() error { _, err := client.OpenArchive(context.Background(), archiveCall()); return err }),
		429, CodeArchiveRateLimited)
	if !strings.Contains(e.Message, "slow down") {
		t.Errorf("文案是 %q", e.Message)
	}
}

// 接入层拒绝了这次请求（4xx 里除了 401 / 403 与上面两条）：422 archive_rejected，说明文字取自接入层。
func TestOpenArchiveRejectionsCarryTheIngressExplanation(t *testing.T) {
	for _, status := range []int{400, 422} {
		client, _ := newTestClient(t, func(seenRequest) *http.Response {
			return jsonReply(status, `{"detail": "sha is not a commit"}`)
		})
		call := archiveCall()
		call.SHA = "nope"
		e := wantError(t, errOf(func() error { _, err := client.OpenArchive(context.Background(), call); return err }),
			422, CodeArchiveRejected)
		if !strings.Contains(e.Message, "sha is not a commit") {
			t.Errorf("HTTP %d：文案是 %q", status, e.Message)
		}
	}
}

// 连不上 / 超时 / 5xx / 3xx / 401 / 403：502，且令牌不出现在错误文案与日志里。
// （源码包的应答本来就不是 JSON，所以 UNUSABLE 里「不是 JSON」那几条对它不算故障。）
func TestOpenArchiveUnusableAnswersAre502(t *testing.T) {
	answers := unusableAnswers()
	for _, name := range []string{"500", "502", "503", "302", "401", "403"} {
		t.Run(name, func(t *testing.T) {
			logs := captureLogs(t)
			answer := answers[name]
			if answer == nil {
				t.Fatalf("测试里没有名为 %q 的预设应答", name)
			}
			client, _ := newTestClient(t, func(seenRequest) *http.Response { return answer() })
			_, err := client.OpenArchive(context.Background(), archiveCall())
			e := wantError(t, err, 502, CodeIngressUnreachable)
			if strings.Contains(logs.String(), testToken) || strings.Contains(e.Message, testToken) {
				t.Errorf("令牌漏出来了：文案 %q，日志 %s", e.Message, logs.String())
			}
		})
	}
}

// 出错的应答是流式的也要读完（说明文字才进得了日志与错误文案）并关掉，不留着连接。
func TestOpenArchiveErrorBodiesAreStreamedReadAndReleased(t *testing.T) {
	logs := captureLogs(t)
	text := []byte(`{"detail": "git_timeout: gave up`)
	body := &trackedBody{chunks: [][]byte{text[:9], text[9:], []byte(`"}`)}}
	client, _ := newTestClient(t, func(seenRequest) *http.Response { return archiveResponse(502, http.Header{}, body) })
	e := wantError(t, errOf(func() error { _, err := client.OpenArchive(context.Background(), archiveCall()); return err }),
		502, CodeIngressUnreachable)
	if !strings.Contains(logs.String(), "git_timeout") || !strings.Contains(e.Message, "HTTP 502") {
		t.Errorf("文案是 %q，日志是 %q", e.Message, logs.String())
	}
	if !body.closed {
		t.Error("出错的应答读完之后没有关（连接没有归还）")
	}
}

// 连不上 / 读超时 / 连接被对端断掉：一律 502，错误文案里不带令牌，日志里也没有。
func TestOpenArchiveNetworkFailuresAre502(t *testing.T) {
	logs := captureLogs(t)
	for _, cause := range []struct {
		name string
		err  error
	}{
		{"ConnectError", &net.OpError{Op: "dial", Err: errors.New("boom")}},
		{"ReadTimeout", &timeoutError{}},
		{"RemoteProtocolError", io.ErrUnexpectedEOF},
	} {
		client, fake := newTestClient(t, archiveOK)
		fake.failure = cause.err
		_, err := client.OpenArchive(context.Background(), archiveCall())
		e := wantError(t, err, 502, CodeIngressUnreachable)
		if strings.Contains(e.Message, testToken) {
			t.Errorf("%s：错误文案里漏出了令牌：%q", cause.name, e.Message)
		}
	}
	if strings.Contains(logs.String(), testToken) {
		t.Errorf("日志里漏出了令牌：%s", logs.String())
	}
}
