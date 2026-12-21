package dispatch

// 金样的 archive 段：open_archive——工位按任务取源码包时控制面回调接入层（GET /v1/repos/archive）。
// 应答体是二进制：金样里记 base64（body_b64），接入层的应答头另给（headers，名字已小写）；成功时记状态码、
// 应答头与读出来的应答体。发出的请求只记请求行、原始查询串、带没带 Bearer 头、Accept-Encoding 的声明。
// 「刚拿到响应头时应答体还没动」那一段假传输层量不出来，由 TestOpenArchive 自己钉。

import (
	"context"
	"encoding/base64"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"sort"
	"strconv"
	"strings"
	"testing"

	"github.com/OpenHarmonyPCDeveloper/ohpcd-kernel/py"
)

// archiveTransport：录制时 _dispatch_archive_transport 的对应物。应答头照录制时给的原样摆好（名字小写），
// 应答体不预告长度（录制时给的是一个分块的流；httpx 不另补 Content-Length）。
type archiveTransport struct {
	broken bool
	status int
	header http.Header
	body   []byte
	seen   *goldenSeen
	accept string
}

func newArchiveTransport(t *testing.T, answer *py.OD) *archiveTransport {
	t.Helper()
	tr := &archiveTransport{broken: answer == nil, header: http.Header{}}
	if answer == nil {
		return tr
	}
	tr.status = goldenInt(t, answer, "status")
	raw, err := base64.StdEncoding.DecodeString(goldenStr(answer, "body_b64"))
	if err != nil {
		t.Fatalf("archive 段的 body_b64 不是 base64: %v", err)
	}
	tr.body = raw
	if headers, ok := goldenGet(answer, "headers").(*py.OD); ok {
		for _, name := range headers.Keys {
			tr.header.Add(name, goldenStr(headers, name))
		}
	}
	return tr
}

func (a *archiveTransport) RoundTrip(req *http.Request) (*http.Response, error) {
	if a.broken {
		// 连不上：请求没有发出去（录制时那条假传输层也不记请求）
		return nil, errors.New("connection refused")
	}
	a.seen = &goldenSeen{method: req.Method, path: req.URL.Path, query: req.URL.RawQuery,
		auth: req.Header.Get("Authorization")}
	a.accept = req.Header.Get("Accept-Encoding")
	return &http.Response{StatusCode: a.status, Header: a.header,
		Body: io.NopCloser(strings.NewReader(string(a.body))), ContentLength: -1}, nil
}

func replayGoldenArchive(t *testing.T, rows []*py.OD) map[string]int {
	t.Helper()
	outcomes := map[string]int{}
	for _, row := range rows {
		what := "archive." + goldenStr(row, "case")
		params, _ := goldenFromTag(t, goldenChild(t, row, "params")).(*py.OD)
		answer, _ := goldenGet(row, "response").(*py.OD)
		transport := newArchiveTransport(t, answer)
		client, err := NewClient(goldenBase, goldenTok, transport)
		if err != nil {
			t.Fatalf("%s：NewClient: %v", what, err)
		}
		in := ArchiveCall{Repo: goldenStr(params, "repo"), Ref: goldenStr(params, "ref"), SHA: goldenStr(params, "sha")}
		if value := goldenGet(params, "pr"); value != nil {
			number, err := py.IntBigFromString(py.Str(value))
			if err != nil {
				t.Fatalf("%s：金样里的 pr 不是整数：%v", what, value)
			}
			in.PR = number
		}
		// 平台：金样里给了才带（空串那一边 Python 同样不带这个参数）
		in.Provider = goldenStr(params, "provider")
		stream, err := client.OpenArchive(context.Background(), in)
		var got any
		if err == nil {
			// 照端点的做法把应答体读完再关掉；应答头名字小写、按名字排好，多条同名的并成一行
			// （金样那边保留着接入层给的顺序，见 goldenArchiveOK）
			raw, readErr := io.ReadAll(stream)
			stream.Close()
			if readErr != nil {
				t.Fatalf("%s：读应答体: %v", what, readErr)
			}
			headers := py.NewOD()
			names := make([]string, 0, len(stream.Header))
			for name := range stream.Header {
				names = append(names, strings.ToLower(name))
			}
			sort.Strings(names)
			for _, name := range names {
				headers.Set(name, strings.Join(stream.Header.Values(http.CanonicalHeaderKey(name)), ", "))
			}
			got = py.NewOD("status", json.Number(strconv.Itoa(stream.Status)), "headers", headers,
				"body", base64.StdEncoding.EncodeToString(raw))
		}
		client.Close()
		goldenCheckArchiveRequest(t, row, transport, what)
		result := goldenChild(t, row, "result")
		if _, isError := result.Get("error"); err == nil && !isError {
			if _, isRaised := result.Get("raised"); !isRaised {
				ok, _ := result.Get("ok")
				okOD, isOD := ok.(*py.OD)
				if !isOD {
					t.Errorf("%s：Go 这边正常返回，金样是 %s", what, goldenShort(t, result))
				} else {
					goldenSame(t, got, goldenArchiveOK(t, okOD), what)
				}
				outcomes["ok"]++
				continue
			}
		}
		outcomes[goldenOutcome(t, result, got, err, what)]++
	}
	return outcomes
}

// goldenArchiveOK：金样里成功那一次的结果，应答头改按名字排好。Python 的 response.headers 保持着接入层给的
// 顺序，Go 的 http.Header 是不保证顺序的映射——回放时只比有哪些头、各是什么值。
func goldenArchiveOK(t *testing.T, ok *py.OD) *py.OD {
	t.Helper()
	headers, isOD := goldenGet(ok, "headers").(*py.OD)
	if !isOD {
		t.Fatalf("archive 段成功结果里的 headers 不是对象：%s", goldenShort(t, ok))
	}
	names := append([]string(nil), headers.Keys...)
	sort.Strings(names)
	sorted := py.NewOD()
	for _, name := range names {
		sorted.Set(name, goldenStr(headers, name))
	}
	return py.NewOD("status", goldenGet(ok, "status"), "headers", sorted, "body", goldenGet(ok, "body"))
}

// goldenCheckArchiveRequest：Go 这边发出的请求对照金样记下的那一个；各阶段的超时是发请求之前就定下的
// （Python 的 request.extensions["timeout"]），传输层里看不到，这里只核金样记的还是那几个数（读 630 秒、其余 10 秒）。
func goldenCheckArchiveRequest(t *testing.T, row *py.OD, transport *archiveTransport, what string) {
	t.Helper()
	want, _ := goldenGet(row, "request").(*py.OD)
	if want == nil {
		if transport.seen != nil {
			t.Errorf("%s：连不上的那一行，Go 这边记到了请求 %s %s", what, transport.seen.method, transport.seen.path)
		}
		return
	}
	if transport.seen == nil {
		t.Errorf("%s：Go 这边没有发出请求", what)
		return
	}
	got := py.NewOD("method", transport.seen.method, "path", transport.seen.path,
		"query", goldenQueryPairs(transport.seen.query), "bearer", strings.HasPrefix(transport.seen.auth, "Bearer "),
		"accept_encoding", transport.accept)
	expected := py.NewOD("method", goldenStr(want, "method"), "path", goldenStr(want, "path"),
		"query", goldenQueryPairs(goldenStr(want, "query")), "bearer", goldenGet(want, "bearer"),
		"accept_encoding", goldenGet(want, "accept_encoding"))
	goldenSame(t, got, expected, what+"（发出的请求）")
	timeouts := goldenChild(t, want, "timeout")
	for name, wantSeconds := range map[string]float64{"connect": 10, "read": 630, "write": 10, "pool": 10} {
		number, isNumber := goldenGet(timeouts, name).(json.Number)
		seconds, convErr := strconv.ParseFloat(number.String(), 64)
		if !isNumber || convErr != nil || seconds != wantSeconds {
			t.Errorf("%s：金样里这一段请求的 %s 超时是 %s，不是 %v 秒", what, name, goldenShort(t, goldenGet(timeouts, name)), wantSeconds)
		}
	}
}
