package ciapi

import (
	"bytes"
	"compress/gzip"
	"github.com/OpenHarmonyPCDeveloper/ohpcd-kernel/control/domain"
	"io"
	"net/http"
	"strconv"
	"strings"
	"testing"
)

// 读取作业日志那条接口的分段读取：默认值、offset / limit / tail、参数不对、压缩。不连库。
// 应答自己写正文的那一种与压缩的取舍在内核里测（raw_response_test.go）。

// pagePath：读取作业日志的地址（不带查询串）。
const pagePath = "/v1/runs/" + jlRun + "/jobs/" + jlJob + "/log"

// jlLineCount：data 有多少行（换行符的个数；末尾不是换行符时最后一行也算）。
func jlLineCount(data []byte) int {
	n := bytes.Count(data, []byte("\n"))
	if len(data) > 0 && data[len(data)-1] != '\n' {
		n++
	}
	return n
}

// jlLineAt：第 line 行（从 0 起）第一个字节的偏移；line 等于行数时是文件末尾。
func jlLineAt(data []byte, line int) int {
	if line <= 0 {
		return 0
	}
	seen := 0
	for i, c := range data {
		if c == '\n' {
			seen++
			if seen == line {
				return i + 1
			}
		}
	}
	return len(data)
}

// jlLinesOf：data 里第 start 行起 count 行的字节（count < 0 表示到末尾）。与接口的实现无关的朴素算法。
func jlLinesOf(data []byte, start, count int) []byte {
	total := jlLineCount(data)
	if start >= total || count == 0 {
		return []byte{}
	}
	end := total
	if count >= 0 && start+count < total {
		end = start + count
	}
	return data[jlLineAt(data, start):jlLineAt(data, end)]
}

// jlTailLines：data 的最后 n 行。
func jlTailLines(data []byte, n int) []byte {
	return jlLinesOf(data, max(0, jlLineCount(data)-n), -1)
}

// pageLog：n 行 ndjson，每行（连换行符）正好 width 字节：`{"i": <序号>, "pad": "xxxx…"}\n`。
func pageLog(n, width int) []byte {
	var sb strings.Builder
	for i := 0; i < n; i++ {
		head := `{"i": ` + strconv.Itoa(i) + `, "pad": "`
		line := head + strings.Repeat("x", max(0, width-len(head)-3)) + `"}`
		sb.WriteString(line[:min(len(line), width-1)])
		sb.WriteByte('\n')
	}
	return []byte(sb.String())
}

// pageEnv：摆好一份日志，返回读取环境与读者（普通登录用户）的请求头。
func pageEnv(t *testing.T, log []byte) (*jlEnv, map[string]string) {
	t.Helper()
	e := newJL(t, 0)
	jlSeed(t, e, log)
	return e, jlBearer(jlToken(t, "alice", "user"))
}

// pageGet：带查询串与额外的请求头读日志。
func pageGet(e *jlEnv, query string, headers map[string]string) jlResp {
	if query != "" {
		query = "?" + query
	}
	return e.jlSend(http.MethodGet, pagePath+query, headers, nil)
}

// 不带参数、日志不大（不到 2000 行、不到 1 MiB）：整份返回，正文与日志原文相同，只是多了分段信息的响应头。
func TestJobLogPage_DefaultSmallLogIsWhole(t *testing.T) {
	log := pageLog(1500, 64)
	e, reader := pageEnv(t, log)
	r := pageGet(e, "", reader)
	if r.status != 200 || r.text() != string(log) {
		t.Fatalf("不带参数：状态 %d，正文 %d 字节；要 200 与整份日志相同（%d 字节）", r.status, len(r.raw), len(log))
	}
	for name, want := range map[string]string{
		"content-type":            "application/x-ndjson",
		"content-length":          strconv.Itoa(len(log)),
		"x-ohpcd-log-bytes":       strconv.Itoa(len(log)),
		"x-ohpcd-log-truncated":   "0",
		"x-ohpcd-log-offset":      "0",
		"x-ohpcd-log-returned":    "1500",
		"x-ohpcd-log-total-lines": "1500",
		"x-ohpcd-log-more":        "0",
		"cache-control":           "no-store",
	} {
		if got := r.header.Get(name); got != want {
			t.Errorf("不带参数读小日志的 %s 是 %q，应为 %q", name, got, want)
		}
	}
	if r.header.Get("Content-Encoding") != "" {
		t.Errorf("没有要 gzip 却压缩了：%q", r.header.Get("Content-Encoding"))
	}
	// 原有的 X-Ohpcd-Log-Truncated 说的仍是「上传前被截断过」，与分段无关
	e2, reader2 := pageEnv(t, append(pageLog(3, 40), `{"type": "trailer", "truncated": true}`+"\n"...))
	if r := pageGet(e2, "", reader2); r.header.Get("x-ohpcd-log-truncated") != "1" || r.header.Get("x-ohpcd-log-more") != "0" {
		t.Errorf("上传前被截断过的小日志：truncated %q、more %q，应为 1 与 0", r.header.Get("x-ohpcd-log-truncated"), r.header.Get("x-ohpcd-log-more"))
	}
}

// 不带参数、日志超过 2000 行：只返回最后 2000 行，带上「还有没返回的内容」的标记。
func TestJobLogPage_DefaultIsLast2000Lines(t *testing.T) {
	log := pageLog(3000, 64)
	e, reader := pageEnv(t, log)
	r := pageGet(e, "", reader)
	if want := jlTailLines(log, 2000); r.status != 200 || r.text() != string(want) {
		t.Fatalf("不带参数：状态 %d，正文 %d 字节；要 200 与最后 2000 行相同（%d 字节）", r.status, len(r.raw), len(want))
	}
	for name, want := range map[string]string{
		"x-ohpcd-log-offset":      "1000",
		"x-ohpcd-log-returned":    "2000",
		"x-ohpcd-log-total-lines": "3000",
		"x-ohpcd-log-more":        "1",
		"x-ohpcd-log-bytes":       strconv.Itoa(len(log)),
	} {
		if got := r.header.Get(name); got != want {
			t.Errorf("不带参数读 3000 行日志的 %s 是 %q，应为 %q", name, got, want)
		}
	}
	// 接着取前面的部分：从 0 行起 1000 行，正好接上
	prev := pageGet(e, "offset=0&limit=1000", reader)
	if prev.status != 200 || prev.text() != string(jlLinesOf(log, 0, 1000)) || prev.header.Get("x-ohpcd-log-more") != "1" {
		t.Errorf("offset=0&limit=1000：状态 %d、%d 字节、more %q，应为 200、%d 字节、more 1", prev.status, len(prev.raw), prev.header.Get("x-ohpcd-log-more"), len(jlLinesOf(log, 0, 1000)))
	}
}

// 不带参数、不到 2000 行但超过 1 MiB：两个上限先到为准——只返回末尾不超过 1 MiB 的那几个完整的行。
func TestJobLogPage_DefaultIsCappedAtOneMiB(t *testing.T) {
	log := pageLog(1500, 1024) // 1500 行，每行 1 KiB：不到 2000 行，但一共约 1.5 MiB
	e, reader := pageEnv(t, log)
	r := pageGet(e, "", reader)
	if len(r.raw) > JobLogDefaultBytes || r.text() != string(jlTailLines(log, len(r.raw)/1024)) {
		t.Fatalf("不带参数：状态 %d，正文 %d 字节；要不超过 %d 字节，且是末尾的完整行", r.status, len(r.raw), JobLogDefaultBytes)
	}
	// 1024 行正好 1 MiB：前面的 476 行这次不返回
	if len(r.raw) != JobLogDefaultBytes || r.header.Get("x-ohpcd-log-returned") != "1024" || r.header.Get("x-ohpcd-log-offset") != "476" {
		t.Errorf("不带参数：正文 %d 字节、offset %q、returned %q；应为 %d 字节、offset 476、returned 1024",
			len(r.raw), r.header.Get("x-ohpcd-log-offset"), r.header.Get("x-ohpcd-log-returned"), JobLogDefaultBytes)
	}
	if r.header.Get("x-ohpcd-log-more") != "1" || r.header.Get("x-ohpcd-log-total-lines") != "1500" {
		t.Errorf("不带参数：more %q、total %q，应为 1 与 1500", r.header.Get("x-ohpcd-log-more"), r.header.Get("x-ohpcd-log-total-lines"))
	}
	// 显式分段不受 1 MiB 的限制（行数上限 5000）：一次能取到整份
	if whole := pageGet(e, "limit=5000", reader); whole.status != 200 || whole.text() != string(log) {
		t.Errorf("limit=5000：状态 %d，正文 %d 字节，应为整份 %d 字节", whole.status, len(whole.raw), len(log))
	}
}

// 不带参数、连最后一行都比 1 MiB 长：返回 0 行并带「还有没返回的内容」的标记；这一行要用 offset / limit 显式取。
func TestJobLogPage_DefaultWhenLastLineIsTooLong(t *testing.T) {
	long := `{"text": "` + strings.Repeat("y", JobLogDefaultBytes+16) + `"}` + "\n"
	log := append(pageLog(10, 32), long...)
	e, reader := pageEnv(t, log)
	r := pageGet(e, "", reader)
	if r.status != 200 || len(r.raw) != 0 || r.header.Get("content-length") != "0" {
		t.Fatalf("不带参数：状态 %d，正文 %d 字节、content-length %q；要 200 与 0 字节", r.status, len(r.raw), r.header.Get("content-length"))
	}
	// 偏移报的是文件末尾（第 11 行的位置，一行都不到）；调用方按「偏移 + 返回的行数」接着取不会原地打转
	for name, want := range map[string]string{
		"x-ohpcd-log-offset": "11", "x-ohpcd-log-returned": "0", "x-ohpcd-log-total-lines": "11", "x-ohpcd-log-more": "1",
	} {
		if got := r.header.Get(name); got != want {
			t.Errorf("不带参数的 %s 是 %q，应为 %q", name, got, want)
		}
	}
	// 这一行本身取到了；more 仍是 1，因为前面的 10 行没有返回
	if one := pageGet(e, "offset=10&limit=1", reader); one.status != 200 || one.text() != long || one.header.Get("x-ohpcd-log-more") != "1" {
		t.Errorf("offset=10&limit=1：状态 %d、%d 字节、more %q，应为 200、%d 字节、more 1", one.status, len(one.raw), one.header.Get("x-ohpcd-log-more"), len(long))
	}
}

// offset / limit / tail 的各种组合。
func TestJobLogPage_OffsetLimitTail(t *testing.T) {
	for _, finalNewline := range []bool{true, false} {
		log := pageLog(40, 24)
		if !finalNewline {
			log = log[:len(log)-1] // 最后一行没有换行符结尾
		}
		e, reader := pageEnv(t, log)
		for _, c := range []struct {
			query      string
			start, end int // 要返回的行区间 [start, end)
			more       string
		}{
			{"offset=0", 0, 40, "0"},
			{"offset=2", 2, 40, "1"},
			{"offset=39", 39, 40, "1"},
			{"offset=40", 40, 40, "1"}, // 一行都没有（已经过了末尾）；前面 40 行没返回，所以仍是「还有没返回的内容」
			{"offset=99", 99, 99, "1"},
			{"limit=3", 0, 3, "1"},
			{"limit=40", 0, 40, "0"},
			{"limit=5000", 0, 40, "0"},
			{"limit=0", 0, 0, "1"},
			{"offset=1&limit=2", 1, 3, "1"},
			{"offset=38&limit=10", 38, 40, "1"}, // 取到了末尾；前面还有
			{"offset=3&limit=0", 3, 3, "1"},     // 中间的空一段：后面还有行
			{"tail=2", 38, 40, "1"},
			{"tail=40", 0, 40, "0"},
			{"tail=5000", 0, 40, "0"},
			{"tail=0", 40, 40, "1"},
		} {
			r := pageGet(e, c.query, reader)
			want := jlLinesOf(log, c.start, c.end-c.start)
			label := "最后一行" + map[bool]string{true: "有", false: "没有"}[finalNewline] + "换行符结尾，" + c.query
			if r.status != 200 || r.text() != string(want) {
				t.Errorf("%s：状态 %d，正文 %d 字节，应为 200 与 %d 字节", label, r.status, len(r.raw), len(want))
				continue
			}
			for name, want := range map[string]string{
				"x-ohpcd-log-offset":      strconv.Itoa(c.start),
				"x-ohpcd-log-returned":    strconv.Itoa(c.end - c.start),
				"x-ohpcd-log-total-lines": "40",
				"x-ohpcd-log-more":        c.more,
				"x-ohpcd-log-bytes":       strconv.Itoa(len(log)),
				"content-length":          strconv.Itoa(len(want)),
			} {
				if got := r.header.Get(name); got != want {
					t.Errorf("%s：%s 是 %q，应为 %q", label, name, got, want)
				}
			}
		}
	}
}

// 参数不合法：不是整数、负数、超过上限、tail 与 offset / limit 同时给——都是 422。
func TestJobLogPage_BadParamsAre422(t *testing.T) {
	e, reader := pageEnv(t, pageLog(30, 24))
	for _, query := range []string{
		"offset=abc", "offset=-1", "offset=1.5", "offset=", "offset=99999999999999999999",
		"limit=abc", "limit=-1", "limit=5001", "limit=1e3",
		"tail=abc", "tail=-1", "tail=5001", "tail=1e3",
		"offset=1&tail=2", "limit=1&tail=2", "offset=0&limit=1&tail=2",
	} {
		r := pageGet(e, query, reader)
		if r.status != http.StatusUnprocessableEntity || r.code() != domain.CodeValidation {
			t.Errorf("?%s：状态 %d、错误码 %q，应为 422 validation_error", query, r.status, r.code())
		}
		if strings.Contains(r.code(), "500") || r.status >= 500 {
			t.Errorf("?%s：参数不合法却回了 %d", query, r.status)
		}
	}
	// 同时给的那几种：文案说明是哪一个参数
	for _, query := range []string{"offset=1&tail=2", "limit=1&tail=2"} {
		if r := pageGet(e, query, reader); !strings.Contains(r.text(), "tail") {
			t.Errorf("?%s：应答 %s 里没有说到 tail", query, r.text())
		}
	}
	// 上限本身是合法的；带正号、小数部分全是 0 的写法按 pydantic 的宽松规矩也是整数
	for _, query := range []string{"limit=5000", "tail=5000", "offset=5000", "limit=0", "tail=0", "offset=0", "tail=+2", "tail=2.0", "offset=%2B3"} {
		if r := pageGet(e, query, reader); r.status != 200 {
			t.Errorf("?%s：状态 %d，应为 200", query, r.status)
		}
	}
}

// 压缩：请求头 Accept-Encoding 里有 gzip 才压；要了 gzip 也不改分段信息。
func TestJobLogPage_Gzip(t *testing.T) {
	log := pageLog(600, 64)
	e, reader := pageEnv(t, log)
	gunzip := func(t *testing.T, raw []byte) []byte {
		t.Helper()
		zr, err := gzip.NewReader(bytes.NewReader(raw))
		if err != nil {
			t.Fatalf("正文不是 gzip：%v", err)
		}
		out, err := io.ReadAll(zr)
		if err != nil {
			t.Fatal(err)
		}
		return out
	}
	for _, c := range []struct {
		accept, name string
		compress     bool
	}{
		{"", "不带 Accept-Encoding", false},
		{"identity", "只要 identity", false},
		{"br", "只要 br", false},
		{"*", "只有 *", false},
		{"gzip", "gzip", true},
		{"GZIP", "GZIP（不分大小写）", true},
		{"gzip, deflate, br", "gzip, deflate, br", true},
		{"deflate, gzip;q=0.5", "gzip 的 q 是 0.5", true},
		{"gzip;q=0", "gzip 的 q 是 0", false},
		{"gzip;q=0, deflate", "gzip 的 q 是 0、另有 deflate", false},
	} {
		headers := map[string]string{}
		for k, v := range reader {
			headers[k] = v
		}
		if c.accept != "" {
			headers["Accept-Encoding"] = c.accept
		}
		r := pageGet(e, "tail=300", headers)
		want := jlTailLines(log, 300)
		body := r.raw
		if c.compress {
			if r.header.Get("Content-Encoding") != "gzip" {
				t.Errorf("%s：Content-Encoding 是 %q，应为 gzip", c.name, r.header.Get("Content-Encoding"))
			}
			if r.header.Get("Content-Length") != "" {
				t.Errorf("%s：压缩之后不该再给 Content-Length，得到 %q", c.name, r.header.Get("Content-Length"))
			}
			if len(r.raw) >= len(want) {
				t.Errorf("%s：压缩后 %d 字节，没有比原来的 %d 字节小", c.name, len(r.raw), len(want))
			}
			body = gunzip(t, r.raw)
		} else {
			if r.header.Get("Content-Encoding") != "" {
				t.Errorf("%s：没有要 gzip 却带了 Content-Encoding %q", c.name, r.header.Get("Content-Encoding"))
			}
			if r.header.Get("Content-Length") != strconv.Itoa(len(want)) {
				t.Errorf("%s：Content-Length 是 %q，应为 %d", c.name, r.header.Get("Content-Length"), len(want))
			}
		}
		if body == nil || string(body) != string(want) {
			t.Errorf("%s：解压后的正文 %d 字节，应为 %d 字节（最后 300 行）", c.name, len(body), len(want))
		}
		if vary := r.header.Get("Vary"); vary == "" || !strings.Contains(strings.ToLower(vary), "accept-encoding") {
			t.Errorf("%s：Vary 是 %q，应含 Accept-Encoding", c.name, vary)
		}
		// 分段信息说的是日志的行，与压不压缩无关
		if r.header.Get("x-ohpcd-log-returned") != "300" || r.header.Get("x-ohpcd-log-offset") != "300" || r.header.Get("x-ohpcd-log-more") != "1" {
			t.Errorf("%s：offset %q、returned %q、more %q，应为 300、300、1", c.name,
				r.header.Get("x-ohpcd-log-offset"), r.header.Get("x-ohpcd-log-returned"), r.header.Get("x-ohpcd-log-more"))
		}
	}
}
