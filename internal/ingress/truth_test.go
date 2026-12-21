package ingress

import (
	"compress/gzip"
	"encoding/hex"
	"encoding/json"
	"io"
	"os"
	"path/filepath"
	"reflect"
	"regexp"
	"slices"
	"strconv"
	"strings"
	"testing"
	"time"
)

// 真值表：Python 版接入层（FastAPI，CPython 3.12.3）对一批请求的真实答复，是固定的回归基线。测试拿同一批请求
// 打自己的 handler，逐条对照；行为是有意改动时，按新的预期更新 testdata 下真值表里对应的条目。

type truthCase struct {
	Name    string          `json:"name"`
	Method  string          `json:"method"`
	Path    string          `json:"path"`
	Headers [][2]string     `json:"headers"`
	Content string          `json:"content"` // 请求体，十六进制；没有请求体时为空
	Follow  bool            `json:"follow"`
	Status  int             `json:"status"`
	Body    json.RawMessage `json:"body"` // 响应体解析后的 JSON；不是 JSON 时是 {"_raw": …, "_content_type": …}
	Raw     string          `json:"raw"`  // 响应体原文
	Ctype   string          `json:"ctype"`
	Allow   string          `json:"allow"`
	Loc     string          `json:"location"`
}

// loadTruthRaw：真值表原文（解压后，录制时写下来的那份 JSON）。
func loadTruthRaw(t *testing.T) []byte {
	t.Helper()
	f, err := os.Open(filepath.Join(testdataDir, "api_truth.json.gz"))
	if err != nil {
		t.Fatalf("打开真值表: %v", err)
	}
	defer f.Close()
	zr, err := gzip.NewReader(f)
	if err != nil {
		t.Fatalf("解压真值表: %v", err)
	}
	raw, err := io.ReadAll(zr)
	if err != nil {
		t.Fatalf("读真值表: %v", err)
	}
	return raw
}

func loadTruth(t *testing.T) []truthCase {
	t.Helper()
	raw := loadTruthRaw(t)
	var cases []truthCase
	if err := json.Unmarshal(raw, &cases); err != nil {
		t.Fatalf("真值表不是合法 JSON: %v", err)
	}
	if len(cases) == 0 {
		t.Fatal("真值表是空的")
	}
	return cases
}

// checkTruthRecording：真值表是冻着钟录的——录制时把 time.time() 钉在 truthUnix + 0.5，uuid4 换成固定后缀表。
// 这里对着原文再查同一组断言：自动投递 id 全是 truthUnix 那一秒，后缀按
// truthSuffixes 的顺序首次出现、五个都齐，时间戳全是 truthUnix 那一刻。对不上就是常量与真值没一起改，
// freezeTruthClock 重放出来的必然对不上——先在这里说清楚，别到几百条对照里去找。
func checkTruthRecording(t *testing.T, raw []byte) {
	t.Helper()
	text := string(raw)
	wantSecond := strconv.FormatInt(truthUnix, 10)
	var order []string
	seen := map[string]bool{}
	for _, m := range truthAutoID.FindAllStringSubmatch(text, -1) {
		if m[1] != wantSecond {
			t.Fatalf("真值里有不是录制那一刻的投递 id：dispatch-%s-%s（秒数要 %s）", m[1], m[2], wantSecond)
		}
		if !seen[m[2]] {
			seen[m[2]] = true
			order = append(order, m[2])
		}
	}
	if !slices.Equal(order, truthSuffixes) {
		t.Fatalf("真值里投递 id 的后缀依次是 %v；truthSuffixes 是 %v", order, truthSuffixes)
	}
	wantStamp := time.Unix(truthUnix, 0).UTC().Format("2006-01-02T15:04:05+00:00")
	var stamps []string
	for _, s := range truthTimestamp.FindAllString(text, -1) {
		if !slices.Contains(stamps, s) {
			stamps = append(stamps, s)
		}
	}
	slices.Sort(stamps)
	if len(stamps) != 1 || stamps[0] != wantStamp {
		t.Fatalf("真值里的时间戳是 %s（要只有 %s）", trunc(strings.Join(stamps, " "), 300), wantStamp)
	}
}

// body：请求体原文；没有请求体时是 nil。
func (c truthCase) body() []byte {
	if c.Content == "" {
		return nil
	}
	b, err := hex.DecodeString(c.Content)
	if err != nil {
		panic(err)
	}
	return b
}

func (c truthCase) header(name string) (string, bool) {
	for _, h := range c.Headers {
		if strings.EqualFold(h[0], name) {
			return h[1], true
		}
	}
	return "", false
}

// jsonContentType：FastAPI 只在内容类型是 application/json 或 application/*+json 时才把请求体当 JSON 解析。
func (c truthCase) jsonContentType() bool {
	ct, ok := c.header("content-type")
	return ok && isJSONContentType(ct)
}

// firstError：422 响应里第一条校验错误。
func (c truthCase) firstError(t *testing.T) map[string]any {
	t.Helper()
	var resp struct {
		Detail []map[string]any `json:"detail"`
	}
	if err := json.Unmarshal(c.Body, &resp); err != nil || len(resp.Detail) == 0 {
		t.Fatalf("%s: 响应不是 422 的形状: %s", c.Name, c.Raw)
	}
	return resp.Detail[0]
}

func (c truthCase) detail() string {
	var resp struct {
		Detail string `json:"detail"`
	}
	if err := json.Unmarshal(c.Body, &resp); err != nil {
		return ""
	}
	return resp.Detail
}

// maxDepth：字节数组里括号的最大嵌套深度（字符串里的不算）。只用来认出「深嵌套」用例。
func maxDepth(b []byte) int {
	depth, max := 0, 0
	inString, escaped := false, false
	for _, x := range b {
		switch {
		case inString && escaped:
			escaped = false
		case inString && x == '\\':
			escaped = true
		case x == '"':
			inString = !inString
		case inString:
		case x == '{' || x == '[':
			depth++
			if depth > max {
				max = depth
			}
		case x == '}' || x == ']':
			depth--
		}
	}
	return max
}

// 真值表里跨次运行会变的值：时间戳、随机生成的投递 id、重定向 Location 里的主机名。
var (
	truthTimestamp  = regexp.MustCompile(`\d{4}-\d\d-\d\dT\d\d:\d\d:\d\d\+00:00`)
	truthDispatchID = regexp.MustCompile(`dispatch-\d+-[0-9a-f]{8}`)
	truthHost       = regexp.MustCompile(`http://[^/]+`)
	// truthAutoID：认自动投递 id 的那条（秒数与后缀分开取）
	truthAutoID = regexp.MustCompile(`dispatch-(\d{10})-([0-9a-f]{8})`)
)

// maskVolatile：把这些值换成固定的记号，两边才能逐字比。
func maskVolatile(s string) string {
	s = truthTimestamp.ReplaceAllString(s, "<ts>")
	s = truthDispatchID.ReplaceAllString(s, "<did>")
	s = truthHost.ReplaceAllString(s, "http://<host>")
	return s
}

// maskTree：解析后的 JSON 里的时间戳换成记号（列表端点每条的 created_at / updated_at 都会变）。
func maskTree(v any) any {
	switch x := v.(type) {
	case string:
		return maskVolatile(x)
	case map[string]any:
		for k, item := range x {
			x[k] = maskTree(item)
		}
		return x
	case []any:
		for i, item := range x {
			x[i] = maskTree(item)
		}
		return x
	}
	return v
}

// parseMasked：JSON 文本 → 解析并把时间戳换成记号。
func parseMasked(t *testing.T, what, s string) any {
	t.Helper()
	var v any
	if err := json.Unmarshal([]byte(s), &v); err != nil {
		t.Fatalf("%s: 不是 JSON: %v\n%s", what, err, s)
	}
	return maskTree(v)
}

// equalMasked：两段 JSON 文本解析、抹掉时间戳之后相等。
func equalMasked(a, b string) bool {
	var va, vb any
	if json.Unmarshal([]byte(a), &va) != nil || json.Unmarshal([]byte(b), &vb) != nil {
		return false
	}
	return reflect.DeepEqual(maskTree(va), maskTree(vb))
}
