package dispatch

// 手动触发入口里不连库那一段的金样回放：
// 三个业务错误经信封的样子、接入层错误应答里说明文字的提取（explain）、没配接入层时的文案、三条出站调用
// （应答逐种给到，比发出去的请求与各操作的处理结果）、输入按声明的整理、工作流列表的整理、建出来的 run 的引用。
//
// testdata/python_dispatch_golden.json 是固定的回归基线。这里按金样里记的调用方式逐行再调一次；行为是有意改动时，
// 按新的预期更新金样里对应的条目（不改 meta）：
//   - 值：带类型标签（api_tag）——金样里的解码成 Go 值，Go 的结果再编码成同一种形状，两边写成紧凑 JSON 后
//     逐字对（键序也比）
//   - 业务错误：错误码 / 状态码 / 文案逐项比
//   - 没接住的异常：只比类名
//   - 非法 YAML 的报错只比前缀（两边的解析器不同，同 runs 包的金样）

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"io"
	"math"
	"math/big"
	"net/http"
	"net/url"
	"os"
	"sort"
	"strconv"
	"strings"
	"testing"

	"github.com/OpenHarmonyPCDeveloper/ohpcd-ci/internal/control/runs"
	"github.com/OpenHarmonyPCDeveloper/ohpcd-kernel/control"
	"github.com/OpenHarmonyPCDeveloper/ohpcd-kernel/control/domain"
	"github.com/OpenHarmonyPCDeveloper/ohpcd-kernel/py"
)

const (
	goldenPath = "testdata/python_dispatch_golden.json"
	goldenBase = "http://ingress.test"
	// yamlErrorPrefix：非法 YAML 的报错从这里开始（后面的原文两边的解析器不一样，只比到这里）
	yamlErrorPrefix = "workflow 不是合法 YAML："
)

// goldenTok：回调接入层的令牌，单元测试的夹具值（不是凭证），与金样里的相同；金样里只记「带了 Bearer 头」。
var goldenTok = "fixture-ingress-token-" + strings.Repeat("t", 32)

// goldenReplay：回放金样的一段；返回 Go 这边各类结果的行数（nil = 这一段不记分布）。
type goldenReplay func(t *testing.T, rows []*py.OD) map[string]int

func TestGoldenDispatch(t *testing.T) {
	captureLogs(t) // 出站调用按应答记日志；回放时这些日志只是噪音，收进缓冲区不打印
	doc := goldenLoad(t)
	goldenRecordedInDeployment(t, doc)
	replayGoldenDispatch(t, doc)
}

// replayGoldenDispatch：金样的每一段逐行回放。
func replayGoldenDispatch(t *testing.T, doc *py.OD) {
	t.Helper()
	counts := goldenChild(t, doc, "counts")
	for _, sec := range []struct {
		name   string
		replay goldenReplay
	}{
		{"errors", replayGoldenErrors},
		{"explain", replayGoldenExplain},
		{"settings", replayGoldenSettings},
		{"client", replayGoldenClient},
		{"archive", replayGoldenArchive},
		{"resolve_inputs", replayGoldenResolveInputs},
		{"describe", replayGoldenDescribe},
		{"new_run_ref", replayGoldenNewRunRef},
		{"text_of", replayGoldenTextOf},
	} {
		rows := goldenRows(t, doc, sec.name)
		if want := goldenGet(counts, sec.name); want != json.Number(strconv.Itoa(len(rows))) {
			t.Errorf("%s：金样 counts 记的是 %v 行，这一段实际 %d 行", sec.name, want, len(rows))
		}
		spread := sec.replay(t, rows)
		if spread == nil {
			continue
		}
		// 各类结果的行数也要对得上金样记的分布（比对走岔了——比如把错比成了通过——这里会露出来）
		got := py.NewOD()
		for _, key := range sortedKeys(spread) {
			got.Set(key, json.Number(strconv.Itoa(spread[key])))
		}
		goldenSame(t, got, goldenChild(t, counts, sec.name+"_outcomes"), sec.name+"（各类结果的行数）")
	}
}

// ─────────────────────────────────────────────────────────────
// errors：三个业务错误构造出来经信封的样子
// ─────────────────────────────────────────────────────────────

func replayGoldenErrors(t *testing.T, rows []*py.OD) map[string]int {
	t.Helper()
	for _, row := range rows {
		class, message := goldenStr(row, "class"), goldenStr(row, "message")
		var err error
		switch class {
		case "IngressNotConfigured":
			err = IngressNotConfigured(message)
		case "IngressUnreachable":
			err = IngressUnreachable(message)
		case "DispatchRejected":
			err = DispatchRejected(message)
		default:
			t.Fatalf("errors 段里有不认识的类 %s", class)
		}
		goldenOutcome(t, goldenChild(t, row, "result"), nil, err, "errors."+class)
	}
	return nil
}

// ─────────────────────────────────────────────────────────────
// explain：接入层错误应答里的说明文字
// ─────────────────────────────────────────────────────────────

func replayGoldenExplain(t *testing.T, rows []*py.OD) map[string]int {
	t.Helper()
	for _, row := range rows {
		what := "explain." + goldenStr(row, "case")
		text, err := explain(&reply{status: goldenInt(t, row, "status"), body: []byte(goldenStr(row, "body"))})
		var got any
		if err == nil {
			got = text
		}
		goldenOutcome(t, goldenChild(t, row, "result"), got, err, what)
	}
	return nil
}

// ─────────────────────────────────────────────────────────────
// settings：没配接入层时的文案 / 启动时的提醒
// ─────────────────────────────────────────────────────────────

func replayGoldenSettings(t *testing.T, rows []*py.OD) map[string]int {
	t.Helper()
	tables := map[string]string{"none": "", "gateway": "gateway:" + goldenTok, "ingress": "Ingress:" + goldenTok + "x"}
	for _, row := range rows {
		what := "settings." + goldenStr(row, "case")
		table, known := tables[goldenStr(row, "tokens")]
		if !known {
			t.Fatalf("%s：金样里的令牌表 %s 不认识", what, goldenStr(row, "tokens"))
		}
		// 回调用的那枚令牌在内核的服务令牌表里：按装配时的做法从表里取（package ci 的 NewServices）
		tokens, err := (&control.Settings{ServiceTokens: table}).ServiceTokenMap()
		if err != nil {
			t.Fatalf("%s：服务令牌表读不出来：%v", what, err)
		}
		cfg := &Config{IngressURL: goldenStr(row, "url"), IngressServiceName: "ingress", IngressToken: tokens["ingress"]}
		var notice any
		if text, has := StartupNotice(cfg); has {
			notice = text
		}
		got := py.NewOD("message", NotConfiguredMessage(cfg), "notice", notice)
		want := py.NewOD("message", goldenStr(row, "message"), "notice", goldenGet(row, "notice"))
		goldenSame(t, got, want, what)
	}
	return nil
}

// ─────────────────────────────────────────────────────────────
// client：三条出站调用
// ─────────────────────────────────────────────────────────────

// goldenSeen：Go 这边发出的一个请求（方法、解码后的路径、原始查询串、鉴权头、内容类型、正文原文）。
type goldenSeen struct {
	method, path, query, auth, ctype, body string
}

// goldenTransport：httpx.MockTransport 的对应物。broken 为 true 表示连不上（传输层失败）。
type goldenTransport struct {
	broken bool
	status int
	ctype  string
	body   string
	seen   *goldenSeen
}

func newGoldenTransport(t *testing.T, answer *py.OD) *goldenTransport {
	t.Helper()
	tr := &goldenTransport{broken: answer == nil}
	if answer != nil {
		tr.status = goldenInt(t, answer, "status")
		tr.ctype = goldenStr(answer, "content_type")
		tr.body = goldenStr(answer, "body")
	}
	return tr
}

func (g *goldenTransport) RoundTrip(req *http.Request) (*http.Response, error) {
	if g.broken {
		// 连不上：请求没有发出去，也不记请求
		return nil, errors.New("connection refused")
	}
	var raw []byte
	if req.Body != nil {
		raw, _ = io.ReadAll(req.Body)
	}
	g.seen = &goldenSeen{method: req.Method, path: req.URL.Path, query: req.URL.RawQuery,
		auth: req.Header.Get("Authorization"), ctype: req.Header.Get("Content-Type"), body: string(raw)}
	return &http.Response{StatusCode: g.status, Header: http.Header{"Content-Type": {g.ctype}},
		Body: io.NopCloser(strings.NewReader(g.body)), ContentLength: -1}, nil
}

func replayGoldenClient(t *testing.T, rows []*py.OD) map[string]int {
	t.Helper()
	outcomes := map[string]int{}
	for _, row := range rows {
		call, name := goldenStr(row, "call"), goldenStr(row, "case")
		what := "client." + call + "." + name
		params, _ := goldenFromTag(t, goldenChild(t, row, "params")).(*py.OD)
		answer, _ := goldenGet(row, "response").(*py.OD)
		transport := newGoldenTransport(t, answer)
		client, err := NewClient(goldenBase, goldenTok, transport)
		if err != nil {
			t.Fatalf("%s：NewClient: %v", what, err)
		}
		var got any
		switch call {
		case "fetch_workflows":
			listing, callErr := client.FetchWorkflows(context.Background(), goldenStr(params, "repo"),
				goldenOptStrp(params, "ref"), goldenOptStr(params, "provider"))
			err = callErr
			if err == nil {
				got = goldenTag(t, listingDict(listing))
			}
		case "dispatch":
			inputs, _ := goldenGet(params, "inputs").(*py.OD)
			result, callErr := client.Dispatch(context.Background(), DispatchCall{
				Repo: goldenStr(params, "repo"), Ref: goldenStr(params, "ref"), Workflow: goldenStr(params, "workflow"),
				Inputs: inputs, Actor: goldenStr(params, "actor"), DeliveryID: goldenStr(params, "delivery_id"),
				Provider: goldenOptStr(params, "provider"),
			})
			err = callErr
			if err == nil {
				got = goldenTag(t, result.Dict())
			}
		case "rerun":
			result, callErr := client.Rerun(context.Background(), goldenStr(params, "delivery_id"), RerunCall{
				Actor: goldenStr(params, "actor"), Workflow: goldenStr(params, "workflow"),
				RerunOf: goldenStr(params, "rerun_of"),
			})
			err = callErr
			if err == nil {
				got = goldenTag(t, result.Dict())
			}
		default:
			client.Close()
			t.Fatalf("%s：不认识的调用 %s", what, call)
		}
		client.Close()
		goldenCheckRequest(t, row, transport.seen, what)
		outcomes[goldenOutcome(t, goldenChild(t, row, "result"), got, err, what)]++
	}
	return outcomes
}

// listingDict：工作流列表的 JSON 形状（同 Python 的 dataclass → api_tag：head_sha / ref / items）。
func listingDict(listing *Listing) *py.OD {
	var ref any
	if listing.Ref != nil {
		ref = *listing.Ref
	}
	items := make([]any, 0, len(listing.Items))
	for _, file := range listing.Items {
		items = append(items, py.NewOD("path", file.Path, "content", file.Content))
	}
	return py.NewOD("head_sha", listing.HeadSHA, "ref", ref, "items", items)
}

// goldenCheckRequest：Go 这边发出的请求对照金样记下的那一个（查询串按解码后的参数对比较）。
func goldenCheckRequest(t *testing.T, row *py.OD, seen *goldenSeen, what string) {
	t.Helper()
	want, _ := goldenGet(row, "request").(*py.OD)
	if want == nil {
		if seen != nil {
			t.Errorf("%s：连不上的那一行，Go 这边记到了请求 %s %s", what, seen.method, seen.path)
		}
		return
	}
	if seen == nil {
		t.Errorf("%s：Go 这边没有发出请求", what)
		return
	}
	var ctype, wantCtype any
	if seen.ctype != "" {
		ctype = seen.ctype
	}
	if value := goldenGet(want, "content_type"); value != nil {
		wantCtype = value
	}
	got := py.NewOD("method", seen.method, "path", seen.path, "query", goldenQueryPairs(seen.query),
		"bearer", strings.HasPrefix(seen.auth, "Bearer "), "content_type", ctype, "body", seen.body)
	expected := py.NewOD("method", goldenStr(want, "method"), "path", goldenStr(want, "path"),
		"query", goldenQueryPairs(goldenStr(want, "query")), "bearer", goldenGet(want, "bearer"),
		"content_type", wantCtype, "body", goldenStr(want, "body"))
	goldenSame(t, got, expected, what+"（发出的请求）")
}

// goldenQueryPairs：查询串解码成排好序的「键=值」清单（编码写法——空格写成 + 还是 %20——不参与比较）。
func goldenQueryPairs(query string) []any {
	values, err := url.ParseQuery(query)
	if err != nil {
		return []any{query}
	}
	pairs := make([]string, 0, len(values))
	for key, items := range values {
		for _, item := range items {
			pairs = append(pairs, key+"="+item)
		}
	}
	sort.Strings(pairs)
	out := make([]any, len(pairs))
	for i, pair := range pairs {
		out[i] = pair
	}
	return out
}

// ─────────────────────────────────────────────────────────────
// resolve_inputs：调用方给的输入按声明整理
// ─────────────────────────────────────────────────────────────

func replayGoldenResolveInputs(t *testing.T, rows []*py.OD) map[string]int {
	t.Helper()
	for _, row := range rows {
		what := "resolve_inputs." + goldenStr(row, "case")
		given, _ := goldenFromTag(t, goldenChild(t, row, "given")).(*py.OD)
		out, err := ResolveInputs(goldenDeclared(t, goldenGet(row, "declared")), given)
		var got any
		if err == nil {
			got = goldenTag(t, out)
		}
		goldenOutcome(t, goldenChild(t, row, "result"), got, err, what)
	}
	return nil
}

// goldenDeclared：金样里的声明（to_dict() 的 JSON 形状）→ Go 的声明列表。
func goldenDeclared(t *testing.T, value any) []*runs.DispatchInput {
	t.Helper()
	list, ok := value.([]any)
	if !ok {
		t.Fatalf("金样里的 declared 不是数组：%v", value)
	}
	out := make([]*runs.DispatchInput, 0, len(list))
	for _, item := range list {
		d, ok := item.(*py.OD)
		if !ok {
			t.Fatalf("金样里的 declared 有一项不是对象：%v", item)
		}
		one := &runs.DispatchInput{Name: goldenStr(d, "name"), Type: goldenStr(d, "type")}
		one.Required, _ = goldenGet(d, "required").(bool)
		if text, ok := goldenGet(d, "description").(string); ok {
			one.Description = py.Strp(text)
		}
		one.Default = goldenDefaultValue(goldenGet(d, "default"))
		if options, ok := goldenGet(d, "options").([]any); ok {
			for _, option := range options {
				one.Options = append(one.Options, option.(string))
			}
		}
		out = append(out, one)
	}
	return out
}

// goldenDefaultValue：声明里的缺省值——整数还原成 YAML 值模型里的 *big.Int（同真实流程里 Go 读到的样子），其余原样。
func goldenDefaultValue(value any) any {
	if n, ok := value.(json.Number); ok && !py.IsFloatLiteral(n.String()) {
		if bigInt, valid := new(big.Int).SetString(n.String(), 10); valid {
			return bigInt
		}
	}
	return value
}

// ─────────────────────────────────────────────────────────────
// describe：工作流文件 → 列表接口的应答
// ─────────────────────────────────────────────────────────────

func replayGoldenDescribe(t *testing.T, rows []*py.OD) map[string]int {
	t.Helper()
	for _, row := range rows {
		what := "describe." + goldenStr(row, "case")
		body := goldenChild(t, row, "listing")
		listing := &Listing{HeadSHA: goldenStr(body, "head_sha")}
		if ref, ok := goldenGet(body, "ref").(string); ok {
			listing.Ref = &ref
		}
		for _, item := range goldenList(t, body, "items") {
			file := goldenAssertOD(t, item)
			listing.Items = append(listing.Items, WorkflowFile{Path: goldenStr(file, "path"),
				Content: goldenStr(file, "content")})
		}
		var requestedRef *string
		if ref, ok := goldenGet(row, "requested_ref").(string); ok {
			requestedRef = &ref
		}
		described, _, err := describe(listing, requestedRef)
		var got any
		if err == nil {
			got = goldenRelaxYAML(t, goldenTag(t, described))
		}
		want := py.NewOD()
		if tag, ok := goldenGet(row, "ok").(*py.OD); ok {
			want.Set("ok", goldenRelaxYAML(t, tag))
		} else {
			want.Set("ok", goldenGet(row, "ok"))
		}
		goldenOutcome(t, want, got, err, what)
	}
	return nil
}

// goldenRelaxYAML：标签树里非法 YAML 的报错（workflow 不是合法 YAML：…）只留前缀——后面的原文取决于解析器，两边不同。
func goldenRelaxYAML(t *testing.T, tag *py.OD) *py.OD {
	t.Helper()
	kind := goldenStr(tag, "kind")
	value, _ := tag.Get("value")
	switch kind {
	case "str":
		if text, ok := value.(string); ok && strings.HasPrefix(text, yamlErrorPrefix) {
			return py.NewOD("kind", "str", "value", yamlErrorPrefix)
		}
	case "list", "tuple":
		items := make([]any, 0)
		for _, item := range goldenList(t, tag, "value") {
			items = append(items, goldenRelaxYAML(t, goldenAssertOD(t, item)))
		}
		return py.NewOD("kind", kind, "value", items)
	case "dict":
		inner := py.NewOD()
		dict := goldenAssertOD(t, value)
		for _, key := range dict.Keys {
			inner.Set(key, goldenRelaxYAML(t, goldenAssertOD(t, dict.Vals[key])))
		}
		return py.NewOD("kind", "dict", "value", inner)
	}
	return tag
}

// ─────────────────────────────────────────────────────────────
// new_run_ref：接入层应答里这次建出来的 run 的引用
// ─────────────────────────────────────────────────────────────

func replayGoldenNewRunRef(t *testing.T, rows []*py.OD) map[string]int {
	t.Helper()
	for _, row := range rows {
		what := "new_run_ref." + goldenStr(row, "case")
		body, _ := goldenFromTag(t, goldenChild(t, row, "result_body")).(*py.OD)
		runRefs, _ := goldenGet(body, "runs").([]any)
		var workflow *string
		if name, ok := goldenFromTag(t, goldenChild(t, row, "workflow")).(string); ok {
			workflow = &name
		}
		ref, err := NewRunRef(&Result{Runs: runRefs}, goldenStr(row, "what"), workflow)
		var got any
		if err == nil {
			got = goldenTag(t, ref)
		}
		goldenOutcome(t, goldenChild(t, row, "result"), got, err, what)
	}
	return nil
}

// ─────────────────────────────────────────────────────────────
// text_of：值 → 运行时的字符串
// ─────────────────────────────────────────────────────────────

func replayGoldenTextOf(t *testing.T, rows []*py.OD) map[string]int {
	t.Helper()
	for i, row := range rows {
		what := "text_of." + strconv.Itoa(i)
		goldenSame(t, pyTextOf(goldenFromTag(t, goldenChild(t, row, "value"))), goldenStr(row, "text"), what)
	}
	return nil
}

// ─────────────────────────────────────────────────────────────
// 金样的装载与核对
// ─────────────────────────────────────────────────────────────

func goldenLoad(t *testing.T) *py.OD {
	t.Helper()
	data, err := os.ReadFile(goldenPath)
	if err != nil {
		if os.IsNotExist(err) {
			t.Skipf("金样没有随公开仓导出，跳过：%s", goldenPath)
		}
		t.Fatalf("读金样：%v", err)
	}
	value, err := py.DecodeJSONOrdered(data)
	if err != nil {
		t.Fatalf("金样不是合法 JSON：%v", err)
	}
	doc, ok := value.(*py.OD)
	if !ok {
		t.Fatal("金样顶层不是对象")
	}
	return doc
}

// goldenRecordedInDeployment：金样必须是正式的那一份——部署时用的 Python 3.12.x 在 Linux 上录的，不是本机预览版
// （Windows / Python 3.14，pydantic 的版本也不同）。只看金样自己的 meta。
func goldenRecordedInDeployment(t *testing.T, doc *py.OD) {
	t.Helper()
	meta := goldenChild(t, doc, "meta")
	if _, has := meta.Get("preview"); has {
		t.Fatal("这份金样是预览版（本机 Python 录的），不是正式的回归基线")
	}
	if got := goldenStr(meta, "python"); !strings.HasPrefix(got, "3.12.") {
		t.Fatalf("这份金样是在 Python %s 上录的，正式金样是在 3.12.x 上录的", got)
	}
	if platform := goldenStr(meta, "platform"); strings.HasPrefix(platform, "Windows") {
		t.Fatalf("这份金样是在 %s 上录的，正式金样是在 Linux 上录的", platform)
	}
}

func goldenChild(t *testing.T, od *py.OD, key string) *py.OD {
	t.Helper()
	value, has := od.Get(key)
	child, ok := value.(*py.OD)
	if !has || !ok || child == nil {
		t.Fatalf("金样里 %s 下面不是一个对象", key)
	}
	return child
}

func goldenRows(t *testing.T, doc *py.OD, key string) []*py.OD {
	t.Helper()
	list, ok := goldenGet(doc, key).([]any)
	if !ok {
		t.Fatalf("金样里没有 %s 这一段（或不是数组）", key)
	}
	rows := make([]*py.OD, 0, len(list))
	for i, item := range list {
		rows = append(rows, goldenItem(t, key, i, item))
	}
	return rows
}

func goldenItem(t *testing.T, key string, index int, item any) *py.OD {
	t.Helper()
	row, ok := item.(*py.OD)
	if !ok {
		t.Fatalf("金样里 %s[%d] 不是对象：%v", key, index, item)
	}
	return row
}

// goldenList：对象里键为 key 的数组（没有或不是数组时叫）。
func goldenList(t *testing.T, od *py.OD, key string) []any {
	t.Helper()
	list, ok := goldenGet(od, key).([]any)
	if !ok {
		t.Fatalf("金样里没有 %s 这个数组", key)
	}
	return list
}

func goldenAssertOD(t *testing.T, value any) *py.OD {
	t.Helper()
	od, ok := value.(*py.OD)
	if !ok {
		t.Fatalf("金样里这一项不是对象：%v", value)
	}
	return od
}

func goldenGet(od *py.OD, key string) any {
	value, _ := od.Get(key)
	return value
}

func goldenStr(od *py.OD, key string) string {
	text, _ := goldenGet(od, key).(string)
	return text
}

// goldenInt：金样里的整数（JSON 解出来是 json.Number）。
func goldenInt(t *testing.T, od *py.OD, key string) int {
	t.Helper()
	text, ok := goldenGet(od, key).(json.Number)
	if !ok {
		t.Fatalf("金样里 %s 不是整数：%v", key, goldenGet(od, key))
	}
	n, err := strconv.Atoi(text.String())
	if err != nil {
		t.Fatalf("金样里 %s 不是整数：%v", key, goldenGet(od, key))
	}
	return n
}

func goldenOptStrp(od *py.OD, key string) *string {
	value, _ := od.Get(key)
	text, ok := value.(string)
	if !ok {
		return nil
	}
	return &text
}

// goldenOptStr：金样的参数里一个可选的字符串（给了才有）：没有这个键就是空串。
func goldenOptStr(od *py.OD, key string) string {
	value, _ := od.Get(key)
	text, _ := value.(string)
	return text
}

// sortedKeys：map 的键按文字排好（结果分布要写成键序固定的字典）。
func sortedKeys(m map[string]int) []string {
	keys := make([]string, 0, len(m))
	for key := range m {
		keys = append(keys, key)
	}
	sort.Strings(keys)
	return keys
}

// ─────────────────────────────────────────────────────────────
// 带类型的值 ⇄ Go 值
// ─────────────────────────────────────────────────────────────

// goldenFromTag：金样里带类型的值 → Go 这边的值。整数是 json.Number（原文照留——Python 的整数没有位数上限）；
// list / tuple 都是 []any；dict 是 *py.OD（按键序）。
func goldenFromTag(t *testing.T, tag *py.OD) any {
	t.Helper()
	value, _ := tag.Get("value")
	switch kind := goldenStr(tag, "kind"); kind {
	case "none":
		return nil
	case "bool":
		return value
	case "int":
		return json.Number(value.(string))
	case "float":
		f, err := strconv.ParseFloat(value.(string), 64)
		if err != nil && !errors.Is(err, strconv.ErrRange) { // 1e400：Python 解析出来是 inf
			t.Fatalf("float %q 解析不了: %v", value, err)
		}
		return f
	case "str":
		return value.(string)
	case "str_wtf":
		var b bytes.Buffer
		for _, item := range value.([]any) {
			cp, err := strconv.Atoi(item.(json.Number).String())
			if err != nil {
				t.Fatalf("str_wtf 的码位不是整数：%v", item)
			}
			py.WriteRune(&b, rune(cp))
		}
		return b.String()
	case "list", "tuple":
		return goldenTagItems(t, value)
	case "dict":
		inner := py.NewOD()
		dict := goldenAssertOD(t, value)
		for _, key := range dict.Keys {
			inner.Set(key, goldenFromTag(t, goldenAssertOD(t, dict.Vals[key])))
		}
		return inner
	default:
		t.Fatalf("金样里没有这种值：%s", kind)
	}
	return nil
}

func goldenTagItems(t *testing.T, value any) []any {
	t.Helper()
	items := make([]any, 0)
	for _, item := range value.([]any) {
		items = append(items, goldenFromTag(t, goldenAssertOD(t, item)))
	}
	return items
}

// goldenTag：Go 这边的值 → 与金样 api_tag 同一种形状（比较时两边都写成紧凑 JSON 再逐字对）。
func goldenTag(t *testing.T, v any) *py.OD {
	t.Helper()
	if od, ok := v.(*py.OD); ok && od == nil {
		v = nil // 空指针就是 Python 的 None
	}
	switch x := v.(type) {
	case nil:
		return py.NewOD("kind", "none", "value", nil)
	case bool:
		return py.NewOD("kind", "bool", "value", x)
	case json.Number:
		lit := x.String()
		if !py.IsFloatLiteral(lit) {
			// Python 解析成 int：str() 是规范化后的十进制
			n, ok := new(big.Int).SetString(lit, 10)
			if !ok {
				t.Fatalf("%q 不是整数字面量", lit)
			}
			return py.NewOD("kind", "int", "value", n.String())
		}
		return py.NewOD("kind", "float", "value", goldenFloatText(py.ParseFloat(lit)))
	case float64:
		return py.NewOD("kind", "float", "value", goldenFloatText(x))
	case string:
		// 带孤立代理字符的字符串：整串按码位记（金样里的 str_wtf 标签）
		var lone bool
		var cps []any
		for _, r := range py.Runes(x) {
			if r >= 0xD800 && r <= 0xDFFF {
				lone = true
			}
			cps = append(cps, json.Number(strconv.Itoa(int(r))))
		}
		if lone {
			return py.NewOD("kind", "str_wtf", "value", cps)
		}
		return py.NewOD("kind", "str", "value", x)
	case []any:
		items := make([]any, 0, len(x))
		for _, item := range x {
			items = append(items, goldenTag(t, item))
		}
		return py.NewOD("kind", "list", "value", items)
	case *py.OD:
		out := py.NewOD()
		for _, key := range x.Keys {
			out.Set(key, goldenTag(t, x.Vals[key]))
		}
		return py.NewOD("kind", "dict", "value", out)
	}
	t.Fatalf("Go 的结果里没有这种类型：%T", v)
	return nil
}

// goldenFloatText：浮点在金样里的记法（api_float_text）——repr 的原文，nan / inf / -inf 写成 Python 的样子。
func goldenFloatText(f float64) string {
	if math.IsNaN(f) {
		return "nan"
	}
	if math.IsInf(f, 1) {
		return "inf"
	}
	if math.IsInf(f, -1) {
		return "-inf"
	}
	return py.FloatRepr(f)
}

// ─────────────────────────────────────────────────────────────
// 对结果
// ─────────────────────────────────────────────────────────────

// goldenOutcome：Go 这一次调用的结果对照金样里的 result：{ok: 标签} / {error: {code, http_status, message}} /
// {raised: {class, message}}。got 是按标签编码好的返回值（出错时给 nil）。返回这一行结果的大类（同金样里的 _api_outcome：
// ok / 错误码 / 异常类名）。
func goldenOutcome(t *testing.T, want *py.OD, got any, err error, what string) string {
	t.Helper()
	if e, ok := domain.AsError(err); ok {
		wanted, has := want.Get("error")
		if !has {
			t.Errorf("%s：Go 得到业务错误 %d %s（%q），金样是 %s", what, e.Status, e.Code, e.Message, goldenShort(t, want))
			return e.Code
		}
		built := py.NewOD("code", e.Code, "http_status", json.Number(strconv.Itoa(e.Status)), "message", e.Message)
		goldenSame(t, built, wanted, what+"（业务错误）")
		return e.Code
	}
	if err != nil {
		class := "GoError"
		var internal *py.InternalError
		if errors.As(err, &internal) {
			class = internal.Kind
		}
		raised, _ := want.Get("raised")
		raisedOD, ok := raised.(*py.OD)
		if !ok {
			t.Errorf("%s：Go 这边没接住一个异常（%s），金样是 %s", what, err, goldenShort(t, want))
			return class
		}
		if wanted := goldenStr(raisedOD, "class"); wanted != class {
			t.Errorf("%s（只比异常类名）：得到 %s，金样是 %s", what, class, wanted)
		}
		return class
	}
	ok, has := want.Get("ok")
	if !has {
		t.Errorf("%s：Go 这边正常返回，金样是 %s", what, goldenShort(t, want))
		return "ok"
	}
	goldenSame(t, got, ok, what)
	return "ok"
}

// goldenSame：两个值写成紧凑 JSON 后逐字相同（两边都是保持键序解码下来的，顺序也比到了）。
func goldenSame(t *testing.T, got, want any, what string) {
	t.Helper()
	gotText, err := py.Dumps(got)
	if err != nil {
		t.Fatalf("%s：Go 这边的结果写不成 JSON: %v", what, err)
	}
	wantText, err := py.Dumps(want)
	if err != nil {
		t.Fatalf("%s：金样写不成 JSON: %v", what, err)
	}
	if gotText != wantText {
		t.Errorf("%s：得到 %s，金样是 %s", what, clipGolden(gotText), clipGolden(wantText))
	}
}

func clipGolden(text string) string {
	if len(text) > 300 {
		return text[:300] + "…"
	}
	return text
}

func goldenShort(t *testing.T, v any) string {
	t.Helper()
	text, err := py.Dumps(v)
	if err != nil {
		return "?"
	}
	return clipGolden(text)
}
