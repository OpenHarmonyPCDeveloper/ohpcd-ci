package dispatch

// 手动触发入口的三段业务：列出工作流 / 触发 / 重新触发。
//
// 不碰数据库：仓库可见范围、run 的前置状态由路由层先用 repos / runs 的服务函数判完，这里只做参数整理、
// 调接入层（client.go）、把接入层的应答整理成接口的应答。
//
// 触发之前先对照工作流的声明把输入整理好（ResolveInputs）。接入层不做这一步——它把调用方给的 inputs 原样
// 放进合成事件、不补默认值，漏填的参数在运行时就不存在，写了没声明的参数名也没人拦。所以这里先按本次的 ref
// 向接入层取一次工作流文件（与列工作流接口是同一个调用），找到要触发的那个，对照声明检查输入并补上默认值，
// 再把「声明的全部参数、全部是字符串」交给接入层——与 GitHub 一致：手动触发的输入在运行时都是字符串。
//
// 接入层回了「成功」却一个 run 都没建出来时（created=0）不回成功——用户点了「运行工作流」却什么都没发生，
// 回 200 会让人以为已经触发。这种情况按 422 dispatch_rejected 报错，原因取接入层给的 runs[].reason。

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"math"
	"math/big"
	"sort"
	"strings"
	"sync"

	"github.com/OpenHarmonyPCDeveloper/ohpcd-ci/internal/control/runs"
	"github.com/OpenHarmonyPCDeveloper/ohpcd-kernel/control"
	"github.com/OpenHarmonyPCDeveloper/ohpcd-kernel/control/domain"
	"github.com/OpenHarmonyPCDeveloper/ohpcd-kernel/py"
	"github.com/OpenHarmonyPCDeveloper/ohpcd-kernel/pyre"
)

const (
	// MaxErrorChars：工作流文件读不了时写进列表应答的 error 的截断长度（字符数）。
	MaxErrorChars = 300
	// NotManual：这个工作流不能手动运行时的那一句。
	NotManual = "这个工作流不能手动运行"
	// ReplayBuiltNothing：重新触发时接入层没建出新的 run 的那一句。
	ReplayBuiltNothing = "重新触发没有建立新的运行"
)

// reNumber：数字参数的字符串写法——与 JSON 的数字同一个文法（不接受 NaN / Infinity、下划线、首尾空白）。
var reNumber = pyre.MustCompile(`[+-]?(?:\d+(?:\.\d*)?|\.\d+)(?:[eE][+-]?\d+)?`)

// Ingress：出站调用的三条——*Client 实现它，测试用桩替。
type Ingress interface {
	FetchWorkflows(ctx context.Context, repo string, ref *string, provider string) (*Listing, error)
	Dispatch(ctx context.Context, in DispatchCall) (*Result, error)
	Rerun(ctx context.Context, deliveryID string, in RerunCall) (*Result, error)
}

// Config：手动触发入口要用的配置——CI 的接入层地址（cifeature.Settings.IngressURL）与回调用的那枚服务令牌（内核读到的
// 服务令牌表里名字为 IngressServiceName 的那一枚；表里没有时为空串）。CI 的登记（package ci）装服务时装进来。
type Config struct {
	IngressURL         string
	IngressServiceName string
	IngressToken       string
}

// Service：手动触发入口的业务。Config 是上面那三项；出站客户端进程内只建一个（惰性创建，连接池不随请求重建）。
type Service struct {
	Config *Config
	// NewUUID：uuid.uuid4()——手动触发的幂等键；nil = 真的生成（测试里冻结）。
	NewUUID func() (string, error)

	// GetIngress：取出站客户端的那一步（Python 的 get_client；测试换成桩）；nil = 按配置惰性创建。
	GetIngress func() (Ingress, error)

	mu       sync.Mutex
	built    *Client // 按配置建的那一个
	injected Ingress // 测试注入的；非 nil 时不看配置
}

// NotConfiguredMessage：没配接入层的原因——地址为空，或服务令牌表里没有回调用的那枚令牌。
func NotConfiguredMessage(cfg *Config) string {
	if cfg.IngressURL == "" {
		return "控制面没有配置接入层（OHPCD_CONTROL_INGRESS_URL 为空），手动触发入口不可用"
	}
	return fmt.Sprintf("控制面的服务令牌表里没有名为 %s 的令牌（OHPCD_CONTROL_SERVICE_TOKENS），无法回调接入层，手动触发入口不可用",
		py.ReprStr(cfg.IngressServiceName))
}

// StartupNotice：启动时的配置告警（Python 的 startup_notice）：配了接入层地址，令牌表里却没有回调用的那枚令牌。
// ok 为 false = 没什么可说的。只告警，不拒绝启动。
func StartupNotice(cfg *Config) (string, bool) {
	if cfg.IngressURL == "" || cfg.IngressToken != "" {
		return "", false
	}
	return NotConfiguredMessage(cfg), true
}

// UseClient：换掉进程内的客户端（测试注入用）；nil = 恢复为按配置惰性创建。被换下的那个不在这里关，由调用方 Close。
func (s *Service) UseClient(client Ingress) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.injected = client
}

// Close：关掉进程内的客户端、释放连接池（应用关停时调）；之后再用会按配置重建。
func (s *Service) Close() {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.built != nil {
		s.built.Close()
		s.built = nil
	}
	s.injected = nil
}

// IngressConfigured：接入层可用与否（地址与令牌都齐）。
func (s *Service) IngressConfigured() bool {
	return s.Config.IngressURL != "" && s.Config.IngressToken != ""
}

// FetchWorkflows：ingress.get_client().fetch_workflows(repo, ref, provider)——run 编排取被调用的工作流文件
// （作业级 uses）时用。runs 依赖本包做触发前的前置判定，不能反过来 import，所以由装配层把这一步接过去。
// provider：这次构建的仓库登记的托管平台；空串 = 不给，由接入层推断。
func (s *Service) FetchWorkflows(ctx context.Context, repo string, ref *string, provider string) (*Listing, error) {
	client, err := s.ingress()
	if err != nil {
		return nil, err
	}
	return client.FetchWorkflows(ctx, repo, ref, provider)
}

// ingress：get_client——进程内复用的那一个客户端；没配接入层 → 503 ingress_not_configured。
// 测试注入的客户端优先（注入期间不看配置）；之后按配置惰性创建，建过一次一直是同一个。
func (s *Service) ingress() (Ingress, error) {
	if s.GetIngress != nil {
		return s.GetIngress()
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.injected != nil {
		return s.injected, nil
	}
	if s.built == nil {
		if !s.IngressConfigured() {
			return nil, IngressNotConfigured(NotConfiguredMessage(s.Config))
		}
		c, err := NewClient(s.Config.IngressURL, s.Config.IngressToken, nil)
		if err != nil {
			return nil, err
		}
		s.built = c
	}
	return s.built, nil
}

// newUUID：幂等键——每次都是新的 UUID（用户每点一次「运行工作流」就是一次新的构建）。
func (s *Service) newUUID() (string, error) {
	if s.NewUUID != nil {
		return s.NewUUID()
	}
	id, err := control.NewUUID4()
	if err != nil {
		return "", err
	}
	return id.String(), nil
}

// text：_text——非空字符串；其余是 (空串, false)。
func text(d *py.OD, key string) (string, bool) {
	v, _ := d.Get(key)
	s, ok := v.(string)
	return s, ok && s != ""
}

// nothingCreated：_nothing_created——「一个 run 都没建出来」的文案：接上接入层给的原因；它没给原因就只有那一句。
func nothingCreated(runs []any, what string) string {
	var reasons []string
	for _, ref := range runs {
		d := ref.(*py.OD)
		why, ok := text(d, "reason")
		if !ok {
			if alt, has := text(d, "error"); has {
				why, ok = alt, true
			}
		}
		if !ok {
			continue
		}
		if path, has := text(d, "workflow"); has {
			reasons = append(reasons, path+"："+why)
		} else {
			reasons = append(reasons, why)
		}
	}
	if len(reasons) > 0 {
		return what + "（" + strings.Join(reasons, "；") + "）"
	}
	return what
}

// NewRunRef：new_run_ref——接入层应答里这次建出来的 run 的引用；一个都没有 → 422 dispatch_rejected。
//
// 给了 workflow 就挑它对应的那一项（重新触发只再触发这一个工作流）；应答里没有它的引用时退到第一个带 run_id 的。
func NewRunRef(result *Result, what string, workflow *string) (*py.OD, error) {
	var built []*py.OD
	for _, ref := range result.Runs {
		if d, ok := ref.(*py.OD); ok {
			if id, has := text(d, "run_id"); has && id != "" {
				built = append(built, d)
			}
		}
	}
	if len(built) == 0 {
		return nil, DispatchRejected(nothingCreated(result.Runs, what))
	}
	for _, ref := range built {
		if workflow == nil {
			break
		}
		if w, _ := ref.Get("workflow"); w == any(*workflow) {
			return ref, nil
		}
	}
	return built[0], nil
}

// ─────────────────────────────────────────────────────────────
// 工作流文件 → 列表接口的应答
// ─────────────────────────────────────────────────────────────

// workflowItem：列表里的一项（接口应答里的一项，外加解析出来的声明——触发时要对照它整理输入）。
type workflowItem struct {
	path    string
	name    *string
	manual  bool
	inputs  []*runs.DispatchInput
	errText *string // 读不了的原因；nil = 没有错误
}

// dict：{workflow_path, workflow_name, manual, inputs, error}，键序固定。
func (it *workflowItem) dict() *py.OD {
	inputs := make([]any, 0, len(it.inputs))
	for _, one := range it.inputs {
		inputs = append(inputs, one.ToDict())
	}
	var name, errText any
	if it.name != nil {
		name = *it.name
	}
	if it.errText != nil {
		errText = *it.errText
	}
	return py.NewOD("workflow_path", it.path, "workflow_name", name, "manual", it.manual, "inputs", inputs, "error", errText)
}

// describe：describe——接入层给的工作流文件 → 列表接口的应答 {ref, head_sha, items} 与解析出来的各项。
//
// 每个文件用控制面自己的解析器读。读不了的（不是合法 YAML、on: 写坏了、输入声明不合法……）不拖垮整个列表：
// 照样占一项，manual=false 并在 error 里写明原因——这样的文件即使强制触发，run 也跑不对，所以不给用户一个
// 填完必报错的表单。
func describe(listing *Listing, requestedRef *string) (*py.OD, []*workflowItem, error) {
	items := make([]*workflowItem, 0, len(listing.Items))
	for _, entry := range listing.Items {
		it := &workflowItem{path: entry.Path}
		var err error
		var why string
		if problem := utf8EncodeProblem(entry.Content); problem != "" {
			// Python 那边 parse_workflow 量文件大小时要先 encode("utf-8")：孤立代理字符在这一步就报 ValueError
			why = problem
		} else if doc, parseErr := runs.ParseWorkflow(entry.Content); parseErr != nil {
			if why, err = caughtError(parseErr); err != nil {
				return nil, nil, err
			}
		} else {
			manual, declared, dispatchErr := runs.ManualDispatch(doc)
			if dispatchErr != nil {
				if why, err = caughtError(dispatchErr); err != nil {
					return nil, nil, err
				}
			} else {
				it.manual, it.inputs = manual, declared
				if name, ok := doc.Get("name").(string); ok && name != "" {
					it.name = &name
				}
			}
		}
		if why != "" {
			it.errText = py.Strp(py.Trunc(why, MaxErrorChars))
		}
		items = append(items, it)
	}
	// 给了 ref 就原样回；没给时回接入层解析出来的（托管平台的默认分支），接入层没说就是 null
	var ref any
	if requestedRef != nil {
		ref = *requestedRef
	} else if listing.Ref != nil && *listing.Ref != "" {
		ref = *listing.Ref
	}
	list := make([]any, 0, len(items))
	for _, it := range items {
		list = append(list, it.dict())
	}
	return py.NewOD("ref", ref, "head_sha", listing.HeadSHA, "items", list), items, nil
}

// caughtError：Python 那边 `except (ValueError, RecursionError) as exc: item["error"] = str(exc)[:300]`——
// WorkflowError 是 ValueError 的子类；别的异常（TypeError 这类）没人接，原样往外传（返回的 err 非空 → 500）。
func caughtError(err error) (string, error) {
	var we *runs.WorkflowError
	if errors.As(err, &we) {
		return we.Msg, nil
	}
	var ie *py.InternalError
	if errors.As(err, &ie) && ie.Kind == "RecursionError" {
		return ie.Msg, nil
	}
	return "", err
}

// utf8EncodeProblem：文本编不成 UTF-8（含孤立代理字符）时 Python 的 UnicodeEncodeError 文案；编得成返回空串。
func utf8EncodeProblem(text string) string {
	if py.EncodeUTF8(text) == nil {
		return ""
	}
	for i, r := range py.Runes(text) {
		if r >= 0xD800 && r <= 0xDFFF {
			return fmt.Sprintf("'utf-8' codec can't encode character '\\u%04x' in position %d: surrogates not allowed", r, i)
		}
	}
	return "'utf-8' codec can't encode character: surrogates not allowed"
}

// ListWorkflows：list_workflows——该仓库在 ref 上的工作流与它们的手动触发声明（ref 为 nil = 托管平台的默认分支）。
//
// provider：仓库登记的托管平台（调用方从仓库登记信息里取），原样交给接入层；空串 = 不给，由接入层按账本推断。
func (s *Service) ListWorkflows(ctx context.Context, repo string, ref *string, provider string) (*py.OD, error) {
	ingress, err := s.ingress()
	if err != nil {
		return nil, err
	}
	listing, err := ingress.FetchWorkflows(ctx, repo, ref, provider)
	if err != nil {
		return nil, err
	}
	out, _, err := describe(listing, ref)
	return out, err
}

// ─────────────────────────────────────────────────────────────
// 输入：对照声明校验、补默认值
// ─────────────────────────────────────────────────────────────

// ResolveInputs：resolve_inputs——对照工作流的声明整理调用方给的输入 → 发给接入层的 inputs（按声明的顺序的有序字典）。
//
// 结果里声明的每个参数都在，值全是字符串（或 nil），与 GitHub 的运行时一致：
//   - 调用方给了值：按声明的类型检查（见 asDeclared），通过后写成字符串；
//   - 没给或给了 null：取声明里的 default（解析器已保证它与类型相符）；
//   - 既没给也没有默认值：必填 → 422 validation_error，非必填 → nil。
//
// 调用方写了声明里没有的参数名 → 422 validation_error；工作流没有声明任何输入时，写了任何参数都算。
// 问题一次报全：没声明的参数名按字母序排在一起，其余按声明的顺序。
func ResolveInputs(declared []*runs.DispatchInput, given *py.OD) (*py.OD, error) {
	names := make(map[string]bool, len(declared))
	for _, one := range declared {
		names[one.Name] = true
	}
	var unknown []string
	if given != nil {
		for _, key := range given.Keys {
			if !names[key] {
				unknown = append(unknown, key)
			}
		}
	}
	sort.Strings(unknown)
	if len(unknown) > 0 {
		return nil, domain.Validation("inputs 里有工作流没有声明的参数：" + strings.Join(unknown, "、"))
	}
	out := py.NewOD()
	var problems []string
	for _, one := range declared {
		var value any
		if given != nil {
			value, _ = given.Get(one.Name)
		}
		if value == nil {
			value = one.Default
		}
		if value == nil {
			if one.Required {
				problems = append(problems, "缺少必填的输入参数："+one.Name)
			} else {
				out.Set(one.Name, nil)
			}
			continue
		}
		if text, ok := asDeclared(one, value); ok {
			out.Set(one.Name, text)
		} else {
			problems = append(problems, mismatch(one))
		}
	}
	if len(problems) > 0 {
		return nil, domain.Validation(strings.Join(problems, "；"))
	}
	return out, nil
}

// pyTextOf：_text_of——值 → 运行时的字符串：布尔写成 true / false，其余按 Python 的 str()。
func pyTextOf(value any) string {
	if b, ok := value.(bool); ok {
		if b {
			return "true"
		}
		return "false"
	}
	return pyNumberText(value)
}

// pyNumberText：str(value)——只可能是字符串 / 整数 / 浮点（请求体模型已经挡掉别的类型）：整数按整数写（位数不限），
// 浮点字面量按 Python 的 float 写（1e2 是 100.0）。整数有两种来历：请求体里的（json.Number）与工作流声明里的
// 缺省值（YAML 读出来的 *big.Int）。
func pyNumberText(value any) string {
	switch x := value.(type) {
	case *big.Int:
		return x.String()
	case float64:
		return py.FloatRepr(x)
	case json.Number:
		if !py.IsFloatLiteral(x.String()) {
			if bigInt, valid := new(big.Int).SetString(x.String(), 10); valid {
				return bigInt.String()
			}
		}
		return py.FloatRepr(py.ParseFloat(x.String()))
	}
	return py.Str(value)
}

// asDeclared：_as_declared——值按声明的类型整理成运行时的字符串；不是这种类型收得了的值 → false。
func asDeclared(one *runs.DispatchInput, value any) (string, bool) {
	switch one.Type {
	case "boolean":
		if b, ok := value.(bool); ok {
			return pyTextOf(b), true
		}
		if s, ok := value.(string); ok {
			if low := py.Lower(py.Strip(s)); low == "true" || low == "false" {
				return low, true
			}
		}
		return "", false
	case "number":
		switch x := value.(type) {
		case bool: // 布尔不是数字（Python 里它是 int 的子类，先挡掉）
			return "", false
		case *big.Int:
			return x.String(), true
		case json.Number:
			if !py.IsFloatLiteral(x.String()) {
				return pyNumberText(x), true
			}
			f := py.ParseFloat(x.String())
			if math.IsNaN(f) || math.IsInf(f, 0) {
				return "", false
			}
			return py.FloatRepr(f), true
		case float64:
			if math.IsNaN(x) || math.IsInf(x, 0) {
				return "", false
			}
			return py.FloatRepr(x), true
		case string:
			if reNumber.FullMatch(py.Strip(x)) {
				return py.Strip(x), true
			}
		}
		return "", false
	}
	// string / environment / choice：字符串原样，布尔与数字按 GitHub 的写法转成字符串
	text := pyTextOf(value)
	if one.Type == "choice" && one.Options != nil && !containsString(one.Options, text) {
		return "", false
	}
	return text, true
}

// mismatch：_mismatch——值与声明的类型不符时的问题说明。
func mismatch(one *runs.DispatchInput) string {
	switch one.Type {
	case "boolean":
		return "输入参数 " + one.Name + " 必须是布尔值（true / false）"
	case "number":
		return "输入参数 " + one.Name + " 必须是数字"
	case "choice":
		return "输入参数 " + one.Name + " 必须是以下之一：" + strings.Join(one.Options, "、")
	}
	return "输入参数 " + one.Name + " 必须是字符串"
}

func containsString(list []string, s string) bool {
	for _, item := range list {
		if item == s {
			return true
		}
	}
	return false
}

// ─────────────────────────────────────────────────────────────
// 触发 / 重新运行
// ─────────────────────────────────────────────────────────────

// triggerable：_triggerable——要触发的工作流所声明的输入。这个 ref 上没有它、它不能手动触发、声明读不了 → 422。
func triggerable(items []*workflowItem, workflowPath, ref string) ([]*runs.DispatchInput, error) {
	for _, it := range items {
		if it.path != workflowPath {
			continue
		}
		if it.errText != nil {
			return nil, DispatchRejected(NotManual + "（" + *it.errText + "）")
		}
		if !it.manual {
			return nil, DispatchRejected(NotManual)
		}
		return it.inputs, nil
	}
	return nil, DispatchRejected(ref + " 上没有这个工作流：" + workflowPath)
}

// TriggerInput：trigger 的关键字参数。
type TriggerInput struct {
	Repo         string
	Ref          string
	WorkflowPath string
	Inputs       *py.OD // 请求体里校验过的 inputs；nil 即没给
	Actor        string
	Provider     string // 仓库登记的托管平台；空串 = 不给。取文件与触发都按它走
}

// Trigger：trigger——手动触发一个工作流 → {delivery_id, head_sha, created, runs}。
//
// 先取该 ref 上的工作流文件、找到要触发的那个，对照声明整理输入（ResolveInputs），再交给接入层。幂等键每次
// 都是新的 UUID：用户每点一次「运行工作流」就是一次新的构建。触发人写调用方给的 actor（门户用户名，或
// service:<名>）。接入层回了成功却一个 run 都没建出来 → 422 dispatch_rejected。
func (s *Service) Trigger(ctx context.Context, in TriggerInput) (*Result, error) {
	ingress, err := s.ingress()
	if err != nil {
		return nil, err
	}
	listing, err := ingress.FetchWorkflows(ctx, in.Repo, &in.Ref, in.Provider)
	if err != nil {
		var e *domain.Error
		if errors.As(err, &e) && e.Code == domain.CodeNotFound {
			// ref 在托管平台上不存在：对这次触发来说是「被拒绝」。这个接口的 404 留给「仓库不可见」
			return nil, DispatchRejected("手动触发被拒绝：" + e.Message)
		}
		return nil, err
	}
	_, items, err := describe(listing, &in.Ref)
	if err != nil {
		return nil, err
	}
	declared, err := triggerable(items, in.WorkflowPath, in.Ref)
	if err != nil {
		return nil, err
	}
	inputs, err := ResolveInputs(declared, in.Inputs)
	if err != nil {
		return nil, err
	}
	deliveryID, err := s.newUUID()
	if err != nil {
		return nil, err
	}
	result, err := ingress.Dispatch(ctx, DispatchCall{
		Repo: in.Repo, Ref: in.Ref, Workflow: in.WorkflowPath, Inputs: inputs, Actor: in.Actor, DeliveryID: deliveryID,
		Provider: in.Provider,
	})
	if err != nil {
		return nil, err
	}
	if _, err := NewRunRef(result, NotManual, nil); err != nil {
		return nil, err
	}
	return result, nil
}

// ReplayInput：replay 的关键字参数。
type ReplayInput struct {
	DeliveryID string
	Actor      string
	Workflow   string
	RerunOf    string
}

// Replay：replay——让接入层把一条投递里的某个工作流重新跑一遍（建出新的 run）。
//
// 应答 `{delivery_id, head_sha, created, runs}`。actor 是发起重新触发的人、rerun_of 是被重新触发的 run：
// 接入层把它们放进新 run 的事件。新 run 的 actor 仍是当初触发构建的那个人（运行沿用 actor 的权限，同 GitHub），
// 发起人记在新 run 的 triggering_actor 上。
func (s *Service) Replay(ctx context.Context, in ReplayInput) (*Result, error) {
	ingress, err := s.ingress()
	if err != nil {
		return nil, err
	}
	result, err := ingress.Rerun(ctx, in.DeliveryID, RerunCall{Actor: in.Actor, Workflow: in.Workflow, RerunOf: in.RerunOf})
	if err != nil {
		return nil, err
	}
	if _, err := NewRunRef(result, ReplayBuiltNothing, nil); err != nil {
		return nil, err
	}
	return result, nil
}
