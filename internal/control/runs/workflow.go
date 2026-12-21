package runs

// workflow 的解析、校验与编译。输入是 PyYAML 读出来的对象
// （值模型，见 value.go），输出是编译后的 Workflow——触发条件、矩阵展开后的作业、依赖关系，
// 以及每个作业变成的 ci.actions 任务载荷。有意不支持的写法一律 WorkflowError：
// run 以 startup_failure 结案并写明原因，不静默跳过、也不猜一个近似行为。
//
// 作业的 container / services / environment 在这里只认写法、原样下发（PROTOCOL §3.13，workflow_container.go）：
// 容器要写镜像名，环境要写名字。工位上有没有容器运行时、环境名与部署地址求出来是什么，由 Runner 在开工前
// 判定并写进结果文件。
//
// 作业级 uses（调用另一个工作流，复用工作流）在编译时展开成普通作业：被调用的工作流文件经接入层取来
// （CompileWorkflowWith 的 loader），它的作业挂到调用方作业名下，编译、调度、认领都照旧
// （workflow_uses.go / workflow_caller.go / workflow_link.go，运行期求值在 workflow_reuse.go）。
// 不支持嵌套超过 9 层、一个文件调用超过 50 个不同的工作流、循环调用；secrets 的映射值只能是一个密钥本身
// 或不带密钥的值（密钥与别的文字拼在一起的写法取不出来）。
//
// 本文件是编译主干；矩阵展开与依赖图在 workflow_matrix.go / workflow_dag.go；触发判定与任务载荷在
// workflow_event.go。

import (
	"errors"
	"fmt"
	"math/big"
	"slices"
	"sort"
	"strings"

	"github.com/OpenHarmonyPCDeveloper/ohpcd-kernel/control/domain"
	"github.com/OpenHarmonyPCDeveloper/ohpcd-kernel/py"
	"github.com/OpenHarmonyPCDeveloper/ohpcd-kernel/pyre"
)

// EventNames：支持的触发事件。
var EventNames = keySet("push", "pull_request", "workflow_dispatch", "schedule")

var (
	PullRequestDefaultTypes = []string{"opened", "synchronize", "reopened"}
	JobConclusion           = []string{"success", "failure", "cancelled", "timed_out", "skipped"}
	RunConclusion           = []string{"success", "failure", "cancelled", "timed_out", "skipped", "startup_failure"}
)

var (
	topLevelKeys = keySet("name", "run-name", "on", "jobs", "env", "defaults", "permissions", "concurrency")
	jobKeys      = keySet(
		"name", "needs", "runs-on", "if", "steps", "timeout-minutes", "continue-on-error",
		"env", "defaults", "strategy", "outputs", "permissions",
		"container", "services", "environment",
	)
	stepKeys = keySet(
		"name", "id", "if", "uses", "run", "shell", "with", "env", "working-directory",
		"continue-on-error", "timeout-minutes",
	)
	strategyKeys   = keySet("matrix", "fail-fast", "max-parallel")
	runDefaultKeys = keySet("shell", "working-directory")
	// 矩阵取值不往这些键里换：strategy 是矩阵定义本身；name 的显示名由 expandMatrix 逐个组合算；
	// if 是 GitHub「上下文可用性」表里唯一不给 matrix 的作业级键
	notExpanded = keySet("strategy", "name", "if")

	jobUnsupported = map[string]string{
		"concurrency": "并发组；这一版只支持写在工作流级",
	}
)

// 工作流级 concurrency 的写法与可用范围（GitHub Docs → workflow syntax → concurrency）。
var (
	concurrencyKeys = keySet("group", "cancel-in-progress", "queue")
	// concurrencyQueueModes：CONCURRENCY_QUEUE_MODES——排队方式的两种写法。
	concurrencyQueueModes = []string{"single", "max"}
	// concurrencyRoots：CONCURRENCY_ROOTS——组名 / cancel-in-progress 的表达式只能用这三个上下文。
	concurrencyRoots = keySet("github", "inputs", "vars")
	// environmentRoots：ENVIRONMENT_ROOTS——jobs.<id>.environment 能用的上下文（GitHub「Contexts」可用范围表：
	// github / needs / strategy / matrix / vars / inputs）
	environmentRoots = keySet("github", "needs", "strategy", "matrix", "vars", "inputs")
)

const (
	// MaxConcurrencyGroupChars：MAX_CONCURRENCY_GROUP_CHARS——求值之后的组名长度上限。
	MaxConcurrencyGroupChars = 256
	// MaxConcurrencyQueue：MAX_CONCURRENCY_QUEUE——queue: max 时组里最多排多少个等待中的运行；满了以后
	// 新来的被取消。
	MaxConcurrencyQueue = 100
)

var (
	reJobKey = pyre.MustCompile(`[A-Za-z_][A-Za-z0-9_\-]*`)
	reStepID = pyre.MustCompile(`[A-Za-z_][A-Za-z0-9_\-]*`)
	reEnvKey = pyre.MustCompile(`[A-Za-z_][A-Za-z0-9_]*`)
	reDrive  = pyre.MustCompile(`[A-Za-z]:`)
	reSHA    = pyre.MustCompile(`[0-9a-fA-F]{7,64}`)
)

// GitHub 托管机型的标签：我们给不了 Ubuntu / macOS / Windows 虚拟机，只保留操作系统语义
var (
	hostedOS = []struct{ prefix, kind string }{{"ubuntu", "linux"}, {"windows", "windows"}, {"macos", "macos"}}
	plainOS  = map[string]string{"linux": "linux", "macos": "macos", "windows": "windows"}
)

// ─────────────────────────────────────────────────────────────
// 小工具（Python 的字典取值、集合差这类写法在值模型上的等价物）
// ─────────────────────────────────────────────────────────────

func keySet(keys ...string) map[string]bool {
	m := make(map[string]bool, len(keys))
	for _, k := range keys {
		m[k] = true
	}
	return m
}

// newDict：键值交替着给（键都是字面量字符串，不会不可哈希）。
func newDict(kv ...any) *Dict {
	d := NewDict()
	for i := 0; i+1 < len(kv); i += 2 {
		_ = d.Set(kv[i], kv[i+1])
	}
	return d
}

func strsToAny(ss []string) []any {
	out := make([]any, 0, len(ss))
	for _, s := range ss {
		out = append(out, s)
	}
	return out
}

// dGet：dict.get(key)——没有就是 None。
func dGet(d *Dict, key string) any {
	if i, ok := d.Find(key); ok {
		return d.vals[i]
	}
	return nil
}

// dGetDefault：dict.get(key, default)。
func dGetDefault(d *Dict, key string, def any) any {
	if i, ok := d.Find(key); ok {
		return d.vals[i]
	}
	return def
}

// dHas：`key in d`。
func dHas(d *Dict, key string) bool {
	_, ok := d.Find(key)
	return ok
}

func isStr(v any) bool {
	_, ok := v.(string)
	return ok
}

func isDict(v any) bool {
	_, ok := v.(*Dict)
	return ok
}

// orEmpty：`x or {}`——假值换成空字典，真值原样（是不是映射由调用处随后校验）。
func orEmpty(v any) any {
	if !pyTruth(v) {
		return NewDict()
	}
	return v
}

// unknownKeys：set(d) - allowed，按插入序。只有字符串键可能与白名单里的键相等。
func unknownKeys(d *Dict, allowed map[string]bool) []any {
	var out []any
	for _, k := range d.keys {
		if s, ok := k.(string); ok && allowed[s] {
			continue
		}
		out = append(out, k)
	}
	return out
}

// joinSortedStr：', '.join(sorted(map(str, items)))。
func joinSortedStr(items []any) string {
	strs := make([]string, 0, len(items))
	for _, k := range items {
		strs = append(strs, pyStr(k))
	}
	sort.Strings(strs)
	return strings.Join(strs, ", ")
}

// pyInt：Python 的 int(x)。整数原样；布尔是 1 / 0；浮点向零截断（NaN 是 ValueError、inf 是 OverflowError）；
// 字符串按 int(str)；其余（None……）是 TypeError。
func pyInt(v any) (*big.Int, error) {
	switch x := v.(type) {
	case *big.Int:
		return x, nil
	case bool:
		if x {
			return big.NewInt(1), nil
		}
		return big.NewInt(0), nil
	case float64:
		switch {
		case x != x:
			return nil, valueErr("cannot convert float NaN to integer")
		case x > maxFiniteFloat || x < -maxFiniteFloat:
			return nil, raised("OverflowError", "cannot convert float infinity to integer")
		}
		n, _ := new(big.Float).SetFloat64(x).Int(nil)
		return n, nil
	case string:
		n, err := py.IntBigFromString(x)
		if err != nil {
			return nil, asRaised(err)
		}
		return n, nil
	}
	return nil, typeErr("int() argument must be a string, a bytes-like object or a real number, not '%s'", pyTypeName(v))
}

const maxFiniteFloat = 1.7976931348623157e308

// pyDictCopy：dict(x)——只有映射能这样构造，别的类型是 TypeError。
func pyDictCopy(v any) (*Dict, error) {
	d, ok := v.(*Dict)
	if !ok {
		return nil, typeErr("'%s' object is not a mapping", pyTypeName(v))
	}
	return d.Copy(), nil
}

// ─────────────────────────────────────────────────────────────
// 结果类型
// ─────────────────────────────────────────────────────────────

// Job：编译后的一个作业（矩阵作业展开后的每一个组合各是一个 Job）。
type Job struct {
	Key             string
	Name            string
	Needs           []string
	Capabilities    []string
	Env             *Dict // str → str
	Defaults        *Dict
	TimeoutSec      *big.Int
	ContinueOnError bool
	Steps           []*Dict
	Condition       any
	Outputs         *Dict
	Matrix          *Dict
	// strategy 上下文（PROTOCOL §3.13）：矩阵作业的 fail-fast / job-index / job-total（写了 max-parallel 才有）；
	// 没有 strategy 就是空字典
	Strategy *Dict
	// 作业容器 / 服务容器 / 环境（PROTOCOL §3.13）：没写就是 nil / 空。写法在这里认，值在 Runner 上求；
	// 三样都是「原样下发」的规范化对象（container 只有镜像名时也写成 {image}）
	Container   *Dict
	Services    *Dict // 服务名 → 规范化对象
	Environment *Dict
	// Reuse：复用块——这个作业是由某个「作业级 uses」的调用方作业展开出来的（见 workflow_uses.go）；普通作业是 nil
	Reuse *Dict
	// Calls：这个作业依赖的调用方作业：{调用方作业键: {"jobs": [它展开出来的叶子作业的键],
	// "outputs": {名字: {jobs, name}}}}。只在依赖了调用方作业的作业上有
	Calls *Dict
	// Group：`runs-on.group`——把作业派给哪个工位组（组名）；没写就是空串。
	// 这里只认写法；这个组用不用得上这个仓库，由建 run 的时候核对（Service.advance）
	Group string
}

// ToDict：to_dict()。
func (j *Job) ToDict() *Dict {
	steps := make([]any, 0, len(j.Steps))
	for _, s := range j.Steps {
		steps = append(steps, s.Copy())
	}
	out := newDict(
		"key", j.Key,
		"name", j.Name,
		"needs", &List{Items: strsToAny(j.Needs)},
		"capabilities", &List{Items: strsToAny(j.Capabilities)},
		"env", j.Env.Copy(),
		"defaults", j.Defaults.Copy(),
		"timeout_sec", j.TimeoutSec,
		"continue_on_error", j.ContinueOnError,
		"steps", &List{Items: steps},
		"condition", j.Condition,
		"outputs", j.Outputs.Copy(),
		"matrix", j.Matrix.Copy(),
		"strategy", j.Strategy.Copy(),
	)
	// 这三样写了才存：这次改动之前存下的作业规格里没有它们，存下来的形状保持不变
	if j.Container != nil {
		_ = out.Set("container", j.Container.Copy())
	}
	if j.Services != nil && j.Services.Len() > 0 {
		services := NewDict()
		for i, k := range j.Services.keys {
			_ = services.Set(k, j.Services.vals[i].(*Dict).Copy())
		}
		_ = out.Set("services", services)
	}
	if j.Environment != nil {
		_ = out.Set("environment", j.Environment.Copy())
	}
	if j.Reuse != nil {
		_ = out.Set("reuse", jsonDeepCopyOr(j.Reuse, j.Reuse.Copy()))
	}
	if j.Calls != nil {
		_ = out.Set("calls", jsonDeepCopyOr(j.Calls, j.Calls.Copy()))
	}
	if j.Group != "" {
		_ = out.Set("group", j.Group)
	}
	return out
}

// jsonDeepCopyOr：json.loads(json.dumps(v))——深拷贝一份（元组变列表，整数一律是 Python 的 int）。值模型里
// 存不下的东西（日期之类）序列化不了时退回浅拷贝：随后把作业规格写库的那一步会报同样的错。
func jsonDeepCopyOr(v any, fallback any) any {
	copied, err := jsonDeepCopy(v)
	if err != nil {
		return fallback
	}
	return copied
}

// jsonDeepCopy：json.loads(json.dumps(v))。
func jsonDeepCopy(v any) (any, error) {
	text, err := DumpsJSON(v)
	if err != nil {
		return nil, err
	}
	decoded, err := py.DecodeJSONOrdered([]byte(text))
	if err != nil {
		return nil, err
	}
	return FromJSON(decoded), nil
}

// item：d["key"]——没有就是 KeyError。
func dictItem(d *Dict, key string) (any, error) {
	if i, ok := d.Find(key); ok {
		return d.vals[i], nil
	}
	return nil, raised("KeyError", "%s", py.ReprStr(key))
}

// strTuple：tuple(d[key]) 里每一项都应当是字符串（存下来的规格都是 to_dict 写的）。
func strTuple(items []any) ([]string, error) {
	out := make([]string, 0, len(items))
	for _, x := range items {
		s, ok := x.(string)
		if !ok {
			return nil, typeErr("作业规格里的 needs / capabilities 必须是字符串，得到 '%s'", pyTypeName(x))
		}
		out = append(out, s)
	}
	return out, nil
}

// JobFromDict：Job.from_dict(d)——从存下来的作业规格还原。各项按那边的参数求值顺序取。
func JobFromDict(d *Dict) (*Job, error) {
	keyV, err := dictItem(d, "key")
	if err != nil {
		return nil, err
	}
	nameV, err := dictItem(d, "name")
	if err != nil {
		return nil, err
	}
	needsV, err := dictItem(d, "needs")
	if err != nil {
		return nil, err
	}
	needsItems, err := pyIter(needsV)
	if err != nil {
		return nil, err
	}
	capsV, err := dictItem(d, "capabilities")
	if err != nil {
		return nil, err
	}
	capsItems, err := pyIter(capsV)
	if err != nil {
		return nil, err
	}
	envV, err := dictItem(d, "env")
	if err != nil {
		return nil, err
	}
	env, err := pyDictCopy(envV)
	if err != nil {
		return nil, err
	}
	defaultsV, err := dictItem(d, "defaults")
	if err != nil {
		return nil, err
	}
	defaults, err := pyDictCopy(defaultsV)
	if err != nil {
		return nil, err
	}
	timeoutV, err := dictItem(d, "timeout_sec")
	if err != nil {
		return nil, err
	}
	timeout, err := pyInt(timeoutV)
	if err != nil {
		return nil, err
	}
	coeV, err := dictItem(d, "continue_on_error")
	if err != nil {
		return nil, err
	}
	stepsV, err := dictItem(d, "steps")
	if err != nil {
		return nil, err
	}
	stepItems, err := pyIter(stepsV)
	if err != nil {
		return nil, err
	}
	var steps []*Dict
	for _, s := range stepItems {
		sd, err := pyDictCopy(s)
		if err != nil {
			return nil, err
		}
		steps = append(steps, sd)
	}
	outputs, err := pyDictCopy(orEmpty(dGet(d, "outputs")))
	if err != nil {
		return nil, err
	}
	matrix, err := pyDictCopy(orEmpty(dGet(d, "matrix")))
	if err != nil {
		return nil, err
	}
	strategy, err := pyDictCopy(orEmpty(dGet(d, "strategy")))
	if err != nil {
		return nil, err
	}
	// 也没有容器 / 环境：按没写处理；普通作业没有 reuse / calls，存下来的 JSON 原样读回
	var container, environment, reuse, calls *Dict
	if pyTruth(dGet(d, "container")) {
		if container, err = pyDictCopy(dGet(d, "container")); err != nil {
			return nil, err
		}
	}
	services := NewDict()
	if rawServices := dGet(d, "services"); pyTruth(rawServices) {
		rd, ok := rawServices.(*Dict)
		if !ok {
			return nil, raised("AttributeError", "'%s' object has no attribute 'items'", pyTypeName(rawServices))
		}
		for i, k := range rd.keys {
			item, err := pyDictCopy(rd.vals[i])
			if err != nil {
				return nil, err
			}
			_ = services.Set(k, item)
		}
	}
	if pyTruth(dGet(d, "environment")) {
		if environment, err = pyDictCopy(dGet(d, "environment")); err != nil {
			return nil, err
		}
	}
	if pyTruth(dGet(d, "reuse")) {
		if reuse, err = deepDict(d, "reuse"); err != nil {
			return nil, err
		}
	}
	if pyTruth(dGet(d, "calls")) {
		if calls, err = deepDict(d, "calls"); err != nil {
			return nil, err
		}
	}
	key, _ := keyV.(string)
	name, _ := nameV.(string)
	needs, err := strTuple(needsItems)
	if err != nil {
		return nil, err
	}
	caps, err := strTuple(capsItems)
	if err != nil {
		return nil, err
	}
	// 这次改动之前存下的作业规格没有 group：按没写处理
	group, _ := dGet(d, "group").(string)
	return &Job{
		Key: key, Name: name, Needs: needs, Capabilities: caps, Env: env, Defaults: defaults,
		TimeoutSec: timeout, ContinueOnError: pyTruth(coeV), Steps: steps, Condition: dGet(d, "condition"),
		Outputs: outputs, Matrix: matrix, Strategy: strategy, Container: container, Services: services,
		Environment: environment, Reuse: reuse, Calls: calls, Group: group,
	}, nil
}

// deepDict：json.loads(json.dumps(d[key]))——存下来的嵌套结构深拷贝成值模型（一定是字典，to_dict 写的就是）。
func deepDict(d *Dict, key string) (*Dict, error) {
	copied, err := jsonDeepCopy(dGet(d, key))
	if err != nil {
		return nil, err
	}
	out, ok := copied.(*Dict)
	if !ok {
		return nil, typeErr("'%s' object is not a mapping", pyTypeName(copied))
	}
	return out, nil
}

// Workflow：编译后的 workflow。
type Workflow struct {
	Name     any // nil 或字符串
	On       any
	Env      *Dict
	Defaults *Dict
	Jobs     []*Job
	// 工作流级的并发组；没写就是 nil。组名与 cancel-in-progress 里的表达式留到建 run 时求值
	Concurrency *Concurrency
}

// Concurrency：工作流级的 `concurrency`。
//
// Group 是字符串（可以带 `${{ }}`）；CancelInProgress 是布尔或表达式文本；Queue 是
// single（组里只留一个等待中的运行，新来的顶掉旧的）或 max（最多排 MaxConcurrencyQueue 个）。
type Concurrency struct {
	Group            string
	CancelInProgress any // bool 或表达式文本
	Queue            string
}

// ToDict：to_dict()。
func (c *Concurrency) ToDict() *Dict {
	return newDict(
		"group", c.Group,
		"cancel-in-progress", c.CancelInProgress,
		"queue", c.Queue,
	)
}

// parseConcurrency：_concurrency——校验工作流级 concurrency：字符串是组名的简写；映射里 group 必填。
// 没写（nil）就是没有并发组。
func parseConcurrency(raw any) (*Concurrency, error) {
	at := "concurrency"
	if raw == nil {
		return nil, nil
	}
	if s, ok := raw.(string); ok {
		group, err := concurrencyGroup(s)
		if err != nil {
			return nil, err
		}
		return &Concurrency{Group: group, CancelInProgress: false, Queue: "single"}, nil
	}
	d, ok := raw.(*Dict)
	if !ok {
		return nil, wfErr("%s 必须是字符串（组名）或映射", at)
	}
	if unknown := unknownKeys(d, concurrencyKeys); len(unknown) > 0 {
		return nil, wfErr("%s 不认识的键：%s", at, joinSortedStr(unknown))
	}
	if !dHas(d, "group") {
		return nil, wfErr("%s.group 必填", at)
	}
	cancel := dGetDefault(d, "cancel-in-progress", false)
	cancelText, isText := cancel.(string)
	_, isBool := cancel.(bool)
	if !isBool && !(isText && py.Strip(cancelText) != "") {
		return nil, wfErr("%s.cancel-in-progress 必须是 true / false 或表达式", at)
	}
	if isText {
		// 写法上的毛病（语法 / 上下文 / 函数）在这里就拦下；取值留到建 run 时
		if _, err := concurrencyFlag(cancelText, nil, Status{}); err != nil {
			return nil, wfErr("%s.cancel-in-progress：%s", at, exprMessage(err))
		}
	}
	queue, ok := dGetDefault(d, "queue", "single").(string)
	if !ok || !slices.Contains(concurrencyQueueModes, queue) {
		return nil, wfErr("%s.queue 必须是 single 或 max", at)
	}
	// GitHub：queue: max 与 cancel-in-progress: true 不能同用（工作流校验错误）
	if queue == "max" && cancel == true {
		return nil, wfErr("%s.queue: max 不能与 cancel-in-progress: true 同用", at)
	}
	group, err := concurrencyGroup(dGet(d, "group"))
	if err != nil {
		return nil, err
	}
	return &Concurrency{Group: group, CancelInProgress: cancel, Queue: queue}, nil
}

// concurrencyGroup：_concurrency_group——组名：非空字符串，里面的表达式只能用 github / inputs / vars。
func concurrencyGroup(value any) (string, error) {
	s, ok := value.(string)
	if !ok || py.Strip(s) == "" {
		return "", wfErr("concurrency.group 必须是非空字符串")
	}
	if err := ValidateTemplate(s, concurrencyRoots); err != nil {
		return "", wfErr("concurrency.group：%s", exprMessage(err))
	}
	return s, nil
}

// concurrencyFlag：_concurrency_flag——cancel-in-progress 的表达式 → 真假。
//
// context 为 nil 时只做编译期校验（语法 / 上下文 / 函数）。
//
// 整个值就是一个 `${{ }}` 时按表达式的原值判真假（`${{ false }}` 是假，不是非空字符串）；
// 与字面量混排的按渲染结果判；不带 `${{ }}` 的字符串整个当成表达式（与 `if:` 同一种写法）。
func concurrencyFlag(source string, context *Dict, status Status) (bool, error) {
	parts, err := ParseTemplate(source)
	if err != nil {
		return false, err
	}
	var (
		nodes   []*Node
		literal strings.Builder
	)
	for _, part := range parts {
		if part.Node != nil {
			nodes = append(nodes, part.Node)
			continue
		}
		literal.WriteString(part.Literal)
	}
	// 不带 ${{ }} 的字符串整个当成表达式（与 if: 同一种写法）：这时 literal 里是整段原文，
	// 所以要单独记下来，不能并入下面「整个值就是一个 ${{ }}」的判断
	bare := len(nodes) == 0
	if bare {
		node, err := Parse(source)
		if err != nil {
			return false, err
		}
		nodes = []*Node{node}
	}
	for _, node := range nodes {
		if err := Validate(node, concurrencyRoots); err != nil {
			return false, err
		}
	}
	if context == nil {
		return false, nil
	}
	evaluate := func(node *Node) (bool, error) {
		v, err := Evaluate(node, context, status, concurrencyRoots, nil)
		if err != nil {
			return false, err
		}
		return exprTruthy(v), nil
	}
	if bare {
		return evaluate(nodes[0])
	}
	// 只有一个节点、且它两侧没有别的文字，才是「整个值就是一个表达式」
	if len(nodes) == 1 && py.Strip(literal.String()) == "" {
		return evaluate(nodes[0])
	}
	text, err := RenderTemplate(source, context, status, concurrencyRoots, nil)
	if err != nil {
		return false, err
	}
	// bool(渲染结果)：非空字符串为真
	return text != "", nil
}

// exprMessage：ExprError 的原话（Python 的 f"{exc}"）；别的错误原样返回空串，由调用方决定。
func exprMessage(err error) string {
	var ee *ExprError
	if errors.As(err, &ee) {
		return ee.Msg
	}
	return err.Error()
}

// ConcurrencySettings：concurrency_settings——建 run 时求出并发组的设置：(组名, 是否取消进行中的)。
// 没有并发组 → ("", false, nil)。
//
// 组名里带 `${{ }}` 的部分在这里求值；cancel-in-progress 是表达式时也在这里求值。求不出来、
// 组名为空或过长、queue: max 的组里 cancel-in-progress 求出来是 true → WorkflowError（run 以
// startup_failure 结案）。组名不分大小写，按小写返回。
// variables 是触发构建的仓库的变量（nil = 没有；这里没有环境变量：并发组在作业之外，同 GitHub）。
func ConcurrencySettings(concurrency *Concurrency, github, inputs, variables *Dict) (string, bool, error) {
	if concurrency == nil {
		return "", false, nil
	}
	context := newDict("github", github, "inputs", inputs,
		"vars", varsContext([]any{concurrency.Group, concurrency.CancelInProgress}, variables))
	status := Status{Success: true}
	group, err := RenderTemplate(concurrency.Group, context, status, concurrencyRoots, nil)
	cancel := false
	if err == nil {
		group = py.Strip(group)
		if text, ok := concurrency.CancelInProgress.(string); ok {
			cancel, err = concurrencyFlag(text, context, status)
		} else {
			cancel = concurrency.CancelInProgress == true
		}
	}
	if err != nil {
		var ee *ExprError
		if !errors.As(err, &ee) {
			return "", false, err
		}
		return "", false, wfErr("concurrency 求不出来：%s", ee.Msg)
	}
	if group == "" {
		return "", false, wfErr("concurrency.group 求出来是空的")
	}
	if py.Len(group) > MaxConcurrencyGroupChars {
		return "", false, wfErr("concurrency.group 超过 %d 字符", MaxConcurrencyGroupChars)
	}
	if cancel && concurrency.Queue == "max" {
		return "", false, wfErr("concurrency.queue: max 不能与 cancel-in-progress: true 同用")
	}
	return py.Lower(group), cancel, nil
}

// ─────────────────────────────────────────────────────────────
// 解析与编译
// ─────────────────────────────────────────────────────────────

// ParseWorkflow：YAML 文本 → 顶层映射。大小、类型不对都是 WorkflowError。
func ParseWorkflow(text string) (*Dict, error) {
	if len(text) > MaxWorkflowBytes {
		return nil, wfErr("workflow 文件超过 %d 字节", MaxWorkflowBytes)
	}
	doc, err := LoadYAML(text)
	if err != nil {
		var ye *YAMLError
		if errors.As(err, &ye) {
			return nil, wfErr("workflow 不是合法 YAML：%s", py.Trunc(ye.Msg, 300))
		}
		return nil, err
	}
	if doc == nil {
		return nil, wfErr("workflow 文件是空的")
	}
	d, ok := doc.(*Dict)
	if !ok {
		return nil, wfErr("workflow 顶层必须是映射（键值对）")
	}
	return NormalizeOn(d)
}

// NormalizeOn：YAML 1.1 把裸键 `on` 读成布尔 True（GitHub 自己的解析器按字符串处理）——改回字符串键。
func NormalizeOn(doc *Dict) (*Dict, error) {
	if !doc.Has(true) || dHas(doc, "on") {
		return doc, nil
	}
	out := NewDict()
	for i, k := range doc.keys {
		nk := k
		if b, ok := k.(bool); ok && b {
			nk = "on"
		}
		if err := out.Set(nk, doc.vals[i]); err != nil {
			return nil, err
		}
	}
	return out, nil
}

// CompileWorkflow：顶层映射 → Workflow：校验、矩阵展开、依赖图检查（没有 loader：工作流里写了作业级 uses
// → WorkflowError，见 CompileWorkflowWith）。
func CompileWorkflow(doc *Dict) (*Workflow, error) {
	return CompileWorkflowWith(doc, nil, "", "")
}

// CompileWorkflowWith：compile_workflow(doc, loader=…, repo=…, sha=…)——同 CompileWorkflow。
//
// 工作流里有作业级 uses（调用另一个工作流）时，被调用的工作流文件用 loader 取，拿不到时返回
// *WorkflowFetch；repo / sha 是触发构建的仓库（所有者/仓库名）与提交号——同仓库的调用取同一个提交上的
// 文件。没有 loader 而工作流里写了作业级 uses → WorkflowError（run 以 startup_failure 结案）。没有作业级
// uses 时 loader 不会被用到。
func CompileWorkflowWith(doc *Dict, loader WorkflowLoader, repo, sha string) (*Workflow, error) {
	doc, err := NormalizeOn(doc)
	if err != nil {
		return nil, err
	}
	if unknown := unknownKeys(doc, topLevelKeys); len(unknown) > 0 {
		return nil, wfErr("顶层不认识的键：%s", joinSortedStr(unknown))
	}
	if !dHas(doc, "on") {
		return nil, wfErr("缺 on（触发事件）")
	}
	if !dHas(doc, "jobs") {
		return nil, wfErr("缺 jobs")
	}
	if _, err := onNames(dGet(doc, "on")); err != nil { // 顺手校验 on 的写法
		return nil, err
	}
	name := dGet(doc, "name")
	if name != nil && !isStr(name) {
		return nil, wfErr("name 必须是字符串")
	}
	env, err := envMap(orEmpty(dGet(doc, "env")), "env")
	if err != nil {
		return nil, err
	}
	defaults, err := defaultsOf(dGet(doc, "defaults"), "defaults")
	if err != nil {
		return nil, err
	}
	rawJobs, ok := dGet(doc, "jobs").(*Dict)
	if !ok || rawJobs.Len() == 0 {
		return nil, wfErr("jobs 必须是至少含一个作业的映射")
	}
	var repoAt, shaAt *string
	if repo != "" {
		repoAt = &repo
	}
	if sha != "" {
		shaAt = &sha
	}
	if loader == nil {
		loader = noLoader
	}
	used := map[string]bool{}
	jobs, err := compileDocJobs(doc, env, defaults, loader, repoAt, shaAt, nil, used)
	if err != nil {
		return nil, err
	}
	if len(jobs) > MaxJobs {
		return nil, wfErr("矩阵展开后 %d 个作业，超过上限 %d", len(jobs), MaxJobs)
	}
	seen := map[string]bool{}
	for _, j := range jobs {
		if seen[j.Name] {
			return nil, wfErr("矩阵展开后出现重名的作业——给作业起不同的 name")
		}
		seen[j.Name] = true
	}
	if err := checkDAG(jobs); err != nil {
		return nil, err
	}
	concurrency, err := parseConcurrency(dGet(doc, "concurrency"))
	if err != nil {
		return nil, err
	}
	return &Workflow{
		Name: name, On: dGet(doc, "on"), Env: env, Defaults: defaults, Jobs: jobs,
		Concurrency: concurrency,
	}, nil
}

func compileJob(key string, raw *Dict, wfEnv, wfDefaults *Dict) ([]*Job, error) {
	at := "jobs." + key
	unknown := unknownKeys(raw, jobKeys)
	if len(unknown) > 0 {
		sorted, err := pySorted(unknown)
		if err != nil {
			return nil, err
		}
		for _, k := range sorted {
			if msg, ok := jobUnsupported[asStringValue(k)]; ok {
				return nil, wfErr("%s.%s 暂不支持（%s）", at, asStringValue(k), msg)
			}
			return nil, wfErr("%s 不认识的键：%s", at, pyStr(k))
		}
	}
	name := dGetDefault(raw, "name", key)
	if s, ok := name.(string); !ok || py.Strip(s) == "" {
		return nil, wfErr("%s.name 必须是非空字符串", at)
	}
	strategy := dGet(raw, "strategy")
	combos, err := expandMatrix(key, dGet(raw, "name"), strategy)
	if err != nil {
		return nil, err
	}
	// strategy 上下文逐组合算：job-index 是这个组合在展开顺序里的位置，job-total 是组合总数
	out := make([]*Job, 0, len(combos))
	for index, c := range combos {
		ctx, err := strategyContext(strategy, len(combos), index, at+".strategy")
		if err != nil {
			return nil, err
		}
		job, err := compileCombo(key, c.display, raw, c.combo, wfEnv, wfDefaults, ctx)
		if err != nil {
			return nil, err
		}
		out = append(out, job)
	}
	return out, nil
}

func asStringValue(v any) string {
	s, _ := v.(string)
	return s
}

// strategyContext：作业的 `strategy` 上下文（PROTOCOL §3.13）：没有 strategy 就是 {}；矩阵作业带 fail-fast
// （没写就是 true）、job-index（从 0 起）、job-total，写了 max-parallel 才有 max-parallel。
func strategyContext(strategy any, total, index int, at string) (*Dict, error) {
	if strategy == nil {
		return NewDict(), nil
	}
	sd, ok := strategy.(*Dict)
	if !ok {
		// expandMatrix 已经先按映射校验过，到不了这里
		return nil, wfErr("jobs.<id>.strategy 必须是映射")
	}
	failFast, err := boolOf(dGetDefault(sd, "fail-fast", true), at+".fail-fast")
	if err != nil {
		return nil, err
	}
	ctx := newDict(
		"fail-fast", failFast,
		"job-index", big.NewInt(int64(index)),
		"job-total", big.NewInt(int64(total)),
	)
	if dHas(sd, "max-parallel") {
		maxParallel := dGet(sd, "max-parallel")
		n, isInt := maxParallel.(*big.Int)
		_, isBool := maxParallel.(bool)
		if isBool || !isInt || n.Sign() < 1 {
			return nil, wfErr("%s.max-parallel 必须是正整数", at)
		}
		_ = ctx.Set("max-parallel", maxParallel)
	}
	return ctx, nil
}

// compileCombo：一个作业模板 + 一个矩阵组合（没有矩阵就是空组合）→ Job。
// strategy 是这个组合的 `strategy` 上下文（非矩阵作业是 {}）。
func compileCombo(key, display string, raw *Dict, combo *Dict, wfEnv, wfDefaults, strategy *Dict) (*Job, error) {
	at := "jobs." + key
	if combo.Len() > 0 {
		// 矩阵取值是编译期常量：先把作业模板里的 ${{ matrix.轴 }} 换成这个组合的取值，再走同一条
		// 编译路径——校验看到的是换好之后的具体值（GitHub 也是先展开、再对展开后的作业求值）
		template := NewDict()
		for i, k := range raw.keys {
			if s, ok := k.(string); ok && notExpanded[s] {
				continue
			}
			_ = template.Set(k, raw.vals[i])
		}
		subbed, err := subMatrix(template, combo, at)
		if err != nil {
			return nil, err
		}
		raw, err = dictMerge(raw, subbed.(*Dict))
		if err != nil {
			return nil, err
		}
	}
	needs, err := needsOf(dGet(raw, "needs"), at)
	if err != nil {
		return nil, err
	}
	steps, err := stepsOf(dGet(raw, "steps"), at)
	if err != nil {
		return nil, err
	}
	timeout, err := timeoutOf(dGetDefault(raw, "timeout-minutes", big.NewInt(DefaultTimeoutMinutes)), at)
	if err != nil {
		return nil, err
	}
	continueOnError, err := boolOf(dGetDefault(raw, "continue-on-error", false), at+".continue-on-error")
	if err != nil {
		return nil, err
	}
	jobEnv, err := envMap(orEmpty(dGet(raw, "env")), at+".env")
	if err != nil {
		return nil, err
	}
	env, err := dictMerge(wfEnv, jobEnv)
	if err != nil {
		return nil, err
	}
	jobDefaults, err := defaultsOf(dGet(raw, "defaults"), at+".defaults")
	if err != nil {
		return nil, err
	}
	defaults, err := dictMerge(wfDefaults, jobDefaults)
	if err != nil {
		return nil, err
	}
	if dHas(wfDefaults, "run") && dHas(defaults, "run") {
		// defaults.run 按键合并：作业只写 shell 时，workflow 级的 working-directory 仍然生效
		merged, err := dictMerge(wfDefaults.Get("run").(*Dict), defaults.Get("run").(*Dict))
		if err != nil {
			return nil, err
		}
		_ = defaults.Set("run", merged)
	}
	condition := dGet(raw, "if")
	if condition != nil {
		if err := validateCondition(condition, at+".if"); err != nil {
			return nil, err
		}
	}
	outputs, err := pyDictCopy(orEmpty(dGet(raw, "outputs")))
	if err != nil {
		return nil, wfErr("%s.outputs 必须是映射", at)
	}
	caps, err := labelsToCapabilities(dGet(raw, "runs-on"), at)
	if err != nil {
		return nil, err
	}
	container, err := containerOf(dGet(raw, "container"), at+".container")
	if err != nil {
		return nil, err
	}
	services, err := servicesOf(dGet(raw, "services"), at+".services")
	if err != nil {
		return nil, err
	}
	environment, err := environmentOf(dGet(raw, "environment"), at+".environment")
	if err != nil {
		return nil, err
	}
	group, err := RunsOnGroup(dGet(raw, "runs-on"), at)
	if err != nil {
		return nil, err
	}
	return &Job{
		Key: key, Name: display, Needs: needs, Capabilities: caps, Env: env,
		Defaults: defaults, TimeoutSec: timeout, ContinueOnError: continueOnError,
		Steps: steps, Condition: condition, Outputs: outputs, Matrix: combo, Strategy: strategy,
		Container: container, Services: services, Environment: environment, Group: group,
	}, nil
}

// subMatrix：把作业模板里的 ${{ matrix.轴 }} 换成该组合的取值（递归处理 dict / list / 标量）。
//
// 整个值就是一个矩阵取值时保留原类型（`continue-on-error: ${{ matrix.experimental }}` 还是布尔、
// `timeout-minutes: ${{ matrix.node }}` 还是数字）；夹在字符串里的按 GitHub 的字符串化规则渲染。
// 轴不在矩阵里 = 编译错误，位置报到具体的键。别的 ${{ … }} 不动，留给 Runner 运行时。
func subMatrix(value any, combo *Dict, at string) (any, error) {
	pick := func(axis, where string) (any, error) {
		if !combo.Has(axis) {
			return nil, wfErr("%s 引用了矩阵里没有的轴 matrix.%s", where, axis)
		}
		return combo.Get(axis), nil
	}
	switch x := value.(type) {
	case string:
		stripped := py.Strip(x)
		if axis, ok := matrixWholeRef(stripped); ok {
			return pick(axis, at)
		}
		return matrixSub(x, at, pick)
	case *List:
		out := make([]any, 0, len(x.Items))
		for i, v := range x.Items {
			sv, err := subMatrix(v, combo, fmt.Sprintf("%s[%d]", at, i+1))
			if err != nil {
				return nil, err
			}
			out = append(out, sv)
		}
		return &List{Items: out}, nil
	case *Dict:
		out := NewDict()
		for i, k := range x.keys {
			sv, err := subMatrix(x.vals[i], combo, at+"."+pyStr(k))
			if err != nil {
				return nil, err
			}
			_ = out.Set(k, sv)
		}
		return out, nil
	}
	return value, nil
}

// render：矩阵取值 → 字符串，同 GitHub 的表达式字符串化：布尔小写 true / false，null 是空串。
func render(v any) string {
	switch x := v.(type) {
	case nil:
		return ""
	case bool:
		if x {
			return "true"
		}
		return "false"
	}
	return pyStr(v)
}

func needsOf(value any, at string) ([]string, error) {
	if value == nil {
		return nil, nil
	}
	items := value
	if isStr(value) {
		items = &List{Items: []any{value}}
	}
	l, ok := items.(*List)
	if !ok {
		return nil, wfErr("%s.needs 必须是作业 id 或作业 id 数组", at)
	}
	var out []string
	for _, item := range l.Items {
		s, ok := item.(string)
		if !ok {
			return nil, wfErr("%s.needs 必须是作业 id 或作业 id 数组", at)
		}
		if !containsString(out, s) {
			out = append(out, s)
		}
	}
	return out, nil
}

func containsString(list []string, s string) bool {
	for _, x := range list {
		if x == s {
			return true
		}
	}
	return false
}

// LabelsToCapabilities：`runs-on` → 任务的能力要求。标签就是能力；GitHub 托管机型只留操作系统语义。
//
// `ubuntu-latest` / `ubuntu-22.04` → linux，`macos-*` → macos，`windows-*` → windows；
// `self-hosted` 是标记不是约束，丢弃；其余（harmonyos、arm64、ohpcd …）原样当能力。
// 写成映射时可以带 `group`（见 RunsOnGroup）：这时 `labels` 可以不写，表示不按标签挑。
func LabelsToCapabilities(runsOn any) ([]string, error) {
	return labelsToCapabilities(runsOn, "jobs.<id>")
}

func labelsToCapabilities(runsOn any, at string) ([]string, error) {
	if runsOn == nil {
		return nil, wfErr("%s 缺 runs-on", at)
	}
	if d, ok := runsOn.(*Dict); ok {
		if dHas(d, "group") && !dHas(d, "labels") {
			return nil, nil
		}
		runsOn = dGet(d, "labels")
		if runsOn == nil {
			return nil, wfErr("%s.runs-on 要么是标签，要么是 {labels: [...]}", at)
		}
	}
	labels := runsOn
	if isStr(runsOn) {
		labels = &List{Items: []any{runsOn}}
	}
	l, ok := labels.(*List)
	if !ok || len(l.Items) == 0 {
		return nil, wfErr("%s.runs-on 必须是非空标签或非空标签数组", at)
	}
	var caps []string
	for _, item := range l.Items {
		label, ok := item.(string)
		if !ok || label == "" {
			return nil, wfErr("%s.runs-on 必须是非空标签或非空标签数组", at)
		}
		low := py.Lower(label)
		if low == "self-hosted" {
			continue
		}
		cap, ok := plainOS[low]
		if !ok {
			cap = low
			for _, h := range hostedOS {
				if strings.HasPrefix(low, h.prefix) {
					cap = h.kind
					break
				}
			}
		}
		if !containsString(caps, cap) {
			caps = append(caps, cap)
		}
	}
	return caps, nil
}

// MaxRunsOnGroupChars：runs-on.group 的组名最长多少个字符。
const MaxRunsOnGroupChars = 64

func hasControlChar(s string) bool {
	for _, r := range s {
		if r < 0x20 || r == 0x7f {
			return true
		}
	}
	return false
}

// RunsOnGroup：runs_on_group——`runs-on.group` → 作业要派给哪个工位组（组名）；没写就是空串。
//
// 组名必须是普通的名字：非空、不超过 64 个字符、不含控制字符，也不能是表达式
// （矩阵取值在到这里之前就已经替换掉了；剩下的 ${{ … }} 要到运行时才有值，这里不认）。
func RunsOnGroup(runsOn any, at string) (string, error) {
	d, ok := runsOn.(*Dict)
	if !ok || !dHas(d, "group") {
		return "", nil
	}
	group := dGet(d, "group")
	where := at + ".runs-on.group"
	s, ok := group.(string)
	if !ok || s == "" || s != py.Strip(s) {
		return "", wfErr("%s 必须是工位组的名字", where)
	}
	if strings.Contains(s, "${{") {
		return "", wfErr("%s 不能写表达式，请直接写工位组的名字", where)
	}
	if py.Len(s) > MaxRunsOnGroupChars || hasControlChar(s) {
		return "", wfErr("%s 长度须 ≤ %d 且不能含控制字符", where, MaxRunsOnGroupChars)
	}
	return s, nil
}

func stepsOf(value any, at string) ([]*Dict, error) {
	l, ok := value.(*List)
	if !ok || len(l.Items) == 0 {
		return nil, wfErr("%s.steps 必须是至少含一步的数组", at)
	}
	if len(l.Items) > MaxSteps {
		return nil, wfErr("%s.steps 超过上限 %d 步", at, MaxSteps)
	}
	out := make([]*Dict, 0, len(l.Items))
	for i, item := range l.Items {
		where := fmt.Sprintf("%s.steps[%d]", at, i+1)
		raw, ok := item.(*Dict)
		if !ok {
			return nil, wfErr("%s 必须是映射", where)
		}
		if unknown := unknownKeys(raw, stepKeys); len(unknown) > 0 {
			return nil, wfErr("%s 不认识的键：%s", where, joinSortedStr(unknown))
		}
		hasRun, hasUses := dHas(raw, "run"), dHas(raw, "uses")
		if hasRun == hasUses {
			return nil, wfErr("%s 必须且只能有 run 或 uses 之一", where)
		}
		step := NewDict()
		for _, textKey := range []string{"name", "uses", "shell"} {
			if v := dGet(raw, textKey); v != nil {
				t, err := textOf(v, where+"."+textKey)
				if err != nil {
					return nil, err
				}
				_ = step.Set(textKey, t)
			}
		}
		if v := dGet(raw, "working-directory"); v != nil {
			wd, err := workdir(v, where+".working-directory")
			if err != nil {
				return nil, err
			}
			_ = step.Set("working-directory", wd)
		}
		if hasRun {
			run := dGet(raw, "run")
			if s, ok := run.(string); !ok || py.Strip(s) == "" {
				return nil, wfErr("%s.run 必须是非空字符串", where)
			}
			_ = step.Set("run", run)
		}
		if v := dGet(raw, "id"); v != nil {
			stepID, err := textOf(v, where+".id")
			if err != nil {
				return nil, err
			}
			if !reStepID.FullMatch(stepID) {
				return nil, wfErr("%s.id 不合法：%s", where, py.ReprStr(stepID))
			}
			_ = step.Set("id", stepID)
		}
		if dHas(raw, "if") {
			v, err := boolOrExpr(dGet(raw, "if"), where+".if")
			if err != nil {
				return nil, err
			}
			_ = step.Set("if", v)
			if err := rejectSecretsInCondition(dGet(raw, "if"), where+".if"); err != nil {
				return nil, err
			}
		}
		if v := dGet(raw, "env"); v != nil {
			m, err := envMap(v, where+".env")
			if err != nil {
				return nil, err
			}
			_ = step.Set("env", m)
		}
		if v := dGet(raw, "with"); v != nil {
			withMap, ok := v.(*Dict)
			if !ok {
				return nil, wfErr("%s.with 必须是映射", where)
			}
			out := NewDict()
			for i, k := range withMap.keys {
				sv, err := scalar(withMap.vals[i], where+".with."+pyStr(k))
				if err != nil {
					return nil, err
				}
				_ = out.Set(pyStr(k), sv)
			}
			_ = step.Set("with", out)
		}
		if dHas(raw, "continue-on-error") {
			v, err := boolOrExpr(dGet(raw, "continue-on-error"), where+".continue-on-error")
			if err != nil {
				return nil, err
			}
			_ = step.Set("continue-on-error", v)
		}
		if tm := dGet(raw, "timeout-minutes"); tm != nil {
			// 矩阵的编译期已换成数字；其余表达式原样透传，留给 Runner 运行时求值
			literal := true
			if s, ok := tm.(string); ok && strings.Contains(s, "${{") {
				literal = false
			}
			if literal {
				v, err := timeoutMinutes(tm, where)
				if err != nil {
					return nil, err
				}
				tm = v
			}
			_ = step.Set("timeout-minutes", tm)
		}
		out = append(out, step)
	}
	return out, nil
}

// rejectSecretsInCondition：_reject_secrets_in_condition——步骤的 if 不能直接引用 secrets（同 GitHub：「Secrets
// cannot be directly referenced in `if:` conditionals」）。要按密钥分支，先把它赋给作业的 env，再在 if 里引用那个环境变量。
//
// 作业级 if 走 validateCondition，本来就看不到 secrets。步骤级 if 的上下文只有 Runner 运行时才齐全，所以这里
// 只单独拦这一种：语法上别的毛病留给 Runner 报（解析不了的条件原样放行）。
func rejectSecretsInCondition(condition any, at string) error {
	if _, isBool := condition.(bool); isBool {
		return nil
	}
	node, err := ParseCondition(condition)
	if err != nil {
		return nil
	}
	names := map[string]bool{}
	SecretNames(node, names)
	if len(names) > 0 {
		return wfErr("%s 不能直接引用 secrets：先把密钥赋给作业的 env，再在 if 里引用那个环境变量", at)
	}
	return nil
}

// ReferencedSecretNames：referenced_secret_names(job)——调度这个作业要给哪些仓库密钥，按第一次出现的先后。
//
// 扫的是能写 secrets 的位置——作业的 env、defaults.run、outputs，每一步的各个字段，容器的仓库凭据与环境
// 变量——里的 ${{ }}；if 里不许引用 secrets（编译期已拦下）。名字不分大小写：secrets.token 与 secrets.TOKEN
// 是同一个密钥，只算一个，留下第一次出现的写法。解析不了的表达式不计（它取不到任何东西）。
func ReferencedSecretNames(job *Job) []string {
	return ReferencedSecretNamesWith(job, nil)
}

// ReferencedSecretNamesWith：referenced_secret_names(job, aliases)。由作业级 uses 展开出来的作业要带 aliases
// （AdmitJob 给的密钥别名）：它写的是被调用的工作流里的密钥名，实际取哪个仓库密钥以别名为准。
func ReferencedSecretNamesWith(job *Job, aliases *Dict) []string {
	if aliases != nil {
		seen := map[string]bool{}
		var out []string
		for _, item := range aliases.vals {
			alias := item.(*Dict)
			if !dHas(alias, "secret") {
				continue
			}
			target := pyStr(dGet(alias, "secret"))
			if stored := domain.RepoSecretStoredName(target); !seen[stored] {
				seen[stored] = true
				out = append(out, target)
			}
		}
		return out
	}
	var out []string
	for _, name := range secretRefs(job).vals {
		out = append(out, name.(string))
	}
	return out
}

// secretRefs：_secret_refs——作业里引用到的 `secrets.<名字>`：{小写名字: 原写法}，按第一次出现的先后。
func secretRefs(job *Job) *Dict { return contextRefs(job, secretNamesInOrder) }

// contextRefs：_context_refs——作业里引用到的某个上下文根下面的名字（由 names 从每个表达式里收集）：
// {小写名字: 原写法}，按第一次出现的先后。
//
// 扫的是作业的 env、defaults、outputs、每一步的各个字段，容器的仓库凭据与环境变量。
func contextRefs(job *Job, names func(*Node) []string) *Dict {
	found := NewDict()
	var visit func(value any)
	visit = func(value any) {
		switch x := value.(type) {
		case string:
			parts, err := ParseTemplate(x)
			if err != nil {
				return
			}
			for _, part := range parts {
				if part.Node == nil {
					continue
				}
				for _, name := range names(part.Node) {
					if !found.Has(py.Lower(name)) {
						_ = found.Set(py.Lower(name), name)
					}
				}
			}
		case *Dict:
			for _, item := range x.vals {
				visit(item)
			}
		case *List:
			for _, item := range x.Items {
				visit(item)
			}
		case *Tuple:
			for _, item := range x.Items {
				visit(item)
			}
		}
	}
	visit(job.Env)
	visit(job.Defaults)
	visit(job.Outputs)
	for _, step := range job.Steps {
		visit(step)
	}
	// 容器的仓库凭据与环境变量里也能引用密钥（拉私有镜像用的密码就是这样给的）；没写的是 nil，不进 visit
	// （值模型里空指针装进 any 之后不再是 nil，直接遍历会崩）
	if job.Container != nil {
		visit(job.Container)
	}
	if job.Services != nil {
		visit(job.Services)
	}
	return found
}

// varsContext：_vars_context——求值用的 vars 上下文：给出的变量，加上表达式里引用到、却没有设置的名字（取空串）。
//
// 同 GitHub：没设置的变量取到的是空串，不是 null（`vars.A == ”` 成立）。求值器对不存在的键
// 返回 null，null 与空串比较又是不相等，所以要先把引用到的名字补上。键一律大写（取值不分大小写）。
// sources 里不是字符串的（布尔、空）跳过；解析不了的表达式不计。variables 为 nil 即没有变量。
func varsContext(sources []any, variables *Dict) *Dict {
	values := NewDict()
	if variables != nil {
		for i, name := range variables.keys {
			_ = values.Set(py.Upper(py.Str(name)), py.Str(variables.vals[i]))
		}
	}
	for _, source := range sources {
		text, ok := source.(string)
		if !ok {
			continue
		}
		parts, err := ParseTemplate(text)
		if err != nil {
			continue
		}
		for _, part := range parts {
			if part.Node == nil {
				continue
			}
			for _, name := range variableNamesInOrder(part.Node) {
				key := py.Upper(name)
				if !values.Has(key) {
					_ = values.Set(key, "")
				}
			}
		}
	}
	return values
}

// jobVars：_job_vars——任务载荷里的 context.vars：给出的变量，加上作业里引用到、却没有设置的名字（取空串）。
//
// variables 由调度方合并好给进来（仓库变量与作业引用的环境的变量，环境变量优先）；nil = 没有。
func jobVars(job *Job, variables *Dict) *Dict {
	values := varsContext(nil, variables)
	for _, name := range contextRefs(job, variableNamesInOrder).vals {
		key := py.Upper(name.(string))
		if !values.Has(key) {
			_ = values.Set(key, "")
		}
	}
	return values
}

// EnvironmentName：environment_name——jobs.<id>.environment.name 求出来的环境名（去掉首尾空白）。没写环境 → 空串。
//
// 名字里可以写表达式，能用的上下文见 environmentRoots。求不出来 → WorkflowError（作业以失败收尾，原因原样
// 写进 error）。variables 是触发构建的仓库的变量（nil = 没有；环境名在作业之外求，环境自己的变量此时
// 还不知道给不给，同 GitHub）。
func EnvironmentName(job *Job, github *Dict, needs *Dict, inputs *Dict, variables *Dict) (string, error) {
	if job.Environment == nil {
		return "", nil
	}
	if inputs == nil {
		inputs = NewDict()
	}
	context := newDict(
		"github", github,
		"needs", needs,
		"inputs", inputs,
		"vars", varsContext([]any{dGet(job.Environment, "name")}, variables),
		"strategy", job.Strategy.Copy(),
		"matrix", job.Matrix.Copy(),
	)
	name, err := RenderTemplate(pyStr(dGet(job.Environment, "name")), context, Status{Success: true}, environmentRoots, nil)
	if err != nil {
		var ee *ExprError
		if errors.As(err, &ee) {
			return "", wfErr("jobs.%s.environment.name 求不出来：%s", job.Key, ee.Msg)
		}
		return "", err
	}
	return py.Strip(name), nil
}
