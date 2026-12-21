package runs

// 触发判定（`on:` 对一个事件触不触发）、依赖结果聚合、任务载荷，以及编译用到的小工具。

import (
	"errors"
	"math/big"
	"regexp"
	"strings"
	"sync"
	"time"

	"github.com/OpenHarmonyPCDeveloper/ohpcd-kernel/py"
)

var (
	pushFilters     = keySet("branches", "branches-ignore", "tags", "tags-ignore", "paths", "paths-ignore")
	prFilters       = keySet("types", "branches", "branches-ignore", "paths", "paths-ignore")
	dispatchFilters = keySet("inputs")
	scheduleFilters = keySet("cron", "timezone")
	// 每种事件在其下能写的过滤键
	filterKeys = map[string]map[string]bool{
		"push": pushFilters, "pull_request": prFilters,
		"workflow_dispatch": dispatchFilters, "schedule": scheduleFilters,
	}
)

func note(s string) *string { return &s }

// ─────────────────────────────────────────────────────────────
// on：该不该触发
// ─────────────────────────────────────────────────────────────

// onNames：_on_names——on 是事件名 / 事件名数组 / 映射（键是事件名）。
func onNames(on any) ([]string, error) {
	switch x := on.(type) {
	case string:
		return []string{x}, nil
	case *List:
		out := make([]string, 0, len(x.Items))
		for _, item := range x.Items {
			s, ok := item.(string)
			if !ok {
				return nil, wfErr("on 必须是事件名、事件名数组或映射")
			}
			out = append(out, s)
		}
		return out, nil
	case *Dict:
		out := make([]string, 0, x.Len())
		for _, k := range x.keys {
			out = append(out, pyStr(k))
		}
		return out, nil
	}
	return nil, wfErr("on 必须是事件名、事件名数组或映射")
}

// ShortRef：去掉 refs/heads/、refs/tags/ 前缀（分支 / 标签过滤比的是不带前缀的全名）。
func ShortRef(ref string) string {
	for _, prefix := range []string{"refs/heads/", "refs/tags/"} {
		if strings.HasPrefix(ref, prefix) {
			return ref[len(prefix):]
		}
	}
	return ref
}

// patternList：_pattern_list——模式字符串或模式数组（每一项都要是非空字符串）。
func patternList(value any, at string) ([]string, error) {
	items := value
	if isStr(value) {
		items = &List{Items: []any{value}}
	}
	l, ok := items.(*List)
	if !ok {
		return nil, wfErr("%s 必须是模式字符串或模式数组", at)
	}
	out := make([]string, 0, len(l.Items))
	for _, x := range l.Items {
		s, ok := x.(string)
		if !ok || s == "" {
			return nil, wfErr("%s 必须是模式字符串或模式数组", at)
		}
		out = append(out, s)
	}
	return out, nil
}

// ignorePatterns：_ignore——`<key>-ignore` 那一项，没写就是空。
func ignorePatterns(spec *Dict, key, at string) ([]string, error) {
	if !dHas(spec, key) {
		return nil, nil
	}
	return patternList(dGet(spec, key), at+"."+key)
}

// includeExclude：正负模式：只写负模式 = 排除命中的；写了正模式 = 命中任一正模式且不命中任何负模式。
func includeExclude(include, exclude []string, value string) (bool, error) {
	var positives, negatives []string
	for _, p := range include {
		if strings.HasPrefix(p, "!") {
			negatives = append(negatives, p[1:])
		} else {
			positives = append(positives, p)
		}
	}
	anyHit := func(patterns []string) (bool, error) {
		for _, p := range patterns {
			ok, err := GlobMatch(p, value)
			if err != nil {
				return false, err
			}
			if ok {
				return true, nil
			}
		}
		return false, nil
	}
	if len(positives) > 0 {
		hit, err := anyHit(positives)
		if err != nil {
			return false, err
		}
		if !hit {
			return false, nil
		}
	}
	hit, err := anyHit(negatives)
	if err != nil {
		return false, err
	}
	if hit {
		return false, nil
	}
	if len(exclude) > 0 {
		hit, err := anyHit(exclude)
		if err != nil {
			return false, err
		}
		if hit {
			return false, nil
		}
	}
	return true, nil
}

// globMatchAny：glob 匹配的一步，模式与值都先查类型
// （模式的 len()、值的 re.match 类型检查）。
func globMatchAny(pattern, value any) (bool, error) {
	p, ok := pattern.(string)
	if !ok {
		return false, typeErr("object of type '%s' has no len()", pyTypeName(pattern))
	}
	v, ok := value.(string)
	if !ok {
		return false, typeErr("expected string or bytes-like object, got '%s'", pyTypeName(value))
	}
	return GlobMatch(p, v)
}

// pathFilters：_path_filters——paths / paths-ignore 对变更文件清单的判定。
func pathFilters(spec *Dict, files any) (bool, *string, error) {
	paths, ignore := dGet(spec, "paths"), dGet(spec, "paths-ignore")
	if paths == nil && ignore == nil {
		return true, nil, nil
	}
	if files == nil {
		// 没有文件清单就判不了——放行（少跑一次 CI 比该跑没跑、把合并卡住要好），但留下记号
		return true, note("changed_files_unknown"), nil
	}
	if pyTruth(ignore) {
		ignores, err := pyIter(ignore)
		if err != nil {
			return false, nil, err
		}
		fileItems, err := pyIter(files)
		if err != nil {
			return false, nil, err
		}
		for _, p := range ignores {
			for _, f := range fileItems {
				ok, err := globMatchAny(p, f)
				if err != nil {
					return false, nil, err
				}
				if ok {
					return false, note("paths_ignore"), nil
				}
			}
		}
	}
	if paths != nil {
		fileItems, err := pyIter(files)
		if err != nil {
			return false, nil, err
		}
		// 外层逐个文件、内层逐个模式：文件清单是空的就不会去碰 paths
		var pathItems []any
		for _, f := range fileItems {
			if pathItems == nil {
				if pathItems, err = pyIter(paths); err != nil {
					return false, nil, err
				}
			}
			flag := false
			for _, p := range pathItems {
				ps, ok := p.(string)
				if !ok {
					return false, nil, raised("AttributeError", "'%s' object has no attribute 'startswith'", pyTypeName(p))
				}
				negative := strings.HasPrefix(ps, "!")
				pattern := ps
				if negative {
					pattern = ps[1:]
				}
				ok, err := globMatchAny(pattern, f)
				if err != nil {
					return false, nil, err
				}
				if ok {
					flag = !negative
				}
			}
			if flag {
				return true, nil, nil
			}
		}
		return false, note("paths"), nil
	}
	return true, nil, nil
}

// MatchEvent：workflow 的 `on` 对这个事件触不触发。返回 (触发?, 备注)。备注只进回包，方便排查。
//
// event 是归一化事件（schemas.RunEventBody）：name / action / ref / base_ref / changed_files。
func MatchEvent(on any, event *Dict) (bool, *string, error) {
	names, err := onNames(on)
	if err != nil {
		return false, nil, err
	}
	nameV, err := dictItem(event, "name")
	if err != nil {
		return false, nil, err
	}
	found := false
	for _, n := range names {
		if pyEq(nameV, n) {
			found = true
			break
		}
	}
	if !found {
		return false, note("event_name"), nil
	}
	name, _ := nameV.(string)
	// on 是映射时取这个事件名下的配置；一个事件名下可以写一组配置
	var specs []any
	if od, ok := on.(*Dict); ok {
		spec := od.Get(nameV)
		if l, ok := spec.(*List); ok {
			specs = l.Items
		} else {
			specs = []any{spec}
		}
	} else {
		specs = []any{nil}
	}
	var reasons []*string
	for _, one := range specs {
		ok, why, err := matchFilters(name, one, event)
		if err != nil {
			return false, nil, err
		}
		if ok {
			return true, why, nil
		}
		reasons = append(reasons, why)
	}
	if len(reasons) > 0 {
		return false, reasons[len(reasons)-1], nil
	}
	return false, nil, nil
}

// orEmptyText：str(x or "")。
func orEmptyText(v any) string {
	if pyTruth(v) {
		return pyStr(v)
	}
	return ""
}

// ─────────────────────────────────────────────────────────────
// on.schedule[].timezone
// ─────────────────────────────────────────────────────────────

// tzNameRe：_TZ_NAME_RE——时区名的写法（GitHub 文档：America/New_York）。
var tzNameRe = regexp.MustCompile(`^[A-Za-z0-9_+\-]{1,64}(?:/[A-Za-z0-9_+\-]{1,64})*$`)

// tzDatabaseAvailable：_tz_database_available——这台机器上能不能加载时区库（没有的话只查写法）。
//
// Go 的 time.LoadLocation("UTC") 不读时区库就答应，
// 所以这里换一个真要从库里读的名字来试。
var tzDatabaseAvailable = sync.OnceValue(func() bool {
	_, err := time.LoadLocation("Etc/UTC")
	return err == nil
})

// scheduleTimezone：_schedule_timezone——on.schedule[].timezone：不写 = 按 UTC；写了就必须是
// 可用的 IANA 时区名。写错的在这里报出来（run 以 startup_failure 结案），不留到接入层定时器那边
// 悄悄不触发。这台机器上没有时区库时只查写法。
func scheduleTimezone(spec *Dict, at string) error {
	tz := dGet(spec, "timezone")
	if tz == nil {
		return nil
	}
	name, isStr := tz.(string)
	// Python 正则的 $ 也匹配串尾那一个换行之前：查写法时去掉那一个换行，查库时仍按原样
	if !isStr || !tzNameRe.MatchString(strings.TrimSuffix(name, "\n")) || strings.ToUpper(name) == "LOCAL" {
		return wfErr("%s.timezone 必须是 IANA 时区名（如 Asia/Shanghai），不写按 UTC", at)
	}
	// 目录名（如 Asia）两边都算「没有这个时区」：Python 的 find_tzfile 只认普通文件，Go 读目录出错
	if _, err := time.LoadLocation(name); err != nil && tzDatabaseAvailable() {
		return wfErr("%s.timezone 不是可用的时区：%s", at, name)
	}
	return nil
}

// branchFilter：`_include_exclude(_pattern_list(spec[incKey]), _ignore(spec, excKey), value, at)`。
func branchFilter(spec *Dict, incKey, excKey, value, at string) (bool, error) {
	include, err := patternList(dGetDefault(spec, incKey, &List{}), at+"."+incKey)
	if err != nil {
		return false, err
	}
	exclude, err := ignorePatterns(spec, excKey, at)
	if err != nil {
		return false, err
	}
	return includeExclude(include, exclude, value)
}

// matchFilters：_match_filters——一种事件的配置对这个事件的判定。
func matchFilters(name string, spec any, event *Dict) (bool, *string, error) {
	if spec == nil {
		spec = NewDict()
	}
	sd, ok := spec.(*Dict)
	if !ok {
		return false, nil, wfErr("on.%s 的写法不认识", name)
	}
	allowed, known := filterKeys[name]
	if !known {
		// 编译期只校验 on 的写法，不查事件名——这里查不到就是 KeyError（500）
		return false, nil, raised("KeyError", "%s", py.ReprStr(name))
	}
	if unknown := unknownKeys(sd, allowed); len(unknown) > 0 {
		return false, nil, wfErr("on.%s 不认识的键：%s", name, joinSortedStr(unknown))
	}
	for _, pair := range [][2]string{{"branches", "branches-ignore"}, {"tags", "tags-ignore"}, {"paths", "paths-ignore"}} {
		if dHas(sd, pair[0]) && dHas(sd, pair[1]) {
			return false, nil, wfErr("on.%s 不能同时写 %s 和 %s", name, pair[0], pair[1])
		}
	}
	at := "on." + name
	// 分支 / 标签过滤比的是不带 refs/heads/、refs/tags/ 前缀的全名（docs/a 不是 a）
	ref := ShortRef(orEmptyText(dGet(event, "ref")))
	files := dGet(event, "changed_files")

	switch name {
	case "push":
		isTag := strings.HasPrefix(orEmptyText(dGet(event, "ref")), "refs/tags/")
		branchFilters := dHas(sd, "branches") || dHas(sd, "branches-ignore")
		tagFilters := dHas(sd, "tags") || dHas(sd, "tags-ignore")
		var ok bool
		var err error
		if isTag {
			if tagFilters {
				ok, err = branchFilter(sd, "tags", "tags-ignore", ref, at)
			} else {
				ok = !branchFilters // 只配了 branches：tag 的 push 不触发
			}
		} else if branchFilters {
			ok, err = branchFilter(sd, "branches", "branches-ignore", ref, at)
		} else {
			ok = !tagFilters // 只配了 tags：分支的 push 不触发
		}
		if err != nil {
			return false, nil, err
		}
		if !ok {
			if isTag {
				return false, note("tags"), nil
			}
			return false, note("branches"), nil
		}
		return pathFilters(sd, files)
	case "pull_request":
		types := dGet(sd, "types")
		var typeItems []any
		if pyTruth(types) {
			l, isList := types.(*List)
			if !isList {
				return false, nil, wfErr("%s.types 必须是事件类型数组", at)
			}
			typeItems = l.Items
		} else {
			typeItems = strsToAny(PullRequestDefaultTypes)
		}
		typeNames := make([]string, 0, len(typeItems))
		for _, t := range typeItems {
			s, isStr := t.(string)
			if !isStr {
				return false, nil, wfErr("%s.types 必须是事件类型数组", at)
			}
			typeNames = append(typeNames, s)
		}
		action := orEmptyText(dGet(event, "action"))
		if !containsString(typeNames, action) {
			return false, note("types"), nil
		}
		if dHas(sd, "branches") || dHas(sd, "branches-ignore") {
			ok, err := branchFilter(sd, "branches", "branches-ignore", ShortRef(orEmptyText(dGet(event, "base_ref"))), at)
			if err != nil {
				return false, nil, err
			}
			if !ok {
				return false, note("branches"), nil
			}
		}
		return pathFilters(sd, files)
	case "schedule":
		// cron 不在这里算（到点了由调度器自己触发）；timezone 只做校验
		if err := scheduleTimezone(sd, at); err != nil {
			return false, nil, err
		}
		return true, note("cron_not_evaluated"), nil
	case "workflow_dispatch":
		if dHas(sd, "inputs") {
			if _, isDict := dGet(sd, "inputs").(*Dict); !isDict {
				return false, nil, wfErr("%s.inputs 必须是映射", at)
			}
		}
	}
	return true, nil, nil
}

// ─────────────────────────────────────────────────────────────
// 调度：job 级 if 与任务载荷
// ─────────────────────────────────────────────────────────────

// WorstResult：矩阵作业被 needs 时聚合成的单一结果：失败 > 取消 > 超时 > 成功 > 跳过。
//
// Actions 的 needs.<id>.result 对矩阵作业给的是「最差」的那个；跳过排在最后是因为
// 「依赖被跳过」与「依赖失败」在 success() 里同样算不成功，但要区分开 failure()。
func WorstResult(results []string) string {
	items := make([]any, len(results))
	for i, r := range results {
		items[i] = r
	}
	return worstResultAny(items)
}

// worstResultAny：worst_result——成员按宽松的 == 比（调用处给的都是字符串）。
func worstResultAny(results []any) string {
	for _, candidate := range []string{"failure", "cancelled", "timed_out", "success", "skipped"} {
		for _, r := range results {
			if pyEq(r, candidate) {
				return candidate
			}
		}
	}
	return "skipped"
}

// NeedsContext：按作业 key 聚合依赖结果 → `needs` 上下文：{key: {result, outputs}}。
//
// keyed：{作业 key: [该 key 下各矩阵行 {conclusion, outputs}]}。
func NeedsContext(keyed *Dict) (*Dict, error) {
	out := NewDict()
	for i, key := range keyed.keys {
		rows, err := pyIter(keyed.vals[i])
		if err != nil {
			return nil, err
		}
		outputs := NewDict()
		var results []string
		for _, rv := range rows {
			row, ok := rv.(*Dict)
			if !ok {
				return nil, raised("AttributeError", "'%s' object has no attribute 'get'", pyTypeName(rv))
			}
			rowOutputs := dGet(row, "outputs")
			if pyTruth(rowOutputs) {
				od, ok := rowOutputs.(*Dict)
				if !ok {
					return nil, typeErr("'%s' object is not a mapping", pyTypeName(rowOutputs))
				}
				if err := outputs.Update(od); err != nil {
					return nil, err
				}
			}
			conclusion := dGet(row, "conclusion")
			if !pyTruth(conclusion) {
				conclusion = "skipped"
			}
			results = append(results, pyStr(conclusion))
		}
		if err := out.Set(key, newDict("result", WorstResult(results), "outputs", outputs)); err != nil {
			return nil, err
		}
	}
	return out, nil
}

// needResult：n["result"]（没有就是 KeyError）。
func needResult(n any) (any, error) {
	nd, ok := n.(*Dict)
	if !ok {
		return nil, typeErr("string indices must be integers, got '%s'", pyTypeName(n))
	}
	return dictItem(nd, "result")
}

// CancelTolerantConditions：run 被请求取消之后仍然可以放行的作业：条件里写了这两个状态函数之一（收尾作业）。
var CancelTolerantConditions = map[string]bool{"always": true, "cancelled": true}

// JobRuns：job 级 `if` 放不放行。没有 if = 默认 success()。
//
// cancelling：整个 run 已被请求取消。这时只有写了 always() / cancelled() 的作业还可能放行（与 Actions 一致：
// 取消之后，收尾作业照常运行），其余没开始的一律不放行；没有依赖的根作业更是不放行——run 还在等放行时
// 被取消，不能反倒把作业派出去。
// variables 是触发构建的仓库的变量（nil = 没有）：if 里引用的 vars 取它（没有环境变量，同 GitHub）。
func JobRuns(job *Job, github *Dict, needs *Dict, inputs *Dict, cancelling bool, variables *Dict) (bool, error) {
	runs, err := conditionAllows(job.Condition, github, needs, inputs, cancelling, variables)
	if err != nil {
		var ee *ExprError
		if errors.As(err, &ee) {
			return false, wfErr("jobs.%s.if 求不出来：%s", job.Key, ee.Msg)
		}
		return false, err
	}
	return runs, nil
}

// conditionAllows：_condition_allows——一个 job 级条件在给定依赖结果下的判定（作业自己的 if 与复用块里调用方的
// if 共用）。
//
// 表达式求不出来 → ExprError，由调用方写明是哪个作业的哪个键。variables 是触发构建的仓库的变量（nil = 没有）。
func conditionAllows(condition any, github *Dict, needs *Dict, inputs *Dict, cancelling bool, variables *Dict) (bool, error) {
	if condition == nil {
		if cancelling {
			return false, nil
		}
		// all(...)：遇到第一个不成功的就返回，后面的行不再看
		for _, n := range needs.vals {
			r, err := needResult(n)
			if err != nil {
				return false, err
			}
			if !pyEq(r, "success") {
				return false, nil
			}
		}
		return true, nil
	}
	var results []any
	for _, n := range needs.vals {
		r, err := needResult(n)
		if err != nil {
			return false, err
		}
		results = append(results, r)
	}
	success, failure, cancelled := true, false, false
	for _, r := range results {
		if !pyEq(r, "success") {
			success = false
		}
		if pyEq(r, "failure") || pyEq(r, "timed_out") {
			failure = true
		}
		if pyEq(r, "cancelled") {
			cancelled = true
		}
	}
	// 取消之后只放行收尾作业：有依赖、且条件里显式写了 always() / cancelled()
	if cancelling {
		node, err := ParseCondition(condition)
		if err != nil {
			return false, err
		}
		tolerant := false
		for name := range CalledStatusFunctions(node) {
			if CancelTolerantConditions[name] {
				tolerant = true
			}
		}
		if needs == nil || len(needs.vals) == 0 || !tolerant {
			return false, nil
		}
	}
	if inputs == nil {
		inputs = NewDict()
	}
	ctx := newDict("github", github, "needs", needs, "vars", varsContext([]any{condition}, variables), "inputs", inputs)
	return EvaluateCondition(condition, ctx, Status{Success: success, Failure: failure, Cancelled: cancelled}, JobConditionRoots, nil)
}

// PayloadExtras：任务载荷里可选的几个键（Python 的 position / source / actions_base_url / secret_aliases /
// variables 关键字参数）。nil / 没给表示调用方没给——载荷里就不出现这个键，与原先的载荷逐字节一样。
type PayloadExtras struct {
	Source         *Dict
	ActionsBaseURL *string
	// SecretAliases：由作业级 uses 展开出来的作业才有（见 AdmitJob）：作业里的 secrets.<名字> 在 Runner 上
	// 按它取值
	SecretAliases *Dict
	// Variables：调度方合并好的变量（仓库变量与作业引用的环境的变量，环境变量优先；见 service 的 schedule）：
	// 给了才写进 context.vars（另加作业里引用到、却没有设置的名字，补成空串）
	Variables *Dict
	// Position：作业在 run 里的序号（见 OrderedJobs）。只给控制面认领任务时排序用（同一次建出来的几条任务
	// 按工作流顺序被认领），Runner 不读它
	Position *int64
}

// BuildTaskPayload：一个作业 → 一条 `ci.actions` 任务的 payload（Runner 契约见 PROTOCOL.md §3.13）。
//
// 两条硬约束在这里落实：产物路径声明成 Runner 必写的结果文件，`acceptance.artifact.required`
// 为 true——没有产物的任务永远不能 completed（验收器规则 m0-1），Actions 作业的「产物」就是
// 它自己的执行记录。
func BuildTaskPayload(job *Job, github *Dict, needs *Dict, inputs *Dict) (*Dict, error) {
	return BuildTaskPayloadWith(job, github, needs, inputs, nil)
}

// JobSource：job_source——这个作业的源码在哪个仓库的哪个提交上（Runner 内置的 actions/checkout
// 据此向控制面取源码包，见 PROTOCOL.md §3.13）。
//
//   - repository / sha：与 github 上下文同源（仓库全名、头提交）。仓库一律是触发构建的那个仓库
//     （合并请求就是目标仓库，同 GitHub 的 github.repository）；fork 上的头提交由接入层按合并请求
//     编号向托管平台确认后去取——事件载荷里的 fork 仓库名不可信，不用。
//   - ref：推送 / 定时 / 手动触发是触发的那个 ref；合并请求是头提交所在的分支。只用于说明，
//     定位源码一律按提交号。
//   - available：服务端能不能给出源码包（available 为假、事件没带提交号时为 false，Runner 不必来取）。
func JobSource(github *Dict, available bool) *Dict {
	return JobSourceFor(github, available, "")
}

// JobSourceFor：job_source(github, available=…, provider=…)——除 JobSource 的四个键之外还可以带平台
// （github / atomgit）：这次构建的仓库登记在哪个托管平台，控制面取源码包时交给接入层——两个平台上有同名仓库时
// 接入层不必按提交号去猜。给了才写这个键（排在 sha 之后）；Runner 不读它。
func JobSourceFor(github *Dict, available bool, provider string) *Dict {
	if github == nil {
		github = NewDict()
	}
	sha := orEmptyText(dGet(github, "sha"))
	ref := orEmptyText(dGet(github, "ref"))
	if ref == "" {
		if head := orEmptyText(dGet(github, "head_ref")); head != "" {
			ref = "refs/heads/" + head
		}
	}
	source := newDict(
		"available", available && sha != "",
		"repository", orEmptyText(dGet(github, "repository")),
		"ref", ref,
		"sha", sha,
	)
	if provider != "" {
		_ = source.Set("provider", provider)
	}
	return source
}

// BuildTaskPayloadWith：build_task_payload——同 BuildTaskPayload，另外可以带 position / source / actions_base_url /
// secret_aliases（给了才写进 job，顺序在 artifact 之后：position、source、actions_base_url、secret_aliases），
// 以及 variables（进了 context.vars）。作业由作业级 uses 展开出来时写 called_job_id；写了容器 / 服务容器 /
// 环境时原样下发（environment 不带 deployment）。source 进载荷时抄一份副本。
func BuildTaskPayloadWith(job *Job, github *Dict, needs *Dict, inputs *Dict, extra *PayloadExtras) (*Dict, error) {
	steps := make([]any, 0, len(job.Steps))
	for _, s := range job.Steps {
		steps = append(steps, s.Copy())
	}
	jobInputs := inputs
	if jobInputs == nil {
		jobInputs = NewDict()
	}
	// needs：作业声明的依赖。由作业级 uses 展开出来的作业只报它在被调用的工作流内部的依赖（复用块里的
	// own_needs）——Runner 的 needs 上下文在被调用的工作流里只看得到那些
	declared := job.Needs
	if job.Reuse != nil {
		declared = strList(dGet(job.Reuse, "own_needs"))
	}
	// context.vars（_job_vars）：调度方合并好的变量（仓库变量与作业引用的环境的变量，环境变量优先），加上
	// 作业里引用到、却没有设置的变量名（补成空串，同 GitHub）。没有仓库变量、也没引用环境的作业，vars 里只有
	// 这样的空串项；一个都没引用就是空的
	var variables *Dict
	if extra != nil {
		variables = extra.Variables
	}
	// github.job 是作业 id（GitHub：job_id of the current job），不是矩阵展开后的展示名。
	// Runner 不读这里的 job，一律取 job.id（复用作业取 job.called_job_id）；这里写的也是 job.id
	gh, err := dictMerge(github, newDict("job", job.Key))
	if err != nil {
		return nil, err
	}
	context := newDict(
		"github", gh,
		"needs", needs,
		"vars", jobVars(job, variables),
		"inputs", jobInputs,
		"strategy", job.Strategy.Copy(),
	)
	jobDict := newDict(
		"id", job.Key,
		"name", job.Name,
		"needs", &List{Items: strsToAny(declared)},
		"runs_on", &List{Items: strsToAny(job.Capabilities)},
		"env", job.Env.Copy(),
		"defaults", job.Defaults.Copy(),
		"timeout_sec", job.TimeoutSec,
		"continue_on_error", job.ContinueOnError,
		"outputs", job.Outputs.Copy(),
		"steps", &List{Items: steps},
		"matrix", job.Matrix.Copy(),
		"context", context,
		"artifact", newDict("path", ResultArtifactPath),
	)
	if extra != nil {
		if extra.Position != nil {
			// 序号是 Python 的 int（载荷经 json.dumps 落库；Go 这边整数一律写成 *big.Int）
			jobDict.Set("position", big.NewInt(*extra.Position))
		}
		if extra.Source != nil {
			jobDict.Set("source", extra.Source.Copy())
		}
		if extra.ActionsBaseURL != nil {
			jobDict.Set("actions_base_url", *extra.ActionsBaseURL)
		}
		if extra.SecretAliases != nil && extra.SecretAliases.Len() > 0 {
			aliases := NewDict()
			for i, k := range extra.SecretAliases.keys {
				_ = aliases.Set(k, extra.SecretAliases.vals[i].(*Dict).Copy())
			}
			jobDict.Set("secret_aliases", aliases)
		}
	}
	if job.Reuse != nil {
		jobDict.Set("called_job_id", dGet(job.Reuse, "job_id"))
	}
	if job.Container != nil {
		jobDict.Set("container", job.Container.Copy())
	}
	if job.Services != nil && job.Services.Len() > 0 {
		services := NewDict()
		for i, k := range job.Services.keys {
			_ = services.Set(k, job.Services.vals[i].(*Dict).Copy())
		}
		jobDict.Set("services", services)
	}
	if job.Environment != nil {
		// deployment 只关系 GitHub 的部署记录，Runner 不认识这个键
		environment := NewDict()
		for i, k := range job.Environment.keys {
			if k != "deployment" {
				_ = environment.Set(k, job.Environment.vals[i])
			}
		}
		jobDict.Set("environment", environment)
	}
	assertions := &List{Items: []any{
		newDict("path", "conclusion", "op", "exists"),
		newDict("path", "steps", "op", "exists"),
	}}
	// 验收器只核结构：CI 成败是作业的结论，不是验收器能独立复算的东西
	return newDict(
		"type", TaskType,
		"job", jobDict,
		"acceptance", newDict("artifact", newDict("required", true), "assertions", assertions),
	), nil
}
