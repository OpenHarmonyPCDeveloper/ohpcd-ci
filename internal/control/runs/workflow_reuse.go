package runs

// 作业级 uses 的运行期那一半：调度一个由作业级 uses 展开出来的作业时，在调用方的上下文里把
// 复用块逐层求值，给出它的 inputs 上下文与密钥别名；依赖里有调用方作业时，它的结果与输出由展开出来的叶子作业
// 合成。

import (
	"errors"
	"math"
	"math/big"
	"regexp"
	"strconv"
	"strings"

	"github.com/OpenHarmonyPCDeveloper/ohpcd-kernel/py"
)

// MergedNeeds：一组依赖的 needs 上下文：只含这些作业（GitHub 的 needs.<id> 只有直接依赖）。
//
// context 是 run 里各个作业的结果（NeedsContext 的输出，按作业键）。依赖的是调用方作业（作业级 uses，在
// calls 里）时，那个作业自己不运行：结果取它展开出来的叶子作业里最差的那个，输出按被调用的工作流声明的
// outputs 求出来——矩阵调用方每个组合各跑一遍，取最后一个成功完成并设置了值的组合。
func MergedNeeds(keys []string, calls *Dict, context *Dict) (*Dict, error) {
	// 调用方作业的叶子作业不在上下文里：下游看到的是调用方作业本身（下面合成）
	leaves := map[string]bool{}
	if calls != nil {
		for _, item := range calls.vals {
			for _, k := range strList(dGet(item.(*Dict), "jobs")) {
				leaves[k] = true
			}
		}
	}
	out := NewDict()
	for i, k := range context.keys {
		name, isText := k.(string)
		if !isText || !containsString(keys, name) || leaves[name] {
			continue
		}
		_ = out.Set(k, context.vals[i])
	}
	if calls == nil {
		return out, nil
	}
	for i, key := range calls.keys {
		call := calls.vals[i].(*Dict)
		var rows []any
		for _, k := range strList(dGet(call, "jobs")) {
			if !context.Has(k) {
				continue
			}
			row, err := dictItem(context, k)
			if err != nil {
				return nil, err
			}
			rows = append(rows, row)
		}
		outputs := NewDict()
		picks := dGet(call, "outputs").(*Dict)
		for j, name := range picks.keys {
			pick := picks.vals[j].(*Dict)
			pickName := dGet(pick, "name")
			value := any("")
			for _, k := range strList(dGet(pick, "jobs")) {
				row := optDict(dGet(context, k))
				if row == nil {
					continue
				}
				rowOutputs, err := dictItem(row, "outputs")
				if err != nil {
					return nil, err
				}
				picked := dGet(rowOutputs.(*Dict), pyStr(pickName))
				if pyEq(dGet(row, "result"), "success") && picked != nil && !pyEq(picked, "") {
					value = picked
				}
			}
			_ = outputs.Set(name, value)
		}
		var results []any
		for _, r := range rows {
			result, err := needResult(r)
			if err != nil {
				return nil, err
			}
			results = append(results, result)
		}
		_ = out.Set(key, newDict("result", worstResultAny(results), "outputs", outputs))
	}
	return out, nil
}

// JobNeeds：一个作业的 needs 上下文（见 MergedNeeds）。由作业级 uses 展开出来的作业只看它在被调用的
// 工作流内部的依赖（复用块里的 own_needs），键是那些作业在那个文件里写的 id（needs.build，与 github.job 取
// called_job_id 是同一个道理），不带调用方的名字。
func JobNeeds(job *Job, context *Dict) (*Dict, error) {
	if job.Reuse == nil {
		return MergedNeeds(job.Needs, job.Calls, context)
	}
	merged, err := MergedNeeds(strList(dGet(job.Reuse, "own_needs")), job.Calls, context)
	if err != nil {
		return nil, err
	}
	// 这个作业的键是「<它所在的被调用的工作流的名字空间>/<它自己的 id>」：同一个名字空间下的键去掉前缀
	jobID := pyStr(dGet(job.Reuse, "job_id"))
	namespace := job.Key[:len(job.Key)-len(jobID)-1] + "/"
	out := NewDict()
	for i, key := range merged.keys {
		text := pyStr(key)
		if !strings.HasPrefix(text, namespace) {
			return nil, raised("AssertionError", "%s %s %s", pyRepr(job.Key), pyRepr(namespace), pyStr(merged))
		}
		_ = out.Set(text[len(namespace):], merged.vals[i])
	}
	return out, nil
}

// withValue：with 的一个值在调用方的上下文里求出来：整个值是一个表达式时保留原来的类型。
// 求不出来 → WorkflowError（位置 + 原话）。
func withValue(raw any, scope *Dict, at string) (any, error) {
	text, ok := raw.(string)
	if !ok {
		return raw, nil
	}
	value, err := EvaluateTemplate(text, scope, Status{Success: true}, withRoots, nil)
	if err != nil {
		var ee *ExprError
		if errors.As(err, &ee) {
			return nil, wfErr("%s 求不出来：%s", at, ee.Msg)
		}
		return nil, err
	}
	return value, nil
}

// inputText：输入值转成文本：None 是空串，布尔是 true / false，数字按 format_number，其余 str()。
func inputText(value any) string {
	switch x := value.(type) {
	case nil:
		return ""
	case bool:
		if x {
			return "true"
		}
		return "false"
	case *big.Int, float64:
		return formatNumber(value)
	}
	return pyStr(value)
}

// rePyFloat：Python 的 float(文本) 认的写法（数字之间可以有下划线；inf / infinity / nan 不分大小写）。
var rePyFloat = regexp.MustCompile(
	`^[+-]?(?:(?:[0-9](?:_?[0-9])*)(?:\.[0-9](?:_?[0-9])*)?(?:[eE][+-]?[0-9](?:_?[0-9])*)?` +
		`|\.[0-9](?:_?[0-9])*(?:[eE][+-]?[0-9](?:_?[0-9])*)?|[iI][nN][fF](?:[iI][nN][iI][tT][yY])?|[nN][aA][nN])$`)

// pyFloatText：float(text)——写法不对时 ok 为假。
func pyFloatText(text string) (float64, bool) {
	if !rePyFloat.MatchString(text) {
		return 0, false
	}
	clean := strings.ReplaceAll(text, "_", "")
	switch strings.ToLower(clean) {
	case "nan", "+nan", "-nan":
		return exprNaN(), true
	}
	value, err := strconv.ParseFloat(clean, 64)
	if err != nil {
		if ne, ok := err.(*strconv.NumError); ok && ne.Err == strconv.ErrRange {
			return value, true // 超出范围的得 ±Inf（同 Python）
		}
		return 0, false
	}
	return value, true
}

// typedInput：输入的值按被调用的工作流声明的类型转换。
//
// 没传时用声明的默认值，没有默认值就是 false / 0 / 空串。
func typedInput(value any, decl *Dict, at string) (any, error) {
	kind := pyStr(dGet(decl, "type"))
	if value == nil {
		value = dGetDefault(decl, "default", callInputDefaults[kind])
	}
	switch kind {
	case "boolean":
		if text, ok := value.(string); ok {
			return py.Lower(py.Strip(text)) == "true", nil
		}
		return pyTruth(value), nil
	case "number":
		switch value.(type) {
		case bool:
			return pyInt(value)
		case *big.Int, float64:
			return value, nil
		}
		number, ok := pyFloatText(py.Strip(pyStr(value)))
		if !ok {
			return nil, inputNotWanted(at, kind)
		}
		if !math.IsNaN(number) && !math.IsInf(number, 0) && number == math.Trunc(number) {
			return pyInt(number)
		}
		return number, nil
	}
	return inputText(value), nil
}

// inputNotWanted：_typed_input 的 ValueError 分支——值转不成声明的类型。
func inputNotWanted(at, kind string) error {
	wanted := map[string]string{"number": "数字", "string": "字符串", "boolean": "true / false"}[kind]
	return wfErr("%s 的值要是%s（被调用的工作流把它声明成了 %s）", at, wanted, kind)
}

// resolveReuse：复用块逐层求值（从最外层的调用方到这个作业），给出这个作业的 inputs 上下文与
// 密钥别名。
//
// 每一层：调用方作业的 if 不放行 → (nil, nil)，它展开出来的作业都不运行；with 在调用方的上下文里求值，求出来
// 的值是下一层的 inputs。密钥别名：这个作业里引用的每个 secrets.<名字> 在 Runner 上实际取哪个仓库密钥
// （{"secret": 名字}），或者是个不保密的定值（{"value": 值}）。表达式求不出来 → WorkflowError。
// variables 是触发构建的仓库的变量（nil = 没有）：被调用的工作流用的是调用方仓库的变量（同 GitHub）。
func resolveReuse(job *Job, context, github, inputs *Dict, cancelling bool, variables *Dict) (*Dict, *Dict, error) {
	var chain []*Dict
	for block := job.Reuse; block != nil; block = optDict(dGet(block, "outer")) {
		chain = append(chain, block)
	}
	// 由外到内：最外层的调用方在前
	for i, j := 0, len(chain)-1; i < j; i, j = i+1, j-1 {
		chain[i], chain[j] = chain[j], chain[i]
	}
	var scopes []*Dict
	for _, item := range chain {
		caller := dGet(item, "caller").(*Dict)
		at := "jobs." + pyStr(dGet(caller, "key"))
		callerNeeds, err := MergedNeeds(strList(dGet(caller, "needs")), optDict(dGet(caller, "calls")), context)
		if err != nil {
			return nil, nil, err
		}
		allowed, err := conditionAllows(dGet(caller, "if"), github, callerNeeds, inputs, cancelling, variables)
		if err != nil {
			var ee *ExprError
			if errors.As(err, &ee) {
				return nil, nil, wfErr("%s.if 求不出来：%s", at, ee.Msg)
			}
			return nil, nil, err
		}
		if !allowed {
			return nil, nil, nil
		}
		rawInputs := dGet(item, "inputs").(*Dict)
		scope := newDict(
			"github", github,
			"needs", callerNeeds,
			"strategy", dGet(caller, "strategy"),
			"matrix", dGet(caller, "matrix"),
			"inputs", inputs,
			"vars", varsContext(rawInputs.vals, variables),
		)
		scopes = append(scopes, scope)
		values := make([]any, len(rawInputs.keys))
		index := map[string]int{}
		for i, name := range rawInputs.keys {
			value, err := withValue(rawInputs.vals[i], scope, at+".with."+pyStr(name))
			if err != nil {
				return nil, nil, err
			}
			values[i] = value
			index[pyStr(name)] = i
		}
		next := NewDict()
		types := dGet(item, "types").(*Dict)
		for i, name := range types.keys {
			var given any
			if idx, ok := index[pyStr(name)]; ok {
				given = values[idx]
			}
			converted, err := typedInput(given, types.vals[i].(*Dict), at+".with."+pyStr(name))
			if err != nil {
				return nil, nil, err
			}
			_ = next.Set(name, converted)
		}
		inputs = next
	}
	aliases := NewDict()
	refs := secretRefs(job)
	for _, item := range refs.vals {
		name := item.(string)
		target, hit := name, (*Dict)(nil)
		// 由内到外：这个名字先按最里一层的映射找，找到「改名」就到再外一层去找
		for i := len(chain) - 1; i >= 0; i-- {
			mapping := dGet(chain[i], "secrets")
			if text, ok := mapping.(string); ok && text == "inherit" {
				continue
			}
			passed, found := "", false
			for _, k := range mapping.(*Dict).keys {
				if py.Lower(pyStr(k)) == py.Lower(target) {
					passed, found = pyStr(k), true
					break
				}
			}
			if !found {
				// 声明了、调用方没传：取到空串
				hit = newDict("value", "")
				break
			}
			value := dGet(mapping.(*Dict), passed)
			if rename, ok := secretRename(value); ok {
				target = rename
				continue
			}
			at := "jobs." + pyStr(dGet(dGet(chain[i], "caller").(*Dict), "key")) + ".secrets." + passed
			resolved, err := withValue(value, scopes[i], at)
			if err != nil {
				return nil, nil, err
			}
			hit = newDict("value", inputText(resolved))
			break
		}
		if hit == nil {
			hit = newDict("secret", target)
		}
		_ = aliases.Set(name, hit)
	}
	return inputs, aliases, nil
}

// AdmitJob：调度闸门：这个作业放不放行；放行时它用的 inputs 上下文、密钥别名的映射一并给出。
//
// 返回 (放不放行, inputs 上下文, 密钥别名)。普通作业的 inputs 就是这次运行的输入、没有别名；由作业级 uses
// 展开出来的作业，inputs 是调用方 with 求出来的值（resolveReuse）。表达式求不出来 → WorkflowError（message
// 原样进作业的 error）。
// variables 是触发构建的仓库的变量（nil = 没有）：作业级 if 与调用方的 if、with 里引用的 vars 取它。
func AdmitJob(job *Job, context, github, inputs *Dict, cancelling bool, variables *Dict) (bool, *Dict, *Dict, error) {
	needs, err := JobNeeds(job, context)
	if err != nil {
		return false, nil, nil, err
	}
	jobInputs := inputs
	var aliases *Dict
	if job.Reuse != nil {
		jobInputs, aliases, err = resolveReuse(job, context, github, inputs, cancelling, variables)
		if err != nil {
			return false, nil, nil, err
		}
		if jobInputs == nil {
			return false, NewDict(), nil, nil
		}
	}
	runs, err := JobRuns(job, github, needs, jobInputs, cancelling, variables)
	if err != nil {
		return false, nil, nil, err
	}
	return runs, jobInputs, aliases, nil
}
