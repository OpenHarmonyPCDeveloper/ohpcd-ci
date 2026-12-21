package runs

// workflow_dispatch：手动触发的声明。
//
// 列出工作流 / 手动触发之前，控制面要读出「这个 workflow 能不能手动触发、要填哪些输入」。只看 `on` 与
// `name`，不编译作业——作业写得合不合规矩是建 run 时的事，不影响「能不能手动触发」。声明不合法（inputs
// 不是映射、输入名不合法、type 不认识、choice 没有 options、default 与 type 不符……）一律 WorkflowError
// 并写明位置：这样的文件即使强制触发，run 也跑不对，所以列表接口按「不能手动触发 + error」展示。

import (
	"encoding/json"
	"math"
	"math/big"

	"github.com/OpenHarmonyPCDeveloper/ohpcd-kernel/py"
)

// DispatchInputTypes：workflow_dispatch 的输入类型（GitHub 的五种）；不在这个表里的 type 一律不认。
var DispatchInputTypes = []string{"string", "boolean", "choice", "number", "environment"}

var dispatchInputKeys = keySet("description", "required", "default", "type", "options")

// DispatchInput：`on.workflow_dispatch.inputs.<名>` 的声明。Default 是 YAML 值模型里的值（nil / str / bool /
// int / float）；Options 只在 choice 时有值（其余是 nil）。
type DispatchInput struct {
	Name        string
	Description *string
	Required    bool
	Default     any
	Type        string
	Options     []string
}

// ToDict：六个键固定都在、顺序固定；值是 JSON 形状（整数是 json.Number、浮点是 float64）；
// 接口应答与金样对照都按这个写法。
func (d *DispatchInput) ToDict() *py.OD {
	var options any
	if d.Options != nil {
		items := make([]any, len(d.Options))
		for i, o := range d.Options {
			items[i] = o
		}
		options = items
	}
	var description any
	if d.Description != nil {
		description = *d.Description
	}
	return py.NewOD("name", d.Name, "description", description, "required", d.Required,
		"default", scalarJSON(d.Default), "type", d.Type, "options", options)
}

// scalarJSON：声明里的缺省值（值模型的标量）→ JSON 形状：整数写成 json.Number（位数不限），其余原样。
// 只可能是 nil / str / bool / int / float——别的类型进不了声明（_dispatch_default 已经挡掉）。
func scalarJSON(v any) any {
	if n, ok := v.(*big.Int); ok {
		return json.Number(n.String())
	}
	return v
}

// ManualDispatch：manual_dispatch——这个 workflow 能不能手动触发、要填哪些输入：(on: 里有没有
// workflow_dispatch, inputs 的声明)。没写 inputs 就是空表。doc 是 PyYAML 读出来的顶层映射。
func ManualDispatch(doc *Dict) (bool, []*DispatchInput, error) {
	doc, err := NormalizeOn(doc)
	if err != nil {
		return false, nil, err
	}
	if !dHas(doc, "on") {
		return false, nil, wfErr("缺 on（触发事件）")
	}
	name := dGet(doc, "name")
	if name != nil && !isStr(name) {
		return false, nil, wfErr("name 必须是字符串")
	}
	on := dGet(doc, "on")
	// 触发判定与建 run 走同一个函数：这里说「不触发」的，接入层送事件来时也不会建 run
	triggered, _, err := MatchEvent(on, newDict("name", "workflow_dispatch"))
	if err != nil {
		return false, nil, err
	}
	if !triggered {
		return false, nil, nil
	}
	var spec any
	if od, ok := on.(*Dict); ok {
		spec = od.Get("workflow_dispatch")
	}
	var inputs any
	// 一个事件名下可以写一组配置：取第一个带 inputs 的那一项
	if list, ok := spec.(*List); ok {
		for _, one := range list.Items {
			if d, isDict := one.(*Dict); isDict && dHas(d, "inputs") {
				inputs = dGet(d, "inputs")
				break
			}
		}
	} else if d, ok := spec.(*Dict); ok && dHas(d, "inputs") {
		inputs = dGet(d, "inputs")
	}
	declared, err := dispatchInputs(inputs, "on.workflow_dispatch.inputs")
	if err != nil {
		return false, nil, err
	}
	return true, declared, nil
}

// dispatchInputs：_dispatch_inputs——`on.workflow_dispatch.inputs` → 按文件里的顺序排好的声明列表；没写就是空列表。
func dispatchInputs(value any, at string) ([]*DispatchInput, error) {
	if value == nil {
		return nil, nil
	}
	d, ok := value.(*Dict)
	if !ok {
		return nil, wfErr("%s 必须是映射", at)
	}
	var out []*DispatchInput
	for i, rawKey := range d.keys {
		raw := d.vals[i]
		key := pyStr(rawKey)
		if !reJobKey.FullMatch(key) {
			return nil, wfErr("%s 的输入名不合法：%s", at, py.ReprStr(key))
		}
		where := at + "." + key
		declared := any(NewDict())
		if raw != nil {
			declared = raw
		}
		dd, ok := declared.(*Dict)
		if !ok {
			return nil, wfErr("%s 必须是映射", where)
		}
		if unknown := unknownKeys(dd, dispatchInputKeys); len(unknown) > 0 {
			return nil, wfErr("%s 不认识的键：%s", where, joinSortedStr(unknown))
		}
		description := dGet(dd, "description")
		if description != nil && !isStr(description) {
			return nil, wfErr("%s.description 必须是字符串", where)
		}
		required := dGetDefault(dd, "required", false)
		if _, isBool := required.(bool); !isBool {
			return nil, wfErr("%s.required 必须是 true / false", where)
		}
		kind := dGetDefault(dd, "type", "string")
		if !dispatchTypeKnown(kind) {
			return nil, wfErr("%s.type 必须是 %s 之一", where, dispatchTypesRepr)
		}
		kindName := kind.(string)
		options, err := dispatchOptions(dd, kindName, where)
		if err != nil {
			return nil, err
		}
		defaultValue, err := dispatchDefault(dd, kindName, options, where)
		if err != nil {
			return nil, err
		}
		var described *string
		if s, isStr := description.(string); isStr {
			described = &s
		}
		out = append(out, &DispatchInput{
			Name:        key,
			Description: described,
			Required:    required.(bool),
			Default:     defaultValue,
			Type:        kindName,
			Options:     options,
		})
	}
	return out, nil
}

// dispatchTypesRepr：五种输入类型的列表（方括号、单引号的写法）——报错文案里原样列出。
const dispatchTypesRepr = "['string', 'boolean', 'choice', 'number', 'environment']"

// dispatchTypeKnown：kind 在不在 DISPATCH_INPUT_TYPES 里——按宽松的 == 比。
func dispatchTypeKnown(kind any) bool {
	for _, t := range DispatchInputTypes {
		if pyEq(kind, t) {
			return true
		}
	}
	return false
}

// dispatchOptions：_dispatch_options——choice 的选项（非空、都是非空字符串）；别的类型不许写 options。
func dispatchOptions(declared *Dict, kind, where string) ([]string, error) {
	if kind != "choice" {
		if dHas(declared, "options") {
			return nil, wfErr("%s.options 只用于 type: choice", where)
		}
		return nil, nil
	}
	options := dGet(declared, "options")
	list, ok := options.(*List)
	if !ok || len(list.Items) == 0 {
		return nil, wfErr("%s.options 必须是非空的选项数组（type: choice 必须给）", where)
	}
	out := make([]string, 0, len(list.Items))
	for _, o := range list.Items {
		s, isStr := o.(string)
		if !isStr || py.Strip(s) == "" {
			return nil, wfErr("%s.options 必须是非空的选项数组（type: choice 必须给）", where)
		}
		out = append(out, s)
	}
	return out, nil
}

// dispatchDefault：_dispatch_default——缺省值要能当成这种类型的值用：string / choice / environment 是字符串，
// boolean 是布尔，number 是数字；choice 的缺省值还得是选项之一。
func dispatchDefault(declared *Dict, kind string, options []string, where string) (any, error) {
	defaultValue := dGet(declared, "default")
	if defaultValue == nil {
		return nil, nil
	}
	var ok bool
	switch kind {
	case "string", "choice", "environment":
		ok = isStr(defaultValue)
	case "boolean":
		_, ok = defaultValue.(bool)
	default:
		// 数字：布尔不算（YAML 里 true 不是数字），NaN / Infinity 也不算
		switch x := defaultValue.(type) {
		case *big.Int:
			// 整数放不进浮点范围：OverflowError，不接住
			if !bigFitsFloat(x) {
				return nil, raised("OverflowError", "int too large to convert to float")
			}
			ok = true
		case float64:
			ok = !math.IsNaN(x) && !math.IsInf(x, 0)
		}
	}
	if !ok || (options != nil && !containsString(options, pyStr(defaultValue))) {
		return nil, wfErr("%s.default 与 type: %s 不符", where, kind)
	}
	return defaultValue, nil
}

// bigFitsFloat：整数能不能转成有限的浮点（math.isfinite 对整数的那一步）：绝对值不到
// 2^1024 - 2^970 的转成 float64 还是有限值，从那儿起向偶数舍入就落到 2^1024（溢出）。
func bigFitsFloat(n *big.Int) bool {
	limit := new(big.Int).Sub(new(big.Int).Lsh(big.NewInt(1), 1024), new(big.Int).Lsh(big.NewInt(1), 970))
	return new(big.Int).Abs(n).Cmp(limit) < 0
}
