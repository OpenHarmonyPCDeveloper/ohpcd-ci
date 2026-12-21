package runs

// 矩阵展开与依赖图。

import (
	"fmt"
	"strings"
)

// 矩阵展开的组合数上限。Python 版没有上限（轴多、取值多的矩阵会吃光内存后被杀）；这里直接报错。
// 已知差别，记在 README 里。
const maxMatrixCombos = 1_000_000

// matrixCombo：_expand_matrix 的一个结果——(显示名, 矩阵取值)。
type matrixCombo struct {
	display string
	combo   *Dict
}

// expandMatrix：strategy.matrix → [(显示名, 矩阵取值)]；没有 strategy 就是作业自己这一条。
//
// 顺序与 Actions 一致：先按轴做笛卡尔积，再 exclude，最后 include——include 可以加回被 exclude 的组合。
// include 的规则：不含任何「与原轴取值冲突」的键值 → 并入每个兼容组合；否则作为新的独立组合。
func expandMatrix(key string, name any, strategy any) ([]matrixCombo, error) {
	if strategy == nil {
		if name == nil {
			return []matrixCombo{{key, NewDict()}}, nil
		}
		title, err := display(name, NewDict(), key)
		if err != nil {
			return nil, err
		}
		return []matrixCombo{{title, NewDict()}}, nil
	}
	at := "jobs." + key + ".strategy"
	sd, ok := strategy.(*Dict)
	if !ok {
		return nil, wfErr("%s 必须是映射", at)
	}
	if unknown := unknownKeys(sd, strategyKeys); len(unknown) > 0 {
		return nil, wfErr("%s 不认识的键：%s", at, joinSortedStr(unknown))
	}
	matrix, ok := dGet(sd, "matrix").(*Dict)
	if !ok {
		return nil, wfErr("%s.matrix 必须是映射", at)
	}
	include := dGetDefault(matrix, "include", &List{})
	exclude := dGetDefault(matrix, "exclude", &List{})
	incList, incIsList := include.(*List)
	excList, excIsList := exclude.(*List)
	if !incIsList || !excIsList {
		return nil, wfErr("%s.matrix 的 include / exclude 必须是数组", at)
	}
	for _, x := range append(append([]any{}, incList.Items...), excList.Items...) {
		if !isDict(x) {
			return nil, wfErr("%s.matrix 的 include / exclude 里每一项都必须是映射", at)
		}
	}
	var axisNames []string
	var axisValues [][]any
	for i, axis := range matrix.keys {
		if s, ok := axis.(string); ok && (s == "include" || s == "exclude") {
			continue
		}
		name, isStr := axis.(string)
		if !isStr || !reJobKey.FullMatch(name) {
			return nil, wfErr("%s.matrix 的轴名不合法：%s", at, pyRepr(axis))
		}
		values, ok := matrix.vals[i].(*List)
		if !ok || len(values.Items) == 0 {
			return nil, wfErr("%s.matrix.%s 必须是非空数组", at, name)
		}
		vals := make([]any, 0, len(values.Items))
		for j, v := range values.Items {
			sv, err := scalar(v, fmt.Sprintf("%s.matrix.%s[%d]", at, name, j+1))
			if err != nil {
				return nil, err
			}
			vals = append(vals, sv)
		}
		axisNames = append(axisNames, name)
		axisValues = append(axisValues, vals)
	}
	// 只有 include 的矩阵：每个 include 就是一个独立组合，没有「空组合」可以并入
	combos, err := product(axisNames, axisValues)
	if err != nil {
		return nil, err
	}
	for _, ex := range excList.Items {
		exd := ex.(*Dict)
		var kept []*Dict
		for _, c := range combos {
			hit := true
			for i, k := range exd.keys {
				if !pyEq(c.Get(k), exd.vals[i]) {
					hit = false
					break
				}
			}
			if !hit {
				kept = append(kept, c)
			}
		}
		combos = kept
	}
	axisSet := map[string]bool{}
	for _, n := range axisNames {
		axisSet[n] = true
	}
	var added []*Dict
	for _, inc := range incList.Items {
		incd := inc.(*Dict)
		var compatible []*Dict
		for _, c := range combos {
			ok := true
			for i, k := range incd.keys {
				if ks, isStr := k.(string); !isStr || !axisSet[ks] {
					continue
				}
				if !pyEq(c.Get(k), incd.vals[i]) {
					ok = false
					break
				}
			}
			if ok {
				compatible = append(compatible, c)
			}
		}
		if len(compatible) > 0 {
			for _, c := range compatible {
				if err := c.Update(incd); err != nil {
					return nil, err
				}
			}
		} else {
			added = append(added, incd.Copy())
		}
	}
	combos = append(combos, added...)
	out := make([]matrixCombo, 0, len(combos))
	for _, combo := range combos {
		title, err := display(name, combo, key)
		if err != nil {
			return nil, err
		}
		out = append(out, matrixCombo{title, combo})
	}
	return out, nil
}

// product：_product——矩阵各轴取值的笛卡尔积，每个组合是一个 {轴: 取值}（最后一根轴变得最快，
// 同 itertools.product）。没有轴就没有组合。
func product(names []string, values [][]any) ([]*Dict, error) {
	if len(names) == 0 {
		return nil, nil
	}
	total := 1
	for _, vs := range values {
		total *= len(vs)
		if total > maxMatrixCombos {
			return nil, raised("MemoryError", "矩阵展开后的组合数超过 %d", maxMatrixCombos)
		}
	}
	out := make([]*Dict, 0, total)
	idx := make([]int, len(names))
	for {
		d := NewDict()
		for i, n := range names {
			_ = d.Set(n, values[i][idx[i]])
		}
		out = append(out, d)
		k := len(names) - 1
		for k >= 0 {
			idx[k]++
			if idx[k] < len(values[k]) {
				break
			}
			idx[k] = 0
			k--
		}
		if k < 0 {
			break
		}
	}
	return out, nil
}

// display：作业的显示名（GitHub 的 job name）：没写 name 就是「id (取值, 取值)」；写了就把里面的
// ${{ matrix.轴 }} 换成该组合的取值。还剩别的表达式 = 不在子集内。name 为 nil 表示没写。
func display(name any, combo *Dict, key string) (string, error) {
	base := key
	if name != nil {
		var err error
		base, err = replaceMatrixRefs(name.(string), func(axis string) (string, error) {
			if !combo.Has(axis) {
				return "", wfErr("jobs.%s.name 引用了矩阵里没有的轴 matrix.%s", key, axis)
			}
			return render(combo.Get(axis)), nil
		})
		if err != nil {
			return "", err
		}
		if strings.Contains(base, "${{") {
			// Python 那边这条文案写在 f-string 里，{{ / }} 输出成单个花括号
			return "", wfErr("jobs.%s.name 里有不认识的表达式（只支持 ${ matrix.轴 }）", key)
		}
		if combo.Len() == 0 {
			return base, nil
		}
	}
	parts := make([]string, 0, combo.Len())
	for _, v := range combo.vals {
		parts = append(parts, render(v))
	}
	if len(parts) == 0 {
		return base, nil
	}
	return base + " (" + strings.Join(parts, ", ") + ")", nil
}
