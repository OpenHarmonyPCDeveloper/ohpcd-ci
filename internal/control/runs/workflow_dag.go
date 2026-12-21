package runs

// 矩阵引用的扫描、依赖图检查、作业排序、作业级条件的编译期校验。

import (
	"errors"
	"sort"
	"strings"

	"github.com/OpenHarmonyPCDeveloper/ohpcd-kernel/py"
)

// matchMatrixRef：从 rs[i] 起试配 _MATRIX_REF（\$\{\{\s*matrix\.([A-Za-z_][A-Za-z0-9_\-]*)\s*\}\}）。
// 标识符与两边的空白都是「能取多长取多长」，而且没有回溯的余地（标识符的字符既不是空白也不是
// 花括号），所以手写扫描与正则的结果一致。
func matchMatrixRef(rs []rune, i int) (axis string, next int, ok bool) {
	if i+2 >= len(rs) || rs[i] != '$' || rs[i+1] != '{' || rs[i+2] != '{' {
		return "", 0, false
	}
	j := i + 3
	for j < len(rs) && py.IsSpace(rs[j]) {
		j++
	}
	const prefix = "matrix."
	if j+len(prefix) > len(rs) || string(rs[j:j+len(prefix)]) != prefix {
		return "", 0, false
	}
	j += len(prefix)
	if j >= len(rs) {
		return "", 0, false
	}
	if c := rs[j]; c != '_' && !isASCIILetter(c) {
		return "", 0, false
	}
	start := j
	j++
	for j < len(rs) {
		c := rs[j]
		if !isASCIILetter(c) && !isASCIIDigit(c) && c != '_' && c != '-' {
			break
		}
		j++
	}
	axis = string(rs[start:j])
	for j < len(rs) && py.IsSpace(rs[j]) {
		j++
	}
	if j+1 < len(rs) && rs[j] == '}' && rs[j+1] == '}' {
		return axis, j + 2, true
	}
	return "", 0, false
}

// replaceMatrixRefs：re.sub 那一步——从左到右找出字符串里的 ${{ matrix.轴 }}，每一处换成 use(轴)
// 给的文字，其余原样。
func replaceMatrixRefs(s string, use func(axis string) (string, error)) (string, error) {
	rs := []rune(s)
	var b strings.Builder
	i := 0
	for i < len(rs) {
		if rs[i] == '$' {
			if axis, next, ok := matchMatrixRef(rs, i); ok {
				rep, err := use(axis)
				if err != nil {
					return "", err
				}
				b.WriteString(rep)
				i = next
				continue
			}
		}
		b.WriteRune(rs[i])
		i++
	}
	return b.String(), nil
}

// matrixWholeRef：_MATRIX_REF.fullmatch(text)。
func matrixWholeRef(text string) (string, bool) {
	rs := []rune(text)
	if len(rs) == 0 {
		return "", false
	}
	axis, next, ok := matchMatrixRef(rs, 0)
	if !ok || next != len(rs) {
		return "", false
	}
	return axis, true
}

// matrixSub：_MATRIX_REF.sub(lambda m: _render(pick(m.group(1), at)), value)。
func matrixSub(s, at string, pick func(axis, where string) (any, error)) (string, error) {
	return replaceMatrixRefs(s, func(axis string) (string, error) {
		v, err := pick(axis, at)
		if err != nil {
			return "", err
		}
		return render(v), nil
	})
}

// checkDAG：needs 引用的作业都要存在、不能依赖自己、不能成环。
func checkDAG(jobs []*Job) error {
	keys := map[string]bool{}
	for _, j := range jobs {
		keys[j.Key] = true
	}
	for _, j := range jobs {
		for _, need := range j.Needs {
			if !keys[need] {
				return wfErr("jobs.%s.needs 引用了不存在的作业 %s", j.Key, py.ReprStr(need))
			}
			if need == j.Key {
				return wfErr("jobs.%s 依赖自己", j.Key)
			}
		}
	}
	// Kahn：有环则剩下的就是环上的点
	var order []string
	dependents := map[string]map[string]bool{}
	indegree := map[string]int{}
	for _, j := range jobs {
		if _, ok := dependents[j.Key]; !ok {
			dependents[j.Key] = map[string]bool{}
			order = append(order, j.Key)
		}
	}
	for _, j := range jobs {
		for _, need := range j.Needs {
			if !dependents[need][j.Key] {
				dependents[need][j.Key] = true
				indegree[j.Key]++
			}
		}
	}
	ready := make([]string, 0, len(order))
	for _, k := range order {
		if indegree[k] == 0 {
			ready = append(ready, k)
		}
	}
	seen := 0
	for len(ready) > 0 {
		k := ready[len(ready)-1]
		ready = ready[:len(ready)-1]
		seen++
		for dep := range dependents[k] {
			indegree[dep]--
			if indegree[dep] == 0 {
				ready = append(ready, dep)
			}
		}
	}
	if seen != len(order) {
		var cyclic []string
		for _, k := range order {
			if indegree[k] > 0 {
				cyclic = append(cyclic, k)
			}
		}
		sort.Strings(cyclic)
		return wfErr("needs 成环：%s", strings.Join(cyclic, ", "))
	}
	return nil
}

// OrderedJobs：按工作流文件里的顺序排好的作业列表；被依赖的作业一定排在依赖它的作业前面。
//
// 每一轮取文件里最靠前的、依赖都已排好的作业。文件顺序与依赖不冲突时（绝大多数工作流）结果就是
// 文件顺序，构建页上的作业列表与 GitHub 一致；把被依赖的作业写在后面时，它仍会排到前面。
// 与 GitHub 仍不同的情况只有这一种：GitHub 的列表始终是文件顺序，不管依赖。
//
// run_jobs.position 的来源。成环、依赖不存在的作业在编译阶段已经拒绝；真碰到时剩下的按文件
// 顺序接在后面，不在这里做循环。
func OrderedJobs(jobs []*Job) []*Job {
	needs := map[string][]string{}
	total := map[string]int{}
	for _, job := range jobs {
		if _, ok := needs[job.Key]; !ok {
			needs[job.Key] = job.Needs
		}
		total[job.Key]++
	}
	// 一个依赖要等它指向的作业的全部矩阵组合都排好才算满足（矩阵作业共用一个键，名字各不相同）；
	// 依赖指向不存在的作业时编译阶段已经拒绝，这里当作满足
	placed := map[string]int{}
	remaining := append([]*Job(nil), jobs...)
	ordered := make([]*Job, 0, len(jobs))
	for len(remaining) > 0 {
		pick := -1
		for index, job := range remaining {
			if depsPlaced(needs[job.Key], placed, total) {
				pick = index
				break
			}
		}
		if pick < 0 {
			ordered = append(ordered, remaining...)
			break
		}
		ordered = append(ordered, remaining[pick])
		remaining = append(remaining[:pick], remaining[pick+1:]...)
		placed[ordered[len(ordered)-1].Key]++
	}
	return ordered
}

// depsPlaced：这些依赖指向的作业是不是都已排好（每个键排好的行数等于它的总行数）。
func depsPlaced(needs []string, placed, total map[string]int) bool {
	for _, name := range needs {
		if placed[name] != total[name] {
			return false
		}
	}
	return true
}

// validateCondition：编译期能查的先查：语法、上下文根、函数名。取值留到调度时。
func validateCondition(condition any, at string) error {
	node, err := ParseCondition(condition)
	if err != nil {
		return conditionError(at, err)
	}
	if err := Validate(node, JobConditionRoots); err != nil {
		return conditionError(at, err)
	}
	return nil
}

// conditionError：ExprError → WorkflowError（位置前缀 + 原话）。
func conditionError(at string, err error) error {
	var ee *ExprError
	if errors.As(err, &ee) {
		return wfErr("%s：%s", at, ee.Msg)
	}
	return err
}
