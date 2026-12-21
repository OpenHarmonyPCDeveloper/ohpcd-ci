package runs

// 作业级 uses 编译期的收尾：依赖调用方作业的作业，改为依赖它展开出来的叶子作业。

import "strings"

// relink：依赖里的调用方作业换成它展开出来的叶子作业，并记下「这几个叶子作业合起来是调用方作业 x」。
//
// needs 里有调用方作业（在 table 里）时：那些依赖换成 table 里的叶子作业（去重、按第一次出现的先后），calls
// 加上这几个调用方作业；一个都没有时原样返回 calls。
func relink(needs []string, calls *Dict, table map[string]*Dict) ([]string, *Dict, error) {
	hit := false
	for _, n := range needs {
		if _, ok := table[n]; ok {
			hit = true
			break
		}
	}
	if !hit {
		return needs, calls, nil
	}
	var out []string
	mine := NewDict()
	if calls != nil {
		mine = calls.Copy()
	}
	for _, n := range needs {
		if entry, ok := table[n]; ok {
			_ = mine.Set(n, entry)
			for _, k := range strList(dGet(entry, "jobs")) {
				if !containsString(out, k) {
					out = append(out, k)
				}
			}
		} else if !containsString(out, n) {
			out = append(out, n)
		}
	}
	return out, mine, nil
}

// blockAt：复用块从外往里数第 level 层（0 = 最外层的调用方）。不是复用作业、或没有那么深 → nil。
func blockAt(job *Job, level int) *Dict {
	block := job.Reuse
	for i := 0; i < level; i++ {
		if block == nil {
			return nil
		}
		block = optDict(dGet(block, "outer"))
	}
	return block
}

// outputSources：被调用的工作流声明的输出 = 「作业 jobID 的输出 name」→ 哪些叶子作业的哪个
// 输出（叶子作业的键，输出名）。
//
// jobID 自己也是调用另一个工作流的作业时（嵌套），它的输出就是那个被调用的工作流声明的输出（GitHub：调用方
// 作业的输出 = 被调用的工作流的 outputs）：到再里面一层去找。
func outputSources(members []*Job, level int, jobID, name string) ([]string, string) {
	var picks []*Job
	for _, job := range members {
		if b := blockAt(job, level); b != nil && pyEq(dGet(b, "job_id"), jobID) {
			picks = append(picks, job)
		}
	}
	if len(picks) == 0 {
		return nil, name
	}
	deeper := blockAt(picks[0], level+1)
	if deeper != nil {
		pick := optDict(dGet(dGet(deeper, "outputs").(*Dict), name))
		if pick == nil {
			return nil, name
		}
		return outputSources(picks, level+1, pyStr(dGet(pick, "job")), pyStr(dGet(pick, "name")))
	}
	keys := make([]string, 0, len(picks))
	for _, job := range picks {
		keys = append(keys, job.Key)
	}
	return keys, name
}

// rootBlockOf：linkCallers 里的小工具——复用作业最外层的复用块（普通作业 nil）。
func rootBlockOf(job *Job) *Dict {
	block := job.Reuse
	for block != nil && dGet(block, "outer") != nil {
		block = dGet(block, "outer").(*Dict)
	}
	return block
}

// linkCallers：依赖调用方作业的作业，改为依赖它展开出来的叶子作业（被调用工作流里没有别的作业
// 依赖的那些）。
//
// 同时记下「这几个叶子作业合起来是调用方作业 x」（Job.Calls，以及复用块里调用方的 calls）：调度时
// needs.x 的结果与输出从这里合成（MergedNeeds）。
func linkCallers(jobs []*Job) ([]*Job, error) {
	// 按调用方作业分组（矩阵调用方的各个组合并在一起）：下游的 needs.<调用方> 是一个，结果取所有
	// 组合里最差的，输出取最后一个成功的组合
	groups := map[string][]*Job{}
	var order []string
	for _, job := range jobs {
		root := rootBlockOf(job)
		if root == nil {
			continue
		}
		key := pyStr(dGet(dGet(root, "caller").(*Dict), "key"))
		if i := strings.Index(key, "["); i >= 0 {
			key = key[:i]
		}
		if _, ok := groups[key]; !ok {
			order = append(order, key)
		}
		groups[key] = append(groups[key], job)
	}
	if len(groups) == 0 {
		return jobs, nil
	}
	table := map[string]*Dict{}
	for _, key := range order {
		members := groups[key]
		wanted := map[string]bool{}
		for _, job := range members {
			for _, n := range job.Needs {
				wanted[n] = true
			}
		}
		outputs := NewDict()
		declared := dGet(rootBlockOf(members[0]), "outputs").(*Dict)
		for i, name := range declared.keys {
			pick := declared.vals[i].(*Dict)
			sources, sourceName := outputSources(members, 0, pyStr(dGet(pick, "job")), pyStr(dGet(pick, "name")))
			_ = outputs.Set(name, newDict("name", sourceName, "jobs", strListValue(sources)))
		}
		var leaves []string
		for _, job := range members {
			if !wanted[job.Key] {
				leaves = append(leaves, job.Key)
			}
		}
		table[key] = newDict("jobs", strListValue(leaves), "outputs", outputs)
	}
	out := make([]*Job, 0, len(jobs))
	for _, job := range jobs {
		if job.Reuse != nil {
			// 调度先后按作业自己的 needs（根作业 = 调用方的依赖）；调用方的 needs / calls 另记在
			// 复用块里（求调用方的 if、给下游合成 needs.<调用方> 时用）
			needs, _, err := relink(job.Needs, nil, table)
			if err != nil {
				return nil, err
			}
			caller := dGet(job.Reuse, "caller").(*Dict)
			callerNeeds := strList(dGet(caller, "needs"))
			relinkedNeeds, callerCalls, err := relink(callerNeeds, optDict(dGet(caller, "calls")), table)
			if err != nil {
				return nil, err
			}
			if sameStrings(needs, job.Needs) && sameStrings(relinkedNeeds, callerNeeds) {
				out = append(out, job)
				continue
			}
			relinked := caller.Copy()
			_ = relinked.Set("needs", strListValue(relinkedNeeds))
			_ = relinked.Set("calls", callerCalls)
			reuse := job.Reuse.Copy()
			_ = reuse.Set("caller", relinked)
			moved := *job
			moved.Needs, moved.Reuse = needs, reuse
			out = append(out, &moved)
			continue
		}
		needs, calls, err := relink(job.Needs, job.Calls, table)
		if err != nil {
			return nil, err
		}
		if sameStrings(needs, job.Needs) {
			out = append(out, job)
			continue
		}
		moved := *job
		moved.Needs, moved.Calls = needs, calls
		out = append(out, &moved)
	}
	return out, nil
}

// OuterCaller：复用作业最外层的调用方——顶层工作流里那个写了 uses 的作业（矩阵调用方是其中一个
// 组合）。
//
// 返回复用块里调用方的那一部分：键（jobs.<id> 里的 id，矩阵组合带 [序号]）、if、依赖、矩阵取值、strategy
// （fail-fast / job-index / job-total / max-parallel）。普通作业 → nil。
func OuterCaller(job *Job) *Dict {
	block := job.Reuse
	if block == nil {
		return nil
	}
	for dGet(block, "outer") != nil {
		block = dGet(block, "outer").(*Dict)
	}
	return dGet(block, "caller").(*Dict)
}

// sameStrings：两个字符串列表逐项相等（Python 的 tuple == tuple）。
func sameStrings(a, b []string) bool {
	if len(a) != len(b) {
		return false
	}
	for i := range a {
		if a[i] != b[i] {
			return false
		}
	}
	return true
}
