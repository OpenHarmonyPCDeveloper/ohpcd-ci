package runs

// 作业级 uses 编译期的后一半：调用方的 with / secrets 的写法校验，以及把被调用的工作流的作业展开成普通作业。

import (
	"errors"
	"strconv"

	"github.com/OpenHarmonyPCDeveloper/ohpcd-kernel/py"
)

// checkWithValue：_check_with_value——with 的值：字符串（可以带 ${{ }}）、数字、true / false。
func checkWithValue(value any, at string) error {
	if text, ok := value.(string); ok {
		if err := ValidateTemplate(text, withRoots); err != nil {
			return wfErr("%s：%s", at, exprMessage(err))
		}
		return nil
	}
	_, isBool := value.(bool)
	if value != nil && !isBool && !isExprNumber(value) {
		return wfErr("%s 必须是字符串、数字或 true / false", at)
	}
	return nil
}

// checkWith：_check_with——调用方的 with：传了没声明的输入、必填的输入没传（也没有默认值）→ WorkflowError。
// 返回 {输入名: 原值}。
func checkWith(value any, contract *callContract, at string) (*Dict, error) {
	raw := NewDict()
	if value != nil {
		d, ok := value.(*Dict)
		if !ok {
			return nil, wfErr("%s.with 必须是映射（输入名 → 值）", at)
		}
		raw = d
	}
	for i, rawName := range raw.keys {
		wat := at + ".with." + pyStr(rawName)
		if !contract.Inputs.Has(pyStr(rawName)) {
			return nil, wfErr("%s：被调用的工作流没有声明这个输入", wat)
		}
		if err := checkWithValue(raw.vals[i], wat); err != nil {
			return nil, err
		}
	}
	for i, name := range contract.Inputs.keys {
		decl, _ := contract.Inputs.vals[i].(*Dict)
		if pyTruth(dGet(decl, "required")) && !dHas(decl, "default") && !raw.Has(pyStr(name)) {
			return nil, wfErr("%s.with 缺少必填的输入 %s", at, pyStr(name))
		}
	}
	out := NewDict()
	for i, k := range raw.keys {
		_ = out.Set(pyStr(k), raw.vals[i])
	}
	return out, nil
}

// secretRename：_secret_rename——值是不是「一个密钥本身」（整个值就是一个 ${{ secrets.<名字> }}）→ 那个名字。
// 不是 → ok 为假。
func secretRename(value any) (string, bool) {
	text, ok := value.(string)
	if !ok {
		return "", false
	}
	parts, err := ParseTemplate(text)
	if err != nil {
		return "", false
	}
	if len(parts) != 1 || parts[0].Node == nil {
		return "", false
	}
	node := parts[0].Node
	if node.Kind == "prop" && len(node.Args) == 1 && node.Args[0].Kind == "ref" && node.Args[0].Root == "secrets" {
		return node.Name, true
	}
	return "", false
}

// secretMappingRoots：WITH_ROOTS | {"secrets"}——调用方 secrets 映射的值里能用的上下文。
var secretMappingRoots = keySet("github", "needs", "strategy", "matrix", "inputs", "vars", "secrets")

// checkSecretMapping：_check_secret_mapping——调用方的 secrets：inherit（原样传下去）或映射（被调用工作流里的
// 名字 → 值）。
//
// 映射的值只有两种：一个密钥本身（${{ secrets.X }}：把 X 传过去、在里面叫另一个名字），或不带密钥的值（字面量、
// ${{ github.actor }} 这类表达式）。密钥和别的文字拼在一起的写法不支持——密钥的值只在 Runner 上看得到，
// 拼不出来。传了没声明的密钥、必填的密钥没传 → WorkflowError。返回 "inherit"（字符串）或映射。
func checkSecretMapping(value any, contract *callContract, at string) (any, error) {
	var mapping *Dict
	switch x := value.(type) {
	case nil:
		mapping = NewDict()
	case string:
		if py.Strip(x) != "inherit" {
			return nil, wfErr("%s.secrets 只能写 inherit 或映射（密钥名 → 值）", at)
		}
		return "inherit", nil
	case *Dict:
		mapping = NewDict()
		for i, k := range x.keys {
			_ = mapping.Set(pyStr(k), x.vals[i])
		}
	default:
		return nil, wfErr("%s.secrets 只能写 inherit 或映射（密钥名 → 值）", at)
	}
	for i, rawName := range mapping.keys {
		sat := at + ".secrets." + pyStr(rawName)
		item := mapping.vals[i]
		if !contract.Secrets.Has(py.Lower(pyStr(rawName))) {
			return nil, wfErr("%s：被调用的工作流没有声明这个密钥", sat)
		}
		if text, ok := item.(string); ok {
			parts, err := ParseTemplate(text)
			if err != nil {
				return nil, wfErr("%s：%s", sat, exprMessage(err))
			}
			hasSecret := false
			for _, part := range parts {
				if part.Node == nil {
					continue
				}
				if err := Validate(part.Node, secretMappingRoots); err != nil {
					return nil, wfErr("%s：%s", sat, exprMessage(err))
				}
				if len(secretNamesInOrder(part.Node)) > 0 {
					hasSecret = true
				}
			}
			if _, renamed := secretRename(text); hasSecret && !renamed {
				return nil, wfErr("%s：只能传一个密钥本身（${{ secrets.<名字> }}）或不带密钥的值", sat)
			}
		} else if _, isBool := item.(bool); item != nil && !isBool && !isExprNumber(item) {
			return nil, wfErr("%s 必须是字符串、数字或 true / false", sat)
		}
	}
	for i, name := range contract.Secrets.keys {
		if !pyTruth(contract.Secrets.vals[i]) {
			continue
		}
		passed := false
		for _, k := range mapping.keys {
			if py.Lower(pyStr(k)) == pyStr(name) {
				passed = true
				break
			}
		}
		if !passed {
			return nil, wfErr("%s.secrets 缺少必填的密钥 %s", at, pyStr(name))
		}
	}
	return mapping, nil
}

// compileCalled：_compile_called——被调用的工作流 → 它的作业（它自己也可以再调用别的工作流）。工作流级的 env /
// defaults 只给它自己的作业；调用方工作流级的环境变量不传过来（同 GitHub）。
func compileCalled(doc *Dict, loader WorkflowLoader, repo *string, ref *string, chain []string,
	used map[string]bool) ([]*Job, error) {
	if unknown := unknownKeys(doc, topLevelKeys); len(unknown) > 0 {
		return nil, wfErr("被调用的工作流顶层不认识的键：%s", joinSortedStr(unknown))
	}
	jobsRaw := dGet(doc, "jobs")
	if jd, ok := jobsRaw.(*Dict); !ok || jd.Len() == 0 {
		return nil, wfErr("被调用的工作流缺 jobs")
	}
	env, err := envMap(orEmpty(dGet(doc, "env")), "被调用的工作流的 env")
	if err != nil {
		return nil, err
	}
	defaults, err := defaultsOf(dGet(doc, "defaults"), "被调用的工作流 defaults")
	if err != nil {
		return nil, err
	}
	jobs, err := compileDocJobs(doc, env, defaults, loader, repo, ref, chain, used)
	if err != nil {
		return nil, err
	}
	if err := checkDAG(jobs); err != nil {
		return nil, err
	}
	return jobs, nil
}

// prefixCalls：_prefix_calls——calls（依赖的调用方作业）整体挪到上一层的名字空间里。
func prefixCalls(calls *Dict, prefix string) *Dict {
	if calls == nil {
		return nil
	}
	out := NewDict()
	for i, k := range calls.keys {
		v, _ := calls.vals[i].(*Dict)
		moved := v.Copy()
		_ = moved.Set("jobs", strListValue(prefixStrings(strList(dGet(v, "jobs")), prefix)))
		_ = out.Set(prefix+"/"+pyStr(k), moved)
	}
	return out
}

// prefixStrings：[f"{prefix}/{n}" for n in items]。
func prefixStrings(items []string, prefix string) []string {
	out := make([]string, 0, len(items))
	for _, n := range items {
		out = append(out, prefix+"/"+n)
	}
	return out
}

// strList：存下来的字符串列表（own_needs / needs / jobs 这些键的值）；每一项照 str() 转。
func strList(v any) []string {
	items, err := pyIter(v)
	if err != nil {
		return nil
	}
	out := make([]string, 0, len(items))
	for _, item := range items {
		out = append(out, pyStr(item))
	}
	return out
}

// strListValue：字符串列表的值形式（Python 的 list）。
func strListValue(items []string) *List {
	return &List{Items: strsToAny(items)}
}

// optDict：值是映射就是它，否则（没有 / null / 别的类型）是 nil。
func optDict(v any) *Dict {
	d, _ := v.(*Dict)
	return d
}

// inlineJobs：_inline_jobs——被调用的工作流的作业 → 挂在调用方作业名下的作业。嵌套调用时复用块摞在 outer 上。
//
// 复用块里的 own_needs 是这个作业在被调用的工作流内部的依赖（GitHub 的 needs 上下文在被调用的
// 工作流里只看得到它自己的作业）：根作业是空的。作业自己的 needs 另外含调用方作业的依赖，只用来
// 决定调度先后。
func inlineJobs(called []*Job, prefix, display string, block *Dict) []*Job {
	out := make([]*Job, 0, len(called))
	for _, job := range called {
		var reuse *Dict
		if job.Reuse == nil {
			reuse = block.Copy()
			_ = reuse.Set("job_id", job.Key)
			_ = reuse.Set("own_needs", strListValue(prefixStrings(job.Needs, prefix)))
		} else {
			caller := dGet(job.Reuse, "caller").(*Dict)
			// 外面那一层块记着这个作业在上一层被调用的工作流里属于哪个作业：就是那个调用别的
			// 工作流的作业（它自己不运行）
			reuse = job.Reuse.Copy()
			_ = reuse.Set("own_needs", strListValue(prefixStrings(strList(dGet(job.Reuse, "own_needs")), prefix)))
			relayed := caller.Copy()
			_ = relayed.Set("key", prefix+"/"+pyStr(dGet(caller, "key")))
			_ = relayed.Set("needs", strListValue(prefixStrings(strList(dGet(caller, "needs")), prefix)))
			_ = relayed.Set("calls", prefixCalls(optDict(dGet(caller, "calls")), prefix))
			_ = reuse.Set("caller", relayed)
			outer := block.Copy()
			_ = outer.Set("job_id", dGet(caller, "key"))
			_ = reuse.Set("outer", outer)
		}
		// 被调用工作流的根作业继承调用方作业的依赖：等调用方等的那些作业有了结论才开始调度
		needs := prefixStrings(job.Needs, prefix)
		if len(needs) == 0 {
			needs = strList(dGet(dGet(block, "caller").(*Dict), "needs"))
		}
		inlined := *job
		inlined.Key = prefix + "/" + job.Key
		inlined.Name = display + " / " + job.Name
		inlined.Needs = needs
		inlined.Reuse = reuse
		inlined.Calls = prefixCalls(job.Calls, prefix)
		out = append(out, &inlined)
	}
	return out
}

// compileCaller：_compile_caller——写了 uses 的作业 → 被调用的工作流的作业（矩阵调用方每个组合各一份）。
func compileCaller(key string, raw *Dict, loader WorkflowLoader, repo, sha *string, chain []string,
	used map[string]bool) ([]*Job, error) {
	at := "jobs." + key
	unknown := unknownKeys(raw, callerJobKeys)
	if len(unknown) > 0 {
		extra, err := pySorted(unknown)
		if err != nil {
			return nil, err
		}
		return nil, wfErr("%s 调用另一个工作流（uses），只能写 %s；多写了：%s", at, callerKeyHint, joinJP(extra))
	}
	name := dGetDefault(raw, "name", key)
	if s, ok := name.(string); !ok || py.Strip(s) == "" {
		return nil, wfErr("%s.name 必须是非空字符串", at)
	}
	targetRepo, path, ref, err := parseUses(dGet(raw, "uses"), at, repo, sha)
	if err != nil {
		return nil, err
	}
	identity := callIdentity(targetRepo, path, ref)
	if containsString(chain, identity) {
		return nil, wfErr("%s.uses 成环：%s 的调用链上又有它", at, path)
	}
	if len(chain) >= MaxCallDepth-1 {
		return nil, wfErr("%s.uses 嵌套超过 %d 层被调用的工作流", at, MaxCallDepth-1)
	}
	used[identity] = true
	if len(used) > MaxCalledWorkflows {
		return nil, wfErr("一个工作流连同它调用的那些，最多调用 %d 个不同的工作流", MaxCalledWorkflows)
	}
	files, err := loader(targetRepo, ref)
	if err != nil {
		var fetch *WorkflowFetch
		if errors.As(err, &fetch) {
			return nil, &WorkflowFetch{Repo: targetRepo, Ref: ref, At: at}
		}
		var we *WorkflowError
		if errors.As(err, &we) {
			return nil, err
		}
		// 接入层没应答、仓库或分支不存在……
		return nil, wfErr("%s.uses 取不到被调用的工作流：%s", at, py.Trunc(pyStr(err), 200))
	}
	content, err := pickWorkflow(files, path, at)
	if err != nil {
		return nil, err
	}
	calledDoc, err := ParseWorkflow(pyStr(content))
	if err != nil {
		return nil, err
	}
	contract, err := callContractOf(calledDoc, path+" 的 on.workflow_call")
	if err != nil {
		return nil, err
	}
	withRaw, err := checkWith(dGet(raw, "with"), contract, at)
	if err != nil {
		return nil, err
	}
	secrets, err := checkSecretMapping(dGet(raw, "secrets"), contract, at)
	if err != nil {
		return nil, err
	}
	next := make([]string, len(chain), len(chain)+1)
	copy(next, chain)
	called, err := compileCalled(calledDoc, loader, &targetRepo, ref, append(next, identity), used)
	if err != nil {
		return nil, err
	}
	calledJobs := dGet(calledDoc, "jobs").(*Dict)
	for _, pick := range contract.Outputs.vals {
		if !calledJobs.Has(pyStr(dGet(pick.(*Dict), "job"))) {
			return nil, wfErr("%s 的 on.workflow_call.outputs 指向了它里面不存在的作业", path)
		}
	}
	strategy := dGet(raw, "strategy")
	combos, err := expandMatrix(key, dGet(raw, "name"), strategy)
	if err != nil {
		return nil, err
	}
	needs, err := needsOf(dGet(raw, "needs"), at)
	if err != nil {
		return nil, err
	}
	condition := dGet(raw, "if")
	if condition != nil {
		if err := validateCondition(condition, at+".if"); err != nil {
			return nil, err
		}
	}
	var out []*Job
	for index, c := range combos {
		// 矩阵调用方每个组合各有一份：组合的键带 [序号]（deploy[0]），它展开出来的作业都挂在它名下
		prefix := key
		if len(combos) != 1 {
			prefix = key + "[" + strconv.Itoa(index) + "]"
		}
		sctx, err := strategyContext(strategy, len(combos), index, at+".strategy")
		if err != nil {
			return nil, err
		}
		types := NewDict()
		for i, n := range contract.Inputs.keys {
			_ = types.Set(n, contract.Inputs.vals[i].(*Dict).Copy())
		}
		outputs := NewDict()
		for i, n := range contract.Outputs.keys {
			pick := contract.Outputs.vals[i].(*Dict)
			_ = outputs.Set(n, newDict("job", dGet(pick, "job"), "name", dGet(pick, "name")))
		}
		block := newDict(
			"inputs", withRaw.Copy(),
			"types", types,
			"secrets", secrets,
			"outputs", outputs,
			"caller", newDict(
				"key", prefix,
				"if", condition,
				"needs", strListValue(needs),
				"calls", nil,
				"matrix", c.combo.Copy(),
				"strategy", sctx,
			),
			"outer", nil,
		)
		out = append(out, inlineJobs(called, prefix, c.display, block)...)
	}
	return out, nil
}
