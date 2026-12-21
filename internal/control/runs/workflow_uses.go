package runs

// 作业级 uses（调用另一个工作流，复用工作流）编译期的前一半：
// 读 uses、认被调用的工作流的声明（on.workflow_call）、校验调用方写的 with / secrets。
// 把被调用的工作流展开成作业在 workflow_caller.go，依赖改接在 workflow_link.go；调度时在调用方的上下文里
// 求值（复用块）在 workflow_reuse.go。作业容器 / 服务容器 / 环境的写法校验在 workflow_container.go。
//
// 规则出自 GitHub Docs：「Reuse workflows」与 workflow syntax 的 on.workflow_call 各节。
//
// 做法：建 run 时把被调用的工作流的作业展开成普通作业，编译、调度、认领都照旧，Runner 不必懂「复用」。
//   - 展开出来的作业键是「调用方作业/被调用作业」（矩阵调用方每个组合一份：调用方作业[序号]/被调用作业）；
//     被调用工作流的根作业继承调用方作业的 needs，调用方工作流里依赖调用方作业的作业改为依赖它展开
//     出来的叶子作业（linkCallers）
//   - 调用方写的 with / secrets 留在复用块（Job.Reuse）里，调度这个作业时在调用方的上下文里求值
//     （resolveReuse）：with 求出来是这个作业的 inputs 上下文；secrets 的映射求出来是密钥别名

import (
	"math/big"
	"regexp"
	"sort"
	"strings"

	"github.com/OpenHarmonyPCDeveloper/ohpcd-kernel/py"
)

// WorkflowLoader：取某个仓库在某个 ref 上的工作流文件：loader(仓库, ref) → {路径: 内容}。
//
// ref 为 nil 是仓库的默认分支。还没有这些文件时返回 *WorkflowFetch（CompileWorkflowWith 原样往上抛，由建 run
// 的那一层取回文件再来编译一次）；别的错误在 compileCaller 里按 WorkflowError 处理（run 以 startup_failure
// 结案）。compileWorkflow 自己保持同步、无 IO。
type WorkflowLoader func(repo string, ref *string) (*Dict, error)

// WorkflowFetch：compile_workflow 要用某个仓库在某个 ref 上的工作流文件，loader 里还没有。
//
// At 是写 uses 的那个作业的位置（jobs.<id>），取不到文件时错误说明用得上。
type WorkflowFetch struct {
	Repo string
	Ref  *string
	At   string
}

func (e *WorkflowFetch) Error() string { return e.Repo + "@" + RefOrDefault(e.Ref) }

// RefOrDefault：ref or '默认分支'。
func RefOrDefault(ref *string) string {
	if ref == nil || *ref == "" {
		return "默认分支"
	}
	return *ref
}

// RefOrEmpty：ref or ""。
func RefOrEmpty(ref *string) string {
	if ref == nil {
		return ""
	}
	return *ref
}

var (
	// callerJobKeys：调用复用工作流的作业只能写这些键（不能写 runs-on / steps / environment /
	// outputs……）。GitHub 还允许 concurrency 与 cache-mode：作业级并发组不支持，缓存没有实现，都不在表里
	callerJobKeys = keySet("name", "uses", "with", "secrets", "strategy", "needs", "if", "permissions")
	callerKeyHint = "name / uses / with / secrets / strategy / needs / if / permissions"
	// withRoots：`with` 的值里能用的上下文（没有 secrets）
	withRoots = keySet("github", "needs", "strategy", "matrix", "inputs", "vars")
	// callInputTypes：输入声明里 type 可以写的类型
	callInputTypes = []string{"boolean", "number", "string"}
	// callInputDefaults：输入没传、也没有声明默认值时的值
	callInputDefaults = map[string]any{"boolean": false, "number": big.NewInt(0), "string": ""}
	callInputKeys     = keySet("description", "required", "default", "type")
	callSecretKeys    = keySet("description", "required")

	// reUsesLocal / reUsesRemote / reCallOutput（要取分组，用标准库的正则）
	reUsesLocal  = regexp.MustCompile(`^(?:\$|\.)/(.+\.ya?ml)$`)
	reUsesRemote = regexp.MustCompile(`^([A-Za-z0-9_.\-]+)/([A-Za-z0-9_.\-]+)/(.+\.ya?ml)@(\S+)$`)
	reCallOutput = regexp.MustCompile(
		`^\$\{\{\s*jobs\.([A-Za-z_][A-Za-z0-9_\-]*)\.outputs\.([A-Za-z_][A-Za-z0-9_\-]*)\s*\}\}$`)
)

const (
	// MaxCallDepth：最多 10 层：顶层工作流加最多 9 层被调用的工作流
	MaxCallDepth = 10
	// MaxCalledWorkflows：一个顶层工作流文件最多调用 50 个不同的被调用的工作流
	MaxCalledWorkflows = 50
)

// callIdentity：一个被调用的工作流的身份 (仓库, 路径, ref or "")——成环与「调用了几个不同的工作流」都按它数。
func callIdentity(repo, path string, ref *string) string {
	return repo + "\x00" + path + "\x00" + RefOrEmpty(ref)
}

// compileDocJobs：一个工作流文件的 jobs → 作业列表。写了 uses 的作业在这里换成被调用的
// 工作流的作业。chain 是外面几层的调用身份（由外到内），used 是这次编译里调用到的全部工作流。
func compileDocJobs(doc *Dict, env, defaults *Dict, loader WorkflowLoader, repo, sha *string, chain []string,
	used map[string]bool) ([]*Job, error) {
	rawJobs := dGet(doc, "jobs").(*Dict)
	var jobs []*Job
	for i, rawKey := range rawJobs.keys {
		key := pyStr(rawKey)
		if !reJobKey.FullMatch(key) {
			return nil, wfErr("作业 id 不合法：%s", py.ReprStr(key))
		}
		rawJob, ok := rawJobs.vals[i].(*Dict)
		if !ok {
			return nil, wfErr("jobs.%s 必须是映射", key)
		}
		var expanded []*Job
		var err error
		if dHas(rawJob, "uses") {
			expanded, err = compileCaller(key, rawJob, loader, repo, sha, chain, used)
		} else {
			expanded, err = compileJob(key, rawJob, env, defaults)
		}
		if err != nil {
			return nil, err
		}
		jobs = append(jobs, expanded...)
	}
	return linkCallers(jobs)
}

// noLoader：没有 loader 而工作流里写了作业级 uses → WorkflowError（run 以 startup_failure 结案）。
func noLoader(repo string, ref *string) (*Dict, error) {
	return nil, wfErr("工作流里有作业级 uses（调用另一个工作流），取被调用的工作流需要接入层")
}

// parseUses：jobs.<id>.uses → (仓库, 工作流路径, ref)。
//
// 同仓库的两种写法（./.github/workflows/x.yml、$/…）取与调用方相同的提交，不能带 @ref；别的仓库写
// {所有者}/{仓库}/.github/workflows/{文件}@{ref}。路径不限定在 .github/workflows 下：接入层取工作流的目录
// 可以配置，只要在那个目录里取得到。uses 里不能写表达式。
func parseUses(value any, at string, repo, sha *string) (string, string, *string, error) {
	text, ok := value.(string)
	if !ok || py.Strip(text) == "" {
		return "", "", nil, wfErr("%s.uses 必须是字符串", at)
	}
	uses := py.Strip(text)
	if strings.Contains(uses, "${{") {
		return "", "", nil, wfErr("%s.uses 里不能写表达式", at)
	}
	if m := reUsesLocal.FindStringSubmatch(uses); m != nil {
		if repo == nil || *repo == "" || sha == nil || *sha == "" {
			return "", "", nil, wfErr("%s.uses 引用同仓库的工作流，但事件里没有仓库或提交号", at)
		}
		return *repo, m[1], sha, nil
	}
	m := reUsesRemote.FindStringSubmatch(uses)
	if m == nil || strings.HasPrefix(m[4], "refs/") {
		return "", "", nil, wfErr("%s.uses 的写法不对：同仓库写 ./.github/workflows/{文件} 或 "+
			"$.github/workflows/{文件}（不能带 @版本）；别的仓库写 "+
			"{所有者}/{仓库}/.github/workflows/{文件}@{提交号、标签或分支}（不能带 refs/ 前缀）", at)
	}
	ref := m[4]
	return m[1] + "/" + m[2], m[3], &ref, nil
}

// pickWorkflow：从接入层给的 {路径: 内容} 里找出被调用的工作流。路径写全了按原样找；只写了
// 文件名的，目录里同名的文件恰好一个时也算（接入层的工作流目录可以配置，调用方不必知道）。
func pickWorkflow(files *Dict, path, at string) (any, error) {
	if files.Has(path) {
		return dGet(files, path), nil
	}
	wanted := pathBaseName(path)
	same := -1
	for i, k := range files.keys {
		if pathBaseName(pyStr(k)) != wanted {
			continue
		}
		if same >= 0 {
			same = -2
			break
		}
		same = i
	}
	if same >= 0 {
		return files.vals[same], nil
	}
	return nil, wfErr("%s.uses 找不到被调用的工作流 %s（接入层在这个提交上取到 %d 个工作流文件）",
		at, path, files.Len())
}

// pathBaseName：路径的最后一段（最后一个 / 之后的部分）。
func pathBaseName(path string) string {
	if i := strings.LastIndex(path, "/"); i >= 0 {
		return path[i+1:]
	}
	return path
}

// callContract：被调用的工作流在 on.workflow_call 里声明的输入、密钥、输出。
type callContract struct {
	Inputs  *Dict // 名字 → {type, required[, default]}
	Secrets *Dict // 名字（小写）→ 是否必填
	Outputs *Dict // 名字 → {job, name}（被调用工作流里的作业 id、输出名）
}

// callContractOf：被调用的工作流的 on.workflow_call：输入、密钥、输出的声明。
func callContractOf(doc *Dict, at string) (*callContract, error) {
	empty := func() *callContract { return &callContract{NewDict(), NewDict(), NewDict()} }
	on := dGet(doc, "on")
	var call any
	if od, ok := on.(*Dict); ok {
		call = dGet(od, "workflow_call")
		if call == nil {
			return nil, wfErr("%s：被调用的工作流要在 on 里写 workflow_call", at)
		}
		if _, isMapping := call.(*Dict); !isMapping {
			return empty(), nil
		}
	} else {
		names, err := onNames(on)
		if err != nil {
			return nil, err
		}
		if !containsString(names, "workflow_call") {
			return nil, wfErr("%s：被调用的工作流要在 on 里写 workflow_call", at)
		}
		return empty(), nil
	}
	cd := call.(*Dict)
	if unknown := unknownKeys(cd, keySet("inputs", "secrets", "outputs")); len(unknown) > 0 {
		return nil, wfErr("%s 不认识的键：%s", at, joinJP(unknown))
	}
	inputs := NewDict()
	rawInputs, err := itemsOf(dGet(cd, "inputs"))
	if err != nil {
		return nil, err
	}
	for i, rawName := range rawInputs.keys {
		iat := at + ".inputs." + pyStr(rawName)
		decl, ok := rawInputs.vals[i].(*Dict)
		if !ok {
			return nil, wfErr("%s 必须是映射", iat)
		}
		if extra := unknownKeys(decl, callInputKeys); len(extra) > 0 {
			return nil, wfErr("%s 不认识的键：%s", iat, joinJP(extra))
		}
		kind := dGet(decl, "type")
		kindText, isText := kind.(string)
		if !isText || !containsString(callInputTypes, kindText) {
			return nil, wfErr("%s.type 必填，只能是 boolean / number / string", iat)
		}
		required := dGetDefault(decl, "required", false)
		if _, isBool := required.(bool); !isBool {
			return nil, wfErr("%s.required 必须是 true / false", iat)
		}
		item := newDict("type", kind, "required", required)
		if dHas(decl, "default") {
			_ = item.Set("default", dGet(decl, "default"))
		}
		_ = inputs.Set(pyStr(rawName), item)
	}
	secrets := NewDict()
	rawSecrets, err := itemsOf(dGet(cd, "secrets"))
	if err != nil {
		return nil, err
	}
	for i, rawName := range rawSecrets.keys {
		decl, ok := rawSecrets.vals[i].(*Dict)
		sat := at + ".secrets." + pyStr(rawName)
		if !ok || len(unknownKeys(decl, callSecretKeys)) > 0 {
			return nil, wfErr("%s 只支持 description / required", sat)
		}
		required := dGetDefault(decl, "required", false)
		if _, isBool := required.(bool); !isBool {
			return nil, wfErr("%s.required 必须是 true / false", sat)
		}
		_ = secrets.Set(py.Lower(pyStr(rawName)), required)
	}
	outputs := NewDict()
	rawOutputs, err := itemsOf(dGet(cd, "outputs"))
	if err != nil {
		return nil, err
	}
	for i, rawName := range rawOutputs.keys {
		decl, ok := rawOutputs.vals[i].(*Dict)
		oat := at + ".outputs." + pyStr(rawName)
		if !ok || len(unknownKeys(decl, keySet("description", "value"))) > 0 {
			return nil, wfErr("%s 只支持 description / value", oat)
		}
		m := reCallOutput.FindStringSubmatch(pyStr(dGet(decl, "value")))
		if m == nil {
			return nil, wfErr("%s.value 要写成 ${{ jobs.<作业 id>.outputs.<名字> }}", oat)
		}
		_ = outputs.Set(pyStr(rawName), newDict("job", m[1], "name", m[2]))
	}
	return &callContract{inputs, secrets, outputs}, nil
}

// joinJP：'、'.join(sorted(map(str, items)))。
func joinJP(items []any) string {
	strs := make([]string, 0, len(items))
	for _, k := range items {
		strs = append(strs, pyStr(k))
	}
	sort.Strings(strs)
	return strings.Join(strs, "、")
}

// itemsOf：(x or {}).items()——假值换成空映射；真值不是映射是 AttributeError（.items() 取不到）。
func itemsOf(v any) (*Dict, error) {
	if !pyTruth(v) {
		return NewDict(), nil
	}
	d, ok := v.(*Dict)
	if !ok {
		return nil, raised("AttributeError", "'%s' object has no attribute 'items'", pyTypeName(v))
	}
	return d, nil
}
