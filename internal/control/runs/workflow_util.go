package runs

// 编译用到的小工具。

import (
	"math/big"
	"strings"
	"unicode/utf8"

	"github.com/OpenHarmonyPCDeveloper/ohpcd-kernel/py"
)

// textOf：去掉首尾空白后还有内容的字符串。
func textOf(value any, at string) (string, error) {
	s, ok := value.(string)
	if !ok || py.Strip(s) == "" {
		return "", wfErr("%s 必须是非空字符串", at)
	}
	return s, nil
}

// scalar：矩阵取值、with 的参数、环境变量的值只收标量。
func scalar(value any, at string) (any, error) {
	switch value.(type) {
	case nil, bool, *big.Int, float64, string:
		return value, nil
	}
	return nil, wfErr("%s 必须是标量（字符串 / 数字 / 布尔）", at)
}

func boolOf(value any, at string) (bool, error) {
	b, ok := value.(bool)
	if !ok {
		return false, wfErr("%s 必须是 true / false", at)
	}
	return b, nil
}

// boolOrExpr：if / continue-on-error：布尔直接生效；非空字符串是表达式，留给 Runner 运行时求值。
func boolOrExpr(value any, at string) (any, error) {
	if b, ok := value.(bool); ok {
		return b, nil
	}
	if s, ok := value.(string); ok && py.Strip(s) != "" {
		return s, nil
	}
	return nil, wfErr("%s 必须是 true / false 或表达式", at)
}

// timeoutMinutes：原样返回（int 保持 int，小数保留——半分钟这种写法也要生效）。
func timeoutMinutes(value any, at string) (any, error) {
	notPositive := func() (any, error) {
		return nil, wfErr("%s.timeout-minutes 必须是正数", at)
	}
	var over bool
	switch x := value.(type) {
	case bool:
		return notPositive()
	case *big.Int:
		if x.Sign() <= 0 {
			return notPositive()
		}
		over = x.Cmp(big.NewInt(MaxTimeoutMinutes)) > 0
	case float64:
		if x != x {
			// NaN：两项判断都不成立，原样返回（换成秒那一步的 int() 才报错）
			return x, nil
		}
		if x <= 0 {
			return notPositive()
		}
		over = x > MaxTimeoutMinutes
	default:
		return notPositive()
	}
	if over {
		return nil, wfErr("%s.timeout-minutes 超过上限 %d", at, MaxTimeoutMinutes)
	}
	return value, nil
}

// timeoutOf：作业级超时 → 秒（任务载荷的 timeout_sec）。
func timeoutOf(value any, at string) (*big.Int, error) {
	if s, ok := value.(string); ok && strings.Contains(s, "${{") {
		// 排队的硬截止（deadline_at）要靠它算出来：作业级只认常量
		return nil, wfErr("%s.timeout-minutes 暂不支持表达式（作业超时要是常量）", at)
	}
	minutes, err := timeoutMinutes(value, at)
	if err != nil {
		return nil, err
	}
	switch x := minutes.(type) {
	case *big.Int:
		return new(big.Int).Mul(x, big.NewInt(60)), nil
	case float64:
		seconds, err := py.FloatToInt(x * 60)
		if err != nil {
			return nil, asRaised(err)
		}
		return big.NewInt(seconds), nil
	}
	return nil, typeErr("int() argument must be a string, a bytes-like object or a real number, not '%s'", pyTypeName(minutes))
}

// envMap：环境变量映射 → {名字: 文本}。键的写法同环境变量名，值收标量：
// null 是空串，布尔是 true / false，其余 str()。
func envMap(value any, at string) (*Dict, error) {
	d, ok := value.(*Dict)
	if !ok {
		return nil, wfErr("%s 必须是映射", at)
	}
	out := NewDict()
	for i, key := range d.keys {
		k := pyStr(key)
		if !reEnvKey.FullMatch(k) {
			return nil, wfErr("%s 的键不合法：%s", at, py.ReprStr(k))
		}
		text, err := scalar(d.vals[i], at+"."+k)
		if err != nil {
			return nil, err
		}
		var s string
		switch x := text.(type) {
		case nil:
			s = ""
		case bool:
			if x {
				s = "true"
			} else {
				s = "false"
			}
		default:
			s = pyStr(text)
		}
		if utf8.RuneCountInString(s) > MaxEnvValue {
			return nil, wfErr("%s.%s 超过 %d 字符", at, k, MaxEnvValue)
		}
		if err := out.Set(k, s); err != nil {
			return nil, err
		}
	}
	return out, nil
}

// defaultsOf：只支持 defaults.run 的 shell / working-directory；返回 {"run": {...}}。
func defaultsOf(value any, at string) (*Dict, error) {
	if value == nil {
		return NewDict(), nil
	}
	d, ok := value.(*Dict)
	if !ok {
		return nil, wfErr("%s 只支持 defaults.run", at)
	}
	for _, k := range d.keys {
		if s, isStr := k.(string); !isStr || s != "run" {
			return nil, wfErr("%s 只支持 defaults.run", at)
		}
	}
	run := orEmpty(dGet(d, "run"))
	rd, ok := run.(*Dict)
	if !ok {
		return nil, wfErr("%s.run 只支持 shell / working-directory", at)
	}
	for _, k := range rd.keys {
		if s, isStr := k.(string); !isStr || !runDefaultKeys[s] {
			return nil, wfErr("%s.run 只支持 shell / working-directory", at)
		}
	}
	out := NewDict()
	if v := dGet(rd, "shell"); v != nil {
		shell, err := textOf(v, at+".run.shell")
		if err != nil {
			return nil, err
		}
		_ = out.Set("shell", shell)
	}
	if v := dGet(rd, "working-directory"); v != nil {
		wd, err := workdir(v, at+".run.working-directory")
		if err != nil {
			return nil, err
		}
		_ = out.Set("working-directory", wd)
	}
	return newDict("run", out), nil
}

// workdir：working-directory：任务工作目录内的相对路径——沙箱里只有它可写，Actions 里能写的
// 绝对路径在这里没有意义。${{ … }} 原样透传，求值之后的值由 Runner 再判（矩阵取值是编译期常量，
// 换进来之后在这里就判掉）。
func workdir(value any, at string) (string, error) {
	text, err := textOf(value, at)
	if err != nil {
		return "", err
	}
	if strings.Contains(text, "${{") {
		return text, nil
	}
	norm := posixNormpath(text)
	escapes := strings.HasPrefix(norm, "/") || norm == ".." || strings.HasPrefix(norm, "../")
	drive := false
	if start, _, ok := reDrive.Match(text); ok && start == 0 {
		drive = true
	}
	if escapes || strings.Contains(text, `\`) || drive {
		return "", wfErr("%s 必须是工作目录内的相对路径（不越界、不用反斜杠）：%s", at, py.ReprStr(text))
	}
	return text, nil
}

// posixNormpath：posixpath.normpath（Python 3.12）——合并多余的斜杠、消掉 . 与 ..；
// 开头的斜杠恰好两个时保留两个，其余保留一个；没有剩余分量时相对路径是 "."。
func posixNormpath(path string) string {
	if path == "" {
		return "."
	}
	leading := 0
	for leading < len(path) && path[leading] == '/' {
		leading++
	}
	initial := 0
	switch {
	case leading == 0:
	case leading == 2:
		initial = 2
	default:
		initial = 1
	}
	var comps []string
	for _, comp := range strings.Split(path, "/") {
		if comp == "" || comp == "." {
			continue
		}
		if comp != ".." || (initial == 0 && len(comps) == 0) {
			comps = append(comps, comp)
		} else if len(comps) > 0 {
			comps = comps[:len(comps)-1]
		}
	}
	out := strings.Join(comps, "/")
	if initial > 0 {
		out = strings.Repeat("/", initial) + out
	}
	if out == "" {
		return "."
	}
	return out
}
