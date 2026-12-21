package runs

// 分支 / 路径过滤的通配。
//
// 通配写法先翻成一段正则文本，相当于 Python 的 re.compile(..., IGNORECASE | DOTALL) 编译的那一段——报错
// （比如空字符类把结尾的 \Z 吞进去）对应 re.error。这里按 Python 正则解析字符类的规矩（re/_parser.py）读这段
// 文本，报错的类别和位置与 Python 一致；匹配交给自己的小回溯器：
// 翻出来的正则只有字面量、.、[^/] 和 [...] 四种成分，用不着完整的正则引擎。
//
// 已知差别：不分大小写的比较按「小写相等或大写相等」判，个别字母（İ、ı、ſ、K 这类）与 Python 的规矩
// 可能有出入；路径过滤的值都是仓库里的文件名和分支名，碰不到。

import (
	"strings"
	"unicode"
	"unicode/utf8"

	"github.com/OpenHarmonyPCDeveloper/ohpcd-kernel/py"
)

// reEscape：re.escape——只给正则里的特殊字符加反斜杠，其余原样。
func reEscape(c rune) string {
	switch c {
	case '(', ')', '[', ']', '{', '}', '?', '*', '+', '-', '|', '^', '$', '\\', '.', '&', '~', '#',
		' ', '\t', '\n', '\r', '\v', '\f':
		return "\\" + string(c)
	}
	return string(c)
}

// globRegexText：_glob_regex 的翻译结果（结尾带 \Z 锚点的正则文本）。
func globRegexText(pattern string) string {
	rs := []rune(pattern)
	var out []string
	for i := 0; i < len(rs); i++ {
		switch c := rs[i]; c {
		case '*':
			if i+1 < len(rs) && rs[i+1] == '*' {
				out = append(out, ".*")
				i++
			} else {
				out = append(out, "[^/]*")
			}
		case '?':
			out = append(out, "[^/]")
		case '[':
			end := -1
			for j := i + 1; j < len(rs); j++ {
				if rs[j] == ']' {
					end = j
					break
				}
			}
			if end == -1 {
				out = append(out, reEscape(c))
			} else {
				cls := string(rs[i+1 : end])
				if strings.HasPrefix(cls, "!") {
					cls = "^" + cls[1:]
				}
				out = append(out, "["+strings.ReplaceAll(cls, "\\", "\\\\")+"]")
				i = end
			}
		default:
			out = append(out, reEscape(c))
		}
	}
	return strings.Join(out, "") + `\Z`
}

// ─────────────────────────────────────────────────────────────
// 翻译出来的正则文本 → 匹配程序
// ─────────────────────────────────────────────────────────────

type globKind int

const (
	globLiteral globKind = iota
	globDot
	globClass
)

type globItem struct {
	kind globKind
	lit  rune
	cls  *globCharSet
	star bool // 后面跟了 *
}

type globCharSet struct {
	neg    bool
	ranges [][2]rune // 闭区间
}

// 字符类里认的转义（_parser.ESCAPES）。
var classEscapes = map[rune]rune{
	'a': 7, 'b': 8, 'f': 12, 'n': 10, 'r': 13, 't': 9, 'v': 11, '\\': 92,
}

func globError(msg string, pos int) error {
	return raised("error", "%s at position %d", msg, pos)
}

func isASCIILetter(c rune) bool {
	return 'a' <= c && c <= 'z' || 'A' <= c && c <= 'Z'
}

func isASCIIDigit(c rune) bool { return '0' <= c && c <= '9' }

// compileGlob：把翻译出来的正则文本读成匹配程序。文本里只会有：字面量（re.escape 之后）、`.`、
// `[^/]`、`[...]`，以及结尾的 `\Z`。
func compileGlob(pattern string) ([]globItem, error) {
	text := []rune(globRegexText(pattern))
	var items []globItem
	i := 0
	for i < len(text) {
		var it globItem
		switch text[i] {
		case '\\':
			i++
			if i >= len(text) {
				return nil, globError("bad escape (end of pattern)", len(text)-1)
			}
			c := text[i]
			i++
			if c == 'Z' {
				continue // 锚点：只会在结尾
			}
			if isASCIILetter(c) {
				return nil, globError("bad escape \\"+string(c), i-2)
			}
			if r, ok := classEscapes[c]; ok {
				it = globItem{kind: globLiteral, lit: r}
			} else {
				it = globItem{kind: globLiteral, lit: c}
			}
		case '.':
			it = globItem{kind: globDot}
			i++
		case '[':
			cls, next, err := parseGlobClass(text, i)
			if err != nil {
				return nil, err
			}
			it = globItem{kind: globClass, cls: cls}
			i = next
		default:
			it = globItem{kind: globLiteral, lit: text[i]}
			i++
		}
		if i < len(text) && text[i] == '*' {
			it.star = true
			i++
		}
		items = append(items, it)
	}
	return items, nil
}

// parseGlobClass：照 re/_parser.py 里读字符类的那一段。位置按字符数计（Python 的 str 下标）。
// 按那边的规矩：`[`（或 `[^`）后面紧跟的 `]` 是普通字符；`-` 夹在两个字面量中间才是区间，
// 区间反过来（z-a）是编译错误；字符类没写完就到结尾也是编译错误。
func parseGlobClass(t []rune, here int) (*globCharSet, int, error) {
	cls := &globCharSet{}
	i := here + 1
	if i < len(t) && t[i] == '^' {
		cls.neg = true
		i++
	}
	// set 里是单个字面量还是区间；区间两端都是字面量才算
	type member struct {
		lo, hi rune
	}
	var set []member
	for {
		if i >= len(t) {
			return nil, 0, globError("unterminated character set", here)
		}
		this := t[i]
		if this == ']' && len(set) > 0 {
			i++
			break
		}
		thisLen := 1
		var code1 member
		lit1 := true
		if this == '\\' {
			i++
			if i >= len(t) {
				return nil, 0, globError("bad escape (end of pattern)", len(t)-1)
			}
			thisLen = 2
			r, lit, ok, next := classEscape(t, i)
			if !ok {
				return nil, 0, globError("bad escape \\"+string(t[i]), i-1)
			}
			lit1 = lit
			code1 = member{r, r}
			i = next
		} else {
			code1 = member{this, this}
			i++
		}
		if i < len(t) && t[i] == '-' {
			i++
			if i >= len(t) {
				return nil, 0, globError("unterminated character set", here)
			}
			that := t[i]
			thatLen := 1
			if that == ']' {
				// `[a-]`：a 和字面量 -
				set = append(set, code1, member{'-', '-'})
				i++
				break
			}
			var code2 member
			lit2 := true
			if that == '\\' {
				i++
				if i >= len(t) {
					return nil, 0, globError("bad escape (end of pattern)", len(t)-1)
				}
				thatLen = 2
				r, lit, ok, next := classEscape(t, i)
				if !ok {
					return nil, 0, globError("bad escape \\"+string(t[i]), i-1)
				}
				lit2 = lit
				code2 = member{r, r}
				i = next
			} else {
				code2 = member{that, that}
				i++
			}
			if !lit1 || !lit2 || code2.hi < code1.lo {
				start := i - thisLen - 1 - thatLen
				msg := "bad character range " + string(t[start:start+thisLen]) + "-" + string(t[i-thatLen:i])
				return nil, 0, globError(msg, start)
			}
			set = append(set, member{code1.lo, code2.hi})
			continue
		}
		set = append(set, code1)
	}
	for _, m := range set {
		cls.ranges = append(cls.ranges, [2]rune{m.lo, m.hi})
	}
	return cls, i, nil
}

// classEscape：_class_escape——字符类里的转义。t[i] 是反斜杠后面的那个字符。
// 返回字面量（lit=true）或「不是字面量」（\d 这类别名，翻译出来的文本里不会有）；不认识的是 ok=false。
// 十六进制转义后面的位数不够、八进制超出范围这些同样是 ok=false（位置按那边的规矩各不相同，
// 翻译出来的文本里碰不到，不细分）。
func classEscape(t []rune, i int) (r rune, lit bool, ok bool, next int) {
	c := t[i]
	if r, ok := classEscapes[c]; ok {
		return r, true, true, i + 1
	}
	switch c {
	case 'd', 'D', 's', 'S', 'w', 'W':
		return 0, false, false, i + 1
	case 'x', 'u', 'U':
		width := map[rune]int{'x': 2, 'u': 4, 'U': 8}[c]
		v, n := 0, 0
		for n < width && i+1+n < len(t) && isHex(t[i+1+n]) {
			v = v*16 + hexVal(t[i+1+n])
			n++
		}
		if n != width {
			return 0, false, false, i + 1 + n
		}
		return rune(v), true, true, i + 1 + n
	case 'N':
		return 0, false, false, i + 1
	}
	if '0' <= c && c <= '7' {
		v := int(c - '0')
		n := 0
		for n < 2 && i+1+n < len(t) && '0' <= t[i+1+n] && t[i+1+n] <= '7' {
			v = v*8 + int(t[i+1+n]-'0')
			n++
		}
		if v > 0o377 {
			return 0, false, false, i + 1 + n
		}
		return rune(v), true, true, i + 1 + n
	}
	if isASCIILetter(c) || isASCIIDigit(c) {
		return 0, false, false, i + 1
	}
	return c, true, true, i + 1
}

func isHex(c rune) bool {
	return '0' <= c && c <= '9' || 'a' <= c && c <= 'f' || 'A' <= c && c <= 'F'
}

func hexVal(c rune) int {
	switch {
	case c <= '9':
		return int(c - '0')
	case c <= 'F':
		return int(c-'A') + 10
	}
	return int(c-'a') + 10
}

// ─────────────────────────────────────────────────────────────
// 匹配
// ─────────────────────────────────────────────────────────────

// foldEq：不分大小写的「相等」——Python 正则的 IGNORECASE 对单个字符的规矩：先比简单大小写映射下的
// 小写，再比「小写之后再大写」（有的字母大写后与小写的大写不是同一个）。用的是简单映射而不是
// str.lower()：带点的大写 I（U+0130）在 str.lower() 里变成两个字符，在正则里小写就是 i。
func foldEq(a, b rune) bool {
	if a == b {
		return true
	}
	la, lb := unicode.ToLower(a), unicode.ToLower(b)
	return la == lb || unicode.ToUpper(la) == unicode.ToUpper(lb)
}

// eats：这个成分能不能吃掉一个字符。
func (it *globItem) eats(r rune) bool {
	switch it.kind {
	case globDot:
		return true // DOTALL
	case globClass:
		return it.cls.has(r)
	}
	return r == it.lit || foldEq(r, it.lit)
}

func (c *globCharSet) has(r rune) bool {
	// IGNORECASE：字符本身、它的小写、它的大写，任何一个在集合里就算命中
	inside := c.rawHas(r) || c.rawHas(firstRune(py.Lower(string(r)))) || c.rawHas(unicode.ToUpper(r))
	if c.neg {
		return !inside
	}
	return inside
}

func (c *globCharSet) rawHas(r rune) bool {
	for _, rg := range c.ranges {
		if rg[0] <= r && r <= rg[1] {
			return true
		}
	}
	return false
}

func firstRune(s string) rune {
	r, _ := utf8.DecodeRuneInString(s)
	return r
}

// GlobMatch：workflow 的分支 / 路径过滤通配——* 不跨 /，** 任意，? 一个非 / 字符，[...] 字符类，不分大小写。
// 模式编译不出来（空字符类这类写法）返回的 err 是 Python 那边的 re.error（那边的调用处没有接，是 500）。
func GlobMatch(pattern, value string) (bool, error) {
	items, err := compileGlob(pattern)
	if err != nil {
		return false, err
	}
	return globMatchItems(items, []rune(value), 0, map[[2]int]bool{}), nil
}

func globMatchItems(items []globItem, value []rune, pos int, memo map[[2]int]bool) bool {
	if len(items) == 0 {
		return pos == len(value) // 结尾的 \Z
	}
	key := [2]int{len(items), pos}
	if memo[key] {
		return false
	}
	memo[key] = true
	it := items[0]
	rest := items[1:]
	if it.star {
		// 贪婪：先多吃，不够再退
		end := pos
		for end < len(value) && it.eats(value[end]) {
			end++
		}
		for p := end; p >= pos; p-- {
			if globMatchItems(rest, value, p, memo) {
				return true
			}
		}
		return false
	}
	if pos < len(value) && it.eats(value[pos]) {
		return globMatchItems(rest, value, pos+1, memo)
	}
	return false
}
