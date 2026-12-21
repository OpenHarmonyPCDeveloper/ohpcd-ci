package runs

// 值模型：这一段把 Python 版（ohpcd_control/runs）里的值原样搬过来。workflow 文本是 PyYAML 读出来的对象，
// 键不一定是字符串（裸键 on 是布尔 True），值可能是日期、二进制；表达式的计算也在这些值上进行。
// 所以不换成强类型的结构体，而是按 Python 的语义比较、哈希、转成文字：
//
//	nil          None
//	bool
//	*big.Int     int（不限位数）
//	float64      float
//	string       str
//	*List        list
//	*Tuple       tuple
//	*Dict        dict（键可以是任意的可哈希值；保持插入序）
//	*Set         set
//	[]byte       bytes
//	Date         datetime.date
//	DateTime     datetime.datetime

import (
	"bytes"
	"encoding/binary"
	"errors"
	"fmt"
	"math"
	"math/big"
	"strings"

	"github.com/OpenHarmonyPCDeveloper/ohpcd-kernel/py"
)

// 任务类型与结果文件路径（Runner 契约 PROTOCOL.md §3.13）。
const (
	TaskType           = "ci.actions"
	ResultArtifactPath = ".ohpcd-ci/job-result.json"
)

const (
	MaxWorkflowBytes      = 256 * 1024
	MaxJobs               = 256
	MaxSteps              = 100
	MaxTimeoutMinutes     = 43_200 // 30 天
	DefaultTimeoutMinutes = 360
	MaxEnvValue           = 16 * 1024
)

// JobConditionRoots：job 级 if 能看到的上下文根。
var JobConditionRoots = map[string]bool{"github": true, "needs": true, "inputs": true, "vars": true}

// WorkflowError：workflow 不在支持的子集内或本身不合法（Python 版的 WorkflowError）。
// message 会原样进 run.error（startup_failure 的原因）。
type WorkflowError struct{ Msg string }

func (e *WorkflowError) Error() string { return e.Msg }

func wfErr(format string, args ...any) error {
	return &WorkflowError{Msg: fmt.Sprintf(format, args...)}
}

// ExprError：表达式有误。code 是稳定的错误类别，三份实现（Python / 控制面的 Go 版 / Runner 的 Go 版）
// 共用同一组——一致性语料 expr-cases.json 按它断言，不按报错原文：
//
//	syntax     语法错误（写错的字面量、缺括号、算术、字面量后面直接取属性、空的 ${{ }}……）
//	mixed      if 里把 ${{ }} 和别的文字混在一起
//	root       引用了这里不可用的上下文名
//	function   调用了不认识的函数（控制面不实现 hashFiles，它也算不认识）
//	argument   函数参数个数或类型不对；format 的格式串写错；字符串位置上出现了数组或对象
type ExprError struct {
	Code string
	Msg  string
}

func (e *ExprError) Error() string { return e.Msg }

func exprErr(format string, args ...any) error {
	return &ExprError{Code: "syntax", Msg: fmt.Sprintf(format, args...)}
}

func exprErrCode(code, format string, args ...any) error {
	return &ExprError{Code: code, Msg: fmt.Sprintf(format, args...)}
}

// 没接住的异常（Python 那边会直接变成 500 的 TypeError / ValueError 这类）用 py.InternalError 表示，
// 与接口层其余部分同一套：Kind 是异常类名，由 HTTP 层回 500。Go 版照原样报出来——这是沿用自 Python 版的缺陷，
// 金样也是按这个行为录的；要改的话连同 testdata 里金样对应的条目一起改。
func raised(class, format string, args ...any) error {
	return &py.InternalError{Kind: class, Msg: fmt.Sprintf(format, args...)}
}

// asRaised：py 包里的错误对象（*py.ValueError 等）换成同一形状的内部错误；已经是的不动。
func asRaised(err error) error {
	switch e := err.(type) {
	case nil:
		return nil
	case *py.InternalError:
		return e
	case *py.ValueError:
		return raised("ValueError", "%s", e.Msg)
	}
	return raised("ValueError", "%s", err.Error())
}

func typeErr(format string, args ...any) error  { return raised("TypeError", format, args...) }
func valueErr(format string, args ...any) error { return raised("ValueError", format, args...) }

// ─────────────────────────────────────────────────────────────
// 容器
// ─────────────────────────────────────────────────────────────

type List struct{ Items []any }

type Tuple struct{ Items []any }

// Dict：保持插入序的字典。键按 Python 的相等性查找（1 / 1.0 / True 是同一个键），第一次插入的那个键对象保留。
type Dict struct {
	keys  []any
	vals  []any
	index map[uint64][]int // 哈希 → 键所在的下标
}

func NewDict() *Dict { return &Dict{index: map[uint64][]int{}} }

func (d *Dict) Len() int { return len(d.keys) }

// Find：按键找下标；没有就 false。
func (d *Dict) Find(key any) (int, bool) {
	h, ok := pyHash(key)
	if !ok {
		return 0, false
	}
	for _, i := range d.index[h] {
		if pyEq(d.keys[i], key) {
			return i, true
		}
	}
	return 0, false
}

func (d *Dict) Has(key any) bool { _, ok := d.Find(key); return ok }

// Get：d.get(key)——取不到给 nil（调用方要区分「键不在」时用 Find）。
func (d *Dict) Get(key any) any {
	if i, ok := d.Find(key); ok {
		return d.vals[i]
	}
	return nil
}

func (d *Dict) Keys() []any { return append([]any(nil), d.keys...) }

// Set：mapping[key] = value。键不可哈希时是 Python 的 TypeError。
func (d *Dict) Set(key, val any) error {
	if i, ok := d.Find(key); ok {
		d.vals[i] = val
		return nil
	}
	h, ok := pyHash(key)
	if !ok {
		return typeErr("unhashable type: '%s'", pyTypeName(key))
	}
	d.keys = append(d.keys, key)
	d.vals = append(d.vals, val)
	d.index[h] = append(d.index[h], len(d.keys)-1)
	return nil
}

// Update：d.update(other)。
func (d *Dict) Update(other *Dict) error {
	for i, k := range other.keys {
		if err := d.Set(k, other.vals[i]); err != nil {
			return err
		}
	}
	return nil
}

// Copy：dict(d)——浅拷贝，键序不变。
func (d *Dict) Copy() *Dict {
	out := NewDict()
	_ = out.Update(d)
	return out
}

// Merge：{**a, **b}。
func dictMerge(a, b *Dict) (*Dict, error) {
	out := a.Copy()
	if err := out.Update(b); err != nil {
		return nil, err
	}
	return out, nil
}

// Set：保持插入序的集合（Python 的 set 迭代顺序取决于哈希，这里按插入序——只影响 str() 的文字）。
type Set struct {
	items []any
	index map[uint64][]int
}

func NewSet() *Set { return &Set{index: map[uint64][]int{}} }

func (s *Set) Len() int { return len(s.items) }

func (s *Set) Has(v any) bool {
	h, ok := pyHash(v)
	if !ok {
		return false
	}
	for _, i := range s.index[h] {
		if pyEq(s.items[i], v) {
			return true
		}
	}
	return false
}

func (s *Set) Add(v any) error {
	if s.Has(v) {
		return nil
	}
	h, ok := pyHash(v)
	if !ok {
		return typeErr("unhashable type: '%s'", pyTypeName(v))
	}
	s.items = append(s.items, v)
	s.index[h] = append(s.index[h], len(s.items)-1)
	return nil
}

// Date：datetime.date。
type Date struct{ Y, M, D int }

// DateTime：datetime.datetime。Off 是 UTC 以东的秒数，nil 表示不带时区。
type DateTime struct {
	Y, M, D, H, Min, S, Us int
	Off                    *int
}

func (d Date) iso() string { return fmt.Sprintf("%04d-%02d-%02d", d.Y, d.M, d.D) }

// iso：datetime.isoformat()——微秒为 0 时不写小数部分；时区写成 ±HH:MM。
func (t DateTime) iso() string {
	s := fmt.Sprintf("%04d-%02d-%02dT%02d:%02d:%02d", t.Y, t.M, t.D, t.H, t.Min, t.S)
	if t.Us != 0 {
		s += fmt.Sprintf(".%06d", t.Us)
	}
	if t.Off != nil {
		off := *t.Off
		sign := "+"
		if off < 0 {
			sign, off = "-", -off
		}
		s += fmt.Sprintf("%s%02d:%02d", sign, off/3600, off%3600/60)
	}
	return s
}

// ─────────────────────────────────────────────────────────────
// 相等、哈希、大小
// ─────────────────────────────────────────────────────────────

func isNum(v any) bool {
	switch v.(type) {
	case bool, *big.Int, float64:
		return true
	}
	return false
}

// bigOf：数字（bool / int / float）→ 精确的 big.Float。float 先转成整数（尾数 × 2 的幂），不丢位。
func bigOf(v any) (*big.Float, bool) {
	switch x := v.(type) {
	case bool:
		if x {
			return new(big.Float).SetInt64(1), true
		}
		return new(big.Float), true
	case *big.Int:
		return new(big.Float).SetInt(x), true
	case float64:
		if math.IsNaN(x) || math.IsInf(x, 0) {
			return nil, false
		}
		bits := math.Float64bits(x)
		exp := int((bits>>52)&0x7ff) - 1075
		mant := bits & (1<<52 - 1)
		if (bits>>52)&0x7ff != 0 {
			mant |= 1 << 52
		} else {
			exp = -1074
		}
		m := new(big.Float).SetUint64(mant)
		p := new(big.Float).SetMantExp(m, exp)
		if x < 0 {
			p.Neg(p)
		}
		return p, true
	}
	return nil, false
}

// numEq：数字之间按数值比，整数与浮点之间不丢精度（2**53 + 1 不等于 float(2**53 + 1)）。NaN 不等于任何值。
func numEq(a, b any) bool {
	af, aok := a.(float64)
	bf, bok := b.(float64)
	if aok && bok {
		return af == bf
	}
	x, ok := bigOf(a)
	if !ok {
		return false
	}
	y, ok := bigOf(b)
	if !ok {
		return false
	}
	return x.Cmp(y) == 0
}

// pyEq：Python 的 `==`。数字按数值比；list / dict / set 按内容比；其余按类型和值比。
func pyEq(a, b any) bool { return pyEqDepth(a, b, 0) }

func pyEqDepth(a, b any, depth int) bool {
	if depth > 100 {
		return true
	}
	if a == nil || b == nil {
		return a == nil && b == nil
	}
	switch x := a.(type) {
	case bool, *big.Int, float64:
		return isNum(b) && numEq(a, b)
	case string:
		y, ok := b.(string)
		return ok && x == y
	case *List:
		y, ok := b.(*List)
		return ok && (x == y || seqEq(x.Items, y.Items, depth))
	case *Tuple:
		y, ok := b.(*Tuple)
		return ok && (x == y || seqEq(x.Items, y.Items, depth))
	case *Dict:
		y, ok := b.(*Dict)
		if !ok || x.Len() != y.Len() {
			return false
		}
		if x == y {
			return true
		}
		for i, k := range x.keys {
			j, ok := y.Find(k)
			if !ok || !pyEqDepth(x.vals[i], y.vals[j], depth+1) {
				return false
			}
		}
		return true
	case *Set:
		y, ok := b.(*Set)
		if !ok || x.Len() != y.Len() {
			return false
		}
		for _, item := range x.items {
			if !y.Has(item) {
				return false
			}
		}
		return true
	case []byte:
		y, ok := b.([]byte)
		return ok && bytes.Equal(x, y)
	case Date:
		y, ok := b.(Date)
		return ok && x == y
	case DateTime:
		y, ok := b.(DateTime)
		if !ok {
			return false
		}
		if (x.Off == nil) != (y.Off == nil) {
			return false
		}
		if x.Off == nil {
			return x == y
		}
		// 带时区的按同一时刻比
		return x.utcSeconds() == y.utcSeconds() && x.Us == y.Us
	}
	return false
}

func seqEq(a, b []any, depth int) bool {
	if len(a) != len(b) {
		return false
	}
	for i := range a {
		if !pyEqDepth(a[i], b[i], depth+1) {
			return false
		}
	}
	return true
}

// utcSeconds：不带时区的字段换算成距 epoch 的秒数，再按时区偏移换算（只用来比较）。
func (t DateTime) utcSeconds() int64 {
	days := int64(daysFromCivil(t.Y, t.M, t.D))
	return days*86400 + int64(t.H)*3600 + int64(t.Min)*60 + int64(t.S) - int64(*t.Off)
}

// daysFromCivil：公历日期 → 距 1970-01-01 的天数（Howard Hinnant 的算法）。
func daysFromCivil(y, m, d int) int {
	if m <= 2 {
		y--
	}
	era := y / 400
	if y < 0 && y%400 != 0 {
		era--
	}
	yoe := y - era*400
	var mp int
	if m > 2 {
		mp = m - 3
	} else {
		mp = m + 9
	}
	doy := (153*mp+2)/5 + d - 1
	doe := yoe*365 + yoe/4 - yoe/100 + doy
	return era*146097 + doe - 719468
}

var pyHashModulus = new(big.Int).Sub(new(big.Int).Lsh(big.NewInt(1), 61), big.NewInt(1))

func intHash(n *big.Int) uint64 {
	m := new(big.Int).Mod(n, pyHashModulus) // 欧几里得模，结果非负
	return m.Uint64()
}

// pyHash：按 Python 的规矩——整数与整数值的浮点是同一个哈希（1 / 1.0 / True 是同一个键）。
// list / dict / set 不可哈希。
func pyHash(v any) (uint64, bool) {
	switch x := v.(type) {
	case nil:
		return 0x9e3779b97f4a7c15, true
	case bool:
		if x {
			return 1, true
		}
		return 0, true
	case *big.Int:
		return intHash(x), true
	case float64:
		if math.IsNaN(x) {
			return 0x7ff8000000000000, true
		}
		if math.IsInf(x, 0) {
			return 0x3141592653589793, true
		}
		if x == math.Trunc(x) {
			bf, _ := bigOf(x)
			n, _ := bf.Int(nil)
			return intHash(n), true
		}
		return math.Float64bits(x), true
	case string:
		return fnvHashString(x), true
	case []byte:
		h := uint64(14695981039346656037)
		for _, c := range x {
			h = (h ^ uint64(c)) * 1099511628211
		}
		return h, true
	case *Tuple:
		h := uint64(0x345678)
		for _, item := range x.Items {
			ih, ok := pyHash(item)
			if !ok {
				return 0, false
			}
			h = (h * 1000003) ^ ih
		}
		return h, true
	case Date:
		return fnvHashString(fmt.Sprintf("D%d-%d-%d", x.Y, x.M, x.D)), true
	case DateTime:
		off := int64(-1 << 62)
		if x.Off != nil {
			off = int64(*x.Off)
		}
		return fnvHashString(fmt.Sprintf("T%d-%d-%d-%d-%d-%d-%d-%d", x.Y, x.M, x.D, x.H, x.Min, x.S, x.Us, off)), true
	}
	return 0, false
}

func fnvHashString(s string) uint64 {
	h := uint64(14695981039346656037)
	for i := 0; i < len(s); i++ {
		h = (h ^ uint64(s[i])) * 1099511628211
	}
	return h
}

// pyCompare：Python 的 `a < b` 用在排序上的那几种——字符串按码位，数字按数值；别的组合是 TypeError。
func pyCompare(a, b any) (int, error) {
	as, aok := a.(string)
	bs, bok := b.(string)
	if aok && bok {
		return strings.Compare(as, bs), nil
	}
	if isNum(a) && isNum(b) {
		x, ok := bigOf(a)
		y, ok2 := bigOf(b)
		if ok && ok2 {
			return x.Cmp(y), nil
		}
		af, _ := a.(float64)
		bf, _ := b.(float64)
		return floatCmp(af, bf), nil
	}
	return 0, typeErr("'<' not supported between instances of '%s' and '%s'", pyTypeName(a), pyTypeName(b))
}

func floatCmp(a, b float64) int {
	switch {
	case a < b:
		return -1
	case a > b:
		return 1
	}
	return 0
}

// pySorted：Python 的 sorted()，对少量元素用的就是二分插入排序——比较的先后与出错时报的操作数顺序照此还原。
func pySorted(items []any) ([]any, error) {
	out := make([]any, 0, len(items))
	for _, item := range items {
		lo, hi := 0, len(out)
		for lo < hi {
			mid := (lo + hi) / 2
			c, err := pyCompare(out[mid], item)
			if err != nil {
				return nil, err
			}
			if c < 0 {
				lo = mid + 1
			} else {
				hi = mid
			}
		}
		out = append(out, nil)
		copy(out[lo+1:], out[lo:])
		out[lo] = item
	}
	return out, nil
}

// ─────────────────────────────────────────────────────────────
// 类型名、str()、repr()、真值
// ─────────────────────────────────────────────────────────────

func pyTypeName(v any) string {
	switch v.(type) {
	case nil:
		return "NoneType"
	case bool:
		return "bool"
	case *big.Int:
		return "int"
	case float64:
		return "float"
	case string:
		return "str"
	case *List:
		return "list"
	case *Tuple:
		return "tuple"
	case *Dict:
		return "dict"
	case *Set:
		return "set"
	case []byte:
		return "bytes"
	case Date:
		return "date"
	case DateTime:
		return "datetime"
	}
	return fmt.Sprintf("%T", v)
}

// pyStr：Python 的 str()。
func pyStr(v any) string { return pyStrDepth(v, 0) }

func pyStrDepth(v any, depth int) string {
	if depth > 40 {
		return "..."
	}
	switch x := v.(type) {
	case nil:
		return "None"
	case bool:
		if x {
			return "True"
		}
		return "False"
	case *big.Int:
		return x.String()
	case float64:
		return py.FloatRepr(x)
	case string:
		return x
	case *List:
		return "[" + joinRepr(x.Items, depth+1) + "]"
	case *Tuple:
		switch len(x.Items) {
		case 0:
			return "()"
		case 1:
			return "(" + pyReprDepth(x.Items[0], depth+1) + ",)"
		}
		return "(" + joinRepr(x.Items, depth+1) + ")"
	case *Dict:
		parts := make([]string, 0, len(x.keys))
		for i, k := range x.keys {
			parts = append(parts, pyReprDepth(k, depth+1)+": "+pyReprDepth(x.vals[i], depth+1))
		}
		return "{" + strings.Join(parts, ", ") + "}"
	case *Set:
		if len(x.items) == 0 {
			return "set()"
		}
		return "{" + joinRepr(x.items, depth+1) + "}"
	case []byte:
		return pyBytesRepr(x)
	case Date:
		return x.iso()
	case DateTime:
		return x.iso()
	}
	return fmt.Sprintf("%v", v)
}

func joinRepr(items []any, depth int) string {
	parts := make([]string, len(items))
	for i, item := range items {
		parts[i] = pyReprDepth(item, depth)
	}
	return strings.Join(parts, ", ")
}

// pyRepr：Python 的 repr()。
func pyRepr(v any) string { return pyReprDepth(v, 0) }

func pyReprDepth(v any, depth int) string {
	if s, ok := v.(string); ok {
		return py.ReprStr(s)
	}
	return pyStrDepth(v, depth)
}

// pyBytesRepr：repr(bytes)——可打印的 ASCII 原样，\n \r \t 用短写法，其余写成 \xHH。
func pyBytesRepr(b []byte) string {
	quote := byte('\'')
	hasSingle, hasDouble := false, false
	for _, c := range b {
		hasSingle = hasSingle || c == '\''
		hasDouble = hasDouble || c == '"'
	}
	if hasSingle && !hasDouble {
		quote = '"'
	}
	var sb strings.Builder
	sb.WriteString("b")
	sb.WriteByte(quote)
	for _, c := range b {
		switch {
		case c == quote || c == '\\':
			sb.WriteByte('\\')
			sb.WriteByte(c)
		case c == '\n':
			sb.WriteString(`\n`)
		case c == '\r':
			sb.WriteString(`\r`)
		case c == '\t':
			sb.WriteString(`\t`)
		case c < 0x20 || c >= 0x7f:
			fmt.Fprintf(&sb, `\x%02x`, c)
		default:
			sb.WriteByte(c)
		}
	}
	sb.WriteByte(quote)
	return sb.String()
}

// pyTruth：Python 的 bool()。
func pyTruth(v any) bool {
	switch x := v.(type) {
	case nil:
		return false
	case bool:
		return x
	case *big.Int:
		return x.Sign() != 0
	case float64:
		return x != 0
	case string:
		return x != ""
	case *List:
		return len(x.Items) != 0
	case *Tuple:
		return len(x.Items) != 0
	case *Dict:
		return x.Len() != 0
	case *Set:
		return x.Len() != 0
	case []byte:
		return len(x) != 0
	}
	return true
}

// pyIter：Python 的 for 循环——list / tuple 逐项，dict 逐键，str 逐字符；其余是 TypeError。
func pyIter(v any) ([]any, error) {
	switch x := v.(type) {
	case *List:
		return x.Items, nil
	case *Tuple:
		return x.Items, nil
	case *Dict:
		return x.keys, nil
	case *Set:
		return x.items, nil
	case string:
		rs := []rune(x)
		out := make([]any, len(rs))
		for i, r := range rs {
			out[i] = string(r)
		}
		return out, nil
	}
	return nil, typeErr("'%s' object is not iterable", pyTypeName(v))
}

// asList：是 list 才给出内容（tuple 在 Python 里不是 list）。
func asList(v any) (*List, bool) {
	x, ok := v.(*List)
	return x, ok
}

// asDict：是 dict 才给出内容。
func asDict(v any) (*Dict, bool) {
	x, ok := v.(*Dict)
	return x, ok
}

// asStr：是 str 才给出内容。
func asStr(v any) (string, bool) {
	x, ok := v.(string)
	return x, ok
}

// pyIsInt：Python 的 isinstance(x, int)——bool 也算。
func pyIsInt(v any) bool {
	_, ok := v.(*big.Int)
	return ok || v == true || v == false
}

// asBig：int 或 bool → 整数值（其余 nil）。
func asBig(v any) *big.Int {
	switch x := v.(type) {
	case bool:
		if x {
			return big.NewInt(1)
		}
		return big.NewInt(0)
	case *big.Int:
		return x
	}
	return nil
}

// bytesOf：float64 的小端字节（金样里 float 的 bits 字段）。
func bytesOf(f float64) []byte {
	b := make([]byte, 8)
	binary.LittleEndian.PutUint64(b, math.Float64bits(f))
	return b
}

// IsRaised：err 是不是 Python 那边的 500（没接住的异常，不是业务错误）。
func IsRaised(err error) bool {
	var r *py.InternalError
	return errors.As(err, &r)
}
