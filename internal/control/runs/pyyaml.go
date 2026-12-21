package runs

// PyYAML 的读法在 Go 里的等价实现：workflow 文本是给 PyYAML（6.0.4，Python 3.12）读的，哪些写法读成布尔、
// 哪些读成日期、合并键怎么并、出错时是哪种错——都决定了后面的编译结果。这里用 yaml.v3 只做语法解析（拿到节点树），
// 类型的判定与对象的构造按 PyYAML 的规矩自己走，好让两边读出同一个对象。
//
// 与 PyYAML 不完全相同的地方（都是边角写法，见包文档的「已知差别」）：
//   - 非特定标签 `!` 在节点树里分辨不出来：`! yes` 与裸的 `yes` 结果相同（都是 True），
//     但 `! 'yes'` 那边是 True、这里是字符串
//   - 报错原文出自两套解析器，只保证「是不是 YAML 错误」一致

import (
	"errors"
	"fmt"
	"io"
	"math"
	"math/big"
	"strings"

	"gopkg.in/yaml.v3"

	"github.com/OpenHarmonyPCDeveloper/ohpcd-kernel/py"
	"github.com/OpenHarmonyPCDeveloper/ohpcd-kernel/pyre"
)

// YAMLError：PyYAML 报的错（yaml.YAMLError）。文案出自 yaml.v3，与 Python 的原文不逐字相同。
type YAMLError struct{ Msg string }

func (e *YAMLError) Error() string { return e.Msg }

func yamlErrf(format string, args ...any) error {
	return &YAMLError{Msg: fmt.Sprintf(format, args...)}
}

const tagPrefix = "tag:yaml.org,2002:"

const (
	tagStr       = tagPrefix + "str"
	tagNull      = tagPrefix + "null"
	tagBool      = tagPrefix + "bool"
	tagInt       = tagPrefix + "int"
	tagFloat     = tagPrefix + "float"
	tagBinary    = tagPrefix + "binary"
	tagTimestamp = tagPrefix + "timestamp"
	tagSeq       = tagPrefix + "seq"
	tagMap       = tagPrefix + "map"
	tagOmap      = tagPrefix + "omap"
	tagPairs     = tagPrefix + "pairs"
	tagSet       = tagPrefix + "set"
	tagMerge     = tagPrefix + "merge"
	tagValue     = tagPrefix + "value"
)

// ─────────────────────────────────────────────────────────────
// 隐式解析：没有标签的标量按 PyYAML 的正则判定类型
// ─────────────────────────────────────────────────────────────

var (
	reYAMLBool = pyre.MustCompile(
		`(?:yes|Yes|YES|no|No|NO|true|True|TRUE|false|False|FALSE|on|On|ON|off|Off|OFF)\Z`)
	reYAMLFloat = pyre.MustCompile(
		`(?:[-+]?(?:[0-9][0-9_]*)\.[0-9_]*(?:[eE][-+][0-9]+)?` +
			`|\.[0-9][0-9_]*(?:[eE][-+][0-9]+)?` +
			`|[-+]?[0-9][0-9_]*(?::[0-5]?[0-9])+\.[0-9_]*` +
			`|[-+]?\.(?:inf|Inf|INF)` +
			`|\.(?:nan|NaN|NAN))\Z`)
	reYAMLInt = pyre.MustCompile(
		`(?:[-+]?0b[0-1_]+` +
			`|[-+]?0[0-7_]+` +
			`|[-+]?(?:0|[1-9][0-9_]*)` +
			`|[-+]?0x[0-9a-fA-F_]+` +
			`|[-+]?[1-9][0-9_]*(?::[0-5]?[0-9])+)\Z`)
	reYAMLMerge = pyre.MustCompile(`(?:<<)\Z`)
	reYAMLNull  = pyre.MustCompile(`(?:~|null|Null|NULL|)\Z`)
	reYAMLValue = pyre.MustCompile(`(?:=)\Z`)
)

type implicitRule struct {
	tag   string
	match func(string) bool
}

// implicitRules：按首字符登记、按登记顺序尝试（Resolver.add_implicit_resolver 的顺序）。
var implicitRules [256][]implicitRule

func init() {
	add := func(tag string, match func(string) bool, first string) {
		for i := 0; i < len(first); i++ {
			implicitRules[first[i]] = append(implicitRules[first[i]], implicitRule{tag, match})
		}
	}
	match := func(re *pyre.Regexp) func(string) bool {
		return func(s string) bool { _, _, ok := re.Match(s); return ok }
	}
	add(tagBool, match(reYAMLBool), "yYnNtTfFoO")
	add(tagFloat, match(reYAMLFloat), "-+0123456789.")
	add(tagInt, match(reYAMLInt), "-+0123456789")
	add(tagMerge, match(reYAMLMerge), "<")
	add(tagNull, match(reYAMLNull), "~nN")
	add(tagTimestamp, match(reYAMLTimestamp()), "0123456789")
	add(tagValue, match(reYAMLValue), "=")
}

// reYAMLTimestamp：resolver 里的时间戳正则（构造器里还有一份要求整串匹配的，见 parseTimestamp）。
func reYAMLTimestamp() *pyre.Regexp {
	return pyre.MustCompile(
		`(?:[0-9][0-9][0-9][0-9]-[0-9][0-9]-[0-9][0-9]` +
			`|[0-9][0-9][0-9][0-9]-[0-9][0-9]?-[0-9][0-9]?(?:[Tt]|[ \t]+)[0-9][0-9]?:[0-9][0-9]:[0-9][0-9]` +
			`(?:\.[0-9]*)?(?:[ \t]*(?:Z|[-+][0-9][0-9]?(?::[0-9][0-9])?))?)\Z`)
}

// resolveTag：BaseResolver.resolve 对标量的隐式解析。
func resolveTag(text string) string {
	if text == "" {
		// 空串只查登记在空串名下的解析器（只有 null）
		return tagNull
	}
	for _, rule := range implicitRules[text[0]] {
		if rule.match(text) {
			return rule.tag
		}
	}
	return tagStr
}

// ─────────────────────────────────────────────────────────────
// 节点树
// ─────────────────────────────────────────────────────────────

type nodeKind int

const (
	kindScalar nodeKind = iota + 1
	kindSeq
	kindMap
)

func (k nodeKind) name() string {
	switch k {
	case kindScalar:
		return "scalar"
	case kindSeq:
		return "sequence"
	}
	return "mapping"
}

// ynode：yaml.v3 的节点树换成的自有节点——别名已经指回原节点（同一节点对象，与 PyYAML 的 composer 相同）。
type ynode struct {
	kind  nodeKind
	tag   string // 显式标签（规范成 tag:yaml.org,2002:xxx 的形式）；空串 = 没写标签，类型由读法决定
	text  string // 标量的原文
	plain bool   // 没加引号 / 不是块标量的标量（只有这种才做隐式解析）
	items []*ynode
	pairs []ypair
}

type ypair struct{ k, v *ynode }

// effTag：这个节点在 PyYAML 里的 tag——显式标签照写；其余：裸标量隐式解析，带引号的 / 块标量是 str，
// 序列是 seq，映射是 map。
func (n *ynode) effTag() string {
	if n.tag != "" {
		return n.tag
	}
	switch {
	case n.kind == kindScalar && n.plain:
		return resolveTag(n.text)
	case n.kind == kindScalar:
		return tagStr
	case n.kind == kindSeq:
		return tagSeq
	}
	return tagMap
}

type treeBuilder struct {
	memo    map[*yaml.Node]*ynode
	anchors map[string]bool
}

// convert：按文档顺序（先序）走一遍节点树。重复的锚在这里查——PyYAML 在 composer 阶段就报错，
// 早于任何构造期的错误。
func (b *treeBuilder) convert(n *yaml.Node) (*ynode, error) {
	if y, ok := b.memo[n]; ok {
		return y, nil
	}
	y := &ynode{}
	b.memo[n] = y
	if n.Anchor != "" {
		if b.anchors[n.Anchor] {
			return nil, yamlErrf("found duplicate anchor; first occurrence '%s', second occurrence '%s'", n.Anchor, n.Anchor)
		}
		b.anchors[n.Anchor] = true
	}
	switch n.Kind {
	case yaml.DocumentNode:
		if len(n.Content) == 0 {
			y.kind, y.plain = kindScalar, true
			return y, nil
		}
		return b.convert(n.Content[0])
	case yaml.AliasNode:
		if n.Alias == nil {
			return nil, yamlErrf("unknown anchor referenced")
		}
		return b.convert(n.Alias)
	case yaml.ScalarNode:
		y.kind = kindScalar
		y.text = n.Value
		y.plain = n.Style&(yaml.SingleQuotedStyle|yaml.DoubleQuotedStyle|yaml.LiteralStyle|yaml.FoldedStyle) == 0
		if n.Style&yaml.TaggedStyle != 0 {
			y.tag = normalizeTag(n.Tag)
		}
	case yaml.SequenceNode:
		y.kind = kindSeq
		if n.Style&yaml.TaggedStyle != 0 {
			y.tag = normalizeTag(n.Tag)
		}
		for _, c := range n.Content {
			item, err := b.convert(c)
			if err != nil {
				return nil, err
			}
			y.items = append(y.items, item)
		}
	case yaml.MappingNode:
		y.kind = kindMap
		if n.Style&yaml.TaggedStyle != 0 {
			y.tag = normalizeTag(n.Tag)
		}
		for i := 0; i+1 < len(n.Content); i += 2 {
			k, err := b.convert(n.Content[i])
			if err != nil {
				return nil, err
			}
			v, err := b.convert(n.Content[i+1])
			if err != nil {
				return nil, err
			}
			y.pairs = append(y.pairs, ypair{k, v})
		}
	default:
		return nil, yamlErrf("unexpected node kind %d", n.Kind)
	}
	return y, nil
}

// normalizeTag：yaml.v3 的 !!xxx 写法换成完整形式，其余（!custom、%TAG 展开后的完整标签）照原样。
func normalizeTag(tag string) string {
	if strings.HasPrefix(tag, "!!") {
		return tagPrefix + tag[2:]
	}
	return tag
}

// ─────────────────────────────────────────────────────────────
// 构造
// ─────────────────────────────────────────────────────────────

type loader struct {
	constructed map[*ynode]any
	recursive   map[*ynode]bool
	pending     []func()
}

type yamlFail struct{ err error }

func (L *loader) fail(err error) { panic(yamlFail{err}) }

func (L *loader) must(err error) {
	if err != nil {
		L.fail(err)
	}
}

// rewriteYAMLDirective：yaml.v3 只认 %YAML 1.1；PyYAML 认一切 1.x。开头的版本指令行（前面可以带 BOM）
// 里的版本号改写成 1.1，指令行本身留着——缺 --- 之类的错照旧由解析器报。
func rewriteYAMLDirective(text string) string {
	bom := ""
	if strings.HasPrefix(text, "\ufeff") {
		bom, text = "\ufeff", text[len("\ufeff"):]
	}
	if !strings.HasPrefix(text, "%YAML ") {
		return bom + text
	}
	line, rest := text, ""
	if eol := strings.IndexByte(text, '\n'); eol >= 0 {
		line, rest = text[:eol], text[eol:]
	}
	ver := strings.TrimPrefix(line, "%YAML ")
	if sp := strings.IndexAny(ver, " \t"); sp >= 0 {
		ver = ver[:sp]
	}
	if !strings.HasPrefix(ver, "1.") {
		return bom + text
	}
	return bom + "%YAML 1.1" + line[len("%YAML ")+len(ver):] + rest
}

// LoadYAML：yaml.safe_load(text)。返回 *YAMLError（解析器 / 构造器报的错）或没接住的异常（py.InternalError）。
func LoadYAML(text string) (out any, err error) {
	src := rewriteYAMLDirective(text)
	dec := yaml.NewDecoder(strings.NewReader(src))
	var root yaml.Node
	if err := dec.Decode(&root); err != nil {
		if errors.Is(err, io.EOF) {
			return nil, nil // 空流：None
		}
		return nil, &YAMLError{Msg: err.Error()}
	}
	var extra yaml.Node
	switch err := dec.Decode(&extra); {
	case errors.Is(err, io.EOF):
	case err != nil:
		return nil, &YAMLError{Msg: err.Error()}
	default:
		return nil, yamlErrf("expected a single document in the stream\nbut found another document")
	}
	b := &treeBuilder{memo: map[*yaml.Node]*ynode{}, anchors: map[string]bool{}}
	node, err := b.convert(&root)
	if err != nil {
		return nil, err
	}
	L := &loader{constructed: map[*ynode]any{}, recursive: map[*ynode]bool{}}
	defer func() {
		if r := recover(); r != nil {
			if f, ok := r.(yamlFail); ok {
				out, err = nil, f.err
				return
			}
			panic(r)
		}
	}()
	out = L.construct(node)
	// 序列 / 映射的构造器是生成器：先交出空容器，内容随后按层填充（construct_document 的 state_generators）
	for len(L.pending) > 0 {
		batch := L.pending
		L.pending = nil
		for _, fill := range batch {
			fill()
		}
	}
	return out, nil
}

// construct：construct_object——每个节点只构造一次；同一个节点正在构造中又被引用到，是 PyYAML 拒绝的递归。
func (L *loader) construct(n *ynode) any {
	if v, ok := L.constructed[n]; ok {
		return v
	}
	if L.recursive[n] {
		L.fail(yamlErrf("found unconstructable recursive node"))
	}
	L.recursive[n] = true
	var v any
	var fill func()
	switch tag := n.effTag(); tag {
	case tagStr:
		v = L.scalarText(n)
	case tagNull:
		L.scalarText(n)
	case tagBool:
		v = L.constructBool(L.scalarText(n))
	case tagInt:
		v = L.mustValue(constructInt(L.scalarText(n)))
	case tagFloat:
		v = L.mustValue(constructFloat(L.scalarText(n)))
	case tagBinary:
		v = L.mustValue(constructBinary(L.scalarText(n)))
	case tagTimestamp:
		v = L.mustValue(constructTimestamp(L.scalarText(n)))
	case tagSeq:
		if n.kind != kindSeq {
			L.fail(yamlErrf("expected a sequence node, but found %s", n.kind.name()))
		}
		list := &List{}
		v = list
		fill = func() {
			for _, child := range n.items {
				list.Items = append(list.Items, L.construct(child))
			}
		}
	case tagMap:
		if n.kind != kindMap {
			L.fail(yamlErrf("expected a mapping node, but found %s", n.kind.name()))
		}
		d := NewDict()
		v = d
		fill = func() {
			L.must(d.Update(L.constructMapping(n)))
		}
	case tagOmap, tagPairs:
		list := &List{}
		v = list
		what := "ordered map"
		if tag == tagPairs {
			what = "pairs"
		}
		fill = func() {
			if n.kind != kindSeq {
				L.fail(yamlErrf("while constructing a %s, expected a sequence, but found %s", what, n.kind.name()))
			}
			for _, sub := range n.items {
				if sub.kind != kindMap {
					L.fail(yamlErrf("while constructing a %s, expected a mapping of length 1, but found %s", what, sub.kind.name()))
				}
				if len(sub.pairs) != 1 {
					L.fail(yamlErrf("while constructing a %s, expected a single mapping item, but found %d items", what, len(sub.pairs)))
				}
				p := sub.pairs[0]
				list.Items = append(list.Items, &Tuple{Items: []any{L.construct(p.k), L.construct(p.v)}})
			}
		}
	case tagSet:
		s := NewSet()
		v = s
		fill = func() {
			m := L.constructMapping(n)
			for _, k := range m.keys {
				L.must(s.Add(k))
			}
		}
	default:
		L.fail(yamlErrf("could not determine a constructor for the tag '%s'", tag))
	}
	L.constructed[n] = v
	delete(L.recursive, n)
	if fill != nil {
		L.pending = append(L.pending, fill)
	}
	return v
}

// mustValue：构造器的结果不是业务错误就是没接住的异常，原样抛出。
func (L *loader) mustValue(v any, err error) any {
	L.must(err)
	return v
}

// scalarText：SafeConstructor.construct_scalar——节点是映射且带 `=`（value 标签）键时，取那个键的值的标量。
func (L *loader) scalarText(n *ynode) string {
	if n.kind == kindMap {
		for _, p := range n.pairs {
			if p.k.effTag() == tagValue {
				return L.scalarText(p.v)
			}
		}
	}
	if n.kind != kindScalar {
		L.fail(yamlErrf("expected a scalar node, but found %s", n.kind.name()))
	}
	return n.text
}

// constructMapping：SafeConstructor.construct_mapping——先展平合并键，再按键、值的顺序逐对构造。
// 键先于值构造，所以同一对里两处都出错时报的是键的错。
func (L *loader) constructMapping(n *ynode) *Dict {
	if n.kind != kindMap {
		L.fail(yamlErrf("expected a mapping node, but found %s", n.kind.name()))
	}
	L.flatten(n)
	d := NewDict()
	for _, p := range n.pairs {
		key := L.construct(p.k)
		if _, ok := pyHash(key); !ok {
			L.fail(yamlErrf("while constructing a mapping\nfound unhashable key"))
		}
		value := L.construct(p.v)
		L.must(d.Set(key, value))
	}
	return d
}

// mergeKeyID：PyYAML 6 给合并来的键值对去重时比的是键节点原文（字符串对象）的身份——同一个节点对象
// （别名）或者单个 latin-1 字符（CPython 缓存的单例）才算相同；文字相同但不是同一个对象的算不同。
func mergeKeyID(k *ynode) string {
	if k.kind == kindScalar {
		rs := []rune(k.text)
		if len(rs) == 1 && rs[0] < 0x100 {
			return fmt.Sprintf("c%d", rs[0])
		}
	}
	return fmt.Sprintf("p%p", k)
}

// flatten：flatten_mapping——`<<` 的值是映射就并入它的键值对（在前，被本映射自己的键覆盖）；
// 是数组就逐个并入；别的类型是构造错误。`=` 键在这里改标成 str。
func (L *loader) flatten(n *ynode) {
	var merged []ypair
	seen := map[string]bool{}
	take := func(sub *ynode) {
		for _, q := range sub.pairs {
			id := mergeKeyID(q.k)
			if !seen[id] {
				seen[id] = true
				merged = append(merged, q)
			}
		}
	}
	kept := n.pairs[:0]
	for i := 0; i < len(n.pairs); {
		p := n.pairs[i]
		if p.k.effTag() == tagMerge {
			i++
			switch p.v.kind {
			case kindMap:
				L.flatten(p.v)
				take(p.v)
			case kindSeq:
				for _, sub := range p.v.items {
					if sub.kind != kindMap {
						L.fail(yamlErrf("while constructing a mapping\nexpected a mapping for merging, but found %s", sub.kind.name()))
					}
					L.flatten(sub)
					take(sub)
				}
			default:
				L.fail(yamlErrf("while constructing a mapping\nexpected a mapping or list of mappings for merging, but found %s", p.v.kind.name()))
			}
			continue
		}
		if p.k.effTag() == tagValue {
			p.k.tag = tagStr
		}
		kept = append(kept, p)
		i++
	}
	n.pairs = kept
	if len(merged) > 0 {
		n.pairs = append(merged, kept...)
	}
}

// ─────────────────────────────────────────────────────────────
// 各类型的构造器（SafeConstructor.construct_yaml_*）
// ─────────────────────────────────────────────────────────────

var yamlBoolValues = map[string]bool{
	"yes": true, "true": true, "on": true, "no": false, "false": false, "off": false,
}

// constructBool：`bool_values[value.lower()]`——表里没有的是 KeyError（没接住，Python 那边是 500）。
func (L *loader) constructBool(text string) any {
	v, ok := yamlBoolValues[py.Lower(text)]
	if !ok {
		L.fail(raised("KeyError", "%s", py.ReprStr(py.Lower(text))))
	}
	return v
}

// intBase：Python 的 int(s, base)（base 2 / 8 / 16）：首尾空白、正负号、数字之间夹单个下划线、Unicode 十进制数字都认。
func intBase(s string, base int) (*big.Int, error) {
	rs := []rune(py.Strip(s))
	i, neg := 0, false
	if i < len(rs) && (rs[i] == '+' || rs[i] == '-') {
		neg = rs[i] == '-'
		i++
	}
	digits := make([]int, 0, len(rs))
	prevUnderscore := true // 开头的下划线不行
	for ; i < len(rs); i++ {
		c := rs[i]
		if c == '_' {
			if prevUnderscore {
				return nil, invalidIntBase(s, base)
			}
			prevUnderscore = true
			continue
		}
		d := -1
		switch {
		case '0' <= c && c <= '9':
			d = int(c - '0')
		case base == 16 && 'a' <= c && c <= 'f':
			d = int(c-'a') + 10
		case base == 16 && 'A' <= c && c <= 'F':
			d = int(c-'A') + 10
		default:
			d = py.DecimalDigit(c)
		}
		if d < 0 || d >= base {
			return nil, invalidIntBase(s, base)
		}
		digits = append(digits, d)
		prevUnderscore = false
	}
	if prevUnderscore || len(digits) == 0 {
		return nil, invalidIntBase(s, base)
	}
	n := new(big.Int)
	for _, d := range digits {
		n.Mul(n, big.NewInt(int64(base)))
		n.Add(n, big.NewInt(int64(d)))
	}
	if neg {
		n.Neg(n)
	}
	return n, nil
}

func invalidIntBase(s string, base int) error {
	return valueErr("invalid literal for int() with base %d: %s", base, py.Trunc(py.ReprStr(s), 200))
}

// constructInt：显式 `!!int`（裸的整数走隐式解析，不会到这里的怪写法）。
func constructInt(text string) (any, error) {
	value := strings.ReplaceAll(text, "_", "")
	if value == "" {
		return nil, raised("IndexError", "string index out of range")
	}
	neg := value[0] == '-'
	if value[0] == '+' || value[0] == '-' {
		value = value[1:]
	}
	var n *big.Int
	var err error
	switch {
	case value == "0":
		return big.NewInt(0), nil
	case strings.HasPrefix(value, "0b"):
		n, err = intBase(value[2:], 2)
	case strings.HasPrefix(value, "0x"):
		n, err = intBase(value[2:], 16)
	case strings.HasPrefix(value, "0o"):
		n, err = intBase(value[2:], 8)
	case strings.HasPrefix(value, "0"):
		n, err = intBase(value, 8)
	case strings.Contains(value, ":"):
		n, err = sexagesimalInt(value)
	default:
		// int(value)：文案照 Python（值超过 200 字符时只写出前 200 个）
		n, err = py.IntBigFromString(value)
		if err != nil {
			return nil, valueErr("invalid literal for int() with base 10: %s", py.Trunc(py.ReprStr(value), 200))
		}
	}
	if err != nil {
		return nil, err
	}
	if neg {
		n.Neg(n)
	}
	return n, nil
}

// sexagesimalInt：`1:30` 这种六十进制整数（从右往左每位乘 60 的幂累加）。
func sexagesimalInt(value string) (*big.Int, error) {
	parts := strings.Split(value, ":")
	total := new(big.Int)
	base := big.NewInt(1)
	for i := len(parts) - 1; i >= 0; i-- {
		d, err := py.IntBigFromString(parts[i])
		if err != nil {
			return nil, asRaised(err)
		}
		total.Add(total, new(big.Int).Mul(d, base))
		base.Mul(base, big.NewInt(60))
	}
	return total, nil
}

// constructFloat：显式 `!!float`。`.nan` 那边是 `-inf/inf` 算出来的负的安静 NaN（位模式 fff8000000000000）。
func constructFloat(text string) (any, error) {
	value := py.Lower(strings.ReplaceAll(text, "_", ""))
	if value == "" {
		return nil, raised("IndexError", "string index out of range")
	}
	sign := 1.0
	if value[0] == '-' {
		sign = -1.0
	}
	if value[0] == '+' || value[0] == '-' {
		value = value[1:]
	}
	switch {
	case value == ".inf":
		return sign * math.Inf(1), nil
	case value == ".nan":
		return math.Float64frombits(0xfff8000000000000), nil
	case strings.Contains(value, ":"):
		parts := strings.Split(value, ":")
		total, base := 0.0, 1.0
		for i := len(parts) - 1; i >= 0; i-- {
			d, err := py.FloatFromString(parts[i])
			if err != nil {
				return nil, asRaised(err)
			}
			total += d * base
			base *= 60
		}
		return sign * total, nil
	default:
		f, err := py.FloatFromString(value)
		if err != nil {
			return nil, asRaised(err)
		}
		return sign * f, nil
	}
}

// constructBinary：显式 `!!binary`——base64 解码（非严格模式：字母表之外的字符丢掉）。
func constructBinary(text string) (any, error) {
	for i := 0; i < len(text); i++ {
		if text[i] >= 0x80 {
			return nil, yamlErrf("failed to convert base64 data into ascii: 'ascii' codec can't encode character U+%04X in position %d: ordinal not in range(128)", []rune(text[:i+1])[len([]rune(text[:i+1]))-1], len([]rune(text[:i])))
		}
	}
	out, err := decodeBase64(text)
	if err != nil {
		return nil, yamlErrf("failed to decode base64 data: %s", err.Error())
	}
	return out, nil
}

// decodeBase64：base64.decodebytes 的规矩——不是字母表的字符直接丢；`=` 之前的满四字符组照常解，
// 剩下不足四个的数据字符：三个时解出一个字节，两个时还要跟一个 `=`，一个时是「Incorrect padding」；
// 压根没有 `=` 而尾部又凑不满一组，同样是「Incorrect padding」。
func decodeBase64(s string) ([]byte, error) {
	const alphabet = "ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789+/"
	var table [256]byte
	for i := range table {
		table[i] = 255
	}
	for i := 0; i < len(alphabet); i++ {
		table[alphabet[i]] = byte(i)
	}
	var quad [4]byte
	n, total := 0, 0
	out := []byte{}
	for i := 0; i < len(s); i++ {
		c := s[i]
		if c == '=' {
			if n == 0 {
				continue
			}
			if n <= 1 || (n == 2 && (i+1 >= len(s) || s[i+1] != '=')) {
				return nil, errors.New("Incorrect padding")
			}
			return finishBase64(out, quad[:n]), nil
		}
		v := table[c]
		if v == 255 {
			continue
		}
		quad[n] = v
		n++
		total++
		if n == 4 {
			out = append(out, quad[0]<<2|quad[1]>>4, quad[1]<<4|quad[2]>>2, quad[2]<<6|quad[3])
			n = 0
		}
	}
	switch n {
	case 0:
		return out, nil
	case 1:
		return nil, fmt.Errorf("Invalid base64-encoded string: number of data characters (%d) cannot be 1 more than a multiple of 4", total)
	}
	return nil, errors.New("Incorrect padding")
}

func finishBase64(out []byte, q []byte) []byte {
	switch len(q) {
	case 2:
		return append(out, q[0]<<2|q[1]>>4)
	case 3:
		return append(out, q[0]<<2|q[1]>>4, q[1]<<4|q[2]>>2)
	}
	return out
}

// ─────────────────────────────────────────────────────────────
// 时间戳
// ─────────────────────────────────────────────────────────────

type tsParts struct {
	year, month, day     int
	hasTime              bool
	hour, minute, second int
	fraction             string // 小数点后的数字；没写小数点时是空串
	hasFraction          bool
	tz                   int // 0 没有；1 是 Z；2 是 ±HH[:MM]
	tzSign               int
	tzHour, tzMinute     int
}

// parseTimestamp：SafeConstructor.timestamp_regexp（match + 末尾 $，等于整串匹配）。
// 不合式的返回 ok=false——那边随后在 None 上取 groupdict，是 AttributeError。
func parseTimestamp(s string) (p tsParts, ok bool) {
	rs := []rune(s)
	digits := func(pos, max int) int {
		n := 0
		for pos+n < len(rs) && n < max && '0' <= rs[pos+n] && rs[pos+n] <= '9' {
			n++
		}
		return n
	}
	atoi := func(pos, n int) int {
		v := 0
		for _, r := range rs[pos : pos+n] {
			v = v*10 + int(r-'0')
		}
		return v
	}
	if digits(0, 4) != 4 || len(rs) <= 4 || rs[4] != '-' {
		return p, false
	}
	p.year = atoi(0, 4)
	// 月、日各是一到两位：先按两位看，后面紧跟分隔符才算
	i := 5
	switch {
	case digits(5, 2) == 2 && len(rs) > 7 && rs[7] == '-':
		p.month = atoi(5, 2)
		i = 8
	case digits(5, 1) == 1 && len(rs) > 6 && rs[6] == '-':
		p.month = atoi(5, 1)
		i = 7
	default:
		return p, false
	}
	switch {
	case digits(i, 2) == 2:
		p.day = atoi(i, 2)
		i += 2
	case digits(i, 1) == 1:
		p.day = atoi(i, 1)
		i++
	default:
		return p, false
	}
	if i == len(rs) {
		return p, true
	}
	// 时间部分：[Tt] 或一串空格 / 制表符，然后 时:分:秒
	if rs[i] == 'T' || rs[i] == 't' {
		i++
	} else {
		start := i
		for i < len(rs) && (rs[i] == ' ' || rs[i] == '\t') {
			i++
		}
		if i == start {
			return p, false
		}
	}
	hn := digits(i, 2)
	if hn == 0 {
		return p, false
	}
	p.hour = atoi(i, hn)
	i += hn
	if i+5 > len(rs) || rs[i] != ':' || digits(i+1, 2) != 2 || rs[i+3] != ':' || digits(i+4, 2) != 2 {
		return p, false
	}
	p.minute = atoi(i+1, 2)
	p.second = atoi(i+4, 2)
	i += 6
	p.hasTime = true
	if i < len(rs) && rs[i] == '.' {
		p.hasFraction = true
		i++
		start := i
		for i < len(rs) && '0' <= rs[i] && rs[i] <= '9' {
			i++
		}
		p.fraction = string(rs[start:i])
	}
	for i < len(rs) && (rs[i] == ' ' || rs[i] == '\t') {
		i++
	}
	if i == len(rs) {
		return p, true
	}
	switch {
	case rs[i] == 'Z':
		p.tz = 1
		i++
	default:
		if rs[i] != '+' && rs[i] != '-' {
			return p, false
		}
		p.tz, p.tzSign = 2, 1
		if rs[i] == '-' {
			p.tzSign = -1
		}
		i++
		thn := digits(i, 2)
		if thn == 0 {
			return p, false
		}
		p.tzHour = atoi(i, thn)
		i += thn
		if i < len(rs) && rs[i] == ':' {
			if digits(i+1, 2) != 2 {
				return p, false
			}
			p.tzMinute = atoi(i+1, 2)
			i += 3
		}
	}
	return p, i == len(rs)
}

// constructTimestamp：显式 `!!timestamp`——也是隐式解析认出时间戳的裸标量走的构造器。
func constructTimestamp(text string) (any, error) {
	p, ok := parseTimestamp(text)
	if !ok {
		return nil, raised("AttributeError", "'NoneType' object has no attribute 'groupdict'")
	}
	if !p.hasTime {
		if err := checkDateFields(p.year, p.month, p.day); err != nil {
			return nil, err
		}
		return Date{Y: p.year, M: p.month, D: p.day}, nil
	}
	var off *int
	switch p.tz {
	case 1:
		zero := 0
		off = &zero
	case 2:
		delta := (p.tzHour*3600 + p.tzMinute*60) * p.tzSign
		if delta <= -24*3600 || delta >= 24*3600 {
			return nil, raised("ValueError", "offset must be a timedelta strictly between -timedelta(hours=24) and timedelta(hours=24), not %s", timedeltaRepr(delta))
		}
		off = &delta
	}
	if err := checkDateFields(p.year, p.month, p.day); err != nil {
		return nil, err
	}
	for _, c := range []struct {
		v    int
		name string
		max  int
	}{{p.hour, "hour", 23}, {p.minute, "minute", 59}, {p.second, "second", 59}} {
		if c.v < 0 || c.v > c.max {
			return nil, raised("ValueError", "%s must be in 0..%d", c.name, c.max)
		}
	}
	micros := 0
	if p.hasFraction {
		f := p.fraction
		if len(f) > 6 {
			f = f[:6]
		}
		for len(f) < 6 {
			f += "0"
		}
		for _, r := range f {
			micros = micros*10 + int(r-'0')
		}
	}
	return DateTime{Y: p.year, M: p.month, D: p.day, H: p.hour, Min: p.minute, S: p.second, Us: micros, Off: off}, nil
}

// checkDateFields：datetime._check_date_fields 的前两步（年份四位数字，不必查）。
func checkDateFields(y, m, d int) error {
	if m < 1 || m > 12 {
		return raised("ValueError", "month must be in 1..12")
	}
	if d < 1 || d > daysInMonth(y, m) {
		return raised("ValueError", "day is out of range for month")
	}
	return nil
}

func daysInMonth(y, m int) int {
	switch m {
	case 1, 3, 5, 7, 8, 10, 12:
		return 31
	case 4, 6, 9, 11:
		return 30
	}
	if y%4 == 0 && (y%100 != 0 || y%400 == 0) {
		return 29
	}
	return 28
}

// timedeltaRepr：datetime.timedelta 的 repr——换算成 days / seconds / microseconds，是 0 的分量不写。
func timedeltaRepr(seconds int) string {
	days, rem := seconds/86400, seconds%86400
	if rem < 0 {
		days, rem = days-1, rem+86400
	}
	var parts []string
	if days != 0 {
		parts = append(parts, fmt.Sprintf("days=%d", days))
	}
	if rem != 0 {
		parts = append(parts, fmt.Sprintf("seconds=%d", rem))
	}
	if len(parts) == 0 {
		parts = append(parts, "0")
	}
	return "datetime.timedelta(" + strings.Join(parts, ", ") + ")"
}
