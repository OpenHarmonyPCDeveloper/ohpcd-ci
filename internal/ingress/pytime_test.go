package ingress

import (
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"testing"
	"time"
)

type isoTruth struct {
	Note  string  `json:"note"`
	Cases [][]any `json:"cases"`
}

// pyISO：按 datetime.isoformat() 的写法把结果写出来——没有时区就不带偏移，带了就按 ±HH:MM[:SS[.ffffff]]。
func pyISO(d pyDT) string {
	w := d.Wall
	s := fmt.Sprintf("%04d-%02d-%02dT%02d:%02d:%02d", w.Year(), int(w.Month()), w.Day(), w.Hour(), w.Minute(), w.Second())
	if us := w.Nanosecond() / 1000; us != 0 {
		s += fmt.Sprintf(".%06d", us)
	}
	if !d.Aware {
		return s
	}
	off := d.Offset
	sign := "+"
	if off < 0 {
		sign, off = "-", -off
	}
	secs := int(off / time.Second)
	us := int(off % time.Second / time.Microsecond)
	s += fmt.Sprintf("%s%02d:%02d", sign, secs/3600, secs%3600/60)
	if secs%60 != 0 || us != 0 {
		s += fmt.Sprintf(":%02d", secs%60)
	}
	if us != 0 {
		s += fmt.Sprintf(".%06d", us)
	}
	return s
}

// pyISOUTC：iso_truth.json 是走引擎的 _parse_time 录的（没有时区的当 UTC），比对前先把 naive 换成 UTC。
func pyISOUTC(d pyDT) string {
	if !d.Aware {
		d.Aware, d.Offset = true, 0
	}
	return pyISO(d)
}

// pyUTCIso：aware 结果换到 UTC 之后的年月日时分秒微秒（探针那列是 astimezone(utc).isoformat()，去掉它带的 +00:00）。
func pyUTCIso(d pyDT) string {
	return pyISO(pyDT{Wall: d.Instant()})
}

func loadISOTruth(t *testing.T, name string) [][]any {
	t.Helper()
	raw, err := os.ReadFile(filepath.Join(testdataDir, name))
	if err != nil {
		t.Fatal(err)
	}
	var doc isoTruth
	if err := json.Unmarshal(raw, &doc); err != nil {
		t.Fatal(err)
	}
	return doc.Cases
}

// 跑引擎的 _parse_time 那条路（strip + Z → +00:00）。
func TestParseTimeTruth(t *testing.T) {
	for _, row := range loadISOTruth(t, "iso_truth.json") {
		in := row[0].(string)
		want, wantOK := row[1], row[1] != nil
		got, ok := parseTimeDT(in)
		if ok != wantOK {
			t.Errorf("%q: ok=%v，期望 %v（%v）", in, ok, wantOK, row[2])
			continue
		}
		if wantOK && pyISOUTC(got) != want.(string) {
			t.Errorf("%q: 得到 %s，期望 %s", in, pyISOUTC(got), want)
		}
	}
}

// 直接调 fromisoformat 的那批（时间 / 时区分界、秒后的 ':'、内嵌 NUL）。
func TestFromISOTruthExtra(t *testing.T) {
	for _, row := range loadISOTruth(t, "iso_truth_extra.json") {
		in := row[0].(string)
		want, wantOK := row[1], row[1] != nil
		got, ok := fromISO(in)
		if ok != wantOK {
			t.Errorf("%q: ok=%v，期望 %v", in, ok, wantOK)
			continue
		}
		if wantOK && pyISO(got) != want.(string) {
			t.Errorf("%q: 得到 %s，期望 %s", in, pyISO(got), want)
		}
	}
}

// 真值文件录制之后补的一批：Python 3.12.3 上只读探针的答复。钉住两份真值里没有的几类——
// 日期与时间的分隔符是任意一个字符（C 实现不检查）、小数点后面没有数字、时区偏移带秒 / 带小数 / 分量超 60
// 的归一化、±24h 上下限、星期日期的紧凑写法与第 53 周。
func TestFromISOProbeTable(t *testing.T) {
	cases := []struct {
		in, iso string // iso 留空 = ValueError
		utc     string // aware 结果换到 UTC 之后；naive 留空
	}{
		{"2026-12-03t10:41:00", "2026-12-03T10:41:00", ""},
		{"2026-12-03T10:40:00z", "", ""},
		{"2026-12-03x10:40:00", "2026-12-03T10:40:00", ""},
		{"2026-12-03\x1f10:40:00", "2026-12-03T10:40:00", ""},
		{"2026-12-03\t10:40:00", "2026-12-03T10:40:00", ""},
		{"2026-12-03T10:40:00+05:00.", "", ""},
		{"2026-12-03T10:40:00.", "", ""},
		{"2026-12-03T10:40:00.,", "", ""},
		{"2026-12-03T10:40:00:,", "", ""},
		{"2026-12-03T10:40:,5", "", ""},
		{"2026-12-03T10:40:00+05:00.,", "", ""},
		{"2026-12-03T10:40:00+05:00.000000.", "", ""},
		{"2026-12-03T10:40:00+24:00", "", ""},
		{"2026-12-03T10:40:00+23:59:59.999999", "2026-12-03T10:40:00+23:59:59.999999", "2026-12-02T10:40:00.000001"},
		{"2026-12-03T10:40:00-24:00", "", ""},
		{"2026-12-03T10:40:00-23:59:59.999999", "2026-12-03T10:40:00-23:59:59.999999", "2026-12-04T10:39:59.999999"},
		{"2026-12-03T10:40:00+00:00.000001", "2026-12-03T10:40:00+00:00", "2026-12-03T10:40:00"},
		{"2026-12-03T10:40:00-00:00:00.000001", "2026-12-03T10:40:00+00:00", "2026-12-03T10:40:00"},
		{"2026-12-03T10:40:00+08:00:00.5", "2026-12-03T10:40:00+08:00:00.500000", "2026-12-03T02:39:59.500000"},
		{"2026-12-03T10:40:00-08:00:00.5", "2026-12-03T10:40:00-08:00:00.500000", "2026-12-03T18:40:00.500000"},
		{"2026-12-03T10:40:00+08:00:60.5", "2026-12-03T10:40:00+08:01:00.500000", "2026-12-03T02:38:59.500000"},
		{"2026-12-03T10:40:00+05:60", "2026-12-03T10:40:00+06:00", "2026-12-03T04:40:00"},
		{"2026-12-03T10:40:00+25:00", "", ""},
		{"2026-12-03T10:40:00+05:00:60", "2026-12-03T10:40:00+05:01", "2026-12-03T05:39:00"},
		{"2026-12-03T10:40:00+23:60:00", "", ""},
		{"2026-12-03T10:40:00+00:00.1", "2026-12-03T10:40:00+00:00", "2026-12-03T10:40:00"},
		{"2026-12-03T10:40:00+05:00\x00", "2026-12-03T10:40:00+05:00", "2026-12-03T05:40:00"},
		{"2026-12-03T10:40:00+05:00 \x00", "", ""},
		{"2026-12-03T10:40:00Z\x00x", "2026-12-03T10:40:00+00:00", "2026-12-03T10:40:00"},
		{"2026-W49-4T10:40:00x", "", ""},
		{"2026-W53-7", "2027-01-03T00:00:00", ""},
		{"2026-W53-8", "", ""},
		{"2026-W00", "", ""},
		{"2026-W54", "", ""},
		{"2026W53", "2026-12-28T00:00:00", ""},
		{"2026W534", "2026-12-31T00:00:00", ""},
		{"2026W53x", "", ""},
		{"2026W535", "2027-01-01T00:00:00", ""},
		{"2026-W49-4x10:40", "2026-12-03T10:40:00", ""},
		{"2026-W49-4\x0010:40:00", "2026-12-03T10:40:00", ""},
		{"20261203W494x", "", ""},
		{"202612W49x", "", ""},
		{"2026-W49-4010", "", ""},
		{"2026-W49-4-10", "2026-12-03T10:00:00", ""},
		{"2026-W01-1", "2025-12-29T00:00:00", ""},
		{"2025-W53-7", "", ""},
		{"2020-W53-7", "2021-01-03T00:00:00", ""},
		{"9999-W52-5", "9999-12-31T00:00:00", ""},
		{"9999-W53-1", "", ""},
		{"0001-W01-1", "0001-01-01T00:00:00", ""},
		{"2026-W5", "", ""},
		{"2026-W", "", ""},
		{"2026-W053", "", ""},
		{"2026-W05-1", "2026-01-26T00:00:00", ""},
	}
	for _, c := range cases {
		got, ok := fromISO(c.in)
		if ok != (c.iso != "") {
			t.Errorf("%q: ok=%v，期望 %v", c.in, ok, c.iso != "")
			continue
		}
		if !ok {
			continue
		}
		if pyISO(got) != c.iso {
			t.Errorf("%q: 得到 %s，期望 %s", c.in, pyISO(got), c.iso)
		}
		if got.Aware != (c.utc != "") {
			t.Errorf("%q: aware=%v，期望 %v", c.in, got.Aware, c.utc != "")
		} else if got.Aware && pyUTCIso(got) != c.utc {
			t.Errorf("%q: UTC 得到 %s，期望 %s", c.in, pyUTCIso(got), c.utc)
		}
	}
}

func TestParseTimeInstant(t *testing.T) {
	// 带时区的换成 UTC 瞬时；没有时区的当 UTC
	a, okA := parseTime("2026-12-03T10:40:00+08:00")
	b, okB := parseTime("2026-12-03 02:40:00")
	if !okA || !okB || !a.Equal(b) {
		t.Fatalf("瞬时应当相同：%v vs %v", a, b)
	}
	// 偏移里的微秒也算进瞬时：10:40:00 − (8h + 0.5s)
	c, okC := parseTime("2026-12-03T10:40:00+08:00:00.5")
	if want := time.Date(2026, 12, 3, 2, 39, 59, 500000000, time.UTC); !okC || !c.Equal(want) {
		t.Fatalf("偏移里的微秒没有扣掉：%v（期望 %v）", c, want)
	}
	// 小写 z、空白、坏月份一律 false（小写 t 的分隔符是收的，见 TestFromISOProbeTable）
	for _, bad := range []string{"2026-12-03t10:40:00z", "2026-13-03", "", "10:40:00", "2026-12-03T10:40:00 UTC"} {
		if _, ok := parseTime(bad); ok {
			t.Errorf("%q 应当解析失败", bad)
		}
	}
	if _, ok := parseTime("\u200b2026-12-03T10:40:00Z"); ok {
		t.Errorf("零宽空格不在 Python 的空白集里，应当解析失败")
	}
	// 孤立代理字符在分隔符位置可以（换成 T），别处不行（Go 的字符串里它按 WTF-8 的三字节写）
	if _, ok := parseTime("2026-12-03\xed\xa0\x8010:40:00"); !ok {
		t.Errorf("分隔符是孤立代理字符时应当能解析")
	}
	if _, ok := parseTime("2026-12-0\xed\xa0\x803T10:40:00"); ok {
		t.Errorf("日期里有孤立代理字符时应当解析失败")
	}
}

func TestSecondsColumn(t *testing.T) {
	// 回写耗时：str() → fromisoformat，不 strip、不替换 Z；naive 与 aware 混用是 TypeError（冒到上层记 internal_error）
	cases := []struct {
		a, b any
		want string
	}{
		{"2026-12-03T10:40:00Z", "2026-12-03T10:40:45Z", "45s"},
		{"2026-12-03T10:40:00+00:00", "2026-12-03T10:41:05+00:00", "1m05s"},
		{"2026-12-03T10:40:00", "2026-12-03T10:40:00.999999", "0s"},
		// 分隔符是任意一个字符（C 实现），小写 t 也收
		{"2026-12-03T10:40:00", "2026-12-03t10:41:00", "1m00s"},
		{"2026-12-03T10:40:00", " 2026-12-03T10:41:00", "—"},
		{"2026-12-03 10:40:00", "2026-12-03 10:41:00", "1m00s"},
		{"2026-W49-4T10:40:00", "2026-12-03T10:41:00", "1m00s"},
		{nil, "2026-12-03T10:41:00", "—"},
		{"", "2026-12-03T10:41:00", "—"},
	}
	for _, c := range cases {
		if got := seconds(c.a, c.b); got != c.want {
			t.Errorf("seconds(%v, %v) = %q，期望 %q", c.a, c.b, got, c.want)
		}
	}
	func() {
		defer func() {
			r := recover()
			if r == nil {
				t.Fatalf("naive 与 aware 相减应当是 TypeError")
			}
			ie := recovered(r)
			if ie == nil || ie.Kind != "TypeError" {
				t.Fatalf("应当是 TypeError，得到 %v", r)
			}
		}()
		seconds("2026-12-03T10:40:00", "2026-12-03T10:41:00Z")
	}()
}

func TestOrdRoundTrip(t *testing.T) {
	for _, ymd := range [][3]int{{1, 1, 1}, {1970, 1, 1}, {2026, 12, 3}, {2024, 2, 29}, {9999, 12, 31}, {1000, 3, 1}} {
		ord := ymdToOrd(ymd[0], ymd[1], ymd[2])
		if y, m, d := ordToYMD(ord); y != ymd[0] || m != ymd[1] || d != ymd[2] {
			t.Errorf("%v → %d → %d-%d-%d", ymd, ord, y, m, d)
		}
	}
	if got := ymdToOrd(1970, 1, 1); got != 719163 {
		t.Errorf("1970-01-01 的序号应当是 719163，得到 %d", got)
	}
	if q, r := floorDivMod(-61, 60); q != -2 || r != 59 {
		t.Errorf("floorDivMod(-61, 60) = %d, %d", q, r)
	}
}
