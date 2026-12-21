package ingress

// 定时触发的 cron：解析与到点判定。语义按标准 cron（日与周两个字段的组合规则、周字段 0 与 7 都是周日）。

import (
	"strings"
	"testing"
	"time"
)

func bits(values ...int) uint64 {
	var m uint64
	for _, v := range values {
		m |= 1 << uint(v)
	}
	return m
}

func rangeBits(lo, hi int) uint64 {
	var m uint64
	for v := lo; v <= hi; v++ {
		m |= 1 << uint(v)
	}
	return m
}

func mustCron(t *testing.T, expr string) *cronSpec {
	t.Helper()
	c, err := parseCron(expr, time.UTC)
	if err != nil {
		t.Fatalf("解析 %q: %v", expr, err)
	}
	return c
}

func wantCronError(t *testing.T, expr string) {
	t.Helper()
	if _, err := parseCron(expr, time.UTC); err == nil {
		t.Fatalf("%q 应该解析失败", expr)
	}
}

func TestCronFieldMasks(t *testing.T) {
	cases := []struct {
		expr             string
		min, hour, dom   uint64
		month, dow       uint64
		domStar, dowStar bool
	}{
		{"* * * * *", rangeBits(0, 59), rangeBits(0, 23), rangeBits(1, 31), rangeBits(1, 12), rangeBits(0, 6), true, true},
		{"0 12 * * *", bits(0), bits(12), rangeBits(1, 31), rangeBits(1, 12), rangeBits(0, 6), true, true},
		{"*/15 * * * *", bits(0, 15, 30, 45), rangeBits(0, 23), rangeBits(1, 31), rangeBits(1, 12), rangeBits(0, 6), true, true},
		{"5,35,50 * * * *", bits(5, 35, 50), rangeBits(0, 23), rangeBits(1, 31), rangeBits(1, 12), rangeBits(0, 6), true, true},
		{"1-5 * * * *", rangeBits(1, 5), rangeBits(0, 23), rangeBits(1, 31), rangeBits(1, 12), rangeBits(0, 6), true, true},
		{"1-10/3 * * * *", bits(1, 4, 7, 10), rangeBits(0, 23), rangeBits(1, 31), rangeBits(1, 12), rangeBits(0, 6), true, true},
		{"5/20 * * * *", bits(5, 25, 45), rangeBits(0, 23), rangeBits(1, 31), rangeBits(1, 12), rangeBits(0, 6), true, true},
		{"0 */6 * * *", bits(0), bits(0, 6, 12, 18), rangeBits(1, 31), rangeBits(1, 12), rangeBits(0, 6), true, true},
		{"0 0 1,15 * *", bits(0), bits(0), bits(1, 15), rangeBits(1, 12), rangeBits(0, 6), false, true},
		{"0 0 * * 7", bits(0), bits(0), rangeBits(1, 31), rangeBits(1, 12), bits(0), true, false},
		{"0 0 * * 0-7", bits(0), bits(0), rangeBits(1, 31), rangeBits(1, 12), rangeBits(0, 6), true, false},
		{"0 0 * * 1-5", bits(0), bits(0), rangeBits(1, 31), rangeBits(1, 12), rangeBits(1, 5), true, false},
		{"0 0 22 * 1-5", bits(0), bits(0), bits(22), rangeBits(1, 12), rangeBits(1, 5), false, false},
		{"30 14 1 1 0", bits(30), bits(14), bits(1), bits(1), bits(0), false, false},
		{"  0   12  *  *  *  ", bits(0), bits(12), rangeBits(1, 31), rangeBits(1, 12), rangeBits(0, 6), true, true},
	}
	for _, tc := range cases {
		c := mustCron(t, tc.expr)
		if c.min != tc.min || c.hour != tc.hour || c.dom != tc.dom || c.month != tc.month || c.dow != tc.dow {
			t.Errorf("%s: 位图不对 min=%b hour=%b dom=%b month=%b dow=%b", tc.expr, c.min, c.hour, c.dom, c.month, c.dow)
		}
		if c.domStar != tc.domStar || c.dowStar != tc.dowStar {
			t.Errorf("%s: * 的标记不对 domStar=%v dowStar=%v", tc.expr, c.domStar, c.dowStar)
		}
		if c.raw != tc.expr {
			t.Errorf("%s: 原文没保留（%q）", tc.expr, c.raw)
		}
	}
}

func TestCronSyntaxErrors(t *testing.T) {
	for _, expr := range []string{
		"", "* * * *", "* * * * * *", "a b c d e",
		"60 * * * *", "* 24 * * *", "* * 0 * *", "* * 32 * *", "* * * 0 *", "* * * 13 *", "* * * * 8",
		"*/0 * * * *", "*/x * * * *", "5/0 * * * *", "1,,2 * * * *", "10-5 * * * *", "5- * * * *",
		"- * * * *", "1-2-3 * * * *", "*/ * * * *", "60-70 * * * *",
	} {
		wantCronError(t, expr)
	}
}

func TestCronMatch(t *testing.T) {
	utc := func(day, hour, minute int) time.Time {
		return time.Date(2026, time.January, day, hour, minute, 0, 0, time.UTC)
	}
	cases := []struct {
		expr string
		at   time.Time
		want bool
		why  string
	}{
		// 每天固定时刻：只看分与时
		{"30 14 * * *", utc(10, 14, 30), true, "到点"},
		{"30 14 * * *", utc(10, 14, 31), false, "分不对"},
		{"30 14 * * *", utc(10, 15, 30), false, "时不对"},
		{"30 */6 * * *", utc(10, 6, 30), true, "每 6 小时"},
		{"30 */6 * * *", utc(10, 5, 30), false, "不在那几个小时"},
		// 日期：只看几号
		{"0 0 31 * *", time.Date(2026, time.January, 31, 0, 0, 0, 0, time.UTC), true, "1 月 31 日"},
		{"0 0 31 * *", time.Date(2026, time.March, 31, 0, 0, 0, 0, time.UTC), true, "3 月 31 日"},
		{"0 0 31 * *", time.Date(2026, time.April, 30, 0, 0, 0, 0, time.UTC), false, "4 月只有 30 天"},
		{"0 0 29 2 *", time.Date(2028, time.February, 29, 0, 0, 0, 0, time.UTC), true, "闰年的 2 月 29 日"},
		{"0 0 29 2 *", time.Date(2026, time.February, 28, 0, 0, 0, 0, time.UTC), false, "平年没有 2 月 29 日"},
		// 星期：只看周几（0 与 7 都是周日）。2026-01-01 是周四
		{"0 0 * * 5", time.Date(2026, time.January, 2, 0, 0, 0, 0, time.UTC), true, "周五"},
		{"0 0 * * 5", time.Date(2026, time.January, 3, 0, 0, 0, 0, time.UTC), false, "周六"},
		{"0 0 * * 0", time.Date(2026, time.January, 4, 0, 0, 0, 0, time.UTC), true, "周日（写 0）"},
		{"0 0 * * 7", time.Date(2026, time.January, 4, 0, 0, 0, 0, time.UTC), true, "周日（写 7）"},
		// 日与周：一个是 * 就两个都要满足（是 * 的那个恒真）；都限定了就任一满足
		{"0 0 1 * *", time.Date(2026, time.January, 1, 0, 0, 0, 0, time.UTC), true, "只限定了几号"},
		{"0 0 * * 5", time.Date(2026, time.January, 1, 0, 0, 0, 0, time.UTC), false, "只限定了周几：1 日不是周五"},
		{"0 0 13 * 5", time.Date(2026, time.February, 13, 0, 0, 0, 0, time.UTC), true, "13 日又是周五"},
		{"0 0 13 * 5", time.Date(2026, time.April, 13, 0, 0, 0, 0, time.UTC), true, "13 日（周一）：几号满足"},
		{"0 0 13 * 5", time.Date(2026, time.February, 20, 0, 0, 0, 0, time.UTC), true, "20 日周五：周几满足"},
		{"0 0 13 * 5", time.Date(2026, time.February, 21, 0, 0, 0, 0, time.UTC), false, "21 日周六：都不满足"},
		// 以 * 开头的写法（*/n）算「没限定」：另一个字段限定了就按另一个算，但这一位的位图照旧要满足
		{"0 0 */2 * *", time.Date(2026, time.February, 1, 0, 0, 0, 0, time.UTC), true, "1 日在 */2 里"},
		{"0 0 */2 * *", time.Date(2026, time.February, 2, 0, 0, 0, 0, time.UTC), false, "2 日不在 */2 里"},
		{"0 0 */2 * 5", time.Date(2026, time.February, 6, 0, 0, 0, 0, time.UTC), false, "6 日是周五但不在 */2 里：两者都要满足"},
		{"0 0 */2 * 5", time.Date(2026, time.February, 13, 0, 0, 0, 0, time.UTC), true, "13 日又是周五"},
	}
	for _, tc := range cases {
		if got := mustCron(t, tc.expr).match(tc.at); got != tc.want {
			t.Errorf("%s 在 %s：%s，得到 %v", tc.expr, tc.at.Format("2006-01-02 15:04 Mon"), tc.why, got)
		}
	}
}

func TestCronMatchUsesItsOwnTimeZone(t *testing.T) {
	// cron 按自己的时区判「到没到这一分钟」；同一刻换算到别的时区就不是那个时刻
	shanghai := mustCron(t, "0 9 * * *")
	shanghai.loc = time.FixedZone("UTC+8", 8*3600)                // 东八区没有夏令时，固定偏移与 IANA 的 Asia/Shanghai 等价
	at := time.Date(2026, time.December, 7, 1, 0, 0, 0, time.UTC) // 北京时间 9:00
	if !shanghai.match(at) {
		t.Fatal("北京时间 9:00 那一分钟（UTC 01:00）应当到点")
	}
	if shanghai.match(at.Add(time.Minute)) {
		t.Fatal("过了那一分钟就不该再到点")
	}
	if shanghai.match(time.Date(2026, time.December, 7, 9, 0, 0, 0, time.UTC)) {
		t.Fatal("UTC 9:00 是北京时间 17:00，不该到点")
	}
	// 跨日：北京时间 0:00 是 UTC 前一天 16:00
	midnight := mustCron(t, "0 0 * * *")
	midnight.loc = shanghai.loc
	if !midnight.match(time.Date(2026, time.December, 6, 16, 0, 0, 0, time.UTC)) {
		t.Fatal("北京时间 12-07 00:00（UTC 12-06 16:00）应当到点")
	}
	if midnight.match(time.Date(2026, time.December, 7, 0, 0, 0, 0, time.UTC)) {
		t.Fatal("UTC 0:00 是北京时间 8:00，不该到点")
	}
	// 同一个表达式按 UTC 判就是另一个时刻
	if !mustCron(t, "0 9 * * *").match(time.Date(2026, time.December, 7, 9, 0, 0, 0, time.UTC)) {
		t.Fatal("缺省按 UTC：UTC 9:00 应当到点")
	}
}

func TestCronNext(t *testing.T) {
	day := func(d, h, m, s int) time.Time {
		return time.Date(2026, time.March, d, h, m, s, 0, time.UTC)
	}
	cases := []struct {
		expr string
		from time.Time
		want time.Time
	}{
		{"*/15 * * * *", day(1, 10, 7, 0), day(1, 10, 15, 0)},
		{"*/15 * * * *", day(1, 10, 15, 0), day(1, 10, 30, 0)}, // 不含 from 这一分钟
		{"*/15 * * * *", day(1, 10, 15, 30), day(1, 10, 30, 0)},
		{"0 12 * * *", day(1, 12, 0, 1), day(2, 12, 0, 0)},
		{"0 0 31 * *", day(1, 0, 0, 0), time.Date(2026, time.March, 31, 0, 0, 0, 0, time.UTC)}, // 3 月 1 日之后下一个 31 日
		{"0 0 29 2 *", time.Date(2026, time.March, 1, 0, 0, 0, 0, time.UTC),
			time.Date(2028, time.February, 29, 0, 0, 0, 0, time.UTC)}, // 下一个闰年的 2 月 29 日
		{"0 0 1 1 *", time.Date(2026, time.January, 1, 0, 0, 0, 0, time.UTC),
			time.Date(2027, time.January, 1, 0, 0, 0, 0, time.UTC)},
		{"0 0 * * 1", time.Date(2026, time.March, 1, 0, 0, 0, 0, time.UTC), // 2026-03-01 是周日
			time.Date(2026, time.March, 2, 0, 0, 0, 0, time.UTC)},
	}
	for _, tc := range cases {
		if got := mustCron(t, tc.expr).next(tc.from); !got.Equal(tc.want) {
			t.Errorf("%s 在 %s 之后的下一次：%s，得到 %s", tc.expr, tc.from.Format("2006-01-02 15:04:05"),
				tc.want.Format("2006-01-02 15:04"), got.Format("2006-01-02 15:04"))
		}
	}
	// 永远不成立的日子：五年内找不到就是零值
	if got := mustCron(t, "0 0 30 2 *").next(day(1, 0, 0, 0)); !got.IsZero() {
		t.Errorf("2 月 30 日不该有下一次，得到 %s", got)
	}
}

// TestCronNextAcrossDaylightSaving：有夏令时的时区里，拨快时跳过去的钟点没有下一次，拨慢时重复的钟点有两次。
func TestCronNextAcrossDaylightSaving(t *testing.T) {
	ny, err := time.LoadLocation("America/New_York")
	if err != nil {
		t.Fatalf("读时区: %v", err)
	}
	local := func(month time.Month, d, h, m int) time.Time {
		return time.Date(2026, month, d, h, m, 0, 0, ny)
	}
	utcInstant := func(h, m int) time.Time { return time.Date(2026, time.November, 1, h, m, 0, 0, time.UTC) }
	// 2026-03-08 02:00 直接跳到 03:00：02:30 那一天不存在
	c := mustCron(t, "30 2 * * *")
	c.loc = ny
	if got := c.next(local(time.March, 7, 12, 0)); !got.Equal(local(time.March, 9, 2, 30)) {
		t.Errorf("跳过去的钟点不算：得到 %s", got.Format("2006-01-02 15:04 MST"))
	}
	// 2026-11-01 01:00–02:00 出现两次（第一次是 UTC 05:30，第二次是 UTC 06:30）
	c = mustCron(t, "30 1 * * *")
	c.loc = ny
	first, second := c.next(local(time.November, 1, 0, 0)), c.next(utcInstant(5, 30))
	if !first.Equal(utcInstant(5, 30)) || !second.Equal(utcInstant(6, 30)) {
		t.Errorf("重复的钟点各算一次：得到 %s 与 %s", first.UTC().Format("15:04 MST"), second.UTC().Format("15:04 MST"))
	}
	// 与 match 互相印证：逐分钟数出来的下一次与 next 一致
	tick := local(time.November, 1, 0, 0)
	for i := 0; i < 4*60; i++ {
		tick = tick.Add(time.Minute)
		if c.match(tick) {
			break
		}
	}
	if !tick.Equal(first) {
		t.Errorf("逐分钟数的第一次是 %s，next 给 %s", tick.Format("2006-01-02 15:04 MST"), first.Format("2006-01-02 15:04 MST"))
	}
}

// TestCronNextAgreesWithMatch：next 给出的时刻就是 match 认的第一个到点分钟（两种写法互相印证）。
func TestCronNextAgreesWithMatch(t *testing.T) {
	for _, expr := range []string{"*/7 3,9 2,14-20/3 * 1,3,5", "0 6 31 * *", "0 0 * * 0", "40 2 * * 6"} {
		c := mustCron(t, expr)
		from := time.Date(2026, time.December, 31, 23, 59, 0, 0, time.UTC)
		got := c.next(from)
		tick := from
		for i := 0; i < 366*24*60; i++ { // 一年之内逐分钟找，与 next 的结果比
			tick = tick.Add(time.Minute)
			if c.match(tick) {
				break
			}
		}
		if got.IsZero() || !got.Equal(tick) {
			t.Errorf("%s：%s 的下一次 next 给 %s，逐分钟数是 %s", expr, from.Format("2006-01-02"), got.Format("2006-01-02 15:04"),
				tick.Format("2006-01-02 15:04"))
		}
	}
}

// TestCronEveryMinuteMatchesAllYear：`* * * * *` 一年的每一分钟都到点（dayOK 与 match 的组合规则一致）。
func TestCronEveryMinuteMatchesAllYear(t *testing.T) {
	c := mustCron(t, "* * * * *")
	at := time.Date(2027, time.January, 1, 0, 0, 0, 0, time.UTC)
	for i := 0; i < 5*366*24*60; i += 97 {
		tick := at.Add(time.Duration(i) * time.Minute)
		if !c.match(tick) {
			t.Fatalf("每分钟的 cron 在 %s 没到点", tick)
		}
	}
}

func TestCronRawKeepsWorkflowText(t *testing.T) {
	// 多行写法（YAML 的折叠）里带着换行与多余空白：github.event.schedule 给出去的是收拢后的五个字段
	c := mustCron(t, "  0   12\t *  *  * ")
	if c.raw != "  0   12\t *  *  * " {
		t.Fatalf("原文应原样保留，得到 %q", c.raw)
	}
	if !strings.Contains(mustCron(t, "0 12 * * *").raw, "12") {
		t.Fatal("原文里应有小时")
	}
}
