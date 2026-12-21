package ingress

import (
	"fmt"
	"strconv"
	"strings"
	"time"

	// 工作流里可以写 timezone（IANA 时区名）：把时区数据库嵌进程序，系统里没装 /usr/share/zoneinfo 也认得
	_ "time/tzdata"
)

// 定时触发用的 cron：GitHub Actions 的写法——五个字段（分 时 日 月 周），支持 * , - /，
// 缺省按 UTC 判定。语义按标准 cron（Vixie cron / robfig/cron 那一套），GitHub 文档只写了语法没写语义，
// 周字段 0 与 7 都是周日、日与周两个字段「一个是 * 就都要满足，都限定就任一满足」是各家 cron 的通行做法。

type cronSpec struct {
	min, hour, dom, month, dow uint64 // 位图：第 n 位 = 值 n（周字段的 7 并入 0）
	domStar, dowStar           bool   // 日 / 周字段算不算「没限定」（以 * 开头；决定两者怎么组合）
	loc                        *time.Location
	raw                        string // 工作流里写的原文（github.event.schedule 取的就是它）
}

type cronRange struct{ lo, hi int }

var cronRanges = [5]cronRange{{0, 59}, {0, 23}, {1, 31}, {1, 12}, {0, 7}}

func cronBit(v int, dow bool) uint64 {
	if dow {
		v %= 7
	}
	return uint64(1) << uint(v)
}

// parseCronField：一个字段 → 位图，以及它算不算「没限定」。以 * 开头的写法（*、*/n）都算没限定——
// 与 Vixie cron 一致（它也是看这个字段是不是以 * 开头）：`0 0 */2 * 5` 是「既是单日又是周五」，
// 而不是「单日或周五」。
func parseCronField(field string, r cronRange, dow bool) (uint64, bool, error) {
	mask, star := uint64(0), false
	for _, part := range strings.Split(field, ",") {
		step, rng := 1, part
		if before, after, found := strings.Cut(part, "/"); found {
			rng = before
			n, err := strconv.Atoi(after)
			if err != nil || n < 1 {
				return 0, false, fmt.Errorf("步长要是正整数：%q", part)
			}
			step = n
		}
		lo, hi := 0, 0
		switch {
		case rng == "*":
			lo, hi = r.lo, r.hi
			star = true
		case strings.Contains(rng, "-"):
			a, b, ok := strings.Cut(rng, "-")
			if !ok {
				return 0, false, fmt.Errorf("范围写法不对：%q", part)
			}
			var err, errB error
			lo, err = strconv.Atoi(a)
			hi, errB = strconv.Atoi(b)
			if err != nil || errB != nil {
				return 0, false, fmt.Errorf("范围两端要是整数：%q", part)
			}
		default:
			n, err := strconv.Atoi(rng)
			if err != nil {
				return 0, false, fmt.Errorf("要是整数：%q", part)
			}
			lo = n
			hi = n
			if step != 1 {
				hi = r.hi // a/n：从 a 起到上限，每隔 n
			}
		}
		if lo < r.lo || hi > r.hi || lo > hi {
			return 0, false, fmt.Errorf("取值要在 %d–%d 之间：%q", r.lo, r.hi, part)
		}
		for v := lo; v <= hi; v += step {
			mask |= cronBit(v, dow)
		}
	}
	if mask == 0 {
		return 0, false, fmt.Errorf("没有匹配任何值：%q", field)
	}
	return mask, star, nil
}

// parseCron：五个字段的 cron 表达式。loc 为空 = UTC。
func parseCron(expr string, loc *time.Location) (*cronSpec, error) {
	fields := strings.Fields(expr)
	if len(fields) != 5 {
		return nil, fmt.Errorf("cron 要有五个字段（分 时 日 月 周），现在是 %d 个", len(fields))
	}
	if loc == nil {
		loc = time.UTC
	}
	s := &cronSpec{loc: loc, raw: expr}
	masks := [5]*uint64{&s.min, &s.hour, &s.dom, &s.month, &s.dow}
	for i, field := range fields {
		mask, star, err := parseCronField(field, cronRanges[i], i == 4)
		if err != nil {
			return nil, fmt.Errorf("第 %d 个字段 %q：%w", i+1, field, err)
		}
		*masks[i] = mask
		if i == 2 {
			s.domStar = star
		}
		if i == 4 {
			s.dowStar = star
		}
	}
	return s, nil
}

// match：这一分钟（按 cron 自己的时区看）到点没有。
func (c *cronSpec) match(t time.Time) bool {
	l := t.In(c.loc)
	if c.month&cronBit(int(l.Month()), false) == 0 {
		return false
	}
	domOK := c.dom&cronBit(l.Day(), false) != 0
	dowOK := c.dow&cronBit(int(l.Weekday()), true) != 0
	// 日与周：有一个是 * 就两个都要满足（是 * 的那个恒真）；都限定了就任一满足
	if c.domStar || c.dowStar {
		if !domOK || !dowOK {
			return false
		}
	} else if !domOK && !dowOK {
		return false
	}
	return c.hour&cronBit(l.Hour(), false) != 0 && c.min&cronBit(l.Minute(), false) != 0
}

// next：from 之后（不含 from 这一分钟）第一个到点的分钟。五年内找不到 = 零值
// （比如 2 月 30 日这种永远不成立的日子）。
func (c *cronSpec) next(from time.Time) time.Time {
	start := from.In(c.loc).Truncate(time.Minute).Add(time.Minute)
	noon := time.Date(start.Year(), start.Month(), start.Day(), 12, 0, 0, 0, c.loc)
	// 先看 start 所在这一天剩下的时间，再按天往后找
	for i := 0; i < 366*5; i++ {
		if c.dayOK(noon) {
			// 一天里按绝对时间一分钟一分钟地走，不按「本地几点几分」拼时刻：有夏令时的时区里一天不一定是 24 小时，
			// 拼出来的钟点可能不存在（拨快时跳过去的那一段），也可能出现两次（拨慢时重复的那一段）
			for t := noon.Add(-12 * time.Hour); t.Before(noon.Add(13 * time.Hour)); t = t.Add(time.Minute) {
				l := t.In(c.loc)
				if l.Day() == noon.Day() && c.hour&cronBit(l.Hour(), false) != 0 && c.min&cronBit(l.Minute(), false) != 0 &&
					!t.Before(start) {
					return t
				}
			}
		}
		noon = noon.AddDate(0, 0, 1)
	}
	return time.Time{}
}

// dayOK：某一天的日期与星期组合后匹配没有（规则同 match）。
func (c *cronSpec) dayOK(day time.Time) bool {
	if c.month&cronBit(int(day.Month()), false) == 0 {
		return false
	}
	domOK := c.dom&cronBit(day.Day(), false) != 0
	dowOK := c.dow&cronBit(int(day.Weekday()), true) != 0
	if c.domStar || c.dowStar {
		return domOK && dowOK
	}
	return domOK || dowOK
}
