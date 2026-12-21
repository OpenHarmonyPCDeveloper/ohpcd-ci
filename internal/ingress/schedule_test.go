package ingress

// 定时触发（on: schedule）：到点建构建、幂等与最短间隔、默认分支、缓存刷新、开关、出错后的重试。

import (
	"context"
	"crypto/sha1"
	"encoding/hex"
	"errors"
	"os"
	"path/filepath"
	"regexp"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/OpenHarmonyPCDeveloper/ohpcd-runner/pkg/logx"
)

const (
	tickWorkflow    = ".github/workflows/tick.yml"
	nightlyWorkflow = ".github/workflows/nightly.yml"
)

var scheduleIDRe = regexp.MustCompile(`^schedule-[0-9a-f]{16}-[0-9]{12}$`)

func scheduledWorkflow(cron string) string {
	return "name: Tick\non:\n  schedule:\n    - cron: '" + cron + "'\njobs:\n  tick:\n    runs-on: ubuntu-latest\n    steps:\n      - run: date\n"
}

func writeWorkflow(t *testing.T, h *harness, path, content string) {
	t.Helper()
	target := filepath.Join(h.cfg.LocalRoot, filepath.FromSlash(testRepo), filepath.FromSlash(path))
	if err := os.MkdirAll(filepath.Dir(target), 0o755); err != nil {
		t.Fatalf("建目录: %v", err)
	}
	if err := os.WriteFile(target, []byte(content), 0o644); err != nil {
		t.Fatalf("写工作流 %s: %v", path, err)
	}
}

// acceptSchedule：让假控制面对定时触发的事件一律放行，别的事件照旧判。
func acceptSchedule(h *harness) {
	h.control.accept = func(path string, event map[string]any) (string, bool) {
		if pyStr(event["name"]) == EventSchedule {
			return "", false
		}
		return declineReason(path, event)
	}
}

// pinClock：把钟钉在 at 上，返回它的地址（测试里改它 = 时间往前走）。测试结束还原。
func pinClock(t *testing.T, at time.Time) *time.Time {
	t.Helper()
	orig := wallClock
	wallClock = func() time.Time { return at }
	t.Cleanup(func() { wallClock = orig })
	return &at
}

func utc(month time.Month, day, hour, minute int) time.Time {
	return time.Date(2026, month, day, hour, minute, 0, 0, time.UTC)
}

func sha1Hex(s string) string {
	sum := sha1.Sum([]byte(s))
	return hex.EncodeToString(sum[:])
}

// due：对一轮表，返回这一轮交给控制面的定时触发投递编号。
func due(t *testing.T, h *harness) []string {
	t.Helper()
	before := len(h.control.created)
	h.engine.ScheduleDue(testCtx)
	var ids []string
	for _, call := range h.control.created[before:] {
		ids = append(ids, pyStr(eventOf(t, call)["delivery_id"]))
	}
	return ids
}

// forceRefresh：让下一轮对表一定重新读工作流文件（不等刷新间隔）。
func forceRefresh(h *harness) {
	h.engine.sched.mu.Lock()
	h.engine.sched.refreshed = time.Time{}
	h.engine.sched.mu.Unlock()
}

func TestScheduleCrons(t *testing.T) {
	cases := []struct {
		name, workflow string
		want           []string
		declined       []string
	}{
		{"一条", "on:\n  schedule:\n    - cron: '17 3 * * *'\n", []string{"17 3 * * *"}, nil},
		{"多条（按文件里的先后）", "on:\n  schedule:\n    - cron: '0 12 * * 1'\n    - cron: '0 0 * * *'\n",
			[]string{"0 12 * * 1", "0 0 * * *"}, nil},
		{"与别的事件并列", "on:\n  push:\n  pull_request:\n  schedule:\n    - cron: '*/5 * * * *'\n", []string{"*/5 * * * *"}, nil},
		{"只写一条时的简写", "on:\n  schedule:\n    cron: '0 1 * * *'\n", []string{"0 1 * * *"}, nil},
		{"不带引号的 cron", "on:\n  schedule:\n    - cron: 0 0 1 * *\n", []string{"0 0 1 * *"}, nil},
		{"折叠成一行的多行 cron", "on:\n  schedule:\n    - cron: >-\n        0 5 * * *\n", []string{"0 5 * * *"}, nil},
		{"不带引号的 on（YAML 1.1 当成 true）", "true:\n  schedule:\n    - cron: '0 1 * * *'\n", []string{"0 1 * * *"}, nil},
		{"没有 schedule", "on:\n  push:\n  workflow_dispatch:\n", nil, nil},
		{"只写了 schedule 却没写 cron", "on:\n  schedule:\n", nil, nil},
		{"on 是事件名数组", "on: [push, schedule]\n", nil, nil},
		{"带 timezone：按那个时区判到点", "on:\n  schedule:\n    - cron: '0 9 * * *'\n      timezone: 'Asia/Shanghai'\n",
			[]string{"0 9 * * *"}, nil},
		{"timezone 不是可用的时区名：这一条不生效", "on:\n  schedule:\n    - cron: '0 9 * * *'\n      timezone: 'Mars/Olympus'\n",
			nil, []string{"0 9 * * *"}},
		{"写错的 cron 不生效", "on:\n  schedule:\n    - cron: 'every monday'\n", nil, []string{"every monday"}},
		{"多条里写错的那条不生效", "on:\n  schedule:\n    - cron: '0 0 * * *'\n    - cron: '61 * * * *'\n",
			[]string{"0 0 * * *"}, []string{"61 * * * *"}},
		{"不是 YAML", "on: [\n", nil, nil},
		{"顶层不是映射", "- push\n", nil, nil},
		{"空文件", "", nil, nil},
	}
	for _, tc := range cases {
		crons, declined := scheduleCrons([]byte(tc.workflow))
		var got []string
		for _, c := range crons {
			got = append(got, c.raw)
		}
		var gotDeclined []string
		for _, d := range declined {
			gotDeclined = append(gotDeclined, d.raw)
		}
		wantEqual(t, tc.name+"：生效的 cron", strings.Join(got, " | "), strings.Join(tc.want, " | "))
		wantEqual(t, tc.name+"：不生效的 cron", strings.Join(gotDeclined, " | "), strings.Join(tc.declined, " | "))
	}
	// 时区名不可用与写错的 cron：原因分开写
	_, declined := scheduleCrons([]byte("on:\n  schedule:\n    - cron: '0 0 * * *'\n      timezone: 'Mars/Olympus'\n    - cron: 'x'\n"))
	if len(declined) != 2 || !strings.Contains(declined[0].why, "timezone") || !strings.Contains(declined[1].why, "写法") {
		t.Errorf("两条不生效的原因不对：%+v", declined)
	}
}

// 带 timezone 的 cron 按那个时区判到点。夏令时跳过去的时刻不补（同 GitHub）：那一分钟的本地时间不存在；
// 回拨时重复出现的本地时刻会各算一次（GitHub 没有写明这种情况，如实记在这里）。
func TestScheduleCronUsesDeclaredTimeZone(t *testing.T) {
	crons, declined := scheduleCrons([]byte("on:\n  schedule:\n    - cron: '0 9 * * *'\n      timezone: 'Asia/Shanghai'\n"))
	if len(crons) != 1 || declined != nil {
		t.Fatalf("crons=%d declined=%v", len(crons), declined)
	}
	for _, tc := range []struct {
		at   time.Time
		want bool
	}{
		{utc(time.December, 7, 1, 0), true},   // 上海 09:00
		{utc(time.December, 7, 1, 1), false},  // 过了那一分钟
		{utc(time.December, 7, 9, 0), false},  // 上海 17:00：不是 UTC 的 9 点
		{utc(time.December, 6, 16, 0), false}, // 上海已经是 12-07 00:00：不是这一天（UTC 还是 12-06）
	} {
		if got := crons[0].match(tc.at); got != tc.want {
			t.Errorf("%s 到点=%v，应为 %v", tc.at.Format(time.RFC3339), got, tc.want)
		}
	}
	// 美国东部 2026-03-08 02:00 直接跳到 03:00；2026-11-01 01:00–02:00 出现两次
	count := func(cron string, day time.Time) int {
		list, _ := scheduleCrons([]byte("on:\n  schedule:\n    - cron: '" + cron + "'\n      timezone: 'America/New_York'\n"))
		if len(list) != 1 {
			t.Fatalf("带时区的 cron %s 没解析出来：%d", cron, len(list))
		}
		n := 0
		for m := day; m.Before(day.Add(24 * time.Hour)); m = m.Add(time.Minute) {
			if list[0].match(m) {
				n++
			}
		}
		return n
	}
	spring, fall := utc(time.March, 7, 0, 0), utc(time.November, 1, 0, 0)
	wantEqual(t, "夏令时开始的前一天（02:30）", count("30 2 * * *", spring), 1)
	wantEqual(t, "夏令时开始的那一天（02:30 不存在）", count("30 2 * * *", spring.Add(24*time.Hour)), 0)
	wantEqual(t, "夏令时结束的那一天（01:30 出现两次）", count("30 1 * * *", fall), 2)
}

// 带 timezone 的工作流到点时照常建出定时触发；投递编号末尾仍是 UTC 时刻。
func TestScheduleFiresInDeclaredTimeZone(t *testing.T) {
	h := newHarness(t, nil)
	writeWorkflow(t, h, tickWorkflow,
		"name: Tick\non:\n  schedule:\n    - cron: '0 9 * * *'\n      timezone: 'Asia/Shanghai'\njobs:\n  tick:\n    runs-on: ubuntu-latest\n    steps:\n      - run: date\n")
	acceptSchedule(h)
	clock := pinClock(t, utc(time.December, 7, 1, 0)) // 上海 09:00

	ids := due(t, h)
	wantEqual(t, "按上海时间 9 点到点", len(ids), 1)
	if len(ids) == 1 && !strings.HasSuffix(ids[0], "202612070100") {
		t.Errorf("投递编号末尾是 UTC 时刻：%s", ids[0])
	}
	*clock = utc(time.December, 7, 9, 0) // 上海 17:00
	wantEqual(t, "UTC 的 9 点不是它的时间", len(due(t, h)), 0)
}

func TestScheduleFiresDeclaredWorkflowOnDefaultBranch(t *testing.T) {
	h := newHarness(t, nil)
	writeWorkflow(t, h, tickWorkflow, scheduledWorkflow("17 3 * * *"))
	acceptSchedule(h)
	clock := pinClock(t, utc(time.December, 7, 3, 17))

	ids := due(t, h)
	wantEqual(t, "到点建出的定时触发", len(ids), 1)
	if len(ids) != 1 {
		t.Fatal("没有建出定时触发")
	}
	if !scheduleIDRe.MatchString(ids[0]) || !strings.HasSuffix(ids[0], "202612070317") {
		t.Errorf("投递编号的形状不对：%s", ids[0])
	}
	if len(h.control.created) != 1 {
		t.Fatalf("只应交 1 个工作流，交了 %d 次", len(h.control.created))
	}
	call := h.control.created[0]
	wantEqual(t, "仓库（小写）", call["repo"], testRepo)
	wantEqual(t, "工作流", call["path"], tickWorkflow)
	wantEqual(t, "工作流内容", call["content"], scheduledWorkflow("17 3 * * *"))
	ev := eventOf(t, call)
	wantEqual(t, "事件名", ev["name"], "schedule")
	wantEqual(t, "ref 是默认分支的完整引用", ev["ref"], "refs/heads/main")
	wantEqual(t, "提交号（与手动触发同一个分支得到的一样）", ev["head_sha"], sha1Hex("main"))
	wantNil(t, "没有触发人", ev["actor"])
	wantBool(t, "write_access", ev["write_access"], true)
	raw, _ := ev["raw"].(map[string]any)
	wantEqual(t, "github.event.schedule 是触发的 cron 原文", raw["schedule"], "17 3 * * *")
	wantEqual(t, "github.event.ref", raw["ref"], "refs/heads/main")
	wantEqual(t, "github.event.repository.full_name", raw["repository"].(map[string]any)["full_name"], testRepo)
	wantEqual(t, "标题", ev["display_title"], "定时触发 "+tickWorkflow)
	for _, key := range []string{"pusher", "head_commit", "pull_request", "inputs", "triggering_actor", "repository", "schedule"} {
		if _, has := ev[key]; has {
			t.Errorf("定时事件的顶层不该带 %s", key)
		}
	}

	row := mustDelivery(t, h, ids[0])
	wantEqual(t, "账本里的来源", row.Source, "schedule")
	wantEqual(t, "账本里的事件头", row.EventHeader, "schedule")
	wantEqual(t, "账本里的事件名", row.EventName, "schedule")
	wantEqual(t, "账本里的仓库", row.Repo, testRepo)
	wantEqual(t, "状态", row.State, "submitted")
	wantEqual(t, "提交号", row.HeadSHA != nil && *row.HeadSHA == sha1Hex("main"), true)
	wantEqual(t, "载荷", row.Payload,
		`{"ref": "refs/heads/main", "workflow": ".github/workflows/tick.yml", "schedule": "17 3 * * *"}`)
	runs, err := h.store.RunsForDelivery(ids[0])
	wantNoError(t, "查 run 台账", err)
	wantEqual(t, "run 台账里记了事件名", len(runs) == 1 && runs[0].EventName != nil && *runs[0].EventName == "schedule", true)

	// 过了那一分钟、不是到点的时刻：不再建
	*clock = utc(time.December, 7, 3, 18)
	wantEqual(t, "过了那一分钟", len(due(t, h)), 0)
	*clock = utc(time.December, 7, 4, 17)
	wantEqual(t, "不是到点的时刻", len(due(t, h)), 0)
	*clock = utc(time.December, 8, 3, 17)
	wantEqual(t, "第二天同一时刻再来一次", len(due(t, h)), 1)
}

func TestScheduleOnlyDeclaredWorkflowsAndOnlyOnce(t *testing.T) {
	// 测试仓自带的 ci.yml（push / pull_request / workflow_dispatch）与 release.yml（push tags）没有 schedule：
	// 到点时不该被触发。另一个工作流写了两条 cron，同一分钟都到点也只触发一次。
	h := newHarness(t, nil)
	writeWorkflow(t, h, tickWorkflow, scheduledWorkflow("0 12 * * *"))
	writeWorkflow(t, h, nightlyWorkflow,
		"name: Nightly\non:\n  schedule:\n    - cron: '0 12 * * *'\n    - cron: '0 0 1 1 *'\n  push:\n")
	acceptSchedule(h)
	clock := pinClock(t, utc(time.December, 7, 12, 0))

	ids := due(t, h)
	wantEqual(t, "两个工作流各触发一次", len(ids), 2)
	paths := []string{}
	for _, call := range h.control.created {
		paths = append(paths, pyStr(call["path"]))
	}
	wantEqual(t, "被触发的工作流（只这两个，不带自带的 ci / release）",
		strings.Join(paths, " | "), strings.Join([]string{nightlyWorkflow, tickWorkflow}, " | "))

	// 元旦 0 点：只有 nightly 的第二条到点（间隔远超 5 分钟，不受限流影响）
	*clock = time.Date(2027, time.January, 1, 0, 0, 0, 0, time.UTC)
	ids = due(t, h)
	wantEqual(t, "元旦零点", len(ids), 1)
	if len(ids) == 1 {
		last := h.control.created[len(h.control.created)-1]
		wantEqual(t, "元旦零点触发的是 nightly", pyStr(last["path"]), nightlyWorkflow)
		wantEqual(t, "github.event.schedule 是到点的那一条",
			eventOf(t, last)["raw"].(map[string]any)["schedule"], "0 0 1 1 *")
	}
}

func TestScheduleIdempotentAndMinimumGap(t *testing.T) {
	h := newHarness(t, nil)
	writeWorkflow(t, h, tickWorkflow, scheduledWorkflow("* * * * *")) // 每分钟：比 GitHub 允许的最短间隔还密
	acceptSchedule(h)
	clock := pinClock(t, utc(time.December, 7, 12, 0))
	prefix := scheduleID(testRepo, tickWorkflow, "* * * * *")

	// 进程刚起来：只往前多看「扫描间隔 + 1 分钟」，所以第一次触发的是 11:58 那一刻（账本里还没有它）
	wantEqual(t, "第一次对表", strings.Join(due(t, h), " | "), prefix+"-202612071158")
	for _, m := range []int{0, 1, 2} { // 同一分钟重复对表、之后几分钟：都不到 5 分钟
		*clock = utc(time.December, 7, 12, m)
		if got := due(t, h); len(got) != 0 {
			t.Fatalf("12:%02d 不该再触发，得到 %v", m, got)
		}
	}
	*clock = utc(time.December, 7, 12, 3) // 11:58 之后隔满 5 分钟
	wantEqual(t, "隔满 5 分钟再来一次", strings.Join(due(t, h), " | "), prefix+"-202612071203")

	// 进程重启（新的引擎、同一个账本）：接着账本里最近一次触发算，不会因为换了进程而多触发
	h.engine = NewEngine(h.cfg, h.store, h.forge, h.control, testLogger(t))
	*clock = utc(time.December, 7, 12, 4)
	wantEqual(t, "重启后 1 分钟", len(due(t, h)), 0)
	*clock = utc(time.December, 7, 12, 5)
	wantEqual(t, "重启后 2 分钟", len(due(t, h)), 0)
	*clock = utc(time.December, 7, 12, 8)
	wantEqual(t, "重启后隔满 5 分钟", strings.Join(due(t, h), " | "), prefix+"-202612071208")
	runs, err := h.store.ListDeliveries(50)
	wantNoError(t, "查账本", err)
	wantEqual(t, "账本里一共 3 条定时触发", len(runs), 3)
}

func TestScheduleDoesNotReplayMissedMinutes(t *testing.T) {
	h := newHarness(t, nil)
	writeWorkflow(t, h, tickWorkflow, scheduledWorkflow("0 12 * * *"))
	acceptSchedule(h)
	clock := pinClock(t, utc(time.December, 7, 11, 59))
	wantEqual(t, "到点前", len(due(t, h)), 0)
	*clock = utc(time.December, 7, 12, 30) // 12:00 那一刻离现在超过「扫描间隔 + 1 分钟」：不补发
	wantEqual(t, "错过的那一刻不补发", len(due(t, h)), 0)
	*clock = utc(time.December, 8, 12, 0)
	wantEqual(t, "下一次到点照常", len(due(t, h)), 1)
}

func TestScheduleCatchesUpWithinTheScanWindow(t *testing.T) {
	// 两次对表分别落在 12:02:59 与 12:04:01：12:03 那一刻不能漏
	h := newHarness(t, nil)
	writeWorkflow(t, h, tickWorkflow, scheduledWorkflow("3 12 * * *"))
	acceptSchedule(h)
	clock := pinClock(t, time.Date(2026, time.December, 7, 12, 2, 59, 0, time.UTC))
	wantEqual(t, "第一次对表", len(due(t, h)), 0)
	*clock = time.Date(2026, time.December, 7, 12, 4, 1, 0, time.UTC)
	wantEqual(t, "补上中间经过的 12:03", strings.Join(due(t, h), " | "),
		scheduleID(testRepo, tickWorkflow, "3 12 * * *")+"-202612071203")
}

func TestScheduleDisabledByConfig(t *testing.T) {
	h := newHarness(t, map[string]string{"OHPCD_WEBHOOK_SCHEDULER_ENABLED": "false"})
	writeWorkflow(t, h, tickWorkflow, scheduledWorkflow("* * * * *"))
	acceptSchedule(h)
	pinClock(t, utc(time.December, 7, 12, 0))
	wantEqual(t, "开关关着", h.engine.ScheduleDue(testCtx), 0)
	rows, err := h.store.ListDeliveries(10)
	wantNoError(t, "查账本", err)
	wantEqual(t, "账本里什么都没落", len(rows), 0)
	wantEqual(t, "控制面没被调用", len(h.control.created), 0)
}

func TestScheduleRefreshPicksUpWorkflowChanges(t *testing.T) {
	h := newHarness(t, nil)
	writeWorkflow(t, h, tickWorkflow, scheduledWorkflow("0 12 * * *"))
	acceptSchedule(h)
	clock := pinClock(t, utc(time.December, 7, 12, 0))
	wantEqual(t, "第一次到点", len(due(t, h)), 1)

	// 改了工作流：刷新间隔（缺省 5 分钟）没到之前还是按内存里的条目判
	writeWorkflow(t, h, tickWorkflow, scheduledWorkflow("2 12 * * *"))
	*clock = utc(time.December, 7, 12, 2)
	wantEqual(t, "刷新间隔内：仍按旧的条目", len(due(t, h)), 0)
	*clock = utc(time.December, 8, 12, 2)
	wantEqual(t, "刷新之后：按新的条目", len(due(t, h)), 1)

	// 工作流不再声明 schedule：之后不再触发
	writeWorkflow(t, h, tickWorkflow, "name: Tick\non:\n  push:\n")
	*clock = utc(time.December, 9, 12, 2)
	wantEqual(t, "去掉 schedule 之后", len(due(t, h)), 0)

	// 新加的工作流：刷新之后开始盯着
	writeWorkflow(t, h, nightlyWorkflow, scheduledWorkflow("0 13 * * *"))
	*clock = utc(time.December, 10, 13, 0)
	ids := due(t, h)
	wantEqual(t, "新加的工作流", len(ids), 1)
	if len(ids) == 1 {
		wantEqual(t, "触发的是新加的那个", pyStr(h.control.created[len(h.control.created)-1]["path"]), nightlyWorkflow)
	}

	// 仓库目录删了：刷新之后不再盯着
	if err := os.RemoveAll(filepath.Join(h.cfg.LocalRoot, filepath.FromSlash(testRepo))); err != nil {
		t.Fatal(err)
	}
	forceRefresh(h)
	*clock = utc(time.December, 11, 13, 0)
	wantEqual(t, "仓库没了", len(due(t, h)), 0)
}

func TestScheduleReadsWorkflowFilesOnlyOnRefresh(t *testing.T) {
	h := newHarness(t, nil)
	writeWorkflow(t, h, tickWorkflow, scheduledWorkflow("0 0 1 1 *")) // 这几轮都不到点：只数刷新时读的文件
	acceptSchedule(h)
	clock := pinClock(t, utc(time.December, 7, 12, 0))
	var reads atomic.Int64
	h.forge.readFile = func(_ context.Context, repo, path, ref string) (*string, error) {
		reads.Add(1)
		return h.local.ReadFile(context.Background(), repo, path, ref)
	}
	for m := 0; m < 4; m++ { // 一分钟一轮，共 4 轮（都在刷新间隔之内）
		*clock = utc(time.December, 7, 12, m)
		h.engine.ScheduleDue(testCtx)
	}
	// 仓库里 3 个工作流（自带的两个 + tick.yml）：只在第一轮的刷新里各读一次
	wantEqual(t, "刷新只在第一轮做", reads.Load(), int64(3))
	*clock = utc(time.December, 7, 12, 5) // 第 5 分钟：到了刷新间隔
	h.engine.ScheduleDue(testCtx)
	wantEqual(t, "到了刷新间隔再读一遍", reads.Load(), int64(6))
}

func TestScheduleAtomGitModeUsesDefaultBranch(t *testing.T) {
	h := newHarness(t, nil)
	h.cfg.ForgeMode = "atomgit"
	const (
		repo = "octo/cat"
		sha  = "0123456789abcdef0123456789abcdef01234567"
	)
	h.engine.listScheduleRepos = func(context.Context) ([]string, error) { return []string{repo}, nil }
	var looked []string
	h.forge.repoLookup = func(_ context.Context, r string) (*RepoInfo, error) {
		looked = append(looked, r)
		return &RepoInfo{DefaultBranch: "develop", DefaultSHA: sha}, nil
	}
	var listedWith []string
	h.forge.listWorkflows = func(_ context.Context, r, ref, _ string) ([]string, error) {
		listedWith = append(listedWith, ref)
		return []string{tickWorkflow}, nil
	}
	var readWith []string
	content := scheduledWorkflow("0 12 * * *")
	h.forge.readFile = func(_ context.Context, r, path, ref string) (*string, error) {
		readWith = append(readWith, ref)
		return &content, nil
	}
	acceptSchedule(h)
	clock := pinClock(t, utc(time.December, 7, 12, 0))

	wantEqual(t, "到点", len(due(t, h)), 1)
	wantEqual(t, "查过哪些仓库", strings.Join(looked, ","), repo)
	wantEqual(t, "列工作流用的提交号", strings.Join(listedWith, ","), sha)
	// 读了两遍：刷新时读一次，建 run 时再读一次
	wantEqual(t, "读工作流用的提交号", strings.Join(readWith, ","), sha+","+sha)
	ev := eventOf(t, h.control.created[0])
	if _, has := ev["repository"]; has {
		t.Error("事件体的顶层不该带 repository（它在 raw 里）")
	}
	wantEqual(t, "ref 是平台默认分支", ev["ref"], "refs/heads/develop")
	wantEqual(t, "提交号是默认分支的最新提交", ev["head_sha"], sha)
	wantEqual(t, "raw 里的仓库名", ev["raw"].(map[string]any)["repository"].(map[string]any)["full_name"], repo)

	// 平台没给默认分支的提交号：解析默认分支拿提交号
	h.forge.repoLookup = func(context.Context, string) (*RepoInfo, error) {
		return &RepoInfo{DefaultBranch: "develop"}, nil
	}
	var resolved []string
	h.forge.resolveSHA = func(_ context.Context, r, ref string) (*string, error) {
		resolved = append(resolved, ref)
		s := sha
		return &s, nil
	}
	*clock = utc(time.December, 8, 12, 0)
	wantEqual(t, "第二天到点", len(due(t, h)), 1)
	wantEqual(t, "解析的是默认分支", strings.Join(resolved, ","), "develop")

	// atomgit 模式的仓库清单来自账本：定时器只盯着收过事件 / 被手动触发过的仓库
	h.engine.listScheduleRepos = nil
	repos, err := h.engine.scheduleRepoList(testCtx)
	wantNoError(t, "列仓库", err)
	// 刚才那次定时触发记下的那一行带着平台；测试钩子给的清单不带平台，按缺省平台算
	wantEqual(t, "账本里出现过的仓库（刚才那次定时触发记下的）", repos,
		[]scheduleTarget{{provider: SourceAtomGit, repo: repo}})
}

func TestScheduleSkipsMissingRepoAndBrokenSources(t *testing.T) {
	h := newHarness(t, nil)
	writeWorkflow(t, h, tickWorkflow, scheduledWorkflow("* * * * *"))
	acceptSchedule(h)
	clock := pinClock(t, utc(time.December, 7, 12, 0))
	// 仓库不存在（平台上没有 / 目录删了）
	h.forge.repoLookup = func(context.Context, string) (*RepoInfo, error) { return nil, nil }
	wantEqual(t, "仓库不存在", h.engine.ScheduleDue(testCtx), 0)
	// 查仓库出错、列不出工作流、读不了文件：这一轮跳过，不崩
	h.forge.repoLookup = func(context.Context, string) (*RepoInfo, error) { return &RepoInfo{}, nil }
	h.forge.listWorkflows = func(context.Context, string, string, string) ([]string, error) {
		return nil, &ForgeError{502, "平台不可用"}
	}
	forceRefresh(h)
	wantEqual(t, "列不出工作流", h.engine.ScheduleDue(testCtx), 0)
	h.forge.listWorkflows = func(context.Context, string, string, string) ([]string, error) {
		return []string{tickWorkflow}, nil
	}
	h.forge.readFile = func(context.Context, string, string, string) (*string, error) {
		return nil, &ForgeError{502, "平台不可用"}
	}
	forceRefresh(h)
	wantEqual(t, "读不了文件", h.engine.ScheduleDue(testCtx), 0)
	// 仓库清单本身读不到：沿用上一次的清单（这里是空），也不崩
	h.engine.listScheduleRepos = func(context.Context) ([]string, error) { return nil, errors.New("列不出来") }
	forceRefresh(h)
	wantEqual(t, "清单读不到", h.engine.ScheduleDue(testCtx), 0)
	wantEqual(t, "控制面没被调用", len(h.control.created), 0)

	// 清单读不到之前已经读到过条目：沿用上一次的条目，照样到点触发
	h.engine.listScheduleRepos = nil
	h.forge.repoLookup, h.forge.listWorkflows, h.forge.readFile = nil, nil, nil
	forceRefresh(h)
	*clock = utc(time.December, 7, 12, 5)
	wantEqual(t, "恢复之后读到条目", h.engine.ScheduleDue(testCtx), 1)
	h.engine.listScheduleRepos = func(context.Context) ([]string, error) { return nil, errors.New("列不出来") }
	forceRefresh(h)
	*clock = utc(time.December, 7, 12, 10)
	wantEqual(t, "清单读不到时沿用上一次的条目", h.engine.ScheduleDue(testCtx), 1)
}

func TestScheduleControlDownRetriesInBackground(t *testing.T) {
	h := newHarness(t, nil)
	writeWorkflow(t, h, tickWorkflow, scheduledWorkflow("0 12 * * *"))
	acceptSchedule(h)
	clock := pinClock(t, utc(time.December, 7, 12, 0))
	h.control.failTimes = 1 // 对表那一刻控制面正好不可用

	wantEqual(t, "这一轮没建成", len(due(t, h)), 0)
	rows, err := h.store.ListDeliveries(10)
	wantNoError(t, "查账本", err)
	wantEqual(t, "投递已经落在账本里", len(rows), 1)
	if len(rows) != 1 {
		t.Fatal("账本里没有这条投递")
	}
	did := rows[0].DeliveryID
	wantState(t, h, did, "received")

	tick(t, h) // 后台循环按退避重试
	wantState(t, h, did, "submitted")
	wantEqual(t, "重试时建出了 run", len(h.control.runs), 1)
	ev := eventOf(t, h.control.created[0])
	wantEqual(t, "重试时的事件名", ev["name"], "schedule")
	wantEqual(t, "重试时的 cron", ev["raw"].(map[string]any)["schedule"], "0 12 * * *")
	wantEqual(t, "重试时的提交号", ev["head_sha"], sha1Hex("main"))

	// 控制面明确拒绝（比如仓库没登记）：不重试，直接记失败
	*clock = utc(time.December, 8, 12, 0)
	h.control.rejectWith = &ControlError{404, "仓库没登记"}
	wantEqual(t, "被拒绝的这一轮", len(due(t, h)), 0)
	tick(t, h)
	rows, _ = h.store.ListDeliveries(10)
	wantEqual(t, "账本里两条", len(rows), 2)
	if len(rows) == 2 {
		wantEqual(t, "被拒绝的那条记失败", rows[0].State, "failed")
		wantContains(t, "失败原因", deref(rows[0].Reason), "仓库没登记")
	}
}

func TestScheduleReplayAndRerun(t *testing.T) {
	h := newHarness(t, nil)
	writeWorkflow(t, h, tickWorkflow, scheduledWorkflow("0 12 * * *"))
	acceptSchedule(h)
	pinClock(t, utc(time.December, 7, 12, 0))
	ids := due(t, h)
	if len(ids) != 1 {
		t.Fatalf("应触发一次，得到 %v", ids)
	}
	did := ids[0]

	// 重新排队同一条投递：控制面按 delivery_id + 路径查重，不会建出第二个 run
	ok, err := h.engine.Replay(did)
	wantNoError(t, "重新排队", err)
	wantBool(t, "重新排队", ok, true)
	tick(t, h)
	wantState(t, h, did, "submitted")
	wantEqual(t, "run 还是一个", len(h.control.runs), 1)

	// 重新运行：新的投递、新的 run，事件还是定时触发、cron 原文不变
	result, err := h.engine.Rerun(testCtx, did, rerunOptions{})
	wantNoError(t, "重新运行", err)
	wantEqual(t, "重新运行的投递编号", result.DeliveryID, did+".rerun-1")
	wantEqual(t, "重新运行建出 run", result.Created, 1)
	wantEqual(t, "run 变成两个", len(h.control.runs), 2)
	last := eventOf(t, h.control.created[len(h.control.created)-1])
	wantEqual(t, "重新运行的事件名", last["name"], "schedule")
	wantEqual(t, "重新运行的 cron", last["raw"].(map[string]any)["schedule"], "0 12 * * *")
	wantEqual(t, "重新运行的 ref", last["ref"], "refs/heads/main")
	wantEqual(t, "重新运行的投递编号进了事件", last["delivery_id"], did+".rerun-1")
	wantState(t, h, did+".rerun-1", "submitted")

	// 指名一个这条投递当初没建过 run 的工作流：拒绝
	_, err = h.engine.Rerun(testCtx, did, rerunOptions{Workflow: "ci.yml"})
	wantError(t, "指名别的工作流", "rerunRefused", err)
}

func TestScheduleEventShape(t *testing.T) {
	ev := ScheduleEvent("d1", "octo/cat", "refs/heads/main", "abc", "0 0 * * *", "标题")
	wantEqual(t, "事件名", ev.Name, "schedule")
	wantEqual(t, "仓库", ev.Repo, "octo/cat")
	wantEqual(t, "标题", ev.DisplayTitle, "标题")
	wantNilPtr(t, "不是合并请求", ev.PRNumber)
	wantEqual(t, "提交号", ev.HeadSHA(), "abc")
	wantEqual(t, "触发人为空", ev.Actor(), "")
	wantJSON(t, "事件体", ev.Body, map[string]any{
		"delivery_id": "d1", "name": "schedule", "ref": "refs/heads/main", "head_sha": "abc", "actor": nil,
		"write_access": true, "display_title": "标题",
		"raw": map[string]any{"schedule": "0 0 * * *", "ref": "refs/heads/main", "repository": map[string]any{"full_name": "octo/cat"}},
	})
}

func TestScheduleConfig(t *testing.T) {
	cfg := makeConfig(t, t.TempDir(), nil)
	wantBool(t, "缺省开着", cfg.SchedulerEnabled, true)
	wantEqual(t, "缺省每 60 秒对一次表", cfg.SchedulerScanSeconds, 60.0)
	wantEqual(t, "缺省每 300 秒刷新一次", cfg.SchedulerRefreshSeconds, 300.0)
	cfg = makeConfig(t, t.TempDir(), map[string]string{
		"OHPCD_WEBHOOK_SCHEDULER_ENABLED":         "0",
		"OHPCD_WEBHOOK_SCHEDULER_SCAN_SECONDS":    "30",
		"OHPCD_WEBHOOK_SCHEDULER_REFRESH_SECONDS": "60",
	})
	wantBool(t, "关掉", cfg.SchedulerEnabled, false)
	wantEqual(t, "对表间隔", cfg.SchedulerScanSeconds, 30.0)
	wantEqual(t, "刷新间隔", cfg.SchedulerRefreshSeconds, 60.0)
	for key, want := range map[string]string{
		"OHPCD_WEBHOOK_SCHEDULER_ENABLED":         "scheduler_enabled",
		"OHPCD_WEBHOOK_SCHEDULER_SCAN_SECONDS":    "scheduler_scan_seconds",
		"OHPCD_WEBHOOK_SCHEDULER_REFRESH_SECONDS": "scheduler_refresh_seconds",
	} {
		_, err := LoadConfig(func(name string) (string, bool) {
			if name == key {
				return map[string]string{
					"OHPCD_WEBHOOK_SCHEDULER_ENABLED":         "maybe",
					"OHPCD_WEBHOOK_SCHEDULER_SCAN_SECONDS":    "0.5",
					"OHPCD_WEBHOOK_SCHEDULER_REFRESH_SECONDS": "5",
				}[key], true
			}
			return "", false
		})
		if err == nil || !strings.Contains(err.Error(), want) {
			t.Errorf("%s 写了不该写的值时应报「%s」，得到 %v", key, want, err)
		}
	}
}

func TestLocalScheduleRepos(t *testing.T) {
	root := t.TempDir()
	for _, dir := range []string{"OpenHarmonyPCDeveloper/Repo-A", "octo/b", "x/y/z"} {
		if err := os.MkdirAll(filepath.Join(root, filepath.FromSlash(dir)), 0o755); err != nil {
			t.Fatal(err)
		}
	}
	if err := os.WriteFile(filepath.Join(root, "_comments.jsonl"), []byte("{}\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(root, "octo", "notes.txt"), []byte("x"), 0o644); err != nil {
		t.Fatal(err)
	}
	repos, err := localScheduleRepos(root)
	wantNoError(t, "列仓库", err)
	wantEqual(t, "两层目录、名字转小写、文件不算", strings.Join(repos, " | "),
		"octo/b | openharmonypcdeveloper/repo-a | x/y")

	repos, err = localScheduleRepos(filepath.Join(root, "not-there"))
	wantNoError(t, "根目录还没有", err)
	wantEqual(t, "根目录还没有：空", len(repos), 0)
}

func TestStoreListReposAndLastScheduleFire(t *testing.T) {
	h := newHarness(t, nil)
	// 账本里出现过的仓库（去重、排序）；定时触发的投递按编号前缀查最近一次
	feedFixture(t, h, "push", "d1")
	feedFixture(t, h, "merge_request_open", "d2")
	insert := func(did string) {
		t.Helper()
		if ok, err := h.store.InsertDelivery(DeliveryInsert{
			DeliveryID: did, Source: scheduleSource, EventHeader: scheduleSource, Repo: testRepo, EventName: EventSchedule,
			Payload: "{}",
		}); err != nil || !ok {
			t.Fatalf("落投递 %s: %v %v", did, ok, err)
		}
	}
	_, ok, err := h.store.LastScheduleFire("schedule-0123456789abcdef")
	wantNoError(t, "还没触发过", err)
	wantBool(t, "还没触发过", ok, false)
	insert("schedule-0123456789abcdef-202612071200")
	last, ok, err := h.store.LastScheduleFire("schedule-0123456789abcdef")
	wantNoError(t, "查最近一次", err)
	wantBool(t, "有记录", ok, true)
	wantEqual(t, "最近一次", last, "schedule-0123456789abcdef-202612071200")
	insert("schedule-0123456789abcdef-202612071205")
	last, _, _ = h.store.LastScheduleFire("schedule-0123456789abcdef")
	wantEqual(t, "取编号最大的（= 最新的一次）", last, "schedule-0123456789abcdef-202612071205")
	// 前缀只认完整的摘要：另一个（仓库、工作流、cron）的记录不会被当成这一条的
	last, ok, _ = h.store.LastScheduleFire("schedule-0123456789abcdee")
	wantEqual(t, "别的条目查不到", last == "" && !ok, true)

	repos, err := h.store.ListRepos()
	wantNoError(t, "列仓库", err)
	// 这一行投递没带平台：算缺省平台（atomgit）
	wantEqual(t, "账本里的仓库", repos, []RepoRef{{Provider: SourceAtomGit, Repo: testRepo}})
}

func TestRuntimeLoopUsesItsOwnInterval(t *testing.T) {
	// 定时循环与另两个循环互不牵连：各自的间隔是各自的（投递 0.2 秒、定时 60 秒）
	h := newHarness(t, nil)
	rt := &Runtime{cfg: h.cfg, log: testLogger(t), store: h.store}
	var runs atomic.Int64
	ctx, cancel := context.WithCancel(context.Background())
	rt.tasks.Add(1)
	go rt.loop(ctx, "测试循环", 0.01, func(context.Context) int {
		runs.Add(1)
		return 0
	})
	deadline := time.Now().Add(5 * time.Second)
	for runs.Load() < 3 && time.Now().Before(deadline) {
		time.Sleep(5 * time.Millisecond)
	}
	cancel()
	rt.tasks.Wait()
	wantEqual(t, "按自己的间隔一轮轮跑（至少 3 轮）", runs.Load() >= 3, true)
}

func TestRuntimeStartCountsSchedulerLoop(t *testing.T) {
	// 循环全开（含定时循环）：取消之后 Stop 能等到所有循环退出
	h := newHarness(t, nil)
	h.cfg.LoopsEnabled = true
	rt := &Runtime{
		cfg: h.cfg, log: testLogger(t), red: logx.NewRedactor(),
		store: h.store, forge: h.forge, control: h.control, engine: h.engine,
	}
	rt.handler = rt.buildHandler()
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	rt.Start(ctx) // 已经取消了：三个循环起来就退出，一轮也不跑
	done := make(chan struct{})
	go func() {
		rt.Stop()
		close(done)
	}()
	select {
	case <-done:
	case <-time.After(5 * time.Second):
		t.Fatal("Stop 没等到后台循环退出")
	}
}
