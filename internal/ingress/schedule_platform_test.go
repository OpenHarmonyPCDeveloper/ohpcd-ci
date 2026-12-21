package ingress

// 定时触发带平台：
//   - 投递编号：缺省平台的编号不带平台（账本里已有的定时投递编号对得上），别的平台把平台算进摘要；
//   - 仓库清单带着平台：本地目录模式 / 测试钩子给的仓库名按账本里最近一次投递的平台算，atomgit 模式两个平台各算各的；
//   - 到点时各走各的平台适配器，落账本、建 run 都带着平台；两次触发最短间隔的限制也按平台各算各的。

import (
	"context"
	"fmt"
	"os"
	"path/filepath"
	"regexp"
	"strings"
	"testing"
	"time"
)

// schedulePrefixRe：定时投递编号去掉末尾的时刻之后的那一段（schedule-<16 位十六进制>）。
var schedulePrefixRe = regexp.MustCompile(`^schedule-[0-9a-f]{16}$`)

// writeRepoWorkflow：在本地目录模式下给仓库 repo 放一个工作流文件（writeWorkflow 只认夹具那一个仓库）。
func writeRepoWorkflow(t *testing.T, h *harness, repo, path, content string) {
	t.Helper()
	target := filepath.Join(h.cfg.LocalRoot, filepath.FromSlash(repo), filepath.FromSlash(path))
	if err := os.MkdirAll(filepath.Dir(target), 0o755); err != nil {
		t.Fatalf("建目录: %v", err)
	}
	if err := os.WriteFile(target, []byte(content), 0o644); err != nil {
		t.Fatalf("写工作流 %s/%s: %v", repo, path, err)
	}
}

func TestScheduleIDKeepsTheDefaultPlatformAndSeparatesTheOthers(t *testing.T) {
	h := newHarness(t, nil)
	const cron = "0 12 * * *"
	legacy := scheduleID(testRepo, tickWorkflow, cron)
	// 没带平台 = 缺省平台（AtomGit）：编号与账本里已有的定时投递对得上
	wantEqual(t, "缺省平台的编号", h.engine.scheduleIDFor("", testRepo, tickWorkflow, cron), legacy)
	wantEqual(t, "写明 AtomGit 的编号", h.engine.scheduleIDFor(SourceAtomGit, testRepo, tickWorkflow, cron), legacy)
	github := h.engine.scheduleIDFor(SourceGitHub, testRepo, tickWorkflow, cron)
	if github == legacy {
		t.Fatal("GitHub 上的同名仓库与缺省平台的编号相同")
	}
	if !schedulePrefixRe.MatchString(github) {
		t.Errorf("GitHub 的编号不合形状: %s", github)
	}
	// 同一个平台上换了仓库 / 工作流 / cron，编号都不一样
	for _, c := range []struct{ repo, path, cron string }{
		{"octo/other", tickWorkflow, cron}, {testRepo, nightlyWorkflow, cron}, {testRepo, tickWorkflow, "0 13 * * *"},
	} {
		if got := h.engine.scheduleIDFor(SourceGitHub, c.repo, c.path, c.cron); got == github {
			t.Errorf("换了仓库 / 工作流 / cron 之后编号没变: %s %s %s", c.repo, c.path, c.cron)
		}
	}

	// 缺省平台配成 github 的部署：github 的编号不带平台，atomgit 带平台
	s, err := OpenStore(filepath.Join(t.TempDir(), "engine.db"), SourceGitHub)
	wantNoError(t, "打开小库", err)
	t.Cleanup(func() { _ = s.Close() })
	e := NewEngine(h.cfg, s, h.forge, h.control, testLogger(t))
	wantEqual(t, "缺省平台是 github 时 github 的编号", e.scheduleIDFor(SourceGitHub, testRepo, tickWorkflow, cron), legacy)
	wantEqual(t, "缺省平台是 github 时没带平台的编号", e.scheduleIDFor("", testRepo, tickWorkflow, cron), legacy)
	atomgit := e.scheduleIDFor(SourceAtomGit, testRepo, tickWorkflow, cron)
	if atomgit == legacy || atomgit == github {
		t.Error("缺省平台换成 github 之后 atomgit 的编号该带上平台（与另外两个都不同）")
	}
	if !schedulePrefixRe.MatchString(atomgit) {
		t.Errorf("AtomGit 的编号不合形状: %s", atomgit)
	}
}

func TestScheduleTargetsFollowTheLedgerPlatform(t *testing.T) {
	h := newHarness(t, nil)
	insertDelivery(t, h.store, "gh-seen", func(d *DeliveryInsert) { d.Repo, d.Provider = "octo/gh", SourceGitHub })
	targets, err := h.engine.scheduleTargets([]string{"octo/gh", "octo/new"})
	wantNoError(t, "给不带平台的仓库名补平台", err)
	wantEqual(t, "平台按账本里最近一次投递的平台算（顺序照给的清单），新仓库用缺省平台", targets,
		[]scheduleTarget{{provider: SourceGitHub, repo: "octo/gh"}, {provider: SourceAtomGit, repo: "octo/new"}})

	// 本地目录模式的仓库清单同样带着平台；到点时两个仓库各记各的平台
	writeRepoWorkflow(t, h, "octo/gh", tickWorkflow, scheduledWorkflow("0 12 * * *"))
	writeRepoWorkflow(t, h, "octo/new", tickWorkflow, scheduledWorkflow("0 12 * * *"))
	targets, err = h.engine.scheduleRepoList(testCtx)
	wantNoError(t, "列本地目录模式下的仓库", err)
	wantEqual(t, "清单（夹具那一个仓库也在）", targets, []scheduleTarget{
		{provider: SourceGitHub, repo: "octo/gh"}, {provider: SourceAtomGit, repo: "octo/new"},
		{provider: SourceAtomGit, repo: testRepo}})
	acceptSchedule(h)
	pinClock(t, utc(time.December, 7, 12, 0))
	ids := due(t, h)
	// 夹具仓库的工作流没有写 schedule：到点的只有上面两个
	wantEqual(t, "这一轮的定时投递", ids, []string{
		scheduleID("octo/new", tickWorkflow, "0 12 * * *") + "-202612071200",
		h.engine.scheduleIDFor(SourceGitHub, "octo/gh", tickWorkflow, "0 12 * * *") + "-202612071200",
	})
	for i, want := range []string{SourceAtomGit, SourceGitHub} {
		wantEqual(t, "投递记的平台 "+ids[i], mustDelivery(t, h, ids[i]).Provider, want)
		wantEqual(t, "建 run 报的平台", h.control.created[i]["provider"], want)
		wantEqual(t, "run 记的平台", mustRun(t, h, fmt.Sprintf("run-%d", i+1)).Provider, want)
	}
}

func TestScheduleFiresOnEachPlatformWithItsOwnAdapter(t *testing.T) {
	h := newHarness(t, nil)
	h.cfg.ForgeMode = "atomgit"
	const (
		atomSHA = "0123456789abcdef0123456789abcdef01234567"
		github  = "89abcdef0123456789abcdef0123456789abcdef"
	)
	// 同名仓库在两个平台上都出现过（账本里各有一条投递）
	insertDelivery(t, h.store, "ag-seen", func(d *DeliveryInsert) { d.Repo = testRepo })
	insertDelivery(t, h.store, "gh-seen", func(d *DeliveryInsert) { d.Repo, d.Provider = testRepo, SourceGitHub })
	type calls struct{ lookup, list, read int }
	counting := func(sha string, n *calls) *stubForge {
		content := scheduledWorkflow("0 12 * * *")
		return &stubForge{
			repoLookup: func(context.Context, string) (*RepoInfo, error) {
				n.lookup++
				return &RepoInfo{DefaultBranch: "main", DefaultSHA: sha}, nil
			},
			listWorkflows: func(context.Context, string, string, string) ([]string, error) {
				n.list++
				return []string{tickWorkflow}, nil
			},
			readFile: func(context.Context, string, string, string) (*string, error) {
				n.read++
				return &content, nil
			},
		}
	}
	var atomN, ghN calls
	h.engine.forge = counting(atomSHA, &atomN)
	h.engine.github = counting(github, &ghN)
	acceptSchedule(h)
	clock := pinClock(t, utc(time.December, 7, 12, 0))

	ids := due(t, h)
	wantEqual(t, "两个平台上各触发一次", ids, []string{
		scheduleID(testRepo, tickWorkflow, "0 12 * * *") + "-202612071200",
		h.engine.scheduleIDFor(SourceGitHub, testRepo, tickWorkflow, "0 12 * * *") + "-202612071200",
	})
	for i, c := range []struct{ provider, sha string }{{SourceAtomGit, atomSHA}, {SourceGitHub, github}} {
		call := h.control.created[i]
		wantEqual(t, "建 run 报的平台", call["provider"], c.provider)
		wantEqual(t, "提交号来自这个平台的适配器", eventOf(t, call)["head_sha"], c.sha)
		wantEqual(t, "投递记的平台", mustDelivery(t, h, ids[i]).Provider, c.provider)
		wantEqual(t, "run 记的平台", mustRun(t, h, fmt.Sprintf("run-%d", i+1)).Provider, c.provider)
	}
	// 每个适配器只服务自己平台上的那一个仓库：刷新时查一次仓库、列一次工作流、读一次文件，建 run 时再读一次
	for _, side := range []struct {
		what string
		n    calls
	}{{"AtomGit", atomN}, {"GitHub", ghN}} {
		wantEqual(t, side.what+" 的适配器查仓库的次数", side.n.lookup, 1)
		wantEqual(t, side.what+" 的适配器列工作流的次数", side.n.list, 1)
		wantEqual(t, side.what+" 的适配器读工作流的次数", side.n.read, 2)
	}

	// 第二天到点：两边各自接着触发
	*clock = utc(time.December, 8, 12, 0)
	wantEqual(t, "第二天的定时投递", due(t, h), []string{
		scheduleID(testRepo, tickWorkflow, "0 12 * * *") + "-202612081200",
		h.engine.scheduleIDFor(SourceGitHub, testRepo, tickWorkflow, "0 12 * * *") + "-202612081200",
	})
}

func TestScheduleMinimumGapIsPerPlatform(t *testing.T) {
	h := newHarness(t, nil) // 本地目录模式：两个平台的仓库都是本地目录
	writeWorkflow(t, h, tickWorkflow, scheduledWorkflow("* * * * *"))
	acceptSchedule(h)
	clock := pinClock(t, utc(time.December, 7, 12, 0))
	const cron = "* * * * *"
	// 一轮里可能对上好几分钟（扫描窗口从上一次判过之后算起），这里只看编号前缀属于哪个平台、这一轮触发了几次
	prefixes := func(ids []string) []string {
		out := make([]string, 0, len(ids))
		for _, id := range ids {
			out = append(out, strings.TrimSuffix(id, id[len(id)-len("-200601021504"):]))
		}
		return out
	}
	atomPrefix := scheduleID(testRepo, tickWorkflow, cron)

	// 这个仓库只在 AtomGit 上出现过：这一轮触发一次，接下来 4 分钟都在最短间隔内
	wantEqual(t, "12:00 这一轮", prefixes(due(t, h)), []string{atomPrefix})
	*clock = utc(time.December, 7, 12, 1)
	wantEqual(t, "12:01 还在最短间隔内", len(due(t, h)), 0)

	// 12:03：同名仓库出现在 GitHub 上——这边是第一次触发，不受 AtomGit 那边两三分钟前那一次的限制
	insertDelivery(t, h.store, "gh-seen", func(d *DeliveryInsert) { d.Repo, d.Provider = testRepo, SourceGitHub })
	forceRefresh(h)
	*clock = utc(time.December, 7, 12, 3)
	wantEqual(t, "12:03 GitHub 这边第一次到点", prefixes(due(t, h)),
		[]string{h.engine.scheduleIDFor(SourceGitHub, testRepo, tickWorkflow, cron)})
	*clock = utc(time.December, 7, 12, 4)
	wantEqual(t, "12:04 两边都在最短间隔内", len(due(t, h)), 0)
}
