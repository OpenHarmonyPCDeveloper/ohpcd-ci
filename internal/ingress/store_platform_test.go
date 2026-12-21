package ingress

// 小库按平台记：
//   - 投递与 run 各带一列平台；带平台的查询（PR 头提交、同一 PR 的投递与 run、仓库清单）在两个平台之间互不相认；
//   - 不带平台的行算小库的缺省平台（Python 版留下的账本就是这样）；
//   - Python 版留下的 pr_heads（主键只有仓库与 PR 号）打开时搬成带平台的。

import (
	"path/filepath"
	"strings"
	"testing"
)

func runIDListOf(rows []*Run) []string {
	out := make([]string, 0, len(rows))
	for _, r := range rows {
		out = append(out, r.RunID)
	}
	return out
}

func TestStoreKeepsTheTwoPlatformsApart(t *testing.T) {
	s := openTestStore(t)
	// 同一个仓库、同一个 PR 号在两个平台上各有一条投递，头提交不同。AtomGit 这条没带平台（Python 版的写法）
	insertDelivery(t, s, "gh-pr", func(d *DeliveryInsert) {
		d.Source, d.Provider, d.EventName, d.Repo = "github", "github", "pull_request", testRepo
		d.PRNumber, d.HeadSHA = i64p(5), strp(prHead1)
	})
	insertDelivery(t, s, "ag-pr", func(d *DeliveryInsert) {
		d.EventName, d.Repo, d.PRNumber, d.HeadSHA = "pull_request", testRepo, i64p(5), strp(prHead2)
	})

	// 读出来：带平台的照记下的读，没带的读成缺省平台
	gh, err := s.GetDelivery("gh-pr")
	wantNoError(t, "取 GitHub 的投递", err)
	wantEqual(t, "GitHub 投递的平台", gh.Provider, SourceGitHub)
	ag, err := s.GetDelivery("ag-pr")
	wantNoError(t, "取 AtomGit 的投递", err)
	wantEqual(t, "没带平台的投递读成缺省平台", ag.Provider, SourceAtomGit)

	// 同一个 PR 的投递：各找各的
	latest, err := s.LatestPRDelivery(SourceGitHub, testRepo, 5)
	wantNoError(t, "GitHub 上这个 PR 的最近一次投递", err)
	if latest == nil {
		t.Fatal("GitHub 上这个 PR 的投递没找到")
	}
	wantEqual(t, "GitHub 上这个 PR 的最近一次投递", latest.DeliveryID, "gh-pr")
	latest, err = s.LatestPRDelivery(SourceAtomGit, testRepo, 5)
	wantNoError(t, "AtomGit 上这个 PR 的最近一次投递", err)
	if latest == nil {
		t.Fatal("AtomGit 上这个 PR 的投递没找到")
	}
	wantEqual(t, "AtomGit 上这个 PR 的最近一次投递", latest.DeliveryID, "ag-pr")
	for _, c := range []struct{ provider, head, want string }{
		{SourceGitHub, prHead1, "gh-pr"}, {SourceGitHub, prHead2, ""},
		{SourceAtomGit, prHead2, "ag-pr"}, {SourceAtomGit, prHead1, ""},
	} {
		at, err := s.PRDeliveryAtHead(c.provider, testRepo, 5, c.head)
		wantNoError(t, "按头提交找投递 "+c.provider+" "+c.head, err)
		got := ""
		if at != nil {
			got = at.DeliveryID
		}
		wantEqual(t, "按头提交找投递 "+c.provider+" "+c.head[:7], got, c.want)
	}

	// PR 头提交：两个平台上同一个 PR 号各记各的
	wantNoError(t, "记 GitHub 的头提交", s.SetPRHead(SourceGitHub, testRepo, 5, prHead1, openedAt))
	ghHead, err := s.PRHead(SourceGitHub, testRepo, 5)
	wantNoError(t, "读 GitHub 的头提交", err)
	if ghHead == nil {
		t.Fatal("GitHub 的头提交没读到")
	}
	wantEqual(t, "GitHub 的头提交", *ghHead, prHead1)
	agHead, err := s.PRHead(SourceAtomGit, testRepo, 5)
	wantNoError(t, "读 AtomGit 的头提交", err)
	wantNilPtr(t, "AtomGit 这边还没记", agHead)
	wantNoError(t, "记 AtomGit 的头提交", s.SetPRHead(SourceAtomGit, testRepo, 5, prHead2, openedAt))
	wantNoError(t, "再记 GitHub 的头提交（同一条覆盖）", s.SetPRHead(SourceGitHub, testRepo, 5, prHead2, updatedAt))
	ghHead, err = s.PRHead(SourceGitHub, testRepo, 5)
	wantNoError(t, "再读 GitHub 的头提交", err)
	if ghHead == nil {
		t.Fatal("GitHub 的头提交没读到")
	}
	wantEqual(t, "GitHub 的头提交换了", *ghHead, prHead2)
	agHead, err = s.PRHead(SourceAtomGit, testRepo, 5)
	wantNoError(t, "再读 AtomGit 的头提交", err)
	if agHead == nil {
		t.Fatal("AtomGit 的头提交没读到")
	}
	wantEqual(t, "AtomGit 的头提交没受影响", *agHead, prHead2)
	rows := mustQuery(t, s, "PRAGMA table_info(pr_heads)")
	keys := []string{}
	for _, r := range rows {
		if pyStr(r["pk"]) != "0" {
			keys = append(keys, pyStr(r["name"]))
		}
	}
	wantEqual(t, "pr_heads 的主键", keys, []string{"provider", "repo", "pr_number"})

	// run：带平台的只在自己的平台上；没带平台的按它那条投递的平台算
	for _, r := range []RunInsert{
		{RunID: "r-gh", DeliveryID: "gh-pr", Repo: testRepo, PRNumber: i64p(5), HeadSHA: strp(prHead1), Provider: SourceGitHub},
		{RunID: "r-gh-nop", DeliveryID: "gh-pr", Repo: testRepo, PRNumber: i64p(5), HeadSHA: strp(prHead1)},
		{RunID: "r-ag", DeliveryID: "ag-pr", Repo: testRepo, PRNumber: i64p(5), HeadSHA: strp(prHead2)},
	} {
		wantNoError(t, "落 run "+r.RunID, s.UpsertRun(r))
	}
	open, err := s.OpenRunsForPR(SourceGitHub, testRepo, 5, "")
	wantNoError(t, "GitHub 上这个 PR 没收口的 run", err)
	wantEqual(t, "GitHub 上这个 PR 没收口的 run", runIDListOf(open), []string{"r-gh", "r-gh-nop"})
	open, err = s.OpenRunsForPR(SourceAtomGit, testRepo, 5, "")
	wantNoError(t, "AtomGit 上这个 PR 没收口的 run", err)
	wantEqual(t, "AtomGit 上这个 PR 没收口的 run", runIDListOf(open), []string{"r-ag"})
	open, err = s.OpenRunsForPR(SourceGitHub, testRepo, 5, "r-gh")
	wantNoError(t, "排除一个 run", err)
	wantEqual(t, "排除一个 run", runIDListOf(open), []string{"r-gh-nop"})
	same, err := s.RunsForCommit(SourceGitHub, testRepo, 5, prHead1)
	wantNoError(t, "GitHub 上这个提交的 run", err)
	wantEqual(t, "GitHub 上这个提交的 run", runIDListOf(same), []string{"r-gh", "r-gh-nop"})
	same, err = s.RunsForCommit(SourceAtomGit, testRepo, 5, prHead1)
	wantNoError(t, "AtomGit 上找 GitHub 那个提交的 run", err)
	wantEqual(t, "AtomGit 上找 GitHub 那个提交的 run", runIDListOf(same), []string{})
	one, err := s.GetRun("r-gh")
	wantNoError(t, "读带平台的 run", err)
	if one == nil {
		t.Fatal("run 没读到")
	}
	wantEqual(t, "带平台的 run 读出来", one.Provider, SourceGitHub)
}

func TestStoreRepoPlatformIsTheLatestDelivery(t *testing.T) {
	s := openTestStore(t)
	seen, err := s.RepoSeen(SourceGitHub, "octo/only-gh")
	wantNoError(t, "查没见过的仓库", err)
	wantBool(t, "账本是空的", seen, false)

	insertDelivery(t, s, "only-gh", func(d *DeliveryInsert) { d.Repo, d.Provider = "Octo/Only-GH", "github" })
	// 登记检查按平台算，仓库名不分大小写
	for _, c := range []struct {
		provider string
		want     bool
	}{{SourceGitHub, true}, {SourceAtomGit, false}, {"", false}} {
		seen, err := s.RepoSeen(c.provider, "octo/only-gh")
		wantNoError(t, "查仓库在不在 "+c.provider, err)
		wantBool(t, "仓库在不在平台上 "+c.provider, seen, c.want)
	}
	provider, ok, err := s.RepoProvider("OCTO/ONLY-GH")
	wantNoError(t, "查仓库的平台", err)
	wantBool(t, "这个仓库出现过", ok, true)
	wantEqual(t, "仓库的平台 = 它那条投递的平台", provider, SourceGitHub)

	// 两个平台上都有同名仓库：平台算最近一条投递的
	insertDelivery(t, s, "both-ag", func(d *DeliveryInsert) { d.Repo = "octo/both" })
	insertDelivery(t, s, "both-gh", func(d *DeliveryInsert) { d.Repo, d.Provider = "octo/both", "github" })
	provider, ok, err = s.RepoProvider("octo/both")
	wantNoError(t, "查两个平台上都有的仓库", err)
	wantBool(t, "出现过", ok, true)
	wantEqual(t, "算最近一条投递的平台", provider, SourceGitHub)
	// 重发一条旧的投递不算「最近」（账本主键，重发不新增行）
	insertDelivery(t, s, "both-ag", func(d *DeliveryInsert) { d.Repo = "octo/both" })
	provider, _, err = s.RepoProvider("octo/both")
	wantNoError(t, "重发之后再查", err)
	wantEqual(t, "重发不改变平台", provider, SourceGitHub)

	refs, err := s.ListRepos()
	wantNoError(t, "列仓库", err)
	wantEqual(t, "仓库清单：平台 + 仓库，各算各的，先按平台再按仓库", refs, []RepoRef{
		{Provider: SourceAtomGit, Repo: "octo/both"},
		{Provider: SourceGitHub, Repo: "Octo/Only-GH"},
		{Provider: SourceGitHub, Repo: "octo/both"},
	})
}

func TestStoreCommitProviderIsThePlatformOfThatCommit(t *testing.T) {
	s := openTestStore(t)
	insertDelivery(t, s, "ag-1", func(d *DeliveryInsert) { d.Repo, d.HeadSHA = testRepo, strp(prHead1) })
	insertDelivery(t, s, "gh-1", func(d *DeliveryInsert) {
		d.Repo, d.HeadSHA, d.Provider = testRepo, strp(prHead2), SourceGitHub
	})
	insertDelivery(t, s, "ag-2", func(d *DeliveryInsert) { d.Repo, d.HeadSHA = testRepo, strp(pushHead) })
	for _, r := range []RunInsert{
		{RunID: "r-gh", DeliveryID: "gh-1", Repo: testRepo, HeadSHA: strp(prHead2), Provider: SourceGitHub},
		{RunID: "r-ag-old", DeliveryID: "ag-1", Repo: testRepo, HeadSHA: strp(prHead1)}, // 没带平台的 run：顺着它那条投递算
	} {
		wantNoError(t, "落 run "+r.RunID, s.UpsertRun(r))
	}
	// 这个仓库最近一次投递在 AtomGit 上；按提交号反查，各是各的平台（仓库名、提交号不分大小写）
	latest, _, err := s.RepoProvider(testRepo)
	wantNoError(t, "仓库最近一次投递的平台", err)
	wantEqual(t, "仓库最近一次投递的平台", latest, SourceAtomGit)
	for _, c := range []struct{ sha, want string }{{prHead2, SourceGitHub}, {prHead1, SourceAtomGit}} {
		provider, ok, err := s.CommitProvider(strings.ToUpper(testRepo), strings.ToUpper(c.sha))
		wantNoError(t, "按提交号查平台 "+c.sha[:7], err)
		wantBool(t, "这个提交跑过 "+c.sha[:7], ok, true)
		wantEqual(t, "提交 "+c.sha[:7]+" 的平台", provider, c.want)
	}
	_, ok, err := s.CommitProvider(testRepo, pushHead)
	wantNoError(t, "没跑过的提交", err)
	wantBool(t, "没跑过的提交", ok, false)
}

func TestStoreDefaultPlatformComesFromTheConfig(t *testing.T) {
	path := filepath.Join(t.TempDir(), "engine.db")
	s, err := OpenStore(path, " Gitea ")
	wantNoError(t, "小库的缺省平台跟着配置走", err)
	insertDelivery(t, s, "legacy", func(d *DeliveryInsert) { d.Repo = "octo/old" })
	row, err := s.GetDelivery("legacy")
	wantNoError(t, "读旧行", err)
	wantEqual(t, "旧行的平台 = 配置的缺省平台", row.Provider, "gitea")
	wantNoError(t, "记头提交", s.SetPRHead("", "octo/old", 1, prHead1, openedAt))
	seen, err := s.RepoSeen("gitea", "octo/old")
	wantNoError(t, "按缺省平台查", err)
	wantBool(t, "不带平台的行算缺省平台", seen, true)
	wantNoError(t, "关小库", s.Close())

	_, err = OpenStore(path, "Not A Provider")
	if err == nil {
		t.Fatal("缺省平台不合规时应当拒绝打开小库")
	}
	if strings.Contains(err.Error(), "Not A Provider") {
		t.Errorf("报错里不该回显输入值: %v", err)
	}
}

// oldPRHeadsDDL：Python 版 pr_heads 的建表语句——从 schema 常量里截出来（那一段原样留着）。
func oldPRHeadsDDL(t *testing.T) string {
	t.Helper()
	start := strings.Index(schema, "CREATE TABLE IF NOT EXISTS pr_heads (")
	if start < 0 {
		t.Fatal("schema 里找不到 pr_heads 的建表语句")
	}
	end := strings.Index(schema[start:], ");")
	if end < 0 {
		t.Fatal("schema 里 pr_heads 的建表语句没有收尾")
	}
	return schema[start : start+end+2]
}

func TestOldLedgerPRHeadsMoveToTheDefaultPlatform(t *testing.T) {
	// pr_heads 里的仓库名照事件里的写法存、照原样查（不分大小写的只有 deliveries 那边的登记检查）
	const storedRepo = "Ohpcd-Demo/Hello"
	path := filepath.Join(t.TempDir(), "engine.db")
	s, err := OpenStore(path)
	wantNoError(t, "打开小库", err)
	_, err = s.db.Exec("DROP TABLE pr_heads")
	wantNoError(t, "去掉新表", err)
	_, err = s.db.Exec(oldPRHeadsDDL(t))
	wantNoError(t, "建回 Python 版的表", err)
	_, err = s.db.Exec("INSERT INTO pr_heads (repo, pr_number, head_sha, event_at, updated_at) VALUES (?, ?, ?, ?, ?)",
		"Ohpcd-Demo/Hello", 7, prHead1, openedAt, "2026-12-03T10:10:01+00:00")
	wantNoError(t, "写旧行", err)
	wantNoError(t, "关小库", s.Close())

	s, err = OpenStore(path, SourceGitHub) // 这个部署的缺省平台配的是 github
	wantNoError(t, "再打开（搬表）", err)
	sha, at, ok, err := s.PRHeadRow(SourceGitHub, storedRepo, 7)
	wantNoError(t, "读搬过来的行", err)
	wantBool(t, "行搬过来了", ok, true)
	wantEqual(t, "头提交照旧", sha, prHead1)
	wantEqual(t, "事件时刻照旧", deref(at), openedAt)
	_, _, ok, err = s.PRHeadRow(SourceAtomGit, storedRepo, 7)
	wantNoError(t, "别的平台上没有这一行", err)
	wantBool(t, "旧行只算缺省平台", ok, false)
	rows := mustQuery(t, s, "PRAGMA table_info(pr_heads)")
	keys := []string{}
	for _, r := range rows {
		if pyStr(r["pk"]) != "0" {
			keys = append(keys, pyStr(r["name"]))
		}
	}
	wantEqual(t, "搬过来的表主键是三列", keys, []string{"provider", "repo", "pr_number"})

	// 搬完之后两个平台各记各的；再打开不再搬
	wantNoError(t, "另一个平台上的同一个 PR", s.SetPRHead(SourceAtomGit, storedRepo, 7, prHead2, ""))
	other, err := s.PRHead(SourceAtomGit, storedRepo, 7)
	wantNoError(t, "读另一个平台的头提交", err)
	if other == nil {
		t.Fatal("另一个平台的头提交没读到")
	}
	wantEqual(t, "另一个平台的头提交", *other, prHead2)
	wantNoError(t, "关小库", s.Close())
	s, err = OpenStore(path, SourceGitHub)
	wantNoError(t, "第三次打开", err)
	defer s.Close()
	sha, _, ok, err = s.PRHeadRow(SourceGitHub, storedRepo, 7)
	wantNoError(t, "读缺省平台上的头提交", err)
	wantBool(t, "还在", ok, true)
	wantEqual(t, "没有变", sha, prHead1)
}
