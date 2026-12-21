package ingress

// 账本的单元测试。

import (
	"fmt"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"
)

func openTestStore(t *testing.T) *Store {
	t.Helper()
	s, err := OpenStore(filepath.Join(t.TempDir(), "engine.db"))
	if err != nil {
		t.Fatalf("打开小库: %v", err)
	}
	t.Cleanup(func() { _ = s.Close() })
	return s
}

func insertDelivery(t *testing.T, s *Store, did string, mutate func(*DeliveryInsert)) bool {
	t.Helper()
	d := DeliveryInsert{DeliveryID: did, Source: "atomgit", EventHeader: "Push Hook", Payload: "{}"}
	if mutate != nil {
		mutate(&d)
	}
	inserted, err := s.InsertDelivery(d)
	if err != nil {
		t.Fatalf("落投递 %s: %v", did, err)
	}
	return inserted
}

func TestSameDeliveryIDIsAReplay(t *testing.T) {
	s := openTestStore(t)
	wantBool(t, "第一次", insertDelivery(t, s, "d1", nil), true)
	wantBool(t, "同一 id 再来", insertDelivery(t, s, "d1", nil), false)
	wantBool(t, "另一个 id", insertDelivery(t, s, "d2", nil), true)
	row, err := s.GetDelivery("d1")
	wantNoError(t, "取 d1", err)
	wantEqual(t, "d1 的 state", row.State, "received")
	// 重投不覆盖第一次的内容：第一次带的 repo 还在
	wantBool(t, "带 repo 的第一次", insertDelivery(t, s, "d3", func(d *DeliveryInsert) { d.Repo = "x/y" }), true)
	insertDelivery(t, s, "d3", func(d *DeliveryInsert) { d.Repo = "changed/y" })
	row = mustDelivery2(t, s, "d3")
	wantEqual(t, "重投不覆盖", row.Repo, "x/y")
	// 没有这一条 → nil，不是出错
	missing, err := s.GetDelivery("nope")
	wantNoError(t, "取不存在的", err)
	if missing != nil {
		t.Fatalf("不存在的投递应当是 nil: %+v", missing)
	}
}

func mustDelivery2(t *testing.T, s *Store, did string) *Delivery {
	t.Helper()
	row, err := s.GetDelivery(did)
	if err != nil || row == nil {
		t.Fatalf("取投递 %s: row=%v err=%v", did, row, err)
	}
	return row
}

func dueIDs(t *testing.T, s *Store) []string {
	t.Helper()
	due, err := s.DueDeliveries(nowTS(), 50)
	if err != nil {
		t.Fatalf("取到期投递: %v", err)
	}
	out := make([]string, 0, len(due))
	for _, d := range due {
		out = append(out, d.DeliveryID)
	}
	return out
}

func TestDueDeliveriesFollowStateAndNextAttempt(t *testing.T) {
	s := openTestStore(t)
	for _, did := range []string{"now", "later", "done", "old"} {
		insertDelivery(t, s, did, nil)
	}
	wantNoError(t, "later", s.SetDelivery("later", map[string]any{"state": "retry", "attempts": int64(1), "next_attempt_at": nowTS() + 3600}))
	wantNoError(t, "done", s.SetDelivery("done", map[string]any{"state": "submitted"}))
	wantNoError(t, "old", s.SetDelivery("old", map[string]any{"state": "retry", "attempts": int64(1), "next_attempt_at": 0.0}))
	wantEqual(t, "到期（按到达顺序）", dueIDs(t, s), []string{"now", "old"})
	// 条数上限
	due, err := s.DueDeliveries(nowTS(), 1)
	wantNoError(t, "limit=1", err)
	wantEqual(t, "limit=1 的条数", len(due), 1)
	// 失败 / 忽略的不捞
	wantNoError(t, "now → failed", s.SetDelivery("now", map[string]any{"state": "failed"}))
	wantEqual(t, "failed 不捞", dueIDs(t, s), []string{"old"})
}

func TestSetDeliveryAcceptsOnlyKnownColumns(t *testing.T) {
	s := openTestStore(t)
	insertDelivery(t, s, "d1", nil)
	err := s.SetDelivery("d1", map[string]any{"payload": "x"})
	wantError(t, "改 payload", "ValueError", err)
	wantContains(t, "改 payload 的报错", err.Error(), "不认识的字段")
	err = s.SetDelivery("d1", map[string]any{})
	wantError(t, "空更新", "ValueError", err)
	wantContains(t, "空更新的报错", err.Error(), "没有要更新")
	// 列名拼进 SQL 前先过白名单：伪造的列名进不了语句
	err = s.SetDelivery("d1", map[string]any{"state = 'x', reason": "y"})
	wantError(t, "伪造列名", "ValueError", err)

	wantNoError(t, "正常更新", s.SetDelivery("d1", map[string]any{"repo": "a/b", "state": "failed", "reason": "why"}))
	row := mustDelivery2(t, s, "d1")
	wantEqual(t, "state", row.State, "failed")
	wantEqual(t, "reason", deref(row.Reason), "why")
	wantEqual(t, "attempts（没动）", row.Attempts, int64(0))
	wantEqual(t, "repo", row.Repo, "a/b")
	// 更新过 updated_at 会变；清空 = 给 nil
	before := row.UpdatedAt
	wantNoError(t, "清 reason", s.SetDelivery("d1", map[string]any{"reason": nil}))
	row = mustDelivery2(t, s, "d1")
	if row.Reason != nil {
		t.Fatalf("reason 应当是 NULL: %q", *row.Reason)
	}
	// updated_at 是秒级精度：同一秒内的两次更新看不出差别，只验它是合法时间戳
	if _, err := time.Parse(time.RFC3339, row.UpdatedAt); err != nil || row.UpdatedAt < before {
		t.Fatalf("updated_at 不对: %q（之前 %q）", row.UpdatedAt, before)
	}
}

func TestListDeliveriesHidesThePayload(t *testing.T) {
	s := openTestStore(t)
	insertDelivery(t, s, "d1", func(d *DeliveryInsert) { d.Repo = "a/b"; d.PRNumber = i64p(3); d.Payload = `{"secret":"x"}` })
	items, err := s.ListDeliveries(10)
	wantNoError(t, "列表", err)
	wantEqual(t, "条数", len(items), 1)
	wantEqual(t, "delivery_id", items[0].DeliveryID, "d1")
	if items[0].Payload != "" {
		t.Fatalf("列表不该带 payload: %q", items[0].Payload)
	}
	// 列表接口给出去的形状：有 payload 字段名都不行
	raw := jsonBytes(t, map[string]any{"items": []DeliveryItem{items[0].Item()}})
	for _, hidden := range []string{`"payload"`, `"next_attempt_at"`, "secret"} {
		if strings.Contains(string(raw), hidden) {
			t.Fatalf("列表项里不该有 %s: %s", hidden, raw)
		}
	}
	item := items[0].Item()
	wantEqual(t, "item.repo", item.Repo, "a/b")
	wantNumber(t, "item.pr_number", item.PRNumber, 3)
	wantEqual(t, "item.reason", item.Reason, (*string)(nil))
}

func TestLatestPRDeliveryIgnoresTheFinalState(t *testing.T) {
	s := openTestStore(t)
	pr := func(d *DeliveryInsert) { d.Repo, d.PRNumber, d.EventName = "a/b", i64p(7), "pull_request" }
	insertDelivery(t, s, "a", pr)
	wantNoError(t, "a", s.SetDelivery("a", map[string]any{"state": "submitted"}))
	insertDelivery(t, s, "b", pr)
	wantNoError(t, "b", s.SetDelivery("b", map[string]any{"state": "ignored"}))
	insertDelivery(t, s, "c", func(d *DeliveryInsert) { d.Repo, d.PRNumber, d.EventName = "a/b", i64p(7), "rebuild" })
	insertDelivery(t, s, "d", func(d *DeliveryInsert) { d.Repo, d.PRNumber, d.EventName = "a/b", i64p(8), "pull_request" })

	latest := func(pr int64) string {
		row, err := s.LatestPRDelivery(SourceAtomGit, "a/b", pr)
		wantNoError(t, "latest_pr_delivery", err)
		if row == nil {
			return ""
		}
		return row.DeliveryID
	}
	wantEqual(t, "最近一次 pull_request 投递（不看终态）", latest(7), "b")
	wantEqual(t, "没记过的 PR", latest(9), "")
	// 晚到的旧事件（stale_event）头 SHA 过时：不能当 /rebuild 的蓝本
	insertDelivery(t, s, "e", pr)
	wantNoError(t, "e", s.SetDelivery("e", map[string]any{"state": "ignored", "reason": "stale_event"}))
	wantEqual(t, "排除 stale_event", latest(7), "b")
	wantNoError(t, "e", s.SetDelivery("e", map[string]any{"state": "ignored", "reason": "something_else"})) // 别的原因忽略的仍算
	wantEqual(t, "别的原因忽略的仍算", latest(7), "e")
}

func mustRun2(t *testing.T, s *Store, runID string) *Run {
	t.Helper()
	row, err := s.GetRun(runID)
	if err != nil || row == nil {
		t.Fatalf("取 run %s: row=%v err=%v", runID, row, err)
	}
	return row
}

func runIDs(t *testing.T, list func() ([]*Run, error)) []string {
	t.Helper()
	rows, err := list()
	wantNoError(t, "列 run", err)
	out := make([]string, 0, len(rows))
	for _, r := range rows {
		out = append(out, r.RunID)
	}
	return out
}

func TestRunUpsertRefreshesStatusButKeepsWritebackProgress(t *testing.T) {
	s := openTestStore(t)
	kw := RunInsert{
		RunID: "r1", DeliveryID: "d1", Repo: "a/b", WorkflowPath: ".github/workflows/ci.yml", RunNumber: i64p(1),
		PRNumber: i64p(7), HeadSHA: strp("abc"), EventName: strp("pull_request"),
	}
	wantNoError(t, "upsert", s.UpsertRun(kw))
	wantNoError(t, "set_run", s.SetRun("r1", map[string]any{"status": "in_progress", "phase": "running", "writeback": "pending", "detail": "updated"}))
	wantNoError(t, "同一投递重放：控制面回的是同一个 run", s.UpsertRun(kw))
	row := mustRun2(t, s, "r1")
	if row.Status != nil {
		t.Fatalf("status 应当被刷回 NULL（随后由 set_run 按控制面的回答回填）: %q", *row.Status)
	}
	wantEqual(t, "phase（回写进度不丢）", row.Phase, "running")
	wantEqual(t, "detail", deref(row.Detail), "updated")
	wantEqual(t, "writeback", row.Writeback, "pending")
	// 其它列重放时不动
	wantEqual(t, "head_sha", deref(row.HeadSHA), "abc")
	wantEqual(t, "delivery_id", row.DeliveryID, "d1")
	// 首次见到：phase 空、writeback pending
	wantNoError(t, "upsert r2", s.UpsertRun(RunInsert{RunID: "r2", DeliveryID: "d1", Repo: "a/b", WorkflowPath: "w"}))
	row = mustRun2(t, s, "r2")
	wantEqual(t, "新 run 的 phase", row.Phase, "")
	wantEqual(t, "新 run 的 writeback", row.Writeback, "pending")
	wantNilPtr(t, "新 run 的 pr_number", row.PRNumber)
	wantNilPtr(t, "新 run 的 run_number", row.RunNumber)
	wantNilPtr(t, "新 run 的 status", row.Status)
	// set_run 的白名单
	wantError(t, "set_run 改 run_id", "ValueError", s.SetRun("r2", map[string]any{"run_id": "hack"}))
	wantError(t, "set_run 空更新", "ValueError", s.SetRun("r2", map[string]any{}))
	// 列表 / sync 接口给出去的形状
	raw := string(jsonBytes(t, row))
	for _, key := range []string{`"run_id":"r2"`, `"phase":""`, `"writeback":"pending"`, `"pr_number":null`, `"run_number":null`} {
		wantContains(t, "run 的 JSON", raw, key)
	}
}

func TestOpenRunsForPRAndRunsForDelivery(t *testing.T) {
	s := openTestStore(t)
	kw := RunInsert{DeliveryID: "d1", Repo: "a/b", WorkflowPath: "w", RunNumber: i64p(1), EventName: strp("push")}
	up := func(id, sha string, pr int64) {
		r := kw
		r.RunID, r.HeadSHA, r.PRNumber = id, strp(sha), i64p(pr)
		wantNoError(t, "upsert "+id, s.UpsertRun(r))
	}
	up("r1", "aaa", 7)
	up("r2", "bbb", 7)
	up("r3", "ccc", 8)
	wantNoError(t, "r2 回写完", s.SetRun("r2", map[string]any{"writeback": "done"}))
	wantEqual(t, "PR 7 上除 r1 外还没收口的", runIDs(t, func() ([]*Run, error) { return s.OpenRunsForPR(SourceAtomGit, "a/b", 7, "r1") }), []string{})
	wantEqual(t, "PR 8", runIDs(t, func() ([]*Run, error) { return s.OpenRunsForPR(SourceAtomGit, "a/b", 8, "zzz") }), []string{"r3"})
	wantEqual(t, "投递 d1 建出的 run（按建立顺序）", runIDs(t, func() ([]*Run, error) { return s.RunsForDelivery("d1") }), []string{"r1", "r2", "r3"})
	wantEqual(t, "待回写", runIDs(t, func() ([]*Run, error) { return s.PendingRuns(100) }), []string{"r1", "r3"})
	wantEqual(t, "列表（新到旧）", runIDs(t, func() ([]*Run, error) { return s.ListRuns(10) }), []string{"r3", "r2", "r1"})
	wantEqual(t, "没有 run 的投递", runIDs(t, func() ([]*Run, error) { return s.RunsForDelivery("nope") }), []string{})
	// 取消（结论 cancelled）但还没回写收口的 run 仍在待回写表里：等回写循环把它收口
	wantNoError(t, "r1 取消", s.SetRun("r1", map[string]any{"status": "completed", "conclusion": "cancelled"}))
	wantEqual(t, "取消后仍待回写", runIDs(t, func() ([]*Run, error) { return s.PendingRuns(100) }), []string{"r1", "r3"})
}

func TestPRHeads(t *testing.T) {
	s := openTestStore(t)
	sha, err := s.PRHead(SourceAtomGit, "a/b", 1)
	wantNoError(t, "没记过", err)
	if sha != nil {
		t.Fatalf("没记过应当是 nil: %q", *sha)
	}
	wantNoError(t, "第一次", s.SetPRHead(SourceAtomGit, "a/b", 1, "aaa", ""))
	wantNoError(t, "覆盖", s.SetPRHead(SourceAtomGit, "a/b", 1, "bbb", ""))
	sha, err = s.PRHead(SourceAtomGit, "a/b", 1)
	wantNoError(t, "取", err)
	wantEqual(t, "最近一次", deref(sha), "bbb")
	// event_at：空串记 NULL；随覆盖一起换
	_, at, ok, err := s.PRHeadRow(SourceAtomGit, "a/b", 1)
	wantNoError(t, "取行", err)
	wantBool(t, "记过", ok, true)
	wantNilPtr(t, "没给时间的 event_at", at)
	wantNoError(t, "带时间", s.SetPRHead(SourceAtomGit, "a/b", 1, "ccc", "2026-12-03T10:40:00+08:00"))
	head, at, ok, err := s.PRHeadRow(SourceAtomGit, "a/b", 1)
	wantNoError(t, "取行", err)
	wantBool(t, "记过", ok, true)
	wantEqual(t, "head_sha", head, "ccc")
	wantEqual(t, "event_at", deref(at), "2026-12-03T10:40:00+08:00")
	// 不同 PR、不同仓库互不影响
	wantNoError(t, "a/b#2", s.SetPRHead(SourceAtomGit, "a/b", 2, "x", ""))
	wantNoError(t, "c/d#1", s.SetPRHead(SourceAtomGit, "c/d", 1, "y", ""))
	cases := []struct {
		repo string
		pr   int64
		want string
	}{
		{"a/b", 1, "ccc"}, {"a/b", 2, "x"}, {"c/d", 1, "y"},
	}
	for _, c := range cases {
		sha, err := s.PRHead(SourceAtomGit, c.repo, c.pr)
		wantNoError(t, "取 "+c.repo, err)
		wantEqual(t, c.repo+"#"+pyStr(c.pr), deref(sha), c.want)
	}
	_, _, ok, err = s.PRHeadRow(SourceAtomGit, "a/b", 9)
	wantNoError(t, "取没记过的行", err)
	wantBool(t, "没记过", ok, false)
}

func TestReopeningTheSameFileKeepsTheData(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "nested", "engine.db")
	s, err := OpenStore(path)
	if err != nil {
		t.Fatalf("新建（连父目录一起建）: %v", err)
	}
	insertDelivery(t, s, "d1", nil)
	wantNoError(t, "关", s.Close())
	s, err = OpenStore(path)
	if err != nil {
		t.Fatalf("重开: %v", err)
	}
	row, err := s.GetDelivery("d1")
	wantNoError(t, "重开后取", err)
	if row == nil {
		t.Fatal("重开后数据没了")
	}
	wantNoError(t, "再关", s.Close())
	// 两个句柄同时开同一个文件：WAL，读写不互斥（接入层与排查工具可以同时开着）
	a, err := OpenStore(path)
	if err != nil {
		t.Fatalf("A 打开: %v", err)
	}
	defer a.Close()
	b, err := OpenStore(path)
	if err != nil {
		t.Fatalf("B 打开: %v", err)
	}
	defer b.Close()
	insertDelivery(t, b, "d2", nil)
	if row, err := a.GetDelivery("d2"); err != nil || row == nil {
		t.Fatalf("A 应当看得到 B 写的: row=%v err=%v", row, err)
	}
	// 建不了目录就报错（不是 panic）
	if _, err := OpenStore(filepath.Join(path, "inside", "x.db")); err == nil {
		t.Fatal("库文件当目录应当报错")
	}
}

func TestConcurrentAccessIsSerialized(t *testing.T) {
	// 一把互斥锁 + 单连接——并发调用不能死锁、不能串数据
	s := openTestStore(t)
	var wg sync.WaitGroup
	errs := make(chan error, 4*32)
	for i := 0; i < 32; i++ {
		wg.Add(3)
		go func(i int) {
			defer wg.Done()
			did := fmt.Sprintf("d-%02d", i)
			if _, err := s.InsertDelivery(DeliveryInsert{DeliveryID: did, Source: "atomgit", EventHeader: "Push Hook", Payload: "{}"}); err != nil {
				errs <- err
				return
			}
			if err := s.SetDelivery(did, map[string]any{"state": "submitted", "repo": "a/b", "pr_number": i64p(int64(i))}); err != nil {
				errs <- err
			}
		}(i)
		go func() {
			defer wg.Done()
			if _, err := s.ListDeliveries(100); err != nil {
				errs <- err
			}
		}()
		go func(i int) {
			defer wg.Done()
			if err := s.SetPRHead(SourceAtomGit, "a/b", int64(i), "sha", ""); err != nil {
				errs <- err
			}
			if _, err := s.PRHead(SourceAtomGit, "a/b", int64(i)); err != nil {
				errs <- err
			}
		}(i)
	}
	wg.Wait()
	close(errs)
	for err := range errs {
		t.Fatalf("并发读写出错: %v", err)
	}
	items, err := s.ListDeliveries(100)
	wantNoError(t, "最终列表", err)
	wantEqual(t, "条数", len(items), 32)
	for _, item := range items {
		wantEqual(t, item.DeliveryID+" 的 state", item.State, "submitted")
	}
}
