package ingress

// 调度时延（接入层这一半）：事件到了之后多久出结果。
//   - 新的投递落了账本（webhook 收到 / 重新排队 / 对账补建），投递处理循环立刻被叫醒，不等兜底间隔；
//   - 叫醒不叠加：循环正忙着时连着来几回，只多跑一轮；没有新投递时不会空转；
//   - 一批投递取满了（50 条）紧接着再取一批；
//   - 结果回写按自己的间隔转（WRITEBACK_INTERVAL_SECONDS，缺省 1 秒）：构建结束后评论在下一轮更新。

import (
	"bytes"
	"context"
	"fmt"
	"net/http"
	"net/http/httptest"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

// waitLeavesState：等一条投递离开 state（最多 limit）。超了就报错。
func waitLeavesState(t *testing.T, h *harness, did, state string, limit time.Duration) *Delivery {
	t.Helper()
	deadline := time.Now().Add(limit)
	for {
		row := mustDelivery(t, h, did)
		if row.State != state {
			return row
		}
		if time.Now().After(deadline) {
			t.Fatalf("投递 %s 在 %s 内没有离开 %s", did, limit, state)
		}
		time.Sleep(10 * time.Millisecond)
	}
}

func drainWake(wake <-chan struct{}) {
	for {
		select {
		case <-wake:
		default:
			return
		}
	}
}

func TestWebhookDeliveryIsProcessedAsSoonAsItArrives(t *testing.T) {
	h := newHarness(t, nil)
	h.cfg.PollIntervalSeconds = 30 // 兜底间隔拉到 30 秒：这么短的时间里处理了的，只可能是被叫醒的
	rt := localRuntime(t, h)
	ctx, cancel := context.WithCancel(context.Background())
	t.Cleanup(func() { cancel(); rt.Stop() })
	rt.tasks.Add(1)
	go rt.loopWoken(ctx, "投递处理", h.cfg.PollIntervalSeconds, h.engine.wake, h.engine.ProcessDue)

	body, err := marshalBody(fixture(t, "push"))
	wantNoError(t, "序列化载荷", err)
	const did = "wake-webhook-1"
	req := httptest.NewRequest(http.MethodPost, "/webhook/atomgit", bytes.NewReader(body))
	req.Header.Set("X-GitCode-Event", eventHeaderFor("push"))
	req.Header.Set("X-GitCode-Delivery", did)
	req.Header.Set(SignatureHeader, Signature(testSecret, body))
	rec := httptest.NewRecorder()
	started := time.Now()
	rt.handler.ServeHTTP(rec, req)
	wantEqual(t, "HTTP 状态", rec.Code, http.StatusOK)

	row := waitLeavesState(t, h, did, "received", 5*time.Second)
	wantEqual(t, "收到之后的状态", row.State, "submitted")
	wantEqual(t, "从收到 webhook 到建出 run（不到 5 秒）", time.Since(started) < 5*time.Second, true)
}

func TestLoopWithoutAWakeWaitsForTheInterval(t *testing.T) {
	// 别的途径落账本的投递（没有人叫）：照旧等兜底间隔
	h := newHarness(t, nil)
	h.cfg.PollIntervalSeconds = 0.5
	rt := localRuntime(t, h)
	ctx, cancel := context.WithCancel(context.Background())
	t.Cleanup(func() { cancel(); rt.Stop() })
	// 循环一起来先跑一轮。先放一条让它处理，等这一轮跑完再放要检查的那条——
	// 不然赶上这一轮还没开始（机器忙的时候协程起得慢），要检查的那条就被这一轮顺手处理了。
	feedFixture(t, h, "push", "warm-0")
	rt.tasks.Add(1)
	go rt.loopWoken(ctx, "投递处理", h.cfg.PollIntervalSeconds, h.engine.wake, h.engine.ProcessDue)
	waitLeavesState(t, h, "warm-0", "received", 5*time.Second)
	drainWake(h.engine.wake)

	feedFixture(t, h, "push", "quiet-1")
	time.Sleep(60 * time.Millisecond) // 远小于兜底间隔：还没轮到
	wantState(t, h, "quiet-1", "received")
	row := waitLeavesState(t, h, "quiet-1", "received", 5*time.Second)
	wantEqual(t, "兜底那一轮处理之后的状态", row.State, "submitted")
}

func TestReplayAndReconcileNudgeTheProcessingLoop(t *testing.T) {
	h := newHarness(t, nil)
	feedFixture(t, h, "push", "nudge-1")
	tick(t, h)
	wantState(t, h, "nudge-1", "submitted")
	drainWake(h.engine.wake)

	done, err := h.engine.Replay("nudge-1")
	wantNoError(t, "重新排队", err)
	wantEqual(t, "重新排队", done, true)
	wantEqual(t, "重新排队之后叫醒信号", len(h.engine.wake), 1)
	drainWake(h.engine.wake)

	inserted, err := h.engine.insertReconciled(SourceAtomGit, reconcileKindPull, testRepo, "7", pushHead,
		reconcileHeaderPullAtomGit, newOD("object_attributes", newOD("iid", int64(7))), "")
	wantNoError(t, "对账补建", err)
	wantEqual(t, "补建了一条", inserted, true)
	wantEqual(t, "补建之后叫醒信号", len(h.engine.wake), 1)

	// 没有新东西可处理时不叫：之前补过的那一条不重复落
	drainWake(h.engine.wake)
	again, err := h.engine.insertReconciled(SourceAtomGit, reconcileKindPull, testRepo, "7", pushHead,
		reconcileHeaderPullAtomGit, newOD("object_attributes", newOD("iid", int64(7))), "")
	wantNoError(t, "对账补建（第二次）", err)
	wantEqual(t, "之前补过的不重复落", again, false)
	wantEqual(t, "没有新的可处理就不叫", len(h.engine.wake), 0)
}

func TestWakesDoNotPileUpOrSpin(t *testing.T) {
	h := newHarness(t, nil)
	rt := &Runtime{cfg: h.cfg, log: testLogger(t)}
	var rounds atomic.Int64
	// 叫醒之后跑的那一轮（第二轮）一直忙到放行为止：这段时间里循环正忙着，后面连着来的叫醒只能留着。
	// 不靠「测试线程连发叫醒比循环醒来更快」这种时间条件：机器忙或者带着竞态检测时它不成立
	// （循环一回一回地把叫醒都接到），那条断言就会时过时不过。
	release := make(chan struct{})
	var releaseOnce sync.Once
	free := func() { releaseOnce.Do(func() { close(release) }) }
	entered := make(chan struct{}, 16) // 每一轮开始时放一个信号
	ctx, cancel := context.WithCancel(context.Background())
	t.Cleanup(func() { free(); cancel(); rt.tasks.Wait() }) // 只有循环，没有要关的适配器 / 小库：等循环退出即可
	rt.tasks.Add(1)
	go rt.loopWoken(ctx, "测试循环", 3600, h.engine.wake, func(context.Context) int {
		n := rounds.Add(1)
		entered <- struct{}{}
		if n == 2 {
			<-release
		}
		return 0
	})
	deadline := time.Now().Add(3 * time.Second)
	for rounds.Load() < 1 && time.Now().Before(deadline) {
		time.Sleep(5 * time.Millisecond)
	}
	wantEqual(t, "起来先跑一轮", rounds.Load(), int64(1))
	<-entered
	time.Sleep(50 * time.Millisecond)
	wantEqual(t, "没有人叫就不空转", rounds.Load(), int64(1))

	// 循环闲着时来的一回叫醒立刻跑一轮；这一轮忙着
	h.engine.nudge()
	select {
	case <-entered:
	case <-time.After(5 * time.Second):
		t.Fatalf("叫醒之后没有立刻跑一轮")
	}
	// 循环正忙着时连着叫 5 回：只留下一个，期间不会再插进去跑一轮
	for i := 0; i < 5; i++ {
		h.engine.nudge()
	}
	wantEqual(t, "循环正忙着时叫醒只留下一个", len(h.engine.wake), 1)
	wantEqual(t, "循环正忙着时不插进去跑", rounds.Load(), int64(2))
	// 手头这一轮跑完，看到留下的那一回叫醒，再跑一轮；之后就继续等
	free()
	select {
	case <-entered:
	case <-time.After(5 * time.Second):
		t.Fatalf("留下的那一回叫醒没有再跑一轮")
	}
	wantEqual(t, "连着叫 5 回只多跑一轮", rounds.Load(), int64(3))
	time.Sleep(300 * time.Millisecond)
	wantEqual(t, "叫醒用完之后继续等", rounds.Load(), int64(3))
}

func TestProcessDueDrainsMoreThanOneBatch(t *testing.T) {
	h := newHarness(t, nil)
	const n = deliveryBatch + 5
	for i := 0; i < n; i++ {
		feedFixture(t, h, "push", fmt.Sprintf("burst-%d", i))
	}
	wantEqual(t, "一次处理掉的条数", h.engine.ProcessDue(testCtx), n)
	for i := 0; i < n; i++ {
		did := fmt.Sprintf("burst-%d", i)
		if row := mustDelivery(t, h, did); row.State == "received" {
			t.Fatalf("投递 %s 还在 received", did)
		}
	}
}

func TestFinishedRunIsWrittenBackOnTheNextWritebackRound(t *testing.T) {
	h := newHarness(t, nil)
	wantEqual(t, "回写间隔的缺省值", h.cfg.WritebackIntervalSeconds, 1.0)
	rt := localRuntime(t, h)
	feedFixture(t, h, "merge_request_open", "wb-timing-1")
	tick(t, h)
	row := wantState(t, h, "wb-timing-1", "submitted")
	runs, err := h.store.RunsForDelivery(row.DeliveryID)
	wantNoError(t, "取这条投递的 run", err)
	if len(runs) != 1 {
		t.Fatalf("应当建出 1 个 run，实际 %d", len(runs))
	}
	runID := runs[0].RunID
	h.engine.WritebackDue(testCtx) // 第一条评论（排队中）
	before := len(commentEvents(t, h))

	ctx, cancel := context.WithCancel(context.Background())
	t.Cleanup(func() { cancel(); rt.Stop() })
	rt.tasks.Add(1)
	go rt.loop(ctx, "结果回写", h.cfg.WritebackIntervalSeconds, h.engine.WritebackDue)

	h.control.finish(runID, "success")
	started := time.Now()
	deadline := started.Add(5 * time.Second)
	for {
		if r := mustRun(t, h, runID); r.Writeback == "done" && r.Phase == PhaseFinal {
			break
		}
		if time.Now().After(deadline) {
			t.Fatalf("构建结束 5 秒后评论还没更新：writeback=%q phase=%q",
				mustRun(t, h, runID).Writeback, mustRun(t, h, runID).Phase)
		}
		time.Sleep(20 * time.Millisecond)
	}
	elapsed := time.Since(started)
	// 间隔 1 秒：最多等一轮多一点
	if elapsed > 2500*time.Millisecond {
		t.Fatalf("构建结束到评论更新用了 %s（回写间隔 1 秒，应在 2.5 秒内）", elapsed)
	}
	if got := len(commentEvents(t, h)); got <= before {
		t.Fatalf("构建结束后平台上的评论没有更新：之前 %d 条评论事件，之后 %d 条", before, got)
	}
}
