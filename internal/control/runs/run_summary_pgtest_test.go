package runs

import (
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"

	"github.com/OpenHarmonyPCDeveloper/ohpcd-kernel/control/apitest"
	"github.com/OpenHarmonyPCDeveloper/ohpcd-kernel/py"
)

// 公开的构建汇总（PublicRunSummary）：
//   - 只算对外展示的仓库：没有开对外展示的、平台上是私有的、停用的、接入到期的，都不算；
//   - 三个窗口按建立时间切，窗口里的数是「在这个窗口里建立的构建」此刻的状态或结论；
//   - 进行中（排队中、并且有作业在工位上执行）与其余排队中的分开数；各种结论各归各位。

func TestPublicRunSummary_ListedRepositoriesOnly(t *testing.T) {
	d := newRunDB(t)
	listed := "ohpcd/listed"
	inRepo := func(name string) createOpts {
		return createOpts{repo: py.NewOD("provider", "atomgit", "full_name", name)}
	}
	setRun := func(run *py.OD, age string, sets ...string) {
		t.Helper()
		parts := append([]string{"created_at = now() - '" + age + "'::interval"}, sets...)
		d.shared.ExecSQL("UPDATE runs SET "+strings.Join(parts, ", ")+" WHERE run_id = $1", runIDOf(t, run))
	}

	// 进行中的那一个先建：库里只有它的任务，工位认领的一定是它（认领并开始之后，构建还是排队中，作业的任务在执行）
	busy := d.newRun(pushEvent("s-busy"), helloWF, nil, inRepo(listed))
	d.claimStart(d.seedDefaultWorker())
	setRun(busy, "1 hour")
	for _, s := range []struct{ delivery, age, status, conclusion string }{
		{"s-ok-1h", "1 hour", "completed", "success"},
		{"s-cancel-1h", "1 hour", "completed", "cancelled"},
		{"s-queued-1h", "1 hour", "", ""},
		{"s-action-2h", "2 hours", "action_required", ""},
		{"s-fail-3d", "3 days", "completed", "failure"},
		{"s-ok-10d", "10 days", "completed", "success"},
		{"s-timeout-30d", "30 days", "completed", "timed_out"},
		{"s-skipped-40d", "40 days", "completed", "skipped"},
		{"s-startup-50d", "50 days", "completed", "startup_failure"},
	} {
		run := d.newRun(pushEvent(s.delivery), helloWF, nil, inRepo(listed))
		var sets []string
		if s.status != "" {
			sets = append(sets, "status = '"+s.status+"'")
		}
		if s.conclusion != "" {
			sets = append(sets, "conclusion = '"+s.conclusion+"'")
		}
		setRun(run, s.age, sets...)
	}
	d.shared.ExecSQL("UPDATE repositories SET public_listing = true, platform_public = true WHERE full_name = $1", listed)

	// 不对外展示的四种仓库，各建一次成功的构建：都不算进来
	for i, r := range []struct{ name, setting string }{
		{"ohpcd/unlisted", "public_listing = false"},
		{"ohpcd/platform-private", "public_listing = true, platform_public = false"},
		{"ohpcd/suspended", "public_listing = true, platform_public = true, status = 'suspended'"},
		{"ohpcd/expired", "public_listing = true, platform_public = true, expires_at = now() - interval '1 minute'"},
	} {
		run := d.newRun(pushEvent("x-"+strconv.Itoa(i)), helloWF, nil, inRepo(r.name))
		d.shared.ExecSQL("UPDATE repositories SET "+r.setting+
			" WHERE repo_id = (SELECT repo_id FROM runs WHERE run_id = $1)", runIDOf(t, run))
		setRun(run, "1 hour", "status = 'completed'", "conclusion = 'success'")
	}
	if d.count("runs") != 14 {
		t.Fatalf("库里应当有 14 次构建，得到 %d", d.count("runs"))
	}

	var got RunSummary
	d.tx(func(tx pgx.Tx) {
		var err error
		got, err = PublicRunSummary(d.ctx, tx, time.Now())
		d.must(err)
	})
	want := RunSummary{
		All: RunCounts{Runs: 10, Completed: 7, Success: 2, Failure: 1, Cancelled: 1, TimedOut: 1, StartupFailure: 1, Skipped: 1,
			InProgress: 1, Queued: 1, ActionRequired: 1},
		D7:  RunCounts{Runs: 6, Completed: 3, Success: 1, Failure: 1, Cancelled: 1, InProgress: 1, Queued: 1, ActionRequired: 1},
		H24: RunCounts{Runs: 5, Completed: 2, Success: 1, Cancelled: 1, InProgress: 1, Queued: 1, ActionRequired: 1},
	}
	if got != want {
		t.Fatalf("汇总与预期不同：\n得到 %+v\n预期 %+v", got, want)
	}

	// 对外的表示：生成时间按 UTC；三个窗口各一组，键的次序固定；成功率是 success 除以 completed、保留四位小数
	data := got.Dict(time.Date(2026, 12, 21, 8, 0, 0, 0, time.UTC))
	if text := py.Str(jsonDig(t, data, "generated_at")); text != "2026-12-21T08:00:00Z" {
		t.Fatalf("generated_at 应为 2026-12-21T08:00:00Z，得到 %s", text)
	}
	windows := apitest.OD(t, apitest.Val(data, "windows"), "windows")
	apitest.Want(t, "不限时间那组数字", apitest.Val(windows, "all"), py.NewOD(
		"runs", int64(10), "completed", int64(7), "success", int64(2), "failure", int64(1),
		"cancelled", int64(1), "timed_out", int64(1), "startup_failure", int64(1), "skipped", int64(1),
		"in_progress", int64(1), "queued", int64(1), "action_required", int64(1), "success_rate", rateOf(0.2857)))
	apitest.Want(t, "最近 7 天那组的成功率", apitest.Val(apitest.OD(t, apitest.Val(windows, "7d"), "7d"), "success_rate"), rateOf(0.3333))
	apitest.Want(t, "最近 24 小时那组的成功率", apitest.Val(apitest.OD(t, apitest.Val(windows, "24h"), "24h"), "success_rate"), rateOf(0.5))
	encoded, err := py.Dumps(data)
	if err != nil {
		t.Fatal(err)
	}
	if !strings.HasPrefix(encoded, `{"generated_at":"2026-12-21T08:00:00Z","windows":{"24h":{"runs":5,`) {
		t.Fatalf("汇总写出来的次序不对：%s", encoded)
	}
}

func rateOf(v float64) *float64 { return &v }

// 库里没有对外展示的仓库的构建：各个数都是 0，成功率是空。
func TestPublicRunSummary_NothingToShow(t *testing.T) {
	d := newRunDB(t)
	d.newRun(pushEvent("s-none"), helloWF, nil, createOpts{})
	var got RunSummary
	d.tx(func(tx pgx.Tx) {
		var err error
		got, err = PublicRunSummary(d.ctx, tx, time.Now())
		d.must(err)
	})
	if got != (RunSummary{}) {
		t.Fatalf("没有对外展示的构建时各个数都应是 0，得到 %+v", got)
	}
	for name, rate := range map[string]*float64{
		"24h": got.H24.SuccessRate(), "7d": got.D7.SuccessRate(), "all": got.All.SuccessRate(),
	} {
		if rate != nil {
			t.Errorf("%s 窗口的成功率应是空，得到 %v", name, *rate)
		}
	}
	if v, ok := got.All.Dict().Get("success_rate"); !ok || v != (*float64)(nil) {
		t.Errorf("对外的表示里 success_rate 应是空，得到 %v", v)
	}
}
