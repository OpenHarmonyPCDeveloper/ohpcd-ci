package runs

// SettleSafe（CI 登记的同步处理，任务终结之后内核在同一个事务里调用；登记见 ci.Register）：任务不属于任何 run（查不到）
// 就什么都不做，也不影响外层事务；任务号写不对同样什么都不做（只记日志）。

import (
	"testing"

	"github.com/jackc/pgx/v5"

	"github.com/OpenHarmonyPCDeveloper/ohpcd-kernel/pgtest"
)

func TestSettleSafe_IgnoresTasksWithoutRun(t *testing.T) {
	d := newRunDB(t)
	d.tx(func(tx pgx.Tx) {
		// CI 的表在库里（夹具补过 CI 的迁移）——不然下面两步连表都没查到，这条用例就什么都没证明
		var reg *string
		d.must(tx.QueryRow(d.ctx, "SELECT to_regclass('run_jobs')::text").Scan(&reg))
		if reg == nil {
			t.Fatal("测试库里没有 run_jobs：夹具没有装 CI 的迁移")
		}
		if err := d.svc.SettleSafe(d.ctx, tx, pgtest.NewID(t), nil); err != nil {
			t.Errorf("不属于 run 的任务：%v", err)
		}
		if err := d.svc.SettleSafe(d.ctx, tx, "not-a-uuid", nil); err != nil {
			t.Errorf("任务号写不对：%v", err)
		}
		// 保存点之后外层事务照常可用
		var one int
		d.must(tx.QueryRow(d.ctx, "SELECT 1").Scan(&one))
	})
}
