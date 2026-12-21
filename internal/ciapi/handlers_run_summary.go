package ciapi

import (
	"context"
	"time"

	"github.com/jackc/pgx/v5"

	"github.com/OpenHarmonyPCDeveloper/ohpcd-ci/internal/control/runs"
	"github.com/OpenHarmonyPCDeveloper/ohpcd-kernel/control/api"
)

// public_run_summary：GET /v1/public/runs/summary——对外展示的仓库的构建汇总，三个时间窗口各一组数字
// （runs.PublicRunSummary）。匿名：不要登录；不带任何仓库名。
func (h *handlers) publicRunSummary(ctx context.Context, req *api.Request) (any, error) {
	now := time.Now()
	var summary runs.RunSummary
	err := h.Tx(ctx, func(tx pgx.Tx) error {
		var err error
		summary, err = runs.PublicRunSummary(ctx, tx, now)
		return err
	})
	if err != nil {
		return nil, err
	}
	return summary.Dict(now), nil
}
