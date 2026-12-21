package cimigrations_test

import (
	"testing"

	"github.com/OpenHarmonyPCDeveloper/ohpcd-ci/internal/cimigrations"
	"github.com/OpenHarmonyPCDeveloper/ohpcd-kernel/pgtest"
)

func TestMigrationsMatchManifest(t *testing.T) {
	pgtest.CheckMigrationManifest(t, cimigrations.Set(), "migrations/manifest.sha256")
}

// CI 的迁移以基线文件开头，版本号在 1001–1999 之内；CI 没有登记任务状态。
func TestSet(t *testing.T) {
	set := cimigrations.Set()
	if set.Owner != "ci" || set.Min != 1001 || set.Max != 1999 || len(set.Statuses) != 0 {
		t.Fatalf("CI 的迁移登记不对：%+v", set)
	}
	migs, err := set.List()
	if err != nil {
		t.Fatal(err)
	}
	if len(migs) == 0 || migs[0].Filename != "1001_baseline.sql" {
		t.Fatalf("CI 的迁移应当以 1001_baseline.sql 开头，实际是 %v", migs)
	}
}
