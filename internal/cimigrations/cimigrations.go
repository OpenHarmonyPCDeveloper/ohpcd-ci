// Package cimigrations 放 CI 功能包的迁移文件（内嵌）和它的版本号范围。
//
// CI 的迁移用 1001–1999 这一段版本号，第一份是基线文件 1001_baseline.sql，之后的迁移从 1002 起编号。
// 文件名、清单与范围的要求见内核仓库 ohpcd-kernel/control/migrate.go 文件头的说明；新增或改动迁移文件之后重新生成清单：
//
//	go test ./internal/cimigrations/ -run TestMigrationsMatchManifest -update
package cimigrations

import (
	"embed"

	"github.com/OpenHarmonyPCDeveloper/ohpcd-kernel/control"
)

//go:embed migrations/*.sql migrations/manifest.sha256
var files embed.FS

// Set：CI 功能包的迁移，装配时交给 control.Migrate。CI 没有自己登记的任务状态。
func Set() control.MigrationSet {
	return control.MigrationSet{Owner: "ci", Dir: "migrations", Files: files, Min: 1001, Max: 1999}
}
