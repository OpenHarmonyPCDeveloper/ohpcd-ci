package tree

// 测试文件：它里面的导入不会被收集，所以下面这些本来违规的导入都不报。

import (
	_ "example.com/other/db/pgtest"
	_ "example.com/other/internal/hidden"

	_ "github.com/OpenHarmonyPCDeveloper/ohpcd-kernel/kernel/not-listed"
)
