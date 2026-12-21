package tree

// 引用了不在清单里的内核包：要报（规则一）。sub/also_not_listed.go 引用的是同一个包。

import "github.com/OpenHarmonyPCDeveloper/ohpcd-kernel/kernel/not-listed"
