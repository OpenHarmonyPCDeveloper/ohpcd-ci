# 内核的代码接口（测试夹具）

这不是内核仓库里真正的清单，只是 depcheck 的测试用的假清单。真正的清单在内核仓库的 `docs/kernel-code-interface.md`，版式还没有定；depcheck 只按文本从清单里取出内核包的导入路径，不依赖版式，所以这里故意混用几种写法。

| 包 | 说明 |
|---|---|
| `github.com/OpenHarmonyPCDeveloper/ohpcd-kernel/kernel/allowed` | 用反引号括起来的写法 |
| github.com/OpenHarmonyPCDeveloper/ohpcd-kernel/kernel/second，后面紧跟着标点 | 不用反引号的写法 |
| github.com/OpenHarmonyPCDeveloper/ohpcd-kernel/kernel/allowed | 同一个包重复出现，算一个 |
| github.com/OpenHarmonyPCDeveloper/ohpcd-kernel/kernel/third. | 句末的句点不属于导入路径 |

下面这些写法都不该被当成内核包：

- 模块名 github.com/OpenHarmonyPCDeveloper/ohpcd-kernel 本身，以及多写了斜杠的 github.com/OpenHarmonyPCDeveloper/ohpcd-kernel/；
- 网址 https://github.com/OpenHarmonyPCDeveloper/ohpcd-kernel/kernel/second ；
- 名字相近的别的模块 github.com/OpenHarmonyPCDeveloper/ohpcd-kernel-extra/kernel/task。

所以从这份清单里取出的内核包一共三个：`kernel/allowed`、`kernel/second`、`kernel/third`。
