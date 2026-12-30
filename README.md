# ohpcd-ci

OHPCD 服务端的持续集成功能包与接入层，建立在内核 `ohpcd-kernel` 之上。它不单独发布：发行入口 `ohpcd` 把它和内核装配成一个程序 `ohpcd-scheduler`。

## 目录

| 路径 | 内容 |
|---|---|
| `ci.go` | 功能包的登记入口：把本仓库的迁移、路由、周期工作登记到内核的装配上 |
| `internal/control/runs` | 任务线：一次运行的编排 |
| `internal/control/dispatch` | 控制面回调接入层的客户端：手动触发工作流（列出工作流、触发、重新触发）、按任务取源码包 |
| `internal/control/environments` | 作业引用的环境与它的保护规则 |
| `internal/control/sourcedirect` | 源码直连：按提交取源码包 |
| `internal/control/cifeature` | 功能包内部的装配 |
| `internal/cimigrations` | 本仓库的数据库迁移（1001 号起） |
| `internal/ciapi` | 本仓库的 HTTP 接口处理 |
| `internal/ingress` | 接入层：接收代码托管平台的推送事件，翻译成任务，回写结果 |
| `internal/depcheck` | 依赖检查（测试） |
| `scripts/` | 核对用的脚本和提交前扫描脚本：两个核对定时触发的真实链路（在测试机上运行），两个只读查看平台接口和账本里投递的形状，一个提交前扫描脚本；见「构建与测试」和「推送之前」 |
| `docs/` | 说明文档，见下 |

`internal/` 下的包只能在本仓库里引用。

## 文档

- [docs/ingress.md](docs/ingress.md)：接入层——事件翻译、端点与可靠性约定
- [docs/source-direct.md](docs/source-direct.md)：源码直连的服务端接口说明
- [docs/writeback.md](docs/writeback.md)：合并请求评论按提交合并
- 任务线、派发、环境这三个模块的职责见内核仓库的 `docs/architecture.md`

## 构建与测试

本仓库依赖同级的兄弟仓库 `ohpcd-kernel`，`go.mod` 里写的版本是 `v0.1.0`。本机开发时用工作区文件让构建使用同级的 `ohpcd-kernel` 目录，与 `go.mod` 里写的版本无关，这样可以用到本地还没有打标签的改动。四个仓库放在同一个上级目录下，在发行仓库里运行一次：

    bash ../ohpcd/scripts/go_work.sh

然后在本仓库里：

    go build ./...
    go test ./...

连真数据库的测试与内核相同：设 `OHPCD_CONTROL_TEST_DB_URL`，库名要以 `_test` 结尾；不设时跳过。

依赖检查的测试要读内核仓库的 `docs/kernel-code-interface.md`，默认到同级的 `ohpcd-kernel` 目录里找，也可以用环境变量 `OHPCD_KERNEL_INTERFACE_DOC` 指出它的位置。改了迁移文件之后重新生成清单：`go test ./internal/cimigrations -run TestMigrationsMatchManifest -update`。

`scripts/` 下核对定时触发的两个脚本不在本机构建和测试的范围里，它们在测试机上运行，用 `python3 -I` 启动，核对定时触发的真实链路：`verify_schedule_testbox.py` 核对一次定时触发的投递、运行和作业日志；`verify_schedule_timezone_testbox.py` 核对到点时刻是不是按工作流里写的时区判断。两个脚本都只放一个临时的工作流文件，跑完删掉；用法写在各自文件的开头。机器专用的取值（控制面地址、账本库与测试仓的位置、工位的主机名等）由带 `OHPCD_VERIFY_` 前缀的环境变量给出，不随仓库发布。另有两个只读的脚本，用来核对平台接口的应答和账本里投递的形状：`inspect_ledger_payloads.py` 先给接入层的账本库做一份副本，只在副本上查看，不输出载荷的原文；`probe_forge_fields.py` 调平台的两个接口，只输出键名和几个候选键的取值。用法写在各自文件的开头。`scripts/` 下还有一个提交前扫描脚本 `scan_before_commit.py`，推送之前在本机运行，见「推送之前」。

## 推送之前

先运行扫描脚本。它查凭据、内网地址和个人路径，只报位置，不报内容：

    python3 -I -X utf8 scripts/scan_before_commit.py

有命中（退出码不是 0）就不要推送，先改掉命中的那一处。

默认扫描全部被跟踪的文件。要只扫一部分，把目录或文件作为参数传入（接在 -- 之后也可以），这时只扫其中被跟踪的文件；不在 git 仓库里时，必须把要扫的目录或文件作为参数传入。给定的路径下没有被跟踪的文件时，脚本会提示并退出，不显示「命中 0 处」。

这份脚本与发行入口仓库（ohpcd）里的正本逐字相同。要调整扫描规则，改正本，不要改这一份。

## 许可证

代码按 MIT 许可证使用，见 [LICENSE](LICENSE)；文档（`docs/` 与本文件）按 CC BY 4.0 使用。版权与第三方组件见 [NOTICE](NOTICE)。
