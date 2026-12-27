# 源码直连（Runner 协议次版本 1.2）：服务端接口说明

本文说明「源码直连」在服务端涉及的接口、配置项和规则，读者是不熟悉实现的使用者和维护者。工位程序一侧怎样取源码不在本文展开，对应的协议文档章节列在第 9 节。

阅读约定：

- 文中的文件路径：带着仓库名的（如 `ohpcd-kernel/control/`、`ohpcd/entry/`）在各自的仓库里，其余的相对于本仓库 `ohpcd-ci/` 目录。
- 文中的字段名、状态码、错误码、缺省值和路由都对照过代码或测试。没有核对到的事项集中列在第 8 节。
- 示例里用尖括号括起来的内容（如 `<管理员令牌>`）都是占位符，使用时换成实际的值。本文不给出任何令牌、密码或连接串的示例值。

## 参与的服务与接口一览

| 服务 | 代码位置 | 环境变量前缀 | 在源码直连里负责什么 |
|---|---|---|---|
| CI 接入层（下称「接入层」） | `internal/ingress/` | `OHPCD_WEBHOOK_` | 保管托管平台的令牌；向托管平台查仓库是公开还是私有；为 GitHub 私有仓库换限时下载地址 |
| 控制面 | `ohpcd-kernel/control/`（内核）、`internal/control/` 与 `internal/ciapi/`（本仓库） | `OHPCD_CONTROL_` | 决定一条任务要不要直连；在认领应答里告诉工位去哪里取；把换地址和取源码的情况记进审计 |

这几处接口与开关是本程序（`ohpcd-scheduler`）独有的。

| 接口 | 调用方 | 所在服务 | 本文的节 |
|---|---|---|---|
| `POST /v1/repos/source-direct` | 控制面 | 接入层 | 第 3 节 |
| `POST /v1/repos/source-ticket` | 控制面 | 接入层 | 第 3 节 |
| `POST /v1/worker-groups`、`PATCH /v1/worker-groups/{group_id}`（请求体里的 `source_direct`） | 管理员 | 控制面 | 第 2 节 |
| `POST /v1/runners/claim`（应答里的 `source`） | 工位 | 控制面 | 第 4 节 |
| `POST /v1/runners/tasks/{task_id}/source-ticket` | 工位 | 控制面 | 第 5 节 |
| `POST /v1/runners/tasks/{task_id}/result`（请求体里的 `source`） | 工位 | 控制面 | 第 6 节 |

出处：`internal/ingress/source_direct.go`、`internal/ingress/server.go`（路由表）、`ohpcd-kernel/control/api/routes.go`。

## 1. 这是什么、解决什么问题

**原来的做法。** 工位上的作业要用仓库源码时，一律由控制面向接入层要一个源码包（tar.gz），再经任务级接口 `GET /v1/runners/tasks/{task_id}/source/archive` 转发给工位。工位多了以后，每个作业的源码都要经控制面的出站带宽传一遍，带宽成了瓶颈。

**源码直连。** 控制面多了一个选择：条件都满足时，在认领应答里用一个可选的顶层对象 `source` 告诉工位「这条任务请直接向代码托管平台取源码」，并写明取法和地址。公开仓库的地址在认领时就给出。私有仓库的下载地址带着只对这一次下载有效的凭据，不在认领时给，由工位取的时候经任务级接口换一个限时下载地址（第 5 节）。

**取不到时怎么办。** 条件不满足时，认领应答里没有 `source` 这个键，工位照旧经控制面转发，应答与没有这个功能时相同。工位直连取不到时，按 `source.fallback` 退回控制面转发；控制面给出的 `fallback` 一律是 `relay`。所以转发这条路始终保留，直连只是在可用的时候替控制面省掉那一遍传输。

### 1.1 生效条件

下面九条同时成立，认领应答里才有 `source`。缺少任何一条，应答里都没有 `source`，工位调用第 5 节的换地址接口会得到 409 `source_mode_conflict`。

| 序号 | 条件 | 出处 |
|---|---|---|
| 1 | 任务是 CI 作业（任务类型为 `ci.actions`），任务描述里有 `job.source`，并且 `job.source.available` 为真 | `internal/ciapi/handlers_source_direct.go`（`sourceJobOf`）、`internal/control/runs/value.go` |
| 2 | 控制面的总开关开着（`OHPCD_CONTROL_SOURCE_DIRECT`，缺省开） | `ohpcd-kernel/control/config.go`、`internal/ciapi/handlers_source_direct.go`（`sourceDirectOn`） |
| 3 | 这台工位登记的协议版本不低于 1.2（登记时写 `1.2` 或 `1.3`） | `internal/control/sourcedirect/sourcedirect.go`（`WorkerProtocolMinor`）、`ohpcd-kernel/control/domain/protocol.go` |
| 4 | 任务由 `push`、`workflow_dispatch`、`schedule` 三种事件之一触发。事件名取自任务描述里的 `job.context.github.event_name`；其它事件（例如合并请求 `pull_request`）一律不直连 | `internal/control/sourcedirect/sourcedirect.go`（`DirectEvent`）、`internal/ciapi/handlers_source_direct.go`（`sourceJobOf`） |
| 5 | 这台工位所在的工位组打开了 `source_direct`。工位不在任何组里时按关处理 | `ohpcd-kernel/control/worker_groups/service.go`（`WorkerSourceDirect`）、`internal/ciapi/handlers_source_direct.go`（`sourceDecision`） |
| 6 | 按任务所属的租户和 `job.source` 里的 `provider`、`repository`，在控制面的仓库登记表里查得到这个仓库，并且登记表上记着它是公开还是私有。查不到或者「不知道」都按不能直连处理 | `ohpcd-kernel/control/repos/source_direct.go`（`SourceDirectFor`）、`internal/ciapi/handlers_source_direct.go`（`sourceDecision`）、`internal/control/sourcedirect/sourcedirect.go`（`Decide`） |
| 7 | 登记表上记着接入层说这个仓库能直连，取法是 `archive` 或 `git` | `internal/control/sourcedirect/sourcedirect.go`（`Decide`） |
| 8 | 任务描述里的 `job.source.sha` 是完整的 40 位十六进制提交号 | `internal/control/sourcedirect/sourcedirect.go`（`FullSHA`） |
| 9 | 公开仓库时，拼出来的取源码地址必须通过检查：是 `https`，不带用户名口令，主机名在允许名单里（见 4.4）。私有仓库时，取法必须是 `archive` | `internal/control/sourcedirect/sourcedirect.go`（`Decide`、`URLAllowed`） |

第 6、7 两条用到的信息来自接入层。控制面的后台刷新循环事先问好接入层，把答案记在仓库登记表上（拆分前的迁移 `028_source_direct.sql` 加的几列，现在在内核的基线文件里），认领时不回调接入层：

- 有仓库新登记时，控制面叫醒刷新循环，它稍等片刻（把同一批登记的仓库合成一轮）后向接入层问一次。之后每个仓库至多 24 小时问一次，每轮至多问 50 个仓库，从没问过的排在最前面，其次是最久没问的。
- 问不到时（接入层连不上、托管平台限流或故障），表里的旧答案原样保留，过 5 分钟再问；连续失败的，等待时间逐次翻倍，最长 24 小时。一轮里连着有 3 个仓库没问到时，这一轮不再往下问，其余的留到下一轮。
- 刷新循环只在控制面的 `OHPCD_CONTROL_LOOPS_ENABLED` 为开、并且接入层已配置（见 2.1）时才启动。否则仓库登记表上的这几列一直是空的，认领应答不会带 `source`。

出处：`ohpcd-kernel/control/migrations/0033_baseline.sql`、`internal/control/sourcedirect/sourcedirect.go`、`internal/ciapi/handlers_source_direct.go`、`ohpcd-kernel/control/repos/source_direct.go`、`ohpcd-kernel/control/app/app.go`、`ohpcd-kernel/control/config.go`、`internal/control/runs/value.go`、`ohpcd-kernel/control/domain/protocol.go`；测试 `internal/ciapi/source_direct_pgtest_test.go`（`TestSDPg1`、`TestSDPg3`、`TestSDPg3B`）。

## 2. 配置项

### 2.1 控制面

控制面的环境变量都带前缀 `OHPCD_CONTROL_`。

| 配置项 | 缺省值 | 取值与规则 | 与源码直连的关系 |
|---|---|---|---|
| `OHPCD_CONTROL_SOURCE_DIRECT` | 开 | 去掉首尾空白后恰好等于 `0` 才是关。没设置、空串、`false`、`off` 等其它写法都是开 | 总开关。关着时认领应答不带 `source`，换限时下载地址的接口回 409 `source_mode_conflict` |
| `OHPCD_CONTROL_INGRESS_URL` | 空 | 只能写 `http://` 或 `https://` 加主机，可以带端口（1 到 65535）；不能带路径、查询串、片段、用户名口令。首尾的空白和末尾的 `/` 会去掉 | 控制面回调接入层的地址。空表示没有接入层 |
| `OHPCD_CONTROL_INGRESS_SERVICE_NAME` | `ingress` | 小写字母开头的标识符 | 回调接入层用的那枚服务令牌在服务令牌表里叫什么名字 |
| `OHPCD_CONTROL_SERVICE_TOKENS` | 空 | 逗号分隔的 `名字:令牌` | 其中要有上面那个名字的一枚令牌，令牌值与接入层的 `OHPCD_WEBHOOK_CONTROL_TOKEN` 相同 |
| `OHPCD_CONTROL_LOOPS_ENABLED` | 开 | 布尔 | 关着时后台循环都不启动，仓库的直连信息不会刷新，认领应答不会带 `source` |
| 数据库迁移 `028_source_direct.sql` | 不适用 | 只加列、加索引，可以重复执行 | 仓库登记表加六列，记「这个仓库能不能直连、用什么取法」；工位组表加 `source_direct` 一列，缺省关 |

控制面把「`OHPCD_CONTROL_INGRESS_URL` 不是空，并且服务令牌表里有 `OHPCD_CONTROL_INGRESS_SERVICE_NAME` 指定名字的令牌」当作接入层已配置，两者缺一都按没有接入层处理。

`control --check` 的输出里有一项 `source_direct=true` 或 `source_direct=false`，只报总开关是开还是关，不回显配置的原值。

### 2.2 接入层

接入层的环境变量都带前缀 `OHPCD_WEBHOOK_`。接入层的监听地址和端口由 `OHPCD_WEBHOOK_HOST`、`OHPCD_WEBHOOK_PORT` 决定，代码里的缺省值是 `127.0.0.1` 和 `8092`；控制面按 2.1 的 `OHPCD_CONTROL_INGRESS_URL` 找到它。部署环境里正式实例的端口是 `8093`（由环境文件里的 `OHPCD_WEBHOOK_PORT` 设置，安装脚本写入），所以正式部署时按环境文件里的值生效。

| 配置项 | 缺省值 | 与源码直连的关系 |
|---|---|---|
| `OHPCD_WEBHOOK_CONTROL_TOKEN` | 空 | 两个管理接口的鉴权令牌。请求头 `Authorization` 必须正好是 `Bearer <管理员令牌>`，其中 `<管理员令牌>` 就是这一项的值。没有配置时，两个接口一律回 401。设置了时至少 32 字节；`OHPCD_WEBHOOK_ENV` 为 `prod` 时必须设置 |
| `OHPCD_WEBHOOK_FORGE_MODE` | `atomgit` | `local` 是本地目录模式，这时没有托管平台可问：`source-direct` 一律回答「不知道」，`source-ticket` 一律回 400 |
| `OHPCD_WEBHOOK_SOURCES` | 见右 | 启用了哪些来源。`atomgit` 模式下缺省只有 `atomgit`；配置了 `OHPCD_WEBHOOK_GITHUB_TOKEN` 才有 `github`。`local` 模式下两者都启用。可以用这一项（逗号分隔，只能填 `atomgit`、`github`）显式指定 |
| `OHPCD_WEBHOOK_REPO_PROVIDER` | `atomgit` | 请求体没给 `provider`、接入层账本里也没有这个仓库时，使用的缺省平台 |
| `OHPCD_WEBHOOK_GITHUB_TOKEN` | 空 | GitHub 的平台级令牌，只是**兜底**（ADR-009）：接入层向 GitHub 读工作流文件、查仓库详情、换限时下载地址时，先用这个仓库自己的访问令牌（接入仓库的人在门户里填写，接入层按仓库向控制面取，缓存 30 秒）；仓库没有自己的令牌、或者没取到时才用这一枚。令牌只在接入层进程内使用，不会交给控制面或工位。没有显式配置 `OHPCD_WEBHOOK_SOURCES` 时，它为空则 `github` 来源不启用 |
| `OHPCD_WEBHOOK_GITHUB_API_BASE` | `https://api.github.com` | GitHub 的接口地址。只有它的主机是 `api.github.com` 并且不带路径前缀，同时 `OHPCD_WEBHOOK_GITHUB_GIT_BASE_URL` 的主机是 `github.com`，接入层才把 GitHub 当作公开的 github.com，GitHub 仓库才可能直连 |
| `OHPCD_WEBHOOK_GITHUB_GIT_BASE_URL` | `https://github.com` | GitHub 的 git 地址基址，判断规则见上一行。改成别的地址就按 GitHub 企业版处理，不直连 |
| `OHPCD_WEBHOOK_GIT_BASE_URL` | `https://atomgit.com` | AtomGit 公开仓库用 git 取源码时的地址基址，完整地址是「基址/所有者/仓库.git」。它决定工位要访问的主机名，必须在 4.4 的允许名单里 |
| `OHPCD_WEBHOOK_ATOMGIT_API_BASE`、`OHPCD_WEBHOOK_ATOMGIT_TOKEN` | `https://api.atomgit.com/api/v5`、空 | 接入层向 AtomGit 查仓库详情时用的接口地址和平台级令牌。**12-15 起令牌只是兜底**（ADR-009）：接入仓库的人在门户里为每个仓库填写自己的访问令牌，控制面按仓库加密保存，接入层处理某个仓库的请求之前向控制面取（缓存 30 秒）；仓库没有自己的令牌、或者没取到时才用这里的这一枚，所以它可以不配 |

`OHPCD_WEBHOOK_ENV` 为 `prod` 时，`OHPCD_WEBHOOK_ATOMGIT_API_BASE`、`OHPCD_WEBHOOK_GIT_BASE_URL`、`OHPCD_WEBHOOK_GITHUB_API_BASE`、`OHPCD_WEBHOOK_GITHUB_GIT_BASE_URL` 这四项都必须是 `https` 地址，否则接入层启动失败。

### 2.3 工位组一级的开关 `source_direct`

`source_direct` 是工位组的一个布尔属性，表示这个组里的工位能不能直接向托管平台取源码。

| 项 | 内容 |
|---|---|
| 字段名与类型 | `source_direct`，布尔值 |
| 缺省值 | `false`（关）。新建的组不给这个键就是关；已有的组在迁移之后也都是关 |
| 新建时写法 | `POST /v1/worker-groups`，请求体里可选的 `source_direct`，取 `true` 或 `false`。不给或者给 `null` 都是关 |
| 修改时写法 | `PATCH /v1/worker-groups/{group_id}`，请求体里可选的 `source_direct`。不给或者给 `null` 表示保持不变 |
| 写错了会怎样 | `source_direct` 不是布尔值（例如给字符串或数字）时回 422 `validation_error`，文案是 `source_direct 必须是布尔值`，这次修改整笔不生效 |
| 怎么查看 | `GET /v1/worker-groups` 的每一项、`GET /v1/worker-groups/{group_id}` 的应答里，组的属性里最后一个键是 `source_direct`（单个组的应答在组的属性后面另带一个 `repositories` 清单）。新建和修改接口的应答也带着它 |
| 谁能改 | 只有控制面管理员：用门户登录令牌调用，并且用户名在控制面的管理员名单 `OHPCD_CONTROL_ADMIN_USERNAMES` 里（逗号分隔，不分大小写）。不在名单里回 403，文案是「<用户名> 不在控制面管理员名单内」。服务令牌不能用来调这两个接口 |
| 审计 | 新建组时开关是开的，`worker_group.created` 事件的载荷里记 `source_direct: true`。修改组时开关的值变了，`worker_group.updated` 事件的 `changes` 里记 `source_direct: [<旧值>, <新值>]` |

两个接口的请求体里，与 `source_direct` 无关的其它字段如下：

| 字段 | 新建（`POST /v1/worker-groups`） | 修改（`PATCH /v1/worker-groups/{group_id}`） |
|---|---|---|
| `name` | 必填，字符串，1 到 64 个字符 | 可选，给了才改 |
| `description` | 可选，字符串，不超过 500 个字符，缺省是空串 | 可选，给了才改 |
| `visibility` | 可选，`all` 或 `selected`，缺省 `selected` | 可选，给了才改 |
| `is_default` | 可选，布尔值，缺省 `false` | 可选，给了才改 |
| `tenant_id` | 可选 | 不可用 |

同名（不分大小写）的组已经存在时回 409 `group_exists`。

示例（尖括号里是占位符）：

```http
POST /v1/worker-groups
Authorization: Bearer <管理员登录令牌>
Content-Type: application/json

{"name": "<组名>", "source_direct": true}
```

```http
PATCH /v1/worker-groups/<组编号>
Authorization: Bearer <管理员登录令牌>
Content-Type: application/json

{"source_direct": false}
```

应答是控制面统一的信封 `{"ok": true, "data": <这个组的全部属性>, "error": null}`，`data` 的最后一个键是 `source_direct`。

### 2.4 让一组工位用上直连

按 1.1 的条件，需要做的事是：

1. 数据库已执行迁移 `028_source_direct.sql`。
2. 控制面配置了 `OHPCD_CONTROL_INGRESS_URL`，并在服务令牌表里放好了回调接入层用的令牌（2.1）。
3. 接入层配置了 `OHPCD_WEBHOOK_CONTROL_TOKEN`，值与上一条的那枚令牌相同；接入层运行在能访问托管平台的模式下（不是本地目录模式）；要用 GitHub 时启用 `github` 来源——配上 `OHPCD_WEBHOOK_GITHUB_TOKEN`，或者在 `OHPCD_WEBHOOK_SOURCES` 里显式写出 `github`（2.2）。私有仓库在门户里填写它自己的访问令牌，接入层换限时下载地址时用的就是它。
4. 总开关 `OHPCD_CONTROL_SOURCE_DIRECT` 保持开。缺省就是开。
5. 给目标工位组打开 `source_direct`（2.3）。
6. 这些工位登记的协议版本是 `1.2` 或 `1.3`。

出处：`ohpcd-kernel/control/config.go`、`ohpcd/entry/control.go`、`internal/ingress/config.go`、`ohpcd-kernel/control/worker_groups/service.go`、`ohpcd-kernel/control/api/handlers_worker_groups.go`、`ohpcd-kernel/control/api/routes.go`、`ohpcd-kernel/control/api/schemas.go`、`ohpcd-kernel/control/api/auth.go`、`ohpcd-kernel/control/audit/events.go`、`ohpcd-kernel/control/migrations/0033_baseline.sql`；测试 `internal/control/cifeature/config_test.go`、`ohpcd-kernel/control/worker_groups/source_direct_test.go`、`internal/ciapi/source_direct_pgtest_test.go`（`TestSDPg2`）。

## 3. 接入层的两个管理接口

### 3.1 共同的约定

| 项 | 约定 |
|---|---|
| 方法与路径 | 都是 `POST`。路径是 `/v1/repos/source-direct` 和 `/v1/repos/source-ticket` |
| 调用方 | 控制面：后台刷新循环调用 `source-direct`，第 5 节的接口调用 `source-ticket`。工位和门户不直接调用 |
| 请求体 | 一个 JSON 对象。`Content-Type` 必须是 `application/json`，或者 `application/` 开头、`+json` 结尾的类型 |
| 请求体上限 | 8192 字节（8 KiB） |
| 成功应答 | 状态码 200，应答是一个 JSON 对象，不带信封 |
| 错误应答 | 状态码 422 以外的错误，应答形如 `{"detail": "<一句话>"}`。请求体校验不通过时，`detail` 是一个问题列表 |

鉴权的规则：

- 请求头 `Authorization` 的值去掉首尾空白后，必须正好是 `Bearer <管理员令牌>`。`<管理员令牌>` 是接入层配置项 `OHPCD_WEBHOOK_CONTROL_TOKEN` 的值。
- 没带这个请求头，或者接入层没有配置 `OHPCD_WEBHOOK_CONTROL_TOKEN`，回 401，`detail` 是 `missing token`。
- 带了但与配置的值不一致，回 401，`detail` 是 `invalid token`。
- 令牌只认请求头。把令牌放在查询串里不算，按没带来处理。
- 两个接口都先验令牌、后读请求体。令牌不对的请求，接入层不会读它的请求体。

请求体上限的规则：

- 请求体超过 8192 字节时回 413，`detail` 是 `body too large`。
- 请求头里申报的长度已经超限时，接入层一个字节都不读。没有申报或者申报不实的，边读边限制。
- 读完请求体的时限是 60 秒，超时按连接中断处理，不写应答。

路由层的约定：路径对但方法不对，回 405，`detail` 是 `Method Not Allowed`，并带 `Allow: POST` 响应头。路径不存在，回 404，`detail` 是 `Not Found`。路径多一个或者少一个末尾的斜杠时，回 307，`Location` 指向正确的路径。

### 3.2 `POST /v1/repos/source-direct`：这个仓库能不能直连

接入层收到请求后，向托管平台查这个仓库是公开还是私有，然后回答能不能让工位直连、用什么取法。

这个接口不要求仓库已经在接入层的账本里。控制面登记仓库之前要先问它一次，那时仓库可能还没有向接入层投递过，所以请求体里的仓库名直接拿去问托管平台，没登记过的仓库照样能问。代价是持有管理员令牌的调用方可以让接入层问任何一个仓库是公开还是私有；答出来的只有这一项，不带仓库内容，而持有这个令牌的调用方本来就能请求任何仓库的源码包和工作流文件，所以这里没有另加限制。

请求体字段：

| 字段 | 必填 | 类型与校验规则 | 不合规时 422 里的问题类型（`type`） |
|---|---|---|---|
| `repo` | 是 | 字符串，3 到 200 个字符 | 缺少时 `missing`；不是字符串时 `string_type`；短于 3 个字符时 `string_too_short`；超过 200 个字符时 `string_too_long` |
| `provider` | 否 | 字符串，不超过 200 个字符。去掉首尾空白、转成小写之后，必须匹配 `^[a-z0-9][a-z0-9_-]{0,31}$` | 不是字符串（包括 `null`）时 `string_type`；格式不对时 `string_pattern_mismatch` |

请求体里不认识的键会被忽略。

除了上表的字段校验，还有两条规则：

- `repo` 必须写成「所有者/仓库」，两段都只能是字母、数字、`.`、`_`、`-` 组成的名字，不能是空的、`.` 或 `..`。不合规时回 400，`detail` 是 `repo 要写成 owner/name`。
- `provider` 指定了一个没有启用的平台时，回 400，`detail` 是「没有启用 <平台名> 这个平台」。没有给 `provider` 时，接入层先取账本里这个仓库最近一次投递所属的平台，账本里也没有时取 `OHPCD_WEBHOOK_REPO_PROVIDER`。

成功应答（200）的字段：

| 字段 | 类型 | 含义与取值 |
|---|---|---|
| `provider` | 字符串 | 接入层认定的托管平台：`github` 或 `atomgit`。本地目录模式下是接入层账本里的平台名 |
| `visibility` | 字符串 | 仓库是公开还是私有：`public`、`private`、`unknown`（不知道） |
| `supported` | 布尔值 | 这个仓库能不能让工位直连取源码 |
| `method` | 字符串 | 取法：`archive`（按提交号取归档）或 `git`（用 git 按提交号浅取）。不能直连时是空串 |
| `archive_url_prefix` | 字符串 | 归档取法的地址前缀，以 `/` 结尾，后面拼提交号就是完整地址。没有时是空串 |
| `git_url` | 字符串 | git 取法的仓库地址。没有时是空串 |

`supported` 为 `false` 时，`method`、`archive_url_prefix`、`git_url` 三个都是空串。

各种情况下的应答：

| 情况 | `visibility` | `supported` | `method` | `archive_url_prefix` | `git_url` |
|---|---|---|---|---|---|
| github.com 上的公开仓库 | `public` | `true` | `archive` | `https://codeload.github.com/<所有者>/<仓库>/tar.gz/` | 空串 |
| github.com 上的私有仓库 | `private` | `true` | `archive` | 同上 | 空串 |
| AtomGit 公开仓库 | `public` | `true` | `git` | 空串 | `<OHPCD_WEBHOOK_GIT_BASE_URL>/<所有者>/<仓库>.git`，基址缺省是 `https://atomgit.com` |
| AtomGit 私有仓库 | `private` | `false` | 空串 | 空串 | 空串 |
| GitHub 企业版（2.2 的两个 GitHub 地址不是公开的 github.com 的写法） | `unknown` | `false` | 空串 | 空串 | 空串 |
| 接入层是本地目录模式 | `unknown` | `false` | 空串 | 空串 | 空串 |
| 仓库不存在，令牌无权看到它，或者平台返回的内容里看不出是公开还是私有 | `unknown` | `false` | 空串 | 空串 | 空串 |

「仓库不存在」「看不出公开还是私有」都不是错误：接口照常回 200，由控制面把 `unknown` 当作不能直连。

各种情况下的状态码：

| 状态码 | 应答里的 `detail` | 什么时候 |
|---|---|---|
| 200 | 不适用，是正常应答 | 请求合规 |
| 400 | `repo 要写成 owner/name` | `repo` 不是「所有者/仓库」的写法 |
| 400 | `没有启用 <平台名> 这个平台` | `provider` 指定了没有启用的平台 |
| 401 | `missing token` 或 `invalid token` | 鉴权没通过，见 3.1 |
| 413 | `body too large` | 请求体超过 8192 字节 |
| 422 | 问题列表 | 请求体不合规矩，见下表 |
| 429 | `ForgeError: GET /repos/<所有者>/<仓库>: HTTP 429` | 托管平台限流。平台给了 `Retry-After` 时，接入层把它原样带给调用方 |
| 502 | `ForgeError: GET /repos/<所有者>/<仓库>: HTTP <状态码>` | 托管平台返回了 5xx |
| 502 | `ForgeError: 查仓库 <所有者>/<仓库>: HTTP <状态码>` | 托管平台返回了 404、429 以外的其它错误状态，例如令牌无权调用仓库详情接口 |
| 502 | `ForgeError: 查仓库 <所有者>/<仓库>: 响应不是 JSON: HTTP <状态码>`，或者把其中的「响应不是 JSON」换成「响应过大」 | 托管平台回了成功状态，但应答的内容不是 JSON，或者超过了接入层读取的上限 |
| 502 | `ForgeError: GET /repos/<所有者>/<仓库>: <错误类别>`，或者 `ForgeError: 查仓库 <所有者>/<仓库>: <错误类别>` | 连不上托管平台，或者超时；后一种写法出现在读托管平台的应答内容时出错。`<错误类别>` 是 `ConnectError`、`ConnectTimeout`、`ReadTimeout`、`ReadError` 之一 |

422 的问题列表里，每项有 `type`、`loc`、`msg`、`input` 四个键，有的问题另带 `ctx`（例如格式不对时的 `pattern`）。各种写法的错误对应的问题如下：

| 请求体的写法 | `type` | `loc` |
|---|---|---|
| 没有请求体 | `missing` | `["body"]` |
| 不是 JSON 对象（例如数组），或者 `Content-Type` 不是 JSON 类型 | `model_attributes_type` | `["body"]` |
| JSON 语法有错 | `json_invalid` | `["body", <出错位置>]` |
| 字段缺失、类型不对、长度不对、格式不对 | 见上面请求体字段表 | `["body", "<字段名>"]` |

一次请求里有多处不合规时，问题全部列出来。JSON 解析出现语法错误以外的异常时（例如嵌套过深），回 400，`detail` 是 `There was an error parsing the body`。

示例：

```http
POST /v1/repos/source-direct
Authorization: Bearer <管理员令牌>
Content-Type: application/json

{"repo": "<所有者>/<仓库>", "provider": "github"}
```

```json
{"provider": "github", "visibility": "public", "supported": true, "method": "archive", "archive_url_prefix": "https://codeload.github.com/<所有者>/<仓库>/tar.gz/", "git_url": ""}
```

### 3.3 `POST /v1/repos/source-ticket`：换限时下载地址

这个接口只为 github.com 上的私有仓库服务。接入层带着平台令牌向 GitHub 请求「按提交号取归档」，不跟随跳转，把 GitHub 返回的跳转地址交给控制面。

请求体字段：`repo` 与 `provider` 的规则同 3.2，另外多一个必填字段：

| 字段 | 必填 | 类型与校验规则 | 不合规时 422 里的问题类型（`type`） |
|---|---|---|---|
| `sha` | 是 | 字符串，不超过 200 个字符，并且必须匹配 `^[0-9a-fA-F]{40}$`（完整的 40 位十六进制提交号，大小写都行） | 缺少时 `missing`；不是字符串时 `string_type`；超过 200 个字符时 `string_too_long`；不是 40 位十六进制时 `string_pattern_mismatch` |

接入层按请求里的顺序依次检查，不通过就按对应的应答返回：

| 顺序 | 状态码 | 应答里的 `detail` | 什么时候 |
|---|---|---|---|
| 1 | 401 | `missing token` 或 `invalid token` | 鉴权没通过 |
| 2 | 413 | `body too large` | 请求体超过 8192 字节 |
| 3 | 422 | 问题列表 | 请求体不合规矩 |
| 4 | 400 | `repo 要写成 owner/name` | `repo` 不是「所有者/仓库」的写法 |
| 5 | 400 | `source_ticket_unsupported: 只有 GitHub（github.com）上的仓库能换限时下载地址` | 接入层是本地目录模式，或者接入层没有 GitHub 这个平台（没有配置 GitHub 的令牌，也没有显式启用它） |
| 6 | 400 | `没有启用 <平台名> 这个平台` | `provider` 指定了没有启用的平台 |
| 7 | 400 | 同第 5 步 | 这个仓库不属于 GitHub，或者接入层的 GitHub 不是公开的 github.com（企业版） |
| 8 | 404 | `repo not found` | 这个仓库没有在接入层的账本里出现过，也就是接入层没有收过它的事件，也没有被手动触发过 |
| 9 | 404 | `commit not found` | GitHub 说这个提交不存在，或者令牌无权看到这个仓库 |
| 10 | 429 | `ForgeError: GET /repos/<所有者>/<仓库>/tarball/<提交号>: HTTP 429` | GitHub 限流。GitHub 给了 `Retry-After` 时，接入层把它原样带给调用方 |
| 11 | 502 | `ForgeError: GET /repos/<所有者>/<仓库>/tarball/<提交号>: HTTP <状态码>` | GitHub 返回了 5xx |
| 12 | 502 | `ForgeError: 查归档地址 <提交号的前 12 位>: HTTP <状态码>` | GitHub 返回了 404、429 以外的其它错误状态，例如令牌无权调用这个接口 |
| 13 | 502 | `ForgeError: 查归档地址 <提交号的前 12 位>: 平台没有给跳转地址: HTTP <状态码>` | GitHub 返回了跳转状态（3xx），但没有给跳转地址 |
| 14 | 502 | `ForgeError: GET /repos/<所有者>/<仓库>/tarball/<提交号>: <错误类别>` | 连不上 GitHub，或者超时 |
| 15 | 502 | `source_ticket_redirect: 平台给的跳转地址不是 https 地址` | 跳转地址不是 `https`、没有主机名，或者带着用户名口令。这时接入层不把地址交给控制面 |

关于第 8 步：账本里没有的仓库和平台上不存在的仓库回同一句 404，接入层不告诉调用方平台上有没有某个仓库。

成功应答（200）的字段：

| 字段 | 类型 | 含义 |
|---|---|---|
| `url` | 字符串 | 限时下载地址。它带着只对这一次下载有效的凭据，是机密 |
| `expires_at` | 字符串 | 地址的有效期上限，RFC 3339 格式、UTC 时间，例如 `2026-12-10T09:00:00Z`。取值是接入层换到地址的时刻加上 5 分钟 |

`expires_at` 是接入层报出的一个上限。GitHub 的跳转应答里没有说明地址什么时候失效；地址提前失效时工位取不到，按「直连取不到」退回控制面转发。

示例：

```http
POST /v1/repos/source-ticket
Authorization: Bearer <管理员令牌>
Content-Type: application/json

{"repo": "<所有者>/<仓库>", "sha": "<40 位提交号>", "provider": "github"}
```

```json
{"url": "https://<允许名单里的主机名>/<路径和查询串>", "expires_at": "<RFC 3339 时间>"}
```

出处：`internal/ingress/source_direct.go`、`internal/ingress/server.go`（路由表、`requireAdmin`、`readBody`、`readBoundedBody`、`strField`、`writeProblems`）、`internal/ingress/archive.go`（`repoRegistered`、`writeArchiveError`）、`internal/ingress/forge.go`（`request`、`readJSON`、`repoParts`）、`internal/ingress/engine.go`（`providerFor`）、`internal/ingress/errors.go`、`internal/ingress/config.go`；控制面调用这两个接口的代码在 `internal/control/dispatch/source_direct.go`、`internal/control/dispatch/client.go`；测试 `internal/ingress/source_direct_test.go`、`internal/ingress/security_test.go`。

## 4. 控制面认领应答里的 `source` 对象

### 4.1 字段

工位调用 `POST /v1/runners/claim` 认领任务时，如果 1.1 的条件都成立，应答 `data` 的顶层多一个对象 `source`：

```json
"source": {"mode": "direct", "provider": "github", "method": "archive", "url": "https://codeload.github.com/<所有者>/<仓库>/tar.gz/<提交号>", "fallback": "relay"}
```

| 字段 | 类型 | 含义 | 取值 |
|---|---|---|---|
| `mode` | 字符串 | 源码由谁来取 | 固定是 `direct`，表示工位直接向托管平台取 |
| `provider` | 字符串 | 托管平台 | `github` 或 `atomgit` |
| `method` | 字符串 | 取法 | `archive`（按提交号取归档）或 `git`（用 git 按提交号浅取） |
| `url` | 字符串，可选 | 取源码的地址 | 只在公开仓库时出现。私有仓库没有这个键 |
| `fallback` | 字符串 | 直连取不到时怎么办 | 固定是 `relay`，表示退回控制面转发 |

### 4.2 什么时候出现

- 1.1 的九个条件都成立时才有 `source`。
- 条件不满足时，应答里没有 `source` 这个键，不是 `null`，也不是空对象。应答与没有这个功能时逐字节相同。
- `source` 是 `data` 的最后一个键。
- 只有 CI 作业（任务类型为 `ci.actions`）才可能带 `source`。
- 协议版本低于 1.2 的工位认领不到带 `source` 的应答。

### 4.3 公开仓库与私有仓库各自的取法

| 仓库 | `method` | 认领应答里有没有 `url` | 工位怎样取源码 |
|---|---|---|---|
| github.com 上的公开仓库 | `archive` | 有，是 `https://codeload.github.com/<所有者>/<仓库>/tar.gz/<提交号>`，提交号一律写成小写 | 直接向这个地址下载归档 |
| github.com 上的私有仓库 | `archive` | 没有。私有仓库的下载地址带着限时凭据，认领时不给 | 取的时候调用第 5 节的接口换一个限时下载地址，再向它下载归档 |
| AtomGit 公开仓库 | `git` | 有，是接入层给出的 git 地址，形如 `https://atomgit.com/<所有者>/<仓库>.git` | 用 git 按提交号浅取 |
| AtomGit 私有仓库 | 不直连 | 不适用 | 认领应答里没有 `source`，经控制面转发 |
| GitHub 企业版上的仓库（接入层的 GitHub 接口地址或者 git 地址不是 github.com 的写法） | 不直连 | 不适用 | 同上 |
| 接入层是本地目录模式时的仓库 | 不直连 | 不适用 | 同上 |
| 公开还是私有查不到的仓库 | 不直连 | 不适用 | 同上 |

三个应答的例子：

github.com 上的公开仓库：

```json
"source": {"mode": "direct", "provider": "github", "method": "archive", "url": "https://codeload.github.com/<所有者>/<仓库>/tar.gz/<提交号>", "fallback": "relay"}
```

github.com 上的私有仓库：

```json
"source": {"mode": "direct", "provider": "github", "method": "archive", "fallback": "relay"}
```

AtomGit 公开仓库：

```json
"source": {"mode": "direct", "provider": "atomgit", "method": "git", "url": "https://atomgit.com/<所有者>/<仓库>.git", "fallback": "relay"}
```

### 4.4 允许工位访问的主机名单

控制面只把同时满足下面三条的地址交给工位。认领应答里的 `url` 和第 5 节换来的地址都按这三条检查：

1. 协议必须是 `https`。
2. 地址里不能带用户名和口令。
3. 主机名必须在名单里。控制面代码里的名单是四个主机名：`github.com`、`codeload.github.com`、`atomgit.com`、`gitcode.com`。

比较主机名时不分大小写，并且连端口一起比较：地址里写成 `github.com:443`，与名单里的 `github.com` 不是同一项。主机名里夹着空格、制表符或者换行的地址也不通过。

检查不通过的后果：公开仓库拼出来的地址不合规时，认领应答里不带 `source`。第 5 节换来的地址不合规时，那个接口回 502 `upstream_error`。

出处：`internal/control/sourcedirect/sourcedirect.go`（`Decide`、`ClaimSource`、`URLAllowed`、`HostAllowed`、`Hosts`）、`internal/ciapi/handlers_source_direct.go`（`sourceDecision`）、`ohpcd-kernel/control/api/handlers_runners.go`（`claimOnceReal`）、`internal/ingress/source_direct.go`（地址前缀与 git 地址的拼法）；测试 `internal/ciapi/source_direct_pgtest_test.go`（`TestSDPg3`、`TestSDPg3B`）、`internal/ciapi/handlers_source_direct_test.go`（`TestSourceDecision`）、`internal/control/sourcedirect/sourcedirect_test.go`。

## 5. 任务级接口：换限时下载地址

### 5.1 请求

| 项 | 内容 |
|---|---|
| 方法与路径 | `POST /v1/runners/tasks/{task_id}/source-ticket` |
| 路径参数 | `task_id` 是任务编号，必须是 UUID |
| 请求体 | 没有。这条路由没有登记请求体，也没有查询参数 |
| 请求头 | `Authorization: Bearer <任务级凭据或工位令牌>`；`X-Ohpcd-Fencing-Token: <栅栏令牌>` |

### 5.2 鉴权要求

鉴权与其它任务级接口相同，以代码为准：

| 工位登记的协议版本 | 要带的令牌 |
|---|---|
| `1.3` | 任务级凭据，就是认领应答里的 `task_credential`。它只对这一个任务、这一次持有有效。控制面的任务级凭据总开关 `OHPCD_CONTROL_TASK_CREDENTIAL_ENFORCE`（缺省开）打开时，带长期工位令牌来调用会得到 401 `worker_token_not_allowed` |
| `1.2` | 工位令牌，就是认领时用的那一枚 |

不论带的是哪种令牌，还有两条要求：

- 请求头 `X-Ohpcd-Fencing-Token` 里的栅栏令牌，必须与这条任务当前的栅栏代数一致。
- 这条任务必须此刻在这台工位手上。

### 5.3 成功应答

状态码 200，应答是控制面统一的信封，`data` 的字段如下：

| 字段 | 类型 | 含义 |
|---|---|---|
| `method` | 字符串 | 固定是 `archive` |
| `url` | 字符串 | 限时下载地址。它是机密：地址里带着托管平台给的下载凭据，控制面和接入层都没有再给它加上与任务或者工位的绑定，所以要当作凭据一样保管。控制面只把通过 4.4 那三条检查的地址交给工位 |
| `expires_at` | 字符串 | 地址的有效期上限，RFC 3339 格式、UTC 时间 |
| `fallback` | 字符串 | 固定是 `relay` |

```json
{"ok": true, "data": {"method": "archive", "url": "https://<允许名单里的主机名>/<路径和查询串>", "expires_at": "<RFC 3339 时间>", "fallback": "relay"}, "error": null}
```

### 5.4 状态码与错误码

出错时状态码不是 200，应答形如 `{"ok": false, "data": null, "error": {"code": "<错误码>", "message": "<说明>", "fencing_token": <整数>}}`。

| 状态码 | 错误码 `error.code` | 什么时候 | `error.message` |
|---|---|---|---|
| 401 | `auth_required` | 没带 `Authorization` 头，或者不是 `Bearer` 的写法 | `缺少 Bearer 工位令牌` |
| 401 | `auth_invalid_token` | 令牌无效：格式不对、签名不对、类型不对、没有登记过 | 工位令牌随原因而变，例如 `token 格式无效`、`token 签名无效`、`工位令牌未登记`；任务级凭据一律是 `任务级凭据无效` |
| 401 | `auth_token_expired` | 令牌已经过期 | 工位令牌是 `token 已过期` 或 `工位令牌已过期`；任务级凭据是 `token 已过期` 或 `任务级凭据已过期` |
| 401 | `auth_token_revoked` | 令牌已经被吊销 | 工位令牌是 `工位令牌已吊销`；任务级凭据是 `任务级凭据已吊销` |
| 401 | `task_credential_mismatch` | 任务级凭据对应的任务，与路径里的 `task_id` 不是同一个 | `任务级凭据与请求路径里的任务不一致` |
| 401 | `worker_token_not_allowed` | 登记为协议 1.3 的工位带了长期的工位令牌 | `这台工位已登记为协议 1.3，任务级接口要带任务级凭据` |
| 409 | `fencing_conflict` | 任务不在这台工位手上，例如不是它认领的、租约已被回收、任务已经离开这台工位；或者栅栏令牌与任务的栅栏代数不一致 | 带工位令牌时，这些情况都是 `任务不在这个工位手上（租约已被回收，或任务已经离开这个工位）`。带任务级凭据时，凭据里写的栅栏代数已经不是任务当前的那一代，应答是 `fenced update rejected: task=<任务编号> token=<凭据里的栅栏代数>`；请求头里的栅栏令牌与凭据里写的不一致，应答是 `fenced update rejected: task=<任务编号> token=<请求头里的值>` |
| 409 | `source_mode_conflict` | 这条任务此刻不应该直连：1.1 的条件有一条不成立，或者总开关关着；或者仓库是公开的，地址已经在认领应答里给了 | `这条任务现在不由工位直接向托管平台取源码` |
| 422 | `validation_error` | `task_id` 不是 UUID；没带 `X-Ohpcd-Fencing-Token` 头；或者这个头的值不是整数 | `task_id 必须是 UUID`；`缺少 X-Ohpcd-Fencing-Token 头`；`X-Ohpcd-Fencing-Token 必须是整数` |
| 429 | `source_ticket_limit` | 这条任务换地址的次数已经达到上限（见 5.5） | `这条任务换限时下载地址的次数已到上限，按控制面转发处理` |
| 502 | `upstream_error` | 控制面没有换到地址：接入层不可达或者超时；接入层回了错误（托管平台限流、提交不存在、仓库不能换地址等）；接入层的应答格式不对；换来的地址不是 `https`，或者主机名不在 4.4 的允许名单里 | `接入层没有换到限时下载地址（接入层不可达，或托管平台限流、故障）` |
| 503 | `ingress_not_configured` | 控制面没有配置接入层，见 2.1 | `控制面没有配置接入层，换不了限时下载地址` |

几点说明：

- 502 的说明文字由控制面自己给出，不会带出接入层或者托管平台应答的原文，也不会带出地址。
- 409 `source_mode_conflict` 与 502 `upstream_error` 在协议文档的错误表里：工位按「直连取不到」处理，退回控制面转发。
- 429 `source_ticket_limit` 与 503 `ingress_not_configured` 不在协议文档的错误表里。前一个是 Go 版自己定的错误码，代码注释要求工位按「直连取不到」处理；后一个没有查到对工位的要求。
- 401 与 409 `fencing_conflict` 表示身份或任务归属有问题：协议文档要求工位按总则处理，停下这条任务，不退回转发。
- 上表里的拒绝情况，有一部分在部署环境里实际调用过，结果与上表一致：不带凭据、带长期工位令牌、带别的任务的凭据、栅栏代数不一致、不带代数头、任务不在直连条件内。这些调用有逐项的验证记录。

### 5.5 每条任务的次数上限

每条任务最多换 20 次限时下载地址，第 21 次回 429 `source_ticket_limit`。

- 次数按这条任务的审计记录来数：任务链上有几条 `task.source_ticket_issued` 事件，就已经换了几次。
- 调用接入层之前，控制面先数一次；已经到上限的，不再去问接入层和托管平台。
- 记审计时，控制面先锁住这条任务的审计链，再数一次，到上限就回 429，这次什么都不写。所以换成功的次数不会超过 20 次。
- 并发调用时，接入层可能被多问几次，但成功签发的仍然不超过 20 次。

### 5.6 审计记录里记了什么

每换到一次地址，控制面记一条审计事件：

| 项 | 取值 |
|---|---|
| 事件类型 | `task.source_ticket_issued` |
| 记在哪 | 这条任务的任务链 |
| 操作者 | `worker:<工位编号>` |
| 载荷 | `repo_id`（仓库编号）、`method`（取法，`archive`）、`expires_at`（有效期，RFC 3339 格式） |

**限时下载地址不记录。** 审计载荷里只有上面三项，没有地址。认领、上报结果时记的审计事件里也没有地址。换地址失败（502、503）或者到了上限（429）时不写审计事件。

另有一条不是这条接口特有的记录：带任务级凭据（或者验过了的工位令牌）而被 401、409 拒绝的请求，控制面会在这台工位的工位链上记一条 `task_credential.rejected`。它是协议 1.3 下任务级接口的通用规则，操作者记为 `system`，载荷只有五个键：`path`（被拒的接口路径，是路由表里的写法，不带任务编号）、`reason`（原因）、`task_id`、`worker_id`、`jti`（任务编号、工位编号和签发编号）。签名就没有验过的凭据不记；同一张凭据、同一个原因只记第一次。这条记录同样不含地址。

出处：`internal/ciapi/handlers_source_direct.go`、`ohpcd-kernel/control/api/routes.go`、`ohpcd-kernel/control/api/task_credential_auth.go`、`ohpcd-kernel/control/api/auth.go`、`ohpcd-kernel/control/api/server.go`（`fencingToken`）、`internal/ciapi/handlers_source_archive.go`（`asUUID`）、`ohpcd-kernel/control/api/envelope.go`、`internal/control/cifeature/audit_events.go`、`internal/control/dispatch/source_direct.go`、`internal/control/dispatch/client.go`、`ohpcd-kernel/control/credential/service_pg.go`（`AuthenticateWorker`）、`ohpcd-kernel/control/credential/task_pg.go`（`AuthenticateTask`、`NoteTaskCredentialRejected`）、`ohpcd-kernel/control/credential/tokens.go`（`VerifyAt`）；测试 `internal/ciapi/handlers_source_direct_test.go`（`TestSourceTicket`、`TestSourceTicketRouteIsRegisteredLikeTheTaskEndpoints`）、`internal/ciapi/source_direct_pgtest_test.go`（`TestSDPg4`、`TestSDPg4B`、`TestSDPg4C`、`TestSDPg4D`、`TestSDPg6`）；在部署环境里实际调用接口的情况有逐项的验证记录。

## 6. 上报结果时 `source` 对象的写法与校验规则

工位调用 `POST /v1/runners/tasks/{task_id}/result` 上报结果时，可以在请求体里带一个可选的顶层对象 `source`，说明这个任务的源码实际上是怎样取的。鉴权要求与第 5 节相同。

### 6.1 写法

```json
"source": {"mode": "direct", "method": "archive", "archive_sha256": "<64 位十六进制>", "archive_bytes": 12345, "fallback": false}
```

| 字段 | 是否必填 | 取值 | 不合规时的 `error.message` |
|---|---|---|---|
| `mode` | 是 | `direct`（直连取到了）或 `relay`（经控制面转发，包括直连失败后退回转发的）。含义取自协议文档，控制面只校验取值 | `source.mode 只能是 direct 或 relay` |
| `method` | 是 | `archive`（直连取归档）、`git`（直连用 git 浅取）、`control`（经控制面转发）。含义取自协议文档，控制面只校验取值 | `source.method 只能是 archive、git 或 control` |
| `fallback` | 是 | 布尔值。按协议文档，`true` 表示这个任务至少有一次是直连失败后退回控制面转发的。控制面只校验它是布尔值 | `source.fallback 必须是布尔值` |
| `archive_sha256` | 否 | 字符串，64 位十六进制（大小写都行） | `source.archive_sha256 必须是 64 位十六进制` |
| `archive_bytes` | 否 | 不小于 0 的整数 | `source.archive_bytes 必须是不小于 0 的整数` |
| `error` | 否 | 字符串，不超过 200 个字符 | `source.error 必须是不超过 200 个字符的字符串` |

### 6.2 校验规则

- `source` 不是 JSON 对象时，回 422，文案是 `source 必须是对象`。
- 上表任何一项不合规，都回 422 `validation_error`，`error.message` 是对应的文案。这时什么都不记录，任务的状态也不变。
- 三个可选字段不给，或者给 `null`，都当作没给。
- `archive_bytes` 只认 JSON 的整数字面量。`1.5`、`1e3`、带引号的 `"5"`、布尔值都不行。
- `error` 的长度按字符数计算，最多 200 个。
- `source` 里不认识的键会被忽略，不校验，也不记录。
- 现有字段的校验照旧先做。`source` 的校验在它们之后、在写库之前。
- 控制面只检查 `error` 的长度，不检查它的内容里有没有地址。按约定，`error` 里只写结论，不写地址、主机名、凭据和查询串。

### 6.3 记录在哪里

`source` 校验通过后，控制面把它写进审计事件 `task.result_reported` 的载荷，键名是 `source`，与 `result_ref` 并列。写入的是上表的六个字段里给了的那几个。操作者是 `worker:<工位编号>`。

没有取过源码的任务不带 `source`，审计载荷里也就没有这个键。上报成功后的应答与不带 `source` 时相同。

任务还有未结束的委派时，这次上报按协议 1.1 的意思是「交回、等子任务的结果」。这时 `source` 照样先校验，不合规回 422；校验通过的也不记录。

退回转发时的一个例子：

```json
"source": {"mode": "relay", "method": "control", "fallback": true, "error": "<直连失败的原因>"}
```

出处：`internal/ciapi/handlers_source_direct.go`（`resultSource`）、`ohpcd-kernel/control/api/handlers_runners.go`（`reportResult`）、`ohpcd-kernel/control/api/routes.go`、`ohpcd-kernel/control/api/schemas.go`（`ResultBody`）；测试 `internal/ciapi/handlers_source_direct_test.go`（`TestResultSource`）、`internal/ciapi/source_direct_pgtest_test.go`（`TestSDPg5`）。

## 7. 安全方面的考虑

| 考虑 | 做法 | 出处 |
|---|---|---|
| 先验身份，再读请求体 | 接入层的两个管理接口先验令牌，令牌不对就不读请求体。这样对方拿不到逐字段的校验明细，也不能靠请求体占用内存 | `internal/ingress/source_direct.go`、`internal/ingress/server.go`（`requireAdmin`、`readBody`）；测试 `internal/ingress/security_test.go` |
| 令牌怎么比对 | 整个 `Authorization` 头与 `Bearer <管理员令牌>` 做常量时间比较。令牌只认请求头，不认查询串 | `internal/ingress/server.go`（`requireAdmin`） |
| 请求体有上限 | 两个管理接口的请求体上限是 8192 字节。申报的长度超限时一个字节都不读 | `internal/ingress/source_direct.go`（`maxSourceDirectBodyBytes`）、`internal/ingress/server.go`（`readBoundedBody`） |
| 地址必须是 https | 交给工位的地址必须是 `https`，不能带用户名口令，主机名必须在允许名单里。认领应答里的 `url` 和换来的限时下载地址都按这条检查 | `internal/control/sourcedirect/sourcedirect.go`（`URLAllowed`）、`internal/ciapi/handlers_source_direct.go`（`sourceTicket`） |
| 平台给的跳转地址也要检查 | 接入层发现 GitHub 返回的跳转地址不是 `https`、没有主机名或者带着用户名口令时，回 502，不把地址交给控制面 | `internal/ingress/source_direct.go`（`repoSourceTicket`） |
| 地址不进日志 | 接入层换到地址后，日志里只记平台、仓库、提交号和跳转地址的主机名，不记地址本身。控制面调用接入层时，日志里只记请求行、状态码，以及接入层出错时应答里 `detail` 的那句话（接入层不往 `detail` 里写地址），不记成功应答的正文 | `internal/ingress/source_direct.go`（`repoSourceTicket`）、`internal/control/dispatch/client.go`（`request`、`note`） |
| 地址不进审计 | 换地址的审计事件 `task.source_ticket_issued` 的载荷只有仓库编号、取法和有效期 | `internal/ciapi/handlers_source_direct.go`（`recordSourceTicket`）、`internal/control/cifeature/audit_events.go` |
| 错误信息不带地址和原文 | 换地址失败时，502 和 503 的说明文字由控制面自己给出，不带接入层或者托管平台应答的原文。控制面检查接入层的应答格式时，说明文字里也不回显应答正文 | `internal/ciapi/handlers_source_direct.go`（`sourceTicketUpstream`）、`internal/control/dispatch/source_direct.go`（`sourceTicketOf`） |
| 平台令牌不离开接入层 | 托管平台的令牌只在接入层进程内使用，不出现在给控制面的应答、日志和错误信息里。工位拿到的只是对这一次下载有效的限时地址 | `internal/ingress/source_direct.go`、`internal/ingress/forge.go`（`request`） |
| 只给登记过的仓库换地址 | 接入层只给账本里出现过的仓库换限时下载地址。拿着这个接口不能让接入层带着平台令牌去任意仓库取代码 | `internal/ingress/archive.go`（`repoRegistered`） |
| 不透露仓库是否存在 | 账本里没有的仓库和平台上不存在的仓库，接入层回同一句 404 | `internal/ingress/archive.go`（`repoRegistered`） |
| 仓库名不能拼进别的地方 | `repo` 必须是「所有者/仓库」两段普通名字，两段里不能有路径分隔符，也不能是 `.` 或 `..`。仓库名会被拼进托管平台的接口路径，这样它就落不到别的仓库的接口上 | `internal/ingress/forge.go`（`repoParts`、`plainName`）、`internal/ingress/source_direct.go`（`plainRepoName` 的调用处） |
| 不带着数据库事务等接入层 | 控制面调用接入层时不开着数据库事务，这一次调用最长等 10 秒。查库和记审计是前后几个很短的事务 | `internal/ciapi/handlers_source_direct.go`（`sourceTicket`） |
| 调接入层的出站限制 | 控制面调用接入层的客户端超时是 10 秒，不跟随重定向，不读取环境里的代理设置。令牌只放在 `Authorization` 头里 | `internal/control/dispatch/client.go`（`Client`、`RequestTimeout`） |
| 换地址的次数有上限 | 每条任务最多换 20 次，防止失控的工位把托管平台的限额用光。记审计时在锁里再数一遍 | `internal/ciapi/handlers_source_direct.go`（`sourceTicketLimit`、`recordSourceTicket`） |
| 任务级接口的身份 | 任务级凭据的总开关 `OHPCD_CONTROL_TASK_CREDENTIAL_ENFORCE` 打开时（缺省开），登记为协议 1.3 的工位调用任务级接口必须带只对这一个任务有效的任务级凭据，不能带长期的工位令牌。任务级凭据对应的任务必须与路径里的 `task_id` 一致 | `ohpcd-kernel/control/api/task_credential_auth.go`、`ohpcd-kernel/control/api/routes.go`（路由上的 `taskLevel`）、`ohpcd-kernel/control/config.go`（`TaskCredentialEnforce`） |
| `prod` 环境必须加密 | `OHPCD_WEBHOOK_ENV` 为 `prod` 时，接入层连接托管平台的四项地址都必须是 `https`，平台令牌只在请求头里传输 | `internal/ingress/config.go` |
| 可以整体回退 | 总开关 `OHPCD_CONTROL_SOURCE_DIRECT` 关掉后，所有工位都回到经控制面转发。它比工位组的开关范围大，用来出问题时立即回退 | `ohpcd-kernel/control/config.go` |

出处：上表第三列列出的文件，主要是 `internal/ingress/source_direct.go`、`internal/ingress/server.go`、`internal/ingress/forge.go`、`internal/ingress/archive.go`、`internal/ingress/config.go`、`internal/control/sourcedirect/sourcedirect.go`、`internal/ciapi/handlers_source_direct.go`、`ohpcd-kernel/control/api/task_credential_auth.go`、`ohpcd-kernel/control/api/routes.go`、`internal/control/dispatch/client.go`、`internal/control/dispatch/source_direct.go`、`internal/control/cifeature/audit_events.go`、`ohpcd-kernel/control/config.go`；测试 `internal/ingress/security_test.go`、`internal/ingress/source_direct_test.go`、`internal/ciapi/handlers_source_direct_test.go`、`internal/control/sourcedirect/` 下的测试。

## 8. 已知限制与还没有验证的事项

**功能上的限制**

| 序号 | 限制 | 说明 |
|---|---|---|
| 1 | 接入层在本地目录模式下时，源码直连不生效 | 本地目录模式下没有托管平台可问，接入层一律回答「不知道、不能直连」，控制面据此判为不能直连 |
| 2 | GitHub 企业版不算能直连 | 接入层的 GitHub 接口地址或者 git 地址基址不是公开的 github.com 的写法时，一律回答不能直连。GitHub 企业版的归档地址落在企业自己的主机名上，不在工位的允许名单里 |
| 3 | AtomGit 私有仓库不直连 | 平台不提供带限时凭据的下载地址，这类仓库一律经控制面转发 |
| 4 | 私有仓库只有归档一种取法 | 没有 git 取法 |
| 5 | 总开关只有值恰好是 `0` 才关 | 写成 `false`、`off` 都算开，见 2.1 |
| 6 | `expires_at` 的 5 分钟是上限 | 它是接入层报出的有效期上限，不是 GitHub 给出的准确失效时间，见 3.3 |

**已经在一个公开测试仓库上核对过的**

- AtomGit 与 GitCode 的仓库详情都用布尔键 `public` 表示公开（`private`、`internal` 均为 false），没有名为 `visibility` 的字符串键。接入层另外也认 `private` 布尔值和字符串键 `visibility`；两者都没有时记成「不知道」，当作不能直连。不存在的仓库名也按「不知道」处理。
- 接入层的两个管理接口：`POST /v1/repos/source-direct` 对公开仓库回 200；`POST /v1/repos/source-ticket` 只对 GitHub 上的仓库换限时下载地址，对其它平台的仓库回 400。
- 接入层向托管平台的 git 接口取源码时，把平台令牌以 Basic 形式交给 git（登录名固定用 `oauth2`）；AtomGit 与 GitCode 都接受这种写法，对 Bearer 形式回 401。令牌配置错误时公开仓库同样取不到（401）。

**还没有在真实平台上验证的事项**

| 序号 | 事项 | 现状 |
|---|---|---|
| 1 | GitHub 私有仓库的限时下载地址能不能脱离令牌使用 | 没有对着真实的 GitHub 试过。代码按「能」来写。如果实测发现取不了，私有仓库会一律退回控制面转发，不会取到错的源码，但起不到省带宽的作用 |
| 2 | 换限时下载地址接口的成功应答，以及 502、503、429 三个分支 | 只有用模拟接入层的测试，没有在真实环境里走过 |
| 3 | 配置平台令牌之后经接入层取源码包（公开仓库与私有仓库），以及私有仓库的识别结果 | 只有用模拟接入层的测试 |
| 4 | AtomGit 公开仓库用 git 取源码 | 没有在真实的鸿蒙电脑上试过 |
| 5 | GitHub 归档下载有没有限流、按什么维度计 | 没有核实 |
| 6 | GitHub 企业版归档下载跳转到哪个域名 | 没有核实，也没有企业版环境可测 |
| 7 | 认领应答里的 `source` 对象 | 没有在真实环境里看到过（接入层在本地目录模式下时，认领应答里不会出现）。它的写法有用模拟接入层的测试覆盖 |

**部署时要注意的事**

- 先部署接入层，再部署控制面。顺序反了也不会出错：控制面的刷新循环会从旧的接入层得到 404，记为刷新失败并保留旧答案，日志里有告警。
- 不加任何环境变量也能运行：总开关缺省是开，但每个工位组的开关缺省是关，所以部署后的行为与没有这个功能时相同，直到有人打开某个组的开关。

依据：`internal/ingress/source_direct.go`（`sourceDirectFor`）、`internal/control/sourcedirect/sourcedirect.go`（`Decide`）。

## 9. 与工位程序协议文档的对应关系

工位程序协议文档是 `ohpcd-runner/protocol/PROTOCOL.md`。下表指出本文各节对应的章节名，章节里的内容以协议文档为准。章节名按协议文档的现行版本写出。

| 本文的节 | 协议文档里对应的章节 |
|---|---|
| 第 1 节（这是什么、生效条件） | 文档开头修订说明里「12-09（稍后）」的一条；「3.23 源码直连（12-09 增，协议次版本 1.2；只增加不修改）」的开头 |
| 第 4 节（认领应答里的 `source`） | 3.23 下的小节「认领应答里的 `source`」。认领接口本身见「3.2 认领 `POST /v1/runners/claim`（鉴权：工位令牌）」 |
| 第 4.3 节（两种取法） | 3.23 下的小节「两种取法」 |
| 第 5 节（换限时下载地址） | 3.23 下的小节「换取限时下载地址 `POST /v1/runners/tasks/{task_id}/source-ticket`（任务级凭据 + fencing 头）」 |
| 取不到时的处理 | 3.23 下的小节「直连取不到时」 |
| 第 6 节（`/result` 里的 `source`） | 3.23 下的小节「`/result` 里的 `source`」。接口本身见「3.7 结果 `POST /v1/runners/tasks/{task_id}/result`（工位令牌 + fencing 头）」 |
| 第 7 节（安全） | 3.23 下的小节「凭据与地址的保密」；「5. Runner 侧必须做到」的第 18、19 条 |
| 退回转发时用的接口 | 「3.15 取源码 `GET /v1/runners/tasks/{task_id}/source/archive`（12-07 增；工位令牌 + fencing 头）」 |
| 第 5.2 节（任务级凭据） | 「3.24 按任务的短期凭据与身份通道（12-10 增，协议 1.3）」 |
| 控制面接口的应答格式 | 「2. 传输与信封」 |

换限时下载地址接口的几处细节，代码的行为如下表（与协议文档 3.23 一致）：

| 项 | 代码的行为 |
|---|---|
| 401 的错误码 | `auth_required`、`auth_invalid_token`、`auth_token_expired`、`auth_token_revoked`、`task_credential_mismatch`、`worker_token_not_allowed`，见 5.4 |
| 带的凭据 | 登记为协议 1.3 的工位必须带任务级凭据，见 5.2 |
| 错误码 | 401；409 `fencing_conflict`、`source_mode_conflict`；422 `validation_error`；429 `source_ticket_limit`；502 `upstream_error`；503 `ingress_not_configured` |
| 工位一侧的允许名单 | 控制面代码里的名单是四个：`github.com`、`codeload.github.com`、`atomgit.com`、`gitcode.com`，见 4.4 |
| `fallback` 的取值 | 控制面给出的一律是 `relay` |
| `provider`、`fallback` | 控制面给出的 `source` 里这两个键都有 |

出处：`ohpcd-runner/protocol/PROTOCOL.md`；对照的代码见第 4 节、第 5 节的出处。
