# 接入层：事件翻译、端点与可靠性约定

> 本文说明接入层的事件翻译、端点与可靠性约定。实现是 `ohpcd-scheduler ingress`（源码在本仓库的 `internal/ingress/`），
> 部署的做法见发行仓库 `ohpcd` 的 `docs/production.md`，本地开发的做法见[仓库说明](../README.md)。

OHPCD CI 接入层：把代码托管平台（AtomGit、GitHub）的 webhook 翻译成控制面的 run，
再把 run 的结果写回平台的 PR 评论。

## 它解决什么

AtomGit 自带的 Actions 跑不到鸿蒙 PC（它的自托管 Runner 要 Java 8 + Docker）。OHPCD 补的就是
「Actions 服务端」这半边：**同一份 `.github/workflows/*.yml`、同一套 `on:` 触发规则、同样的 run / job /
conclusion 语义**，只是接入方式是 webhook 而不是平台内置。

```
AtomGit / GitHub ──webhook──▶ ohpcd-webhook-engine ──POST /v1/runs──▶ ohpcd-control ──派发──▶ Runner（Linux 工位 / 鸿蒙 PC）
           ▲                        │                                   │
           └──── PR 评论 ◀──────────┘ ◀──────── GET /v1/runs/{id} ─────┘
```

接入层自己不执行任何东西，只做四件事：**验签落库 → 翻译事件 → 建 run → 回写评论**。

| GitHub Actions 里 | 这里 |
|---|---|
| 平台收到 push，按 `on:` 挑 workflow | 接入层取该提交上的全部 workflow，逐个送控制面；触不触发由控制面按 `on:` 判 |
| `GITHUB_SHA` / `GITHUB_REF` / `github.event` | 事件体按 GitHub 形状给（`RunEventBody.raw` 当 `github.event`） |
| Check runs / statuses | 不用（AtomGit 没有这两个接口）；回写只有 PR 评论（一轮触发一条，随状态更新） |
| 「Run workflow」按钮 | `POST /v1/dispatch`（接入层合成 `workflow_dispatch`） |
| concurrency（新提交取消旧的） | 同一 PR 新 run 建立后取消旧 SHA 上没跑完的 run |

## 事件翻译

| `X-GitCode-Event` | 载荷 | → 控制面事件 |
|---|---|---|
| `Push Hook` | `ref=refs/heads/*` | `push`（变更文件取各提交的 added / modified / removed） |
| `Tag Push Hook` | `ref=refs/tags/*` | `push`（`ref` 就是 tag 的 ref，`on: push: tags:` 照常匹配） |
| `Merge Request Hook` | `action=open` | `pull_request` / `opened` |
| | `action=update` 且头 SHA 变了 | `pull_request` / `synchronize` |
| | `action=update` 且头 SHA 没变 | `pull_request` / `edited` |
| | `action=reopen` | `pull_request` / `reopened` |
| | `action=merge` / `close` | `pull_request` / `closed` |
| `Note Hook` | PR 评论正文是 `/rebuild` | 以该 PR 最近一次事件为蓝本重投（只认有写权限的人） |
| 任意 | 删分支 / 删标签、系统 note、机器人评论、其它 action | 忽略，原因记在账本里 |

PR 的写权限按 **PR 作者**查（`collaborators/{username}/permission`），不是按触发人；fork PR、首次贡献者、
查不到权限的 PR 一律交控制面停放 `action_required`（等放行）。

### GitHub 来源

投递地址是 `/webhook/github`，事件名在请求头 `X-GitHub-Event` 里。翻译以后与 AtomGit 的事件是同一个形状，建 run、回写、账本都不分平台。

| `X-GitHub-Event` | 载荷 | → 控制面事件 |
|---|---|---|
| `push` | `ref`、`after` | `push`（`after` 全为 0 是删分支或删标签，忽略）。推送载荷里各提交不带文件表，所以不给变更文件，控制面对 `paths` 过滤放行 |
| `pull_request` | 顶层的 `pull_request`；`action` 转成小写、去掉首尾空白后交上去（`opened`、`synchronize`、`reopened`、`closed`、`edited` 等），哪些动作触发由控制面按 `on.pull_request.types` 判断 | `pull_request` / `<action>`。头提交取 `pull_request.head.sha`；头提交在别的仓库（fork）时记为 fork |
| `issue_comment` | 只认合并请求上的评论（载荷里 `issue.pull_request` 在），正文是 `/rebuild` | 以该 PR 最近一次事件为蓝本重投（只认有写权限的人）。不是合并请求的评论、没有命令的评论、机器人评论都忽略 |
| 其它 | — | 忽略，原因记在账本里 |

PR 的写权限和 `/rebuild` 的权限与上面两段写的相同。仓库全名只认载荷里的 `repository.full_name`。

## 配置（环境变量，前缀 `OHPCD_WEBHOOK_`）

| 变量 | 缺省 | 说明 |
|---|---|---|
| `ENV` | `dev` | `prod` 时缺令牌 / 缺密钥直接拒绝启动 |
| `HOST` / `PORT` | `127.0.0.1` / `8092` | 监听地址（本地启动时用；systemd 单元里写死） |
| `DB_PATH` | `/var/lib/ohpcd-webhook/engine.db` | SQLite：投递账本 + run 回写台账 |
| `LOG_LEVEL` | `INFO` | 引擎自己的日志（写 stderr 带时间戳，systemd 收进 journal） |
| `CONTROL_BASE_URL` | `http://127.0.0.1:8091` | 控制面：只写协议 + 主机 + 端口（`/v1` 由客户端拼，带了路径拒绝启动） |
| `CONTROL_TOKEN` | — | 控制面的服务令牌（`OHPCD_CONTROL_SERVICE_TOKENS` 里的一枚） |
| `TENANT_ID` | 控制面缺省租户 | |
| `REPO_PROVIDER` | `atomgit` | 仓库在控制面登记用的托管平台名；`full_name` 是完整的 `owner/repo`（本地目录模式下填 `local`） |
| `WEBHOOK_SECRET` | 空 = 拒绝一切投递 | 验签密钥，逗号分隔可多把（轮换用） |
| `MAX_BODY_BYTES` | `1048576` | 请求体上限（先看申报长度，超限不读） |
| `WORKFLOW_DIR` | `.github/workflows` | |
| `FORGE_MODE` | `atomgit` | `atomgit` 调平台 API；`local` 仓库是本地目录（测试用） |
| `SOURCES` | 不配置时见说明 | 启用了哪些来源，逗号分隔，只能填 `atomgit`、`github`；没启用的来源，它的投递地址回 404。不配置时：`local` 模式下两个都有；`atomgit` 模式下只有 `atomgit`，配了 `GITHUB_TOKEN` 才有 `github` |
| `ATOMGIT_API_BASE` / `ATOMGIT_TOKEN` | `https://api.atomgit.com/api/v5` / 空 | 平台级令牌只是**兜底**（12-15 起，ADR-009）：处理某个仓库的请求时，接入层先向控制面取这个仓库自己的访问令牌（`GET /v1/forge-token`，缓存 30 秒；由接入仓库的人在门户里填写）；仓库没有自己的令牌、或者没取到时才用这一枚。生产上可以不配 |
| `GITHUB_TOKEN` | 空 | GitHub 的平台级令牌，同样只是**兜底**（12-23 起，ADR-009 的补记）：处理 GitHub 仓库的请求时，接入层同样先取这个仓库自己的访问令牌，规矩与上一行相同。没有显式配置 `SOURCES` 时，配了它才有 `github` 来源；要用 GitHub 而不配它，在 `SOURCES` 里显式写出 `github` |
| `LOCAL_ROOT` / `LOCAL_WRITERS` | — / 空 | local 模式的仓库根目录 / 有写权限的用户名 |
| `LOOPS_ENABLED` | `true` | 后台循环（投递处理 / 结果回写）；测试里关掉手动驱动 |
| `POLL_INTERVAL_SECONDS` | `2.0` | |
| `WRITEBACK_ENABLED` | `true` | |
| `CANCEL_SUPERSEDED` | `true` | 新 run 取消同 PR 旧 SHA 的在途 run |
| `PUBLIC_BASE_URL` | 空 | run 详情页前缀；没配评论里不放链接 |

弱口令 / 示例值 / 太短的密钥在任何环境都拒绝启动（与控制面同一条纪律）。

## HTTP 端点

| 方法 | 路径 | 鉴权 | 说明 |
|---|---|---|---|
| POST | `/webhook/<来源>` | 实例级 webhook 签名或密码 | 验签 → 落库 → 立刻 2xx（`accepted` / `replay`）。来源是配置里启用的平台（`atomgit`、`github`） |
| POST | `/webhook/<来源>/<密钥编号>` | 这个仓库自己的 webhook 密钥签名 | 同上。密钥按编号向控制面查询；仓库停用、到期或者密钥不能用时回 403 `unknown webhook key` |
| GET | `/healthz` | 无 | |
| POST | `/v1/dispatch` | 控制面服务令牌 | 手动触发：`{repo, ref, workflow?, inputs?, actor?, delivery_id?}` → `{delivery_id, head_sha, runs, created, replay?}`；`created` 是真建出来的 run 数（workflow 的 `on:` 里没有 `workflow_dispatch` 时是 0，`runs[i].reason` 说明原因）。`ref` 先校验形状，不像分支、标签或提交号的回 400 |
| GET | `/v1/deliveries?limit=` | 同上 | 投递账本（不含载荷） |
| GET | `/v1/runs?limit=` | 同上 | run 回写台账 |
| POST | `/v1/deliveries/{id}/replay` | 同上 | 把一条投递重新排队 |
| POST | `/v1/runs/{id}/sync` | 同上 | 立刻回写一条 run |
| GET | `/v1/repos/workflows` | 同上 | 读一个仓库某个引用下的工作流文件 |
| GET | `/v1/repos/archive` | 同上 | 取一个仓库某个引用的源码包（`tar.gz` 流） |
| POST | `/v1/repos/source-direct` | 同上 | 问一个仓库能不能让工位直连取源码（见 `source-direct.md` 第 3 节） |
| POST | `/v1/repos/source-ticket` | 同上 | 取 GitHub 私有仓库的限时下载地址（见 `source-direct.md` 第 3 节） |
| POST | `/v1/deliveries/{id}/rerun` | 同上 | 按以前的一条投递新建一次运行 |
| GET | `/v1/reconcile` | 同上 | 对账的状态 |
| POST | `/v1/reconcile` | 同上 | 立刻对一轮账 |

管理接口（`/v1/...`）都先验令牌、后读请求体。

验签：优先 `X-GitCode-Signature-256: sha256=<HMAC-SHA256(密钥, 请求体)>`，其次 `X-GitCode-Token: <密码>`；
两种头都没带、或没配密钥 = 403。`X-GitCode-Delivery` 是幂等键（同一个仓库用同一个 id 重发 = 重投，不重复建 run；
别的仓库先用过同一个 id 不算重发）；没带就按请求体指纹去重。GitHub 来源（`/webhook/github`）只认 `X-Hub-Signature-256: sha256=<HMAC-SHA256(密钥, 请求体)>`：在 GitHub 上配置 webhook 时只有密钥这一种验证方式，AtomGit 的两个请求头在这个地址上带了也不算。密钥表两个来源共用；每仓密钥的地址上，密钥必须属于在同一个平台登记的仓库。投递编号取 `X-GitHub-Delivery`；没带时按请求体指纹去重，指纹前面加上 `github-`。

没配 `OHPCD_WEBHOOK_CONTROL_TOKEN` 时管理端点一律 401（空令牌不放任何人进）。

## 可靠性约定

- **先落库再处理**：HTTP 入口只验签 + 落库；解析、取 workflow、建 run 在后台循环里做。进程重启后没处理完的接着处理。
- **失败按退避重试**：4s、8s … 封顶 5 分钟，12 次后标 `failed`（可用 `replay` 重新排队）。重试不改写事件
  （`update` 事件提交失败，重试那一次还是 `synchronize`）。
- **对方拒绝了请求本身就不重试**：控制面 / 平台回 400、404、410、413、415、422（载荷不合契约、仓库不存在）
  当场标 `failed`；401 / 403（令牌、权限可能被修好）和 408 / 429 照常退避重试。
- **一条坏投递只让它自己失败**：出未预料的错不堵住排在后面的。
- **回写按连续失败时长收手**（一小时），不按次数——控制面重启、平台限流都不该让最终状态那条评论丢掉；
  平台明确拒绝（4xx）试 3 次就收手；控制面说 run 没了（404）立刻收手。
- **晚到的旧事件不建 run**，也不把 PR 的头 SHA 拨回去（`stale_event`）。

## 接真仓之前要先对一遍的字段

标「待实发核实」的地方来自 AtomGit 文档没写全、现网旧代码里也没出现过：

- `collaborators/{username}/permission` 的返回字段名与取值；`pulls/{n}/files` 的条目字段名
- 合并请求 `update` 里区分「新提交」与「改标题 / 打标签」的判据（现在按头 SHA 比）
- 合并请求载荷里有没有 `updated_at`（乱序保护靠它；没有就不拦）
- 仓库全名是 `repository.full_name` 还是 `project.path_with_namespace`（两种都读）
- 打标签时 `after` 是 tag 对象还是提交（annotated tag 时按 ref 取文件可能要换成按提交取）

## 后来补上的与至今没有做的

后来补上的四项：`schedule` 定时触发（按工作流里的 `timezone` 判断到点）、
每仓独立的 webhook 密钥（每把密钥有自己的投递地址）、构建详情页（在门户里）、
漏事件对账（按固定间隔到平台上对一遍各分支与打开着的合并请求的当前提交，账本里没有对应事件的补建一条，见 `reconcile.go`）。

至今没有做的一项：`/rebuild` 触发之后在 PR 里回复一条评论。

## 部署约定

- 服务以非 root 用户在加固沙箱里运行，只监听回环地址，只能单进程。
- 密钥在服务器侧生成，放在服务专用用户可读的配置文件里，注入事件时从配置文件读，不进命令行。
