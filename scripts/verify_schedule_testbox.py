#!/usr/bin/env python3
"""定时触发（工作流 on: schedule）真实链路核对——在测试机上跑。

做什么（只动一个临时工作流文件，不改配置、不碰真实鸿蒙电脑）：
  1. 在测试仓目录放一个临时的定时触发工作流（cron 每 5 分钟，作业只派给 Linux 工位）；
  2. 等接入层的定时器到点：账本里出现 source=schedule 的投递 → 控制面建出构建 → 作业跑完；
  3. 核对投递、构建、作业日志（github.event.schedule 取到的是触发的 cron）、执行作业的是 Linux 工位；
  4. 收尾：删掉临时工作流（CHECK_REMOVAL=1 时再等一轮，确认删掉之后不再触发）。

用法（测试机）：机器专用的取值放在一个环境文件里，先导入它再运行：
    set -a; . <环境文件>; set +a
    python3 -I verify_schedule_testbox.py                # 最多等 11 分钟（覆盖一个刷新间隔 + 一个 cron 周期）
    WAIT=900 CHECK_REMOVAL=1 python3 -I verify_schedule_testbox.py
环境文件里要有这八项，都不设缺省值；缺任何一项，脚本在动任何文件之前停下（打印一行 SCHEDULE_VERIFY_ABORT，退出码 2）：
    OHPCD_VERIFY_CONTROL_URL    控制面地址：只写协议 + 主机（可带端口）；是 http 时主机必须是回环地址，否则用 https
    OHPCD_VERIFY_ENGINE_DB      接入层账本库（SQLite 文件）的路径，以只读方式打开
    OHPCD_VERIFY_REPO_DIR       测试仓目录
    OHPCD_VERIFY_REPO           测试仓的名字（账本里投递记的 repo）
    OHPCD_VERIFY_LINUX_WORKER   Linux 工位的主机名
    OHPCD_VERIFY_SECRETS_ENV    放登录令牌密钥（JWT_SECRET）的环境文件
    OHPCD_VERIFY_CONTROL_ENV    控制面的环境文件（管理员名单取自这里）
    OHPCD_VERIFY_ENGINE_UNIT    接入层的系统单元名（取最近的日志用）
账本库的文件不存在时，脚本同样在动任何文件、连接任何服务之前停下（打印一行 SCHEDULE_VERIFY_ABORT，退出码 2）。
放下临时工作流以后读账本库出错时（例如库文件损坏、表不存在、被锁住），脚本会收走临时工作流后停下（打印一行 SCHEDULE_VERIFY_ABORT，汇总里 aborted=1，退出码 1）。
登录令牌在进程内签发，不打印；汇总一行是 SCHEDULE_VERIFY_SUMMARY，最后一行是 SCHEDULE_VERIFY_DONE。
"""
import base64
import hashlib
import hmac
import ipaddress
import json
import os
import shlex
import shutil
import sqlite3
import sys
import time
import urllib.error
import urllib.parse
import urllib.request
from datetime import datetime, timezone


# ── 机器专用的取值：八项都由环境变量给出，不设缺省值；缺任何一项就在动任何文件之前停下 ──
def stop(message):
    print("SCHEDULE_VERIFY_ABORT " + message, flush=True)
    sys.exit(2)


ENV_NAMES = ("OHPCD_VERIFY_CONTROL_URL", "OHPCD_VERIFY_ENGINE_DB", "OHPCD_VERIFY_REPO_DIR", "OHPCD_VERIFY_REPO",
             "OHPCD_VERIFY_LINUX_WORKER", "OHPCD_VERIFY_SECRETS_ENV", "OHPCD_VERIFY_CONTROL_ENV",
             "OHPCD_VERIFY_ENGINE_UNIT")
missing = [name for name in ENV_NAMES if not os.environ.get(name)]
if missing:
    stop("缺少环境变量：" + " ".join(missing))
CONTROL_URL = os.environ["OHPCD_VERIFY_CONTROL_URL"]
DB_PATH = os.environ["OHPCD_VERIFY_ENGINE_DB"]
REPO_DIR = os.environ["OHPCD_VERIFY_REPO_DIR"]
REPO = os.environ["OHPCD_VERIFY_REPO"]
LINUX_WORKER = os.environ["OHPCD_VERIFY_LINUX_WORKER"]
SECRETS_ENV = os.environ["OHPCD_VERIFY_SECRETS_ENV"]
CONTROL_ENV = os.environ["OHPCD_VERIFY_CONTROL_ENV"]
ENGINE_UNIT = os.environ["OHPCD_VERIFY_ENGINE_UNIT"]

# 脚本带着登录令牌调用控制面，令牌不能经明文网络发出去：地址只许协议 + 主机（可带端口），http 时主机必须是回环地址。
try:
    parts = urllib.parse.urlsplit(CONTROL_URL)
    host = parts.hostname
    ok = (parts.scheme in ("http", "https") and bool(host)
          and parts.username is None and parts.password is None
          and parts.path in ("", "/") and parts.query == "" and parts.fragment == "")
    if ok and parts.scheme == "http":
        ok = host == "localhost" or ipaddress.ip_address(host).is_loopback
except ValueError:
    ok = False
if not ok:
    stop("OHPCD_VERIFY_CONTROL_URL 必须是回环地址或 https 地址")
# 账本库的文件不存在时同样在动任何文件、连接任何服务之前停下（只做一次 stat，不打开它）。
if not os.path.isfile(DB_PATH):
    stop("OHPCD_VERIFY_ENGINE_DB 指向的文件不存在")
CONTROL = CONTROL_URL.rstrip("/")
# 路径里的 ?、#、% 在连接串里有特殊含义：拼进 URI 之前做百分号编码（斜杠保留不编码）。
DB = "file:" + urllib.parse.quote(DB_PATH) + "?mode=ro"
WF = ".github/workflows/zz-schedule-smoke.yml"
CRON = "*/5 * * * *"
WAIT = int(os.environ.get("WAIT", "660"))
CHECK_REMOVAL = os.environ.get("CHECK_REMOVAL") == "1"
WORKFLOW = """name: Schedule smoke

on:
  schedule:
    - cron: "%s"

permissions: {}

jobs:
  tick:
    name: Tick
    runs-on: [self-hosted, linux]
    timeout-minutes: 5
    steps:
      - name: Event
        run: |
          echo "env event_name=${GITHUB_EVENT_NAME:-unset}"
          echo "env ref=${GITHUB_REF:-unset}"
          echo "expr event_name=${{ github.event_name }}"
          echo "expr schedule=${{ github.event.schedule }}"
""" % CRON
results = []
wf_path = os.path.join(REPO_DIR, WF)
placed = False


def env_value(path, name):
    with open(path, encoding="utf-8") as f:
        for line in f:
            if line.startswith(name + "="):
                return line.split("=", 1)[1].strip().strip('"').strip("'")
    return None


def b64(data):
    return base64.urlsafe_b64encode(data).rstrip(b"=").decode()


def mint(secret, username):
    now = int(time.time())
    head = b64(b'{"alg":"HS256","typ":"JWT"}')
    body = b64(json.dumps({"sub": username, "username": username, "role": "user", "iat": now,
                           "exp": now + 900, "jti": "schedule-verify"}).encode())
    sig = hmac.new(secret.encode(), f"{head}.{body}".encode(), hashlib.sha256).digest()
    return f"{head}.{body}.{b64(sig)}"


def call(method, path, token=None):
    req = urllib.request.Request(CONTROL + path, method=method)
    req.add_header("Accept", "application/json")
    if token:
        req.add_header("Authorization", "Bearer " + token)
    try:
        with urllib.request.urlopen(req, timeout=30) as resp:
            return resp.status, resp.read()
    except urllib.error.HTTPError as exc:
        return exc.code, exc.read()


def api(method, path, token=None):
    status, body = call(method, path, token)
    try:
        parsed = json.loads(body.decode("utf-8")) if body else None
    except ValueError:
        parsed = None
    data = parsed.get("data") if isinstance(parsed, dict) else None
    error = parsed.get("error") if isinstance(parsed, dict) else None
    return status, data, (error or {}).get("code"), (error or {}).get("message")


def expect(name, cond, detail=""):
    results.append((name, bool(cond)))
    print(("PASS " if cond else "FAIL ") + name + ((" | " + str(detail)) if detail != "" else ""), flush=True)


def info(name, detail):
    print("INFO " + name + " | " + str(detail), flush=True)


def rows(sql, args=()):
    """读账本库出错时（连接或查询抛 sqlite3.Error，例如库文件损坏、表不存在、被锁住）不让异常带着 Traceback 冒出来：
    打印一行 SCHEDULE_VERIFY_ABORT，收走临时工作流后中止。"""
    con = None
    try:
        con = sqlite3.connect(DB, uri=True, timeout=10)
        con.row_factory = sqlite3.Row
        return [dict(r) for r in con.execute(sql, args).fetchall()]
    except sqlite3.Error as exc:
        print(f"SCHEDULE_VERIFY_ABORT 读账本库出错（{type(exc).__name__}：{exc}）", flush=True)
        finish(aborted=True)
    finally:
        if con is not None:
            con.close()


def own_schedule_rows(since=None):
    """这个仓库里由本脚本放的临时工作流（WF）定时触发的投递：只留 payload 里 workflow 等于 WF 的，解析不了的跳过。
    since 给了的话只取 created_at 不早于它的投递（脚本开始以后才出现的）：等这次的定时触发投递时用，取到的第一条就是这次触发的。
    同一个测试仓里还会有别的脚本放的定时工作流（在任意分钟到点），所以等这次的投递、数触发间隔、看删掉之后还触不触发都只看这些行。"""
    sql = ("select delivery_id, repo, event_name, source, event_header, head_sha, state, reason, attempts, payload,"
           " created_at from deliveries where source = 'schedule' and repo = ?")
    args = [REPO]
    if since is not None:
        sql += " and created_at >= ?"
        args.append(since)
    out = []
    for row in rows(sql + " order by delivery_id", args):
        try:
            payload = json.loads(row["payload"] or "{}")
        except ValueError:
            continue
        if isinstance(payload, dict) and payload.get("workflow") == WF:
            out.append(row)
    return out


def remove_workflow():
    if os.path.exists(wf_path) and os.path.isfile(wf_path):
        with open(wf_path, encoding="utf-8") as f:
            mine = f.read() == WORKFLOW
        if mine:
            os.remove(wf_path)
            info("收尾", f"已删除临时工作流 {wf_path}")


def finish(aborted=False):
    remove_workflow()
    failed = [n for n, ok in results if not ok]
    print(f"SCHEDULE_VERIFY_SUMMARY pass={len(results) - len(failed)} fail={len(failed)} aborted={int(aborted)}")
    print("SCHEDULE_VERIFY_DONE")
    sys.exit(1 if (failed or aborted) else 0)


# ── 0. 登录、工位、放临时工作流 ───────────────────────────────────────────────
started = datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%S")
secret = env_value(SECRETS_ENV, "JWT_SECRET")
# 管理员名单取自 Go 版控制面的环境文件（OHPCD_VERIFY_CONTROL_URL 指向的控制面读的就是这一份）
admins = [a.strip() for a in (env_value(CONTROL_ENV, "OHPCD_CONTROL_ADMIN_USERNAMES") or "").split(",")
          if a.strip()]
tok = mint(secret, admins[0])
_, workers, _, _ = api("GET", "/v1/workers?limit=200", tok)
workers = (workers or {}).get("items", [])
info("在线工位", [(w.get("hostname"), w.get("os")) for w in workers if w.get("online")])

wf_dir = os.path.join(REPO_DIR, ".github/workflows")
if not os.path.isdir(wf_dir):
    print("SCHEDULE_VERIFY_ABORT 测试仓目录里没有 .github/workflows 目录")
    finish(aborted=True)
if os.path.exists(wf_path):
    with open(wf_path, encoding="utf-8") as f:
        if f.read() != WORKFLOW:
            print(f"SCHEDULE_VERIFY_ABORT {wf_path} 已存在且不是本脚本放的，不覆盖")
            finish(aborted=True)
else:
    st = os.stat(wf_dir)
    with open(wf_path, "w", encoding="utf-8", newline="\n") as f:
        f.write(WORKFLOW)
    os.chown(wf_path, st.st_uid, st.st_gid)
    os.chmod(wf_path, 0o644)
    placed = True
    info("准备", f"已放临时工作流 {wf_path}（cron {CRON}，作业只派给 Linux 工位）")

# ── 1. 等账本里出现这次的定时触发投递 ────────────────────────────────────────
deadline = time.time() + WAIT
delivered = []
while True:
    delivered = own_schedule_rows(started)
    if delivered or time.time() > deadline:
        break
    time.sleep(5)
if not delivered:
    info("接入层最近的日志", os.popen("journalctl -u " + shlex.quote(ENGINE_UNIT) + " --since '20 min ago' --no-pager -o cat"
                                   " | grep -v 'GET /healthz' | tail -12").read())
expect(f"到点后账本里出现定时触发的投递（最多等了 {WAIT} 秒）", bool(delivered), len(delivered))
if not delivered:
    finish(aborted=True)
first = delivered[0]
info("第一条定时触发投递", {k: first[k] for k in ("delivery_id", "event_name", "state", "reason", "attempts", "created_at")})
expect("投递的来源、事件头、事件名三列都是 schedule",
       first["source"] == first["event_header"] == first["event_name"] == "schedule", first)
expect("投递记的仓库是测试仓", first["repo"] == REPO, first["repo"])
expect("投递已交给控制面（submitted）", first["state"] == "submitted", (first["state"], first["reason"]))
payload = json.loads(first["payload"] or "{}")
ref = payload.get("ref") or ""
expect("载荷记着默认分支、工作流路径与触发的 cron",
       ref.startswith("refs/heads/") and payload.get("workflow") == WF and payload.get("schedule") == CRON, payload)
stamp = first["delivery_id"].rsplit("-", 1)[-1]
expect("投递编号以 schedule- 开头，末尾是到点的 UTC 时刻，分钟是 5 的整数倍",
       first["delivery_id"].startswith("schedule-") and len(stamp) == 12 and int(stamp[10:12]) % 5 == 0, stamp)

# ── 2. 控制面的构建 ──────────────────────────────────────────────────────────
linked = []
while True:
    linked = rows("select run_id from runs where delivery_id = ?", (first["delivery_id"],))
    if linked or time.time() > deadline:
        break
    time.sleep(3)
expect("账本里这条投递关联到 1 个构建", len(linked) == 1, linked)
if not linked:
    finish(aborted=True)
run_id = linked[0]["run_id"]
run = {}
while True:
    _, run, code, message = api("GET", f"/v1/runs/{run_id}", tok)
    if (run or {}).get("status") == "completed" or time.time() > deadline:
        break
    time.sleep(3)
info("构建", {k: run.get(k) for k in ("run_number", "status", "conclusion", "event_name", "workflow_name", "workflow_path",
                                       "display_title", "head_ref", "ref_name", "created_by", "actor")})
expect("构建的事件名是 schedule", run.get("event_name") == "schedule", (run.get("event_name"), code, message))
expect("构建跑的是声明了 schedule 的那个工作流文件，工作流名取自文件里的 name",
       run.get("workflow_path") == WF and run.get("workflow_name") == "Schedule smoke", (run.get("workflow_path"), run.get("workflow_name")))
branch = ref[len("refs/heads/"):]  # 引用里分支名那一段
expect("构建在默认分支的最新提交上", run.get("head_ref") == ref and run.get("ref_name") == branch
       and run.get("ref_type") == "branch" and run.get("head_sha") == first["head_sha"],
       (run.get("head_ref"), run.get("ref_name"), run.get("ref_type")))
expect("构建已结束并且成功", run.get("status") == "completed" and run.get("conclusion") == "success",
       (run.get("status"), run.get("conclusion"), run.get("error")))
expect("定时触发的构建没有触发人：actor 为空，创建人是接入层的服务账号",
       run.get("actor") is None and run.get("triggering_actor") is None and run.get("created_by") == "service:ingress",
       (run.get("actor"), run.get("triggering_actor"), run.get("created_by")))
expect("构建标题是「定时触发 <工作流>」", (run.get("display_title") or "") == "定时触发 " + WF, run.get("display_title"))

# ── 3. 作业：在 Linux 工位上跑；日志里能取到 github.event.schedule ────────────
jobs = run.get("jobs") or []
expect("构建有 1 个作业「Tick」，结论成功", len(jobs) == 1 and jobs[0].get("conclusion") == "success",
       [(j.get("name"), j.get("status"), j.get("conclusion"), j.get("error")) for j in jobs])
lines = []
if jobs:
    task_id = jobs[0].get("task_id")
    status, events, code, _ = api("GET", f"/v1/audit/tasks/{task_id}/events?limit=200", tok) if task_id else (0, None, None, None)
    text = json.dumps(events, ensure_ascii=False)
    expect("任务轨迹里记着执行它的工位是 Linux 工位", status == 200 and LINUX_WORKER in text, f"{status} {code}")
    _, body = call("GET", f"/v1/runs/{run_id}/jobs/{jobs[0]['job_id']}/log", tok)
    for line in (body or b"").decode("utf-8", "replace").splitlines():
        try:
            rec = json.loads(line)
        except ValueError:
            continue
        if rec.get("kind") == "out":
            lines += base64.b64decode(rec.get("data", "")).decode("utf-8", "replace").split("\n")
info("作业日志（输出行）", [ln for ln in lines if ln.strip()][:20])
expect("日志里缺省环境变量 GITHUB_EVENT_NAME 是 schedule、GITHUB_REF 是默认分支",
       any(ln.strip() == "env event_name=schedule" for ln in lines)
       and any(ln.strip() == "env ref=" + ref for ln in lines))
expect("日志里 github.event_name 是 schedule", any(ln.strip() == "expr event_name=schedule" for ln in lines))
expect("日志里 github.event.schedule 是触发的 cron", any(ln.strip() == "expr schedule=" + CRON for ln in lines),
       [ln for ln in lines if "schedule=" in ln])

# ── 4. 同一条 cron 各次触发至少隔 5 分钟 ─────────────────────────────────────
def minute(stamp_):
    return int(datetime.strptime(stamp_, "%Y%m%d%H%M").replace(tzinfo=timezone.utc).timestamp()) // 60


stamps = sorted(d["delivery_id"].rsplit("-", 1)[-1] for d in own_schedule_rows())
gaps = sorted({minute(b) - minute(a) for a, b in zip(stamps, stamps[1:])})
info("这个工作流定时触发过的时刻（UTC）", stamps)
expect("这个工作流各次触发之间至少隔 5 分钟", all(g >= 5 for g in gaps), gaps)

# ── 5. 可选：删掉临时工作流之后不再触发 ─────────────────────────────────────
if CHECK_REMOVAL:
    remove_workflow()
    # 删掉之后最晚一个刷新间隔（缺省 300 秒）缓存里就没有这个工作流了；从那一分钟起再到点也不该建投递。
    # 往后等过一个到点的分钟（最密 5 分钟一次）和一轮扫描，再查。
    cutoff_min = int((time.time() + 300) // 60) + 1
    time.sleep(max(0, (cutoff_min + 5) * 60 + 100 - time.time()))
    later = [d["delivery_id"] for d in own_schedule_rows()
             if minute(d["delivery_id"].rsplit("-", 1)[-1]) >= cutoff_min]
    info("删掉临时工作流之后这个工作流的定时触发投递（按到点的时刻算）", later)
    expect("删掉临时工作流之后这个工作流不再定时触发", not later, later)
finish()
