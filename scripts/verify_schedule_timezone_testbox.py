#!/usr/bin/env python3
"""定时触发按时区判到点（工作流 on: schedule 里的 timezone）真实链路核对——在测试机上跑。

做法（只动一个临时工作流文件，不改配置、不碰真实鸿蒙电脑）：
  选一个至少 6 分钟后的整分钟作为到点时刻（接入层缺省每 5 分钟重读一遍工作流）。在同一个到点时刻旁边放三条 cron，
  只有时区写对的那一条该触发：
    a. 上海时间在那一分钟的「分 时」，timezone: Asia/Shanghai   → 必须在到点那一刻触发
    b. 那一分钟 UTC 钟面上的「分 时」，timezone: Asia/Shanghai    → 上海的钟面要到 16 小时后才是这个时间；现在触发 = 没按时区判
    c. 到点后一分钟的 UTC 钟面，timezone 写成不可用的名字         → 不生效；到点后一分钟触发 = 悄悄按 UTC 跑了
  等接入层的定时器到点：账本里出现这条投递 → 控制面建出构建 → 作业在 Linux 工位上跑完；收尾删掉临时工作流。

用法（本机把这个文件传到测试机的 /tmp 之后；机器专用的取值放在一个环境文件里，先导入它再运行）：
    set -a; . <环境文件>; set +a
    cd /tmp && nohup python3 -I /tmp/verify_schedule_timezone_testbox.py > /tmp/xxx.out 2>&1 &
    LEAD 是到点时刻至少在多少秒之后（缺省 360）；WAIT 是到点之后最多再等多少秒（缺省 240）。
    环境文件里要有这八项，都不设缺省值；缺任何一项，脚本在动任何文件之前停下（打印一行 SCHEDULE_TZ_VERIFY_ABORT，退出码 2）：
        OHPCD_VERIFY_CONTROL_URL    控制面地址：只写协议 + 主机（可带端口）；是 http 时主机必须是回环地址，否则用 https
        OHPCD_VERIFY_ENGINE_DB      接入层账本库（SQLite 文件）的路径，以只读方式打开
        OHPCD_VERIFY_REPO_DIR       测试仓目录
        OHPCD_VERIFY_REPO           测试仓的名字（账本里投递记的 repo）
        OHPCD_VERIFY_LINUX_WORKER   Linux 工位的主机名
        OHPCD_VERIFY_SECRETS_ENV    放登录令牌密钥（JWT_SECRET）的环境文件
        OHPCD_VERIFY_CONTROL_ENV    控制面的环境文件（管理员名单取自这里）
        OHPCD_VERIFY_ENGINE_UNIT    接入层的系统单元名（取最近的日志用）
    账本库的文件不存在时，脚本同样在动任何文件、连接任何服务之前停下（打印一行 SCHEDULE_TZ_VERIFY_ABORT，退出码 2）。
    放下临时工作流以后读账本库出错时（例如库文件损坏、表不存在、被锁住），脚本会收走临时工作流后停下（打印一行 SCHEDULE_TZ_VERIFY_ABORT，汇总里 aborted=1，退出码 1）。
    登录令牌在进程内签发，不打印；汇总一行是 SCHEDULE_TZ_VERIFY_SUMMARY，最后一行是 SCHEDULE_TZ_VERIFY_DONE。
"""
import base64
import hashlib
import hmac
import ipaddress
import json
import os
import shlex
import sqlite3
import sys
import time
import urllib.error
import urllib.parse
import urllib.request
from datetime import datetime, timedelta, timezone
from zoneinfo import ZoneInfo


# ── 机器专用的取值：八项都由环境变量给出，不设缺省值；缺任何一项就在动任何文件之前停下 ──
def stop(message):
    print("SCHEDULE_TZ_VERIFY_ABORT " + message, flush=True)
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
WF = ".github/workflows/zz-schedule-tz-smoke.yml"
ZONE = "Asia/Shanghai"
BAD_ZONE = "Mars/Olympus"
LEAD = int(os.environ.get("LEAD", "360"))  # 到点时刻至少在多少秒之后（要盖过一个刷新间隔 + 一轮扫描）
WAIT = int(os.environ.get("WAIT", "240"))  # 到点之后最多再等多少秒

now_min = int(time.time()) // 60 * 60
target = now_min + ((LEAD + 59) // 60) * 60
target_utc = datetime.fromtimestamp(target, timezone.utc)
sh = target_utc.astimezone(ZoneInfo(ZONE))
CRON_A = f"{sh.minute} {sh.hour} * * *"   # 到点那一刻上海的钟面
CRON_B = f"{target_utc.minute} {target_utc.hour} * * *"  # 到点那一刻 UTC 的钟面
next_utc = target_utc + timedelta(minutes=1)
CRON_C = f"{next_utc.minute} {next_utc.hour} * * *"  # 到点后一分钟 UTC 的钟面
STAMP = target_utc.strftime("%Y%m%d%H%M")
WORKFLOW = """name: Schedule timezone smoke

on:
  schedule:
    - cron: "%s"
      timezone: %s
    - cron: "%s"
      timezone: %s
    - cron: "%s"
      timezone: %s

permissions: {}

jobs:
  tick:
    name: Tick
    runs-on: [self-hosted, linux]
    timeout-minutes: 5
    steps:
      - name: Event
        run: echo "expr schedule=${{ github.event.schedule }}"
""" % (CRON_A, ZONE, CRON_B, ZONE, CRON_C, BAD_ZONE)
results = []
wf_path = os.path.join(REPO_DIR, WF)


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
                           "exp": now + 1800, "jti": "schedule-tz-verify"}).encode())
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
    打印一行 SCHEDULE_TZ_VERIFY_ABORT，收走临时工作流后中止。"""
    con = None
    try:
        con = sqlite3.connect(DB, uri=True, timeout=10)
        con.row_factory = sqlite3.Row
        return [dict(r) for r in con.execute(sql, args).fetchall()]
    except sqlite3.Error as exc:
        print(f"SCHEDULE_TZ_VERIFY_ABORT 读账本库出错（{type(exc).__name__}：{exc}）", flush=True)
        finish(aborted=True)
    finally:
        if con is not None:
            con.close()


def mine(since):
    """这个工作流自 since 以来的定时触发投递（三条 cron 各自算）；payload 解析不了或不是 JSON 对象的跳过。"""
    out = []
    for row in rows("select delivery_id, repo, state, reason, payload, created_at from deliveries"
                    " where source = 'schedule' and repo = ? and created_at >= ? order by delivery_id", (REPO, since)):
        try:
            payload = json.loads(row["payload"] or "{}")
        except ValueError:
            payload = {}
        if isinstance(payload, dict) and payload.get("workflow") == WF:
            row["cron"] = payload.get("schedule")
            out.append(row)
    return out


def remove_workflow():
    if os.path.isfile(wf_path):
        with open(wf_path, encoding="utf-8") as f:
            if f.read() == WORKFLOW:
                os.remove(wf_path)
                info("收尾", f"已删除临时工作流 {wf_path}")


def finish(aborted=False):
    remove_workflow()
    failed = [n for n, ok in results if not ok]
    print(f"SCHEDULE_TZ_VERIFY_SUMMARY pass={len(results) - len(failed)} fail={len(failed)} aborted={int(aborted)}")
    print("SCHEDULE_TZ_VERIFY_DONE")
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
online = [(w.get("hostname"), w.get("os")) for w in workers if w.get("online")]
info("在线工位", online)
if not any(host == LINUX_WORKER for host, _ in online):
    print("SCHEDULE_TZ_VERIFY_ABORT Linux 工位不在线")
    finish(aborted=True)

info("到点时刻", {"utc": target_utc.strftime("%Y-%m-%d %H:%M"), ZONE: sh.strftime("%Y-%m-%d %H:%M"),
                 "cron_a": CRON_A, "cron_b": CRON_B, "cron_c": CRON_C, "还要等秒": target - int(time.time())})
if len({CRON_A, CRON_B, CRON_C}) != 3:
    print("SCHEDULE_TZ_VERIFY_ABORT 三条 cron 里有撞成同一个钟面的")
    finish(aborted=True)
wf_dir = os.path.join(REPO_DIR, ".github/workflows")
if not os.path.isdir(wf_dir):
    print("SCHEDULE_TZ_VERIFY_ABORT 测试仓目录里没有 .github/workflows 目录")
    finish(aborted=True)
if os.path.exists(wf_path):
    with open(wf_path, encoding="utf-8") as f:
        if f.read() != WORKFLOW:
            print(f"SCHEDULE_TZ_VERIFY_ABORT {wf_path} 已存在且不是本脚本放的，不覆盖")
            finish(aborted=True)
else:
    st = os.stat(wf_dir)
    with open(wf_path, "w", encoding="utf-8", newline="\n") as f:
        f.write(WORKFLOW)
    os.chown(wf_path, st.st_uid, st.st_gid)
    os.chmod(wf_path, 0o644)
    info("准备", f"已放临时工作流 {wf_path}（作业只派给 Linux 工位）")

# ── 1. 等到点：账本里出现这个工作流的定时触发投递 ─────────────────────────────
deadline = target + WAIT
fired = []
while True:
    fired = mine(started)
    if any(d["delivery_id"].endswith("-" + STAMP) for d in fired) or time.time() > deadline:
        break
    time.sleep(5)
if not fired:
    info("接入层最近的日志", os.popen("journalctl -u " + shlex.quote(ENGINE_UNIT) + " --since '20 min ago' --no-pager -o cat"
                                   " | grep -v 'GET /healthz' | tail -12").read())
expect(f"到点那一刻（UTC {STAMP}）账本里有这个工作流的定时触发投递（到点后最多等了 {WAIT} 秒）",
       any(d["delivery_id"].endswith("-" + STAMP) for d in fired), [(d["delivery_id"], d["cron"]) for d in fired])
expect("到点那一刻只触发了 1 条", len([d for d in fired if d["delivery_id"].endswith("-" + STAMP)]) == 1,
       [(d["delivery_id"], d["cron"]) for d in fired])
expect("触发的是按上海钟面写的那条 cron", sorted(d["cron"] for d in fired if d["delivery_id"].endswith("-" + STAMP)) == [CRON_A],
       [(d["delivery_id"], d["cron"]) for d in fired])
first = next((d for d in fired if d["delivery_id"].endswith("-" + STAMP)), None)
if first is None:
    finish(aborted=True)
# 另外两条要是走了错路，会在到点那一刻（b：没按时区判）或到点后一分钟（c：悄悄按 UTC）触发；过了那一刻再查
time.sleep(max(0, target + 100 - time.time()))
fired = mine(started)
expect("同一个时区里按 UTC 钟面写的那条没有在到点那一刻触发（触发了 = 没按时区判）", not [d for d in fired if d["cron"] == CRON_B],
       [(d["delivery_id"], d["cron"]) for d in fired])
expect("时区名不可用的那条没有触发（触发了 = 悄悄按 UTC 跑了）", not [d for d in fired if d["cron"] == CRON_C],
       [(d["delivery_id"], d["cron"]) for d in fired])
info("这条投递", {k: first[k] for k in ("delivery_id", "state", "reason", "created_at")})
expect("投递编号以 schedule- 开头，末尾是到点的 UTC 时刻（不是上海的钟面）",
       first["delivery_id"].startswith("schedule-") and first["delivery_id"].endswith("-" + STAMP)
       and not first["delivery_id"].endswith(sh.strftime("%Y%m%d%H%M")), first["delivery_id"])
expect("投递已交给控制面（submitted）", first["state"] == "submitted", (first["state"], first["reason"]))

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
    if (run or {}).get("status") == "completed" or time.time() > deadline + 300:
        break
    time.sleep(3)
info("构建", {k: run.get(k) for k in ("run_number", "status", "conclusion", "event_name", "workflow_name", "workflow_path",
                                       "display_title", "actor", "created_by")})
expect("构建的事件名是 schedule，跑的是声明了 schedule 的那个工作流文件",
       run.get("event_name") == "schedule" and run.get("workflow_path") == WF and run.get("workflow_name") == "Schedule timezone smoke",
       (run.get("event_name"), run.get("workflow_path"), run.get("workflow_name"), code, message))
expect("构建已结束并且成功", run.get("status") == "completed" and run.get("conclusion") == "success",
       (run.get("status"), run.get("conclusion"), run.get("error")))
expect("定时触发的构建没有触发人：actor 为空，创建人是接入层的服务账号",
       run.get("actor") is None and run.get("triggering_actor") is None and run.get("created_by") == "service:ingress",
       (run.get("actor"), run.get("triggering_actor"), run.get("created_by")))

# ── 3. 作业：在 Linux 工位上跑；日志里取到的 github.event.schedule 是触发的那条 cron ──
jobs = run.get("jobs") or []
expect("构建有 1 个作业「Tick」，结论成功", len(jobs) == 1 and jobs[0].get("conclusion") == "success",
       [(j.get("name"), j.get("status"), j.get("conclusion"), j.get("error")) for j in jobs])
lines = []
if jobs:
    task_id = jobs[0].get("task_id")
    status, events, code, _ = api("GET", f"/v1/audit/tasks/{task_id}/events?limit=200", tok) if task_id else (0, None, None, None)
    expect("任务轨迹里记着执行它的工位是 Linux 工位", status == 200 and LINUX_WORKER in json.dumps(events, ensure_ascii=False),
           f"{status} {code}")
    _, body = call("GET", f"/v1/runs/{run_id}/jobs/{jobs[0]['job_id']}/log", tok)
    for line in (body or b"").decode("utf-8", "replace").splitlines():
        try:
            rec = json.loads(line)
        except ValueError:
            continue
        if rec.get("kind") == "out":
            lines += base64.b64decode(rec.get("data", "")).decode("utf-8", "replace").split("\n")
info("作业日志（输出行）", [ln for ln in lines if ln.strip()][:12])
expect("日志里 github.event.schedule 是按上海钟面写的那条 cron", any(ln.strip() == "expr schedule=" + CRON_A for ln in lines),
       [ln for ln in lines if "schedule=" in ln])
finish()
