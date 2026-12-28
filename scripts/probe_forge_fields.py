#!/usr/bin/env python3
"""只读调用托管平台的两个接口，核对它们应答里的键名——docs/ingress.md「接真仓之前要先对一遍的字段」的第一处：
查权限接口返回的字段名与取值、变更文件接口的条目字段名。

做什么（只发 GET 请求；只输出键名和几个候选键的取值）：
  1. 查权限：GET /repos/{所有者}/仓库/collaborators/{用户名}/permission —— --permission-users 里的每个用户各一次。
     输出接口路径、状态码、应答是不是 JSON 对象、顶层有哪些键，以及 permission / permission_level / access_level
     三个候选键里存在的那些的取值；状态码是 404 时照实输出。
  2. 变更文件：GET /repos/{所有者}/仓库/pulls/{编号}/files?per_page=100 —— 给了 --pr 时一次。输出接口路径、状态码、
     应答是不是 JSON 数组、条目数、第一条里有哪些键，以及 filename / path / file_name / new_path 四个候选键里存在的
     那些的取值（最多列前 10 条的）。

用法：
    python3 -I probe_forge_fields.py --api-base <平台接口的基址> --repo <所有者/仓库>
                                        [--permission-users <用户名,用户名,…>] [--pr <编号>] [--timeout <秒>]
    python3 -I probe_forge_fields.py --help
      --api-base          平台接口的基址（协议 + 主机，可带端口和路径前缀），必填
      --repo              仓库，写成 所有者/仓库（多余的斜杠留在仓库名里），必填
      --permission-users  要查权限的用户名，逗号分隔；每个用户调用一次查权限的接口
      --pr                合并请求的编号；给了就调用一次变更文件的接口
      --timeout           每次请求等多少秒（缺省 20）
    --permission-users 与 --pr 至少给一个，否则打印用法、以退出码 2 结束。

运行它需要什么：
  - 一台能访问平台接口的机器（在接入层所在的机器上运行最省事，但不是必须）；
  - 以运行者自己的身份运行，不需要任何本地权限，不读写任何文件；
  - 令牌只从环境变量 OHPCD_PROBE_TOKEN 读，可以不设；不接受从命令行传令牌。查私有仓库、查权限通常要带令牌。
    请求头与接入层发请求的做法一致（internal/ingress/forge.go）：Accept: application/json；令牌非空时
    Authorization: Bearer <令牌>。
  - 只用 Python 标准库，python3 3.7 及以上。

只读的保证：只发 GET；不重试；不跟随任何跳转（3xx 照实报状态码）；不往磁盘写任何东西。
不输出：令牌（打印每一行以前，把这一行里的令牌原文换成「<已隐去>」）、接口基址、应答的原文——只输出键名与几个候选键的取值。
最后一行是 PROBE_FORGE_SUMMARY。
"""
import argparse
import http.client
import json
import os
import re
import sys
import urllib.error
import urllib.parse
import urllib.request

TOKEN = os.environ.get("OHPCD_PROBE_TOKEN", "").strip()  # 令牌只从这里来；没有就不带 Authorization
MAX_BODY = 32 << 20  # 单次应答的读取上限（与接入层的 forgeBodyRead 相同），只防把内存吃光
PERMISSION_KEYS = ("permission", "permission_level", "access_level")
FILE_KEYS = ("filename", "path", "file_name", "new_path")
LISTED_FILES = 10
VALUE_MAX = 200


class Parser(argparse.ArgumentParser):
    """用法出错时也走令牌隐去：参数的取值可能被回显在错误信息里。"""

    def error(self, message):
        if TOKEN:
            message = message.replace(TOKEN, "<已隐去>")
        self.print_usage(sys.stderr)
        self.exit(2, f"{self.prog}: error: {message}\n")


class NoRedirect(urllib.request.HTTPRedirectHandler):
    """不跟随任何跳转：3xx 原样交给调用方——令牌不该跟着跳转送到别的地址去（与接入层同一做法）。"""

    def redirect_request(self, req, fp, code, msg, headers, newurl):
        return None


# ── 输出 ──────────────────────────────────────────────────────────────────
def ctrl(text):
    """控制字符与不可打印的字符写成转义。"""
    return "".join(ch if (ch.isprintable() or ch == " ") else "\\x%02x" % ord(ch) for ch in text)


def emit(line=""):
    """所有输出都经过这里：这一行里要是含有令牌的原文，把那一处换成「<已隐去>」。"""
    if TOKEN:
        line = line.replace(TOKEN, "<已隐去>")
    print(line, flush=True)


def as_text(v):
    if v is None:
        return ""
    return v if isinstance(v, str) else json.dumps(v, ensure_ascii=False)


def show(v):
    s = ctrl(as_text(v))
    return s if len(s) <= VALUE_MAX else s[:VALUE_MAX] + "…"


def key_list(names):
    return "[" + ", ".join(json.dumps(n, ensure_ascii=False) for n in sorted(names, key=str)) + "]"


# ── 参数的规矩（与接入层同一判法）──────────────────────────────────────────
def plain_name(s):
    return s != "" and s not in (".", "..") and re.fullmatch(r"[A-Za-z0-9._-]+", s) is not None


def plain_path(s):
    return s == "" or all(plain_name(seg) for seg in s.split("/"))


def split_repo(repo):
    """仓库名按第一个斜杠拆成 所有者 / 仓库（多余的斜杠留在仓库名里），每一段都得是普通的名字——仓库名会被拼进
    接口路径，带着 ../ 就可能落到别的仓库的接口上（接入层 repoParts 同一规矩）。"""
    owner, _, name = repo.partition("/")
    if name == "" or not plain_path(owner) or not plain_path(name):
        raise ValueError("--repo 要写成 所有者/仓库，每一段只能是字母、数字、. _ -")
    return owner, name


def username_ok(s):
    """能拼进接口路径的用户名（接入层 usernameOK 同一规矩）：空的、. 与 ..、带空白或控制字符、带 / \\ ? # % 的都不行。"""
    if s == "" or s in (".", ".."):
        return False
    return not any(ord(ch) <= 32 or ord(ch) == 127 or ch in "/\\?#%" for ch in s)


def normalize_base(text):
    """接口基址：只收 http / https、带主机，不带用户名密码、查询串、片段；去掉末尾的斜杠，路径前缀保留。"""
    text = text.strip()
    parts = urllib.parse.urlsplit(text)
    if (parts.scheme not in ("http", "https") or not parts.hostname or parts.username is not None
            or parts.password is not None or parts.query or parts.fragment):
        raise ValueError("--api-base 要写成 http(s)://主机[:端口][/路径前缀]，不能带用户名密码、查询串或片段")
    return text.rstrip("/")


def positive_int(text):
    try:
        n = int(text)
    except ValueError:
        raise argparse.ArgumentTypeError("要是一个整数")
    if n < 1:
        raise argparse.ArgumentTypeError("要大于 0")
    return n


def positive_float(text):
    try:
        x = float(text)
    except ValueError:
        raise argparse.ArgumentTypeError("要是一个数")
    if not x > 0:
        raise argparse.ArgumentTypeError("要大于 0")
    return x


# ── 请求 ──────────────────────────────────────────────────────────────────
def fetch(base, path_query, timeout):
    """发一个 GET 请求。→ (状态码, 应答体)；连不上、超时之类给 (None, 错误的类型名)。不重试、不跟随跳转。"""
    req = urllib.request.Request(base + path_query, method="GET")
    req.add_header("Accept", "application/json")
    if TOKEN:
        req.add_header("Authorization", "Bearer " + TOKEN)  # 与接入层同一写法
    opener = urllib.request.build_opener(NoRedirect())
    try:
        with opener.open(req, timeout=timeout) as resp:
            return resp.status, resp.read(MAX_BODY + 1)
    except urllib.error.HTTPError as exc:  # 3xx / 4xx / 5xx 都到这里：状态码照实报（它也是 URLError 的子类，要放前面）
        return exc.code, exc.read(MAX_BODY + 1)
    except urllib.error.URLError as exc:
        reason = exc.reason
        return None, type(reason).__name__ if isinstance(reason, BaseException) else "URLError"
    except (OSError, http.client.HTTPException) as exc:
        return None, type(exc).__name__


def describe(body):
    """应答的概况 → (是什么, 解析出来的 JSON 或 None, 顶层键名列表或 None)。"""
    if len(body) > MAX_BODY:
        body = body[:MAX_BODY]
    if not body:
        return "空应答", None, None
    try:
        v = json.loads(body)
    except ValueError:
        return f"不是 JSON（{len(body)} 字节）", None, None
    if isinstance(v, dict):
        return "JSON 对象", v, sorted(v.keys(), key=str)
    if isinstance(v, list):
        return "JSON 数组", v, None
    return "其它 JSON（" + type(v).__name__ + "）", v, None


def candidates(item, keys):
    found = [(k, item[k]) for k in keys if k in item]
    return "；".join(f"{k}={show(val)}" for k, val in found) if found else "候选键都不在"


def report_permission(status, v):
    if isinstance(v, dict):
        emit("  候选键（permission / permission_level / access_level）：" + candidates(v, PERMISSION_KEYS))
    if status == 404:
        emit("  404：接入层把它当作「不是协作者」（见 internal/ingress/forge.go 的 UserPermission）")


def report_files(v):
    if not isinstance(v, list):
        emit("  应答不是 JSON 数组，没有条目可列")
        return
    items = [x for x in v if isinstance(x, dict)]
    emit(f"  条目数：{len(v)}" + (f"（其中 {len(v) - len(items)} 条不是 JSON 对象）" if len(items) != len(v) else ""))
    if not items:
        return
    emit(f"  第一条的键：{key_list(items[0].keys())}")
    for i, item in enumerate(items[:LISTED_FILES], 1):
        emit(f"    {i}) " + candidates(item, FILE_KEYS))


# ── 入口 ──────────────────────────────────────────────────────────────────
def main(argv=None):
    if hasattr(sys.stdout, "reconfigure"):
        sys.stdout.reconfigure(errors="backslashreplace")
    ap = Parser(prog="probe_forge_fields.py", description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("--api-base", required=True, help="平台接口的基址（协议 + 主机，可带端口和路径前缀）")
    ap.add_argument("--repo", required=True, help="仓库，写成 所有者/仓库")
    ap.add_argument("--permission-users", help="要查权限的用户名，逗号分隔；每个用户调用一次查权限的接口")
    ap.add_argument("--pr", type=positive_int, help="合并请求的编号；给了就调用一次变更文件的接口")
    ap.add_argument("--timeout", type=positive_float, default=20, help="每次请求等多少秒（缺省 20）")
    args = ap.parse_args(argv)

    # 令牌里有换行或非 ASCII 的字符时，组请求头那一步会抛出带原值的异常：发请求之前先拦下
    if TOKEN and not all(33 <= ord(ch) < 127 for ch in TOKEN):
        ap.error("环境变量 OHPCD_PROBE_TOKEN 里有空白、控制字符或非 ASCII 的字符，不像一个令牌")
    users = [u.strip() for u in (args.permission_users or "").split(",") if u.strip()]
    if not users and args.pr is None:
        ap.error("--permission-users 与 --pr 至少给一个")
    try:
        owner, name = split_repo(args.repo.strip())
        base = normalize_base(args.api_base)
    except ValueError as exc:
        ap.error(str(exc))
    bad = [u for u in users if not username_ok(u)]
    if bad:
        ap.error("这些用户名不能拼进接口路径（不能带空白、/ \\ ? # %，不能是 . 或 ..）：" + ", ".join(repr(u) for u in bad))

    calls = [("permission", u) for u in users]
    if args.pr is not None:
        calls.append(("files", args.pr))
    statuses = []
    for n, (kind, val) in enumerate(calls, 1):
        if kind == "permission":
            path = f"/repos/{owner}/{name}/collaborators/{urllib.parse.quote(val, safe='')}/permission"
        else:
            path = f"/repos/{owner}/{name}/pulls/{val}/files?per_page=100"
        status, body = fetch(base, path, args.timeout)
        emit(f"调用 {n}：GET {path}")
        if status is None:
            emit(f"  没有拿到应答（{body}）；不重试")
            statuses.append(None)
            continue
        emit(f"  状态码：{status}")
        if 300 <= status < 400:
            emit("  这是跳转的应答；本脚本不跟随任何跳转")
        what, v, keys = describe(body)
        emit(f"  应答：{what}" + (f"；顶层键：{key_list(keys)}" if keys is not None else ""))
        if kind == "permission":
            report_permission(status, v)
        else:
            report_files(v)
        statuses.append(status)

    got = sum(1 for s in statuses if s is not None)
    codes = ",".join(str(s) for s in statuses if s is not None) or "-"
    emit(f"PROBE_FORGE_SUMMARY calls={len(calls)} answered={got} no_response={len(calls) - got} statuses={codes}"
         f" token={'有' if TOKEN else '无'}")
    return 0 if got == len(calls) else 1


if __name__ == "__main__":
    sys.exit(main())
