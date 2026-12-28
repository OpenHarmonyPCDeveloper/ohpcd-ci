#!/usr/bin/env python3
"""只读查看接入层账本里投递的形状——拿平台发来的真实投递，核对 docs/ingress.md「接真仓之前要先对一遍的字段」里
关于投递形状的几处（合并请求的 update 怎么区分、updated_at 在不在、仓库全名在哪个键、打标签时 after 是什么）。

做什么（只读；先做副本，只在副本上查）：
  1. 原库只以只读方式打开一次，用 sqlite3 的 Connection.backup 完整复制成一份临时副本（与命令行 sqlite3 的 .backup
     效果相同），随后关掉对原库的连接；所有查询都在副本上做；结束时——出错也一样——删掉副本。
  2. 清点：按平台（provider 列）与事件类型（event_header 列）统计条数；按投递编号的类别（schedule- 开头、recon- 开头、
     sha1- 开头、其它）统计条数。
  3. 合并请求的投递：按仓库和合并请求编号分组，组内按时间列出每一条的动作、头提交号、标题变没变、顶层有哪些键、
     object_attributes 里有哪些键（GitHub 的投递列 pull_request 里的键）；都只列键名。再汇总：update 且头提交号与同组
     上一条相同的记录有几条，其中标题变了的、没变的各几条，只在这些记录里出现、头提交号变了的记录里没有出现的键有哪些。
  4. updated_at（AtomGit 在 object_attributes 里，GitHub 在 pull_request 里）：在的有几条、不在的有几条，格式只做粗略
     判断，同一个合并请求有多条记录时是不是每条都不同。
  5. 仓库全名：按事件类型统计 project.path_with_namespace 与 repository.full_name 哪个在，两个都在时相不相同。
  6. 标签推送的投递：列出时间、ref、after、before 与账本里的状态和原因；给了 --tags-from 时，用 git ls-remote --tags
     的结果判断每个 after 是标签对象的编号、提交的编号还是都对不上。

用法：
    python3 -I inspect_ledger_payloads.py --ledger <账本库文件> [--copy-dir <目录>] [--expect-repo <所有者/仓库>]
                                        [--tags-from <公开仓库的 git 地址>] [--limit <n>]
    python3 -I inspect_ledger_payloads.py --help
      --ledger       接入层账本库文件（SQLite），必填
      --copy-dir     放临时副本的目录；不给就用系统临时目录。副本不放在放这个脚本的仓库里
      --expect-repo  只用来标记某一行是不是属于这个仓库
      --tags-from    唯一联网的地方：拿 git ls-remote --tags <地址> 的结果比对标签推送里的 after
      --limit        每张表最多列多少行（缺省 50）；统计数不受它影响
    缺必填参数时打印用法、以退出码 2 结束，不创建任何文件。

运行它需要什么：
  - 一台能读到账本库文件的机器：账本在接入层所在的机器上，通常就在那台机器上运行（接入层运行着也可以做副本）；
  - 以能读账本库文件的用户运行：对原库只要读权限；临时目录或 --copy-dir 里要能写（放副本）；
  - 不需要令牌。只有 --tags-from 联网，机器上要有 git、能访问那个公开仓库；
  - 只用 Python 标准库，python3 3.7 及以上（要用 Connection.backup）。

只读的保证：原库以 mode=ro 打开，只做一次 backup，之后只查副本；不发任何会改动平台或账本的请求；不往脚本所在的目录、
也不往放这个脚本的仓库里写任何东西；副本结束时删掉。
不输出：任何一条投递载荷的原文、投递编号、令牌。仓库名一律换成「仓库 A」「仓库 B」这样的代号，--expect-repo 只用来标记
「是不是期望的仓库」。不输出标题文字，只输出标题变没变。载荷解析不了的只记条数。
最后一行是 LEDGER_PAYLOADS_SUMMARY。
"""
import argparse
import json
import os
import re
import shutil
import sqlite3
import subprocess
import sys
import tempfile
import urllib.parse
from collections import Counter, OrderedDict, defaultdict

ID_PREFIXES = ("schedule-", "recon-", "sha1-")
UPDATE_ACTIONS = ("update", "updated")  # 接入层把两种写法都当 update（internal/ingress/normalize.go）
FULLNAME_CATS = ("只有 project.path_with_namespace", "只有 repository.full_name", "两个都有且相同", "两个都有但不同", "都没有")
ZERO_SHA = re.compile(r"^0+$")
EMPTY = "(空)"
NO_REPO = "（认不出仓库）"

aliases = {}      # 仓库名（小写）→ 代号；out() 用它把每一行里的仓库名换掉
expect_repo = ""  # --expect-repo，小写


class Abort(Exception):
    """运行中的差错：带着原因走到收尾（删副本），再打印。"""


# ── 输出 ──────────────────────────────────────────────────────────────────
def ctrl(text):
    """控制字符与不可打印的字符写成转义：标题、原因里可能带换行或终端控制序列。"""
    return "".join(ch if (ch.isprintable() or ch == " ") else "\\x%02x" % ord(ch) for ch in text)


def out(line=""):
    """所有输出都经过这里：先把这一行里的仓库名换成代号。"""
    for low in sorted(aliases, key=len, reverse=True):
        line = re.sub(re.escape(low), aliases[low], line, flags=re.IGNORECASE)
    print(line, flush=True)


def table(head, rows, limit):
    """一张表：各列用「 | 」隔开；超过 limit 的行不列，报一句还有多少行。"""
    out(" | ".join(head))
    for row in rows[:limit]:
        out(" | ".join(ctrl(str(c)) for c in row))
    if len(rows) > limit:
        out(f"（另有 {len(rows) - limit} 行未列出，--limit 可以调大）")


def key_list(names):
    return "[" + ", ".join(json.dumps(n, ensure_ascii=False) for n in sorted(names, key=str)) + "]"


# ── 读值的几个小工具（与接入层同一规矩）────────────────────────────────────
def as_text(v):
    if v is None:
        return ""
    return v if isinstance(v, str) else json.dumps(v, ensure_ascii=False)


def obj(v):
    return v if isinstance(v, dict) else {}


def first(*vals):
    """按顺序取第一个有的值——与接入层的 or() 同一规矩：None、空串、0 都算没有。"""
    for v in vals:
        if v:
            return v
    return ""


def nonempty(v):
    return isinstance(v, str) and v.strip() != ""


def classify(header):
    """事件头 → push / tag_push / merge_request / note / other，与接入层的 Classify 同一判法。"""
    h = header.lower()
    if "tag push" in h or "tag_push" in h:
        return "tag_push"
    if "push" in h:
        return "push"
    if "merge request" in h or "merge_request" in h:
        return "merge_request"
    if "note" in h or "comment" in h:
        return "note"
    return "other"


def repo_from_payload(p, github):
    """账本的 repo 列为空时，按接入层读仓库的同一顺序从载荷里认仓库；认不出给空串。"""
    if github:
        v = obj(p.get("repository")).get("full_name")
        return v.strip().strip("/") if isinstance(v, str) else ""
    for c in (p.get("project"), p.get("repository"), obj(p.get("object_attributes")).get("target")):
        v = first(obj(c).get("path_with_namespace"), obj(c).get("full_name"))
        if isinstance(v, str) and v.strip():
            return v.strip().strip("/")
    return ""


def updated_format(v):
    """updated_at 的格式，只做粗略判断。"""
    if not isinstance(v, str):
        return "非字符串（" + type(v).__name__ + "）"
    s = v.strip()
    if re.match(r"^\d{4}-\d{2}-\d{2} \d{2}:\d{2}:\d{2}", s):
        return "日期加时间（空格分隔）"
    if re.match(r"^\d{4}-\d{2}-\d{2}T\d{2}:\d{2}:\d{2}", s):
        return "日期加时间（T 分隔，ISO 8601）"
    if re.match(r"^\d{4}-\d{2}-\d{2}$", s):
        return "只有日期"
    if re.match(r"^\d+(\.\d+)?$", s):
        return "纯数字（时间戳？）"
    return "其它"


def letter(i):
    return chr(ord("A") + i) if i < 26 else str(i + 1)


# ── 副本 ──────────────────────────────────────────────────────────────────
def open_ro(path):
    """以只读方式打开一个 SQLite 库（mode=ro）；路径里的空格、?、# 等先转义。"""
    return sqlite3.connect("file:" + urllib.parse.quote(os.path.abspath(path)) + "?mode=ro", uri=True, timeout=10)


def script_repo_root():
    """放这个脚本的仓库的根目录（往上找 .git）；找不到给 None。"""
    d = os.path.dirname(os.path.realpath(__file__))
    while True:
        if os.path.exists(os.path.join(d, ".git")):
            return d
        parent = os.path.dirname(d)
        if parent == d:
            return None
        d = parent


def make_copy(ledger, copy_dir):
    """原库只读打开一次，用 Connection.backup 完整复制到临时目录里的副本。→ (临时目录, 副本路径)。"""
    tmp = tempfile.mkdtemp(prefix="ohpcd-ledger-copy-", dir=copy_dir)
    copy_path = os.path.join(tmp, "ledger.db")
    try:
        src = open_ro(ledger)
        try:
            src.execute("SELECT count(*) FROM sqlite_master")  # 不是 SQLite 库的文件在这里就报错
            dst = sqlite3.connect(copy_path)
            try:
                src.backup(dst)
            finally:
                dst.close()
        finally:
            src.close()
    except BaseException:
        shutil.rmtree(tmp, ignore_errors=True)
        raise
    return tmp, copy_path


# ── 标签比对（唯一联网的地方）────────────────────────────────────────────
def git_ls_remote_tags(url):
    """git ls-remote --tags <地址> 的结果 → (标签编号 → [ref 名], 带 ^{} 的 ref 名集合, 提交编号集合)；失败给 (None, 原因)。
    只跑一次、不重试；不打印地址和 git 的输出。"""
    env = dict(os.environ, GIT_TERMINAL_PROMPT="0")
    try:
        done = subprocess.run(["git", "-c", "credential.helper=", "ls-remote", "--tags", "--", url],
                              capture_output=True, encoding="utf-8", errors="replace", timeout=90, env=env, check=False)
    except FileNotFoundError:
        return None, "机器上没有 git"
    except subprocess.TimeoutExpired:
        return None, "git ls-remote 超时（90 秒）"
    if done.returncode != 0:
        return None, f"git ls-remote 失败（退出码 {done.returncode}）"
    tag_refs, deref, commits = defaultdict(list), set(), set()
    for line in done.stdout.splitlines():
        sha, _, ref = line.partition("\t")
        sha, ref = sha.strip().lower(), ref.strip()
        if not ref.startswith("refs/tags/"):
            continue
        if ref.endswith("^{}"):  # 附注标签指向的提交
            deref.add(ref[:-3])
            commits.add(sha)
        else:
            tag_refs[sha].append(ref)
    return tag_refs, deref, commits


def classify_after(after, remote):
    """标签推送里的 after 是什么：标签对象的编号 / 提交的编号 / 都对不上。"""
    if remote is None:
        return "没比对"
    if not after:
        return "（载荷里没有 after）"
    if ZERO_SHA.match(after):
        return "一串 0（删除标签）"
    tag_refs, deref, commits = remote
    if after in commits:
        return "提交的编号（附注标签指向的提交）"
    refs = tag_refs.get(after, [])
    if refs:
        if any(ref in deref for ref in refs):
            return "标签对象的编号"
        return "提交的编号（轻量标签直接指向提交）"
    return "都对不上"


# ── 只在副本上查：一遍过完所有行，把要用的字段抽出来 ────────────────────────
def collect(copy_path):
    con = open_ro(copy_path)
    try:
        cols = {r[1] for r in con.execute("PRAGMA table_info(deliveries)")}
        if not cols:
            raise Abort("副本里没有 deliveries 表，不像接入层的账本库")
        if not {"event_header", "payload"} <= cols:
            raise Abort("deliveries 表里没有 event_header 或 payload 列")
        wanted = ("delivery_id", "provider", "event_header", "repo", "state", "reason", "created_at", "payload")
        select = ", ".join(c if c in cols else "NULL AS " + c for c in wanted)  # 旧账本没有的列（provider）当空
        con.row_factory = sqlite3.Row
        cur = con.execute("SELECT rowid AS _rowid, " + select + " FROM deliveries ORDER BY created_at, rowid")

        d = {
            "total": 0, "parse_failed": 0, "not_object": 0,
            "by_platform": Counter(),          # (平台, 事件类型) → 条数
            "id_cats": Counter(),              # 投递编号的类别 → 条数
            "fullname": defaultdict(Counter),  # 事件类型 → 仓库全名在哪 → 条数
            "repo_names": {},                  # 仓库名（小写）→ 原样：只用来给代号，不输出
            "top_keys": {}, "obj_keys": {},    # 键集登记：键名元组 → 编号
            "mr": [], "tags": [],
        }

        def note_repo(name):
            name = as_text(name).strip().strip("/")
            if name and name.lower() not in d["repo_names"]:
                d["repo_names"][name.lower()] = name
            return name

        def key_id(registry, keys):
            keys = tuple(sorted(keys, key=str))
            return registry.setdefault(keys, len(registry) + 1)

        for r in cur:
            d["total"] += 1
            header = r["event_header"] or ""
            hkey = header.strip() or EMPTY
            provider = (r["provider"] or "").strip().lower() or EMPTY
            d["by_platform"][(provider, hkey)] += 1
            did = as_text(r["delivery_id"])
            d["id_cats"][next((p for p in ID_PREFIXES if did.startswith(p)), "其它")] += 1
            kind = classify(header)
            github_pr = header.strip().lower() == "pull_request"  # GitHub 的合并请求事件：对象在 pull_request 里
            created = r["created_at"] or ""
            state, reason = r["state"] or "", r["reason"] or ""
            repo_key = note_repo(r["repo"])
            p = None
            try:
                decoded = json.loads(r["payload"])
            except (TypeError, ValueError):
                d["parse_failed"] += 1
            else:
                if isinstance(decoded, dict):
                    p = decoded
                else:
                    d["not_object"] += 1
            if p is None:
                if kind == "tag_push":  # 解析不了的标签推送也列出来，字段写「解析失败」
                    d["tags"].append((created, None, None, None, state, reason, repo_key))
                continue

            # 5. 仓库全名在哪（所有解析得了的投递都算）
            pn = obj(p.get("project")).get("path_with_namespace")
            rn = obj(p.get("repository")).get("full_name")
            has_p, has_r = nonempty(pn), nonempty(rn)
            if has_p and has_r:
                cat = "两个都有且相同" if pn.strip() == rn.strip() else "两个都有但不同"
            elif has_p:
                cat = "只有 project.path_with_namespace"
            elif has_r:
                cat = "只有 repository.full_name"
            else:
                cat = "都没有"
            d["fullname"][hkey][cat] += 1
            note_repo(pn)
            note_repo(rn)
            if not repo_key:
                repo_key = note_repo(repo_from_payload(p, github_pr))

            # 6. 标签推送
            ref = as_text(first(p.get("ref")))
            if kind == "tag_push" or (kind == "push" and ref.startswith("refs/tags/")):
                d["tags"].append((created, ref, as_text(first(p.get("after"))).strip(),
                                  as_text(first(p.get("before"))).strip(), state, reason, repo_key))

            # 3 / 4. 合并请求
            if kind == "merge_request" or github_pr:
                if github_pr:
                    oa = obj(p.get("pull_request"))
                    action, number = p.get("action"), first(p.get("number"), oa.get("number"))
                    head, title, updated = obj(oa.get("head")).get("sha"), oa.get("title"), oa.get("updated_at")
                else:
                    oa = obj(p.get("object_attributes"))
                    action, number = oa.get("action"), first(oa.get("iid"), oa.get("number"))
                    head = first(obj(oa.get("last_commit")).get("id"), oa.get("last_commit_id"))
                    title, updated = oa.get("title"), oa.get("updated_at")
                    src = obj(oa.get("source"))
                    note_repo(first(src.get("path_with_namespace"), src.get("full_name")))
                raw_action = as_text(action).strip()
                d["mr"].append({
                    "created": created, "github": github_pr,
                    "action": raw_action.lower() or "(无)", "raw_action": raw_action or "(无)",
                    "head": as_text(head).strip(), "title": as_text(title),
                    "tkeys": key_id(d["top_keys"], p.keys()),
                    "okeys": key_id(d["obj_keys"], oa.keys()) if oa else 0,
                    "updated": updated, "has_updated": updated is not None and as_text(updated).strip() != "",
                    "repo": repo_key, "number": as_text(number).strip() or "(无编号)",
                })
    finally:
        con.close()
    return d


# ── 打印 ──────────────────────────────────────────────────────────────────
def report(d, args):
    # 代号：账本里出现过的仓库名 + --expect-repo，按名字排序依次叫仓库 A、仓库 B …；哪个代号是哪个仓库不输出
    names = d["repo_names"]
    expect_seen = expect_repo in names
    if expect_repo and not expect_seen:
        names[expect_repo] = expect_repo
    for i, low in enumerate(sorted(names)):
        aliases[low] = "仓库 " + letter(i)

    def repo_label(repo_key):
        """一个仓库的代号；给了 --expect-repo 时带上「是不是期望的仓库」。"""
        label = aliases.get(repo_key.lower(), NO_REPO)
        if not expect_repo:
            return label
        return label + ("（是期望的仓库）" if repo_key.lower() == expect_repo else "（不是期望的仓库）")

    mr, tags, fullname = d["mr"], d["tags"], d["fullname"]
    out(f"账本里共 {d['total']} 条投递；以下查询都只在副本上做")
    if expect_repo:
        out("期望仓库：" + ("账本里出现过" if expect_seen else "账本里没有出现") + f"；仓库代号共 {len(names)} 个")

    out("== 清点：按平台与事件类型 ==")
    rows = sorted(d["by_platform"].items(), key=lambda kv: (-kv[1], kv[0]))
    table(["平台", "事件类型", "条数"], [(k[0], k[1], n) for k, n in rows], args.limit)
    if any(k[0] == EMPTY for k in d["by_platform"]):
        out("平台为（空）的行是不带平台的旧记录，接入层按它配置的缺省平台算。")
    out("== 清点：按投递编号的类别 ==")
    table(["类别", "条数"], [(c, d["id_cats"].get(c, 0)) for c in ID_PREFIXES + ("其它",)], args.limit)

    # 3. 合并请求的投递
    groups = OrderedDict()
    for m in mr:
        groups.setdefault((m["repo"].lower(), m["number"]), []).append(m)

    def group_order(key):
        return (aliases.get(key[0], ""), int(key[1]) if key[1].isdigit() else 1 << 62, key[1])

    top_by_id = {i: set(k) for k, i in d["top_keys"].items()}
    obj_by_id = {i: set(k) for k, i in d["obj_keys"].items()}
    same_total = changed_title = same_title = 0
    keys_same = {"top": set(), "obj": set()}
    keys_changed = {"top": set(), "obj": set()}
    multi_groups = distinct_groups = 0
    dups = []
    listed = 0
    out("== 合并请求的投递（按仓库、编号分组，组内按时间）==")
    for key in sorted(groups, key=group_order):
        rows_ = groups[key]
        # 组内统计：全部记录都算，不管列不列得下
        same = 0
        prev = None
        for m in rows_:
            if prev is None or not (m["head"] and prev["head"]):
                prev = m
                continue
            if m["head"] != prev["head"]:  # 头提交号变了
                keys_changed["top"] |= top_by_id[m["tkeys"]]
                keys_changed["obj"] |= obj_by_id.get(m["okeys"], set())
            elif m["action"] in UPDATE_ACTIONS:  # update 且头提交号与上一条相同
                same += 1
                keys_same["top"] |= top_by_id[m["tkeys"]]
                keys_same["obj"] |= obj_by_id.get(m["okeys"], set())
                if m["title"] != prev["title"]:
                    changed_title += 1
                else:
                    same_title += 1
            prev = m
        same_total += same
        # 4. updated_at 是不是每条都不同
        vals = [as_text(m["updated"]) for m in rows_ if m["has_updated"]]
        if len(vals) >= 2:
            multi_groups += 1
            if len(set(vals)) == len(vals):
                distinct_groups += 1
            else:
                dups.append((repo_label(key[0]), len(vals), len(set(vals))))
        # 列出
        if listed >= args.limit:
            continue
        out(f"{repo_label(key[0])} 合并请求 #{key[1]}：{len(rows_)} 条")
        for n, m in enumerate(rows_, 1):
            if listed >= args.limit:
                break
            listed += 1
            obj_label = "pull_request键" if m["github"] else "object_attributes键"
            okeys = f"O{m['okeys']}" if m["okeys"] else "（无）"
            # 标题是用户内容，文字不输出；只写和组内前一条相比变没变（比较在内存里做），首条没有可比的
            if n == 1:
                title = "标题—（首条）"
            else:
                title = "标题变了" if m["title"] != rows_[n - 2]["title"] else "标题没变"
            out(f"  {n}) {ctrl(m['created'])} | action={ctrl(m['raw_action'])} | 头提交={ctrl(m['head']) or '（无）'}"
                f" | {title} | 顶层键=K{m['tkeys']} | {obj_label}={okeys}")
        out(f"  本组：update 且头提交号与上一条相同 {same} 条")
    if len(mr) - listed > 0:
        out(f"（另有 {len(mr) - listed} 条合并请求投递未列出，--limit 可以调大）")
    if not mr:
        out("没有合并请求的投递")
    for k, i in sorted(d["top_keys"].items(), key=lambda kv: kv[1]):
        out(f"键集 K{i}：{key_list(k)}")
    for k, i in sorted(d["obj_keys"].items(), key=lambda kv: kv[1]):
        out(f"键集 O{i}：{key_list(k)}")
    out(f"合并请求投递汇总：{len(mr)} 条、{len(groups)} 组；update 且头提交号与同组上一条相同的 {same_total} 条"
        f"（标题变了 {changed_title}、没变 {same_title}）；只在这些记录里出现的顶层键：{key_list(keys_same['top'] - keys_changed['top'])}"
        f"；object_attributes / pull_request 里只在这些记录里出现的键：{key_list(keys_same['obj'] - keys_changed['obj'])}")

    # 4. updated_at
    out("== updated_at（合并请求的投递）==")
    present = sum(1 for m in mr if m["has_updated"])
    out(f"在：{present} 条；不在：{len(mr) - present} 条")
    formats = Counter(updated_format(m["updated"]) for m in mr if m["has_updated"])
    out("格式粗判：" + ("；".join(f"{k} {n} 条" for k, n in formats.most_common()) or "没有可判断的"))
    out(f"同一个合并请求有多条带 updated_at 的记录的：{multi_groups} 组，其中每条都不同的 {distinct_groups} 组")
    for label, n, k in dups:
        out(f"  有相同值的：{label}（{n} 条，{k} 个不同的值）")

    # 5. 仓库全名
    out("== 仓库全名：按事件类型 ==")
    rows = [(h, *(fullname[h].get(c, 0) for c in FULLNAME_CATS), sum(fullname[h].values()))
            for h in sorted(fullname)]
    table(["事件类型", *FULLNAME_CATS, "合计"], rows, args.limit)

    # 6. 标签推送
    out("== 标签推送的投递 ==")
    remote = None
    if args.tags_from:
        remote, err = git_ls_remote_tags(args.tags_from)
        if err:
            out(err + "；after 一列都写「没比对」")
            remote = None
        else:
            out(f"git ls-remote --tags 成功：标签 {sum(len(v) for v in remote[0].values())} 个，其中附注标签 {len(remote[1])} 个")
    rows = []
    for created, ref, after, before, state, reason, repo_key in tags:
        if ref is None:
            ref = after = before = "（解析失败）"
            kind_of_after = "—"
        else:
            kind_of_after = classify_after(after, remote)
        rows.append((created, ref or "（无）", after or "（无）", before or "（无）", state or EMPTY, reason or EMPTY,
                     repo_label(repo_key), kind_of_after))
    table(["时间", "ref", "after", "before", "账本里的状态", "原因", "仓库", "after 是"], rows, args.limit)
    if not tags:
        out("没有标签推送的投递")

    if d["parse_failed"] or d["not_object"]:
        out(f"载荷解析失败：{d['parse_failed']} 条；顶层不是对象：{d['not_object']} 条（不输出原文）")
    return same_total


# ── 入口 ──────────────────────────────────────────────────────────────────
def positive_int(text):
    try:
        n = int(text)
    except ValueError:
        raise argparse.ArgumentTypeError("要是一个整数")
    if n < 1:
        raise argparse.ArgumentTypeError("要大于 0")
    return n


def main(argv=None):
    global expect_repo
    if hasattr(sys.stdout, "reconfigure"):
        sys.stdout.reconfigure(errors="backslashreplace")
    ap = argparse.ArgumentParser(prog="inspect_ledger_payloads.py", description=__doc__,
                                 formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("--ledger", required=True, help="接入层账本库文件（SQLite）；只以只读方式打开一次，用来做副本")
    ap.add_argument("--copy-dir", help="放临时副本的目录；不给就用系统临时目录")
    ap.add_argument("--expect-repo", help="所有者/仓库；只用来标记某一行是不是属于这个仓库")
    ap.add_argument("--tags-from", help="公开仓库的 git 地址；用 git ls-remote --tags 的结果比对标签推送里的 after（唯一联网的地方）")
    ap.add_argument("--limit", type=positive_int, default=50, help="每张表最多列多少行（缺省 50）；统计数不受影响")
    args = ap.parse_args(argv)
    expect_repo = (args.expect_repo or "").strip().strip("/").lower()

    copy_dir = None
    if args.copy_dir:
        if not os.path.isdir(args.copy_dir):
            ap.error("--copy-dir 不是一个存在的目录")
        copy_dir = os.path.realpath(args.copy_dir)
        root = script_repo_root()
        try:
            inside = root is not None and os.path.commonpath([root, copy_dir]) == root
        except ValueError:  # 不在同一个盘上，自然也不在仓库里
            inside = False
        if inside:
            ap.error("--copy-dir 不能放在放这个脚本的仓库里")
    if args.tags_from and args.tags_from.startswith("-"):
        ap.error("--tags-from 的地址不能以 - 开头")

    aborted = ""
    tmp = None
    removed = True
    same_total = 0
    d = None
    try:
        try:
            tmp, copy_path = make_copy(args.ledger, copy_dir)
        except sqlite3.Error as exc:
            raise Abort(f"打开账本库或做副本失败：{exc.__class__.__name__}: {exc}")
        d = collect(copy_path)
        same_total = report(d, args)
    except Abort as exc:
        aborted = str(exc)
    except KeyboardInterrupt:
        aborted = "已中断"
    except Exception as exc:  # 未预料的错：副本照样删掉，原因只写类型与说明
        aborted = f"未预料的错：{type(exc).__name__}: {exc}"
    finally:
        if tmp is not None:
            shutil.rmtree(tmp, ignore_errors=True)
            removed = not os.path.exists(tmp)
    if aborted:
        out("LEDGER_PAYLOADS_ABORT " + aborted)
    if d is None:
        d = {"total": 0, "parse_failed": 0, "not_object": 0, "mr": [], "tags": []}
        groups_n = 0
    else:
        groups_n = len({(m["repo"].lower(), m["number"]) for m in d["mr"]})
    out(f"LEDGER_PAYLOADS_SUMMARY total={d['total']} parse_failed={d['parse_failed'] + d['not_object']} mr_rows={len(d['mr'])}"
        f" mr_groups={groups_n} update_same_head={same_total} tag_rows={len(d['tags'])} copy_removed={int(removed)}"
        f" aborted={int(bool(aborted))}")
    return 1 if aborted else 0


if __name__ == "__main__":
    sys.exit(main())
