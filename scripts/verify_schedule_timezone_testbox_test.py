#!/usr/bin/env python3
"""verify_schedule_timezone_testbox.py 的黑盒测试：把脚本当子进程运行，不导入它（一导入就会跑完整流程）。

脚本要的八项环境变量、临时的测试仓目录、临时的账本库和只响应 GET 的假控制面都在测试里搭好；LEAD、WAIT 都设为 0，脚本不等到点时刻。
账本里这个测试仓的定时触发投递按 delivery_id 排好：前四条的 payload 是数组、字符串、数字、null（都不是 JSON 对象），
后面依次是 workflow 等于本脚本工作流文件的一条、workflow 是别的文件的一条、payload 解析不了的一条。
脚本应当跳过不是对象的那几条，不因它们异常退出，收尾时把临时工作流删掉。

LedgerReadErrorAborts 把账本库分别做成不是 SQLite 数据库的文件、没有 deliveries 表、没有 runs 表三种，核对脚本在每一处读账本库出错时
都打印一行 SCHEDULE_TZ_VERIFY_ABORT、标准错误里没有 Traceback、汇总里 aborted=1、退出码 1、最后一行是 SCHEDULE_TZ_VERIFY_DONE，
并且收走临时工作流。最后一种账本库里放五条定时触发投递，编号末尾是到点时刻的候选值；LEAD 设为 -600 让到点时刻落在过去
（当前分钟起点前 600 秒），脚本不等也不睡就认领其中一条，然后读 runs 表时出错。

运行方式：python3 scripts/verify_schedule_timezone_testbox_test.py，或在仓库根目录 python3 -m unittest discover -s scripts -p '*_test.py'
"""
import contextlib
import json
import os
import sqlite3
import subprocess
import sys
import tempfile
import threading
import time
import unittest
from datetime import datetime, timezone
from http.server import BaseHTTPRequestHandler, HTTPServer
from pathlib import Path

SCRIPT = Path(__file__).with_name("verify_schedule_timezone_testbox.py")
WF = ".github/workflows/zz-schedule-tz-smoke.yml"
WORKER = "tz-smoke-test-worker"
REPO = "example/tz-smoke-test"
# 脚本按 delivery_id 排序逐条处理，所以不是对象的那四条排在最前面：改好之前处理到第一条就异常退出
NOT_OBJECT_IDS = ("schedule-0001-array", "schedule-0002-string", "schedule-0003-number", "schedule-0004-null")
OWN_ID = "schedule-0005-own"
ROWS = [
    (NOT_OBJECT_IDS[0], "[]"),
    (NOT_OBJECT_IDS[1], json.dumps("text")),
    (NOT_OBJECT_IDS[2], "42"),
    (NOT_OBJECT_IDS[3], "null"),
    (OWN_ID, json.dumps({"workflow": WF, "schedule": "0 3 * * *"})),
    ("schedule-0006-other", json.dumps({"workflow": ".github/workflows/other.yml", "schedule": "0 3 * * *"})),
    ("schedule-0007-unparsable", "not json {"),
]


class FakeControl(BaseHTTPRequestHandler):
    """只响应 GET 的假控制面：/v1/workers?limit=200 返回一台在线的 Linux 工位，其他路径一律 404。"""

    def do_GET(self):
        if self.path == "/v1/workers?limit=200":
            status = 200
            body = json.dumps({"data": {"items": [{"hostname": WORKER, "os": "linux", "online": True}]}}).encode("utf-8")
        else:
            status, body = 404, b""
        self.send_response(status)
        self.send_header("Content-Type", "application/json")
        self.send_header("Content-Length", str(len(body)))
        self.end_headers()
        self.wfile.write(body)

    def log_message(self, *args):
        pass


class MineSkipsNonObjectPayloads(unittest.TestCase):
    """账本里有 payload 不是 JSON 对象的定时触发投递时，脚本不异常退出，收尾时删掉临时工作流。"""

    def setUp(self):
        stack = contextlib.ExitStack()
        self.addCleanup(stack.close)
        root = Path(stack.enter_context(tempfile.TemporaryDirectory()))
        repo_dir = root / "repo"
        (repo_dir / ".github" / "workflows").mkdir(parents=True)
        secrets_env = root / "secrets.env"
        secrets_env.write_text("JWT_SECRET=not-a-real-secret\n", encoding="utf-8")
        control_env = root / "control.env"
        control_env.write_text("OHPCD_CONTROL_ADMIN_USERNAMES=fake-admin\n", encoding="utf-8")
        db_path = root / "ledger.db"
        con = sqlite3.connect(db_path)
        with con:
            con.execute("create table deliveries (delivery_id text, repo text, event_name text, source text, event_header text,"
                        " head_sha text, state text, reason text, attempts integer, payload text, created_at text)")
            con.executemany("insert into deliveries values (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)",
                            [(delivery_id, REPO, "schedule", "schedule", "{}", "abc123", "submitted", "", 1, payload, "2999-01-01T00:00:00")
                             for delivery_id, payload in ROWS])
        con.close()
        self.server = HTTPServer(("127.0.0.1", 0), FakeControl)
        threading.Thread(target=self.server.serve_forever, daemon=True).start()
        env = dict(os.environ)
        # 脚本只许连测试里的假控制面：运行测试的环境里配了代理也不带给子进程。
        for name in ("http_proxy", "https_proxy", "all_proxy", "HTTP_PROXY", "HTTPS_PROXY", "ALL_PROXY"):
            env.pop(name, None)
        env.update({
            "OHPCD_VERIFY_CONTROL_URL": f"http://127.0.0.1:{self.server.server_address[1]}",
            "OHPCD_VERIFY_ENGINE_DB": str(db_path),
            "OHPCD_VERIFY_REPO_DIR": str(repo_dir),
            "OHPCD_VERIFY_REPO": REPO,
            "OHPCD_VERIFY_LINUX_WORKER": WORKER,
            "OHPCD_VERIFY_SECRETS_ENV": str(secrets_env),
            "OHPCD_VERIFY_CONTROL_ENV": str(control_env),
            "OHPCD_VERIFY_ENGINE_UNIT": "fake-engine-unit",
            "LEAD": "0",
            "WAIT": "0",
        })
        self.wf_path = repo_dir / WF
        self.proc = subprocess.run([sys.executable, "-I", str(SCRIPT)], env=env, capture_output=True, timeout=60, check=False)
        self.out = self.proc.stdout.decode("utf-8", "replace")
        self.err = self.proc.stderr.decode("utf-8", "replace")
        self.lines = [line for line in self.out.splitlines() if line.strip()]

    def tearDown(self):
        self.server.shutdown()
        self.server.server_close()

    def test_exit_code_is_1(self):
        """脚本没等到到点那一刻的投递，以退出码 1 结束。"""
        self.assertEqual(self.proc.returncode, 1, self.err)

    def test_no_traceback(self):
        """payload 不是 JSON 对象的投递不再让脚本异常退出。"""
        self.assertNotIn("Traceback", self.err)

    def test_summary_says_aborted(self):
        """标准输出里有一行 SCHEDULE_TZ_VERIFY_SUMMARY，其中 aborted=1。"""
        summary = [line for line in self.lines if line.startswith("SCHEDULE_TZ_VERIFY_SUMMARY ")]
        self.assertEqual(len(summary), 1, self.out)
        fields = dict(item.split("=") for item in summary[0].split(" ")[1:])
        self.assertEqual(fields["aborted"], "1")

    def test_last_line_is_done(self):
        """标准输出的最后一行是 SCHEDULE_TZ_VERIFY_DONE。"""
        self.assertTrue(self.lines, self.out)
        self.assertEqual(self.lines[-1], "SCHEDULE_TZ_VERIFY_DONE", self.out)

    def test_own_delivery_id_is_printed(self):
        """输出里出现了 workflow 等于本脚本工作流文件的那条投递的编号。"""
        self.assertIn(OWN_ID, self.out)

    def test_non_object_delivery_ids_are_not_printed(self):
        """输出里没有出现数组、字符串、数字、null 这四条投递的编号。"""
        for delivery_id in NOT_OBJECT_IDS:
            self.assertNotIn(delivery_id, self.out)

    def test_temporary_workflow_is_removed(self):
        """收尾时临时工作流文件已被删掉。"""
        self.assertFalse(self.wf_path.exists(), self.out)


def text_file_ledger(path):
    path.write_text("this is not a sqlite database\n", encoding="utf-8")


def ledger_without_tables(path):
    sqlite3.connect(path).close()


def ledger_without_runs(path):
    """有 deliveries 表、没有 runs 表。脚本按自己算的当前分钟定到点时刻，只认编号以「-<到点时刻的 UTC 时间，%Y%m%d%H%M>」结尾的投递；
    测试和脚本各算一次当前分钟，中间可能跨过分钟边界，所以按当前分钟起点减 600 秒算出到点时刻，再前后各挪 60、120 秒，一共放五条候选。"""
    now_min = int(time.time()) // 60 * 60
    payload = json.dumps({"workflow": WF, "schedule": "0 3 * * *"})
    con = sqlite3.connect(path)
    with con:
        con.execute("create table deliveries (delivery_id text, repo text, event_name text, source text, event_header text,"
                    " head_sha text, state text, reason text, attempts integer, payload text, created_at text)")
        con.executemany("insert into deliveries values (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)",
                        [("schedule-" + datetime.fromtimestamp(target, timezone.utc).strftime("%Y%m%d%H%M"), REPO, "schedule",
                          "schedule", "{}", "abc123", "submitted", "", 1, payload, "2999-01-01T00:00:00")
                         for target in (now_min - 720, now_min - 660, now_min - 600, now_min - 540, now_min - 480)])
    con.close()


class LedgerReadErrorAborts(unittest.TestCase):
    """读账本库出错时（不是 SQLite 数据库的文件、没有 deliveries 表、没有 runs 表），脚本打印一行 SCHEDULE_TZ_VERIFY_ABORT，
    收走临时工作流后中止，不带 Traceback。"""

    def setUp(self):
        self.server = HTTPServer(("127.0.0.1", 0), FakeControl)
        threading.Thread(target=self.server.serve_forever, daemon=True).start()

    def tearDown(self):
        self.server.shutdown()
        self.server.server_close()

    def run_script(self, root, build_ledger):
        """在临时目录 root 里搭好脚本要的环境并运行脚本；返回子进程和临时工作流的路径。"""
        ledger = root / "ledger.db"
        build_ledger(ledger)
        repo_dir = root / "repo"
        (repo_dir / ".github" / "workflows").mkdir(parents=True)
        secrets_env = root / "secrets.env"
        secrets_env.write_text("JWT_SECRET=not-a-real-secret\n", encoding="utf-8")
        control_env = root / "control.env"
        control_env.write_text("OHPCD_CONTROL_ADMIN_USERNAMES=fake-admin\n", encoding="utf-8")
        env = dict(os.environ)
        # 脚本只许连测试里的假控制面：运行测试的环境里配了代理也不带给子进程。
        for name in ("http_proxy", "https_proxy", "all_proxy", "HTTP_PROXY", "HTTPS_PROXY", "ALL_PROXY"):
            env.pop(name, None)
        env.update({
            "OHPCD_VERIFY_CONTROL_URL": f"http://127.0.0.1:{self.server.server_address[1]}",
            "OHPCD_VERIFY_ENGINE_DB": str(ledger),
            "OHPCD_VERIFY_REPO_DIR": str(repo_dir),
            "OHPCD_VERIFY_REPO": REPO,
            "OHPCD_VERIFY_LINUX_WORKER": WORKER,
            "OHPCD_VERIFY_SECRETS_ENV": str(secrets_env),
            "OHPCD_VERIFY_CONTROL_ENV": str(control_env),
            "OHPCD_VERIFY_ENGINE_UNIT": "fake-engine-unit",
            # LEAD 是负数：到点时刻落在过去，脚本不等也不睡（见 ledger_without_runs）。
            "LEAD": "-600",
            "WAIT": "0",
        })
        proc = subprocess.run([sys.executable, "-I", str(SCRIPT)], env=env, capture_output=True, timeout=60, check=False)
        return proc, repo_dir / WF

    def check_abort(self, build_ledger):
        with tempfile.TemporaryDirectory() as tmp:
            proc, workflow = self.run_script(Path(tmp), build_ledger)
            out = proc.stdout.decode("utf-8", "replace")
            err = proc.stderr.decode("utf-8", "replace")
            lines = out.splitlines()
            output = "脚本的标准输出：\n" + out + "脚本的标准错误：\n" + err
            with self.subTest(check="退出码是 1"):
                self.assertEqual(proc.returncode, 1, output)
            with self.subTest(check="标准错误里没有 Traceback"):
                self.assertNotIn("Traceback", err)
            with self.subTest(check="有一行读账本库出错的 SCHEDULE_TZ_VERIFY_ABORT"):
                self.assertTrue(any(line.startswith("SCHEDULE_TZ_VERIFY_ABORT 读账本库出错") for line in lines), output)
            with self.subTest(check="SCHEDULE_TZ_VERIFY_SUMMARY 行里 aborted=1"):
                self.assertRegex(out, r"(?m)^SCHEDULE_TZ_VERIFY_SUMMARY pass=\d+ fail=\d+ aborted=1$", output)
            with self.subTest(check="最后一行是 SCHEDULE_TZ_VERIFY_DONE"):
                self.assertEqual(lines[-1:], ["SCHEDULE_TZ_VERIFY_DONE"], output)
            with self.subTest(check="临时工作流已被收走"):
                self.assertFalse(workflow.exists(), output)

    def test_text_file_ledger(self):
        """账本库不是 SQLite 数据库的文件：脚本第一次读账本（mine()）就出错。"""
        self.check_abort(text_file_ledger)

    def test_ledger_without_deliveries_table(self):
        """账本库是 SQLite 数据库文件，但没有 deliveries 表：同样是第一次读账本就出错。"""
        self.check_abort(ledger_without_tables)

    def test_ledger_without_runs_table(self):
        """账本库里有能被脚本认领的定时触发投递，但没有 runs 表：脚本认领以后读 runs 表时出错。"""
        self.check_abort(ledger_without_runs)


if __name__ == "__main__":
    unittest.main()
