#!/usr/bin/env python3
"""verify_schedule_testbox.py 读账本库出错时的收尾。

脚本当子进程运行（它一被导入就会跑完整流程，所以不导入它），它要的环境都在临时目录里搭出来：一个只响应 GET 的
假控制面（回环地址上的临时端口）、测试仓目录、两个环境文件和账本库文件。账本库分别做成不是 SQLite 数据库的文件、
没有 deliveries 表、没有 runs 表三种，核对脚本在每一处读账本库出错时都收走临时工作流后中止。

用法（仓库根目录）：python3 scripts/verify_schedule_testbox_test.py
"""
import http.server
import json
import os
import sqlite3
import subprocess
import sys
import tempfile
import threading
import unittest
from pathlib import Path

SCRIPT = Path(__file__).with_name("verify_schedule_testbox.py")
WORKFLOW_FILE = ".github/workflows/zz-schedule-smoke.yml"
REPO = "example/verify-schedule"
LINUX_WORKER = "verify-linux-worker"


class FakeControl(http.server.BaseHTTPRequestHandler):
    """假的控制面：只有 /v1/workers?limit=200 应答 200（一个在线的 Linux 工位），其他路径一律 404。"""

    def do_GET(self):
        if self.path == "/v1/workers?limit=200":
            body = json.dumps({"data": {"items": [{"hostname": LINUX_WORKER, "os": "linux", "online": True}]}}).encode()
            self.send_response(200)
            self.send_header("Content-Type", "application/json")
        else:
            body = b""
            self.send_response(404)
        self.send_header("Content-Length", str(len(body)))
        self.end_headers()
        self.wfile.write(body)

    def log_message(self, fmt, *args):
        """访问日志不打到标准错误里，免得混进测试的输出。"""


def text_file_ledger(path):
    path.write_text("this is not a sqlite database\n", encoding="utf-8")


def ledger_without_tables(path):
    sqlite3.connect(path).close()


def ledger_without_runs(path):
    payload = json.dumps({"ref": "refs/heads/main", "workflow": WORKFLOW_FILE, "schedule": "*/5 * * * *"})
    con = sqlite3.connect(path)
    con.execute("create table deliveries (delivery_id text, repo text, event_name text, source text, event_header text,"
                " head_sha text, state text, reason text, attempts integer, payload text, created_at text)")
    con.execute("insert into deliveries values (?, ?, ?, ?, ?, ?, ?, null, ?, ?, ?)",
                ("schedule-verify-200001010000", REPO, "schedule", "schedule", "schedule", "0" * 40, "submitted", 1, payload,
                 "2999-01-01T00:00:00"))
    con.commit()
    con.close()


class LedgerReadErrorTest(unittest.TestCase):
    def setUp(self):
        self.control = http.server.HTTPServer(("127.0.0.1", 0), FakeControl)
        threading.Thread(target=self.control.serve_forever, daemon=True).start()

    def tearDown(self):
        self.control.shutdown()
        self.control.server_close()

    def run_script(self, tmp, build_ledger):
        ledger = tmp / "ledger.db"
        build_ledger(ledger)
        workflow = tmp / "repo" / WORKFLOW_FILE
        workflow.parent.mkdir(parents=True)
        secrets_env = tmp / "secrets.env"
        secrets_env.write_text("JWT_SECRET=not-a-real-secret\n", encoding="utf-8")
        control_env = tmp / "control.env"
        control_env.write_text("OHPCD_CONTROL_ADMIN_USERNAMES=verify-admin\n", encoding="utf-8")
        env = dict(os.environ)
        env.pop("CHECK_REMOVAL", None)
        # 脚本只许连这里的假控制面：运行测试的环境里要是配了代理，不带给子进程。
        for name in ("http_proxy", "https_proxy", "all_proxy", "HTTP_PROXY", "HTTPS_PROXY", "ALL_PROXY"):
            env.pop(name, None)
        env.update({
            "OHPCD_VERIFY_CONTROL_URL": f"http://127.0.0.1:{self.control.server_address[1]}",
            "OHPCD_VERIFY_ENGINE_DB": str(ledger),
            "OHPCD_VERIFY_REPO_DIR": str(tmp / "repo"),
            "OHPCD_VERIFY_REPO": REPO,
            "OHPCD_VERIFY_LINUX_WORKER": LINUX_WORKER,
            "OHPCD_VERIFY_SECRETS_ENV": str(secrets_env),
            "OHPCD_VERIFY_CONTROL_ENV": str(control_env),
            "OHPCD_VERIFY_ENGINE_UNIT": "fake-engine.service",
            "WAIT": "0",
        })
        proc = subprocess.run([sys.executable, "-I", str(SCRIPT)], env=env, capture_output=True, encoding="utf-8",
                              errors="replace", timeout=60)
        return proc, workflow

    def test_ledger_read_error_aborts_and_removes_workflow(self):
        cases = (("不是 SQLite 数据库的文件", text_file_ledger),
                 ("没有 deliveries 表", ledger_without_tables),
                 ("没有 runs 表", ledger_without_runs))
        for case, build_ledger in cases:
            with self.subTest(case=case), tempfile.TemporaryDirectory() as tmp:
                proc, workflow = self.run_script(Path(tmp), build_ledger)
                lines = proc.stdout.splitlines()
                output = "脚本的标准输出：\n" + proc.stdout + "脚本的标准错误：\n" + proc.stderr
                with self.subTest(check="退出码是 1"):
                    self.assertEqual(proc.returncode, 1, output)
                with self.subTest(check="标准错误里没有 Traceback"):
                    self.assertNotIn("Traceback", proc.stderr)
                with self.subTest(check="有一行读账本库出错的 SCHEDULE_VERIFY_ABORT"):
                    self.assertTrue(any(ln.startswith("SCHEDULE_VERIFY_ABORT 读账本库出错") for ln in lines), output)
                with self.subTest(check="SCHEDULE_VERIFY_SUMMARY 行里 aborted=1"):
                    self.assertRegex(proc.stdout, r"(?m)^SCHEDULE_VERIFY_SUMMARY pass=\d+ fail=\d+ aborted=1$", output)
                with self.subTest(check="最后一行是 SCHEDULE_VERIFY_DONE"):
                    self.assertEqual(lines[-1:], ["SCHEDULE_VERIFY_DONE"], output)
                with self.subTest(check="临时工作流已被收走"):
                    self.assertFalse(workflow.exists(), output)


if __name__ == "__main__":
    unittest.main()
