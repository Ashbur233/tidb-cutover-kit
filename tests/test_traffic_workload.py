import concurrent.futures
import io
import pathlib
import sys
import tempfile
import threading
import time
import unittest
from unittest.mock import patch

from tidb_cutover import traffic_workload as traffic


FAKE_MYSQL = """\
import os
import pathlib
import sys
import time

endpoint, directory = sys.argv[1:3]
log = pathlib.Path(directory) / (endpoint + '-' + str(os.getpid()) + '.log')
with log.open('w') as handle:
    for statement in sys.stdin:
        handle.write(statement)
        handle.flush()
        if statement.startswith('SELECT request_id '):
            print(statement.split("'")[1], flush=True)
        elif statement.startswith("SELECT '"):
            print(statement.split("'")[1], flush=True)
        elif statement.startswith('FAIL'):
            print('ERROR 1142 (42000): insert command denied', file=sys.stderr, flush=True)
            sys.exit(1)
        elif statement.startswith('STALL'):
            time.sleep(30)
"""


class MemoryEndpointController(traffic.EndpointController):
    def __init__(self, settings):
        self.settings = settings
        self.active = "first"
        self.paused_workers = set()
        self.lock = threading.Lock()

    def current(self):
        with self.lock:
            if self.active == "paused":
                self.paused_workers.add(threading.current_thread())
            return self.active

    def switch(self, active):
        with self.lock:
            self.active = active


class TrafficWorkloadTests(unittest.TestCase):
    def setUp(self):
        directory = tempfile.TemporaryDirectory(dir=str(pathlib.Path(__file__).parent))
        self.addCleanup(directory.cleanup)
        self.directory = pathlib.Path(directory.name)
        fake_mysql = self.directory / "fake_mysql.py"
        fake_mysql.write_text(FAKE_MYSQL, encoding="utf-8")
        self.settings = {
            "endpoints": {side: {"password": "test-placeholder", "name": side}
                          for side in ("first", "second")},
            "operation_timeout": 1.0,
            "max_retries": 2,
            "backoff_initial": 0.0,
            "backoff_max": 0.0,
            "interval": 0.02,
            "database": "traffic_test",
            "table": "traffic_probe",
            "payload_size": 0,
        }
        fake_args = patch.object(traffic, "mysql_args", side_effect=lambda settings, endpoint: [
            sys.executable, "-u", str(fake_mysql), endpoint["name"], str(self.directory)
        ])
        fake_args.start()
        self.addCleanup(fake_args.stop)
        self.controller = MemoryEndpointController(self.settings)
        self.controller.path = str(self.directory / "endpoint.json")
        self.stop = threading.Event()

    def wait_for(self, predicate):
        deadline = time.monotonic() + 4.0
        while not predicate():
            self.assertLess(time.monotonic(), deadline, "等待探针状态超时")
            time.sleep(0.02)

    def logs(self, endpoint):
        return sorted(self.directory.glob(endpoint + "-*.log"))

    def test_workers_reuse_concurrent_clients_and_switch_after_pause(self):
        stats = traffic.Statistics()
        with concurrent.futures.ThreadPoolExecutor(max_workers=2) as executor:
            workers = [executor.submit(traffic.worker_loop, self.settings, self.controller, self.stop,
                                       stats, "test-run", worker_id) for worker_id in (1, 2)]
            try:
                def workers_have_reused_clients():
                    logs = self.logs("first")
                    return len(logs) == 2 and all(log.read_text().count("INSERT INTO") >= 2 for log in logs)

                self.wait_for(workers_have_reused_clients)
                self.controller.switch("paused")
                self.wait_for(lambda: len(self.controller.paused_workers) == 2)
                first = {log: log.read_bytes() for log in self.logs("first")}
                self.wait_for(lambda: stats.snapshot()["retries"] >= 6)
                self.assertEqual(first, {log: log.read_bytes() for log in self.logs("first")})
                self.assertEqual(self.logs("second"), [])
                self.assertEqual(stats.snapshot()["failed_cycles"], 0)

                self.controller.switch("second")
                self.wait_for(lambda: len(self.logs("second")) == 2 and all(
                    "INSERT INTO" in log.read_text() for log in self.logs("second")))
                self.assertEqual(first, {log: log.read_bytes() for log in self.logs("first")})
                self.assertEqual(stats.snapshot()["failed_cycles"], 0)
            finally:
                self.stop.set()
                for worker in workers:
                    worker.result(timeout=5)

    def test_disconnect_reconnects_on_retry(self):
        session = traffic.MysqlSession(self.settings, self.controller, self.stop)
        self.addCleanup(session.close)
        self.assertEqual(session.execute("SELECT 'first-result'"), "first-result")
        original_client = session.process
        original_client.kill()
        original_client.wait()

        stats = traffic.Statistics()
        result = traffic.retry_call(self.settings, self.stop, stats,
                                    lambda: session.execute("SELECT 'retried'"), "查询")
        self.assertEqual(result, "retried")
        self.assertEqual(stats.snapshot()["retries"], 1)
        self.assertIsNot(session.process, original_client)

    def test_failed_or_timed_out_statement_is_not_acknowledged(self):
        session = traffic.MysqlSession(self.settings, self.controller, self.stop)
        self.addCleanup(session.close)
        with self.assertRaisesRegex(traffic.TrafficError, "1142"):
            session.execute("FAIL")
        self.assertIsNone(session.process)
        with self.assertRaisesRegex(traffic.TrafficError, "超时"):
            session.execute("STALL")
        self.assertIsNone(session.process)
        self.assertEqual(session.execute("SELECT 'restored'"), "restored")

    def test_status_reports_current_window_separately_from_totals(self):
        before = dict(writes=100, reads=100, retries=0, failed_cycles=0)
        paused = dict(before, retries=80)
        resumed = dict(paused, writes=120, reads=119)
        self.assertIn("写入=0 查询=0 重试=80 失败轮次=0 速率=0.00 ops/s",
                      traffic.format_status(paused, before, 10))
        status = traffic.format_status(resumed, paused, 10)
        self.assertIn("写入=20 查询=19 重试=0 失败轮次=0 速率=3.90 ops/s", status)
        self.assertIn("累计 写入=120 查询=119 重试=80", status)

    def test_probe_colors_tty_and_keeps_plain_text_without_color(self):
        output = io.StringIO()
        with patch.dict("os.environ", {"TERM": "xterm-256color"}, clear=True):
            traffic.probe_console("redirected", "warning", output)
            with patch.object(output, "isatty", return_value=True):
                traffic.probe_console("paused", "warning", output)
                traffic.probe_console("released", "progress", output)
                with patch.dict("os.environ", {"NO_COLOR": "1"}):
                    traffic.probe_console("no-color", "error", output)
        self.assertEqual(output.getvalue().splitlines(), [
            "redirected", "\x1b[1;33mpaused\x1b[0m", "\x1b[1;36mreleased\x1b[0m", "no-color",
        ])

    def test_drain_and_release_are_logged_before_the_first_periodic_report(self):
        output = io.StringIO()
        settings = dict(self.settings, init=False, workers=1, duration=1.5, report_interval=10)

        def switch_endpoints():
            self.wait_for(lambda: "开始长连接压测" in output.getvalue())
            self.controller.switch("paused")
            self.wait_for(lambda: "[模拟 TGW 摘流] first -> paused" in output.getvalue())
            self.controller.switch("second")
            self.wait_for(lambda: "[模拟 TGW 放流] paused -> second" in output.getvalue())

        with patch.object(traffic, "EndpointController", return_value=self.controller), \
             patch("sys.stdout", output), concurrent.futures.ThreadPoolExecutor(max_workers=1) as executor:
            switches = executor.submit(switch_endpoints)
            traffic.run(settings)
            switches.result(timeout=5)
        self.assertNotIn("本周期", output.getvalue())


if __name__ == "__main__":
    unittest.main()
