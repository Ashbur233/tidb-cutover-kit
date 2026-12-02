#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""持续的 TiDB 读写流量探针。

只依赖 Python 标准库和 mysql 命令行客户端。默认启动 20 个并发工作线程，
每个线程复用一条独立连接，循环执行幂等写入和查询，失败后按指数退避重试。
"""
from __future__ import print_function

import argparse
import configparser
import datetime
import json
import os
import queue
import random
import re
import signal
import subprocess
import sys
import threading
import time
import uuid
from concurrent.futures import ThreadPoolExecutor


IDENTIFIER_RE = re.compile(r"^[A-Za-z0-9_]+$")
ACTIVE_STATES = ("first", "second", "paused")
DEFAULT_WORKERS = 20
DEFAULT_INTERVAL = 0.5
DEFAULT_MAX_RETRIES = 5
DEFAULT_OPERATION_TIMEOUT = 15.0
DEFAULT_CONNECT_TIMEOUT = 10
DEFAULT_BACKOFF_INITIAL = 0.2
DEFAULT_BACKOFF_MAX = 5.0
DEFAULT_PAYLOAD_SIZE = 64
DEFAULT_REPORT_INTERVAL = 10.0
COUNTERS = ("writes", "reads", "retries", "failed_cycles")
STATUS_COLORS = {"ok": "32", "warning": "1;33", "progress": "1;36", "error": "1;31"}


class TrafficError(Exception):
    """流量探针错误。"""


class TrafficPaused(TrafficError):
    """模拟摘流期间的可重试状态。"""


class StopRequested(Exception):
    """工作线程收到停止信号。"""


def probe_console(message, level=None, stream=None):
    stream = sys.stdout if stream is None else stream
    color = STATUS_COLORS.get(level)
    if color and stream.isatty() and "NO_COLOR" not in os.environ and os.environ.get("TERM") != "dumb":
        message = "\x1b[%sm%s\x1b[0m" % (color, message)
    print(message, file=stream, flush=True)


def parse_duration(value, name):
    """解析 10s、2m、1h 或纯数字秒数。"""
    text = str(value).strip().lower()
    match = re.match(r"^(\d+(?:\.\d+)?)\s*(ms|s|m|h|d)?$", text)
    if not match:
        raise TrafficError("%s 格式无效，应为秒数或带 s/m/h/d 的时长" % name)
    amount = float(match.group(1))
    multiplier = {"": 1.0, "ms": 0.001, "s": 1.0, "m": 60.0, "h": 3600.0, "d": 86400.0}[match.group(2) or ""]
    result = amount * multiplier
    if result < 0:
        raise TrafficError("%s 不能为负数" % name)
    return result


def require_identifier(value, name):
    if not value or not IDENTIFIER_RE.match(value):
        raise TrafficError("%s 只能包含字母、数字和下划线" % name)
    return value


def quote_identifier(value):
    return "`%s`" % require_identifier(value, "数据库对象名")


def quote_string(value):
    """生成 MySQL 字符串字面量，调用方传入的值不来自 SQL 片段。"""
    text = str(value).replace("\\", "\\\\").replace("'", "\\'").replace("\x00", "")
    return "'%s'" % text


def parse_int(value, name, minimum=None):
    try:
        result = int(value)
    except (TypeError, ValueError):
        raise TrafficError("%s 必须是整数" % name)
    if minimum is not None and result < minimum:
        raise TrafficError("%s 必须大于等于 %s" % (name, minimum))
    return result


def parse_float(value, name, minimum=None):
    try:
        result = float(value)
    except (TypeError, ValueError):
        raise TrafficError("%s 必须是数字" % name)
    if minimum is not None and result < minimum:
        raise TrafficError("%s 必须大于等于 %s" % (name, minimum))
    return result


def config_value(section, key, default):
    if section is None:
        return default
    value = section.get(key, "").strip()
    return value if value else default


def resolve_state_path(value, config_path=None):
    path = os.path.expanduser(str(value))
    if not os.path.isabs(path) and config_path:
        path = os.path.join(os.path.dirname(os.path.abspath(config_path)), path)
    return os.path.abspath(path)


def load_settings(args):
    parser = configparser.ConfigParser(interpolation=None)
    if args.config:
        if not os.path.isfile(args.config):
            raise TrafficError("找不到配置文件：%s" % args.config)
        with open(args.config, encoding="utf-8") as handle:
            parser.read_file(handle)

    traffic = parser["traffic"] if "traffic" in parser else None
    database_section = parser["database"] if "database" in parser else None
    run_section = parser["run"] if "run" in parser else None

    def choose(value, section, key, default):
        return value if value is not None else config_value(section, key, default)

    first_side = config_value(traffic, "first_side", "source")
    second_side = config_value(traffic, "second_side", "target")
    if first_side == second_side:
        raise TrafficError("traffic.first_side 和 traffic.second_side 必须不同")

    legacy_side = args.side or config_value(traffic, "side", second_side)
    if legacy_side not in (first_side, second_side):
        raise TrafficError("side 必须是 first_side 或 second_side 对应的配置段")
    initial = args.initial or config_value(traffic, "initial", "first")
    if args.side:
        initial = "first" if args.side == first_side else "second"
    if initial not in ("first", "second"):
        raise TrafficError("initial 只能是 first 或 second")

    def endpoint(name, side_name, host_override, port_override, user_override, password_env_override):
        section = parser[side_name] if side_name in parser else None
        host = choose(host_override, section, "host", "")
        port = choose(port_override, section, "port", "4000")
        user = choose(user_override, section, "user", "")
        password = config_value(section, "password", "")
        password_env = password_env_override or config_value(
            traffic, name + "_password_env", args.password_env
        )
        if password_env and password_env in os.environ:
            password = os.environ[password_env]
        if not host or not user or not password:
            raise TrafficError("%s 端点需要提供 host、user 和密码" % name)
        return {
            "name": name,
            "side": side_name,
            "host": host,
            "port": parse_int(port, "%s.port" % name, 1),
            "user": user,
            "password": password,
        }

    first = endpoint("first", first_side, args.first_host or (args.host if legacy_side == first_side else None),
                     args.first_port or (args.port if legacy_side == first_side else None),
                     args.first_user or (args.user if legacy_side == first_side else None),
                     args.first_password_env)
    second = endpoint("second", second_side, args.second_host or (args.host if legacy_side == second_side else None),
                      args.second_port or (args.port if legacy_side == second_side else None),
                      args.second_user or (args.user if legacy_side == second_side else None),
                      args.second_password_env)

    database = choose(args.database, traffic, "database", config_value(database_section, "name", "test"))
    table = choose(args.table, traffic, "table", "traffic_probe")
    mysql_binary = choose(args.mysql_binary, traffic, "mysql_binary",
                          config_value(run_section, "mysql_binary", "mysql"))

    workers = parse_int(choose(args.workers, traffic, "workers", str(DEFAULT_WORKERS)), "workers", 1)
    interval = parse_duration(choose(args.interval, traffic, "interval", str(DEFAULT_INTERVAL)), "interval")
    max_retries = parse_int(choose(args.max_retries, traffic, "max_retries",
                                   str(DEFAULT_MAX_RETRIES)), "max_retries", 0)
    operation_timeout = parse_float(choose(args.operation_timeout, traffic, "operation_timeout",
                                           str(DEFAULT_OPERATION_TIMEOUT)), "operation_timeout", 0.1)
    connect_timeout = parse_int(choose(args.connect_timeout, traffic, "connect_timeout",
                                       str(DEFAULT_CONNECT_TIMEOUT)), "connect_timeout", 1)
    backoff_initial = parse_float(choose(args.backoff_initial, traffic, "backoff_initial",
                                         str(DEFAULT_BACKOFF_INITIAL)), "backoff_initial", 0.0)
    backoff_max = parse_float(choose(args.backoff_max, traffic, "backoff_max",
                                     str(DEFAULT_BACKOFF_MAX)), "backoff_max", 0.0)
    payload_size = parse_int(choose(args.payload_size, traffic, "payload_size",
                                    str(DEFAULT_PAYLOAD_SIZE)), "payload_size", 0)
    report_interval = parse_float(choose(args.report_interval, traffic, "report_interval",
                                         str(DEFAULT_REPORT_INTERVAL)), "report_interval", 0.1)
    duration = parse_duration(choose(args.duration, traffic, "duration", "0s"), "duration")

    if payload_size > 1024:
        raise TrafficError("payload_size 不能大于 1024")
    if backoff_max < backoff_initial:
        raise TrafficError("backoff_max 不能小于 backoff_initial")

    return {
        "initial": initial,
        "first_side": first_side,
        "second_side": second_side,
        "endpoints": {"first": first, "second": second},
        "state_file": resolve_state_path(
            choose(args.state_file, traffic, "state_file", "./runtime/traffic_endpoint.json"),
            args.config
        ),
        "database": require_identifier(database, "database"),
        "table": require_identifier(table, "table"),
        "mysql_binary": mysql_binary,
        "workers": workers,
        "interval": interval,
        "max_retries": max_retries,
        "operation_timeout": operation_timeout,
        "connect_timeout": connect_timeout,
        "backoff_initial": backoff_initial,
        "backoff_max": backoff_max,
        "payload_size": payload_size,
        "report_interval": report_interval,
        "duration": duration,
        "init": bool(args.init),
    }


def mysql_args(settings, endpoint):
    return [
        settings["mysql_binary"],
        "--protocol=tcp",
        "--batch",
        "--raw",
        "--skip-column-names",
        "--connect-timeout=%d" % settings["connect_timeout"],
        "-h",
        endpoint["host"],
        "-P",
        str(endpoint["port"]),
        "-u",
        endpoint["user"],
    ]


def safe_error_text(error, settings):
    text = str(error)
    for endpoint in settings["endpoints"].values():
        if endpoint["password"]:
            text = text.replace(endpoint["password"], "<redacted>")
    text = " ".join(text.split())
    return text[:400]


class MysqlSession(object):
    """由单个 worker 持有，复用 mysql 客户端进程和数据库会话。"""

    def __init__(self, settings, controller, stop_event):
        self.settings = settings
        self.controller = controller
        self.stop_event = stop_event
        self.active = None
        self.process = None
        self.reader = None
        self.lines = None
        self.marker = "traffic_done_" + uuid.uuid4().hex

    @staticmethod
    def read_output(stream, lines):
        try:
            with stream:
                for raw in iter(stream.readline, b""):
                    lines.put(raw.decode("utf-8", "replace").rstrip("\r\n"))
        finally:
            lines.put(None)

    def connect(self, active, endpoint):
        environment = os.environ.copy()
        environment["MYSQL_PWD"] = endpoint["password"]
        args = mysql_args(self.settings, endpoint) + ["--unbuffered", "--skip-reconnect", "--skip-force"]
        self.process = subprocess.Popen(args, stdin=subprocess.PIPE, stdout=subprocess.PIPE,
                                        stderr=subprocess.STDOUT, env=environment)
        self.lines = queue.Queue()
        self.reader = threading.Thread(target=self.read_output, args=(self.process.stdout, self.lines))
        self.reader.start()
        self.active = active

    def close(self):
        if self.process is None:
            return
        # 先停止客户端，以便超时、断线或切换时立即释放旧连接。
        self.process.kill()
        self.process.wait()
        try:
            self.process.stdin.close()
        except OSError:
            pass
        if self.reader is not None and self.reader.ident is not None:
            self.reader.join()
        else:
            self.process.stdout.close()
        self.process = None
        self.active = None
        self.reader = None
        self.lines = None

    def read_result(self):
        deadline = time.monotonic() + self.settings["operation_timeout"]
        output = []
        while not self.stop_event.is_set():
            remaining = deadline - time.monotonic()
            if remaining <= 0:
                raise TrafficError("mysql 操作超时")
            try:
                line = self.lines.get(timeout=min(remaining, 0.2))
            except queue.Empty:
                continue
            if line == self.marker:
                return "\n".join(output)
            if line is None:
                if output:
                    raise TrafficError("mysql 连接断开：%s" % safe_error_text("\n".join(output), self.settings))
                raise TrafficError("mysql 连接断开")
            if line.startswith("ERROR "):
                raise TrafficError("mysql 返回错误：%s" % safe_error_text(line, self.settings))
            output.append(line)
        raise StopRequested()

    def execute(self, sql):
        active, endpoint = self.controller.endpoint()
        try:
            if self.active != active:
                self.close()
                self.connect(active, endpoint)
                sql = "SET SESSION autocommit = 1;\n" + sql
            # Batch 模式下写成功没有输出，由下一条查询确认该操作已完成。
            statement = "%s;\nSELECT '%s';\n" % (sql, self.marker)
            try:
                self.process.stdin.write(statement.encode("utf-8"))
                self.process.stdin.flush()
            except BrokenPipeError:
                # 客户端可能已退出，继续读取它退出前输出的错误。
                pass
            return self.read_result()
        except (StopRequested, TrafficError):
            self.close()
            raise
        except OSError as exc:
            self.close()
            raise TrafficError("mysql 客户端操作失败：%s" % safe_error_text(exc, self.settings))


def atomic_write_json(path, data):
    directory = os.path.dirname(path) or "."
    if not os.path.isdir(directory):
        os.makedirs(directory, exist_ok=True)
    temporary = "%s.tmp.%s" % (path, os.getpid())
    try:
        with open(temporary, "w", encoding="utf-8") as handle:
            json.dump(data, handle, ensure_ascii=False, indent=2)
            handle.write("\n")
        os.replace(temporary, path)
    finally:
        if os.path.exists(temporary):
            os.unlink(temporary)


def read_endpoint_state(path):
    try:
        with open(path, encoding="utf-8") as handle:
            state = json.load(handle)
    except FileNotFoundError:
        return None
    except (OSError, ValueError) as exc:
        raise TrafficError("读取连接状态失败：%s" % exc)
    if not isinstance(state, dict) or state.get("active") not in ACTIVE_STATES:
        raise TrafficError("连接状态文件中的 active 必须是 first、second 或 paused")
    return state


def write_endpoint_state(path, active, reason=""):
    if active not in ACTIVE_STATES:
        raise TrafficError("active 只能是 first、second 或 paused")
    atomic_write_json(path, {
        "active": active,
        "updated_at": datetime.datetime.now(datetime.timezone.utc).replace(microsecond=0).isoformat().replace("+00:00", "Z"),
        "reason": reason,
    })


class EndpointController(object):
    def __init__(self, settings):
        self.settings = settings
        self.path = settings["state_file"]
        state = read_endpoint_state(self.path)
        if state is None:
            write_endpoint_state(self.path, settings["initial"], "initial")

    def current(self):
        state = read_endpoint_state(self.path)
        if state is None:
            write_endpoint_state(self.path, self.settings["initial"], "recreated")
            return self.settings["initial"]
        return state["active"]

    def endpoint(self):
        # 暂停发送 SQL 和建立新连接，保留已打开的会话供迁移脚本清理。
        active = self.current()
        if active == "paused":
            raise TrafficPaused("探针已摘流，等待放流")
        return active, self.settings["endpoints"][active]


def table_name(settings):
    return "%s.%s" % (quote_identifier(settings["database"]), quote_identifier(settings["table"]))


def init_table(settings, session):
    name = table_name(settings)
    sql = (
        "CREATE TABLE IF NOT EXISTS %s ("
        "request_id VARCHAR(96) NOT NULL,"
        "worker_id INT NOT NULL,"
        "sequence_no BIGINT NOT NULL,"
        "payload VARCHAR(1024) NOT NULL,"
        "created_at TIMESTAMP(6) NOT NULL DEFAULT CURRENT_TIMESTAMP(6),"
        "updated_at TIMESTAMP(6) NOT NULL DEFAULT CURRENT_TIMESTAMP(6) ON UPDATE CURRENT_TIMESTAMP(6),"
        "PRIMARY KEY (request_id)"
        ") ENGINE=InnoDB" % name
    )
    session.execute(sql)


def build_write_sql(settings, request_id, worker_id, sequence_no, payload):
    name = table_name(settings)
    return (
        "INSERT INTO %s (request_id, worker_id, sequence_no, payload) VALUES (%s, %d, %d, %s) "
        "ON DUPLICATE KEY UPDATE worker_id=%d, sequence_no=%d, payload=%s, "
        "updated_at=CURRENT_TIMESTAMP(6)" % (
            name, quote_string(request_id), worker_id, sequence_no, quote_string(payload),
            worker_id, sequence_no, quote_string(payload)
        )
    )


def build_read_sql(settings, request_id):
    return "SELECT request_id FROM %s WHERE request_id=%s LIMIT 1" % (
        table_name(settings), quote_string(request_id)
    )


class Statistics(object):
    def __init__(self):
        self._lock = threading.Lock()
        self.values = {
            "writes": 0,
            "reads": 0,
            "retries": 0,
            "failed_cycles": 0,
            "last_error": "",
        }

    def increment(self, key, amount=1):
        with self._lock:
            self.values[key] += amount

    def retry(self):
        self.increment("retries")

    def failure(self, error):
        with self._lock:
            self.values["failed_cycles"] += 1
            self.values["last_error"] = error

    def snapshot(self):
        with self._lock:
            return dict(self.values)


def retry_call(settings, stop_event, stats, operation, label):
    failures = 0
    while not stop_event.is_set():
        try:
            return operation()
        except TrafficPaused:
            stats.retry()
            stop_event.wait(0.5)
        except StopRequested:
            raise
        except Exception as exc:
            if failures >= settings["max_retries"]:
                raise TrafficError("%s 重试 %d 次后仍失败：%s" % (
                    label, settings["max_retries"], safe_error_text(exc, settings)))
            stats.retry()
            delay = min(settings["backoff_max"],
                        settings["backoff_initial"] * (2 ** failures))
            failures += 1
            if delay > 0:
                stop_event.wait(delay * (0.75 + random.random() * 0.5))
    raise StopRequested()


def payload_for(settings, run_id, worker_id, sequence_no):
    seed = "w%d-%d-%s-%s" % (worker_id, sequence_no, run_id, uuid.uuid4().hex)
    if settings["payload_size"] == 0:
        return ""
    return (seed * ((settings["payload_size"] // len(seed)) + 1))[:settings["payload_size"]]


def worker_loop(settings, controller, stop_event, stats, run_id, worker_id):
    sequence_no = 0
    session = MysqlSession(settings, controller, stop_event)
    try:
        while not stop_event.is_set():
            sequence_no += 1
            request_id = "%s-w%02d-%012d" % (run_id, worker_id, sequence_no)
            payload = payload_for(settings, run_id, worker_id, sequence_no)
            write_sql = build_write_sql(settings, request_id, worker_id, sequence_no, payload)
            read_sql = build_read_sql(settings, request_id)
            try:
                retry_call(settings, stop_event, stats, lambda: session.execute(write_sql), "写入")
                stats.increment("writes")

                def read_and_verify():
                    if request_id not in session.execute(read_sql).split():
                        raise TrafficError("查询结果中没有刚写入的 request_id")

                retry_call(settings, stop_event, stats, read_and_verify, "查询")
                stats.increment("reads")
            except StopRequested:
                break
            except Exception as exc:
                message = "worker=%d %s" % (worker_id, safe_error_text(exc, settings))
                stats.failure(message)
                probe_console("[错误] 本轮失败：%s" % message, "error", sys.stderr)
            if stop_event.wait(settings["interval"]):
                break
    finally:
        session.close()


def format_counts(counts):
    return "写入=%d 查询=%d 重试=%d 失败轮次=%d" % tuple(counts[key] for key in COUNTERS)


def format_status(snapshot, previous, elapsed):
    delta = {key: snapshot[key] - previous[key] for key in COUNTERS}
    rate = (delta["writes"] + delta["reads"]) / max(elapsed, 0.001)
    return "本周期(%.1fs) %s 速率=%.2f ops/s | 累计 %s" % (
        elapsed, format_counts(delta), rate, format_counts(snapshot))


def status_level(active, snapshot, previous):
    if snapshot["failed_cycles"] > previous["failed_cycles"]:
        return "error"
    if active == "paused" or snapshot["retries"] > previous["retries"]:
        return "warning"
    if snapshot["writes"] > previous["writes"] and snapshot["reads"] > previous["reads"]:
        return "ok"
    return None


def describe_endpoint_change(previous, active):
    if active == "paused":
        return "[模拟 TGW 摘流] %s -> paused，暂停发送新 SQL，业务请求持续重试" % previous
    if previous == "paused":
        side = "源端" if active == "first" else "目标端"
        return "[模拟 TGW 放流] paused -> %s，开始连接%s，等待读写成功" % (active, side)
    return "[端点切换] %s -> %s" % (previous, active)


def run(settings):
    controller = EndpointController(settings)
    stop_event = threading.Event()
    if settings["init"]:
        active = controller.current()
        if active == "paused":
            raise TrafficError("探针处于暂停状态，请先 switch 到 first 或 second 再建表")
        print("初始化测试表 %s，当前端点=%s" % (table_name(settings), active), flush=True)
        session = MysqlSession(settings, controller, stop_event)
        try:
            init_table(settings, session)
        finally:
            session.close()
        print("测试表已准备好", flush=True)

    run_id = datetime.datetime.now(datetime.timezone.utc).strftime("%Y%m%d%H%M%S") + "-" + uuid.uuid4().hex[:8]
    stats = Statistics()
    active = controller.current()
    started_at = time.monotonic()
    last_report_at = started_at
    previous = stats.snapshot()
    deadline = started_at + settings["duration"] if settings["duration"] else float("inf")

    def request_stop(signum, _frame):
        print("\n收到停止信号，正在关闭业务连接...", flush=True)
        stop_event.set()

    previous_int = signal.signal(signal.SIGINT, request_stop)
    previous_term = signal.signal(signal.SIGTERM, request_stop) if hasattr(signal, "SIGTERM") else None
    executor = ThreadPoolExecutor(max_workers=settings["workers"])
    try:
        futures = [executor.submit(worker_loop, settings, controller, stop_event, stats, run_id, worker_id)
                   for worker_id in range(1, settings["workers"] + 1)]
        print("开始长连接压测：active=%s workers=%d interval=%.3fs state_file=%s" %
              (active, settings["workers"], settings["interval"], controller.path), flush=True)
        print("状态说明：first=源端，paused=摘流中，second=目标端；"
              "绿色=读写成功，黄色=摘流或重试，青色=放流或切换，红色=请求失败", flush=True)
        while not stop_event.is_set():
            next_report = last_report_at + settings["report_interval"]
            wake_at = min(next_report, deadline)
            if stop_event.wait(max(0.0, min(0.2, wake_at - time.monotonic()))):
                break
            now = time.monotonic()
            if now >= deadline:
                break
            current = controller.current()
            if current != active:
                snapshot = stats.snapshot()
                probe_console("[%s] %s | 累计 %s" % (datetime.datetime.now().strftime("%Y-%m-%d %H:%M:%S"),
                              describe_endpoint_change(active, current), format_counts(snapshot)),
                              "warning" if current == "paused" else "progress")
                active, previous, last_report_at = current, snapshot, now
            elif now >= next_report:
                snapshot = stats.snapshot()
                probe_console("[%s] active=%s %s" % (datetime.datetime.now().strftime("%Y-%m-%d %H:%M:%S"),
                              active, format_status(snapshot, previous, now - last_report_at)),
                              status_level(active, snapshot, previous))
                previous, last_report_at = snapshot, now
    except KeyboardInterrupt:
        stop_event.set()
    finally:
        stop_event.set()
        executor.shutdown(wait=True)
        signal.signal(signal.SIGINT, previous_int)
        if hasattr(signal, "SIGTERM") and previous_term is not None:
            signal.signal(signal.SIGTERM, previous_term)
    for future in futures:
        exception = future.exception()
        if exception:
            probe_console("[错误] worker 退出异常：%s" % safe_error_text(exception, settings), "error", sys.stderr)
    print("流量探针已停止：active=%s | 累计 %s" %
          (controller.current(), format_counts(stats.snapshot())), flush=True)


def build_parser():
    parser = argparse.ArgumentParser(description="使用长连接持续生成 TiDB 并发读写流量，失败自动重试")
    parser.add_argument("--config", help="可复用现有 config.ini，支持 [source]/[target] 和 [traffic]")
    parser.add_argument("--side", choices=("source", "target"), help="使用配置中的 source 或 target，默认 target")
    parser.add_argument("--initial", choices=("first", "second"), help="状态文件不存在时的初始端点")
    parser.add_argument("--state-file", help="当前活动端点状态文件")
    parser.add_argument("--host")
    parser.add_argument("--port")
    parser.add_argument("--user")
    parser.add_argument("--password-env", default="MYSQL_PWD", help="读取密码的环境变量，默认 MYSQL_PWD")
    parser.add_argument("--first-host")
    parser.add_argument("--first-port")
    parser.add_argument("--first-user")
    parser.add_argument("--first-password-env")
    parser.add_argument("--second-host")
    parser.add_argument("--second-port")
    parser.add_argument("--second-user")
    parser.add_argument("--second-password-env")
    parser.add_argument("--database")
    parser.add_argument("--table")
    parser.add_argument("--mysql-binary")
    parser.add_argument("--workers", help="并发长连接数，默认 20")
    parser.add_argument("--interval", help="每轮操作后的等待时间，支持 s/m/h")
    parser.add_argument("--max-retries", help="单次操作的最大重试次数，默认 5")
    parser.add_argument("--operation-timeout", help="单次 mysql 操作超时时间，单位秒")
    parser.add_argument("--connect-timeout", help="mysql 建连超时，单位秒")
    parser.add_argument("--backoff-initial", help="首次重试等待秒数")
    parser.add_argument("--backoff-max", help="单次重试最大等待秒数")
    parser.add_argument("--payload-size", help="每行 payload 字节数，范围 0~1024")
    parser.add_argument("--report-interval", help="状态输出间隔，单位秒")
    parser.add_argument("--duration", help="运行时长，0 表示持续运行")
    parser.add_argument("--init", action="store_true", help="启动流量前创建 traffic_probe 表")
    return parser


def control_state_path(args):
    if args.state_file:
        return resolve_state_path(args.state_file)
    if args.config:
        parser = configparser.ConfigParser(interpolation=None)
        if not os.path.isfile(args.config):
            raise TrafficError("找不到配置文件：%s" % args.config)
        with open(args.config, encoding="utf-8") as handle:
            parser.read_file(handle)
        traffic = parser["traffic"] if "traffic" in parser else None
        return resolve_state_path(config_value(traffic, "state_file", "./runtime/traffic_endpoint.json"),
                                  args.config)
    return resolve_state_path("./runtime/traffic_endpoint.json")


def control_endpoint_summary(config_path):
    if not config_path:
        return []
    parser = configparser.ConfigParser(interpolation=None)
    with open(config_path, encoding="utf-8") as handle:
        parser.read_file(handle)
    traffic = parser["traffic"] if "traffic" in parser else None
    result = []
    for name, default_side in (("first", "source"), ("second", "target")):
        side = config_value(traffic, name + "_side", default_side)
        section = parser[side] if side in parser else None
        host = config_value(section, "host", "<unknown>")
        port = config_value(section, "port", "4000")
        result.append("%s: %s %s:%s" % (name, side, host, port))
    return result


def control_main(argv):
    command = argv[0]
    parser = argparse.ArgumentParser(description="查看或切换业务流量当前连接端点")
    parser.add_argument("--config", help="读取 [traffic] state_file")
    parser.add_argument("--state-file", help="当前活动端点状态文件")
    if command == "switch":
        parser.add_argument("--active", choices=ACTIVE_STATES, required=True,
                            help="first/second 切换端点，paused 停发 SQL 并保留已有连接")
        parser.add_argument("--reason", default="manual switch")
    args = parser.parse_args(argv[1:])
    path = control_state_path(args)
    if command == "switch":
        before = read_endpoint_state(path)
        write_endpoint_state(path, args.active, args.reason)
        print("active: %s -> %s" % (before["active"] if before else "<none>", args.active))
        for line in control_endpoint_summary(args.config):
            print(line)
        print("state_file: %s" % path)
        return 0
    state = read_endpoint_state(path)
    if state is None:
        print("active: <not initialized>")
        for line in control_endpoint_summary(args.config):
            print(line)
        print("state_file: %s" % path)
        return 1
    print("active: %s" % state["active"])
    print("updated_at: %s" % state.get("updated_at", ""))
    print("reason: %s" % state.get("reason", ""))
    for line in control_endpoint_summary(args.config):
        print(line)
    print("state_file: %s" % path)
    return 0


def main(argv=None):
    try:
        actual_argv = sys.argv[1:] if argv is None else list(argv)
        if actual_argv and actual_argv[0] in ("switch", "status"):
            return control_main(actual_argv)
        args = build_parser().parse_args(actual_argv)
        settings = load_settings(args)
        run(settings)
        return 0
    except TrafficError as exc:
        probe_console("错误：%s" % exc, "error", sys.stderr)
        return 2
    except KeyboardInterrupt:
        return 130


if __name__ == "__main__":
    sys.exit(main())
