#!/usr/bin/env python3
"""V2 validation modes: Syncpoint-aware sync_diff_inspector runner.

The module intentionally uses only Python's standard library. Database access is
performed through the mysql CLI already present on the TiDB control host.
"""

from __future__ import print_function

import argparse
import configparser
import datetime
import errno
try:
    import fcntl
except ImportError:
    fcntl = None
import hashlib
import json
import os
import re
import shlex
import signal
import subprocess
import sys
import tempfile
import time
import fnmatch
import urllib.parse
import urllib.error
import urllib.request
import uuid
from collections import Counter, defaultdict, namedtuple

from . import __version__


class ConfigError(Exception):
    pass


class CommandError(Exception):
    pass


def console(message, level=None, stream=None):
    stream = sys.stdout if stream is None else stream
    colors = {'ok': '32', 'warning': '33', 'error': '31'}
    color = colors.get(level)
    if color and stream.isatty() and 'NO_COLOR' not in os.environ and os.environ.get('TERM') != 'dumb':
        message = '\x1b[%sm%s\x1b[0m' % (color, message)
    print(message, file=stream, flush=True)


class RunStatus(object):
    EQUAL = "EQUAL"
    MISMATCH = "MISMATCH"
    ERROR = "ERROR"


Syncpoint = namedtuple(
    "Syncpoint", ["primary_ts", "secondary_ts", "changefeed", "cluster_id", "created_at"]
)


class SummaryResult(object):
    def __init__(self, status, mismatch_tables=None, checked_tables=0, table_results=None, error=None):
        self.status = status
        self.mismatch_tables = mismatch_tables or []
        self.checked_tables = checked_tables
        self.table_results = table_results or []
        self.error = error


def parse_duration(value):
    match = re.match(r"^\s*(\d+(?:\.\d+)?)\s*([smhd])\s*$", str(value).lower())
    if not match:
        raise ConfigError("invalid duration %r; use values such as 30s, 5m, 1h or 1d" % value)
    amount = float(match.group(1))
    multiplier = {"s": 1, "m": 60, "h": 3600, "d": 86400}[match.group(2)]
    seconds = amount * multiplier
    if seconds <= 0:
        raise ConfigError("duration must be positive")
    return seconds


def _required(section, key):
    value = section.get(key, "").strip()
    if not value:
        raise ConfigError("missing configuration field [%s] %s" % (section.name, key))
    return value


def _split_list(value):
    return [item.strip() for item in value.split(",") if item.strip()]


def partition_tables_lpt(tables, total_rounds):
    """Longest-processing-time greedy partitioning.

    `tables` contains `table` and `estimated_bytes`; the returned list has one
    list per round and preserves every input table exactly once.
    """
    if total_rounds < 1:
        raise ConfigError("total_rounds must be positive")
    rounds = [[] for _ in range(total_rounds)]
    totals = [0 for _ in range(total_rounds)]
    for item in sorted(tables, key=lambda value: int(value.get("estimated_bytes", 0)), reverse=True):
        target = min(range(total_rounds), key=lambda index: totals[index])
        copied = dict(item)
        rounds[target].append(copied)
        totals[target] += int(copied.get("estimated_bytes", 0))
    return rounds


def _matches_table_pattern(table_name, patterns):
    table_name = table_name.lower()
    included = False
    for pattern in patterns:
        negative = pattern.startswith("!")
        value = pattern[1:] if negative else pattern
        if fnmatch.fnmatchcase(table_name, value.lower()):
            if negative:
                return False
            included = True
    return included


def load_config(path, require_sync_diff=True):
    parser = configparser.ConfigParser(interpolation=None)
    with open(path, "r", encoding="utf-8") as handle:
        parser.read_file(handle)
    if "run" not in parser or "source" not in parser or "target" not in parser:
        raise ConfigError("config must contain [run], [source] and [target] sections")

    run = parser["run"]
    source = parser["source"]
    target = parser["target"]
    syncpoint = parser["syncpoint"] if "syncpoint" in parser else {}
    scope = parser["scope"] if "scope" in parser else {}
    history = parser["history"] if "history" in parser else {}

    mode = run.get("mode", "small").strip().lower()
    if mode not in ("small", "large"):
        raise ConfigError("run.mode must be small or large")
    large_strategy = run.get("large_strategy", "explicit").strip().lower()
    if large_strategy not in ("explicit", "round_robin"):
        raise ConfigError("run.large_strategy must be explicit or round_robin")

    binary = _required(run, "sync_diff_binary") if require_sync_diff else run.get("sync_diff_binary", "").strip()

    config = {
        "config_path": os.path.abspath(path),
        "mode": mode,
        "large_strategy": large_strategy,
        "total_rounds": run.getint("total_rounds", 3),
        "round_state_path": os.path.abspath(run.get("round_state_path", "./runtime/large_round.json")),
        "interval_seconds": parse_duration(run.get("interval", "24h")),
        "run_immediately": run.getboolean("run_immediately", True),
        "output_dir": os.path.abspath(run.get("output_dir", "./runs")),
        "lock_file": os.path.abspath(run.get("lock_file", "./runtime/sync_diff.lock")),
        "sync_diff_binary": os.path.abspath(binary) if binary else None,
        "mysql_binary": run.get("mysql_binary", "mysql").strip(),
        "check_thread_count": run.getint("check_thread_count", 4),
        "export_fix_sql": run.getboolean("export_fix_sql", True),
        "run_timeout_seconds": parse_duration(run.get("run_timeout", "12h")),
        "source": _connection(source),
        "target": _connection(target),
        "syncpoint_changefeed": (_required(syncpoint, "changefeed") if require_sync_diff
                                 else syncpoint.get("changefeed", "").strip()),
        "syncpoint_cluster_id": syncpoint.get("cluster_id", "").strip(),
        "syncpoint_max_age_seconds": parse_duration(syncpoint.get("max_age", "0s"))
        if syncpoint.get("max_age", "0s").strip() != "0s"
        else 0,
        "target_check_tables": _split_list(scope.get("target_check_tables", "*.*")),
        "history_cluster": history.get("cluster", "target").strip().lower(),
        "history_database": history.get("database", "test").strip(),
        "history_table": history.get("table", "sync_diff_check_history").strip(),
        "cdc_api_url": (parser["cdc"].get("api_url", "").strip() if "cdc" in parser else ""),
        "cdc_namespace": parser["cutover"].get("namespace", "default") if "cutover" in parser else "default",
        "precheck_changefeeds": _split_list(parser["cutover"].get("changefeeds", "")) if "cutover" in parser else [],
        "cdc_max_lag_seconds": parse_duration(parser["cdc"].get("max_lag", "0s"))
        if "cdc" in parser and parser["cdc"].get("max_lag", "0s").strip() != "0s"
        else 0,
    }
    if config["check_thread_count"] < 1:
        raise ConfigError("check_thread_count must be positive")
    if config["history_cluster"] not in ("source", "target"):
        raise ConfigError("history.cluster must be source or target")
    if not config["target_check_tables"]:
        raise ConfigError("scope.target_check_tables cannot be empty")
    if config["total_rounds"] < 1:
        raise ConfigError("run.total_rounds must be positive")
    return config


def _connection(section):
    return {
        "host": _required(section, "host"),
        "port": section.getint("port", 4000),
        "user": _required(section, "user"),
        "password": _required(section, "password"),
    }


def _password(connection):
    return connection["password"]


def _sql_literal(value):
    if value is None or value == "":
        return "NULL"
    return "'" + str(value).replace("\\", "\\\\").replace("'", "\\'").replace("\x00", "") + "'"


def _run_mysql(config, connection, sql, timeout=30, raw=True, headers=False):
    args = [
        config["mysql_binary"],
        "--protocol=tcp",
        "--batch",
        "--skip-column-names",
        "--connect-timeout=10",
        "-h",
        connection["host"],
        "-P",
        str(connection["port"]),
        "-u",
        connection["user"],
        "-e",
        sql,
    ]
    if raw:
        args.insert(3, "--raw")
    if headers:
        args.remove("--skip-column-names")
    env = os.environ.copy()
    env["MYSQL_PWD"] = _password(connection)
    process = subprocess.Popen(args, stdout=subprocess.PIPE, stderr=subprocess.PIPE, env=env)
    try:
        stdout, stderr = process.communicate(timeout=timeout)
    except subprocess.TimeoutExpired:
        process.kill()
        process.communicate()
        raise CommandError("mysql query timed out")
    stdout = stdout.decode("utf-8", "replace")
    stderr = stderr.decode("utf-8", "replace")
    if process.returncode != 0:
        raise CommandError("mysql query failed: %s" % stderr.strip())
    return stdout


def _query_rows(config, connection, sql):
    output = _run_mysql(config, connection, sql)
    rows = []
    for line in output.splitlines():
        if line == "":
            continue
        rows.append(line.split("\t"))
    return rows


def get_current_tso(config, connection):
    """Obtain a fresh cluster TSO, not a possibly-zero idle session TSO."""
    for sql, column in [('SHOW MASTER STATUS', 1),
                        ('BEGIN; SELECT TIDB_CURRENT_TSO(); ROLLBACK;', 0)]:
        try:
            rows = _query_rows(config, connection, sql)
            value = int(rows[0][column]) if rows and len(rows[0]) > column else 0
            if value > 0:
                return value
        except (CommandError, ValueError, TypeError, IndexError):
            continue
    raise ConfigError('无法获取有效 TiDB TSO：SHOW MASTER STATUS 和事务内 TSO 均不可用')


def estimate_table_sizes(config):
    """Return table estimates and the estimator used.

    TIKV_REGION_STATUS reports APPROXIMATE_SIZE in MB. If that table is not
    available or empty, TABLES is used as a lower-fidelity fallback.
    """
    region_sql = (
        "SELECT DB_NAME, TABLE_NAME, COALESCE(SUM(APPROXIMATE_SIZE), 0) "
        "FROM information_schema.TIKV_REGION_STATUS "
        "WHERE IS_INDEX IN (0, 1) GROUP BY DB_NAME, TABLE_NAME"
    )
    try:
        rows = _query_rows(config, config["target"], region_sql)
    except Exception:
        rows = []
    estimates = []
    if rows:
        for row in rows:
            if len(row) < 3 or not row[0] or not row[1]:
                continue
            name = "%s.%s" % (row[0], row[1])
            if _matches_table_pattern(name, config["target_check_tables"]):
                estimates.append(
                    {
                        "table": name,
                        "estimated_bytes": int(float(row[2] or 0) * 1024 * 1024),
                    }
                )
        if estimates:
            return _deduplicate_estimates(estimates), "tikv_region_status"

    table_sql = (
        "SELECT TABLE_SCHEMA, TABLE_NAME, "
        "COALESCE(DATA_LENGTH, 0) + COALESCE(INDEX_LENGTH, 0) "
        "FROM information_schema.TABLES WHERE TABLE_TYPE = 'BASE TABLE'"
    )
    rows = _query_rows(config, config["target"], table_sql)
    for row in rows:
        if len(row) < 3 or not row[0] or not row[1]:
            continue
        name = "%s.%s" % (row[0], row[1])
        if _matches_table_pattern(name, config["target_check_tables"]):
            estimates.append({"table": name, "estimated_bytes": int(row[2] or 0)})
    return _deduplicate_estimates(estimates), "information_schema.tables"


def _deduplicate_estimates(estimates):
    """Merge duplicate metadata rows so one table can belong to one round only."""
    merged = {}
    for item in estimates:
        name = item["table"]
        merged[name] = merged.get(name, 0) + int(item.get("estimated_bytes", 0))
    return [
        {"table": name, "estimated_bytes": size}
        for name, size in sorted(merged.items())
    ]


def plan_large_round(config, round_id):
    if config["large_strategy"] == "explicit":
        return config["target_check_tables"], {
            "round_id": 1,
            "total_rounds": 1,
            "partition_mode": "explicit",
            "estimated_bytes": None,
            "estimator": None,
        }
    estimates, estimator = estimate_table_sizes(config)
    state = load_round_state(config)
    round_id = ((int(round_id) - 1) % config["total_rounds"]) + 1
    current_tables = sorted(item["table"] for item in estimates)
    saved_tables = sorted(state.get("table_names", []))
    saved_rounds = state.get("rounds")
    rebuild = bool(state.get("rebuild_pending"))
    rebuild = rebuild or state.get("total_rounds") != config["total_rounds"]
    rebuild = rebuild or state.get("scope") != sorted(config["target_check_tables"])
    rebuild = rebuild or not isinstance(saved_rounds, list)
    rebuild = rebuild or current_tables != saved_tables
    if rebuild:
        rounds = partition_tables_lpt(estimates, config["total_rounds"])
        state = {
            "version": 2,
            "total_rounds": config["total_rounds"],
            "scope": sorted(config["target_check_tables"]),
            "table_names": current_tables,
            "rounds": [[item["table"] for item in group] for group in rounds],
            "estimated_bytes_by_table": {
                item["table"]: int(item["estimated_bytes"]) for item in estimates
            },
            "all_estimated_bytes": sum(item["estimated_bytes"] for item in estimates),
            "estimator": estimator,
            "rebuild_pending": False,
            "next_round_id": round_id,
        }
        save_round_state(config, state)
    else:
        rounds = [[{"table": name, "estimated_bytes": state.get("estimated_bytes_by_table", {}).get(name, 0)}
                   for name in group] for group in saved_rounds]
    index = round_id - 1
    selected = rounds[index]
    return [item["table"] for item in selected], {
        "round_id": index + 1,
        "total_rounds": config["total_rounds"],
        "partition_mode": "round_robin_lpt",
        "estimated_bytes": sum(item["estimated_bytes"] for item in selected),
        "estimator": state.get("estimator", estimator),
        "all_estimated_bytes": state.get("all_estimated_bytes", sum(item["estimated_bytes"] for item in estimates)),
    }


def load_round_state(config):
    path = config["round_state_path"]
    try:
        with open(path, "r") as handle:
            value = json.load(handle)
            return value if isinstance(value, dict) else {}
    except (IOError, ValueError, TypeError):
        return {}


def load_round_id(config):
    try:
        return int(load_round_state(config).get("next_round_id", 1))
    except (ValueError, TypeError):
        return 1


def save_round_state(config, state):
    parent = os.path.dirname(config["round_state_path"])
    if parent and not os.path.isdir(parent):
        os.makedirs(parent)
    with open(config["round_state_path"], "w") as handle:
        json.dump(state, handle, sort_keys=True)


def save_next_round_id(config, round_id):
    state = load_round_state(config)
    next_round_id = (int(round_id) % config["total_rounds"]) + 1
    state["next_round_id"] = next_round_id
    state["rebuild_pending"] = int(round_id) >= config["total_rounds"]
    save_round_state(config, state)


def validate_syncpoint(row):
    primary_ts = str(row.get("primary_ts", "")).strip()
    secondary_ts = str(row.get("secondary_ts", "")).strip()
    if not primary_ts or not secondary_ts or not primary_ts.isdigit() or not secondary_ts.isdigit():
        raise ConfigError("tidb_cdc.syncpoint_v1 returned an invalid primary_ts/secondary_ts mapping")
    if int(primary_ts) <= 0 or int(secondary_ts) <= 0:
        raise ConfigError("tidb_cdc.syncpoint_v1 returned non-positive snapshot TSO")
    return Syncpoint(
        primary_ts=primary_ts,
        secondary_ts=secondary_ts,
        changefeed=str(row.get("changefeed", "")),
        cluster_id=str(row.get("cluster_id", "")),
        created_at=str(row.get("created_at", "")),
    )


def get_latest_syncpoint(config):
    conditions = ["changefeed = %s" % _sql_literal(config["syncpoint_changefeed"])]
    if config["syncpoint_cluster_id"]:
        conditions.append("ticdc_cluster_id = %s" % _sql_literal(config["syncpoint_cluster_id"]))
    sql = (
        "SELECT primary_ts, secondary_ts, changefeed, ticdc_cluster_id, created_at "
        "FROM tidb_cdc.syncpoint_v1 WHERE %s ORDER BY primary_ts DESC LIMIT 1"
        % " AND ".join(conditions)
    )
    rows = _query_rows(config, config["target"], sql)
    if not rows:
        raise ConfigError(
            "no usable syncpoint found in tidb_cdc.syncpoint_v1 for "
            "changefeed=%r cluster_id=%r; check CDC enable-sync-point, "
            "target connection, changefeed and cluster_id"
            % (config["syncpoint_changefeed"], config["syncpoint_cluster_id"] or "<any>")
        )
    values = rows[0]
    if len(values) < 5:
        raise ConfigError("tidb_cdc.syncpoint_v1 returned fewer columns than expected")
    syncpoint = validate_syncpoint(
        {
            "primary_ts": values[0],
            "secondary_ts": values[1],
            "changefeed": values[2],
            "cluster_id": values[3],
            "created_at": values[4],
        }
    )
    now_rows = _query_rows(config, config["target"], "SELECT CURRENT_TIMESTAMP(6)")
    database_now = _parse_datetime(now_rows[0][0]) if now_rows and now_rows[0] else None
    if config["syncpoint_max_age_seconds"] and database_now is None:
        raise ConfigError("cannot read target TiDB CURRENT_TIMESTAMP(6) for Syncpoint freshness check")
    _validate_syncpoint_age(config, syncpoint, database_now)
    return syncpoint


def _validate_syncpoint_age(config, syncpoint, database_now=None):
    max_age = config["syncpoint_max_age_seconds"]
    if not max_age or not syncpoint.created_at:
        return
    created = _parse_datetime(syncpoint.created_at)
    if created is None:
        raise ConfigError("cannot parse syncpoint created_at: %s" % syncpoint.created_at)
    age = ((database_now or datetime.datetime.now()) - created).total_seconds()
    if age > max_age:
        raise ConfigError(
            "latest syncpoint is stale: age=%.0fs, max_age=%.0fs; "
            "check TiCDC sync-point-interval and replication health" % (age, max_age)
        )


def _parse_datetime(value):
    for fmt in ("%Y-%m-%d %H:%M:%S.%f", "%Y-%m-%d %H:%M:%S"):
        try:
            return datetime.datetime.strptime(value, fmt)
        except ValueError:
            pass
    return None


def _http_error_code(error):
    """Read only a bounded structured code; never surface API error bodies."""
    try:
        body = json.loads(error.read(16384).decode('utf-8'))
        code = body.get('error_code', '') if isinstance(body, dict) else ''
        return code if isinstance(code, str) and re.match(r'^[A-Za-z0-9:_-]{1,128}$', code) else 'UNKNOWN'
    except (ValueError, OSError, AttributeError):
        return 'UNKNOWN'


def get_cdc_delay(config):
    """Read CDC checkpoint/resolved progress when the TiCDC API is configured."""
    if not config.get("cdc_api_url"):
        return {
            "status": "NOT_CONFIGURED",
            "color": "yellow",
            "lag_seconds": None,
            "resolved_lag_seconds": None,
            "state": None,
            "reason": "cdc.api_url is not configured",
        }
    url = config["cdc_api_url"].rstrip("/") + "/api/v2/changefeeds/" + urllib.parse.quote(
        config["syncpoint_changefeed"], safe=""
    )
    url += '?' + urllib.parse.urlencode({'namespace': config.get('cdc_namespace', 'default')})
    try:
        with urllib.request.urlopen(url, timeout=10) as response:
            document = json.loads(response.read().decode("utf-8"))
        status = document.get("status", {})
        status = status if isinstance(status, dict) else {}
        def number(*keys):
            for container in (document, status):
                for key in keys:
                    if container.get(key) is not None:
                        return int(container[key] or 0)
            return 0
        checkpoint = number('checkpoint_ts', 'checkpoint-ts', 'checkpoint_tso')
        resolved = number('resolved_ts', 'resolved-ts')
        current = get_current_tso(config, config['source']) if checkpoint and resolved else 0
        state = document.get("state", "unknown")
        if not checkpoint or not resolved or not current:
            return {
                "status": "UNKNOWN",
                "color": "yellow",
                "lag_seconds": None,
                "resolved_lag_seconds": None,
                "checkpoint_ts": checkpoint,
                "resolved_ts": resolved,
                "current_ts": current,
                "state": state,
                "reason": "CDC API or TiDB returned zero checkpoint/resolved/current TSO",
            }
        lag = _tso_lag_seconds(current, checkpoint) if checkpoint and current else None
        resolved_lag = _tso_lag_seconds(current, resolved) if resolved and current else None
        passed = state == "normal" and not document.get('error') and (not config["cdc_max_lag_seconds"] or lag <= config["cdc_max_lag_seconds"])
        return {
            "status": "PASS" if passed else "FAIL",
            "color": "green" if passed else "red",
            "lag_seconds": lag,
            "resolved_lag_seconds": resolved_lag,
            "checkpoint_ts": checkpoint,
            "resolved_ts": resolved,
            "current_ts": current,
            "state": state,
            "reason": None if passed else "CDC state or checkpoint lag exceeds configured limit",
        }
    except urllib.error.HTTPError as exc:
        code = _http_error_code(exc)
        return {'status': 'ERROR', 'color': 'red', 'state': None,
                'lag_seconds': None, 'resolved_lag_seconds': None,
                'reason': 'CDC 查询失败：HTTP %s，error_code=%s，changefeed=%s；请核实任务 ID、namespace 和 API 地址' %
                (exc.code, code, config['syncpoint_changefeed'])}
    except Exception as exc:
        return {
            "status": "ERROR",
            "color": "red",
            "lag_seconds": None,
            "resolved_lag_seconds": None,
            "state": None,
            "reason": str(exc),
        }


def _tso_lag_seconds(current_ts, checkpoint_ts):
    # TiDB TSO physical time is stored in the high 46 bits and is milliseconds.
    return max(0.0, ((int(current_ts) >> 18) - (int(checkpoint_ts) >> 18)) / 1000.0)


def _toml_string(value):
    return '"%s"' % str(value).replace("\\", "\\\\").replace('"', '\\"')


def _toml_list(values):
    return "[" + ", ".join(_toml_string(value) for value in values) + "]"


def _sync_diff_scope_tables(tables):
    values = list(tables)
    for exclusion in (
        "!tidb_cdc.*",
        "!information_schema.*",
        "!performance_schema.*",
        "!mysql.*",
        "!sys.*",
    ):
        if exclusion not in values:
            values.append(exclusion)
    return values


def build_sync_diff_config(
    source,
    target,
    source_snapshot,
    target_snapshot,
    output_dir,
    tables,
    check_thread_count,
    export_fix_sql,
    redact_password=True,
):
    tables = _sync_diff_scope_tables(tables)
    source_password = "" if redact_password else source["password"]
    target_password = "" if redact_password else target["password"]
    return "\n".join(
        [
            "######################### Global config #########################",
            "check-thread-count = %d" % check_thread_count,
            "export-fix-sql = %s" % ("true" if export_fix_sql else "false"),
            "check-data-only = false",
            "check-struct-only = false",
            "skip-non-existing-table = false",
            "",
            "######################### Datasource config #########################",
            "[data-sources]",
            "[data-sources.source]",
            "host = %s" % _toml_string(source["host"]),
            "port = %d" % int(source["port"]),
            "user = %s" % _toml_string(source["user"]),
            "password = %s" % _toml_string(source_password),
            "snapshot = %s" % _toml_string(source_snapshot),
            "",
            "[data-sources.target]",
            "host = %s" % _toml_string(target["host"]),
            "port = %d" % int(target["port"]),
            "user = %s" % _toml_string(target["user"]),
            "password = %s" % _toml_string(target_password),
            "snapshot = %s" % _toml_string(target_snapshot),
            "",
            "######################### Task config #########################",
            "[task]",
            "output-dir = %s" % _toml_string(output_dir),
            "source-instances = [\"source\"]",
            "target-instance = \"target\"",
            "target-check-tables = %s" % _toml_list(tables),
            "",
        ]
    )


def parse_sync_diff_summary(summary_text, exit_code):
    if not summary_text.strip():
        return SummaryResult(RunStatus.ERROR, error="summary.txt is empty or missing")
    if re.search(r"A total of 0 tables need to be compared", summary_text, re.IGNORECASE):
        return SummaryResult(
            RunStatus.ERROR,
            error="sync_diff_inspector matched 0 tables; check target-check-tables and target database",
        )
    lines = summary_text.splitlines()
    explicit_not_equal = set(
        name.replace("`", "")
        for name in re.findall(r"The (?:data|table structure and data) of ([^ ]+) is not equal", summary_text, re.IGNORECASE)
    )
    old_format_equivalent = bool(
        re.search(r"table structure and data in following tables are equivalent", summary_text, re.IGNORECASE)
    )
    header = None
    rows = []
    for line in lines:
        if "|" not in line:
            continue
        cells = [cell.strip() for cell in line.strip().strip("|").split("|")]
        normalized = [cell.upper() for cell in cells]
        if "TABLE" in normalized and (
            "STRUCTURE EQUALITY" in normalized
            or ("UPCOUNT" in normalized and "DOWNCOUNT" in normalized)
        ):
            header = normalized
            continue
        if header is None or not cells:
            continue
        if len(cells) < len(header) or set(cells).issubset(set("+-")):
            continue
        table_index = header.index("TABLE")
        structure_index = header.index("STRUCTURE EQUALITY") if "STRUCTURE EQUALITY" in header else None
        diff_index = header.index("DATA DIFF ROWS") if "DATA DIFF ROWS" in header else None
        table = cells[table_index].replace("`", "")
        structure_equal = (
            cells[structure_index].lower() == "true"
            if structure_index is not None and structure_index < len(cells)
            else old_format_equivalent
        )
        diff_value = cells[diff_index] if diff_index is not None and diff_index < len(cells) else ""
        data_equal = diff_value in ("+0/-0", "0", "")
        if table in explicit_not_equal:
            structure_equal = False
            data_equal = False
        rows.append(
            {
                "table": table,
                "structure_equal": structure_equal,
                "data_diff_rows": diff_value,
                "equal": structure_equal and data_equal,
            }
        )
    if not rows:
        return SummaryResult(RunStatus.ERROR, error="summary.txt has no parseable table result")
    mismatches = [row["table"] for row in rows if not row["equal"]]
    status = RunStatus.MISMATCH if mismatches else RunStatus.EQUAL
    if exit_code != 0 and not mismatches:
        status = RunStatus.ERROR
        error = "sync_diff_inspector exit code %d" % exit_code
    else:
        # A parsed table-level mismatch is a valid validation result. Do not
        # turn it into ERROR only because the tool used a non-zero exit code.
        error = None
    return SummaryResult(status, mismatches, len(rows), rows, error)


class SingleInstanceLock(object):
    def __init__(self, path):
        self.path = path
        self.handle = None
        self.fallback_created = False

    def __enter__(self):
        parent = os.path.dirname(self.path)
        if parent and not os.path.isdir(parent):
            os.makedirs(parent)
        if fcntl is None:
            try:
                fd = os.open(self.path, os.O_CREAT | os.O_EXCL | os.O_WRONLY)
                self.handle = os.fdopen(fd, "w+")
                self.fallback_created = True
            except OSError as exc:
                if exc.errno == errno.EEXIST:
                    raise CommandError("another validation run is already active: %s" % self.path)
                raise
        else:
            self.handle = open(self.path, "a+")
            try:
                fcntl.flock(self.handle.fileno(), fcntl.LOCK_EX | fcntl.LOCK_NB)
            except IOError as exc:
                self.handle.close()
                if exc.errno in (errno.EACCES, errno.EAGAIN):
                    raise CommandError("another validation run is already active: %s" % self.path)
                raise
        self.handle.seek(0)
        self.handle.truncate()
        self.handle.write("pid=%s started=%s\n" % (os.getpid(), time.strftime("%Y-%m-%d %H:%M:%S")))
        self.handle.flush()
        return self

    def __exit__(self, exc_type, exc, tb):
        if self.handle is not None:
            if fcntl is not None:
                fcntl.flock(self.handle.fileno(), fcntl.LOCK_UN)
            self.handle.close()
            if self.fallback_created:
                try:
                    os.unlink(self.path)
                except OSError:
                    pass


def _write_json(path, value):
    with open(path, "w") as handle:
        json.dump(value, handle, ensure_ascii=False, indent=2, sort_keys=True)


def _history_table(config):
    cluster = config[config["history_cluster"]]
    database = config["history_database"]
    table = config["history_table"]
    return cluster, database, table


def _ensure_history_table(config):
    cluster, database, table = _history_table(config)
    qualified = "%s.%s" % (_quote_identifier(database), _quote_identifier(table))
    sql = """
    CREATE TABLE IF NOT EXISTS %s (
        run_id VARCHAR(64) PRIMARY KEY,
        mode VARCHAR(32) NOT NULL,
        status VARCHAR(32) NOT NULL,
        started_at DATETIME(6) NOT NULL,
        finished_at DATETIME(6) NOT NULL,
        source_host VARCHAR(255) NOT NULL,
        target_host VARCHAR(255) NOT NULL,
        changefeed VARCHAR(255) NOT NULL,
        primary_ts VARCHAR(32) NULL,
        secondary_ts VARCHAR(32) NULL,
        syncpoint_created_at DATETIME(6) NULL,
        checked_tables INT NOT NULL,
        mismatch_tables TEXT NULL,
        summary_path VARCHAR(1024) NULL,
        config_path VARCHAR(1024) NULL,
        sync_diff_output_path VARCHAR(1024) NULL,
        tool_exit_code INT NULL,
            run_kind VARCHAR(32) NOT NULL,
            round_id INT NULL,
            total_rounds INT NULL,
            partition_mode VARCHAR(64) NULL,
            estimated_bytes BIGINT NULL,
            cdc_lag_seconds DECIMAL(20,3) NULL,
            cdc_state VARCHAR(32) NULL,
        error_message TEXT NULL,
        created_at DATETIME(6) NOT NULL,
        KEY idx_status_created (status, created_at)
    )
    """ % qualified
    _run_mysql(config, cluster, sql)


def _quote_identifier(value):
    if not re.match(r"^[A-Za-z0-9_]+$", value):
        raise ConfigError("unsafe SQL identifier: %s" % value)
    return "`%s`" % value


def record_history(config, result):
    try:
        _ensure_history_table(config)
        cluster, database, table = _history_table(config)
        qualified = "%s.%s" % (_quote_identifier(database), _quote_identifier(table))
        syncpoint = result.get("syncpoint") or {}
        values = [
            result["run_id"],
            config["mode"],
            result["status"],
            result["started_at"],
            result["finished_at"],
            config["source"]["host"],
            config["target"]["host"],
            config["syncpoint_changefeed"],
            syncpoint.get("primary_ts"),
            syncpoint.get("secondary_ts"),
            syncpoint.get("created_at"),
            result.get("checked_tables", 0),
            json.dumps(result.get("mismatch_tables", []), ensure_ascii=False),
            result.get("summary_path"),
            result.get("config_path"),
            result.get("sync_diff_output_path"),
            result.get("tool_exit_code"),
            result.get("run_kind", "validation"),
            result.get("round_id"),
            result.get("total_rounds"),
            result.get("partition_mode"),
            result.get("estimated_bytes"),
            (result.get("cdc") or {}).get("lag_seconds"),
            (result.get("cdc") or {}).get("state"),
            result.get("error"),
            result["finished_at"],
        ]
        sql = "INSERT INTO %s (run_id, mode, status, started_at, finished_at, source_host, target_host, changefeed, primary_ts, secondary_ts, syncpoint_created_at, checked_tables, mismatch_tables, summary_path, config_path, sync_diff_output_path, tool_exit_code, run_kind, round_id, total_rounds, partition_mode, estimated_bytes, cdc_lag_seconds, cdc_state, error_message, created_at) VALUES (%s)" % (
            qualified,
            ", ".join(_sql_literal(value) for value in values),
        )
        _run_mysql(config, cluster, sql)
        return None
    except Exception as exc:
        return str(exc)


def get_latest_validation_result(config):
    """Read the latest completed validation without starting sync-diff."""
    cluster, database, table = _history_table(config)
    qualified = "%s.%s" % (_quote_identifier(database), _quote_identifier(table))
    sql = (
        "SELECT run_id, status, finished_at, checked_tables, mismatch_tables, "
        "summary_path, config_path, sync_diff_output_path, primary_ts, secondary_ts, "
        "error_message, round_id, total_rounds, partition_mode "
        "FROM %s WHERE run_kind = 'validation' ORDER BY finished_at DESC LIMIT 1"
    ) % qualified
    rows = _query_rows(config, cluster, sql)
    if not rows:
        return {
            "status": "FAIL",
            "color": "red",
            "result_status": "NO_RESULT",
            "reason": "no completed validation result found in %s.%s" % (database, table),
        }
    row = rows[0]
    while len(row) < 14:
        row.append("")
    mismatch_tables = []
    raw_mismatch = row[4]
    if raw_mismatch and raw_mismatch.upper() != "NULL":
        try:
            value = json.loads(raw_mismatch)
            mismatch_tables = value if isinstance(value, list) else [str(value)]
        except (TypeError, ValueError):
            mismatch_tables = [item.strip() for item in raw_mismatch.split(",") if item.strip()]
    validation = {
        "run_id": row[0],
        "result_status": row[1],
        "finished_at": row[2],
        "checked_tables": int(row[3] or 0) if row[3] and row[3].upper() != "NULL" else 0,
        "mismatch_tables": mismatch_tables,
        "summary_path": None if row[5].upper() == "NULL" else row[5],
        "config_path": None if row[6].upper() == "NULL" else row[6],
        "sync_diff_output_path": None if row[7].upper() == "NULL" else row[7],
        "primary_ts": None if row[8].upper() == "NULL" else row[8],
        "secondary_ts": None if row[9].upper() == "NULL" else row[9],
        "error": None if row[10].upper() == "NULL" else row[10],
        "round_id": None if row[11].upper() == "NULL" else row[11],
        "total_rounds": None if row[12].upper() == "NULL" else row[12],
        "partition_mode": None if row[13].upper() == "NULL" else row[13],
    }
    if validation["result_status"] == RunStatus.EQUAL:
        validation["status"] = "PASS"
        validation["color"] = "green"
        validation["reason"] = None
    else:
        validation["status"] = "FAIL"
        validation["color"] = "red"
        validation["reason"] = validation["error"] or (
            "mismatch tables: " + ", ".join(mismatch_tables)
            if mismatch_tables
            else "latest validation status is %s" % validation["result_status"]
        )
    return validation


def _run_sync_diff(config, run_dir, syncpoint, tables=None):
    if not os.path.isfile(config["sync_diff_binary"]):
        raise ConfigError("sync_diff_inspector not found: %s" % config["sync_diff_binary"])
    if not os.access(config["sync_diff_binary"], os.X_OK):
        raise ConfigError("sync_diff_inspector is not executable: %s" % config["sync_diff_binary"])

    output_dir = os.path.join(run_dir, "sync_diff_output")
    if not os.path.isdir(output_dir):
        os.makedirs(output_dir)
    source = dict(config["source"])
    target = dict(config["target"])
    tables = tables or config["target_check_tables"]
    source["password"] = _password(source)
    target["password"] = _password(target)
    archived_text = build_sync_diff_config(
        source,
        target,
        syncpoint.primary_ts,
        syncpoint.secondary_ts,
        output_dir,
        tables,
        config["check_thread_count"],
        config["export_fix_sql"],
        redact_password=True,
    )
    archived_config = os.path.join(run_dir, "sync_diff_config.toml")
    with open(archived_config, "w") as handle:
        handle.write(archived_text)

    runtime_fd, runtime_config = tempfile.mkstemp(prefix="sync_diff_", suffix=".toml", dir=run_dir)
    os.close(runtime_fd)
    os.chmod(runtime_config, 0o600)
    runtime_text = build_sync_diff_config(
        source,
        target,
        syncpoint.primary_ts,
        syncpoint.secondary_ts,
        output_dir,
        tables,
        config["check_thread_count"],
        config["export_fix_sql"],
        redact_password=False,
    )
    with open(runtime_config, "w") as handle:
        handle.write(runtime_text)
    stdout_path = os.path.join(run_dir, "sync_diff_stdout.log")
    stderr_path = os.path.join(run_dir, "sync_diff_stderr.log")
    exit_code = None
    timed_out = False
    try:
        with open(stdout_path, "w") as stdout, open(stderr_path, "w") as stderr:
            process = subprocess.Popen(
                [config["sync_diff_binary"], "--config=%s" % runtime_config],
                stdout=stdout,
                stderr=stderr,
            )
            try:
                exit_code = process.wait(timeout=config["run_timeout_seconds"])
            except subprocess.TimeoutExpired:
                timed_out = True
                process.kill()
                process.wait()
                exit_code = -1
    finally:
        try:
            os.unlink(runtime_config)
        except OSError:
            pass

    summary_path = os.path.join(output_dir, "summary.txt")
    summary_text = ""
    if os.path.isfile(summary_path):
        with open(summary_path, "r") as handle:
            summary_text = handle.read()
    parsed = parse_sync_diff_summary(summary_text, exit_code if exit_code is not None else -1)
    if timed_out:
        parsed = SummaryResult(RunStatus.ERROR, parsed.mismatch_tables, parsed.checked_tables, parsed.table_results, "sync_diff_inspector timed out")
    return parsed, exit_code, archived_config, output_dir, summary_path


def _new_run_id():
    return time.strftime("%Y%m%d_%H%M%S") + "_%s" % os.getpid()


def run_once(config, run_kind="validation"):
    run_id = _new_run_id()
    started_at = datetime.datetime.now().strftime("%Y-%m-%d %H:%M:%S.%f")
    run_dir = os.path.join(config["output_dir"], run_id)
    if not os.path.isdir(run_dir):
        os.makedirs(run_dir)
    result = {
        "run_id": run_id,
        "run_dir": run_dir,
        "status": RunStatus.ERROR,
        "run_kind": run_kind,
        "started_at": started_at,
        "finished_at": started_at,
        "checked_tables": 0,
        "mismatch_tables": [],
        "syncpoint": None,
        "summary_path": None,
        "config_path": None,
        "sync_diff_output_path": None,
        "tool_exit_code": None,
        "error": None,
        "cdc": get_cdc_delay(config),
        "round_id": None,
        "total_rounds": None,
        "partition_mode": None,
        "estimated_bytes": None,
    }
    try:
        syncpoint = get_latest_syncpoint(config)
        result["syncpoint"] = {
            "primary_ts": syncpoint.primary_ts,
            "secondary_ts": syncpoint.secondary_ts,
            "changefeed": syncpoint.changefeed,
            "cluster_id": syncpoint.cluster_id,
            "created_at": syncpoint.created_at,
        }
        tables = config["target_check_tables"]
        if config["mode"] == "large":
            round_id = load_round_id(config) if config["large_strategy"] == "round_robin" else 1
            tables, round_meta = plan_large_round(config, round_id)
            result.update(round_meta)
        parsed, exit_code, config_path, output_path, summary_path = _run_sync_diff(
            config, run_dir, syncpoint, tables
        )
        result["status"] = parsed.status
        result["checked_tables"] = parsed.checked_tables
        result["mismatch_tables"] = parsed.mismatch_tables
        result["tool_exit_code"] = exit_code
        result["config_path"] = config_path
        result["sync_diff_output_path"] = output_path
        result["summary_path"] = summary_path
        result["error"] = parsed.error
        _write_json(os.path.join(run_dir, "table_results.json"), parsed.table_results)
        if config["mode"] == "large" and config["large_strategy"] == "round_robin" and parsed.status != RunStatus.ERROR:
            save_next_round_id(config, result["round_id"])
    except Exception as exc:
        result["error"] = str(exc)
    finally:
        result["finished_at"] = datetime.datetime.now().strftime("%Y-%m-%d %H:%M:%S.%f")
        _write_json(os.path.join(run_dir, "run_result.json"), result)
        result["history_error"] = record_history(config, result)
        _write_json(os.path.join(run_dir, "run_result.json"), result)
    return result


def print_result(result):
    print(json.dumps(result, ensure_ascii=False, indent=2, sort_keys=True))
    if result.get("mismatch_tables"):
        print("mismatch tables:")
        for table in result["mismatch_tables"]:
            print("  - %s" % table)


def _zh_status(status):
    return {
        "PASS": "通过",
        "FAIL": "不通过",
        "INFO": "情况",
        "WARN": "警告",
        "UNKNOWN": "未知",
        "ERROR": "错误",
        "NOT_CONFIGURED": "未配置",
    }.get(status, status or "未知")


def _zh_seconds(value):
    if value is None or value == "":
        return "未获取"
    try:
        return "%.3f 秒" % float(value)
    except (TypeError, ValueError):
        return str(value)


def _check_level(status):
    return {'PASS': 'ok', 'FAIL': 'error', 'ERROR': 'error'}.get(status, 'warning')


def _precheck_outcome(result):
    if result.get('status') != 'PRECHECK_PASS':
        return '不通过', 'error'
    if any(check['status'] == 'WARN' for check in result.get('checks', [])):
        return '通过，有警告待核实', 'warning'
    return '通过', 'ok'


def _precheck_failed_items(result):
    return [check['name'] for check in result.get('checks', [])
            if check.get('status') in ('FAIL', 'ERROR', 'UNKNOWN', 'NOT_CONFIGURED')]


def _precheck_summary_lines(result):
    outcome, level = _precheck_outcome(result)
    yield level, '预检查结果：' + outcome
    failed = _precheck_failed_items(result)
    statuses = [check['status'] for check in result.get('checks', []) if check['status'] != 'INFO']
    passed = statuses.count('PASS')
    if statuses and passed + len(failed) == len(statuses):
        yield None, '判定项：%d 项  |  通过：%d 项  |  不通过：%d 项' % (len(statuses), passed, len(failed))
    if failed:
        yield 'error', '未通过项：' + '、'.join(failed)


ACCOUNT_FIELDS = {'plugin': '认证插件', 'locked': '锁定状态', 'grants': '授权或角色',
                  'roles': '默认角色', 'password_verifier': '密码校验配置'}


def _precheck_check_lines(result):
    details = result.get('details', {})
    for index, check in enumerate(result.get('checks', []), 1):
        status = check['status']
        level = _check_level(status)
        if check.get('key') == 'dm' and status == 'INFO':
            dm_sides = details.get('dm', {}).values()
            if any(info.get('error') or info.get('dmsyncnew_error') for info in dm_sides):
                level = 'error'
            elif any(info.get('dmsyncnew_present') is True for info in dm_sides):
                level = 'warning'
            else:
                level = 'ok'
        line = '  %02d. [%s] %s' % (index, _zh_status(status), check['name'])
        yield level, line + '：' + check['summary']
        for difference in check.get('comparison', {}).get('differences', []):
            message = {'source_only': '目标端缺少', 'target_only': '源端缺少',
                       'changed': '不同字段 ' + '、'.join(difference.get('fields', [])),
                       'unverified': '无法读取字段 ' + '、'.join(difference.get('fields', []))}
            yield level, '      - %s：%s' % (difference['object'], message[difference['status']])
        if check.get('key') == 'accounts' and status in ('FAIL', 'WARN'):
            accounts = details['accounts']
            for key, label in [('source_only', '目标端缺少'), ('target_only', '源端缺少'),
                               ('password_unverified', '密码未核实')]:
                if accounts[key]:
                    yield level, '      - %s：%s' % (label, ', '.join(accounts[key]))
            for who, fields in accounts['different'].items():
                yield level, '      - %s：%s 不同' % (who, '、'.join(ACCOUNT_FIELDS[field] for field in fields))
        if check.get('key') == 'cdc' and isinstance(details.get('cdc'), list):
            for task in details['cdc']:
                task_status = task.get('status')
                reasons = task.get('reasons') or ([task['reason']] if task.get('reason') else [])
                if task_status == 'PASS':
                    reasons = ['Syncpoint 已启用，目标地址匹配，已配置表过滤规则']
                yield _check_level(task_status), (
                    '      - CDC %s：%s，任务状态 %s，checkpoint 延迟 %s，resolved 延迟 %s%s' %
                    (task.get('id', '未知'), _zh_status(task_status), task.get('state') or '未知',
                     _zh_seconds(task.get('checkpoint_lag_seconds')), _zh_seconds(task.get('resolved_lag_seconds')),
                     '，' + '；'.join(reasons) if reasons else ''))


def print_precheck(result):
    border = '=' * 60
    console('\n' + border)
    for level, line in _precheck_summary_lines(result):
        console('  ' + line, level)
    console(border)
    console('\n检查明细')
    for level, line in _precheck_check_lines(result):
        console(line, level)
    console('\n报告文件')
    console('  详细结果：' + result['result_path'])
    if result.get('report_path'):
        console('  中文报告：' + result['report_path'])


def format_precheck_report(result, run_dir):
    """Present saved precheck results and escaped MySQL batch rows for operators."""
    lines = ['TiDB 切换预检查报告', '=' * 60,
             '批次：%s' % result.get('run_id', '未知'),
             '开始时间：%s' % result.get('started_at', '未知'),
             '结束时间：%s' % result.get('finished_at', '未知'), '']
    lines.extend(line for _, line in _precheck_summary_lines(result))
    lines.extend(['', '检查明细'])
    if result.get('report_version') == 2:
        lines.extend(line for _, line in _precheck_check_lines(result))
        for check in result['checks']:
            if check['status'] in ('PASS', 'INFO') or check.get('key') not in ('views', 'sequences', 'bindings', 'dm'):
                continue
            for info in result['details'][check['key']].values():
                if info.get('path'):
                    lines.append('原始明细：' + os.path.join(run_dir, os.path.basename(info['path'])))
        return '\n'.join(lines) + '\n'
    for check in result.get('checks', []):
        lines.append('  [%s] %s：%s' % (_zh_status(check.get('status')),
                                        check.get('name', '未知'), check.get('summary', '')))
    lines.extend(['', 'CDC 任务明细', '-' * 60])
    details = result.get('details') or {}
    cdc = details.get('cdc', [])
    if isinstance(cdc, dict):
        lines.append('  查询失败：%s' % cdc.get('message', cdc.get('error', '未知错误')))
    elif not cdc:
        lines.append('  无任务结果')
    else:
        for task in cdc:
            lines.extend(['  任务 ID：%s' % task.get('id', '未知'),
                          '    结果：%s' % _zh_status(task.get('status')),
                          '    状态：%s' % (task.get('state') or '未获取'),
                          '    checkpoint 延迟：%s' % _zh_seconds(task.get('checkpoint_lag_seconds')),
                          '    resolved 延迟：%s' % _zh_seconds(task.get('resolved_lag_seconds')),
                          '    Syncpoint 启用：%s' % ('是' if task.get('syncpoint_enabled') is True else
                                                     '否' if task.get('syncpoint_enabled') is False else '未获取'),
                          '    目标地址匹配：%s' % ('是' if task.get('target_matches') is True else
                                                   '否' if task.get('target_matches') is False else '未获取'),
                          '    表过滤规则：%s' % (', '.join(task.get('filter_rules') or []) or '未获取')])
            for reason in task.get('reasons') or ([task['reason']] if task.get('reason') else []):
                lines.append('    原因：%s' % reason)
            lines.append('')
    labels = {'TABLE_SCHEMA': '所属数据库', 'TABLE_NAME': '对象名称',
              'VIEW_DEFINITION': '视图定义', 'DEFINER': '定义者', 'SECURITY_TYPE': '安全类型',
              'SEQUENCE_SCHEMA': '所属数据库', 'SEQUENCE_NAME': '序列名称',
              'ORIGINAL_SQL': '原始 SQL', 'BIND_SQL': '绑定 SQL', 'DEFAULT_DB': '默认数据库',
              'STATUS': '状态', 'CREATE_TIME': '创建时间', 'UPDATE_TIME': '更新时间',
              'SCHEMA_NAME': '数据库名称', 'AGE_SECONDS': '事务时长（秒）',
              'MEM_BUFFER_KEYS': '写缓冲键数', 'MEM_BUFFER_BYTES': '写缓冲字节数',
              'SESSION_ID': '连接 ID', 'INSTANCE': '节点'}
    for key, title in [('views', '视图'), ('sequences', '序列'),
                       ('bindings', '全局 SQL 绑定'), ('dm', 'DM 元数据'),
                       ('transactions', '活跃事务抽样')]:
        lines.extend(['', title, '-' * 60])
        for side, side_name in [('source', '源端'), ('target', '目标端')]:
            info = (details.get(key) or {}).get(side) or {}
            lines.append('%s' % side_name)
            if info.get('error'):
                lines.append('  查询失败：%s' % info['error'])
                continue
            if not info.get('path'):
                lines.append('  未获取结果')
                continue
            path = os.path.join(run_dir, os.path.basename(info['path']))
            lines.append('  数量：%s' % info.get('count', '未知'))
            if key == 'dm' and info.get('count') and 'dmsyncnew_present' in info:
                lines.append('  dmsyncnew：%s' % ('查询失败（%s）' % info['dmsyncnew_error']
                             if info.get('dmsyncnew_error') else '存在' if info['dmsyncnew_present'] else '不存在'))
            lines.append('  原始明细：%s' % path)
            try:
                with open(path, encoding='utf-8') as handle:
                    rows = [line.rstrip('\r\n').split('\t') for line in handle]
            except (OSError, UnicodeError) as exc:
                lines.append('  明细读取失败：%s' % type(exc).__name__)
                continue
            if len(rows) < 2:
                lines.append('  未发现记录')
                continue
            headers = rows[0]
            for index, row in enumerate(rows[1:], 1):
                lines.append('  第 %d 项' % index)
                for column, value in enumerate(row):
                    name = headers[column] if column < len(headers) else '额外字段%d' % (column + 1)
                    label = labels.get(name.upper(), name)
                    lines.append('    %s（%s）：%s' % (label, name, value) if label != name
                                 else '    %s：%s' % (name, value))
    accounts = details.get('accounts')
    if accounts:
        lines.extend(['', '账号、权限和认证对比', '-' * 60])
        if accounts.get('error'):
            lines.append('  查询失败：' + accounts['error'])
        else:
            for key, label in [('source_only', '目标端缺少'), ('target_only', '源端缺少'),
                               ('password_unverified', '密码未核实')]:
                lines.append('  %s：%s' % (label, ', '.join(accounts[key]) or '无'))
            for who, fields in accounts['different'].items():
                lines.append('  %s：%s 不同' % (who, '、'.join(ACCOUNT_FIELDS[field] for field in fields)))
    lines.extend(['', '说明：明细中的 \\n、\\t、\\\\ 是 MySQL 批量输出的转义字符。',
                  '发现 dm_meta 表示存在 DM 元数据，具体链路状态需另行核实。', ''])
    return '\n'.join(lines)


def _precheck_cdc(config):
    """Check configured forward tasks, discovering all tasks when '*' is selected."""
    ids = config.get('precheck_changefeeds') or ([config['syncpoint_changefeed']]
            if config.get('syncpoint_changefeed') else ['*'])
    base = config.get('cdc_api_url', '').rstrip('/')
    if not base:
        raise ConfigError('未配置 CDC API 地址')
    namespace = config.get('cdc_namespace', 'default')
    query = urllib.parse.urlencode({'namespace': namespace, 'state': 'all'})
    with urllib.request.urlopen(base + '/api/v2/changefeeds?' + query, timeout=10) as response:
        listing = json.loads(response.read().decode('utf-8'))
    items = listing.get('items')
    if not isinstance(items, list) or listing.get('total', len(items)) != len(items):
        raise ConfigError('CDC 任务清单不完整')
    available = [item.get('id') for item in items]
    if ids == ['*']:
        ids = available
    if not ids or len(ids) != len(set(ids)) or any(not name for name in ids):
        raise ConfigError('CDC 任务清单为空或包含重复任务')
    results = []
    for feed_id in ids:
        if feed_id not in available:
            results.append({'id': feed_id, 'status': 'FAIL', 'reason': '指定任务不存在'})
            continue
        task_config = dict(config, syncpoint_changefeed=feed_id)
        delay = get_cdc_delay(task_config)
        try:
            url = base + '/api/v2/changefeeds/' + urllib.parse.quote(feed_id, safe='')
            url += '?' + urllib.parse.urlencode({'namespace': namespace})
            with urllib.request.urlopen(url, timeout=10) as response:
                detail = json.loads(response.read().decode('utf-8'))
            replica = detail.get('config') or {}
            sink = urllib.parse.urlsplit(detail.get('sink_uri') or '')
            target = config['target']
            target_matches = (sink.scheme in ('mysql', 'tidb') and sink.hostname == target['host']
                              and (sink.port or 4000) == int(target['port']))
            syncpoint = replica.get('enable_sync_point') is True
            rules = (replica.get('filter') or {}).get('rules') or []
            resolved_lag = delay.get('resolved_lag_seconds')
            limit = config.get('cdc_max_lag_seconds', 0)
            ok = (delay.get('status') == 'PASS' and resolved_lag is not None and
                  (not limit or resolved_lag <= limit) and target_matches and syncpoint and bool(rules))
            reasons = []
            if delay.get('status') != 'PASS':
                reasons.append('CDC 状态或 checkpoint 延迟异常：%s' % (delay.get('reason') or '未知'))
            if resolved_lag is None:
                reasons.append('resolved 延迟未获取')
            elif limit and resolved_lag > limit:
                reasons.append('resolved 延迟超过上限')
            if not target_matches:
                reasons.append('任务下游地址与配置目标不一致或不可识别')
            if not syncpoint:
                reasons.append('未确认启用 Syncpoint')
            if not rules:
                reasons.append('未发现明确表过滤规则')
            results.append({'id': feed_id, 'status': 'PASS' if ok else 'FAIL',
                            'state': delay.get('state'), 'checkpoint_lag_seconds': delay.get('lag_seconds'),
                            'resolved_lag_seconds': resolved_lag, 'syncpoint_enabled': syncpoint,
                            'target_matches': target_matches, 'filter_rules': rules, 'reasons': reasons})
        except Exception as exc:
            results.append({'id': feed_id, 'status': 'ERROR', 'reason': type(exc).__name__})
    return results


def _precheck_query_error(exc):
    code = re.search(r'\bERROR\s+(\d+)\b', str(exc))
    return 'MySQL 错误码 ' + code.group(1) if code else type(exc).__name__


def _compare_metadata(source, target, key):
    identity_columns = {'views': ('TABLE_SCHEMA', 'TABLE_NAME'),
                        'sequences': ('SEQUENCE_SCHEMA', 'SEQUENCE_NAME'),
                        'bindings': ('DEFAULT_DB', 'ORIGINAL_SQL')}[key]
    ignored = {'CREATE_TIME', 'UPDATE_TIME'} if key == 'bindings' else set()

    def group_rows(lines):
        if not lines:
            return None, {}
        columns = lines[0].upper().split('\t')
        if len(set(columns)) != len(columns) or not set(identity_columns).issubset(columns):
            raise ValueError('invalid metadata columns')
        identity_indices = [columns.index(column) for column in identity_columns]
        fields = sorted(set(columns) - ignored - set(identity_columns))
        field_indices = [columns.index(field) for field in fields]
        groups = defaultdict(Counter)
        for line in lines[1:]:
            row = line.split('\t')
            if len(row) != len(columns):
                raise ValueError('invalid metadata row width')
            identity = tuple(row[i] for i in identity_indices)
            groups[identity][tuple(row[i] for i in field_indices)] += 1
        return fields, groups

    try:
        source_fields, source_rows = group_rows(source)
        target_fields, target_rows = group_rows(target)
    except ValueError:
        return {'same': False, 'summary': '明细格式异常，无法比较'}
    if source_fields is not None and target_fields is not None and source_fields != target_fields:
        return {'same': False, 'summary': '两端返回字段不同，无法完整比较（目标端缺少 %s，源端缺少 %s）' % (
            '、'.join(sorted(set(source_fields) - set(target_fields))) or '无',
            '、'.join(sorted(set(target_fields) - set(source_fields))) or '无')}
    fields = source_fields or target_fields or []
    differences = []
    source_only = target_only = 0
    for identity in sorted(source_rows.keys() | target_rows.keys()):
        left = source_rows.get(identity, Counter())
        right = target_rows.get(identity, Counter())
        definition_index = fields.index('VIEW_DEFINITION') if key == 'views' and 'VIEW_DEFINITION' in fields else None
        unreadable = definition_index is not None and any(
            row[definition_index] in ('', 'NULL') for row in left.keys() | right.keys())
        if left == right and not unreadable:
            continue
        if key == 'bindings':
            signature = next(iter(left or right))[fields.index('SQL_DIGEST')] if 'SQL_DIGEST' in fields else ''
            if not signature or signature == 'NULL':
                signature = 'SHA256 ' + hashlib.sha256(identity[1].encode('utf-8')).hexdigest()[:12]
            name = '%s（默认库 %s）' % (signature, identity[0] or '无')
        else:
            name = '.'.join(identity)
        source_only += sum((left - right).values())
        target_only += sum((right - left).values())
        if not left or not right:
            status = 'source_only' if left else 'target_only'
            differences.append({'object': name, 'status': status})
            continue
        if left != right:
            changed = [field for i, field in enumerate(fields)
                       if Counter(row[i] for row in left.elements()) != Counter(row[i] for row in right.elements())]
            if unreadable and 'VIEW_DEFINITION' in changed:
                changed.remove('VIEW_DEFINITION')
            if changed or not unreadable:
                differences.append({'object': name, 'status': 'changed', 'fields': changed or ['记录组合']})
        if unreadable:
            differences.append({'object': name, 'status': 'unverified', 'fields': ['VIEW_DEFINITION']})
    counts = Counter(item['status'] for item in differences)
    if differences:
        summary = '目标端缺少 %d 项，源端缺少 %d 项，内容不同 %d 项，无法核实 %d 项' % (
            counts['source_only'], counts['target_only'], counts['changed'], counts['unverified'])
    elif source_rows:
        summary = '逐项比对一致，两端各 %d 项' % (len(source) - 1)
    else:
        summary = '两端均无记录'
    return {'same': not differences, 'source_only_rows': source_only, 'target_only_rows': target_only,
            'summary': summary, 'differences': differences}


def _precheck_accounts(config):
    from .cutover_mode import account, grant_signature

    nonce = uuid.uuid4().hex
    # A per-run fingerprint stays in memory. Never select the stored verifier itself.
    sql = ('SELECT HEX(User),HEX(Host),plugin,account_locked, '
           "CASE WHEN LOWER(plugin) = 'mysql_native_password' "
           "THEN SHA2(CONCAT('%s',COALESCE(authentication_string,'')),256) ELSE NULL END FROM mysql.user" % nonce)

    def snapshot(side):
        connection = config[side]
        result = {}
        for user, host, plugin, locked, fingerprint in _query_rows(config, connection, sql):
            who = account(bytes.fromhex(user).decode('utf-8'), bytes.fromhex(host).decode('utf-8'))
            grants = [row[0] for row in _query_rows(config, connection, 'SHOW GRANTS FOR ' + who)]
            if not grants:
                raise ValueError('empty grants')
            result[who] = {'plugin': plugin.lower(), 'locked': locked, 'fingerprint': fingerprint,
                           'grants': grant_signature(grants), 'roles': set()}
        if not result:
            raise ValueError('empty account inventory')
        for user, host, role, role_host in _query_rows(config, connection,
                'SELECT HEX(USER),HEX(HOST),HEX(DEFAULT_ROLE_USER),HEX(DEFAULT_ROLE_HOST) FROM mysql.default_roles'):
            decode = lambda value: bytes.fromhex(value).decode('utf-8')
            result[account(decode(user), decode(host))]['roles'].add(account(decode(role), decode(role_host)))
        return result

    source, target = snapshot('source'), snapshot('target')
    result = {'source_only': sorted(source.keys() - target.keys()),
              'target_only': sorted(target.keys() - source.keys()), 'different': {}, 'password_unverified': []}
    for who in sorted(source.keys() & target.keys()):
        left, right = source[who], target[who]
        different = [field for field in ('plugin', 'locked', 'grants', 'roles') if left[field] != right[field]]
        if left['plugin'] == right['plugin'] == 'mysql_native_password' and all(
                re.fullmatch(r'[0-9a-f]{64}', item['fingerprint'], re.I) for item in (left, right)):
            if left['fingerprint'] != right['fingerprint']:
                different.append('password_verifier')
        else:
            result['password_unverified'].append(who)
        if different:
            result['different'][who] = different
    return result


def run_precheck(config):
    run_id = _new_run_id()
    run_dir = os.path.join(config['output_dir'], 'precheck_' + run_id)
    os.makedirs(run_dir, mode=0o700)
    started_at = datetime.datetime.now().strftime('%Y-%m-%d %H:%M:%S.%f')
    checks = []
    details = {}
    queries = [
        ('views', '视图', 'SELECT TABLE_SCHEMA,TABLE_NAME,VIEW_DEFINITION,DEFINER,SECURITY_TYPE, '
         'CHECK_OPTION,IS_UPDATABLE,CHARACTER_SET_CLIENT,COLLATION_CONNECTION FROM information_schema.VIEWS '
         "WHERE TABLE_SCHEMA NOT IN ('mysql','information_schema','performance_schema','metrics_schema','sys','tidb_cdc')"),
        ('sequences', '序列', 'SELECT * FROM information_schema.SEQUENCES'),
        ('bindings', '全局 SQL 绑定', 'SHOW GLOBAL BINDINGS'),
        ('dm', 'DM 元数据', "SELECT SCHEMA_NAME FROM information_schema.SCHEMATA WHERE SCHEMA_NAME = 'dm_meta'"),
    ]
    total = len(queries) + 2

    def checking(label):
        console('  [%02d/%02d] 正在检查 %s' % (len(checks) + 1, total, label), 'ok')

    console('TiDB 迁移预检查  |  批次 ' + run_id)
    console('\n检查进度')
    checking('CDC 延迟及准备情况')
    try:
        details['cdc'] = _precheck_cdc(config)
        failures = sum(task['status'] != 'PASS' for task in details['cdc'])
        limit = config.get('cdc_max_lag_seconds', 0)
        lag_rule = 'checkpoint 和 resolved 延迟上限均为 %g 秒' % limit if limit else '未启用延迟阈值'
        checks.append({'key': 'cdc', 'name': 'CDC 延迟及准备情况', 'status': 'FAIL' if failures else 'PASS',
                       'summary': '%d 个任务，%d 个异常，%s' % (len(details['cdc']), failures, lag_rule)})
    except Exception as exc:
        details['cdc'] = {'error': type(exc).__name__, 'message': str(exc) if isinstance(exc, ConfigError) else 'CDC API 查询失败'}
        checks.append({'key': 'cdc', 'name': 'CDC 延迟及准备情况', 'status': 'ERROR', 'summary': details['cdc']['message']})

    for key, label, sql in queries:
        checking(label)
        details[key] = {}
        messages = []
        snapshots = {}
        status = 'INFO' if key == 'dm' else 'PASS'
        for side in ('source', 'target'):
            side_name = '源端' if side == 'source' else '目标端'
            try:
                # Escaped batch output keeps each row on one line even for multiline SQL.
                data = _run_mysql(config, config[side], sql, raw=False, headers=True)
                lines = data.splitlines()
                path = os.path.join(run_dir, '%s_%s.tsv' % (side, key))
                fd = os.open(path, os.O_WRONLY | os.O_CREAT | os.O_EXCL, 0o600)
                with os.fdopen(fd, 'w', encoding='utf-8') as handle:
                    handle.write(data)
                count = max(0, len(lines) - 1)
                details[key][side] = {'count': count, 'path': path}
            except Exception as exc:
                if key != 'dm':
                    status = 'ERROR'
                reason = _precheck_query_error(exc)
                details[key][side] = {'error': reason}
                messages.append('%s查询失败（%s）' % (side_name, reason))
                continue
            if key != 'dm':
                snapshots[side] = lines
                messages.append('%s %d 项' % (side_name, count))
            elif not count:
                messages.append('%s未发现 dm_meta，跳过账号检查' % side_name)
            else:
                info = details[key][side]
                info['dmsyncnew_present'] = None
                try:
                    matches = _run_mysql(config, config[side],
                        "SELECT COUNT(*) FROM mysql.user WHERE BINARY User = 'dmsyncnew'").strip()
                    if not matches.isdigit():
                        raise ValueError('invalid account count')
                    info['dmsyncnew_present'] = int(matches) > 0
                    messages.append('%s有 dm_meta，dmsyncnew %s' %
                                    (side_name, '存在' if info['dmsyncnew_present'] else '不存在'))
                except Exception as exc:
                    info['dmsyncnew_error'] = _precheck_query_error(exc)
                    messages.append('%s有 dm_meta，dmsyncnew 查询失败（%s）' %
                                    (side_name, info['dmsyncnew_error']))
        check = {'key': key, 'name': label, 'status': status, 'summary': '，'.join(messages)}
        if len(snapshots) == 2:
            comparison = _compare_metadata(snapshots['source'], snapshots['target'], key)
            check['comparison'] = comparison
            if not comparison['same']:
                check['status'] = 'FAIL'
            check['summary'] = comparison['summary']
        elif key == 'dm' and all(info.get('count') == 0 for info in details[key].values()):
            check['summary'] = '两端均未发现 dm_meta，跳过 dmsyncnew 检查'
        checks.append(check)
    checking('账号权限及认证')
    try:
        accounts = _precheck_accounts(config)
        details['accounts'] = accounts
        if any(accounts.values()):
            status = 'FAIL'
            summary = '目标端缺少 %d 个，源端缺少 %d 个，配置不同 %d 个，密码未核实 %d 个' % tuple(
                len(accounts[key]) for key in ('source_only', 'target_only', 'different', 'password_unverified'))
        else:
            status = 'PASS'
            summary = '两端账号、权限、角色及认证配置比对一致'
        checks.append({'key': 'accounts', 'name': '账号权限及认证', 'status': status, 'summary': summary})
    except Exception as exc:
        details['accounts'] = {'error': _precheck_query_error(exc)}
        checks.append({'key': 'accounts', 'name': '账号权限及认证', 'status': 'ERROR',
                       'summary': '无法对比（%s）' % details['accounts']['error']})
    passed = all(check['status'] in ('PASS', 'INFO') for check in checks)
    result = {'run_id': run_id, 'run_kind': 'precheck', 'report_version': 2, 'started_at': started_at,
              'finished_at': datetime.datetime.now().strftime('%Y-%m-%d %H:%M:%S.%f'),
              'status': 'PRECHECK_PASS' if passed else 'PRECHECK_FAIL', 'checks': checks,
              'details': details, 'result_path': os.path.join(run_dir, 'precheck_result.json'),
              'report_path': os.path.join(run_dir, 'precheck_report.txt')}
    fd = os.open(result['result_path'], os.O_WRONLY | os.O_CREAT | os.O_EXCL, 0o600)
    with os.fdopen(fd, 'w', encoding='utf-8') as handle:
        json.dump(result, handle, ensure_ascii=False, indent=2)
    fd = os.open(result['report_path'], os.O_WRONLY | os.O_CREAT | os.O_EXCL, 0o600)
    with os.fdopen(fd, 'w', encoding='utf-8') as handle:
        handle.write(format_precheck_report(result, run_dir))
    return result


def monitor(config):
    first = True
    while True:
        if first and not config["run_immediately"]:
            time.sleep(config["interval_seconds"])
        first = False
        try:
            with SingleInstanceLock(config["lock_file"]):
                result = run_once(config)
                print_result(result)
        except Exception as exc:
            print("ERROR: %s" % exc, file=sys.stderr)
        time.sleep(config["interval_seconds"])


def main(argv=None):
    parser = argparse.ArgumentParser(prog="python3 -m tidb_cutover", description="TiDB Cutover Kit")
    parser.add_argument("--version", action="version", version="TiDB Cutover Kit " + __version__)
    parser.add_argument("command", choices=("init", "check-once", "monitor", "precheck", "precheck-report",
                        "cutover-check", "cutover", "cutover-status", "cutover-report", "cutover-resume", "cutover-rollback"))
    parser.add_argument("--config")
    parser.add_argument("--execute", action="store_true", help="Mode 3: execute database/CDC mutations")
    parser.add_argument("--run-dir", help="Original batch directory for reports/status/resume/rollback")
    parser.add_argument("--rollback", choices=("R1", "R2"))
    args = parser.parse_args(argv)
    try:
        if args.command in ('precheck-report', 'cutover-report'):
            if not args.run_dir:
                raise ConfigError('%s 需要 --run-dir 指定原批次目录' % args.command)
            run_dir = os.path.abspath(args.run_dir)
            is_cutover = args.command == 'cutover-report'
            filename = 'cutover_state.json' if is_cutover else 'precheck_result.json'
            with open(os.path.join(run_dir, filename), encoding='utf-8') as handle:
                saved = json.load(handle)
            if is_cutover:
                from .cutover_mode import format_cutover_report
                report = format_cutover_report(saved, run_dir)
            else:
                report = format_precheck_report(saved, run_dir)
            print(report, end='')
            return 0
        if not args.config:
            raise ConfigError('请使用 --config 指定配置文件')
        config = load_config(args.config, require_sync_diff=args.command in ('init', 'check-once', 'monitor'))
        if args.command.startswith('cutover'):
            from .cutover_mode import run_command
            if args.command == 'cutover-check' and args.execute:
                raise ConfigError('cutover-check is read-only; use cutover --execute')
            return run_command(config, args)
        if args.command == "init":
            get_latest_syncpoint(config)
            _ensure_history_table(config)
            print("configuration, MySQL CLI and Syncpoint are ready")
            return 0
        if args.command == "check-once":
            with SingleInstanceLock(config["lock_file"]):
                result = run_once(config)
            print_result(result)
            return 0 if result["status"] == RunStatus.EQUAL else 2
        if args.command == "precheck":
            # precheck only reads CDC status. It does
            # not start sync_diff, so it may run while monitor is validating.
            result = run_precheck(config)
            print_precheck(result)
            return 0 if result["status"] == "PRECHECK_PASS" else 2
        monitor(config)
        return 0
    except (ConfigError, CommandError, IOError) as exc:
        console("ERROR: %s" % exc, 'error', stream=sys.stderr)
        return 1


if __name__ == "__main__":
    sys.exit(main())
