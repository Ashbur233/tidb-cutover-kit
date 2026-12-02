#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""Mode 3. Standard library only; no remote mutation without --execute."""
from __future__ import print_function

import configparser
import concurrent.futures
import copy
import csv
import datetime
import glob
import json
import os
import re
import shlex
import shutil
import sys
import time
import unicodedata
import urllib.error
import urllib.parse
import urllib.request
import uuid
from collections import Counter

from .small_mode import (ConfigError, CommandError, SingleInstanceLock, _query_rows,
                        _run_mysql, parse_duration, _tso_lag_seconds,
                        _matches_table_pattern, _http_error_code, get_current_tso, console as emit_console)
from .traffic_workload import TrafficError, read_endpoint_state, resolve_state_path, write_endpoint_state


class CutoverError(Exception):
    pass


PREFLIGHT_STEP = '切换前置检查'
SOURCE_DRAIN_STEP = '源端摘流'
TARGET_FENCE_STEP = '目标业务写入隔离'
SOURCE_FENCE_STEP = '源端回收写权限并复核会话'
FORWARD_READY_STEP = '全部正向链路追平'
FORWARD_STOP_STEP = '暂停全部正向链路'
REVERSE_READY_STEP = '创建并验证全部反向链路'
REVERSE_CREATE_STEP = '按启动位点创建反向链路'
TARGET_RELEASE_STEP = '目标端放流'
WORKFLOW_VERSION = 2
COMPLETED_STATUS = 'MOCK_TGW_COMPLETED_BUSINESS_UNCONFIRMED'
REPORT_NAME = 'cutover_report.txt'
KILL_SECONDS_PER_CONNECTION = 0.05
KILL_ESTIMATE_RESTART_LIMIT = 20.0
CUTOVER_WINDOW_TARGET = 50.0
SESSION_PREVIEW_LIMIT = 5
OBSERVATION_REPORT_INTERVAL = 15.0
TSO_DISPLAY_ZONE = datetime.timezone(datetime.timedelta(hours=8))
TSO_DISPLAY_TIMEOUT = 2.0
TSO_LABELS = {'initial_source_ts': '启动时源端时间', 'initial_target_ts': '启动时目标端时间',
              'source_stop_ts': '源端停写时间', 'reverse_start_ts': '反向 CDC 起点时间',
              'reverse_ready_ts': '反向 CDC 要求追平时间', 'target_stop_ts': '目标端停写时间'}

STATUS_LABELS = {
    'CHECKED': '只读检查通过',
    'CHECK_FAILED': '只读检查未通过',
    'MANUAL_RECOVERY_REQUIRED': '流程中止，等待恢复判断',
    COMPLETED_STATUS: '切换编排完成，业务待核实',
    'R1_MOCK_TGW_BUSINESS_UNCONFIRMED': 'R1 数据库和 CDC 步骤完成，业务待核实',
    'R2_MOCK_TGW_BUSINESS_UNCONFIRMED': 'R2 数据库和 CDC 步骤完成，业务待核实',
}

STEP_PURPOSES = {
    PREFLIGHT_STEP: '核对两端集群、保护账号、权限、活跃事务和同步任务，保存操作前快照。',
    SOURCE_DRAIN_STEP: '模拟 TGW 摘流。启用联动时，暂停业务探针发往源端的新请求。',
    TARGET_FENCE_STEP: '反向链路就绪后回收目标业务写权限并清理连接，避免目标端在放流前继续写入。',
    '源端立即清理会话': '终止源端各 TiDB 节点的现有连接，包括空闲连接。',
    SOURCE_FENCE_STEP: '回收原源端非保护账号写权限，复核授权和事务。',
    '记录源端停写位点': '采集源端 TSO，作为正向链路必须覆盖的停写边界。',
    FORWARD_READY_STEP: '确认每条正向任务的 checkpoint 和 resolved 都覆盖源端停写位点。',
    FORWARD_STOP_STEP: '暂停已追平的正向任务，避免正反向链路同时运行。',
    '生成并核对目标端自增 ID 刷新清单': '核对目标端自增位点，发现落后时停在放流前，交由人工处理。',
    REVERSE_READY_STEP: '确认反向任务可用，且进度覆盖目标端要求的位点。',
    REVERSE_CREATE_STEP: '用开跑时记录的原目标端 TSO 创建反向任务，确认任务身份和运行状态。',
    TARGET_RELEASE_STEP: '再次核实两端权限和 CDC 状态，模拟目标端放流。',
    '放流后检查': '核对反向 CDC 进度，观察目标端连接、事务和同步延迟。',
    'R1 核实集群拓扑': '核对当前连接仍指向原批次的两端集群。',
    'R1 保持目标隔离': '保证目标保持停写，再恢复正向链路。',
    'R1 暂停已创建反向任务': '核对本批次反向任务归属并暂停，避免与正向链路同时运行。',
    'R1 恢复本次暂停的正向任务': '恢复本批次暂停的正向链路并核实状态。',
    'R1 恢复源端原权限': '按切换前快照恢复并复核源端业务权限。',
    'R1 恢复源端流量': '模拟恢复源端 TGW 权重。',
    'R1 源端连接及同步检查': '观察恢复后的源端连接、事务和正向同步状态。',
    'R2 核实链路、隔离状态和清理范围': '确认具备 R2 条件，核对任务归属和清理范围。',
    'R2 目标端摘流': '模拟目标端 TGW 摘流，准备停止业务写入。',
    'R2 目标端回收写权限': '撤回目标端的业务写权限。',
    'R2 目标端立即清理会话': '清理目标业务连接和事务，建立停写边界。',
    'R2 记录目标端停写位点': '记录或复用目标端停写 TSO，作为反向追平边界。',
    'R2 全部反向链路追平': '确保目标端停写前的业务写入已复制回原源端。',
    'R2 暂停全部反向链路': '暂停已追平的反向任务，准备清理本批次任务。',
    'R2 移除本批次反向任务并确认': '按批次归属移除反向任务，并复查任务已不存在。',
    'R2 删除原源端 tidb_cdc 库并确认': '核对使用范围后清理反向 Syncpoint 元数据。',
    'R2 恢复源端原权限': '复核 R2 安全条件后，恢复并核对源端权限。',
    'R2 恢复源端流量': '模拟恢复源端 TGW 权重。',
}


def mysql_error_code(error):
    match = re.search(r'\bERROR\s+(\d+)\b', str(error))
    return match.group(1) if match else None


def failure_reason(error):
    if isinstance(error, (CutoverError, ConfigError)):
        return str(error)
    if isinstance(error, KeyboardInterrupt):
        return '收到中断信号（如 Ctrl+C）'
    if isinstance(error, EOFError):
        return '交互输入已关闭，未收到确认'
    if isinstance(error, CommandError):
        code = mysql_error_code(error)
        if code:
            descriptions = {'1045': '连接认证失败', '1049': '数据库不存在',
                            '1142': 'SQL 操作权限不足', '1146': '表不存在',
                            '2003': '数据库连接失败', '2013': '数据库连接中断'}
            return 'MYSQL_ERROR_%s：%s' % (code, descriptions.get(code, 'SQL 执行失败'))
        if str(error) == 'mysql query timed out':
            return 'MySQL 查询超时'
    # Do not expose raw SQL errors, which can include credentials or business data.
    return type(error).__name__


def now():
    return datetime.datetime.now().strftime('%Y-%m-%d %H:%M:%S.%f')


def positive_tso(value):
    try:
        return max(0, int(value))
    except (TypeError, ValueError):
        return 0


def format_tso_time(value, parsed=None):
    tso = positive_tso(value)
    if not tso:
        return '未取得'
    if parsed and tso in parsed:
        return parsed[tso] + ' UTC+08:00'
    seconds, milliseconds = divmod(tso >> 18, 1000)
    try:
        timestamp = datetime.datetime.fromtimestamp(seconds, TSO_DISPLAY_ZONE)
    except (OverflowError, OSError, ValueError):
        return '无法解析（TSO=%d）' % tso
    return '%s.%03d UTC+08:00' % (timestamp.strftime('%Y-%m-%d %H:%M:%S'), milliseconds)


def format_cdc_times(checkpoint, resolved, boundary=None, parsed=None):
    lines = ['CDC 已同步时间  ' + format_tso_time(checkpoint, parsed),
             'CDC 推进时间    ' + format_tso_time(resolved, parsed)]
    if boundary is not None:
        lines.append('要求覆盖时间    ' + format_tso_time(boundary, parsed))
    return lines


def console(message, level=None, stream=None):
    emit_console('\n'.join('  ' + line if line else '' for line in message.split('\n')), level, stream)


def section(title, level=None, stream=None):
    columns = shutil.get_terminal_size((76, 24)).columns
    width = min(88, columns)
    title_width = sum(2 if unicodedata.east_asian_width(char) in ('W', 'F') else 1 for char in title)
    padding = width - title_width - 2
    if padding >= 4:
        left = padding // 2
        title = ' ' * ((columns - width) // 2) + '─' * left + ' ' + title + ' ' + '─' * (padding - left)
    emit_console('\n' + title, level, stream)


def literal(value):
    return "'" + str(value).replace('\\', '\\\\').replace("'", "''") + "'"


def account(user, host):
    return literal(user) + '@' + literal(host)


def split_sql_list(value):
    # Commas inside column lists, quoted identifiers and account names are kept.
    return re.split(r",\s*(?![^()]*\))(?![^`]*`(?:[^`]*`[^`]*`)*[^`]*$)(?![^']*'(?:[^']*'[^']*')*[^']*$)", value)


def grant_signature(grants):
    result = set()
    for stmt in grants:
        m = re.match(r'^GRANT (.+) ON (.+) TO (.+?)( WITH GRANT OPTION)?$', stmt, re.I)
        if m:
            for privilege in split_sql_list(m.group(1)):
                if privilege.strip().upper() != 'USAGE':
                    scope = re.sub(r'`([A-Za-z_][A-Za-z0-9_$]*)`', r'\1', m.group(2))
                    result.add((privilege.strip().upper(), scope, m.group(3), bool(m.group(4))))
        else:
            result.add((stmt,))
    return result


def default_role_sql(who, roles):
    return 'SET DEFAULT ROLE %s TO %s' % (', '.join(roles) or 'NONE', who)


def permission_plan(who, grants, role_grants, stack=None):
    read, roles = set(), []
    stack = set(stack or [])
    if who in stack:
        raise CutoverError('角色授权存在循环：%s' % who)
    stack.add(who)
    for sql in grants:
        if re.search(r'IDENTIFIED|AUTHENTICATION|;|\x00', sql, re.I):
            raise CutoverError('授权包含认证信息或不支持的语法；未修改权限')
        m = re.match(r'^GRANT (.+) ON (.+) TO (.+?)(?: WITH GRANT OPTION)?$', sql, re.I)
        if m:
            if m.group(3) != who:
                raise CutoverError('授权账号与快照账号不一致')
            for privilege in split_sql_list(m.group(1)):
                privilege = privilege.strip()
                if privilege.upper() == 'ALL PRIVILEGES':
                    read.add('GRANT SELECT ON %s TO %s' % (m.group(2), who))
                    read.add('GRANT SHOW VIEW ON %s TO %s' % (m.group(2), who))
                elif re.match(r'^(SELECT(?:\s*\(.*\))?|SHOW VIEW)$', privilege, re.I):
                    read.add('GRANT %s ON %s TO %s' % (privilege, m.group(2), who))
            continue
        m = re.match(r'^GRANT (.+) TO (.+?)(?: WITH ADMIN OPTION)?$', sql, re.I)
        if not m or m.group(2) != who:
            raise CutoverError('无法解析授权；未修改权限')
        for role in split_sql_list(m.group(1)):
            role = role.strip()
            if role not in role_grants:
                raise CutoverError('无法读取角色授权：%s' % role)
            roles.append(role)
            inherited = permission_plan(role, role_grants[role], role_grants, stack)
            for stmt in inherited['read_grants']:
                read.add(stmt.rsplit(' TO ', 1)[0] + ' TO ' + who)
    return {'roles': sorted(set(roles)), 'read_grants': sorted(read)}


def check_protection(protected, controllers, sink_accounts):
    missing = sorted(set(controllers + sink_accounts) - set(protected))
    if missing:
        raise CutoverError('控制或同步账号不在 protected_users 中：%s' % ', '.join(missing))


def progress(detail):
    def number(*keys):
        for key in keys:
            if detail.get(key) is not None:
                return int(detail[key] or 0)
        return 0
    return number('checkpoint_ts', 'checkpoint_tso'), number('resolved_ts')


def covers_boundary(detail, boundary):
    checkpoint, resolved = progress(detail)
    return min(checkpoint, resolved) >= int(boundary) > 0


def release_covers_boundary(detail, boundary):
    checkpoint, resolved = progress(detail)
    if detail.get('state') == 'stopped' and resolved == 0:
        return checkpoint >= int(boundary) > 0
    return min(checkpoint, resolved) >= int(boundary) > 0


def caught_up(detail, boundary):
    return detail.get('state') == 'normal' and not detail.get('error') and covers_boundary(detail, boundary)


def reverse_payload(detail, reverse_id, start_ts, sink_uri):
    config = copy.deepcopy(detail.get('config') or {})
    if not config.get('filter', {}).get('rules'):
        raise CutoverError('正向任务缺少明确 filter.rules')
    # Direction-specific overrides are explicit, never copied from status JSON.
    config['enable_sync_point'] = True
    config['check_gc_safe_point'] = True
    sink = config.get('sink') or {}
    if urllib.parse.urlsplit(sink_uri).scheme in ('mysql', 'tidb'):
        # Older detail APIs emit protocol=""; newer SQL sinks require it unset.
        if sink.get('protocol') not in (None, ''):
            raise CutoverError('反向 SQL sink 不支持非空 sink.protocol；请核实正向任务配置')
        sink.pop('protocol', None)
    return {'changefeed_id': reverse_id, 'start_ts': int(start_ts),
            'sink_uri': sink_uri, 'replica_config': config}


def redact(value):
    if isinstance(value, dict):
        return {k: ('<redacted>' if any(s in k.lower() for s in
                ('password', 'token', 'sink_uri', 'authorization', 'secret')) else redact(v))
                for k, v in value.items()}
    if isinstance(value, list):
        return [redact(v) for v in value]
    if isinstance(value, str):
        return re.sub(r'(?i)(mysql|tidb|https?)://[^\s"\']+', '<redacted-uri>', value)
    return value


def atomic_write(path, write):
    temp = path + '.tmp'
    fd = os.open(temp, os.O_WRONLY | os.O_CREAT | os.O_TRUNC, 0o600)
    with os.fdopen(fd, 'w', encoding='utf-8') as handle:
        write(handle)
        handle.flush()
        os.fsync(handle.fileno())
    os.replace(temp, path)


def atomic_json(path, value):
    atomic_write(path, lambda handle: json.dump(value, handle, ensure_ascii=False, indent=2, sort_keys=True))


def command_line(command, config_path, run_dir, extra=()):
    parts = ['python3', '-m', 'tidb_cutover', command, '--config', config_path, '--execute']
    parts.extend(extra)
    parts.extend(['--run-dir', run_dir])
    return ' '.join(shlex.quote(str(part)) for part in parts)


def count_sleep_sessions(sessions):
    return sum(1 for session in sessions if str(session.get('command', '')).lower() == 'sleep')


def estimate_session_kill(groups):
    counts = {instance: len(sessions) for instance, sessions in groups.items()}
    total = sum(counts.values())
    workers = sum(1 for count in counts.values() if count)
    serial = round(total * KILL_SECONDS_PER_CONNECTION, 6)
    parallel = round(max(counts.values(), default=0) * KILL_SECONDS_PER_CONNECTION, 6)
    speedup = serial / parallel if parallel else 0.0
    return {'counts': counts, 'total': total, 'workers': workers, 'serial_seconds': serial,
            'estimated_seconds': parallel, 'speedup': speedup,
            'efficiency': speedup / workers if workers else 0.0,
            'rate': total / parallel if parallel else 0.0}


def kill_estimate_summary(side, plan):
    return '%s %d 条  |  %d 个节点并发  |  串行 %.2f 秒 → 并发 %.2f 秒  |  %.2f 倍，效率 %.0f%%，约 %.1f 条/秒' % (
        side, plan['total'], plan['workers'], plan['serial_seconds'], plan['estimated_seconds'],
        plan['speedup'], plan['efficiency'] * 100, plan['rate'])


def cutover_window_summary(event):
    return '摘流至放流 %.2f 秒  |  目标 ≤ %.0f 秒  |  %s' % (
        event['duration_seconds'], event['target_seconds'], '超时' if event['over_target'] else '达标')


def session_cleanup_summary(side, counts):
    if 'transaction_count' in counts:
        return '%s第%d轮，待清理连接=%d（活跃=%d，Sleep=%d），待清理事务=%d' % (
            side, counts['round'], counts['pending_count'],
            counts['pending_count'] - counts['pending_sleep_count'], counts['pending_sleep_count'],
            counts['transaction_count'])
    # Older batch reports recorded protection and transaction counts by account.
    return ('%s第%d轮，待处理业务连接=%d（活跃=%d，Sleep=%d），'
            '受保护连接=%d（Sleep=%d），待处理业务事务=%d' % (
                side, counts['round'], counts['pending_count'],
                counts['pending_count'] - counts['pending_sleep_count'], counts['pending_sleep_count'],
                counts['protected_count'], counts['protected_sleep_count'], counts['business_transaction_count']))


def session_kill_instance_summary(side, event):
    summary = '%s第%d轮，节点=%s，待清理=%d，终止=%d，执行前退出=%d，用时 %.2f 秒' % (
        side, event['round'], event['instance'], event['pending_count'], event['killed'],
        event['disappeared'], event['duration_seconds'])
    if event['killed'] and event['duration_seconds']:
        summary += '，约 %.1f 条/秒' % (event['killed'] / event['duration_seconds'])
    if event.get('reason'):
        summary += '，失败原因：' + event['reason']
    return summary


def permission_restrict_summary(side, counts):
    return '%s已复核账号 %d 个  |  净移除授权项 %d 个  |  已执行 REVOKE %d 条  |  %.2f 秒' % (
        side, counts['accounts'], counts['removed_grants'], counts['revoke_statements'], counts['duration_seconds'])


def report_step_facts(events):
    sides = {'source': '源端', 'target': '目标端'}
    forward_checks = []
    for event in events:
        action = event['action']
        side = sides.get(event.get('side'), '当前端')
        if action == 'preflight_active_transactions':
            if 'connection_count' in event:
                yield '%s连接统计：连接 %d，活跃 %d，空闲（Sleep）%d' % (
                    side, event['connection_count'], event['active_count'], event['sleep_count'])
            yield '%s活跃事务样本 %d 条' % (side, len(event['transactions']))
        elif action == 'sessions_cleared':
            counts = event['counts']
            yield '%s会话清理：终止 %s 个，执行前已退出 %s 个' % (side, counts['killed'], counts['disappeared'])
        elif action == 'session_cleanup_round':
            yield session_cleanup_summary(side, event)
            if event.get('sessions_file'):
                yield '完整连接清单：' + event['sessions_file']
        elif action == 'session_cleanup_recheck':
            yield '%s第%d轮复查：连接 %d，事务 %d' % (
                side, event['round'], event['connections'], event['transactions'])
        elif action == 'session_kill_estimate':
            for key in event.get('budget_sides', ('source', 'target')):
                yield kill_estimate_summary(sides[key], event['plans'][key])
            yield 'KILL 合计预估 %.2f 秒，上限 %.0f 秒' % (event['estimated_seconds'], event['limit_seconds'])
        elif action == 'session_kill_instance':
            yield session_kill_instance_summary(side, event)
        elif action == 'permission_restrict_files':
            yield '%s回收 SQL：%s' % (side, event['restrict_sql'])
            yield '%s原授权快照 SQL：%s' % (side, event['original_grants_sql'])
        elif action == 'permission_restrict_summary':
            yield permission_restrict_summary(side, event)
        elif action == 'session_summary':
            yield '%s会话统计：连接 %d，活跃 %d，Sleep %d' % (
                side, event['connection_count'], event['active_count'], event['sleep_count'])
            for index, transaction in enumerate(event.get('top_transactions', []), 1):
                yield '%s长事务 TOP %d：用户=%s 会话=%s 节点=%s 时长=%s 秒 写缓冲=%s 字节' % (
                    side, index, transaction.get('user'), transaction.get('session_id'),
                    transaction.get('instance'), transaction.get('age_seconds'),
                    transaction.get('buffer_bytes'))
        elif action == 'session_kill_exhausted':
            yield '%s会话清理超过 %d 轮：剩余连接 %d 个，事务 %d 个' % (
                side, event.get('rounds', 0), len(event.get('remaining_sessions', [])),
                len(event.get('remaining_transactions', [])))
        elif action == 'session_kill_restart_recommended':
            yield '%s并发 KILL 预计 %.2f 秒，超过 20 秒，建议重启 TiDB Server；待处理连接 %d 个' % (
                side, event.get('estimated_seconds', 0), event.get('total', 0))
        elif action == 'tgw_mock':
            yield 'TGW 模拟动作：' + event['message']
        elif action == 'probe_switched':
            yield '业务探针端点：%s → %s' % (event['previous'], event['active'])
        elif action in ('source_stop_boundary', 'target_stop_boundary', 'target_stop_boundary_reused',
                        'target_reverse_start', 'target_reverse_ready', 'r2_reverse_caught_up'):
            labels = {'source_stop_boundary': '源端停写 TSO', 'target_stop_boundary': '目标端停写 TSO',
                      'target_stop_boundary_reused': '复用目标端停写 TSO', 'target_reverse_start': '反向起点 TSO',
                      'target_reverse_ready': '反向追平要求 TSO', 'r2_reverse_caught_up': 'R2 已覆盖目标端停写 TSO'}
            point = event.get('tso', event.get('target_stop_ts'))
            yield '%s：%s（TSO=%s）' % (labels[action], format_tso_time(point), point)
        elif action == 'auto_increment_plan_saved':
            yield '自增表 %d 张，建议刷新 %d 张，详见 auto_increment_plan.json' % (event['tables'], event['suggested'])
        elif action == 'auto_random_skipped':
            yield 'AUTO_RANDOM 未纳入自增刷新：' + event.get('reason', '按自动分配策略处理')
        elif action in ('feed_stopped', 'reverse_visible', 'reverse_removed'):
            yield '任务 %s %s' % (event['feed_id'], {'feed_stopped': '已暂停',
                'reverse_visible': '已可见', 'reverse_removed': '已确认移除'}[action])
        elif action == 'reverse_syncpoint_pending':
            yield '曾等待任务 %s 的 Syncpoint：%s（要求 primary_ts >= %s）' % (
                event['feed_id'], {'TABLE_MISSING': '表尚未生成', 'ROW_MISSING': '无匹配记录',
                    'POINT_NOT_READY': '记录未达位点'}.get(event.get('status'), '尚未就绪'),
                event.get('required_primary_ts', '未记录'))
        elif action == 'reverse_syncpoint_skipped':
            yield '反向 CDC 要求覆盖时间：%s' % format_tso_time(event.get('required_primary_ts'))
        elif action == 'forward_boundary_check':
            forward_checks.append(event)
    if forward_checks:
        last = forward_checks[-1]
        failed = sum(1 for event in forward_checks if not event.get('covered'))
        suffix = '，其中 %d 次未覆盖' % failed if failed else ''
        yield '放流前正向位点复核 %d 次%s，最后状态=%s' % (len(forward_checks), suffix, last.get('state', '未知'))
        yield from format_cdc_times(last.get('checkpoint_ts'), last.get('resolved_ts'), last.get('boundary'))
    counts = Counter(event['action'] for event in events)
    for action, label in [('permissions_restricted', '已复核只读权限'), ('permissions_restored', '已复核恢复权限'),
                          ('business_observation', '已记录业务连接和事务采样')]:
        if counts[action]:
            yield '%s %d 次' % (label, counts[action])


def format_cutover_report(state, run_dir):
    """Render a readable snapshot from saved state without exposing account grants or raw inputs."""
    steps = []
    active = last_failure = last_completed = None
    last_action = guidance = candidate = None
    for event in state.get('events', []):
        action = event.get('action')
        if action == 'step_started':
            active = {'name': event['step'], 'start': event['at'], 'status': '未记录完成', 'events': []}
            steps.append(active)
        elif action in ('step_completed', 'step_failed', 'step_not_confirmed'):
            if active is None or active['name'] != event['step'] or action == 'step_not_confirmed':
                active = {'name': event['step'], 'events': []}
                steps.append(active)
            active.update(status={'step_completed': '完成', 'step_failed': '失败',
                                  'step_not_confirmed': '未执行'}[action], end=event['at'],
                          duration=event.get('duration_seconds'), reason=event.get('reason'))
            if action == 'step_completed':
                last_completed = event['step']
            else:
                last_failure = active
                last_failure['previous_step'] = last_completed
            active = None
        elif action in ('failed', 'recovery_failed') and last_action not in ('step_failed', 'step_not_confirmed'):
            name = active['name'] if active else '批次级检查（未记录具体步骤）'
            reason = event.get('reason', '未记录')
            status = '失败'
            if reason == '用户取消，现场已保留':
                status = '未执行'
                name = (TARGET_RELEASE_STEP + '（根据前一步推断）' if last_completed == REVERSE_READY_STEP
                        else '交互确认（旧批次未记录步骤）')
            last_failure = active or {'name': name, 'events': []}
            if active is None:
                steps.append(last_failure)
            last_failure.update(status=status, end=event['at'], reason=reason, previous_step=last_completed)
            active = None
        elif action == 'recovery_assessed':
            guidance = event.get('guidance')
            candidate = event.get('candidate')
        elif action == 'preflight_passed' and active is None and not steps:
            last_completed = PREFLIGHT_STEP
            steps.append({'name': PREFLIGHT_STEP, 'status': '完成', 'start': state.get('started_at'),
                          'end': event['at'], 'events': [item for item in state['events']
                                                       if item.get('action') == 'preflight_active_transactions']})
        elif active is not None and action:
            active['events'].append(event)
        last_action = action

    status = state.get('status', '未知')
    status_label = STATUS_LABELS.get(status)
    lines = ['TiDB 切换步骤报告', '=' * 60,
             '批次：' + os.path.basename(os.path.abspath(run_dir)),
             '当前状态：' + ('%s（%s）' % (status_label, status) if status_label else status),
             'TGW：模拟操作，实际权重未核验']
    window = next((event for event in reversed(state['events']) if event['action'] == 'cutover_window'), None)
    if window:
        lines.append('停写窗口：' + cutover_window_summary(window))
    lines.extend(['', '01 故障定位'])
    if last_failure:
        lines.extend(['最近中止步骤：' + last_failure['name'],
                      '时间：' + last_failure.get('end', '未记录'),
                      '原因：' + last_failure.get('reason', '未记录')])
        if last_failure.get('previous_step'):
            lines.append('中止前完成步骤：' + last_failure['previous_step'])
    elif not active:
        lines.append('没有记录到中止或失败。')
    if active:
        lines.append('已开始但未记录完成：' + active['name'])
    if last_completed:
        lines.append('最近完成步骤：' + last_completed)
    if guidance:
        lines.append('中止时的恢复判断：' + guidance)
    if state.get('recovery_path'):
        lines.append('已选择恢复路径：' + state['recovery_path'])
    lines.extend(['', '02 步骤记录'])
    for index, step in enumerate(steps, 1):
        lines.append('%02d. [%s] %s' % (index, step['status'], step['name']))
        if step['name'] in STEP_PURPOSES:
            lines.append('    目的：' + STEP_PURPOSES[step['name']])
        times = ['%s %s' % (label, step[key]) for key, label in [('start', '开始'), ('end', '记录时间')] if step.get(key)]
        if step.get('duration') is not None:
            times.append('耗时 %.2f 秒' % step['duration'])
        if times:
            lines.append('    ' + ' | '.join(times))
        if step.get('reason'):
            lines.append('    原因：' + step['reason'])
        lines.extend('    - ' + fact for fact in report_step_facts(step['events']))

    lines.extend(['', '03 已记录的同步位点'])
    for key, label in TSO_LABELS.items():
        if state.get(key):
            lines.append('  %s：%s（%s=%s）' % (label, format_tso_time(state[key]), key, state[key]))
    for link in state.get('links', []):
        lines.append('  %s → %s（覆盖 %d 张表）' % (link['forward_id'], link['reverse_id'], len(link.get('tables', []))))
        for direction, label in [('forward', '正向'), ('reverse', '反向')]:
            point = link.get(direction + '_progress')
            if point:
                lines.append('    %s CDC 位点' % label)
                checkpoint, resolved = point.get('checkpoint_ts'), point.get('resolved_ts')
                for text, tso in zip(format_cdc_times(checkpoint, resolved), (checkpoint, resolved)):
                    lines.append('      %s（TSO=%s）' % (text, tso or '未取得'))
        if link.get('reverse_syncpoint'):
            for label, value in zip(('上游时间', '下游时间'), link['reverse_syncpoint']):
                lines.append('    反向 Syncpoint %s：%s（TSO=%s）' % (label, format_tso_time(value), value))
    lines.extend(['', '04 人工处理与断点命令'])
    config_path = state.get('config_path', 'config.cutover.ini')
    if state.get('recovery_path'):
        lines.append('当前批次已进入%s，完成后请重新创建切换批次。' % state['recovery_path'])
    else:
        if candidate:
            lines.append('%s核实命令：' % candidate)
            lines.append('  ' + command_line('cutover-rollback', config_path, run_dir,
                                               ('--rollback', candidate)))
        if state.get('target_may_have_writes') and not (
                state.get('workflow_version') == WORKFLOW_VERSION and TARGET_RELEASE_STEP in state.get('steps', [])):
            lines.append('目标可能已经写入，完成 R2 前不要执行断点续跑。')
        else:
            lines.append('人工处理后继续未完成步骤：')
            lines.append('  ' + command_line('cutover-resume', config_path, run_dir))
    return redact('\n'.join(lines)) + '\n'


def load_options(config):
    parser = configparser.ConfigParser(interpolation=None)
    with open(config['config_path'], encoding='utf-8') as handle:
        parser.read_file(handle)
    if 'cutover' not in parser:
        raise ConfigError('缺少 [cutover] 配置，请参考 docs/cutover.md')
    section = parser['cutover']
    options = {}
    options['execution_mode'] = section.get('execution_mode', 'interactive')
    if options['execution_mode'] not in ('interactive', 'automatic'):
        raise ConfigError('execution_mode 必须是 interactive 或 automatic')
    options['protected_users'] = [s.strip() for s in section.get('protected_users', '').split(',') if s.strip()]
    for key, default in [('poll_interval', '5s'), ('session_timeout', '2m'),
                         ('catchup_timeout', '30m'), ('api_timeout', '10s'),
                         ('reverse_ready_timeout', '15m'), ('observe_timeout', '1m'),
                         ('syncpoint_max_age', '15m')]:
        options[key] = parse_duration(section.get(key, default))
    # Keep the key absent for old INI files so saved batch identities still match.
    if 'syncpoint_poll_interval' in section:
        options['syncpoint_poll_interval'] = parse_duration(section['syncpoint_poll_interval'])
    if 'forward_recheck_timeout' in section:
        options['forward_recheck_timeout'] = parse_duration(section['forward_recheck_timeout'])
    traffic_path = section.get('traffic_state_file', '').strip()
    if traffic_path:
        options['traffic_state_file'] = resolve_state_path(traffic_path, config['config_path'])
    options['max_lag'] = parse_duration(section.get('max_lag', '1m'))
    options['forward_api_url'] = section.get('forward_api_url', config.get('cdc_api_url', '')).rstrip('/')
    options['reverse_api_url'] = section.get('reverse_api_url', '').rstrip('/')
    options['namespace'] = section.get('namespace', 'default')
    options['reverse_prefix'] = section.get('reverse_prefix', 'reverse-')
    options['changefeeds'] = [s.strip() for s in section.get('changefeeds', '*').split(',') if s.strip()]
    options['reverse_cluster_id'] = section.get('reverse_cluster_id', 'default')
    if not options['forward_api_url'] or not options['reverse_api_url']:
        raise ConfigError('必须配置正向和反向 TiCDC API 地址')
    for url in (options['forward_api_url'], options['reverse_api_url']):
        parsed = urllib.parse.urlsplit(url)
        if parsed.scheme not in ('http', 'https') or not parsed.hostname or parsed.username:
            raise ConfigError('TiCDC API 地址格式错误，不支持 URL 内嵌认证')
    return options


class Backend(object):
    def __init__(self, config, options):
        self.config, self.options = config, options

    def rows(self, side, sql, timeout=None):
        if timeout is None:
            return _query_rows(self.config, self.config[side], sql)
        output = _run_mysql(self.config, self.config[side], sql, timeout=timeout)
        return [line.split('\t') for line in output.splitlines() if line]

    def sql(self, side, sql):
        return _run_mysql(self.config, self.config[side], sql)

    def api(self, direction, path, method='GET', body=None, missing_ok=False, timeout=None):
        base = self.options[direction + '_api_url']
        query = urllib.parse.urlencode({'namespace': self.options['namespace']})
        url = base + '/api/v2/' + path + ('&' if '?' in path else '?') + query
        data = None if body is None else json.dumps(body).encode('utf-8')
        req = urllib.request.Request(url, data=data, headers={'Content-Type': 'application/json'}, method=method)
        try:
            request_timeout = self.options['api_timeout']
            if timeout is not None:
                request_timeout = min(request_timeout, timeout)
            with urllib.request.urlopen(req, timeout=request_timeout) as response:
                payload = response.read().decode('utf-8')
                return json.loads(payload) if payload.strip() else {}
        except urllib.error.HTTPError as exc:
            error_code = _http_error_code(exc)
            optional_feed_get = (missing_ok and method == 'GET' and
                                 re.match(r'^changefeeds/[^/?]+$', path))
            if optional_feed_get and (exc.code == 404 or
                    (exc.code == 400 and error_code == 'CDC:ErrChangeFeedNotExists')):
                return None
            # Never include raw response text: it can contain sink credentials.
            raise CutoverError('TiCDC %s %s %s 失败，HTTP %s，error_code=%s' %
                               (direction, method, path, exc.code, error_code))
        except (ValueError, OSError) as exc:
            raise CutoverError('TiCDC %s API 无法访问或响应无效：%s' % (direction, type(exc).__name__))

    def feed(self, direction, feed_id, **kwargs):
        return self.api(direction, 'changefeeds/' + urllib.parse.quote(feed_id, safe=''), **kwargs)

    def tso(self, side):
        return get_current_tso(self.config, self.config[side])

    def parse_tso_times(self, side, values):
        sql = "SET SESSION time_zone = '+08:00'; SELECT " + ', '.join('TIDB_PARSE_TSO(%d)' % value for value in values)
        rows = self.rows(side, sql, timeout=TSO_DISPLAY_TIMEOUT)
        if len(rows) != 1 or len(rows[0]) != len(values):
            return {}
        return {value: text[:23] for value, text in zip(values, rows[0])
                if re.fullmatch(r'\d{4}-\d{2}-\d{2} \d{2}:\d{2}:\d{2}\.\d{3,6}', text)}

    def accounts(self, side):
        rows = self.rows(side, 'SELECT User, Host, account_locked FROM mysql.user')
        return {account(r[0], r[1]): {'user': r[0], 'host': r[1], 'locked': r[2] == 'Y'} for r in rows}

    def grants(self, side, who):
        return [r[0] for r in self.rows(side, 'SHOW GRANTS FOR ' + who)]

    def sessions(self, side):
        sessions = []
        for rows in self.sessions_by_instance(side).values():
            sessions.extend(rows)
        return sessions

    def transactions(self, side):
        return self.rows(side, 'SELECT USER, SESSION_ID FROM information_schema.CLUSTER_TIDB_TRX '
                         'WHERE SESSION_ID > 0 AND SESSION_ID <> CONNECTION_ID()')

    def tidb_instances(self, side):
        rows = self.rows(side, "SELECT INSTANCE FROM information_schema.CLUSTER_INFO WHERE TYPE = 'tidb'")
        instances = sorted(set(row[0] for row in rows if row and row[0]))
        if not instances:
            raise CutoverError('%s没有发现 TiDB Server 实例' % ('源端' if side == 'source' else '目标端'))
        return instances

    def _instance_connection(self, side, instance):
        value = str(instance)
        if value.startswith('[') and ']:' in value:
            host, port = value[1:].split(']:', 1)
        else:
            host, port = value.rsplit(':', 1)
        connection = dict(self.config[side])
        connection['host'] = host
        connection['port'] = int(port)
        return connection

    def _local_sessions(self, side, instance):
        connection = self._instance_connection(side, instance)
        output = _run_mysql(self.config, connection,
            'SELECT ID, USER, HOST, COMMAND, TIME, TxnStart '
            'FROM information_schema.PROCESSLIST WHERE ID <> CONNECTION_ID()')
        rows = [line.split('\t') for line in output.splitlines() if line]
        fields = ('id', 'user', 'host', 'command', 'seconds', 'txn')
        if any(len(row) != len(fields) for row in rows):
            raise CutoverError('TiDB Server %s 的本地 processlist 返回格式异常' % instance)
        return [dict(dict(zip(fields, row)), instance=instance) for row in rows]

    def sessions_by_instance(self, side):
        instances = self.tidb_instances(side)
        result = {}
        with concurrent.futures.ThreadPoolExecutor(max_workers=len(instances)) as pool:
            futures = {pool.submit(self._local_sessions, side, instance): instance for instance in instances}
            for future in concurrent.futures.as_completed(futures):
                instance = futures[future]
                result[instance] = future.result()
        return {instance: result.get(instance, []) for instance in instances}

    def kill_sessions_concurrent(self, side, pending_by_instance):
        plan = estimate_session_kill(pending_by_instance)
        if plan['estimated_seconds'] > KILL_ESTIMATE_RESTART_LIMIT:
            return dict(plan, strategy='restart_tidb', killed=0, disappeared=0)

        def kill_instance(instance, sessions):
            started = time.monotonic()
            killed = disappeared = 0
            error = None
            try:
                connection = self._instance_connection(side, instance)
                for session in sessions:
                    identifier = session['id']
                    if not str(identifier).isdigit():
                        raise CutoverError('无效会话 ID：' + str(identifier))
                    try:
                        _run_mysql(self.config, connection, 'KILL TIDB CONNECTION %s' % identifier)
                        killed += 1
                    except Exception:
                        remaining = self._local_sessions(side, instance)
                        if any(str(item['id']) == str(identifier) for item in remaining):
                            raise
                        disappeared += 1
            except Exception as exc:
                error = exc
            return {'instance': instance, 'pending_count': len(sessions), 'killed': killed,
                    'disappeared': disappeared, 'duration_seconds': time.monotonic() - started,
                    'error': error}

        instance_results = {instance: {'instance': instance, 'pending_count': 0, 'killed': 0,
                                      'disappeared': 0, 'duration_seconds': 0.0, 'error': None}
                            for instance, count in plan['counts'].items() if not count}
        with concurrent.futures.ThreadPoolExecutor(max_workers=max(1, plan['workers'])) as pool:
            futures = [pool.submit(kill_instance, instance, sessions)
                       for instance, sessions in pending_by_instance.items() if sessions]
            for future in concurrent.futures.as_completed(futures):
                result = future.result()
                instance_results[result['instance']] = result
        return dict(plan, strategy='kill', killed=sum(result['killed'] for result in instance_results.values()),
                    disappeared=sum(result['disappeared'] for result in instance_results.values()),
                    instances=[instance_results[instance] for instance in sorted(instance_results)])

    def transaction_details(self, side):
        rows = self.rows(side, 'SELECT INSTANCE,SESSION_ID,USER,DB,STATE, '
                         'TIMESTAMPDIFF(SECOND, START_TIME, CURRENT_TIMESTAMP(6)) AS AGE_SECONDS,'
                         'MEM_BUFFER_KEYS,MEM_BUFFER_BYTES '
                         'FROM information_schema.CLUSTER_TIDB_TRX '
                         'WHERE NOT (SESSION_ID <=> CONNECTION_ID()) '
                         'ORDER BY AGE_SECONDS DESC, MEM_BUFFER_BYTES DESC LIMIT 5')
        fields = ('instance', 'session_id', 'user', 'database', 'state', 'age_seconds',
                  'buffer_keys', 'buffer_bytes')
        if any(len(row) != len(fields) for row in rows):
            raise CutoverError('%s长事务查询返回格式异常' % ('源端' if side == 'source' else '目标端'))
        return [dict(zip(fields, row)) for row in rows]


class Cutover(object):
    def __init__(self, config, options, run_dir=None, backend=None):
        self.config, self.options = config, options
        self.backend = backend or Backend(config, options)
        self.run_dir = os.path.abspath(run_dir or os.path.join(config['output_dir'],
            'cutover_' + datetime.datetime.now().strftime('%Y%m%d_%H%M%S') + '_' + uuid.uuid4().hex[:8]))
        os.makedirs(self.run_dir, mode=0o700, exist_ok=True)
        self.path = os.path.join(self.run_dir, 'cutover_state.json')
        self.identity = {'source': {k: config['source'][k] for k in ('host', 'port', 'user')},
                         'target': {k: config['target'][k] for k in ('host', 'port', 'user')},
                         'options': options}
        if os.path.isfile(self.path):
            with open(self.path, encoding='utf-8') as handle:
                self.state = json.load(handle)
            if self.state.get('identity') != self.identity:
                raise ConfigError('恢复配置与原批次不一致，请使用原配置')
        else:
            self.state = {'identity': self.identity, 'started_at': now(), 'status': 'NEW',
                          'steps': [], 'events': [], 'links': [], 'accounts': {},
                          'config_path': config.get('config_path', 'config.cutover.ini'),
                          'target_may_have_writes': False, 'modified_accounts': [],
                          'pause_attempted': [], 'reverse_attempted': [], 'tgw_mode': 'mock'}

    def save(self):
        self.state['updated_at'] = now()
        atomic_json(self.path, self.state)

    def event(self, name, **values):
        self.state['events'].append(dict({'at': now(), 'action': name}, **redact(values)))
        self.save()

    def publish_report(self):
        path = os.path.join(self.run_dir, REPORT_NAME)
        try:
            report = format_cutover_report(self.state, self.run_dir)
            atomic_write(path, lambda handle: handle.write(report))
        except OSError:
            console('[警告] 中文报告写入失败，可用 cutover-report 读取批次状态生成。', 'warning', stream=sys.stderr)
            return
        console('步骤报告  ' + path)

    def wait(self, label, callback, timeout, interval=None, report=None):
        started = time.monotonic()
        deadline = started + timeout
        next_report = started
        interval = self.options['poll_interval'] if interval is None else interval
        while True:
            if callback():
                if report:
                    report()
                return
            current = time.monotonic()
            if current >= deadline:
                if report:
                    report()
                raise CutoverError(label + '超时；状态已保留')
            if current >= next_report:
                console('[等待] %s；已用 %.2f 秒，剩余 %.2f 秒' %
                        (label, current - started, deadline - current))
                if report:
                    report()
                next_report = current + 5
            time.sleep(min(interval, max(0, deadline - time.monotonic())))

    def confirm(self):
        if self.options['execution_mode'] == 'interactive':
            if not sys.stdin.isatty():
                raise CutoverError('交互模式需要终端')
            while True:
                answer = input('  确认执行，输入 yes 继续：').strip()
                if answer == 'yes':
                    return
                if re.search(r'[\x00-\x1f\x7f]', answer):
                    console('[提示] 输入包含终端控制字符，当前步骤未执行，请重新输入 yes。', 'warning')
                else:
                    console('[提示] 未收到有效的确认词 yes，当前步骤未执行，请重新输入。', 'warning')

    def step(self, name, action, update_status=True, require_confirmation=True):
        section('%02d  %s' % (len(self.state['steps']) + 1, name))
        try:
            if require_confirmation:
                self.confirm()
        except (CutoverError, EOFError, KeyboardInterrupt) as exc:
            reason = failure_reason(exc)
            self.event('step_not_confirmed', step=name, reason=reason)
            console('[未执行] %s：%s' % (name, reason), 'error', stream=sys.stderr)
            raise
        started = time.monotonic()
        console('[开始] ' + now().split('.')[0])
        try:
            if update_status:
                self.state['status'] = name
            self.event('step_started', step=name)
            action()
        except (Exception, KeyboardInterrupt) as exc:
            duration = round(time.monotonic() - started, 6)
            reason = failure_reason(exc)
            console('[失败] %s  |  %.2f 秒\n  原因  %s' % (name, duration, reason), 'error')
            self.event('step_failed', step=name, duration_seconds=duration, reason=reason)
            raise
        duration = round(time.monotonic() - started, 6)
        self.state['steps'].append(name)
        self.event('step_completed', step=name, duration_seconds=duration)
        console('[完成] %s  |  %.2f 秒' % (name, duration), 'ok')

    def snapshot_accounts(self, side):
        accounts = self.backend.accounts(side)
        grants = {who: self.backend.grants(side, who) for who in accounts}
        # Validate every statement before writing any grant snapshot to disk.
        plans = {who: permission_plan(who, values, grants) for who, values in grants.items()}
        controller_rows = self.backend.rows(side, 'SELECT CURRENT_USER()')
        current = controller_rows[0][0].rsplit('@', 1)
        controller = account(*current)
        check_protection(self.options['protected_users'], [controller], [])
        role_rows = self.backend.rows(side, 'SELECT FROM_USER, FROM_HOST, TO_USER, TO_HOST FROM mysql.role_edges')
        roles = set(account(r[0], r[1]) for r in role_rows)
        # Role definitions remain intact. Only membership of unprotected users changes.
        for role in roles:
            if not accounts.get(role, {}).get('locked'):
                raise CutoverError('角色账号未锁定，不能作为纯角色处理：' + role)
        defaults = self.backend.rows(side, 'SELECT USER, HOST, DEFAULT_ROLE_USER, DEFAULT_ROLE_HOST FROM mysql.default_roles')
        snapshot = {}
        for who, info in accounts.items():
            default_roles = [account(r[2], r[3]) for r in defaults if account(r[0], r[1]) == who]
            snapshot[who] = dict(info, grants=grants[who], plan=plans[who], default_roles=default_roles,
                                 protected=who in self.options['protected_users'] or who in roles)
        self.state['accounts'][side] = snapshot
        self.save()

    def discover(self):
        response = self.backend.api('forward', 'changefeeds?state=all')
        items = response.get('items', [])
        if not items or response.get('total', len(items)) != len(items):
            raise CutoverError('CDC 任务清单为空或不完整')
        self.event('discovered_tasks', tasks=items)
        requested = self.options['changefeeds']
        ids = [i['id'] for i in items] if requested == ['*'] else requested
        if not ids or len(set(ids)) != len(ids) or not set(ids).issubset(set(i['id'] for i in items)):
            raise CutoverError('changefeeds 清单有重复、为空或存在找不到的任务')
        links = []
        tables = ['%s.%s' % tuple(r) for r in self.backend.rows('source',
                  "SELECT TABLE_SCHEMA, TABLE_NAME FROM information_schema.TABLES WHERE TABLE_TYPE = 'BASE TABLE'")]
        covered = set()
        for feed_id in ids:
            detail = self.backend.feed('forward', feed_id)
            uri = urllib.parse.urlsplit(detail.get('sink_uri', ''))
            target = self.config['target']
            if uri.scheme not in ('mysql', 'tidb') or not uri.hostname:
                raise CutoverError('任务 %s 详情缺少可解析的 SQL sink_uri；无法确认下游，不继续切换' % feed_id)
            if uri.scheme not in ('mysql', 'tidb') or uri.hostname != target['host'] or (uri.port or 4000) != int(target['port']):
                raise CutoverError('任务 %s 的下游与 [target] 不一致：CDC=%s:%s，target=%s:%s；'
                                   '请核实是否为同一集群的不同 SQL 入口，不要修改或删除 CDC 以绕过检查' %
                                   (feed_id, uri.hostname, uri.port or 4000, target['host'], target['port']))
            if detail.get('state') != 'normal' or detail.get('error'):
                raise CutoverError('正向任务 %s 非 normal 或包含错误' % feed_id)
            rules = detail.get('config', {}).get('filter', {}).get('rules')
            if not rules:
                raise CutoverError('任务 %s 无明确表范围' % feed_id)
            if detail.get('config', {}).get('bdr_mode') or detail.get('config', {}).get('filter', {}).get('event_filters'):
                raise CutoverError('当前切换不支持 BDR 或事件过滤任务：' + feed_id)
            selected = set(t for t in tables if t.split('.', 1)[0].lower() not in (
                'mysql', 'information_schema', 'performance_schema', 'metrics_schema', 'sys', 'tidb_cdc')
                and _matches_table_pattern(t, rules))
            if not selected or selected & covered:
                raise CutoverError('任务表范围为空或与其他任务重叠：' + feed_id)
            covered.update(selected)
            reverse_id = self.options['reverse_prefix'] + feed_id
            if not re.match(r'^[A-Za-z0-9]+(-[A-Za-z0-9]+)*$', reverse_id):
                raise CutoverError('反向任务 ID 格式无效')
            if self.backend.feed('reverse', reverse_id, missing_ok=True) is not None:
                raise CutoverError('反向任务 ID 已存在：' + reverse_id)
            # Protected sink username must match all of its account host variants.
            user = urllib.parse.unquote(uri.username or '')
            matching = [w for w, v in self.state['accounts']['target'].items() if v['user'] == user]
            if not matching:
                raise CutoverError('无法确认正向同步写入账号')
            check_protection(self.options['protected_users'], [], matching)
            links.append({'forward_id': feed_id, 'reverse_id': reverse_id,
                          'forward': redact(detail), 'reverse_created': False,
                          'tables': sorted(selected)})
            console('[通过] 正向任务 %s，对应反向任务 %s，覆盖 %d 张表' %
                    (feed_id, reverse_id, len(selected)), 'ok')
        self.state['links'] = links
        self.save()

    def preflight(self):
        if self.state['status'] != 'NEW':
            raise CutoverError('该批次已执行，不能重复启动；请查看状态或执行回退')
        if self.check_probe_state('first'):
            console('[通过] 业务探针联动已就绪：' + self.options['traffic_state_file'], 'ok')
        for side, label in [('source', '源端'), ('target', '目标端')]:
            console('[检查] %s账号和权限快照' % label)
            self.snapshot_accounts(side)
            accounts = self.state['accounts'][side]
            console('[通过] %s已保存 %d 个账号，保护 %d 个' %
                    (label, len(accounts), sum(info['protected'] for info in accounts.values())), 'ok')
        self.business_users('source')
        self.business_users('target')
        if self.state.get('workflow_version', WORKFLOW_VERSION) == WORKFLOW_VERSION:
            console('[说明] 放流后回收原源端写权限。演练期间须确保原源端没有绕过 TGW 的业务写入，且两端不执行业务 DDL。', 'warning')
        console('[说明] 会话清理覆盖当前端全部已有 SQL 连接（含 Sleep），保护名单用于权限处理。', 'warning')
        topology = {}
        for side in ('source', 'target'):
            nodes = self.backend.rows(side, "SELECT INSTANCE FROM information_schema.CLUSTER_INFO WHERE TYPE = 'pd'")
            if not nodes:
                raise CutoverError('无法读取 %s PD 拓扑' % side)
            topology[side] = sorted(r[0] for r in nodes)
        if set(topology['source']) & set(topology['target']):
            raise CutoverError('源和目标属于同一个 PD 集群，禁止切换')
        self.state['topology'] = topology
        self.discover()
        # Source connection is also used for reverse sink, therefore protection was checked above.
        # Refuse ambiguous topology and unsupported global kill before any mutation.
        if self.config['source']['host'] == self.config['target']['host'] and int(self.config['source']['port']) == int(self.config['target']['port']):
            raise CutoverError('源端和目标端连接相同')
        kill_plans = {}
        for side in ('source', 'target'):
            kill_config = self.backend.rows(side, "SHOW CONFIG WHERE TYPE = 'tidb' AND NAME = 'enable-global-kill'")
            if not kill_config or any(row[-1].lower() not in ('1', 'on', 'true') for row in kill_config):
                raise CutoverError('需要启用 Global Kill；当前版本须先完成兼容验证')
            kill_plans[side] = self.sample_active_transactions(side)
            self.backend.tso(side)  # Capability check only; capture stop boundaries again AFTER stopping writes.
        self.check_kill_budget(kill_plans, 'preflight')
        self.state['status'] = 'CHECKED'
        self.event('preflight_passed')

    def session_groups(self, side):
        grouped = getattr(self.backend, 'sessions_by_instance', None)
        if grouped:
            return grouped(side)
        fallback = {}
        for session in self.backend.sessions(side):
            fallback.setdefault(session.get('instance', '<unknown>'), []).append(session)
        return fallback

    def check_kill_budget(self, plans, phase):
        budget_sides = ('source',) if self.state.get('workflow_version', WORKFLOW_VERSION) == WORKFLOW_VERSION else ('source', 'target')
        scope = '源端 KILL' if budget_sides == ('source',) else '两端 KILL 合计'
        labels = {'source': '源端', 'target': '目标端'}
        estimated = round(sum(plans[side]['estimated_seconds'] for side in budget_sides), 6)
        over_limit = estimated > KILL_ESTIMATE_RESTART_LIMIT
        self.event('session_kill_estimate', plans=plans, phase=phase, estimated_seconds=estimated,
                   limit_seconds=KILL_ESTIMATE_RESTART_LIMIT, over_limit=over_limit, budget_sides=list(budget_sides))
        if phase == 'preflight' or over_limit:
            console('[KILL 预估] 按 %.0f 毫秒/连接估算，节点间并发，同节点逐条' % (
                KILL_SECONDS_PER_CONNECTION * 1000))
            for side in budget_sides:
                console(kill_estimate_summary(labels[side], plans[side]))
        console('[窗口预算] %s %.2f/%.0f 秒  |  摘流至放流目标 ≤ %.0f 秒' % (
            scope, estimated, KILL_ESTIMATE_RESTART_LIMIT, CUTOVER_WINDOW_TARGET), 'warning' if over_limit else 'ok')
        if over_limit:
            distribution = '，'.join('%s %s' % (labels[side], ', '.join('%s=%d' % item for item in sorted(plans[side]['counts'].items())))
                                     for side in budget_sides if plans[side]['total'])
            raise CutoverError('%s预估 %.2f 秒，超过 %.0f 秒上限；请先安排 TiDB Server 重启清会话方案。节点分布：%s' % (
                scope, estimated, KILL_ESTIMATE_RESTART_LIMIT, distribution))

    def sample_active_transactions(self, side):
        label = '源端' if side == 'source' else '目标端'
        console('[检查] 切换前%s连接及活跃事务' % label)
        groups = self.session_groups(side)
        sessions = [session for group in groups.values() for session in group]
        sleep_count = count_sleep_sessions(sessions)
        active_count = len(sessions) - sleep_count
        rows = self.backend.rows(side, 'SELECT INSTANCE,SESSION_ID,USER,DB,STATE, '
            'TIMESTAMPDIFF(SECOND, START_TIME, CURRENT_TIMESTAMP(6)) AS AGE_SECONDS, MEM_BUFFER_KEYS,MEM_BUFFER_BYTES '
            'FROM information_schema.CLUSTER_TIDB_TRX WHERE NOT (SESSION_ID <=> CONNECTION_ID()) '
            'ORDER BY MEM_BUFFER_BYTES DESC,AGE_SECONDS DESC LIMIT 20')
        fields = ('instance', 'session_id', 'user', 'database', 'state', 'age_seconds', 'buffer_keys', 'buffer_bytes')
        if any(len(row) != len(fields) for row in rows):
            raise CutoverError('%s活跃事务查询返回格式异常' % label)
        self.event('preflight_active_transactions', side=side, sample_limit=20,
                   connection_count=len(sessions), active_count=active_count, sleep_count=sleep_count,
                   transactions=[dict(zip(fields, row)) for row in rows])
        console('[会话] %s连接总数=%d，活跃连接=%d，空闲连接（Sleep）=%d，活跃事务样本=%d' % (
            label, len(sessions), active_count, sleep_count, len(rows)), 'warning' if rows else 'ok')
        if rows:
            console('[警告] %s活跃事务 %d 条样本，按写缓冲大小取前 20 条，阈值待定' % (label, len(rows)), 'warning')
        for instance, session, user, database, state, seconds, keys, size in rows:
            console('  节点=%s 连接=%s 用户=%s 库=%s 状态=%s 时长=%s 秒 写缓冲=%s 字节/%s 键' %
                    (instance, session, user, database, state, seconds, size, keys), 'warning')

        return estimate_session_kill(groups)

    def business_users(self, side):
        snapshot = self.state['accounts'][side]
        users = set(info['user'] for info in snapshot.values() if not info['protected'])
        protected = set(info['user'] for info in snapshot.values() if info['protected'])
        if users & protected:
            raise CutoverError('同名账号存在保护/非保护 host 混用，无法可靠识别会话：' + ', '.join(sorted(users & protected)))
        return users

    def write_session_list(self, side, round_no, sessions):
        name = 'sessions_%s_round%02d_%s.tsv' % (side, round_no, uuid.uuid4().hex[:8])
        path = os.path.join(self.run_dir, name)
        fields = ('instance', 'id', 'user', 'host', 'command', 'seconds', 'txn')

        def write(handle):
            writer = csv.writer(handle, delimiter='\t', lineterminator='\n')
            writer.writerow(fields)
            writer.writerows([session.get(field) for field in fields] for session in sessions)

        atomic_write(path, write)
        return path

    def kill_sessions(self, side, verify=True):
        snapshot = self.backend.sessions(side)
        sleep_count = count_sleep_sessions(snapshot)
        active_count = len(snapshot) - sleep_count
        top_transactions = self.backend.transaction_details(side)
        side_name = '源端' if side == 'source' else '目标端'
        self.event('session_summary', side=side, connection_count=len(snapshot),
                   active_count=active_count, sleep_count=sleep_count,
                   top_transactions=top_transactions)
        console('[会话] %s当前连接数=%d，活跃连接数=%d，Sleep连接数=%d' %
                (side_name, len(snapshot), active_count, sleep_count), 'warning')
        if top_transactions:
            console('[长事务] %s TOP 5（按事务时长排序）' % side_name, 'warning')
            for index, transaction in enumerate(top_transactions, 1):
                console('  %d. 用户=%s 会话=%s 节点=%s 库=%s 状态=%s 时长=%s秒 写缓冲=%s字节/%s键' % (
                    index, transaction['user'], transaction['session_id'], transaction['instance'],
                    transaction['database'], transaction['state'], transaction['age_seconds'],
                    transaction['buffer_bytes'], transaction['buffer_keys']), 'warning')
        else:
            console('[长事务] %s未发现长事务' % side_name, 'ok')
        self.event('session_snapshot', side=side, sessions=snapshot)
        counts = {'killed': 0, 'disappeared': 0}
        displayed = set()
        rounds = [0]
        def clean():
            rounds[0] += 1
            groups = self.session_groups(side)
            # All sessions on this side are cleared, regardless of account or command.
            pending = [session for rows in groups.values() for session in rows]
            transactions = self.backend.transactions(side)
            round_counts = {
                'round': rounds[0], 'pending_count': len(pending),
                'pending_sleep_count': count_sleep_sessions(pending), 'transaction_count': len(transactions),
            }
            sessions_file = self.write_session_list(side, rounds[0], pending) if len(pending) > SESSION_PREVIEW_LIMIT else None
            self.event('session_cleanup_round', side=side, sessions=pending, sessions_file=sessions_file, **round_counts)
            console('[会话清理] ' + session_cleanup_summary(side_name, round_counts), 'warning')
            new = [s for s in pending if (s['instance'], s['id']) not in displayed]
            if new:
                lines = ['[即将清理] %s新发现 %d 条连接，显示前 %d 条' %
                         (side_name, len(new), min(len(new), SESSION_PREVIEW_LIMIT))]
                for session in new[:SESSION_PREVIEW_LIMIT]:
                    lines.append('  ID=%s 用户=%s 来源=%s 节点=%s 命令=%s 时长=%s秒 事务=%s' % tuple(
                        json.dumps(session[field], ensure_ascii=False) for field in
                        ('id', 'user', 'host', 'instance', 'command', 'seconds', 'txn')))
                displayed.update((session['instance'], session['id']) for session in new)
                if len(new) > SESSION_PREVIEW_LIMIT:
                    lines.append('  其余 %d 条见本轮完整清单。' % (len(new) - SESSION_PREVIEW_LIMIT))
                console('\n'.join(lines), 'warning')
            if sessions_file:
                console('[完整清单] 可在另一个终端查看本批次、本轮 %d 条连接\n  less -S %s' %
                        (len(pending), shlex.quote(sessions_file)))
            if pending and not self.state.get('session_kill_attempted'):
                self.state['session_kill_attempted'] = True
                self.save()
            if pending:
                concurrent_kill = getattr(self.backend, 'kill_sessions_concurrent', None)
                if concurrent_kill:
                    result = concurrent_kill(side, groups)
                    console('[会话清理] %s本轮待 KILL=%d，TiDB Server 并发数=%d，预计耗时 %.2f 秒' %
                            (side_name, result['total'], result['workers'], result['estimated_seconds']), 'warning')
                    if result['strategy'] == 'restart_tidb':
                        instances = ', '.join('%s(%d)' % item for item in result['counts'].items())
                        self.event('session_kill_restart_recommended', side=side,
                                   total=result['total'], workers=result['workers'],
                                   estimated_seconds=result['estimated_seconds'], instances=instances)
                        raise CutoverError('%s并发 KILL 预计 %.2f 秒，超过 20 秒；建议重启 TiDB Server 清理会话，实例分布：%s' %
                                           (side_name, result['estimated_seconds'], instances))
                    counts['killed'] += result['killed']
                    counts['disappeared'] += result['disappeared']
                    for outcome in result['instances']:
                        detail = {key: value for key, value in outcome.items() if key != 'error'}
                        detail.update(round=rounds[0], reason=failure_reason(outcome['error']) if outcome['error'] else '')
                        self.event('session_kill_instance', side=side, **detail)
                        console('[节点 KILL] ' + session_kill_instance_summary(side_name, detail),
                                'error' if outcome['error'] else 'ok')
                    error = next((outcome['error'] for outcome in result['instances'] if outcome['error']), None)
                    if error:
                        raise error
                else:
                    for session in pending:
                        identifier = session['id']
                        if not str(identifier).isdigit():
                            raise CutoverError('无效会话 ID')
                        self.backend.sql(side, 'KILL TIDB CONNECTION %s' % identifier)
                        counts['killed'] += 1
                if verify:
                    connections = len(self.backend.sessions(side))
                    remaining_transactions = len(self.backend.transactions(side))
                    cleared = connections == 0 and remaining_transactions == 0
                    self.event('session_cleanup_recheck', side=side, round=rounds[0],
                               connections=connections, transactions=remaining_transactions)
                    console('[复查] %s连接 %d  |  事务 %d' % (side_name, connections, remaining_transactions),
                            'ok' if cleared else 'warning')
                    return cleared
            return not pending and not transactions
        if not verify:
            clean()
        else:
            completed = False
            for round_no in range(1, 5):
                if clean():
                    completed = True
                    break
                if round_no < 4:
                    console('[等待] %s第%d轮清理完成，5 秒后复查' % (side_name, round_no), 'warning')
                    time.sleep(5)
            if not completed:
                remaining_sessions = self.backend.sessions(side)
                remaining_transactions = self.backend.transactions(side)
                self.event('session_kill_exhausted', side=side, rounds=4,
                           remaining_sessions=remaining_sessions,
                           remaining_transactions=remaining_transactions)
                raise CutoverError('%s会话清理超过 4 轮仍未完成：剩余连接 %d 个，事务 %d 个；请核查 Kill 权限、长事务和新连接' %
                                   (side_name, len(remaining_sessions), len(remaining_transactions)))
        self.event('sessions_cleared', side=side, counts=counts)
        console('[完成] %s会话处理：终止 %s，执行前退出 %s' %
                (side_name, counts['killed'], counts['disappeared']), 'ok')

    def restrict(self, side):
        snapshot = self.state['accounts'][side]
        if set(self.backend.accounts(side)) != set(snapshot):
            raise CutoverError('账号清单发生变化，停止回收')
        started = time.monotonic()
        label = '源端' if side == 'source' else '目标端'
        candidates = {who: info for who, info in snapshot.items() if not info['protected']}
        counts = {'accounts': 0, 'removed_grants': 0, 'revoke_statements': 0}
        if candidates:
            suffix = side + '_' + uuid.uuid4().hex[:8] + '.sql'
            restrict_path = os.path.join(self.run_dir, 'permissions_restrict_' + suffix)
            original_path = os.path.join(self.run_dir, 'permissions_original_grants_' + suffix)
            role_grants = {who: info['grants'] for who, info in snapshot.items()}

            def write_original(handle):
                handle.write('-- Original grants and default roles from the batch snapshot.\n'
                             '-- For review. Use the batch recovery workflow to restore permissions.\n')
                for who, info in candidates.items():
                    statements = info['grants'] + [default_role_sql(who, info.get('default_roles', []))]
                    handle.write('\n' + ';\n'.join(statements) + ';\n')

            atomic_write(original_path, write_original)
            fd = os.open(restrict_path, os.O_WRONLY | os.O_CREAT | os.O_EXCL, 0o600)
            with os.fdopen(fd, 'w', encoding='utf-8') as sql_file:
                sql_file.write('-- Statements recorded before execution. VERIFIED marks accounts checked successfully.\n')
                sql_file.flush()
                self.event('permission_restrict_files', side=side, restrict_sql=restrict_path,
                           original_grants_sql=original_path)
                console('[权限回收] %s待处理账号 %d 个\n  回收 SQL        %s\n  原授权快照 SQL  %s' % (
                    label, len(candidates), restrict_path, original_path))
                for who, info in candidates.items():
                    current = self.backend.grants(side, who)
                    current_plan = permission_plan(who, current, role_grants)
                    revokes = ['REVOKE %s FROM %s' % (role, who) for role in current_plan['roles']]
                    # Explicitly revoke direct grant groups too, including dynamic grants.
                    for stmt in current:
                        match = re.match(r'^GRANT (.+) ON (.+) TO (.+?)(?: WITH GRANT OPTION)?$', stmt, re.I)
                        if match and match.group(1).upper() != 'USAGE':
                            revokes.append('REVOKE %s ON %s FROM %s' % (match.group(1), match.group(2), who))
                    revokes.append('REVOKE ALL PRIVILEGES, GRANT OPTION FROM ' + who)
                    read_grants = info['plan']['read_grants']
                    statements = revokes + read_grants
                    sql_file.write('\n' + ';\n'.join(statements) + ';\n')
                    sql_file.flush()
                    entry = [side, who]
                    if entry not in self.state['modified_accounts']:
                        self.state['modified_accounts'].append(entry)
                        self.save()  # Persist intent before issuing the first mutating SQL.
                    for statement in statements:
                        self.backend.sql(side, statement)
                    actual = grant_signature(self.backend.grants(side, who))
                    if actual != grant_signature(read_grants):
                        raise CutoverError('只读权限复核失败：' + who)
                    removed_grants = len(grant_signature(current) - actual)
                    counts['accounts'] += 1
                    counts['removed_grants'] += removed_grants
                    counts['revoke_statements'] += len(revokes)
                    self.event('permissions_restricted', side=side, account=who, removed_grants=removed_grants,
                               revoke_statements=len(revokes))
                    sql_file.write('-- VERIFIED\n')
                    sql_file.flush()
        counts['duration_seconds'] = time.monotonic() - started
        self.event('permission_restrict_summary', side=side, **counts)
        console('[权限回收] ' + permission_restrict_summary(label, counts), 'ok')

    def restore(self, side):
        for entry in self.state['modified_accounts']:
            if entry[0] != side:
                continue
            who = entry[1]
            info = self.state['accounts'][side][who]
            try:
                self.restore_account(side, who, info)
            except Exception as exc:
                if isinstance(exc, CutoverError):
                    reason = str(exc)
                else:
                    match = re.search(r'ERROR\s+(\d+)', str(exc))
                    reason = 'MYSQL_ERROR_' + match.group(1) if match else type(exc).__name__
                self.event('permission_restore_failed', side=side, account=who, reason=reason)
                raise CutoverError('恢复账号 %s/%s 失败：%s' % (side, who, reason))

    def restore_account(self, side, who, info):
        current = self.backend.grants(side, who)
        if grant_signature(current) != grant_signature(info['grants']):
            plan = permission_plan(who, current, {w: i['grants'] for w, i in self.state['accounts'][side].items()})
            for role in plan['roles']:
                self.backend.sql(side, 'REVOKE %s FROM %s' % (role, who))
            # Read again after detaching roles: only revoke remaining direct grants.
            direct = self.backend.grants(side, who)
            for stmt in direct:
                m = re.match(r'^GRANT (.+) ON (.+) TO (.+?)( WITH GRANT OPTION)?$', stmt, re.I)
                if m:
                    if m.group(1).upper() != 'USAGE':
                        self.backend.sql(side, 'REVOKE %s ON %s FROM %s' % (m.group(1), m.group(2), who))
                    if m.group(4):
                        self.backend.sql(side, 'REVOKE GRANT OPTION ON %s FROM %s' % (m.group(2), who))
            self.backend.sql(side, 'REVOKE ALL PRIVILEGES, GRANT OPTION FROM ' + who)
            for stmt in info['grants']:
                self.backend.sql(side, stmt)
        self.backend.sql(side, default_role_sql(who, info['default_roles']))
        actual = grant_signature(self.backend.grants(side, who))
        expected = grant_signature(info['grants'])
        if actual != expected:
            self.event('permission_restore_mismatch', side=side, account=who,
                       missing=sorted(map(str, expected - actual)), extra=sorted(map(str, actual - expected)))
            raise CutoverError('权限恢复复核失败，差异已记录到 permission_restore_mismatch')
        defaults = self.backend.rows(side, 'SELECT DEFAULT_ROLE_USER, DEFAULT_ROLE_HOST FROM mysql.default_roles '
                                     'WHERE USER=%s AND HOST=%s' % (literal(info.get('user', who.split("'", 2)[1])),
                                     literal(info.get('host', '%'))))
        if set(account(r[0], r[1]) for r in defaults) != set(info['default_roles']):
            raise CutoverError('默认角色恢复复核失败')
        self.event('permissions_restored', side=side, account=who)

    def check_probe_state(self, *expected):
        path = self.options.get('traffic_state_file')
        if not path:
            return None
        try:
            state = read_endpoint_state(path)
        except TrafficError as exc:
            raise CutoverError(str(exc))
        if state is None:
            raise CutoverError('业务探针状态文件不存在：%s；请先用 config.traffic.ini 初始化端点' % path)
        if state['active'] not in expected:
            raise CutoverError('业务探针当前为 %s，期望 %s；请核对状态文件：%s' % (
                state['active'], ' 或 '.join(expected), path))
        return state['active']

    def tgw(self, label, verify_zero=(), probe_transition=None):
        # Deliberately an echo equivalent, no arbitrary shell interpolation.
        console('[TGW 模拟] ' + label + '（实际权重待核验）', 'warning')
        self.event('tgw_mock', message=label)
        if verify_zero:
            console('模拟期望权重  ' + '  ·  '.join(
                ('源端' if side == 'source' else '目标端') + '=0' for side in verify_zero))
        for side in verify_zero:
            self.event('tgw_weight_check_mock', side=side, expected_weight=0, result='UNVERIFIED')
        if probe_transition:
            previous, active = probe_transition
            current = self.check_probe_state(previous, active)
            if current is not None:
                if current != active:
                    try:
                        write_endpoint_state(self.options['traffic_state_file'], active, label)
                    except OSError as exc:
                        raise CutoverError('更新业务探针端点失败：%s' % exc)
                self.event('probe_switched', previous=current, active=active)
                console('[探针] active=%s → %s' % (current, active), 'ok')

    def tso_display_times(self, side, points):
        values = sorted({positive_tso(point) for point in points} - {0})
        parse = getattr(self.backend, 'parse_tso_times', None)
        if not values or not parse:
            return {}
        try:
            return parse(side, values)
        except (CommandError, OSError):
            # Display should remain available when the best-effort SQL query fails.
            return {}

    def print_tso(self, label, side, value):
        console('[位点] %s  %s' % (label, format_tso_time(value, self.tso_display_times(side, [value]))), 'ok')

    def report_feed_progress(self, direction, boundary):
        feeds = [(link[direction + '_id'], link[direction + '_progress']) for link in self.state['links']
                 if link.get(direction + '_progress')]
        points = [boundary] + [value for _, state in feeds for value in progress(state)]
        parsed = self.tso_display_times('source' if direction == 'forward' else 'target', points) if feeds else {}
        for feed_id, state in feeds:
            checkpoint, resolved = progress(state)
            covered = min(checkpoint, resolved) >= int(boundary) > 0
            failed = state['has_error'] or state['state'] in ('failed', 'error', 'finished') or (
                direction == 'forward' and state['state'] == 'stopped')
            level = 'error' if failed else 'ok' if covered and state['state'] == 'normal' else 'warning'
            message = '%s CDC %s  |  %s  |  %s' % (
                '正向' if direction == 'forward' else '反向', feed_id,
                state['state'], '任务异常' if failed else '位点已覆盖' if covered else '位点尚未覆盖')
            message += '\n  ' + '\n  '.join(format_cdc_times(checkpoint, resolved, boundary, parsed))
            console(message, level)

    def wait_feeds(self, direction, boundary):
        key = 'forward_id' if direction == 'forward' else 'reverse_id'
        def ready():
            passed = True
            for link in self.state['links']:
                detail = self.backend.feed(direction, link[key])
                checkpoint, resolved = progress(detail)
                link[direction + '_progress'] = {'state': detail.get('state'), 'checkpoint_ts': str(checkpoint),
                    'resolved_ts': str(resolved), 'has_error': bool(detail.get('error'))}
                if detail.get('state') in ('failed', 'error', 'stopped', 'finished') or detail.get('error'):
                    self.save()
                    self.report_feed_progress(direction, boundary)
                    raise CutoverError('%s 任务 %s 异常，详见状态记录' % (direction, link[key]))
                passed = caught_up(detail, boundary) and passed
            self.save()
            return passed
        self.wait(('正向' if direction == 'forward' else '反向') + ' CDC 追平',
                  ready, self.options['catchup_timeout'], report=lambda: self.report_feed_progress(direction, boundary))

    def verify_forward_boundary(self, link, boundary):
        """Recheck a paused forward feed until its progress is readable and safe."""
        timeout = self.options.get('forward_recheck_timeout', min(30.0, self.options['catchup_timeout']))
        interval = self.options.get('syncpoint_poll_interval', self.options['poll_interval'])
        started = time.monotonic()
        deadline = started + timeout
        attempts = 0
        while True:
            attempts += 1
            detail = self.backend.feed('forward', link['forward_id'])
            self.verify_forward_identity(link, detail)
            checkpoint, resolved = progress(detail)
            covered = release_covers_boundary(detail, boundary)
            link['forward_progress'] = {
                'state': detail.get('state'),
                'checkpoint_ts': str(checkpoint),
                'resolved_ts': str(resolved),
                'has_error': bool(detail.get('error')),
            }
            self.event('forward_boundary_check', feed_id=link['forward_id'],
                       state=detail.get('state'), checkpoint_ts=str(checkpoint),
                       resolved_ts=str(resolved), boundary=str(boundary), covered=covered,
                       attempt=attempts)
            self.save()
            if detail.get('error') or detail.get('state') in ('failed', 'error', 'finished'):
                times = '；'.join(format_cdc_times(checkpoint, resolved, boundary))
                raise CutoverError('正向任务异常，放流前复核失败：%s；状态=%s。%s' % (
                    link['forward_id'], detail.get('state'), times))
            if detail.get('state') not in ('normal', 'stopped'):
                raise CutoverError('正向任务状态无法确认，放流前复核失败：%s；状态=%s' %
                                   (link['forward_id'], detail.get('state')))
            if detail.get('state') == 'stopped' and link['forward_id'] not in self.state['pause_attempted']:
                raise CutoverError('正向任务暂停记录与本批次不符：' + link['forward_id'])
            if FORWARD_STOP_STEP in self.state['steps'] and detail.get('state') != 'stopped':
                raise CutoverError('正向任务状态与原批次不符：' + link['forward_id'])
            if covered:
                if attempts > 1:
                    parsed = self.tso_display_times('source', [checkpoint, resolved, boundary])
                    times = '\n  '.join(format_cdc_times(checkpoint, resolved, boundary, parsed))
                    console('[通过] 正向任务 %s 放流前复核通过（第 %d 次）\n  %s' % (link['forward_id'], attempts, times), 'ok')
                return detail
            current = time.monotonic()
            if current >= deadline:
                times = '；'.join(format_cdc_times(checkpoint, resolved, boundary))
                raise CutoverError('正向任务不再覆盖原停写位点：%s；状态=%s；已复核%d次。%s' % (
                    link['forward_id'], detail.get('state'), attempts, times))
            parsed = self.tso_display_times('source', [checkpoint, resolved, boundary])
            times = '\n  '.join(format_cdc_times(checkpoint, resolved, boundary, parsed))
            console('[等待] 正向任务 %s 放流前复核；状态=%s；第%d次，剩余 %.2f 秒\n  %s' % (
                link['forward_id'], detail.get('state'), attempts, deadline - current, times), 'warning')
            time.sleep(min(interval, max(0, deadline - time.monotonic())))

    def wait_r2_reverse(self, boundary):
        """Resume-safe R2 check: a previously stopped, caught-up feed is usable."""
        def ready():
            passed = True
            for link in self.state['links']:
                feed_id = link['reverse_id']
                detail = self.backend.feed('reverse', feed_id, missing_ok=True)
                if detail is None and self.r2_removal_allowed(feed_id):
                    continue
                if detail is None:
                    raise CutoverError('反向任务缺失且没有已追平的移除记录：' + feed_id)
                self.verify_reverse_identity(link, detail)
                checkpoint, resolved = progress(detail)
                link['reverse_progress'] = {
                    'state': detail.get('state'),
                    'checkpoint_ts': str(checkpoint),
                    'resolved_ts': str(resolved),
                    'has_error': bool(detail.get('error')),
                }
                if detail.get('error') or detail.get('state') in ('failed', 'error', 'finished'):
                    self.save()
                    self.report_feed_progress('reverse', boundary)
                    raise CutoverError('reverse 任务 %s 异常，详见状态记录' % feed_id)
                if detail.get('state') == 'stopped':
                    if not covers_boundary(detail, boundary):
                        self.save()
                        self.report_feed_progress('reverse', boundary)
                        raise CutoverError('reverse 任务 %s 已暂停但未覆盖 target_stop_ts，不能继续 R2' % feed_id)
                    # It was stopped by an earlier R2 attempt; no resume is needed.
                    continue
                passed = caught_up(detail, boundary) and passed
            self.save()
            return passed
        self.wait('反向 CDC 追平', ready, self.options['catchup_timeout'],
                  report=lambda: self.report_feed_progress('reverse', boundary))

    def pause(self, direction, ids):
        for feed_id in ids:
            if direction == 'forward' and feed_id not in self.state['pause_attempted']:
                self.state['pause_attempted'].append(feed_id)
                self.save()
            detail = self.backend.feed(direction, feed_id)
            if detail.get('state') != 'stopped':
                self.backend.api(direction, 'changefeeds/' + urllib.parse.quote(feed_id, safe='') + '/pause', 'POST')
            def stopped():
                detail = self.backend.feed(direction, feed_id)
                if detail.get('error') or detail.get('state') in ('error', 'failed'):
                    raise CutoverError('暂停任务异常：' + feed_id)
                return detail.get('state') == 'stopped'
            self.wait('暂停 ' + feed_id, stopped, self.options['catchup_timeout'])
            self.event('feed_stopped', direction=direction, feed_id=feed_id)

    def plan_auto_increment(self):
        covered = {table for link in self.state['links'] for table in link.get('tables', [])}
        inventory = {}
        for side in ('source', 'target'):
            rows = self.backend.rows(side, 'SELECT TABLE_SCHEMA,TABLE_NAME,COLUMN_NAME,COLUMN_TYPE '
                "FROM information_schema.COLUMNS WHERE EXTRA LIKE '%auto_increment%'")
            inventory[side] = {(schema, table): (column, kind) for schema, table, column, kind in rows
                               if '%s.%s' % (schema, table) in covered}
        if inventory['source'] != inventory['target']:
            raise CutoverError('正向覆盖表的自增列定义不同；请核对后续跑')

        def next_id(side, table, column):
            rows = self.backend.rows(side, 'SHOW TABLE %s NEXT_ROW_ID' % table)
            values = [int(row[3]) for row in rows if len(row) >= 4 and row[2] == column]
            if len(values) != 1 or values[0] < 1:
                raise CutoverError('无法确认 %s 的 %s 自增位点' % (table, side))
            return values[0]

        plan = []
        def quote_identifier(value):
            return '`' + value.replace('`', '``') + '`'

        for (schema, table), (column, kind) in sorted(inventory['source'].items()):
            quoted = '%s.%s' % (quote_identifier(schema), quote_identifier(table))
            left, right = (next_id(side, quoted, column) for side in ('source', 'target'))
            plan.append({'schema': schema, 'table': table, 'column': column, 'column_type': kind,
                         'source_next_global_id': str(left), 'target_next_global_id': str(right),
                         'suggested_sql': 'ALTER TABLE %s AUTO_INCREMENT = %d;' % (quoted, left) if right < left else None})
        path = os.path.join(self.run_dir, 'auto_increment_plan.json')
        atomic_json(path, {'generated_at': now(), 'source_stop_ts': self.state.get('source_stop_ts'),
                           'status': 'REVIEW_ONLY', 'tables': plan})
        needed = sum(item['suggested_sql'] is not None for item in plan)
        self.event('auto_increment_plan_saved', path=path, tables=len(plan), suggested=needed)
        console('[自增清单] 覆盖 %d 张表，建议刷新 %d 张' % (len(plan), needed), 'warning' if needed else 'ok')
        self.event('auto_random_skipped', reason='AUTO_RANDOM 不属于 AUTO_INCREMENT 刷新范围，不执行刷新')
        if needed:
            console('刷新清单  ' + path, 'warning')
            raise CutoverError('目标端自增分配位点落后；核对清单并刷新后，使用原批次续跑复核')

    def create_reverse(self):
        replay_from_start = self.state.get('workflow_version') == WORKFLOW_VERSION
        if not self.state.get('reverse_start_ts'):
            if replay_from_start and not self.state.get('initial_target_ts'):
                raise CutoverError('批次缺少开跑时记录的目标端 TSO')
            self.state['reverse_start_ts'] = (self.state['initial_target_ts'] if replay_from_start
                                              else str(self.backend.tso('target')))
            self.event('target_reverse_start', tso=self.state['reverse_start_ts'])
        boundary = int(self.state['reverse_start_ts'])
        self.print_tso(TSO_LABELS['reverse_start_ts'], 'target', boundary)
        source = self.config['source']
        uri = 'mysql://%s:%s@%s:%s/' % (urllib.parse.quote(source['user'], safe=''),
              urllib.parse.quote(source['password'], safe=''), source['host'], source['port'])
        if replay_from_start:
            uri += '?safe-mode=true'
        for link in self.state['links']:
            feed_id = link['reverse_id']
            if feed_id in self.state['reverse_attempted']:
                detail = self.backend.feed('reverse', feed_id, missing_ok=True)
                if detail is None:
                    raise CutoverError('反向任务 %s 已提交创建但未查到，结果不确定；不重复提交' % feed_id)
                self.verify_reverse_identity(link, detail)
                if replay_from_start and (detail.get('error') or detail.get('state') != 'normal'):
                    raise CutoverError('已提交的反向任务尚未进入 normal：' + feed_id)
                link.update(reverse_created=True, reverse_visible=True)
                self.event('reverse_create_reconciled', feed_id=feed_id, start_ts=str(boundary))
                continue
            # Use original saved config (not a newly modified task), without cached credentials.
            body = reverse_payload(link['forward'], link['reverse_id'], boundary, uri)
            for field in ('sync_point_interval', 'sync_point_retention'):
                value = body['replica_config'].get(field)
                if isinstance(value, int):
                    body['replica_config'][field] = '%ss' % (value / 1000000000.0)
            self.state['reverse_attempted'].append(link['reverse_id'])
            self.save()
            creation_started = time.monotonic()
            console('[任务] 创建反向链路 ' + feed_id)
            self.backend.api('reverse', 'changefeeds', 'POST', body)
            link['reverse_created'] = True
            duration = round(time.monotonic() - creation_started, 6)
            self.event('reverse_create_requested', feed_id=link['reverse_id'], start_ts=str(boundary),
                       duration_seconds=duration)
            console('[任务完成] 反向链路 %s 创建请求成功；耗时 %.2f 秒，继续验证就绪' %
                    (link['reverse_id'], duration), 'ok')
            # POST success can precede visibility in the owner's GET status view.
            visibility_timeout = min(30, self.options['catchup_timeout'])
            visibility_started = time.monotonic()
            visibility_deadline = visibility_started + visibility_timeout
            def visible():
                remaining = visibility_deadline - time.monotonic()
                if remaining <= 0:
                    return False
                detail = self.backend.feed('reverse', link['reverse_id'], missing_ok=True, timeout=remaining)
                if detail is not None and replay_from_start:
                    self.verify_reverse_identity(link, detail)
                    if detail.get('error') or detail.get('state') in ('error', 'failed', 'finished', 'stopped'):
                        raise CutoverError('反向任务创建后状态异常：' + link['reverse_id'])
                    if detail.get('state') != 'normal':
                        return False
                return detail is not None and time.monotonic() <= visibility_deadline
            self.wait('反向任务 %s 可见' % link['reverse_id'], visible, visibility_timeout,
                      interval=self.options.get('syncpoint_poll_interval', 1.0))
            link['reverse_visible'] = True
            self.event('reverse_visible', feed_id=link['reverse_id'],
                       duration_seconds=round(time.monotonic() - visibility_started, 6))
        if replay_from_start:
            console('[通过] 反向任务已进入 normal，放流后核对追平时间', 'ok')
            return
        if not self.state.get('reverse_ready_ts'):
            self.state['reverse_ready_ts'] = str(self.backend.tso('target'))
            self.event('target_reverse_ready', tso=self.state['reverse_ready_ts'])
        ready_ts = int(self.state['reverse_ready_ts'])
        self.print_tso(TSO_LABELS['reverse_ready_ts'], 'target', ready_ts)
        console('[检查] 反向任务已可见，开始核对 CDC 位点')
        self.wait_feeds('reverse', ready_ts)
        self.event('reverse_syncpoint_skipped', reason='以反向 CDC API 的 checkpoint/resolved 位点作为自动放流判据',
                   required_primary_ts=str(ready_ts))
        console('[通过] 反向 CDC 位点已覆盖，Syncpoint 留待人工核验', 'ok')

    def reverse_syncpoint_rows(self, feed_id, timeout=None):
        return self.backend.rows('source',
            'SELECT primary_ts, secondary_ts FROM tidb_cdc.syncpoint_v1 WHERE changefeed = %s '
            'AND ticdc_cluster_id = %s ORDER BY primary_ts DESC LIMIT 1' %
            (literal(feed_id), literal(self.options['reverse_cluster_id'])), timeout=timeout)

    def observe(self, side='target'):
        started = time.monotonic()
        duration = self.options['observe_timeout']
        deadline = started + duration
        direction = 'reverse' if side == 'target' else 'forward'
        label = '目标端' if side == 'target' else '源端'
        direction_label = '反向' if direction == 'reverse' else '正向'
        next_report = started
        previous_delayed = None
        while True:
            samples = {'sessions': self.backend.sessions(side), 'transactions': self.backend.transactions(side)}
            current = self.backend.tso(side)
            delayed = False
            for link in self.state['links']:
                feed = self.backend.feed(direction, link[direction + '_id'])
                checkpoint, resolved = progress(feed)
                if feed.get('state') != 'normal' or feed.get('error') or not checkpoint or not resolved:
                    raise CutoverError('恢复检查：同步任务异常')
                lag = _tso_lag_seconds(current, checkpoint)
                resolved_lag = _tso_lag_seconds(current, resolved)
                over_limit = max(lag, resolved_lag) > self.options['max_lag']
                self.event('cdc_observation', feed_id=link[direction + '_id'], checkpoint_lag=lag,
                           resolved_lag=resolved_lag, over_limit=over_limit)
                delayed = delayed or over_limit
            self.event('business_observation', side=side, data=samples, business_success='NOT_CONFIGURED')
            current_time = time.monotonic()
            finished = current_time >= deadline
            if finished or current_time >= next_report or delayed != previous_delayed:
                console('[观察] %.0f/%.0f 秒  |  %s连接 %d  |  事务 %d  |  %s CDC %s' % (
                    min(duration, current_time - started), duration, label, len(samples['sessions']),
                    len(samples['transactions']), direction_label,
                    '延迟超过 %g 秒' % self.options['max_lag'] if delayed else '延迟达标'),
                    'warning' if delayed else 'ok')
                next_report = current_time + OBSERVATION_REPORT_INTERVAL
                previous_delayed = delayed
            if finished:
                if delayed:
                    raise CutoverError('恢复检查：同步延迟超限')
                console('[业务验收] 请从业务探针确认放流后的成功写入和查询', 'warning')
                return
            time.sleep(min(self.options['poll_interval'], max(0, deadline - time.monotonic())))

    def verify_account_snapshot(self, side, fenced=False, partial=False):
        expected = self.state['accounts'][side]
        current = self.backend.accounts(side)
        if set(current) != set(expected):
            raise CutoverError('%s 账号清单与原批次不同' % side)
        for who, info in expected.items():
            if current[who].get('locked') != info.get('locked'):
                raise CutoverError('%s 账号锁定状态改变：%s' % (side, who))
            original = grant_signature(info['grants'])
            actual = grant_signature(self.backend.grants(side, who))
            allowed = original
            if not info['protected']:
                read_only = grant_signature(info['plan']['read_grants'])
                if partial and [side, who] in self.state['modified_accounts']:
                    if actual <= original | read_only:
                        continue
                if fenced:
                    allowed = read_only
            if actual != allowed:
                raise CutoverError('%s 账号权限与原批次不符：%s' % (side, who))
        if fenced and any(row[0] in self.business_users(side) for row in self.backend.transactions(side)):
            raise CutoverError('%s 存在业务事务，无法确认停写状态' % side)

    def verify_forward_identity(self, link, detail):
        uri = urllib.parse.urlsplit(detail.get('sink_uri') or '')
        target = self.config['target']
        saved = link['forward']
        if (uri.scheme not in ('mysql', 'tidb') or uri.hostname != target['host'] or
                (uri.port or 4000) != int(target['port']) or
                detail.get('config', {}).get('filter') != saved.get('config', {}).get('filter') or
                (saved.get('start_ts') is not None and str(detail.get('start_ts')) != str(saved['start_ts']))):
            raise CutoverError('正向任务归属或配置与本批次不一致：' + link['forward_id'])
        sink_user = urllib.parse.unquote(uri.username or '')
        accounts = [info for info in self.state['accounts']['target'].values() if info['user'] == sink_user]
        if not accounts or not all(info['protected'] for info in accounts):
            raise CutoverError('正向任务的目标端同步账号不在原批次保护范围：' + link['forward_id'])

    def verify_resume(self, record_resume=True):
        steps = self.state['steps']
        if PREFLIGHT_STEP not in steps:
            if self.has_mutation_intent():
                raise CutoverError('前置检查未完整记录，但已有操作意图；需人工核实')
            self.state['status'] = 'NEW'
            return
        if set(self.state.get('topology', {})) != {'source', 'target'} or not self.state.get('links'):
            raise CutoverError('原批次缺少集群身份或链路快照')
        released = TARGET_RELEASE_STEP in steps
        if self.state['target_may_have_writes'] and not released:
            raise CutoverError('目标端放流中断，目标可能已写入；不能自动续跑，请核实 R2 条件')
        if released:
            self.check_probe_state('second')
        elif SOURCE_DRAIN_STEP in steps:
            self.check_probe_state('paused')
        self.verify_topology()
        self.verify_account_snapshot('source', fenced=SOURCE_FENCE_STEP in steps,
                                     partial=SOURCE_FENCE_STEP not in steps)
        self.verify_account_snapshot('target', fenced=TARGET_FENCE_STEP in steps and not released,
                                     partial=TARGET_FENCE_STEP not in steps)
        for link in self.state['links']:
            forward_id, reverse_id = link['forward_id'], link['reverse_id']
            if FORWARD_READY_STEP in steps:
                forward = self.verify_forward_boundary(link, self.state['source_stop_ts'])
            else:
                forward = self.backend.feed('forward', forward_id)
                self.verify_forward_identity(link, forward)
                paused = forward.get('state') == 'stopped'
                if (forward.get('error') or forward.get('state') not in ('normal', 'stopped') or
                        (paused and forward_id not in self.state['pause_attempted']) or
                        (FORWARD_STOP_STEP in steps and not paused)):
                    raise CutoverError('正向任务状态与原批次不符：' + forward_id)
            reverse = self.backend.feed('reverse', reverse_id, missing_ok=True)
            if reverse_id in self.state['reverse_attempted']:
                if reverse is None:
                    raise CutoverError('反向任务创建结果无法核实，不重复提交：' + reverse_id)
                self.verify_reverse_identity(link, reverse)
                if reverse.get('error') or reverse.get('state') in ('failed', 'error', 'stopped', 'finished'):
                    raise CutoverError('反向任务异常，不能续跑：' + reverse_id)
                if REVERSE_CREATE_STEP in steps and reverse.get('state') != 'normal':
                    raise CutoverError('反向任务未处于 normal：' + reverse_id)
                if REVERSE_READY_STEP in steps:
                    ready = self.state['reverse_ready_ts']
                    if not caught_up(reverse, ready):
                        raise CutoverError('反向任务 CDC 位点未通过续跑复核：' + reverse_id)
            elif reverse is not None:
                raise CutoverError('存在未由本批次提交的同名反向任务：' + reverse_id)
        self.event('resume_verified' if record_resume else 'release_verified')
        console('[通过] 已核实原批次的集群、权限和同步链路', 'ok')

    def execute(self, resume=False):
        if resume:
            self.verify_resume()
            completed = self.state['steps']
            if completed:
                console('[续跑] 已完成 %d 步  |  最近完成  %s' % (len(completed), completed[-1]), 'ok')
        else:
            self.state.setdefault('workflow_version', WORKFLOW_VERSION)
            self.event('cutover_started')
        replay_from_start = self.state.get('workflow_version') == WORKFLOW_VERSION
        if replay_from_start and not all(self.state.get(key) for key in ('initial_source_ts', 'initial_target_ts')):
            if self.has_mutation_intent() or SOURCE_DRAIN_STEP in self.state['steps']:
                raise CutoverError('原批次缺少开跑 TSO，需人工核实')
            initial = {side: positive_tso(self.backend.tso(side)) for side in ('source', 'target')}
            if not all(initial.values()):
                raise CutoverError('无法获取两端开跑 TSO')
            for side, value in initial.items():
                key = 'initial_' + side + '_ts'
                self.state[key] = str(value)
            self.event('initial_cutover_tso', source_tso=self.state['initial_source_ts'],
                       target_tso=self.state['initial_target_ts'])
            for side, value in initial.items():
                self.print_tso(TSO_LABELS['initial_' + side + '_ts'], side, value)

        def advance(name, action, update_status=True):
            if name in self.state['steps']:
                return
            self.step(name, action, update_status=update_status)

        def drain():
            sides = ('source',) if replay_from_start else ('source', 'target')
            plans = {side: estimate_session_kill(self.session_groups(side)) for side in sides}
            self.check_kill_budget(plans, 'before_drain')
            self.event('source_drain_started')
            self.tgw('TGW摘流脚本：源端调0，目标端保持0', ('source', 'target'), ('first', 'paused'))

        advance(PREFLIGHT_STEP, self.preflight, update_status=False)
        advance('生成并核对目标端自增 ID 刷新清单', self.plan_auto_increment)
        advance(SOURCE_DRAIN_STEP, drain)
        advance('源端立即清理会话', lambda: self.kill_sessions('source'))
        if not replay_from_start:
            advance(SOURCE_FENCE_STEP, lambda: (self.restrict('source'), self.kill_sessions('source')))
        def record_source_stop():
            self.check_probe_state('paused')
            if not self.state.get('source_stop_ts'):
                self.state['source_stop_ts'] = str(self.backend.tso('source'))
            self.event('source_stop_boundary', tso=self.state['source_stop_ts'])
            self.print_tso(TSO_LABELS['source_stop_ts'], 'source', self.state['source_stop_ts'])
        advance('记录源端停写位点', record_source_stop)
        advance(FORWARD_READY_STEP, lambda: self.wait_feeds('forward', int(self.state['source_stop_ts'])))
        advance(FORWARD_STOP_STEP, lambda: self.pause('forward', [l['forward_id'] for l in self.state['links']]))
        advance(REVERSE_CREATE_STEP if replay_from_start else REVERSE_READY_STEP, self.create_reverse)
        # Keep target traffic isolated by TGW while reverse CDC is built. Revoke target writes
        # only after the reverse link is ready, immediately before target release.
        def isolate_target():
            console('[说明] 放流前暂收目标端业务写权限并清理连接，放流步骤复核通过后恢复原授权。')
            self.restrict('target')
            self.kill_sessions('target')
        if not replay_from_start:
            advance(TARGET_FENCE_STEP, isolate_target)
        def release():
            self.verify_resume(record_resume=False)
            if replay_from_start and not self.state.get('reverse_ready_ts'):
                self.state['reverse_ready_ts'] = str(self.backend.tso('target'))
                self.event('target_reverse_ready', tso=self.state['reverse_ready_ts'])
            # Persist conservative write classification before exposing the target to traffic.
            self.state['target_may_have_writes'] = True
            self.save()
            if not replay_from_start:
                self.restore('target')
            self.tgw('TGW目标端放流脚本', probe_transition=('paused', 'second'))
        advance(TARGET_RELEASE_STEP, release)
        self.record_cutover_window()
        if replay_from_start:
            advance(SOURCE_FENCE_STEP, self.fence_source_after_release)
        def observe_after_release():
            if replay_from_start:
                self.wait_feeds('reverse', int(self.state['reverse_ready_ts']))
            self.observe()
        advance('放流后检查', observe_after_release)
        self.state['status'] = COMPLETED_STATUS
        self.event('completed', final_validation='NOT_EXECUTED')

    def fence_source_after_release(self, *probe_states):
        self.check_probe_state(*(probe_states or ('second',)))
        self.restrict('source')
        self.verify_account_snapshot('source', fenced=True)

    def record_cutover_window(self):
        events = self.state['events']
        if any(event['action'] == 'cutover_window' for event in events):
            return
        start = next((event['at'] for event in events if event['action'] == 'source_drain_started'), None)
        if start is None:
            # Reports for a resumed older batch can use its saved drain step timestamp.
            start = next((event['at'] for event in events if event['action'] == 'step_started'
                          and event.get('step') == SOURCE_DRAIN_STEP), None)
        end = next((event['at'] for event in reversed(events) if event['action'] == 'step_completed'
                    and event.get('step') == TARGET_RELEASE_STEP), None)
        if start is None or end is None:
            return
        timestamp_format = '%Y-%m-%d %H:%M:%S.%f'
        duration = (datetime.datetime.strptime(end, timestamp_format) -
                    datetime.datetime.strptime(start, timestamp_format)).total_seconds()
        if duration < 0:
            console('[停写窗口] 本机时间出现回拨，请核对日志时间戳', 'warning')
            return
        window = {'duration_seconds': duration, 'target_seconds': CUTOVER_WINDOW_TARGET,
                  'over_target': duration > CUTOVER_WINDOW_TARGET, 'drain_at': start, 'release_at': end}
        self.event('cutover_window', **window)
        console('[停写窗口] ' + cutover_window_summary(window), 'warning' if window['over_target'] else 'ok')

    def rollback_r1(self):
        if self.state.get('target_may_have_writes'):
            raise CutoverError('目标可能已产生业务写入，禁止 R1；应选择 R2 或人工核实')
        self.step('R1 核实集群拓扑', self.verify_topology)
        self.start_recovery('R1')
        self.step('R1 保持目标隔离', lambda: (self.restrict('target'), self.kill_sessions('target')))
        def stop_reverse():
            ids = []
            replayed = self.state.get('workflow_version') == WORKFLOW_VERSION
            for link in self.state['links']:
                feed_id = link['reverse_id']
                if feed_id in self.state['reverse_attempted']:
                    detail = self.backend.feed('reverse', feed_id, missing_ok=True)
                    if replayed and detail is None:
                        raise CutoverError('反向任务的回放结果无法核实，暂不能恢复源端写入：' + feed_id)
                    if detail is not None:
                        self.verify_reverse_identity(link, detail)
                        if replayed:
                            self.wait_r1_replay(link)
                        ids.append(feed_id)
            self.pause('reverse', ids)
        self.step('R1 暂停已创建反向任务', stop_reverse)
        def resume_forward():
            for feed_id in self.state['pause_attempted']:
                detail = self.backend.feed('forward', feed_id)
                if detail.get('error') or detail.get('state') not in ('stopped', 'normal'):
                    raise CutoverError('正向任务异常，不能继续 R1：' + feed_id)
                if detail.get('state') == 'stopped':
                    self.backend.api('forward', 'changefeeds/' + urllib.parse.quote(feed_id, safe='') + '/resume', 'POST', {})
                self.wait('恢复正向任务', lambda: self.backend.feed('forward', feed_id).get('state') == 'normal',
                          self.options['catchup_timeout'])
        self.step('R1 恢复本次暂停的正向任务', resume_forward)
        self.step('R1 恢复源端原权限', lambda: self.restore('source'))
        self.step('R1 恢复源端流量', lambda: self.tgw('TGW恢复源端权重脚本',
                                                      probe_transition=('paused', 'first')))
        self.step('R1 源端连接及同步检查', lambda: self.observe('source'))
        self.state['status'] = 'R1_MOCK_TGW_BUSINESS_UNCONFIRMED'
        self.event('rollback_r1_completed')

    def wait_r1_replay(self, link):
        if not self.state.get('r1_replay_boundary'):
            self.state['r1_replay_boundary'] = str(self.backend.tso('target'))
            self.event('r1_replay_boundary', tso=self.state['r1_replay_boundary'])
        boundary = self.state['r1_replay_boundary']
        feed_id = link['reverse_id']

        def ready():
            detail = self.backend.feed('reverse', feed_id)
            self.verify_reverse_identity(link, detail)
            if detail.get('error') or detail.get('state') not in ('normal', 'stopped'):
                raise CutoverError('反向任务状态异常，暂不能恢复源端写入：' + feed_id)
            covered = covers_boundary(detail, boundary)
            if detail.get('state') == 'stopped' and not covered:
                raise CutoverError('反向任务已暂停且尚未覆盖回放边界：' + feed_id)
            return covered

        self.wait('R1 核对反向回放追平 ' + feed_id, ready, self.options['catchup_timeout'])

    def source_fence_pending(self):
        return (self.state.get('workflow_version') == WORKFLOW_VERSION and
                SOURCE_FENCE_STEP not in self.state.get('steps', []))

    def rollback_r2(self):
        if not self.state.get('target_may_have_writes'):
            raise CutoverError('当前未进入目标放流阶段，请选择 R1')
        self.step('R2 核实链路、隔离状态和清理范围', lambda: self.verify_r2_eligibility(allow_pending_fence=True))
        self.start_recovery('R2')
        if self.source_fence_pending():
            self.step(SOURCE_FENCE_STEP, lambda: self.fence_source_after_release('second', 'paused'))
        if not self.state.get('target_stop_ts'):
            self.step('R2 目标端摘流', lambda: self.tgw('TGW目标端调0脚本', ('target',), ('second', 'paused')))
            self.step('R2 目标端回收写权限', lambda: self.restrict('target'))
            self.step('R2 目标端立即清理会话', lambda: self.kill_sessions('target'))
        def record_target_stop():
            if self.state.get('r2_cleanup_completed'):
                self.check_probe_state('paused', 'first')
            else:
                self.check_probe_state('paused')
            if self.state.get('target_stop_ts'):
                self.event('target_stop_boundary_reused', tso=self.state['target_stop_ts'])
                self.print_tso('复用' + TSO_LABELS['target_stop_ts'], 'target', self.state['target_stop_ts'])
                return
            self.state['target_stop_ts'] = str(self.backend.tso('target'))
            self.event('target_stop_boundary', tso=self.state['target_stop_ts'])
            self.print_tso(TSO_LABELS['target_stop_ts'], 'target', self.state['target_stop_ts'])
        self.step('R2 记录目标端停写位点', record_target_stop)
        if not self.state.get('r2_cleanup_completed'):
            def verify_caught_up():
                boundary = self.state['target_stop_ts']
                self.wait_r2_reverse(int(boundary))
                self.state['r2_verified_ts'] = boundary
                self.event('r2_reverse_caught_up', target_stop_ts=boundary)
            self.step('R2 全部反向链路追平', verify_caught_up)
            self.step('R2 暂停全部反向链路', lambda: self.pause('reverse', [feed_id for feed_id in self.r2_reverse_ids()
                if self.backend.feed('reverse', feed_id, missing_ok=True) is not None]))
            self.step('R2 移除本批次反向任务并确认', self.remove_r2_reverse)
            self.step('R2 删除原源端 tidb_cdc 库并确认', self.drop_r2_syncpoint_database)
        def restore_source():
            self.verify_r2_eligibility()
            self.restore('source')
        self.step('R2 恢复源端原权限', restore_source)
        self.step('R2 恢复源端流量', lambda: self.tgw('TGW恢复源端权重脚本',
                                                      probe_transition=('paused', 'first')))
        self.event('r2_connections', sessions=self.backend.sessions('source'), transactions=self.backend.transactions('source'))
        self.state['status'] = 'R2_MOCK_TGW_BUSINESS_UNCONFIRMED'
        self.event('rollback_r2_completed', reverse_tasks='removed', source_tidb_cdc='dropped',
                   forward_tasks='remain stopped; rebase required before restart')

    def r2_reverse_ids(self):
        ids = [link['reverse_id'] for link in self.state['links']]
        if (not ids or len(ids) != len(set(ids)) or
                set(ids) != set(self.state['reverse_attempted']) or
                not all(link.get('reverse_created') for link in self.state['links'])):
            raise CutoverError('本批次反向任务归属记录不完整，禁止清理')
        return ids

    def start_recovery(self, choice):
        if self.state.get('recovery_path', choice) != choice:
            raise CutoverError('该批次已进入其他回退路径；请保留现场并人工核实')
        self.state['recovery_path'] = choice
        self.event('recovery_started', path=choice)

    def has_mutation_intent(self):
        return any(self.state.get(key) for key in ('modified_accounts', 'session_kill_attempted',
                   'pause_attempted', 'reverse_attempted', 'target_may_have_writes'))

    def recovery_advice(self):
        if not self.has_mutation_intent():
            return None, '未发现数据库或 CDC 修改意图；无需自动回退。'
        if not self.state.get('target_may_have_writes'):
            if self.state.get('topology') and self.state.get('links'):
                return 'R1', '目标尚未放流，可进入 R1 核实。'
            return None, '前置快照不完整，需人工核实现场。'
        try:
            self.verify_r2_eligibility(allow_pending_fence=True)
        except Exception as exc:
            return None, '禁止 R1；当前无法进入 R2：%s。请保留现场。' % failure_reason(exc)
        return 'R2', '禁止 R1；R2 前置核实通过，仍需完成目标停写、反向追平和清理确认。'

    def r2_removal_allowed(self, feed_id):
        return bool(self.state.get('target_stop_ts') and
                    self.state.get('r2_verified_ts') == self.state['target_stop_ts'] and
                    feed_id in self.state.get('reverse_remove_attempted', []))

    def verify_reverse_identity(self, link, detail):
        source = self.config['source']
        uri = urllib.parse.urlsplit(detail.get('sink_uri', ''))
        if (str(detail.get('start_ts')) != str(self.state['reverse_start_ts']) or
                detail.get('config', {}).get('filter', {}).get('rules') !=
                link['forward']['config']['filter']['rules'] or
                uri.scheme not in ('mysql', 'tidb') or uri.hostname != source['host'] or
                (uri.port or 4000) != int(source['port']) or
                urllib.parse.unquote(uri.username or '') != source['user']):
            raise CutoverError('反向任务归属与本批次不一致：' + link['reverse_id'])

    def check_r2_reverse_owner(self, link, detail, require_stopped=True):
        if detail is None:
            if not self.r2_removal_allowed(link['reverse_id']):
                raise CutoverError('反向任务缺失且没有已追平的移除记录：' + link['reverse_id'])
            return
        self.verify_reverse_identity(link, detail)
        if require_stopped and (detail.get('state') != 'stopped' or detail.get('error') or
                                not covers_boundary(detail, self.state['target_stop_ts'])):
            raise CutoverError('反向任务未确认在追平后暂停，禁止清理：' + link['reverse_id'])

    def check_r2_cleanup_scope(self, require_stopped=True):
        ids = self.r2_reverse_ids()
        # Fail closed even for stopped unrelated feeds: they can still be resumed.
        response = self.backend.api('reverse', 'changefeeds?state=all')
        items = response.get('items')
        if not isinstance(items, list) or response.get('total', len(items)) != len(items):
            raise CutoverError('反向 CDC 任务清单不完整，禁止清理')
        namespace = self.options.get('namespace', 'default')
        foreign = sorted(item.get('id', '<unknown>') for item in items
                         if item.get('id') not in ids or item.get('namespace', namespace) != namespace)
        if foreign:
            raise CutoverError('反向 CDC 存在非本批次任务，禁止删除原源端 tidb_cdc 库：%s' %
                               ', '.join(foreign))
        for link in self.state['links']:
            self.check_r2_reverse_owner(link, self.backend.feed('reverse', link['reverse_id'], missing_ok=True),
                                        require_stopped=require_stopped)
            forward = self.backend.feed('forward', link['forward_id'])
            self.verify_forward_identity(link, forward)
            if forward.get('state') != 'stopped' or forward.get('error'):
                raise CutoverError('正向任务未保持暂停，禁止清理：' + link['forward_id'])
        tables = self.backend.rows('source',
            "SELECT TABLE_NAME FROM information_schema.TABLES WHERE TABLE_SCHEMA = 'tidb_cdc'")
        if any(row[0] != 'syncpoint_v1' for row in tables):
            raise CutoverError('原源端 tidb_cdc 库存在其他表，禁止删除')
        if tables:
            owners = self.backend.rows('source', 'SELECT DISTINCT ticdc_cluster_id, changefeed '
                                       'FROM tidb_cdc.syncpoint_v1')
            if any(row[0] != self.options['reverse_cluster_id'] or row[1] not in ids for row in owners):
                raise CutoverError('原源端 Syncpoint 存在非本批次记录，禁止删除 tidb_cdc 库')
        if require_stopped:
            self.event('r2_cleanup_scope_checked', reverse_ids=ids, namespace=namespace,
                       source_tables=[row[0] for row in tables])

    def verify_r2_eligibility(self, allow_pending_fence=False):
        self.verify_topology()
        if not self.state.get('reverse_start_ts'):
            raise CutoverError('缺少反向链路起点，禁止 R2')
        boundary = self.state.get('target_stop_ts')
        if boundary:
            self.verify_account_snapshot('target', fenced=True)
        else:
            self.verify_account_snapshot('target', partial=True)
        cleanup_done = self.state.get('r2_cleanup_completed', False)
        pending_fence = allow_pending_fence and self.source_fence_pending() and not boundary
        self.verify_account_snapshot('source', fenced=not cleanup_done and not pending_fence,
                                     partial=cleanup_done or pending_fence)
        self.check_r2_cleanup_scope(require_stopped=False)
        for link in self.state['links']:
            feed_id = link['reverse_id']
            detail = self.backend.feed('reverse', feed_id, missing_ok=True)
            if detail is None and self.r2_removal_allowed(feed_id):
                continue
            if detail is None or detail.get('error') or detail.get('state') not in ('normal', 'stopped') or cleanup_done:
                raise CutoverError('反向链路缺失或异常，禁止 R2：' + feed_id)
            if detail.get('state') == 'stopped' and (not boundary or not covers_boundary(detail, boundary)):
                raise CutoverError('反向任务已暂停但未覆盖 target_stop_ts，不能继续 R2：' + feed_id)
        if cleanup_done and self.backend.rows('source',
                "SELECT SCHEMA_NAME FROM information_schema.SCHEMATA WHERE SCHEMA_NAME = 'tidb_cdc'"):
            raise CutoverError('原源端 tidb_cdc 已重新出现，禁止继续 R2')

    def remove_r2_reverse(self):
        self.check_r2_cleanup_scope()
        for link in self.state['links']:
            feed_id = link['reverse_id']
            detail = self.backend.feed('reverse', feed_id, missing_ok=True)
            self.check_r2_reverse_owner(link, detail)
            if detail is not None:
                attempted = self.state.setdefault('reverse_remove_attempted', [])
                if feed_id not in attempted:
                    attempted.append(feed_id)
                self.event('reverse_remove_requested', feed_id=feed_id)
                self.backend.api('reverse', 'changefeeds/' + urllib.parse.quote(feed_id, safe=''), 'DELETE')
            self.wait('移除反向任务 ' + feed_id,
                      lambda: self.backend.feed('reverse', feed_id, missing_ok=True) is None,
                      self.options['catchup_timeout'])
            removed = self.state.setdefault('reverse_removed', [])
            if feed_id not in removed:
                removed.append(feed_id)
            self.event('reverse_removed', feed_id=feed_id)

    def drop_r2_syncpoint_database(self):
        ids = self.r2_reverse_ids()
        if set(self.state.get('reverse_removed', [])) != set(ids):
            raise CutoverError('反向任务移除尚未全部确认，禁止删除 tidb_cdc 库')
        self.check_r2_cleanup_scope()
        if any(self.backend.feed('reverse', feed_id, missing_ok=True) is not None for feed_id in ids):
            raise CutoverError('反向任务仍存在，禁止删除 tidb_cdc 库')
        def absent():
            return not self.backend.rows('source',
                "SELECT SCHEMA_NAME FROM information_schema.SCHEMATA WHERE SCHEMA_NAME = 'tidb_cdc'")
        if not absent():
            self.event('r2_database_drop_requested', side='source', database='tidb_cdc')
            self.backend.sql('source', 'DROP DATABASE IF EXISTS `tidb_cdc`')
            self.wait('删除原源端 tidb_cdc 库', absent, self.options['catchup_timeout'],
                      interval=self.options.get('syncpoint_poll_interval', 1.0))
        self.state['r2_cleanup_completed'] = True
        self.event('r2_cleanup_completed', side='source', database='tidb_cdc', reverse_ids=ids)

    def verify_topology(self):
        if set(self.state.get('topology', {})) != {'source', 'target'}:
            raise CutoverError('原批次缺少两端集群拓扑')
        for side, expected in self.state.get('topology', {}).items():
            rows = self.backend.rows(side, "SELECT INSTANCE FROM information_schema.CLUSTER_INFO WHERE TYPE = 'pd'")
            if sorted(r[0] for r in rows) != expected:
                raise CutoverError('集群拓扑变化，请人工核实身份后恢复：' + side)


def run_command(config, args):
    options = load_options(config)
    run_dir = getattr(args, 'run_dir', None)
    if args.command in ('cutover-status', 'cutover-rollback', 'cutover-resume') and not run_dir:
        raise ConfigError('该命令需要 --run-dir 指定原切换批次')
    if args.command in ('cutover-rollback', 'cutover-resume') and not args.execute:
        raise ConfigError('执行回退或续跑需要 --execute')
    if args.command in ('cutover', 'cutover-check') and run_dir:
        raise ConfigError('继续原批次请使用 cutover-resume，查询请使用 cutover-status')
    if run_dir and not os.path.isfile(os.path.join(run_dir, 'cutover_state.json')):
        raise ConfigError('找不到原切换批次状态文件')
    if args.command == 'cutover-status':
        with open(os.path.join(run_dir, 'cutover_state.json'), encoding='utf-8') as handle:
            print(json.dumps(redact(json.load(handle)), ensure_ascii=False, indent=2))
        return 0
    with SingleInstanceLock(config['lock_file']):
        if args.command == 'cutover' and getattr(args, 'execute', False):
            for state_path in glob.glob(os.path.join(config['output_dir'], 'cutover_*', 'cutover_state.json')):
                with open(state_path, encoding='utf-8') as handle:
                    previous = json.load(handle)
                if any(previous.get(key) for key in ('modified_accounts', 'session_kill_attempted',
                       'pause_attempted', 'reverse_attempted', 'target_may_have_writes')) and previous.get('status') not in (
                        'R1_MOCK_TGW_BUSINESS_UNCONFIRMED', 'R2_MOCK_TGW_BUSINESS_UNCONFIRMED'):
                    raise ConfigError('存在已修改权限的切换批次，请先查看并处理该批次：' + state_path)
        runner = Cutover(config, options, run_dir)
        if args.command == 'cutover-resume' and (runner.state.get('workflow_version') not in (1, WORKFLOW_VERSION) or
                runner.state.get('recovery_path') or runner.state['status'] == COMPLETED_STATUS):
            raise ConfigError('该批次不支持继续正向切换：可能为旧批次、已经回退或已经完成')
        if args.command == 'cutover-rollback' and runner.state['status'] in (
                'R1_MOCK_TGW_BUSINESS_UNCONFIRMED', 'R2_MOCK_TGW_BUSINESS_UNCONFIRMED'):
            raise ConfigError('该批次已回退完成')
        action = {'cutover-resume': '续跑', 'cutover-rollback': '回退'}.get(args.command, '执行')
        if not getattr(args, 'execute', False):
            action = '只读检查'
        section('TiDB 切换  ·  ' + action)
        console('批次  ' + os.path.basename(runner.run_dir))
        try:
            if not getattr(args, 'execute', False):
                runner.step(PREFLIGHT_STEP, runner.preflight, update_status=False, require_confirmation=False)
                console('只读检查通过。账号、权限和任务快照已保存，尚未修改数据库或 CDC。', 'ok')
                console('[警告] cutover --execute 会操作数据库和 CDC；TGW 仍为模拟。', 'warning')
            elif args.command == 'cutover-rollback':
                choice = getattr(args, 'rollback', None)
                if choice not in ('R1', 'R2'):
                    raise ConfigError('请使用 --rollback R1 或 --rollback R2')
                if not runner.state.get('accounts', {}).get('target') or not runner.state.get('links'):
                    raise CutoverError('前置快照不完整，未进入可自动回退阶段')
                (runner.rollback_r1 if choice == 'R1' else runner.rollback_r2)()
            else:
                runner.execute(resume=args.command == 'cutover-resume')
            section('批次结果')
            status = runner.state['status']
            console('结果      ' + STATUS_LABELS.get(status, status),
                    'warning' if getattr(args, 'execute', False) else 'ok')
            console('状态码    %s\n状态文件  %s' % (status, runner.path))
            runner.publish_report()
            return 0
        except (Exception, KeyboardInterrupt) as exc:
            runner.state['status'] = 'MANUAL_RECOVERY_REQUIRED' if getattr(args, 'execute', False) else 'CHECK_FAILED'
            # Avoid SQL/API exception text containing credentials or business SQL.
            reason = failure_reason(exc)
            runner.event('failed', reason=reason)
            section('执行中止', 'error', stream=sys.stderr)
            console('原因      ' + reason, 'error', stream=sys.stderr)
            console('状态文件  ' + runner.path, stream=sys.stderr)
            candidate = None
            if getattr(args, 'execute', False):
                candidate, guidance = runner.recovery_advice()
                runner.event('recovery_assessed', candidate=candidate, guidance=guidance)
                console('[警告] 当前未自动恢复权限或流量。' + guidance, 'warning', stream=sys.stderr)
                can_resume_released = (runner.state.get('workflow_version') == WORKFLOW_VERSION and
                                       TARGET_RELEASE_STEP in runner.state['steps'] and not runner.state.get('recovery_path'))
                if runner.state.get('target_may_have_writes') and not can_resume_released:
                    console('[断点] 当前目标可能已经写入，请先完成 R2，不能直接续跑。',
                            'warning', stream=sys.stderr)
                else:
                    console('[续跑命令]\n  ' +
                            command_line('cutover-resume', args.config, runner.run_dir),
                            'warning', stream=sys.stderr)
                if candidate:
                    console('[%s 回退命令]\n  %s' %
                            (candidate, command_line('cutover-rollback', args.config,
                                                     runner.run_dir, ('--rollback', candidate))),
                            'warning', stream=sys.stderr)
            else:
                console('只读检查未通过，未执行 KILL、权限回收或 CDC 创建/暂停，无需 R1/R2 回退。',
                        'warning', stream=sys.stderr)
            runner.publish_report()
            if candidate and sys.stdin.isatty() and args.command != 'cutover-rollback':
                while True:
                    try:
                        choice = input('  输入 %s 核实回退，或直接回车保留现场：' % candidate).strip().upper()
                    except (EOFError, KeyboardInterrupt):
                        choice = ''
                    if not choice:
                        break
                    if choice != candidate:
                        console('[提示] 当前没有该恢复选项，请输入 %s 或直接回车保留现场。' % candidate,
                                'warning', stream=sys.stderr)
                        continue
                    try:
                        (runner.rollback_r1 if choice == 'R1' else runner.rollback_r2)()
                    except (Exception, KeyboardInterrupt) as recovery_error:
                        runner.state['status'] = 'MANUAL_RECOVERY_REQUIRED'
                        reason = failure_reason(recovery_error)
                        runner.event('recovery_failed', reason=reason)
                        console('恢复失败：%s；保留隔离与现场。请检查状态文件。' % reason, 'error', stream=sys.stderr)
                    finally:
                        runner.publish_report()
                    break
            return 2
