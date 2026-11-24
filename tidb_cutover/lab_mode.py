#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""Synthetic lab fixtures and bounded incremental workload. No third-party packages."""
from __future__ import print_function

import argparse
import configparser
import datetime
import hashlib
import json
import os
import re
import signal
import subprocess
import sys
import threading
import time
import urllib.parse
import uuid

from .small_mode import load_config, SingleInstanceLock, _matches_table_pattern
from .cutover_mode import Backend, load_options, literal, account, atomic_json, grant_signature


class LabError(Exception):
    pass


def names(prefix):
    if not re.match(r'^lab_[a-z0-9_]{1,16}$', prefix):
        raise ValueError('prefix 必须为 lab_ 开头的小写字母/数字/下划线，总长 5~20')
    return {'databases': [prefix + '_a', prefix + '_b'],
            'users': {profile: prefix + '_' + profile for profile in
                      ('rw1', 'rw2', 'role', 'scoped', 'hold', 'keep', 'reader')},
            'role': prefix + '_writer_role'}


def ident(value):
    if not re.match(r'^[a-z0-9_]+$', value):
        raise ValueError('实验对象名称无效')
    return '`' + value + '`'


def seed_sql(database, rows, payload_bytes, batch=250):
    for start in range(1, rows + 1, batch):
        values = ['(%s,1000000,REPEAT(\'x\',%s))' % (i, payload_bytes)
                  for i in range(start, min(rows + 1, start + batch))]
        yield 'INSERT INTO %s.accounts(id,balance,payload) VALUES %s;' % (ident(database), ','.join(values))


def transaction_sql(database, run_id, worker, sequence, origin):
    if not re.match(r'^[a-zA-Z0-9_-]+$', run_id) or origin not in ('source', 'target'):
        raise ValueError('事务标签无效')
    db = ident(database)
    event = literal('%s-%s-%s' % (run_id, worker, sequence))
    previous = ','.join(literal('%s-%s-%s' % (run_id, worker, sequence - n)) for n in (1, 2))
    return ('START TRANSACTION; '
            'UPDATE {db}.accounts SET balance=balance+1 WHERE id={row}; '
            'INSERT INTO {db}.events(event_id,origin,delta) VALUES ({event},{origin},1); '
            'INSERT INTO {db}.churn(event_id) VALUES ({event}); '
            'DELETE FROM {db}.churn WHERE event_id IN ({previous}); COMMIT;').format(
                db=db, row=worker + 1, event=event, previous=previous, origin=literal(origin))


def existing_feeds(config, lab):
    """GET only. Never create, pause, edit or delete an existing CDC job."""
    options = load_options(config)
    api = Backend(config, options)
    response = api.api('forward', 'changefeeds?state=all')
    items = response.get('items', [])
    ids = [i['id'] for i in items] if options['changefeeds'] == ['*'] else options['changefeeds']
    if not ids or not set(ids).issubset(set(i['id'] for i in items)):
        raise LabError('找不到配置的现有 CDC 任务，未进行造数')
    tables = [db + '.' + table for db in lab['names']['databases'] for table in ('accounts', 'events', 'churn')]
    coverage = {table: [] for table in tables}
    selected = []
    for feed_id in ids:
        detail = api.feed('forward', feed_id)
        uri = urllib.parse.urlsplit(detail.get('sink_uri', ''))
        target = config['target']
        if uri.scheme not in ('mysql', 'tidb') or uri.hostname != target['host'] or (uri.port or 4000) != int(target['port']):
            if options['changefeeds'] == ['*']:
                continue
            raise LabError('现有 CDC 下游与 [target] 不一致：' + feed_id)
        rules = detail.get('config', {}).get('filter', {}).get('rules', [])
        matched = [table for table in tables if _matches_table_pattern(table, rules)]
        if not matched:
            continue
        if detail.get('state') != 'normal' or detail.get('error'):
            raise LabError('现有 CDC 未正常运行：' + feed_id)
        if not detail.get('config', {}).get('enable_sync_point'):
            raise LabError('现有 CDC 未启用 Syncpoint，请由操作方核实配置：' + feed_id)
        if detail.get('config', {}).get('filter', {}).get('event_filters'):
            raise LabError('实验暂不支持事件过滤任务：' + feed_id)
        selected.append(feed_id)
        for table in matched:
            coverage[table].append(feed_id)
    invalid = [table for table, feeds in coverage.items() if len(feeds) != 1]
    if invalid:
        raise LabError('测试表未被现有 CDC 唯一覆盖：%s；请配置 [lab] databases 为已有同步范围内的库，工具不会修改 CDC' % ', '.join(invalid))
    return selected


def read_lab(config):
    parser = configparser.ConfigParser(interpolation=None)
    with open(config['config_path'], encoding='utf-8') as handle:
        parser.read_file(handle)
    if 'lab' not in parser:
        raise LabError('缺少 [lab]，参考 docs/lab.md')
    section = parser['lab']
    lab = {'prefix': section.get('prefix', 'lab_demo'), 'password': section.get('user_password', ''),
           'rows': section.getint('rows_per_schema', 10000),
           'payload': section.getint('payload_bytes', 128),
           'directory': os.path.abspath(section.get('output_dir', './lab_runs'))}
    lab['names'] = names(lab['prefix'])
    databases = [s.strip() for s in section.get('databases', '').split(',') if s.strip()]
    if databases:
        if len(databases) > 2 or len(set(databases)) != len(databases):
            raise LabError('[lab] databases 支持 1~2 个不同数据库')
        for db in databases:
            ident(db)
            if db in ('mysql', 'test', 'sys', 'information_schema', 'performance_schema', 'metrics_schema', 'tidb_cdc'):
                raise LabError('请使用专用实验业务库')
        lab['names']['databases'] = databases
    if not lab['password'] or lab['password'] == '<fill-lab-password>':
        raise LabError('请在 [lab] user_password 填写实验账号密码')
    if lab['rows'] < 128 or not 0 <= lab['payload'] <= 4096:
        raise LabError('rows_per_schema 至少 128；payload_bytes 范围 0~4096')
    return lab


def mysql_args(config, connection):
    return [config['mysql_binary'], '--protocol=tcp', '--batch', '--raw', '--skip-column-names',
            '--connect-timeout=10', '-h', connection['host'], '-P', str(connection['port']),
            '-u', connection['user']]


def run_sql(config, connection, sql, timeout=30):
    env = os.environ.copy()
    env['MYSQL_PWD'] = connection['password']
    # stdin avoids exposing CREATE USER passwords in process command lines.
    process = subprocess.Popen(mysql_args(config, connection), stdin=subprocess.PIPE,
                               stdout=subprocess.PIPE, stderr=subprocess.PIPE, env=env)
    try:
        output, error = process.communicate(sql.encode('utf-8'), timeout=timeout)
    except subprocess.TimeoutExpired:
        process.kill()
        process.communicate()
        raise LabError('MYSQL_TIMEOUT_COMMIT_UNKNOWN')
    if process.returncode:
        match = re.search(rb'ERROR\s+(\d+)', error)
        raise LabError('MYSQL_ERROR_' + (match.group(1).decode('ascii') if match else 'UNKNOWN'))
    return output.decode('utf-8', 'replace').strip()


def connection(config, lab, side, profile):
    value = dict(config[side])
    value.update(user=lab['names']['users'][profile], password=lab['password'])
    return value


def manifest_path(lab):
    return os.path.join(lab['directory'], lab['prefix'] + '_manifest.json')


def require_manifest(config, lab):
    with open(manifest_path(lab), encoding='utf-8') as handle:
        data = json.load(handle)
    if data.get('status') not in ('READY', 'FEEDS_CREATED'):
        raise LabError('实验初始化未完成；请保留现场并使用新 prefix 重建，不覆盖旧对象')
    if data.get('data_origin') != 'UPSTREAM_CDC':
        raise LabError('这是旧版双端造数记录，请勿重复造数；保留已有数据，改用新的专用实验对象')
    if data.get('names') != lab['names']:
        raise LabError('实验对象配置与初始化记录不一致')
    for side in ('source', 'target'):
        expected = {k: config[side][k] for k in ('host', 'port', 'user')}
        if data[side] != expected:
            raise LabError('实验连接与初始化记录不一致')
    return data


def setup(config, lab):
    path = manifest_path(lab)
    if os.path.exists(path):
        raise LabError('实验前缀已有记录，请使用新 prefix，禁止覆盖')
    n = lab['names']
    forward_feeds = existing_feeds(config, lab)
    source_schemas = set()
    for side in ('source', 'target'):
        control = config[side]
        for db in n['databases']:
            found = run_sql(config, control, 'SELECT SCHEMA_NAME FROM information_schema.SCHEMATA WHERE SCHEMA_NAME=' + literal(db))
            if found and side == 'source':
                source_schemas.add(db)
            tables = run_sql(config, control, 'SELECT TABLE_NAME FROM information_schema.TABLES WHERE TABLE_SCHEMA=%s '
                             "AND TABLE_NAME IN ('accounts','events','churn')" % literal(db))
            if tables:
                raise LabError('实验表已存在，禁止覆盖：' + db)
        all_names = list(n['users'].values()) + [n['role']]
        existing = run_sql(config, control, 'SELECT User FROM mysql.user WHERE User IN (%s)' % ','.join(literal(u) for u in all_names))
        if existing:
            raise LabError('实验账号已存在，禁止覆盖')
    # Before any DDL, assert two distinct PD sets; prohibit accidental same-cluster setup.
    topology = [set(run_sql(config, config[side],
                "SELECT INSTANCE FROM information_schema.CLUSTER_INFO WHERE TYPE='pd'").splitlines())
                for side in ('source', 'target')]
    if not all(topology) or topology[0] & topology[1]:
        raise LabError('无法确认两个独立集群，停止构造数据')
    state = {'status': 'CREATING', 'prefix': lab['prefix'], 'names': n, 'grants': {},
             'data_origin': 'UPSTREAM_CDC', 'forward_feeds': forward_feeds}
    for side in ('source', 'target'):
        state[side] = {k: config[side][k] for k in ('host', 'port', 'user')}
    atomic_json(path, state)
    for side in ('source', 'target'):
        control = config[side]
        for db in n['databases'] if side == 'source' else []:
            schema = ident(db)
            if db not in source_schemas:
                run_sql(config, control, 'CREATE DATABASE ' + schema)
            run_sql(config, control,
                'CREATE TABLE {db}.accounts(id BIGINT PRIMARY KEY, balance BIGINT NOT NULL, payload VARCHAR(4096) NOT NULL);'
                'CREATE TABLE {db}.events(event_id VARCHAR(96) PRIMARY KEY, origin VARCHAR(8) NOT NULL, delta BIGINT NOT NULL);'
                'CREATE TABLE {db}.churn(event_id VARCHAR(96) PRIMARY KEY);'.format(db=schema))
            for stmt in seed_sql(db, lab['rows'], lab['payload']):
                run_sql(config, control, stmt)
        role = account(n['role'], '%')
        run_sql(config, control, 'CREATE ROLE ' + role)
        for db in n['databases']:
            run_sql(config, control, 'GRANT SELECT,INSERT,UPDATE,DELETE ON %s.* TO %s' % (ident(db), role))
        state['grants'][side] = {}
        for profile, user in sorted(n['users'].items()):
            who = account(user, '%')
            run_sql(config, control, 'CREATE USER %s IDENTIFIED BY %s' % (who, literal(lab['password'])))
            if profile == 'role':
                run_sql(config, control, 'GRANT %s TO %s; SET DEFAULT ROLE %s TO %s;' % (role, who, role, who))
            else:
                privileges = 'SELECT' if profile in ('reader', 'keep') else 'SELECT,INSERT,UPDATE,DELETE'
                for db in n['databases'][:1] if profile == 'scoped' else n['databases']:
                    run_sql(config, control, 'GRANT %s ON %s.* TO %s' % (privileges, ident(db), who))
            state['grants'][side][who] = run_sql(config, control, 'SHOW GRANTS FOR ' + who).splitlines()
        state['grants'][side][role] = run_sql(config, control, 'SHOW GRANTS FOR ' + role).splitlines()
        atomic_json(path, state)
    state['status'] = 'READY'
    atomic_json(path, state)
    print('初始化完成：仅上游构造 %s 个库的数据，每库 %s 行；两端准备7个测试用户和1个角色。' % (len(n['databases']), lab['rows']))
    print('下游表结构和数据全部由现有 CDC 同步，请执行 wait 后再验证；未修改任何现有 CDC。')
    print('需要额外保护的实验只读账号：' + account(n['users']['keep'], '%'))
    print('实验清单：' + path)


def feeds(config, lab):
    print('只读检查通过，复用现有 CDC：' + ', '.join(existing_feeds(config, lab)))
    print('未创建、删除、暂停或修改任何 CDC 任务。')


def wait_replication(config, lab, direction, timeout):
    state = require_manifest(config, lab)
    options = load_options(config)
    api = Backend(config, options)
    side = 'source' if direction == 'forward' else 'target'
    boundary = api.tso(side)
    deadline = time.monotonic() + timeout
    ids = state['forward_feeds'] if direction == 'forward' else [options['reverse_prefix'] + f for f in state['forward_feeds']]
    while True:
        all_ready = True
        for feed_id in ids:
            item = api.feed(direction, feed_id)
            from .cutover_mode import progress, caught_up
            checkpoint, resolved = progress(item)
            print('%s state=%s checkpoint=%s resolved=%s boundary=%s' %
                  (feed_id, item.get('state'), checkpoint, resolved, boundary), flush=True)
            if item.get('state') != 'normal' or item.get('error'):
                raise LabError('任务未正常运行：' + feed_id)
            all_ready = all_ready and caught_up(item, boundary)
            sink_side = 'target' if direction == 'forward' else 'source'
            cluster_id = (config.get('syncpoint_cluster_id') or 'default') if direction == 'forward' else options['reverse_cluster_id']
            point = api.rows(sink_side,
                'SELECT primary_ts, secondary_ts FROM tidb_cdc.syncpoint_v1 WHERE changefeed=%s '
                'AND ticdc_cluster_id=%s ORDER BY primary_ts DESC LIMIT 1' % (literal(feed_id), literal(cluster_id)))
            fresh = bool(point) and int(point[0][0]) >= boundary and int(point[0][1]) > 0
            all_ready = all_ready and fresh
            print('  本次边界后的 Syncpoint：' + ('已到达' if fresh else '等待中'), flush=True)
        if all_ready:
            return
        if time.monotonic() >= deadline:
            raise LabError('实验追平等待超时')
        time.sleep(min(5, max(0, deadline - time.monotonic())))


def load(config, lab, args):
    require_manifest(config, lab)
    if not 1 <= args.workers <= 64 or args.duration <= 0 or not 0 < args.rate <= 100:
        raise LabError('workers 1~64，duration >0，每 worker rate 为 0~100 事务/秒')
    run_id = uuid.uuid4().hex
    stop = threading.Event()
    guard = threading.Lock()
    stats = {'run_id': run_id, 'side': args.side, 'attempted': 0, 'acknowledged_commits': 0,
             'errors_commit_outcome_unknown': 0, 'errors': {}, 'profiles': {}}
    deadline = time.monotonic() + args.duration
    profiles = ['rw1', 'rw2', 'role', 'scoped'] if args.profile == 'all' else [args.profile]
    def worker(index):
        sequence = 0
        profile = profiles[index % len(profiles)]
        conn = connection(config, lab, args.side, profile)
        while not stop.is_set() and time.monotonic() < deadline:
            sequence += 1
            db = lab['names']['databases'][0 if profile == 'scoped' else sequence % len(lab['names']['databases'])]
            reason = None
            try:
                run_sql(config, conn, transaction_sql(db, run_id, index, sequence, args.side), timeout=10)
            except LabError as exc:
                reason = str(exc)
            with guard:
                stats['attempted'] += 1
                if reason:
                    stats['errors_commit_outcome_unknown'] += 1
                    stats['errors'][reason] = stats['errors'].get(reason, 0) + 1
                else:
                    stats['acknowledged_commits'] += 1
                stats['profiles'][profile] = stats['profiles'].get(profile, 0) + 1
            stop.wait(1.0 / args.rate)
    threads = [threading.Thread(target=worker, args=(i,)) for i in range(args.workers)]
    def stop_handler(signum, frame):
        stop.set()
    original = signal.signal(signal.SIGINT, stop_handler)
    original_term = signal.signal(signal.SIGTERM, stop_handler)
    started = time.monotonic()
    try:
        for thread in threads:
            thread.start()
        while any(t.is_alive() for t in threads):
            for thread in threads:
                thread.join(.1)
            if time.monotonic() - started > 5:
                with guard:
                    print(json.dumps(stats, ensure_ascii=False), flush=True)
                started = time.monotonic()
    finally:
        stop.set()
        for thread in threads:
            if thread.ident is not None:
                thread.join()
        signal.signal(signal.SIGINT, original)
        signal.signal(signal.SIGTERM, original_term)
        path = os.path.join(lab['directory'], lab['prefix'] + '_load_' + run_id + '.json')
        atomic_json(path, stats)
    print('负载完成：' + path)
    # Errors during cutover are expected; the report, not exit zero, carries business outcome.


def hold(config, lab, args):
    require_manifest(config, lab)
    db = ident(lab['names']['databases'][0])
    conn = connection(config, lab, args.side, args.profile)
    if args.profile == 'keep':
        sql = 'SELECT SLEEP(%s);' % args.seconds
    else:
        sql = ('START TRANSACTION; UPDATE %s.accounts SET balance=balance+777 WHERE id=%s; '
               'SELECT SLEEP(%s); ROLLBACK;') % (db, lab['rows'], args.seconds)
    print('保持 %s 会话 %s 秒；hold 事务最后主动回滚，KILL 时也不应提交 +777。' % (args.profile, args.seconds), flush=True)
    run_sql(config, conn, sql, timeout=args.seconds + 15)


def probe(config, lab, expected):
    state = require_manifest(config, lab)
    ok = True
    for side in ('source', 'target'):
        writable = expected in (side, 'both')
        for profile in ('rw1', 'rw2', 'role', 'scoped', 'hold', 'reader', 'keep'):
            conn = connection(config, lab, side, profile)
            schema = ident(lab['names']['databases'][0])
            run_sql(config, conn, 'SELECT id FROM %s.accounts WHERE id=1' % schema)
            can_write = True
            try:
                run_sql(config, conn, 'START TRANSACTION; UPDATE %s.accounts SET balance=balance+1 WHERE id=1; ROLLBACK;' % schema)
            except LabError as exc:
                if str(exc) not in ('MYSQL_ERROR_1142', 'MYSQL_ERROR_1143', 'MYSQL_ERROR_1227'):
                    raise
                can_write = False
            expected_write = writable and profile not in ('reader', 'keep')
            passed = can_write == expected_write
            print('%s %s 查询=通过 写入=%s 预期=%s %s' %
                (side, profile, can_write, expected_write, '通过' if passed else '失败'))
            ok = ok and passed
            who = account(lab['names']['users'][profile], '%')
            if writable:
                actual = run_sql(config, config[side], 'SHOW GRANTS FOR ' + who).splitlines()
                equal = grant_signature(actual) == grant_signature(state['grants'][side][who])
                print('  原授权恢复：' + ('通过' if equal else '失败'))
                ok = ok and equal
                if profile == 'role':
                    active = run_sql(config, conn, 'SELECT CURRENT_ROLE()')
                    role_ok = lab['names']['role'] in active
                    print('  默认角色恢复：' + ('通过' if role_ok else '失败'))
                    ok = ok and role_ok
        # Limited user must still be unable to read schema B (no broadened SELECT grants).
        if len(lab['names']['databases']) < 2:
            continue
        try:
            run_sql(config, connection(config, lab, side, 'scoped'),
                    'SELECT id FROM %s.accounts LIMIT 1' % ident(lab['names']['databases'][1]))
            ok = False
            print(side + ' scoped 越权读取第二库：失败')
        except LabError as exc:
            if str(exc) not in ('MYSQL_ERROR_1142', 'MYSQL_ERROR_1143', 'MYSQL_ERROR_1044'):
                raise
            print(side + ' scoped 查询范围未扩大：通过')
    if not ok:
        raise LabError('账号权限验证失败')


def stream_digest(config, side, sql):
    conn = config[side]
    env = os.environ.copy()
    env['MYSQL_PWD'] = conn['password']
    process = subprocess.Popen(mysql_args(config, conn), stdin=subprocess.PIPE,
        stdout=subprocess.PIPE, stderr=subprocess.DEVNULL, env=env)
    digest = hashlib.sha256()
    count = 0
    # A fixed query only; synthetic rows stream directly into SHA256, never into row files.
    process.stdin.write((sql + ';\n').encode('utf-8'))
    process.stdin.close()
    def expired():
        if process.poll() is None:
            process.kill()
    timer = threading.Timer(300, expired)
    timer.daemon = True
    timer.start()
    try:
        for line in iter(process.stdout.readline, b''):
            digest.update(line)
            count += 1
        if process.wait() != 0:
            raise LabError('摘要查询失败或超时：' + side)
    finally:
        timer.cancel()
        process.stdout.close()
    return {'rows': count, 'sha256': digest.hexdigest()}


def compare(config, lab):
    require_manifest(config, lab)
    results = []
    equal = True
    for db in lab['names']['databases']:
        queries = {'accounts': 'SELECT id,balance,payload FROM %s.accounts ORDER BY id' % ident(db),
                   'events': 'SELECT event_id,origin,delta FROM %s.events ORDER BY event_id' % ident(db),
                   'churn': 'SELECT event_id FROM %s.churn ORDER BY event_id' % ident(db)}
        for table, query in sorted(queries.items()):
            pair = {side: stream_digest(config, side, query) for side in ('source', 'target')}
            passed = pair['source'] == pair['target']
            equal = equal and passed
            results.append({'table': db + '.' + table, 'equal': passed, 'digests': pair})
            print('%s.%s %s rows=%s/%s' % (db, table, '一致' if passed else '不一致',
                  pair['source']['rows'], pair['target']['rows']))
        for side in ('source', 'target'):
            # Every committed increment has one unique ledger row; held transaction must never commit.
            result = run_sql(config, config[side],
                'SELECT (SELECT SUM(balance-1000000) FROM {db}.accounts), '
                '(SELECT COUNT(*) FROM {db}.events), (SELECT COUNT(*) FROM {db}.churn), '
                '(SELECT COUNT(*) FROM {db}.events WHERE origin=\'target\'), '
                '(SELECT COUNT(*) FROM {db}.churn c LEFT JOIN {db}.events e ON c.event_id=e.event_id '
                'WHERE e.event_id IS NULL);'.format(db=ident(db)))
            delta, events, churn, target_events, orphan_churn = [int(x) for x in result.split('\t')]
            invariant = delta == events and orphan_churn == 0 and churn <= events
            equal = equal and invariant
            print('%s %s 账本校验=%s 余额增量=%s 事件=%s 目标写入事件=%s' %
                  (side, db, invariant, delta, events, target_events))
            results.append({'side': side, 'database': db, 'ledger_equal': invariant,
                            'delta': delta, 'events': events, 'churn': churn, 'target_events': target_events,
                            'orphan_churn': orphan_churn})
    path = os.path.join(lab['directory'], lab['prefix'] + '_compare_' + uuid.uuid4().hex[:8] + '.json')
    atomic_json(path, {'equal': equal, 'results': results})
    print('验证报告：' + path)
    if not equal:
        raise LabError('数据摘要或事务账本校验失败')


def main(argv=None):
    parser = argparse.ArgumentParser(description='第三模式隔离实验：造数、CDC、增量负载和权限验证')
    parser.add_argument('command', choices=('setup', 'feeds', 'load', 'hold', 'probe', 'wait', 'compare'))
    parser.add_argument('--config', required=True)
    parser.add_argument('--execute', action='store_true')
    parser.add_argument('--side', choices=('source', 'target'), default='source')
    parser.add_argument('--profile', choices=('all', 'rw1', 'rw2', 'role', 'scoped', 'hold', 'keep'), default='all')
    parser.add_argument('--workers', type=int, default=4)
    parser.add_argument('--duration', type=int, default=600, help='负载秒数')
    parser.add_argument('--rate', type=float, default=2, help='每 worker 事务/秒上限，含 mysql 启动开销')
    parser.add_argument('--seconds', type=int, default=300, help='长事务或保护会话保持时间')
    parser.add_argument('--expect', choices=('source', 'target', 'both', 'neither'), default='both')
    parser.add_argument('--direction', choices=('forward', 'reverse'), default='forward')
    parser.add_argument('--timeout', type=int, default=300)
    args = parser.parse_args(argv)
    try:
        config = load_config(args.config)
        lab = read_lab(config)
        os.makedirs(lab['directory'], mode=0o700, exist_ok=True)
        if args.command in ('setup', 'load', 'hold', 'probe') and not args.execute:
            print('该命令将创建实验对象或发起写操作；隔离环境执行时加 --execute。')
            print('实验对象：' + json.dumps(lab['names'], ensure_ascii=False))
            return 0
        if args.command == 'setup':
            with SingleInstanceLock(config['lock_file']):
                setup(config, lab)
        elif args.command == 'feeds':
            with SingleInstanceLock(config['lock_file']):
                feeds(config, lab)
        elif args.command == 'load':
            load(config, lab, args)
        elif args.command == 'hold':
            if args.profile not in ('hold', 'keep') or args.seconds < 1 or args.seconds > 86400:
                raise LabError('hold 仅支持 --profile hold/keep，seconds 为 1~86400')
            hold(config, lab, args)
        elif args.command == 'probe':
            probe(config, lab, args.expect)
        elif args.command == 'wait':
            if args.timeout < 1:
                raise LabError('timeout 必须大于 0')
            wait_replication(config, lab, args.direction, args.timeout)
        else:
            compare(config, lab)
        return 0
    except (Exception, KeyboardInterrupt) as exc:
        # Never print raw SQL, API bodies or database exception messages.
        print('实验命令失败：' + (str(exc) if isinstance(exc, (LabError, ValueError)) else type(exc).__name__), file=sys.stderr)
        return 2


if __name__ == '__main__':
    sys.exit(main())
