import os
import tempfile
import unittest
import io
import json
import urllib.error
from unittest import mock

from tidb_cutover import cutover_mode as cm
from tidb_cutover import traffic_workload as traffic
from tidb_cutover.small_mode import CommandError


class CutoverTests(unittest.TestCase):
    def test_new_cutover_uses_initial_target_tso_and_fences_source_after_release(self):
        engine, backend = self.make_engine(legacy=False)
        path = os.path.join(engine.run_dir, 'traffic_endpoint.json')
        engine.options['traffic_state_file'] = path
        traffic.write_endpoint_state(path, 'first')
        positions = {'source': iter([80, 100]), 'target': iter([900, 950, 1000, 1000, 1000, 1000])}
        original_feed = backend.feed

        def active():
            return traffic.read_endpoint_state(path)['active']

        def feed(direction, feed_id, **kwargs):
            detail = original_feed(direction, feed_id, **kwargs)
            if direction == 'reverse' and detail and active() != 'second':
                detail.update(checkpoint_ts=900, resolved_ts=900)
            return detail

        restrict = engine.restrict

        def restrict_after_release(side):
            self.assertEqual(side, 'source')
            self.assertEqual(active(), 'second')
            restrict(side)

        def wait_feeds(direction, boundary):
            if direction == 'reverse':
                self.assertEqual(active(), 'second')
                self.assertTrue(backend.readonly['source'])
            else:
                self.assertEqual(active(), 'paused')

        with mock.patch.object(backend, 'tso', side_effect=lambda side: next(positions[side])), \
             mock.patch.object(backend, 'feed', side_effect=feed), \
             mock.patch.object(engine, 'restrict', side_effect=restrict_after_release) as fence, \
             mock.patch.object(engine, 'wait_feeds', side_effect=wait_feeds) as catchup, \
             mock.patch.object(engine, 'observe'):
            engine.execute()
        fence.assert_called_once_with('source')
        self.assertFalse(backend.readonly['target'])
        self.assertEqual(engine.state['initial_source_ts'], '80')
        self.assertEqual(engine.state['initial_target_ts'], '900')
        self.assertEqual(engine.state['source_stop_ts'], '100')
        self.assertEqual(engine.state['reverse_start_ts'], engine.state['initial_target_ts'])
        self.assertEqual([body['start_ts'] for body in backend.created], [900, 900])
        self.assertTrue(all(body['sink_uri'].endswith('?safe-mode=true') for body in backend.created))
        self.assertEqual(catchup.call_args_list, [mock.call('forward', 100), mock.call('reverse', 950)])
        self.assertNotIn(cm.TARGET_FENCE_STEP, engine.state['steps'])
        self.assertLess(engine.state['steps'].index(cm.TARGET_RELEASE_STEP),
                        engine.state['steps'].index(cm.SOURCE_FENCE_STEP))

    def test_new_cutover_resumes_after_release_without_recreating_reverse_tasks(self):
        engine, backend = self.make_engine(legacy=False)
        with mock.patch.object(engine, 'fence_source_after_release', side_effect=KeyboardInterrupt), \
             self.assertRaises(KeyboardInterrupt):
            engine.execute()
        self.assertIn(cm.TARGET_RELEASE_STEP, engine.state['steps'])
        self.assertNotIn(cm.SOURCE_FENCE_STEP, engine.state['steps'])
        resumed = cm.Cutover(engine.config, engine.options, engine.run_dir, backend)
        resumed.execute(resume=True)
        self.assertEqual(resumed.state['status'], cm.COMPLETED_STATUS)
        self.assertEqual(len(backend.created), 2)
        self.assertTrue(backend.readonly['source'])
        self.assertFalse(backend.readonly['target'])

    def test_new_r2_completes_pending_source_fence_before_stopping_target(self):
        engine, backend = self.make_engine(legacy=False)
        with mock.patch.object(engine, 'fence_source_after_release', side_effect=KeyboardInterrupt), \
             self.assertRaises(KeyboardInterrupt):
            engine.execute()
        self.assertFalse(backend.readonly['source'])
        self.assertEqual(engine.recovery_advice()[0], 'R2')
        engine.rollback_r2()
        self.assertLess(engine.state['steps'].index(cm.SOURCE_FENCE_STEP),
                        engine.state['steps'].index('R2 记录目标端停写位点'))
        self.assertEqual(engine.state['status'], 'R2_MOCK_TGW_BUSINESS_UNCONFIRMED')
        self.assertFalse(backend.readonly['source'])

    def test_new_r1_keeps_source_paused_until_reverse_replay_covers_target(self):
        engine, backend = self.make_engine(legacy=False)
        path = os.path.join(engine.run_dir, 'traffic_endpoint.json')
        engine.options['traffic_state_file'] = path
        traffic.write_endpoint_state(path, 'first')
        with mock.patch.object(engine, 'verify_resume', side_effect=KeyboardInterrupt), \
             self.assertRaises(KeyboardInterrupt):
            engine.execute()
        original = backend.feed

        def lagging(direction, feed_id, **kwargs):
            detail = original(direction, feed_id, **kwargs)
            if direction == 'reverse' and detail:
                detail.update(checkpoint_ts=899, resolved_ts=899)
            return detail

        with mock.patch.object(backend, 'feed', side_effect=lagging), \
             self.assertRaisesRegex(cm.CutoverError, '核对反向回放追平.+超时'):
            engine.rollback_r1()
        self.assertEqual(traffic.read_endpoint_state(path)['active'], 'paused')
        self.assertEqual(backend.states['f1'], 'stopped')

    def test_feed_progress_uses_tidb_parse_tso_and_chinese_labels(self):
        values = (470841228916162568, 470841228942377040, 470841229139247119)
        engine, _ = self.make_engine()
        engine.state['links'] = [{'forward_id': 'test1-task', 'forward_progress': {
            'checkpoint_ts': values[0], 'resolved_ts': values[1], 'state': 'normal', 'has_error': False}}]
        engine.backend = cm.Backend(engine.config, engine.options)
        output = io.StringIO()
        dates = ['2026-12-01 17:19:08.490000', '2026-12-01 17:19:08.590000', '2026-12-01 17:19:09.341000']
        with mock.patch.object(engine.backend, 'rows', return_value=[dates]) as rows, mock.patch('sys.stdout', output):
            engine.report_feed_progress('forward', values[2])
        self.assertEqual(rows.call_args[0][0], 'source')
        self.assertIn('TIDB_PARSE_TSO(470841228942377040)', rows.call_args[0][1])
        self.assertIn('CDC 已同步时间  2026-12-01 17:19:08.490 UTC+08:00（TSO=470841228916162568）',
                      output.getvalue())
        self.assertIn('CDC 推进时间    2026-12-01 17:19:08.590 UTC+08:00（TSO=470841228942377040）',
                      output.getvalue())
        self.assertIn('要求覆盖时间    2026-12-01 17:19:09.341 UTC+08:00（TSO=470841229139247119）',
                      output.getvalue())
        self.assertEqual(cm.format_tso_time(values[1]), '2026-12-01 17:19:08.590 UTC+08:00')

    def test_tso_output_keeps_readable_time_and_raw_tso(self):
        value = 470841228942377040
        self.assertEqual(
            cm.format_tso_point(value, {value: '2026-12-01 17:19:08.590000'}),
            '2026-12-01 17:19:08.590000 UTC+08:00（TSO=470841228942377040）')

    def test_offline_report_distinguishes_same_millisecond_tsos_without_duplicates(self):
        state = {'events': [], 'links': [{'forward_id': 'f1', 'reverse_id': 'r1',
                 'reverse_progress': {'checkpoint_ts': '470841228942377040',
                                      'resolved_ts': '470841228942377041'}}]}
        report = cm.format_cutover_report(state, '.')
        self.assertIn('CDC 已同步时间  2026-12-01 17:19:08.590 UTC+08:00（TSO=470841228942377040）', report)
        self.assertIn('CDC 推进时间    2026-12-01 17:19:08.590 UTC+08:00（TSO=470841228942377041）', report)
        self.assertEqual(report.count('（TSO='), 2)
        self.assertEqual(cm.format_tso_point(10**30), '无法解析（TSO=%d）' % 10**30)

    def test_probe_stays_paused_during_cleanup_and_switches_after_permissions_are_restored(self):
        engine, _ = self.make_engine()
        state_path = os.path.join(engine.run_dir, 'traffic_endpoint.json')
        engine.options['traffic_state_file'] = state_path
        traffic.write_endpoint_state(state_path, 'first')
        restore = engine.restore
        kill_sessions = engine.kill_sessions

        def read_active():
            return traffic.read_endpoint_state(state_path)['active']

        def restore_while_paused(side):
            self.assertEqual(read_active(), 'paused')
            restore(side)

        def kill_while_paused(side):
            self.assertEqual(read_active(), 'paused')
            kill_sessions(side)

        with mock.patch.object(engine, 'kill_sessions', side_effect=kill_while_paused), \
             mock.patch.object(engine, 'restore', side_effect=restore_while_paused):
            engine.execute()
            self.assertEqual(read_active(), 'second')
            engine.rollback_r2()
            self.assertEqual(read_active(), 'first')

    def test_probe_state_is_checked_before_any_cutover_work(self):
        engine, backend = self.make_engine()
        state_path = os.path.join(engine.run_dir, 'traffic_endpoint.json')
        engine.options['traffic_state_file'] = state_path
        with self.assertRaisesRegex(cm.CutoverError, '状态文件不存在'):
            cm.Cutover.preflight(engine)
        traffic.write_endpoint_state(state_path, 'second')
        with self.assertRaisesRegex(cm.CutoverError, '期望 first'):
            cm.Cutover.preflight(engine)
        self.assertEqual(backend.actions, [])
        self.assertEqual(traffic.read_endpoint_state(state_path)['active'], 'second')

    def test_confirmation_typo_reprompts_without_failing_step(self):
        engine, _ = self.make_engine()
        engine.options['execution_mode'] = 'interactive'
        action = mock.Mock()
        with mock.patch('sys.stdin.isatty', return_value=True), \
             mock.patch('builtins.input', side_effect=['\x1b[3~yes', 'yes']), \
             mock.patch('sys.stdout', io.StringIO()):
            engine.step(cm.TARGET_RELEASE_STEP, action)
        action.assert_called_once_with()
        self.assertIn(cm.TARGET_RELEASE_STEP, engine.state['steps'])
        self.assertNotIn('step_not_confirmed', [event['action'] for event in engine.state['events']])

    def test_cutover_report_renders_legacy_abort_and_completed_rollback_offline(self):
        from tidb_cutover.small_mode import main
        engine, _ = self.make_engine()
        engine.event('step_completed', step=cm.REVERSE_READY_STEP, duration_seconds=67.24)
        engine.event('failed', reason='用户取消，现场已保留')
        engine.state['recovery_path'] = 'R1'
        engine.state['status'] = 'R1_MOCK_TGW_BUSINESS_UNCONFIRMED'
        engine.event('step_completed', step='R1 源端连接及同步检查', duration_seconds=60.16)
        engine.event('rollback_r1_completed')
        output = io.StringIO()
        with mock.patch('sys.stdout', output), \
             mock.patch('tidb_cutover.small_mode.load_config', side_effect=AssertionError('report should be offline')):
            self.assertEqual(main(['cutover-report', '--run-dir', engine.run_dir]), 0)
        report = output.getvalue()
        self.assertIn('最近中止步骤：目标端放流（根据前一步推断）', report)
        self.assertIn('中止前完成步骤：创建并验证全部反向链路', report)
        self.assertIn('R1 数据库和 CDC 步骤完成', report)
        self.assertIn('[完成] R1 源端连接及同步检查', report)

    def test_resume_reuses_reverse_start_and_does_not_repeat_an_applied_create(self):
        engine, backend = self.make_engine()
        api = backend.api

        def interrupted(direction, path, method='GET', body=None, **kwargs):
            result = api(direction, path, method, body, **kwargs)
            if path == 'changefeeds' and method == 'POST':
                raise KeyboardInterrupt()
            return result

        with mock.patch.object(backend, 'api', side_effect=interrupted), self.assertRaises(KeyboardInterrupt):
            engine.execute()
        self.assertEqual([body['changefeed_id'] for body in backend.created], ['reverse-r1'])
        resumed = cm.Cutover(engine.config, engine.options, engine.run_dir, backend)
        output = io.StringIO()
        with mock.patch('sys.stdout', output):
            resumed.execute(resume=True)
        self.assertEqual(output.getvalue().count('[续跑]'), 1)
        self.assertIn('[续跑] 已完成 8 步', output.getvalue())
        self.assertIn('09  创建并验证全部反向链路', output.getvalue())
        self.assertEqual(resumed.state['status'], cm.COMPLETED_STATUS)
        self.assertEqual([body['changefeed_id'] for body in backend.created], ['reverse-r1', 'reverse-r2'])
        self.assertEqual({body['start_ts'] for body in backend.created}, {900})
        self.assertEqual(backend.actions.count('pause f1'), 1)

    def test_resume_refuses_to_replay_interrupted_target_release(self):
        engine, backend = self.make_engine()
        with mock.patch.object(engine, 'restore', side_effect=KeyboardInterrupt), self.assertRaises(KeyboardInterrupt):
            engine.execute()
        self.assertTrue(engine.state['target_may_have_writes'])
        previous = list(backend.actions)
        resumed = cm.Cutover(engine.config, engine.options, engine.run_dir, backend)
        with self.assertRaisesRegex(cm.CutoverError, '放流中断'):
            resumed.execute(resume=True)
        self.assertEqual(backend.actions, previous)

    def test_resume_refuses_to_submit_again_when_create_result_is_unknown(self):
        engine, backend = self.make_engine()
        api = backend.api

        def interrupted(direction, path, method='GET', body=None, **kwargs):
            if path == 'changefeeds' and method == 'POST':
                raise KeyboardInterrupt()
            return api(direction, path, method, body, **kwargs)

        with mock.patch.object(backend, 'api', side_effect=interrupted), self.assertRaises(KeyboardInterrupt):
            engine.execute()
        resumed = cm.Cutover(engine.config, engine.options, engine.run_dir, backend)
        with self.assertRaisesRegex(cm.CutoverError, '不重复提交'):
            resumed.execute(resume=True)
        self.assertFalse(backend.created)
        self.assertFalse(resumed.state['target_may_have_writes'])

    def test_auto_increment_plan_blocks_release_until_target_allocator_catches_up(self):
        engine, backend = self.make_engine()
        read = backend.rows
        next_ids = {'source': '30001', 'target': '10001'}

        def rows(side, sql, **kwargs):
            if 'information_schema.COLUMNS' in sql:
                return [['a', 't', 'id', 'bigint(20)']]
            if sql == 'SHOW TABLE `a`.`t` NEXT_ROW_ID':
                self.assertIn([backend.states['f1'], backend.states['f2']],
                              [['normal', 'normal'], ['stopped', 'stopped']])
                self.assertEqual(backend.readonly['target'], False)
                return [['a', 't', '_tidb_rowid', '99999'], ['a', 't', 'id', next_ids[side]]]
            return read(side, sql, **kwargs)

        with mock.patch.object(backend, 'rows', side_effect=rows):
            with self.assertRaisesRegex(cm.CutoverError, '自增分配位点落后'):
                engine.execute()
            with open(os.path.join(engine.run_dir, 'auto_increment_plan.json'), encoding='utf-8') as handle:
                plan = json.load(handle)
            self.assertEqual(plan['tables'][0]['suggested_sql'], 'ALTER TABLE `a`.`t` AUTO_INCREMENT = 30001;')
            self.assertFalse(engine.state['target_may_have_writes'])
            self.assertFalse(backend.created)
            self.assertFalse(any(sql.startswith('ALTER TABLE') for sql in backend.actions))
            next_ids['target'] = '30001'
            cm.Cutover(engine.config, engine.options, engine.run_dir, backend).execute(resume=True)
        self.assertIn('restore-target', backend.actions)

    def test_r2_retries_after_delete_committed_without_repeating_delete(self):
        engine, backend = self.make_engine()
        engine.execute()
        api = backend.api

        def interrupted(direction, path, method='GET', body=None, **kwargs):
            result = api(direction, path, method, body, **kwargs)
            if method == 'DELETE':
                raise KeyboardInterrupt()
            return result

        with mock.patch.object(backend, 'api', side_effect=interrupted), self.assertRaises(KeyboardInterrupt):
            engine.rollback_r2()
        self.assertNotIn('reverse-r1', backend.states)
        self.assertNotIn('restore-source', backend.actions)
        resumed = cm.Cutover(engine.config, engine.options, engine.run_dir, backend)
        resumed.rollback_r2()
        self.assertEqual(backend.actions.count('remove reverse-r1'), 1)
        self.assertIn('restore-source', backend.actions)

    def test_immediate_kill_includes_protected_sleep_connections_and_reports_each_instance(self):
        engine, backend = self.make_engine()
        engine.preflight()
        active = {'instance': 'tidb:4000', 'id': '14', 'user': 'app', 'host': 'client:123',
                  'command': 'Query', 'seconds': '3', 'txn': '456'}
        idle = dict(active, id='15', instance='tidb-other:4001', command='Sleep', seconds='20', txn=None)
        protected = dict(idle, id='16', user='control')
        sessions = [active, idle, protected]
        backend.kill_sessions_concurrent = cm.Backend(engine.config, engine.options).kill_sessions_concurrent
        output = io.StringIO()

        def kill(config, connection, sql):
            self.assertIn('ID="14"', output.getvalue())
            self.assertIn('ID="15"', output.getvalue())
            self.assertIn('ID="16"', output.getvalue())
            self.assertIn('来源="client:123"', output.getvalue())
            self.assertIn('待清理连接=3（活跃=1，Sleep=2），待清理事务=2',
                          output.getvalue())

        with mock.patch('sys.stdout', output), \
             mock.patch.object(backend, 'sessions', return_value=sessions), \
             mock.patch.object(backend, 'transactions', return_value=[['app', '14'], ['control', '16']]), \
             mock.patch('tidb_cutover.cutover_mode._run_mysql', side_effect=kill) as execute:
            engine.kill_sessions('source', verify=False)
        self.assertEqual({(args[1]['host'], args[1]['port'], args[2]) for args, _ in execute.call_args_list}, {
            ('tidb', 4000, 'KILL TIDB CONNECTION 14'),
            ('tidb-other', 4001, 'KILL TIDB CONNECTION 15'),
            ('tidb-other', 4001, 'KILL TIDB CONNECTION 16'),
        })
        self.assertIn('终止 3', output.getvalue())
        report_facts = list(cm.report_step_facts(engine.state['events']))
        for instance, killed in (('tidb:4000', 1), ('tidb-other:4001', 2)):
            text = '节点=%s，待清理=%d，终止=%d，执行前退出=0，用时 ' % (instance, killed, killed)
            self.assertIn(text, output.getvalue())
            self.assertTrue(any(text in fact for fact in report_facts))

    def test_preflight_reports_sleep_connections_with_no_active_transactions(self):
        engine, backend = self.make_engine()
        idle = {'command': 'Sleep'}
        output = io.StringIO()
        with mock.patch('sys.stdout', output), \
             mock.patch.object(backend, 'sessions', side_effect=[[idle] * 50, []]), \
             mock.patch.object(backend, 'rows', return_value=[]):
            engine.sample_active_transactions('source')
            engine.sample_active_transactions('target')
        self.assertIn('源端连接总数=50，活跃连接=0，空闲连接（Sleep）=50，活跃事务样本=0', output.getvalue())
        self.assertIn('目标端连接总数=0，活跃连接=0，空闲连接（Sleep）=0，活跃事务样本=0', output.getvalue())
        self.assertIn('源端连接统计：连接 50，活跃 0，空闲（Sleep）50',
                      list(cm.report_step_facts(engine.state['events'])))

    def test_session_cleanup_outputs_connection_counts_and_top_transactions(self):
        engine, backend = self.make_engine()
        engine.preflight()
        sessions = [
            {'instance': 'tidb:4000', 'id': '14', 'user': 'app', 'host': 'client:123',
             'command': 'Query', 'seconds': '3', 'txn': '456'},
            {'instance': 'tidb:4000', 'id': '15', 'user': 'app', 'host': 'client:124',
             'command': 'Sleep', 'seconds': '20', 'txn': None},
        ]
        transactions = [{'instance': 'tidb:4000', 'session_id': '14', 'user': 'app',
                         'database': 'demo', 'state': 'RUNNING', 'age_seconds': '90',
                         'buffer_keys': '2', 'buffer_bytes': '4096'}]
        output = io.StringIO()
        with mock.patch.object(backend, 'sessions', side_effect=[sessions, []]), \
             mock.patch.object(backend, 'transaction_details', return_value=transactions), \
             mock.patch('sys.stdout', output):
            engine.kill_sessions('source')
        self.assertIn('源端当前连接数=2，活跃连接数=1，Sleep连接数=1', output.getvalue())
        self.assertIn('源端 TOP 5', output.getvalue())
        self.assertIn('时长=90秒', output.getvalue())

    def test_session_cleanup_stops_after_four_kill_rounds(self):
        engine, backend = self.make_engine()
        engine.preflight()
        session = {'instance': 'tidb:4000', 'id': '14', 'user': 'app', 'host': 'client:123',
                   'command': 'Query', 'seconds': '3', 'txn': '456'}
        persistent = [session]
        with mock.patch.object(backend, 'sessions', return_value=persistent), \
             mock.patch('tidb_cutover.cutover_mode.time.sleep') as sleep, \
             mock.patch('builtins.print'):
            with self.assertRaisesRegex(cm.CutoverError, '超过 4 轮'):
                engine.kill_sessions('source')
        self.assertEqual(sleep.call_count, 3)
        self.assertEqual(engine.state['events'][-1]['action'], 'session_kill_exhausted')

    def test_connection_cleanup_verifies_immediately_after_kill(self):
        engine, backend = self.make_engine()
        idle = {'instance': 'tidb:4000', 'user': 'control', 'host': 'client:123',
                'command': 'Sleep', 'seconds': '25', 'txn': ''}
        sessions = [dict(idle, id=str(number)) for number in range(1, 51)]
        with mock.patch.object(backend, 'sessions', side_effect=[sessions, sessions, []]), \
             mock.patch.object(backend, 'sql') as kill, \
             mock.patch('tidb_cutover.cutover_mode.time.sleep') as sleep:
            engine.kill_sessions('source')
        self.assertEqual(kill.call_count, 50)
        sleep.assert_not_called()
        recheck = next(event for event in engine.state['events'] if event['action'] == 'session_cleanup_recheck')
        self.assertEqual((recheck['connections'], recheck['transactions']), (0, 0))

    def test_kill_estimate_uses_slowest_node_and_pre_drain_gate_combines_both_sides(self):
        balanced = cm.estimate_session_kill({'node-a': [None] * 25, 'node-b': [None] * 25})
        self.assertEqual((balanced['serial_seconds'], balanced['estimated_seconds'], balanced['speedup']),
                         (2.5, 1.25, 2.0))
        self.assertEqual(balanced['rate'], 40.0)
        skewed = cm.estimate_session_kill({'node-a': [None] * 40, 'node-b': [None] * 10})
        self.assertEqual(skewed['efficiency'], 0.625)
        engine, backend = self.make_engine()
        source = [{'instance': 'source:4000'}] * 300
        target = [{'instance': 'target:4000'}] * 101
        with mock.patch.object(backend, 'sessions', side_effect=[source, target]), \
             mock.patch.object(engine, 'tgw') as tgw, \
             self.assertRaisesRegex(cm.CutoverError, '20.05 秒，超过 20 秒上限'):
            engine.execute()
        tgw.assert_not_called()
        self.assertEqual(backend.actions, [])
        estimate = next(event for event in engine.state['events'] if event['action'] == 'session_kill_estimate')
        self.assertTrue(estimate['over_limit'])
        self.assertEqual(estimate['phase'], 'before_drain')

    def test_cutover_window_includes_pause_and_reports_over_target(self):
        engine, _ = self.make_engine()
        engine.state['events'] = [
            {'at': '2026-11-30 16:48:53.380000', 'action': 'source_drain_started'},
            {'at': '2026-11-30 16:50:06.770000', 'action': 'step_completed', 'step': cm.TARGET_RELEASE_STEP},
        ]
        engine.record_cutover_window()
        engine.record_cutover_window()
        windows = [event for event in engine.state['events'] if event['action'] == 'cutover_window']
        self.assertEqual(len(windows), 1)
        self.assertEqual(windows[0]['duration_seconds'], 73.39)
        self.assertTrue(windows[0]['over_target'])
        self.assertIn('停写窗口：摘流至放流 73.39 秒', cm.format_cutover_report(engine.state, engine.run_dir))

    def test_session_cleanup_only_previews_connections_and_records_the_full_round(self):
        engine, backend = self.make_engine()
        engine.preflight()
        sessions = [{'instance': 'tidb:4000', 'id': str(100 + number), 'user': 'app',
                     'host': 'client:123', 'command': 'Sleep', 'seconds': '3', 'txn': '0'}
                    for number in range(12)]
        output = io.StringIO()
        with mock.patch.object(backend, 'sessions', return_value=sessions), \
             mock.patch.object(backend, 'sql') as kill, mock.patch('sys.stdout', output):
            engine.kill_sessions('source', verify=False)
        self.assertEqual(kill.call_count, 12)
        self.assertEqual(output.getvalue().count('ID='), 5)
        self.assertIn('其余 7 条见本轮完整清单', output.getvalue())
        round_event = next(event for event in engine.state['events'] if event['action'] == 'session_cleanup_round')
        self.assertEqual(round_event['sessions'], sessions)
        self.assertIn('less -S ', output.getvalue())
        with open(round_event['sessions_file'], encoding='utf-8') as handle:
            rows = handle.read().splitlines()
        self.assertEqual(rows[0], 'instance\tid\tuser\thost\tcommand\tseconds\ttxn')
        self.assertEqual([row.split('\t')[1] for row in rows[1:]], [session['id'] for session in sessions])

    def test_permission_restriction_records_sql_and_counts_verified_grants(self):
        engine, backend = self.make_engine()
        engine.preflight()
        who = "'app'@'%'"
        info = engine.state['accounts']['source'][who]
        read_grants = info['plan']['read_grants']
        original = read_grants + ['GRANT INSERT, UPDATE, DELETE ON `demo`.`traffic_probe` TO ' + who]
        info['grants'] = original

        def review_sql(side, statement):
            files = next(event for event in engine.state['events'] if event['action'] == 'permission_restrict_files')
            with open(files['restrict_sql'], encoding='utf-8') as handle:
                self.assertIn(statement + ';', handle.read())
            self.assertIn([side, who], engine.state['modified_accounts'])

        with mock.patch.object(backend, 'grants', side_effect=[original, read_grants]), \
             mock.patch.object(backend, 'sql', side_effect=review_sql):
            engine.restrict('source')
        files = next(event for event in engine.state['events'] if event['action'] == 'permission_restrict_files')
        with open(files['original_grants_sql'], encoding='utf-8') as handle:
            self.assertIn('SET DEFAULT ROLE NONE TO ' + who, handle.read())
        with open(files['restrict_sql'], encoding='utf-8') as handle:
            self.assertIn('-- VERIFIED', handle.read())
        summary = engine.state['events'][-1]
        self.assertEqual(summary['action'], 'permission_restrict_summary')
        self.assertEqual((summary['accounts'], summary['removed_grants'], summary['revoke_statements']), (1, 3, 3))

    def test_failed_permission_restriction_keeps_original_grants_and_unverified_sql(self):
        engine, backend = self.make_engine()
        engine.preflight()
        who = "'app'@'%'"
        with mock.patch.object(backend, 'sql', side_effect=CommandError('mysql query failed: ERROR 1142')), \
             self.assertRaises(CommandError):
            engine.restrict('source')
        files = next(event for event in engine.state['events'] if event['action'] == 'permission_restrict_files')
        with open(files['original_grants_sql'], encoding='utf-8') as handle:
            self.assertIn('GRANT ALL PRIVILEGES ON `demo`.* TO ' + who, handle.read())
        with open(files['restrict_sql'], encoding='utf-8') as handle:
            recorded = handle.read()
        self.assertIn('REVOKE ALL PRIVILEGES, GRANT OPTION FROM ' + who, recorded)
        self.assertNotIn('\n-- VERIFIED\n', recorded)
        self.assertIn(['source', who], engine.state['modified_accounts'])

    def test_observe_displays_summary_without_skipping_samples(self):
        engine, backend = self.make_engine()
        engine.preflight()
        engine.options['observe_timeout'] = 60
        engine.options['poll_interval'] = 5
        output = io.StringIO()
        feed = {'state': 'normal', 'checkpoint_ts': 100, 'resolved_ts': 100}
        clock = [0.0]

        def advance_clock(seconds):
            clock[0] += seconds

        with mock.patch.object(backend, 'feed', return_value=feed), mock.patch('sys.stdout', output), \
             mock.patch('tidb_cutover.cutover_mode.time.monotonic', side_effect=lambda: clock[0]), \
             mock.patch('tidb_cutover.cutover_mode.time.sleep', side_effect=advance_clock):
            engine.observe()
        self.assertEqual(output.getvalue().count('[观察]'), 5)
        self.assertIn('[观察] 60/60 秒', output.getvalue())
        self.assertEqual(output.getvalue().count('[业务验收]'), 1)
        self.assertEqual(sum(event['action'] == 'business_observation' for event in engine.state['events']), 13)

    def test_step_reports_start_completion_and_execution_duration(self):
        engine, backend = self.make_engine()
        output = io.StringIO()
        with mock.patch.object(engine, 'confirm'), mock.patch('sys.stdout', output), \
             mock.patch('tidb_cutover.cutover_mode.shutil.get_terminal_size', return_value=os.terminal_size((72, 24))), \
             mock.patch('tidb_cutover.cutover_mode.time.monotonic', side_effect=[10.0, 12.5]):
            engine.step('测试步骤', lambda: None)
        self.assertRegex(output.getvalue(), r'^\n─+ 01  测试步骤 ─+\n  \[开始\]')
        self.assertIn('[完成] 测试步骤', output.getvalue())
        self.assertIn('2.50 秒', output.getvalue())
        self.assertEqual(engine.state['events'][-1]['duration_seconds'], 2.5)

    def test_step_reports_failure_duration_without_exposing_raw_sql(self):
        engine, backend = self.make_engine()
        output = io.StringIO()
        def fail():
            raise CommandError('mysql query failed: ERROR 1142 (42000): sensitive-sql-text')
        with mock.patch('sys.stdout', output), \
             mock.patch('tidb_cutover.cutover_mode.time.monotonic', side_effect=[10.0, 13.0]):
            with self.assertRaises(CommandError):
                engine.step('测试失败', fail)
        self.assertIn('[失败] 测试失败', output.getvalue())
        self.assertIn('3.00 秒', output.getvalue())
        self.assertIn('MYSQL_ERROR_1142', output.getvalue())
        self.assertNotIn('sensitive-sql-text', output.getvalue())
        self.assertEqual(engine.state['events'][-1]['action'], 'step_failed')
        self.assertEqual(engine.state['events'][-1]['duration_seconds'], 3.0)
        self.assertNotIn('测试失败', engine.state['steps'])

    def test_reverse_catchup_uses_cdc_api_without_syncpoint_table_polling(self):
        engine, backend = self.make_engine()
        engine.preflight()
        del engine.options['syncpoint_poll_interval']
        engine.options['poll_interval'] = 5
        with mock.patch.object(backend, 'rows') as query, mock.patch('builtins.print'):
            engine.create_reverse()
        query.assert_not_called()
        self.assertTrue(all('reverse_syncpoint' not in link for link in engine.state['links']))
        self.assertTrue(any(event['action'] == 'reverse_syncpoint_skipped'
                            for event in engine.state['events']))

    def test_backend_rows_honors_explicit_query_timeout(self):
        connection = {'host': 'source'}
        backend = cm.Backend({'source': connection}, {})
        with mock.patch('tidb_cutover.cutover_mode._run_mysql', return_value='1\t2\n') as query:
            self.assertEqual(backend.rows('source', 'SELECT 1,2', timeout=0.5), [['1', '2']])
        self.assertEqual(query.call_args.kwargs['timeout'], 0.5)

    def test_backend_sessions_queries_each_tidb_server_processlist(self):
        config = {'source': {'host': 'source', 'port': 4000, 'user': 'control', 'password': 'example'}}
        backend = cm.Backend(config, {})
        with mock.patch('tidb_cutover.cutover_mode._query_rows', return_value=[['192.0.2.1:4000'], ['192.0.2.2:4000']]), \
             mock.patch('tidb_cutover.cutover_mode._run_mysql', return_value='1\tapp\thost\tQuery\t1\t\\N\n') as query:
            sessions = backend.sessions('source')
        self.assertEqual(len(sessions), 2)
        self.assertEqual({item['instance'] for item in sessions}, {'192.0.2.1:4000', '192.0.2.2:4000'})
        self.assertTrue(all('information_schema.PROCESSLIST' in call.args[2] for call in query.call_args_list))
        self.assertTrue(all('CLUSTER_PROCESSLIST' not in call.args[2] for call in query.call_args_list))

    def test_syncpoint_table_delay_does_not_block_reverse_cdc_readiness(self):
        engine, backend = self.make_engine()
        engine.preflight()
        with mock.patch.object(backend, 'rows', side_effect=CommandError(
                "mysql query failed: ERROR 1146 (42S02): Table 'tidb_cdc.syncpoint_v1' doesn't exist")), \
             mock.patch('builtins.print'):
            engine.create_reverse()
        self.assertFalse(engine.state['target_may_have_writes'])

    def test_optional_syncpoint_poll_setting_keeps_legacy_identity_compatible(self):
        directory = tempfile.TemporaryDirectory(dir=os.path.dirname(__file__))
        self.addCleanup(directory.cleanup)
        path = os.path.join(directory.name, 'config.ini')
        for value in (None, '0.5s', '0s'):
            with open(path, 'w', encoding='utf-8') as handle:
                handle.write('[cutover]\nforward_api_url=http://source:8300\n'
                             'reverse_api_url=http://target:8300\n')
                if value is not None:
                    handle.write('syncpoint_poll_interval=' + value + '\n')
            if value == '0s':
                with self.assertRaises(cm.ConfigError):
                    cm.load_options({'config_path': path})
                continue
            options = cm.load_options({'config_path': path})
            if value is None:
                self.assertNotIn('syncpoint_poll_interval', options)
                self.assertEqual(options.get('syncpoint_poll_interval', 1.0), 1.0)
            else:
                self.assertEqual(options['syncpoint_poll_interval'], 0.5)

    def test_scope_quoting_does_not_change_grant_identity(self):
        self.assertEqual(cm.grant_signature(["GRANT SELECT ON lab_demo_a.* TO 'u'@'%'"]),
                         cm.grant_signature(["GRANT SELECT ON `lab_demo_a`.* TO 'u'@'%'"]))

    def test_restore_removes_temporary_database_select_before_regranting_role(self):
        engine, backend = self.make_engine()
        who = "'lab_demo_role'@'%'"
        role = "'lab_demo_writer_role'@'%'"
        usage = 'GRANT USAGE ON *.* TO ' + who
        original = [usage, 'GRANT %s TO %s' % (role, who)]
        current = original + ['GRANT SELECT ON lab_demo_a.* TO ' + who,
                              'GRANT SELECT ON lab_demo_b.* TO ' + who]
        engine.state['accounts']['source'] = {
            who: {'grants': original, 'default_roles': [role]},
            role: {'grants': ['GRANT SELECT,INSERT ON lab_demo_a.* TO ' + role]}}
        engine.state['modified_accounts'] = [['source', who]]
        def execute(side, sql):
            if sql == 'REVOKE %s FROM %s' % (role, who):
                current[:] = [s for s in current if s != 'GRANT %s TO %s' % (role, who)]
            elif sql.startswith('REVOKE SELECT ON '):
                grant = 'GRANT ' + sql[len('REVOKE '):].replace(' FROM ', ' TO ')
                current[:] = [s for s in current if s != grant]
            elif sql.startswith('GRANT ') and sql not in current:
                current.append(sql)
            # Emulate old TiDB: blanket global revoke leaves database SELECT grants.
        with mock.patch.object(backend, 'grants', side_effect=lambda s,w: list(current)), \
             mock.patch.object(backend, 'sql', side_effect=execute), \
             mock.patch.object(engine, 'event'), \
             mock.patch.object(backend, 'rows', return_value=[['lab_demo_writer_role', '%']]):
            engine.restore('source')
        self.assertEqual(cm.grant_signature(current), cm.grant_signature(original))

    def test_reverse_missing_changefeed_http400_is_absent_only_for_optional_get(self):
        backend = cm.Backend({}, {'reverse_api_url': 'http://cdc:8300', 'namespace': 'default', 'api_timeout': 10})
        def missing(*args, **kwargs):
            raise urllib.error.HTTPError('http://cdc', 400, 'Bad Request', {},
                io.BytesIO(b'{"error_code":"CDC:ErrChangeFeedNotExists","error_msg":"changefeed not exists"}'))
        with mock.patch('tidb_cutover.cutover_mode.urllib.request.urlopen', side_effect=missing):
            self.assertIsNone(backend.feed('reverse', 'reverse-test-task', missing_ok=True))
            with self.assertRaises(cm.CutoverError):
                backend.feed('reverse', 'reverse-test-task')
            with self.assertRaises(cm.CutoverError):
                backend.api('reverse', 'changefeeds', 'POST', {}, missing_ok=True)

    def test_other_http400_is_not_absence_and_diagnostic_does_not_leak_password(self):
        backend = cm.Backend({}, {'reverse_api_url': 'http://cdc:8300', 'namespace': 'default', 'api_timeout': 10})
        error = urllib.error.HTTPError('http://cdc', 400, 'Bad Request', {}, io.BytesIO(
            b'{"error_code":"CDC:ErrAPIInvalidParam","error_msg":"sink password=secret-value"}'))
        with mock.patch('tidb_cutover.cutover_mode.urllib.request.urlopen', side_effect=error):
            with self.assertRaises(cm.CutoverError) as caught:
                backend.feed('reverse', 'reverse-test-task', missing_ok=True)
        self.assertIn('CDC:ErrAPIInvalidParam', str(caught.exception))
        self.assertIn('changefeeds/reverse-test-task', str(caught.exception))
        self.assertNotIn('secret-value', str(caught.exception))

    def test_grants_keep_original_read_scope_and_remove_roles(self):
        grants = ["GRANT SELECT, INSERT, UPDATE ON `demo`.* TO 'app'@'%'",
                  "GRANT 'writer'@'%' TO 'app'@'%'"]
        plan = cm.permission_plan("'app'@'%'", grants, {
            "'writer'@'%'": ["GRANT SELECT, DELETE ON `private`.`orders` TO 'writer'@'%'"]})
        self.assertIn("GRANT SELECT ON `demo`.* TO 'app'@'%'", plan['read_grants'])
        self.assertIn("GRANT SELECT ON `private`.`orders` TO 'app'@'%'", plan['read_grants'])
        self.assertEqual(plan['roles'], ["'writer'@'%'"])
        self.assertNotIn('GRANT SELECT ON *.*', '\n'.join(plan['read_grants']))

    def test_unknown_grants_and_authentication_never_replayed(self):
        for grant in ["GRANT USAGE ON *.* TO 'app'@'%' IDENTIFIED BY PASSWORD 'hash'",
                      "unrecognised SQL"]:
            with self.assertRaises(cm.CutoverError):
                cm.permission_plan("'app'@'%'", [grant], {})

    def test_column_select_and_all_privileges(self):
        plan = cm.permission_plan("'app'@'%'", [
            "GRANT SELECT (`a`, `b`), UPDATE (`c`) ON `demo`.`t` TO 'app'@'%'",
            "GRANT ALL PRIVILEGES ON `other`.* TO 'app'@'%' WITH GRANT OPTION"], {})
        self.assertIn("GRANT SELECT (`a`, `b`) ON `demo`.`t` TO 'app'@'%'", plan['read_grants'])
        self.assertTrue(all('GRANT OPTION' not in g for g in plan['read_grants']))

    def test_grouped_grants_compare_by_privilege(self):
        self.assertEqual(cm.grant_signature(["GRANT SELECT, SHOW VIEW ON `demo`.* TO 'app'@'%'"]),
                         cm.grant_signature(["GRANT SELECT ON `demo`.* TO 'app'@'%'",
                                             "GRANT SHOW VIEW ON `demo`.* TO 'app'@'%'"]))

    def test_readonly_check_fails_if_one_forward_link_is_not_caught_up(self):
        engine, backend = self.make_engine()
        engine.preflight()
        original = backend.feed
        def delayed(direction, feed_id, **kwargs):
            result = original(direction, feed_id, **kwargs)
            if feed_id == 'f2':
                result['checkpoint_ts'] = 1
            return result
        backend.feed = delayed
        engine.options['catchup_timeout'] = .001
        with self.assertRaises(cm.CutoverError):
            engine.wait_feeds('forward', 100)
        self.assertNotIn('pause f1', backend.actions)

    def test_release_recheck_retries_transient_forward_position_read(self):
        engine, backend = self.make_engine()
        engine.preflight()
        engine.state['steps'] = [cm.FORWARD_STOP_STEP]
        engine.state['pause_attempted'] = ['f1']
        backend.states['f1'] = 'stopped'
        engine.options['forward_recheck_timeout'] = 1
        calls = []
        original = backend.feed

        def feed(direction, feed_id, **kwargs):
            detail = original(direction, feed_id, **kwargs)
            if direction == 'forward' and feed_id == 'f1':
                calls.append(1)
                if len(calls) == 1:
                    detail['checkpoint_ts'] = 1
            return detail

        with mock.patch.object(backend, 'feed', side_effect=feed), \
             mock.patch('tidb_cutover.cutover_mode.time.sleep'):
            engine.verify_forward_boundary(engine.state['links'][0], 100)
        self.assertEqual(len(calls), 2)
        checks = [event for event in engine.state['events']
                  if event['action'] == 'forward_boundary_check']
        self.assertEqual([event['covered'] for event in checks], [False, True])

    def test_r2_failure_does_not_restore_source_permissions(self):
        engine, backend = self.make_engine()
        with mock.patch('builtins.print'):
            engine.execute()
            backend.states['reverse-r2'] = 'failed'
            with self.assertRaises(cm.CutoverError):
                engine.rollback_r2()
        self.assertNotIn('restore-source', backend.actions)

    def test_preflight_queries_snapshots_and_discovers_two_feeds_without_mutations(self):
        engine, backend = self.make_engine()
        del engine.preflight
        engine.config.update(history_cluster='target', history_database='test', history_table='history')
        engine.options.update(changefeeds=['*'], validation_max_age=3600)
        names = {"'app'@'%'": {'user': 'app', 'host': '%', 'locked': False},
                 "'control'@'%'": {'user': 'control', 'host': '%', 'locked': False}}
        def rows(side, sql):
            if 'CLUSTER_INFO' in sql:
                return [[side + '-pd:2379']]
            if 'CURRENT_USER' in sql:
                return [['control@%']]
            if 'TABLE_SCHEMA' in sql:
                return [['a', 't'], ['b', 't']]
            if 'CLUSTER_TIDB_TRX' in sql:
                self.assertIn('CONNECTION_ID()', sql)
                return [['node:4000', '42', 'app', 'demo', 'Running', '90', '12', '4096']] if side == 'source' else []
            if 'SHOW CONFIG' in sql:
                return [['tidb', 'node:4000', 'enable-global-kill', 'true']]
            return []
        def api(direction, path, **kwargs):
            return {'total': 2, 'items': [{'id': 'f1'}, {'id': 'f2'}]}
        def feed(direction, feed_id, **kwargs):
            if direction == 'reverse':
                return None
            return {'state': 'normal', 'sink_uri': 'mysql://control:masked@target:4000/',
                    'config': {'filter': {'rules': ['a.*' if feed_id == 'f1' else 'b.*']}}}
        with mock.patch.object(backend, 'accounts', return_value=names), \
             mock.patch.object(backend, 'grants', side_effect=lambda s, w: ['GRANT ALL PRIVILEGES ON *.* TO ' + w]), \
             mock.patch.object(backend, 'rows', side_effect=rows), \
             mock.patch.object(backend, 'api', side_effect=api), \
             mock.patch.object(backend, 'feed', side_effect=feed), \
             mock.patch('tidb_cutover.cutover_mode._query_rows', side_effect=AssertionError('history must not be read')):
            engine.preflight()
        self.assertEqual(engine.state['status'], 'CHECKED')
        self.assertEqual(len(engine.state['links']), 2)
        self.assertEqual(backend.actions, [])
        samples = {event['side']: event['transactions'] for event in engine.state['events']
                   if event['action'] == 'preflight_active_transactions'}
        self.assertEqual(samples['source'][0]['age_seconds'], '90')
        self.assertEqual(samples['source'][0]['buffer_bytes'], '4096')
        self.assertEqual(samples['target'], [])
        with open(engine.path, encoding='utf-8') as handle:
            self.assertNotIn('masked@target', handle.read())

    def test_checkpoint_is_top_level_and_zero_fails(self):
        self.assertTrue(cm.caught_up({'state': 'normal', 'checkpoint_ts': 110, 'resolved_ts': 120}, 100))
        self.assertFalse(cm.caught_up({'state': 'normal', 'checkpoint_ts': 0, 'resolved_ts': 120}, 100))
        self.assertFalse(cm.caught_up({'state': 'failed', 'checkpoint_ts': 110, 'resolved_ts': 120}, 100))
        self.assertTrue(cm.release_covers_boundary(
            {'state': 'stopped', 'checkpoint_ts': 110, 'resolved_ts': 0}, 100))
        self.assertFalse(cm.release_covers_boundary(
            {'state': 'stopped', 'checkpoint_ts': 90, 'resolved_ts': 0}, 100))

    def test_reverse_payload_uses_target_tso_and_drops_forward_target_ts(self):
        detail = {'id': 'fwd', 'start_ts': 1, 'target_ts': 10,
                  'config': {'filter': {'rules': ['demo.*']}, 'enable_sync_point': True}}
        body = cm.reverse_payload(detail, 'reverse-fwd', 900, 'mysql://sink')
        self.assertEqual(body['start_ts'], 900)
        self.assertNotIn('target_ts', body)
        self.assertEqual(body['replica_config']['filter']['rules'], ['demo.*'])
        self.assertTrue(body['replica_config']['check_gc_safe_point'])

    def test_reverse_sql_sink_omits_legacy_empty_protocol_without_changing_forward(self):
        for scheme in ('mysql', 'tidb'):
            for protocol in ('', None):
                detail = {'config': {'filter': {'rules': ['demo.*']},
                          'sink': {'protocol': protocol, 'transaction_atomicity': 'table',
                                   'column_selectors': [{'matcher': ['demo.*'], 'columns': ['*']}]}}}
                body = cm.reverse_payload(detail, 'reverse-fwd', 900, scheme + '://sink')
                sink = body['replica_config']['sink']
                self.assertNotIn('protocol', sink)
                self.assertEqual(sink['transaction_atomicity'], 'table')
                self.assertEqual(sink['column_selectors'], detail['config']['sink']['column_selectors'])
                self.assertIn('protocol', detail['config']['sink'])
                self.assertEqual(detail['config']['sink']['protocol'], protocol)

    def test_reverse_sql_sink_rejects_explicit_protocol_instead_of_silently_dropping_it(self):
        detail = {'config': {'filter': {'rules': ['demo.*']}, 'sink': {'protocol': 'open-protocol'}}}
        with self.assertRaisesRegex(cm.CutoverError, 'protocol'):
            cm.reverse_payload(detail, 'reverse-fwd', 900, 'mysql://sink')

    def test_reverse_creation_posts_compatible_payload_from_legacy_forward_config(self):
        engine, backend = self.make_engine()
        engine.preflight()
        for link in engine.state['links']:
            link['forward']['config']['sink'] = {'protocol': '', 'transaction_atomicity': ''}
        original_api = backend.api
        def strict_api(direction, path, method='GET', body=None, **kwargs):
            if method == 'POST' and path == 'changefeeds':
                if 'protocol' in body['replica_config']['sink']:
                    raise cm.CutoverError('protocol is incompatible with mysql scheme')
            return original_api(direction, path, method, body, **kwargs)
        with mock.patch.object(backend, 'api', side_effect=strict_api):
            engine.create_reverse()
        self.assertEqual(len(backend.created), 2)
        self.assertTrue(all(link['reverse_created'] for link in engine.state['links']))

    def test_reverse_creation_waits_for_task_visibility_without_duplicate_posts(self):
        engine, backend = self.make_engine()
        engine.preflight()
        original_feed = backend.feed
        seen = set()
        def eventually_visible(direction, feed_id, **kwargs):
            if direction == 'reverse' and feed_id not in seen:
                seen.add(feed_id)
                if kwargs.get('missing_ok'):
                    return None
                raise cm.CutoverError('HTTP 400 error_code=CDC:ErrChangeFeedNotExists')
            return original_feed(direction, feed_id, **kwargs)
        with mock.patch.object(backend, 'feed', side_effect=eventually_visible), mock.patch('builtins.print'):
            engine.create_reverse()
        self.assertEqual(len(backend.created), 2)
        self.assertTrue(all(link.get('reverse_visible') for link in engine.state['links']))
        self.assertTrue(all('reverse_syncpoint' not in link for link in engine.state['links']))

    def test_reverse_creation_visibility_timeout_is_bounded_and_does_not_retry_post(self):
        engine, backend = self.make_engine()
        engine.preflight()
        engine.options.update(catchup_timeout=60, syncpoint_poll_interval=1)
        clock = [0.0]
        def sleep(seconds):
            clock[0] += seconds
        with mock.patch.object(backend, 'feed', return_value=None), \
             mock.patch.object(backend, 'rows') as query, \
             mock.patch('tidb_cutover.cutover_mode.time.monotonic', side_effect=lambda: clock[0]), \
             mock.patch('tidb_cutover.cutover_mode.time.sleep', side_effect=sleep), mock.patch('builtins.print'):
            with self.assertRaisesRegex(cm.CutoverError, '可见.*超时'):
                engine.create_reverse()
        self.assertEqual(clock[0], 30)
        self.assertEqual(len(backend.created), 1)
        self.assertFalse(engine.state['target_may_have_writes'])
        query.assert_not_called()

    def test_reverse_visibility_other_api_error_is_not_retried(self):
        engine, backend = self.make_engine()
        engine.preflight()
        with mock.patch.object(backend, 'feed', side_effect=cm.CutoverError('HTTP 400 ErrAPIInvalidParam')) as feed, \
             mock.patch('tidb_cutover.cutover_mode.time.sleep') as sleep, mock.patch('builtins.print'):
            with self.assertRaisesRegex(cm.CutoverError, 'ErrAPIInvalidParam'):
                engine.create_reverse()
        self.assertEqual(feed.call_count, 1)
        self.assertEqual(len(backend.created), 1)
        sleep.assert_not_called()

    def test_visible_but_failed_reverse_task_does_not_pass_readiness(self):
        engine, backend = self.make_engine()
        engine.preflight()
        original_feed = backend.feed
        def failed(direction, feed_id, **kwargs):
            detail = original_feed(direction, feed_id, **kwargs)
            detail['state'] = 'failed'
            return detail
        with mock.patch.object(backend, 'feed', side_effect=failed), mock.patch('builtins.print'):
            with self.assertRaisesRegex(cm.CutoverError, '任务.*异常'):
                engine.create_reverse()
        self.assertFalse(engine.state['target_may_have_writes'])

    def test_reverse_syncpoint_table_is_not_read_for_cutover_gate(self):
        engine, backend = self.make_engine()
        engine.preflight()
        with mock.patch.object(backend, 'rows') as query:
            engine.create_reverse()
        query.assert_not_called()
        self.assertFalse(any(event['action'] == 'reverse_syncpoint_pending'
                             for event in engine.state['events']))

    def test_reverse_syncpoint_missing_database_does_not_block_cutover(self):
        engine, backend = self.make_engine()
        engine.preflight()
        with mock.patch.object(backend, 'rows', side_effect=CommandError(
                "mysql query failed: ERROR 1049 (42000): Unknown database 'tidb_cdc'")) as query:
            engine.create_reverse()
        self.assertFalse(engine.state['target_may_have_writes'])
        self.assertTrue(all(link['reverse_created'] for link in engine.state['links']))
        query.assert_not_called()

    def test_reverse_syncpoint_permission_error_does_not_block_cutover(self):
        engine, backend = self.make_engine()
        engine.preflight()
        with mock.patch.object(backend, 'rows', side_effect=CommandError(
                'mysql query failed: ERROR 1142 (42000): SELECT denied; sensitive-sql-text')) as query:
            engine.create_reverse()
        self.assertEqual(query.call_count, 0)
        self.assertFalse(engine.state['target_may_have_writes'])

    def test_failure_reason_reports_mysql_code_without_raw_error_text(self):
        error = CommandError('mysql query failed: ERROR 1146 (42S02): sensitive-sql-text')
        reason = cm.failure_reason(error)
        self.assertIn('MYSQL_ERROR_1146', reason)
        self.assertNotIn('sensitive-sql-text', reason)
        self.assertIn('超时', cm.failure_reason(CommandError('mysql query timed out')))

    def test_rollback_r1_refuses_released_target(self):
        engine = object.__new__(cm.Cutover)
        engine.state = {'target_may_have_writes': True}
        with self.assertRaises(cm.CutoverError):
            engine.rollback_r1()

    def test_live_empty_protection_refuses_controller_before_mutation(self):
        with self.assertRaises(cm.CutoverError):
            cm.check_protection([], ["'control'@'%'"], [])

    def test_secret_redaction(self):
        result = cm.redact({'sink_uri': 'mysql://user:password@host', 'config': {'password': 'password'}})
        self.assertEqual(result['sink_uri'], '<redacted>')
        self.assertEqual(result['config']['password'], '<redacted>')

    def test_execute_uses_target_boundary_and_r2_stops_reverse_before_restore(self):
        engine, backend = self.make_engine()
        with mock.patch('builtins.print'):
            engine.execute()
            engine.rollback_r2()
        self.assertEqual(engine.state['source_stop_ts'], '100')
        self.assertEqual(engine.state['reverse_start_ts'], '900')
        self.assertEqual(backend.created[0]['start_ts'], 900)
        self.assertEqual(backend.created[1]['start_ts'], 900)
        reverse_stop = backend.actions.index('pause reverse-r2')
        source_restore = next(i for i, a in enumerate(backend.actions) if a == 'restore-source')
        self.assertLess(reverse_stop, source_restore)
        drop = backend.actions.index('source DROP DATABASE IF EXISTS `tidb_cdc`')
        self.assertLess(backend.actions.index('remove reverse-r1'), drop)
        self.assertLess(backend.actions.index('remove reverse-r2'), drop)
        self.assertLess(drop, source_restore)
        self.assertEqual(backend.states, {'f1': 'stopped', 'f2': 'stopped'})
        self.assertTrue(engine.state['r2_cleanup_completed'])

    def test_r2_other_reverse_task_prevents_remove_drop_and_source_restore(self):
        engine, backend = self.make_engine()
        with mock.patch('builtins.print'):
            engine.execute()
            backend.states['unrelated-task'] = 'stopped'
            with self.assertRaisesRegex(cm.CutoverError, '其他|非本批次'):
                engine.rollback_r2()
        self.assertFalse(any(a.startswith('remove ') for a in backend.actions))
        self.assertNotIn('source DROP DATABASE IF EXISTS `tidb_cdc`', backend.actions)
        self.assertNotIn('restore-source', backend.actions)

    def test_r2_foreign_syncpoint_or_extra_table_prevents_cleanup(self):
        for tables, points in [([['syncpoint_v1']], [['other-cluster', 'other-feed']]),
                               ([['syncpoint_v1'], ['other_metadata']], [])]:
            engine, backend = self.make_engine()
            with mock.patch('builtins.print'):
                engine.execute()
                backend.cdc_tables = tables
                backend.syncpoint_owners = points
                with self.assertRaisesRegex(cm.CutoverError, '其他|非本批次'):
                    engine.rollback_r2()
            self.assertFalse(any(a.startswith('remove ') for a in backend.actions))
            self.assertNotIn('source DROP DATABASE IF EXISTS `tidb_cdc`', backend.actions)
            self.assertNotIn('restore-source', backend.actions)

    def test_r2_delete_failure_or_unconfirmed_deletion_prevents_drop_and_restore(self):
        for mode in ('error', 'pending'):
            engine, backend = self.make_engine()
            with mock.patch('builtins.print'):
                engine.execute()
                backend.delete_mode = mode
                engine.options['catchup_timeout'] = 0
                with self.assertRaises(cm.CutoverError):
                    engine.rollback_r2()
            self.assertNotIn('source DROP DATABASE IF EXISTS `tidb_cdc`', backend.actions)
            self.assertNotIn('restore-source', backend.actions)
            self.assertTrue(backend.readonly['source'])

    def test_r2_drop_failure_or_recreated_schema_prevents_source_restore(self):
        for mode in ('error', 'pending'):
            engine, backend = self.make_engine()
            with mock.patch('builtins.print'):
                engine.execute()
                backend.drop_mode = mode
                engine.options['catchup_timeout'] = 0
                with self.assertRaises((cm.CutoverError, CommandError)):
                    engine.rollback_r2()
            self.assertNotIn('restore-source', backend.actions)
            self.assertEqual(backend.states, {'f1': 'stopped', 'f2': 'stopped'})

    def test_r2_replaced_reverse_task_is_not_removed(self):
        engine, backend = self.make_engine()
        with mock.patch('builtins.print'):
            engine.execute()
            backend.created[0]['start_ts'] += 1
            with self.assertRaisesRegex(cm.CutoverError, '归属|本批次'):
                engine.rollback_r2()
        self.assertFalse(any(a.startswith('remove ') for a in backend.actions))
        self.assertNotIn('restore-source', backend.actions)

    def test_r2_resumed_forward_task_blocks_cleanup(self):
        engine, backend = self.make_engine()
        with mock.patch('builtins.print'):
            engine.execute()
            backend.states['f1'] = 'normal'
            with self.assertRaisesRegex(cm.CutoverError, '正向'):
                engine.rollback_r2()
        self.assertFalse(any(a.startswith('remove ') for a in backend.actions))
        self.assertNotIn('restore-source', backend.actions)

    def test_r2_retry_reuses_boundary_and_accepts_stopped_caught_up_reverse(self):
        engine, backend = self.make_engine()
        with mock.patch('builtins.print'):
            engine.execute()
            # Simulate the first R2 attempt stopping the reverse feeds before scope failure.
            engine.state['target_may_have_writes'] = True
            engine.state['target_stop_ts'] = '900'
            backend.readonly['target'] = True
            backend.states['reverse-r1'] = 'stopped'
            backend.states['reverse-r2'] = 'stopped'
            engine.rollback_r2()
        self.assertEqual(engine.state['target_stop_ts'], '900')
        self.assertNotIn('reverse-r1', backend.states)
        self.assertIn('restore-source', backend.actions)

    def test_r2_stopped_reverse_before_boundary_fails_without_resuming_it(self):
        engine, backend = self.make_engine()
        with mock.patch('builtins.print'):
            engine.execute()
            engine.state['target_may_have_writes'] = True
            engine.state['target_stop_ts'] = '2000'
            backend.readonly['target'] = True
            backend.states['reverse-r1'] = 'stopped'
            backend.states['reverse-r2'] = 'stopped'
            with self.assertRaisesRegex(cm.CutoverError, '未覆盖 target_stop_ts'):
                engine.rollback_r2()
        self.assertEqual(backend.states['reverse-r1'], 'stopped')

    def test_failed_second_reverse_creation_r1_stops_first_and_restores_forward(self):
        engine, backend = self.make_engine()
        backend.fail_second = True
        state_path = os.path.join(engine.run_dir, 'traffic_endpoint.json')
        engine.options['traffic_state_file'] = state_path
        traffic.write_endpoint_state(state_path, 'first')
        with mock.patch('builtins.print'):
            with self.assertRaises(cm.CutoverError):
                engine.execute()
            self.assertEqual(traffic.read_endpoint_state(state_path)['active'], 'paused')
            engine.rollback_r1()
        self.assertEqual(traffic.read_endpoint_state(state_path)['active'], 'first')
        self.assertIn('pause reverse-r1', backend.actions)
        self.assertIn('resume f1', backend.actions)
        self.assertIn('resume f2', backend.actions)
        self.assertFalse(engine.state['target_may_have_writes'])

    def test_role_backed_readonly_revocation_can_repeat(self):
        engine, backend = self.make_engine()
        engine.state['accounts']['target'] = {
            "'app'@'%'": {'protected': False, 'user': 'app', 'grants': [],
                          'plan': {'roles': ["'writer'@'%'"] , 'read_grants': []}}}
        with mock.patch.object(backend, 'accounts', return_value={"'app'@'%'": {}}), \
             mock.patch.object(backend, 'grants', return_value=['GRANT USAGE ON *.* TO \'app\'@\'%\'']):
            engine.restrict('target')
        self.assertFalse(any('REVOKE \'writer\'' in a for a in backend.actions))

    def make_engine(self, legacy=True):
        directory = tempfile.TemporaryDirectory(dir=os.path.dirname(__file__))
        self.addCleanup(directory.cleanup)
        config = {'output_dir': directory.name,
                  'source': {'host': 'source', 'port': 4000, 'user': 'control', 'password': 'example'},
                  'target': {'host': 'target', 'port': 4000, 'user': 'control', 'password': 'example'}}
        opts = {'execution_mode': 'automatic', 'protected_users': ["'control'@'%'"],
                'poll_interval': .001, 'session_timeout': .1, 'catchup_timeout': .1,
                'syncpoint_poll_interval': .001,
                'reverse_ready_timeout': .1, 'observe_timeout': .001, 'max_lag': 60,
                'reverse_cluster_id': 'default', 'reverse_prefix': 'reverse-'}
        backend = FakeBackend()
        engine = cm.Cutover(config, opts, backend=backend)
        if legacy:
            engine.state['workflow_version'] = 1
        def preflight():
            info = {'protected': False, 'user': 'app',
                    'grants': ["GRANT ALL PRIVILEGES ON `demo`.* TO 'app'@'%'"],
                    'default_roles': [], 'plan': {'roles': [], 'read_grants': ["GRANT SELECT ON `demo`.* TO 'app'@'%'"]}}
            protected = {'protected': True, 'user': 'control',
                         'grants': ["GRANT ALL PRIVILEGES ON `demo`.* TO 'control'@'%'"]}
            engine.state['accounts'] = {side: {"'app'@'%'": info, "'control'@'%'": protected}
                                        for side in ('source', 'target')}
            engine.state['topology'] = {side: [side + '-pd:2379'] for side in ('source', 'target')}
            engine.state['links'] = [{'forward_id': 'f1', 'reverse_id': 'reverse-r1', 'tables': ['a.t'],
                'forward': {'config': {'filter': {'rules': ['a.*']}}}},
                {'forward_id': 'f2', 'reverse_id': 'reverse-r2', 'tables': ['b.t'],
                'forward': {'config': {'filter': {'rules': ['b.*']}}}}]
        engine.preflight = preflight
        return engine, backend


class FakeBackend(object):
    def __init__(self):
        self.actions, self.created = [], []
        self.states = {'f1': 'normal', 'f2': 'normal'}
        self.readonly = {'source': False, 'target': False}
        self.fail_second = False
        self.delete_mode, self.drop_mode = 'success', 'success'
        self.cdc_tables = [['syncpoint_v1']]
        self.syncpoint_owners = [['default', 'reverse-r1'], ['default', 'reverse-r2']]

    def accounts(self, side):
        return {"'app'@'%'": {}, "'control'@'%'": {}}

    def sessions(self, side):
        return []

    def transactions(self, side):
        return []

    def transaction_details(self, side):
        return []

    def grants(self, side, who):
        if who == "'control'@'%'":
            return ["GRANT ALL PRIVILEGES ON `demo`.* TO 'control'@'%'"]
        return ["GRANT SELECT ON `demo`.* TO 'app'@'%'"] if self.readonly[side] else ["GRANT ALL PRIVILEGES ON `demo`.* TO 'app'@'%'"]

    def sql(self, side, sql):
        if sql == 'DROP DATABASE IF EXISTS `tidb_cdc`':
            self.actions.append(side + ' ' + sql)
            if self.drop_mode == 'error':
                raise CommandError('mysql query failed: ERROR 1142 (42000): DROP denied')
            if self.drop_mode != 'pending':
                self.cdc_tables = []
            return
        self.actions.append(sql)
        if sql.startswith('REVOKE ALL'):
            self.readonly[side] = True
        if sql.startswith('GRANT ALL'):
            self.readonly[side] = False
            self.actions.append('restore-' + side)

    def tso(self, side):
        return 100 if side == 'source' else 900

    def rows(self, side, sql, timeout=None):
        if 'information_schema.CLUSTER_INFO' in sql:
            return [[side + '-pd:2379']]
        if 'information_schema.TABLES' in sql and 'tidb_cdc' in sql:
            return self.cdc_tables
        if 'information_schema.SCHEMATA' in sql and 'tidb_cdc' in sql:
            return [['tidb_cdc']] if self.cdc_tables else []
        if 'SELECT DISTINCT ticdc_cluster_id, changefeed' in sql:
            return self.syncpoint_owners
        if 'syncpoint_v1' in sql:
            return [['1000', '2000']]
        return []

    def feed(self, direction, feed_id, **kwargs):
        if feed_id not in self.states:
            if kwargs.get('missing_ok'):
                return None
            raise cm.CutoverError('task absent')
        detail = {'state': self.states[feed_id], 'checkpoint_ts': 1000, 'resolved_ts': 1000}
        if direction == 'forward':
            detail.update(sink_uri='mysql://control@target:4000/', config={'filter': {
                'rules': ['a.*' if feed_id == 'f1' else 'b.*']}})
        for body in self.created:
            if body['changefeed_id'] == feed_id:
                detail.update(start_ts=body['start_ts'], sink_uri=body['sink_uri'], config=body['replica_config'])
        return detail

    def api(self, direction, path, method='GET', body=None, **kwargs):
        if path == 'changefeeds?state=all':
            ids = [i for i in self.states if i not in ('f1', 'f2')]
            return {'total': len(ids), 'items': [{'id': i, 'namespace': 'default'} for i in ids]}
        if path == 'changefeeds' and method == 'POST':
            if self.fail_second and self.created:
                raise cm.CutoverError('create failed')
            self.created.append(body)
            self.states[body['changefeed_id']] = 'normal'
            return {}
        feed_id = path.split('/')[1]
        if method == 'DELETE':
            self.actions.append('remove ' + feed_id)
            if self.delete_mode == 'error':
                raise cm.CutoverError('delete failed')
            if self.delete_mode != 'pending':
                self.states.pop(feed_id, None)
            return {}
        if path.endswith('/pause'):
            self.states[feed_id] = 'stopped'
            self.actions.append('pause ' + feed_id)
        if path.endswith('/resume'):
            self.states[feed_id] = 'normal'
            self.actions.append('resume ' + feed_id)
        return {}


if __name__ == '__main__':
    unittest.main()
