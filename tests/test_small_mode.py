import os
import tempfile
import unittest
from unittest import mock

from tidb_cutover.small_mode import (
    ConfigError,
    RunStatus,
    Syncpoint,
    build_sync_diff_config,
    load_config,
    plan_large_round,
    partition_tables_lpt,
    parse_sync_diff_summary,
    get_cdc_delay,
    get_latest_validation_result,
    validate_syncpoint,
    save_next_round_id,
)


class SmallModeTests(unittest.TestCase):
    def test_account_comparison_reports_only_differences_without_storing_fingerprints(self):
        from tidb_cutover.small_mode import _precheck_accounts

        def rows(config, side, sql):
            if 'FROM mysql.user' in sql:
                self.assertIn('SHA2(CONCAT(', sql)
                self.assertNotIn('SELECT authentication_string', sql)
                return [['617070', '25', 'mysql_native_password', 'N', ('a' if side == 'source' else 'b') * 64],
                        ['6C646170', '25', 'authentication_ldap_simple', 'N', 'NULL']]
            if 'FROM mysql.default_roles' in sql:
                return [['617070', '25', '726561646572', '25']] if side == 'source' else []
            if "'app'@'%'" in sql and side == 'target':
                return [["GRANT SELECT ON demo.* TO 'app'@'%'"]]
            return [["GRANT USAGE ON *.* TO 'app'@'%'"]]

        with mock.patch('tidb_cutover.small_mode._query_rows', side_effect=rows):
            result = _precheck_accounts({'source': 'source', 'target': 'target'})
        self.assertEqual(result['different'], {"'app'@'%'": ['grants', 'roles', 'password_verifier']})
        self.assertEqual(result['password_unverified'], ["'ldap'@'%'"])
        self.assertNotIn('a' * 64, str(result))
        self.assertNotIn('b' * 64, str(result))

    def test_current_tso_uses_master_status_position(self):
        from tidb_cutover.small_mode import get_current_tso
        with mock.patch('tidb_cutover.small_mode._query_rows', return_value=[['tidb-binlog', '470230895329804291', '', '', '']]) as query:
            self.assertEqual(get_current_tso({}, {}), 470230895329804291)
        self.assertEqual(query.call_args[0][2], 'SHOW MASTER STATUS')

    def test_current_tso_falls_back_to_one_transaction_session_and_rejects_zero(self):
        from tidb_cutover.small_mode import get_current_tso
        with mock.patch('tidb_cutover.small_mode._query_rows', side_effect=[[], [['12345']]]) as query:
            self.assertEqual(get_current_tso({}, {}), 12345)
        self.assertEqual(query.call_args[0][2], 'BEGIN; SELECT TIDB_CURRENT_TSO(); ROLLBACK;')
        with mock.patch('tidb_cutover.small_mode._query_rows', side_effect=[[], [['0']]]):
            with self.assertRaises(ConfigError):
                get_current_tso({}, {})

    def test_cdc_v2_top_level_progress_is_parsed(self):
        config = {'cdc_api_url': 'http://cdc:8300', 'syncpoint_changefeed': 'test-task',
                  'source': {}, 'cdc_max_lag_seconds': 5}
        response = mock.MagicMock()
        response.__enter__.return_value.read.return_value = (
            '{"state":"normal","checkpoint_ts":%s,"resolved_ts":%s,"error":null}' %
            (9000 << 18, 9500 << 18)).encode('utf-8')
        with mock.patch('tidb_cutover.small_mode.urllib.request.urlopen', return_value=response), \
             mock.patch('tidb_cutover.small_mode._query_rows', return_value=[[str(10000 << 18)]]):
            result = get_cdc_delay(config)
        self.assertEqual(result['status'], 'PASS')
        self.assertEqual(result['lag_seconds'], 1)
        self.assertEqual(result['resolved_lag_seconds'], .5)

    def test_lpt_partition_balances_estimated_sizes(self):
        tables = [
            {"table": "a.t1", "estimated_bytes": 10},
            {"table": "a.t2", "estimated_bytes": 9},
            {"table": "a.t3", "estimated_bytes": 8},
            {"table": "a.t4", "estimated_bytes": 1},
        ]
        rounds = partition_tables_lpt(tables, 3)
        totals = [sum(item["estimated_bytes"] for item in round_tables) for round_tables in rounds]
        self.assertEqual(len(rounds), 3)
        self.assertLessEqual(max(totals) - min(totals), 2)
        self.assertEqual(sorted(item["table"] for group in rounds for item in group), ["a.t1", "a.t2", "a.t3", "a.t4"])

    def test_round_plan_is_reused_until_cycle_finishes(self):
        state_handle = tempfile.NamedTemporaryFile(delete=False)
        state_path = state_handle.name
        state_handle.close()
        try:
            config = {
                "large_strategy": "round_robin",
                "total_rounds": 3,
                "round_state_path": state_path,
                "target_check_tables": ["demo.*"],
            }
            first = [
                {"table": "demo.a", "estimated_bytes": 10},
                {"table": "demo.b", "estimated_bytes": 9},
                {"table": "demo.c", "estimated_bytes": 8},
            ]
            changed = [
                {"table": "demo.a", "estimated_bytes": 1},
                {"table": "demo.b", "estimated_bytes": 100},
                {"table": "demo.c", "estimated_bytes": 1},
            ]
            with mock.patch("tidb_cutover.small_mode.estimate_table_sizes", return_value=(first, "tables")):
                round_one, _ = plan_large_round(config, 1)
            save_next_round_id(config, 1)
            with mock.patch("tidb_cutover.small_mode.estimate_table_sizes", return_value=(changed, "tables")):
                round_two, _ = plan_large_round(config, 2)
            self.assertEqual(sorted(round_one + round_two), ["demo.a", "demo.b"])
        finally:
            os.unlink(state_path)

    def test_ini_config_loads_without_third_party_packages(self):
        with tempfile.NamedTemporaryFile(mode="w", delete=False) as handle:
            handle.write(
                """[run]\nmode=small\ninterval=24h\nsync_diff_binary=/tmp/sync_diff_inspector\n[ source ]\n""".replace("[ source ]", "[source]")
            )
            handle.write("host=source\nport=4000\nuser=root\npassword=source-password\n")
            handle.write("[target]\nhost=target\nport=4000\nuser=root\npassword=target-password\n")
            handle.write("[syncpoint]\nchangefeed=cf\n[scope]\ntarget_check_tables=test.*\n")
            path = handle.name
        try:
            config = load_config(path)
            self.assertEqual(config["mode"], "small")
            self.assertEqual(config["syncpoint_changefeed"], "cf")
        finally:
            os.unlink(path)

    def test_syncpoint_requires_both_tsos(self):
        with self.assertRaises(ConfigError):
            validate_syncpoint({"primary_ts": "1", "secondary_ts": ""})

    def test_precheck_and_cutover_config_does_not_need_sync_diff_binary(self):
        with tempfile.NamedTemporaryFile(mode='w', delete=False) as handle:
            handle.write('[run]\noutput_dir=./runs\n'
                         '[source]\nhost=source\nuser=control\npassword=example\n'
                         '[target]\nhost=target\nuser=control\npassword=example\n'
                         '[syncpoint]\nchangefeed=existing-feed\n')
            path = handle.name
        try:
            config = load_config(path, require_sync_diff=False)
            self.assertIsNone(config['sync_diff_binary'])
            with self.assertRaises(ConfigError):
                load_config(path)
        finally:
            os.unlink(path)

    def test_precheck_cutover_template_auto_discovers_without_changefeed_id(self):
        from tidb_cutover import cutover_mode
        path = os.path.join(os.path.dirname(__file__), '..', 'configs', 'config.precheck-cutover.example.ini')
        config = load_config(path, require_sync_diff=False)
        options = cutover_mode.load_options(config)
        self.assertEqual(config['syncpoint_changefeed'], '')
        self.assertEqual(config['precheck_changefeeds'], [])
        self.assertEqual(options['changefeeds'], ['*'])
        self.assertEqual(options['forward_api_url'], config['cdc_api_url'])

    def test_precheck_entry_does_not_require_mode_one_tool(self):
        from tidb_cutover.small_mode import main
        with mock.patch('tidb_cutover.small_mode.load_config', return_value={}) as read, \
             mock.patch('tidb_cutover.small_mode.run_precheck', side_effect=[{'status': 'PRECHECK_PASS'}, {'status': 'PRECHECK_FAIL'}]), \
             mock.patch('tidb_cutover.small_mode.print_precheck'):
            self.assertEqual(main(['precheck', '--config', 'config.ini']), 0)
            self.assertEqual(main(['precheck', '--config', 'config.ini']), 2)
        self.assertEqual(read.call_args_list, [mock.call('config.ini', require_sync_diff=False)] * 2)

    def test_precheck_reports_cdc_and_metadata_without_history(self):
        from tidb_cutover.small_mode import run_precheck
        def mysql(config, conn, sql, **kwargs):
            self.assertNotIn('CLUSTER_TIDB_TRX', sql)
            if 'information_schema.VIEWS' in sql:
                return 'TABLE_SCHEMA\tTABLE_NAME\tVIEW_DEFINITION\ndemo\tv\tselect 1\n'
            return ''

        for status, expected in [('PASS', 'PRECHECK_PASS'), ('ERROR', 'PRECHECK_FAIL')]:
            task = {'id': 'feed', 'status': status, 'state': 'normal',
                    'checkpoint_lag_seconds': 1.199, 'resolved_lag_seconds': .449}
            with tempfile.TemporaryDirectory(dir=os.path.dirname(__file__)) as directory:
                with mock.patch('tidb_cutover.small_mode.get_latest_validation_result', side_effect=AssertionError('history must not be read')), \
                     mock.patch('tidb_cutover.small_mode._precheck_cdc', return_value=[task]), \
                     mock.patch('tidb_cutover.small_mode._precheck_accounts', return_value=dict(source_only=[], target_only=[], different={}, password_unverified=[])), \
                     mock.patch('tidb_cutover.small_mode._run_mysql', side_effect=mysql):
                    result = run_precheck({'output_dir': directory, 'source': {}, 'target': {}, 'cdc_max_lag_seconds': 60})
                self.assertEqual(result['status'], expected)
                self.assertEqual(len(result['checks']), 6)
                self.assertNotIn('transactions', result['details'])
                self.assertEqual(result['details']['views']['source']['count'], 1)
                self.assertTrue(os.path.isfile(result['details']['dm']['target']['path']))
                with open(result['report_path'], encoding='utf-8') as handle:
                    report = handle.read()
                self.assertIn('TiDB 切换预检查报告', report)
                self.assertIn('[通过] 视图：逐项比对一致，两端各 1 项', report)
                self.assertIn('[通过] 序列：两端均无记录', report)
                self.assertIn('[情况] DM 元数据：两端均未发现 dm_meta，跳过 dmsyncnew 检查', report)
                self.assertIn('[通过] 账号权限及认证：两端账号、权限、角色及认证配置比对一致', report)
                self.assertIn('checkpoint 和 resolved 延迟上限均为 60 秒', report)
                self.assertIn('checkpoint 延迟 1.199 秒，resolved 延迟 0.449 秒', report)
                self.assertNotIn('select 1', report)
                self.assertNotIn('source_views.tsv', report)
                self.assertNotIn('validation', result)

    def test_precheck_fails_for_definition_diff_and_reports_dm_separately(self):
        import io
        from tidb_cutover.small_mode import CommandError, print_precheck, run_precheck
        def mysql(config, side, sql, **kwargs):
            if 'information_schema.VIEWS' in sql:
                return ('TABLE_SCHEMA\tTABLE_NAME\tVIEW_DEFINITION\tDEFINER\n'
                        'demo\tv\tselect %s\t%s@%%\n'
                        'demo\t%s_only\tselect 3\tapp@%%\n'
                        'demo\tsame\tselect 4\tapp@%%\n') % (1 if side == 'source' else 2, side, side)
            if 'information_schema.SCHEMATA' in sql:
                return 'SCHEMA_NAME\ndm_meta\n' if side == 'source' else ''
            if "'dmsyncnew'" in sql:
                self.assertEqual(side, 'source')
                return '0\n'
            if 'SHOW GLOBAL BINDINGS' in sql:
                return 'ORIGINAL_SQL\tDEFAULT_DB\tCREATE_TIME\nselect 1\tdemo\t%s\n' % side
            return ''

        with tempfile.TemporaryDirectory(dir=os.path.dirname(__file__)) as directory, \
             mock.patch('tidb_cutover.small_mode._precheck_cdc', return_value=[{'id': 'feed', 'status': 'PASS'}]), \
             mock.patch('tidb_cutover.small_mode._precheck_accounts', return_value=dict(source_only=[], target_only=[], different={}, password_unverified=[])), \
             mock.patch('tidb_cutover.small_mode._run_mysql', side_effect=mysql):
            result = run_precheck({'output_dir': directory, 'source': 'source', 'target': 'target'})
            self.assertEqual(result['status'], 'PRECHECK_FAIL')
            checks = {check['name']: check for check in result['checks']}
            self.assertEqual(checks['视图']['status'], 'FAIL')
            self.assertEqual(checks['视图']['comparison']['differences'], [
                {'object': 'demo.source_only', 'status': 'source_only'},
                {'object': 'demo.target_only', 'status': 'target_only'},
                {'object': 'demo.v', 'status': 'changed', 'fields': ['DEFINER', 'VIEW_DEFINITION']}])
            output = io.StringIO()
            with mock.patch('sys.stdout', output):
                print_precheck(result)
            self.assertIn('预检查结果：不通过', output.getvalue())
            self.assertIn('判定项：5 项  |  通过：4 项  |  不通过：1 项', output.getvalue())
            self.assertIn('未通过项：视图\n', output.getvalue())
            self.assertIn('02. [不通过] 视图：目标端缺少 1 项，源端缺少 1 项', output.getvalue())
            self.assertIn('      - demo.v：不同字段 DEFINER、VIEW_DEFINITION', output.getvalue())
            self.assertIn('demo.source_only：目标端缺少', output.getvalue())
            self.assertIn('demo.target_only：源端缺少', output.getvalue())
            self.assertNotIn('demo.same', output.getvalue())
            self.assertEqual(checks['全局 SQL 绑定']['status'], 'PASS')
            self.assertEqual(checks['DM 元数据']['status'], 'INFO')
            self.assertIs(result['details']['dm']['source']['dmsyncnew_present'], False)
            self.assertNotIn('dmsyncnew_present', result['details']['dm']['target'])

            def denied(config, side, sql, **kwargs):
                if "'dmsyncnew'" in sql:
                    raise CommandError('ERROR 1142 access denied')
                if 'information_schema.VIEWS' in sql:
                    return mysql(config, 'source', sql, **kwargs)
                return mysql(config, side, sql, **kwargs)

            with mock.patch('tidb_cutover.small_mode._run_mysql', side_effect=denied):
                result = run_precheck({'output_dir': os.path.join(directory, 'denied'),
                                       'source': 'source', 'target': 'target'})
            self.assertEqual(result['status'], 'PRECHECK_PASS')
            self.assertIsNone(result['details']['dm']['source']['dmsyncnew_present'])
            self.assertEqual(result['details']['dm']['source']['dmsyncnew_error'], 'MySQL 错误码 1142')

            with mock.patch('tidb_cutover.small_mode._run_mysql', side_effect=denied), \
                 mock.patch('tidb_cutover.small_mode._precheck_accounts', return_value={
                     'source_only': [], 'target_only': [], 'different': {}, 'password_unverified': ["'app'@'%'"]}):
                result = run_precheck({'output_dir': os.path.join(directory, 'unverified'),
                                       'source': 'source', 'target': 'target'})
            self.assertEqual(result['status'], 'PRECHECK_FAIL')
            with open(result['report_path'], encoding='utf-8') as handle:
                self.assertIn('未通过项：账号权限及认证', handle.read())

    def test_precheck_report_renders_existing_batch_without_database_or_config(self):
        import json
        import io
        from tidb_cutover.small_mode import main
        with tempfile.TemporaryDirectory(dir=os.path.dirname(__file__)) as directory:
            with open(os.path.join(directory, 'source_views.tsv'), 'w', encoding='utf-8') as handle:
                handle.write('TABLE_SCHEMA\tTABLE_NAME\tVIEW_DEFINITION\n'
                             'demo\tv1\tselect 1\\nfrom t\n')
            data = {'run_id': 'old', 'status': 'PRECHECK_PASS', 'checks': [],
                    'details': {'views': {'source': {'count': 1, 'path': '/old/path/source_views.tsv'}}}}
            with open(os.path.join(directory, 'precheck_result.json'), 'w', encoding='utf-8') as handle:
                json.dump(data, handle)
            output = io.StringIO()
            with mock.patch('sys.stdout', output), \
                 mock.patch('tidb_cutover.small_mode.load_config', side_effect=AssertionError('no DB configuration required')):
                self.assertEqual(main(['precheck-report', '--run-dir', directory]), 0)
            self.assertIn('所属数据库（TABLE_SCHEMA）：demo', output.getvalue())
            self.assertIn('对象名称（TABLE_NAME）：v1', output.getvalue())
            self.assertIn('select 1\\nfrom t', output.getvalue())

    def test_precheck_report_preserves_errors_and_unknown_values(self):
        from tidb_cutover.small_mode import format_precheck_report
        result = {'status': 'PRECHECK_FAIL', 'details': {'cdc': [{'id': 'f', 'status': 'ERROR'}],
                  'dm': {'source': {'error': 'MySQL 错误码 1142'}}}}
        report = format_precheck_report(result, '.')
        self.assertIn('查询失败：MySQL 错误码 1142', report)
        self.assertIn('Syncpoint 启用：未获取', report)

    def test_precheck_metadata_failure_is_not_reported_as_empty(self):
        from tidb_cutover.small_mode import run_precheck, CommandError
        with tempfile.TemporaryDirectory(dir=os.path.dirname(__file__)) as directory:
            with mock.patch('tidb_cutover.small_mode._precheck_cdc', return_value=[{'id': 'feed', 'status': 'PASS'}]), \
                 mock.patch('tidb_cutover.small_mode._run_mysql', side_effect=CommandError('ERROR 1142 denied')):
                result = run_precheck({'output_dir': directory, 'source': {}, 'target': {}})
        self.assertEqual(result['status'], 'PRECHECK_FAIL')
        self.assertEqual(result['details']['dm']['source']['error'], 'MySQL 错误码 1142')

    def test_precheck_cdc_multiple_tasks_and_resolved_lag(self):
        import json
        import io
        from tidb_cutover.small_mode import _precheck_cdc
        class Response(io.BytesIO):
            def __enter__(self): return self
            def __exit__(self, *args): self.close()
        listing = {'total': 2, 'items': [{'id': 'a'}, {'id': 'b'}]}
        detail = {'config': {'enable_sync_point': True, 'filter': {'rules': ['demo.*']}},
                  'sink_uri': 'mysql://example@target:4000/'}
        def request(url, timeout):
            return Response(json.dumps(listing if 'state=all' in url else detail).encode('utf-8'))
        def delay(config):
            return {'status': 'PASS', 'state': 'normal', 'lag_seconds': 1,
                    'resolved_lag_seconds': 99 if config['syncpoint_changefeed'] == 'b' else 1}
        config = {'precheck_changefeeds': ['a', 'b'], 'syncpoint_changefeed': 'a',
                  'cdc_api_url': 'http://cdc', 'target': {'host': 'target', 'port': 4000},
                  'cdc_max_lag_seconds': 10}
        with mock.patch('tidb_cutover.small_mode.urllib.request.urlopen', side_effect=request), \
             mock.patch('tidb_cutover.small_mode.get_cdc_delay', side_effect=delay):
            tasks = _precheck_cdc(config)
        self.assertEqual([t['status'] for t in tasks], ['PASS', 'FAIL'])
        self.assertIn('resolved 延迟超过上限', tasks[1]['reasons'])
        self.assertNotIn('sink_uri', tasks[0])

    def test_precheck_cdc_discovers_tasks_without_configured_ids(self):
        import json
        import io
        from tidb_cutover.small_mode import _precheck_cdc
        class Response(io.BytesIO):
            def __enter__(self): return self
            def __exit__(self, *args): self.close()
        listing = {'total': 2, 'items': [{'id': 'one'}, {'id': 'two'}]}
        detail = {'config': {'enable_sync_point': True, 'filter': {'rules': ['demo.*']}},
                  'sink_uri': 'mysql://example@target:4000/'}
        def request(url, timeout):
            return Response(json.dumps(listing if 'state=all' in url else detail).encode('utf-8'))
        config = {'precheck_changefeeds': [], 'syncpoint_changefeed': '', 'cdc_api_url': 'http://cdc',
                  'target': {'host': 'target', 'port': 4000}, 'cdc_max_lag_seconds': 10}
        delay = {'status': 'PASS', 'state': 'normal', 'lag_seconds': 1, 'resolved_lag_seconds': 1}
        with mock.patch('tidb_cutover.small_mode.urllib.request.urlopen', side_effect=request), \
             mock.patch('tidb_cutover.small_mode.get_cdc_delay', return_value=delay) as get_delay:
            tasks = _precheck_cdc(config)
        self.assertEqual([task['id'] for task in tasks], ['one', 'two'])
        self.assertEqual([call.args[0]['syncpoint_changefeed'] for call in get_delay.call_args_list], ['one', 'two'])

    def test_syncpoint_accepts_latest_mapping(self):
        syncpoint = validate_syncpoint(
            {
                "primary_ts": "435953225454059520",
                "secondary_ts": "435953235516456963",
                "changefeed": "upstream-to-downstream",
            }
        )
        self.assertEqual(syncpoint.primary_ts, "435953225454059520")
        self.assertEqual(syncpoint.secondary_ts, "435953235516456963")

    def test_summary_marks_mismatched_tables_without_using_exit_code(self):
        summary = """
+---------------------+--------------------+----------------+---------+-----------+
| TABLE               | STRUCTURE EQUALITY | DATA DIFF ROWS | UPCOUNT | DOWNCOUNT |
+---------------------+--------------------+----------------+---------+-----------+
| `test`.`ok`         | true               | +0/-0          | 10      | 10        |
| `test`.`bad`        | false              | +2/-1          | 12      | 11        |
+---------------------+--------------------+----------------+---------+-----------+
"""
        result = parse_sync_diff_summary(summary, exit_code=0)
        self.assertEqual(result.status, RunStatus.MISMATCH)
        self.assertEqual(result.mismatch_tables, ["test.bad"])
        self.assertEqual(result.checked_tables, 2)

    def test_summary_missing_is_error_even_with_zero_exit_code(self):
        result = parse_sync_diff_summary("", exit_code=0)
        self.assertEqual(result.status, RunStatus.ERROR)

    def test_parsed_mismatch_is_not_error_when_tool_exit_code_is_nonzero(self):
        summary = """
        The following tables contains inconsistent data
        +-------+---------+--------------------+-----------------+
        | TABLE | RESULT  | STRUCTURE EQUALITY | DATA DIFF ROWS  |
        +-------+---------+--------------------+-----------------+
        | `a`.`t` | succeed | true | +1/-0 |
        +-------+---------+--------------------+-----------------+
        """
        result = parse_sync_diff_summary(summary, exit_code=1)
        self.assertEqual(result.status, RunStatus.MISMATCH)
        self.assertEqual(result.mismatch_tables, ["a.t"])

    def test_table_scope_matching_is_case_insensitive(self):
        from tidb_cutover.small_mode import _matches_table_pattern
        self.assertFalse(_matches_table_pattern("INFORMATION_SCHEMA.TABLES", ["*.*", "!information_schema.*"]))

    def test_summary_with_zero_tables_is_a_scope_error(self):
        result = parse_sync_diff_summary("A total of 0 tables need to be compared", exit_code=0)
        self.assertEqual(result.status, RunStatus.ERROR)
        self.assertIn("matched 0 tables", result.error)

    def test_cdc_zero_tso_returns_unknown_with_api_state(self):
        config = {
            "cdc_api_url": "http://cdc:8300",
            "syncpoint_changefeed": "test-task",
            "source": {"host": "source", "port": 4000, "user": "root", "password": "secret"},
            "cdc_max_lag_seconds": 300,
        }
        response = mock.Mock()
        response.read.return_value = b'{"state":"normal","status":{"checkpoint-ts":0,"resolved-ts":0}}'
        response.__enter__ = mock.Mock(return_value=response)
        response.__exit__ = mock.Mock(return_value=False)
        with mock.patch("tidb_cutover.small_mode.urllib.request.urlopen", return_value=response), mock.patch(
            "tidb_cutover.small_mode._query_rows", return_value=[["0"]]
        ):
            result = get_cdc_delay(config)
        self.assertEqual(result["status"], "UNKNOWN")
        self.assertEqual(result["state"], "normal")

    def test_latest_validation_result_is_read_without_running_sync_diff(self):
        config = {
            "history_cluster": "target",
            "target": {"host": "target", "port": 4000, "user": "root", "password": "secret"},
            "history_database": "test",
            "history_table": "sync_diff_check_history",
        }
        row = [
            "run-1", "MISMATCH", "2026-10-28 12:00:00", "3", '["demo.orders"]',
            "/tmp/summary.txt", "/tmp/config.toml", "/tmp/output", "11", "22",
            "", "1", "3", "round_robin_lpt",
        ]
        with mock.patch("tidb_cutover.small_mode._query_rows", return_value=[row]):
            result = get_latest_validation_result(config)
        self.assertEqual(result["status"], "FAIL")
        self.assertEqual(result["mismatch_tables"], ["demo.orders"])
        self.assertIn("demo.orders", result["reason"])

    def test_old_summary_format_with_counts_is_equal(self):
        summary = """
        The table structure and data in following tables are equivalent
        +--------------------+---------+-----------+
        |       TABLE        | UPCOUNT | DOWNCOUNT |
        +--------------------+---------+-----------+
        | `demo`.`employees` |    1000 |      1000 |
        | `demo`.`orders`    |    1000 |      1000 |
        +--------------------+---------+-----------+
        """
        result = parse_sync_diff_summary(summary, exit_code=0)
        self.assertEqual(result.status, RunStatus.EQUAL)
        self.assertEqual(result.checked_tables, 2)

    def test_generated_config_uses_explicit_snapshots(self):
        text = build_sync_diff_config(
            source={"host": "source", "port": "4000", "user": "root", "password": "secret"},
            target={"host": "target", "port": "4000", "user": "root", "password": "secret"},
            source_snapshot="11",
            target_snapshot="22",
            output_dir="runs/20261027_120000",
            tables=["test.*"],
            check_thread_count=4,
            export_fix_sql=True,
        )
        self.assertIn('snapshot = "11"', text)
        self.assertIn('snapshot = "22"', text)
        self.assertIn('target-check-tables = ["test.*", "!tidb_cdc.*"', text)
        self.assertNotIn("secret", text)


if __name__ == "__main__":
    unittest.main()
