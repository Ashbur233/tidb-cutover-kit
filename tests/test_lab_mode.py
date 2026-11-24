import unittest
import tempfile
import os
import sqlite3
from unittest import mock
from tidb_cutover import lab_mode as lab


class LabTests(unittest.TestCase):
    def test_names_are_scoped_without_generating_cdc_ids(self):
        names = lab.names('lab_demo')
        self.assertEqual(names['databases'], ['lab_demo_a', 'lab_demo_b'])
        self.assertNotIn('feeds', names)
        for invalid in ['mysql', 'test', 'root', 'a; DROP DATABASE x', 'x' * 30]:
            with self.assertRaises(ValueError):
                lab.names(invalid)

    def test_transactions_have_traceable_origin_and_atomic_changes(self):
        sql = lab.transaction_sql('lab_demo_a', 'run1', 3, 9, 'target')
        self.assertIn('START TRANSACTION', sql)
        self.assertIn('COMMIT', sql)
        self.assertIn("'target'", sql)
        self.assertIn('run1-3-9', sql)
        self.assertIn('UPDATE', sql)
        self.assertIn('INSERT', sql)
        self.assertIn('DELETE', sql)
        self.assertNotIn('REPLACE', sql)
        self.assertIn("'run1-3-8'", sql)
        self.assertIn("'run1-3-7'", sql)
        self.assertNotIn("WHERE event_id='run1-3-9'", sql)

    def test_lab_can_use_one_existing_database(self):
        with tempfile.TemporaryDirectory(dir=os.path.dirname(__file__)) as directory:
            path = os.path.join(directory, 'config.ini')
            with open(path, 'w', encoding='utf-8') as handle:
                handle.write('[lab]\nprefix=lab_demo\ndatabases=demo\nuser_password=synthetic-value\n')
            value = lab.read_lab({'config_path': path})
        self.assertEqual(value['names']['databases'], ['demo'])

    def test_initial_rows_are_batched_and_identical(self):
        first = list(lab.seed_sql('lab_demo_a', 105, 64, 40))
        self.assertEqual(first, list(lab.seed_sql('lab_demo_a', 105, 64, 40)))
        self.assertEqual(len(first), 3)
        self.assertEqual(sum(stmt.count('1000000') for stmt in first), 105)

    def test_setup_writes_data_only_upstream_and_keeps_downstream_user_preparation(self):
        with tempfile.TemporaryDirectory(dir=os.path.dirname(__file__)) as directory:
            options = {'directory': directory, 'prefix': 'lab_demo', 'names': lab.names('lab_demo'),
                       'rows': 128, 'payload': 8, 'password': 'synthetic-secret'}
            config = {s: {'host': s, 'port': 4000, 'user': 'control', 'password': 'example'}
                      for s in ('source', 'target')}
            calls = []
            def sql(cfg, conn, statement, **kwargs):
                calls.append((conn['host'], statement))
                return conn['host'] + '-pd:2379' if 'CLUSTER_INFO' in statement else ''
            with mock.patch('tidb_cutover.lab_mode.run_sql', side_effect=sql), \
                 mock.patch('tidb_cutover.lab_mode.existing_feeds', return_value=['existing-feed'], create=True), \
                 mock.patch('builtins.print'):
                lab.setup(config, options)
            target = [stmt for host, stmt in calls if host == 'target']
            self.assertFalse(any(stmt.startswith(('CREATE DATABASE', 'CREATE TABLE', 'INSERT INTO')) for stmt in target))
            self.assertTrue(any(stmt.startswith('CREATE USER') for stmt in target))
            self.assertTrue(any(stmt.startswith('INSERT INTO') for host, stmt in calls if host == 'source'))

    def test_existing_feeds_are_only_queried_and_cover_test_tables(self):
        config = {'target': {'host': 'target', 'port': 4000}}
        options = {'names': lab.names('lab_demo')}
        api = mock.Mock()
        api.api.return_value = {'total': 1, 'items': [{'id': 'existing-feed'}]}
        api.feed.return_value = {'state': 'normal', 'sink_uri': 'mysql://u:masked@target:4000/',
                                 'config': {'enable_sync_point': True, 'filter': {'rules': ['lab_demo_*.*']}}}
        with mock.patch('tidb_cutover.lab_mode.load_options', return_value={'changefeeds': ['*']}), \
             mock.patch('tidb_cutover.lab_mode.Backend', return_value=api):
            self.assertEqual(lab.existing_feeds(config, options), ['existing-feed'])
        self.assertEqual(api.api.call_args[0], ('forward', 'changefeeds?state=all'))
        self.assertFalse(any('method' in call.kwargs and call.kwargs['method'] != 'GET' for call in api.api.call_args_list))

    def test_uncovered_existing_cdc_scope_fails_before_seeding(self):
        config = {'target': {'host': 'target', 'port': 4000}}
        api = mock.Mock()
        api.api.return_value = {'total': 1, 'items': [{'id': 'existing-feed'}]}
        api.feed.return_value = {'state': 'normal', 'sink_uri': 'mysql://u@target:4000/',
                                'config': {'enable_sync_point': True, 'filter': {'rules': ['other.*']}}}
        with mock.patch('tidb_cutover.lab_mode.load_options', return_value={'changefeeds': ['*']}), \
             mock.patch('tidb_cutover.lab_mode.Backend', return_value=api):
            with self.assertRaises(lab.LabError):
                lab.existing_feeds(config, {'names': lab.names('lab_demo')})

    def test_password_and_create_user_sql_are_not_command_arguments(self):
        config = {'mysql_binary': 'mysql'}
        conn = {'host': 'db', 'port': 4000, 'user': 'control', 'password': 'synthetic-secret'}
        process = mock.Mock()
        process.communicate.return_value = (b'', b'')
        process.returncode = 0
        with mock.patch('tidb_cutover.lab_mode.subprocess.Popen', return_value=process) as spawn:
            lab.run_sql(config, conn, "CREATE USER 'example'@'%' IDENTIFIED BY 'synthetic-secret'")
        args = spawn.call_args[0][0]
        self.assertNotIn('synthetic-secret', ' '.join(args))
        self.assertNotIn('CREATE USER', ' '.join(args))
        self.assertIn(b'CREATE USER', process.communicate.call_args[0][0])

    def test_equal_hashes_do_not_hide_ledger_mismatch(self):
        with tempfile.TemporaryDirectory(dir=os.path.dirname(__file__)) as directory:
            options = {'directory': directory, 'prefix': 'lab_demo', 'names': lab.names('lab_demo')}
            with mock.patch('tidb_cutover.lab_mode.require_manifest', return_value={}), \
                 mock.patch('tidb_cutover.lab_mode.stream_digest', return_value={'rows': 1, 'sha256': 'same'}), \
                 mock.patch('tidb_cutover.lab_mode.run_sql', return_value='777\t0\t0\t0\t0'), \
                 mock.patch('builtins.print'):
                with self.assertRaises(lab.LabError):
                    lab.compare({'source': {}, 'target': {}}, options)

    def test_dml_ledger_and_deletes_across_committed_transactions(self):
        db = sqlite3.connect(':memory:')
        self.addCleanup(db.close)
        db.create_function('REPEAT', 2, lambda s, n: s * n)
        for schema in ('lab_demo_a', 'lab_demo_b'):
            db.execute("ATTACH DATABASE ':memory:' AS " + schema)
            db.execute('CREATE TABLE %s.accounts(id INTEGER PRIMARY KEY,balance INTEGER,payload TEXT)' % schema)
            db.execute('CREATE TABLE %s.events(event_id TEXT PRIMARY KEY,origin TEXT,delta INTEGER)' % schema)
            db.execute('CREATE TABLE %s.churn(event_id TEXT PRIMARY KEY)' % schema)
            for stmt in lab.seed_sql(schema, 128, 8):
                db.execute(stmt)
        db.commit()
        for sequence in range(1, 7):
            schema = 'lab_demo_a' if sequence % 2 else 'lab_demo_b'
            sql = lab.transaction_sql(schema, 'test-run', 0, sequence, 'source')
            # Only transaction-start spelling differs for this standard-library DML check.
            db.executescript(sql.replace('START TRANSACTION;', 'BEGIN TRANSACTION;'))
        for schema in ('lab_demo_a', 'lab_demo_b'):
            self.assertEqual(db.execute('SELECT SUM(balance-1000000) FROM %s.accounts' % schema).fetchone()[0], 3)
            self.assertEqual(db.execute('SELECT COUNT(*) FROM %s.events' % schema).fetchone()[0], 3)
            self.assertEqual(db.execute('SELECT COUNT(*) FROM %s.churn' % schema).fetchone()[0], 1)


if __name__ == '__main__':
    unittest.main()
