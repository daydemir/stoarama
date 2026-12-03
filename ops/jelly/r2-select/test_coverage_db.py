"""Credential argv regression; synthetic credentials only."""
import importlib.util
import json
import os
import subprocess
import unittest
from pathlib import Path
from unittest.mock import patch

spec = importlib.util.spec_from_file_location('r2_coverage_db', Path(__file__).with_name('coverage.py'))
cov = importlib.util.module_from_spec(spec)
spec.loader.exec_module(cov)


class QueryDBTest(unittest.TestCase):
    def test_credential_only_in_libpq_environment(self):
        dsn = 'postgresql://fixture:fake%40secret@db.example.invalid:5433/catalog%5Fdb?sslmode=require'
        with patch.dict(os.environ, {'DATABASE_URL': dsn, 'PGHOST': 'wrong', 'EXTRA_SECRET': 'not-for-psql'}, clear=True), \
                patch.object(cov.subprocess, 'run', return_value=subprocess.CompletedProcess([], 0, json.dumps({'streams': []}), '')) as run:
            self.assertEqual(cov.query_db('SELECT 1'), {'streams': []})
        args, kwargs = run.call_args
        self.assertEqual(args[0], ['/opt/homebrew/opt/postgresql@17/bin/psql', '-X', '-qAt', '-v', 'ON_ERROR_STOP=1'])
        self.assertNotIn(dsn, args[0])
        env = kwargs['env']
        self.assertEqual(env['PGPASSWORD'], 'fake@secret')
        self.assertEqual(env['PGHOST'], 'db.example.invalid')
        self.assertEqual(env['PGPORT'], '5433')
        self.assertEqual(env['PGUSER'], 'fixture')
        self.assertEqual(env['PGDATABASE'], 'catalog_db')
        self.assertIn('default_transaction_read_only=on', env['PGOPTIONS'])
        self.assertNotIn('DATABASE_URL', env)
        self.assertNotIn('EXTRA_SECRET', env)

    def test_bad_configuration_fails_before_subprocess(self):
        with patch.dict(os.environ, {'DATABASE_URL': 'not-a-dsn'}, clear=True), patch.object(cov.subprocess, 'run') as run:
            with self.assertRaisesRegex(SystemExit, 'configuration invalid'):
                cov.query_db('SELECT 1')
            run.assert_not_called()

    def test_libpq_error_is_sanitized(self):
        dsn = 'postgresql://fixture:fake-secret@db.example.invalid/db'
        with patch.dict(os.environ, {'DATABASE_URL': dsn}, clear=True), \
                patch.object(cov.subprocess, 'run', return_value=subprocess.CompletedProcess([], 2, '', dsn)):
            with self.assertRaises(SystemExit) as exc:
                cov.query_db('SELECT 1')
            self.assertEqual(str(exc.exception), 'Read-only coverage query failed (psql exit 2)')


if __name__ == '__main__':
    unittest.main()
