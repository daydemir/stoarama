import copy
import unittest
import tempfile
import json
from pathlib import Path
import pathlib
import urllib.error
import http.client
import io
import socket
import sys
from types import SimpleNamespace
from unittest.mock import patch

sys.path.insert(0, str(Path(__file__).resolve().parents[3] / 'ops/jelly/finish'))
from cli_exec_guard import install_guard, guard_test_module
install_guard()

import prepare_keep28_plans as k


def setUpModule():
    guard_test_module()


def row(sid, kind, n, size=1, purged=False):
    return {'stream_id': sid, 'kind': kind, 'source_id': n, 'path': f'p/{n}.mp4', 'size_bytes': size, 'r2_purged': purged}


class Keep28PlanTests(unittest.TestCase):
    def admission(self, master=True):
        rows = [row(3, 'raw', 1), row(3, 'raw', 2)]
        post = dict(id=1442, plan_sha256='a'*64)
        detail = dict(post, label='k28-test', mode='dry_run', policy_current=True,
                      policy_sha256=k.POLICY_SHA, master_deletion_enabled=master,
                      allow_nas_only=False, approval_reason='', approved_until=None,
                      items=[dict(kind='raw', source_id=n) for n in (1, 2)],
                      results=[dict(ordinal=n, delete_ever_issued=False, state='leased') for n in (1, 2)])
        return post, detail, rows

    def test_admission_is_unarmed_independently_of_master_and_records_master(self):
        for master in (True, False):
            post, detail, rows = self.admission(master)
            receipts = []
            with patch.object(k, 'service', side_effect=[post, detail]) as service, patch('builtins.print'):
                k.submit('fixture', 'k28-test', rows, receipts, [], atomic=True)
            self.assertIs(receipts[0]['master_deletion_enabled'], master)
            self.assertEqual([c.args[1] for c in service.call_args_list], ['POST', 'GET'])

    def test_admitted_plan_contract_is_explicit_and_fail_closed(self):
        mutations = [
            lambda d: d.pop('master_deletion_enabled'),
            lambda d: d.update(master_deletion_enabled=1),
            lambda d: d.update(mode='enabled'),
            lambda d: d.update(id=99),
            lambda d: d.update(label='foreign'),
            lambda d: d.update(plan_sha256='b'*64),
            lambda d: d.update(policy_sha256='b'*64),
            lambda d: d.update(policy_current=False),
            lambda d: d.update(allow_nas_only=True),
            lambda d: d.update(approval_reason='previous approval'),
            lambda d: d['items'].append(d['items'][0]),
            lambda d: d['results'].pop(),
            lambda d: d['results'][0].update(ordinal=2),
            lambda d: d['results'][0].update(delete_ever_issued=True),
            lambda d: d['results'][0].update(delete_ever_issued=0),
            lambda d: d['results'][0].update(state='delete_issued'),
            lambda d: d['results'][0].update(state='deleted'),
        ]
        for mutation in mutations:
            post, detail, rows = self.admission()
            mutation(detail)
            with self.subTest(mutation=mutation), self.assertRaisesRegex(RuntimeError, 'reconcile its label'):
                k.validate_admission(post, detail, 'k28-test', rows)

    def test_summary_only_counts_recoverable_supply_without_admission_or_plan_files(self):
        rows = [row(3, 'raw', 1, size=10), row(3, 'collated', 2, size=100), row(3, 'raw', 3, size=1000, purged=True)]
        with tempfile.TemporaryDirectory() as out, \
             patch('sys.argv', ['prepare', '--stream', '3', '--summary-only', '--out', out]), \
             patch.object(k, 'candidates', return_value=rows), \
             patch.object(k, 'submit', side_effect=AssertionError('summary cannot admit')), patch('builtins.print'):
            k.main()
            summary = json.loads((Path(out) / 'summary.json').read_text())
            self.assertEqual((summary['recoverable_files'], summary['recoverable_bytes']), (2, 110))
            self.assertEqual((summary['candidate_files'], summary['candidate_bytes']), (3, 1110))
            self.assertEqual(summary['plans'], [])
            self.assertEqual([p.name for p in Path(out).iterdir()], ['summary.json'])

    def test_atomic_admission_never_splits_an_uncertain_proposal(self):
        with patch.object(k, 'service', side_effect=urllib.error.HTTPError('/plans', 409, 'conflict', {}, io.BytesIO(b'rejected'))) as call:
            with self.assertRaisesRegex(RuntimeError, 'atomic admission rejected'):
                k.submit('https://example.invalid', 'lookahead', [row(3, 'raw', 1), row(3, 'raw', 2)], [], [], atomic=True)
            self.assertEqual(call.call_count, 1)
    def test_exit_codes_mean_nothing_was_admitted_and_other_failures_stay_ambiguous(self):
        with patch('traceback.print_exc'):
            with patch.object(k, 'main', side_effect=k.ReadFailed('timeout')):
                self.assertEqual(k.entrypoint(), k.EXIT_READ_FAILED)
            with patch.object(k, 'service', side_effect=urllib.error.HTTPError('/plans', 409, 'conflict', {}, io.BytesIO(b'rejected'))), \
                 patch.object(k, 'main', side_effect=lambda: k.submit('https://example.invalid', 'x', [row(3, 'raw', 1)], [], [], atomic=True)):
                with self.assertRaisesRegex(RuntimeError, 'atomic admission rejected'):
                    k.entrypoint()
            with patch.object(k, 'service', side_effect=urllib.error.HTTPError('/plans', 502, 'bad gateway', {}, None)), \
                 patch.object(k, 'main', side_effect=lambda: k.submit('https://example.invalid', 'x', [row(3, 'raw', 1)], [], [], atomic=True)):
                with self.assertRaisesRegex(RuntimeError, 'admission not confirmed'):
                    k.entrypoint()

    def test_only_atomic_post_409_emits_durable_single_stream_rejection(self):
        for code in (409, 502):
            with tempfile.TemporaryDirectory() as out, \
                 patch('sys.argv', ['prepare', '--stream', '3', '--max-plans', '1', '--atomic-admission', '--submit', '--out', out]), \
                 patch.object(k, 'candidates', return_value=[row(3, 'raw', 1)]), \
                 patch.object(k, 'service', side_effect=urllib.error.HTTPError('/plans', code, 'conflict', {}, io.BytesIO(b'{"error":"protected identity"}'))) as post:
                if code == 409:
                    self.assertEqual(k.entrypoint(), k.EXIT_ADMISSION_REJECTED)
                    evidence = json.loads((Path(out) / 'admission-rejected.json').read_text())
                    self.assertEqual((evidence['http_status'], evidence['stream_id']), (409, 3))
                    self.assertIn('protected identity', evidence['reason'])
                    self.assertFalse((Path(out) / 'summary.json').exists())
                else:
                    with self.assertRaisesRegex(RuntimeError, 'admission not confirmed'):
                        k.entrypoint()
                    self.assertFalse((Path(out) / 'admission-rejected.json').exists())
                self.assertEqual(post.call_count, 1)

    def test_detail_get_conflict_does_not_mean_admission_was_rejected(self):
        with tempfile.TemporaryDirectory() as out, \
             patch('sys.argv', ['prepare', '--stream', '3', '--atomic-admission', '--submit', '--out', out]), \
             patch.object(k, 'candidates', return_value=[row(3, 'raw', 1)]), \
             patch.object(k, 'service', side_effect=[{'id': 1}, urllib.error.HTTPError('/plans/1', 409, 'conflict', {}, None)]):
            with self.assertRaises(urllib.error.HTTPError):
                k.entrypoint()
            self.assertFalse((Path(out) / 'admission-rejected.json').exists())

    def test_only_transient_sqlstates_are_read_failures(self):
        transient = ['ERROR:  57014: canceling statement due to statement timeout',
                     'FATAL:  57P01: terminating connection due to administrator command\nserver closed the connection unexpectedly',
                     'psql: error: connection to server at "db" failed: timeout expired',
                     'ERROR:  40001: could not serialize access']
        fatal = ['PANIC:  XX001: invalid page\nserver closed the connection unexpectedly',
                 'PANIC:  could not write to file\nserver closed the connection unexpectedly',
                 'ERROR:  57014: canceling statement\nERROR:  XX001: invalid page',
                 'ERROR:  42601: syntax error', 'ERROR:  XX000: internal error', 'something else']
        for text in transient:
            self.assertIsNotNone(k.transient_sql_failure(text), text)
        for text in fatal:
            self.assertIsNone(k.transient_sql_failure(text), text)

    def test_catalogue_timeout_is_a_read_failure(self):
        with patch('subprocess.run', side_effect=k.subprocess.TimeoutExpired('psql', 330)), patch.object(k, 'pg_env', return_value={}):
            with self.assertRaises(k.ReadFailed):
                k.query('SELECT 1', 'psql')
        failed = k.subprocess.CompletedProcess([], 1, b'', b'ERROR:  57014: canceling statement due to statement timeout')
        with patch('subprocess.run', return_value=failed), patch.object(k, 'pg_env', return_value={}):
            with self.assertRaises(k.ReadFailed):
                k.query('SELECT 1', 'psql')
        corrupt = k.subprocess.CompletedProcess([], 1, b'', b'ERROR:  XX001: invalid page in block 7 of relation base/1/2')
        with patch('subprocess.run', return_value=failed) as run, patch.object(k, 'pg_env', return_value={}), \
             patch.object(k.time, 'sleep') as sleep, self.assertRaises(k.ReadFailed):
            k.query('SELECT 1', 'psql')
        self.assertEqual((run.call_count, sleep.call_count), (1, 0))  # A statement timeout names a query to fix.
        mixed = k.subprocess.CompletedProcess([], 1, b'', b'ERROR:  57014: canceling statement\nFATAL:  57P01: terminating connection')
        with patch('subprocess.run', return_value=mixed) as run, patch.object(k, 'pg_env', return_value={}), \
             patch.object(k.time, 'sleep') as sleep, self.assertRaises(k.ReadFailed):
            k.query('SELECT 1', 'psql')
        self.assertEqual((run.call_count, sleep.call_count), (1, 0))
        with patch('subprocess.run', return_value=corrupt), patch.object(k, 'pg_env', return_value={}):
            with self.assertRaisesRegex(RuntimeError, 'query failed') as caught:
                k.query('SELECT 1', 'psql')
        self.assertNotIsInstance(caught.exception, k.ReadFailed)

    def test_a_dropped_catalogue_connection_is_retried_then_stops(self):
        dropped = k.subprocess.CompletedProcess([], 2, b'', b'server closed the connection unexpectedly\nSSL SYSCALL error: EOF detected')
        ok = k.subprocess.CompletedProcess([], 0, b'[1]', b'')
        with patch('subprocess.run', side_effect=[dropped, ok]) as run, patch.object(k, 'pg_env', return_value={}), \
             patch.object(k.time, 'sleep') as sleep:
            self.assertEqual(k.query('SELECT 1', 'psql'), [1])
        self.assertEqual((run.call_count, sleep.call_count), (2, 1))
        n = len(k.READ_RETRY_DELAYS)
        with patch('subprocess.run', return_value=dropped) as run, patch.object(k, 'pg_env', return_value={}), \
             patch.object(k.time, 'sleep') as sleep, self.assertRaises(k.ReadFailed):
            k.query('SELECT 1', 'psql')
        self.assertEqual((run.call_count, sleep.call_count), (n, n - 1))

    def test_service_get_retries_transport_failures_but_not_refusals(self):
        def err(code):
            return urllib.error.HTTPError('/x', code, 'x', {}, io.BytesIO(b''))
        # socket.timeout is the read timeout of 2026-12-02 (an OSError, not a TimeoutError, on Python 3.9).
        for failure in (socket.timeout('The read operation timed out'), ConnectionResetError(54, 'reset'),
                        urllib.error.URLError(ConnectionResetError(54, 'reset')), http.client.IncompleteRead(b''), err(502)):
            with self.subTest(failure=failure), patch.object(k, 'service', side_effect=[failure, {'ok': 1}]) as get, \
                 patch.object(k.time, 'sleep') as sleep:
                self.assertEqual(k.service_get('https://example.invalid', 'day-pilot'), {'ok': 1})
                self.assertEqual((get.call_count, sleep.call_count), (2, 1))
        n = len(k.READ_RETRY_DELAYS)
        with patch.object(k, 'service', side_effect=socket.timeout('t')) as get, patch.object(k.time, 'sleep') as sleep, \
             self.assertRaises(socket.timeout):
            k.service_get('https://example.invalid', 'day-pilot')
        self.assertEqual((get.call_count, sleep.call_count), (n, n - 1))
        for refusal in (err(404), err(409), ValueError('bad json')):
            with self.subTest(refusal=refusal), patch.object(k, 'service', side_effect=refusal) as get, \
                 patch.object(k.time, 'sleep') as sleep, self.assertRaises(type(refusal)):
                k.service_get('https://example.invalid', 'day-pilot')
            self.assertEqual((get.call_count, sleep.call_count), (1, 0))

    def test_preparer_requires_current_delivery_hold_check(self):
        with patch.object(k, 'query', return_value=[]) as query:
            k.stream_candidates(k.load_policy(k.POLICY_PATH)[3], 'stoarama', 'psql')
        self.assertIn("NOT delivery_nas_held(x.kind,x.source_id,x.path,x.sha256,x.size_bytes)", query.call_args.args[0])

    def test_policy_is_pinned_and_complete(self):
        policy = k.load_policy(k.POLICY_PATH)
        self.assertEqual(len(policy), 109)
        self.assertEqual(k.POLICY_SHA, 'bcc670a34024c2f8e2ba3df2566397f370d03e93ff33a7bb828c4b83eb123393')
        self.assertEqual(sum(1 for v in policy.values() if v['keep_everything']), 23)
        # Stream 3 is best14 2026-09-19 in Asia/Tokyo; the active window is
        # [best-3d, best+17d) = [2026-09-15T15:00Z, 2026-10-05T15:00Z).
        self.assertEqual(policy[3]['keep_start_utc'], '2026-09-15T15:00:00+00:00')
        self.assertEqual(policy[3]['keep_end_utc'], '2026-10-05T15:00:00+00:00')

    def test_keep_everything_streams_are_listed_against_their_window(self):
        # Their NAS copies outside the window leave against a live R2 copy, so
        # the preparer lists them like any other stream.
        policy = k.load_policy(k.POLICY_PATH)
        self.assertTrue(policy[78]['keep_everything'])
        with patch.object(k, 'stream_candidates', return_value=[]) as listed, \
                patch.object(k, 'admissible_candidates', return_value=[]):
            k.candidates(policy, {78}, 'stoarama', 'psql')
        listed.assert_called_once_with(policy[78], 'stoarama', 'psql')

    def test_policy_loader_rejects_drift_from_the_legacy_selection(self):
        raw = k.POLICY_PATH.read_bytes()
        rows = json.loads(raw)
        for name, mutate in (
            ('shorter window', lambda r: r[0].update(end_at='2026-10-04T15:00:00+00:00')),
            ('not a local midnight', lambda r: r[0].update(start_at='2026-09-15T00:00:00+00:00')),
            ('timezone drift', lambda r: r[0].update(timezone='Asia/Seoul')),
            ('widened past legacy', lambda r: r[0].update(start_at='2026-09-11T15:00:00+00:00', end_at='2026-10-09T15:00:00+00:00')),
        ):
            tampered = copy.deepcopy(rows)
            mutate(tampered)
            tmp = tempfile.TemporaryDirectory()
            self.addCleanup(tmp.cleanup)
            path = pathlib.Path(tmp.name) / 'p.json'
            path.write_bytes(json.dumps(tampered).encode())
            with self.assertRaises(SystemExit):
                k.load_policy(path)

    def test_batch_digest_matches_the_active_20_day_vector(self):
        plans = [{'id': 1388, 'plan_sha256': 'a4a8bc7137d732ec9bf68df6e823b7ce4527e7cb4a13afdd05b87bc544601ccc'}, {'id': 1389, 'plan_sha256': 'b' * 64}]
        self.assertEqual(k.batch_digest(k.POLICY_SHA, plans), 'a98f3220d7f8cf754d824b2e01bd9d96406fe470f568798519a2b47c68e2f1df')

    def test_batches_never_mix_streams_kinds_or_recovery_and_cap_items(self):
        rows = [row(3, 'raw', n) for n in range(1, 1202)] + [row(3, 'collated', 5000), row(3, 'raw', 6000, purged=True), row(4, 'raw', 7000)]
        plans = k.batches(rows, 'k28', 500, 0)
        self.assertEqual([l for l, _ in plans], ['k28-s3-col-0001', 'k28-s3-raw-0001', 'k28-s3-raw-0002', 'k28-s3-raw-0003', 'k28-s4-raw-0001', 'k28-s3-raw-nasonly-0001'])
        self.assertTrue(all(1 <= len(items) <= 500 for _, items in plans))
        for _, items in plans:
            self.assertEqual(len({(r['stream_id'], r['kind'], r['r2_purged']) for r in items}), 1)
        self.assertEqual(sum(len(i) for _, i in plans), len(rows))

    def test_default_plans_fill_up_to_20000_items_and_2_tb(self):
        # The item cap (20000) is what the plan-status payload can serve; the
        # byte cap is the server's 2 TB per-plan bound.
        self.assertEqual((k.MAX_PLAN_ITEMS, k.MAX_PLAN_BYTES), (20000, 2_000_000_000_000))
        plans = k.batches([row(3, 'raw', n, size=1) for n in range(1, 20002)], 'k28', k.MAX_PLAN_ITEMS, k.MAX_PLAN_BYTES)
        self.assertEqual([len(i) for _, i in plans], [20000, 1])
        # At 17 MB per clip 20000 items is only ~340 GB, so items bind first;
        # the 2 TB byte cap only binds for very large files (>=100 MB each).
        rows = [row(3, 'raw', n, size=17_000_000) for n in range(1, 20002)]
        plans = k.batches(rows, 'k28', k.MAX_PLAN_ITEMS, k.MAX_PLAN_BYTES)
        self.assertEqual([len(i) for _, i in plans], [20000, 1])
        plans = k.batches([row(3, 'raw', n, size=500_000_000) for n in range(1, 4003)], 'k28', k.MAX_PLAN_ITEMS, k.MAX_PLAN_BYTES)
        self.assertEqual([len(i) for _, i in plans], [4000, 2])
        self.assertTrue(all(sum(r['size_bytes'] for r in i) <= k.MAX_PLAN_BYTES for _, i in plans))
        self.assertTrue(all(len(i) <= k.MAX_PLAN_ITEMS for _, i in plans))

    def test_batch_digest_keeps_the_legacy_vector(self):
        # The digest algorithm is unchanged; the historic keep28 vector stays
        # exact as a cross-repo regression pin.
        plans = [{'id': 1388, 'plan_sha256': 'a4a8bc7137d732ec9bf68df6e823b7ce4527e7cb4a13afdd05b87bc544601ccc'}, {'id': 1389, 'plan_sha256': 'b' * 64}]
        self.assertEqual(k.batch_digest(k.LEGACY_POLICY_SHA, plans), 'f2e8d37dca0fcb75e902fc2a1e4271022dc8cc23b5f6f1d4cbca53b9be8e3328')

    def test_batch_manifests_group_by_stream_and_skip_nas_only(self):
        receipts = [{'id': n, 'label': 'k28-s%d-raw-%04d' % (s, n), 'stream_id': s, 'plan_sha256': '%064x' % n, 'items': 10, 'bytes': 100} for n, s in ((1, 3), (2, 3), (3, 4))]
        receipts.append({'id': 4, 'label': 'k28-s3-raw-nasonly-0001', 'stream_id': 3, 'plan_sha256': 'c' * 64, 'items': 1, 'bytes': 1})
        batches = k.batch_manifests(receipts, 'k28', 'stream')
        self.assertEqual([(b['name'], [p['id'] for p in b['plans']]) for b in batches], [('k28-s3', [1, 2]), ('k28-s4', [3])])
        self.assertEqual(batches[0]['batch_sha256'], k.batch_digest(k.POLICY_SHA, batches[0]['plans']))
        self.assertEqual(len(k.batch_manifests(receipts, 'k28', 'all')[0]['plans']), 3)

    def test_runner_timestamp_prefix_fits_immutable_labels(self):
        prefix = 'k28auto-20261111-120000'
        with tempfile.TemporaryDirectory() as out, \
             patch('sys.argv', ['prepare', '--label-prefix', prefix, '--out', out]), \
             patch.object(k, 'candidates', return_value=[row(3, 'raw', 1)]), \
             patch('builtins.print'):
            k.main()
            label = k.batches([row(3, 'raw', 1)], prefix, 10000, k.MAX_PLAN_BYTES)[0][0]
            self.assertTrue(k.LABEL.fullmatch(label))

    def test_byte_cap_for_pilot(self):
        plans = k.batches([row(3, 'raw', n, size=2_000_000_000) for n in range(1, 6)], 'k28', 500, 5_000_000_000)
        self.assertEqual([len(i) for _, i in plans], [2, 2, 1])

    def test_largest_files_fill_first_plan_independent_of_input_order(self):
        rows = [row(3, 'raw', 1, size=1), row(3, 'raw', 2, size=80),
                row(3, 'raw', 3, size=20), row(3, 'raw', 4, size=1)]
        for inputs in (rows, list(reversed(rows))):
            plans = k.batches(inputs, 'k28', 100, 100)
            self.assertEqual([[i['source_id'] for i in items] for _, items in plans], [[2, 3], [1, 4]])

    def test_plan_priority_uses_bytes_per_operation_and_recovery_present(self):
        rows = [row(3, 'raw', 1, size=10), row(3, 'collated', 2, size=100),
                row(4, 'raw', 3, size=1000, purged=True)]
        plans = k.batches(rows, 'k28', 100, 1000)
        self.assertEqual([p[0] for p in plans], ['k28-s3-col-0001', 'k28-s3-raw-0001', 'k28-s4-raw-nasonly-0001'])

    def test_stream_candidates_fences_hold_checks_after_indexed_stream_scope(self):
        with patch.object(k, 'query', return_value=[]) as query:
            k.stream_candidates(k.load_policy(k.POLICY_PATH)[3], 'stoarama', 'psql')
        sql = query.call_args.args[0]
        self.assertIn('raw AS MATERIALIZED', sql)
        self.assertIn('col AS MATERIALIZED', sql)
        self.assertIn('c.recording_id=r.id OFFSET 0', sql)
        self.assertIn('f.connection_id=13 AND f.clip_id=c.id OFFSET 0', sql)


def plaza(date, hhmmss='103000', folder='99991_asia_japan_tokyo_shinjuku9'):
    month, weekday = k.MONTHS[date.month - 1], k.WEEKDAYS[date.weekday()]
    return '%s/%s/%02d-%s/p_x_%04d_%s_W%d_%s_hour_%s.mp4' % (
        folder, month, date.day, weekday, date.year, month, (date.day - 1) // 7 + 1, weekday, hhmmss)


def clip(date, size=10, held=False, hhmmss='103000', folder='99991_asia_japan_tokyo_shinjuku9', cid=0,
         zone='Asia/Tokyo', seen='2026-11-01T00:00:00+00:00', gss_live=False, swap_held=None):
    start = k.datetime.datetime.combine(date, k.datetime.time(10, 30), k.zoneinfo.ZoneInfo(zone))
    end = start + k.datetime.timedelta(minutes=1)
    return [plaza(date, hhmmss, folder), start.isoformat(), end.isoformat(), held, size, cid, seen, gss_live,
            held if swap_held is None else swap_held]


SEOUL = '04_Asia_South_Korea_Seoul_Daechi_Station_Intersection'  # Stream 78 is Keep Everything.


class DayPlanTests(unittest.TestCase):
    def setUp(self):
        self.policy = k.load_policy(k.POLICY_PATH)
        self.folders = k.load_folders()
        self.d = k.datetime.date

    # The live window authority (0290) is the served Best-14 ledger widened by
    # three local days each end, and it is the only window: a fixture states the
    # ledger and the authority row the same load produces. Stream 3's ledger is
    # 2026-09-19..10-02 in Asia/Tokyo, so its keep days are 09-16..10-05 local.
    LEDGER = [k.datetime.date(2026, 9, 19) + k.datetime.timedelta(days=n) for n in range(14)]
    WINDOW = {'timezone': 'Asia/Tokyo', 'start_at': '2026-09-15T15:00:00+00:00',
              'end_at': '2026-10-05T15:00:00+00:00', 'keep_everything': False}
    # Stream 78 is Keep Everything; its Seoul ledger is 2026-08-27..09-09.
    LEDGER78 = [k.datetime.date(2026, 8, 27) + k.datetime.timedelta(days=n) for n in range(14)]
    WINDOW78 = {'timezone': 'Asia/Seoul', 'start_at': '2026-08-23T15:00:00+00:00',
                'end_at': '2026-09-12T15:00:00+00:00', 'keep_everything': True}

    def facts(self, *clips, claimed=(), held_dirs=(), gss=True, **extra):
        base = {'best14_loaded': True, 'ke_survivors_loaded': True,
                'best14': [d.isoformat() for d in self.LEDGER], 'window': dict(self.WINDOW), 'newly_protected_days': []}
        return dict(clips=list(clips), claimed=[list(x) for x in claimed], held_dirs=list(held_dirs),
                    **{**base, **extra}, keep20_active=True, keep_gss_loaded=gss)

    def units(self, w, facts, gss_held=None, ke_held=None):
        return k.day_units(w, self.folders, facts, gss_held, ke_held)[0]

    def test_units_are_outside_keep20_and_best14_and_unheld(self):
        out = self.d(2026, 9, 12)
        facts = self.facts(clip(out, 10), clip(out, 20, hhmmss='113000'), clip(out, -1, hhmmss='123000'),
                           clip(self.d(2026, 9, 15)), clip(self.d(2026, 9, 20)), clip(self.d(2026, 10, 6)),
                           clip(self.d(2026, 10, 8), 5), clip(self.d(2026, 10, 10), held=True))
        units = self.units(self.policy[3], facts)
        self.assertEqual([(u['local_date'], u['files'], u['bytes']) for u in units], [('2026-09-12', 2, 30), ('2026-10-08', 1, 5)])
        self.assertEqual(units[0]['relative_dir'], '99991_asia_japan_tokyo_shinjuku9/September/12-Saturday')
        # A non-Keep-Everything plaza day is a directory-mode unit: the permit
        # covers the day, so the unit names none. Its files and bytes are the
        # present NAS inventory of that day.
        self.assertNotIn('names', units[0])
        self.assertNotIn('names', units[1])
        for state in ('pending', 'permitted', 'deleted'):
            self.assertEqual(self.units(self.policy[3], self.facts(clip(out), claimed=[(units[0]['relative_dir'], '2026-09-12', state, None, '2026-11-02T00:00:00Z')])), [])
        self.assertEqual(self.units(self.policy[3], self.facts(clip(out), held_dirs=[units[0]['relative_dir']])), [])
        self.assertEqual(self.units(self.policy[3], dict(self.facts(clip(out)), keep20_active=False)), [])

    def test_a_collated_day_names_its_acknowledged_outputs(self):
        def out(date, part, size=100, held=False, folder='99991_asia_japan_tokyo_shinjuku9', present=True):
            raw = clip(date, folder=folder)
            directory, name = raw[0].rsplit('/', 1)
            name = name.replace('_hour_103000.mp4', '_hour_10_part_%02d_103000-104000.mp4' % part)
            return ['joined/' + directory + '/' + name, raw[1], raw[2], held, size, part, present]
        d = self.d(2026, 9, 12)
        units = self.units(self.policy[3], self.facts(collated=[out(d, 1), out(d, 2, 50), out(self.d(2026, 9, 20), 3)]))
        self.assertEqual([(u['relative_dir'], u['local_date'], u['files'], u['bytes']) for u in units],
                         [('joined/99991_asia_japan_tokyo_shinjuku9/September/12-Saturday', '2026-09-12', 2, 150)])
        self.assertEqual([n['size_bytes'] for n in units[0]['names']], [100, 50])
        # A held output keeps the whole day; another folder's or a nested path never qualifies.
        self.assertEqual(self.units(self.policy[3], self.facts(collated=[out(d, 1), out(d, 2, held=True)])), [])
        nested = out(d, 1)
        nested[0] = nested[0].replace('shinjuku9/', 'shinjuku9/x/')
        self.assertEqual(self.units(self.policy[3], self.facts(collated=[nested])), [])
        # An output not on the NAS is not named, but its hold still keeps the day.
        units = self.units(self.policy[3], self.facts(collated=[out(d, 1), out(d, 2, present=False)]))
        self.assertEqual([(u['files'], u['bytes']) for u in units], [(1, 100)])
        self.assertEqual(self.units(self.policy[3], self.facts(collated=[out(d, 1), out(d, 2, held=True, present=False)])), [])

    def test_added_padding_never_becomes_a_swap(self):
        day = self.d(2026, 9, 20)
        facts = self.facts(clip(day, 10, cid=1), swap_covered=[1],
                           newly_protected_days=[day.isoformat()])
        self.assertEqual(self.units(self.policy[3], facts), [])

    def test_a_keep20_day_is_a_swap_of_its_covered_clips(self):
        # Owner (Dec 1): keep-20 on the NAS should be stitched, "we dont need both".
        inside, best14, out = self.d(2026, 9, 20), self.d(2026, 10, 1), self.d(2026, 9, 12)
        facts = self.facts(clip(inside, 10, cid=1), clip(inside, 20, hhmmss='113000', cid=2),
                           clip(inside, 30, hhmmss='123000', cid=3),  # no stitched copy on the NAS: stays
                           clip(inside, 40, hhmmss='133000', cid=4, held=True),  # held: stays
                           clip(inside, -1, hhmmss='143000', cid=5),  # not on the NAS
                           clip(self.d(2026, 9, 21), 50, cid=6),  # nothing coverable: no unit
                           clip(best14, 60, cid=7),  # a Best-14 day swaps too
                           clip(out, 5, cid=8),  # outside: an ordinary directory-mode unit
                           swap_covered=[1, 2, 4, 5, 7, 8])
        units, excluded = k.day_units(self.policy[3], self.folders, facts)
        # Swaps come first: they run ahead of the other lanes (owner, Dec 2).
        self.assertEqual([(u['local_date'], u['files'], u['bytes'], [n['size_bytes'] for n in u.get('names', ())]) for u in units],
                         [('2026-09-20', 2, 30, [10, 20]), ('2026-10-01', 1, 60, [60]), ('2026-09-12', 1, 5, [])])
        # --swap-only prepares the swaps alone.
        self.assertEqual(k.day_units(self.policy[3], self.folders, facts, swap_only=True)[0], units[:2])
        units = [units[2], units[0], units[1]]
        counts = k.redundancy_counts(excluded)
        self.assertEqual((counts['swap_uncovered_files'], counts['swap_uncovered_bytes']), (2, 80))  # clips 3 and 6
        # The digest keeps its format: the unit line, then its names.
        text = k.day_digest([units[1]])
        self.assertEqual(text, k.hashlib.sha256(('%s\npolicy %s\nunit 3 2026-09-20 2 30 %s\nname 10 %s\nname 20 %s\n' % (
            k.DAY_DIGEST_TAG, k.POLICY_SHA, units[1]['relative_dir'], units[1]['names'][0]['name'],
            units[1]['names'][1]['name'])).encode()).hexdigest())
        # A swap names a clip by its own hold (0306), every other unit by the base
        # hold: a GSS source whose stitched copies all stay on the NAS swaps, and a
        # clip the swap hold keeps stays even when the base hold would release it.
        sw = self.facts(clip(inside, 10, cid=1, held=True, swap_held=False), clip(inside, 20, hhmmss='113000', cid=2, swap_held=True),
                        clip(out, 5, cid=8, held=True, swap_held=False), swap_covered=[1, 2, 8])
        self.assertEqual([(u['local_date'], [n['size_bytes'] for n in u.get('names', ())]) for u in k.day_units(self.policy[3], self.folders, sw)[0]],
                         [('2026-09-20', [10])])
        # A delivery path hold in the directory, or a claimed day, is never a swap.
        self.assertEqual([u['local_date'] for u in k.day_units(self.policy[3], self.folders, self.facts(
            *facts['clips'], swap_covered=facts['swap_covered'], held_dirs=[units[1]['relative_dir']]))[0]], ['2026-10-01', '2026-09-12'])
        self.assertEqual([u['local_date'] for u in k.day_units(self.policy[3], self.folders, self.facts(
            *facts['clips'], swap_covered=facts['swap_covered'], claimed=[(units[1]['relative_dir'], '2026-09-20', 'deleted', None, '')]))[0]],
            ['2026-10-01', '2026-09-12'])

    def test_swap_only_reads_hold_facts_only_near_the_window(self):
        # A swap pass is cheap: the per-clip hold reads run only near the window
        # (any other clip reads as held), and no collated output is read.
        sql = []
        with patch.object(k, 'query', side_effect=lambda q, psql: sql.append(q) or {'swap_halted': False}):
            self.assertEqual(k.day_stream_rows(self.policy[3], 'psql', True)['swap_covered'], {'swap_halted': False})
            k.day_stream_rows(self.policy[3], 'psql')
        swap, swap_covers, full, full_covers = sql
        self.assertIn("'swap_halted',nas_cleanup_day_swap_halted(13) IS NOT NULL", full)
        # A halted swap lane (0306) reads no coverage and plans no swap.
        halted = []
        with patch.object(k, 'query', side_effect=lambda q, psql: halted.append(q) or {'swap_halted': True}):
            self.assertEqual(k.day_stream_rows(self.policy[3], 'psql', True)['swap_covered'], [])
        self.assertEqual(len(halted), 1)
        # Swaps the runner paused after a stalled plan (--no-swaps): no coverage read either.
        paused = []
        with patch.object(k, 'query', side_effect=lambda q, psql: paused.append(q) or {'swap_halted': False}):
            self.assertEqual(k.day_stream_rows(self.policy[3], 'psql', False, True)['swap_covered'], [])
        self.assertEqual(len(paused), 1)
        # Coverage is its own statement, with its own statement timeout.
        self.assertEqual(swap_covers, full_covers)
        self.assertIn('nas_cleanup_day_swap_covers', swap_covers)
        self.assertNotIn('nas_cleanup_day_swap_covers', swap + full)
        self.assertIn("'collated','[]'::json", swap)
        self.assertNotIn('recording_collation_hours', swap)
        # Every clip carries its swap hold (0306), read only near the window.
        swap_held = "CASE WHEN c.clip_start_at<(SELECT end_at FROM nas_cleanup_day_window(3))+interval '3 days'"
        for q in (swap, full):
            self.assertIn(swap_held, q)
            self.assertIn('THEN nas_cleanup_day_swap_clip_held(c.id,false) ELSE true END', q)
        # A swap pass reads no base hold or GSS source: every clip is held for any other unit.
        self.assertNotIn('nas_cleanup_day_clip_held_base', swap)
        self.assertNotIn('nas_cleanup_day_gss_live', swap)
        self.assertIn('nas_cleanup_day_clip_held_base(c.id,false)', full)
        self.assertIn('EXISTS(SELECT 1 FROM nas_cleanup_day_gss_live(c.id))', full)
        self.assertIn('recording_collation_hours', full)


    def test_a_flat_directory_names_its_exact_media(self):
        # A flat recordings/<id> directory holds every day of its recording, so the
        # unit is names mode and lists exactly the inventoried media of its day.
        flat = 'recordings/898/continuous'
        start = k.datetime.datetime(2026, 9, 12, 10, 30, tzinfo=k.zoneinfo.ZoneInfo('Asia/Tokyo'))
        flat_clip = lambda stamp, size: [flat + '/%d.mp4' % int(stamp.timestamp()), stamp.isoformat(),
                                         (stamp + k.datetime.timedelta(minutes=1)).isoformat(), False, size, 0,
                                         '2026-11-01T00:00:00+00:00', False, True]
        a = start + k.datetime.timedelta(hours=1)
        b = k.datetime.datetime(2026, 9, 11, 10, 30, tzinfo=k.zoneinfo.ZoneInfo('Asia/Tokyo'))
        facts = self.facts(flat_clip(start, 10), flat_clip(a, 20), flat_clip(b, 5))
        w = dict(self.policy[3], stream_id=898)
        units = k.day_units(w, dict(self.folders, **{'recordings/898': 898}), facts)[0]
        self.assertEqual([(u['local_date'], u['files'], u['bytes']) for u in units], [('2026-09-11', 1, 5), ('2026-09-12', 2, 30)])
        self.assertEqual([n['size_bytes'] for n in units[0]['names']], [5])
        self.assertEqual([n['size_bytes'] for n in units[1]['names']], [10, 20])
        self.assertTrue(all(n['name'].endswith('.mp4') for n in units[1]['names']))

    def test_best14_ledger_days_are_never_planned(self):
        # The refusal uses the stream's actual Best-14 ledger days (0287), not the
        # pinned keep-20 derivation: production finding Nov 29 - for 12 streams
        # the derived set is about three weeks off, and 17251/17268 have Best-14
        # days 09-25..09-30 before a keep-20 start of 10-01.
        ledger = ['2026-09-25', '2026-09-26', '2026-09-27', '2026-09-28', '2026-09-29', '2026-09-30',
                  '2026-10-01', '2026-10-02', '2026-10-03', '2026-10-04', '2026-10-05', '2026-10-06',
                  '2026-10-07', '2026-10-08']
        self.assertFalse(k.day_outside_best14(self.d(2026, 10, 8), ledger))
        self.assertTrue(k.day_outside_best14(self.d(2026, 10, 9), ledger))
        # 2026-10-08 is outside keep 20 (ends 10-06) but in the ledger: never planned.
        w = self.policy[3]
        facts = self.facts(*[clip(d) for d in (self.d(2026, 9, 12), self.d(2026, 10, 8), self.d(2026, 10, 9))], best14=ledger)
        self.assertEqual(sorted(u['local_date'] for u in self.units(w, facts)), ['2026-09-12', '2026-10-09'])
        # An unloaded set refuses every day, so an unknown Best-14 never releases one.
        with self.assertRaisesRegex(SystemExit, 'Best-14 ledger days are not loaded'):
            self.units(w, self.facts(clip(self.d(2026, 9, 12)), best14_loaded=False))

    def test_keep_everything_needs_a_survivor_load_and_a_live_cover(self):
        w = self.policy[78]
        # The Keep Everything stream reads its own authority row and ledger.
        facts = self.facts(clip(self.d(2026, 9, 20), folder=SEOUL),
                          best14=[d.isoformat() for d in self.LEDGER78], window=dict(self.WINDOW78))
        with self.assertRaisesRegex(SystemExit, 'Keep Everything survivor load is not loaded'):
            self.units(w, dict(facts, ke_survivors_loaded=False))
        with self.assertRaisesRegex(SystemExit, 'a complete GSS roster is not loaded'):
            self.units(self.policy[3], self.facts(clip(self.d(2026, 9, 12)), gss=False))
        # A KE unit is names mode and names its media; a clip without a live
        # survivor refuses the unit.
        unit = self.units(w, facts, ke_held=set())
        self.assertEqual([u['local_date'] for u in unit], ['2026-09-20'])
        self.assertEqual([n['size_bytes'] for n in unit[0]['names']], [10])
        self.assertEqual(self.units(w, facts, ke_held=None), [])
        self.assertEqual(self.units(w, facts, ke_held={0}), [])

    def test_foreign_folders_yield_nothing(self):
        facts = self.facts(clip(self.d(2026, 10, 8), folder=SEOUL))
        self.assertEqual(self.units(self.policy[3], facts), [])

    def test_a_live_gss_source_is_held_unless_the_server_proves_its_outputs(self):
        # A clip flagged as a live or rollback GSS source is held; only the
        # server's live R2 proof releases it. No proof taken (None) holds every
        # such source, an answer that names the clip holds it, and an answer that
        # names none releases it.
        out = self.d(2026, 9, 12)
        facts = self.facts(clip(out, 10, cid=1), clip(out, 20, cid=2, hhmmss='113000', gss_live=True))
        self.assertEqual(self.units(self.policy[3], facts), [])
        self.assertEqual(self.units(self.policy[3], facts, gss_held=frozenset({2})), [])
        self.assertEqual([(u['local_date'], u['files'], u['bytes']) for u in self.units(self.policy[3], facts, gss_held=frozenset())],
                         [('2026-09-12', 2, 30)])
        # A day whose only GSS clip the server still holds stays out.
        other = self.d(2026, 10, 8)
        facts = self.facts(clip(other, 5, cid=3, gss_live=True))
        self.assertEqual(self.units(self.policy[3], facts, gss_held=frozenset({3})), [])

    def test_exact_ke_scope_uses_ke_proof_and_keeps_every_other_hold(self):
        day = self.d(2026, 10, 10)
        one = clip(day, 10, cid=1, folder=SEOUL, gss_live=True)
        two = clip(day, 20, cid=2, folder=SEOUL, hhmmss='113000')
        args = dict(window=self.WINDOW78, best14=[d.isoformat() for d in self.LEDGER78])
        # Empty scope: preserve the existing KE pre-filter behavior.
        self.assertEqual(self.units(self.policy[78], self.facts(one, **args), {1}, set()), [])
        # Exact scope requires base eligibility AND the server's KE proof.
        scoped = self.facts(one, ke_source_scope=[1], **args)
        units = self.units(self.policy[78], scoped, {1}, set())
        self.assertEqual([(u['files'], u['bytes']) for u in units], [(1, 10)])
        self.assertEqual(self.units(self.policy[78], scoped, {1}, {1}), [])
        held_one = list(one)
        held_one[3] = True
        self.assertEqual(self.units(self.policy[78], self.facts(held_one, ke_source_scope=[1], **args), {1}, set()), [])
        # An additional NAS-present clip is never included in the scoped day.
        self.assertEqual(self.units(self.policy[78], self.facts(one, two, ke_source_scope=[1], **args), {1}, set()), [])

    def test_the_gss_prefilter_holds_every_clip_on_any_failure(self):
        # A 5xx, transport error or malformed body holds every clip, so a
        # transient failure never plans a unit the server would refuse.
        err = urllib.error.HTTPError('/day-gss-held', 503, 'x', {}, io.BytesIO(b''))
        bad = lambda api, method, path, body=None: {'held': [999], 'released': []}
        for side_effect, want in ((err, {1, 2}), (urllib.error.URLError('x'), {1, 2}), (bad, {1, 2})):
            with patch.object(k, 'service', side_effect=[side_effect] if isinstance(side_effect, BaseException) else side_effect):
                self.assertEqual(k.day_gss_held('https://example.invalid', [1, 2]), want)
        # An empty request makes no call at all.
        with patch.object(k, 'service') as service:
            self.assertEqual(k.day_gss_held('https://example.invalid', []), set())
        self.assertFalse(service.called)

    def test_undated_catalogue_name_refuses_its_directory(self):
        out = self.d(2026, 9, 12)
        odd = clip(out)
        odd[0] = odd[0].rsplit('/', 1)[0] + '/renamed.mp4'
        self.assertEqual(self.units(self.policy[3], self.facts(clip(out), odd)), [])

    def test_plans_carry_checkable_totals_and_the_server_digest(self):
        unit = {'relative_dir': 'a/September/12-Saturday', 'local_date': '2026-09-12', 'stream_id': 3, 'files': 2, 'bytes': 300}
        # Golden digest shared with backend cleanupDayDigest.
        self.assertEqual(k.day_digest([unit]), '9116c84bd7061b32fa4560b4d0eeafafb47928ed9482772d4ae6d6e2cca5feb3')
        units = [dict(unit, local_date='2026-09-%02d' % n, files=n, bytes=10 * n) for n in range(1, 6)]
        plans = k.day_plans(units, 'kday', 2)
        self.assertEqual([p['label'] for p in plans], ['kday-s3-day-0001', 'kday-s3-day-0002', 'kday-s3-day-0003'])
        self.assertEqual([(p['files'], p['bytes']) for p in plans], [(3, 30), (7, 70), (5, 50)])
        self.assertTrue(all(p['plan_sha256'] == k.day_digest(p['units']) and p['policy_sha256'] == k.POLICY_SHA for p in plans))
        # The server reports a non-Keep-Everything unit's names as JSON null.
        detail = dict(id=9, label=plans[0]['label'], plan_sha256=plans[0]['plan_sha256'], mode='dry_run', policy_sha256=k.POLICY_SHA,
                      files=3, bytes=30, units=[dict(u, names=None, state='pending', receipts=[]) for u in plans[0]['units']])
        k.validate_day_admission(plans[0], dict(id=9, plan_sha256=plans[0]['plan_sha256']), detail)
        with self.assertRaises(RuntimeError):
            k.validate_day_admission(plans[0], dict(id=9, plan_sha256=plans[0]['plan_sha256']), dict(detail, files=4))

    def test_day_dates_match_server_and_client(self):
        tokyo = k.zoneinfo.ZoneInfo('Asia/Tokyo')
        self.assertEqual(k.day_file_date('recordings/366/continuous', '1789227000.mp4', tokyo), self.d(2026, 9, 13))
        self.assertEqual(k.day_file_date('recordings/366/77', '1789227000000.mp4', tokyo), self.d(2026, 9, 13))
        self.assertIsNone(k.day_file_date('recordings/366/77', '1789227000.mp4', tokyo))
        self.assertEqual(k.pg_timestamp('2026-09-12T01:30:00.5+00:00').microsecond, 500000)



class DayAdmissionReconcileTests(unittest.TestCase):
    """A 5xx or transport failure can follow a committed admission; read the label back first."""
    def setUp(self):
        unit = {'relative_dir': 'recordings/386/continuous', 'local_date': '2026-09-22', 'stream_id': 293, 'files': 2, 'bytes': 300}
        self.plan = k.day_plans([unit], 'kday-x', 1)[0]

    def err(self, code, body=b'{"error":"refused"}'):
        return urllib.error.HTTPError('/day-plans', code, 'x', {}, io.BytesIO(body))

    def admit(self, posts, reads):
        with patch.object(k, 'service', side_effect=posts) as post, patch.object(k, 'query', side_effect=reads) as read, \
             patch.object(k.time, 'sleep') as sleep:
            try:
                return k.day_admit('https://example.invalid', self.plan, 'psql'), post.call_count, read.call_count, sleep.call_count
            except RuntimeError as exc:
                return exc, post.call_count, read.call_count, sleep.call_count

    def test_committed_admission_behind_a_5xx_or_transport_failure_is_adopted(self):
        for failure in (self.err(502), self.err(504), urllib.error.URLError('reset'), TimeoutError(), ConnectionResetError(),
                        socket.timeout('The read operation timed out'), http.client.RemoteDisconnected('closed')):
            with self.subTest(failure=failure):
                self.assertEqual(self.admit([failure], [[[11, self.plan['plan_sha256']]]]), ((11, None), 1, 1, 0))

    def test_uncommitted_admission_is_retried_with_backoff(self):
        self.assertEqual(self.admit([self.err(502), self.err(503), {'id': 12}], [[], []]), ((12, None), 3, 2, 2))

    def test_conflict_after_our_own_in_flight_commit_is_adopted_not_a_rejection(self):
        self.assertEqual(self.admit([self.err(502), self.err(409)], [[], [[11, self.plan['plan_sha256']]]]), ((11, None), 2, 2, 1))

    def test_real_refusals_and_identity_mismatches_fail_safe(self):
        (pid, refusal), posts, reads, sleeps = self.admit([self.err(409)], [[]])
        self.assertEqual((pid, refusal.code, posts, reads, sleeps), (None, 409, 1, 1, 0))
        cases = {'refused for': ([self.err(400)], []), 'another digest': ([self.err(502)], [[[11, 'f' * 64]]]),
                 'could not be read back': ([self.err(409)], [k.ReadFailed('timeout')])}
        for message, (posts, reads) in cases.items():
            with self.subTest(message):
                exc, _, _, sleeps = self.admit(posts, reads)
                self.assertIn(message, str(exc))
                self.assertEqual(sleeps, 0)
        n = len(k.ADMISSION_RETRY_DELAYS)
        exc, posts, reads, sleeps = self.admit([self.err(502)] * n, [[]] * (n - 1) + [k.ReadFailed('timeout')])
        self.assertIn('not confirmed', str(exc))
        self.assertEqual((posts, reads, sleeps), (n, n, n - 1))

    def test_day_main_adopts_and_records_the_receipt(self):
        detail = dict(id=11, label=self.plan['label'], plan_sha256=self.plan['plan_sha256'], mode='dry_run', policy_sha256=k.POLICY_SHA,
                      files=2, bytes=300, units=[dict(u, state='pending', receipts=[]) for u in self.plan['units']])
        a = SimpleNamespace(max_units=5, max_bytes=10e9, out=None, stream=[293], psql='psql', swap_only=False, no_swaps=False, summary_only=False, max_plans=1,
                            label_prefix='kday-x', submit=True, api='https://example.invalid', r2prune=None, bucket='stoarama')
        with tempfile.TemporaryDirectory() as out, patch.object(k, 'load_folders', return_value={}), \
             patch.object(k, 'day_stream_rows', return_value={}), \
             patch.object(k, 'day_pilot_balance', return_value=(5, 10e9)), \
             patch.object(k, 'day_units', return_value=(self.plan['units'], {'files': 0, 'bytes': 0})), \
             patch.object(k, 'service', side_effect=[self.err(502), detail]), \
             patch.object(k, 'query', return_value=[[11, self.plan['plan_sha256']]]), patch('builtins.print'):
            a.out = out
            self.assertEqual(k.day_main(a, {293: {'keep_everything': False}}), 0)
            summary = json.loads((Path(out) / 'summary.json').read_text())
        self.assertEqual([x['id'] for x in summary['receipts']], [11])

    def test_the_selection_is_sized_from_the_servers_pilot_balance(self):
        # The server says 3 units / 100 bytes remain (0280); --max-units 5 is the
        # larger ceiling, so the server balance wins for units and the flags'
        # 100 bytes bound still caps bytes. A unit too large for what is left is
        # skipped, not a stop.
        a = SimpleNamespace(max_units=5, max_bytes=10e9, out=None, stream=[9], psql='psql', swap_only=False, no_swaps=False, summary_only=True, max_plans=0,
                            label_prefix='kday-x', submit=False, api='https://example.invalid', r2prune=None, bucket='stoarama')
        units = [{'relative_dir': 'a/x%d' % n, 'local_date': '2026-09-%02d' % (i + 1), 'stream_id': 9, 'files': 1, 'bytes': n,
                  'names': [{'name': 'p.mp4', 'size_bytes': n}]} for i, n in enumerate((1, 90, 10, 20, 30))]
        facts = dict(clips=[], claimed=[], held_dirs=[], keep20_active=True, keep_gss_loaded=True)
        with tempfile.TemporaryDirectory() as out, patch.object(k, 'load_folders', return_value={}), \
             patch.object(k, 'day_stream_rows', return_value=facts), patch('builtins.print'), \
             patch.object(k, 'day_pilot_balance', return_value=(3, 100)), \
             patch.object(k, 'day_units', return_value=(units, {'files': 0, 'bytes': 0})):
            a.out = out
            self.assertEqual(k.day_main(a, {9: {'keep_everything': False}}), 0)
            summary = json.loads((Path(out) / 'summary.json').read_text())
        # 1 + 90 = 91 <= 100; the 10, 20 and 30 then exceed what is left and are
        # skipped one by one, never a stop.
        self.assertEqual((summary['pilot_remaining_units'], summary['pilot_remaining_bytes']), (3, 100))
        self.assertEqual(summary['candidate_units'], 2)
        self.assertEqual([s['local_date'] for s in summary['skipped_oversized']], ['2026-09-03', '2026-09-04', '2026-09-05'])
        self.assertEqual((summary['max_units'], summary['max_bytes']), (3, 100))

    def test_the_preparers_own_bound_is_an_additional_min(self):
        # The server has plenty left; --max-units/--max-bytes stay the ceiling.
        a = SimpleNamespace(max_units=2, max_bytes=50, out=None, stream=[9], psql='psql', swap_only=False, no_swaps=False, summary_only=True, max_plans=0,
                            label_prefix='kday-x', submit=False, api='https://example.invalid', r2prune=None, bucket='stoarama')
        units = [{'relative_dir': 'a/x%d' % n, 'local_date': '2026-09-%02d' % n, 'stream_id': 9, 'files': 1, 'bytes': 10}
                 for n in range(1, 5)]
        facts = dict(clips=[], claimed=[], held_dirs=[], keep20_active=True, keep_gss_loaded=True)
        with tempfile.TemporaryDirectory() as out, patch.object(k, 'load_folders', return_value={}), \
             patch.object(k, 'day_stream_rows', return_value=facts), patch('builtins.print'), \
             patch.object(k, 'day_pilot_balance', return_value=(9, 10**12)), \
             patch.object(k, 'day_units', return_value=(units, {'files': 0, 'bytes': 0})):
            a.out = out
            self.assertEqual(k.day_main(a, {9: {'keep_everything': False}}), 0)
            summary = json.loads((Path(out) / 'summary.json').read_text())
        self.assertEqual(summary['candidate_units'], 2)
        self.assertEqual((summary['max_units'], summary['max_bytes']), (2, 50))

    def test_a_drained_server_balance_prepares_nothing(self):
        # Either side of the balance at zero means the pilot is spent: the run
        # lists what it may and admits no unit, never inventing its own numbers.
        a = SimpleNamespace(max_units=5, max_bytes=10e9, out=None, stream=[9], psql='psql', swap_only=False, no_swaps=False, summary_only=True, max_plans=0,
                            label_prefix='kday-x', submit=False, api='https://example.invalid', r2prune=None, bucket='stoarama')
        units = [{'relative_dir': 'a/x', 'local_date': '2026-09-01', 'stream_id': 9, 'files': 1, 'bytes': 10}]
        facts = dict(clips=[], claimed=[], held_dirs=[], keep20_active=True, keep_gss_loaded=True)
        for balance in ((0, 10**9), (5, 0)):
            with self.subTest(balance=balance), tempfile.TemporaryDirectory() as out:
                a.out = out
                with patch.object(k, 'load_folders', return_value={}), \
                     patch.object(k, 'day_stream_rows', return_value=facts), patch('builtins.print'), \
                     patch.object(k, 'day_pilot_balance', return_value=balance), \
                     patch.object(k, 'day_units', return_value=(units, {'files': 0, 'bytes': 0})):
                    self.assertEqual(k.day_main(a, {9: {'keep_everything': False}}), 0)
                    summary = json.loads((Path(out) / 'summary.json').read_text())
                self.assertEqual((summary['candidate_units'], summary['plans']), (0, []))

    def test_the_pilot_balance_endpoint_is_validated(self):
        with patch.object(k, 'service', return_value={'remaining_units': 2, 'remaining_bytes': 700}):
            self.assertEqual(k.day_pilot_balance('https://example.invalid'), (2, 700))
        for body in ({'remaining_units': 2}, {'remaining_units': 'lots', 'remaining_bytes': 7}, {'remaining_units': 2, 'remaining_bytes': -1}):
            with self.subTest(body=body), patch.object(k, 'service', return_value=body), \
                 self.assertRaisesRegex(RuntimeError, 'day pilot balance is invalid'):
                k.day_pilot_balance('https://example.invalid')

    def test_day_main_prepares_only_requested_lanes_under_the_trial_bound(self):
        a = SimpleNamespace(max_units=5, max_bytes=10e9, out=None, stream=[], psql='psql', swap_only=False, no_swaps=False, summary_only=True, max_plans=0,
                            label_prefix='kday-x', submit=False, api='https://example.invalid', r2prune=None, bucket='stoarama',
                            ke_day=False)
        policy = {5: {'keep_everything': True}, 9: {'keep_everything': False}, 6: {'keep_everything': False}}
        seen = []
        units = [{'relative_dir': 'a/x', 'local_date': '2026-09-%02d' % n, 'stream_id': 9, 'files': 1, 'bytes': 10}
                 for n in range(1, 9)]
        with tempfile.TemporaryDirectory() as out, patch.object(k, 'load_folders', return_value={}), \
             patch.object(k, 'day_stream_rows', side_effect=lambda w, psql, swap_only, no_swaps: w), patch('builtins.print'), \
             patch.object(k, 'day_pilot_balance', return_value=(5, 10e9)), \
             patch.object(k, 'day_units', side_effect=lambda w, f, facts, gss_held=None, ke_held=None, swap_only=False: seen.append(facts) or (units, {'files': 0, 'bytes': 0})):
            a.out = out
            self.assertEqual(k.day_main(a, policy), 0)
            # Keep Everything (5) is never read without --ke-day.
            self.assertEqual(seen, [policy[9], policy[6]])
            summary = json.loads((Path(out) / 'summary.json').read_text())
            self.assertEqual(summary['streams'], [5, 6, 9])
            self.assertEqual(summary['candidate_units'], 5)  # The trial bound keeps five units.
            # A Keep Everything stream needs --ke-day explicitly.
            a.stream = [5]
            with self.assertRaisesRegex(SystemExit, 'Keep Everything day units need --ke-day'):
                k.day_main(a, policy)
            # With it, a KE stream is read and prepared like any other.
            seen.clear()
            a.ke_day, a.stream = True, [5]
            self.assertEqual(k.day_main(a, policy), 0)
            self.assertEqual(seen, [policy[5]])



    def test_r2_listing_lists_only_the_wanted_roots(self):
        with tempfile.TemporaryDirectory() as out:
            path = Path(out) / 'listing.tsv'
            def run(argv, **kw):
                self.assertEqual(argv[argv.index('--out') + 1], str(path))
                self.assertEqual([argv[i + 1] for i, x in enumerate(argv) if x == '--prefix'], ['joined/g/objects/', 'managed/a/b/'])
                path.write_text('managed/a/b/c/1.mp4\t10\t"e"\t1\nmanaged/a/b/c/2.mp4\t5\t"e"\t1\njoined/g/objects/x.mp4\t9\t"e"\t1\n')
            with patch.object(k.subprocess, 'run', side_effect=run):
                sizes = k.r2_listing('r2prune', path)({'managed/a/b/c/1.mp4', 'joined/g/objects/x.mp4'})
        self.assertEqual(sizes, {'managed/a/b/c/1.mp4': 10, 'joined/g/objects/x.mp4': 9})


if __name__ == '__main__':
    unittest.main()
