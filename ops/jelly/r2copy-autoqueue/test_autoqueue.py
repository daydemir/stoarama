# /usr/bin/python3 -B ops/jelly/r2copy-autoqueue/test_autoqueue.py
# Offline unit tests for the hardened raw feeder. Every DB/subprocess/network
# boundary is mocked; nothing here reads production, starts a service or
# writes outside a temporary directory.
import hashlib
import importlib.util
import json
import os
from pathlib import Path
import tempfile
import time
import unittest
import unittest.mock

HERE = Path(__file__).resolve().parent
spec = importlib.util.spec_from_file_location('autoqueue', HERE / 'autoqueue.py')
aq = importlib.util.module_from_spec(spec)
spec.loader.exec_module(aq)

# Synthetic local identity: never a real host, login or password.
DB_URL = 'postgresql://nas_reader_test:fixture-only@db.example.invalid:5432/stoarama?sslmode=require'
DB_HOST, DB_PORT, DB_NAME, DB_LOGIN = 'db.example.invalid', 5432, 'stoarama', 'nas_reader_test'
DB_TUPLE_SHA256 = hashlib.sha256(json.dumps(
    [DB_HOST, DB_PORT, DB_NAME, DB_LOGIN], separators=(',', ':')).encode()).hexdigest()
DB_LOGIN_SHA256 = hashlib.sha256(DB_LOGIN.encode()).hexdigest()

BINDING = {
    'schema': 'stoarama.feeder-epoch.v1',
    'commit': 'a' * 40,
    'cli_sha256': 'b' * 64,
    'canary_sha256': aq.CANARY_SHA256,
    'canary_terminal': {'custody_keys_sha256': aq.CANARY_SHA256,
                        'custody_identity_sha256': aq.CANARY_IDENTITY_SHA256,
                        'retirement_provenance_sha256': aq.CANARY_RETIREMENT_SHA256,
                        'receipts': [aq.CANARY_RECEIPT_SHA256]},
    'guard_digest': 'c' * 64,
    'guard_count': 3,
    'boot': 'boot-1',
    'client_version': 'r2-copy-v8-serve-check',
    'workers': 6,
    'pg_start': '2026-12-06T00:00:00Z',
    'migrations': ['0193', '0338'],
    'freeze': [{'singleton': True, 'frozen': True, 'current_etag': 'e' * 32,
                'generation': 'd' * 32}],
    'fence_rows': [{'singleton': True, 'bucket': 'stoarama',
                    'endpoint_sha256': '71784a873220' + '0' * 52}],
    'fence_drained': '71784a873220:true',
    'local_mismatch': 0,
    'pin': 'd' * 32,
    'window_authority': {'load_id': 2, 'count': 60, 'sha256': 'a' * 64},
    'db_identity_sha256': DB_TUPLE_SHA256,
    'session_user_sha256': DB_LOGIN_SHA256,
}
CANARY = ['managed/acct-47/cam/a.mp4', 'joined/nightly-collation-v2/objects/' + 'e' * 64 + '.mp4']


def item(source_id, path, size=1000):
    return {
        'kind': 'raw', 'source_id': source_id, 'recording_id': source_id + 1, 'stream_id': 7,
        'bucket': 'stoarama', 'object_key': path, 'relative_path': path, 'size_bytes': size,
        'sha256': 'f' * 64, 'start_at': '2026-07-23T14:13:14.123456Z',
        'end_at': '2026-07-23T15:13:14.123456Z',
    }


def guard(**over):
    base = {
        'at': '2026-12-06T07:00:00.000000+00:00',
        'pg_start': BINDING['pg_start'],
        'migrations': BINDING['migrations'],
        'pin': BINDING['pin'],
        'window_authority': dict(BINDING['window_authority']),
        'freeze': list(BINDING['freeze']),
        'fence_rows': list(BINDING['fence_rows']),
        'fence_drained': BINDING['fence_drained'],
        'v3': dict(aq.V3_TERMINAL),
        'v3_evidence': {'custody_keys_sha256': aq.CANARY_SHA256,
                        'custody_identity_sha256': aq.CANARY_IDENTITY_SHA256,
                        'retirement_provenance_sha256': aq.CANARY_RETIREMENT_SHA256,
                        'receipts': [aq.CANARY_RECEIPT_SHA256]},
        'canary_left_r2': aq.CANARY_COUNT,
        'canary_reservations': 0,
        'open': dict(plans=0, batches=0, issued=0, permits=0, restore=0, writers=0,
                     selected=0, day_plans=0, inventory=0),
        'blocked': {'count': 3, 'digest': 'c' * 64},
        'new_blocked': 0,
        'queue_active': {'count': 1, 'bytes': 10_000},
        'canary_queued': 0,
        'workers': 6,
        'storage': {'boot': 'boot-1', 'version': 'r2-copy-v8-serve-check',
                    'storage_version': 'r2-copy-v8-serve-check',
                    'free': 4_000_000_000_000,
                    'budget_at': '2026-12-06T06:59:40+00:00',
                    'host_at': '2026-12-06T06:59:50+00:00',
                    'reported_at': '2026-12-06T06:59:30+00:00',
                    'local_at': '2026-12-06T06:59:20+00:00',
                    'host_age': 10, 'budget_age': 20, 'reported_age': 30,
                    'local_mismatch': 0, 'local_age': 40},
    }
    base.update(over)
    return base


class Base(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.dir = Path(self.tmp.name)
        self.addCleanup(self.tmp.cleanup)
        self.env = self.dir / 'recording-supervisor.env'
        self.env.write_text('export DATABASE_URL="%s"\n' % DB_URL)
        send_env = unittest.mock.patch.dict(os.environ, {'DATABASE_URL': DB_URL})
        send_env.start()
        self.addCleanup(send_env.stop)
        self.durable = self.dir / 'q-durable.sh'
        self.durable.write_bytes(b'#!/bin/sh\nexec q-readonly-env.py "$@"\n')
        self.reader = self.dir / 'q-readonly-env.py'
        self.reader.write_bytes(b'# reviewed reader fixture\n')
        patches = {
            'D': str(self.dir),
            'CANARY_SHA256': aq.CANARY_SHA256,
            'KEEP_RAW_HOURS': str(self.dir / 'keep-raw-hours.tsv'),
            'HEALTHZ_URL': 'https://example.invalid/healthz',
            'DB_ENV': str(self.env),
            'Q_DURABLE': str(self.durable),
            'Q_READONLY_ENV': str(self.reader),
            'Q_DURABLE_SHA256': hashlib.sha256(self.durable.read_bytes()).hexdigest(),
            'Q_READONLY_ENV_SHA256': hashlib.sha256(self.reader.read_bytes()).hexdigest(),
        }
        for name, value in patches.items():
            patch = unittest.mock.patch.object(aq, name, value)
            patch.start()
            self.addCleanup(patch.stop)
        (self.dir / 'keep-raw-hours.tsv').write_text(
            'stream_id\tlocal_date\tdelivery_hour\n7\t2026-07-23\t7\n')
        self.keys = CANARY

    def binding_source(self):
        data = json.loads(json.dumps(BINDING))
        data['q_durable_sha256'] = aq.Q_DURABLE_SHA256
        data['q_readonly_env_sha256'] = aq.Q_READONLY_ENV_SHA256
        return data

    def binding(self):
        return aq.validate_binding(self.binding_source())

    def write_binding(self, **over):
        data = self.binding_source()
        data.update(over)
        (self.dir / aq.BINDING_NAME).write_text(json.dumps(data, indent=1))

    def binding_file(self):
        self.write_binding()
        return aq.load_binding()


class SqlContract(Base):
    def sql(self, limit=10):
        with unittest.mock.patch.object(aq, 'skipped', return_value={11, 12}), \
             unittest.mock.patch.object(aq, 'keep_raw_hours',
                                        return_value="(7,date '2026-07-23',14)"):
            return aq.candidates_sql(limit, aq.canary_sql(self.keys))

    def test_effective_window_is_the_sole_authority(self):
        sql = self.sql()
        self.assertNotIn('nas_media_keep20_windows', sql)
        self.assertIn('JOIN nas_media_keep20_effective_windows w ON w.stream_id=r.stream_id', sql)
        self.assertIn("c.clip_start_at<w.end_at_effective AND c.clip_end_at>w.start_at_effective", sql)
        self.assertIn('c.clip_end_at>c.clip_start_at', sql)
        self.assertIn('w.end_at_effective first_end', sql)

    def test_canary_keys_are_an_explicit_not_in_veto(self):
        sql = self.sql()
        self.assertIn("c.object_key NOT IN (", sql)
        for key in self.keys:
            self.assertIn("'" + key + "'", sql)

    def test_timestamps_are_utc_microseconds_not_milliseconds(self):
        sql = self.sql()
        self.assertEqual(sql.count('HH24:MI:SS.US"Z"'), 2)
        self.assertNotIn('HH24:MI:SS.MS"Z"', sql)

    def test_only_the_eleven_item_fields_are_emitted(self):
        sql = self.sql()
        emitted = sql[sql.index('jsonb_build_object('):sql.index("ORDER BY x.first_end")]
        for field in aq.ITEM_FIELDS:
            self.assertIn("'" + field + "',", emitted)
        self.assertEqual(emitted.count("'"), 2 * len(aq.ITEM_FIELDS))
        self.assertEqual(len(aq.ITEM_FIELDS), 11)
        self.assertNotIn('first_end', emitted.split('ORDER BY')[0])

    def test_skip_and_order_and_identity_filters_survive(self):
        sql = self.sql()
        self.assertIn('c.id NOT IN (11,12)', sql)
        self.assertIn('ORDER BY first_end, c.id LIMIT 10', sql)
        self.assertIn('r.account_id=47', sql)
        self.assertIn("c.bucket='stoarama' AND c.purged_at IS NULL", sql)
        self.assertIn("f.state='present'", sql)
        self.assertIn("q.kind='raw' AND q.source_id=c.id", sql)

    def test_local_timezone_stitched_exemption_and_keep_list_untouched(self):
        sql = self.sql()
        self.assertIn("AT TIME ZONE w.timezone", sql)
        self.assertIn('BETWEEN 8 AND 19', sql)
        self.assertIn("interval '1 millisecond'", sql)
        self.assertIn("NOT EXISTS(SELECT 1 FROM (VALUES (7,date '2026-07-23',14))", sql)

    def test_left_r2_keys_never_requeue_and_null_is_not_a_bypass(self):
        self.assertIn('coalesce(ke_v3_key_left_r2(c.object_key),true)=false', self.sql())

    def test_native_copy_scope_does_not_change_ke_or_retirement_vetoes(self):
        # Effective windows govern edges only; native copy (not general
        # delivery or stitching) still includes KE and retains left-R2.
        sql = self.sql()
        self.assertNotIn('keep_everything', sql)
        self.assertNotIn('blocked_reason', sql)
        self.assertEqual(sql.count('ke_v3_'), 1)


class Manifest(Base):
    def test_canary_in_manifest_is_refused(self):
        rows = [item(1, CANARY[0])]
        with self.assertRaises(aq.Halt) as caught:
            aq.assert_manifest(rows, self.keys)
        self.assertEqual(caught.exception.code, 'canary_in_manifest')

    def test_extra_or_missing_field_is_refused(self):
        row = item(1, 'managed/acct-47/cam/ok.mp4')
        row['first_end'] = '2026-07-23T15:00:00Z'
        with self.assertRaises(aq.Halt) as caught:
            aq.assert_manifest([row], self.keys)
        self.assertEqual(caught.exception.code, 'manifest_field_mismatch')

    def test_millisecond_timestamp_is_refused(self):
        row = item(1, 'managed/acct-47/cam/ok.mp4')
        row['start_at'] = '2026-07-23T14:13:14.123Z'
        with self.assertRaises(aq.Halt) as caught:
            aq.assert_manifest([row], self.keys)
        self.assertEqual(caught.exception.code, 'manifest_time_mismatch')

    def test_well_formed_manifest_passes(self):
        aq.assert_manifest([item(1, 'managed/acct-47/cam/ok.mp4')], self.keys)


class Guard(Base):
    def test_clean_guard_passes(self):
        aq.check_guard(guard(), self.binding())

    def test_each_terminal_v3_counter_is_exact_and_typed(self):
        for name, expected in aq.V3_TERMINAL.items():
            for bad in (expected - 1, expected + 1, True, str(expected), float(expected),
                        None):
                with self.subTest(name=name, bad=bad):
                    body = guard()
                    body['v3'] = dict(aq.V3_TERMINAL)
                    body['v3'][name] = bad
                    with self.assertRaises(aq.Halt) as caught:
                        aq.check_guard(body, self.binding())
                    self.assertEqual(caught.exception.code, 'v3_state_drift')

    def test_extra_or_missing_v3_counter_blocks(self):
        body = guard()
        body['v3'] = dict(aq.V3_TERMINAL, extra=0)
        with self.assertRaises(aq.Halt) as caught:
            aq.check_guard(body, self.binding())
        self.assertEqual(caught.exception.code, 'v3_state_drift')
        body = guard()
        del body['v3']['unresolved']
        with self.assertRaises(aq.Halt) as caught:
            aq.check_guard(body, self.binding())
        self.assertEqual(caught.exception.code, 'v3_state_drift')

    def test_sum_preserving_count_substitution_blocks(self):
        # The sealed terminal set is 80 absent rows and no waiver. A swap that
        # keeps the resolved total at 80 still names a different terminal state.
        body = guard()
        body['v3'] = dict(aq.V3_TERMINAL, absent=79, waivers=1)
        with self.assertRaises(aq.Halt) as caught:
            aq.check_guard(body, self.binding())
        self.assertEqual(caught.exception.code, 'v3_state_drift')

    def test_extra_global_retirement_blocks_even_with_matching_receipt_count(self):
        for name in ('custody', 'attempts', 'absent'):
            with self.subTest(name=name):
                body = guard()
                body['v3'] = dict(aq.V3_TERMINAL, **{name: aq.CANARY_COUNT + 1})
                with self.assertRaises(aq.Halt) as caught:
                    aq.check_guard(body, self.binding())
                self.assertEqual(caught.exception.code, 'v3_state_drift')

    def test_same_count_identity_or_provenance_drift_blocks(self):
        for name in ('custody_keys_sha256', 'custody_identity_sha256',
                     'retirement_provenance_sha256'):
            with self.subTest(name=name):
                body = guard()
                body['v3_evidence'][name] = '0' * 64
                with self.assertRaises(aq.Halt) as caught:
                    aq.check_guard(body, self.binding())
                self.assertEqual(caught.exception.code, 'v3_evidence_drift')

    def test_same_count_receipt_set_drift_blocks(self):
        for receipts in ([], ['0' * 64], [aq.CANARY_RECEIPT_SHA256, '0' * 64],
                         aq.CANARY_RECEIPT_SHA256, [1], [aq.CANARY_RECEIPT_SHA256, 1]):
            with self.subTest(receipts=receipts):
                body = guard()
                body['v3_evidence']['receipts'] = receipts
                with self.assertRaises(aq.Halt) as caught:
                    aq.check_guard(body, self.binding())
                self.assertEqual(caught.exception.code, 'v3_evidence_drift')

    def test_missing_or_extra_evidence_field_blocks(self):
        body = guard()
        del body['v3_evidence']['receipts']
        with self.assertRaises(aq.Halt) as caught:
            aq.check_guard(body, self.binding())
        self.assertEqual(caught.exception.code, 'v3_evidence_drift')
        body = guard()
        body['v3_evidence']['extra'] = '0' * 64
        with self.assertRaises(aq.Halt) as caught:
            aq.check_guard(body, self.binding())
        self.assertEqual(caught.exception.code, 'v3_evidence_drift')
        for bad in (None, [], 'x', 0):
            with self.subTest(bad=bad):
                body = guard()
                body['v3_evidence'] = bad
                with self.assertRaises(aq.Halt) as caught:
                    aq.check_guard(body, self.binding())
                self.assertIn(caught.exception.code, ('guard_incomplete', 'v3_evidence_drift'))

    def test_left_r2_must_be_the_exact_sealed_count(self):
        for bad in (aq.CANARY_COUNT - 1, aq.CANARY_COUNT + 1, 0, True, None):
            with self.subTest(bad=bad):
                with self.assertRaises(aq.Halt) as caught:
                    aq.check_guard(guard(canary_left_r2=bad), self.binding())
                self.assertEqual(caught.exception.code, 'canary_left_r2')

    def test_r2_survivor_reservation_on_a_canary_key_blocks(self):
        for bad in (1, 2, True, '0', None):
            with self.subTest(bad=bad):
                with self.assertRaises(aq.Halt) as caught:
                    aq.check_guard(guard(canary_reservations=bad), self.binding())
                self.assertEqual(caught.exception.code, 'canary_reserved')

    def test_each_open_authority_blocks(self):
        for name in ('plans', 'batches', 'issued', 'permits', 'restore', 'writers', 'selected'):
            with self.subTest(name=name):
                body = guard()
                body['open'][name] = 1
                with self.assertRaises(aq.Halt) as caught:
                    aq.check_guard(body, self.binding())
                self.assertEqual(caught.exception.code, 'authority_open')

    def test_guard_digest_drift_blocks(self):
        body = guard()
        body['blocked'] = {'count': 3, 'digest': '0' * 64}
        with self.assertRaises(aq.Halt) as caught:
            aq.check_guard(body, self.binding())
        self.assertEqual(caught.exception.code, 'guard_drift')

    def test_guard_count_drift_blocks(self):
        body = guard()
        body['blocked'] = {'count': 4, 'digest': 'c' * 64}
        with self.assertRaises(aq.Halt) as caught:
            aq.check_guard(body, self.binding())
        self.assertEqual(caught.exception.code, 'guard_drift')

    def test_new_blocked_row_blocks(self):
        body = guard(new_blocked=1)
        with self.assertRaises(aq.Halt) as caught:
            aq.check_guard(body, self.binding())
        self.assertEqual(caught.exception.code, 'blocked_growth')

    def test_worker_count_drift_blocks(self):
        body = guard(workers=16)
        with self.assertRaises(aq.Halt) as caught:
            aq.check_guard(body, self.binding())
        self.assertEqual(caught.exception.code, 'workers_drift')

    def test_migration_drift_blocks(self):
        body = guard(migrations=['0193'])
        with self.assertRaises(aq.Halt) as caught:
            aq.check_guard(body, self.binding())
        self.assertEqual(caught.exception.code, 'migrations_drift')

    def test_boot_client_version_and_storage_binding_drift_block(self):
        for key, value, code in (('boot', 'boot-2', 'boot_drift'),
                                 ('version', 'r2-copy-v5', 'client_version_drift'),
                                 ('storage_version', '', 'storage_binding')):
            with self.subTest(key=key):
                body = guard()
                body['storage'][key] = value
                with self.assertRaises(aq.Halt) as caught:
                    aq.check_guard(body, self.binding())
                self.assertEqual(caught.exception.code, code)

    def test_age_bounds_are_inclusive_0_to_179(self):
        for name in ('budget_age', 'host_age', 'reported_age', 'local_age'):
            for age, ok in ((0, True), (179, True), (180, False), (-1, False), (None, False)):
                with self.subTest(name=name, age=age):
                    body = guard()
                    body['storage'][name] = age
                    if ok:
                        aq.check_guard(body, self.binding())
                    else:
                        with self.assertRaises(aq.Halt) as caught:
                            aq.check_guard(body, self.binding())
                        self.assertEqual(caught.exception.code, name)

    def test_local_mismatch_and_missing_free_block(self):
        body = guard()
        body['storage']['local_mismatch'] = 1
        with self.assertRaises(aq.Halt) as caught:
            aq.check_guard(body, self.binding())
        self.assertEqual(caught.exception.code, 'local_mismatch')
        body = guard()
        body['storage']['free'] = None
        with self.assertRaises(aq.Halt) as caught:
            aq.check_guard(body, self.binding())
        self.assertEqual(caught.exception.code, 'free_missing')

    def test_missing_actual_timestamp_is_a_typed_refusal(self):
        # The real A2 observation: stale host/budget come back NULL. That is a
        # typed fail-closed refusal, never a default or a pass.
        for name in ('budget_at', 'host_at', 'reported_at', 'local_at'):
            for bad in (None, ''):
                with self.subTest(name=name, bad=bad):
                    body = guard()
                    body['storage'][name] = bad
                    with self.assertRaises(aq.Halt) as caught:
                        aq.check_guard(body, self.binding())
                    self.assertEqual(caught.exception.code, name + '_missing')

    def test_pin_and_freeze_and_fence_drift_block(self):
        for change, code in ((dict(pin='0' * 32), 'pin_drift'),
                             (dict(freeze=[{'singleton': True, 'frozen': True}]), 'freeze_drift'),
                             (dict(fence_rows=[{'bucket': 'stoarama'}]), 'fence_drift'),
                             (dict(fence_drained='x:true'), 'fence_drift')):
            with self.subTest(code=code):
                with self.assertRaises(aq.Halt) as caught:
                    aq.check_guard(guard(**change), self.binding())
                self.assertEqual(caught.exception.code, code)

    def test_window_authority_drift_blocks_even_with_same_pin(self):
        for bad in (None, {}, {'load_id': True, 'count': 60, 'sha256': 'a' * 64},
                    {'load_id': 3, 'count': 60, 'sha256': 'a' * 64},
                    {'load_id': 2, 'count': 59, 'sha256': 'a' * 64},
                    {'load_id': 2, 'count': 60, 'sha256': 'b' * 64}):
            with self.subTest(bad=bad), self.assertRaises(aq.Halt) as caught:
                aq.check_guard(guard(window_authority=bad), self.binding())
            self.assertEqual(caught.exception.code, 'window_authority_drift')


class Binding(Base):
    def test_window_authority_binding_is_required_and_typed(self):
        for bad in (None, {}, {'load_id': 0, 'count': 60, 'sha256': 'a' * 64},
                    {'load_id': True, 'count': 60, 'sha256': 'a' * 64},
                    {'load_id': 2, 'count': 0, 'sha256': 'a' * 64},
                    {'load_id': 2, 'count': True, 'sha256': 'a' * 64},
                    {'load_id': 2, 'count': 60, 'sha256': ''}):
            with self.subTest(bad=bad), self.assertRaises(aq.Halt) as caught:
                aq.validate_binding(dict(self.binding_source(), window_authority=bad))
            self.assertEqual(caught.exception.code, 'window_authority_binding')

    def test_canary_terminal_is_required_and_exactly_the_four_fields(self):
        data = self.binding_source()
        del data['canary_terminal']
        with self.assertRaises(aq.Halt) as caught:
            aq.validate_binding(data)
        self.assertEqual(caught.exception.code, 'canary_terminal_binding')
        for bad in (None, [], 'x', 0, True,
                    {k: v for k, v in BINDING['canary_terminal'].items()
                     if k != 'receipts'},
                    dict(BINDING['canary_terminal'], extra='0' * 64),
                    dict(BINDING['canary_terminal'], custody_keys_sha256=None),
                    dict(BINDING['canary_terminal'], custody_keys_sha256='A' * 64),
                    dict(BINDING['canary_terminal'], custody_keys_sha256=1),
                    dict(BINDING['canary_terminal'], custody_identity_sha256=''),
                    dict(BINDING['canary_terminal'], receipts=aq.CANARY_RECEIPT_SHA256),
                    dict(BINDING['canary_terminal'], receipts=None),
                    dict(BINDING['canary_terminal'], receipts=[aq.CANARY_RECEIPT_SHA256, 1]),
                    dict(BINDING['canary_terminal'], receipts=['not-a-digest'])):
            with self.subTest(bad=bad):
                with self.assertRaises(aq.Halt) as caught:
                    aq.validate_binding(dict(self.binding_source(), canary_terminal=bad))
                self.assertEqual(caught.exception.code, 'canary_terminal_binding')

    def test_old_binding_without_canary_terminal_fails_closed(self):
        # The pre-terminal runtime bindings carry no canary_terminal: they are
        # unknown authority, never a learned baseline.
        data = self.binding_source()
        data.pop('canary_terminal')
        (self.dir / aq.BINDING_NAME).write_text(json.dumps(data))
        with self.assertRaises(aq.Halt) as caught:
            aq.load_binding()
        self.assertEqual(caught.exception.code, 'canary_terminal_binding')

    def test_a_different_terminal_pin_cannot_be_learned_from_live_state(self):
        other = dict(BINDING['canary_terminal'], retirement_provenance_sha256='0' * 64)
        with self.assertRaises(aq.Halt) as caught:
            aq.validate_binding(dict(self.binding_source(), canary_terminal=other))
        self.assertEqual(caught.exception.code, 'canary_terminal_binding')

    def test_valid_binding_loads(self):
        loaded = self.binding_file()
        self.assertEqual(loaded['commit'], BINDING['commit'])
        self.assertEqual(loaded['guard_count'], 3)
        self.assertEqual(len(loaded['sha256']), 64)

    def test_missing_binding_fails_closed(self):
        with self.assertRaises(aq.Halt) as caught:
            aq.load_binding()
        self.assertEqual(caught.exception.code, 'binding_missing')

    def test_invalid_binding_properties_fail(self):
        cases = [
            ('schema', 'x', 'binding_invalid'),
            ('commit', 'A' * 40, 'binding_invalid'),
            ('cli_sha256', 'z' * 64, 'binding_invalid'),
            ('canary_sha256', '0' * 64, 'canary_binding_mismatch'),
            ('guard_digest', '0' * 63, 'binding_invalid'),
            ('guard_count', -1, 'binding_invalid'),
            ('workers', 16, 'workers_binding_mismatch'),
            ('local_mismatch', 1, 'binding_invalid'),
            ('pin', 'nothex', 'binding_invalid'),
            ('migrations', ['0338', '0193'], 'binding_invalid'),
            ('migrations', [], 'binding_invalid'),
            ('q_durable_sha256', '0' * 64, 'read_helper_binding_mismatch'),
            ('q_readonly_env_sha256', '0' * 64, 'read_helper_binding_mismatch'),
            ('db_identity_sha256', 'G' * 64, 'read_helper_pin_missing'),
            ('session_user_sha256', 'nothex', 'read_helper_pin_missing'),
            ('prep_common_sha256', '0' * 64, 'helper_binding_stale'),
            ('with_env_sha256', '0' * 64, 'with_env_binding_mismatch'),
        ]
        for key, value, code in cases:
            with self.subTest(key=key):
                self.write_binding(**{key: value})
                with self.assertRaises(aq.Halt) as caught:
                    aq.load_binding()
                self.assertEqual(caught.exception.code, code)

    def test_canary_file_hash_and_80_keys(self):
        body = '\n'.join('managed/acct-47/cam/%02d.mp4' % i for i in range(80)) + '\n'
        path = self.dir / aq.CANARY_FILE
        path.write_text(body)
        digest = hashlib.sha256(body.encode()).hexdigest()
        with unittest.mock.patch.object(aq, 'CANARY_SHA256', digest):
            keys = aq.canary_keys()
        self.assertEqual(len(keys), 80)
        self.assertEqual(len(set(keys)), 80)

    def test_freeze_and_fence_binding_requires_the_actual_rows(self):
        cases = [
            (dict(freeze=[]), 'binding_invalid'),
            (dict(freeze=[{'singleton': True, 'frozen': False}]), 'binding_invalid'),
            (dict(fence_rows=[]), 'binding_invalid'),
            (dict(fence_drained=''), 'binding_invalid'),
            (dict(fence_drained='unknown:true'), 'binding_invalid'),
            (dict(fence_drained='0' * 12 + ':true'), 'fence_binding'),
            (dict(fence_drained='71784a873220:false'), 'binding_invalid'),
        ]
        for change, code in cases:
            with self.subTest(change=change):
                self.write_binding(**change)
                with self.assertRaises(aq.Halt) as caught:
                    aq.load_binding()
                self.assertEqual(caught.exception.code, code)

    def test_freeze_row_must_carry_the_pinned_generation(self):
        row = json.loads(json.dumps(BINDING['freeze']))
        row[0]['generation'] = '0' * 32
        self.write_binding(freeze=row)
        with self.assertRaises(aq.Halt) as caught:
            aq.load_binding()
        self.assertEqual(caught.exception.code, 'binding_invalid')
        row = json.loads(json.dumps(BINDING['freeze']))
        row[0]['frozen'] = False
        self.write_binding(freeze=row)
        with self.assertRaises(aq.Halt) as caught:
            aq.load_binding()
        self.assertEqual(caught.exception.code, 'binding_invalid')

    def test_storage_version_binding_must_equal_client_version(self):
        self.write_binding(storage_version='r2-copy-v5')
        with self.assertRaises(aq.Halt) as caught:
            aq.load_binding()
        self.assertEqual(caught.exception.code, 'storage_binding')
        self.write_binding(storage_version=BINDING['client_version'])
        self.assertEqual(aq.load_binding()['storage_version'], BINDING['client_version'])

    def test_canary_accepts_any_80_safe_keys_under_the_pinned_digest(self):
        # The repo never carries the real 80 production keys. A synthetic
        # fixture with the same shape proves the reader; the runtime file is
        # installed separately with digest 5dcc7d42…8f02.
        body = '\n'.join('managed/acct-47/cam/%02d.mp4' % i for i in range(80)) + '\n'
        path = self.dir / aq.CANARY_FILE
        path.write_text(body)
        digest = hashlib.sha256(body.encode()).hexdigest()
        with unittest.mock.patch.object(aq, 'CANARY_SHA256', digest):
            keys = aq.canary_keys()
        self.assertEqual(keys, body.split())
        self.assertEqual(len(keys), 80)
        self.assertEqual(aq.CANARY_SHA256,
                         '5dcc7d42452b91b519e337837946228ef69dd73cc083b2fadc5d4e646a3c8f02')

    def test_repo_does_not_ship_the_real_eighty_keys(self):
        self.assertFalse((HERE / aq.CANARY_FILE).exists())

    def test_canary_wrong_hash_and_unsafe_key(self):
        path = self.dir / aq.CANARY_FILE
        path.write_text('managed/acct-47/cam/0.mp4\n')
        with self.assertRaises(aq.Halt) as caught:
            aq.canary_keys()
        self.assertEqual(caught.exception.code, 'canary_digest_mismatch')
        body = '\n'.join('managed/acct-47/cam/%02d.mp4' % i for i in range(79)) + "\nmanaged/../x.mp4\n"
        path.write_text(body)
        with unittest.mock.patch.object(aq, 'CANARY_SHA256',
                                       hashlib.sha256(body.encode()).hexdigest()):
            with self.assertRaises(aq.Halt) as caught:
                aq.canary_keys()
        self.assertEqual(caught.exception.code, 'canary_unsafe_key')

    def test_duplicate_canary_keys_refuse(self):
        body = '\n'.join(['managed/acct-47/cam/0.mp4'] * 80) + '\n'
        (self.dir / aq.CANARY_FILE).write_text(body)
        with unittest.mock.patch.object(aq, 'CANARY_SHA256',
                                       hashlib.sha256(body.encode()).hexdigest()):
            with self.assertRaises(aq.Halt) as caught:
                aq.canary_keys()
        self.assertEqual(caught.exception.code, 'canary_count_mismatch')


class Headroom(Base):
    def test_target_depth_caps_the_chunk(self):
        self.assertEqual(aq.headroom(4_000_000_000_000, aq.TARGET_BYTES - 5), 5)

    def test_free_floor_and_reserve_cap_the_chunk(self):
        free = aq.FLOOR_BYTES + aq.RESERVE_BYTES + 1000
        self.assertEqual(aq.headroom(free, 0), 1000)

    def test_no_headroom_at_the_boundary(self):
        free = aq.FLOOR_BYTES + aq.RESERVE_BYTES
        self.assertEqual(aq.headroom(free, 0), 0)
        self.assertLess(aq.headroom(free - 1, 0), 0)

    def test_candidates_pass_the_quoted_canary_veto_to_sql(self):
        # Regression: the key list must reach the SQL as quoted literals, never
        # as a Python list repr.
        captured = {}

        def fake_read(sql, phase, binding, many=False):
            captured['sql'] = (sql, phase)
            return []
        with unittest.mock.patch.object(aq, 'read', side_effect=fake_read), \
             unittest.mock.patch.object(aq, 'keep_raw_hours',
                                        return_value="(7,date '2026-07-23',14)"), \
             unittest.mock.patch.object(aq, 'skipped', return_value=set()):
            aq.candidates(10, 1000, ['managed/acct-47/cam/a.mp4'], self.binding())
        self.assertEqual(captured['sql'][1], 'candidate')
        captured['sql'] = captured['sql'][0]
        self.assertIn("c.object_key NOT IN ('managed/acct-47/cam/a.mp4')", captured['sql'])
        self.assertNotIn('[', captured['sql'].split('NOT IN (')[1].split(')')[0])
        self.assertNotIn("'managed/acct-47/cam/a.mp4'\"", captured['sql'])

    def test_candidates_never_overshoot(self):
        rows = [item(1, 'managed/a.mp4', 600), item(2, 'managed/b.mp4', 500),
                item(3, 'managed/c.mp4', 100)]
        with unittest.mock.patch.object(aq, 'read', return_value=rows), \
             unittest.mock.patch.object(aq, 'keep_raw_hours', return_value='(7,date \'2026-07-23\',14)'), \
             unittest.mock.patch.object(aq, 'skipped', return_value=set()):
            chosen = aq.candidates(10, 1000, self.keys, self.binding())
        self.assertEqual([r['source_id'] for r in chosen], [1])
        self.assertEqual(sum(r['size_bytes'] for r in chosen), 600)

    def test_candidates_dedupe_relative_paths(self):
        rows = [item(1, 'managed/a.mp4', 10), item(2, 'managed/a.mp4', 10)]
        with unittest.mock.patch.object(aq, 'read', return_value=rows), \
             unittest.mock.patch.object(aq, 'keep_raw_hours', return_value='(7,date \'2026-07-23\',14)'), \
             unittest.mock.patch.object(aq, 'skipped', return_value=set()):
            chosen = aq.candidates(10, 1000, self.keys, self.binding())
        self.assertEqual([r['source_id'] for r in chosen], [1])


class QueueRefusal(Base):
    def test_lock_contention_and_db_unavailable_are_retryable(self):
        self.assertEqual(aq.classify('ERROR: 55P03 lock_not_available')[0], 'refused')
        self.assertEqual(aq.classify('sqlstate=55P03extra')[0], 'refused')
        self.assertEqual(aq.classify(
            'copy source 4: stoarama: database: statement=import_source tier=0 sqlstate=55P03 cause=sql_error')[0],
            'lock_contention')
        self.assertEqual(aq.classify('database_unavailable')[0], 'database_unavailable')
        for cause in aq.RETRYABLE_CAUSES:
            with self.subTest(cause=cause):
                self.assertEqual(aq.classify('stoarama: database: statement=pool_open tier=0 '
                                             'sqlstate=00000 ' + cause)[0], 'database_unavailable')

    def test_source_read_sql_error_is_retryable_not_a_skip(self):
        text = ('copy source 21: stoarama: database: statement=import_source tier=0 '
                'sqlstate=57014 cause=statement_timeout')
        self.assertEqual(aq.classify(text), ('refused', None))

    def test_exact_item_verdicts_are_the_only_skips(self):
        for verdict in aq.SOURCE_VERDICTS:
            with self.subTest(verdict=verdict):
                text = 'copy source 42: copy source identity changed: ' + verdict
                self.assertEqual(aq.classify(text), ('source_identity', 42))

    def test_window_refusal_is_never_a_skip(self):
        # errors.Join puts the window reason on a second line under the same
        # identity wrapper; the reason is not one of the source verdicts.
        text = ('copy source 42: copy source identity changed\n'
                'invalid copy identity or object outside the live keep window; '
                'no item may be silently omitted')
        self.assertEqual(aq.classify(text), ('refused', None))

    def test_authority_permit_and_503_text_is_never_a_skip(self):
        for text in ('copy source 42: copy source lookup unavailable; retryable',
                     'copy source 42: continuous copy mismatch hold',
                     'copy source 42: continuous copy free-space floor',
                     'copy source 42: copy window authority unavailable',
                     'copy source 42: nas copy maintenance in progress'):
            self.assertEqual(aq.classify(text), ('refused', None))

    def test_unknown_identity_reason_is_not_assumed_item_specific(self):
        text = 'copy source 42: copy source identity changed: something new'
        self.assertEqual(aq.classify(text), ('refused', None))

    def test_unknown_error_is_refused_without_a_source(self):
        self.assertEqual(aq.classify('exit status 1'), ('refused', None))
        self.assertEqual(aq.classify(None), ('refused', None))


class QueueChunk(Base):
    def setUp(self):
        super().setUp()
        self.binding_data = self.binding()
        self.result = unittest.mock.Mock(returncode=0, stdout='ok\n', stderr='')
        (self.dir / 'stoaramactl').write_bytes(b'#!cli\n')
        self.binding_data['cli_sha256'] = hashlib.sha256(b'#!cli\n').hexdigest()
        self.state = aq.check_guard(guard(), self.binding_data)
        health = unittest.mock.patch.object(aq, 'healthz')
        self.health = health.start()
        self.addCleanup(health.stop)

    def chunk(self, results, guards=None):
        results = list(results)
        guards = list(guards or [])
        calls = []
        reads = []

        def next_guard(canary, binding):
            reads.append(1)
            return guards.pop(0) if guards else guard()

        def fake_run(argv, **kwargs):
            calls.append(argv)
            nxt = results.pop(0) if results else self.result
            if isinstance(nxt, BaseException):
                raise nxt
            return nxt
        with unittest.mock.patch.object(aq, 'guard_read', side_effect=next_guard), \
             unittest.mock.patch.object(aq, 'subprocess') as proc, \
             unittest.mock.patch.object(aq, 'time') as clock:
            proc.run.side_effect = fake_run
            proc.TimeoutExpired = __import__('subprocess').TimeoutExpired
            clock.monotonic.return_value = 0.0
            clock.sleep = lambda seconds: None
            rows = [item(1, 'managed/acct-47/cam/ok.mp4', 100)]
            out = aq.queue_chunk(rows, self.keys, 1000.0, self.binding_data, self.state)
        return out, calls, reads

    def test_contention_retry_reproves_the_full_guard_each_time(self):
        refused = unittest.mock.Mock(returncode=1, stdout='', stderr='sqlstate=55P03 cause=sql_error')
        out, calls, reads = self.chunk([refused, self.result])
        hdr, attempts, code, _, sent = out
        self.assertEqual((attempts, code), (2, ''))
        self.assertEqual(len(calls), 2)
        # One full guard immediately before the manifest, then one before the
        # first send and one before the retried send.
        self.assertEqual(len(reads), 3)
        self.assertEqual(self.health.call_count, 2)
        self.assertEqual(sent['budget_at'], guard()['storage']['budget_at'])

    def test_effective_send_identity_mismatch_refuses_before_native_cli(self):
        with unittest.mock.patch.dict(os.environ, {'DATABASE_URL': DB_URL.replace('db.example.invalid', 'other.example.invalid')}), \
             unittest.mock.patch.object(aq, 'guard_read', return_value=guard()), \
             unittest.mock.patch.object(aq, 'subprocess') as proc, \
             self.assertRaises(aq.Halt) as caught:
            aq.queue_chunk([item(1, 'managed/acct-47/cam/ok.mp4', 100)], self.keys,
                           aq.time.monotonic() + 100, self.binding_data, self.state)
        self.assertEqual(caught.exception.code, 'db_identity_mismatch')
        proc.run.assert_not_called()

    def test_partial_commit_by_cli_holds_instead_of_resending(self):
        # If a retry would need to fit next to rows the same CLI may have already
        # committed from this manifest, the guard's fresh depth removes the
        # remaining capacity: hold, never a second ambiguous send.
        refused = unittest.mock.Mock(returncode=1, stdout='', stderr='sqlstate=55P03 cause=sql_error')
        grown = guard()
        grown['queue_active'] = {'count': 2, 'bytes': aq.TARGET_BYTES - 50}
        with self.assertRaises(aq.Halt) as caught:
            self.chunk([refused], guards=[guard(), grown])
        self.assertEqual(caught.exception.code, 'capacity_shrink')

    def test_stale_pre_send_guard_never_reaches_the_cli(self):
        stale = guard()
        stale['storage']['local_age'] = 180
        refused = unittest.mock.Mock(returncode=0, stdout='ok\n', stderr='')
        calls = []

        def fake_run(argv, **kwargs):
            calls.append(argv)
            return refused
        with unittest.mock.patch.object(aq, 'guard_read', return_value=stale), \
             unittest.mock.patch.object(aq, 'subprocess') as proc:
            proc.run.side_effect = fake_run
            with self.assertRaises(aq.Halt) as caught:
                aq.queue_chunk([item(1, 'managed/acct-47/cam/ok.mp4', 100)], self.keys,
                               time.monotonic() + 60, self.binding_data, self.state)
        self.assertEqual(caught.exception.code, 'local_age')
        self.assertEqual(calls, [])
        self.assertFalse((self.dir / 'manifests').exists())

    def test_reloaded_same_pin_after_manifest_never_reaches_cli(self):
        reloaded = guard(window_authority={'load_id': 3, 'count': 60, 'sha256': 'a' * 64})
        with unittest.mock.patch.object(aq, 'guard_read', side_effect=[guard(), reloaded]), \
             unittest.mock.patch.object(aq, 'verify_cli'), \
             unittest.mock.patch.object(aq, 'healthz'), \
             unittest.mock.patch.object(aq, 'subprocess') as proc:
            with self.assertRaises(aq.Halt) as caught:
                aq.queue_chunk([item(1, 'managed/acct-47/cam/ok.mp4', 100)], self.keys,
                               time.monotonic() + 60, self.binding_data, self.state)
        self.assertEqual(caught.exception.code, 'window_authority_drift')
        proc.run.assert_not_called()

    def test_unavailability_is_not_retried_only_typed_contention_is(self):
        unavailable = unittest.mock.Mock(returncode=1, stdout='',
                                         stderr='stoarama: database: statement=queue '
                                                'sqlstate=00000 cause=connection_closed')
        out, calls, _ = self.chunk([unavailable, self.result])
        self.assertEqual(out[1:4], (None, 'database_unavailable', None))
        self.assertEqual(len(calls), 1)

    def test_retry_stops_when_the_pre_send_guard_no_longer_passes(self):
        refused = unittest.mock.Mock(returncode=1, stdout='', stderr='sqlstate=55P03 cause=sql_error')
        stale = guard()
        stale['storage']['budget_age'] = 180
        with self.assertRaises(aq.Halt) as caught:
            self.chunk([refused], guards=[guard(), stale])
        self.assertEqual(caught.exception.code, 'budget_age')

    def test_ambiguous_timeout_is_never_resent(self):
        out, calls, reads = self.chunk([__import__('subprocess').TimeoutExpired('x', 1)])
        self.assertEqual(out[1:4], (None, 'apply_ambiguous', None))
        self.assertEqual(len(calls), 1)

    def test_commit_drift_refuses_the_send(self):
        self.health.side_effect = aq.Halt('healthz_commit_mismatch')
        with unittest.mock.patch.object(aq, 'guard_read', return_value=guard()), \
             unittest.mock.patch.object(aq, 'subprocess') as proc:
            with self.assertRaises(aq.Halt) as caught:
                aq.queue_chunk([item(1, 'managed/acct-47/cam/ok.mp4', 100)], self.keys,
                               time.monotonic() + 60, self.binding_data, self.state)
        self.assertEqual(caught.exception.code, 'healthz_commit_mismatch')
        proc.run.assert_not_called()

    def test_identity_guard_refusal_before_the_send_never_reaches_the_cli(self):
        # The old failure shape: the read's identity guard raises P0001 before
        # any SELECT. It is a hold, and the CLI never sees the manifest.
        with unittest.mock.patch.object(
                aq, 'guard_read',
                side_effect=aq.Halt('read_failed', {'phase': 'guard',
                                                    'elapsed_ms': 798,
                                                    'rc': 3, 'sqlstate': 'P0001'},
                                    alert=True)), \
             unittest.mock.patch.object(aq, 'subprocess') as proc:
            with self.assertRaises(aq.Halt) as caught:
                aq.queue_chunk([item(1, 'managed/acct-47/cam/ok.mp4', 100)], self.keys,
                               1000.0, self.binding_data, self.state)
        self.assertEqual(caught.exception.code, 'read_failed')
        self.assertEqual(caught.exception.record(),
                         {'tick': 'hold', 'code': 'read_failed', 'phase': 'guard',
                          'elapsed_ms': 798, 'rc': 3, 'sqlstate': 'P0001'})
        proc.run.assert_not_called()

    def test_non_retryable_refusal_sends_once(self):
        refused = unittest.mock.Mock(returncode=1, stdout='',
                                     stderr='copy source 42: copy source lookup unavailable')
        out, calls, _ = self.chunk([refused])
        self.assertEqual(out[1:4], (None, 'refused', None))
        self.assertEqual(len(calls), 1)


class Tick(Base):
    def setUp(self):
        super().setUp()
        self.binding_data = self.binding_file()
        self.events = []
        patches = {
            'canary_keys': lambda: self.keys,
            'load_binding': lambda: self.binding_data,
            'verify_readers': lambda b: None,
            'verify_cli': lambda b: self.events.append('cli'),
            'healthz': lambda b: self.events.append('healthz'),
            'guard_read': lambda c, b: guard(),
            'log': lambda rec: self.events.append(rec),
        }
        for name, value in patches.items():
            patch = unittest.mock.patch.object(aq, name, value)
            patch.start()
            self.addCleanup(patch.stop)

    def run_tick(self, guards, rows=None, outcome=None):
        seq = list(guards)

        def next_guard(canary, binding):
            return seq.pop(0) if len(seq) > 1 else seq[0]

        with unittest.mock.patch.object(aq, 'guard_read', side_effect=next_guard), \
             unittest.mock.patch.object(aq, 'candidates', return_value=rows or []), \
             unittest.mock.patch.object(aq, 'queue_chunk',
                                        side_effect=outcome or self.sent), \
             unittest.mock.patch.object(aq, 'queued_bytes', return_value=1):
            return aq.run_tick()

    def sent(self, rows, canary, deadline, binding, state):
        return ({'items': len(rows), 'bytes': sum(x['size_bytes'] for x in rows)},
                1, '', None, aq.check_guard(guard(), binding))

    def test_clean_tick_verifies_cli_and_health_before_queueing(self):
        rows = [item(1, 'managed/acct-47/cam/ok.mp4', 100)]
        self.assertEqual(self.run_tick([guard()], rows), 0)
        self.assertEqual(self.events[:2], ['cli', 'healthz'])
        self.assertEqual(self.events[-1]['tick'], 'queued')
        chunks = [e for e in self.events if isinstance(e, dict) and e.get('tick') == 'queued_chunk']
        self.assertEqual(len(chunks), aq.MAX_CHUNKS)
        self.assertEqual((chunks[0]['items'], chunks[0]['bytes']), (1, 100))
        self.assertEqual(chunks[0]['budget_at'], guard()['storage']['budget_at'])
        self.assertEqual(chunks[0]['budget_age'], 20)
        self.assertNotIn('manifests', json.dumps(chunks))

    def test_no_candidate_ends_the_tick_without_a_write(self):
        self.assertEqual(self.run_tick([guard()], rows=[]), 0)
        self.assertEqual(self.events[-1]['tick'], 'deep_enough_or_empty')

    def test_deep_enough_breaks_immediately(self):
        body = guard()
        body['queue_active'] = {'count': 1, 'bytes': aq.TARGET_BYTES}
        self.assertEqual(self.run_tick([body]), 0)
        self.assertEqual(self.events[-1]['tick'], 'deep_enough_or_empty')

    def test_canary_already_queued_is_a_hold(self):
        with self.assertRaises(aq.Halt) as caught:
            self.run_tick([guard(canary_queued=1)])
        self.assertEqual(caught.exception.code, 'canary_queued')

    def test_floor_hold_stops_before_any_candidate(self):
        body = guard()
        body['storage']['free'] = aq.FLOOR_BYTES + aq.RESERVE_BYTES
        with self.assertRaises(aq.Halt) as caught:
            self.run_tick([body])
        self.assertEqual(caught.exception.code, 'floor')

    def test_shrinking_capacity_before_the_manifest_refuses_it(self):
        rows = [item(1, 'managed/acct-47/cam/ok.mp4', 100)]
        tight = guard()
        tight['queue_active'] = {'count': 1, 'bytes': aq.TARGET_BYTES - 50}
        roomy = aq.check_guard(guard(), self.binding_data)
        # Selected with room, then the pre-manifest guard proves only 50 bytes
        # remain: the 100-byte chunk is refused before any manifest exists.
        with unittest.mock.patch.object(aq, 'guard_read', return_value=tight):
            with self.assertRaises(aq.Halt) as caught:
                aq.queue_chunk(rows, self.keys, time.monotonic() + 60,
                               self.binding_data, roomy)
        self.assertEqual(caught.exception.code, 'capacity_shrink')
        self.assertFalse((self.dir / 'manifests').exists())

    def test_canary_appearing_before_the_manifest_refuses_it(self):
        rows = [item(1, 'managed/acct-47/cam/ok.mp4', 100)]
        with self.assertRaises(aq.Halt) as caught:
            self.run_tick([guard(), guard(canary_queued=1)], rows)
        self.assertEqual(caught.exception.code, 'canary_queued')

    def test_timeout_outcome_ends_the_tick_without_a_skip(self):
        rows = [item(1, 'managed/acct-47/cam/ok.mp4', 100)]
        outcome = lambda r, c, d, b, s: ({'items': 1, 'bytes': 100}, None, '', None, None)
        self.assertEqual(self.run_tick([guard()], rows, outcome), 0)
        self.assertEqual(self.events[-1]['tick'], 'deep_enough_or_empty')

    def test_source_skip_is_recorded_but_never_broadened(self):
        rows = [item(1, 'managed/acct-47/cam/ok.mp4', 100)]
        outcome = lambda r, c, d, b, s: ({'items': 1, 'bytes': 100}, None,
                                         'source_identity', 1, None)
        self.assertEqual(self.run_tick([guard()], rows, outcome), 1)
        self.assertIn('1', (self.dir / 'skip-source-ids.txt').read_text().split())
        self.assertEqual(self.events[-1], {'tick': 'queue_failed', 'code': 'source_identity',
                                           'refused_source': 1})

    def test_non_skip_refusal_queues_nothing(self):
        rows = [item(1, 'managed/acct-47/cam/ok.mp4', 100)]
        outcome = lambda r, c, d, b, s: ({'items': 1, 'bytes': 100}, None, 'refused', None, None)
        self.assertEqual(self.run_tick([guard()], rows, outcome), 1)
        self.assertFalse((self.dir / 'skip-source-ids.txt').exists())

    def test_lock_busy_tick_holds_without_writing(self):
        with unittest.mock.patch.object(aq, 'log', side_effect=lambda rec: self.events.append(rec)), \
             open(self.dir / 'autoqueue.lock', 'a') as held:
            import fcntl
            fcntl.flock(held.fileno(), fcntl.LOCK_EX | fcntl.LOCK_NB)
            self.assertEqual(aq.main(), 0)
        self.assertEqual(self.events[-1], {'tick': 'hold', 'code': 'busy'})

    def test_hold_record_is_typed_and_never_free_form(self):
        halt = aq.Halt('guard_drift', {'nas_free': 5, 'note': 'free text', 'cli_sha256': 'a' * 64,
                                       'phase': 'candidate', 'sqlstate': 'P0001',
                                       'elapsed_ms': 12, 'rc': 1, 'reason': 'timeout',
                                       'code_note': 'P0001', 'host': 'db.example.invalid',
                                       'login': 'nas_reader_test'})
        record = halt.record()
        self.assertEqual(record, {'tick': 'hold', 'code': 'guard_drift', 'nas_free': 5,
                                  'cli_sha256': 'a' * 64, 'phase': 'candidate',
                                  'sqlstate': 'P0001', 'elapsed_ms': 12, 'rc': 1,
                                  'reason': 'timeout'})
        # A 5-char string under any other key is still free text, not a field.
        self.assertNotIn('code_note', halt.record())


class Helpers(Base):
    def fake_helper(self, returncode=0, stdout='', stderr=''):
        return unittest.mock.patch.object(
            aq.subprocess, 'run',
            return_value=unittest.mock.Mock(returncode=returncode, stdout=stdout, stderr=stderr))

    def test_script_digest_pin_is_enforced_when_present(self):
        binding = self.binding()
        binding['script_sha256'] = hashlib.sha256(
            Path(aq.__file__).read_bytes()).hexdigest()
        aq.verify_script(binding)
        binding['script_sha256'] = '0' * 64
        with self.assertRaises(aq.Halt) as caught:
            aq.verify_script(binding)
        self.assertEqual(caught.exception.code, 'script_digest_mismatch')
        del binding['script_sha256']
        aq.verify_script(binding)  # no pin: nothing claimed, nothing checked

    def test_cli_digest_must_match_binding(self):
        (self.dir / 'stoaramactl').write_bytes(b'#!fake\n')
        actual = hashlib.sha256(b'#!fake\n').hexdigest()
        aq.verify_cli({'cli_sha256': actual})
        with self.assertRaises(aq.Halt) as caught:
            aq.verify_cli({'cli_sha256': '0' * 64})
        self.assertEqual(caught.exception.code, 'cli_digest_mismatch')

    def test_missing_cli_fails_closed(self):
        with self.assertRaises(aq.Halt) as caught:
            aq.verify_cli({'cli_sha256': '0' * 64})
        self.assertEqual(caught.exception.code, 'cli_missing')

    def test_reader_hashes_paths_and_symlinks_are_proven_before_any_sql(self):
        binding = self.binding()
        aq.verify_readers(binding)
        # A changed helper fails closed before the q helper is ever spawned.
        self.durable.write_bytes(b'#!/bin/sh\nexit 0\n')
        with self.fake_helper(stdout='{}') as run, \
             self.assertRaises(aq.Halt) as caught:
            aq.read('SELECT 1', 'guard', binding)
        self.assertEqual(caught.exception.code, 'read_helper_digest_mismatch')
        run.assert_not_called()
        (self.dir / 'q-durable.sh').unlink()
        self.durable.symlink_to(self.reader)
        with self.assertRaises(aq.Halt) as caught:
            aq.verify_readers(binding)
        self.assertEqual(caught.exception.code, 'read_helper_missing')

    def test_read_hands_sql_on_stdin_and_parses_only_one_json_value(self):
        binding = self.binding()
        with unittest.mock.patch.dict(os.environ, {'DATABASE_URL': DB_URL, 'PGPASSWORD': 'fixture-only',
                                                  'HOME': '/unexpected-home'}), \
             self.fake_helper(stdout=json.dumps({'a': 1})) as run:
            self.assertEqual(aq.read('SELECT 1', 'guard', binding), {'a': 1})
        argv, kwargs = run.call_args.args[0], run.call_args.kwargs
        self.assertEqual(argv, [str(self.durable), '/dev/stdin'])
        self.assertNotIn('SELECT 1', ' '.join(argv))
        self.assertEqual(kwargs['timeout'], aq.READ_TIMEOUT_SECONDS)
        # The existing CLI's inherited credentials are not forwarded. The
        # helper computes its own PG* from the one local config.
        self.assertTrue(set(kwargs['env']) <= {'HOME', 'PATH', 'TMPDIR', 'LANG', 'LC_ALL', 'LC_CTYPE', 'TZ'})
        self.assertNotIn('DATABASE_URL', kwargs['env'])
        self.assertNotIn('PGPASSWORD', kwargs['env'])
        self.assertEqual(kwargs['env']['HOME'], '/Users/jelly')
        script = kwargs['input']
        for line in ("\\pset format unaligned", "\\pset tuples_only on",
                     '\\set VERBOSITY verbose',
                     'BEGIN TRANSACTION ISOLATION LEVEL REPEATABLE READ READ ONLY;',
                     "SET LOCAL lock_timeout='2s';", "SET LOCAL statement_timeout='120s';",
                     'SET LOCAL ROLE stoarama;',
                     "encode(sha256(convert_to(session_user,'UTF8')),'hex')<>'"
                     + DB_LOGIN_SHA256 + "'", "current_user<>'stoarama'",
                     "current_database()<>'stoarama'",
                     "ERRCODE='P0001'", 'SELECT 1', 'ROLLBACK;'):
            self.assertIn(line, script)
        self.assertLess(script.index('SET LOCAL ROLE stoarama;'), script.index("ERRCODE='P0001'"))
        self.assertLess(script.index("ERRCODE='P0001'"), script.index('SELECT 1'))
        self.assertLess(script.index('SELECT 1'), script.index('ROLLBACK;'))
        self.assertIn('SELECT 1;\nROLLBACK;', script)
        self.assertNotIn(DB_LOGIN, script)
        self.assertNotIn('jelly', script)

    def test_unknown_read_phase_is_refused_before_the_helper(self):
        binding = self.binding()
        with self.fake_helper(stdout='{}') as run:
            with self.assertRaises(aq.Halt) as caught:
                aq.read('SELECT 1', 'other', binding)
        self.assertEqual(caught.exception.code, 'read_invalid')
        run.assert_not_called()

    def test_nonzero_read_is_one_typed_hold_with_sqlstate_and_elapsed(self):
        binding = self.binding()
        for sqlstate in ('P0001', '57014', '55P03'):
            with self.subTest(sqlstate=sqlstate):
                with self.fake_helper(returncode=3, stdout='',
                                      stderr='ERROR:  ' + sqlstate + ': something failed\n'):
                    with self.assertRaises(aq.Halt) as caught:
                        aq.read('SELECT 1', 'candidate', binding)
                subject = caught.exception.subject
                self.assertEqual(caught.exception.code, 'read_failed')
                self.assertEqual(subject['sqlstate'], sqlstate)
                self.assertEqual(subject['phase'], 'candidate')
                self.assertEqual(subject['rc'], 3)
                self.assertIs(type(subject['elapsed_ms']), int)
                record = caught.exception.record()
                self.assertNotIn('something failed', json.dumps(record))
                self.assertEqual(record['sqlstate'], sqlstate)

    def test_untyped_stderr_never_becomes_a_field(self):
        binding = self.binding()
        with self.fake_helper(returncode=2, stdout='',
                              stderr='psql: error: could not connect postgres://u:p@h/db\n'):
            with self.assertRaises(aq.Halt) as caught:
                aq.read('SELECT 1', 'guard', binding)
        record = caught.exception.record()
        self.assertNotIn('sqlstate', record)
        self.assertNotIn('p@h', json.dumps(record))
        # An untyped non-zero exit is the helper failing to run: transport.
        self.assertEqual(record['reason'], 'transport')
        self.assertEqual(record['phase'], 'guard')

    def test_read_timeout_and_transport_are_typed_reasons(self):
        binding = self.binding()
        with unittest.mock.patch.object(aq.subprocess, 'run',
                                       side_effect=__import__('subprocess').TimeoutExpired('q', 1)):
            with self.assertRaises(aq.Halt) as caught:
                aq.read('SELECT 1', 'guard', binding)
        self.assertEqual(caught.exception.record()['reason'], 'timeout')
        with unittest.mock.patch.object(aq.subprocess, 'run', side_effect=OSError('no exec')):
            with self.assertRaises(aq.Halt) as caught:
                aq.read('SELECT 1', 'depth', binding)
        subject = caught.exception.subject
        self.assertEqual((subject['phase'], subject['reason']), ('depth', 'transport'))

    def test_stdout_must_be_exactly_one_json_value(self):
        binding = self.binding()
        for stdout in ('not json\n', '', '{"a": 1}\nnoise\n', '{"a": 1}\n{"b": 2}\n'):
            with self.subTest(stdout=stdout):
                with self.fake_helper(stdout=stdout):
                    with self.assertRaises(aq.Halt) as caught:
                        aq.read('SELECT 1', 'guard', binding)
                self.assertEqual(caught.exception.code, 'read_invalid')

    def test_local_config_identity_must_equal_the_runtime_pin(self):
        binding = self.binding()
        # Wrong host, wrong login, wrong database: each is a typed refusal
        # before the q helper runs.
        for url in ('postgresql://nas_reader_test:fixture-only@other.example.invalid:5432/stoarama',
                    'postgresql://other_login:fixture-only@db.example.invalid:5432/stoarama',
                    'postgresql://nas_reader_test:fixture-only@db.example.invalid:5432/otherdb',
                    'postgresql://nas_reader_test:fixture-only@db.example.invalid:6543/stoarama'):
            with self.subTest(url=url):
                self.env.write_text('DATABASE_URL=%s\n' % url)
                with self.fake_helper(stdout='{}') as run:
                    with self.assertRaises(aq.Halt) as caught:
                        aq.read('SELECT 1', 'guard', binding)
                self.assertEqual(caught.exception.code, 'db_identity_mismatch')
                run.assert_not_called()
                self.assertNotIn('example.invalid', json.dumps(caught.exception.record()))

    def test_missing_duplicate_or_malformed_config_refuses(self):
        binding = self.binding()
        for body, code in (('', 'db_config_invalid'),
                           ('PIANO=x\n', 'db_config_invalid'),
                           ('DATABASE_URL=%s\nDATABASE_URL=%s\n' % (DB_URL, DB_URL),
                            'db_config_invalid'),
                           ('DATABASE_URL=%s\nexport\tDATABASE_URL=%s\n' % (DB_URL, DB_URL),
                            'db_config_invalid'),
                           ('DATABASE_URL=postgresql://nas_reader_test@db.example.invalid/stoarama\n',
                            'db_config_invalid'),
                           ('DATABASE_URL=postgresql://nas_reader_test:fixture-only@[bad/stoarama\n',
                            'db_config_invalid'),
                           ('DATABASE_URL=%s\n' % DB_URL.replace('sslmode=require', 'sslmode=prefer'),
                            'db_config_invalid'),
                           ('DATABASE_URL=%s\n' % DB_URL.replace('sslmode=require', 'sslmode='),
                            'db_config_invalid'),
                           ('DATABASE_URL=%s\n' % DB_URL.replace('sslmode=require', 'unsupported='),
                            'db_config_invalid'),
                           ('DATABASE_URL=%s&sslmode=\n' % DB_URL, 'db_config_invalid'),
                           ('DATABASE_URL=%s&sslmode=require\n' % DB_URL, 'db_config_invalid'),
                           ('DATABASE_URL=mysql://a@b/c\n', 'db_config_invalid')):
            with self.subTest(body=body):
                self.env.write_text(body)
                with self.assertRaises(aq.Halt) as caught:
                    aq.read('SELECT 1', 'guard', binding)
                self.assertEqual(caught.exception.code, code)
        self.env.unlink()
        with self.assertRaises(aq.Halt) as caught:
            aq.read('SELECT 1', 'guard', binding)
        self.assertEqual(caught.exception.code, 'db_config_missing')

    def test_config_identity_hashes_only_the_nonsecret_tuple(self):
        url = aq.db_config()
        self.assertEqual(aq.db_tuple(url), [DB_HOST, DB_PORT, DB_NAME, DB_LOGIN])
        self.assertEqual(aq.db_identity(url), {'db_identity_sha256': DB_TUPLE_SHA256,
                                               'session_user_sha256': DB_LOGIN_SHA256})
        self.env.write_text('  export\tDATABASE_URL="%s"\n' % DB_URL)
        self.assertEqual(aq.db_identity(aq.db_config()), {'db_identity_sha256': DB_TUPLE_SHA256,
                                                         'session_user_sha256': DB_LOGIN_SHA256})

    def test_healthz_requires_exact_commit(self):
        response = unittest.mock.MagicMock()
        response.status = 200
        response.read.return_value = json.dumps({'ok': True, 'commit': BINDING['commit']}).encode()
        response.__enter__ = lambda s: response
        response.__exit__ = lambda *a: None
        with unittest.mock.patch.object(aq.urllib.request, 'urlopen', return_value=response):
            aq.healthz({'commit': BINDING['commit']})
        response.read.return_value = json.dumps({'ok': True, 'commit': 'f' * 40}).encode()
        with unittest.mock.patch.object(aq.urllib.request, 'urlopen', return_value=response):
            with self.assertRaises(aq.Halt) as caught:
                aq.healthz({'commit': BINDING['commit']})
        self.assertEqual(caught.exception.code, 'healthz_commit_mismatch')

    def test_healthz_unreachable_fails_closed(self):
        with unittest.mock.patch.object(aq.urllib.request, 'urlopen',
                                       side_effect=OSError('down')):
            with self.assertRaises(aq.Halt) as caught:
                aq.healthz({'commit': BINDING['commit']})
        self.assertEqual(caught.exception.code, 'healthz_unavailable')

    def test_guard_sql_is_one_statement_inside_the_helper_snapshot(self):
        sql = aq.GUARD_SQL.replace('{watermark}', str(aq.BLOCKED_WATERMARK)).replace(
            '{connection}', str(aq.CONNECTION_ID)).replace('{canary}', "'k'")
        body = '\n'.join(line.split('--')[0] for line in sql.splitlines())
        self.assertEqual(body.strip()[:6], 'SELECT')
        self.assertNotIn(';', body)
        for forbidden in ('BEGIN', 'ROLLBACK', 'SET LOCAL'):
            self.assertNotIn(forbidden, body)
        self.assertIn('floor(extract(epoch FROM clock_timestamp()-nas_storage_budget_at))', sql)
        self.assertIn("state IN ('pending','leased','refresh_pending','refresh_leased')", sql)
        self.assertIn('id>537795', sql)
        self.assertIn("blocked_reason NOT IN ('source_changed','verify_missing')", sql)
        # The exact-80 veto is bucket+key on the indexed unverified state, never
        # an all-state scan that would fail on verified history.
        self.assertIn("item->>'bucket'='stoarama' AND item->>'object_key' IN ('k') "
                      "AND state<>'verified'", sql)
        self.assertIn("mode<>'retired'", sql)
        self.assertIn("nas_day_inventory_units WHERE state IN ('pending','leased')", sql)
        for table in ('ke_v3_receipts', 'ke_v3_custody', 'ke_v3_retire_attempts',
                      'ke_v3_retire_absent', 'ke_v3_waivers'):
            self.assertIn(table, sql)

    def test_guard_sql_proves_the_sealed_terminal_evidence_over_global_tables(self):
        sql = aq.GUARD_SQL
        self.assertIn("'v3_evidence'", sql)
        self.assertIn("'canary_left_r2'", sql)
        self.assertIn("'canary_reservations'", sql)
        # The three evidence formulas are the existing 0333 seal and ledger
        # shapes, byte for byte, over the whole tables (no key filter).
        self.assertIn("coalesce(string_agg(object_key||chr(10),'' ORDER BY object_key "
                      "COLLATE \"C\"),'') FROM ke_v3_custody", sql)
        self.assertIn("coalesce(string_agg(object_key||chr(9)||size_bytes::text||chr(9)||etag"
                      "||chr(10),'' ORDER BY object_key COLLATE \"C\"),'') FROM ke_v3_custody", sql)
        self.assertIn("string_agg(c.object_key||chr(9)||c.id::text||chr(9)||x.receipt_sha256"
                      "||chr(9)||t.run_id||chr(9)||t.list_sha256||chr(9)||t.gate_receipt_sha256"
                      "||chr(9)||coalesce(a.head_status::text,'')||chr(10),'' "
                      "ORDER BY c.object_key COLLATE \"C\")", sql)
        self.assertIn("FROM ke_v3_retire_attempts t JOIN ke_v3_custody c ON c.id=t.custody_id "
                      "JOIN ke_v3_receipts x ON x.id=c.receipt_id", sql)
        self.assertIn("LEFT JOIN ke_v3_retire_absent a ON a.attempt_id=t.id", sql)
        self.assertIn("jsonb_agg(receipt_sha256 ORDER BY receipt_sha256)", sql)
        # Counts are plain global counts: one scoped count would hide an extra
        # retirement outside the sealed set.
        for table in ('ke_v3_receipts', 'ke_v3_custody', 'ke_v3_retire_attempts',
                      'ke_v3_retire_absent', 'ke_v3_waivers'):
            self.assertIn('count(*) FROM ' + table + ')', sql)
        # Exactly the 80 sealed keys must have left R2, and none may still be
        # named by an R2 survivor reservation.
        self.assertIn("unnest(ARRAY[{canary}]::text[]) AS k(object_key) "
                      "WHERE ke_v3_key_left_r2(k.object_key) IS TRUE", sql)
        self.assertIn("s.store='r2' AND s.bucket='stoarama' AND s.location IN ({canary})", sql)
        # Both new checks consume the one sealed set, byte-identically, and the
        # pre-existing global queue veto keeps its own exact key set too.
        self.assertEqual(sql.count('unnest(ARRAY[{canary}]::text[]) AS k(object_key)'), 1)
        self.assertEqual(sql.count('IN ({canary})'), 2)
        canary_queue = next(line for line in sql.splitlines() if "'canary_queued'" in line)
        self.assertNotIn('connection_id', canary_queue)
        # Empty aggregates are always coalesced, never NULL-typed evidence.
        self.assertEqual(sql.count('coalesce(string_agg('), 4)
        self.assertIn("coalesce(jsonb_agg(receipt_sha256 ORDER BY receipt_sha256),"
                      "'[]'::jsonb)", sql)

    def test_survivor_reservation_overlapping_a_left_r2_key_blocks(self):
        # The same sealed key can be both retired (left R2) and still named by
        # an R2 survivor reservation. The left check alone would pass; the
        # reservation fact must fail the tick on its own.
        body = guard()
        body['canary_left_r2'] = aq.CANARY_COUNT
        body['canary_reservations'] = 1
        with self.assertRaises(aq.Halt) as caught:
            aq.check_guard(body, self.binding())
        self.assertEqual(caught.exception.code, 'canary_reserved')
        self.assertEqual(caught.exception.record(),
                         {'tick': 'hold', 'code': 'canary_reserved',
                          'canary_reservations': 1})

    def test_left_r2_and_reservation_checks_are_independent_of_the_queue_veto(self):
        # A key that left R2 but is still named by an R2 survivor reservation
        # passes the left check and fails only the reservation check; the
        # unverified queue veto stays a third, separate fact.
        self.assertEqual(len(set(aq.V3_TERMINAL)), 6)
        self.assertEqual(sum(aq.V3_TERMINAL.values()), 1 + 3 * aq.CANARY_COUNT)
        body = guard()
        body['canary_left_r2'] = aq.CANARY_COUNT
        body['canary_reservations'] = 1
        body['canary_queued'] = 0
        with self.assertRaises(aq.Halt) as caught:
            aq.check_guard(body, self.binding())
        self.assertEqual(caught.exception.code, 'canary_reserved')
        body['canary_reservations'] = 0
        body['canary_queued'] = 1
        with self.assertRaises(aq.Halt) as caught:
            aq.check_guard(body, self.binding())
        self.assertEqual(caught.exception.code, 'canary_queued')

    def test_guard_statement_has_no_nested_transaction(self):
        # read_script owns BEGIN (identity guard) and ROLLBACK; a nested BEGIN in
        # the statement body would abort the whole read.
        source = (HERE / 'autoqueue.py').read_text()
        guard_block = source[source.index('GUARD_SQL = """'):source.index('def guard_read')]
        self.assertNotIn('BEGIN', guard_block)
        self.assertNotIn('ROLLBACK', guard_block)

    def test_guard_read_caps_statement_inside_helper_transaction(self):
        with unittest.mock.patch.object(aq, 'read', return_value={}) as reader:
            aq.guard_read(["managed/acct-47/cam/one.mp4"], self.binding())
        sql = reader.call_args.args[0]
        self.assertEqual(reader.call_args.args[1], 'guard')
        self.assertTrue(sql.startswith("SET LOCAL statement_timeout='5s';SELECT json_build_object("))
        self.assertNotIn('BEGIN', sql)
        self.assertNotIn('ROLLBACK', sql)

    def test_no_service_or_write_verbs_are_present(self):
        source = (HERE / 'autoqueue.py').read_text()
        for verb in ('launchctl', 'bootout', 'bootstrap', 'kill', 'unlink', 'remove('):
            self.assertNotIn(verb, source)
        self.assertNotIn('shell=True', source)

    def test_a_read_failure_holds_and_never_reaches_the_cli(self):
        binding = self.binding()
        (self.dir / 'stoaramactl').write_bytes(b'#!cli\n')
        with self.fake_helper(returncode=1, stdout='',
                              stderr='ERROR:  P0001: read identity\n') as run:
            with self.assertRaises(aq.Halt) as caught:
                aq.guard_read(['managed/acct-47/cam/one.mp4'], binding)
        self.assertEqual(caught.exception.code, 'read_failed')
        self.assertEqual(caught.exception.subject['phase'], 'guard')
        self.assertEqual(caught.exception.subject['sqlstate'], 'P0001')
        self.assertEqual(len(run.call_args_list), 1)
        # The same helper is used for every phase; only the phase label differs.
        for phase, fn in (('candidate', lambda: aq.read('SELECT 1', 'candidate', binding)),
                          ('depth', lambda: aq.read('SELECT 1', 'depth', binding))):
            with self.subTest(phase=phase), \
                 self.fake_helper(returncode=1, stdout='', stderr='ERROR:  57014: canceled\n'):
                with self.assertRaises(aq.Halt) as caught:
                    fn()
            self.assertEqual(caught.exception.subject['phase'], phase)
            self.assertEqual(caught.exception.subject['sqlstate'], '57014')

    def test_read_json_is_the_helper_decoded_row_and_refuses_anything_else(self):
        row = {'a': 1}
        binding = self.binding()
        with unittest.mock.patch.object(aq, 'read', return_value=row):
            self.assertEqual(aq.read_json('SELECT 1', 'guard', binding), row)
        # No text re-parsing and no last-line fallback: `read` already ran the
        # strict single json.loads over the whole stdout.
        for value in ('{"a": 1}', '', 'not json', None, [row], [row, row], 5):
            with self.subTest(value=value):
                with unittest.mock.patch.object(aq, 'read', return_value=value):
                    with self.assertRaises(aq.Halt):
                        aq.read_json('SELECT 1', 'guard', binding)
        with unittest.mock.patch.object(aq, 'read', return_value=[row, {'b': 2}]):
            self.assertEqual(aq.read_json('SELECT 1', 'guard', binding, many=True),
                             [row, {'b': 2}])
        with unittest.mock.patch.object(aq, 'read', return_value=row):
            with self.assertRaises(aq.Halt):
                aq.read_json('SELECT 1', 'guard', binding, many=True)

    def test_live_read_failure_is_one_typed_hold(self):
        (self.dir / 'autoqueue.lock').write_text('')
        with unittest.mock.patch.object(aq, 'D', str(self.dir)), \
             unittest.mock.patch.object(aq, 'run_tick',
                                        side_effect=RuntimeError('postgres://u:secret@h/db')), \
             unittest.mock.patch.object(aq, 'log') as logged:
            self.assertEqual(aq.main(), 1)
        logged.assert_called_once_with({'tick': 'hold', 'code': 'runtime_failed',
                                        'error_class': 'RuntimeError'})
        self.assertNotIn('secret', json.dumps(logged.call_args[0][0]))

    def test_candidates_sql_is_one_statement_without_transaction(self):
        with unittest.mock.patch.object(aq, 'skipped', return_value=set()), \
             unittest.mock.patch.object(aq, 'keep_raw_hours', return_value="(7,date '2026-07-23',14)"):
            sql = aq.candidates_sql(10, aq.canary_sql(self.keys))
        body = '\n'.join(line.split('--')[0] for line in sql.splitlines())
        self.assertEqual(body.strip()[:6], 'SELECT')
        self.assertNotIn(';', body)
        self.assertNotIn('BEGIN', body)

    def test_keep_hours_file_is_required_and_validated(self):
        with unittest.mock.patch.object(aq, 'KEEP_RAW_HOURS', str(self.dir / 'absent.tsv')):
            with self.assertRaises(aq.Halt) as caught:
                aq.keep_raw_hours()
        self.assertEqual(caught.exception.code, 'keep_hours_missing')
        (self.dir / 'keep-raw-hours.tsv').write_text(
            'stream_id\tlocal_date\tdelivery_hour\n7\t2026-07-23\t13\n')
        with self.assertRaises(aq.Halt) as caught:
            aq.keep_raw_hours()
        self.assertEqual(caught.exception.code, 'keep_hours_invalid')

    def test_skip_file_must_be_integers(self):
        (self.dir / 'skip-source-ids.txt').write_text('1 2 x\n')
        with self.assertRaises(aq.Halt) as caught:
            aq.skipped()
        self.assertEqual(caught.exception.code, 'skip_file_invalid')

    def test_no_production_entrypoint_runs_on_import(self):
        self.assertIn("if __name__ == '__main__':", (HERE / 'autoqueue.py').read_text())
        self.assertTrue(callable(aq.main))


if __name__ == '__main__':
    unittest.main()
