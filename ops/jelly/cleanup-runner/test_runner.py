import copy
import datetime
import hashlib
import errno
import io
from datetime import timedelta
import importlib.util
import json
import sys
import os
import random
import shutil
import subprocess
from types import SimpleNamespace
from pathlib import Path
import tempfile
import types
import threading
import unittest
from unittest.mock import patch
from zoneinfo import ZoneInfo

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / 'finish'))
from cli_exec_guard import install_guard, guard_test_module
install_guard()

spec = importlib.util.spec_from_file_location('runner', Path(__file__).with_name('runner.py'))
r = importlib.util.module_from_spec(spec)
spec.loader.exec_module(r)
_admission_spec = importlib.util.spec_from_file_location('finish_admission_fixture', Path(__file__).resolve().parents[1] / 'finish/admission.py')
FINISH_ADMISSION = importlib.util.module_from_spec(_admission_spec)
_admission_spec.loader.exec_module(FINISH_ADMISSION)
NOW = r.timestamp('2026-11-11T12:00:00+00:00')
PREPARER = r.Runner(Path(__file__).resolve().parents[3], Path('.')).preparer()
# The active 20-day window shape: 20 local days, not the legacy 28.
WINDOWS = {3: (r.timestamp('2026-09-01T00:00:00+00:00'), r.timestamp('2026-09-21T00:00:00+00:00'))}


def pin_authority(job):
    """A fixture's keep-window authority, shaped like load_day_windows' answer.

    Production reads the served ledger (0290) and the pin is never a window. A
    fixture that builds clips from the reviewed pin therefore installs the
    ledger whose first keep day IS that pin's start, so the geometry is the same
    and only the source of the edges differs. Tests that assert the authority
    itself use the DB fixtures, not this."""
    job.windows = {sid: (r.timestamp(row['start_at']), r.timestamp(row['end_at']))
                   for sid, row in job.pinned_rows.items()}
    job.timezones = dict(job.pinned_timezones)
    job.keep_everything = {sid for sid, row in job.pinned_rows.items() if row['keep_everything'] is True}
    return job.windows

_bound_cli_fixture = patch.object(r, 'bound_launcher', return_value=Path('/fixture/stoaramactl.bin'))

def setUpModule():
    guard_test_module()
    _bound_cli_fixture.start()

def tearDownModule():
    _bound_cli_fixture.stop()


class DBEgressDiagnosticTests(unittest.TestCase):
    def test_changed_egress_requires_two_matching_probes(self):
        for addresses, changed in [(['203.0.113.20', '203.0.113.20'], True),
                                   (['203.0.113.10', '203.0.113.10'], False),
                                   (['203.0.113.20', '203.0.113.21'], False),
                                   (['not an ip', '203.0.113.20'], False)]:
            with self.subTest(addresses=addresses), patch.dict(os.environ, {'STOARAMA_DB_EXPECTED_IPV4': '203.0.113.10'}), \
                    patch.object(r.subprocess, 'run', side_effect=[SimpleNamespace(stdout=a.encode()) for a in addresses]) as probe:
                result = r.db_egress_change()
                self.assertEqual(bool(result), changed)
                if changed:
                    self.assertIn('expected 203.0.113.10, observed 203.0.113.20', result)
                self.assertLessEqual(probe.call_count, 2)
                for call in probe.call_args_list:
                    self.assertEqual(call.kwargs['env'], {})
                    self.assertEqual(call.kwargs['timeout'], 4)

    def test_failure_alert_reports_changed_ip_only_after_containment(self):
        with tempfile.TemporaryDirectory() as root:
            job = FakeRunner(root)
            def diagnostic():
                self.assertIn('OFF', job.events)
                return ' — DB external egress changed'
            with patch.object(r, 'db_egress_change', side_effect=diagnostic), \
                    patch.object(job, 'notify') as notify:
                job.fail('database connection or transaction unavailable')
                notify.assert_called_once_with('STOPPED: owner review required — DB external egress changed')
            self.assertTrue((job.root / 'STOP').exists())
            self.assertEqual(job.status['last_error'], 'database connection or transaction unavailable')

    def test_persistent_db_outage_alerts_before_containment_finishes(self):
        with tempfile.TemporaryDirectory() as root:
            job = FakeRunner(root)
            attempts = []
            def off(*args, **kwargs):
                attempts.append('OFF')
                if len(attempts) <= 2:
                    raise r.Halt('database connection or transaction unavailable')
            def diagnostic():
                self.assertEqual(attempts, ['OFF'])
                return ' — DB external egress changed'
            with patch.object(job, 'master', side_effect=off), patch.object(r.time, 'sleep'), \
                    patch.object(r, 'db_egress_change', side_effect=diagnostic) as probe, \
                    patch.object(job, 'notify') as notify:
                job.fail('database connection or transaction unavailable')
                self.assertEqual(probe.call_count, 1)
                self.assertEqual(notify.call_args_list[0].args[0],
                                 'Owned execution stop unconfirmed; supervising until contained — DB external egress changed')
                self.assertEqual(notify.call_args_list[1].args[0], notify.call_args_list[0].args[0])
            self.assertEqual(len(attempts), 3)
            self.assertTrue((job.root / 'STOP').exists())

    def test_unconfigured_or_unavailable_diagnostic_never_masks_failure(self):
        with patch.dict(os.environ, {}, clear=True), patch.object(r.subprocess, 'run') as probe:
            self.assertEqual(r.db_egress_change(), '')
            probe.assert_not_called()
        with patch.dict(os.environ, {'STOARAMA_DB_EXPECTED_IPV4': '203.0.113.10'}), \
                patch.object(r.subprocess, 'run', side_effect=subprocess.TimeoutExpired('curl', 4)):
            self.assertEqual(r.db_egress_change(), '')


def fixture():
    item = dict(kind='raw', source_id=1, stream_id=3, size_bytes=100,
                sha256='a'*64, start_at='2026-08-01T00:00:00+00:00',
                end_at='2026-08-01T01:00:00+00:00', object_key='clips/1',
                bucket='stoarama', relative_path='stream/1.mp4', source_ids=[1])
    row = dict(ordinal=1, state='would_delete', recovery='r2_md5_etag_matched',
               delete_ever_issued=False, updated_at=NOW.isoformat())
    p = dict(id=42, items=[item], results=[row], mode='dry_run', policy_current=True,
             policy_sha256=r.POLICY_SHA, plan_sha256='b'*64, allow_nas_only=False,
             master_deletion_enabled=True, approval_reason='', approved_until=(NOW+timedelta(hours=24)).isoformat())
    c = copy.deepcopy(item)
    c['sources'] = [dict(source_id=1, stream_id=3, bucket='stoarama', start_at=item['start_at'], end_at=item['end_at'])]
    return p, dict(items=[c], protected_overlap=0,delivery_keep_overlap=0)


def refused(row):
    row.update(state='keep', delete_ever_issued=True, outcome={
        'outcome': 'unverified', 'unlink_attempted': False,
        'refusal_protocol': 1, 'refusal_reason': 'local_guard'})


def plan_with_refusals(plan, total, ordinals):
    item, row = plan['items'][0], plan['results'][0]
    plan['items'] = [dict(item, source_id=n) for n in range(1, total+1)]
    plan['results'] = [dict(copy.deepcopy(row), ordinal=n, state='deleted', delete_ever_issued=True, outcome={})
                       for n in range(1, total+1)]
    for n in ordinals: refused(plan['results'][n-1])


class Keep20PolicyTests(unittest.TestCase):
    def test_policy_path_and_digest_are_the_active_20_day_pin(self):
        self.assertEqual(r.POLICY, 'backend/internal/api/nas_cleanup_keep20_policy.json')
        self.assertEqual(r.POLICY_SHA, 'bcc670a34024c2f8e2ba3df2566397f370d03e93ff33a7bb828c4b83eb123393')
        self.assertIn('window 20', r.REASON)

    def test_load_policy_keeps_every_stream_window(self):
        repo = Path(__file__).resolve().parents[3]
        raw = (repo / r.POLICY).read_bytes()
        job = r.Runner(Path('.'), Path(tempfile.mkdtemp()))
        self.addCleanup(shutil.rmtree, job.root)
        with patch.object(r, 'command', side_effect=lambda argv, **kw: (repo / argv[-1].split(':', 1)[1]).read_bytes()):
            job.load_policy()
        # load_policy is identity only; the window edges come from the authority.
        pin_authority(job)
        self.assertEqual(len(job.windows), 109)
        self.assertIn(78, job.keep_everything)
        self.assertNotIn(3, job.keep_everything)
        self.assertEqual((job.timezones[3], job.folders['99991_asia_japan_tokyo_shinjuku9']), ('Asia/Tokyo', 3))
        # 78 is keep-everything: its NAS copies keep the same 20-day window.
        self.assertEqual(job.windows[78][0].isoformat(), '2026-08-23T15:00:00+00:00')
        self.assertEqual(job.windows[3][0].isoformat(), '2026-09-15T15:00:00+00:00')
        self.assertEqual(job.windows[3][1].isoformat(), '2026-10-05T15:00:00+00:00')


class DecisionTests(unittest.TestCase):
    def test_17234_catalog_only_ranking_cache_is_rebuilt_for_reviewed_scope(self):
        with tempfile.TemporaryDirectory() as tmp:
            job = r.Runner(Path('.'), Path(tmp))
            job.windows = {17234: WINDOWS[3]}
            bucket = os.environ.get('R2_BUCKET', 'stoarama')
            legacy = r.hashlib.sha256((r.POLICY_SHA + '\n' + bucket).encode()).hexdigest()
            path = job.root / 'stream-summaries' / legacy / '17234' / 'summary.json'
            path.parent.mkdir(parents=True)
            summary = dict(policy_sha256=r.POLICY_SHA, bucket=bucket, streams=[17234],
                           observed_at_epoch=r.time.time(), recoverable_files=50, recoverable_bytes=29585000000)
            path.write_text(json.dumps(summary))

            def prepare(argv, **kwargs):
                self.assertIn('--summary-only', argv)
                new_path = Path(argv[argv.index('--out')+1]) / 'summary.json'
                new_path.parent.mkdir(parents=True, exist_ok=True)
                new_path.write_text(json.dumps(dict(summary, recoverable_files=0, recoverable_bytes=0)))

            with patch.object(r, 'command', side_effect=prepare) as call:
                self.assertEqual(job.stream_order(), [17234])
                self.assertEqual(call.call_count, 1)
            self.assertEqual(json.loads(path.read_text())['recoverable_files'], 50)

    def test_stream_order_uses_cached_bytes_per_file_not_stream_id_or_total(self):
        with tempfile.TemporaryDirectory() as tmp:
            job = r.Runner(Path('.'), Path(tmp))
            job.windows = {5: WINDOWS[3], 3: WINDOWS[3], 4: WINDOWS[3], 6: WINDOWS[3]}
            job.query = lambda *_: self.fail('stream ordering must not query the catalog')
            for sid, files, size in [(3, 100, 1000), (4, 2, 100), (5, 1, 50), (6, 0, 0)]:
                path = job.stream_summary_path(sid)
                path.parent.mkdir(parents=True)
                path.write_text(json.dumps(dict(policy_sha256=r.POLICY_SHA, bucket=os.environ.get('R2_BUCKET', 'stoarama'),
                    streams=[sid], observed_at_epoch=r.time.time(), recoverable_files=files, recoverable_bytes=size)))
            with patch.object(r, 'command', side_effect=AssertionError('cache should be reused')):
                self.assertEqual(job.stream_order(), [4, 5, 3, 6])

    def test_stream_order_refreshes_expired_summaries_one_stream_at_a_time(self):
        with tempfile.TemporaryDirectory() as tmp:
            job = r.Runner(Path('.'), Path(tmp))
            job.windows = WINDOWS
            path = job.stream_summary_path(3)
            path.parent.mkdir(parents=True)
            summary = dict(policy_sha256=r.POLICY_SHA, bucket=os.environ.get('R2_BUCKET', 'stoarama'),
                           streams=[3], observed_at_epoch=0, recoverable_files=1, recoverable_bytes=10)
            path.write_text(json.dumps(summary))
            def prepare(argv, **kwargs):
                self.assertIn('--summary-only', argv)
                self.assertEqual(argv[argv.index('--stream')+1], '3')
                self.assertNotIn('--submit', argv)
                summary['observed_at_epoch'] = r.time.time()
                path.write_text(json.dumps(summary))
            with patch.object(r, 'command', side_effect=prepare) as call:
                self.assertEqual(job.stream_order(), [3])
                self.assertEqual(call.call_count, 1)
            summary['recoverable_files'] = True
            path.write_text(json.dumps(summary))
            with self.assertRaises(r.Halt):
                job.stream_order()

    def test_plan_cap_is_the_server_per_plan_bound(self):
        # The rolling 24h deletion cap is gone; only the per-plan size bound
        # remains, matching the server's nasCleanupMaxPlanBytes.
        self.assertEqual(r.PLAN_CAP, 2_000_000_000_000)
        self.assertFalse(hasattr(r, 'DAY_CAP'))
        self.assertFalse(hasattr(r, 'budget_permits'))
        p, cat = fixture()
        self.assertTrue(r.verify(p, cat, WINDOWS, NOW) > 0)
        for size in (0, r.PLAN_CAP + 1):
            oversized = dict(p, items=[dict(p['items'][0], size_bytes=size)])
            with self.assertRaises(r.Halt):
                r.verify(oversized, cat, WINDOWS, NOW)

    def test_boundary_is_outside_but_overlap_is_kept(self):
        self.assertTrue(r.outside(3, '2026-08-31T23:00:00Z', '2026-09-01T00:00:00Z', WINDOWS))
        self.assertTrue(r.outside(3, '2026-09-21T00:00:00Z', '2026-09-21T01:00:00Z', WINDOWS))
        self.assertFalse(r.outside(3, '2026-08-31T23:00:00Z', '2026-09-01T00:00:01Z', WINDOWS))

    def test_verifier_passes_dry_run_recovery_proofs(self):
        for recovery in ('r2_sha_verified', 'r2_md5_etag_matched', 'r2_name_size_matched'):
            p, cat = fixture()
            p['results'][0]['recovery'] = recovery
            self.assertEqual(r.verify(p, cat, WINDOWS, NOW), 100)

    def test_verifier_rejects_incomplete_or_uncertain_evidence(self):
        mutations = [
            lambda p,c: p.update(items=[]),
            lambda p,c: p['results'].append(copy.deepcopy(p['results'][0])),
            lambda p,c: p['results'][0].update(ordinal=2),
            lambda p,c: p['results'][0].update(delete_ever_issued=True),
            lambda p,c: p['results'][0].update(recovery='r2_etag_bound'),
            lambda p,c: p['results'][0].update(recovery='r2_name_size_etag_bound'),
            lambda p,c: p['results'][0].update(updated_at=(NOW-timedelta(hours=20)).isoformat()),
            lambda p,c: p['results'][0].update(updated_at=(NOW+timedelta(seconds=1)).isoformat()),
            lambda p,c: p.update(policy_current=False),
            lambda p,c: p.update(policy_sha256='c'*64),
            lambda p,c: p.update(allow_nas_only=True),
            lambda p,c: c.update(protected_overlap=1),
            lambda p,c: c.update(delivery_keep_overlap=1),
            lambda p,c: c.update(items=[]),
            lambda p,c: c['items'][0].update(sha256='c'*64),
            lambda p,c: c['items'][0].update(sources=[]),
            lambda p,c: c['items'][0]['sources'][0].update(stream_id=4),
            lambda p,c: c['items'][0]['sources'][0].update(end_at='2026-09-02T00:00:00Z'),
        ]
        for mutate in mutations:
            p, cat = fixture()
            mutate(p, cat)
            with self.subTest(mutation=mutate), self.assertRaises(r.Halt):
                r.verify(p, cat, WINDOWS, NOW)

    def test_raw_and_collated_catalog_bounds_are_recomputed(self):
        for kind in ('raw', 'collated'):
            p, cat = fixture()
            p['items'][0]['kind'] = cat['items'][0]['kind'] = kind
            p['items'][0]['end_at'] = cat['items'][0]['end_at'] = '2026-09-02T00:00:00Z'
            with self.assertRaises(r.Halt):
                r.verify(p, cat, WINDOWS, NOW)

    def test_every_nonpermitting_dry_state_stops(self):
        for state in ('keep', 'conflict', 'missing', 'unverified', 'deleted', 'delete_issued', 'media_deleted_sidecar_failed', 'unknown'):
            p, _ = fixture()
            p['results'][0]['state'] = state
            with self.subTest(state=state), self.assertRaises(r.Halt):
                r.dry_state(p)

    def test_pending_dry_run_waits(self):
        p, _ = fixture()
        p['results'][0]['state'] = 'leased'
        self.assertFalse(r.dry_state(p))

    def test_unverified_recovery_waits_only_while_dry_run_in_progress(self):
        for state in ('pending', 'leased', 'would_delete', 'conflict'):
            p, _ = fixture()
            p['results'][0]['recovery'] = 'r2_present_unverified'
            p['items'].append(copy.deepcopy(p['items'][0]))
            p['results'].append(dict(p['results'][0], ordinal=2, state=state,
                                     recovery='r2_sha_verified'))
            with self.subTest(state=state):
                if state in ('pending', 'leased'):
                    self.assertFalse(r.dry_state(p))
                else:
                    with self.assertRaises(r.Halt):
                        r.dry_state(p)

    def test_other_unverified_recovery_still_fails_during_progress(self):
        for recovery in ('unchecked', 'nas_only_at_check', 'conflict', 'unknown'):
            p, _ = fixture()
            p['results'][0]['recovery'] = recovery
            p['items'].append(copy.deepcopy(p['items'][0]))
            p['results'].append(dict(p['results'][0], ordinal=2, state='pending'))
            with self.subTest(recovery=recovery), self.assertRaises(r.Halt):
                r.dry_state(p)

    def test_wait_for_recovery_is_bounded_by_dry_run_deadline(self):
        with tempfile.TemporaryDirectory() as root:
            job = FakeRunner(root)
            job.p['results'][0]['recovery'] = 'r2_present_unverified'
            job.p['items'].append(copy.deepcopy(job.p['items'][0]))
            job.p['results'].append(dict(job.p['results'][0], ordinal=2, state='pending'))
            with patch.object(r.time, 'monotonic', side_effect=[0, 1, 20*3600]), \
                 patch.object(r.time, 'sleep') as sleep, \
                 self.assertRaisesRegex(r.Halt, 'dry run timed out'):
                r.Runner.await_dry(job, 42)
            sleep.assert_called_once_with(60)

    def test_only_explicit_expiry_reasons_allow_replanning(self):
        p, _ = fixture()
        p['mode'] = 'paused'
        for reason in ('auto-paused: approval expired; prior approval', 'auto-paused: execution lease expired without a report'):
            p['approval_reason'] = reason
            self.assertEqual(r.execution_state(p), 'expired')
        for reason in ('', 'manual pause', 'auto-paused: item observed conflict', 'lease expired maybe'):
            p['approval_reason'] = reason
            self.assertEqual(r.execution_state(p), 'anomaly')

    def test_deleted_requires_ever_issued_and_valid_mode(self):
        p, _ = fixture()
        p['mode'] = 'enabled'
        p['results'][0].update(state='deleted', delete_ever_issued=True)
        self.assertEqual(r.execution_state(p), 'done')
        p['mode'] = 'retired'
        with self.assertRaises(r.Halt):
            r.execution_state(p)

    def test_certified_refusal_runs_with_remainder_and_completes_with_deletions(self):
        p, _ = fixture()
        p.update(mode='enabled')
        refused(p['results'][0])
        p['results'].append(dict(ordinal=2, state='pending', delete_ever_issued=False))
        p['items'].append(dict(p['items'][0], source_id=2))
        self.assertEqual(r.execution_state(p), 'running')
        p['results'][1].update(state='deleted', delete_ever_issued=True)
        self.assertEqual(r.execution_state(p), 'done')
        p['mode'] = 'paused'
        for reason in ('completed: all items deleted or kept',
                       'batch-completed: batch 12 plan finished cleanly'):
            p['approval_reason'] = reason
            self.assertEqual(r.execution_state(p), 'done')
        p['approval_reason'] = 'auto-paused: contradictory receipt'
        self.assertEqual(r.execution_state(p), 'anomaly')

    def test_keep_requires_certified_non_unlink_evidence(self):
        for change in ({'refusal_protocol': 0}, {'unlink_attempted': True},
                       {'outcome': 'deleted'}, {'refusal_reason': 'observation_replayed'}):
            p, _ = fixture()
            p['mode'] = 'enabled'
            refused(p['results'][0])
            p['results'][0]['outcome'].update(change)
            with self.subTest(change=change), self.assertRaises(r.Halt):
                r.execution_state(p)


class FakeRunner(r.Runner):
    """Exercise orchestration without any network, DB or subprocess access."""
    def __init__(self, root, dry_run=False):
        self.root = Path(root)
        self.status = {'current_plan': None, 'last_error': None, 'owner_id': '00000000-0000-0000-0000-000000000001'}
        self.dry_run = dry_run
        self.ke_day = False
        self.stopping = False
        self.lock = None
        self.ownership_unreadable = False
        self.windows = WINDOWS
        self.events = []
        self.p, self.cat = fixture()
        self.finish_state = self.root / 'finish'
        self.finish_state.mkdir()
        self.picks = [42, None]
        self.owner_validated = True

    def finish_admission(self): return FINISH_ADMISSION
    def _finish_health(self, admission): return {'active': {}}
    def finish_health(self): pass
    def validate_owner(self): self.owner_validated = True
    def load_policy(self): pass
    def load_day_windows(self): return self.windows
    def initialize(self): pass
    def check_delivery(self): pass
    def active(self):
        return {'plans': [self.p['id']] if self.p['mode'] == 'enabled' else [], 'batches': 0}
    def idle(self): self.events.append('idle')
    def progress(self): pass
    def client_aborts(self): return 0
    def catalog(self, plan): return self.cat
    def plan(self, pid): return self.p
    def pick(self, lookahead=False): return self.picks.pop(0) if self.picks else None
    def stream_order(self): return sorted(self.windows)
    def await_dry(self, pid): return self.p
    def master(self, enabled, emergency=False):
        self.events.append('ON' if enabled else 'OFF')
    def api(self, method, path, body=None):
        self.events.append(path)
        if path.endswith('/control'):
            self.assert_enable = body
            self.p.update(mode=body['mode'], approval_reason=body['reason'])
        if path.endswith('/close'):
            self.p['mode'] = 'retired'
        return {'id': self.p['id'], 'plan_sha256': self.p['plan_sha256'], 'mode': 'retired'}
    def monitor(self, pid):
        self.events.append('monitor')
        self.p['mode'] = 'paused'
        self.p['approval_reason'] = 'completed: all items deleted'
        self.p['results'][0].update(state='deleted', delete_ever_issued=True)
        self.finish(self.p)
    def drain(self, pid): pass
    def recovery(self, plan): self.events.append('recovery')
    def notify(self, subject): self.events.append('notify')


class LoopTests(unittest.TestCase):
    def test_lookahead_is_admitted_off_and_never_enabled_before_current_close(self):
        with tempfile.TemporaryDirectory() as root, patch.object(r, 'utcnow', return_value=NOW):
            job = FakeRunner(root)
            successor = copy.deepcopy(job.p)
            successor['id'] = 43
            successor['plan_sha256'] = 'c' * 64
            job.picks = [42, 43]
            def pick(lookahead=False):
                if lookahead:
                    self.assertEqual(job.p['mode'], 'dry_run')
                    self.assertEqual([e for e in job.events if e in {'ON', 'OFF'}][-1], 'OFF')
                    self.assertTrue(job.status['lookahead_pending'])
                return job.picks.pop(0) if job.picks else None
            job.pick = pick
            original_monitor = job.monitor
            def monitor(pid):
                if pid == 42:
                    self.assertEqual(job.status['next_plan'], 43)
                    original_monitor(pid)
                    self.assertIsNone(job.status['current_plan'])
                    self.assertIn('plans/42/close', job.events)
                    job.p = successor
                else:
                    self.assertEqual(pid, 43)
                    original_monitor(pid)
            job.monitor = monitor
            job.run()
            self.assertLess(job.events.index('plans/42/close'), job.events.index('plans/43/control'))
            self.assertEqual(job.events.count('OFF'), 3)
            self.assertIsNone(job.status['next_plan'])

    def test_interrupted_lookahead_requires_owner_reconciliation_after_off(self):
        with tempfile.TemporaryDirectory() as root:
            job = FakeRunner(root)
            job.status['lookahead_pending'] = True
            job.pick = lambda **kw: self.fail('admitted another lookahead after ambiguous admission')
            with self.assertRaisesRegex(r.Halt, 'lookahead admission interrupted'):
                job.run()
            self.assertEqual(job.events, ['OFF'])

    def test_failed_successor_check_stops_monitoring_current_execution(self):
        with tempfile.TemporaryDirectory() as root:
            job = FakeRunner(root)
            job.p.update(mode='enabled', master_deletion_enabled=True)
            bad = copy.deepcopy(job.p)
            bad.update(id=43, mode='dry_run')
            bad['results'][0]['state'] = 'conflict'
            job.status.update(current_plan=42, next_plan=43, live_commit='a'*40)
            job.plan = lambda pid: job.p if pid == 42 else bad
            job.live = lambda: {'commit': {'id': 'a'*40}}
            with self.assertRaisesRegex(r.Halt, 'non-permitting item'):
                r.Runner.monitor(job, 42)

    def test_empty_lookahead_keeps_current_reservations_and_uses_atomic_admission(self):
        with tempfile.TemporaryDirectory() as root:
            job = FakeRunner(root)
            job.repo = Path(root)
            job.status['current_plan'] = 42
            queries, commands = [], []
            job.query = lambda sql: queries.append(sql) or []
            def command(args, **kwargs):
                commands.append(args)
                out = Path(args[args.index('--out') + 1])
                out.mkdir(parents=True, exist_ok=True)
                (out / 'summary.json').write_text(json.dumps(dict(receipts=[], rejected_at_admission=[])))
            with patch.object(r, 'command', side_effect=command):
                self.assertIsNone(r.Runner.pick(job, lookahead=True))
            self.assertEqual(len(queries), 1, 'lookahead attempted completion verification with current work reserved')
            self.assertIn('id<>42', queries[0])
            self.assertTrue(all('--atomic-admission' in args for args in commands))

    def test_pick_skips_nasonly_plans(self):
        with tempfile.TemporaryDirectory() as root:
            job = FakeRunner(root)
            job.repo = Path(root)
            job.windows = {3: None, 4: None}
            job.status['current_plan'] = None
            queries = []
            job.query = lambda sql: queries.append(sql) or []
            labels = iter(['k28auto-x-s3-raw-nasonly-0001', 'k28auto-x-s4-raw-0001'])
            ids = iter([1405, 1406])
            def command(args, **kwargs):
                out = Path(args[args.index('--out') + 1])
                out.mkdir(parents=True, exist_ok=True)
                (out / 'summary.json').write_text(json.dumps(dict(
                    receipts=[dict(id=next(ids), label=next(labels))], rejected_at_admission=[])))
            with patch.object(r, 'command', side_effect=command):
                self.assertEqual(r.Runner.pick(job, lookahead=True), 1406)
            self.assertIn("NOT LIKE '%-nasonly-%'", queries[0])

    def isolation_job(self, root, windows):
        job = FakeRunner(root)
        job.repo = Path(__file__).resolve().parents[3]
        job.windows = dict.fromkeys(windows)
        job.query = lambda *a, **k: []
        return job

    def preparer_exits(self, outcomes):
        """Fake preparer: an int is its exit code; a str is the admitted label."""
        def command(args, **kwargs):
            outcome = outcomes.pop(args[args.index('--stream') + 1])
            if not isinstance(outcome, str):
                raise r.CommandFailed(outcome)
            out = Path(args[args.index('--out') + 1])
            out.mkdir(parents=True)
            (out / 'summary.json').write_text(json.dumps(dict(
                receipts=[dict(id=1406, label=outcome)], rejected_at_admission=[])))
        return command

    def test_admission_rejection_is_still_a_stop(self):
        with tempfile.TemporaryDirectory() as root:
            job = self.isolation_job(root, [3, 4])
            outcomes = {'3': 1, '4': 'k28auto-x-s4-raw-0001'}
            with patch.object(r, 'command', side_effect=self.preparer_exits(outcomes)):
                with self.assertRaisesRegex(r.Halt, 'local command failed'):
                    r.Runner.pick(job)
            self.assertIn('4', outcomes, 'continued to another stream after a failed admission check')
            self.assertNotIn('deferred_streams', job.status)

    def test_non_dictionary_deferrals_are_unreadable_ownership_state(self):
        with tempfile.TemporaryDirectory() as root:
            raw=json.dumps({'current_plan': None, 'last_error': None, 'deferred_streams': [3]})
            path=Path(root)/'status.json';path.write_text(raw)
            job=r.Runner(Path('.'),Path(root))
            with self.assertRaisesRegex(r.Halt,'ownership unreadable'):job.initialize()
            with self.assertRaisesRegex(r.Halt,'must be preserved'):job.save('failed')
            self.assertEqual(path.read_text(),raw);job.lock.close()

    def test_atomic_409_excludes_stream_persistently_and_admits_other_stream(self):
        with tempfile.TemporaryDirectory() as root:
            job = self.isolation_job(root, [3, 4])
            good = self.preparer_exits({'4': 'k28auto-x-s4-raw-0001'})
            calls = []
            def prepare(args, **kwargs):
                sid = args[args.index('--stream') + 1]
                calls.append(sid)
                if sid == '4':
                    return good(args, **kwargs)
                out = Path(args[args.index('--out') + 1]); out.mkdir(parents=True)
                label = args[args.index('--label-prefix') + 1] + '-s3-raw-0001'
                (out / 'admission-rejected.json').write_text(json.dumps(dict(http_status=409, stream_id=3,
                    label=label, reason='protected identity', rejected_at_epoch=1)))
                raise r.CommandFailed(5)
            with patch.object(r, 'command', side_effect=prepare):
                self.assertEqual(r.Runner.pick(job, lookahead=True), 1406)
            self.assertEqual(calls, ['3', '4'])
            self.assertEqual(job.status['excluded_streams']['3']['reason'], 'protected identity')
            self.assertFalse(job.stream_ready(3))
            restored = r.Runner(job.repo, Path(root))
            restored.initialize()
            try:
                self.assertFalse(restored.stream_ready(3))
                restored.windows = job.windows
                restored.query = lambda sql, *a: 0 if 'count(*)' in sql else []
                restored.stream_order = lambda: [3]
                restored.confirm_empty = lambda: self.fail('excluded supply claimed complete')
                self.assertIsNone(restored.pick())
                self.assertEqual(restored.status['phase'], 'excluded_streams_remaining')
            finally:
                restored.lock.close()

    def test_excluded_unenabled_current_or_successor_never_enables_but_issued_stops(self):
        for saved in ('current_plan', 'next_plan'):
            with tempfile.TemporaryDirectory() as root, patch.object(r, 'utcnow', return_value=NOW):
                job = FakeRunner(root)
                job.status.update(excluded_streams={'3': dict(http_status=409, stream_id=3,
                    reason='protected', label='rejected')}, **{saved: 42})
                job.picks = [None]
                job.run()
                self.assertNotIn('ON', job.events)
                self.assertEqual(job.status['parked_unenabled_plan'], 42)
                self.assertEqual(job.status['phase'], 'excluded_streams_remaining')
        with tempfile.TemporaryDirectory() as root:
            job = FakeRunner(root)
            job.status['excluded_streams'] = {'3': {}}
            job.p['results'][0]['delete_ever_issued'] = True
            with self.assertRaisesRegex(r.Halt, 'issued deletions'):
                job.excluded_plan(job.p)
            self.assertNotIn('parked_unenabled_plan', job.status)

    def test_lookahead_exclusion_prevents_current_enable_and_unrelated_pending_still_stops(self):
        with tempfile.TemporaryDirectory() as root, patch.object(r, 'utcnow', return_value=NOW):
            job = FakeRunner(root)
            def pick(lookahead=False):
                if lookahead:
                    job.status['excluded_streams'] = {'3': {}}
                    return None
                return None if job.status.get('excluded_streams') else 42
            job.pick = pick
            job.run()
            self.assertNotIn('ON', job.events)
        with tempfile.TemporaryDirectory() as root:
            job = self.isolation_job(root, [])
            job.status['excluded_streams'] = {'3': {}}
            job.query = lambda sql: 1 if 'count(*)' in sql else []
            with self.assertRaisesRegex(r.Halt, 'reserved or uncertain'):
                r.Runner.pick(job)

    def test_excluded_plan_waits_for_complete_dry_run_before_parking(self):
        with tempfile.TemporaryDirectory() as root, patch.object(r, 'utcnow', return_value=NOW):
            job = FakeRunner(root)
            job.status.update(current_plan=42, excluded_streams={'3': {}})
            job.p['results'][0]['state'] = 'leased'
            job.picks = [None]
            observed = []
            def finish_dry(pid):
                self.assertNotIn('parked_unenabled_plan', job.status)
                observed.append(pid)
                job.p['results'][0]['state'] = 'would_delete'
                return job.p
            job.await_dry = finish_dry
            job.run()
            self.assertEqual(observed, [42])
            self.assertNotIn('ON', job.events)
            self.assertEqual(job.status['parked_unenabled_plan'], 42)

    def test_rejection_without_evidence_or_outside_admission_still_stops(self):
        with tempfile.TemporaryDirectory() as root:
            job = self.isolation_job(root, [3])
            with patch.object(r, 'command', side_effect=r.CommandFailed(5)):
                with self.assertRaises(FileNotFoundError):
                    r.Runner.pick(job)
                with self.assertRaisesRegex(r.Halt, 'outside atomic admission'):
                    job.prepare_stream(3, ['--summary-only', '--out', root])
            self.assertNotIn('excluded_streams', job.status)

    def test_ambiguous_submission_timeout_or_unknown_failure_still_stops(self):
        for code in (None, 1, 3, 4):
            with tempfile.TemporaryDirectory() as root:
                job = self.isolation_job(root, [3, 4])
                with patch.object(r, 'command', side_effect=self.preparer_exits({'3': code})):
                    with self.assertRaisesRegex(r.Halt, 'local command failed'):
                        r.Runner.pick(job)
                self.assertNotIn('deferred_streams', job.status)

    def test_legacy_deferral_stops_before_any_work(self):
        with tempfile.TemporaryDirectory() as root:
            job = FakeRunner(root)
            job.status['deferred_streams'] = {'3': {'retry_after': 0, 'failures': 1}}
            job.pick = lambda **kw: self.fail('picked work after a prior failed check')
            with self.assertRaisesRegex(r.Halt, 'prior deferred failure'):
                job.run()
            self.assertNotIn('ON', job.events)

    def test_ranking_read_failure_stops_before_cached_other_stream(self):
        with tempfile.TemporaryDirectory() as root:
            job = r.Runner(Path(__file__).resolve().parents[3], Path(root))
            job.windows = {3: WINDOWS[3], 4: WINDOWS[3]}
            path = job.stream_summary_path(4)
            path.parent.mkdir(parents=True)
            path.write_text(json.dumps(dict(policy_sha256=r.POLICY_SHA, bucket=os.environ.get('R2_BUCKET', 'stoarama'),
                streams=[4], observed_at_epoch=r.time.time(), recoverable_files=1, recoverable_bytes=10)))
            with patch.object(r, 'command', side_effect=r.CommandFailed(4)):
                with self.assertRaisesRegex(r.Halt, 'local command failed'):
                    job.stream_order()
            self.assertNotIn('deferred_streams', job.status)

    def test_lookahead_read_failure_stops_before_enable(self):
        with tempfile.TemporaryDirectory() as root, patch.object(r, 'utcnow', return_value=NOW):
            job = FakeRunner(root)
            job.status['current_plan'] = 42
            job.pick = lambda **kw: (_ for _ in ()).throw(r.CommandFailed(4))
            with self.assertRaisesRegex(r.Halt, 'local command failed'):
                job.run()
            self.assertNotIn('ON', job.events)
            self.assertTrue(job.status['lookahead_pending'])
            self.assertEqual(job.status['current_plan'], 42)

    def test_command_failure_logs_privately_and_halts(self):
        with tempfile.TemporaryDirectory() as root:
            log = Path(root) / 'command-failures.log'
            with patch.object(r, 'COMMAND_FAILURE_LOG', log):
                with self.assertRaisesRegex(r.Halt, 'local command failed'):
                    r.command([sys.executable, '-c', 'import sys; sys.stderr.write("boom-detail"); sys.exit(3)'])
            row = json.loads(log.read_text().splitlines()[0])
            self.assertEqual(row['returncode'], 3)
            self.assertIn('boom-detail', row['stderr_tail'])
            self.assertEqual(oct(log.stat().st_mode & 0o777), '0o600')

    def test_preparer_gets_long_timeout(self):
        with tempfile.TemporaryDirectory() as root:
            job = FakeRunner(root)
            job.repo = Path(root)
            job.windows = {3: None}
            job.status['current_plan'] = None
            job.query = lambda sql: []
            seen = []
            def command(args, **kwargs):
                seen.append(kwargs.get('timeout'))
                out = Path(args[args.index('--out') + 1])
                out.mkdir(parents=True, exist_ok=True)
                (out / 'summary.json').write_text(json.dumps(dict(receipts=[], rejected_at_admission=[])))
            with patch.object(r, 'command', side_effect=command):
                r.Runner.pick(job, lookahead=True)
            self.assertEqual(seen, [r.PREPARE_TIMEOUT_SEC])

    def test_batch_order_and_approval_digest(self):
        with tempfile.TemporaryDirectory() as root, patch.object(r, 'utcnow', return_value=NOW):
            job = FakeRunner(root)
            job.run()
            self.assertEqual([e for e in job.events if e != 'idle'], ['OFF', 'ON', 'plans/42/control', 'monitor', 'OFF', 'recovery', 'plans/42/close'])
            self.assertEqual(job.assert_enable['plan_sha256'], 'b'*64)
            self.assertEqual(job.assert_enable['approval_hours'], 24)
            self.assertTrue(job.assert_enable['allow_long_approval'])
            self.assertEqual(job.status['phase'], 'complete')

    def test_dry_run_never_enables(self):
        with tempfile.TemporaryDirectory() as root, patch.object(r, 'utcnow', return_value=NOW):
            job = FakeRunner(root, True)
            job.run()
            self.assertEqual(job.events, ['OFF', 'idle'])
            self.assertEqual(job.status['phase'], 'dry_run_pass')

    def test_verifier_failure_never_enables(self):
        with tempfile.TemporaryDirectory() as root, patch.object(r, 'utcnow', return_value=NOW):
            job = FakeRunner(root)
            job.cat['protected_overlap'] = 1
            with self.assertRaises(r.Halt): job.run()
            self.assertNotIn('ON', job.events)

    def test_stop_before_batch_keeps_master_off(self):
        with tempfile.TemporaryDirectory() as root:
            job = FakeRunner(root)
            (job.root / 'STOP').touch()
            job.run()
            self.assertNotIn('ON', job.events)
            self.assertEqual(job.status['phase'], 'stopped')

    def test_stop_during_on_redeploy_turns_off_without_enable(self):
        with tempfile.TemporaryDirectory() as root, patch.object(r, 'utcnow', return_value=NOW):
            job = FakeRunner(root)
            def master(enabled, emergency=False):
                job.events.append('ON' if enabled else 'OFF')
                if enabled: job.stopping = True
            job.master = master
            job.run()
            self.assertEqual([e for e in job.events if e != 'idle'], ['OFF', 'ON', 'OFF'])

    def test_restart_recovers_current_execution_before_next_batch(self):
        with tempfile.TemporaryDirectory() as root:
            job = FakeRunner(root)
            job.status.update(current_plan=42, started_plan_sha256=job.p['plan_sha256'])
            job.p.update(mode='enabled', master_deletion_enabled=True)
            job.picks = [None]
            job.stopping = True
            with patch.object(r, 'utcnow', return_value=NOW):
                job.run()
            self.assertEqual(job.events[:3], ['monitor', 'OFF', 'recovery'])

    def test_expiry_closes_only_after_off_and_recovery(self):
        with tempfile.TemporaryDirectory() as root:
            job = FakeRunner(root)
            job.status['current_plan'] = 42
            job.p['mode'] = 'paused'
            job.p['approval_reason'] = 'auto-paused: approval expired; prior approval'
            job.finish(job.p)
            self.assertEqual(job.events, ['OFF', 'recovery', 'plans/42/close'])

    def test_finish_closes_certified_refusals_and_replans_only_never_issued(self):
        for expiry in (False, True):
            with self.subTest(expiry=expiry), tempfile.TemporaryDirectory() as root:
                job = FakeRunner(root)
                job.status['current_plan'] = 42
                plan_with_refusals(job.p, 100, [1])
                job.p.update(mode='paused', approval_reason='completed: all items deleted or kept')
                if expiry:
                    job.p['approval_reason'] = 'auto-paused: approval expired; prior approval'
                    job.p['items'].append(dict(job.p['items'][0], source_id=2))
                    job.p['results'].append(dict(ordinal=101, state='pending', delete_ever_issued=False))
                before = copy.deepcopy(job.p['results'])
                job.finish(job.p)
                self.assertEqual(job.events, ['OFF', 'recovery', 'plans/42/close'])
                self.assertEqual(job.p['results'], before)
                self.assertIsNone(job.status['current_plan'])
                self.assertEqual(job.status['phase'], 'batch_complete')
                self.assertEqual(job.picks, [42, None])

    def test_finish_rereads_close_before_releasing_ownership(self):
        for change in ('contradiction', 'not_retired', 'identity', 'contradicted_deleted'):
            with self.subTest(change=change), tempfile.TemporaryDirectory() as root:
                job = FakeRunner(root)
                job.status.update(current_plan=42, started_plan_sha256='b'*64)
                refused(job.p['results'][0])
                job.p.update(mode='paused', approval_reason='completed: all items deleted or kept')
                api = job.api
                def race(method, path, body=None):
                    self.assertNotIn('operator_override', body or {})
                    result = api(method, path, body)
                    job.p = copy.deepcopy(job.p)
                    if change in ('contradiction', 'contradicted_deleted'):
                        job.p['results'][0].update(state='unverified' if change == 'contradiction' else 'deleted', outcome={
                            'certified_refusal': job.p['results'][0]['outcome'],
                            'contradictory_receipt': {'outcome': 'deleted'}})
                    elif change == 'not_retired':
                        job.p['mode'] = 'paused'
                    else:
                        job.p['plan_sha256'] = 'c'*64
                    return result
                job.api = race
                job.run = lambda: job.finish(copy.deepcopy(job.p))
                with patch.object(r, 'Runner', return_value=job), \
                        patch.object(r.sys, 'argv', ['runner']), patch.object(r.signal, 'signal'):
                    self.assertEqual(r.main(), 1)
                self.assertEqual(job.status['current_plan'], 42)
                self.assertEqual(job.status['started_plan_sha256'], 'b'*64)
                self.assertEqual(job.status['phase'], 'failed')
                self.assertTrue(job.status['last_error'])
                self.assertTrue((job.root / 'STOP').exists())
                self.assertNotIn('ON', job.events)
                self.assertIn('notify', job.events)
                self.assertEqual(job.picks, [42, None])

    def test_refusals_are_noted_once_and_visible_in_progress(self):
        with tempfile.TemporaryDirectory() as root:
            job = FakeRunner(root)
            plan_with_refusals(job.p, 100, [1])
            job.record_refusals(job.p)
            job.record_refusals(job.p)
            summary = job.status['certified_refusals']
            self.assertEqual(summary['files'], 1)
            self.assertEqual(summary['plan_files'], 100)
            notes = (Path(root)/'notes.jsonl').read_text().splitlines()
            self.assertEqual(len(notes), 1)
            self.assertEqual(json.loads(json.loads(notes[0])['text']), summary)

    def test_refusal_percentage_and_streak_stop_before_close(self):
        for total, ordinals in [(100, [1, 3]), (1000, list(range(1, 7))), (1, [1])]:
            with self.subTest(total=total, ordinals=ordinals), tempfile.TemporaryDirectory() as root:
                job = FakeRunner(root)
                job.status['current_plan'] = 42
                plan_with_refusals(job.p, total, ordinals)
                job.p.update(mode='enabled', master_deletion_enabled=True)
                monitor = r.Runner.monitor
                job.run = lambda: monitor(job, 42)
                with patch.object(r, 'Runner', return_value=job), patch.object(r.sys, 'argv', ['runner']), \
                        patch.object(r.signal, 'signal'):
                    self.assertEqual(r.main(), 1)
                self.assertEqual(job.status['phase'], 'failed')
                self.assertIn('owner review', job.status['last_error'])
                self.assertTrue((Path(root)/'STOP').exists())
                self.assertEqual(job.events[0], 'OFF')
                self.assertIn('notify', job.events)
                self.assertNotIn('plans/42/close', job.events)
                self.assertTrue((Path(root)/'notes.jsonl').exists())

    def test_five_consecutive_refusals_at_one_percent_are_within_bound(self):
        with tempfile.TemporaryDirectory() as root:
            job = FakeRunner(root)
            plan_with_refusals(job.p, 500, list(range(1, 6)))
            job.record_refusals(job.p)
            self.assertEqual(job.status['certified_refusals']['consecutive'], 5)

    def test_refusal_bounds_cannot_reset_on_restart_or_block_plan_finish_bypass(self):
        with tempfile.TemporaryDirectory() as root:
            job = FakeRunner(root)
            plan_with_refusals(job.p, 100, [1, 2])
            job.p.update(mode='paused', approval_reason='completed: all items deleted or kept')
            # New process/status still derives the full count from durable receipts.
            self.assertNotIn('certified_refusals', job.status)
            with self.assertRaisesRegex(r.Halt, 'owner review'):
                job.finish(job.p)
            self.assertEqual(job.status['certified_refusals']['files'], 2)
            self.assertNotIn('plans/42/close', job.events)

    def test_close_409_latches_owner_stop_with_current_plan(self):
        with tempfile.TemporaryDirectory() as root:
            job = FakeRunner(root)
            job.status.update(current_plan=42, started_plan_sha256='b'*64)
            plan_with_refusals(job.p, 100, [1])
            job.p.update(mode='paused', approval_reason='completed: all items deleted or kept')
            job.api = lambda method, path, body: r.request('https://invalid/' + path, 'fixture', method, body)
            job.run = lambda: job.finish(copy.deepcopy(job.p))
            error = r.urllib.error.HTTPError('https://invalid', 409, 'private-body', {}, io.BytesIO(b'private-body'))
            opener = SimpleNamespace(open=unittest.mock.Mock(side_effect=error))
            with patch.object(r.urllib.request, 'build_opener', return_value=opener), \
                    patch.object(r, 'Runner', return_value=job), patch.object(r.sys, 'argv', ['runner']), \
                    patch.object(r.signal, 'signal'):
                self.assertEqual(r.main(), 1)
            self.assertEqual(job.status['current_plan'], 42)
            self.assertEqual(job.status['started_plan_sha256'], 'b'*64)
            self.assertIn('owner', job.status['last_error'])
            self.assertNotIn('private-body', json.dumps(job.status))
            self.assertTrue((job.root / 'STOP').exists())
            self.assertEqual(job.events[0], 'OFF')
            self.assertNotIn('ON', job.events)
            self.assertEqual(opener.open.call_count, 1)

    def test_finish_never_closes_uncertain_receipts_even_after_expiry(self):
        for state in ('unverified', 'media_deleted_sidecar_failed', 'conflict', 'missing', 'keep'):
            with self.subTest(state=state), tempfile.TemporaryDirectory() as root:
                job = FakeRunner(root)
                job.status['current_plan'] = 42
                job.p.update(mode='paused', approval_reason='auto-paused: approval expired; prior approval')
                job.p['results'][0].update(state=state, delete_ever_issued=True)
                with self.assertRaises(r.Halt):
                    job.finish(job.p)
                self.assertEqual(job.events, ['OFF', 'recovery'])
                self.assertEqual(job.status['current_plan'], 42)

    def test_finish_pauses_terminal_enabled_plan_before_close(self):
        with tempfile.TemporaryDirectory() as root:
            job = FakeRunner(root)
            job.p['mode'] = 'enabled'
            plan_with_refusals(job.p, 100, [1])
            job.finish(job.p)
            self.assertEqual(job.events, ['OFF', 'recovery', 'plans/42/control', 'plans/42/close'])

    def test_anomaly_never_closes_or_replans(self):
        with tempfile.TemporaryDirectory() as root:
            job = FakeRunner(root)
            job.p['mode'] = 'paused'
            with self.assertRaises(r.Halt): job.finish(job.p)
            self.assertEqual(job.events, ['OFF', 'recovery'])

    def test_failure_latches_stop_and_alerts_owner(self):
        with tempfile.TemporaryDirectory() as root:
            job = FakeRunner(root)
            job.fail('protected identity overlap')
            self.assertTrue((job.root / 'STOP').exists())
            self.assertEqual(job.status['last_error'], 'protected identity overlap')
            self.assertIn('notify', job.events)
            with self.assertRaises(r.Halt): job.run()

    def test_failed_recovery_does_not_close(self):
        with tempfile.TemporaryDirectory() as root:
            job = FakeRunner(root)
            def bad(_): raise r.Halt('R2 recovery verification failed')
            job.recovery = bad
            with self.assertRaises(r.Halt): job.finish(job.p)
            self.assertNotIn('plans/42/close', job.events)

    def test_stop_during_execution_drains_without_pause(self):
        with tempfile.TemporaryDirectory() as root:
            job = FakeRunner(root)
            job.stopping = True
            job.status.update(current_plan=42, live_commit='d'*40)
            job.p['mode'] = 'enabled'
            job.p['master_deletion_enabled'] = True
            job.active = lambda: {'plans': [42], 'batches': 0}
            job.live = lambda: {'commit': {'id': 'd'*40}}
            def complete(_):
                job.p['mode'] = 'paused'
                job.p['approval_reason'] = 'completed: all items deleted'
                job.p['results'][0].update(state='deleted', delete_ever_issued=True)
            with patch.object(r.time, 'sleep', side_effect=complete):
                r.Runner.monitor(job, 42)
            self.assertEqual(job.events, ['OFF', 'recovery', 'plans/42/close'])

    def test_monitor_halts_after_repeated_aborts_without_progress(self):
        with tempfile.TemporaryDirectory() as root:
            job = FakeRunner(root)
            job.p.update(mode='enabled', master_deletion_enabled=True)
            job.p['results'][0]['state'] = 'leased'
            counts = iter([46, 47, 48, 3, 4, 5, 6, 7, 8])
            job.client_aborts = lambda: next(counts)
            ticks = []
            def tick(_):
                ticks.append(1)
                if len(ticks) == 4:  # an item settles: progress resets the streak
                    job.p['results'][0]['state'] = 'deleted'
            with patch.object(r.time, 'sleep', side_effect=tick), \
                    self.assertRaisesRegex(r.Halt, 'aborting without progress'):
                r.Runner.monitor(job, 42)
            # 46->48 stays under the limit; the client restart (48->3) and the
            # settled item each reset the baseline; 4->7 then halts.
            self.assertEqual(len(ticks), 7)

    def test_monitor_rechecks_auto_pause_between_report_and_active_query(self):
        for reason in ('auto-paused: approval expired', 'auto-paused: uncertain receipt'):
            with self.subTest(reason=reason), tempfile.TemporaryDirectory() as root:
                job = FakeRunner(root)
                job.p.update(mode='enabled', master_deletion_enabled=True)
                job.status.update(current_plan=42, live_commit='d'*40)
                def pause():
                    job.p.update(mode='paused', approval_reason=reason)
                    return {'plans': [], 'batches': 0}
                job.active = pause
                with patch.object(job, 'finish') as finish:
                    r.Runner.monitor(job, 42)
                finish.assert_called_once_with(job.p)
                self.assertEqual(job.p['mode'], 'paused')

    def test_monitor_empty_active_requires_confirmed_stop_and_rejects_other_execution(self):
        for active in ({'plans': [], 'batches': 0}, {'plans': [99], 'batches': 0},
                       {'plans': [], 'batches': 1}):
            with self.subTest(active=active), tempfile.TemporaryDirectory() as root:
                job = FakeRunner(root)
                job.p.update(mode='enabled', master_deletion_enabled=True)
                job.active = lambda: active
                with patch.object(job, 'finish') as finish, self.assertRaises(r.Halt):
                    r.Runner.monitor(job, 42)
                finish.assert_not_called()

    def test_deleted_anomalous_pause_still_stops(self):
        p, _ = fixture()
        p['mode'] = 'paused'
        p['approval_reason'] = 'auto-paused: conflicting duplicate receipt'
        p['results'][0].update(state='deleted', delete_ever_issued=True)
        self.assertEqual(r.execution_state(p), 'anomaly')

    def test_delivery_failure_blocks_enable_and_is_persisted(self):
        with tempfile.TemporaryDirectory() as root:
            job = FakeRunner(root)
            def bad(): raise r.Halt('owner email configuration missing')
            job.check_delivery = bad
            with self.assertRaises(r.Halt): job.run()
            self.assertNotIn('ON', job.events)
            def failed_email(_): raise r.Halt('HTTP request failed')
            job.notify = failed_email
            job.fail('owner email configuration missing')
            self.assertTrue(job.status['owner_notification_failed'])

    def test_http_errors_do_not_retain_response_or_credentials(self):
        with patch.object(r.urllib.request, 'build_opener', side_effect=ValueError('fake-sensitive-data')):
            with self.assertRaises(r.Halt) as error:
                r.request('https://invalid.example', 'fake-test-token')
        self.assertEqual(str(error.exception), 'HTTP request failed (GET)')


class SafetyRegressionTests(unittest.TestCase):
    def test_real_lock_contention_leaves_existing_runner_alone(self):
        with tempfile.TemporaryDirectory() as root:
            owner = r.Runner(Path(root), Path(root))
            owner.initialize()
            try:
                with patch.object(r.Runner, 'fail') as fail, \
                        patch.object(r.Runner, 'run') as run, \
                        patch.object(r.sys, 'argv', ['runner', '--repo', root, '--state', root]):
                    self.assertEqual(r.main(), 0)
                fail.assert_not_called()
                run.assert_not_called()
                self.assertFalse((Path(root) / 'STOP').exists())
            finally:
                owner.lock.close()

    def test_legacy_deferral_startup_refusal_preserves_full_ownership(self):
        with tempfile.TemporaryDirectory() as root:
            original=dict(current_plan=42,last_error=None,deleted_files=29797,deleted_bytes=2026235087172,
                          owner_id='00000000-0000-0000-0000-000000000001',
                          deferred_streams={'3':{'retry_after':0,'failures':1}})
            path=Path(root)/'status.json';path.write_text(json.dumps(original))
            job=FakeRunner(root);job.repo=Path(root)
            initialize=r.Runner.initialize;job.initialize=lambda:initialize(job)
            with patch.object(r,'Runner',return_value=job),patch.object(r.sys,'argv',['runner']), \
                 patch.object(r.signal,'signal'),patch.object(r.sys,'stderr',new=io.StringIO()):
                self.assertEqual(r.main(),1)
            stored=json.loads(path.read_text())
            for key in ('current_plan','deleted_files','deleted_bytes','deferred_streams'):self.assertEqual(stored[key],original[key])
            self.assertIn('prior deferred failure',stored['last_error']);self.assertNotIn('ON',job.events)
            self.assertTrue((Path(root)/'STOP').exists())

    def test_main_handles_other_startup_errors_through_fail_safe(self):
        for stage in ('initialize', 'active', 'load_policy', 'check_delivery'):
            with self.subTest(stage=stage), tempfile.TemporaryDirectory() as root:
                job = FakeRunner(root)
                error = OSError('fake-sensitive-error') if stage == 'initialize' else r.Halt('startup check failed')
                with patch.object(job, stage, side_effect=error), \
                        patch.object(r, 'Runner', return_value=job), \
                        patch.object(r.sys, 'argv', ['runner']), \
                        patch.object(r.signal, 'signal'), \
                        patch.object(r.sys, 'stderr', new=io.StringIO()) as stderr:
                    self.assertEqual(r.main(), 1)
                self.assertEqual(job.events[-2:], ['OFF', 'notify'])
                self.assertNotIn('ON', job.events)
                self.assertTrue((job.root / 'STOP').exists())
                self.assertNotIn('fake-sensitive', stderr.getvalue() + json.dumps(job.status))

    def test_manual_pause_during_recovery_preserves_ownership_and_stops(self):
        for deleted in (False, True):
            with self.subTest(deleted=deleted), tempfile.TemporaryDirectory() as root:
                job = FakeRunner(root)
                job.status.update(current_plan=42, started_plan_sha256=job.p['plan_sha256'])
                job.p.update(mode='paused', approval_reason='auto-paused: approval expired; prior approval')
                if deleted:
                    job.p['results'][0].update(state='deleted', delete_ever_issued=True)
                def manual_pause(_):
                    job.events.append('recovery')
                    # A new server report, not a mutation of the already fetched snapshot.
                    job.p = dict(copy.deepcopy(job.p), approval_reason='manual pause')
                job.recovery = manual_pause
                job.run = lambda: job.finish(copy.deepcopy(job.p))
                with patch.object(r, 'Runner', return_value=job), \
                        patch.object(r.sys, 'argv', ['runner']), \
                        patch.object(r.signal, 'signal'), \
                        patch.object(r.sys, 'stderr', new=io.StringIO()):
                    self.assertEqual(r.main(), 1)
                self.assertEqual(job.events[:3], ['OFF', 'recovery', 'OFF'])
                self.assertIn('notify', job.events)
                self.assertNotIn('plans/42/close', job.events)
                self.assertEqual(job.status['current_plan'], 42)
                self.assertEqual(job.status['started_plan_sha256'], 'b'*64)
                self.assertEqual(job.picks, [42, None])
                self.assertTrue((job.root / 'STOP').exists())

    def test_source_lookup_must_resolve_manifest_and_catalog_union_once(self):
        for manifest, catalog, resolved in [
                ([1], [1, 2], [1]),  # JOIN silently dropped the catalog's missing clip.
                ([1, 2], [1, 2], [1]),
                ([1], [1], [1, 1]),
                ([1, 2], [1], [1]),
                ([1], [1], [1, 2])]:
            with self.subTest(manifest=manifest, catalog=catalog, resolved=resolved):
                p, cat = fixture()
                p['items'][0]['source_ids'] = manifest
                cat['items'][0]['source_ids'] = catalog
                clip = cat['items'][0]['sources'][0]
                cat['items'][0]['sources'] = [dict(clip, source_id=sid) for sid in resolved]
                with self.assertRaisesRegex(r.Halt, 'source catalog'):
                    r.verify(p, cat, WINDOWS, NOW)

    def test_concurrent_manual_pause_after_drain_never_closes_or_replans(self):
        for deleted in (False, True):
            with self.subTest(deleted=deleted), tempfile.TemporaryDirectory() as root:
                job = FakeRunner(root)
                job.status['current_plan'] = 42
                job.p.update(mode='paused', approval_reason='auto-paused: approval expired; prior approval')
                def manual_pause(_):
                    job.p['approval_reason'] = 'manual pause'
                    if deleted:
                        job.p['results'][0].update(state='deleted', delete_ever_issued=True)
                job.drain = manual_pause
                with self.assertRaisesRegex(r.Halt, 'non-expiry'):
                    job.finish(copy.deepcopy(job.p))
                job.fail('plan paused for a non-expiry reason')
                self.assertEqual(job.events[:2], ['OFF', 'recovery'])
                self.assertIn('notify', job.events)
                self.assertNotIn('plans/42/close', job.events)
                self.assertEqual(job.picks, [42, None])
                self.assertTrue((job.root / 'STOP').exists())

    def test_disk_full_cannot_prevent_off_notification_or_independent_stop_write(self):
        with tempfile.TemporaryDirectory() as root:
            job = FakeRunner(root)
            def full(*args, **kwargs):
                job.events.append('save')
                raise OSError(errno.ENOSPC, 'test disk full')
            job.save = full
            with patch.object(r.sys, 'stderr', new=io.StringIO()) as stderr:
                job.fail('failure')
            self.assertEqual(job.events, ['save', 'OFF', 'notify', 'save'])
            self.assertTrue((job.root / 'STOP').exists())
            self.assertEqual(job.status['last_error'], 'failure')
            self.assertIn('failure state write failed', stderr.getvalue())

    def test_stop_write_failure_is_guarded_after_off_alert_and_state(self):
        with tempfile.TemporaryDirectory() as root:
            job = FakeRunner(root)
            with patch.object(r.os, 'link', side_effect=OSError(errno.ENOSPC, 'test disk full')), \
                    patch.object(r.sys, 'stderr', new=io.StringIO()) as stderr:
                job.fail('failure')
            self.assertEqual(job.events, ['OFF', 'notify'])
            self.assertEqual(json.loads((job.root / 'status.json').read_text())['last_error'], 'failure')
            self.assertIn('STOP write failed', stderr.getvalue())

    def test_healthy_saved_completed_enabled_plan_resumes_before_off(self):
        with tempfile.TemporaryDirectory() as root:
            job = FakeRunner(root)
            job.status.update(current_plan=42, started_plan_sha256=job.p['plan_sha256'])
            job.p.update(mode='enabled', master_deletion_enabled=True)
            job.p['results'][0].update(state='deleted', delete_ever_issued=True)
            job.stopping = True
            with patch.object(r, 'utcnow', return_value=NOW):
                job.run()
            self.assertEqual(job.events[:3], ['monitor', 'OFF', 'recovery'])

    def test_no_enabled_plan_off_barrier_precedes_policy_email_and_latched_error(self):
        for latched in (False, True):
            with self.subTest(latched=latched), tempfile.TemporaryDirectory() as root:
                job = FakeRunner(root)
                job.status['last_error'] = 'prior failure' if latched else None
                def policy():
                    job.events.append('policy')
                    raise r.Halt('policy mismatch')
                job.load_policy = policy
                job.check_delivery = lambda: self.fail('email checked before policy')
                with self.assertRaises(r.Halt):
                    job.run()
                self.assertEqual(job.events, [] if latched else ['OFF', 'policy'])

    def test_main_shuts_down_unknown_or_unhealthy_enabled_plan_then_alerts_and_stops(self):
        mutations = [
            lambda j: j.status.update(current_plan=None),
            lambda j: j.status.update(current_plan=99),
            lambda j: j.status.pop('started_plan_sha256'),
            lambda j: j.status.update(started_plan_sha256='c'*64),
            lambda j: j.p.update(approved_until=(NOW-timedelta(seconds=1)).isoformat()),
            lambda j: j.p.update(approved_until=None),
            lambda j: j.p['results'][0].update(state='conflict'),
            lambda j: j.p.update(master_deletion_enabled=False),
            lambda j: j.status.update(last_error='prior failure'),
            lambda j: setattr(j, 'dry_run', True),
            lambda j: setattr(j, 'active', lambda: {'plans': [42], 'batches': 1}),
        ]
        for mutate in mutations:
            with self.subTest(mutation=mutate), tempfile.TemporaryDirectory() as root:
                job = FakeRunner(root)
                job.status.update(current_plan=42, started_plan_sha256=job.p['plan_sha256'])
                job.p.update(mode='enabled', master_deletion_enabled=True)
                mutate(job)
                with patch.object(r, 'Runner', return_value=job), \
                        patch.object(r, 'utcnow', return_value=NOW), \
                        patch.object(r.sys, 'argv', ['runner']), \
                        patch.object(r.signal, 'signal'), \
                        patch.object(r.sys, 'stderr', new=io.StringIO()):
                    self.assertEqual(r.main(), 1)
                self.assertEqual(job.events[:2], ['notify'] if job.status.get('last_error') == 'prior failure' else ['OFF', 'notify'])
                self.assertNotIn('monitor', job.events)
                self.assertEqual((job.root / 'STOP').exists(), job.status.get('last_error') != 'prior failure')


OWNER_ID = '00000000-0000-0000-0000-000000000001'
LATCHED = dict(failed=True, recovery_required=True)
CLEAN = dict(failed=False, recovery_required=False)


class FinishHoldTests(unittest.TestCase):
    """A startup finish-health refusal with no owned plan holds idle; it never latches the runner.
    This handshake is the per-file lane's: a day start never admits, holds or kicks the finish verifier."""
    def start(self, root, admission, checked_at=None, kick=None, during_health=None, **status):
        state = Path(root) / 'finish'
        state.mkdir(exist_ok=True)
        (state / 'admission.json').write_text(json.dumps(dict(admission, active={})))
        (state / 'recovery.json').write_text(json.dumps(dict(plan_id=42, plan_sha256='b'*64, problems=0, verified=1,
            delete_ever_issued=1, checked_at=(checked_at or r.utcnow()).isoformat())))
        path = Path(root) / 'status.json'
        saved = json.loads(path.read_text()) if path.exists() else dict(current_plan=None, last_error=None, owner_id=OWNER_ID,
            recovery_plan_id=42, recovery_history={'42': dict(sha256='b'*64, issued=1)}, phase='day_complete')
        path.write_text(json.dumps(dict(saved, **status)))
        job = r.Runner(Path('.'), Path(root))
        job.events = []
        def validate():
            job.owner_validated, job.finish_state, job.admission = True, state, FINISH_ADMISSION
        job.validate_owner = validate
        job.notify = lambda subject: job.events.append(('alert', subject))
        job.run = lambda: job.events.append('run')
        if during_health:
            health = job.finish_health
            job.finish_health = lambda: (during_health(), health())
        job.master = lambda enabled, emergency=False: job.events.append('OFF')
        job.drain = lambda pid: job.events.append('drain')
        job.plan = lambda pid: {'id': pid}
        job.recovery = lambda plan: job.events.append('recovery')
        def command(argv, **kwargs):
            job.events.append(tuple(argv))
            if kick: raise r.CommandFailed(1)
        with patch.object(r, 'Runner', return_value=job), patch.object(r, 'command', side_effect=command), \
                patch.object(r.sys, 'argv', ['runner']), patch.object(r.signal, 'signal'), \
                patch.object(r.sys, 'stderr', new=io.StringIO()):
            code = r.main()
        return code, job, json.loads(path.read_text())

    def stop(self, root):
        return json.loads((Path(root) / 'STOP').read_bytes())

    def kicks(self, job):
        return [e for e in job.events if isinstance(e, tuple) and e[0] == '/bin/launchctl']

    def alerts(self, job):
        return [e for e in job.events if isinstance(e, tuple) and e[0] == 'alert']

    def test_admission_latch_holds_idle_with_an_owner_stop_the_collector_accepts(self):
        import ownership
        with tempfile.TemporaryDirectory() as root:
            code, job, status = self.start(root, LATCHED)
            self.assertEqual(code, 0)
            self.assertEqual(status['phase'], 'stopped')
            self.assertIsNone(status['last_error'])
            self.assertNotIn('recovery_error', status)
            self.assertNotIn('shutdown_or_recovery_failed', status)
            stop = self.stop(root)
            self.assertEqual((stop['schema'], stop['owner_id'], stop['reason']),
                             ('stoarama.cleanup-stop.v1', OWNER_ID, 'finish_admission_hold'))
            ownership.validate_stop((Path(root) / 'STOP').read_bytes(), dict(owner_id=OWNER_ID), r.utcnow())
            self.assertEqual(len(self.alerts(job)), 1)
            self.assertEqual(self.kicks(job), [], 'first (boot-time) hold must not kick recovery')
            self.assertNotIn('run', job.events)
            self.assertNotIn('OFF', job.events)

    def test_every_startup_finish_health_refusal_holds(self):
        stale = r.utcnow() - timedelta(hours=8)
        for admission, checked_at in ((dict(failed=False, recovery_required=True), None), (CLEAN, stale)):
            with self.subTest(admission=admission), tempfile.TemporaryDirectory() as root:
                code, _, status = self.start(root, admission, checked_at)
                self.assertEqual((code, status['phase'], status['last_error']), (0, 'stopped', None))
                self.assertEqual(self.stop(root)['reason'], 'finish_admission_hold')

    def test_latched_rehold_is_quiet_and_never_kicks(self):
        with tempfile.TemporaryDirectory() as root:
            self.start(root, LATCHED)
            raw = (Path(root) / 'STOP').read_bytes()
            for _ in range(2):
                code, job, status = self.start(root, LATCHED)
                self.assertEqual((code, status['phase'], status['last_error']), (0, 'stopped', None))
                self.assertEqual((self.alerts(job), self.kicks(job)), ([], []))
                self.assertEqual((Path(root) / 'STOP').read_bytes(), raw)
                self.assertNotIn('run', job.events)

    def test_unlatched_rehold_kicks_recovery_once_per_latch_episode(self):
        reconciled = dict(failed=False, recovery_required=True)
        with tempfile.TemporaryDirectory() as root:
            self.start(root, LATCHED)
            _, job, status = self.start(root, reconciled)
            self.assertEqual(self.kicks(job), [('/bin/launchctl', 'kickstart', 'gui/%d/com.stoarama.finish-recovery' % os.getuid())])
            self.assertEqual(self.alerts(job), [])
            self.assertTrue(status['finish_recovery_kicked'])
            _, job, _ = self.start(root, reconciled)
            self.assertEqual(self.kicks(job), [])
            # The kicked refresh failed and latched again; the next human reconcile is picked up once more.
            _, job, status = self.start(root, LATCHED)
            self.assertEqual((self.kicks(job), status['finish_recovery_kicked']), ([], False))
            _, job, _ = self.start(root, reconciled)
            self.assertEqual(len(self.kicks(job)), 1)

    def test_kickstart_failure_alerts_and_keeps_the_hold(self):
        with tempfile.TemporaryDirectory() as root:
            self.start(root, LATCHED)
            code, job, status = self.start(root, dict(failed=False, recovery_required=True), kick='fail')
            self.assertEqual((code, status['phase'], status['last_error']), (0, 'stopped', None))
            self.assertEqual(len(self.kicks(job)), 1)
            self.assertEqual(len(self.alerts(job)), 1)
            self.assertEqual(self.stop(root)['reason'], 'finish_admission_hold')

    def test_own_hold_releases_itself_once_finish_health_is_clean(self):
        with tempfile.TemporaryDirectory() as root:
            self.start(root, LATCHED)
            self.start(root, dict(failed=False, recovery_required=True))
            code, job, status = self.start(root, CLEAN)
            self.assertEqual(code, 0)
            self.assertFalse((Path(root) / 'STOP').exists())
            self.assertIn('run', job.events)
            self.assertNotIn('finish_recovery_kicked', status)
            self.assertEqual((self.alerts(job), self.kicks(job)), ([], []))

    def test_release_keeps_a_stop_written_while_finish_health_ran(self):
        natural = json.dumps(dict(schema='stoarama.cleanup-stop.v1', owner_id=OWNER_ID,
                                  reason='natural_boundary', created_at=NOW.isoformat()))
        with tempfile.TemporaryDirectory() as root:
            self.start(root, LATCHED)
            self.start(root, CLEAN, during_health=lambda: (Path(root) / 'STOP').write_text(natural))
            self.assertEqual((Path(root) / 'STOP').read_text(), natural)

    def test_natural_stop_holds_quietly_and_is_never_released(self):
        natural = json.dumps(dict(schema='stoarama.cleanup-stop.v1', owner_id=OWNER_ID,
                                  reason='natural_boundary', created_at=NOW.isoformat()))
        with tempfile.TemporaryDirectory() as root:
            (Path(root) / 'STOP').write_text(natural)
            code, job, status = self.start(root, LATCHED)
            self.assertEqual((code, status['phase'], status['last_error']), (0, 'stopped', None))
            self.assertEqual((self.alerts(job), self.kicks(job)), ([], []))
            code, job, _ = self.start(root, CLEAN)
            self.assertEqual(code, 0)
            self.assertIn('run', job.events)
            self.assertEqual((Path(root) / 'STOP').read_text(), natural)

    def test_foreign_or_failure_stop_keeps_the_failure_path(self):
        failure = json.dumps(dict(schema='stoarama.cleanup-stop.v1', owner_id=OWNER_ID,
                                  reason='failure', created_at=NOW.isoformat()))
        for raw in ('', 'foreign STOP', failure):
            with self.subTest(raw=raw), tempfile.TemporaryDirectory() as root:
                (Path(root) / 'STOP').write_text(raw)
                code, job, status = self.start(root, LATCHED)
                self.assertEqual((code, status['phase']), (1, 'failed'))
                self.assertTrue(status['last_error'])
                self.assertEqual((Path(root) / 'STOP').read_text(), raw)

    def test_owned_plan_keeps_containment_and_the_failure_stop(self):
        for owned in (dict(current_day_plan=77), dict(current_plan=42)):
            with self.subTest(owned=owned), tempfile.TemporaryDirectory() as root:
                code, job, status = self.start(root, LATCHED, **owned)
                self.assertEqual((code, status['phase']), (1, 'failed'))
                self.assertEqual(status['last_error'], 'finish admission requires owner reconciliation')
                self.assertEqual(self.stop(root)['reason'], 'failure')
                self.assertEqual(job.events[0], 'OFF')
                if 'current_plan' in owned:
                    self.assertEqual(job.events[2:4], ['drain', 'recovery'])
                self.assertEqual(self.kicks(job), [])

    def test_stop_reasons_mirror_the_collector(self):
        import ownership
        self.assertEqual({x.name: x.value for x in r.StopReason}, {x.name: x.value for x in ownership.StopReason})
        self.assertEqual({x.value for x in r.IDLE_STOPS}, {x.value for x in ownership.IDLE_STOPS})


class StreamNameTests(unittest.TestCase):
    def test_name_lookup_failure_keeps_progress_rows(self):
        job = r.Runner(Path('.'), Path('.'))
        rows = [dict(stream_id=3, files=1, bytes=2)]
        def fail(sql):
            raise r.Halt('read-only catalog query failed')
        job.query = fail
        job.add_stream_names(rows)
        self.assertEqual(rows, [dict(stream_id=3, files=1, bytes=2)])

    def test_name_lookup_adds_names(self):
        job = r.Runner(Path('.'), Path('.'))
        rows = [dict(stream_id=3, files=1, bytes=2), dict(stream_id=4, files=1, bytes=2)]
        job.query = lambda sql: {'3': 'Market square'}
        job.add_stream_names(rows)
        self.assertEqual(rows[0]['stream_name'], 'Market square')
        self.assertNotIn('stream_name', rows[1])


class LocalDeliveryTests(unittest.TestCase):
    def test_unset_and_empty_email_write_readable_notes_without_network(self):
        for env in ({}, {'CLEANUP_OWNER_EMAIL': ''}):
            with self.subTest(env=env), tempfile.TemporaryDirectory() as root, \
                    patch.dict(r.os.environ, env, clear=True), \
                    patch.object(r, 'request', side_effect=AssertionError('network forbidden')) as request:
                job = r.Runner(Path('.'), Path(root))
                job.check_delivery()
                job.notify('daily progress today')
                with patch.object(r.sys, 'stderr', new=io.StringIO()) as stderr:
                    job.alert('review required')
                notes = Path(root) / 'notes.jsonl'
                rows = [json.loads(line) for line in notes.read_text().splitlines()]
                self.assertEqual(len(rows), 3)
                self.assertIn('Deleted so far:', rows[1]['text'])
                self.assertIn('ACTION NEEDED: review required', rows[2]['subject'])
                self.assertIn('review required', stderr.getvalue())
                self.assertEqual(notes.stat().st_mode & 0o777, 0o600)
                request.assert_not_called()

    def test_startup_local_delivery_gates_enable_even_after_same_day_note(self):
        for broken in (False, True):
            with self.subTest(broken=broken), tempfile.TemporaryDirectory() as root, \
                    patch.dict(r.os.environ, {}, clear=True), \
                    patch.object(r, 'request', side_effect=AssertionError('network forbidden')), \
                    patch.object(r, 'utcnow', return_value=NOW), \
                    patch.object(r.sys, 'stderr', new=io.StringIO()):
                job = FakeRunner(root)
                job.status['last_note_day'] = NOW.date().isoformat()
                job.check_delivery = lambda: r.Runner.check_delivery(job)
                if broken:
                    (Path(root) / 'notes.jsonl').mkdir()
                    with self.assertRaisesRegex(r.Halt, 'owner note write failed'):
                        job.run()
                    self.assertNotIn('ON', job.events)
                    self.assertTrue(job.status['owner_notification_failed'])
                else:
                    job.run()
                    self.assertIn('ON', job.events)
                    self.assertTrue((Path(root) / 'notes.jsonl').is_file())

    def test_alert_survives_note_fsync_failure_and_still_emails(self):
        with tempfile.TemporaryDirectory() as root, \
                patch.dict(r.os.environ, {'CLEANUP_OWNER_EMAIL': 'owner@example.invalid',
                    'EMAIL_FROM': 'runner@example.invalid', 'EMAIL_RESEND_API_KEY': 'fake'}), \
                patch.object(r.os, 'fsync', side_effect=OSError('private failure')), \
                patch.object(r, 'request', return_value={'id': 'accepted'}) as request, \
                patch.object(r.sys, 'stderr', new=io.StringIO()) as stderr:
            job = r.Runner(Path('.'), Path(root))
            job.alert('review required')
            self.assertTrue(job.status['owner_notification_failed'])
            self.assertIn('owner note write failed', stderr.getvalue())
            self.assertNotIn('private failure', stderr.getvalue())
            request.assert_called_once()


class EmailTests(unittest.TestCase):
    def status(self):
        return dict(phase='monitoring', current_plan=42, deleted_files=5841,
                    deleted_bytes=161500000000, deleted_24h_files=100,
                    deleted_24h_bytes=2000000000,
                    per_stream=[dict(stream_id=3, stream_name='Camera <north> & yard',
                                     files=5841, bytes=161500000000)])

    def send(self, status, reason, fail=False):
        root = tempfile.TemporaryDirectory()
        self.addCleanup(root.cleanup)
        job = r.Runner(Path('.'), Path(root.name))
        job.status = status
        with patch.dict(r.os.environ, {'EMAIL_FROM': 'runner@example.invalid',
                        'CLEANUP_OWNER_EMAIL': 'owner@example.invalid',
                        'EMAIL_RESEND_API_KEY': 'fake-test-key'}), \
                patch.object(r, 'utcnow', return_value=NOW), \
                patch.object(r, 'request', return_value={'id': 'test'}) as request:
            if fail:
                with patch.object(r, 'render_email', side_effect=ValueError('private exception')):
                    job.notify(reason)
            else:
                job.notify(reason)
        self.assertEqual(request.call_count, 1)
        return request.call_args.args[3]

    def test_daily(self):
        payload = self.send(self.status(), 'daily progress 2026-11-11')
        self.assertEqual(payload['subject'], 'Stoarama NAS cleanup — Nov 11: 5,841 files (161.5 GB) deleted so far')
        for body in (payload['text'], payload['html']):
            for value in ('deleting batch 42', 'Current plan: 42', '5,841', '161.5 GB', '100 files (2.0 GB)', 'R2 copies are kept'):
                self.assertIn(value, body)
        self.assertNotIn('<table', payload['text'])
        self.assertIn('<table', payload['html'])
        self.assertEqual(r.human_size(2000000000000), '2.0 TB')

    def test_alert(self):
        status = dict(self.status(), phase='master_false', last_error='R2 recovery verification failed')
        payload = self.send(status, 'STOPPED: owner review required')
        self.assertEqual(payload['subject'], 'ACTION NEEDED: STOPPED: owner review required')
        for body in (payload['text'], payload['html']):
            self.assertIn('What to do: reply or ask Claude', body)
            self.assertIn('Deletion is off.', body)
            self.assertIn(status['last_error'], body)
        payload = self.send(self.status(), 'MASTER OFF NOT CONFIRMED; retrying shutdown')
        self.assertIn('check shutdown confirmation', payload['text'])
        self.assertNotIn('Deletion is off.', payload['text'])

    def test_missing_fields_and_phases(self):
        payload = self.send({}, 'daily progress 2026-11-11')
        self.assertIn('Current plan: none', payload['text'])
        self.assertIn('No deleted files reported yet', payload['html'])
        self.assertIn('0 files (0.0 GB)', payload['subject'])
        for phase, words in [('dry_run', 'checking the next batch (no deletion)'),
                             ('master_false', 'idle, deletion switched off')]:
            self.assertIn(words, self.send({'phase': phase}, 'daily progress')['text'])

    def test_escaping_and_selected_fields_only(self):
        status = dict(self.status(), sql='SELECT private', token='private-token',
                      response='private-http-body', last_error='fixed <reason> & "detail"')
        payload = self.send(status, 'STOPPED: <fixed> & "reason"')
        self.assertIn('Camera &lt;north&gt; &amp; yard', payload['html'])
        self.assertIn('fixed &lt;reason&gt; &amp; &quot;detail&quot;', payload['html'])
        self.assertNotIn('<fixed>', payload['html'])
        for secret in ('SELECT private', 'private-token', 'private-http-body'):
            self.assertNotIn(secret, json.dumps(payload))
        status['per_stream'][0]['stream_name'] = 'https://example.invalid/?token=private'
        self.assertNotIn('https:', self.send(status, 'daily progress')['text'])

    def test_render_failure_sends_old_minimal_text(self):
        status = self.status()
        payload = self.send(status, 'STOPPED: owner review required', fail=True)
        self.assertEqual(json.loads(payload['text']), {k: status.get(k) for k in
                         ('phase', 'deleted_files', 'deleted_bytes', 'current_plan', 'last_error')})
        self.assertNotIn('html', payload)
        self.assertNotIn('private exception', json.dumps(payload))
        # Malformed optional data also falls back and sends once.
        payload = self.send(dict(status, per_stream=[{}]), 'daily progress')
        self.assertNotIn('html', payload)



class ReadFailureTests(unittest.TestCase):
    def job(self, root):
        job = r.Runner(Path('.'), Path(root))
        job.status['owner_id'] = '00000000-0000-0000-0000-000000000001'
        job.prepare = SimpleNamespace(pg_env=lambda: {'PGOPTIONS': '-c default_transaction_read_only=on'},
                                      transient_sql_failure=PREPARER.transient_sql_failure)
        return job

    def http(self, code):
        return r.urllib.error.HTTPError('https://invalid', code, 'fake-sensitive', {}, io.BytesIO(b'secret'))

    def get(self, job, *outcomes):
        """job.plan(42) against an opener that raises or returns each outcome in turn."""
        opener = SimpleNamespace(open=unittest.mock.Mock(side_effect=[
            o if isinstance(o, (BaseException, io.IOBase)) else io.BytesIO(json.dumps(o).encode()) for o in outcomes]))
        with patch.dict(os.environ, SERVICE_TOKEN='fixture'), patch.object(r.urllib.request, 'build_opener', return_value=opener), \
             patch.object(r.time, 'sleep') as sleep, patch.object(r.sys, 'stderr', new=io.StringIO()) as stderr:
            try:
                return job.plan(42), opener.open.call_count, sleep, stderr.getvalue()
            except r.Halt as exc:
                return exc, opener.open.call_count, sleep, stderr.getvalue()

    def test_transient_get_succeeds_on_retry_without_latch(self):
        plan, _ = fixture()
        for failure in (self.http(502), self.http(503), self.http(504), self.http(500),
                        r.urllib.error.URLError(ConnectionResetError(errno.ECONNRESET, 'reset')),
                        r.urllib.error.URLError(r.socket.gaierror(8, 'nodename')), TimeoutError(),
                        r.urllib.error.URLError(OSError(errno.ENETUNREACH, 'unreachable')), ConnectionResetError()):
            with self.subTest(failure=repr(failure)), tempfile.TemporaryDirectory() as root:
                job = self.job(root)
                got, calls, sleep, stderr = self.get(job, failure, failure, plan)
                self.assertEqual((got['id'], calls), (42, 3))
                self.assertEqual([c.args[0] for c in sleep.call_args_list], [15, 30])
                self.assertIsNone(job.status.get('last_error'))
                log = (Path(root) / 'runner.jsonl').read_text()
                self.assertIn('retry 1 in 15 s', log)
                self.assertNotIn('fixture', log + stderr); self.assertNotIn('fake-sensitive', log + stderr)

    def test_persistent_get_failure_halts_after_the_bounded_schedule(self):
        with tempfile.TemporaryDirectory() as root:
            job = self.job(root)
            got, calls, sleep, _ = self.get(job, *[self.http(502)] * len(r.READ_RETRY_DELAYS))
            self.assertIsInstance(got, r.Halt)
            self.assertEqual(str(got), 'plan report GET: HTTP request failed (GET)')
            self.assertEqual(calls, len(r.READ_RETRY_DELAYS))
            delays = [c.args[0] for c in sleep.call_args_list]
            self.assertEqual(delays, list(r.READ_RETRY_DELAYS[:-1]))
            self.assertGreaterEqual(sum(delays), 300)  # Covers a ~4 min Render OOM restart.
            self.assertLessEqual(sum(delays) + r.HTTP_TIMEOUT_SEC, r.READ_RETRY_CAP_SEC)

    def test_no_retry_whose_timeout_could_end_past_the_cap(self):
        # Retry 1 would end at 100 + 15 + 120 = 235 s; retry 2 at 365 + 30 + 120 = 515 s > 480 s.
        clock = iter([0, 100, 365])
        with tempfile.TemporaryDirectory() as root, patch.object(r.time, 'monotonic', side_effect=lambda: next(clock)):
            got, calls, sleep, _ = self.get(self.job(root), self.http(503), self.http(503), fixture()[0])
        self.assertIsInstance(got, r.Halt); self.assertEqual(calls, 2)
        self.assertEqual([c.args[0] for c in sleep.call_args_list], [15])

    def test_a_psql_timeout_is_never_retried_past_the_cap(self):
        clock = iter([0, r.PSQL_TIMEOUT_SEC])  # The first attempt used its whole timeout.
        with tempfile.TemporaryDirectory() as root, patch.object(r.time, 'monotonic', side_effect=lambda: next(clock)), \
             patch.object(r.subprocess, 'run', side_effect=[subprocess.TimeoutExpired(['psql'], 330), SimpleNamespace(returncode=0, stdout=b'7')]) as run, \
             patch.object(r.time, 'sleep') as sleep, patch.object(r.sys, 'stderr', new=io.StringIO()):
            with self.assertRaises(r.Halt): self.job(root).query('SELECT 7', 'progress query')
        self.assertEqual(run.call_count, 1); sleep.assert_not_called()

    def test_first_good_read_after_a_retry_still_enforces_safety(self):
        plan, _ = fixture()
        plan.update(mode='enabled', master_deletion_enabled=False)
        with tempfile.TemporaryDirectory() as root:
            job = self.job(root); job.finish_health = lambda: None
            opener = SimpleNamespace(open=unittest.mock.Mock(side_effect=[self.http(502), io.BytesIO(json.dumps(plan).encode())]))
            with patch.dict(os.environ, SERVICE_TOKEN='fixture'), patch.object(r.urllib.request, 'build_opener', return_value=opener), \
                 patch.object(job, 'active') as active, patch.object(job, 'progress') as progress, \
                 patch.object(r.time, 'sleep') as sleep, patch.object(r.sys, 'stderr', new=io.StringIO()):
                with self.assertRaisesRegex(r.Halt, 'master switch mismatch'): job.monitor(42)
            self.assertEqual(opener.open.call_count, 2)
            self.assertEqual([c.args[0] for c in sleep.call_args_list], [15])  # Only the retry backoff; no poll sleep.
            active.assert_not_called(); progress.assert_not_called()

    def test_a_stalled_body_expires_as_transient_and_the_read_retries(self):
        release = threading.Event()
        class Stalled(io.BytesIO):
            def read(self, n=-1):
                release.wait(5)
                return b'{}'
        plan = fixture()[0]
        try:
            with tempfile.TemporaryDirectory() as root, patch.object(r, 'HTTP_TIMEOUT_SEC', 0.2):
                got, calls, sleep, _ = self.get(self.job(root), Stalled(), plan)
            self.assertEqual((got['id'], calls), (42, 2))
            self.assertEqual([c.args[0] for c in sleep.call_args_list], [15])
        finally:
            release.set()

    def test_a_hung_resolver_expires_within_the_request_deadline(self):
        release = threading.Event()
        def hang(*args, **kwargs):
            release.wait(5)
            raise r.socket.gaierror(8, 'released')
        try:
            for method, expected in (('GET', r.ReadFailure), ('POST', r.MutationUnconfirmed)):
                with self.subTest(method=method), patch.object(r, 'HTTP_TIMEOUT_SEC', 0.2), \
                     patch.object(r.socket, 'getaddrinfo', side_effect=hang):
                    started = r.time.monotonic()
                    with self.assertRaises(r.Halt) as raised:
                        r.request('https://stoarama-api.invalid/x', 'fixture', method, None if method == 'GET' else {})
                    self.assertLess(r.time.monotonic() - started, 2)
                    self.assertIs(type(raised.exception), expected)
                    self.assertEqual(str(raised.exception), 'HTTP request deadline exceeded (' + method + ')')
        finally:
            release.set()

    def test_an_expired_post_is_not_retried(self):
        release = threading.Event()
        class Stalled(io.BytesIO):
            def read(self, n=-1):
                release.wait(5)
                return b'{}'
        try:
            with tempfile.TemporaryDirectory() as root:
                job = self.job(root)
                opener = SimpleNamespace(open=unittest.mock.Mock(side_effect=[Stalled(), io.BytesIO(b'{}')]))
                with patch.dict(os.environ, SERVICE_TOKEN='fixture'), patch.object(r, 'HTTP_TIMEOUT_SEC', 0.2), \
                     patch.object(r.urllib.request, 'build_opener', return_value=opener), patch.object(r.time, 'sleep') as sleep:
                    with self.assertRaises(r.MutationUnconfirmed): job.api('POST', 'plans/42/control', {})
                self.assertEqual(opener.open.call_count, 1); sleep.assert_not_called()
        finally:
            release.set()

    def test_psql_runs_under_one_wall_clock_timeout(self):
        with tempfile.TemporaryDirectory() as root, \
             patch.object(r.subprocess, 'run', return_value=SimpleNamespace(returncode=0, stdout=b'7')) as run:
            self.assertEqual(self.job(root).query('SELECT 7', 'progress query'), 7)
        self.assertEqual(run.call_args.kwargs['timeout'], r.PSQL_TIMEOUT_SEC)

    def test_4xx_tls_and_unclassified_get_failures_are_not_retried(self):
        for failure in [self.http(code) for code in (400, 401, 403, 404, 408, 409, 429)] + [
                r.urllib.error.URLError(r.ssl.SSLError('certificate verify failed')), r.urllib.error.URLError('fake-sensitive')]:
            with self.subTest(failure=repr(failure)), tempfile.TemporaryDirectory() as root:
                got, calls, sleep, stderr = self.get(self.job(root), failure, fixture()[0])
                self.assertIsInstance(got, r.Halt); self.assertEqual(calls, 1); sleep.assert_not_called()
                self.assertNotIn('fake-sensitive', stderr)

    def test_mutations_are_never_retried_by_read(self):
        for method in ('POST', 'PUT'):
            for failure in (self.http(503), self.http(429), self.http(401), r.urllib.error.URLError(ConnectionResetError())):
                with self.subTest(method=method, failure=repr(failure)), tempfile.TemporaryDirectory() as root:
                    job = self.job(root)
                    opener = SimpleNamespace(open=unittest.mock.Mock(side_effect=[failure, io.BytesIO(b'{}')]))
                    with patch.dict(os.environ, SERVICE_TOKEN='fixture'), patch.object(r.urllib.request, 'build_opener', return_value=opener), \
                         patch.object(r.time, 'sleep') as sleep, patch.object(r.sys, 'stderr', new=io.StringIO()) as stderr:
                        with self.assertRaises(r.Halt): job.api(method, 'plans/42/control', {})
                    self.assertEqual(opener.open.call_count, 1); sleep.assert_not_called()
                    self.assertNotIn('fake-sensitive', stderr.getvalue())

    def test_no_retry_while_containing(self):
        for key in ('last_error', 'shutdown_or_recovery_failed', 'recovery_error'):
            with self.subTest(key=key), tempfile.TemporaryDirectory() as root:
                job = self.job(root); job.status[key] = 'x'
                got, calls, sleep, _ = self.get(job, self.http(502), fixture()[0])
                self.assertIsInstance(got, r.Halt); self.assertEqual(calls, 1); sleep.assert_not_called()
        with tempfile.TemporaryDirectory() as root:  # A heartbeat loss during the backoff stops the next attempt.
            job = self.job(root)
            opener = SimpleNamespace(open=unittest.mock.Mock(side_effect=[self.http(502), io.BytesIO(json.dumps(fixture()[0]).encode())]))
            with patch.dict(os.environ, SERVICE_TOKEN='fixture'), patch.object(r.urllib.request, 'build_opener', return_value=opener), \
                 patch.object(r.time, 'sleep', side_effect=lambda _: job.status.update(shutdown_or_recovery_failed=True)), \
                 patch.object(r.sys, 'stderr', new=io.StringIO()):
                with self.assertRaises(r.Halt): job.plan(42)
            self.assertEqual(opener.open.call_count, 1)

    def test_database_reads_retry_transient_failures_only(self):
        for code in ('57014','08006','53300','57P03','40001','40P01','55P03',None):
            with self.subTest(code=code),tempfile.TemporaryDirectory() as root:
                job=self.job(root)
                bad=subprocess.TimeoutExpired(['psql'],330) if code is None else SimpleNamespace(returncode=1,stdout=b'',stderr=('ERROR:  '+code+' fake-sensitive').encode())
                with patch.object(r.subprocess,'run',side_effect=[bad,SimpleNamespace(returncode=0,stdout=b'7')]) as run, \
                     patch.object(r.time,'sleep') as sleep,patch.object(r.sys,'stderr',new=io.StringIO()) as stderr:
                    self.assertEqual(job.query('SELECT 7','progress query'),7)
                self.assertEqual(run.call_count,2);sleep.assert_called_once_with(15)
                self.assertNotIn('fake-sensitive',stderr.getvalue()+(Path(root)/'runner.jsonl').read_text())
        with tempfile.TemporaryDirectory() as root:
            job=self.job(root)
            with patch.object(r.subprocess,'run',return_value=SimpleNamespace(returncode=1,stdout=b'',stderr=b'ERROR:  42601 x')) as run, \
                 patch.object(r.time,'sleep') as sleep,patch.object(r.sys,'stderr',new=io.StringIO()):
                with self.assertRaises(r.Halt):job.query('SELECT 7','progress query')
            self.assertEqual(run.call_count,1);sleep.assert_not_called()

    def test_nested_reads_do_not_multiply_the_budget(self):
        with tempfile.TemporaryDirectory() as root:
            job=self.job(root)
            bad=SimpleNamespace(returncode=1,stdout=b'',stderr=b'ERROR:  08006 x')
            with patch.object(r.subprocess,'run',return_value=bad) as run, \
                 patch.object(r.time,'sleep'),patch.object(r.sys,'stderr',new=io.StringIO()):
                with self.assertRaises(r.Halt):job.read('outer',lambda:job.query('SELECT 7','progress query'))
            self.assertEqual(run.call_count,len(r.READ_RETRY_DELAYS))

    def test_network_classification_matches_finish_collector(self):
        """The runner's retry class is #613's network transient class, minus 429."""
        sys.path.insert(0, str(Path(__file__).resolve().parents[1] / 'finish'))
        try:
            collector_spec = importlib.util.spec_from_file_location('finish_collector_fixture', Path(__file__).resolve().parents[1] / 'finish/collector.py')
            collector = importlib.util.module_from_spec(collector_spec); collector_spec.loader.exec_module(collector)
        finally:
            sys.path.pop(0)
        errors = [self.http(c) for c in (400, 401, 404, 408, 409, 500, 502, 503, 504)] + [
            r.urllib.error.URLError(r.socket.gaierror(8, 'x')), r.urllib.error.URLError(ConnectionResetError()),
            r.urllib.error.URLError(ConnectionRefusedError()), r.urllib.error.URLError(TimeoutError()), r.socket.timeout(),
            r.http.client.IncompleteRead(b''), OSError(errno.EHOSTUNREACH, 'x'), OSError(errno.EACCES, 'x'),
            r.urllib.error.URLError(r.ssl.SSLError('x')), r.urllib.error.URLError('x'), ValueError('x')]
        for error in errors:
            with self.subTest(error=repr(error)):
                self.assertEqual(r.network_transient(error), collector.network_kind(error) is not None)
        for error in errors[:9]:
            error.close()

    def test_monitor_read_failure_latches_only_after_retries(self):
        with tempfile.TemporaryDirectory() as root:
            job=self.job(root);job.finish_health=lambda:None;job.owner_validated=True;job.status.update(current_plan=42,live_commit='d'*40)
            with patch.dict(os.environ,SERVICE_TOKEN='fixture'),patch.object(r,'request',side_effect=r.ReadFailure('HTTP transport failed (GET)')) as request, \
                 patch.object(job,'master') as master,patch.object(job,'alert'),patch.object(job,'drain'),patch.object(job,'recovery'), \
                 patch.object(job,'finish') as finish,patch.object(job,'progress') as progress,patch.object(r.time,'sleep') as sleep, \
                 patch.object(r.sys,'stderr',new=io.StringIO()):
                try:job.monitor(42)
                except r.Halt as exc:job.fail(str(exc))
            master.assert_called_once_with(False,emergency=True);finish.assert_not_called();progress.assert_not_called()
            self.assertEqual(sleep.call_count,len(r.READ_RETRY_DELAYS)-1)
            # The retried monitor read, then one unretried read during fail-safe recovery.
            self.assertEqual(request.call_count,len(r.READ_RETRY_DELAYS)+1)
            self.assertTrue((Path(root)/'STOP').exists());self.assertEqual(job.status['last_error'],'plan report GET: HTTP transport failed (GET)')


class RecoveryRetryTests(unittest.TestCase):
    def summary(self, **changes):
        p,_=fixture()
        p['results'][0].update(delete_ever_issued=True)
        summary=dict(plan_id=42,plan_sha256=p['plan_sha256'],items=1,delete_ever_issued=1,
                     verified=1,problems=0,by_status={'ok':1},problem_items=[],checked_at=NOW.isoformat())
        summary.update(changes)
        return p,summary

    def test_recovery_read_failures_stop_without_retrying(self):
        for failure in ('timeout','get','head'):
            with self.subTest(failure=failure), tempfile.TemporaryDirectory() as root:
                p,summary=self.summary()
                good=SimpleNamespace(returncode=0,stdout=json.dumps(summary).encode())
                bad=SimpleNamespace(returncode=2,stdout=json.dumps(dict(summary,verified=0,problems=1,
                    by_status={'head_error':1},problem_items=[{'status':'head_error'}])).encode())
                first={'timeout':subprocess.TimeoutExpired(['ctl'],1800),
                       'get':SimpleNamespace(returncode=1,stdout=b'',stderr=b'fake-sensitive'), 'head':bad}[failure]
                job=r.Runner(Path('.'),Path(root))
                with patch.object(r.subprocess,'run',side_effect=[first,good]) as run, \
                        patch.object(r.time,'sleep') as sleep, patch.object(r.sys,'stderr',new=io.StringIO()):
                    with self.assertRaises(r.Halt):job.recovery(p)
                sleep.assert_not_called()
                self.assertEqual(run.call_args.kwargs['timeout'],1800)
                self.assertEqual(run.call_count,1);self.assertNotIn('recovery_issued',job.status)
                self.assertNotIn('fake-sensitive',(Path(root)/'runner.jsonl').read_text())

    def test_missing_mismatched_and_wrong_identity_recovery_never_retry_or_pass(self):
        for status in ('missing','size_mismatch','bucket_mismatch','incomplete_identity','wrong_plan','issued_race'):
            with self.subTest(status=status), tempfile.TemporaryDirectory() as root:
                p,summary=self.summary()
                summary.update(verified=0,problems=1,by_status={status:1},problem_items=[{'status':status}])
                if status=='wrong_plan': summary.update(plan_id=99,by_status={'head_error':1},problem_items=[{'status':'head_error'}])
                if status=='issued_race': summary.update(delete_ever_issued=2)
                job=r.Runner(Path('.'),Path(root))
                with patch.object(r.subprocess,'run',return_value=SimpleNamespace(returncode=2,stdout=json.dumps(summary).encode())) as run, \
                        patch.object(r.time,'sleep') as sleep:
                    with self.assertRaises(r.Halt): job.recovery(p)
                sleep.assert_not_called()
                self.assertEqual(run.call_count,1)
                self.assertNotIn('recovery_issued',job.status)

    def test_exhausted_recovery_read_keeps_original_latch_off_and_stop(self):
        with tempfile.TemporaryDirectory() as root:
            job=FakeRunner(root)
            job.status['current_plan']=42
            job.recovery=lambda plan: r.Runner.recovery(job,plan)
            failed=SimpleNamespace(returncode=1,stdout=b'',stderr=b'fake-sensitive')
            with patch.object(r.subprocess,'run',return_value=failed) as run, \
                    patch.object(r.time,'sleep') as sleep,patch.object(r.sys,'stderr',new=io.StringIO()):
                job.fail('original failure')
            self.assertEqual(run.call_count,1)
            sleep.assert_not_called()
            self.assertEqual(job.status['last_error'],'original failure')
            self.assertEqual(job.status['recovery_error'],'recovery verification: recovery CLI read failed')
            self.assertTrue(job.status['shutdown_or_recovery_failed'])
            self.assertEqual(job.events[0],'OFF')
            self.assertTrue((Path(root)/'STOP').exists())
            self.assertEqual(job.status['phase'],'failed')
            self.assertNotIn('fake-sensitive',(Path(root)/'runner.jsonl').read_text())

    def test_failure_drains_before_fresh_report_and_recovery(self):
        with tempfile.TemporaryDirectory() as root:
            job=FakeRunner(root)
            job.status['current_plan']=42
            job.drain=lambda pid: job.events.append('drain')
            job.plan=lambda pid: job.events.append('plan') or job.p
            with patch.object(r.sys,'stderr',new=io.StringIO()): job.fail('original failure')
            self.assertEqual(job.events[:5],['OFF','notify','drain','plan','recovery'])
            self.assertEqual(job.status['last_error'],'original failure')
            self.assertTrue((Path(root)/'STOP').exists())


@unittest.skipUnless(os.environ.get('STOARAMA_TEST_DATABASE_URL'), 'local scratch Postgres required')
class SummaryQueryTests(unittest.TestCase):
    def test_picker_leaves_certified_stitch_plans_to_their_controller(self):
        psql = shutil.which('psql') or '/opt/homebrew/opt/postgresql@17/bin/psql'
        setup = """BEGIN;
        CREATE TEMP TABLE nas_cleanup_plans(id bigint,account_id bigint,connection_id bigint,manifest jsonb,
          mode text,report_sha256 text,label text);
        CREATE TEMP TABLE nas_cleanup_items(plan_id bigint,state text,delete_ever_issued boolean,updated_at timestamptz);
        INSERT INTO nas_cleanup_plans VALUES
          (1,47,13,'[{"permit_reason":"durham_stitch_certified"}]','dry_run','%s','certified'),
          (2,47,13,'[{"kind":"raw"}]','dry_run','%s','ordinary');
        INSERT INTO nas_cleanup_items VALUES (1,'would_delete',false,now()),(2,'would_delete',false,now());
        """ % (r.POLICY_SHA, r.POLICY_SHA)
        with tempfile.TemporaryDirectory() as root:
            job = FakeRunner(root)
            def query(sql):
                output = subprocess.run(
                    [psql, '-XqAt', '-v', 'ON_ERROR_STOP=1', os.environ['STOARAMA_TEST_DATABASE_URL']],
                    input=(setup + sql + ';ROLLBACK;').encode(), capture_output=True, timeout=15, check=True,
                )
                return json.loads(output.stdout)
            job.query = query
            self.assertEqual(r.Runner.pick(job, lookahead=True), 2)

    def test_actual_sql_keeps_receipt_scope_and_legacy_manifest_facts(self):
        psql=shutil.which('psql') or '/opt/homebrew/opt/postgresql@17/bin/psql'
        setup="""BEGIN;
        CREATE TEMP TABLE nas_cleanup_plans(id bigint,account_id bigint,connection_id bigint,manifest jsonb);
        CREATE TEMP TABLE nas_cleanup_items(plan_id bigint,ordinal integer,state text,delete_ever_issued boolean,updated_at timestamptz);
        INSERT INTO nas_cleanup_plans VALUES
          (1,47,13,'[{"stream_id":3,"size_bytes":100},{"stream_id":3,"size_bytes":200}]'),
          (2,47,13,'[{"stream_id":4,"size_bytes":300}]'),(3,99,14,'[{"stream_id":5,"size_bytes":400}]');
        INSERT INTO nas_cleanup_items VALUES
          (1,1,'deleted',true,now()),(1,2,'delete_issued',true,now()),
          (2,1,'deleted',true,now()-interval '25 hours'),(3,1,'deleted',true,now());
        """
        def query(sql,*args):
            proc=subprocess.run([psql,'-XqAt','-v','ON_ERROR_STOP=1',os.environ['STOARAMA_TEST_DATABASE_URL']],
                input=(setup+sql+';ROLLBACK;').encode(),capture_output=True,timeout=15,check=True)
            return json.loads(proc.stdout)
        with tempfile.TemporaryDirectory() as root:
            job=r.Runner(Path('.'),Path(root))
            job.query=query
            job.add_stream_names=lambda rows: None
            job.status['last_note_day']=r.utcnow().date().isoformat()
            job.progress()
            self.assertEqual(job.status['deleted_files'],2)
            self.assertEqual(job.status['deleted_bytes'],400)
            self.assertEqual(job.status['deleted_24h_files'],1)
            self.assertEqual(job.status['deleted_24h_bytes'],100)

def day_dir(folder, day):
    return '%s/%s/%02d-%s' % (folder, r._MONTHS[day.month - 1], day.day, r._WEEKDAYS[day.weekday()])


def day_names(day, folder='f'):
    """Two inventoried media names of that local day, ascending, totalling 200 bytes."""
    month, weekday, week = r._MONTHS[day.month - 1], r._WEEKDAYS[day.weekday()], (day.day - 1) // 7 + 1
    return [dict(name='p_x_%04d_%s_W%d_%s_hour_%s.mp4' % (day.year, month, week, weekday, hhmmss), size_bytes=100)
            for hhmmss in ('103000', '113000')]


# A flat recordings/<id>/continuous directory holds every day of its recording; its
# media names are epoch seconds. The fixture registers recordings/898 against
# stream 3 so the reviewer can resolve its stream.
FLAT = 'recordings/898/continuous'
FLAT_FOLDER = 'recordings/898'


def day_flat_names(day, tz='Asia/Tokyo'):
    """Two inventoried epoch-second names of that local day, totalling 200 bytes."""
    start = datetime.datetime(day.year, day.month, day.day, 10, tzinfo=ZoneInfo(tz))
    return [dict(name='%d.mp4' % int((start + datetime.timedelta(hours=h)).timestamp()), size_bytes=100) for h in (0, 1)]


def day_fixture(*days, folder='f', stream=3, flat=False):
    """A plan over those days. A plaza day directory is dir mode (no names); a flat
    directory is names mode, naming its exact inventoried media of that day."""
    units = []
    for n, d in enumerate(days, 1):
        names = day_flat_names(d) if flat else []
        units.append(dict(ordinal=n, unit_id=100 + n, stream_id=stream,
                          relative_dir=FLAT if flat else day_dir(folder, d), local_date=d.isoformat(),
                          files=max(len(names), 1), bytes=sum(x['size_bytes'] for x in names) or 100, names=names,
                          state='pending', attempt=0, permit_live=False, refusal='', receipts=[]))
    plan = dict(id=77, label='kday-s3-day-0001', policy_sha256=r.POLICY_SHA, plan_sha256=r.day_digest(units), mode='dry_run',
                approval_reason='', approved_until=None, files=sum(u['files'] for u in units),
                bytes=sum(u['bytes'] for u in units), units=units,
                deleted_media_files=0, deleted_media_bytes=0, day_deletion_enabled=True)
    catalog = [dict(relative_dir=u['relative_dir'], local_date=u['local_date'], held=0, overlap=0, dir_held=False, gss=0)
               for u in units]
    return plan, catalog


TOKYO = '99991_asia_japan_tokyo_shinjuku9'  # Stream 3: Tokyo [2026-09-16, 2026-10-06), Best-14 [2026-09-19, 2026-10-03).
SEOUL = '04_Asia_South_Korea_Seoul_Daechi_Station_Intersection'  # Stream 78 is Keep Everything.


class DayVerifyTests(unittest.TestCase):
    """Independent outside-window, non-Keep-Everything check per directory-day."""
    def setUp(self):
        repo = Path(__file__).resolve().parents[3]
        self.job = r.Runner(repo, Path(tempfile.mkdtemp()))
        self.addCleanup(shutil.rmtree, self.job.root)
        with patch.object(r, 'command', side_effect=lambda argv, **kw: (repo / argv[-1].split(':', 1)[1]).read_bytes()):
            self.job.load_policy()
        pin_authority(self.job)
        self.d = r.date

    def verify(self, plan, catalog, best14=None):
        j = self.job
        # The fixture's flat directory is registered against stream 3 for review.
        folders = dict(j.folders, **{FLAT_FOLDER: 3})
        return r.day_verify(plan, j.windows, j.timezones, j.keep_everything,
                            {3: ['2026-01-01'], 78: []} if best14 is None else best14, folders, catalog)

    def test_best14_pin_stays_provenance_and_the_ledger_load_is_the_refusal(self):
        # The pinned winner (the 28-day selection) is still read and validated as
        # provenance; the day lane's refusal uses the live ledger load (0287),
        # because the pinned derivation is about three weeks off for 12 streams.
        j = self.job
        self.assertEqual(j.best14_pin[3], '2026-09-19')
        self.assertEqual(j.best14, {})
        self.assertEqual(j.best14_loaded, set())

    def test_non_keep_everything_days_outside_both_windows_pass(self):
        # A non-KE plaza day is a directory-mode unit: no names, one day per unit.
        plan, catalog = day_fixture(self.d(2026, 9, 12), self.d(2026, 10, 8), folder=TOKYO)
        self.assertEqual(self.verify(plan, catalog), 200)
        self.assertEqual(len(plan['units'][0]['names']), 0)
        # A flat directory is names mode and lists its exact inventoried media.
        flat, flat_catalog = day_fixture(self.d(2026, 9, 12), flat=True)
        flat['units'][0]['files'], flat['units'][0]['bytes'] = 2, 200
        flat['files'], flat['bytes'] = 2, 200
        flat['plan_sha256'] = r.day_digest(flat['units'])
        self.assertEqual(self.verify(flat, flat_catalog), 200)
        unit = dict(relative_dir='a/September/12-Saturday', local_date='2026-09-12', stream_id=3, files=2, bytes=300)
        self.assertEqual(r.day_digest([unit]), '9116c84bd7061b32fa4560b4d0eeafafb47928ed9482772d4ae6d6e2cca5feb3')

    def test_keep_everything_and_window_days_stop(self):
        cases = {
            'Keep Everything': day_fixture(self.d(2026, 10, 10), folder=SEOUL, stream=78),
            'folder map': day_fixture(self.d(2026, 10, 10), folder=SEOUL),
            'adjacent before': day_fixture(self.d(2026, 9, 15), folder=TOKYO),
            'inside': day_fixture(self.d(2026, 9, 20), folder=TOKYO),
            'adjacent after': day_fixture(self.d(2026, 10, 6), folder=TOKYO),
        }
        for name, (plan, catalog) in cases.items():
            with self.subTest(name), self.assertRaises(r.Halt):
                self.verify(plan, catalog)

    def test_a_unit_without_names_or_with_wrong_names_stops(self):
        # A flat directory is names mode: every unit must name its exact inventoried
        # media, so no names, another day's name, another order, wrong sizes or
        # totals all stop the plan.
        u_day = self.d(2026, 9, 12)
        for label, change in {
            'no names': lambda u: u.update(names=[]),
            'a name of another day': lambda u: u['names'][0].update(name=day_names(u_day - r.timedelta(days=1))[0]['name']),
            'descending names': lambda u: u['names'].reverse(),
            'another size': lambda u: u['names'][0].update(size_bytes=99),
            'totals differ': lambda u: u.update(bytes=u['bytes'] + 1),
        }.items():
            with self.subTest(label), tempfile.TemporaryDirectory() as root:
                plan, catalog = day_fixture(self.d(2026, 9, 12), flat=True)
                change(plan['units'][0])
                plan['files'] = sum(u['files'] for u in plan['units'])
                plan['bytes'] = sum(u['bytes'] for u in plan['units'])
                plan['plan_sha256'] = r.day_digest(plan['units'])
                with self.assertRaises(r.Halt):
                    self.verify(plan, catalog)

    def test_the_permit_mode_matches_the_client(self):
        # The NAS client requires dir mode for a non-Keep-Everything plaza day and
        # names mode otherwise, and refuses a unit whose names do not match.
        self.assertEqual(r.day_mode(TOKYO + '/September/12-Saturday', False), 'dir')
        self.assertEqual(r.day_mode('recordings/898/continuous', False), 'names')
        self.assertEqual(r.day_mode(SEOUL + '/October/10-Saturday', True), 'names')
        # A plaza unit that names files, or a flat one that names none, stops.
        plan, catalog = day_fixture(self.d(2026, 9, 12), folder=TOKYO)
        plan['units'][0]['names'] = day_names(self.d(2026, 9, 12))
        plan['plan_sha256'] = r.day_digest(plan['units'])
        with self.assertRaisesRegex(r.Halt, 'names-mode'):
            self.verify(plan, catalog)
        flat, flat_catalog = day_fixture(self.d(2026, 9, 12), flat=True)
        flat['units'][0]['names'] = []
        flat['plan_sha256'] = r.day_digest(flat['units'])
        with self.assertRaisesRegex(r.Halt, 'names-mode'):
            self.verify(flat, flat_catalog)

    def test_best14_intersecting_day_is_refused_even_where_keep20_ends(self):
        # Best-14 for stream 3 is Tokyo [2026-09-19, 2026-10-03): 2026-10-03 is
        # clear of keep 20 (ends 2026-10-06) only in a later window; today it is
        # inside both. Prove the explicit Best-14 predicate itself refuses a day
        # the window check would let through, using a synthetic divergent pin.
        j = self.job
        # The ledger's own days, three weeks off the pinned derivation.
        ledger = ['2026-10-20', '2026-10-21', '2026-10-22', '2026-10-23', '2026-10-24', '2026-10-25',
                  '2026-10-26', '2026-10-27', '2026-10-28', '2026-10-29', '2026-10-30', '2026-10-31',
                  '2026-11-01', '2026-11-02']
        self.assertFalse(r.day_outside_best14(self.d(2026, 10, 25), ledger))
        self.assertTrue(r.day_outside_best14(self.d(2026, 11, 5), ledger))
        self.assertTrue(r.day_outside_best14(self.d(2026, 11, 5), None))  # A day no set names is outside.
        # A pinned Best-14 that outlasts keep 20 refuses the day on its own:
        # 2026-10-08 is clear of the fixture keep window (ends 2026-09-21).
        plan, catalog = day_fixture(self.d(2026, 10, 8), folder=TOKYO)
        j = self.job
        folders = dict(j.folders, **{FLAT_FOLDER: 3})
        self.assertEqual(r.day_verify(plan, j.windows, j.timezones, j.keep_everything, {3: ['2026-10-01']}, folders, catalog), 100)
        with self.assertRaisesRegex(r.Halt, 'Best-14'):
            r.day_verify(plan, j.windows, j.timezones, j.keep_everything, {3: ['2026-10-08']}, folders, catalog)

    def swap_fixture(self, **row):
        """A keep-20 swap of stream 3's in-window 2026-09-20, naming two raw clips."""
        inside = self.d(2026, 9, 20)
        plan, catalog = day_fixture(inside, folder=TOKYO)
        unit = plan['units'][0]
        unit['names'] = day_names(inside, folder=TOKYO)
        unit['files'], unit['bytes'] = plan['files'], plan['bytes'] = 2, 200
        plan['plan_sha256'] = r.day_digest(plan['units'])
        catalog[0].update(dict(dict(overlap=2, named=2, uncovered=0), **row))
        return plan, catalog

    def test_a_keep20_swap_passes_only_when_every_named_clip_is_covered(self):
        # Owner (Dec 1): keep-20 on the NAS should be stitched, "we dont need both".
        j = self.job
        self.assertTrue(r.day_swap(j.windows[3], j.timezones[3], TOKYO + '/September/20-Sunday', self.d(2026, 9, 20)))
        self.assertFalse(r.day_swap(j.windows[3], j.timezones[3], 'joined/' + TOKYO + '/September/20-Sunday', self.d(2026, 9, 20)))
        self.assertEqual(r.day_mode(TOKYO + '/September/20-Sunday', False, swap=True), 'names')
        # In-window clips are the point of a swap, and its Best-14 requires are relaxed.
        self.assertEqual(self.verify(*self.swap_fixture(), best14={3: ['2026-09-20'], 78: []}), 200)
        folders = dict(j.folders, **{FLAT_FOLDER: 3})
        self.assertEqual(r.day_verify(*self.swap_fixture()[:1], j.windows, j.timezones, j.keep_everything, {}, folders,
                                      self.swap_fixture()[1], set()), 200)
        for label, row in {'uncovered clip': dict(uncovered=1), 'unresolved name': dict(named=1), 'held clip': dict(held=1),
                           'delivery path hold': dict(dir_held=True), 'GSS source': dict(gss=1)}.items():
            with self.subTest(label), self.assertRaises(r.Halt):
                self.verify(*self.swap_fixture(**row))
        # Without names an in-window day is no swap: it stays.
        plan, catalog = day_fixture(self.d(2026, 9, 20), folder=TOKYO)
        with self.assertRaisesRegex(r.Halt, 'inside or adjacent'):
            self.verify(plan, catalog)

    def test_the_day_catalog_checks_a_swap_by_its_named_clips(self):
        j = self.job
        plan, _ = self.swap_fixture()
        sql = []
        with patch.object(j, 'query', side_effect=lambda q, step='': sql.append(q) or []), \
                patch.object(j, 'ke_name_copies', return_value='n AS (SELECT 1),k AS (SELECT 1),s AS (SELECT 1)'):
            j.day_catalog(plan)
        payload = json.loads(r.base64.b64decode(r.re.search(r"decode\('([^']+)'", sql[0])[1]))
        self.assertEqual([u['swap'] for u in payload], [True])
        self.assertIn('nas_cleanup_day_swap_covers(ARRAY(SELECT c.id FROM c WHERE c.swap))', sql[0])
        self.assertIn('CASE WHEN nas_keep20_newly_protected_day(u.sid,u.d) THEN 1 ELSE 0 END', sql[0])
        with self.assertRaisesRegex(r.Halt, 'held or in-window'):
            self.verify(*self.swap_fixture(held=1))
        # Every catalog query reads the same clip set: a swap's named clips only.
        self.assertTrue(all("WHERE NOT u.swap AND c.clip_start_at" in q and "jsonb_array_elements(u.names) n" in q for q in sql))
        # A swap names its clips, so it never queues a directory-day inventory.
        with patch.object(j, 'write') as write:
            self.assertTrue(j.day_inventories(plan))
        write.assert_not_called()

    def test_exact_ke_scope_prefilter_keeps_the_authority_checks(self):
        j = self.job
        plan, _ = day_fixture(self.d(2026, 10, 10), folder=SEOUL)
        sql = []
        with patch.object(j, 'query', side_effect=lambda q, step='': sql.append(q) or []), \
                patch.object(j, 'ke_name_copies', return_value='n AS (SELECT 1),k AS (SELECT 1),s AS (SELECT 1)'):
            j.day_catalog(plan)
        self.assertIn('nas_cleanup_day_ke_clips_held(ARRAY(SELECT DISTINCT c.id FROM c WHERE c.ke AND NOT c.swap))', sql[0])
        self.assertIn('nas_cleanup_day_clip_held_base(c.id,false)', sql[0])
        self.assertIn('u.ke AND NOT u.swap AND NOT nas_cleanup_ke_source_scope_day_ok(', sql[0])
        self.assertIn('f.size_bytes<>s.size_bytes', sql[0])
        self.assertIn('NOT (c.ke AND EXISTS(SELECT 1 FROM nas_cleanup_ke_source_scope s WHERE s.clip_id=c.id))', sql[1])
        self.assertIn('nas_cleanup_day_gss_live(c.id)', sql[1])
        self.assertIn("f.state='present'", sql[2])

    def test_gss_source_hold_and_delivery_holds_stop(self):
        for change in ({'held': 1}, {'overlap': 1}, {'dir_held': True}, {'gss': 1}):
            plan, catalog = day_fixture(self.d(2026, 10, 8), folder=TOKYO)
            catalog[0].update(change)
            with self.subTest(change=change), self.assertRaises(r.Halt):
                self.verify(plan, catalog)

    def test_a_keep_everything_day_needs_a_live_survivor_for_every_clip(self):
        # A KE day is names mode and admissible only when every NAS-present clip
        # has a live stitched survivor. The catalog's `ke` count is the server's
        # own read-only proof, so any clip it still holds refuses the unit.
        ke = self.d(2026, 10, 10)
        plan, catalog = day_fixture(ke, folder=SEOUL, stream=78)
        plan['units'][0]['names'] = [dict(name=n['name'], size_bytes=100)
                                     for n in day_names(ke, folder=SEOUL)[:1]]
        plan['units'][0]['files'], plan['units'][0]['bytes'] = 1, 100
        plan['files'], plan['bytes'] = 1, 100
        plan['plan_sha256'] = r.day_digest(plan['units'])
        catalog[0]['ke'] = 0
        self.assertEqual(self.verify(plan, catalog), 100)
        for held in (1, 2):
            catalog[0]['ke'] = held
            with self.subTest(held=held), self.assertRaisesRegex(r.Halt, 'live stitched survivor'):
                self.verify(plan, catalog)
        # A non-Keep-Everything unit is unaffected by the KE survivor count: the
        # day lane's non-KE rule never consults it.
        non_ke, non_ke_catalog = day_fixture(self.d(2026, 10, 8), folder=TOKYO)
        non_ke_catalog[0]['ke'] = 3
        self.assertEqual(self.verify(non_ke, non_ke_catalog), 100)

    def test_the_gss_prefilter_holds_every_clip_on_any_failure(self):
        # The pre-filter is a read: a 5xx, a transport error or a malformed answer
        # holds every clip it was asked about, so a transient failure never plans a
        # unit the server would refuse.
        with tempfile.TemporaryDirectory() as root:
            job = r.Runner(Path('.'), Path(root))
            job.preparer = lambda: None
            for outcome in (r.ReadFailure('x'), r.Halt('x'), {'held': [999]}, {'held': 'all'}):
                with patch.object(job, 'call', side_effect=[outcome] if isinstance(outcome, BaseException) else outcome):
                    self.assertEqual(job.day_gss_held([1, 2]), {1, 2})
            with patch.object(job, 'call', return_value={'held': [2]}) as call:
                self.assertEqual(job.day_gss_held([1, 2]), {2})
                self.assertEqual(call.call_args.args, ('POST', 'day-gss-held', {'clips': [1, 2]}))
            with patch.object(job, 'call') as call:
                self.assertEqual(job.day_gss_held([]), set())
                self.assertFalse(call.called)

    def test_totals_digest_started_units_and_multi_stream_stop(self):
        for mutate in (lambda p, c: p.update(files=5), lambda p, c: p['units'][0].update(local_date='2026-08-01'),
                       lambda p, c: c.pop(), lambda p, c: p['units'][0].update(state='permitted'),
                       lambda p, c: p.update(mode='enabled'), lambda p, c: p['units'][0].update(ordinal=3)):
            plan, catalog = day_fixture(self.d(2026, 10, 8), folder=TOKYO)
            mutate(plan, catalog)
            with self.subTest(mutate=mutate), self.assertRaises(r.Halt):
                self.verify(plan, catalog)

    def test_day_state(self):
        plan, _ = day_fixture(self.d(2026, 10, 8))
        plan.update(mode='enabled', approved_until=(NOW + timedelta(hours=1)).isoformat())
        self.assertEqual(r.day_state(plan, NOW, frozenset()), 'running')
        self.assertEqual(r.day_state(plan, NOW + timedelta(hours=2), frozenset()), 'expired')
        plan['units'][0]['state'] = 'deleted'
        self.assertEqual(r.day_state(plan, NOW, frozenset()), 'done')
        plan['units'][0].update(state='accounted', attempt=1, receipts=[dict(outcome='partial', refusal='')])
        self.assertFalse(r.day_unfinished(plan['units'][0], frozenset()))
        self.assertEqual(r.day_state(plan, NOW, frozenset()), 'done')
        plan['units'][0]['state'] = 'client_refused'
        self.assertEqual(r.day_state(plan, NOW, frozenset()), 'anomaly')


    def test_a_named_partial_closes_only_while_its_evidence_holds(self):
        partial = dict(state='pending', attempt=1, refusal='', receipts=[
            dict(attempt=1, outcome='partial', media_files=1, media_bytes=5, sidecar_files=1, sidecar_bytes=1,
                 remaining_files=2, refusal='', client_version='v')])
        refused = dict(partial, state='client_refused', refusal='x', receipts=[dict(partial['receipts'][0], outcome='refused', refusal='x')])
        for unit, entry, evidence, closes in ((partial, {}, True, True), (dict(partial, state='retired'), {}, True, True),
                                              (partial, {}, False, False),                 # the server's records disagree
                                              (partial, dict(plan_id=78), True, False),     # named for another plan
                                              (partial, dict(plan_sha256='c' * 64), True, False),  # another digest
                                              (dict(partial, state='permitted'), {}, True, False),
                                              (dict(partial, receipts=[]), {}, True, False),
                                              (refused, {}, True, False)):
            with self.subTest(state=unit['state'], entry=entry, evidence=evidence, receipts=len(unit['receipts'])), \
                    tempfile.TemporaryDirectory() as root, patch.object(r, 'utcnow', return_value=NOW), patch.object(r.time, 'sleep'):
                job = FakeDayRunner(root)
                job.alert = lambda subject: job.events.append('alert')
                job.day.update(mode='enabled', approved_until=(NOW - timedelta(hours=1)).isoformat())
                job.day['units'][0].update(unit)
                uid = job.day['units'][0]['unit_id']
                queries = []
                job.query = lambda sql, step: queries.append(sql) or evidence
                job.status.update(current_day_plan=77, started_day_plan_sha256=job.day['plan_sha256'], **{r.DAY_RECONCILED: {
                    str(uid): dict(dict(unit_id=uid, plan_id=77, plan_sha256=job.day['plan_sha256'], inventory_label='reconcile-1',
                                        reason='inventory matched', operator='op', at='2026-12-02T20:00:00Z'), **entry)}})
                if closes:
                    r.Runner.day_finish(job, job.day_plan(77))
                    self.assertIsNone(job.status['current_day_plan'])
                    self.assertEqual(job.day['mode'], 'retired')
                    self.assertIn("i.label='reconcile-1'", queries[-1])
                    self.assertIn('d.id=%d AND d.plan_id=77' % uid, queries[-1])
                else:
                    with self.assertRaises(r.Halt):
                        r.Runner.day_finish(job, job.day_plan(77))
                    self.assertNotIn('day-plans/77/close', job.events)

    def test_reconciled_units_must_be_well_formed_ownership_state(self):
        good = {'5': dict(unit_id=5, plan_id=77, plan_sha256='b' * 64, inventory_label='reconcile-1', reason='r', operator='op', at='t')}
        for bad in ({'5': dict(good['5'], unit_id=6)}, {'5': dict(good['5'], reason=' ')}, {'5': dict(good['5'], plan_id='77')},
                    {'x': good['5']}, {'5': dict(good['5'], operator=None)}, {'5': dict(good['5'], plan_sha256='B' * 64)},
                    {'5': dict(good['5'], inventory_label="x' OR true --")}, {'5': {k: v for k, v in good['5'].items() if k != 'inventory_label'}}):
            with self.subTest(bad=bad), tempfile.TemporaryDirectory() as root:
                (Path(root) / 'status.json').write_text(json.dumps({'current_plan': None, 'last_error': None, r.DAY_RECONCILED: bad}))
                job = r.Runner(Path('.'), Path(root))
                with self.assertRaisesRegex(r.Halt, 'ownership unreadable'):
                    job.initialize()
                job.lock.close()
        with tempfile.TemporaryDirectory() as root:
            (Path(root) / 'status.json').write_text(json.dumps({'current_plan': None, 'last_error': None, r.DAY_RECONCILED: good}))
            job = r.Runner(Path('.'), Path(root))
            job.initialize()
            job.query = lambda sql, step: True
            self.assertEqual(r.Runner.day_reconciled(job, {'id': 77, 'plan_sha256': 'b' * 64}), frozenset({5}))
            self.assertEqual(r.Runner.day_reconciled(job, {'id': 78, 'plan_sha256': 'b' * 64}), frozenset())
            job.query = lambda sql, step: False
            self.assertEqual(r.Runner.day_reconciled(job, {'id': 77, 'plan_sha256': 'b' * 64}), frozenset())
            job.lock.close()

    def test_the_reconcile_tool_refuses_while_the_runner_holds_its_lock(self):
        with tempfile.TemporaryDirectory() as root:
            (Path(root) / 'status.json').write_text(json.dumps({'current_plan': None, 'last_error': None}))
            args = [sys.executable, str(Path(r.__file__).with_name('reconcile_day_unit.py')), '--state', root, '--plan-id', '115',
                    '--plan-sha256', 'b' * 64, '--unit-id', '1219', '--inventory-label', 'reconcile-1219', '--operator', 'op', '--reason', 'r']
            job = r.Runner(Path('.'), Path(root))
            job.initialize()
            held = subprocess.run(args, capture_output=True, text=True)
            self.assertIn('holds its lock', held.stderr)
            job.lock.close()
            self.assertEqual(subprocess.run(args, capture_output=True, text=True).returncode, 0)
            entry = json.loads((Path(root) / 'status.json').read_text())[r.DAY_RECONCILED]['1219']
            self.assertEqual((entry['plan_id'], entry['inventory_label']), (115, 'reconcile-1219'))
            job = r.Runner(Path('.'), Path(root))
            job.initialize()  # the entry it wrote is valid ownership state
            job.lock.close()

class FakeDayRunner(FakeRunner):
    def __init__(self, root, dry_run=False):
        super().__init__(root, dry_run)
        self.timezones, self.keep_everything = {3: 'UTC'}, {78}
        self.best14 = {3: ['2026-07-01']}
        self.best14_loaded = {3}
        self.repo = root
        self.folders = {'f': 3}
        self.day, self.day_cat = day_fixture(r.date(2026, 8, 12))
        self.day_picks = [77]
        # A closed per-file record: the day lane's own gate (per_file_closed).
        self.p.update(mode='retired', master_deletion_enabled=False)
        self.status.update(recovery_history={'42': dict(sha256='b'*64, issued=1)}, recovery_plan_id=42)

    def active(self):
        return {'plans': [], 'batches': 0, 'day_plans': [77] if self.day['mode'] == 'enabled' else []}
    def day_plan(self, pid): return copy.deepcopy(self.day)
    def day_catalog(self, plan): return self.day_cat
    def day_gss_loaded(self): return True
    def load_best14_days(self): return self.best14
    def ke_survivors_loaded(self): return True
    def day_pilot_balance(self): return (r.TRIAL_MAX_UNITS, r.TRIAL_MAX_BYTES)
    def day_pick(self): return self.day_picks.pop(0) if self.day_picks else None
    def day_inventories(self, plan): self.events.append('inventory'); return True
    def finish_health(self): raise AssertionError('the day lane must not read finish health')
    def idle(self): self.events.append('idle')
    def plan(self, pid): return dict(copy.deepcopy(self.p), id=pid)
    def api(self, method, path, body=None):
        self.events.append(path)
        if path.endswith('/control'):
            self.control = body
            self.day.update(mode=body['mode'], approval_reason=body['reason'], approved_until=(NOW + timedelta(hours=24)).isoformat())
        if path.endswith('/close'):
            self.day['mode'] = 'retired'
        return {'id': 77, 'plan_sha256': self.day['plan_sha256'], 'mode': self.day['mode']}


class GSSLoadedQueryTests(unittest.TestCase):
    def test_the_roster_check_parses_psql_output_as_json(self):
        # psql -XqAt prints a bare boolean as t/f, which is not JSON; only
        # to_json(...) prints true/false. The old bare EXISTS halted every day start.
        with tempfile.TemporaryDirectory() as root:
            job = r.Runner(Path('.'), Path(root))
            job.preparer = lambda: None
            job.prepare = types.SimpleNamespace(pg_env=lambda: {}, transient_sql_failure=lambda err: None)

            def psql(argv, input, **kw):
                sql = input.decode()
                out = b'true\n' if 'to_json(EXISTS(' in sql else b't\n'
                return subprocess.CompletedProcess(argv, 0, out, b'')
            with patch.object(r.subprocess, 'run', side_effect=psql):
                self.assertIs(job.day_gss_loaded(), True)


class DayLoopTests(unittest.TestCase):
    def test_a_plan_naming_keep_everything_is_closed_for_replanning(self):
        with tempfile.TemporaryDirectory() as root, patch.object(r, 'utcnow', return_value=NOW):
            job = FakeDayRunner(root)
            job.day['units'][0]['stream_id'] = 78
            job.day['plan_sha256'] = r.day_digest(job.day['units'])
            self.assertIsNone(job.day_checked(job.day))
            self.assertEqual(job.day['mode'], 'retired')
            self.assertIsNone(job.status['current_day_plan'])
            (Path(root) / 'dry').mkdir()
            dry = FakeDayRunner(Path(root) / 'dry', dry_run=True)
            dry.day['units'][0]['stream_id'] = 78
            dry.day['plan_sha256'] = r.day_digest(dry.day['units'])
            with self.assertRaisesRegex(r.Halt, 'cannot be closed by a dry run'):
                dry.day_checked(dry.day)

    def test_a_non_keep_everything_plan_passes_without_a_survivor_sample(self):
        with tempfile.TemporaryDirectory() as root, patch.object(r, 'utcnow', return_value=NOW):
            job = FakeDayRunner(root)
            self.assertEqual(job.day_checked(job.day), 100)  # No survivor proof for this class.

    def test_day_pick_prepares_only_non_keep_everything_streams_with_trial_bounds(self):
        with tempfile.TemporaryDirectory() as root, patch.object(r, 'utcnow', return_value=NOW):
            job = FakeDayRunner(root)
            calls = []
            with patch.object(job, 'prepare_stream', side_effect=lambda sid, args, exclusions: calls.append((sid, args)) or False):
                self.assertIsNone(r.Runner.day_pick(job))
            self.assertTrue(calls)
            self.assertNotIn(78, [sid for sid, _ in calls])
            self.assertTrue(all(args[args.index('--max-units') + 1] == str(r.TRIAL_MAX_UNITS) and
                                args[args.index('--max-bytes') + 1] == str(r.TRIAL_MAX_BYTES) for _, args in calls))

    def test_the_trial_bound_is_the_servers_balance_minned_with_its_own(self):
        with tempfile.TemporaryDirectory() as root:
            job = FakeDayRunner(root)
            # The server's authoritative balance (0280) is the only accounting:
            # the runner never counts claimed work itself.
            job.day_pilot_balance = lambda: (2, 10**10 - 300)
            self.assertEqual(r.Runner.day_trial_bound(job), (2, 10**10 - 300))
            # The runner's own bound is an additional min(), never a raise.
            job.day_pilot_balance = lambda: (9, 10**10)
            self.assertEqual(r.Runner.day_trial_bound(job), (r.TRIAL_MAX_UNITS, r.TRIAL_MAX_BYTES))
            job.status['day_trial_bound'] = {'max_units': 20, 'max_bytes': 10**11}
            self.assertEqual(r.Runner.day_trial_bound(job), (9, 10**10))
            job.status['day_trial_bound'] = {'max_units': 2, 'max_bytes': 10**11}
            self.assertEqual(r.Runner.day_trial_bound(job), (2, 10**10))
            # A balance of zero units latches the pilot's own STOP.
            job.day_pilot_balance = lambda: (0, 10**10)
            with patch.object(job, 'publish_stop', return_value=True) as publish, patch.object(job, 'alert') as alert:
                self.assertIsNone(r.Runner.day_trial_bound(job))
                self.assertEqual(publish.call_args.args, (r.StopReason.PILOT_COMPLETE_AWAITING_REVIEW,))
                self.assertEqual(alert.call_count, 1)
            self.assertTrue(job.stopping)
            self.assertEqual(job.status['phase'], 'day_complete')
            self.assertEqual((Path(root) / 'STOP').exists(), False)  # publish_stop is patched; no real latch here.
            job.stopping = False
            # A malformed balance is refused, never guessed.
            job.day_pilot_balance = lambda: r.Runner.day_pilot_balance(job)
            job.api = lambda method, path, body=None: {'remaining_units': 'lots', 'remaining_bytes': 10**10}
            with self.assertRaisesRegex(r.Halt, 'day pilot balance is invalid'):
                r.Runner.day_trial_bound(job)
            job.api = lambda method, path, body=None: {'remaining_units': 9, 'remaining_bytes': 10**10}
            job.status['day_trial_bound'] = {'max_units': 'lots', 'max_bytes': 10**11}
            with self.assertRaisesRegex(r.Halt, 'override is invalid'):
                r.Runner.day_trial_bound(job)

    def test_the_runner_reads_the_server_pilot_balance_endpoint(self):
        with tempfile.TemporaryDirectory() as root:
            job = FakeDayRunner(root)
            reads = []
            job.api = lambda method, path, body=None: reads.append((method, path)) or {'remaining_units': 3, 'remaining_bytes': 700}
            self.assertEqual(r.Runner.day_pilot_balance(job), (3, 700))
            self.assertEqual(reads, [('GET', 'day-pilot')])

    def test_day_pick_runs_keep20_swaps_ahead_of_every_other_lane(self):
        # Owner (Dec 2): swaps go first. Streams go round robin; each gets a swap-only
        # pass, then its full walk; a stream whose swap pass found none skips it for an hour.
        with tempfile.TemporaryDirectory() as root, patch.object(r, 'utcnow', return_value=NOW):
            job = FakeDayRunner(root)
            job.windows = {3: job.windows[3], 5: job.windows[3]}
            calls = []
            def prepare(sid, args, exclusions):
                calls.append((sid, '--swap-only' in args, args[args.index('--label-prefix') + 1].split('-')[0]))
                out = Path(args[args.index('--out') + 1])
                out.mkdir(parents=True, exist_ok=True)
                (out / 'summary.json').write_text(json.dumps({'receipts': [{'id': 9}] if (sid, '--swap-only' in args) == (5, True) else []}))
                return True
            with patch.object(job, 'prepare_stream', side_effect=prepare), patch.object(r.time, 'monotonic', return_value=10**6):
                self.assertEqual(r.Runner.day_pick(job), 9)
                self.assertEqual(calls, [(3, True, 'kswap'), (3, False, 'kday'), (5, True, 'kswap')])
                calls.clear()
                job.windows = {3: job.windows[3]}
                self.assertIsNone(r.Runner.day_pick(job))
                self.assertEqual(calls, [(3, False, 'kday')])  # 3's swap pass found none just now.
            calls.clear()
            with patch.object(job, 'prepare_stream', side_effect=prepare), \
                    patch.object(r.time, 'monotonic', return_value=10**6 + r.SWAP_RECHECK_SEC):
                self.assertIsNone(r.Runner.day_pick(job))
            self.assertEqual(calls, [(3, True, 'kswap'), (3, False, 'kday')])
            # A stream whose latest preparation left nothing waiting for a cover gets no swap pass.
            calls.clear()
            done = Path(root) / 'day-plans' / 'kday-20991231-235959-s3'
            done.mkdir()
            (done / 'summary.json').write_text(json.dumps({'receipts': [], 'swap_uncovered_bytes': 0}))
            with patch.object(job, 'prepare_stream', side_effect=prepare), \
                    patch.object(r.time, 'monotonic', return_value=10**7):
                self.assertIsNone(r.Runner.day_pick(job))
            self.assertEqual(calls, [(3, False, 'kday')])
            (done / 'summary.json').write_text(json.dumps({'receipts': [], 'swap_uncovered_bytes': 7}))
            self.assertEqual(r.Runner.swap_waiting(job), {3, 5})  # 5's latest swap pass admitted a plan.
            for bad in ('{', '{}', '{"receipts": [], "swap_uncovered_bytes": null}', '[]'):
                (done / 'summary.json').write_text(bad)
                self.assertEqual(r.Runner.swap_waiting(job), {3, 5})  # Unknown, never a STOP.

    def test_day_pick_fails_closed_without_a_gss_roster(self):
        with tempfile.TemporaryDirectory() as root:
            job = FakeDayRunner(root)
            job.day_gss_loaded = lambda: False
            with patch.object(job, 'prepare_stream', side_effect=AssertionError('prepared')):
                with self.assertRaisesRegex(r.Halt, 'complete GSS roster is not loaded'):
                    r.Runner.day_pick(job)

    def test_a_directory_day_is_inventoried_before_enable(self):
        # The runner queues the exact stream-day inventory and waits for it, so a
        # missing inventory is never a refused enable or a STOP.
        with tempfile.TemporaryDirectory() as root, patch.object(r, 'utcnow', return_value=NOW), \
                patch.object(r.time, 'sleep'):
            job = FakeDayRunner(root)
            plan = dict(id=77, units=[dict(relative_dir='f/August/12-Wednesday', local_date='2026-08-12', stream_id=3)])
            writes, answers = [], [dict(missing=1, failed=0), dict(missing=0, failed=0)]
            job.write = lambda sql, step: writes.append(sql)
            job.query = lambda sql, step='': answers.pop(0)
            job.stopped = lambda: False
            self.assertTrue(r.Runner.day_inventories(job, plan))
            self.assertEqual(len(writes), 1)
            self.assertIn('INSERT INTO nas_restore_day_scope', writes[0])
            self.assertIn("prior.state='accounted'", writes[0])
            self.assertIn('prior.updated_at>=ub.leased_at', writes[0])
            self.assertIn("SELECT 13,'runner-day-77-", writes[0])
            self.assertEqual(answers, [])
            answers[:] = [dict(missing=1, failed=1)]
            with self.assertRaisesRegex(r.Halt, 'inventory failed'):
                r.Runner.day_inventories(job, plan)
            # A names-mode unit (KE stream 78, or a flat or collated day) needs none.
            job.write = job.query = None
            self.assertTrue(r.Runner.day_inventories(job, dict(id=78, units=[dict(relative_dir='f/August/12-Wednesday', local_date='2026-08-12', stream_id=78)])))

    def test_a_running_keep_everything_plan_is_monitored_on_its_own_lane(self):
        with tempfile.TemporaryDirectory() as root, patch.object(r, 'utcnow', return_value=NOW):
            job = FakeDayRunner(root)
            plan = dict(units=[dict(stream_id=78, state='pending', attempt=0, receipts=[], permit_live=False)], ke_day_deletion_enabled=True, day_deletion_enabled=False,
                        deleted_media_files=0, deleted_media_bytes=0)
            job.day_plan = lambda pid: plan
            job.day_finish = lambda p: (_ for _ in ()).throw(AssertionError('finished a running KE plan'))
            job.active = lambda: {'plans': [], 'batches': 0, 'day_plans': [77]}
            with patch.object(r, 'day_state', return_value='running'), \
                    patch.object(r.time, 'sleep', side_effect=StopIteration):
                with self.assertRaises(StopIteration):
                    r.Runner.day_monitor(job, 77)
            finished = []
            job.day_finish = finished.append
            plan['ke_day_deletion_enabled'] = False
            with patch.object(r, 'day_state', return_value='running'):
                r.Runner.day_monitor(job, 77)
            self.assertEqual(finished, [plan])

    def test_day_activation_needs_the_day_switch(self):
        with tempfile.TemporaryDirectory() as root, patch.object(r, 'utcnow', return_value=NOW):
            job = FakeDayRunner(root)
            job.day['day_deletion_enabled'] = False
            with self.assertRaisesRegex(r.Halt, 'day deletion switch'):
                job.run_day()
            self.assertEqual(job.events, ['idle'])
            job.day['day_deletion_enabled'] = True
            job.day_enable = lambda p: False
            job.run_day()
            self.assertEqual(job.status['phase'], 'stopped')

    def test_dry_run_never_enables(self):
        with tempfile.TemporaryDirectory() as root, patch.object(r, 'utcnow', return_value=NOW):
            job = FakeDayRunner(root, dry_run=True)
            job.run_day()
            self.assertNotIn('day-plans/77/control', job.events)
            self.assertEqual(job.status['phase'], 'day_dry_run_pass')

    def test_a_finished_pilot_latches_its_own_stop_and_prepares_nothing(self):
        with tempfile.TemporaryDirectory() as root, patch.object(r, 'utcnow', return_value=NOW):
            job = FakeDayRunner(root)
            job.day_pick = lambda: r.Runner.day_pick(job)
            job.day_pilot_balance = lambda: (0, r.TRIAL_MAX_BYTES)
            with patch.object(job, 'prepare_stream', side_effect=AssertionError('prepared')):
                job.run_day()
            # The runner's own latch, with the distinct reason an operator clears
            # only by setting an explicit new bound.
            stop = json.loads((Path(root) / 'STOP').read_bytes())
            self.assertEqual((stop['schema'], stop['owner_id'], stop['reason']),
                             ('stoarama.cleanup-stop.v1', job.status['owner_id'], 'pilot_complete_awaiting_review'))
            self.assertEqual(job.status['phase'], 'stopped')
            self.assertIn('pilot_complete_awaiting_review', {x.value for x in r.IDLE_STOPS})

    def test_day_pick_hands_the_preparer_the_operator_bound(self):
        # The runner sizes nothing itself: it gates the lane on the server's
        # balance and passes the operator's bound; the preparer min()s the two.
        with tempfile.TemporaryDirectory() as root:
            job = FakeDayRunner(root)
            calls = []
            job.day_pilot_balance = lambda: (r.TRIAL_MAX_UNITS - 2, r.TRIAL_MAX_BYTES)
            with patch.object(job, 'prepare_stream', side_effect=lambda sid, args, exclusions: calls.append(args) or False):
                self.assertIsNone(r.Runner.day_pick(job))
            self.assertEqual(calls[0][calls[0].index('--max-units') + 1], str(r.TRIAL_MAX_UNITS))
            self.assertEqual(calls[0][calls[0].index('--max-bytes') + 1], str(r.TRIAL_MAX_BYTES))

    def test_failed_independent_check_never_enables(self):
        with tempfile.TemporaryDirectory() as root, patch.object(r, 'utcnow', return_value=NOW):
            job = FakeDayRunner(root)
            job.day_cat[0]['held'] = 1
            with self.assertRaisesRegex(r.Halt, 'held'):
                job.run_day()
            self.assertEqual(job.events, [])

    def test_client_refusal_stops_before_close(self):
        with tempfile.TemporaryDirectory() as root, patch.object(r, 'utcnow', return_value=NOW), patch.object(r.time, 'sleep'):
            job = FakeDayRunner(root)
            def refused(pid):
                job.day['units'][0]['state'] = 'client_refused'
                r.Runner.day_monitor(job, pid)
            job.day.update(mode='enabled', approved_until=(NOW + timedelta(hours=1)).isoformat())
            with self.assertRaisesRegex(r.Halt, 'refused a permitted directory-day'):
                refused(77)
            self.assertNotIn('day-plans/77/close', job.events)

    def test_an_absent_refusal_retires_the_plan_and_excludes_the_stream(self):
        for refusal, absent in (('permitted directory is absent', True),
                                ("permitted name 'a.mp4' is absent", True),
                                ("permitted name 'a.mp4' is not the inventoried 5-byte regular file", False),
                                ("stitched cover 'joined/x.mp4' is unavailable: FileNotFoundError", False),
                                ('permitted directory is absent; and more', False)):
            for attempt, media in ((1, 0), (2, 0), (1, 3)):
                with self.subTest(refusal=refusal, attempt=attempt, media=media), tempfile.TemporaryDirectory() as root, \
                        patch.object(r, 'utcnow', return_value=NOW), patch.object(r.time, 'sleep'):
                    job = FakeDayRunner(root)
                    job.alert = lambda subject: job.events.append('alert')
                    def refused(pid):
                        job.day['units'][0].update(state='client_refused', attempt=attempt, refusal=refusal, receipts=[
                            dict(attempt=attempt, outcome='refused', media_files=media, media_bytes=media, sidecar_files=0,
                                 sidecar_bytes=0, remaining_files=0, refusal=refusal, client_version='v')])
                        r.Runner.day_monitor(job, pid)
                    job.day.update(mode='enabled', approved_until=(NOW + timedelta(hours=1)).isoformat())
                    sid = str(job.day['units'][0]['stream_id'])
                    if absent and attempt == 1 and media == 0:
                        refused(77)
                        self.assertIn('day-plans/77/close', job.events)
                        self.assertIn('alert', job.events)
                        self.assertEqual(job.day['mode'], 'retired')
                        self.assertEqual(job.status[r.DAY_EXCLUSIONS][sid]['client_refused'], True)
                        self.assertIsNone(job.status['current_day_plan'])
                        self.assertFalse(job.stream_ready(int(sid), r.DAY_EXCLUSIONS))
                    else:
                        with self.assertRaisesRegex(r.Halt, 'refused a permitted directory-day'):
                            refused(77)
                        self.assertNotIn('day-plans/77/close', job.events)
                        self.assertNotIn(sid, job.status.get(r.DAY_EXCLUSIONS) or {})

    def test_a_plan_with_nothing_permitted_for_the_stall_time_is_closed(self):
        with tempfile.TemporaryDirectory() as root, patch.object(r, 'utcnow', return_value=NOW), patch.object(r.time, 'sleep'):
            job = FakeDayRunner(root)
            job.day.update(mode='enabled', approved_until=(NOW + timedelta(hours=20)).isoformat())
            clock = iter(range(0, 100000, 600))
            with patch.object(r.time, 'monotonic', side_effect=lambda: next(clock)):
                r.Runner.day_monitor(job, 77)
            self.assertIn('day-plans/77/close', job.events)
            self.assertEqual(job.day['mode'], 'retired')
            # The fixture's unit is no swap: a stalled non-swap plan pauses no swaps.
            self.assertNotIn('day_stalled', job.status)
        with tempfile.TemporaryDirectory() as root, patch.object(r, 'utcnow', return_value=NOW), patch.object(r.time, 'sleep'):
            job = FakeDayRunner(root)
            job.day_swap = lambda u: True
            job.day.update(mode='enabled', approved_until=(NOW + timedelta(hours=20)).isoformat())
            clock = iter(range(0, 100000, 600))
            with patch.object(r.time, 'monotonic', side_effect=lambda: next(clock)):
                r.Runner.day_monitor(job, 77)
            self.assertGreater(job.status['day_stalled'][str(job.day['units'][0]['stream_id'])], 0)
            self.assertIsNone(job.status['current_day_plan'])
        # A plan whose stream left the keep windows (a restart reloaded them) still closes, pausing nothing.
        with tempfile.TemporaryDirectory() as root, patch.object(r, 'utcnow', return_value=NOW), patch.object(r.time, 'sleep'):
            job = FakeDayRunner(root)
            job.windows = {}
            job.day.update(mode='enabled', approved_until=(NOW + timedelta(hours=20)).isoformat())
            clock = iter(range(0, 100000, 600))
            with patch.object(r.time, 'monotonic', side_effect=lambda: next(clock)):
                r.Runner.day_monitor(job, 77)
            self.assertEqual(job.day['mode'], 'retired')
            self.assertNotIn('day_stalled', job.status)

    def test_a_stalled_plan_with_a_permitted_unit_is_never_closed_by_the_stall(self):
        for unit in (dict(state='pending', attempt=1), dict(state='permitted', attempt=1), dict(state='refused', attempt=1)):
            with self.subTest(**unit), tempfile.TemporaryDirectory() as root, patch.object(r, 'utcnow', return_value=NOW), \
                    patch.object(r.time, 'sleep', side_effect=[None] * 20 + [StopIteration]):
                job = FakeDayRunner(root)
                job.day.update(mode='enabled', approved_until=(NOW + timedelta(hours=20)).isoformat())
                job.day['units'][0].update(unit, permit_live=False)
                clock = iter(range(0, 100000, 600))
                with patch.object(r, 'day_state', return_value='running'), \
                        patch.object(r.time, 'monotonic', side_effect=lambda: next(clock)):
                    with self.assertRaises(StopIteration):
                        r.Runner.day_monitor(job, 77)
                self.assertNotIn('day-plans/77/close', job.events)

    def test_no_close_path_lifts_the_server_halt_of_an_unfinished_unit(self):
        swap_refusal = r.DAY_SWAP_HALT_REFUSAL + 'catalogued clip is held'
        absent = dict(state='client_refused', attempt=1, refusal='permitted directory is absent', receipts=[
            dict(attempt=1, outcome='refused', media_files=0, media_bytes=0, sidecar_files=0, sidecar_bytes=0,
                 remaining_files=0, refusal='permitted directory is absent', client_version='v')])
        for unit, closes in ((dict(state='pending', attempt=1), False),      # partial receipt
                             (dict(state='permitted', attempt=1), False),    # expired, no receipt
                             (dict(state='refused', attempt=1, refusal='a resumed re-check failed'), False),
                             (dict(state='refused', attempt=1, refusal=swap_refusal), True),
                             (dict(state='deleted', attempt=1), True),
                             (absent, True),
                             (dict(state='pending', attempt=0), True)):
            for mode in ('enabled', 'paused', 'retired'):
                with self.subTest(unit=unit['state'], refusal=unit.get('refusal'), mode=mode), tempfile.TemporaryDirectory() as root, \
                        patch.object(r, 'utcnow', return_value=NOW), patch.object(r.time, 'sleep'):
                    job = FakeDayRunner(root)
                    job.alert = lambda subject: job.events.append('alert')
                    job.day.update(mode=mode, approved_until=(NOW - timedelta(hours=1)).isoformat())
                    job.day['units'][0].update(dict(refusal='', receipts=[]), **unit)
                    job.status.update(current_day_plan=77, started_day_plan_sha256=job.day['plan_sha256'])
                    if closes:
                        r.Runner.day_finish(job, job.day_plan(77))
                        self.assertIsNone(job.status['current_day_plan'])
                        self.assertEqual(job.day['mode'], 'retired')
                    else:
                        with self.assertRaisesRegex(r.Halt, 'permitted day unit did not finish'):
                            r.Runner.day_finish(job, job.day_plan(77))
                        self.assertNotIn('day-plans/77/close', job.events)

    def test_day_picks_go_round_robin_with_swaps_first_and_stalled_swaps_paused(self):
        with tempfile.TemporaryDirectory() as root, patch.object(r, 'utcnow', return_value=NOW):
            job = FakeDayRunner(root)
            calls = []
            job.day_trial_bound = lambda: 1
            job.trial_bound_override = lambda: (1, 1)
            job.windows = dict.fromkeys([3, 5, 9], 'UTC')
            job.swap_waiting = lambda: {3, 5, 9}
            def prepare(sid, args, exclusions):
                # Each walk runs and admits nothing.
                calls.append((sid, '--swap-only' in args, '--no-swaps' in args))
                out = r.Path(args[args.index('--out') + 1])
                out.mkdir(parents=True, exist_ok=True)
                (out / 'summary.json').write_text('{"receipts": []}')
                job.swap_idle = {}
                return True
            job.prepare_stream = prepare
            job.status['day_last_stream'] = 3
            r.Runner.day_pick(job)
            # After stream 3: 5, 9, then 3; each stream's swaps alone first, then every lane.
            self.assertEqual(calls, [(5, True, False), (5, False, False), (9, True, False), (9, False, False),
                                     (3, True, False), (3, False, False)])
            # A stall pauses only that stream's swaps until its next full walk, which plans no swaps.
            calls.clear()
            job.status['day_stalled'] = {'9': r.time.time() - 10 * r.SWAP_RECHECK_SEC}
            r.Runner.day_pick(job)
            self.assertEqual(calls, [(5, True, False), (5, False, False), (9, False, True), (3, True, False), (3, False, False)])
            self.assertEqual(job.status['day_stalled'], {})
            # A walk that never ran (an admission 409 excludes the stream) keeps the pause.
            calls.clear()
            job.status['day_stalled'] = {'9': r.time.time()}
            job.prepare_stream = lambda sid, args, exclusions: calls.append((sid, '--swap-only' in args, '--no-swaps' in args)) or False
            r.Runner.day_pick(job)
            self.assertIn((9, False, True), calls)
            self.assertIn('9', job.status['day_stalled'])
            job.prepare_stream = prepare
            del job.status['day_stalled']
            calls.clear()
            job.status['day_last_stream'] = 999  # a stream that left the windows: the walk wraps
            r.Runner.day_pick(job)
            self.assertEqual([c[0] for c in calls], [3, 3, 5, 5, 9, 9])

    def test_an_absent_refusal_beside_a_partial_unit_stops(self):
        with tempfile.TemporaryDirectory() as root, patch.object(r, 'utcnow', return_value=NOW), patch.object(r.time, 'sleep'):
            job = FakeDayRunner(root)
            absent = dict(job.day['units'][0], state='client_refused', attempt=1, refusal='permitted directory is absent', receipts=[
                dict(attempt=1, outcome='refused', media_files=0, media_bytes=0, sidecar_files=0, sidecar_bytes=0,
                     remaining_files=0, refusal='permitted directory is absent', client_version='v')])
            partial = dict(job.day['units'][0], state='pending', attempt=1, refusal='', receipts=[
                dict(attempt=1, outcome='partial', media_files=1, media_bytes=5, sidecar_files=0, sidecar_bytes=0,
                     remaining_files=1, refusal='', client_version='v')])
            self.assertEqual(r.day_state(dict(job.day, units=[absent]), NOW, frozenset()), 'absent')
            self.assertEqual(r.day_state(dict(job.day, units=[absent, partial]), NOW, frozenset()), 'anomaly')
            self.assertEqual(r.day_state(dict(job.day, units=[absent, dict(partial, state='deleted')]), NOW, frozenset()), 'absent')
            self.assertEqual(r.day_state(dict(job.day, units=[absent, dict(partial, state='permitted')]), NOW, frozenset()), 'anomaly')
            self.assertEqual(r.day_state(dict(job.day, units=[absent, dict(partial, attempt=0, receipts=[])]), NOW, frozenset()), 'absent')
            swap = dict(partial, state='refused', receipts=[], refusal=r.DAY_SWAP_HALT_REFUSAL + 'catalogued clip is held')
            self.assertEqual(r.day_state(dict(job.day, units=[absent, swap]), NOW, frozenset()), 'absent')
            self.assertEqual(r.day_state(dict(job.day, units=[absent, dict(swap, refusal='a resumed re-check failed')]), NOW, frozenset()), 'anomaly')

    def test_a_restart_after_an_absent_close_keeps_the_exclusion(self):
        with tempfile.TemporaryDirectory() as root, patch.object(r, 'utcnow', return_value=NOW), patch.object(r.time, 'sleep'):
            job = FakeDayRunner(root)
            job.alert = lambda subject: job.events.append('alert')
            job.day['units'][0].update(state='client_refused', attempt=1, refusal='permitted directory is absent', receipts=[
                dict(attempt=1, outcome='refused', media_files=0, media_bytes=0, sidecar_files=0, sidecar_bytes=0,
                     remaining_files=0, refusal='permitted directory is absent', client_version='v')])
            # Crashed after the close, before the final save: the plan is retired
            # and still current.
            job.day['mode'] = 'retired'
            job.status.update(current_day_plan=77, started_day_plan_sha256=job.day['plan_sha256'])
            job.day_picks = []
            job.run_day()
            sid = str(job.day['units'][0]['stream_id'])
            self.assertEqual(job.status[r.DAY_EXCLUSIONS][sid]['client_refused'], True)
            self.assertIsNone(job.status['current_day_plan'])
            self.assertNotIn('day-plans/77/close', job.events)

    def test_per_file_run_refuses_open_day_ownership(self):
        with tempfile.TemporaryDirectory() as root:
            job = FakeRunner(root)
            job.status['current_day_plan'] = 77
            with self.assertRaisesRegex(r.Halt, 'day cleanup ownership'):
                job.run()


class DayLaneDecoupleTests(unittest.TestCase):
    """The day lane never waits on D: per-file deletion is hard-off (#682), so the
    finish verifier can never refresh again. It gates on the server's plans instead."""
    def job(self, root, **status):
        job = FakeDayRunner(root)
        job.p.update(mode='retired', master_deletion_enabled=False)
        job.status.update(recovery_history={'42': dict(sha256='b'*64, issued=1)}, recovery_plan_id=42, **status)
        return job

    def test_refuses_a_malformed_recovery_history(self):
        for history in (None, {}, 'x42', {'1_440': {}}, {' 42': {}}, {'043': {}}, {'43': {}}):
            with self.subTest(history=history), tempfile.TemporaryDirectory() as root, \
                    patch.object(r, 'utcnow', return_value=NOW):
                job = self.job(root)
                job.status['recovery_history'] = history
                with self.assertRaisesRegex(r.Halt, 'not a closed plan record'):
                    job.run_day()
                self.assertNotIn('day-plans/77/control', job.events)

    def test_a_stop_with_an_owned_enabled_day_plan_drains_it_and_keeps_the_stop(self):
        with tempfile.TemporaryDirectory() as root, patch.object(r, 'utcnow', return_value=NOW):
            job = self.job(root)
            job.day.update(mode='enabled', day_deletion_enabled=False,
                           approved_until=(NOW + timedelta(hours=1)).isoformat())
            job.status.update(current_day_plan=77, started_day_plan_sha256=job.day['plan_sha256'])
            (Path(root) / 'status.json').write_text(json.dumps(job.status))
            saved = json.dumps({'schema': 'stoarama.cleanup-stop.v1', 'owner_id': OWNER_ID,
                                'reason': 'owner', 'created_at': NOW.isoformat()})
            (Path(root) / 'STOP').write_text(saved)
            job.owner_validated = False
            job.validate_owner = lambda: setattr(job, 'owner_validated', True)
            job.admit_finish = lambda: self.fail('a day start must not admit finish')
            job.notify = lambda subject: job.events.append(('alert', subject))
            with patch.object(r, 'Runner', return_value=job), patch.object(r, 'command') as command, \
                    patch.object(r.sys, 'argv', ['runner', '--day-plans']), patch.object(r.signal, 'signal'), \
                    patch.object(r.sys, 'stderr', new=io.StringIO()):
                self.assertEqual(r.main(), 0)
            self.assertEqual(job.day['mode'], 'retired')
            self.assertIn('day-plans/77/control', job.events)
            self.assertEqual((Path(root) / 'STOP').read_text(), saved)
            command.assert_not_called()

    def test_a_day_run_proceeds_while_the_finish_verifier_is_latched_and_stale(self):
        with tempfile.TemporaryDirectory() as root, patch.object(r, 'utcnow', return_value=NOW):
            job = self.job(root)
            (Path(root) / 'status.json').write_text(json.dumps(job.status))
            # D's own state is latched, stale and carries a refresh error: never read.
            state = job.finish_state
            (state / 'admission.json').write_text(json.dumps(dict(failed=True, recovery_required=True, active={})))
            (state / 'recovery.json').write_text(json.dumps(dict(plan_id=42, plan_sha256='b'*64, problems=3, verified=0,
                delete_ever_issued=1, refresh_error='plan source unavailable', checked_at='2026-11-01T00:00:00+00:00')))
            job.finish_health = lambda: self.fail('the day lane must not read finish health')
            job.recovery = lambda plan: self.fail('the day lane must not recover D')
            job.owner_validated = False
            job.validate_owner = lambda: setattr(job, 'owner_validated', True)
            job.notify = lambda subject: job.events.append(('alert', subject))
            job.run_day = lambda: job.events.append('run_day')
            with patch.object(r, 'Runner', return_value=job), patch.object(r, 'command') as command, \
                    patch.object(r.sys, 'argv', ['runner', '--day-plans']), patch.object(r.signal, 'signal'), \
                    patch.object(r.sys, 'stderr', new=io.StringIO()):
                self.assertEqual(r.main(), 0)
            self.assertIn('run_day', job.events)
            self.assertEqual((Path(root) / 'STOP').exists(), False)
            command.assert_not_called()

    def test_refuses_when_a_recovered_plan_is_not_retired(self):
        for mode in ('dry_run', 'paused', 'enabled'):
            with self.subTest(mode=mode), tempfile.TemporaryDirectory() as root, \
                    patch.object(r, 'utcnow', return_value=NOW):
                job = self.job(root)
                job.p['mode'] = mode
                with self.assertRaisesRegex(r.Halt, 'per-file cleanup plan is not retired'):
                    job.run_day()
                self.assertNotIn('day-plans/77/control', job.events)

    def test_refuses_when_any_server_plan_reports_the_master_on(self):
        with tempfile.TemporaryDirectory() as root, patch.object(r, 'utcnow', return_value=NOW):
            job = self.job(root)
            job.p['master_deletion_enabled'] = True
            with self.assertRaisesRegex(r.Halt, 'per-file cleanup deletion switch is enabled'):
                job.run_day()
            self.assertNotIn('day-plans/77/control', job.events)

    def test_refuses_on_a_recovery_or_shutdown_latch(self):
        for status in (dict(recovery_error='x'), dict(shutdown_or_recovery_failed=True)):
            with self.subTest(status=status), tempfile.TemporaryDirectory() as root, \
                    patch.object(r, 'utcnow', return_value=NOW):
                job = self.job(root, **status)
                with self.assertRaisesRegex(r.Halt, 'owner must review before restart'):
                    job.run_day()
                # The local gate refuses the same state inside a running process.
                with self.assertRaisesRegex(r.Halt, 'recovery failure requires owner review'):
                    r.Runner.per_file_closed(job)
                self.assertNotIn('day-plans/77/control', job.events)

    def test_refuses_when_per_file_ownership_is_still_open(self):
        for status in (dict(current_plan=42), dict(next_plan=43)):
            with self.subTest(status=status), tempfile.TemporaryDirectory() as root, \
                    patch.object(r, 'utcnow', return_value=NOW):
                job = self.job(root, **status)
                with self.assertRaisesRegex(r.Halt, 'per-file cleanup ownership must close'):
                    job.run_day()
                self.assertNotIn('day-plans/77/control', job.events)

    def test_checks_the_closed_per_file_state_once_per_day_start(self):
        with tempfile.TemporaryDirectory() as root, patch.object(r, 'utcnow', return_value=NOW):
            job = self.job(root)
            checked = []
            job.plan = lambda pid: checked.append(pid) or dict(copy.deepcopy(job.p), id=pid)
            job.status['recovery_history']['43'] = dict(sha256='c'*64, issued=2)
            observed = []
            def watch(p):
                observed.append(list(checked))
                return 100
            job.day_checked = watch
            job.day_enable = lambda p: False
            job.run_day()
            # One server read per history entry, at the start; the re-check before
            # enable reads no per-file plan again.
            self.assertEqual(checked, [42, 43])
            self.assertEqual(observed, [[42, 43], [42, 43]])

    def test_the_day_monitor_never_reads_per_file_plans(self):
        with tempfile.TemporaryDirectory() as root, patch.object(r, 'utcnow', return_value=NOW):
            job = self.job(root)
            job.plan = lambda pid: self.fail('the day monitor must not read per-file plans')
            job.day.update(mode='enabled', day_deletion_enabled=False,
                           approved_until=(NOW + timedelta(hours=1)).isoformat())
            job.status.update(current_day_plan=77, started_day_plan_sha256=job.day['plan_sha256'])
            r.Runner.day_monitor(job, 77)
            self.assertEqual(job.day['mode'], 'retired')

    def test_a_day_start_never_holds_or_kicks_the_finish_verifier(self):
        with tempfile.TemporaryDirectory() as root:
            job = self.job(root)
            (Path(root) / 'status.json').write_text(json.dumps(job.status))
            job.owner_validated = False
            job.admit_finish = lambda: self.fail('a day start must not admit finish')
            job.hold = lambda stop: self.fail('a day start must not hold')
            job.validate_owner = lambda: setattr(job, 'owner_validated', True)
            job.run_day = lambda: job.events.append('run_day')
            job.notify = lambda subject: job.events.append(('alert', subject))
            with patch.object(r, 'Runner', return_value=job), patch.object(r, 'command') as command, \
                    patch.object(r.sys, 'argv', ['runner', '--day-plans']), patch.object(r.signal, 'signal'), \
                    patch.object(r.sys, 'stderr', new=io.StringIO()):
                self.assertEqual(r.main(), 0)
            self.assertIn('run_day', job.events)
            command.assert_not_called()

    def test_an_existing_stop_still_refuses_a_day_start_and_is_never_released(self):
        for raw in ({'schema': 'stoarama.cleanup-stop.v1', 'owner_id': OWNER_ID,
                     'reason': 'finish_admission_hold', 'created_at': NOW.isoformat()}, None):
            with self.subTest(stop=raw), tempfile.TemporaryDirectory() as root:
                job = self.job(root)
                (Path(root) / 'status.json').write_text(json.dumps(job.status))
                saved = json.dumps(raw) if raw else 'foreign STOP'
                (Path(root) / 'STOP').write_text(saved)
                job.owner_validated = False
                job.admit_finish = lambda: self.fail('a day start must not admit finish')
                job.validate_owner = lambda: setattr(job, 'owner_validated', True)
                job.run_day = lambda: self.fail('a stopped day start must not run')
                job.notify = lambda subject: job.events.append(('alert', subject))
                with patch.object(r, 'Runner', return_value=job), patch.object(r, 'command') as command, \
                        patch.object(r.sys, 'argv', ['runner', '--day-plans']), patch.object(r.signal, 'signal'), \
                        patch.object(r.sys, 'stderr', new=io.StringIO()):
                    self.assertEqual(r.main(), 0)
                self.assertEqual((Path(root) / 'STOP').read_text(), saved)
                command.assert_not_called()


class RestoreSampleTests(unittest.TestCase):
    """Full byte reads against a local conditional-S3 CLI fixture, never a live store."""
    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.addCleanup(self.tmp.cleanup)
        self.root = Path(self.tmp.name)
        self.job = FakeDayRunner(self.root)
        self.job.repo = Path(__file__).resolve().parents[3]
        self.bodies = {'managed/%d' % n: b'clip %d' % n for n in range(30)}
        self.plan_names(30)
        self.aws = self.root / 'aws'
        self.log = self.root / 'aws.jsonl'
        self.aws.write_text(r"""#!/usr/bin/python3 -I
import hashlib, json, os, pathlib, sys, time
args = sys.argv[1:]
operation = args[1]
key = args[args.index('--key') + 1]
body = bytes.fromhex(json.loads(os.environ['FIXTURE_BODIES'])[key])
etag = hashlib.md5(body).hexdigest()
assert args[args.index('--if-match') + 1] == '"' + etag + '"'
assert 's3cret' not in args
assert os.environ['AWS_SECRET_ACCESS_KEY'] == 's3cret'
with open(os.environ['FIXTURE_LOG'], 'a') as out:
    out.write(json.dumps([operation, key]) + '\n')
mode = os.environ.get('FAIL', '')
if mode == 'timeout': time.sleep(2)
if mode == 'transport': sys.exit(1)
version = 'fixture-version'
if operation == 'get-object':
    assert args[args.index('--version-id') + 1] == version
    pathlib.Path(args[-1]).write_bytes(body[:-1] if mode == 'short' else (b'x' * len(body) if mode == 'changed' else body))
    if mode == 'version': version = 'replacement'
print(json.dumps({'ETag': '"' + etag + '"', 'ContentLength': len(body), 'VersionId': version}))
""")
        self.aws.chmod(0o755)
        self.env = dict(R2_ACCESS_KEY_ID='id', R2_SECRET_ACCESS_KEY='s3cret', R2_ACCOUNT_ID='acct', R2_BUCKET='bucket',
                        FIXTURE_BODIES=json.dumps({key: b.hex() for key, b in self.bodies.items()}), FIXTURE_LOG=str(self.log))

    def plan_names(self, count):
        self.job.day['units'][0]['names'] = [dict(name='%03d.mp4' % n, size_bytes=len(self.bodies['managed/%d' % n])) for n in range(count)]
        self.job.day['plan_sha256'] = r.day_digest(self.job.day['units'])

    def row(self, n):
        body = self.bodies['managed/%d' % n]
        sha = hashlib.sha256(body).hexdigest()
        return ['managed/%d' % n, len(body), sha, sha, hashlib.md5(body).hexdigest()]

    def sample(self, rows, **env):
        sql = []
        with patch.object(self.job, 'query', side_effect=lambda q, step: sql.append(q) or rows), \
             patch.object(r, 'AWS', self.aws), patch.dict(os.environ, self.env | env), patch.object(r, 'utcnow', return_value=NOW):
            r.Runner.day_sample(self.job, self.job.day)
        calls = [json.loads(line) for line in self.log.read_text().splitlines()]
        return [key for operation, key in calls if operation == 'get-object'], sql[0]

    def test_twenty_random_hashed_names_are_actually_read(self):
        # The migrated-schema test executes the SQL selector; this seeded
        # fixture performs the full read and hash for a random subset.
        rows = [self.row(n) for n in random.Random(20261127).sample(range(30), 20)]
        fetched, sql = self.sample(rows)
        self.assertEqual(fetched, [row[0] for row in rows])
        self.assertIn('ORDER BY random() LIMIT 20', sql)
        self.assertIn('WHERE live AND cat_sha=nas_sha', sql)
        self.assertNotIn('collation_outputs', sql)
        [line] = [json.loads(l) for l in (self.root / 'runner.jsonl').read_text().splitlines()]
        self.assertEqual((line['phase'], line['names'], line['sampled']), ('day_restore_sample', 30, 20))
        self.assertTrue(line['minimum_met'] and line['verification_only'])
        self.assertEqual(line['verify_until'], (NOW + timedelta(seconds=r.RESTORE_TIMEOUT_SEC)).isoformat())
        self.assertEqual([e['key'] for e in line['survivors']], fetched)
        self.assertTrue(all(e['version_id'] == 'fixture-version' for e in line['survivors']))

    def test_short_duplicate_hashless_or_mismatched_sample_stops(self):
        rows = [self.row(n) for n in range(20)]
        for bad in (rows[:-1], rows[:-1] + rows[:1]):
            with self.assertRaisesRegex(r.Halt, 'too few distinct hashed names'):
                self.sample(bad)
        for change in ({2: None}, {3: 'f' * 64}, {2: 'f' * 64, 3: 'f' * 64}, {1: 999}):
            bad = copy.deepcopy(rows)
            bad[0] = [change.get(i, v) for i, v in enumerate(bad[0])]
            with self.subTest(change=change), self.assertRaises(r.Halt):
                self.sample(bad)

    def test_small_plan_reads_every_name_and_fails_on_change_short_read_or_transport(self):
        self.plan_names(2)
        rows = [self.row(0), self.row(1)]
        fetched, _ = self.sample(rows)
        self.assertEqual(fetched, [row[0] for row in rows])
        [line] = [json.loads(l) for l in (self.root / 'runner.jsonl').read_text().splitlines()]
        self.assertFalse(line['minimum_met'])
        self.assertTrue(line['verification_only'])
        for failure in ('short', 'changed', 'version', 'transport'):
            with self.subTest(failure=failure), self.assertRaises(r.Halt):
                self.sample(rows, FAIL=failure)

    def test_stalled_read_is_bounded_and_changed_plan_is_refused(self):
        self.plan_names(1)
        rows = [self.row(0)]
        with patch.object(r, 'RESTORE_TIMEOUT_SEC', 0.1), self.assertRaisesRegex(r.Halt, 'timed out'):
            self.sample(rows, FAIL='timeout')
        changed = copy.deepcopy(self.job.day)
        changed['mode'] = 'enabled'
        with patch.object(self.job, 'day_plan', return_value=changed), self.assertRaisesRegex(r.Halt, 'plan changed'):
            self.sample(rows)


class DayReconcileTests(unittest.TestCase):
    """A 5xx or transport failure on a day-plan mutation may follow a commit."""
    def job(self, root, posts, reads):
        job = FakeDayRunner(tempfile.mkdtemp(dir=root))
        job.posts, job.reads = [], list(reads)
        def api(method, path, body=None):
            job.posts.append(path)
            outcome = posts.pop(0)
            if isinstance(outcome, Exception):
                raise outcome
            return outcome
        def call(method, path, body=None):
            self.assertEqual((method, path), ('GET', 'day-plans/77'))
            outcome = job.reads.pop(0)
            if isinstance(outcome, Exception):
                raise outcome
            return outcome
        job.api, job.call = api, call
        return job

    def plan(self, job, **change):
        return dict(copy.deepcopy(job.day), **change)

    def body(self, job, mode='enabled'):
        return {'plan_sha256': job.day['plan_sha256'], 'mode': mode, 'reason': 'x'}

    def test_request_marks_only_transient_post_failures_unconfirmed(self):
        cases = [(r.urllib.error.HTTPError('https://invalid', 502, 'bad', {}, io.BytesIO(b'')), r.MutationUnconfirmed),
                 (r.urllib.error.URLError('reset'), r.MutationUnconfirmed),
                 (TimeoutError(), r.MutationUnconfirmed),
                 (r.urllib.error.HTTPError('https://invalid', 409, 'no', {}, io.BytesIO(b'')), r.RequestConflict),
                 (r.urllib.error.HTTPError('https://invalid', 400, 'no', {}, io.BytesIO(b'')), r.Halt)]
        for error, expected in cases:
            with self.subTest(error=error):
                opener = SimpleNamespace(open=unittest.mock.Mock(side_effect=error))
                with patch.object(r.urllib.request, 'build_opener', return_value=opener):
                    with self.assertRaises(r.Halt) as raised:
                        r.request('https://invalid', 'fixture', 'POST', {})
                self.assertIs(type(raised.exception), expected)

    def test_unconfirmed_mutation_that_committed_is_accepted_without_replay(self):
        with tempfile.TemporaryDirectory() as root, patch.object(r.time, 'sleep') as sleep, patch.object(r.sys, 'stderr', new=io.StringIO()):
            job = self.job(root, [r.MutationUnconfirmed('HTTP request failed (POST)')], [])
            job.reads = [self.plan(job, mode='enabled')]
            p = job.day_control(77, 'control', self.body(job), 'enabled')
            self.assertEqual((p['mode'], len(job.posts)), ('enabled', 1))
            sleep.assert_not_called()

    def test_unconfirmed_mutation_that_did_not_commit_is_retried_after_reading_back(self):
        with tempfile.TemporaryDirectory() as root, patch.object(r.time, 'sleep') as sleep, patch.object(r.sys, 'stderr', new=io.StringIO()):
            job = self.job(root, [r.MutationUnconfirmed('x'), r.MutationUnconfirmed('x'), {'id': 77, 'mode': 'paused'}],
                           [r.ReadFailure('HTTP transport failed (GET)')])
            job.reads.append(self.plan(job, mode='enabled'))
            self.assertEqual(job.day_control(77, 'control', self.body(job, 'paused'), 'paused'), {'id': 77, 'mode': 'paused'})
            self.assertEqual(len(job.posts), 3)
            self.assertEqual([c.args[0] for c in sleep.call_args_list], [5, 10])

    def test_refusal_is_accepted_only_when_the_plan_already_has_the_target(self):
        with tempfile.TemporaryDirectory() as root, patch.object(r.time, 'sleep') as sleep, patch.object(r.sys, 'stderr', new=io.StringIO()):
            job = self.job(root, [r.RequestConflict('x')], [])
            job.reads = [self.plan(job, mode='paused')]
            self.assertEqual(job.day_control(77, 'control', self.body(job, 'paused'), 'paused')['mode'], 'paused')
            for read in (self.plan(job, mode='dry_run'), self.plan(job, mode='enabled', plan_sha256='f' * 64),
                         self.plan(job, mode='enabled', id=78), r.ReadFailure('x')):
                with self.subTest(read=str(read)[:40]):
                    job = self.job(root, [r.RequestConflict('x')], [read])
                    with self.assertRaisesRegex(r.Halt, 'not confirmed'):
                        job.day_control(77, 'control', self.body(job), 'enabled')
                    self.assertEqual(len(job.posts), 1)
            sleep.assert_not_called()

    def test_retries_are_capped_and_real_refusals_still_halt(self):
        with tempfile.TemporaryDirectory() as root, patch.object(r.time, 'sleep') as sleep, patch.object(r.sys, 'stderr', new=io.StringIO()):
            n = len(r.SHORT_READ_RETRY_DELAYS)
            job = self.job(root, [r.MutationUnconfirmed('x')] * n, [])
            job.reads = [self.plan(job)] * n
            with self.assertRaisesRegex(r.Halt, 'close not confirmed'):
                job.day_control(77, 'close', self.body(job), 'retired')
            self.assertEqual((len(job.posts), sleep.call_count), (n, n - 1))
            job = self.job(root, [r.Halt('HTTP request failed (POST)')], [])
            with self.assertRaisesRegex(r.Halt, r'HTTP request failed \(POST\)'):
                job.day_control(77, 'control', self.body(job), 'enabled')

    def test_pause_and_close_of_an_enabled_plan_whose_day_switch_is_off(self):
        with tempfile.TemporaryDirectory() as root, patch.object(r, 'utcnow', return_value=NOW), patch.object(r.time, 'sleep'), \
             patch.object(r.sys, 'stderr', new=io.StringIO()):
            job = FakeDayRunner(root)
            original = job.api
            def flaky(method, path, body=None):
                original(method, path, body)  # The server commits, then the proxy answers 502.
                raise r.MutationUnconfirmed('HTTP request failed (POST)')
            job.api = flaky
            job.call = lambda method, path, body=None: copy.deepcopy(job.day)
            job.day.update(mode='enabled', day_deletion_enabled=False, approved_until=(NOW + timedelta(hours=1)).isoformat())
            job.status.update(current_day_plan=77, started_day_plan_sha256=job.day['plan_sha256'])
            job.run_day()
            self.assertEqual(job.events, ['day-plans/77/control', 'day-plans/77/close'])
            self.assertEqual(job.day['mode'], 'retired')

    def test_an_enabled_plan_with_the_day_switch_on_is_monitored(self):
        with tempfile.TemporaryDirectory() as root, patch.object(r, 'utcnow', return_value=NOW), patch.object(r.time, 'sleep'):
            job = FakeDayRunner(root)
            job.day.update(mode='enabled', approved_until=(NOW + timedelta(hours=1)).isoformat())
            job.status.update(current_day_plan=77, started_day_plan_sha256=job.day['plan_sha256'])
            monitored = []
            job.day_monitor = lambda pid: monitored.append(pid)
            job.run_day()
            self.assertEqual(monitored, [77])
            self.assertNotIn('day-plans/77/control', job.events)



if __name__ == '__main__': unittest.main()
