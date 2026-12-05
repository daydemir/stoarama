"""Offline tests: object storage and SQL are in-memory, shell commands are fakes."""
import contextlib
import datetime
from concurrent.futures import ThreadPoolExecutor
import errno
import gzip
import hashlib
import importlib.util
import io
import json
from pathlib import Path
import re
import shutil
import subprocess
import sys
import tempfile
import threading
import unittest
from unittest.mock import patch

HERE = Path(__file__).resolve().parent
spec = importlib.util.spec_from_file_location('gss_gen', HERE / 'gss_gen.py')
gss = importlib.util.module_from_spec(spec)
spec.loader.exec_module(gss)
REAL_S3 = gss.s3
PARENT, CANDIDATE, OTHER, ATTEMPT = ('a' * 32, 'b' * 32, 'c' * 32, 'd' * 32)


RECORDINGS = (1, 2)
WINDOWS = {1: ('2026-07-10', '2026-07-23'), 2: ('2026-08-01', '2026-08-14')}


def registry(gen, parent=None, recordings=RECORDINGS, windows=WINDOWS, number=1, held=True):
    """A registry carrying what gss_gen reads: identity, recording set, a
    metadata asset whose streams carry best14_start/best14_end, and one file."""
    metadata = gzip.compress(json.dumps({'streams': [
        {'id': r, 'best14_start': w[0], 'best14_end': w[1]} for r, w in sorted(windows.items())]}).encode(), mtime=0)
    key = 'assets/%d-%s/metadata.json' % (number, hashlib.sha256(metadata).hexdigest())
    asset = {'key': key, 'etag': '"' + hashlib.md5(metadata).hexdigest() + '"',
             'sha256': hashlib.sha256(metadata).hexdigest(), 'size_bytes': len(metadata)}
    files = {'1': {'key': 'joined/x.mp4', 'etag': '""', 'sha256': '0' * 64, 'size_bytes': 1}} if held else {}
    return (gzip.compress(json.dumps({'generation': gen, 'parent_generation': parent,
                                      'recording_ids': list(recordings), 'files': files,
                                      'assets': {'/public/metadata.json': asset}}).encode(), mtime=0),
            {key: metadata})


def reviewed_ledger(recordings=RECORDINGS, windows=WINDOWS):
    """The reviewed Best-14 days TSV: 14 consecutive days per recording, inside
    the window the registry claims."""
    rows = ['recording_id\tstream_id\tlocal_date']
    for rec in sorted(recordings):
        first = datetime.date.fromisoformat(windows[rec][0])
        rows += ['%d\t%d\t%s' % (rec, rec, (first + datetime.timedelta(days=n)).isoformat()) for n in range(14)]
    return ('\n'.join(rows) + '\n').encode()


def body(gen, parent=None):
    return registry(gen, parent)[0]


class PublisherDatabaseTest(unittest.TestCase):
    def test_cli_uses_same_local_database_as_pointer_queries(self):
        with tempfile.TemporaryDirectory() as tmp, patch.object(Path, 'home', return_value=Path(tmp)):
            path = Path(tmp) / 'Build/stoarama/local/recording-supervisor.env'
            path.parent.mkdir(parents=True)
            path.write_text('export DATABASE_URL="postgres://writer:fixture@example.test/ledger"\n')
            with patch.object(subprocess, 'run') as run:
                run.return_value.returncode = 0
                gss.ctl('status', '--json')
                self.assertEqual(run.call_args.kwargs['env']['DATABASE_URL'], 'postgres://writer:fixture@example.test/ledger')
                gss.pg('select 1')
                env = run.call_args.kwargs['env']
                self.assertEqual((env['PGHOST'], env['PGDATABASE']), ('example.test', 'ledger'))


class MockStore:
    """In-memory R2 plus a pin that, like 0290, only moves onto a generation with
    a completed ledger load: `loads` is the digest each generation serves."""

    def __init__(self, windows=WINDOWS, ledger=None):
        self.objects, self.metadata = {}, {}
        for gen, parent in [(PARENT, None), (CANDIDATE, PARENT), (OTHER, PARENT)]:
            reg, assets = registry(gen, parent, windows=windows)
            self.objects[gss.P + '/generations/' + gen + '.json'] = reg
            self.metadata.update(assets)
        self.objects[gss.CURRENT] = body(PARENT)
        self.ledger = ledger or reviewed_ledger(windows=windows)
        self.ledger_sha = hashlib.sha256(self.ledger).hexdigest()
        self.pin = PARENT
        self.loads = {PARENT: self.ledger_sha}
        self.cutovers = []
        self.before_put = lambda: None
        self.after_put = lambda: None
        self.before_pin = lambda: None
        self.after_pin = lambda: None
        self.delay_put = False
        self.outstanding = None
        self.delay_pin = False
        self.outstanding_pin = None
        # 0337's freeze row as FREEZE_SQL reads it: one row, frozen=false.
        self.freeze_row = '1\tt'
        self.frozen = None

    def state(self):
        return gss.registry(self.objects[gss.CURRENT])['generation'], self.pin

    def pin_to(self, gen):
        """Move the pin as a real publication would: 0290 admits only a
        generation with a completed load."""
        self.loads.setdefault(gen, self.ledger_sha)
        self.pin = gen

    def etag(self, key):
        return '"' + hashlib.md5(self.objects[key]).hexdigest() + '"'

    def s3(self, command, *args, check=True, single_attempt=False):
        def arg(flag):
            return args[args.index(flag) + 1]
        key = arg('--key')
        if command == 'head-object':
            if key not in self.objects and key not in self.metadata:
                return subprocess.CompletedProcess([], 1, '', 'not found')
        elif command == 'get-object':
            Path(args[-1]).write_bytes(self.objects.get(key) or self.metadata[key])
        elif command == 'copy-object':
            assert arg('--copy-source-if-match') == self.etag(gss.CURRENT)
            assert arg('--if-none-match') == '*' and key not in self.objects
            self.objects[key] = self.objects[gss.CURRENT]
        elif command == 'put-object':
            assert single_attempt, 'a live pointer PUT must not be retried'
            self.before_put()
            if arg('--if-match') != self.etag(key):
                raise SystemExit('conditional PUT failed')
            payload = Path(arg('--body')).read_bytes()
            if self.delay_put:
                self.outstanding = (key, arg('--if-match'), payload)
                raise SystemExit('response lost before conditional write finished')
            self.objects[key] = payload
            self.after_put()
        else:
            raise AssertionError(command)
        blob = self.objects.get(key) or self.metadata[key]
        return subprocess.CompletedProcess([], 0, json.dumps({'ETag': '"' + hashlib.md5(blob).hexdigest() + '"',
                                                              'ContentLength': len(blob)}), '')

    def held(self):
        """Every object the fixture's registry lists is treated as already held,
        so stage's final proof passes without modelling delivery_keep_holds."""
        reg = gss.registry(self.objects[gss.P + '/generations/' + CANDIDATE + '.json'])
        return '\n'.join('%s\t%s\t%d' % (o['key'], o['etag'], o['size_bytes'])
                         for o in list(reg['files'].values()) + list(reg['assets'].values()))

    def finish_outstanding_put(self):
        key, etag, payload = self.outstanding
        self.outstanding = None
        assert self.etag(key) == etag, 'the outstanding request should still match the parent'
        self.objects[key] = payload

    def pg(self, sql, write=False):
        if not write and sql == gss.FREEZE_SQL:
            if self.freeze_row is None:
                raise SystemExit('psql failed: relation "publication_freeze" does not exist')
            return self.freeze_row
        freeze = re.fullmatch(r"BEGIN; UPDATE publication_freeze SET frozen=true, frozen_at=clock_timestamp\(\), "
                              r"current_etag='([a-f0-9]{32})', generation='([a-f0-9]{32})' WHERE singleton AND NOT frozen "
                              r"AND \(SELECT generation FROM gss_public_generation_pin WHERE singleton FOR SHARE\)='([a-f0-9]{32})' "
                              r"RETURNING generation, current_etag; COMMIT;", sql)
        if write and freeze:
            etag, gen, pinned = freeze.groups()
            if self.freeze_row != '1\tt' or pinned != self.pin or gen != self.pin:
                return ''
            self.freeze_row, self.frozen = '1\tf', (gen, etag)
            return '%s\t%s' % (gen, etag)
        if not write and sql.startswith('SELECT object_key FROM delivery_keep_holds'):
            return ''  # nothing held yet: every hold row must be inserted
        if not write and sql.startswith('SELECT object_key,etag,size_bytes FROM delivery_keep_holds'):
            return self.held()
        if not write:
            assert sql == gss.PIN_STATE_SQL, sql
            if self.pin not in self.loads:
                return ''
            return '%s\t%s\t1' % (self.pin, self.loads[self.pin])
        match = re.fullmatch(r"UPDATE gss_public_generation_pin SET generation='([a-f0-9]{32})', pinned_at=clock_timestamp\(\) WHERE singleton AND generation='([a-f0-9]{32})' RETURNING generation", sql)
        assert match, sql
        new, old = match.groups()
        assert new in self.loads, '0290 refuses a pin without a completed ledger load'
        return self.pin_move(old, new)

    def pin_move(self, old, new):
        self.before_pin()
        if self.pin != old:
            return ''
        if self.delay_pin:
            self.outstanding_pin = (old, new)
            raise SystemExit('SQL response lost before conditional update finished')
        self.pin = new
        self.after_pin()
        return new

    def ctl(self, *args):
        """#705's cutover: record the reviewed load and move the pin in one step."""
        command = list(args)
        if command[0] == 'status':
            return subprocess.CompletedProcess([], 0, json.dumps({'authoritative_load': 1}), '')
        if command[0] != 'cutover':
            raise AssertionError(command)
        options = dict(zip(command[1::2], command[2::2]))
        old, new, digest = options['--from'], options['--to'], options['--expected-sha256']
        if hashlib.sha256(Path(options['--days']).read_bytes()).hexdigest() != digest:
            raise AssertionError('the cutover must receive the reviewed bytes')
        self.cutovers.append((old, new, digest))
        if self.pin != old:
            return subprocess.CompletedProcess([], 1, '', 'pin moved during cutover')
        if new not in self.loads or self.loads[new] != digest:
            if new in self.loads:
                return subprocess.CompletedProcess([], 1, '', 'existing ledger differs')
            self.loads[new] = digest
        moved = self.pin_move(old, new)
        if not moved:
            return subprocess.CompletedProcess([], 1, '', 'pin compare-and-set failed')
        load = 1
        receipt = {'from': old, 'generation': new, 'days_sha256': digest,
                   'load_id': load, 'authoritative_load': load}
        return subprocess.CompletedProcess([], 0, json.dumps(receipt), '')


def fail():
    raise SystemExit('forced command failure')


class PointerTests(unittest.TestCase):
    def setUp(self):
        self.store = MockStore()
        directory = tempfile.TemporaryDirectory()
        self.addCleanup(directory.cleanup)
        self.addCleanup(patch.stopall)
        patch.multiple(gss, s3=self.store.s3, pg=self.store.pg, ctl=self.store.ctl,
                       B='fake-bucket', H=directory.name).start()
        self.ledger_path = str(Path(directory.name) / 'best14-days.tsv')
        Path(self.ledger_path).write_bytes(self.store.ledger)
        self.ledger_sha = self.store.ledger_sha
        self.output = io.StringIO()
        for redirect in (contextlib.redirect_stdout, contextlib.redirect_stderr):
            context = redirect(self.output)
            context.__enter__()
            self.addCleanup(context.__exit__, None, None, None)

    def swap(self, attempt, parent, candidate):
        return gss.swap(attempt, parent, candidate, ledger=self.ledger_path, digest=self.ledger_sha)

    def rollback(self, attempt, candidate, parent, ledger=None):
        return gss.rollback(attempt, candidate, parent, ledger=ledger, digest=self.ledger_sha if ledger else None)

    def test_success_and_rollback(self):
        self.assertEqual(self.swap(ATTEMPT, PARENT, CANDIDATE), 0)
        self.assertEqual(self.store.state(), (CANDIDATE, CANDIDATE))
        self.assertEqual(self.rollback(ATTEMPT, CANDIDATE, PARENT), 0)
        self.assertEqual(self.store.state(), (PARENT, PARENT))

    def test_competing_parent(self):
        self.store.objects[gss.CURRENT] = body(OTHER, PARENT)
        self.store.pin = OTHER
        self.assertEqual(self.swap(ATTEMPT, PARENT, CANDIDATE), 3)
        self.assertEqual(self.rollback(ATTEMPT, CANDIDATE, PARENT), 8)
        self.assertEqual(self.store.state(), (OTHER, OTHER))

    def test_competing_object_at_cas(self):
        def competitor():
            self.store.objects[gss.CURRENT] = body(OTHER, PARENT)
        self.store.before_put = competitor
        self.assertEqual(self.swap(ATTEMPT, PARENT, CANDIDATE), 8)
        self.assertEqual(self.store.state(), (OTHER, PARENT))

    def test_competing_pin_at_cas(self):
        self.store.before_pin = lambda: setattr(self.store, 'pin', OTHER)
        self.assertEqual(self.swap(ATTEMPT, PARENT, CANDIDATE), 8)
        self.assertEqual(self.store.state(), (CANDIDATE, OTHER))

    def test_partial_swap(self):
        self.store.before_pin = fail
        self.assertEqual(self.swap(ATTEMPT, PARENT, CANDIDATE), 8)
        self.assertEqual(self.store.state(), (CANDIDATE, PARENT))
        self.assertEqual(gss.transition_state()['pending'], 'pin')

    def test_ambiguous_put(self):
        def once():
            self.store.after_put = lambda: None
            fail()
        self.store.after_put = once
        self.assertEqual(self.swap(ATTEMPT, PARENT, CANDIDATE), 8)
        self.assertEqual(self.store.state(), (CANDIDATE, PARENT))
        self.assertEqual(gss.transition_state()['pending'], 'current')
        self.assertEqual(self.rollback(ATTEMPT, CANDIDATE, PARENT), 8)

    def test_ambiguous_pin(self):
        def once():
            self.store.after_pin = lambda: None
            fail()
        self.store.after_pin = once
        self.assertEqual(self.swap(ATTEMPT, PARENT, CANDIDATE), 8)
        self.assertEqual(self.store.state(), (CANDIDATE, CANDIDATE))
        self.assertEqual(gss.transition_state()['pending'], 'pin')
        with self.assertRaisesRegex(RuntimeError, 'outstanding pin write'):
            gss.verify(CANDIDATE)

    def test_failed_rollback(self):
        self.assertEqual(self.swap(ATTEMPT, PARENT, CANDIDATE), 0)
        self.store.before_put = fail
        self.assertEqual(self.rollback(ATTEMPT, CANDIDATE, PARENT), 8)
        self.assertEqual(self.store.state(), (CANDIDATE, CANDIDATE))
        self.assertIn('UNRESOLVED DIVERGENCE', self.output.getvalue())

    def test_pin_only_partial_rollback(self):
        gss.record_attempt(ATTEMPT, PARENT, CANDIDATE, cancel=False)
        gss.claim_transition(ATTEMPT, PARENT, CANDIDATE)
        self.store.pin_to(CANDIDATE)
        self.assertEqual(self.rollback(ATTEMPT, CANDIDATE, PARENT), 0)
        self.assertEqual(self.store.state(), (PARENT, PARENT))

    def test_ambiguous_rollback_completed(self):
        gss.record_attempt(ATTEMPT, PARENT, CANDIDATE, cancel=False)
        gss.claim_transition(ATTEMPT, PARENT, CANDIDATE)
        self.store.pin_to(CANDIDATE)
        self.store.after_pin = fail
        self.assertEqual(self.rollback(ATTEMPT, CANDIDATE, PARENT), 8)
        self.assertEqual(self.store.state(), (PARENT, PARENT))
        self.assertEqual(self.rollback(ATTEMPT, CANDIDATE, PARENT), 8)

    def test_outstanding_conditional_put_cannot_be_reported_as_rollback(self):
        # The transport accepted the conditional write, lost its response,
        # and hasn't actually applied it when recovery observes both parents.
        self.store.delay_put = True
        self.assertEqual(self.swap(ATTEMPT, PARENT, CANDIDATE), 8)
        self.assertEqual(self.store.state(), (PARENT, PARENT))
        self.assertEqual(gss.transition_state()['pending'], 'current')
        self.assertEqual(self.rollback(ATTEMPT, CANDIDATE, PARENT), 8)
        with self.assertRaisesRegex(RuntimeError, 'outstanding current write'):
            gss.verify(PARENT)
        with patch.object(gss, 'r2env', side_effect=AssertionError('unresolved state must block client initialization')):
            self.assertEqual(gss.main(['verify', PARENT]), 8)
            self.assertEqual(gss.main(['swap', ATTEMPT, PARENT, CANDIDATE, '--ledger', self.ledger_path, '--ledger-sha256', self.ledger_sha]), 8)
        self.assertEqual(gss.swap('e' * 32, PARENT, CANDIDATE, ledger=self.ledger_path, digest=self.ledger_sha), 8)
        self.store.finish_outstanding_put()
        self.assertEqual(self.store.state(), (CANDIDATE, PARENT))
        self.assertEqual(self.rollback(ATTEMPT, CANDIDATE, PARENT), 8)
        self.assertEqual(gss.transition_state()['pending'], 'current')

    def test_outstanding_pin_update_cannot_be_reported_as_rollback(self):
        self.store.delay_pin = True
        self.assertEqual(self.swap(ATTEMPT, PARENT, CANDIDATE), 8)
        self.assertEqual(self.store.state(), (CANDIDATE, PARENT))
        self.assertEqual(self.rollback(ATTEMPT, CANDIDATE, PARENT), 8)
        old, new = self.store.outstanding_pin
        self.assertEqual(self.store.pin, old)
        self.store.pin = new
        self.assertEqual(self.store.state(), (CANDIDATE, CANDIDATE))
        with self.assertRaisesRegex(RuntimeError, 'outstanding pin write'):
            gss.verify(CANDIDATE)
        self.assertEqual(self.rollback(ATTEMPT, CANDIDATE, PARENT), 8)

    def test_outstanding_rollback_put_is_not_verified_even_after_it_arrives(self):
        self.assertEqual(self.swap(ATTEMPT, PARENT, CANDIDATE), 0)
        self.store.delay_put = True
        self.assertEqual(self.rollback(ATTEMPT, CANDIDATE, PARENT), 8)
        self.assertEqual(self.store.state(), (CANDIDATE, CANDIDATE))
        self.store.finish_outstanding_put()
        self.assertEqual(self.store.state(), (PARENT, CANDIDATE))
        self.assertEqual(self.rollback(ATTEMPT, CANDIDATE, PARENT), 8)
        self.assertEqual(gss.transition_state()['pending'], 'current')

    def test_pointer_put_cli_disables_retry(self):
        with patch.object(gss, 'E', {'FAKE': 'mock'}), patch.object(gss, 'EP', 'mock://endpoint'), \
             patch.object(gss.subprocess, 'run', return_value=subprocess.CompletedProcess([], 0, '{}', '')) as run:
            # Use the real CLI wrapper, not the fixture's fake s3 method.
            REAL_S3('put-object', single_attempt=True)
            self.assertEqual(run.call_args.kwargs['env']['AWS_MAX_ATTEMPTS'], '1')
            self.assertNotIn('AWS_MAX_ATTEMPTS', gss.E)

    def test_invalid_transition_state_is_unresolved(self):
        (Path(gss.H) / 'generation-transition.json').write_text('{}')
        with patch.object(gss, 'r2env', return_value={'R2_BUCKET': 'fake', 'R2_ACCOUNT_ID': 'fake'}):
            self.assertEqual(gss.main(['verify', PARENT]), 8)
            self.assertEqual(gss.main(['swap', ATTEMPT, PARENT, CANDIDATE, '--ledger', self.ledger_path, '--ledger-sha256', self.ledger_sha]), 8)
        self.assertEqual(self.store.state(), (PARENT, PARENT))

    def test_filesystem_error_cannot_hide_pending_write(self):
        self.store.delay_put = True
        self.assertEqual(self.swap(ATTEMPT, PARENT, CANDIDATE), 8)
        self.assertEqual(self.store.state(), (PARENT, PARENT))
        original_stat, original_read = Path.stat, Path.read_text

        def bad_stat(path, *args, **kwargs):
            if path.name == 'generation-transition.json':
                raise OSError(errno.EIO, 'fixture stat failure')
            return original_stat(path, *args, **kwargs)

        def bad_read(path, *args, **kwargs):
            if path.name == 'generation-transition.json':
                raise OSError(errno.EIO, 'fixture read failure')
            return original_read(path, *args, **kwargs)

        with patch.object(gss, 'r2env', side_effect=AssertionError('unresolved must not initialize storage')):
            with patch.object(Path, 'stat', bad_stat):
                self.assertEqual(gss.main(['verify', PARENT]), 8)
            with patch.object(Path, 'read_text', bad_read):
                self.assertEqual(gss.main(['verify', PARENT]), 8)
                self.assertEqual(gss.main(['swap', ATTEMPT, PARENT, CANDIDATE, '--ledger', self.ledger_path, '--ledger-sha256', self.ledger_sha]), 8)
        self.store.finish_outstanding_put()
        self.assertEqual(self.store.state(), (CANDIDATE, PARENT))
        self.assertEqual(gss.transition_state()['pending'], 'current')

    def test_unreadable_attempt_record_cannot_be_replaced(self):
        self.assertEqual(self.rollback(ATTEMPT, CANDIDATE, PARENT), 0)
        original_read = Path.read_text

        def bad_read(path, *args, **kwargs):
            if path.name == ATTEMPT + '.json':
                raise OSError(errno.EIO, 'fixture attempt read failure')
            return original_read(path, *args, **kwargs)

        with patch.object(Path, 'read_text', bad_read):
            self.assertEqual(self.swap(ATTEMPT, PARENT, CANDIDATE), 8)
            self.assertEqual(self.rollback(ATTEMPT, CANDIDATE, PARENT), 8)
        self.assertEqual(self.store.state(), (PARENT, PARENT))
        self.assertTrue(json.loads((Path(gss.H) / 'generation-attempts' / (ATTEMPT + '.json')).read_text())['cancelled'])

    def test_rollback_cancels_delayed_swap_even_if_client_init_fails(self):
        with patch.object(gss, 'r2env', side_effect=OSError('fixture credential unavailable')):
            self.assertEqual(gss.main(['rollback', ATTEMPT, CANDIDATE, PARENT]), 8)
        self.assertTrue(json.loads((Path(gss.H) / 'generation-attempts' / (ATTEMPT + '.json')).read_text())['cancelled'])
        with patch.object(gss, 'r2env', return_value={'R2_BUCKET': 'fake', 'R2_ACCOUNT_ID': 'fake'}):
            self.assertEqual(gss.main(['swap', ATTEMPT, PARENT, CANDIDATE, '--ledger', self.ledger_path, '--ledger-sha256', self.ledger_sha]), 3)
        self.assertEqual(self.store.state(), (PARENT, PARENT))

    def test_unavailable_lock_cannot_report_clean_verification(self):
        with patch.object(gss.fcntl, 'flock', side_effect=OSError(errno.EIO, 'fixture lock failure')), \
             patch.object(gss, 'r2env', side_effect=AssertionError('unavailable lock must block initialization')):
            self.assertEqual(gss.main(['verify', PARENT]), 8)
            self.assertEqual(gss.main(['swap', ATTEMPT, PARENT, CANDIDATE, '--ledger', self.ledger_path, '--ledger-sha256', self.ledger_sha]), 8)
            self.assertEqual(gss.main(['rollback', ATTEMPT, CANDIDATE, PARENT]), 8)
        self.assertEqual(self.store.state(), (PARENT, PARENT))

    def test_current_body_must_match_staged(self):
        self.store.objects[gss.CURRENT] = body(PARENT, OTHER)
        self.assertEqual(self.swap(ATTEMPT, PARENT, CANDIDATE), 3)
        self.assertEqual(self.store.objects[gss.CURRENT], body(PARENT, OTHER))

    def test_cancellation_failure_is_not_reported_as_rollback(self):
        with patch.object(gss, 'record_attempt', side_effect=OSError('cannot sync attempt')):
            self.assertEqual(self.rollback(ATTEMPT, CANDIDATE, PARENT), 8)
        self.assertEqual(self.store.state(), (PARENT, PARENT))
        self.assertIn('attempt cancellation not durable', self.output.getvalue())

    def test_attempt_id_cannot_be_reused_or_rebound(self):
        self.assertEqual(self.swap(ATTEMPT, PARENT, CANDIDATE), 0)
        self.assertEqual(self.swap(ATTEMPT, PARENT, OTHER), 8)
        self.assertEqual(self.rollback(ATTEMPT, OTHER, PARENT), 8)
        self.assertEqual(self.swap(ATTEMPT, PARENT, CANDIDATE), 8)
        self.assertEqual(self.store.state(), (CANDIDATE, CANDIDATE))
        self.assertEqual(self.rollback(ATTEMPT, CANDIDATE, PARENT), 0)
        self.assertEqual(self.swap(ATTEMPT, PARENT, CANDIDATE), 3)
        self.assertEqual(self.store.state(), (PARENT, PARENT))

    def test_unowned_attempt_cannot_repair_partial_state(self):
        self.store.pin_to(CANDIDATE)
        self.assertEqual(self.rollback(ATTEMPT, CANDIDATE, PARENT), 8)
        self.assertEqual(self.store.state(), (PARENT, CANDIDATE))

    def test_stale_rollback_cannot_undo_verified_successor(self):
        successor = 'e' * 32
        with patch.object(gss, 'r2env', return_value={'R2_BUCKET': 'fake', 'R2_ACCOUNT_ID': 'fake'}):
            self.assertEqual(gss.main(['swap', ATTEMPT, PARENT, CANDIDATE, '--ledger', self.ledger_path, '--ledger-sha256', self.ledger_sha]), 0)
            self.assertEqual(gss.main(['rollback', ATTEMPT, CANDIDATE, PARENT]), 0)
            self.assertEqual(gss.main(['swap', successor, PARENT, CANDIDATE, '--ledger', self.ledger_path, '--ledger-sha256', self.ledger_sha]), 0)
            self.assertEqual(gss.main(['verify', CANDIDATE]), 0)
            # A delayed duplicate rollback belonging to the first attempt
            # must not reverse the second attempt's verified publication.
            self.assertEqual(gss.main(['rollback', ATTEMPT, CANDIDATE, PARENT]), 8)
            self.assertEqual(self.store.state(), (CANDIDATE, CANDIDATE))
            self.assertEqual(gss.main(['verify', CANDIDATE]), 0)
            self.assertEqual(gss.main(['rollback', successor, CANDIDATE, PARENT]), 0)
            self.assertEqual(self.store.state(), (PARENT, PARENT))

    def test_transition_owner_write_failure_does_not_move_pointers(self):
        with patch.object(gss, 'claim_transition', side_effect=OSError('cannot sync owner')):
            self.assertEqual(self.swap(ATTEMPT, PARENT, CANDIDATE), 4)
        self.assertEqual(self.store.state(), (PARENT, PARENT))


class CycleTests(unittest.TestCase):
    def setUp(self):
        temp = tempfile.TemporaryDirectory()
        self.addCleanup(temp.cleanup)
        self.home = Path(temp.name)
        self.records = self.home / 'Build/stoarama/records/finish-plan-20261117/gss-delivery'
        self.records.mkdir(parents=True)
        (self.records / 'cadence').mkdir()
        self.out = self.home / 'build'
        (self.out / 'generation').mkdir(parents=True)
        (self.out / 'ledger').mkdir()
        (self.out / 'generation/summary.json').write_text(json.dumps({
            'generation': CANDIDATE, 'parent_generation': PARENT,
            'availability': {'available': 1}, 'regressed_stream_days': 0}))
        (self.out / 'ledger/best14-ledger-summary.txt').write_text('new summary')
        (self.out / 'ledger/best14-ledger.tsv').write_text('new ledger')
        (self.records / 'best14-ledger.tsv').write_text('old ledger')
        (self.records / 'best14-days.tsv').write_bytes(reviewed_ledger())
        self.days_sha = hashlib.sha256(reviewed_ledger()).hexdigest()
        (self.out / 'generation/best14-days.tsv').write_bytes(reviewed_ledger())
        (self.home / '.credentials').mkdir()
        (self.home / '.credentials/stoarama-r2-readonly.env').write_text(
            'R2_ACCESS_KEY_ID=fake\nR2_SECRET_ACCESS_KEY=fake\nR2_ACCOUNT_ID=fake\n')
        self.bin = self.home / 'bin'
        self.bin.mkdir()
        self.calls = self.home / 'calls'
        self.state = self.home / 'state'
        self.state.write_text(PARENT)
        (self.home / 'stoarama-gss-freeze').mkdir()
        # Every network command is replaced, and mock Python delegates only
        # the pure inline JSON parsing to the real interpreter.
        self.fake('ssh', '''
command=$*
case "$command" in
  *"gss_gen.py verify "*)
    [ "$SCENARIO" != pending_at_start ] || exit 8
    [ "$SCENARIO" != preflight_disconnected ] || exit 255
    if [ "$(grep -c 'gss_gen.py verify ' "$CALLS")" = 3 ]; then
      case "$SCENARIO" in
        final_verify_failed) exit 1 ;;
        backup_unavailable)
          # Preserve the original backup, but make its expected directory
          # inaccessible to file lookup even if the test runs as root.
          for ledger in "$HOME"/Build/stoarama/records/finish-plan-20261117/gss-delivery/.gss-ledger.*; do
            mv "$ledger/old" "$ledger/old-preserved"
            : > "$ledger/old"
          done
          exit 1 ;;
      esac
    fi
    test "$(cat "$STATE")" = "${command##* }" ;;
  *"gss_gen.py stage "*)
    case "$SCENARIO" in
      stage_unresolved|stage_failed|stage_shell_success)
        # Run the actual remote shell status handling, substituting only
        # its external Python command with a disposable fixture executable.
        printf '%s\n' "$4" | sed 's#/usr/bin/python3#remote-stage-python3#g' | "$REMOTE_SHELL" ;;
      stage_disconnected) exit 255 ;;
      *) echo staged ;;
    esac ;;
  *"gss_gen.py swap "*)
    [ "$SCENARIO" != refused ] || exit 3
    [ "$SCENARIO" != delayed ] || exit 255
    # The generating target is the second positional; flags follow it.
    set -- ${command#*gss_gen.py swap }
    printf '%s' "$3" > "$STATE"
    [ "$SCENARIO" != disconnected ] || exit 255 ;;
  *"gss_gen.py rollback "*)
    [ "$SCENARIO" != rollback_failed ] || exit 1
    # rollback ATTEMPT CANDIDATE PARENT: the pointer target is the third.
    set -- ${command#*gss_gen.py rollback }
    printf '%s' "$3" > "$STATE" ;;
  *) exit 99 ;;
esac
''')
        self.fake('curl', '''printf '%s' '{"streams":[{"availability":"available"}]}'\n''')
        self.fake('remote-stage-python3', '''
if [ "$SCENARIO" = stage_unresolved ]; then
  echo 'UNRESOLVED DIVERGENCE: publication lock unavailable'
  exit 8
fi
if [ "$SCENARIO" = stage_shell_success ]; then
  echo 'fixture stage succeeded'
  exit 0
fi
echo 'fixture stage failed before swap'
exit 2
''')
        self.fake('rsync', 'exit 0\n')
        self.fake('sleep', 'exit 0\n')
        self.fake('python3', f'''
case "$*" in
  *"gss_preview_check.py"*)
    case "$SCENARIO" in preview_failed|rollback_failed) echo 'failures 1'; exit 1;; esac
    echo 'failures 0' ;;
  *"viewer_smoke.py"*|*"download_smoke.py"*|*"best14_ledger.py"*) exit 0 ;;
  *) exec "{sys.executable}" "$@" ;;
esac
''')

    def fake(self, name, script):
        p = self.bin / name
        p.write_text('#!/bin/sh\nprintf "%s %s\\n" "${0##*/}" "$*" >> "$CALLS"\n' + script)
        p.chmod(0o755)

    def run_cycle(self, scenario, remote_shell='sh'):
        env = dict(HOME=str(self.home), PATH=str(self.bin) + ':/usr/bin:/bin',
                   STATE=str(self.state), CALLS=str(self.calls), SCENARIO=scenario,
                   REMOTE_SHELL=remote_shell, GSS_LEDGER_SHA256=getattr(self, 'days_sha', ''))
        return subprocess.run(['sh', str(HERE / 'republish-cycle.sh'), str(self.home), str(self.out)],
                              env=env, capture_output=True, text=True)

    def test_preview_failure_missing_later_logs(self):
        p = self.run_cycle('preview_failed')
        self.assertEqual(p.returncode, 4, p.stderr)
        self.assertFalse(Path(str(self.out) + '.viewer-live.log').exists())
        self.assertIn('ROLLBACK VERIFIED', p.stderr)
        self.assertEqual(self.state.read_text(), PARENT)
        self.assertEqual((self.records / 'best14-ledger.tsv').read_text(), 'old ledger')

    def test_failed_swap_command_not_hidden_by_tail(self):
        p = self.run_cycle('disconnected')
        self.assertEqual(p.returncode, 4, p.stderr)
        self.assertNotIn('gss_preview_check.py', self.calls.read_text())
        self.assertEqual(self.state.read_text(), PARENT)

    def test_delayed_swap_after_recovery_keeps_parent_and_ledger(self):
        # The fake transport loses the swap request before its remote worker
        # acquires generation.lock. Capture the actual shell's commands, then
        # execute their ordering against the real pointer and attempt code with
        # in-memory storage and a file-backed lock/cancellation ledger.
        p = self.run_cycle('delayed')
        self.assertEqual(p.returncode, 4, p.stderr)
        self.assertIn('ROLLBACK VERIFIED', p.stderr)
        commands = self.calls.read_text().splitlines()
        swap = next(x.split('gss_gen.py ')[1].split() for x in commands if 'gss_gen.py swap ' in x)
        rollback = next(x.split('gss_gen.py ')[1].split() for x in commands if 'gss_gen.py rollback ' in x)
        self.assertEqual(swap[1], rollback[1])
        self.assertEqual(swap[2:4], [PARENT, CANDIDATE])
        self.assertEqual(swap[4:6], ['--ledger', 'gen-ledger-%s/best14-days.tsv' % CANDIDATE[:8]])
        self.assertEqual(swap[6], '--ledger-sha256')
        self.assertRegex(swap[7], '^[0-9a-f]{64}$')
        # A rollback needs no ledger: 0290 proves the parent is backed.
        self.assertEqual(rollback[2:], [CANDIDATE, PARENT])
        self.assertEqual(json.loads((self.records / 'cadence/attempts' / (swap[1] + '.json')).read_text()),
                         {'parent': PARENT, 'candidate': CANDIDATE})
        store = MockStore()
        ledger_path = str(Path(str(self.out)) / 'generation' / gss.LEDGER)
        Path(ledger_path).write_bytes(store.ledger)
        swap = swap[:4] + ['--ledger', ledger_path, '--ledger-sha256', store.ledger_sha]
        ready, release = threading.Event(), threading.Event()

        def delayed():
            ready.set()
            if not release.wait(5):
                raise RuntimeError('test did not release delayed swap')
            return gss.main(swap)

        with patch.multiple(gss, s3=store.s3, pg=store.pg, ctl=store.ctl, H=str(self.home),
                            r2env=lambda: {'R2_BUCKET': 'fake', 'R2_ACCOUNT_ID': 'fake'}):
            with ThreadPoolExecutor(max_workers=1) as executor:
                pending = executor.submit(delayed)
                try:
                    self.assertTrue(ready.wait(5))
                    self.assertEqual(gss.main(rollback), 0)
                    self.assertEqual(store.state(), (PARENT, PARENT))
                finally:
                    release.set()
                self.assertEqual(pending.result(timeout=5), 3)
        self.assertEqual(store.state(), (PARENT, PARENT))
        self.assertEqual((self.records / 'best14-ledger.tsv').read_text(), 'old ledger')
        self.assertEqual(json.loads((self.home / 'generation-attempts' / (swap[1] + '.json')).read_text()),
                         {'parent': PARENT, 'candidate': CANDIDATE, 'cancelled': True})

    def test_failed_rollback_is_unresolved(self):
        p = self.run_cycle('rollback_failed')
        self.assertEqual(p.returncode, 8, p.stderr)
        self.assertIn('UNRESOLVED DIVERGENCE', p.stderr)
        self.assertEqual(self.state.read_text(), CANDIDATE)
        self.assertEqual((self.records / 'best14-ledger.tsv').read_text(), 'old ledger')
        self.assertTrue((self.home / '.stoarama-gss-cycle.lock').is_dir())
        p = self.run_cycle('success')
        self.assertEqual(p.returncode, 8, p.stderr)

    def test_competing_swap_refusal_does_not_rollback(self):
        p = self.run_cycle('refused')
        self.assertEqual(p.returncode, 3, p.stderr)
        self.assertNotIn('gss_gen.py rollback', self.calls.read_text())

    def test_pending_remote_preflight_keeps_unresolved_exit_status(self):
        for scenario in ('pending_at_start', 'preflight_disconnected'):
            with self.subTest(scenario=scenario):
                p = self.run_cycle(scenario)
                self.assertEqual(p.returncode, 8, p.stderr)
                self.assertIn('UNRESOLVED DIVERGENCE', p.stderr)
                self.assertNotIn('gss_gen.py swap', self.calls.read_text())
                self.assertEqual((self.records / 'best14-ledger.tsv').read_text(), 'old ledger')
                self.assertTrue((self.home / '.stoarama-gss-cycle.lock').is_dir())
                (self.home / '.stoarama-gss-cycle.lock').rmdir()

    def test_stage_status_survives_both_shell_layers(self):
        for scenario, expected in (('stage_unresolved', 8), ('stage_disconnected', 8), ('stage_failed', 5)):
            with self.subTest(scenario=scenario):
                p = self.run_cycle(scenario)
                self.assertEqual(p.returncode, expected, p.stderr)
                if expected == 8:
                    self.assertIn('UNRESOLVED DIVERGENCE', p.stderr)
                self.assertNotIn('gss_gen.py swap', self.calls.read_text())
                self.assertEqual(self.state.read_text(), PARENT)
                self.assertEqual((self.records / 'best14-ledger.tsv').read_text(), 'old ledger')
                if expected == 8:
                    self.assertTrue((self.home / '.stoarama-gss-cycle.lock').is_dir())
                    (self.home / '.stoarama-gss-cycle.lock').rmdir()

    @unittest.skipUnless(shutil.which('zsh'), 'Jelly login-shell regression requires zsh')
    def test_stage_status_in_jelly_login_shell(self):
        # zsh makes `status` a read-only special variable. Run the exact
        # remote command in that shell, including the successful stage path.
        for scenario, expected in (('stage_unresolved', 8), ('stage_failed', 5), ('stage_shell_success', 0)):
            with self.subTest(scenario=scenario):
                p = self.run_cycle(scenario, remote_shell=shutil.which('zsh'))
                self.assertEqual(p.returncode, expected, p.stderr)
                if expected == 8:
                    self.assertTrue((self.home / '.stoarama-gss-cycle.lock').is_dir())
                    (self.home / '.stoarama-gss-cycle.lock').rmdir()
                self.assertEqual(self.state.read_text(), CANDIDATE if expected == 0 else PARENT)

    def test_success_publishes_ledger(self):
        p = self.run_cycle('success')
        self.assertEqual(p.returncode, 0, p.stderr)
        self.assertEqual(self.state.read_text(), CANDIDATE)
        self.assertEqual((self.records / 'best14-ledger.tsv').read_text(), 'new ledger')
        self.assertIn('PUBLISHED', p.stdout)

    def test_final_verification_failure_restores_ledger(self):
        p = self.run_cycle('final_verify_failed')
        self.assertEqual(p.returncode, 4, p.stderr)
        self.assertEqual(self.state.read_text(), PARENT)
        self.assertEqual((self.records / 'best14-ledger.tsv').read_text(), 'old ledger')
        self.assertFalse((self.records / 'best14-ledger-STATUS.txt').exists())
        self.assertFalse((self.records / 'best14-ledger-summary.txt').exists())

    def test_unavailable_backup_retains_ledger_and_requires_reconciliation(self):
        p = self.run_cycle('backup_unavailable')
        self.assertEqual(p.returncode, 8, p.stderr)
        self.assertIn('backup retained', p.stderr)
        self.assertEqual(self.state.read_text(), PARENT)
        self.assertEqual((self.records / 'best14-ledger.tsv').read_text(), 'new ledger')
        backups = list(self.records.glob('.gss-ledger.*'))
        self.assertEqual(len(backups), 1)
        self.assertEqual((backups[0] / 'old-preserved/best14-ledger.tsv').read_text(), 'old ledger')
        self.assertTrue((backups[0] / 'manifest.json').is_file())
        self.assertTrue((self.home / '.stoarama-gss-cycle.lock').is_dir())
        # A new cycle must not proceed while the ledger is unreconciled.
        p = self.run_cycle('success')
        self.assertEqual(p.returncode, 8, p.stderr)

    def test_lock_refuses_second_cycle(self):
        (self.home / '.stoarama-gss-cycle.lock').mkdir()
        p = self.run_cycle('success')
        self.assertEqual(p.returncode, 8, p.stderr)
        self.assertFalse(self.calls.exists())


class LedgerBindingTests(unittest.TestCase):
    """The reviewed bytes and the build's own windows must agree, before a write."""

    def setUp(self):
        self.store = MockStore()
        directory = tempfile.TemporaryDirectory()
        self.addCleanup(directory.cleanup)
        self.addCleanup(patch.stopall)
        patch.multiple(gss, s3=self.store.s3, pg=self.store.pg, ctl=self.store.ctl,
                       B='fake-bucket', H=directory.name).start()
        self.days = str(Path(directory.name) / gss.LEDGER)
        Path(self.days).write_bytes(self.store.ledger)
        self.sha = self.store.ledger_sha
        self.output = io.StringIO()
        for redirect in (contextlib.redirect_stdout, contextlib.redirect_stderr):
            context = redirect(self.output)
            context.__enter__()
            self.addCleanup(context.__exit__, None, None, None)

    def swap(self, days=None, sha=None):
        return gss.swap(ATTEMPT, PARENT, CANDIDATE, ledger=days or self.days, digest=sha or self.sha)

    def test_missing_ledger_refuses_before_any_write(self):
        self.assertEqual(self.swap(days=self.days + '.absent'), 3)
        self.assertEqual(self.store.state(), (PARENT, PARENT))
        self.assertEqual(self.store.cutovers, [])
        self.assertIn('unreadable', self.output.getvalue())

    def test_substituted_bytes_refuse(self):
        Path(self.days).write_bytes(self.store.ledger.replace(b'\n', b'\r\n'))
        self.assertEqual(self.swap(), 3)
        self.assertEqual(self.store.state(), (PARENT, PARENT))
        self.assertEqual(self.store.cutovers, [])
        self.assertIn('differ from the reviewed digest', self.output.getvalue())

    def test_malformed_digest_refuses(self):
        for attempt, sha in (('1' * 32, 'A' * 64), ('2' * 32, 'e' * 63), ('3' * 32, '')):
            self.assertEqual(gss.swap(attempt, PARENT, CANDIDATE, ledger=self.days, digest=sha), 3)
        self.assertEqual(self.store.state(), (PARENT, PARENT))
        self.assertEqual(self.store.cutovers, [])
        self.assertEqual(self.store.state(), (PARENT, PARENT))
        self.assertEqual(self.store.cutovers, [])

    def test_same_recordings_wrong_days_refuse(self):
        # The live disagreement: Jelly's freeze copy keeps these recordings but
        # six of their days in three streams are different dates.
        shifted = reviewed_ledger(windows={1: WINDOWS[1], 2: ('2026-08-02', '2026-08-15')})
        path = Path(self.days)
        path.write_bytes(shifted)
        self.assertEqual(self.swap(sha=hashlib.sha256(shifted).hexdigest()), 3)
        self.assertEqual(self.store.state(), (PARENT, PARENT))
        self.assertEqual(self.store.cutovers, [])
        self.assertIn('not the Best-14 window this generation serves', self.output.getvalue())

    def test_extra_recording_refuses(self):
        extra = reviewed_ledger(recordings=RECORDINGS + (3,), windows={**WINDOWS, 3: WINDOWS[1]})
        Path(self.days).write_bytes(extra)
        self.assertEqual(self.swap(sha=hashlib.sha256(extra).hexdigest()), 3)
        self.assertEqual(self.store.state(), (PARENT, PARENT))

    def test_short_recording_refuses(self):
        short = b'\n'.join(reviewed_ledger().split(b'\n')[:-2]) + b'\n'
        Path(self.days).write_bytes(short)
        self.assertEqual(self.swap(sha=hashlib.sha256(short).hexdigest()), 3)
        self.assertEqual(self.store.state(), (PARENT, PARENT))

    def test_a_writer_without_the_cutover_refuses_before_any_write(self):
        with patch.object(gss, 'ctl', lambda *a: subprocess.CompletedProcess([], 1, '', 'unknown command nas-best14-days')):
            self.assertEqual(self.swap(), 3)
        self.assertEqual(self.store.state(), (PARENT, PARENT))
        self.assertEqual(self.store.cutovers, [])
        self.assertIn('could not read Best-14 ledger status', self.output.getvalue())

    def test_swap_records_the_reviewed_ledger_with_the_pin(self):
        self.assertEqual(self.swap(), 0)
        self.assertEqual(self.store.state(), (CANDIDATE, CANDIDATE))
        self.assertEqual(self.store.cutovers, [(PARENT, CANDIDATE, self.sha)])
        self.assertEqual(self.store.loads[CANDIDATE], self.sha)

    def test_cutover_receipt_must_name_this_movement(self):
        original = self.store.ctl

        def lying(*args):
            if list(args)[0] == 'status':
                return original(*args)
            done = original(*args)
            receipt = json.loads(done.stdout)
            receipt['generation'] = OTHER
            return subprocess.CompletedProcess(done.args, 0, json.dumps(receipt), '')
        with patch.object(gss, 'ctl', lying):
            self.assertEqual(self.swap(), 8)
        self.assertEqual(gss.transition_state()['pending'], 'pin')

    def test_cutover_failure_leaves_the_pin_marker_set(self):
        original = self.store.ctl
        with patch.object(gss, 'ctl', lambda *a: original(*a) if list(a)[0] == 'status'
                          else subprocess.CompletedProcess([], 1, '', 'refused')):
            self.assertEqual(self.swap(), 8)
        self.assertEqual(self.store.state(), (CANDIDATE, PARENT))
        self.assertEqual(gss.transition_state()['pending'], 'pin')
        self.assertEqual(gss.rollback(ATTEMPT, CANDIDATE, PARENT), 8)

    def test_rollback_needs_no_ledger_when_the_parent_is_backed(self):
        self.assertEqual(self.swap(), 0)
        self.assertEqual(gss.rollback(ATTEMPT, CANDIDATE, PARENT), 0)
        self.assertEqual(self.store.state(), (PARENT, PARENT))

    def test_rollback_can_back_the_parent_from_reviewed_bytes(self):
        # The first activation: the parent has no load of its own, so the
        # reverse leg records the reviewed parent ledger with the pin move.
        self.assertEqual(self.swap(), 0)
        self.store.loads.pop(PARENT)
        self.assertEqual(gss.rollback(ATTEMPT, CANDIDATE, PARENT, ledger=self.days, digest=self.sha), 0)
        self.assertEqual(self.store.state(), (PARENT, PARENT))
        self.assertEqual(self.store.loads[PARENT], self.sha)


class StageTests(unittest.TestCase):
    def setUp(self):
        temp = tempfile.TemporaryDirectory()
        self.addCleanup(temp.cleanup)
        self.addCleanup(patch.stopall)
        self.store = MockStore()
        self.home = Path(temp.name)
        (self.home / 'gen').mkdir()
        reg, assets = registry(CANDIDATE, PARENT)
        (self.home / 'gen/registry.json.gz').write_bytes(reg)
        (self.home / 'gen/uploads.tsv').write_text('key\tlocal_path\tsha256\tsize_bytes\tcontent_type\tetag\n')
        (self.home / 'gen/holds.tsv').write_text('bucket\tobject_key\tetag\tsize_bytes\trecording_id\tkind\tsha256\trelative_path\n')
        for key, blob in assets.items():
            path = self.home / 'gen/objects' / key
            path.parent.mkdir(parents=True, exist_ok=True)
            path.write_bytes(blob)
        self.writes = []

        def s3(command, *args, **kwargs):
            if command in ('put-object', 'copy-object'):
                self.writes.append(command)
            return self.store.s3(command, *args, **kwargs)
        patch.multiple(gss, s3=s3, pg=self.store.pg, B='fake-bucket', H=str(self.home)).start()

    def stage(self, sha):
        with patch.object(gss, 'initialize_clients'):
            self.assertEqual(gss.main(['stage', 'gen', '--ledger-sha256', sha]), 0)

    def test_missing_ledger_writes_nothing(self):
        with self.assertRaisesRegex(RuntimeError, 'unreadable'):
            self.stage(self.store.ledger_sha)
        self.assertEqual(self.writes, [])

    def test_wrong_digest_writes_nothing(self):
        (self.home / 'gen' / gss.LEDGER).write_bytes(self.store.ledger)
        with self.assertRaisesRegex(RuntimeError, 'differ from the reviewed digest'):
            self.stage('e' * 64)
        self.assertEqual(self.writes, [])

    def test_freeze_copy_writes_nothing(self):
        freeze = reviewed_ledger(windows={1: WINDOWS[1], 2: ('2026-08-02', '2026-08-15')})
        (self.home / 'gen' / gss.LEDGER).write_bytes(freeze)
        with self.assertRaisesRegex(RuntimeError, 'not the Best-14 window'):
            self.stage(hashlib.sha256(freeze).hexdigest())
        self.assertEqual(self.writes, [])

    def test_reviewed_build_stages(self):
        (self.home / 'gen' / gss.LEDGER).write_bytes(self.store.ledger)
        self.stage(self.store.ledger_sha)
        self.assertEqual(self.writes, [])



class FreezeTests(unittest.TestCase):
    """0337's publication freeze from the publisher's side: stage, swap and rollback refuse unless the one freeze row
    reads frozen=false (missing, duplicated or unreadable is frozen), and `freeze` sets it only after its proofs."""

    SUNNY, JELLY = 'gui/501/com.example.gss-republish', 'gui/502/com.example.served-autoqueue'

    def setUp(self):
        self.store = MockStore()
        directory = tempfile.TemporaryDirectory()
        self.addCleanup(directory.cleanup)
        self.addCleanup(patch.stopall)
        self.home = Path(directory.name)
        self.writes = []

        def s3(command, *args, **kwargs):
            if command in ('put-object', 'copy-object'):
                self.writes.append(command)
            return self.store.s3(command, *args, **kwargs)
        patch.multiple(gss, s3=s3, pg=self.store.pg, ctl=self.store.ctl, B='fake-bucket', H=directory.name,
                       initialize_clients=lambda: None).start()
        self.ledger_path = str(self.home / 'best14-days.tsv')
        Path(self.ledger_path).write_bytes(self.store.ledger)
        self.loaded, self.disabled, self.pids = set(), {self.SUNNY, self.JELLY}, {}
        self.commands = []
        patch.object(gss.subprocess, 'run', self.fake_run).start()
        self.output = io.StringIO()
        for redirect in (contextlib.redirect_stdout, contextlib.redirect_stderr):
            context = redirect(self.output)
            context.__enter__()
            self.addCleanup(context.__exit__, None, None, None)

    def fake_run(self, argv, **kwargs):
        """launchctl (locally or over ssh) and pgrep, as the feeders and processes the test sets."""
        self.commands.append(argv)
        if argv[0] == 'ssh':
            argv = argv[4:]
        if argv[0] == 'pgrep':
            pids = self.pids.get(argv[-1], [])
            return subprocess.CompletedProcess(argv, 0 if pids else 1, ''.join('%d\n' % p for p in pids), '')
        assert argv[0] == 'launchctl', argv
        if argv[1] == 'print':
            return subprocess.CompletedProcess(argv, 0 if argv[2] in self.loaded else 113, '', '')
        domain = argv[2]
        lines = ''.join('\t"%s" => disabled\n' % s.rsplit('/', 1)[1] for s in self.disabled if s.startswith(domain + '/'))
        return subprocess.CompletedProcess(argv, 0, 'disabled services = {\n%s}\n' % lines, '')

    def stage_ok(self):
        Path(gss.last_stage_path()).write_text(json.dumps({'directory': 'gen', 'generation': CANDIDATE, 'outcome': 'ok'}))

    def freeze(self, *extra):
        return gss.main(['freeze', '--sunny-host', 'sunny', '--sunny-feeder', self.SUNNY, '--jelly-feeder', self.JELLY, *extra])

    def publish(self):
        return (gss.main(['swap', ATTEMPT, PARENT, CANDIDATE, '--ledger', self.ledger_path, '--ledger-sha256', self.store.ledger_sha]),
                gss.main(['rollback', ATTEMPT, CANDIDATE, PARENT]),
                gss.main(['stage', 'gen', '--ledger-sha256', self.store.ledger_sha]))

    def test_frozen_missing_duplicated_or_unreadable_refuses_every_publish(self):
        for row in ('1\tf', '0\t', '2\tt', '1\t', None):
            self.store.freeze_row = row
            self.assertEqual(self.publish(), (gss.FROZEN,) * 3, row)
            self.assertEqual(self.store.state(), (PARENT, PARENT))
            self.assertEqual(self.writes, [])
            self.assertFalse((self.home / 'generation-attempts').exists())

    def test_unfrozen_row_admits_a_swap(self):
        self.assertEqual(gss.main(['swap', ATTEMPT, PARENT, CANDIDATE, '--ledger', self.ledger_path,
                                   '--ledger-sha256', self.store.ledger_sha]), 0)
        self.assertEqual(self.store.state(), (CANDIDATE, CANDIDATE))

    def test_freeze_sets_the_row_after_its_proofs(self):
        self.stage_ok()
        self.assertEqual(self.freeze(), 0)
        etag = hashlib.md5(self.store.objects[gss.CURRENT]).hexdigest()
        self.assertEqual(self.store.frozen, (PARENT, etag))
        proof = json.loads((self.home / 'publication-freeze.json').read_text())
        self.assertEqual((proof['generation'], proof['current_etag'], proof['last_stage']['proof']), (PARENT, etag, 'recorded'))
        self.assertEqual([f['service'] for f in proof['feeders']], [self.SUNNY, self.JELLY])
        self.assertEqual(proof['writers']['gss_gen.py_sha256'], hashlib.sha256((HERE / 'gss_gen.py').read_bytes()).hexdigest())
        self.assertIn(['ssh', '-o', 'BatchMode=yes', 'sunny', 'launchctl', 'print', self.SUNNY], self.commands)
        self.assertEqual(self.publish(), (gss.FROZEN,) * 3)
        self.assertRaisesRegex(RuntimeError, 'was not set', self.freeze)

    def test_freeze_refuses_without_each_proof(self):
        def refused(pattern, *extra):
            with self.assertRaisesRegex(RuntimeError, pattern):
                self.freeze(*extra)
            self.assertIsNone(self.store.frozen)
        refused('last stage outcome is unknown')
        Path(gss.last_stage_path()).write_text(json.dumps({'directory': 'gen', 'generation': CANDIDATE, 'outcome': 'running'}))
        refused('last stage outcome is unknown')
        refused('not the directory the last stage recorded', '--last-stage', 'other')
        self.stage_ok()
        self.pids = {'aws': [4242]}
        refused('aws processes are running')
        self.pids = {r'gss_gen\.py': [4243]}
        refused('aws processes are running')
        self.pids = {}
        self.loaded = {self.JELLY}
        refused('feeder .*served-autoqueue is not booted out')
        self.loaded, self.disabled = set(), {self.JELLY}
        refused('feeder .*gss-republish is not booted out')
        self.disabled = {self.SUNNY, self.JELLY}
        self.store.objects[gss.CURRENT] = body(PARENT, OTHER)
        refused('not the staged registry of the pinned generation')

    def test_freeze_proves_a_running_stage_by_listing(self):
        (self.home / 'gen').mkdir()
        reg, assets = registry(CANDIDATE, PARENT)
        (self.home / 'gen/registry.json.gz').write_bytes(reg)
        key, blob = next(iter(assets.items()))
        (self.home / 'gen/uploads.tsv').write_text('key\tlocal_path\tsha256\tsize_bytes\tcontent_type\tetag\n'
                                                  '%s\tx\t%s\t%d\tapplication/gzip\t%s\n'
                                                  % (key, hashlib.sha256(blob).hexdigest(), len(blob), hashlib.md5(blob).hexdigest()))
        Path(gss.last_stage_path()).write_text(json.dumps({'directory': 'gen', 'generation': CANDIDATE, 'outcome': 'running'}))
        self.assertEqual(self.freeze('--last-stage', 'gen'), 0)
        self.assertEqual(json.loads((self.home / 'publication-freeze.json').read_text())['last_stage']['proof'], 'listed')

    def test_freeze_listing_mismatch_refuses(self):
        (self.home / 'gen').mkdir()
        reg, _ = registry(CANDIDATE, PARENT)
        (self.home / 'gen/registry.json.gz').write_bytes(reg)
        (self.home / 'gen/uploads.tsv').write_text('key\tlocal_path\tsha256\tsize_bytes\tcontent_type\tetag\n'
                                                  'assets/missing\tx\t%s\t1\tapplication/gzip\t%s\n' % ('0' * 64, '0' * 32))
        with self.assertRaisesRegex(RuntimeError, 'not listed as expected'):
            self.freeze('--last-stage', 'gen')
        self.assertIsNone(self.store.frozen)

    def test_freeze_refuses_a_pending_write_and_there_is_no_unfreeze(self):
        self.stage_ok()
        gss.write_durable_json(self.home / 'generation-transition.json',
                               {'attempt': ATTEMPT, 'parent': PARENT, 'candidate': CANDIDATE, 'pending': 'current'})
        self.assertEqual(self.freeze(), 8)
        self.assertIsNone(self.store.frozen)
        for argv in (['unfreeze'], ['freeze'], ['freeze', '--sunny-host', 'sunny', '--sunny-feeder', self.SUNNY],
                     ['verify', PARENT, '--last-stage', 'gen']):
            with self.assertRaises(SystemExit):
                gss.main(argv)

    def test_stage_records_its_outcome(self):
        (self.home / 'gen').mkdir()
        reg, assets = registry(CANDIDATE, PARENT)
        (self.home / 'gen/registry.json.gz').write_bytes(reg)
        (self.home / 'gen' / gss.LEDGER).write_bytes(self.store.ledger)
        (self.home / 'gen/uploads.tsv').write_text('key\tlocal_path\tsha256\tsize_bytes\tcontent_type\tetag\n')
        (self.home / 'gen/holds.tsv').write_text('bucket\tobject_key\tetag\tsize_bytes\trecording_id\tkind\tsha256\trelative_path\n')
        for key, blob in assets.items():
            path = self.home / 'gen/objects' / key
            path.parent.mkdir(parents=True, exist_ok=True)
            path.write_bytes(blob)
        self.assertEqual(gss.main(['stage', 'gen', '--ledger-sha256', self.store.ledger_sha]), 0)
        self.assertEqual(json.loads(gss.last_stage_path().read_text()),
                         {'directory': 'gen', 'generation': CANDIDATE, 'outcome': 'ok'})


if __name__ == '__main__':
    unittest.main()
