"""Bulk NAS-only day-directory cleanup against disposable fixtures only."""
import datetime
import importlib.util
import json
import os
import tempfile
import threading
import time
import unittest
from pathlib import Path
from types import SimpleNamespace
from unittest import mock
from zoneinfo import ZoneInfo

spec = importlib.util.spec_from_file_location('pull', Path(__file__).with_name('stoarama_pull.py'))
pull = importlib.util.module_from_spec(spec)
spec.loader.exec_module(pull)
ORIGINAL_CLEANUP_API_RETRY = pull.cleanup_api_retry

UTC = datetime.timezone.utc
DAY = datetime.date(2026, 9, 12)  # Saturday
DIR = 'shinjuku/September/12-Saturday'
FLAT = 'recordings/366/continuous'
TOKYO = ZoneInfo('Asia/Tokyo')


def plaza(date, hhmmss):
    return 'p_shinjuku_%04d_%s_W%d_%s_hour_%s.mp4' % (
        date.year, pull.CLEANUP_MONTHS[date.month - 1], (date.day - 1) // 7 + 1,
        pull.CLEANUP_DAY_WEEKDAYS[date.weekday()], hhmmss)


class DayCleanupTests(unittest.TestCase):
    def setUp(self):
        temp = tempfile.TemporaryDirectory()
        self.addCleanup(temp.cleanup)
        self.root = Path(temp.name)
        (self.root / 'state').mkdir()
        self.cfg = SimpleNamespace(output_dir=self.root / 'clips', state_dir=self.root / 'state',
                                   inventory_file=self.root / 'state' / 'inventory.sqlite3', dry_run=False)
        self.inventory = pull.Inventory(self.cfg)
        self.addCleanup(self.inventory.close)
        self.dir = self.cfg.output_dir / DIR
        self.dir.mkdir(parents=True)
        # Stream 3 (Tokyo) keeps local [2026-09-16, 2026-10-06); stream 78 keeps everything.
        window = (datetime.datetime(2026, 9, 15, 15, tzinfo=UTC), datetime.datetime(2026, 10, 5, 15, tzinfo=UTC), 'Asia/Tokyo')
        self.pins = dict(windows={3: window, 78: window}, folders={'shinjuku': 3, 'seoul': 78, 'recordings/366': 3},
                         keep_everything=frozenset({78}))
        patcher = mock.patch.object(pull, 'cleanup_pins', side_effect=lambda: (self.pins, None))
        patcher.start()
        self.addCleanup(patcher.stop)
        version = mock.patch.object(pull, 'CLIENT_VERSION', pull.FAST_COPY_CLIENT_VERSION)
        version.start()
        self.addCleanup(version.stop)
        self.sent = []
        api = mock.patch.object(pull, 'cleanup_api_retry', side_effect=self.api)
        api.start()
        self.addCleanup(api.stop)
        self.next_permit = None

    def api(self, cfg, path, body, **kwargs):
        self.sent.append((path, json.loads(json.dumps(body))))
        if path == pull.CLEANUP_DAY_PERMIT_PATH:
            return {'unit': self.next_permit}
        # The server's acknowledgement states, as the receipt endpoint maps outcomes.
        return {'unit_id': body['unit_id'], 'state': ('accounted' if body['outcome'] == 'partial' and
            body.get('removed') is not None and not body['refusal'] else
            {'deleted': 'deleted', 'refused': 'client_refused', 'partial': 'pending'}[body['outcome']])}

    def permit(self, **fields):
        permit = dict(unit_id=7, plan_id=2, plan_sha256='b' * 64, attempt=1, permit_token='c' * 64,
                      permit_expires_at=(datetime.datetime.now(UTC) + datetime.timedelta(minutes=10)).isoformat(),
                      relative_dir=DIR, local_date=DAY.isoformat(), stream_id=3, timezone='Asia/Tokyo', files=2, bytes=7,
                      mode='dir')
        permit.update(fields)
        return permit

    def write(self, name, data=b'x'):
        path = self.dir / name
        path.write_bytes(data)
        return path

    def receipts(self):
        return [body for path, body in self.sent if path == pull.CLEANUP_DAY_RECEIPT_PATH]

    def ledger(self):
        return [json.loads(line) for line in (self.cfg.state_dir / pull.CLEANUP_LEDGER_NAME).read_text().splitlines()]

    def test_upgrade_preserves_prior_day_receipt_on_conflict(self):
        prior = dict(unit_id=7, attempt=1, permit_token="c" * 64,
                     client_version="r2-copy-v8-inventory", media_files=2, media_bytes=7,
                     sidecar_files=0, sidecar_bytes=0, remaining_files=0, refusal="", outcome="deleted")
        pull.cleanup_day_journal(self.inventory, 7, "receipt", prior)
        expected = pull.cleanup_day_journal(self.inventory, None)[0][2]
        with mock.patch.object(pull, "CLIENT_VERSION", pull.LIVE_WINDOW_DAY_CLIENT_VERSION), mock.patch.object(
                pull, "cleanup_api_retry", side_effect=pull.urllib.error.HTTPError(
                    "fixture", 409, "client mismatch", {}, None)) as request:
            for _ in range(2):
                with self.assertRaises(pull.CleanupResponseError):
                    pull.cleanup_day_cycle(self.cfg, self.inventory, threading.Event())
                [(unit, phase, payload)] = pull.cleanup_day_journal(self.inventory, None)
                self.assertEqual((unit, phase, payload), (7, "rejected", expected))
            request.assert_called_once_with(self.cfg, pull.CLEANUP_DAY_RECEIPT_PATH, prior)

    def test_live_window_day_waits_for_identified_receipt_acknowledgement(self):
        prior = dict(unit_id=7, attempt=1, permit_token="c" * 64,
                     client_version=pull.LIVE_WINDOW_DAY_CLIENT_VERSION, media_files=2, media_bytes=7,
                     sidecar_files=0, sidecar_bytes=0, remaining_files=0, refusal="", outcome="deleted")
        pull.cleanup_day_journal(self.inventory, 7, "receipt", prior)
        with mock.patch.object(pull, "CLIENT_VERSION", pull.LIVE_WINDOW_DAY_CLIENT_VERSION), mock.patch.object(
                pull, "cleanup_api_retry", side_effect=[{"unit_id": 8, "state": "deleted"},
                    {"unit_id": 7, "state": "deleted"}, {"unit": None}]) as request:
            with self.assertRaises(pull.CleanupResponseError):
                pull.cleanup_day_cycle(self.cfg, self.inventory, threading.Event())
            self.assertEqual(len(pull.cleanup_day_journal(self.inventory, None)), 1)
            self.assertFalse(pull.cleanup_day_cycle(self.cfg, self.inventory, threading.Event()))
            self.assertEqual(pull.cleanup_day_journal(self.inventory, None), [])
            self.assertEqual([entry.args[1] for entry in request.call_args_list],
                             [pull.CLEANUP_DAY_RECEIPT_PATH] * 2 + [pull.CLEANUP_DAY_PERMIT_PATH])

    def seed_rejected_receipt(self, status=401, count=1, **changes):
        prior = dict(unit_id=7, attempt=1, permit_token="c" * 64,
                     client_version=pull.RANGE_RESUME_CLIENT_VERSION, media_files=2, media_bytes=7,
                     sidecar_files=0, sidecar_bytes=0, remaining_files=0, refusal="", outcome="deleted")
        prior.update(changes)
        pull.cleanup_day_journal(self.inventory, 7, "rejected", prior)
        for _ in range(count):
            pull.cleanup_ledger_append(self.cfg, dict(event="day_receipt_rejected", unit_id=7, attempt=1,
                                                     http_status=status, at=pull.utc_now_precise()))
        return prior

    def test_reviewed_recovery_replays_exact_401_receipt_before_any_permit(self):
        prior = self.seed_rejected_receipt()
        expected = pull.cleanup_day_journal(self.inventory, None)
        with mock.patch.object(pull, "CLIENT_VERSION", pull.RECEIPT_RECOVERY_CLIENT_VERSION):
            # Before this boot's confirmed heartbeat and stable install there
            # must be no request, nor a second definitive rejection.
            self.assertFalse(pull.cleanup_day_cycle(self.cfg, self.inventory, threading.Event()))
            self.assertEqual(self.sent, [])
            self.assertEqual(pull.cleanup_day_journal(self.inventory, None), expected)
            self.assertEqual(sum(row["event"] == "day_receipt_rejected" for row in self.ledger()), 1)
            self.assertFalse(pull.cleanup_day_cycle(self.cfg, self.inventory, threading.Event(), recovery_ready=True))
        self.assertEqual(self.receipts(), [prior])
        self.assertEqual([path for path, _ in self.sent], [pull.CLEANUP_DAY_RECEIPT_PATH, pull.CLEANUP_DAY_PERMIT_PATH])
        self.assertEqual(pull.cleanup_day_journal(self.inventory, None), [])

    def test_recovery_transient_or_interruption_retains_rejected_phase(self):
        prior = self.seed_rejected_receipt()
        expected = pull.cleanup_day_journal(self.inventory, None)
        with mock.patch.object(pull, "CLIENT_VERSION", pull.RECEIPT_RECOVERY_CLIENT_VERSION):
            for error in (pull.urllib.error.HTTPError("fixture", 503, "unavailable", {}, None), KeyboardInterrupt()):
                with mock.patch.object(pull, "cleanup_api_retry", side_effect=error) as request:
                    with self.assertRaises(type(error)):
                        pull.cleanup_day_cycle(self.cfg, self.inventory, threading.Event(), recovery_ready=True)
                    request.assert_called_once_with(self.cfg, pull.CLEANUP_DAY_RECEIPT_PATH, prior)
                self.assertEqual(pull.cleanup_day_journal(self.inventory, None), expected)
                self.assertEqual(sum(row["event"] == "day_receipt_rejected" for row in self.ledger()), 1)
            self.assertFalse(pull.cleanup_day_cycle(self.cfg, self.inventory, threading.Event(), recovery_ready=True))
        self.assertEqual(self.receipts(), [prior])
        self.assertEqual(pull.cleanup_day_journal(self.inventory, None), [])

    def test_second_definitive_rejection_preserves_latch_without_another_request(self):
        prior = self.seed_rejected_receipt()
        expected = pull.cleanup_day_journal(self.inventory, None)
        with mock.patch.object(pull, "CLIENT_VERSION", pull.RECEIPT_RECOVERY_CLIENT_VERSION), mock.patch.object(
                pull, "cleanup_api_retry", side_effect=pull.urllib.error.HTTPError("fixture", 409, "mismatch", {}, None)) as request:
            for _ in range(2):
                with self.assertRaises(pull.CleanupResponseError):
                    pull.cleanup_day_cycle(self.cfg, self.inventory, threading.Event(), recovery_ready=True)
                self.assertEqual(pull.cleanup_day_journal(self.inventory, None), expected)
            request.assert_called_once_with(self.cfg, pull.CLEANUP_DAY_RECEIPT_PATH, prior)
        self.assertEqual(sum(row["event"] == "day_receipt_rejected" for row in self.ledger()), 2)

    def test_non401_legacy_rejection_never_replayed(self):
        prior = self.seed_rejected_receipt(status=409)
        expected = pull.cleanup_day_journal(self.inventory, None)
        with mock.patch.object(pull, "CLIENT_VERSION", pull.RECEIPT_RECOVERY_CLIENT_VERSION), mock.patch.object(
                pull, "cleanup_api_retry") as request:
            with self.assertRaises(pull.CleanupResponseError):
                pull.cleanup_day_cycle(self.cfg, self.inventory, threading.Event(), recovery_ready=True)
            request.assert_not_called()
        self.assertEqual(pull.cleanup_day_journal(self.inventory, None), expected)

    def test_legacy_client_or_unproven_ledger_never_replays(self):
        self.seed_rejected_receipt()
        expected = pull.cleanup_day_journal(self.inventory, None)
        with mock.patch.object(pull, "CLIENT_VERSION", pull.RANGE_RESUME_CLIENT_VERSION), mock.patch.object(
                pull, "cleanup_api_retry") as request:
            with self.assertRaises(pull.CleanupResponseError):
                pull.cleanup_day_cycle(self.cfg, self.inventory, threading.Event(), recovery_ready=True)
            request.assert_not_called()
        # A torn ledger cannot establish the exactly-one-rejection gate.
        with open(self.cfg.state_dir / pull.CLEANUP_LEDGER_NAME, "ab") as stream:
            stream.write(b"{")
        with mock.patch.object(pull, "CLIENT_VERSION", pull.RECEIPT_RECOVERY_CLIENT_VERSION), mock.patch.object(
                pull, "cleanup_api_retry") as request:
            with self.assertRaises(pull.CleanupResponseError):
                pull.cleanup_day_cycle(self.cfg, self.inventory, threading.Event(), recovery_ready=True)
            request.assert_not_called()
        self.assertEqual(pull.cleanup_day_journal(self.inventory, None), expected)

    def test_live_window_client_requires_both_permit_bounds(self):
        start, end, _ = self.pins["windows"][3]
        bounds = {"keep_start_at": start.isoformat(), "keep_end_at": end.isoformat()}
        now = datetime.datetime.now(UTC)
        with mock.patch.object(pull, "CLIENT_VERSION", pull.LIVE_WINDOW_DAY_CLIENT_VERSION):
            for wire in ({}, {"keep_start_at": bounds["keep_start_at"]},
                         {"keep_end_at": bounds["keep_end_at"]},
                         {"keep_start_at": bounds["keep_end_at"], "keep_end_at": bounds["keep_start_at"]}):
                with self.subTest(wire=wire):
                    self.assertIsNotNone(pull.cleanup_day_refusal(self.permit(**wire), self.pins, now))
            self.assertIsNone(pull.cleanup_day_refusal(self.permit(**bounds), self.pins, now))
            inside = dict(bounds, keep_start_at=(start - datetime.timedelta(days=5)).isoformat())
            self.assertIn("inside", pull.cleanup_day_refusal(self.permit(**inside), self.pins, now))

    def test_path_dates_match_the_server_rule(self):
        tokyo = ZoneInfo('Asia/Tokyo')
        self.assertEqual(pull.cleanup_day_file_date(DIR, plaza(DAY, '103000'), tokyo), DAY)
        self.assertEqual(pull.cleanup_day_file_date(DIR, plaza(datetime.date(2020, 9, 12), '01'), tokyo), datetime.date(2020, 9, 12))
        self.assertIsNone(pull.cleanup_day_file_date(DIR, plaza(DAY, '103000').replace('_W2_', '_W3_'), tokyo))
        self.assertIsNone(pull.cleanup_day_file_date(DIR, 'notes.mp4', tokyo))
        self.assertEqual(pull.cleanup_day_file_date('recordings/366/continuous', '1789227000.mp4', tokyo), datetime.date(2026, 9, 13))
        self.assertEqual(pull.cleanup_day_file_date('recordings/366/77', '1789227000000.mp4', tokyo), datetime.date(2026, 9, 13))
        self.assertIsNone(pull.cleanup_day_file_date('recordings/366/77', '1789227000.mp4', tokyo))

    def test_deletes_one_directory_day_with_one_intent_and_one_receipt(self):
        media = [self.write(plaza(DAY, '103000'), b'abc'), self.write(plaza(DAY, '113000'), b'defg')]
        sidecars = [self.write(m.name + '.stoarama.json', b'{}') for m in media]
        orphan = self.write(plaza(DAY, '123000') + '.stoarama.json', b'{}')
        kept = [self.write('.' + plaza(DAY, '133000') + '.partial')]
        self.next_permit = self.permit()
        self.assertTrue(pull.cleanup_day_cycle(self.cfg, self.inventory, threading.Event()))
        self.assertFalse(any(p.exists() for p in media + sidecars + [orphan]))
        self.assertTrue(all(p.exists() for p in kept))
        [receipt] = self.receipts()
        self.assertEqual(receipt, dict(unit_id=7, attempt=1, permit_token='c' * 64, client_version=pull.FAST_COPY_CLIENT_VERSION,
                                       outcome='deleted', media_files=2, media_bytes=7, sidecar_files=3, sidecar_bytes=6,
                                       remaining_files=0, refusal=''))
        events = self.ledger()
        self.assertEqual([e['event'] for e in events], ['day_intent', 'day_receipt'])
        self.assertEqual((events[0]['file_count'], events[0]['bytes']), (5, 13))
        self.assertNotIn('permit_token', events[0])
        self.assertEqual(pull.cleanup_day_journal(self.inventory, None), [])

    def test_day_unit_completes_while_an_app_writer_is_active(self):
        media = self.write(plaza(DAY, '103000'), b'abc')
        self.next_permit = self.permit(files=1, bytes=3)
        pull.NAS_MEDIA_FENCE.acquire_delivery()  # A long collated download, never drained.
        self.addCleanup(pull.NAS_MEDIA_FENCE.release_delivery)
        with mock.patch.object(pull, 'CLEANUP_EXECUTION_DRAIN_SEC', 0), mock.patch.object(pull, 'log') as logged:
            self.assertTrue(pull.cleanup_day_cycle(self.cfg, self.inventory, threading.Event()))
        timings = self.ledger()[-1]['timings']
        self.assertEqual(set(timings), {'replay_ms', 'permit_ms', 'pins_ms', 'select_ms', 'intent_ledger_ms', 'intent_journal_ms', 'unlink_ms',
                                        'unlink_files', 'unlink_mean_ms', 'dir_fsync_ms', 'account_ms', 'receipt_journal_ms'})
        self.assertEqual(timings['unlink_files'], 1)
        [line] = [c.args[1] for c in logged.call_args_list if c.args[1].startswith('NAS day unit 7')]
        self.assertIn('receipt_post_ms=', line)
        self.assertFalse(media.exists())
        self.assertEqual([r['outcome'] for r in self.receipts()], ['deleted'])
        fence = pull.NAS_MEDIA_FENCE
        self.assertEqual((fence.writers, fence.cleaners, fence.execution_owner), (1, 0, None))
        self.assertFalse(fence.execution_lock.locked())

    def test_client_refuses_independently_before_any_unlink(self):
        media = self.write(plaza(DAY, '103000'))
        cases = {
            'keep everything in dir mode': dict(relative_dir='seoul/September/12-Saturday', stream_id=78),
            'folder map disagrees': dict(stream_id=78),
            'boundary day before': dict(relative_dir='shinjuku/September/15-Tuesday', local_date='2026-09-15'),
            'in window': dict(relative_dir='shinjuku/September/20-Sunday', local_date='2026-09-20'),
            'boundary day after': dict(relative_dir='shinjuku/October/06-Tuesday', local_date='2026-10-06'),
            'date not named by directory': dict(local_date='2026-09-19'),
            'timezone differs': dict(timezone='UTC'),
            'expiring permit': dict(permit_expires_at=(datetime.datetime.now(UTC) + datetime.timedelta(seconds=5)).isoformat()),
            'undated layout': dict(relative_dir='shinjuku/misc'),
            'stitched output tree': dict(relative_dir='shinjuku_V85r_keep28/September/12-Saturday'),
            'delivery tree': dict(relative_dir='shinjuku/collated/September/12-Saturday'),
        }
        for name, fields in cases.items():
            with self.subTest(name):
                self.sent.clear()
                self.next_permit = self.permit(**fields)
                pull.cleanup_day_cycle(self.cfg, self.inventory, threading.Event())
                [receipt] = self.receipts()
                self.assertEqual((receipt['outcome'], receipt['media_files']), ('refused', 0))
                self.assertTrue(receipt['refusal'])
                self.assertTrue(media.exists())

    def test_dir_mode_refuses_media_the_permit_does_not_declare(self):
        # The first mismatch stops: a directory holding media beyond the
        # inventoried files and bytes the permit declares is refused whole.
        media = [self.write(plaza(DAY, '%02d' % hour), b'abc') for hour in range(24)]
        self.next_permit = self.permit(files=1, bytes=3)
        pull.cleanup_day_cycle(self.cfg, self.inventory, threading.Event())
        [receipt] = self.receipts()
        self.assertEqual((receipt['outcome'], receipt['media_files']), ('refused', 0))
        self.assertIn('the permit declares 1, 3', receipt['refusal'])
        self.assertTrue(all(m.exists() for m in media))
        self.sent.clear()
        self.next_permit = self.permit(files=24, bytes=72)
        pull.cleanup_day_cycle(self.cfg, self.inventory, threading.Event())
        [receipt] = self.receipts()
        self.assertEqual((receipt['outcome'], receipt['media_files'], receipt['media_bytes']), ('deleted', 24, 72))
        self.assertFalse(any(m.exists() for m in media))

    def test_live_window_takes_a_collated_day_by_names_only(self):
        start, end, _ = self.pins["windows"][3]
        bounds = dict(keep_start_at=start.isoformat(), keep_end_at=end.isoformat())
        collated_dir = self.cfg.output_dir / 'joined' / DIR
        collated_dir.mkdir(parents=True)
        name = plaza(DAY, '10').replace('_hour_10.mp4', '_hour_10_part_01_101000-102000.mp4')
        (collated_dir / name).write_bytes(b'abcd')
        raw = self.write(plaza(DAY, '103000'), b'abc')
        permit = lambda **f: self.names_permit([(name, 4)], **dict(dict(relative_dir='joined/' + DIR, local_date=DAY.isoformat()), **bounds, **f))
        now = datetime.datetime.now(UTC)
        # The installed release refuses any joined/ directory.
        self.assertEqual(pull.cleanup_day_refusal(permit(), self.pins, now), "invalid NAS directory")
        with mock.patch.object(pull, 'CLIENT_VERSION', pull.LIVE_WINDOW_DAY_CLIENT_VERSION):
            self.assertIsNone(pull.cleanup_day_refusal(permit(), self.pins, now))
            self.assertIn('dir mode', pull.cleanup_day_refusal(dict(permit(), mode='dir', entries=None), self.pins, now))
            for bad in ('joined/legacy/batch/' + DIR, 'joined/shinjuku/sub/September/12-Saturday',
                        'joined/shinjuku_V85r_keep28/September/12-Saturday', 'joined/' + FLAT):
                with self.subTest(bad):
                    self.assertIsNotNone(pull.cleanup_day_refusal(permit(relative_dir=bad), self.pins, now))
            for bad_name in (name.replace('_101000-102000', '_backup'), name.replace('.mp4', '.manifest.json')):
                with self.subTest(bad_name):
                    self.assertIsNone(pull.cleanup_day_file_date('joined/' + DIR, bad_name, TOKYO))
            self.next_permit = permit()
            pull.cleanup_day_cycle(self.cfg, self.inventory, threading.Event())
            [receipt] = self.receipts()
            self.assertEqual((receipt['outcome'], receipt['media_files'], receipt['media_bytes']), ('deleted', 1, 4))
        self.assertFalse((collated_dir / name).exists())
        self.assertTrue(raw.exists())

    def test_absent_directory_is_refused(self):
        for mode in ('dir', 'names'):
            with self.subTest(mode):
                self.sent.clear()
                fields = dict(relative_dir='shinjuku/September/12-Saturday', local_date=DAY.isoformat())
                self.next_permit = (self.names_permit([(plaza(DAY, '103000'), 3)], **dict(fields, relative_dir=FLAT + '/missing'))
                                    if mode == 'names' else self.permit(**fields))
                for path in list(self.dir.iterdir()):
                    path.unlink()
                self.dir.rmdir()
                pull.cleanup_day_cycle(self.cfg, self.inventory, threading.Event())
                [receipt] = self.receipts()
                self.assertEqual((receipt['outcome'], receipt['media_files']), ('refused', 0))
                self.dir.mkdir()

    def test_live_window_dir_mode_checks_each_name_and_size(self):
        media = self.write(plaza(DAY, '103000'), b'abc')
        other = plaza(DAY, '113000')
        with mock.patch.object(pull, 'CLIENT_VERSION', pull.LIVE_WINDOW_DAY_CLIENT_VERSION):
            # Same count and bytes, a different name: refused before any unlink.
            permit = self.permit(files=1, bytes=3)
            self.assertFalse(pull.cleanup_day_valid_scope(permit))  # Dir mode needs entries on this release.
            self.next_permit = dict(permit, entries=[dict(name=other, size_bytes=3, sidecar=False)],
                                    keep_start_at=self.pins["windows"][3][0].isoformat(), keep_end_at=self.pins["windows"][3][1].isoformat())
            pull.cleanup_day_cycle(self.cfg, self.inventory, threading.Event())
            [receipt] = self.receipts()
            self.assertEqual((receipt['outcome'], receipt['media_files']), ('refused', 0))
            self.assertIn('is not the inventoried file', receipt['refusal'])
            self.assertTrue(media.exists())
            self.sent.clear()
            self.next_permit = dict(self.next_permit, entries=[dict(name=media.name, size_bytes=3, sidecar=False)])
            pull.cleanup_day_cycle(self.cfg, self.inventory, threading.Event())
            [receipt] = self.receipts()
            self.assertEqual((receipt['outcome'], receipt['media_files']), ('deleted', 1))
            self.assertFalse(media.exists())

    def test_dir_mode_refuses_a_foreign_entry(self):
        cases = {
            'foreign file': lambda: self.write('notes.txt'),
            'another date': lambda: self.write(plaza(datetime.date(2020, 9, 12), '103000')),
            'another layout': lambda: self.write('1789227000.mp4'),
            'directory': lambda: (self.dir / 'sub').mkdir(),
            'symlink': lambda: (self.dir / plaza(DAY, '113000')).symlink_to(self.dir / plaza(DAY, '103000')),
        }
        for name, make in cases.items():
            with self.subTest(name):
                self.sent.clear()
                media = self.write(plaza(DAY, '103000'))
                make()
                self.next_permit = self.permit()
                pull.cleanup_day_cycle(self.cfg, self.inventory, threading.Event())
                [receipt] = self.receipts()
                self.assertEqual((receipt['outcome'], receipt['media_files']), ('refused', 0))
                self.assertTrue(media.exists())
                for path in list(self.dir.iterdir()):
                    path.rmdir() if path.is_dir() and not path.is_symlink() else path.unlink()

    def flat(self, at):
        return '%d.mp4' % at.timestamp()

    def names_permit(self, entries, **fields):
        return self.permit(**dict(dict(relative_dir=FLAT, mode='names', files=len(entries), bytes=1,
                                       entries=[dict(name=n, size_bytes=z, sidecar=n.endswith('.stoarama.json')) for n, z in entries]), **fields))

    def test_names_mode_unlinks_only_listed_entries_quickly(self):
        flat = self.cfg.output_dir / FLAT
        flat.mkdir(parents=True)
        start = datetime.datetime(2026, 9, 1, tzinfo=TOKYO)
        names = [self.flat(start + datetime.timedelta(minutes=2 * n)) for n in range(14000)]  # ~19.4 days
        for name in names:
            (flat / name).write_bytes(b'abc')
            (flat / (name + '.stoarama.json')).write_bytes(b'{}')
        day = [n for n in names if datetime.datetime.fromtimestamp(int(n[:-4]), TOKYO).date() == DAY]
        self.assertEqual(len(day), 720)
        entries = [(n, 3) for n in day[1:]] + [(n + '.stoarama.json', 2) for n in day[1:]]
        # The first mismatch refuses the whole unit before any unlink: a listed
        # name of another size, or a listed name that is absent.
        for name, bad in (('size differs', [(entries[0][0], 4)] + entries[1:]),
                          ('absent', entries + [(self.flat(datetime.datetime(2026, 9, 12, 23, 59, 1, tzinfo=TOKYO)), 3)])):
            with self.subTest(name):
                self.sent.clear()
                self.next_permit = self.names_permit(bad, local_date=DAY.isoformat())
                self.assertTrue(pull.cleanup_day_cycle(self.cfg, self.inventory, threading.Event()))
                [receipt] = self.receipts()
                self.assertEqual((receipt['outcome'], receipt['media_files'], receipt['sidecar_files']), ('refused', 0, 0))
                self.assertEqual(len(os.listdir(flat)), 2 * 14000)
        self.sent.clear()
        self.next_permit = self.names_permit(entries, local_date=DAY.isoformat())
        started = time.monotonic()
        with mock.patch.object(pull.os, 'stat', wraps=os.stat) as stat:
            self.assertTrue(pull.cleanup_day_cycle(self.cfg, self.inventory, threading.Event()))
        self.assertLess(time.monotonic() - started, 5)
        self.assertLessEqual(stat.call_count, 2 * len(entries) + 2)  # Listed names only (select + account), never all 28k.
        [receipt] = self.receipts()
        self.assertEqual((receipt['outcome'], receipt['media_files'], receipt['sidecar_files'], receipt['remaining_files']),
                         ('deleted', 719, 719, 0))
        self.assertTrue((flat / day[0]).exists() and (flat / (day[0] + '.stoarama.json')).exists())  # Unlisted.
        self.assertFalse(any((flat / n).exists() for n in day[1:]))
        self.assertEqual(len(os.listdir(flat)), 2 * 14000 - 719 - 719)

    def test_names_mode_refuses_a_listed_name_of_another_date(self):
        flat = self.cfg.output_dir / FLAT
        flat.mkdir(parents=True)
        other = self.flat(datetime.datetime(2026, 9, 11, 12, tzinfo=TOKYO))
        (flat / other).write_bytes(b'abc')
        self.next_permit = self.names_permit([(other, 3)], local_date=DAY.isoformat())
        pull.cleanup_day_cycle(self.cfg, self.inventory, threading.Event())
        self.assertEqual(self.receipts()[0]['outcome'], 'refused')
        self.assertTrue((flat / other).exists())

    def test_invalid_permit_scope_is_rejected(self):
        name = self.flat(datetime.datetime(2026, 9, 12, 12, tzinfo=TOKYO))
        for bad in ('../' + name, 'sub/' + name, '.' + name, 'notes.txt', name + '.stoarama.json.bak'):
            with self.subTest(bad):
                self.next_permit = self.names_permit([(bad, 3)])
                with self.assertRaises(pull.CleanupResponseError):
                    pull.cleanup_day_cycle(self.cfg, self.inventory, threading.Event())
        for fields in (dict(mode='dir', entries=[]), dict(mode='names'), dict(mode=None)):
            with self.subTest(fields):
                self.next_permit = self.permit(**fields)
                with self.assertRaises(pull.CleanupResponseError):
                    pull.cleanup_day_cycle(self.cfg, self.inventory, threading.Event())
        self.next_permit = self.names_permit([(name, 3)], relative_dir=DIR)  # names mode on a plaza dir
        pull.cleanup_day_cycle(self.cfg, self.inventory, threading.Event())
        self.assertIn('dir mode', self.receipts()[-1]['refusal'])

    def test_keep_everything_day_leaves_only_listed_names(self):
        # Deniz: "nas shoul dnot have any of the keep everything (except the keep 20)".
        seoul = self.cfg.output_dir / 'seoul/September/12-Saturday'
        seoul.mkdir(parents=True)
        listed, unlisted = plaza(DAY, '103000'), plaza(DAY, '113000')
        for name in (listed, unlisted):
            (seoul / name).write_bytes(b'abc')
        (seoul / (listed + '.stoarama.json')).write_bytes(b'{}')
        ke = dict(relative_dir='seoul/September/12-Saturday', stream_id=78)
        self.next_permit = self.names_permit([(listed, 3), (listed + '.stoarama.json', 2)], **ke)
        self.assertTrue(pull.cleanup_day_cycle(self.cfg, self.inventory, threading.Event()))
        [receipt] = self.receipts()
        self.assertEqual((receipt['outcome'], receipt['media_files'], receipt['sidecar_files']), ('deleted', 1, 1))
        self.assertEqual(sorted(os.listdir(seoul)), [unlisted])  # No R2 counterpart listed: it stays.
        for day in (datetime.date(2026, 9, 15), datetime.date(2026, 9, 20), datetime.date(2026, 10, 6)):
            with self.subTest(day=day):
                self.sent.clear()
                directory = 'seoul/%s/%02d-%s' % (pull.CLEANUP_MONTHS[day.month - 1], day.day, pull.CLEANUP_DAY_WEEKDAYS[day.weekday()])
                self.next_permit = self.names_permit([(plaza(day, '103000'), 3)], relative_dir=directory, stream_id=78,
                                                     local_date=day.isoformat())
                pull.cleanup_day_cycle(self.cfg, self.inventory, threading.Event())
                self.assertIn('inside or adjacent', self.receipts()[0]['refusal'])

    def test_unparseable_media_refuses_the_whole_directory(self):
        media = self.write(plaza(DAY, '103000'))
        self.write('renamed.mp4')
        self.next_permit = self.permit()
        pull.cleanup_day_cycle(self.cfg, self.inventory, threading.Event())
        self.assertEqual(self.receipts()[0]['outcome'], 'refused')
        self.assertTrue(media.exists())

    def test_interrupted_pass_remains_unresolved_when_replayed(self):
        first, second = self.write(plaza(DAY, '103000'), b'abc'), self.write(plaza(DAY, '113000'), b'defg')
        self.next_permit = self.permit()
        unlink = os.unlink
        with mock.patch.object(pull, 'cleanup_day_finish', side_effect=RuntimeError('crash after intent')), \
                mock.patch.object(pull.os, 'fsync'), \
                mock.patch.object(pull.os, 'unlink', side_effect=lambda name, dir_fd: (_ for _ in ()).throw(RuntimeError('crash mid-pass'))
                                  if name == second.name else unlink(name, dir_fd=dir_fd)):
            with self.assertRaises(RuntimeError):
                pull.cleanup_day_cycle(self.cfg, self.inventory, threading.Event())
        self.assertEqual([phase for _, phase, _ in pull.cleanup_day_journal(self.inventory, None)], ['intent'])
        pending = pull.cleanup_day_journal(self.inventory, None)
        self.next_permit = None
        for directory_exists in (True, False):
            if not directory_exists:
                second.unlink()
                second.parent.rmdir()
            with self.assertRaisesRegex(pull.CleanupResponseError, "no durable terminal receipt"):
                pull.cleanup_day_cycle(self.cfg, self.inventory, threading.Event())
            self.assertEqual(self.receipts(), [])
            self.assertEqual(pull.cleanup_day_journal(self.inventory, None), pending)
            self.assertEqual(second.exists(), directory_exists)

    def accounted_permit(self):
        start, end, _ = self.pins["windows"][3]
        first = self.write(plaza(DAY, "103000"), b"abc")
        second = self.write(plaza(DAY, "113000"), b"defg")
        sidecar = self.write(first.name + pull.CLEANUP_DAY_SIDECAR, b"{}")
        entries = [dict(name=x.name, size_bytes=x.stat().st_size, sidecar=x == sidecar) for x in (first, second, sidecar)]
        self.next_permit = self.permit(entries=entries, keep_start_at=start.isoformat(), keep_end_at=end.isoformat())
        return first, sidecar, second

    def mock_accounted_release(self):
        version = mock.patch.object(pull, "CLIENT_VERSION", pull.DAY_ACCOUNTED_CLIENT_VERSION)
        version.start()
        self.addCleanup(version.stop)
        mount = mock.patch.object(pull.os.path, "ismount", return_value=True)
        mount.start()
        self.addCleanup(mount.stop)

    def test_accounted_stop_after_issued_permit_finishes_current_unit(self):
        self.mock_accounted_release()
        first, sidecar, second = self.accounted_permit()
        stop = threading.Event()
        unlink = os.unlink
        def stop_after_first(name, dir_fd):
            unlink(name, dir_fd=dir_fd)
            stop.set()
        with mock.patch.object(pull.os, "unlink", side_effect=stop_after_first):
            self.assertTrue(pull.cleanup_day_cycle(self.cfg, self.inventory, stop, recovery_ready=True))
        self.assertFalse(any(x.exists() for x in (first, sidecar, second)))
        [receipt] = self.receipts()
        self.assertEqual((receipt["outcome"], receipt["media_files"], receipt["sidecar_files"]), ("deleted", 2, 1))
        self.assertEqual(len(receipt["removed"]), 3)
        self.assertEqual(receipt["remaining"], [])
        before = len(self.sent)
        self.assertFalse(pull.cleanup_day_cycle(self.cfg, self.inventory, stop, recovery_ready=True))
        self.assertEqual(len(self.sent), before)

    def test_accounted_crash_replays_exact_original_intent_before_permit(self):
        self.mock_accounted_release()
        first, sidecar, second = self.accounted_permit()
        unlink = os.unlink
        def fail_second(name, dir_fd):
            if name == second.name:
                raise RuntimeError("crash mid-day")
            unlink(name, dir_fd=dir_fd)
        with mock.patch.object(pull.os, "unlink", side_effect=fail_second):
            with self.assertRaisesRegex(RuntimeError, "crash mid-day"):
                pull.cleanup_day_cycle(self.cfg, self.inventory, threading.Event(), recovery_ready=True)
        self.assertFalse(first.exists() or sidecar.exists())
        self.assertTrue(second.exists())
        [(unit, phase, _)] = pull.cleanup_day_journal(self.inventory, None)
        self.assertEqual((unit, phase), (7, "intent"))
        self.next_permit = None
        before = len(self.sent)
        self.assertFalse(pull.cleanup_day_cycle(self.cfg, self.inventory, threading.Event()))
        self.assertEqual(len(self.sent), before)
        with mock.patch.object(pull.os.path, "ismount", return_value=False):
            with self.assertRaises(pull.CleanupResponseError):
                pull.cleanup_day_cycle(self.cfg, self.inventory, threading.Event(), recovery_ready=True)
        self.assertEqual(self.receipts(), [])
        self.assertFalse(pull.cleanup_day_cycle(self.cfg, self.inventory, threading.Event(), recovery_ready=True))
        [receipt] = self.receipts()
        self.assertEqual(receipt["outcome"], "partial")
        self.assertEqual(receipt["removed"], [{"name": first.name, "size_bytes": 3, "sidecar": False},
                                              {"name": sidecar.name, "size_bytes": 2, "sidecar": True}])
        self.assertEqual(receipt["remaining"], [{"name": second.name, "size_bytes": 4, "sidecar": False}])
        self.assertEqual(receipt["refusal"], "")
        self.assertEqual(pull.cleanup_day_journal(self.inventory, None), [])
        self.assertEqual([path for path, _ in self.sent][-2:], [pull.CLEANUP_DAY_RECEIPT_PATH, pull.CLEANUP_DAY_PERMIT_PATH])

    def test_accounted_survivor_changed_before_unlink_keeps_mismatch_latch(self):
        self.mock_accounted_release()
        first, sidecar, second = self.accounted_permit()
        unlink = os.unlink
        def replace(name, dir_fd):
            unlink(name, dir_fd=dir_fd)
            if name == first.name:
                second.write_bytes(b"changed")
        with mock.patch.object(pull.os, "unlink", side_effect=replace):
            self.assertTrue(pull.cleanup_day_cycle(self.cfg, self.inventory, threading.Event(), recovery_ready=True))
        [receipt] = self.receipts()
        self.assertEqual(receipt["outcome"], "partial")
        self.assertTrue(receipt["refusal"])
        self.assertEqual(second.read_bytes(), b"changed")

    def test_accounted_vanished_name_stops_later_unlinks_and_persists_mismatch(self):
        self.mock_accounted_release()
        first, sidecar, second = self.accounted_permit()
        unlink = os.unlink
        def vanish(name, dir_fd):
            unlink(name, dir_fd=dir_fd)
            if name == first.name:
                unlink(sidecar)
        real_fsync = os.fsync
        def fail_directory_fsync(fd):
            if os.fstat(fd).st_ino == self.dir.stat().st_ino:
                raise OSError("crash before receipt")
            return real_fsync(fd)
        with mock.patch.object(pull.os, "unlink", side_effect=vanish), mock.patch.object(pull.os, "fsync", side_effect=fail_directory_fsync):
            with self.assertRaises(OSError):
                pull.cleanup_day_cycle(self.cfg, self.inventory, threading.Event(), recovery_ready=True)
        self.assertTrue(second.exists())
        [(uid, phase, body)] = pull.cleanup_day_journal(self.inventory, None)
        self.assertEqual((uid, phase), (7, "intent"))
        self.assertIn("disappeared", json.loads(body)["refusal"])
        # Even restoration of the previously missing sidecar cannot erase
        # the already-observed mismatch and advance the day lane.
        sidecar.write_bytes(b"{}")
        self.next_permit = None
        self.assertFalse(pull.cleanup_day_cycle(self.cfg, self.inventory, threading.Event(), recovery_ready=True))
        [receipt] = self.receipts()
        self.assertEqual(receipt["outcome"], "partial")
        self.assertIn("disappeared", receipt["refusal"])

    def test_accounted_dir_keeps_orphan_sidecar_and_reports_exact_full_partition(self):
        self.mock_accounted_release()
        first, sidecar, second = self.accounted_permit()
        orphan = self.write(plaza(DAY, "123000") + pull.CLEANUP_DAY_SIDECAR, b"{}")
        self.assertTrue(pull.cleanup_day_cycle(self.cfg, self.inventory, threading.Event(), recovery_ready=True))
        self.assertTrue(orphan.exists())
        self.assertFalse(any(x.exists() for x in (first, sidecar, second)))
        [receipt] = self.receipts()
        self.assertEqual(receipt["outcome"], "deleted")
        self.assertEqual({e["name"] for e in receipt["removed"]}, {first.name, sidecar.name, second.name})
        self.assertEqual(receipt["remaining"], [])

    def test_accounted_nested_mount_is_refused_before_any_unlink(self):
        self.mock_accounted_release()
        first, sidecar, second = self.accounted_permit()
        inode = self.dir.stat().st_ino
        with mock.patch.object(pull, "directory_descriptor_mount_id", side_effect=lambda fd, dev: "foreign" if os.fstat(fd).st_ino == inode else "root"):
            self.assertTrue(pull.cleanup_day_cycle(self.cfg, self.inventory, threading.Event(), recovery_ready=True))
        self.assertTrue(all(x.exists() for x in (first, sidecar, second)))
        self.assertEqual(self.receipts()[0]["outcome"], "refused")
        self.assertEqual(pull.cleanup_day_journal(self.inventory, None), [])

    def test_accounted_update_does_not_exec_with_unacknowledged_receipt(self):
        self.mock_accounted_release()
        first, sidecar, second = self.accounted_permit()
        unlink = os.unlink
        def fail_second(name, dir_fd):
            if name == second.name:
                raise RuntimeError("interrupted")
            unlink(name, dir_fd=dir_fd)
        with mock.patch.object(pull.os, "unlink", side_effect=fail_second):
            with self.assertRaises(RuntimeError):
                pull.cleanup_day_cycle(self.cfg, self.inventory, threading.Event(), recovery_ready=True)
        runtime = SimpleNamespace(heartbeat_succeeded=False, stable_marked=False)
        self.assertFalse(pull.cleanup_day_update_safe(self.cfg, self.inventory, runtime))
        runtime.heartbeat_succeeded = runtime.stable_marked = True
        with mock.patch.object(pull, "cleanup_api_retry", side_effect=OSError("transport")):
            self.assertFalse(pull.cleanup_day_update_safe(self.cfg, self.inventory, runtime))
        self.assertEqual(pull.cleanup_day_journal(self.inventory, None)[0][1], "receipt")
        before = len(self.sent)
        self.assertTrue(pull.cleanup_day_update_safe(self.cfg, self.inventory, runtime))
        self.assertEqual([path for path, _ in self.sent[before:]], [pull.CLEANUP_DAY_RECEIPT_PATH])
        self.assertEqual(pull.cleanup_day_journal(self.inventory, None), [])
        self.assertTrue(second.exists())

    def test_accounted_container_restart_reuses_durable_volume_identity_not_mount_id(self):
        self.mock_accounted_release()
        first, sidecar, second = self.accounted_permit()
        unlink = os.unlink
        def fail_second(name, dir_fd):
            if name == second.name:
                raise RuntimeError("interrupted")
            unlink(name, dir_fd=dir_fd)
        with mock.patch.object(pull, "directory_descriptor_mount_id", return_value="old-namespace"), mock.patch.object(pull.os, "unlink", side_effect=fail_second):
            with self.assertRaises(RuntimeError):
                pull.cleanup_day_cycle(self.cfg, self.inventory, threading.Event(), recovery_ready=True)
        self.next_permit = None
        with mock.patch.object(pull, "directory_descriptor_mount_id", return_value="new-namespace"):
            self.assertFalse(pull.cleanup_day_cycle(self.cfg, self.inventory, threading.Event(), recovery_ready=True))
        self.assertEqual(self.receipts()[0]["outcome"], "partial")
        self.assertEqual(pull.cleanup_day_journal(self.inventory, None), [])
        self.assertTrue(second.exists())

    def test_accounted_last_disappeared_name_is_durable_refusal_not_clean_delete(self):
        self.mock_accounted_release()
        first, sidecar, second = self.accounted_permit()
        unlink = os.unlink
        def vanish(name, dir_fd):
            unlink(name, dir_fd=dir_fd)
            if name == sidecar.name:
                unlink(second)
        with mock.patch.object(pull.os, "unlink", side_effect=vanish):
            self.assertTrue(pull.cleanup_day_cycle(self.cfg, self.inventory, threading.Event(), recovery_ready=True))
        [receipt] = self.receipts()
        self.assertEqual((receipt["outcome"], receipt["remaining_files"]), ("partial", 0))
        self.assertIn("disappeared", receipt["refusal"])
        self.assertEqual(receipt["remaining"], [])
        self.assertEqual(pull.cleanup_day_journal(self.inventory, None), [])

    def test_accounted_preflight_disappearance_records_refusal_without_unlink(self):
        self.mock_accounted_release()
        first, sidecar, second = self.accounted_permit()
        with mock.patch.object(pull, "cleanup_day_select", side_effect=FileNotFoundError):
            self.assertTrue(pull.cleanup_day_cycle(self.cfg, self.inventory, threading.Event(), recovery_ready=True))
        self.assertTrue(all(x.exists() for x in (first, sidecar, second)))
        self.assertEqual(self.receipts()[0]["outcome"], "refused")
        self.assertIn("selection changed", self.receipts()[0]["refusal"])
        self.assertEqual(pull.cleanup_day_journal(self.inventory, None), [])

    def test_accounted_stop_during_mount_probe_does_not_request_permit(self):
        self.mock_accounted_release()
        self.accounted_permit()
        stop = threading.Event()
        def probe(root):
            stop.set()
            return [1, 1, "mount"]
        with mock.patch.object(pull, "cleanup_day_mount_root", side_effect=probe):
            self.assertFalse(pull.cleanup_day_cycle(self.cfg, self.inventory, stop, recovery_ready=True))
        self.assertEqual(self.sent, [])

    def test_accounted_permit_transport_retry_stops_before_new_post(self):
        self.mock_accounted_release()
        first, sidecar, second = self.accounted_permit()
        stop = threading.Event()
        sent = []
        def transport(cfg, path, body, **kwargs):
            sent.append((path, stop.is_set(), kwargs["retry_stale"]))
            stop.set()
            raise TimeoutError("request failed before issuance")
        with mock.patch.object(pull, "cleanup_api_retry", ORIGINAL_CLEANUP_API_RETRY), mock.patch.object(pull, "restore_api", side_effect=transport):
            self.assertFalse(pull.cleanup_day_cycle(self.cfg, self.inventory, stop, recovery_ready=True))
        self.assertEqual(sent, [(pull.CLEANUP_DAY_PERMIT_PATH, False, False)])
        self.assertTrue(all(x.exists() for x in (first, sidecar, second)))
        self.assertEqual(pull.cleanup_day_journal(self.inventory, None), [])

    def test_accounted_inflight_permit_success_after_stop_still_drains(self):
        self.mock_accounted_release()
        first, sidecar, second = self.accounted_permit()
        stop = threading.Event()
        calls = []
        def transport(cfg, path, body, **kwargs):
            calls.append((path, kwargs["retry_stale"]))
            if path == pull.CLEANUP_DAY_PERMIT_PATH:
                stop.set()  # The server issued this already-in-flight permit.
                return {"unit": self.next_permit}
            return self.api(cfg, path, body)
        with mock.patch.object(pull, "cleanup_api_retry", ORIGINAL_CLEANUP_API_RETRY), mock.patch.object(pull, "restore_api", side_effect=transport):
            self.assertTrue(pull.cleanup_day_cycle(self.cfg, self.inventory, stop, recovery_ready=True))
        self.assertEqual(calls, [(pull.CLEANUP_DAY_PERMIT_PATH, False), (pull.CLEANUP_DAY_RECEIPT_PATH, True)])
        self.assertFalse(any(x.exists() for x in (first, sidecar, second)))
        self.assertEqual(self.receipts()[0]["outcome"], "deleted")

    def test_accounted_staged_update_defers_copy_stop_on_transient_but_not_terminal_latch(self):
        self.mock_accounted_release()
        first, sidecar, second = self.accounted_permit()
        unlink = os.unlink
        def fail_second(name, dir_fd):
            if name == second.name:
                raise RuntimeError("interrupted")
            unlink(name, dir_fd=dir_fd)
        with mock.patch.object(pull.os, "unlink", side_effect=fail_second):
            with self.assertRaises(RuntimeError):
                pull.cleanup_day_cycle(self.cfg, self.inventory, threading.Event(), recovery_ready=True)
        update_ready, inv_stop, join_stop, day_stop = (threading.Event() for _ in range(4))
        runtime = SimpleNamespace(heartbeat_succeeded=True, stable_marked=True)
        with mock.patch.object(pull, "stage_update", return_value="candidate"):
            pull.update_loop(self.cfg, runtime, threading.Event(), inv_stop, update_ready, join_stop, day_stop)
        self.assertTrue(update_ready.is_set() and day_stop.is_set())
        self.assertFalse(inv_stop.is_set() or join_stop.is_set())
        dead_worker = SimpleNamespace(is_alive=lambda: False)
        with mock.patch.object(pull, "cleanup_api_retry", side_effect=OSError("transport")):
            pull.cleanup_day_prepare_update(self.cfg, self.inventory, runtime, update_ready, dead_worker, inv_stop, join_stop)
        self.assertFalse(inv_stop.is_set() or join_stop.is_set())
        self.assertEqual(pull.cleanup_day_journal(self.inventory, None)[0][1], "receipt")
        with mock.patch.object(pull, "cleanup_api_retry", side_effect=pull.urllib.error.HTTPError("fixture",409,"conflict",{},None)):
            pull.cleanup_day_prepare_update(self.cfg, self.inventory, runtime, update_ready, dead_worker, inv_stop, join_stop)
        self.assertTrue(inv_stop.is_set() and join_stop.is_set())
        self.assertEqual(pull.cleanup_day_journal(self.inventory, None)[0][1], "rejected")
        self.assertTrue(second.exists())

    def test_day_release_is_on_the_cleanup_line(self):
        self.assertIn(pull.FAST_COPY_CLIENT_VERSION, pull.LOW_MEMORY_CLEANUP_VERSIONS)
        self.assertIn(pull.FAST_COPY_CLIENT_VERSION, pull.CLEANUP_BULK_VERSIONS)
        self.assertEqual(pull.FAST_COPY_CLIENT_VERSION, 'r2-copy-v8-inventory')
        # The swap-day release keeps every live-window-day lane.
        for versions in (pull.LOW_MEMORY_CLEANUP_VERSIONS, pull.CLEANUP_BULK_VERSIONS, pull.FAST_COPY_VERSIONS,
                         pull.FAST_COPY_READ_VERSIONS, pull.NAS_DELIVERY_COPY_VERSIONS, pull.NAS_LIVE_WINDOW_DAY_VERSIONS):
            self.assertIn(pull.SWAP_DAY_CLIENT_VERSION, versions)
            self.assertIn(pull.LIVE_WINDOW_DAY_CLIENT_VERSION, versions)

    def swap(self, covers, **fields):
        """A keep-20 swap of DIR on 2026-09-25, inside stream 3's window: names mode with covers."""
        start, end, _ = self.pins['windows'][3]
        day = datetime.date(2026, 9, 25)
        directory = 'shinjuku/September/25-Friday'
        (self.cfg.output_dir / directory).mkdir(parents=True, exist_ok=True)
        self.swap_raw = [plaza(day, '100000'), plaza(day, '100100')]
        for name in self.swap_raw:
            (self.cfg.output_dir / directory / name).write_bytes(b'abc')
        permit = self.names_permit([(n, 3) for n in self.swap_raw], relative_dir=directory, local_date=day.isoformat(),
                                   keep_start_at=start.isoformat(), keep_end_at=end.isoformat(), **fields)
        if covers is not None:
            permit['covers'] = covers
        return permit, self.cfg.output_dir / directory

    def stitched(self, data=b'stitched'):
        """One stitched output of the swap day under joined/, and its cover."""
        rel = 'joined/shinjuku/September/25-Friday/' + plaza(datetime.date(2026, 9, 25), '10').replace(
            '_hour_10.mp4', '_hour_10_part_01_100000-101000.mp4')
        path = self.cfg.output_dir / rel
        path.parent.mkdir(parents=True, exist_ok=True)
        path.write_bytes(data)
        return path, dict(relative_path=rel, size_bytes=len(data))

    def test_swap_deletes_raw_only_against_present_covers(self):
        path, cover = self.stitched()

        def reset():
            if path.is_dir() and not path.is_symlink():
                path.rmdir()
            elif path.exists() or path.is_symlink():
                path.unlink()
            path.write_bytes(b'stitched')

        def symlink():
            path.unlink()
            (path.parent / 'real.mp4').write_bytes(b'stitched')
            path.symlink_to(path.parent / 'real.mp4')

        def directory():
            path.unlink()
            path.mkdir()

        with mock.patch.object(pull, 'CLIENT_VERSION', pull.SWAP_DAY_CLIENT_VERSION):
            # Resized, absent, a symlink or not a file: the whole unit is refused and nothing is unlinked.
            for label, mutate in (('resized', lambda: path.write_bytes(b'stitched!')), ('absent', path.unlink),
                                  ('symlink', symlink), ('directory', directory)):
                with self.subTest(label):
                    self.sent.clear()
                    reset()
                    mutate()
                    self.next_permit, raw_dir = self.swap([cover])
                    self.assertTrue(pull.cleanup_day_cycle(self.cfg, self.inventory, threading.Event()))
                    [receipt] = self.receipts()
                    self.assertEqual((receipt['outcome'], receipt['media_files']), ('refused', 0))
                    self.assertIn('stitched cover', receipt['refusal'])
                    self.assertEqual(sorted(os.listdir(raw_dir)), sorted(self.swap_raw))
            reset()
            self.sent.clear()
            self.next_permit, raw_dir = self.swap([cover])
            self.assertTrue(pull.cleanup_day_cycle(self.cfg, self.inventory, threading.Event()))
            [receipt] = self.receipts()
            self.assertEqual((receipt['outcome'], receipt['media_files']), ('deleted', 2))
            self.assertEqual(os.listdir(raw_dir), [])
            self.assertEqual(path.read_bytes(), b'stitched')

    def test_swap_window_is_lifted_only_with_covers(self):
        _, cover = self.stitched()
        now = datetime.datetime.now(UTC)
        with mock.patch.object(pull, 'CLIENT_VERSION', pull.SWAP_DAY_CLIENT_VERSION):
            self.assertIsNone(pull.cleanup_day_refusal(self.swap([cover])[0], self.pins, now))
            # Without covers the permit is exactly a live-window one: a non-KE plaza
            # day is refused in names mode, a flat day by the window.
            self.assertIn('dir mode', pull.cleanup_day_refusal(self.swap(None)[0], self.pins, now))
            self.assertIn('inside or adjacent', pull.cleanup_day_refusal(dict(self.swap(None)[0], relative_dir=FLAT), self.pins, now))
            # A swap is names mode, never dir mode and never a collated day.
            self.assertIn('dir mode', pull.cleanup_day_refusal(dict(self.swap([cover])[0], mode='dir', entries=None), self.pins, now))
            collated = dict(self.swap([cover])[0], relative_dir='joined/shinjuku/September/25-Friday')
            self.assertEqual(pull.cleanup_day_refusal(collated, self.pins, now), 'a keep-20 swap is a raw day unit')
            # A swap on a flat directory is names mode too.
            flat = dict(self.swap([cover])[0], relative_dir=FLAT)
            self.assertIsNone(pull.cleanup_day_refusal(flat, self.pins, now))
        # The live-window release ignores covers: the window still refuses the day.
        with mock.patch.object(pull, 'CLIENT_VERSION', pull.LIVE_WINDOW_DAY_CLIENT_VERSION):
            self.assertIn('dir mode', pull.cleanup_day_refusal(self.swap([cover])[0], self.pins, now))
            self.assertIn('inside or adjacent', pull.cleanup_day_refusal(dict(self.swap([cover])[0], relative_dir=FLAT), self.pins, now))
            self.next_permit, raw_dir = self.swap([cover])
            self.assertTrue(pull.cleanup_day_cycle(self.cfg, self.inventory, threading.Event()))
            [receipt] = self.receipts()
            self.assertEqual(receipt['outcome'], 'refused')
            self.assertEqual(sorted(os.listdir(raw_dir)), sorted(self.swap_raw))

    def test_swap_covers_shape_is_validated(self):
        _, cover = self.stitched()
        bad = ([], None, 'joined/x.mp4', [dict(cover, extra=1)], [dict(relative_path=cover['relative_path'])],
               [dict(cover, relative_path='shinjuku/x.mp4')], [dict(cover, relative_path='joined/../x.mp4')],
               [dict(cover, relative_path='joined//x.mp4')], [dict(cover, relative_path='joined/./x.mp4')],
               [dict(cover, size_bytes=0)], [dict(cover, size_bytes='8')], [dict(cover, size_bytes=True)])
        with mock.patch.object(pull, 'CLIENT_VERSION', pull.SWAP_DAY_CLIENT_VERSION):
            for covers in bad:
                with self.subTest(covers=covers):
                    self.assertFalse(pull.cleanup_day_valid_scope(dict(self.swap(None)[0], covers=covers)))
                    self.next_permit = dict(self.swap(None)[0], covers=covers)
                    with self.assertRaises(pull.CleanupResponseError):
                        pull.cleanup_day_cycle(self.cfg, self.inventory, threading.Event())
            self.assertTrue(pull.cleanup_day_valid_scope(self.swap([cover])[0]))
            # Covers only ride a names-mode permit.
            self.assertFalse(pull.cleanup_day_valid_scope(self.permit(covers=[cover], entries=None)))
        # An older release never reads covers, whatever their shape.
        with mock.patch.object(pull, 'CLIENT_VERSION', pull.LIVE_WINDOW_DAY_CLIENT_VERSION):
            self.assertTrue(pull.cleanup_day_valid_scope(self.swap('joined/x.mp4')[0]))


if __name__ == '__main__':
    unittest.main()
