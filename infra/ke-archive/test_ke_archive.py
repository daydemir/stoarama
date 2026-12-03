"""Offline tests for the KE archive pipeline. FFmpeg builds real media; R2 is a local fake."""
import datetime
import hashlib
import http.server
import io
import itertools
import argparse
import json
from fractions import Fraction
import os
import subprocess
import socket
import ssl
import struct
import shutil
import sys
import tempfile
import threading
import unittest
from pathlib import Path
from unittest import mock

sys.path.insert(0, str(Path(__file__).resolve().parent))
import e5  # noqa: E402
import instruments  # noqa: E402
import ke_archive  # noqa: E402
import pins  # noqa: E402
import proof  # noqa: E402
import r2  # noqa: E402
import worker  # noqa: E402
import base64  # noqa: E402
import urllib.parse  # noqa: E402

CJ, RUNNER = pins.load()


def avcc(sps: bytes, pps: bytes, pps_padding: bytes = b'') -> bytes:
    """An AVCDecoderConfigurationRecord with one SPS and one PPS (Main profile)."""
    p = pps + pps_padding
    return (bytes([1, 77, 0, 30, 0xFF, 0xE1]) + len(sps).to_bytes(2, 'big') + sps +
            bytes([1]) + len(p).to_bytes(2, 'big') + p)


SPS = bytes([0x67, 0x4D, 0x00, 0x1E, 0x9A, 0x66, 0x02, 0x80, 0x2D, 0xD8, 0x08, 0x80, 0x00, 0x00, 0x03, 0x00, 0x80, 0x00, 0x00, 0x19])
PPS = bytes([0x68, 0xEE, 0x3C, 0x80])
VIDEO = ('h264', 'Main', '1920', '1080', 'yuv420p', '25/1', '1/90000', 'SHA256:raw-differs')


class PinTests(unittest.TestCase):
    def test_shipped_code_matches_the_measured_hashes(self):
        self.assertEqual(pins.mismatches(), [])


class ScreenTests(unittest.TestCase):
    VERDICTS = ('continuous', 'overlap', 'jump', 'low_motion', None, 'something_new')

    def test_joins_every_nominated_verdict_but_overlap_and_unknown(self):
        for nominated, verdict, media in itertools.product((True, False), self.VERDICTS, (True, False)):
            joined = e5.screen(nominated, verdict, media) is None
            self.assertEqual(joined, nominated and verdict in ('continuous', 'jump', 'low_motion') and media,
                             (nominated, verdict, media))

    def test_media_comparison_never_widens_a_seam_e5_did_not_nominate(self):
        """The media comparison can only refuse: no nomination, overlap or an unknown verdict never joins."""
        for media in (True, False):
            for verdict in self.VERDICTS:
                self.assertIsNotNone(e5.screen(False, verdict, media))
            for verdict in ('overlap', None, 'x'):
                self.assertIsNotNone(e5.screen(True, verdict, media))
        self.assertEqual(e5.screen(True, 'continuous', False), 'media_mismatch')


def labelled(tsv='testdata/e5-measured-labelled.tsv'):
    """A measurement's labelled decisions: (set, seam, verdict, measured join = nomination)."""
    rows = [line.split('\t') for line in (Path(__file__).parent / tsv).read_text().splitlines()
            if not line.startswith('#')]
    return [(k, seam, verdict, join == 'True') for k, seam, verdict, join in rows]


def cp_upper(k, n):
    """One-sided Clopper-Pearson 95% upper bound, by bisection on the binomial CDF."""
    from math import comb
    lo, hi = 0.0, 1.0
    for _ in range(200):
        m = (lo + hi) / 2
        lo, hi = (m, hi) if sum(comb(n, i) * m ** i * (1 - m) ** (n - i) for i in range(k + 1)) > 0.05 else (lo, m)
    return hi


def cp_lower(k, n):
    return 1 - cp_upper(n - k, n)


class MeasuredRuleTests(unittest.TestCase):
    """Ruling (b): the measured E5 rule, with PLAN.md 337's overlap/unknown split, on the measurement's own labelled set."""

    def test_the_labelled_set_is_the_measured_one(self):
        rows = labelled()
        skips = [r for r in rows if r[0] in ('real', 'synth')]
        controls = [r for r in rows if r[0] == 'ctrl']
        self.assertEqual((len(skips), sum(r[3] for r in skips), len(controls), sum(r[3] for r in controls)), (414, 102, 47, 46))

    def test_pipeline_joins_exactly_the_measured_joins_except_overlap(self):
        joined = {seam for _, seam, verdict, _ in labelled() if e5.screen(_nominated(seam), verdict, True) is None}
        measured = {seam for _, seam, verdict, join in labelled() if join}
        overlap = {seam for _, seam, verdict, join in labelled() if join and verdict == 'overlap'}
        self.assertEqual(joined, measured - overlap)
        self.assertEqual(len(overlap), 23)

    def test_nothing_outside_the_measured_joins_is_joined_whatever_the_media(self):
        for _, seam, verdict, join in labelled():
            for media in (True, False):
                if e5.screen(join, verdict, media) is None:
                    self.assertTrue(join, seam)

    def test_every_instrument_bound_reproduces_from_its_own_labelled_set(self):
        prevalence_upper = instruments.PREVALENCE_UPPER_PCT / 100
        for inst, entry in instruments.REGISTRY.items():
            rows = labelled(entry['labelled'])
            self.assertEqual([r[1] for r in rows], [r[1] for r in labelled()], inst)  # the same 461 seams
            sk, ct = [r for r in rows if r[0] != 'ctrl'], [r for r in rows if r[0] == 'ctrl']

            def bound(joined, method):
                sj, cj = (sum(map(joined, x)) for x in (sk, ct))
                upper, lower = cp_upper(sj, len(sk)), cp_lower(cj, len(ct))
                return dict(method=method, skips_joined=sj, skips=len(sk), controls_joined=cj, controls=len(ct),
                            skip_cp95_upper_pct=round(upper * 100, 4), control_cp95_lower_pct=round(lower * 100, 4),
                            per_join_upper_pct=round(upper * prevalence_upper / lower * 100, 6))
            # Each row is joined by this rule exactly as e5.screen decides on that instrument's own verdict.
            self.assertEqual(bound(lambda r: e5.screen(r[3], r[2], True) is None, instruments.RULE), entry['rule_bound'], inst)
            self.assertEqual(bound(lambda r: r[3], instruments.NOMINATION), entry['nomination_bound'], inst)
            self.assertEqual(entry['fingerprint']['e5_sha256'], pins.sha256_file(e5.__file__), inst)
        self.assertEqual(ke_archive.JOIN_AUTHORITY['rule_source_sha256'], instruments.E5_SHA256)
        self.assertEqual({e['rule_bound']['per_join_upper_pct'] for e in instruments.REGISTRY.values()}, {0.08173, 0.080094})

    def test_mac_completed_measurement_reproduced_every_reference_seam(self):
        mac = instruments.REGISTRY[instruments.Instrument.MAC_HOMEBREW_9_0_2_1]
        self.assertEqual(labelled(mac['labelled']), labelled())
        self.assertEqual(mac['rule_bound']['per_join_upper_pct'], 0.080094)
        self.assertIn('original failed rows SHA-256 789ced9e', mac['measurement'])
        self.assertIn('diagnostic receipt SHA-256 59fb3832', mac['measurement'])

    def test_an_instrument_is_its_exact_fingerprint(self):
        for inst, entry in instruments.REGISTRY.items():
            self.assertEqual(sorted(entry['fingerprint']), sorted(instruments.FIELDS))
            self.assertIs(instruments.identify(dict(entry['fingerprint'], extra='ignored')), inst)
            for k in instruments.FIELDS:  # one field off is another instrument, a CPU generation included
                with self.assertRaises(instruments.Unregistered):
                    instruments.identify(dict(entry['fingerprint'], **{k: 'other'}))
        fp = instruments.fingerprint(CJ.FFMPEG, CJ.FFPROBE, sys.executable, e5.__file__)  # this machine, whatever it is
        self.assertEqual(sorted(fp), sorted(instruments.FIELDS))
        self.assertTrue(all(fp.values()))


DROPLET = instruments.Instrument.DROPLET_X86_20261202
TOOLS = dict(instruments.REGISTRY[DROPLET]['fingerprint'], instrument=DROPLET.value, ffmpeg_version='v', revision='rev')


def _nominated(seam):
    return {s: j for _, s, _, j in labelled()}[seam]


    def test_trailing_zero_avcc_is_the_same_decoder_configuration(self):
        long, short = avcc(SPS, PPS, b'\x00'), avcc(SPS, PPS)
        self.assertEqual(len(long), len(short) + 1)  # the 36 -> 35 byte case
        a = e5.media_key(VIDEO, (), CJ.parse_avcc(long))
        b = e5.media_key(VIDEO, (), CJ.parse_avcc(short))
        self.assertEqual(a, b)

    def test_a_different_sps_is_still_a_media_mismatch(self):
        other = SPS[:-1] + bytes([0x1A])
        self.assertNotEqual(e5.media_key(VIDEO, (), CJ.parse_avcc(avcc(SPS, PPS))),
                            e5.media_key(VIDEO, (), CJ.parse_avcc(avcc(other, PPS))))

    def test_audio_parameters_are_compared(self):
        k = CJ.parse_avcc(avcc(SPS, PPS))
        self.assertNotEqual(e5.media_key(VIDEO, ('aac', '48000'), k), e5.media_key(VIDEO, ('aac', '44100'), k))


def clip(i, start, end=None, job=7, lease='l', seq=None, index=None, attempt=''):
    return dict(clip_id=100 + i, catalog_index=i if index is None else index, start_us=start, end_us=end or start + 60_000_000,
                recording_job_id=job, attempt=attempt, lease=lease, capture_sequence=i if seq is None else seq, recording_id=349,
                sha256='%064x' % i, size_bytes=1000 + i, audio_present=False, object_key=f'k/{i}', etag='%032x' % i,
                nominal_s=60.0, duplicate=False, start_utc='2026-01-01T00:00:00Z', end_utc='2026-01-01T00:01:00Z')


class ForcedSplitTests(unittest.TestCase):
    def test_metadata_gate(self):
        a = clip(0, 0)
        self.assertIsNone(e5.forced_split(a, clip(1, 60_000_000)))
        self.assertEqual(e5.forced_split(a, clip(2, 60_000_000, index=2)), 'not_catalog_adjacent')
        self.assertEqual(e5.forced_split(a, clip(1, 60_000_001)), 'db_gap_nonzero')
        self.assertEqual(e5.forced_split(a, clip(1, 60_000_000, lease='m')), 'capture_identity_changed')
        self.assertEqual(e5.forced_split(a, clip(1, 60_000_000, job=8)), 'capture_identity_changed')
        self.assertEqual(e5.forced_split(a, clip(1, 60_000_000, attempt='u1')), 'capture_identity_changed')  # a restart
        self.assertEqual(e5.forced_split(clip(0, 0, attempt='u1'), clip(1, 60_000_000, attempt='u2')), 'capture_identity_changed')
        self.assertIsNone(e5.forced_split(clip(0, 0, attempt='u1'), clip(1, 60_000_000, attempt='u1')))
        self.assertEqual(e5.forced_split(a, clip(1, 60_000_000, seq=5)), 'capture_sequence_gap')
        self.assertEqual(e5.forced_split(a, clip(1, 60_000_000, lease='')), 'capture_identity_missing')
        self.assertEqual(e5.forced_split(clip(0, 0, job=0), clip(1, 60_000_000, job=0)), 'capture_identity_missing')


SIG = (('video', 'h264', 'High', 40, 1920, 1080, 'yuv420p', None, None, None, None),)


def pkts(cid, seconds=60, fps=30):
    """Shipped-probe video packets of a clean clip: a keyframe every second, payloads unique to `cid`."""
    return [(Fraction(1, fps), f'{cid}-{k}', k % fps == 0) for k in range(seconds * fps)]


def vpk(cid, seconds=60, fps=30, signature=SIG):
    return e5.Probe(signature, pkts(cid, seconds, fps))


class ShippedHoldTests(unittest.TestCase):
    def hold(self, prev=None, nxt=None, pp=None, np_=None):
        return e5.shipped_hold(prev or clip(0, 0), nxt or clip(1, 60_000_000),
                               e5.Probe(SIG, pkts(100) if pp is None else pp), e5.Probe(SIG, pkts(101) if np_ is None else np_))

    def test_a_clean_seam_passes(self):
        self.assertIsNone(self.hold())
        self.assertIsNone(self.hold(prev=dict(clip(0, 0, end=50_000_000), nominal_s=0.0), pp=pkts(100, 50)))  # nominal unknown

    def test_replay_as_probe_go_detects_it(self):
        a = pkts(100)
        b = pkts(101)
        self.assertEqual(self.hold(pp=a, np_=[a[60]] + b[1:]), 'packet_replay')  # B's first packet repeats A
        self.assertEqual(self.hold(pp=a, np_=b[:10] + [a[30]] + b[11:]), 'packet_replay')  # a repeated keyframe
        self.assertEqual(self.hold(pp=a, np_=b[:10] + a[31:34] + b[13:]), 'packet_replay')  # 3 in a row
        self.assertIsNone(self.hold(pp=a, np_=b[:10] + a[31:33] + b[12:]))  # 2 static P-frames can repeat
        self.assertIsNone(self.hold(pp=a, np_=b[:600] + a[31:34] + b[603:]))  # past the 600-packet scan

    def test_the_metadata_gate_after_identity(self):
        self.assertEqual(self.hold(prev=clip(0, 0, end=57_000_000), pp=pkts(100, 57)), 'prev_clip_cut_short')
        ms = [(Fraction(1, 1000), f'x{k}', k == 0) for k in range(58_001)]  # 58.001 s: 1 ms past nominal - 2
        self.assertIsNone(self.hold(prev=clip(0, 0, end=58_001_000), pp=ms))
        self.assertEqual(self.hold(pp=pkts(100, 59)), 'content_span_mismatch')
        self.assertIsNone(self.hold(pp=pkts(100)[:-1]))  # a frame short is inside the 2-frame slack
        self.assertEqual(self.hold(pp=pkts(100)[:-3]), 'content_span_mismatch')
        self.assertEqual(self.hold(pp=[(Fraction(3), 'a', True), (Fraction(3), 'b', False)]), 'unknown_frame_duration')

    def test_boundaries_refuse_where_go_rounding_could_split(self):
        # The reviewer's case: time base 1/12800, frame 0.04, content 55.0003125 s, span 54.920312 s.
        # Go rounds content to 55.000313 and splits on 0.080001 > 0.08; exactly 0.0800005 must split too.
        prev = clip(0, 0, end=54_920_312)
        tb = [(Fraction(512, 12800), f'p{k}', k == 0) for k in range(1375)] + [(Fraction(4, 12800), 'tail', False)]
        self.assertEqual(sum(d for d, _, _ in tb), Fraction('55.0003125'))
        self.assertEqual(e5.shipped_hold(dict(prev, nominal_s=0.0), clip(1, 54_920_312), e5.Probe(SIG, tb),
                                         e5.Probe(SIG, pkts(101, fps=25))), 'content_span_mismatch')
        self.assertEqual(self.hold(prev=clip(0, 0, end=58_000_000), pp=pkts(100, 58)), 'prev_clip_cut_short')  # == nominal - 2

    def test_codec_signature_as_probe_go_builds_it(self):
        audio = ('audio', 'pcm_mulaw', None, None, None, None, None, '8000', 1, None, None)
        a = e5.Probe(SIG + (audio,), pkts(100))
        b = e5.Probe(SIG + (audio[:9] + ('mono', None),), pkts(101))
        self.assertEqual(e5.shipped_hold(clip(0, 0), clip(1, 60_000_000), a, b), 'codec_params_differ')
        self.assertIsNone(e5.shipped_hold(clip(0, 0), clip(1, 60_000_000), a, e5.Probe(a.signature, pkts(101))))

    def test_unplayable_media_never_joins(self):
        self.assertEqual(self.hold(pp=None or []), 'unplayable')
        self.assertEqual(self.hold(np_=[(d, h, False) for d, h, _ in pkts(101)]), 'unplayable')  # no leading keyframe


class VideoPacketsTests(unittest.TestCase):
    """video_packets reads a clip the way probe.go ProbeFile does, on ffprobe's JSON."""
    STREAMS = [dict(index=0, codec_type='video', time_base='1/90000'), dict(index=1, codec_type='audio', time_base='1/48000')]

    def probe(self, packets, stderr='', streams=None):
        out = json.dumps(dict(streams=self.STREAMS if streams is None else streams, packets=packets))
        with mock.patch.object(e5.subprocess, 'run', lambda *a, **k: subprocess.CompletedProcess(a, 0, out, stderr)):
            return e5.video_packets(CJ, 'x.mp4')

    def pk(self, i, key=False, **over):
        return dict(dict(stream_index=0, pts=3003 * i, dts=3003 * i, duration=3003, flags='K_' if key else '__',
                         data_hash=f'SHA256:{i}'), **over)

    def test_exact_durations_and_keys_of_the_video_stream(self):
        got = self.probe([self.pk(0, True), dict(self.pk(0), stream_index=1, duration=1024), self.pk(1)])
        self.assertEqual(got.packets, [(Fraction(3003, 90000), 'SHA256:0', True), (Fraction(3003, 90000), 'SHA256:1', False)])

    def test_signature_is_probe_go_s_with_h264_extradata_left_to_media_key(self):
        streams = [dict(index=0, codec_type='video', codec_name='h264', time_base='1/90000', extradata_hash='SHA256:e'),
                   dict(index=1, codec_type='audio', codec_name='aac', time_base='1/48000', profile='LC',
                        channel_layout='mono', extradata_hash='SHA256:a'),
                   dict(index=2, codec_type='audio', codec_name='aac', time_base='1/48000')]  # not tracked
        sig = self.probe([self.pk(0, True)], streams=streams).signature
        self.assertEqual(len(sig), 2)
        self.assertIsNone(sig[0][e5.SIGNATURE_FIELDS.index('extradata_hash')])
        self.assertEqual(sig[1][e5.SIGNATURE_FIELDS.index('channel_layout')], 'mono')
        self.assertEqual(sig[1][e5.SIGNATURE_FIELDS.index('extradata_hash')], 'SHA256:a')

    def test_what_probe_go_calls_unplayable_raises(self):
        for packets, stderr, streams in (
                ([self.pk(0, True)], 'moov atom not found', None),  # any error output
                ([self.pk(0, True), dict(self.pk(1), pts=None)], '', None),
                ([self.pk(0, True), {k: v for k, v in self.pk(1).items() if k != 'dts'}], '', None),
                ([self.pk(0, True), dict(self.pk(1), stream_index=1, duration=None)], '', None),  # audio timing too
                ([self.pk(0, True), dict(self.pk(1), data_hash='')], '', None),
                ([self.pk(0, True)], '', [dict(index=1, codec_type='audio', time_base='1/48000')]),
                ([self.pk(0, True)], '', [dict(index=0, codec_type='video', time_base='0/1')]),
                ([self.pk(0, True)], '', self.STREAMS + [dict(index=2, codec_type='data', time_base='0/0')]),
                ([self.pk(0, True)], '', self.STREAMS + [dict(index=2, codec_type='data')])):
            with self.assertRaises(ValueError):
                self.probe(packets, stderr, streams)


class FakeClassifier:
    def __init__(self, nominate):
        self.nominate = nominate

    def decide(self, row):
        return dict(nomination=self.nominate(row['source_bindings'][0]['clip_id']), status='RESEARCH_x')


class DecideTests(unittest.TestCase):
    def run_decide(self, clips, verdicts, nominate, profiles=None, packets=None):
        calls = []
        packets = packets or {}

        def window(cj, e5win, p, n):
            calls.append((p, n))
            return dict(match=dict(verdict=verdicts[p]))
        profiles = profiles or {}
        with mock.patch.object(e5, 'window', window), \
                mock.patch.object(e5, 'media_profile', lambda cj, p: profiles.get(p, ('same',))), \
                mock.patch.object(e5, 'video_packets', lambda cj, p: packets.get(p) or vpk(p)):
            seams = e5.decide(CJ, FakeClassifier(nominate), 'e5win', clips, {c['clip_id']: c['clip_id'] for c in clips})
        return seams, calls

    def test_a_seam_the_shipped_collation_disputes_never_joins_whatever_e5_says(self):
        short = [clip(0, 0, end=50_000_000), clip(1, 50_000_000)]
        seams, _ = self.run_decide(short, {100: 'continuous'}, nominate=lambda cid: True, packets={100: vpk(100, 50)})
        self.assertEqual((seams[0]['refused_by'], seams[0]['join'], seams[0]['nominal_join']), ('prev_clip_cut_short', False, True))
        replay = [clip(0, 0), clip(1, 60_000_000)]
        seams, _ = self.run_decide(replay, {100: 'jump'}, nominate=lambda cid: True, packets={101: vpk(100)})
        self.assertEqual((seams[0]['refused_by'], seams[0]['join']), ('packet_replay', False))
        seams, _ = self.run_decide(replay, {100: 'jump'}, nominate=lambda cid: True)
        self.assertEqual((seams[0]['refused_by'], seams[0]['join']), (None, True))

    def test_only_metadata_clean_seams_reach_e5_and_overlap_or_unknown_never_join(self):
        clips = [clip(0, 0), clip(1, 60_000_000), clip(2, 120_000_000), clip(3, 180_000_005), clip(4, 240_000_005),
                 clip(5, 300_000_005), clip(6, 360_000_005)]
        verdicts = {100: 'continuous', 101: 'jump', 103: 'continuous', 104: 'overlap', 105: 'mystery'}
        seams, calls = self.run_decide(clips, verdicts, nominate=lambda cid: True)
        self.assertEqual([s['refused_by'] for s in seams],
                         [None, None, 'db_gap_nonzero', None, 'overlap_never_widened', 'unknown_verdict:mystery'])
        self.assertNotIn((102, 103), calls)  # a forced split is never measured
        self.assertEqual(e5.groups([c['clip_id'] for c in clips], seams), [[100, 101, 102], [103, 104], [105], [106]])

    def test_media_mismatch_and_missing_nomination_split(self):
        clips = [clip(0, 0), clip(1, 60_000_000), clip(2, 120_000_000)]
        seams, _ = self.run_decide(clips, {100: 'continuous', 101: 'continuous'}, nominate=lambda cid: cid != 101,
                                   profiles={101: ('other',)})
        self.assertEqual([s['refused_by'] for s in seams], ['media_mismatch', 'no_nomination'])

    def test_a_clip_the_shipped_probe_rejects_splits_both_its_seams(self):
        clips = [clip(0, 0), clip(1, 60_000_000), clip(2, 120_000_000)]

        def probe(cj, p):
            if p == 101:
                raise ValueError('probe_reported_errors')
            return vpk(p)
        with mock.patch.object(e5, 'window', lambda *a: dict(match=dict(verdict='continuous'))), \
                mock.patch.object(e5, 'media_profile', lambda cj, p: ('same',)), \
                mock.patch.object(e5, 'video_packets', probe):
            seams = e5.decide(CJ, FakeClassifier(lambda c: True), 'e5win', clips, {c['clip_id']: c['clip_id'] for c in clips})
        self.assertEqual([(s['refused_by'], s['join']) for s in seams], [('unplayable', False)] * 2)

    def test_no_seam_touches_a_clip_whose_bytes_or_key_repeat_in_the_hour(self):
        clips = [clip(0, 0), clip(1, 60_000_000), clip(2, 120_000_000), clip(3, 180_000_000)]
        clips[0], clips[3] = dict(clips[0], duplicate=True), dict(clips[3], duplicate=True)  # as the planner marks them
        seams, calls = self.run_decide(clips, dict.fromkeys((100, 101, 102), 'continuous'), nominate=lambda cid: True)
        self.assertEqual([s['refused_by'] for s in seams], ['duplicate_clip', None, 'duplicate_clip'])
        self.assertEqual(calls, [(101, 102)])

    def test_missing_window_splits(self):
        clips = [clip(0, 0), clip(1, 60_000_000)]
        with mock.patch.object(e5, 'window', lambda *a: dict(decode_error='x')), \
                mock.patch.object(e5, 'video_packets', lambda cj, p: vpk(p)), \
                mock.patch.object(e5, 'media_profile', lambda cj, p: ('same',)):
            seams = e5.decide(CJ, FakeClassifier(lambda c: True), 'e5win', clips, {100: 'a', 101: 'b'})
        self.assertEqual(seams[0]['refused_by'], 'window_unavailable')
        self.assertFalse(seams[0]['join'])


class PlanTests(unittest.TestCase):
    REC = dict(id=349, stream_id=17239, timezone='Asia/Tokyo')
    # 2026-07-29 11:58:00 Tokyo
    T0 = int(datetime.datetime(2026, 7, 29, 2, 58, tzinfo=datetime.timezone.utc).timestamp() * 1e6)
    LATER = T0 + 30 * 24 * 3600 * 1_000_000

    def rows(self, n):
        rows = []
        for i in range(n):
            c = clip(i, self.T0 + i * 60_000_000)
            for k in ('catalog_index', 'recording_id', 'start_utc', 'end_utc', 'duplicate'):
                del c[k]
            rows.append(dict(c, unpurged=True, retired=False))
        return rows

    def test_units_are_local_hours_and_exclude_covered_purged_retired_and_decided(self):
        rows = self.rows(8)  # 11:58 .. 12:05 Tokyo
        rows[3]['retired'] = True
        rows[5]['unpurged'] = False
        outputs = [(rows[6]['start_us'] + 1, rows[6]['end_us'] - 1)]
        units = ke_archive.plan_recording(self.REC, rows, outputs, members={100}, decided={107}, now_us=self.LATER)
        self.assertEqual([u['local_hour'] for u in units], ['2026-07-29T11+0900', '2026-07-29T12+0900'])
        self.assertEqual([[c['clip_id'] for c in u['clips']] for u in units], [[101], [102, 104]])
        self.assertEqual([u['candidate_seams'] for u in units], [0, 0])  # 102 -> 104 skips a catalog clip

    def test_hour_boundary_is_a_split_and_contiguous_clips_are_candidates(self):
        units = ke_archive.plan_recording(self.REC, self.rows(6), [], set(), set(), self.LATER)
        self.assertEqual([len(u['clips']) for u in units], [2, 4])
        self.assertEqual([u['candidate_seams'] for u in units], [1, 3])

    def test_every_copy_of_a_key_or_sha_repeated_anywhere_in_the_recording_is_marked(self):
        rows = self.rows(6)
        rows[0]['retired'] = True  # not admissible, yet its bytes still mark the copy
        rows[4]['sha256'] = rows[0]['sha256']
        rows[2]['object_key'] = rows[5]['object_key']
        units = ke_archive.plan_recording(self.REC, rows, [], set(), set(), self.LATER)
        marked = {c['clip_id']: c['duplicate'] for u in units for c in u['clips']}
        self.assertEqual(marked, {101: False, 102: True, 103: False, 104: True, 105: True})

    def test_an_hour_is_planned_only_after_it_closes_and_its_grace_passes(self):
        rows = self.rows(6)  # 11:58 .. 12:03 Tokyo; the 11 o'clock hour ends at T0 + 2 min
        closes_11 = self.T0 + 2 * 60_000_000 + ke_archive.HOUR_GRACE_US
        hours = lambda now: [u['local_hour'] for u in ke_archive.plan_recording(self.REC, rows, [], set(), set(), now)]
        self.assertEqual(hours(closes_11 - 1), [])
        self.assertEqual(hours(closes_11), ['2026-07-29T11+0900'])
        self.assertEqual(hours(closes_11 + 3600 * 1_000_000), ['2026-07-29T11+0900', '2026-07-29T12+0900'])

    def test_time_coverage(self):
        f = ke_archive.covered_in_time([(0, 10), (100, 200), (50, 60)])
        self.assertTrue(f(5, 7))
        self.assertTrue(f(190, 300))
        self.assertFalse(f(10, 50))
        self.assertFalse(f(200, 300))


class OrderTests(unittest.TestCase):
    def test_subset_and_largest_first(self):
        def u(rid, start, size, cand=1):
            return dict(recording_id=rid, input_bytes=size, candidate_seams=cand, clips=[dict(start_us=start)])
        units = [u(349, 2, 10), u(349, 1, 10), u(428, 5, 50), u(431, 0, 5), u(428, 9, 999, cand=0)]
        got = ke_archive.ordered(units, (349, 428), ke_archive.Order.LARGEST)
        self.assertEqual([(x['recording_id'], x['clips'][0]['start_us']) for x in got], [(428, 5), (428, 9), (349, 1), (349, 2)])
        got = ke_archive.ordered(units, (349, 428), ke_archive.Order.GIVEN)
        self.assertEqual([x['recording_id'] for x in got], [349, 349, 428, 428])
        self.assertEqual(ke_archive.recording_list('428,349'), (428, 349))
        for bad in ('999', '349,349'):
            with self.assertRaises(Exception):
                ke_archive.recording_list(bad)


class StillEligibleTests(unittest.TestCase):
    """The pre-stage re-check applies the plan's own exclusions to live rows."""

    def live(self, clips, outputs=()):
        def sql(q):
            if 'recording_collation_outputs' in q:
                return [dict(recording_id='349', start_us=str(s), end_us=str(e), ids=ids) for s, e, ids in outputs]
            return [dict(id=str(c['clip_id']), recording_id=str(c['recording_id']), recording_job_id=str(c['recording_job_id']),
                         capture_sequence=str(c['capture_sequence']), attempt=c['attempt'], lease=c['lease'], object_key=c['object_key'],
                         etag='"' + c['etag'] + '"', size_bytes=str(c['size_bytes']), sha256=c['sha256'],
                         audio_present='t' if c['audio_present'] else 'f', nominal_s=str(c['nominal_s']), start_us=str(c['start_us']),
                         end_us=str(c['end_us']), unpurged='t', retired='f') for c in clips]
        return sql

    def check(self, unit, sql, claimed=(), staged=()):
        with mock.patch.object(ke_archive, 'sql', sql), \
                mock.patch.object(ke_archive, 'decided_ids', lambda: set(claimed)), \
                mock.patch.object(ke_archive, 'staged_lineage', lambda: {i: 'k' for i in staged}):
            return ke_archive.still_eligible(unit)

    def setUp(self):
        cs = [dict(clip(i, i * 60_000_000), unpurged=True, retired=False) for i in range(3)]
        self.unit = dict(unit_id='u', recording_id=349, clips=cs)

    def test_unchanged_rows_pass(self):
        self.assertTrue(self.check(self.unit, self.live(self.unit['clips'])))

    def test_a_new_output_covering_a_clip_in_time_refuses(self):
        self.assertFalse(self.check(self.unit, self.live(self.unit['clips'], [(60_000_001, 60_000_002, '')])))

    def test_a_new_output_naming_a_clip_refuses(self):
        self.assertFalse(self.check(self.unit, self.live(self.unit['clips'], [(10**15, 10**15 + 1, '101')])))

    def test_a_clip_claimed_by_a_hand_built_unit_or_staged_refuses(self):
        self.assertFalse(self.check(self.unit, self.live(self.unit['clips']), claimed=[102]))
        self.assertFalse(self.check(self.unit, self.live(self.unit['clips']), staged=[100]))

    def test_a_changed_or_missing_row_refuses(self):
        changed = [dict(c) for c in self.unit['clips']]
        changed[1]['sha256'] = 'f' * 64
        self.assertFalse(self.check(self.unit, self.live(changed)))
        self.assertFalse(self.check(self.unit, self.live(self.unit['clips'][:2])))


class R2EnvTests(unittest.TestCase):
    def test_r2_py_gets_only_the_four_r2_variables(self):
        d = Path(tempfile.mkdtemp())
        (d / 'render.env').write_text('R2_ACCOUNT_ID=a\nR2_ACCESS_KEY_ID=b\nR2_SECRET_ACCESS_KEY=c\nR2_BUCKET=stoarama\n'
                                      'R2_REGION=auto\nDATABASE_URL=postgres://secret\nOTHER_TOKEN=x\n')
        (d / 'show.py').write_text('import os, sys; print(sorted(k for k in os.environ if k.startswith(("R2_", "DATABASE", "OTHER"))), sys.argv[1:])')
        with mock.patch.object(ke_archive, 'JELLY_ENV', str(d / 'render.env')), \
                mock.patch.object(ke_archive, 'JELLY_R2', str(d / 'show.py')):
            remote = ke_archive.r2_cmd('get', "k'ey", 'etag')[-1]
        out = subprocess.run(['/bin/sh', '-c', remote], capture_output=True, text=True, check=True).stdout
        want = ['R2_ACCESS_KEY_ID', 'R2_ACCOUNT_ID', 'R2_BUCKET', 'R2_SECRET_ACCESS_KEY'], ['get', "k'ey", 'etag']
        self.assertEqual(out.strip(), ' '.join(map(str, want)))


class ProcessTests(unittest.TestCase):
    def setUp(self):
        d = tempfile.mkdtemp()
        self.patches = [mock.patch.object(ke_archive, 'RECEIPTS', Path(d)),
                        mock.patch.object(ke_archive, 'INDEX', Path(d) / 'index.jsonl'),
                        mock.patch.object(ke_archive, 'CLAIMED', str(Path(d) / 'unit-*/engine-worklist.json'))]  # not the host's units
        for p in self.patches:
            p.start()

    def tearDown(self):
        for p in self.patches:
            p.stop()

    def unit(self, n, candidate=True):
        cs = [clip(i, i * 60_000_000) for i in range(n)]
        return dict(unit_id=f'349-u{n}', recording_id=349, stream_id=17239, timezone='Asia/Tokyo', local_hour='h',
                    clips=cs, candidate_seams=n - 1 if candidate else 0, input_bytes=sum(c['size_bytes'] for c in cs))

    def test_a_unit_without_joinable_seams_is_recorded_raw_without_any_transfer(self):
        with mock.patch.object(ke_archive, 'fetch', side_effect=AssertionError('fetched')):
            path = ke_archive.process(CJ, None, self.unit(3, candidate=False), 'rev')
        r = json.loads(path.read_text())
        self.assertEqual((r['status'], r['singletons'], r['staged_bytes']), ('raw', [100, 101, 102], 0))
        self.assertEqual(ke_archive.decided_ids() - set(), {100, 101, 102})

    def test_single_clips_are_never_uploaded(self):
        unit = self.unit(3)

        def split_all(cj, classifier, e5win, clips, paths):
            return [dict(idx=i, prev_clip_id=a['clip_id'], next_clip_id=b['clip_id'], join=False, refused_by='jump_disagreement')
                    for i, (a, b) in enumerate(zip(clips, clips[1:]))]
        with mock.patch.object(ke_archive, 'fetch', lambda c, p: Path(p).write_bytes(b'x')), \
                mock.patch.object(e5, 'decide', split_all), \
                mock.patch.object(ke_archive, 'still_eligible', lambda u: True), \
                mock.patch.object(worker, 'tools', lambda cj: TOOLS), \
                mock.patch.object(ke_archive, 'stage', side_effect=AssertionError('uploaded a single clip')):
            path = ke_archive.process(CJ, None, unit, 'rev')
        r = json.loads(path.read_text())
        self.assertEqual((r['status'], r['parts'], r['singletons']), ('staged', [], [100, 101, 102]))
        self.assertEqual(r['instrument'], json.loads(json.dumps(instruments.record(DROPLET))))

    def test_a_machine_that_is_no_registered_instrument_fetches_nothing(self):
        unit = self.unit(3)

        def unregistered(cj):
            raise worker.Failure(worker.UNREGISTERED)
        with mock.patch.object(ke_archive, 'fetch', side_effect=AssertionError('fetched')), \
                mock.patch.object(worker, 'tools', unregistered):
            with self.assertRaises(ke_archive.Halt):
                ke_archive.process(CJ, None, unit, 'rev')



class CanaryTests(unittest.TestCase):
    """Exact Sunny canary with synthetic bytes and no production calls."""

    def setUp(self):
        tmp = tempfile.TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        self.d = Path(tmp.name)
        (self.d / 'REVISION').write_text('rev\n')
        self.path = self.d / 'synthetic.mp4'
        self.path.write_bytes(b'canary synthetic bytes')
        self.ident = worker.file_identity(self.path)
        self.unit = self.make_unit('approved', 1, 2)
        self.raw = self.make_unit('raw', 0, 1)
        self.later = self.make_unit('later', 4, 2)
        self.raw_later = self.make_unit('raw-later', 6, 1)
        self.units = [self.raw, self.unit, self.later, self.raw_later]
        self.plan = mock.Mock(return_value=self.units)
        self.fetch = mock.Mock()
        self.head = mock.Mock(return_value=None)
        self.stage = mock.Mock(side_effect=self.stage_receipt)
        self.storage = mock.Mock(return_value=True)
        self.eligible = mock.Mock(return_value=True)
        self.tools = mock.Mock(return_value=dict(instruments.REGISTRY[instruments.Instrument.MAC_HOMEBREW_9_0_2_1]['fingerprint'],
                                                  instrument=instruments.Instrument.MAC_HOMEBREW_9_0_2_1.value,
                                                  ffmpeg_version='v', revision='rev'))
        self.build = mock.Mock(return_value=self.built(self.unit))
        self.args = self.arguments(self.unit)
        patches = [
            mock.patch.multiple(ke_archive, STATE=self.d, HALT=self.d/'HALT', OBJECTS=self.d/'journal',
                                RECEIPTS=self.d/'receipts', INDEX=self.d/'receipts/index.jsonl',
                                CLAIMED=str(self.d/'unit-*/engine-worklist.json'), LINEAGE=self.d/'lineage',
                                plan=self.plan, storage_ok=self.storage, fetch=self.fetch, still_eligible=self.eligible,
                                jelly_head=self.head, stage=self.stage,
                                raw_receipt=mock.Mock(side_effect=AssertionError('unrelated raw receipt')),
                                prewarm=mock.Mock(side_effect=AssertionError('prewarm'))),
            mock.patch.object(pins, 'ROOT', self.d), mock.patch.object(pins, 'mismatches', return_value=[]),
            mock.patch.object(pins, 'load', return_value=(CJ, RUNNER)),
            mock.patch.object(e5, 'Classifier', return_value=None),
            mock.patch.object(worker, 'tools', self.tools),
            mock.patch.object(worker, 'build_unit', self.build),
        ]
        for patch in patches:
            patch.start()
            self.addCleanup(patch.stop)

    def make_unit(self, name, first, n):
        cs = [dict(clip(i, i*60_000_000), recording_id=407) for i in range(first, first+n)]
        return dict(unit_id=name, recording_id=407, stream_id=1, timezone='UTC', local_hour=name,
                    clips=cs, candidate_seams=n-1, input_bytes=sum(c['size_bytes'] for c in cs))

    def arguments(self, unit, **extra):
        return argparse.Namespace(**(dict(worker=[], build_only=False, recordings=(407,), order=ke_archive.Order.GIVEN,
                                          units=1, canary_unit=unit['unit_id'],
                                          canary_unit_sha256=ke_archive.unit_sha256(unit)) | extra))

    def built(self, unit, verify=True):
        members = [c['clip_id'] for c in unit['clips']]
        return [], [members], [(members, str(self.path), {'ok': verify})], {}

    def stage_receipt(self, key, path, content_type):
        ident = worker.file_identity(path)
        return dict(key=key, sha256=ident['sha256'],
                    **r2.staged_identity(ident['size_bytes'], ident['sha256'], ident['md5']),
                    created=True, verified_by='Jelly HEAD + streamed full GET')

    def assert_no_receipt(self):
        self.assertFalse((self.d/'receipts/index.jsonl').exists())
        self.assertFalse(list((self.d/'receipts').rglob('*.json')))

    def journal_states(self):
        f = self.d/'journal'
        return [json.loads(line)['state'] for line in f.read_text().splitlines()] if f.exists() else []

    def test_digest_binds_every_ordered_source_and_unit_field_canonically(self):
        u = self.unit
        want = ke_archive.unit_sha256(u)
        reversed_keys = dict(reversed(list(u.items())))
        reversed_keys['clips'] = [dict(reversed(list(c.items()))) for c in u['clips']]
        self.assertEqual(ke_archive.unit_sha256(reversed_keys), want)
        for field, value in (('clip_id', 999), ('etag', 'other'), ('size_bytes', 42), ('sha256', 'f'*64),
                             ('start_us', 42), ('lease', 'other'), ('catalog_index', 99), ('object_key', 'other')):
            with self.subTest(field=field):
                changed = json.loads(json.dumps(u))
                changed['clips'][0][field] = value
                self.assertNotEqual(ke_archive.unit_sha256(changed), want)
        for field, value in (('unit_id', 'other'), ('local_hour', 'different'), ('candidate_seams', 0), ('input_bytes', 0)):
            self.assertNotEqual(ke_archive.unit_sha256(dict(u, **{field:value})), want)
        self.assertNotEqual(ke_archive.unit_sha256(dict(u, clips=u['clips'][::-1])), want)

    def test_plan_unit_exports_exact_canonical_digest_and_source_ids(self):
        with mock.patch.object(sys, 'stdout', io.StringIO()) as out:
            self.assertEqual(ke_archive.main(['plan', '--recordings', '407', '--unit', self.unit['unit_id']]), 0)
        self.assertEqual(json.loads(out.getvalue()), dict(unit_id='approved', unit_sha256=ke_archive.unit_sha256(self.unit),
                                                         clip_ids=[101, 102], unit=self.unit))
        with self.assertRaises(SystemExit):
            ke_archive.main(['plan', '--recordings', '407', '--unit', self.raw['unit_id']])

    def test_invalid_canary_arguments_fail_before_lock_plan_or_work(self):
        base = ['run', '--units', '1', '--recordings', '407']
        flags = ['--canary-unit', 'approved', '--canary-unit-sha256', 'a'*64]
        for args in (base+flags[:2], base+flags[2:], base+flags[:3]+['A'*64],
                     base+flags+['--worker','test'], base+flags+['--build-only'],
                     ['run','--units','2','--recordings','407']+flags,
                     ['run','--units','1','--recordings','407,401']+flags,
                     ['run','--units','1']+flags):
            with self.subTest(args=args), mock.patch.object(ke_archive, 'exclusive', side_effect=AssertionError('lock')):
                with self.assertRaises(SystemExit):
                    ke_archive.main(args)
        self.plan.assert_not_called()
        self.fetch.assert_not_called()

    def test_plan_mismatch_stops_before_fetch_receipt_prewarm_or_journal(self):
        changed_id = dict(self.unit, clips=[dict(self.unit['clips'][0], clip_id=999), self.unit['clips'][1]])
        changed_etag = dict(self.unit, clips=[dict(self.unit['clips'][0], etag='changed'), self.unit['clips'][1]])
        earlier = self.make_unit('earlier', 0, 2)
        for args, units in (
                (self.arguments(self.unit, canary_unit='other'), self.units),
                (self.arguments(self.unit, canary_unit_sha256='0'*64), self.units),
                (self.args, [earlier, self.unit]), (self.args, [changed_id]), (self.args, [changed_etag]),
                (self.args, [dict(self.unit, clips=self.unit['clips'][::-1])]),
                (self.args, [self.raw, self.raw_later])):
            with self.subTest(unit_ids=[u['unit_id'] for u in units]):
                self.plan.return_value = units
                with self.assertRaises(SystemExit) as e:
                    ke_archive.cmd_run(args)
                self.assertNotIn(ke_archive.unit_sha256(self.unit), str(e.exception))
        self.fetch.assert_not_called()
        self.stage.assert_not_called()
        self.head.assert_not_called()
        ke_archive.raw_receipt.assert_not_called()
        ke_archive.prewarm.assert_not_called()
        self.assertEqual(self.journal_states(), [])
        self.assert_no_receipt()
        self.assertFalse((self.d/'HALT').exists())

    def test_lock_held_during_replan_and_stage_and_halt_blocks_before_plan(self):
        def locked():
            with (self.d/'run.lock').open('a') as f:
                with self.assertRaises(BlockingIOError):
                    ke_archive.fcntl.flock(f, ke_archive.fcntl.LOCK_EX | ke_archive.fcntl.LOCK_NB)

        def plan(recordings):
            locked()
            return self.units

        def stage(*args):
            locked()
            return self.stage_receipt(*args)
        self.plan.side_effect = plan
        self.stage.side_effect = stage
        self.assertEqual(ke_archive.cmd_run(self.args), 0)
        self.assertEqual(self.plan.call_count, 1)
        self.assertEqual(self.stage.call_count, 2)

    def test_existing_halt_and_held_lock_refuse_before_plan(self):
        (self.d/'HALT').write_text('preserved incident')
        with self.assertRaises(SystemExit):
            ke_archive.cmd_run(self.args)
        self.plan.assert_not_called()
        # Test a separate temporary lock with HALT simulated absent; no live state.
        with mock.patch.object(ke_archive, 'HALT', self.d/'not-halted'), (self.d/'run.lock').open('a') as f:
            ke_archive.fcntl.flock(f, ke_archive.fcntl.LOCK_EX | ke_archive.fcntl.LOCK_NB)
            with self.assertRaises(SystemExit):
                ke_archive.cmd_run(self.args)
        self.plan.assert_not_called()
        self.assertEqual((self.d/'HALT').read_text(), 'preserved incident')

    def test_good_canary_only_runs_one_unit_no_raw_fanout_or_prewarm(self):
        with mock.patch.object(ke_archive.time, 'sleep', side_effect=AssertionError('warm sleep')):
            self.assertEqual(ke_archive.cmd_run(self.args), 0)
        self.assertEqual({x.args[0]['clip_id'] for x in self.fetch.call_args_list}, {101, 102})
        self.assertEqual(self.fetch.call_count, 2)
        self.build.assert_called_once()
        ke_archive.raw_receipt.assert_not_called()
        ke_archive.prewarm.assert_not_called()
        key = f'{r2.PREFIX}objects/{self.ident["sha256"]}.mp4'
        proof_key = f'{r2.PREFIX}proofs/{self.ident["sha256"]}.json'
        self.assertEqual(self.head.call_args_list, [mock.call(key), mock.call(proof_key)])
        self.assertEqual([c.args[0] for c in self.stage.call_args_list], [key, proof_key])
        self.assertEqual(self.journal_states(), ['putting', 'staged'])
        rows = ke_archive.index()
        self.assertEqual(len(rows), 1)
        self.assertEqual((rows[0]['unit_id'], rows[0]['clip_ids'], rows[0]['status']), ('approved', [101,102], 'staged'))
        receipt = json.loads(Path(rows[0]['receipt']).read_text())
        self.assertEqual(receipt['unit'], self.unit)
        self.assertTrue(receipt['parts'][0]['object']['created'])
        self.assertTrue(receipt['parts'][0]['proof']['created'])

    def test_non_mac_instrument_refused_before_work_and_rechecked_at_unit_start(self):
        self.tools.return_value = TOOLS
        with self.assertRaises(SystemExit):
            ke_archive.cmd_run(self.args)
        self.plan.assert_not_called()
        self.fetch.assert_not_called()
        mac = dict(instruments.REGISTRY[instruments.Instrument.MAC_HOMEBREW_9_0_2_1]['fingerprint'],
                   instrument=instruments.Instrument.MAC_HOMEBREW_9_0_2_1.value, revision='rev')
        self.tools.side_effect = [mac, TOOLS]
        self.assertEqual(ke_archive.cmd_run(self.args), 2)
        self.fetch.assert_not_called()
        self.assert_no_receipt()

    def test_existing_media_or_proof_preflight_halts_without_put_or_receipt(self):
        for kind in ('objects', 'proofs'):
            with self.subTest(kind=kind):
                self.head.side_effect = lambda key: {} if f'/{kind}/' in key else None
                with mock.patch.object(ke_archive, 'HALT', self.d/f'HALT-{kind}'):
                    self.assertEqual(ke_archive.cmd_run(self.args), 2)
                    self.assertTrue(ke_archive.HALT.exists())
                self.stage.assert_not_called()
                self.assertEqual(self.journal_states(), [])
                self.assert_no_receipt()

    def test_preflight_checks_all_parts_before_first_put(self):
        unit = self.make_unit('multi', 1, 4)
        self.plan.return_value = [unit]
        other = self.d/'synthetic-other.mp4'
        other.write_bytes(b'other synthetic bytes')
        groups = [[101,102], [103,104]]
        self.build.return_value = ([], groups, [(groups[0], str(self.path), {'ok':True}),
                                               (groups[1], str(other), {'ok':True})], {})
        sha = worker.file_identity(other)['sha256']
        self.head.side_effect = lambda key: {} if key.endswith(f'/proofs/{sha}.json') else None
        self.assertEqual(ke_archive.cmd_run(self.arguments(unit)), 2)
        self.assertEqual(self.head.call_count, 4)
        self.stage.assert_not_called()
        self.assertEqual(self.journal_states(), [])
        self.assert_no_receipt()

    def test_media_race_or_missing_created_flag_halts_before_proof_and_receipt(self):
        for missing in (False, True):
            with self.subTest(missing=missing):
                def stage(*args):
                    r = self.stage_receipt(*args)
                    if missing:
                        del r['created']
                    else:
                        r['created'] = False  # exact existing/PUT 412 result
                    return r
                self.stage.side_effect = stage
                self.stage.reset_mock()
                with (mock.patch.object(ke_archive, 'HALT', self.d/f'HALT-{missing}'),
                        mock.patch.object(ke_archive, 'OBJECTS', self.d/f'journal-{missing}')):
                    self.assertEqual(ke_archive.cmd_run(self.args), 2)
                    self.assertEqual([json.loads(l)['state'] for l in ke_archive.OBJECTS.read_text().splitlines()], ['putting'])
                    self.assertTrue(ke_archive.HALT.exists())
                self.stage.assert_called_once()
                self.assertIn('/objects/', self.stage.call_args.args[0])
                self.assert_no_receipt()

    def test_proof_race_halts_before_receipt(self):
        def stage(*args):
            r = self.stage_receipt(*args)
            if '/proofs/' in args[0]:
                r['created'] = False
            return r
        self.stage.side_effect = stage
        self.assertEqual(ke_archive.cmd_run(self.args), 2)
        self.assertEqual(self.stage.call_count, 2)
        self.assertEqual(self.journal_states(), ['putting', 'staged'])
        self.assert_no_receipt()
        self.assertTrue((self.d/'HALT').exists())

    def test_halt_appearing_mid_canary_stops_before_next_write(self):
        for kind in ('objects', 'proofs'):
            with (self.subTest(kind=kind), mock.patch.object(ke_archive, 'HALT', self.d/f'HALT-{kind}'),
                    mock.patch.object(ke_archive, 'OBJECTS', self.d/f'journal-{kind}')):
                def stage(*args):
                    r = self.stage_receipt(*args)
                    if f'/{kind}/' in args[0]:
                        ke_archive.HALT.write_text('operator stop\n')
                    return r
                self.stage.side_effect = stage
                self.stage.reset_mock()
                self.assertEqual(ke_archive.cmd_run(self.args), 2)
                self.assertEqual(self.stage.call_count, 1 if kind=='objects' else 2)
                self.assert_no_receipt()
                self.assertTrue(ke_archive.HALT.read_text().startswith('operator stop\n'))

    def test_source_refusal_or_invalid_or_empty_build_never_indexes(self):
        for fault in ('source', 'verification', 'empty', 'ineligible', 'oversize'):
            with self.subTest(fault=fault), mock.patch.object(ke_archive, 'STATE', self.d/f'lock-{fault}'):
                self.fetch.side_effect = ke_archive.Refused('source') if fault=='source' else None
                self.eligible.return_value = fault!='ineligible'
                self.build.return_value = ([], [[101],[102]], [], {}) if fault=='empty' else self.built(self.unit, fault!='verification')
                with mock.patch.object(worker, 'file_identity', return_value=dict(self.ident, size_bytes=r2.MAX_PUT+1)
                                       if fault=='oversize' else self.ident):
                    self.assertEqual(ke_archive.cmd_run(self.args), 1)
                self.stage.assert_not_called()
                self.head.assert_not_called()
                self.assertEqual(self.journal_states(), [])
                self.assert_no_receipt()
                self.assertFalse((self.d/'HALT').exists())

    def test_membership_or_duplicate_output_key_contradiction_halts_before_stage(self):
        unit = self.make_unit('multi', 1, 4)
        self.plan.return_value = [unit]
        groups = [[101,102], [103,104]]
        for fault in ('wrong_members', 'duplicate_key'):
            with self.subTest(fault=fault), mock.patch.object(ke_archive, 'HALT', self.d/f'HALT-{fault}'):
                parts = [(groups[0], str(self.path), {'ok':True}), (groups[1], str(self.path), {'ok':True})]
                if fault=='wrong_members':
                    parts[1] = ([103,999], str(self.path), {'ok':True})
                self.build.return_value = ([], groups, parts, {})
                self.assertEqual(ke_archive.cmd_run(self.arguments(unit)), 2)
                self.stage.assert_not_called()
                self.head.assert_not_called()
                self.assertEqual(self.journal_states(), [])
                self.assert_no_receipt()

    def test_transient_failure_stops_without_receipt_or_halt_at_each_stage(self):
        for fault in ('storage', 'fetch', 'head', 'media', 'proof'):
            with self.subTest(fault=fault), mock.patch.object(ke_archive, 'STATE', self.d/f'lock-{fault}'):
                self.storage.return_value = fault!='storage'
                self.fetch.side_effect = ke_archive.Transient('fetch') if fault=='fetch' else None
                self.head.side_effect = ke_archive.Transient('head') if fault=='head' else None

                def stage(*args):
                    if (fault=='media' and '/objects/' in args[0]) or (fault=='proof' and '/proofs/' in args[0]):
                        raise ke_archive.Transient('stage')
                    return self.stage_receipt(*args)
                self.stage.side_effect = stage
                with mock.patch.object(ke_archive, 'OBJECTS', self.d/f'journal-{fault}'):
                    self.assertEqual(ke_archive.cmd_run(self.args), 75)
                    states = ['putting'] if fault=='media' else ['putting','staged'] if fault=='proof' else []
                    f = ke_archive.OBJECTS
                    self.assertEqual([json.loads(l)['state'] for l in f.read_text().splitlines()] if f.exists() else [], states)
                self.assert_no_receipt()
                self.assertFalse((self.d/'HALT').exists())

    def test_default_finish_still_accepts_exact_existing_media_and_proof(self):
        part = dict(members=[101,102], verify={'ok':True}, path=str(self.path), **self.ident)
        self.stage.side_effect = lambda *args: dict(self.stage_receipt(*args), created=False)
        path = ke_archive.finish(self.unit, [], [[101,102]], [part],
                                 lambda p,k: self.stage(k,p['path'],'video/mp4'), 'rev', TOOLS, {})
        self.assertEqual(json.loads(path.read_text())['status'], 'staged')
        self.assertEqual(self.stage.call_count, 2)
        self.head.assert_not_called()


def ffmpeg(*args):
    subprocess.run([CJ.FFMPEG, '-v', 'error', '-nostdin', '-y', *args], check=True)


class ProofTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.dir = tempfile.mkdtemp()
        cls.clips = []
        for i in range(3):
            p = os.path.join(cls.dir, f'c{i}.mp4')
            ffmpeg('-f', 'lavfi', '-i', f'testsrc2=size=320x240:rate=25:duration=2', '-f', 'lavfi', '-i',
                   f'sine=frequency={300 + 100 * i}:sample_rate=48000:duration=2', '-c:v', 'libx264', '-x264-params', 'repeat-headers=1', '-g', '25',
                   '-pix_fmt', 'yuv420p', '-c:a', 'aac', '-shortest', p)
            cls.clips.append(p)

    def members(self, paths):
        return [dict(path=p, media=CJ.probe(p)) for p in paths]

    def build(self, paths, name):
        out = os.path.join(self.dir, name)
        proof.concat(CJ, paths, out, self.dir)
        return out

    def test_true_concat_passes_with_exactly_one_full_decode(self):
        out = self.build(self.clips, 'good.mp4')
        real = subprocess.run
        decodes = []

        def counting(cmd, *a, **k):
            if cmd[0] == CJ.FFMPEG and '-i' in cmd and 'concat' not in cmd:
                decodes.append(cmd)
            return real(cmd, *a, **k)
        with mock.patch.object(subprocess, 'run', counting):
            v = proof.verify(CJ, out, self.members(self.clips))
        self.assertTrue(v['ok'], v['problems'])
        self.assertEqual(len(decodes), 1)
        self.assertTrue(v['payload_chain_matches'] and v['timing_matches'] and v['full_decode_ok'])

    def test_a_dropped_member_or_reordered_members_fail_the_payload_chain(self):
        dropped = self.build([self.clips[0], self.clips[2]], 'dropped.mp4')
        v = proof.verify(CJ, dropped, self.members(self.clips))
        self.assertFalse(v['ok'])
        self.assertFalse(v['payload_chain_matches'])
        swapped = self.build([self.clips[1], self.clips[0]], 'swapped.mp4')
        v = proof.verify(CJ, swapped, self.members(self.clips[:2]))
        self.assertFalse(v['payload_chain_matches'])

    def test_a_shifted_member_fails_timing(self):
        member_pk = [proof.packets(CJ, p) for p in self.clips]
        out_pk = proof.packets(CJ, self.build(self.clips, 'timing.mp4'))
        durations = [CJ.probe(p).duration_s for p in self.clips]
        delayed = []
        self.assertEqual(proof.timing_problems(CJ, out_pk, member_pk, durations, 0.04, delayed), [])
        self.assertTrue(all(i > 0 and j == 0 and 0 < d < 0.0214 for i, j, d in delayed), delayed)
        late = {t: list(v) for t, v in out_pk.items()}
        k = len(member_pk[0]['video']) + 3
        late['video'][k] = (late['video'][k][0] + 0.02,) + late['video'][k][1:]
        self.assertTrue(proof.timing_problems(CJ, late, member_pk, durations, 0.04))


class FakeR2(http.server.BaseHTTPRequestHandler):
    store = {}
    puts = []
    ranges = []
    replies = []

    def log_message(self, *a):
        pass

    def key(self):
        return urllib.parse.unquote(self.path.split('?')[0][len('/stoarama/'):])

    def authorized(self) -> bool:
        """Header auth (the relay) or a SigV4 query signature over exactly the headers it names."""
        path, _, qs = self.path.partition('?')
        q = dict(urllib.parse.parse_qsl(qs, keep_blank_values=True))
        if 'X-Amz-Signature' not in q:
            return self.headers['authorization'].startswith('AWS4-HMAC-SHA256 Credential=AK/')
        sig = q.pop('X-Amz-Signature')
        signed = {k: (self.headers.get(k) or '').strip() for k in q['X-Amz-SignedHeaders'].split(';')}
        _, want = r2.signature(self.command, path, q, signed, r2.UNSIGNED, 'SK', 'auto', q['X-Amz-Date'])
        return want == sig

    def refuse(self, status):
        self.send_response(status)
        self.end_headers()

    def do_HEAD(self):
        if not self.authorized():
            return self.refuse(403)
        obj = self.store.get(self.key())
        if not obj:
            self.send_response(404)
            self.end_headers()
            return
        self.send_response(200)
        for h, v in obj['headers'].items():
            self.send_header(h, v)
        self.send_header('Content-Length', str(len(obj['body'])))
        self.end_headers()

    def do_GET(self):
        if not self.authorized():
            return self.refuse(403)
        obj = self.store.get(self.key())
        if not obj or self.headers.get('if-match', obj['headers']['ETag']) != obj['headers']['ETag']:
            self.send_response(404 if not obj else 412)
            self.end_headers()
            return
        rng = self.headers.get('range')
        # Record the request before responding: a client may reject headers
        # and close without reading anything, before the server writes its body.
        self.ranges.append(rng)
        start = int(rng.removeprefix('bytes=').rstrip('-')) if rng else 0
        body = obj['body'][start:]
        # Faults are response-only: the stored object and its signed guard stay intact.
        status = 206 if rng else 200
        headers = {'ETag': obj['headers']['ETag'], 'Content-Length': str(len(body))}
        if rng:
            headers['Content-Range'] = f'bytes {start}-{len(obj["body"]) - 1}/{len(obj["body"])}'
        fault = self.replies.pop(0) if self.replies else {}
        if fault.get('malformed'):
            self.wfile.write(b'not an HTTP response\r\n\r\n')
            self.close_connection = True
            return
        if fault:
            status = fault.get('status', status)
            headers.update(fault.get('headers', {}))
            body = fault.get('body', body)
        cuts = obj.setdefault('cuts', [])  # select this response before a client can reject its headers
        body = body[:cuts.pop(0)] if cuts else body
        self.send_response(status)
        for name, value in headers.items():
            if value is not None:
                self.send_header(name, value)
        if fault.get('malformed_header'):
            self._headers_buffer.append(b'not a valid header\r\n')
        self.end_headers()
        self.wfile.write(body)
        if fault.get('reset'):
            # TCP RST, not an orderly HTTP-body EOF.
            self.connection.setsockopt(socket.SOL_SOCKET, socket.SO_LINGER, struct.pack('ii', 1, 0))
        self.close_connection = True

    def do_PUT(self):
        body = self.rfile.read(int(self.headers['content-length']))
        if len(body) != int(self.headers['content-length']):
            return  # the client abandoned the body: nothing is stored
        self.puts.append(dict(self.headers))
        if not self.authorized():
            return self.refuse(403)
        if self.key() in self.store and self.headers.get('if-none-match') == '*':
            return self.refuse(412)
        if base64.b64encode(hashlib.sha256(body).digest()).decode() != self.headers['x-amz-checksum-sha256']:
            return self.refuse(400)
        self.store[self.key()] = dict(body=body, headers={
            'ETag': '"%s"' % hashlib.md5(body).hexdigest(),
            'x-amz-checksum-sha256': self.headers['x-amz-checksum-sha256'],
            'x-amz-meta-sha256': self.headers['x-amz-meta-sha256']})
        self.send_response(200)
        self.end_headers()


class R2Tests(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.server = http.server.ThreadingHTTPServer(('127.0.0.1', 0), FakeR2)
        threading.Thread(target=cls.server.serve_forever, daemon=True).start()
        cls.client = r2.Client(f'http://127.0.0.1:{cls.server.server_port}', 'AK', 'SK')

    @classmethod
    def tearDownClass(cls):
        cls.server.shutdown()

    def setUp(self):
        FakeR2.store.clear()
        FakeR2.puts.clear()
        FakeR2.ranges.clear()

    def put(self, body, key=None):
        sha = hashlib.sha256(body).hexdigest()
        key = key or f'{r2.PREFIX}objects/{sha}.mp4'
        return self.client.put_create_only(key, len(body), sha, hashlib.md5(body).hexdigest(), 'video/mp4', io.BytesIO(body))

    def test_aws_sigv4_reference_vector(self):
        h = r2.sign('GET', 'examplebucket.s3.amazonaws.com', '/test.txt', {},
                    {'range': 'bytes=0-9', 'x-amz-content-sha256': hashlib.sha256(b'').hexdigest()},
                    'AKIAIOSFODNN7EXAMPLE', 'wJalrXUtnFEMI/K7MDENG/bPxRfiCYEXAMPLEKEY', 'us-east-1',
                    datetime.datetime(2013, 5, 24, tzinfo=datetime.timezone.utc))
        self.assertTrue(h['authorization'].endswith(
            'Signature=f0e8bdb87c964420e857bd35b5d6ed310bd44f0170aba48dd91039c6036bdb41'), h['authorization'])

    def test_streamed_create_only_put_then_full_readback(self):
        body = os.urandom(3 * r2.CHUNK + 17)
        got = self.put(body)
        self.assertTrue(got['created'])
        self.assertEqual((got['size_bytes'], got['sha256']), (len(body), hashlib.sha256(body).hexdigest()))
        put = FakeR2.puts[0]
        self.assertEqual(put['if-none-match'], '*')
        self.assertEqual(put['content-length'], str(len(body)))
        self.assertNotIn('transfer-encoding', {k.lower() for k in put})

    def test_an_identical_existing_object_is_reused_and_never_rewritten(self):
        body = b'part'
        self.put(body)
        again = self.put(body)
        self.assertFalse(again['created'])
        self.assertEqual(len(FakeR2.puts), 1)

    def test_an_existing_object_with_other_bytes_refuses(self):
        body = b'part'
        sha = hashlib.sha256(body).hexdigest()
        FakeR2.store[f'{r2.PREFIX}objects/{sha}.mp4'] = dict(body=b'other', headers={
            'ETag': '"%s"' % hashlib.md5(b'other').hexdigest(), 'x-amz-checksum-sha256': 'x', 'x-amz-meta-sha256': 'x'})
        with self.assertRaises(r2.StageContradiction):
            self.put(body)
        self.assertEqual(FakeR2.puts, [])

    def test_writes_outside_the_staging_prefix_or_misnamed_refuse(self):
        with self.assertRaises(r2.StageContradiction):
            self.put(b'x', key='managed/acct-47/raw.mp4')
        with self.assertRaises(r2.StageContradiction):
            self.put(b'x', key=f'{r2.PREFIX}objects/{"0" * 64}.mp4')
        self.assertEqual(FakeR2.puts, [])

    def test_a_short_stream_is_not_accepted(self):
        body = b'abcdef'
        sha = hashlib.sha256(body).hexdigest()
        with self.assertRaises(Exception):
            self.client.put_create_only(f'{r2.PREFIX}objects/{sha}.mp4', len(body), sha,
                                        hashlib.md5(body).hexdigest(), 'video/mp4', io.BytesIO(body[:3]))
        self.assertNotIn(f'{r2.PREFIX}objects/{sha}.mp4', FakeR2.store)

    def stored(self, body, key=None):
        sha, md5 = hashlib.sha256(body).hexdigest(), hashlib.md5(body).hexdigest()
        key = key or f'{r2.PREFIX}objects/{sha}.mp4'
        want = r2.staged_identity(len(body), sha, md5)
        FakeR2.store[key] = dict(body=body, headers={'ETag': f'"{md5}"', 'x-amz-checksum-sha256': want['checksum_sha256'],
                                                   'x-amz-meta-sha256': sha})
        return key, want

    def test_each_initial_head_identity_mismatch_is_a_contradiction_without_put_or_get(self):
        body = b'part'
        for name, wrong in [('ETag', '"' + '0' * 32 + '"'), ('x-amz-checksum-sha256', 'wrong'),
                            ('x-amz-meta-sha256', 'wrong'), ('body', b'longer')]:
            with self.subTest(name=name):
                key, _ = self.stored(body)
                if name == 'body':
                    FakeR2.store[key]['body'] = wrong
                else:
                    FakeR2.store[key]['headers'][name] = wrong
                with self.assertRaises(r2.StageContradiction):
                    self.put(body)
                self.assertEqual((FakeR2.puts, FakeR2.ranges), ([], []))

    def test_short_readback_is_transport_but_full_wrong_bytes_halt_and_neither_repeats_get(self):
        body = b'part bytes'
        key, _ = self.stored(body)
        FakeR2.store[key]['cuts'] = [3]
        with self.assertRaises(RuntimeError) as e:
            self.put(body)
        self.assertNotIsInstance(e.exception, r2.StageContradiction)
        self.assertEqual((FakeR2.puts, FakeR2.ranges), ([], [None]))
        FakeR2.ranges.clear()
        # Exact declared length, ETag and HEAD metadata, but wrong full-body SHA.
        FakeR2.store[key]['body'] = b'x' * len(body)
        with self.assertRaisesRegex(r2.StageContradiction, 'full read-back SHA-256 differs'):
            self.put(body)
        self.assertEqual((FakeR2.puts, FakeR2.ranges), ([], [None]))

    def test_precondition_race_reuses_only_verified_existing_bytes(self):
        body = b'part'
        key, expected = self.stored(body)
        # The initial HEAD missed an object created just before our one guarded PUT.
        with mock.patch.object(self.client, 'head', side_effect=[None, expected, expected]):
            result = self.put(body)
        self.assertFalse(result['created'])
        self.assertEqual((len(FakeR2.puts), FakeR2.ranges), (1, [None]))
        self.assertEqual(FakeR2.puts[0]['if-none-match'], '*')
        self.assertEqual(FakeR2.store[key]['body'], body)

    def test_readback_status_shape_and_identity_fail_without_retry(self):
        body = b'part'
        key, expected = self.stored(body)
        real = self.client.request
        for status, headers, exc in (
                (200, {'Content-Length': '3'}, r2.StageContradiction),
                (200, {'Content-Length': '5'}, r2.StageContradiction),
                (200, {'ETag': '"' + '0'*32 + '"'}, r2.StageContradiction),
                (200, {'Content-Range': 'bytes 0-3/4'}, r2.StageContradiction),
                (200, {'Transfer-Encoding': 'chunked'}, r2.StageContradiction),
                (200, {'x-amz-checksum-sha256': 'wrong'}, r2.StageContradiction),
                (200, {'x-amz-meta-sha256': 'wrong'}, r2.StageContradiction),
                (404, {}, r2.StageContradiction), (412, {}, r2.StageContradiction),
                (403, {}, r2.StageContradiction), (503, {}, RuntimeError)):
            with self.subTest(status=status, headers=headers):
                requests = []

                def request(method, key, **kwargs):
                    requests.append(method)
                    r = real(method, key, **kwargs)
                    if method == 'GET':
                        r.status = status
                        for name, value in headers.items():
                            if name in r.headers:
                                r.headers.replace_header(name, value)
                            else:
                                r.headers[name] = value
                    return r
                with mock.patch.object(self.client, 'request', request), self.assertRaises(exc) as e:
                    self.put(body)
                self.assertIs(type(e.exception), exc)
                self.assertEqual(requests, ['HEAD', 'GET'])
                self.assertEqual(FakeR2.puts, [])

    def test_post_readback_head_must_still_match_every_field_or_be_present(self):
        body = b'part'
        key, expected = self.stored(body)
        for changed in (None, dict(expected, size_bytes=5), dict(expected, etag='0'*32),
                        dict(expected, checksum_sha256='wrong'), dict(expected, metadata_sha256='wrong')):
            with self.subTest(changed=changed), mock.patch.object(self.client, 'head', side_effect=[expected, changed]):
                with self.assertRaises(r2.StageContradiction):
                    self.put(body)
        self.assertEqual(FakeR2.puts, [])
        self.assertEqual(FakeR2.ranges, [None] * 5)

    def test_proof_collision_halts_without_replacing_or_reading_it(self):
        key = f'{r2.PREFIX}proofs/{"a"*64}.json'
        self.stored(b'{"old":true}', key)
        with self.assertRaises(r2.StageContradiction):
            self.client.put_create_only(key, len(b'{"new":true}'), hashlib.sha256(b'{"new":true}').hexdigest(),
                                        hashlib.md5(b'{"new":true}').hexdigest(), 'application/json',
                                        io.BytesIO(b'{"new":true}'))
        self.assertEqual(FakeR2.store[key]['body'], b'{"old":true}')
        self.assertEqual((FakeR2.puts, FakeR2.ranges), ([], []))

    def test_full_wrong_put_stream_is_contradiction_even_if_connection_drops_after_reading_it(self):
        body = b'part'
        sha, md5 = hashlib.sha256(body).hexdigest(), hashlib.md5(body).hexdigest()
        key = f'{r2.PREFIX}objects/{sha}.mp4'
        with self.assertRaises(r2.StageContradiction):
            self.client.put_create_only(key, len(body), sha, md5, 'video/mp4', io.BytesIO(b'wrong'[:len(body)]))
        self.assertNotIn(key, FakeR2.store)
        self.assertEqual(len(FakeR2.puts), 1)

        def drop(method, key, **kwargs):
            if method == 'HEAD':
                return None
            kwargs['body'].read()
            raise OSError('reset')
        with mock.patch.object(self.client, 'head', return_value=None), mock.patch.object(self.client, 'staged_request', drop):
            with self.assertRaises(r2.StageContradiction):
                self.client.put_create_only(key, len(body), sha, md5, 'video/mp4', io.BytesIO(b'xxxx'))
            with self.assertRaises(OSError):
                self.client.put_create_only(key, len(body), sha, md5, 'video/mp4', io.BytesIO(body))

    def test_cli_reports_typed_exit_for_put_and_head_but_not_transport(self):
        body = b'part'
        key, expected = self.stored(body)
        FakeR2.store[key]['headers']['x-amz-checksum-sha256'] = 'wrong'
        argv = ['put', key, str(len(body)), expected['metadata_sha256'], expected['etag'], 'video/mp4']
        with (mock.patch.object(r2.Client, 'from_env', return_value=self.client),
                mock.patch.object(sys, 'stdin', io.TextIOWrapper(io.BytesIO(body))),
                mock.patch.object(sys, 'stdout', io.StringIO()) as out, mock.patch.object(sys, 'stderr', io.StringIO()) as err):
            self.assertEqual(r2.main(argv), r2.EXIT_CONTRADICTION)
            self.assertEqual(out.getvalue(), '')
            self.assertIn('checksum_sha256', err.getvalue())
            FakeR2.store[key]['headers']['ETag'] = 'malformed'
            self.assertEqual(r2.main(['head', key]), r2.EXIT_CONTRADICTION)
            with mock.patch.object(self.client, 'head', side_effect=OSError('reset')):
                with self.assertRaises(OSError):
                    r2.main(['head', key])

    def test_no_delete_exists(self):
        for name in ('r2.py', 'ke_archive.py'):
            self.assertNotIn('DELETE', (Path(__file__).parent / name).read_text())



class PresignTests(unittest.TestCase):
    def test_aws_sigv4_presigned_reference_vector(self):
        q = r2.presign('GET', 'examplebucket.s3.amazonaws.com', '/test.txt', {}, 'AKIAIOSFODNN7EXAMPLE',
                       'wJalrXUtnFEMI/K7MDENG/bPxRfiCYEXAMPLEKEY', 'us-east-1',
                       datetime.datetime(2013, 5, 24, tzinfo=datetime.timezone.utc), 86400)
        self.assertTrue(q.endswith('X-Amz-Signature=aeeed9bbccd4d02ee5c0109b86d86835f995330da4c265957d157751f604d404'), q)

    def test_capabilities_refuse_what_this_pipeline_may_not_do(self):
        c = r2.Client('http://127.0.0.1:9', 'AK', 'SK')
        sha = 'a' * 64
        ok = dict(op='create', key=f'{r2.PREFIX}objects/{sha}.mp4', size=10, sha256=sha, content_type='video/mp4')
        self.assertEqual(r2.capability(c, ok, 600)['headers']['if-none-match'], '*')
        for bad in (dict(ok, key=f'joined/other/objects/{sha}.mp4'), dict(ok, key=f'{r2.PREFIX}objects/{"b" * 64}.mp4'),
                    dict(ok, size=r2.MAX_PUT + 1), dict(ok, size=0), dict(op='readback', key='raw/clip.mp4', etag='e'),
                    dict(op='delete', key=ok['key'])):
            with self.assertRaises(SystemExit, msg=bad):
                r2.capability(c, bad, 600)
        with self.assertRaises(SystemExit):
            r2.capability(c, ok, r2.MAX_PRESIGN_S + 1)


class ResettableHTTPServer(http.server.ThreadingHTTPServer):
    def shutdown_request(self, request):
        # SO_LINGER(1, 0) is deliberate in the RST fixture; bypass the normal
        # TCPServer graceful shutdown so closing the socket really sends RST.
        if struct.unpack('ii', request.getsockopt(socket.SOL_SOCKET, socket.SO_LINGER, 8)) == (1, 0):
            self.close_request(request)
            return
        super().shutdown_request(request)


class WorkerTests(unittest.TestCase):
    """The credential-less worker against a fake R2 that checks query signatures and body checksums."""

    @classmethod
    def setUpClass(cls):
        cls.server = ResettableHTTPServer(('127.0.0.1', 0), FakeR2)
        threading.Thread(target=cls.server.serve_forever, daemon=True).start()
        cls.client = r2.Client(f'http://127.0.0.1:{cls.server.server_port}', 'AK', 'SK')

    @classmethod
    def tearDownClass(cls):
        cls.server.shutdown()

    def setUp(self):
        FakeR2.store.clear()
        FakeR2.puts.clear()
        FakeR2.ranges.clear()
        FakeR2.replies.clear()
        self.work = Path(tempfile.mkdtemp())
        for name, path in (('WORK', self.work), ('LOCKS', self.work / 'locks')):
            p = mock.patch.object(worker, name, path)
            p.start()
            self.addCleanup(p.stop)

    def cap(self, **r):
        return r2.capability(self.client, r, 600)

    def part(self, body):
        (self.work / 'u').mkdir(exist_ok=True)
        (self.work / 'u' / 'part-1.mp4').write_bytes(body)
        sha, md5 = hashlib.sha256(body).hexdigest(), hashlib.md5(body).hexdigest()
        key = f'{r2.PREFIX}objects/{sha}.mp4'
        return key, sha, md5, dict(file='part-1.mp4', size_bytes=len(body), sha256=sha,
                                   create=self.cap(op='create', key=key, size=len(body), sha256=sha, content_type='video/mp4'),
                                   readback=self.cap(op='readback', key=key, etag=md5))

    def guard_req(self, fresh, fixed, fixed_key, create_fixed):
        fresh_key = f'{r2.PREFIX}guard-probe/{hashlib.sha256(fresh).hexdigest()}.bin'
        md5 = hashlib.md5(fixed).hexdigest()
        create = lambda b, k: self.cap(op='create', key=k, size=64, sha256=hashlib.sha256(b).hexdigest(),
                                       content_type='application/octet-stream')
        return fresh_key, dict(fresh_hex=fresh.hex(), fresh_create=create(fresh, fresh_key), fixed_hex=fixed.hex(),
                               fixed_create=create(fixed, fixed_key), create_fixed=create_fixed,
                               fixed_stale=self.cap(op='readback', key=fixed_key, etag='0' * 32),
                               fixed_readback=self.cap(op='readback', key=fixed_key, etag=md5))

    def test_guard_proof_touches_only_64_byte_probes_and_stores_one_object_ever(self):
        fixed = os.urandom(64)
        fixed_key = f'{r2.PREFIX}guard-probe/{hashlib.sha256(fixed).hexdigest()}.bin'
        fresh_key, req = self.guard_req(os.urandom(64), fixed, fixed_key, True)
        g = worker.cmd_guard(req)
        self.assertEqual(g['guards'], dict(probe_wrong_bytes=400, missing_if_none_match=403, create_fixed=200,
                                           second_put=412, stale_if_match=412))
        self.assertEqual(g['readback']['sha256'], hashlib.sha256(fixed).hexdigest())
        for _ in range(2):  # every later run: the same refusals, nothing new stored
            fresh_key, req = self.guard_req(os.urandom(64), fixed, fixed_key, False)
            self.assertEqual(worker.cmd_guard(req)['guards'], dict(probe_wrong_bytes=400, missing_if_none_match=403,
                                                                  second_put=412, stale_if_match=412))
        self.assertEqual(set(FakeR2.store), {fixed_key})
        self.assertTrue(all(len(b) == 64 for b in (o['body'] for o in FakeR2.store.values())))

    def test_a_second_stage_of_the_same_bytes_is_refused_by_r2_and_still_verified(self):
        key, sha, md5, part = self.part(b'part bytes')
        first = worker.cmd_stage(dict(unit_id='u', parts=[part]))['staged'][0]
        again = worker.cmd_stage(dict(unit_id='u', parts=[part]))['staged'][0]
        self.assertEqual((first['created'], again['created']), (True, False))
        self.assertEqual(len(FakeR2.store), 1)

    def stage_faults(self, body, cuts=(), replies=()):
        key, sha, md5, part = self.part(body)
        real_put = worker.put

        def put(*a, **kw):
            status = real_put(*a, **kw)
            FakeR2.store[key]['cuts'] = list(cuts)
            FakeR2.replies[:] = replies
            return status
        FakeR2.puts.clear()
        FakeR2.ranges.clear()
        with mock.patch.object(worker, 'put', put):
            text = self.reply('stage', dict(unit_id='u', parts=[part]))
        self.assertEqual(len(FakeR2.puts), 1, text)
        self.assertNotIn('X-Amz-', text)
        self.assertNotIn('http://', text)
        return json.loads(text)

    def test_stage_resumes_a_correctly_declared_short_get_without_another_put(self):
        body = bytes(range(256)) * 40
        reply = self.stage_faults(body, cuts=[4000, 3000])
        stage = reply['staged'][0]
        self.assertTrue(stage['created'])
        self.assertEqual(stage['readback'], dict(size_bytes=len(body), sha256=hashlib.sha256(body).hexdigest(),
                                                etag=hashlib.md5(body).hexdigest()))
        self.assertEqual(FakeR2.ranges, [None, 'bytes=4000-', 'bytes=7000-'])
        info = stage['readback_retries']
        self.assertEqual(info['put_status'], 200)
        self.assertEqual([(a['status'], a['declared_bytes'], a['response_bytes'], a['received_bytes']) for a in info['attempts']],
                         [(200, len(body), 4000, 4000), (206, len(body)-4000, 3000, 7000),
                          (206, len(body)-7000, len(body)-7000, len(body))])
        self.assertEqual(info['attempts'][-1]['outcome'], 'readback_verified')
        self.assertEqual(info['attempts'][1]['received_sha256'], hashlib.sha256(body[:7000]).hexdigest())
        # Same immutable object: the only new PUT is refused, verified GET still succeeds.
        again = self.stage_faults(body, cuts=[1000])
        self.assertFalse(again['staged'][0]['created'])
        self.assertEqual(again['staged'][0]['readback_retries']['put_status'], 412)
        self.assertEqual(FakeR2.ranges, [None, 'bytes=1000-'])

    def test_stage_short_read_followed_by_tcp_reset_still_requires_exact_digest(self):
        body = b'x' * 4096
        reply = self.stage_faults(body, cuts=[100], replies=[dict(reset=True)])
        self.assertEqual(reply['staged'][0]['readback']['sha256'], hashlib.sha256(body).hexdigest())
        self.assertEqual(len(FakeR2.ranges), 2)
        self.assertIn(FakeR2.ranges[1], (None, 'bytes=100-'))

    @unittest.skipUnless(shutil.which('openssl'), 'ephemeral loopback TLS certificate requires openssl')
    def test_stage_resumes_ragged_tls_eof_under_the_same_conditional_get(self):
        with tempfile.TemporaryDirectory() as tmp:
            cert, key = str(Path(tmp) / 'cert.pem'), str(Path(tmp) / 'key.pem')
            subprocess.run(['openssl', 'req', '-x509', '-newkey', 'rsa:2048', '-nodes', '-days', '1',
                            '-subj', '/CN=localhost', '-addext', 'subjectAltName=IP:127.0.0.1',
                            '-keyout', key, '-out', cert],
                           check=True, stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)
            context = ssl.SSLContext(ssl.PROTOCOL_TLS_SERVER)
            context.load_cert_chain(cert, key)
            with http.server.ThreadingHTTPServer(('127.0.0.1', 0), FakeR2) as server:
                server.socket = context.wrap_socket(server.socket, server_side=True)
                thread = threading.Thread(target=server.serve_forever, daemon=True)
                thread.start()
                try:
                    tls_client = r2.Client(f'https://127.0.0.1:{server.server_port}', 'AK', 'SK')
                    # Trust our ephemeral certificate with the real worker TLS verification.
                    with mock.patch.object(self, 'client', tls_client), mock.patch.dict(os.environ, SSL_CERT_FILE=cert):
                        body = b'x' * 4096
                        result = self.stage_faults(body, cuts=[100])
                    self.assertEqual(result['staged'][0]['readback']['sha256'], hashlib.sha256(body).hexdigest())
                    self.assertEqual(FakeR2.ranges, [None, 'bytes=100-'])
                finally:
                    server.shutdown()
                    thread.join()

    def test_stage_short_get_exhaustion_is_transient_with_exact_observations(self):
        body = b'x' * 4096
        r = self.stage_faults(body, cuts=[100] * worker.READBACK_ATTEMPTS)
        self.assertEqual(r['failure'], 'readback_incomplete')
        self.assertNotIn('staged', r)
        self.assertEqual(FakeR2.ranges, [None, 'bytes=100-', 'bytes=200-'])
        info = r['readback_failure']
        self.assertEqual(info['put_status'], 200)
        self.assertEqual(len(info['attempts']), 3)
        last = info['attempts'][-1]
        self.assertEqual(last, dict(attempt=3, status=206, declared_bytes=3896,
                                    response_etag=hashlib.md5(body).hexdigest(), response_bytes=100,
                                    response_sha256=hashlib.sha256(body[:100]).hexdigest(), received_bytes=300,
                                    received_sha256=hashlib.sha256(body[:300]).hexdigest(), outcome='readback_incomplete'))

    def test_stage_rejects_wrong_full_body_and_wrong_response_shape_without_retry(self):
        body = b'x' * 4096
        faults = [
            dict(body=b'y' * len(body)), dict(headers={'Content-Length': '4095'}),
            dict(headers={'Content-Length': '4097'}), dict(headers={'Content-Length': None}),
            dict(headers={'ETag': '"00000000000000000000000000000000"'}),
            dict(headers={'ETag': None}), dict(headers={'ETag': 'https://example.invalid/?X-Amz-Signature=secret'}),
            dict(headers={'Transfer-Encoding': 'chunked'}), dict(headers={'Content-Range': 'bytes 0-4095/4096'}),
        ]
        for fault in faults:
            with self.subTest(fault=fault):
                r = self.stage_faults(body, replies=[fault])
                self.assertEqual(r['failure'], 'readback_mismatch')
                self.assertEqual(len(r['readback_failure']['attempts']), 1)
                self.assertEqual(FakeR2.ranges, [None])
        r = self.stage_faults(body, replies=[dict(body=b'y' * len(body))])
        self.assertEqual(r['readback_failure']['attempts'][0]['received_sha256'], hashlib.sha256(b'y' * len(body)).hexdigest())

    def test_stage_refuses_wrong_range_response_and_http_errors_without_retry(self):
        body = b'x' * 4096
        for fault, code in [
            (dict(status=200), 'readback_mismatch'),
            (dict(headers={'Content-Range': 'bytes 0-3995/4096'}), 'readback_mismatch'),
            (dict(headers={'Content-Range': 'bytes 100-4095/4097'}), 'readback_mismatch'),
            (dict(status=412), 'readback_http_412'),
            (dict(status=403), 'readback_http_403'),
            (dict(status=503), 'readback_http_503'),
        ]:
            with self.subTest(fault=fault):
                r = self.stage_faults(body, cuts=[100], replies=[{}, fault])
                self.assertEqual(r['failure'], code)
                self.assertEqual(len(r['readback_failure']['attempts']), 2)
                self.assertEqual(FakeR2.ranges, [None, 'bytes=100-'])
                self.assertEqual(r['readback_failure']['attempts'][-1]['received_bytes'], 100)

    def test_stage_rejects_optional_checksum_or_metadata_contradictions_even_on_resume(self):
        body = b'x' * 4096
        sha = hashlib.sha256(body).hexdigest()
        expected = {'x-amz-checksum-sha256': base64.b64encode(bytes.fromhex(sha)).decode(),
                    'x-amz-meta-sha256': sha}
        good = dict(headers=expected)
        result = self.stage_faults(body, cuts=[100], replies=[good, good])
        self.assertEqual(result['staged'][0]['readback']['sha256'], sha)
        self.assertEqual(FakeR2.ranges, [None, 'bytes=100-'])
        for header in expected:
            for resumed in (False, True):
                with self.subTest(header=header, resumed=resumed):
                    bad = dict(headers=dict(expected, **{header: 'https://example.invalid/?X-Amz-Signature=redact'}))
                    r = self.stage_faults(body, cuts=[100] if resumed else [], replies=[good, bad] if resumed else [bad])
                    self.assertEqual(r['failure'], 'readback_mismatch')
                    info = r['readback_failure']
                    self.assertEqual(info['reason'], f'{header}_contradiction')
                    self.assertEqual(len(info['attempts']), 2 if resumed else 1)
                    self.assertEqual(info['attempts'][-1]['response_bytes'], 0)
                    self.assertEqual(FakeR2.ranges, [None, 'bytes=100-'] if resumed else [None])
                    self.assertNotIn('example.invalid', json.dumps(r))

    def test_stage_malformed_http_response_is_a_contradiction_not_a_retry(self):
        for fault in (dict(malformed=True), dict(malformed_header=True)):
            with self.subTest(fault=fault):
                r = self.stage_faults(b'x' * 4096, cuts=[100], replies=[fault])
                self.assertEqual(r['failure'], 'readback_mismatch')
                self.assertEqual(r['readback_failure']['reason'], 'malformed_http_response')
                self.assertEqual(len(r['readback_failure']['attempts']), 1)
                self.assertEqual(FakeR2.ranges, [None])

    def test_stage_does_not_get_after_the_capability_deadline(self):
        key, sha, md5, part = self.part(b'part bytes')
        with mock.patch.object(worker, 'readback_deadline', return_value=0.0):
            r = json.loads(self.reply('stage', dict(unit_id='u', parts=[part])))
        self.assertEqual(r['failure'], 'readback_network')
        self.assertEqual(r['readback_failure'], dict(attempts=[], reason='capability_expired', put_status=200))
        self.assertEqual((len(FakeR2.puts), FakeR2.ranges), (1, []))

    def test_stage_does_not_start_a_retry_after_first_get_consumes_capability_lifetime(self):
        key, sha, md5, part = self.part(b'x' * 4096)
        called = []
        real = worker.send
        clock = mock.Mock()
        clock.monotonic.return_value = 0
        clock.time.return_value = 0

        def send(cap, *a, **kw):
            r = real(cap, *a, **kw)
            if cap['method'] == 'PUT':
                FakeR2.store[key]['cuts'] = [100]
            else:
                called.append(cap['method'])
                clock.monotonic.return_value = 100
            return r
        with (mock.patch.object(worker, 'readback_deadline', return_value=100),
                mock.patch.object(worker, 'time', clock), mock.patch.object(worker, 'send', send)):
            r = json.loads(self.reply('stage', dict(unit_id='u', parts=[part])))
        self.assertEqual(r['failure'], 'readback_incomplete')
        self.assertEqual(r['readback_failure']['reason'], 'capability_expired')
        self.assertEqual((len(FakeR2.puts), called, FakeR2.ranges), (1, ['GET'], [None]))

    def test_guard_fixed_readback_is_one_shot_on_short_or_wrong_bytes(self):
        fixed = os.urandom(64)
        key = f'{r2.PREFIX}guard-probe/{hashlib.sha256(fixed).hexdigest()}.bin'
        _, req = self.guard_req(os.urandom(64), fixed, key, True)
        worker.cmd_guard(req)
        for cuts, replies, code in (([32], [], 'readback_incomplete'),
                                    ([], [dict(body=b'z' * 64)], 'readback_mismatch')):
            _, req = self.guard_req(os.urandom(64), fixed, key, False)
            FakeR2.store[key]['cuts'] = cuts
            FakeR2.replies[:] = replies
            FakeR2.ranges.clear()
            with self.assertRaises(worker.Failure) as e:
                worker.cmd_guard(req)
            self.assertEqual(e.exception.code, code)
            self.assertEqual(FakeR2.ranges, [None])

    def test_a_dropped_cold_read_resumes_from_the_byte_it_reached(self):
        body = bytes(range(256)) * 40
        etag = hashlib.md5(body).hexdigest()
        clip = dict(clip_id=1, size_bytes=len(body), sha256=hashlib.sha256(body).hexdigest())
        FakeR2.store['raw/cold.mp4'] = dict(body=body, headers={'ETag': f'"{etag}"'}, cuts=[4000, 3000])
        FakeR2.ranges.clear()
        worker.fetch(self.cap(op='source', key='raw/cold.mp4', etag=etag), clip, str(self.work / 'cold.mp4'))
        self.assertEqual((self.work / 'cold.mp4').read_bytes(), body)
        self.assertEqual(FakeR2.ranges, [None, 'bytes=4000-', 'bytes=7000-'])

    def test_a_read_that_never_completes_is_transient_and_wrong_bytes_are_identity(self):
        body = b'y' * 5000
        etag = hashlib.md5(body).hexdigest()
        clip = dict(clip_id=1, size_bytes=len(body), sha256=hashlib.sha256(body).hexdigest())
        cap = self.cap(op='source', key='raw/never.mp4', etag=etag)
        FakeR2.store['raw/never.mp4'] = dict(body=body, headers={'ETag': f'"{etag}"'}, cuts=[100] * 5)
        with mock.patch.object(worker, 'FETCH_ATTEMPTS', 3), self.assertRaises(worker.Failure) as e:
            worker.fetch(cap, clip, str(self.work / 'never.mp4'))
        self.assertEqual(e.exception.code, 'source_network')  # 300 bytes in 3 attempts: never a refusal
        FakeR2.store['raw/never.mp4']['cuts'] = [100]
        with self.assertRaises(worker.Failure) as e:
            worker.fetch(cap, dict(clip, sha256='0' * 64), str(self.work / 'never.mp4'))
        self.assertEqual(e.exception.code, 'source_identity')
        with self.assertRaises(worker.Failure) as e:  # more bytes than the catalog size
            worker.fetch(cap, dict(clip, size_bytes=4000), str(self.work / 'never.mp4'))
        self.assertEqual(e.exception.code, 'source_identity')

    def test_a_range_answered_whole_or_from_another_byte_is_refused_not_appended(self):
        body = b'z' * 3000
        etag = hashlib.md5(body).hexdigest()
        clip = dict(clip_id=1, size_bytes=len(body), sha256=hashlib.sha256(body).hexdigest())
        cap = self.cap(op='source', key='raw/r.mp4', etag=etag)
        real = worker.send
        for status, crange in ((200, None), (206, 'bytes 0-2999/3000')):
            def send(cap, body=None, headers=None, status=status, crange=crange):
                r = real(cap, body, headers)
                if headers:  # the resumed request: answer it whole, or from byte 0
                    r.status, r.getheader = status, lambda name, default=None: crange or default
                return r
            FakeR2.store['raw/r.mp4'] = dict(body=body, headers={'ETag': f'"{etag}"'}, cuts=[1000])
            with mock.patch.object(worker, 'send', send), self.assertRaises(worker.Failure) as e:
                worker.fetch(cap, clip, str(self.work / 'r.mp4'))
            self.assertEqual(e.exception.code, f'source_http_{status}')

    def test_the_home_path_retries_a_dropped_read_and_refuses_only_wrong_bytes(self):
        body = b'w' * 3000
        clip = dict(clip_id=1, size_bytes=len(body), sha256=hashlib.sha256(body).hexdigest(), object_key='k', etag='e')
        for sent, exc in ((body[:1000], ke_archive.Transient), (b'v' * 3000, ke_archive.Refused)):
            cmd = [sys.executable, '-c', f'import sys; sys.stdout.buffer.write({sent!r})']
            with mock.patch.object(ke_archive, 'r2_cmd', lambda *a: cmd), self.assertRaises(exc):
                ke_archive.fetch(clip, str(self.work / f'home-{exc.__name__}.mp4'))

    def test_a_unit_runs_in_one_worker_process_at_a_time(self):
        held = worker.unit_lock('u')
        out = json.loads(self.reply('clean', dict(unit_id='u')))
        self.assertEqual(out['failure'], 'unit_busy')  # e.g. clean while a dead call's build still runs
        self.assertEqual(json.loads(self.reply('clean', dict(unit_id='v'))), dict(cleaned='v'))  # other units run
        held.close()
        self.assertEqual(json.loads(self.reply('clean', dict(unit_id='u'))), dict(cleaned='u'))

    def test_fetch_accepts_only_the_catalog_identity(self):
        body = b'clip bytes'
        FakeR2.store['raw/c.mp4'] = dict(body=body, headers={'ETag': '"%s"' % hashlib.md5(body).hexdigest()})
        clip = dict(clip_id=1, size_bytes=len(body), sha256=hashlib.sha256(body).hexdigest())
        good = self.cap(op='source', key='raw/c.mp4', etag=hashlib.md5(body).hexdigest())
        worker.fetch(good, clip, str(self.work / 'ok.mp4'))
        self.assertEqual((self.work / 'ok.mp4').read_bytes(), body)
        with self.assertRaises(worker.Failure) as e:
            worker.fetch(self.cap(op='source', key='raw/c.mp4', etag='f' * 32), clip, str(self.work / 'stale.mp4'))
        self.assertEqual(e.exception.code, 'source_gone')
        with self.assertRaises(worker.Failure) as e:
            worker.fetch(good, dict(clip, sha256='0' * 64), str(self.work / 'other.mp4'))
        self.assertEqual(e.exception.code, 'source_identity')

    def reply(self, cmd, req):
        out = io.StringIO()
        with mock.patch.object(sys, 'stdin', io.StringIO(json.dumps(req))), mock.patch.object(sys, 'stdout', out):
            worker.main([cmd])
        return out.getvalue()

    def test_no_reply_ever_carries_a_url_or_signature(self):
        cap = self.cap(op='source', key='raw/c.mp4', etag='e')
        dead = dict(cap, url=cap['url'].replace(str(self.server.server_port), '9'))
        unit = dict(unit_id='u', clips=[dict(clip_id=1, size_bytes=1, sha256='0' * 64)])
        with mock.patch.object(worker, 'loaded', lambda: (CJ, None)), mock.patch.object(worker, 'tools', lambda cj: TOOLS):
            text = self.reply('build', dict(unit=unit, sources={'1': dead}))
        self.assertEqual(json.loads(text), dict(failure='source_network', clip_id=1))

        def leaky(req):
            raise RuntimeError('GET ' + req['sources']['1']['url'] + ' failed')
        with mock.patch.dict(worker.COMMANDS, build=leaky):
            crash = self.reply('build', dict(unit=unit, sources={'1': cap}))
        self.assertEqual(json.loads(crash)['failure'], 'crash')
        self.assertIn('<presigned>', crash)
        with mock.patch.dict(worker.COMMANDS, build=lambda req: dict(echo=req['sources']['1']['url'])):
            echo = self.reply('build', dict(unit=unit, sources={'1': cap}))
        self.assertEqual(json.loads(echo), dict(failure='url_leak'))
        for t in (text, crash, echo):
            self.assertNotIn('X-Amz-Signature', t)
            self.assertNotIn(urllib.parse.urlsplit(cap['url']).query, t)


class CloudControllerTests(unittest.TestCase):
    def test_every_receipt_and_proof_carries_the_deciding_instrument_and_only_its_bound(self):
        unit = dict(unit_id='u', recording_id=418, stream_id=1, timezone='UTC', local_hour='h', candidate_seams=1,
                    input_bytes=1, clips=[clip(0, 0), clip(1, 60_000_000)])
        d = Path(tempfile.mkdtemp())
        for inst in instruments.Instrument:
            tools = dict(instruments.REGISTRY[inst]['fingerprint'], instrument=inst.value, revision='rev', ffmpeg_version='v')
            record = instruments.record(inst)
            path = ke_archive.finish(unit, [], [[100, 101]], [], None, 'rev', tools, {}, d / inst.value)
            self.assertEqual(json.loads(path.read_text())['instrument'], record)
            obj = dict(key='k', sha256='0' * 64)
            p = ke_archive.part_proof(unit, unit['clips'], [], obj, {}, 'rev', tools, record)
            self.assertEqual(p['join_authority']['instrument'], record)
        self.assertNotIn('rule_bound', ke_archive.JOIN_AUTHORITY)  # no pooled or other-instrument bound anywhere

    def test_a_worker_naming_another_instrument_than_its_fingerprint_halts(self):
        with self.assertRaises(ke_archive.Halt):
            ke_archive.registered(dict(TOOLS, instrument='mac-homebrew-9.0.2_1'))
        self.assertIs(ke_archive.registered(TOOLS), DROPLET)

    def test_an_unregistered_worker_halts_the_unit_and_never_starts_a_run(self):
        unit = dict(unit_id='u', candidate_seams=1, clips=[clip(0, 0)])
        with mock.patch.object(ke_archive, 'presign', lambda reqs, ttl: [dict(url='u')] * len(reqs)), \
                mock.patch.object(ke_archive, 'worker_call', lambda h, cmd, req, timeout=0:
                                  dict(failure=worker.UNREGISTERED, clip_id=None) if cmd == 'build' else {}):
            with self.assertRaises(ke_archive.Halt):
                ke_archive.process_cloud('h', unit, 'rev', None)
        with mock.patch.object(ke_archive, 'worker_call', lambda h, cmd, req, timeout=0: dict(fingerprint={}, instrument=None)):
            with self.assertRaises(SystemExit):
                ke_archive.identify_worker('h', 'rev')

    def test_the_worker_refuses_before_fetching_when_it_is_no_registered_instrument(self):
        with mock.patch.object(worker, 'loaded', lambda: (CJ, None)), \
                mock.patch.object(instruments, 'fingerprint', lambda *a: dict(TOOLS, cpu_features_sha256='zen4')), \
                mock.patch.object(worker, 'fetch_all', side_effect=AssertionError('fetched')):
            with self.assertRaises(worker.Failure) as e:
                worker.cmd_build(dict(unit=dict(unit_id='u', clips=[]), sources={}))
        self.assertEqual(e.exception.code, worker.UNREGISTERED)

    def test_a_changed_e5win_is_an_unregistered_instrument_never_a_crash(self):
        d = Path(tempfile.mkdtemp())
        (d / 'e5win').write_bytes(b'the registered producer')
        (d / 'other').write_bytes(b'one byte off the producer')
        (d / 'REVISION').write_text('rev\n')
        here = instruments.fingerprint(CJ.FFMPEG, CJ.FFPROBE, d / 'e5win', e5.__file__)  # this machine, registered
        registry = {DROPLET: dict(instruments.REGISTRY[DROPLET], fingerprint=here)}
        unit = dict(unit_id='u', clips=[dict(clip_id=1, size_bytes=1, sha256='0' * 64)])
        out = io.StringIO()
        with mock.patch.dict(instruments.REGISTRY, registry, clear=True), mock.patch.object(pins, 'ROOT', d), \
                mock.patch.object(pins, 'load', lambda: (CJ, RUNNER)):
            with mock.patch.object(worker, 'E5WIN', d / 'e5win'):
                self.assertEqual(worker.cmd_identify({})['instrument'], DROPLET.value)
            with mock.patch.object(worker, 'E5WIN', d / 'other'), mock.patch.object(worker, 'LOCKS', d / 'locks'):
                self.assertIsNone(worker.cmd_identify({})['instrument'])
                with mock.patch.object(worker, 'fetch_all', side_effect=AssertionError('fetched')), \
                        mock.patch.object(sys, 'stdin', io.StringIO(json.dumps(dict(unit=unit, sources={})))), \
                        mock.patch.object(sys, 'stdout', out):
                    worker.main(['build'])
        self.assertEqual(json.loads(out.getvalue()), dict(failure=worker.UNREGISTERED, clip_id=None))

    def test_a_worker_on_another_revision_is_refused_at_run_start(self):
        reply = dict(fingerprint={}, instrument=DROPLET.value, revision='old')
        with mock.patch.object(ke_archive, 'worker_call', lambda h, cmd, req, timeout=0: reply):
            with self.assertRaises(SystemExit):
                ke_archive.identify_worker('h', 'rev')
            self.assertEqual(ke_archive.identify_worker('h', 'old'), DROPLET.value)

    def test_a_worker_on_another_revision_halts_before_any_receipt(self):
        unit = dict(unit_id='u', candidate_seams=1, clips=[clip(0, 0)])
        with mock.patch.object(ke_archive, 'presign', lambda reqs, ttl: [dict(url='u')] * len(reqs)), \
                mock.patch.object(ke_archive, 'finish', side_effect=AssertionError('finished')), \
                mock.patch.object(ke_archive, 'worker_call', lambda h, cmd, req, timeout=0: dict(
                    seams=[], groups=[], parts=[], seconds={}, tools=dict(TOOLS, revision='old')) if cmd == 'build' else {}):
            with self.assertRaises(ke_archive.Halt):
                ke_archive.process_cloud('h', unit, 'rev', None)

    def test_the_home_path_never_starts_on_an_unregistered_machine(self):
        def unregistered(cj):
            raise worker.Failure(worker.UNREGISTERED)
        a = argparse.Namespace(worker=[], build_only=False, recordings=(418,), order=ke_archive.Order.GIVEN, units=1)
        d = Path(tempfile.mkdtemp())
        (d / 'REVISION').write_text('rev\n')
        with mock.patch.object(ke_archive, 'exclusive', lambda: None), mock.patch.object(pins, 'mismatches', lambda: []), \
                mock.patch.object(pins, 'ROOT', d), \
                mock.patch.object(worker, 'tools', unregistered), \
                mock.patch.object(ke_archive, 'plan', side_effect=AssertionError('planned')):
            with self.assertRaises(SystemExit):
                ke_archive.cmd_run(a)

    def test_a_guard_that_r2_did_not_enforce_halts(self):
        d = Path(tempfile.mkdtemp())
        probe = os.urandom(64)
        sha, md5 = hashlib.sha256(probe).hexdigest(), hashlib.md5(probe).hexdigest()
        fixed_head = dict(size_bytes=64, etag=md5, metadata_sha256=sha, checksum_sha256=base64.b64encode(bytes.fromhex(sha)).decode())
        (d / 'guard-probe.json').write_text(json.dumps(dict(hex=probe.hex(), key='k', md5=md5)))
        good = dict(probe_wrong_bytes=400, missing_if_none_match=403, second_put=412, stale_if_match=412)
        reply = lambda guards: (lambda *a, **k: dict(guards=guards, readback=dict(size_bytes=64, sha256=sha, etag=md5)))
        with mock.patch.object(ke_archive, 'GUARD_PROBE', d / 'guard-probe.json'), \
                mock.patch.object(ke_archive, 'GUARD_LOG', d / 'log.jsonl'), \
                mock.patch.object(ke_archive, 'presign', lambda reqs, ttl: [dict(url='u')] * len(reqs)), \
                mock.patch.object(ke_archive, 'jelly_head', lambda k: fixed_head if k == 'k' else None):
            with mock.patch.object(ke_archive, 'worker_call', reply(good)):
                self.assertTrue(ke_archive.prove_guards('h', create_fixed=False)['ok'])
            with mock.patch.object(ke_archive, 'worker_call', reply(dict(good, second_put=200))):
                with self.assertRaises(ke_archive.Halt):
                    ke_archive.prove_guards('h', create_fixed=False)
            with self.assertRaises(SystemExit):  # the fixed probe is created once, never again
                ke_archive.prove_guards('h', create_fixed=True)
        self.assertEqual([json.loads(x)['ok'] for x in (d / 'log.jsonl').read_text().splitlines()], [True, False])

    def test_readback_failure_journals_exact_identity_without_staged_proof_or_receipt(self):
        unit = dict(unit_id='u', clips=[clip(0, 0), clip(1, 60_000_000)])
        p = dict(file='p.mp4', members=[100, 101], verify={'ok': True}, size_bytes=4096, sha256='a'*64, md5='b'*32)
        cap = dict(url='https://example.invalid/read?X-Amz-Signature=test')
        info = dict(put_status=200, attempts=[dict(attempt=1, status=200, declared_bytes=4096,
                                                  response_etag=p['md5'], response_bytes=100,
                                                  response_sha256='c'*64, received_bytes=100,
                                                  received_sha256='c'*64, outcome='readback_incomplete')])
        for code, exc in (('readback_incomplete', ke_archive.Transient), ('readback_network', ke_archive.Transient),
                          ('readback_http_503', ke_archive.Transient), ('readback_mismatch', ke_archive.Halt),
                          ('readback_http_403', ke_archive.Halt), ('readback_http_412', ke_archive.Halt),
                          ('readback_http_429', ke_archive.Halt)):
            with self.subTest(code=code), tempfile.TemporaryDirectory() as tmp:
                journal = Path(tmp) / 'journal'
                with (mock.patch.object(ke_archive, 'OBJECTS', journal),
                        mock.patch.object(ke_archive, 'HALT', Path(tmp) / 'HALT'),
                        mock.patch.object(ke_archive, 'still_eligible', return_value=True),
                        mock.patch.object(ke_archive, 'presign', return_value=[cap, cap]),
                        mock.patch.object(ke_archive, 'worker_call', return_value=dict(failure=code, readback_failure=info)),
                        mock.patch.object(ke_archive, 'jelly_head', side_effect=AssertionError('HEAD after failure')),
                        mock.patch.object(ke_archive, 'stage', side_effect=AssertionError('proof')),
                        mock.patch.object(ke_archive, 'write_receipt', side_effect=AssertionError('receipt'))):
                    with self.assertRaises(exc) as error:
                        ke_archive.finish(unit, [], [[100, 101]], [p],
                                          lambda part, key: ke_archive.stage_remote('h', unit, part, key), 'rev', TOOLS, {})
                self.assertIn(code, str(error.exception))
                self.assertIn('received_bytes', str(error.exception))
                lines = journal.read_text()
                self.assertNotIn('X-Amz-', lines)
                self.assertNotIn('https://', lines)
                intent, fail = map(json.loads, lines.splitlines())
                self.assertEqual((intent['state'], fail['state']), ('putting', 'readback_failure'))
                self.assertEqual((fail['failure'], fail['readback']), (code, info))
                self.assertEqual((fail['size_bytes'], fail['sha256'], fail['md5_etag']), (4096, p['sha256'], p['md5']))

    def test_readback_diagnostic_write_failure_halts_before_proof_or_receipt(self):
        unit = dict(unit_id='u', clips=[clip(0, 0), clip(1, 60_000_000)])
        p = dict(file='p.mp4', members=[100, 101], verify={'ok': True}, size_bytes=4096, sha256='a'*64, md5='b'*32)
        cap = dict(url='https://example.invalid/read?X-Amz-Signature=test')
        info = dict(put_status=200, attempts=[])
        for code in ('readback_mismatch', 'readback_incomplete'):
            with self.subTest(code=code), tempfile.TemporaryDirectory() as tmp:
                log = mock.Mock(side_effect=[None, OSError('disk full')])
                with (mock.patch.object(ke_archive, 'journal', log),
                        mock.patch.object(ke_archive, 'HALT', Path(tmp) / 'HALT'),
                        mock.patch.object(ke_archive, 'still_eligible', return_value=True),
                        mock.patch.object(ke_archive, 'presign', return_value=[cap, cap]),
                        mock.patch.object(ke_archive, 'worker_call', return_value=dict(failure=code, readback_failure=info)),
                        mock.patch.object(ke_archive, 'jelly_head', side_effect=AssertionError('HEAD after failure')),
                        mock.patch.object(ke_archive, 'stage', side_effect=AssertionError('proof')),
                        mock.patch.object(ke_archive, 'write_receipt', side_effect=AssertionError('receipt'))):
                    with self.assertRaisesRegex(ke_archive.Halt, code):
                        ke_archive.finish(unit, [], [[100, 101]], [p],
                                          lambda part, key: ke_archive.stage_remote('h', unit, part, key), 'rev', TOOLS, {})
                self.assertEqual([c.args[0]['state'] for c in log.call_args_list], ['putting', 'readback_failure'])

    def test_a_failed_cleanup_never_masks_a_halt(self):
        calls = []

        def call(host, cmd, req, timeout=0):
            calls.append(cmd)
            if cmd == 'build':
                return dict(seams=[], groups=[], parts=[], tools=TOOLS, seconds={})
            raise ke_archive.Transient('clean failed')
        unit = dict(unit_id='u', candidate_seams=1, clips=[clip(0, 0)])
        with mock.patch.object(ke_archive, 'presign', lambda reqs, ttl: [dict(url='u')] * len(reqs)), \
                mock.patch.object(ke_archive, 'worker_call', call), \
                mock.patch.object(ke_archive, 'finish', mock.Mock(side_effect=ke_archive.Halt('guard'))):
            with self.assertRaises(ke_archive.Halt):
                ke_archive.process_cloud('h', unit, 'rev', None)
        self.assertEqual(calls, ['build', 'clean'])

    def test_no_receipt_or_proof_comes_from_tools_that_are_no_registered_instrument(self):
        unit = dict(unit_id='u', recording_id=418, clips=[])
        for k in ('ffmpeg_sha256', 'cpu_features_sha256', 'python', 'e5_sha256'):  # e5_sha256: another rule
            for dry in (Path(tempfile.mkdtemp()), None):  # build-only too
                with mock.patch.object(ke_archive, 'still_eligible', side_effect=AssertionError('went on')):
                    with self.assertRaises(ke_archive.Halt):
                        ke_archive.finish(unit, [], [], [], None, 'rev', dict(TOOLS, **{k: 'other'}), {}, dry)

    def run_units(self, fails, warmed=None, prewarm=None):
        units = [dict(unit_id=f'u{i}', recording_id=418, input_bytes=1, candidate_seams=1, clips=[clip(i, i)]) for i in range(6)]
        done = []
        warmed = [] if warmed is None else warmed

        def record(batch):
            warmed.append([u['unit_id'] for u in batch])
            return 0
        prewarm = prewarm or record

        def process_cloud(host, unit, release, dry):
            if unit['unit_id'] in fails:
                raise ke_archive.Transient('slow')
            done.append(unit['unit_id'])
        d = Path(tempfile.mkdtemp())
        (d / 'REVISION').write_text('rev\n')
        a = argparse.Namespace(worker=['h'], build_only=True, recordings=(418,), order=ke_archive.Order.GIVEN, units=6)
        with mock.patch.object(ke_archive, 'exclusive', lambda: None), mock.patch.object(ke_archive, 'DRY', d), \
                mock.patch.object(pins, 'ROOT', d), mock.patch.object(pins, 'mismatches', lambda: []), \
                mock.patch.object(ke_archive, 'HALT', d / 'HALT'), mock.patch.object(ke_archive, 'PREWARM_S', 0), \
                mock.patch.object(ke_archive, 'prewarm', prewarm), \
                mock.patch.object(ke_archive, 'identify_worker', lambda h, release: DROPLET.value), \
                mock.patch.object(ke_archive, 'plan', lambda r: units), mock.patch.object(ke_archive, 'process_cloud', process_cloud):
            return ke_archive.cmd_run(a), done

    def test_units_are_warmed_two_waves_ahead_and_never_after_their_dispatch(self):
        warmed = []
        self.assertEqual(self.run_units(set(), warmed), (0, ['u0', 'u1', 'u2', 'u3', 'u4', 'u5']))
        self.assertEqual(warmed[0], ['u0', 'u1'])  # one slot: the first two units, a minute before the first dispatch
        later = sum(warmed[1:], [])  # each dispatch queues i + 2, skipped once that unit has started
        self.assertEqual(len(later), len(set(later)))
        self.assertTrue(set(later) <= {'u2', 'u3', 'u4', 'u5'})

    def test_a_failed_warm_up_never_stops_the_run_and_never_prints_a_url(self):
        printed = io.StringIO()

        def down(batch):
            raise ke_archive.Transient('presign: https://r2/x?X-Amz-Signature=abc')
        with mock.patch('sys.stdout', printed):
            self.assertEqual(self.run_units(set(), prewarm=down), (0, ['u0', 'u1', 'u2', 'u3', 'u4', 'u5']))
        self.assertIn('prewarm: Transient', printed.getvalue())
        self.assertNotIn('Signature=abc', printed.getvalue())

    def test_a_warm_read_is_one_byte_and_a_miss_is_only_counted(self):
        sent = []

        def send(cap, body=None, headers=None, timeout=300):
            sent.append(dict(headers, timeout=timeout))
            if cap['url'] == 'down':
                raise OSError('reset')
            return mock.Mock(status=206 if cap['url'] == 'ok' else 404, read=lambda: b'x')
        caps = [dict(url=u, headers={'If-Match': 'e'}) for u in ('ok', 'down', 'gone')]
        with mock.patch.object(ke_archive, 'presign', lambda reqs, ttl: caps[:len(reqs)]), \
                mock.patch.object(ke_archive.worker, 'send', send):
            missed = ke_archive.prewarm([dict(clips=[clip(i, i) for i in range(3)])])
        self.assertEqual(missed, 2)
        self.assertEqual(sorted(h['Range'] for h in sent), ['bytes=0-0'] * 3)
        self.assertTrue(all(h['If-Match'] == 'e' and h['timeout'] == ke_archive.PREWARM_TIMEOUT_S for h in sent))

    def test_one_transient_unit_never_blocks_the_rest_but_an_outage_stops_the_run(self):
        self.assertEqual(self.run_units({'u1'}), (75, ['u0', 'u2', 'u3', 'u4', 'u5']))
        self.assertEqual(self.run_units({'u0', 'u1', 'u2', 'u3', 'u4', 'u5'}), (75, []))
        self.assertEqual(self.run_units(set()), (0, ['u0', 'u1', 'u2', 'u3', 'u4', 'u5']))

    def test_a_build_only_refusal_is_never_indexed(self):
        unit = dict(unit_id='u', recording_id=418, candidate_seams=1, input_bytes=1, clips=[clip(0, 0)])
        d = Path(tempfile.mkdtemp())
        with mock.patch.object(ke_archive, 'RECEIPTS', d / 'receipts'), mock.patch.object(ke_archive, 'INDEX', d / 'index.jsonl'), \
                mock.patch.object(ke_archive, 'presign', lambda reqs, ttl: [dict(url='u')] * len(reqs)), \
                mock.patch.object(ke_archive, 'worker_call', lambda h, cmd, req, timeout=0:
                                  dict(failure='source_identity', clip_id=100) if cmd == 'build' else {}):
            path = ke_archive.process_cloud('h', unit, 'rev', d / 'dry')
        self.assertEqual(path, d / 'dry' / '418' / 'u.json')
        self.assertIsNone(json.loads(path.read_text())['instrument'])
        self.assertFalse((d / 'index.jsonl').exists() or (d / 'receipts').exists())

    def test_a_stored_identity_that_differs_halts(self):
        body = b'part'
        sha, md5 = hashlib.sha256(body).hexdigest(), hashlib.md5(body).hexdigest()
        staged = dict(sha256=sha, created=True, readback=dict(size_bytes=4, sha256=sha, etag=md5))
        with mock.patch.object(ke_archive, 'presign', lambda reqs, ttl: [dict(url='u')] * len(reqs)), \
                mock.patch.object(ke_archive, 'worker_call', lambda *a, **k: dict(staged=[staged])), \
                mock.patch.object(ke_archive, 'jelly_head', lambda k: dict(size_bytes=4, etag='x', checksum_sha256='y', metadata_sha256=sha)):
            with self.assertRaises(ke_archive.Halt):
                ke_archive.stage_remote('h', dict(unit_id='u'), dict(file='p', size_bytes=4, sha256=sha, md5=md5),
                                        f'{r2.PREFIX}objects/{sha}.mp4')
        with mock.patch.object(ke_archive, 'presign', lambda reqs, ttl: [dict(url='u')] * len(reqs)), \
                mock.patch.object(ke_archive, 'worker_call', lambda *a, **k: dict(failure='readback_mismatch')):
            with self.assertRaises(ke_archive.Halt):  # a contradiction is never retried as a hiccup
                ke_archive.stage_remote('h', dict(unit_id='u'), dict(file='p', size_bytes=4, sha256=sha, md5=md5),
                                        f'{r2.PREFIX}objects/{sha}.mp4')

    def test_jelly_receipt_requires_every_exact_identity_field_and_keeps_transport_retryable(self):
        with tempfile.TemporaryDirectory() as tmp:
            path = Path(tmp) / 'proof.json'
            path.write_bytes(b'{}')
            ident = worker.file_identity(path)
            key = f'{r2.PREFIX}proofs/{"a"*64}.json'
            want = dict(key=key, sha256=ident['sha256'],
                        **r2.staged_identity(ident['size_bytes'], ident['sha256'], ident['md5']))
            with mock.patch.object(ke_archive, 'r2_cmd', lambda *a: a):
                for name in want:
                    bad = dict(want, **{name: 'wrong'})
                    with self.subTest(field=name), mock.patch.object(subprocess, 'run', return_value=
                            subprocess.CompletedProcess([], 0, json.dumps(bad), '')), self.assertRaises(ke_archive.Halt):
                        ke_archive.stage(key, str(path), 'application/json')
                for rc, stdout, exc in ((0, 'bad JSON', ke_archive.Halt), (0, 'null', ke_archive.Halt),
                                        (r2.EXIT_CONTRADICTION, '', ke_archive.Halt),
                                        (1, '', ke_archive.Transient), (255, '', ke_archive.Transient)):
                    with (mock.patch.object(subprocess, 'run', return_value=subprocess.CompletedProcess([], rc, stdout, '')),
                            self.assertRaises(exc)):
                        ke_archive.stage(key, str(path), 'application/json')
                with mock.patch.object(subprocess, 'run', side_effect=subprocess.TimeoutExpired('cmd', 1)):
                    with self.assertRaises(ke_archive.Transient):
                        ke_archive.stage(key, str(path), 'application/json')
                    with self.assertRaises(ke_archive.Transient):
                        ke_archive.jelly_head(key)

    def test_jelly_stage_contradictions_latch_halt_on_home_and_cloud_paths(self):
        for cloud, fault in ((False, 'media_receipt'), (False, 'proof_exit'), (True, 'head_exit'),
                             (True, 'proof_receipt'), (True, 'proof_exit'),
                             (False, 'transport'), (True, 'transport')):
            with self.subTest(cloud=cloud, fault=fault), tempfile.TemporaryDirectory() as tmp:
                d = Path(tmp)
                (d / 'REVISION').write_text('rev\n')
                path = d / 'part.mp4'
                path.write_bytes(b'part')
                part = dict(file='part.mp4', members=[100, 101], verify={'ok': True}, **worker.file_identity(path))
                sha, md5, size = part['sha256'], part['md5'], part['size_bytes']
                want = r2.staged_identity(size, sha, md5)
                unit = dict(unit_id='u', recording_id=349, stream_id=1, timezone='UTC', local_hour='h',
                            candidate_seams=1, input_bytes=8, clips=[clip(0, 0), clip(1, 60_000_000)])
                called = []

                def relay(cmd, **kwargs):
                    op, key = cmd[:2]
                    called.append((op, key))
                    if op == 'head':
                        if fault == 'head_exit':
                            return subprocess.CompletedProcess(cmd, r2.EXIT_CONTRADICTION, '', 'malformed HEAD identity')
                        return subprocess.CompletedProcess(cmd, 0, json.dumps(want), '')
                    if op != 'put':
                        raise AssertionError(op)
                    sz, sh, md, _ = cmd[2:]
                    is_proof = '/proofs/' in key
                    if is_proof and fault in ('proof_exit', 'transport'):
                        rc = r2.EXIT_CONTRADICTION if fault == 'proof_exit' else 255
                        return subprocess.CompletedProcess(cmd, rc, '', 'relay failure')
                    result = dict(key=key, sha256=sh, **r2.staged_identity(int(sz), sh, md), created=True,
                                  verified_by='Jelly HEAD + streamed full GET')
                    if (is_proof and fault == 'proof_receipt') or (not is_proof and fault == 'media_receipt'):
                        result['checksum_sha256'] = 'wrong'
                    return subprocess.CompletedProcess(cmd, 0, json.dumps(result), '')

                def call(host, command, req):
                    if command == 'build':
                        return dict(seams=[], groups=[[100, 101]], parts=[part], tools=TOOLS, seconds={})
                    if command == 'stage':
                        return dict(staged=[dict(sha256=sha, created=True,
                                                 readback=dict(size_bytes=size, sha256=sha, etag=md5))])
                    if command == 'clean':
                        return {}
                    raise AssertionError(command)

                a = argparse.Namespace(worker=['h'] if cloud else [], build_only=False, recordings=(349,),
                                       order=ke_archive.Order.GIVEN, units=1)
                with (mock.patch.multiple(ke_archive, exclusive=lambda: None, HALT=d/'HALT', OBJECTS=d/'journal',
                                          RECEIPTS=d/'receipts', INDEX=d/'index', PREWARM_S=0, UNIT_WORKERS=1,
                                          prewarm=lambda batch: 0, plan=lambda r: [unit], still_eligible=lambda u: True,
                                          identify_worker=lambda *a: DROPLET.value, prove_guards=lambda *a, **k: None,
                                          storage_ok=lambda: True, r2_cmd=lambda *a: a, worker_call=call,
                                          presign=lambda reqs, ttl: [dict(url='test')] * len(reqs),
                                          fetch=lambda *a: None),
                        mock.patch.object(pins, 'ROOT', d), mock.patch.object(pins, 'mismatches', return_value=[]),
                        mock.patch.object(pins, 'load', return_value=(CJ, RUNNER)),
                        mock.patch.object(e5, 'Classifier', return_value=None),
                        mock.patch.object(worker, 'tools', return_value=TOOLS),
                        mock.patch.object(worker, 'build_unit', return_value=([], [[100, 101]],
                                                                           [([100, 101], str(path), {'ok': True})], {})),
                        mock.patch.object(subprocess, 'run', side_effect=relay)):
                    rc = ke_archive.cmd_run(a)
                self.assertEqual(rc, 75 if fault == 'transport' else 2)
                self.assertEqual((d / 'HALT').exists(), fault != 'transport')
                if fault != 'transport':
                    self.assertIn('u:', (d / 'HALT').read_text())
                self.assertFalse((d/'index').exists() or (d/'receipts').exists())
                journal = [json.loads(line)['state'] for line in (d/'journal').read_text().splitlines()]
                media_failed = fault in ('media_receipt', 'head_exit')
                self.assertEqual(journal, ['putting'] if media_failed else ['putting', 'staged'])
                self.assertEqual(sum('/proofs/' in key for op, key in called), 0 if media_failed else 1)

    def test_the_journal_names_an_object_before_its_upload_starts(self):
        unit = dict(unit_id='u', recording_id=349, stream_id=1, timezone='Asia/Tokyo', local_hour='h', input_bytes=1,
                    clips=[clip(0, 0), clip(1, 60_000_000)])
        part = dict(members=[100, 101], verify=dict(ok=True), size_bytes=10, sha256='a' * 64, md5='b' * 32)
        d = Path(tempfile.mkdtemp())

        def dies(p, key):
            self.assertEqual(json.loads((d / 'o.jsonl').read_text())['state'], 'putting')
            raise ke_archive.Transient('network')
        with mock.patch.object(ke_archive, 'OBJECTS', d / 'o.jsonl'), mock.patch.object(ke_archive, 'HALT', d / 'HALT'), \
                mock.patch.object(ke_archive, 'still_eligible', lambda u: True):
            with self.assertRaises(ke_archive.Transient):
                ke_archive.finish(unit, [], [[100, 101]], [part], dies, 'rev', TOOLS, {})

    def test_a_part_over_one_put_is_refused_and_its_clips_stay_raw(self):
        unit = dict(unit_id='u', recording_id=349, stream_id=1, timezone='Asia/Tokyo', local_hour='h', input_bytes=1,
                    clips=[clip(0, 0), clip(1, 60_000_000)])
        big = dict(members=[100, 101], verify=dict(ok=True), size_bytes=r2.MAX_PUT + 1, sha256='a' * 64, md5='b' * 32)
        d = Path(tempfile.mkdtemp())
        with mock.patch.object(ke_archive, 'RECEIPTS', d), mock.patch.object(ke_archive, 'INDEX', d / 'i.jsonl'), \
                mock.patch.object(ke_archive, 'still_eligible', lambda u: True):
            path = ke_archive.finish(unit, [], [[100, 101]], [big], mock.Mock(side_effect=AssertionError('staged')), 'rev', TOOLS, {})
        r = json.loads(path.read_text())
        self.assertEqual((r['status'], r['parts'][0]['refused_by'], r['staged_bytes']), ('partial', 'over_single_put_limit', 0))

if __name__ == '__main__':
    unittest.main()
