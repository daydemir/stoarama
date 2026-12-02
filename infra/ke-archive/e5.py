"""E5 seam decisions for one KE archive hour, under the PLAN.md 337 screen.

The construction is the measured E5 run's (gss-delivery/false-join-e5-20261130)
and the staged units' e5-decide.py: the diagnostic window comes from the shipped
`cmd/e5win` producer, keyframe flags from the exact window with `showinfo`, and
the decision from `classifier85_reject_only_v2.decision` loaded through the
unmodified `runner.classifier()`. Nothing here decides a join on its own.

The join rule is the measured one (false-join-e5-20261130/scripts/runcls.py:84:
join = the classifier's nomination, pooled per-join upper 0.067476%) with PLAN.md
337's split applied: an `overlap` or unknown verdict never joins. A seam joins only
when every test passes: the metadata gate (catalog adjacent, zero DB gap, one
capture job and lease, consecutive capture sequence), an E5 nomination, a verdict
in JOIN_VERDICTS, equal media parameters, and none of the shipped collation's own
split reasons (`shipped_hold`). Everything here can only refuse a seam the
measured rule joined; nothing joins a seam it did not.

The classifier's `reason` input is `frame_jump`, exactly as the measurement fed it
for every seam of these no-clock streams (runcls.py:115; only the 49 clocked real
skips carried a shipped reason). The shipped reasons that the frozen classifier
would hold (prev_clip_cut_short, content_span_mismatch, packet_replay) are applied
here as refusals instead, so a seam the shipped collation disputes stays split.

Media parameters compare the parsed avcC decoder configuration (continuity_join's
`parse_avcc`, which ignores trailing_zero_8bits only), not the raw extradata
size, so the benign 36 -> 35 byte trailing-zero difference no longer splits a
seam the classifier joined. That comparison runs only after the classifier
nominated the seam, so it can never widen any other seam.
"""
from __future__ import annotations

import json
import os
import shutil
import subprocess
import threading
from concurrent.futures import ThreadPoolExecutor

# Ruling (b), 2026-12-02: the measured rule minus PLAN 337's overlap/unknown split. On the
# measurement's labelled set (testdata/e5-measured-labelled.tsv) this joins exactly the
# measured joins without the 23 overlap ones. The only bound recorded is the approved one.
JOIN_VERDICTS = frozenset({'continuous', 'jump', 'low_motion'})
# backend/internal/collation: probe.go replayScanPackets, seam.go SeamPolicy defaults.
REPLAY_SCAN_PACKETS = 600
SHORT_CLIP_SLACK_S = 2
SPAN_FRAME_SLACK = 2


def forced_split(prev: dict, nxt: dict) -> str | None:
    """Metadata gate, before any decode: the reason this seam can never join, or None."""
    if nxt['catalog_index'] != prev['catalog_index'] + 1:
        return 'not_catalog_adjacent'
    if nxt['start_us'] != prev['end_us']:
        return 'db_gap_nonzero'
    for c in (prev, nxt):
        if not (c['recording_job_id'] and c['recording_job_id'] > 0 and c['lease'] and c['capture_sequence'] is not None):
            return 'capture_identity_missing'
    if (prev['recording_job_id'], prev['lease']) != (nxt['recording_job_id'], nxt['lease']):
        return 'capture_identity_changed'
    if nxt['capture_sequence'] != prev['capture_sequence'] + 1:
        return 'capture_sequence_gap'
    return None


def video_packets(cj, path) -> list:
    """[(duration_s, sha256, key)] of the first video stream in demux order: the shipped Probe's view."""
    p = subprocess.run([cj.FFPROBE, '-v', 'error', '-select_streams', 'v:0', '-show_data_hash', 'sha256',
                        '-show_entries', 'packet=duration_time,data_hash,flags', '-of', 'json', path],
                       capture_output=True, text=True, timeout=1800, check=True)
    return [(float(k['duration_time']), k['data_hash'], 'K' in k['flags']) for k in json.loads(p.stdout).get('packets', [])]


def replay_overlap(a: list, b: list) -> bool:
    """probe.go ReplayOverlap: b's first packet, a keyframe, or 3 consecutive packets byte-identical to a's."""
    seen, run = {h for _, h, _ in a}, 0
    for j, (_, h, key) in enumerate(b[:REPLAY_SCAN_PACKETS]):
        if h not in seen:
            run = 0
            continue
        run += 1
        if j == 0 or key or run >= 3:
            return True
    return False


def shipped_hold(prev: dict, nxt: dict, pp: list | None, np_: list | None) -> str | None:
    """The shipped collation's split reasons forced_split cannot see (hour.go ReplayOverlap, seam.go
    MetadataGate after the identity checks), in its order; None when the shipped gate passes the seam."""
    if not (pp and np_ and len(pp) > 1 < len(np_) and pp[0][2] and np_[0][2]):
        return 'unplayable'
    if replay_overlap(pp, np_):
        return 'packet_replay'
    if prev['nominal_s'] > 0 and (prev['end_us'] - prev['start_us']) / 1e6 < prev['nominal_s'] - SHORT_CLIP_SLACK_S:
        return 'prev_clip_cut_short'
    frame = max(sorted(d for d, _, _ in pk)[len(pk) // 2] for pk in (pp, np_))
    if not 0 < frame <= 2:
        return 'unknown_frame_duration'
    for c, pk in ((prev, pp), (nxt, np_)):
        if abs(sum(d for d, _, _ in pk) - (c['end_us'] - c['start_us']) / 1e6) > SPAN_FRAME_SLACK * frame:
            return 'content_span_mismatch'
    return None


def screen(nominated: bool, verdict, media_match: bool) -> str | None:
    """The measured rule under PLAN.md 337 on classifier evidence: the refusal reason, or None for a join."""
    if not nominated:
        return 'no_nomination'
    if verdict == 'overlap':
        return 'overlap_never_widened'
    if verdict not in JOIN_VERDICTS:
        return f'unknown_verdict:{verdict}'
    if not media_match:
        return 'media_mismatch'
    return None


def media_key(video: tuple, audio: tuple, avcc) -> tuple:
    """Stream parameters a stream copy must keep equal. `video` is continuity_join
    MEDIA_FIELDS; for H.264 its raw extradata hash is replaced by the parsed avcC."""
    if video[0] == 'h264':
        return video[:-1], avcc, audio
    return video, None, audio


def media_profile(cj, path) -> tuple:
    m = cj.probe(path)
    return media_key(m.video, m.audio, cj.avcc_config(path) if m.video[0] == 'h264' else None)


def keyflags(cj, path, tail: bool, n: int, window: float = 20.0) -> list:
    cmd = [cj.FFMPEG, '-v', 'info', '-nostdin']
    if tail:
        cmd += ['-sseof', '-%g' % window]
    cmd += ['-i', path]
    if not tail:
        cmd += ['-t', '%g' % window]
    cmd += ['-map', '0:v:0', '-an', '-vf', 'showinfo', '-fps_mode', 'passthrough', '-f', 'null', '-']
    p = subprocess.run(cmd, capture_output=True, text=True, timeout=600)
    flags = ['1' if 'iskey:1' in line else '0' for line in p.stderr.splitlines() if 'pts_time:' in line and ' n:' in line]
    if len(flags) < n:
        flags = ['0'] * (n - len(flags)) + flags
    return flags


def window(cj, e5win, prev_path, next_path) -> dict:
    env = dict(os.environ, V85R_FFMPEG=shutil.which(cj.FFMPEG), V85R_FFPROBE=shutil.which(cj.FFPROBE))
    request = dict(prev_url=prev_path, next_url=next_path,
                   prev_keys=keyflags(cj, prev_path, True, 600), next_keys=keyflags(cj, next_path, False, 600))
    r = subprocess.run([e5win], input=json.dumps(request), capture_output=True, text=True, timeout=900, env=env)
    return json.loads(r.stdout)


def classifier_row(prev: dict, nxt: dict, match: dict) -> dict:
    """The row the measured run composed: metadata held constant so only frames decide."""
    bindings = [dict(clip_id=c['clip_id'], sha256=c['sha256'], size_bytes=c['size_bytes']) for c in (prev, nxt)]
    pair = {}
    for side, c, seq in (('prev', prev, 1), ('next', nxt, 2)):
        pair[side] = dict(clip_id=c['clip_id'], sha256=c['sha256'], size_bytes=c['size_bytes'],
                          recording_id=c['recording_id'], recording_job_id=prev['recording_job_id'],
                          capture_lease_token=prev['lease'], capture_sequence=seq,
                          start_utc=c['start_utc'], end_utc=c['end_utc'])
    return dict(source_bindings=bindings, pair=pair,
                diagnostic_window20=dict(reason='frame_jump', db_gap_seconds=0, gop_lattice=dict(status='complete'),
                                         source_evidence=dict(status='unavailable'), frame_match=match,
                                         frame_seconds=0.033008, prev_clip_id=prev['clip_id'], next_clip_id=nxt['clip_id']),
                research_packet_replay=dict(original_replay_hold=False),
                research_audio_inventory=[dict(has_audio=bool(prev['audio_present'])), dict(has_audio=bool(nxt['audio_present']))],
                full_source_integrity=dict(schema='v85-authenticated-source-context-v1', contexts=[]),
                spatial_temporal_diagnostic=None, spatial_provenance=None)


class Classifier:
    """The frozen chain, loaded once; decisions are serialized."""

    def __init__(self, runner):
        self.module = runner.classifier()
        self.vetoes = self.module.C.load_vetoes(str(runner.ROOT / 'source71.json'), str(runner.ROOT / 'human12.json'))
        self.lock = threading.Lock()

    def decide(self, row) -> dict:
        with self.lock:
            return self.module.decision(row, *self.vetoes)


def decide(cj, classifier: Classifier, e5win, clips: list, paths: dict, workers: int = os.cpu_count()) -> list:
    """One decision per adjacent pair of `clips` (a planned unit, in catalog order)."""
    seams = [dict(idx=i, prev_clip_id=a['clip_id'], next_clip_id=b['clip_id'],
                  db_gap_us=b['start_us'] - a['end_us'], forced=forced_split(a, b))
             for i, (a, b) in enumerate(zip(clips, clips[1:]))]
    live = [s for s in seams if not s['forced']]
    by_id = {c['clip_id']: c for c in clips}
    profiled = sorted({i for s in live for i in (s['prev_clip_id'], s['next_clip_id'])})

    def profile(cid):
        try:
            return cid, media_profile(cj, paths[cid])
        except (ValueError, KeyError, IndexError, subprocess.SubprocessError) as e:
            return cid, ('unreadable', type(e).__name__)

    def packets(cid):
        try:
            return cid, video_packets(cj, paths[cid])
        except (ValueError, KeyError, subprocess.SubprocessError):
            return cid, None

    def evidence(s):
        try:
            return window(cj, e5win, paths[s['prev_clip_id']], paths[s['next_clip_id']])
        except (ValueError, OSError, subprocess.SubprocessError) as e:
            return dict(error=f'{type(e).__name__}: {str(e)[:180]}')

    with ThreadPoolExecutor(workers) as pool:
        profiles = dict(pool.map(profile, profiled))
        vpk = dict(pool.map(packets, profiled))
        windows = list(pool.map(evidence, live))

    for s, w in zip(live, windows):
        prev, nxt = by_id[s['prev_clip_id']], by_id[s['next_clip_id']]
        if 'match' not in w:
            s.update(join=False, nominal_join=False, verdict=None, refused_by='window_unavailable',
                     detail=w.get('error') or w.get('decode_error') or w.get('keyflags_error'))
            continue
        match = dict(w['match'])
        try:
            d = classifier.decide(classifier_row(prev, nxt, match))
        except Exception as e:  # any classifier failure is unknown evidence: split
            s.update(join=False, nominal_join=False, verdict=match.get('verdict'), refused_by='error',
                     detail=f'{type(e).__name__}: {str(e)[:180]}')
            continue
        nominated = bool(d.get('nomination'))
        media_match = profiles[prev['clip_id']] == profiles[nxt['clip_id']] and profiles[prev['clip_id']][0] != 'unreadable'
        refused = shipped_hold(prev, nxt, vpk[prev['clip_id']], vpk[nxt['clip_id']]) or \
            screen(nominated, match.get('verdict'), media_match)
        s.update(verdict=match.get('verdict'), frame_match=match, nominal_join=nominated, status=d.get('status'),
                 baselineK=bool(d.get('baselineK_nomination')), source_integrity=d.get('source_integrity_status'),
                 media_match=media_match, refused_by=refused, join=refused is None)
    for s in seams:
        if s['forced']:
            s.update(join=False, nominal_join=False, verdict=None, refused_by=s['forced'])
    return seams


def groups(clip_ids: list, seams: list) -> list:
    out = [[clip_ids[0]]]
    for s in seams:
        if s['join']:
            out[-1].append(s['next_clip_id'])
        else:
            out.append([s['next_clip_id']])
    return out
