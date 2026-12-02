"""Build one part with the shipped continuity_join concat and prove it, decoding once.

The staged units' checks (continuity_join.check_output, then verify-hour.py)
decoded every hour about five times: framemd5 of members and output, a null
decode, then framemd5 and a decode again. This proof follows the production Go
verifier (backend/internal/collation/build.go VerifyPart + VerifyFullDecode):

  * stream parameters and parsed avcC equal to every member (as check_output);
  * duration equal to the members' sum (as check_output);
  * per-track packet payload hash chain identical to the members' in order,
    from one demux pass per file (ffprobe data_hash, no decode);
  * packet timing: inside each member every packet keeps its source timing up
    to one shift, audio keeps its offset from video across every seam, video
    dts steps at seams match continuity_join.seam_timing_problems, dts rises;
  * one strict full decode of the output (continuity_join's flags);
  * framemd5 against the members only for a sampled part.
"""
from __future__ import annotations

import json
import os
import subprocess

TIMING_TOLERANCE_S = 0.001
TRACKS = ('video', 'audio')


def concat(cj, members: list, out: str, work: str) -> None:
    """The staged units' build (build-unit.py), unchanged: concat demuxer, stream copy, faststart."""
    lst = os.path.join(work, 'concat.txt')
    with open(lst, 'w', encoding='utf-8') as f:
        f.writelines("file '%s'\n" % p for p in members)
    subprocess.run([cj.FFMPEG, '-v', 'error', '-nostdin', '-y', '-f', 'concat', '-safe', '0', '-i', lst,
                    '-map', '0:v:0', '-map', '0:a?', '-c', 'copy', '-movflags', '+faststart', out],
                   check=True, timeout=7200)


def packets(cj, path) -> dict:
    """{'video': [(dts_s, duration_s, sha256)], 'audio': [...]} from one demux pass."""
    p = subprocess.run([cj.FFPROBE, '-v', 'error', '-show_data_hash', 'sha256', '-show_entries',
                        'stream=index,codec_type:packet=stream_index,dts_time,duration_time,data_hash',
                        '-of', 'json', path], capture_output=True, text=True, timeout=1800, check=True)
    j = json.loads(p.stdout)
    kind = {s['index']: s['codec_type'] for s in j['streams']}
    out = {t: [] for t in TRACKS}
    for pk in j.get('packets', []):
        t = kind[pk['stream_index']]
        if t in out:
            out[t].append((float(pk['dts_time']), float(pk['duration_time']), pk['data_hash']))
    return out


def decode(cj, path, time_base) -> str | None:
    """One strict full decode of every stream; the error text, or None when clean."""
    r = subprocess.run([cj.FFMPEG, '-v', 'error', '-xerror', '-nostdin', '-threads', cj.DECODE_THREADS, '-i', path,
                        '-map', '0', '-fps_mode', 'passthrough', '-enc_time_base:v', time_base, '-f', 'null', '-'],
                       capture_output=True, text=True, timeout=7200)
    if r.returncode or r.stderr.strip():
        return (r.stderr.strip() or f'exit {r.returncode}')[:300]
    return None


def stream_problems(cj, out, out_path, members: list) -> list:
    """continuity_join.check_output's parameter and avcC comparison, without its decodes."""
    problems = []
    for m in members:
        expected = m['media']
        fields = cj.MEDIA_FIELDS[:-1] if expected.video[0] == out.video[0] == 'h264' else cj.MEDIA_FIELDS
        bad = [f'video.{f}' for f, a, b in zip(fields, out.video, expected.video) if a != b]
        if out.audio != expected.audio:
            bad.append('audio')
        if bad:
            return ['stream parameters differ: ' + ', '.join(bad)]
    if out.video[0] == 'h264':
        try:
            config = cj.avcc_config(out_path)
            if any(cj.avcc_config(m['path']) != config for m in members):
                problems.append('video avcC decoder configuration differs')
        except (ValueError, KeyError, IndexError, subprocess.SubprocessError):
            problems.append('invalid or unreadable video avcC decoder configuration')
    return problems


def chain_problems(out_pk: dict, member_pk: list) -> list:
    problems = []
    for t in TRACKS:
        want = [h for pk in member_pk for _, _, h in pk[t]]
        got = [h for _, _, h in out_pk[t]]
        if len(want) != len(got):
            problems.append(f'{t} packets {len(got)} vs members {len(want)}')
        elif want != got:
            problems.append(f'{t} payload chain differs')
    return problems


def timing_problems(cj, out_pk: dict, member_pk: list, durations: list, frame_s: float, delayed: list = None) -> list:
    """Requires an identical chain (so packet k of the output is packet k of the members).

    Each member's packets keep their source timing up to one shift (taken from its
    last packet). The one allowed exception: when the previous member's audio
    outlasts its video, the muxer delays the next member's leading audio packets
    (AAC priming) so dts never decreases; such a packet may move later by at most
    its own duration. Those delays are counted in `delayed`."""
    problems = []
    delayed = [] if delayed is None else delayed
    k = dict.fromkeys(TRACKS, 0)
    av_offset = None
    for i, pk in enumerate(member_pk):
        shift = {}
        for t in TRACKS:
            if pk[t]:
                shift[t] = out_pk[t][k[t] + len(pk[t]) - 1][0] - pk[t][-1][0]
            leading = True
            for j, (dts, dur, _) in enumerate(pk[t]):
                moved = out_pk[t][k[t] + j][0] - dts - shift[t]
                if abs(moved) <= TIMING_TOLERANCE_S:
                    leading = False
                elif t == 'audio' and leading and 0 < moved <= dur + TIMING_TOLERANCE_S:
                    delayed.append((i, j, round(moved, 6)))
                else:
                    problems.append(f'member {i} {t} packet {j} moved {moved:+.4f} s')
                    break
            k[t] += len(pk[t])
        if 'audio' in shift and 'video' in shift:
            gap = shift['audio'] - shift['video']
            av_offset = gap if av_offset is None else av_offset
            if abs(gap - av_offset) > TIMING_TOLERANCE_S:
                problems.append(f'member {i} audio/video offset moved {gap - av_offset:+.4f} s')
    video = [(dts, dur) for dts, dur, _ in out_pk['video']]
    if any(b[0] <= a[0] for a, b in zip(video, video[1:])):
        problems.append('non-increasing video dts')
    audio = [dts for dts, _, _ in out_pk['audio']]
    if any(b < a for a, b in zip(audio, audio[1:])):
        problems.append('decreasing audio dts')
    problems += cj.seam_timing_problems(video, [(dur, [(d, du) for d, du, _ in pk['video']])
                                                for dur, pk in zip(durations, member_pk)], frame_s)
    return problems


def verify(cj, out_path: str, members: list, framemd5: bool) -> dict:
    """members: [{'path', 'media' (continuity_join.Media)}] in part order."""
    out = cj.probe(out_path)
    problems = stream_problems(cj, out, out_path, members)
    want = sum(m['media'].duration_s for m in members)
    if abs(out.duration_s - want) > cj.OUTPUT_TOLERANCE_S:
        problems.append(f'duration {out.duration_s:.3f} vs members {want:.3f}')
    out_pk = packets(cj, out_path)
    member_pk = [packets(cj, m['path']) for m in members]
    chain = chain_problems(out_pk, member_pk)
    delayed = []
    timing = [] if chain else timing_problems(cj, out_pk, member_pk, [m['media'].duration_s for m in members],
                                              members[0]['media'].frame_s, delayed)
    time_base = out.video[cj.VIDEO_TIME_BASE]
    decode_error = decode(cj, out_path, time_base)
    frames = None
    if framemd5:
        try:
            frames = cj.frame_hashes(out_path, time_base) == [
                f for m in members for f in cj.frame_hashes(m['path'], m['media'].video[cj.VIDEO_TIME_BASE])]
        except (ValueError, subprocess.SubprocessError):
            frames = False
    problems += chain + timing
    if decode_error:
        problems.append('decode: ' + decode_error)
    if frames is False:
        problems.append('decoded frames differ from members')
    return dict(ok=not problems, problems=problems, video_packets=len(out_pk['video']),
                audio_packets=len(out_pk['audio']), payload_chain_matches=not chain,
                timing_matches=not chain and not timing, audio_leading_delays=delayed, full_decode_ok=decode_error is None,
                framemd5_sampled=framemd5, framemd5_matches=frames, duration_s=out.duration_s,
                members_duration_s=want, video=list(out.video), audio=list(out.audio))
