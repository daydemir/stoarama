"""Classifier-level measurement: the frozen V85 chain's own join decision.

The chain is imported, never reimplemented:
  classifier85_reject_only_v2.decision -> classifier85_successor -> classifier85
  -> frozen classifier79 / 69 / 59b / 49 / 39 + classifier89_revision_k.

Its `nomination` (== baselineK_nomination, cleared by any REJECT integrity or
pair-safety finding) is the join decision. The V85r production adapter wraps it
in an authenticated-full-source-decode gate; that wrapper needs a complete
decode of both parts, which at 42 min per part over HTTP this run cannot do at
scale, so it is recorded as a separate, explicitly-labelled fact.
"""
import argparse, json, os, sys, time, threading, subprocess
from concurrent.futures import ThreadPoolExecutor

HERE = os.path.dirname(os.path.abspath(__file__))
sys.path.insert(0, HERE)
import shim, r2u  # noqa: E402

TMP = '/private/var/folders/bc/rnkqjn1j671343_v4l4vkdfw0000gn/T/opencode'
WIN = os.path.join(TMP, 'e5win')
lock = threading.Lock()
_init_lock = threading.Lock()
_tl = threading.local()


def cls():
    m = getattr(_tl, 'c', None)
    if m is None:
        # Both shim.prepare and runner.classifier mutate process-global state.
        # Serialize the remap/import/restore; keep decision modules per thread.
        with _init_lock:
            shim.prepare()
            m = shim.runner.classifier()
        _tl.c = m
    return m


def keyflags(url, tail, n, window=20.0):
    """Keyframe flags of the exact window, from one decode with showinfo."""
    cmd = ['ffmpeg', '-v', 'info', '-nostdin']
    if tail:
        cmd += ['-sseof', '-%g' % window]
    cmd += ['-i', url]
    if not tail:
        cmd += ['-t', '%g' % window]
    cmd += ['-map', '0:v:0', '-an', '-vf', 'showinfo', '-fps_mode', 'passthrough', '-f', 'null', '-']
    p = subprocess.run(cmd, capture_output=True, text=True, timeout=300)
    flags = []
    for line in p.stderr.splitlines():
        if 'pts_time:' in line and ' n:' in line:
            flags.append('1' if 'iskey:1' in line else '0')
    if len(flags) < n:
        flags = (['0'] * (n - len(flags))) + flags
    return flags


def keyhash(key):
    return key.rsplit('/', 1)[-1][:64]


def classify(job, match, prev_bytes, next_bytes, reason):
    c = cls()
    ph, nh = keyhash(job['prev_key']), keyhash(job['next_key'])
    bindings = [dict(clip_id=int(job['prev_clip']), sha256=ph, size_bytes=prev_bytes),
                dict(clip_id=int(job['next_clip']), sha256=nh, size_bytes=next_bytes)]
    pair = {}
    for side, b, seq, start, end in (
            ('prev', bindings[0], 1, '2026-09-13T08:00:00Z', '2026-09-13T08:01:00Z'),
            ('next', bindings[1], 2, '2026-09-13T08:01:00Z', '2026-09-13T08:02:00Z')):
        pair[side] = dict(clip_id=b['clip_id'], sha256=b['sha256'], size_bytes=b['size_bytes'],
                          recording_id=int(job['stream']), recording_job_id=1,
                          capture_lease_token='e5-lease', capture_sequence=seq,
                          start_utc=start, end_utc=end)
    d = dict(reason=reason, db_gap_seconds=0,
             gop_lattice=dict(status='complete'),
             source_evidence=dict(status='unavailable'),
             frame_match=match, frame_seconds=.033008,
             prev_clip_id=bindings[0]['clip_id'], next_clip_id=bindings[1]['clip_id'])
    row = dict(source_bindings=bindings, pair=pair, diagnostic_window20=d,
               research_packet_replay=dict(original_replay_hold=False),
               research_audio_inventory=[dict(has_audio=False), dict(has_audio=False)],
               full_source_integrity=dict(schema='v85-authenticated-source-context-v1', contexts=[]),
               spatial_temporal_diagnostic=None, spatial_provenance=None)
    bad, human = c.C.load_vetoes(os.path.join(shim.SHIM, 'source71.json'),
                                 os.path.join(shim.SHIM, 'human12.json'))
    r = c.decision(row, bad, human)
    return dict(join=bool(r.get('nomination')),
                nomination=bool(r.get('nomination')),
                baseline79=bool(r.get('baseline79_nomination')),
                baselineK=bool(r.get('baselineK_nomination')),
                status=r.get('status'),
                source_integrity=r.get('source_integrity_status'),
                pair_safety=r.get('pair_safety_status'),
                spatial=r.get('spatial_status'))


def run_job(job):
    # A setup failure is not a seam result. Let it fail the instrument batch
    # before per-seam reads or scoring; the driver will not append a failed batch.
    cls()
    t0 = time.time()
    out = dict(job, ok=False)
    try:
        pb, nb = r2u.head(job['prev_key']), r2u.head(job['next_key'])
        pu, nu = r2u.url(job['prev_key']), r2u.url(job['next_key'])
        pk = keyflags(pu, True, 600)
        nk = keyflags(nu, False, 600)
        p = subprocess.run([WIN], input=json.dumps({
            'prev_url': pu, 'next_url': nu, 'prev_keys': pk, 'next_keys': nk}),
            capture_output=True, text=True, timeout=320,
            env=dict(os.environ, V85R_FFMPEG=shim.ffmpeg_bin(), V85R_FFPROBE=shim.ffprobe_bin()))
        w = json.loads(p.stdout)
        if 'match' not in w:
            out['error'] = 'window: ' + str(w.get('decode_error'))[:120]
            out['secs'] = round(time.time() - t0, 1)
            return out
        m = dict(w['match'])
        out['verdict'] = m.get('verdict')
        out['frame_match'] = m
        reason = job.get('reason') or 'frame_jump'
        out.update(classify(job, m, pb, nb, reason))
        out['ok'] = True
    except Exception as e:
        out['error'] = type(e).__name__ + ': ' + str(e)[:200]
    out['secs'] = round(time.time() - t0, 1)
    return out


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument('jobs')
    ap.add_argument('out')
    ap.add_argument('-p', '--workers', type=int, default=12)
    ap.add_argument('-n', '--limit', type=int, default=0)
    ap.add_argument('-r', '--resume', action='store_true')
    ap.add_argument('-k', '--kind', default='')
    a = ap.parse_args()
    jobs = [json.loads(l) for l in open(a.jobs) if l.strip()]
    if a.kind:
        want = set(a.kind.split(','))
        jobs = [j for j in jobs if j['kind'] in want]
    if a.limit:
        jobs = jobs[:a.limit]
    done = set()
    if a.resume and os.path.exists(a.out):
        for l in open(a.out):
            try:
                done.add(json.loads(l)['id'])
            except Exception:
                pass
    jobs = [j for j in jobs if j['id'] not in done]
    fh = open(a.out, 'a')
    t0 = time.time()
    with ThreadPoolExecutor(max_workers=a.workers) as ex:
        for i, r in enumerate(ex.map(run_job, jobs), 1):
            with lock:
                fh.write(json.dumps(r) + '\n')
                fh.flush()
            print(f"{i}/{len(jobs)} {r['id']} v={r.get('verdict')} join={r.get('join')} "
                  f"{(r.get('status') or r.get('error') or '')[:34]} {r.get('secs')}s", flush=True)
    print('elapsed', round(time.time() - t0), 's', file=sys.stderr)


if __name__ == '__main__':
    main()
