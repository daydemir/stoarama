#!/usr/bin/env python3
"""Keep Everything archive: stitch the clockless KE recordings onto R2, one hour at a time.

  ke_archive.py plan [--json]     the live, read-only plan: every uncovered local hour
  ke_archive.py run --units N     plan, then fetch -> E5 -> build -> prove -> stage N units
  ke_archive.py status            totals from the local receipts

Scope is PLAN.md 337 only: the 15 KE recordings without a usable clock profile,
where the shipped E5 classifier is the join authority (archive-only; this rule's
measured per-join upper bound is 0.0926%, E5 pooled 0.067476%) and every
disputed, unknown, overlap or jump seam stays split. Only closed hours are planned. Output is one file per local hour at most; real gaps stay separate.

Safety: the database is read through Jelly's read-only sqlro.py. R2 is reached
only through r2.py on Jelly (create-only under joined/ke-no-clock-e5-20261130/,
full read-back, no delete). Single clips are never uploaded; they remain raw.
"""
from __future__ import annotations

import argparse
import base64
import bisect
import csv
import datetime
import glob
import hashlib
import io
import json
import os
import shlex
import shutil
import subprocess
import sys
import tempfile
import threading
import time
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path
from zoneinfo import ZoneInfo

sys.path.insert(0, str(Path(__file__).resolve().parent))
import e5  # noqa: E402
import pins  # noqa: E402
import proof  # noqa: E402
import r2  # noqa: E402

# PLAN.md 337, in work order: 349 first ("Start with recording 349"), then by backlog.
RECORDINGS = (349, 428, 431, 411, 418, 432, 434, 352, 408, 407, 410, 401, 337, 355, 328)
ACCOUNT = 47
JELLY = 'jelly@jellys-mac-mini'
JELLY_ENV = '~/Build/stoarama/local/render.env'
JELLY_R2 = '~/ke-archive/release/infra/ke-archive/r2.py'
SQLRO = '/usr/bin/python3 ~/stoarama-gss-freeze/sqlro.py'
STATE = Path.home() / 'ke-archive'
RECEIPTS = STATE / 'receipts'
INDEX = RECEIPTS / 'index.jsonl'  # one line per receipt: what plan and status read
LINEAGE = STATE / 'staged-lineage.jsonl'
E5WIN = STATE / 'bin/e5win'
OBJECTS = STATE / 'staged-objects.jsonl'  # every staged part, written before its proof: finds an orphan
CLAIMED = str(Path.home() / 'ke-archive-unit/unit-*/engine-worklist.json')  # hand-built units in flight
HOUR_GRACE_US = 24 * 3600 * 1_000_000  # an hour is planned only this long after it ends: late clips land first
FETCH_WORKERS = 4
UNIT_WORKERS = 2  # one unit downloads while another uploads; the home WAN is the limit
STATE_LOCK = threading.Lock()  # receipts index and lineage cache
JOIN_AUTHORITY = {
    'rule': 'E5 nomination AND frame_match verdict continuous AND equal media; every other seam splits',
    'source': 'PLAN.md line 337; Deniz verbatim "Stitch anyway"',
    'scope': 'KE archive only; not delivery, not Best-14',
    'measurement': 'records/finish-plan-20261117/gss-delivery/false-join-e5-20261130/README.md section 3',
    # "accept continuous only": 0/7 skips joined (cp95 34.8%), 14/14 controls (cp95 lower 80.7%).
    'rule_per_join_upper_pct': 0.0926,
    'pooled_per_join_upper_pct': 0.067476,
    'components': {'skip_join_cp95_upper_pct': 28.3712, 'prevalence_upper_pct': 0.214764,
                   'control_join_cp95_lower_pct': 90.2999},
    'per_stream_rate_measured': False,
}
NON_ACTIONS = ['no DB write or registration', 'no K v4 row', 'no NAS change', 'no raw retirement or delete',
               'no credential movement', 'single clips not uploaded']


class Transient(Exception):
    """Network or host trouble: no receipt, the unit is retried next cycle."""


class Refused(Exception):
    """A deterministic refusal recorded in the unit's receipt."""


# ---- Jelly: read-only SQL and R2 ------------------------------------------------

def ssh(remote: str) -> list:
    return ['ssh', '-o', 'BatchMode=yes', '-o', 'ConnectTimeout=20', JELLY, remote]


def r2_cmd(*args) -> list:
    """The one route to R2: fetch, create-only stage with read-back, and lineage all run the r2.py CLI here.

    Today the Jelly relay, with only its four R2_* variables from render.env. A worker
    beside R2 would run the same r2.py locally with those variables: this function only.
    """
    env = f"eval \"$(grep -E '^R2_(ACCOUNT_ID|ACCESS_KEY_ID|SECRET_ACCESS_KEY|BUCKET)=' {JELLY_ENV})\""
    return ssh(f'set -a; {env}; set +a; exec /usr/bin/python3 -I {JELLY_R2} ' + ' '.join(map(shlex.quote, args)))


def sql(query: str) -> list:
    """The one route to the database: read-only sqlro.py on Jelly."""
    p = subprocess.run(ssh(SQLRO), input=query, capture_output=True, text=True, timeout=900)
    if p.returncode:
        raise Transient('sql: ' + p.stderr.strip()[-300:])
    return list(csv.DictReader(io.StringIO(p.stdout), delimiter='\t'))


def staged_lineage() -> dict:
    with STATE_LOCK:
        return _staged_lineage()


def _staged_lineage() -> dict:
    """clip_id -> proof key for every proof under the staging prefix (cached; proofs are immutable)."""
    STATE.mkdir(exist_ok=True)
    rows = [json.loads(line) for line in LINEAGE.read_text().splitlines()] if LINEAGE.exists() else []
    p = subprocess.run(r2_cmd('lineage'), input='\n'.join(r['key'] for r in rows), capture_output=True, text=True,
                       timeout=3600)
    if p.returncode:
        raise Transient('lineage: ' + p.stderr.strip()[-300:])
    new = [json.loads(line) for line in p.stdout.splitlines() if line]
    if new:
        with LINEAGE.open('a') as f:
            f.writelines(json.dumps(r) + '\n' for r in new)
    return {cid: r['key'] for r in rows + new for cid in r['clip_ids']}


# ---- plan ------------------------------------------------------------------------

def utc(us: int) -> str:
    return datetime.datetime.fromtimestamp(us // 1_000_000, datetime.timezone.utc).strftime('%Y-%m-%dT%H:%M:%SZ')


def local_hour(us: int, tz: str) -> str:
    t = datetime.datetime.fromtimestamp(us / 1e6, ZoneInfo(tz))
    return t.strftime('%Y-%m-%dT%H%z')


def hour_end_us(us: int, tz: str) -> int:
    t = datetime.datetime.fromtimestamp(us / 1e6, ZoneInfo(tz)).replace(minute=0, second=0, microsecond=0)
    return int(t.timestamp()) * 1_000_000 + 3_600_000_000


def covered_in_time(outputs: list):
    """outputs [(start_us, end_us)] -> f(start, end): does any output overlap [start, end)?"""
    outputs = sorted(outputs)
    starts = [s for s, _ in outputs]
    reach, m = [], None
    for _, e in outputs:
        m = e if m is None else max(m, e)
        reach.append(m)

    def f(start, end):
        i = bisect.bisect_left(starts, end)
        return i > 0 and reach[i - 1] > start
    return f


def admissible(c: dict, overlaps, members: set, decided: set) -> bool:
    """Unpurged, unretired, in no DB output (by membership or by time), decided by no receipt, proof or hand-built unit."""
    return (c['unpurged'] and not c['retired'] and c['clip_id'] not in members and c['clip_id'] not in decided
            and not overlaps(c['start_us'], c['end_us']))


def plan_recording(rec: dict, clips: list, outputs: list, members: set, decided: set, now_us: int) -> list:
    """Units for one recording: the admissible clips of each closed local hour, catalog order kept.

    clips: catalog rows in (clip_start_at, id) order. An hour is closed HOUR_GRACE_US
    after it ends, so a unit never receipts an hour that is still filling. Seams are
    planned between consecutive admissible clips of one hour; e5.forced_split refuses
    those the metadata gate forbids.
    """
    overlaps = covered_in_time(outputs)
    hours = {}
    for i, c in enumerate(clips):
        if (admissible(c, overlaps, members, decided)
                and hour_end_us(c['start_us'], rec['timezone']) + HOUR_GRACE_US <= now_us):
            c = dict(c, catalog_index=i, recording_id=rec['id'], start_utc=utc(c['start_us']), end_utc=utc(c['end_us']))
            hours.setdefault(local_hour(c['start_us'], rec['timezone']), []).append(c)
    units = []
    for hour, cs in hours.items():
        forced = [e5.forced_split(a, b) for a, b in zip(cs, cs[1:])]
        units.append(dict(unit_id=f'{rec["id"]}-{hour}-{cs[0]["clip_id"]}', recording_id=rec['id'],
                          stream_id=rec['stream_id'], timezone=rec['timezone'], local_hour=hour, clips=cs,
                          candidate_seams=sum(f is None for f in forced),
                          input_bytes=sum(c['size_bytes'] for c in cs)))
    return units


CLIPS_SQL = """SELECT c.id, c.recording_job_id, c.capture_sequence,
 encode(sha256(convert_to(c.capture_lease_token::text,'UTF8')),'hex') AS lease,
 c.object_key, c.etag, c.size_bytes, c.sha256, c.audio_present,
 (extract(epoch from c.clip_start_at)*1000000)::bigint AS start_us,
 (extract(epoch from c.clip_end_at)*1000000)::bigint AS end_us,
 c.purged_at IS NULL AS unpurged,
 EXISTS (SELECT 1 FROM r2_object_retirements t WHERE t.kind='raw' AND t.source_id=c.id) AS retired
FROM recording_clips c WHERE {where} ORDER BY c.clip_start_at, c.id;"""

OUTPUTS_SQL = """SELECT h.recording_id, (extract(epoch from o.start_at)*1000000)::bigint AS start_us,
 (extract(epoch from o.end_at)*1000000)::bigint AS end_us, array_to_string(o.source_clip_ids,' ') AS ids
FROM recording_collation_outputs o JOIN recording_collation_hours h ON h.id=o.collation_hour_id
WHERE h.recording_id IN ({ids});"""

RECORDINGS_SQL = """SELECT r.id, r.stream_id, r.cron_timezone, w.keep_everything FROM recordings r
JOIN nas_media_keep20_windows w USING (stream_id) WHERE r.account_id={account} AND r.id IN ({ids});"""


def clip_row(r: dict) -> dict:
    def opt_int(v):
        return int(v) if v else None
    return dict(clip_id=int(r['id']), recording_job_id=opt_int(r['recording_job_id']),
                capture_sequence=opt_int(r['capture_sequence']), lease=r['lease'], object_key=r['object_key'],
                etag=r['etag'].strip('"'), size_bytes=int(r['size_bytes']), sha256=r['sha256'],
                audio_present=r['audio_present'] == 't', start_us=int(r['start_us']), end_us=int(r['end_us']),
                unpurged=r['unpurged'] == 't', retired=r['retired'] == 't')


def index() -> list:
    return [json.loads(line) for line in INDEX.read_text().splitlines()] if INDEX.exists() else []


def decided_ids() -> set:
    ids = {cid for row in index() for cid in row['clip_ids']}
    for f in glob.glob(CLAIMED):
        ids.update(c['clip_id'] for c in json.loads(Path(f).read_text())['clips'])
    return ids


def exclusions(recordings) -> tuple:
    """({recording: [(start_us, end_us)] of DB outputs}, output member clip ids, decided clip ids), all live."""
    outputs, members = {}, set()
    for r in sql(OUTPUTS_SQL.format(ids=','.join(map(str, recordings)))):
        outputs.setdefault(int(r['recording_id']), []).append((int(r['start_us']), int(r['end_us'])))
        members.update(int(x) for x in r['ids'].split())
    return outputs, members, decided_ids() | set(staged_lineage())


def plan(recordings=RECORDINGS) -> list:
    ids = ','.join(map(str, recordings))
    now_us = int(time.time()) * 1_000_000
    recs = {int(r['id']): dict(id=int(r['id']), stream_id=int(r['stream_id']), timezone=r['cron_timezone'],
                               keep_everything=r['keep_everything'] == 't')
            for r in sql(RECORDINGS_SQL.format(account=ACCOUNT, ids=ids))}
    if sorted(recs) != sorted(recordings) or not all(r['keep_everything'] for r in recs.values()):
        raise SystemExit(f'scope check failed: {sorted(recs)} keep_everything={[r["keep_everything"] for r in recs.values()]}')
    outputs, members, decided = exclusions(recordings)
    units = []
    for rid in recordings:
        clips = [clip_row(r) for r in sql(CLIPS_SQL.format(where=f'c.recording_id={rid}'))]
        units += sorted(plan_recording(recs[rid], clips, outputs.get(rid, []), members, decided, now_us),
                        key=lambda u: u['clips'][0]['start_us'])
    return units


# ---- one unit ------------------------------------------------------------------

def fetch(clip: dict, path: str) -> None:
    """Exact source bytes through Jelly; accepted only at the catalog size and SHA-256."""
    h = hashlib.sha256()
    n = 0
    with open(path, 'xb') as out:
        p = subprocess.Popen(r2_cmd('get', clip['object_key'], clip['etag']), stdout=subprocess.PIPE,
                             stderr=subprocess.PIPE)
        for b in iter(lambda: p.stdout.read(1 << 20), b''):
            out.write(b)
            h.update(b)
            n += len(b)
        err = p.stderr.read().decode(errors='replace')
        rc = p.wait()
    if rc == r2.EXIT_SOURCE:
        raise Refused(f'source {clip["clip_id"]} absent or changed: {err.strip()[:200]}')
    if rc:
        raise Transient(f'fetch {clip["clip_id"]}: exit {rc} {err.strip()[:200]}')
    if (n, h.hexdigest()) != (clip['size_bytes'], clip['sha256']):
        raise Refused(f'source {clip["clip_id"]} differs from its catalog identity')


def stage(key: str, path: str, content_type: str) -> dict:
    size = os.path.getsize(path)
    sha, md5 = hashlib.sha256(), hashlib.md5()
    with open(path, 'rb') as f:
        for b in iter(lambda: f.read(1 << 20), b''):
            sha.update(b)
            md5.update(b)
    with open(path, 'rb') as f:
        p = subprocess.run(r2_cmd('put', key, str(size), sha.hexdigest(), md5.hexdigest(), content_type), stdin=f,
                           capture_output=True, text=True, timeout=7200)
    if p.returncode:
        raise Transient(f'stage {key}: {p.stderr.strip()[-300:]}')
    got = json.loads(p.stdout)
    if (got['key'], got['size_bytes'], got['sha256'], got['etag']) != (key, size, sha.hexdigest(), md5.hexdigest()):
        raise RuntimeError(f'{key}: read-back receipt differs from the local file')
    return got


def still_eligible(unit: dict) -> bool:
    """Admission re-check right before staging: the plan's own exclusions, on live rows, and identical clip rows."""
    rid = unit['recording_id']
    ids = ','.join(str(c['clip_id']) for c in unit['clips'])
    live = {r['clip_id']: r for r in map(clip_row, sql(CLIPS_SQL.format(where=f'c.recording_id={rid} AND c.id IN ({ids})')))}
    outputs, members, decided = exclusions((rid,))
    overlaps = covered_in_time(outputs.get(rid, []))
    return len(live) == len(unit['clips']) and all(
        all(c[k] == v for k, v in r.items()) and admissible(r, overlaps, members, decided)
        for c in unit['clips'] for r in [live[c['clip_id']]])


def part_proof(unit, members, seams, obj, verification, release) -> dict:
    ids = {c['clip_id'] for c in members}
    key = obj['key']
    return dict(
        schema='stoarama.ke-no-clock.proof.v2', unit_id=unit['unit_id'], recording_id=unit['recording_id'],
        stream_id=unit['stream_id'], timezone=unit['timezone'], local_hour=unit['local_hour'],
        join_authority=JOIN_AUTHORITY, object=obj, release=release,
        classifier=dict(entry='classifier85_reject_only_v2.decision via runner.classifier()',
                        source_sha256=pins.FILES['clients/nas-pull/v85r/policy/v85-experiment-20261010/classifier-source/classifier85_reject_only_v2.py'],
                        window_producer='cmd/e5win', window_producer_sha256=pins.E5WIN_SHA256,
                        builder='continuity_join concat, stream copy',
                        builder_sha256=pins.FILES['backend/scripts/gss/continuity_join.py']),
        lineage=[dict(ordinal=i, clip_id=c['clip_id'], original_key=c['object_key'],
                      original_size_bytes=c['size_bytes'], original_sha256=c['sha256'], original_etag_md5=c['etag'],
                      part_key=key, part_sha256=obj['sha256'], start_utc=c['start_utc'], end_utc=c['end_utc'])
                 for i, c in enumerate(members, 1)],
        verdicts=[{k: s.get(k) for k in ('prev_clip_id', 'next_clip_id', 'verdict', 'nominal_join', 'join',
                                         'refused_by', 'db_gap_us')}
                  for s in seams if s['prev_clip_id'] in ids or s['next_clip_id'] in ids],
        verify=verification, explicit_non_actions=NON_ACTIONS)


def file_identity(path) -> dict:
    sha, md5 = hashlib.sha256(), hashlib.md5()
    with open(path, 'rb') as f:
        for b in iter(lambda: f.read(1 << 20), b''):
            sha.update(b)
            md5.update(b)
    return dict(size_bytes=os.path.getsize(path), sha256=sha.hexdigest(), md5=md5.hexdigest())


def write_receipt(unit: dict, body: dict) -> Path:
    path = RECEIPTS / str(unit['recording_id']) / f'{unit["unit_id"]}.json'
    path.parent.mkdir(parents=True, exist_ok=True)
    with open(path, 'x') as f:
        json.dump(dict(schema='stoarama.ke-archive.unit-receipt.v1', unit=unit, **body), f, indent=1, sort_keys=True)
        f.write('\n')
        f.flush()
        os.fsync(f.fileno())
    row = dict(unit_id=unit['unit_id'], recording_id=unit['recording_id'], status=body['status'],
               clip_ids=[c['clip_id'] for c in unit['clips']], input_bytes=unit['input_bytes'],
               staged_bytes=body['staged_bytes'], parts=sum(p['built'] for p in body['parts']),
               refused_parts=sum(not p['built'] for p in body['parts']), singletons=len(body['singletons']),
               receipt=str(path))
    with STATE_LOCK, INDEX.open('a') as f:
        f.write(json.dumps(row) + '\n')
    return path


def process(cj, classifier, unit: dict, release: str) -> Path | None:
    started = time.time()
    if not unit['candidate_seams']:
        return write_receipt(unit, dict(status='raw', seams=[], parts=[], singletons=[c['clip_id'] for c in unit['clips']],
                                        staged_bytes=0, seconds=0, release=release))
    work = tempfile.mkdtemp(prefix='ke-archive-')
    try:
        clips = unit['clips']
        paths = {c['clip_id']: os.path.join(work, f'{c["clip_id"]}.mp4') for c in clips}
        try:
            with ThreadPoolExecutor(FETCH_WORKERS) as pool:
                list(pool.map(lambda c: fetch(c, paths[c['clip_id']]), clips))
        except Refused as e:
            return write_receipt(unit, dict(status='refused', reason=str(e), seams=[], parts=[], singletons=[],
                                            staged_bytes=0, seconds=round(time.time() - started), release=release))
        fetched = time.time()
        seams = e5.decide(cj, classifier, str(E5WIN), clips, paths)
        decided = time.time()
        by_id = {c['clip_id']: c for c in clips}
        gs = e5.groups([c['clip_id'] for c in clips], seams)
        multi = [g for g in gs if len(g) > 1]
        sample = min(multi, key=lambda g: sum(by_id[i]['size_bytes'] for i in g)) if multi else None
        built = []
        for g in multi:
            members = [dict(path=paths[i], media=cj.probe(paths[i])) for i in g]
            out = os.path.join(work, f'part-{g[0]}.mp4')
            proof.concat(cj, [m['path'] for m in members], out, work)
            built.append((g, out, proof.verify(cj, out, members, framemd5=g is sample)))
        verified = time.time()
        if not still_eligible(unit):
            return None  # changed under us: no receipt, replanned next cycle
        parts = []
        for g, out, v in built:
            if not v['ok']:
                parts.append(dict(members=g, built=False, verify=v))
                continue
            ident = file_identity(out)
            key = f'{r2.PREFIX}objects/{ident["sha256"]}.mp4'
            obj = dict(bucket=r2.BUCKET, key=key, size_bytes=ident['size_bytes'], sha256=ident['sha256'],
                       md5_etag=ident['md5'], content_type='video/mp4',
                       checksum_sha256_b64=base64.b64encode(bytes.fromhex(ident['sha256'])).decode())
            media = stage(key, out, 'video/mp4')
            with STATE_LOCK, OBJECTS.open('a') as f:
                f.write(json.dumps(dict(unit_id=unit['unit_id'], key=key, sha256=ident['sha256'], clip_ids=g)) + '\n')
            proof_path = os.path.join(work, f'proof-{g[0]}.json')
            with open(proof_path, 'w') as f:
                json.dump(part_proof(unit, [by_id[i] for i in g], seams, obj, v, release), f, indent=1, sort_keys=True)
                f.write('\n')
            proof_obj = stage(f'{r2.PREFIX}proofs/{ident["sha256"]}.json', proof_path, 'application/json')
            parts.append(dict(members=g, built=True, verify=v, object=media, proof=proof_obj))
        refused = [p for p in parts if not p['built']]
        return write_receipt(unit, dict(
            status='partial' if refused else 'staged', seams=seams, parts=parts,
            singletons=[g[0] for g in gs if len(g) == 1], staged_bytes=sum(p['object']['size_bytes'] for p in parts if p['built']),
            seconds=dict(fetch=round(fetched - started), e5=round(decided - fetched), build_verify=round(verified - decided),
                         stage=round(time.time() - verified)),
            release=release))
    finally:
        shutil.rmtree(work)


# ---- CLI -------------------------------------------------------------------------

def storage_ok() -> bool:
    return subprocess.run([str(Path.home() / '.local/bin/darma'), 'storage', 'check'], capture_output=True).returncode == 0


def cmd_run(a) -> int:
    cj, runner = pins.load()
    pins.check_e5win(E5WIN)
    release = (pins.ROOT / 'REVISION').read_text().strip()
    classifier = e5.Classifier(runner)
    units = [u for u in plan() if not a.recording or u['recording_id'] == a.recording]
    joinable = [u for u in units if u['candidate_seams']][:a.units]
    print(f'plan: {len(units)} units, {sum(u["candidate_seams"] > 0 for u in units)} with joinable seams', flush=True)
    for unit in units:
        if not unit['candidate_seams']:
            process(cj, classifier, unit, release)  # receipt only: nothing to transfer
    stop = threading.Event()

    def one(unit):
        if stop.is_set():
            return
        if not storage_ok():
            stop.set()
            print('storage check failed; stopping', flush=True)
            return
        try:
            path = process(cj, classifier, unit, release)
        except Transient as e:
            stop.set()
            print(f'{unit["unit_id"]}: transient: {e}', flush=True)
            return
        if path:
            r = json.loads(path.read_text())
            print(f'{unit["unit_id"]}: {r["status"]} {len(unit["clips"])} clips, {r["staged_bytes"]} B staged, '
                  f'{len(r["singletons"])} raw singletons, {r["seconds"]}', flush=True)
    with ThreadPoolExecutor(UNIT_WORKERS) as pool:
        list(pool.map(one, joinable))
    return 75 if stop.is_set() else 0


def cmd_plan(a) -> int:
    units = plan()
    by = {}
    for u in units:
        s = by.setdefault(u['recording_id'], [0, 0, 0, 0])
        s[0] += 1
        s[1] += len(u['clips'])
        s[2] += u['input_bytes']
        s[3] += u['input_bytes'] if u['candidate_seams'] else 0
    if a.json:
        json.dump(units, sys.stdout)
        return 0
    print('recording\tunits\tclips\tTB\tjoinable_TB')
    for rid in RECORDINGS:
        s = by.get(rid, [0, 0, 0, 0])
        print(f'{rid}\t{s[0]}\t{s[1]}\t{s[2] / 1e12:.3f}\t{s[3] / 1e12:.3f}')
    return 0


def cmd_status(a) -> int:
    rows = index()
    status = {}
    for r in rows:
        status[r['status']] = status.get(r['status'], 0) + 1
    print(json.dumps(dict(units=len(rows), clips=sum(len(r['clip_ids']) for r in rows),
                          input_bytes=sum(r['input_bytes'] for r in rows),
                          staged_bytes=sum(r['staged_bytes'] for r in rows), parts=sum(r['parts'] for r in rows),
                          refused_parts=sum(r['refused_parts'] for r in rows),
                          singletons=sum(r['singletons'] for r in rows), by_status=status), indent=1))
    return 0


def main(argv=None) -> int:
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    sub = ap.add_subparsers(dest='cmd', required=True)
    p = sub.add_parser('plan')
    p.add_argument('--json', action='store_true')
    p.set_defaults(fn=cmd_plan)
    p = sub.add_parser('run')
    p.add_argument('--units', type=int, required=True, help='stop after this many units with joinable seams')
    p.add_argument('--recording', type=int, choices=RECORDINGS)
    p.set_defaults(fn=cmd_run)
    sub.add_parser('status').set_defaults(fn=cmd_status)
    a = ap.parse_args(argv)
    return a.fn(a)


if __name__ == '__main__':
    sys.exit(main())
