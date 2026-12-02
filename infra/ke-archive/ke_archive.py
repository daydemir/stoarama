#!/usr/bin/env python3
"""Keep Everything archive: stitch the clockless KE recordings onto R2, one hour at a time.

  ke_archive.py plan [--json]     the live, read-only plan: every uncovered local hour
  ke_archive.py run --units N     plan, then fetch -> E5 -> build -> prove -> stage N units
  ke_archive.py status            totals from the local receipts

Scope is PLAN.md 337 only: the 15 KE recordings without a usable clock profile,
where the shipped E5 classifier is the join authority (archive-only; Mooney's ruling
b2: the measured rule with overlap and unknown split, per-join upper 0.080094%). PLAN 337, verbatim: "Every
disputed, unknown, overlap or jump-disagreement seam stays split; the exception
never widens a join." Only closed hours are planned. Output is one file per local hour at most; real gaps stay separate.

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
import enum
import glob
import hashlib
import fcntl
import http.client
import io
import queue
import json
import os
import shlex
import shutil
import subprocess
import sys
import tempfile
import threading
import time
from collections import Counter
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path
from zoneinfo import ZoneInfo

sys.path.insert(0, str(Path(__file__).resolve().parent))
import e5  # noqa: E402
import pins  # noqa: E402
import r2  # noqa: E402
import worker  # noqa: E402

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
PARITY_SOURCES = str(Path.home() / 'ke-archive-unit/unit-*/e5-decisions.json')  # Mac E5, measured toolchain
CLAIMED = str(Path.home() / 'ke-archive-unit/unit-*/engine-worklist.json')  # hand-built units in flight
HOUR_GRACE_US = 24 * 3600 * 1_000_000  # an hour is planned only this long after it ends: late clips land first
FETCH_WORKERS = 4
DROPLET_KEY = str(Path.home() / '.ssh/ke-stitch-20261202')
DROPLET_TOOLS = '/opt/collate/bin'  # the pinned FFmpeg N-126239 that cloud-init installs and verifies
DROPLET_WORKER = (f'cd ~ && exec env PATH={DROPLET_TOOLS}:/usr/bin:/bin FFMPEG_BIN={DROPLET_TOOLS}/ffmpeg '
                  f'FFPROBE_BIN={DROPLET_TOOLS}/ffprobe python3 -I ke-archive/release/infra/ke-archive/worker.py ')
TRANSIENT_LIMIT = 3  # one slow or unreachable unit never blocks the rest; three in a run is an outage
SOURCE_TTL_S = 3600  # fetches start within minutes of minting
PUT_TTL_S = 3600
# A one-byte read warms the whole R2 object for any reader within a minute, and it stays warm for hours
# (measured 2026-12-02 on 431 and 434: a cold full GET took 5.8-10.7 s median and up to 770 s, and 0.6-0.9 s
# a minute after a one-byte read, from the droplet or from home). Each dispatch warms the unit two waves ahead.
PREWARM_S = 60
PREWARM_WORKERS = 16
PREWARM_TIMEOUT_S = 30  # the read only has to reach R2; a slow one is just a miss
HALT = STATE / 'HALT'
GUARD_EXPECTED = dict(probe_wrong_bytes=400, missing_if_none_match=403, second_put=412, stale_if_match=412,
                      fresh_stored=False, fixed_identity=True, fixed_readback=True)
GUARD_PROBE = STATE / 'guard-probe.json'  # the one fixed guard-probe object (64 random bytes), created once
GUARD_LOG = STATE / 'guard-proofs.jsonl'  # every guard proof: worker, probe keys, statuses
PARITY = STATE / 'parity'
DRY = STATE / 'dry'  # build-only receipts: never indexed, never decide anything
KNOWN_DROPLETS = str(Path.home() / '.ssh/known_hosts')  # droplet host keys, pinned by the controller
UNIT_WORKERS = 2  # one unit downloads while another uploads; the home WAN is the limit
STATE_LOCK = threading.Lock()  # receipts index and lineage cache
JOIN_AUTHORITY = {
    'rule': f'the measured E5 rule (join = classifier nomination) with PLAN.md 337 split: verdict in '
            f'{sorted(e5.JOIN_VERDICTS)} AND equal media AND the metadata gate AND no shipped collation split reason; '
            f'overlap, unknown and everything else split',
    'rule_source': 'infra/ke-archive/e5.py screen()',
    'rule_source_sha256': pins.sha256_file(Path(e5.__file__)),
    'measured_rule': 'records/finish-plan-20261117/gss-delivery/false-join-e5-20261130/scripts/runcls.py:84 '
                     "join=bool(r.get('nomination'))",
    'ruling': 'Mooney ruling (b), relayed 2026-12-02: join on the pooled E5 rule as measured; PLAN 337 split holds. '
              'Mooney b2 (~17:15Z): "It obeys PLAN 337\'s split list and joins strictly fewer real skips (88 vs 102). '
              'Deniz\'s intent is about not hiding skips, so fewer absolute false joins wins over a prettier ratio. '
              'Record 0.080094% per join in every proof." Final ruling b2 relayed 2026-12-02. A nominated jump or '
              'low_motion seam stays joinable; only overlap and unknown split ("jump-disagreement" is the '
              'evidence-disagreement refusal).',
    'source': 'PLAN.md line 337 (November 30, clockless KE archive exception); Deniz verbatim, Nov 30: "Stitch anyway"; '
              'Nov 26: "safety is important not to stitch things that are actually skips in time.. but otherwise do '
              'relaly want things as stitched as possible"',
    'scope': 'KE archive only; not delivery, not Best-14',
    # Both bounds with their methods, each reproduced from the labelled set by the tests.
    'rule_bound': {'per_join_upper_pct': 0.080094,
                   'method': 'this rule on all 414 skips and 47 controls, overlap and unknown split (Mooney b2): '
                             'skips 88/414 joined (CP95 upper 24.83%), controls 37/47 (CP95 lower 66.59%), '
                             'prevalence upper 0.214764%'},
    'approved_bound': {'per_join_upper_pct': 0.067476,
                       'method': 'reference: approved pooled E5 rule as measured (join = nomination; PLAN 337): '
                                 'skips 102/414 joined (CP95 upper 28.3712%), controls 46/47 (CP95 lower 90.2999%), '
                                 'prevalence upper 0.214764%'},
    'per_stream_rate_measured': False,
}
NON_ACTIONS = ['no DB write or registration', 'no K v4 row', 'no NAS change', 'no raw retirement or delete',
               'no credential movement', 'single clips not uploaded']


class Order(enum.Enum):
    LARGEST = 'largest'  # recordings by joinable input bytes, most first
    GIVEN = 'given'  # recordings in the order listed


def ordered(units: list, recordings: tuple, order: Order) -> list:
    """The units of `recordings` only, one recording after another in `order`, each in time order."""
    chosen = [u for u in units if u['recording_id'] in recordings]
    joinable = {rid: sum(u['input_bytes'] for u in chosen if u['recording_id'] == rid and u['candidate_seams'])
                for rid in recordings}
    rank = ({rid: i for i, rid in enumerate(recordings)} if order is Order.GIVEN
            else {rid: i for i, rid in enumerate(sorted(recordings, key=lambda r: -joinable[r]))})
    return sorted(chosen, key=lambda u: (rank[u['recording_id']], u['clips'][0]['start_us']))


def recording_list(text: str) -> tuple:
    ids = tuple(int(x) for x in text.split(','))
    if not ids or set(ids) - set(RECORDINGS) or len(set(ids)) != len(ids):
        raise argparse.ArgumentTypeError(f'recordings must be distinct members of {RECORDINGS}')
    return ids


class Transient(Exception):
    """Network or host trouble: no receipt, the unit is retried next cycle."""


class Refused(Exception):
    """A deterministic refusal recorded in the unit's receipt."""


# ---- Jelly: read-only SQL and R2 ------------------------------------------------

def ssh(remote: str) -> list:
    return ['ssh', '-o', 'BatchMode=yes', '-o', 'ConnectTimeout=20', JELLY, remote]


def r2_cmd(*args) -> list:
    """The one route to R2 with a credential: fetch, create-only stage with read-back, and lineage all run the
    r2.py CLI here. Everything else reaches R2 only on presigned capabilities (workers, and prewarm's reads).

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
    # hour.go excludes a clip whose object key or SHA-256 repeats an earlier one in its hour. Here every
    # copy of a key or SHA-256 repeated anywhere in the recording's catalog is marked, admissible or not.
    seen = Counter(x for c in clips for x in (('key', c['object_key']), ('sha', c['sha256'])))
    hours = {}
    for i, c in enumerate(clips):
        if (admissible(c, overlaps, members, decided)
                and hour_end_us(c['start_us'], rec['timezone']) + HOUR_GRACE_US <= now_us):
            c = dict(c, catalog_index=i, recording_id=rec['id'], start_utc=utc(c['start_us']), end_utc=utc(c['end_us']),
                     duplicate=seen['key', c['object_key']] > 1 or seen['sha', c['sha256']] > 1)
            hours.setdefault(local_hour(c['start_us'], rec['timezone']), []).append(c)
    units = []
    for hour, cs in hours.items():
        forced = [e5.forced_split(a, b) for a, b in zip(cs, cs[1:])]
        units.append(dict(unit_id=f'{rec["id"]}-{hour}-{cs[0]["clip_id"]}', recording_id=rec['id'],
                          stream_id=rec['stream_id'], timezone=rec['timezone'], local_hour=hour, clips=cs,
                          candidate_seams=sum(f is None for f in forced),
                          input_bytes=sum(c['size_bytes'] for c in cs)))
    return units


CLIPS_SQL = """SELECT c.id, c.recording_id, c.recording_job_id, c.capture_sequence, coalesce(c.capture_attempt_id::text, '') AS attempt,
 encode(sha256(convert_to(c.capture_lease_token::text,'UTF8')),'hex') AS lease,
 c.object_key, c.etag, c.size_bytes, c.sha256, c.audio_present, coalesce(r.clip_duration_sec, 0)::float8 AS nominal_s,
 (extract(epoch from c.clip_start_at)*1000000)::bigint AS start_us,
 (extract(epoch from c.clip_end_at)*1000000)::bigint AS end_us,
 c.purged_at IS NULL AS unpurged,
 EXISTS (SELECT 1 FROM r2_object_retirements t WHERE t.kind='raw' AND t.source_id=c.id) AS retired
FROM recording_clips c JOIN recordings r ON r.id = c.recording_id WHERE {where} ORDER BY c.clip_start_at, c.id;"""

OUTPUTS_SQL = """SELECT h.recording_id, (extract(epoch from o.start_at)*1000000)::bigint AS start_us,
 (extract(epoch from o.end_at)*1000000)::bigint AS end_us, array_to_string(o.source_clip_ids,' ') AS ids
FROM recording_collation_outputs o JOIN recording_collation_hours h ON h.id=o.collation_hour_id
WHERE h.recording_id IN ({ids});"""

RECORDINGS_SQL = """SELECT r.id, r.stream_id, r.cron_timezone, w.keep_everything FROM recordings r
JOIN nas_media_keep20_windows w USING (stream_id) WHERE r.account_id={account} AND r.id IN ({ids});"""


def clip_row(r: dict) -> dict:
    def opt_int(v):
        return int(v) if v else None
    return dict(clip_id=int(r['id']), recording_id=int(r['recording_id']), recording_job_id=opt_int(r['recording_job_id']),
                capture_sequence=opt_int(r['capture_sequence']), attempt=r['attempt'], lease=r['lease'], object_key=r['object_key'],
                etag=r['etag'].strip('"'), size_bytes=int(r['size_bytes']), sha256=r['sha256'],
                audio_present=r['audio_present'] == 't', nominal_s=float(r['nominal_s']), start_us=int(r['start_us']), end_us=int(r['end_us']),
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
    if n < clip['size_bytes']:  # R2 dropped a cold read mid-body: retried next cycle, never a refusal
        raise Transient(f'fetch {clip["clip_id"]}: {n} of {clip["size_bytes"]} bytes')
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


def part_proof(unit, members, seams, obj, verification, release, tools) -> dict:
    ids = {c['clip_id'] for c in members}
    key = obj['key']
    return dict(
        schema='stoarama.ke-no-clock.proof.v2', unit_id=unit['unit_id'], recording_id=unit['recording_id'],
        stream_id=unit['stream_id'], timezone=unit['timezone'], local_hour=unit['local_hour'],
        join_authority=JOIN_AUTHORITY, object=obj, release=release, tools=tools,
        classifier=dict(entry='classifier85_reject_only_v2.decision via runner.classifier()',
                        source_sha256=pins.FILES['clients/nas-pull/v85r/policy/v85-experiment-20261010/classifier-source/classifier85_reject_only_v2.py'],
                        window_producer='cmd/e5win', window_producer_sha256=tools['e5win_sha256'],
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


def write_receipt(unit: dict, body: dict, dry: Path | None = None) -> Path:
    """The unit's receipt. A dry (build-only) receipt goes under `dry` and is never indexed, so it decides nothing."""
    path = (dry or RECEIPTS) / str(unit['recording_id']) / f'{unit["unit_id"]}.json'
    path.parent.mkdir(parents=True, exist_ok=True)
    with open(path, 'x') as f:
        json.dump(dict(schema='stoarama.ke-archive.unit-receipt.v1', unit=unit, **body), f, indent=1, sort_keys=True)
        f.write('\n')
        f.flush()
        os.fsync(f.fileno())
    if dry:
        return path
    row = dict(unit_id=unit['unit_id'], recording_id=unit['recording_id'], status=body['status'],
               clip_ids=[c['clip_id'] for c in unit['clips']], input_bytes=unit['input_bytes'],
               staged_bytes=body['staged_bytes'], parts=sum(p['built'] for p in body['parts']),
               refused_parts=sum(not p['built'] for p in body['parts']), singletons=len(body['singletons']),
               receipt=str(path))
    with STATE_LOCK, INDEX.open('a') as f:
        f.write(json.dumps(row) + '\n')
    return path


def raw_receipt(unit: dict, release: str) -> Path:
    """A unit without a joinable seam: every clip stays raw and nothing is transferred."""
    return write_receipt(unit, dict(status='raw', seams=[], parts=[], singletons=[c['clip_id'] for c in unit['clips']],
                                    staged_bytes=0, seconds=0, release=release))


def refused_receipt(unit: dict, reason: str, release: str, started: float, dry: Path | None = None) -> Path:
    return write_receipt(unit, dict(status='refused', reason=reason, seams=[], parts=[], singletons=[],
                                    staged_bytes=0, seconds=round(time.time() - started), release=release), dry)


def journal(row: dict) -> None:
    """Every object upload, intent first: an object whose proof never landed is always findable here."""
    with STATE_LOCK, OBJECTS.open('a') as f:
        f.write(json.dumps(row) + '\n')
        f.flush()
        os.fsync(f.fileno())


def finish(unit: dict, seams: list, gs: list, built: list, stage_part, release: str, tools: dict, seconds: dict,
           dry: Path | None = None):
    """Re-check admission, stage every proved part with its proof, write the receipt. None: replan next cycle.

    built: [{members, verify, size_bytes, sha256, md5, ...}]; stage_part(part, key) stages the media
    create-only with a full read-back and returns its verified identity. With `dry`, nothing is
    staged and the unindexed receipt records what would have been.
    """
    if dry:
        return write_receipt(unit, dict(status='built', seams=seams, groups=gs, singletons=[g[0] for g in gs if len(g) == 1],
                                        parts=[dict(p, built=p['verify']['ok'] and p['size_bytes'] <= r2.MAX_PUT,
                                                    staged=False) for p in built],
                                        staged_bytes=0, seconds=seconds, release=release, tools=tools), dry)
    if not still_eligible(unit):
        return None
    by_id = {c['clip_id']: c for c in unit['clips']}
    started = time.time()
    parts = []
    for p in built:
        if not p['verify']['ok'] or p['size_bytes'] > r2.MAX_PUT:
            parts.append(dict(members=p['members'], built=False, verify=p['verify'],
                              refused_by='verify' if not p['verify']['ok'] else 'over_single_put_limit'))
            continue
        key = f'{r2.PREFIX}objects/{p["sha256"]}.mp4'
        obj = dict(bucket=r2.BUCKET, key=key, size_bytes=p['size_bytes'], sha256=p['sha256'], md5_etag=p['md5'],
                   content_type='video/mp4', checksum_sha256_b64=base64.b64encode(bytes.fromhex(p['sha256'])).decode())
        if HALT.exists():
            raise Halt('HALT appeared while this unit was running')
        journal(dict(state='putting', unit_id=unit['unit_id'], key=key, sha256=p['sha256'], clip_ids=p['members']))
        media = stage_part(p, key)
        journal(dict(state='staged', unit_id=unit['unit_id'], key=key, sha256=p['sha256']))
        with tempfile.NamedTemporaryFile('w', suffix='.json') as f:
            json.dump(part_proof(unit, [by_id[i] for i in p['members']], seams, obj, p['verify'], release, tools), f,
                      indent=1, sort_keys=True)
            f.write('\n')
            f.flush()
            proof_obj = stage(f'{r2.PREFIX}proofs/{p["sha256"]}.json', f.name, 'application/json')
        parts.append(dict(members=p['members'], built=True, verify=p['verify'], object=media, proof=proof_obj))
    return write_receipt(unit, dict(
        status='partial' if any(not p['built'] for p in parts) else 'staged', seams=seams, parts=parts,
        singletons=[g[0] for g in gs if len(g) == 1], staged_bytes=sum(p['object']['size_bytes'] for p in parts if p['built']),
        seconds=dict(seconds, stage=round(time.time() - started)), release=release, tools=tools))


def process(cj, classifier, unit: dict, release: str) -> Path | None:
    """Home path: everything on this machine, sources and staging through the Jelly relay."""
    started = time.time()
    if not unit['candidate_seams']:
        return raw_receipt(unit, release)
    work = tempfile.mkdtemp(prefix='ke-archive-')
    try:
        clips = unit['clips']
        paths = {c['clip_id']: os.path.join(work, f'{c["clip_id"]}.mp4') for c in clips}
        try:
            with ThreadPoolExecutor(FETCH_WORKERS) as pool:
                list(pool.map(lambda c: fetch(c, paths[c['clip_id']]), clips))
        except Refused as e:
            return refused_receipt(unit, str(e), release, started)
        fetched = time.time()
        seams, gs, built, seconds = worker.build_unit(cj, classifier, str(E5WIN), clips, paths, work)
        parts = [dict(members=g, verify=v, path=out, **worker.file_identity(out)) for g, out, v in built]
        return finish(unit, seams, gs, parts, lambda p, key: stage(key, p['path'], 'video/mp4'), release,
                      worker.tools(cj), dict(seconds, fetch=round(fetched - started)))
    finally:
        shutil.rmtree(work)


# ---- cloud path: a credential-less droplet worker, capabilities minted on Jelly --------

class Halt(Exception):
    """R2 or a worker contradicted a guarantee: nothing runs again until a person removes HALT."""


def droplet_ssh(host: str, remote: str) -> list:
    # Keepalives: a worker call is silent for many minutes and the home NAT drops idle TCP, which left
    # one finished call waiting forever (ke-stitch-2, 432-2026-08-07T19). A dead link now fails in ~2 min.
    return ['ssh', '-i', DROPLET_KEY, '-o', 'BatchMode=yes', '-o', 'ConnectTimeout=20',
            '-o', 'ServerAliveInterval=30', '-o', 'ServerAliveCountMax=4',
            '-o', 'StrictHostKeyChecking=yes', '-o', f'UserKnownHostsFile={KNOWN_DROPLETS}', f'root@{host}', remote]


def worker_call(host: str, cmd: str, req: dict, timeout: int = 7200) -> dict:
    """One worker command; the request (with its capabilities) goes on stdin only."""
    try:
        p = subprocess.run(droplet_ssh(host, DROPLET_WORKER + cmd), input=json.dumps(req), capture_output=True, text=True,
                           timeout=timeout)
    except subprocess.TimeoutExpired:
        raise Transient(f'worker {host} {cmd}: no reply in {timeout} s') from None
    if p.returncode:
        raise Transient(f'worker {host} {cmd}: exit {p.returncode} {worker.SIGNATURE.sub("X-Amz-<redacted>", p.stderr.strip()[-300:])}')
    return json.loads(p.stdout)


def presign(requests: list, expires: int) -> list:
    p = subprocess.run(r2_cmd('presign'), input=json.dumps(dict(expires=expires, requests=requests)),
                       capture_output=True, text=True, timeout=300)
    if p.returncode:
        raise Transient('presign: ' + worker.SIGNATURE.sub('X-Amz-<redacted>', p.stderr.strip()[-300:]))
    caps = json.loads(p.stdout)
    if len(caps) != len(requests):
        raise RuntimeError('presign returned a different number of capabilities')
    return caps


def prewarm(units: list) -> int:
    """A one-byte read of every clip of `units`; returns how many R2 did not answer 206 (they just fetch cold)."""
    caps = presign([dict(op='source', key=c['object_key'], etag=c['etag']) for u in units for c in u['clips']],
                   SOURCE_TTL_S)

    def touch(cap: dict) -> bool:
        try:
            r = worker.send(cap, headers=dict(cap['headers'], Range='bytes=0-0'), timeout=PREWARM_TIMEOUT_S)
            r.read()
            return r.status == 206
        except (OSError, http.client.HTTPException):
            return False
    with ThreadPoolExecutor(PREWARM_WORKERS) as p:
        return sum(not ok for ok in p.map(touch, caps))


def jelly_head(key: str) -> dict | None:
    p = subprocess.run(r2_cmd('head', key), capture_output=True, text=True, timeout=300)
    if p.returncode:
        raise Transient(f'head {key}: {p.stderr.strip()[-300:]}')
    return json.loads(p.stdout)


def guard_probe() -> tuple:
    """(64 random bytes, their guard-probe key, its create request): never under objects/ or proofs/."""
    probe = os.urandom(64)
    sha = hashlib.sha256(probe).hexdigest()
    key = f'{r2.PREFIX}guard-probe/{sha}.bin'
    return probe, key, dict(op='create', key=key, size=len(probe), sha256=sha, content_type='application/octet-stream')


def prove_guards(host: str, create_fixed: bool) -> dict:
    """R2 enforces every signed condition, proved from `host` on guard-probe objects only; Halt otherwise.

    The fixed probe is created once (`guard --create-fixed`, the canary) and is the only object
    this ever stores. Each run then proves the refusals again before any unit starts.
    """
    if create_fixed == GUARD_PROBE.exists():
        raise SystemExit(f'{GUARD_PROBE} ' + ('already exists' if create_fixed else 'is missing: run guard --create-fixed'))
    if create_fixed:
        probe, key, _ = guard_probe()
        fixed = dict(hex=probe.hex(), key=key, md5=hashlib.md5(probe).hexdigest())
    else:
        fixed = json.loads(GUARD_PROBE.read_text())
    fixed_bytes = bytes.fromhex(fixed['hex'])
    fresh, fresh_key, fresh_req = guard_probe()
    caps = presign([fresh_req, dict(guard_probe_request(fixed_bytes, fixed['key'])),
                    dict(op='readback', key=fixed['key'], etag='0' * 32),
                    dict(op='readback', key=fixed['key'], etag=fixed['md5'])], PUT_TTL_S)
    r = worker_call(host, 'guard', dict(fresh_hex=fresh.hex(), fresh_create=caps[0], fixed_hex=fixed['hex'],
                                        fixed_create=caps[1], fixed_stale=caps[2], fixed_readback=caps[3],
                                        create_fixed=create_fixed))
    if 'failure' in r:
        raise Halt(f'guard proof on {host}: {r["failure"]}')
    sha = hashlib.sha256(fixed_bytes).hexdigest()
    found = dict(r['guards'], fresh_stored=jelly_head(fresh_key) is not None,
                 fixed_identity=jelly_head(fixed['key']) == dict(size_bytes=64, etag=fixed['md5'], metadata_sha256=sha,
                                                                 checksum_sha256=base64.b64encode(bytes.fromhex(sha)).decode()),
                 fixed_readback=r['readback'] == dict(size_bytes=64, sha256=sha, etag=fixed['md5']))
    want = dict(GUARD_EXPECTED, **({'create_fixed': 200} if create_fixed else {}))
    record = dict(at=datetime.datetime.now(datetime.timezone.utc).isoformat(), worker=host, fixed_key=fixed['key'],
                  fresh_key=fresh_key, found=found, ok=found == want)
    with STATE_LOCK, GUARD_LOG.open('a') as f:
        f.write(json.dumps(record) + '\n')
    if found != want:
        raise Halt(f'R2 guard proof failed from {host}: {found} != {want}')
    if create_fixed:  # recorded only once R2 holds it exactly
        GUARD_PROBE.write_text(json.dumps(fixed) + '\n')
    return record


def guard_probe_request(probe: bytes, key: str) -> dict:
    return dict(op='create', key=key, size=len(probe), sha256=hashlib.sha256(probe).hexdigest(),
                content_type='application/octet-stream')


# Worker failures that contradict a guarantee rather than a network hiccup: they halt.
CONTRADICTIONS = ('part_identity', 'readback_mismatch')
REFUSALS = tuple(f'{op}_http_{code}' for op in ('put', 'readback') for code in (400, 403, 404, 412))  # 5xx stays Transient


def stage_remote(host: str, unit: dict, p: dict, key: str) -> dict:
    """Create-only PUT and full read-back on the droplet, then Jelly's own HEAD of the stored identity."""
    want = dict(size_bytes=p['size_bytes'], etag=p['md5'], checksum_sha256=base64.b64encode(bytes.fromhex(p['sha256'])).decode(),
                metadata_sha256=p['sha256'])
    caps = presign([dict(op='create', key=key, size=p['size_bytes'], sha256=p['sha256'], content_type='video/mp4'),
                    dict(op='readback', key=key, etag=p['md5'])], PUT_TTL_S)
    part = dict(file=p['file'], size_bytes=p['size_bytes'], sha256=p['sha256'], create=caps[0], readback=caps[1])
    r = worker_call(host, 'stage', dict(unit_id=unit['unit_id'], parts=[part]))
    if 'failure' in r:
        f = r['failure']
        if f in CONTRADICTIONS or f in REFUSALS:
            raise Halt(f'stage {key} on {host}: {f}')
        raise Transient(f'stage {key} on {host}: {f}')
    s = r['staged'][0]
    head = jelly_head(key)
    if head != want or s['readback'] != dict(size_bytes=p['size_bytes'], sha256=p['sha256'], etag=p['md5']):
        raise Halt(f'{key}: stored identity {head} / read-back {s["readback"]} differs from {want}')
    return dict(key=key, size_bytes=head['size_bytes'], sha256=p['sha256'], etag=head['etag'],
                checksum_sha256=head['checksum_sha256'], metadata_sha256=head['metadata_sha256'], created=s['created'],
                verified_by=f'droplet {host} streamed full GET + Jelly HEAD')


def process_cloud(host: str, unit: dict, release: str, dry: Path | None, parity_tools: dict | None) -> Path | None:
    started = time.time()
    if not unit['candidate_seams']:
        return raw_receipt(unit, release)
    caps = presign([dict(op='source', key=c['object_key'], etag=c['etag']) for c in unit['clips']], SOURCE_TTL_S)
    try:
        r = worker_call(host, 'build', dict(unit=unit, sources={str(c['clip_id']): cap for c, cap in zip(unit['clips'], caps)}))
        if r.get('failure') in worker.SOURCE_REFUSALS:
            result = refused_receipt(unit, f'{r["failure"]} clip {r["clip_id"]}', release, started, dry)
        elif 'failure' in r:
            raise Transient(f'build {unit["unit_id"]} on {host}: {r["failure"]} clip {r.get("clip_id")} {r.get("detail", "")}')
        else:
            rule_identity(r['tools'])
            if parity_tools is not None and instrument(r['tools']) != parity_tools:
                raise Halt(f'{host} built with {instrument(r["tools"])}, parity passed with {parity_tools}')
            result = finish(unit, r['seams'], r['groups'], r['parts'], lambda p, key: stage_remote(host, unit, p, key),
                            release, dict(r['tools'], worker=host),
                            dict(r['seconds'], worker_call=round(time.time() - started)), dry)
    except BaseException:
        try:  # the original failure stands; a failed cleanup only leaves scratch on the droplet
            worker_call(host, 'clean', dict(unit_id=unit['unit_id']))
        except Exception as e:  # noqa: BLE001
            print(f'{unit["unit_id"]}: cleanup on {host} failed too: {type(e).__name__}', flush=True)
        raise
    worker_call(host, 'clean', dict(unit_id=unit['unit_id']))
    return result


# ---- CLI -------------------------------------------------------------------------

def storage_ok() -> bool:
    return subprocess.run([str(Path.home() / '.local/bin/darma'), 'storage', 'check'], capture_output=True).returncode == 0


def exclusive() -> object:
    """One controller at a time: a second run or parity exits instead of racing the first."""
    STATE.mkdir(exist_ok=True)
    f = open(STATE / 'run.lock', 'w')
    try:
        fcntl.flock(f, fcntl.LOCK_EX | fcntl.LOCK_NB)
    except BlockingIOError:
        raise SystemExit('another ke_archive run holds the lock')
    if HALT.exists():
        raise SystemExit(f'halted: {HALT.read_text().strip()} (a person removes {HALT} after reviewing)')
    return f


def halt(reason: str) -> None:
    with HALT.open('a') as f:  # the first reason stays first
        f.write(f'{datetime.datetime.now(datetime.timezone.utc).isoformat()} {reason}\n')
    print(f'HALT: {reason}', flush=True)


def cmd_run(a) -> int:
    lock = exclusive()  # noqa: F841 (held until exit)
    release = (pins.ROOT / 'REVISION').read_text().strip()
    if pins.mismatches():
        raise SystemExit('pinned shipped code differs: ' + ', '.join(pins.mismatches()))
    dry = DRY / time.strftime('%Y%m%dT%H%M%SZ', time.gmtime()) if a.build_only else None
    if a.build_only and not a.worker:
        raise SystemExit('--build-only is for droplet workers')
    if a.worker:
        # Each --worker is one unit slot: a droplet listed N times runs N units at once.
        parity = {h: None if dry else passed_parity(h) for h in dict.fromkeys(a.worker)}
        try:
            for h in parity if not dry else ():
                prove_guards(h, create_fixed=False)
        except Halt as e:
            halt(str(e))
            return 2
        hosts = queue.Queue()
        for h in a.worker:
            hosts.put(h)

        def run_unit(unit):
            host = hosts.get()
            try:
                return process_cloud(host, unit, release, dry, parity[host])
            finally:
                hosts.put(host)
        slots = len(a.worker)
    else:
        cj, runner = pins.load()
        pins.check_e5win(E5WIN)
        classifier = e5.Classifier(runner)

        def run_unit(unit):
            if not storage_ok():
                raise Transient('storage check failed')
            return process(cj, classifier, unit, release)
        slots = UNIT_WORKERS
    units = ordered(plan(a.recordings), a.recordings, a.order)
    joinable = [u for u in units if u['candidate_seams']][:a.units]
    print(f'plan: {len(units)} units, {sum(u["candidate_seams"] > 0 for u in units)} with joinable seams', flush=True)
    for unit in units if not dry else ():
        if not unit['candidate_seams']:
            raw_receipt(unit, release)  # nothing to transfer
    stop = threading.Event()
    transients = []
    ahead = 2 * slots  # the unit warmed at each dispatch starts about two unit-lengths later
    dispatched = set()
    warmer = ThreadPoolExecutor(1)

    def warm(first: int, last: int) -> None:
        """Best effort by design: the fetch still checks size and SHA-256 and resumes a cold read."""
        batch = [u for j, u in enumerate(joinable[first:last], first) if j not in dispatched]
        try:
            missed = prewarm(batch) if batch else 0
        except Exception as e:  # noqa: BLE001
            print('prewarm: ' + worker.SIGNATURE.sub('X-Amz-<redacted>', f'{type(e).__name__}: {e}'), flush=True)
            return
        if missed:
            print(f'prewarm: {missed} clips not warmed', flush=True)
    warm(0, ahead)
    if joinable:
        time.sleep(PREWARM_S)

    def one(i):
        unit = joinable[i]
        if stop.is_set():
            return
        dispatched.add(i)
        warmer.submit(warm, i + ahead, i + ahead + 1)
        try:
            path = run_unit(unit)
        except Transient as e:  # this unit only: no receipt, retried next cycle; an outage stops the run
            with STATE_LOCK:
                transients.append(unit['unit_id'])
                if len(transients) >= TRANSIENT_LIMIT:
                    stop.set()
            print(f'{unit["unit_id"]}: transient: {e}', flush=True)
            return
        except Halt as e:
            stop.set()
            halt(f'{unit["unit_id"]}: {e}')
            return
        if path:
            r = json.loads(path.read_text())
            print(f'{unit["unit_id"]}: {r["status"]} {len(unit["clips"])} clips, {r["staged_bytes"]} B staged, '
                  f'{len(r["singletons"])} raw singletons, {r["seconds"]}', flush=True)
    try:
        with ThreadPoolExecutor(slots) as pool:
            list(pool.map(one, range(len(joinable))))
    finally:  # a warm-up queued for a unit that is done, stopped or halted is pointless
        warmer.shutdown(wait=False, cancel_futures=True)
    return 2 if HALT.exists() else 75 if transients or stop.is_set() else 0


INSTRUMENT = ('platform', 'ffmpeg_sha256', 'ffprobe_sha256', 'e5win_sha256', 'revision')


def instrument(tools: dict) -> dict:
    """What makes a worker's E5 the instrument parity measured: binaries, platform and code revision."""
    return {k: tools[k] for k in INSTRUMENT}


def rule_identity(tools: dict) -> None:
    """The worker's deciding e5.py must be the rule every proof names."""
    if tools['e5_sha256'] != JOIN_AUTHORITY['rule_source_sha256']:
        raise Halt(f'worker decided with e5.py {tools["e5_sha256"]}, proofs name {JOIN_AUTHORITY["rule_source_sha256"]}')


def passed_parity(host: str) -> dict:
    """The instrument of the latest parity report for `host`; staging refuses without a passing one."""
    reports = sorted(PARITY.glob(f'{host}-*.json'))
    if not reports:
        raise SystemExit(f'no parity report for {host}: run parity --worker {host} first')
    r = json.loads(reports[-1].read_text())
    if not r['passed']:
        raise SystemExit(f'latest parity for {host} failed: {reports[-1]}')
    return instrument(r['tools'])


def join_eligible(d: dict) -> bool:
    """What E5 contributes to a join under this pipeline's rule (media equality is checked separately)."""
    return bool(d['nominal_join']) and d['verdict'] in e5.JOIN_VERDICTS


def compare(mac: list, cloud: list) -> dict:
    """Seam-by-seam parity. A seam the Mac would not join that the worker would is a failure."""
    theirs = {(d['prev_clip_id'], d['next_clip_id']): d for d in cloud}
    rows = []
    for m in mac:
        c = theirs[(m['prev_clip_id'], m['next_clip_id'])]
        diffs = {k: abs(v - c['frame_match'][k]) for k, v in m['frame_match'].items()
                 if isinstance(v, (int, float)) and not isinstance(v, bool) and isinstance(c.get('frame_match', {}).get(k), (int, float))} \
            if c.get('frame_match') else {}
        rows.append(dict(prev_clip_id=m['prev_clip_id'], next_clip_id=m['next_clip_id'], mac_verdict=m['verdict'],
                         cloud_verdict=c['verdict'], mac_nominal=m['nominal_join'], cloud_nominal=c['nominal_join'],
                         to_join=join_eligible(c) and not join_eligible(m), to_split=join_eligible(m) and not join_eligible(c),
                         max_metric_diff=max(diffs.values(), default=0.0)))
    return dict(seams=len(rows), to_join=sum(r['to_join'] for r in rows), to_split=sum(r['to_split'] for r in rows),
                verdict_differs=sum(r['mac_verdict'] != r['cloud_verdict'] for r in rows),
                nomination_differs=sum(r['mac_nominal'] != r['cloud_nominal'] for r in rows),
                metrics_differ=sum(r['max_metric_diff'] > 0 for r in rows), rows=rows)


def cmd_parity(a) -> int:
    """Decide-only parity of the droplet E5 against the Mac decisions of the hand-built units; nothing is staged."""
    lock = exclusive()  # noqa: F841
    mac, clip_ids = [], set()
    for f in sorted(glob.glob(PARITY_SOURCES)):
        seams = [s for s in json.loads(Path(f).read_text())['seams'] if s.get('verdict') is not None]
        mac += seams
        clip_ids.update(i for s in seams for i in (s['prev_clip_id'], s['next_clip_id']))
    rows = sql(CLIPS_SQL.format(where=f'c.id IN ({",".join(map(str, sorted(clip_ids)))})'))
    clips = [dict(clip_row(r), start_utc=utc(int(r['start_us'])), end_utc=utc(int(r['end_us']))) for r in rows]
    caps = presign([dict(op='source', key=c['object_key'], etag=c['etag']) for c in clips], SOURCE_TTL_S)
    r = worker_call(a.worker, 'decide', dict(unit_id='parity', clips=clips, pairs=[[s['prev_clip_id'], s['next_clip_id']] for s in mac],
                                             sources={str(c['clip_id']): cap for c, cap in zip(clips, caps)}))
    if 'failure' in r:
        raise SystemExit(f'parity on {a.worker}: {r}')
    rule_identity(r['tools'])
    if not mac:
        raise SystemExit('no Mac decisions to compare')
    c = compare(mac, r['decisions'])
    report = dict(c, worker=a.worker, tools=r['tools'], sources=sorted(glob.glob(PARITY_SOURCES)), join_rule_sha256=JOIN_AUTHORITY['rule_source_sha256'],
                  passed=c['seams'] == len(mac) > 0 and c['to_join'] == c['verdict_differs'] == c['nomination_differs'] == 0)
    out = PARITY / f'{a.worker}-{time.strftime("%Y%m%dT%H%M%SZ", time.gmtime())}.json'
    out.parent.mkdir(exist_ok=True)
    out.write_text(json.dumps(report, indent=1, sort_keys=True) + '\n')
    print(json.dumps({k: v for k, v in report.items() if k != 'rows'}, indent=1))
    print(f'report: {out}')
    return 0 if report['passed'] else 1


def cmd_guard(a) -> int:
    """Prove R2's guards from a worker on guard-probe objects; --create-fixed makes the one fixed probe (canary)."""
    lock = exclusive()  # noqa: F841
    try:
        print(json.dumps(prove_guards(a.worker, a.create_fixed), indent=1))
    except Halt as e:
        halt(str(e))
        return 2
    return 0


def cmd_plan(a) -> int:
    units = ordered(plan(a.recordings), a.recordings, a.order)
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
    print('recording\tunits\tclips\tTB\tjoinable_TB\tcumulative_joinable_TB')
    total = 0
    for rid in dict.fromkeys(u['recording_id'] for u in units):
        s = by[rid]
        total += s[3]
        print(f'{rid}\t{s[0]}\t{s[1]}\t{s[2] / 1e12:.3f}\t{s[3] / 1e12:.3f}\t{total / 1e12:.3f}')
    return 0


STAGES = ('fetch', 'e5', 'build', 'payload', 'decode', 'stage')


def throughput(receipts: list) -> dict:
    """GB of unit input per hour of each worker stage, over receipts that built anything."""
    worked = [r for r in receipts if isinstance(r['seconds'], dict)]
    gb = sum(r['unit']['input_bytes'] for r in worked) / 1e9
    secs = {k: sum(r['seconds'].get(k, 0) for r in worked) for k in STAGES}
    return dict(units=len(worked), input_gb=round(gb, 3), stage_seconds=secs,
                gb_per_stage_hour={k: round(gb / (v / 3600), 2) if v else None for k, v in secs.items()},
                gb_per_serial_hour=round(gb / (sum(secs.values()) / 3600), 2) if sum(secs.values()) else None)


def cmd_status(a) -> int:
    rows = index()
    status = {}
    for r in rows:
        status[r['status']] = status.get(r['status'], 0) + 1
    receipts = [json.loads(Path(r['receipt']).read_text()) for r in rows if r['status'] in ('staged', 'partial')]
    print(json.dumps(dict(throughput=throughput(receipts), units=len(rows), clips=sum(len(r['clip_ids']) for r in rows),
                          input_bytes=sum(r['input_bytes'] for r in rows),
                          staged_bytes=sum(r['staged_bytes'] for r in rows), parts=sum(r['parts'] for r in rows),
                          refused_parts=sum(r['refused_parts'] for r in rows),
                          singletons=sum(r['singletons'] for r in rows), by_status=status), indent=1))
    return 0


def main(argv=None) -> int:
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    sub = ap.add_subparsers(dest='cmd', required=True)
    def scope(p):
        p.add_argument('--recordings', type=recording_list, default=RECORDINGS, metavar='ID,ID,...',
                       help='a subset of the 15 clockless KE recordings (default: all)')
        p.add_argument('--order', type=Order, choices=list(Order), default=Order.LARGEST,
                       help='largest: most joinable bytes first; given: as listed')
    p = sub.add_parser('plan')
    p.add_argument('--json', action='store_true')
    scope(p)
    p.set_defaults(fn=cmd_plan)
    p = sub.add_parser('run')
    p.add_argument('--units', type=int, required=True, help='stop after this many units with joinable seams')
    scope(p)
    p.add_argument('--worker', action='append', default=[], metavar='HOST',
                   help='droplet worker (repeatable); none runs the home path on this machine')
    p.add_argument('--build-only', action='store_true',
                   help='fetch, decide, build and prove on the workers; stage nothing, receipts under dry/ only')
    p.set_defaults(fn=cmd_run)
    p = sub.add_parser('guard')
    p.add_argument('--worker', required=True, metavar='HOST')
    p.add_argument('--create-fixed', action='store_true', help='create the one fixed guard-probe object (canary)')
    p.set_defaults(fn=cmd_guard)
    p = sub.add_parser('parity')
    p.add_argument('--worker', required=True, metavar='HOST')
    p.set_defaults(fn=cmd_parity)
    sub.add_parser('status').set_defaults(fn=cmd_status)
    a = ap.parse_args(argv)
    return a.fn(a)


if __name__ == '__main__':
    sys.exit(main())
