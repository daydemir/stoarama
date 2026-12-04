#!/usr/bin/env python3
"""Prepare read-only NAS cleanup dry-run plans for the active 20-day policy.

The active policy keeps exactly one period per stream: the best 14 local days
shifted to 20 local days, [best-3d, best+17d), the exact manifest pinned by
migration 0236 and embedded in
backend/internal/api/nas_cleanup_keep20_policy.json. A keep-everything stream
stays whole in R2; its NAS copies outside the window are listed like any other
and leave only after the server's live R2 SHA verification. This
script lists every NAS file that lies entirely outside its stream's window:

  * raw clips present on the NAS (nas_inventory_files matching the catalog
    path/size/SHA), and
  * collated outputs acknowledged on the NAS (recording_collation_output_acks
    matching the catalog size/SHA) whose source clips are all outside too.

Files reserved by any non-retired plan or ever issued a deletion permit are
skipped, regardless of policy. Closing a paused plan releases only never-issued
files for a fresh plan; use a new --label-prefix (labels are immutable). Items are
grouped per stream, then per kind and recovery class (R2 copy present vs. R2
purged; NAS-only deletion was removed, so those plans can never be enabled), ordered by
descending bytes per file, and cut into plans of at most --max-items (<=20000) items and --max-bytes
(<=2 TB, the backend's per-plan cap). Labels are deterministic:
<prefix>-s<stream>-<raw|col>[-nasonly]-<n>.
R2-present plans precede NAS-only plans; within each class, plans with more
bytes per file run first. Labels remain bound to their stream/kind/chunk.

With --submit, the admitted plans that can ever be enabled (R2 copy present)
are also grouped into batch manifests (--batch-by stream: one per stream, or
all: one for everything, split at 500 plans): batch-<prefix>-<group>.json with
the ordered plan ids/digests and batch_sha256. The owner approves a batch once
with `stoaramactl nas-cleanup enable-batch --batch-input FILE
--expected-batch-sha256 SHA --reason TEXT --approval-hours H` after the plans'
dry runs are complete; the backend still enables one plan at a time and
re-gates every plan before enabling it.

Default is a read-only preview: the database runs in a READ ONLY transaction
and plan inputs are written to --out for review. --submit admits each plan via
the service API (POST /api/v1/service/nas-cleanup/plans). Admission only creates
a dry-run plan: it never arms or enables deletion. The server re-derives every
identity and re-checks folder ownership, the frozen NAS identity index and the
keep window; a 409 batch is bisected and single rejected items are reported.

Batch (two streams, one approval per stream):
  prepare_keep28_plans.py --stream 3 --stream 4 --out k28 --submit

Pilot (one stream, a few GB):
  prepare_keep28_plans.py --stream 3 --max-bytes 5e9 --max-plans 1 --out pilot
  prepare_keep28_plans.py --stream 3 --max-bytes 5e9 --max-plans 1 --out pilot --submit

--day-plans prepares NAS-only day-directory plans instead. Owner decision
(Deniz, Nov 29, verbatim: "Yes, restart it"): non-Keep-Everything days restart;
Keep Everything stays. A unit is one stream-day of raw NAS footage in one
directory: the reviewed folder map names the stream, the path names the local
day, the whole day lies outside the pinned 20-day window with a one-day guard
band AND outside the stream's pinned Best-14 window, and no catalogued clip of
it is held. Its files and bytes are the present NAS inventory of that day. A
non-Keep-Everything plaza day directory gets a directory-mode permit, which
covers that date in the directory; a flat recordings/<id> directory, which
holds every day of its recording, gets a names-mode permit whose `names` are
the exact inventoried media names and sizes of that day. The server issues
exactly the mode the NAS client's cleanup_day_refusal requires. Each
plan carries those totals and the day digest, which the server recomputes
before admitting it (dry run only). Labels: <prefix>-s<stream>-day-<n>.
--max-units (default 5) and --max-bytes (default 10e9) bound the trial
cumulatively, and the server's authoritative 0280 pilot balance (the remaining
units/bytes the runner reads from GET day-pilot) is min()ed with them: the
preparer never counts claimed work itself, and a unit too large for what is left
is skipped and listed in the summary rather than ending the run.

No survivor proof is needed for this class (non-Keep-Everything days). Keep
Everything day units are never prepared: they stay on the NAS, whole in R2.
A GSS delivery source stays on the NAS only while it feeds a live or rollback
stitched output that is not present in R2 ("Live + 1 rollback"; owner, Nov 28:
"rest can be deleted when confirmed not in that list"). The complete GSS roster
(0261, completion records in 0280) must be loaded against the authoritative
generations index -- per generation its registry object, size, SHA-256 and
expected distinct clips --
(`stoaramactl nas-gss-source-holds load --roster FILE --generations FILE`) or
the preparer refuses (fail closed). A clip that sources only an older
generation is no longer held. A clip that sources a live or rollback output is
held unless that output is proven present in R2; the server alone proves it,
with a live HEAD, so the preparer asks the read-only
POST /service/nas-cleanup/day-gss-held and treats any failure as "held". The
server re-proves every unit at admission, enable and each permit (0281
receipts), so a transient failure here only plans less, never more.

Environment: DATABASE_URL (read-only use) and, for --submit, SERVICE_TOKEN.
"""
import argparse
import base64
import datetime
import hashlib
import http.client
import json
import os
import pathlib
import re
import subprocess
import sys
import time
import traceback
import urllib.error
import urllib.parse
import urllib.request
import zoneinfo
from collections import defaultdict

from reviewed_scope import ReadFailed, admissible_candidates

# The active 20-day cleanup window, the exact manifest migration 0236 pins.
POLICY_SHA = 'bcc670a34024c2f8e2ba3df2566397f370d03e93ff33a7bb828c4b83eb123393'
POLICY_PATH = pathlib.Path(__file__).resolve().parents[2] / 'internal/api/nas_cleanup_keep20_policy.json'
# The superseded 28-day selection stays readable as provenance for the derived
# window; it never admits a new plan.
LEGACY_POLICY_SHA = '060aa7070c7909d78013415f83b76bd0c027a885caf91c67c8b709ac1f4b5811'
LEGACY_POLICY_PATH = pathlib.Path(__file__).resolve().parents[2] / 'internal/api/nas_cleanup_keep28_policy.json'
FOLDERS_SHA = '94efc6fe9f0b83db55be31d4c2fad7f47cff781fd01d88bc33c4c90cae0e7ab8'
FOLDERS_PATH = pathlib.Path(__file__).resolve().parents[2] / 'internal/api/nas_cleanup_folder_streams.json'
DAY_DIGEST_TAG = 'stoarama-nas-cleanup-day-v1'
MAX_DAY_UNITS = 1000  # backend nasCleanupDayMaxUnits
MAX_DAY_NAMES = 100000  # backend nasCleanupDayMaxNames
R2_BUCKET = os.environ.get('R2_BUCKET', 'stoarama')
MONTHS = ('January', 'February', 'March', 'April', 'May', 'June', 'July',
          'August', 'September', 'October', 'November', 'December')
WEEKDAYS = ('Monday', 'Tuesday', 'Wednesday', 'Thursday', 'Friday', 'Saturday', 'Sunday')
DAY_PLAZA_DIR = re.compile(r'(?:[^/]+/)+(%s)/(0[1-9]|[12][0-9]|3[01])-(%s)' % ('|'.join(MONTHS), '|'.join(WEEKDAYS)))
DAY_FLAT_DIR = re.compile(r'(?:[^/]+/)+[1-9][0-9]*/(continuous|[1-9][0-9]*)')
DAY_PLAZA_FILE = re.compile(r'[^/]*_(20[0-9]{2})_(%s)_W([1-6])_(%s)_hour_(?:[0-9]{2}|[0-9]{6})\.mp4' % ('|'.join(MONTHS), '|'.join(WEEKDAYS)))
# A collated delivery day: exactly joined/<folder>/<Month>/<DD-Weekday>, with
# names under the collated delivery contract (server cleanupDayCollated*).
DAY_COLLATED_DIR = re.compile(r'joined/([^/]+)/(%s)/(0[1-9]|[12][0-9]|3[01])-(%s)' % ('|'.join(MONTHS), '|'.join(WEEKDAYS)))
DAY_COLLATED_FILE = re.compile(r'[^/]*_(20[0-9]{2})_(%s)_W([1-6])_(%s)_hour_(?:[01][0-9]|2[0-3])(?:_dst2)?(?:_part_[0-9]{2})?_[0-9]{6}-[0-9]{6}\.mp4' % ('|'.join(MONTHS), '|'.join(WEEKDAYS)))
DAY_SECONDS = re.compile(r'([1-9][0-9]{9})\.mp4')
DAY_MILLIS = re.compile(r'([1-9][0-9]{12})\.mp4')
LABEL = re.compile(r'^[a-z0-9][a-z0-9._-]{0,79}$')
MAX_PLAN_ITEMS = 20000
MAX_PLAN_BYTES = 2_000_000_000_000  # backend nasCleanupMaxPlanBytes
MAX_BATCH_PLANS = 500
# A read failed before any submission: nothing was admitted and the runner may
# retry this stream later. Every other failure stops the runner.
EXIT_READ_FAILED = 4
EXIT_ADMISSION_REJECTED = 5
# Mirrors the runner's SHORT_READ_RETRY_DELAYS (120 s) for an unconfirmed day admission.
ADMISSION_RETRY_DELAYS = (5, 10, 20, 30, 30, 25, None)
# Three tries for an idempotent read (a service GET or read-only SQL) that failed in transport.
READ_RETRY_DELAYS = (5, 15, None)
TRANSIENT_HTTP = {408, 429, 500, 502, 503, 504}
# A request whose answer never arrived: URLError, a reset, IncompleteRead, and socket.timeout,
# which on the runner's Python 3.9 is an OSError but not yet a TimeoutError.
TRANSPORT_ERRORS = (OSError, http.client.HTTPException)
SQL_STATEMENT_TIMEOUT = 'statement timeout'


class AdmissionRejected(RuntimeError):
    """A confirmed HTTP 409 from the atomic admission POST, never a later GET."""
    def __init__(self, label, reason):
        super().__init__("atomic admission rejected")
        self.label, self.reason = label, reason


def batch_digest(policy_sha, plans):
    """Same digest as the backend's cleanupBatchDigest and stoaramactl."""
    text = 'stoarama-nas-cleanup-batch-v1\npolicy %s\n' % policy_sha
    text += ''.join('plan %d %s\n' % (int(p['id']), p['plan_sha256']) for p in plans)
    return hashlib.sha256(text.encode()).hexdigest()


def batch_manifests(receipts, prefix, by):
    """Ordered batch manifests over admitted plans that can ever be enabled."""
    groups = {}
    for r in receipts:
        if '-nasonly-' in r['label']:
            continue
        key = 's%d' % r['stream_id'] if by == 'stream' else 'all'
        groups.setdefault(key, []).append(r)
    out = []
    for key, plans in sorted(groups.items()):
        for n in range(0, len(plans), MAX_BATCH_PLANS):
            part = plans[n:n + MAX_BATCH_PLANS]
            name = '%s-%s' % (prefix, key) + ('-%d' % (n // MAX_BATCH_PLANS + 1) if len(plans) > MAX_BATCH_PLANS else '')
            entries = [{'id': p['id'], 'label': p['label'], 'plan_sha256': p['plan_sha256'], 'items': p['items'], 'bytes': p['bytes']} for p in part]
            out.append({'name': name, 'policy_sha256': POLICY_SHA, 'plans': entries, 'files': sum(p['items'] for p in part),
                        'bytes': sum(p['bytes'] for p in part), 'batch_sha256': batch_digest(POLICY_SHA, entries)})
    return out


def load_legacy_policy(path=None):
    """The retained 28-day selection the active window is derived from."""
    raw = pathlib.Path(path or LEGACY_POLICY_PATH).read_bytes()
    if hashlib.sha256(raw).hexdigest() != LEGACY_POLICY_SHA:
        raise SystemExit('keep28 policy SHA differs from the retained policy')
    rows = json.loads(raw)
    ids = [r['stream_id'] for r in rows]
    if len(rows) != 109 or len(set(ids)) != 109:
        raise SystemExit('keep28 policy must hold exactly one window for each of 109 streams')
    return {r['stream_id']: r for r in rows}


def load_policy(path, legacy=None):
    """Validate the active 20-day manifest against the retained 28-day one.

    Each stream keeps its identity and canonical timezone, sits on local
    midnights, spans exactly 20 local days [best-3d, best+17d), and stays inside
    the reviewed 28-day window. Returns the same row shape the candidate query
    consumes (`tz`, `keep_start_utc`, `keep_end_utc`) plus the keep-everything
    pin. DST windows are 481 UTC hours, so the span is checked in local days.
    """
    raw = pathlib.Path(path).read_bytes()
    if hashlib.sha256(raw).hexdigest() != POLICY_SHA:
        raise SystemExit('keep20 policy SHA differs from the pinned policy')
    rows = json.loads(raw)
    ids = [r['stream_id'] for r in rows]
    if len(rows) != 109 or len(set(ids)) != 109:
        raise SystemExit('keep20 policy must hold exactly one window for each of 109 streams')
    legacy = legacy if legacy is not None else load_legacy_policy()
    out = {}
    for row in rows:
        sid, tz = row['stream_id'], row['timezone']
        if sid not in legacy or legacy[sid]['tz'] != tz:
            raise SystemExit('keep20 stream %d identity or timezone differs' % sid)
        start = datetime.datetime.fromisoformat(row['start_at']).astimezone(zoneinfo.ZoneInfo(tz))
        end = datetime.datetime.fromisoformat(row['end_at']).astimezone(zoneinfo.ZoneInfo(tz))
        if start.time() != datetime.time(0) or end.time() != datetime.time(0):
            raise SystemExit('keep20 stream %d bounds are not local midnights' % sid)
        best = datetime.date.fromisoformat(legacy[sid]['best_start'])
        if start.date() != best - datetime.timedelta(days=3) or end.date() != best + datetime.timedelta(days=17):
            raise SystemExit('keep20 stream %d window is not [best-3d, best+17d)' % sid)
        if (end.date() - start.date()).days != 20:
            raise SystemExit('keep20 stream %d window is not 20 local days' % sid)
        if row['start_at'] < legacy[sid]['keep_start_utc'] or row['end_at'] > legacy[sid]['keep_end_utc']:
            raise SystemExit('keep20 stream %d window exceeds the legacy window' % sid)
        out[sid] = dict(row, tz=tz, keep_start_utc=row['start_at'], keep_end_utc=row['end_at'],
                        best_start=legacy[sid]['best_start'], keep_everything=bool(row['keep_everything']))
    return out


def pg_env():
    url = urllib.parse.urlsplit(os.environ['DATABASE_URL'])
    env = os.environ.copy()
    env.update(PGHOST=url.hostname or '', PGPORT=str(url.port or 5432),
               PGUSER=urllib.parse.unquote(url.username or ''), PGPASSWORD=urllib.parse.unquote(url.password or ''),
               PGDATABASE=url.path.lstrip('/'), PGCONNECT_TIMEOUT='10',
               PGOPTIONS='-c default_transaction_read_only=on -c statement_timeout=300000 -c work_mem=16MB -c timezone=UTC')
    for k, v in urllib.parse.parse_qsl(url.query):
        if k in ('sslmode', 'connect_timeout'):
            env['PG' + k.upper()] = v
    return env


def transient_sql_failure(stderr):
    """Fixed reason when psql stderr (VERBOSITY sqlstate or verbose) shows a
    retryable read failure; None for any other failure, which must stop."""
    codes = set(re.findall(r'(?:ERROR|FATAL|PANIC):\s+([0-9A-Z]{5})\b', stderr))
    connection = {c for c in codes if c.startswith('08') or c in {'53300', '57P01', '57P02', '57P03', '40001', '40P01', '55P03'}}
    if codes - connection - {'57014'} or 'PANIC' in stderr:
        return None  # Any other reported condition, or any PANIC, must stop.
    if '57014' in codes:
        return SQL_STATEMENT_TIMEOUT
    if codes or any(x in stderr for x in ('connection to server', 'server closed the connection', 'SSL SYSCALL')):
        return 'database connection or transaction unavailable'
    return None


def query(sql, psql):
    """A read-only query, retried on a dropped connection. A statement timeout is not retried:
    it names a query to fix, not a network blip."""
    for delay in READ_RETRY_DELAYS:
        try:
            p = subprocess.run([psql, '-XqAt', '-v', 'ON_ERROR_STOP=1', '-v', 'VERBOSITY=verbose'], input=('BEGIN READ ONLY;' + sql + ';ROLLBACK;').encode(),
                               env=pg_env(), capture_output=True, timeout=330)
        except subprocess.TimeoutExpired:
            raise ReadFailed('read-only catalogue query timed out') from None
        if not p.returncode:
            return json.loads(p.stdout)
        error = p.stderr.decode(errors='replace')
        reason = transient_sql_failure(error)
        if reason is None:
            raise RuntimeError('read-only catalogue query failed: ' + error[:400])
        if delay is None or reason == SQL_STATEMENT_TIMEOUT:
            raise ReadFailed('read-only catalogue query failed: ' + error[:400])
        time.sleep(delay)


def candidates(policy, streams, bucket, psql, scope_cache=None):
    # One bounded read-only query per stream keeps each transaction short.
    rows = []
    for sid in sorted(streams or policy):
        part = stream_candidates(policy[sid], bucket, psql)
        rows += part
        print(json.dumps({'phase': 'listed_stream', 'stream_id': sid, 'files': len(part), 'bytes': sum(r['size_bytes'] for r in part)}), file=sys.stderr, flush=True)
    return admissible_candidates(rows, scope_cache)


def stream_candidates(w, bucket, psql):
    # Keep the stream estimate at one, fence hold checks behind materialized
    # identity candidates, and parameterize both large-table reads. Without
    # these boundaries PostgreSQL pushed delivery_nas_held through the UNION
    # into whole-catalog scans before restricting the requested stream.
    windows = [{'stream_id': w['stream_id'], 's': w['keep_start_utc'], 'e': w['keep_end_utc']}]
    encoded = base64.b64encode(json.dumps(windows).encode()).decode()
    bucket_literal = "'" + bucket.replace("'", "''") + "'"
    return query("""WITH w AS MATERIALIZED (
 SELECT (x->>'stream_id')::bigint stream_id,(x->>'s')::timestamptz s,(x->>'e')::timestamptz e
 FROM jsonb_array_elements(convert_from(decode('""" + encoded + """','base64'),'UTF8')::jsonb) x LIMIT 1
), raw AS MATERIALIZED (
 SELECT 'raw' kind,c.id source_id,r.stream_id,c.display_path path,c.size_bytes,lower(c.sha256) sha256,(c.purged_at IS NOT NULL) r2_purged
 FROM w JOIN recordings r ON r.stream_id=w.stream_id
 CROSS JOIN LATERAL (SELECT c.* FROM recording_clips c WHERE c.recording_id=r.id OFFSET 0) c
 CROSS JOIN LATERAL (SELECT f.* FROM nas_inventory_files f WHERE f.connection_id=13 AND f.clip_id=c.id OFFSET 0) f
 WHERE f.state='present' AND f.relative_path=c.display_path AND f.sha256=lower(c.sha256) AND f.size_bytes=c.size_bytes
  AND r.account_id=47 AND c.bucket=""" + bucket_literal + """ AND c.size_bytes>0
  AND c.object_key<>'' AND lower(c.sha256) ~ '^[0-9a-f]{64}$'
  AND c.clip_end_at>c.clip_start_at AND c.clip_start_at>='2020-01-01' AND c.clip_end_at<'2028-01-01'
  AND NOT (c.clip_start_at<w.e AND c.clip_end_at>w.s)
), col AS MATERIALIZED (
 SELECT 'collated' kind,o.id source_id,r.stream_id,'joined/'||o.nas_relative_path path,o.size_bytes,lower(o.sha256) sha256,false r2_purged
 FROM recording_collation_outputs o JOIN recording_collation_output_acks a ON a.output_id=o.id AND a.connection_id=13 AND a.sha256=lower(o.sha256) AND a.size_bytes=o.size_bytes
 JOIN recording_collation_hours h ON h.id=o.collation_hour_id JOIN recordings r ON r.id=h.recording_id JOIN w ON w.stream_id=r.stream_id
 WHERE r.account_id=47 AND o.end_at>o.start_at AND o.start_at>='2020-01-01' AND o.end_at<'2028-01-01' AND NOT (o.start_at<w.e AND o.end_at>w.s)
  AND o.size_bytes>0 AND o.object_key<>'' AND lower(o.sha256) ~ '^[0-9a-f]{64}$'
  AND cardinality(o.source_clip_ids) BETWEEN 1 AND 10000
  AND NOT EXISTS (SELECT 1 FROM unnest(o.source_clip_ids) sid LEFT JOIN recording_clips c ON c.id=sid LEFT JOIN recordings cr ON cr.id=c.recording_id
   WHERE c.id IS NULL OR cr.stream_id IS DISTINCT FROM r.stream_id OR c.bucket IS DISTINCT FROM """ + bucket_literal + """
    OR NOT (c.clip_end_at>c.clip_start_at) OR (c.clip_start_at<w.e AND c.clip_end_at>w.s))
), candidates AS MATERIALIZED (
 SELECT * FROM raw UNION ALL SELECT * FROM col
), planned AS MATERIALIZED (
 SELECT DISTINCT p.kind,p.source_id FROM nas_cleanup_reserved_files p
 JOIN candidates c ON c.kind=p.kind AND c.source_id=p.source_id
 WHERE p.account_id=47 AND p.connection_id=13
)
SELECT coalesce(json_agg(x ORDER BY x.stream_id,x.kind DESC,x.r2_purged,x.size_bytes DESC,x.path),'[]')
FROM candidates x WHERE NOT delivery_nas_held(x.kind,x.source_id,x.path,x.sha256,x.size_bytes) AND NOT EXISTS (SELECT 1 FROM planned p WHERE p.kind=x.kind AND p.source_id=x.source_id)""", psql)


def batches(rows, prefix, max_items, max_bytes):
    groups = {}
    for r in rows:
        key = (r['stream_id'], 'raw' if r['kind'] == 'raw' else 'col', r['r2_purged'])
        groups.setdefault(key, []).append(r)
    out = []
    for (sid, kind, purged), items in sorted(groups.items()):
        n, current, size = 0, [], 0
        for r in sorted(items, key=lambda r: (-r['size_bytes'], r['path'])):
            if current and (len(current) >= max_items or (max_bytes and size + r['size_bytes'] > max_bytes)):
                n += 1
                out.append((f"{prefix}-s{sid}-{kind}{'-nasonly' if purged else ''}-{n:04d}", current))
                current, size = [], 0
            current.append(r)
            size += r['size_bytes']
        if current:
            n += 1
            out.append((f"{prefix}-s{sid}-{kind}{'-nasonly' if purged else ''}-{n:04d}", current))
    for label, _ in out:
        assert LABEL.match(label), label
    # The fixed per-file durability cost dominates small-file deletion. Prefer
    # plans reclaiming more bytes per operation; recovery-present work wins.
    return sorted(out, key=lambda p: (p[1][0]['r2_purged'],
                  -sum(r['size_bytes'] for r in p[1]) / len(p[1]), p[0]))


def load_folders(path=None):
    raw = pathlib.Path(path or FOLDERS_PATH).read_bytes()
    if hashlib.sha256(raw).hexdigest() != FOLDERS_SHA:
        raise SystemExit('reviewed folder map SHA differs')
    return json.loads(raw)


def folder_key(directory):
    """The NAS client's cleanup_folder_key for a raw directory."""
    parts = directory.split('/')
    if parts[0] == 'joined':
        return None
    if parts[0] == 'recordings':
        return 'recordings/' + parts[1] if len(parts) > 1 else None
    return parts[0]


def day_file_date(directory, name, zone):
    """Local date a raw media name in directory names, or None (server and client share the rule)."""
    plaza = DAY_PLAZA_DIR.fullmatch(directory)
    if plaza:
        named = (DAY_COLLATED_FILE if DAY_COLLATED_DIR.fullmatch(directory) else DAY_PLAZA_FILE).fullmatch(name)
        if not named or named[2] != plaza[1] or named[4] != plaza[3]:
            return None
        day = int(plaza[2])
        try:
            date = datetime.date(int(named[1]), MONTHS.index(plaza[1]) + 1, day)
        except ValueError:
            return None
        return date if WEEKDAYS[date.weekday()] == plaza[3] and (day - 1) // 7 + 1 == int(named[3]) else None
    flat = DAY_FLAT_DIR.fullmatch(directory)
    named = flat and (DAY_SECONDS if flat[1] == 'continuous' else DAY_MILLIS).fullmatch(name)
    if not named:
        return None
    return datetime.datetime.fromtimestamp(int(named[1]) / (1 if flat[1] == 'continuous' else 1000), zone).date()


def pg_timestamp(value):
    """A PostgreSQL JSON timestamptz (any fraction width) for Python 3.9."""
    match = re.fullmatch(r'(\d{4}-\d{2}-\d{2}T\d{2}:\d{2}:\d{2})(?:\.(\d{1,9}))?(Z|[+-]\d{2}:\d{2})', value)
    if not match:
        raise RuntimeError('invalid catalogue timestamp')
    return datetime.datetime.fromisoformat(match[1] + '.' + (match[2] or '').ljust(6, '0')[:6] + match[3].replace('Z', '+00:00'))


def day_outside(zone, start, end, date):
    """The whole local day lies outside the window with a full guard day each side.
    start and end are the authority row's UTC bounds; zone is its named timezone."""
    first = start.astimezone(zone).date()
    last = (end - datetime.timedelta(microseconds=1)).astimezone(zone).date()
    return date <= first - datetime.timedelta(days=2) or date >= last + datetime.timedelta(days=2)


def day_digest(units):
    """Same digest as the backend's cleanupDayDigest and the runner."""
    text = '%s\npolicy %s\n' % (DAY_DIGEST_TAG, POLICY_SHA)
    for u in units:
        text += 'unit %d %s %d %d %s\n' % (u['stream_id'], u['local_date'], u['files'], u['bytes'], u['relative_dir'])
        text += ''.join('name %d %s\n' % (n['size_bytes'], n['name']) for n in u.get('names') or ())
    return hashlib.sha256(text.encode()).hexdigest()


def day_stream_rows(w, psql, swap_only=False, no_swaps=False):
    """Every catalogued clip of one stream: path, bounds, held flag, present NAS size (-1 if absent), id,
    when the NAS last reported it, and whether it is a source of a live or rollback GSS generation (whose
    outputs only a live R2 HEAD can release); the NAS-present clips near the live keep window whose
    stitched copy verifiably stays on the NAS (0303/0306 nas_cleanup_day_swap_covers, the server's swap rule);
    the units a live or deleted day plan already claimed; whether
    a complete GSS roster (0280) and a completed Best-14 ledger load (0287) are loaded; the stream's live
    keep window from the served ledger authority (0290: first-3 .. last+3 inclusive); and whether a
    completed KE survivor load (0286) exists. The pilot's balance is the server's (day_pilot_balance), not
    a per-stream count here.

    Each clip also carries its keep-20 swap hold (0306 nas_cleanup_day_swap_clip_held), read only near the
    window (any other clip reads as held): a swap names a clip by that predicate, every other unit by the base
    one. swap_only reads only what a swap needs: no base hold or GSS read (every clip reads as held for any
    other unit) and no collated output."""
    sid, ke = int(w['stream_id']), 'true' if w['keep_everything'] else 'false'
    window = 'nas_cleanup_day_window(' + str(sid) + ')'
    near = ("c.clip_start_at<(SELECT end_at FROM " + window + ")+interval '3 days'"
            " AND c.clip_end_at>(SELECT start_at FROM " + window + ")-interval '3 days'")
    swap_held = 'CASE WHEN ' + near + ' THEN nas_cleanup_day_swap_clip_held(c.id,' + ke + ') ELSE true END'
    prefix = ''
    held = 'true' if swap_only else 'nas_cleanup_day_clip_held_base(c.id,' + ke + ')'
    if not swap_only and w['keep_everything']:
        prefix = """WITH held_ids AS MATERIALIZED (SELECT clip_id FROM nas_cleanup_day_ke_clips_held(ARRAY(
          SELECT c.id FROM recording_clips c JOIN recordings r ON r.id=c.recording_id
          WHERE r.account_id=47 AND r.stream_id=""" + str(sid) + """ AND c.display_path<>''))) """
        held = """(c.id IN (SELECT clip_id FROM held_ids) OR (f.size_bytes IS NOT NULL AND f.size_bytes<>c.size_bytes
          AND EXISTS(SELECT 1 FROM nas_cleanup_ke_source_scope s WHERE s.clip_id=c.id)))"""
    gss = 'false' if swap_only else 'EXISTS(SELECT 1 FROM nas_cleanup_day_gss_live(c.id))'
    facts = query(prefix + """SELECT json_build_object('clips',(SELECT coalesce(json_agg(json_build_array(c.display_path,c.clip_start_at,c.clip_end_at,
  """ + held + """,coalesce(f.size_bytes,-1),c.id,
  (SELECT x.client_updated_at FROM nas_inventory_files x WHERE x.connection_id=13 AND x.clip_id=c.id AND x.relative_path=c.display_path),
  """ + gss + """,""" + swap_held + """)),'[]')
  FROM recordings r JOIN recording_clips c ON c.recording_id=r.id
  LEFT JOIN nas_inventory_files f ON f.connection_id=13 AND f.clip_id=c.id AND f.state='present' AND f.relative_path=c.display_path
  AND NOT nas_cleanup_day_receipted_absent(13,c.display_path,f.size_bytes,f.verified_at)
  WHERE r.account_id=47 AND r.stream_id=""" + str(sid) + """ AND c.display_path<>''),
 'collated',""" + ("'[]'::json" if swap_only else """(SELECT coalesce(json_agg(json_build_array('joined/'||o.nas_relative_path,o.start_at,o.end_at,
  (delivery_nas_held('collated',o.id,'joined/'||o.nas_relative_path,lower(o.sha256),o.size_bytes)
  OR EXISTS(SELECT 1 FROM nas_cleanup_incident_files f WHERE f.kind='collated' AND f.source_id=o.id)
  OR EXISTS(SELECT 1 FROM nas_cleanup_incident_sources s WHERE s.clip_id=ANY(o.source_clip_ids))),o.size_bytes,o.id,
  EXISTS(SELECT 1 FROM recording_collation_output_acks a
   WHERE a.output_id=o.id AND a.connection_id=13 AND a.nas_relative_path=o.nas_relative_path AND a.size_bytes=o.size_bytes
     AND NOT nas_cleanup_day_receipted_absent(13,'joined/'||o.nas_relative_path,o.size_bytes,a.verified_at))
  AND NOT EXISTS(SELECT 1 FROM nas_r2_copy_items q WHERE q.connection_id=13 AND q.kind='collated' AND q.source_id=o.id AND q.state<>'verified')
  AND o.id NOT IN (SELECT (e.v->>'source_id')::bigint
   FROM nas_cleanup_plans p CROSS JOIN LATERAL jsonb_array_elements(p.manifest) WITH ORDINALITY e(v,n)
   JOIN nas_cleanup_items i ON i.plan_id=p.id AND i.ordinal=e.n
   WHERE p.id IN (SELECT DISTINCT plan_id FROM nas_cleanup_items WHERE state IN ('delete_issued','deleted','unverified'))
    AND i.state IN ('delete_issued','deleted','unverified') AND e.v->>'kind'='collated'))),'[]')
  FROM recording_collation_outputs o JOIN recording_collation_hours h ON h.id=o.collation_hour_id JOIN recordings r ON r.id=h.recording_id
  WHERE r.account_id=47 AND r.stream_id=""" + str(sid) + """)""") + """,
 'claimed',(SELECT coalesce(json_agg(json_build_array(u.relative_dir,u.local_date::text,u.state,u.names,u.updated_at)),'[]') FROM nas_cleanup_day_units u
  WHERE u.stream_id=""" + str(sid) + """ AND u.state IN ('pending','permitted','deleted')),
 'held_dirs',(SELECT coalesce(json_agg(DISTINCT regexp_replace(h.relative_path,'/[^/]*$','')),'[]')
  FROM delivery_keep_holds h WHERE h.relative_path<>''),
 'ke_source_scope',(SELECT coalesce(json_agg(s.clip_id),'[]') FROM nas_cleanup_ke_source_scope s
   WHERE s.stream_id=""" + str(sid) + """),
 'keep_gss_loaded',EXISTS(SELECT 1 FROM nas_cleanup_gss_roster_loads),
 'ke_survivors_loaded',EXISTS(SELECT 1 FROM nas_cleanup_ke_survivor_loads),
 'best14_loaded',nas_cleanup_best14_loaded(""" + str(sid) + """),
 'best14',(SELECT coalesce(json_agg(d.local_date::text ORDER BY d.local_date),'[]') FROM nas_cleanup_best14_days d
   WHERE d.load_id=nas_cleanup_best14_current() AND d.stream_id=""" + str(sid) + """),
 'window',(SELECT json_build_object('timezone',timezone,'start_at',start_at,'end_at',end_at,'keep_everything',keep_everything)
   FROM nas_cleanup_day_window(""" + str(sid) + """)),
 'newly_protected_days',(SELECT coalesce(json_agg((a.keep_first-1+n)::text),'[]')
   FROM nas_keep20_approved_windows a CROSS JOIN LATERAL generate_series(0,a.keep_last-a.keep_first+2) n
   WHERE a.stream_id=""" + str(sid) + """ AND nas_keep20_newly_protected_day(a.stream_id,a.keep_first-1+n)),
 'keep20_active',EXISTS(SELECT 1 FROM nas_media_keep20_epoch WHERE connection_id=13),
 'swap_halted',nas_cleanup_day_swap_halted(13) IS NOT NULL)""", psql)
    if facts['swap_halted'] or no_swaps:
        # The swap lane is halted at a first mismatch (0306) until an audited lift, or the runner paused
        # swaps after a stalled plan (--no-swaps): no coverage, no swap.
        facts['swap_covered'] = []
        return facts
    # Coverage is its own statement, so each read has the whole statement timeout: on the largest streams
    # the two together outran it (stream 12725, Dec 2).
    facts['swap_covered'] = query("""SELECT coalesce(json_agg(DISTINCT v.clip_id),'[]') FROM nas_cleanup_day_swap_covers(ARRAY(SELECT c.id
  FROM nas_cleanup_day_window(""" + str(sid) + """) w JOIN recordings r ON r.account_id=47 AND r.stream_id=""" + str(sid) + """
  JOIN recording_clips c ON c.recording_id=r.id
  JOIN nas_inventory_files f ON f.connection_id=13 AND f.clip_id=c.id AND f.state='present' AND f.relative_path=c.display_path
  AND NOT nas_cleanup_day_receipted_absent(13,c.display_path,f.size_bytes,f.verified_at)
  WHERE c.clip_start_at<w.end_at+interval '3 days' AND c.clip_end_at>w.start_at-interval '3 days')) v""", psql)
    return facts


def day_gss_held(api, clips):
    """The clips the server's own live R2 HEAD proof still holds: a source of a live or rollback stitched
    output not present in R2 at its exact key and size. This is the read-only pre-filter
    (POST /service/nas-cleanup/day-gss-held); it is not delete authority. Any failure holds every clip, so a
    transient server or R2 error never plans a unit the server would refuse."""
    clips = sorted(set(int(c) for c in clips))
    if not clips:
        return set()
    try:
        body = service(api, 'POST', 'day-gss-held', {'clips': clips})
        held = body['held']
        if (not isinstance(body, dict) or not isinstance(held, list)
                or any(type(c) is not int or c not in set(clips) for c in held)):
            raise RuntimeError('day GSS pre-filter response is invalid')
        return set(held)
    except (*TRANSPORT_ERRORS, RuntimeError, KeyError, TypeError, ValueError):
        return set(clips)


def day_ke_held(api, clips, stitched_only=False):
    """The clips with no live Keep Everything stitched survivor: the server's own read-only HEAD proof
    (POST /service/nas-cleanup/day-ke-held) over the latest completed survivor load. It is not delete
    authority. Any failure holds every clip, so a transient server or R2 error never plans a unit the server
    would refuse."""
    clips = sorted(set(int(c) for c in clips))
    if not clips:
        return set()
    try:
        body = service(api, 'POST', 'day-ke-held', {'clips': clips, 'stitched_only': stitched_only})
        held = body['held']
        if (not isinstance(body, dict) or not isinstance(held, list)
                or any(type(c) is not int or c not in set(clips) for c in held)):
            raise RuntimeError('day KE pre-filter response is invalid')
        return set(held)
    except (*TRANSPORT_ERRORS, RuntimeError, KeyError, TypeError, ValueError):
        return set(clips)


def day_ke_proofs(api, facts):
    """Split read-only KE proof by the same local day/guard as the unit builder.
    Inside-window swaps must keep their original stitched-only proof."""
    clips = [c for c in facts.get('clips') or () if c[4] >= 0 and not (c[3] and c[8])]
    window = facts.get('window')
    if not isinstance(window, dict):
        return {c[5] for c in clips}
    zone = zoneinfo.ZoneInfo(window['timezone'])
    start = pg_timestamp(window['start_at']) if isinstance(window['start_at'], str) else datetime.datetime.fromisoformat(str(window['start_at']))
    end = pg_timestamp(window['end_at']) if isinstance(window['end_at'], str) else datetime.datetime.fromisoformat(str(window['end_at']))
    ordinary, stitched = [], []
    for c in clips:
        directory, _, name = c[0].rpartition('/')
        date = day_file_date(directory, name, zone)
        (ordinary if date is not None and day_outside(zone, start, end, date) else stitched).append(c[5])
    return day_ke_held(api, ordinary) | day_ke_held(api, stitched, stitched_only=True)


def r2_live_raw(clip, bucket):
    """A raw object has neither retired nor pending retirement identity."""
    bucket_sql = "'" + bucket.replace("'", "''") + "'"
    same_key = f'x.bucket={clip}.bucket AND x.object_key={clip}.object_key'
    raw_id = f"x.kind='raw' AND x.source_id={clip}.id"
    clauses = [f'{clip}.bucket={bucket_sql}', f'{clip}.purged_at IS NULL',
               f"{clip}.object_key<>''", f"{clip}.etag<>''"]
    for table in ('r2_object_retirements', 'r2_retirement_reservations'):
        clauses.append(f'NOT EXISTS(SELECT 1 FROM {table} x WHERE ({same_key}) OR ({raw_id}))')
    for table in ('r2_inverse_intents', 'r2_keep28_intents'):
        clauses.append(f'NOT EXISTS(SELECT 1 FROM {table} x WHERE ({same_key}) OR x.source_id={clip}.id)')
    return '(' + ' AND '.join(clauses) + ')'


def list_roots(keys):
    """The r2prune lane's listing roots: each key's folder three levels deep; nested roots collapse to the outer."""
    roots = []
    for d in sorted({'/'.join(k.split('/')[:3]) + '/' if k.count('/') >= 3 else k.rsplit('/', 1)[0] + '/' for k in keys}):
        if not roots or not d.startswith(roots[-1]):
            roots.append(d)
    return roots


def r2_listing(r2prune, out):
    """A read-only R2 lister: {key: size} for the wanted keys, from `r2prune list` (lane TSV:
    key, size, etag, mtime) over their roots, kept at `out`. R2 credentials come from the environment."""
    def listed(keys):
        if not keys:
            return {}
        args = [a for r in list_roots(keys) for a in ('--prefix', r)]
        subprocess.run([r2prune, 'list', '--workers', '8', '--out', str(out)] + args, check=True, timeout=3600)
        sizes = {}
        with open(out) as f:
            for line in f:
                key, size, _etag, _mtime = line.rstrip('\n').split('\t')
                if key in keys:
                    sizes[key] = int(size)
        return sizes
    return listed


def day_outside_best14(date, best14):
    """The day is not one of the stream's actual Best-14 ledger days (0287).

    The ledger is the authority: the pinned keep-20 derivation is about three
    weeks off the live ledger for 12 streams (17268 and 17251 have Best-14 days
    09-25..09-30 before a keep-20 start of 10-01). An unloaded set refuses every
    day, so an unknown Best-14 never releases one. KE and non-KE alike."""
    return date.isoformat() not in set(best14 or ())


def day_units(w, folders, facts, gss_held=None, ke_held=None, swap_only=False):
    """Admissible units of one stream, the server's rule applied to the same catalogue: directory-days
    outside keep 20 (with the guard band) and outside the stream's actual Best-14 ledger days, with no held
    clip. A non-Keep-Everything plaza day directory is a directory-mode unit (the permit covers the day); a
    flat recordings/<id> directory is a names-mode unit naming its exact inventoried media (name, size),
    because the same directory holds every day of its recording. This mirrors the NAS client's
    cleanup_day_refusal.

    A Keep Everything unit is names mode too. Every NAS-present clip of the day needs a live stitched
    survivor (0286), or for ordinary outside-window days an explicitly approved permanent exact raw
    reservation (0320). Swaps retain the stitched-only proof. `ke_held` is the server's read-only KE proof of which clips have no live cover; None (no proof
    taken) holds every clip, and any clip it names refuses its unit. A KE stream is only prepared when a
    completed survivor load exists.

    `gss_held` is the server's live R2 proof of which clips a live or rollback stitched output does not
    cover; None (no proof taken) holds every live or rollback source, and any clip it names refuses its unit.

    A raw day inside or adjacent to keep 20 is a swap (owner, Dec 1: keep-20 on the NAS should be stitched,
    "we dont need both"): a names-mode unit naming only the NAS-present, unheld clips whose stitched copy
    verifiably stays on the NAS; every other clip of the day stays. A day with nothing coverable is skipped.
    (units, excluded); excluded also counts the swap days' NAS-present, unheld clips no stitched copy covers.

    Swaps come first (owner, Dec 2: run them ahead of the collated and KE lanes); swap_only returns only them."""
    sid, ke = w['stream_id'], w['keep_everything']
    excluded = {'files': 0, 'bytes': 0, 'uncovered_files': 0, 'uncovered_bytes': 0}
    if not facts['keep_gss_loaded']:
        raise SystemExit('a complete GSS roster is not loaded: run stoaramactl nas-gss-source-holds load --roster FILE --generations FILE')
    if ke and not facts.get('ke_survivors_loaded'):
        raise SystemExit('a complete Keep Everything survivor load is not loaded: run stoaramactl nas-ke-survivors load --survivors FILE')
    if not facts.get('best14_loaded'):
        raise SystemExit("the stream's Best-14 ledger days are not loaded: run stoaramactl nas-best14-days load --days FILE")
    if not facts['keep20_active']:
        return [], excluded
    # The window is the live ledger authority (0290): the served generation's
    # Best-14 days plus three local days on each end. A stream the authority does
    # not name has no window, so the server refuses every one of its days and
    # this preparer plans none.
    window = facts.get('window')
    if not isinstance(window, dict):
        return [], excluded
    zone = zoneinfo.ZoneInfo(window['timezone'])
    start = pg_timestamp(window['start_at']) if isinstance(window['start_at'], str) else datetime.datetime.fromisoformat(str(window['start_at']))
    end = pg_timestamp(window['end_at']) if isinstance(window['end_at'], str) else datetime.datetime.fromisoformat(str(window['end_at']))
    start = start.astimezone(datetime.timezone.utc)
    end = end.astimezone(datetime.timezone.utc)
    claimed = {(d, day) for d, day, _state, _, _ in facts['claimed']}
    held_dirs = set(facts['held_dirs'])
    best14 = set(facts.get('best14') or ())
    # None means no proof was taken: every live or rollback source is held, the
    # same conservative answer the SQL predicate gives. A KE unit's clips are
    # held the same way against the survivor proof.
    gss_held = None if gss_held is None else set(gss_held)
    ke_held = None if ke_held is None else set(ke_held)
    # The non-KE GSS prefilter never applies to the exact scoped KE clips:
    # their base and survivor predicates prove every known contributor.
    scoped = set(facts.get('ke_source_scope') or ()) if ke else set()
    groups, refused = defaultdict(list), set()
    covered = set(facts.get('swap_covered') or ())
    for path, a, b, held, size, cid, seen, gss_live, swap_held in facts['clips']:
        directory, name = path.rsplit('/', 1) if '/' in path else ('', path)
        if not (DAY_PLAZA_DIR.fullmatch(directory) or DAY_FLAT_DIR.fullmatch(directory)) or folders.get(folder_key(directory)) != sid:
            continue
        date = day_file_date(directory, name, zone)
        if date is None:
            refused.add(directory)  # The server refuses a directory with an undated catalogued name.
            continue
        # A live or rollback GSS source is held by the base predicate's own
        # exclusion, so it is held here only while the server's live R2 proof
        # still names it. No proof at all holds every such source.
        if cid not in scoped and gss_live and (gss_held is None or cid in gss_held):
            held = True
        # Only a Keep Everything unit needs a survivor: a non-KE day outside keep
        # 20 and Best-14 leaves without one (owner, 2026-11-27).
        if ke and size >= 0 and (ke_held is None or cid in ke_held):
            held = swap_held = True
        # A swap reads its own hold (0306); the GSS hold is part of it.
        groups[directory, date].append((pg_timestamp(a), pg_timestamp(b), held, size, cid, name, seen, swap_held))
    # Swaps: raw days inside or adjacent to the window, naming only covered, NAS-present clips unheld by the swap hold.
    swaps = []
    newly_protected = set(facts['newly_protected_days'])
    for (directory, date), clips in sorted(groups.items(), key=lambda g: (g[0][1], g[0][0])):
        if (date.isoformat() in newly_protected or day_outside(zone, start, end, date) or directory in refused or directory in held_dirs
                or (directory, date.isoformat()) in claimed):
            continue
        present = [c for c in clips if c[3] >= 0 and not c[7] and c[1] > c[0]]
        named = [c for c in present if c[4] in covered]
        excluded['uncovered_files'] += len(present) - len(named)
        excluded['uncovered_bytes'] += sum(c[3] for c in present) - sum(c[3] for c in named)
        if named:
            swaps.append(((directory, date), named))
    if swap_only:
        return day_named_units(swaps, sid, ke, zone, start, end), excluded
    eligible = [((directory, date), clips) for (directory, date), clips in sorted(groups.items(), key=lambda g: (g[0][1], g[0][0]))
                if not (directory in refused or directory in held_dirs or (directory, date.isoformat()) in claimed
                        or not any(c[3] >= 0 for c in clips) or not day_outside(zone, start, end, date) or not day_outside_best14(date, best14)
                        or (any(c[4] in scoped for c in clips) and any(c[3] >= 0 and c[4] not in scoped for c in clips))
                        or any(held or not (b > a) or (a < end and b > start) for a, b, held, *_ in clips))]
    # Collated delivery days (non-KE: no copy needed; KE: the server proves the
    # exact live R2 object per output). Only outputs the NAS acknowledged at
    # their catalogued path and size are named; the client refuses the whole
    # unit on the first absent or resized name.
    collated, collated_refused = defaultdict(list), set()
    # Holds are read across every catalogued output of the day (as the server
    # does); only outputs the NAS acknowledged at their path and size, and that
    # no per-file cleanup already removed, are named.
    for path, a, b, held, size, oid, present in facts.get('collated') or ():
        directory, name = path.rsplit('/', 1)
        m = DAY_COLLATED_DIR.fullmatch(directory)
        if not m or folders.get(m[1]) != sid:
            continue
        date = day_file_date(directory, name, zone)
        if date is None:
            collated_refused.add(directory)
            continue
        collated[directory, date].append((pg_timestamp(a), pg_timestamp(b), held, size if present else -1, oid, name, None))
    eligible += [((directory, date), outs) for (directory, date), outs in sorted(collated.items(), key=lambda g: (g[0][1], g[0][0]))
                 if not (directory in collated_refused or directory in held_dirs or (directory, date.isoformat()) in claimed
                         or not any(o[3] >= 0 for o in outs) or not day_outside(zone, start, end, date) or not day_outside_best14(date, best14)
                         or any(held or not (b > a) or (a < end and b > start) for a, b, held, *_ in outs))]
    return day_named_units(swaps + eligible, sid, ke, zone, start, end), excluded


def day_named_units(days, sid, ke, zone, start, end):
    """The units of ((directory, date), clips) days: each day's NAS-present media, named where the unit is names mode."""
    units = []
    for (directory, date), clips in days:
        present = sorted((c for c in clips if c[3] >= 0), key=lambda c: c[5])
        if not present:
            continue
        unit = {'relative_dir': directory, 'local_date': date.isoformat(), 'stream_id': sid,
                'files': len(present), 'bytes': sum(c[3] for c in present)}
        # A Keep Everything unit and a swap are names mode whatever their layout,
        # exactly as cleanupDayModeOf and the NAS client require.
        if ke or not day_outside(zone, start, end, date) or DAY_FLAT_DIR.fullmatch(directory) or DAY_COLLATED_DIR.fullmatch(directory):
            unit['names'] = [{'name': c[5], 'size_bytes': c[3]} for c in present]
        units.append(unit)
    return units


def redundancy_counts(excluded):
    """The day_units exclusion counts under their summary names (all zero when there is nothing to exclude)."""
    get = lambda k: excluded.get(k, 0)
    return {'excluded_files': get('files'), 'excluded_bytes': get('bytes'),
            'swap_uncovered_files': get('uncovered_files'), 'swap_uncovered_bytes': get('uncovered_bytes')}


def day_plans(units, prefix, max_units):
    """Plans of at most max_units units and MAX_DAY_NAMES Keep Everything names each."""
    parts = []
    for u in units:
        if not parts or len(parts[-1]) >= max_units or sum(len(x.get('names', ())) for x in parts[-1]) + len(u.get('names', ())) > MAX_DAY_NAMES:
            parts.append([])
        parts[-1].append(u)
    out = []
    for n, part in enumerate(parts, 1):
        label = '%s-s%d-day-%04d' % (prefix, part[0]['stream_id'], n)
        assert LABEL.match(label), label
        out.append({'label': label, 'policy_sha256': POLICY_SHA, 'plan_sha256': day_digest(part),
                    'files': sum(u['files'] for u in part), 'bytes': sum(u['bytes'] for u in part), 'units': part})
    return out


def validate_day_admission(plan, result, detail):
    try:
        valid = (type(result['id']) is int and result['id'] > 0 and detail['id'] == result['id']
                 and result['plan_sha256'] == detail['plan_sha256'] == plan['plan_sha256'] == day_digest(detail['units'])
                 and detail['label'] == plan['label'] and detail['mode'] == 'dry_run' and detail['policy_sha256'] == POLICY_SHA
                 and detail['files'] == plan['files'] == sum(u['files'] for u in detail['units'])
                 and detail['bytes'] == plan['bytes'] == sum(u['bytes'] for u in detail['units'])
                 and [(u['relative_dir'], u['local_date'], u['stream_id'], u['files'], u['bytes'], u.get('names')) for u in detail['units']]
                 == [(u['relative_dir'], u['local_date'], u['stream_id'], u['files'], u['bytes'], u.get('names')) for u in plan['units']]
                 and all(u['state'] == 'pending' and u['receipts'] == [] for u in detail['units']))
    except (KeyError, TypeError):
        valid = False
    if not valid:
        raise RuntimeError('admitted day plan contract differs; reconcile its label before retrying')


def day_pilot_balance(api):
    """The server's authoritative 0280 pilot balance: (remaining units, remaining
    bytes). The preparer sizes its day selection from it, min()ed with its own
    --max-units/--max-bytes; it never counts claimed work itself."""
    body = service_get(api, 'day-pilot')
    try:
        units, byte_count = body['remaining_units'], body['remaining_bytes']
    except (KeyError, TypeError, AttributeError):
        raise RuntimeError('day pilot balance is invalid') from None
    if type(units) is not int or type(byte_count) is not int or units < 0 or byte_count < 0:
        raise RuntimeError('day pilot balance is invalid')
    return units, byte_count


def day_admitted(plan, psql):
    """Read-only: the id of the day plan holding this proposal's label, or None."""
    rows = query("SELECT coalesce(json_agg(json_build_array(id,plan_sha256)),'[]') FROM nas_cleanup_day_plans "
                 "WHERE account_id=47 AND connection_id=13 AND label='%s'" % plan['label'], psql)
    if rows and rows[0][1] != plan['plan_sha256']:
        raise RuntimeError('day plan label %s holds another digest; reconcile before retrying' % plan['label'])
    return rows[0][0] if rows else None


def day_admit(api, plan, psql):
    """Admit one day plan: its id, or (None, the HTTP 409) for a refusal. A 5xx or transport
    failure can follow a commit (the request outlives the proxy), so before any retry or
    refusal decision read the label back and adopt a plan already admitted under it."""
    for delay in ADMISSION_RETRY_DELAYS:
        refusal = None
        try:
            return service(api, 'POST', 'day-plans', plan)['id'], None
        except urllib.error.HTTPError as exc:
            if exc.code != 409 and exc.code not in TRANSIENT_HTTP:
                raise RuntimeError('day plan admission refused for %s: HTTP %d' % (plan['label'], exc.code)) from None
            refusal = exc if exc.code == 409 else None
        except TRANSPORT_ERRORS:
            pass
        try:
            pid = day_admitted(plan, psql)
        except ReadFailed:
            pid = None
            if refusal:
                raise RuntimeError('day plan admission refusal for %s could not be read back' % plan['label']) from None
        if pid or refusal:
            return pid, None if pid else refusal
        if delay is None:
            raise RuntimeError('day plan admission not confirmed for %s; inspect the label before retrying' % plan['label'])
        time.sleep(delay)


def day_main(a, policy):
    """Prepare (and with --submit admit) NAS-only day-directory plans.

    A non-Keep-Everything stream is prepared under --day-plans as before. A Keep
    Everything stream is prepared too, but only when --ke-day is given: its units
    are names mode, and every NAS-present clip must be covered by a live stitched
    survivor the server proves. That is the owner's rule ("keep everything
    stitched (on r2)"; "stitched copy is enough")."""
    if a.max_units < 1 or a.max_units > MAX_DAY_UNITS:
        raise SystemExit('--max-units must be 1..%d' % MAX_DAY_UNITS)
    if a.max_bytes <= 0:
        raise SystemExit('--max-bytes must be positive')
    folders = load_folders()
    out = pathlib.Path(a.out)
    out.mkdir(parents=True, exist_ok=True)
    units, excluded = [], {}
    if any(policy[sid]['keep_everything'] for sid in a.stream) and not a.ke_day:
        raise SystemExit('Keep Everything day units need --ke-day (NAS_CLEANUP_DAY_KE_ENABLED)')
    streams = sorted(a.stream or policy)
    # The pilot's bound is the server's authoritative balance (0280): the
    # remaining units and bytes after every first permit, whatever the plan's
    # state. The preparer never counts claimed work itself; --max-units and
    # --max-bytes stay an additional ceiling, applied as a min() below.
    balance_units, balance_bytes = day_pilot_balance(a.api)
    for sid in streams:
        ke = bool(policy[sid]['keep_everything'])
        if ke and not a.ke_day:
            continue
        facts = day_stream_rows(policy[sid], a.psql, a.swap_only, a.no_swaps)
        # A live or rollback GSS source is held by SQL; the server's own live R2 HEAD proof is the only
        # authority that releases it, so the preparer asks before it plans. A pre-filter failure holds.
        scoped = set(facts.get('ke_source_scope') or ()) if ke else set()
        gss_held = day_gss_held(a.api, [c[5] for c in facts.get('clips') or () if len(c) > 7 and c[7] and not c[3] and c[5] not in scoped])
        # A Keep Everything clip's survivor is the stitched output its lineage
        # names; the server alone proves it live, so the preparer asks read-only
        # too. No proof at all holds every clip.
        ke_held = set()
        if ke:
            # A held clip stays whatever the proof says, so only unheld ones are asked about.
            ke_held = day_ke_proofs(a.api, facts)
        part, missing = day_units(policy[sid], folders, facts, gss_held, ke_held if ke else None, a.swap_only)
        units += part
        excluded = {k: excluded.get(k, 0) + missing[k] for k in missing}
        print(json.dumps({'phase': 'listed_stream_days', 'stream_id': sid, 'keep_everything': ke, 'units': len(part),
                          'files': sum(u['files'] for u in part), 'bytes': sum(u['bytes'] for u in part),
                          'gss_sources_checked': len(gss_held), 'ke_covers_checked': len(ke_held),
                          **redundancy_counts(missing)}), file=sys.stderr, flush=True)
    max_units, max_bytes = min(a.max_units, balance_units), min(a.max_bytes, balance_bytes)
    # A unit too large for what is left is skipped, not a reason to stop; every
    # skipped unit is reported so the operator can re-bound deliberately.
    bounded, total, skipped = [], 0, []
    for u in units:
        if len(bounded) >= max_units:
            break
        if total + u['bytes'] > max_bytes:
            skipped.append({'relative_dir': u['relative_dir'], 'local_date': u['local_date'],
                            'stream_id': u['stream_id'], 'bytes': u['bytes']})
            continue
        bounded.append(u)
        total += u['bytes']
    units = bounded
    plans = []
    for sid in streams:
        plans += day_plans([u for u in units if u['stream_id'] == sid], a.label_prefix, max_units)
    plans = [] if a.summary_only else plans[:a.max_plans or None]
    for plan in plans:
        (out / (plan['label'] + '.json')).write_text(json.dumps(plan))
    summary = {'policy_sha256': POLICY_SHA, 'mode': 'day_plans', 'streams': streams, 'observed_at_epoch': time.time(),
               'candidate_units': len(units), 'candidate_files': sum(u['files'] for u in units),
               'candidate_bytes': sum(u['bytes'] for u in units),
               'pilot_remaining_units': balance_units, 'pilot_remaining_bytes': balance_bytes,
               'max_units': max_units, 'max_bytes': max_bytes,
               'bound_units': a.max_units, 'bound_bytes': a.max_bytes,
               'skipped_oversized': skipped,
               **redundancy_counts(excluded),
               'plans': [{k: p[k] for k in ('label', 'plan_sha256', 'files', 'bytes')} | {'units': len(p['units']), 'stream_id': p['units'][0]['stream_id']}
                         for p in plans], 'receipts': [], 'deletion_enabled': False}
    for plan in plans if a.submit else ():
        pid, refusal = day_admit(a.api, plan, a.psql)
        if refusal:
            if summary['receipts'] or len(plans) != 1 or len(a.stream) != 1:
                raise RuntimeError('day plan admission refused for %s: HTTP 409' % plan['label'])
            evidence = dict(stream_id=a.stream[0], label=plan['label'], http_status=409,
                            reason=refusal.read(2048).decode(errors='replace'), rejected_at_epoch=time.time())
            with (out / 'admission-rejected.json').open('x') as f:
                json.dump(evidence, f); f.flush(); os.fsync(f.fileno())
            return EXIT_ADMISSION_REJECTED
        detail = service_get(a.api, 'day-plans/' + str(pid))
        validate_day_admission(plan, {'id': pid, 'plan_sha256': plan['plan_sha256']}, detail)
        summary['receipts'].append({'id': pid, 'label': plan['label'], 'stream_id': plan['units'][0]['stream_id'],
                                    'plan_sha256': plan['plan_sha256'], 'units': len(plan['units']),
                                    'files': plan['files'], 'bytes': plan['bytes']})
        print(json.dumps({'phase': 'day_plan_admitted_dry_run', **summary['receipts'][-1]}), flush=True)
    temp = out / 'summary.tmp'
    temp.write_text(json.dumps(summary, indent=1))
    temp.replace(out / 'summary.json')
    print(json.dumps({'phase': 'DAY_PLANS_SUBMITTED' if a.submit else 'DAY_PLANS_PREVIEW', 'candidate_units': summary['candidate_units'],
                      'candidate_files': summary['candidate_files'], 'candidate_bytes': summary['candidate_bytes'],
                      'pilot_remaining_units': summary['pilot_remaining_units'], 'pilot_remaining_bytes': summary['pilot_remaining_bytes'],
                      'skipped_oversized': len(skipped),
                      **redundancy_counts(excluded), 'plans': len(plans), 'admitted': len(summary['receipts']), 'out': str(out), 'deletion_enabled': False}), flush=True)
    return 0


class NoRedirect(urllib.request.HTTPRedirectHandler):
    def redirect_request(self, *args, **kwargs):
        raise RuntimeError('operator redirect refused')


def service(api, method, path, body=None):
    req = urllib.request.Request(api.rstrip('/') + '/api/v1/service/nas-cleanup/' + path, method=method,
                                 data=None if body is None else json.dumps(body).encode(),
                                 headers={'Authorization': 'Bearer ' + os.environ['SERVICE_TOKEN'], 'User-Agent': 'stoarama-operator/1', 'Content-Type': 'application/json'})
    with urllib.request.build_opener(NoRedirect()).open(req, timeout=300) as response:
        # Plan status is ~2.8 KB per completed item; 64 MiB covers the
        # server's 20000-item plan cap.
        return json.loads(response.read(64 << 20))


def service_get(api, path):
    """An idempotent service GET, retried on a transport failure or a transient HTTP status."""
    for delay in READ_RETRY_DELAYS:
        try:
            return service(api, 'GET', path)
        except urllib.error.HTTPError as exc:
            if delay is None or exc.code not in TRANSIENT_HTTP:
                raise
        except TRANSPORT_ERRORS:
            if delay is None:
                raise
        time.sleep(delay)


def submit(api, label, rows, receipts, rejected, atomic=False):
    try:
        result = service(api, 'POST', 'plans', {'label': label, 'items': [{'kind': r['kind'], 'source_id': r['source_id']} for r in rows]})
    except urllib.error.HTTPError as exc:
        if exc.code != 409:
            raise RuntimeError(f'admission not confirmed for {label}: HTTP {exc.code}; inspect the label before retrying')
        if atomic:
            reason = exc.read(2048).decode(errors='replace')
            exc.close()
            raise AdmissionRejected(label, reason) from None
        if len(rows) == 1:
            rejected.append({'label': label, 'kind': rows[0]['kind'], 'source_id': rows[0]['source_id'], 'path': rows[0]['path'], 'reason': exc.read(2000).decode(errors='replace')})
            return
        mid = len(rows) // 2
        submit(api, label + 'a', rows[:mid], receipts, rejected, atomic=atomic)
        submit(api, label + 'b', rows[mid:], receipts, rejected, atomic=atomic)
        return
    detail = service_get(api, 'plans/' + str(result['id']))
    validate_admission(result, detail, label, rows)
    receipts.append({'id': result['id'], 'label': label, 'stream_id': rows[0]['stream_id'], 'plan_sha256': result['plan_sha256'], 'items': len(rows), 'bytes': sum(r['size_bytes'] for r in rows), 'master_deletion_enabled': detail['master_deletion_enabled']})
    print(json.dumps({'phase': 'plan_admitted_dry_run', **receipts[-1]}), flush=True)


def validate_admission(result, detail, label, rows):
    # Admission is unarmed and read-only regardless of the global master.
    # Only the runner's independent enable gates may arm this plan.
    try:
        expected = [(r['kind'], r['source_id']) for r in rows]
        actual = [(i['kind'], i['source_id']) for i in detail['items']]
        reports = detail['results']
        valid = (type(detail['master_deletion_enabled']) is bool
                 and type(result['id']) is int and result['id'] > 0
                 and detail['id'] == result['id'] and detail['label'] == label
                 and re.fullmatch('[a-f0-9]{64}', result['plan_sha256'])
                 and detail['plan_sha256'] == result['plan_sha256']
                 and detail['mode'] == 'dry_run' and detail['policy_current'] is True
                 and detail['policy_sha256'] == POLICY_SHA and detail['allow_nas_only'] is False
                 and detail['approval_reason'] == '' and detail['approved_until'] is None
                 and len(expected) == len(set(expected)) == len(actual) == len(set(actual))
                 and set(expected) == set(actual) and len(reports) == len(expected)
                 and all(type(r['ordinal']) is int for r in reports)
                 and sorted(r['ordinal'] for r in reports) == list(range(1, len(expected) + 1))
                 and all(r['delete_ever_issued'] is False
                         and r['state'] in (None, 'pending', 'leased', 'would_delete') for r in reports))
    except (KeyError, TypeError, ValueError):
        valid = False
    if not valid:
        raise RuntimeError('admitted plan contract differs; reconcile its label before retrying')


def main():
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument('--stream', type=int, action='append', default=[], help='limit to stream id (repeatable)')
    ap.add_argument('--max-items', type=int, default=MAX_PLAN_ITEMS, help='items per plan (1..20000)')
    ap.add_argument('--max-bytes', type=float, default=None, help='byte cap per plan (<=2e12, the backend cap; e.g. 5e9 for a pilot; --day-plans: the trial bound, default 10e9)')
    ap.add_argument('--batch-by', choices=('stream', 'all'), default='stream', help='--submit: group admitted plans into batch manifests')
    ap.add_argument('--i-understand-large-batch', action='store_true', help='required with --batch-by all (one approval spanning every stream)')
    ap.add_argument('--max-plans', type=int, default=0, help='stop after N plans (0 = all)')
    ap.add_argument('--label-prefix', default='k28')
    ap.add_argument('--bucket', default=R2_BUCKET)
    ap.add_argument('--policy', default=str(POLICY_PATH))
    ap.add_argument('--psql', default='psql')
    ap.add_argument('--out', required=True, help='directory for plan inputs and the summary')
    ap.add_argument('--submit', action='store_true', help='admit plans as read-only dry runs via the service API')
    ap.add_argument('--summary-only', action='store_true', help='write candidate totals only; never admit or write plans')
    ap.add_argument('--atomic-admission', action='store_true', help='stop on admission rejection; never split one proposal into several plans')
    ap.add_argument('--api', default='https://stoarama.com')
    ap.add_argument('--scope-cache', help='content-addressed cache of pinned reviewed-scope objects (re-verified on every read)')
    ap.add_argument('--day-plans', action='store_true', help='prepare NAS-only day-directory plans')
    ap.add_argument('--ke-day', action='store_true', help="--day-plans: also prepare Keep Everything day units (NAS_CLEANUP_DAY_KE_ENABLED), each needing a live stitched survivor")
    ap.add_argument('--swap-only', action='store_true', help='--day-plans: prepare only keep-20 swap units (they run ahead of the other lanes)')
    ap.add_argument('--no-swaps', action='store_true', help='--day-plans: prepare no keep-20 swap units (the runner paused swaps)')
    ap.add_argument('--max-units', type=int, default=5, help='--day-plans: cumulative trial bound; units already claimed by live or deleted day plans count too (1..1000)')
    a = ap.parse_args()
    if a.max_bytes is None:
        a.max_bytes = 10e9 if a.day_plans else MAX_PLAN_BYTES
    if (a.swap_only or a.no_swaps) and not a.day_plans or a.swap_only and a.no_swaps:
        raise SystemExit('--swap-only and --no-swaps each need --day-plans, and exclude each other')
    if a.summary_only and (a.submit or len(a.stream) != 1):
        raise SystemExit('--summary-only requires exactly one stream and no --submit')
    if not 1 <= a.max_items <= MAX_PLAN_ITEMS or not 0 < a.max_bytes <= MAX_PLAN_BYTES or a.max_plans < 0 or not re.fullmatch(r'[a-z0-9][a-z0-9-]{0,39}', a.label_prefix):
        raise SystemExit('invalid batching arguments')
    if a.batch_by == 'all' and not a.i_understand_large_batch:
        raise SystemExit('--batch-by all puts every stream under one approval; add --i-understand-large-batch to confirm')
    policy = load_policy(a.policy)
    unknown = set(a.stream) - set(policy)
    if unknown:
        raise SystemExit(f'streams without a keep20 window: {sorted(unknown)}')
    if a.day_plans:
        return day_main(a, policy)
    rows = candidates(policy, set(a.stream), a.bucket, a.psql, a.scope_cache)
    plans = [] if a.summary_only else batches(rows, a.label_prefix, a.max_items, int(a.max_bytes))
    if a.max_plans:
        plans = plans[:a.max_plans]
    out = pathlib.Path(a.out)
    out.mkdir(parents=True, exist_ok=True)
    for label, items in plans:
        (out / (label + '.json')).write_text(json.dumps({'label': label, 'items': [{'kind': r['kind'], 'source_id': r['source_id']} for r in items]}))
    recoverable = [r for r in rows if not r['r2_purged']]
    summary = {'policy_sha256': POLICY_SHA, 'bucket': a.bucket, 'streams': sorted(a.stream or policy), 'observed_at_epoch': time.time(),
               'recoverable_files': len(recoverable), 'recoverable_bytes': sum(r['size_bytes'] for r in recoverable),
               'candidate_files': len(rows), 'candidate_bytes': sum(r['size_bytes'] for r in rows),
               'plans': [{'label': l, 'stream_id': i[0]['stream_id'], 'items': len(i), 'bytes': sum(r['size_bytes'] for r in i)} for l, i in plans],
               'deletion_enabled': False}
    receipts, rejected = [], []
    if a.submit:
        try:
            for label, items in plans:
                submit(a.api, label, items, receipts, rejected, atomic=a.atomic_admission)
        except AdmissionRejected as exc:
            # Only a single atomic POST with no earlier success proves that
            # this stream admitted nothing. Partial or ambiguous runs still fail.
            if len(plans) != 1 or len(a.stream) != 1 or receipts:
                raise
            evidence = dict(stream_id=a.stream[0], label=exc.label, http_status=409,
                            reason=exc.reason, rejected_at_epoch=time.time())
            with (out / 'admission-rejected.json').open('x') as f:
                json.dump(evidence, f); f.flush(); os.fsync(f.fileno())
            directory = os.open(out, os.O_RDONLY)
            try:
                os.fsync(directory)
            finally:
                os.close(directory)
            return EXIT_ADMISSION_REJECTED
        summary.update(receipts=receipts, rejected_at_admission=rejected)
        batch_list = batch_manifests(receipts, a.label_prefix, a.batch_by)
        for b in batch_list:
            (out / ('batch-%s.json' % b['name'])).write_text(json.dumps(b, indent=1))
        summary['batches'] = [{'name': b['name'], 'plans': len(b['plans']), 'files': b['files'], 'bytes': b['bytes'], 'batch_sha256': b['batch_sha256']} for b in batch_list]
    temp = out / 'summary.tmp'
    temp.write_text(json.dumps(summary, indent=1))
    temp.replace(out / 'summary.json')
    print(json.dumps({'phase': 'KEEP28_PLANS_SUBMITTED' if a.submit else 'KEEP28_PLANS_PREVIEW', 'candidate_files': summary['candidate_files'],
                      'candidate_bytes': summary['candidate_bytes'], 'plans': len(plans), 'admitted': len(receipts), 'rejected_items': len(rejected),
                      'out': str(out), 'deletion_enabled': False}), flush=True)


def entrypoint():
    try:
        return main()
    except ReadFailed:
        traceback.print_exc()
        return EXIT_READ_FAILED


if __name__ == '__main__':
    sys.exit(entrypoint())
