# usage: with-env /usr/bin/python3 -I -B autoqueue.py DIR
# Keeps the NAS R2->NAS copy queue ~1.5 h deep with in-window raw that is only in
# R2. Each chunk is one bounded manifest, queued with the reviewed CLI. The
# server enforces the 2 TB NAS free-space floor at lease time.
#
# The tick is bound to one reviewed activation by DIR/feeder-epoch.json: commit,
# CLI digest, window authority, guard baseline and client identity are read from
# that file on every tick and compared with live facts. A missing, stale, future
# or drifting fact fails closed with one typed hold record: nothing is written
# and nothing is queued. Every pre-send check re-runs the whole guard read, so no
# cached or per-chunk subset can drift between selection and the CLI.
# This script never starts, stops or reconfigures a service, never deletes NAS/R2
# objects and never touches cleanup, permit, restore, writer or deletion
# authority.
import datetime
import fcntl
import hashlib
import json
import os
import random
import re
import subprocess
import sys
import time
import types
import urllib.error
import urllib.request

D = sys.argv[1] if len(sys.argv) > 1 else ''

TARGET_BYTES = int(15e6 * 5400)          # ~1.5 h at the measured 15 MB/s (81 GB)
FLOOR_BYTES = 2_000_000_000_000          # #803 continuous-copy free-space floor
RESERVE_BYTES = 100_000_000_000          # #803 reserve above the floor
MAX_ITEMS = 1000                          # copy queue retries a locked item in place (#610)
MAX_CHUNKS = 8
DEADLINE_SECONDS = 270                    # hard per-tick budget under the 300 s StartInterval
POLICY = '060aa7070c7909d78013415f83b76bd0c027a885caf91c67c8b709ac1f4b5811'  # copy lane keeps keep28 header
WORKERS = 6                               # existing 6-worker r2_fast_copy_workers setting
CONNECTION_ID = 13                        # account 47 / connection 13 only
BLOCKED_WATERMARK = 537795                # #803: no blocked row may appear past this id
AGE_MAX_SECONDS = 179                     # 0..179 inclusive; 180 is stale

# The pointed-to helper is reviewed read-only plumbing; the tick trusts its
# bytes, not its path, so the digest is verified before any of it is executed.
PREP_COMMON = '/Users/jelly/stoarama-cleanup-runner/resume-1442-prep/cutover-555-a38b6f26/prep_common.py'
PREP_COMMON_SHA256 = '50287e5d9efe8c5ce6ba2990202c4f96f2b3549bd66a9dbedc3d87a225c12bb8'
WITH_ENV_SHA256 = 'ccd487e75692dbfbbfe58b06ae71bcaa4b56d307452da0f0a245a28ec0275807'
HEALTHZ_URL = 'https://stoarama-api.onrender.com/healthz'  # public canonical read, no credentials
CANARY_SHA256 = '5dcc7d42452b91b519e337837946228ef69dd73cc083b2fadc5d4e646a3c8f02'
# The actual 80 production keys are never committed. The operator installs the
# sealed reviewed file into the runtime dir; only its constant digest lives here.
CANARY_FILE = 'canary-801-keys-80.txt'
CANARY_COUNT = 80
BINDING_NAME = 'feeder-epoch.json'

KEEP_RAW_HOURS = '/Users/jelly/stoarama-cleanup-runner/defer-stitched-raw-20261202/keep-raw-hours.tsv'

ITEM_FIELDS = ('bucket', 'end_at', 'kind', 'object_key', 'recording_id',
               'relative_path', 'sha256', 'size_bytes', 'source_id',
               'start_at', 'stream_id')

HEX32 = re.compile(r'[a-f0-9]{32}')
HEX40 = re.compile(r'[a-f0-9]{40}')
HEX64 = re.compile(r'[a-f0-9]{64}')
SAFE_KEY = re.compile(r'[A-Za-z0-9][A-Za-z0-9._/-]*')
STAMP = re.compile(r'\d{4}-\d{2}-\d{2}T\d{2}:\d{2}:\d{2}\.\d{6}Z')
# One drained fence: left(endpoint_sha256,12)||':'||r2_retirement_writes_blocked(...)
FENCE_DRAINED = re.compile(r'[a-f0-9]{12}:true')

COMMON = None


class Halt(Exception):
    """One typed, bounded refusal. Never carries free-form diagnostics."""

    def __init__(self, code, subject=None, alert=False):
        super().__init__(code)
        self.code = code
        self.subject = subject or {}
        self.alert = alert

    def record(self):
        record = {'tick': 'hold', 'code': self.code}
        for key in sorted(self.subject):
            value = self.subject[key]
            if type(value) in (bool, int):
                record[key] = value
            elif isinstance(value, str) and HEX64.fullmatch(value):
                record[key] = value
        return record


def _int(value):
    return value if type(value) is int else -1


def _digest_bytes(raw):
    return hashlib.sha256(raw).hexdigest()


def _digest(path):
    value = hashlib.sha256()
    with open(path, 'rb') as source:
        for block in iter(lambda: source.read(1024 * 1024), b''):
            value.update(block)
    return value.hexdigest()


def _canon(rows):
    return sorted(json.dumps(row, sort_keys=True, default=str) for row in rows)


def log(rec):
    rec['at'] = datetime.datetime.now(datetime.timezone.utc).isoformat()
    with open(D + '/runs.jsonl', 'a') as f:
        f.write(json.dumps(rec) + '\n')
    print(json.dumps(rec), flush=True)


# --- the reviewed helper and the bound CLI -------------------------------

def _load_common():
    # Execute the exact reviewed bytes, never a path that could change between
    # the digest check and the import.
    try:
        with open(PREP_COMMON, 'rb') as source:
            raw = source.read()
    except OSError:
        raise Halt('helper_missing', alert=True) from None
    if _digest_bytes(raw) != PREP_COMMON_SHA256:
        raise Halt('helper_digest_mismatch', alert=True)
    module = types.ModuleType('prep_common')
    module.__file__ = PREP_COMMON
    exec(compile(raw, PREP_COMMON, 'exec'), module.__dict__)
    return module


def common():
    global COMMON
    if COMMON is None:
        COMMON = _load_common()
    return COMMON


def read(sql):
    """The installed helper's exact contract: one identity-guarded, read-only
    READ COMMITTED transaction (its own BEGIN and ROLLBACK), returning
    `json.loads(q.stdout)` for the one statement's row."""
    try:
        return common().read(sql)
    except AssertionError:
        raise Halt('read_failed', alert=True) from None


def read_json(sql, many=False):
    """The helper already decoded its single JSON row; anything else is a
    refusal. No text re-parsing, no alternate shapes."""
    value = read(sql)
    if many:
        if not isinstance(value, list):
            raise Halt('read_invalid', alert=True)
        return value
    if not isinstance(value, dict):
        raise Halt('read_invalid', alert=True)
    return value


def ctl():
    return D + '/stoaramactl'


def verify_cli(binding):
    try:
        actual = _digest(ctl())
    except OSError:
        raise Halt('cli_missing', alert=True) from None
    if actual != binding['cli_sha256']:
        raise Halt('cli_digest_mismatch', {'cli_sha256': actual}, alert=True)


def verify_script(binding):
    """When the binding pins this script's bytes, the running file must match.
    A missing pin is a missing enable-time fact, not a pass."""
    if 'script_sha256' not in binding:
        return
    try:
        actual = _digest(os.path.abspath(__file__))
    except OSError:
        raise Halt('script_missing', alert=True) from None
    if actual != binding['script_sha256']:
        raise Halt('script_digest_mismatch', {'script_sha256': actual}, alert=True)


def healthz(binding):
    request = urllib.request.Request(HEALTHZ_URL, headers={
        'Accept': 'application/json', 'User-Agent': 'stoarama-r2copy-autoqueue'})
    try:
        with urllib.request.urlopen(request, timeout=5) as response:
            status = getattr(response, 'status', getattr(response, 'code', 0))
            raw = response.read(16385)
    except (OSError, ValueError, urllib.error.URLError):
        raise Halt('healthz_unavailable', alert=True) from None
    if status != 200:
        raise Halt('healthz_status', {'status': _int(status)}, alert=True)
    if len(raw) > 16384:
        raise Halt('healthz_oversize', alert=True)
    try:
        body = json.loads(raw)
    except ValueError:
        raise Halt('healthz_invalid', alert=True) from None
    if not isinstance(body, dict) or body.get('ok') is not True:
        raise Halt('healthz_not_ok', alert=True)
    if body.get('commit') != binding['commit']:
        raise Halt('healthz_commit_mismatch', alert=True)


# --- the runtime binding -------------------------------------------------

def binding_path():
    return D + '/' + BINDING_NAME


def load_binding():
    try:
        with open(binding_path(), 'rb') as source:
            raw = source.read()
    except OSError:
        raise Halt('binding_missing', alert=True) from None
    if len(raw) > 64 * 1024:
        raise Halt('binding_oversize', alert=True)
    try:
        data = json.loads(raw)
    except ValueError:
        raise Halt('binding_invalid', alert=True) from None
    binding = validate_binding(data)
    binding['sha256'] = _digest_bytes(raw)
    return binding


def _require(ok, code='binding_invalid'):
    if not ok:
        raise Halt(code, alert=True)


def validate_binding(data):
    """Validate the exact enable-time binding. Every required property is
    checked here, once, so the tick only compares typed live facts."""
    _require(isinstance(data, dict))
    _require(data.get('schema') == 'stoarama.feeder-epoch.v1')
    _require(isinstance(data.get('commit'), str) and bool(HEX40.fullmatch(data['commit'])))
    _require(isinstance(data.get('cli_sha256'), str) and bool(HEX64.fullmatch(data['cli_sha256'])))
    _require(data.get('canary_sha256') == CANARY_SHA256, 'canary_binding_mismatch')
    _require(isinstance(data.get('guard_digest'), str) and bool(HEX64.fullmatch(data['guard_digest'])))
    _require(type(data.get('guard_count')) is int and data['guard_count'] >= 0)
    _require(isinstance(data.get('boot'), str) and 0 < len(data['boot']) <= 128)
    _require(isinstance(data.get('client_version'), str) and 0 < len(data['client_version']) <= 64)
    _require(type(data.get('workers')) is int and data['workers'] == WORKERS, 'workers_binding_mismatch')
    _require(isinstance(data.get('pg_start'), str) and len(data['pg_start']) > 0)
    migrations = data.get('migrations')
    _require(isinstance(migrations, list) and bool(migrations))
    _require(all(isinstance(v, str) and v for v in migrations))
    _require(migrations == sorted(migrations) and len(set(migrations)) == len(migrations))
    _require(isinstance(data.get('pin'), str) and bool(HEX32.fullmatch(data['pin'])))
    # The binding pins the actual freeze row and the actual drained fence row;
    # an empty list or empty drained string is an unknown fact, not a pass.
    freeze = data.get('freeze')
    _require(isinstance(freeze, list) and len(freeze) == 1)
    _require(isinstance(freeze[0], dict) and freeze[0].get('singleton') is True)
    _require(freeze[0].get('frozen') is True)
    _require(freeze[0].get('generation') == data['pin'])
    fences = data.get('fence_rows')
    _require(isinstance(fences, list) and len(fences) == 1)
    _require(isinstance(fences[0], dict) and fences[0].get('singleton') is True)
    _require(fences[0].get('bucket') == 'stoarama')
    _require(isinstance(fences[0].get('endpoint_sha256'), str)
             and bool(HEX64.fullmatch(fences[0]['endpoint_sha256'])))
    _require(isinstance(data.get('fence_drained'), str)
             and bool(FENCE_DRAINED.fullmatch(data['fence_drained'])))
    _require(data['fence_drained'].split(':')[0]
             == fences[0]['endpoint_sha256'][:12], 'fence_binding')
    _require(type(data.get('local_mismatch')) is int and data['local_mismatch'] == 0)
    binding = {
        'schema': data['schema'],
        'commit': data['commit'],
        'cli_sha256': data['cli_sha256'],
        'canary_sha256': data['canary_sha256'],
        'guard_digest': data['guard_digest'],
        'guard_count': data['guard_count'],
        'boot': data['boot'],
        'client_version': data['client_version'],
        'workers': data['workers'],
        'pg_start': data['pg_start'],
        'migrations': list(migrations),
        'freeze': _canon(data['freeze']),
        'fence_rows': _canon(data['fence_rows']),
        'fence_drained': data['fence_drained'],
        'local_mismatch': data['local_mismatch'],
        'pin': data['pin'],
    }
    for name in ('storage_version', 'script_sha256', 'prep_common_sha256',
                 'with_env_sha256', 'raw_plist_sha256', 'served_plist_sha256'):
        if name in data:
            _require(isinstance(data[name], str) and len(data[name]) > 0)
            binding[name] = data[name]
    if 'storage_version' in binding:
        _require(binding['storage_version'] == binding['client_version'], 'storage_binding')
    if 'prep_common_sha256' in binding:
        _require(binding['prep_common_sha256'] == PREP_COMMON_SHA256, 'helper_binding_mismatch')
    if 'with_env_sha256' in binding:
        _require(binding['with_env_sha256'] == WITH_ENV_SHA256, 'with_env_binding_mismatch')
    return binding


def canary_keys():
    """Read DIR/canary-801-keys-80.txt (installed by the operator, never from
    the repo) and pin its exact 80 safe object keys."""
    try:
        with open(D + '/' + CANARY_FILE, 'rb') as source:
            raw = source.read()
    except OSError:
        raise Halt('canary_missing', alert=True) from None
    if _digest_bytes(raw) != CANARY_SHA256:
        raise Halt('canary_digest_mismatch', alert=True)
    keys = [line.strip() for line in raw.decode('utf-8', 'replace').splitlines() if line.strip()]
    if len(keys) != CANARY_COUNT or len(set(keys)) != CANARY_COUNT:
        raise Halt('canary_count_mismatch', alert=True)
    for key in keys:
        # Exact safe ASCII object keys: relative, no empty, dot or parent segment.
        parts = key.split('/')
        if (len(key) > 512 or not SAFE_KEY.fullmatch(key)
                or any(part in ('', '.', '..') or part.startswith('.') for part in parts)):
            raise Halt('canary_unsafe_key', alert=True)
    return keys


def canary_sql(keys):
    return ','.join("'" + key + "'" for key in keys)


# --- live facts ----------------------------------------------------------

# One statement inside the helper's own identity-guarded READ COMMITTED READ
# ONLY transaction (the helper supplies BEGIN and ROLLBACK; this SQL must never
# add its own). A single statement sees one consistent snapshot even under READ
# COMMITTED, so every value below belongs to the same instant 'at'.
GUARD_SQL = """SELECT json_build_object(
 'at',clock_timestamp(),
 'pg_start',pg_postmaster_start_time(),
 'migrations',(SELECT json_agg(version ORDER BY version) FROM schema_migrations),
 'pin',(SELECT generation FROM gss_public_generation_pin),
 'freeze',(SELECT coalesce(jsonb_agg(to_jsonb(f) ORDER BY f.singleton),'[]'::jsonb) FROM publication_freeze f),
 'fence_rows',(SELECT coalesce(jsonb_agg(to_jsonb(f) ORDER BY f.bucket,f.endpoint_sha256),'[]'::jsonb) FROM r2_retirement_writer_fences f),
 'fence_drained',(SELECT string_agg(left(endpoint_sha256,12)||':'||r2_retirement_writes_blocked(bucket,endpoint_sha256),',' ORDER BY bucket,endpoint_sha256) FROM r2_retirement_writer_fences),
 'v3',(SELECT json_build_object(
   'receipts',(SELECT count(*) FROM ke_v3_receipts),
   'custody',(SELECT count(*) FROM ke_v3_custody),
   'attempts',(SELECT count(*) FROM ke_v3_retire_attempts),
   'absent',(SELECT count(*) FROM ke_v3_retire_absent),
   'waivers',(SELECT count(*) FROM ke_v3_waivers),
   'unresolved',(SELECT count(*) FROM ke_v3_retire_attempts a WHERE NOT EXISTS(SELECT 1 FROM ke_v3_retire_absent z WHERE z.attempt_id=a.id)))),
 'open',(SELECT json_build_object(
   'plans',(SELECT count(*) FROM nas_cleanup_plans WHERE mode='enabled'),
   'batches',(SELECT count(*) FROM nas_cleanup_batches WHERE mode='enabled'),
   'issued',(SELECT count(*) FROM nas_cleanup_items WHERE state='delete_issued'),
   'permits',(SELECT count(*) FROM nas_cleanup_day_units WHERE state='permitted' OR permit_expires_at IS NOT NULL),
   'restore',(SELECT count(*) FROM nas_restore_requests WHERE state IN ('pending','leased') OR put_expires_at>clock_timestamp()),
   'writers',(SELECT count(*) FROM r2_retirement_writer_operations WHERE completed_at IS NULL),
   'selected',(SELECT count(*) FROM nas_selected_verify_items i JOIN nas_selected_verify_plans p ON p.id=i.plan_id WHERE p.connection_id={connection} AND i.state IN ('pending','leased')),
   'day_plans',(SELECT count(*) FROM nas_cleanup_day_plans WHERE mode<>'retired'),
   'inventory',(SELECT count(*) FROM nas_day_inventory_units WHERE state IN ('pending','leased')))),
 'blocked',(SELECT json_build_object('count',count(*),'digest',encode(sha256(convert_to(coalesce(string_agg(id::text||chr(9)||blocked_reason||chr(9)||((extract(epoch FROM updated_at)*1000000)::bigint)::text||chr(10),'' ORDER BY id),''),'UTF8')),'hex')) FROM nas_r2_copy_items WHERE connection_id={connection} AND state='blocked' AND blocked_reason NOT IN ('source_changed','verify_missing')),
 'new_blocked',(SELECT count(*) FROM nas_r2_copy_items WHERE connection_id={connection} AND id>{watermark} AND state='blocked'),
 'queue_active',(SELECT json_build_object('count',count(*),'bytes',coalesce(sum((item->>'size_bytes')::bigint),0)) FROM nas_r2_copy_items WHERE connection_id={connection} AND state IN ('pending','leased','refresh_pending','refresh_leased')),
 'canary_queued',(SELECT count(*) FROM nas_r2_copy_items WHERE connection_id={connection} AND item->>'bucket'='stoarama' AND item->>'object_key' IN ({canary}) AND state<>'verified'),
 'workers',(SELECT r2_fast_copy_workers FROM connections WHERE id={connection}),
 'storage',(SELECT json_build_object(
   'boot',client_boot_id,'version',client_version,'storage_version',nas_storage_client_version,
   'free',nas_storage_free_bytes,
   'budget_at',nas_storage_budget_at,'host_at',nas_host_reported_at,
   'reported_at',nas_storage_reported_at,'local_at',nas_cleanup_status_at,
   'host_age',floor(extract(epoch FROM clock_timestamp()-nas_host_reported_at)),
   'budget_age',floor(extract(epoch FROM clock_timestamp()-nas_storage_budget_at)),
   'reported_age',floor(extract(epoch FROM clock_timestamp()-nas_storage_reported_at)),
   'local_mismatch',(nas_cleanup_status->'r2_copy'->>'mismatch_latched')::bigint,
   'local_age',floor(extract(epoch FROM clock_timestamp()-nas_cleanup_status_at))) FROM connections WHERE id={connection})
)
"""


def guard_read(canary):
    """The one live-fact read: before the tick and again before every send."""
    sql = GUARD_SQL.replace('{watermark}', str(BLOCKED_WATERMARK))
    sql = sql.replace('{connection}', str(CONNECTION_ID))
    return read_json("SET LOCAL statement_timeout='5s';" + sql.replace('{canary}', canary_sql(canary)))


def check_guard(guard, binding):
    """Validate one full guard read and return the typed facts it proves.

    Every pre-send check re-runs this against a fresh single-statement read, so
    the epoch, the whole authority set, the boot/storage identity, the 0..179 s
    ages, the exact-80 veto, the queue and the floor are proven together at the
    instant of that read. There is no cached or per-chunk subset.
    """
    if not isinstance(guard, dict):
        raise Halt('guard_unavailable', alert=True)
    for name in ('pg_start', 'migrations', 'pin', 'freeze', 'fence_rows', 'fence_drained',
                 'v3', 'open', 'blocked', 'new_blocked', 'queue_active', 'canary_queued',
                 'workers', 'storage'):
        if name not in guard:
            raise Halt('guard_incomplete', alert=True)
    if guard['migrations'] != binding['migrations']:
        raise Halt('migrations_drift', alert=True)
    if str(guard['pg_start']) != binding['pg_start']:
        raise Halt('pg_start_drift', alert=True)
    if guard['pin'] != binding['pin']:
        raise Halt('pin_drift', alert=True)
    if _canon(guard['freeze']) != binding['freeze']:
        raise Halt('freeze_drift', alert=True)
    if _canon(guard['fence_rows']) != binding['fence_rows']:
        raise Halt('fence_drift', alert=True)
    if guard['fence_drained'] != binding['fence_drained']:
        raise Halt('fence_drift', alert=True)
    v3 = guard['v3'] if isinstance(guard['v3'], dict) else {}
    for name in ('receipts', 'custody', 'attempts', 'absent', 'waivers', 'unresolved'):
        count = _int(v3.get(name))
        if count != 0:
            raise Halt('v3_not_empty', {'v3_' + name: count}, alert=True)
    opened = guard['open'] if isinstance(guard['open'], dict) else {}
    for name in ('plans', 'batches', 'issued', 'permits', 'restore', 'writers', 'selected',
                 'day_plans', 'inventory'):
        count = _int(opened.get(name))
        if count != 0:
            raise Halt('authority_open', {name: count}, alert=True)
    blocked = guard['blocked'] if isinstance(guard['blocked'], dict) else {}
    if _int(blocked.get('count')) != binding['guard_count']:
        raise Halt('guard_drift', {'guard_count': _int(blocked.get('count'))}, alert=True)
    if blocked.get('digest') != binding['guard_digest']:
        raise Halt('guard_drift', alert=True)
    if _int(guard['new_blocked']) != 0:
        raise Halt('blocked_growth', {'new_blocked': _int(guard['new_blocked'])}, alert=True)
    if _int(guard['workers']) != WORKERS or binding['workers'] != WORKERS:
        raise Halt('workers_drift', {'workers': _int(guard['workers'])}, alert=True)
    canary_queued = guard['canary_queued']
    if type(canary_queued) is not int:
        raise Halt('guard_incomplete', alert=True)
    if canary_queued != 0:
        raise Halt('canary_queued', {'canary_queued': canary_queued})
    storage = guard['storage'] if isinstance(guard['storage'], dict) else {}
    boot = storage.get('boot')
    version = storage.get('version')
    storage_version = storage.get('storage_version')
    if not isinstance(boot, str) or boot != binding['boot']:
        raise Halt('boot_drift', alert=True)
    if not isinstance(version, str) or version != binding['client_version']:
        raise Halt('client_version_drift', alert=True)
    if not isinstance(storage_version, str) or storage_version != binding['client_version']:
        raise Halt('storage_binding', alert=True)
    for name in ('budget_at', 'host_at', 'reported_at', 'local_at'):
        # A missing timestamp is a typed refusal, not a pass: the A2 ruling
        # explicitly allows a fail-closed first tick on stale/null host/budget.
        if not isinstance(storage.get(name), str) or not storage[name]:
            raise Halt(name + '_missing')
    ages = {}
    for name in ('budget_age', 'host_age', 'reported_age', 'local_age'):
        age = storage.get(name)
        if type(age) is not int or not 0 <= age <= AGE_MAX_SECONDS:
            raise Halt(name, {name: _int(age)}, alert=True)
        ages[name] = age
    if _int(storage.get('local_mismatch')) != 0:
        raise Halt('local_mismatch', {'local_mismatch': _int(storage.get('local_mismatch'))}, alert=True)
    free = storage.get('free')
    if type(free) is not int or free <= 0:
        raise Halt('free_missing', alert=True)
    queue = guard['queue_active'] if isinstance(guard['queue_active'], dict) else {}
    depth = queue.get('bytes')
    if type(depth) is not int or depth < 0:
        raise Halt('flow_unavailable', alert=True)
    if free <= FLOOR_BYTES + RESERVE_BYTES:
        raise Halt('floor', {'nas_free': free})
    return {'free': free, 'depth': depth,
            'canary_queued': canary_queued,
            'budget_at': storage['budget_at'], 'host_at': storage['host_at'],
            'reported_at': storage['reported_at'], 'local_at': storage['local_at'],
            'ages': ages}


def headroom(free, depth):
    # Never spend the #803 floor and reserve, and never exceed the target depth
    # once every live queue obligation is already counted.
    return min(TARGET_BYTES - depth, free - FLOOR_BYTES - RESERVE_BYTES - depth)


# --- selection ----------------------------------------------------------

def queued_bytes():
    # A summary read, never a gate: the helper returns the one scalar it sees.
    value = read("""SELECT coalesce(sum((item->>'size_bytes')::bigint),0) FROM nas_r2_copy_items
        WHERE connection_id=13 AND state IN ('pending','leased','refresh_pending','refresh_leased')""")
    return value if type(value) is int else 0


def skipped():
    try:
        with open(D + '/skip-source-ids.txt') as source:
            raw = source.read().split()
    except FileNotFoundError:
        return set()
    try:
        return {int(x) for x in raw}
    except ValueError:
        raise Halt('skip_file_invalid', alert=True) from None


def keep_raw_hours():
    # Daytime hours with no stitched output coming (stitch-gap list, Dec 2): their raw still copies.
    try:
        with open(KEEP_RAW_HOURS) as source:
            rows = [l.split(chr(9))[:3] for l in source.read().splitlines()[1:]]
    except OSError:
        raise Halt('keep_hours_missing', alert=True) from None
    for sid, day, h in rows:
        if (not sid.isdigit() or not re.fullmatch(r"\d{4}-\d{2}-\d{2}", day)
                or not h.isdigit() or not 1 <= int(h) <= 12):
            raise Halt('keep_hours_invalid', alert=True)
    return ",".join("(%d,date %s,%d)" % (int(sid), chr(39) + day + chr(39), 7 + int(h)) for sid, day, h in rows)


def candidates_sql(limit, canary):
    keep = keep_raw_hours()
    skip = ','.join(str(s) for s in sorted(skipped())) or '0'
    # One row per clip overlapping its stream's pinned 20-day window (the
    # immutable RAW intersection) AND its live effective view. KE included
    # (Deniz: "the nas keeps all keep 20 footage"). The served generation's
    # sealed canary keys never enter this lane.
    return f"""SELECT coalesce(jsonb_agg(jsonb_build_object(
      'kind',x.kind,'source_id',x.source_id,'recording_id',x.recording_id,'stream_id',x.stream_id,
      'bucket',x.bucket,'object_key',x.object_key,'relative_path',x.relative_path,
      'size_bytes',x.size_bytes,'sha256',x.sha256,'start_at',x.start_at,'end_at',x.end_at)
      ORDER BY x.first_end, x.source_id),'[]') FROM (
     SELECT 'raw' kind, c.id source_id, c.recording_id, r.stream_id, c.bucket, c.object_key, c.display_path relative_path,
            c.size_bytes, lower(c.sha256) sha256,
            to_char(c.clip_start_at AT TIME ZONE 'UTC','YYYY-MM-DD"T"HH24:MI:SS.US"Z"') start_at,
            to_char(c.clip_end_at AT TIME ZONE 'UTC','YYYY-MM-DD"T"HH24:MI:SS.US"Z"') end_at,
            (SELECT min(w.end_at) FROM nas_media_keep20_windows w WHERE w.stream_id=r.stream_id
              AND c.clip_start_at<w.end_at AND c.clip_end_at>w.start_at) first_end
     FROM recordings r JOIN recording_clips c ON c.recording_id=r.id AND c.bucket='stoarama' AND c.purged_at IS NULL
     WHERE r.account_id=47 AND c.size_bytes>0 AND c.size_bytes<=2147483648 AND coalesce(c.sha256,'')<>''
       AND c.id NOT IN ({skip})
       AND c.object_key NOT IN ({canary})
       AND EXISTS(SELECT 1 FROM nas_media_keep20_windows w WHERE w.stream_id=r.stream_id
                  AND c.clip_start_at<w.end_at AND c.clip_end_at>w.start_at)
       AND EXISTS(SELECT 1 FROM nas_media_keep20_effective_windows w WHERE w.stream_id=r.stream_id
                  AND c.clip_start_at<w.end_at_effective AND c.clip_end_at>w.start_at_effective)
       -- A key V3 custody says has left R2 never re-enters raw copy; an
       -- unknown answer is treated as left, never as a bypass.
       AND coalesce(ke_v3_key_left_r2(c.object_key),true)=false
       AND NOT EXISTS(SELECT 1 FROM nas_inventory_files f WHERE f.connection_id=13 AND f.clip_id=c.id AND f.state='present')
       -- No raw for keep-20 hours stitching covers (collation hours local 08:00-19:59): their stitched
       -- output exists or is planned (Mooney 2026-12-02; Deniz Nov 26 "we dont need both").
       AND NOT EXISTS(SELECT 1 FROM nas_media_keep20_windows z WHERE z.stream_id=r.stream_id
                  AND extract(hour FROM c.clip_start_at AT TIME ZONE z.timezone) BETWEEN 8 AND 19
                  AND extract(hour FROM (c.clip_end_at - interval '1 millisecond') AT TIME ZONE z.timezone) BETWEEN 8 AND 19
                  AND NOT EXISTS(SELECT 1 FROM (VALUES {keep}) k(sid,day,h) WHERE k.sid=r.stream_id
                    AND ((c.clip_start_at AT TIME ZONE z.timezone)::date=k.day AND extract(hour FROM c.clip_start_at AT TIME ZONE z.timezone)=k.h
                       OR ((c.clip_end_at - interval '1 millisecond') AT TIME ZONE z.timezone)::date=k.day
                          AND extract(hour FROM (c.clip_end_at - interval '1 millisecond') AT TIME ZONE z.timezone)=k.h)))
       AND NOT EXISTS(SELECT 1 FROM nas_r2_copy_items q WHERE q.connection_id=13 AND q.kind='raw' AND q.source_id=c.id)
     ORDER BY first_end, c.id LIMIT {limit}) x"""


def candidates(limit, want_bytes, canary):
    rows = read_json(candidates_sql(limit, canary_sql(canary)), many=True)
    if not isinstance(rows, list):
        raise Halt('candidates_unavailable', alert=True)
    seen_paths = set()
    rows = [r for r in rows if not (r['relative_path'] in seen_paths or seen_paths.add(r['relative_path']))]
    out, total = [], 0
    for r in rows:
        # Only append a row when its full size still fits: never overshoot.
        if total + r['size_bytes'] > want_bytes:
            break
        out.append(r)
        total += r['size_bytes']
    return out


def assert_manifest(rows, canary):
    """Python mirror of the SQL veto: the manifest can never carry a canary key."""
    keys = set(canary)
    for row in rows:
        if set(row) != set(ITEM_FIELDS):
            raise Halt('manifest_field_mismatch', alert=True)
        if row['object_key'] in keys:
            raise Halt('canary_in_manifest', alert=True)
        if row['kind'] != 'raw' or row['bucket'] != 'stoarama':
            raise Halt('manifest_identity_mismatch', alert=True)
        if type(row['size_bytes']) is not int or row['size_bytes'] <= 0:
            raise Halt('manifest_size_mismatch', alert=True)
        if not isinstance(row['sha256'], str) or not HEX64.fullmatch(row['sha256']):
            raise Halt('manifest_sha_mismatch', alert=True)
        if not isinstance(row['start_at'], str) or not STAMP.fullmatch(row['start_at']):
            raise Halt('manifest_time_mismatch', alert=True)
        if not isinstance(row['end_at'], str) or not STAMP.fullmatch(row['end_at']):
            raise Halt('manifest_time_mismatch', alert=True)


# --- queueing ----------------------------------------------------------

# The only item-specific source verdicts a reviewed CLI reports, exactly as
# LoadNASR2CopySourceInWindows writes them. They mean one source's identity
# changed, was held/retired, or no longer exists; they never mean a window,
# authority or transport failure.
SOURCE_VERDICTS = (
    'copy source changed, held, retired or outside policy',
    'copy source unavailable',
    'copy path has another catalog identity',
    'copy recording changed',
)


# The reviewed CLI reports a database problem as a typed finish failure:
# "stoarama: database: statement=… sqlstate=… cause=…". Only contention and
# transport unavailability are safe to retry; a SQL error is not.
RETRYABLE_CAUSES = (
    'cause=connection_error', 'cause=connection_closed', 'cause=connection_refused',
    'cause=network_timeout', 'cause=dns_error', 'cause=pool_closed',
)


def classify(text):
    """Typed refusal class.

    Retry only the known contention/unavailability results. Skip a source only
    for one exact item-specific identity verdict; a window, authority, permit,
    SQL or transport refusal never widens the skip file.
    """
    if not isinstance(text, str):
        return 'refused', None
    if re.search(r'(?<!\S)sqlstate=55P03(?=\s|$)', text):
        return 'lock_contention', None
    if 'database_unavailable' in text or any(cause in text for cause in RETRYABLE_CAUSES):
        return 'database_unavailable', None
    match = re.search(r"copy source (\d+): .*?copy source identity changed: (.*)", text, re.S)
    if match is None:
        return 'refused', None
    if match.group(2).strip().rstrip('.') not in [v.rstrip('.') for v in SOURCE_VERDICTS]:
        return 'refused', None
    return 'source_identity', int(match.group(1))


def queue_chunk(rows, canary, deadline, binding, state):
    """One manifest for one chunk, then the reviewed CLI.

    The whole guard read is proven immediately before the manifest and again
    immediately before every send, including retries. Only a typed `55P03`
    contention is retried with exact manifest identity; earlier items may have
    committed. `database_unavailable` and a
    timeout are ambiguous, so they hold rather than resend.
    """
    assert_manifest(rows, canary)
    chunk = sum(r['size_bytes'] for r in rows)
    if chunk > headroom(state['free'], state['depth']):
        raise Halt('capacity_shrink', {'available': headroom(state['free'], state['depth']),
                                       'chunk': chunk})
    # Fresh full guard immediately before the manifest: the epoch, authority,
    # ages, exact-80 veto, queue depth and floor are proven at this instant.
    fresh = check_guard(guard_read(canary), binding)
    if time.monotonic() >= deadline:
        raise Halt('retry_budget')
    left = headroom(fresh['free'], fresh['depth'])
    if left <= 0:
        raise Halt('capacity', {'available': left})
    if chunk > left:
        raise Halt('capacity_shrink', {'available': left, 'chunk': chunk})
    stamp = datetime.datetime.now(datetime.timezone.utc).strftime('%Y%m%dT%H%M%S%fZ')
    src = hashlib.sha256(json.dumps(rows, sort_keys=True).encode()).hexdigest()
    hdr = dict(version=1, policy_sha256=POLICY, source_sha256=src, items=len(rows),
               bytes=chunk)
    os.makedirs(D + '/manifests', exist_ok=True)
    path = f'{D}/manifests/q-{stamp}.jsonl'
    with open(path, 'x') as f:
        f.write(json.dumps(dict(header=hdr), sort_keys=True, separators=(',', ':')) + '\n')
        for r in rows:
            f.write(json.dumps(r, sort_keys=True, separators=(',', ':')) + '\n')
    with open(path, 'rb') as source:
        digest = _digest_bytes(source.read())
    code, refused = '', None
    attempt = 0
    # Fast-copy leases hold the COPY work-window lock briefly but constantly;
    # retry that typed contention with jitter until the tick's wall-clock budget
    # runs out. Earlier items may have committed; the native exact-identity
    # conflict update never reopens them, and the full size is charged again.
    while time.monotonic() < deadline:
        verify_cli(binding)  # a swapped CLI must never see this manifest
        healthz(binding)  # the live commit must still match on every send
        # A fresh full guard immediately before every send, including retries.
        # A retry also re-proves the exact remaining capacity against the same
        # manifest. A typed 55P03 refused this statement; earlier items may
        # have committed. The next tick re-reads state instead of assuming zero writes.
        fresh = check_guard(guard_read(canary), binding)
        left = headroom(fresh['free'], fresh['depth'])
        if left <= 0:
            raise Halt('capacity', {'available': left})
        if chunk > left:
            raise Halt('capacity_shrink', {'available': left, 'chunk': chunk})
        remaining = deadline - time.monotonic()
        if remaining <= 0:
            raise Halt('retry_budget')
        attempt += 1
        try:
            p = subprocess.run([ctl(), 'nas-r2-copy', 'queue', '--input', path,
                                '--sha256', digest, '--apply'],
                               capture_output=True, text=True,
                               timeout=remaining)
        except subprocess.TimeoutExpired:
            # An ambiguous timeout is never retried: the next tick filters the
            # live rows, and a rerun could only re-open what already committed.
            return hdr, None, 'apply_ambiguous', None, fresh
        if p.returncode == 0:
            return hdr, attempt, '', None, fresh
        code, refused = classify((p.stderr or '') + (p.stdout or ''))
        if code != 'lock_contention':
            # `database_unavailable` is not retried: the CLI may have committed
            # part of this manifest before the transport failed, and a resend
            # could not prove the native identity was untouched. Only a typed
            # lock contention is retried against exact manifest identity.
            return hdr, None, code, refused, None
        time.sleep(random.uniform(0.5, 4))  # rows already committed stay; a rerun queues only the rest
    return hdr, None, 'retry_budget', None, None


def run_tick():
    deadline = time.monotonic() + DEADLINE_SECONDS
    canary = canary_keys()
    binding = load_binding()
    common()
    verify_cli(binding)
    verify_script(binding)
    healthz(binding)
    state = check_guard(guard_read(canary), binding)
    queued_items = queued_bytes_total = 0
    for _ in range(MAX_CHUNKS):
        if time.monotonic() >= deadline:
            break
        if state['depth'] >= TARGET_BYTES:
            break
        want = headroom(state['free'], state['depth'])
        if want <= 0:
            raise Halt('capacity', {'available': want})
        rows = candidates(MAX_ITEMS, want, canary)
        if not rows:
            break
        hdr, attempts, code, refused, sent = queue_chunk(rows, canary, deadline, binding, state)
        if attempts is None and not code:
            break  # tick budget exhausted mid-retry; committed rows stay, the rest go next tick
        if attempts is None:
            if refused is not None:
                with open(D + '/skip-source-ids.txt', 'a') as f:
                    f.write(str(refused) + '\n')
                log({'tick': 'queue_failed', 'code': code, 'refused_source': refused})
            else:
                log({'tick': 'queue_failed', 'code': code})
            return 1
        # One typed accepted-chunk record: exact counts, bytes and the budget
        # timestamp the pre-send guard proved. Never a path or a secret.
        log({'tick': 'queued_chunk', 'items': hdr['items'], 'bytes': hdr['bytes'],
             'count_kind': 'manifest',
             'budget_at': sent['budget_at'], 'host_at': sent['host_at'],
             'reported_at': sent['reported_at'], 'local_at': sent['local_at'],
             'budget_age': sent['ages']['budget_age'],
             'host_age': sent['ages']['host_age'],
             'reported_age': sent['ages']['reported_age'],
             'local_age': sent['ages']['local_age'],
             'depth_before': sent['depth'], 'free_before': sent['free']})
        queued_items += hdr['items']
        queued_bytes_total += hdr['bytes']
        # The next chunk starts from a fresh full guard.
        state = check_guard(guard_read(canary), binding)
    try:
        depth_now = queued_bytes()
    except Halt:
        depth_now = -1  # the summary never turns a successful queue into a hold
    log({'tick': 'queued' if queued_items else 'deep_enough_or_empty',
         'items': queued_items, 'bytes': queued_bytes_total, 'depth_now': depth_now})
    return 0


def main():
    if not D:
        return 1
    with open(D + '/autoqueue.lock', 'a') as lock:
        try:
            fcntl.flock(lock, fcntl.LOCK_EX | fcntl.LOCK_NB)
        except BlockingIOError:
            log({'tick': 'hold', 'code': 'busy'})
            return 0
        try:
            return run_tick()
        except Halt as halt:
            log(halt.record())
            return 1 if halt.alert else 0
        except (AssertionError, OSError, RuntimeError, ValueError, KeyError, TypeError,
                subprocess.SubprocessError) as failure:
            # A live read/write failure is one typed hold; the exception text is
            # never printed because it can carry a credential-bearing URL.
            log({'tick': 'hold', 'code': 'runtime_failed',
                 'error_class': type(failure).__name__})
            return 1


if __name__ == '__main__':
    raise SystemExit(main())
