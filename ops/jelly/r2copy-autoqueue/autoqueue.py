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
import urllib.error
import urllib.parse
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
# bytes, not its path, so both digests and the actual non-symlink paths are
# verified before any SQL is handed to it. It reads only the one local approved
# `recording-supervisor.env`, validates the one exact DATABASE_URL and computes
# the PG* environment in process. The send path is still the existing native CLI.
Q_DURABLE = ('/Users/jelly/stoarama-evidence/nas-recovery-20261203/'
             'reviewed-readonly-sql-tools/q-durable.sh')
Q_DURABLE_SHA256 = '007e6b5599b0867f8fdd0c7d7840f5a71e4f4c5bf707d78ffcdd8f37d0883362'
Q_READONLY_ENV = ('/Users/jelly/stoarama-evidence/nas-recovery-20261203/'
                  'reviewed-readonly-sql-tools/q-readonly-env.py')
Q_READONLY_ENV_SHA256 = '3f4d0d840f2767d58a7f174d3134a8a667a1435b83c039a1e068c2aad6aaa032'
# The one local approved config both `with-env` and the q helper select from.
DB_ENV = '/Users/jelly/Build/stoarama/local/recording-supervisor.env'
READER_HOME = '/Users/jelly'
WITH_ENV_SHA256 = 'ccd487e75692dbfbbfe58b06ae71bcaa4b56d307452da0f0a245a28ec0275807'
# Read identity guard and transaction shape. The login is never written as a
# literal: only its SHA-256, and only compared in memory.
READ_PHASES = ('guard', 'candidate', 'depth')
READ_REASONS = ('timeout', 'transport')
SQLSTATE = re.compile(r'(?:ERROR|FATAL|PANIC):\s+([0-9A-Z]{5})\b')
SQLSTATE_VALUE = re.compile(r'[0-9A-Z]{5}')   # typed field, never free text
READ_TIMEOUT_SECONDS = 180                # bound on the q helper subprocess
HEALTHZ_URL = 'https://stoarama-api.onrender.com/healthz'  # public canonical read, no credentials
CANARY_SHA256 = '5dcc7d42452b91b519e337837946228ef69dd73cc083b2fadc5d4e646a3c8f02'
# The actual 80 production keys are never committed. The operator installs the
# sealed reviewed file into the runtime dir; only its constant digest lives here.
CANARY_FILE = 'canary-801-keys-80.txt'
CANARY_COUNT = 80
BINDING_NAME = 'feeder-epoch.json'

# The sealed V3 terminal state for that exact 80-key set (Deniz, 2026-12-08:
# "keep everything is on v3 (durham mac mini)"). Every count is the plain global
# table count, never a scoped subset that could hide an extra retirement: one
# receipt, all 80 keys in custody, retired and observed absent, no waiver and no
# unresolved attempt.
V3_TERMINAL = {'receipts': 1, 'custody': CANARY_COUNT, 'attempts': CANARY_COUNT,
               'absent': CANARY_COUNT, 'waivers': 0, 'unresolved': 0}
# The exact evidence those global rows must hash to, using the formulas 0333's
# seal and the retirement ledger already define: sorted key lines, sorted
# key/size/etag identity lines, and the full retirement provenance line per
# attempt. The custody key digest is the sealed canary file digest itself.
CANARY_IDENTITY_SHA256 = '6ebcc8f8c1509b9dfa5fef16c139e682b7bceefe708178fbefdacd638c7b7147'
CANARY_RETIREMENT_SHA256 = '3f2c76b4c50a341d935463bafa9cb69b501f7a772acf9a256141fc8d2fcb5cb6'
CANARY_RECEIPT_SHA256 = 'ca88c3d433da9906f4849e5ea70c15e2b9aa7b2a574266415a712d50408016e7'
CANARY_TERMINAL = {'custody_keys_sha256': CANARY_SHA256,
                   'custody_identity_sha256': CANARY_IDENTITY_SHA256,
                   'retirement_provenance_sha256': CANARY_RETIREMENT_SHA256,
                   'receipts': [CANARY_RECEIPT_SHA256]}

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
            if type(value) is bool:
                record[key] = value
            elif type(value) is int:
                record[key] = value
            elif isinstance(value, str):
                # Only a 64-hex digest, the typed 5-char SQLSTATE field, the
                # named read phase or the typed read reason may leave. Every
                # other string is free text and is dropped.
                if HEX64.fullmatch(value) or (key == 'sqlstate' and
                                              SQLSTATE_VALUE.fullmatch(value)) or (
                        key == 'phase' and value in READ_PHASES) or (
                        key == 'reason' and value in READ_REASONS):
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


# --- the reviewed read-only helper and the bound CLI ---------------------

READ_BODY = """\\pset format unaligned
\\pset tuples_only on
\\set VERBOSITY verbose
BEGIN TRANSACTION ISOLATION LEVEL REPEATABLE READ READ ONLY;
SET LOCAL lock_timeout='2s';
SET LOCAL statement_timeout='120s';
SET LOCAL ROLE stoarama;
DO $$BEGIN
 IF encode(sha256(convert_to(session_user,'UTF8')),'hex')<>'{login}'
   OR current_user<>'stoarama' OR current_database()<>'stoarama'
 THEN RAISE EXCEPTION USING MESSAGE='read identity', ERRCODE='P0001';
 END IF;
END$$;
"""


def _verified(path, expected, missing, mismatch):
    """Return the verified bytes of one reviewed helper, or a typed refusal.

    The path itself must be a regular non-symlink file: a swappable path is as
    untrustworthy as a wrong digest.
    """
    if os.path.islink(path) or not os.path.isfile(path):
        raise Halt(missing, alert=True)
    try:
        with open(path, 'rb') as source:
            raw = source.read()
    except OSError:
        raise Halt(missing, alert=True) from None
    if _digest_bytes(raw) != expected:
        raise Halt(mismatch, alert=True)
    return raw


def verify_readers(binding):
    """Both reviewed helper bytes are proven before any SQL is handed over."""
    _verified(Q_DURABLE, binding['q_durable_sha256'],
              'read_helper_missing', 'read_helper_digest_mismatch')
    _verified(Q_READONLY_ENV, binding['q_readonly_env_sha256'],
              'read_helper_missing', 'read_helper_digest_mismatch')


def db_config():
    """The one exact DATABASE_URL the local approved config selects.

    One safe parse of one line, exactly as the q helper's own reader does: no
    shell sourcing, no network, no default and no second candidate.
    """
    try:
        with open(DB_ENV) as source:
            values = [m.group(1).strip() for line in source.read().splitlines()
                      if (m := re.fullmatch(r'\s*(?:export\s+)?DATABASE_URL=(.*)', line))]
    except OSError:
        raise Halt('db_config_missing', alert=True) from None
    except UnicodeError:
        raise Halt('db_config_invalid', alert=True) from None
    if len(values) != 1 or not values[0]:
        raise Halt('db_config_invalid', alert=True)
    raw = values[0]
    if len(raw) >= 2 and raw[0] == raw[-1] and raw[0] in ('"', "'"):
        raw = raw[1:-1]
    return parse_db_url(raw)


def parse_db_url(raw):
    """Use the reviewed helper's URL shape and SSL validation."""
    try:
        url = urllib.parse.urlsplit(raw)
        port = url.port
        if (url.scheme not in ('postgres', 'postgresql') or not url.hostname or
                not url.username or url.password is None or not url.path.startswith('/') or
                not url.path[1:] or url.fragment):
            raise ValueError()
        pairs = urllib.parse.parse_qsl(url.query, strict_parsing=True, keep_blank_values=True) if url.query else []
        query = dict(pairs)
        if (len(pairs) != len(query) or set(query) - {'sslmode'} or
                query.get('sslmode', 'require') not in ('require', 'verify-ca', 'verify-full')):
            raise ValueError()
    except (ValueError, UnicodeError):
        raise Halt('db_config_invalid', alert=True) from None
    if port is not None and not 0 < port <= 65535:
        raise Halt('db_config_invalid', alert=True)
    if urllib.parse.unquote(url.path[1:]) != 'stoarama':
        raise Halt('db_identity_mismatch', alert=True)
    if not urllib.parse.unquote(url.username or ''):
        raise Halt('db_config_invalid', alert=True)
    return url


def db_tuple(url):
    """Nonsecret canonical identity: host, port, database and login only."""
    return [url.hostname, url.port or 5432,
            urllib.parse.unquote(url.path[1:]), urllib.parse.unquote(url.username or '')]


def db_identity(url):
    """The exact typed identity: tuple digest plus login digest. Never the raw
    host, login or URL."""
    return {
        'db_identity_sha256': _digest_bytes(
            json.dumps(db_tuple(url), separators=(',', ':')).encode()),
        'session_user_sha256': _digest_bytes(
            urllib.parse.unquote(url.username or '').encode()),
    }


def assert_url_identity(url, binding):
    """The actual consumer's identity must equal the runtime pin, exactly."""
    actual = db_identity(url)
    for name in ('db_identity_sha256', 'session_user_sha256'):
        if actual[name] != binding[name]:
            raise Halt('db_identity_mismatch', alert=True)
    return actual


def assert_identity(binding):
    return assert_url_identity(db_config(), binding)


def assert_send_identity(binding):
    # The native CLI receives the effective with-env DATABASE_URL. A changed
    # local configuration must not let reading and sending target different DBs.
    return assert_url_identity(parse_db_url(os.environ.get('DATABASE_URL', '')), binding)


def read_script(sql, binding):
    """One identity-guarded RR READ ONLY transaction around one statement."""
    login = binding['session_user_sha256']
    if not HEX64.fullmatch(login):
        raise Halt('read_helper_binding_mismatch', alert=True)
    sql = sql.rstrip()
    if not sql.endswith(';'):
        sql += ';'
    return READ_BODY.replace('{login}', login) + sql + '\nROLLBACK;\n'


def _typed_sqlstate(stderr):
    match = SQLSTATE.search(stderr or '')
    return match.group(1) if match else None


def read(sql, phase, binding):
    """Run one statement through the reviewed q helper.

    The helper owns the local config selection; this side re-proves both helper
    bytes, the config identity and the pinned identity on every read, hands the
    SQL on stdin (never argv), and returns exactly `json.loads(stdout)`. A typed
    failure is a hold with phase, reason, SQLSTATE, elapsed ms and rc only.
    """
    if phase not in READ_PHASES:
        raise Halt('read_invalid', alert=True)
    verify_readers(binding)
    assert_identity(binding)
    started = time.monotonic()
    # Do not forward the native CLI's inherited credentials to the reader.
    # The approved helper reads its own one local configuration and creates
    # the PG* environment itself, as before.
    reader_env = {k: v for k, v in os.environ.items()
                  if k in ('PATH', 'TMPDIR', 'LANG', 'LC_ALL', 'LC_CTYPE', 'TZ')}
    reader_env['HOME'] = READER_HOME
    try:
        p = subprocess.run([Q_DURABLE, '/dev/stdin'], input=read_script(sql, binding),
                           capture_output=True, text=True, timeout=READ_TIMEOUT_SECONDS,
                           env=reader_env)
    except subprocess.TimeoutExpired:
        raise Halt('read_failed', {'phase': phase, 'reason': 'timeout',
                                   'elapsed_ms': int((time.monotonic() - started) * 1000)},
                   alert=True) from None
    except (OSError, subprocess.SubprocessError):
        raise Halt('read_failed', {'phase': phase, 'reason': 'transport',
                                   'elapsed_ms': int((time.monotonic() - started) * 1000)},
                   alert=True) from None
    elapsed = int((time.monotonic() - started) * 1000)
    if p.returncode:
        sqlstate = _typed_sqlstate(p.stderr)
        subject = {'phase': phase, 'elapsed_ms': elapsed, 'rc': p.returncode,
                   'sqlstate': sqlstate}
        if sqlstate is None:
            # No typed SQLSTATE means the helper never ran the statement: a
            # connect/exec failure, which is a transport reason, not free text.
            subject['reason'] = 'transport'
        raise Halt('read_failed', subject, alert=True)
    try:
        return json.loads(p.stdout)
    except ValueError:
        raise Halt('read_invalid', {'phase': phase, 'elapsed_ms': elapsed}, alert=True) from None


def read_json(sql, phase, binding, many=False):
    """The helper's single JSON value, or a typed refusal. No text fallback."""
    value = read(sql, phase, binding)
    if many:
        if not isinstance(value, list):
            raise Halt('read_invalid', {'phase': phase}, alert=True)
        return value
    if not isinstance(value, dict):
        raise Halt('read_invalid', {'phase': phase}, alert=True)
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
    # A frozen public pin does not make a same-generation ledger reload
    # impossible. Bind the actual load and the exact effective edges, never a
    # historical window. An empty or unbound authority cannot enable the tick.
    authority = data.get('window_authority')
    _require(isinstance(authority, dict) and set(authority) == {'load_id', 'count', 'sha256'}
             and type(authority['load_id']) is int and authority['load_id'] > 0
             and type(authority['count']) is int and authority['count'] > 0
             and isinstance(authority['sha256'], str) and bool(HEX64.fullmatch(authority['sha256'])),
             'window_authority_binding')
    # The binding must name the reviewed terminal state, independently of
    # what the live guard returns.
    _require(data.get('canary_terminal') == CANARY_TERMINAL, 'canary_terminal_binding')
    binding = {
        'schema': data['schema'],
        'window_authority': dict(authority),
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
    for name in ('storage_version', 'script_sha256', 'with_env_sha256',
                 'raw_plist_sha256', 'served_plist_sha256'):
        if name in data:
            _require(isinstance(data[name], str) and len(data[name]) > 0)
            binding[name] = data[name]
    # A binding that still carries the retired helper pin is stale authority:
    # the obsolete session_user it hardcoded is exactly the P0001 cause, so
    # refuse it instead of letting the old enable-time fact linger.
    _require('prep_common_sha256' not in data, 'helper_binding_stale')
    # The two reviewed reader pins and the current identity pin are mandatory:
    # an absent pin is an unknown fact, never a pass.
    for name in ('q_durable_sha256', 'q_readonly_env_sha256',
                 'db_identity_sha256', 'session_user_sha256'):
        _require(isinstance(data.get(name), str) and bool(HEX64.fullmatch(data[name])),
                 'read_helper_pin_missing')
        binding[name] = data[name]
    if 'storage_version' in binding:
        _require(binding['storage_version'] == binding['client_version'], 'storage_binding')
    _require(binding['q_durable_sha256'] == Q_DURABLE_SHA256, 'read_helper_binding_mismatch')
    _require(binding['q_readonly_env_sha256'] == Q_READONLY_ENV_SHA256,
             'read_helper_binding_mismatch')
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

# One statement inside the feeder's own digest-guarded REPEATABLE READ READ ONLY
# transaction (read_script supplies BEGIN, the identity DO block and ROLLBACK;
# this SQL must never add its own). One snapshot proves every value below
# belongs to the same instant 'at'.
# The view is unique by stream and tied to the pin's latest ledger (0290).
# Hash the actual UTC edges and stream identity in a stable order so even a
# same-load edge change fails closed. Epoch seconds avoid session timezone
# dependence; the historical edges are deliberately not part of the authority.
WINDOW_AUTHORITY_SQL = """SELECT json_build_object(
 'load_id',nas_cleanup_best14_current(),'count',count(*),
 'sha256',encode(sha256(convert_to(coalesce(jsonb_agg(jsonb_build_array(
   stream_id,timezone,keep_everything,extract(epoch FROM start_at_effective),
   extract(epoch FROM end_at_effective)) ORDER BY stream_id)::text,'[]'),'UTF8')),'hex'))
 FROM nas_media_keep20_effective_windows
"""

GUARD_SQL = """SELECT json_build_object(
 'at',clock_timestamp(),
 'pg_start',pg_postmaster_start_time(),
 'migrations',(SELECT json_agg(version ORDER BY version) FROM schema_migrations),
 'pin',(SELECT generation FROM gss_public_generation_pin),
 'window_authority',({window_authority}),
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
 'v3_evidence',(SELECT json_build_object(
   'custody_keys_sha256',encode(sha256(convert_to((SELECT coalesce(string_agg(object_key||chr(10),'' ORDER BY object_key COLLATE "C"),'') FROM ke_v3_custody),'UTF8')),'hex'),
   'custody_identity_sha256',encode(sha256(convert_to((SELECT coalesce(string_agg(object_key||chr(9)||size_bytes::text||chr(9)||etag||chr(10),'' ORDER BY object_key COLLATE "C"),'') FROM ke_v3_custody),'UTF8')),'hex'),
   'retirement_provenance_sha256',encode(sha256(convert_to((SELECT coalesce(string_agg(c.object_key||chr(9)||c.id::text||chr(9)||x.receipt_sha256||chr(9)||t.run_id||chr(9)||t.list_sha256||chr(9)||t.gate_receipt_sha256||chr(9)||coalesce(a.head_status::text,'')||chr(10),'' ORDER BY c.object_key COLLATE "C"),'')
     FROM ke_v3_retire_attempts t JOIN ke_v3_custody c ON c.id=t.custody_id JOIN ke_v3_receipts x ON x.id=c.receipt_id
     LEFT JOIN ke_v3_retire_absent a ON a.attempt_id=t.id),'UTF8')),'hex'),
   'receipts',(SELECT coalesce(jsonb_agg(receipt_sha256 ORDER BY receipt_sha256),'[]'::jsonb) FROM ke_v3_receipts))),
 'canary_left_r2',(SELECT count(*) FROM unnest(ARRAY[{canary}]::text[]) AS k(object_key) WHERE ke_v3_key_left_r2(k.object_key) IS TRUE),
 'canary_reservations',(SELECT count(*) FROM storage_survivor_reservations s WHERE s.store='r2' AND s.bucket='stoarama' AND s.location IN ({canary})),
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
 'canary_queued',(SELECT count(*) FROM nas_r2_copy_items WHERE item->>'bucket'='stoarama' AND item->>'object_key' IN ({canary}) AND state<>'verified'),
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
""".replace('{window_authority}', WINDOW_AUTHORITY_SQL)


def guard_read(canary, binding):
    """The one live-fact read: before the tick and again before every send."""
    sql = GUARD_SQL.replace('{watermark}', str(BLOCKED_WATERMARK))
    sql = sql.replace('{connection}', str(CONNECTION_ID))
    return read_json("SET LOCAL statement_timeout='5s';"
                     + sql.replace('{canary}', canary_sql(canary)), 'guard', binding)


def check_guard(guard, binding):
    """Validate one full guard read and return the typed facts it proves.

    Every pre-send check re-runs this against a fresh single-statement read, so
    the epoch, the whole authority set, the boot/storage identity, the 0..179 s
    ages, the exact-80 veto, the sealed V3 terminal state and its evidence, the
    left-R2 and survivor-reservation facts, the queue and the floor are proven
    together at the instant of that read. There is no cached or per-chunk subset.
    """
    if not isinstance(guard, dict):
        raise Halt('guard_unavailable', alert=True)
    for name in ('pg_start', 'migrations', 'pin', 'freeze', 'fence_rows', 'fence_drained',
                 'window_authority', 'v3', 'v3_evidence', 'canary_left_r2', 'canary_reservations',
                 'open', 'blocked', 'new_blocked', 'queue_active', 'canary_queued',
                 'workers', 'storage'):
        if name not in guard:
            raise Halt('guard_incomplete', alert=True)
    if guard['migrations'] != binding['migrations']:
        raise Halt('migrations_drift', alert=True)
    if str(guard['pg_start']) != binding['pg_start']:
        raise Halt('pg_start_drift', alert=True)
    if guard['pin'] != binding['pin']:
        raise Halt('pin_drift', alert=True)
    authority = guard['window_authority']
    if (not isinstance(authority, dict) or type(authority.get('load_id')) is not int
            or type(authority.get('count')) is not int or authority != binding['window_authority']):
        raise Halt('window_authority_drift', alert=True)
    if _canon(guard['freeze']) != binding['freeze']:
        raise Halt('freeze_drift', alert=True)
    if _canon(guard['fence_rows']) != binding['fence_rows']:
        raise Halt('fence_drift', alert=True)
    if guard['fence_drained'] != binding['fence_drained']:
        raise Halt('fence_drift', alert=True)
    # The sealed V3 terminal state is one exact dictionary over the global
    # tables, never a per-counter zero: the 80 keys must be the only retired
    # set. A substituted count, a JSON boolean or any extra/missing counter
    # fails closed.
    v3 = guard['v3']
    if not isinstance(v3, dict) or set(v3) != set(V3_TERMINAL):
        raise Halt('v3_state_drift', alert=True)
    for name, expected in V3_TERMINAL.items():
        count = v3[name]
        if type(count) is not int or count != expected:
            raise Halt('v3_state_drift', {'v3_' + name: _int(count)}, alert=True)
    # The same global rows must hash to the sealed runtime evidence. Counts
    # alone cannot prove identity or provenance: one substituted receipt, size,
    # etag, run/gate digest or a resolved extra key changes one of these.
    if guard['v3_evidence'] != CANARY_TERMINAL:
        raise Halt('v3_evidence_drift', alert=True)
    left = guard['canary_left_r2']
    if type(left) is not int or left != CANARY_COUNT:
        raise Halt('canary_left_r2', {'canary_left_r2': _int(left)}, alert=True)
    reserved = guard['canary_reservations']
    if type(reserved) is not int or reserved != 0:
        raise Halt('canary_reserved', {'canary_reservations': _int(reserved)}, alert=True)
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

def queued_bytes(binding):
    # A summary read, never a gate: the helper returns the one scalar it sees.
    value = read("""SELECT coalesce(sum((item->>'size_bytes')::bigint),0) FROM nas_r2_copy_items
        WHERE connection_id=13 AND state IN ('pending','leased','refresh_pending','refresh_leased')""",
        'depth', binding)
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
    # One row per clip overlapping its stream's current ledger window (0290).
    # KE included only in the existing native copy lane, not general delivery
    # or stitch admission. The sealed canary keys never enter this lane.
    return f"""SELECT coalesce(jsonb_agg(jsonb_build_object(
      'kind',x.kind,'source_id',x.source_id,'recording_id',x.recording_id,'stream_id',x.stream_id,
      'bucket',x.bucket,'object_key',x.object_key,'relative_path',x.relative_path,
      'size_bytes',x.size_bytes,'sha256',x.sha256,'start_at',x.start_at,'end_at',x.end_at)
      ORDER BY x.first_end, x.source_id),'[]') FROM (
     SELECT 'raw' kind, c.id source_id, c.recording_id, r.stream_id, c.bucket, c.object_key, c.display_path relative_path,
            c.size_bytes, lower(c.sha256) sha256,
            to_char(c.clip_start_at AT TIME ZONE 'UTC','YYYY-MM-DD"T"HH24:MI:SS.US"Z"') start_at,
            to_char(c.clip_end_at AT TIME ZONE 'UTC','YYYY-MM-DD"T"HH24:MI:SS.US"Z"') end_at,
            w.end_at_effective first_end
     FROM recordings r JOIN recording_clips c ON c.recording_id=r.id AND c.bucket='stoarama' AND c.purged_at IS NULL
     JOIN nas_media_keep20_effective_windows w ON w.stream_id=r.stream_id
       AND w.start_at_effective<w.end_at_effective AND c.clip_end_at>c.clip_start_at
       AND c.clip_start_at<w.end_at_effective AND c.clip_end_at>w.start_at_effective
     WHERE r.account_id=47 AND c.size_bytes>0 AND c.size_bytes<=2147483648 AND coalesce(c.sha256,'')<>''
       AND c.id NOT IN ({skip})
       AND c.object_key NOT IN ({canary})
       -- A key V3 custody says has left R2 never re-enters raw copy; an
       -- unknown answer is treated as left, never as a bypass.
       AND coalesce(ke_v3_key_left_r2(c.object_key),true)=false
       AND NOT EXISTS(SELECT 1 FROM nas_inventory_files f WHERE f.connection_id=13 AND f.clip_id=c.id AND f.state='present')
       -- No raw for keep-20 hours stitching covers (collation hours local 08:00-19:59): their stitched
       -- output exists or is planned (Mooney 2026-12-02; Deniz Nov 26 "we dont need both").
       AND NOT (extract(hour FROM c.clip_start_at AT TIME ZONE w.timezone) BETWEEN 8 AND 19
                  AND extract(hour FROM (c.clip_end_at - interval '1 millisecond') AT TIME ZONE w.timezone) BETWEEN 8 AND 19
                  AND NOT EXISTS(SELECT 1 FROM (VALUES {keep}) k(sid,day,h) WHERE k.sid=r.stream_id
                    AND ((c.clip_start_at AT TIME ZONE w.timezone)::date=k.day AND extract(hour FROM c.clip_start_at AT TIME ZONE w.timezone)=k.h
                       OR ((c.clip_end_at - interval '1 millisecond') AT TIME ZONE w.timezone)::date=k.day
                          AND extract(hour FROM (c.clip_end_at - interval '1 millisecond') AT TIME ZONE w.timezone)=k.h)))
       AND NOT EXISTS(SELECT 1 FROM nas_r2_copy_items q WHERE q.connection_id=13 AND q.kind='raw' AND q.source_id=c.id)
     ORDER BY first_end, c.id LIMIT {limit}) x"""


def candidates(limit, want_bytes, canary, binding):
    rows = read_json(candidates_sql(limit, canary_sql(canary)), 'candidate', binding, many=True)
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
    fresh = check_guard(guard_read(canary, binding), binding)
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
        fresh = check_guard(guard_read(canary, binding), binding)
        left = headroom(fresh['free'], fresh['depth'])
        if left <= 0:
            raise Halt('capacity', {'available': left})
        if chunk > left:
            raise Halt('capacity_shrink', {'available': left, 'chunk': chunk})
        assert_send_identity(binding)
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
    verify_readers(binding)
    verify_cli(binding)
    verify_script(binding)
    healthz(binding)
    state = check_guard(guard_read(canary, binding), binding)
    queued_items = queued_bytes_total = 0
    for _ in range(MAX_CHUNKS):
        if time.monotonic() >= deadline:
            break
        if state['depth'] >= TARGET_BYTES:
            break
        want = headroom(state['free'], state['depth'])
        if want <= 0:
            raise Halt('capacity', {'available': want})
        rows = candidates(MAX_ITEMS, want, canary, binding)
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
        state = check_guard(guard_read(canary, binding), binding)
    try:
        depth_now = queued_bytes(binding)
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
