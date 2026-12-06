# Stage / swap / roll back a GSS public generation built by build_generation.py.
#   gss_gen.py stage  DIR          create-only asset uploads (sha+ETag checked), hold rows (checked against
#                                  the live hold of each replaced asset), create-only generations/<id>.json
#                                  (refuses a candidate whose reviewed Best-14 ledger is missing or wrong)
#   gss_gen.py swap ATTEMPT PARENT CANDIDATE --ledger FILE --ledger-sha256 SHA
#                                  conditional forward move of both pointers; the pin write records the
#                                  candidate's reviewed ledger with it (0290 refuses any other movement)
#   gss_gen.py rollback ATTEMPT CANDIDATE PARENT   cancel attempt, then repair either/both pointers
#   gss_gen.py verify ID                   verify both pointers against the staged registry
#   gss_gen.py freeze --sunny-feeder SVC --jelly-feeder SVC [--last-stage DIR]
#                                  KE V3 phase 2b (0337): prove the publication is idle and set the one
#                                  publication_freeze row with current.json's ETag and the pinned generation.
#                                  There is no unfreeze: a reviewed reactivation migration replaces the guard.
#   stage, swap and rollback read the freeze row right after generation.lock and refuse unless it reads
#   frozen=false (a missing or unreadable row is frozen).
# Credentials only via env files; nothing secret is printed.
import time, csv, gzip, hashlib, io, json, datetime, os, subprocess, sys, urllib.parse
import fcntl
import re
import tempfile
from pathlib import Path

H = os.path.expanduser('~/stoarama-gss-freeze')
P = 'datasets/global-street-scores-delivery/47/public'
AWS = '/Users/jelly/.local/bin/aws'
# #705's only supported route that records a generation's Best-14 ledger and
# moves gss_public_generation_pin together. The pin write IS this command.
CTL = os.path.join(H, 'stoaramactl')
LEDGER = 'best14-days.tsv'


def r2env():
    e = dict(os.environ)
    for l in open(os.path.expanduser('~/Build/stoarama/local/render.env')):
        k, _, v = l.strip().replace('export ', '', 1).partition('=')
        if k.startswith('R2_'):
            e[k] = v.strip().strip('"\'')
    e.update(AWS_ACCESS_KEY_ID=e['R2_ACCESS_KEY_ID'], AWS_SECRET_ACCESS_KEY=e['R2_SECRET_ACCESS_KEY'], AWS_DEFAULT_REGION='auto')
    return e


# Load credentials only on actual CLI invocation, never on import.
E = B = EP = None


def s3(*args, check=True, single_attempt=False):
    # A successful retry could hide an earlier still-in-flight conditional
    # write. A pointer write must have only one wire attempt.
    environment = dict(E, AWS_MAX_ATTEMPTS='1') if single_attempt else E
    p = subprocess.run([AWS, 's3api', '--endpoint-url', EP, '--output', 'json', *args], env=environment, capture_output=True, text=True)
    if check and p.returncode:
        raise SystemExit('s3api failed: ' + p.stderr[-300:])
    return p


def database_url():
    path = Path.home() / 'Build/stoarama/local/recording-supervisor.env'
    for line in path.read_text().splitlines():
        key, _, value = line.strip().removeprefix('export ').partition('=')
        if key == 'DATABASE_URL':
            url = value.strip().strip('"\'')
            if url:
                return url
    raise RuntimeError('publisher database is not configured')


def ctl(*args):
    return subprocess.run([CTL, 'nas-best14-days', *args],
                          env=dict(os.environ, DATABASE_URL=database_url()),
                          capture_output=True, text=True)


def head(key):
    p = s3('head-object', '--bucket', B, '--key', key, check=False)
    return json.loads(p.stdout) if p.returncode == 0 else None


def pg(sql, write=False):
    e = dict(os.environ)
    u = urllib.parse.urlsplit(database_url())
    e.update(PGHOST=u.hostname, PGPORT=str(u.port or 5432), PGUSER=urllib.parse.unquote(u.username),
             PGPASSWORD=urllib.parse.unquote(u.password), PGDATABASE=u.path.lstrip('/'),
             PGOPTIONS='-c statement_timeout=3600000' + ('' if write else ' -c default_transaction_read_only=on'))
    e.update({'PG' + a.upper(): b for a, b in urllib.parse.parse_qsl(u.query) if a == 'sslmode'})
    p = subprocess.run(['/opt/homebrew/opt/libpq/bin/psql', '-XqAt', '-F', '\t', '-v', 'ON_ERROR_STOP=1'],
                       input=sql, env=e, capture_output=True, text=True)
    if p.returncode:
        raise SystemExit('psql failed: ' + p.stderr[-400:])
    return p.stdout


CURRENT = P + '/current.json'


def generation_id(gen):
    if not isinstance(gen, str) or not re.fullmatch('[0-9a-f]{32}', gen):
        raise ValueError('invalid generation ID')
    return gen


def registry(body):
    return json.loads(gzip.decompress(body))


def get(key):
    # A single GET supplies both the bytes and their ETag; HEAD followed by an
    # unconditional GET could pair a new body with an old ETag.
    with tempfile.TemporaryDirectory() as directory:
        path = directory + '/registry.json.gz'
        result = s3('get-object', '--bucket', B, '--key', key, path)
        return Path(path).read_bytes(), json.loads(result.stdout)['ETag']


def staged(gen):
    body, _ = get(P + '/generations/%s.json' % generation_id(gen))
    if registry(body)['generation'] != gen:
        raise RuntimeError('staged registry has wrong generation: ' + gen)
    return body


def ledger_windows(path, expected, reg, windows):
    """Bind a reviewed Best-14 ledger's exact bytes to this generation.

    The digest names the reviewed bytes, and every recording's 14-day window must
    be the window the generation itself serves. A TSV from another build over the
    same recordings is refused: the freeze copy and the reviewed copy disagree on
    three recordings today, so "same recordings" is not proof. The cutover CLI
    still validates the rows server-side (catalogued recording of its stream,
    14 consecutive days, one recording per stream).
    """
    if not re.fullmatch('[0-9a-f]{64}', expected or ''):
        raise RuntimeError('the reviewed ledger digest must be 64 lowercase hex characters')
    try:
        raw = Path(path).read_bytes()
    except OSError:
        raise RuntimeError('the reviewed ledger is unreadable: ' + str(path))
    if hashlib.sha256(raw).hexdigest() != expected:
        raise RuntimeError('the reviewed ledger bytes differ from the reviewed digest')
    rows = list(csv.DictReader(io.StringIO(raw.decode('utf-8')), delimiter='\t'))
    if not rows or not {'recording_id', 'stream_id', 'local_date'} <= set(rows[0]):
        raise RuntimeError('the reviewed ledger is not the Best-14 days TSV')
    days = {}
    for row in rows:
        try:
            rec, stream = int(row['recording_id']), int(row['stream_id'])
            day = datetime.date.fromisoformat(row['local_date'])
        except (TypeError, ValueError):
            raise RuntimeError('the reviewed ledger has an invalid row')
        if rec <= 0 or stream <= 0:
            raise RuntimeError('the reviewed ledger has an invalid row')
        by_stream = days.setdefault(rec, {})
        if day in by_stream.setdefault(stream, set()):
            raise RuntimeError('the reviewed ledger repeats recording %d day %s' % (rec, day))
        by_stream[stream].add(day)
    if set(days) != set(reg['recording_ids']):
        raise RuntimeError('the reviewed ledger and the staged registry name different recordings')
    got = {}
    for rec, by_stream in days.items():
        if len(by_stream) != 1:
            raise RuntimeError('recording %d is served on %d streams' % (rec, len(by_stream)))
        dates = sorted(next(iter(by_stream.values())))
        if len(dates) != 14 or (dates[-1] - dates[0]).days != 13:
            raise RuntimeError('recording %d needs 14 consecutive days' % rec)
        got[rec] = (dates[0].isoformat(), dates[-1].isoformat())
    if got != windows:
        raise RuntimeError('the reviewed ledger is not the Best-14 window this generation serves')
    return got


def metadata_windows(raw):
    """Each recording's best14_start/best14_end from a metadata asset body: the
    same claim the served page makes about the days it shows."""
    body = json.loads(gzip.decompress(raw) if raw[:2] == b'\x1f\x8b' else raw)
    return {s['id']: (s['best14_start'], s['best14_end']) for s in body['streams']}


def metadata_key(reg):
    key = (reg['assets'].get('/public/metadata.json') or {}).get('key')
    if not key:
        raise RuntimeError('the staged registry has no metadata asset')
    return key


def staged_windows(directory, reg):
    """The staged build's own claim about its Best-14 days, from its own objects."""
    return metadata_windows(Path(directory, 'objects', metadata_key(reg)).read_bytes())


def served_windows(reg):
    """The same claim, read back from the staged registry's metadata asset."""
    return metadata_windows(get(metadata_key(reg))[0])


def pin_writer():
    """Prove the installed pin writer really has #705's cutover.

    An executable-bit or path check would pass on Jelly's older binary, so ask it
    for its commands. This runs before a swap's first R2 write, so a stale
    binary refuses the publication instead of splitting the pointers.
    """
    p = ctl('status', '--json')
    if p.returncode:
        raise RuntimeError('installed stoaramactl could not read Best-14 ledger status')
    try:
        json.loads(p.stdout)
    except ValueError:
        raise RuntimeError('the installed stoaramactl status is unreadable')


PIN_STATE_SQL = ("SELECT p.generation, l.days_sha256, l.id FROM gss_public_generation_pin p, "
                 "LATERAL (SELECT x.id, x.days_sha256 FROM nas_cleanup_best14_loads x "
                 "WHERE x.generation = p.generation ORDER BY x.id DESC LIMIT 1) l")


def pin_state():
    """The pin and the ledger it serves, as one read.

    A pin on its own proves nothing about the keep window, and after #705 a pin
    without a load is not a publishable state at all. This is the same join
    nas_cleanup_best14_current() makes: the latest load for the served
    generation.
    """
    out = pg(PIN_STATE_SQL).strip()
    fields = out.split('\t')
    if len(fields) != 3:
        raise RuntimeError('the served generation has no authoritative Best-14 ledger')
    gen, sha, load = fields
    if generation_id(gen) != gen or not re.fullmatch('[0-9a-f]{64}', sha) or not load.isdigit():
        raise RuntimeError('served ledger readback is unreadable')
    return gen, sha, int(load)


def snapshot(allowed):
    """Both pointers must name one generation in `allowed`, and the pin must
    serve a ledger; an unbacked pin is never reported as healthy."""
    body, etag = get(CURRENT)
    current = generation_id(registry(body)['generation'])
    pin, digest, _ = pin_state()
    if current not in allowed or pin not in allowed or body != allowed[current]:
        raise RuntimeError(f'unexpected pointer state: current={current}, pin={pin}')
    return current, etag, pin, digest


def verify(gen):
    require_no_pending_write()
    snapshot({gen: staged(gen)})
    print('verified both pointers', gen)


def put_current(old, etag, new_body, owner):
    arch = P + '/archive/current-%s.json' % old
    if not head(arch):
        s3('copy-object', '--bucket', B, '--key', arch, '--copy-source', B + '/' + CURRENT,
           '--copy-source-if-match', etag, '--if-none-match', '*')
    with tempfile.TemporaryDirectory() as directory:
        path = directory + '/registry.json.gz'
        Path(path).write_bytes(new_body)
        guarded_pointer_write(owner, 'current', lambda: s3(
            'put-object', '--bucket', B, '--key', CURRENT, '--body', path,
            '--content-type', 'application/gzip', '--if-match', etag, single_attempt=True))


def move_pin(old, new, owner, ledger=None, digest=None):
    # Both IDs have been validated. With a reviewed ledger the pin moves through
    # #705's cutover, which records that ledger in the same transaction; without
    # one it is the plain compare-and-set, which 0290's guard admits only because
    # the target generation already has a completed load.
    if ledger is None:
        got = guarded_pointer_write(owner, 'pin', lambda: pg(
            "UPDATE gss_public_generation_pin SET generation='%s', pinned_at=clock_timestamp() "
            "WHERE singleton AND generation='%s' RETURNING generation" % (new, old), write=True)).strip()
        if got != new:
            raise RuntimeError('pin compare-and-set failed')
        return
    guarded_pointer_write(owner, 'pin', lambda: cutover(old, new, ledger, digest))


def cutover(old, new, ledger, digest):
    """The pin write, and with it the ledger the pin serves.

    #705's one supported activation records a generation's Best-14 ledger and
    moves gss_public_generation_pin in a single transaction (0290's guard
    refuses any movement without the load, forward or back). The receipt is read
    HERE, inside the caller's pending marker: a nonzero exit, a lost response or
    a receipt naming another movement leaves the marker set, so every later step
    is unresolved rather than guessing.
    """
    p = ctl('cutover', '--days', ledger, '--expected-sha256', digest,
            '--from', old, '--to', new, '--json')
    if p.returncode:
        raise RuntimeError('pin cutover failed: ' + (p.stderr or p.stdout)[-300:])
    try:
        receipt = json.loads(p.stdout)
        movement = (receipt['from'], receipt['generation'], receipt['days_sha256'])
        load, served = receipt['load_id'], receipt['authoritative_load']
    except (ValueError, KeyError, TypeError):
        raise RuntimeError('pin cutover receipt is unreadable')
    if movement != (old, new, digest):
        raise RuntimeError('pin cutover receipt names another movement')
    if not isinstance(load, int) or load <= 0 or served != load:
        raise RuntimeError('pin cutover left the reviewed ledger inactive')


def move(source, target, bodies, initial, owner, ledger=None, digest=None):
    """Move both pointers to `target`.

    The order is the existing one (object first, then pin) because the page
    serves generations/<pin>.json: an object that moves ahead of the pin changes
    nothing live, and the pin write is the publication. A forward move passes the
    candidate's reviewed ledger, so the pin lands on a backed generation; a
    rollback passes none, because 0290 already guarantees the parent it returns
    to is backed, and the database - not this script - holds that invariant.
    """
    current, etag, pin, _ = initial
    if current != target:
        put_current(source, etag, bodies[target], owner)
    # Check the object readback before touching the pin, and refuse unrelated
    # state even on a retry after an ambiguous command outcome.
    current, _, pin, _ = snapshot(bodies)
    if current != target:
        raise RuntimeError('current.json readback differs')
    if pin != target:
        move_pin(source, target, owner, ledger, digest)
    snapshot({target: bodies[target]})
    print('verified both pointers', target)


FAILURES = (Exception, SystemExit, KeyboardInterrupt)


def sync_directory(path):
    fd = os.open(path, os.O_RDONLY)
    try:
        os.fsync(fd)
    finally:
        os.close(fd)


def write_durable_json(path, value):
    tmp = None
    try:
        with tempfile.NamedTemporaryFile(mode='w', dir=path.parent, delete=False) as f:
            tmp = f.name
            json.dump(value, f, sort_keys=True)
            f.write('\n')
            f.flush()
            os.fsync(f.fileno())
        os.replace(tmp, path)
        tmp = None
        sync_directory(path.parent)
    finally:
        if tmp is not None:
            os.unlink(tmp)


def attempt_identity(attempt, parent, candidate):
    return {'attempt': generation_id(attempt), 'parent': generation_id(parent),
            'candidate': generation_id(candidate)}


def record_attempt(attempt, parent, candidate, *, cancel):
    """Called under generation.lock. Reserve an ID once, or durably cancel it.

    A rollback may arrive before the original swap acquires the lock. Its
    cancellation must survive that delayed process (and a process restart).
    Pending and cancelled IDs are never reusable, even for the same pair.
    """
    directory = Path(H) / 'generation-attempts'
    directory.mkdir(mode=0o700, exist_ok=True)
    sync_directory(H)
    path = directory / (generation_id(attempt) + '.json')
    identity = {'parent': generation_id(parent), 'candidate': generation_id(candidate)}
    try:
        raw = path.read_text()
    except FileNotFoundError:
        raw = None
    if raw is not None:
        prior = json.loads(raw)
        if (not isinstance(prior, dict) or type(prior.get('cancelled')) is not bool
                or prior not in (dict(identity, cancelled=False), dict(identity, cancelled=True))):
            raise RuntimeError('publication attempt belongs to a different pair or is invalid')
        if not cancel:
            if prior['cancelled']:
                return False
            raise RuntimeError('publication attempt already started')
    write_durable_json(path, dict(identity, cancelled=cancel))
    return True


def transition_state():
    path = Path(H) / 'generation-transition.json'
    try:
        raw = path.read_text()
    except FileNotFoundError:
        return None
    value = json.loads(raw)
    if (not isinstance(value, dict) or set(value) != {'attempt', 'parent', 'candidate', 'pending'}
            or value['pending'] not in (None, 'current', 'pin')):
        raise RuntimeError('invalid publication transition state')
    for key in ('attempt', 'parent', 'candidate'):
        generation_id(value[key])
    return value


class UnresolvedWrite(RuntimeError):
    pass


def require_no_pending_write():
    try:
        state = transition_state()
    except (OSError, ValueError, RuntimeError) as error:
        raise UnresolvedWrite('UNRESOLVED DIVERGENCE: transition state unavailable') from error
    if state is not None and state['pending'] is not None:
        raise UnresolvedWrite('UNRESOLVED DIVERGENCE: outstanding %s write for attempt %s' %
                              (state['pending'], state['attempt']))


def claim_transition(attempt, parent, candidate):
    # Only called after the exact-parent precondition, under generation.lock.
    # The last forward attempt owns recovery until another validated attempt
    # takes ownership. A stale rollback cannot undo a successor's publication.
    require_no_pending_write()
    owner = attempt_identity(attempt, parent, candidate)
    write_durable_json(Path(H) / 'generation-transition.json', dict(owner, pending=None))
    return owner


def owns_transition(attempt, parent, candidate):
    return transition_state() == dict(attempt_identity(attempt, parent, candidate), pending=None)


def guarded_pointer_write(owner, kind, write):
    """Persist possible in-flight mutation before it crosses either store boundary.

    A lost response may precede an actual write. Even a matching readback
    cannot prove that request has drained; fail closed across restarts and
    do not restore the old ETag or issue a successor write in that state.
    Only a definite command response may clear this marker.
    """
    path = Path(H) / 'generation-transition.json'
    if transition_state() != dict(owner, pending=None):
        raise RuntimeError('publication does not own an idle transition')
    write_durable_json(path, dict(owner, pending=kind))
    result = write()
    write_durable_json(path, dict(owner, pending=None))
    return result


def rollback(attempt, candidate, parent, *, initialize=None, ledger=None, digest=None):
    try:
        record_attempt(attempt, parent, candidate, cancel=True)
    except FAILURES as error:
        print('UNRESOLVED DIVERGENCE: attempt cancellation not durable:', error, file=sys.stderr)
        return 8
    try:
        require_no_pending_write()
        if initialize is not None:
            initialize()
    except FAILURES as error:
        print('UNRESOLVED DIVERGENCE: rollback cannot initialize or prove an idle transition:', error, file=sys.stderr)
        return 8
    try:
        bodies = {candidate: staged(candidate), parent: staged(parent)}
        if registry(bodies[candidate]).get('parent_generation') != parent:
            raise RuntimeError('candidate was not built from expected parent')
        initial = snapshot(bodies)
        # The pin is never left unbacked: 0290 refuses a movement onto a
        # generation without a completed load, so the pin now serves the
        # candidate only because the forward swap wrote that load, and a pin
        # already on the parent is backed the same way. A reviewed parent ledger
        # is what makes the reverse leg possible when the parent has no load of
        # its own yet (the first activation); the database refuses the rest.
        if ledger is not None:
            ledger_windows(ledger, digest, registry(bodies[parent]), served_windows(registry(bodies[parent])))
        if not owns_transition(attempt, parent, candidate):
            # Cancellation still fences a delayed original swap. Without
            # ownership, however, only readback of an already-restored parent
            # is allowed; never move a successor's pointers.
            if (initial[0], initial[2]) != (parent, parent):
                raise RuntimeError('a successor does not serve the parent')
            print('verified both parent pointers without transition ownership', parent)
            return 0
        move(candidate, parent, bodies, initial, attempt_identity(attempt, parent, candidate), ledger, digest)
    except FAILURES as error:
        # An error response does not prove the last write failed. Only a fresh
        # readback of both exact parent pointers can establish a safe outcome.
        print('rollback command failed:', error, file=sys.stderr)
        try:
            verify(parent)
        except FAILURES as read_error:
            print('UNRESOLVED DIVERGENCE: rollback not verified:', read_error, file=sys.stderr)
            return 8
    return 0


def swap(attempt, parent, candidate, *, ledger=None, digest=None):
    try:
        # An outstanding request takes precedence over a cancelled or reused
        # attempt: neither a new request nor a replay is a clean refusal.
        require_no_pending_write()
        if not record_attempt(attempt, parent, candidate, cancel=False):
            print('REFUSED: publication attempt already cancelled', file=sys.stderr)
            return 3
    except FAILURES as error:
        print('UNRESOLVED DIVERGENCE: attempt reservation failed:', error, file=sys.stderr)
        return 8
    try:
        bodies = {parent: staged(parent), candidate: staged(candidate)}
        if registry(bodies[candidate]).get('parent_generation') != parent:
            raise RuntimeError('candidate was not built from expected parent')
        # The candidate's reviewed ledger and the pin writer that will record it
        # are proven before any store is written, so a build missing its inputs
        # or a Jelly that cannot cut over never stages a pointer write.
        ledger_windows(ledger, digest, registry(bodies[candidate]), served_windows(registry(bodies[candidate])))
        pin_writer()
        initial = snapshot({parent: bodies[parent]})
    except FAILURES as error:
        print('REFUSED: swap precondition failed:', error, file=sys.stderr)
        return 3
    try:
        owner = claim_transition(attempt, parent, candidate)
        move(parent, candidate, bodies, initial, owner, ledger, digest)
    except FAILURES as error:
        print('swap failed:', error, file=sys.stderr)
        return 8 if rollback(attempt, candidate, parent) else 4
    return 0


def stage(directory, digest):
    d = os.path.join(H, directory)
    reg = json.loads(gzip.decompress(open(d + '/registry.json.gz', 'rb').read()))
    gen = generation_id(reg['generation'])
    # The reviewed ledger the eventual swap will record travels with the build.
    # Prove it against this build's own metadata before the first asset upload or
    # hold insert, so a build missing it, or carrying the freeze copy, writes
    # nothing at all.
    ledger_windows(os.path.join(d, LEDGER), digest, reg, staged_windows(d, reg))
    write_durable_json(last_stage_path(), {'directory': directory, 'generation': gen, 'outcome': 'running'})
    ups = list(csv.DictReader(open(d + '/uploads.tsv'), delimiter='\t'))
    for u in ups:
        path = os.path.join(d, u['local_path'])
        data = open(path, 'rb').read()
        assert hashlib.sha256(data).hexdigest() == u['sha256'] and len(data) == int(u['size_bytes']), u['key']
        h = head(u['key'])
        if h:
            assert h['ContentLength'] == len(data) and h['ETag'].strip('"') == u['etag'], 'existing object differs: ' + u['key']
            continue
        out = json.loads(s3('put-object', '--bucket', B, '--key', u['key'], '--body', path, '--content-type', u['content_type'],
                            '--if-none-match', '*').stdout)
        assert out['ETag'].strip('"') == u['etag'], ('etag mismatch', u['key'])
    holds = list(csv.DictReader(open(d + '/holds.tsv'), delimiter='\t'))
    keys = {h['object_key'] for h in holds}
    have = {l.split('\t')[0] for l in pg("SELECT object_key FROM delivery_keep_holds WHERE object_key IN (%s)"
                                           % ','.join("'%s'" % k for k in keys)).splitlines()}
    q = lambda s: "'" + s.replace("'", "''") + "'"
    vals = ['(%s,%s,%s,%s,%s,%s,%s,%s)' % (q(h['bucket']), q(h['object_key']), q(h['etag']), int(h['size_bytes']),
            ('NULL' if h['recording_id'] in ('', '\\N') else h['recording_id']), q(h['kind']), q(h['sha256']), q(h['relative_path'])) for h in holds if h['object_key'] not in have]
    # The per-row admission guard is slow (~2 s/row); commit in small chunks so progress survives the timeout.
    for i in range(0, len(vals), 50):
        for attempt in range(60):  # the R2 lane holds r2_inverse_ke_epoch during a cycle; the fence uses NOWAIT
            try:
                pg('BEGIN; INSERT INTO delivery_keep_holds(bucket,object_key,etag,size_bytes,recording_id,kind,sha256,relative_path) VALUES '
                   + ','.join(vals[i:i + 50]) + '; COMMIT;', write=True)
                break
            except SystemExit as e:
                if 'could not obtain lock' not in str(e) or attempt == 59:
                    raise
                time.sleep(30)
        print('holds committed', min(i + 50, len(vals)), 'of', len(vals), flush=True)
    held = {}
    for line in pg("SELECT object_key,etag,size_bytes FROM delivery_keep_holds WHERE bucket='stoarama'").splitlines():
        k, e, s = line.split('\t'); held[k] = (e.strip('"'), int(s))
    objs = list(reg['files'].values()) + list(reg['assets'].values())
    bad = [o['key'] for o in objs if held.get(o['key']) != (o['etag'].strip('"'), o['size_bytes'])]
    assert not bad, ('unheld objects', len(bad), bad[:3])
    gk = P + '/generations/%s.json' % gen
    if not head(gk):
        s3('put-object', '--bucket', B, '--key', gk, '--body', d + '/registry.json.gz', '--content-type', 'application/gzip', '--if-none-match', '*')
    assert staged(gen) == Path(d + '/registry.json.gz').read_bytes(), 'staged registry differs'
    write_durable_json(last_stage_path(), {'directory': directory, 'generation': gen, 'outcome': 'ok'})
    print(json.dumps({'generation': gen, 'uploaded_or_present': len(ups), 'holds_added': len(vals), 'objects_held': len(objs)}))


FREEZE_SQL = 'SELECT count(*), bool_and(frozen IS FALSE) FROM publication_freeze'
FROZEN = 9  # exit status: the publication is frozen (or its freeze row is missing or unreadable)


class Frozen(RuntimeError):
    pass


def require_unfrozen():
    """0337's publication freeze: only the one freeze row reading frozen=false
    admits a publish. A missing, duplicated or unreadable row is frozen."""
    try:
        out = pg(FREEZE_SQL).strip()
    except (SystemExit, OSError, RuntimeError) as error:
        raise Frozen('publication freeze row unreadable: refusing (a missing row is frozen)') from error
    if out != '1\tt':
        raise Frozen('publication is frozen for KE V3 retirement (or its freeze row is missing): refusing')


def last_stage_path():
    return Path(H) / 'last-stage.json'


def stage_listed(directory):
    """Every asset and registry put a stage of DIR makes is listed with its expected size and ETag."""
    d = os.path.join(H, directory)
    reg = json.loads(gzip.decompress(open(d + '/registry.json.gz', 'rb').read()))
    gen = generation_id(reg['generation'])
    for u in csv.DictReader(open(d + '/uploads.tsv'), delimiter='\t'):
        h = head(u['key'])
        if not h or h['ContentLength'] != int(u['size_bytes']) or h['ETag'].strip('"') != u['etag']:
            raise RuntimeError('last stage put is not listed as expected: ' + u['key'])
    if staged(gen) != Path(d + '/registry.json.gz').read_bytes():
        raise RuntimeError('last stage registry is not listed as expected: ' + gen)
    return {'directory': directory, 'generation': gen, 'proof': 'listed'}


def last_stage(directory):
    """The last stage run has a definite outcome: it recorded success, or (--last-stage DIR) every put it made is
    listed with the expected size and ETag. Anything else is unknown and refuses."""
    try:
        record = json.loads(last_stage_path().read_text())
    except FileNotFoundError:
        record = None
    if record is not None and (not isinstance(record, dict) or set(record) != {'directory', 'generation', 'outcome'}
                               or record['outcome'] not in ('running', 'ok')):
        raise RuntimeError('last stage record is unreadable')
    if record is not None and record['outcome'] == 'ok' and directory is None:
        return dict(record, proof='recorded')
    if directory is None:
        raise RuntimeError('the last stage outcome is unknown: pass --last-stage DIR to prove its puts are listed')
    if record is not None and record['directory'] != directory:
        raise RuntimeError('--last-stage is not the directory the last stage recorded')
    return stage_listed(directory)


FEEDER = re.compile(r'(gui/[0-9]+|user/[0-9]+|system)/[A-Za-z0-9._-]+')


def feeder_off(prefix, service):
    """A feeder (launchd service target DOMAIN/LABEL) is booted out and disabled across reboots."""
    if not FEEDER.fullmatch(service):
        raise ValueError('feeder must be a launchd service target DOMAIN/LABEL')
    domain, label = service.rsplit('/', 1)
    loaded = subprocess.run([*prefix, 'launchctl', 'print', service], capture_output=True, text=True)
    disabled = subprocess.run([*prefix, 'launchctl', 'print-disabled', domain], capture_output=True, text=True)
    off = re.search(r'"%s" => (disabled|true)' % re.escape(label), disabled.stdout)
    if loaded.returncode == 0 or disabled.returncode or not off:
        raise RuntimeError('feeder %s is not booted out and disabled' % service)
    return {'service': service, 'loaded': False, 'disabled': off.group(0)}


def no_orphans():
    """No other publisher and no aws or s3api process runs (PIDs only)."""
    own = {os.getpid(), os.getppid()}
    found = {}
    for name, args in (('gss_gen', ['-f', r'gss_gen\.py']), ('aws', ['-x', 'aws']), ('s3api', ['-f', 's3api'])):
        p = subprocess.run(['pgrep', *args], capture_output=True, text=True)
        if p.returncode not in (0, 1):
            raise RuntimeError('process listing failed')
        pids = sorted(int(x) for x in p.stdout.split() if int(x) not in own)
        if pids:
            found[name] = pids
    if found:
        raise RuntimeError('publisher or aws processes are running: %s' % json.dumps(found))
    return {'gss_gen': [], 'aws': [], 's3api': []}


def freeze(sunny_host, sunny_feeder, jelly_feeder, last_stage_dir):
    """Under generation.lock: prove the publication idle, then set the freeze in one guarded statement."""
    require_no_pending_write()
    pin, _, _ = pin_state()
    body, etag = get(CURRENT)
    etag = etag.strip('"')
    if not re.fullmatch('[a-f0-9]{32}', etag):
        raise RuntimeError('current.json ETag is not a single-part MD5')
    if registry(body)['generation'] != pin or body != staged(pin):
        raise RuntimeError('current.json is not the staged registry of the pinned generation ' + pin)
    proof = {
        'generation': pin, 'current_etag': etag,
        'last_stage': last_stage(last_stage_dir),
        'processes': no_orphans(),
        'feeders': [feeder_off(['ssh', '-o', 'BatchMode=yes', sunny_host], sunny_feeder), feeder_off([], jelly_feeder)],
        'writers': {'gss_gen.py_sha256': hashlib.sha256(Path(__file__).read_bytes()).hexdigest(),
                    'statement': 'only gss_gen.py writes generations/, archive/ and current.json'},
    }
    if (head(CURRENT) or {}).get('ETag', '').strip('"') != etag:
        raise RuntimeError('current.json moved during the freeze proofs')
    out = pg("BEGIN; UPDATE publication_freeze SET frozen=true, frozen_at=clock_timestamp(), current_etag='%s', "
             "generation='%s' WHERE singleton AND NOT frozen AND (SELECT generation FROM gss_public_generation_pin "
             "WHERE singleton FOR SHARE)='%s' RETURNING generation, current_etag; COMMIT;" % (etag, pin, pin),
             write=True).strip()
    if out != '%s\t%s' % (pin, etag):
        raise RuntimeError('publication freeze was not set (already frozen, or the pin moved)')
    proof['frozen_at'] = datetime.datetime.now(datetime.timezone.utc).isoformat()
    write_durable_json(Path(H) / 'publication-freeze.json', proof)
    print(json.dumps(proof))
    return 0


def initialize_clients():
    global E, B, EP
    E = r2env()
    B = E['R2_BUCKET']
    EP = 'https://%s.r2.cloudflarestorage.com' % E['R2_ACCOUNT_ID']


def options(args):
    """Split `--name value` flags from positional arguments."""
    positional, flags = [], {}
    while args:
        arg = args.pop(0)
        if arg.startswith('--'):
            if not args or args[0].startswith('--'):
                raise ValueError('missing value for ' + arg)
            flags[arg.lstrip('-').replace('-', '_')] = args.pop(0)
        else:
            positional.append(arg)
    return positional, flags


USAGE = ('usage: gss_gen.py stage DIR --ledger-sha256 SHA | verify ID | '
         'swap ATTEMPT PARENT CANDIDATE --ledger FILE --ledger-sha256 SHA | '
         'rollback ATTEMPT CANDIDATE PARENT [--ledger FILE --ledger-sha256 SHA] | '
         'freeze --sunny-host HOST --sunny-feeder SVC --jelly-feeder SVC [--last-stage DIR]')
FREEZE_FLAGS = {'sunny_host', 'sunny_feeder', 'jelly_feeder', 'last_stage'}


def main(args):
    args, flags = options(list(args))
    ledger, digest = flags.get('ledger'), flags.get('ledger_sha256')
    if args == ['freeze']:
        step = 'freeze'
        if not set(flags) <= FREEZE_FLAGS or not {'sunny_host', 'sunny_feeder', 'jelly_feeder'} <= set(flags):
            raise SystemExit(USAGE)
    elif set(flags) & FREEZE_FLAGS:
        raise SystemExit(USAGE)
    elif len(args) == 2 and args[0] in ('stage', 'verify'):
        step, arg = args
        if step == 'stage' and not digest:
            raise SystemExit('stage requires --ledger-sha256')
        if step == 'verify':
            generation_id(arg)
    elif len(args) == 4 and args[0] in ('swap', 'rollback'):
        step, attempt, arg, target = args
        generation_id(attempt)
        generation_id(arg)
        generation_id(target)
        if arg == target:
            raise ValueError('source and target generations must differ')
    else:
        raise SystemExit(USAGE)
    # The reviewed bytes name the generation the pin will serve: the candidate on
    # a swap, the parent on a rollback. A swap must have them; a rollback may,
    # because 0290 already guarantees the parent it returns to is backed, and the
    # reviewed parent bytes make the first activation's reverse leg possible.
    # `stage` proves the build's own ledger copy before writing anything.
    if (step not in ('stage', 'freeze') and bool(ledger) != bool(digest)) or (step == 'swap' and not ledger) or \
            (step in ('stage', 'verify', 'freeze') and ledger) or (step == 'freeze' and digest):
        raise SystemExit(USAGE)
    ledger = os.path.join(H, ledger) if ledger and not os.path.isabs(ledger) else ledger
    # All supported Jelly operations share a lock; it is released by the OS
    # even if the process dies. Never unlink the lock file.
    try:
        lock = open(os.path.join(H, 'generation.lock'), 'a')
    except OSError as error:
        print('UNRESOLVED DIVERGENCE: publication lock unavailable:', error, file=sys.stderr)
        return 8
    with lock:
        try:
            fcntl.flock(lock, fcntl.LOCK_EX)
        except OSError as error:
            print('UNRESOLVED DIVERGENCE: publication lock unavailable:', error, file=sys.stderr)
            return 8
        # 0337: a publish, pointer move or repair runs only while the freeze row
        # reads frozen=false; missing or unreadable is frozen.
        if step in ('stage', 'swap', 'rollback'):
            try:
                require_unfrozen()
            except Frozen as error:
                print(error, file=sys.stderr)
                return FROZEN
        # Cancellation must be durable even if the credentials are missing.
        if step == 'rollback':
            return rollback(attempt, arg, target, initialize=initialize_clients, ledger=ledger, digest=digest)
        # Read local uncertainty before initializing any external client. A
        # missing credential cannot disguise an already-recorded unsafe state.
        try:
            require_no_pending_write()
        except UnresolvedWrite as error:
            print(error, file=sys.stderr)
            return 8
        initialize_clients()
        if step == 'freeze':
            return freeze(flags['sunny_host'], flags['sunny_feeder'], flags['jelly_feeder'], flags.get('last_stage'))
        if step == 'stage':
            stage(arg, digest)
        elif step == 'verify':
            try:
                verify(arg)
            except UnresolvedWrite as error:
                print(error, file=sys.stderr)
                return 8
        else:
            return swap(attempt, arg, target, ledger=ledger, digest=digest)
    return 0


if __name__ == '__main__':
    sys.exit(main(sys.argv[1:]))
