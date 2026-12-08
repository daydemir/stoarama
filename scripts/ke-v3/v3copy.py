"""Copy an exact R2 key list onto Durham's V3, keeping the R2 key layout as the path.

usage: v3copy.py MANIFEST.tsv (key<TAB>size, in copy order) DONE.tsv --v3-uuid UUID --exclude CUSTODY.txt --ledger NAME
                  --source-identity IDENTITY.tsv (key<TAB>size<TAB>etag) [--streams N] [--chunk-gb G]
       v3copy.py ... --adopt     (same inputs: write the plan of an older copier run whose chunks are already in NAME)
       v3copy.py --close NAME    (after a killed run: no copier, curl or finalizer process here or on Durham, then
                                  mark NAME closed)

Writes never touch a file that is already on V3. Each run owns a fresh private part directory on V3,
/Volumes/V3/.ke-v3-parts/NAME (mkdir refuses an existing one), and curl writes each object there under a name that is
not derived from its key (CHUNK-INDEX.part), so no part path can ever be an older run's file or a hard link to a
proven one. After the chunk, a finalizer on Durham walks each key's directories under /Volumes/V3/stoarama without
following any link, and hard links the part to the key only when the part is a regular file of exactly the manifest
size and the key does not exist (link(2) never replaces), then removes the part. A failed, repeated or interrupted
download or finalize, a retired R2 object or a stale --exclude can therefore never change or delete a file v3verify
has proven; an interrupted finalize leaves at most a second name for a proven file inside its own run's part
directory, which no later run opens.

--ledger NAME (ledger-*) is created under the one copier registry, REGISTRY below; r2prune's --copier-root is that
same directory. The ledger is the copier's record, written before the first GET: plan/chunk-N.tsv (every chunk's
exact members, queued ones included) and plan.json (inputs' SHA-256s and every chunk's member hash). chunks.jsonl gets
one line per chunk when it ends (curl exit, finalizer counts), and closed.json when the run ends. r2prune ke-v3-record
and retire read every ledger: a key in a planned chunk with no line, in a ledger not yet closed, is still being
copied.

--exclude names keys never copied: the keys already in V3 custody. DONE.tsv (a V3 listing, path<TAB>size) skips keys
already present at their size, so a rerun resumes.

No credential leaves this machine: each object gets a GET-only SigV4 presigned URL (stdlib, the read-only key in
~/.credentials/stoarama-r2-readonly.env, 30 min expiry) and the URL list is piped over SSH (Rolly -> Durham) into
`curl --parallel -K -` on Durham, inside /Volumes/V3/stoarama, guarded by the copy marker and the volume UUID. URLs live
only in pipes. Each GET is conditional on the sealed source ETag; a failed chunk stays unclosed. The authoritative check is `v3verify.py` afterwards."""
import collections, concurrent.futures, datetime, functools, hashlib, hmac, json, os, re, shlex, subprocess, sys, threading, unicodedata, urllib.parse
from pathlib import Path

V3_UUID = sys.argv[sys.argv.index('--v3-uuid') + 1] if '--v3-uuid' in sys.argv else None
# Every chunk runs inside the V3 copy root, only when the marker sits at V3's root and V3 is still the volume with this
# UUID: an unmounted V3 cannot redirect writes to the internal disk or another volume. Outputs are relative paths.
REGISTRY = Path.home() / 'Build/stoarama/records/finish-plan-20261117/ke-v3-copy-20261204'
LEDGER_NAME = re.compile(r'^ledger-[A-Za-z0-9._-]{1,64}$')
ROOT, PARTS = '/Volumes/V3/stoarama', '/Volumes/V3/.ke-v3-parts'
# Bind every write to the verified mount and the same device; curl holds the
# verified private directory as cwd and writes relative, generated part names.
BASE = ("[ ! -L /Volumes/V3 ] && cd /Volumes/V3 && [ -d stoarama ] && [ ! -L stoarama ] && "
        "[ -f .v3-copy-marker ] && [ ! -L .v3-copy-marker ] && "
        "[ \"$(diskutil info /Volumes/V3 | awk '/Volume UUID/{print $3}')\" = %s ] && "
        "[ \"$(diskutil info /Volumes/V3 | awk '/Type \\(Bundle\\)/{print $3}')\" = hfs ] && "
        "v3_dev=$(stat -f %%d .) && [ -n \"$v3_dev\" ] && [ \"$v3_dev\" = \"$(stat -f %%d /Volumes/V3)\" ] && "
        "[ \"$v3_dev\" = \"$(stat -f %%d stoarama)\" ] && ")
PART_GUARD = ("[ -d .ke-v3-parts ] && [ ! -L .ke-v3-parts ] && "
              "[ \"$v3_dev\" = \"$(stat -f %%d .ke-v3-parts)\" ] && ")
GUARD = BASE + PART_GUARD
# Fresh private part directory, never reopen another run's part.
MKPARTS = (BASE + "( [ -e .ke-v3-parts ] || [ -L .ke-v3-parts ] || mkdir -m 700 .ke-v3-parts ) && "
           + PART_GUARD + "cd .ke-v3-parts && [ \"$v3_dev\" = \"$(stat -f %%d .)\" ] && "
           "mkdir -m 700 %s")
REMOTE = (GUARD + "[ -d .ke-v3-parts/%s ] && [ ! -L .ke-v3-parts/%s ] && "
          "cd .ke-v3-parts/%s && [ \"$v3_dev\" = \"$(stat -f %%d .)\" ] && "
          "curl -q --parallel --parallel-max 32 --fail-early --remove-on-error -K -")
# Runs on Durham in the guarded V3 mount cwd: argv[1] this run's ledger name; stdin NUL-separated
# "key<TAB>size<TAB>part" (NFC keys; HFS+ accepts either form). Every directory is opened relative to its parent with
# O_NOFOLLOW, so a link anywhere on the path refuses the key; link(2) refuses an existing target, so a proven file is
# never replaced. The part is removed either way. Marker for process counts: ke-v3-finalize.
FINALIZE = r"""# ke-v3-finalize
import json, os, stat, sys
D = os.O_RDONLY | os.O_DIRECTORY | os.O_NOFOLLOW
volume = os.open('.', D)
dev = os.fstat(volume).st_dev
root = os.open('stoarama', D, dir_fd=volume)
parts_parent = os.open('.ke-v3-parts', D, dir_fd=volume)
parts = os.open(sys.argv[1], D, dir_fd=parts_parent)
assert all(os.fstat(fd).st_dev == dev for fd in (root, parts_parent, parts)), 'not on V3 device'
n = {'linked': 0, 'existed': 0, 'wrong_size': 0, 'missing': 0, 'unsafe_path': 0, 'link_error': 0}
for rec in sys.stdin.buffer.read().split(b'\0'):
    if not rec:
        continue
    key, size, part = rec.decode().split('\t')
    try:
        st = os.lstat(part, dir_fd=parts)
    except FileNotFoundError:
        n['missing'] += 1
        continue
    if st.st_dev != dev:
        n['unsafe_path'] += 1
        continue
    if not stat.S_ISREG(st.st_mode) or st.st_size != int(size):
        n['wrong_size'] += 1
    else:
        *dirs, name = key.split('/')
        fds, ok = [root], True
        try:
            for seg in dirs:
                try:
                    os.mkdir(seg, 0o755, dir_fd=fds[-1])
                except FileExistsError:
                    pass
                fds.append(os.open(seg, D, dir_fd=fds[-1]))
                if os.fstat(fds[-1]).st_dev != dev:
                    ok = False
                    break
        except OSError:
            ok = False
        if not ok:
            n['unsafe_path'] += 1
        else:
            try:
                os.link(part, name, src_dir_fd=parts, dst_dir_fd=fds[-1], follow_symlinks=False)
                n['linked'] += 1
            except FileExistsError:
                n['existed'] += 1
            except OSError:
                n['link_error'] += 1
        for fd in fds[1:]:
            os.close(fd)
    os.unlink(part, dir_fd=parts)
print(json.dumps(n))
"""
SSH = ['ssh', '-o', 'BatchMode=yes', '-o', 'ServerAliveInterval=30', 'rolly@rollys-mac-mini',
       'ssh', '-o', 'BatchMode=yes', '-o', 'ServerAliveInterval=30', 'deniz@durham-mac-mini']
EXPIRES = 1800

@functools.cache
def env():
    # Read on first use, not at import, so the finalizer and walker tests import this module without R2 credentials.
    out = subprocess.run(['/bin/sh', '-c', 'set -a; . "$0"; set +a; env -0',
                          os.path.expanduser('~/.credentials/stoarama-r2-readonly.env')], capture_output=True, check=True).stdout.decode()
    e = dict(x.split('=', 1) for x in out.split('\0') if '=' in x)
    endpoint = 'https://%s.r2.cloudflarestorage.com' % e['R2_ACCOUNT_ID']
    if e['R2_BUCKET'] != 'stoarama' or hashlib.sha256(endpoint.encode()).hexdigest() != '71784a8732202f0ea12d46023f1635d8a4c030cb7a6fd47be3bf524ec20bd606':
        raise SystemExit('unexpected R2 source endpoint or bucket')
    return e

ETAG = re.compile(r'^[a-f0-9]{32}$')

def presign(key, etag, now):
    E = env(); BUCKET = E['R2_BUCKET']; HOST = '%s.r2.cloudflarestorage.com' % E['R2_ACCOUNT_ID']
    amz = now.strftime('%Y%m%dT%H%M%SZ'); day = amz[:8]
    scope = '%s/auto/s3/aws4_request' % day
    path = '/%s/%s' % (BUCKET, urllib.parse.quote(key, safe='/~'))
    q = {'X-Amz-Algorithm': 'AWS4-HMAC-SHA256', 'X-Amz-Credential': '%s/%s' % (E['R2_ACCESS_KEY_ID'], scope),
         'X-Amz-Date': amz, 'X-Amz-Expires': str(EXPIRES), 'X-Amz-SignedHeaders': 'host;if-match'}
    cq = '&'.join('%s=%s' % (urllib.parse.quote(k, safe='~'), urllib.parse.quote(v, safe='~')) for k, v in sorted(q.items()))
    assert ETAG.fullmatch(etag)
    headers = 'host:%s\nif-match:"%s"\n' % (HOST, etag)
    creq = '\n'.join(['GET', path, cq, headers, 'host;if-match', 'UNSIGNED-PAYLOAD'])
    sts = '\n'.join(['AWS4-HMAC-SHA256', amz, scope, hashlib.sha256(creq.encode()).hexdigest()])
    k = ('AWS4' + E['R2_SECRET_ACCESS_KEY']).encode()
    for part in (day, 'auto', 's3', 'aws4_request'):
        k = hmac.new(k, part.encode(), hashlib.sha256).digest()
    sig = hmac.new(k, sts.encode(), hashlib.sha256).hexdigest()
    return 'https://%s%s?%s&X-Amz-Signature=%s' % (HOST, path, cq, sig)

def qs(s):
    return '"%s"' % s.replace('\\', '\\\\').replace('"', '\\"')

def bad_key(k):
    """Why a key cannot map safely to a V3 path, or None."""
    if k.startswith('/') or k.endswith('/'):
        return 'absolute_or_folder_marker'
    if any(ord(ch) < 32 or ord(ch) == 127 or ch in '\x85\u2028\u2029' for ch in k):
        return 'control_character'
    segs = k.split('/')
    if any(x in ('', '.', '..') for x in segs):
        return 'empty_dot_or_dotdot_segment'
    if any(len(x.encode()) > 255 for x in segs):
        return 'segment_over_255_bytes'
    return None

def fold(k):
    return unicodedata.normalize('NFD', k).casefold()

def preflight(keys):
    """Refuse the whole run on any unsafe key or any HFS+ clash (case, Unicode form, key-as-folder)."""
    bad = [(k, bad_key(k)) for k in keys if bad_key(k)]
    seen = collections.defaultdict(list)
    for k in keys:
        seen[fold(k)].append(k)
    clash = [v for v in seen.values() if len(v) > 1]
    folders = set()
    for k in keys:
        parts = fold(k).split('/')
        folders.update('/'.join(parts[:i]) for i in range(1, len(parts)))
    as_folder = [k for k in keys if fold(k) in folders]
    if bad or clash or as_folder:
        for x in bad[:20]: print('BAD', x)
        for x in clash[:20]: print('CLASH', x)
        for x in as_folder[:20]: print('KEY_IS_FOLDER', x)
        raise SystemExit('preflight refused: %d bad, %d clash groups, %d key-as-folder' % (len(bad), len(clash), len(as_folder)))

def members_of(chunk):
    return ''.join('%s\t%d\n' % kn for kn in chunk).encode()

def part_name(i, j):
    return '%05d-%05d.part' % (i, j)

def source_identities(path, chunks):
    raw = Path(path).read_bytes()
    rows = {}
    for line in raw.decode().splitlines():
        key, size, etag = line.split('\t')
        if key in rows or not ETAG.fullmatch(etag) or int(size) <= 0:
            raise SystemExit('invalid source identity row')
        rows[key] = (int(size), etag)
    identities = {}
    for chunk in chunks:
        for key, size in chunk:
            if key not in rows or rows[key][0] != size:
                raise SystemExit('source identity absent or size mismatch')
            identities[key] = rows[key][1]
    return identities, hashlib.sha256(raw).hexdigest()

# --next keeps the conditional header local to exactly one request. Global
# --fail-early makes an HTTP or transport failure refuse the entire chunk.
def curl_config(i, chunk, identities, now):
    return '\nnext\n'.join(
        'url = %s\noutput = %s\nheader = %s\nfail\nremove-on-error\nsilent\nshow-error\nretry = 4\nconnect-timeout = 20'
        % (qs(presign(key, identities[key], now)), qs(part_name(i, j)), qs('If-Match: "%s"' % identities[key]))
        for j, (key, _) in enumerate(chunk)) + '\n'

def run_chunk(i, chunk, log, ledger, identities):
    now = datetime.datetime.now(datetime.timezone.utc)
    run = ledger.name
    cfg = curl_config(i, chunk, identities, now)
    p = subprocess.run(SSH + [shlex.quote(REMOTE % (shlex.quote(V3_UUID), run, run, run))],
                       input=cfg.encode(), capture_output=True)
    # Never link any part from a failed conditional GET batch. Keep the ledger
    # open for reconciliation; never print curl error text (presigned URLs).
    counts = {'finalize_skipped': True}
    fin_exit = None
    if p.returncode == 0:
        fin = subprocess.run(SSH + [shlex.quote(GUARD % shlex.quote(V3_UUID) + 'python3 -c %s %s' % (
            shlex.quote(FINALIZE), run))],
            input=b''.join(('%s\t%d\t%s' % (k, n, part_name(i, j))).encode() + b'\0' for j, (k, n) in enumerate(chunk)),
            capture_output=True)
        fin_exit = fin.returncode
        counts = json.loads(fin.stdout) if fin_exit == 0 else {'finalize_exit': fin_exit}
    expected = {'linked', 'existed', 'wrong_size', 'missing', 'unsafe_path', 'link_error'}
    complete = (p.returncode == 0 and fin_exit == 0 and isinstance(counts, dict) and counts.keys() == expected
                and all(type(n) is int and n >= 0 for n in counts.values())
                and counts['linked'] == len(chunk)
                and all(counts[k] == 0 for k in expected - {'linked'}))
    with log:
        # Existing custody readers treat every chunks.jsonl row as finished.
        # Never mark an uncertain/failed chunk finished.
        with (ledger / ('chunks.jsonl' if complete else 'failures.jsonl')).open('a') as f:
            f.write(json.dumps({'chunk': i, 'keys': len(chunk), 'bytes': sum(n for _, n in chunk),
                                'members_sha256': hashlib.sha256(members_of(chunk)).hexdigest(), 'exit': p.returncode,
                                'finalize': counts, 'complete': complete, 'started': now.isoformat(),
                                'finished': datetime.datetime.now(datetime.timezone.utc).isoformat()}) + '\n')
        print('chunk %d keys %d curl_exit %d complete %s' % (i, len(chunk), p.returncode, complete), flush=True)
    return complete

def sha_file(p):
    return hashlib.sha256(Path(p).read_bytes()).hexdigest()

def write_atomic(path, data):
    tmp = path.with_name(path.name + '.tmp')
    tmp.write_bytes(data)
    os.replace(tmp, path)

def plan(manifest, done, exclude_path, chunk_gb):
    """The exact chunks a run copies, in order: deterministic from its three inputs."""
    exclude = {unicodedata.normalize('NFC', l.rstrip('\n')) for l in Path(exclude_path).open() if l.strip()}
    have = {}
    if done.exists():  # a V3 listing (path<TAB>size); HFS+ stores NFD, so compare NFC
        for l in done.open():
            k, n = l.rstrip('\n').split('\t'); have[unicodedata.normalize('NFC', k)] = int(n)
    allrows = [(k, int(n)) for k, n in (l.rstrip('\n').split('\t') for l in manifest.open())
               if unicodedata.normalize('NFC', k) not in exclude]
    preflight([k for k, _ in allrows])
    todo = [(k, n) for k, n in allrows if have.get(unicodedata.normalize('NFC', k)) != n]
    print('todo %d keys %.3f TB (skipping %d present, %d in custody)' % (len(todo), sum(n for _, n in todo) / 1e12, len(have), len(exclude)), flush=True)
    chunks, cur, size = [], [], 0
    big = [[(k, n)] for k, n in todo if n > 2e9]  # >2 GB objects alone, so a retry never outlives its URL
    for k, n in todo:
        if n > 2e9:
            continue
        cur.append((k, n)); size += n
        if size >= chunk_gb * 1e9 or len(cur) >= 4000:
            chunks.append(cur); cur, size = [], 0
    if cur: chunks.append(cur)
    return big + chunks

def write_plan(ledger, chunks, inputs, adopted):
    """plan/chunk-N.tsv for every chunk, then plan.json naming each one's hash: the run's whole membership."""
    (ledger / 'plan').mkdir()
    for i, chunk in enumerate(chunks):
        (ledger / 'plan' / ('chunk-%05d.tsv' % i)).write_bytes(members_of(chunk))
    write_atomic(ledger / 'plan.json', json.dumps({
        'no_clobber': not adopted, 'adopted': adopted, 'pid': None if adopted else os.getpid(),
        'copier_sha256': sha_file(__file__), 'planned_at': datetime.datetime.now(datetime.timezone.utc).isoformat(),
        **inputs, 'members_sha256': [hashlib.sha256(members_of(c)).hexdigest() for c in chunks]}, indent=1).encode())

def close(ledger, reason):
    write_atomic(ledger / 'closed.json', json.dumps({'reason': reason,
        'closed_at': datetime.datetime.now(datetime.timezone.utc).isoformat()}).encode())

def close_killed(ledger):
    """Mark a stopped run closed only when no copier, curl or finalizer process is left, here or on Durham (counts
    only, never command lines)."""
    here = [p for p in subprocess.run(['pgrep', '-f', 'v3cop[y].py'], capture_output=True, text=True).stdout.split()
            if int(p) != os.getpid()]
    there = subprocess.run(SSH + [shlex.quote("echo $(pgrep -f -- '--remove-on-erro[r]' | wc -l) "
                                              "$(pgrep -f 'ke-v3-finaliz[e]' | wc -l)")], capture_output=True, text=True)
    if here or there.returncode or there.stdout.split() != ['0', '0']:
        raise SystemExit('copier processes remain: here %d, Durham curl/finalizer %r' % (len(here), there.stdout.strip()))
    close(ledger, 'stopped; no copier, curl or finalizer process here or on Durham')

def registry_ledger(name):
    """The ledger NAME inside the one copier registry r2prune reads; any other path refuses."""
    if not LEDGER_NAME.match(name):
        raise SystemExit('--ledger must be a ledger-* name inside %s' % REGISTRY)
    return REGISTRY / name

def main():
    if '--close' in sys.argv:
        return close_killed(registry_ledger(sys.argv[sys.argv.index('--close') + 1]))
    env()
    manifest, done = Path(sys.argv[1]), Path(sys.argv[2])
    streams = int(sys.argv[sys.argv.index('--streams') + 1]) if '--streams' in sys.argv else 3
    chunk_gb = float(sys.argv[sys.argv.index('--chunk-gb') + 1]) if '--chunk-gb' in sys.argv else 8
    if not V3_UUID or '--exclude' not in sys.argv or '--ledger' not in sys.argv:
        raise SystemExit('--v3-uuid, --exclude and --ledger are required')
    exclude_path = sys.argv[sys.argv.index('--exclude') + 1]
    ledger = registry_ledger(sys.argv[sys.argv.index('--ledger') + 1])
    adopt = '--adopt' in sys.argv
    chunks = plan(manifest, done, exclude_path, chunk_gb)
    inputs = {'manifest_sha256': sha_file(manifest), 'done_sha256': sha_file(done) if done.exists() else None,
              'exclude_sha256': sha_file(exclude_path), 'chunk_gb': chunk_gb, 'chunks': len(chunks),
              'keys': sum(map(len, chunks)), 'bytes': sum(n for c in chunks for _, n in c)}
    if adopt:  # an older run wrote chunk-N.tsv as each chunk started: every one must be this plan's
        for p in sorted(ledger.glob('chunk-*.tsv')):
            i = int(p.stem.split('-')[1])
            if i >= len(chunks) or p.read_bytes() != members_of(chunks[i]):
                raise SystemExit('%s is not chunk %d of this plan' % (p, i))
        return write_plan(ledger, chunks, inputs, True)
    if '--source-identity' not in sys.argv:
        raise SystemExit('--source-identity is required for a new copy')
    identities, identity_sha = source_identities(sys.argv[sys.argv.index('--source-identity') + 1], chunks)
    inputs['source_identity_sha256'] = identity_sha
    ledger.mkdir(exist_ok=False)
    write_plan(ledger, chunks, inputs, False)
    mk = subprocess.run(SSH + [shlex.quote(MKPARTS % (shlex.quote(V3_UUID), ledger.name))], capture_output=True)
    if mk.returncode:
        close(ledger, 'refused: no fresh private part directory on V3')
        raise SystemExit('cannot create a fresh part directory %s/%s on V3' % (PARTS, ledger.name))
    log = threading.Lock()
    stop = threading.Event()
    def run(ic):
        if stop.is_set():
            return False
        ok = run_chunk(*ic, log, ledger, identities)
        if not ok:
            stop.set()
        return ok
    with concurrent.futures.ThreadPoolExecutor(streams) as ex:
        complete = list(ex.map(run, enumerate(chunks)))
    if not all(complete):
        raise SystemExit('copy stopped: incomplete chunk; ledger remains open for reconciliation')
    close(ledger, 'exited')
    print('done chunks=%d failed_chunks=0 failed_keys=0' % len(chunks), flush=True)

if __name__ == '__main__':
    main()
