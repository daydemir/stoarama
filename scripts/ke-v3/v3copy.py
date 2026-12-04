"""Copy an exact R2 key list onto Durham's V3, keeping the R2 key layout as the path.

usage: v3copy.py MANIFEST.tsv (key<TAB>size, in copy order) DONE.tsv --v3-uuid UUID --exclude CUSTODY.txt --ledger DIR
                  [--streams N] [--chunk-gb G]
       v3copy.py ... --adopt     (same inputs: write the plan of an older copier run whose chunks are already in DIR)
       v3copy.py --close DIR     (after a killed run: no copier process here or on Durham, then mark DIR closed)

Writes never touch a file that is already on V3. curl writes <key>.v3part; after the chunk, a finalizer on Durham hard
links each part to <key> only when the part is a regular file of exactly the manifest size and <key> does not exist
(link(2) never replaces), then removes the part. A failed or repeated download, a retired R2 object or a stale
--exclude can therefore never change or delete a file v3verify has proven.

--ledger DIR is the copier's record, written before the first GET: plan/chunk-N.tsv (every chunk's exact members,
queued ones included) and plan.json (inputs' SHA-256s and every chunk's member hash). chunks.jsonl gets one line per
chunk when it ends (curl exit, finalizer counts), and closed.json when the run ends. r2prune ke-v3-record and retire
read every ledger: a key in a planned chunk with no line, in a ledger not yet closed, is still being copied.

--exclude names keys never copied: the keys already in V3 custody. DONE.tsv (a V3 listing, path<TAB>size) skips keys
already present at their size, so a rerun resumes.

No credential leaves this machine: each object gets a GET-only SigV4 presigned URL (stdlib, the read-only key in
~/.credentials/stoarama-r2-readonly.env, 30 min expiry) and the URL list is piped over SSH (Rolly -> Durham) into
`curl --parallel -K -` on Durham, inside /Volumes/V3/stoarama, guarded by the copy marker and the volume UUID. URLs live
only in pipes. The authoritative check is `v3verify.py --md5` afterwards."""
import collections, concurrent.futures, datetime, hashlib, hmac, json, os, shlex, subprocess, sys, threading, unicodedata, urllib.parse
from pathlib import Path

V3_UUID = sys.argv[sys.argv.index('--v3-uuid') + 1] if '--v3-uuid' in sys.argv else None
# Every chunk runs inside the V3 copy root, only when the marker sits at V3's root and V3 is still the volume with this
# UUID: an unmounted V3 cannot redirect writes to the internal disk or another volume. Outputs are relative paths.
GUARD = ("cd /Volumes/V3/stoarama && [ -f /Volumes/V3/.v3-copy-marker ] && [ ! -L /Volumes/V3/.v3-copy-marker ] && "
         "[ \"$(diskutil info /Volumes/V3 | awk '/Volume UUID/{print $3}')\" = %s ] && ")
REMOTE = GUARD + ("curl --parallel --parallel-max 32 --create-dirs --fail --remove-on-error -sS "
                  "--retry 4 --retry-all-errors --connect-timeout 20 -K -")
PART = '.v3part'
# Runs on Durham inside the guarded cwd. stdin: NUL-separated "key<TAB>size" (NFC keys; HFS+ accepts either form).
# link(2) refuses an existing target, so a proven file is never replaced; the part is removed either way.
FINALIZE = r"""
import json, os, stat, sys
n = {'linked': 0, 'existed': 0, 'wrong_size': 0, 'missing': 0}
for rec in sys.stdin.buffer.read().split(b'\0'):
    if not rec:
        continue
    key, size = rec.decode().rsplit('\t', 1)
    part = key + '.v3part'
    try:
        st = os.lstat(part)
    except FileNotFoundError:
        n['missing'] += 1
        continue
    if stat.S_ISREG(st.st_mode) and st.st_size == int(size):
        try:
            os.link(part, key, follow_symlinks=False)
            n['linked'] += 1
        except FileExistsError:
            n['existed'] += 1
    else:
        n['wrong_size'] += 1
    os.unlink(part)
print(json.dumps(n))
"""
SSH = ['ssh', '-o', 'BatchMode=yes', '-o', 'ServerAliveInterval=30', 'rolly@rollys-mac-mini',
       'ssh', '-o', 'BatchMode=yes', '-o', 'ServerAliveInterval=30', 'deniz@durham-mac-mini']
EXPIRES = 1800

def env():
    out = subprocess.run(['/bin/sh', '-c', 'set -a; . "$0"; set +a; env -0',
                          os.path.expanduser('~/.credentials/stoarama-r2-readonly.env')], capture_output=True, check=True).stdout.decode()
    return dict(x.split('=', 1) for x in out.split('\0') if '=' in x)

E = env()
HOST = '%s.r2.cloudflarestorage.com' % E['R2_ACCOUNT_ID']
BUCKET = E['R2_BUCKET']
assert BUCKET == 'stoarama'

def presign(key, now):
    amz = now.strftime('%Y%m%dT%H%M%SZ'); day = amz[:8]
    scope = '%s/auto/s3/aws4_request' % day
    path = '/%s/%s' % (BUCKET, urllib.parse.quote(key, safe='/~'))
    q = {'X-Amz-Algorithm': 'AWS4-HMAC-SHA256', 'X-Amz-Credential': '%s/%s' % (E['R2_ACCESS_KEY_ID'], scope),
         'X-Amz-Date': amz, 'X-Amz-Expires': str(EXPIRES), 'X-Amz-SignedHeaders': 'host'}
    cq = '&'.join('%s=%s' % (urllib.parse.quote(k, safe='~'), urllib.parse.quote(v, safe='~')) for k, v in sorted(q.items()))
    creq = '\n'.join(['GET', path, cq, 'host:%s\n' % HOST, 'host', 'UNSIGNED-PAYLOAD'])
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
    if k.endswith(PART):
        return 'part_suffix'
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

FAILED = []

def members_of(chunk):
    return ''.join('%s\t%d\n' % kn for kn in chunk).encode()

def run_chunk(i, chunk, log, ledger):
    now = datetime.datetime.now(datetime.timezone.utc)
    cfg = ''.join('url = %s\noutput = %s\n' % (qs(presign(k, now)), qs(k + PART)) for k, _ in chunk)
    p = subprocess.run(SSH + [shlex.quote(REMOTE % shlex.quote(V3_UUID))], input=cfg.encode(), capture_output=True)
    fin = subprocess.run(SSH + [shlex.quote(GUARD % shlex.quote(V3_UUID) + 'python3 -c ' + shlex.quote(FINALIZE))],
                         input=b''.join(('%s\t%d' % kn).encode() + b'\0' for kn in chunk), capture_output=True)
    counts = json.loads(fin.stdout) if fin.returncode == 0 else {'finalize_exit': fin.returncode}
    if p.returncode or fin.returncode:
        FAILED.append(len(chunk))
    with log:
        with (ledger / 'chunks.jsonl').open('a') as f:
            f.write(json.dumps({'chunk': i, 'keys': len(chunk), 'bytes': sum(n for _, n in chunk),
                                'members_sha256': hashlib.sha256(members_of(chunk)).hexdigest(), 'exit': p.returncode,
                                'finalize': counts, 'started': now.isoformat(),
                                'finished': datetime.datetime.now(datetime.timezone.utc).isoformat()}) + '\n')
        sys.stdout.write('%s chunk %d keys %.2f GB exit %d %s %s\n' % (datetime.datetime.now().isoformat(timespec='seconds'),
              len(chunk), sum(n for _, n in chunk) / 1e9, p.returncode, counts, p.stderr.decode()[-300:].replace('\n', ' | ')))
        sys.stdout.flush()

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
    """Mark a stopped run closed only when no copier process is left, here or on Durham (counts only, no command lines)."""
    here = [p for p in subprocess.run(['pgrep', '-f', 'v3cop[y].py'], capture_output=True, text=True).stdout.split()
            if int(p) != os.getpid()]
    there = subprocess.run(SSH + [shlex.quote("pgrep -f -- '--remove-on-erro[r]' | wc -l")], capture_output=True, text=True)
    if here or there.returncode or there.stdout.strip() != '0':
        raise SystemExit('copier processes remain: here %d, Durham %r' % (len(here), there.stdout.strip()))
    close(ledger, 'stopped; no copier process here or on Durham')

def main():
    if '--close' in sys.argv:
        return close_killed(Path(sys.argv[sys.argv.index('--close') + 1]))
    manifest, done = Path(sys.argv[1]), Path(sys.argv[2])
    streams = int(sys.argv[sys.argv.index('--streams') + 1]) if '--streams' in sys.argv else 3
    chunk_gb = float(sys.argv[sys.argv.index('--chunk-gb') + 1]) if '--chunk-gb' in sys.argv else 8
    if not V3_UUID or '--exclude' not in sys.argv or '--ledger' not in sys.argv:
        raise SystemExit('--v3-uuid, --exclude and --ledger are required')
    exclude_path = sys.argv[sys.argv.index('--exclude') + 1]
    ledger = Path(sys.argv[sys.argv.index('--ledger') + 1])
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
    ledger.mkdir(parents=True, exist_ok=False)
    write_plan(ledger, chunks, inputs, False)
    log = threading.Lock()
    with concurrent.futures.ThreadPoolExecutor(streams) as ex:
        list(ex.map(lambda ic: run_chunk(*ic, log, ledger), enumerate(chunks)))
    close(ledger, 'exited')
    print('done chunks=%d failed_chunks=%d failed_keys=%d' % (len(chunks), len(FAILED), sum(FAILED)), flush=True)

if __name__ == '__main__':
    main()
