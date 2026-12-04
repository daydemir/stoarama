"""Copy an exact R2 key list onto Durham's V3, keeping the R2 key layout as the path.

usage: v3copy.py MANIFEST.tsv (key<TAB>size, sorted) DONE.tsv --v3-uuid UUID --exclude CUSTODY.txt --ledger DIR
                  [--streams N] [--chunk-gb G]

--exclude names keys that are never copied, whatever DONE says: the keys already in V3 custody (one per line). A
rerun must not rewrite them, because curl --remove-on-error would delete a sealed member on a failed re-download.
--ledger DIR records each chunk's exact members (chunk-N.tsv) before it starts and, in chunks.jsonl, its curl exit
and times once it ends. A key may be recorded into custody only from a chunk that exited 0, or after the whole
copier has exited.

No credential leaves this machine: each object gets a GET-only SigV4 presigned URL (stdlib, the read-only key in
~/.credentials/stoarama-r2-readonly.env, 30 min expiry) and the URL list is piped over SSH (Rolly -> Durham) into
`curl --parallel -K -` on Durham, which writes /Volumes/V3/stoarama/<key> (cwd-relative, guarded by marker + volume UUID). URLs live only in pipes. Keys already listed in
DONE.tsv at the same size (from a V3 listing) are skipped, so a rerun resumes. Partial files are removed on error
(--remove-on-error); the authoritative check is `v3verify.py --md5` afterwards."""
import collections, concurrent.futures, datetime, hashlib, hmac, json, os, shlex, subprocess, sys, threading, unicodedata, urllib.parse
from pathlib import Path

V3_UUID = sys.argv[sys.argv.index('--v3-uuid') + 1] if '--v3-uuid' in sys.argv else None
# Every chunk runs inside the V3 copy root, only when the marker sits at V3's root and V3 is still the volume with this
# UUID: an unmounted V3 cannot redirect writes to the internal disk or another volume. Outputs are relative paths.
REMOTE = ("cd /Volumes/V3/stoarama && [ -f /Volumes/V3/.v3-copy-marker ] && "
          "[ \"$(diskutil info /Volumes/V3 | awk '/Volume UUID/{print $3}')\" = %s ] && "
          "curl --parallel --parallel-max 32 --create-dirs --fail --remove-on-error -sS "
          "--retry 4 --retry-all-errors --connect-timeout 20 -K -")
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

def run_chunk(i, chunk, log, ledger):
    members = ''.join('%s\t%d\n' % kn for kn in chunk).encode()
    (ledger / ('chunk-%05d.tsv' % i)).write_bytes(members)
    now = datetime.datetime.now(datetime.timezone.utc)
    cfg = ''.join('url = %s\noutput = %s\n' % (qs(presign(k, now)), qs(k)) for k, _ in chunk)
    p = subprocess.run(SSH + [shlex.quote(REMOTE % shlex.quote(V3_UUID))], input=cfg.encode(), capture_output=True)
    if p.returncode:
        FAILED.append(len(chunk))
    with log:
        with (ledger / 'chunks.jsonl').open('a') as f:
            f.write(json.dumps({'chunk': i, 'keys': len(chunk), 'bytes': sum(n for _, n in chunk),
                                'members_sha256': hashlib.sha256(members).hexdigest(), 'exit': p.returncode,
                                'started': now.isoformat(), 'finished': datetime.datetime.now(datetime.timezone.utc).isoformat()}) + '\n')
        sys.stdout.write('%s chunk %d keys %.2f GB exit %d %s\n' % (datetime.datetime.now().isoformat(timespec='seconds'),
              len(chunk), sum(n for _, n in chunk) / 1e9, p.returncode, p.stderr.decode()[-300:].replace('\n', ' | ')))
        sys.stdout.flush()

def main():
    manifest, done = Path(sys.argv[1]), Path(sys.argv[2])
    streams = int(sys.argv[sys.argv.index('--streams') + 1]) if '--streams' in sys.argv else 3
    chunk_gb = float(sys.argv[sys.argv.index('--chunk-gb') + 1]) if '--chunk-gb' in sys.argv else 8
    if not V3_UUID or '--exclude' not in sys.argv or '--ledger' not in sys.argv:
        raise SystemExit('--v3-uuid, --exclude and --ledger are required')
    exclude = {unicodedata.normalize('NFC', l.rstrip('\n')) for l in Path(sys.argv[sys.argv.index('--exclude') + 1]).open() if l.strip()}
    ledger = Path(sys.argv[sys.argv.index('--ledger') + 1]); ledger.mkdir(parents=True, exist_ok=False)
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
    chunks = big + chunks
    log = threading.Lock()
    with concurrent.futures.ThreadPoolExecutor(streams) as ex:
        list(ex.map(lambda ic: run_chunk(*ic, log, ledger), enumerate(chunks)))
    print('done chunks=%d failed_chunks=%d failed_keys=%d' % (len(chunks), len(FAILED), sum(FAILED)), flush=True)

if __name__ == '__main__':
    main()
