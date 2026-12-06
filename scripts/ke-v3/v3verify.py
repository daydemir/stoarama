"""Receipt for a V3 copy. Every manifest key must be a regular file on the V3 volume, of exactly its manifest size,
and with --md5, with an MD5 equal to its single-part R2 ETag.

usage: v3verify.py MANIFEST.tsv (key<TAB>size[<TAB>etag]) OUTDIR --v3-uuid UUID [--md5] [--background]
       (--background runs the Durham walk under nice -n 19: lowest CPU priority, normal disk priority; the macOS
        utility and throttle I/O tiers starved it below 6 MB/s under copy-3's writes)
       v3verify.py --tree OUT.tsv --v3-uuid UUID      (path<TAB>size listing, only as a copier DONE list)

Read-only, over nested SSH (Rolly -> Durham). It touches no other volume and does not sync.
- In the shell it checks: the copy marker is a regular file, not a link; the V3 volume UUID; the filesystem type is
  hfs; the root is not a link and is on V3's device.
- Then v3walk.py, run on Durham, walks each key component by component without following links, from a verified
  root fd. Every ancestor is a directory on V3's device; the leaf is a regular file on it; every component appears
  byte-exactly in its parent's listing, so an HFS+ case or form alias is refused. The MD5 is read from the same
  checked fd, and nothing below an unverified component is opened.
- A receipt passes only when the remote exits 0, returns exactly one line per key in input order, every line is ok,
  sizes (and MD5s) match, and there are no unsafe keys and no manifest NFC-casefold clashes.
It writes OUTDIR/{match,missing,differ,clash}.tsv, manifest.tsv (the exact input), walk.jsonl and receipt.json, and exits 1 unless the receipt
passes."""
import datetime, hashlib, json, re, shlex, subprocess, sys, unicodedata
from collections import defaultdict
from pathlib import Path

from v3copy import SSH, V3_UUID

ROOT = '/Volumes/V3/stoarama'
WALK = (Path(__file__).parent / 'v3walk.py').read_text()
HEAD = ("[ -f /Volumes/V3/.v3-copy-marker ] && [ ! -L /Volumes/V3/.v3-copy-marker ] && [ ! -L %s ] && "
        "[ \"$(diskutil info /Volumes/V3 | awk '/Volume UUID/{print $3}')\" = %s ] && "
        "[ \"$(diskutil info /Volumes/V3 | awk '/Type \\(Bundle\\)/{print $3}')\" = hfs ] && "
        "[ \"$(stat -f %%d /Volumes/V3)\" = \"$(stat -f %%d %s)\" ] && ")
TREE = "cd %s && find -x . -type f -print0 | xargs -0 stat -f '%%z %%N'" % ROOT
BAD_SEGMENT = re.compile('^(|\\.|\\.\\.)$|[\x00-\x1f\x7f\x85\u2028\u2029]')
ETAG = re.compile(r'^[a-f0-9]{32}$')

def nfc(k):
    return unicodedata.normalize('NFC', k)

def sha(b):
    return hashlib.sha256(b).hexdigest()

def remote(cmd, stdin=None):
    head = HEAD % (ROOT, shlex.quote(V3_UUID), ROOT)
    return subprocess.run(SSH + [shlex.quote(head + cmd)], input=stdin, capture_output=True)

def walk(keys, md5):
    """[(status, size, md5, nfc key)] for keys, in order; raises on any malformed or incomplete answer. Each raw walk
    line also carries the leaf's stat tuple (v3walk.py), which only the gate reads."""
    run = remote(('nice -n 19 ' if '--background' in sys.argv else '') + 'python3 -c %s %s' % (shlex.quote(WALK), 'md5' if md5 else 'stat'),
                 b''.join(unicodedata.normalize('NFD', k).encode() + b'\0' for k in keys))
    assert run.returncode == 0, 'remote walk failed (%d): %r' % (run.returncode, run.stderr[-300:])
    rows = [json.loads(line) for line in run.stdout.decode('utf-8', errors='strict').split('\n')[:-1]]
    assert [nfc(r[3]) for r in rows] == keys, 'remote walk answered %d lines for %d keys' % (len(rows), len(keys))
    assert all(len(r) == 6 and (len(r[4]) == 6 if r[0] == 'ok' else True) and
               (re.fullmatch('[0-9a-f]{64}', r[5]) if r[0] == 'ok' and md5 else True) for r in rows), \
        'walk lines lack the stat tuple or the sha256'
    return run.stdout, [(s, n, d, nfc(k)) for s, n, d, k, _, _ in rows]

def tree(out):
    run = remote(TREE)
    assert run.returncode == 0, run.stderr[-300:]
    lines = run.stdout.decode('utf-8', errors='strict').split('\n')[:-1]
    Path(out).write_text(''.join('%s\t%s\n' % (nfc(p[2:]), n) for n, p in (l.split(' ', 1) for l in lines)))

def main():
    if '--tree' in sys.argv:
        return tree(sys.argv[sys.argv.index('--tree') + 1])
    manifest, out = Path(sys.argv[1]), Path(sys.argv[2])
    md5 = '--md5' in sys.argv
    assert V3_UUID, '--v3-uuid is required'
    out.mkdir(parents=True, exist_ok=True)
    mbytes = manifest.read_bytes()
    want, etags = {}, {}
    assert mbytes.endswith(b'\n'), 'manifest must end with a newline'
    for line in mbytes.decode().split('\n')[:-1]:
        key, size, *etag = line.split('\t')
        assert not key.startswith('/') and not any(BAD_SEGMENT.search(s) for s in key.split('/')), 'unsafe key %r' % key
        assert nfc(key) not in want, 'duplicate manifest key %r' % key
        want[nfc(key)] = int(size)
        if md5:
            assert etag and ETAG.match(etag[0]), 'no single-part ETag for %r' % key
            etags[nfc(key)] = etag[0]
    keys = sorted(want)
    groups = defaultdict(list)
    for k in keys:
        groups[k.casefold()].append(k)
    clash = ['\t'.join(g) for g in groups.values() if len(g) > 1]
    raw, rows = walk(keys, md5)
    verified_at = datetime.datetime.now(datetime.timezone.utc).strftime('%Y-%m-%dT%H:%M:%SZ')
    (out / 'manifest.tsv').write_bytes(mbytes)
    (out / 'walk.jsonl').write_bytes(raw)
    res = {'match': [], 'missing': [], 'differ': []}
    for status, size, digest, key in rows:
        ok = status == 'ok' and size == want[key] and (not md5 or digest == etags[key])
        res['match' if ok else 'missing' if status == 'missing' else 'differ'].append(
            '\t'.join([key, str(want[key]), status, str(size)] + ([etags[key], digest] if md5 else [])))
    res['clash'] = clash
    for name, rs in res.items():
        (out / f'{name}.tsv').write_text(''.join(r + '\n' for r in rs))
    receipt = {'manifest': str(manifest), 'manifest_sha256': sha(mbytes), 'manifest_keys': len(want),
               'manifest_bytes': sum(want.values()), 'v3_uuid': V3_UUID, 'mount': '/Volumes/V3', 'fs_type': 'hfs',
               'md5': md5, 'walk_format': 'stat-v3', 'verified_at': verified_at, 'walk_sha256': sha(raw), 'walker_sha256': sha(WALK.encode()),
               **{name: len(rs) for name, rs in res.items()},
               'match_sha256': sha((out / 'match.tsv').read_bytes()),
               'pass': len(res['match']) == len(want) and not clash}
    (out / 'receipt.json').write_text(json.dumps(receipt, indent=1) + '\n')
    print(json.dumps(receipt))
    sys.exit(0 if receipt['pass'] else 1)

if __name__ == '__main__':
    main()
