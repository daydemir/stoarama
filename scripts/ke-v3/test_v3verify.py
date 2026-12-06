"""Offline tests for v3walk v5 (real temp tree on a local volume) and v3verify (fake Durham answers).
No V3 read or write. run: python3 test_v3verify.py"""
import hashlib, json, os, subprocess, sys, tempfile, time
from pathlib import Path

HERE = Path(__file__).parent
sys.argv += ['--v3-uuid', 'U']
walk_ns = {'__name__': 'v3walk'}
exec((HERE / 'v3walk.py').read_text(), walk_ns)
import v3verify

TUPLE = [301775370, 3, 1_796_584_465_915_059_002, 1_796_584_465_915_059_002, 1_796_584_465, 2]

def walker_tests():
    # The production walker runs on Durham HFS+. Linux CI can exercise the
    # real path/type/size/read checks with a fixture for HFS-only metadata;
    # macOS keeps the actual tuple implementation and pinned walker bytes.
    if sys.platform != 'darwin':
        walk_ns['tuple_of'] = lambda st, fd: [st.st_ino, st.st_size, st.st_mtime_ns, st.st_ctime_ns, int(st.st_ctime), 1]
    with tempfile.TemporaryDirectory() as d:
        root, other = Path(d, 'root'), Path(d, 'other')
        (root / 'a/b').mkdir(parents=True); (other / 'b').mkdir(parents=True)
        (root / 'a/b/x.mp4').write_bytes(b'abc'); (other / 'b/x.mp4').write_bytes(b'abc')
        (root / 'link').symlink_to(other); (root / 'a/f.mp4').symlink_to(root / 'a/b/x.mp4')
        (root / 'a/d').mkdir(); (root / 'a/d/plain').write_bytes(b'z')
        rfd = os.open(root, os.O_RDONLY | os.O_DIRECTORY)
        dev = os.fstat(rfd).st_dev
        reads = []
        real_read = os.read
        walk_ns['os'].read = lambda fd, n: reads.append(fd) or real_read(fd, n)
        # Every file's ctime must be in a whole second strictly before the walker's clock read, or it refuses it fresh.
        time.sleep(1.1)
        def check(key, want, d=dev):
            walk_ns['names'].clear(); reads.clear()
            status, size, digest, tup, sha = walk_ns['check'](key, rfd, d, True)
            assert status == want, (key, status, want)
            if status == 'ok':
                assert size == 3 and digest == hashlib.md5(b'abc').hexdigest() and sha == hashlib.sha256(b'abc').hexdigest()
                assert len(tup) == 6 and tup[1] == 3 and tup[5] > 0, tup
            else:
                assert not reads, '%s read content despite %s' % (key, status)
            print('ok walk', key, status)
        check('a/b/x.mp4', 'ok')
        check('link/b/x.mp4', 'link')          # ancestor symlink: never descended
        check('a/f.mp4', 'link')               # leaf symlink
        check('A/b/x.mp4', 'alias')            # wrong case resolves on a case-insensitive volume; refused
        check('a/b/X.mp4', 'alias')
        check('a/b/y.mp4', 'missing')
        check('a/d/plain/x', 'notdir')
        check('a/b', 'notreg')
        check('a/b/x.mp4', 'device', dev + 1)  # another device: refused before any read
        # The stat mode reads nothing and still carries the tuple; the sha256 is empty.
        walk_ns['names'].clear(); reads.clear()
        status, size, digest, tup, sha = walk_ns['check']('a/b/x.mp4', rfd, dev, False)
        assert (status, size, digest, sha) == ('ok', 3, '', '') and tup[1] == 3, (status, size, digest, tup, sha)
        assert not reads, 'stat mode read content'
        print('ok walk stat mode')
        # A file whose ctime is this walker's own second is not ok: a same-second write could hide behind it.
        (root / 'a/now.mp4').write_bytes(b'abc')
        walk_ns['names'].clear()
        assert walk_ns['check']('a/now.mp4', rfd, dev, False)[0] == 'fresh', 'a fresh file passed'
        print('ok walk fresh')
        walk_ns['os'].read = real_read
        os.close(rfd)

HEAD = b''
def fake(stdout, code=0):
    v3verify.remote = lambda cmd, stdin=None: subprocess.CompletedProcess([], code, stdout, b'boom')

def st(n=3, tup=None):
    return TUPLE[:1] + [n] + TUPLE[2:] if tup is None else tup

def verify(name, manifest, stdout, want, code=0, raises=None, md5=True):
    fake(stdout, code)
    with tempfile.TemporaryDirectory() as d:
        m = Path(d, 'm.tsv'); m.write_text(manifest)
        sys.argv[1:] = [str(m), str(Path(d, 'out')), '--v3-uuid', 'U'] + (['--md5'] if md5 else [])
        try:
            v3verify.main(); rc = 0
        except SystemExit as e:
            rc = e.code
        except (AssertionError, ValueError) as e:
            assert raises and raises in str(e), (name, e)
            print('ok verify', name); return
        assert not raises, (name, 'did not raise')
        r = json.loads(Path(d, 'out', 'receipt.json').read_text())
        assert r['pass'] is want and rc == (0 if want else 1), (name, r)
        assert r['walk_format'] == 'stat-v3', r
    print('ok verify', name)

M = 'a/b/x.mp4\t3\t' + 'a' * 32 + '\n'
def line(s='ok', n=3, h='a' * 32, k='a/b/x.mp4', tup=None, sha='a' * 64):
    return (json.dumps([s, n, h, k, st(n, tup) if s == 'ok' else [], sha if s == 'ok' else '']) + '\n').encode()
verify('pass', M, line(), True)
verify('md5 differs', M, line(h='b' * 32), False)
verify('size differs', M, line(n=4), False)
verify('walker refused', M, line(s='link', n=0, h=''), False)
verify('fresh', M, line(s='fresh'), False)
verify('nonzero exit', M, line(), False, code=1, raises='remote walk failed')
verify('missing line', M, b'', False, raises='answered 0 lines')
verify('extra line', M, line() + line(), False, raises='answered 2 lines')
verify('other key', M, line(k='a/b/y.mp4'), False, raises='answered 1 lines')
verify('malformed', M, b'not json\n', False, raises='Expecting value')
verify('five fields', M, (json.dumps(['ok', 3, 'a' * 32, 'a/b/x.mp4', st()]) + '\n').encode(), False, raises='stat tuple')
verify('no tuple', M, (json.dumps(['ok', 3, 'a' * 32, 'a/b/x.mp4', [], 'a' * 64]) + '\n').encode(), False, raises='stat tuple')
verify('short tuple', M, line(tup=TUPLE[:5]), False, raises='stat tuple')
verify('no sha256', M, (json.dumps(['ok', 3, 'a' * 32, 'a/b/x.mp4', st(), '']) + '\n').encode(), False, raises='stat tuple')
verify('manifest clash', M + 'A/b/x.mp4\t3\t' + 'a' * 32 + '\n', line(k='A/b/x.mp4') + line(), False)
verify('no etag', 'a/b/x.mp4\t3\n', line(), False, raises='no single-part ETag')
verify('multipart etag', 'a/b/x.mp4\t3\t' + 'a' * 32 + '-2\n', line(), False, raises='no single-part ETag')
# The name+size receipt Deniz asked for: no --md5, no digests on the walk, the size and the tuple alone.
for bad in ('/abs', 'a/./b', 'a//b', 'a/../b', 'a/\x01', 'a/\u2028b', 'a/\x85b'):
    verify('unsafe ' + repr(bad), bad + '\t1\t' + 'a' * 32 + '\n', line(), False, raises='unsafe key')
verify('name-size pass', 'a/b/x.mp4\t3\n', (json.dumps(['ok', 3, '', 'a/b/x.mp4', st(), '']) + '\n').encode(), True, md5=False)
verify('name-size size differs', 'a/b/x.mp4\t4\n', (json.dumps(['ok', 3, '', 'a/b/x.mp4', st(), '']) + '\n').encode(), False, md5=False)
walker_tests()

def finalize_tests():
    """The copier's Durham finalizer: a complete part in this run's own part directory becomes the file; an existing
    file is never replaced, a link on the path refuses, and an interrupted earlier run's alias is never reopened."""
    import v3copy
    def finalize(root, parts, rows):
        out = subprocess.run([sys.executable, '-c', v3copy.FINALIZE, str(root), str(parts)], check=True, capture_output=True,
                             input=b''.join(('%s\t%d\t%s' % r).encode() + b'\0' for r in rows)).stdout
        return json.loads(out)
    with tempfile.TemporaryDirectory() as d:
        root, old, run = Path(d, 'stoarama'), Path(d, 'parts/ledger-1'), Path(d, 'parts/ledger-2')
        for p in (root / 'a', old, run, Path(d, 'outside')):
            p.mkdir(parents=True)
        (root / 'evil').symlink_to(Path(d, 'outside'))
        (root / 'a/sealed.mp4').write_bytes(b'old')
        # An interrupted finalize of ledger-1: the part was linked to the key and never unlinked.
        (root / 'a/prior.mp4').write_bytes(b'abc'); os.link(root / 'a/prior.mp4', old / '00000-00001.part')
        names = [v3copy.part_name(0, j) for j in range(6)]
        (run / names[0]).write_bytes(b'abc')
        (run / names[1]).write_bytes(b'new')
        (run / names[2]).write_bytes(b'ab')
        (run / names[4]).symlink_to(root / 'a/sealed.mp4')
        (run / names[5]).write_bytes(b'xyz')
        prior = v3copy.part_name(0, 1)
        (run / prior).unlink(); (run / prior).write_bytes(b'zzz')  # the rerun's stale-exclusion copy of a/prior.mp4
        rows = [('a/new.mp4', 3, names[0]), ('a/prior.mp4', 3, prior), ('a/short.mp4', 3, names[2]),
                ('a/gone.mp4', 3, names[3]), ('a/link.mp4', 3, names[4]), ('evil/x.mp4', 3, names[5])]
        got = finalize(root, run, rows)
        assert got == {'linked': 1, 'existed': 1, 'wrong_size': 2, 'missing': 1, 'unsafe_path': 1, 'link_error': 0}, got
        assert (root / 'a/new.mp4').read_bytes() == b'abc' and (root / 'a/sealed.mp4').read_bytes() == b'old'
        assert (root / 'a/prior.mp4').read_bytes() == b'abc' and (old / '00000-00001.part').read_bytes() == b'abc'
        assert not list(Path(d, 'outside').iterdir()), 'wrote through a link'
        assert not list(run.iterdir()), 'parts left behind'
        assert sorted(p.name for p in (root / 'a').iterdir()) == ['new.mp4', 'prior.mp4', 'sealed.mp4']
        assert v3copy.part_name(3, 7) == '00003-00007.part'
        for bad in ('x', '../ledger-1', 'ledger-1/../x', '/tmp/ledger-1'):
            try:
                v3copy.registry_ledger(bad)
                raise AssertionError('ledger outside the registry accepted: ' + bad)
            except SystemExit:
                pass
        assert v3copy.registry_ledger('ledger-4') == v3copy.REGISTRY / 'ledger-4'
    print('ok finalize')

finalize_tests()
