"""Offline tests for v3walk (real temp tree on a case-insensitive local volume) and v3verify (fake Durham answers).
No V3 read or write. run: python3 test_v3verify.py"""
import hashlib, json, os, subprocess, sys, tempfile
from pathlib import Path

HERE = Path(__file__).parent
sys.argv += ['--v3-uuid', 'U']
walk_ns = {'__name__': 'v3walk'}
exec((HERE / 'v3walk.py').read_text(), walk_ns)
import v3verify

def walker_tests():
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
        def check(key, want, d=dev):
            walk_ns['names'].clear(); reads.clear()
            status, size, digest, = walk_ns['check'](key, rfd, d, True)
            assert status == want, (key, status, want)
            if status == 'ok':
                assert size == 3 and digest == hashlib.md5(b'abc').hexdigest()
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
        walk_ns['os'].read = real_read
        os.close(rfd)

HEAD = b''
def fake(stdout, code=0):
    v3verify.remote = lambda cmd, stdin=None: subprocess.CompletedProcess([], code, stdout, b'boom')

def verify(name, manifest, stdout, want, code=0, raises=None):
    fake(stdout, code)
    with tempfile.TemporaryDirectory() as d:
        m = Path(d, 'm.tsv'); m.write_text(manifest)
        sys.argv[1:] = [str(m), str(Path(d, 'out')), '--v3-uuid', 'U', '--md5']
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
    print('ok verify', name)

M = 'a/b/x.mp4\t3\t' + 'a' * 32 + '\n'
line = lambda s='ok', n=3, h='a' * 32, k='a/b/x.mp4': (json.dumps([s, n, h, k]) + '\n').encode()
verify('pass', M, line(), True)
verify('md5 differs', M, line(h='b' * 32), False)
verify('size differs', M, line(n=4), False)
verify('walker refused', M, line(s='link', n=0, h=''), False)
verify('nonzero exit', M, line(), False, code=1, raises='remote walk failed')
verify('missing line', M, b'', False, raises='answered 0 lines')
verify('extra line', M, line() + line(), False, raises='answered 2 lines')
verify('other key', M, line(k='a/b/y.mp4'), False, raises='answered 1 lines')
verify('malformed', M, b'not json\n', False, raises='Expecting value')
verify('manifest clash', M + 'A/b/x.mp4\t3\t' + 'a' * 32 + '\n', line(k='A/b/x.mp4') + line(), False)
verify('no etag', 'a/b/x.mp4\t3\n', line(), False, raises='no single-part ETag')
verify('multipart etag', 'a/b/x.mp4\t3\t' + 'a' * 32 + '-2\n', line(), False, raises='no single-part ETag')
for bad in ('/abs', 'a/./b', 'a//b', 'a/../b', 'a/\x01', 'a/\u2028b', 'a/\x85b'):
    verify('unsafe ' + repr(bad), bad + '\t1\t' + 'a' * 32 + '\n', line(), False, raises='unsafe key')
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
