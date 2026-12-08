"""Offline tests for v3walk v5 (real temp tree on a local volume) and v3verify (fake Durham answers).
No V3 read or write. run: python3 test_v3verify.py"""
import datetime, hashlib, json, os, subprocess, sys, tempfile, time, threading, urllib.parse
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from unittest.mock import patch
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
        out = subprocess.run([sys.executable, '-c', v3copy.FINALIZE, parts.name], cwd=root.parent, check=True, capture_output=True,
                             input=b''.join(('%s\t%d\t%s' % r).encode() + b'\0' for r in rows)).stdout
        return json.loads(out)
    with tempfile.TemporaryDirectory() as d:
        root, old, run = Path(d, 'stoarama'), Path(d, '.ke-v3-parts/ledger-1'), Path(d, '.ke-v3-parts/ledger-2')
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

def copy_guard_tests():
    import v3copy
    from types import SimpleNamespace
    E1, E2 = 'a'*32, 'b'*32
    now = datetime.datetime(2026, 12, 8, tzinfo=datetime.timezone.utc)
    # No real credential: a changed ETag must change the signature, and the
    # header itself must be in the signed-headers list.
    with patch.object(v3copy, 'env', return_value={'R2_BUCKET': 'test', 'R2_ACCOUNT_ID': 'example',
                      'R2_ACCESS_KEY_ID': 'fake', 'R2_SECRET_ACCESS_KEY': 'fake'}):
        a = urllib.parse.parse_qs(urllib.parse.urlsplit(v3copy.presign('a/x', E1, now)).query)
        b = urllib.parse.parse_qs(urllib.parse.urlsplit(v3copy.presign('a/x', E2, now)).query)
        assert a['X-Amz-SignedHeaders'] == b['X-Amz-SignedHeaders'] == ['host;if-match']
        assert a['X-Amz-Signature'] != b['X-Amz-Signature']

    # Real curl parses the actual config: each conditional belongs only to
    # its own request, and an HTTP 412 makes the entire chunk nonzero.
    seen = []
    class R(BaseHTTPRequestHandler):
        def do_GET(self):
            etags = self.headers.get_all('If-Match')
            seen.append((self.path, etags))
            expected = {'/one': E1, '/two': E2}[self.path]
            if etags != ['"%s"' % expected]:
                self.send_response(412); self.end_headers()
                return
            self.send_response(200); self.send_header('Content-Length','3'); self.end_headers()
            self.wfile.write(b'abc')
        def log_message(self, *args):
            pass
    server = ThreadingHTTPServer(('127.0.0.1',0),R)
    t = threading.Thread(target=server.serve_forever, daemon=True); t.start()
    try:
        with tempfile.TemporaryDirectory() as d:
            with patch.object(v3copy,'presign',side_effect=lambda k,e,now: 'http://127.0.0.1:%d/%s' % (server.server_port,k)):
                def get(identities):
                    cfg = v3copy.curl_config(0,[('one',3),('two',3)],identities,now)
                    return subprocess.run(['curl','-q','--parallel','--parallel-max','32','--fail-early','--remove-on-error','-K','-'],
                                          input=cfg.encode(),capture_output=True,cwd=d,timeout=10)
                assert get({'one':E1,'two':E2}).returncode == 0
                assert sorted(seen) == [('/one',['"%s"' % E1]),('/two',['"%s"' % E2])]
                assert (Path(d)/'00000-00000.part').read_bytes() == b'abc'
                assert (Path(d)/'00000-00001.part').read_bytes() == b'abc'
                assert get({'one':E1,'two':E1}).returncode != 0
                assert get({'one':E2,'two':E2}).returncode != 0
    finally:
        server.shutdown(); server.server_close(); t.join()

    with tempfile.TemporaryDirectory() as d:
        p = Path(d)/'identity.tsv'
        p.write_text('one\t3\t'+E1+'\n')
        assert v3copy.source_identities(p,[[('one',3)]]) == ({'one':E1},hashlib.sha256(p.read_bytes()).hexdigest())
        for chunks in [[[('one',4)]], [[('missing',3)]]]:
            try:
                v3copy.source_identities(p,chunks)
                raise AssertionError('accepted missing or wrong size')
            except SystemExit:
                pass

    # Device confinement: simulate a mounted ancestor without mounting
    # anything. No link or mkdir may occur below that device.
    with tempfile.TemporaryDirectory() as d:
        root = Path(d)/'stoarama'
        run = Path(d)/'.ke-v3-parts'/'ledger-test'
        (root/'external').mkdir(parents=True); run.mkdir(parents=True)
        (run/'00000-00000.part').write_bytes(b'abc')
        injected = """
import os
from types import SimpleNamespace
real_open, real_fstat = os.open, os.fstat
external_fds = set()
def opened(path,*args,**kwargs):
    fd = real_open(path,*args,**kwargs)
    if path == 'external':
        external_fds.add(fd)
    return fd
def fstat(fd):
    st = real_fstat(fd)
    return SimpleNamespace(st_dev=st.st_dev+1) if fd in external_fds else st
os.open, os.fstat = opened, fstat
"""
        got = subprocess.run([sys.executable,'-c',injected+v3copy.FINALIZE,run.name],cwd=d,
            input=b'external/new/file\t3\t00000-00000.part\0',capture_output=True,check=True)
        assert json.loads(got.stdout)['unsafe_path']==1
        assert not (root/'external/new').exists()
        # Reject a mismatched private parts device before even reading a part.
        injected = injected.replace("path == 'external'","path == '.ke-v3-parts'")
        (run/'00000-00000.part').write_bytes(b'abc')
        bad = subprocess.run([sys.executable,'-c',injected+v3copy.FINALIZE,run.name],cwd=d,
            input=b'new/file\t3\t00000-00000.part\0',capture_output=True)
        assert bad.returncode != 0 and not (root/'new').exists()
        assert (run/'00000-00000.part').read_bytes()==b'abc'

    # Transport refusal skips the finalizer entirely; a zero-exit finalizer
    # that reports missing is nevertheless an incomplete chunk.
    for response in [
        [SimpleNamespace(returncode=22,stdout=b'',stderr=b'FAKE_SECRET_URL')],
        [SimpleNamespace(returncode=0,stdout=b'',stderr=b''),
         SimpleNamespace(returncode=0,stderr=b'',stdout=json.dumps(
             dict(linked=0,existed=0,wrong_size=0,missing=1,unsafe_path=0,link_error=0)).encode())]
    ]:
        with tempfile.TemporaryDirectory() as d:
            ledger=Path(d)/'ledger-test'; ledger.mkdir()
            with patch.object(v3copy,'presign',return_value='https://example.test/one'), \
                 patch.object(v3copy.subprocess,'run',side_effect=response) as send:
                assert not v3copy.run_chunk(0,[('one',3)],threading.Lock(),ledger,{'one':E1})
                assert send.call_count==len(response)
            assert not (ledger/'chunks.jsonl').exists()
            raw=(ledger/'failures.jsonl').read_text()
            assert not json.loads(raw)['complete'] and 'FAKE_SECRET_URL' not in raw
    assert '--remove-on-error' in v3copy.REMOTE
    print('ok conditional copy, device confinement, failed-chunk ledger')

copy_guard_tests()
