"""End to end: a page is published only when the NAS server serves every file, and its downloader fetches from the NAS."""
import functools
import gzip
import os
import shutil
import hashlib
import http.server
import json
import subprocess
import sys
import tempfile
import threading
import unittest
import urllib.parse
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[3] / 'clients' / 'nas-pull'))
import nas_page  # noqa: E402
import stoarama_pull as pull  # noqa: E402

GENERATION = 'a' * 32
FOLDER = '444_Europe_Czech_republic_Most_Public_square_089_Market_square'


def serve(handler):
    server = http.server.ThreadingHTTPServer(('127.0.0.1', 0), handler)
    threading.Thread(target=server.serve_forever, daemon=True).start()
    return server, 'http://127.0.0.1:%d' % server.server_address[1]


class NASPageTests(unittest.TestCase):
    def setUp(self):
        temp = tempfile.TemporaryDirectory()
        self.addCleanup(temp.cleanup)
        self.root = Path(temp.name)
        clips = self.root / 'clips'
        self.files, outputs, mapped = {}, [], []
        for n in (1, 2):
            body = (b'%d' % n) * (5000 + n)
            sha = hashlib.sha256(body).hexdigest()
            path = '%s/August/Saturday/444_Public_square_089_Market_square_2026_August_W2_Saturday_hour_0%d.mp4' % (FOLDER, n)
            nas = 'joined/444/August/08-Saturday/444_hour_0%d_080000-090000.mp4' % n
            (clips / nas).parent.mkdir(parents=True, exist_ok=True)
            (clips / nas).write_bytes(body)
            self.files[str(n)] = {'key': 'joined/x/objects/%s.mp4' % sha, 'path': path, 'sha256': sha, 'size_bytes': len(body), 'recording_id': 444, 'verified': True}
            outputs.append({'id': n, 'file_url': '/api/v1/global-street-scores-delivery/file/%d' % n, 'path': path, 'sha256': sha,
                            'size_bytes': len(body), 'available': True, 'recording_id': 444, 'local_date': '2026-08-08'})
            mapped.append({'path': path, 'sha256': sha, 'size_bytes': len(body), 'nas_paths': [nas]})
        self.registry = self.root / 'registry.json.gz'
        with gzip.open(self.registry, 'wt') as handle:
            json.dump({'generation': GENERATION, 'public_delivery': True, 'files': self.files}, handle)
        self.manifest = json.dumps({'schema': 2, 'collection': 'verified-assembled', 'recording_id': 444, 'generation': GENERATION,
                                    'period': ['2026-08-01', '2026-08-14'], 'outputs': outputs}).encode()
        manifest = self.manifest

        class Manifests(http.server.BaseHTTPRequestHandler):
            def log_message(self, *args):
                pass

            def do_GET(self):
                query = urllib.parse.parse_qs(urllib.parse.urlsplit(self.path).query)
                ok = query == {'path': ['/api/coverage-delivery/manifest?stream=444&scope=available'], 'generation': [GENERATION]}
                self.send_response(200 if ok else 404)
                self.send_header('Content-Length', str(len(manifest) if ok else 0))
                self.end_headers()
                if ok:
                    self.wfile.write(manifest)

        server, self.manifests_from = serve(Manifests)
        self.addCleanup(server.server_close)
        self.addCleanup(server.shutdown)
        self.delivery = pull.DeliveryState(clips)
        _, self.delivery.files, _ = pull.delivery_map(clips, {'generation': GENERATION, 'files': mapped})
        self.delivery.serve_until = pull.time.monotonic() + 600
        nas = pull.DeliveryServer(self.delivery, 0)
        threading.Thread(target=nas.serve_forever, daemon=True).start()
        self.addCleanup(nas.server_close)
        self.addCleanup(nas.shutdown)
        self.files_base = 'http://127.0.0.1:%d' % nas.server_address[1]

    def build(self, *extra):
        return nas_page.main(['--registry', str(self.registry), '--files-base', self.files_base, '--out', str(self.root / 'site'),
                              '--manifests-from', self.manifests_from, '--jobs', '4', *extra])

    def test_publishes_and_downloads_from_the_nas(self):
        self.assertEqual(self.build(), 0)
        site = self.root / 'site'
        self.assertEqual(sorted(p.name for p in site.iterdir()), ['download.py', 'files.tsv', 'index.html', 'manifests', 'summary.json'])
        self.assertEqual((site / 'manifests/444.json').read_bytes(), self.manifest)
        self.assertEqual((site / 'download.py').read_bytes(), nas_page.DOWNLOAD_SCRIPT.read_bytes())
        index = (site / 'index.html').read_text()
        self.assertIn('data-stream="444"', index)
        self.assertIn('"files_base": "%s"' % self.files_base, index)
        self.assertIn(hashlib.sha256(nas_page.DOWNLOAD_SCRIPT.read_bytes()).hexdigest(), index)
        self.assertEqual(len((site / 'files.tsv').read_text().splitlines()), 3)
        static, page = serve(functools.partial(http.server.SimpleHTTPRequestHandler, directory=str(site)))
        self.addCleanup(static.server_close)
        self.addCleanup(static.shutdown)
        destination = self.root / 'dataset'
        for _ in range(2):  # the second run finds every file already verified
            run = subprocess.run([sys.executable, str(site / 'download.py'), '--stream', '444', '--scope', 'available', '--jobs', '2',
                                  '--destination', str(destination), '--server', page, '--files-base', self.files_base],
                                 capture_output=True, text=True, timeout=60)
            self.assertEqual(run.returncode, 0, run.stdout + run.stderr)
            self.assertIn('2 outputs complete; 0 unavailable or failed', run.stdout)
        for entry in self.files.values():
            self.assertEqual(hashlib.sha256((destination / entry['path']).read_bytes()).hexdigest(), entry['sha256'])

    @unittest.skipUnless(shutil.which('node'), 'renders the page script with node')
    def test_the_pages_one_line_command_downloads_and_verifies(self):
        self.assertEqual(self.build(), 0)
        site = self.root / 'site'
        static, page = serve(functools.partial(http.server.SimpleHTTPRequestHandler, directory=str(site)))
        self.addCleanup(static.server_close)
        self.addCleanup(static.shutdown)
        render = r"""
const fs = require('fs'), html = fs.readFileSync(process.argv[1], 'utf8'), cells = [];
const data = html.match(/<script type="application\/json" id="delivery">([\s\S]*?)<\/script>/)[1];
const js = html.match(/<script>\n([\s\S]*?)<\/script>/)[1];
global.location = {href: process.argv[2] + '/index.html'};
global.navigator = {};
global.document = {getElementById: () => ({textContent: data}), createElement: () => ({}),
  querySelectorAll: () => [{dataset: {stream: '444'}, append: code => cells.push(code.textContent)}]};
eval(js);
process.stdout.write(cells[0]);
"""
        command = subprocess.run(['node', '-e', render, str(site / 'index.html'), page], capture_output=True, text=True, check=True).stdout
        self.assertTrue(command.startswith('python3 -I -c '), command)
        work = self.root / 'researcher'
        work.mkdir()
        env = dict(os.environ, PATH=os.path.dirname(sys.executable) + os.pathsep + os.environ['PATH'])
        run = subprocess.run(command, shell=True, cwd=work, env=env, capture_output=True, text=True, timeout=120)
        self.assertEqual(run.returncode, 0, run.stdout + run.stderr)
        for entry in self.files.values():
            self.assertEqual(hashlib.sha256((work / 'dataset' / entry['path']).read_bytes()).hexdigest(), entry['sha256'])
        self.assertEqual(sorted(p.name for p in work.iterdir()), ['dataset'])  # no temp file left or needed

    def test_refuses_to_publish_unless_every_file_is_served(self):
        missing = self.files['2']['path']
        self.delivery.files = {k: v for k, v in self.delivery.files.items() if k != missing}
        failures = self.root / 'failures.tsv'
        self.assertEqual(self.build('--failures', str(failures)), 1)
        self.assertFalse((self.root / 'site').exists())
        self.assertEqual(failures.read_text(), 'path\treason\n%s\tHTTP 404\n' % missing)
        self.assertEqual([p.name for p in self.root.iterdir() if p.name.startswith('.nas-page-')], [])

    def test_refuses_manifests_that_differ_from_the_registry(self):
        self.manifest = self.manifest.replace(self.files['1']['sha256'].encode(), b'0' * 64)
        with self.assertRaises(ValueError):
            nas_page.check_manifests(GENERATION, nas_page.load_registry(self.registry)[1], {444: self.manifest})
        with self.assertRaises(ValueError):
            nas_page.check_manifests(GENERATION, nas_page.load_registry(self.registry)[1], {})


if __name__ == '__main__':
    unittest.main()
