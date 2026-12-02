#!/usr/bin/env python3
"""Build the static GSS delivery page that downloads from the NAS (docs/NAS_DELIVERY_SERVE.md).

  nas_page.py --registry registry.json.gz --files-base https://FILES --out DIR

Reads a published generation's registry and each stream's published manifest
(from --manifests-from, pinned to that generation), checks that the manifests
list exactly the registry's files, then HEADs every served file at
FILES/v1/<sha256>/<delivery path>. The page is published only when every file
answers 200 with its exact size and its sha256 as ETag. Otherwise it prints
what is missing (and writes --failures, when given) and creates nothing.
DIR must not exist. It gets index.html, download.py, manifests/<stream>.json,
files.tsv and summary.json, all static: host the folder anywhere.
"""
import argparse
import gzip
import hashlib
import html
import json
import os
import re
import shutil
import sys
import tempfile
import urllib.error
import urllib.parse
import urllib.request
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path

DOWNLOAD_SCRIPT = Path(__file__).resolve().with_name('download_script.py')
USER_AGENT = 'Stoarama-Delivery/1.0 (+https://stoarama.com/global-street-scores-delivery)'
DATASET_API = '/api/v1/global-street-scores-delivery'
URL = re.compile(r'https?://[^/?#@]+(?:/[^?#]*)?')


class NoRedirects(urllib.request.HTTPRedirectHandler):
    def redirect_request(self, request, fp, code, msg, headers, newurl):
        raise urllib.error.HTTPError(request.full_url, code, 'redirect refused', headers, fp)


OPENER = urllib.request.build_opener(NoRedirects())


def load_registry(path):
    """(generation, {delivery path: file}) of a published registry."""
    opener = gzip.open if str(path).endswith('.gz') else open
    with opener(path, 'rt', encoding='utf-8') as handle:
        registry = json.load(handle)
    generation = registry['generation']
    if not re.fullmatch('[0-9a-f]{32}', generation) or registry.get('public_delivery') is not True:
        raise ValueError('not a published public generation')
    files = {}
    for entry in registry['files'].values():
        if entry['path'] in files:
            raise ValueError('duplicate delivery path ' + entry['path'])
        files[entry['path']] = {'path': entry['path'], 'sha256': entry['sha256'], 'size_bytes': entry['size_bytes'], 'recording_id': entry['recording_id']}
    return generation, files


def fetch_manifest(source, generation, stream):
    """The raw bytes of a stream's published available-scope manifest."""
    asset = '/api/coverage-delivery/manifest?stream=%d&scope=available' % stream
    url = source + DATASET_API + '/asset?path=' + urllib.parse.quote(asset, safe='') + '&generation=' + generation
    with OPENER.open(urllib.request.Request(url, headers={'User-Agent': USER_AGENT}), timeout=120) as response:
        return response.read()


def check_manifests(generation, files, manifests):
    """Every manifest is this generation's and lists, together, exactly the registry's files."""
    listed = {}
    for stream, raw in manifests.items():
        manifest = json.loads(raw)
        if manifest.get('generation') != generation or manifest.get('recording_id') != stream or manifest.get('schema') != 2:
            raise ValueError('manifest %d is not generation %s' % (stream, generation))
        for output in manifest['outputs']:
            entry = files.get(output['path'])
            if (output['path'] in listed or entry is None or output.get('available') is not True
                    or (output['sha256'], output['size_bytes'], stream) != (entry['sha256'], entry['size_bytes'], entry['recording_id'])):
                raise ValueError('manifest %d output differs from the registry: %s' % (stream, output['path']))
            listed[output['path']] = stream
    if listed.keys() != files.keys():
        raise ValueError('%d registry files are in no manifest' % len(files.keys() - listed.keys()))


def file_url(files_base, entry):
    return files_base + '/v1/' + entry['sha256'] + '/' + urllib.parse.quote(entry['path'])


def probe(files_base, entry):
    """None when the files host serves entry by name, exact size and sha256; else the reason."""
    request = urllib.request.Request(file_url(files_base, entry), method='HEAD', headers={'User-Agent': USER_AGENT})
    for attempt in range(3):
        try:
            with OPENER.open(request, timeout=60) as response:
                if response.status != 200:
                    return 'HTTP %d' % response.status
                if response.headers.get('Content-Length') != str(entry['size_bytes']):
                    return 'size %s' % response.headers.get('Content-Length')
                if response.headers.get('ETag') != '"%s"' % entry['sha256']:
                    return 'etag %s' % response.headers.get('ETag')
                return None
        except urllib.error.HTTPError as error:
            error.close()
            if error.code not in (429, 500, 502, 503, 504) or attempt == 2:
                return 'HTTP %d' % error.code
        except (urllib.error.URLError, TimeoutError, ConnectionError) as error:
            if attempt == 2:
                return 'unreachable (%s)' % error


def gate(files_base, files, jobs):
    """[(path, reason)] for every served file the files host does not serve exactly."""
    entries = sorted(files.values(), key=lambda e: e['path'])
    with ThreadPoolExecutor(max_workers=jobs) as pool:
        reasons = list(pool.map(lambda entry: probe(files_base, entry), entries))
    return [(entry['path'], reason) for entry, reason in zip(entries, reasons) if reason is not None]


PAGE = '''<!doctype html>
<html lang="en"><head><meta charset="utf-8"><meta name="viewport" content="width=device-width,initial-scale=1">
<title>Global Street Scores delivery</title>
<style>
:root{color-scheme:light dark;--fg:#1b1b1b;--muted:#5d5d5d;--bg:#fff;--line:#e2e2e2;--code:#f4f4f4}
@media (prefers-color-scheme:dark){:root{--fg:#ececec;--muted:#a3a3a3;--bg:#141414;--line:#2c2c2c;--code:#1f1f1f}}
body{margin:0;background:var(--bg);color:var(--fg);font:15px/1.5 system-ui,sans-serif}
main{max-width:1100px;margin:0 auto;padding:32px 16px}
h1{font-size:26px;margin:0 0 4px}p{color:var(--muted);margin:4px 0 16px}
table{width:100%%;border-collapse:collapse}th,td{text-align:left;padding:8px 6px;border-bottom:1px solid var(--line);vertical-align:top}
th{font-size:13px;color:var(--muted);font-weight:600}td.n{white-space:nowrap;font-variant-numeric:tabular-nums}
code{display:block;background:var(--code);padding:6px 8px;border-radius:6px;font-size:12px;word-break:break-all;max-height:4.5em;overflow:auto}
button{font:inherit;font-size:13px;padding:3px 10px;margin-top:4px;cursor:pointer}
</style></head><body><main>
<h1>Global Street Scores delivery</h1>
<p>%(files)s files, %(tb)s TB from %(streams)d streams. Generation <span>%(generation)s</span>. Each command downloads one stream into <b>./dataset</b>, verifies every file's size and SHA-256, and resumes when rerun. It needs Python 3.9 or newer. Every file is also listed in <a href="files.tsv">files.tsv</a> with its direct link.</p>
<table><thead><tr><th>Stream</th><th>Place</th><th>Files</th><th>Size</th><th>Download</th></tr></thead><tbody>
%(rows)s
</tbody></table></main>
<script type="application/json" id="delivery">%(data)s</script>
<script>
(()=>{'use strict';const d=JSON.parse(document.getElementById('delivery').textContent),base=new URL('.',location.href).href.replace(/\\/$/,''),quote=s=>"'"+s.replaceAll("'","'\\"'\\"'")+"'";
const command=id=>{const args=['--stream',String(id),'--scope','available','--jobs','4','--destination','./dataset','--server',base,'--files-base',d.files_base];
const code='import sys,urllib.request,hashlib,tempfile,subprocess,os\\nif sys.version_info < (3,9): raise SystemExit("Python 3.9+ required")\\nb=urllib.request.urlopen(urllib.request.Request('+JSON.stringify(base+'/download.py')+',headers={"User-Agent":'+JSON.stringify(d.user_agent)+'}),timeout=90).read(1048577)\\nif len(b)>1048576 or hashlib.sha256(b).hexdigest()!='+JSON.stringify(d.script_sha256)+': raise SystemExit("Download tool verification failed")\\nf=tempfile.NamedTemporaryFile(suffix=".py",delete=False); f.write(b); f.close()\\ntry:\\n subprocess.run([sys.executable,f.name]+'+JSON.stringify(args)+',check=True)\\nfinally:\\n os.unlink(f.name)';
return 'python3 -c '+quote('exec('+JSON.stringify(code)+')')};
for(const cell of document.querySelectorAll('[data-stream]')){const text=command(Number(cell.dataset.stream)),code=document.createElement('code'),copy=document.createElement('button');
code.textContent=text;copy.textContent='Copy';copy.onclick=()=>navigator.clipboard.writeText(text).then(()=>{copy.textContent='Copied';setTimeout(()=>copy.textContent='Copy',1500)});cell.append(code,copy)}})();
</script></body></html>
'''


def render_index(generation, files, files_base, script_sha256):
    streams = {}
    for entry in files.values():
        stream = streams.setdefault(entry['recording_id'], {'folder': entry['path'].split('/', 1)[0], 'files': 0, 'bytes': 0})
        stream['files'] += 1
        stream['bytes'] += entry['size_bytes']
    rows = '\n'.join(
        '<tr><td class="n">%d</td><td>%s</td><td class="n">%s</td><td class="n">%.1f GB</td><td data-stream="%d"></td></tr>' % (
            stream_id, html.escape(s['folder'].split('_', 1)[-1].replace('_', ' ')), format(s['files'], ','), s['bytes'] / 1e9, stream_id)
        for stream_id, s in sorted(streams.items()))
    data = json.dumps({'files_base': files_base, 'script_sha256': script_sha256, 'user_agent': USER_AGENT}).replace('<', '\\u003c')
    return PAGE % {'files': format(len(files), ','), 'tb': '%.2f' % (sum(e['size_bytes'] for e in files.values()) / 1e12),
                   'streams': len(streams), 'generation': generation, 'rows': rows, 'data': data}


def write_page(out, generation, files, files_base, manifests):
    script = DOWNLOAD_SCRIPT.read_bytes()
    script_sha256 = hashlib.sha256(script).hexdigest()
    staging = Path(tempfile.mkdtemp(prefix='.nas-page-', dir=out.parent))
    try:
        (staging / 'manifests').mkdir()
        for stream, raw in manifests.items():
            (staging / 'manifests' / ('%d.json' % stream)).write_bytes(raw)
        (staging / 'download.py').write_bytes(script)
        with open(staging / 'files.tsv', 'w', encoding='utf-8', newline='\n') as tsv:
            tsv.write('path\tsize_bytes\tsha256\turl\n')
            for entry in sorted(files.values(), key=lambda e: e['path']):
                tsv.write('%s\t%d\t%s\t%s\n' % (entry['path'], entry['size_bytes'], entry['sha256'], file_url(files_base, entry)))
        (staging / 'index.html').write_text(render_index(generation, files, files_base, script_sha256), encoding='utf-8')
        summary = {'generation': generation, 'files_base': files_base, 'files': len(files),
                   'bytes': sum(e['size_bytes'] for e in files.values()), 'streams': len(manifests),
                   'download_script_sha256': script_sha256, 'gate': 'every file served with exact size and sha256'}
        (staging / 'summary.json').write_text(json.dumps(summary, indent=2, sort_keys=True) + '\n', encoding='utf-8')
        os.chmod(staging, 0o755)
        os.rename(staging, out)
    except BaseException:
        shutil.rmtree(staging, ignore_errors=True)
        raise
    return summary


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument('--registry', required=True, type=Path, help='published registry.json or registry.json.gz')
    parser.add_argument('--files-base', required=True, help='NAS files host, e.g. https://d123.cloudfront.net')
    parser.add_argument('--out', required=True, type=Path, help='new folder for the page')
    parser.add_argument('--manifests-from', default='https://stoarama.com', help='origin serving the published manifests')
    parser.add_argument('--jobs', type=int, default=32, choices=range(1, 129), metavar='1-128', help='parallel HEAD checks')
    parser.add_argument('--failures', type=Path, help='write every gate failure to this TSV')
    args = parser.parse_args(argv)
    files_base, source = args.files_base.rstrip('/'), args.manifests_from.rstrip('/')
    if not URL.fullmatch(files_base) or not URL.fullmatch(source):
        parser.error('--files-base and --manifests-from must be http(s) URLs without credentials')
    if args.out.exists():
        parser.error('--out must not exist')
    generation, files = load_registry(args.registry)
    manifests = {stream: fetch_manifest(source, generation, stream) for stream in sorted({e['recording_id'] for e in files.values()})}
    check_manifests(generation, files, manifests)
    failures = gate(files_base, files, args.jobs)
    if failures:
        if args.failures:
            with open(args.failures, 'x', encoding='utf-8') as tsv:
                tsv.write('path\treason\n' + ''.join('%s\t%s\n' % failure for failure in failures))
        missing = sum(files[path]['size_bytes'] for path, _ in failures)
        print('Not published: %d of %d files (%.3f TB) are not served exactly from %s.' % (len(failures), len(files), missing / 1e12, files_base), file=sys.stderr)
        for path, reason in failures[:20]:
            print('  %s: %s' % (reason, path), file=sys.stderr)
        return 1
    print(json.dumps(write_page(args.out, generation, files, files_base, manifests), indent=2, sort_keys=True))
    return 0


if __name__ == '__main__':
    sys.exit(main())
