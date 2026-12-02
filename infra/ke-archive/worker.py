#!/usr/bin/env python3
"""KE archive worker: builds and stages one unit holding no credential and no database access.

Runs on a droplet beside R2. Reads one JSON request on stdin, prints one JSON reply on stdout.

  build   {unit, sources: {clip_id: capability}}
          fetch every clip by its presigned exact GET (size and SHA-256 must equal the catalog),
          decide every seam with the pinned E5 chain, build and prove each multi-clip group.
          The unit's work dir stays for stage. Reply: {seams, groups, parts, tools}.
  decide  {clips, pairs, sources}   parity only: E5 on exactly these clip pairs, nothing built.
  stage   {unit_id, parts: [{file, size_bytes, sha256, create, readback}]}
          one create-only PUT per part, then a full streamed GET read-back.
  guard   {fresh_hex, fresh_create, fixed_hex, fixed_create, fixed_stale, fixed_readback, create_fixed}
          the R2 guard proof on 64-byte guard-probe/ objects only; see cmd_guard.
  clean   {unit_id}

A capability is {method, url, headers}, minted on Jelly. URLs arrive on stdin only and never
leave: replies carry fixed failure codes, never network exception text, and a reply that
still contains a URL or signature is replaced by the failure `url_leak`.
"""
from __future__ import annotations

import fcntl
import hashlib
import http.client
import json
import os
import platform
import re
import shutil
import subprocess
import sys
import time
import traceback
import urllib.parse
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent))
import e5  # noqa: E402
import pins  # noqa: E402
import proof  # noqa: E402

STATE = Path.home() / 'ke-archive'
WORK = STATE / 'work'
LOCKS = STATE / 'locks'
E5WIN = STATE / 'bin/e5win'
FETCH_WORKERS = 32  # a cold object streams at ~40 kB/s, so a unit's clips all fetch at once
FETCH_ATTEMPTS = 20  # R2 drops a cold read mid-body; each attempt resumes where the last stopped
CHUNK = 1 << 20
SIGNATURE = re.compile(r'X-Amz-[A-Za-z-]+=[^&\s"\']*')
# Failures that are a fact about the source, not the network: the unit gets a refused receipt.
SOURCE_REFUSALS = ('source_gone', 'source_identity')


class Failure(Exception):
    """A fixed failure code. It never carries a URL or network exception text."""

    def __init__(self, code: str, clip_id: int | None = None):
        super().__init__(code)
        self.code, self.clip_id = code, clip_id


def scrub(text: str, urls: list) -> str:
    for u in urls:
        text = text.replace(u, '<presigned>').replace(urllib.parse.urlsplit(u).query, '<presigned>')
    return SIGNATURE.sub('X-Amz-<redacted>', text)


def urls_in(value) -> list:
    if isinstance(value, dict):
        return [u for k, v in value.items() for u in ([v] if k == 'url' else urls_in(v))]
    if isinstance(value, list):
        return [u for v in value for u in urls_in(v)]
    return []


def file_identity(path) -> dict:
    sha, md5 = hashlib.sha256(), hashlib.md5()
    with open(path, 'rb') as f:
        for b in iter(lambda: f.read(CHUNK), b''):
            sha.update(b)
            md5.update(b)
    return dict(size_bytes=os.path.getsize(path), sha256=sha.hexdigest(), md5=md5.hexdigest())


def send(cap: dict, body=None, headers: dict | None = None, timeout: int = 300) -> http.client.HTTPResponse:
    """One request on a capability: exactly its method, URL and signed headers (or `headers` to probe)."""
    u = urllib.parse.urlsplit(cap['url'])
    conn = (http.client.HTTPSConnection if u.scheme == 'https' else http.client.HTTPConnection)(u.netloc, timeout=timeout)
    conn.request(cap['method'], f'{u.path}?{u.query}', body=body, headers=cap['headers'] if headers is None else headers)
    return conn.getresponse()


def status_of(cap: dict, body=None, headers: dict | None = None) -> int:
    try:
        r = send(cap, body, headers)
        r.read()
        return r.status
    except (OSError, http.client.HTTPException):
        raise Failure('network') from None


def chunks(r):
    """The body until EOF or until the connection drops; a short body is the caller's to resume."""
    try:
        yield from iter(lambda: r.read(CHUNK), b'')
    except (OSError, http.client.HTTPException):
        return


def fetch(cap: dict, clip: dict, path: str) -> None:
    """Exact source bytes, accepted only at the catalog size and SHA-256 of everything received.

    A cold R2 object streams at ~40 kB/s and R2 may close the connection mid-body (clip 722630:
    17.8 of 23.4 MB after 428 s, 20.4 MB after 109 s, then whole in 0.9 s), which http.client
    returns as a short body. Each attempt resumes with a Range from the byte reached, under the
    capability's If-Match, so the object cannot change between pieces. A body still short after
    FETCH_ATTEMPTS is source_network (transient); only the full length with another SHA-256 is
    source_identity."""
    h, n, size = hashlib.sha256(), 0, clip['size_bytes']
    with open(path, 'wb') as f:
        for _ in range(FETCH_ATTEMPTS):
            try:
                r = send(cap, headers=dict(cap['headers'], Range=f'bytes={n}-') if n else None)
            except (OSError, http.client.HTTPException):
                continue
            if r.status in (404, 412):
                raise Failure('source_gone', clip['clip_id'])
            if r.status != (206 if n else 200) or (n and not r.getheader('Content-Range', '').startswith(f'bytes {n}-')):
                raise Failure(f'source_http_{r.status}', clip['clip_id'])
            for b in chunks(r):
                if n + len(b) > size:
                    raise Failure('source_identity', clip['clip_id'])
                f.write(b)
                h.update(b)
                n += len(b)
            if n == size:
                break
    if n != size:
        raise Failure('source_network', clip['clip_id'])
    if h.hexdigest() != clip['sha256']:
        raise Failure('source_identity', clip['clip_id'])


def fetch_all(sources: dict, clips: list, work: Path) -> dict:
    paths = {c['clip_id']: str(work / f'{c["clip_id"]}.mp4') for c in clips}
    with ThreadPoolExecutor(FETCH_WORKERS) as pool:
        list(pool.map(lambda c: fetch(sources[str(c['clip_id'])], c, paths[c['clip_id']]), clips))
    return paths


def fresh(unit_id: str) -> Path:
    work = WORK / unit_id
    if work.exists():
        shutil.rmtree(work)
    work.mkdir(parents=True)
    return work


def sha256_of(path) -> str:
    return pins.sha256_file(shutil.which(path) or path)


def tools(cj) -> dict:
    version = subprocess.run([cj.FFMPEG, '-version'], capture_output=True, text=True).stdout.splitlines()[0]
    return dict(platform=f'{platform.system()}-{platform.machine()}', ffmpeg_version=version,
                ffmpeg_sha256=sha256_of(cj.FFMPEG), ffprobe_sha256=sha256_of(cj.FFPROBE),
                e5win_sha256=pins.sha256_file(E5WIN), e5_sha256=pins.sha256_file(e5.__file__), revision=(pins.ROOT / 'REVISION').read_text().strip())


def build_unit(cj, classifier, e5win: str, clips: list, paths: dict, work: str) -> tuple:
    """(seams, groups, [(group, part path, verification)], seconds by stage).

    E5 on every seam using every core, then each multi-clip group built and proved
    with one demux pass per file and exactly one full decode of the part.
    """
    started = time.monotonic()
    seams = e5.decide(cj, classifier, e5win, clips, paths)
    seconds = dict(e5=time.monotonic() - started, build=0.0, payload=0.0, decode=0.0)
    gs = e5.groups([c['clip_id'] for c in clips], seams)
    built = []
    for g in (g for g in gs if len(g) > 1):
        members = [dict(path=paths[i], media=cj.probe(paths[i])) for i in g]
        out = os.path.join(work, f'part-{g[0]}.mp4')
        t = time.monotonic()
        proof.concat(cj, [m['path'] for m in members], out, work)
        seconds['build'] += time.monotonic() - t
        v = proof.verify(cj, out, members)
        seconds['payload'] += v['seconds']['payload']
        seconds['decode'] += v['seconds']['decode']
        built.append((g, out, v))
    return seams, gs, built, {k: round(v, 1) for k, v in seconds.items()}


def loaded():
    cj, runner = pins.load()
    pins.check_e5win(E5WIN)
    return cj, e5.Classifier(runner)


def cmd_build(req: dict) -> dict:
    unit = req['unit']
    cj, classifier = loaded()
    work = fresh(unit['unit_id'])
    started = time.monotonic()
    paths = fetch_all(req['sources'], unit['clips'], work)
    fetched = time.monotonic() - started
    seams, gs, built, seconds = build_unit(cj, classifier, str(E5WIN), unit['clips'], paths, str(work))
    for p in paths.values():
        os.remove(p)  # sources are no longer needed; the parts stay for stage
    parts = [dict(members=g, verify=v, file=os.path.basename(out), **file_identity(out)) for g, out, v in built]
    return dict(seams=seams, groups=gs, parts=parts, tools=dict(tools(cj), cpus=os.cpu_count()),
                seconds=dict(seconds, fetch=round(fetched, 1)))


def cmd_decide(req: dict) -> dict:
    """Parity: the pinned E5 chain on exactly the given pairs, without the metadata gate."""
    cj, classifier = loaded()
    work = fresh(req['unit_id'])
    try:
        paths = fetch_all(req['sources'], req['clips'], work)
        by_id = {c['clip_id']: c for c in req['clips']}
        with ThreadPoolExecutor(os.cpu_count()) as pool:
            windows = list(pool.map(lambda p: e5.window(cj, str(E5WIN), paths[p[0]], paths[p[1]]), req['pairs']))
        out = []
        for (a, b), w in zip(req['pairs'], windows):
            if 'match' not in w:
                out.append(dict(prev_clip_id=a, next_clip_id=b, verdict=None, nominal_join=False, unavailable=True))
                continue
            d = classifier.decide(e5.classifier_row(by_id[a], by_id[b], dict(w['match'])))
            out.append(dict(prev_clip_id=a, next_clip_id=b, verdict=w['match'].get('verdict'),
                            nominal_join=bool(d.get('nomination')), frame_match=w['match']))
        return dict(decisions=out, tools=tools(cj))
    finally:
        shutil.rmtree(work)


def put(cap: dict, path: str, headers: dict | None = None) -> int:
    with open(path, 'rb') as f:
        return status_of(cap, f, headers)


def readback(cap: dict) -> dict:
    h, n = hashlib.sha256(), 0
    try:
        r = send(cap)
        if r.status != 200:
            r.read()
            raise Failure(f'readback_http_{r.status}')
        for b in iter(lambda: r.read(CHUNK), b''):
            h.update(b)
            n += len(b)
        return dict(size_bytes=n, sha256=h.hexdigest(), etag=(r.getheader('etag') or '').strip('"'))
    except (OSError, http.client.HTTPException):
        raise Failure('readback_network') from None


def cmd_guard(req: dict) -> dict:
    """The R2 guards, proved on 64-byte guard-probe objects only.

    A fresh probe key must refuse a body that differs from its signed checksum and a
    request missing its signed If-None-Match (both then absent, as Jelly's HEAD checks).
    The one fixed probe object, created once by the canary, must refuse a second create
    and a stale If-Match, and read back exactly.
    """
    fresh, fixed = bytes.fromhex(req['fresh_hex']), bytes.fromhex(req['fixed_hex'])
    wrong = bytearray(fresh)
    wrong[0] ^= 0xFF
    without = {k: v for k, v in req['fresh_create']['headers'].items() if k != 'if-none-match'}
    found = dict(probe_wrong_bytes=status_of(req['fresh_create'], bytes(wrong)),
                 missing_if_none_match=status_of(req['fresh_create'], fresh, without))
    if req['create_fixed']:
        found['create_fixed'] = status_of(req['fixed_create'], fixed)
    found.update(second_put=status_of(req['fixed_create'], fixed), stale_if_match=status_of(req['fixed_stale']))
    return dict(guards=found, readback=readback(req['fixed_readback']))


def cmd_stage(req: dict) -> dict:
    work = WORK / req['unit_id']
    out = []
    for p in req['parts']:
        path = str(work / p['file'])
        ident = file_identity(path)
        if (ident['size_bytes'], ident['sha256']) != (p['size_bytes'], p['sha256']):
            raise Failure('part_identity')
        status = put(p['create'], path)
        if status not in (200, 412):
            raise Failure(f'put_http_{status}')
        back = readback(p['readback'])
        if (back['size_bytes'], back['sha256']) != (p['size_bytes'], p['sha256']):
            raise Failure('readback_mismatch')
        out.append(dict(sha256=p['sha256'], created=status == 200, readback=back))
    return dict(staged=out)


def cmd_clean(req: dict) -> dict:
    work = WORK / req['unit_id']
    if work.exists():
        shutil.rmtree(work)
    return dict(cleaned=req['unit_id'])


COMMANDS = dict(build=cmd_build, decide=cmd_decide, stage=cmd_stage, guard=cmd_guard, clean=cmd_clean)


# The unit a command works on. One worker process per unit: a call whose ssh died can still be
# running, and a second call for its unit (a retry, or clean) must not share its scratch.
UNIT_OF = {'build': lambda r: r['unit']['unit_id'], 'decide': lambda r: r['unit_id'],
           'stage': lambda r: r['unit_id'], 'clean': lambda r: r['unit_id']}


def unit_lock(unit_id: str):
    LOCKS.mkdir(parents=True, exist_ok=True)
    f = open(LOCKS / f'{unit_id}.lock', 'w')
    try:
        fcntl.flock(f, fcntl.LOCK_EX | fcntl.LOCK_NB)
    except BlockingIOError:
        f.close()
        raise Failure('unit_busy') from None
    return f


def main(argv: list) -> int:
    req = json.load(sys.stdin)
    urls = urls_in(req)
    try:
        lock = unit_lock(UNIT_OF[argv[0]](req)) if argv[0] in UNIT_OF else None  # noqa: F841 (held until exit)
        reply = COMMANDS[argv[0]](req)
    except Failure as f:
        reply = dict(failure=f.code, clip_id=f.clip_id)
    except Exception:  # an unexpected crash: its trace, scrubbed
        reply = dict(failure='crash', detail=scrub(traceback.format_exc()[-1500:], urls))
    text = json.dumps(reply, sort_keys=True)
    if scrub(text, urls) != text:
        text = json.dumps(dict(failure='url_leak'))
    print(text)
    return 0


if __name__ == '__main__':
    sys.exit(main(sys.argv[1:]))
