#!/usr/bin/env python3
"""KE archive worker: builds and stages one unit holding no credential and no database access.

Runs on a droplet beside R2. Reads one JSON request on stdin, prints one JSON reply on stdout.

  build   {unit, sources: {clip_id: capability}}
          refuse (UNREGISTERED) unless this machine is a registered E5 instrument (instruments.py),
          fetch every clip by its presigned exact GET (size and SHA-256 must equal the catalog),
          decide every seam with the pinned E5 chain, build and prove each multi-clip group.
          The unit's work dir stays for stage. Reply: {seams, groups, parts, tools}.
  identify {}   this machine's E5 instrument fingerprint and the registered instrument it is, if any.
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

import base64
import datetime
import enum
import fcntl
import hashlib
import http.client
import json
import os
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
import instruments  # noqa: E402
import pins  # noqa: E402
import proof  # noqa: E402

STATE = Path.home() / 'ke-archive'
WORK = STATE / 'work'
LOCKS = STATE / 'locks'
E5WIN = STATE / 'bin/e5win'
FETCH_WORKERS = 32  # a cold object streams at ~40 kB/s, so a unit's clips all fetch at once
FETCH_ATTEMPTS = 20  # R2 drops a cold read mid-body; each attempt resumes where the last stopped
READBACK_ATTEMPTS = 3  # one PUT, strictly bounded retries of its exact conditional GET only
CHUNK = 1 << 20
SIGNATURE = re.compile(r'X-Amz-[A-Za-z-]+=[^&\s"\']*')
# Failures that are a fact about the source, not the network: the unit gets a refused receipt.
SOURCE_REFUSALS = ('source_gone', 'source_identity')
UNREGISTERED = 'unregistered_instrument'  # this machine is no registered E5 instrument: the run halts


class Failure(Exception):
    """A fixed failure code. It never carries a URL or network exception text."""

    def __init__(self, code: str, clip_id: int | None = None, readback: dict | None = None):
        super().__init__(code)
        self.code, self.clip_id, self.readback = code, clip_id, readback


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


class ReadKind(enum.Enum):
    SOURCE = 'source'
    READBACK = 'readback'


def safe_etag(value) -> str | None:
    """Only a literal single-part MD5 can enter a read-back diagnostic."""
    if value is None:
        return None
    match = re.fullmatch(r'"([a-f0-9]{32})"', value)
    return match[1] if match else 'invalid'


def content_length(value) -> int | None:
    # Never include an arbitrary provider header in a failure reply.
    return int(value) if value is not None and re.fullmatch(r'[0-9]{1,16}', value) else None


def readback_deadline(cap: dict) -> float:
    """Do not start another exact GET after the signed capability expires."""
    q = urllib.parse.parse_qs(urllib.parse.urlsplit(cap['url']).query)
    try:
        signed_at = datetime.datetime.strptime(q['X-Amz-Date'][0], '%Y%m%dT%H%M%SZ').replace(tzinfo=datetime.timezone.utc)
        seconds = int(q['X-Amz-Expires'][0])
        if not 0 < seconds <= 3600:
            raise ValueError()
    except (KeyError, ValueError, IndexError):
        raise Failure('readback_mismatch', readback=dict(reason='invalid_expiry', attempts=[])) from None
    return time.monotonic() + signed_at.timestamp() + seconds - time.time()


def exact_read(cap: dict, size: int, sha: str, sink, kind: ReadKind, attempts: int, *,
               etag: str = '', clip_id: int | None = None, deadline: float = float('inf')) -> tuple:
    """One streamed identity, with Range resumes under the same signed If-Match.

    Source reads retain the catalog refusal rules. A staged read-back may resume
    only a correctly declared response to the exact object; wrong identity,
    response shape or full-body SHA is a contradiction, never a retry.
    Diagnostics contain only fixed codes, numbers, safe ETags and hashes.
    """
    h, n, history = hashlib.sha256(), 0, []
    staged = kind is ReadKind.READBACK
    identity_headers = {'x-amz-checksum-sha256': base64.b64encode(bytes.fromhex(sha)).decode(),
                        'x-amz-meta-sha256': sha} if staged else {}
    for attempt in range(1, attempts + 1):
        if staged and time.monotonic() + 1 >= deadline:
            break
        received, response_hash = 0, hashlib.sha256()
        status = declared = response_etag = None

        def observation(code):
            return dict(attempt=attempt, status=status, declared_bytes=declared, response_etag=response_etag,
                        response_bytes=received, response_sha256=response_hash.hexdigest(), received_bytes=n,
                        received_sha256=h.hexdigest(), outcome=code)

        def fail(code, reason=None):
            if staged:
                info = dict(attempts=history + [observation(code)])
                if reason is not None:
                    info['reason'] = reason
                raise Failure(code, readback=info)
            raise Failure(code, clip_id)

        headers = dict(cap['headers'], Range=f'bytes={n}-') if n else None
        try:
            # Source retains its existing timeout/attempt budget. Staged reads
            # never start a new request beyond their own presign lifetime.
            r = (send(cap, headers=headers, timeout=min(300, max(1, deadline - time.monotonic())))
                 if staged else send(cap, headers=headers))
        except OSError:  # includes RemoteDisconnected, a dropped connection without response headers
            if staged:
                history.append(observation('readback_network'))
            continue
        except http.client.HTTPException:
            # Malformed status/header syntax is not a dropped well-formed response.
            # Source transport handling remains unchanged.
            if staged:
                fail('readback_mismatch', 'malformed_http_response')
            continue
        try:
            status = r.status
            if staged:
                declared = content_length(r.getheader('Content-Length'))
                response_etag = safe_etag(r.getheader('ETag'))
                if r.headers.defects:
                    fail('readback_mismatch', 'malformed_http_response')
            if not staged and status in (404, 412):
                fail('source_gone')
            want_status = 206 if n else 200
            want_range = f'bytes {n}-{size - 1}/{size}'
            if status != want_status:
                fail('readback_mismatch' if staged and status in (200, 206) else f'{kind.value}_http_{status}')
            if n:
                actual_range = r.getheader('Content-Range', '')
                if staged and actual_range != want_range:
                    fail('readback_mismatch')
                if not staged and not actual_range.startswith(f'bytes {n}-'):
                    fail(f'source_http_{status}')
            if staged and (declared != size - n or response_etag != etag or r.getheader('Transfer-Encoding') is not None
                           or (not n and r.getheader('Content-Range') is not None)):
                fail('readback_mismatch')
            # These object-level headers are optional; when returned they may
            # not contradict the exact object, including on a resumed GET.
            for header, expected in identity_headers.items():
                found = r.getheader(header)
                if found is not None and found != expected:
                    fail('readback_mismatch', f'{header}_contradiction')
            for block in chunks(r):
                if staged:
                    received += len(block)
                    response_hash.update(block)
                if n + len(block) > size:
                    fail('readback_mismatch' if staged else 'source_identity')
                sink(block)
                h.update(block)
                n += len(block)
                if staged and time.monotonic() >= deadline:
                    break
            if n == size:
                if h.hexdigest() != sha:
                    fail('readback_mismatch' if staged else 'source_identity')
                if staged and history:
                    history.append(observation('readback_verified'))
                return dict(size_bytes=n, sha256=h.hexdigest(), etag=etag), history
            if staged:
                history.append(observation('readback_incomplete'))
        finally:
            r.close()
    if staged:
        code = 'readback_incomplete' if any(a['outcome'] == 'readback_incomplete' for a in history) else 'readback_network'
        diagnostics = dict(attempts=history)
        if time.monotonic() + 1 >= deadline:
            diagnostics['reason'] = 'capability_expired'
        raise Failure(code, readback=diagnostics)
    raise Failure('source_network', clip_id)


def fetch(cap: dict, clip: dict, path: str) -> None:
    """Exact source bytes, accepted only at the catalog size and SHA-256."""
    with open(path, 'wb') as f:
        exact_read(cap, clip['size_bytes'], clip['sha256'], f.write, ReadKind.SOURCE, FETCH_ATTEMPTS,
                   clip_id=clip['clip_id'])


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


def tools(cj) -> dict:
    """The registered instrument deciding on this machine, checked at every unit start: its id, fingerprint, FFmpeg
    version and code revision. A machine that is no registered instrument decides nothing (unregistered_instrument)."""
    fp = instruments.fingerprint(cj.FFMPEG, cj.FFPROBE, E5WIN, e5.__file__)
    try:
        inst = instruments.identify(fp)
    except instruments.Unregistered:
        raise Failure(UNREGISTERED) from None
    version = subprocess.run([cj.FFMPEG, '-version'], capture_output=True, text=True).stdout.splitlines()[0]
    return dict(fp, instrument=inst.value, ffmpeg_version=version, revision=(pins.ROOT / 'REVISION').read_text().strip())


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
    """The pinned E5 chain; e5win and the tools are checked by tools(), as part of the instrument."""
    cj, runner = pins.load()
    return cj, e5.Classifier(runner)


def cmd_build(req: dict) -> dict:
    unit = req['unit']
    cj, classifier = loaded()
    identity = tools(cj)  # before anything is fetched
    work = fresh(unit['unit_id'])
    started = time.monotonic()
    paths = fetch_all(req['sources'], unit['clips'], work)
    fetched = time.monotonic() - started
    seams, gs, built, seconds = build_unit(cj, classifier, str(E5WIN), unit['clips'], paths, str(work))
    for p in paths.values():
        os.remove(p)  # sources are no longer needed; the parts stay for stage
    parts = [dict(members=g, verify=v, file=os.path.basename(out), **file_identity(out)) for g, out, v in built]
    return dict(seams=seams, groups=gs, parts=parts, tools=dict(identity, cpus=os.cpu_count()),
                seconds=dict(seconds, fetch=round(fetched, 1)))


def cmd_identify(req: dict) -> dict:
    """This machine's fingerprint and the registered instrument it is (None: it must not decide)."""
    cj, _ = pins.load()
    fp = instruments.fingerprint(cj.FFMPEG, cj.FFPROBE, E5WIN, e5.__file__)
    try:
        inst = instruments.identify(fp).value
    except instruments.Unregistered:
        inst = None
    return dict(fingerprint=fp, instrument=inst, revision=(pins.ROOT / 'REVISION').read_text().strip())


def put(cap: dict, path: str, headers: dict | None = None) -> int:
    with open(path, 'rb') as f:
        return status_of(cap, f, headers)


def readback(cap: dict, size: int, sha: str, etag: str, attempts: int) -> tuple:
    """Exact conditional read-back; resume only a correctly declared short body."""
    if cap['method'] != 'GET' or cap['headers'].get('if-match') != f'"{etag}"':
        raise Failure('readback_mismatch', readback=dict(reason='capability_identity', attempts=[]))
    return exact_read(cap, size, sha, lambda _: None, ReadKind.READBACK, attempts,
                      etag=etag, deadline=readback_deadline(cap))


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
    # A guard is a one-shot proof, never a resumed read.
    try:
        back, _ = readback(req['fixed_readback'], len(fixed), hashlib.sha256(fixed).hexdigest(),
                           hashlib.md5(fixed).hexdigest(), 1)
    except Failure as f:
        if f.readback is not None:
            f.readback['guard_statuses'] = found
        raise
    return dict(guards=found, readback=back)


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
        try:
            back, retries = readback(p['readback'], p['size_bytes'], p['sha256'], ident['md5'], READBACK_ATTEMPTS)
        except Failure as f:
            if f.readback is not None:
                f.readback['put_status'] = status
            raise
        staged = dict(sha256=p['sha256'], created=status == 200, readback=back)
        if retries:
            staged['readback_retries'] = dict(put_status=status, attempts=retries)
        out.append(staged)
    return dict(staged=out)


def cmd_clean(req: dict) -> dict:
    work = WORK / req['unit_id']
    if work.exists():
        shutil.rmtree(work)
    return dict(cleaned=req['unit_id'])


COMMANDS = dict(build=cmd_build, identify=cmd_identify, stage=cmd_stage, guard=cmd_guard, clean=cmd_clean)


# The unit a command works on. One worker process per unit: a call whose ssh died can still be
# running, and a second call for its unit (a retry, or clean) must not share its scratch.
UNIT_OF = {'build': lambda r: r['unit']['unit_id'],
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
        if f.readback is not None:
            reply['readback_failure'] = f.readback
    except Exception:  # an unexpected crash: its trace, scrubbed
        reply = dict(failure='crash', detail=scrub(traceback.format_exc()[-1500:], urls))
    text = json.dumps(reply, sort_keys=True)
    if scrub(text, urls) != text:
        text = json.dumps(dict(failure='url_leak'))
    print(text)
    return 0


if __name__ == '__main__':
    sys.exit(main(sys.argv[1:]))
