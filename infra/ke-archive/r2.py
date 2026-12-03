"""R2 access for the KE archive pipeline. Runs on Jelly, where the R2 credentials
already live; the worker sends and receives bytes over SSH only. Python 3.9, stdlib.

  get KEY ETAG          stream one exact object (If-Match) to stdout
  put KEY SIZE SHA256 MD5 CONTENT_TYPE
                        stdin -> one create-only PUT (If-None-Match: *, server-checked
                        x-amz-checksum-sha256), nothing lands on this disk; then HEAD and a
                        full streamed GET read-back. Prints the receipt as one JSON line.
  lineage               stdin: proof keys already known, one per line; prints one JSON line
                        {key, recording_id, clip_ids} for every other proof under PREFIX
  head KEY              the stored identity of one staged object as JSON (null when absent)
  presign               stdin: {"expires": S, "requests": [...]}; prints one JSON list of
                        {method, url, headers}, one per request, for a worker that holds no
                        credential. source: exact GET (If-Match). create: create-only PUT with
                        If-None-Match, length, type and SHA-256 signed. readback: exact GET of a
                        staged object. The URLs go to stdout only, never to argv, logs or files.

Writes go only under PREFIX and never replace an object. There is no delete.
Exit 3 means the source object is absent or changed (deterministic); exit 4
means a staged identity/guard contradiction (HALT); other non-zero exits are transient.
"""
from __future__ import annotations

import base64
import datetime
import hashlib
import hmac
import http.client
import json
import os
import re
import sys
import urllib.parse
import xml.etree.ElementTree as ET

PREFIX = 'joined/ke-no-clock-e5-20261130/'
OBJECT_KEY = re.compile(re.escape(PREFIX) + r'objects/([0-9a-f]{64})\.mp4')
PROOF_KEY = re.compile(re.escape(PREFIX) + r'proofs/[0-9a-f]{64}\.json')
PROBE_KEY = re.compile(re.escape(PREFIX) + r'guard-probe/([0-9a-f]{64})\.bin')  # tiny R2 guard checks
MAX_PUT = 5 * 1024 ** 3 - 5 * 1024 ** 2  # R2 single-PUT limit (4.995 GiB)
MAX_PRESIGN_S = 3600
BUCKET = 'stoarama'
UNSIGNED = 'UNSIGNED-PAYLOAD'
CHUNK = 1 << 20
EXIT_SOURCE = 3
EXIT_CONTRADICTION = 4


class SourceGone(Exception):
    pass


class StageContradiction(RuntimeError):
    """A staged object or create guard contradicted an exact identity, never a transport retry."""


def staged_identity(size: int, sha: str, md5: str) -> dict:
    return dict(size_bytes=size, etag=md5, checksum_sha256=base64.b64encode(bytes.fromhex(sha)).decode(),
                metadata_sha256=sha)


def require_identity(key: str, got: dict | None, want: dict) -> None:
    if got != want:
        # Report fixed field names, never arbitrary provider header contents.
        fields = [k for k, v in want.items() if got is None or got.get(k) != v]
        raise StageContradiction(f'{key}: stored identity differs ({", ".join(fields)})')


def quote(s: str, safe: str = '-_.~') -> str:
    return urllib.parse.quote(s, safe=safe)


def canonical_query(query: dict) -> str:
    return '&'.join(f'{quote(k)}={quote(v)}' for k, v in sorted(query.items()))


def signature(method: str, path: str, query: dict, headers: dict, payload: str, secret: str, region: str,
              amz: str) -> tuple:
    """(signed header names, SigV4 signature) of one canonical request."""
    names = sorted(headers)
    canonical = '\n'.join([method, path, canonical_query(query), ''.join(f'{k}:{headers[k]}\n' for k in names),
                           ';'.join(names), payload])
    scope = f'{amz[:8]}/{region}/s3/aws4_request'
    to_sign = '\n'.join(['AWS4-HMAC-SHA256', amz, scope, hashlib.sha256(canonical.encode()).hexdigest()])
    key = ('AWS4' + secret).encode()
    for part in (amz[:8], region, 's3', 'aws4_request'):
        key = hmac.new(key, part.encode(), hashlib.sha256).digest()
    return ';'.join(names), hmac.new(key, to_sign.encode(), hashlib.sha256).hexdigest()


def sign(method: str, host: str, path: str, query: dict, headers: dict, access: str, secret: str,
         region: str, now: datetime.datetime) -> dict:
    """AWS SigV4 header auth over every given header plus host and x-amz-date."""
    amz = now.strftime('%Y%m%dT%H%M%SZ')
    out = {k.lower(): str(v).strip() for k, v in headers.items()}
    out.update({'host': host, 'x-amz-date': amz})
    out.setdefault('x-amz-content-sha256', UNSIGNED)
    names, sig = signature(method, path, query, out, out['x-amz-content-sha256'], secret, region, amz)
    out['authorization'] = f'AWS4-HMAC-SHA256 Credential={access}/{amz[:8]}/{region}/s3/aws4_request, SignedHeaders={names}, Signature={sig}'
    return out


def presign(method: str, host: str, path: str, headers: dict, access: str, secret: str, region: str,
            now: datetime.datetime, expires: int) -> str:
    """AWS SigV4 query auth: the returned query signs host plus every given header, which the caller must send."""
    amz = now.strftime('%Y%m%dT%H%M%SZ')
    signed = {k.lower(): str(v).strip() for k, v in headers.items()}
    signed['host'] = host
    query = {'X-Amz-Algorithm': 'AWS4-HMAC-SHA256', 'X-Amz-Credential': f'{access}/{amz[:8]}/{region}/s3/aws4_request',
             'X-Amz-Date': amz, 'X-Amz-Expires': str(expires), 'X-Amz-SignedHeaders': ';'.join(sorted(signed))}
    _, sig = signature(method, path, query, signed, UNSIGNED, secret, region, amz)
    return canonical_query(query) + '&X-Amz-Signature=' + sig


def create_headers(key: str, size: int, sha: str, content_type: str) -> dict:
    """The signed headers of one create-only write; refuses any key or size this pipeline may not write."""
    if not (OBJECT_KEY.fullmatch(key) or PROOF_KEY.fullmatch(key) or PROBE_KEY.fullmatch(key)):
        raise SystemExit(f'refusing a write outside {PREFIX}: {key}')
    m = OBJECT_KEY.fullmatch(key) or PROBE_KEY.fullmatch(key)
    if m and m.group(1) != sha:
        raise SystemExit('object key does not name its SHA-256')
    if not 0 < size <= MAX_PUT:
        raise SystemExit(f'{key}: {size} B is outside one PUT (max {MAX_PUT})')
    return {'if-none-match': '*', 'content-type': content_type, 'content-length': str(size),
            'x-amz-checksum-sha256': base64.b64encode(bytes.fromhex(sha)).decode(), 'x-amz-meta-sha256': sha}


def staged_key(key: str) -> str:
    if not (OBJECT_KEY.fullmatch(key) or PROOF_KEY.fullmatch(key) or PROBE_KEY.fullmatch(key)):
        raise SystemExit(f'refusing a staged read outside {PREFIX}: {key}')
    return key


def capability(c, r: dict, expires: int) -> dict:
    """One presign request -> {method, url, headers}. Every write is create-only; every read names its ETag."""
    op = r['op']
    if op == 'source':
        if r['key'].startswith('joined/'):
            raise SystemExit(f'a source is a raw clip, not an output: {r["key"]}')
        return c.presigned('GET', r['key'], {'if-match': f'"{r["etag"]}"'}, expires)
    if op == 'create':
        return c.presigned('PUT', r['key'], create_headers(r['key'], r['size'], r['sha256'], r['content_type']), expires)
    if op == 'readback':
        return c.presigned('GET', staged_key(r['key']), {'if-match': f'"{r["etag"]}"'}, expires)
    raise SystemExit(f'unknown presign op {op}')


class HashingReader:
    """stdin for the PUT body: counts and hashes, refuses any length but the declared one."""

    def __init__(self, raw, size: int):
        self.raw, self.size, self.n = raw, size, 0
        self.sha, self.md5 = hashlib.sha256(), hashlib.md5()

    def read(self, n: int = CHUNK) -> bytes:
        b = self.raw.read(min(n, CHUNK))
        self.n += len(b)
        if self.n > self.size:
            raise StageContradiction('PUT stream longer than declared')
        if not b and self.n < self.size:
            raise ValueError('body shorter than declared')
        self.sha.update(b)
        self.md5.update(b)
        return b


class Client:
    def __init__(self, endpoint: str, access: str, secret: str, region: str = 'auto'):
        u = urllib.parse.urlsplit(endpoint)
        self.secure, self.host = u.scheme == 'https', u.netloc
        self.access, self.secret, self.region = access, secret, region

    @classmethod
    def from_env(cls):
        if os.environ['R2_BUCKET'] != BUCKET:
            raise SystemExit('wrong bucket')
        return cls(f'https://{os.environ["R2_ACCOUNT_ID"]}.r2.cloudflarestorage.com',
                   os.environ['R2_ACCESS_KEY_ID'], os.environ['R2_SECRET_ACCESS_KEY'])

    @staticmethod
    def path(key: str = '') -> str:
        return f'/{BUCKET}/{quote(key, safe="/-_.~")}' if key else f'/{BUCKET}'

    def presigned(self, method: str, key: str, headers: dict, expires: int) -> dict:
        """One capability for a credential-less worker: the URL plus the headers it must send."""
        if not 0 < expires <= MAX_PRESIGN_S:
            raise SystemExit(f'presign lifetime {expires}s is outside 1..{MAX_PRESIGN_S}')
        q = presign(method, self.host, self.path(key), headers, self.access, self.secret, self.region,
                    datetime.datetime.now(datetime.timezone.utc), expires)
        scheme = 'https' if self.secure else 'http'
        return dict(method=method, url=f'{scheme}://{self.host}{self.path(key)}?{q}', headers=headers)

    def request(self, method: str, key: str = '', query: dict = None, headers: dict = None, body=None,
                length: int = None) -> http.client.HTTPResponse:
        query = query or {}
        path = self.path(key)
        h = sign(method, self.host, path, query, headers or {}, self.access, self.secret, self.region,
                 datetime.datetime.now(datetime.timezone.utc))
        if length is not None:
            h['content-length'] = str(length)
        conn = (http.client.HTTPSConnection if self.secure else http.client.HTTPConnection)(self.host, timeout=120)
        target = path + ('?' + canonical_query(query) if query else '')
        conn.request(method, target, body=body, headers=h)
        return conn.getresponse()

    def staged_request(self, method: str, key: str, **kwargs) -> http.client.HTTPResponse:
        """One authenticated request: malformed HTTP is not a transport hiccup."""
        try:
            r = self.request(method, key, **kwargs)
        except OSError:  # includes RemoteDisconnected; keep transport failures transient
            raise
        except http.client.HTTPException:
            raise StageContradiction(f'{key}: malformed {method} response') from None
        if r.headers.defects:
            r.close()
            raise StageContradiction(f'{key}: malformed {method} headers')
        return r

    def head(self, key: str) -> dict | None:
        with self.staged_request('HEAD', key, headers={'x-amz-checksum-mode': 'ENABLED'}) as r:
            if r.status == 404:
                r.read()
                return None
            if r.status != 200:
                exc = StageContradiction if 200 <= r.status < 300 or r.status in (400, 403, 412) else RuntimeError
                raise exc(f'HEAD {key}: HTTP {r.status}')
            length, etag = r.getheader('Content-Length'), r.getheader('ETag')
            if (not re.fullmatch(r'[0-9]{1,16}', length or '') or
                    not re.fullmatch(r'"[0-9a-f]{32}"', etag or '') or
                    r.getheader('Transfer-Encoding') is not None or r.getheader('Content-Range') is not None):
                raise StageContradiction(f'{key}: malformed HEAD identity')
            r.read()
            return dict(size_bytes=int(length), etag=etag[1:-1],
                        checksum_sha256=r.getheader('x-amz-checksum-sha256'),
                        metadata_sha256=r.getheader('x-amz-meta-sha256'))

    def get(self, key: str, etag: str, sink) -> None:
        r = self.request('GET', key, headers={'if-match': f'"{etag}"'})
        if r.status in (404, 412):
            r.read()
            raise SourceGone(f'GET {key}: HTTP {r.status}')
        if r.status != 200 or r.getheader('etag', '').strip('"') != etag:
            raise RuntimeError(f'GET {key}: HTTP {r.status}')
        for b in iter(lambda: r.read(CHUNK), b''):
            sink(b)

    def put_create_only(self, key: str, size: int, sha: str, md5: str, content_type: str, stream) -> dict:
        """Create key from stream, or accept an existing key whose identity is exactly this one."""
        # Validate the create guard even if an existing key means no PUT is needed.
        try:
            headers = create_headers(key, size, sha, content_type)
            if not re.fullmatch(r'[0-9a-f]{64}', sha) or not re.fullmatch(r'[0-9a-f]{32}', md5):
                raise ValueError('invalid digest')
        except (SystemExit, ValueError):
            raise StageContradiction('invalid staged create guard') from None
        want = staged_identity(size, sha, md5)
        existing = self.head(key)
        created = existing is None
        if created:
            body = HashingReader(stream, size)
            try:
                with self.staged_request('PUT', key, headers=headers, body=body, length=size) as r:
                    status = r.status
                    if status in (400, 403, 404):
                        raise StageContradiction(f'PUT {key}: HTTP {status}')
                    r.read()
            finally:
                # A fully consumed wrong local stream is a contradiction even
                # if the connection then dropped before the PUT response.
                if body.n == size and (body.sha.hexdigest(), body.md5.hexdigest()) != (sha, md5):
                    raise StageContradiction(f'{key}: streamed PUT body differs from its declared identity')
            if body.n < size:
                raise RuntimeError(f'{key}: incomplete PUT stream {body.n}/{size} B')
            if status == 412:
                created = False
            elif status != 200:
                raise RuntimeError(f'PUT {key}: HTTP {status}')
            existing = self.head(key)
        require_identity(key, existing, want)
        return dict(self.readback(key, size, sha, md5), created=created)

    def readback(self, key: str, size: int, sha: str, md5: str) -> dict:
        """One exact conditional GET. A short body is transient; a contradiction is not."""
        h, n = hashlib.sha256(), 0
        want = staged_identity(size, sha, md5)
        with self.staged_request('GET', key, headers={'if-match': f'"{md5}"'}) as r:
            if r.status != 200:
                exc = RuntimeError if 500 <= r.status < 600 else StageContradiction
                raise exc(f'GET {key}: HTTP {r.status}')
            length = r.getheader('Content-Length')
            if (not re.fullmatch(r'[0-9]{1,16}', length or '') or int(length) != size or
                    r.getheader('ETag') != f'"{md5}"' or r.getheader('Transfer-Encoding') is not None or
                    r.getheader('Content-Range') is not None):
                raise StageContradiction(f'{key}: read-back response identity differs')
            # GET need not return these HEAD fields, but if it does they cannot contradict.
            for header, field in (('x-amz-checksum-sha256', 'checksum_sha256'), ('x-amz-meta-sha256', 'metadata_sha256')):
                value = r.getheader(header)
                if value is not None and value != want[field]:
                    raise StageContradiction(f'{key}: read-back {field} differs')
            for b in iter(lambda: r.read(CHUNK), b''):
                h.update(b)
                n += len(b)
                if n > size:
                    raise StageContradiction(f'{key}: read-back exceeds expected size ({n}/{size} B)')
        if n < size:
            raise RuntimeError(f'{key}: incomplete read-back {n}/{size} B')
        if h.hexdigest() != sha:
            raise StageContradiction(f'{key}: full read-back SHA-256 differs (got {h.hexdigest()}, expected {sha})')
        # The independent HEAD after the full GET must still agree on all fields.
        head = self.head(key)
        require_identity(key, head, want)
        return dict(key=key, sha256=sha, **head, verified_by='Jelly HEAD + streamed full GET')

    def list_keys(self, prefix: str) -> list:
        keys, token = [], None
        while True:
            q = {'list-type': '2', 'prefix': prefix}
            if token:
                q['continuation-token'] = token
            r = self.request('GET', query=q)
            body = r.read()
            if r.status != 200:
                raise RuntimeError(f'LIST {prefix}: HTTP {r.status}')
            root = ET.fromstring(body)
            ns = root.tag[:root.tag.index('}') + 1] if root.tag.startswith('{') else ''
            keys += [c.findtext(f'{ns}Key') for c in root.findall(f'{ns}Contents')]
            token = root.findtext(f'{ns}NextContinuationToken')
            if root.findtext(f'{ns}IsTruncated') != 'true':
                return keys

    def read_json(self, key: str):
        r = self.request('GET', key)
        body = r.read()
        if r.status != 200:
            raise RuntimeError(f'GET {key}: HTTP {r.status}')
        return json.loads(body)


def main(argv: list) -> int:
    c = Client.from_env()
    cmd = argv[0]
    if cmd == 'get':
        key, etag = argv[1:]
        try:
            c.get(key, etag, sys.stdout.buffer.write)
        except SourceGone as e:
            print(e, file=sys.stderr)
            return EXIT_SOURCE
        sys.stdout.buffer.flush()
        return 0
    if cmd in ('put', 'head'):
        try:
            if cmd == 'put':
                key, size, sha, md5, content_type = argv[1:]
                result = c.put_create_only(key, int(size), sha, md5, content_type, sys.stdin.buffer)
            else:
                result = c.head(staged_key(argv[1]))
        except StageContradiction as e:
            print(e, file=sys.stderr)
            return EXIT_CONTRADICTION
        print(json.dumps(result, sort_keys=True))
        return 0
    if cmd == 'presign':
        req = json.load(sys.stdin)
        print(json.dumps([capability(c, r, int(req['expires'])) for r in req['requests']]))
        return 0
    if cmd == 'lineage':
        known = set(sys.stdin.read().split())
        for key in c.list_keys(PREFIX + 'proofs/'):
            if key not in known:
                p = c.read_json(key)
                print(json.dumps(dict(key=key, recording_id=p['recording_id'],
                                      clip_ids=[x['clip_id'] for x in p['lineage']])), flush=True)
        return 0
    raise SystemExit(f'unknown command {cmd}')


if __name__ == '__main__':
    sys.exit(main(sys.argv[1:]))
