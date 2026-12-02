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
Exit 3 means the source object is absent or changed (deterministic); other
non-zero exits are transient.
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


class SourceGone(Exception):
    pass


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
            raise ValueError('body longer than declared')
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

    def head(self, key: str) -> dict | None:
        r = self.request('HEAD', key, headers={'x-amz-checksum-mode': 'ENABLED'})
        r.read()
        if r.status == 404:
            return None
        if r.status != 200:
            raise RuntimeError(f'HEAD {key}: HTTP {r.status}')
        return dict(size_bytes=int(r.getheader('content-length')), etag=r.getheader('etag', '').strip('"'),
                    checksum_sha256=r.getheader('x-amz-checksum-sha256'), metadata_sha256=r.getheader('x-amz-meta-sha256'))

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
        want = dict(size_bytes=size, etag=md5, checksum_sha256=base64.b64encode(bytes.fromhex(sha)).decode(),
                    metadata_sha256=sha)
        existing = self.head(key)
        created = existing is None
        if created:
            body = HashingReader(stream, size)
            r = self.request('PUT', key, headers=create_headers(key, size, sha, content_type), body=body, length=size)
            r.read()
            if (body.n, body.sha.hexdigest(), body.md5.hexdigest()) != (size, sha, md5):
                raise RuntimeError('streamed body differs from its declared identity')
            if r.status == 412:
                created = False
            elif r.status != 200:
                raise RuntimeError(f'PUT {key}: HTTP {r.status}')
            existing = self.head(key)
        if existing != want:
            raise SystemExit(f'{key}: stored identity {existing} differs from {want}')
        return dict(self.readback(key, size, sha, md5), created=created)

    def readback(self, key: str, size: int, sha: str, md5: str) -> dict:
        h = hashlib.sha256()
        n = 0

        def sink(b):
            nonlocal n
            h.update(b)
            n += len(b)
        self.get(key, md5, sink)
        if (n, h.hexdigest()) != (size, sha):
            raise RuntimeError(f'read-back of {key} refused: {n}/{size} B, SHA match {h.hexdigest() == sha}')
        head = self.head(key)
        return dict(key=key, size_bytes=n, sha256=sha, etag=head['etag'], checksum_sha256=head['checksum_sha256'],
                    metadata_sha256=head['metadata_sha256'], verified_by='Jelly HEAD + streamed full GET')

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
    if cmd == 'put':
        key, size, sha, md5, content_type = argv[1:]
        print(json.dumps(c.put_create_only(key, int(size), sha, md5, content_type, sys.stdin.buffer), sort_keys=True))
        return 0
    if cmd == 'head':
        print(json.dumps(c.head(staged_key(argv[1])), sort_keys=True))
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
