#!/usr/bin/env python3
"""Jelly credential-side exec shim for the exact repair Go CLI only.

The reconstruction process never loads this config or receives its env.
No DSN, password, R2 token or signed URL is passed in argv or printed.
"""
import hashlib
import os
from pathlib import Path
import re
import sys
from urllib.parse import parse_qsl, unquote, urlsplit

def env_file(path):
    result={}
    for line in path.read_text().splitlines():
        key,sep,value=line.strip().removeprefix('export ').partition('=')
        if sep: result[key]=value.strip().strip('"\'')
    return result

def digest(path):
    h=hashlib.sha256()
    with open(path,'rb') as f:
        for block in iter(lambda:f.read(1<<20),b''):h.update(block)
    return h.hexdigest()

def credential_env(*,readonly=False,fleet=False):
    local=Path.home()/'Build/stoarama/local'
    pgfile=local/'recording-supervisor.env'
    if pgfile.stat().st_mode & 0o077:raise ValueError
    u=urlsplit(env_file(pgfile)['DATABASE_URL'])
    if u.scheme not in ('postgres','postgresql') or not u.hostname or not u.username or not u.password or not u.path[1:] or u.fragment:
        raise ValueError
    query=dict(parse_qsl(u.query,strict_parsing=True)) if u.query else {}
    if set(query)-{'sslmode','connect_timeout'}:raise ValueError
    r2file=local/'render.env'
    if r2file.stat().st_mode & 0o077:raise ValueError
    r2=env_file(r2file)
    if r2['R2_BUCKET']!='stoarama':raise ValueError
    allowed={'HOME','PATH','TMPDIR','LANG','LC_ALL','LC_CTYPE','TZ'}
    if fleet:allowed.update(('SSH_AUTH_SOCK','FFMPEG_BIN','FFPROBE_BIN'))
    env={k:v for k,v in os.environ.items() if k in allowed}
    env.update(PGHOST=u.hostname,PGPORT=str(u.port or 5432),PGUSER=unquote(u.username),
               PGPASSWORD=unquote(u.password),PGDATABASE=unquote(u.path[1:]),
               PGSSLMODE=query.get('sslmode','require'),PGCONNECT_TIMEOUT=query.get('connect_timeout','15'),
               PGOPTIONS='-c role=stoarama -c default_transaction_isolation=read\\ committed')
    if env['PGSSLMODE'] not in ('require','verify-ca','verify-full'):raise ValueError
    for name in ('R2_ACCOUNT_ID','R2_BUCKET','R2_REGION','R2_ACCESS_KEY_ID','R2_SECRET_ACCESS_KEY'):
        env[name]=r2[name]
    if r2.get('R2_ENDPOINT'):env['R2_ENDPOINT']=r2['R2_ENDPOINT']
    if readonly:env["PGOPTIONS"]+= " -c default_transaction_read_only=on"
    return env

def main():
    try:
        if len(sys.argv)<2 or sys.argv[1] not in ('scope','fetch','put','settle','close'):
            raise ValueError
        binary=Path(__file__).resolve().with_name('stoaramactl.bin')
        pin=os.environ['REPAIR_RECOVERY_BINARY_SHA256']
        if not re.fullmatch('[0-9a-f]{64}',pin) or digest(binary)!=pin:
            raise ValueError
        env=credential_env()
        if digest(binary)!=pin:raise ValueError
        os.execve(str(binary),[str(binary),'repair-recovery',*sys.argv[1:]],env)
    except Exception:
        raise SystemExit('exact repair CLI binding or credential configuration refused') from None

if __name__=='__main__':main()
