"""Exact, local-only repair reconstruction; only the reviewed Go CLI may fetch/PUT.

Run from Jelly without credential-bearing environment. The operator-provided
ctl wrapper loads existing Jelly credentials in the Go child only.
The original SQLite ledger is opened read-only; the receipt journal is separate.
"""
import argparse
import concurrent.futures
import csv
import hashlib
import json
import os
import re
from pathlib import Path
import shutil
import sqlite3
import subprocess
import tempfile
import threading
import time

import repair

PIN = '7b31227be66347e926ce3213c9c4d44b35cd6d803162330f6c10bd880d3496b0'
COUNT = 5037
HEADER = ('clip_id','original_key','original_size','original_sha256','repaired_key','repaired_size','repaired_sha256',
          'kind','new_repair_frames','new_repair_duration_us','new_repair_parser_commit')
FFMPEG = '/opt/homebrew/bin/ffmpeg'
FFPROBE = '/opt/homebrew/bin/ffprobe'
TOOL_SHA = {
    FFMPEG:'9f5ddd4f8b36eb07b0c5d60ab6ea1e618bedd70bc45feab82b4dc23be1596ad1',
    FFPROBE:'0ecd5e1affb1466b129b4f65bee261e9ab625c4d4a2e7c3e9089f63d44808605',
}
FLOOR = 5_000_000_000
# Go's three-attempt repair budget is 16 minutes plus a bounded final
# durable completion. The Python watchdog must not kill a budgeted child.
PUT_TIMEOUT_SECONDS = 18 * 60
PUT_ATTEMPT_LINE = re.compile(
    r"\d{4}/\d{2}/\d{2} \d{2}:\d{2}:\d{2} repair_put_attempt "
    r"intent_id=([1-9][0-9]*) attempt=([123]) class=(ok|timeout|connection_reset|http_412|http_5xx|http_4xx|other)"
)

VERIFY_ATTEMPT_LINE = re.compile(
    r"\d{4}/\d{2}/\d{2} \d{2}:\d{2}:\d{2} repair_verify_attempt "
    r"intent_id=([1-9][0-9]*) check=([1-9][0-9]*) attempt=([12345]) phase=(head|get) "
    r"class=(ok|absent|timeout|connection_reset|http_5xx|http_403|get_404|identity_changed|redirect|mismatch|other) "
    r"elapsed_ms=([0-9]+)"
)

def verification_attempts_from_stderr(stderr, put_attempts=()):
    if isinstance(stderr,bytes): stderr=stderr.decode('utf-8',errors='replace')
    attempts=[]
    for line in (stderr or '').splitlines():
        match=VERIFY_ATTEMPT_LINE.fullmatch(line)
        if not match:
            if re.match(r"^\d{4}/\d{2}/\d{2} \d{2}:\d{2}:\d{2} repair_verify_attempt ",line):
                raise RepairCommandError('verification_diagnostic_invalid',list(put_attempts),attempts)
            continue
        op,check,attempt,phase,kind,elapsed=match.groups()
        entry={"intent_id":int(op),"check":int(check),"attempt":int(attempt),
               "phase":phase,"class":kind,"elapsed_ms":int(elapsed)}
        if attempts:
            prev=attempts[-1]
            same=entry['check']==prev['check']
            valid=(entry['intent_id']==prev['intent_id'] and
                   ((same and (entry['attempt']==prev['attempt']+1 or
                               (entry['attempt']==prev['attempt'] and prev['phase']=='head' and phase=='get'))
                     and not (prev['phase']=='get' and phase=='head')) or
                    (entry['check']==prev['check']+1 and entry['attempt']==1 and phase=='head')))
        else:
            valid=entry['check']==1 and entry['attempt']==1 and phase=='head'
        if not valid: raise RepairCommandError('verification_diagnostic_sequence_invalid',list(put_attempts),attempts)
        attempts.append(entry)
    return attempts

def put_attempts_from_stderr(stderr):
    # The child may emit arbitrary provider diagnostics. Retain only the
    # pinned writer's fixed grammar; never emit raw stdout/stderr or URLs.
    if isinstance(stderr, bytes): stderr=stderr.decode('utf-8',errors='replace')
    attempts=[]
    for line in (stderr or '').splitlines():
        match=PUT_ATTEMPT_LINE.fullmatch(line)
        if match:
            op,attempt,kind=match.groups()
            entry={"intent_id":int(op),"attempt":int(attempt),"class":kind}
            if attempts and (entry['intent_id']!=attempts[-1]['intent_id'] or entry['attempt']!=attempts[-1]['attempt']+1):
                raise RepairCommandError('diagnostic_sequence_invalid',[])
            attempts.append(entry)
    return attempts

class RepairCommandError(RuntimeError):
    def __init__(self,failure_class,attempts,verification_attempts=None):
        super().__init__(failure_class)
        self.failure_class=failure_class
        self.attempts=attempts
        self.verification_attempts=verification_attempts if verification_attempts is not None else []


def sha_file(path):
    h=hashlib.sha256()
    with open(path,'rb') as f:
        for block in iter(lambda:f.read(1<<20),b''): h.update(block)
    return h.hexdigest()

def load_manifest(path, ledger):
    if sha_file(path)!=PIN:
        raise RuntimeError('manifest digest mismatch')
    with open(path,newline='') as f:
        r=csv.DictReader(f,delimiter='\t')
        if tuple(r.fieldnames)!=HEADER: raise RuntimeError('manifest header mismatch')
        rows=list(r)
    if len(rows)!=COUNT or len({x['clip_id'] for x in rows})!=COUNT:
        raise RuntimeError('manifest count mismatch')
    with sqlite3.connect(Path(ledger).resolve().as_uri()+'?mode=ro',uri=True) as db:
        db.execute('BEGIN')
        for row in rows:
            cid=int(row['clip_id'])
            result=db.execute('SELECT key,db_size,target_fps,status,orig_sha256,repaired_key,repaired_size,repaired_sha256 FROM clips WHERE clip_id=?',(cid,)).fetchone()
            if not result or result[0]!=row['original_key'] or result[1]!=int(row['original_size']):
                raise RuntimeError(f'clip {cid} historical identity mismatch')
            key,size,tfps,status,orig_sha,rep_key,rep_size,rep_sha=result
            if row['kind']=='historical_restore':
                if (status,orig_sha,rep_key,rep_size,rep_sha)!=('done',row['original_sha256'],row['repaired_key'],int(row['repaired_size']),row['repaired_sha256']):
                    raise RuntimeError(f'clip {cid} historical repair identity mismatch')
            elif row['kind']!='new_repair' or cid not in (767377,770514) or status!='failed':
                raise RuntimeError(f'clip {cid} unapproved new repair')
            row['target_fps']=str(tfps or '')
    return rows

def verified_receipts(path,rows):
    expected={int(x['clip_id']):x for x in rows}
    found=set()
    if not Path(path).exists(): return found
    with open(path) as f:
        for line in f:
            r=json.loads(line)
            cid=r['clip_id']
            x=expected.get(cid)
            if not x or cid in found or r.get('status')!='verified' or (r.get('bytes'),r.get('sha256'))!=(int(x['repaired_size']),x['repaired_sha256']):
                raise RuntimeError('nonverified or inconsistent receipt journal; human-reviewed reconciliation required')
            found.add(cid)
    return found

def journal(path,receipt):
    # Caller serializes appends. A failed/ambiguous receipt cannot be silently
    # skipped/requeued on resume.
    fd=os.open(path,os.O_WRONLY|os.O_CREAT|os.O_APPEND,0o600)
    with os.fdopen(fd,'a') as f:
        f.write(json.dumps(receipt,sort_keys=True)+'\n');f.flush();os.fsync(f.fileno())
    print(json.dumps(receipt,sort_keys=True),flush=True)

def ctl_run(ctl, command, cid, option, path):
    try:
        result=subprocess.run([ctl,command,'--manifest-sha256',PIN,'--clip-id',str(cid),option,str(path)],
                              capture_output=True,text=True,timeout=PUT_TIMEOUT_SECONDS if command=='put' else 300)
    except subprocess.TimeoutExpired as err:
        attempts=put_attempts_from_stderr(err.stderr) if command=='put' else []
        raise RepairCommandError('child_timeout',attempts,
                                 verification_attempts_from_stderr(err.stderr,attempts) if command=='put' else []) from None
    attempts=put_attempts_from_stderr(result.stderr) if command=='put' else []
    verifications=verification_attempts_from_stderr(result.stderr,attempts) if command=='put' else []
    if result.returncode!=0:
        # The bounded Go writer exhausted/refused its exact intent. Stop
        # dispatch, retaining only sanitized typed attempt classifications.
        raise RepairCommandError('child_exit',attempts,verifications)
    if command=='put' and not verifications:
        raise RepairCommandError('verification_diagnostic_missing',attempts)
    return result.stdout.strip(),attempts,verifications

def process(row,ctl,scratch,put_lock,stopped,receipt_path):
    cid=int(row['clip_id'])
    sz=int(row['original_size']);rsz=int(row['repaired_size'])
    start=time.monotonic()
    stage='fetch'
    put_attempts=[]
    verification_attempts=[]
    if stopped.is_set(): return
    try:
        if shutil.disk_usage(scratch).free < FLOOR+4*max(sz,rsz):
            raise RuntimeError('scratch floor')
        with tempfile.TemporaryDirectory(prefix=f'repair-{cid}-',dir=scratch) as tmp:
            raw=Path(tmp)/'original.mp4';h264=Path(tmp)/'stream.h264';rep=Path(tmp)/'repaired.mp4'
            ctl_run(ctl,'fetch',cid,'--output',raw)
            if raw.stat().st_size!=sz or sha_file(raw)!=row['original_sha256']:
                raise RuntimeError('original hash mismatch')
            stage='reconstruct'
            status,res,_=repair.reconstruct(str(raw),str(h264),str(rep),row['target_fps'],{})
            if status!='done' or res['orig_sha256']!=row['original_sha256'] or res['repaired_size']!=rsz or res['repaired_sha256']!=row['repaired_sha256']:
                raise RuntimeError('reconstruction identity mismatch')
            if row['kind']=='new_repair' and (res['frames']!=int(row['new_repair_frames']) or round(res['duration']*1_000_000)!=int(row['new_repair_duration_us'])):
                raise RuntimeError('new repair decode proof mismatch')
            # Serialize only admitted PUTs. Any failed PUT leaves no subsequent
            # dispatch even while other local transforms finish.
            with put_lock:
                if stopped.is_set(): return
                try:
                    stage='put'
                    out,put_attempts,verification_attempts=ctl_run(ctl,'put',cid,'--input',rep)
                    prefix=f'repair_verified clip_id={cid} bytes={rsz} sha256={row["repaired_sha256"]} created='
                    if out not in (prefix+'true',prefix+'false'):
                        raise RuntimeError('receipt mismatch')
                    journal(receipt_path,dict(clip_id=cid,status='verified',bytes=rsz,sha256=row['repaired_sha256'],created=out.endswith('true'),
                                              duration=res['duration'],frames=res['frames'],seconds=round(time.monotonic()-start,3),put_attempts=put_attempts,verification_attempts=verification_attempts))
                except Exception:
                    stopped.set()
                    raise
    except Exception as err:
        # PUT failure sets stop while still holding the dispatch lock.
        stopped.set()
        failure_class='local_or_verification'
        if isinstance(err,RepairCommandError):
            failure_class=err.failure_class
            put_attempts=err.attempts
            verification_attempts=err.verification_attempts
        with put_lock:
            journal(receipt_path,dict(clip_id=cid,status='failed_or_unverified',stage=stage,
                                      failure_class=failure_class,put_attempts=put_attempts,verification_attempts=verification_attempts))
        raise

def main():
    ap=argparse.ArgumentParser()
    ap.add_argument('--manifest',required=True);ap.add_argument('--ledger',required=True)
    ap.add_argument('--receipts',required=True);ap.add_argument('--ctl',required=True)
    ap.add_argument('--scratch',required=True);ap.add_argument('--workers',type=int,default=3)
    ap.add_argument('--limit',type=int,default=0);ap.add_argument('--execute',action='store_true')
    a=ap.parse_args()
    # Python is not a credential holder. Child wrapper loads credentials
    # independently on Jelly; never inherit a populated production env.
    if any(k=='DATABASE_URL' or k=='SERVICE_TOKEN' or k.startswith(('R2_','AWS_','PGPASSWORD','PGPASSFILE')) for k in os.environ):
        raise SystemExit('refusing credential-bearing Python environment')
    if not 1<=a.workers<=8 or a.limit<0: raise SystemExit('invalid bounded workers/limit')
    rows=load_manifest(a.manifest,a.ledger)
    done=verified_receipts(a.receipts,rows)
    todo=[r for r in rows if int(r['clip_id']) not in done]
    if a.limit: todo=todo[:a.limit]
    print(f'exact repair scope {len(rows)}, verified receipts {len(done)}, selected {len(todo)}',flush=True)
    if not a.execute: return
    for tool,want in TOOL_SHA.items():
        if sha_file(tool)!=want: raise SystemExit('reviewed FFmpeg toolchain mismatch')
    repair.FFMPEG=FFMPEG;repair.FFPROBE=FFPROBE
    scratch=Path(a.scratch).resolve()
    if not scratch.is_dir(): raise SystemExit('existing scratch directory required')
    if todo and shutil.disk_usage(scratch).free < FLOOR+a.workers*4*max(max(int(x['original_size']),int(x['repaired_size'])) for x in todo):
        raise SystemExit('insufficient bounded scratch headroom')
    lock=threading.Lock();stop=threading.Event()
    with concurrent.futures.ThreadPoolExecutor(max_workers=a.workers) as executor:
        pending=set();it=iter(todo)
        def submit():
            if stop.is_set():return
            try: row=next(it)
            except StopIteration:return
            pending.add(executor.submit(process,row,a.ctl,str(scratch),lock,stop,a.receipts))
        for _ in range(a.workers):submit()
        while pending:
            complete,pending=concurrent.futures.wait(pending,return_when=concurrent.futures.FIRST_COMPLETED)
            for job in complete:
                try:job.result()
                except Exception:stop.set()
                if not stop.is_set():submit()
    if stop.is_set():raise SystemExit('repair stopped; inspect isolated receipts and open intents')
    print('selected repairs verified; operator reconciliation/closure separate',flush=True)

if __name__=='__main__':main()
