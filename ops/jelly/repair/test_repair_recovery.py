import hashlib
import json
from pathlib import Path
import sqlite3
import tempfile
import threading
import unittest
from unittest.mock import patch
import repair_recovery as rr
import repairctl
import os
import sys

SHA=lambda b:hashlib.sha256(b).hexdigest()

class ExactRepairRecoveryTests(unittest.TestCase):
    def setUp(self):
        self.tmp=tempfile.TemporaryDirectory()
        self.root=Path(self.tmp.name)
        self.receipts=self.root/'receipts.jsonl'
        self.row=dict(clip_id='1',original_key='original.mp4',original_size='8',original_sha256=SHA(b'original'),
                      repaired_key='repaired/original.mp4',repaired_size='8',repaired_sha256=SHA(b'repaired'),
                      kind='historical_restore',target_fps='30')
        self.lock=threading.Lock();self.stop=threading.Event()
    def tearDown(self):self.tmp.cleanup()
    def transform(self,raw,h264,rep,tfps,res):
        Path(rep).write_bytes(b'repaired')
        return 'done',dict(orig_sha256=SHA(b'original'),repaired_size=8,repaired_sha256=SHA(b'repaired'),duration=4,frames=120),None
    def test_exact_local_transform_only(self):
        calls=[]
        verifications=[{'intent_id':1,'check':1,'attempt':1,'phase':'head','class':'absent','elapsed_ms':2},
                       {'intent_id':1,'check':2,'attempt':1,'phase':'head','class':'ok','elapsed_ms':5},
                       {'intent_id':1,'check':2,'attempt':1,'phase':'get','class':'ok','elapsed_ms':9}]
        def ctl(_,command,cid,option,path):
            calls.append(command)
            if command=='fetch':Path(path).write_bytes(b'original');return 'verified'
            self.assertEqual(Path(path).read_bytes(),b'repaired')
            return f'repair_verified clip_id=1 bytes=8 sha256={SHA(b"repaired")} created=true',[{'intent_id':1,'attempt':1,'class':'ok'}],verifications
        with patch.object(rr,'FLOOR',0),patch.object(rr,'ctl_run',side_effect=ctl),patch.object(rr.repair,'reconstruct',side_effect=self.transform),patch.object(rr.repair,'presign',side_effect=AssertionError('legacy presign called')):
            rr.process(self.row,'fixture',str(self.root),self.lock,self.stop,self.receipts)
        self.assertEqual(calls,['fetch','put'])
        self.assertEqual(rr.verified_receipts(self.receipts,[self.row]),{1})
        receipt=json.loads(self.receipts.read_text())
        self.assertEqual(receipt['put_attempts'],[{'intent_id':1,'attempt':1,'class':'ok'}])
        self.assertEqual(receipt['verification_attempts'],verifications)
    def test_ambiguous_put_stops_dispatch(self):
        calls=[]
        def ctl(_,command,cid,option,path):
            calls.append(command)
            if command=='fetch':Path(path).write_bytes(b'original');return 'verified'
            raise RuntimeError('unknown PUT')
        with patch.object(rr,'FLOOR',0),patch.object(rr,'ctl_run',side_effect=ctl),patch.object(rr.repair,'reconstruct',side_effect=self.transform):
            with self.assertRaises(RuntimeError):rr.process(self.row,'fixture',str(self.root),self.lock,self.stop,self.receipts)
            rr.process(self.row,'fixture',str(self.root),self.lock,self.stop,self.receipts)
        self.assertTrue(self.stop.is_set())
        self.assertEqual(calls,['fetch','put'])
        with self.assertRaises(RuntimeError):rr.verified_receipts(self.receipts,[self.row])
    def test_bad_reconstruction_never_put(self):
        self.row['repaired_sha256']=SHA(b'different')
        calls=[]
        def ctl(_,command,cid,option,path):
            calls.append(command);Path(path).write_bytes(b'original');return 'verified'
        with patch.object(rr,'FLOOR',0),patch.object(rr,'ctl_run',side_effect=ctl),patch.object(rr.repair,'reconstruct',side_effect=self.transform):
            with self.assertRaises(RuntimeError):rr.process(self.row,'fixture',str(self.root),self.lock,self.stop,self.receipts)
        self.assertEqual(calls,['fetch'])
        self.assertTrue(self.stop.is_set())


class RepairDiagnosticTests(unittest.TestCase):
    def test_sanitized_attempt_classes_only(self):
        stderr="arbitrary provider error with secret fixture\n"
        stderr+="2026/12/03 17:00:00 repair_put_attempt intent_id=42 attempt=2 class=timeout\n"
        stderr+="2026/12/03 17:00:02 repair_put_attempt intent_id=42 attempt=3 class=http_412\n"
        self.assertEqual(rr.put_attempts_from_stderr(stderr),[
            {'intent_id':42,'attempt':2,'class':'timeout'},
            {'intent_id':42,'attempt':3,'class':'http_412'}])
        self.assertEqual(rr.put_attempts_from_stderr("2026/12/03 17:00:00 repair_put_attempt intent_id=42 attempt=4 class=http_5xx"),[])
        with self.assertRaises(rr.RepairCommandError):
            rr.put_attempts_from_stderr(stderr+"2026/12/03 17:00:04 repair_put_attempt intent_id=43 attempt=3 class=ok")

    def test_verification_diagnostics_are_typed_and_ordered(self):
        stderr="untrusted provider stderr secret fixture\n"
        stderr+="2026/12/03 19:00:00 repair_verify_attempt intent_id=42 check=1 attempt=1 phase=head class=ok elapsed_ms=12\n"
        stderr+="2026/12/03 19:00:01 repair_verify_attempt intent_id=42 check=1 attempt=1 phase=get class=timeout elapsed_ms=90\n"
        stderr+="2026/12/03 19:00:02 repair_verify_attempt intent_id=42 check=1 attempt=2 phase=get class=ok elapsed_ms=4\n"
        v=rr.verification_attempts_from_stderr(stderr)
        self.assertEqual([(x['phase'],x['class'],x['elapsed_ms']) for x in v],[('head','ok',12),('get','timeout',90),('get','ok',4)])
        with self.assertRaises(rr.RepairCommandError):
            rr.verification_attempts_from_stderr(stderr+"2026/12/03 19:00:03 repair_verify_attempt intent_id=42 check=1 attempt=3 phase=head class=absent elapsed_ms=1")
        result=__import__('subprocess').CompletedProcess(['fixture'],1,'untrusted output',stderr)
        with patch.object(rr.subprocess,'run',return_value=result):
            with self.assertRaises(rr.RepairCommandError) as raised:
                rr.ctl_run('fixture','put',42,'--input','file')
        self.assertEqual(raised.exception.verification_attempts,v)

    def test_malformed_or_missing_verification_retains_put_history(self):
        import subprocess
        put="2026/12/03 19:00:00 repair_put_attempt intent_id=42 attempt=1 class=ok\n"
        for diag in ("", "2026/12/03 19:00:01 repair_verify_attempt intent_id=42 check=1 attempt=1 phase=get class=bad elapsed_ms=0"):
            with patch.object(rr.subprocess,'run',return_value=subprocess.CompletedProcess(['fixture'],0,'fixture',put+diag)):
                with self.assertRaises(rr.RepairCommandError) as raised:
                    rr.ctl_run('fixture','put',42,'--input','file')
            self.assertEqual(raised.exception.attempts,[{'intent_id':42,'attempt':1,'class':'ok'}])

    def test_five_verification_attempts_not_six(self):
        prefix="2026/12/03 19:00:00 repair_verify_attempt intent_id=42 check=1 "
        stderr=prefix+"attempt=1 phase=head class=ok elapsed_ms=1\n"
        stderr+="".join(prefix+f"attempt={i} phase=get class=timeout elapsed_ms=20000\n" for i in range(1,5))
        stderr+=prefix+"attempt=5 phase=get class=ok elapsed_ms=8"
        attempts=rr.verification_attempts_from_stderr(stderr)
        self.assertEqual([a['attempt'] for a in attempts],[1,1,2,3,4,5])
        with self.assertRaises(rr.RepairCommandError):
            rr.verification_attempts_from_stderr(stderr+"\n"+prefix+"attempt=6 phase=get class=ok elapsed_ms=1")

    def test_child_timeout_above_go_budget(self):
        import subprocess
        self.assertGreater(rr.PUT_TIMEOUT_SECONDS,17*60)
        stderr=b"2026/12/03 17:00:00 repair_put_attempt intent_id=42 attempt=1 class=connection_reset\n"
        with patch.object(rr.subprocess,'run',side_effect=subprocess.TimeoutExpired('fixture',rr.PUT_TIMEOUT_SECONDS,stderr=stderr)) as run:
            with self.assertRaises(rr.RepairCommandError) as raised:
                rr.ctl_run('fixture','put',42,'--input','file')
        self.assertEqual(run.call_args.kwargs['timeout'],rr.PUT_TIMEOUT_SECONDS)
        self.assertEqual(raised.exception.failure_class,'child_timeout')
        self.assertEqual(raised.exception.attempts,[{'intent_id':42,'attempt':1,'class':'connection_reset'}])

    def test_nonzero_retains_only_fixed_codes(self):
        import subprocess
        result=subprocess.CompletedProcess(['fixture'],1,'untrusted output',
            "secret fixture\n2026/12/03 17:00:00 repair_put_attempt intent_id=42 attempt=1 class=http_5xx\n")
        with patch.object(rr.subprocess,'run',return_value=result):
            with self.assertRaises(rr.RepairCommandError) as raised:
                rr.ctl_run('fixture','put',42,'--input','file')
        self.assertEqual(raised.exception.failure_class,'child_exit')
        self.assertEqual(raised.exception.attempts,[{'intent_id':42,'attempt':1,'class':'http_5xx'}])

class CredentialShimTests(unittest.TestCase):
    def test_only_pg_env_go_child(self):
        with tempfile.TemporaryDirectory() as tmp:
            root=Path(tmp).resolve();local=root/'Build/stoarama/local';local.mkdir(parents=True)
            pg=local/'recording-supervisor.env'
            pg.write_text('DATABASE_URL=postgres://fixture:synthetic@localhost/stoarama?sslmode=require\n')
            pg.chmod(0o600)
            r2file=local/'render.env';r2file.write_text('R2_ACCOUNT_ID=fixture\nR2_BUCKET=stoarama\nR2_REGION=auto\nR2_ACCESS_KEY_ID=synthetic\nR2_SECRET_ACCESS_KEY=synthetic\n')
            r2file.chmod(0o600)
            script=root/'repairctl.py';binary=root/'stoaramactl.bin';binary.write_bytes(b'fixture')
            calls=[]
            def receive(path,args,env):calls.append((path,args,env))
            with patch.object(repairctl,'__file__',str(script)),patch.object(repairctl.Path,'home',return_value=root),patch.dict(os.environ,{'REPAIR_RECOVERY_BINARY_SHA256':SHA(b'fixture')},clear=True),patch.object(sys,'argv',['repairctl.py','fetch','--clip-id','1']),patch.object(repairctl.os,'execve',side_effect=receive):
                repairctl.main()
            self.assertEqual(len(calls),1)
            _,args,env=calls[0]
            self.assertEqual(args,[str(binary),'repair-recovery','fetch','--clip-id','1'])
            self.assertNotIn('DATABASE_URL',env)
            self.assertEqual(env['PGSSLMODE'],'require');self.assertEqual(env['PGDATABASE'],'stoarama')
            self.assertEqual(env['PGPASSWORD'],'synthetic')
            self.assertNotIn('synthetic',' '.join(args))

if __name__=='__main__':unittest.main()
