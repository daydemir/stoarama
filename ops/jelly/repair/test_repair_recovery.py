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
        def ctl(_,command,cid,option,path):
            calls.append(command)
            if command=='fetch':Path(path).write_bytes(b'original');return 'verified'
            self.assertEqual(Path(path).read_bytes(),b'repaired')
            return f'repair_verified clip_id=1 bytes=8 sha256={SHA(b"repaired")} created=true'
        with patch.object(rr,'FLOOR',0),patch.object(rr,'ctl_run',side_effect=ctl),patch.object(rr.repair,'reconstruct',side_effect=self.transform),patch.object(rr.repair,'presign',side_effect=AssertionError('legacy presign called')):
            rr.process(self.row,'fixture',str(self.root),self.lock,self.stop,self.receipts)
        self.assertEqual(calls,['fetch','put'])
        self.assertEqual(rr.verified_receipts(self.receipts,[self.row]),{1})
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
