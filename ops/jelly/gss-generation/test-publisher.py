#!/opt/homebrew/bin/python3
import gzip
import hashlib
import importlib.util
import json
from pathlib import Path
import tempfile
import shutil
import sys
from contextlib import ExitStack
import unittest
from unittest.mock import patch

spec=importlib.util.spec_from_file_location("publisher",Path(__file__).with_name("publish-job.py"))
pub=importlib.util.module_from_spec(spec); spec.loader.exec_module(pub)

def sha_file(path):
    # Python 3.9 (CI's compatibility job) has no hashlib.file_digest.
    h=hashlib.sha256()
    with Path(path).open("rb") as f:
        for chunk in iter(lambda: f.read(1<<20), b""):
            h.update(chunk)
    return h.hexdigest()

class Cycle(unittest.TestCase):
    def setUp(self):
        tmp=tempfile.TemporaryDirectory(); self.addCleanup(tmp.cleanup)
        root=Path(tmp.name).resolve(); self.build=root/"candidates"/"unit"; gen_dir=self.build/"generation"; gen_dir.mkdir(parents=True)
        self.patches=[]
        def use(name,value):
            ctx=patch.object(pub,name,value);ctx.start();self.addCleanup(ctx.stop)
        use("BASE",root)
        self.gen="3"*32
        self.item=lambda key, name: {"key":key,"sha256":key*64,"size_bytes":1,"recording_id":419,"path":name}
        self.old={"generation":pub.PARENT,"files":{"1":self.item("a","rec/hour_01_part_01.mp4"),
                "2":self.item("b","rec/hour_01_part_02.mp4"),"3":self.item("c","rec/hour_02_part_01.mp4")}}
        self.row={"served_inputs":["1","2"],"output":self.item("d","rec/hour_01.mp4")}
        self.new={"generation":self.gen,"parent_generation":pub.PARENT,"files":{"4":self.row["output"],"3":self.old["files"]["3"]}}
        self.file=gen_dir/"registry.json.gz"
        (gen_dir/"summary.json").write_text(json.dumps({"parent_generation":pub.PARENT,"generation":self.gen}))
        # The staged build must carry the reviewed ledger, byte for byte: the
        # fixture writes it and the digest is taken from those exact bytes.
        self.ledger=gen_dir/"best14-days.tsv"
        self.ledger.write_bytes(b"reviewed Best-14 days\n")
        self.ledger_sha=sha_file(self.ledger)
        use("LEDGER_SHA",self.ledger_sha)
        use("preflight",lambda:(self.old,self.pin()))
        use("eligible_files",lambda:[self.row])
        use("sql_bool",lambda query:True)
    def pin(self, served=None):
        return {"generation":pub.PARENT,"guard":True,"served_ledger_sha256":served or self.ledger_sha}
    def request(self):
        self.file.write_bytes(gzip.compress(json.dumps(self.new).encode()))
        return pub.bound_request(self.build,sha_file(self.file))
    def test_eligible(self):self.assertEqual(pub.check_candidate(self.request()),1)
    def test_wrong_served_ledger(self):
        with patch.object(pub,"preflight",lambda:(self.old,self.pin("0"*64))), \
             self.assertRaisesRegex(ValueError,"not the reviewed digest"):
            pub.check_candidate(self.request())
    def test_candidate_build_without_ledger(self):
        self.ledger.unlink()
        with self.assertRaisesRegex(ValueError,"no generation/best14-days.tsv"):
            pub.check_candidate(self.request())
    def test_candidate_build_with_other_ledger(self):
        # LEDGER_SHA stays the reviewed digest; the build carries other bytes.
        self.ledger.write_bytes(b"the freeze copy\n")
        with self.assertRaisesRegex(ValueError,"different Best-14 ledger"):
            pub.check_candidate(self.request())
    def test_missing_parent_readiness(self):
        with patch.object(pub,"sql_bool",return_value=False), \
             self.assertRaisesRegex(ValueError,"rollback generation must be ready"):
            pub.check_candidate(self.request())
    def test_omitted_member(self):
        self.new["files"]["1"]=self.old["files"]["1"]
        with self.assertRaisesRegex(ValueError,"removed input set"):pub.check_candidate(self.request())
    def test_veto(self):
        with patch.object(pub,"eligible_files",return_value=[]),self.assertRaisesRegex(ValueError,"removed input set"):
            pub.check_candidate(self.request())
    def test_modified_registry(self):
        request=self.request();self.file.write_bytes(b"substitute")
        with self.assertRaisesRegex(ValueError,"registry bytes changed"):pub.check_candidate(request)
    def test_unrelated_rename(self):
        self.new["files"]["3"]=dict(self.old["files"]["3"],path="rec/hour_02_part_03.mp4")
        with self.assertRaisesRegex(ValueError,"unrelated retained file"):pub.check_candidate(self.request())

class Additive(unittest.TestCase):
    def setUp(self):
        stack=ExitStack();self.addCleanup(stack.close)
        base=Path(stack.enter_context(tempfile.TemporaryDirectory())).resolve()
        source=Path(__file__).resolve().parents[3]/"backend/scripts/gss"
        sys.path.insert(0,str(source))
        from test_additive_roster import AdditiveFixture
        self.build=base/"candidates/unit";self.build.mkdir(parents=True)
        self.fx=AdditiveFixture(self.build,1);self.fx.build()
        (self.build/"in").mkdir()
        shutil.copytree(self.fx.assets,self.build/"in/assets")
        gss=base/"records";gss.mkdir()
        for src,name in ((self.fx.days,"best14-days.tsv"),(self.fx.oldgrades,"best14-grades.tsv"),
                         (self.fx.coverage/"best14-ledger.tsv","best14-ledger.tsv"),
                         (self.fx.coverage/"best14-ledger-streams.tsv","best14-ledger-streams.tsv")):
            shutil.copyfile(src,gss/name)
        for k,v in dict(BASE=base,GSS=gss,GSS_SOURCE=source).items():
            stack.enter_context(patch.object(pub,k,v))
        self.raw=stack.enter_context(patch.object(pub,"current_bytes",return_value=self.fx.registry.read_bytes()))
        stack.enter_context(patch.object(pub,"verify_live"))
        self.pin=stack.enter_context(patch.object(pub,"pin_state",return_value={
            "generation":self.fx.parent["generation"],"served_ledger_sha256":self.fx.req["parent_ledger_sha256"]}))
        self.sql=stack.enter_context(patch.object(pub,"sql_bool",return_value=True))

    def request(self):
        g=self.build/"generation"
        return pub.bound_additive_request(self.build,sha_file(g/"registry.json.gz"),sha_file(g/"additions.json"),
            sha_file(g/"best14-days.tsv"),sha_file(g/"best14-grades.tsv"))

    def test_exact_additive_and_gate(self):
        r=self.request()
        self.assertEqual(pub.check_candidate(r),1)
        self.sql.side_effect=lambda q:"to_regprocedure" not in q
        with self.assertRaisesRegex(ValueError,"transition-hold gate is not installed"):
            pub.check_candidate(r)

    def test_catalog_name_timezone_and_cycle_binding(self):
        r=self.request()
        self.assertEqual(pub.check_candidate(r),1)
        query=next(c.args[0] for c in self.sql.call_args_list if "expected.metadata_name" in c.args[0])
        self.assertIn("r.cron_timezone=expected.tz",query)
        self.assertIn(self.fx.req["additions"][0]["metadata"]["timezone"].encode().hex(),query)
        self.sql.side_effect=lambda q:"expected.metadata_name" not in q
        with self.assertRaisesRegex(ValueError,"name or timezone"):
            pub.check_candidate(r)
        pub.check_cycle_claim(r,str(self.build),r["generation"],r["parent"],r["ledger_sha256"],"1")
        for args in ((str(self.build/"generation"),r["generation"],r["parent"],r["ledger_sha256"],"1"),
                     (str(self.build),"0"*32,r["parent"],r["ledger_sha256"],"1"),
                     (str(self.build),r["generation"],"0"*32,r["ledger_sha256"],"1"),
                     (str(self.build),r["generation"],r["parent"],"0"*64,"1")):
            with self.assertRaises(ValueError):
                pub.check_cycle_claim(r,*args)

    def test_stale_parent_and_ledger(self):
        r=self.request()
        self.raw.return_value=b"changed"
        with self.assertRaisesRegex(ValueError,"parent registry is no longer live"):
            pub.check_candidate(r)
        self.raw.return_value=self.fx.registry.read_bytes()
        self.pin.return_value["served_ledger_sha256"]="f"*64
        with self.assertRaisesRegex(ValueError,"pin/ledger differs"):
            pub.check_candidate(r)

    def test_changed_retained_file_refused_even_with_new_registry_sha(self):
        g=self.build/"generation/registry.json.gz"
        reg=pub.registry(g);first=next(iter(self.fx.parent["files"]))
        reg["files"][first]["size_bytes"]+=1
        g.write_bytes(gzip.compress(json.dumps(reg).encode()))
        with self.assertRaisesRegex(ValueError,"parent file"):
            pub.check_candidate(self.request())

    def test_mutated_parent_coverage_slot_refused(self):
        req=self.request();p=self.build/"ledger/best14-ledger.tsv"
        raw=p.read_text()
        p.write_text(raw.replace("\ty\t", "\tn\t", 1))
        with self.assertRaisesRegex(ValueError,"parent coverage slots"):
            pub.check_candidate(req)

    def test_mutated_candidate_ledger_refused(self):
        req=self.request();p=self.build/"generation/best14-days.tsv"
        p.write_bytes(p.read_bytes()+b"\n")
        with self.assertRaisesRegex(ValueError,"reviewed bytes changed"):
            pub.check_candidate(req)

class Pin(unittest.TestCase):
    def test_state_query_is_one_select_over_the_pin(self):
        # A mocked sql_rows still passes with malformed SQL, so assert the text:
        # one statement, and the pin row is what FROM reads.
        seen=[]
        with patch.object(pub,"sql_rows",lambda q:(seen.append(q) or [[pub.PARENT,"t",pub.LEDGER_SHA]])):
            pub.pin_state()
        query=" ".join(seen[0].split())
        self.assertEqual(query.count(";"),0)
        self.assertIn("FROM gss_public_generation_pin p",query)
        self.assertIn("nas_cleanup_best14_loads",query)
        self.assertIn("days_sha256",query)
    def test_guard_missing_refused(self):
        with patch.object(pub,"sql_rows",return_value=[[pub.PARENT,"f",pub.LEDGER_SHA]]), \
             self.assertRaisesRegex(ValueError,"guard is not installed"):
            pub.pin_state()
    def test_no_served_load_refused(self):
        with patch.object(pub,"sql_rows",return_value=[[pub.PARENT,"t",None]]), \
             self.assertRaisesRegex(ValueError,"no Best-14 ledger load"):
            pub.pin_state()
    def test_pin_and_current_must_agree(self):
        with patch.object(pub,"current",lambda:{"generation":"4"*32,"files":{}}), \
             patch.object(pub,"verify_live",lambda g:None), \
             patch.object(pub,"pin_state",lambda:{"generation":pub.PARENT,"guard":True,"served_ledger_sha256":pub.LEDGER_SHA}), \
             patch.object(pub,"sha",lambda p:pub.LEDGER_SHA), \
             patch.object(Path,"is_file",lambda self:True), \
             patch.object(Path,"read_text",lambda self,**k:"GSS_LEDGER_SHA256"), \
             self.assertRaisesRegex(ValueError,"current.json and the pin disagree"):
            pub.preflight()

if __name__=="__main__":
    unittest.main()
