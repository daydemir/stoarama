import collections
import copy
import dataclasses
import datetime
import gzip
import hashlib
import json
from pathlib import Path
import tempfile
from types import SimpleNamespace
import unittest
from unittest import mock

import additive_roster as A
import best14_ledger as L
import build_generation as B
import delivery_naming as N
import viewer_smoke
import download_smoke

DATES=[f'2026-10-{d:02d}' for d in range(18,32)] # includes Warsaw DST boundary
GEN='a'*32


def write_json(p,o):
    p.write_bytes(B.dumps(o))


class AdditiveFixture:
    def __init__(self,root,n):
        self.root=root
        self.assets=root/'assets'
        self.assets.mkdir()
        old_ids=list(range(600,660))
        self.parent={'account_id':47,'generation':GEN,'parent_generation':'b'*32,
            'recording_ids':old_ids,'files':{},'assets':{}}
        self.holds=[]
        self.meta=[]
        self.catalog=[]
        self.readiness={}
        self.growth={'repairs':[],'current_stream_counts':{},'generation':GEN,
            'production_model_counts':{'85':0,'prior_verified_assemblies':0}}
        self.parent_days=[]
        self.old_hours=[]
        self.old_streams=[]
        self.additions=[]
        self.records={}
        self.listing={}
        self.best14={}
        self.grades=[]
        self.evidence=root/'evidence';self.evidence.mkdir()
        qa=b'{"fixture":"qa"}';proof=b'{"fixture":"output-proof"}'
        qa_sha=A.digest(qa);proof_sha=A.digest(proof)
        (self.evidence/(qa_sha+'.json')).write_bytes(qa);(self.evidence/(proof_sha+'.json')).write_bytes(proof)
        for rid in old_ids:
            sid=rid+500
            name=f'Place {rid}'
            cat={'id':rid,'stream_id':sid,'name':name,'folder':None,
                 'metadata':{'continent':'Europe','country':'Poland','city':'Warsaw','plaza_name':name}}
            self.catalog.append(cat)
            self.meta.append({'id':rid,'stream_id':sid,'name':name,'timezone':'Europe/Warsaw',
                'availability':'available','window':'best14','best14_start':DATES[0],'best14_end':DATES[-1],
                'start':DATES[0],'end':DATES[-1],'data':f'/public/streams/{rid}.json','source_hours':1,'source_clips':1,'parts':1,
                'registered_hours':1,'missing_registration_hours':0,'represented_scheduled_union_seconds':60,
                'included_hours':60/3600,'captured_without_output_seconds':0,'grades':'A'*14})
            self.readiness[str(rid)]={'recording_id':rid,'scheduled_slots':168}
            self.growth['current_stream_counts'][str(rid)]={'period':[DATES[0],DATES[-1]]}
            key=f'joined/old/{rid}.mp4'; fid=str(rid*1000)
            names=N.catalog_names({'naming':N.NAMING_SPEC,'streams':[cat]})
            cat['folder']=names[rid][0]
            path=N.delivery_path(names,rid,DATES[0],1,1,1)
            f={'key':key,'size_bytes':100,'sha256':hashlib.sha256(key.encode()).hexdigest(),
                'etag':'"e"','path':path,'recording_id':rid,'verified':True}
            self.parent['files'][fid]=f
            days=[]
            for d in DATES:
                hours=[]
                for dh in L.HOURS:
                    a,b=B.hour_bounds('Europe/Warsaw',d,dh)
                    parts=[[int(fid),1,60,0,60,60,0,0,path.rsplit('/',1)[1],1,None]] if d==DATES[0] and dh==1 else []
                    hours.append(['collated' if parts else 'gap_only',60 if parts else 0,60 if parts else 0,0,1 if parts else 0,1 if parts else 0,0,a,b,parts,[],dh])
                days.append({'date':d,'grade':'A','hours':hours})
            self.asset(f'/public/streams/{rid}.json',{'id':rid,'days':days,'current_download_generation':GEN,'current_download_paths':{fid:path}},rid,'timeline')
            mf={'schema':2,'collection':'verified-assembled','recording_id':rid,'period':[DATES[0],DATES[-1]],
                'outputs':[dict(f,id=int(fid),local_date=DATES[0],available=True,file_url=B.FILE_URL+fid)]}
            self.asset(f'/public/manifests/{rid}.json',mf,rid,'manifest')
            self.asset(f'/api/coverage-delivery/manifest?stream={rid}&scope=available',mf,rid,'manifest')
            for d in DATES:
                self.parent_days.append({'recording_id':rid,'stream_id':sid,'local_date':d,
                    'hours_08_19':('R'+'.'*11) if d==DATES[0] else '.'*12})
            h={col:'' for col in L.LEDGER_COLUMNS}
            h.update(recording_id=rid,stream_id=sid,local_date=DATES[0],delivery_hour=1,
                complete='y',file_ids=fid,object_keys=key,delivery_paths=path,generation=GEN,published='y')
            self.old_hours.append(h)
            s={col:'' for col in L.STREAM_COLUMNS}
            s.update(recording_id=rid,stream_id=sid,window='best14',page_availability='available',
                     served_files=1,generation=GEN,published='y')
            self.old_streams.append(s)
        summary={'scheduled_hours':168*len(old_ids),'streams':len(old_ids)}
        self.asset('/public/metadata.json',{'streams':self.meta,'summary':summary},None,'metadata')
        self.asset('/public/catalog.json',{'streams':self.catalog,'naming':N.NAMING_SPEC},None,'catalog')
        self.asset('/public/readiness.json',{'by_recording_id':self.readiness,'summary':summary},None,'readiness')
        self.asset('/public/growth.json',self.growth,None,'growth')
        self.asset('/download-script.py',B.DOWNLOAD_SCRIPT.read_bytes(),None,'script')
        self.registry=root/'parent.json.gz'
        self.registry.write_bytes(gzip.compress(B.dumps(self.parent),mtime=0))
        self.days=root/'parent-days.tsv'
        L.write_tsv(self.days,L.BEST14_COLUMNS,self.parent_days)
        self.coverage=root/'coverage';self.coverage.mkdir()
        L.write_tsv(self.coverage/'best14-ledger.tsv',L.LEDGER_COLUMNS,self.old_hours)
        L.write_tsv(self.coverage/'best14-ledger-streams.tsv',L.STREAM_COLUMNS,self.old_streams)
        self.holdfile=root/'holds.json';write_json(self.holdfile,self.holds)
        new_days=[]
        for i in range(n):
            rid,sid=351+i,3+i
            name=f'New {rid}'
            cat={'id':rid,'stream_id':sid,'name':name,'folder':None,
                 'metadata':{'continent':'Europe','country':'Poland','city':'Warsaw','plaza_name':name}}
            md={'id':rid,'stream_id':sid,'name':name,'timezone':'Europe/Warsaw','source_hours':1,'source_clips':1}
            names=N.catalog_names({'naming':N.NAMING_SPEC,'streams':[cat]})
            key=f'joined/new/{rid}.mp4';sha=hashlib.sha256(key.encode()).hexdigest()
            path=N.delivery_path(names,rid,DATES[0],1,1,1)
            fid=rid*1000
            start,end=B.hour_bounds('Europe/Warsaw',DATES[0],1)
            f={'id':str(fid),'key':key,'size_bytes':200,'sha256':sha,'etag':'e','path':path}
            part=L.Part(fid,1,1,key,200,sha,datetime.datetime.fromtimestamp(start,datetime.timezone.utc).isoformat(),
                         datetime.datetime.fromtimestamp(start+60,datetime.timezone.utc).isoformat(),path,L.Source.NEW_STITCH)
            self.records[(rid,DATES[0],1)]=[L.Record(fid,f'h{fid}','new','collated','registered',(part,),1,1)]
            self.listing[key]=(200,'e')
            self.best14[rid]=(str(sid),[(d,('R'+'.'*11) if d==DATES[0] else '.'*12) for d in DATES])
            self.additions.append({'recording_id':rid,'stream_id':sid,'qa_sha256':qa_sha,'output_proof_sha256':proof_sha,
                'join_mode':'split_only','join_gate_sha256':None,'metadata':md,'catalog':cat,'files':[f]})
            for d,codes in self.best14[rid][1]:
                new_days.append({'recording_id':rid,'stream_id':sid,'local_date':d,'hours_08_19':codes})
                self.grades.append({'recording_id':rid,'local_date':d,'grade':'A'})
        self.candidate_days=root/'new-days.tsv';L.write_tsv(self.candidate_days,L.BEST14_COLUMNS,self.parent_days+new_days)
        self.oldgrades=root/'old-grades.tsv'
        parent_grades=[{'recording_id':r['recording_id'],'local_date':r['local_date'],'grade':'A'} for r in self.parent_days]
        B.write_tsv(self.oldgrades,('recording_id','local_date','grade'),parent_grades)
        self.grades=parent_grades+self.grades
        self.gradefile=root/'grades.tsv';B.write_tsv(self.gradefile,('recording_id','local_date','grade'),self.grades)
        self.req={'version':1,'parent_generation':GEN,'parent_registry_sha256':A.digest(self.registry.read_bytes()),
            'parent_ledger_sha256':A.digest(self.days.read_bytes()),
            'parent_hours_sha256':A.digest((self.coverage/'best14-ledger.tsv').read_bytes()),
            'parent_streams_sha256':A.digest((self.coverage/'best14-ledger-streams.tsv').read_bytes()),
            'parent_grades_sha256':A.digest(self.oldgrades.read_bytes()),
            'additions':self.additions}
        self.reqfile=root/'request.json';write_json(self.reqfile,self.req)
        self.inputs=L.Inputs(self.best14,self.records,[],self.listing,self.parent,{},0,{})
        self.args=SimpleNamespace(add_recordings=str(self.reqfile),adds_sha256=A.digest(self.reqfile.read_bytes()),
            parent_ledger=str(self.days),parent_coverage=str(self.coverage),parent_grades=str(self.oldgrades),add_evidence=str(self.evidence),dry_run=False,ledger_out=str(root/'ledger'),
            clock_proofs=None,clock_uploads=None,registry=str(self.registry),best14=str(self.candidate_days),
            grades=str(self.gradefile),base_holds=str(self.holdfile),note='fixture',out=str(root/'generation'))

    def asset(self,path,body,rid,kind):
        raw=body if isinstance(body,bytes) else B.dumps(body);sha=A.digest(raw);name='manifest' if path.startswith('/api/') else path.rsplit('/',1)[-1]
        key=B.ASSET_PREFIX+sha+'/'+name
        p=self.assets/key;p.parent.mkdir(parents=True,exist_ok=True);p.write_bytes(raw)
        self.parent['assets'][path]={'key':key,'sha256':sha,'size_bytes':len(raw),'etag':'"'+hashlib.md5(raw).hexdigest()+'"',
            'content_type':'application/json','verified':True}
        self.holds.append({'object_key':key,'kind':kind,'recording_id':rid,'relative_path':''})

    def build(self,dry=False):
        self.args.dry_run=dry
        with mock.patch.object(L,'load',return_value=(self.inputs,B.AssetStore(self.parent,self.assets))):
            return A.build_additive(self.args)


class AdditiveTests(unittest.TestCase):
    def test_plus_one_and_twenty_preserve_parent(self):
        for n in (1,20):
            with self.subTest(n=n),tempfile.TemporaryDirectory() as tmp:
                fx=AdditiveFixture(Path(tmp),n)
                summary=fx.build(dry=True)
                self.assertEqual(summary['recordings_with_files'],60+n)
                self.assertFalse(Path(fx.args.out).exists())
                summary=fx.build()
                reg=B.read_registry(Path(fx.args.out,'registry.json.gz'))
                self.assertEqual(reg['recording_ids'],fx.parent['recording_ids']+[a['recording_id'] for a in fx.additions])
                self.assertEqual({k:reg['files'][k] for k in fx.parent['files']},fx.parent['files'])
                for p,v in fx.parent['assets'].items():
                    if p not in ('/public/metadata.json','/public/catalog.json','/public/readiness.json','/public/growth.json'):
                        self.assertEqual(reg['assets'][p],v)
                store=B.AssetStore(reg,Path(fx.args.out,'objects'))
                md=store.load('/public/metadata.json')
                self.assertEqual(md['streams'][:60],fx.meta)
                self.assertEqual(md['summary']['streams'],60+n)
                for new in fx.additions:
                    rid=new['recording_id']
                    man=store.load(f'/public/manifests/{rid}.json')
                    self.assertEqual({str(o['id']) for o in man['outputs']},{f['id'] for f in new['files']})
                    sp=store.load(f'/public/streams/{rid}.json')
                    self.assertEqual([d['date'] for d in sp['days']],DATES)
                    self.assertEqual(sp,store.load(f'/public/streams/{rid}.json.gz'))
                ids,counts=A.validate_candidate(fx.parent,reg,B.AssetStore(fx.parent,fx.assets),store,fx.req,
                    fx.days.read_bytes(),fx.candidate_days.read_bytes(),fx.oldgrades.read_bytes(),fx.gradefile.read_bytes())
                self.assertEqual(ids,[a['recording_id'] for a in fx.additions])
                self.assertEqual(sum(counts.values()),60+n)
                bad=copy.deepcopy(reg);bad['files'][next(iter(fx.parent['files']))]['path']='changed'
                with self.assertRaisesRegex(ValueError,'parent file'):
                    A.validate_candidate(fx.parent,bad,B.AssetStore(fx.parent,fx.assets),store,fx.req,
                        fx.days.read_bytes(),fx.candidate_days.read_bytes(),fx.oldgrades.read_bytes(),fx.gradefile.read_bytes())
                src=viewer_smoke.Offline(Path(fx.args.out,'registry.json.gz'),[Path(fx.args.out,'objects'),fx.assets])
                self.assertEqual(viewer_smoke.smoke(src),({},60+n))
                self.assertEqual(download_smoke.smoke(src),({},60+n))
                _,allrows=A.tsv(Path(fx.args.ledger_out,'best14-ledger.tsv').read_bytes())
                self.assertEqual([{k:v for k,v in r.items() if k not in ('generation','published')} for r in allrows[:60]],
                    [{k:str(v) for k,v in r.items() if k not in ('generation','published')} for r in fx.old_hours])

    def test_ambiguous_request_and_parent_drift(self):
        with tempfile.TemporaryDirectory() as tmp:
            fx=AdditiveFixture(Path(tmp),1)
            bad=copy.deepcopy(fx.req)
            bad['additions']+=bad['additions']
            with self.assertRaises(ValueError): A.request(B.dumps(bad))
            bad=copy.deepcopy(fx.req);bad['additions'][0]['metadata']['stream_id']=999
            with self.assertRaises(ValueError): A.request(B.dumps(bad))
            bad=copy.deepcopy(fx.req);bad['additions'][0]['join_mode']='clock_gated'
            with self.assertRaises(ValueError): A.request(B.dumps(bad))
            raw=fx.candidate_days.read_bytes()
            with self.assertRaises(ValueError):
                A.ledger_extension(fx.days.read_bytes(),raw.replace(b'600\t1100',b'600\t1101',1),fx.parent['recording_ids'],fx.additions)
            with self.assertRaises(ValueError):
                A.ledger_extension(fx.days.read_bytes(),b'\n'.join(raw.splitlines()[:-1])+b'\n',fx.parent['recording_ids'],fx.additions)
            fx.req['additions'][0]['files'][0]['size_bytes']=999
            write_json(fx.reqfile,fx.req);fx.args.adds_sha256=A.digest(fx.reqfile.read_bytes())
            with self.assertRaisesRegex(ValueError,'output identity mismatch'):
                fx.build(dry=True)


if __name__=='__main__': unittest.main()
