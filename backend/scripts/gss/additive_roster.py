"""Offline additive GSS generation. The reviewed request binds new records,
the exact live parent and all output identities. No upload/DB/activation.
Do not rebuild existing stream rows, timelines, manifests or file paths.
"""
import collections
import copy
import csv
import dataclasses
import datetime
import gzip
import hashlib
import io
import json
from pathlib import Path
import re
import secrets

import build_generation as B
import best14_ledger as L
import delivery_naming


def require(ok, message):
    if not ok:
        raise ValueError(message)


def digest(raw):
    return hashlib.sha256(raw).hexdigest()


def is_sha(value):
    return isinstance(value, str) and re.fullmatch('[a-f0-9]{64}', value) is not None


def bound_bytes(path, expected):
    require(is_sha(expected), 'reviewed SHA256 required')
    raw = Path(path).read_bytes()
    require(digest(raw) == expected, f'reviewed bytes changed: {Path(path).name}')
    return raw


def unique_json(raw):
    def pairs(values):
        obj = {}
        for k, v in values:
            require(k not in obj, f'duplicate JSON key: {k}')
            obj[k] = v
        return obj
    return json.loads(raw, object_pairs_hook=pairs)


def request(raw):
    r = unique_json(raw)
    keys = {'version', 'parent_generation', 'parent_registry_sha256', 'parent_ledger_sha256',
            'parent_hours_sha256', 'parent_streams_sha256', 'parent_grades_sha256', 'additions'}
    require(set(r) == keys and r['version'] == 1 and re.fullmatch('[a-f0-9]{32}', r['parent_generation']),
            'invalid additive request envelope')
    require(all(is_sha(r[k]) for k in keys if k.endswith('_sha256')), 'invalid parent digest')
    adds = r['additions']
    require(isinstance(adds, list) and 1 <= len(adds) <= 20, 'one to 20 exact recordings per cohort')
    seen, streams, output_ids, object_keys = set(), set(), set(), set()
    for a in adds:
        require(set(a) == {'recording_id','stream_id','qa_sha256','output_proof_sha256','join_mode','join_gate_sha256',
                           'metadata','catalog','files'}, 'invalid addition shape')
        rid, sid = a['recording_id'], a['stream_id']
        require(type(rid) is int and rid > 0 and type(sid) is int and sid > 0 and rid not in seen and sid not in streams,
                'duplicate or invalid recording/stream')
        seen.add(rid)
        streams.add(sid)
        require(is_sha(a['qa_sha256']) and is_sha(a['output_proof_sha256']), 'QA and output proof digests required')
        require((a['join_mode'] == 'split_only' and a['join_gate_sha256'] is None) or
                (a['join_mode'] == 'clock_gated' and is_sha(a['join_gate_sha256'])), 'unbound join gate')
        md, cat = a['metadata'], a['catalog']
        require(md.get('id') == cat.get('id') == rid and md.get('stream_id') == sid
                and cat.get('stream_id') == sid and isinstance(md.get('timezone'), str)
                and isinstance(md.get('name'), str) and bool(md['name'])
                and isinstance(md.get('source_hours'), (int,float)) and md['source_hours'] > 0
                and type(md.get('source_clips')) is int and md['source_clips'] > 0
                and isinstance(cat.get('metadata'), dict) and isinstance(cat.get('name'), str)
                and 'folder' in cat, 'missing/foreign reviewed catalog or source accounting')
        require(isinstance(a['files'], list) and a['files'], 'no verified delivery files')
        for f in a['files']:
            require(set(f) == {'id','key','size_bytes','sha256','etag','path'}, 'invalid verified output identity')
            require(isinstance(f['id'], str) and f['id'] and f['id'] not in output_ids and f['key'] not in object_keys
                    and f['key'].startswith('joined/') and is_sha(f['sha256']) and type(f['size_bytes']) is int
                    and f['size_bytes'] > 0 and isinstance(f['etag'], str) and f['etag']
                    and isinstance(f['path'], str) and f['path'], 'duplicate or invalid verified output identity')
            output_ids.add(f['id'])
            object_keys.add(f['key'])
    return r


def tsv(raw):
    reader = csv.DictReader(io.StringIO(raw.decode('utf-8')), delimiter='\t')
    rows = list(reader)
    require(reader.fieldnames and len(reader.fieldnames) == len(set(reader.fieldnames)) and rows and
            all(None not in row and all(v is not None for v in row.values()) for row in rows), 'invalid TSV')
    return reader.fieldnames, rows


def ledger_extension(parent_raw, candidate_raw, parent_ids, adds):
    columns, old = tsv(parent_raw)
    new_columns, new = tsv(candidate_raw)
    require(columns == new_columns and set(L.BEST14_COLUMNS) <= set(columns), 'Best14 headers differ')
    parent_ids = set(parent_ids)
    require({int(r['recording_id']) for r in old} == parent_ids, 'parent ledger roster differs')
    require([r for r in new if int(r['recording_id']) in parent_ids] == old, 'parent ledger rows changed')
    by_rec = collections.defaultdict(list)
    for row in new:
        by_rec[int(row['recording_id'])].append(row)
    expect = {a['recording_id']: str(a['stream_id']) for a in adds}
    require(set(by_rec) == parent_ids | set(expect) and not parent_ids.intersection(expect), 'candidate roster differs')
    stream_ids = set()
    for rid, rows in by_rec.items():
        ids = {r['stream_id'] for r in rows}
        days = sorted(datetime.date.fromisoformat(r['local_date']) for r in rows)
        require(len(ids) == 1 and len(rows) == len(set(days)) == 14 and (days[-1]-days[0]).days == 13,
                f'recording {rid}: not 14 consecutive dates')
        sid, = ids
        require(sid not in stream_ids and (rid not in expect or sid == expect[rid]), 'duplicate or foreign stream')
        stream_ids.add(sid)


def grade_extension(parent_raw,candidate_raw,parent_ids,additions,days):
    columns,old=tsv(parent_raw)
    new_columns,new=tsv(candidate_raw)
    require(columns==new_columns and {'recording_id','local_date','grade'}<=set(columns),'grade headers differ')
    parent_ids=set(parent_ids)
    require({int(r['recording_id']) for r in old}<=parent_ids and [r for r in new if int(r['recording_id']) in parent_ids]==old,
            'parent grades changed')
    adds={a['recording_id'] for a in additions}
    new_rows=[r for r in new if int(r['recording_id']) not in parent_ids]
    actual={(int(r['recording_id']),r['local_date']) for r in new_rows}
    expected={(rid,d) for rid in adds for d,_ in days[rid][1]}
    require(actual==expected and len(new_rows)==len(expected),'new grades differ from exact selected dates')


def evidence_bytes(directory, additions):
    names={a[k] for a in additions for k in ('qa_sha256','output_proof_sha256','join_gate_sha256') if a[k] is not None}
    return {sha:bound_bytes(Path(directory,sha+'.json'),sha) for sha in names}


class SeedStore(B.AssetStore):
    """Seed bodies exist only in this in-memory builder; force each new
    per-recording asset through the normal upload/hold manifest writer."""
    def __init__(self, base, registry, overlay, bodies, seed_holds):
        super().__init__(registry,base.dir)
        self.base, self.overlay, self.bodies, self.seed_holds = base, overlay, bodies, seed_holds

    def raw(self,p):
        return self.bodies[p] if p in self.bodies else self.base.raw(p)

    def load(self,p):
        return copy.deepcopy(self.overlay[p]) if p in self.overlay else super().load(p)


def seed(base, parent, additions):
    reg = copy.deepcopy(parent)
    md, rd, cat, gr = (base.load(p) for p in ('/public/metadata.json','/public/readiness.json','/public/catalog.json','/public/growth.json'))
    bodies, seed_holds = {}, {}
    old_ids = set(parent['recording_ids'])
    for a in additions:
        rid = a['recording_id']
        require(rid not in old_ids, 'already-present recording')
        reg['recording_ids'].append(rid)
        meta = dict(copy.deepcopy(a['metadata']), registered_hours=0, missing_registration_hours=0,
                    captured_scheduled_seconds=0, state_counts={'nas_parts':0},
                    current_download_generation=parent['generation'],data=f'/public/streams/{rid}.json')
        md['streams'].append(meta)
        rd['by_recording_id'][str(rid)] = {'recording_id':rid, 'scheduled_slots':14*len(L.HOURS),
            'manifest_present_slots':0,'captured_scheduled_seconds':0,'length_thresholds':{},
            'delivery_state':'awaiting_verified_outputs'}
        c = copy.deepcopy(a['catalog'])
        c['weekly_exports'] = {'available': {'weeks':[]}}
        cat['streams'].append(c)
        gr['current_stream_counts'][str(rid)] = {}
        seed_bodies = {}
        manifest = {'schema':2,'collection':'verified-assembled','recording_id':rid,'outputs':[]}
        timeline = {'id':rid,'days':[],'current_download_paths':{},'current_download_generation':parent['generation']}
        ranges = {'id':rid,'by_output_id':{}}
        for path, obj, kind in ((f'/public/manifests/{rid}.json',manifest,'manifest'),
            (f'/api/coverage-delivery/manifest?stream={rid}&scope=available',manifest,'manifest'),
            (f'/public/streams/{rid}.json',timeline,'timeline'),
            (f'/public/streams/{rid}.json.gz',timeline,'timeline'),
            (f'/public/ranges/{rid}.json',ranges,'ranges'),
            (f'/public/ranges/{rid}.json.gz',ranges,'ranges')):
            require(path not in reg['assets'], 'seed asset path already exists')
            body = B.dumps(obj)
            if path.endswith('.gz'):
                body = gzip.compress(body,mtime=0)
            sha = digest(body)
            name = 'manifest' if path.startswith('/api/') else path.rsplit('/',1)[-1]
            # A virtual placeholder is never a published or held object.
            reg['assets'][path] = {'key':B.ASSET_PREFIX+sha+'/'+name,'sha256':sha,'size_bytes':len(body),
                'etag':'"'+hashlib.md5(body).hexdigest()+'"','verified':False,
                'content_type':'application/gzip' if path.endswith('.gz') else 'application/json'}
            bodies[path] = body
            seed_holds[path] = {'recording_id':rid,'kind':kind,'relative_path':''}
    for obj in (md,rd):
        summary = obj['summary']
        summary['scheduled_hours'] += len(additions)*14*len(L.HOURS)
        for key in ('streams','stream_count','recordings','recording_count'):
            if type(summary.get(key)) is int and summary[key] == len(old_ids):
                summary[key] += len(additions)
    overlay = {'/public/metadata.json':md,'/public/readiness.json':rd,'/public/catalog.json':cat,'/public/growth.json':gr}
    return reg, SeedStore(base,reg,overlay,bodies,seed_holds)


def old_coverage(parent,store,hours_raw,streams_raw):
    hc, hours = tsv(hours_raw)
    sc, streams = tsv(streams_raw)
    require(tuple(hc)==tuple(L.LEDGER_COLUMNS) and tuple(sc)==tuple(L.STREAM_COLUMNS),'parent coverage headers differ')
    ids=set(parent['recording_ids'])
    require({int(r['recording_id']) for r in streams}==ids and len(streams)==len(ids),'parent stream coverage roster differs')
    meta={s['id']:s for s in store.load('/public/metadata.json')['streams']}
    served=collections.defaultdict(set)
    slots=set()
    for row in hours:
        rid=int(row['recording_id'])
        slot=(rid,row['local_date'],row['delivery_hour'])
        require(rid in ids and slot not in slots and row['generation']==parent['generation'],'foreign/duplicate parent coverage slot')
        slots.add(slot)
        served[rid].update(filter(None,row['file_ids'].split(L.SEP)))
    for row in streams:
        rid=int(row['recording_id'])
        actual={k for k,f in parent['files'].items() if f['recording_id']==rid}
        require(row['generation']==parent['generation'] and served[rid]==actual
            and int(row['served_files'])==len(actual) and row['window']==L.metadata_window(meta[rid])
            and row['page_availability']==meta[rid]['availability'], 'parent coverage differs from served registry')
    return hours,streams


def build_additive(a):
    require(a.adds_sha256 and a.parent_ledger and a.parent_coverage and a.parent_grades and a.add_evidence and (a.dry_run or a.ledger_out),
            'additive build requires exact request SHA, parent ledger/coverage/grades, evidence, and ledger output')
    require(not a.clock_proofs and not a.clock_uploads,'first admission uses registered gated collation outputs, not parent-bound clock assemblies')
    raw=bound_bytes(a.add_recordings,a.adds_sha256)
    r=request(raw)
    bound_bytes(a.registry,r['parent_registry_sha256'])
    old_days=bound_bytes(a.parent_ledger,r['parent_ledger_sha256'])
    candidate_days=Path(a.best14).read_bytes()
    inputs,base=L.load(a)
    parent=inputs.registry
    require(parent.get('account_id')==47 and parent['generation']==r['parent_generation'],'stale or foreign parent')
    additions=r['additions']
    evidence=evidence_bytes(a.add_evidence,additions)
    old_grades=bound_bytes(a.parent_grades,r['parent_grades_sha256'])
    candidate_grades=Path(a.grades).read_bytes()
    grade_extension(old_grades,candidate_grades,parent['recording_ids'],additions,inputs.best14)
    ledger_extension(old_days,candidate_days,parent['recording_ids'],additions)
    old_hours,old_streams=old_coverage(parent,base,
        bound_bytes(Path(a.parent_coverage,'best14-ledger.tsv'),r['parent_hours_sha256']),
        bound_bytes(Path(a.parent_coverage,'best14-ledger-streams.tsv'),r['parent_streams_sha256']))
    reg,store=seed(base,parent,additions)
    new_ids=tuple(a['recording_id'] for a in additions)
    ni=dataclasses.replace(inputs,registry=reg,best14={k:v for k,v in inputs.best14.items() if k in new_ids},
        records={k:v for k,v in inputs.records.items() if k[0] in new_ids},assemblies=[],unheld=0,
        names=delivery_naming.catalog_names(store.load('/public/catalog.json')))
    hours=L.select(ni)
    L.check_rules(hours,ni.names)
    windows={rid:B.Window.BEST14 for rid in new_ids}
    overlay,present,added,file_holds=B.ledger_generation(ni,hours,store,B.read_grades(a.grades),
        lambda x:x.source in L.ASSEMBLY_SOURCES,windows,recording_ids=new_ids)
    expected={f['id']:dict(f,recording_id=ad['recording_id']) for ad in additions for f in ad['files']}
    require(set(added)==set(expected)==set(present) and not set(present)&set(parent['files']),
            'added outputs differ from exact reviewed delivery set')
    old_keys={f['key'] for f in parent['files'].values()}
    for fid,f in added.items():
        e=expected[fid]
        require(f['key'] not in old_keys and all(f[k]==e[k] for k in ('key','size_bytes','sha256','recording_id','path'))
                and f['etag'].strip('"')==e['etag'].strip('"'),f'output identity mismatch: {fid}')
    best14=collections.defaultdict(set)
    for d in L.day_rows(hours):
        best14[d['recording_id']].add((d['local_date'],d['day_stitched']))
    holds=json.loads(Path(a.base_holds).read_bytes())
    gen=secrets.token_hex(16)
    now=datetime.datetime.now(datetime.timezone.utc).strftime('%Y-%m-%dT%H:%M:%S.%fZ')
    summary=B.build(reg,B.OverlayStore(store,overlay),set(parent['files'])|set(present),holds,gen,now,a.note,
        None if a.dry_run else a.out,best14,added,file_holds,refresh_paths=True,new_recordings=new_ids)
    summary.update(regressed_slots=0,regressed_stream_days=0,added_recording_ids=list(new_ids),
        additive_request_sha256=a.adds_sha256,parent_ledger_sha256=r['parent_ledger_sha256'],
        ledger_sha256=digest(candidate_days),grades_sha256=digest(candidate_grades),known_stale_fields=list(B.KNOWN_STALE_FIELDS)+list(B.LEDGER_STALE_FIELDS),
        seed_fields='reviewed source metadata; unmeasured legacy metrics not inferred')
    if not a.dry_run:
        out=Path(a.out)
        (out/'additions.json').write_bytes(raw)
        (out/'parent-best14-days.tsv').write_bytes(old_days)
        (out/'best14-days.tsv').write_bytes(candidate_days)
        (out/'parent-best14-grades.tsv').write_bytes(old_grades)
        (out/'best14-grades.tsv').write_bytes(candidate_grades)
        (out/'evidence').mkdir()
        for sha,body in evidence.items():
            (out/'evidence'/f'{sha}.json').write_bytes(body)
        B.write_json(out/'summary.json',summary)
        pub=L.Publication(gen,False,{rid:'best14' for rid in new_ids},
             {rid:summary['stream_availability'][str(rid)] for rid in new_ids})
        L.write(a.ledger_out,hours,hours,0,pub,set(present))
        for name,cols,olds in (('best14-ledger.tsv',L.LEDGER_COLUMNS,old_hours),
                                ('best14-ledger-streams.tsv',L.STREAM_COLUMNS,old_streams)):
            p=Path(a.ledger_out,name)
            _,new=tsv(p.read_bytes())
            rows=[dict(x,generation=gen,published='n') for x in olds]+new
            L.write_tsv(p,cols,rows)
        Path(a.ledger_out,L.SUMMARY_FILE).write_text(f'generation={gen} published=n '
            f'page_available={summary["availability"]["available"]} roster={len(reg["recording_ids"])} '
            f'served_files={summary["files"]} additive={len(new_ids)}\n')
    return summary


def validate_candidate(parent,candidate,base,newstore,r,old_days,new_days,old_grades,new_grades):
    """Publisher's independent additive invariant check. The exact source
    receipts still need separate review and the server's transition gate."""
    require(parent.get('account_id')==candidate.get('account_id')==47
            and parent['generation']==r['parent_generation']==candidate['parent_generation']
            and candidate['generation']!=parent['generation'],'stale/foreign parent')
    additions=r['additions']
    new_ids=[a['recording_id'] for a in additions]
    old_ids=parent['recording_ids']
    require(candidate['recording_ids']==old_ids+new_ids and not set(old_ids)&set(new_ids),'not exact additive roster')
    ledger_extension(old_days,new_days,old_ids,additions)
    _,rows=tsv(new_days)
    dates=collections.defaultdict(list)
    for row in rows:
        dates[int(row['recording_id'])].append((row['local_date'],row['hours_08_19']))
    grade_extension(old_grades,new_grades,old_ids,additions,{rid:('',ds) for rid,ds in dates.items()})
    _,grade_rows=tsv(new_grades)
    grades={(int(r['recording_id']),r['local_date']):r['grade'] for r in grade_rows}
    old_files,new_files=parent['files'],candidate['files']
    expected={f['id']:dict(f,recording_id=a['recording_id']) for a in additions for f in a['files']}
    require(set(new_files)==set(old_files)|set(expected) and not set(old_files)&set(expected)
            and all(new_files[k]==v for k,v in old_files.items()),'parent file removed/changed or extra file')
    for fid,e in expected.items():
        f=new_files[fid]
        require(all(f[k]==e[k] for k in ('key','size_bytes','sha256','path','recording_id'))
                and f['etag'].strip('"')==e['etag'].strip('"') and f.get('verified') is True,'unreviewed output identity')
    require(len({f['key'] for f in new_files.values()})==len(new_files)
            and len({delivery_naming.fold(f['path']) for f in new_files.values()})==len(new_files)
            and not set(new_files)&L.VETOED,'duplicate or vetoed output')
    global_paths=('/public/metadata.json','/public/readiness.json','/public/catalog.json','/public/growth.json')
    expected_new_assets={p for rid in new_ids for p in (
        f'/public/manifests/{rid}.json',f'/api/coverage-delivery/manifest?stream={rid}&scope=available',
        f'/public/streams/{rid}.json',f'/public/streams/{rid}.json.gz',
        f'/public/ranges/{rid}.json',f'/public/ranges/{rid}.json.gz')}
    require(set(candidate['assets'])==set(parent['assets'])|expected_new_assets
            and all(candidate['assets'][p]==o for p,o in parent['assets'].items() if p not in global_paths),
            'parent asset changed/removed or extra path')
    md,rd,cat,gr=(base.load(p) for p in global_paths)
    nm,nr,nc,ng=(newstore.load(p) for p in global_paths)
    require(nm['streams'][:len(old_ids)]==md['streams'] and nc['streams'][:len(old_ids)]==cat['streams']
            and {s['id'] for s in md['streams']}=={s['id'] for s in cat['streams']}==set(old_ids)
            and [s['id'] for s in nm['streams'][len(old_ids):]]==new_ids and [s['id'] for s in nc['streams'][len(old_ids):]]==new_ids,
            'parent metadata/catalog changed or roster differs')
    require(set(nr['by_recording_id'])==set(map(str,old_ids+new_ids)) and
            all(nr['by_recording_id'][k]==v for k,v in rd['by_recording_id'].items()) and
            set(ng['current_stream_counts'])==set(map(str,old_ids+new_ids)) and
            all(ng['current_stream_counts'][k]==v for k,v in gr['current_stream_counts'].items()) and
            ng['repairs']==gr['repairs'] and ng['generation']==candidate['generation'],'parent readiness/growth changed')
    names=delivery_naming.catalog_names(nc)
    bymd={s['id']:s for s in nm['streams']}
    bycat={s['id']:s for s in nc['streams']}
    for a in additions:
        rid,sid=a['recording_id'],a['stream_id']
        s,c=bymd[rid],bycat[rid]
        require(s['stream_id']==c['stream_id']==sid and s['timezone']==a['metadata']['timezone']
                and s['source_hours']==a['metadata']['source_hours'] and s['source_clips']==a['metadata']['source_clips']
                and c['metadata']==a['catalog']['metadata'] and s['name']==a['metadata']['name']
                and c['name']==a['catalog']['name'],
                'new metadata differs from reviewed source')
        ds=sorted(d for d,_ in dates[rid])
        man=newstore.load(f'/public/manifests/{rid}.json')
        require(man==newstore.load(f'/api/coverage-delivery/manifest?stream={rid}&scope=available')
                and man['recording_id']==rid and man['period']==[ds[0],ds[-1]]
                and [s['best14_start'],s['best14_end']]==[ds[0],ds[-1]],'new manifest/window mismatch')
        require({str(o['id']) for o in man['outputs']}=={f['id'] for f in a['files']}
                and len(man['outputs'])==len(a['files']) and all(o['available'] for o in man['outputs']),'new manifest membership mismatch')
        for o in man['outputs']:
            f=new_files[str(o['id'])]
            require(o['recording_id']==rid and all(o[k]==f[k] for k in ('size_bytes','sha256','path')),'new manifest identity mismatch')
        sp=newstore.load(f'/public/streams/{rid}.json')
        require(sp==newstore.load(f'/public/streams/{rid}.json.gz') and [d['date'] for d in sp['days']]==ds
                and sp['id']==rid,'new timeline differs')
        require(all(d['grade']==grades[(rid,d['date'])] for d in sp['days'])
                and s['grades']==''.join(grades[(rid,d)] for d in ds),'new timeline grades differ from reviewed ledger')
        require(not delivery_naming.check_paths(names,[(rid,o['local_date'],o['path']) for o in man['outputs']]),
                'new delivery names differ')
    return new_ids,{a:sum(s['availability']==a for s in nm['streams']) for a in ('available','partial')}



def validate_coverage_extension(parent, candidate, base, newstore, old_hours, old_streams,
                                candidate_hours, candidate_streams, new_ids, candidate_days):
    oldh,olds=old_coverage(parent,base,old_hours,old_streams)
    newh,news=old_coverage(candidate,newstore,candidate_hours,candidate_streams)
    old_ids=set(parent['recording_ids'])
    def preserved(rows):
        return [{k:v for k,v in r.items() if k not in ('generation','published')} for r in rows if int(r['recording_id']) in old_ids]
    require(preserved(newh)==preserved(oldh) and preserved(news)==preserved(olds),
            'parent coverage slots or stream ledger changed')
    _,days=tsv(candidate_days)
    slots={(int(r['recording_id']),r['local_date'],str(h)) for r in days
           if int(r['recording_id']) in new_ids for h in L.HOURS}
    actual={(int(r['recording_id']),r['local_date'],r['delivery_hour']) for r in newh if int(r['recording_id']) in new_ids}
    require(actual==slots,'new coverage does not name every selected slot exactly')


def seed_sql(reviewed):
    """Constrained read-only catalog extract, no source URLs or credentials."""
    pairs=','.join(f"({a['recording_id']},{a['stream_id']})" for a in reviewed['additions'])
    return f"""SELECT r.id AS recording_id,r.stream_id,r.account_id,r.name,r.cron_timezone,
 r.naming_metadata_jsonb,s.provider,s.external_id,s.name AS stream_name,s.location_text,s.lat,s.lon,s.local_timezone
 FROM (VALUES {pairs}) AS wanted(recording_id,stream_id)
 JOIN recordings r ON r.id=wanted.recording_id AND r.stream_id=wanted.stream_id AND r.account_id=47
 JOIN streams s ON s.id=r.stream_id ORDER BY r.id;"""


if __name__=='__main__':
    import argparse
    p=argparse.ArgumentParser(description=__doc__)
    p.add_argument('command',choices=['seed-sql'])
    p.add_argument('--add-recordings',required=True)
    p.add_argument('--adds-sha256',required=True)
    a=p.parse_args()
    print(seed_sql(request(bound_bytes(a.add_recordings,a.adds_sha256))))
