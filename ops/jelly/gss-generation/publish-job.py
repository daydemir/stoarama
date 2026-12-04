#!/opt/homebrew/bin/python3
"""Accept a controller-reviewed 419 or exact additive roster candidate through one publisher."""
import argparse
import datetime
import gzip
import hashlib
import json
import os
from pathlib import Path
import re
import subprocess
import sys
import tempfile

HOME = Path.home()
BASE = HOME / "stoarama-delivery-jobs"
GSS_SOURCE = BASE / "repo/backend/scripts/gss"
GSS = HOME / "Build/stoarama/records/finish-plan-20261117/gss-delivery"
ROLLOUT = GSS / "stitch-rollout-419"
PARENT = "2c6c75d247adad19a6442241357c33de"
LEDGER_SHA = "d292a7207ffb7b8e223acdd32f88611a4cc925e6e9c23f13d5439f21a371e156"
POINTER = "s3://stoarama/datasets/global-street-scores-delivery/47/public/current.json"
JELLY = ["ssh","-o","BatchMode=yes","-o","ConnectTimeout=10","jelly@jellys-mac-mini"]

def require(ok, message):
    if not ok:
        raise ValueError(message)

def sha(path):
    h=hashlib.sha256()
    with path.open("rb") as f:
        for chunk in iter(lambda: f.read(1<<20), b""):
            h.update(chunk)
    return h.hexdigest()

def registry(path):
    with path.open("rb") as f:
        compressed = f.read(2)==b"\x1f\x8b"
        f.seek(0)
        return json.load(gzip.GzipFile(fileobj=f) if compressed else f)

def current_bytes():
    with tempfile.TemporaryDirectory() as tmp:
        path = Path(tmp)/"current.json"
        subprocess.run([BASE/"bin/aws","--endpoint-url","worker-read-relay","s3","cp","--quiet",POINTER,path],check=True)
        return path.read_bytes()

def current():
    raw=current_bytes()
    return json.loads(gzip.decompress(raw) if raw[:2]==b"\x1f\x8b" else raw)

def verify_live(gen):
    require(re.fullmatch("[a-f0-9]{32}",gen),"invalid generation")
    subprocess.run(JELLY+[f"cd ~/stoarama-gss-freeze && /usr/bin/python3 -I gss_gen.py verify {gen}"],check=True)

def sql_rows(query):
    """Read-only rows from Jelly, header included."""
    answer=subprocess.check_output(JELLY+["/usr/bin/python3 -I ~/stoarama-gss-freeze/sqlro.py"],
                                   input=query+"\n",text=True)
    lines=answer.strip().splitlines()
    require(len(lines)>=2,"unexpected SQL response")
    return [line.split("\t") for line in lines[1:]]

def sql_bool(query):
    rows=sql_rows(query)
    require(len(rows)==1 and rows[0][0] in ("t","f"),"unexpected readiness response")
    return rows[0][0]=="t"

def pin_state():
    """The pin, whether the guard exists, and the ledger the pin actually serves.

    The pin alone says nothing about the keep window: #705 makes the served
    ledger the authority, so a publication is only ready when the pin serves a
    completed load with the reviewed digest.
    """
    rows=sql_rows(
        "SELECT p.generation,"
        " to_regprocedure('nas_keep20_publication_ready(text)') IS NOT NULL AS guard,"
        " (SELECT l.days_sha256 FROM nas_cleanup_best14_loads l"
        "  WHERE l.generation=p.generation ORDER BY l.id DESC LIMIT 1) AS served_sha256"
        " FROM gss_public_generation_pin p")
    require(len(rows)==1 and len(rows[0])==3,"unexpected pin state")
    generation,guard,served=rows[0]
    require(re.fullmatch("[a-f0-9]{32}",generation),"served pin is not a generation")
    require(guard=="t","the #705 publication guard is not installed: run the reviewed migration first")
    require(re.fullmatch("[a-f0-9]{64}",served or ""),"the served generation has no Best-14 ledger load")
    return dict(generation=generation,guard=True,served_ledger_sha256=served)

def preflight():
    live=current()
    verify_live(live["generation"])
    require(sha(GSS/"best14-days.tsv")==LEDGER_SHA,"reviewed Best-14 TSV changed")
    require((GSS/"cadence/republish-cycle.sh").is_file(),"publisher missing")
    require(re.search(r"GSS_LEDGER_SHA256",(GSS/"cadence/republish-cycle.sh").read_text()),
            "the installed cycle predates the ledger digest: install the reviewed release")
    pin=pin_state()
    require(live["generation"]==pin["generation"],"current.json and the pin disagree")
    return live,pin

def state(payload, name):
    target=BASE/"state"/name
    with tempfile.NamedTemporaryFile(mode="w",dir=target.parent,delete=False) as f:
        json.dump(payload,f,indent=2); f.write("\n"); f.flush(); os.fsync(f.fileno())
    os.replace(f.name,target)

def bound_request(build, expected):
    require(re.fullmatch("[a-f0-9]{64}", expected),"invalid reviewed registry digest")
    build=Path(build).resolve(strict=True)
    require(build.is_relative_to(BASE/"candidates"),"candidate must be in the Sunny candidates directory")
    summary=json.loads((build/"generation/summary.json").read_bytes())
    reg=build/"generation/registry.json.gz"
    require(summary["parent_generation"]==PARENT and re.fullmatch("[a-f0-9]{32}",summary["generation"]) and summary["generation"]!=PARENT,
            "candidate is not the reviewed rollout's child")
    require(sha(reg)==expected,"reviewed registry bytes changed")
    return dict(build=str(build),generation=summary["generation"],parent=PARENT,registry_sha256=expected)

def candidate_ledger(build):
    """The reviewed Best-14 ledger the staged build must carry.

    The cycle ships generation/best14-days.tsv to Jelly and Jelly re-hashes it
    before its first upload, so a build without exactly these bytes cannot be
    published: refuse it here, before the permanent claim.
    """
    path=Path(build)/"generation"/"best14-days.tsv"
    require(path.is_file(),"candidate build has no generation/best14-days.tsv")
    require(sha(path)==LEDGER_SHA,"candidate build carries a different Best-14 ledger")
    return path

def additive_module():
    # This is the same reviewed checkout the one publisher's cycle uses.
    sys.path.insert(0,str(GSS_SOURCE))
    import additive_roster
    return additive_roster

def bound_additive_request(build, registry_sha, additions_sha, ledger_sha, grades_sha):
    A=additive_module()
    build=Path(build).resolve(strict=True)
    require(build.is_relative_to(BASE/"candidates"),"candidate must be in the Sunny candidates directory")
    generation=build/"generation"
    A.bound_bytes(generation/"registry.json.gz",registry_sha)
    request=A.request(A.bound_bytes(generation/"additions.json",additions_sha))
    A.bound_bytes(generation/"best14-days.tsv",ledger_sha)
    A.bound_bytes(generation/"best14-grades.tsv",grades_sha)
    A.bound_bytes(generation/"parent-best14-days.tsv",request["parent_ledger_sha256"])
    A.bound_bytes(generation/"parent-best14-grades.tsv",request["parent_grades_sha256"])
    A.evidence_bytes(generation/"evidence",request["additions"])
    reg=registry(generation/"registry.json.gz")
    require(re.fullmatch("[a-f0-9]{32}",reg["generation"]) and reg["generation"]!=request["parent_generation"]
            and reg.get("parent_generation")==request["parent_generation"],"candidate parent identity differs")
    return dict(kind="additive_roster",build=str(build),generation=reg["generation"],parent=request["parent_generation"],
                parent_registry_sha256=request["parent_registry_sha256"],parent_ledger_sha256=request["parent_ledger_sha256"],
                registry_sha256=registry_sha,additions_sha256=additions_sha,ledger_sha256=ledger_sha,grades_sha256=grades_sha)

def catalog_identity_sql(additions):
    # Hex encoding keeps reviewed Unicode names out of SQL syntax. Only the
    # exact real recording/stream/plaza name and scheduling timezone qualify.
    def sql_text(value):
        return "convert_from(decode('%s','hex'),'UTF8')"%value.encode("utf-8").hex()
    pairs=",".join("(%d,%d,%s,%s,%s)"%(a["recording_id"],a["stream_id"],
        sql_text(a["metadata"]["timezone"]),sql_text(a["metadata"]["name"]),sql_text(a["catalog"]["name"]))
        for a in additions)
    return ("SELECT count(*)="+str(len(additions))+" FROM (VALUES "+pairs+
        ") AS expected(recording_id,stream_id,tz,metadata_name,catalog_name)"
        " JOIN recordings r ON r.id=expected.recording_id AND r.stream_id=expected.stream_id AND r.account_id=47"
        " JOIN streams s ON s.id=r.stream_id"
        " WHERE r.cron_timezone=expected.tz AND coalesce(nullif(s.local_timezone,''),expected.tz)=expected.tz"
        " AND expected.metadata_name IN (r.name,s.name,r.naming_metadata_jsonb->>'plaza_name')"
        " AND expected.catalog_name IN (r.name,s.name,r.naming_metadata_jsonb->>'plaza_name');")

def check_cycle_claim(request, build, generation, parent, ledger_sha, additive):
    require(Path(build).resolve(strict=True)==Path(request["build"]).resolve(strict=True)
            and generation==request["generation"] and parent==request["parent"],
            "publisher claim is not this cycle's build/generation/parent")
    is_additive=request.get("kind")=="additive_roster"
    require(additive==("1" if is_additive else "0") and ledger_sha==(
        request["ledger_sha256"] if is_additive else LEDGER_SHA),"publisher claim ledger or kind differs")

def check_additive(request):
    A=additive_module()
    build=Path(request["build"])
    require(bound_additive_request(build,request["registry_sha256"],request["additions_sha256"],request["ledger_sha256"],
                                   request["grades_sha256"])==request,"additive request changed")
    raw=current_bytes()
    require(A.digest(raw)==request["parent_registry_sha256"],"reviewed parent registry is no longer live")
    live=json.loads(gzip.decompress(raw) if raw[:2]==b"\x1f\x8b" else raw)
    require(live["generation"]==request["parent"],"parent is no longer live")
    verify_live(live["generation"])
    pin=pin_state()
    require(pin["generation"]==request["parent"] and pin["served_ledger_sha256"]==request["parent_ledger_sha256"],
            "served pin/ledger differs from reviewed parent")
    gen=build/"generation"
    adds=A.request((gen/"additions.json").read_bytes())
    require(sha(GSS/"best14-days.tsv")==adds["parent_ledger_sha256"] and
            sha(GSS/"best14-grades.tsv")==adds["parent_grades_sha256"],"installed parent ledger/grades changed")
    require(sha(GSS/"best14-ledger.tsv")==adds["parent_hours_sha256"] and
            sha(GSS/"best14-ledger-streams.tsv")==adds["parent_streams_sha256"],"parent coverage changed")
    reg=registry(gen/"registry.json.gz")
    base=A.B.AssetStore(live,build/"in/assets")
    newstore=A.B.AssetStore(reg,gen/"objects")
    new_days=(gen/"best14-days.tsv").read_bytes()
    ids,counts=A.validate_candidate(live,reg,base,newstore,adds,
        (gen/"parent-best14-days.tsv").read_bytes(),new_days,
        (gen/"parent-best14-grades.tsv").read_bytes(),(gen/"best14-grades.tsv").read_bytes())
    A.validate_coverage_extension(live,reg,base,newstore,
        (GSS/"best14-ledger.tsv").read_bytes(),(GSS/"best14-ledger-streams.tsv").read_bytes(),
        (build/"ledger/best14-ledger.tsv").read_bytes(),(build/"ledger/best14-ledger-streams.tsv").read_bytes(),ids,new_days)
    summary=json.loads((gen/"summary.json").read_bytes())
    require(summary["generation"]==request["generation"] and summary["parent_generation"]==request["parent"]
            and summary["availability"]==counts and summary["added_recording_ids"]==ids
            and summary["additive_request_sha256"]==request["additions_sha256"]
            and summary["ledger_sha256"]==request["ledger_sha256"] and summary["grades_sha256"]==request["grades_sha256"]
            and summary["regressed_slots"]==summary["regressed_stream_days"]==0,"candidate summary differs from verified assets")
    require(sql_bool(catalog_identity_sql(adds["additions"])),
            "candidate recording, stream, name or timezone differs from reviewed catalog")
    require(sql_bool(f"SELECT nas_keep20_publication_ready('{request['parent']}');"),"rollback generation is not ready")
    # PR D is a separate reviewed prerequisite, not an implicit grant from
    # a new roster, request file or existing 419 publication authorization.
    require(sql_bool("SELECT to_regprocedure('nas_gss_additive_transition_ready(text,text,text,text)') IS NOT NULL;"),
            "additive transition-hold gate is not installed; no activation")
    require(sql_bool("SELECT nas_gss_additive_transition_ready('%s','%s','%s','%s');"%(
        request["parent"],request["generation"],request["additions_sha256"],request["ledger_sha256"])),
        "exact additive transition/custody holds are not ready")
    return sum(len(a["files"]) for a in adds["additions"])

def eligible_files():
    status=json.loads((ROLLOUT/"oversight-latest.json").read_bytes())
    checkpoint=status["checkpoint"]
    require(Path(checkpoint).name==checkpoint,"invalid checkpoint path")
    snap=json.loads((ROLLOUT/checkpoint).read_bytes())
    require(snap["pending"]==0 and status["pending"]==0,"419 staging is incomplete")
    sys.path.insert(0,str(ROLLOUT))
    import run_bookkeeping
    blocked=run_bookkeeping.publication_vetoes(ROLLOUT)
    blocked.update(tuple(x) for x in snap["vetoed_memberships"])
    eligible=[row for row in snap["receipts"] if tuple(row["served_inputs"]) not in blocked]
    require(len(eligible)==snap["eligible_assemblies"] and eligible,"live veto or eligibility drift")
    return eligible

def check_candidate(request):
    if request.get("kind")=="additive_roster":
        return check_additive(request)
    require("kind" not in request,"unknown publication request kind")
    live,pin=preflight()
    require(live["generation"]==request["parent"],"parent is no longer live")
    require(pin["served_ledger_sha256"]==LEDGER_SHA,
            "the served generation's ledger is not the reviewed digest")
    build=Path(request["build"])
    require(bound_request(build,request["registry_sha256"])==request,"request changed")
    candidate_ledger(build)
    reg=registry(build/"generation/registry.json.gz")
    require((reg["generation"],reg["parent_generation"])==(request["generation"],request["parent"]),"registry identities differ")
    old,new=live["files"],reg["files"]
    removed=set(old)-set(new)
    added=set(new)-set(old)
    eligible=eligible_files()
    require(removed=={str(i) for row in eligible for i in row["served_inputs"]},"removed input set differs from verified eligible runs")
    require(all(old[i]["recording_id"]==419 for i in removed),"unrelated recording removed")
    def hour_path(file):
        return re.sub(r"(?:_part_[0-9]+)?\.mp4$", "", file["path"])

    affected_hours = {hour_path(old[i]) for i in removed}
    for i in old.keys() & new.keys():
        prior, proposed = old[i],new[i]
        if prior == proposed:
            continue
        # Re-numbering retained parts of the repaired 419 hour may change their
        # display names; ensure the reviewed registry still serves identical bytes.
        require(prior["recording_id"]==419 and hour_path(prior)==hour_path(proposed) and hour_path(prior) in affected_hours
                and {k:v for k,v in prior.items() if k!="path"}==
                {k:v for k,v in proposed.items() if k!="path"}, "unrelated retained file changed")
    actual={(new[i]["key"],new[i]["size_bytes"],new[i]["sha256"]) for i in added if new[i]["recording_id"]==419}
    expected={(row["output"]["key"],row["output"]["size_bytes"],row["output"]["sha256"]) for row in eligible}
    require(len(added)==len(expected) and actual==expected,"added files differ from receipted assemblies")
    # Only the parent must be ready before staging. The candidate's load cannot
    # exist yet and must not: the swap's atomic cutover records it together with
    # the pin movement, which is the whole point of #705's supported activation.
    require(sql_bool(f"SELECT nas_keep20_publication_ready('{PARENT}');"),
            "the rollback generation must be ready under #705 before staging or swapping")
    return len(expected)

def run():
    paths=sorted((BASE/"requests").glob("*.ready.json"))
    if not paths: return
    require(len(paths)==1,"multiple ready requests require reconciliation")
    request=json.loads(paths[0].read_bytes())
    require(paths[0].name==request["generation"]+".ready.json","request name differs")
    if "DARMA_SLOT" not in os.environ:
        subprocess.run([HOME/".local/bin/darma","storage","check"],check=True)
        subprocess.run([HOME/".local/bin/darma","run","--slot","--",BASE/"bin/publish-job.py","run"],check=True)
        return
    subprocess.run([HOME/".local/bin/darma","storage","check"],check=True)
    accepted=check_candidate(request)
    claim=BASE/"state"/(request["generation"]+".claimed.json")
    # A crash or error after claim requires reconciling the existing attempt.
    os.link(paths[0],claim)
    paths[0].unlink()
    additive=request.get("kind")=="additive_roster"
    env={**os.environ,"STOARAMA_PUBLISH_CLAIM":str(claim),
         "GSS_LEDGER_SHA256":request["ledger_sha256"] if additive else LEDGER_SHA,
         "GSS_ADDITIVE_ROSTER":"1" if additive else "0"}
    proc=subprocess.run(["/bin/sh",GSS/"cadence/republish-cycle.sh",BASE/"repo",request["build"]],env=env)
    count={"verified_files":accepted} if additive else {"eligible_assemblies":accepted}
    state(dict(request,**count,exit=proc.returncode),request["generation"]+".result.json")
    proc.check_returncode()
    subprocess.run(["launchctl","kickstart",f"gui/{os.getuid()}/com.stoarama.gss-qa"],check=True)

if __name__=="__main__":
    p=argparse.ArgumentParser()
    sub=p.add_subparsers(dest="cmd",required=True)
    sub.add_parser("preflight"); sub.add_parser("run")
    for name in ("prestage","preswap"):
        claim=sub.add_parser(name)
        claim.add_argument("build"); claim.add_argument("generation"); claim.add_argument("parent")
    queue=sub.add_parser("submit");queue.add_argument("build");queue.add_argument("reviewed_registry_sha256")
    for name in ("check-additive","submit-additive"):
        cmd=sub.add_parser(name);cmd.add_argument("build");cmd.add_argument("reviewed_registry_sha256")
        cmd.add_argument("reviewed_additions_sha256");cmd.add_argument("reviewed_ledger_sha256");cmd.add_argument("reviewed_grades_sha256")
    a=p.parse_args()
    if a.cmd=="preflight":
        live,pin=preflight()
        result={"generation":live["generation"],"keep20_publication_guard":pin["guard"],
                "served_ledger_sha256":pin["served_ledger_sha256"],"reviewed_ledger_sha256":LEDGER_SHA,
                "parent_ready":sql_bool(f"SELECT nas_keep20_publication_ready('{live['generation']}');"),
                "readback":"passed","host":os.uname().nodename,
                "utc":datetime.datetime.now(datetime.timezone.utc).isoformat()}
        state(result,"publication-preflight.json")
        print(json.dumps(result))
    elif a.cmd in ("prestage","preswap"):
        claim=Path(os.environ["STOARAMA_PUBLISH_CLAIM"]).resolve(strict=True)
        request=json.loads(claim.read_bytes())
        require(claim==(BASE/"state"/(request["generation"]+".claimed.json")).resolve(strict=True),"not the owned publisher claim")
        check_cycle_claim(request,a.build,a.generation,a.parent,os.environ["GSS_LEDGER_SHA256"],
                          os.environ.get("GSS_ADDITIVE_ROSTER","0"))
        n=check_candidate(request)
        if a.cmd=="prestage":
            print(f"{n} receipts match exact owned cycle before staging")
            sys.exit(0)
        with tempfile.TemporaryDirectory() as tmp:
            staged=Path(tmp)/"staged.json.gz"
            uri=POINTER.rsplit("/public/current.json",1)[0]+"/public/generations/"+request["generation"]+".json"
            subprocess.run([BASE/"bin/aws","--endpoint-url","worker-read-relay","s3","cp","--quiet",uri,staged],check=True)
            require(sha(staged)==request["registry_sha256"],"create-only staged registry differs from controller review")
        print(f"{n} eligible receipts match staged candidate")
    elif a.cmd in ("submit","check-additive","submit-additive"):
        if a.cmd=="submit":
            request=bound_request(a.build,a.reviewed_registry_sha256)
            candidate_ledger(request["build"])
        else:
            request=bound_additive_request(a.build,a.reviewed_registry_sha256,a.reviewed_additions_sha256,
                                            a.reviewed_ledger_sha256,a.reviewed_grades_sha256)
            n=check_additive(request)
            if a.cmd=="check-additive":
                print(json.dumps(dict(request,verified_files=n)))
                sys.exit(0)
        require(not (BASE/"state"/(request["generation"]+".claimed.json")).exists(),"candidate already claimed")
        with tempfile.NamedTemporaryFile(mode="w",dir=BASE/"requests",delete=False) as f:
            json.dump(request,f); f.flush(); os.fsync(f.fileno())
        try: os.link(f.name, BASE/"requests"/(request["generation"]+".ready.json"))
        finally: os.unlink(f.name)
    else: run()
