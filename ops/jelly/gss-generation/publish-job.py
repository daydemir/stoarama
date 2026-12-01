#!/opt/homebrew/bin/python3
"""Accept a controller-reviewed 419 candidate and run the existing publisher once."""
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

def current():
    with tempfile.TemporaryDirectory() as tmp:
        path = Path(tmp)/"current.json"
        subprocess.run([BASE/"bin/aws","--endpoint-url","worker-read-relay","s3","cp","--quiet",POINTER,path],check=True)
        return registry(path)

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
    proc=subprocess.run(["/bin/sh",GSS/"cadence/republish-cycle.sh",BASE/"repo",request["build"]],
                        env={**os.environ,"STOARAMA_PUBLISH_CLAIM":str(claim),"GSS_LEDGER_SHA256":LEDGER_SHA})
    state(dict(request,eligible_assemblies=accepted,exit=proc.returncode),request["generation"]+".result.json")
    proc.check_returncode()
    subprocess.run(["launchctl","kickstart",f"gui/{os.getuid()}/com.stoarama.gss-qa"],check=True)

if __name__=="__main__":
    p=argparse.ArgumentParser()
    sub=p.add_subparsers(dest="cmd",required=True)
    sub.add_parser("preflight"); sub.add_parser("run"); sub.add_parser("preswap")
    queue=sub.add_parser("submit");queue.add_argument("build");queue.add_argument("reviewed_registry_sha256")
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
    elif a.cmd=="preswap":
        request=json.loads(Path(os.environ["STOARAMA_PUBLISH_CLAIM"]).read_bytes())
        n=check_candidate(request)
        with tempfile.TemporaryDirectory() as tmp:
            staged=Path(tmp)/"staged.json.gz"
            uri=POINTER.rsplit("/public/current.json",1)[0]+"/public/generations/"+request["generation"]+".json"
            subprocess.run([BASE/"bin/aws","--endpoint-url","worker-read-relay","s3","cp","--quiet",uri,staged],check=True)
            require(sha(staged)==request["registry_sha256"],"create-only staged registry differs from controller review")
        print(f"{n} eligible receipts match staged candidate")
    elif a.cmd=="submit":
        request=bound_request(a.build,a.reviewed_registry_sha256)
        candidate_ledger(request["build"])
        require(not (BASE/"state"/(request["generation"]+".claimed.json")).exists(),"candidate already claimed")
        with tempfile.NamedTemporaryFile(mode="w",dir=BASE/"requests",delete=False) as f:
            json.dump(request,f); f.flush(); os.fsync(f.fileno())
        try: os.link(f.name, BASE/"requests"/(request["generation"]+".ready.json"))
        finally: os.unlink(f.name)
    else: run()
