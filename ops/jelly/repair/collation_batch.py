#!/usr/bin/env python3
"""Execute one exact reviewed group of 1–3 disjoint recovery hours on Jelly.

Run under the existing long slot. No automatic restart, no widening the
worklist, no change to the old serial driver. Every admitted hour retains
the normal per-hour writer admission and full verification.
"""
import argparse
import hashlib
import importlib.util
import json
import os
from pathlib import Path
import re
import shutil
import subprocess
import sys
import time

sys.dont_write_bytecode = True
GB = 1_000_000_000
RESERVE = 3 * GB
HOUR = re.compile(r"recovery-[a-z0-9][a-z0-9-]{0,52}__recording-[1-9][0-9]*__date-[0-9]{4}-[0-9]{2}-[0-9]{2}__hour-[0-9]{2}__generation-2")
SHA = re.compile(r"[0-9a-f]{64}")


def pinned(path, digest):
    if path.is_symlink() or not path.is_file() or not SHA.fullmatch(digest):
        raise ValueError("invalid pinned file")
    with path.open("rb") as f:
        if hashlib.file_digest(f, "sha256").hexdigest() != digest:
            raise ValueError("pinned file differs")


def batch_lines(body):
    rows = {}
    clip_ids = set()
    source_keys = set()
    for line in body.splitlines(keepends=True):
        if len(line) > 4 * 1024 * 1024 or not line.endswith(b"\n"):
            raise ValueError("invalid worklist line")
        w = json.loads(line)
        hour = w["hour_id"]
        if not HOUR.fullmatch(hour) or hour in rows or w.get("restore") or w.get("supersedes_hour_id"):
            raise ValueError("new distinct scoped recovery hours required")
        clips = w["clips"]
        if not 1 <= len(clips) <= 200:
            raise ValueError("hour source count refused")
        size = 0
        for c in clips:
            clip_id, n = c["clip_id"], c["size_bytes"]
            if type(clip_id) is not int or clip_id <= 0 or clip_id in clip_ids or type(n) is not int or n <= 0:
                raise ValueError("source identity or duplicate clip refused")
            key = (c["bucket"], c["object_key"])
            if key[0] != "stoarama" or not key[1] or key in source_keys:
                raise ValueError("duplicate or foreign source key refused")
            source_keys.add(key)
            clip_ids.add(clip_id)
            size += n
        if size > 2_500_000_000:
            raise ValueError("hour input limit exceeded")
        rows[hour] = line, size
    if not 1 <= len(rows) <= 3:
        raise ValueError("one bounded group of 1–3 hours required")
    return rows


def required_bytes(rows):
    return RESERVE + sum(2 * n + GB // 2 for _, n in rows.values())


def published_results(body, rows):
    results = {}
    for line in body.splitlines():
        r = json.loads(line)
        hour = r["hour_id"]
        if hour not in rows or hour in results or r.get("outcome") != "published":
            raise ValueError("batch result requires exact published hours; reconcile, do not retry")
        results[hour] = r
    if results.keys() != rows.keys():
        raise ValueError("batch results incomplete; reconcile, do not retry")
    return results


def exclusive(path, data):
    with path.open("xb") as f:
        f.write(data)
        f.flush()
        os.fsync(f.fileno())


def require_space(where, required):
    if shutil.disk_usage(where).free < required:
        raise ValueError("batch disk guard refused")


def require_admission(base):
    if (base / "STOP-A").exists() or (base / "FLEET-SEAL").exists():
        raise ValueError("batch admission stopped")
    xdel = Path.home() / "stoarama-r2-execution-20261201/xdel"
    if not (Path.home() / "stoarama-r2prune-lane/STOP").is_file() or (xdel / "xdel.py").exists() or not (xdel / "xdel.py.frozen-20261202").is_file():
        raise ValueError("ordinary deletion freeze differs")


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--worklist", required=True, type=Path)
    parser.add_argument("--worklist-sha256", required=True)
    parser.add_argument("--run-root", required=True, type=Path)
    parser.add_argument("--binary-sha256", required=True)
    parser.add_argument("--shim-sha256", required=True)
    parser.add_argument("--net", required=True, choices=(1, 8, 16), type=int)
    args = parser.parse_args()
    if Path.home() != Path("/Users/jelly"):
        raise ValueError("Jelly-only scoped controller required")
    base = Path.home() / "stoarama-keep20-stitch-gap"
    here = Path(__file__).resolve().parent
    binary, shim = here / "stoaramactl.bin", here / "repairctl.py"
    pinned(binary, args.binary_sha256)
    pinned(shim, args.shim_sha256)
    pinned(args.worklist, args.worklist_sha256)
    with args.worklist.open("rb") as f:
        body = f.read(12 * 1024 * 1024 + 1)
    if len(body) > 12 * 1024 * 1024 or hashlib.sha256(body).hexdigest() != args.worklist_sha256:
        raise ValueError("worklist pin/size refused")
    rows = batch_lines(body)
    root = args.run_root
    if not root.is_absolute() or root.parent.resolve(strict=True) != root.parent or base not in root.parents:
        raise ValueError("private batch root required")
    if root.parent.stat().st_mode & 0o077:
        raise ValueError("private batch parent required")
    require_space(base, required_bytes(rows))
    os.umask(0o077)
    root.mkdir(mode=0o700)
    exact = root / "batch.jsonl"
    exclusive(exact, body)
    # The old serial run must be naturally drained by the external reviewed
    # gate before this exact batch is dispatched. STOP-A seals new batches.
    require_admission(base)
    spec = importlib.util.spec_from_file_location("batch_credential_shim", shim)
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    env = module.credential_env(fleet=True)
    pinned(binary, args.binary_sha256)
    pinned(exact, args.worklist_sha256)
    require_space(base, required_bytes(rows))
    require_admission(base)
    started = time.monotonic()
    with (root / "run.log").open("xb") as log:
        run = subprocess.run([str(binary), "collation-v2", "run", "--worklist", str(exact),
                              "--scratch", str(root / "scratch"), "--results", str(root / "results.jsonl"),
                              "--recovery-scope", "--hour-workers", str(len(rows)),
                              "--cpu", "6", "--net", str(args.net), "--profile"], env=env, stdout=log, stderr=log)
    if run.returncode != 0:
        raise ValueError("batch run failed; reconcile exact results, do not retry")
    results = published_results((root / "results.jsonl").read_bytes(), rows)
    # No registration after a failed/ambiguous group; successful peers' exact
    # results remain evidence for a separate reconciliation. A STOP arriving
    # during the admitted group does not interrupt its verified registration.
    if (base / "FLEET-SEAL").exists():
        raise ValueError("incident seal present; reconcile")
    for hour, (line, n) in rows.items():
        if (base / "FLEET-SEAL").exists():
            raise ValueError("incident seal present; reconcile")
        work = root / (hour + ".jsonl")
        exclusive(work, line)
        pinned(binary, args.binary_sha256)
        before = time.monotonic()
        register = subprocess.run([str(binary), "collation-v2", "register", "--worklist", str(work), "--profile"],
                                  env=env, capture_output=True)
        exclusive(root / (hour + ".register.log"), register.stderr)
        summary = json.loads(register.stdout.strip().splitlines()[-1]) if register.stdout else {}
        if register.returncode or summary.get("hours") != 1 or summary.get("registered") != 1 or summary.get("already_registered") != 0 or summary.get("manifest_missing") != 0:
            raise ValueError("exact batch registration refused; reconcile")
        receipt = {"hour_id": hour, "state": "registered", "src_bytes": n, "run_s": results[hour]["seconds"],
                   "reg_s": round(time.monotonic()-before, 3), "result": results[hour], "register": summary}
        exclusive(root / (hour + ".receipt.json"), json.dumps(receipt, sort_keys=True).encode()+b"\n")
        print(json.dumps({"hour_id": hour, "state": "registered", "src_bytes": n}), flush=True)
    print(json.dumps({"hours": len(rows), "source_bytes": sum(n for _, n in rows.values()),
                      "wall_s": round(time.monotonic()-started, 3)}), flush=True)


if __name__ == "__main__":
    try:
        main()
    except (ValueError, OSError, KeyError, TypeError, IndexError):
        raise SystemExit("bounded exact batch stopped; preserve evidence and reconcile before further admission") from None
