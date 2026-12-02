# KE archive: clockless Keep Everything recordings onto R2

Batch pipeline for PLAN.md 337: the 15 KE recordings without a usable clock
profile (328, 337, 349, 352, 355, 401, 407, 408, 410, 411, 418, 428, 431, 432,
434). It replaces the hand-wired `~/ke-archive-unit` flow on Sunny.

```
python3 -I infra/ke-archive/ke_archive.py plan      # live, read-only plan per recording
python3 -I infra/ke-archive/ke_archive.py run --units 6
python3 -I infra/ke-archive/ke_archive.py status    # totals from local receipts
```

## What one unit is

A unit is one closed local hour of one recording: its clips that are unpurged,
unretired, in no DB collation output (by membership or by time), in no staged
proof under `joined/ke-no-clock-e5-20261130/proofs/`, in no earlier receipt and
in no hand-built `~/ke-archive-unit` worklist. An hour is planned only 24 hours
after it ends, so late clips land before its receipt is written. At most one
file per local hour comes out, and real gaps stay separate files.

1. **Fetch** each clip through `r2.py get` on Jelly (signed there; If-Match on
   the catalog ETag). A clip is accepted only at its catalog size and SHA-256.
2. **Decide** each seam (`e5.py`). The metadata gate splits a seam first if the
   clips are not catalog-adjacent, have a DB gap, change capture job or lease,
   or skip a capture sequence. Otherwise the shipped E5 chain runs unchanged:
   `cmd/e5win` window, showinfo keyframe flags, then
   `classifier85_reject_only_v2.decision`. A seam joins only on a nomination
   with verdict `continuous` and equal media parameters. Overlap, jump,
   low-motion, unknown and error all stay split. Measured per-join upper bound
   for this rule: 0.0926% (`false-join-e5-20261130` README section 3; E5 pooled
   is 0.067476%). Every proof records both.
3. **Build** each multi-clip group with the staged units' continuity_join
   concat (stream copy, faststart).
4. **Prove** each part (`proof.py`). This checks stream parameters and parsed
   avcC, duration, the per-track packet payload SHA-256 chain, per-packet
   timing, and one strict full decode. One part per unit also gets framemd5.
5. **Stage** each part through `r2.py put` on Jelly. The bytes stream from
   the worker over SSH into one create-only PUT (`If-None-Match: *`,
   server-checked `x-amz-checksum-sha256`), so nothing lands on Jelly's disk.
   `r2.py` gets only the four `R2_*` variables from Jelly's `render.env`.
   Then come a HEAD and a full streamed GET read-back. The part goes to
   `objects/<sha256>.mp4` and its proof to `proofs/<sha256>.json`. Every staged
   object is journaled in `~/ke-archive/staged-objects.jsonl` before its proof
   goes up, so an object whose proof upload failed can be found.
6. **Receipt** per unit in `~/ke-archive/receipts/<recording>/<unit>.json`,
   indexed in `~/ke-archive/receipts/index.jsonl`.

Single clips are never uploaded: they stay as raw. A part that fails its
proof is not staged, and its members stay raw (receipt status `partial`).

## Pins

`pins.py` holds the SHA-256 of every shipped file that runs: continuity_join
and its imports, the V85r runner, the vetoes and the policy tree. These are
exactly the hashes that measured E5 (`false-join-e5-20261130`) and built the
staged 349/428/431 units. `e5win` is pinned the same way. Its source is
`e5win.go`, built in the v85r producer module at `52b630da`. A different byte
stops the run before any import.

## Safety

- DB: read-only, via Jelly `~/stoarama-gss-freeze/sqlro.py`. No write exists.
- R2: `r2.py` writes only `joined/ke-no-clock-e5-20261130/{objects,proofs}/`,
  never replaces an object, and has no delete. Credentials stay on Jelly.
- NAS: untouched.
- Right before any upload, admission is re-checked with the plan's own exclusions
  on live rows (identity, coverage by membership and time, receipts, staged
  lineage, hand-built worklists).

## Where it runs

The worker reaches the outside through two seams in `ke_archive.py`. `r2_cmd`
carries every R2 operation (source fetch, create-only stage with full
read-back, lineage) as the `r2.py` CLI, and `sql` carries every read-only DB
query. Today both go to Jelly over SSH. A worker beside R2 changes only
`r2_cmd`, so that it runs the same `r2.py` locally with the four `R2_*`
variables. Nothing else in the pipeline moves.

## Deploy and run (Sunny)

`deploy.sh <commit>` runs from a checkout and needs git and ssh only. It
unpacks the commit's pipeline files into `~/ke-archive/release` on Sunny and on
Jelly (Jelly runs only `r2.py`). On Sunny it also copies the pinned `e5win`
into `~/ke-archive/bin/`. `com.stoarama.ke-archive.plist` starts a cycle every
15 minutes under `darma run --slot`. launchd never overlaps one job with
itself.

Throughput is bounded by the home WAN, which all minis share (December 2:
about 4–5 MB/s down and 4–6 MB/s up). Each stitched byte crosses it three
times: source download, upload, and read-back.
