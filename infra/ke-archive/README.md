# KE archive: clockless Keep Everything recordings onto R2

Batch pipeline for PLAN.md 337: the 15 KE recordings without a usable clock
profile (328, 337, 349, 352, 355, 401, 407, 408, 410, 411, 418, 428, 431, 432,
434). It replaces the hand-wired `~/ke-archive-unit` flow on Sunny.

```
python3 -I infra/ke-archive/ke_archive.py plan      # live, read-only plan per recording, largest first
python3 -I infra/ke-archive/ke_archive.py run --units 6 [--recordings 428,431] [--order largest|given] [--worker IP ...]
python3 -I infra/ke-archive/ke_archive.py parity --worker IP   # decide-only E5 parity, nothing staged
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
   `classifier85_reject_only_v2.decision`. The join rule is ruling (b): the
   measured rule (`false-join-e5-20261130/scripts/runcls.py:84`, join = nomination,
   approved at 0.067476%) with PLAN.md 337's split. A nominated seam joins on
   `continuous`, `jump` or `low_motion` with equal media. Overlap, unknown
   verdicts and errors stay split, and so does any seam the shipped collation
   itself would split (`shipped_hold`, ported from `backend/internal/collation`
   with every boundary refusing within 2 µs: packet replay, codec signature,
   previous clip cut short, content span off the catalog span, unknown frame
   duration, unplayable; and any clip whose key or SHA-256 repeats in the hour).
   Seams that cross a capture attempt also split. On the
   measurement's 461 labelled seams (`testdata/e5-measured-labelled.tsv`), that is
   exactly the measured joins less the 23 overlap ones. Mooney's final ruling
   (b2, 2026-12-02) adopts it because it joins strictly fewer real skips (88 vs
   102); a nominated `jump` or `low_motion` seam stays joinable (Deniz, Nov 26:
   "safety is important not to stitch things that are actually skips in time..
   but otherwise do relaly want things as stitched as possible"; Nov 30: "Stitch
   anyway"). Every proof records the rule's source SHA-256, this rule's bound of
   0.080094% per join (all 414 skips and 47 controls, overlap and unknown
   split), and the approved pooled 0.067476% for reference, each with its
   method. A worker whose `e5.py` differs from that SHA-256 halts
   the run.
3. **Build** each multi-clip group with the staged units' continuity_join
   concat (stream copy, faststart).
4. **Prove** each part (`proof.py`). This checks stream parameters and parsed
   avcC, duration, the per-track packet payload SHA-256 chain, per-packet
   timing, and exactly one strict full decode; no other decode runs.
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

## Cloud path (droplet workers)

Sunny stays the controller. It plans, re-checks admission, writes receipts and
proofs, and takes no batch slot. The media work runs on DigitalOcean droplets
in nyc3, beside R2 (`worker.py`). A droplet holds no R2 or database credential.

1. Joins follow the same rule as the home path (step 2 above).
2. Jelly's `r2.py presign` mints one capability per object: a SigV4 query-signed
   URL plus the headers the worker must send. Lifetime is at most an hour.
   - `source` is an exact GET with `If-Match` on the catalog ETag.
   - `create` is a PUT of one `objects/<sha256>.mp4` key, with `If-None-Match: *`,
     length, type and `x-amz-checksum-sha256` all signed.
   - `readback` is an exact GET of a staged key.
   This goes through the Python signer, not the Go `PresignPutCreateOnlyRequest`,
   whose writer admission INSERTs a database row.
3. Capabilities travel from Jelly to Sunny on ssh stdout and from Sunny to the
   worker on ssh stdin, never in argv, logs, receipts or proofs. Worker replies
   carry fixed failure codes. A reply that still contains a URL or signature is
   replaced by `url_leak`.
4. `worker.py build` fetches each clip at its catalog size and SHA-256. It then
   runs the same pinned E5 chain, builder and proof as the home path
   (`worker.build_unit`) and returns seams, groups and part identities.
5. After `still_eligible`, `worker.py stage` PUTs each part (at most one PUT,
   4.995 GiB; a larger part is refused and its clips stay raw). It then reads the
   part back in full, and Sunny checks Jelly's own HEAD against size, MD5 ETag
   and checksum. The proof goes up through the Jelly relay, as in the home path.
6. R2's guards are proved against real R2 using 64-byte `guard-probe/` objects
   only, never a part:
   - `guard --create-fixed` (the canary) creates the one fixed probe object;
   - every cloud run first proves again, from each worker, that a fresh probe key
     refuses a body that differs from its signed checksum (400) and a request
     missing the signed `If-None-Match` (403), and is still absent afterwards;
   - it also proves that the fixed probe refuses a second create (412) and a stale
     `If-Match` (412), and reads back exactly.

   Every proof is logged in `~/ke-archive/guard-proofs.jsonl` with its keys. Any
   other answer, an identity mismatch, or a worker contradiction
   (`readback_mismatch`, an HTTP refusal of a create or read-back) writes
   `~/ke-archive/HALT`. No run starts again until a person reviews it and removes
   that file. Each upload is journaled (`putting`, then `staged`) in
   `~/ke-archive/staged-objects.jsonl` before its proof, so an orphan is always
   findable.
7. `run --build-only` does everything except stage. Its receipts go under
   `~/ke-archive/dry/` and are never indexed, so they decide nothing.

The droplet E5 runs the linux build of the same `e5win` source (`build-e5win.sh`,
pinned in `pins.py`) on the pinned FFmpeg N-126239, not on the Mac toolchain E5
was measured with. Before any droplet output is staged, `ke_archive.py parity
--worker IP` reruns E5, deciding only, on every seam the hand-built units decided
on the Mac. It passes only when every verdict and nomination agrees. `run
--worker` refuses to start without a passing report for each worker, and halts if
a worker's FFmpeg, ffprobe, e5win, platform or code revision differs from that
report. Every proof and receipt records the hashes it ran with. Droplet host keys
are pinned (`StrictHostKeyChecking=yes`).

## Deploy and run

`deploy.sh <commit> [droplet-ip ...]` runs from a checkout and needs only git
and ssh. It unpacks the commit's pipeline files into `~/ke-archive/release` on
Sunny, on Jelly (which runs only `r2.py`) and on each droplet (through Sunny).
It installs the pinned linux `e5win` on the droplets.

`com.stoarama.ke-archive.plist` runs a cycle on Sunny every 15 minutes for the
droplets in `~/ke-archive/workers`, one line per unit slot: a droplet listed N
times runs N units at once (6 per AMD s-8, which keeps its CPU saturated).
A cold R2 object can take minutes to read, so the controller warms ahead: a
one-byte read of every clip of the first two waves a minute before the first
dispatch, then at each dispatch the unit two waves later. A one-byte read warms
the whole object for any reader. Scaling means editing that file, and with an
empty file nothing runs. A transient unit is skipped and retried next cycle;
three in one run stop it. On a droplet one process works on a unit at a time. launchd never overlaps a job
with itself, and a lock refuses a second controller. The home path,
`ke_archive.py run` without `--worker`, stays as the fallback under
`darma run --slot`.
