# KE archive: clockless Keep Everything recordings onto R2

Batch pipeline for PLAN.md 337: the 15 KE recordings without a usable clock
profile (328, 337, 349, 352, 355, 401, 407, 408, 410, 411, 418, 428, 431, 432,
434). It replaces the hand-wired `~/ke-archive-unit` flow on Sunny.

```
python3 -I infra/ke-archive/ke_archive.py plan      # live, read-only plan per recording, largest first
python3 -I infra/ke-archive/ke_archive.py run --units 6 [--recordings 428,431] [--order largest|given] [--worker IP ...]
python3 -I infra/ke-archive/ke_archive.py identify [--worker IP]   # which registered E5 instrument it is; exit 1 if none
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
   anyway"). Every proof records the rule's source SHA-256 and the instrument
   that decided it, with that instrument's own bounds (see Instruments below).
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
   The relay requires exact size, ETag, checksum and metadata both before and
   after the full read-back; its successful receipt must also match the local
   file. A proven staged identity or create-guard contradiction (including a
   conflicting immutable proof) exits 4 and latches HALT for either the home or
   cloud path. Transport failures and correctly declared short reads remain
   transient; no extra PUT or GET is attempted inside the relay. A failed proof
   writes no unit receipt or index entry. Existing stored-proof lineage
   exclusions are unchanged; reconcile unresolved objects and proofs before
   reviewing any HALT clearance.
6. **Receipt** per unit in `~/ke-archive/receipts/<recording>/<unit>.json`,
   indexed in `~/ke-archive/receipts/index.jsonl`.

Single clips are never uploaded: they stay as raw. A part that fails its
proof is not staged, and its members stay raw (receipt status `partial`).


## Exact local canary (separate approval)

The ordinary batch path is unchanged. For one explicitly approved Sunny unit,
`plan --recordings 407 --order given --unit ID` emits its exact canonical
`unit_sha256`, ordered source `clip_ids` and the complete unit. Planning reads
live catalog and proof lineage and may update the local lineage cache; isolate
that cache and other state copies when performing read-only incident validation.
Approval must bind the initial first joinable unit and its digest, not a
replacement digest obtained after a refusal.

Only after the separate incident review, approved pinned Sunny/Jelly release,
instrument checks and human HALT clearance, the exact canary invocation is:

```
python3 -I infra/ke-archive/ke_archive.py run --recordings 407 --order given --units 1 \
  --canary-unit APPROVED_ID --canary-unit-sha256 APPROVED_SHA256
```

The existing run lock is held while replanning and matching the first joinable
unit and digest. The canary requires the registered Sunny Mac instrument, one
recording and one unit, no workers or build-only mode. It writes no other
raw-only receipts, prewarms no other unit, and never enters the batch loop.
A unit can still produce several parts; review its input and maximum part
count first. Before any upload every part must pass its normal proof, fit one
PUT, identify the approved ordered source groups, and have an absent media
and proof key. A newly created media and a newly created proof must each
return their exact verified receipt. An existing key at preflight, or a
verified existing/412 result at staging, halts before proof/receipt adoption;
if its read-back instead fails transiently, no adoption occurs either. A
failed part or source refusal writes no unit receipt or index entry. A
transient during unit work exits 75 and may have left a journaled orphan; do
not automatically rerun. Refusal exits 1, contradiction latches
HALT and exits 2, and only an exact staged unit receipt exits 0. Reconcile
any orphan separately, never adopt it. Every further unit requires separate
approval; this mode does not clear HALT or grant publication, registration,
survivor or deletion eligibility.

## Pins

`pins.py` holds the SHA-256 of every shipped file that runs: continuity_join
and its imports, the V85r runner, the vetoes and the policy tree. The
decision, builder, veto and policy hashes retain the original E5 measurement
(`false-join-e5-20261130`) and staged 349/428/431 identities. The delivery-only
`best14_ledger.py` import was independently reviewed for generation-3
supersession compatibility: SHA-256 `bfd8b0fb3fee11fcf7f03260a41e8ff5d6073a7da4be09faf7f7357c15076938`
became `f7b65e848db8466ea34ea24c2f8b8fd56f191ec1eff2b319b0427a350498752f`.
The actual imported veto pairs, source enum, asset reader, and E5 deciding and
building code are unchanged. This is not a new measurement or a widened bound.
`e5win` (source `e5win.go`, built in the v85r
producer module at `52b630da`) is pinned by the instrument registry with the
other tools: a different byte is refused as `unregistered_instrument` at unit
start, which halts the run.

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
in nyc1 (`worker.py`). A droplet holds no R2 or database credential.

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

   Every guard proof is logged in `~/ke-archive/guard-proofs.jsonl` with its keys.
   The fixed-object guard read is one shot. For a staged media part only, a
   correctly declared short body or dropped connection may resume at the exact
   byte reached under the same signed If-Match (at most three GETs, before the
   capability expires; never another PUT). All responses must carry the exact
   ETag, Content-Length and, for a resume, 206 and the exact Content-Range.
   Any returned SHA-256 checksum or metadata header must also match the
   expected object. Only the full expected size and SHA-256 plus Jelly's independent HEAD allow
   staging. Short reads exhausted within that budget or server/network failures
   are transient, with no proof or receipt for the failed part. Wrong response
   shape, full-length wrong digest, a non-5xx read-back refusal or a contradictory
   create guard writes `~/ke-archive/HALT`. No run starts again until a person
   reviews it and removes that file. Each upload is journaled (`putting`, then
   `staged`) in `~/ke-archive/staged-objects.jsonl` before its proof, so an orphan
   is always findable. Read-back failures and retries record expected identity,
   HTTP statuses, declared length, safe ETag, byte counts and SHA-256 of the
   bytes the worker received, without storing signed URLs. Diagnostic rows do
   not establish coverage or permit orphan adoption.
7. `run --build-only` does everything except stage. Its receipts go under
   `~/ke-archive/dry/` and are never indexed, so they decide nothing.

## Instruments

An E5 verdict depends on the machine that computes the frame window: swscale
picks its SIMD path by CPU features, so the same FFmpeg on another CPU
generation, or another FFmpeg, can tip a near-tie seam. `instruments.py`
registers each instrument this archive may decide with. Each entry pins the
FFmpeg, ffprobe, `e5win` and `e5.py` SHA-256, the platform, the Python version,
the CPU model and a SHA-256 of its feature flags. Each also carries that
instrument's own measurement on the 461 labelled seams, unchanged `runcls`
harness, every source verified by SHA-256:

| instrument | machine | skips joined | controls joined | per-join bound | approved method on this instrument (reference) |
|---|---|---|---|---|---|
| `droplet-x86-20261202` | DigitalOcean s-8vcpu-16gb-amd (AMD family 23 model 49), image 255376831, FFmpeg N-126239 | 90/414 | 37/47 | 0.081730% | 0.068673% |
| `mac-homebrew-9.0.2_1` | Sunny, Apple M1, Homebrew FFmpeg 9.0.2_1, Python 3.15.2 | 88/414 | 37/47 | 0.080094% | 0.067476% |

Sunny's 2026-12-02/03 re-measure initially failed (88/414 skips, 36/47
controls, 0.083011%): one control (`ctrl-407-001`) hit a proven concurrent
classifier-import setup race, before a decision was made. The original is
retained unchanged. Independent review authorized one binding retry of the
setup fault with the same pinned code, instrument and frozen source bytes.
All 460 good rows were retained byte-for-byte; that one control was
recomputed and its frame evidence matched exactly. The completed labelled
set has 461 unique rows and zero errors; every verdict and nomination
reproduces the reference. [Mac labelled TSV](testdata/e5-mac-homebrew-9.0.2_1-labelled.tsv)
records the original failed and completed row-set digests and the reviewed
diagnostic receipt digest. The preserved evidence is in
`records/finish-plan-20261117/parallel-savings-20261128/ke-stitch/sunny-remeasure-diagnostic-20261203/`.
The Mac bound is only for the clockless KE archive,
never for clocked stitching, delivery or Best-14.

Mooney's ruling (2026-12-02): "Cloud-built units carry their own measured
bound: 0.081730% (90/414 skips joined, 37/47 controls), recorded per unit
together with the instrument id. Mac-built units keep 0.080094% (88/414,
37/47)." The tests reproduce every bound from that instrument's labelled TSV
in `testdata/`.

A worker computes its fingerprint at every unit start and refuses
(`unregistered_instrument`, which halts the run) unless it equals a registered
one exactly. The controller re-identifies the reported fingerprint before it
writes a receipt or a proof, and halts if a worker runs another code revision
than the controller. Every receipt and proof records the instrument
(`join_authority.instrument`: id, fingerprint, measurement, and each bound with
its counts, Clopper-Pearson components and prevalence source). A unit with no
candidate seam, or whose source was refused, was decided by no instrument and
says so (`instrument: null`). Any change to the pinned tools, the CPU generation or
`e5.py` means a re-measure and a new registry entry before staging.
`ke_archive.py identify --worker IP` checks a droplet before it is used.
Droplet host keys are pinned (`StrictHostKeyChecking=yes`).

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
