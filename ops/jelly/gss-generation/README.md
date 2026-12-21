# GSS generation publication

`republish-cycle.sh` is the Mooney-side orchestrator for the public Global Street
Scores video registry. `gss_gen.py` is the Jelly-side stage and pointer tool.
These are source snapshots of the operator scripts, not a deployment mechanism.

A publication moves two pointers: the gzip-compressed `public/current.json`
registry in object storage, and the singleton `gss_public_generation_pin` row
used by the API during the NAS cleanup fence. The candidate's immutable
`generations/<id>.json` registry names the parent it was built from. Both the
parent and candidate must be staged, and the exact registry bytes must match
whichever generation `current.json` names.

## Command contract

The publisher and stager must use the same version of the scripts. The old
one-ID `swap` and `rollback` commands are intentionally no longer supported.

```text
gss_gen.py stage DIR --ledger-sha256 SHA
gss_gen.py verify GENERATION
gss_gen.py swap ATTEMPT_ID EXPECTED_PARENT CANDIDATE --ledger FILE --ledger-sha256 SHA
gss_gen.py rollback ATTEMPT_ID EXPECTED_CANDIDATE PARENT [--ledger FILE --ledger-sha256 SHA]
```

The cycle exports `GSS_LEDGER_SHA256`, the controller's reviewed digest of
`best14-days.tsv`, and refuses to start unless that exact file on disk hashes to
it. `FILE` is relative to `~/stoarama-gss-freeze` unless absolute; a swap sends
the candidate's build-local copy (`gen-ledger-<id>/best14-days.tsv`).

A forward swap requires both pointers to name the expected parent. A rollback
allows either pointer to already name the parent, but refuses any generation
outside the exact candidate/parent pair. Object writes use the ETag returned
with the object bytes as `If-Match`; the pin write is #705's atomic Best-14
cutover (see below). Both exact pointers are read back before reporting success. On a
failed forward operation, the stager attempts conditional recovery while
holding the same Jelly-local lock. It never claims success for an unresolved
write.

The controller supplies a fresh UUID (32 lowercase hex characters) for each
attempt. Under `generation.lock`, Jelly durably records the exact parent and
candidate before a swap can write either pointer. A rollback first durably
cancels that attempt, before initializing external clients and **even if
both pointers still name the parent**. A failed client initialization is
unresolved, not a successful rollback. An
original SSH command delayed behind the rollback cannot start later. The
`generation-attempts/` records must be retained; IDs cannot be reused, and a
cancelled ID cannot be rebound to a different pair. Mooney records each ID and
pair in `gss-delivery/cadence/attempts/` before a remote swap is possible.
Failure to persist the
cancellation returns 8 rather than claiming rollback. Retrying recovery uses
the original attempt ID, not a new one. After the exact-parent check and
before either pointer write, the forward attempt durably becomes the owner
in `generation-transition.json`. A rollback can move the pointers only for
that owner; a non-owner can verify an already-restored parent but cannot undo
a newer attempt, even if it used the same candidate. Both the attempt records
and the transition-owner file must be retained.

Before crossing either pointer-write boundary, the transition file durably
records which store may have a write in flight. The R2 pointer PUT disables
AWS CLI automatic retries (one total attempt). Only a definite command
response clears the pending marker. If a response is lost or the process
dies, matching reads of either pointer do **not** prove that an accepted
request has drained. Verification, rollback and subsequent publication
remain blocked while the pending marker exists. A delayed write could still
arrive and change a pointer; recovery must account for that uncertainty at
the destination, not restore the old ETag or report success based on a
point-in-time read. Durable records are read directly: only a missing file
counts as absent, not a filesystem I/O or permission error.

## The pin write carries the Best-14 ledger

Since #705 the keep window is the served generation's live Best-14 ledger, and
`0290_keep20_ledger_window_authority.sql` refuses **any** movement of
`gss_public_generation_pin` — forward or rollback — to a generation with no
completed `nas_cleanup_best14_loads` row. A bare `UPDATE` therefore fails, and it
used to run after `current.json` had moved, splitting the two pointers.

`gss_gen.py` now makes the pin write the one supported activation:
`stoaramactl nas-best14-days cutover --days FILE --expected-sha256 SHA
--from OLD --to NEW`, which records the reviewed ledger and moves the pin in a
single transaction. The CLI's receipt is read inside the same pending marker the
old UPDATE used, so a nonzero exit, a lost response or a receipt naming another
movement stays unresolved (exit 8) instead of clearing the marker.

The reviewed bytes are proven before anything is written:

* `stage` hashes the build's own `best14-days.tsv` against `--ledger-sha256`,
  checks 14 consecutive days per recording, and requires every recording's
  window to equal the window the staged registry's own metadata asset serves —
  the first asset upload and hold insert happen only after that passes;
* `swap` repeats the proof against the staged registry before its first pointer
  write, so a build missing its ledger, carrying another build's, or carrying a
  build whose days moved is refused with exit 3 and no pointer touched.

A rollback needs no ledger when the parent is still backed: 0290's guard proves
the parent has a load before any pin can name it, so the reverse move is the
plain conditional UPDATE. A first activation whose parent has no load can pass
the reviewed parent bytes (`--ledger`), and the reverse leg then records them in
the same transaction — after which no reachable state has an unbacked pin.

The cycle also holds a Mooney-local lock across the build, swaps, gates, and
ledger publication. It arms rollback before invoking the remote swap, so a
lost SSH response is treated as an uncertain write. It checks the preview,
viewer, download, ledger and availability gates, then verifies both pointers
again before and after copying the ledger. Before replacing ledger records,
the cycle persists a manifest of which originals existed and hashes of the
original and candidate bytes. Copies are verified and atomically replaced.
Recovery restores recorded originals from verified backups; a missing or
unreadable backup is an error, never evidence that the original did not exist.
If restoration cannot be verified, return 8 and retain the backups, manifest,
and Mooney lock until reconciliation.

| Cycle exit | Meaning |
| --- | --- |
| 0 | Candidate and ledger published; both pointers verified. |
| 3 | Forward precondition/availability refused; no forward write attempted. |
| 4 | Publication failed; both parent pointers verified and any replaced ledger restored. |
| 8 | Unresolved divergence or unavailable publication lock: pointer or ledger state requires reconciliation before retry. |
| Other nonzero | Pre-swap failure, e.g. build, stage or offline check. |

An exit 8 is not a successful rollback. Every unresolved cycle retains the
Mooney publication lock, even if ledger replacement has not begun. Stop publication attempts until the
actual pointer identities, any outstanding request, and ledger status are
accounted for. Do not use an unconditional pointer write to repair a conflict.
Only if no pending write remains and the state is still within the original
candidate/parent pair can the same owner-bound conditional rollback be
retried. A pending write requires a separately reviewed recovery that proves
the request drained or is fenced at its destination; do not erase the marker
on the strength of a readback, timeout or elapsed wall time. An unrelated
generation requires a separate recovery decision. An interrupted cycle
may leave `$HOME/.stoarama-gss-cycle.lock` in place; only remove that directory
after confirming the cycle is no longer running and reconciling its pointers
and ledger. The Jelly `generation.lock` file uses an OS lock and should not be
removed. These locks serialize cooperating local writers, not arbitrary external
writers. The object and SQL stores do not share an atomic transaction; the
conditional writes and readbacks detect conflicts and explicitly report when
reconciliation is not proven (they cannot prevent every external race or an
untrappable process termination).

## Sunny's 419 launchd publisher

`publish-job.py` here is the reviewed source of
`~/stoarama-delivery-jobs/bin/publish-job.py` on Sunny. It accepts one
controller-reviewed candidate and runs the cycle above; it is the only thing that
may request a 419 publication.

`preflight` is read-only and is what a pre-publication check runs:

* both pointers must be live and agree, and `current.json` must be the candidate
  parent's own registry;
* `$G/best14-days.tsv` must hash to `LEDGER_SHA`, and the installed cycle must
  carry the `GSS_LEDGER_SHA256` handshake (otherwise it predates this release);
* the database must have #705's `nas_keep20_publication_ready`, and the pin must
  serve a completed Best-14 load **with the reviewed digest** — the pin's
  generation alone proves nothing about the keep window.

`check_candidate` (run again inside the claim, and once more at `preswap`) then
requires:

* the candidate build under `candidates/` carries `generation/best14-days.tsv`
  with exactly the reviewed bytes — that is what the cycle ships and Jelly
  re-hashes before its first upload;
* the parent is ready, so a rollback has a served ledger. The **candidate's**
  load is deliberately not required: it cannot exist before the swap, and the
  swap's atomic cutover records it with the pin. Requiring it would reintroduce
  the deadlock this release removes;
* the removed inputs are exactly the receipted eligible runs, the added files are
  exactly their receipted outputs, and no unrelated retained 419 file moved.

`run` passes `GSS_LEDGER_SHA256=LEDGER_SHA` to the cycle. Nothing here writes a
pointer; the claim, the cycle, and Sunny's `preswap` gate do.

## Offline validation

```sh
sh -n ops/jelly/gss-generation/republish-cycle.sh
python3 -I ops/jelly/gss-generation/test_generation.py -v
```

The tests use in-memory object storage and an in-memory pin that, like 0290,
moves only onto a generation with a completed load, and run the shell cycle with
isolated temporary files and fake network commands. They cover the reviewed
ledger's digest and window binding, a missing/substituted/other-build ledger
writing nothing, the cutover receipt, and rollback with and without a parent
load. No production credentials, remote commands, storage or database are
accessed.

### Exact additive roster (draft; not an activation approval)

Keep the existing publisher as the only caller. An additive build is a separate
explicit request type, not a relaxation of the 419 rollout. It preserves every
parent file entry, every old per-recording asset descriptor, metadata/catalog,
readiness/growth record and the exact parent Best14 date/grade/coverage rows.
No parent stream is rebuilt. New source metadata, QA, output evidence and,
when applicable, the per-stream join-gate evidence must be reviewed first.

The offline builder accepts the additional flags on its existing `--ledger`
mode:

- `--add-recordings REQUEST.json --adds-sha256 SHA`: version 1 envelope with
  exact `parent_generation`, `parent_registry_sha256`,
  `parent_ledger_sha256`, `parent_hours_sha256`, `parent_streams_sha256`,
  `parent_grades_sha256` and `additions` (1–20 exact new recording/stream
  pairs). Each addition binds `qa_sha256`, `output_proof_sha256`,
  `join_mode` (`split_only` or `clock_gated`), optional
  `join_gate_sha256` (required for clock-gated), reviewed source
  `metadata` (id, stream_id, name, timezone, source_hours, source_clips,
  and any other measured metadata), `catalog` (id, stream_id, name,
  folder or null, geographic naming metadata) and exact verified
  `files` (id, key, size_bytes, sha256, etag, path). The source-hour and
  source-clip counts are reviewed actual accounting, not values copied from
  another camera. Unknown historical accounting is explicitly disclosed.
- `--parent-ledger`, `--parent-grades` and `--parent-coverage`: the
  immutable served input copies, matching the request digests.
  `--best14` and `--grades` carry the old rows unchanged plus each added
  recording's exact 14 local dates, including disclosed gap days.
- `--add-evidence DIR`: exact reviewed QA/output/optional join evidence
  bytes named `SHA256.json`. The builder binds the evidence and verifies
  the new file set against the existing actual collation ledger and live
  listing. A digest alone is not a quality or join decision. Initial
  admissions use registered proven collation outputs; parent-bound
  clock-prestitch proofs are not reinterpreted for an unpublished camera.
- The existing `--out BUILD/generation --ledger-out BUILD/ledger` or
  `--dry-run` path writes the exact parent/additive ledgers and artifact
  manifests. Mirror the verified parent assets under `BUILD/in/assets`.
  `additive_roster.py seed-sql --add-recordings REQUEST.json --adds-sha256 SHA`
  prints the exact read-only catalog join for source metadata review; it
  does not connect to the database.

The sole Sunny `publish-job.py check-additive BUILD REGISTRY_SHA ADDS_SHA
LEDGER_SHA GRADES_SHA` is read-only. It rechecks exact live parent/pin/ledger,
parent local record digests and old coverage rows, all additions' catalog
ownership, all candidate assets/identity, and the exact transition-hold and
custody gate. This draft **cannot activate an additive roster** until the
separately reviewed PR D installs and proves the live
`nas_gss_additive_transition_ready(text,text,text,text)` guard (parent,
candidate, reviewed additions digest, candidate ledger digest). That guard
must cover the actual pin writer as well as the publisher, require transition
holds on all historical sources and permanent sample/keeper protections,
verified finished Best14 copies and NAS pad custody, and refuse a direct pin
cutover without them. An absent guard is a hard refusal, not a bypass.

Only after separate execution GO, exact cost review and the guard proving
ready may the same publisher accept `submit-additive` with those digests.
The existing claim, cycle lock, staged registry readback and conditional
swap/rollback run unchanged in ownership, with a distinct candidate ledger;
the parent ledger/grades remain untouched until post-swap proof. No new
queue, pointer writer, hold release or raw-delete permission. Rebase against
any newer publisher/authority migration before merge. Offline fixture tests
cover 60+1 and 60+20, DST, gaps, viewer/download and exact parent retention,
stale and tampered inputs; the disposable database test exercises the
existing additive cutover/rollback primitive only, not PR D authority.
