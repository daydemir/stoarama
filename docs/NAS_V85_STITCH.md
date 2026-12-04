# NAS-local V85r pilot (ships disabled)

This worker runs **inside `stoarama_pull.py`**, in the existing NAS container.
The single-file R2 client release already contains it; no second service or
scheduler is installed. This change does not publish/promote a client release,
deploy the API, change production data, or enable a scope.

## Scope and policy

Owner decision (2026-11-10): ship the **rebuilt V85 pipeline as V85r**. Every
new task, result, output and repair proof uses policy `v85r`, revision
`v85r-rebuilt-1`; historical frozen witnesses retain their original statuses.
The versioned output folder is `_V85r_keep28`. No production scope is seeded.

`clients/nas-pull/v85r/manifest.json` pins every recovered classifier file,
rebuilt `cached_actual_span_features.py`, identity-only veto projection, recovered SDK source and
rebuilt Linux amd64 evaluator by SHA-256. `build.py` uses Go 1.26.5, CGO off,
GOAMD64=v1, trimpath and a stripped deterministic binary, then embeds the
complete compressed package in the self-updating single-file client. The
client pins the compressed bundle and manifest, checks exact member membership,
and hashes every installed member before use. It never executes recovered code
from an arbitrary `/tmp` path; historical imports are mapped inside an isolated
child. Rebuild with `python3 clients/nas-pull/v85r/build.py` and review source,
manifest, client and server-pin changes together. No artifact release is needed.

Evidence: 49,855/49,855 replayed decisions exact; 453/453 cached contexts exact;
853/853 fresh nominations agree. Two fresh statuses and decoder-error fields
differed. This is **not complete reproduction** of all 73,843 October rows:
23,988 original feature rows remain missing, and the fresh evaluator is rebuilt
from a later recovered SDK. The owner explicitly chose this distinct policy.

The server imports only the exact October JSONL (`5b2765ecb4f6483c8e48b5a6c958c7c0d8082764d4da57901626a22569c6346b`,
73,843 rows / 52,462 nominations; gzip pin `dbac9a28d62d35138163eb9fec7da6b5481b04a167c2522dd1dcf665f25b0f46`).
The body and source71/human12/visual6 vetoes are now recovered. The exact
export includes 5,283 non-nominated rows without diagnostic hashes; those rows
remain importable as frozen denials/unknowns. A nominated row always needs a
valid diagnostic hash. Full server import and independent client indexing of
all 73,843 rows were exercised against the recovered bytes. The client still
independently hashes/indexes the full export. Frozen lookup requires ordered
clip ID + SHA-256 + size. Current metadata and actual bytes feed the recovered
20-second feature producer; short-span replacement requires freshly decoded,
authenticated source contexts. No CLOCK, trimming, spatial-positive promotion,
threshold port or assumed continuity is added.

A join requires a fresh V85r nomination with the recognized unambiguous final
status. An exact frozen witness takes precedence only when the current decision
and status agree. Any status or nomination difference, missing input, unknown
status, measurement failure or decoder error is **HOLD**. Zero extra decoder
errors is deliberately stricter than October tolerance. Negative decisions split
runs. A HOLD also marks both raw endpoints ineligible for retirement, even if
separate verified singleton outputs include them. Server and client independently
enforce that gate. New exact inputs can receive a fresh V85r nomination; they
are never represented as October V85. Known-source and human vetoes apply by
whole hash, visual vetoes by ordered hashes/sizes (including ID aliases).

### FFmpeg pin and search

October recorded `N-126826-gc0e8b139fd-20260924`, ffmpeg SHA
`2388de8e05ad71c913ee1a9c4504a1aa5de09ac100a1de92858dd9ec08e9f98b` and
ffprobe SHA `9b2bac862606a48f5bc36091d38e5334cf241538a6f4cc47c60f68e7973a365c`.
Both exact linux x86_64 executables were recovered from R2's historical custody
prefix `experimental/v85-retired-WORK-custody/20261013/<sha256>.bin`:
ffmpeg **174,165,384 bytes**, ffprobe **173,923,656 bytes**. Whole readback hashes
match October's pins. The search covered recovered evidence, Mooney archives,
session logs, releases and read-only R2 listings through Jelly's existing
credentials. Historical PUT-UNKNOWN receipts supplied the final object keys.
No credentials moved and no R2 objects were changed.

V85r downloads these exact binary artifacts through a scoped, default-off
connection-13 API capability, with exact HEAD identity/If-Match and whole SHA/size
verification, fsync and atomic installation. It never substitutes PATH tools or
the older NAS benchmark build. A missing artifact or wrong hash is HOLD. The
existing benchmark/other media lanes retain their original tool pins.

Every output/repair proof records the policy, package manifest hash, both tool
versions and binary hashes. Tool hash mismatch prevents measurement/build.
The server checks that provenance before registration or retirement.

The embedded policy selects all recordings for the approved stream. Ready hour
units are bounded to 200 clips and 2.5 GB. They include only whole clips inside
the exact scope/keep UTC bounds; boundary-crossing clips retain raw. UTC hour
assembly names avoid DST fold collisions. The worker does not fill capture gaps
or promise one 28-day continuous movie. Missing NAS identities defer their hour
without admitting incomplete source coverage. Other ready units may proceed.

## Verification and retirement

For each supported source/output, software verification checks:

1. Whole input SHA/size and a fresh exact physical raw/sidecar proof.
2. H.264 codec/extradata/timebase identity and positively **no source audio**.
   Audio-bearing, unknown-layout and unsupported packet/frame cases retain raw.
3. Strict source/output decode through EOF with `-xerror -err_detect explode`;
   cryptographic decoded frame hashes/counts/raw presentation PTS conservation.
4. Every video packet payload/size/duration/flags in source order, constant
   source PTS/DTS translations, increasing DTS and exact rational source spans.
   Hidden edit-list packet inventories must also agree. Packet/frame mapping
   must be one-to-one; no count-only inference or Adler32 identity is accepted.
5. A second, seeked strict decode around each joined seam.
6. File fsync, atomic create-only publication, directory fsync, then reopen and
   whole SHA readback. A restart adopts only byte-identical existing outputs.

Media lives in `<raw-root-folder>_V85r_keep28/<recording>/<UTC-hour>/` next to the
raw tree. Raw inventory skips this reserved versioned tree; disk audits still
count it. Packet/frame scratch is bounded to one assembly and removed after the
child exits. Outputs, provenance and source media are preserved. Directory file
descriptors, `O_NOFOLLOW`, same-device checks and Linux parent `/proc/.../fd`
paths confine child reads/writes. Symlinks and conflicting outputs stop work.

Server output rows and proofs are append-only. The worker writes durable local
registration receipts after the server accepts its result. A second readiness
ACK records `completed_no_retirement` and releases the lane. A lost ACK is
reconciled from the SQLite FULL/WAL journal before new work.

NAS-local stitches retain their raw inputs. The API and client refuse
legacy stitch deletion permits, including legacy registered results.
Migration 0214 requires old stitch cleanup plans to be disabled and their
issued permits to have expired before opening the local stitch lane.
Preserve existing SQLite journals, outputs, ledgers and plans. Ordinary NAS
cleanup and R2 retirement retain their separate authority.

## Decoded frame verification

The ordinary audit still strictly decodes each source and each assembled
output independently through EOF. The [original V85r audit](https://github.com/daydemir/stoarama/pull/446)
uses FFmpeg's rawvideo encoder and the framehash muxer to compute SHA-256
for each decoded packet. For the qualified H.264 pixel formats, the same
decode, stream mapping, frame timing and rawvideo encoding feed a
synchronous FFmpeg tee. One branch emits frame metadata before the other
writes the exact packet bytes. There is no pixel-format override. Python
hashes the complete payload of each packet using SHA-256 and writes the
original stream, DTS, PTS, duration and byte count beside the digest.

The verifier requires clean EOF on both pipes, successful FFmpeg exit and
an active build deadline. An incomplete ledger aborts the build before
publication. After a source decode exits unsuccessfully with intact pipe
framing, the original verifier must independently reject the source before
the worker can retain it or try repair. The source and output ledger comparison,
packet inventory, independently seeked seam decodes and durable whole-file
readback still run. Proof builds, their readback checks, repairs, and pixel
formats outside the parity matrix use the original framehash command.

## Dedicated Durham credential

After the dedicated-key deployment and explicit owner approval, an operator
session can issue a key with `POST /api/v1/admin/nas-stitch/key`. The response
shows the token once. Save it through the approved secret workflow. It grants
only the ordinary stitch lease, checkpoint, result and readiness POSTs.
Provision the pinned tools and corpus offline. The existing admin key-ID
revocation route revokes this key independently of connection 13. Older API
binaries cannot authenticate the dedicated key's stored digest.

The operator CLI can issue the same fixed account-47 credential with
`stoaramactl nas-stitch mint-durham-key` using the operator database connection.
Supply the owner authorization reference and an inherited writable pipe from
the approved 1Password sink. The CLI emits the bearer only through that pipe.
The browser and CLI share the one-active-key guard and audit transaction.
Pause both browser and CLI issuance whenever any serving controller lacks
the shared guard, including after a rollback. Resume once every serving
controller runs the guard.
If issuance or vault acknowledgement is uncertain, reconcile the recorded
key ID and vault item before any further issuance attempt.

A result awaiting its durable receipt keeps the shared stitch lane occupied.
If a dedicated key is revoked or expires in that window, the operator status
lists outstanding registrations first and shows each exact plan digest, owner
key ID and abandonment marker. An authorized operator
can record abandonment with `POST /api/v1/admin/nas-stitch/{id}/abandon-registration`
and the exact `plan_sha256` and `reason`. This preserves the output and frozen
result, records who released the lane, and leaves the abandoned hour without a
readiness receipt. Older binaries ignore the marker and can block the lane
again after a rollback.

## Resource controls and restart

One lane runs at **nice 19 / ionice idle**, including Python hashing; missing
Linux priority tools disables the lane. Every FFmpeg decoder/filter uses one
thread. Before a unit and between jobs, require >=384 MiB MemAvailable and cgroup
headroom, load <=1.5 times effective CPUs, a mounted NAS root, and the larger of
the normal pull reserve or 1 GiB, plus 2.2 times source bytes before admission.
The child watchdog checks resources every five seconds and kills its process
group on critical pressure, cancellation, timeout or self-update. Raw remains.
The two-hour server lease is fenced by a random token; an expired attempt can
only resume the same immutable plan. SQLite retains local verified results and
reconciles registration instead of deleting based on guessed completion.

The self-updater sets the existing inventory stop event, which also cancels this
lane. It waits for the lane's active call/children before replacement. Existing
pull, inventory and cleanup behavior does not enable V85r when its switches are
off. Stitch progress/errors ride the heartbeat (`connections.nas_stitch_status`)
and the existing redacted client-log upload (V85/stitch topics included).

The authenticated heartbeat sends `stitch_enabled` to connection 13 from
`NAS_STITCH_ENABLED`. It sends `stitch_deletion_enabled=false` for every client.
The client starts OFF and re-evaluates stitching on every heartbeat, normally
every 30 seconds. `STOARAMA_V85_STITCH_ENABLED=false` vetoes stitching locally.
Any response other than an authenticated explicit enable revokes authority.

Server stitching OFF blocks new leases and cancels the current native child
through the same watchdog as checkpoint `continue:false`. A later ON permits a
new job with a fresh lease.

## Resource admission overrides

The resource gate is checked before every lease and again by the 5s mid-job
refresh. Two container variables adjust it without editing the pinned client:

| Variable | Default | Meaning |
|---|---|---|
| `STOARAMA_STITCH_MIN_MEMORY_BYTES` | `402653184` (384 MiB) | Minimum free memory, integer bytes |
| `STOARAMA_STITCH_MAX_LOAD_PER_CPU` | `1.5` | Maximum load1 per usable CPU, float |

Defaults are exactly the previously hard-coded values, so an unset environment
behaves as before. A non-numeric, non-finite or non-positive value fails the
process at startup with a clear error; there is no silent fallback to the
default. Both variables govern the pre-lease check and the refresh, so a running
job is re-evaluated under the configured limits. A resource hold returns the
exact lease through the checkpoint endpoint before retrying. A failed return
leaves the original lease expiry in force.

## One-stream pilot procedure (operator action after review)

No commands below were run against production for this PR.

1. Use the recovered exact gzip export, verify both compressed/uncompressed
   pins and the manifest census, and verify the bundled source/hash alias vetoes. Do not bypass hash validation.
   Replay/admit a representative production unit with the NAS's pinned FFmpeg
   before scaling the pilot. The synthetic corpus adapter is
   test-only and cannot admit production media.
2. Deploy migration/API and a reviewed client candidate through the existing
   release process. Verify `nice` and `ionice` exist inside the NAS container.
   Use `NAS_VERSION=v85r-server-switch-v1`. Set server
   `NAS_STITCH_ENABLED=true`; leave `NAS_STITCH_DELETION_ENABLED=false`.
   Unset container switches follow the server automatically; no container env
   edit is required. A previously explicit local `false` remains a kill switch
   and cannot be remotely overridden. Verify the next heartbeat enables the lane.
   Leave the existing cleanup master as otherwise required by normal cleanup.
3. With the operator's existing service authentication, import the exact file:
   `stoaramactl nas-stitch import-corpus --input approved85-decisions.jsonl`.
   Choose one stream and one ready hour entirely inside its embedded window.
   Approve a bounded scope (all dates RFC3339):

   ```sh
   stoaramactl nas-stitch approve --stream-id STREAM \
     --start START --end END --approved-until EXPIRY \
     --reason 'Deniz approval reference'
   ```

   Approvals expire within 180 days. Scope bounds are immutable.
4. Check the output hash, source dispositions, recovered-prefix provenance and
   `completed_no_retirement` in `stoaramactl nas-stitch status` and the client logs.
5. Stop stitching with server `NAS_STITCH_ENABLED=false` or
   `stoaramactl nas-stitch pause --scope-id ID`. The heartbeat and checkpoint
   revoke running work when stitching is disabled.

## Limits and estimate

The NAS benchmark (production `nas_benchmarks` id 2) measured 165 seconds for
one recording hour / 60 clips / 237 MB at nice 15: **21.8 recording h/wall h**.
That extrapolates 17,792 remaining recording hours to **34 days** continuously.
This worker adds strict source decode/pixel/PTS and hidden-inventory audits,
uses one decoder thread, and nice19/idle yields to NAS activity. Budget roughly
**5–15 recording h/wall h (49–148 days)** until a representative pilot measures
strict verified throughput. This is an estimate, not a new NAS benchmark.

Deferred work: full-corpus reproduction of missing original features; review
new current-negative bundle revisions; audio-bearing
native runs; unsupported B-frame/edit-list layouts; and automatic import/reuse
of the ~1,103 complete historical V85 hours. Existing R2 V85 presence/ETag and
old publication receipts are not fresh NAS-native verification or deletion
permission. This worker reuses its own exact verified local outputs after a
restart; it does not silently relabel collation-v2, best14 or historic V85.
Local repairs support the existing bounded mdat→Annex B/VUI method, including a
clean prefix before a gap; unsupported FPS/corruption patterns retain raw.
Repaired prefixes are labeled with original/repaired hashes, VUI FPS, frame
count and synthesized timing. They remain outside V85r join admission and **never**
authorize original deletion. Imported R2 repair-ledger copies and subsequent
repair-qualified joins require separate exact provenance/admission work.

## Cleanup integration and review conflicts

Main's #449 source freezes and freeze-generation verdict cache, #451 serial
execution lane / 15-second observation budget, #452 writer-drain retry and
unused execution-lease return, and #450 operations documentation move are
integrated. #453's Jelly cleanup runner is operationally independent; this
worker remains NAS-local. Never build it on Jelly.

No writer fence spans a stitch build. All scratch/output writes stay inside the
new versioned sibling tree; raw inputs are read-only, directory/file descriptors
are pinned, and source/output proofs are freshly read back. Cleanup can acquire
its execution lane even during a slow native tool or source hash. The local
execution-owner signal cancels the native child on its watchdog checkpoint.
Every five seconds the child also checks its exact task/token/plan against the
server; a source freeze on that stream, expired lease, inactive scope/switch,
transport error or missing response stops it. A source retired during the
bounded checkpoint gap cannot be used for a successful fresh source proof;
building never unlinks or writes through a source descriptor. New leases pause
conservatively while any cleanup source freeze exists. Registration replay is
metadata-only and retains already verified outputs.

The explicit future client release is **`NAS_VERSION=v85r-corpus-ua-v1`** (predecessor `v85r-server-switch-v1`),
allowlisted alongside reviewed predecessors, including `v85r-fence-progress-v1`
and `joined-marker-recovery-v1`.
Build that release from merged `main` with this explicit label. Local stitched
media, repairs, proofs and registration receipts use the same alias quarantine,
verified private copy, atomic canonical replacement and crash-safe ledger as
joined delivery. Startup reporting replays their shared quarantine ledger.
Keep both server stitch/deletion switches
off until the separately approved pilot. This work does not stage/promote a
release, mutate production, merge, or deploy.

Regression coverage includes real PostgreSQL freeze/cached-generation changes,
source-write refusal, checkpoint identity/stream/switch behavior, shared reviewed
session gates, retirement refusal on replay, and cancellation of a live native child after
a lane acquisition.
The stitch migration remains **0179_nas_v85r_stitch.sql**, with main's cleanup
freeze migrations 0180/0181. Joined lifecycle fixtures apply them in order.

## Durham R2 handoff

Durham works only on reviewed whole-hour plans backed by R2 and exact raw
custody on NAS connection 13. The read-only planner emits a private manifest
and prints its SHA-256. Review that manifest before import. Import with the
queue paused; imports serialize with each other, not with R2 retirement. Each
input holds its own key lock until commit, so one import takes at most 1,000
inputs; choose `--max-hours` to fit. Older importers and direct SQL bypass
this cap, so roll out the capped importer before importing again. It recomputes the frozen
plan, verifies every catalog identity, and atomically adds
`public.nas_stitch_r2_input_holds` and the corresponding hour rows.

```sh
stoaramactl nas-stitch plan-durham --scope-ids IDS --max-hours N --out HOLD.json
stoaramactl nas-stitch import-durham --input HOLD.json --sha256 SHA
stoaramactl nas-stitch control-durham --enable --max-staging-bytes BYTES
stoaramactl nas-stitch control-durham --pause
```

Four Durham workers claim distinct hours, preferring distinct R2 bytes that
the hour can release. The worker connects directly to the Stoarama API and
the configured R2 origin over TLS. It receives exact GET and multipart-part
capabilities for its own lease. Stoarama creates and completes uploads only
for the unique `stitch-staging/<generation>/<sha256>.mp4` key. The private
attempt and part journals survive a worker restart within the lease.
Ambiguous multipart start or completion keeps the ledger and stage budget
reserved for controller reconciliation. Keep unknown multipart uploads gated.

Durham uses the native Linux ARM64 profile in
`clients/nas-pull/v85r/durham-arm64.json`. The previous production installer
selected the October amd64 profile and ran its evaluator and media tools
through QEMU. The offline ARM64 benchmark used the Debian 7.1.5 media tools and
the evaluator built from the same pinned Go sources. The ARM64 bundle carries
the same corpus and classifier, with both evaluator calls aimed at the native
binary. The worker verifies the bundle, executable machine types and tool
SHA-256 values before requesting a lease. The bundle also pins the resolved
ARM64 loader and shared library hashes. The worker verifies the loaded
dependency set before startup and before building an hour. A package or
library update that changes the set stops the worker until the new build
has been reviewed and replayed. The API binds the profile to the exact
lease attempt. The worker checks that identity on lease, at resume and
before processing. PostgreSQL requires matching output provenance when
issuing a certificate, including when the API is rolled back.

Build the native bundle with Go 1.26.5 and the exact signed-index Debian
`ffmpeg_7.1.5-0+deb13u1_arm64.deb`:

```sh
python3 -B clients/nas-pull/v85r/build_durham.py \
  --ffmpeg-deb "$DEB" --out "$RELEASE/durham-arm64.tar.gz"
```

Merge using `[skip render]`. The R2 controller owns API deployment and
migration 0222. Pause the Durham queue and turn off API stitching before
upgrading or rolling back. Record the serving API revision and migration set
and reconcile expired attempts, stage grants and unresolved multipart
operations before opening a window. Drain leased NAS output copies before
rollback. An issued copy lease can still renew and certify after the API stitch
switch is off. Preserve legacy staged results and their
input holds.

On the existing Debian ARM64 guest, install the signed
`ffmpeg=7:7.1.5-0+deb13u1` package with the reviewed dependencies. Install the
reviewed `stoarama_pull.py`, `durham_stitch.py`, and systemd unit. Put the
profile JSON and generated bundle in the root-owned
`/opt/stoarama-stitch/v85r/`. Keep the private systemd credential, service user,
direct API and R2 origins, and macOS boot cron. The unit clears QEMU and
dynamic-loader overrides and reserves 512 MiB of available guest memory.
Check startup and pin verification with the queue off. Open work only after
the matching API and schema are serving. The NAS-local client and proof
replay use the October profile.

The guest is the `stoarama-stitch` Lima VM on Durham, created from
`clients/nas-pull/durham-guest.yaml` with `durham-start.sh` starting it at
boot. Its 42 GiB disk is the VM's size cap. On every start the template's
provision script masks the apt timers and unattended-upgrades and holds
`ffmpeg` and every package that owns a library ffmpeg or ffprobe loads. The
pins therefore stay valid until a reviewed repin: build a new bundle with
`build_durham.py` from the upgraded packages, review and replay it, then roll
the new profile out with the matching API. Do rollout and pilot work only in
`/var/lib/stoarama-rollout`, never `/var/tmp`, and remove it when the rollout
finishes; every guest start also removes it. The worker itself keeps only the
in-flight hour: it deletes each hour's scratch once its result is recorded or
its lease has expired.

The unit stops after five failed starts in an hour rather than restarting
forever. Workers retry transient errors in-process, so the process exits only
on a pin, credential, state or unexpected error, and a tripped limit stays
`failed` until an operator runs `systemctl reset-failed` and starts it. Rolly's
dead-man (`ops/rolly/finish-deadman`, `--durham-stitch`) alerts whenever the
unit is not `active/running`.

The API grants staged output leases to connection 13 on
`r2-copy-v7-certified-stitch` while both `NAS_STITCH_ENABLED` and
`NAS_R2_COPY_ENABLED` are true. The client leaves the legacy opt-in out of its
request, so a rolled-back API can continue raw copies without leasing staged
outputs. `stoaramactl nas-stitch status` reports the heartbeat version and time,
server switches and maintenance hold in `durham_copy`. Enable the Durham queue
before enabling API stitching. The queue blocks new NAS-local leases, and
Durham waits for existing NAS-local work and outstanding registration to drain.
Keep the queue enabled until the pilot receipt commits and turn off API stitching
before pausing the Durham queue.
It downloads to a private partial, verifies the size and full SHA-256,
publishes create-only, syncs the file and directory, then reopens and hashes
the published file before certifying. The last exact output receipt commits
the hour certificate and releases the input holds in the same transaction.
A failed or held seam, omitted clip, repair, or source identity change keeps
the input holds live. The keep-28 executor still requires fresh exact raw
NAS custody before it may delete a released raw.

Keep the existing writer fence and cutoff in place. Standard R2 retirement
excludes staging keys. A paginated multipart check at startup and before wire
authorization exempts only registered bucket, key and provider upload IDs.
Keep the custody lane gated during rollback and until both executors enforce
holds. Retire staged outputs through the separate controller command after
certification, read and write grant drain, a live drained writer fence,
a fresh exact-bucket conditional DELETE proof, and dependency checks.
The current provider proof applies to unversioned objects. An ambiguous
delete retains its one-shot intent and blocks fence removal and conflicting
dependencies until the controller observes absence. For NAS raw cleanup,
reconcile legacy staged absence receipts once with the current command to
record a strict HEAD confirmation alongside the original observation.

The same reconcile command can record absence for an aborted stage, including
one from an earlier attempt. It requires the exact stage identity, writer
drain, an empty multipart listing for the key, and HTTP 404 from HEAD. An
abort after possible multipart completion remains held because that request
can still have an unresolved outcome.

```sh
stoaramactl nas-stitch retire-durham-stage --object-id ID --sha256 SHA --apply \
  --conditional-delete-proof PROOF.json --expected-delete-proof-sha256 PROOF_SHA
stoaramactl nas-stitch retire-durham-stage --object-id ID --sha256 SHA --reconcile
```

### Release certified raw on the NAS

The Durham producer always sends `retirement_held: true`. The connection-13
certificate releases the exact inputs in the same transaction. The
`nas_stitch_r2_certified_raw` view exposes that released set. Each clip maps
to the certified output that contains it, including when an hour has several
outputs.

Keep the original files on the NAS through the controller's keep-28 R2 DELETE
and confirming HEAD. After the exact reservation, intent, attempt, retirement
receipt and absence event are durable, the clip appears in
`nas_cleanup_certified_stitch_raw`. An unresolved R2 DELETE keeps the original
on the NAS.

Use `stoaramactl nas-cleanup prepare --input MANIFEST.json` with the usual
label and items in a separate plan. Request
`{"kind":"certified_stitch_raw","source_id":901}` for an exact eligible clip.
The API derives the replacement proof and original sidecar digest and uses the
existing dry run, plan approval, source freeze, delivery veto and deletion
budget. NAS deletion also requires recorded absence for every staging object
from every attempt for that hour. Before issuing or replaying a permit, the API
checks each aborted stage's writer grant drain, lists multipart uploads for its
exact key prefix, and requires an unambiguous HEAD 404 for that key. Hours with
no aborted stages require no provider reads for this check. The initial dry run
records the raw and sidecar identities from the NAS and hashes them against the
exact recorded evidence, including raws copied after the frozen inventory audit. Before asking for a
permit the client rechecks those files and hashes the retained output. It
rechecks the open files and pathnames immediately before unlink. A missing
or changed output keeps the raw.

Apply 0219 with the NAS deletion master off. Before preparing a certified
dry run, verify the updated API on every serving instance, the exact
`r2-copy-v7-certified-stitch` NAS client, and the updated Jelly gates. Verify
the deployed keep-28 controller closes admission at the first DELETE write,
including when admission closes while the keep-28 transport is dialing.
#565 establishes that behavior for the outside-keep-28 lane. The keep-28
transport needs its own implementation and regression test before rollout.
Keep the ordinary R2 recovery verifier and its Jelly runner on ordinary
plans. Certified plans use connection 13's replacement readback for their
dry-run and deletion evidence. Pause certified dry runs and enabled plans
and drain live permits before rolling either side back.

Before opening the queue beyond the pilot, verify that one full hour from a
non-keep-everything stream has a connection-13 certificate and exact R2
retirement evidence. Leave NAS deletion off during this rollout.

## Exact NAS-local keep20 originals (split-only, default off)

The typed `keep20_exact` class reuses the single native NAS worker, pinned
FFmpeg/ffprobe and strict source verifier. It is not the broad legacy keep28
pilot, Durham staging, a GSS output publisher or an R2 raw restore lane. It
admits only reviewed **current live non-Keep-Everything** keep20 pad slots (not Best14). The
initial implementation grants zero affirmative joins: even a zero-gap/frozen
nomination remains an unmeasured boundary until a separately approved
per-stream/method false-join bound can be enforced. Failed physical identity,
strict decode, codec/audio, packet/frame or content-span checks retain the
original and report HOLD, never a complete slot. The content span uses the
existing two-frame tolerance, calculated from the verified average frame
interval. A catalogued source crossing into the hour, a missing expected leaf,
an unexpected extra leaf, or an oversize hour refuses the exact slot.

For the pad, a verified singleton stays in its actual original NAS path. No
concat/remux, replacement media, raw R2 PUT, fabricated collation output or
R2 verification timestamp is produced. The common permanent source protection
(IDs, paths and aliases) is installed before the task can lease and remains
even if the scope expires or the keep window moves. The append-only original
proof and durable local receipt are separate from that protection. Coverage
is complete only after the bound result, readiness ACK and current exact NAS
custody for every expected source; an absent/new source is not coverage.

### Operator review workflow (no deployment or admission implied)

Use independently selected 1–24 slots per bounded cohort from the reviewed
audit. The exact canonical selection JSON contains `version:1`,
`audit_sha256`, and `slots` with `recording_id`, `stream_id`,
`local_date` (YYYY-MM-DD), `delivery_hour` (1–12, local 08:00–20:00), and
`source_ids` (all audited clip IDs). Preserve that exact file and its SHA.
The read-only CLI `nas-stitch plan-exact --input FILE --sha256 SHA`
materializes the live catalogue and standard present inventory ACK identities
into canonical JSON on stdout (manifest SHA on stderr). Review the exact
materialized bytes, actual source window, custody, and any conflicts; never
guess missing metadata or narrow the set to get admission. The CLI
`nas-stitch install-exact --input MANIFEST --sha256 SHA --reason REFERENCE
--approved-until RFC3339` is a read-only dry-run by default. Only a separately
approved apply may add `--apply`; it atomically installs the exact protected
sources, scopes and immutable plans under the existing native and protection
fences. No task or source is installed by migration alone. An already-issued
or pending cleanup/retirement conflict refuses admission, and a stale ACK,
window change or new capture leaf refuses a lease rather than consuming a
terminal slot. `nas-stitch exact-status --sha256 COHORT_MANIFEST_SHA` is the
read-only task/custody/coverage projection, including remaining and unexpected
source IDs; ordinary backlog reports do not count exact slots.

The immutable client label `r2-copy-v8-native-keep20` retains the day-accounted
copy/storage/receipt protocol. It explicitly negotiates exact-native leases;
previous copy-only clients cannot lease these tasks, and old server code
cannot move an exact task to leased. Do not stage or promote the new version
until the NAS owner confirms all previous client permits/intent journals and
normal duties are drained, the exact client/API/schema review and CI pass,
and a separate canary GO is given. Native remains default off locally as well
as on the server. The existing single thread and nice 19 / ionice idle,
one decoder/filter thread and two-hour lease apply; the exact release never
lowers the 384 MiB / 1.5× CPU load thresholds or the 1 TB copy floor. An
already active or queued copy, active restore or directory permit has priority.
A copy arriving mid-verification requests a resource yield, stops the exact
task without a terminal result and releases its lease; the copy is retried
without waiting for the full hour verification. Do not roll back to a server
without the exact-class lease filter after enrolling exact tasks. Do not start
another native lane or increase caps to meet an ETA. Only a measured, owner
released canary can qualify subsequent work. No source removal, KE archive
admission, positive join, old-stream roster activation or R2 publication is
authorized by this implementation.
