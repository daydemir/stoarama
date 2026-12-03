# Supervised 20-day cleanup runner

Installation and production operations belong only to the sole controller.
Python 3.9.6 stdlib, psql, Git, the existing recovery CLI and the AWS CLI at
`~/aws-cli/aws` (read-only R2 restore samples) are required.
No R2 delete capability, Render API/configuration access or deployment capability.

Historical approval (Deniz, 2026-11-11), retained verbatim:

> delete everything on the NAS outside each stream's pinned keep28 period (raw clips and old stitched files), without asking per batch, provided every batch passes: (1) the server's dry run AND an independent check that every file is outside its stream's kept period; (2) a verified R2 copy for every file (R2 copies stay); (3) no protected or uncertain files; (4) the 5 TB/day cap, one plan at a time; deletion master switch OFF between batches; fixes deployed only between batches (never pause an enabled plan to deploy); a short daily progress note; any failed check stops the run and goes to the owner.

The rolling 5 TB/day cap in that approval was lifted (Deniz, 2026-11, verbatim:
"lift nas cleanup dialy limit please"). The per-plan byte cap is now the
server's 2 TB, and one plan at a time is unchanged. The server's digest-bound
per-plan lock still fences each batch.

Owner widening to the 20-day window (Deniz, 2026-11, verbatim): "lets do window 20, just ekep cleaning and reducing". Keep Everything streams stay whole in R2; their NAS copies outside the window leave only against a verified live R2 copy, like every other file here.

Redundancy gate (Deniz, 2026-11-27, verbatim: "yuea double check everything be 100% sure redundancy before deleting"): a NAS file leaves only against another verified copy of the same content, except the non-Keep-Everything day class the owner reopened (below; no survivor proof is required for it). In-window and guard-band days and all incident/delivery/GSS holds still stay.

- **The day lane never waits on the finish verifier.** Per-file deletion is hard-off
  (#682), so D's refresh can never succeed again and its state only latches. A day
  start (`--day-plans`) does not admit, hold, kick or read D. It proves once,
  fail-closed, that per-file cleanup is closed: no current or next plan, no
  recovery/shutdown latch, and every plan in `recovery_history` retired on the server
  with `master_deletion_enabled` false. Its 60 s monitor keeps the `active()`
  exclusivity read (already refusing any enabled per-file plan or batch). Under a
  STOP with no owned day plan the start exits at once; with an owned day plan it
  drains that plan (monitor until it leaves running, then pause and close) and
  never picks or enables a successor. The day path never releases a STOP: removing
  STOP is what lets the next start enable a new plan.
- **Non-Keep-Everything day cleanup restarts, Keep Everything stays (Deniz, 2026-11-29, verbatim: "Yes, restart it").** The preparer and runner prepare/pick only non-KE day plans; a KE unit is refused at plan, enable and permit. The server issues enable and permits only when `NAS_CLEANUP_DAY_NONKE_ENABLED` is exactly `true`; the per-file master stays hard-off (#682). A non-KE unit must also be outside the stream's pinned Best-14 window, derived from the same pinned policy as keep 20 (the retained 28-day selection carries `best_start`; keep 20 is `[best-3d, best+17d)` around it, so Best-14 always sits inside keep 20 — the check is explicit and tested anyway).
- **Only a live or rollback GSS source whose stitched output is not on R2 holds a day unit (Deniz, 2026-11-28, verbatim: "only need to keep copies for things in keep 20 (on nas) keep everything stitched (on r2) best 14 (on r2 but also on nas via keep 20) rest can be deleted when confirmed not in that list"; "Live + 1 rollback").** `stoaramactl nas-gss-source-holds load --roster FILE --generations FILE` imports the JSONL roster against the authoritative generations index in one transaction under an exclusive advisory lock. The index carries, per generation, the registry object key under `datasets/global-street-scores-delivery/47/public/generations/`, that object's size and SHA-256, and the expected number of DISTINCT source clips; a clip named twice (by path and by id) counts once. A roster line may also attribute its clip to a stitched delivery output of its generation (`output_key`, `output_size_bytes`, and `output_etag` when it is a single-part MD5). It refuses any generation short of its expected distinct count, any index that drops a generation an earlier completed load recorded or changes a recorded SHA-256 (generations only grow), any index that omits the live `gss_public_generation_pin` generation, and any import while a day permit is still outstanding. It records a completion row (0280) with both digests, the live generation and the **rollback generation** (the previous load's live one), the counts, and per generation the source clips and the attributed outputs (0281), additive, idempotent and never releasing.
  A non-Keep-Everything clip is held by this rule only while it sources a **live or rollback** stitched output, and only while that output is not proven present in R2 at the registry's exact key and size (and etag, when it is a single-part MD5). The server performs the proof with a live R2 HEAD at admission, at enable and again immediately before each permit, and writes one append-only receipt per check, unit, output and clip (`nas_cleanup_day_gss_receipts`). A 404, a 5xx, a timeout, a transport error, a size or etag mismatch, a live/rollback source the roster attributed no output to, and no completed load at all all keep the clip held and refuse the unit. A clip that sources only older generations is no longer held. The preparer and runner query `nas_cleanup_day_clip_held_base` plus `nas_cleanup_day_gss_live` and ask the read-only `POST /service/nas-cleanup/day-gss-held` for the same HEAD proof (a pre-filter failure holds every clip), so neither plans a unit the server would refuse; the server stays the authority. Admission pins the index in force on the plan; enable and every permit require a completed load covering it and naming the live generation, and a later, wider load is fine while a different one refuses. Keep Everything, keep-20 with its guard band, Best-14, every incident and delivery hold, the pilot bound, the NAS_CLEANUP_DAY_NONKE_ENABLED flag and the completed-0280 requirement are unchanged.
- **An absent directory-day retires its plan, not the lane (Mooney, 2026-12-02).** A NAS client refusal is a STOP for owner review, except one whose only cause is that the permitted directory, or one permitted name, is not on the NAS, on the unit's first attempt with nothing unlinked: the runner retires that plan, records the stream in `day_excluded_streams` (`client_refused`), alerts, and keeps the other streams running. A size or name mismatch on a present file, a cover refusal, or anything else still STOPs. Remove the stream's key from `day_excluded_streams` once the NAS and the catalogue agree again.
- **A partial day unit is reconciled file by file, never by counts (Mooney, 2026-12-02).** A partial receipt (the client stopped mid-unit) halts the day lane, and the unit cannot resume: its unlinked names are absent and the client refuses an absent name. The operator (1) runs `stoaramactl nas-day-inventory scope`/`request` for the unit's recording-day after the receipt (the scope row also allows create-only NAS-to-R2 "original" restores of that day: copies, never deletes); (2) once it completes, runs `runner.day_accounted_sql` read-only and expects `true`; (3) boots the runner out, reconciles any STOP the halt left (the tool refuses while one is present), and runs `reconcile_day_unit.py --plan-id --plan-sha256 --unit-id --inventory-label --operator --reason`, which writes the status key `day_reconciled_units` under the runner's own lock; (4) restarts it. The entry only names the unit: on every read the runner accepts it only while `day_accounted_sql` holds (the unit had one permit and one partial receipt with no refusal; that inventory, leased by the server after the receipt, lists each permitted name the receipt did not count at its size, lacks the rest, and those match the receipt's media count and bytes exactly; the plan digest is unchanged), then closes the plan through its usual `day_finish`. Names-mode, single-attempt units only; the inventory sees media, not sidecars. Closing moves the unit's `updated_at`, so a close interrupted before the runner saves STOPs for review. Nothing here touches `nas_inventory_files`: setting presence to missing would lift an R2-retirement veto, so the presence rows of the unlinked names stay stale until a full inventory generation records the absences. Until then a new plan of that stream-day names an absent file; the client refuses it on the first attempt with nothing unlinked, and the absent-directory rule above retires that plan and excludes the stream with the client's own refusal as evidence.
- **Unit modes follow the client.** A non-Keep-Everything plaza day directory is a directory-mode permit (it covers that date in the directory); every other layout, and every Keep Everything unit, is an exact-names permit (name, size). This mirrors the NAS client's `cleanup_day_refusal`, which refuses the other mode. A client release that cannot take a permit mode gets no day permit.
- **Keep-20 swaps run ahead of the other lanes (owner, Dec 2).** Each day pick first runs the preparer with `--swap-only` (swap units alone; per-clip hold reads only near the window, no collated read) for every stream whose latest preparation in `day-plans/` admitted a plan, left unheld keep-20 raw waiting for a stitched cover (`swap_uncovered_bytes`), or has none; a stream whose swap pass found nothing is skipped for `SWAP_RECHECK_SEC`. Then it walks every lane as before, with swaps ordered first within a stream. The cover rule (0303) and every hold are unchanged.
- **The pilot balance is the server's.** The first plans are small: 5 units / 10 GB total (`TRIAL_MAX_UNITS`, `TRIAL_MAX_BYTES`). The authority is the global bound in `nas_cleanup_day_pilot_bounds` (0280): enable and every permit lock it `FOR UPDATE`, a unit is charged at its full bytes at its first permit and never refunded, and the remaining balance is what both the runner and the preparer size their selections from. The runner reads it from `GET /service/nas-cleanup/day-pilot` (also in every day plan status as `pilot_remaining_units`/`pilot_remaining_bytes`); the preparer reads the same and `min()`s it with `--max-units`/`--max-bytes`. Neither counts claimed work itself, because the server charges a resumed, retired or expired unit the same as a fresh one. The runner's own `day_trial_bound` in its state (`{"max_units":N,"max_bytes":M}`) and the preparer's flags stay an additional ceiling, applied as a `min()`. The preparer skips (and reports) a unit too large for what is left. When the balance reaches zero the runner stops with its own `pilot_complete_awaiting_review` STOP; only an operator clears it by raising the bound with `stoaramactl nas-cleanup-day-pilot raise --max-units N --max-bytes N --actor NAME --reason TEXT`, which records who raised it and why.
- **A directory-mode permit needs a fresh exact inventory.** A plaza day directory is deleted whole by the installed client, so the server enables or permits a directory-mode unit only when the read-only stream-day NAS inventory (0272: `nas_day_inventory_units`/`nas_day_inventory_files`) of that exact directory-day completed within the last 24 hours and its media names, files and bytes equal the unit's exactly. A missing, stale (>24 h) or mismatched inventory refuses the unit (never deletes), and the pilot charges the inventory's bytes. Names-mode units (flat directories) delete only the files they name and need no inventory.
- **Budget at the server.** A plan records its admitted bytes at enable and never permits a unit whose bytes would push its committed bytes past that total.

The ownership release changes the between-batch mechanism to owned-plan OFF:
exact-digest pause, receipt drain and real recovery. The global runtime master is
controller-owned and must already be ON. Fresh ops review and an explicit
controller GO must approve this changed policy before activation. Merging this
preparation grants no production authority. See [ownership handoff](../finish/OWNERSHIP.md).

The runner takes an exclusive execution flock under the collection snapshot lock,
validates restart latches and the SHA-pinned owner manifest, then durably publishes
its PID before collection can resume. Prior failure, unreadable ownership or
interrupted lookahead requires reconciliation; rejected starts preserve evidence.
A healthy saved enabled plan is resumed only with its exact start digest, valid
approval, certain receipts and master ON. Unknown work is never adopted.
A 60-second heartbeat keeps bounded preparation/verifier calls observable; failure
routes active execution through owned shutdown.

The same explicit D admission/recovery state is checked on startup, each execution
poll and before enable of a per-file plan. Problems, identity mismatch, stale/missing
evidence or an admission failure stops per-file cleanup as well as COPY. No success
can clear a failure. The day lane never consults D; see its own gate below.

Every plan still requires complete fresh server dry-run, independent catalog and
109-window pinned 20-day verification, exact source identities, verified R2
recovery, no protected/uncertain overlap, <=2TB/one stream, and no
other enabled plan/batch. Per-file fresh permits and custody checks are unchanged.
Plans rank by bytes per operation. Ranking caches are hints only, expire after
seven days and are invalidated after admission. Only an evidenced atomic409 may
exclude a stream. Other failures stop; ambiguous admissions are not retried.
At most one successor is admitted for dry-run; it cannot execute until current
recovery/close and a fresh independent enable check. Excluded/reserved/uncertain
supply is never reported as completed cleanup.

Certified non-unlink refusals remain visible and stop when above1% of a plan or
five consecutive ordinals; uncertainty stops immediately. Never retry339081 or
335808–335815 or their RAW sources. Preserve source/incident holds and0209 guards.
Never delete `experimental/v85-retired-WORK-custody/`.

At completion/expiry, pause only if the exact owned plan remains enabled, preserving
an already committed pause reason. Drain receipts, run real recovery and require
issued=verified/problems0. Durably write the real report and atomic checkpoint
before releasing current ownership. Never clear ownership to bypass recovery.
On a failed check, persist the failure and retain supervision until the owned plan
is confirmed stopped. A lost/failed monotonic pause is reconciled through fresh
active-set/digest reads before another attempt. Foreign plans are never mutated.
Disk/email failure cannot skip containment. Shutdown/recovery latches remain.

STOP/SIGTERM prevents successors and drains a healthy active plan naturally;
it never pauses a plan to deploy. Under launchd KeepAlive a SIGTERM drain exits 0
and restarts (immediately after a run over an hour), so only STOP, the latch or
`launchctl bootout` holds the runner. Do not force-kill a draining/containment runner.
A process crash may leave its plan enabled until restart or backend expiry; local
STOP is not a backend deletion switch.

Idempotent reads (API GETs and read-only psql) hold through brief network
failures: up to six attempts with 15, 30, 60, 120 and 120 s backoff (345 s,
enough for a Render API restart's ~4 min of 502s). A retry runs only when its
delay plus its own timeout (HTTP 120 s, psql 330 s) ends within 480 s of the
first attempt. Each timeout is one wall clock over the whole call: an HTTP
request runs in a worker thread joined for 120 s (DNS, connect and the full body,
which urlopen's own per-socket timeout does not bound), and psql runs under
subprocess.run's timeout. An expired GET is transient, an expired mutation is
unconfirmed. So one read returns or halts within 480 s: all six fast HTTP
attempts fit, a timed-out psql attempt is never retried, and the monitor's
safety reads are at most about 480 s late, plus its 60 s poll. The first good
read is checked as usual, so a master-off or mismatch still halts at once.
Only a failure that returned no data retries, the
network-transient class of `../finish/collector.network_kind`: DNS, connection
refused or reset, unreachable network, timeout, and HTTP 5xx; for psql, the
preparer's connection-class SQLSTATEs, statement timeout and process timeout.
A 4xx (408 and 429 included), TLS failure, redirect, bad body or any other
error stops at once. Each retry logs a `step_failed` line with a fixed reason.
Exhaustion latches through the normal failure path. Mutations (controls,
enables, closes, permits) never retry here; recovery verification never
retries. No retry starts once `last_error`, `shutdown_or_recovery_failed` or
`recovery_error` is set, so containment and its own reads are never delayed.

Status is atomic, runner.jsonl and notes.jsonl append-only, fsynced and private.
Confirmed deletion totals come from DB receipts, preserving restart accounting.
A durable startup delivery note is required. Email is optional: empty
CLEANUP_OWNER_EMAIL uses local notes; otherwise existing Resend credentials send
notes/alerts. No credential values, response bodies or private subprocess errors
enter logs. Delivery acknowledgment means provider acceptance, not human reading.

Use the final hashed deployment packet and OWNERSHIP.md for activation/rollback.
Actual installed runner paths come from the loaded plist, not the template.
`--dry-run` can submit metadata and send progress; it is not an offline test.
It never enables a plan and cannot adopt an enabled saved execution.
No automatic rollback, stale status restore, hold removal, failure clear or item
retry is part of installation. All production changes require the sole controller.

Successor enablement waits on the existing D tick lock so D can consume its full
safety snapshot before a new plan appears. A controller's natural STOP uses the
owner-bound JSON in OWNERSHIP.md; it preserves active natural drain and D health.
Foreign or empty STOP content is a safety failure, not a natural-boundary request.

Startup finish hold (owner, verbatim: a runner refusal "latched only because recovery
failed on the network" must "not write a failure STOP that blocks recovery; it should
hold with a distinct reason the collector accepts"; never auto-clear a latch). When
startup finish health refuses for any reason (D latch, recovery_required, interrupted
attempt, missing, failed or >7 h stale evidence) and status names no current plan or
day plan, the runner sets no last_error and makes no backend call: it publishes an
owner-bound `finish_admission_hold` STOP (only when no STOP exists; it alerts once
then), saves phase `stopped` and exits 0. launchd (`KeepAlive` SuccessfulExit,
`ThrottleInterval` 3600) restarts it hourly. A restart that finds its own hold STOP
and a still-refused health re-holds quietly. If D is not latched (`failed` false),
it kickstarts `com.stoarama.finish-recovery` once per unlatched episode, never on
the first (often boot-time) hold; a kickstart failure alerts and keeps the hold. Once health
is clean it removes only its own hold STOP and continues. A natural STOP holds
quietly and stays. A foreign, empty or failure STOP, or an owned current plan or day
plan (which may be enabled and still deleting on server permits), keeps the failure
path: containment, drain, latch and failure STOP. This whole startup handshake is
the per-file lane's; a `--day-plans` start skips it entirely. Under a STOP it
exits when it owns no day plan, or drains its owned day plan with no successor;
it never releases the STOP.
The runner reuses D's installed admission module to detect abandoned attempts and
orphan directories under its admission gate, including before borrowing its tick
lock. A live recovery can coexist. A stopped selected plan remains pending only
with fresh dry-run/zero-issued proof; neither prepared plan is discarded.


### External DB egress diagnostic

After a reviewed Render DB external allow-list change, set the nonsecret
`STOARAMA_DB_EXPECTED_IPV4` in Jelly’s existing `recording-supervisor.env` to
Jelly’s currently approved IPv4 (without `/32`). The runner sources it on
startup. On its existing STOP/failure alert path only, it checks two independent
HTTPS egress probes with short deadlines. Matching changed IPv4 results append
an allow-list review hint to the existing notification. Probe failure or
disagreement never masks the original failure, delays permit issuance, or grants
new deletion authority. Never automatically widen the database allow-list;
confirm the new egress and review the exact replacement CIDR before applying.
