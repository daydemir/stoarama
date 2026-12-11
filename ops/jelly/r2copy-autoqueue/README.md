# r2copy autoqueue: live keep-20 raw feeder and its pause proof

Two Jelly launchd jobs feed the NAS R2→NAS copy queue. This directory holds the
reviewed raw feeder (`autoqueue.py`), the read-only pause checker
(`feeder_quiet.py`) and the exact installed plist definitions. Nothing here
starts, stops, enables or reconfigures a service; the operator does that manually
inside a reviewed window.

| Job | Installed source | Runtime dir | Interval |
| --- | --- | --- | --- |
| `com.stoarama.r2copy-autoqueue` | `autoqueue.py` | `/Users/jelly/stoarama-r2copy-autoqueue` | 300 s |
| `com.stoarama.served-autoqueue` | unchanged `stoaramactl nas-r2-copy queue-served --apply` | `/Users/jelly/stoarama-served-autoqueue` | 3600 s |

The raw job keeps ~1.5 h (target 81 GB) of in-window raw that exists only in R2.
The served job is the existing direct command through the existing `with-env`
shim; this change does not modify it.

## What the feeder is allowed to do

Each tick is a bounded, mostly read-only operation:

1. Read `DIR/feeder-epoch.json` and the installed `DIR/canary-801-keys-80.txt`;
   verify the canary file is the exact reviewed 80-key digest `5dcc7d42…8f02`
   and every key is a safe relative object key. The real key list lives only in
   the sealed records file and on the host; the repo ships no production keys.
2. Verify the reviewed read-only q helpers (`q-durable.sh`, sha
   `007e6b55…883362`, and its sibling `q-readonly-env.py`, sha `3f4d0d84…6aaa032`)
   as regular non-symlink files with those exact digests, the runtime CLI
   (`DIR/stoaramactl`) against the binding's `cli_sha256`, and the public
   `GET /healthz` commit against the binding.
3. Prove the read identity before any SQL: parse the one local approved
   `recording-supervisor.env`, reduce its one `DATABASE_URL` to the nonsecret
   canonical tuple `[host, port, database, login]` plus the login digest, and
   require both to equal the runtime `db_identity_sha256` and
   `session_user_sha256` pins. The same pin must hold on every read; the actual
   database must be `stoarama`. A wrong host, login, database, port, missing or
   duplicate URL, or a changed helper fails closed before the q helper runs.
   Nothing is printed: only digests are compared in memory.
4. One read-only guard read: a single `SELECT` inside the reviewed helper's own
   `BEGIN TRANSACTION ISOLATION LEVEL REPEATABLE READ READ ONLY;` with
   `lock_timeout='2s'`, `statement_timeout='120s'` and `SET LOCAL ROLE stoarama`.
   The identity `DO` block raises SQLSTATE `P0001` unless
   `sha256(session_user)` equals the pinned login digest, `current_user` is
   `stoarama` and `current_database()` is `stoarama`. The statement and pins are
   handed to `q-durable.sh` (`/dev/stdin`), never argv; the config is read by
   the helper itself. It proves
   full sorted migrations, PG start, generation pin, the exact effective
   Best-14 ledger load and window digest, the exact frozen row,
   the writer fence and its exact drained value, the sealed V3 terminal state
   (see below), no open cleanup plan/batch/issued delete/permit/restore/writer/selected/
   day-plan/inventory row, the #803 blocked digest+count, no blocked row past
   537795, `r2_fast_copy_workers=6`, the NAS boot, `client_version` and the
   exact `storage_version` equal to it, every age in 0…179 s computed as
   `floor(extract(epoch …))` (never a rounded cast, so a future `-0.2` is not 0),
   `mismatch_latched=0`, the queue depth, the free-space floor, and the exact-80
   veto as `bucket='stoarama' AND object_key IN (…) AND state<>'verified'`
   (an indexed check that tolerates verified history).
5. Per chunk: select candidates, then re-run that **whole** guard read once
   immediately before writing the manifest and once immediately before the
   send, including every safe retry. No cached or partial fact is trusted.
6. Write one immutable manifest, recheck the effective send `DATABASE_URL`
   against the same pinned identity, and call the installed CLI
   `nas-r2-copy queue --input … --sha256 … --apply`. Retry only a typed `55P03`
   lock contention inside the tick budget, and only after the fresh full guard
   and capacity for the full, exact manifest pass again. The statement refused,
   but earlier items may have committed; the next tick re-reads state and never
   assumes nothing was written. A transport
   `database_unavailable` is ambiguous — the CLI may have committed part of the
   manifest — so it holds instead of resending, and a timeout is never resent.

### Sealed V3 terminal state

Deniz, 2026-12-08: "best 14 is on r2 and serving gss page / best 14 +- 3 days (ie
keep 20) is on nas / keep everything is on v3 (durham mac mini) / nothing except
above is on any of r2, nas, v3". The guard therefore proves one exact terminal
state over the **global** V3 tables, never a scoped subset that could hide an
extra retirement:

| Guard fact | Required value |
| --- | --- |
| `v3.receipts` | `1` |
| `v3.custody` | `80` |
| `v3.attempts` | `80` |
| `v3.absent` | `80` |
| `v3.waivers` | `0` |
| `v3.unresolved` | `0` |
| `canary_left_r2` | `80` (every sealed key has `ke_v3_key_left_r2(key) IS TRUE`) |
| `canary_reservations` | `0` (no `store='r2'` survivor reservation names a sealed key) |

Counters must be typed JSON integers: a JSON boolean, a string, a missing key, an
extra key or any substituted value is `v3_state_drift`. Counts alone cannot prove
identity or provenance, so the guard also returns one grouped `v3_evidence`
object computed with the existing 0333/ledger shapes over the whole tables, and
the binding pins it as `canary_terminal`:

- `custody_keys_sha256` — `sha256` of the UTF-8 of
  `string_agg(object_key||chr(10),'' ORDER BY object_key COLLATE "C")` from
  `ke_v3_custody`; equals the sealed canary file digest `5dcc7d42…8f02`.
- `custody_identity_sha256` — the same lines as `object_key`, `size_bytes`,
  `etag` (tab separated, newline terminated), digest `6ebcc8f8…b7147`.
- `retirement_provenance_sha256` — one line per attempt:
  `object_key`, `custody.id`, `receipt_sha256`, `run_id`, `list_sha256`,
  `gate_receipt_sha256`, `coalesce(head_status,'')`, digest `3f2c76b4…cb6`.
- `receipts` — `jsonb_agg(receipt_sha256 ORDER BY receipt_sha256)`, which must be
  exactly `["ca88c3d4…16e7"]`.

Empty aggregates are always coalesced, so a missing row can never compare as
NULL. Any same-count drift — one different key, size, etag, receipt, run or gate
digest — is `v3_evidence_drift`. The unverified-queue veto
(`canary_queued = 0`) applies across all NAS connections. There is no runtime baseline
learning: an old binding without `canary_terminal` refuses with
`canary_terminal_binding`.

Only the reads go through the reviewed read-only helper; every send stays the
exact existing native CLI. A failed read is one typed hold with the phase
(`guard`, `candidate` or `depth`), elapsed milliseconds, exit code and, when
psql reported one, the exact SQLSTATE parsed from
`(ERROR|FATAL|PANIC):\s+([0-9A-Z]{5})`: `P0001` is the identity guard, `57014`
a statement timeout, `55P03` a lock timeout. A connection failure or the 180 s
helper timeout is `reason: timeout|transport` with no raw stderr. A malformed
local config or URL option is a typed `db_config_invalid` refusal, not transport.
A gating read failure prevents the subsequent send. A manifest may already
exist if the pre-send guard failed after creation; a later guard can fail after
earlier chunks committed. The final depth read is telemetry only; on failure
the successful tick records `depth_now=-1`. The read path never logs the host,
login, URL, password or psql text.

Any other fact — missing/stale/future age, guard drift, worker change, any V3
terminal-state/evidence drift, a canary key still on R2 or behind an R2
reservation, any other authority row, free null, capacity shrink, canary already
queued — writes one typed `{"tick":"hold","code":…}` record and prevents further
sends in the tick;
it does not undo earlier commits or remove a manifest already written. A successful chunk writes one typed
`{"tick":"queued_chunk","items":…,"bytes":…,"budget_at":…,"host_at":…,
"reported_at":…,"local_at":…,"budget_age":…,…}` record — only counts, bytes and
the timestamps/ages the pre-send guard actually proved, never a path, URL or
secret. No free-form error text, URL, path or credential is logged.

Each tick keeps the existing bounds: `MAX_ITEMS=1000`, `MAX_CHUNKS=8`, a 270 s
deadline under the 300 s `StartInterval`, one `fcntl.flock` on
`DIR/autoqueue.lock`, and the existing target of 81 GB (`15 MB/s × 5400 s`).
The old skip file, `target81GB` and the stitched-hour keep list are unchanged.
There is no requeue and no deadline, worker or floor change.

A raw item is selected only when its positive-duration source interval
intersects the **live** `nas_media_keep20_effective_windows` view (0290,
Best-14 ± three local days of the current served generation). The immutable
`nas_media_keep20_windows` provides historical evidence and stream identity,
not window edges. Missing effective rows never fall back to the historical
pin. The candidate still must be outside the sealed 80-key canary set, not
have left R2 for V3 custody, not already present in NAS inventory, have no
queue row, and pass the unchanged stitched-hour exemption with the existing
keep-raw-hours list and the effective row's canonical timezone. Ordering
uses the effective end then `c.id`; native CLI source, hold, exact identity
and path-alias refusals remain authoritative.
No new general KE delivery or stitch admission is opened.
Timestamps are UTC microseconds (`SS.US`), matching Go equality.

## Install (manual, reviewed, one shot)

Nothing here replaces an existing plist. The installed launchd definitions under
`~/Library/LaunchAgents` stay exactly as they are; this directory's copies are
only the reference shapes. `AutoQueue` first checks that each installed plist is
byte-identical to the recorded reference before the window, and the job swaps
only the exact raw script/binary bytes while both jobs are off.

Preserve, do not overwrite, the current artifacts before touching anything:

```sh
D=/Users/jelly/stoarama-r2copy-autoqueue
S=/Users/jelly/stoarama-served-autoqueue
L=~/Library/LaunchAgents
stamp=$(date -u +%Y%m%dT%H%M%SZ)
set -e
mkdir "$D/preserve-$stamp"
cp -p "$D/autoqueue.py" "$D/stoaramactl" "$D/preserve-$stamp/"
for file in autoqueue.py stoaramactl; do
  cmp "$D/$file" "$D/preserve-$stamp/$file"
done
if [ -e "$D/feeder-epoch.json" ]; then
  cp -p "$D/feeder-epoch.json" "$D/preserve-$stamp/"
  cmp "$D/feeder-epoch.json" "$D/preserve-$stamp/feeder-epoch.json"
fi
shasum -a 256 "$D"/preserve-$stamp/* > "$D/preserve-$stamp/SHA256SUMS"
```

Then, inside the reviewed window with both jobs off and the checker proof
current, swap only the exact raw bytes:

```sh
# Both jobs must stay off, and the served binary/plist must stay untouched
# until a separate capacity proof covers it.
mkdir "$D/stage-$stamp"
install -m 600 ops/jelly/r2copy-autoqueue/autoqueue.py    "$D/stage-$stamp/autoqueue.py"
install -m 600 ops/jelly/r2copy-autoqueue/feeder_quiet.py "$D/stage-$stamp/feeder_quiet.py"
# Stage the reviewed current CLI, runtime binding, and exact-80 file from
# the sealed records separately. Check ALL staged and preserved digests
# against the independent review and re-prove both jobs paused before
# atomic same-volume renames. Never overwrite an unpreserved file.
```

Do **not** run `install` over either installed plist, and do not touch
`$S/stoaramactl` or the served launchd job. Serve stays off after the B2 and B3
safety timeouts could not judge it; the served capacity proof and any served
restart are a separate follow-up (an index/count read), not part of this
install.

The staged CLI swap keeps its own artifact preserving the old bytes first, then
atomically renames the exact current clean CLI to `$D/stoaramactl` and the other
reviewed files into place. Stop on backup, hash, or rename failure. Both the raw and
served `with-env` path stay `/Users/jelly/stoarama-finish-eae77803-v5-v3/install/with-env`
(sha `ccd487e7…0275807`). Because the launchd arguments are unchanged, no plist
edit is needed for the swap; the plists are never reinstalled.

## Binding file: `DIR/feeder-epoch.json`

Written once at enable time from actual live values; never fabricated and never
edited by the script. Required keys:

```json
{
  "schema": "stoarama.feeder-epoch.v1",
  "commit": "103e829e30860996fcacac0d811bc36a3f5c7f60",
  "cli_sha256": "<64-hex DIR/stoaramactl>",
  "canary_sha256": "5dcc7d42452b91b519e337837946228ef69dd73cc083b2fadc5d4e646a3c8f02",
  "canary_terminal": {
    "custody_keys_sha256": "<approved custody key digest>",
    "custody_identity_sha256": "<approved custody identity digest>",
    "retirement_provenance_sha256": "<approved retirement provenance digest>",
    "receipts": ["<approved receipt digest>"]
  },
  "guard_digest": "<64-hex #803 blocked digest>",
  "guard_count": 0,
  "boot": "<connections.client_boot_id>",
  "client_version": "<connections.client_version>",
  "workers": 6,
  "pg_start": "<pg_postmaster_start_time()>",
  "migrations": ["0001_init.sql", "…", "0338_nas_r2_fast_copy_guard.sql"],
  "freeze": [{"singleton": true, "frozen": true, "frozen_at": "<ts>", "current_etag": "<32-hex>", "generation": "<pin>"}],
  "fence_rows": [{"singleton": true, "bucket": "stoarama", "endpoint_sha256": "<64-hex>", "activated_at": "<ts>", "drain_not_before": "<ts>"}],
  "fence_drained": "<endpoint_sha256 first 12>:true",
  "local_mismatch": 0,
  "pin": "<32-hex gss_public_generation_pin.generation>",
  "window_authority": {"load_id": 2, "count": 60, "sha256": "<64-hex effective-window digest>"},
  "q_durable_sha256": "007e6b5599b0867f8fdd0c7d7840f5a71e4f4c5bf707d78ffcdd8f37d0883362",
  "q_readonly_env_sha256": "3f4d0d840f2767d58a7f174d3134a8a667a1435b83c039a1e068c2aad6aaa032",
  "db_identity_sha256": "<64-hex current [host,port,db,login] pin — operator copied from local current-db-identity-pin.json>",
  "session_user_sha256": "<64-hex current login pin — same operator source>"
}
```

`freeze` and `fence_rows` are each exactly one actual row (never `[]`), the
freeze row must carry the pinned generation, and `fence_drained` must be that
fence's `<first 12 hex>:true` — the exact drained value, never an empty or
unknown string. `pin`, `script_sha256` and `storage_version` are pinned at
enable time; the runtime script digest is checked against `script_sha256`.

`q_durable_sha256`, `q_readonly_env_sha256`, `db_identity_sha256` and
`session_user_sha256` are mandatory; an absent pin is an unknown fact, not a
pass. The two reader pins must equal the reviewed helper digests above. The two
identity pins are the current approved local identity, taken by the operator
from the local `current-db-identity-pin.json` record — never hardcoded here and
never a historical login. `db_identity_sha256` is
`sha256(compact_json([hostname, port|5432, database, login]))` and
`session_user_sha256` is `sha256(login)`, both from the one
`DATABASE_URL` in the local approved `recording-supervisor.env`; neither
carries a password or a hash of one. Every read re-derives those two values from
that config and requires an exact match, plus `database == stoarama`, before the
q helper is executed.

Replacing the old helper means the historical `prep_common_sha256` pin is gone,
not optional: its `prep_common` hardcoded an obsolete `session_user`, which is
exactly why every read now raised `P0001` in ~800 ms before any `SELECT`. The
current local config and the reviewed helper agree on the current login; the
guard compares digests, so the login itself never appears in source, tests or
logs.

Optional keys, checked when present: `storage_version` (must equal
`nas_storage_client_version`, which must itself equal `client_version`),
`script_sha256`, `with_env_sha256` (must equal the shim sha above),
`raw_plist_sha256`, `served_plist_sha256`. The healthz URL is the canonical
constant, not a binding override. The actual production script/CLI/helper
digests are pinned in the activation record.

`migrations` is the full sorted list; `freeze`/`fence_rows`/`fence_drained` are
the exact typed shape returned by the guard read. Any missing, malformed or
drifting value fails closed before a manifest is written.
The mandatory `canary_terminal` object (`custody_keys_sha256`,
`custody_identity_sha256`, `retirement_provenance_sha256` and the `receipts`
array) must match the reviewed canary proof above. The pre-send guard independently
compares the database evidence to that same proof. A missing or changed
binding refuses before any send.

The mandatory `window_authority` object is copied from the same guard result,
not synthesized from the historical policy. It contains the positive current
ledger load ID, nonempty effective row count and digest of ordered
`[stream_id, timezone, keep_everything, UTC start epoch, UTC end epoch]`
rows. A same-generation reload or changed effective edges holds even when the
frozen public pin is unchanged. Old bindings without this field refuse;
rebind only in a separately reviewed activation window. The existing V3 and
all other authority gates are unchanged; this source delta is not an enable
authorization for a post-canary epoch.

Enable is a separate, reviewed step. Before enabling, the operator confirms the
live Render service actually carries `NAS_R2_FAST_COPY_GUARD_BASELINE_SHA256`
with exactly the `guard_digest` in the binding (`#803`), and records that fact in
the activation record. No Render credential, API token or environment dump is
read by these scripts: the script only compares the digest it is given with the
blocked-row digest it computes. A missing or different Render guard value means
the enable is not performed.

### One-shot narrow reads to fill the binding

These are the same statements the feeder runs; keep them read-only, one
connection, and copy only the typed values. Do not widen them.

```sh
# guard read: exactly one SELECT inside the feeder's own digest-guarded
# REPEATABLE READ READ ONLY transaction. Copy it from autoqueue.GUARD_SQL and
# replace {watermark} 537795, {connection} 13 and {canary} with the sealed
# quoted key list. The transaction header, pins and ROLLBACK come from
# autoqueue.read_script; this body adds no BEGIN/ROLLBACK of its own.
SELECT json_build_object(…)   -- the GUARD_SQL body
```

The reviewed `q-durable.sh` / `q-readonly-env.py` helpers select the one local
`recording-supervisor.env`, validate the single `DATABASE_URL` and compute the
PG* environment in process; the feeder forwards only the noncredential
environment allowlist to the reader, with a fixed approved Jelly home, not the
native CLI's inherited secrets. Both the reader's config and the effective
native CLI `DATABASE_URL` must match the same identity and URL option checks.
`q-durable.sh` runs
`/opt/homebrew/opt/libpq/bin/psql -X -q -v ON_ERROR_STOP=1 -P pager=off -f <path>`
with `default_transaction_read_only=on`. The statement is passed on stdin
(`q-durable.sh /dev/stdin`), never on the command line. The feeder builds its own
`REPEATABLE READ READ ONLY` transaction with `lock_timeout='2s'` and
`statement_timeout='120s'`, then the guard tightens only its own statement to 5 s
with `SET LOCAL` inside that transaction. Session and role identity are proven
by the digest `DO` block above.

The served capacity proof is the pinned `served-candidate-B2.sql` result, but
that proof did **not** complete: B2 and B3 both timed out and cannot judge
served work. Served therefore stays OFF after this restart. A follow-up
index/count read is required before any served decision; do not invent a
capacity number from a timed-out run.

## Manual natural pause and the checker

The operator stops the jobs by hand at a reviewed natural boundary (after the
current tick finishes, no manifest mid-flight). This directory deliberately
contains no enable/disable/bootout code.

```sh
launchctl bootout gui/$(id -u)/com.stoarama.r2copy-autoqueue
launchctl bootout gui/$(id -u)/com.stoarama.served-autoqueue
launchctl disable gui/$(id -u)/com.stoarama.r2copy-autoqueue
launchctl disable gui/$(id -u)/com.stoarama.served-autoqueue
```

Then record and later re-verify the pause with the read-only checker:

```sh
/usr/bin/python3 -B ops/jelly/r2copy-autoqueue/feeder_quiet.py \
  --check-paused --binding pause-binding.json --output pause-proof.json
# prints {"binding_sha256":"…","paused":true,"proof_sha256":"…"}

/usr/bin/python3 -B ops/jelly/r2copy-autoqueue/feeder_quiet.py \
  --verify-proof pause-proof.json --sha256 <proof_sha256> --binding pause-binding.json
# prints {"paused":true,"verified":true,…}
```

The proof is created exclusively (never overwritten) and fsynced with its
directory. `--verify-proof` re-reads the live state and refuses on any drift.

`pause-binding.json` (operator-supplied, same reviewed shape as
`test_feeder_quiet.py` builds):

```json
{
  "schema": "stoarama.feeder-pause.v1",
  "domain": "gui/501",
  "labels": [
    {"label": "com.stoarama.r2copy-autoqueue", "plist": "/Users/jelly/Library/LaunchAgents/com.stoarama.r2copy-autoqueue.plist",
     "plist_sha256": "<64-hex>", "interval": 300, "run_at_load": false,
     "program_arguments": ["/Users/jelly/stoarama-finish-eae77803-v5-v3/install/with-env", "/usr/bin/python3", "-I", "-B", "/Users/jelly/stoarama-r2copy-autoqueue/autoqueue.py", "/Users/jelly/stoarama-r2copy-autoqueue"],
     "artifacts": [{"path": "/Users/jelly/stoarama-finish-eae77803-v5-v3/install/with-env", "sha256": "ccd487e7…0275807"},
                   {"path": "/Users/jelly/stoarama-r2copy-autoqueue/autoqueue.py", "sha256": "<64-hex>"},
                   {"path": "/Users/jelly/stoarama-r2copy-autoqueue/stoaramactl", "sha256": "<64-hex>"}]},
    {"label": "com.stoarama.served-autoqueue", "plist": "…/com.stoarama.served-autoqueue.plist",
     "plist_sha256": "<64-hex>", "interval": 3600, "run_at_load": false,
     "program_arguments": ["/Users/jelly/stoarama-finish-eae77803-v5-v3/install/with-env", "/Users/jelly/stoarama-served-autoqueue/stoaramactl", "nas-r2-copy", "queue-served", "--apply"],
     "artifacts": [{"path": "…/install/with-env", "sha256": "ccd487e7…0275807"},
                   {"path": "/Users/jelly/stoarama-served-autoqueue/stoaramactl", "sha256": "<64-hex>"}]}
  ],
  "lock": {"path": "/Users/jelly/stoarama-r2copy-autoqueue/autoqueue.lock"},
  "finish_state": {
    "path": "/Users/jelly/stoarama-finish-eae77803-v5-v3/state",
    "files": [{"name": "admission.json", "sha256": "<64-hex>", "mtime_ns": 0},
              {"name": "recovery.json", "sha256": "<64-hex>", "mtime_ns": 0},
              {"name": "status.json", "sha256": "<64-hex>", "mtime_ns": 0}],
    "recovery_log": {"path": "…/state/recovery.log", "last_line": "finish admission_latched"}
  }
}
```

The checker refuses unless, all at once:

- `pgrep -x stoaramactl` exits 1 with empty stdout (never `-f`, `-l` or process
  command lines);
- `launchctl print gui/<uid>/<label>` exits exactly 113 with empty stdout and
  exactly one of two stderr byte strings, ending in one newline:
  `Could not find service "<label>" in domain for user gui: <uid>\n`, or that
  line preceded by launchctl's own `Bad request.\n`. Any other prefix, blank
  line, missing/extra newline, permission error or exit code refuses;
- `launchctl print-disabled gui/<uid>` lists each exact label on exactly one
  line reading `disabled`; a duplicate enabled/disabled line refuses rather than
  letting the last line win;
- both installed plists hash to the binding and carry the exact `Label`,
  `ProgramArguments`, `StartInterval` (raw 300 / served 3600, pinned by label,
  never by list order) and no `RunAtLoad`; any duplicate/renamed label refuses;
- every installed artifact (shim, script, both CLIs) hashes to the binding;
- `lsof -t autoqueue.lock` finds no holder and `flock(LOCK_EX|LOCK_NB)` is
  available, held only for the readback;
- the finish lane is latched and left exactly as found: `admission.json` matches
  its pinned sha and mtime, has `failed=true`, `recovery_required=false`, and
  `active` is either `{}` or exactly one `recovery` nonempty marker string (the
  real Jelly shape; its digest/count is reported, the marker text never is).
  Nothing is cleared, rewritten or repaired. All three state files match their
  recorded sha+mtime and the last `recovery.log` line is exactly
  `finish admission_latched`.

The proof file and its parent directory are fsynced; a parent open or fsync
failure refuses instead of reporting an unproven publication.

## Tests (offline, Python 3.9, no production)

```sh
/usr/bin/python3 -B ops/jelly/r2copy-autoqueue/test_autoqueue.py
/usr/bin/python3 -B ops/jelly/r2copy-autoqueue/test_feeder_quiet.py
```

They mock the DB read, subprocesses, network and the finish lane. They prove the
current identity pin (tuple + login digests) matches the local config before any
read, a wrong host/login/database/port or a changed helper refuses before the q
helper runs, SQL travels on stdin only, the transaction is
REPEATABLE READ READ ONLY with role `stoarama`, 2 s/120 s limits and the 5 s guard
tightening, a `P0001`/`57014`/`55P03` SQLSTATE is reported typed with phase and
elapsed ms and nothing free-form, a read failure never sends, and the
old-AND-effective intersection, the canary veto in SQL and in the manifest,
microsecond timestamps, the 11 item fields, every typed hold (null/stale/future/
drift/workers/migrations/authority/V3/day-plans/inventory), the sealed V3
terminal state and its same-count identity/provenance evidence, the exact
left-R2 count and the zero R2 survivor reservation over the sealed keys, the
single-statement
guard with no nested transaction, floor-based ages, per-send re-proof including
retries, per-chunk headroom and no overshoot, the typed `queued_chunk` record,
timeout and skip behaviour, exact CLI/helper digests, and the checker's exact
113 bytes, duplicate/disabled handling, exact label/interval pairing, the real
recovery-marker admission shape, no `pgrep -f`/args, lock and proof durability.
