# Registered delivery fast copy

`stoaramactl nas-r2-copy plan` now separates reviewed raw, generation-2
collated and published legacy joined media into bounded batches. Queue a
reviewed batch by its exact SHA-256 with `nas-r2-copy queue --input FILE
--sha256 SHA` (read-only validation by default; `--apply` enqueues).
The existing raw batch format and queue remain supported.

The item identifies the registered output or artifact by its own table's ID
and binds recording, stream, object key, size, SHA-256, interval and target.
The configured R2 bucket must match. A collated target is
`joined/<recording_collation_outputs.nas_relative_path>`; the planner
adds this existing client root to a classifier's catalogue-relative path.
A published legacy media target is
`joined/<recording_joined_artifacts.batch_id>/<relative_path>`, the
existing joined client contract. A legacy item uses kind `joined`, its
artifact ID, and the registered hour's scheduled span. It is not a raw clip
or a new collated registration. An object without an exact registered
destination is not admissible, even if its digest resembles another file.

Only the new immutable `r2-copy-v8-delivery-copy` release can lease these
items. Older clients keep their raw-only fast lane and independent ordinary
collated feed. The new client uses the same 2 GiB fast-object cap, 2 TB free
space floor, ETag-bound create-only download, readback, fsync, and durable
conflict latch. It prioritizes queued delivery objects before raw copies
(including raw copies of complete covered hours); no raw row is cancelled,
retired or marked verified by delivery custody. All raw order and refresh
semantics remain unchanged within the raw class.

The verified delivery result stores exact durable file identity in
`nas_r2_copy_items.delivery_receipt`, not in the raw inventory or joined
protocol acknowledgements. The ordinary collated feed can still verify the
same file in place through its own receipt mechanism. An interrupted or
lost result is retried using the same target, which is verified in place
rather than overwritten. No protocol-1 joined acknowledgment is invented
for a connection that only advertises protocol 0.

This is source support only. The new release has to be built and explicitly
approved via the existing immutable-release process before delivery work can
lease. No production copy, migration, retirement or activation is performed
by the source change.

## Served copy (`r2-copy-v8-served-copy`)

Goal (Deniz, 2026-12-02): "i want the NAS to be done asap so we can switch
the website over". Every file the live GSS delivery page serves must be on
the NAS by name and size. Some served files have no usable catalogue route:
experimental stitching repairs, `clock-prestitch-*` batches, and
`nightly-collation-v2` outputs that a cleanup plan once deleted (a permanent
`nas_cleanup_file_reserved` reservation). These are copied as kind `served`.

- Source of truth: the served registry. `delivery_keep_holds` gives the
  object key, ETag, size, SHA-256 and served path. It is restricted to keys
  that `nas_cleanup_gss_source_outputs` lists for a generation from
  `nas_copy_served_generations()`: the pinned live generation, plus its
  rollback. One `nas_r2_served_copy_sources` row gives each served key a
  stable source ID. The row is identity only: every admission, lease and
  result re-reads the registry.
- Target: `joined/<batch>/<served path>`. `<batch>` is the second component
  of the R2 key: `joined/<batch>/objects/<sha>.mp4`, or
  `experimental/<lane>/…` ending in `<sha>.mp4` or `<sha>/<name>.mp4`. It
  must match `[a-z0-9][a-z0-9-]{0,62}`. None of these batches collide with
  a legacy joined batch, and raw and day-lane trees never write under
  `joined/<batch>/`. Server (`NASR2ServedCopyPath`) and client
  (`served_copy_batch`) apply the same rule.
- Queue: run `stoaramactl nas-r2-copy queue-served` (dry run), then
  `--apply`. The dry run is read-only: its `unrouted` count is what
  `--apply` allocates and queues, each item through ordinary admission
  (refusals are listed, never fatal). It queues live served keys that have no catalogue route
  (neither a `recording_joined_artifacts` row nor an unreserved collation
  output) and no served queue row yet. Each item passes ordinary manifest
  admission. Rerunning it after a new generation publishes queues only what
  that generation added. Files over the 2 GiB fast-copy cap are counted and
  skipped.
- Lease order for the served release: served, then collated, then joined,
  then raw. Older releases never lease `served`.
- `deferred` state: `nas_copy_defer(ids)` parks unleased pending copy rows
  the NAS does not need yet, such as raw for an hour whose stitched cover is
  physically verified ("we dont need both", Deniz, Nov 26).
  `nas_copy_reopen(ids)` returns them to pending. A deferred row is still
  `state<>'verified'`, so its R2 veto holds. Deferring never deletes a row,
  a file or an R2 object.

## Deferring raw for stitched hours

Rule (chief of staff, 2026-12-02, from Deniz, Nov 26: "we dont need both"):
no raw R2-to-NAS copy for a keep-20 hour whose stitched output exists or is
planned. Stitching covers the collation hours: local 08:00-19:59 (delivery
hours 1-12) in the stream's `nas_media_keep20_windows.timezone`.

- `stoaramactl nas-r2-copy defer-stitched-raw --keep-hours FILE.tsv` (dry
  run, read-only) reports three groups of pending raw copy rows: `defer`,
  `kept_by_keep_hours`, and `stay`. `--apply` defers the `defer` group
  through `nas_copy_defer`, in batches of at most 5,000 rows. Each batch is
  its own short transaction that locks its rows and must move all of them.
  The command fails fast on any error. `--json` prints the summary as JSON.
- Deferred: an unleased (`lease_token IS NULL`) pending raw row with
  `work_mode='copy'` whose start and `end - 1 ms` both fall in local hours
  08-19 of one local day in its stream's keep-20 timezone. Night rows, rows
  that straddle 08:00 or 20:00, rows of a stream with no keep-20 window or a
  Keep Everything window (never stitched), leased rows and every non-raw kind
  stay as they are.
- `--keep-hours` (required) lists daytime hours whose raw keeps copying,
  because a stitched output for them is not coming soon or ever. Examples:
  quarantined sources, Keep Everything archive recordings, clock-gated
  recordings that stay as separate clips, and a batch whose NAS raw is the
  stitch source. It is a TSV whose header starts with
  the tab-separated columns `stream_id`, `local_date`, `delivery_hour`; a `cause` column and any other
  extra columns are ignored. A row stays pending when local hour
  `7 + delivery_hour` on that `local_date` for that stream lies anywhere from
  its start hour to its `end - 1 ms` hour. A malformed row, a `delivery_hour` outside 1-12 or a
  duplicate row refuses the whole file. The file is bound as array
  parameters, never as SQL text.
- Undo: `stoaramactl nas-r2-copy reopen-deferred-raw` (dry run) counts every
  deferred raw row and, as `out_of_window`, those the 20-day window guard
  would now refuse. `--apply` returns the rest to pending through
  `nas_copy_reopen`, in the same batches; out-of-window rows stay deferred.
- One-shot: a later queue tick can add new daytime raw. Jelly's
  `r2copy-autoqueue` skips daytime hours outside the keep list; rerun
  `defer-stitched-raw` after any other raw queueing.
