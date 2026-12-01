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
