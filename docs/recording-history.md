# Exact historical recording association

The owner-confirmed Seoul same-camera link is #186 SPATIC recording 330
(July 2, 2026) to #195 TOPIS recording 404. It is a catalog association,
not a media move, time splice, URL redirect, delivery nomination or
retention operation. Rec404 remains the existing single Best14 recording.
Old recording and clip IDs and paths are unchanged.

Migration 0330 creates an empty append-only table. No initial association
is installed. Only after the reviewed merge activation GO, use a reviewed
JSON request containing these exact fields:

```json
{
  "source_recording_id": 330,
  "source_stream_id": 186,
  "canonical_recording_id": 404,
  "canonical_stream_id": 195,
  "review_sha256": "2b0e3e9410723730dabfe577657c4b4da3811342a6ef215a1458f9150147c1a1",
  "approval_reference": "<separate approved merge GO>"
}
```

`stoaramactl recordings link-history --request FILE --expected-sha256 SHA`
is read-only by default. It validates both account47 record identities and
the disjoint July 2 catalog span. Only a separate reviewed `--apply`
appends the link; retrying identical request bytes is idempotent. No
unreviewed generic alias, delete/update/release operation or FK changes
are introduced.

`stoaramactl recordings history --stream 195` shows the canonical
recording(s), linked earlier history, catalog span/count/bytes/purged
count, and each recording's real active Best14 dates. Those counts do not
claim video is downloadable or that gaps are filled. The existing
recording 330 link remains independently addressable. Identity or
catalog-span drift suppresses the alias projection rather than changing
its immutable record.

No worker or cleanup system resolves the alias. In particular, never give
stream 186 stream 195's retention window; its old footage must remain
held. This is an operator read surface only, not a new public serve map.
