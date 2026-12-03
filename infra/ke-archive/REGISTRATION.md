# KE archive registration — Phase A only

This is a prospective **archive evidence catalog**, not publication, delivery,
Best-14, continuity certification, or a survivor/deletion permit. The November
30 clockless KE exception is the measured E5 nomination rule, not a claim of
clock continuity. No other stream/purpose inherits this exception.

## Frozen pilot policy

- Account 47, the existing 15 Keep Everything recordings, only exact settled
  v1 unit receipts with v2 per-part proofs from release
  `73e5cc3a312b9005598c8c3f4a8c700086b3eb1b`.
- Cloud instrument `droplet-x86-20261202`: 90/414 skips joined, 37/47
  controls joined, 0.081730% per-join upper bound. Mac instrument
  `mac-homebrew-9.0.2_1`: 88/414, 37/47, 0.080094%, recorded in policy,
  **no admitted Mac release**. Never pool, swap or use the nomination-only
  reference bound; no local canary admitted by this migration.
- Exclude all partial, refused, empty, raw-only and legacy receipts. A settled
  unit records the ordered source partition, including uncovered singletons,
  without claiming those singletons as archive coverage.
- Permanently deny the incident's 15 media keys, corresponding 15 proof keys
  (including absent keys), all 97 source IDs and four unit IDs, on first
  registration and replay. Embedded journal:
  `7bc999f36024dce62022a05ceb110d178e59ba062abfdf749c7d00c941b30609`.
  Incident manifest:
  `93dada4351e59e5f7b58c6da5433e106f108596155a63d3e474101668ab559fe`.
  The denylist is fixed in both Go and immutable DB policy; never synthesize or
  adopt an orphan.

## CLI (only after separate production authorization)

`prepare` reads explicit local index/journal files and their index-derived
receipt files; no scan of orphan proof keys, DB access, R2 read, or producer
run. It produces a new immutable artifact for one recording and local date.
Bounded 64 units, 4,096 sources, 2,048 parts, 64 MiB bundle and aggregate
proof bytes; no network or DB admission for an oversized bundle.
Use the exact active fence endpoint digest, never any credential/URL.
Use optional `--unit ID` to freeze just one indexed unit or add a later
disjoint unit from a previously registered day. A legacy/unapproved receipt
is reported as an exclusion, not normalized or adopted.

```
stoaramactl ke-archive prepare --index /evidence/receipts/index.jsonl \
  --journal /evidence/staged-objects.jsonl --recording 428 \
  --local-date 2026-08-21 --endpoint-sha256 SHA --out NEW_BUNDLE
stoaramactl ke-archive register --bundle NEW_BUNDLE --expected-sha256 BUNDLE_SHA
# Only after separately approved production scope and review reference:
stoaramactl ke-archive register --bundle NEW_BUNDLE --expected-sha256 BUNDLE_SHA \
  --apply --review-ref APPROVAL
```

The bundle retains exact receipt bytes, index row and settled journal rows,
plus the index/journal digests. Its SHA is mandatory on dry-run and apply.
A changed digest is not a replay. The catalog stores exact retained bytes,
typed kind, per-part tool provenance and instrument bound, exact media and
proof identities, and ordered source lineage. All checks must pass for all
parts and sources. Any failure commits no unit or partial batch. Exact replay
returns the original immutable IDs after fresh verification against the same
recorded fence generation.

Run registration only with a read-only R2 credential on the existing authorized host; do not move credentials. The database constraints bind immutable evidence, but only the CLI can conduct the live R2 verification. Direct SQL is not an authorized registration path.

Dry-run is a read-only DB transaction; no catalog rows created. It must refuse
if Phase A schema or actual owner-prefix hold is missing. Receipt-only
`prepare` counts are not a live dry-run or actual registration. Reports give
decimal TB and covered raw **catalog** bytes, not proven NAS paths or bytes
eligible for removal.

## Safety gates

- Migration inserts the real immutable owner-prefix protection covering
  `joined/ke-no-clock-e5-20261130/` (media, proofs, probes and incident);
  existing owner-keep admission refuses any pending retirement. After any
  separately approved migration, all pruning must use a fresh DB protection
  export. No old retirement plan may proceed across this policy change.
- Require the exact existing active writer fence bucket/endpoint and
  unchanged activation and drain timestamps across R2 verification and commit. Never
  activate/release it, invoke a bypass, or write any R2 object.
- Verify every media and proof with fresh conditional checksum HEAD against
  exact settled stage full-GET size, SHA, ETag, checksum, and metadata. A
  metadata hash alone is not accepted. Proof bytes are fetched once via an
  exact conditional GET, counted, hashed, and structurally bound to the
  receipt and full lineage; recheck HEAD identities and generation. No full
  media download or PUT, no redirect/retry/fallback. A refusal is not a
  registration.
- Re-read exact current unpurged and unretired source catalog identities,
  Keep Everything/account, closed hour, absence of competing collation,
  source duplicate and adjacency gates. For apply, lock selected source
  rows in ascending ID order after acquiring the existing 0212 catalog
  epoch shared barrier, shared 0167 cleanup admission lock and exact fence
  row, then verify and insert under bounded READ COMMITTED. Refuse active
  cleanup source-reference/stream freezes and busy locks (NOWAIT, 100ms
  bound); no global exclusive lock or new writer-intent admission. Existing immutable KE policy and original
  raw deletion requirements remain unchanged; FK prevents catalog deletion.
- Register no `recording_collation_*`, delivery, Best-14, K/survivor,
  retirement or NAS entries. Existing deletion consumers cannot see these
  rows as replacement coverage. The source originals are not relieved of
  any existing protection. Phase B (cumulative K/survivor resolver and
  actual NAS path/lineage eligibility) is separate and **not approved**.
- No deployment, production migration, production dry-run, registration
  apply, local/cloud restart, HALT clearance or any deletion follows from
  this PR. Separate owner scope approval required before applying migration
  or performing any registration against production.
