-- KE V3 custody, the name+size proof (Deniz, Nov 29: "we dont need checksums. but file name plus size exact same is
-- fine enough for dupe check"; Dec 6: "we dont need checksum v3 verification just file name + size exact match").
--
-- 0333/0337 custody is one proof: a v3verify --md5 receipt whose V3 MD5 equals the single-part R2 ETag, refreshed by a
-- later stat receipt. Reading every byte of the V3 copy again is not what Deniz asked for. This migration adds a second,
-- explicitly typed proof at the same evidence tables:
--  * ke_v3_receipts.proof_kind names it: 'md5' for every row already recorded (and every --md5 receipt), 'name_size'
--    for walker v5's own stat-v3 receipt. The parser is the same v5 stat-v3 reader; only what the receipt may claim, and
--    what a retire run must show, differs.
--  * A name_size receipt is its own stat refresh at record (the same bytes, walk and verified_at), so a name_size row
--    may carry stat_receipt_sha256 = receipt_sha256. Every md5 row keeps 0337's rule (a distinct, later stat receipt).
--    The strictly-newer-than-custody rule at retire is unchanged for both: ke_v3_attempt_receipts and
--    ke_v3_retire_admit still demand a different stat receipt than the custody's.
--
-- Nothing else moves: no append-only row, id, seal, attempt, waiver, transfer, hold, permission or wire limit is
-- touched, and no existing row changes its proof kind. The wire still re-checks the catalog, holds and the live source
-- object (exact size and ETag) per key; a name_size proof is a custody proof, never a permission.
SET LOCAL lock_timeout = '5s';

CREATE TYPE ke_v3_proof_kind AS ENUM ('md5', 'name_size');

-- Every recorded receipt predates this proof and is 0333's content proof. The default backfills those rows in place (no
-- rewrite) and is then dropped, so a new receipt must name its proof.
ALTER TABLE ke_v3_receipts ADD COLUMN proof_kind ke_v3_proof_kind NOT NULL DEFAULT 'md5';
ALTER TABLE ke_v3_receipts ALTER COLUMN proof_kind DROP DEFAULT;

-- 0337 forbade a receipt's stat refresh from being the receipt itself, which only the md5 proof needs. A name_size
-- receipt is one walk: its stat fields are its own, and the seal, the 24 h bound and the retire comparison still judge
-- it. Every md5 row keeps the original rule.
ALTER TABLE ke_v3_receipts DROP CONSTRAINT ke_v3_receipts_stat_sha;
ALTER TABLE ke_v3_receipts ADD CONSTRAINT ke_v3_receipts_stat_sha CHECK (stat_receipt_sha256 ~ '^[a-f0-9]{64}$'
 AND (stat_receipt_sha256 <> receipt_sha256 OR proof_kind = 'name_size'));

-- A name_size receipt vouches for no digest: its stat fields are its own walk, the same walk its members were read
-- from. Anything else would claim a second read it never made.
ALTER TABLE ke_v3_receipts ADD CONSTRAINT ke_v3_receipts_name_size_self CHECK (proof_kind <> 'name_size'
 OR (stat_receipt_sha256 = receipt_sha256 AND stat_walk_sha256 = walk_sha256 AND stat_verified_at = verified_at));
