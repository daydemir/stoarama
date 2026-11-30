-- Keep Everything stitched survivors for the NAS day lane.
--
-- Owner (Deniz): "Locked single copy"; "keep everything stitched (on r2)";
-- "stitched copy is enough". Chief of staff (Mooney): a Keep Everything NAS raw
-- outside keep-20 may go when R2 holds its survivor, verified live: the full
-- stitched output whose lineage manifest names that clip, HEADed at its exact
-- key, size and (single-part) etag. Unknown keeps.
--
-- 0256 named a KE unit's exact media and had the server require each raw's own
-- R2 counterpart. The owner's rule is narrower and cheaper: the stitched
-- output is the survivor, and its lineage is recording_collation_outputs
-- (0158), whose source_clip_ids the stitcher wrote and 0201/0211/0262 make
-- immutable. This migration adds the loaded proof of that cover.
--
-- stoaramactl nas-ke-survivors load takes a reviewed JSONL of the KE stitched
-- outputs and proves it once: every row resolves to exactly one catalogued
-- output, at the catalogued size and sha256, whose source clips are exactly the
-- row's cover and all of a keep-everything stream, and whose live R2 object is
-- present at the row's size and (single-part) etag. It records one completion
-- row and the per-slot cover in one transaction under its own advisory lock,
-- and it never releases anything: rows are additive evidence. The server still
-- HEADs every covering output at admission, at enable and again immediately
-- before each permit, and writes one append-only receipt per check and unit.

-- One completed survivor load: the reviewed list's digest and the totals the
-- transaction proved. Only a row here can make a KE day unit admissible.
CREATE TABLE nas_cleanup_ke_survivor_loads (
 id bigserial PRIMARY KEY,
 survivors_sha256 text NOT NULL CHECK (survivors_sha256 ~ '^[a-f0-9]{64}$'),
 outputs bigint NOT NULL CHECK (outputs > 0),
 clips bigint NOT NULL CHECK (clips > 0),
 covers bigint NOT NULL CHECK (covers > 0),
 loaded_at timestamptz NOT NULL DEFAULT clock_timestamp()
);
CREATE INDEX nas_cleanup_ke_survivor_loads_latest ON nas_cleanup_ke_survivor_loads (id DESC);

CREATE FUNCTION nas_cleanup_ke_survivor_loads_immutable() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
 RAISE EXCEPTION 'KE survivor loads are append-only';
END $$;
CREATE TRIGGER nas_cleanup_ke_survivor_loads_guard BEFORE UPDATE OR DELETE ON nas_cleanup_ke_survivor_loads
 FOR EACH ROW EXECUTE FUNCTION nas_cleanup_ke_survivor_loads_immutable();

-- One stitched output of one load, and one source clip its lineage manifest
-- covers: the exact key, size and (single-part MD5) etag the server's HEAD
-- proof compares. An empty etag is a multipart upload, which only the size can
-- check. The loader records a multipart row as empty: a "-N" etag digests the
-- part layout, not the bytes, so it would compare against nothing.
CREATE TABLE nas_cleanup_ke_survivors (
 load_id bigint NOT NULL REFERENCES nas_cleanup_ke_survivor_loads(id),
 output_id bigint NOT NULL CHECK (output_id > 0),
 object_key text NOT NULL CHECK (object_key <> '' AND object_key = btrim(object_key) AND octet_length(object_key) <= 1024),
 size_bytes bigint NOT NULL CHECK (size_bytes > 0),
 sha256 text NOT NULL CHECK (sha256 ~ '^[0-9a-f]{64}$'),
 etag text NOT NULL DEFAULT '' CHECK (etag = btrim(etag) AND (etag = '' OR etag ~ '^[a-f0-9]{32}$')),
 clip_id bigint NOT NULL CHECK (clip_id > 0),
 source text NOT NULL CHECK (source IN ('ke-cover','served','rollback')),
 PRIMARY KEY (load_id, output_id, clip_id)
);
CREATE INDEX nas_cleanup_ke_survivors_clip ON nas_cleanup_ke_survivors (clip_id);

CREATE FUNCTION nas_cleanup_ke_survivors_immutable() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
 RAISE EXCEPTION 'KE survivors are append-only';
END $$;
CREATE TRIGGER nas_cleanup_ke_survivors_guard BEFORE UPDATE OR DELETE ON nas_cleanup_ke_survivors
 FOR EACH ROW EXECUTE FUNCTION nas_cleanup_ke_survivors_immutable();

-- The covering outputs of one clip in the latest completed load. No rows mean
-- the clip is not covered, which keeps its unit: unknown is not proof.
CREATE FUNCTION nas_cleanup_ke_survivor_cover(clip bigint)
RETURNS TABLE (output_id bigint, object_key text, size_bytes bigint, etag text, sha256 text)
LANGUAGE sql STABLE AS $$
 SELECT s.output_id, s.object_key, s.size_bytes, s.etag, s.sha256
 FROM nas_cleanup_ke_survivors s
 WHERE s.load_id = (SELECT max(id) FROM nas_cleanup_ke_survivor_loads) AND s.clip_id = clip
 ORDER BY s.object_key
$$;

-- One append-only receipt per KE check, unit, output and clip: the live R2
-- HEAD's status, size and etag, and the verdict the server drew from them. A
-- clip no survivor covers is receipted as uncovered. plan_id and unit_id are
-- null for an admission check, which precedes both rows.
CREATE TABLE nas_cleanup_ke_receipts (
 id bigserial PRIMARY KEY,
 phase text NOT NULL CHECK(phase IN ('admission','enable','permit')),
 plan_id bigint,
 unit_id bigint,
 output_id bigint NOT NULL DEFAULT 0 CHECK(output_id >= 0),
 object_key text NOT NULL DEFAULT '' CHECK(object_key = btrim(object_key) AND octet_length(object_key) <= 1024),
 clip_id bigint NOT NULL CHECK(clip_id > 0),
 expected_size bigint NOT NULL DEFAULT 0 CHECK(expected_size >= 0),
 expected_etag text NOT NULL DEFAULT '' CHECK(expected_etag = btrim(expected_etag) AND octet_length(expected_etag) <= 64),
 head_status integer NOT NULL DEFAULT 0 CHECK(head_status BETWEEN 0 AND 599),
 head_size bigint NOT NULL DEFAULT 0 CHECK(head_size >= 0),
 head_etag text NOT NULL DEFAULT '' CHECK(octet_length(head_etag) <= 128),
 verdict text NOT NULL CHECK(verdict IN ('present','missing','size','etag','error','uncovered')),
 checked_at timestamptz NOT NULL DEFAULT clock_timestamp()
);
CREATE INDEX nas_cleanup_ke_receipts_unit ON nas_cleanup_ke_receipts (unit_id, id);
CREATE INDEX nas_cleanup_ke_receipts_clip ON nas_cleanup_ke_receipts (clip_id);

CREATE FUNCTION nas_cleanup_ke_receipts_immutable() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
 RAISE EXCEPTION 'KE day receipts are append-only';
END $$;
CREATE TRIGGER nas_cleanup_ke_receipts_guard BEFORE UPDATE OR DELETE ON nas_cleanup_ke_receipts
 FOR EACH ROW EXECUTE FUNCTION nas_cleanup_ke_receipts_immutable();
