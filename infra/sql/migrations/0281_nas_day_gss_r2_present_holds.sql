-- Narrow the non-Keep-Everything NAS day GSS hold to the generations that are
-- still live, and to the outputs R2 does not hold.
--
-- Owner (Deniz, Nov 28): "only need to keep copies for things in keep 20 (on
-- nas) keep everything stitched (on r2) best 14 (on r2 but also on nas via keep
-- 20) rest can be deleted when confirmed not in that list"; "Live + 1
-- rollback". Chief of staff (Mooney, Nov 29): "a non-KE NAS raw outside keep-20
-- is held only if it's a source of a live or rollback stitched output that is
-- NOT present in R2 at exact key+size. Check it with a live R2 HEAD at plan
-- time and again just before the unit's delete. KE and keep-20 stay untouched
-- by the NAS lane."
--
-- 0261/0280 held every source clip of every GSS generation, so the day lane
-- found no units at all (7,277/7,277 NAS-present clips held on stream 17314).
-- This migration keeps every existing refusal and narrows exactly one: a clip
-- that sources only older generations is no longer held by the GSS rule, and a
-- clip that sources a live or rollback generation is released only when every
-- output it sources from that generation is proven present in R2 at the
-- registry's exact key and size (and etag, when that etag is a single-part
-- MD5). R2 has no authority in SQL: the server HEADs each output at admission,
-- at enable and again just before each permit, and records one append-only
-- receipt per check, unit, output and clip. A 404, a 5xx, a timeout, a
-- transport error, a size or etag mismatch, or a live or rollback source the
-- roster did not attribute to an output keeps the clip held.

-- Per generation, the source clips the roster resolved. Whether a clip sources
-- a live or rollback output can only be answered per generation, so the loader
-- records these beside the distinct-clip hold set (0261). Append-only: the
-- import adds, never releases.
CREATE TABLE nas_cleanup_gss_source_generation_clips (
 generation text NOT NULL CHECK(generation <> '' AND generation = btrim(generation) AND octet_length(generation) <= 200),
 clip_id bigint NOT NULL,
 PRIMARY KEY (generation, clip_id)
);
CREATE INDEX nas_cleanup_gss_source_generation_clips_clip ON nas_cleanup_gss_source_generation_clips (clip_id);
CREATE FUNCTION nas_cleanup_gss_generation_clips_immutable() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
 RAISE EXCEPTION 'GSS source generation clips are append-only';
END $$;
CREATE TRIGGER nas_cleanup_gss_generation_clips_guard BEFORE UPDATE OR DELETE
 ON nas_cleanup_gss_source_generation_clips FOR EACH ROW
 EXECUTE FUNCTION nas_cleanup_gss_generation_clips_immutable();

-- One stitched delivery output of one generation, and one source clip it was
-- stitched from: the exact registry key and size the HEAD proof compares, and
-- the registry etag when it is a single-part MD5. An empty etag is a multipart
-- upload, which only the size can check.
CREATE TABLE nas_cleanup_gss_source_outputs (
 generation text NOT NULL CHECK(generation <> '' AND generation = btrim(generation) AND octet_length(generation) <= 200),
 object_key text NOT NULL CHECK(object_key <> '' AND object_key = btrim(object_key) AND octet_length(object_key) <= 1024),
 clip_id bigint NOT NULL,
 size_bytes bigint NOT NULL CHECK(size_bytes > 0),
 etag text NOT NULL DEFAULT '' CHECK(etag = btrim(etag) AND (etag = '' OR etag ~ '^[a-f0-9]{32}$')),
 PRIMARY KEY (generation, object_key, clip_id)
);
CREATE INDEX nas_cleanup_gss_source_outputs_clip ON nas_cleanup_gss_source_outputs (clip_id);
CREATE FUNCTION nas_cleanup_gss_source_outputs_immutable() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
 RAISE EXCEPTION 'GSS source outputs are append-only';
END $$;
CREATE TRIGGER nas_cleanup_gss_source_outputs_guard BEFORE UPDATE OR DELETE
 ON nas_cleanup_gss_source_outputs FOR EACH ROW EXECUTE FUNCTION nas_cleanup_gss_source_outputs_immutable();

-- The rollback generation of a completed load: the generation that was live
-- before it, as the previous completed load recorded it. Owner: "Live + 1
-- rollback". A first load has none. A recorded rollback generation must be one
-- the load's own index names, so the live/rollback pair is always covered by
-- the roster the load proved complete.
ALTER TABLE nas_cleanup_gss_roster_loads ADD COLUMN rollback_generation text NOT NULL DEFAULT '';
CREATE FUNCTION guard_nas_cleanup_gss_load_rollback() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
 IF NEW.rollback_generation <> '' AND NOT EXISTS(
  SELECT 1 FROM nas_cleanup_gss_generation_indexes i
  WHERE i.generations_sha256=NEW.generations_sha256 AND NEW.rollback_generation = ANY(i.generations)) THEN
  RAISE EXCEPTION 'GSS roster load names a rollback generation its index does not';
 END IF;
 RETURN NEW;
END $$;
CREATE TRIGGER nas_cleanup_gss_load_rollback_guard BEFORE INSERT ON nas_cleanup_gss_roster_loads
 FOR EACH ROW EXECUTE FUNCTION guard_nas_cleanup_gss_load_rollback();

-- The live and rollback outputs one clip sources, in the completed load in
-- force: one row per output with the registry key, size and (single-part MD5)
-- etag the proof compares, or one unattributed row (object_known false) when
-- the roster names the clip a source of a live or rollback generation but
-- records no output for it, when a 0261 hold has no recorded generation at all,
-- when no completed load exists, or when the public delivery no longer serves
-- the generation the load proved complete. No rows at all means the clip
-- sources only older generations, so the GSS rule no longer holds it.
--
-- Three fail-open holes are closed here:
--  * rolloutback. Every load 0280 recorded predates this column, so those rows
--    keep its default '' and the previous live generation would look like any
--    other older generation, releasing its sources. When the column is empty
--    the rollback is derived: the most recent live generation a completed load
--    recorded that is not this one. Generations only ever grow (0280), so the
--    index always still names it.
--  * the pin moved. A completed load is proof of the roster it imported, not of
--    what the public delivery serves now. When gss_public_generation_pin names
--    another generation (or no row at all, which fails closed), no generation a
--    clip sources can be called old: every 0261 hold and every recorded
--    generation source answers one unattributed row and stays held.
--  * an unprovable source. A clip stays held unless every generation it is
--    recorded as a source of is provably neither live nor rollback.
CREATE FUNCTION nas_cleanup_day_gss_live(clip bigint)
RETURNS TABLE (generation text, object_key text, size_bytes bigint, etag text, object_known boolean)
LANGUAGE sql STABLE AS $$
 WITH live AS (
  SELECT l.id, l.live_generation AS live,
   coalesce(nullif(l.rollback_generation, ''), coalesce((
    SELECT p.live_generation FROM nas_cleanup_gss_roster_loads p
    WHERE p.id < l.id AND p.live_generation <> l.live_generation
    ORDER BY p.id DESC LIMIT 1), '')) AS rollback
  FROM nas_cleanup_gss_roster_loads l ORDER BY l.id DESC LIMIT 1
 ), unproven AS (
  -- No completed load, or a public delivery pinned to a generation that load
  -- did not serve live: nothing this clip sources can be proven old.
  SELECT 1 WHERE NOT EXISTS(SELECT 1 FROM live l WHERE EXISTS(
   SELECT 1 FROM gss_public_generation_pin p WHERE p.generation = l.live))
 ), generations AS (
  SELECT g.generation FROM live l CROSS JOIN LATERAL (VALUES (l.live), (l.rollback)) g(generation)
  WHERE g.generation <> ''
 ), sourced AS (
  SELECT sc.generation FROM generations
  JOIN nas_cleanup_gss_source_generation_clips sc ON sc.generation=generations.generation AND sc.clip_id=clip
  UNION
  -- A 0261 hold the roster has not yet attributed to any generation.
  SELECT '' WHERE EXISTS(SELECT 1 FROM nas_cleanup_gss_source_holds h WHERE h.clip_id=clip)
   AND NOT EXISTS(SELECT 1 FROM nas_cleanup_gss_source_generation_clips g WHERE g.clip_id=clip)
 ), known AS (
  SELECT s.generation, o.object_key, o.size_bytes, o.etag
  FROM sourced s
  JOIN nas_cleanup_gss_source_outputs o ON o.clip_id=clip AND o.generation=s.generation
 ), held_without_proof AS (
  SELECT true WHERE EXISTS(SELECT 1 FROM unproven)
   AND (EXISTS(SELECT 1 FROM nas_cleanup_gss_source_holds h WHERE h.clip_id=clip)
     OR EXISTS(SELECT 1 FROM nas_cleanup_gss_source_generation_clips g WHERE g.clip_id=clip))
 )
 SELECT generation, object_key, size_bytes, etag, true FROM known
 WHERE NOT EXISTS(SELECT 1 FROM held_without_proof)
 UNION ALL
 -- A sourced live/rollback generation with no recorded output, or a clip whose
 -- attribution the current pin no longer proves: no HEAD can prove it, so the
 -- clip stays held.
 SELECT s.generation, '', 0::bigint, '', false
 FROM sourced s WHERE NOT EXISTS(SELECT 1 FROM known k WHERE k.generation=s.generation)
  AND NOT EXISTS(SELECT 1 FROM held_without_proof)
 UNION ALL
 SELECT '', '', 0::bigint, '', false FROM held_without_proof
 ORDER BY 1,2
$$;

-- Every 0261 refusal except the GSS hold: incidents, delivery source holds and
-- a delivery path hold. Keep Everything keeps every 0241 hold.
CREATE FUNCTION nas_cleanup_day_clip_held_base(clip bigint, keep_everything boolean) RETURNS boolean LANGUAGE sql STABLE AS $$
 SELECT CASE WHEN keep_everything THEN nas_cleanup_day_ke_clip_held(clip) ELSE
  EXISTS(SELECT 1 FROM nas_cleanup_incident_sources h WHERE h.clip_id=clip)
  OR EXISTS(SELECT 1 FROM nas_cleanup_incident_files h WHERE h.kind='raw' AND h.source_id=clip)
  OR EXISTS(SELECT 1 FROM delivery_nas_source_holds h WHERE h.clip_id=clip)
  OR EXISTS(SELECT 1 FROM recording_clips c WHERE c.id=clip
   AND delivery_nas_held('raw',c.id,c.display_path,lower(c.sha256),c.size_bytes)) END
$$;

-- The conservative predicate, for every caller that holds no R2 authority (the
-- preparer, the runner, operator queries): a live or rollback source stays
-- held. The server replaces the GSS part with its own live HEAD proof.
CREATE OR REPLACE FUNCTION nas_cleanup_day_clip_held(clip bigint, keep_everything boolean) RETURNS boolean LANGUAGE sql STABLE AS $$
 SELECT nas_cleanup_day_clip_held_base(clip, keep_everything)
  OR (NOT keep_everything AND EXISTS(SELECT 1 FROM nas_cleanup_day_gss_live(clip)))
$$;

-- One append-only receipt per check, unit, output and clip: the live R2 HEAD's
-- status, size and etag, and the verdict the server drew from them. A unit is
-- permitted only when every receipt of that same check says present. plan_id
-- and unit_id are null for an admission check, which precedes both rows.
CREATE TABLE nas_cleanup_day_gss_receipts (
 id bigserial PRIMARY KEY,
 phase text NOT NULL CHECK(phase IN ('admission','enable','permit')),
 plan_id bigint,
 unit_id bigint,
 generation text NOT NULL DEFAULT '' CHECK(generation = btrim(generation) AND octet_length(generation) <= 200),
 clip_id bigint NOT NULL,
 object_key text NOT NULL DEFAULT '' CHECK(object_key = btrim(object_key) AND octet_length(object_key) <= 1024),
 expected_size bigint NOT NULL DEFAULT 0 CHECK(expected_size >= 0),
 head_status integer NOT NULL DEFAULT 0 CHECK(head_status BETWEEN 0 AND 599),
 head_size bigint NOT NULL DEFAULT 0 CHECK(head_size >= 0),
 head_etag text NOT NULL DEFAULT '' CHECK(octet_length(head_etag) <= 128),
 verdict text NOT NULL CHECK(verdict IN ('present','missing','size','etag','error','unattributed')),
 checked_at timestamptz NOT NULL DEFAULT clock_timestamp()
);
CREATE INDEX nas_cleanup_day_gss_receipts_unit ON nas_cleanup_day_gss_receipts (unit_id, id);
CREATE FUNCTION nas_cleanup_day_gss_receipts_immutable() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
 RAISE EXCEPTION 'day GSS receipts are append-only';
END $$;
CREATE TRIGGER nas_cleanup_day_gss_receipts_guard BEFORE UPDATE OR DELETE
 ON nas_cleanup_day_gss_receipts FOR EACH ROW EXECUTE FUNCTION nas_cleanup_day_gss_receipts_immutable();
