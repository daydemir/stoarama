-- Prove the day GSS roster complete from the counts each load recorded, not
-- from a count over the attribution table on every call.
--
-- Production finding (Nov 29, after #699/0283): nas_cleanup_day_gss_live is
-- correct but costs about 0.15 s per clip. EXPLAIN (ANALYZE, BUFFERS) on its
-- body named the cause: the completeness gate's `clipped` CTE ran
--   count(*) FROM nas_cleanup_gss_source_generation_clips WHERE generation = ...
-- once per protected generation, and the planner answered it with a Seq Scan
-- over the whole table (1,708,998 rows, 569,666 of them for each of the three
-- generations), twice per call. The live and rollback generations each own a
-- third of the table, so no index is ever worth using for that count: every
-- clip the preparer and the runner ask about scans all 1.7M rows. 50 clips took
-- 8.2 s; 2,000 clips hit the 120 s statement timeout, the plan failed closed and
-- every stream planned 0 units.
--
-- 0284 changes where that count comes from and nothing about what it proves.
-- The loader records, per completed load and index generation, the distinct
-- source clips it attributed, in one append-only row, in the transaction that
-- inserts the attribution. The two counts are compared exactly as before - a
-- protected generation needs at least the number of clips the load's index
-- counted - so a load whose recorded count is short still fails closed, and the
-- gate no longer reads the attribution table at all.
--
-- The migration backfills every load already completed from the attribution,
-- once, inside an explicit transaction: the count is the one the old gate
-- computed on every call, so a load that was covered before this migration is
-- covered after it and one that was held stays held.
--
-- A load row inserted without those counts (a stoaramctl built before 0284, or
-- a fixture that writes a completion row straight into the table) keeps its
-- 0283 verdict: its completeness count is read from the attribution, exactly
-- where 0283 read it. That fallback is the old, slow path and no load the
-- migration backfilled or the 0284 loader recorded ever takes it.
--
-- Every other semantic is 0283's, unchanged: a pin that moved (every hold and
-- every generation source answers one unattributed row), no completed load, a
-- short or non-numeric index count, a superset index that includes the live and
-- rollback generations, the recorded or derived rollback, the live/rollback
-- attribution and the R2 HEAD proof. Incident, delivery source, delivery path,
-- Keep Everything, keep 20 and Best-14 all still decide on their own.

-- One row per completed load and index generation: the distinct source clips
-- that load attributed to that generation. Append-only, like the attribution it
-- summarizes, and the only place the day GSS gate reads a clip count.
CREATE TABLE nas_cleanup_gss_load_generation_clips_counts (
 load_id bigint NOT NULL,
 generation text NOT NULL CHECK(generation <> '' AND generation = btrim(generation) AND octet_length(generation) <= 200),
 clips bigint NOT NULL CHECK(clips >= 0),
 PRIMARY KEY (load_id, generation)
);
CREATE FUNCTION nas_cleanup_gss_load_counts_immutable() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
 RAISE EXCEPTION 'GSS load generation clip counts are append-only';
END $$;
CREATE TRIGGER nas_cleanup_gss_load_counts_guard BEFORE UPDATE OR DELETE
 ON nas_cleanup_gss_load_generation_clips_counts FOR EACH ROW
 EXECUTE FUNCTION nas_cleanup_gss_load_counts_immutable();

-- Every lookup nas_cleanup_day_gss_live makes is index-driven, so 0284 adds no
-- index: the attribution is read by (generation, clip_id) (its primary key) and
-- by clip_id (0281's _clip index), the outputs and holds by clip_id (0281), the
-- loads by their id-descending index (0280) and a load's index by its digest
-- (primary key). The counts this migration adds are read by
-- (load_id, generation), this table's primary key.

-- The live and rollback outputs one clip sources, in the completed load in
-- force: one row per output with the registry key, size and (single-part MD5)
-- etag the proof compares, or one unattributed row (object_known false) when
-- the roster names the clip a source of a live or rollback generation but
-- records no output for it, when a 0261 hold is not proven an older
-- generation's source, when no completed load exists, or when the public
-- delivery no longer serves the generation the load proved complete. No rows at
-- all means the clip is provably not a live or rollback source, so the GSS rule
-- no longer holds it.
CREATE OR REPLACE FUNCTION nas_cleanup_day_gss_live(clip bigint)
RETURNS TABLE (generation text, object_key text, size_bytes bigint, etag text, object_known boolean)
LANGUAGE sql STABLE AS $$
 WITH load AS (
  SELECT l.id, l.live_generation AS live, l.generations_sha256, l.counts,
   -- The recorded rollback, else the most recent generation an earlier load
   -- served live that is not this one, else '' (none to derive).
   coalesce(nullif(l.rollback_generation, ''), coalesce((
    SELECT p.live_generation FROM nas_cleanup_gss_roster_loads p
    WHERE p.id < l.id AND p.live_generation <> l.live_generation
    ORDER BY p.id DESC LIMIT 1), '')) AS rollback
  FROM nas_cleanup_gss_roster_loads l ORDER BY l.id DESC LIMIT 1
 ), indexed AS (
  -- The index the load was proved complete against. No row when it has gone,
  -- which fails closed: nothing can be shown to be an older generation.
  SELECT l.id, l.live, l.rollback, l.counts, i.generations
  FROM load l JOIN nas_cleanup_gss_generation_indexes i ON i.generations_sha256 = l.generations_sha256
 ), protected AS (
  -- Live. The recorded or previous-live rollback. And, when the load records
  -- neither, every other generation its own index names: "Live + 1 rollback".
  SELECT l.live AS generation FROM load l
  UNION
  SELECT l.rollback FROM load l WHERE l.rollback <> ''
  UNION
  SELECT g FROM indexed i CROSS JOIN LATERAL unnest(i.generations) g
  WHERE i.rollback = '' AND g <> i.live
 ), unproven AS (
  -- No completed load, or a public delivery pinned to a generation that load
  -- did not serve live: nothing this clip sources can be proven old.
  SELECT 1 WHERE NOT EXISTS(SELECT 1 FROM load l
   JOIN gss_public_generation_pin p ON p.generation = l.live)
 ), clipped AS (
  -- The distinct source clips the load recorded for every protected generation
  -- (0284), one indexed row per protected generation, and the only place this
  -- function learns a count. A load that recorded counts for ANY generation has
  -- every protected generation read from them, so one missing row counts as 0
  -- and fails closed rather than falling back.
  SELECT pr.generation, coalesce(c.clips, 0) AS rows
  FROM protected pr
  CROSS JOIN load l
  LEFT JOIN nas_cleanup_gss_load_generation_clips_counts c
   ON c.load_id = l.id AND c.generation = pr.generation
  WHERE EXISTS(SELECT 1 FROM nas_cleanup_gss_load_generation_clips_counts cc WHERE cc.load_id = l.id)
  UNION ALL
  -- A load that recorded no counts at all - a completion row a pre-0284 binary
  -- or a fixture wrote - keeps its 0283 verdict: the count is read from the
  -- attribution, exactly where 0283 read it. That is the whole-generation scan
  -- this migration removes from every load the migration backfilled and every
  -- load the 0284 loader records.
  SELECT pr.generation, (SELECT count(*) FROM nas_cleanup_gss_source_generation_clips sc
   WHERE sc.generation = pr.generation)
  FROM protected pr
  CROSS JOIN load l
  WHERE NOT EXISTS(SELECT 1 FROM nas_cleanup_gss_load_generation_clips_counts cc WHERE cc.load_id = l.id)
 ), covered AS (
  -- The load proves the roster complete over exactly the live and rollback
  -- generations with the distinct clip count of each, and the pin still serves
  -- its live generation. A complete roster then attributes every live or
  -- rollback source, so a 0261 hold it did not attribute is provably an older
  -- generation's.
  --
  -- The load's index must INCLUDE those two generations, and a superset is
  -- fine: the loader still refuses an index that drops a generation an earlier
  -- load recorded (0280), so a wider index is the normal shape and says nothing
  -- against the two generations the load counted. Requiring equality here is
  -- what made the release unable to fire once a third generation was published.
  --
  -- The recorded count must be complete, too: each protected generation needs
  -- at least the number of clips the load counted. A load whose latest import
  -- predates 0281 recorded counts but no per-generation attribution, so its
  -- count is short and its 0261 holds are never proven older. A non-numeric
  -- count fails closed through the CASE, never a cast.
  SELECT 1 FROM indexed i
  JOIN gss_public_generation_pin p ON p.generation = i.live
  WHERE NOT EXISTS(SELECT 1 FROM protected pr WHERE NOT (pr.generation = ANY(i.generations)))
   AND NOT EXISTS(SELECT 1 FROM protected pr
    WHERE coalesce(i.counts ->> pr.generation, '') !~ '^[1-9][0-9]{0,8}$')
   AND NOT EXISTS(SELECT 1 FROM clipped c
    WHERE CASE WHEN coalesce(i.counts ->> c.generation, '') ~ '^[1-9][0-9]{0,8}$'
     THEN c.rows < (i.counts ->> c.generation)::bigint
     ELSE true END)
 ), sourced AS (
  SELECT sc.generation FROM protected
  JOIN nas_cleanup_gss_source_generation_clips sc ON sc.generation = protected.generation AND sc.clip_id = clip
  UNION
  -- A 0261 hold the roster has not attributed to any generation: a source only
  -- while the load in force cannot prove the generations the owner keeps.
  SELECT '' WHERE EXISTS(SELECT 1 FROM nas_cleanup_gss_source_holds h WHERE h.clip_id = clip)
   AND NOT EXISTS(SELECT 1 FROM nas_cleanup_gss_source_generation_clips g WHERE g.clip_id = clip)
   AND NOT EXISTS(SELECT 1 FROM covered)
 ), known AS (
  SELECT s.generation, o.object_key, o.size_bytes, o.etag
  FROM sourced s
  JOIN nas_cleanup_gss_source_outputs o ON o.clip_id = clip AND o.generation = s.generation
 ), held_without_proof AS (
  SELECT true WHERE EXISTS(SELECT 1 FROM unproven)
   AND (EXISTS(SELECT 1 FROM nas_cleanup_gss_source_holds h WHERE h.clip_id = clip)
     OR EXISTS(SELECT 1 FROM nas_cleanup_gss_source_generation_clips g WHERE g.clip_id = clip))
 )
 SELECT generation, object_key, size_bytes, etag, true FROM known
 WHERE NOT EXISTS(SELECT 1 FROM held_without_proof)
 UNION ALL
 -- A sourced live/rollback generation with no recorded output, or a clip whose
 -- attribution the current pin no longer proves: no HEAD can prove it, so the
 -- clip stays held.
 SELECT s.generation, '', 0::bigint, '', false
 FROM sourced s WHERE NOT EXISTS(SELECT 1 FROM known k WHERE k.generation = s.generation)
  AND NOT EXISTS(SELECT 1 FROM held_without_proof)
 UNION ALL
 SELECT '', '', 0::bigint, '', false FROM held_without_proof
 ORDER BY 1,2
 $$;

-- Backfill every load already completed, once: the distinct clips the
-- attribution records for each of that load's index generations, which is what
-- the old gate counted on every call. The migration runner applies this file in
-- one transaction, so a partially backfilled table never sits beside the new
-- function.
INSERT INTO nas_cleanup_gss_load_generation_clips_counts(load_id, generation, clips)
SELECT l.id, g, (SELECT count(*) FROM nas_cleanup_gss_source_generation_clips sc
 WHERE sc.generation = g)
FROM nas_cleanup_gss_roster_loads l
JOIN nas_cleanup_gss_generation_indexes i ON i.generations_sha256 = l.generations_sha256
CROSS JOIN LATERAL unnest(i.generations) g
ON CONFLICT (load_id, generation) DO NOTHING;
