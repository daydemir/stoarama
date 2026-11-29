-- Narrow the non-Keep-Everything NAS day GSS hold to the generations the owner
-- keeps: live and one rollback.
--
-- Production (#697 deployed, load id 2): live 8b33b273798439d631db2d4072d471e2,
-- rollback_generation ''. Both completed loads served 8b33b2737984 live, so
-- "the most recent distinct previous live" is '' too and 0281 protected only
-- the live generation - while the load's own index names the live and rollback
-- d01d97fc5077a4723f1a84c7f9396bca generations and the roster loaded both
-- (569,666 clips each). On stream 17314 a sample of 2,000 NAS-present clips was
-- entirely in nas_cleanup_gss_source_holds (0261) and none of it was in
-- nas_cleanup_gss_source_generation_clips: these are sources of OLDER
-- generations only. The day lane still found 0 units, because 0281 answers an
-- unattributed row for "a 0261 hold the roster has not yet attributed to any
-- generation", so every clip stayed held.
--
-- Three corrections, all fail-closed:
--  * The rollback is in the index. Every load written before 0281 keeps
--    rollback_generation '' and derives the rollback from the previous live
--    generation. When there is no distinct previous live either - a reload of
--    the same live generation - every generation the load's own index names
--    that is not the live one is rollback. Today the index is exactly live +
--    rollback, so a clip sourced by either generation stays held unless every
--    output it sources from it is proven present in R2.
--  * A 0261 hold with no recorded generation is not a source of anything the
--    load covers. A completed load proves the roster complete only over the
--    generations its index names; when that index names exactly the live and
--    rollback generations, the load's distinct counts prove it covers them, and
--    gss_public_generation_pin still serves the load's live generation, a
--    complete roster attributes every live or rollback source. A hold it did
--    not attribute is therefore provably an older generation's source and the
--    GSS rule does not hold it. Every other case - no completed load, an index
--    naming more generations, a load that does not prove them, a pin that moved
--    - keeps today's unattributed, fail-closed row.
--  * A load's counts are not its attribution. Two recorded counts of the live
--    and rollback generations describe a roster the import counted, not rows it
--    actually recorded, and a load written before 0281 never backfilled
--    nas_cleanup_gss_source_generation_clips. Requiring that table to hold at
--    least the counted rows per protected generation is what makes "a hold the
--    roster did not attribute" mean older: without it a complete-looking load
--    releases every hold, including its own live and rollback sources.
--
-- Every other refusal is unchanged: incident, delivery source, delivery path,
-- Keep Everything, keep 20 and Best-14 all still decide on their own, and the
-- server still HEADs every attributed output at admission, at enable and again
-- just before each permit. This only replaces the function; 0281 is history.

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
  -- The distinct source clips the roster import actually recorded for every
  -- protected generation (0281). A load that predates 0281 never backfilled
  -- this table, so the load's counts alone prove nothing about attribution.
  SELECT pr.generation, (SELECT count(*) FROM nas_cleanup_gss_source_generation_clips sc
   WHERE sc.generation = pr.generation) AS rows
  FROM protected pr
 ), covered AS (
  -- The load proves the roster complete over exactly the live and rollback
  -- generations - today's index is exactly live + rollback - with the distinct
  -- clip count of each, and the pin still serves its live generation. A complete
  -- roster then attributes every live or rollback source, so a 0261 hold it did
  -- not attribute is provably an older generation's.
  --
  -- The recorded attribution must exist, too: each protected generation needs at
  -- least the number of generation_clips rows the load counted. A roster whose
  -- latest load predates 0281 has recorded counts but no per-generation rows, so
  -- its 0261 holds are not proven older and it never covers anything. A
  -- non-numeric count fails closed through the CASE, never a cast.
  SELECT 1 FROM indexed i
  JOIN gss_public_generation_pin p ON p.generation = i.live
  WHERE cardinality(i.generations) = 2
   AND (SELECT count(*) FROM jsonb_object_keys(i.counts)) = cardinality(i.generations)
   AND NOT EXISTS(SELECT 1 FROM unnest(i.generations) g
    WHERE NOT EXISTS(SELECT 1 FROM protected pr WHERE pr.generation = g))
   AND NOT EXISTS(SELECT 1 FROM protected pr WHERE NOT (pr.generation = ANY(i.generations)))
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
  -- while the load in force cannot prove its index is exactly live + rollback.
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
