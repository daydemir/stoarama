-- Enforce historical GSS source holds the roster never attributed.
--
-- Production finding (Dec 1): after the roster refresh to cacb0219, a stored
-- 0261 hold with no generation attribution stopped blocking once the load
-- covered the live and rollback generations, while its hold row survived. The
-- verified examples are clips 129976 and 371316: each went from one blocking
-- row to none. Nothing attributes such a clip to any generation, so nothing can
-- prove it an older generation's source. 0300 keeps 0284's body and drops the
-- completeness release from that one branch: an unattributed stored hold always
-- answers one unattributed row (object_known false). Attributed holds keep
-- 0282's semantics: live/rollback by R2 proof, provably older generations
-- released.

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
  -- A 0261 hold the roster has not attributed to any generation stays held
  -- (0300): no roster refresh can prove which generation it sources.
  SELECT '' WHERE EXISTS(SELECT 1 FROM nas_cleanup_gss_source_holds h WHERE h.clip_id = clip)
   AND NOT EXISTS(SELECT 1 FROM nas_cleanup_gss_source_generation_clips g WHERE g.clip_id = clip)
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
