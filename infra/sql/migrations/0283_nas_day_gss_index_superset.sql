-- Let a superset generations index prove the live and rollback generations
-- complete, so the day lane can release an older generation's sources again.
--
-- Production finding (Nov 29, after #698/0282): the 0280 loader refuses any
-- index that drops a generation an earlier completed load recorded ("generations
-- only grow"), and earlier loads already recorded
-- d01d97fc5077a4723f1a84c7f9396bca. A new GSS generation has just been published
-- (2c6c75d247adad19a6442241357c33de, parent 8b33b273798439d631db2d4072d471e2),
-- so every index from now on names at least three generations. 0282's release
-- required the load's index to be EXACTLY the live and rollback generations
-- (cardinality 2 and set equality), so no future index can ever satisfy it: no
-- 0261 hold it did not attribute is ever provably older, and the NAS day lane
-- stays at 0 units forever.
--
-- What changes, and nothing else: the index must INCLUDE the live and the
-- rollback generation rather than equal them. A superset is fine, because the
-- load's own index and the load's distinct counts still prove the roster
-- complete over exactly those two generations - the extra generations do not
-- weaken that proof, and the loader still refuses an index that drops one.
--
-- The release still applies only when ALL hold: a completed load exists; its
-- index names both the live and the rollback generation; for each of those two,
-- nas_cleanup_gss_source_generation_clips holds at least the load's index/counts
-- entry (the regex CASE guard is unchanged, so a non-numeric count fails
-- closed); and gss_public_generation_pin still equals the load's live
-- generation. A 0261 hold with no generation row, and a clip whose recorded
-- generation rows are only other, older indexed generations, then sources
-- neither generation the owner keeps and is released by the GSS rule.
--
-- The rollback is the load's recorded rollback; failing that, the most recent
-- distinct previous live generation; only when neither exists does every
-- non-live generation of the load's own index count as rollback, exactly as
-- 0282 does (and then each of them must be proved, which a wider index makes
-- stricter, never looser).
--
-- Every refusal is unchanged: the live and rollback attribution and the R2 HEAD
-- proof, a pin that moved (every hold and every generation source answers one
-- unattributed row), no completed load at all, and a short live or rollback
-- attribution or count. Incident, delivery source, delivery path, Keep
-- Everything, keep 20 and Best-14 all still decide on their own, and the server
-- still HEADs every attributed output at admission, at enable and again just
-- before each permit. This only replaces the function; 0281 and 0282 are
-- history.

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
  -- The recorded attribution must exist, too: each protected generation needs at
  -- least the number of generation_clips rows the load counted. A roster whose
  -- latest load predates 0281 has recorded counts but no per-generation rows, so
  -- its 0261 holds are not proven older and it never covers anything. A
  -- non-numeric count fails closed through the CASE, never a cast.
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
