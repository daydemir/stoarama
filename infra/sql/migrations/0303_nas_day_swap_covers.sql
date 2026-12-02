-- Keep-20 raw->stitched swap coverage (0302 admits the swap-day release).
-- Owner (Deniz, Dec 1): keep-20 on the NAS should be STITCHED, "we dont need
-- both". A raw clip of a keep-20 day leaves the NAS only when a stitched copy
-- of it verifiably stays there.
--
-- For each of the clips, the stitched outputs that verifiably hold it on the
-- NAS: collated outputs whose source_clip_ids name it (0201's GIN index),
-- present on connection 13 at their exact path and size - a joined ACK, or a
-- verified delivery receipt (0297) - never reserved or issued by per-file
-- cleanup, named by no live or started collated day unit, and under no hold:
-- the collated delivery holds and the incident roster, as collated day units
-- read them. Each candidate output is checked once for the whole clip set. The
-- day lane's server, preparer and runner all read coverage here.
CREATE FUNCTION nas_cleanup_day_swap_covers(clips bigint[])
RETURNS TABLE(clip_id bigint, output_id bigint, relative_path text, size_bytes bigint) LANGUAGE sql STABLE AS $$
 WITH o AS MATERIALIZED (SELECT o.id,o.nas_relative_path,o.size_bytes,o.sha256,o.source_clip_ids
  FROM recording_collation_outputs o WHERE o.source_clip_ids && clips AND o.nas_relative_path<>'' AND o.size_bytes>0),
 v AS MATERIALIZED (SELECT o.* FROM o
  WHERE (EXISTS(SELECT 1 FROM recording_collation_output_acks a WHERE a.output_id=o.id AND a.connection_id=13
    AND a.nas_relative_path=o.nas_relative_path AND a.size_bytes=o.size_bytes)
   OR EXISTS(SELECT 1 FROM nas_r2_copy_items q WHERE q.connection_id=13 AND q.item->>'relative_path'='joined/'||o.nas_relative_path
    AND q.kind='collated' AND q.source_id=o.id AND q.state='verified'
    AND q.delivery_receipt->>'relative_path'='joined/'||o.nas_relative_path
    AND (q.delivery_receipt->>'size_bytes')::bigint=o.size_bytes))
  AND NOT nas_cleanup_file_reserved('collated',o.id)
  AND NOT EXISTS(SELECT 1 FROM nas_cleanup_day_units u CROSS JOIN LATERAL jsonb_array_elements(u.names) n
   WHERE u.relative_dir='joined/'||regexp_replace(o.nas_relative_path,'/[^/]*$','')
    AND n->>'name'=regexp_replace(o.nas_relative_path,'^.*/','') AND (u.attempt>0 OR u.state IN ('pending','permitted')))
  AND NOT delivery_nas_held('collated',o.id,'joined/'||o.nas_relative_path,lower(o.sha256),o.size_bytes)
  AND NOT EXISTS(SELECT 1 FROM nas_cleanup_incident_files f WHERE f.kind='collated' AND f.source_id=o.id)
  AND NOT EXISTS(SELECT 1 FROM nas_cleanup_incident_sources s WHERE s.clip_id=ANY(o.source_clip_ids)))
 SELECT c.id clip_id,v.id output_id,'joined/'||v.nas_relative_path relative_path,v.size_bytes
 FROM v CROSS JOIN LATERAL unnest(v.source_clip_ids) s(id) JOIN unnest(clips) c(id) ON c.id=s.id
$$;
