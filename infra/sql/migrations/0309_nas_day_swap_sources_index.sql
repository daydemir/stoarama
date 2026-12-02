-- Keep-20 swap: read a clip's stitched copies through the source index.
--
-- 0306's nas_cleanup_day_swap_sources_on_nas asked EXISTS(... source_clip_ids
-- @> ARRAY[clip]) and NOT EXISTS(... AND NOT on_nas). The planner runs both as
-- sequential scans of recording_collation_outputs (about 130 ms a clip), so a
-- day walk of one stream's ~18k clips near its keep window outran the
-- preparer's 300 s statement timeout (production, Dec 2 17:26Z, stream 158).
-- One aggregate over the same rows uses the r2_inverse_output_sources GIN
-- index (about 1 ms a clip). Same predicate: true only when at least one
-- collated output names the clip and every one that does is on the NAS
-- (bool_and of none is NULL, read as false).
CREATE OR REPLACE FUNCTION nas_cleanup_day_swap_sources_on_nas(clip bigint) RETURNS boolean LANGUAGE sql STABLE AS $$
 SELECT coalesce((SELECT bool_and(nas_cleanup_day_swap_output_on_nas(o.id)) FROM recording_collation_outputs o
  WHERE o.source_clip_ids @> ARRAY[clip]), false)
$$;
