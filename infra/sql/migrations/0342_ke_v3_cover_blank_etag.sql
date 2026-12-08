-- Allow blank ETag on legacy nas_cleanup_ke_survivors rows in ke_v3_cover_set
-- and ke_v3_cover_transfer_proof. The production survivor table was loaded with
-- etag = '' on 13,363 of 13,424 keys; exact size_bytes, unique output lineage,
-- inactive-source checks, and stitched receipt checks (when present) remain
-- unchanged. Non-empty ETags must still match exactly.
SET LOCAL lock_timeout = '5s';

CREATE OR REPLACE FUNCTION ke_v3_cover_set(k text, n bigint, e text) RETURNS TABLE (ok boolean, sha text) LANGUAGE sql STABLE AS $$
 WITH o AS MATERIALIZED (SELECT o.id, o.source_clip_ids FROM recording_collation_outputs o WHERE o.object_key = $1),
 s AS MATERIALIZED (SELECT s.* FROM nas_cleanup_ke_survivors s WHERE s.object_key = $1),
 r AS MATERIALIZED (SELECT x.* FROM nas_cleanup_ke_receipts x WHERE x.object_key = $1 AND ke_v3_stitched(x))
 SELECT EXISTS(SELECT 1 FROM s) AND (SELECT count(*) = 1 FROM o)
   AND NOT EXISTS(SELECT 1 FROM s WHERE NOT (s.size_bytes = $2 AND (s.etag = '' OR s.etag = $3)
    AND EXISTS(SELECT 1 FROM o WHERE o.id = s.output_id AND s.clip_id = ANY(o.source_clip_ids)) AND NOT ke_v3_clip_source_active(s.clip_id)))
   AND NOT EXISTS(SELECT 1 FROM r WHERE NOT coalesce(r.verdict = 'present' AND r.head_status = 200 AND r.head_size = r.expected_size
    AND r.expected_size = $2 AND lower(btrim(r.head_etag, '"')) = r.expected_etag AND r.expected_etag = $3
    AND EXISTS(SELECT 1 FROM o WHERE o.id = r.output_id AND r.clip_id = ANY(o.source_clip_ids))
    AND ke_v3_receipt_drained(r) AND NOT ke_v3_clip_source_active(r.clip_id), false)),
  ke_v3_class_sha(jsonb_build_array('ke_cover_transfer', $1,
   coalesce((SELECT jsonb_agg(jsonb_build_array(s.load_id, s.output_id, s.clip_id) ORDER BY s.load_id, s.output_id, s.clip_id) FROM s), '[]'::jsonb),
   coalesce((SELECT jsonb_agg(r.id ORDER BY r.id) FROM r), '[]'::jsonb)))
$$;

CREATE OR REPLACE FUNCTION ke_v3_cover_transfer_proof() RETURNS trigger LANGUAGE plpgsql AS $$
DECLARE ok boolean;
BEGIN
 SELECT t.xmin = c.xmin AND t.xmin = x.xmin AND t.cmin = c.cmin AND t.cmin = x.cmin
   AND coalesce((SELECT s.object_key = c.object_key AND s.size_bytes = c.size_bytes AND (s.etag = '' OR s.etag = c.etag) FROM nas_cleanup_ke_survivors s
     WHERE (s.load_id, s.output_id, s.clip_id) = (t.survivor_load_id, t.survivor_output_id, t.survivor_clip_id)),
    (SELECT r.object_key = c.object_key AND ke_v3_stitched(r) FROM nas_cleanup_ke_receipts r WHERE r.id = t.receipt_id), false)
   AND (SELECT v.ok FROM ke_v3_cover_set(c.object_key, c.size_bytes, c.etag) v)
   AND NOT EXISTS(SELECT 1 FROM nas_cleanup_ke_survivors s WHERE s.object_key = c.object_key AND NOT EXISTS(
    SELECT 1 FROM ke_v3_cover_transfers u WHERE u.custody_id = c.id AND u.xmin = t.xmin AND u.cmin = t.cmin
     AND (u.survivor_load_id, u.survivor_output_id, u.survivor_clip_id) = (s.load_id, s.output_id, s.clip_id)))
   AND NOT EXISTS(SELECT 1 FROM nas_cleanup_ke_receipts r WHERE r.object_key = c.object_key AND ke_v3_stitched(r) AND NOT EXISTS(
    SELECT 1 FROM ke_v3_cover_transfers u WHERE u.custody_id = c.id AND u.xmin = t.xmin AND u.cmin = t.cmin AND u.receipt_id = r.id))
   AND EXISTS(SELECT 1 FROM ke_v3_waivers w WHERE w.custody_id = c.id AND w.class::text = 'ke_cover_transfer'
    AND w.xmin = t.xmin AND w.cmin = t.cmin)
  INTO ok
  FROM ke_v3_cover_transfers t JOIN ke_v3_custody c ON c.id = t.custody_id JOIN ke_v3_receipts x ON x.id = c.receipt_id
  WHERE t.id = NEW.id;
 IF ok IS NOT TRUE THEN
  RAISE EXCEPTION 'KE V3 cover transfer % is not the exact same-statement transfer of every cover of its sealed custody', NEW.id;
 END IF;
 RETURN NULL;
END $$;
