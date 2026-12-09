-- Extend retired_plan_ref to also waive clip_source_hold and output_source_hold
-- when ke_v3_retired_plan_set(k) passes. ke_v3_retired_plan_set already includes
-- every plan referencing the key's clip(s) via nas_cleanup_source_holds and requires
-- all such plans to be retired, complete, and resolved with no issued deletes.
SET LOCAL lock_timeout = '5s';

CREATE OR REPLACE FUNCTION ke_v3_retired_plan_set(k text) RETURNS TABLE (ok boolean, sha text) LANGUAGE sql STABLE AS $$
 WITH clips AS MATERIALIZED (SELECT c.id FROM recording_clips c WHERE c.bucket = 'stoarama' AND c.object_key = $1
   UNION SELECT unnest(o.source_clip_ids) FROM recording_collation_outputs o WHERE o.object_key = $1),
 ps AS MATERIALIZED (SELECT p.* FROM nas_cleanup_plans p WHERE nas_cleanup_manifest_object_keys(p.manifest) && ARRAY[$1]
   UNION SELECT p.* FROM nas_cleanup_plans p JOIN nas_cleanup_items i ON i.plan_id = p.id WHERE i.item ->> 'object_key' = $1
   UNION SELECT p.* FROM nas_cleanup_plans p JOIN nas_cleanup_source_holds h ON h.plan_id = p.id WHERE h.clip_id IN (SELECT id FROM clips)),
 judged AS (SELECT p.id, p.mode,
   coalesce((SELECT jsonb_agg(jsonb_build_array(i.ordinal, i.state, i.attempt, i.delete_ever_issued) ORDER BY i.ordinal)
    FROM nas_cleanup_items i WHERE i.plan_id = p.id), '[]'::jsonb) items,
   p.mode = 'retired'
    AND (SELECT count(*) = jsonb_array_length(p.manifest) AND coalesce(max(i.ordinal), 0) = count(*) FROM nas_cleanup_items i WHERE i.plan_id = p.id)
    AND NOT EXISTS(SELECT 1 FROM nas_cleanup_items i WHERE i.plan_id = p.id
     AND (NOT nas_cleanup_item_resolved(i, p) OR i.delete_ever_issued OR i.state IN ('delete_issued', 'unverified', 'media_deleted_sidecar_failed'))) ok
  FROM ps p)
 SELECT count(*) > 0 AND coalesce(bool_and(ok), false),
  ke_v3_class_sha(jsonb_build_array('retired_plan_ref', $1, coalesce(jsonb_agg(jsonb_build_array(id, mode, items) ORDER BY id), '[]'::jsonb)))
 FROM judged
$$;

CREATE OR REPLACE FUNCTION ke_v3_class_waives(c ke_v3_waiver_class, r ke_v3_reason) RETURNS boolean LANGUAGE sql IMMUTABLE AS $$
 SELECT CASE c::text
  WHEN 'nas_terminal' THEN r::text = 'day_unit'
  WHEN 'not_live_served' THEN r::text IN ('clip_gss_source_hold', 'output_gss_source_hold', 'clip_delivery_hold',
   'output_delivery_hold', 'served_copy_source', 'gss_source_output', 'clip_gss_source_output', 'output_gss_source_output', 'page_link')
  WHEN 'owner_keep_prefix' THEN r::text = 'owner_keep_prefix'
  WHEN 'v3_transfer' THEN r::text = 'survivor_reservation'
  WHEN 'twin_ke_receipt' THEN r::text = 'ke_receipt'
  WHEN 'retired_plan_ref' THEN r::text IN ('plan_manifest', 'cleanup_item', 'clip_source_hold', 'output_source_hold')
  WHEN 'ke_cover_transfer' THEN r::text IN ('ke_survivor', 'ke_receipt')
  WHEN 'no_catalog_identity' THEN r::text IN ('no_identity', 'identity_changed')
  WHEN 'multi_stream_identity' THEN r::text = 'identity_changed'
  WHEN 'no_live_window' THEN r::text IN ('no_window_row', 'bad_interval', 'not_keep_everything', 'identity_changed')
  ELSE false END
$$;

CREATE OR REPLACE FUNCTION ke_v3_sets_aside(class ke_v3_waiver_class, wsource bigint, reason ke_v3_reason, rsource bigint) RETURNS boolean
LANGUAGE sql STABLE AS $$
 SELECT $2 = $4 OR $1::text = 'not_live_served'
  OR ($1::text = 'retired_plan_ref' AND $3::text IN ('clip_source_hold', 'output_source_hold'))
  OR ($1::text = 'ke_cover_transfer' AND $3::text = 'ke_receipt'
   AND EXISTS(SELECT 1 FROM nas_cleanup_ke_receipts x WHERE x.id = $4 AND ke_v3_stitched(x)))
$$;

CREATE OR REPLACE FUNCTION ke_v3_class_candidates(classes ke_v3_waiver_class[], keys text[], streams bigint[], firsts date[], lasts date[],
 sizes bigint[], etags text[], endpoint text)
 RETURNS TABLE (k text, class ke_v3_waiver_class, reason ke_v3_reason, source_id bigint, attempt integer, kind ke_v3_evidence_kind,
  evidence_sha256 text) LANGUAGE sql STABLE AS $$
 WITH m AS MATERIALIZED (SELECT u.*, ke_v3_predecessor(u.k, u.n, u.e, endpoint, u.s, u.f, u.l) p
   FROM unnest(keys, streams, firsts, lasts, sizes, etags) u(k, s, f, l, n, e)),
 cs AS MATERIALIZED (SELECT DISTINCT c::text c FROM unnest(classes) c),
 r AS MATERIALIZED (SELECT DISTINCT x.k, x.reason FROM ke_v3_reasons(keys, streams, firsts, lasts) x),
 g AS MATERIALIZED (SELECT ke_v3_frozen_pin() g)
 SELECT e.k, 'nas_terminal'::ke_v3_waiver_class, 'day_unit'::ke_v3_reason, e.unit_id, e.attempt, e.kind, e.evidence_sha256
  FROM ke_v3_nas_terminal_evidence(keys, streams, firsts, lasts, sizes) e
  WHERE e.cause IS NULL AND EXISTS(SELECT 1 FROM cs WHERE cs.c = 'nas_terminal')
 UNION ALL
 SELECT r.k, 'not_live_served'::text::ke_v3_waiver_class, r.reason, 0::bigint, NULL::integer, NULL::ke_v3_evidence_kind,
   ke_v3_class_sha(jsonb_build_array('not_live_served', g.g))
  FROM r, g WHERE g.g IS NOT NULL AND EXISTS(SELECT 1 FROM cs WHERE cs.c = 'not_live_served')
   AND ke_v3_class_waives('not_live_served'::text::ke_v3_waiver_class, r.reason)
 UNION ALL
 SELECT r.k, 'owner_keep_prefix'::text::ke_v3_waiver_class, r.reason, 0, NULL, NULL,
   ke_v3_class_sha(jsonb_build_array('owner_keep_prefix', ke_v3_no_clock_prefix()))
  FROM r WHERE r.reason::text = 'owner_keep_prefix' AND EXISTS(SELECT 1 FROM cs WHERE cs.c = 'owner_keep_prefix')
   AND ke_v3_owner_keep_prefix_ok(r.k)
 UNION ALL
 SELECT m.k, 'v3_transfer'::text::ke_v3_waiver_class, r.reason, 0, NULL, NULL,
   ke_v3_class_sha(jsonb_build_array('v3_transfer', m.p, m.k, m.n, m.e, endpoint))
  FROM m JOIN r ON r.k = m.k AND r.reason::text = 'survivor_reservation'
  WHERE m.p IS NOT NULL AND EXISTS(SELECT 1 FROM cs WHERE cs.c = 'v3_transfer')
 UNION ALL
 SELECT m.k, 'twin_ke_receipt'::text::ke_v3_waiver_class, 'ke_receipt'::ke_v3_reason, x.id, NULL, NULL,
   ke_v3_class_sha(jsonb_build_array('twin_ke_receipt', x.id, m.p, m.k, m.n, m.e))
  FROM m JOIN nas_cleanup_ke_receipts x ON x.object_key = m.k AND x.raw_reservation_id = m.p
   AND x.evidence_kind IN ('raw', 'raw_name_size') AND x.expected_size = m.n AND x.expected_etag = m.e
  WHERE m.p IS NOT NULL AND EXISTS(SELECT 1 FROM cs WHERE cs.c = 'twin_ke_receipt')
 UNION ALL
 SELECT r.k, 'retired_plan_ref'::text::ke_v3_waiver_class, r.reason, 0, 0, 'retired_plan_set'::text::ke_v3_evidence_kind, v.sha
  FROM r CROSS JOIN LATERAL ke_v3_retired_plan_set(r.k) v
  WHERE r.reason::text IN ('plan_manifest', 'cleanup_item', 'clip_source_hold', 'output_source_hold')
   AND v.ok AND EXISTS(SELECT 1 FROM cs WHERE cs.c = 'retired_plan_ref')
 UNION ALL
 SELECT r.k, 'ke_cover_transfer'::text::ke_v3_waiver_class, r.reason, 0, 0, 'cover_transfer'::text::ke_v3_evidence_kind, v.sha
  FROM r JOIN m ON m.k = r.k CROSS JOIN LATERAL ke_v3_cover_set(m.k, m.n, m.e) v
  WHERE (r.reason::text = 'ke_survivor' OR (r.reason::text = 'ke_receipt'
    AND EXISTS(SELECT 1 FROM nas_cleanup_ke_receipts x WHERE x.object_key = m.k AND ke_v3_stitched(x))))
   AND v.ok AND EXISTS(SELECT 1 FROM cs WHERE cs.c = 'ke_cover_transfer')
 UNION ALL
 SELECT r.k, 'no_catalog_identity'::text::ke_v3_waiver_class, r.reason, 0, 0, 'zero_catalog_rows'::text::ke_v3_evidence_kind,
   ke_v3_class_sha(jsonb_build_array('no_catalog_identity', m.k, ke_v3_catalog_counts(m.k)))
  FROM r JOIN m ON m.k = r.k
  WHERE r.reason::text IN ('no_identity', 'identity_changed') AND m.s IS NULL AND m.f IS NULL AND m.l IS NULL
   AND ke_v3_catalog_counts(m.k) = ARRAY[0, 0, 0]::bigint[] AND NOT ke_v3_path_hold(m.k)
   AND EXISTS(SELECT 1 FROM cs WHERE cs.c = 'no_catalog_identity')
 UNION ALL
 SELECT r.k, 'multi_stream_identity'::text::ke_v3_waiver_class, r.reason, 0, 0, 'sealed_identity_set'::text::ke_v3_evidence_kind,
   ke_v3_class_sha(jsonb_build_array('multi_stream_identity', m.k, t.t))
  FROM r JOIN m ON m.k = r.k CROSS JOIN LATERAL (SELECT ke_v3_catalog_tuples(m.k) t) t
  WHERE r.reason::text = 'identity_changed' AND m.s IS NOT NULL AND ke_v3_tuples_ok(t.t, m.n)
   AND EXISTS(SELECT 1 FROM cs WHERE cs.c = 'multi_stream_identity')
 UNION ALL
 SELECT r.k, 'no_live_window'::text::ke_v3_waiver_class, r.reason, 0, 0, 'no_live_window_streams'::text::ke_v3_evidence_kind, v.sha
  FROM r JOIN m ON m.k = r.k CROSS JOIN LATERAL (SELECT ke_v3_no_live_window(m.k, m.s) sha) v
  WHERE ke_v3_class_waives('no_live_window'::text::ke_v3_waiver_class, r.reason) AND v.sha IS NOT NULL
   AND EXISTS(SELECT 1 FROM cs WHERE cs.c = 'no_live_window')
$$;
