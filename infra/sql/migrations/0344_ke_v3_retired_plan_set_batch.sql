-- Migration 0344: Batch ke_v3_retired_plan_set per distinct plan_id across a chunk.
--
-- ke_v3_class_candidates and ke_v3_live_waivers previously called scalar
-- ke_v3_retired_plan_set(k) per (key, reason) row. When a chunk of keys shares
-- a large retired plan (thousands of nas_cleanup_items rows), Postgres rescanned
-- that plan's items hundreds of times per chunk and hit statement_timeout.
--
-- ke_v3_retired_plan_sets(ks text[]) computes the exact same (ok, sha) as
-- ke_v3_retired_plan_set(k) for every distinct key in ks, while judging each
-- referenced plan_id once per batch.

CREATE OR REPLACE FUNCTION ke_v3_retired_plan_sets(ks text[])
 RETURNS TABLE(k text, ok boolean, sha text)
 LANGUAGE sql
 STABLE
AS $function$
 WITH u AS MATERIALIZED (SELECT DISTINCT x AS k FROM unnest($1) x WHERE x IS NOT NULL),
 clips AS MATERIALIZED (
  SELECT c.object_key AS k, c.id FROM recording_clips c
   WHERE c.bucket = 'stoarama' AND c.object_key = ANY($1)
  UNION
  SELECT o.object_key AS k, unnest(o.source_clip_ids) AS id FROM recording_collation_outputs o
   WHERE o.object_key = ANY($1)),
 kp AS MATERIALIZED (
  SELECT u.k, p.id AS plan_id FROM u
   JOIN nas_cleanup_plans p ON nas_cleanup_manifest_object_keys(p.manifest) && ARRAY[u.k]
  UNION
  SELECT i.item ->> 'object_key' AS k, i.plan_id FROM nas_cleanup_items i
   WHERE i.item ->> 'object_key' = ANY($1)
  UNION
  SELECT clips.k, h.plan_id FROM clips
   JOIN nas_cleanup_source_holds h ON h.clip_id = clips.id),
 pids AS MATERIALIZED (SELECT DISTINCT plan_id FROM kp),
 pjudged AS MATERIALIZED (
  SELECT p.id, p.mode,
   coalesce((SELECT jsonb_agg(jsonb_build_array(i.ordinal, i.state, i.attempt, i.delete_ever_issued) ORDER BY i.ordinal)
    FROM nas_cleanup_items i WHERE i.plan_id = p.id), '[]'::jsonb) AS items,
   p.mode = 'retired'
    AND (SELECT count(*) = jsonb_array_length(p.manifest) AND coalesce(max(i.ordinal), 0) = count(*)
     FROM nas_cleanup_items i WHERE i.plan_id = p.id)
    AND NOT EXISTS(SELECT 1 FROM nas_cleanup_items i WHERE i.plan_id = p.id
     AND (NOT nas_cleanup_item_resolved(i, p) OR i.delete_ever_issued
      OR i.state IN ('delete_issued', 'unverified', 'media_deleted_sidecar_failed'))) AS ok
  FROM nas_cleanup_plans p WHERE p.id IN (SELECT plan_id FROM pids))
 SELECT u.k,
  count(pj.id) > 0 AND coalesce(bool_and(pj.ok), false) AS ok,
  ke_v3_class_sha(jsonb_build_array('retired_plan_ref', u.k,
   coalesce(jsonb_agg(jsonb_build_array(pj.id, pj.mode, pj.items) ORDER BY pj.id) FILTER (WHERE pj.id IS NOT NULL), '[]'::jsonb))) AS sha
 FROM u
 LEFT JOIN kp ON kp.k = u.k
 LEFT JOIN pjudged pj ON pj.id = kp.plan_id
 GROUP BY u.k
$function$;

CREATE OR REPLACE FUNCTION ke_v3_class_candidates(classes ke_v3_waiver_class[], keys text[], streams bigint[], firsts date[], lasts date[], sizes bigint[], etags text[], endpoint text)
 RETURNS TABLE(k text, class ke_v3_waiver_class, reason ke_v3_reason, source_id bigint, attempt integer, kind ke_v3_evidence_kind, evidence_sha256 text)
 LANGUAGE sql
 STABLE
AS $function$
 WITH m AS MATERIALIZED (SELECT u.*, ke_v3_predecessor(u.k, u.n, u.e, endpoint, u.s, u.f, u.l) p
   FROM unnest(keys, streams, firsts, lasts, sizes, etags) u(k, s, f, l, n, e)),
 cs AS MATERIALIZED (SELECT DISTINCT c::text c FROM unnest(classes) c),
 r AS MATERIALIZED (SELECT DISTINCT x.k, x.reason FROM ke_v3_reasons(keys, streams, firsts, lasts) x),
 g AS MATERIALIZED (SELECT ke_v3_frozen_pin() g),
 rp AS MATERIALIZED (SELECT * FROM ke_v3_retired_plan_sets(ARRAY(
   SELECT DISTINCT r.k FROM r
   WHERE r.reason::text IN ('plan_manifest', 'cleanup_item', 'clip_source_hold', 'output_source_hold')
    AND EXISTS(SELECT 1 FROM cs WHERE cs.c = 'retired_plan_ref'))))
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
 SELECT r.k, 'retired_plan_ref'::text::ke_v3_waiver_class, r.reason, 0, 0, 'retired_plan_set'::text::ke_v3_evidence_kind, rp.sha
  FROM r JOIN rp ON rp.k = r.k
  WHERE r.reason::text IN ('plan_manifest', 'cleanup_item', 'clip_source_hold', 'output_source_hold')
   AND rp.ok AND EXISTS(SELECT 1 FROM cs WHERE cs.c = 'retired_plan_ref')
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
$function$;

CREATE OR REPLACE FUNCTION ke_v3_live_waivers(keys text[])
 RETURNS TABLE(k text, class ke_v3_waiver_class, reason ke_v3_reason, source_id bigint)
 LANGUAGE sql
 STABLE
AS $function$
 WITH w AS MATERIALIZED (SELECT c.id custody, c.object_key k, c.stream_id s, c.first_day f, c.last_day l, c.size_bytes n, c.etag e,
   x.endpoint_sha256 ep, w.class, w.reason, w.source_id, w.kind, w.evidence_sha256
   FROM ke_v3_custody c JOIN ke_v3_receipts x ON x.id = c.receipt_id JOIN ke_v3_waivers w ON w.custody_id = c.id
   WHERE c.object_key = ANY($1)), -- $1: ke_v3_receipts has a keys column
 ks AS MATERIALIZED (SELECT DISTINCT custody, k, s, f, l, n, e, ep FROM w),
 t AS MATERIALIZED (SELECT ks.k, t.predecessor_id p FROM ks JOIN ke_v3_survivor_transfers t ON t.custody_id = ks.custody
   WHERE t.predecessor_id = ke_v3_predecessor(ks.k, ks.n, ks.e, ks.ep, ks.s, ks.f, ks.l)),
 nt AS MATERIALIZED (SELECT * FROM ke_v3_nas_terminal_evidence(ARRAY(SELECT k FROM ks WHERE EXISTS(SELECT 1 FROM w
   WHERE w.k = ks.k AND w.class::text = 'nas_terminal') ORDER BY k),
   ARRAY(SELECT s FROM ks WHERE EXISTS(SELECT 1 FROM w WHERE w.k = ks.k AND w.class::text = 'nas_terminal') ORDER BY k),
   ARRAY(SELECT f FROM ks WHERE EXISTS(SELECT 1 FROM w WHERE w.k = ks.k AND w.class::text = 'nas_terminal') ORDER BY k),
   ARRAY(SELECT l FROM ks WHERE EXISTS(SELECT 1 FROM w WHERE w.k = ks.k AND w.class::text = 'nas_terminal') ORDER BY k),
   ARRAY(SELECT n FROM ks WHERE EXISTS(SELECT 1 FROM w WHERE w.k = ks.k AND w.class::text = 'nas_terminal') ORDER BY k))),
 rp AS MATERIALIZED (SELECT * FROM ke_v3_retired_plan_sets(ARRAY(
   SELECT DISTINCT w.k FROM w WHERE w.class::text = 'retired_plan_ref'))),
 g AS MATERIALIZED (SELECT ke_v3_frozen_pin() g)
 SELECT w.k, w.class, w.reason, w.source_id FROM w, g WHERE CASE w.class::text
  WHEN 'nas_terminal' THEN EXISTS(SELECT 1 FROM nt WHERE nt.k = w.k AND nt.unit_id = w.source_id AND nt.cause IS NULL
   AND nt.kind = w.kind AND nt.evidence_sha256 = w.evidence_sha256)
  WHEN 'not_live_served' THEN g.g IS NOT NULL AND w.evidence_sha256 = ke_v3_class_sha(jsonb_build_array('not_live_served', g.g))
  WHEN 'owner_keep_prefix' THEN ke_v3_owner_keep_prefix_ok(w.k)
   AND w.evidence_sha256 = ke_v3_class_sha(jsonb_build_array('owner_keep_prefix', ke_v3_no_clock_prefix()))
  WHEN 'v3_transfer' THEN EXISTS(SELECT 1 FROM t WHERE t.k = w.k
   AND w.evidence_sha256 = ke_v3_class_sha(jsonb_build_array('v3_transfer', t.p, w.k, w.n, w.e, w.ep)))
  WHEN 'twin_ke_receipt' THEN EXISTS(SELECT 1 FROM t JOIN nas_cleanup_ke_receipts x ON x.id = w.source_id AND x.object_key = w.k
   AND x.raw_reservation_id = t.p AND x.evidence_kind IN ('raw', 'raw_name_size') AND x.expected_size = w.n AND x.expected_etag = w.e
   WHERE t.k = w.k AND w.evidence_sha256 = ke_v3_class_sha(jsonb_build_array('twin_ke_receipt', x.id, t.p, w.k, w.n, w.e)))
  WHEN 'retired_plan_ref' THEN EXISTS(SELECT 1 FROM rp WHERE rp.k = w.k AND rp.ok AND rp.sha = w.evidence_sha256)
  WHEN 'ke_cover_transfer' THEN EXISTS(SELECT 1 FROM ke_v3_cover_set(w.k, w.n, w.e) v WHERE v.ok AND v.sha = w.evidence_sha256)
   AND NOT EXISTS(SELECT 1 FROM nas_cleanup_ke_survivors s WHERE s.object_key = w.k AND NOT EXISTS(SELECT 1 FROM ke_v3_cover_transfers t
    WHERE t.custody_id = w.custody AND (t.survivor_load_id, t.survivor_output_id, t.survivor_clip_id) = (s.load_id, s.output_id, s.clip_id)))
   AND NOT EXISTS(SELECT 1 FROM nas_cleanup_ke_receipts x WHERE x.object_key = w.k AND ke_v3_stitched(x)
    AND NOT EXISTS(SELECT 1 FROM ke_v3_cover_transfers t WHERE t.custody_id = w.custody AND t.receipt_id = x.id))
  WHEN 'no_catalog_identity' THEN w.s IS NULL AND ke_v3_catalog_counts(w.k) = ARRAY[0, 0, 0]::bigint[] AND NOT ke_v3_path_hold(w.k)
   AND w.evidence_sha256 = ke_v3_class_sha(jsonb_build_array('no_catalog_identity', w.k, ARRAY[0, 0, 0]::bigint[]))
  WHEN 'multi_stream_identity' THEN w.s IS NOT NULL AND ke_v3_tuples_ok(ke_v3_sealed_tuples(w.custody), w.n)
   AND w.evidence_sha256 = ke_v3_class_sha(jsonb_build_array('multi_stream_identity', w.k, ke_v3_sealed_tuples(w.custody)))
   AND w.evidence_sha256 = ke_v3_class_sha(jsonb_build_array('multi_stream_identity', w.k, ke_v3_catalog_tuples(w.k)))
  WHEN 'no_live_window' THEN w.evidence_sha256 = ke_v3_no_live_window(w.k, w.s)
  ELSE false END
$function$;
