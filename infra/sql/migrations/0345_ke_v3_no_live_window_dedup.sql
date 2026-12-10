-- Migration 0345: Deduplicate ke_v3_no_live_window(k, s) per distinct (k, s) in
-- ke_v3_class_candidates and ke_v3_live_waivers.
--
-- A single key waived by no_live_window typically has 4 reasons in ke_v3_waivers
-- (no_window_row, day_unit, etc.), causing ke_v3_live_waivers to invoke
-- ke_v3_no_live_window(w.k, w.s) 4x per key (~8.5s per 100-key chunk -> ~2.0s).
-- Pure performance optimization; semantics and evidence_sha256 are unchanged.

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
    AND EXISTS(SELECT 1 FROM cs WHERE cs.c = 'retired_plan_ref')))),
 nlw AS MATERIALIZED (SELECT u.k, u.s, ke_v3_no_live_window(u.k, u.s) AS sha
   FROM (SELECT DISTINCT m.k, m.s FROM r JOIN m ON m.k = r.k
    WHERE ke_v3_class_waives('no_live_window'::text::ke_v3_waiver_class, r.reason)
     AND EXISTS(SELECT 1 FROM cs WHERE cs.c = 'no_live_window')) u)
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
 SELECT r.k, 'no_live_window'::text::ke_v3_waiver_class, r.reason, 0, 0, 'no_live_window_streams'::text::ke_v3_evidence_kind, nlw.sha
  FROM r JOIN m ON m.k = r.k JOIN nlw ON nlw.k = m.k AND nlw.s IS NOT DISTINCT FROM m.s
  WHERE ke_v3_class_waives('no_live_window'::text::ke_v3_waiver_class, r.reason) AND nlw.sha IS NOT NULL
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
 nlw AS MATERIALIZED (SELECT u.k, u.s, ke_v3_no_live_window(u.k, u.s) AS sha
   FROM (SELECT DISTINCT w.k, w.s FROM w WHERE w.class::text = 'no_live_window') u),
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
  WHEN 'no_live_window' THEN EXISTS(SELECT 1 FROM nlw WHERE nlw.k = w.k AND nlw.s IS NOT DISTINCT FROM w.s AND nlw.sha = w.evidence_sha256)
  ELSE false END
$function$;
