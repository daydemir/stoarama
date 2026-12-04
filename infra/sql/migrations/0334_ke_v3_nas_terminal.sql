-- KE V3 custody, phase 2a: the nas_terminal class (design: records/finish-plan-20261117/ke-v3-copy-20261204/
-- phase2a-design-v6.md, approved for build by the NAS owner, the fence owner and the lead; no live apply without a
-- fresh lead/fence GO at an explicit NAS boundary).
--
-- Deniz, verbatim: "offload it from r2 asap"; "durham … == KE and K20 all streams (via r2) / nas == k20 all streams";
-- "file name plus size exact same is fine enough for dupe check".
SET LOCAL lock_timeout = '5s';

-- NAS day units take the day lane too (Opus R5; NAS owner approval, build only). Every supported unit writer already
-- takes it first in its own transaction, so this re-takes it at once; a writer that skipped it fails at once while
-- anyone else holds the lane, and never waits. A unit whose plan is missing or not connection 13 (the sole live
-- nas_pull contract) has no lane and is refused.
CREATE FUNCTION ke_v3_day_unit_lane() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
 IF (SELECT connection_id FROM nas_cleanup_day_plans WHERE id = NEW.plan_id) IS DISTINCT FROM 13 THEN
  RAISE EXCEPTION 'NAS day unit names plan %, which is not a connection 13 day plan', NEW.plan_id;
 END IF;
 IF NOT pg_try_advisory_xact_lock(hashtext('nas_cleanup_day_lane'), 13) THEN
  RAISE EXCEPTION 'NAS day unit writes take the day lane first' USING ERRCODE = '55P03';
 END IF;
 RETURN NEW;
END $$;
CREATE TRIGGER ke_v3_day_unit_lane BEFORE INSERT OR UPDATE ON nas_cleanup_day_units
 FOR EACH ROW EXECUTE FUNCTION ke_v3_day_unit_lane();
ALTER TABLE nas_cleanup_day_units ENABLE ALWAYS TRIGGER ke_v3_day_unit_lane;

-- Every reason a key may not leave R2, one value per 0333 branch (Opus R6), declared in 0333's first-match order:
-- owner keep, then the NAS branches, then the identity checks. min(reason) over a key's reasons is therefore exactly
-- the label 0333's CASE returned first. clip_* are a key's own held clip; output_* are the held clips a collated
-- output is made from; day_unit is the only reason any class may waive.
CREATE TYPE ke_v3_reason AS ENUM (
 'owner_keep',
 'survivor_reservation', 'ke_survivor', 'ke_receipt', 'day_gss_receipt', 'served_copy_source', 'gss_source_output',
 'incident_roster', 'stitch_input', 'held_output_incident', 'held_output_reserved', 'cleanup_item', 'plan_manifest',
 'copy_item', 'restore_request', 'restore_source', 'day_unit',
 'clip_ke_source_scope', 'clip_gss_source_hold', 'clip_source_hold', 'clip_delivery_hold', 'clip_restore_active',
 'clip_incident_source', 'clip_stitch_input', 'clip_gss_source_output', 'clip_incident_file', 'clip_reserved_file',
 'output_ke_source_scope', 'output_gss_source_hold', 'output_source_hold', 'output_delivery_hold', 'output_restore_active',
 'output_incident_source', 'output_stitch_input', 'output_gss_source_output', 'output_incident_file', 'output_reserved_file',
 'no_identity', 'no_window_row', 'bad_interval', 'not_keep_everything', 'identity_changed', 'live_keep20_window');

-- ke_v3_nas_dependent, labelled: the same branches, one row per (key, reason, source). source_id is the day unit for
-- day_unit, the held clip for clip_*/output_*, and 0 otherwise. Its key set equals ke_v3_nas_dependent's (tested).
CREATE FUNCTION ke_v3_nas_reasons(keys text[]) RETURNS TABLE (k text, reason ke_v3_reason, source_id bigint)
LANGUAGE sql STABLE AS $$
 WITH held(clip_id, why) AS MATERIALIZED (
  SELECT clip_id, 'clip_ke_source_scope' FROM nas_cleanup_ke_source_scope
  UNION SELECT clip_id, 'clip_gss_source_hold' FROM nas_cleanup_gss_source_holds
  UNION SELECT clip_id, 'clip_source_hold' FROM nas_cleanup_source_holds
  UNION SELECT clip_id, 'clip_delivery_hold' FROM delivery_nas_source_holds
  UNION SELECT clip_id, 'clip_restore_active' FROM nas_restore_requests WHERE state IN ('pending', 'leased')
  UNION SELECT clip_id, 'clip_incident_source' FROM nas_cleanup_incident_sources
  UNION SELECT catalog_clip_id, 'clip_stitch_input' FROM nas_stitch_r2_input_holds
  UNION SELECT clip_id, 'clip_gss_source_output' FROM nas_cleanup_gss_source_outputs
  UNION SELECT source_id, 'clip_incident_file' FROM nas_cleanup_incident_files WHERE kind = 'raw'
  UNION SELECT source_id, 'clip_reserved_file' FROM nas_cleanup_reserved_files WHERE kind = 'raw'),
 held_outputs(source_id, why) AS MATERIALIZED (
  SELECT source_id, 'held_output_incident' FROM nas_cleanup_incident_files WHERE kind = 'collated'
  UNION SELECT source_id, 'held_output_reserved' FROM nas_cleanup_reserved_files WHERE kind = 'collated')
 SELECT x.k, x.why::ke_v3_reason, x.src FROM (
  SELECT s.location, 'survivor_reservation', 0::bigint FROM storage_survivor_reservations s WHERE s.store = 'r2' AND s.bucket = 'stoarama' AND s.location = ANY(keys)
  UNION SELECT x.object_key, 'ke_survivor', 0 FROM nas_cleanup_ke_survivors x WHERE x.object_key = ANY(keys)
  UNION SELECT x.object_key, 'ke_receipt', 0 FROM nas_cleanup_ke_receipts x WHERE x.object_key = ANY(keys)
  UNION SELECT x.object_key, 'day_gss_receipt', 0 FROM nas_cleanup_day_gss_receipts x WHERE x.object_key = ANY(keys)
  UNION SELECT x.object_key, 'served_copy_source', 0 FROM nas_r2_served_copy_sources x WHERE x.bucket = 'stoarama' AND x.object_key = ANY(keys)
  UNION SELECT x.object_key, 'gss_source_output', 0 FROM nas_cleanup_gss_source_outputs x WHERE x.object_key = ANY(keys)
  UNION SELECT x.object_key, 'incident_roster', 0 FROM nas_cleanup_incident_roster x WHERE x.bucket = 'stoarama' AND x.object_key = ANY(keys)
  UNION SELECT x.object_key, 'stitch_input', 0 FROM nas_stitch_r2_input_holds x WHERE x.bucket = 'stoarama' AND x.object_key = ANY(keys)
  UNION SELECT o.object_key, h.why, 0 FROM recording_collation_outputs o JOIN held_outputs h ON h.source_id = o.id WHERE o.object_key = ANY(keys)
  UNION SELECT i.item ->> 'object_key', 'cleanup_item', 0 FROM nas_cleanup_items i WHERE i.item ->> 'object_key' = ANY(keys)
  UNION SELECT e ->> 'object_key', 'plan_manifest', 0 FROM nas_cleanup_plans p CROSS JOIN LATERAL jsonb_array_elements(p.manifest) e
    WHERE e ->> 'object_key' = ANY(keys)
  UNION SELECT i.item ->> 'object_key', 'copy_item', 0 FROM nas_r2_copy_items i WHERE (i.state <> 'verified' OR i.blocked_reason <> '')
    AND i.item ->> 'bucket' = 'stoarama' AND i.item ->> 'object_key' = ANY(keys)
  UNION SELECT x.object_key, 'restore_request', 0 FROM nas_restore_requests x WHERE x.state IN ('pending', 'leased') AND x.object_key = ANY(keys)
  UNION SELECT x.source_object_key, 'restore_source', 0 FROM nas_restore_requests x WHERE x.state IN ('pending', 'leased') AND x.source_object_key = ANY(keys)
  UNION SELECT o.object_key, 'day_unit', u.id FROM recording_collation_outputs o JOIN nas_cleanup_day_units u
    ON u.relative_dir = 'joined/' || regexp_replace(o.nas_relative_path, '/[^/]*$', '') WHERE o.object_key = ANY(keys)
  UNION SELECT c.object_key, 'day_unit', u.id FROM recording_clips c JOIN recordings r ON r.id = c.recording_id JOIN nas_cleanup_day_units u
    ON u.stream_id = r.stream_id AND u.relative_dir = regexp_replace(c.display_path, '/[^/]*$', '')
    WHERE c.bucket = 'stoarama' AND c.object_key = ANY(keys)
  UNION SELECT c.object_key, h.why, c.id FROM recording_clips c JOIN held h ON h.clip_id = c.id WHERE c.bucket = 'stoarama' AND c.object_key = ANY(keys)
  UNION SELECT o.object_key, replace(h.why, 'clip_', 'output_'), h.clip_id FROM recording_collation_outputs o
    JOIN held h ON h.clip_id = ANY(o.source_clip_ids) WHERE o.object_key = ANY(keys)
 ) x(k, why, src)
$$;

-- Every reason, not the first: owner keep, every NAS branch, every identity check (0333's CASE conditions, each
-- evaluated on its own). Non-NAS reasons are never waived by any class.
CREATE FUNCTION ke_v3_reasons(keys text[], streams bigint[], firsts date[], lasts date[])
 RETURNS TABLE (k text, reason ke_v3_reason, source_id bigint) LANGUAGE sql STABLE AS $$
 WITH m AS MATERIALIZED (SELECT * FROM unnest(keys, streams, firsts, lasts) u(k, s, f, l)),
 d AS MATERIALIZED (SELECT * FROM ke_v3_key_days(keys))
 SELECT * FROM ke_v3_nas_reasons(keys)
 UNION ALL
 SELECT m.k, w.reason, 0::bigint FROM m CROSS JOIN LATERAL (VALUES
  ('owner_keep'::ke_v3_reason, r2_owner_keep_held('stoarama', m.k)),
  ('no_identity', NOT EXISTS(SELECT 1 FROM d WHERE d.k = m.k)),
  ('no_window_row', EXISTS(SELECT 1 FROM d WHERE d.k = m.k AND (d.stream_id IS NULL OR d.keep_everything IS NULL))),
  ('bad_interval', EXISTS(SELECT 1 FROM d WHERE d.k = m.k AND (d.first_day IS NULL OR d.last_day IS NULL))),
  ('not_keep_everything', EXISTS(SELECT 1 FROM d WHERE d.k = m.k AND d.keep_everything IS NOT TRUE)),
  ('identity_changed', m.s IS NULL OR m.f IS NULL OR m.l IS NULL OR EXISTS(SELECT 1 FROM d WHERE d.k = m.k AND d.stream_id <> m.s)
   OR (SELECT min(d.first_day) FROM d WHERE d.k = m.k) <> m.f OR (SELECT max(d.last_day) FROM d WHERE d.k = m.k) <> m.l),
  ('live_keep20_window', EXISTS(SELECT 1 FROM nas_media_keep20_effective_windows w
   WHERE w.stream_id = m.s AND m.f <= w.last_keep_day AND m.l >= w.first_keep_day))) w(reason, applies)
 WHERE w.applies
$$;

-- Why each key may not leave R2 now: its first reason in 0333's order (NULL: it may leave). Same signature, callers
-- and labels as 0333, except that a NAS refusal now names its branch instead of 'nas_dependent'.
CREATE OR REPLACE FUNCTION ke_v3_refusals(keys text[], streams bigint[], firsts date[], lasts date[]) RETURNS TABLE (k text, why text)
LANGUAGE sql STABLE AS $$
 WITH r AS MATERIALIZED (SELECT * FROM ke_v3_reasons(keys, streams, firsts, lasts))
 SELECT m.k, (SELECT min(r.reason)::text FROM r WHERE r.k = m.k) FROM unnest(keys) m(k)
$$;

-- The nas_terminal evidence for every (key, day unit) pair 0333's unnarrowed dir joins find (NAS owner B1, fence
-- owner F1): one row per pair, with the first cause it cannot be waived (NULL: it can) and, when it can, the
-- evidence kind (exact_partition first, the NAS owner's first choice). Both kinds need a deleted, attempt-1,
-- single-receipt unit of a retired plan with a valid token and no outstanding permit, on the key's exact stream and
-- catalog days, and an unambiguous catalog identity whose size is the custody size; then
--  * exact_partition: the receipt is exact (0314) and has exactly one non-sidecar removed entry with the key's
--    basename and size;
--  * legacy_names_terminal: reconciled authority only, never physical absence: a valid survivor receipt with no
--    refusal and nothing remaining, media totals equal to the admitted totals, no dropped names, and a names list
--    of exactly files entries summing to bytes, unique by name, with exactly one entry of the key's basename and size.
-- evidence_sha256 binds every input of the unit (0241 lets a deleted unit's names, entries, token, dropped names and
-- expiry change) and the key's identity, so a sealed waiver is valid only while nothing it relied on has moved.
CREATE TYPE ke_v3_evidence_kind AS ENUM ('exact_partition', 'legacy_names_terminal');
CREATE TYPE ke_v3_unit_cause AS ENUM ('ambiguous_identity', 'size_mismatch', 'wrong_stream', 'off_date',
 'plan_not_retired', 'permit_outstanding', 'not_deleted', 'not_attempt_one', 'not_one_receipt', 'bad_token',
 'receipt_not_deleted', 'no_terminal_proof');
CREATE FUNCTION ke_v3_nas_terminal_evidence(keys text[], streams bigint[], firsts date[], lasts date[], sizes bigint[])
 RETURNS TABLE (k text, unit_id bigint, kind ke_v3_evidence_kind, cause ke_v3_unit_cause, evidence_sha256 text)
LANGUAGE sql STABLE AS $$
 WITH m AS MATERIALIZED (SELECT * FROM unnest(keys, streams, firsts, lasts, sizes) x(k, s, f, l, n)),
 d AS MATERIALIZED (SELECT x.k, count(*) c, min(x.stream_id) s, max(x.stream_id) s2, min(x.first_day) f, max(x.last_day) l
  FROM ke_v3_key_days(keys) x GROUP BY x.k),
 cat AS MATERIALIZED (SELECT x.k, count(*) c, min(x.base) base, max(x.base) base2, min(x.n) n, max(x.n) n2 FROM (
  SELECT c.object_key, regexp_replace(c.display_path, '^.*/', ''), c.size_bytes FROM recording_clips c
   WHERE c.bucket = 'stoarama' AND c.object_key = ANY(keys)
  UNION ALL SELECT o.object_key, regexp_replace(o.nas_relative_path, '^.*/', ''), o.size_bytes FROM recording_collation_outputs o
   WHERE o.object_key = ANY(keys)) x(k, base, n) GROUP BY x.k),
 ku AS MATERIALIZED (SELECT DISTINCT r.k, r.source_id unit_id FROM ke_v3_nas_reasons(keys) r WHERE r.reason = 'day_unit'),
 u AS MATERIALIZED (
  SELECT u.*, p.mode,
   encode(sha256(convert_to(jsonb_build_array(u.id, u.plan_id, p.mode, u.state, u.attempt, u.permit_token_sha256,
    u.permit_expires_at, u.files, u.bytes, u.dropped_names, u.stream_id, u.relative_dir, u.local_date, u.refusal,
    u.receipts, u.names, u.permit_entries)::text, 'UTF8')), 'hex') unit_sha,
   coalesce(u.permit_entries IS NOT NULL AND nas_cleanup_day_exact_receipt_valid(u.permit_entries, u.receipts -> 0, u.names IS NOT NULL), false) exact_unit,
   coalesce(storage_survivor_day_receipt_valid(u.receipts -> 0) AND u.receipts -> 0 ->> 'refusal' = ''
    AND (u.receipts -> 0 ->> 'remaining_files')::bigint = 0 AND (u.receipts -> 0 ->> 'media_files')::bigint = u.files
    AND (u.receipts -> 0 ->> 'media_bytes')::bigint = u.bytes AND u.dropped_names = 0 AND jsonb_typeof(u.names) = 'array'
    AND jsonb_array_length(u.names) = u.files
    AND (SELECT sum((e ->> 'size_bytes')::numeric) = u.bytes AND count(DISTINCT e ->> 'name') = count(*)
     FROM jsonb_array_elements(u.names) e), false) legacy_unit
  FROM nas_cleanup_day_units u JOIN nas_cleanup_day_plans p ON p.id = u.plan_id WHERE u.id IN (SELECT ku.unit_id FROM ku)),
 pair AS MATERIALIZED (
  SELECT ku.k, u.*, m.s ks, m.f kf, m.l kl, m.n kn, cat.base,
   (d.c IS DISTINCT FROM 1 OR cat.c IS DISTINCT FROM 1 OR m.s IS NULL OR m.f IS NULL OR m.l IS NULL
    OR d.s IS DISTINCT FROM m.s OR d.s2 IS DISTINCT FROM m.s OR d.f IS DISTINCT FROM m.f OR d.l IS DISTINCT FROM m.l) ambiguous,
   cat.n IS DISTINCT FROM m.n OR cat.n2 IS DISTINCT FROM m.n size_mismatch,
   coalesce(u.exact_unit AND (SELECT count(*) = 1 FROM jsonb_array_elements(u.receipts -> 0 -> 'removed') e
    WHERE e ->> 'name' = cat.base AND (e ->> 'size_bytes')::bigint = m.n AND e ->> 'sidecar' = 'false'), false) exact_ok,
   coalesce(u.legacy_unit AND (SELECT count(*) = 1 FROM jsonb_array_elements(u.names) e
    WHERE e ->> 'name' = cat.base AND (e ->> 'size_bytes')::bigint = m.n), false) legacy_ok
  FROM ku JOIN m ON m.k = ku.k JOIN u ON u.id = ku.unit_id LEFT JOIN d ON d.k = ku.k LEFT JOIN cat ON cat.k = ku.k),
 judged AS (
  SELECT p.*, CASE
   WHEN p.ambiguous THEN 'ambiguous_identity'
   WHEN p.size_mismatch THEN 'size_mismatch'
   WHEN p.stream_id IS DISTINCT FROM p.ks THEN 'wrong_stream'
   WHEN (p.local_date BETWEEN p.kf AND p.kl) IS NOT TRUE THEN 'off_date'
   WHEN p.mode IS DISTINCT FROM 'retired' THEN 'plan_not_retired'
   WHEN p.permit_expires_at IS NOT NULL OR p.state = 'permitted' THEN 'permit_outstanding'
   WHEN p.state IS DISTINCT FROM 'deleted' THEN 'not_deleted'
   WHEN p.attempt IS DISTINCT FROM 1 THEN 'not_attempt_one'
   WHEN jsonb_array_length(p.receipts) IS DISTINCT FROM 1 OR p.receipts -> 0 ->> 'attempt' IS DISTINCT FROM '1' THEN 'not_one_receipt'
   WHEN p.permit_token_sha256 IS NULL OR p.permit_token_sha256 !~ '^[a-f0-9]{64}$' THEN 'bad_token'
   WHEN p.receipts -> 0 ->> 'outcome' IS DISTINCT FROM 'deleted' THEN 'receipt_not_deleted'
   WHEN NOT (p.exact_ok OR p.legacy_ok) THEN 'no_terminal_proof'
  END::ke_v3_unit_cause cause FROM pair p)
 SELECT j.k, j.id,
  CASE WHEN j.cause IS NULL THEN CASE WHEN j.exact_ok THEN 'exact_partition' ELSE 'legacy_names_terminal' END::ke_v3_evidence_kind END,
  j.cause,
  encode(sha256(convert_to(jsonb_build_array(j.unit_sha, j.k, j.base, j.kn, j.ks, j.kf, j.kl,
   CASE WHEN j.cause IS NULL THEN CASE WHEN j.exact_ok THEN 'exact_partition' ELSE 'legacy_names_terminal' END END)::text, 'UTF8')), 'hex')
 FROM judged j
$$;
