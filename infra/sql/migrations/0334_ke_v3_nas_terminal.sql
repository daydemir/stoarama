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

-- Every NAS reason call is bounded (Mooney, Dec 4): one read-only measure passing all 539,056 KE keys to
-- ke_v3_nas_dependent restarted the 4 GB prod DB at 21:15:38Z. 1,000 is ke-v3-record's per-receipt cap
-- (keV3RecordMax, tested equal); the wire sends 100. Bulk measures page through bounded temp tables instead.
CREATE FUNCTION ke_v3_bounded(keys text[]) RETURNS text[] LANGUAGE plpgsql IMMUTABLE AS $$
BEGIN
 IF cardinality(keys) > 1000 THEN
  RAISE EXCEPTION 'KE V3: % keys in one call; at most 1000 (page the keys)', cardinality(keys) USING ERRCODE = '54000';
 END IF;
 RETURN keys;
END $$;
ALTER FUNCTION ke_v3_nas_dependent(text[]) RENAME TO ke_v3_nas_dependent_unbounded;
-- plpgsql, so the bound runs once per call: inlined, it would run once per scanned row (Opus r2 S1).
CREATE FUNCTION ke_v3_nas_dependent(keys text[]) RETURNS TABLE (k text) LANGUAGE plpgsql STABLE AS $$
BEGIN
 PERFORM ke_v3_bounded(keys);
 RETURN QUERY SELECT * FROM ke_v3_nas_dependent_unbounded(keys);
END $$;

-- ke_v3_nas_dependent, labelled: the same branches, one row per (key, reason, source). source_id is the day unit for
-- day_unit, the held clip for clip_*/output_*, and 0 otherwise. Its key set equals ke_v3_nas_dependent's (tested).
-- Only the bounded ke_v3_nas_reasons and ke_v3_nas_terminal_evidence call it.
CREATE FUNCTION ke_v3_nas_reasons_unbounded(keys text[]) RETURNS TABLE (k text, reason ke_v3_reason, source_id bigint)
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
CREATE FUNCTION ke_v3_nas_reasons(keys text[]) RETURNS TABLE (k text, reason ke_v3_reason, source_id bigint)
LANGUAGE plpgsql STABLE AS $$
BEGIN
 PERFORM ke_v3_bounded(keys);
 RETURN QUERY SELECT * FROM ke_v3_nas_reasons_unbounded(keys);
END $$;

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
-- Only ke_v3_nas_terminal_evidence (bounded, below) calls it; its ku reads the inlined unbounded reasons so the
-- planner runs only the day_unit branches (Opus r3 S1).
CREATE FUNCTION ke_v3_nas_terminal_evidence_unbounded(keys text[], streams bigint[], firsts date[], lasts date[], sizes bigint[])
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
 ku AS MATERIALIZED (SELECT DISTINCT r.k, r.source_id unit_id FROM ke_v3_nas_reasons_unbounded(keys) r WHERE r.reason = 'day_unit'),
 u AS MATERIALIZED (
  SELECT u.*, p.mode,
   encode(sha256(convert_to(jsonb_build_array(u.id, u.plan_id, p.mode, u.state, u.attempt, u.permit_token_sha256,
    u.permit_expires_at, u.files, u.bytes, u.dropped_names, u.stream_id, u.relative_dir, u.local_date, u.refusal,
    u.receipts, u.names, u.permit_entries)::text, 'UTF8')), 'hex') unit_sha,
   coalesce(u.permit_entries IS NOT NULL AND nas_cleanup_day_exact_receipt_valid(u.permit_entries, u.receipts -> 0, u.names IS NOT NULL), false) exact_unit,
   -- legacy is the historical counts-only shape (fence owner, Dec 4): a unit that carries any exact field (permit
   -- entries, a removed or remaining list) is judged by the exact proof alone and holds if that fails.
   coalesce(u.permit_entries IS NULL AND NOT (u.receipts -> 0 ?| ARRAY['removed', 'remaining'])
    AND storage_survivor_day_receipt_valid(u.receipts -> 0) AND u.receipts -> 0 ->> 'refusal' = ''
    AND (u.receipts -> 0 ->> 'remaining_files')::bigint = 0 AND (u.receipts -> 0 ->> 'media_files')::bigint = u.files
    AND (u.receipts -> 0 ->> 'media_bytes')::bigint = u.bytes AND u.dropped_names = 0 AND jsonb_typeof(u.names) = 'array'
    AND jsonb_array_length(u.names) = u.files
    AND (SELECT sum((e ->> 'size_bytes')::numeric) = u.bytes AND count(DISTINCT e ->> 'name') = count(*)
     FROM jsonb_array_elements(u.names) e), false) legacy_unit
  FROM nas_cleanup_day_units u JOIN nas_cleanup_day_plans p ON p.id = u.plan_id WHERE u.id IN (SELECT ku.unit_id FROM ku)),
 pair AS MATERIALIZED (
  SELECT ku.k, u.*, m.s ks, m.f kf, m.l kl, m.n kn, cat.base,
   (d.c IS DISTINCT FROM 1 OR cat.c IS DISTINCT FROM 1 OR m.s IS NULL OR m.f IS NULL OR m.l IS NULL
    OR d.s IS DISTINCT FROM m.s OR d.s2 IS DISTINCT FROM m.s OR d.f IS DISTINCT FROM m.f OR d.l IS DISTINCT FROM m.l
    -- R10: a unit of another stream in the same directory and day could have claimed the same name.
    OR EXISTS (SELECT 1 FROM nas_cleanup_day_units o WHERE o.relative_dir = u.relative_dir AND o.local_date = u.local_date
     AND o.stream_id IS DISTINCT FROM u.stream_id)) ambiguous,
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
   WHEN p.permit_token_sha256 IS NULL THEN 'bad_token' -- the column's CHECK already admits only a 64-hex token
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
CREATE FUNCTION ke_v3_nas_terminal_evidence(keys text[], streams bigint[], firsts date[], lasts date[], sizes bigint[])
 RETURNS TABLE (k text, unit_id bigint, kind ke_v3_evidence_kind, cause ke_v3_unit_cause, evidence_sha256 text)
LANGUAGE plpgsql STABLE AS $$
BEGIN
 PERFORM ke_v3_bounded(keys);
 RETURN QUERY SELECT * FROM ke_v3_nas_terminal_evidence_unbounded(keys, streams, firsts, lasts, sizes);
END $$;

-- A waiver: one nas_terminal day_unit reason of one custody key, sealed with the evidence it was judged on (the NAS
-- owner's ruling (c), RULING-20261204-nas-terminal.md). Append-only; revoked only by a later migration that makes
-- the class predicate false. No other reason, class or attempt can be written.
CREATE TYPE ke_v3_waiver_class AS ENUM ('nas_terminal');
CREATE TABLE ke_v3_waivers (
 id bigserial PRIMARY KEY,
 custody_id bigint NOT NULL REFERENCES ke_v3_custody(id) ON DELETE RESTRICT,
 class ke_v3_waiver_class NOT NULL,
 reason ke_v3_reason NOT NULL CHECK (reason = 'day_unit'),
 source_id bigint NOT NULL CHECK (source_id > 0),
 attempt integer NOT NULL CHECK (attempt = 1),
 kind ke_v3_evidence_kind NOT NULL,
 evidence_sha256 text NOT NULL CHECK (evidence_sha256 ~ '^[a-f0-9]{64}$'),
 ruling_sha256 text NOT NULL DEFAULT '55a639a07ca9156e9b0f721d749d96eb758b34a31e9de696b109f74c31b8813a'
  CHECK (ruling_sha256 = '55a639a07ca9156e9b0f721d749d96eb758b34a31e9de696b109f74c31b8813a'),
 UNIQUE (custody_id, reason, source_id)
);
CREATE TRIGGER ke_v3_waivers_rows BEFORE UPDATE OR DELETE ON ke_v3_waivers FOR EACH ROW EXECUTE FUNCTION ke_v3_append_only();
CREATE TRIGGER ke_v3_waivers_truncate BEFORE TRUNCATE ON ke_v3_waivers FOR EACH STATEMENT EXECUTE FUNCTION ke_v3_append_only();
ALTER TABLE ke_v3_waivers ENABLE ALWAYS TRIGGER ke_v3_waivers_rows;
ALTER TABLE ke_v3_waivers ENABLE ALWAYS TRIGGER ke_v3_waivers_truncate;

-- Every receipt seals its waivers too: their count and the sha256 of their lines sorted by key bytes, reason and unit
-- (no serial id of this database; the ruling is one fixed value). Phase-1 receipts seal none.
CREATE FUNCTION ke_v3_waiver_line(k text, class ke_v3_waiver_class, reason ke_v3_reason, source_id bigint, attempt integer,
 kind ke_v3_evidence_kind, evidence_sha256 text) RETURNS text LANGUAGE sql STABLE AS $$
 SELECT k || E'\t' || class || E'\t' || reason || E'\t' || source_id || E'\t' || attempt || E'\t' || kind || E'\t' || evidence_sha256 || E'\n'
$$;
ALTER TABLE ke_v3_receipts
 ADD COLUMN waivers bigint NOT NULL DEFAULT 0 CHECK (waivers >= 0),
 ADD COLUMN waivers_sha256 text NOT NULL DEFAULT 'e3b0c44298fc1c149afbf4c8996fb92427ae41e4649b934ca495991b7852b855'
  CHECK (waivers_sha256 ~ '^[a-f0-9]{64}$');

-- A receipt's waivers are exactly what it sealed (0333's ke_v3_receipt_sealed still seals its members).
CREATE FUNCTION ke_v3_waivers_sealed(r bigint) RETURNS boolean LANGUAGE sql STABLE AS $$
 SELECT coalesce((SELECT x.waivers = count(w.id) AND x.waivers_sha256 = encode(sha256(convert_to(coalesce(string_agg(
     ke_v3_waiver_line(c.object_key, w.class, w.reason, w.source_id, w.attempt, w.kind, w.evidence_sha256), ''
     ORDER BY c.object_key COLLATE "C", w.reason, w.source_id), ''), 'UTF8')), 'hex')
  FROM ke_v3_receipts x LEFT JOIN ke_v3_custody c ON c.receipt_id = x.id LEFT JOIN ke_v3_waivers w ON w.custody_id = c.id
  WHERE x.id = r GROUP BY x.id, x.waivers, x.waivers_sha256), false)
$$;

-- The live waivers of these custody keys: each waiver whose unit still passes with exactly the kind and evidence
-- it was sealed with, judged on the identity and size recorded in custody. A unit that moved does not waive.
CREATE FUNCTION ke_v3_live_waivers(keys text[]) RETURNS TABLE (k text, reason ke_v3_reason, source_id bigint)
LANGUAGE sql STABLE AS $$
 WITH w AS MATERIALIZED (SELECT c.object_key k, c.stream_id s, c.first_day f, c.last_day l, c.size_bytes n, w.reason,
   w.source_id, w.kind, w.evidence_sha256 FROM ke_v3_custody c JOIN ke_v3_waivers w ON w.custody_id = c.id
   WHERE c.object_key = ANY(keys)),
 ks AS MATERIALIZED (SELECT DISTINCT k, s, f, l, n FROM w)
 SELECT w.k, w.reason, w.source_id FROM w JOIN ke_v3_nas_terminal_evidence(ARRAY(SELECT k FROM ks ORDER BY k),
   ARRAY(SELECT s FROM ks ORDER BY k), ARRAY(SELECT f FROM ks ORDER BY k), ARRAY(SELECT l FROM ks ORDER BY k),
   ARRAY(SELECT n FROM ks ORDER BY k)) e
  ON e.k = w.k AND e.unit_id = w.source_id AND e.cause IS NULL AND e.kind = w.kind AND e.evidence_sha256 = w.evidence_sha256
$$;

-- Why each key may not leave R2 now: its first unwaived reason in 0333's order (NULL: it may leave). Same signature,
-- callers and labels as 0333, except that a NAS refusal now names its branch instead of 'nas_dependent'.
CREATE OR REPLACE FUNCTION ke_v3_refusals(keys text[], streams bigint[], firsts date[], lasts date[]) RETURNS TABLE (k text, why text)
LANGUAGE sql STABLE AS $$
 WITH r AS MATERIALIZED (SELECT * FROM ke_v3_reasons(keys, streams, firsts, lasts)
  EXCEPT SELECT * FROM ke_v3_live_waivers(keys))
 SELECT m.k, (SELECT min(r.reason)::text FROM r WHERE r.k = m.k) FROM unnest(keys) m(k)
$$;

-- Why each key may not enter custody now under a record's class (NULL: none): ke_v3_refusals' order, with every
-- day-unit reason the class would waive set aside (its unit passes on this identity and size). r2prune's record
-- judges with it; the record's one statement then writes exactly those waivers, and the custody admission re-judges.
CREATE FUNCTION ke_v3_refusals_under(class ke_v3_waiver_class, keys text[], streams bigint[], firsts date[], lasts date[],
 sizes bigint[]) RETURNS TABLE (k text, why text) LANGUAGE sql STABLE AS $$
 WITH r AS MATERIALIZED (SELECT * FROM ke_v3_reasons(keys, streams, firsts, lasts)
  EXCEPT SELECT e.k, 'day_unit', e.unit_id FROM ke_v3_nas_terminal_evidence(keys, streams, firsts, lasts, sizes) e
   WHERE class = 'nas_terminal' AND e.cause IS NULL)
 SELECT m.k, (SELECT min(r.reason)::text FROM r WHERE r.k = m.k) FROM unnest(keys) m(k)
$$;

-- R1: a waiver is born only in the one statement that records its custody row and that row's receipt (the same
-- xmin and cmin, read from the tables, never the transition table), and only as the live evidence of its unit. A
-- waiver alone, in a later statement, in a savepoint or in a later transaction refuses at once.
CREATE FUNCTION ke_v3_waiver_admit() RETURNS trigger LANGUAGE plpgsql AS $$
DECLARE bad record;
BEGIN
 WITH w AS MATERIALIZED (SELECT n.custody_id, n.reason, n.source_id, c.object_key k,
   NOT (t.xmin = c.xmin AND t.xmin = x.xmin AND t.cmin = c.cmin AND t.cmin = x.cmin) late
  FROM n JOIN ke_v3_waivers t ON t.id = n.id JOIN ke_v3_custody c ON c.id = n.custody_id JOIN ke_v3_receipts x ON x.id = c.receipt_id),
 live AS MATERIALIZED (SELECT * FROM ke_v3_live_waivers(ARRAY(SELECT DISTINCT k FROM w)))
 SELECT w.k, w.source_id, CASE WHEN w.late THEN 'was not recorded in the statement that recorded its custody and receipt'
   ELSE 'is not the live nas_terminal evidence of its unit' END why INTO bad
 FROM w WHERE w.late OR NOT EXISTS(SELECT 1 FROM live l WHERE l.k = w.k AND l.reason = w.reason AND l.source_id = w.source_id)
 LIMIT 1;
 IF FOUND THEN
  RAISE EXCEPTION 'KE V3 waiver of key % unit % %', bad.k, bad.source_id, bad.why;
 END IF;
 RETURN NULL;
END $$;
CREATE TRIGGER ke_v3_waiver_admit AFTER INSERT ON ke_v3_waivers REFERENCING NEW TABLE AS n
 FOR EACH STATEMENT EXECUTE FUNCTION ke_v3_waiver_admit();
ALTER TABLE ke_v3_waivers ENABLE ALWAYS TRIGGER ke_v3_waiver_admit;

-- At commit, every receipt's members and waivers must be exactly what it sealed, including a receipt that declares
-- none (an unexpected waiver fails). A receipt with waivers also takes, never waiting, the #797 wire's own locks in
-- its order (epoch row shared, writer transition 1187, admissions 1103/1101/1220 shared, ke_v3_wire_locks, the
-- public pin row shared), held to commit: taking them is the proof (fence owner F2, NAS owner B2). Under them it
-- re-runs the drained exact-endpoint fence, the survivor guard and every refusal. This is DB-local evidence
-- validation of a direct writer; the Go record path's full guard (fence time, repair scope, protect.sql holds, the
-- R2 registry) stays the only supported route.
CREATE OR REPLACE FUNCTION ke_v3_check_seal() RETURNS trigger LANGUAGE plpgsql AS $$
DECLARE keys text[]; a bigint; bad record;
BEGIN
 IF NOT ke_v3_receipt_sealed(NEW.id) THEN
  RAISE EXCEPTION 'V3 receipt members differ from its sealed count, bytes or hash';
 END IF;
 IF NOT ke_v3_waivers_sealed(NEW.id) THEN
  RAISE EXCEPTION 'V3 receipt waivers differ from its sealed count or hash';
 END IF;
 IF NEW.waivers = 0 THEN
  RETURN NULL;
 END IF;
 PERFORM 1 FROM r2_inverse_ke_epoch FOR SHARE NOWAIT;
 IF NOT FOUND THEN
  RAISE EXCEPTION 'KE V3 waivers need the R2 protection epoch row';
 END IF;
 IF NOT pg_try_advisory_xact_lock(7343226011187) THEN
  RAISE EXCEPTION 'KE V3 waivers blocked: R2 writer transition in flight' USING ERRCODE = '55P03';
 END IF;
 FOREACH a IN ARRAY ARRAY[7343226011103, 7343226011101, 7343226011220] LOOP
  IF NOT pg_try_advisory_xact_lock_shared(a) THEN
   RAISE EXCEPTION 'KE V3 waivers blocked: R2 protection admission in flight' USING ERRCODE = '55P03';
  END IF;
 END LOOP;
 keys := ARRAY(SELECT object_key FROM ke_v3_custody WHERE receipt_id = NEW.id ORDER BY object_key);
 IF NOT ke_v3_wire_locks(keys) THEN
  RAISE EXCEPTION 'KE V3 waivers blocked: a loader, the NAS day lane or a key lock is busy' USING ERRCODE = '55P03';
 END IF;
 PERFORM 1 FROM gss_public_generation_pin WHERE singleton FOR SHARE NOWAIT;
 IF NOT FOUND THEN
  RAISE EXCEPTION 'KE V3 waivers need the public generation pin row';
 END IF;
 IF NOT r2_retirement_writes_blocked('stoarama', NEW.endpoint_sha256) THEN
  RAISE EXCEPTION 'KE V3 waivers blocked: exact R2 writer fence missing or writers not drained';
 END IF;
 PERFORM storage_survivor_guard_r2_write('stoarama', k) FROM unnest(keys) k;
 SELECT x.* INTO bad FROM ke_v3_refusals(keys,
   ARRAY(SELECT stream_id FROM ke_v3_custody WHERE receipt_id = NEW.id ORDER BY object_key),
   ARRAY(SELECT first_day FROM ke_v3_custody WHERE receipt_id = NEW.id ORDER BY object_key),
   ARRAY(SELECT last_day FROM ke_v3_custody WHERE receipt_id = NEW.id ORDER BY object_key)) x
  WHERE x.why IS NOT NULL LIMIT 1;
 IF FOUND THEN
  RAISE EXCEPTION 'KE key % may not enter V3 custody: %', bad.k, bad.why;
 END IF;
 RETURN NULL;
END $$;
