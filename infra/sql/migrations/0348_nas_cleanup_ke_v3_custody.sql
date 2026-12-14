-- Allow the NAS Keep Everything day-cleanup lane to accept verified Durham V3
-- custody (ke_v3_custody) as survivor proof for KE data retired off R2.
--
-- Keeps ke_v3_cover_fence() intact: evidence_kind='stitched' still requires a
-- live R2 survivor, while 'v3_stitched' and 'v3_raw' carry an explicit
-- custody_id foreign key verified by trigger against ke_v3_custody AND bound
-- to the exact clip / unique collated output lineage.

ALTER TABLE nas_cleanup_ke_receipts
 ADD COLUMN custody_id bigint REFERENCES ke_v3_custody(id) ON DELETE RESTRICT;

ALTER TABLE nas_cleanup_ke_receipts
 DROP CONSTRAINT nas_cleanup_ke_receipts_evidence_kind_check,
 ADD CONSTRAINT nas_cleanup_ke_receipts_evidence_kind_check
  CHECK (evidence_kind = ANY (ARRAY['stitched'::text, 'raw'::text, 'raw_name_size'::text, 'v3_stitched'::text, 'v3_raw'::text]));

ALTER TABLE nas_cleanup_ke_receipts
 DROP CONSTRAINT nas_cleanup_ke_receipt_kind,
 ADD CONSTRAINT nas_cleanup_ke_receipt_kind CHECK (
  (evidence_kind = 'stitched'::text
   AND custody_id IS NULL
   AND raw_reservation_id IS NULL
   AND raw_permit_attempt IS NULL)
  OR (evidence_kind = ANY (ARRAY['raw'::text, 'raw_name_size'::text])
   AND custody_id IS NULL
   AND raw_reservation_id IS NOT NULL
   AND output_id = 0
   AND object_key <> ''::text
   AND expected_size > 0
   AND expected_etag ~ '^[a-f0-9]{32}$'::text
   AND (phase = 'permit'::text AND raw_permit_attempt IS NOT NULL AND raw_permit_attempt > 0
        OR phase <> 'permit'::text AND raw_permit_attempt IS NULL))
  OR (evidence_kind = 'v3_stitched'::text
   AND custody_id IS NOT NULL
   AND raw_reservation_id IS NULL
   AND raw_permit_attempt IS NULL
   AND output_id > 0
   AND object_key <> ''::text
   AND expected_size > 0
   AND verdict = 'present'::text
   AND head_status = 0
   AND head_size = 0
   AND head_etag = ''::text)
  OR (evidence_kind = 'v3_raw'::text
   AND custody_id IS NOT NULL
   AND raw_reservation_id IS NULL
   AND raw_permit_attempt IS NULL
   AND output_id = 0
   AND object_key <> ''::text
   AND expected_size > 0
   AND expected_etag ~ '^[a-f0-9]{32}$'::text
   AND verdict = 'present'::text
   AND head_status = 0
   AND head_size = 0
   AND head_etag = ''::text)
 );

CREATE OR REPLACE FUNCTION guard_nas_ke_v3_receipt()
RETURNS trigger
LANGUAGE plpgsql
AS $$
DECLARE
 c_key text;
 c_size bigint;
 c_etag text;
BEGIN
 IF NEW.evidence_kind NOT IN ('v3_stitched', 'v3_raw') THEN
  RETURN NEW;
 END IF;
 SELECT object_key, size_bytes, etag
   INTO c_key, c_size, c_etag
 FROM ke_v3_custody
 WHERE id = NEW.custody_id;
 IF NOT FOUND THEN
  RAISE EXCEPTION 'KE V3 receipt custody_id % not found', NEW.custody_id;
 END IF;
 IF c_key <> NEW.object_key OR c_size <> NEW.expected_size THEN
  RAISE EXCEPTION 'KE V3 receipt key/size mismatch for custody_id %', NEW.custody_id;
 END IF;
 IF NEW.evidence_kind = 'v3_raw' THEN
  IF c_etag <> NEW.expected_etag THEN
   RAISE EXCEPTION 'KE V3 raw receipt etag mismatch for custody_id %', NEW.custody_id;
  END IF;
  IF NOT EXISTS (
   SELECT 1 FROM recording_clips rc
   WHERE rc.id = NEW.clip_id
     AND rc.object_key = NEW.object_key
     AND rc.size_bytes = NEW.expected_size
     AND lower(btrim(trim(both '"' from rc.etag))) = NEW.expected_etag
  ) THEN
   RAISE EXCEPTION 'KE V3 raw receipt clip % does not match object_key/size/etag', NEW.clip_id;
  END IF;
  IF EXISTS (SELECT 1 FROM nas_cleanup_ke_source_scope sc WHERE sc.clip_id = NEW.clip_id) THEN
   RAISE EXCEPTION 'KE V3 raw receipt not allowed for scoped clip %', NEW.clip_id;
  END IF;
 ELSE
  IF NEW.expected_etag <> '' AND c_etag <> NEW.expected_etag THEN
   RAISE EXCEPTION 'KE V3 stitched receipt etag mismatch for custody_id %', NEW.custody_id;
  END IF;
  IF NOT EXISTS (
   SELECT 1
   FROM nas_cleanup_ke_survivors s
   JOIN recording_collation_outputs o
     ON o.id = s.output_id
    AND o.object_key = s.object_key
    AND o.size_bytes = s.size_bytes
    AND lower(o.sha256) = s.sha256
   WHERE s.load_id = (SELECT max(id) FROM nas_cleanup_ke_survivor_loads)
     AND s.output_id = NEW.output_id
     AND s.clip_id = NEW.clip_id
     AND s.clip_id = ANY(o.source_clip_ids)
     AND s.object_key = NEW.object_key
     AND s.size_bytes = NEW.expected_size
     AND s.etag = NEW.expected_etag
     AND NOT EXISTS (
      SELECT 1 FROM recording_collation_outputs x
      WHERE x.object_key = s.object_key AND x.id <> s.output_id
     )
  ) THEN
   RAISE EXCEPTION 'KE V3 stitched receipt clip % output % has no unique latest survivor lineage', NEW.clip_id, NEW.output_id;
  END IF;
 END IF;
 RETURN NEW;
END $$;

CREATE TRIGGER nas_cleanup_ke_v3_receipt_guard
 BEFORE INSERT ON nas_cleanup_ke_receipts
 FOR EACH ROW EXECUTE FUNCTION guard_nas_ke_v3_receipt();
ALTER TABLE nas_cleanup_ke_receipts ENABLE ALWAYS TRIGGER nas_cleanup_ke_v3_receipt_guard;

-- Stitched survivors whose EVERY output for a clip in the latest survivor load
-- is verified in Durham V3 custody with unique collated output lineage (including
-- covers that already left R2 via ke_v3_cover_transfers). If any output of a
-- clip fails V3 custody, lineage, or (for swaps) exact-ETag checks, zero rows
-- are returned for that clip so incomplete coverage can never pass.
CREATE OR REPLACE FUNCTION nas_cleanup_ke_v3_stitched_covers(clips bigint[], stitched_only boolean DEFAULT false)
 RETURNS TABLE(clip_id bigint, output_id bigint, object_key text, size_bytes bigint, etag text, sha256 text, custody_id bigint)
 LANGUAGE sql
 STABLE
AS $$
 WITH latest AS (SELECT max(id) AS id FROM nas_cleanup_ke_survivor_loads),
 valid AS MATERIALIZED (SELECT * FROM nas_cleanup_ke_source_scope_valid(clips)),
 all_rows AS MATERIALIZED (
  SELECT s.clip_id, s.output_id, s.object_key, s.size_bytes, s.etag, s.sha256, vc.id AS custody_id,
   (vc.id IS NOT NULL
    AND o.id IS NOT NULL
    AND s.clip_id = ANY(o.source_clip_ids)
    AND (NOT stitched_only OR s.etag <> '')
    AND NOT EXISTS (
     SELECT 1 FROM recording_collation_outputs x
     WHERE x.object_key = s.object_key AND x.id <> s.output_id
    )) AS ok
  FROM nas_cleanup_ke_survivors s
  LEFT JOIN ke_v3_custody vc
    ON vc.object_key = s.object_key
   AND vc.size_bytes = s.size_bytes
   AND (s.etag = '' OR vc.etag = s.etag)
  LEFT JOIN recording_collation_outputs o
    ON o.id = s.output_id
   AND o.object_key = s.object_key
   AND o.size_bytes = s.size_bytes
   AND lower(o.sha256) = s.sha256
  LEFT JOIN nas_cleanup_ke_source_scope n ON n.clip_id = s.clip_id
  LEFT JOIN valid v ON v.clip_id = s.clip_id
  WHERE s.load_id = (SELECT id FROM latest)
    AND s.clip_id = ANY(clips)
    AND (n.clip_id IS NULL OR v.clip_id IS NOT NULL)
 ),
 incomplete AS (
  SELECT DISTINCT clip_id FROM all_rows WHERE ok IS NOT TRUE
 )
 SELECT r.clip_id, r.output_id, r.object_key, r.size_bytes, r.etag, r.sha256, r.custody_id
 FROM all_rows r
 WHERE r.ok IS TRUE AND r.clip_id NOT IN (SELECT clip_id FROM incomplete)
 ORDER BY r.clip_id, r.object_key
$$;

-- Exclude V3-custody NAS receipts from R2 retirement ke_receipt refusals:
-- v3_stitched and v3_raw already proved Durham V3 custody and never depend on R2.
CREATE OR REPLACE FUNCTION ke_v3_nas_reasons_unbounded(keys text[]) RETURNS TABLE (k text, reason ke_v3_reason, source_id bigint)
LANGUAGE sql STABLE AS $$
 WITH kc AS MATERIALIZED (SELECT c.id, c.object_key, c.recording_id, c.display_path FROM recording_clips c
   WHERE c.bucket = 'stoarama' AND c.object_key = ANY(keys)),
 ko AS MATERIALIZED (SELECT o.id, o.object_key, o.source_clip_ids, o.nas_relative_path FROM recording_collation_outputs o
   WHERE o.object_key = ANY(keys)),
 cand AS MATERIALIZED (SELECT id clip_id FROM kc UNION SELECT unnest(source_clip_ids) FROM ko),
 plans AS MATERIALIZED (SELECT p.label FROM nas_cleanup_plans p WHERE nas_cleanup_manifest_keys(p.manifest)
   && ARRAY(SELECT 'raw:' || clip_id FROM cand UNION ALL SELECT 'collated:' || id FROM ko)),
 held(clip_id, why) AS MATERIALIZED (
  SELECT clip_id, 'clip_ke_source_scope' FROM nas_cleanup_ke_source_scope WHERE clip_id IN (SELECT clip_id FROM cand)
  UNION SELECT clip_id, 'clip_gss_source_hold' FROM nas_cleanup_gss_source_holds WHERE clip_id IN (SELECT clip_id FROM cand)
  UNION SELECT clip_id, 'clip_source_hold' FROM nas_cleanup_source_holds WHERE clip_id IN (SELECT clip_id FROM cand)
  UNION SELECT clip_id, 'clip_delivery_hold' FROM delivery_nas_source_holds WHERE clip_id IN (SELECT clip_id FROM cand)
  UNION SELECT clip_id, 'clip_restore_active' FROM nas_restore_requests WHERE state IN ('pending', 'leased')
    AND clip_id IN (SELECT clip_id FROM cand)
  UNION SELECT clip_id, 'clip_incident_source' FROM nas_cleanup_incident_sources WHERE clip_id IN (SELECT clip_id FROM cand)
  UNION SELECT catalog_clip_id, 'clip_stitch_input' FROM nas_stitch_r2_input_holds WHERE catalog_clip_id IN (SELECT clip_id FROM cand)
  UNION SELECT clip_id, 'clip_gss_source_output' FROM nas_cleanup_gss_source_outputs WHERE clip_id IN (SELECT clip_id FROM cand)
  UNION SELECT source_id, 'clip_incident_file' FROM nas_cleanup_incident_files WHERE kind = 'raw'
    AND source_id IN (SELECT clip_id FROM cand)
  UNION SELECT source_id, 'clip_reserved_file' FROM nas_cleanup_reserved_files WHERE kind = 'raw'
    AND label IN (SELECT label FROM plans) AND source_id IN (SELECT clip_id FROM cand)),
 held_outputs(source_id, why) AS MATERIALIZED (
  SELECT source_id, 'held_output_incident' FROM nas_cleanup_incident_files WHERE kind = 'collated' AND source_id IN (SELECT id FROM ko)
  UNION SELECT source_id, 'held_output_reserved' FROM nas_cleanup_reserved_files WHERE kind = 'collated'
    AND label IN (SELECT label FROM plans) AND source_id IN (SELECT id FROM ko))
 SELECT x.k, x.why::ke_v3_reason, x.src FROM (
  SELECT s.location, 'survivor_reservation', 0::bigint FROM storage_survivor_reservations s WHERE s.store = 'r2' AND s.bucket = 'stoarama' AND s.location = ANY(keys)
  UNION SELECT x.object_key, 'ke_survivor', 0 FROM nas_cleanup_ke_survivors x WHERE x.object_key = ANY(keys)
  UNION SELECT x.object_key, 'ke_receipt', x.id FROM nas_cleanup_ke_receipts x
    WHERE x.object_key = ANY(keys) AND x.evidence_kind NOT IN ('v3_stitched', 'v3_raw')
  UNION SELECT x.object_key, 'day_gss_receipt', 0 FROM nas_cleanup_day_gss_receipts x WHERE x.object_key = ANY(keys)
  UNION SELECT x.object_key, 'served_copy_source', 0 FROM nas_r2_served_copy_sources x WHERE x.bucket = 'stoarama' AND x.object_key = ANY(keys)
  UNION SELECT x.object_key, 'gss_source_output', 0 FROM nas_cleanup_gss_source_outputs x WHERE x.object_key = ANY(keys)
  UNION SELECT x.object_key, 'incident_roster', 0 FROM nas_cleanup_incident_roster x WHERE x.bucket = 'stoarama' AND x.object_key = ANY(keys)
  UNION SELECT x.object_key, 'stitch_input', 0 FROM nas_stitch_r2_input_holds x WHERE x.bucket = 'stoarama' AND x.object_key = ANY(keys)
  UNION SELECT o.object_key, h.why, 0 FROM ko o JOIN held_outputs h ON h.source_id = o.id
  UNION SELECT i.item ->> 'object_key', 'cleanup_item', 0 FROM nas_cleanup_items i WHERE i.item ->> 'object_key' = ANY(keys)
  UNION SELECT e ->> 'object_key', 'plan_manifest', 0 FROM nas_cleanup_plans p CROSS JOIN LATERAL jsonb_array_elements(p.manifest) e
    WHERE nas_cleanup_manifest_object_keys(p.manifest) && keys AND e ->> 'object_key' = ANY(keys)
  UNION SELECT i.item ->> 'object_key', 'copy_item', 0 FROM nas_r2_copy_items i WHERE (i.state <> 'verified' OR i.blocked_reason <> '')
    AND i.item ->> 'bucket' = 'stoarama' AND i.item ->> 'object_key' = ANY(keys)
  UNION SELECT x.object_key, 'restore_request', 0 FROM nas_restore_requests x WHERE x.state IN ('pending', 'leased') AND x.object_key = ANY(keys)
  UNION SELECT x.source_object_key, 'restore_source', 0 FROM nas_restore_requests x WHERE x.state IN ('pending', 'leased') AND x.source_object_key = ANY(keys)
  UNION SELECT o.object_key, 'day_unit', u.id FROM ko o JOIN nas_cleanup_day_units u
    ON u.relative_dir = 'joined/' || regexp_replace(o.nas_relative_path, '/[^/]*$', '')
  UNION SELECT c.object_key, 'day_unit', u.id FROM kc c JOIN recordings r ON r.id = c.recording_id JOIN nas_cleanup_day_units u
    ON u.stream_id = r.stream_id AND u.relative_dir = regexp_replace(c.display_path, '/[^/]*$', '')
  UNION SELECT c.object_key, h.why, c.id FROM kc c JOIN held h ON h.clip_id = c.id
  UNION SELECT o.object_key, replace(h.why, 'clip_', 'output_'), h.clip_id FROM ko o JOIN held h ON h.clip_id = ANY(o.source_clip_ids)
 ) x(k, why, src)
$$;
