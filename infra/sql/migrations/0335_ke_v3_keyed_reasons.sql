-- KE V3: the NAS reason functions read only rows reachable from their input keys (Mooney, Dec 5). 0333/0334 built
-- each call's held set from whole hold tables and unrolled every plan manifest, so even a 25-key call scaled with
-- the catalog (fence owner, Dec 5); 539,056 keys in one call restarted the 4 GB prod DB on Dec 4. The same rows
-- come back: every branch, label and source is 0334's, each now driven from the keys' own clips, their outputs and
-- those outputs' source clips through an index (tested row-for-row against 0334's body over every label fixture).
-- No authority changes: the 1,000-key bound, the wrappers and every caller are unchanged.
SET LOCAL lock_timeout = '5s';

-- The object keys a plan manifest names: plan_manifest finds its plans through this, as reserved files do through
-- nas_cleanup_manifest_keys (0206/0207). jsonb_typeof(manifest) = 'array' is a nas_cleanup_plans CHECK.
CREATE FUNCTION nas_cleanup_manifest_object_keys(manifest jsonb) RETURNS text[] LANGUAGE sql IMMUTABLE STRICT PARALLEL SAFE AS $$
 SELECT ARRAY(SELECT e ->> 'object_key' FROM jsonb_array_elements(manifest) e WHERE e ->> 'object_key' IS NOT NULL)
$$;

-- Follow 0267: never build a write-blocking index on a large live table. A table over 128 MiB needs the exact index
-- precreated outside this transaction with CREATE INDEX CONCURRENTLY (the statement the exception names).
DO $$
DECLARE ix record;
BEGIN
 FOR ix IN SELECT * FROM (VALUES
  ('nas_cleanup_ke_survivors', 'ke_v3_ke_survivors_key', 'btree (object_key)'),
  ('nas_cleanup_ke_receipts', 'ke_v3_ke_receipts_key', 'btree (object_key)'),
  ('nas_cleanup_day_gss_receipts', 'ke_v3_day_gss_receipts_key', 'btree (object_key)'),
  ('nas_cleanup_gss_source_outputs', 'ke_v3_gss_source_outputs_key', 'btree (object_key)'),
  ('nas_stitch_r2_input_holds', 'ke_v3_stitch_holds_key', 'btree (object_key)'),
  ('nas_stitch_r2_input_holds', 'ke_v3_stitch_holds_clip', 'btree (catalog_clip_id)'),
  ('nas_cleanup_items', 'ke_v3_cleanup_items_key', 'btree (((item ->> ''object_key''::text)))'),
  ('nas_r2_copy_items', 'ke_v3_copy_items_key',
   'btree (((item ->> ''object_key''::text))) WHERE ((state <> ''verified''::text) OR (blocked_reason <> ''''::text))'),
  ('nas_cleanup_plans', 'ke_v3_plan_manifest_keys', 'gin (nas_cleanup_manifest_object_keys(manifest)) WITH (fastupdate=off)'),
  ('recording_joined_artifacts', 'ke_v3_joined_artifacts_key', 'btree (object_key)')) v(tbl, name, def) LOOP
  IF to_regclass(ix.name) IS NULL THEN
   IF pg_relation_size(ix.tbl::regclass) > 134217728 THEN
    RAISE EXCEPTION 'precreate % with CREATE INDEX CONCURRENTLY % ON % USING % before migration', ix.name, ix.name, ix.tbl, ix.def;
   END IF;
   EXECUTE format('CREATE INDEX %I ON %I USING %s', ix.name, ix.tbl, ix.def);
  END IF;
  IF NOT EXISTS(SELECT 1 FROM pg_index i WHERE i.indexrelid = to_regclass(ix.name) AND i.indrelid = ix.tbl::regclass
    AND i.indisvalid AND i.indisready AND NOT i.indisunique AND split_part(pg_get_indexdef(i.indexrelid), ' USING ', 2) = ix.def) THEN
   RAISE EXCEPTION '% exists but is not the valid exact KE V3 index: DROP INDEX CONCURRENTLY %, then precreate it before migration',
    ix.name, ix.name;
  END IF;
 END LOOP;
END $$;

-- 0334's labelled branches, unchanged, with every held set restricted to the keys' own candidates: kc are the keys'
-- clips, ko their collated outputs, cand the clips either can be held through (a clip's own id, an output's sources).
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
  UNION SELECT x.object_key, 'ke_receipt', 0 FROM nas_cleanup_ke_receipts x WHERE x.object_key = ANY(keys)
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

-- 0333's key set, now by definition the labelled set's (0334 tested them equal over every branch).
CREATE OR REPLACE FUNCTION ke_v3_nas_dependent_unbounded(keys text[]) RETURNS TABLE (k text) LANGUAGE sql STABLE AS $$
 SELECT DISTINCT r.k FROM ke_v3_nas_reasons_unbounded(keys) r
$$;
