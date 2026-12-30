-- pg_restore checks ke_v3_waivers_shape with an empty search_path, where 0337's string body cannot find
-- ke_v3_class_waives, so no backup of ke_v3_waivers could be restored. A RETURN body binds the call when the
-- function is created. The rule itself is 0337's, unchanged.
CREATE OR REPLACE FUNCTION ke_v3_waiver_shape(c ke_v3_waiver_class, r ke_v3_reason, src bigint, a integer, kd ke_v3_evidence_kind) RETURNS boolean
LANGUAGE sql IMMUTABLE
 RETURN coalesce(ke_v3_class_waives(c, r) AND CASE c::text
  WHEN 'nas_terminal' THEN src > 0 AND CASE kd::text WHEN 'retired_receipt_chain' THEN a >= 1
   WHEN 'exact_partition' THEN a = 1 WHEN 'legacy_names_terminal' THEN a = 1 ELSE false END
  WHEN 'twin_ke_receipt' THEN src > 0 AND a IS NULL AND kd IS NULL
  WHEN 'not_live_served' THEN src = 0 AND a IS NULL AND kd IS NULL
  WHEN 'owner_keep_prefix' THEN src = 0 AND a IS NULL AND kd IS NULL
  WHEN 'v3_transfer' THEN src = 0 AND a IS NULL AND kd IS NULL
  WHEN 'retired_plan_ref' THEN src = 0 AND a = 0 AND kd::text = 'retired_plan_set'
  WHEN 'ke_cover_transfer' THEN src = 0 AND a = 0 AND kd::text = 'cover_transfer'
  WHEN 'no_catalog_identity' THEN src = 0 AND a = 0 AND kd::text = 'zero_catalog_rows'
  WHEN 'multi_stream_identity' THEN src = 0 AND a = 0 AND kd::text = 'sealed_identity_set'
  WHEN 'no_live_window' THEN src = 0 AND a = 0 AND kd::text = 'no_live_window_streams'
  ELSE false END, false);
