-- Speed up KE V3 custody recording and refusal queries without changing any semantics:
-- 1. Index recordings(account_id, folder_name, stream_id) so ke_v3_path_identity does an
--    index-only lookup instead of scanning all recordings for an account on every key.
-- 2. Raise the planner COST of nas_cleanup_manifest_object_keys(jsonb) and
--    nas_cleanup_manifest_keys(jsonb) so PostgreSQL uses the existing GIN indexes
--    (ke_v3_plan_manifest_keys, nas_cleanup_manifest_keys_idx) instead of Seq Scan on
--    nas_cleanup_plans (which decompresses and parses multi-MB JSONB manifests on every call).
SET LOCAL lock_timeout = '5s';

CREATE INDEX IF NOT EXISTS idx_recordings_account_folder_stream
  ON recordings (account_id, folder_name, stream_id);

ALTER FUNCTION nas_cleanup_manifest_object_keys(jsonb) COST 10000;
ALTER FUNCTION nas_cleanup_manifest_keys(jsonb) COST 10000;
