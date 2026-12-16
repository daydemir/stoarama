-- Covering index for recordingJoinedProgressSQL and recordingJoinedProgressBinsSQL:
-- supplies DISTINCT ON (recording_id, clip_id) ORDER BY batch_record_id DESC, id DESC
-- directly in index order and includes (start_at, end_at, hour_record_id) so
-- joined progress and enrichment scans avoid reading the 199 MiB heap or sorting.
--
-- Follow 0149/0267: never build a write-blocking index on a large live table.
-- A table over 128 MiB needs the exact index precreated outside this transaction:
-- CREATE INDEX CONCURRENTLY recording_joined_sources_progress_cover_idx ON recording_joined_sources (account_id, recording_id, clip_id, batch_record_id DESC, id DESC) INCLUDE (start_at, end_at, hour_record_id);
DO $$
DECLARE
  idx_name CONSTANT text := 'recording_joined_sources_progress_cover_idx';
  idx_def  CONSTANT text := '(account_id, recording_id, clip_id, batch_record_id DESC, id DESC) INCLUDE (start_at, end_at, hour_record_id)';
BEGIN
  IF to_regclass(idx_name) IS NULL THEN
    IF pg_relation_size('recording_joined_sources'::regclass) > 134217728 THEN
      RAISE EXCEPTION 'precreate % with CREATE INDEX CONCURRENTLY % ON recording_joined_sources % before migration', idx_name, idx_name, idx_def;
    END IF;
    EXECUTE format('CREATE INDEX %I ON recording_joined_sources %s', idx_name, idx_def);
  END IF;
  IF NOT EXISTS (
    SELECT 1
    FROM pg_index i
    WHERE i.indexrelid = to_regclass(idx_name)
      AND i.indrelid = 'recording_joined_sources'::regclass
      AND i.indisvalid
      AND i.indisready
      AND NOT i.indisunique
      AND i.indpred IS NULL
      AND split_part(pg_get_indexdef(i.indexrelid), ' USING ', 2) = 'btree ' || idx_def
  ) THEN
    RAISE EXCEPTION '% exists but is not the valid exact covering index: DROP INDEX CONCURRENTLY %; then CREATE INDEX CONCURRENTLY % ON recording_joined_sources % before migration', idx_name, idx_name, idx_name, idx_def;
  END IF;
END $$;
