-- Covering index for RequireDeliveryKeep() chunked hold checks on
-- delivery_keep_holds (bucket, object_key) INCLUDE (etag, size_bytes), turning
-- 55k random heap lookups every 15s into index-only scans while preserving the
-- exact fail-closed hold recheck semantics.
--
-- Follow 0149/0267: never build a write-blocking index on a large live table.
-- A table over 32 MiB needs the exact index precreated outside this transaction:
-- CREATE INDEX CONCURRENTLY delivery_keep_holds_bucket_key_cover_idx ON delivery_keep_holds (bucket, object_key) INCLUDE (etag, size_bytes);
DO $$
DECLARE
  idx_name CONSTANT text := 'delivery_keep_holds_bucket_key_cover_idx';
  idx_def  CONSTANT text := '(bucket, object_key) INCLUDE (etag, size_bytes)';
BEGIN
  IF to_regclass(idx_name) IS NULL THEN
    IF pg_relation_size('delivery_keep_holds'::regclass) > 33554432 THEN
      RAISE EXCEPTION 'precreate % with CREATE INDEX CONCURRENTLY % ON delivery_keep_holds % before migration', idx_name, idx_name, idx_def;
    END IF;
    EXECUTE format('CREATE INDEX %I ON delivery_keep_holds %s', idx_name, idx_def);
  END IF;
  IF NOT EXISTS (
    SELECT 1
    FROM pg_index i
    WHERE i.indexrelid = to_regclass(idx_name)
      AND i.indrelid = 'delivery_keep_holds'::regclass
      AND i.indisvalid
      AND i.indisready
      AND NOT i.indisunique
      AND i.indpred IS NULL
      AND split_part(pg_get_indexdef(i.indexrelid), ' USING ', 2) = 'btree ' || idx_def
  ) THEN
    RAISE EXCEPTION '% exists but is not the valid exact covering index: DROP INDEX CONCURRENTLY %; then CREATE INDEX CONCURRENTLY % ON delivery_keep_holds % before migration', idx_name, idx_name, idx_name, idx_def;
  END IF;
END $$;
