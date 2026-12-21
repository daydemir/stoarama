-- Lower autovacuum thresholds on hot recording_joined_* tables so Postgres
-- keeps visibility maps fresh and Index Only Scans avoid heap fetches without
-- manual VACUUM runs on basic_256mb. ALTER TABLE ... SET takes only a
-- SHARE UPDATE EXCLUSIVE lock (does not block reads or writes).
ALTER TABLE recording_joined_media_sources
  SET (autovacuum_vacuum_insert_scale_factor = 0.05, autovacuum_vacuum_scale_factor = 0.05);

ALTER TABLE recording_joined_hours
  SET (autovacuum_vacuum_insert_scale_factor = 0.05, autovacuum_vacuum_scale_factor = 0.05);

ALTER TABLE recording_joined_artifacts
  SET (autovacuum_vacuum_insert_scale_factor = 0.05, autovacuum_vacuum_scale_factor = 0.05);
