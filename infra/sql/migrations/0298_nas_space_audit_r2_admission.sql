-- A NAS space audit artifact is one new create-only object at its frozen key,
-- with length and SHA-256 signed. The writer fence refused its capability and
-- left every audit failed. Like a NAS restore, the audit row itself admits the
-- PUT: signing stamps put_expires_at under the writer lock and the exact-key
-- survivor guard, and the delete gate waits that stamp out.
ALTER TABLE nas_space_audits ADD COLUMN put_expires_at timestamptz;
CREATE INDEX r2wb_nas_space_audits_put_expires_at ON nas_space_audits(put_expires_at);

CREATE FUNCTION r2_retirement_guard_space_audit() RETURNS trigger LANGUAGE plpgsql AS $$
DECLARE fenced_bucket text;
BEGIN
 -- A connection delete cascades here; a live stamp must outlive its signed URL.
 IF TG_OP='DELETE' THEN
  IF OLD.put_expires_at>clock_timestamp() THEN
   RAISE EXCEPTION 'NAS space audit % has a live upload capability', OLD.audit_id;
  END IF;
  RETURN OLD;
 END IF;
 IF NEW.put_expires_at IS NOT NULL
  AND (TG_OP='INSERT' OR NEW.put_expires_at>coalesce(OLD.put_expires_at,'-infinity')) THEN
  IF NEW.state<>'uploading' OR NEW.artifact_object_key<>
     format('nas-space-audits/%s/%s/%s.jsonl.gz',NEW.connection_id,NEW.audit_id,NEW.artifact_sha256) THEN
   RAISE EXCEPTION 'NAS space audit % is not an admitted upload', NEW.audit_id;
  END IF;
  PERFORM pg_advisory_xact_lock_shared(7343226011187);
  SELECT bucket INTO fenced_bucket FROM r2_retirement_writer_fences;
  IF FOUND THEN
   PERFORM storage_survivor_guard_r2_write(fenced_bucket,NEW.artifact_object_key);
  END IF;
 END IF;
 RETURN NEW;
END $$;
CREATE TRIGGER r2_writer_space_audit BEFORE INSERT OR UPDATE OR DELETE ON nas_space_audits
 FOR EACH ROW EXECUTE FUNCTION r2_retirement_guard_space_audit();

-- 0213's body plus the audit PUT expiry.
CREATE OR REPLACE FUNCTION r2_retirement_writes_blocked(b text, endpoint text)
RETURNS boolean LANGUAGE sql AS $$
 WITH expiry_cutoff AS MATERIALIZED (
   SELECT LEAST(now(), clock_timestamp()) AS cutoff
 ), writer_check AS MATERIALIZED (
   SELECT GREATEST(cutoff, drain_not_before) AS clock_floor,
   NOT (
     EXISTS(SELECT 1 FROM r2_retirement_writer_operations WHERE completed_at IS NULL)
     OR EXISTS(SELECT 1 FROM r2_retirement_writer_capabilities WHERE expires_at>cutoff)
     OR COALESCE((SELECT max(expires_at) FROM recording_upload_intents)>cutoff,false)
     OR EXISTS(SELECT 1 FROM upload_intents WHERE expires_at>cutoff)
     OR EXISTS(SELECT 1 FROM capture_session_leases WHERE lease_expires_at>cutoff)
     OR COALESCE((SELECT max(put_expires_at) FROM nas_restore_requests)>cutoff,false)
     OR COALESCE((SELECT max(put_expires_at) FROM nas_space_audits)>cutoff,false)
   ) AS allowed
   FROM expiry_cutoff CROSS JOIN r2_retirement_writer_fences
   WHERE bucket=b AND endpoint_sha256=endpoint
     AND drain_not_before<clock_timestamp()
 )
 SELECT COALESCE((SELECT allowed AND clock_floor < clock_timestamp() FROM writer_check), false);
$$;
