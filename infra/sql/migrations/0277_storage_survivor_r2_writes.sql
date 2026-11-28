-- These two writer exceptions participate in the same exact key fence as
-- retirement. Ordinary writers already stop at r2_retirement_admit_writer.
CREATE FUNCTION storage_survivor_guard_r2_write(b text,k text) RETURNS void LANGUAGE plpgsql AS $$
BEGIN
 IF current_setting('transaction_isolation')<>'read committed' THEN
  RAISE EXCEPTION 'R2 survivor write admission requires READ COMMITTED' USING ERRCODE='55000';
 END IF;
 IF NOT pg_try_advisory_xact_lock_shared(nas_stitch_r2_hold_lock(b,k)) THEN
  RAISE EXCEPTION 'R2 survivor admission is busy' USING ERRCODE='55P03';
 END IF;
 IF EXISTS(SELECT 1 FROM storage_survivor_reservations
   WHERE store='r2' AND bucket=b AND location=k) THEN
  RAISE EXCEPTION 'active R2 survivor protection' USING ERRCODE='55000';
 END IF;
END $$;

CREATE OR REPLACE FUNCTION r2_retirement_guard_writer_operation() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
 IF NEW.collation_recovery_hour_id IS NULL THEN
  PERFORM r2_retirement_admit_writer();
 ELSIF NEW.completed_at IS NULL
  AND collation_v2_recovery_write(NEW.bucket, NEW.collation_recovery_hour_id, NEW.object_key, NEW.size_bytes, NEW.sha256) THEN
  PERFORM pg_advisory_xact_lock_shared(7343226011187);
  PERFORM storage_survivor_guard_r2_write(NEW.bucket,NEW.object_key);
 ELSE
  RAISE EXCEPTION 'collation v2 recovery write % is outside the approved scope', NEW.object_key;
 END IF;
 RETURN NEW;
END $$;

CREATE OR REPLACE FUNCTION collation_v2_recovery_admit_wire(op bigint) RETURNS void LANGUAGE plpgsql AS $$
DECLARE b text; k text;
BEGIN
 SELECT o.bucket,o.object_key INTO b,k FROM r2_retirement_writer_operations o
 WHERE o.id=op AND o.completed_at IS NULL AND o.collation_recovery_hour_id IS NOT NULL
  AND collation_v2_recovery_write(o.bucket, o.collation_recovery_hour_id, o.object_key, o.size_bytes, o.sha256) FOR SHARE OF o;
 IF NOT FOUND THEN
  RAISE EXCEPTION 'collation v2 recovery write % is no longer admitted', op;
 END IF;
 PERFORM pg_advisory_xact_lock_shared(7343226011187);
 PERFORM storage_survivor_guard_r2_write(b,k);
END $$;

CREATE OR REPLACE FUNCTION r2_retirement_guard_restore() RETURNS trigger LANGUAGE plpgsql AS $$
DECLARE fenced_bucket text;
BEGIN
 IF NEW.state IN ('pending','leased') THEN
  IF nas_restore_admitted(NEW) THEN
   PERFORM pg_advisory_xact_lock_shared(7343226011187);
   -- Signing extends put_expires_at before emitting a capability. Receipt
   -- and lease bookkeeping can finish without minting another capability.
   IF TG_OP='INSERT' OR NEW.put_expires_at>coalesce(OLD.put_expires_at,'-infinity') THEN
    -- Output rows lack a destination column. The immutable fence identifies
    -- the protected bucket, including for old API binaries.
    IF current_setting('transaction_isolation')<>'read committed' THEN
     RAISE EXCEPTION 'R2 survivor restore admission requires READ COMMITTED' USING ERRCODE='55000';
    END IF;
    SELECT bucket INTO fenced_bucket FROM r2_retirement_writer_fences;
    IF FOUND THEN
     PERFORM storage_survivor_guard_r2_write(fenced_bucket,NEW.object_key);
    END IF;
   END IF;
  ELSE
   PERFORM r2_retirement_admit_writer();
  END IF;
 END IF;
 RETURN NEW;
END $$;
