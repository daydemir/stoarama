-- Each exact repair intent has at most three durable create-only attempts
-- across process restarts. Preserve the original 0317 marker as attempt one.
-- Neither an absent object nor an ambiguous request completes an intent.
SET LOCAL lock_timeout = '5s';

CREATE TABLE repair_recovery_wire_retries (
 intent_id bigint NOT NULL REFERENCES r2_retirement_writer_operations(id) ON DELETE RESTRICT,
 attempt smallint NOT NULL CHECK(attempt IN (2,3)),
 started_at timestamptz NOT NULL,
 backend_pid integer NOT NULL,
 backend_start timestamptz NOT NULL,
 PRIMARY KEY(intent_id,attempt)
);

CREATE FUNCTION repair_recovery_retry_insert() RETURNS trigger LANGUAGE plpgsql AS $$
DECLARE o r2_retirement_writer_operations; next_attempt smallint;
BEGIN
 IF current_setting('transaction_isolation')<>'read committed'
  OR NOT repair_recovery_session_locked(NEW.intent_id) THEN
  RAISE EXCEPTION 'repair retry requires its pinned READ COMMITTED session';
 END IF;
 PERFORM pg_advisory_xact_lock_shared(7343226011187);
 PERFORM pg_advisory_xact_lock_shared(7343226011230);
 PERFORM pg_advisory_xact_lock(repair_recovery_intent_lock(NEW.intent_id));
 SELECT * INTO o FROM r2_retirement_writer_operations
 WHERE id=NEW.intent_id AND repair_recovery_scope_id IS NOT NULL
  AND completed_at IS NULL AND repair_wire_started_at IS NOT NULL FOR SHARE;
 IF NOT FOUND OR NOT repair_recovery_write(o.bucket,o.repair_endpoint_sha256,
  o.repair_recovery_scope_id,o.object_key,o.size_bytes,o.sha256) THEN
  RAISE EXCEPTION 'repair retry intent or exact scope refused';
 END IF;
 SELECT coalesce(max(attempt),1)+1 INTO next_attempt
 FROM repair_recovery_wire_retries WHERE intent_id=NEW.intent_id;
 IF next_attempt>3 OR NEW.attempt<>next_attempt THEN
  RAISE EXCEPTION 'repair retry attempt budget or sequence refused';
 END IF;
 NEW.started_at:=clock_timestamp();
 NEW.backend_pid:=pg_backend_pid();
 NEW.backend_start:=(SELECT backend_start FROM pg_stat_activity WHERE pid=pg_backend_pid());
 RETURN NEW;
END $$;
CREATE TRIGGER repair_recovery_retry_insert BEFORE INSERT ON repair_recovery_wire_retries
 FOR EACH ROW EXECUTE FUNCTION repair_recovery_retry_insert();
ALTER TABLE repair_recovery_wire_retries ENABLE ALWAYS TRIGGER repair_recovery_retry_insert;

CREATE FUNCTION repair_recovery_retry_immutable() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN RAISE EXCEPTION 'repair retry history is immutable'; END $$;
CREATE TRIGGER repair_recovery_retry_immutable BEFORE UPDATE OR DELETE ON repair_recovery_wire_retries
 FOR EACH ROW EXECUTE FUNCTION repair_recovery_retry_immutable();
CREATE TRIGGER repair_recovery_retry_no_truncate BEFORE TRUNCATE ON repair_recovery_wire_retries
 FOR EACH STATEMENT EXECUTE FUNCTION repair_recovery_retry_immutable();
ALTER TABLE repair_recovery_wire_retries ENABLE ALWAYS TRIGGER repair_recovery_retry_immutable;
ALTER TABLE repair_recovery_wire_retries ENABLE ALWAYS TRIGGER repair_recovery_retry_no_truncate;

-- Called as a separate auto-committed statement on the pinned session.
-- The ALWAYS insert guard independently checks all authority and ordering.
CREATE FUNCTION repair_recovery_mark_retry(op bigint,e text) RETURNS smallint LANGUAGE plpgsql AS $$
DECLARE n smallint;
BEGIN
 IF NOT repair_recovery_session_locked(op) THEN RAISE EXCEPTION 'repair recovery session lock absent'; END IF;
 INSERT INTO repair_recovery_wire_retries(intent_id,attempt,started_at,backend_pid,backend_start)
 SELECT o.id,coalesce((SELECT max(r.attempt) FROM repair_recovery_wire_retries r WHERE r.intent_id=o.id),1)+1,
  clock_timestamp(),pg_backend_pid(),(SELECT backend_start FROM pg_stat_activity WHERE pid=pg_backend_pid())
 FROM r2_retirement_writer_operations o
 WHERE o.id=op AND o.completed_at IS NULL AND o.repair_wire_started_at IS NOT NULL
  AND o.repair_endpoint_sha256=e
 RETURNING attempt INTO n;
 IF NOT FOUND THEN RAISE EXCEPTION 'repair retry marker refused'; END IF;
 RETURN n;
END $$;

-- Wire admission is still the same exact scope/fence/survivor check. Bind
-- the current pinned session to the latest committed attempt, not to a
-- previous stopped backend. An earlier request arriving late cannot
-- overwrite because every wire attempt is identical and create-only.
CREATE OR REPLACE FUNCTION repair_recovery_admit_wire(op bigint,e text) RETURNS void LANGUAGE plpgsql AS $$
DECLARE b text; k text;
BEGIN
 IF NOT repair_recovery_session_locked(op) THEN RAISE EXCEPTION 'repair recovery session lock absent'; END IF;
 PERFORM pg_advisory_xact_lock_shared(7343226011187);
 PERFORM pg_advisory_xact_lock_shared(7343226011230);
 PERFORM pg_advisory_xact_lock(repair_recovery_intent_lock(op));
 SELECT o.bucket,o.object_key INTO b,k FROM r2_retirement_writer_operations o
 LEFT JOIN LATERAL (SELECT r.backend_pid,r.backend_start
  FROM repair_recovery_wire_retries r WHERE r.intent_id=o.id ORDER BY r.attempt DESC LIMIT 1) r ON true
 WHERE o.id=op AND o.completed_at IS NULL AND o.repair_wire_started_at IS NOT NULL AND o.repair_endpoint_sha256=e
  AND coalesce(r.backend_pid,o.repair_wire_backend_pid)=pg_backend_pid()
  AND coalesce(r.backend_start,o.repair_wire_backend_start)=(SELECT backend_start FROM pg_stat_activity WHERE pid=pg_backend_pid())
  AND repair_recovery_write(o.bucket,e,o.repair_recovery_scope_id,o.object_key,o.size_bytes,o.sha256) FOR SHARE OF o;
 IF NOT FOUND THEN RAISE EXCEPTION 'repair recovery wire refused'; END IF;
 PERFORM storage_survivor_guard_r2_write(b,k);
END $$;
