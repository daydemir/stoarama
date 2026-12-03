-- Deniz-approved exact repaired-object recovery. The migration enables no
-- writes: the complete reviewed manifest must first be installed atomically.
SET LOCAL lock_timeout = '5s';

CREATE FUNCTION repair_recovery_manifest_pin() RETURNS text LANGUAGE sql IMMUTABLE AS $$
 SELECT '7b31227be66347e926ce3213c9c4d44b35cd6d803162330f6c10bd880d3496b0'::text
$$;

CREATE TABLE repair_recovery_scope (
 clip_id bigint PRIMARY KEY REFERENCES recording_clips(id) ON DELETE RESTRICT,
 bucket text NOT NULL CHECK(bucket='stoarama'),
 endpoint_sha256 text NOT NULL CHECK(endpoint_sha256 ~ '^[0-9a-f]{64}$'),
 original_key text NOT NULL UNIQUE CHECK(original_key<>'' AND original_key !~ E'[\\t\\r\\n]' AND NOT starts_with(original_key,'repaired/')),
 original_size bigint NOT NULL CHECK(original_size>0),
 original_sha256 text NOT NULL CHECK(original_sha256 ~ '^[0-9a-f]{64}$'),
 repaired_key text NOT NULL CHECK(repaired_key='repaired/'||original_key),
 repaired_size bigint NOT NULL CHECK(repaired_size>0 AND repaired_size<=5363466240),
 repaired_sha256 text NOT NULL CHECK(repaired_sha256 ~ '^[0-9a-f]{64}$'),
 kind text NOT NULL,
 new_repair_frames integer,
 new_repair_duration_us bigint,
 new_repair_parser_commit text,
 CHECK ((kind='historical_restore' AND new_repair_frames IS NULL AND new_repair_duration_us IS NULL AND new_repair_parser_commit IS NULL)
 OR (kind='new_repair' AND new_repair_frames IS NOT NULL AND new_repair_frames>0
 AND new_repair_duration_us IS NOT NULL AND new_repair_duration_us BETWEEN 1000000 AND 60000000
 AND new_repair_parser_commit IS NOT NULL AND new_repair_parser_commit ~ '^[0-9a-f]{40}$')),
 UNIQUE(bucket,repaired_key)
);

CREATE FUNCTION repair_recovery_scope_lock() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
 IF current_setting('transaction_isolation')<>'read committed' THEN RAISE EXCEPTION 'repair scope requires READ COMMITTED'; END IF;
 IF NOT pg_try_advisory_xact_lock(7343226011173) THEN RAISE EXCEPTION 'repair scope: apply busy'; END IF;
 IF NOT pg_try_advisory_xact_lock_shared(7343226011187) THEN RAISE EXCEPTION 'repair scope: fence busy'; END IF;
 IF NOT pg_try_advisory_xact_lock(7343226011103) THEN RAISE EXCEPTION 'repair scope: protection busy'; END IF;
 IF NOT pg_try_advisory_xact_lock(7343226011101) THEN RAISE EXCEPTION 'repair scope: protection busy'; END IF;
 IF NOT pg_try_advisory_xact_lock(7343226011220) THEN RAISE EXCEPTION 'repair scope: owner keep busy'; END IF;
 RETURN NULL;
END $$;
CREATE TRIGGER repair_recovery_scope_lock BEFORE INSERT ON repair_recovery_scope
 FOR EACH STATEMENT EXECUTE FUNCTION repair_recovery_scope_lock();
ALTER TABLE repair_recovery_scope ENABLE ALWAYS TRIGGER repair_recovery_scope_lock;

CREATE FUNCTION repair_recovery_scope_validate() RETURNS trigger LANGUAGE plpgsql AS $$
DECLARE n bigint; digest text;
BEGIN
 SELECT count(*),encode(sha256(convert_to(
  E'clip_id\toriginal_key\toriginal_size\toriginal_sha256\trepaired_key\trepaired_size\trepaired_sha256\tkind\tnew_repair_frames\tnew_repair_duration_us\tnew_repair_parser_commit\n'
  ||coalesce(string_agg(concat_ws(E'\t',clip_id,original_key,original_size,original_sha256,repaired_key,repaired_size,repaired_sha256,
   kind,coalesce(new_repair_frames::text,''),coalesce(new_repair_duration_us::text,''),coalesce(new_repair_parser_commit,''))||E'\n','' ORDER BY clip_id),''),'UTF8')),'hex')
 INTO n,digest FROM inserted_scope;
 IF n<>5037 OR digest<>repair_recovery_manifest_pin() THEN
  RAISE EXCEPTION 'repair recovery requires the exact full reviewed manifest';
 END IF;
 IF EXISTS (SELECT 1 FROM inserted_scope s LEFT JOIN recording_clips c ON c.id=s.clip_id
  WHERE c.id IS NULL OR c.bucket<>s.bucket OR c.object_key<>s.original_key OR c.size_bytes<>s.original_size
   OR c.sha256<>s.original_sha256 OR c.purged_at IS NOT NULL
   OR NOT EXISTS(SELECT 1 FROM r2_retirement_writer_fences f WHERE f.bucket=s.bucket AND f.endpoint_sha256=s.endpoint_sha256)
   OR collation_v2_recovery_retirement_pending(s.repaired_key)
   OR EXISTS(SELECT 1 FROM storage_survivor_reservations r WHERE r.store='r2' AND r.bucket=s.bucket AND r.location=s.repaired_key)) THEN
  RAISE EXCEPTION 'repair recovery scope original, fence or pending retirement mismatch';
 END IF;
 RETURN NULL;
END $$;
CREATE TRIGGER repair_recovery_scope_validate AFTER INSERT ON repair_recovery_scope
 REFERENCING NEW TABLE AS inserted_scope FOR EACH STATEMENT EXECUTE FUNCTION repair_recovery_scope_validate();
ALTER TABLE repair_recovery_scope ENABLE ALWAYS TRIGGER repair_recovery_scope_validate;

CREATE FUNCTION repair_recovery_immutable() RETURNS trigger LANGUAGE plpgsql AS $$ BEGIN
 RAISE EXCEPTION 'repair recovery approvals and closure are immutable';
END $$;
CREATE TRIGGER repair_recovery_scope_immutable BEFORE UPDATE OR DELETE ON repair_recovery_scope
 FOR EACH ROW EXECUTE FUNCTION repair_recovery_immutable();
CREATE TRIGGER repair_recovery_scope_no_truncate BEFORE TRUNCATE ON repair_recovery_scope
 FOR EACH STATEMENT EXECUTE FUNCTION repair_recovery_immutable();
ALTER TABLE repair_recovery_scope ENABLE ALWAYS TRIGGER repair_recovery_scope_immutable;
ALTER TABLE repair_recovery_scope ENABLE ALWAYS TRIGGER repair_recovery_scope_no_truncate;

-- Closure ends admission permanently; exact key holds remain forever.
CREATE TABLE repair_recovery_closed (singleton boolean PRIMARY KEY DEFAULT true CHECK(singleton), closed_at timestamptz NOT NULL DEFAULT clock_timestamp());
CREATE FUNCTION repair_recovery_close_guard() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
 IF current_setting('transaction_isolation')<>'read committed'
 OR NOT pg_try_advisory_xact_lock_shared(7343226011187)
 OR NOT pg_try_advisory_xact_lock(7343226011230)
 OR (SELECT count(*) FROM repair_recovery_scope)<>5037 THEN
  RAISE EXCEPTION 'repair recovery close refused; admission is active or scope absent';
 END IF;
 NEW.closed_at:=clock_timestamp();
 RETURN NEW;
END $$;
CREATE TRIGGER repair_recovery_close_guard BEFORE INSERT ON repair_recovery_closed
 FOR EACH ROW EXECUTE FUNCTION repair_recovery_close_guard();
CREATE TRIGGER repair_recovery_close_immutable BEFORE UPDATE OR DELETE ON repair_recovery_closed
 FOR EACH ROW EXECUTE FUNCTION repair_recovery_immutable();
CREATE TRIGGER repair_recovery_close_no_truncate BEFORE TRUNCATE ON repair_recovery_closed
 FOR EACH STATEMENT EXECUTE FUNCTION repair_recovery_immutable();
ALTER TABLE repair_recovery_closed ENABLE ALWAYS TRIGGER repair_recovery_close_guard;
ALTER TABLE repair_recovery_closed ENABLE ALWAYS TRIGGER repair_recovery_close_immutable;
ALTER TABLE repair_recovery_closed ENABLE ALWAYS TRIGGER repair_recovery_close_no_truncate;

CREATE OR REPLACE FUNCTION r2_owner_keep_held(p_bucket text,p_key text) RETURNS boolean LANGUAGE sql STABLE AS $$
 SELECT EXISTS(SELECT 1 FROM r2_owner_keep_prefixes k WHERE k.bucket=p_bucket AND starts_with(p_key,k.prefix))
 OR collation_v2_recovery_held(p_key)
 OR EXISTS(SELECT 1 FROM repair_recovery_scope s WHERE s.bucket=p_bucket AND s.repaired_key=p_key)
$$;

ALTER TABLE r2_retirement_writer_operations
 ADD COLUMN repair_recovery_scope_id bigint REFERENCES repair_recovery_scope(clip_id) ON DELETE RESTRICT,
 ADD COLUMN repair_endpoint_sha256 text CHECK(repair_endpoint_sha256 ~ '^[0-9a-f]{64}$'),
 ADD COLUMN repair_wire_started_at timestamptz,
 ADD COLUMN repair_wire_backend_pid integer,
 ADD COLUMN repair_wire_backend_start timestamptz,
 DROP CONSTRAINT r2_writer_operations_collation_recovery,
 ADD CONSTRAINT r2_writer_operations_scoped CHECK (
  (collation_recovery_hour_id IS NULL AND repair_recovery_scope_id IS NULL AND object_key IS NULL AND size_bytes IS NULL AND sha256 IS NULL AND repair_endpoint_sha256 IS NULL)
  OR (collation_recovery_hour_id IS NOT NULL AND repair_recovery_scope_id IS NULL AND object_key IS NOT NULL AND size_bytes IS NOT NULL AND sha256 IS NOT NULL AND repair_endpoint_sha256 IS NULL)
  OR (collation_recovery_hour_id IS NULL AND repair_recovery_scope_id IS NOT NULL AND object_key IS NOT NULL AND size_bytes IS NOT NULL AND sha256 IS NOT NULL AND repair_endpoint_sha256 IS NOT NULL)),
 ADD CONSTRAINT r2_writer_operations_repair_marker CHECK (
  (repair_wire_started_at IS NULL AND repair_wire_backend_pid IS NULL AND repair_wire_backend_start IS NULL)
  OR (repair_recovery_scope_id IS NOT NULL AND repair_wire_started_at IS NOT NULL AND repair_wire_backend_pid IS NOT NULL AND repair_wire_backend_start IS NOT NULL));
CREATE UNIQUE INDEX r2_writer_operations_repair_open ON r2_retirement_writer_operations(repair_recovery_scope_id)
 WHERE repair_recovery_scope_id IS NOT NULL AND completed_at IS NULL;

-- Per-intent session lock, held across the committed marker and request.
CREATE FUNCTION repair_recovery_intent_lock(op bigint) RETURNS bigint LANGUAGE sql IMMUTABLE AS $$
 SELECT hashtextextended('repair-recovery-intent:'||op::text,0)
$$;
CREATE FUNCTION repair_recovery_write(b text,e text,sid bigint,k text,n bigint,h text) RETURNS boolean LANGUAGE sql STABLE AS $$
 SELECT NOT EXISTS(SELECT 1 FROM repair_recovery_closed)
 AND EXISTS(SELECT 1 FROM repair_recovery_scope s JOIN recording_clips c ON c.id=s.clip_id
  JOIN r2_retirement_writer_fences f ON f.bucket=s.bucket AND f.endpoint_sha256=s.endpoint_sha256
  WHERE s.clip_id=sid AND s.bucket=b AND s.endpoint_sha256=e AND s.repaired_key=k AND s.repaired_size=n AND s.repaired_sha256=h
   AND c.bucket=s.bucket AND c.object_key=s.original_key AND c.size_bytes=s.original_size AND c.sha256=s.original_sha256 AND c.purged_at IS NULL)
 AND NOT collation_v2_recovery_retirement_pending(k)
$$;
-- Preserve the ordinary and collation insert trigger's prior behaviour,
-- including historical fixture/replication paths; enforce only the new
-- repair exception under a separate ALWAYS trigger.
CREATE OR REPLACE FUNCTION r2_retirement_guard_writer_operation() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
 IF NEW.repair_recovery_scope_id IS NOT NULL THEN RETURN NEW; END IF;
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
CREATE FUNCTION repair_recovery_intent_insert() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
 IF NEW.repair_recovery_scope_id IS NULL THEN RETURN NEW; END IF;
 PERFORM pg_advisory_xact_lock_shared(7343226011187);
 PERFORM pg_advisory_xact_lock_shared(7343226011230);
 IF current_setting('transaction_isolation')<>'read committed' OR NEW.completed_at IS NOT NULL OR NEW.repair_wire_started_at IS NOT NULL
  OR NOT repair_recovery_write(NEW.bucket,NEW.repair_endpoint_sha256,NEW.repair_recovery_scope_id,NEW.object_key,NEW.size_bytes,NEW.sha256) THEN
  RAISE EXCEPTION 'exact repair recovery intent refused';
 END IF;
 PERFORM storage_survivor_guard_r2_write(NEW.bucket,NEW.object_key);
 RETURN NEW;
END $$;
CREATE TRIGGER repair_recovery_intent_insert BEFORE INSERT ON r2_retirement_writer_operations
 FOR EACH ROW EXECUTE FUNCTION repair_recovery_intent_insert();
ALTER TABLE r2_retirement_writer_operations ENABLE ALWAYS TRIGGER repair_recovery_intent_insert;

CREATE FUNCTION repair_recovery_intent_guard() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
 IF TG_OP='TRUNCATE' THEN
  IF current_setting('transaction_isolation')<>'read committed' THEN RAISE EXCEPTION 'repair history truncate requires READ COMMITTED'; END IF;
  IF EXISTS(SELECT 1 FROM r2_retirement_writer_operations WHERE repair_recovery_scope_id IS NOT NULL) THEN
   RAISE EXCEPTION 'repair recovery intent history is immutable';
  END IF;
  RETURN NULL;
 END IF;
 IF TG_OP='DELETE' THEN
  IF OLD.repair_recovery_scope_id IS NOT NULL THEN RAISE EXCEPTION 'repair recovery intent history is immutable'; END IF;
  RETURN OLD;
 END IF;
 IF OLD.repair_recovery_scope_id IS NULL AND NEW.repair_recovery_scope_id IS NULL THEN RETURN NEW; END IF;
 IF current_setting('transaction_isolation')<>'read committed' OR NOT repair_recovery_session_locked(OLD.id) THEN RAISE EXCEPTION 'repair intent update requires its pinned READ COMMITTED session'; END IF;
 IF NOT pg_try_advisory_xact_lock(repair_recovery_intent_lock(OLD.id)) THEN RAISE EXCEPTION 'repair intent is in flight'; END IF;
 IF OLD.repair_recovery_scope_id IS NULL OR NEW.repair_recovery_scope_id IS NULL OR OLD.completed_at IS NOT NULL
 OR (to_jsonb(NEW)-ARRAY['completed_at','repair_wire_started_at','repair_wire_backend_pid','repair_wire_backend_start'])<>
    (to_jsonb(OLD)-ARRAY['completed_at','repair_wire_started_at','repair_wire_backend_pid','repair_wire_backend_start']) THEN
  RAISE EXCEPTION 'repair recovery intent identity is immutable';
 END IF;
 IF NEW.completed_at IS NOT NULL AND NEW.completed_at>=OLD.started_at
 AND NEW.repair_wire_started_at IS NOT DISTINCT FROM OLD.repair_wire_started_at
 AND NEW.repair_wire_backend_pid IS NOT DISTINCT FROM OLD.repair_wire_backend_pid
 AND NEW.repair_wire_backend_start IS NOT DISTINCT FROM OLD.repair_wire_backend_start THEN RETURN NEW; END IF;
 IF OLD.repair_wire_started_at IS NULL AND NEW.completed_at IS NULL AND NEW.repair_wire_started_at IS NOT NULL
 AND NEW.repair_wire_backend_pid=pg_backend_pid()
 AND NEW.repair_wire_backend_start=(SELECT backend_start FROM pg_stat_activity WHERE pid=pg_backend_pid()) THEN RETURN NEW; END IF;
 RAISE EXCEPTION 'repair recovery intent may only mark one wire attempt or complete once';
END $$;
CREATE TRIGGER repair_recovery_intent_guard BEFORE UPDATE OR DELETE ON r2_retirement_writer_operations
 FOR EACH ROW EXECUTE FUNCTION repair_recovery_intent_guard();
CREATE TRIGGER repair_recovery_intent_no_truncate BEFORE TRUNCATE ON r2_retirement_writer_operations
 FOR EACH STATEMENT EXECUTE FUNCTION repair_recovery_intent_guard();
ALTER TABLE r2_retirement_writer_operations ENABLE ALWAYS TRIGGER repair_recovery_intent_guard;
ALTER TABLE r2_retirement_writer_operations ENABLE ALWAYS TRIGGER repair_recovery_intent_no_truncate;

-- Fail closed if a caller did not establish the pinned session locks before
-- the marker or wire transaction. Both calls must run on that same backend.
CREATE FUNCTION repair_recovery_advisory_held(k bigint,m text) RETURNS boolean LANGUAGE sql STABLE AS $$
 SELECT EXISTS(SELECT 1 FROM pg_locks l WHERE l.locktype='advisory' AND l.pid=pg_backend_pid()
 AND l.granted AND l.mode=m AND l.objsubid=1
 AND l.classid::bigint=((k>>32)&4294967295) AND l.objid::bigint=(k&4294967295))
$$;
CREATE FUNCTION repair_recovery_session_locked(op bigint) RETURNS boolean LANGUAGE sql STABLE AS $$
 SELECT repair_recovery_advisory_held(7343226011187,'ShareLock')
 AND repair_recovery_advisory_held(7343226011230,'ShareLock')
 AND repair_recovery_advisory_held(repair_recovery_intent_lock(op),'ExclusiveLock')
$$;
CREATE FUNCTION repair_recovery_mark_wire(op bigint,e text) RETURNS void LANGUAGE plpgsql AS $$
BEGIN
 IF NOT repair_recovery_session_locked(op) THEN RAISE EXCEPTION 'repair recovery session lock absent'; END IF;
 PERFORM pg_advisory_xact_lock_shared(7343226011187);
 PERFORM pg_advisory_xact_lock_shared(7343226011230);
 PERFORM pg_advisory_xact_lock(repair_recovery_intent_lock(op));
 UPDATE r2_retirement_writer_operations o SET repair_wire_started_at=clock_timestamp(),
 repair_wire_backend_pid=pg_backend_pid(),repair_wire_backend_start=(SELECT backend_start FROM pg_stat_activity WHERE pid=pg_backend_pid())
 WHERE o.id=op AND o.completed_at IS NULL AND o.repair_wire_started_at IS NULL AND o.repair_endpoint_sha256=e
 AND repair_recovery_write(o.bucket,e,o.repair_recovery_scope_id,o.object_key,o.size_bytes,o.sha256);
 IF NOT FOUND THEN RAISE EXCEPTION 'repair recovery marker refused'; END IF;
END $$;

CREATE FUNCTION repair_recovery_admit_wire(op bigint,e text) RETURNS void LANGUAGE plpgsql AS $$
DECLARE b text; k text;
BEGIN
 IF NOT repair_recovery_session_locked(op) THEN RAISE EXCEPTION 'repair recovery session lock absent'; END IF;
 PERFORM pg_advisory_xact_lock_shared(7343226011187);
 PERFORM pg_advisory_xact_lock_shared(7343226011230);
 PERFORM pg_advisory_xact_lock(repair_recovery_intent_lock(op));
 SELECT o.bucket,o.object_key INTO b,k FROM r2_retirement_writer_operations o
 WHERE o.id=op AND o.completed_at IS NULL AND o.repair_wire_started_at IS NOT NULL AND o.repair_endpoint_sha256=e
 AND o.repair_wire_backend_pid=pg_backend_pid()
 AND o.repair_wire_backend_start=(SELECT backend_start FROM pg_stat_activity WHERE pid=pg_backend_pid())
 AND repair_recovery_write(o.bucket,e,o.repair_recovery_scope_id,o.object_key,o.size_bytes,o.sha256) FOR SHARE OF o;
 IF NOT FOUND THEN RAISE EXCEPTION 'repair recovery wire refused'; END IF;
 PERFORM storage_survivor_guard_r2_write(b,k);
END $$;

-- Existing generic fence transition stays unchanged. Separate ALWAYS
-- guards prevent any fence mutation while repair admission is open, or an
-- unresolved repair intent exists. The fence remains immutable in replica
-- mode after a scope has been installed.
CREATE FUNCTION repair_recovery_fence_release_guard() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
 IF current_setting('transaction_isolation')<>'read committed' THEN RAISE EXCEPTION 'repair fence transition requires READ COMMITTED'; END IF;
 IF NOT pg_try_advisory_xact_lock(7343226011187) THEN RAISE EXCEPTION 'R2 writer admission busy'; END IF;
 IF EXISTS(SELECT 1 FROM r2_retirement_writer_operations WHERE repair_recovery_scope_id IS NOT NULL AND completed_at IS NULL)
 OR (EXISTS(SELECT 1 FROM repair_recovery_scope) AND NOT EXISTS(SELECT 1 FROM repair_recovery_closed)) THEN
  RAISE EXCEPTION 'active repair admission or unresolved repair intent prevents writer fence release';
 END IF;
 IF TG_OP='UPDATE' THEN
  IF EXISTS(SELECT 1 FROM repair_recovery_scope) THEN RAISE EXCEPTION 'repair-bound writer fence is immutable'; END IF;
  RETURN NEW;
 END IF;
 IF TG_OP='DELETE' THEN RETURN OLD; END IF;
 RETURN NULL;
END $$;
CREATE TRIGGER repair_recovery_fence_no_delete BEFORE UPDATE OR DELETE ON r2_retirement_writer_fences
 FOR EACH ROW EXECUTE FUNCTION repair_recovery_fence_release_guard();
CREATE TRIGGER repair_recovery_fence_no_truncate BEFORE TRUNCATE ON r2_retirement_writer_fences
 FOR EACH STATEMENT EXECUTE FUNCTION repair_recovery_fence_release_guard();
ALTER TABLE r2_retirement_writer_fences ENABLE ALWAYS TRIGGER repair_recovery_fence_no_delete;
ALTER TABLE r2_retirement_writer_fences ENABLE ALWAYS TRIGGER repair_recovery_fence_no_truncate;
