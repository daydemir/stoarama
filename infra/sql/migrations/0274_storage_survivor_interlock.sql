-- Restrictive protection only. No reservation is inserted by this migration,
-- and no reservation is evidence that a wire operation is safe. The existing
-- store-specific writer fences must already be active before a copy is held.
-- The direct batch-prune wire path, external capabilities and NAS filesystem
-- writers still require independent coverage/drain proof before activation.
CREATE TABLE storage_survivor_reservations (
 id bigserial PRIMARY KEY,
 store text NOT NULL CHECK(store IN ('r2','nas')),
 bucket text,
 endpoint_sha256 text,
 connection_id bigint,
 location text NOT NULL CHECK(location<>'' AND location=btrim(location)
   AND left(location,1)<>'/' AND location !~ '(^|/)\.\.?(/|$)' AND position('//' in location)=0
   AND position(chr(92) in location)=0 AND location !~ '[[:cntrl:]]'),
 source_kind text NOT NULL CHECK(source_kind IN ('raw','collated','joined')),
 source_id bigint NOT NULL CHECK(source_id>0),
 size_bytes bigint NOT NULL CHECK(size_bytes>0),
 sha256 text NOT NULL CHECK(sha256 ~ '^[a-f0-9]{64}$'),
 etag text,
 manifest_sha256 text NOT NULL CHECK(manifest_sha256 ~ '^[a-f0-9]{64}$'),
 created_at timestamptz NOT NULL DEFAULT clock_timestamp(),
 CHECK((store='r2' AND bucket IS NOT NULL AND btrim(bucket)<>''
   AND endpoint_sha256 IS NOT NULL AND endpoint_sha256 ~ '^[a-f0-9]{64}$'
   AND etag IS NOT NULL AND etag<>'' AND connection_id IS NULL
   AND location NOT LIKE 'stitch-staging/%')
 OR (store='nas' AND connection_id IS NOT NULL AND connection_id=13
   AND bucket IS NULL AND endpoint_sha256 IS NULL AND etag IS NULL))
);
CREATE UNIQUE INDEX storage_survivor_r2_identity ON storage_survivor_reservations(bucket,location) WHERE store='r2';
CREATE UNIQUE INDEX storage_survivor_nas_identity ON storage_survivor_reservations(connection_id,location) WHERE store='nas';

-- Old day attempts cannot be assumed reconciled from a state word or from
-- arbitrary JSON. Mirror the stored receipt's API count/refusal contract;
-- this is only a database-history check, not a new physical verification.
CREATE FUNCTION storage_survivor_day_receipt_valid(e jsonb) RETURNS boolean LANGUAGE sql IMMUTABLE AS $$
 SELECT coalesce(CASE WHEN jsonb_typeof(e)='object'
  AND jsonb_typeof(e->'refusal')='string' AND octet_length(e->>'refusal')<=500
  AND jsonb_typeof(e->'client_version')='string' AND e->>'client_version'<>''
  AND NOT EXISTS(SELECT 1 FROM unnest(ARRAY['media_files','media_bytes','sidecar_files','sidecar_bytes','remaining_files']) AS x(k)
    WHERE jsonb_typeof(e->k) IS DISTINCT FROM 'number' OR coalesce(e->>k,'') !~ '^(0|[1-9][0-9]*)$')
 THEN (e->>'media_files')::numeric<=1048576 AND (e->>'sidecar_files')::numeric<=1048576
  AND (e->>'media_bytes')::numeric<=9223372036854775807 AND (e->>'sidecar_bytes')::numeric<=9223372036854775807
  AND (e->>'remaining_files')::numeric<=9223372036854775807
  AND CASE e->>'outcome'
   WHEN 'deleted' THEN (e->>'remaining_files')::numeric=0 AND e->>'refusal'=''
   WHEN 'partial' THEN (e->>'remaining_files')::numeric>0
   WHEN 'refused' THEN (e->>'media_files')::numeric=0 AND (e->>'sidecar_files')::numeric=0 AND e->>'refusal'<>''
   ELSE false END
 ELSE false END,false);
$$;

-- There is deliberately no time-based release or settlement endpoint. A
-- failed or ambiguous operation, expired capability or process exit cannot
-- release the survivor. Reconciliation is a separate reviewed change.
CREATE FUNCTION guard_storage_survivor_reservation() RETURNS trigger LANGUAGE plpgsql AS $$
DECLARE maintenance_active boolean;
BEGIN
 IF TG_OP<>'INSERT' THEN RAISE EXCEPTION 'survivor protection requires explicit reconciliation'; END IF;
 IF current_setting('transaction_isolation')<>'read committed' THEN
  RAISE EXCEPTION 'survivor protection admission requires READ COMMITTED' USING ERRCODE='55000';
 END IF;
 NEW.created_at:=clock_timestamp();
 IF NEW.store='r2' THEN
  -- Same fence transition lock as 0187 and same key lock as 0223/0225.
  -- A previously admitted ledger writer must finish before admission can
  -- see its durable intent; a later one must observe the committed hold.
  IF NOT pg_try_advisory_xact_lock(7343226011187) OR
     NOT pg_try_advisory_xact_lock(nas_stitch_r2_hold_lock(NEW.bucket,NEW.location)) THEN
   RAISE EXCEPTION 'survivor protection admission is busy' USING ERRCODE='55P03';
  END IF;
  IF NOT r2_retirement_writes_blocked(NEW.bucket,NEW.endpoint_sha256) THEN
   RAISE EXCEPTION 'R2 database writer fence has not drained';
  END IF;
  IF EXISTS(SELECT 1 FROM r2_retirement_reservations x WHERE (x.bucket,x.object_key)=(NEW.bucket,NEW.location))
   OR EXISTS(SELECT 1 FROM r2_object_retirements x WHERE (x.bucket,x.object_key)=(NEW.bucket,NEW.location))
   OR EXISTS(SELECT 1 FROM r2_inverse_intents x WHERE (x.bucket,x.object_key)=(NEW.bucket,NEW.location))
   OR EXISTS(SELECT 1 FROM r2_keep28_intents x WHERE (x.bucket,x.object_key)=(NEW.bucket,NEW.location))
   OR EXISTS(SELECT 1 FROM r2_nonraw_intents x WHERE (x.bucket,x.object_key)=(NEW.bucket,NEW.location)) THEN
   RAISE EXCEPTION 'survivor protection conflicts with R2 retirement history';
  END IF;
 ELSE
  -- Existing receipt writers take the public fence exclusively before plan
  -- and item locks. A contradictory receipt may invalidate an earlier keep;
  -- do not observe the old MVCC state while such a receipt is in flight.
  IF NOT pg_try_advisory_xact_lock_shared(7343226011101) THEN
   RAISE EXCEPTION 'NAS cleanup receipt admission is busy' USING ERRCODE='55P03';
  END IF;
  -- Existing singleton row is locked by cleanup permit and media publication
  -- admission. Do not admit on a stale maintenance flag or a busy operation.
  SELECT active INTO maintenance_active FROM nas_cleanup_maintenance WHERE singleton FOR UPDATE NOWAIT;
  IF maintenance_active IS DISTINCT FROM true THEN
   RAISE EXCEPTION 'NAS maintenance fence is not active';
  END IF;
  -- An old permit can still run even after its expiry or plan retirement. A
  -- missing exact receipt is not drainage. Conservatively exclude the entire
  -- NAS while any such permit remains unresolved.
  IF EXISTS(SELECT 1 FROM nas_cleanup_items i JOIN nas_cleanup_plans p ON p.id=i.plan_id
    WHERE (i.delete_ever_issued OR i.permit_expires_at IS NOT NULL
      OR i.state IN ('delete_issued','deleted','media_deleted_sidecar_failed')
      OR i.outcome ? 'unlink_attempted' OR i.outcome ? 'refusal_protocol' OR i.outcome ? 'proof_sha256'
      OR i.outcome->>'outcome' IN ('deleted','media_deleted_sidecar_failed')) AND NOT coalesce(
      i.delete_ever_issued AND i.attempt>0 AND jsonb_typeof(i.outcome->'attempt')='number'
      AND i.outcome->>'attempt'=i.attempt::text
      AND i.proof_sha256 ~ '^[a-f0-9]{64}$' AND i.outcome->>'proof_sha256'=i.proof_sha256
      AND i.outcome->>'plan_sha256'=p.plan_sha256
      AND ((i.state='deleted' AND i.outcome->>'outcome'='deleted'
        AND coalesce(i.outcome->>'refusal_reason','')=''
        AND (i.outcome->'unlink_attempted' IS NULL OR i.outcome->'unlink_attempted'='true'::jsonb))
       -- Match the existing cleanupReceiptState protocol-1 certified
       -- pre-unlink refusal, not a legacy or replayed observation.
       OR (i.state='keep' AND i.outcome->>'outcome'='unverified'
        AND i.outcome->'refusal_protocol'='1'::jsonb AND i.outcome->'unlink_attempted'='false'::jsonb
        AND i.outcome->>'refusal_reason' IN ('deadline_exceeded','proof_mismatch','permit_expired','execution_disabled','local_guard','pre_unlink_failure'))),false))
   OR EXISTS(SELECT 1 FROM nas_cleanup_plans p CROSS JOIN LATERAL (
     SELECT count(*) AS n,coalesce(max(i.ordinal),0) AS last FROM nas_cleanup_items i WHERE i.plan_id=p.id) x
     WHERE jsonb_array_length(p.manifest)<>x.n OR x.last<>x.n)
   OR EXISTS(SELECT 1 FROM nas_cleanup_day_plans p CROSS JOIN LATERAL (
     SELECT count(*) AS n,coalesce(max(u.ordinal),0) AS last FROM nas_cleanup_day_units u WHERE u.plan_id=p.id) x
     WHERE p.units<>x.n OR x.last<>x.n)
   OR EXISTS(SELECT 1 FROM nas_cleanup_day_units u WHERE
     (u.attempt=0 AND (u.permit_token_sha256 IS NOT NULL OR u.permit_expires_at IS NOT NULL OR jsonb_array_length(u.receipts)<>0))
     OR (u.attempt>0 AND (u.permit_token_sha256 IS NULL OR u.permit_expires_at IS NOT NULL OR u.state='permitted'
      OR jsonb_array_length(u.receipts)<>u.attempt
      OR EXISTS(SELECT 1 FROM jsonb_array_elements(u.receipts) WITH ORDINALITY x(e,n) WHERE
        jsonb_typeof(e->'attempt') IS DISTINCT FROM 'number' OR e->>'attempt' IS DISTINCT FROM n::text
        OR NOT storage_survivor_day_receipt_valid(e)
        OR (n<u.attempt AND e->>'outcome'<>'partial')
        OR (n=u.attempt AND NOT coalesce(CASE e->>'outcome'
         WHEN 'deleted' THEN u.state='deleted' WHEN 'refused' THEN u.state='client_refused'
         WHEN 'partial' THEN u.state IN ('pending','retired') ELSE false END,false)))))) THEN
   RAISE EXCEPTION 'NAS deletion authority has not reconciled';
  END IF;
 END IF;
 RETURN NEW;
END $$;
CREATE TRIGGER storage_survivor_reservation_guard BEFORE INSERT OR UPDATE OR DELETE ON storage_survivor_reservations
 FOR EACH ROW EXECUTE FUNCTION guard_storage_survivor_reservation();
CREATE TRIGGER storage_survivor_reservation_no_truncate BEFORE TRUNCATE ON storage_survivor_reservations
 FOR EACH STATEMENT EXECUTE FUNCTION guard_storage_survivor_reservation();

-- Extend, rather than duplicate, the 0223/0225 guard attached to eight actual
-- R2 ledger tables. No lock or trigger is added to ordinary catalog updates.
CREATE OR REPLACE FUNCTION guard_r2_retirement_stitch_input() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
 IF current_setting('transaction_isolation')<>'read committed' THEN
  RAISE EXCEPTION 'R2 retirement ledger requires READ COMMITTED' USING ERRCODE='55000';
 END IF;
 IF NOT pg_try_advisory_xact_lock_shared(nas_stitch_r2_hold_lock(NEW.bucket,NEW.object_key)) THEN
  RAISE EXCEPTION 'stitch input hold admission is busy' USING ERRCODE='55P03';
 END IF;
 IF EXISTS(SELECT 1 FROM nas_stitch_r2_input_holds h
  WHERE h.bucket=NEW.bucket AND h.object_key=NEW.object_key AND h.released_at IS NULL) THEN
  RAISE EXCEPTION 'active R2 stitch input hold' USING ERRCODE='55000';
 END IF;
 IF EXISTS(SELECT 1 FROM storage_survivor_reservations h
  WHERE h.store='r2' AND h.bucket=NEW.bucket AND h.location=NEW.object_key) THEN
  RAISE EXCEPTION 'active R2 survivor protection' USING ERRCODE='55000';
 END IF;
 RETURN NEW;
END $$;

-- Prevent disabling the already-active replacement/admission fences while
-- their protected copy is needed. The R2 function preserves 0187 semantics.
CREATE OR REPLACE FUNCTION r2_retirement_guard_fence() RETURNS trigger LANGUAGE plpgsql AS $$ BEGIN
 IF NOT pg_try_advisory_xact_lock(7343226011187) THEN
  RAISE EXCEPTION 'R2 wire writes or admissions still in flight';
 END IF;
 IF NOT pg_try_advisory_xact_lock(7343226011173) THEN
  RAISE EXCEPTION 'R2 retirement apply is active';
 END IF;
 IF TG_OP='INSERT' AND EXISTS(SELECT 1 FROM r2_retirement_writer_operations WHERE completed_at IS NULL) THEN
  RAISE EXCEPTION 'R2 durable wire intents have not drained';
 END IF;
 IF TG_OP='UPDATE' THEN RAISE EXCEPTION 'R2 writer fence is immutable'; END IF;
 IF TG_OP='DELETE' THEN
  IF current_setting('transaction_isolation')<>'read committed' OR EXISTS(
   SELECT 1 FROM storage_survivor_reservations WHERE store='r2') THEN
   RAISE EXCEPTION 'R2 survivor protection prevents writer fence release';
  END IF;
  RETURN OLD;
 END IF;
 NEW.activated_at:=clock_timestamp();
 NEW.drain_not_before:=NEW.activated_at+interval '7 days 2 minutes';
 RETURN NEW;
END $$;

CREATE FUNCTION guard_nas_survivor_maintenance() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
 IF TG_OP IN ('DELETE','TRUNCATE') OR (OLD.active AND NOT NEW.active) THEN
  IF current_setting('transaction_isolation')<>'read committed' OR EXISTS(
   SELECT 1 FROM storage_survivor_reservations WHERE store='nas') THEN
   RAISE EXCEPTION 'NAS survivor protection prevents maintenance fence release';
  END IF;
 END IF;
 IF TG_OP='DELETE' THEN RETURN OLD; END IF;
 IF TG_OP='TRUNCATE' THEN RETURN NULL; END IF;
 RETURN NEW;
END $$;
CREATE TRIGGER nas_survivor_maintenance_guard BEFORE UPDATE OF active OR DELETE ON nas_cleanup_maintenance
 FOR EACH ROW EXECUTE FUNCTION guard_nas_survivor_maintenance();
CREATE TRIGGER nas_survivor_maintenance_no_truncate BEFORE TRUNCATE ON nas_cleanup_maintenance
 FOR EACH STATEMENT EXECUTE FUNCTION guard_nas_survivor_maintenance();

-- Older binaries may try to mint authority despite the maintenance gate.
-- Interlock only issuance, not reads, dry runs, receipt reconciliation, or
-- catalog updates. The singleton lock also serializes with hold admission.
CREATE FUNCTION guard_nas_survivor_permit() RETURNS trigger LANGUAGE plpgsql AS $$
DECLARE issuing boolean; maintenance_active boolean;
BEGIN
 IF TG_TABLE_NAME='nas_cleanup_items' THEN
  IF NOT NEW.delete_ever_issued AND (
    (NEW.state='delete_issued' AND (TG_OP='INSERT' OR OLD.state IS DISTINCT FROM NEW.state
     OR OLD.attempt IS DISTINCT FROM NEW.attempt OR OLD.permit_expires_at IS DISTINCT FROM NEW.permit_expires_at))
    OR (NEW.permit_expires_at IS NOT NULL AND (TG_OP='INSERT' OR OLD.permit_expires_at IS DISTINCT FROM NEW.permit_expires_at))) THEN
   RAISE EXCEPTION 'NAS file permit authority contradicts durable issuance flag';
  END IF;
  issuing:=(NEW.delete_ever_issued AND (TG_OP='INSERT' OR NOT OLD.delete_ever_issued))
   OR (NEW.state='delete_issued' AND (TG_OP='INSERT' OR OLD.state IS DISTINCT FROM NEW.state
    OR OLD.attempt IS DISTINCT FROM NEW.attempt OR OLD.permit_expires_at IS DISTINCT FROM NEW.permit_expires_at));
 ELSE
  issuing:=NEW.state='permitted' AND (TG_OP='INSERT' OR OLD.state IS DISTINCT FROM NEW.state
    OR OLD.attempt IS DISTINCT FROM NEW.attempt OR OLD.permit_token_sha256 IS DISTINCT FROM NEW.permit_token_sha256
    OR OLD.permit_expires_at IS DISTINCT FROM NEW.permit_expires_at);
 END IF;
 IF NOT issuing THEN RETURN NEW; END IF;
 IF current_setting('transaction_isolation')<>'read committed' THEN
  RAISE EXCEPTION 'NAS survivor permit admission requires READ COMMITTED';
 END IF;
 SELECT active INTO maintenance_active FROM nas_cleanup_maintenance WHERE singleton FOR SHARE NOWAIT;
 IF maintenance_active IS DISTINCT FROM false OR EXISTS(
   SELECT 1 FROM storage_survivor_reservations WHERE store='nas') THEN
  RAISE EXCEPTION 'NAS survivor protection or maintenance forbids new permit';
 END IF;
 RETURN NEW;
END $$;
CREATE TRIGGER nas_survivor_file_permit_guard BEFORE INSERT OR UPDATE OF delete_ever_issued,state,attempt,permit_expires_at ON nas_cleanup_items
 FOR EACH ROW EXECUTE FUNCTION guard_nas_survivor_permit();
CREATE TRIGGER nas_survivor_day_permit_guard BEFORE INSERT OR UPDATE OF state,attempt,permit_token_sha256,permit_expires_at ON nas_cleanup_day_units
 FOR EACH ROW EXECUTE FUNCTION guard_nas_survivor_permit();

-- The existing row guards preserve plan/unit/item history. TRUNCATE would
-- bypass row triggers, including CASCADE from a parent; keep that history.
CREATE TRIGGER nas_survivor_file_plan_no_truncate BEFORE TRUNCATE ON nas_cleanup_plans
 FOR EACH STATEMENT EXECUTE FUNCTION guard_nas_cleanup_audit();
CREATE TRIGGER nas_survivor_file_item_no_truncate BEFORE TRUNCATE ON nas_cleanup_items
 FOR EACH STATEMENT EXECUTE FUNCTION guard_nas_cleanup_audit();
CREATE TRIGGER nas_survivor_day_plan_no_truncate BEFORE TRUNCATE ON nas_cleanup_day_plans
 FOR EACH STATEMENT EXECUTE FUNCTION guard_nas_cleanup_audit();
CREATE TRIGGER nas_survivor_day_unit_no_truncate BEFORE TRUNCATE ON nas_cleanup_day_units
 FOR EACH STATEMENT EXECUTE FUNCTION guard_nas_cleanup_audit();
