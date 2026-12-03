-- An exact, unambiguous partial is terminal. Its survivors are admitted afresh.
-- Receipt accounting is scoped to NAS day cleanup: it is NOT R2-retirement evidence.
ALTER TABLE nas_cleanup_day_units DROP CONSTRAINT nas_cleanup_day_units_state_check,
 ADD CONSTRAINT nas_cleanup_day_units_state_check CHECK(state IN ('pending','permitted','deleted','refused','client_refused','retired','accounted')),
 ADD COLUMN permit_entries jsonb CHECK(permit_entries IS NULL OR (jsonb_typeof(permit_entries)='array' AND jsonb_array_length(permit_entries)>0)),
 ADD CONSTRAINT nas_cleanup_day_accounted_receipt CHECK(state<>'accounted' OR (permit_entries IS NOT NULL AND jsonb_array_length(receipts)>0));

CREATE TABLE nas_cleanup_day_removals (
 unit_id bigint NOT NULL REFERENCES nas_cleanup_day_units(id),
 attempt integer NOT NULL CHECK(attempt>0),
 connection_id bigint NOT NULL REFERENCES connections(id),
 relative_path text NOT NULL CHECK(relative_path<>'' AND left(relative_path,1)<>'/' AND octet_length(relative_path)<=2048),
 size_bytes bigint NOT NULL CHECK(size_bytes>=0),
 sidecar boolean NOT NULL,
 removed_at timestamptz NOT NULL DEFAULT clock_timestamp(),
 PRIMARY KEY(unit_id,attempt,relative_path)
);
CREATE FUNCTION guard_nas_cleanup_day_removal() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
 IF TG_OP<>'INSERT' THEN
  RAISE EXCEPTION 'NAS day removal proof is append-only and bound to the current permit';
 END IF;
 -- Serialize even independent SQL inserts with the terminal unit transition;
 -- no extra proof row can arrive after the exact accounted receipt commits.
 PERFORM 1 FROM nas_cleanup_day_units u JOIN nas_cleanup_day_plans p ON p.id=u.plan_id
 WHERE u.id=NEW.unit_id AND u.attempt=NEW.attempt AND u.state='permitted' AND p.connection_id=NEW.connection_id
   AND u.permit_entries IS NOT NULL FOR UPDATE OF u;
 IF NOT FOUND THEN
  RAISE EXCEPTION 'NAS day removal proof is append-only and bound to the current permit';
 END IF;
 RETURN NEW;
END $$;
CREATE TRIGGER nas_cleanup_day_removal_identity BEFORE INSERT OR UPDATE OR DELETE ON nas_cleanup_day_removals
 FOR EACH ROW EXECUTE FUNCTION guard_nas_cleanup_day_removal();
CREATE TRIGGER nas_cleanup_day_removals_no_truncate BEFORE TRUNCATE ON nas_cleanup_day_removals
 FOR EACH STATEMENT EXECUTE FUNCTION guard_nas_cleanup_day_removal();
CREATE INDEX nas_cleanup_day_removals_path ON nas_cleanup_day_removals(connection_id,relative_path,size_bytes,removed_at DESC);
CREATE FUNCTION nas_cleanup_day_receipted_absent(cid bigint,p text,n bigint,present_at timestamptz)
 RETURNS boolean LANGUAGE sql STABLE AS $$
 SELECT EXISTS(SELECT 1 FROM nas_cleanup_day_removals r
 JOIN nas_cleanup_day_units u ON u.id=r.unit_id AND u.attempt=r.attempt AND u.state='accounted'
 WHERE r.connection_id=cid AND r.relative_path=p AND r.size_bytes=n
   AND r.removed_at>=coalesce(present_at,'-infinity'::timestamptz))
$$;

-- One exact partition validator serves receipt admission and the survivor
-- history fence. The latter must not trust an accounted state word alone.
CREATE FUNCTION nas_cleanup_day_exact_entry_valid(e jsonb) RETURNS boolean LANGUAGE sql IMMUTABLE AS $$
 SELECT coalesce(CASE WHEN jsonb_typeof(e)='object'
   AND e ?& ARRAY['name','size_bytes','sidecar'] AND e-ARRAY['name','size_bytes','sidecar']='{}'::jsonb
   AND jsonb_typeof(e->'name')='string' AND e->>'name'<>''
   AND jsonb_typeof(e->'size_bytes')='number' AND e->>'size_bytes' ~ '^(0|[1-9][0-9]*)$'
   AND jsonb_typeof(e->'sidecar')='boolean'
 THEN (e->>'size_bytes')::numeric<=9223372036854775807 ELSE false END,false)
$$;

CREATE FUNCTION nas_cleanup_day_exact_receipt_valid(entries jsonb, receipt jsonb, names_mode boolean)
 RETURNS boolean LANGUAGE plpgsql IMMUTABLE AS $$
DECLARE valid boolean;
BEGIN
 IF NOT coalesce(storage_survivor_day_receipt_valid(receipt)
   AND receipt->>'client_version'='r2-copy-v8-day-accounted'
   AND receipt->>'outcome' IN ('deleted','partial') AND receipt->>'refusal'=''
   AND jsonb_typeof(entries)='array' AND jsonb_typeof(receipt->'removed')='array'
   AND jsonb_typeof(receipt->'remaining')='array',false) THEN RETURN false; END IF;
 IF jsonb_array_length(entries)=0
  OR EXISTS(SELECT 1 FROM jsonb_array_elements(entries) e WHERE NOT nas_cleanup_day_exact_entry_valid(e))
  OR EXISTS(SELECT 1 FROM jsonb_array_elements(receipt->'removed') e WHERE NOT nas_cleanup_day_exact_entry_valid(e))
  OR EXISTS(SELECT 1 FROM jsonb_array_elements(receipt->'remaining') e WHERE NOT nas_cleanup_day_exact_entry_valid(e))
 THEN RETURN false; END IF;
 WITH p AS (SELECT e FROM jsonb_array_elements(entries) e),
 a AS (SELECT e,true removed FROM jsonb_array_elements(receipt->'removed') e
    UNION ALL SELECT e,false FROM jsonb_array_elements(receipt->'remaining') e)
 SELECT (SELECT count(*)=count(DISTINCT e->>'name') FROM p)
   AND (SELECT count(*)=count(DISTINCT e->>'name') FROM a)
   AND NOT EXISTS(SELECT 1 FROM a WHERE CASE
     WHEN a.e->>'sidecar'='true' AND NOT names_mode THEN
       NOT EXISTS(SELECT 1 FROM p WHERE p.e->>'sidecar'='false'
         AND a.e->>'name'=(p.e->>'name')||'.stoarama.json')
     ELSE NOT EXISTS(SELECT 1 FROM p WHERE p.e=a.e) END)
   AND NOT EXISTS(SELECT 1 FROM p WHERE (names_mode OR p.e->>'sidecar'='false')
      AND NOT EXISTS(SELECT 1 FROM a WHERE a.e=p.e))
   AND (SELECT count(*) FILTER(WHERE removed AND e->>'sidecar'='false')=(receipt->>'media_files')::numeric
       AND coalesce(sum((e->>'size_bytes')::numeric) FILTER(WHERE removed AND e->>'sidecar'='false'),0)=(receipt->>'media_bytes')::numeric
       AND count(*) FILTER(WHERE removed AND e->>'sidecar'='true')=(receipt->>'sidecar_files')::numeric
       AND coalesce(sum((e->>'size_bytes')::numeric) FILTER(WHERE removed AND e->>'sidecar'='true'),0)=(receipt->>'sidecar_bytes')::numeric
       AND count(*) FILTER(WHERE NOT removed)=(receipt->>'remaining_files')::numeric FROM a)
 INTO valid;
 RETURN coalesce(valid,false);
END $$;

CREATE FUNCTION nas_cleanup_day_accounted_valid(u nas_cleanup_day_units, receipt jsonb)
 RETURNS boolean LANGUAGE plpgsql STABLE AS $$
BEGIN
 IF NOT coalesce(receipt->>'outcome'='partial'
   AND nas_cleanup_day_exact_receipt_valid(u.permit_entries,receipt,u.names IS NOT NULL),false)
 THEN RETURN false; END IF;
 RETURN (SELECT count(*) FROM nas_cleanup_day_removals r WHERE r.unit_id=u.id AND r.attempt=u.attempt)=jsonb_array_length(receipt->'removed')
   AND NOT EXISTS(SELECT 1 FROM jsonb_array_elements(receipt->'removed') e
     WHERE NOT EXISTS(SELECT 1 FROM nas_cleanup_day_removals r WHERE r.unit_id=u.id AND r.attempt=u.attempt
       AND r.relative_path=u.relative_dir||'/'||(e->>'name') AND r.size_bytes=(e->>'size_bytes')::bigint
       AND r.sidecar=(e->>'sidecar')::boolean));
END $$;

CREATE OR REPLACE FUNCTION guard_nas_cleanup_day_unit() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
 IF TG_OP='DELETE' OR ROW(NEW.plan_id,NEW.ordinal,NEW.stream_id,NEW.relative_dir,NEW.local_date,NEW.files,NEW.bytes,NEW.names)
  IS DISTINCT FROM ROW(OLD.plan_id,OLD.ordinal,OLD.stream_id,OLD.relative_dir,OLD.local_date,OLD.files,OLD.bytes,OLD.names)
  OR NEW.attempt<OLD.attempt
  OR (NEW.attempt=OLD.attempt AND NEW.permit_entries IS DISTINCT FROM OLD.permit_entries)
  OR (jsonb_array_length(OLD.receipts)>0 AND (SELECT jsonb_agg(e ORDER BY n) FROM jsonb_array_elements(NEW.receipts)
   WITH ORDINALITY x(e,n) WHERE n<=jsonb_array_length(OLD.receipts)) IS DISTINCT FROM OLD.receipts)
  OR (OLD.state IN ('deleted','refused','client_refused','accounted') AND NEW.state<>OLD.state)
  OR (NEW.state='accounted' AND NOT nas_cleanup_day_accounted_valid(NEW,NEW.receipts->-1)) THEN
  RAISE EXCEPTION 'NAS day cleanup unit identity and receipts are append-only';
 END IF;
 RETURN NEW;
END $$;

-- Keep the survivor interlock's full history/maintenance/fence checks.
CREATE OR REPLACE FUNCTION guard_storage_survivor_reservation() RETURNS trigger LANGUAGE plpgsql AS $$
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
         WHEN 'partial' THEN u.state IN ('pending','retired') OR (u.state='accounted' AND nas_cleanup_day_accounted_valid(u,e)) ELSE false END,false)))))) THEN
   RAISE EXCEPTION 'NAS deletion authority has not reconciled';
  END IF;
 END IF;
 RETURN NEW;
END $$;
