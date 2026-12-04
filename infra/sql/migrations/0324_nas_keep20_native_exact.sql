-- Exact native keep20 tasks are split-only and NAS-local. Existing ordinary
-- plans and immutable results keep their original wire representation.
-- No scope, task or client release is installed by migration.
SET LOCAL lock_timeout='5s';
CREATE TYPE nas_stitch_scope_class AS ENUM ('ordinary','keep20_exact');
ALTER TABLE nas_stitch_scopes
 ADD COLUMN class nas_stitch_scope_class NOT NULL DEFAULT 'ordinary',
 ADD COLUMN manifest_sha256 text REFERENCES nas_keep20_native_slots(manifest_sha256),
 ADD CONSTRAINT nas_stitch_exact_scope_identity CHECK (
  (class='ordinary' AND manifest_sha256 IS NULL) OR
  (class='keep20_exact' AND manifest_sha256 IS NOT NULL AND NOT deletion_approved));
CREATE UNIQUE INDEX nas_stitch_exact_manifest_scope ON nas_stitch_scopes(manifest_sha256) WHERE class='keep20_exact';

CREATE OR REPLACE FUNCTION guard_nas_stitch_scope() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
 IF TG_OP='DELETE' OR ROW(NEW.stream_id,NEW.start_at,NEW.end_at,NEW.reason,NEW.approved_until,NEW.deletion_approved,NEW.created_at,NEW.class,NEW.manifest_sha256)
  IS DISTINCT FROM ROW(OLD.stream_id,OLD.start_at,OLD.end_at,OLD.reason,OLD.approved_until,OLD.deletion_approved,OLD.created_at,OLD.class,OLD.manifest_sha256) THEN
  RAISE EXCEPTION 'NAS stitch scope identity is immutable'; END IF;
 RETURN NEW;
END $$;

CREATE FUNCTION nas_keep20_native_exact_task_valid(scope bigint,rec bigint,hour timestamptz,p jsonb) RETURNS boolean LANGUAGE sql STABLE AS $$
 SELECT EXISTS(SELECT 1 FROM nas_stitch_scopes s JOIN nas_keep20_native_slots m ON m.manifest_sha256=s.manifest_sha256
  WHERE s.id=scope AND s.class='keep20_exact' AND s.stream_id=m.stream_id
   AND rec=m.recording_id AND hour=m.hour_at AND s.start_at=m.hour_at
   AND s.end_at>=m.hour_at+interval '1 hour'
   AND NOT nas_cleanup_best14_day(m.stream_id,m.local_date)
   AND p->>'class'='keep20_exact' AND p->>'manifest_sha256'=m.manifest_sha256
   AND p->>'keep_policy_sha256'=m.manifest_sha256 AND p->>'revision'='v85r-exact-1'
   AND (p->>'stream_id')::bigint=m.stream_id AND (p->>'recording_id')::bigint=m.recording_id
   AND p->'exact'->>'timezone'=m.timezone
   AND (p->'exact'->>'hour_at')::timestamptz=m.hour_at
   AND (p->'exact'->>'local_date')::date=m.local_date
   AND (p->'exact'->>'delivery_hour')::integer=m.delivery_hour
   AND (p->'exact'->>'scope_end')::timestamptz=s.end_at
   AND jsonb_typeof(p->'clips')='array' AND jsonb_array_length(p->'clips') BETWEEN 1 AND 200
   AND jsonb_array_length(p->'clips')=jsonb_array_length(convert_from(m.manifest,'UTF8')::jsonb->'sources')
   AND jsonb_array_length(p->'clips')=(SELECT count(*) FROM nas_keep20_native_sources n WHERE n.manifest_sha256=m.manifest_sha256)
   AND jsonb_array_length(p->'eligible')=jsonb_array_length(p->'clips')
   AND NOT EXISTS(SELECT 1 FROM jsonb_array_elements(p->'eligible') e WHERE e<>'true'::jsonb)
   AND jsonb_array_length(p->'joins')=jsonb_array_length(p->'clips')-1
   AND NOT EXISTS(SELECT 1 FROM jsonb_array_elements(p->'joins') e WHERE e<>'false'::jsonb)
   AND NOT EXISTS(
    SELECT 1 FROM jsonb_array_elements(p->'clips') WITH ORDINALITY pc(c,n)
    JOIN jsonb_array_elements(convert_from(m.manifest,'UTF8')::jsonb->'sources') WITH ORDINALITY mc(c,n) USING(n)
    LEFT JOIN nas_keep20_native_sources k ON k.clip_id=(pc.c->>'source_id')::bigint AND k.manifest_sha256=m.manifest_sha256
    WHERE k.clip_id IS NULL OR NOT coalesce(
     (mc.c->>'clip_id')::bigint=k.clip_id AND pc.c->>'kind'='raw'
     AND (pc.c->>'recording_id')::bigint=m.recording_id AND (pc.c->>'stream_id')::bigint=m.stream_id
     AND pc.c->>'bucket'=k.bucket AND pc.c->>'object_key'=k.object_key
     AND pc.c->>'relative_path'=k.relative_path AND pc.c->>'sha256'=k.sha256
     AND (pc.c->>'size_bytes')::bigint=k.size_bytes AND (pc.c->>'start_at')::timestamptz=k.start_at
     AND (pc.c->>'end_at')::timestamptz=k.end_at AND k.end_at<=s.end_at
     AND pc.c->>'sidecar_required'='true',false))
   AND (SELECT sum(n.size_bytes) FROM nas_keep20_native_sources n WHERE n.manifest_sha256=m.manifest_sha256)<=2500000000
 )
$$;

-- Prevent an older discovery or lease binary from consuming an exact slot.
-- Only the reviewed exact task admission/lease implementation sets the
-- transaction-local marker; it grants no database or client credential.
CREATE FUNCTION guard_nas_keep20_native_exact_task() RETURNS trigger LANGUAGE plpgsql AS $$
DECLARE scope_class nas_stitch_scope_class;
BEGIN
 SELECT class INTO STRICT scope_class FROM nas_stitch_scopes WHERE id=NEW.scope_id;
 IF scope_class='keep20_exact' THEN
  IF TG_TABLE_NAME='nas_stitch_r2_hours' THEN
   RAISE EXCEPTION 'native exact scope never grants Durham or R2 staging work';
  END IF;
  IF TG_OP='INSERT' AND (NOT nas_keep20_native_exact_task_valid(NEW.scope_id,NEW.recording_id,NEW.hour_at,NEW.plan)
    OR current_setting('stoarama.native_keep20_exact_admission',true) IS DISTINCT FROM 'v1') THEN
   RAISE EXCEPTION 'native exact task differs from approved protected manifest';
  END IF;
  IF NEW.state='leased' AND current_setting('stoarama.native_keep20_exact_lease',true) IS DISTINCT FROM 'v1' THEN
   RAISE EXCEPTION 'native exact lease requires the reviewed exact-capable client';
  END IF;
 ELSIF NEW.plan->>'class'='keep20_exact' THEN
  RAISE EXCEPTION 'native exact task requires its exact scope';
 END IF;
 RETURN NEW;
END $$;
CREATE TRIGGER nas_keep20_native_exact_task BEFORE INSERT OR UPDATE OF state,plan ON nas_stitch_tasks
 FOR EACH ROW EXECUTE FUNCTION guard_nas_keep20_native_exact_task();
CREATE TRIGGER nas_keep20_native_exact_no_durham BEFORE INSERT OR UPDATE OF state,plan ON nas_stitch_r2_hours
 FOR EACH ROW EXECUTE FUNCTION guard_nas_keep20_native_exact_task();
ALTER TABLE nas_stitch_tasks ENABLE ALWAYS TRIGGER nas_keep20_native_exact_task;
ALTER TABLE nas_stitch_r2_hours ENABLE ALWAYS TRIGGER nas_keep20_native_exact_no_durham;

-- Recheck live window, whole capture membership and current standard custody
-- before selection. A missing/stale ACK holds this hour without wedging the
-- shared lane. A later refreshed exact ACK may qualify the same manifest.
CREATE FUNCTION nas_keep20_native_exact_task_ready(task bigint) RETURNS boolean LANGUAGE sql STABLE AS $$
 SELECT EXISTS(SELECT 1 FROM nas_stitch_tasks t
  JOIN nas_stitch_scopes s ON s.id=t.scope_id
  JOIN nas_keep20_native_slots m ON m.manifest_sha256=s.manifest_sha256
  WHERE t.id=task AND s.class='keep20_exact'
   AND NOT nas_cleanup_best14_day(m.stream_id,m.local_date)
   AND nas_media_keep20_scope(s.stream_id,s.start_at,s.end_at)
   AND nas_media_keep20_stitch_plan(t.plan)
   AND NOT EXISTS(SELECT 1 FROM recording_clips c WHERE c.recording_id=m.recording_id AND c.clip_start_at<m.hour_at AND c.clip_end_at>m.hour_at)
   AND NOT EXISTS(SELECT 1 FROM recording_clips c WHERE c.recording_id=m.recording_id
    AND c.clip_start_at>=m.hour_at AND c.clip_start_at<m.hour_at+interval '1 hour'
    AND NOT EXISTS(SELECT 1 FROM nas_keep20_native_sources n WHERE n.manifest_sha256=m.manifest_sha256 AND n.clip_id=c.id))
   AND NOT EXISTS(SELECT 1 FROM nas_keep20_native_sources n
    LEFT JOIN recording_clips c ON c.id=n.clip_id
    LEFT JOIN nas_inventory_files f ON f.clip_id=n.clip_id AND f.connection_id=13
    WHERE n.manifest_sha256=m.manifest_sha256 AND NOT coalesce(
     c.recording_id=m.recording_id AND c.display_path=n.relative_path AND c.bucket=n.bucket AND c.object_key=n.object_key
     AND c.size_bytes=n.size_bytes AND c.sha256=n.sha256 AND c.clip_start_at=n.start_at AND c.clip_end_at=n.end_at
     AND f.recording_id=m.recording_id AND f.state='present' AND f.relative_path=n.relative_path
     AND f.size_bytes=n.size_bytes AND f.sha256=n.sha256
     AND f.verified_at>=n.inventory_verified_at
     AND f.verified_at BETWEEN statement_timestamp()-interval '24 hours' AND statement_timestamp()
     AND f.server_received_at BETWEEN statement_timestamp()-interval '24 hours' AND statement_timestamp()
     AND f.sidecar_relative_path=n.relative_path||'.stoarama.json' AND f.sidecar_size_bytes>0 AND f.sidecar_sha256 ~ '^[a-f0-9]{64}$'
     AND NOT nas_cleanup_day_receipted_absent(13,n.relative_path,n.size_bytes,f.verified_at)
     AND NOT EXISTS(SELECT 1 FROM recording_clips a WHERE a.display_path=n.relative_path AND a.id<>n.clip_id),false))
 )
$$;

-- Preserve the exact day-accounted storage, combined lease and receipt
-- contract for the new immutable label (all predecessor labels unchanged).
CREATE OR REPLACE FUNCTION nas_cleanup_day_exact_receipt_valid(entries jsonb, receipt jsonb, names_mode boolean)
 RETURNS boolean LANGUAGE plpgsql IMMUTABLE AS $$
DECLARE valid boolean;
BEGIN
 IF NOT coalesce(storage_survivor_day_receipt_valid(receipt)
   AND receipt->>'client_version' IN ('r2-copy-v8-day-accounted','r2-copy-v8-native-keep20')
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
-- Accounted day release preserves every receipt-recovery storage and lease gate.
ALTER TABLE connections DROP CONSTRAINT connections_nas_storage_client_version_check,
 ADD CONSTRAINT connections_nas_storage_client_version_check
 CHECK(nas_storage_client_version IN ('','r2-copy-v5','r2-copy-v6','r2-copy-v7-certified-stitch','r2-copy-v8-low-memory','r2-copy-v8-low-memory-cleanup','r2-copy-v8-keep20-cleanup','r2-copy-v8-fast-copy','r2-copy-v8-tunable-copy','r2-copy-v8-tunable-day','r2-copy-v8-tunable-modes','r2-copy-v8-ke-day','r2-copy-v8-output-restore','r2-copy-v8-inventory','r2-copy-v8-inventory-receipt','r2-copy-v8-inventory-verify-only','r2-copy-v8-inventory-scratch','r2-copy-v8-live-window-day','r2-copy-v8-delivery-copy','r2-copy-v8-swap-day','r2-copy-v8-floor-1tb','r2-copy-v8-served-copy','r2-copy-v8-delivery-serve','r2-copy-v8-range-resume','r2-copy-v8-receipt-recovery','r2-copy-v8-day-accounted','r2-copy-v8-native-keep20'));
CREATE OR REPLACE FUNCTION guard_nas_r2_combined_lease_cap() RETURNS trigger LANGUAGE plpgsql AS $$
DECLARE capacity integer := 4;
BEGIN
 IF NEW.state IN ('leased','refresh_leased') AND NEW.lease_expires_at>clock_timestamp()
 AND (TG_OP='INSERT' OR OLD.state NOT IN ('leased','refresh_leased') OR NEW.lease_token IS DISTINCT FROM OLD.lease_token) THEN
  IF current_setting('transaction_isolation')<>'read committed' THEN RAISE EXCEPTION 'COPY admission requires READ COMMITTED'; END IF;
  IF NOT pg_try_advisory_xact_lock(7343226011192) THEN RAISE EXCEPTION 'COPY admission busy' USING ERRCODE='55P03'; END IF;
  IF EXISTS (SELECT 1 FROM connections WHERE id=NEW.connection_id AND client_version IN ('r2-copy-v8-fast-copy','r2-copy-v8-tunable-copy','r2-copy-v8-tunable-day','r2-copy-v8-tunable-modes','r2-copy-v8-ke-day','r2-copy-v8-output-restore','r2-copy-v8-inventory','r2-copy-v8-inventory-receipt','r2-copy-v8-inventory-verify-only','r2-copy-v8-inventory-scratch','r2-copy-v8-live-window-day','r2-copy-v8-delivery-copy','r2-copy-v8-swap-day','r2-copy-v8-floor-1tb','r2-copy-v8-served-copy','r2-copy-v8-delivery-serve','r2-copy-v8-range-resume','r2-copy-v8-receipt-recovery','r2-copy-v8-day-accounted','r2-copy-v8-native-keep20')) THEN
   capacity := 64;
  END IF;
  IF (SELECT count(*) FROM nas_r2_copy_items WHERE connection_id=NEW.connection_id AND id<>NEW.id AND state IN ('leased','refresh_leased') AND lease_expires_at>clock_timestamp())>=capacity THEN
   IF capacity=4 THEN RAISE EXCEPTION 'COPY four-lease capacity exhausted'; END IF;
   RAISE EXCEPTION 'COPY fast lease capacity exhausted';
  END IF;
 END IF;
 RETURN NEW;
END $$;
