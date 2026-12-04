-- Physical exact-name/size observations, not SHA readbacks or copy ACKs.
-- One immutable result per distinct complete registry/map observation and
-- one time receipt per scan; repeat scans do not duplicate 60k file rows.
CREATE TABLE nas_delivery_check_results (
 result_sha256 text PRIMARY KEY CHECK(result_sha256 ~ '^[a-f0-9]{64}$'),
 generation text NOT NULL CHECK(generation ~ '^[a-f0-9]{32}$'),
 map_sha256 text NOT NULL CHECK(map_sha256 ~ '^[a-f0-9]{64}$'),
 issues jsonb NOT NULL CHECK(jsonb_typeof(issues)='array'),
 checked_files integer NOT NULL CHECK(checked_files>0 AND jsonb_array_length(issues)<=checked_files),
 checked_bytes bigint NOT NULL CHECK(checked_bytes>0)
);
CREATE TABLE nas_delivery_check_days (
 result_sha256 text NOT NULL REFERENCES nas_delivery_check_results(result_sha256),
 recording_id bigint NOT NULL CHECK(recording_id>0),
 local_date date NOT NULL,
 covers jsonb NOT NULL CHECK(jsonb_typeof(covers)='array' AND jsonb_array_length(covers)>0),
 PRIMARY KEY(result_sha256,recording_id,local_date)
);
CREATE TABLE nas_delivery_checks (
 id bigserial PRIMARY KEY,
 result_sha256 text NOT NULL REFERENCES nas_delivery_check_results(result_sha256),
 observed_at timestamptz NOT NULL,
 received_at timestamptz NOT NULL DEFAULT clock_timestamp(),
 client_version text NOT NULL CHECK(client_version='r2-copy-v8-serve-check'),
 UNIQUE(result_sha256,observed_at)
);
CREATE INDEX nas_delivery_checks_latest ON nas_delivery_checks(observed_at DESC,id DESC);
CREATE FUNCTION nas_delivery_check_immutable() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
 RAISE EXCEPTION 'NAS delivery physical check evidence is append-only';
END $$;
DO $$
DECLARE t text;
BEGIN
 FOREACH t IN ARRAY ARRAY['nas_delivery_check_results','nas_delivery_check_days','nas_delivery_checks'] LOOP
  EXECUTE format('CREATE TRIGGER evidence_immutable BEFORE UPDATE OR DELETE ON %I FOR EACH ROW EXECUTE FUNCTION nas_delivery_check_immutable()',t);
  EXECUTE format('CREATE TRIGGER evidence_no_truncate BEFORE TRUNCATE ON %I FOR EACH STATEMENT EXECUTE FUNCTION nas_delivery_check_immutable()',t);
  EXECUTE format('ALTER TABLE %I ENABLE ALWAYS TRIGGER evidence_immutable',t);
  EXECUTE format('ALTER TABLE %I ENABLE ALWAYS TRIGGER evidence_no_truncate',t);
 END LOOP;
END $$;

-- Preserve the exact prior accounted protocol for the successor release.
-- Accounted day release preserves every receipt-recovery storage and lease gate.
ALTER TABLE connections DROP CONSTRAINT connections_nas_storage_client_version_check,
 ADD CONSTRAINT connections_nas_storage_client_version_check
 CHECK(nas_storage_client_version IN ('','r2-copy-v5','r2-copy-v6','r2-copy-v7-certified-stitch','r2-copy-v8-low-memory','r2-copy-v8-low-memory-cleanup','r2-copy-v8-keep20-cleanup','r2-copy-v8-fast-copy','r2-copy-v8-tunable-copy','r2-copy-v8-tunable-day','r2-copy-v8-tunable-modes','r2-copy-v8-ke-day','r2-copy-v8-output-restore','r2-copy-v8-inventory','r2-copy-v8-inventory-receipt','r2-copy-v8-inventory-verify-only','r2-copy-v8-inventory-scratch','r2-copy-v8-live-window-day','r2-copy-v8-delivery-copy','r2-copy-v8-swap-day','r2-copy-v8-floor-1tb','r2-copy-v8-served-copy','r2-copy-v8-delivery-serve','r2-copy-v8-range-resume','r2-copy-v8-receipt-recovery','r2-copy-v8-day-accounted','r2-copy-v8-serve-check'));
CREATE OR REPLACE FUNCTION guard_nas_r2_combined_lease_cap() RETURNS trigger LANGUAGE plpgsql AS $$
DECLARE capacity integer := 4;
BEGIN
 IF NEW.state IN ('leased','refresh_leased') AND NEW.lease_expires_at>clock_timestamp()
 AND (TG_OP='INSERT' OR OLD.state NOT IN ('leased','refresh_leased') OR NEW.lease_token IS DISTINCT FROM OLD.lease_token) THEN
  IF current_setting('transaction_isolation')<>'read committed' THEN RAISE EXCEPTION 'COPY admission requires READ COMMITTED'; END IF;
  IF NOT pg_try_advisory_xact_lock(7343226011192) THEN RAISE EXCEPTION 'COPY admission busy' USING ERRCODE='55P03'; END IF;
  IF EXISTS (SELECT 1 FROM connections WHERE id=NEW.connection_id AND client_version IN ('r2-copy-v8-fast-copy','r2-copy-v8-tunable-copy','r2-copy-v8-tunable-day','r2-copy-v8-tunable-modes','r2-copy-v8-ke-day','r2-copy-v8-output-restore','r2-copy-v8-inventory','r2-copy-v8-inventory-receipt','r2-copy-v8-inventory-verify-only','r2-copy-v8-inventory-scratch','r2-copy-v8-live-window-day','r2-copy-v8-delivery-copy','r2-copy-v8-swap-day','r2-copy-v8-floor-1tb','r2-copy-v8-served-copy','r2-copy-v8-delivery-serve','r2-copy-v8-range-resume','r2-copy-v8-receipt-recovery','r2-copy-v8-day-accounted','r2-copy-v8-serve-check')) THEN
   capacity := 64;
  END IF;
  IF (SELECT count(*) FROM nas_r2_copy_items WHERE connection_id=NEW.connection_id AND id<>NEW.id AND state IN ('leased','refresh_leased') AND lease_expires_at>clock_timestamp())>=capacity THEN
   IF capacity=4 THEN RAISE EXCEPTION 'COPY four-lease capacity exhausted'; END IF;
   RAISE EXCEPTION 'COPY fast lease capacity exhausted';
  END IF;
 END IF;
 RETURN NEW;
END $$;

CREATE OR REPLACE FUNCTION nas_cleanup_day_exact_receipt_valid(entries jsonb, receipt jsonb, names_mode boolean)
 RETURNS boolean LANGUAGE plpgsql IMMUTABLE AS $$
DECLARE valid boolean;
BEGIN
 IF NOT coalesce(storage_survivor_day_receipt_valid(receipt)
   AND receipt->>'client_version' IN ('r2-copy-v8-day-accounted','r2-copy-v8-serve-check')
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


-- One-time recovery of the 28 precisely identified pre-range served partial
-- conflicts (review evidence SHA ddb5a7489395114d326db59283043a60d92c6cc81ffa179b06d707375c10d4af).
-- Nothing is requeued by this migration. The operator must separately review
-- a fresh physical check and the exact missing subset after client release.
ALTER TABLE nas_r2_copy_items ADD COLUMN partial_recovery boolean NOT NULL DEFAULT false,
 ADD CONSTRAINT nas_r2_copy_partial_kind CHECK(NOT partial_recovery OR (connection_id=13 AND kind='served' AND work_mode='copy'));
CREATE FUNCTION guard_nas_r2_copy_partial_insert() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
 IF NEW.partial_recovery THEN RAISE EXCEPTION 'COPY partial recovery requires an existing blocked item'; END IF;
 RETURN NEW;
END $$;
CREATE TRIGGER nas_r2_copy_partial_insert BEFORE INSERT ON nas_r2_copy_items
 FOR EACH ROW EXECUTE FUNCTION guard_nas_r2_copy_partial_insert();
CREATE TABLE nas_r2_copy_partial_recovery_batch (
 singleton boolean PRIMARY KEY DEFAULT true CHECK(singleton),
 manifest_sha256 text NOT NULL CHECK(manifest_sha256 ~ '^[a-f0-9]{64}$'),
 check_result_sha256 text NOT NULL REFERENCES nas_delivery_check_results(result_sha256),
 item_ids bigint[] NOT NULL CHECK(cardinality(item_ids) BETWEEN 1 AND 28),
 created_at timestamptz NOT NULL DEFAULT clock_timestamp()
);
CREATE TABLE nas_r2_copy_partial_recovery (
 item_id bigint PRIMARY KEY REFERENCES nas_r2_copy_items(id),
 item jsonb NOT NULL,
 old_attempts integer NOT NULL,
 created_at timestamptz NOT NULL DEFAULT clock_timestamp()
);
DO $$
DECLARE t text;
BEGIN
 FOREACH t IN ARRAY ARRAY['nas_r2_copy_partial_recovery_batch','nas_r2_copy_partial_recovery'] LOOP
  EXECUTE format('CREATE TRIGGER evidence_immutable BEFORE UPDATE OR DELETE ON %I FOR EACH ROW EXECUTE FUNCTION nas_delivery_check_immutable()',t);
  EXECUTE format('CREATE TRIGGER evidence_no_truncate BEFORE TRUNCATE ON %I FOR EACH STATEMENT EXECUTE FUNCTION nas_delivery_check_immutable()',t);
  EXECUTE format('ALTER TABLE %I ENABLE ALWAYS TRIGGER evidence_immutable',t);
  EXECUTE format('ALTER TABLE %I ENABLE ALWAYS TRIGGER evidence_no_truncate',t);
 END LOOP;
END $$;

CREATE OR REPLACE FUNCTION guard_nas_r2_copy_block() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
 IF TG_OP='DELETE' THEN
  IF OLD.state='blocked' OR OLD.partial_recovery THEN
   RAISE EXCEPTION 'COPY blocked or reconciled item is immutable';
  END IF;
  RETURN OLD;
 END IF;
 IF OLD.partial_recovery AND (OLD.id<>NEW.id OR OLD.connection_id<>NEW.connection_id
   OR OLD.kind<>NEW.kind OR OLD.source_id<>NEW.source_id OR OLD.manifest_sha256<>NEW.manifest_sha256
   OR OLD.policy_sha256<>NEW.policy_sha256 OR OLD.work_mode<>NEW.work_mode OR OLD.item<>NEW.item)
 THEN RAISE EXCEPTION 'COPY partial recovery identity is immutable'; END IF;
 IF OLD.partial_recovery IS DISTINCT FROM NEW.partial_recovery THEN
  IF NOT OLD.partial_recovery AND NEW.partial_recovery AND OLD.connection_id=13
    AND OLD.kind='served' AND OLD.state='blocked' AND OLD.blocked_reason='partial_conflict'
    AND NEW.state='pending' AND NEW.blocked_reason='' AND NEW.last_error=''
    AND (to_jsonb(OLD)-ARRAY['state','blocked_reason','last_error','updated_at','partial_recovery'])
      =(to_jsonb(NEW)-ARRAY['state','blocked_reason','last_error','updated_at','partial_recovery'])
    AND EXISTS(SELECT 1 FROM nas_r2_copy_partial_recovery r
      CROSS JOIN nas_r2_copy_partial_recovery_batch b
      WHERE r.item_id=OLD.id AND r.item=OLD.item AND r.old_attempts=OLD.attempts
        AND OLD.id=ANY(b.item_ids))
  THEN RETURN NEW; END IF;
  RAISE EXCEPTION 'COPY partial recovery requires exact immutable reconciliation';
 END IF;
 IF OLD.state='blocked' AND (NEW.state<>'blocked' OR NEW.item<>OLD.item OR NEW.blocked_reason<>OLD.blocked_reason) THEN
  RAISE EXCEPTION 'COPY blocked item requires separately reviewed reconciliation';
 END IF;
 RETURN NEW;
END $$;

-- Every row must be one of the audited 28, still the same blocked source,
-- and absent at every mapped candidate in the newest current-gen check.
CREATE FUNCTION nas_r2_copy_partial_recovery_count(ids bigint[],result_sha text)
 RETURNS bigint LANGUAGE sql STABLE AS $$
 WITH allowed(id,source_id,size_bytes) AS (VALUES
 (510411,2716,921844954::bigint),(510448,2739,89678612),(510449,2738,1627292059),
 (511112,3119,1416707152),(511723,3450,375059293),(511726,3451,53230138),
 (511727,3452,89271023),(511729,3453,189033422),(511731,3456,82779582),
 (511732,3457,25265683),(511755,3467,1108734691),(511794,3489,167548948),
 (511801,3493,1439520759),(511802,3495,73171761),(512013,3612,1416710429),
 (512157,3690,1510599012),(512186,3707,44722925),(512187,3708,315576087),
 (512188,3706,849514625),(512192,3710,64910093),(512193,3709,1073026767),
 (512194,3711,200497823),(512195,3712,155466096),(512197,3713,68073175),
 (512200,3714,118003281),(512201,3715,25065204),(512204,3717,8271651),
 (512205,3716,371887229)
 ), latest AS (
  SELECT result_sha256,observed_at FROM nas_delivery_checks ORDER BY observed_at DESC,id DESC LIMIT 1
 ), missing AS MATERIALIZED (
  SELECT f.object_key,f.sha256,f.size_bytes
  FROM latest l JOIN nas_delivery_check_results r ON r.result_sha256=l.result_sha256
  JOIN gss_public_generation_pin p ON p.singleton AND p.generation=r.generation
  CROSS JOIN LATERAL jsonb_to_recordset(r.issues) AS f(object_key text,sha256 text,size_bytes bigint,outcome text)
  WHERE l.result_sha256=result_sha AND l.observed_at BETWEEN clock_timestamp()-interval '2 hours' AND clock_timestamp()
    AND f.outcome='missing'
 )
 SELECT count(*) FROM nas_r2_copy_items q JOIN allowed a ON a.id=q.id AND a.source_id=q.source_id
 WHERE q.id=ANY(ids) AND q.connection_id=13 AND q.kind='served' AND q.work_mode='copy'
   AND q.state='blocked' AND q.blocked_reason='partial_conflict' AND NOT q.partial_recovery
   AND q.lease_token IS NULL AND q.lease_expires_at IS NULL AND q.range_until IS NULL AND q.range_id IS NULL
   AND q.item->>'size_bytes'=a.size_bytes::text
   AND EXISTS(SELECT 1 FROM missing m WHERE m.object_key=q.item->>'object_key'
     AND m.sha256=q.item->>'sha256' AND m.size_bytes=a.size_bytes);
$$;

CREATE FUNCTION nas_r2_copy_partial_recovery_ready(ids bigint[]) RETURNS boolean LANGUAGE sql STABLE AS $$
 SELECT EXISTS(SELECT 1 FROM connections c WHERE c.id=13 AND c.client_version='r2-copy-v8-serve-check'
  AND c.nas_storage_client_version='r2-copy-v8-serve-check'
  AND c.last_seen_at>=clock_timestamp()-interval '3 minutes'
  AND c.nas_storage_budget_at>=clock_timestamp()-interval '3 minutes'
  AND c.nas_storage_free_bytes>=2000000000000+
    (SELECT coalesce(sum((q.item->>'size_bytes')::bigint),0) FROM nas_r2_copy_items q WHERE q.id=ANY(ids)))
 AND NOT EXISTS(SELECT 1 FROM nas_cleanup_maintenance WHERE active)
$$;

CREATE FUNCTION guard_nas_r2_copy_partial_batch() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
 IF NOT pg_try_advisory_xact_lock(7343226011192) OR current_setting('transaction_isolation')<>'read committed'
    OR (SELECT count(DISTINCT i) FROM unnest(NEW.item_ids) i)<>cardinality(NEW.item_ids)
    OR NOT nas_r2_copy_partial_recovery_ready(NEW.item_ids)
    OR nas_r2_copy_partial_recovery_count(NEW.item_ids,NEW.check_result_sha256)<>cardinality(NEW.item_ids)
 THEN RAISE EXCEPTION 'partial recovery batch identity or physical missing proof changed'; END IF;
 RETURN NEW;
END $$;
CREATE TRIGGER recovery_batch_exact BEFORE INSERT ON nas_r2_copy_partial_recovery_batch
 FOR EACH ROW EXECUTE FUNCTION guard_nas_r2_copy_partial_batch();
ALTER TABLE nas_r2_copy_partial_recovery_batch ENABLE ALWAYS TRIGGER recovery_batch_exact;

CREATE FUNCTION guard_nas_r2_copy_partial_evidence() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
 IF NOT EXISTS(SELECT 1 FROM nas_r2_copy_items q CROSS JOIN nas_r2_copy_partial_recovery_batch b
  WHERE q.id=NEW.item_id AND q.id=ANY(b.item_ids) AND q.connection_id=13
    AND q.kind='served' AND q.work_mode='copy' AND q.state='blocked' AND q.blocked_reason='partial_conflict'
    AND NOT q.partial_recovery AND q.item=NEW.item AND q.attempts=NEW.old_attempts)
 THEN RAISE EXCEPTION 'partial recovery evidence differs from approved blocked item'; END IF;
 RETURN NEW;
END $$;
CREATE TRIGGER recovery_item_exact BEFORE INSERT ON nas_r2_copy_partial_recovery
 FOR EACH ROW EXECUTE FUNCTION guard_nas_r2_copy_partial_evidence();
ALTER TABLE nas_r2_copy_partial_recovery ENABLE ALWAYS TRIGGER recovery_item_exact;

CREATE FUNCTION nas_r2_copy_recover_served_partials(ids bigint[],manifest_sha text,result_sha text,apply boolean)
 RETURNS bigint LANGUAGE plpgsql AS $$
DECLARE n bigint;
BEGIN
 IF ids IS NULL OR cardinality(ids) NOT BETWEEN 1 AND 28
   OR (SELECT count(DISTINCT i) FROM unnest(ids) i)<>cardinality(ids)
   OR manifest_sha IS NULL OR result_sha IS NULL OR manifest_sha !~ '^[a-f0-9]{64}$' OR result_sha !~ '^[a-f0-9]{64}$'
 THEN RAISE EXCEPTION 'exact reviewed partial recovery manifest required'; END IF;
 IF apply THEN
  IF current_setting('transaction_isolation')<>'read committed' OR
    NOT pg_try_advisory_xact_lock(7343226011192)
  THEN RAISE EXCEPTION 'COPY recovery admission busy'; END IF;
 END IF;
 IF EXISTS(SELECT 1 FROM nas_r2_copy_partial_recovery_batch) OR
   NOT nas_r2_copy_partial_recovery_ready(ids)
 THEN RAISE EXCEPTION 'partial recovery already used or successor not bound'; END IF;
 SELECT nas_r2_copy_partial_recovery_count(ids,result_sha) INTO n;
 IF n<>cardinality(ids) THEN RAISE EXCEPTION 'partial recovery identity or physical missing proof changed'; END IF;
 IF NOT apply THEN RETURN n; END IF;
 -- Lock all exact rows before recording the once-only approval. The old
 -- blocked latch is the R2 hold; pending keeps that same hold.
 PERFORM 1 FROM nas_r2_copy_items WHERE id=ANY(ids) ORDER BY id FOR UPDATE;
 INSERT INTO nas_r2_copy_partial_recovery_batch(manifest_sha256,check_result_sha256,item_ids)
 VALUES(manifest_sha,result_sha,ids);
 INSERT INTO nas_r2_copy_partial_recovery(item_id,item,old_attempts)
 SELECT id,item,attempts FROM nas_r2_copy_items WHERE id=ANY(ids) AND state='blocked' AND blocked_reason='partial_conflict';
 UPDATE nas_r2_copy_items SET partial_recovery=true,state='pending',blocked_reason='',last_error='',updated_at=clock_timestamp()
 WHERE id=ANY(ids) AND state='blocked' AND blocked_reason='partial_conflict' AND NOT partial_recovery;
 GET DIAGNOSTICS n=ROW_COUNT;
 IF n<>cardinality(ids) THEN RAISE EXCEPTION 'partial recovery rows changed'; END IF;
 RETURN n;
END $$;
