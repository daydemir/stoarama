-- The stall-trace release is the serve-check release with process-local step
-- tracing only (docs/NAS_R2_COPY.md). This migration binds that exact label to
-- the same storage sample, lease capacity, day receipt and physical-check
-- protocol as serve-check; it changes no authority, no timing, no data.
--
-- Each definition below is the exact latest static body (0332 for the storage
-- constraint, lease cap, exact-receipt validator and partial-recovery readiness)
-- with the new immutable label appended. No dynamic SQL, no row updates.

ALTER TABLE connections DROP CONSTRAINT connections_nas_storage_client_version_check,
 ADD CONSTRAINT connections_nas_storage_client_version_check
 CHECK(nas_storage_client_version IN ('','r2-copy-v5','r2-copy-v6','r2-copy-v7-certified-stitch','r2-copy-v8-low-memory','r2-copy-v8-low-memory-cleanup','r2-copy-v8-keep20-cleanup','r2-copy-v8-fast-copy','r2-copy-v8-tunable-copy','r2-copy-v8-tunable-day','r2-copy-v8-tunable-modes','r2-copy-v8-ke-day','r2-copy-v8-output-restore','r2-copy-v8-inventory','r2-copy-v8-inventory-receipt','r2-copy-v8-inventory-verify-only','r2-copy-v8-inventory-scratch','r2-copy-v8-live-window-day','r2-copy-v8-delivery-copy','r2-copy-v8-swap-day','r2-copy-v8-floor-1tb','r2-copy-v8-served-copy','r2-copy-v8-delivery-serve','r2-copy-v8-range-resume','r2-copy-v8-receipt-recovery','r2-copy-v8-day-accounted','r2-copy-v8-serve-check','r2-copy-v8-stall-trace'));
CREATE OR REPLACE FUNCTION guard_nas_r2_combined_lease_cap() RETURNS trigger LANGUAGE plpgsql AS $$
DECLARE capacity integer := 4;
BEGIN
 IF NEW.state IN ('leased','refresh_leased') AND NEW.lease_expires_at>clock_timestamp()
 AND (TG_OP='INSERT' OR OLD.state NOT IN ('leased','refresh_leased') OR NEW.lease_token IS DISTINCT FROM OLD.lease_token) THEN
  IF current_setting('transaction_isolation')<>'read committed' THEN RAISE EXCEPTION 'COPY admission requires READ COMMITTED'; END IF;
  IF NOT pg_try_advisory_xact_lock(7343226011192) THEN RAISE EXCEPTION 'COPY admission busy' USING ERRCODE='55P03'; END IF;
  IF EXISTS (SELECT 1 FROM connections WHERE id=NEW.connection_id AND client_version IN ('r2-copy-v8-fast-copy','r2-copy-v8-tunable-copy','r2-copy-v8-tunable-day','r2-copy-v8-tunable-modes','r2-copy-v8-ke-day','r2-copy-v8-output-restore','r2-copy-v8-inventory','r2-copy-v8-inventory-receipt','r2-copy-v8-inventory-verify-only','r2-copy-v8-inventory-scratch','r2-copy-v8-live-window-day','r2-copy-v8-delivery-copy','r2-copy-v8-swap-day','r2-copy-v8-floor-1tb','r2-copy-v8-served-copy','r2-copy-v8-delivery-serve','r2-copy-v8-range-resume','r2-copy-v8-receipt-recovery','r2-copy-v8-day-accounted','r2-copy-v8-serve-check','r2-copy-v8-stall-trace')) THEN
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
   AND receipt->>'client_version' IN ('r2-copy-v8-day-accounted','r2-copy-v8-serve-check','r2-copy-v8-stall-trace')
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

-- The partial-recovery readiness gate keeps its exact connection and freshness
-- checks; the stored client and its bound storage sample must be the same exact
-- label, and both may be serve-check or stall-trace. No cross-version pairing.
CREATE OR REPLACE FUNCTION nas_r2_copy_partial_recovery_ready(ids bigint[]) RETURNS boolean LANGUAGE sql STABLE AS $$
 SELECT EXISTS(SELECT 1 FROM connections c WHERE c.id=13 AND c.client_version IN ('r2-copy-v8-serve-check','r2-copy-v8-stall-trace')
  AND c.nas_storage_client_version=c.client_version
  AND c.last_seen_at>=clock_timestamp()-interval '3 minutes'
  AND c.nas_storage_budget_at>=clock_timestamp()-interval '3 minutes'
  AND c.nas_storage_free_bytes>=2000000000000+
    (SELECT coalesce(sum((q.item->>'size_bytes')::bigint),0) FROM nas_r2_copy_items q WHERE q.id=ANY(ids)))
 AND NOT EXISTS(SELECT 1 FROM nas_cleanup_maintenance WHERE active)
$$;

-- Physical-check evidence stores the exact reporting label.
ALTER TABLE nas_delivery_checks DROP CONSTRAINT nas_delivery_checks_client_version_check,
 ADD CONSTRAINT nas_delivery_checks_client_version_check
 CHECK(client_version IN ('r2-copy-v8-serve-check','r2-copy-v8-stall-trace'));
