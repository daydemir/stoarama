-- Served copy (r2-copy-v8-served-copy). Owner (Deniz, 2026-12-02): "i want
-- the NAS to be done asap so we can switch the website over"; goal 1 is every
-- file the live GSS delivery serves on the NAS by name and size. Served files
-- with no usable catalogue route (experimental repairs, clock pre-stitch
-- batches, collated outputs a cleanup plan deleted and permanently reserved)
-- get their own copy kind, keyed by one served source row per R2 key. See
-- backend/internal/api/server_nas_r2_served_copy.go and docs/NAS_R2_COPY.md.

-- One stable source ID per served R2 key. Identity, never authority: size,
-- SHA-256, ETag and served path are read from delivery_keep_holds and the
-- served roster at every admission, lease and completion.
CREATE TABLE nas_r2_served_copy_sources (
 id bigint GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
 bucket text NOT NULL CHECK(bucket <> ''),
 object_key text NOT NULL CHECK(object_key <> '' AND object_key = btrim(object_key)),
 created_at timestamptz NOT NULL DEFAULT clock_timestamp(),
 UNIQUE(bucket, object_key)
);

-- The generations whose served files a served copy may still bind: the pinned
-- live generation and its rollback (Owner, Nov 28: "Live + 1 rollback"), the
-- latest roster load's recorded rollback, else the previous live it served.
CREATE FUNCTION nas_copy_served_generations() RETURNS SETOF text LANGUAGE sql STABLE AS $$
 SELECT generation FROM gss_public_generation_pin WHERE singleton
 UNION
 SELECT coalesce(nullif(l.rollback_generation, ''), (
  SELECT p.live_generation FROM nas_cleanup_gss_roster_loads p
  WHERE p.id < l.id AND p.live_generation <> l.live_generation ORDER BY p.id DESC LIMIT 1))
 FROM (SELECT * FROM nas_cleanup_gss_roster_loads ORDER BY id DESC LIMIT 1) l
 JOIN gss_public_generation_pin pin ON pin.singleton AND pin.generation = l.live_generation
$$;

-- `deferred`: the row stays, keeps its R2 veto (every veto reads
-- state<>'verified'), and is never leased until nas_copy_reopen returns it to
-- pending. It parks copy work the NAS does not need yet (raw of an hour whose
-- stitched cover is on the NAS: "we dont need both", Deniz, Nov 26) without
-- dropping the row, its custody protection, or its identity.
DO $$ DECLARE c text; BEGIN
 SELECT conname INTO STRICT c FROM pg_constraint WHERE conrelid = 'nas_r2_copy_items'::regclass
  AND contype = 'c' AND pg_get_constraintdef(oid) LIKE '%delivery_receipt%';
 EXECUTE format('ALTER TABLE nas_r2_copy_items DROP CONSTRAINT %I', c);
END $$;
ALTER TABLE nas_r2_copy_items DROP CONSTRAINT nas_r2_copy_items_kind_check,
 ADD CONSTRAINT nas_r2_copy_items_kind_check CHECK(kind IN ('raw','collated','stitch_output','joined','served')),
 ADD CONSTRAINT nas_r2_copy_items_delivery_receipt_check CHECK(delivery_receipt IS NULL OR
  (kind IN ('collated','joined','served') AND state = 'verified' AND jsonb_typeof(delivery_receipt) = 'object')),
 DROP CONSTRAINT nas_r2_copy_items_state_check,
 ADD CONSTRAINT nas_r2_copy_items_state_check CHECK(state IN ('pending','leased','verified','blocked','refresh_pending','refresh_leased','deferred'));

-- The fast-copy lease reads each delivery kind's pending work in id order, one
-- branch per kind (served, collated, joined), from this index. It supersedes
-- 0301's two-kind index.
CREATE INDEX nas_r2_copy_delivery_kind_pending ON nas_r2_copy_items(connection_id, kind, id)
 WHERE state IN ('pending','leased') AND kind IN ('served','collated','joined') AND work_mode = 'copy';
DROP INDEX IF EXISTS nas_r2_copy_delivery_pending;

-- Park or reopen exact copy rows. Only an unleased ordinary copy parks, and only
-- a parked row reopens; reopening passes the 20-day window guard again. Returns
-- the rows changed.
CREATE FUNCTION nas_copy_defer(ids bigint[]) RETURNS bigint LANGUAGE sql AS $$
 WITH d AS (UPDATE nas_r2_copy_items SET state = 'deferred', updated_at = clock_timestamp()
  WHERE connection_id = 13 AND id = ANY(ids) AND state = 'pending' AND work_mode = 'copy' RETURNING 1)
 SELECT count(*) FROM d
$$;
CREATE FUNCTION nas_copy_reopen(ids bigint[]) RETURNS bigint LANGUAGE sql AS $$
 WITH r AS (UPDATE nas_r2_copy_items SET state = 'pending', updated_at = clock_timestamp()
  WHERE connection_id = 13 AND id = ANY(ids) AND state = 'deferred' RETURNING 1)
 SELECT count(*) FROM r
$$;
