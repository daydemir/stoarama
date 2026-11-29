-- GSS roster completeness and pilot budget for the non-Keep-Everything NAS day
-- lane.
--
-- Owner (Deniz, Nov 29): protect the source objects of ALL GSS delivery
-- generations. A row in nas_cleanup_gss_source_holds (0261) is a hold, not
-- proof that the roster was imported completely: a single row must never
-- enable deletion. The loader (stoaramactl nas-gss-source-holds load) now
-- takes the reviewed generations index as well as the roster. The index is
-- authoritative: per generation it carries the registry object key under the
-- R2 generations prefix, that object's size and SHA-256, and the expected
-- source-row count. The loader records all of them, refuses an index that
-- drops a generation a completed load already named or changes a recorded
-- SHA-256, refuses an index that omits the live gss_public_generation_pin, and
-- refuses while a day permit is still outstanding. One completion row per
-- import lets a day plan pin the index it admitted under.
--
-- The pilot bound is also here: one durable row holds the cumulative trial
-- bound (units, bytes) and the spent totals. Enabling a plan and issuing every
-- permit lock it FOR UPDATE. A unit counts as spent at its full bytes from its
-- first permit on, and spent totals never fall.

-- A non-subquery CHECK helper: one expected count and one recorded registry
-- object per generation, each generation well formed and distinct.
CREATE FUNCTION nas_cleanup_gss_index_valid(generations text[], expected jsonb, objects jsonb) RETURNS boolean LANGUAGE sql IMMUTABLE AS $$
 SELECT cardinality(generations) BETWEEN 1 AND 100000
  AND jsonb_typeof(expected) = 'object' AND jsonb_typeof(objects) = 'object'
  AND (SELECT count(*) FROM jsonb_object_keys(expected)) = cardinality(generations)
  AND (SELECT count(*) FROM jsonb_object_keys(objects)) = cardinality(generations)
  AND (SELECT bool_and(coalesce(v ~ '^[1-9][0-9]{0,8}$', false)) FROM jsonb_each_text(expected) x(k, v))
  AND (SELECT bool_and(g <> '' AND g = btrim(g) AND g ~ '^[a-z0-9-]{1,200}$') FROM unnest(generations) g)
  AND (SELECT count(DISTINCT g) FROM unnest(generations) g) = cardinality(generations)
  AND (SELECT bool_and(expected ? g AND objects ? g) FROM unnest(generations) g)
  AND (SELECT bool_and(
       (objects -> g ->> 'object_key') = 'datasets/global-street-scores-delivery/47/public/generations/' || g || '.json'
       AND (objects -> g ->> 'size_bytes') ~ '^[1-9][0-9]{0,9}$'
       AND (objects -> g ->> 'sha256') ~ '^[a-f0-9]{64}$')
   FROM unnest(generations) g)
$$;

-- One reviewed generations index: every GSS generation id, its registry object
-- key, size and SHA-256 as read from the R2 generations prefix, and its
-- expected number of DISTINCT source clips. Content-addressed by the digest of
-- the index file.
CREATE TABLE nas_cleanup_gss_generation_indexes (
 generations_sha256 text PRIMARY KEY CHECK (generations_sha256 ~ '^[a-f0-9]{64}$'),
 -- Ascending, distinct generation ids; `expected` maps each id to its count,
 -- `objects` each id to {object_key, size_bytes, sha256}.
 generations text[] NOT NULL,
 objects jsonb NOT NULL,
 expected jsonb NOT NULL,
 loaded_at timestamptz NOT NULL DEFAULT clock_timestamp(),
 CHECK (nas_cleanup_gss_index_valid(generations, expected, objects))
);

CREATE FUNCTION nas_cleanup_gss_index_immutable() RETURNS trigger LANGUAGE plpgsql AS $$ BEGIN
 RAISE EXCEPTION 'GSS generations indexes are append-only';
END $$;
CREATE TRIGGER nas_cleanup_gss_index_immutable BEFORE UPDATE OR DELETE ON nas_cleanup_gss_generation_indexes
 FOR EACH ROW EXECUTE FUNCTION nas_cleanup_gss_index_immutable();

-- One completed roster import: the roster digest, the generations index it was
-- checked against, the live public generation at that moment, the loaded
-- distinct clips of every generation, and the totals. The trigger refuses any
-- row whose counts differ from the index, so a stored row is proof that every
-- generation was imported completely.
CREATE TABLE nas_cleanup_gss_roster_loads (
 id bigserial PRIMARY KEY,
 roster_sha256 text NOT NULL CHECK (roster_sha256 ~ '^[a-f0-9]{64}$'),
 generations_sha256 text NOT NULL REFERENCES nas_cleanup_gss_generation_indexes(generations_sha256),
 live_generation text NOT NULL CHECK (live_generation ~ '^[a-z0-9-]{1,200}$'),
 counts jsonb NOT NULL CHECK (jsonb_typeof(counts) = 'object'),
 rows_expected bigint NOT NULL CHECK (rows_expected > 0),
 rows_loaded bigint NOT NULL CHECK (rows_loaded = rows_expected),
 clips bigint NOT NULL CHECK (clips > 0),
 added bigint NOT NULL CHECK (added >= 0),
 loaded_at timestamptz NOT NULL DEFAULT clock_timestamp()
);
CREATE INDEX nas_cleanup_gss_roster_loads_latest ON nas_cleanup_gss_roster_loads (id DESC);

CREATE FUNCTION guard_nas_cleanup_gss_load() RETURNS trigger LANGUAGE plpgsql AS $$
DECLARE idx nas_cleanup_gss_generation_indexes;
DECLARE prev nas_cleanup_gss_roster_loads;
DECLARE previdx nas_cleanup_gss_generation_indexes;
BEGIN
 IF TG_OP <> 'INSERT' THEN RAISE EXCEPTION 'GSS roster loads are append-only'; END IF;
 SELECT * INTO idx FROM nas_cleanup_gss_generation_indexes WHERE generations_sha256 = NEW.generations_sha256;
 IF NOT FOUND THEN RAISE EXCEPTION 'GSS generations index % is not loaded', NEW.generations_sha256; END IF;
 IF NOT (NEW.live_generation = ANY(idx.generations)) THEN
  RAISE EXCEPTION 'GSS roster load omits the live generation';
 END IF;
 -- Generations only grow and a recorded generation's registry never changes:
 -- compare with the previous completed load's index.
 SELECT * INTO prev FROM nas_cleanup_gss_roster_loads ORDER BY id DESC LIMIT 1;
 IF FOUND THEN
  SELECT * INTO previdx FROM nas_cleanup_gss_generation_indexes WHERE generations_sha256 = prev.generations_sha256;
  IF cardinality(idx.generations) < cardinality(previdx.generations)
   OR EXISTS (SELECT 1 FROM unnest(previdx.generations) g WHERE NOT (g = ANY(idx.generations))) THEN
   RAISE EXCEPTION 'GSS roster load drops a generation a previous load recorded';
  END IF;
  IF EXISTS (SELECT 1 FROM unnest(previdx.generations) g
             WHERE (idx.objects -> g ->> 'sha256') IS DISTINCT FROM (previdx.objects -> g ->> 'sha256')
                OR (idx.objects -> g ->> 'size_bytes') IS DISTINCT FROM (previdx.objects -> g ->> 'size_bytes')) THEN
   RAISE EXCEPTION 'GSS roster load changes a recorded generation registry';
  END IF;
 END IF;
 -- A non-numeric count fails the shape check below, never a cast.
 IF EXISTS (SELECT 1 FROM jsonb_each_text(NEW.counts) x(k, v) WHERE v !~ '^[0-9]{1,9}$') THEN
  RAISE EXCEPTION 'GSS roster load has a non-numeric count';
 END IF;
 IF (SELECT count(*) FROM jsonb_object_keys(NEW.counts)) <> cardinality(idx.generations)
  OR EXISTS (SELECT 1 FROM unnest(idx.generations) g
             WHERE coalesce(NEW.counts ->> g, '') !~ '^[0-9]{1,9}$'
                OR (NEW.counts ->> g)::bigint <> (idx.expected ->> g)::bigint)
  OR (SELECT coalesce(sum(v::bigint), 0) FROM jsonb_each_text(NEW.counts) x(k, v)) <> NEW.rows_loaded THEN
  RAISE EXCEPTION 'GSS roster load does not match its generations index';
 END IF;
 RETURN NEW;
END $$;
CREATE TRIGGER nas_cleanup_gss_load_complete BEFORE INSERT OR UPDATE OR DELETE ON nas_cleanup_gss_roster_loads
 FOR EACH ROW EXECUTE FUNCTION guard_nas_cleanup_gss_load();

-- The loader takes this lock exclusively; enabling a day plan and issuing a
-- day permit take it shared, so a roster import never races a permit.
CREATE FUNCTION nas_cleanup_gss_roster_lock(exclusive boolean) RETURNS void LANGUAGE plpgsql AS $$
BEGIN
 IF exclusive THEN PERFORM pg_advisory_xact_lock(7343226011280);
 ELSE PERFORM pg_advisory_xact_lock_shared(7343226011280); END IF;
END $$;

-- A later completed load covers an earlier pinned index when it names every
-- generation of it. Both indexes must be recorded.
CREATE FUNCTION nas_cleanup_gss_index_covers(pinned text, latest text) RETURNS boolean LANGUAGE sql STABLE AS $$
 SELECT EXISTS (SELECT 1 FROM nas_cleanup_gss_generation_indexes p WHERE p.generations_sha256 = pinned)
  AND EXISTS (SELECT 1 FROM nas_cleanup_gss_generation_indexes l WHERE l.generations_sha256 = latest)
  AND NOT EXISTS (SELECT 1 FROM nas_cleanup_gss_generation_indexes p, unnest(p.generations) g
   WHERE p.generations_sha256 = pinned
    AND NOT EXISTS (SELECT 1 FROM nas_cleanup_gss_generation_indexes l
     WHERE l.generations_sha256 = latest AND g = ANY(l.generations)))
$$;

-- Whether a recorded generations index names one generation.
CREATE FUNCTION nas_cleanup_gss_index_has(index_sha256 text, generation text) RETURNS boolean LANGUAGE sql STABLE AS $$
 SELECT EXISTS(SELECT 1 FROM nas_cleanup_gss_generation_indexes i
  WHERE i.generations_sha256 = index_sha256 AND generation = ANY(i.generations))
$$;

-- The plan pins, at admission, the generations index in force then; enable and
-- every permit require a completed load that still covers it. admitted_bytes
-- is the plan's admitted total, fixed at its first enable.
ALTER TABLE nas_cleanup_day_plans ADD COLUMN gss_index_sha256 text NOT NULL DEFAULT '';
ALTER TABLE nas_cleanup_day_plans ADD COLUMN admitted_bytes bigint CHECK (admitted_bytes IS NULL OR admitted_bytes > 0);

-- The pinned index is part of the immutable plan identity.
CREATE OR REPLACE FUNCTION guard_nas_cleanup_day_plan() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
 IF TG_OP = 'DELETE' OR ROW(NEW.account_id,NEW.connection_id,NEW.label,NEW.policy_sha256,NEW.plan_sha256,NEW.units,NEW.files,NEW.bytes,NEW.created_at,NEW.gss_index_sha256)
  IS DISTINCT FROM ROW(OLD.account_id,OLD.connection_id,OLD.label,OLD.policy_sha256,OLD.plan_sha256,OLD.units,OLD.files,OLD.bytes,OLD.created_at,OLD.gss_index_sha256)
  OR (OLD.mode='retired' AND NEW.mode<>'retired') THEN
  RAISE EXCEPTION 'NAS day cleanup plan identity is immutable';
 END IF;
 RETURN NEW;
END $$;

-- Global pilot budget: the cumulative trial bound and the spent totals, one
-- row. Every permit locks it FOR UPDATE and counts the unit at its full bytes
-- once, so retired, partial or expired units are never refunded.
CREATE TABLE nas_cleanup_day_pilot_bounds (
 singleton boolean PRIMARY KEY DEFAULT true CHECK(singleton),
 max_units bigint NOT NULL CHECK(max_units >= 1),
 max_bytes bigint NOT NULL CHECK(max_bytes >= 1),
 spent_units bigint NOT NULL DEFAULT 0 CHECK(spent_units >= 0),
 spent_bytes bigint NOT NULL DEFAULT 0 CHECK(spent_bytes >= 0),
 updated_at timestamptz NOT NULL DEFAULT clock_timestamp()
);
-- Small first trial, matching the preparer's and runner's defaults.
INSERT INTO nas_cleanup_day_pilot_bounds(max_units, max_bytes) VALUES(5, 10000000000);

-- One row per day unit ever permitted: the pilot charges it at its full bytes
-- once. Append-only, so a resumed, retired or partial unit is never charged or
-- refunded again.
CREATE TABLE nas_cleanup_day_pilot_charges (
 unit_id bigint PRIMARY KEY,
 bytes bigint NOT NULL CHECK(bytes > 0),
 charged_at timestamptz NOT NULL DEFAULT clock_timestamp()
);
CREATE FUNCTION nas_cleanup_day_pilot_charges_immutable() RETURNS trigger LANGUAGE plpgsql AS $$ BEGIN
 RAISE EXCEPTION 'day pilot charges are append-only';
END $$;
CREATE TRIGGER nas_cleanup_day_pilot_charges_guard BEFORE UPDATE OR DELETE ON nas_cleanup_day_pilot_charges
 FOR EACH ROW EXECUTE FUNCTION nas_cleanup_day_pilot_charges_immutable();

CREATE TABLE nas_cleanup_day_pilot_bound_changes (
 id bigserial PRIMARY KEY,
 max_units bigint NOT NULL CHECK(max_units >= 1),
 max_bytes bigint NOT NULL CHECK(max_bytes >= 1),
 actor text NOT NULL CHECK(btrim(actor) <> '' AND octet_length(actor) <= 200),
 reason text NOT NULL CHECK(btrim(reason) <> '' AND octet_length(reason) <= 500),
 changed_at timestamptz NOT NULL DEFAULT clock_timestamp()
);
-- The bound may only be raised, spent totals only grow, and a raise is an
-- explicit operator action recorded with its actor and reason.
CREATE FUNCTION guard_nas_cleanup_day_pilot_bound() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
 IF NEW.singleton <> OLD.singleton OR NEW.max_units < OLD.max_units OR NEW.max_bytes < OLD.max_bytes
  OR NEW.spent_units < OLD.spent_units OR NEW.spent_bytes < OLD.spent_bytes THEN
  RAISE EXCEPTION 'the day pilot bound may only be raised and spent totals never fall';
 END IF;
 IF (NEW.max_units, NEW.max_bytes) IS DISTINCT FROM (OLD.max_units, OLD.max_bytes)
  AND NOT EXISTS(SELECT 1 FROM nas_cleanup_day_pilot_bound_changes c
                 WHERE c.max_units = NEW.max_units AND c.max_bytes = NEW.max_bytes) THEN
  RAISE EXCEPTION 'raising the day pilot bound needs a recorded actor and reason';
 END IF;
 RETURN NEW;
END $$;
CREATE TRIGGER nas_cleanup_day_pilot_bound_guard BEFORE UPDATE ON nas_cleanup_day_pilot_bounds
 FOR EACH ROW EXECUTE FUNCTION guard_nas_cleanup_day_pilot_bound();
