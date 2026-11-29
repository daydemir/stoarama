-- GSS roster completeness for the non-Keep-Everything NAS day lane.
--
-- Owner (Deniz, Nov 29): protect the source objects of ALL GSS delivery
-- generations. A row in nas_cleanup_gss_source_holds (0261) is a hold, not
-- proof that the roster was imported completely: a single row must never
-- enable deletion. The loader (stoaramactl nas-gss-source-holds load) now
-- takes the reviewed generations index as well as the roster, records one
-- completion row per import with the roster digest and the per-generation
-- counts, and this migration lets a day plan pin the index it admitted under.

-- A non-subquery CHECK helper: sizes, distinctness and one expected count per
-- generation, each a positive integer.
CREATE FUNCTION nas_cleanup_gss_index_valid(generations text[], expected jsonb) RETURNS boolean LANGUAGE sql IMMUTABLE AS $$
 SELECT cardinality(generations) BETWEEN 1 AND 100000
  AND jsonb_typeof(expected) = 'object'
  AND (SELECT count(*) FROM jsonb_object_keys(expected)) = cardinality(generations)
  AND (SELECT bool_and(coalesce(v ~ '^[1-9][0-9]{0,8}$', false)) FROM jsonb_each_text(expected) x(k, v))
  AND (SELECT bool_and(g <> '' AND g = btrim(g) AND octet_length(g) <= 200) FROM unnest(generations) g)
  AND (SELECT count(DISTINCT g) FROM unnest(generations) g) = cardinality(generations)
  AND (SELECT bool_and(expected ? g) FROM unnest(generations) g)
$$;

-- One reviewed generations index: every GSS generation id and its expected
-- number of source rows. Content-addressed by the digest of the index file.
CREATE TABLE nas_cleanup_gss_generation_indexes (
 generations_sha256 text PRIMARY KEY CHECK (generations_sha256 ~ '^[a-f0-9]{64}$'),
 -- Ascending, distinct generation ids; `expected` maps each id to its count.
 generations text[] NOT NULL,
 expected jsonb NOT NULL,
 loaded_at timestamptz NOT NULL DEFAULT clock_timestamp(),
 CHECK (nas_cleanup_gss_index_valid(generations, expected))
);

CREATE FUNCTION nas_cleanup_gss_index_immutable() RETURNS trigger LANGUAGE plpgsql AS $$ BEGIN
 RAISE EXCEPTION 'GSS generations indexes are append-only';
END $$;
CREATE TRIGGER nas_cleanup_gss_index_immutable BEFORE UPDATE OR DELETE ON nas_cleanup_gss_generation_indexes
 FOR EACH ROW EXECUTE FUNCTION nas_cleanup_gss_index_immutable();

-- One completed roster import: the roster digest, the generations index it was
-- checked against, the loaded count of every generation, and the totals. The
-- trigger refuses any row whose counts differ from the index, so a stored row
-- is proof that every generation was imported completely.
CREATE TABLE nas_cleanup_gss_roster_loads (
 id bigserial PRIMARY KEY,
 roster_sha256 text NOT NULL CHECK (roster_sha256 ~ '^[a-f0-9]{64}$'),
 generations_sha256 text NOT NULL REFERENCES nas_cleanup_gss_generation_indexes(generations_sha256),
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
BEGIN
 IF TG_OP <> 'INSERT' THEN RAISE EXCEPTION 'GSS roster loads are append-only'; END IF;
 SELECT * INTO idx FROM nas_cleanup_gss_generation_indexes WHERE generations_sha256 = NEW.generations_sha256;
 IF NOT FOUND THEN RAISE EXCEPTION 'GSS generations index % is not loaded', NEW.generations_sha256; END IF;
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
