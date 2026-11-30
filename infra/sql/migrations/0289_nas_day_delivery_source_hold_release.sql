-- Release exactly the stale `delivery_nas_source_holds` rows that block the
-- non-Keep-Everything NAS day lane, and nothing else.
--
-- Owner (Deniz, Nov 28/29): "Live + 1 rollback"; keep-20 on the NAS, stitched
-- on R2, Best-14 on R2 (and on the NAS via keep-20); keep-everything untouched.
-- Chief of staff (Mooney, Nov 30): "Base holds (1.13 TB, delivery_nas_source_holds
-- for the Aug/Sep goodplus and nightly-v2 generations, not live/rollback):
-- approved … Reviewed migration that releases only those exact holds; KE and
-- keep-20 stay protected regardless."
--
-- 0189 makes delivery_nas_source_holds immutable on purpose: a row is never
-- edited or deleted, and only a separately reviewed act may stop it holding.
-- This migration is that act, and it is append-only like 0225's exemptions and
-- 0184's R2 releases: one reviewed list digest, one append-only release row per
-- clip, no update and no delete anywhere. The hold row itself stays.
--
-- What a released row stops doing: exactly one clause of
-- nas_cleanup_day_clip_held_base (0281) - the delivery source hold the NAS day
-- lane reads. Every other refusal is unchanged: incident holds, delivery path,
-- content and object-key holds, the GSS live/rollback rule (0284), the Keep
-- Everything predicate (0259) and the keep-20/Best-14 windows. The shared
-- delivery_nas_held() predicate (0191) that the R2 lanes and the delivery page
-- read is NOT changed: those lanes keep refusing a released row, so this is a
-- NAS day lane release and not a page or R2 retirement.
--
-- The approval names three delivery families, and nothing else may ride along. A
-- clip is released only when every R2 object that actually causes its hold -
-- 0189's own contributors: its held raw key, a held output naming it a source,
-- or an output naming it a source that the dependency ledger records - is one of
-- exactly the two goodplus generations and nightly-collation-v2. A clip with no
-- attributable contributing object, and any contributing object from another
-- family or with no recorded generation, refuses the row even when it is
-- provably nonlive: "stale" is not the same as "approved", and an unidentified
-- source is never assumed approved.
--
-- Best-14 is the authoritative GSS ledger (#704's ledger, 0287), never a window
-- derived from keep-20. The pinned keep-20 rows are about three weeks off the
-- ledger for 12 streams; 17268 and 17251, for example, have ledger Best-14 days
-- 09-25..09-30 while their pinned keep-20 window starts 10-01, so a derived
-- check calls those days clean.
--
-- Both reads are the shared live authority, not a local derivation:
--   * the ledger load is `nas_cleanup_best14_current()` (0290): the latest load
--     for the generation the public delivery pin serves. A load for another
--     generation, or none at all, is not authority, so it refuses.
--   * the keep window is `delivery_nas_source_hold_window()`, read from the same
--     `nas_media_keep20_effective_windows` the server, preparer and runner read:
--     per stream, the served ledger's first day -3 through last day +3 local.
-- Absent authority refuses. There is no fallback to `max(id)` and none to the
-- frozen `nas_media_keep20_windows` pin.
--
-- Migration number: #704 lands 0286-0288, so this file is 0289 and depends on
-- 0287's ledger migration. It reads the ledger and publishes/deploys nothing.
-- The only merge conflict with #704 is the adjacent usage text in main.go: keep
-- both command lines, they are independent entries in the same switch and list.

-- The ledger is read late-bound, so this migration applies whether or not #704
-- has landed yet; every release refuses while the ledger or its authoritative
-- load is missing, so a schema without it can never release a Best-14 day.
CREATE FUNCTION delivery_nas_source_hold_best14_available() RETURNS boolean LANGUAGE sql STABLE AS $$
 SELECT to_regclass('nas_cleanup_best14_loads') IS NOT NULL
  AND to_regclass('nas_cleanup_best14_days') IS NOT NULL
$$;

-- The authoritative completed ledger load: the latest load for the generation
-- the public delivery pin serves (0290's nas_cleanup_best14_current), or NULL
-- when #704/0290 is absent. It is deliberately NOT max(id): a later load for
-- another generation is history, and a release must never be decided by a
-- ledger the page does not serve. An absent authority answers NULL, which every
-- caller below turns into a refusal.
CREATE FUNCTION delivery_nas_source_hold_best14_load() RETURNS bigint LANGUAGE plpgsql STABLE AS $$
DECLARE id bigint;
BEGIN
 IF NOT delivery_nas_source_hold_best14_available() THEN RETURN NULL; END IF;
 IF to_regclass('nas_cleanup_best14_days') IS NULL THEN RETURN NULL; END IF;
 BEGIN
  EXECUTE 'SELECT nas_cleanup_best14_current()' INTO id;
 EXCEPTION WHEN undefined_function THEN
  RETURN NULL;
 END;
 RETURN id;
END $$;

-- Whether the authoritative load names this stream at all. An absent load
-- refuses: a stream with no served ledger has no provable Best-14 set, and a
-- pinned or last-load derivation is never a substitute for it.
CREATE FUNCTION delivery_nas_source_hold_best14_stream(stream bigint) RETURNS boolean LANGUAGE plpgsql STABLE AS $$
DECLARE load_id bigint; found boolean;
BEGIN
 load_id := delivery_nas_source_hold_best14_load();
 IF load_id IS NULL THEN RETURN false; END IF;
 EXECUTE 'SELECT EXISTS(SELECT 1 FROM nas_cleanup_best14_days WHERE load_id=$1 AND stream_id=$2)'
  INTO found USING load_id, stream;
 RETURN found;
END $$;

-- Whether the authoritative load names this exact stream-day.
CREATE FUNCTION delivery_nas_source_hold_best14_day(stream bigint, day date) RETURNS boolean LANGUAGE plpgsql STABLE AS $$
DECLARE load_id bigint; found boolean;
BEGIN
 load_id := delivery_nas_source_hold_best14_load();
 IF load_id IS NULL THEN RETURN false; END IF;
 EXECUTE 'SELECT EXISTS(SELECT 1 FROM nas_cleanup_best14_days WHERE load_id=$1 AND stream_id=$2 AND local_date=$3)'
  INTO found USING load_id, stream, day;
 RETURN found;
END $$;

-- One stream's live keep window from the same shared authority the server, the
-- preparer and the runner read (0290's nas_cleanup_day_window over
-- nas_media_keep20_effective_windows): the served generation's Best-14 days plus
-- three local days on each end, and the stream's own keep_everything pin. No
-- rows means the served ledger does not name the stream, so every caller keeps
-- it. The frozen nas_media_keep20_windows pin is not a window here: it is
-- history and stream identity only, and it is never a fallback.
CREATE FUNCTION delivery_nas_source_hold_window(stream bigint)
RETURNS TABLE (timezone text, start_at timestamptz, end_at timestamptz, keep_everything boolean)
LANGUAGE plpgsql STABLE AS $$
BEGIN
 IF to_regclass('nas_media_keep20_effective_windows') IS NULL THEN RETURN; END IF;
 RETURN QUERY EXECUTE 'SELECT w.timezone,w.start_at_effective,w.end_at_effective,w.keep_everything
  FROM nas_media_keep20_effective_windows w WHERE w.stream_id=$1' USING stream;
END $$;

-- The approved delivery families: exactly the two goodplus generations and
-- nightly-collation-v2, as the `joined/<generation>/objects/<sha>.mp4` keys the
-- delivery page and the collated outputs use. The `-generation-N` part of the
-- id is matched, so a future generation-N+1 never rides on an approved prefix.
CREATE FUNCTION delivery_nas_source_hold_release_approved(key text) RETURNS boolean LANGUAGE sql IMMUTABLE AS $$
 SELECT key LIKE 'joined/goodplus-20260821-generation-%/objects/%'
  OR key LIKE 'joined/goodplus-20260911-generation-%/objects/%'
  OR key LIKE 'joined/nightly-collation-v2/objects/%'
$$;

-- Exactly the R2 objects that CAUSE this clip's delivery source hold, i.e.
-- 0189's own three contributors in refresh_delivery_nas_source_holds(), and
-- nothing else. A raw key that no hold names, or an output of the same
-- recording that carries no hold, protects nothing and is not part of the set:
-- it can neither qualify nor disqualify the clip's footage for approval.
--  * the clip's own catalogued object, when a delivery keep hold names that
--    exact bucket and key;
--  * the object of an output that names the clip a source and is itself a held
--    key;
--  * the object of an output that names the clip a source and is recorded in
--    the delivery dependency ledger for its own hour's recording.
-- Every branch is index-driven: the clip and its hold by primary key, the
-- outputs by 0201's GIN index over source_clip_ids, the dependency row by its
-- output primary key.
CREATE FUNCTION delivery_nas_source_hold_clip_objects(clip bigint)
RETURNS TABLE (object_key text) LANGUAGE sql STABLE AS $$
 SELECT c.object_key
 FROM recording_clips c
 JOIN delivery_keep_holds h ON h.bucket = c.bucket AND h.object_key = c.object_key
 WHERE c.id = clip AND coalesce(c.object_key,'') <> ''
 UNION
 SELECT o.object_key
 FROM recording_collation_outputs o
 JOIN delivery_keep_holds h ON h.object_key = o.object_key
 WHERE o.source_clip_ids @> ARRAY[clip] AND coalesce(o.object_key,'') <> ''
 UNION
 SELECT o.object_key
 FROM recording_collation_outputs o
 JOIN recording_collation_hours h ON h.id = o.collation_hour_id
 JOIN delivery_keep_output_dependencies d ON d.output_id = o.id AND d.recording_id = h.recording_id
 WHERE o.source_clip_ids @> ARRAY[clip] AND coalesce(o.object_key,'') <> ''
$$;

-- One reviewed release list, by digest. The digest covers the exact clip ids the
-- pinned file names, so a release can only ever run the list an owner approved,
-- and it is bound to the row set itself rather than to a count. gss_load_id,
-- live and rollback are the roster load the list was built against: if the load
-- or the pin has moved, the release refuses.
CREATE TABLE delivery_nas_source_hold_release_rosters (
 roster_sha256 text PRIMARY KEY CHECK(roster_sha256 ~ '^[a-f0-9]{64}$'),
 gss_load_id bigint NOT NULL CHECK(gss_load_id > 0),
 live_generation text NOT NULL CHECK(live_generation ~ '^[a-z0-9-]{1,200}$'),
 rollback_generation text NOT NULL DEFAULT '' CHECK(rollback_generation = '' OR rollback_generation ~ '^[a-z0-9-]{1,200}$'),
 -- The reviewed file as canonical newline-joined clip ids; the digest is
 -- sha256 over exactly these bytes. Stored so the bound set is auditable and a
 -- later statement can prove it releases the very rows the digest names.
 clip_ids text NOT NULL CHECK(clip_ids <> '' AND octet_length(clip_ids) <= 4194304
  AND clip_ids ~ '^[1-9][0-9]*(\n[1-9][0-9]*)*$'),
 clips bigint NOT NULL CHECK(clips > 0),
 decision text NOT NULL CHECK(btrim(decision) <> '' AND octet_length(decision) <= 2000),
 created_at timestamptz NOT NULL DEFAULT clock_timestamp(),
 CONSTRAINT delivery_nas_source_hold_release_roster_digest
  CHECK(roster_sha256 = encode(sha256(convert_to(clip_ids,'UTF8')),'hex')),
 CONSTRAINT delivery_nas_source_hold_release_roster_count
  CHECK(clips = array_length(string_to_array(clip_ids, chr(10)),1))
);

-- One row per released clip. Append-only: a release is never rewritten or
-- withdrawn, and the clip keeps its delivery_nas_source_holds row so the other
-- lanes' refusal and the audit trail stay intact.
CREATE TABLE delivery_nas_source_hold_releases (
 clip_id bigint PRIMARY KEY REFERENCES delivery_nas_source_holds(clip_id),
 roster_sha256 text NOT NULL REFERENCES delivery_nas_source_hold_release_rosters(roster_sha256),
 released_at timestamptz NOT NULL DEFAULT clock_timestamp()
);
CREATE INDEX delivery_nas_source_hold_releases_roster ON delivery_nas_source_hold_releases (roster_sha256);

CREATE FUNCTION guard_delivery_nas_source_hold_release_immutable() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
 RAISE EXCEPTION 'delivery source hold releases are append-only';
END $$;
DO $$ DECLARE t text; BEGIN
 FOREACH t IN ARRAY ARRAY['delivery_nas_source_hold_release_rosters','delivery_nas_source_hold_releases'] LOOP
  EXECUTE format('CREATE TRIGGER %s_immutable BEFORE UPDATE OR DELETE ON %I FOR EACH ROW EXECUTE FUNCTION guard_delivery_nas_source_hold_release_immutable()',t,t);
  EXECUTE format('CREATE TRIGGER %s_no_truncate BEFORE TRUNCATE ON %I FOR EACH STATEMENT EXECUTE FUNCTION guard_delivery_nas_source_hold_release_immutable()',t,t);
  EXECUTE format('ALTER TABLE %I ENABLE ALWAYS TRIGGER %s_immutable',t,t);
  EXECUTE format('ALTER TABLE %I ENABLE ALWAYS TRIGGER %s_no_truncate',t,t);
 END LOOP;
END $$;

CREATE FUNCTION delivery_nas_source_hold_released(clip bigint) RETURNS boolean LANGUAGE sql STABLE AS $$
 SELECT EXISTS(SELECT 1 FROM delivery_nas_source_hold_releases r WHERE r.clip_id=clip)
$$;

-- The roster load in force: its id, index digest and live generation, with the
-- rollback either recorded or derived from the previous distinct live generation
-- exactly as 0282/0284 derive it. A moved load or moved pin makes every release
-- against an older list refuse.
CREATE FUNCTION delivery_nas_source_hold_release_current(
 p_id OUT bigint, p_generations OUT text, p_live OUT text, p_rollback OUT text)
RETURNS SETOF record LANGUAGE sql STABLE AS $$
 SELECT l.id, l.generations_sha256, l.live_generation,
  coalesce(nullif(l.rollback_generation, ''), coalesce((
   SELECT p.live_generation FROM nas_cleanup_gss_roster_loads p
   WHERE p.id < l.id AND p.live_generation <> l.live_generation
   ORDER BY p.id DESC LIMIT 1), ''))
 FROM nas_cleanup_gss_roster_loads l ORDER BY l.id DESC LIMIT 1
$$;

-- Every current delivery source hold and the single reason it may not be
-- released, or NULL when it may. One definition serves both the read-only list
-- the controller loads and the insert guard, so a list can never name a row the
-- guard would refuse.
CREATE VIEW delivery_nas_source_hold_release_checks AS
WITH load AS (
 SELECT * FROM delivery_nas_source_hold_release_current()
), clips AS (
 SELECT h.clip_id, c.id AS catalogued, c.clip_start_at, c.clip_end_at,
  r.stream_id, w.timezone, w.start_at, w.end_at, w.keep_everything,
  -- The same local first/last keep days the server's cleanupDayOutside uses.
  (w.start_at AT TIME ZONE w.timezone)::date AS keep_first,
  ((w.end_at - interval '1 microsecond') AT TIME ZONE w.timezone)::date AS keep_last
 FROM delivery_nas_source_holds h
 LEFT JOIN recording_clips c ON c.id = h.clip_id
 LEFT JOIN recordings r ON r.id = c.recording_id
 LEFT JOIN LATERAL delivery_nas_source_hold_window(r.stream_id) w ON true
), bounds AS (
 SELECT x.*,
  CASE WHEN x.timezone IS NOT NULL AND x.clip_start_at IS NOT NULL
    AND x.clip_end_at IS NOT NULL AND x.clip_end_at > x.clip_start_at
   THEN (x.clip_start_at AT TIME ZONE x.timezone)::date END AS first_day,
  CASE WHEN x.timezone IS NOT NULL AND x.clip_start_at IS NOT NULL
    AND x.clip_end_at IS NOT NULL AND x.clip_end_at > x.clip_start_at
   THEN ((x.clip_end_at - interval '1 microsecond') AT TIME ZONE x.timezone)::date END AS last_day
 FROM clips x
), days AS (
 -- Every local day the clip touches. A clip without usable bounds generates
 -- none and is refused by the bounds clause below. One claiming an implausible
 -- span also generates none, and the overlong clause below refuses it by name
 -- rather than letting it drop out of this set and look clean.
 SELECT b.clip_id, b.keep_first, b.keep_last, g::date AS day
 FROM bounds b
 CROSS JOIN LATERAL generate_series(b.first_day, b.last_day, interval '1 day') g
 WHERE b.first_day IS NOT NULL AND b.last_day <= b.first_day + 400
), inside_keep20 AS (
 -- The day lane's own rule (cleanupDayOutside): a whole local day outside the
 -- window with a full guard day on either side.
 SELECT DISTINCT clip_id FROM days WHERE NOT (day <= keep_first - 2 OR day >= keep_last + 2)
), best14_named AS (
 SELECT b.clip_id FROM bounds b WHERE delivery_nas_source_hold_best14_stream(b.stream_id)
), inside_best14 AS (
 -- The ledger's own days, never a window derived from keep-20.
 SELECT DISTINCT x.clip_id FROM days x
 JOIN clips c ON c.clip_id = x.clip_id
 WHERE delivery_nas_source_hold_best14_day(c.stream_id, x.day)
)
SELECT x.clip_id,
 CASE
  WHEN x.catalogued IS NULL THEN 'the clip is not catalogued'
  WHEN NOT EXISTS (SELECT 1 FROM load) THEN 'there is no completed GSS roster load'
  WHEN NOT EXISTS (SELECT 1 FROM gss_public_generation_pin p, load l WHERE p.generation = l.p_live)
   THEN 'the public delivery pin does not serve the load''s live generation'
  WHEN x.stream_id IS NULL THEN 'the clip has no catalogued stream'
  WHEN x.timezone IS NULL THEN 'the stream is not named by the live served-generation keep window'
  WHEN x.keep_everything THEN 'the stream is Keep Everything'
  WHEN x.clip_start_at IS NULL OR x.clip_end_at IS NULL OR x.clip_end_at <= x.clip_start_at
   THEN 'the clip has no catalogued bounds'
  -- Explicit, so an overlong interval can never look clean by generating no days.
  WHEN x.clip_end_at > x.clip_start_at + interval '400 days'
   THEN 'the clip interval is longer than 400 days'
  -- The approval names exact generations, so the clip must be attributed: an
  -- unattributed hold is never assumed older here.
  WHEN NOT EXISTS (SELECT 1 FROM nas_cleanup_gss_source_generation_clips g WHERE g.clip_id = x.clip_id)
   THEN 'the clip has no recorded GSS generation attribution'
  WHEN EXISTS (SELECT 1 FROM nas_cleanup_gss_source_generation_clips g
   WHERE g.clip_id = x.clip_id AND NOT EXISTS (
    SELECT 1 FROM nas_cleanup_gss_generation_indexes i, load l
    WHERE i.generations_sha256 = l.p_generations AND g.generation = ANY(i.generations)))
   THEN 'the clip sources a generation the load''s index does not name'
  -- The lane's own live/rollback authority (0282/0284): no rows means provably
  -- neither a live nor a rollback source, and it fails closed on a moved pin, a
  -- missing load, a short recorded count or a generation the roster did not
  -- attribute.
  WHEN EXISTS (SELECT 1 FROM nas_cleanup_day_gss_live(x.clip_id))
   THEN 'the clip is not proven to be neither a live nor a rollback GSS source'
  -- The approval's exact families and nothing else.
  WHEN NOT EXISTS (SELECT 1 FROM delivery_nas_source_hold_clip_objects(x.clip_id))
   THEN 'no source object is attributable for the clip'
  WHEN EXISTS (SELECT 1 FROM delivery_nas_source_hold_clip_objects(x.clip_id) o
   WHERE NOT delivery_nas_source_hold_release_approved(o.object_key))
   THEN 'a source object is outside the approved delivery generations'
  -- The authoritative ledger must name the stream. A missing or unknown ledger
  -- refuses instead of falling back to a derived window.
  WHEN NOT EXISTS (SELECT 1 FROM best14_named n WHERE n.clip_id = x.clip_id)
   THEN 'the stream is not named by the authoritative Best-14 ledger'
  WHEN x.clip_start_at < x.end_at AND x.clip_end_at > x.start_at
   THEN 'the clip intersects the keep-20 window'
  WHEN x.clip_id IN (SELECT clip_id FROM inside_keep20)
   THEN 'a day of the clip is inside the keep-20 window or its guard band'
  WHEN x.clip_id IN (SELECT clip_id FROM inside_best14)
   THEN 'a day of the clip is inside the authoritative Best-14 selection'
  ELSE NULL
 END AS refusal
FROM clips x;

-- A roster names the load and pin in force when it is recorded: re-running the
-- same list is a no-op, and any other digest for another load, generation pair or
-- clip set refuses.
CREATE FUNCTION guard_delivery_nas_source_hold_release_roster() RETURNS trigger LANGUAGE plpgsql AS $$
DECLARE cur record;
BEGIN
 IF EXISTS(SELECT 1 FROM delivery_nas_source_hold_release_rosters r WHERE r.roster_sha256 = NEW.roster_sha256
  AND r.gss_load_id = NEW.gss_load_id AND r.live_generation = NEW.live_generation
  AND r.rollback_generation = NEW.rollback_generation AND r.clip_ids = NEW.clip_ids) THEN
  RETURN NEW;
 END IF;
 IF EXISTS(SELECT 1 FROM delivery_nas_source_hold_release_rosters r WHERE r.roster_sha256 = NEW.roster_sha256) THEN
  RAISE EXCEPTION 'a release list digest already names another load, generation pair or clip set';
 END IF;
 SELECT * INTO cur FROM delivery_nas_source_hold_release_current();
 IF NOT FOUND THEN
  RAISE EXCEPTION 'a delivery source hold release needs a completed GSS roster load';
 END IF;
 IF NEW.gss_load_id <> cur.p_id OR NEW.live_generation <> cur.p_live OR NEW.rollback_generation <> cur.p_rollback THEN
  RAISE EXCEPTION 'the release list was built against another GSS roster load or generation pair';
 END IF;
 IF NOT EXISTS (SELECT 1 FROM gss_public_generation_pin p WHERE p.generation = cur.p_live) THEN
  RAISE EXCEPTION 'the public delivery pin no longer serves the load''s live generation';
 END IF;
 RETURN NEW;
END $$;
CREATE TRIGGER delivery_nas_source_hold_release_roster_guard BEFORE INSERT
 ON delivery_nas_source_hold_release_rosters FOR EACH ROW
 EXECUTE FUNCTION guard_delivery_nas_source_hold_release_roster();

-- A roster import and a release never interleave: an import needs this lock
-- exclusively, a release holds it shared to its commit.
CREATE FUNCTION fence_delivery_nas_source_hold_release() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
 PERFORM nas_cleanup_gss_roster_lock(false);
 RETURN NULL;
END $$;
CREATE TRIGGER delivery_nas_source_hold_release_fence BEFORE INSERT
 ON delivery_nas_source_hold_release_rosters FOR EACH STATEMENT
 EXECUTE FUNCTION fence_delivery_nas_source_hold_release();
CREATE TRIGGER delivery_nas_source_hold_release_row_fence BEFORE INSERT
 ON delivery_nas_source_hold_releases FOR EACH STATEMENT
 EXECUTE FUNCTION fence_delivery_nas_source_hold_release();

-- Every row the statement names must be eligible, and the statement must name
-- exactly the roster's rows: the clip ids are compared as a set against the
-- recorded text, so a short, padded or reordered statement refuses and a new row
-- can never ride along with a recorded roster. The roster's load, live and
-- rollback must still be the load and pin in force, so a later statement cannot
-- evade a moved load by naming an old roster. One refusal aborts the whole
-- statement, so a batch that names one bad row releases nothing.
CREATE FUNCTION guard_delivery_nas_source_hold_release() RETURNS trigger LANGUAGE plpgsql AS $$
DECLARE digest text; roster record; cur record; bad bigint; reason text; missing bigint; named bigint;
BEGIN
 SELECT count(DISTINCT n.roster_sha256), min(n.roster_sha256) INTO named, digest FROM new_rows n;
 IF named = 0 THEN RETURN NULL; END IF;
 IF named > 1 THEN
  RAISE EXCEPTION 'one delivery source hold release statement names one roster';
 END IF;
 SELECT r.* INTO roster FROM delivery_nas_source_hold_release_rosters r WHERE r.roster_sha256 = digest;
 IF NOT FOUND THEN
  RAISE EXCEPTION 'the release statement names no recorded roster';
 END IF;
 -- The exact reviewed set, as a set: neither a subset, a superset, nor a
 -- reordering can pass.
 SELECT count(*) INTO missing FROM (
  SELECT id FROM unnest(string_to_array(roster.clip_ids, chr(10))::bigint[]) id
  EXCEPT SELECT n.clip_id FROM new_rows n
 ) x;
 IF missing > 0 OR (SELECT count(*) FROM new_rows n)
  <> (SELECT count(*) FROM unnest(string_to_array(roster.clip_ids, chr(10))::bigint[]) id) THEN
  RAISE EXCEPTION 'the release statement does not name exactly the % rows its roster records', roster.clips;
 END IF;
 -- The roster is still the load and pin in force.
 SELECT * INTO cur FROM delivery_nas_source_hold_release_current();
 IF NOT FOUND OR roster.gss_load_id <> cur.p_id OR roster.live_generation <> cur.p_live
  OR roster.rollback_generation <> cur.p_rollback THEN
  RAISE EXCEPTION 'the release list was built against a GSS roster load or generation pair that is no longer in force';
 END IF;
 IF NOT EXISTS (SELECT 1 FROM gss_public_generation_pin p WHERE p.generation = cur.p_live) THEN
  RAISE EXCEPTION 'the public delivery pin no longer serves the load''s live generation';
 END IF;
 SELECT n.clip_id, c.refusal INTO bad, reason
 FROM new_rows n
 JOIN delivery_nas_source_hold_release_checks c ON c.clip_id = n.clip_id
 WHERE c.refusal IS NOT NULL
 LIMIT 1;
 IF bad IS NOT NULL THEN
  RAISE EXCEPTION 'delivery source hold release refused for clip %: %', bad, reason;
 END IF;
 RETURN NULL;
END $$;
CREATE TRIGGER delivery_nas_source_hold_release_guard AFTER INSERT
 ON delivery_nas_source_hold_releases REFERENCING NEW TABLE AS new_rows FOR EACH STATEMENT
 EXECUTE FUNCTION guard_delivery_nas_source_hold_release();

-- The day lane's delivery check for a raw clip: 0191's delivery_nas_held with
-- its k='raw' branch minus the delivery source hold clause, which is decided by
-- the release above. Path, content and object-key holds are unchanged.
CREATE FUNCTION nas_cleanup_day_delivery_held(clip bigint) RETURNS boolean LANGUAGE sql STABLE AS $$
 SELECT EXISTS(SELECT 1 FROM recording_clips c WHERE c.id=clip AND (
  EXISTS(SELECT 1 FROM delivery_keep_holds h WHERE h.relative_path<>''
   AND h.relative_path IN (c.display_path,regexp_replace(c.display_path,'^joined/','')))
  OR EXISTS(SELECT 1 FROM delivery_keep_holds h WHERE h.sha256<>''
   AND h.sha256=lower(c.sha256) AND h.size_bytes=c.size_bytes)
  OR EXISTS(SELECT 1 FROM delivery_keep_holds h WHERE h.bucket=c.bucket AND h.object_key=c.object_key)))
$$;

-- The day lane's base predicate (0281), narrowed by exactly one clause: a
-- released delivery source hold no longer holds. Every other branch is 0281's,
-- unchanged - incident holds, the raw delivery check and the Keep Everything
-- predicate (0259). The release is a reviewed one-time act, not a standing
-- exemption: the hold row stays, so the R2 lanes and the delivery page keep
-- refusing the clip, and a later roster load that names it a live or rollback
-- source re-holds it through nas_cleanup_day_gss_live at the next day check.
CREATE OR REPLACE FUNCTION nas_cleanup_day_clip_held_base(clip bigint, keep_everything boolean) RETURNS boolean LANGUAGE sql STABLE AS $$
 SELECT CASE WHEN keep_everything THEN nas_cleanup_day_ke_clip_held(clip) ELSE
  EXISTS(SELECT 1 FROM nas_cleanup_incident_sources h WHERE h.clip_id=clip)
  OR EXISTS(SELECT 1 FROM nas_cleanup_incident_files h WHERE h.kind='raw' AND h.source_id=clip)
  OR EXISTS(SELECT 1 FROM delivery_nas_source_holds h WHERE h.clip_id=clip
   AND NOT delivery_nas_source_hold_released(clip))
  OR nas_cleanup_day_delivery_held(clip) END
$$;
