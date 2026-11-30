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
-- Everything predicate (0259) and the keep-20/Best-14 windows (Go). The shared
-- delivery_nas_held() predicate (0191) that the R2 lanes and the delivery page
-- read is NOT changed: those lanes keep refusing a released row, so this is a
-- NAS day lane release and not a page or R2 retirement.
--
-- A row may be released only when every one of these holds at insert time, and
-- any row that fails refuses the whole release:
--  * the clip still carries a delivery source hold;
--  * a completed GSS roster load exists, its generations index is recorded, and
--    gss_public_generation_pin still serves that load's live generation;
--  * every generation the roster attributed the clip to is neither its live nor
--    its rollback generation, proved by 0282/0284's own live/rollback authority
--    (nas_cleanup_day_gss_live), which fails closed on a moved pin, a missing or
--    short load and any generation it could not attribute;
--  * the clip has catalogued bounds and its stream has a pinned keep-20 window
--    that is not keep-everything;
--  * no day of the clip lies inside the keep-20 window or its guard band, none
--    lies inside the pinned Best-14 window, and the clip's own interval does not
--    intersect the keep-20 window (the day lane refuses that clip too).

-- One reviewed release list, by digest. The digest covers the exact bytes of the
-- pinned file the controller loaded, so a release can only ever run the list an
-- owner approved. gss_load_id/live/rollback are the roster load the list was
-- built against: if the load or the pin has moved, the release refuses.
CREATE TABLE delivery_nas_source_hold_release_rosters (
 roster_sha256 text PRIMARY KEY CHECK(roster_sha256 ~ '^[a-f0-9]{64}$'),
 gss_load_id bigint NOT NULL CHECK(gss_load_id > 0),
 live_generation text NOT NULL CHECK(live_generation ~ '^[a-z0-9-]{1,200}$'),
 rollback_generation text NOT NULL DEFAULT '' CHECK(rollback_generation = '' OR rollback_generation ~ '^[a-z0-9-]{1,200}$'),
 clips bigint NOT NULL CHECK(clips > 0),
 decision text NOT NULL CHECK(btrim(decision) <> '' AND octet_length(decision) <= 2000),
 created_at timestamptz NOT NULL DEFAULT clock_timestamp()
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

-- Every current delivery source hold and the single reason it may not be
-- released, or NULL when it may. One definition serves both the read-only list
-- the controller loads and the insert guard, so a list can never name a row the
-- guard would refuse. Every lookup is index-driven: the hold set, the clip and
-- the stream's window by primary key, the attribution by clip_id (0281).
CREATE VIEW delivery_nas_source_hold_release_checks AS
WITH load AS (
 SELECT l.id, l.generations_sha256, l.live_generation AS live,
  coalesce(nullif(l.rollback_generation, ''), coalesce((
   SELECT p.live_generation FROM nas_cleanup_gss_roster_loads p
   WHERE p.id < l.id AND p.live_generation <> l.live_generation
   ORDER BY p.id DESC LIMIT 1), '')) AS rollback
 FROM nas_cleanup_gss_roster_loads l ORDER BY l.id DESC LIMIT 1
), clips AS (
 SELECT h.clip_id, c.id AS catalogued, c.clip_start_at, c.clip_end_at,
  r.stream_id, w.timezone, w.start_at, w.end_at, w.keep_everything,
  (w.start_at AT TIME ZONE w.timezone)::date AS keep_first,
  ((w.end_at - interval '1 microsecond') AT TIME ZONE w.timezone)::date AS keep_last
 FROM delivery_nas_source_holds h
 LEFT JOIN recording_clips c ON c.id = h.clip_id
 LEFT JOIN recordings r ON r.id = c.recording_id
 LEFT JOIN nas_media_keep20_windows w ON w.stream_id = r.stream_id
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
 -- none and is refused by the bounds clause below; one claiming an implausible
 -- span (over 400 days) generates none either, so a bad row cannot cost a scan.
 SELECT b.clip_id, b.keep_first, b.keep_last, g::date AS day
 FROM bounds b
 CROSS JOIN LATERAL generate_series(b.first_day, b.last_day, interval '1 day') g
 WHERE b.first_day IS NOT NULL AND b.last_day <= b.first_day + 400
), inside_keep20 AS (
 -- The day lane's own rule (cleanupDayOutside): a whole local day outside the
 -- window with a full guard day on either side.
 SELECT DISTINCT clip_id FROM days WHERE NOT (day <= keep_first - 2 OR day >= keep_last + 2)
), inside_best14 AS (
 -- The pinned keep-20 is [best-3d, best+17d) by the policy parser, so Best-14 is
 -- [keep_first+3, keep_first+16]. Best-14 sits inside keep-20, so this cannot
 -- fire where the keep-20 refusal did not; it is here so the exact window is
 -- checked rather than inferred, and fails closed if either window ever drifts.
 SELECT DISTINCT clip_id FROM days WHERE day >= keep_first + 3 AND day <= keep_first + 16
)
SELECT x.clip_id,
 CASE
  WHEN x.catalogued IS NULL THEN 'the clip is not catalogued'
  WHEN NOT EXISTS (SELECT 1 FROM load) THEN 'there is no completed GSS roster load'
  WHEN NOT EXISTS (SELECT 1 FROM gss_public_generation_pin p, load l WHERE p.generation = l.live)
   THEN 'the public delivery pin does not serve the load''s live generation'
  WHEN x.stream_id IS NULL THEN 'the clip has no catalogued stream'
  WHEN x.timezone IS NULL THEN 'the stream has no pinned keep-20 window'
  WHEN x.keep_everything THEN 'the stream is Keep Everything'
  WHEN x.clip_start_at IS NULL OR x.clip_end_at IS NULL OR x.clip_end_at <= x.clip_start_at
   THEN 'the clip has no catalogued bounds'
  -- The approval names exact generations, so the clip must be attributed: an
  -- unattributed hold is never assumed older here, even though the day lane
  -- would treat it as such once a roster is covered.
  WHEN NOT EXISTS (SELECT 1 FROM nas_cleanup_gss_source_generation_clips g WHERE g.clip_id = x.clip_id)
   THEN 'the clip has no recorded GSS generation attribution'
  WHEN EXISTS (SELECT 1 FROM nas_cleanup_gss_source_generation_clips g
   WHERE g.clip_id = x.clip_id AND NOT EXISTS (
    SELECT 1 FROM nas_cleanup_gss_generation_indexes i, load l
    WHERE i.generations_sha256 = l.generations_sha256 AND g.generation = ANY(i.generations)))
   THEN 'the clip sources a generation the load''s index does not name'
  -- The lane's own live/rollback authority (0282/0284): no rows means provably
  -- neither a live nor a rollback source, and it fails closed on a moved pin, a
  -- missing load, a short recorded count or a generation the roster did not
  -- attribute. Reusing it keeps this release exactly as strong as the hold the
  -- day lane already trusts.
  WHEN EXISTS (SELECT 1 FROM nas_cleanup_day_gss_live(x.clip_id))
   THEN 'the clip is not proven to be neither a live nor a rollback GSS source'
  WHEN x.clip_start_at < x.end_at AND x.clip_end_at > x.start_at
   THEN 'the clip intersects the keep-20 window'
  WHEN x.clip_id IN (SELECT clip_id FROM inside_keep20)
   THEN 'a day of the clip is inside the keep-20 window or its guard band'
  WHEN x.clip_id IN (SELECT clip_id FROM inside_best14)
   THEN 'a day of the clip is inside the Best-14 window'
  ELSE NULL
 END AS refusal
FROM clips x;

-- The release list must be the load in force when it runs: a list built against
-- another load, a pin that has moved, or no completed load all refuse. Recording
-- the very same list twice is a no-op, so re-running an applied release neither
-- fails nor releases anything new.
CREATE FUNCTION guard_delivery_nas_source_hold_release_roster() RETURNS trigger LANGUAGE plpgsql AS $$
DECLARE cur record;
BEGIN
 IF EXISTS(SELECT 1 FROM delivery_nas_source_hold_release_rosters r WHERE r.roster_sha256 = NEW.roster_sha256
  AND r.gss_load_id = NEW.gss_load_id AND r.live_generation = NEW.live_generation
  AND r.rollback_generation = NEW.rollback_generation AND r.clips = NEW.clips) THEN
  RETURN NEW;
 END IF;
 IF EXISTS(SELECT 1 FROM delivery_nas_source_hold_release_rosters r WHERE r.roster_sha256 = NEW.roster_sha256) THEN
  RAISE EXCEPTION 'a release list digest already names another load, generation pair or clip count';
 END IF;
 SELECT x.id, x.live_generation AS live,
  coalesce(nullif(x.rollback_generation, ''), coalesce((
   SELECT p.live_generation FROM nas_cleanup_gss_roster_loads p
   WHERE p.id < x.id AND p.live_generation <> x.live_generation
   ORDER BY p.id DESC LIMIT 1), '')) AS rollback
 INTO cur FROM nas_cleanup_gss_roster_loads x ORDER BY x.id DESC LIMIT 1;
 IF NOT FOUND THEN
  RAISE EXCEPTION 'a delivery source hold release needs a completed GSS roster load';
 END IF;
 IF NEW.gss_load_id <> cur.id OR NEW.live_generation <> cur.live OR NEW.rollback_generation <> cur.rollback THEN
  RAISE EXCEPTION 'the release list was built against another GSS roster load or generation pair';
 END IF;
 IF NOT EXISTS (SELECT 1 FROM gss_public_generation_pin p WHERE p.generation = cur.live) THEN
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

-- Every row the statement names must be eligible, checked set-wise in one pass
-- over the new rows only. Any refusal aborts the transaction, so a list that
-- names one bad row releases nothing.
CREATE FUNCTION guard_delivery_nas_source_hold_release() RETURNS trigger LANGUAGE plpgsql AS $$
DECLARE bad bigint; reason text;
BEGIN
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

-- The file names exactly its rows: one statement per roster, and every clip the
-- roster counts must be released by it. A short or padded list refuses, so a
-- truncated file can never release a prefix of the approved set.
CREATE FUNCTION guard_delivery_nas_source_hold_release_complete() RETURNS trigger LANGUAGE plpgsql AS $$
DECLARE roster text; want bigint; have bigint; named bigint;
BEGIN
 SELECT count(DISTINCT roster_sha256) INTO named FROM new_rows;
 IF named = 0 THEN RETURN NULL; END IF;
 IF named > 1 THEN
  RAISE EXCEPTION 'one delivery source hold release statement names one roster';
 END IF;
 SELECT roster_sha256 INTO roster FROM new_rows LIMIT 1;
 SELECT r.clips INTO want FROM delivery_nas_source_hold_release_rosters r WHERE r.roster_sha256 = roster;
 SELECT count(*) INTO have FROM delivery_nas_source_hold_releases x WHERE x.roster_sha256 = roster;
 IF have <> want THEN
  RAISE EXCEPTION 'the delivery source hold release holds % of the % rows its roster names', have, want;
 END IF;
 RETURN NULL;
END $$;
CREATE TRIGGER delivery_nas_source_hold_release_complete AFTER INSERT
 ON delivery_nas_source_hold_releases REFERENCING NEW TABLE AS new_rows FOR EACH STATEMENT
 EXECUTE FUNCTION guard_delivery_nas_source_hold_release_complete();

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
-- predicate (0259).
CREATE OR REPLACE FUNCTION nas_cleanup_day_clip_held_base(clip bigint, keep_everything boolean) RETURNS boolean LANGUAGE sql STABLE AS $$
 SELECT CASE WHEN keep_everything THEN nas_cleanup_day_ke_clip_held(clip) ELSE
  EXISTS(SELECT 1 FROM nas_cleanup_incident_sources h WHERE h.clip_id=clip)
  OR EXISTS(SELECT 1 FROM nas_cleanup_incident_files h WHERE h.kind='raw' AND h.source_id=clip)
  OR EXISTS(SELECT 1 FROM delivery_nas_source_holds h WHERE h.clip_id=clip
   AND NOT delivery_nas_source_hold_released(clip))
  OR nas_cleanup_day_delivery_held(clip) END
$$;
