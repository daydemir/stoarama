-- Put the 0289 delivery source hold release on the live served-generation
-- ledger authority, on schemas where 0289 is already recorded.
--
-- Owner (Deniz): keep 20 is the live Best-14 ledger plus 3 local days on each
-- end, nothing else. #706 records 0289 on production before #705, so editing
-- 0289 there is a no-op: `MigrateUp` skips a recorded version. The corrected
-- definitions must therefore arrive as a forward migration. This file sorts
-- after both 0290 (#705) and 0291 (#706), so it is the last word on every
-- object it restates.
--
-- What it fixes, all in the release eligibility path only:
--
--   1. The ledger load was `max(id)` - the newest completed load, whichever
--      generation built it. A newer load for a generation the page does not
--      serve would then decide a release. It is now
--      `nas_cleanup_best14_current()` (0290): the latest load for the
--      generation `gss_public_generation_pin` serves, or NULL.
--   2. The keep window was the frozen `nas_media_keep20_windows` pin, which
--      0290 retires as authority. It is now the same
--      `nas_media_keep20_effective_windows` every other lane reads: per stream,
--      the served ledger's first day -3 through last day +3 local, in the
--      stream's own timezone.
--   3. Absent authority refuses exactly as before, and there is no fallback:
--      no ledger, a load for another generation, or a stream the authority does
--      not name all release nothing. Neither `max(id)` nor the frozen pin can
--      stand in for it.
--
-- This file depends on 0290 and says so by referencing its objects directly. On
-- any schema that reaches this version, 0290 is either already applied or is
-- applied first in the same `MigrateUp` pass (it sorts earlier), so 0290's
-- objects exist. A missing one fails the migration loudly rather than silently
-- reinstating a stale window.

-- The release reads exactly the shared authority, so there is no second notion
-- of "the ledger" and no second notion of "the window".
CREATE OR REPLACE FUNCTION delivery_nas_source_hold_best14_available() RETURNS boolean LANGUAGE sql STABLE AS $$
 SELECT to_regclass('nas_cleanup_best14_loads') IS NOT NULL
  AND to_regclass('nas_cleanup_best14_days') IS NOT NULL
$$;

-- The authoritative completed ledger load: the latest load for the generation
-- the public delivery pin serves (0290's nas_cleanup_best14_current), or NULL
-- when the schema has no ledger at all.
CREATE OR REPLACE FUNCTION delivery_nas_source_hold_best14_load() RETURNS bigint LANGUAGE sql STABLE AS $$
 SELECT CASE WHEN delivery_nas_source_hold_best14_available() THEN nas_cleanup_best14_current() END
$$;

-- Whether the authoritative load names this stream at all. An absent load
-- refuses: a stream with no served ledger has no provable Best-14 set.
CREATE OR REPLACE FUNCTION delivery_nas_source_hold_best14_stream(stream bigint) RETURNS boolean LANGUAGE plpgsql STABLE AS $$
DECLARE load_id bigint; found boolean;
BEGIN
 load_id := delivery_nas_source_hold_best14_load();
 IF load_id IS NULL THEN RETURN false; END IF;
 EXECUTE 'SELECT EXISTS(SELECT 1 FROM nas_cleanup_best14_days WHERE load_id=$1 AND stream_id=$2)'
  INTO found USING load_id, stream;
 RETURN found;
END $$;

-- Whether the authoritative load names this exact stream-day.
CREATE OR REPLACE FUNCTION delivery_nas_source_hold_best14_day(stream bigint, day date) RETURNS boolean LANGUAGE plpgsql STABLE AS $$
DECLARE load_id bigint; found boolean;
BEGIN
 load_id := delivery_nas_source_hold_best14_load();
 IF load_id IS NULL THEN RETURN false; END IF;
 EXECUTE 'SELECT EXISTS(SELECT 1 FROM nas_cleanup_best14_days WHERE load_id=$1 AND stream_id=$2 AND local_date=$3)'
  INTO found USING load_id, stream, day;
 RETURN found;
END $$;

-- One stream's keep window from the one authority every lane reads: the served
-- generation's Best-14 days plus three local days on each end, with the
-- stream's own keep_everything pin. No rows means the served ledger does not
-- name the stream, so every caller keeps it. The frozen pin is not a fallback
-- here; it is history and stream identity only.
CREATE OR REPLACE FUNCTION delivery_nas_source_hold_window(stream bigint)
RETURNS TABLE (timezone text, start_at timestamptz, end_at timestamptz, keep_everything boolean)
LANGUAGE sql STABLE AS $$
 SELECT w.timezone, w.start_at_effective, w.end_at_effective, w.keep_everything
 FROM nas_media_keep20_effective_windows w WHERE w.stream_id = stream
$$;

-- The release checks view, rebuilt on those two reads. It keeps its name and its
-- one-row-per-current-hold meaning, and every refusal reason is unchanged; only
-- the load and the window it reads moved. One definition serves both the
-- read-only list the controller loads and the insert guard, so a list can never
-- name a row the guard would refuse.
DROP VIEW IF EXISTS delivery_nas_source_hold_release_checks;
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
