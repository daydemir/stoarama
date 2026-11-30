-- The keep window is one function of the CURRENT served generation's live
-- Best-14 ledger: per stream, inclusive local dates first-3 .. last+3.
--
-- Owner (Deniz, verbatim): "keep 20 Is supposed to be best 14 days +3 more on
-- each end, just for safety".
--
-- Until now the 20-day window was a frozen pin (0236 `nas_media_keep20_windows`,
-- derived from the superseded 28-day selection's best_start) and 0288 "widened"
-- it to *contain* the live ledger days. Widening only ever moves an edge
-- outwards, so it can never narrow: for the 12 streams the ledger moved, the
-- widened window still holds the stale three weeks the owner never asked to
-- keep, and for 17313 it holds 08-03..08-23 as well as 09-16..10-05. A window
-- that is only ever a union of pins is not the owner's rule; it is a fallback.
--
-- This migration retires the independent pins as *authority* and the widen-only
-- fallback with them. The single authority is:
--
--   start = local midnight of (earliest ledger day - 3)
--   end   = local midnight of (latest ledger day + 3 + 1)   -- inclusive last+3
--
-- for the latest completed ledger load that describes the generation the public
-- delivery pin serves (`gss_public_generation_pin`, 0268, moved by the GSS swap).
-- Generation therefore follows publication: a ledger built for another
-- generation, or no ledger at all, yields no window for any stream, and every
-- lane treats an absent window as KEEP (the existing unknown hold).
--
-- Preserved exactly as they are, because they are history and identity, never
-- authority:
--   * `nas_media_keep20_windows` (0236) - the frozen pin, immutable evidence;
--   * `nas_delivery_retirement_windows` - the superseded 28-day fence;
--   * `nas_cleanup_best14_loads/days` (0287) - every completed load;
--   * the streams' canonical timezone and keep_everything pin, which are
--     properties of the stream, not of the window's edges.
--
-- No new gate is added: every existing refusal (incident, delivery, GSS, pilot,
-- 0276 interlock, maintenance) still applies unchanged. Only the *edges* of the
-- keep window move from a pin to the live ledger.

-- The generation a completed ledger load describes. A load recorded before this
-- migration has NULL and is never authoritative; it stays as immutable history.
ALTER TABLE nas_cleanup_best14_loads ADD COLUMN generation text
 CHECK(generation IS NULL OR generation ~ '^[0-9a-f]{32}$');

-- The authoritative load: the latest completed load for the generation the
-- public delivery pin serves, or NULL. A moved pin (a republish) therefore
-- retires the previous load's authority until the new ledger is loaded, which
-- is the fail-closed direction: no window, no copy, no deletion.
CREATE FUNCTION nas_cleanup_best14_current() RETURNS bigint LANGUAGE sql STABLE AS $$
 SELECT (SELECT l.id FROM nas_cleanup_best14_loads l
  JOIN gss_public_generation_pin p ON p.generation = l.generation
  ORDER BY l.id DESC LIMIT 1)
$$;

-- 0287's two readers now ask the authoritative load, not simply the newest one.
CREATE OR REPLACE FUNCTION nas_cleanup_best14_loaded(stream bigint) RETURNS boolean LANGUAGE sql STABLE AS $$
 SELECT EXISTS(SELECT 1 FROM nas_cleanup_best14_days d
  WHERE d.load_id = nas_cleanup_best14_current() AND d.stream_id = stream)
$$;

CREATE OR REPLACE FUNCTION nas_cleanup_best14_day(stream bigint, day date) RETURNS boolean LANGUAGE sql STABLE AS $$
 SELECT EXISTS(SELECT 1 FROM nas_cleanup_best14_days d
  WHERE d.load_id = nas_cleanup_best14_current() AND d.stream_id = stream AND d.local_date = day)
$$;

-- The authority itself. One row per pinned stream the authoritative load names:
-- the window is the ledger's first day minus three through its last day plus
-- three, inclusive, as local midnights in the stream's own zone. A stream the
-- load does not name has no row at all, so every predicate that reads this view
-- answers "unknown" for it and the lane keeps it. The identity columns (zone and
-- keep_everything) still come from the frozen pin: they are stream properties,
-- not window edges.
--
-- 0288 published this view with seven columns; CREATE OR REPLACE VIEW may only
-- append, never reorder or retype. The first seven therefore keep 0288's exact
-- order and types, and the two ledger-day columns are appended.
--
-- The 2020..2028 clamp is the manifest's own reviewed range; a corrupted ledger
-- row can still never open a stream's whole history.
CREATE OR REPLACE VIEW nas_media_keep20_effective_windows AS
WITH ledger AS (
 SELECT d.stream_id, min(d.local_date) AS first_day, max(d.local_date) AS last_day
 FROM nas_cleanup_best14_days d
 WHERE d.load_id = nas_cleanup_best14_current()
 GROUP BY d.stream_id
)
SELECT w.stream_id, w.timezone, w.keep_everything,
 greatest((l.first_day - 3)::timestamp AT TIME ZONE w.timezone, '2020-01-01T00:00:00+00:00'::timestamptz) AS start_at_effective,
 least(((l.last_day + 3) + 1)::timestamp AT TIME ZONE w.timezone, '2028-01-01T00:00:00+00:00'::timestamptz) AS end_at_effective,
 w.start_at AS pinned_start_at,
 w.end_at AS pinned_end_at,
 l.first_day - 3 AS first_keep_day,
 l.last_day + 3 AS last_keep_day
FROM ledger l
JOIN nas_media_keep20_windows w ON w.stream_id = l.stream_id;

-- The audit view keeps its name and meaning: which streams' live window differs
-- from what the frozen pin said. It is evidence, never authority.
CREATE OR REPLACE VIEW nas_media_keep20_widenings AS
 SELECT stream_id, timezone, keep_everything, pinned_start_at, pinned_end_at,
  start_at_effective, end_at_effective,
  start_at_effective < pinned_start_at AS widened_start,
  end_at_effective > pinned_end_at AS widened_end
 FROM nas_media_keep20_effective_windows
 WHERE start_at_effective < pinned_start_at OR end_at_effective > pinned_end_at;

-- The NAS day lane's own window read: one row per stream with the zone, the
-- authoritative bounds and the keep_everything pin, or no row when the stream is
-- unknown to the authoritative load. The server, the preparer and the runner all
-- ask this instead of deriving a window from a frozen manifest.
CREATE FUNCTION nas_cleanup_day_window(stream bigint)
RETURNS TABLE (timezone text, start_at timestamptz, end_at timestamptz, keep_everything boolean)
LANGUAGE sql STABLE AS $$
 SELECT w.timezone, w.start_at_effective, w.end_at_effective, w.keep_everything
 FROM nas_media_keep20_effective_windows w WHERE w.stream_id = stream
$$;

-- Every stream the authority names, as one read. The controller's runner asks
-- this once per start instead of deriving windows from a frozen manifest.
CREATE FUNCTION nas_cleanup_day_window_all()
RETURNS TABLE (stream_id bigint, timezone text, start_at timestamptz, end_at timestamptz, keep_everything boolean)
LANGUAGE sql STABLE AS $$
 SELECT w.stream_id, w.timezone, w.start_at_effective, w.end_at_effective, w.keep_everything
 FROM nas_media_keep20_effective_windows w ORDER BY w.stream_id
$$;

-- 0236/0245/0288's admission predicates keep their names and bodies: they read
-- `nas_media_keep20_effective_windows`, which is now the ledger authority rather
-- than a widening. They are restated here only so this file is the one place
-- that says what the window means; every body is byte-identical to 0288's.
CREATE OR REPLACE FUNCTION nas_media_keep20_span(stream bigint,tz text,a timestamptz,b timestamptz) RETURNS integer LANGUAGE sql STABLE AS $$
 SELECT coalesce((SELECT CASE WHEN a IS NULL OR b IS NULL OR b<=a OR a<'2020-01-01' OR b>='2028-01-01'
  OR timezone<>tz OR tz IS NULL THEN 0
 WHEN a<end_at_effective AND b>start_at_effective THEN 1 ELSE -1 END
 FROM nas_media_keep20_effective_windows WHERE stream_id=stream),0)
$$;

CREATE OR REPLACE FUNCTION nas_media_keep20_pinned_span(stream bigint,tz text,a timestamptz,b timestamptz) RETURNS integer LANGUAGE sql STABLE AS $$
 SELECT coalesce((SELECT CASE WHEN a IS NULL OR b IS NULL OR b<=a OR a<'2020-01-01' OR b>='2028-01-01'
  OR timezone<>tz OR tz IS NULL THEN 0
 WHEN a<end_at_effective AND b>start_at_effective THEN 1 ELSE -1 END
 FROM nas_media_keep20_effective_windows WHERE stream_id=stream),0)
$$;

CREATE OR REPLACE FUNCTION nas_media_keep20_copy_item(i jsonb) RETURNS boolean LANGUAGE sql STABLE AS $$
 SELECT EXISTS(SELECT 1 FROM nas_media_keep20_effective_windows w
  WHERE w.stream_id=(i->>'stream_id')::bigint AND (i->>'end_at')::timestamptz>(i->>'start_at')::timestamptz
  AND (i->>'start_at')::timestamptz<w.end_at_effective AND (i->>'end_at')::timestamptz>w.start_at_effective)
$$;

CREATE OR REPLACE FUNCTION nas_media_keep20_scope(stream bigint,a timestamptz,b timestamptz) RETURNS boolean LANGUAGE sql STABLE AS $$
 SELECT EXISTS(SELECT 1 FROM nas_media_keep20_effective_windows w
  WHERE w.stream_id=stream AND a>=w.start_at_effective AND b<=w.end_at_effective AND b>a)
$$;

-- The controller's NAS work windows, from the same authority. Keep Everything
-- stays out of the raw lane as before.
CREATE OR REPLACE VIEW nas_delivery_work_windows AS
 SELECT connection_id,stream_id,timezone,start_at,end_at FROM nas_delivery_retirement_windows
 WHERE NOT EXISTS(SELECT 1 FROM nas_media_keep20_epoch)
 UNION ALL
 SELECT 13,stream_id,timezone,start_at_effective,end_at_effective FROM nas_media_keep20_effective_windows
 WHERE NOT keep_everything AND EXISTS(SELECT 1 FROM nas_media_keep20_epoch);
