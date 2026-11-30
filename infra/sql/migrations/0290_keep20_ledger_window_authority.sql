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

-- 0236/0245/0288's admission predicates keep their names, arguments and return
-- types, but every body now reads the ledger authority above instead of a pin.
--
-- The 0245 split is preserved exactly, and it is the whole point of the split:
-- general raw and joined delivery (nas_media_keep20_span) and NAS stitching
-- admission (nas_media_keep20_scope) refuse Keep Everything streams unless an
-- explicit KE path admits them; only the collated delivery predicate
-- (nas_media_keep20_pinned_span) and the R2->NAS copy item predicate
-- (nas_media_keep20_copy_item) see Keep Everything rows. 0290's window is a
-- function of the ledger, not a widening, so it inherits no exemption either:
-- a window that names a stream does not by itself open general delivery for it.
-- Keep Everything stitching therefore stays closed by design (0245 opened only
-- collated delivery and copy), and the day/file lanes' KE work rides the
-- copy + collated paths, never raw/joined delivery or a stitch scope.
--
-- `=0` and `false` are both "not admitted": an interval on a stream the
-- authority does not name, on a Keep Everything stream in the general
-- predicate, or on any stream with no authoritative load, keeps its bytes.
CREATE OR REPLACE FUNCTION nas_media_keep20_span(stream bigint,tz text,a timestamptz,b timestamptz) RETURNS integer LANGUAGE sql STABLE AS $$
 SELECT coalesce((SELECT CASE WHEN a IS NULL OR b IS NULL OR b<=a OR a<'2020-01-01' OR b>='2028-01-01'
  OR timezone<>tz OR tz IS NULL THEN 0
 WHEN a<end_at_effective AND b>start_at_effective THEN 1 ELSE -1 END
 FROM nas_media_keep20_effective_windows WHERE stream_id=stream AND NOT keep_everything),0)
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
  WHERE w.stream_id=stream AND NOT w.keep_everything AND a>=w.start_at_effective AND b<=w.end_at_effective AND b>a)
$$;

-- The controller's NAS work windows, from the same authority. Keep Everything
-- stays out of the raw lane as before.
--
-- A moved pin with no ledger for the new generation therefore yields an EMPTY
-- raw lane, not a stale one: the previous generation's window is history the
-- moment the pin moves. That is fail-closed and correct, but it is also why
-- publication must never move the pin without a load for the generation it is
-- publishing; the readiness guard below refuses that state at publication time.
CREATE OR REPLACE VIEW nas_delivery_work_windows AS
 SELECT connection_id,stream_id,timezone,start_at,end_at FROM nas_delivery_retirement_windows
 WHERE NOT EXISTS(SELECT 1 FROM nas_media_keep20_epoch)
 UNION ALL
 SELECT 13,stream_id,timezone,start_at_effective,end_at_effective FROM nas_media_keep20_effective_windows
 WHERE NOT keep_everything AND EXISTS(SELECT 1 FROM nas_media_keep20_epoch);

-- Publication readiness: may the public delivery pin move to this generation?
--
-- The keep window, the day lane, the copy queue, the finish tick and the 0289
-- hold release all read ONE authority: the latest completed ledger load for the
-- generation `gss_public_generation_pin` serves. A pin movement without such a
-- load is therefore not a cosmetic gap - it empties nas_delivery_work_windows,
-- refuses every copy candidate, and makes account collated delivery blank.
-- The old behaviour (move the pin, load the ledger later) is exactly that gap.
--
-- So a movement is allowed only when a completed load already names the target
-- generation. The publication script loads the candidate ledger transactionally
-- with the pin movement, which satisfies this; a manual `swap` that moves the
-- pin first is refused until the ledger is loaded. There is deliberately no
-- "unloaded is fine" branch and no fallback to the previous generation's load:
-- either the target generation has a ledger, or the pin does not move.
CREATE FUNCTION nas_keep20_publication_ready(p_generation text) RETURNS boolean LANGUAGE sql STABLE AS $$
 SELECT p_generation IS NOT NULL AND p_generation ~ '^[0-9a-f]{32}$'
  AND EXISTS(SELECT 1 FROM nas_cleanup_best14_loads l WHERE l.generation = p_generation)
$$;

-- The guard itself. It fires on any pin movement, in either direction, so a
-- rollback to a generation whose ledger is gone is refused too: a rollback that
-- silently blanked the lanes would be worse than a held pin. Re-pinning the
-- generation already in force is allowed (it is a no-op), and the initial seed
-- row is unaffected because there is no OLD row to compare.
CREATE FUNCTION nas_keep20_publication_guard() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
 IF NEW.generation IS NOT DISTINCT FROM OLD.generation THEN
  RETURN NEW;
 END IF;
 IF NOT nas_keep20_publication_ready(NEW.generation) THEN
  RAISE EXCEPTION 'publication refused: generation % has no completed Best-14 ledger load', NEW.generation
   USING ERRCODE = '23514', HINT = 'load the candidate generation''s ledger in the same transaction as the pin movement';
 END IF;
 RETURN NEW;
END $$;
CREATE TRIGGER gss_public_generation_pin_keep20_readiness BEFORE UPDATE ON gss_public_generation_pin
 FOR EACH ROW EXECUTE FUNCTION nas_keep20_publication_guard();
