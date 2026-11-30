-- Widen keep-20 to contain the live Best-14 ledger days, never narrowing any
-- window.
--
-- Production finding (Nov 29, #701 and 0287): the pinned keep-20 windows are
-- about three weeks off the live GSS best-14 ledger for 12 streams. Ten are
-- keep-everything; the other two are 17251 and 17268, whose ledger best-14 days
-- are 09-25..09-30 while their pinned keep-20 window starts 10-01 (and the
-- superseded 28-day window only at 09-27). The owner's rule is that best-14
-- lives on R2 *and* on the NAS via keep-20, so an un-widened pin leaves those
-- days with no NAS copy while the day lane may think them clean.
--
-- 0236 froze nas_media_keep20_manifest() and its SHA, and its activation guard
-- refuses any window narrower than the legacy 28-day one. This migration does
-- not touch that pin. It derives an EFFECTIVE window that is the pinned window
-- widened, per stream, to contain every Best-14 ledger day the latest completed
-- ledger load (0287) names outside it:
--
--   effective_start = min(pinned_start, earliest ledger day's local midnight)
--   effective_end   = max(pinned_end, last ledger day's local midnight + 1 d)
--
-- Widening only, so no window narrows and nothing already kept leaves. The
-- derivation reads the ledger load, so a stream the load does not name keeps
-- exactly its pinned window: an unknown ledger never moves an edge.
--
-- The ledger loader (stoaramactl nas-best14-days load) already refuses a stream
-- served by two recordings, a recording that is not exactly 14 consecutive
-- days, a date outside the manifest's own [2020-01-01, 2028-01-01) range, and a
-- recording that is not catalogued on that stream, so a completed load is a
-- reviewed set. The derivation clamps to that same range, so a corrupted row can
-- never open a stream's whole history.
--
-- Every admission predicate that decides "inside keep-20" moves to the
-- effective view: raw/collated/joined delivery (0236/0245 span and scope), the
-- R2->NAS copy item (0245), and the NAS work-window view the controller reads.
-- A copy item for a widened best-14 day is therefore admitted, and the day lane
-- treats the day as in-window. Nothing here grants deletion authority: a window
-- only ever grows, so every file it already protected still is.
--
-- What does NOT move is who each predicate admits. 0236's `nas_media_keep20_span`
-- and `nas_media_keep20_scope` exclude Keep Everything, and 0245 deliberately
-- kept that and admitted Keep Everything only through `pinned_span` (collated)
-- and `copy_item` (copy). The effective view has a row for every pinned stream,
-- ledger or not, so that exclusion is restated in both predicates here. Dropping
-- it would widen raw/joined delivery and the stitch scope to Keep Everything
-- before any ledger load and for days no ledger names.

-- One row per pinned stream: the pinned bounds and the effective ones, which
-- only ever move outwards.
CREATE VIEW nas_media_keep20_effective_windows AS
WITH ledger AS (
 SELECT d.stream_id,
  min(d.local_date) AS first_day,
  max(d.local_date) AS last_day
 FROM nas_cleanup_best14_days d
 WHERE d.load_id = (SELECT max(id) FROM nas_cleanup_best14_loads)
 GROUP BY d.stream_id
), proposed AS (
 SELECT w.stream_id, w.timezone, w.keep_everything, w.start_at, w.end_at,
  least(w.start_at, coalesce(l.first_day::timestamp AT TIME ZONE w.timezone, w.start_at)) AS wide_start_at,
  greatest(w.end_at, coalesce((l.last_day + 1)::timestamp AT TIME ZONE w.timezone, w.end_at)) AS wide_end_at
 FROM nas_media_keep20_windows w
 LEFT JOIN ledger l ON l.stream_id = w.stream_id
)
SELECT stream_id, timezone, keep_everything,
 greatest(wide_start_at, '2020-01-01T00:00:00+00:00'::timestamptz) AS start_at_effective,
 least(wide_end_at, '2028-01-01T00:00:00+00:00'::timestamptz) AS end_at_effective,
 start_at AS pinned_start_at,
 end_at AS pinned_end_at
FROM proposed;

-- The raw span: 0236's definition over the effective window, Keep Everything
-- still excluded. The effective view has a row for every pinned stream, so the
-- exclusion has to travel with the predicate; without it a Keep Everything
-- stream would answer 1 here and 0245's split would be lost. A stream the ledger
-- does not widen answers its pinned bounds unchanged.
CREATE OR REPLACE FUNCTION nas_media_keep20_span(stream bigint,tz text,a timestamptz,b timestamptz) RETURNS integer LANGUAGE sql STABLE AS $$
 SELECT coalesce((SELECT CASE WHEN a IS NULL OR b IS NULL OR b<=a OR a<'2020-01-01' OR b>='2028-01-01'
  OR timezone<>tz OR tz IS NULL THEN 0
 WHEN a<end_at_effective AND b>start_at_effective THEN 1 ELSE -1 END
 FROM nas_media_keep20_effective_windows WHERE stream_id=stream AND NOT keep_everything),0)
$$;

-- 0245's pinned span over every window, Keep Everything included, effective.
CREATE OR REPLACE FUNCTION nas_media_keep20_pinned_span(stream bigint,tz text,a timestamptz,b timestamptz) RETURNS integer LANGUAGE sql STABLE AS $$
 SELECT coalesce((SELECT CASE WHEN a IS NULL OR b IS NULL OR b<=a OR a<'2020-01-01' OR b>='2028-01-01'
  OR timezone<>tz OR tz IS NULL THEN 0
 WHEN a<end_at_effective AND b>start_at_effective THEN 1 ELSE -1 END
 FROM nas_media_keep20_effective_windows WHERE stream_id=stream),0)
$$;

-- 0245's copy admission: one item interval intersecting any effective window.
CREATE OR REPLACE FUNCTION nas_media_keep20_copy_item(i jsonb) RETURNS boolean LANGUAGE sql STABLE AS $$
 SELECT EXISTS(SELECT 1 FROM nas_media_keep20_effective_windows w
  WHERE w.stream_id=(i->>'stream_id')::bigint AND (i->>'end_at')::timestamptz>(i->>'start_at')::timestamptz
  AND (i->>'start_at')::timestamptz<w.end_at_effective AND (i->>'end_at')::timestamptz>w.start_at_effective)
$$;

-- 0236's stitch-scope admission: an interval wholly inside an effective window,
-- Keep Everything still excluded exactly as 0236 had it.
CREATE OR REPLACE FUNCTION nas_media_keep20_scope(stream bigint,a timestamptz,b timestamptz) RETURNS boolean LANGUAGE sql STABLE AS $$
 SELECT EXISTS(SELECT 1 FROM nas_media_keep20_effective_windows w
  WHERE w.stream_id=stream AND NOT w.keep_everything
  AND a>=w.start_at_effective AND b<=w.end_at_effective AND b>a)
$$;

-- The controller's NAS work windows, effective. Keep Everything stays out of
-- the raw lane as before; the widening only moves the edges.
CREATE OR REPLACE VIEW nas_delivery_work_windows AS
 SELECT connection_id,stream_id,timezone,start_at,end_at FROM nas_delivery_retirement_windows
 WHERE NOT EXISTS(SELECT 1 FROM nas_media_keep20_epoch)
 UNION ALL
 SELECT 13,stream_id,timezone,start_at_effective,end_at_effective FROM nas_media_keep20_effective_windows
 WHERE NOT keep_everything AND EXISTS(SELECT 1 FROM nas_media_keep20_epoch);

-- The widening is evidence, not authority to delete: it only ever adds days a
-- lane keeps or copies. This view names what a ledger load widened, so an
-- operator can audit the 12 streams without re-deriving them.
CREATE VIEW nas_media_keep20_widenings AS
 SELECT stream_id, timezone, keep_everything, pinned_start_at, pinned_end_at,
  start_at_effective, end_at_effective,
  start_at_effective < pinned_start_at AS widened_start,
  end_at_effective > pinned_end_at AS widened_end
 FROM nas_media_keep20_effective_windows
 WHERE start_at_effective < pinned_start_at OR end_at_effective > pinned_end_at;
