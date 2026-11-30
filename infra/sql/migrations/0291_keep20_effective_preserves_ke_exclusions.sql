-- Repair 0288's scope leak on schemas that already recorded it.
--
-- 0288 moved 0236's raw/joined span and stitch-scope predicates onto
-- `nas_media_keep20_effective_windows`, which is built `FROM
-- nas_media_keep20_windows w LEFT JOIN ledger l`: one row per pinned stream,
-- whether or not a ledger load exists. That dropped 0236's `AND NOT
-- keep_everything` from both predicates, so a Keep Everything stream started
-- answering 1 for raw and joined delivery and for the NAS stitch scope the
-- moment 0288 applied - with an empty ledger, and for days no ledger names.
-- 0245 deliberately left those two predicates excluding Keep Everything and
-- admitted Keep Everything only through `nas_media_keep20_pinned_span`
-- (collated) and `nas_media_keep20_copy_item` (copy). 0288 erased that split.
--
-- 0288 itself is corrected in place, because it never reached the production
-- service: a fresh migrate now applies the fixed definitions. This migration
-- exists for two cases:
--
--   1. A schema that already recorded the original 0288 (CI, staging, scratch).
--      `MigrateUp` skips an applied version, so it would otherwise keep the
--      widened Keep Everything admission forever.
--   2. A schema that later applies #705's `0290_keep20_ledger_window_authority`,
--      which restates `span` and `scope` "byte-identical to 0288's" - that is,
--      with the same missing exclusion. This file sorts after it (0291 > 0290),
--      so it is the last word on both predicates either way.
--
-- It restates exactly the two predicates 0288 changed, with 0236's exclusion
-- restored and 0288's widened edges kept. 0245's collated and copy admission
-- are deliberately untouched. Every statement is a `CREATE OR REPLACE` of a
-- function whose signature already exists, so applying it on a corrected 0288
-- is a no-op and applying it on the original 0288 repairs it.

-- 0236's raw/joined span, over the effective window, Keep Everything excluded.
CREATE OR REPLACE FUNCTION nas_media_keep20_span(stream bigint,tz text,a timestamptz,b timestamptz) RETURNS integer LANGUAGE sql STABLE AS $$
 SELECT coalesce((SELECT CASE WHEN a IS NULL OR b IS NULL OR b<=a OR a<'2020-01-01' OR b>='2028-01-01'
  OR timezone<>tz OR tz IS NULL THEN 0
 WHEN a<end_at_effective AND b>start_at_effective THEN 1 ELSE -1 END
 FROM nas_media_keep20_effective_windows WHERE stream_id=stream AND NOT keep_everything),0)
$$;

-- 0236's stitch-scope admission, over the effective window, Keep Everything
-- excluded.
CREATE OR REPLACE FUNCTION nas_media_keep20_scope(stream bigint,a timestamptz,b timestamptz) RETURNS boolean LANGUAGE sql STABLE AS $$
 SELECT EXISTS(SELECT 1 FROM nas_media_keep20_effective_windows w
  WHERE w.stream_id=stream AND NOT w.keep_everything
  AND a>=w.start_at_effective AND b<=w.end_at_effective AND b>a)
$$;
