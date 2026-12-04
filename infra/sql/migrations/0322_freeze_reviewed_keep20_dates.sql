-- Deniz, Dec 4: "we need to make sure we have the properly calccuated sets now".
-- Freeze the exact independently reviewed 60-stream/840-Best14-date audit
-- (canonical window SHA 9a44b91676548be52928294d60436d584018848360cc7fbeab0166e4c659a16c).
-- Every prior calendar day stays, 48 adjacent usable padding days are added.
-- No load, re-publication, downgrade or newly inside-window swap may release
-- the added days. A different date set requires a separately reviewed migration.
SET LOCAL lock_timeout='5s';
SELECT nas_cleanup_best14_lock(true);
LOCK TABLE nas_cleanup_best14_loads,nas_cleanup_best14_days,gss_public_generation_pin IN SHARE ROW EXCLUSIVE MODE;
-- Never install a new boundary over an issued permit. The lead's natural
-- quiet gate requires zero authority; the transaction independently enforces it.
LOCK TABLE nas_cleanup_day_units,nas_cleanup_items IN SHARE ROW EXCLUSIVE MODE;
DO $$ BEGIN
 IF EXISTS(SELECT FROM nas_cleanup_day_units WHERE state='permitted')
 OR EXISTS(SELECT FROM nas_cleanup_items WHERE state='delete_issued') THEN
  RAISE EXCEPTION 'freeze requires no live NAS delete authority';
 END IF;
END $$;

CREATE TABLE nas_keep20_approved_windows (
 stream_id bigint PRIMARY KEY REFERENCES nas_media_keep20_windows(stream_id),
 recording_id bigint NOT NULL UNIQUE CHECK(recording_id>0),
 best_first date NOT NULL,
 keep_first date NOT NULL,
 keep_last date NOT NULL,
 CHECK(keep_first<=best_first-3 AND keep_last>=best_first+16),
 CHECK(keep_first>=date '2020-01-01' AND keep_last<date '2028-01-01')
);
INSERT INTO nas_keep20_approved_windows(stream_id,recording_id,best_first,keep_first,keep_last) VALUES
 (78,337,DATE '2026-08-27',DATE '2026-08-24',DATE '2026-09-14'),
 (94,352,DATE '2026-10-18',DATE '2026-10-13',DATE '2026-11-03'),
 (158,402,DATE '2026-10-07',DATE '2026-10-04',DATE '2026-10-23'),
 (175,403,DATE '2026-07-31',DATE '2026-07-28',DATE '2026-08-16'),
 (195,404,DATE '2026-09-25',DATE '2026-09-22',DATE '2026-10-11'),
 (415,355,DATE '2026-08-27',DATE '2026-08-24',DATE '2026-09-14'),
 (12725,406,DATE '2026-08-13',DATE '2026-08-10',DATE '2026-08-31'),
 (14303,407,DATE '2026-09-12',DATE '2026-09-09',DATE '2026-09-28'),
 (14478,401,DATE '2026-08-19',DATE '2026-08-16',DATE '2026-09-04'),
 (14554,408,DATE '2026-08-06',DATE '2026-08-03',DATE '2026-08-22'),
 (14782,409,DATE '2026-09-27',DATE '2026-09-24',DATE '2026-10-13'),
 (17200,339,DATE '2026-09-12',DATE '2026-09-09',DATE '2026-09-28'),
 (17208,444,DATE '2026-08-08',DATE '2026-08-05',DATE '2026-08-24'),
 (17216,335,DATE '2026-07-23',DATE '2026-07-20',DATE '2026-08-08'),
 (17219,377,DATE '2026-07-22',DATE '2026-07-19',DATE '2026-08-07'),
 (17233,379,DATE '2026-07-27',DATE '2026-07-24',DATE '2026-08-12'),
 (17234,380,DATE '2026-08-01',DATE '2026-07-29',DATE '2026-08-17'),
 (17235,381,DATE '2026-07-25',DATE '2026-07-22',DATE '2026-08-10'),
 (17237,385,DATE '2026-07-25',DATE '2026-07-22',DATE '2026-08-10'),
 (17238,348,DATE '2026-07-25',DATE '2026-07-22',DATE '2026-08-10'),
 (17239,349,DATE '2026-09-19',DATE '2026-09-13',DATE '2026-10-05'),
 (17240,382,DATE '2026-07-26',DATE '2026-07-23',DATE '2026-08-11'),
 (17241,383,DATE '2026-08-02',DATE '2026-07-30',DATE '2026-08-18'),
 (17243,350,DATE '2026-07-25',DATE '2026-07-22',DATE '2026-08-10'),
 (17247,384,DATE '2026-07-26',DATE '2026-07-23',DATE '2026-08-11'),
 (17251,457,DATE '2026-09-25',DATE '2026-09-22',DATE '2026-10-11'),
 (17254,455,DATE '2026-10-04',DATE '2026-10-01',DATE '2026-10-20'),
 (17256,453,DATE '2026-10-04',DATE '2026-10-01',DATE '2026-10-20'),
 (17261,454,DATE '2026-10-04',DATE '2026-10-01',DATE '2026-10-20'),
 (17268,456,DATE '2026-09-25',DATE '2026-09-22',DATE '2026-10-11'),
 (17309,410,DATE '2026-08-07',DATE '2026-08-04',DATE '2026-08-26'),
 (17310,411,DATE '2026-09-19',DATE '2026-09-13',DATE '2026-10-05'),
 (17311,412,DATE '2026-08-07',DATE '2026-08-04',DATE '2026-08-26'),
 (17312,413,DATE '2026-08-07',DATE '2026-08-04',DATE '2026-08-23'),
 (17313,414,DATE '2026-09-19',DATE '2026-09-13',DATE '2026-10-05'),
 (17315,416,DATE '2026-08-07',DATE '2026-08-04',DATE '2026-08-23'),
 (17316,417,DATE '2026-08-15',DATE '2026-08-12',DATE '2026-08-31'),
 (17317,418,DATE '2026-08-26',DATE '2026-08-23',DATE '2026-09-12'),
 (17318,419,DATE '2026-09-27',DATE '2026-09-21',DATE '2026-10-13'),
 (17319,420,DATE '2026-08-26',DATE '2026-08-23',DATE '2026-09-12'),
 (17320,421,DATE '2026-09-27',DATE '2026-09-24',DATE '2026-10-13'),
 (17321,422,DATE '2026-08-07',DATE '2026-08-04',DATE '2026-08-23'),
 (17322,423,DATE '2026-09-26',DATE '2026-09-23',DATE '2026-10-12'),
 (17323,424,DATE '2026-08-07',DATE '2026-08-04',DATE '2026-08-23'),
 (17324,425,DATE '2026-09-26',DATE '2026-09-23',DATE '2026-10-12'),
 (17326,427,DATE '2026-08-13',DATE '2026-08-10',DATE '2026-08-29'),
 (17327,428,DATE '2026-09-26',DATE '2026-09-21',DATE '2026-10-12'),
 (17328,429,DATE '2026-09-26',DATE '2026-09-23',DATE '2026-10-12'),
 (17329,430,DATE '2026-09-26',DATE '2026-09-23',DATE '2026-10-12'),
 (17330,431,DATE '2026-09-26',DATE '2026-09-21',DATE '2026-10-12'),
 (17331,432,DATE '2026-09-19',DATE '2026-09-13',DATE '2026-10-05'),
 (17332,433,DATE '2026-09-19',DATE '2026-09-13',DATE '2026-10-05'),
 (17334,435,DATE '2026-09-19',DATE '2026-09-13',DATE '2026-10-05'),
 (17335,436,DATE '2026-09-19',DATE '2026-09-13',DATE '2026-10-05'),
 (17336,437,DATE '2026-08-07',DATE '2026-08-04',DATE '2026-08-23'),
 (17338,439,DATE '2026-09-26',DATE '2026-09-23',DATE '2026-10-12'),
 (17339,440,DATE '2026-08-08',DATE '2026-08-05',DATE '2026-08-24'),
 (17340,441,DATE '2026-08-07',DATE '2026-08-04',DATE '2026-08-23'),
 (17341,442,DATE '2026-09-19',DATE '2026-09-13',DATE '2026-10-05'),
 (17342,445,DATE '2026-08-12',DATE '2026-08-08',DATE '2026-08-28');

-- Canonical, order-independent exact audited identity, not an approximate count.
CREATE VIEW nas_keep20_approved_best14_days AS
 SELECT stream_id,recording_id,best_first+n AS local_date
 FROM nas_keep20_approved_windows CROSS JOIN generate_series(0,13) n;

CREATE FUNCTION nas_keep20_approved_dates_match(recs bigint[],streams bigint[],dates date[])
RETURNS boolean LANGUAGE sql STABLE AS $$
 SELECT coalesce(cardinality(recs)=cardinality(streams) AND cardinality(recs)=cardinality(dates)
  AND cardinality(recs)=(SELECT count(*) FROM nas_keep20_approved_best14_days)
  AND NOT EXISTS(
   (SELECT * FROM unnest(streams,recs,dates) AS d(stream_id,recording_id,local_date)
    EXCEPT SELECT * FROM nas_keep20_approved_best14_days)
   UNION ALL
   (SELECT * FROM nas_keep20_approved_best14_days
    EXCEPT SELECT * FROM unnest(streams,recs,dates) AS d(stream_id,recording_id,local_date))
  ),false)
$$;

CREATE FUNCTION nas_keep20_approved_load_matches(lid bigint) RETURNS boolean LANGUAGE sql STABLE AS $$
 SELECT coalesce((
 SELECT l.generation IS NOT NULL AND l.days=(SELECT count(*) FROM nas_keep20_approved_best14_days)
  AND l.streams=(SELECT count(*) FROM nas_keep20_approved_windows)
  AND (SELECT nas_keep20_approved_dates_match(array_agg(d.recording_id),array_agg(d.stream_id),array_agg(d.local_date))
       FROM nas_cleanup_best14_days d WHERE d.load_id=lid)
 FROM nas_cleanup_best14_loads l WHERE l.id=lid),false)
$$;

DO $$
DECLARE served bigint;
BEGIN
 IF (SELECT count(*) FROM nas_keep20_approved_windows)<>60 OR
    (SELECT encode(sha256(convert_to(string_agg(concat_ws(E'\t',stream_id,recording_id,
     to_char(best_first,'YYYY-MM-DD'),to_char(best_first+13,'YYYY-MM-DD'),
     to_char(best_first-3,'YYYY-MM-DD'),to_char(best_first+16,'YYYY-MM-DD'),
     to_char(keep_first,'YYYY-MM-DD'),to_char(keep_last,'YYYY-MM-DD')),E'\n' ORDER BY stream_id)||E'\n','UTF8')),'hex')
     FROM nas_keep20_approved_windows)<>'9a44b91676548be52928294d60436d584018848360cc7fbeab0166e4c659a16c'
 OR (SELECT encode(sha256(convert_to(string_agg(concat_ws(E'\t',stream_id,recording_id,to_char(local_date,'YYYY-MM-DD')),E'\n'
        ORDER BY stream_id,recording_id,local_date)||E'\n','UTF8')),'hex')
     FROM nas_keep20_approved_best14_days)<>'2b2e5c4f409e4ca385b540f4a44bbf2f96e018af8cde9722f44a931b7f6601c4' THEN
  RAISE EXCEPTION 'reviewed Keep-20 date set differs from its audit';
 END IF;
 served:=nas_cleanup_best14_current();
 -- Empty initial schema remains unknown/KEEP. Never silently replace the
 -- authority in a populated database with another reviewed-date set.
 IF EXISTS(SELECT FROM nas_cleanup_best14_loads) THEN
  IF NOT nas_keep20_approved_load_matches(served) OR EXISTS(
   (SELECT w.stream_id,w.first_keep_day,w.last_keep_day FROM nas_media_keep20_effective_windows w
    EXCEPT SELECT stream_id,best_first-3,best_first+16 FROM nas_keep20_approved_windows)
   UNION ALL
   (SELECT stream_id,best_first-3,best_first+16 FROM nas_keep20_approved_windows
    EXCEPT SELECT w.stream_id,w.first_keep_day,w.last_keep_day FROM nas_media_keep20_effective_windows w)
  ) THEN RAISE EXCEPTION 'served ledger/window differs from reviewed Keep-20 date set'; END IF;
 END IF;
END $$;

CREATE FUNCTION guard_nas_keep20_approved_windows() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
 RAISE EXCEPTION 'reviewed Keep-20 date set is immutable';
END $$;
CREATE TRIGGER nas_keep20_approved_windows_immutable BEFORE INSERT OR UPDATE OR DELETE ON nas_keep20_approved_windows
 FOR EACH ROW EXECUTE FUNCTION guard_nas_keep20_approved_windows();
CREATE TRIGGER nas_keep20_approved_windows_no_truncate BEFORE TRUNCATE ON nas_keep20_approved_windows
 FOR EACH STATEMENT EXECUTE FUNCTION guard_nas_keep20_approved_windows();
ALTER TABLE nas_keep20_approved_windows ENABLE ALWAYS TRIGGER nas_keep20_approved_windows_immutable;
ALTER TABLE nas_keep20_approved_windows ENABLE ALWAYS TRIGGER nas_keep20_approved_windows_no_truncate;

-- Each day's identity must be approved, and its completion header must be
-- created in the same transaction. No caller-settable mode, no append to a
-- committed load. The deferred header check proves completeness at commit.
CREATE FUNCTION guard_nas_keep20_approved_ledger_day() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
 IF NOT EXISTS(SELECT FROM nas_keep20_approved_best14_days a WHERE
  (a.stream_id,a.recording_id,a.local_date)=(NEW.stream_id,NEW.recording_id,NEW.local_date))
 OR NOT EXISTS(SELECT FROM nas_cleanup_best14_loads l WHERE l.id=NEW.load_id AND l.xmin=pg_current_xact_id()::xid) THEN
  RAISE EXCEPTION 'Best-14 date not approved or load already completed' USING ERRCODE='23514';
 END IF;
 RETURN NEW;
END $$;
CREATE TRIGGER nas_keep20_approved_ledger_day BEFORE INSERT ON nas_cleanup_best14_days
 FOR EACH ROW EXECUTE FUNCTION guard_nas_keep20_approved_ledger_day();
ALTER TABLE nas_cleanup_best14_days ENABLE ALWAYS TRIGGER nas_keep20_approved_ledger_day;

CREATE FUNCTION guard_nas_keep20_approved_ledger_completion() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
 IF NOT nas_keep20_approved_load_matches(NEW.id) THEN
  RAISE EXCEPTION 'Best-14 load differs from approved date set' USING ERRCODE='23514';
 END IF;
 RETURN NEW;
END $$;
CREATE CONSTRAINT TRIGGER nas_keep20_approved_ledger_completion AFTER INSERT ON nas_cleanup_best14_loads
 DEFERRABLE INITIALLY DEFERRED FOR EACH ROW EXECUTE FUNCTION guard_nas_keep20_approved_ledger_completion();
ALTER TABLE nas_cleanup_best14_loads ENABLE ALWAYS TRIGGER nas_keep20_approved_ledger_completion;

CREATE TRIGGER nas_cleanup_best14_loads_no_truncate BEFORE TRUNCATE ON nas_cleanup_best14_loads
 FOR EACH STATEMENT EXECUTE FUNCTION nas_cleanup_best14_loads_immutable();
CREATE TRIGGER nas_cleanup_best14_days_no_truncate BEFORE TRUNCATE ON nas_cleanup_best14_days
 FOR EACH STATEMENT EXECUTE FUNCTION nas_cleanup_best14_days_immutable();
ALTER TABLE nas_cleanup_best14_loads ENABLE ALWAYS TRIGGER nas_cleanup_best14_loads_guard;
ALTER TABLE nas_cleanup_best14_loads ENABLE ALWAYS TRIGGER nas_cleanup_best14_loads_no_truncate;
ALTER TABLE nas_cleanup_best14_days ENABLE ALWAYS TRIGGER nas_cleanup_best14_days_guard;
ALTER TABLE nas_cleanup_best14_days ENABLE ALWAYS TRIGGER nas_cleanup_best14_days_no_truncate;

-- A rollback to a differently-dated historical load is not a safe
-- publication. Same-date generation changes do not move the windows.
CREATE OR REPLACE FUNCTION nas_keep20_publication_ready(p_generation text) RETURNS boolean LANGUAGE sql STABLE AS $$
 SELECT p_generation IS NOT NULL AND p_generation ~ '^[0-9a-f]{32}$'
  AND nas_keep20_approved_load_matches((SELECT id FROM nas_cleanup_best14_loads
        WHERE generation=p_generation ORDER BY id DESC LIMIT 1))
$$;
CREATE OR REPLACE FUNCTION nas_keep20_publication_guard() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
 IF TG_OP='UPDATE' AND NEW.generation IS NOT DISTINCT FROM OLD.generation THEN RETURN NEW; END IF;
 IF NOT nas_keep20_publication_ready(NEW.generation) THEN
  RAISE EXCEPTION 'publication refused: generation has no approved Best-14 date set' USING ERRCODE='23514';
 END IF;
 RETURN NEW;
END $$;
CREATE TRIGGER gss_public_generation_pin_frozen_insert BEFORE INSERT ON gss_public_generation_pin
 FOR EACH ROW EXECUTE FUNCTION nas_keep20_publication_guard();
ALTER TABLE gss_public_generation_pin ENABLE ALWAYS TRIGGER gss_public_generation_pin_frozen_insert;
ALTER TABLE gss_public_generation_pin ENABLE ALWAYS TRIGGER gss_public_generation_pin_keep20_readiness;

-- Maintain the existing view shape; append pre-extension bounds for the
-- r2prune inventory-basis reader, for which inside-window is positive authority.
CREATE OR REPLACE VIEW nas_media_keep20_effective_windows AS
SELECT w.stream_id,w.timezone,w.keep_everything,
 greatest(a.keep_first::timestamp AT TIME ZONE w.timezone,'2020-01-01T00:00:00+00:00'::timestamptz) AS start_at_effective,
 least((a.keep_last+1)::timestamp AT TIME ZONE w.timezone,'2028-01-01T00:00:00+00:00'::timestamptz) AS end_at_effective,
 w.start_at AS pinned_start_at,w.end_at AS pinned_end_at,a.keep_first AS first_keep_day,a.keep_last AS last_keep_day,
 a.best_first-3 AS original_first_keep_day,a.best_first+16 AS original_last_keep_day,
 greatest((a.best_first-3)::timestamp AT TIME ZONE w.timezone,'2020-01-01T00:00:00+00:00'::timestamptz) AS original_start_at,
 least((a.best_first+17)::timestamp AT TIME ZONE w.timezone,'2028-01-01T00:00:00+00:00'::timestamptz) AS original_end_at
FROM nas_keep20_approved_windows a JOIN nas_media_keep20_windows w USING(stream_id)
WHERE nas_cleanup_best14_current() IS NOT NULL;

-- Existing day predicate admits a raw swap inside or adjacent (one local
-- guard day) to the original interval. The enlarged interval must never
-- create a new swap authority, even if an older API runs after rollback.
CREATE FUNCTION nas_keep20_newly_protected_day(sid bigint,d date) RETURNS boolean LANGUAGE sql STABLE AS $$
 SELECT EXISTS(SELECT FROM nas_keep20_approved_windows a WHERE a.stream_id=sid
  AND d BETWEEN a.keep_first-1 AND a.keep_last+1
  AND d NOT BETWEEN a.best_first-4 AND a.best_first+17)
$$;
CREATE FUNCTION guard_nas_keep20_newly_protected_day() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
 IF (TG_OP='INSERT' OR (NEW.state='permitted' AND (OLD.state IS DISTINCT FROM NEW.state
  OR OLD.attempt IS DISTINCT FROM NEW.attempt OR OLD.permit_token_sha256 IS DISTINCT FROM NEW.permit_token_sha256
  OR OLD.permit_expires_at IS DISTINCT FROM NEW.permit_expires_at)))
  AND nas_keep20_newly_protected_day(NEW.stream_id,NEW.local_date) THEN
  RAISE EXCEPTION 'newly protected Keep-20 padding/guard day has no cleanup authority';
 END IF;
 RETURN NEW;
END $$;
CREATE TRIGGER nas_keep20_frozen_day_guard BEFORE INSERT OR UPDATE OF state,attempt,permit_token_sha256,permit_expires_at
 ON nas_cleanup_day_units FOR EACH ROW EXECUTE FUNCTION guard_nas_keep20_newly_protected_day();
ALTER TABLE nas_cleanup_day_units ENABLE ALWAYS TRIGGER nas_keep20_frozen_day_guard;

-- The legacy per-file policy has embedded historical dates. Refuse the exact
-- newly added protection bands (including the new adjacent guard) by interval,
-- independently of that binary's embedded pin.
CREATE FUNCTION nas_keep20_newly_protected_media(sid bigint,a timestamptz,b timestamptz) RETURNS boolean LANGUAGE sql STABLE AS $$
 SELECT EXISTS(SELECT FROM nas_keep20_approved_windows w JOIN nas_media_keep20_windows p USING(stream_id)
  WHERE w.stream_id=sid AND b>a AND (
   (w.keep_first<w.best_first-3 AND a<((w.best_first-4)::timestamp AT TIME ZONE p.timezone)
    AND b>((w.keep_first-1)::timestamp AT TIME ZONE p.timezone))
   OR (w.keep_last>w.best_first+16 AND a<((w.keep_last+2)::timestamp AT TIME ZONE p.timezone)
    AND b>((w.best_first+18)::timestamp AT TIME ZONE p.timezone))))
$$;
CREATE FUNCTION guard_nas_keep20_newly_protected_file() RETURNS trigger LANGUAGE plpgsql AS $$
DECLARE payload jsonb;
BEGIN
 IF (NEW.delete_ever_issued AND (TG_OP='INSERT' OR NOT OLD.delete_ever_issued))
 OR (NEW.state='delete_issued' AND (TG_OP='INSERT' OR OLD.state IS DISTINCT FROM NEW.state
  OR OLD.attempt IS DISTINCT FROM NEW.attempt OR OLD.permit_expires_at IS DISTINCT FROM NEW.permit_expires_at)) THEN
  payload:=coalesce(NEW.item,(SELECT p.manifest->(NEW.ordinal-1) FROM nas_cleanup_plans p WHERE p.id=NEW.plan_id));
  IF payload->>'stream_id' IS NULL OR payload->>'start_at' IS NULL OR payload->>'end_at' IS NULL THEN
   RAISE EXCEPTION 'NAS file permit missing exact stream/time identity';
  END IF;
  IF nas_keep20_newly_protected_media((payload->>'stream_id')::bigint,
   (payload->>'start_at')::timestamptz,(payload->>'end_at')::timestamptz) THEN
   RAISE EXCEPTION 'newly protected Keep-20 padding/guard media has no cleanup authority';
  END IF;
 END IF;
 RETURN NEW;
END $$;
CREATE TRIGGER nas_keep20_frozen_file_guard BEFORE INSERT OR UPDATE OF delete_ever_issued,state,attempt,permit_expires_at
 ON nas_cleanup_items FOR EACH ROW EXECUTE FUNCTION guard_nas_keep20_newly_protected_file();
ALTER TABLE nas_cleanup_items ENABLE ALWAYS TRIGGER nas_keep20_frozen_file_guard;
