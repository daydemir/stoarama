-- The authoritative Best-14 stream-days, loaded from the GSS delivery ledger.
--
-- The day lane refused a day inside a Best-14 window derived from the pinned
-- keep-20 row (best_start = keep_start + 3 d). Production finding (Nov 29): the
-- pinned windows are about three weeks off the live best-14 ledger for 12
-- streams. Streams 17268 and 17251, for example, have best-14 days 09-25..09-30
-- while their pinned keep-20 window starts 10-01, so every derived check called
-- those six days clean and the lane could have deleted them.
--
-- The GSS delivery's own ledger is the authority: best14-days.tsv
-- (recording_id, stream_id, local_date, hours_08_19), one row per
-- recording-day, 14 consecutive days per recording, written by
-- backend/scripts/gss/best14_ledger.py and published by
-- ops/jelly/gss-generation/republish-cycle.sh. It lives in R2, not in this
-- database, so stoaramactl nas-best14-days load records it here in one
-- transaction under an advisory lock.
--
-- The server reads only the latest completed load, and refuses every day of a
-- stream that load does not name: an unknown Best-14 set keeps the day, never
-- releases it.

CREATE TABLE nas_cleanup_best14_loads (
 id bigserial PRIMARY KEY,
 days_sha256 text NOT NULL CHECK (days_sha256 ~ '^[a-f0-9]{64}$'),
 days bigint NOT NULL CHECK (days > 0),
 streams bigint NOT NULL CHECK (streams > 0),
 loaded_at timestamptz NOT NULL DEFAULT clock_timestamp()
);
CREATE INDEX nas_cleanup_best14_loads_latest ON nas_cleanup_best14_loads (id DESC);

CREATE FUNCTION nas_cleanup_best14_loads_immutable() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
 RAISE EXCEPTION 'Best-14 ledger loads are append-only';
END $$;
CREATE TRIGGER nas_cleanup_best14_loads_guard BEFORE UPDATE OR DELETE ON nas_cleanup_best14_loads
 FOR EACH ROW EXECUTE FUNCTION nas_cleanup_best14_loads_immutable();

-- One stream-day of one completed load. recording_id is the ledger's own
-- identity, kept so a refusal can name it; the day lane decides by stream and
-- local date.
CREATE TABLE nas_cleanup_best14_days (
 load_id bigint NOT NULL REFERENCES nas_cleanup_best14_loads(id),
 stream_id bigint NOT NULL CHECK (stream_id > 0),
 recording_id bigint NOT NULL CHECK (recording_id > 0),
 local_date date NOT NULL,
 PRIMARY KEY (load_id, stream_id, local_date)
);
CREATE INDEX nas_cleanup_best14_days_stream ON nas_cleanup_best14_days (stream_id, local_date);

CREATE FUNCTION nas_cleanup_best14_days_immutable() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
 RAISE EXCEPTION 'Best-14 ledger days are append-only';
END $$;
CREATE TRIGGER nas_cleanup_best14_days_guard BEFORE UPDATE OR DELETE ON nas_cleanup_best14_days
 FOR EACH ROW EXECUTE FUNCTION nas_cleanup_best14_days_immutable();

-- The loader takes this lock exclusively; the day lane never needs it, because
-- it only ever reads the latest completed load.
CREATE FUNCTION nas_cleanup_best14_lock(exclusive boolean) RETURNS void LANGUAGE plpgsql AS $$
BEGIN
 IF exclusive THEN PERFORM pg_advisory_xact_lock(7343226011281);
 ELSE PERFORM pg_advisory_xact_lock_shared(7343226011281); END IF;
END $$;

-- Whether the latest completed load names this stream at all. A stream it does
-- not name has no provable Best-14 set, so every one of its days is refused.
CREATE FUNCTION nas_cleanup_best14_loaded(stream bigint) RETURNS boolean LANGUAGE sql STABLE AS $$
 SELECT EXISTS(SELECT 1 FROM nas_cleanup_best14_days d
  WHERE d.load_id = (SELECT max(id) FROM nas_cleanup_best14_loads) AND d.stream_id = stream)
$$;

-- Whether the latest completed load names this exact stream-day. A day it does
-- not name is outside the Best-14 selection.
CREATE FUNCTION nas_cleanup_best14_day(stream bigint, day date) RETURNS boolean LANGUAGE sql STABLE AS $$
 SELECT EXISTS(SELECT 1 FROM nas_cleanup_best14_days d
  WHERE d.load_id = (SELECT max(id) FROM nas_cleanup_best14_loads) AND d.stream_id = stream AND d.local_date = day)
$$;
