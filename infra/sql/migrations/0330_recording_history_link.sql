BEGIN;

-- The reviewed Seoul same-camera history link is deliberately recording-scoped.
-- It does not rename a stream, move any clip, admit a new delivery window or
-- grant retention/deletion authority. Applying this migration creates no links.
-- No foreign keys: this reviewed association must not change deletion policy.
CREATE TABLE recording_history_links (
    source_recording_id bigint PRIMARY KEY,
    source_stream_id bigint NOT NULL,
    canonical_recording_id bigint NOT NULL,
    canonical_stream_id bigint NOT NULL,
    account_id bigint NOT NULL,
    review_sha256 text NOT NULL,
    request_sha256 text NOT NULL CHECK (request_sha256 ~ '^[a-f0-9]{64}$'),
    approval_reference text NOT NULL CHECK (length(btrim(approval_reference)) BETWEEN 1 AND 500),
    source_first_at timestamptz NOT NULL,
    source_last_at timestamptz NOT NULL,
    canonical_first_at timestamptz NOT NULL,
    created_at timestamptz NOT NULL DEFAULT clock_timestamp(),
    CHECK ((account_id,source_recording_id,source_stream_id,canonical_recording_id,canonical_stream_id)
            = (47,330,186,404,195)),
    CHECK (review_sha256 = '2b0e3e9410723730dabfe577657c4b4da3811342a6ef215a1458f9150147c1a1'),
    CHECK (source_first_at < source_last_at AND source_last_at <= canonical_first_at),
    CHECK ((source_first_at AT TIME ZONE 'Asia/Seoul')::date = DATE '2026-07-02'
       AND (source_last_at AT TIME ZONE 'Asia/Seoul')::date = DATE '2026-07-02')
);

-- Capture spans are catalog facts, not proof of continuous or downloadable
-- media. Bind the link to the actual catalog and refuse a changed ownership or
-- overlapping interval. Future source history is never spliced into rec404.
CREATE FUNCTION guard_recording_history_link() RETURNS trigger
LANGUAGE plpgsql AS $$
DECLARE a timestamptz; b timestamptz; c timestamptz;
BEGIN
    IF TG_OP <> 'INSERT' THEN
        RAISE EXCEPTION 'recording history links are append-only';
    END IF;
    PERFORM 1 FROM recordings
     WHERE id=NEW.source_recording_id AND account_id=NEW.account_id AND stream_id=NEW.source_stream_id
       AND status IN ('paused','completed') FOR SHARE;
    IF NOT FOUND THEN RAISE EXCEPTION 'historical recording identity changed'; END IF;
    PERFORM 1 FROM recordings
     WHERE id=NEW.canonical_recording_id AND account_id=NEW.account_id AND stream_id=NEW.canonical_stream_id AND status<>'canceled' FOR SHARE;
    IF NOT FOUND THEN RAISE EXCEPTION 'canonical recording identity changed'; END IF;
    SELECT min(clip_start_at),max(clip_end_at) INTO a,b FROM recording_clips WHERE recording_id=NEW.source_recording_id;
    SELECT min(clip_start_at) INTO c FROM recording_clips WHERE recording_id=NEW.canonical_recording_id;
    IF a IS NULL OR b IS NULL OR c IS NULL OR b>c OR (a,b,c) IS DISTINCT FROM (NEW.source_first_at,NEW.source_last_at,NEW.canonical_first_at) THEN
        RAISE EXCEPTION 'recording history spans changed or overlap';
    END IF;
    RETURN NEW;
END $$;
CREATE TRIGGER recording_history_link_guard BEFORE INSERT OR UPDATE OR DELETE ON recording_history_links
 FOR EACH ROW EXECUTE FUNCTION guard_recording_history_link();
CREATE TRIGGER recording_history_link_no_truncate BEFORE TRUNCATE ON recording_history_links
 FOR EACH STATEMENT EXECUTE FUNCTION guard_recording_history_link();
ALTER TABLE recording_history_links ENABLE ALWAYS TRIGGER recording_history_link_guard;
ALTER TABLE recording_history_links ENABLE ALWAYS TRIGGER recording_history_link_no_truncate;

-- A read projection only. Ordinary source and canonical recording IDs remain
-- separately addressable. No worker, retention, GSS or authorization query
-- uses this view. If an identity drifts, the alias is not displayed.
CREATE VIEW verified_recording_history_links AS
SELECT l.* FROM recording_history_links l
 JOIN recordings source ON source.id=l.source_recording_id AND source.account_id=l.account_id
   AND source.stream_id=l.source_stream_id AND source.status IN ('paused','completed')
 JOIN recordings canonical ON canonical.id=l.canonical_recording_id AND canonical.account_id=l.account_id
   AND canonical.stream_id=l.canonical_stream_id AND canonical.status <> 'canceled'
 CROSS JOIN LATERAL (
   SELECT min(clip_start_at) first_at,max(clip_end_at) last_at
   FROM recording_clips WHERE recording_id=source.id
 ) source_span
 CROSS JOIN LATERAL (
   SELECT min(clip_start_at) first_at FROM recording_clips WHERE recording_id=canonical.id
 ) canonical_span
 WHERE (source_span.first_at,source_span.last_at,canonical_span.first_at)
     = (l.source_first_at,l.source_last_at,l.canonical_first_at);

COMMIT;
