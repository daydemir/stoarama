-- KE V3 custody, phase 1: a keep-everything object may leave R2 only after an exact copy is proven on Durham's V3
-- drive, and only when nothing else still depends on it on R2.
--
-- Deniz, verbatim: "put keep everything in there [V3] for now as fast as you can and offload it from r2 asap";
-- "file name plus size exact same is fine enough for dupe check"; "keep-20 (For all streams including old) and keep
-- everything are the only data that matters". Lead ruling 2026-12-04 (RULING-20261204.md 860c8b21): KE that is
-- only historically served, or not served at all, needs only a V3 receipt; KE inside a live keep-20 window also needs
-- NAS custody (not this phase).
--
-- Phase 1 supersedes nothing. No reservation, K row, owner keep or NAS function changes; 0277's survivor guard and
-- every #797 wire veto stay. The one NAS-side addition: day-plan admission and control now take the day-lane lock. This migration only adds append-only evidence tables and the checks r2prune's
-- `retire --basis v3-custody` runs inside its wire transaction:
--  * ke_v3_receipts / ke_v3_custody: a sealed v3verify --md5 receipt (V3 MD5 = the single-part R2 ETag) and its
--    exact members, each with the catalog identity it was recorded under;
--  * ke_v3_refusals: why each key of a batch may not leave now, re-evaluated live (identity, KE window, live
--    keep-20, NAS), set-based so a batch costs one pass over each NAS table;
--  * ke_v3_retire_attempts / ke_v3_retire_absent: at most one send per key ever, and its exact-404 readback.
-- No row here deletes anything; r2prune remains the only DELETE path.
SET LOCAL lock_timeout = '5s';

CREATE TABLE ke_v3_receipts (
 id bigserial PRIMARY KEY,
 bucket text NOT NULL CHECK (bucket = 'stoarama'),
 endpoint_sha256 text NOT NULL CHECK (endpoint_sha256 ~ '^[a-f0-9]{64}$'),
 volume_uuid text NOT NULL CHECK (volume_uuid = '1AB69FCC-F409-3CC0-9215-B7AC35609F21'),
 mount text NOT NULL CHECK (mount = '/Volumes/V3'),
 fs_type text NOT NULL CHECK (fs_type = 'hfs'),
 ke_manifest_sha256 text NOT NULL CHECK (ke_manifest_sha256 ~ '^[a-f0-9]{64}$'),
 manifest_sha256 text NOT NULL CHECK (manifest_sha256 ~ '^[a-f0-9]{64}$'),
 walk_sha256 text NOT NULL CHECK (walk_sha256 ~ '^[a-f0-9]{64}$'),
 walker_sha256 text NOT NULL CHECK (walker_sha256 ~ '^[a-f0-9]{64}$'),
 receipt_sha256 text NOT NULL UNIQUE CHECK (receipt_sha256 ~ '^[a-f0-9]{64}$'),
 keys bigint NOT NULL CHECK (keys > 0),
 bytes bigint NOT NULL CHECK (bytes > 0),
 members_sha256 text NOT NULL CHECK (members_sha256 ~ '^[a-f0-9]{64}$'),
 verified_at timestamptz NOT NULL,
 recorded_at timestamptz NOT NULL DEFAULT clock_timestamp()
);

CREATE TABLE ke_v3_custody (
 id bigserial PRIMARY KEY,
 receipt_id bigint NOT NULL REFERENCES ke_v3_receipts(id) ON DELETE RESTRICT,
 object_key text NOT NULL UNIQUE CHECK (object_key <> '' AND left(object_key, 1) <> '/'
   AND object_key !~ '(^|/)\.\.?(/|$)' AND position('//' in object_key) = 0 AND object_key !~ '[[:cntrl:]]'),
 size_bytes bigint NOT NULL CHECK (size_bytes > 0),
 etag text NOT NULL CHECK (etag ~ '^[a-f0-9]{32}$'),
 v3_path_nfd bytea NOT NULL CHECK (normalize(convert_from(v3_path_nfd, 'UTF8'), NFC) = object_key),
 stream_id bigint NOT NULL,
 first_day date NOT NULL,
 last_day date NOT NULL CHECK (first_day <= last_day)
);
CREATE INDEX ke_v3_custody_receipt ON ke_v3_custody(receipt_id);

CREATE TABLE ke_v3_retire_attempts (
 id bigserial PRIMARY KEY,
 custody_id bigint NOT NULL UNIQUE REFERENCES ke_v3_custody(id) ON DELETE RESTRICT,
 run_id text NOT NULL CHECK (run_id ~ '^[A-Za-z0-9._:-]{8,128}$'),
 list_sha256 text NOT NULL CHECK (list_sha256 ~ '^[a-f0-9]{64}$'),
 gate_receipt_sha256 text NOT NULL CHECK (gate_receipt_sha256 ~ '^[a-f0-9]{64}$'),
 attempted_at timestamptz NOT NULL DEFAULT clock_timestamp()
);

CREATE TABLE ke_v3_retire_absent (
 attempt_id bigint PRIMARY KEY REFERENCES ke_v3_retire_attempts(id) ON DELETE RESTRICT,
 head_status integer NOT NULL CHECK (head_status = 404),
 observed_at timestamptz NOT NULL DEFAULT clock_timestamp()
);

CREATE FUNCTION ke_v3_append_only() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
 RAISE EXCEPTION '% is append-only', TG_TABLE_NAME;
END $$;
DO $$
DECLARE t text;
BEGIN
 FOREACH t IN ARRAY ARRAY['ke_v3_receipts','ke_v3_custody','ke_v3_retire_attempts','ke_v3_retire_absent'] LOOP
  EXECUTE format('CREATE TRIGGER %I BEFORE UPDATE OR DELETE ON %I FOR EACH ROW EXECUTE FUNCTION ke_v3_append_only()', t || '_rows', t);
  EXECUTE format('CREATE TRIGGER %I BEFORE TRUNCATE ON %I FOR EACH STATEMENT EXECUTE FUNCTION ke_v3_append_only()', t || '_truncate', t);
  EXECUTE format('ALTER TABLE %I ENABLE ALWAYS TRIGGER %I', t, t || '_rows');
  EXECUTE format('ALTER TABLE %I ENABLE ALWAYS TRIGGER %I', t, t || '_truncate');
 END LOOP;
END $$;

-- The seal: a receipt's members are exactly the verified set. v3verify writes the same lines
-- (key, size, etag, NFD path hex), sorted bytewise.
CREATE FUNCTION ke_v3_receipt_sealed(r bigint) RETURNS boolean LANGUAGE sql STABLE AS $$
 SELECT coalesce((SELECT x.keys = count(c.id) AND x.bytes = coalesce(sum(c.size_bytes), 0)
   AND x.members_sha256 = encode(sha256(convert_to(coalesce(string_agg(c.object_key || E'\t' || c.size_bytes || E'\t' ||
     c.etag || E'\t' || encode(c.v3_path_nfd, 'hex') || E'\n', '' ORDER BY c.object_key COLLATE "C"), ''), 'UTF8')), 'hex')
  FROM ke_v3_receipts x LEFT JOIN ke_v3_custody c ON c.receipt_id = x.id WHERE x.id = r
  GROUP BY x.id, x.keys, x.bytes, x.members_sha256), false)
$$;
-- A receipt with no members fails at commit.
CREATE FUNCTION ke_v3_check_seal() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
 IF NOT ke_v3_receipt_sealed(NEW.id) THEN
  RAISE EXCEPTION 'V3 receipt members differ from its sealed count, bytes or hash';
 END IF;
 RETURN NULL;
END $$;
CREATE CONSTRAINT TRIGGER ke_v3_receipt_seal AFTER INSERT ON ke_v3_receipts
 DEFERRABLE INITIALLY DEFERRED FOR EACH ROW EXECUTE FUNCTION ke_v3_check_seal();
ALTER TABLE ke_v3_receipts ENABLE ALWAYS TRIGGER ke_v3_receipt_seal;

-- Every catalog row naming each key, with its stream and local days in the stream's keep-20 window timezone (the
-- same three sources the offline classifier reads). Days are NULL when the stream has no window row or the row's
-- interval is missing or not increasing; keep_everything is NULL when there is no window row.
CREATE FUNCTION ke_v3_key_days(keys text[]) RETURNS TABLE (k text, stream_id bigint, first_day date, last_day date, keep_everything boolean)
LANGUAGE sql STABLE AS $$
 SELECT i.k, i.s,
  CASE WHEN i.a IS NOT NULL AND i.b > i.a THEN (i.a AT TIME ZONE w.timezone)::date END,
  CASE WHEN i.a IS NOT NULL AND i.b > i.a THEN ((i.b - interval '1 microsecond') AT TIME ZONE w.timezone)::date END,
  w.keep_everything
 FROM (
  SELECT c.object_key, r.stream_id, c.clip_start_at, c.clip_end_at FROM recording_clips c JOIN recordings r ON r.id = c.recording_id
   WHERE c.bucket = 'stoarama' AND c.object_key = ANY(keys)
  UNION ALL
  SELECT o.object_key, r.stream_id, o.start_at, o.end_at FROM recording_collation_outputs o
   JOIN recording_collation_hours h ON h.id = o.collation_hour_id JOIN recordings r ON r.id = h.recording_id
   WHERE o.object_key = ANY(keys)
  UNION ALL
  SELECT a.object_key, r.stream_id, (sd.local_date::timestamp AT TIME ZONE w2.timezone), ((sd.local_date + 1)::timestamp AT TIME ZONE w2.timezone)
   FROM recording_joined_artifacts a JOIN recording_joined_stream_days sd ON sd.id = a.stream_day_id
   JOIN recordings r ON r.id = sd.recording_id LEFT JOIN nas_media_keep20_effective_windows w2 ON w2.stream_id = r.stream_id
   WHERE a.object_key = ANY(keys)
 ) i(k, s, a, b) LEFT JOIN nas_media_keep20_effective_windows w ON w.stream_id = i.s
$$;

-- The keys anything on the NAS names, in any state, load or date: a conservative superset of every route by which
-- a NAS deletion could rely on the R2 object. An unknown dependency is a dependency. Set-based: one pass per batch.
-- Two by the NAS owner's ruling (Dec 4) count only while active, as #797 counts them: copy items not verified or with
-- a blocked reason (a verified historical copy is no R2 survival proof) and restore requests pending or leased.
CREATE FUNCTION ke_v3_nas_dependent(keys text[]) RETURNS TABLE (k text) LANGUAGE sql STABLE AS $$
 WITH held AS MATERIALIZED (
  SELECT clip_id FROM nas_cleanup_ke_source_scope UNION SELECT clip_id FROM nas_cleanup_gss_source_holds
  UNION SELECT clip_id FROM nas_cleanup_source_holds UNION SELECT clip_id FROM delivery_nas_source_holds
  UNION SELECT clip_id FROM nas_restore_requests WHERE state IN ('pending', 'leased')
  UNION SELECT clip_id FROM nas_cleanup_incident_sources UNION SELECT catalog_clip_id FROM nas_stitch_r2_input_holds
  UNION SELECT clip_id FROM nas_cleanup_gss_source_outputs
  UNION SELECT source_id FROM nas_cleanup_incident_files WHERE kind = 'raw'
  UNION SELECT source_id FROM nas_cleanup_reserved_files WHERE kind = 'raw'),
 held_outputs AS MATERIALIZED (
  SELECT source_id FROM nas_cleanup_incident_files WHERE kind = 'collated'
  UNION SELECT source_id FROM nas_cleanup_reserved_files WHERE kind = 'collated')
 SELECT s.location FROM storage_survivor_reservations s WHERE s.store = 'r2' AND s.bucket = 'stoarama' AND s.location = ANY(keys)
 UNION SELECT x.object_key FROM nas_cleanup_ke_survivors x WHERE x.object_key = ANY(keys)
 UNION SELECT x.object_key FROM nas_cleanup_ke_receipts x WHERE x.object_key = ANY(keys)
 UNION SELECT x.object_key FROM nas_cleanup_day_gss_receipts x WHERE x.object_key = ANY(keys)
 UNION SELECT x.object_key FROM nas_r2_served_copy_sources x WHERE x.bucket = 'stoarama' AND x.object_key = ANY(keys)
 UNION SELECT x.object_key FROM nas_cleanup_gss_source_outputs x WHERE x.object_key = ANY(keys)
 UNION SELECT x.object_key FROM nas_cleanup_incident_roster x WHERE x.bucket = 'stoarama' AND x.object_key = ANY(keys)
 UNION SELECT x.object_key FROM nas_stitch_r2_input_holds x WHERE x.bucket = 'stoarama' AND x.object_key = ANY(keys)
 UNION SELECT o.object_key FROM recording_collation_outputs o JOIN held_outputs h ON h.source_id = o.id WHERE o.object_key = ANY(keys)
 UNION SELECT i.item ->> 'object_key' FROM nas_cleanup_items i WHERE i.item ->> 'object_key' = ANY(keys)
 UNION SELECT e ->> 'object_key' FROM nas_cleanup_plans p CROSS JOIN LATERAL jsonb_array_elements(p.manifest) e
   WHERE e ->> 'object_key' = ANY(keys)
 UNION SELECT i.item ->> 'object_key' FROM nas_r2_copy_items i WHERE (i.state <> 'verified' OR i.blocked_reason <> '')
   AND i.item ->> 'bucket' = 'stoarama' AND i.item ->> 'object_key' = ANY(keys)
 UNION SELECT x.object_key FROM nas_restore_requests x WHERE x.state IN ('pending', 'leased') AND x.object_key = ANY(keys)
 UNION SELECT x.source_object_key FROM nas_restore_requests x WHERE x.state IN ('pending', 'leased') AND x.source_object_key = ANY(keys)
 UNION SELECT o.object_key FROM recording_collation_outputs o JOIN nas_cleanup_day_units u
   ON u.relative_dir = 'joined/' || regexp_replace(o.nas_relative_path, '/[^/]*$', '') WHERE o.object_key = ANY(keys)
 UNION SELECT c.object_key FROM recording_clips c JOIN recordings r ON r.id = c.recording_id JOIN nas_cleanup_day_units u
   ON u.stream_id = r.stream_id AND u.relative_dir = regexp_replace(c.display_path, '/[^/]*$', '')
   WHERE c.bucket = 'stoarama' AND c.object_key = ANY(keys)
 UNION SELECT c.object_key FROM recording_clips c JOIN held h ON h.clip_id = c.id WHERE c.bucket = 'stoarama' AND c.object_key = ANY(keys)
 UNION SELECT o.object_key FROM recording_collation_outputs o WHERE o.object_key = ANY(keys)
   AND o.source_clip_ids && ARRAY(SELECT clip_id FROM held)
$$;

-- Why each key may not leave R2 now, given the identity (stream, first and last local day) it was recorded under; a
-- key with no row may leave. Identity must be known, unchanged, wholly on keep-everything streams with a window row
-- and a valid interval, and outside every live keep-20 window (0290's days are already padded; no second pad).
CREATE FUNCTION ke_v3_refusals(keys text[], streams bigint[], firsts date[], lasts date[]) RETURNS TABLE (k text, why text)
LANGUAGE sql STABLE AS $$
 WITH m AS MATERIALIZED (SELECT * FROM unnest(keys, streams, firsts, lasts) u(k, s, f, l)),
 d AS MATERIALIZED (SELECT * FROM ke_v3_key_days(keys)),
 n AS MATERIALIZED (SELECT * FROM ke_v3_nas_dependent(keys))
 SELECT m.k, CASE
  WHEN r2_owner_keep_held('stoarama', m.k) THEN 'owner_keep'
  WHEN EXISTS(SELECT 1 FROM n WHERE n.k = m.k) THEN 'nas_dependent'
  WHEN NOT EXISTS(SELECT 1 FROM d WHERE d.k = m.k) THEN 'no_identity'
  WHEN EXISTS(SELECT 1 FROM d WHERE d.k = m.k AND (d.stream_id IS NULL OR d.keep_everything IS NULL)) THEN 'no_window_row'
  WHEN EXISTS(SELECT 1 FROM d WHERE d.k = m.k AND (d.first_day IS NULL OR d.last_day IS NULL)) THEN 'bad_interval'
  WHEN EXISTS(SELECT 1 FROM d WHERE d.k = m.k AND d.keep_everything IS NOT TRUE) THEN 'not_keep_everything'
  WHEN m.s IS NULL OR m.f IS NULL OR m.l IS NULL OR EXISTS(SELECT 1 FROM d WHERE d.k = m.k AND d.stream_id <> m.s)
   OR (SELECT min(d.first_day) FROM d WHERE d.k = m.k) <> m.f OR (SELECT max(d.last_day) FROM d WHERE d.k = m.k) <> m.l
   THEN 'identity_changed'
  WHEN EXISTS(SELECT 1 FROM nas_media_keep20_effective_windows w
   WHERE w.stream_id = m.s AND m.f <= w.last_keep_day AND m.l >= w.first_keep_day) THEN 'live_keep20_window'
  END
 FROM m
$$;

-- Members are inserted in one statement with their receipt. After that statement every receipt it touched must be
-- sealed exactly, so no later statement, in this transaction or any other, can add a member; and no member may be a
-- key that cannot leave now. The wire re-checks everything live under its locks; this is not a substitute for that.
CREATE FUNCTION ke_v3_custody_admit() RETURNS trigger LANGUAGE plpgsql AS $$
DECLARE bad record;
BEGIN
 IF EXISTS(SELECT 1 FROM (SELECT DISTINCT receipt_id FROM n) r WHERE NOT ke_v3_receipt_sealed(r.receipt_id)) THEN
  RAISE EXCEPTION 'V3 custody members must be recorded in one statement that seals their receipt';
 END IF;
 SELECT * INTO bad FROM ke_v3_refusals((SELECT array_agg(object_key ORDER BY object_key) FROM n), (SELECT array_agg(stream_id ORDER BY object_key) FROM n),
   (SELECT array_agg(first_day ORDER BY object_key) FROM n), (SELECT array_agg(last_day ORDER BY object_key) FROM n)) x
  WHERE x.why IS NOT NULL LIMIT 1;
 IF FOUND THEN
  RAISE EXCEPTION 'KE key % may not enter V3 custody: %', bad.k, bad.why;
 END IF;
 RETURN NULL;
END $$;
CREATE TRIGGER ke_v3_custody_admit AFTER INSERT ON ke_v3_custody REFERENCING NEW TABLE AS n
 FOR EACH STATEMENT EXECUTE FUNCTION ke_v3_custody_admit();
ALTER TABLE ke_v3_custody ENABLE ALWAYS TRIGGER ke_v3_custody_admit;

-- The NAS and loader serialization the wire holds through DELETE, after #797's own locks, all try-locks taken in this
-- order so the wire never waits: GSS 1280, best-14 1281, KE survivor importer 1282 (shared), the one NAS connection's
-- day lane, then every key's exact lock exclusively in ascending order. NAS connection 13 must be the one nas_pull.
CREATE FUNCTION ke_v3_wire_locks(keys text[]) RETURNS boolean LANGUAGE plpgsql VOLATILE AS $$
DECLARE h bigint;
BEGIN
 IF current_setting('transaction_isolation') <> 'read committed' THEN
  RAISE EXCEPTION 'KE V3 wire admission requires READ COMMITTED' USING ERRCODE = '55000';
 END IF;
 IF NOT EXISTS(SELECT 1 FROM connections WHERE id = 13 AND kind = 'nas_pull')
   OR EXISTS(SELECT 1 FROM connections WHERE kind = 'nas_pull' AND id <> 13) THEN
  RAISE EXCEPTION 'KE V3 wire admission knows only NAS connection 13, and it must exist';
 END IF;
 IF NOT pg_try_advisory_xact_lock_shared(7343226011280) THEN RETURN false; END IF;
 IF NOT pg_try_advisory_xact_lock_shared(7343226011281) THEN RETURN false; END IF;
 IF NOT pg_try_advisory_xact_lock_shared(7343226011282) THEN RETURN false; END IF;
 IF NOT pg_try_advisory_xact_lock(hashtext('nas_cleanup_day_lane'), 13) THEN RETURN false; END IF;
 FOR h IN SELECT DISTINCT nas_stitch_r2_hold_lock('stoarama', k) FROM unnest(keys) k ORDER BY 1 LOOP
  IF NOT pg_try_advisory_xact_lock(h) THEN
   RETURN false;
  END IF;
 END LOOP;
 RETURN true;
END $$;

-- A NAS day plan's admission, control and close take the GSS roster lock shared and then the same day-lane lock the
-- permits and receipts take, first in their transaction (cleanupDayPlanLock), so no plan can be created, enabled,
-- paused or closed while a KE V3 wire batch holds the lane (NAS owner, Dec 4). This trigger never waits: a writer
-- that holds the lane re-takes it at once, and one that skipped the lock fails at once while anyone else holds it,
-- so no plan write can wait on the lane behind its own row locks.
CREATE FUNCTION ke_v3_day_plan_lane() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
 IF NOT pg_try_advisory_xact_lock(hashtext('nas_cleanup_day_lane'), NEW.connection_id::int) THEN
  RAISE EXCEPTION 'NAS day plan writes take the day lane first' USING ERRCODE = '55P03';
 END IF;
 RETURN NEW;
END $$;
CREATE TRIGGER ke_v3_day_plan_lane BEFORE INSERT OR UPDATE ON nas_cleanup_day_plans
 FOR EACH ROW EXECUTE FUNCTION ke_v3_day_plan_lane();
ALTER TABLE nas_cleanup_day_plans ENABLE ALWAYS TRIGGER ke_v3_day_plan_lane;

-- Every committed custody row is sealed (above), and all four tables are append-only, so no later check repeats the
-- seal. The wire's admission after its attempt: custody, exactly this run's one attempt bound to this gate receipt,
-- not already retired, and no live refusal. Raises on the first key that fails.
CREATE FUNCTION ke_v3_retire_admit(keys text[], run text, gate text) RETURNS void LANGUAGE plpgsql VOLATILE AS $$
DECLARE bad record;
BEGIN
 SELECT u.k, CASE WHEN c.id IS NULL THEN 'has no V3 custody'
   WHEN NOT EXISTS(SELECT 1 FROM ke_v3_retire_attempts a WHERE a.custody_id = c.id AND a.run_id = run AND a.gate_receipt_sha256 = gate)
    THEN 'has no attempt by this run and gate receipt'
   WHEN EXISTS(SELECT 1 FROM ke_v3_retire_absent x JOIN ke_v3_retire_attempts a ON a.id = x.attempt_id WHERE a.custody_id = c.id)
    THEN 'is already retired' END why INTO bad
  FROM unnest(keys) u(k) LEFT JOIN ke_v3_custody c ON c.object_key = u.k
  WHERE c.id IS NULL OR NOT EXISTS(SELECT 1 FROM ke_v3_retire_attempts a WHERE a.custody_id = c.id AND a.run_id = run AND a.gate_receipt_sha256 = gate)
   OR EXISTS(SELECT 1 FROM ke_v3_retire_absent x JOIN ke_v3_retire_attempts a ON a.id = x.attempt_id WHERE a.custody_id = c.id)
  LIMIT 1;
 IF FOUND THEN
  RAISE EXCEPTION 'KE key % %', bad.k, bad.why;
 END IF;
 SELECT x.* INTO bad FROM ke_v3_refusals(keys,
   ARRAY(SELECT c.stream_id FROM unnest(keys) WITH ORDINALITY u(k, o) JOIN ke_v3_custody c ON c.object_key = u.k ORDER BY u.o),
   ARRAY(SELECT c.first_day FROM unnest(keys) WITH ORDINALITY u(k, o) JOIN ke_v3_custody c ON c.object_key = u.k ORDER BY u.o),
   ARRAY(SELECT c.last_day FROM unnest(keys) WITH ORDINALITY u(k, o) JOIN ke_v3_custody c ON c.object_key = u.k ORDER BY u.o)) x
  WHERE x.why IS NOT NULL LIMIT 1;
 IF FOUND THEN
  RAISE EXCEPTION 'KE key % refused at the wire: %', bad.k, bad.why;
 END IF;
END $$;
