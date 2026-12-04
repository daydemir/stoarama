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
-- every #797 wire veto stay. This migration only adds append-only evidence tables and the checks r2prune's
-- `retire --basis v3-custody` runs inside its wire transaction:
--  * ke_v3_receipts / ke_v3_custody: a sealed v3verify --md5 receipt (V3 MD5 = the single-part R2 ETag) and its
--    exact members, each with the catalog identity it was recorded under;
--  * ke_v3_refusal: why a key may not leave now, re-evaluated live (identity, KE window, live keep-20, NAS);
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
-- (key, size, etag, NFD path hex), sorted bytewise. Checked once per receipt at commit.
CREATE FUNCTION ke_v3_receipt_sealed(r bigint) RETURNS boolean LANGUAGE sql STABLE AS $$
 SELECT coalesce((SELECT x.keys = count(c.id) AND x.bytes = coalesce(sum(c.size_bytes), 0)
   AND x.members_sha256 = encode(sha256(convert_to(coalesce(string_agg(c.object_key || E'\t' || c.size_bytes || E'\t' ||
     c.etag || E'\t' || encode(c.v3_path_nfd, 'hex') || E'\n', '' ORDER BY c.object_key COLLATE "C"), ''), 'UTF8')), 'hex')
  FROM ke_v3_receipts x LEFT JOIN ke_v3_custody c ON c.receipt_id = x.id WHERE x.id = r
  GROUP BY x.id, x.keys, x.bytes, x.members_sha256), false)
$$;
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

-- Every catalog row naming the key, with its stream and local days in the stream's keep-20 window timezone
-- (the same three sources the offline classifier reads). A row with no stream or no window yields NULL days.
CREATE FUNCTION ke_v3_key_days(k text) RETURNS TABLE (stream_id bigint, first_day date, last_day date, keep_everything boolean)
LANGUAGE sql STABLE AS $$
 SELECT i.s, (i.a AT TIME ZONE w.timezone)::date, (greatest(i.a, i.b - interval '1 microsecond') AT TIME ZONE w.timezone)::date,
  w.keep_everything
 FROM (
  SELECT r.stream_id, c.clip_start_at, c.clip_end_at FROM recording_clips c JOIN recordings r ON r.id = c.recording_id
   WHERE c.bucket = 'stoarama' AND c.object_key = k
  UNION ALL
  SELECT r.stream_id, o.start_at, o.end_at FROM recording_collation_outputs o
   JOIN recording_collation_hours h ON h.id = o.collation_hour_id JOIN recordings r ON r.id = h.recording_id
   WHERE o.object_key = k
  UNION ALL
  SELECT r.stream_id, (sd.local_date::timestamp AT TIME ZONE w2.timezone), ((sd.local_date + 1)::timestamp AT TIME ZONE w2.timezone)
   FROM recording_joined_artifacts a JOIN recording_joined_stream_days sd ON sd.id = a.stream_day_id
   JOIN recordings r ON r.id = sd.recording_id LEFT JOIN nas_media_keep20_effective_windows w2 ON w2.stream_id = r.stream_id
   WHERE a.object_key = k
 ) i(s, a, b) LEFT JOIN nas_media_keep20_effective_windows w ON w.stream_id = i.s
$$;

-- Anything on the NAS that names the key, in any state, load or date: a conservative superset of every route by
-- which a NAS deletion could rely on this R2 object. An unknown dependency is a dependency.
CREATE FUNCTION ke_v3_nas_dependent(k text) RETURNS boolean LANGUAGE sql STABLE AS $$
 SELECT EXISTS(SELECT 1 FROM storage_survivor_reservations s WHERE s.store = 'r2' AND s.bucket = 'stoarama' AND s.location = k)
  OR EXISTS(SELECT 1 FROM nas_cleanup_ke_survivors x WHERE x.object_key = k)
  OR EXISTS(SELECT 1 FROM nas_cleanup_ke_receipts x WHERE x.object_key = k)
  OR EXISTS(SELECT 1 FROM nas_cleanup_items i LEFT JOIN nas_cleanup_plans p ON p.id = i.plan_id
   WHERE coalesce(i.item, p.manifest -> (i.ordinal - 1)) ->> 'object_key' = k)
  OR EXISTS(SELECT 1 FROM recording_collation_outputs o JOIN nas_cleanup_day_units u
   ON u.relative_dir = 'joined/' || regexp_replace(o.nas_relative_path, '/[^/]*$', '') WHERE o.object_key = k)
  OR EXISTS(SELECT 1 FROM recording_clips c JOIN recordings r ON r.id = c.recording_id JOIN nas_cleanup_day_units u
   ON u.stream_id = r.stream_id AND u.relative_dir = regexp_replace(c.display_path, '/[^/]*$', '')
   WHERE c.bucket = 'stoarama' AND c.object_key = k)
$$;

-- Why the key may not leave R2 now, or NULL. Identity must be known, unchanged since record, wholly on KE streams
-- with a window row, and outside every live keep-20 window (0290's days are already padded; no second pad).
CREATE FUNCTION ke_v3_refusal(k text, s bigint, f date, l date) RETURNS text LANGUAGE sql STABLE AS $$
 WITH d AS MATERIALIZED (SELECT * FROM ke_v3_key_days(k))
 SELECT CASE
  WHEN r2_owner_keep_held('stoarama', k) THEN 'owner_keep'
  WHEN ke_v3_nas_dependent(k) THEN 'nas_dependent'
  WHEN NOT EXISTS(SELECT 1 FROM d) THEN 'no_identity'
  WHEN EXISTS(SELECT 1 FROM d WHERE d.stream_id IS NULL OR d.first_day IS NULL) THEN 'no_window_row'
  WHEN EXISTS(SELECT 1 FROM d WHERE NOT d.keep_everything) THEN 'not_keep_everything'
  WHEN EXISTS(SELECT 1 FROM d WHERE d.stream_id <> s)
   OR (SELECT min(d.first_day) FROM d) <> f OR (SELECT max(d.last_day) FROM d) <> l THEN 'identity_changed'
  WHEN EXISTS(SELECT 1 FROM nas_media_keep20_effective_windows w
   WHERE w.stream_id = s AND f <= w.last_keep_day AND l >= w.first_keep_day) THEN 'live_keep20_window'
  END
$$;

-- The custody record refuses a key that may not leave now, so the sealed set is only ever eligible keys. The wire
-- re-checks everything live under its locks; this is not a substitute for that.
CREATE FUNCTION ke_v3_custody_admit() RETURNS trigger LANGUAGE plpgsql AS $$
DECLARE why text;
BEGIN
 -- Members join only the receipt inserted by this same transaction, whose seal is checked once at commit: a
 -- member added to an existing receipt later is refused here.
 IF NOT EXISTS(SELECT 1 FROM ke_v3_receipts x WHERE x.id = NEW.receipt_id
   AND x.xmin::text = (txid_current() % 4294967296)::text) THEN
  RAISE EXCEPTION 'V3 custody members must be recorded with their receipt';
 END IF;
 why := ke_v3_refusal(NEW.object_key, NEW.stream_id, NEW.first_day, NEW.last_day);
 IF why IS NOT NULL THEN
  RAISE EXCEPTION 'KE key % may not enter V3 custody: %', NEW.object_key, why;
 END IF;
 RETURN NEW;
END $$;
CREATE TRIGGER ke_v3_custody_admit BEFORE INSERT ON ke_v3_custody FOR EACH ROW EXECUTE FUNCTION ke_v3_custody_admit();
ALTER TABLE ke_v3_custody ENABLE ALWAYS TRIGGER ke_v3_custody_admit;


-- The NAS and loader serialization the wire holds through DELETE, after #797's own locks, all try-locks so the wire
-- never waits: GSS 1280, best-14 1281, KE survivor importer 1282 (shared), the one NAS connection's day lane, then
-- every key's exact lock exclusively in ascending hash order. More than the one NAS connection refuses.
CREATE FUNCTION ke_v3_wire_locks(keys text[]) RETURNS boolean LANGUAGE plpgsql VOLATILE AS $$
DECLARE h bigint;
BEGIN
 IF current_setting('transaction_isolation') <> 'read committed' THEN
  RAISE EXCEPTION 'KE V3 wire admission requires READ COMMITTED' USING ERRCODE = '55000';
 END IF;
 IF EXISTS(SELECT 1 FROM connections WHERE kind = 'nas_pull' AND id <> 13) THEN
  RAISE EXCEPTION 'KE V3 wire admission knows only NAS connection 13';
 END IF;
 IF NOT (pg_try_advisory_xact_lock_shared(7343226011280) AND pg_try_advisory_xact_lock_shared(7343226011281)
   AND pg_try_advisory_xact_lock_shared(7343226011282) AND pg_try_advisory_xact_lock(hashtext('nas_cleanup_day_lane'), 13)) THEN
  RETURN false;
 END IF;
 FOR h IN SELECT DISTINCT nas_stitch_r2_hold_lock('stoarama', k) FROM unnest(keys) k ORDER BY 1 LOOP
  IF NOT pg_try_advisory_xact_lock(h) THEN
   RETURN false;
  END IF;
 END LOOP;
 RETURN true;
END $$;

-- Every committed custody row is sealed: its receipt's seal is checked at commit, members join only their own
-- receipt's transaction, and all three tables are append-only, so no later check repeats the seal.
-- The wire's per-key admission: custody, exactly this run's one attempt bound to this gate receipt, and no
-- live refusal. Raises on anything else.
CREATE FUNCTION ke_v3_retire_admit(k text, run text, gate text) RETURNS void LANGUAGE plpgsql VOLATILE AS $$
DECLARE c ke_v3_custody; why text;
BEGIN
 SELECT * INTO c FROM ke_v3_custody WHERE object_key = k;
 IF NOT FOUND THEN
  RAISE EXCEPTION 'KE key % has no V3 custody', k;
 END IF;
 IF NOT EXISTS(SELECT 1 FROM ke_v3_retire_attempts a WHERE a.custody_id = c.id AND a.run_id = run AND a.gate_receipt_sha256 = gate) THEN
  RAISE EXCEPTION 'KE key % has no attempt by this run and gate receipt', k;
 END IF;
 IF EXISTS(SELECT 1 FROM ke_v3_retire_absent x JOIN ke_v3_retire_attempts a ON a.id = x.attempt_id WHERE a.custody_id = c.id) THEN
  RAISE EXCEPTION 'KE key % is already retired', k;
 END IF;
 why := ke_v3_refusal(k, c.stream_id, c.first_day, c.last_day);
 IF why IS NOT NULL THEN
  RAISE EXCEPTION 'KE key % refused at the wire: %', k, why;
 END IF;
END $$;
