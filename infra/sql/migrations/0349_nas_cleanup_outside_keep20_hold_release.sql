-- Append-only operator release of stale pre-cutover GSS/delivery source holds
-- for NAS clips strictly outside Keep-20 (±1d guard) and strictly outside the
-- authoritative Best-14 ledger, with zero live pinned GSS outputs and zero
-- delivery_keep_holds (direct or via collated output lineage).
--
-- Owner authorization (Deniz, 2026-12-14): Keep-Everything has moved to Durham
-- V3 and non-Best-14 R2 generations (including rollback) have been retired off
-- R2; NAS should retain Keep-20 only ("leftover old stoarama data remove").
--
-- Accordingly, an explicit row in nas_cleanup_outside_keep20_releases waives
-- ONLY stale delivery_nas_source_holds and non-live/zero-output GSS holds in
-- the NAS day-cleanup lane, while pinning to ALL FOUR live authorities:
--   1. gss_public_generation_pin.generation
--   2. latest nas_cleanup_best14_loads.id for the pinned generation
--   3. latest nas_cleanup_gss_roster_loads.id (which MUST serve the live pin)
--   4. exact live GSS manifest sha256 recorded in nas_cleanup_gss_generation_indexes
-- AND re-checking live nas_cleanup_gss_source_outputs + delivery_keep_holds at
-- USE TIME, so any new Best-14 load, new roster import, new live GSS output,
-- pin move, or new delivery_keep_holds row immediately re-engages every hold.
-- delivery_nas_held() (R2 lanes) and 0348 KE V3 custody checks are untouched.

CREATE TABLE nas_cleanup_outside_keep20_releases (
 clip_id bigint PRIMARY KEY REFERENCES recording_clips(id) ON DELETE RESTRICT,
 live_generation text NOT NULL CHECK (live_generation ~ '^[0-9a-f]{32}$'),
 live_manifest_sha256 text NOT NULL CHECK (live_manifest_sha256 ~ '^[0-9a-f]{64}$'),
 best14_load_id bigint NOT NULL REFERENCES nas_cleanup_best14_loads(id) ON DELETE RESTRICT,
 gss_roster_load_id bigint NOT NULL REFERENCES nas_cleanup_gss_roster_loads(id) ON DELETE RESTRICT,
 reason text NOT NULL CHECK (btrim(reason) <> '' AND length(reason) <= 500),
 released_at timestamptz NOT NULL DEFAULT now()
);

CREATE OR REPLACE FUNCTION nas_cleanup_outside_keep20_releases_immutable()
RETURNS trigger
LANGUAGE plpgsql
AS $$
BEGIN
 RAISE EXCEPTION 'nas_cleanup_outside_keep20_releases is append-only';
END $$;

CREATE TRIGGER nas_cleanup_outside_keep20_releases_no_mutate
 BEFORE UPDATE OR DELETE ON nas_cleanup_outside_keep20_releases
 FOR EACH ROW EXECUTE FUNCTION nas_cleanup_outside_keep20_releases_immutable();
ALTER TABLE nas_cleanup_outside_keep20_releases ENABLE ALWAYS TRIGGER nas_cleanup_outside_keep20_releases_no_mutate;

CREATE TRIGGER nas_cleanup_outside_keep20_releases_no_truncate
 BEFORE TRUNCATE ON nas_cleanup_outside_keep20_releases
 FOR EACH STATEMENT EXECUTE FUNCTION nas_cleanup_outside_keep20_releases_immutable();
ALTER TABLE nas_cleanup_outside_keep20_releases ENABLE ALWAYS TRIGGER nas_cleanup_outside_keep20_releases_no_truncate;

CREATE OR REPLACE FUNCTION guard_nas_cleanup_outside_keep20_release()
RETURNS trigger
LANGUAGE plpgsql
AS $$
DECLARE
 live_gen text;
 latest_b14 bigint;
 latest_gss record;
 manifest_sha text;
 clip_rec record;
 win_rec record;
 start_day date;
 end_day date;
 win_start_day date;
 win_end_day date;
BEGIN
 SELECT generation INTO live_gen FROM gss_public_generation_pin;
 IF NOT FOUND THEN
  RAISE EXCEPTION 'outside-keep20 release requires an active gss_public_generation_pin';
 END IF;
 IF NEW.live_generation <> live_gen THEN
  RAISE EXCEPTION 'outside-keep20 release live_generation % does not match pinned %', NEW.live_generation, live_gen;
 END IF;

 SELECT max(id) INTO latest_b14 FROM nas_cleanup_best14_loads WHERE generation = live_gen;
 IF latest_b14 IS NULL OR NEW.best14_load_id <> latest_b14 THEN
  RAISE EXCEPTION 'outside-keep20 release best14_load_id % does not match latest % for pinned generation %', NEW.best14_load_id, latest_b14, live_gen;
 END IF;

 SELECT l.id, l.live_generation, (i.objects -> live_gen ->> 'sha256') AS live_sha
   INTO latest_gss
 FROM nas_cleanup_gss_roster_loads l
 JOIN nas_cleanup_gss_generation_indexes i ON i.generations_sha256 = l.generations_sha256
 ORDER BY l.id DESC
 LIMIT 1;
 IF NOT FOUND OR NEW.gss_roster_load_id <> latest_gss.id THEN
  RAISE EXCEPTION 'outside-keep20 release gss_roster_load_id % does not match latest roster load', NEW.gss_roster_load_id;
 END IF;
 IF latest_gss.live_generation <> live_gen THEN
  RAISE EXCEPTION 'latest GSS roster load % serves %, not pinned live generation %', latest_gss.id, latest_gss.live_generation, live_gen;
 END IF;
 manifest_sha := latest_gss.live_sha;
 IF manifest_sha IS NULL OR NEW.live_manifest_sha256 <> manifest_sha THEN
  RAISE EXCEPTION 'outside-keep20 release live_manifest_sha256 does not match pinned generation manifest';
 END IF;

 SELECT c.id, c.clip_start_at, c.clip_end_at, r.stream_id
   INTO clip_rec
 FROM recording_clips c
 JOIN recordings r ON r.id = c.recording_id
 WHERE c.id = NEW.clip_id AND r.account_id = 47;
 IF NOT FOUND THEN
  RAISE EXCEPTION 'clip % not found in account 47', NEW.clip_id;
 END IF;
 IF clip_rec.clip_start_at IS NULL OR clip_rec.clip_end_at IS NULL OR clip_rec.clip_end_at <= clip_rec.clip_start_at THEN
  RAISE EXCEPTION 'clip % has invalid bounds', NEW.clip_id;
 END IF;
 IF clip_rec.clip_end_at > clip_rec.clip_start_at + interval '400 days' THEN
  RAISE EXCEPTION 'clip % interval exceeds 400 days', NEW.clip_id;
 END IF;

 IF NOT nas_cleanup_best14_loaded(clip_rec.stream_id) THEN
  RAISE EXCEPTION 'stream % Best-14 ledger is not loaded', clip_rec.stream_id;
 END IF;

 SELECT timezone, start_at, end_at INTO win_rec FROM nas_cleanup_day_window(clip_rec.stream_id);
 IF NOT FOUND THEN
  RAISE EXCEPTION 'stream % has no active Keep-20 day window', clip_rec.stream_id;
 END IF;

 IF clip_rec.clip_start_at < win_rec.end_at AND clip_rec.clip_end_at > win_rec.start_at THEN
  RAISE EXCEPTION 'clip % intersects Keep-20 window', NEW.clip_id;
 END IF;

 win_start_day := (win_rec.start_at AT TIME ZONE win_rec.timezone)::date;
 win_end_day := ((win_rec.end_at - interval '1 microsecond') AT TIME ZONE win_rec.timezone)::date;
 start_day := (clip_rec.clip_start_at AT TIME ZONE win_rec.timezone)::date;
 end_day := ((clip_rec.clip_end_at - interval '1 microsecond') AT TIME ZONE win_rec.timezone)::date;

 IF EXISTS (
  SELECT 1
  FROM generate_series(start_day, end_day, interval '1 day') g(d)
  WHERE (g.d::date > win_start_day - 2 AND g.d::date < win_end_day + 2)
     OR nas_cleanup_best14_day(clip_rec.stream_id, g.d::date)
 ) THEN
  RAISE EXCEPTION 'clip % touches Keep-20 guard band or authoritative Best-14 day', NEW.clip_id;
 END IF;

 IF EXISTS (
  SELECT 1 FROM nas_cleanup_gss_source_generation_clips g
  WHERE g.clip_id = NEW.clip_id
 ) THEN
  RAISE EXCEPTION 'clip % has GSS generation attribution and cannot be released', NEW.clip_id;
 END IF;

 IF EXISTS (
  SELECT 1 FROM nas_cleanup_gss_source_outputs o
  WHERE o.clip_id = NEW.clip_id AND o.generation = live_gen
 ) THEN
  RAISE EXCEPTION 'clip % has a live GSS output in pinned generation %', NEW.clip_id, live_gen;
 END IF;

 IF nas_cleanup_day_delivery_held(NEW.clip_id) THEN
  RAISE EXCEPTION 'clip % has an active delivery_keep_holds entry', NEW.clip_id;
 END IF;

 IF EXISTS (
  SELECT 1
  FROM recording_collation_outputs o
  JOIN delivery_keep_holds h ON h.object_key = o.object_key
  WHERE o.source_clip_ids @> ARRAY[NEW.clip_id]
 ) THEN
  RAISE EXCEPTION 'clip % sources a collated output in delivery_keep_holds', NEW.clip_id;
 END IF;

 RETURN NEW;
END $$;

CREATE TRIGGER nas_cleanup_outside_keep20_releases_guard
 BEFORE INSERT ON nas_cleanup_outside_keep20_releases
 FOR EACH ROW EXECUTE FUNCTION guard_nas_cleanup_outside_keep20_release();
ALTER TABLE nas_cleanup_outside_keep20_releases ENABLE ALWAYS TRIGGER nas_cleanup_outside_keep20_releases_guard;

-- Live use-time check: requires the pin, latest Best-14 load for that pin,
-- latest GSS roster load (serving that exact pin and manifest sha256) to still
-- match the release row, AND re-checks that no live pinned GSS output or
-- delivery_keep_holds entry exists for the clip.
CREATE OR REPLACE FUNCTION nas_cleanup_outside_keep20_released(clip bigint)
RETURNS boolean
LANGUAGE sql
STABLE
AS $$
 SELECT EXISTS (
  SELECT 1
  FROM nas_cleanup_outside_keep20_releases r
  JOIN gss_public_generation_pin p ON p.generation = r.live_generation
  JOIN nas_cleanup_gss_roster_loads l ON l.id = r.gss_roster_load_id AND l.live_generation = p.generation
  JOIN nas_cleanup_gss_generation_indexes i ON i.generations_sha256 = l.generations_sha256
   AND (i.objects -> p.generation ->> 'sha256') = r.live_manifest_sha256
  WHERE r.clip_id = clip
    AND r.best14_load_id = (SELECT max(id) FROM nas_cleanup_best14_loads WHERE generation = p.generation)
    AND r.gss_roster_load_id = (SELECT max(id) FROM nas_cleanup_gss_roster_loads)
    AND NOT EXISTS (
     SELECT 1 FROM nas_cleanup_gss_source_generation_clips g
     WHERE g.clip_id = clip
    )
    AND NOT EXISTS (
     SELECT 1 FROM nas_cleanup_gss_source_outputs o
     WHERE o.clip_id = clip AND o.generation = p.generation
    )
    AND NOT nas_cleanup_day_delivery_held(clip)
    AND NOT EXISTS (
     SELECT 1
     FROM recording_collation_outputs o
     JOIN delivery_keep_holds h ON h.object_key = o.object_key
     WHERE o.source_clip_ids @> ARRAY[clip]
    )
 )
$$;

CREATE OR REPLACE FUNCTION nas_cleanup_day_clip_held_base(clip bigint, keep_everything boolean)
RETURNS boolean
LANGUAGE sql
STABLE
AS $$
 SELECT CASE WHEN keep_everything THEN nas_cleanup_day_ke_clip_held_with_scope(clip,nas_cleanup_ke_source_scope_ok(clip)) ELSE
  EXISTS(SELECT 1 FROM nas_cleanup_incident_sources h WHERE h.clip_id=clip)
  OR EXISTS(SELECT 1 FROM nas_cleanup_incident_files h WHERE h.kind='raw' AND h.source_id=clip)
  OR EXISTS(SELECT 1 FROM delivery_nas_source_holds h WHERE h.clip_id=clip
   AND NOT delivery_nas_source_hold_released(clip)
   AND NOT nas_cleanup_outside_keep20_released(clip))
  OR nas_cleanup_day_delivery_held(clip) END
$$;

CREATE OR REPLACE FUNCTION nas_cleanup_day_ke_clip_held_with_scope(clip bigint, scope_valid boolean)
RETURNS boolean
LANGUAGE sql
STABLE
AS $$
 SELECT EXISTS(SELECT 1 FROM recording_clips c JOIN recordings r ON r.id=c.recording_id WHERE c.id=clip AND (
  CASE WHEN scope_valid OR nas_cleanup_outside_keep20_released(c.id)
   THEN nas_cleanup_day_delivery_held(c.id)
   ELSE delivery_nas_held('raw',c.id,c.display_path,lower(c.sha256),c.size_bytes) END
  OR EXISTS(SELECT 1 FROM nas_cleanup_incident_sources h WHERE h.clip_id=c.id)
  OR EXISTS(SELECT 1 FROM nas_cleanup_incident_files h WHERE h.kind='raw' AND h.source_id=c.id)
  OR EXISTS(SELECT 1 FROM r2_retirement_reservations h WHERE h.kind='raw' AND h.source_id=c.id)
  OR EXISTS(SELECT 1 FROM nas_stitch_r2_input_holds h WHERE h.catalog_clip_id=c.id AND h.released_at IS NULL)
  OR EXISTS(SELECT 1 FROM nas_stitch_tasks t WHERE t.recording_id=r.id
   AND t.hour_at>=date_trunc('hour',c.clip_start_at,'UTC') AND t.hour_at<c.clip_end_at
   AND (t.state IN ('pending','leased','held') OR (t.state='verified' AND t.cleanup_plan_id IS NULL AND t.registration_abandoned_at IS NULL)))
  OR EXISTS(SELECT 1 FROM nas_stitch_r2_hours t WHERE t.recording_id=r.id
   AND t.hour_at>=date_trunc('hour',c.clip_start_at,'UTC') AND t.hour_at<c.clip_end_at AND t.state IN ('pending','leased'))
  OR EXISTS(SELECT 1 FROM recording_joined_snapshot_scopes scope
   JOIN recording_joined_batches batch ON batch.id=scope.batch_record_id AND batch.state='snapshotting'
   WHERE scope.recording_id=r.id AND scope.recording_job_id=c.recording_job_id AND scope.high_water_clip_id>=c.id)
  OR EXISTS(SELECT 1 FROM recording_joined_dry_run_scopes scope
   JOIN recording_joined_dry_runs run ON run.id=scope.dry_run_id
   WHERE scope.recording_id=r.id AND scope.recording_job_id=c.recording_job_id AND scope.high_water_clip_id>=c.id
    AND NOT EXISTS(SELECT 1 FROM recording_joined_batches batch WHERE batch.batch_id=run.batch_id
     AND batch.connection_id=run.connection_id AND batch.generation=run.generation AND batch.state IN ('frozen','index_sealed','published')))
  OR (EXISTS(SELECT 1 FROM recording_joined_source_snapshots snapshot WHERE snapshot.clip_id=c.id)
   AND NOT r2_joined_source_released(c.id))
  OR EXISTS(SELECT 1 FROM nas_cleanup_source_holds h JOIN nas_cleanup_plans p ON p.id=h.plan_id
   WHERE h.clip_id=c.id AND p.mode<>'retired')))
$$;

CREATE OR REPLACE FUNCTION nas_cleanup_day_gss_live(clip bigint)
RETURNS TABLE(generation text, object_key text, size_bytes bigint, etag text, object_known boolean)
LANGUAGE sql
STABLE
AS $$
 WITH released AS (
  SELECT 1 WHERE nas_cleanup_outside_keep20_released(clip)
 ), load AS (
  SELECT l.id, l.live_generation AS live, l.generations_sha256, l.counts,
   coalesce(nullif(l.rollback_generation, ''), coalesce((
    SELECT p.live_generation FROM nas_cleanup_gss_roster_loads p
    WHERE p.id < l.id AND p.live_generation <> l.live_generation
    ORDER BY p.id DESC LIMIT 1), '')) AS rollback
  FROM nas_cleanup_gss_roster_loads l ORDER BY l.id DESC LIMIT 1
 ), indexed AS (
  SELECT l.id, l.live, l.rollback, l.counts, i.generations
  FROM load l JOIN nas_cleanup_gss_generation_indexes i ON i.generations_sha256 = l.generations_sha256
 ), protected AS (
  SELECT l.live AS generation FROM load l
  UNION
  SELECT l.rollback FROM load l WHERE l.rollback <> ''
  UNION
  SELECT g FROM indexed i CROSS JOIN LATERAL unnest(i.generations) g
  WHERE i.rollback = '' AND g <> i.live
 ), unproven AS (
  SELECT 1 WHERE NOT EXISTS(SELECT 1 FROM load l
   JOIN gss_public_generation_pin p ON p.generation = l.live)
 ), clipped AS (
  SELECT pr.generation, coalesce(c.clips, 0) AS rows
  FROM protected pr
  CROSS JOIN load l
  LEFT JOIN nas_cleanup_gss_load_generation_clips_counts c
   ON c.load_id = l.id AND c.generation = pr.generation
  WHERE EXISTS(SELECT 1 FROM nas_cleanup_gss_load_generation_clips_counts cc WHERE cc.load_id = l.id)
  UNION ALL
  SELECT pr.generation, (SELECT count(*) FROM nas_cleanup_gss_source_generation_clips sc
   WHERE sc.generation = pr.generation)
  FROM protected pr
  CROSS JOIN load l
  WHERE NOT EXISTS(SELECT 1 FROM nas_cleanup_gss_load_generation_clips_counts cc WHERE cc.load_id = l.id)
 ), covered AS (
  SELECT 1 FROM indexed i
  JOIN gss_public_generation_pin p ON p.generation = i.live
  WHERE NOT EXISTS(SELECT 1 FROM protected pr WHERE NOT (pr.generation = ANY(i.generations)))
   AND NOT EXISTS(SELECT 1 FROM protected pr
    WHERE coalesce(i.counts ->> pr.generation, '') !~ '^[1-9][0-9]{0,8}$')
   AND NOT EXISTS(SELECT 1 FROM clipped c
    WHERE CASE WHEN coalesce(i.counts ->> c.generation, '') ~ '^[1-9][0-9]{0,8}$'
     THEN c.rows < (i.counts ->> c.generation)::bigint
     ELSE true END)
 ), sourced AS (
  SELECT sc.generation FROM protected
  JOIN nas_cleanup_gss_source_generation_clips sc ON sc.generation = protected.generation AND sc.clip_id = clip
  UNION
  SELECT '' WHERE EXISTS(SELECT 1 FROM nas_cleanup_gss_source_holds h WHERE h.clip_id = clip)
   AND NOT EXISTS(SELECT 1 FROM nas_cleanup_gss_source_generation_clips g WHERE g.clip_id = clip)
   AND NOT EXISTS(SELECT 1 FROM released)
 ), known AS (
  SELECT s.generation, o.object_key, o.size_bytes, o.etag
  FROM sourced s
  JOIN nas_cleanup_gss_source_outputs o ON o.clip_id = clip AND o.generation = s.generation
 ), held_without_proof AS (
  SELECT true WHERE EXISTS(SELECT 1 FROM unproven)
   AND (EXISTS(SELECT 1 FROM nas_cleanup_gss_source_holds h WHERE h.clip_id = clip)
     OR EXISTS(SELECT 1 FROM nas_cleanup_gss_source_generation_clips g WHERE g.clip_id = clip))
 )
 SELECT generation, object_key, size_bytes, etag, true FROM known
 WHERE NOT EXISTS(SELECT 1 FROM held_without_proof)
 UNION ALL
 SELECT s.generation, '', 0::bigint, '', false
 FROM sourced s WHERE NOT EXISTS(SELECT 1 FROM known k WHERE k.generation = s.generation)
  AND NOT EXISTS(SELECT 1 FROM held_without_proof)
 UNION ALL
 SELECT '', '', 0::bigint, '', false FROM held_without_proof
 ORDER BY 1,2
$$;
