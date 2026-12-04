-- Exact one-time KE NAS source-hold scope. Deniz, 2026-12-03:
-- "Delete from NAS (Recommended)" — "Narrow reviewed change for just these
-- 78 days, two reviewers, live R2 check at delete time. Frees 0.72 TB of NAS,
-- matches goal 0 (R2 holds KE stitched). Raw is gone for good."
-- The reviewed cohort and live proof are bound to the exact catalogue TSV:
-- cohort cdbfcc455ed181a3de63fd9ecd64fe416bbe0152d9b9681a090a3db4c7b809ba
-- proof  188217fd804d332290e5bee52742bd222f8977d7b6c8f813246cc8286d2121cd
-- roster aa7bf48824a0926a5e338d61d36aa19d9cc7cae044c9638103e540582a4a9f91
-- Nothing is released by installing this migration. Only an all-or-nothing
-- insertion of the reviewed roster can waive the legacy source hold, and only
-- in the non-swap KE day lane. All original holds, including R2 delivery holds,
-- remain in place. A catalogue, window, contributor or survivor change re-holds.

CREATE TABLE nas_cleanup_ke_source_scope (
 clip_id bigint PRIMARY KEY REFERENCES delivery_nas_source_holds(clip_id),
 survivor_load_id bigint NOT NULL REFERENCES nas_cleanup_ke_survivor_loads(id),
 recording_id bigint NOT NULL CHECK (recording_id>0),
 stream_id bigint NOT NULL CHECK (stream_id>0),
 local_date date NOT NULL,
 size_bytes bigint NOT NULL CHECK (size_bytes>0),
 sha256 text NOT NULL CHECK (sha256 ~ '^[0-9a-f]{64}$'),
 relative_path text NOT NULL CHECK (relative_path<>'' AND strpos(relative_path,chr(9))=0
  AND strpos(relative_path,chr(10))=0 AND strpos(relative_path,chr(13))=0)
);

-- The same function decides both the scoped hold and the survivor rows that
-- will be HEADed. STABLE makes each call see the snapshot of its outer
-- statement, including the current latest survivor load and contributors.
-- No attributable contributor may be uncatalogued, retired, or outside the
-- latest K-protected survivor set. 0261's unattributed GSS hold is a non-KE
-- predicate, not a KE contributor; do not change its meaning. In addition to
-- every 0189 contributor, check any separately attributed GSS output.
-- Validate a set in one statement: bulk import cannot afford 54,729
-- repeated catalogue/retirement lookups for the same 6,779 output keys.
-- The single-clip gate below uses this exact same predicate, not a model of it.
CREATE FUNCTION nas_cleanup_ke_source_scope_valid(clips bigint[])
RETURNS TABLE (clip_id bigint) LANGUAGE sql STABLE AS $$
 WITH candidates AS MATERIALIZED (
  SELECT * FROM nas_cleanup_ke_source_scope s WHERE s.clip_id=ANY(clips)
 ), days AS MATERIALIZED (
  SELECT d.stream_id,d.local_date,w.timezone,w.start_at,w.end_at
  FROM (SELECT DISTINCT stream_id,local_date FROM candidates) d
  CROSS JOIN LATERAL nas_cleanup_day_window(d.stream_id) w
  WHERE w.keep_everything
   AND EXISTS(SELECT 1 FROM nas_media_keep20_epoch WHERE connection_id=13)
   AND (d.local_date<=(w.start_at AT TIME ZONE w.timezone)::date-2
    OR d.local_date>=((w.end_at-interval '1 microsecond') AT TIME ZONE w.timezone)::date+2)
   AND nas_cleanup_best14_loaded(d.stream_id)
   AND NOT nas_cleanup_best14_day(d.stream_id,d.local_date)
 ), scoped AS MATERIALIZED (
  SELECT s.clip_id,s.recording_id,s.survivor_load_id
  FROM candidates s JOIN days w ON w.stream_id=s.stream_id AND w.local_date=s.local_date
  JOIN recording_clips c ON c.id=s.clip_id AND c.recording_id=s.recording_id
   AND c.display_path=s.relative_path AND c.size_bytes=s.size_bytes AND lower(c.sha256)=s.sha256
  JOIN recordings r ON r.id=c.recording_id AND r.stream_id=s.stream_id AND r.account_id=47
  WHERE NOT delivery_nas_source_hold_released(s.clip_id)
   AND c.clip_end_at>c.clip_start_at AND (c.clip_start_at AT TIME ZONE w.timezone)::date=s.local_date
   AND NOT (c.clip_start_at<w.end_at AND c.clip_end_at>w.start_at)
 ), reviewed AS MATERIALIZED (
  SELECT k.clip_id,k.output_id,k.object_key,k.size_bytes,k.sha256,k.etag,k.source
  FROM nas_cleanup_ke_survivors k JOIN scoped s ON s.clip_id=k.clip_id AND s.survivor_load_id=k.load_id
 ), covers AS MATERIALIZED (
  SELECT k.clip_id,k.output_id,k.object_key,k.size_bytes,k.sha256,k.etag,k.source
  FROM nas_cleanup_ke_survivors k JOIN scoped s ON s.clip_id=k.clip_id
  WHERE k.load_id=(SELECT max(id) FROM nas_cleanup_ke_survivor_loads)
 ), valid_outputs AS MATERIALIZED (
  SELECT k.output_id,k.object_key,k.size_bytes,k.sha256,k.source,o.source_clip_ids,h.recording_id
  FROM (SELECT DISTINCT output_id,object_key,size_bytes,sha256,source FROM covers) k
  JOIN recording_collation_outputs o ON o.id=k.output_id AND o.object_key=k.object_key
   AND o.size_bytes=k.size_bytes AND o.sha256=k.sha256 AND o.r2_verified_at IS NOT NULL
  JOIN recording_collation_hours h ON h.id=o.collation_hour_id
  WHERE k.source='ke-cover'
   AND NOT EXISTS(SELECT 1 FROM recording_collation_outputs x WHERE x.object_key=k.object_key AND x.id<>k.output_id)
   AND NOT EXISTS(SELECT 1 FROM delivery_keep_holds h WHERE h.object_key=k.object_key
    AND (h.size_bytes<>k.size_bytes OR (h.sha256<>'' AND lower(h.sha256)<>k.sha256)))
   AND NOT EXISTS(SELECT 1 FROM r2_retirement_reservations h WHERE h.bucket='stoarama' AND h.object_key=k.object_key)
   AND NOT EXISTS(SELECT 1 FROM r2_object_retirements h WHERE h.bucket='stoarama' AND h.object_key=k.object_key)
   AND NOT EXISTS(SELECT 1 FROM r2_inverse_intents h WHERE h.bucket='stoarama' AND h.object_key=k.object_key)
   AND NOT EXISTS(SELECT 1 FROM r2_keep28_intents h WHERE h.bucket='stoarama' AND h.object_key=k.object_key)
   AND NOT EXISTS(SELECT 1 FROM r2_nonraw_intents h WHERE h.bucket='stoarama' AND h.object_key=k.object_key)
 ), contributors AS MATERIALIZED (
  SELECT s.clip_id,d.object_key FROM scoped s
  CROSS JOIN LATERAL delivery_nas_source_hold_clip_objects(s.clip_id) d
 ), changed_cover AS (
  (SELECT * FROM reviewed EXCEPT SELECT * FROM covers)
  UNION ALL
  (SELECT * FROM covers EXCEPT SELECT * FROM reviewed)
 ), bad AS (
  -- Only the exact identities checked in the approved load are accepted;
  -- a wider later load may add unrelated clips, never replace a scoped cover.
  SELECT clip_id FROM changed_cover
  UNION ALL
  -- Every cover itself must still be a valid registered output and name
  -- the exact clip in its lineage; do not drop a bad cover and use another.
  SELECT k.clip_id FROM covers k JOIN scoped s ON s.clip_id=k.clip_id
  LEFT JOIN valid_outputs v ON v.output_id=k.output_id AND v.object_key=k.object_key
   AND v.size_bytes=k.size_bytes AND v.sha256=k.sha256 AND v.source=k.source
   AND v.recording_id=s.recording_id AND k.clip_id=ANY(v.source_clip_ids)
  WHERE v.output_id IS NULL
  UNION ALL
  -- The immutable source hold's complete contributor set is required.
  SELECT d.clip_id FROM contributors d LEFT JOIN covers k
   ON k.clip_id=d.clip_id AND k.object_key=d.object_key WHERE k.clip_id IS NULL
  UNION ALL
  -- A new generation attribution without a registered output is unknown.
  SELECT g.clip_id FROM nas_cleanup_gss_source_generation_clips g JOIN scoped s ON s.clip_id=g.clip_id
  WHERE NOT EXISTS(SELECT 1 FROM nas_cleanup_gss_source_outputs o WHERE o.clip_id=g.clip_id AND o.generation=g.generation)
  UNION ALL
  -- Separately attributed GSS outputs are additional known contributors.
  SELECT g.clip_id FROM nas_cleanup_gss_source_outputs g JOIN scoped s ON s.clip_id=g.clip_id
  LEFT JOIN covers k ON k.clip_id=g.clip_id AND k.object_key=g.object_key AND k.size_bytes=g.size_bytes
   AND (g.etag !~ '^[0-9a-f]{32}$' OR k.etag=g.etag)
  WHERE k.clip_id IS NULL
 )
 SELECT s.clip_id FROM scoped s
 WHERE EXISTS(SELECT 1 FROM contributors d WHERE d.clip_id=s.clip_id)
  AND NOT EXISTS(SELECT 1 FROM bad b WHERE b.clip_id=s.clip_id)
$$;

-- A scoped day cannot acquire other NAS media, even if those clips are
-- independently eligible. The server and runner prefilter share this gate.
CREATE FUNCTION nas_cleanup_ke_source_scope_day_ok(dated bigint[], present bigint[]) RETURNS boolean LANGUAGE sql STABLE AS $$
 SELECT NOT EXISTS(SELECT 1 FROM nas_cleanup_ke_source_scope WHERE clip_id=ANY(dated))
  OR NOT EXISTS(SELECT 1 FROM unnest(present) c(id)
   WHERE NOT EXISTS(SELECT 1 FROM nas_cleanup_ke_source_scope s WHERE s.clip_id=c.id))
$$;

CREATE FUNCTION nas_cleanup_ke_source_scope_ok(clip bigint) RETURNS boolean LANGUAGE sql STABLE AS $$
 SELECT CASE WHEN EXISTS(SELECT 1 FROM nas_cleanup_ke_source_scope s WHERE s.clip_id=clip)
  THEN EXISTS(SELECT 1 FROM nas_cleanup_ke_source_scope_valid(ARRAY[clip])) ELSE false END
$$;

-- Exactly one approved insertion, no mutable completion flag. The transition
-- table gives the statement set, and the primary key prevents concurrent
-- attempts from inserting the same approved roster twice.
CREATE FUNCTION guard_nas_cleanup_ke_source_scope_insert() RETURNS trigger
LANGUAGE plpgsql AS $$
DECLARE clips bigint; days bigint; digest text; bad bigint;
BEGIN
 SELECT count(*),count(DISTINCT (stream_id,regexp_replace(relative_path,'/[^/]+$',''),local_date)),
  encode(sha256(convert_to(
   'clip_id'||chr(9)||'recording_id'||chr(9)||'stream_id'||chr(9)||'local_date'||chr(9)||
   'size_bytes'||chr(9)||'sha256'||chr(9)||'relative_path'||chr(10)||
   string_agg(concat_ws(chr(9),clip_id,recording_id,stream_id,to_char(local_date,'YYYY-MM-DD'),
    size_bytes,sha256,relative_path)||chr(10),'' ORDER BY clip_id),'UTF8')),'hex')
 INTO clips,days,digest FROM new_rows;
 IF clips<>54729 OR days<>78 OR (SELECT count(*) FROM nas_cleanup_ke_source_scope)<>clips
  OR digest IS DISTINCT FROM 'aa7bf48824a0926a5e338d61d36aa19d9cc7cae044c9638103e540582a4a9f91' THEN
  RAISE EXCEPTION 'KE source scope must be the one exact approved 54729-clip 78-day roster';
 END IF;
 IF NOT EXISTS(SELECT 1 FROM nas_cleanup_ke_survivor_loads
  WHERE id=(SELECT max(id) FROM nas_cleanup_ke_survivor_loads)
   AND survivors_sha256='bdd047f84430b8b6658e0e385092a0141d191b351ffbe9488ddf3e21e6562b27'
   AND outputs=13424 AND clips=91517 AND covers=91517)
  OR EXISTS(SELECT 1 FROM new_rows WHERE survivor_load_id<>(SELECT max(id) FROM nas_cleanup_ke_survivor_loads)) THEN
  RAISE EXCEPTION 'KE source scope needs the exact reviewed full survivor load';
 END IF;
 WITH valid AS MATERIALIZED (SELECT clip_id FROM nas_cleanup_ke_source_scope_valid(ARRAY(SELECT clip_id FROM new_rows)))
 SELECT n.clip_id INTO bad FROM new_rows n
 LEFT JOIN valid v ON v.clip_id=n.clip_id
 WHERE v.clip_id IS NULL LIMIT 1;
 IF bad IS NOT NULL THEN
  RAISE EXCEPTION 'KE source scope identity, window or contributor proof refused for clip %',bad;
 END IF;
 RETURN NULL;
END $$;
CREATE TRIGGER nas_cleanup_ke_source_scope_insert AFTER INSERT ON nas_cleanup_ke_source_scope
 REFERENCING NEW TABLE AS new_rows FOR EACH STATEMENT EXECUTE FUNCTION guard_nas_cleanup_ke_source_scope_insert();
CREATE TRIGGER nas_cleanup_ke_source_scope_immutable BEFORE UPDATE OR DELETE ON nas_cleanup_ke_source_scope
 FOR EACH ROW EXECUTE FUNCTION guard_delivery_nas_source_hold_release_immutable();
CREATE TRIGGER nas_cleanup_ke_source_scope_no_truncate BEFORE TRUNCATE ON nas_cleanup_ke_source_scope
 FOR EACH STATEMENT EXECUTE FUNCTION guard_delivery_nas_source_hold_release_immutable();
ALTER TABLE nas_cleanup_ke_source_scope ENABLE ALWAYS TRIGGER nas_cleanup_ke_source_scope_insert;
ALTER TABLE nas_cleanup_ke_source_scope ENABLE ALWAYS TRIGGER nas_cleanup_ke_source_scope_immutable;
ALTER TABLE nas_cleanup_ke_source_scope ENABLE ALWAYS TRIGGER nas_cleanup_ke_source_scope_no_truncate;

-- One shared KE hold definition: 0241 with just its legacy source hold
-- conditionally waived. Only the scoped non-swap base predicates use the
-- validated verdict; all existing one-argument consumers pass false.
CREATE FUNCTION nas_cleanup_day_ke_clip_held_with_scope(clip bigint, scope_valid boolean) RETURNS boolean LANGUAGE sql STABLE AS $$
 SELECT EXISTS(SELECT 1 FROM recording_clips c JOIN recordings r ON r.id=c.recording_id WHERE c.id=clip AND (
  CASE WHEN scope_valid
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

CREATE OR REPLACE FUNCTION nas_cleanup_day_ke_clip_held(clip bigint) RETURNS boolean LANGUAGE sql STABLE AS $$
 SELECT nas_cleanup_day_ke_clip_held_with_scope(clip,false)
$$;

CREATE OR REPLACE FUNCTION nas_cleanup_day_clip_held_base(clip bigint, keep_everything boolean) RETURNS boolean LANGUAGE sql STABLE AS $$
 SELECT CASE WHEN keep_everything THEN nas_cleanup_day_ke_clip_held_with_scope(clip,nas_cleanup_ke_source_scope_ok(clip)) ELSE
  EXISTS(SELECT 1 FROM nas_cleanup_incident_sources h WHERE h.clip_id=clip)
  OR EXISTS(SELECT 1 FROM nas_cleanup_incident_files h WHERE h.kind='raw' AND h.source_id=clip)
  OR EXISTS(SELECT 1 FROM delivery_nas_source_holds h WHERE h.clip_id=clip
   AND NOT delivery_nas_source_hold_released(clip))
  OR nas_cleanup_day_delivery_held(clip) END
$$;

-- A whole day/stream uses one scope proof. Keep the exact same other-hold
-- predicate as the single-clip base and unchanged swap/per-file callers.
CREATE FUNCTION nas_cleanup_day_ke_clips_held(clips bigint[])
RETURNS TABLE (clip_id bigint) LANGUAGE sql STABLE AS $$
 WITH valid AS MATERIALIZED (SELECT * FROM nas_cleanup_ke_source_scope_valid(clips))
 SELECT i.id FROM unnest(clips) i(id) LEFT JOIN valid v ON v.clip_id=i.id
 WHERE nas_cleanup_day_ke_clip_held_with_scope(i.id,v.clip_id IS NOT NULL)
$$;

-- A newer survivor load or contributor can arrive after the base predicate.
-- Recheck the scope in the very statement that chooses the HEAD targets,
-- returning no cover on any mismatch rather than dropping an unsafe target.
CREATE FUNCTION nas_cleanup_ke_survivor_covers(clips bigint[])
RETURNS TABLE (clip_id bigint, output_id bigint, object_key text, size_bytes bigint, etag text, sha256 text)
LANGUAGE sql STABLE AS $$
 WITH valid AS MATERIALIZED (SELECT * FROM nas_cleanup_ke_source_scope_valid(clips))
 SELECT s.clip_id,s.output_id,s.object_key,s.size_bytes,s.etag,s.sha256
 FROM nas_cleanup_ke_survivors s
 LEFT JOIN nas_cleanup_ke_source_scope n ON n.clip_id=s.clip_id
 LEFT JOIN valid v ON v.clip_id=s.clip_id
 WHERE s.load_id=(SELECT max(id) FROM nas_cleanup_ke_survivor_loads) AND s.clip_id=ANY(clips)
  AND (n.clip_id IS NULL OR v.clip_id IS NOT NULL)
 ORDER BY s.clip_id,s.object_key
$$;

CREATE OR REPLACE FUNCTION nas_cleanup_ke_survivor_cover(clip bigint)
RETURNS TABLE (output_id bigint, object_key text, size_bytes bigint, etag text, sha256 text)
LANGUAGE sql STABLE AS $$
 SELECT s.output_id,s.object_key,s.size_bytes,s.etag,s.sha256
 FROM nas_cleanup_ke_survivor_covers(ARRAY[clip]) s
 ORDER BY s.object_key
$$;
