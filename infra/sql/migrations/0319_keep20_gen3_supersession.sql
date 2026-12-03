-- The 38 keep-20 hours with repair-ledger exclusions. This migration alone
-- admits no PUT and changes no effective hour: approval and registration are
-- separate, add-only, exact-byte operations. Generation 2 stays authoritative
-- until an approved full generation 3 and all of its parts commit together.
SET LOCAL lock_timeout='5s';
ALTER TABLE recording_collation_hours
 ADD COLUMN supersedes_collation_hour_id bigint UNIQUE REFERENCES recording_collation_hours(id) ON DELETE RESTRICT,
 ADD CHECK(generation IN (2,3)),
 ADD CHECK((generation=3)=(supersedes_collation_hour_id IS NOT NULL)),
 ADD CHECK(generation<>3 OR (status='collated' AND included_clip_count=source_clip_count
  AND excluded_clip_count=0 AND source_clip_count>0 AND supersedes_joined_hour_id IS NULL));

CREATE FUNCTION collation_gen3_target(h text,s text,n int) RETURNS boolean LANGUAGE sql IMMUTABLE AS $$
 SELECT EXISTS(SELECT 1 FROM (VALUES
 ('recovery-keep20pad-20261202__recording-412__date-2026-08-21__hour-02__generation-2','quarantine_only',35),
 ('recovery-keep20pad-20261202__recording-412__date-2026-08-22__hour-12__generation-2','collated',31),
 ('recovery-keep20pad-20261202__recording-414__date-2026-09-16__hour-04__generation-2','quarantine_only',14),
 ('recovery-keep20pad-20261202__recording-414__date-2026-09-16__hour-11__generation-2','collated',14),
 ('recovery-keep20pad-20261202__recording-414__date-2026-09-17__hour-05__generation-2','quarantine_only',5),
 ('recovery-keep20pad-20261202__recording-433__date-2026-09-16__hour-04__generation-2','quarantine_only',10),
 ('recovery-keep20pad-20261202__recording-433__date-2026-09-16__hour-06__generation-2','quarantine_only',3),
 ('recovery-keep20pad-20261202__recording-433__date-2026-09-16__hour-08__generation-2','quarantine_only',6),
 ('recovery-keep20pad-20261202__recording-433__date-2026-09-16__hour-09__generation-2','quarantine_only',19),
 ('recovery-keep20pad-20261202__recording-433__date-2026-09-16__hour-12__generation-2','collated',55),
 ('recovery-keep20pad-20261202__recording-433__date-2026-09-17__hour-03__generation-2','quarantine_only',26),
 ('recovery-keep20pad-20261202__recording-433__date-2026-09-17__hour-05__generation-2','quarantine_only',26),
 ('recovery-keep20pad-20261202__recording-433__date-2026-09-18__hour-04__generation-2','quarantine_only',26),
 ('recovery-keep20pad-20261202__recording-433__date-2026-09-18__hour-12__generation-2','collated',28),
 ('recovery-keep20pad-20261202__recording-442__date-2026-09-16__hour-01__generation-2','collated',56),
 ('recovery-keep20pad-20261202__recording-442__date-2026-09-16__hour-02__generation-2','quarantine_only',57),
 ('recovery-keep20pad-20261202__recording-442__date-2026-09-16__hour-03__generation-2','quarantine_only',57),
 ('recovery-keep20pad-20261202__recording-442__date-2026-09-16__hour-05__generation-2','collated',31),
 ('recovery-keep20pad-20261202__recording-442__date-2026-09-16__hour-06__generation-2','collated',49),
 ('recovery-keep20pad-20261202__recording-442__date-2026-09-16__hour-07__generation-2','collated',56),
 ('recovery-keep20pad-20261202__recording-442__date-2026-09-16__hour-08__generation-2','quarantine_only',6),
 ('recovery-keep20pad-20261202__recording-442__date-2026-09-16__hour-09__generation-2','collated',18),
 ('recovery-keep20pad-20261202__recording-442__date-2026-09-16__hour-10__generation-2','collated',56),
 ('recovery-keep20pad-20261202__recording-442__date-2026-09-16__hour-11__generation-2','quarantine_only',55),
 ('recovery-keep20pad-20261202__recording-442__date-2026-09-17__hour-01__generation-2','collated',56),
 ('recovery-keep20pad-20261202__recording-442__date-2026-09-17__hour-02__generation-2','quarantine_only',6),
 ('recovery-keep20pad-20261202__recording-442__date-2026-09-17__hour-04__generation-2','collated',51),
 ('recovery-keep20pad-20261202__recording-442__date-2026-09-17__hour-05__generation-2','quarantine_only',5),
 ('recovery-keep20pad-20261202__recording-442__date-2026-09-18__hour-01__generation-2','collated',55),
 ('recovery-keep20pad-20261202__recording-442__date-2026-09-18__hour-02__generation-2','collated',54),
 ('recovery-keep20pad-20261202__recording-442__date-2026-09-18__hour-03__generation-2','collated',56),
 ('recovery-keep20pad-20261202__recording-442__date-2026-09-18__hour-04__generation-2','quarantine_only',25),
 ('recovery-keep20pad-20261202__recording-442__date-2026-09-18__hour-06__generation-2','collated',56),
 ('recovery-keep20pad-20261202__recording-442__date-2026-09-18__hour-07__generation-2','collated',51),
 ('recovery-keep20pad-20261202__recording-442__date-2026-09-18__hour-08__generation-2','quarantine_only',56),
 ('recovery-keep20pad-20261202__recording-442__date-2026-09-18__hour-09__generation-2','collated',55),
 ('recovery-keep20pad-20261202__recording-442__date-2026-09-18__hour-10__generation-2','collated',55),
 ('recovery-keep20pad-20261202__recording-442__date-2026-09-18__hour-11__generation-2','quarantine_only',56)
 ) v(hour_id,status,excluded) WHERE v.hour_id=h AND v.status=s AND v.excluded=n)
$$;

-- One immutable approval is the complete attempt. Store the exact manifest
-- bytes, not a reserialization, and its parsed part roster atomically.
CREATE TABLE collation_gen3_approvals (
 hour_id text PRIMARY KEY,
 predecessor_id bigint NOT NULL UNIQUE REFERENCES recording_collation_hours(id) ON DELETE RESTRICT,
 predecessor_manifest_sha256 text NOT NULL CHECK(predecessor_manifest_sha256 ~ '^[a-f0-9]{64}$'),
 repair_ledger_sha256 text NOT NULL CHECK(repair_ledger_sha256 ~ '^[a-f0-9]{64}$'),
 manifest_bytes bytea NOT NULL,
 manifest_sha256 text NOT NULL CHECK(manifest_sha256=encode(sha256(manifest_bytes),'hex')),
 manifest jsonb NOT NULL CHECK(manifest=convert_from(manifest_bytes,'UTF8')::jsonb),
 gss_load_id bigint NOT NULL REFERENCES nas_cleanup_gss_roster_loads(id) ON DELETE RESTRICT,
 gss_generations_sha256 text NOT NULL,
 live_generation text NOT NULL,
 rollback_generation text NOT NULL,
 live_registry_sha256 text NOT NULL CHECK(live_registry_sha256 ~ '^[a-f0-9]{64}$'),
 rollback_registry_sha256 text NOT NULL CHECK(rollback_registry_sha256 ~ '^[a-f0-9]{64}$'),
 external_snapshot_sha256 text NOT NULL CHECK(external_snapshot_sha256 ~ '^[a-f0-9]{64}$'),
 endpoint_sha256 text NOT NULL CHECK(endpoint_sha256 ~ '^[a-f0-9]{64}$'),
 approved_at timestamptz NOT NULL DEFAULT clock_timestamp()
);
CREATE FUNCTION collation_gen3_manifest_key(h text) RETURNS text LANGUAGE sql IMMUTABLE AS $$
 SELECT 'joined/recovery-keep20-gen3-20261203/coverage/hours/'||h||'.json'
$$;
CREATE FUNCTION collation_gen3_served(p bigint) RETURNS boolean LANGUAGE sql STABLE AS $$
 SELECT EXISTS(SELECT 1 FROM recording_collation_outputs o JOIN delivery_keep_holds k
  ON k.object_key=o.object_key OR (k.sha256=o.sha256 AND k.size_bytes=o.size_bytes)
  WHERE o.collation_hour_id=p)
 OR EXISTS(SELECT 1 FROM recording_collation_outputs o JOIN delivery_keep_output_dependencies d ON d.output_id=o.id
  WHERE o.collation_hour_id=p)
 OR EXISTS(SELECT 1 FROM recording_collation_outputs o JOIN nas_cleanup_gss_source_outputs s ON s.object_key=o.object_key
  CROSS JOIN delivery_nas_source_hold_release_current() c
  WHERE o.collation_hour_id=p AND s.generation IN (c.p_live,c.p_rollback))
$$;

CREATE FUNCTION collation_gen3_gss_check(a collation_gen3_approvals) RETURNS void LANGUAGE plpgsql AS $$
BEGIN
 IF current_setting('transaction_isolation')<>'read committed' THEN RAISE EXCEPTION 'gen3 requires READ COMMITTED'; END IF;
 IF NOT pg_try_advisory_xact_lock(7343226011280) THEN RAISE EXCEPTION 'gen3 GSS roster busy'; END IF;
 LOCK TABLE gss_public_generation_pin, delivery_keep_holds, delivery_keep_output_dependencies,
 nas_cleanup_gss_roster_loads,nas_cleanup_gss_source_outputs IN SHARE MODE NOWAIT;
 IF NOT EXISTS(SELECT 1 FROM delivery_nas_source_hold_release_current() c JOIN gss_public_generation_pin p
   ON p.generation=c.p_live AND p.singleton
   JOIN nas_cleanup_gss_generation_indexes ix ON ix.generations_sha256=c.p_generations
   WHERE c.p_id=a.gss_load_id AND c.p_generations=a.gss_generations_sha256
    AND c.p_live=a.live_generation AND c.p_rollback=a.rollback_generation
    AND ix.objects->a.live_generation->>'sha256'=a.live_registry_sha256
    AND ix.objects->a.rollback_generation->>'sha256'=a.rollback_registry_sha256)
  OR collation_gen3_served(a.predecessor_id) THEN
  RAISE EXCEPTION 'gen3 GSS predecessor dependency or roster changed';
 END IF;
END $$;


CREATE FUNCTION collation_gen3_old_roster(p recording_collation_hours) RETURNS boolean LANGUAGE sql STABLE AS $$
 SELECT coalesce(jsonb_array_length(p.manifest->'outputs'),-1)=
  (SELECT count(*) FROM recording_collation_outputs o WHERE o.collation_hour_id=p.id)
 AND NOT EXISTS(SELECT 1 FROM recording_collation_outputs o WHERE o.collation_hour_id=p.id AND NOT EXISTS(
  SELECT 1 FROM jsonb_array_elements(p.manifest->'outputs') x WHERE (x->>'part')::int=o.part
   AND (x->>'parts')::int=o.parts AND x->>'object_key'=o.object_key AND (x->>'size_bytes')::bigint=o.size_bytes
   AND x->>'sha256'=o.sha256 AND x->>'nas_relative_path'=o.nas_relative_path
   AND (x->>'start_utc')::timestamptz=o.start_at AND (x->>'end_utc')::timestamptz=o.end_at
   AND abs(extract(epoch FROM ((x->>'r2_verified_at')::timestamptz-o.r2_verified_at)))<=0.000001
   AND ARRAY(SELECT i::bigint FROM jsonb_array_elements_text(x->'source_clip_ids') i)=o.source_clip_ids))
 AND ((p.status='quarantine_only' AND jsonb_array_length(p.manifest->'outputs')=0)
   OR (p.status='collated' AND jsonb_array_length(p.manifest->'outputs')>0))
$$;

-- The same existing day permit and R2 retirement locks, acquired nonblocking,
-- plus table-level exclusion of copy/cleanup/handoff admission phantoms.
-- This lane never releases custody or deletes an old output.
CREATE FUNCTION collation_gen3_custody_check(p recording_collation_hours) RETURNS void LANGUAGE plpgsql AS $$
DECLARE v_clips bigint[]; v_parts bigint[]; v_sid bigint;
BEGIN
 IF current_setting('transaction_isolation')<>'read committed'
 OR NOT pg_try_advisory_xact_lock(7343226011173)
 OR NOT pg_try_advisory_xact_lock(7343226011187)
 OR NOT pg_try_advisory_xact_lock(7343226011103)
 OR NOT pg_try_advisory_xact_lock(7343226011101)
 OR NOT pg_try_advisory_xact_lock(7343226011220)
 OR NOT pg_try_advisory_xact_lock(hashtext('nas_cleanup_day_lane'),13) THEN
  RAISE EXCEPTION 'gen3 custody or writer admission busy';
 END IF;
 LOCK TABLE nas_r2_copy_items,nas_cleanup_day_plans,nas_cleanup_day_units,nas_cleanup_plans,nas_cleanup_items,
  nas_cleanup_source_holds,nas_cleanup_frozen_streams,nas_restore_requests,delivery_nas_handoff_outputs,delivery_nas_handoff_rounds
  IN SHARE MODE NOWAIT;
 SELECT array_agg((x->'clip'->>'clip_id')::bigint) INTO v_clips FROM jsonb_array_elements(p.manifest->'clips') x;
 SELECT coalesce(array_agg(id),ARRAY[]::bigint[]) INTO v_parts FROM recording_collation_outputs WHERE collation_hour_id=p.id;
 SELECT stream_id INTO STRICT v_sid FROM recordings WHERE id=p.recording_id;
 IF NOT collation_gen3_old_roster(p)
 OR EXISTS(SELECT 1 FROM nas_cleanup_frozen_streams WHERE stream_id=v_sid)
 OR EXISTS(SELECT 1 FROM r2_retirement_writer_operations WHERE completed_at IS NULL)
 OR collation_v2_recovery_retirement_pending(p.manifest_object_key)
 OR EXISTS(SELECT 1 FROM recording_collation_outputs o WHERE o.id=ANY(v_parts)
  AND (collation_v2_recovery_retirement_pending(o.object_key)
   OR EXISTS(SELECT 1 FROM storage_survivor_reservations r WHERE r.store='r2' AND r.location=o.object_key)))
 OR EXISTS(SELECT 1 FROM recording_clips c WHERE c.id=ANY(v_clips)
  AND (collation_v2_recovery_retirement_pending(c.object_key) OR collation_v2_recovery_retirement_pending('repaired/'||c.object_key)
   OR EXISTS(SELECT 1 FROM storage_survivor_reservations r WHERE r.store='r2' AND r.location IN(c.object_key,'repaired/'||c.object_key))))
 OR EXISTS(SELECT 1 FROM nas_r2_copy_items i WHERE i.state IN ('pending','leased')
  AND ((i.kind='raw' AND i.source_id=ANY(v_clips)) OR (i.kind='collated' AND i.source_id=ANY(v_parts))))
 OR EXISTS(SELECT 1 FROM nas_restore_requests q WHERE (q.state IN ('pending','leased') OR q.put_expires_at>clock_timestamp())
  AND (q.clip_id=ANY(v_clips) OR q.output_id=ANY(v_parts)))
 OR EXISTS(SELECT 1 FROM nas_cleanup_day_units u JOIN nas_cleanup_day_plans plan ON plan.id=u.plan_id
  WHERE u.stream_id=v_sid AND u.local_date=p.local_date AND u.state IN ('pending','permitted') AND plan.mode<>'retired')
 OR EXISTS(SELECT 1 FROM nas_cleanup_source_holds h JOIN nas_cleanup_plans plan ON plan.id=h.plan_id
  WHERE h.clip_id=ANY(v_clips) AND plan.mode<>'retired')
 OR EXISTS(SELECT 1 FROM nas_cleanup_items i JOIN nas_cleanup_plans plan ON i.plan_id=plan.id
  CROSS JOIN LATERAL (SELECT plan.manifest->(i.ordinal-1) x) item
  WHERE plan.mode<>'retired' AND i.state IN ('pending','leased','would_delete','delete_issued','unverified')
   AND ((item.x->>'kind'='raw' AND (item.x->>'source_id')::bigint=ANY(v_clips))
    OR (item.x->>'kind'='collated' AND (item.x->>'source_id')::bigint=ANY(v_parts))))
 OR EXISTS(SELECT 1 FROM delivery_nas_handoff_outputs d WHERE d.output_id=ANY(v_parts))
 THEN RAISE EXCEPTION 'gen3 predecessor roster, copy, cleanup, handoff or retirement conflict'; END IF;
END $$;

CREATE FUNCTION collation_gen3_source_check(p recording_collation_hours,m jsonb) RETURNS bigint[] LANGUAGE plpgsql AS $$
DECLARE old_ids bigint[]; new_ids bigint[]; live_ids bigint[]; c jsonb; clip recording_clips; r repair_recovery_scope; oldclip jsonb;
BEGIN
 -- Row locks alone cannot exclude a newly inserted clip in the scheduled
 -- hour. Take the catalog's write-conflicting SHARE lock NOWAIT, then
 -- repeat the same scheduled-hour membership predicate as the planner.
 LOCK TABLE recording_clips IN SHARE MODE NOWAIT;
 SELECT array_agg((x->'clip'->>'clip_id')::bigint ORDER BY (x->'clip'->>'clip_id')::bigint)
 INTO old_ids FROM jsonb_array_elements(p.manifest->'clips') x;
 SELECT array_agg((x->'clip'->>'clip_id')::bigint ORDER BY (x->'clip'->>'clip_id')::bigint)
 INTO new_ids FROM jsonb_array_elements(m->'clips') x;
 SELECT array_agg(id ORDER BY id) INTO live_ids FROM recording_clips
 WHERE recording_id=p.recording_id
 AND clip_start_at>=(p.manifest->>'scheduled_start_utc')::timestamptz
 AND clip_start_at<(p.manifest->>'scheduled_end_utc')::timestamptz;
 IF old_ids IS NULL OR old_ids IS DISTINCT FROM new_ids OR old_ids IS DISTINCT FROM live_ids OR cardinality(old_ids)<>p.source_clip_count
 OR cardinality(old_ids)<>(SELECT count(DISTINCT i) FROM unnest(old_ids) i)
 THEN RAISE EXCEPTION 'gen3 full predecessor source set differs'; END IF;
 FOR c IN SELECT value FROM jsonb_array_elements(m->'clips') LOOP
  IF (c->>'part')::int IS NULL OR (c->>'part')::int<1 OR (c->>'part')::int>jsonb_array_length(m->'outputs') OR c->>'disposition' IS DISTINCT FROM 'included' OR c->'clip'->>'known_broken'='true' OR c->'clip'->>'purged'='true'
   THEN RAISE EXCEPTION 'gen3 cannot exclude sources'; END IF;
  SELECT * INTO STRICT clip FROM recording_clips WHERE id=(c->'clip'->>'clip_id')::bigint FOR SHARE NOWAIT;
  SELECT value INTO STRICT oldclip FROM jsonb_array_elements(p.manifest->'clips') WHERE (value->'clip'->>'clip_id')::bigint=clip.id;
  IF clip.recording_id<>p.recording_id OR c->'clip'->>'bucket' IS DISTINCT FROM clip.bucket
   OR (c->'clip'->>'start_utc')::timestamptz IS DISTINCT FROM clip.clip_start_at
   OR (c->'clip'->>'end_utc')::timestamptz IS DISTINCT FROM clip.clip_end_at
   OR (c->'clip'->>'recording_id')::bigint IS DISTINCT FROM clip.recording_id
   OR coalesce((c->'clip'->>'recording_job_id')::bigint,0)<>coalesce(clip.recording_job_id,0)
   OR coalesce(c->'clip'->>'capture_attempt_id','')<>coalesce(clip.capture_attempt_id::text,'')
   OR coalesce(c->'clip'->>'capture_lease_token','')<>coalesce(clip.capture_lease_token::text,'')
   OR coalesce((c->'clip'->>'capture_sequence')::bigint,0)<>coalesce(clip.capture_sequence,0)
   OR oldclip->'clip'->>'bucket' IS DISTINCT FROM clip.bucket
   OR (oldclip->'clip'->>'recording_id')::bigint IS DISTINCT FROM clip.recording_id
   OR (oldclip->'clip'->>'start_utc')::timestamptz IS DISTINCT FROM clip.clip_start_at
   OR (oldclip->'clip'->>'end_utc')::timestamptz IS DISTINCT FROM clip.clip_end_at
   OR oldclip->'clip'->>'object_key' IS DISTINCT FROM clip.object_key OR oldclip->'clip'->>'sha256' IS DISTINCT FROM clip.sha256
   OR (oldclip->'clip'->>'size_bytes')::bigint IS DISTINCT FROM clip.size_bytes
   THEN RAISE EXCEPTION 'gen3 source catalog changed'; END IF;
  SELECT * INTO r FROM repair_recovery_scope WHERE clip_id=clip.id;
  IF FOUND THEN
   IF r.original_key<>clip.object_key OR r.original_sha256<>clip.sha256 OR r.original_size<>clip.size_bytes
   OR c->'clip'->>'object_key' IS DISTINCT FROM r.repaired_key
   OR c->'clip'->>'sha256' IS DISTINCT FROM r.repaired_sha256
   OR (c->'clip'->>'size_bytes')::bigint IS DISTINCT FROM r.repaired_size
   OR c->'clip'->'repaired_from'->>'object_key' IS DISTINCT FROM r.original_key
   OR c->'clip'->'repaired_from'->>'sha256' IS DISTINCT FROM r.original_sha256
   OR (c->'clip'->'repaired_from'->>'size_bytes')::bigint IS DISTINCT FROM r.original_size
   THEN RAISE EXCEPTION 'gen3 repaired source differs from exact approval'; END IF;
  ELSE
   IF oldclip->>'disposition' IS DISTINCT FROM 'included' OR clip.purged_at IS NOT NULL
   OR c->'clip'->>'object_key' IS DISTINCT FROM clip.object_key
   OR c->'clip'->>'sha256' IS DISTINCT FROM clip.sha256
   OR (c->'clip'->>'size_bytes')::bigint IS DISTINCT FROM clip.size_bytes OR c->'clip' ? 'repaired_from'
   THEN RAISE EXCEPTION 'gen3 unapproved repair or old exclusion'; END IF;
  END IF;
 END LOOP;
 RETURN old_ids;
END $$;

CREATE FUNCTION collation_gen3_approve_guard() RETURNS trigger LANGUAGE plpgsql AS $$
DECLARE p recording_collation_hours; m jsonb:=NEW.manifest; o jsonb;
DECLARE old_ids bigint[]; output_ids bigint[]; n int; ord int:=0;
BEGIN
 IF current_setting('transaction_isolation')<>'read committed' THEN RAISE EXCEPTION 'gen3 approval requires READ COMMITTED'; END IF;
 IF NOT pg_try_advisory_xact_lock(7343226011173) OR NOT pg_try_advisory_xact_lock(7343226011187)
 OR NOT pg_try_advisory_xact_lock(7343226011103) OR NOT pg_try_advisory_xact_lock(7343226011101)
 OR NOT pg_try_advisory_xact_lock(7343226011220) THEN RAISE EXCEPTION 'gen3 approval protection busy'; END IF;
 LOCK TABLE collation_gen3_approvals IN SHARE ROW EXCLUSIVE MODE NOWAIT;
 LOCK TABLE recording_collation_hours,recording_collation_outputs IN SHARE MODE NOWAIT;
 SELECT * INTO STRICT p FROM recording_collation_hours WHERE id=NEW.predecessor_id;
 PERFORM collation_gen3_custody_check(p);
 PERFORM collation_gen3_gss_check(NEW);
 IF p.generation<>2 OR NOT collation_gen3_target(p.hour_id,p.status,p.excluded_clip_count)
 OR p.manifest_sha256<>NEW.predecessor_manifest_sha256
 OR NEW.hour_id<>format('recovery-keep20-gen3-20261203__recording-%s__date-%s__hour-%s__generation-3',
   p.recording_id,to_char(p.local_date,'YYYY-MM-DD'),lpad(p.delivery_hour::text,2,'0'))
 OR EXISTS(SELECT 1 FROM recording_collation_hours h WHERE h.recording_id=p.recording_id AND h.local_date=p.local_date
  AND h.delivery_hour=p.delivery_hour AND h.generation>=3)
 OR NOT EXISTS(SELECT 1 FROM repair_recovery_closed)
 OR NOT EXISTS(SELECT 1 FROM r2_retirement_writer_fences f WHERE f.bucket='stoarama' AND f.endpoint_sha256=NEW.endpoint_sha256)
 OR EXISTS(SELECT 1 FROM r2_retirement_writer_operations WHERE completed_at IS NULL)
 OR EXISTS(SELECT 1 FROM collation_v2_recovery_scope WHERE batch_id='recovery-keep20-gen3-20261203')
 OR EXISTS(SELECT 1 FROM recording_joined_batches WHERE batch_id='recovery-keep20-gen3-20261203')
 OR (NOT EXISTS(SELECT 1 FROM collation_gen3_approvals) AND
  (EXISTS(SELECT 1 FROM recording_collation_hours WHERE batch_id='recovery-keep20-gen3-20261203')
  OR EXISTS(SELECT 1 FROM r2_retirement_writer_operations WHERE starts_with(object_key,'joined/recovery-keep20-gen3-20261203/'))))
 OR collation_v2_recovery_retirement_pending(p.manifest_object_key)
 OR EXISTS(SELECT 1 FROM recording_collation_outputs WHERE collation_hour_id=p.id AND collation_v2_recovery_retirement_pending(object_key))
 THEN RAISE EXCEPTION 'gen3 predecessor, repair closure or batch not approved'; END IF;
 IF (m->>'generation')::int IS DISTINCT FROM 3 OR m->>'status' IS DISTINCT FROM 'collated'
 OR m->>'batch_id' IS DISTINCT FROM 'recovery-keep20-gen3-20261203' OR m->>'hour_id' IS DISTINCT FROM NEW.hour_id
 OR (m->>'recording_id')::bigint IS DISTINCT FROM p.recording_id OR (m->>'local_date')::date IS DISTINCT FROM p.local_date
 OR (m->>'delivery_hour')::int IS DISTINCT FROM p.delivery_hour::int
 OR (m->'supersession'->>'predecessor_id')::bigint IS DISTINCT FROM p.id
 OR m->'supersession'->>'predecessor_manifest_sha256' IS DISTINCT FROM NEW.predecessor_manifest_sha256
 OR m->'supersession'->>'repair_ledger_sha256' IS DISTINCT FROM NEW.repair_ledger_sha256
 OR m ? 'supersedes_hour_id'
 OR m->>'policy_version' IS DISTINCT FROM p.manifest->>'policy_version'
 OR m->'seam_policy' IS DISTINCT FROM p.manifest->'seam_policy'
 OR m->>'scheduled_start_utc' IS DISTINCT FROM p.manifest->>'scheduled_start_utc'
 OR m->>'scheduled_end_utc' IS DISTINCT FROM p.manifest->>'scheduled_end_utc'
 THEN RAISE EXCEPTION 'gen3 manifest identity differs'; END IF;
 old_ids:=collation_gen3_source_check(p,m);
 n:=jsonb_array_length(m->'outputs');
 IF n IS NULL OR n=0 OR n>99 OR NOT collation_v2_recovery_new_key(collation_gen3_manifest_key(NEW.hour_id))
 OR collation_v2_recovery_retirement_pending(collation_gen3_manifest_key(NEW.hour_id))
 OR EXISTS(SELECT 1 FROM storage_survivor_reservations WHERE store='r2' AND location=collation_gen3_manifest_key(NEW.hour_id))
 THEN RAISE EXCEPTION 'gen3 manifest key or parts invalid'; END IF;
 FOR o IN SELECT value FROM jsonb_array_elements(m->'outputs') LOOP
  ord:=ord+1;
  IF (o->>'part')::int IS DISTINCT FROM ord OR (o->>'parts')::int IS DISTINCT FROM n
   OR (o->>'size_bytes')::bigint IS NULL OR (o->>'size_bytes')::bigint<=0 OR (o->>'size_bytes')::bigint>5363466240 OR NOT coalesce(o->>'sha256' ~ '^[a-f0-9]{64}$',false)
   OR (o->>'start_utc')::timestamptz IS NULL OR (o->>'end_utc')::timestamptz IS NULL
   OR (o->>'end_utc')::timestamptz<=(o->>'start_utc')::timestamptz
   OR o->>'object_key' IS DISTINCT FROM 'joined/recovery-keep20-gen3-20261203/objects/'||(o->>'sha256')||'.mp4'
   OR NOT coalesce(o->>'nas_relative_path' ~ '_gen3_',false) OR o ? 'r2_verified_at'
   OR o->'verification'->>'payload_chain_matches' IS DISTINCT FROM 'true'
   OR o->'verification'->>'video_timing_matches' IS DISTINCT FROM 'true'
   OR o->'verification'->>'edge_decode_ok' IS DISTINCT FROM 'true'
   OR NOT collation_v2_recovery_new_key(o->>'object_key') OR collation_v2_recovery_retirement_pending(o->>'object_key')
   OR EXISTS(SELECT 1 FROM recording_collation_outputs WHERE nas_relative_path=o->>'nas_relative_path')
   OR EXISTS(SELECT 1 FROM collation_gen3_approvals a CROSS JOIN LATERAL jsonb_array_elements(a.manifest->'outputs') z
    WHERE z->>'object_key'=o->>'object_key' OR z->>'nas_relative_path'=o->>'nas_relative_path')
   OR EXISTS(SELECT 1 FROM storage_survivor_reservations WHERE store='r2' AND location=o->>'object_key')
   OR jsonb_array_length(o->'source_clip_ids') IS NULL OR jsonb_array_length(o->'source_clip_ids')=0
   OR EXISTS(SELECT 1 FROM jsonb_array_elements(m->'clips') d WHERE (d->>'part')::int=ord
       AND NOT (o->'source_clip_ids' @> jsonb_build_array((d->'clip'->>'clip_id')::bigint)))
   THEN RAISE EXCEPTION 'gen3 part approval differs'; END IF;
 END LOOP;
 SELECT array_agg(i::bigint ORDER BY i::bigint) INTO output_ids
 FROM jsonb_array_elements(m->'outputs') z CROSS JOIN LATERAL jsonb_array_elements_text(z->'source_clip_ids') i;
 IF output_ids IS DISTINCT FROM old_ids
 OR (SELECT count(DISTINCT z->>'object_key') FROM jsonb_array_elements(m->'outputs') z)<>n
 OR (SELECT count(DISTINCT z->>'nas_relative_path') FROM jsonb_array_elements(m->'outputs') z)<>n
 THEN RAISE EXCEPTION 'gen3 output source union or key roster differs'; END IF;
 -- Also surface the reserved prefix to the direct r2prune protection export.
 INSERT INTO r2_owner_keep_prefixes(bucket,prefix,decision)
 VALUES('stoarama','joined/recovery-keep20-gen3-20261203/','Exact reviewed keep-20 supersession, permanent'),
 ('stoarama','joined/recovery-keep20pad-20261202/','Existing keep20 recovery batch; predecessor evidence permanently retained')
 ON CONFLICT(bucket,prefix) DO NOTHING;
 RETURN NEW;
END $$;
CREATE TRIGGER collation_gen3_approve_guard BEFORE INSERT ON collation_gen3_approvals
 FOR EACH ROW EXECUTE FUNCTION collation_gen3_approve_guard();
ALTER TABLE collation_gen3_approvals ENABLE ALWAYS TRIGGER collation_gen3_approve_guard;
CREATE TRIGGER collation_gen3_approval_immutable BEFORE UPDATE OR DELETE ON collation_gen3_approvals
 FOR EACH ROW EXECUTE FUNCTION repair_recovery_immutable();
CREATE TRIGGER collation_gen3_approval_no_truncate BEFORE TRUNCATE ON collation_gen3_approvals
 FOR EACH STATEMENT EXECUTE FUNCTION repair_recovery_immutable();
ALTER TABLE collation_gen3_approvals ENABLE ALWAYS TRIGGER collation_gen3_approval_immutable;
ALTER TABLE collation_gen3_approvals ENABLE ALWAYS TRIGGER collation_gen3_approval_no_truncate;

CREATE FUNCTION collation_gen3_write(b text,h text,k text,n bigint,sha text) RETURNS boolean LANGUAGE sql STABLE AS $$
 SELECT b='stoarama' AND NOT EXISTS(SELECT 1 FROM r2_retirement_writer_fences f WHERE f.bucket<>b)
 AND EXISTS(SELECT 1 FROM collation_gen3_approvals a JOIN r2_retirement_writer_fences f ON f.bucket=b AND f.endpoint_sha256=a.endpoint_sha256 WHERE a.hour_id=h AND
   ((k=collation_gen3_manifest_key(h) AND n=octet_length(a.manifest_bytes) AND sha=a.manifest_sha256)
   OR EXISTS(SELECT 1 FROM jsonb_array_elements(a.manifest->'outputs') o
    WHERE k=o->>'object_key' AND n=(o->>'size_bytes')::bigint AND sha=o->>'sha256')))
 AND NOT collation_v2_recovery_retirement_pending(k)
$$;

CREATE FUNCTION collation_gen3_hour_matches(h recording_collation_hours) RETURNS boolean LANGUAGE sql STABLE AS $$
 SELECT EXISTS(SELECT 1 FROM collation_gen3_approvals a WHERE a.hour_id=h.hour_id
 AND a.predecessor_id=h.supersedes_collation_hour_id AND h.generation=3 AND collation_v2_recovery_identity(h)
 AND a.manifest_sha256=h.manifest_sha256 AND a.manifest=h.manifest
 AND h.status='collated' AND h.excluded_clip_count=0 AND h.included_clip_count=h.source_clip_count
 AND h.source_clip_count=jsonb_array_length(a.manifest->'clips')
 AND h.join_count=(SELECT count(*) FROM jsonb_array_elements(a.manifest->'seams') s WHERE s->>'decision'='join')
 AND h.split_count=(SELECT count(*) FROM jsonb_array_elements(a.manifest->'seams') s WHERE s->>'decision'='split'))
$$;
CREATE FUNCTION collation_gen3_part_matches(o recording_collation_outputs) RETURNS boolean LANGUAGE sql STABLE AS $$
 SELECT EXISTS(SELECT 1 FROM recording_collation_hours h JOIN collation_gen3_approvals a ON a.hour_id=h.hour_id
 CROSS JOIN LATERAL jsonb_array_elements(a.manifest->'outputs') p
 WHERE h.id=o.collation_hour_id AND h.generation=3 AND h.xmin=pg_current_xact_id()::xid
 AND (p->>'part')::int=o.part AND (p->>'parts')::int=o.parts
 AND p->>'object_key'=o.object_key AND p->>'nas_relative_path'=o.nas_relative_path
 AND (p->>'size_bytes')::bigint=o.size_bytes AND p->>'sha256'=o.sha256
 AND (p->>'start_utc')::timestamptz=o.start_at AND (p->>'end_utc')::timestamptz=o.end_at
 AND ARRAY(SELECT i::bigint FROM jsonb_array_elements_text(p->'source_clip_ids') i)=o.source_clip_ids
 AND o.r2_verified_at>=a.approved_at AND o.r2_verified_at<=clock_timestamp()
 AND NOT collation_v2_recovery_retirement_pending(o.object_key))
$$;

-- Both directions of the serving race are sealed. The registration transaction
-- takes SHARE on the immutable hold tables before checking dependencies; an
-- import after registration cannot acquire a predecessor hold.
CREATE FUNCTION collation_gen3_reverse_hold() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
 IF current_setting('transaction_isolation')<>'read committed' THEN RAISE EXCEPTION 'delivery hold import requires READ COMMITTED for gen3 dependency exclusion'; END IF;
 IF TG_TABLE_NAME='delivery_keep_holds' THEN
  IF EXISTS(SELECT 1 FROM recording_collation_outputs o JOIN recording_collation_hours h ON h.supersedes_collation_hour_id=o.collation_hour_id
   WHERE o.object_key=NEW.object_key OR (o.sha256=NEW.sha256 AND o.size_bytes=NEW.size_bytes))
  THEN RAISE EXCEPTION 'cannot serve a superseded gen3 predecessor'; END IF;
 ELSIF EXISTS(SELECT 1 FROM recording_collation_outputs o JOIN recording_collation_hours h ON h.supersedes_collation_hour_id=o.collation_hour_id
   WHERE o.id=NEW.output_id) THEN RAISE EXCEPTION 'cannot depend on a superseded gen3 predecessor'; END IF;
 RETURN NEW;
END $$;
CREATE TRIGGER collation_gen3_reverse_hold BEFORE INSERT OR UPDATE ON delivery_keep_holds FOR EACH ROW EXECUTE FUNCTION collation_gen3_reverse_hold();
CREATE TRIGGER collation_gen3_reverse_hold BEFORE INSERT OR UPDATE ON delivery_keep_output_dependencies FOR EACH ROW EXECUTE FUNCTION collation_gen3_reverse_hold();
ALTER TABLE delivery_keep_holds ENABLE ALWAYS TRIGGER collation_gen3_reverse_hold;
ALTER TABLE delivery_keep_output_dependencies ENABLE ALWAYS TRIGGER collation_gen3_reverse_hold;
-- Existing immutable-hold contracts apply in replica mode too. Truncation
-- after any supersession approval would destroy the dependency proof.
ALTER TABLE delivery_keep_holds ENABLE ALWAYS TRIGGER delivery_hold_identity;
ALTER TABLE delivery_keep_output_dependencies ENABLE ALWAYS TRIGGER delivery_output_dependency_immutable;
CREATE FUNCTION collation_gen3_hold_no_truncate() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
 IF current_setting('transaction_isolation')<>'read committed' OR EXISTS(SELECT 1 FROM collation_gen3_approvals)
 THEN RAISE EXCEPTION 'gen3 delivery dependency history cannot be truncated'; END IF;
 RETURN NULL;
END $$;
CREATE TRIGGER collation_gen3_hold_no_truncate BEFORE TRUNCATE ON delivery_keep_holds FOR EACH STATEMENT EXECUTE FUNCTION collation_gen3_hold_no_truncate();
CREATE TRIGGER collation_gen3_hold_no_truncate BEFORE TRUNCATE ON delivery_keep_output_dependencies FOR EACH STATEMENT EXECUTE FUNCTION collation_gen3_hold_no_truncate();
ALTER TABLE delivery_keep_holds ENABLE ALWAYS TRIGGER collation_gen3_hold_no_truncate;
ALTER TABLE delivery_keep_output_dependencies ENABLE ALWAYS TRIGGER collation_gen3_hold_no_truncate;


CREATE FUNCTION collation_gen3_hour_lock(h text) RETURNS bigint LANGUAGE sql IMMUTABLE AS $$
 SELECT hashtextextended('collation-gen3-hour:'||h,0)
$$;
CREATE FUNCTION collation_gen3_session_locked(h text) RETURNS boolean LANGUAGE sql STABLE AS $$
 SELECT repair_recovery_advisory_held(7343226011187,'ExclusiveLock')
  AND repair_recovery_advisory_held(collation_gen3_hour_lock(h),'ExclusiveLock')
$$;

CREATE FUNCTION collation_gen3_hour_guard() RETURNS trigger LANGUAGE plpgsql AS $$
DECLARE a collation_gen3_approvals; p recording_collation_hours;
BEGIN
 IF NEW.generation=3 THEN
  IF NOT pg_try_advisory_xact_lock(7343226011187)
   OR NOT pg_try_advisory_xact_lock(collation_gen3_hour_lock(NEW.hour_id)) THEN RAISE EXCEPTION 'gen3 writer busy'; END IF;
  IF NOT collation_gen3_hour_matches(NEW) OR NOT collation_v2_recovery_new_key(NEW.manifest_object_key)
   OR collation_v2_recovery_retirement_pending(NEW.manifest_object_key)
   OR EXISTS(SELECT 1 FROM r2_retirement_writer_operations WHERE completed_at IS NULL)
   THEN RAISE EXCEPTION 'gen3 registration not admitted'; END IF;
  SELECT * INTO STRICT a FROM collation_gen3_approvals WHERE hour_id=NEW.hour_id;
  IF NOT EXISTS(SELECT 1 FROM r2_retirement_writer_fences f WHERE f.bucket='stoarama' AND f.endpoint_sha256=a.endpoint_sha256)
   THEN RAISE EXCEPTION 'gen3 registration exact endpoint fence changed'; END IF;
  SELECT * INTO STRICT p FROM recording_collation_hours WHERE id=a.predecessor_id;
  PERFORM collation_gen3_custody_check(p);
  PERFORM collation_gen3_source_check(p,a.manifest);
  PERFORM collation_gen3_gss_check(a);
 ELSIF NEW.batch_id='recovery-keep20-gen3-20261203' THEN RAISE EXCEPTION 'gen3 batch is reserved';
 END IF;
 RETURN NEW;
END $$;
CREATE FUNCTION collation_gen3_output_guard() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
 IF current_setting('transaction_isolation')<>'read committed' THEN RAISE EXCEPTION 'collation output admission requires READ COMMITTED'; END IF;
 IF EXISTS(SELECT 1 FROM collation_gen3_approvals WHERE predecessor_id=NEW.collation_hour_id)
 THEN RAISE EXCEPTION 'approved predecessor output roster is sealed'; END IF;
 IF EXISTS(SELECT 1 FROM recording_collation_hours WHERE id=NEW.collation_hour_id AND generation=3)
 AND NOT collation_gen3_part_matches(NEW) THEN RAISE EXCEPTION 'gen3 part not approved'; END IF;
 RETURN NEW;
END $$;
CREATE TRIGGER collation_gen3_hour_guard BEFORE INSERT ON recording_collation_hours FOR EACH ROW EXECUTE FUNCTION collation_gen3_hour_guard();
CREATE TRIGGER collation_gen3_output_guard BEFORE INSERT ON recording_collation_outputs FOR EACH ROW EXECUTE FUNCTION collation_gen3_output_guard();
ALTER TABLE recording_collation_hours ENABLE ALWAYS TRIGGER collation_gen3_hour_guard;
ALTER TABLE recording_collation_outputs ENABLE ALWAYS TRIGGER collation_gen3_output_guard;

CREATE FUNCTION collation_gen3_complete() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
 IF NEW.generation=3 AND ((SELECT count(*) FROM recording_collation_outputs WHERE collation_hour_id=NEW.id)
 <> (SELECT jsonb_array_length(manifest->'outputs') FROM collation_gen3_approvals WHERE hour_id=NEW.hour_id)
 OR EXISTS(SELECT 1 FROM recording_collation_outputs o WHERE o.collation_hour_id=NEW.id
  AND (o.xmin<>pg_current_xact_id()::xid OR NOT collation_gen3_part_matches(o))))
 THEN RAISE EXCEPTION 'gen3 registration must commit all approved parts'; END IF;
 RETURN NULL;
END $$;
CREATE CONSTRAINT TRIGGER collation_gen3_complete AFTER INSERT ON recording_collation_hours DEFERRABLE INITIALLY DEFERRED
 FOR EACH ROW EXECUTE FUNCTION collation_gen3_complete();
ALTER TABLE recording_collation_hours ENABLE ALWAYS TRIGGER collation_gen3_complete;

CREATE FUNCTION collation_gen3_seal() RETURNS trigger LANGUAGE plpgsql AS $$
DECLARE h bigint;
BEGIN
 IF current_setting('transaction_isolation')<>'read committed' THEN RAISE EXCEPTION 'collation history mutation requires READ COMMITTED'; END IF;
 IF TG_OP='TRUNCATE' THEN
  IF EXISTS(SELECT 1 FROM collation_gen3_approvals) THEN RAISE EXCEPTION 'gen3 history cannot be truncated'; END IF;
  RETURN NULL;
 END IF;
 IF TG_TABLE_NAME='recording_collation_hours' THEN h:=OLD.id;
 ELSE h:=OLD.collation_hour_id; END IF;
 IF EXISTS(SELECT 1 FROM collation_gen3_approvals WHERE predecessor_id=h)
 OR EXISTS(SELECT 1 FROM recording_collation_hours WHERE id=h AND generation=3)
 THEN RAISE EXCEPTION 'gen3 and predecessor history is immutable'; END IF;
 IF TG_OP='UPDATE' THEN
  IF TG_TABLE_NAME='recording_collation_hours' THEN
   IF NEW.generation=3 OR NEW.supersedes_collation_hour_id IS NOT NULL THEN RAISE EXCEPTION 'gen3 is insert only'; END IF;
  ELSE
   IF EXISTS(SELECT 1 FROM collation_gen3_approvals WHERE predecessor_id=NEW.collation_hour_id)
    OR EXISTS(SELECT 1 FROM recording_collation_hours WHERE id=NEW.collation_hour_id AND generation=3)
   THEN RAISE EXCEPTION 'gen3 output roster is insert only'; END IF;
  END IF;
  RETURN NEW;
 END IF;
 RETURN OLD;
END $$;
DO $$ DECLARE t text; BEGIN
 FOREACH t IN ARRAY ARRAY['recording_collation_hours','recording_collation_outputs'] LOOP
  EXECUTE format('CREATE TRIGGER collation_gen3_seal BEFORE UPDATE OR DELETE ON %I FOR EACH ROW EXECUTE FUNCTION collation_gen3_seal()',t);
  EXECUTE format('CREATE TRIGGER collation_gen3_no_truncate BEFORE TRUNCATE ON %I FOR EACH STATEMENT EXECUTE FUNCTION collation_gen3_seal()',t);
  EXECUTE format('ALTER TABLE %I ENABLE ALWAYS TRIGGER collation_gen3_seal',t);
  EXECUTE format('ALTER TABLE %I ENABLE ALWAYS TRIGGER collation_gen3_no_truncate',t);
 END LOOP;
END $$;

-- One unresolved writer intent per exact new key, and only exact verification
-- or a definitively unsent/refused write completes that operation. Generic
-- generation-2 settlement is not an authority for these keys.
ALTER TABLE r2_retirement_writer_operations
 ADD COLUMN gen3_endpoint_sha256 text CHECK(gen3_endpoint_sha256 ~ '^[a-f0-9]{64}$'),
 ADD CHECK(coalesce(collation_recovery_hour_id LIKE '%__generation-3',false)=(gen3_endpoint_sha256 IS NOT NULL)),
 ADD COLUMN gen3_wire_started_at timestamptz,
 ADD COLUMN gen3_wire_backend_pid integer,
 ADD COLUMN gen3_wire_backend_start timestamptz,
 ADD CHECK((gen3_wire_started_at IS NULL AND gen3_wire_backend_pid IS NULL AND gen3_wire_backend_start IS NULL)
 OR (collation_recovery_hour_id IS NOT NULL AND collation_recovery_hour_id LIKE '%__generation-3' AND gen3_wire_started_at IS NOT NULL
  AND gen3_wire_backend_pid IS NOT NULL AND gen3_wire_backend_start IS NOT NULL));
CREATE UNIQUE INDEX collation_gen3_open_hour ON r2_retirement_writer_operations(collation_recovery_hour_id)
 WHERE completed_at IS NULL AND collation_recovery_hour_id LIKE '%__generation-3';
CREATE UNIQUE INDEX collation_gen3_open_key ON r2_retirement_writer_operations(bucket,object_key)
 WHERE completed_at IS NULL AND collation_recovery_hour_id LIKE '%__generation-3';
CREATE FUNCTION collation_gen3_intent_guard() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
 IF TG_OP='TRUNCATE' THEN
  IF current_setting('transaction_isolation')<>'read committed' THEN RAISE EXCEPTION 'gen3 history truncate requires READ COMMITTED'; END IF;
  IF EXISTS(SELECT 1 FROM r2_retirement_writer_operations WHERE collation_recovery_hour_id LIKE '%__generation-3')
   THEN RAISE EXCEPTION 'gen3 intent history cannot be truncated'; END IF;
  RETURN NULL;
 END IF;
 IF TG_OP='INSERT' THEN
  IF NEW.collation_recovery_hour_id LIKE '%__generation-3' THEN
   IF current_setting('transaction_isolation')<>'read committed'
   OR NOT collation_gen3_session_locked(NEW.collation_recovery_hour_id)
   OR NEW.completed_at IS NOT NULL OR NEW.gen3_wire_started_at IS NOT NULL
   OR NOT EXISTS(SELECT 1 FROM collation_gen3_approvals a WHERE a.hour_id=NEW.collation_recovery_hour_id AND a.endpoint_sha256=NEW.gen3_endpoint_sha256)
   OR EXISTS(SELECT 1 FROM r2_retirement_writer_operations WHERE completed_at IS NULL)
   OR NOT collation_gen3_write(NEW.bucket,NEW.collation_recovery_hour_id,NEW.object_key,NEW.size_bytes,NEW.sha256)
   THEN RAISE EXCEPTION 'gen3 wire intent outside exact drained pinned approval'; END IF;
   PERFORM storage_survivor_guard_r2_write(NEW.bucket,NEW.object_key);
  END IF;
  RETURN NEW;
 END IF;
 IF OLD.collation_recovery_hour_id LIKE '%__generation-3' THEN
  IF TG_OP='DELETE' THEN RAISE EXCEPTION 'gen3 intent history is immutable'; END IF;
  IF current_setting('transaction_isolation')<>'read committed' OR NOT collation_gen3_session_locked(OLD.collation_recovery_hour_id)
   OR OLD.completed_at IS NOT NULL
   OR (to_jsonb(NEW)-ARRAY['completed_at','gen3_wire_started_at','gen3_wire_backend_pid','gen3_wire_backend_start'])<>
      (to_jsonb(OLD)-ARRAY['completed_at','gen3_wire_started_at','gen3_wire_backend_pid','gen3_wire_backend_start'])
   THEN RAISE EXCEPTION 'gen3 intent update requires pinned session and immutable identity'; END IF;
  IF NEW.completed_at IS NOT NULL AND NEW.completed_at>=OLD.started_at
   AND NEW.gen3_wire_started_at IS NOT DISTINCT FROM OLD.gen3_wire_started_at
   AND NEW.gen3_wire_backend_pid IS NOT DISTINCT FROM OLD.gen3_wire_backend_pid
   AND NEW.gen3_wire_backend_start IS NOT DISTINCT FROM OLD.gen3_wire_backend_start THEN RETURN NEW; END IF;
  IF OLD.gen3_wire_started_at IS NULL AND NEW.completed_at IS NULL AND NEW.gen3_wire_started_at IS NOT NULL
   AND NEW.gen3_wire_backend_pid=pg_backend_pid()
   AND NEW.gen3_wire_backend_start=(SELECT backend_start FROM pg_stat_activity WHERE pid=pg_backend_pid()) THEN RETURN NEW; END IF;
  RAISE EXCEPTION 'gen3 intent may mark one wire attempt or complete once';
 ELSIF TG_OP='UPDATE' AND NEW.collation_recovery_hour_id LIKE '%__generation-3' THEN
  RAISE EXCEPTION 'gen3 intent is insert only';
 END IF;
 IF TG_OP='DELETE' THEN RETURN OLD; END IF;
 RETURN NEW;
END $$;
CREATE TRIGGER collation_gen3_intent_guard BEFORE INSERT OR UPDATE OR DELETE ON r2_retirement_writer_operations
 FOR EACH ROW EXECUTE FUNCTION collation_gen3_intent_guard();
CREATE TRIGGER collation_gen3_intent_no_truncate BEFORE TRUNCATE ON r2_retirement_writer_operations
 FOR EACH STATEMENT EXECUTE FUNCTION collation_gen3_intent_guard();
ALTER TABLE r2_retirement_writer_operations ENABLE ALWAYS TRIGGER collation_gen3_intent_guard;
ALTER TABLE r2_retirement_writer_operations ENABLE ALWAYS TRIGGER collation_gen3_intent_no_truncate;

CREATE FUNCTION collation_gen3_mark_wire(op bigint) RETURNS void LANGUAGE plpgsql AS $$
BEGIN
 UPDATE r2_retirement_writer_operations o SET gen3_wire_started_at=clock_timestamp(),gen3_wire_backend_pid=pg_backend_pid(),
  gen3_wire_backend_start=(SELECT backend_start FROM pg_stat_activity WHERE pid=pg_backend_pid())
 WHERE o.id=op AND o.completed_at IS NULL AND o.gen3_wire_started_at IS NULL
 AND collation_gen3_session_locked(o.collation_recovery_hour_id)
 AND collation_gen3_write(o.bucket,o.collation_recovery_hour_id,o.object_key,o.size_bytes,o.sha256);
 IF NOT FOUND THEN RAISE EXCEPTION 'gen3 durable wire marker refused'; END IF;
END $$;

-- Reserve only gen3's exact keys; no generation-2 day scope.
CREATE FUNCTION collation_gen3_scope_guard() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
 IF NEW.batch_id='recovery-keep20-gen3-20261203' THEN RAISE EXCEPTION 'gen3 batch cannot have day scope'; END IF;
 RETURN NEW;
END $$;
CREATE TRIGGER collation_gen3_scope_guard BEFORE INSERT OR UPDATE ON collation_v2_recovery_scope
 FOR EACH ROW EXECUTE FUNCTION collation_gen3_scope_guard();
ALTER TABLE collation_v2_recovery_scope ENABLE ALWAYS TRIGGER collation_gen3_scope_guard;


CREATE OR REPLACE FUNCTION collation_v2_recovery_held(k text) RETURNS boolean LANGUAGE sql STABLE AS $$
 SELECT EXISTS(SELECT 1 FROM collation_v2_recovery_scope s
   WHERE starts_with(s.batch_id,'recovery-') AND starts_with(k,'joined/'||s.batch_id||'/'))
  OR EXISTS(SELECT 1 FROM recording_collation_outputs o JOIN recording_collation_hours h ON h.id=o.collation_hour_id
   JOIN collation_v2_recovery_scope s ON s.batch_id=h.batch_id AND s.recording_id=h.recording_id AND s.local_date=h.local_date
   WHERE o.object_key=k)
  OR EXISTS(SELECT 1 FROM recording_collation_hours h
   JOIN collation_v2_recovery_scope s ON s.batch_id=h.batch_id AND s.recording_id=h.recording_id AND s.local_date=h.local_date
   WHERE h.manifest_object_key=k)
 OR EXISTS(SELECT 1 FROM collation_gen3_approvals a WHERE k=collation_gen3_manifest_key(a.hour_id)
  OR EXISTS(SELECT 1 FROM jsonb_array_elements(a.manifest->'outputs') p WHERE p->>'object_key'=k))
 OR EXISTS(SELECT 1 FROM collation_gen3_approvals a JOIN recording_collation_hours p ON p.id=a.predecessor_id
  WHERE k=p.manifest_object_key OR EXISTS(SELECT 1 FROM recording_collation_outputs o WHERE o.collation_hour_id=p.id AND o.object_key=k))
$$;

CREATE OR REPLACE FUNCTION collation_v2_recovery_write(b text, hour text, k text, n bigint, sha text) RETURNS boolean LANGUAGE sql STABLE AS $$
 SELECT (collation_v2_recovery_scope_of(hour, true)
  AND NOT EXISTS(SELECT 1 FROM r2_retirement_writer_fences f WHERE f.bucket<>b) AND (
  (EXISTS(SELECT 1 FROM recording_collation_hours h JOIN recording_collation_outputs o ON o.collation_hour_id=h.id
     WHERE h.hour_id=hour AND collation_v2_recovery_identity(h) AND o.object_key=k AND o.sha256=sha AND o.size_bytes=n)
   AND NOT collation_v2_recovery_retirement_pending(k))
  OR (starts_with(hour,'recovery-')
   AND (k='joined/'||split_part(hour,'__',1)||'/coverage/hours/'||hour||'.json'
    OR k='joined/'||split_part(hour,'__',1)||'/objects/'||sha||'.mp4')
   AND NOT EXISTS(SELECT 1 FROM recording_collation_hours h WHERE h.hour_id=hour
    OR (h.generation=2 AND h.recording_id=substring(hour FROM '__recording-([0-9]+)__')::bigint
     AND h.local_date=substring(hour FROM '__date-([0-9-]{10})__')::date
     AND h.delivery_hour=substring(hour FROM '__hour-([0-9]{2})__')::smallint))
   AND collation_v2_recovery_new_key(k)))) OR collation_gen3_write(b,hour,k,n,sha)
$$;

CREATE OR REPLACE FUNCTION r2_retirement_guard_collation_hour() RETURNS trigger LANGUAGE plpgsql AS $$ BEGIN
 IF NEW.generation=3 AND collation_gen3_hour_matches(NEW) THEN
  PERFORM pg_advisory_xact_lock_shared(7343226011187);
 ELSIF collation_v2_recovery_hour(NEW) AND collation_v2_recovery_new_key(NEW.manifest_object_key) THEN
  PERFORM pg_advisory_xact_lock_shared(7343226011187);
 ELSE
  PERFORM r2_retirement_admit_writer();
 END IF;
 RETURN NEW;
END $$;

CREATE OR REPLACE FUNCTION r2_retirement_guard_collation_output() RETURNS trigger LANGUAGE plpgsql AS $$ BEGIN
 IF collation_gen3_part_matches(NEW) THEN
  PERFORM pg_advisory_xact_lock_shared(7343226011187);
 ELSIF EXISTS(SELECT 1 FROM recording_collation_hours h JOIN recordings r ON r.id=h.recording_id
   WHERE h.id=NEW.collation_hour_id AND h.xmin=pg_current_xact_id()::xid AND collation_v2_recovery_hour(h)
    AND NEW.object_key='joined/'||h.batch_id||'/objects/'||NEW.sha256||'.mp4'
    AND (NEW.start_at AT TIME ZONE r.cron_timezone)::date=h.local_date)
  AND collation_v2_recovery_new_key(NEW.object_key) THEN
  PERFORM pg_advisory_xact_lock_shared(7343226011187);
 ELSE
  PERFORM r2_retirement_admit_writer();
 END IF;
 RETURN NEW;
END $$;

CREATE OR REPLACE FUNCTION collation_v2_recovery_settle(b text, k text) RETURNS integer LANGUAGE sql AS $$
 WITH settled AS (
  UPDATE r2_retirement_writer_operations SET completed_at=clock_timestamp()
  WHERE id IN (SELECT id FROM r2_retirement_writer_operations
   WHERE completed_at IS NULL AND collation_recovery_hour_id IS NOT NULL AND collation_recovery_hour_id NOT LIKE '%__generation-3'
    AND bucket=b AND object_key=k AND collation_v2_recovery_held(k) FOR UPDATE SKIP LOCKED)
  RETURNING 1)
 SELECT count(*)::integer FROM settled
$$;

CREATE OR REPLACE FUNCTION collation_v2_recovery_admit_wire(op bigint) RETURNS void LANGUAGE plpgsql AS $$
DECLARE b text; k text;
BEGIN
 PERFORM pg_advisory_xact_lock_shared(7343226011187);
 SELECT o.bucket,o.object_key INTO b,k FROM r2_retirement_writer_operations o
 WHERE o.id=op AND o.completed_at IS NULL AND o.collation_recovery_hour_id IS NOT NULL
 AND collation_v2_recovery_write(o.bucket,o.collation_recovery_hour_id,o.object_key,o.size_bytes,o.sha256)
 AND (o.collation_recovery_hour_id NOT LIKE '%__generation-3' OR (
  collation_gen3_session_locked(o.collation_recovery_hour_id) AND o.gen3_wire_started_at IS NOT NULL
  AND EXISTS(SELECT 1 FROM collation_gen3_approvals a WHERE a.hour_id=o.collation_recovery_hour_id AND a.endpoint_sha256=o.gen3_endpoint_sha256)
  AND o.gen3_wire_backend_pid=pg_backend_pid()
  AND o.gen3_wire_backend_start=(SELECT backend_start FROM pg_stat_activity WHERE pid=pg_backend_pid())
  AND NOT EXISTS(SELECT 1 FROM r2_retirement_writer_operations x WHERE x.completed_at IS NULL AND x.id<>o.id)))
 FOR SHARE OF o;
 IF NOT FOUND THEN RAISE EXCEPTION 'collation v2 recovery write % is no longer admitted',op; END IF;
 PERFORM storage_survivor_guard_r2_write(b,k);
END $$;

-- Explicit approved gen3 handoff, not a generic recovery-batch exception.
ALTER TABLE delivery_nas_handoff_outputs DROP CONSTRAINT delivery_nas_handoff_outputs_object_key_check,
 ADD CHECK(object_key ~ '^joined/(goodplus-[^/]+|nightly-collation-v2|recovery-keep20-gen3-20261203)/');
CREATE FUNCTION collation_gen3_handoff_guard() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
 IF (starts_with(NEW.object_key,'joined/recovery-keep20-gen3-20261203/')
  OR EXISTS(SELECT 1 FROM recording_collation_outputs o JOIN recording_collation_hours h ON h.id=o.collation_hour_id
   WHERE o.id=NEW.output_id AND h.generation=3)) AND NOT EXISTS(
  SELECT 1 FROM recording_collation_outputs o JOIN recording_collation_hours h ON h.id=o.collation_hour_id
   JOIN collation_gen3_approvals a ON a.hour_id=h.hour_id AND a.predecessor_id=h.supersedes_collation_hour_id
  WHERE h.generation=3 AND h.status='collated' AND o.id=NEW.output_id AND h.recording_id=NEW.recording_id
   AND o.object_key=NEW.object_key AND o.size_bytes=NEW.size_bytes AND o.sha256=NEW.sha256 AND o.nas_relative_path=NEW.nas_relative_path
   AND EXISTS(SELECT 1 FROM delivery_keep_holds k WHERE k.bucket=NEW.bucket AND k.object_key=NEW.object_key
    AND k.kind='video_collated' AND k.etag=NEW.etag AND k.size_bytes=NEW.size_bytes AND k.sha256 IN('',NEW.sha256)))
  THEN RAISE EXCEPTION 'gen3 handoff is not an approved held exact output'; END IF;
 RETURN NEW;
END $$;
CREATE TRIGGER collation_gen3_handoff_guard BEFORE INSERT ON delivery_nas_handoff_outputs
 FOR EACH ROW EXECUTE FUNCTION collation_gen3_handoff_guard();
ALTER TABLE delivery_nas_handoff_outputs ENABLE ALWAYS TRIGGER collation_gen3_handoff_guard;

CREATE OR REPLACE VIEW delivery_nas_handoff_copyable AS
SELECT d.output_id,d.etag,d.roster_sha256,m.device,m.inode,
 coalesce((SELECT max(q.round) FROM delivery_nas_handoff_rounds q WHERE q.roster_sha256=d.roster_sha256),0) AS round
FROM delivery_nas_handoff_outputs d
JOIN delivery_nas_handoff_mounts m ON m.roster_sha256=d.roster_sha256
JOIN recording_collation_outputs o ON o.id=d.output_id AND o.object_key=d.object_key
  AND o.nas_relative_path=d.nas_relative_path AND o.sha256=d.sha256 AND o.size_bytes=d.size_bytes
JOIN recording_collation_hours h ON h.id=o.collation_hour_id AND h.recording_id=d.recording_id
  AND (h.generation=2 OR (h.generation=3 AND EXISTS(SELECT 1 FROM collation_gen3_approvals z WHERE z.hour_id=h.hour_id AND z.predecessor_id=h.supersedes_collation_hour_id))) AND h.status='collated'
JOIN recordings r ON r.id=h.recording_id AND r.account_id=47
JOIN delivery_keep_holds k ON k.bucket=d.bucket AND k.object_key=d.object_key
  AND k.kind='video_collated' AND k.etag=d.etag AND k.size_bytes=d.size_bytes
  AND k.sha256 IN ('',d.sha256);

CREATE OR REPLACE VIEW delivery_nas_handoff_certified AS
SELECT p.output_id,p.recording_id,p.roster_sha256,p.picks_sha256,p.bucket,p.object_key,p.etag,
       p.size_bytes,p.sha256,p.nas_relative_path,d.connection_id,d.round,d.mtime_ns,d.ctime_ns,
       d.inode,d.device,d.root_inode,d.observed_at,check_run.id AS check_id,check_run.checked_at
FROM delivery_nas_handoff_outputs p
JOIN delivery_nas_handoff_mounts m ON m.roster_sha256=p.roster_sha256
JOIN recording_collation_outputs o ON o.id=p.output_id AND o.object_key=p.object_key
 AND o.nas_relative_path=p.nas_relative_path AND o.sha256=p.sha256 AND o.size_bytes=p.size_bytes
JOIN recording_collation_hours h ON h.id=o.collation_hour_id AND h.recording_id=p.recording_id
 AND (h.generation=2 OR (h.generation=3 AND EXISTS(SELECT 1 FROM collation_gen3_approvals z WHERE z.hour_id=h.hour_id AND z.predecessor_id=h.supersedes_collation_hour_id))) AND h.status='collated'
JOIN recordings r ON r.id=h.recording_id AND r.account_id=47
JOIN delivery_nas_handoff_rounds verification ON verification.roster_sha256=p.roster_sha256
 AND NOT EXISTS(SELECT 1 FROM delivery_nas_handoff_rounds newer
  WHERE newer.roster_sha256=p.roster_sha256 AND newer.round>verification.round)
JOIN delivery_nas_handoff_readbacks d ON d.output_id=p.output_id AND d.connection_id=13
 AND d.round=verification.round AND d.observed_at>=verification.started_at AND d.size_bytes=p.size_bytes
 AND d.device=m.device AND d.root_inode=m.inode
JOIN recording_collation_output_acks a ON a.output_id=p.output_id AND a.connection_id=d.connection_id
 AND a.nas_relative_path=p.nas_relative_path AND a.sha256=p.sha256 AND a.size_bytes=p.size_bytes
JOIN delivery_nas_handoff_checks check_run ON check_run.roster_sha256=p.roster_sha256
 AND check_run.round=d.round AND check_run.requested_at>=d.observed_at
 AND check_run.checked_at IS NOT NULL AND check_run.failed_output_id IS NULL
 AND NOT EXISTS(SELECT 1 FROM delivery_nas_handoff_checks newer
  WHERE newer.roster_sha256=check_run.roster_sha256 AND newer.round=check_run.round AND newer.id>check_run.id);
