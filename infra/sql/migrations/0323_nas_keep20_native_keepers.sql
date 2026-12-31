-- Native keep20 originals: only restrictive, immutable identity/custody facts.
-- Nothing is enrolled by migration. A keeper is a protection, NOT evidence of
-- decode or slot completion. No deletion authority or R2 object is created.
SET LOCAL lock_timeout = '5s';

CREATE TABLE nas_keep20_native_slots (
 manifest_sha256 text PRIMARY KEY CHECK(manifest_sha256 ~ '^[a-f0-9]{64}$'),
 manifest bytea NOT NULL CHECK(octet_length(manifest) BETWEEN 2 AND 1048576),
 cohort_sha256 text NOT NULL CHECK(cohort_sha256 ~ '^[a-f0-9]{64}$'),
 recording_id bigint NOT NULL REFERENCES recordings(id),
 stream_id bigint NOT NULL REFERENCES streams(id),
 local_date date NOT NULL CHECK(local_date>='2020-01-01' AND local_date<'2028-01-01'),
 delivery_hour integer NOT NULL CHECK(delivery_hour BETWEEN 1 AND 12),
 hour_at timestamptz NOT NULL,
 timezone text NOT NULL,
 CHECK(manifest_sha256=encode(sha256(manifest),'hex')),
 CHECK(hour_at=date_trunc('hour',hour_at AT TIME ZONE 'UTC') AT TIME ZONE 'UTC'),
 CHECK((hour_at AT TIME ZONE timezone)::date=local_date
   AND (hour_at AT TIME ZONE timezone)::time=make_time(7+delivery_hour,0,0)
   AND ((hour_at+interval '1 hour') AT TIME ZONE timezone)=(hour_at AT TIME ZONE timezone)+interval '1 hour'),
 UNIQUE(recording_id,hour_at)
);
CREATE TABLE nas_keep20_native_sources (
 clip_id bigint PRIMARY KEY REFERENCES recording_clips(id),
 manifest_sha256 text NOT NULL REFERENCES nas_keep20_native_slots(manifest_sha256),
 bucket text NOT NULL CHECK(bucket='stoarama'),
 object_key text NOT NULL CHECK(left(object_key,8)='managed/' AND octet_length(object_key)<=1024),
 relative_path text NOT NULL UNIQUE CHECK(relative_path<>'' AND octet_length(relative_path)<=1024
  AND left(relative_path,1)<>'/' AND relative_path !~ '(^|/)\.\.?(/|$)'
  AND position('//' in relative_path)=0 AND position(chr(92) in relative_path)=0 AND relative_path !~ '[[:cntrl:]]'),
 size_bytes bigint NOT NULL CHECK(size_bytes>0),
 sha256 text NOT NULL CHECK(sha256 ~ '^[a-f0-9]{64}$'),
 start_at timestamptz NOT NULL,
 end_at timestamptz NOT NULL CHECK(end_at>start_at),
 inventory_verified_at timestamptz NOT NULL,
 UNIQUE(bucket,object_key)
);
CREATE INDEX nas_keep20_native_sources_slot ON nas_keep20_native_sources(manifest_sha256);

CREATE FUNCTION guard_nas_keep20_native_immutable() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
 RAISE EXCEPTION 'native keep20 evidence is append-only';
END $$;
CREATE TRIGGER nas_keep20_native_slot_immutable BEFORE UPDATE OR DELETE ON nas_keep20_native_slots
 FOR EACH ROW EXECUTE FUNCTION guard_nas_keep20_native_immutable();
CREATE TRIGGER nas_keep20_native_slot_no_truncate BEFORE TRUNCATE ON nas_keep20_native_slots
 FOR EACH STATEMENT EXECUTE FUNCTION guard_nas_keep20_native_immutable();
CREATE TRIGGER nas_keep20_native_source_immutable BEFORE UPDATE OR DELETE ON nas_keep20_native_sources
 FOR EACH ROW EXECUTE FUNCTION guard_nas_keep20_native_immutable();
CREATE TRIGGER nas_keep20_native_source_no_truncate BEFORE TRUNCATE ON nas_keep20_native_sources
 FOR EACH STATEMENT EXECUTE FUNCTION guard_nas_keep20_native_immutable();
ALTER TABLE nas_keep20_native_slots ENABLE ALWAYS TRIGGER nas_keep20_native_slot_immutable;
ALTER TABLE nas_keep20_native_slots ENABLE ALWAYS TRIGGER nas_keep20_native_slot_no_truncate;
ALTER TABLE nas_keep20_native_sources ENABLE ALWAYS TRIGGER nas_keep20_native_source_immutable;
ALTER TABLE nas_keep20_native_sources ENABLE ALWAYS TRIGGER nas_keep20_native_source_no_truncate;

-- Same order as the incident/protection gates. The epoch is first; only try
-- locks, so a busy day/file/R2 lane refuses admission instead of blocking it.
CREATE TRIGGER a_nas_keep20_native_epoch BEFORE INSERT ON nas_keep20_native_sources
 FOR EACH STATEMENT EXECUTE FUNCTION advance_r2_inverse_ke_epoch();
CREATE FUNCTION guard_nas_keep20_native_admission() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
 IF current_setting('transaction_isolation')<>'read committed' THEN
  RAISE EXCEPTION 'native keep20 admission requires READ COMMITTED';
 END IF;
 IF NOT pg_try_advisory_xact_lock_shared(7343226011173)
   OR NOT pg_try_advisory_xact_lock(7343226011103)
   OR NOT pg_try_advisory_xact_lock(7343226011101)
   OR NOT pg_try_advisory_xact_lock(hashtext('nas_cleanup_day_lane'),13) THEN
  RAISE EXCEPTION 'native keep20 protection gate busy' USING ERRCODE='55P03';
 END IF;
 RETURN NULL;
END $$;
CREATE TRIGGER b_nas_keep20_native_admission BEFORE INSERT ON nas_keep20_native_sources
 FOR EACH STATEMENT EXECUTE FUNCTION guard_nas_keep20_native_admission();
ALTER TABLE nas_keep20_native_sources ENABLE ALWAYS TRIGGER a_nas_keep20_native_epoch;
ALTER TABLE nas_keep20_native_sources ENABLE ALWAYS TRIGGER b_nas_keep20_native_admission;

-- An exact slot binds its manifest envelope as well as the actual live keep
-- window. Keep Everything is deliberately excluded by the existing scope rule.
CREATE FUNCTION guard_nas_keep20_native_slot() RETURNS trigger LANGUAGE plpgsql AS $$
DECLARE m jsonb;
BEGIN
 m:=convert_from(NEW.manifest,'UTF8')::jsonb;
 IF NOT coalesce(jsonb_typeof(m)='object'
   AND m->>'cohort_sha256'=NEW.cohort_sha256
   AND (m->>'recording_id')::bigint=NEW.recording_id
   AND (m->>'stream_id')::bigint=NEW.stream_id
   AND (m->>'local_date')::date=NEW.local_date
   AND (m->>'delivery_hour')::int=NEW.delivery_hour
   AND (m->>'hour_at')::timestamptz=NEW.hour_at
   AND m->>'timezone'=NEW.timezone
   AND jsonb_typeof(m->'sources')='array'
   AND jsonb_array_length(m->'sources') BETWEEN 1 AND 200,false)
   OR (SELECT array_agg((e->>'clip_id')::bigint ORDER BY ord) FROM jsonb_array_elements(m->'sources') WITH ORDINALITY x(e,ord))
     IS DISTINCT FROM (SELECT array_agg(c.id ORDER BY c.clip_start_at,c.id) FROM recording_clips c
       WHERE c.recording_id=NEW.recording_id AND c.clip_start_at>=NEW.hour_at AND c.clip_start_at<NEW.hour_at+interval '1 hour')
   OR EXISTS(SELECT 1 FROM recording_clips c WHERE c.recording_id=NEW.recording_id
        AND c.clip_start_at<NEW.hour_at AND c.clip_end_at>NEW.hour_at)
   OR NOT EXISTS(SELECT 1 FROM recordings r JOIN nas_media_keep20_effective_windows w ON w.stream_id=r.stream_id
    WHERE r.id=NEW.recording_id AND r.account_id=47 AND r.stream_id=NEW.stream_id
     AND w.timezone=NEW.timezone AND NOT w.keep_everything
     AND NEW.hour_at>=w.start_at_effective AND NEW.hour_at+interval '1 hour'<=w.end_at_effective) THEN
  RAISE EXCEPTION 'native keep20 manifest envelope or live window differs';
 END IF;
 RETURN NEW;
END $$;
CREATE TRIGGER nas_keep20_native_slot_admission BEFORE INSERT ON nas_keep20_native_slots
 FOR EACH ROW EXECUTE FUNCTION guard_nas_keep20_native_slot();
ALTER TABLE nas_keep20_native_slots ENABLE ALWAYS TRIGGER nas_keep20_native_slot_admission;

CREATE FUNCTION guard_nas_keep20_native_source() RETURNS trigger LANGUAGE plpgsql AS $$
DECLARE slot nas_keep20_native_slots;
BEGIN
 SELECT * INTO STRICT slot FROM nas_keep20_native_slots WHERE manifest_sha256=NEW.manifest_sha256;
 -- Exact ordered manifest is bounded to 200 entries; the task must bind this
 -- full list. A source fact cannot be added for an unrelated clip/path/key.
 IF NOT EXISTS(SELECT 1 FROM jsonb_to_recordset(convert_from(slot.manifest,'UTF8')::jsonb->'sources')
  AS x(clip_id bigint,bucket text,object_key text,relative_path text,size_bytes bigint,sha256 text,start_at timestamptz,end_at timestamptz,inventory_verified_at timestamptz)
  WHERE ROW(x.clip_id,x.bucket,x.object_key,x.relative_path,x.size_bytes,x.sha256,x.start_at,x.end_at,x.inventory_verified_at)
    = ROW(NEW.clip_id,NEW.bucket,NEW.object_key,NEW.relative_path,NEW.size_bytes,NEW.sha256,NEW.start_at,NEW.end_at,NEW.inventory_verified_at)) THEN
  RAISE EXCEPTION 'native keep20 source is not in the exact manifest';
 END IF;
 -- No source/sidecar inventory assertion is manufactured. An old observation
 -- or accounted removal is not a fresh standard NAS ACK. Purged R2 status is
 -- not changed and does not substitute for NAS custody.
 PERFORM 1 FROM recording_clips c JOIN recordings r ON r.id=c.recording_id
  JOIN nas_inventory_files f ON f.connection_id=13 AND f.clip_id=c.id
  JOIN nas_media_keep20_effective_windows w ON w.stream_id=r.stream_id
 WHERE c.id=NEW.clip_id AND r.id=slot.recording_id AND r.stream_id=slot.stream_id AND r.account_id=47
  AND c.bucket=NEW.bucket AND c.object_key=NEW.object_key AND c.display_path=NEW.relative_path
  AND c.size_bytes=NEW.size_bytes AND c.sha256=NEW.sha256 AND c.clip_start_at=NEW.start_at AND c.clip_end_at=NEW.end_at
  AND NEW.start_at>=slot.hour_at AND NEW.start_at<slot.hour_at+interval '1 hour'
  AND NEW.start_at>=w.start_at_effective AND NEW.end_at<=w.end_at_effective AND w.timezone=slot.timezone AND NOT w.keep_everything
  AND f.recording_id=r.id AND f.state='present' AND f.relative_path=NEW.relative_path
  AND f.size_bytes=NEW.size_bytes AND f.sha256=NEW.sha256 AND f.verified_at=NEW.inventory_verified_at
  AND f.verified_at BETWEEN statement_timestamp()-interval '24 hours' AND statement_timestamp()
  AND f.server_received_at BETWEEN statement_timestamp()-interval '24 hours' AND statement_timestamp()
  AND f.sidecar_relative_path=NEW.relative_path||'.stoarama.json' AND f.sidecar_size_bytes>0
  AND f.sidecar_sha256 ~ '^[a-f0-9]{64}$'
  AND NOT nas_cleanup_day_receipted_absent(13,NEW.relative_path,NEW.size_bytes,f.verified_at)
 FOR SHARE OF c,r,f;
 IF NOT FOUND THEN
  RAISE EXCEPTION 'native keep20 source catalogue, live window or fresh NAS ACK mismatch';
 END IF;
 IF EXISTS(SELECT 1 FROM recording_clips c WHERE c.display_path=NEW.relative_path AND c.id<>NEW.clip_id)
   OR nas_cleanup_file_reserved('raw',NEW.clip_id)
   OR EXISTS(SELECT 1 FROM nas_cleanup_day_units u
    WHERE u.relative_dir=regexp_replace(NEW.relative_path,'/[^/]+$','') AND u.local_date=slot.local_date
     AND (u.state IN ('pending','permitted') OR u.attempt>0))
   OR EXISTS(SELECT 1 FROM r2_retirement_reservations r
    WHERE (r.kind='raw' AND r.source_id=NEW.clip_id) OR (r.bucket=NEW.bucket AND r.object_key=NEW.object_key))
   OR EXISTS(SELECT 1 FROM nas_cleanup_frozen_streams f WHERE f.stream_id=slot.stream_id) THEN
  RAISE EXCEPTION 'native keep20 source has ambiguous path or existing cleanup/retirement authority';
 END IF;
 RETURN NEW;
END $$;
CREATE TRIGGER c_nas_keep20_native_source_admission BEFORE INSERT ON nas_keep20_native_sources
 FOR EACH ROW EXECUTE FUNCTION guard_nas_keep20_native_source();
ALTER TABLE nas_keep20_native_sources ENABLE ALWAYS TRIGGER c_nas_keep20_native_source_admission;

-- Extend the same permanent source refusal read by day/swap/file/KE/R2
-- planning, permit and protection export. A later catalog path alias also
-- remains held, not a new route to the original bytes. Preserve distinct IDs
-- and the original incident roster/key facts; no release is added.
CREATE OR REPLACE VIEW nas_cleanup_incident_sources AS
 WITH incident AS (SELECT DISTINCT unnest(raw_source_ids) AS clip_id FROM nas_cleanup_incident_roster)
 SELECT clip_id FROM incident
 UNION ALL
 SELECT n.clip_id FROM nas_keep20_native_sources n
 WHERE NOT EXISTS(SELECT 1 FROM incident i WHERE i.clip_id=n.clip_id)
 UNION ALL
 SELECT c.id FROM nas_keep20_native_sources n JOIN recording_clips c ON c.display_path=n.relative_path
 WHERE c.id<>n.clip_id AND c.display_path<>''
  AND NOT EXISTS(SELECT 1 FROM nas_keep20_native_sources k WHERE k.clip_id=c.id)
  AND NOT EXISTS(SELECT 1 FROM incident i WHERE i.clip_id=c.id);

-- The old per-file planner does not uniformly consult incident sources.
-- Block native originals (including an alias of their physical path) at the
-- DB plan/permit boundaries as well. Existing incident behaviour is unchanged;
-- a close/receipt for an unrelated pre-existing plan is never obstructed.
CREATE FUNCTION nas_keep20_native_source_held(clip bigint,p text) RETURNS boolean LANGUAGE sql STABLE AS $$
 SELECT EXISTS(SELECT 1 FROM nas_keep20_native_sources n
  WHERE n.clip_id=clip OR n.relative_path=p
   OR n.relative_path=(SELECT c.display_path FROM recording_clips c WHERE c.id=clip))
$$;
CREATE FUNCTION guard_nas_keep20_native_file_plan() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
 IF TG_OP='INSERT' OR NEW.mode='enabled' THEN
  IF current_setting('transaction_isolation')<>'read committed'
   OR NOT pg_try_advisory_xact_lock_shared(7343226011103) THEN
   RAISE EXCEPTION 'native keep20 file admission gate busy' USING ERRCODE='55P03';
  END IF;
  IF EXISTS(SELECT 1 FROM jsonb_array_elements(NEW.manifest) x
   WHERE x->>'kind' IN ('raw','certified_stitch_raw')
    AND nas_keep20_native_source_held((x->>'source_id')::bigint,x->>'relative_path')) THEN
   RAISE EXCEPTION 'retention protected: native keep20 original';
  END IF;
 END IF;
 RETURN NEW;
END $$;
CREATE TRIGGER nas_keep20_native_file_plan BEFORE INSERT OR UPDATE OF mode ON nas_cleanup_plans
 FOR EACH ROW EXECUTE FUNCTION guard_nas_keep20_native_file_plan();
ALTER TABLE nas_cleanup_plans ENABLE ALWAYS TRIGGER nas_keep20_native_file_plan;
CREATE FUNCTION guard_nas_keep20_native_file_permit() RETURNS trigger LANGUAGE plpgsql AS $$
DECLARE item jsonb;
BEGIN
 IF NEW.state='delete_issued' THEN
  IF current_setting('transaction_isolation')<>'read committed'
   OR NOT pg_try_advisory_xact_lock_shared(7343226011101) THEN
   RAISE EXCEPTION 'native keep20 file permit gate busy' USING ERRCODE='55P03';
  END IF;
  SELECT coalesce(NEW.item,manifest->(NEW.ordinal-1)) INTO STRICT item FROM nas_cleanup_plans WHERE id=NEW.plan_id;
  IF item->>'kind' IN ('raw','certified_stitch_raw') AND
   nas_keep20_native_source_held((item->>'source_id')::bigint,item->>'relative_path') THEN
   RAISE EXCEPTION 'retention protected: native keep20 original';
  END IF;
 END IF;
 RETURN NEW;
END $$;
CREATE TRIGGER nas_keep20_native_file_permit BEFORE INSERT OR UPDATE OF state,delete_ever_issued ON nas_cleanup_items
 FOR EACH ROW EXECUTE FUNCTION guard_nas_keep20_native_file_permit();
ALTER TABLE nas_cleanup_items ENABLE ALWAYS TRIGGER nas_keep20_native_file_permit;

-- Strict original verification is a separate attestation: neither an enrolled
-- identity nor a merely present ACK is a decoded keep20 continuous part.
-- The native result/ready protocol supplies the evidence; no R2-dependent
-- recording_collation_output/ACK row is synthesized.
CREATE TABLE nas_keep20_native_original_proofs (
 clip_id bigint PRIMARY KEY REFERENCES nas_keep20_native_sources(clip_id),
 task_id bigint NOT NULL REFERENCES nas_stitch_tasks(id),
 manifest_sha256 text NOT NULL REFERENCES nas_keep20_native_slots(manifest_sha256),
 proof jsonb NOT NULL CHECK(jsonb_typeof(proof)='object'),
 verified_at timestamptz NOT NULL DEFAULT clock_timestamp()
);
CREATE INDEX nas_keep20_native_proofs_slot ON nas_keep20_native_original_proofs(manifest_sha256);
CREATE TRIGGER nas_keep20_native_proof_immutable BEFORE UPDATE OR DELETE ON nas_keep20_native_original_proofs
 FOR EACH ROW EXECUTE FUNCTION guard_nas_keep20_native_immutable();
CREATE TRIGGER nas_keep20_native_proof_no_truncate BEFORE TRUNCATE ON nas_keep20_native_original_proofs
 FOR EACH STATEMENT EXECUTE FUNCTION guard_nas_keep20_native_immutable();
ALTER TABLE nas_keep20_native_original_proofs ENABLE ALWAYS TRIGGER nas_keep20_native_proof_immutable;
ALTER TABLE nas_keep20_native_original_proofs ENABLE ALWAYS TRIGGER nas_keep20_native_proof_no_truncate;

CREATE FUNCTION guard_nas_keep20_native_original_proof() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
 IF NOT EXISTS(SELECT 1 FROM nas_keep20_native_sources n
  JOIN nas_keep20_native_slots s ON s.manifest_sha256=n.manifest_sha256
  JOIN nas_stitch_tasks t ON t.id=NEW.task_id AND t.recording_id=s.recording_id AND t.hour_at=s.hour_at
  JOIN nas_inventory_files f ON f.connection_id=13 AND f.clip_id=n.clip_id
  WHERE n.clip_id=NEW.clip_id AND n.manifest_sha256=NEW.manifest_sha256
   AND t.state='verified' AND t.plan->>'class'='keep20_exact' AND t.plan->>'manifest_sha256'=s.manifest_sha256
   AND t.result->>'plan_sha256'=t.plan_sha256 AND t.result->>'class'='keep20_exact'
   AND jsonb_typeof(t.result->'left_out')='array' AND jsonb_typeof(t.result->'originals')='array'
   AND t.result->'outputs'='[]'::jsonb AND t.result->'repairs'='[]'::jsonb
   AND NOT EXISTS(SELECT 1 FROM jsonb_array_elements(t.plan->'joins') j WHERE j<>'false'::jsonb)
   AND f.relative_path=n.relative_path AND f.sha256=n.sha256 AND f.size_bytes=n.size_bytes AND f.state='present'
   AND f.sidecar_sha256=NEW.proof->'input'->'raw_proof'->'sidecar'->>'sha256'
   AND f.sidecar_size_bytes=(NEW.proof->'input'->'raw_proof'->'sidecar'->'identity'->>0)::bigint
   AND NEW.proof->>'relative_path'=n.relative_path
   AND NEW.proof->>'readback_sha256'=n.sha256
   AND (NEW.proof->'input'->>'clip_id')::bigint=n.clip_id
   AND (NEW.proof->'input'->>'size_bytes')::bigint=n.size_bytes AND NEW.proof->'input'->>'sha256'=n.sha256
   AND NEW.proof->>'full_decode'='true' AND NEW.proof->>'original_sources_no_audio'='true'
   AND NEW.proof->'input'->>'retirement_held'='true' AND NEW.proof->'input'->>'repaired'='false'
   AND (NEW.proof->'input'->>'packets')::bigint>0
   AND NEW.proof->'input'->>'packets'=NEW.proof->'input'->>'frames'
   AND NEW.proof->'input'->>'packet_chain_sha256' ~ '^[a-f0-9]{64}$'
   AND NOT EXISTS(SELECT 1 FROM jsonb_array_elements(t.result->'left_out') x WHERE (x #>> '{}')::bigint=n.clip_id)
   AND EXISTS(SELECT 1 FROM jsonb_array_elements(t.result->'originals') x WHERE x=NEW.proof)) THEN
  RAISE EXCEPTION 'native keep20 original proof differs from the registered task result';
 END IF;
 RETURN NEW;
END $$;
CREATE TRIGGER nas_keep20_native_proof_admission BEFORE INSERT ON nas_keep20_native_original_proofs
 FOR EACH ROW EXECUTE FUNCTION guard_nas_keep20_native_original_proof();
ALTER TABLE nas_keep20_native_original_proofs ENABLE ALWAYS TRIGGER nas_keep20_native_proof_admission;

-- Read-only coverage, with explicit proof-vs-protection separation and no
-- credit before the durable readiness ACK. A future window or identity
-- change cannot turn a partial into a complete slot; protections persist.
CREATE VIEW nas_keep20_native_slot_coverage AS
 SELECT s.manifest_sha256,s.cohort_sha256,s.recording_id,s.stream_id,s.local_date,s.delivery_hour,s.hour_at,
 jsonb_array_length(convert_from(s.manifest,'UTF8')::jsonb->'sources') AS expected_sources,
 x.protected_sources,x.verified_sources,x.unverified_source_ids,extra.unexpected_source_ids,
 CASE
  WHEN NOT nas_media_keep20_scope(s.stream_id,s.hour_at,s.hour_at+interval '1 hour') THEN 'window_moved'
  WHEN t.id IS NULL OR t.state IN ('pending','leased','verified') THEN 'pending'
  WHEN NOT coalesce(t.plan->>'class'='keep20_exact' AND t.plan->>'manifest_sha256'=s.manifest_sha256,false) THEN 'held'
  WHEN t.state='held' OR x.verified_sources=0 THEN 'held'
  WHEN t.state='completed_no_retirement' AND x.protected_sources=jsonb_array_length(convert_from(s.manifest,'UTF8')::jsonb->'sources')
   AND x.verified_sources=x.protected_sources AND cardinality(extra.unexpected_source_ids)=0 THEN 'verified_complete'
  ELSE 'partial'
 END AS status
 FROM nas_keep20_native_slots s
 LEFT JOIN nas_stitch_tasks t ON t.recording_id=s.recording_id AND t.hour_at=s.hour_at
 CROSS JOIN LATERAL (
  SELECT coalesce(array_agg(c.id ORDER BY c.clip_start_at,c.id),ARRAY[]::bigint[]) AS unexpected_source_ids
  FROM recording_clips c WHERE c.recording_id=s.recording_id
   AND ((c.clip_start_at>=s.hour_at AND c.clip_start_at<s.hour_at+interval '1 hour'
     AND NOT EXISTS(SELECT 1 FROM nas_keep20_native_sources n WHERE n.manifest_sha256=s.manifest_sha256 AND n.clip_id=c.id))
    OR (c.clip_start_at<s.hour_at AND c.clip_end_at>s.hour_at))
 ) extra
 CROSS JOIN LATERAL (
  SELECT count(*)::integer AS protected_sources,count(*) FILTER(WHERE ok)::integer AS verified_sources,
   coalesce(array_agg(clip_id ORDER BY clip_id) FILTER(WHERE NOT ok),ARRAY[]::bigint[]) AS unverified_source_ids
  FROM (
   SELECT n.clip_id,coalesce(p.task_id=t.id AND p.manifest_sha256=s.manifest_sha256
    AND c.recording_id=s.recording_id AND c.display_path=n.relative_path AND c.bucket=n.bucket AND c.object_key=n.object_key
    AND c.size_bytes=n.size_bytes AND c.sha256=n.sha256 AND c.clip_start_at=n.start_at AND c.clip_end_at=n.end_at
    AND r.stream_id=s.stream_id AND r.account_id=47 AND nas_media_keep20_scope(s.stream_id,n.start_at,n.end_at)
    AND f.state='present' AND f.recording_id=s.recording_id AND f.relative_path=n.relative_path AND f.size_bytes=n.size_bytes
    AND f.sha256=n.sha256 AND f.verified_at>=n.inventory_verified_at
    AND f.sidecar_relative_path=n.relative_path||'.stoarama.json' AND f.sidecar_size_bytes>0
    AND f.sidecar_sha256=p.proof->'input'->'raw_proof'->'sidecar'->>'sha256'
    AND f.sidecar_size_bytes=(p.proof->'input'->'raw_proof'->'sidecar'->'identity'->>0)::bigint
    AND NOT EXISTS(SELECT 1 FROM recording_clips a WHERE a.display_path=n.relative_path AND a.id<>n.clip_id)
    AND NOT nas_cleanup_day_receipted_absent(13,n.relative_path,n.size_bytes,f.verified_at),false) AS ok
   FROM nas_keep20_native_sources n
   LEFT JOIN nas_keep20_native_original_proofs p ON p.clip_id=n.clip_id
   LEFT JOIN recording_clips c ON c.id=n.clip_id
   LEFT JOIN recordings r ON r.id=c.recording_id
   LEFT JOIN nas_inventory_files f ON f.clip_id=n.clip_id AND f.connection_id=13
   WHERE n.manifest_sha256=s.manifest_sha256
  ) v
 ) x;
