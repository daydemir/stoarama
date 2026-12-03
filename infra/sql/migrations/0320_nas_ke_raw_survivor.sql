-- An exact raw in R2 may protect an ordinary outside-window KE NAS day.
-- Reuse the existing permanent R2 survivor reservation. Neither the
-- migration nor generic reservations confer day authority; only a new
-- explicitly approved raw reservation can qualify. No retirement is enabled.
SET LOCAL lock_timeout = '5s';

ALTER TABLE storage_survivor_reservations
 ADD COLUMN nas_ke_raw boolean NOT NULL DEFAULT false,
 ADD COLUMN nas_ke_recording_id bigint,
 ADD COLUMN nas_ke_stream_id bigint,
 ADD COLUMN nas_ke_relative_path text,
 ADD COLUMN nas_ke_local_date date,
 ADD COLUMN nas_ke_k_sha256 text,
 ADD CONSTRAINT storage_survivor_ke_raw_identity CHECK (
  (NOT nas_ke_raw AND nas_ke_recording_id IS NULL AND nas_ke_stream_id IS NULL
   AND nas_ke_relative_path IS NULL AND nas_ke_local_date IS NULL AND nas_ke_k_sha256 IS NULL)
  OR (nas_ke_raw AND store='r2' AND source_kind='raw' AND bucket='stoarama'
   AND left(location,8)='managed/' AND length(location)>8 AND octet_length(location)<=1024
   AND etag IS NOT NULL AND etag ~ '^[a-f0-9]{32}$'
   AND nas_ke_recording_id IS NOT NULL AND nas_ke_recording_id>0
   AND nas_ke_stream_id IS NOT NULL AND nas_ke_stream_id>0
   AND nas_ke_relative_path IS NOT NULL AND nas_ke_relative_path<>''
   AND nas_ke_relative_path=btrim(nas_ke_relative_path) AND left(nas_ke_relative_path,1)<>'/'
   AND nas_ke_relative_path !~ '(^|/)\.\.?(/|$)' AND position('//' in nas_ke_relative_path)=0
   AND position(chr(92) in nas_ke_relative_path)=0 AND nas_ke_relative_path !~ '[[:cntrl:]]'
   AND octet_length(nas_ke_relative_path)<=1024
   AND nas_ke_local_date IS NOT NULL AND nas_ke_local_date>=date '2020-01-01'
   AND nas_ke_local_date<date '2028-01-01'
   AND nas_ke_k_sha256 IS NOT NULL AND nas_ke_k_sha256 ~ '^[a-f0-9]{64}$')
 );
CREATE UNIQUE INDEX storage_survivor_ke_raw_clip ON storage_survivor_reservations(source_id) WHERE nas_ke_raw;
-- The same previously reviewed append-only guard, also during replication.
ALTER TABLE storage_survivor_reservations ENABLE ALWAYS TRIGGER storage_survivor_reservation_guard;
ALTER TABLE storage_survivor_reservations ENABLE ALWAYS TRIGGER storage_survivor_reservation_no_truncate;

-- Authoritative identity used at review, reservation admission and every
-- subsequent day check. Fresh NAS SHA evidence is mandatory; a name/size
-- observation by itself is not evidence that the surviving raw has the same
-- bytes. The day lane still checks every other file, hold, window and limit.
CREATE FUNCTION nas_ke_raw_identity_valid(cid bigint,rid bigint,sid bigint,p text,d date,b text,e text,k text,n bigint,h text,t text)
RETURNS boolean LANGUAGE sql STABLE AS $$
 SELECT EXISTS (
 SELECT 1 FROM recording_clips c JOIN recordings r ON r.id=c.recording_id
 JOIN nas_media_keep20_effective_windows w ON w.stream_id=r.stream_id
 JOIN nas_inventory_files f ON f.connection_id=13 AND f.clip_id=c.id
 WHERE c.id=cid AND c.recording_id=rid AND r.account_id=47 AND r.stream_id=sid
  AND w.keep_everything AND c.bucket=b AND c.object_key=k
  AND encode(sha256(convert_to(rtrim(c.endpoint,'/'),'UTF8')),'hex')=e
  AND c.display_path=p AND c.size_bytes=n AND c.sha256=h AND trim(both '"' FROM c.etag)=t
  AND c.purged_at IS NULL AND c.clip_end_at>c.clip_start_at
  -- The exact 0319 source-hold waiver requires registered stitched coverage.
  -- Neither a new nor a preexisting raw reservation may substitute for it.
  AND NOT EXISTS(SELECT 1 FROM nas_cleanup_ke_source_scope scope WHERE scope.clip_id=c.id)
  AND (c.clip_start_at AT TIME ZONE w.timezone)::date=d
  AND (d <= (w.start_at_effective AT TIME ZONE w.timezone)::date - 2
    OR d >= ((w.end_at_effective-interval '1 microsecond') AT TIME ZONE w.timezone)::date + 2)
  AND NOT (c.clip_start_at<w.end_at_effective AND c.clip_end_at>w.start_at_effective)
  AND nas_cleanup_best14_loaded(sid) AND NOT nas_cleanup_best14_day(sid,d)
  AND f.recording_id=rid AND f.relative_path=p AND f.size_bytes=n AND f.sha256=h
  AND f.state='present' AND f.verified_at>=statement_timestamp()-interval '24 hours'
  AND f.verified_at<=statement_timestamp()
  AND NOT nas_cleanup_day_receipted_absent(13,p,n,f.verified_at)
  AND NOT EXISTS(SELECT 1 FROM recording_clips other WHERE other.object_key=k AND other.id<>cid)
  AND EXISTS(SELECT 1 FROM r2_retirement_writer_fences x WHERE x.bucket=b AND x.endpoint_sha256=e)
 )
$$;

CREATE FUNCTION guard_nas_ke_raw_reservation() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
 IF NEW.nas_ke_raw AND NOT nas_ke_raw_identity_valid(NEW.source_id,NEW.nas_ke_recording_id,
  NEW.nas_ke_stream_id,NEW.nas_ke_relative_path,NEW.nas_ke_local_date,NEW.bucket,NEW.endpoint_sha256,
  NEW.location,NEW.size_bytes,NEW.sha256,NEW.etag) THEN
  RAISE EXCEPTION 'KE raw survivor catalogue, NAS SHA, window or writer fence mismatch';
 END IF;
 RETURN NEW;
END $$;
-- Alphabetical trigger order: the existing storage reservation guard still
-- takes the writer and exact-key locks and rejects pending retirements.
CREATE TRIGGER storage_survivor_ke_raw_validate BEFORE INSERT ON storage_survivor_reservations
 FOR EACH ROW EXECUTE FUNCTION guard_nas_ke_raw_reservation();
ALTER TABLE storage_survivor_reservations ENABLE ALWAYS TRIGGER storage_survivor_ke_raw_validate;

-- Raw coverage is an explicit alternative only when the latest completed
-- stitched roster has no cover. A failing stitched HEAD never falls back.
CREATE FUNCTION nas_cleanup_ke_raw_cover(clip bigint)
RETURNS TABLE (reservation_id bigint, object_key text, size_bytes bigint, etag text, sha256 text,
 bucket text, endpoint_sha256 text, local_date date, manifest_sha256 text)
LANGUAGE sql STABLE AS $$
 SELECT s.id,s.location,s.size_bytes,s.etag,s.sha256,s.bucket,s.endpoint_sha256,s.nas_ke_local_date,s.manifest_sha256
 FROM storage_survivor_reservations s
 WHERE s.nas_ke_raw AND s.source_id=clip
  AND NOT EXISTS(SELECT 1 FROM nas_cleanup_ke_survivors c WHERE c.clip_id=clip
   AND c.load_id=(SELECT max(id) FROM nas_cleanup_ke_survivor_loads))
  AND nas_ke_raw_identity_valid(s.source_id,s.nas_ke_recording_id,s.nas_ke_stream_id,s.nas_ke_relative_path,
   s.nas_ke_local_date,s.bucket,s.endpoint_sha256,s.location,s.size_bytes,s.sha256,s.etag)
$$;

-- Historical receipts keep their interpretation. A raw receipt must reference
-- its immutable exact reservation; its expected SHA and roster are obtainable
-- there, not reconstructed from a mutable catalogue.
ALTER TABLE nas_cleanup_ke_receipts
 ADD COLUMN evidence_kind text NOT NULL DEFAULT 'stitched' CHECK(evidence_kind IN ('stitched','raw')),
 ADD COLUMN raw_reservation_id bigint REFERENCES storage_survivor_reservations(id),
 ADD COLUMN raw_permit_attempt integer,
 ADD CONSTRAINT nas_cleanup_ke_receipt_kind CHECK (
  (evidence_kind='stitched' AND raw_reservation_id IS NULL AND raw_permit_attempt IS NULL)
  OR (evidence_kind='raw' AND raw_reservation_id IS NOT NULL AND output_id=0
   AND object_key<>'' AND expected_size>0 AND expected_etag ~ '^[a-f0-9]{32}$'
   AND ((phase='permit' AND raw_permit_attempt IS NOT NULL AND raw_permit_attempt>0)
    OR (phase<>'permit' AND raw_permit_attempt IS NULL)))
 );

CREATE FUNCTION guard_nas_ke_raw_receipt() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
 IF NEW.evidence_kind='raw' AND NOT EXISTS(SELECT 1 FROM storage_survivor_reservations s
  WHERE s.id=NEW.raw_reservation_id AND s.nas_ke_raw AND s.source_id=NEW.clip_id
   AND s.location=NEW.object_key AND s.size_bytes=NEW.expected_size AND s.etag=NEW.expected_etag) THEN
  RAISE EXCEPTION 'KE raw survivor receipt differs from exact reservation';
 END IF;
 RETURN NEW;
END $$;
CREATE TRIGGER nas_cleanup_ke_raw_receipt_guard BEFORE INSERT ON nas_cleanup_ke_receipts
 FOR EACH ROW EXECUTE FUNCTION guard_nas_ke_raw_receipt();
ALTER TABLE nas_cleanup_ke_receipts ENABLE ALWAYS TRIGGER nas_cleanup_ke_raw_receipt_guard;
