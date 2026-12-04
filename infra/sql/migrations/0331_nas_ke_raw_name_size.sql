-- Deniz, Dec 4 2026: "file name plus size exact same is fine enough for dupe check".
-- A separately reviewed KE raw twin in K can reserve the same immutable R2
-- survivor key without re-hashing bytes. Catalog SHA is legacy metadata only;
-- historical ACK SHA disagreement is still a veto. The current day-accounted
-- NAS client checks every name/size before any unlink and repeats the exact
-- stat before each unlink. No reservation, permission or deletion is enabled
-- by this migration itself. Existing exact-SHA rows keep 0320's fresh proof.
SET LOCAL lock_timeout = '5s';

ALTER TABLE storage_survivor_reservations
 ADD COLUMN nas_ke_name_size boolean NOT NULL DEFAULT false,
 ADD CONSTRAINT nas_ke_name_size_is_raw CHECK (NOT nas_ke_name_size OR nas_ke_raw);

-- The same outside-window/account/catalog/fence predicates as 0320. Only the
-- historical inventory freshness distinction is different. A stale ACK is
-- not presented as a fresh filesystem observation or fresh SHA proof.
CREATE FUNCTION nas_ke_raw_name_size_valid(cid bigint,rid bigint,sid bigint,p text,d date,b text,e text,k text,n bigint,h text,t text)
RETURNS boolean LANGUAGE sql STABLE AS $$
 SELECT EXISTS (
 SELECT 1 FROM recording_clips c JOIN recordings r ON r.id=c.recording_id
 JOIN nas_media_keep20_effective_windows w ON w.stream_id=r.stream_id
 JOIN nas_inventory_files f ON f.connection_id=13 AND f.clip_id=c.id
 WHERE c.id=cid AND c.recording_id=rid AND r.account_id=47 AND r.stream_id=sid
  AND w.keep_everything AND c.bucket=b AND c.object_key=k
  AND encode(sha256(convert_to(rtrim(c.endpoint,'/'),'UTF8')),'hex')=e
  AND c.display_path=p AND c.size_bytes=n AND c.sha256=h
  AND h ~ '^[a-f0-9]{64}$' AND t ~ '^[a-f0-9]{32}$'
  AND (coalesce(trim(both '"' FROM c.etag),'')='' OR trim(both '"' FROM c.etag)=t)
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
  AND f.state='present' AND f.verified_at IS NOT NULL
  AND f.verified_at<=statement_timestamp()
  AND NOT EXISTS(SELECT 1 FROM recording_clips other
   WHERE other.display_path=p AND other.id<>cid)
  AND NOT EXISTS(SELECT 1 FROM nas_inventory_files other
   WHERE other.connection_id=13 AND other.relative_path=p
    AND other.clip_id<>cid AND other.state IN ('present','mismatch'))
  AND NOT EXISTS(SELECT 1 FROM nas_inventory_unmatched_files other
   WHERE other.connection_id=13 AND other.relative_path=p AND other.state='present')
  AND NOT nas_cleanup_day_receipted_absent(13,p,n,f.verified_at)
  -- The exact bucket/key is unique in recording_clips (0051).
  AND EXISTS(SELECT 1 FROM r2_retirement_writer_fences x WHERE x.bucket=b AND x.endpoint_sha256=e)
 )
$$;

CREATE OR REPLACE FUNCTION guard_nas_ke_raw_reservation() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
 IF NEW.nas_ke_raw AND NOT (CASE WHEN NEW.nas_ke_name_size THEN nas_ke_raw_name_size_valid(NEW.source_id,NEW.nas_ke_recording_id,
  NEW.nas_ke_stream_id,NEW.nas_ke_relative_path,NEW.nas_ke_local_date,NEW.bucket,NEW.endpoint_sha256,
  NEW.location,NEW.size_bytes,NEW.sha256,NEW.etag) ELSE nas_ke_raw_identity_valid(NEW.source_id,NEW.nas_ke_recording_id,
  NEW.nas_ke_stream_id,NEW.nas_ke_relative_path,NEW.nas_ke_local_date,NEW.bucket,NEW.endpoint_sha256,
  NEW.location,NEW.size_bytes,NEW.sha256,NEW.etag) END) THEN
  RAISE EXCEPTION 'KE raw survivor catalogue, NAS SHA, window or writer fence mismatch';
 END IF;
 RETURN NEW;
END $$;
CREATE OR REPLACE FUNCTION nas_cleanup_ke_raw_cover(clip bigint)
RETURNS TABLE (reservation_id bigint, object_key text, size_bytes bigint, etag text, sha256 text,
 bucket text, endpoint_sha256 text, local_date date, manifest_sha256 text)
LANGUAGE sql STABLE AS $$
 SELECT s.id,s.location,s.size_bytes,s.etag,s.sha256,s.bucket,s.endpoint_sha256,s.nas_ke_local_date,s.manifest_sha256
 FROM storage_survivor_reservations s
 WHERE s.nas_ke_raw AND s.source_id=clip
  AND NOT EXISTS(SELECT 1 FROM nas_cleanup_ke_survivors c WHERE c.clip_id=clip
   AND c.load_id=(SELECT max(id) FROM nas_cleanup_ke_survivor_loads))
  AND CASE WHEN s.nas_ke_name_size THEN nas_ke_raw_name_size_valid(s.source_id,s.nas_ke_recording_id,s.nas_ke_stream_id,s.nas_ke_relative_path,
   s.nas_ke_local_date,s.bucket,s.endpoint_sha256,s.location,s.size_bytes,s.sha256,s.etag) ELSE nas_ke_raw_identity_valid(s.source_id,s.nas_ke_recording_id,s.nas_ke_stream_id,s.nas_ke_relative_path,
   s.nas_ke_local_date,s.bucket,s.endpoint_sha256,s.location,s.size_bytes,s.sha256,s.etag) END
$$;


-- Explicitly different provenance; an older API cannot label a name-size
-- reservation as an exact-SHA receipt (and therefore cannot permit it).
ALTER TABLE nas_cleanup_ke_receipts
 DROP CONSTRAINT nas_cleanup_ke_receipts_evidence_kind_check,
 DROP CONSTRAINT nas_cleanup_ke_receipt_kind,
 ADD CONSTRAINT nas_cleanup_ke_receipts_evidence_kind_check
  CHECK(evidence_kind IN ('stitched','raw','raw_name_size')),
 ADD CONSTRAINT nas_cleanup_ke_receipt_kind CHECK (
  (evidence_kind='stitched' AND raw_reservation_id IS NULL AND raw_permit_attempt IS NULL)
  OR (evidence_kind IN ('raw','raw_name_size') AND raw_reservation_id IS NOT NULL AND output_id=0
   AND object_key<>'' AND expected_size>0 AND expected_etag ~ '^[a-f0-9]{32}$'
   AND ((phase='permit' AND raw_permit_attempt IS NOT NULL AND raw_permit_attempt>0)
    OR (phase<>'permit' AND raw_permit_attempt IS NULL)))
 );
CREATE OR REPLACE FUNCTION guard_nas_ke_raw_receipt() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
 IF NEW.evidence_kind IN ('raw','raw_name_size') AND NOT EXISTS(
  SELECT 1 FROM storage_survivor_reservations s
  WHERE s.id=NEW.raw_reservation_id AND s.nas_ke_raw AND s.source_id=NEW.clip_id
   AND s.nas_ke_name_size=(NEW.evidence_kind='raw_name_size')
   AND s.location=NEW.object_key AND s.size_bytes=NEW.expected_size AND s.etag=NEW.expected_etag) THEN
  RAISE EXCEPTION 'KE raw survivor receipt differs from exact reservation and evidence class';
 END IF;
 RETURN NEW;
END $$;
