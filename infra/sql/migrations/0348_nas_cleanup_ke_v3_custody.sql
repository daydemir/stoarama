-- Allow the NAS Keep Everything day-cleanup lane to accept verified Durham V3
-- custody (ke_v3_custody) as survivor proof for KE data retired off R2.
--
-- Keeps ke_v3_cover_fence() intact: evidence_kind='stitched' still requires a
-- live R2 survivor, while 'v3_stitched' and 'v3_raw' carry an explicit
-- custody_id foreign key verified by trigger against ke_v3_custody.

ALTER TABLE nas_cleanup_ke_receipts
 ADD COLUMN custody_id bigint REFERENCES ke_v3_custody(id) ON DELETE RESTRICT;

ALTER TABLE nas_cleanup_ke_receipts
 DROP CONSTRAINT nas_cleanup_ke_receipts_evidence_kind_check,
 ADD CONSTRAINT nas_cleanup_ke_receipts_evidence_kind_check
  CHECK (evidence_kind = ANY (ARRAY['stitched'::text, 'raw'::text, 'raw_name_size'::text, 'v3_stitched'::text, 'v3_raw'::text]));

ALTER TABLE nas_cleanup_ke_receipts
 DROP CONSTRAINT nas_cleanup_ke_receipt_kind,
 ADD CONSTRAINT nas_cleanup_ke_receipt_kind CHECK (
  (evidence_kind = 'stitched'::text
   AND custody_id IS NULL
   AND raw_reservation_id IS NULL
   AND raw_permit_attempt IS NULL)
  OR (evidence_kind = ANY (ARRAY['raw'::text, 'raw_name_size'::text])
   AND custody_id IS NULL
   AND raw_reservation_id IS NOT NULL
   AND output_id = 0
   AND object_key <> ''::text
   AND expected_size > 0
   AND expected_etag ~ '^[a-f0-9]{32}$'::text
   AND (phase = 'permit'::text AND raw_permit_attempt IS NOT NULL AND raw_permit_attempt > 0
        OR phase <> 'permit'::text AND raw_permit_attempt IS NULL))
  OR (evidence_kind = 'v3_stitched'::text
   AND custody_id IS NOT NULL
   AND raw_reservation_id IS NULL
   AND raw_permit_attempt IS NULL
   AND output_id > 0
   AND object_key <> ''::text
   AND expected_size > 0
   AND verdict = 'present'::text
   AND head_status = 0
   AND head_size = 0
   AND head_etag = ''::text)
  OR (evidence_kind = 'v3_raw'::text
   AND custody_id IS NOT NULL
   AND raw_reservation_id IS NULL
   AND raw_permit_attempt IS NULL
   AND output_id = 0
   AND object_key <> ''::text
   AND expected_size > 0
   AND expected_etag ~ '^[a-f0-9]{32}$'::text
   AND verdict = 'present'::text
   AND head_status = 0
   AND head_size = 0
   AND head_etag = ''::text)
 );

CREATE OR REPLACE FUNCTION guard_nas_ke_v3_receipt()
RETURNS trigger
LANGUAGE plpgsql
AS $$
DECLARE
 c_key text;
 c_size bigint;
 c_etag text;
BEGIN
 IF NEW.evidence_kind NOT IN ('v3_stitched', 'v3_raw') THEN
  RETURN NEW;
 END IF;
 SELECT object_key, size_bytes, etag
   INTO c_key, c_size, c_etag
 FROM ke_v3_custody
 WHERE id = NEW.custody_id;
 IF NOT FOUND THEN
  RAISE EXCEPTION 'KE V3 receipt custody_id % not found', NEW.custody_id;
 END IF;
 IF c_key <> NEW.object_key OR c_size <> NEW.expected_size THEN
  RAISE EXCEPTION 'KE V3 receipt key/size mismatch for custody_id %', NEW.custody_id;
 END IF;
 IF NEW.evidence_kind = 'v3_raw' THEN
  IF c_etag <> NEW.expected_etag THEN
   RAISE EXCEPTION 'KE V3 raw receipt etag mismatch for custody_id %', NEW.custody_id;
  END IF;
 ELSIF NEW.expected_etag <> '' AND c_etag <> NEW.expected_etag THEN
  RAISE EXCEPTION 'KE V3 stitched receipt etag mismatch for custody_id %', NEW.custody_id;
 END IF;
 RETURN NEW;
END $$;

CREATE TRIGGER nas_cleanup_ke_v3_receipt_guard
 BEFORE INSERT ON nas_cleanup_ke_receipts
 FOR EACH ROW EXECUTE FUNCTION guard_nas_ke_v3_receipt();
ALTER TABLE nas_cleanup_ke_receipts ENABLE ALWAYS TRIGGER nas_cleanup_ke_v3_receipt_guard;
