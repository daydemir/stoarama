-- KE V3 custody, phase 2b: receipted KE keys leave R2 except the pinned served generation, live keep-20, active jobs
-- and the v4 list (design: records/finish-plan-20261117/ke-v3-copy-20261204/phase2b-design-v3.7.md, sha256
-- 7a1d8ed491f5c2f8b56cd928438fef29e77f30974b9603340ade412a667da06f; no live apply without the fence and NAS owners' GO).
--
-- Deniz, verbatim: "old gss versions i dont care. just keep the latest best 14 on r2 and served through gss for now
-- and delete everything else once its on durham v3"; Dec 5 (via Mooney): "do all the work you need to make sure it can
-- get deleted from R2 after we confirm it's on the V3." Mooney's rulings: RULING-mooney-20261205-phase2b.md (sha256
-- 88e288c9169d9866ae65a2017d5316f1ce42a118ddbab0d788220a134028b367), the ruling every 2b class seals.
--
-- This migration adds:
--  * the enforced publication freeze: one seeded publication_freeze row (never deleted, truncated or re-inserted;
--    never cleared once any retire attempt exists) and pin triggers that refuse every pin change while frozen. A
--    missing or unreadable row is never a frozen row: the pin trigger refuses (the publisher reads it the same way),
--    and retire and record need the actual unique frozen row, so they refuse too;
--  * owner_keep split into owner_keep_prefix, recovery_active and repair_scope (the last two never waived), the
--    delivery page_link hold as a reason, and ke_receipt's real receipt id;
--  * four 2b waiver classes (not_live_served, owner_keep_prefix, v3_transfer, twin_ke_receipt), each re-judged live
--    by its own predicate, written only in the statement that records custody;
--  * ke_v3_survivor_transfers: a permanent R2 reservation's custody moves to V3 custody (the reservation itself is
--    never updated or waived as a set), proven at commit;
--  * V3 retire attempts in the survivor reservation history check, and transferred reservations out of NAS raw cover
--    and raw-permit receipts.
-- No row here deletes anything; r2prune remains the only DELETE path.
SET LOCAL lock_timeout = '5s';

-- New enum labels cannot be used in the transaction that adds them, so this migration names them only as text.
ALTER TYPE ke_v3_reason ADD VALUE 'recovery_active' BEFORE 'owner_keep';
ALTER TYPE ke_v3_reason ADD VALUE 'repair_scope' BEFORE 'owner_keep';
ALTER TYPE ke_v3_reason RENAME VALUE 'owner_keep' TO 'owner_keep_prefix';
ALTER TYPE ke_v3_reason ADD VALUE 'page_link' AFTER 'gss_source_output';
ALTER TYPE ke_v3_waiver_class ADD VALUE 'not_live_served';
ALTER TYPE ke_v3_waiver_class ADD VALUE 'owner_keep_prefix';
ALTER TYPE ke_v3_waiver_class ADD VALUE 'v3_transfer';
ALTER TYPE ke_v3_waiver_class ADD VALUE 'twin_ke_receipt';

-- The publication freeze. The GSS publisher writes R2 outside every writer admission, so 2b freezes it: gss_gen.py
-- freeze sets frozen with the current.json ETag and the pinned generation it proved; there is no unfreeze. A later
-- reviewed reactivation migration replaces these guards.
CREATE TABLE publication_freeze (
 singleton boolean PRIMARY KEY DEFAULT true CHECK (singleton),
 frozen boolean NOT NULL,
 frozen_at timestamptz,
 current_etag text CHECK (current_etag ~ '^[a-f0-9]{32}$'),
 generation text CHECK (generation ~ '^[0-9a-f]{32}$'),
 CHECK (NOT frozen OR (frozen_at IS NOT NULL AND current_etag IS NOT NULL AND generation IS NOT NULL))
);
INSERT INTO publication_freeze(frozen) VALUES (false);

-- The row is never inserted again, deleted or truncated. Clearing frozen is refused once any retire attempt exists,
-- resolved or not; a frozen tuple never changes; freezing names the pinned generation (its row locked, so the pin
-- cannot move under the freeze).
CREATE FUNCTION publication_freeze_guard() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
 IF TG_OP <> 'UPDATE' THEN
  RAISE EXCEPTION 'publication_freeze is one seeded row: % refused', TG_OP;
 END IF;
 IF NEW IS NOT DISTINCT FROM OLD THEN
  RETURN NEW;
 END IF;
 IF OLD.frozen AND NOT NEW.frozen AND EXISTS(SELECT 1 FROM ke_v3_retire_attempts) THEN
  RAISE EXCEPTION 'publication freeze cannot be cleared: a KE V3 retire attempt exists';
 END IF;
 IF OLD.frozen AND NEW.frozen THEN
  RAISE EXCEPTION 'a frozen publication tuple never changes';
 END IF;
 IF NEW.frozen AND NEW.generation IS DISTINCT FROM (SELECT p.generation FROM gss_public_generation_pin p WHERE p.singleton FOR SHARE) THEN
  RAISE EXCEPTION 'publication freeze must name the pinned generation';
 END IF;
 RETURN NEW;
END $$;
CREATE TRIGGER publication_freeze_rows BEFORE INSERT OR UPDATE OR DELETE ON publication_freeze
 FOR EACH ROW EXECUTE FUNCTION publication_freeze_guard();
CREATE TRIGGER publication_freeze_truncate BEFORE TRUNCATE ON publication_freeze
 FOR EACH STATEMENT EXECUTE FUNCTION publication_freeze_guard();
ALTER TABLE publication_freeze ENABLE ALWAYS TRIGGER publication_freeze_rows;
ALTER TABLE publication_freeze ENABLE ALWAYS TRIGGER publication_freeze_truncate;

-- The pin cannot change while frozen: INSERT, UPDATE, DELETE (so no DELETE plus INSERT) and TRUNCATE are refused,
-- except an UPDATE that changes nothing. A missing, duplicated or unreadable freeze row counts as frozen here.
CREATE FUNCTION gss_public_generation_pin_frozen() RETURNS trigger LANGUAGE plpgsql AS $$
DECLARE n bigint; unfrozen boolean;
BEGIN
 IF TG_OP = 'UPDATE' AND NEW IS NOT DISTINCT FROM OLD THEN
  RETURN NEW;
 END IF;
 SELECT count(*), bool_and(f.frozen IS FALSE) INTO n, unfrozen FROM (SELECT frozen FROM publication_freeze FOR SHARE) f;
 IF n IS DISTINCT FROM 1 OR unfrozen IS NOT TRUE THEN
  RAISE EXCEPTION 'public generation pin % refused: publication is frozen for KE V3 retirement (or its freeze row is missing)', TG_OP
   USING ERRCODE = '55000';
 END IF;
 IF TG_OP = 'DELETE' THEN
  RETURN OLD;
 END IF;
 RETURN NEW;
END $$;
CREATE TRIGGER gss_public_generation_pin_frozen BEFORE INSERT OR UPDATE OR DELETE ON gss_public_generation_pin
 FOR EACH ROW EXECUTE FUNCTION gss_public_generation_pin_frozen();
CREATE TRIGGER gss_public_generation_pin_frozen_truncate BEFORE TRUNCATE ON gss_public_generation_pin
 FOR EACH STATEMENT EXECUTE FUNCTION gss_public_generation_pin_frozen();
ALTER TABLE gss_public_generation_pin ENABLE ALWAYS TRIGGER gss_public_generation_pin_frozen;
ALTER TABLE gss_public_generation_pin ENABLE ALWAYS TRIGGER gss_public_generation_pin_frozen_truncate;

-- The frozen generation, or NULL: exactly one freeze row, frozen, its tuple complete, and the pin naming it. Nothing
-- ever stands in for the row. Read without locks by the live predicates below.
CREATE FUNCTION ke_v3_frozen_pin() RETURNS text LANGUAGE sql STABLE AS $$
 SELECT CASE WHEN count(*) = 1 AND bool_and(f.frozen IS TRUE AND f.frozen_at IS NOT NULL AND f.current_etag IS NOT NULL
   AND f.generation IS NOT NULL) AND min(f.generation) = (SELECT p.generation FROM gss_public_generation_pin p WHERE p.singleton)
  THEN min(f.generation) END
 FROM publication_freeze f
$$;

-- Retire and record: the pin row, then the freeze row, both FOR SHARE NOWAIT and held to the end of the caller's
-- transaction (through the DeleteObjects), and the frozen tuple they name. Raises unless the freeze row exists exactly
-- once, frozen, complete, and the pin names its generation. The caller compares current.json's ETag.
CREATE FUNCTION ke_v3_freeze_lock() RETURNS TABLE (generation text, current_etag text) LANGUAGE plpgsql VOLATILE AS $$
DECLARE pin text; n bigint; ok boolean; g text; e text;
BEGIN
 SELECT p.generation INTO pin FROM gss_public_generation_pin p WHERE p.singleton FOR SHARE NOWAIT;
 PERFORM 1 FROM publication_freeze FOR SHARE NOWAIT;
 SELECT count(*), bool_and(f.frozen IS TRUE AND f.frozen_at IS NOT NULL AND f.current_etag IS NOT NULL AND f.generation IS NOT NULL),
   min(f.generation), min(f.current_etag) INTO n, ok, g, e FROM publication_freeze f;
 IF n IS DISTINCT FROM 1 OR ok IS NOT TRUE THEN
  RAISE EXCEPTION 'KE V3 refused: the publication freeze row is missing, duplicated, not frozen or incomplete' USING ERRCODE = '55000';
 END IF;
 IF pin IS DISTINCT FROM g THEN
  RAISE EXCEPTION 'KE V3 refused: the public pin % is not the frozen generation %', pin, g USING ERRCODE = '55000';
 END IF;
 RETURN QUERY SELECT g, e;
END $$;

-- A retire attempt exists only under the freeze (the wire holds both rows; this refuses a direct writer too).
CREATE FUNCTION ke_v3_attempt_frozen() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
 IF ke_v3_frozen_pin() IS NULL THEN
  RAISE EXCEPTION 'KE V3 retire attempts need the publication freeze and the pin naming its generation' USING ERRCODE = '55000';
 END IF;
 RETURN NULL;
END $$;
CREATE TRIGGER ke_v3_retire_attempts_frozen BEFORE INSERT ON ke_v3_retire_attempts
 FOR EACH STATEMENT EXECUTE FUNCTION ke_v3_attempt_frozen();
ALTER TABLE ke_v3_retire_attempts ENABLE ALWAYS TRIGGER ke_v3_retire_attempts_frozen;

-- ke_receipt carries its receipt id (the twin rule matches it); every other branch is 0336's.
CREATE OR REPLACE FUNCTION ke_v3_nas_reasons_unbounded(keys text[]) RETURNS TABLE (k text, reason ke_v3_reason, source_id bigint)
LANGUAGE sql STABLE AS $$
 WITH kc AS MATERIALIZED (SELECT c.id, c.object_key, c.recording_id, c.display_path FROM recording_clips c
   WHERE c.bucket = 'stoarama' AND c.object_key = ANY(keys)),
 ko AS MATERIALIZED (SELECT o.id, o.object_key, o.source_clip_ids, o.nas_relative_path FROM recording_collation_outputs o
   WHERE o.object_key = ANY(keys)),
 cand AS MATERIALIZED (SELECT id clip_id FROM kc UNION SELECT unnest(source_clip_ids) FROM ko),
 plans AS MATERIALIZED (SELECT p.label FROM nas_cleanup_plans p WHERE nas_cleanup_manifest_keys(p.manifest)
   && ARRAY(SELECT 'raw:' || clip_id FROM cand UNION ALL SELECT 'collated:' || id FROM ko)),
 held(clip_id, why) AS MATERIALIZED (
  SELECT clip_id, 'clip_ke_source_scope' FROM nas_cleanup_ke_source_scope WHERE clip_id IN (SELECT clip_id FROM cand)
  UNION SELECT clip_id, 'clip_gss_source_hold' FROM nas_cleanup_gss_source_holds WHERE clip_id IN (SELECT clip_id FROM cand)
  UNION SELECT clip_id, 'clip_source_hold' FROM nas_cleanup_source_holds WHERE clip_id IN (SELECT clip_id FROM cand)
  UNION SELECT clip_id, 'clip_delivery_hold' FROM delivery_nas_source_holds WHERE clip_id IN (SELECT clip_id FROM cand)
  UNION SELECT clip_id, 'clip_restore_active' FROM nas_restore_requests WHERE state IN ('pending', 'leased')
    AND clip_id IN (SELECT clip_id FROM cand)
  UNION SELECT clip_id, 'clip_incident_source' FROM nas_cleanup_incident_sources WHERE clip_id IN (SELECT clip_id FROM cand)
  UNION SELECT catalog_clip_id, 'clip_stitch_input' FROM nas_stitch_r2_input_holds WHERE catalog_clip_id IN (SELECT clip_id FROM cand)
  UNION SELECT clip_id, 'clip_gss_source_output' FROM nas_cleanup_gss_source_outputs WHERE clip_id IN (SELECT clip_id FROM cand)
  UNION SELECT source_id, 'clip_incident_file' FROM nas_cleanup_incident_files WHERE kind = 'raw'
    AND source_id IN (SELECT clip_id FROM cand)
  UNION SELECT source_id, 'clip_reserved_file' FROM nas_cleanup_reserved_files WHERE kind = 'raw'
    AND label IN (SELECT label FROM plans) AND source_id IN (SELECT clip_id FROM cand)),
 held_outputs(source_id, why) AS MATERIALIZED (
  SELECT source_id, 'held_output_incident' FROM nas_cleanup_incident_files WHERE kind = 'collated' AND source_id IN (SELECT id FROM ko)
  UNION SELECT source_id, 'held_output_reserved' FROM nas_cleanup_reserved_files WHERE kind = 'collated'
    AND label IN (SELECT label FROM plans) AND source_id IN (SELECT id FROM ko))
 SELECT x.k, x.why::ke_v3_reason, x.src FROM (
  SELECT s.location, 'survivor_reservation', 0::bigint FROM storage_survivor_reservations s WHERE s.store = 'r2' AND s.bucket = 'stoarama' AND s.location = ANY(keys)
  UNION SELECT x.object_key, 'ke_survivor', 0 FROM nas_cleanup_ke_survivors x WHERE x.object_key = ANY(keys)
  UNION SELECT x.object_key, 'ke_receipt', x.id FROM nas_cleanup_ke_receipts x WHERE x.object_key = ANY(keys)
  UNION SELECT x.object_key, 'day_gss_receipt', 0 FROM nas_cleanup_day_gss_receipts x WHERE x.object_key = ANY(keys)
  UNION SELECT x.object_key, 'served_copy_source', 0 FROM nas_r2_served_copy_sources x WHERE x.bucket = 'stoarama' AND x.object_key = ANY(keys)
  UNION SELECT x.object_key, 'gss_source_output', 0 FROM nas_cleanup_gss_source_outputs x WHERE x.object_key = ANY(keys)
  UNION SELECT x.object_key, 'incident_roster', 0 FROM nas_cleanup_incident_roster x WHERE x.bucket = 'stoarama' AND x.object_key = ANY(keys)
  UNION SELECT x.object_key, 'stitch_input', 0 FROM nas_stitch_r2_input_holds x WHERE x.bucket = 'stoarama' AND x.object_key = ANY(keys)
  UNION SELECT o.object_key, h.why, 0 FROM ko o JOIN held_outputs h ON h.source_id = o.id
  UNION SELECT i.item ->> 'object_key', 'cleanup_item', 0 FROM nas_cleanup_items i WHERE i.item ->> 'object_key' = ANY(keys)
  UNION SELECT e ->> 'object_key', 'plan_manifest', 0 FROM nas_cleanup_plans p CROSS JOIN LATERAL jsonb_array_elements(p.manifest) e
    WHERE nas_cleanup_manifest_object_keys(p.manifest) && keys AND e ->> 'object_key' = ANY(keys)
  UNION SELECT i.item ->> 'object_key', 'copy_item', 0 FROM nas_r2_copy_items i WHERE (i.state <> 'verified' OR i.blocked_reason <> '')
    AND i.item ->> 'bucket' = 'stoarama' AND i.item ->> 'object_key' = ANY(keys)
  UNION SELECT x.object_key, 'restore_request', 0 FROM nas_restore_requests x WHERE x.state IN ('pending', 'leased') AND x.object_key = ANY(keys)
  UNION SELECT x.source_object_key, 'restore_source', 0 FROM nas_restore_requests x WHERE x.state IN ('pending', 'leased') AND x.source_object_key = ANY(keys)
  UNION SELECT o.object_key, 'day_unit', u.id FROM ko o JOIN nas_cleanup_day_units u
    ON u.relative_dir = 'joined/' || regexp_replace(o.nas_relative_path, '/[^/]*$', '')
  UNION SELECT c.object_key, 'day_unit', u.id FROM kc c JOIN recordings r ON r.id = c.recording_id JOIN nas_cleanup_day_units u
    ON u.stream_id = r.stream_id AND u.relative_dir = regexp_replace(c.display_path, '/[^/]*$', '')
  UNION SELECT c.object_key, h.why, c.id FROM kc c JOIN held h ON h.clip_id = c.id
  UNION SELECT o.object_key, replace(h.why, 'clip_', 'output_'), h.clip_id FROM ko o JOIN held h ON h.clip_id = ANY(o.source_clip_ids)
 ) x(k, why, src)
$$;

-- Every reason, not the first (0334's, with owner_keep split into its three sources exactly as r2_owner_keep_held
-- (0317) unions them, and the delivery page_link hold that protect.sql exports). Only a class's own reasons are ever
-- waived; recovery_active and repair_scope never are.
CREATE OR REPLACE FUNCTION ke_v3_reasons(keys text[], streams bigint[], firsts date[], lasts date[])
 RETURNS TABLE (k text, reason ke_v3_reason, source_id bigint) LANGUAGE sql STABLE AS $$
 WITH m AS MATERIALIZED (SELECT * FROM unnest(keys, streams, firsts, lasts) u(k, s, f, l)),
 d AS MATERIALIZED (SELECT * FROM ke_v3_key_days(keys))
 SELECT * FROM ke_v3_nas_reasons(keys)
 UNION ALL
 SELECT m.k, w.reason::ke_v3_reason, 0::bigint FROM m CROSS JOIN LATERAL (VALUES
  ('recovery_active'::text, collation_v2_recovery_held(m.k)),
  ('repair_scope', EXISTS(SELECT 1 FROM repair_recovery_scope s WHERE s.bucket = 'stoarama' AND s.repaired_key = m.k)),
  ('owner_keep_prefix', EXISTS(SELECT 1 FROM r2_owner_keep_prefixes p WHERE p.bucket = 'stoarama' AND starts_with(m.k, p.prefix))),
  ('page_link', EXISTS(SELECT 1 FROM delivery_keep_holds h WHERE h.bucket = 'stoarama' AND h.object_key = m.k)),
  ('no_identity', NOT EXISTS(SELECT 1 FROM d WHERE d.k = m.k)),
  ('no_window_row', EXISTS(SELECT 1 FROM d WHERE d.k = m.k AND (d.stream_id IS NULL OR d.keep_everything IS NULL))),
  ('bad_interval', EXISTS(SELECT 1 FROM d WHERE d.k = m.k AND (d.first_day IS NULL OR d.last_day IS NULL))),
  ('not_keep_everything', EXISTS(SELECT 1 FROM d WHERE d.k = m.k AND d.keep_everything IS NOT TRUE)),
  ('identity_changed', m.s IS NULL OR m.f IS NULL OR m.l IS NULL OR EXISTS(SELECT 1 FROM d WHERE d.k = m.k AND d.stream_id <> m.s)
   OR (SELECT min(d.first_day) FROM d WHERE d.k = m.k) <> m.f OR (SELECT max(d.last_day) FROM d WHERE d.k = m.k) <> m.l),
  ('live_keep20_window', EXISTS(SELECT 1 FROM nas_media_keep20_effective_windows w
   WHERE w.stream_id = m.s AND m.f <= w.last_keep_day AND m.l >= w.first_keep_day))) w(reason, applies)
 WHERE w.applies
$$;

-- What each class waives (exact enum labels, phase2b-design-v3.7 §Typed classes) and the ruling it seals.
CREATE FUNCTION ke_v3_class_waives(c ke_v3_waiver_class, r ke_v3_reason) RETURNS boolean LANGUAGE sql IMMUTABLE AS $$
 SELECT CASE c::text
  WHEN 'nas_terminal' THEN r::text = 'day_unit'
  WHEN 'not_live_served' THEN r::text IN ('clip_gss_source_hold', 'output_gss_source_hold', 'clip_delivery_hold',
   'output_delivery_hold', 'served_copy_source', 'gss_source_output', 'clip_gss_source_output', 'output_gss_source_output', 'page_link')
  WHEN 'owner_keep_prefix' THEN r::text = 'owner_keep_prefix'
  WHEN 'v3_transfer' THEN r::text = 'survivor_reservation'
  WHEN 'twin_ke_receipt' THEN r::text = 'ke_receipt'
  ELSE false END
$$;
CREATE FUNCTION ke_v3_class_ruling(c ke_v3_waiver_class) RETURNS text LANGUAGE sql IMMUTABLE AS $$
 SELECT CASE c::text WHEN 'nas_terminal' THEN '55a639a07ca9156e9b0f721d749d96eb758b34a31e9de696b109f74c31b8813a'
  ELSE '88e288c9169d9866ae65a2017d5316f1ce42a118ddbab0d788220a134028b367' END
$$;

-- A waiver of a 2b class carries no day-unit attempt or kind; its evidence_sha256 binds what its predicate judged
-- (ke_v3_class_sha). not_live_served waives its reasons whatever row they come from (source 0); twin_ke_receipt names
-- its receipt; the others are unique per key (source 0).
ALTER TABLE ke_v3_waivers
 DROP CONSTRAINT ke_v3_waivers_reason_check,
 DROP CONSTRAINT ke_v3_waivers_source_id_check,
 DROP CONSTRAINT ke_v3_waivers_attempt_check,
 DROP CONSTRAINT ke_v3_waivers_ruling_sha256_check,
 ALTER COLUMN attempt DROP NOT NULL,
 ALTER COLUMN kind DROP NOT NULL,
 ALTER COLUMN ruling_sha256 DROP DEFAULT,
 ADD CONSTRAINT ke_v3_waivers_class_reason CHECK (ke_v3_class_waives(class, reason)),
 ADD CONSTRAINT ke_v3_waivers_class_source CHECK (CASE WHEN class::text IN ('nas_terminal', 'twin_ke_receipt') THEN source_id > 0
  ELSE source_id = 0 END),
 ADD CONSTRAINT ke_v3_waivers_class_unit CHECK (CASE WHEN class::text = 'nas_terminal' THEN attempt = 1 AND kind IS NOT NULL
  ELSE attempt IS NULL AND kind IS NULL END),
 ADD CONSTRAINT ke_v3_waivers_class_ruling CHECK (ruling_sha256 = ke_v3_class_ruling(class));

-- 0334's seal line, unchanged for nas_terminal; a 2b waiver's absent attempt and kind are empty fields.
CREATE OR REPLACE FUNCTION ke_v3_waiver_line(k text, class ke_v3_waiver_class, reason ke_v3_reason, source_id bigint, attempt integer,
 kind ke_v3_evidence_kind, evidence_sha256 text) RETURNS text LANGUAGE sql STABLE AS $$
 SELECT k || E'\t' || class || E'\t' || reason || E'\t' || source_id || E'\t' || coalesce(attempt::text, '') || E'\t' ||
  coalesce(kind::text, '') || E'\t' || evidence_sha256 || E'\n'
$$;

-- The evidence a 2b waiver seals: the sha256 of its class's judged inputs as one JSON array.
CREATE FUNCTION ke_v3_class_sha(parts jsonb) RETURNS text LANGUAGE sql IMMUTABLE AS $$
 SELECT encode(sha256(convert_to(parts::text, 'UTF8')), 'hex')
$$;

-- The one owner-keep prefix a 2b class may waive: 0316's ke-no-clock archive row (Mooney, Dec 4 supersession of its
-- Dec 3 "no delete eligibility" for keys with an exact V3 receipt).
CREATE FUNCTION ke_v3_no_clock_prefix() RETURNS text LANGUAGE sql IMMUTABLE AS $$
 SELECT 'joined/ke-no-clock-e5-20261130/'
$$;

-- owner_keep_prefix's explicit check (G10): the key matches exactly one owner-keep prefix row and it is the ke-no-clock
-- row; it is in no collation recovery cohort and no repair scope; and no guarded R2 writer (the KE no-clock archive's
-- included) has an open operation.
CREATE FUNCTION ke_v3_owner_keep_prefix_ok(k text) RETURNS boolean LANGUAGE sql STABLE AS $$
 SELECT coalesce((SELECT count(*) = 1 AND min(p.prefix) = ke_v3_no_clock_prefix() FROM r2_owner_keep_prefixes p
   WHERE p.bucket = 'stoarama' AND starts_with(k, p.prefix)), false)
  AND NOT collation_v2_recovery_held(k)
  AND NOT EXISTS(SELECT 1 FROM repair_recovery_scope s WHERE s.bucket = 'stoarama' AND s.repaired_key = k)
  AND NOT EXISTS(SELECT 1 FROM r2_retirement_writer_operations o WHERE o.completed_at IS NULL)
$$;

-- The permanent R2 reservation a V3 custody takes over (v3_transfer): the key's store='r2' row (unique per key) on the
-- receipt's bucket and endpoint, at custody's size and ETag, whose catalog source resolves to the same key (raw:
-- recording_clips, collated: recording_collation_outputs, joined: recording_joined_artifacts) and, for a KE raw
-- survivor, whose stream and day are custody's. NULL when there is none.
CREATE FUNCTION ke_v3_predecessor(k text, sz bigint, e text, endpoint text, s bigint, f date, l date) RETURNS bigint
LANGUAGE sql STABLE AS $$
 SELECT r.id FROM storage_survivor_reservations r
 WHERE r.store = 'r2' AND r.bucket = 'stoarama' AND r.location = k AND r.endpoint_sha256 = endpoint
  AND r.size_bytes = sz AND r.etag = e
  AND CASE r.source_kind
   WHEN 'raw' THEN EXISTS(SELECT 1 FROM recording_clips c WHERE c.id = r.source_id AND c.bucket = 'stoarama' AND c.object_key = k)
   WHEN 'collated' THEN EXISTS(SELECT 1 FROM recording_collation_outputs o WHERE o.id = r.source_id AND o.object_key = k)
   WHEN 'joined' THEN EXISTS(SELECT 1 FROM recording_joined_artifacts a WHERE a.id = r.source_id AND a.object_key = k)
   ELSE false END
  AND (NOT r.nas_ke_raw OR (r.nas_ke_stream_id = s AND r.nas_ke_local_date = f AND r.nas_ke_local_date = l))
$$;

-- The custody transfer (ruling b): a permanent R2 reservation (never updated; 0276's store CHECK, sha256 and guard
-- branches unchanged) names the V3 custody now holding its key. Append-only, one per predecessor and per custody,
-- written only in the record's one statement with its custody, receipt and v3_transfer waiver.
CREATE TABLE ke_v3_survivor_transfers (
 id bigserial PRIMARY KEY,
 predecessor_id bigint NOT NULL UNIQUE REFERENCES storage_survivor_reservations(id) ON DELETE RESTRICT,
 custody_id bigint NOT NULL UNIQUE REFERENCES ke_v3_custody(id) ON DELETE RESTRICT,
 receipt_id bigint NOT NULL REFERENCES ke_v3_receipts(id) ON DELETE RESTRICT,
 created_at timestamptz NOT NULL DEFAULT clock_timestamp()
);
CREATE TRIGGER ke_v3_survivor_transfers_rows BEFORE UPDATE OR DELETE ON ke_v3_survivor_transfers
 FOR EACH ROW EXECUTE FUNCTION ke_v3_append_only();
CREATE TRIGGER ke_v3_survivor_transfers_truncate BEFORE TRUNCATE ON ke_v3_survivor_transfers
 FOR EACH STATEMENT EXECUTE FUNCTION ke_v3_append_only();
ALTER TABLE ke_v3_survivor_transfers ENABLE ALWAYS TRIGGER ke_v3_survivor_transfers_rows;
ALTER TABLE ke_v3_survivor_transfers ENABLE ALWAYS TRIGGER ke_v3_survivor_transfers_truncate;

-- Before the row: locks and shape only (the sibling custody and receipt rows of the same statement are not visible
-- yet, B9). READ COMMITTED, the writer-transition lock and the predecessor key's lock, never waiting, and a
-- predecessor that is a stoarama store='r2' reservation.
CREATE FUNCTION ke_v3_transfer_shape() RETURNS trigger LANGUAGE plpgsql AS $$
DECLARE s storage_survivor_reservations%ROWTYPE;
BEGIN
 IF current_setting('transaction_isolation') <> 'read committed' THEN
  RAISE EXCEPTION 'KE V3 custody transfer requires READ COMMITTED' USING ERRCODE = '55000';
 END IF;
 IF NOT pg_try_advisory_xact_lock(7343226011187) THEN
  RAISE EXCEPTION 'KE V3 custody transfer blocked: R2 writer transition in flight' USING ERRCODE = '55P03';
 END IF;
 SELECT * INTO s FROM storage_survivor_reservations WHERE id = NEW.predecessor_id;
 IF NOT FOUND OR s.store <> 'r2' OR s.bucket <> 'stoarama' THEN
  RAISE EXCEPTION 'KE V3 custody transfer predecessor % is not a stoarama R2 reservation', NEW.predecessor_id;
 END IF;
 IF NOT pg_try_advisory_xact_lock(nas_stitch_r2_hold_lock(s.bucket, s.location)) THEN
  RAISE EXCEPTION 'KE V3 custody transfer blocked: key % is busy', s.location USING ERRCODE = '55P03';
 END IF;
 NEW.created_at := clock_timestamp();
 RETURN NEW;
END $$;
CREATE TRIGGER ke_v3_survivor_transfers_shape BEFORE INSERT ON ke_v3_survivor_transfers
 FOR EACH ROW EXECUTE FUNCTION ke_v3_transfer_shape();
ALTER TABLE ke_v3_survivor_transfers ENABLE ALWAYS TRIGGER ke_v3_survivor_transfers_shape;

-- At commit, the proof (F8, B16): the transfer, its custody, that custody's receipt and its v3_transfer waiver were
-- all born in one statement (both directions: no transfer without its custody and receipt, none without the waiver
-- that consumes it, and 0337's live predicate needs this row for the waiver); receipt_id is custody's; and the
-- predecessor is exactly ke_v3_predecessor of the sealed custody: bucket and endpoint of the receipt, key, size and
-- ETag of custody, catalog source on the same key, and a KE raw survivor's stream and day. Orphan, duplicate,
-- marker-only and direct writes refuse.
CREATE FUNCTION ke_v3_transfer_proof() RETURNS trigger LANGUAGE plpgsql AS $$
DECLARE ok boolean;
BEGIN
 SELECT t.receipt_id = c.receipt_id
   AND t.xmin = c.xmin AND t.xmin = x.xmin AND t.cmin = c.cmin AND t.cmin = x.cmin
   AND t.predecessor_id IS NOT DISTINCT FROM ke_v3_predecessor(c.object_key, c.size_bytes, c.etag, x.endpoint_sha256, c.stream_id,
    c.first_day, c.last_day)
   AND EXISTS(SELECT 1 FROM ke_v3_waivers w WHERE w.custody_id = c.id AND w.class::text = 'v3_transfer'
    AND w.reason::text = 'survivor_reservation' AND w.xmin = t.xmin AND w.cmin = t.cmin)
  INTO ok
  FROM ke_v3_survivor_transfers t JOIN ke_v3_custody c ON c.id = t.custody_id JOIN ke_v3_receipts x ON x.id = c.receipt_id
  WHERE t.id = NEW.id;
 IF ok IS NOT TRUE THEN
  RAISE EXCEPTION 'KE V3 custody transfer % of reservation % is not the exact same-statement transfer of its sealed custody',
   NEW.id, NEW.predecessor_id;
 END IF;
 RETURN NULL;
END $$;
CREATE CONSTRAINT TRIGGER ke_v3_survivor_transfers_proof AFTER INSERT ON ke_v3_survivor_transfers
 DEFERRABLE INITIALLY DEFERRED FOR EACH ROW EXECUTE FUNCTION ke_v3_transfer_proof();
ALTER TABLE ke_v3_survivor_transfers ENABLE ALWAYS TRIGGER ke_v3_survivor_transfers_proof;

-- Every waiver each class in classes would write for these members now (record time: a v3_transfer predecessor needs
-- no transfer row yet, the record writes it), one row per waived (key, reason, source) with what it seals:
--  * nas_terminal: each day unit whose evidence passes (0334);
--  * not_live_served: each of its reasons the key has, once per reason, while the freeze names the pinned generation;
--  * owner_keep_prefix: the key's owner_keep_prefix reason, while ke_v3_owner_keep_prefix_ok;
--  * v3_transfer: the key's survivor_reservation reason, when its reservation is ke_v3_predecessor;
--  * twin_ke_receipt: each raw or raw_name_size ke_receipt of that predecessor at custody's key, size and ETag.
-- Stitched receipts and every other reason stay.
CREATE FUNCTION ke_v3_class_candidates(classes ke_v3_waiver_class[], keys text[], streams bigint[], firsts date[], lasts date[],
 sizes bigint[], etags text[], endpoint text)
 RETURNS TABLE (k text, class ke_v3_waiver_class, reason ke_v3_reason, source_id bigint, attempt integer, kind ke_v3_evidence_kind,
  evidence_sha256 text) LANGUAGE sql STABLE AS $$
 WITH m AS MATERIALIZED (SELECT u.*, ke_v3_predecessor(u.k, u.n, u.e, endpoint, u.s, u.f, u.l) p
   FROM unnest(keys, streams, firsts, lasts, sizes, etags) u(k, s, f, l, n, e)),
 cs AS MATERIALIZED (SELECT DISTINCT c::text c FROM unnest(classes) c),
 r AS MATERIALIZED (SELECT DISTINCT x.k, x.reason FROM ke_v3_reasons(keys, streams, firsts, lasts) x),
 g AS MATERIALIZED (SELECT ke_v3_frozen_pin() g)
 SELECT e.k, 'nas_terminal'::ke_v3_waiver_class, 'day_unit'::ke_v3_reason, e.unit_id, 1, e.kind, e.evidence_sha256
  FROM ke_v3_nas_terminal_evidence(keys, streams, firsts, lasts, sizes) e
  WHERE e.cause IS NULL AND EXISTS(SELECT 1 FROM cs WHERE cs.c = 'nas_terminal')
 UNION ALL
 SELECT r.k, 'not_live_served'::text::ke_v3_waiver_class, r.reason, 0::bigint, NULL::integer, NULL::ke_v3_evidence_kind,
   ke_v3_class_sha(jsonb_build_array('not_live_served', g.g))
  FROM r, g WHERE g.g IS NOT NULL AND EXISTS(SELECT 1 FROM cs WHERE cs.c = 'not_live_served')
   AND ke_v3_class_waives('not_live_served'::text::ke_v3_waiver_class, r.reason)
 UNION ALL
 SELECT r.k, 'owner_keep_prefix'::text::ke_v3_waiver_class, r.reason, 0, NULL, NULL,
   ke_v3_class_sha(jsonb_build_array('owner_keep_prefix', ke_v3_no_clock_prefix()))
  FROM r WHERE r.reason::text = 'owner_keep_prefix' AND EXISTS(SELECT 1 FROM cs WHERE cs.c = 'owner_keep_prefix')
   AND ke_v3_owner_keep_prefix_ok(r.k)
 UNION ALL
 SELECT m.k, 'v3_transfer'::text::ke_v3_waiver_class, r.reason, 0, NULL, NULL,
   ke_v3_class_sha(jsonb_build_array('v3_transfer', m.p, m.k, m.n, m.e, endpoint))
  FROM m JOIN r ON r.k = m.k AND r.reason::text = 'survivor_reservation'
  WHERE m.p IS NOT NULL AND EXISTS(SELECT 1 FROM cs WHERE cs.c = 'v3_transfer')
 UNION ALL
 SELECT m.k, 'twin_ke_receipt'::text::ke_v3_waiver_class, 'ke_receipt'::ke_v3_reason, x.id, NULL, NULL,
   ke_v3_class_sha(jsonb_build_array('twin_ke_receipt', x.id, m.p, m.k, m.n, m.e))
  FROM m JOIN nas_cleanup_ke_receipts x ON x.object_key = m.k AND x.raw_reservation_id = m.p
   AND x.evidence_kind IN ('raw', 'raw_name_size') AND x.expected_size = m.n AND x.expected_etag = m.e
  WHERE m.p IS NOT NULL AND EXISTS(SELECT 1 FROM cs WHERE cs.c = 'twin_ke_receipt')
$$;

-- The live waivers of these custody keys: each waiver whose class predicate still yields exactly the evidence it
-- sealed, judged on the identity, size and ETag recorded in custody and its receipt's endpoint. A v3_transfer or
-- twin_ke_receipt waiver also needs the custody's transfer row naming that same predecessor. source_id is the waived
-- row's; not_live_served's waive their reason whatever row it comes from.
DROP FUNCTION ke_v3_live_waivers(text[]);
CREATE FUNCTION ke_v3_live_waivers(keys text[]) RETURNS TABLE (k text, class ke_v3_waiver_class, reason ke_v3_reason, source_id bigint)
LANGUAGE sql STABLE AS $$
 WITH w AS MATERIALIZED (SELECT c.id custody, c.object_key k, c.stream_id s, c.first_day f, c.last_day l, c.size_bytes n, c.etag e,
   x.endpoint_sha256 ep, w.class, w.reason, w.source_id, w.kind, w.evidence_sha256
   FROM ke_v3_custody c JOIN ke_v3_receipts x ON x.id = c.receipt_id JOIN ke_v3_waivers w ON w.custody_id = c.id
   WHERE c.object_key = ANY($1)), -- $1: ke_v3_receipts has a keys column
 ks AS MATERIALIZED (SELECT DISTINCT custody, k, s, f, l, n, e, ep FROM w),
 t AS MATERIALIZED (SELECT ks.k, t.predecessor_id p FROM ks JOIN ke_v3_survivor_transfers t ON t.custody_id = ks.custody
   WHERE t.predecessor_id = ke_v3_predecessor(ks.k, ks.n, ks.e, ks.ep, ks.s, ks.f, ks.l)),
 nt AS MATERIALIZED (SELECT * FROM ke_v3_nas_terminal_evidence(ARRAY(SELECT k FROM ks WHERE EXISTS(SELECT 1 FROM w
   WHERE w.k = ks.k AND w.class::text = 'nas_terminal') ORDER BY k),
   ARRAY(SELECT s FROM ks WHERE EXISTS(SELECT 1 FROM w WHERE w.k = ks.k AND w.class::text = 'nas_terminal') ORDER BY k),
   ARRAY(SELECT f FROM ks WHERE EXISTS(SELECT 1 FROM w WHERE w.k = ks.k AND w.class::text = 'nas_terminal') ORDER BY k),
   ARRAY(SELECT l FROM ks WHERE EXISTS(SELECT 1 FROM w WHERE w.k = ks.k AND w.class::text = 'nas_terminal') ORDER BY k),
   ARRAY(SELECT n FROM ks WHERE EXISTS(SELECT 1 FROM w WHERE w.k = ks.k AND w.class::text = 'nas_terminal') ORDER BY k))),
 g AS MATERIALIZED (SELECT ke_v3_frozen_pin() g)
 SELECT w.k, w.class, w.reason, w.source_id FROM w, g WHERE CASE w.class::text
  WHEN 'nas_terminal' THEN EXISTS(SELECT 1 FROM nt WHERE nt.k = w.k AND nt.unit_id = w.source_id AND nt.cause IS NULL
   AND nt.kind = w.kind AND nt.evidence_sha256 = w.evidence_sha256)
  WHEN 'not_live_served' THEN g.g IS NOT NULL AND w.evidence_sha256 = ke_v3_class_sha(jsonb_build_array('not_live_served', g.g))
  WHEN 'owner_keep_prefix' THEN ke_v3_owner_keep_prefix_ok(w.k)
   AND w.evidence_sha256 = ke_v3_class_sha(jsonb_build_array('owner_keep_prefix', ke_v3_no_clock_prefix()))
  WHEN 'v3_transfer' THEN EXISTS(SELECT 1 FROM t WHERE t.k = w.k
   AND w.evidence_sha256 = ke_v3_class_sha(jsonb_build_array('v3_transfer', t.p, w.k, w.n, w.e, w.ep)))
  WHEN 'twin_ke_receipt' THEN EXISTS(SELECT 1 FROM t JOIN nas_cleanup_ke_receipts x ON x.id = w.source_id AND x.object_key = w.k
   AND x.raw_reservation_id = t.p AND x.evidence_kind IN ('raw', 'raw_name_size') AND x.expected_size = w.n AND x.expected_etag = w.e
   WHERE t.k = w.k AND w.evidence_sha256 = ke_v3_class_sha(jsonb_build_array('twin_ke_receipt', x.id, t.p, w.k, w.n, w.e)))
  ELSE false END
$$;

-- Why each key may not leave R2 now: its first unwaived reason (NULL: it may leave). A live waiver sets aside its own
-- (key, reason, source); a not_live_served waiver sets aside its reason from every source.
CREATE OR REPLACE FUNCTION ke_v3_refusals(keys text[], streams bigint[], firsts date[], lasts date[]) RETURNS TABLE (k text, why text)
LANGUAGE sql STABLE AS $$
 WITH lw AS MATERIALIZED (SELECT * FROM ke_v3_live_waivers(keys)),
 r AS MATERIALIZED (SELECT x.* FROM ke_v3_reasons(keys, streams, firsts, lasts) x WHERE NOT EXISTS(SELECT 1 FROM lw
   WHERE lw.k = x.k AND lw.reason = x.reason AND (lw.class::text = 'not_live_served' OR lw.source_id = x.source_id)))
 SELECT m.k, (SELECT min(r.reason)::text FROM r WHERE r.k = m.k) FROM unnest(keys) m(k)
$$;

-- Why each key may not enter custody now under a record's classes (NULL: none): ke_v3_refusals' order with every
-- reason the classes would waive (ke_v3_class_candidates) set aside. r2prune's record judges with it; the record's
-- one statement then writes exactly those waivers, and the custody admission and the seal re-judge them live.
DROP FUNCTION ke_v3_refusals_under(ke_v3_waiver_class, text[], bigint[], date[], date[], bigint[]);
CREATE FUNCTION ke_v3_refusals_under(classes ke_v3_waiver_class[], keys text[], streams bigint[], firsts date[], lasts date[],
 sizes bigint[], etags text[], endpoint text) RETURNS TABLE (k text, why text) LANGUAGE sql STABLE AS $$
 WITH cw AS MATERIALIZED (SELECT * FROM ke_v3_class_candidates(classes, keys, streams, firsts, lasts, sizes, etags, endpoint)),
 r AS MATERIALIZED (SELECT x.* FROM ke_v3_reasons(keys, streams, firsts, lasts) x WHERE NOT EXISTS(SELECT 1 FROM cw
   WHERE cw.k = x.k AND cw.reason = x.reason AND (cw.class::text = 'not_live_served' OR cw.source_id = x.source_id)))
 SELECT m.k, (SELECT min(r.reason)::text FROM r WHERE r.k = m.k) FROM unnest(keys) m(k)
$$;

-- R1, every class: a waiver is born only in the one statement that records its custody row and that row's receipt
-- (the same xmin and cmin), and only as a live waiver of its class. A waiver alone, later, in a savepoint or in a later
-- transaction refuses at once.
CREATE OR REPLACE FUNCTION ke_v3_waiver_admit() RETURNS trigger LANGUAGE plpgsql AS $$
DECLARE bad record;
BEGIN
 WITH w AS MATERIALIZED (SELECT n.custody_id, n.class, n.reason, n.source_id, c.object_key k,
   NOT (t.xmin = c.xmin AND t.xmin = x.xmin AND t.cmin = c.cmin AND t.cmin = x.cmin) late
  FROM n JOIN ke_v3_waivers t ON t.id = n.id JOIN ke_v3_custody c ON c.id = n.custody_id JOIN ke_v3_receipts x ON x.id = c.receipt_id),
 live AS MATERIALIZED (SELECT * FROM ke_v3_live_waivers(ARRAY(SELECT DISTINCT k FROM w)))
 SELECT w.k, w.class, w.reason, w.source_id, CASE WHEN w.late THEN 'was not recorded in the statement that recorded its custody and receipt'
   ELSE 'is not live evidence of its class' END why INTO bad
 FROM w WHERE w.late OR NOT EXISTS(SELECT 1 FROM live l WHERE l.k = w.k AND l.class = w.class AND l.reason = w.reason
   AND l.source_id = w.source_id)
 LIMIT 1;
 IF FOUND THEN
  RAISE EXCEPTION 'KE V3 % waiver of key % (% %) %', bad.class, bad.k, bad.reason, bad.source_id, bad.why;
 END IF;
 RETURN NULL;
END $$;

-- The seal (0334), with the freeze: a receipt with waivers takes, never waiting, the #797 wire's locks in its order
-- (epoch row shared, writer transition 1187, admissions 1103/1101/1220 shared, ke_v3_wire_locks), then the pin row and
-- the publication_freeze row FOR SHARE NOWAIT, which must be the frozen tuple (G9: a pin-bound waiver cannot lapse).
-- Under them it re-runs the drained exact-endpoint fence, the survivor guard (except for a key whose live v3_transfer
-- waiver moved its reservation's custody; ke_v3_wire_locks holds that key's lock) and every refusal.
CREATE OR REPLACE FUNCTION ke_v3_check_seal() RETURNS trigger LANGUAGE plpgsql AS $$
DECLARE keys text[]; moved text[]; a bigint; bad record;
BEGIN
 IF NOT ke_v3_receipt_sealed(NEW.id) THEN
  RAISE EXCEPTION 'V3 receipt members differ from its sealed count, bytes or hash';
 END IF;
 IF NOT ke_v3_waivers_sealed(NEW.id) THEN
  RAISE EXCEPTION 'V3 receipt waivers differ from its sealed count or hash';
 END IF;
 IF NEW.waivers = 0 THEN
  RETURN NULL;
 END IF;
 PERFORM 1 FROM r2_inverse_ke_epoch FOR SHARE NOWAIT;
 IF NOT FOUND THEN
  RAISE EXCEPTION 'KE V3 waivers need the R2 protection epoch row';
 END IF;
 IF NOT pg_try_advisory_xact_lock(7343226011187) THEN
  RAISE EXCEPTION 'KE V3 waivers blocked: R2 writer transition in flight' USING ERRCODE = '55P03';
 END IF;
 FOREACH a IN ARRAY ARRAY[7343226011103, 7343226011101, 7343226011220] LOOP
  IF NOT pg_try_advisory_xact_lock_shared(a) THEN
   RAISE EXCEPTION 'KE V3 waivers blocked: R2 protection admission in flight' USING ERRCODE = '55P03';
  END IF;
 END LOOP;
 keys := ARRAY(SELECT object_key FROM ke_v3_custody WHERE receipt_id = NEW.id ORDER BY object_key);
 IF NOT ke_v3_wire_locks(keys) THEN
  RAISE EXCEPTION 'KE V3 waivers blocked: a loader, the NAS day lane or a key lock is busy' USING ERRCODE = '55P03';
 END IF;
 PERFORM ke_v3_freeze_lock();
 IF NOT r2_retirement_writes_blocked('stoarama', NEW.endpoint_sha256) THEN
  RAISE EXCEPTION 'KE V3 waivers blocked: exact R2 writer fence missing or writers not drained';
 END IF;
 moved := ARRAY(SELECT w.k FROM ke_v3_live_waivers(keys) w WHERE w.class::text = 'v3_transfer');
 PERFORM storage_survivor_guard_r2_write('stoarama', u.k) FROM unnest(keys) u(k) WHERE u.k <> ALL(moved);
 SELECT x.* INTO bad FROM ke_v3_refusals(keys,
   ARRAY(SELECT stream_id FROM ke_v3_custody WHERE receipt_id = NEW.id ORDER BY object_key),
   ARRAY(SELECT first_day FROM ke_v3_custody WHERE receipt_id = NEW.id ORDER BY object_key),
   ARRAY(SELECT last_day FROM ke_v3_custody WHERE receipt_id = NEW.id ORDER BY object_key)) x
  WHERE x.why IS NOT NULL LIMIT 1;
 IF FOUND THEN
  RAISE EXCEPTION 'KE key % may not enter V3 custody: %', bad.k, bad.why;
 END IF;
 RETURN NULL;
END $$;

-- A transferred reservation is no longer NAS raw cover (B11, N1): V3 holds the key, and its R2 object may be gone.
CREATE OR REPLACE FUNCTION nas_cleanup_ke_raw_cover(clip bigint)
RETURNS TABLE (reservation_id bigint, object_key text, size_bytes bigint, etag text, sha256 text,
 bucket text, endpoint_sha256 text, local_date date, manifest_sha256 text)
LANGUAGE sql STABLE AS $$
 SELECT s.id,s.location,s.size_bytes,s.etag,s.sha256,s.bucket,s.endpoint_sha256,s.nas_ke_local_date,s.manifest_sha256
 FROM storage_survivor_reservations s
 WHERE s.nas_ke_raw AND s.source_id=clip
  AND NOT EXISTS(SELECT 1 FROM ke_v3_survivor_transfers t WHERE t.predecessor_id=s.id)
  AND NOT EXISTS(SELECT 1 FROM nas_cleanup_ke_survivors c WHERE c.clip_id=clip
   AND c.load_id=(SELECT max(id) FROM nas_cleanup_ke_survivor_loads))
  AND CASE WHEN s.nas_ke_name_size THEN nas_ke_raw_name_size_valid(s.source_id,s.nas_ke_recording_id,s.nas_ke_stream_id,s.nas_ke_relative_path,
   s.nas_ke_local_date,s.bucket,s.endpoint_sha256,s.location,s.size_bytes,s.sha256,s.etag) ELSE nas_ke_raw_identity_valid(s.source_id,s.nas_ke_recording_id,s.nas_ke_stream_id,s.nas_ke_relative_path,
   s.nas_ke_local_date,s.bucket,s.endpoint_sha256,s.location,s.size_bytes,s.sha256,s.etag) END
$$;

-- Nor raw-permit receipt authority (0331): a receipt may not name a transferred reservation.
CREATE OR REPLACE FUNCTION guard_nas_ke_raw_receipt() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
 IF NEW.evidence_kind IN ('raw','raw_name_size') AND NOT EXISTS(
  SELECT 1 FROM storage_survivor_reservations s
  WHERE s.id=NEW.raw_reservation_id AND s.nas_ke_raw AND s.source_id=NEW.clip_id
   AND s.nas_ke_name_size=(NEW.evidence_kind='raw_name_size')
   AND s.location=NEW.object_key AND s.size_bytes=NEW.expected_size AND s.etag=NEW.expected_etag
   AND NOT EXISTS(SELECT 1 FROM ke_v3_survivor_transfers t WHERE t.predecessor_id=s.id)) THEN
  RAISE EXCEPTION 'KE raw survivor receipt differs from exact reservation and evidence class';
 END IF;
 RETURN NEW;
END $$;

-- The survivor interlock (0314) also refuses a new R2 reservation on any key a KE V3 retire attempt names, resolved
-- or not (B11): a key phase 1, 2a or 2b may already have deleted never becomes NAS cover again.
CREATE OR REPLACE FUNCTION guard_storage_survivor_reservation() RETURNS trigger LANGUAGE plpgsql AS $$
DECLARE maintenance_active boolean;
BEGIN
 IF TG_OP<>'INSERT' THEN RAISE EXCEPTION 'survivor protection requires explicit reconciliation'; END IF;
 IF current_setting('transaction_isolation')<>'read committed' THEN
  RAISE EXCEPTION 'survivor protection admission requires READ COMMITTED' USING ERRCODE='55000';
 END IF;
 NEW.created_at:=clock_timestamp();
 IF NEW.store='r2' THEN
  -- Same fence transition lock as 0187 and same key lock as 0223/0225.
  -- A previously admitted ledger writer must finish before admission can
  -- see its durable intent; a later one must observe the committed hold.
  IF NOT pg_try_advisory_xact_lock(7343226011187) OR
     NOT pg_try_advisory_xact_lock(nas_stitch_r2_hold_lock(NEW.bucket,NEW.location)) THEN
   RAISE EXCEPTION 'survivor protection admission is busy' USING ERRCODE='55P03';
  END IF;
  IF NOT r2_retirement_writes_blocked(NEW.bucket,NEW.endpoint_sha256) THEN
   RAISE EXCEPTION 'R2 database writer fence has not drained';
  END IF;
  IF EXISTS(SELECT 1 FROM r2_retirement_reservations x WHERE (x.bucket,x.object_key)=(NEW.bucket,NEW.location))
   OR EXISTS(SELECT 1 FROM r2_object_retirements x WHERE (x.bucket,x.object_key)=(NEW.bucket,NEW.location))
   OR EXISTS(SELECT 1 FROM r2_inverse_intents x WHERE (x.bucket,x.object_key)=(NEW.bucket,NEW.location))
   OR EXISTS(SELECT 1 FROM r2_keep28_intents x WHERE (x.bucket,x.object_key)=(NEW.bucket,NEW.location))
   OR EXISTS(SELECT 1 FROM r2_nonraw_intents x WHERE (x.bucket,x.object_key)=(NEW.bucket,NEW.location))
   OR (NEW.bucket='stoarama' AND EXISTS(SELECT 1 FROM ke_v3_retire_attempts a JOIN ke_v3_custody c ON c.id=a.custody_id
    WHERE c.object_key=NEW.location)) THEN
   RAISE EXCEPTION 'survivor protection conflicts with R2 retirement history';
  END IF;
 ELSE
  -- Existing receipt writers take the public fence exclusively before plan
  -- and item locks. A contradictory receipt may invalidate an earlier keep;
  -- do not observe the old MVCC state while such a receipt is in flight.
  IF NOT pg_try_advisory_xact_lock_shared(7343226011101) THEN
   RAISE EXCEPTION 'NAS cleanup receipt admission is busy' USING ERRCODE='55P03';
  END IF;
  -- Existing singleton row is locked by cleanup permit and media publication
  -- admission. Do not admit on a stale maintenance flag or a busy operation.
  SELECT active INTO maintenance_active FROM nas_cleanup_maintenance WHERE singleton FOR UPDATE NOWAIT;
  IF maintenance_active IS DISTINCT FROM true THEN
   RAISE EXCEPTION 'NAS maintenance fence is not active';
  END IF;
  -- An old permit can still run even after its expiry or plan retirement. A
  -- missing exact receipt is not drainage. Conservatively exclude the entire
  -- NAS while any such permit remains unresolved.
  IF EXISTS(SELECT 1 FROM nas_cleanup_items i JOIN nas_cleanup_plans p ON p.id=i.plan_id
    WHERE (i.delete_ever_issued OR i.permit_expires_at IS NOT NULL
      OR i.state IN ('delete_issued','deleted','media_deleted_sidecar_failed')
      OR i.outcome ? 'unlink_attempted' OR i.outcome ? 'refusal_protocol' OR i.outcome ? 'proof_sha256'
      OR i.outcome->>'outcome' IN ('deleted','media_deleted_sidecar_failed')) AND NOT coalesce(
      i.delete_ever_issued AND i.attempt>0 AND jsonb_typeof(i.outcome->'attempt')='number'
      AND i.outcome->>'attempt'=i.attempt::text
      AND i.proof_sha256 ~ '^[a-f0-9]{64}$' AND i.outcome->>'proof_sha256'=i.proof_sha256
      AND i.outcome->>'plan_sha256'=p.plan_sha256
      AND ((i.state='deleted' AND i.outcome->>'outcome'='deleted'
        AND coalesce(i.outcome->>'refusal_reason','')=''
        AND (i.outcome->'unlink_attempted' IS NULL OR i.outcome->'unlink_attempted'='true'::jsonb))
       -- Match the existing cleanupReceiptState protocol-1 certified
       -- pre-unlink refusal, not a legacy or replayed observation.
       OR (i.state='keep' AND i.outcome->>'outcome'='unverified'
        AND i.outcome->'refusal_protocol'='1'::jsonb AND i.outcome->'unlink_attempted'='false'::jsonb
        AND i.outcome->>'refusal_reason' IN ('deadline_exceeded','proof_mismatch','permit_expired','execution_disabled','local_guard','pre_unlink_failure'))),false))
   OR EXISTS(SELECT 1 FROM nas_cleanup_plans p CROSS JOIN LATERAL (
     SELECT count(*) AS n,coalesce(max(i.ordinal),0) AS last FROM nas_cleanup_items i WHERE i.plan_id=p.id) x
     WHERE jsonb_array_length(p.manifest)<>x.n OR x.last<>x.n)
   OR EXISTS(SELECT 1 FROM nas_cleanup_day_plans p CROSS JOIN LATERAL (
     SELECT count(*) AS n,coalesce(max(u.ordinal),0) AS last FROM nas_cleanup_day_units u WHERE u.plan_id=p.id) x
     WHERE p.units<>x.n OR x.last<>x.n)
   OR EXISTS(SELECT 1 FROM nas_cleanup_day_units u WHERE
     (u.attempt=0 AND (u.permit_token_sha256 IS NOT NULL OR u.permit_expires_at IS NOT NULL OR jsonb_array_length(u.receipts)<>0))
     OR (u.attempt>0 AND (u.permit_token_sha256 IS NULL OR u.permit_expires_at IS NOT NULL OR u.state='permitted'
      OR jsonb_array_length(u.receipts)<>u.attempt
      OR EXISTS(SELECT 1 FROM jsonb_array_elements(u.receipts) WITH ORDINALITY x(e,n) WHERE
        jsonb_typeof(e->'attempt') IS DISTINCT FROM 'number' OR e->>'attempt' IS DISTINCT FROM n::text
        OR NOT storage_survivor_day_receipt_valid(e)
        OR (n<u.attempt AND e->>'outcome'<>'partial')
        OR (n=u.attempt AND NOT coalesce(CASE e->>'outcome'
         WHEN 'deleted' THEN u.state='deleted' WHEN 'refused' THEN u.state='client_refused'
         WHEN 'partial' THEN u.state IN ('pending','retired') OR (u.state='accounted' AND nas_cleanup_day_accounted_valid(u,e)) ELSE false END,false)))))) THEN
   RAISE EXCEPTION 'NAS deletion authority has not reconciled';
  END IF;
 END IF;
 RETURN NEW;
END $$;
