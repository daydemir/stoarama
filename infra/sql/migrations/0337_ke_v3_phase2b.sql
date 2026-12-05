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
--  * owner_keep_stream, never waived: Deniz's thesis keep streams (the raw/stream/<id>/ owner-keep prefixes) protect
--    their footage wherever it lives, as stoaramactl's ownerKeepStreamIDs already does for every other R2 path. A
--    prefix never sees a managed/ clip or a joined/ output of those streams;
--  * four 2b waiver classes (not_live_served, owner_keep_prefix, v3_transfer, twin_ke_receipt), each re-judged live
--    by its own predicate, written only in the statement that records custody;
--  * ke_v3_survivor_transfers: a permanent R2 reservation's custody moves to V3 custody (the reservation itself is
--    never updated or waived as a set), proven at commit;
--  * V3 retire attempts in the survivor reservation history check, and transferred reservations out of NAS raw cover
--    and raw-permit receipts;
--  * v3.8 (phase2b-design-v3.8-delta.md v3.8.4, sha256 bd848265…ff4e): classes retired_plan_ref, ke_cover_transfer
--    (ke_v3_cover_transfers), no_catalog_identity and multi_stream_identity (ke_v3_custody_identities), nas_terminal's
--    retry variant, one waiver row shape, per-class rulings (v3.8's: RULING-mooney-20261205-phase2b-v38.md), and
--    §V3 freshness: each receipt seals the stat refresh it was judged under, and a retire attempt binds its custody's
--    MD5 receipt and a newer stat refresh (the last block).
-- No row here deletes anything; r2prune remains the only DELETE path.
SET LOCAL lock_timeout = '5s';

-- New enum labels cannot be used in the transaction that adds them, so this migration names them only as text.
ALTER TYPE ke_v3_reason ADD VALUE 'recovery_active' BEFORE 'owner_keep';
ALTER TYPE ke_v3_reason ADD VALUE 'repair_scope' BEFORE 'owner_keep';
ALTER TYPE ke_v3_reason RENAME VALUE 'owner_keep' TO 'owner_keep_prefix';
ALTER TYPE ke_v3_reason ADD VALUE 'page_link' AFTER 'gss_source_output';
ALTER TYPE ke_v3_reason ADD VALUE 'owner_keep_stream' AFTER 'repair_scope';
ALTER TYPE ke_v3_waiver_class ADD VALUE 'not_live_served';
ALTER TYPE ke_v3_waiver_class ADD VALUE 'owner_keep_prefix';
ALTER TYPE ke_v3_waiver_class ADD VALUE 'v3_transfer';
ALTER TYPE ke_v3_waiver_class ADD VALUE 'twin_ke_receipt';
ALTER TYPE ke_v3_waiver_class ADD VALUE 'retired_plan_ref';
ALTER TYPE ke_v3_waiver_class ADD VALUE 'ke_cover_transfer';
ALTER TYPE ke_v3_waiver_class ADD VALUE 'no_catalog_identity';
ALTER TYPE ke_v3_waiver_class ADD VALUE 'multi_stream_identity';
ALTER TYPE ke_v3_waiver_class ADD VALUE 'no_live_window';
ALTER TYPE ke_v3_evidence_kind ADD VALUE 'retired_receipt_chain';
ALTER TYPE ke_v3_evidence_kind ADD VALUE 'retired_plan_set';
ALTER TYPE ke_v3_evidence_kind ADD VALUE 'cover_transfer';
ALTER TYPE ke_v3_evidence_kind ADD VALUE 'zero_catalog_rows';
ALTER TYPE ke_v3_evidence_kind ADD VALUE 'sealed_identity_set';
ALTER TYPE ke_v3_evidence_kind ADD VALUE 'no_live_window_streams';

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
 PERFORM 1 FROM publication_freeze FOR SHARE;  -- an unfreeze racing this attempt waits, then sees it (review K9)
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

-- The streams Deniz's thesis keep names: each raw/stream/<id>/ owner-keep prefix (stoaramactl's ownerKeepStreamRE).
CREATE FUNCTION ke_v3_owner_keep_streams() RETURNS bigint[] LANGUAGE sql STABLE AS $$
 SELECT coalesce(array_agg(DISTINCT substring(p.prefix FROM '^raw/stream/([1-9][0-9]*)/$')::bigint), '{}')
 FROM r2_owner_keep_prefixes p WHERE p.bucket = 'stoarama' AND p.prefix ~ '^raw/stream/[1-9][0-9]*/$'
$$;

-- The local day and streams a managed plaza path names (managed/acct-<A>/<folder>/<Month>/<DD>-<Weekday>/
-- <name>_<YYYY>_<Month>_...): one row per recording of account A with that folder, when the day is a real date. No
-- row: the path names no resolvable stream. Shared by ke_v3_path_hold and owner_keep_stream.
CREATE FUNCTION ke_v3_path_identity(k text) RETURNS TABLE (local_day date, stream_id bigint) LANGUAGE sql STABLE AS $$
 WITH p AS (SELECT regexp_match($1, '^managed/acct-([0-9]{1,18})/([^/]+)/([A-Z][a-z]+)/([0-9]{2})-[A-Z][a-z]+/[^/]*_([0-9]{4})_\3_[^/]*$') m),
 d AS (SELECT p.m, (p.m)[1]::bigint acct, (p.m)[2] folder, mo.n mon, (p.m)[4]::int dd, (p.m)[5]::int yy FROM p
   LEFT JOIN LATERAL (SELECT array_position(ARRAY['January','February','March','April','May','June','July','August',
    'September','October','November','December'], (p.m)[3]) n) mo ON true),
 pd AS (SELECT d.*, CASE WHEN d.mon IS NULL OR d.yy < 1 OR d.dd NOT BETWEEN 1 AND 31 THEN NULL
   ELSE CASE WHEN extract(month FROM make_date(d.yy, d.mon, 1) + (d.dd - 1)) = d.mon THEN make_date(d.yy, d.mon, 1) + (d.dd - 1) END END local_day FROM d)
 SELECT pd.local_day, r.stream_id FROM pd, recordings r WHERE pd.local_day IS NOT NULL AND r.account_id = pd.acct AND r.folder_name = pd.folder
$$;

-- ke_v3_path_identity reads recordings' account, folder and stream, so every change that can add, move or remove a
-- managed path mapping versions the R2 protection epoch (0212 already covers account_id and stream_id): a recording
-- created or removed, or its folder renamed. Every R2 wire holds that row FOR SHARE NOWAIT through its send
-- (wire_protection.go), and the bump takes it FOR UPDATE NOWAIT, so such a change refuses while a wire is between its
-- final judgment and its send, and the next admission sees it (review5-codex 1).
CREATE TRIGGER r2_inverse_ke_recording_path_epoch BEFORE INSERT OR UPDATE OF folder_name OR DELETE ON recordings
 FOR EACH STATEMENT EXECUTE FUNCTION advance_r2_inverse_ke_epoch();

-- Every reason, not the first (0334's, with owner_keep split into its three sources exactly as r2_owner_keep_held
-- (0317) unions them, and the delivery page_link hold that protect.sql exports), plus owner_keep_stream: a key whose
-- recorded stream, any catalog tuple, any collated source clip, its own managed path (a key with no catalog row), or
-- its delivery page's recording is on a thesis keep stream (stoaramactl's stream rules: r2_nonraw.go, r2_inverse.go,
-- r2_delivery_exempt.go). Only a class's own reasons are ever waived; recovery_active, repair_scope and
-- owner_keep_stream never are.
CREATE OR REPLACE FUNCTION ke_v3_reasons(keys text[], streams bigint[], firsts date[], lasts date[])
 RETURNS TABLE (k text, reason ke_v3_reason, source_id bigint) LANGUAGE sql STABLE AS $$
 WITH m AS MATERIALIZED (SELECT * FROM unnest(keys, streams, firsts, lasts) u(k, s, f, l)),
 d AS MATERIALIZED (SELECT * FROM ke_v3_key_days(keys)),
 ts AS MATERIALIZED (SELECT unnest(ke_v3_owner_keep_streams()) s)
 SELECT * FROM ke_v3_nas_reasons(keys)
 UNION ALL
 SELECT m.k, w.reason::ke_v3_reason, 0::bigint FROM m CROSS JOIN LATERAL (VALUES
  ('recovery_active'::text, collation_v2_recovery_held(m.k)),
  ('repair_scope', EXISTS(SELECT 1 FROM repair_recovery_scope s WHERE s.bucket = 'stoarama' AND s.repaired_key = m.k)),
  ('owner_keep_prefix', EXISTS(SELECT 1 FROM r2_owner_keep_prefixes p WHERE p.bucket = 'stoarama' AND starts_with(m.k, p.prefix))),
  ('owner_keep_stream', m.s IN (SELECT s FROM ts) OR EXISTS(SELECT 1 FROM d WHERE d.k = m.k AND d.stream_id IN (SELECT s FROM ts))
   OR EXISTS(SELECT 1 FROM recording_collation_outputs o JOIN recording_clips c ON c.id = ANY(o.source_clip_ids)
    JOIN recordings r ON r.id = c.recording_id WHERE o.object_key = m.k AND r.stream_id IN (SELECT s FROM ts))
   OR EXISTS(SELECT 1 FROM ke_v3_path_identity(m.k) pi WHERE pi.stream_id IN (SELECT s FROM ts))
   OR EXISTS(SELECT 1 FROM delivery_keep_holds h JOIN recordings r ON r.id = h.recording_id
    WHERE h.bucket = 'stoarama' AND h.object_key = m.k AND r.stream_id IN (SELECT s FROM ts))),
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
  WHEN 'retired_plan_ref' THEN r::text IN ('plan_manifest', 'cleanup_item')
  WHEN 'ke_cover_transfer' THEN r::text IN ('ke_survivor', 'ke_receipt')
  WHEN 'no_catalog_identity' THEN r::text IN ('no_identity', 'identity_changed')
  WHEN 'multi_stream_identity' THEN r::text = 'identity_changed'
  WHEN 'no_live_window' THEN r::text IN ('no_window_row', 'bad_interval', 'not_keep_everything', 'identity_changed')
  ELSE false END
$$;
-- J7: each row's ruling, per class. nas_terminal keeps 0334's; the four v3.7 classes seal Mooney's Dec 5 phase-2b
-- rulings; the four v3.8 classes and nas_terminal's retry variant seal RULING-mooney-20261205-phase2b-v38.md.
CREATE FUNCTION ke_v3_class_ruling(c ke_v3_waiver_class, kd ke_v3_evidence_kind) RETURNS text LANGUAGE sql IMMUTABLE AS $$
 SELECT CASE WHEN c::text = 'nas_terminal' AND kd::text IS DISTINCT FROM 'retired_receipt_chain'
   THEN '55a639a07ca9156e9b0f721d749d96eb758b34a31e9de696b109f74c31b8813a'
  WHEN c::text IN ('not_live_served', 'owner_keep_prefix', 'v3_transfer', 'twin_ke_receipt')
   THEN '88e288c9169d9866ae65a2017d5316f1ce42a118ddbab0d788220a134028b367'
  WHEN c::text = 'no_live_window' THEN 'be24213be386a4122d993d53d65fba36237e507cc63f3b97e32577b2db5a67f7'
  ELSE 'b4b33a0a879d7e730425e9634f637e958d3affa56c573758a70df753e365d268' END
$$;

-- The waiver row shape (H7), one CHECK over (class, reason, source_id, attempt, kind), replacing 0334's
-- nas_terminal-only CHECKs:
--  * nas_terminal: day_unit, its unit, attempt 1 with exact_partition or legacy_names_terminal, or the unit's attempt
--    (>= 1) with retired_receipt_chain (the retry variant);
--  * not_live_served, owner_keep_prefix, v3_transfer: source 0, no attempt or kind; twin_ke_receipt: its receipt;
--  * retired_plan_ref, ke_cover_transfer, no_catalog_identity, multi_stream_identity: source 0, attempt 0, and
--    retired_plan_set, cover_transfer, zero_catalog_rows, sealed_identity_set.
-- Every waiver's evidence_sha256 binds what its class judged.
CREATE FUNCTION ke_v3_waiver_shape(c ke_v3_waiver_class, r ke_v3_reason, src bigint, a integer, kd ke_v3_evidence_kind) RETURNS boolean
LANGUAGE sql IMMUTABLE AS $$
 SELECT coalesce(ke_v3_class_waives(c, r) AND CASE c::text
  WHEN 'nas_terminal' THEN src > 0 AND CASE kd::text WHEN 'retired_receipt_chain' THEN a >= 1
   WHEN 'exact_partition' THEN a = 1 WHEN 'legacy_names_terminal' THEN a = 1 ELSE false END
  WHEN 'twin_ke_receipt' THEN src > 0 AND a IS NULL AND kd IS NULL
  WHEN 'not_live_served' THEN src = 0 AND a IS NULL AND kd IS NULL
  WHEN 'owner_keep_prefix' THEN src = 0 AND a IS NULL AND kd IS NULL
  WHEN 'v3_transfer' THEN src = 0 AND a IS NULL AND kd IS NULL
  WHEN 'retired_plan_ref' THEN src = 0 AND a = 0 AND kd::text = 'retired_plan_set'
  WHEN 'ke_cover_transfer' THEN src = 0 AND a = 0 AND kd::text = 'cover_transfer'
  WHEN 'no_catalog_identity' THEN src = 0 AND a = 0 AND kd::text = 'zero_catalog_rows'
  WHEN 'multi_stream_identity' THEN src = 0 AND a = 0 AND kd::text = 'sealed_identity_set'
  WHEN 'no_live_window' THEN src = 0 AND a = 0 AND kd::text = 'no_live_window_streams'
  ELSE false END, false)
$$;
ALTER TABLE ke_v3_waivers
 DROP CONSTRAINT ke_v3_waivers_reason_check,
 DROP CONSTRAINT ke_v3_waivers_source_id_check,
 DROP CONSTRAINT ke_v3_waivers_attempt_check,
 DROP CONSTRAINT ke_v3_waivers_ruling_sha256_check,
 ALTER COLUMN attempt DROP NOT NULL,
 ALTER COLUMN kind DROP NOT NULL,
 ALTER COLUMN ruling_sha256 DROP DEFAULT,
 ADD CONSTRAINT ke_v3_waivers_shape CHECK (ke_v3_waiver_shape(class, reason, source_id, attempt, kind)),
 ADD CONSTRAINT ke_v3_waivers_class_ruling CHECK (ruling_sha256 = ke_v3_class_ruling(class, kind));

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

-- v3.8 (phase2b-design-v3.8-delta.md v3.8.2, sha256 bb8616b471c0f46acf440d61f0c7081a91bcfda43f4bd3edfbb8bd351df6db48): four
-- more classes and nas_terminal's retry variant, each re-judged live over all current rows, never only the rows seen at
-- record. Their waivers seal RULING-mooney-20261205-phase2b-v38.md (sha256 b4b33a0a…d268, rulings 1-8).

-- 0314's two NAS drainage checks, extracted unchanged so the survivor guard and the 2b classes judge one predicate.
-- An item is resolved unless it shows deletion authority without its exact certified receipt (0314:163-179).
CREATE FUNCTION nas_cleanup_item_resolved(i nas_cleanup_items, p nas_cleanup_plans) RETURNS boolean LANGUAGE sql STABLE AS $$
 SELECT NOT coalesce((i.delete_ever_issued OR i.permit_expires_at IS NOT NULL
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
     AND i.outcome->>'refusal_reason' IN ('deadline_exceeded','proof_mismatch','permit_expired','execution_disabled','local_guard','pre_unlink_failure'))),false), false)
$$;

-- A day unit is drained (0314:186-196): no outstanding permit or expiry, attempt n carries a token and exactly n
-- valid receipts numbered 1..n, every earlier one partial, and the latest mapping to the unit's state (partial keeps
-- 0314's pending, which the retry class refuses on its own).
CREATE FUNCTION nas_cleanup_day_unit_drained(u nas_cleanup_day_units) RETURNS boolean LANGUAGE sql STABLE AS $$
 SELECT NOT coalesce((u.attempt=0 AND (u.permit_token_sha256 IS NOT NULL OR u.permit_expires_at IS NOT NULL OR jsonb_array_length(u.receipts)<>0))
  OR (u.attempt>0 AND (u.permit_token_sha256 IS NULL OR u.permit_expires_at IS NOT NULL OR u.state='permitted'
   OR jsonb_array_length(u.receipts)<>u.attempt
   OR EXISTS(SELECT 1 FROM jsonb_array_elements(u.receipts) WITH ORDINALITY x(e,n) WHERE
     jsonb_typeof(e->'attempt') IS DISTINCT FROM 'number' OR e->>'attempt' IS DISTINCT FROM n::text
     OR NOT storage_survivor_day_receipt_valid(e)
     OR (n<u.attempt AND e->>'outcome'<>'partial')
     OR (n=u.attempt AND NOT coalesce(CASE e->>'outcome'
      WHEN 'deleted' THEN u.state='deleted' WHEN 'refused' THEN u.state='client_refused'
      WHEN 'partial' THEN u.state IN ('pending','retired') OR (u.state='accounted' AND nas_cleanup_day_accounted_valid(u,e)) ELSE false END,false))))), false)
$$;

-- nas_terminal's evidence (0334), with the retry variant (H6): a unit 0334's single-attempt proof cannot waive
-- (not deleted, not attempt one, not one receipt, receipt not deleted) still waives as retired_receipt_chain when its
-- plan is retired, nas_cleanup_day_unit_drained holds, it is not pending, its attempt is at least 1 and the key's
-- basename and size name exactly one of its files. A single-receipt unit without 0334's terminal proof never does. Every identity cause (R10's ambiguity, size, stream, date) and the permit check still come first. The
-- waiver's attempt is the unit's (1 for 0334's kinds). evidence_sha256 binds the whole unit as 0334 does (receipts,
-- state, token and plan mode included).
DROP FUNCTION ke_v3_nas_terminal_evidence(text[], bigint[], date[], date[], bigint[]);
DROP FUNCTION ke_v3_nas_terminal_evidence_unbounded(text[], bigint[], date[], date[], bigint[]);
CREATE FUNCTION ke_v3_nas_terminal_evidence_unbounded(keys text[], streams bigint[], firsts date[], lasts date[], sizes bigint[])
 RETURNS TABLE (k text, unit_id bigint, attempt integer, kind ke_v3_evidence_kind, cause ke_v3_unit_cause, evidence_sha256 text)
LANGUAGE sql STABLE AS $$
 WITH m AS MATERIALIZED (SELECT * FROM unnest(keys, streams, firsts, lasts, sizes) x(k, s, f, l, n)),
 d AS MATERIALIZED (SELECT x.k, count(*) c, min(x.stream_id) s, max(x.stream_id) s2, min(x.first_day) f, max(x.last_day) l
  FROM ke_v3_key_days(keys) x GROUP BY x.k),
 cat AS MATERIALIZED (SELECT x.k, count(*) c, min(x.base) base, max(x.base) base2, min(x.n) n, max(x.n) n2 FROM (
  SELECT c.object_key, regexp_replace(c.display_path, '^.*/', ''), c.size_bytes FROM recording_clips c
   WHERE c.bucket = 'stoarama' AND c.object_key = ANY(keys)
  UNION ALL SELECT o.object_key, regexp_replace(o.nas_relative_path, '^.*/', ''), o.size_bytes FROM recording_collation_outputs o
   WHERE o.object_key = ANY(keys)) x(k, base, n) GROUP BY x.k),
 ku AS MATERIALIZED (SELECT DISTINCT r.k, r.source_id unit_id FROM ke_v3_nas_reasons_unbounded(keys) r WHERE r.reason = 'day_unit'),
 u AS MATERIALIZED (
  SELECT u.*, p.mode, nas_cleanup_day_unit_drained(u) drained,
   encode(sha256(convert_to(jsonb_build_array(u.id, u.plan_id, p.mode, u.state, u.attempt, u.permit_token_sha256,
    u.permit_expires_at, u.files, u.bytes, u.dropped_names, u.stream_id, u.relative_dir, u.local_date, u.refusal,
    u.receipts, u.names, u.permit_entries)::text, 'UTF8')), 'hex') unit_sha,
   coalesce(u.permit_entries IS NOT NULL AND nas_cleanup_day_exact_receipt_valid(u.permit_entries, u.receipts -> 0, u.names IS NOT NULL), false) exact_unit,
   coalesce(u.permit_entries IS NULL AND NOT (u.receipts -> 0 ?| ARRAY['removed', 'remaining'])
    AND storage_survivor_day_receipt_valid(u.receipts -> 0) AND u.receipts -> 0 ->> 'refusal' = ''
    AND (u.receipts -> 0 ->> 'remaining_files')::bigint = 0 AND (u.receipts -> 0 ->> 'media_files')::bigint = u.files
    AND (u.receipts -> 0 ->> 'media_bytes')::bigint = u.bytes AND u.dropped_names = 0 AND jsonb_typeof(u.names) = 'array'
    AND jsonb_array_length(u.names) = u.files
    AND (SELECT sum((e ->> 'size_bytes')::numeric) = u.bytes AND count(DISTINCT e ->> 'name') = count(*)
     FROM jsonb_array_elements(u.names) e), false) legacy_unit
  FROM nas_cleanup_day_units u JOIN nas_cleanup_day_plans p ON p.id = u.plan_id WHERE u.id IN (SELECT ku.unit_id FROM ku)),
 pair AS MATERIALIZED (
  SELECT ku.k, u.*, m.s ks, m.f kf, m.l kl, m.n kn, cat.base,
   (d.c IS DISTINCT FROM 1 OR cat.c IS DISTINCT FROM 1 OR m.s IS NULL OR m.f IS NULL OR m.l IS NULL
    OR d.s IS DISTINCT FROM m.s OR d.s2 IS DISTINCT FROM m.s OR d.f IS DISTINCT FROM m.f OR d.l IS DISTINCT FROM m.l
    OR EXISTS (SELECT 1 FROM nas_cleanup_day_units o WHERE o.relative_dir = u.relative_dir AND o.local_date = u.local_date
     AND o.stream_id IS DISTINCT FROM u.stream_id)) ambiguous,
   cat.n IS DISTINCT FROM m.n OR cat.n2 IS DISTINCT FROM m.n size_mismatch,
   coalesce(u.exact_unit AND (SELECT count(*) = 1 FROM jsonb_array_elements(u.receipts -> 0 -> 'removed') e
    WHERE e ->> 'name' = cat.base AND (e ->> 'size_bytes')::bigint = m.n AND e ->> 'sidecar' = 'false'), false) exact_ok,
   coalesce(u.legacy_unit AND (SELECT count(*) = 1 FROM jsonb_array_elements(u.names) e
    WHERE e ->> 'name' = cat.base AND (e ->> 'size_bytes')::bigint = m.n), false) legacy_ok,
   -- The retry variant's identity: the key's basename and size name exactly one file of the unit's names, or exactly
   -- one non-sidecar entry across every receipt's removed list.
   coalesce((SELECT count(*) = 1 FROM jsonb_array_elements(CASE WHEN jsonb_typeof(u.names) = 'array' THEN u.names ELSE '[]' END) e
     WHERE e ->> 'name' = cat.base AND (e ->> 'size_bytes')::bigint = m.n)
    OR (SELECT count(*) = 1 FROM jsonb_array_elements(u.receipts) r,
     jsonb_array_elements(CASE WHEN jsonb_typeof(r -> 'removed') = 'array' THEN r -> 'removed' ELSE '[]' END) e
     WHERE e ->> 'name' = cat.base AND (e ->> 'size_bytes')::bigint = m.n AND e ->> 'sidecar' = 'false'), false) retry_named
  FROM ku JOIN m ON m.k = ku.k JOIN u ON u.id = ku.unit_id LEFT JOIN d ON d.k = ku.k LEFT JOIN cat ON cat.k = ku.k),
 judged AS (
  SELECT p.*, CASE
   WHEN p.ambiguous THEN 'ambiguous_identity'
   WHEN p.size_mismatch THEN 'size_mismatch'
   WHEN p.stream_id IS DISTINCT FROM p.ks THEN 'wrong_stream'
   WHEN (p.local_date BETWEEN p.kf AND p.kl) IS NOT TRUE THEN 'off_date'
   WHEN p.mode IS DISTINCT FROM 'retired' THEN 'plan_not_retired'
   WHEN p.permit_expires_at IS NOT NULL OR p.state = 'permitted' THEN 'permit_outstanding'
   WHEN p.state IS DISTINCT FROM 'deleted' THEN 'not_deleted'
   WHEN p.attempt IS DISTINCT FROM 1 THEN 'not_attempt_one'
   WHEN jsonb_array_length(p.receipts) IS DISTINCT FROM 1 OR p.receipts -> 0 ->> 'attempt' IS DISTINCT FROM '1' THEN 'not_one_receipt'
   WHEN p.permit_token_sha256 IS NULL THEN 'bad_token'
   WHEN p.receipts -> 0 ->> 'outcome' IS DISTINCT FROM 'deleted' THEN 'receipt_not_deleted'
   WHEN NOT (p.exact_ok OR p.legacy_ok) THEN 'no_terminal_proof'
  END::ke_v3_unit_cause cause FROM pair p),
 graded AS (
  SELECT j.*, CASE WHEN j.cause IS NULL THEN CASE WHEN j.exact_ok THEN 'exact_partition' ELSE 'legacy_names_terminal' END
   WHEN j.cause IN ('not_deleted', 'not_attempt_one', 'not_one_receipt', 'receipt_not_deleted') AND j.retry_named
    AND j.mode = 'retired' AND j.drained AND j.state <> 'pending' AND j.attempt >= 1 THEN 'retired_receipt_chain' END label
  FROM judged j)
 SELECT g.k, g.id, CASE WHEN g.label = 'retired_receipt_chain' THEN g.attempt WHEN g.label IS NOT NULL THEN 1 END,
  g.label::ke_v3_evidence_kind, CASE WHEN g.label IS NULL THEN g.cause END,
  encode(sha256(convert_to(jsonb_build_array(g.unit_sha, g.k, g.base, g.kn, g.ks, g.kf, g.kl, g.label)::text, 'UTF8')), 'hex')
 FROM graded g
$$;
CREATE FUNCTION ke_v3_nas_terminal_evidence(keys text[], streams bigint[], firsts date[], lasts date[], sizes bigint[])
 RETURNS TABLE (k text, unit_id bigint, attempt integer, kind ke_v3_evidence_kind, cause ke_v3_unit_cause, evidence_sha256 text)
LANGUAGE plpgsql STABLE AS $$
BEGIN
 PERFORM ke_v3_bounded(keys);
 RETURN QUERY SELECT * FROM ke_v3_nas_terminal_evidence_unbounded(keys, streams, firsts, lasts, sizes);
END $$;

-- retired_plan_ref (H4, H7, NAS owner v3.8.1): the plans a key's NAS cleanup authority runs through, every one of them:
-- each plan naming the key in its manifest or an item, and each plan holding the key's exact raw clip (or a collated
-- output's source clips) through nas_cleanup_source_holds. ok: the set is not empty (an empty set is never a vacuous
-- waiver) and every plan is retired, complete (0314:180-182: one item per manifest entry, ordinals 1..n), and every
-- item resolved (nas_cleanup_item_resolved) and in none of protect.sql:14's held states. sha binds the key and every
-- plan's id, mode and item states, so any plan or item change lapses the waiver.
CREATE FUNCTION ke_v3_retired_plan_set(k text) RETURNS TABLE (ok boolean, sha text) LANGUAGE sql STABLE AS $$
 WITH clips AS MATERIALIZED (SELECT c.id FROM recording_clips c WHERE c.bucket = 'stoarama' AND c.object_key = $1
   UNION SELECT unnest(o.source_clip_ids) FROM recording_collation_outputs o WHERE o.object_key = $1),
 ps AS MATERIALIZED (SELECT p.* FROM nas_cleanup_plans p WHERE nas_cleanup_manifest_object_keys(p.manifest) && ARRAY[$1]
   UNION SELECT p.* FROM nas_cleanup_plans p JOIN nas_cleanup_items i ON i.plan_id = p.id WHERE i.item ->> 'object_key' = $1
   UNION SELECT p.* FROM nas_cleanup_plans p JOIN nas_cleanup_source_holds h ON h.plan_id = p.id WHERE h.clip_id IN (SELECT id FROM clips)),
 judged AS (SELECT p.id, p.mode,
   coalesce((SELECT jsonb_agg(jsonb_build_array(i.ordinal, i.state, i.attempt, i.delete_ever_issued) ORDER BY i.ordinal)
    FROM nas_cleanup_items i WHERE i.plan_id = p.id), '[]'::jsonb) items,
   p.mode = 'retired'
    AND (SELECT count(*) = jsonb_array_length(p.manifest) AND coalesce(max(i.ordinal), 0) = count(*) FROM nas_cleanup_items i WHERE i.plan_id = p.id)
    AND NOT EXISTS(SELECT 1 FROM nas_cleanup_items i WHERE i.plan_id = p.id
     AND (NOT nas_cleanup_item_resolved(i, p) OR i.state IN ('delete_issued', 'unverified', 'media_deleted_sidecar_failed'))) ok
  FROM ps p)
 SELECT count(*) > 0 AND coalesce(bool_and(ok), false),
  ke_v3_class_sha(jsonb_build_array('retired_plan_ref', $1, coalesce(jsonb_agg(jsonb_build_array(id, mode, items) ORDER BY id), '[]'::jsonb)))
 FROM judged
$$;

-- no_catalog_identity (H3): the key's direct row counts in the three catalog base tables, with no join and no bucket
-- filter; a NULL or unknown catalog row is a row.
CREATE FUNCTION ke_v3_catalog_counts(k text) RETURNS bigint[] LANGUAGE sql STABLE AS $$
 SELECT ARRAY[(SELECT count(*) FROM recording_clips c WHERE c.object_key = $1),
  (SELECT count(*) FROM recording_collation_outputs o WHERE o.object_key = $1),
  (SELECT count(*) FROM recording_joined_artifacts a WHERE a.object_key = $1)]
$$;

-- Does a key's own path hold it (a no-catalog key has no source to check the live window on)? A content-addressed
-- joined object (joined/<batch>/objects/<sha256>.<ext>) names no stream or day: no. A managed plaza path holds unless
-- it resolves (ke_v3_path_identity) to at least one stream and every one has a keep-everything window row whose live
-- keep-20 window misses that day. Any other path is unresolved and holds.
CREATE FUNCTION ke_v3_path_hold(k text) RETURNS boolean LANGUAGE sql STABLE AS $$
 WITH s AS MATERIALIZED (SELECT * FROM ke_v3_path_identity($1))
 SELECT CASE
  WHEN $1 ~ '^joined/[^/]+/objects/[0-9a-f]{64}\.[a-z0-9]+$' THEN false
  WHEN NOT EXISTS(SELECT 1 FROM s) THEN true
  ELSE EXISTS(SELECT 1 FROM s WHERE s.stream_id IS NULL OR NOT EXISTS(SELECT 1 FROM nas_media_keep20_effective_windows w
    WHERE w.stream_id = s.stream_id AND w.keep_everything IS TRUE
     AND NOT coalesce(s.local_day BETWEEN w.first_keep_day AND w.last_keep_day, false)))
 END
$$;

-- multi_stream_identity (H1, NAS owner v3.8.1): a key's complete catalog source tuples, one JSON array per catalog row
-- [kind, source id, size, recording id, stream, start µs, end µs, window timezone, first day, last day, source digest]
-- sorted, exactly as ke_v3_key_days derives days (the window's timezone), with the source's etag and sha256 where the
-- catalog has them. Times are epoch microseconds, so the set is independent of the session's timezone. A NULL field
-- (unknown window, no interval) stays NULL in its tuple and the class holds.
CREATE FUNCTION ke_v3_catalog_tuples(k text) RETURNS jsonb LANGUAGE sql STABLE AS $$
 SELECT coalesce(jsonb_agg(t.j ORDER BY t.j), '[]'::jsonb) FROM (
  SELECT jsonb_build_array(x.kind, x.id, x.n, x.rec, x.s, (extract(epoch FROM x.a) * 1000000)::bigint,
   (extract(epoch FROM x.b) * 1000000)::bigint, w.timezone,
   CASE WHEN x.b > x.a THEN (x.a AT TIME ZONE w.timezone)::date END,
   CASE WHEN x.b > x.a THEN ((x.b - interval '1 microsecond') AT TIME ZONE w.timezone)::date END, x.digest) j
  FROM (
   SELECT 'raw' kind, c.id, c.size_bytes n, c.recording_id rec, r.stream_id s, c.clip_start_at a, c.clip_end_at b,
    c.etag || ':' || lower(c.sha256) digest
   FROM recording_clips c JOIN recordings r ON r.id = c.recording_id WHERE c.bucket = 'stoarama' AND c.object_key = $1
   UNION ALL
   SELECT 'collated', o.id, o.size_bytes, h.recording_id, r.stream_id, o.start_at, o.end_at, lower(o.sha256)
   FROM recording_collation_outputs o JOIN recording_collation_hours h ON h.id = o.collation_hour_id
    JOIN recordings r ON r.id = h.recording_id WHERE o.object_key = $1
   UNION ALL
   SELECT 'joined', a.id, a.expected_size_bytes, sd.recording_id, r.stream_id,
    (sd.local_date::timestamp AT TIME ZONE w2.timezone), ((sd.local_date + 1)::timestamp AT TIME ZONE w2.timezone),
    a.expected_sha256 || ':' || coalesce(a.etag, '')
   FROM recording_joined_artifacts a JOIN recording_joined_stream_days sd ON sd.id = a.stream_day_id
    JOIN recordings r ON r.id = sd.recording_id LEFT JOIN nas_media_keep20_effective_windows w2 ON w2.stream_id = r.stream_id
   WHERE a.object_key = $1) x LEFT JOIN nas_media_keep20_effective_windows w ON w.stream_id = x.s) t
$$;

-- A tuple has no NULL field.
CREATE FUNCTION ke_v3_tuple_complete(t jsonb) RETURNS boolean LANGUAGE sql IMMUTABLE AS $$
 SELECT NOT EXISTS(SELECT 1 FROM jsonb_array_elements($1) f WHERE f = 'null'::jsonb)
$$;

-- A tuple set passes, evaluated now: it names more than one stream, every tuple is complete and of custody's size, and
-- every tuple's stream has a keep-everything window row whose live keep-20 window misses the tuple's days. An unknown
-- window holds.
CREATE FUNCTION ke_v3_tuples_ok(tuples jsonb, size bigint) RETURNS boolean LANGUAGE sql STABLE AS $$
 SELECT coalesce((SELECT count(DISTINCT e ->> 4) > 1 AND bool_and(ke_v3_tuple_complete(e)
   AND (e ->> 2)::bigint = size AND EXISTS(SELECT 1 FROM nas_media_keep20_effective_windows w
    WHERE w.stream_id = (e ->> 4)::bigint AND w.keep_everything IS TRUE
     AND NOT coalesce((e ->> 8)::date <= w.last_keep_day AND (e ->> 9)::date >= w.first_keep_day, false)))
  FROM jsonb_array_elements(tuples) e), false)
$$;

-- The source tuples a multi_stream_identity custody sealed (H1): written only with the custody row and its waiver,
-- append-only, one per catalog row. Every one is re-checked live at record, seal and wire.
CREATE TABLE ke_v3_custody_identities (
 custody_id bigint NOT NULL REFERENCES ke_v3_custody(id) ON DELETE RESTRICT,
 tuple jsonb NOT NULL CHECK (jsonb_typeof(tuple) = 'array' AND jsonb_array_length(tuple) = 11
  AND tuple ->> 0 IN ('raw', 'collated', 'joined') AND ke_v3_tuple_complete(tuple)),
 PRIMARY KEY (custody_id, tuple)
);
CREATE TRIGGER ke_v3_custody_identities_rows BEFORE UPDATE OR DELETE ON ke_v3_custody_identities
 FOR EACH ROW EXECUTE FUNCTION ke_v3_append_only();
CREATE TRIGGER ke_v3_custody_identities_truncate BEFORE TRUNCATE ON ke_v3_custody_identities
 FOR EACH STATEMENT EXECUTE FUNCTION ke_v3_append_only();
ALTER TABLE ke_v3_custody_identities ENABLE ALWAYS TRIGGER ke_v3_custody_identities_rows;
ALTER TABLE ke_v3_custody_identities ENABLE ALWAYS TRIGGER ke_v3_custody_identities_truncate;

-- A custody's sealed tuple set, in ke_v3_catalog_tuples' form.
CREATE FUNCTION ke_v3_sealed_tuples(custody bigint) RETURNS jsonb LANGUAGE sql STABLE AS $$
 SELECT coalesce(jsonb_agg(i.tuple ORDER BY i.tuple), '[]'::jsonb) FROM ke_v3_custody_identities i WHERE i.custody_id = $1
$$;

-- At commit: each sealed tuple was born in its custody row's statement with that custody's multi_stream_identity
-- waiver (the waiver's live predicate needs the sealed set, so neither exists without the other).
CREATE FUNCTION ke_v3_identity_proof() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
 IF NOT EXISTS(SELECT 1 FROM ke_v3_custody_identities i JOIN ke_v3_custody c ON c.id = i.custody_id
   JOIN ke_v3_waivers w ON w.custody_id = c.id AND w.class::text = 'multi_stream_identity'
   WHERE i.custody_id = NEW.custody_id AND i.tuple = NEW.tuple
    AND i.xmin = c.xmin AND i.cmin = c.cmin AND w.xmin = c.xmin AND w.cmin = c.cmin) THEN
  RAISE EXCEPTION 'KE V3 custody % identity tuple is not sealed in its custody statement with its multi_stream_identity waiver',
   NEW.custody_id;
 END IF;
 RETURN NULL;
END $$;
CREATE CONSTRAINT TRIGGER ke_v3_custody_identities_proof AFTER INSERT ON ke_v3_custody_identities
 DEFERRABLE INITIALLY DEFERRED FOR EACH ROW EXECUTE FUNCTION ke_v3_identity_proof();
ALTER TABLE ke_v3_custody_identities ENABLE ALWAYS TRIGGER ke_v3_custody_identities_proof;

-- A custody row with no catalog identity (H3): stream and days NULL together, and only with a live
-- no_catalog_identity or no_live_window waiver (a key whose streams have no window has no days), checked at commit
-- for any writer.
ALTER TABLE ke_v3_custody
 ALTER COLUMN stream_id DROP NOT NULL,
 ALTER COLUMN first_day DROP NOT NULL,
 ALTER COLUMN last_day DROP NOT NULL,
 ADD CONSTRAINT ke_v3_custody_identity_all_or_none CHECK ((stream_id IS NULL) = (first_day IS NULL) AND (first_day IS NULL) = (last_day IS NULL));
CREATE FUNCTION ke_v3_custody_no_identity() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
 IF NOT EXISTS(SELECT 1 FROM ke_v3_live_waivers(ARRAY[NEW.object_key]) w WHERE w.class::text IN ('no_catalog_identity', 'no_live_window')) THEN
  RAISE EXCEPTION 'KE V3 custody of % has no catalog identity and no live no_catalog_identity or no_live_window waiver', NEW.object_key;
 END IF;
 RETURN NULL;
END $$;
CREATE CONSTRAINT TRIGGER ke_v3_custody_no_identity AFTER INSERT ON ke_v3_custody DEFERRABLE INITIALLY DEFERRED
 FOR EACH ROW WHEN (NEW.stream_id IS NULL) EXECUTE FUNCTION ke_v3_custody_no_identity();
ALTER TABLE ke_v3_custody ENABLE ALWAYS TRIGGER ke_v3_custody_no_identity;

-- ke_cover_transfer (type 10): a stitched KE receipt, typed by 0331's columns, never by key prefix.
CREATE FUNCTION ke_v3_stitched(x nas_cleanup_ke_receipts) RETURNS boolean LANGUAGE sql IMMUTABLE AS $$
 SELECT x.evidence_kind = 'stitched' AND x.output_id > 0 AND x.raw_reservation_id IS NULL AND x.raw_permit_attempt IS NULL
$$;

-- A stitched receipt's plan and unit (H5): independently retired and drained, or a historical admission with neither.
CREATE FUNCTION ke_v3_receipt_drained(x nas_cleanup_ke_receipts) RETURNS boolean LANGUAGE sql STABLE AS $$
 SELECT CASE WHEN x.plan_id IS NULL AND x.unit_id IS NULL THEN x.phase = 'admission'
  ELSE EXISTS(SELECT 1 FROM nas_cleanup_day_units u JOIN nas_cleanup_day_plans p ON p.id = u.plan_id
   WHERE u.id = x.unit_id AND u.plan_id = x.plan_id AND p.mode = 'retired' AND nas_cleanup_day_unit_drained(u)) END
$$;

-- Is a covered clip's NAS source still active (H5, NAS owner v3.8.1)? A day unit on its stream and directory (0334's
-- join) that is permitted, carries an expiry, or is pending in a plan not retired; or a non-retired item plan naming it.
CREATE FUNCTION ke_v3_clip_source_active(clip bigint) RETURNS boolean LANGUAGE sql STABLE AS $$
 SELECT EXISTS(SELECT 1 FROM recording_clips c JOIN recordings r ON r.id = c.recording_id JOIN nas_cleanup_day_units u
   ON u.stream_id = r.stream_id AND u.relative_dir = regexp_replace(c.display_path, '/[^/]*$', '')
   JOIN nas_cleanup_day_plans p ON p.id = u.plan_id
   WHERE c.id = $1 AND (u.state = 'permitted' OR u.permit_expires_at IS NOT NULL OR (u.state = 'pending' AND p.mode <> 'retired')))
  OR EXISTS(SELECT 1 FROM nas_cleanup_plans p WHERE p.mode <> 'retired' AND nas_cleanup_manifest_keys(p.manifest) && ARRAY['raw:' || $1])
$$;

-- The cover predecessors of a key now, judged against custody's size and ETag: ok when the key has a survivor row (a
-- stitched receipt only ever comes from a survivor cover, so a receipt alone is never a cover; H2's any-load
-- exclusion relies on a survivor row naming every transferred key), the one
-- registered output of the key (exactly one) resolves every survivor row (any load) and stitched receipt to the same
-- key with its clip in the output's sources, every survivor row is at custody's size and ETag, every stitched receipt
-- is an exact present HEAD of that object (H9: status 200, head size = expected = custody size, normalized head ETag =
-- expected = custody ETag) whose plan and unit are drained, and no covered clip's source is active. A blank, size-only,
-- failed or mismatched receipt holds; it is never waived. sha binds the key and every predecessor row.
CREATE FUNCTION ke_v3_cover_set(k text, n bigint, e text) RETURNS TABLE (ok boolean, sha text) LANGUAGE sql STABLE AS $$
 WITH o AS MATERIALIZED (SELECT o.id, o.source_clip_ids FROM recording_collation_outputs o WHERE o.object_key = $1),
 s AS MATERIALIZED (SELECT s.* FROM nas_cleanup_ke_survivors s WHERE s.object_key = $1),
 r AS MATERIALIZED (SELECT x.* FROM nas_cleanup_ke_receipts x WHERE x.object_key = $1 AND ke_v3_stitched(x))
 SELECT EXISTS(SELECT 1 FROM s) AND (SELECT count(*) = 1 FROM o)
   AND NOT EXISTS(SELECT 1 FROM s WHERE NOT (s.size_bytes = $2 AND s.etag = $3
    AND EXISTS(SELECT 1 FROM o WHERE o.id = s.output_id AND s.clip_id = ANY(o.source_clip_ids)) AND NOT ke_v3_clip_source_active(s.clip_id)))
   AND NOT EXISTS(SELECT 1 FROM r WHERE NOT coalesce(r.verdict = 'present' AND r.head_status = 200 AND r.head_size = r.expected_size
    AND r.expected_size = $2 AND lower(btrim(r.head_etag, '"')) = r.expected_etag AND r.expected_etag = $3
    AND EXISTS(SELECT 1 FROM o WHERE o.id = r.output_id AND r.clip_id = ANY(o.source_clip_ids))
    AND ke_v3_receipt_drained(r) AND NOT ke_v3_clip_source_active(r.clip_id), false)),
  ke_v3_class_sha(jsonb_build_array('ke_cover_transfer', $1,
   coalesce((SELECT jsonb_agg(jsonb_build_array(s.load_id, s.output_id, s.clip_id) ORDER BY s.load_id, s.output_id, s.clip_id) FROM s), '[]'::jsonb),
   coalesce((SELECT jsonb_agg(r.id ORDER BY r.id) FROM r), '[]'::jsonb)))
$$;

-- The cover transfer: each NAS survivor row (any load) and stitched receipt of a key names the V3 custody now holding
-- it. The predecessor rows are never updated. Append-only, one per predecessor, exactly one predecessor kind per row.
CREATE TABLE ke_v3_cover_transfers (
 id bigserial PRIMARY KEY,
 survivor_load_id bigint,
 survivor_output_id bigint,
 survivor_clip_id bigint,
 receipt_id bigint UNIQUE REFERENCES nas_cleanup_ke_receipts(id) ON DELETE RESTRICT,
 custody_id bigint NOT NULL REFERENCES ke_v3_custody(id) ON DELETE RESTRICT,
 created_at timestamptz NOT NULL DEFAULT clock_timestamp(),
 FOREIGN KEY (survivor_load_id, survivor_output_id, survivor_clip_id)
  REFERENCES nas_cleanup_ke_survivors(load_id, output_id, clip_id) MATCH FULL ON DELETE RESTRICT,
 UNIQUE (survivor_load_id, survivor_output_id, survivor_clip_id),
 CHECK ((survivor_load_id IS NOT NULL) <> (receipt_id IS NOT NULL))
);
CREATE INDEX ke_v3_cover_transfers_custody ON ke_v3_cover_transfers(custody_id);
CREATE TRIGGER ke_v3_cover_transfers_rows BEFORE UPDATE OR DELETE ON ke_v3_cover_transfers
 FOR EACH ROW EXECUTE FUNCTION ke_v3_append_only();
CREATE TRIGGER ke_v3_cover_transfers_truncate BEFORE TRUNCATE ON ke_v3_cover_transfers
 FOR EACH STATEMENT EXECUTE FUNCTION ke_v3_append_only();
ALTER TABLE ke_v3_cover_transfers ENABLE ALWAYS TRIGGER ke_v3_cover_transfers_rows;
ALTER TABLE ke_v3_cover_transfers ENABLE ALWAYS TRIGGER ke_v3_cover_transfers_truncate;

-- Before the row: READ COMMITTED, the writer-transition lock and the predecessor key's lock, never waiting.
CREATE FUNCTION ke_v3_cover_transfer_shape() RETURNS trigger LANGUAGE plpgsql AS $$
DECLARE k text;
BEGIN
 IF current_setting('transaction_isolation') <> 'read committed' THEN
  RAISE EXCEPTION 'KE V3 cover transfer requires READ COMMITTED' USING ERRCODE = '55000';
 END IF;
 IF NOT pg_try_advisory_xact_lock(7343226011187) THEN
  RAISE EXCEPTION 'KE V3 cover transfer blocked: R2 writer transition in flight' USING ERRCODE = '55P03';
 END IF;
 k := coalesce((SELECT s.object_key FROM nas_cleanup_ke_survivors s WHERE (s.load_id, s.output_id, s.clip_id) =
   (NEW.survivor_load_id, NEW.survivor_output_id, NEW.survivor_clip_id)),
  (SELECT x.object_key FROM nas_cleanup_ke_receipts x WHERE x.id = NEW.receipt_id));
 IF k IS NULL OR NOT pg_try_advisory_xact_lock(nas_stitch_r2_hold_lock('stoarama', k)) THEN
  RAISE EXCEPTION 'KE V3 cover transfer blocked: its predecessor is missing or key % is busy', k USING ERRCODE = '55P03';
 END IF;
 NEW.created_at := clock_timestamp();
 RETURN NEW;
END $$;
CREATE TRIGGER ke_v3_cover_transfers_shape BEFORE INSERT ON ke_v3_cover_transfers
 FOR EACH ROW EXECUTE FUNCTION ke_v3_cover_transfer_shape();
ALTER TABLE ke_v3_cover_transfers ENABLE ALWAYS TRIGGER ke_v3_cover_transfers_shape;

-- At commit, the proof (H9): the transfer, its custody, that custody's receipt and its ke_cover_transfer waiver were
-- born in one statement; the predecessor is on custody's key (a survivor at custody's size and ETag, or a stitched
-- receipt); ke_v3_cover_set holds for custody's key, size and ETag; and every survivor row and stitched receipt of the
-- key has a transfer to this custody in the same statement (no partial transfer). Orphan, duplicate and direct
-- writes refuse.
CREATE FUNCTION ke_v3_cover_transfer_proof() RETURNS trigger LANGUAGE plpgsql AS $$
DECLARE ok boolean;
BEGIN
 SELECT t.xmin = c.xmin AND t.xmin = x.xmin AND t.cmin = c.cmin AND t.cmin = x.cmin
   AND coalesce((SELECT s.object_key = c.object_key AND s.size_bytes = c.size_bytes AND s.etag = c.etag FROM nas_cleanup_ke_survivors s
     WHERE (s.load_id, s.output_id, s.clip_id) = (t.survivor_load_id, t.survivor_output_id, t.survivor_clip_id)),
    (SELECT r.object_key = c.object_key AND ke_v3_stitched(r) FROM nas_cleanup_ke_receipts r WHERE r.id = t.receipt_id), false)
   AND (SELECT v.ok FROM ke_v3_cover_set(c.object_key, c.size_bytes, c.etag) v)
   AND NOT EXISTS(SELECT 1 FROM nas_cleanup_ke_survivors s WHERE s.object_key = c.object_key AND NOT EXISTS(
    SELECT 1 FROM ke_v3_cover_transfers u WHERE u.custody_id = c.id AND u.xmin = t.xmin AND u.cmin = t.cmin
     AND (u.survivor_load_id, u.survivor_output_id, u.survivor_clip_id) = (s.load_id, s.output_id, s.clip_id)))
   AND NOT EXISTS(SELECT 1 FROM nas_cleanup_ke_receipts r WHERE r.object_key = c.object_key AND ke_v3_stitched(r) AND NOT EXISTS(
    SELECT 1 FROM ke_v3_cover_transfers u WHERE u.custody_id = c.id AND u.xmin = t.xmin AND u.cmin = t.cmin AND u.receipt_id = r.id))
   AND EXISTS(SELECT 1 FROM ke_v3_waivers w WHERE w.custody_id = c.id AND w.class::text = 'ke_cover_transfer'
    AND w.xmin = t.xmin AND w.cmin = t.cmin)
  INTO ok
  FROM ke_v3_cover_transfers t JOIN ke_v3_custody c ON c.id = t.custody_id JOIN ke_v3_receipts x ON x.id = c.receipt_id
  WHERE t.id = NEW.id;
 IF ok IS NOT TRUE THEN
  RAISE EXCEPTION 'KE V3 cover transfer % is not the exact same-statement transfer of every cover of its sealed custody', NEW.id;
 END IF;
 RETURN NULL;
END $$;
CREATE CONSTRAINT TRIGGER ke_v3_cover_transfers_proof AFTER INSERT ON ke_v3_cover_transfers
 DEFERRABLE INITIALLY DEFERRED FOR EACH ROW EXECUTE FUNCTION ke_v3_cover_transfer_proof();
ALTER TABLE ke_v3_cover_transfers ENABLE ALWAYS TRIGGER ke_v3_cover_transfers_proof;

-- Has a key left R2's NAS meaning: its custody has a cover transfer, or any V3 retire attempt (resolved or not)?
-- No NAS cover, raw-permit authority, prefetched R2 proof, survivor import or positive stitched receipt may rest on it.
CREATE FUNCTION ke_v3_key_left_r2(k text) RETURNS boolean LANGUAGE sql STABLE AS $$
 SELECT EXISTS(SELECT 1 FROM ke_v3_custody c WHERE c.object_key = $1
  AND (EXISTS(SELECT 1 FROM ke_v3_cover_transfers t WHERE t.custody_id = c.id)
   OR EXISTS(SELECT 1 FROM ke_v3_retire_attempts a WHERE a.custody_id = c.id)))
$$;

-- H2, narrowed to the transferred identities (NAS owner, Dec 5: no blanket stop on future survivor loads). A later
-- load cannot reopen a transferred clip: nas_cleanup_ke_survivor_covers drops a clip when a survivor row of ANY load
-- names a key that left R2, survivor rows are append-only (0286), and a transfer's survivor triple is a RESTRICT FK.
-- New survivor rows and positive stitched receipts never name a key that left R2; a negative one lapses its waiver.
CREATE FUNCTION ke_v3_cover_fence() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
 IF TG_TABLE_NAME = 'nas_cleanup_ke_survivors' THEN -- nested: loads have no object_key
  IF ke_v3_key_left_r2(NEW.object_key) THEN
   RAISE EXCEPTION 'KE survivor % left R2 for V3 custody', NEW.object_key;
  END IF;
 END IF;
 IF TG_TABLE_NAME = 'nas_cleanup_ke_receipts' THEN -- nested: only this table has evidence_kind and verdict
  IF NEW.evidence_kind = 'stitched' AND NEW.verdict = 'present' AND ke_v3_key_left_r2(NEW.object_key) THEN
   RAISE EXCEPTION 'KE stitched receipt names %, which left R2 for V3 custody', NEW.object_key;
  END IF;
 END IF;
 RETURN NEW;
END $$;
CREATE TRIGGER ke_v3_cover_fence BEFORE INSERT ON nas_cleanup_ke_survivors FOR EACH ROW EXECUTE FUNCTION ke_v3_cover_fence();
CREATE TRIGGER ke_v3_cover_fence BEFORE INSERT ON nas_cleanup_ke_receipts FOR EACH ROW EXECUTE FUNCTION ke_v3_cover_fence();
ALTER TABLE nas_cleanup_ke_survivors ENABLE ALWAYS TRIGGER ke_v3_cover_fence;
ALTER TABLE nas_cleanup_ke_receipts ENABLE ALWAYS TRIGGER ke_v3_cover_fence;
-- The narrowed fence rests on survivor rows and loads staying append-only (0286), so their guards fire in every role.
ALTER TABLE nas_cleanup_ke_survivors ENABLE ALWAYS TRIGGER nas_cleanup_ke_survivors_guard;
ALTER TABLE nas_cleanup_ke_survivor_loads ENABLE ALWAYS TRIGGER nas_cleanup_ke_survivor_loads_guard;

-- Does a live waiver of (class, source) set aside a reason row (reason, source)? Its own source; not_live_served's
-- reason from every source; ke_cover_transfer's ke_receipt from every stitched receipt (its source-0 row).
CREATE FUNCTION ke_v3_sets_aside(class ke_v3_waiver_class, wsource bigint, reason ke_v3_reason, rsource bigint) RETURNS boolean
LANGUAGE sql STABLE AS $$
 SELECT $2 = $4 OR $1::text = 'not_live_served' OR ($1::text = 'ke_cover_transfer' AND $3::text = 'ke_receipt'
  AND EXISTS(SELECT 1 FROM nas_cleanup_ke_receipts x WHERE x.id = $4 AND ke_v3_stitched(x)))
$$;

-- no_live_window (Mooney, Dec 5, RULING-mooney-20261205-no-live-window.md): the evidence of a key with catalog rows
-- whose every stream (catalog, recorded, managed path, collated source) has no keep-20 window row and is absent from
-- the frozen pin's Best-14 load, which must be the served load; NULL otherwise. A stream in the pinned generation
-- without a window row is an anomaly and holds. Every catalog row, collated source clip and path recording must
-- resolve to a stream (u), and so must every managed/acct- key's path (ke_v3_path_identity): one that names no
-- recording, no real date, or an account the resolver can't parse is an unknown stream, not a stream without a window. One unknown among known streams holds too, and so does a key with
-- no resolved stream. The recorded stream may be NULL (a dateless row). The
-- evidence binds the key, the frozen generation, the load and the stream set.
CREATE FUNCTION ke_v3_no_live_window(key text, recorded bigint) RETURNS text LANGUAGE sql STABLE AS $$
 WITH g AS (SELECT ke_v3_frozen_pin() g),
 l AS (SELECT (SELECT b.id FROM nas_cleanup_best14_loads b, g WHERE b.generation = g.g ORDER BY b.id DESC LIMIT 1) id),
 d AS (SELECT * FROM ke_v3_key_days(ARRAY[$1])),
 src AS (SELECT c.id, r.stream_id FROM recording_collation_outputs o CROSS JOIN LATERAL unnest(o.source_clip_ids) i(id)
   LEFT JOIN recording_clips c ON c.id = i.id LEFT JOIN recordings r ON r.id = c.recording_id WHERE o.object_key = $1),
 u AS (SELECT 1 FROM recording_clips c LEFT JOIN recordings r ON r.id = c.recording_id
    WHERE c.bucket = 'stoarama' AND c.object_key = $1 AND r.stream_id IS NULL
   UNION ALL SELECT 1 FROM recording_collation_outputs o JOIN recording_collation_hours h ON h.id = o.collation_hour_id
    LEFT JOIN recordings r ON r.id = h.recording_id WHERE o.object_key = $1 AND r.stream_id IS NULL
   UNION ALL SELECT 1 FROM recording_joined_artifacts a LEFT JOIN recording_joined_stream_days sd ON sd.id = a.stream_day_id
    LEFT JOIN recordings r ON r.id = sd.recording_id WHERE a.object_key = $1 AND r.stream_id IS NULL
   UNION ALL SELECT 1 FROM src WHERE src.id IS NULL OR src.stream_id IS NULL
   UNION ALL SELECT 1 FROM ke_v3_path_identity($1) pi WHERE pi.stream_id IS NULL
   UNION ALL SELECT 1 WHERE starts_with($1, 'managed/acct-') AND NOT EXISTS(SELECT 1 FROM ke_v3_path_identity($1))),
 st AS (SELECT DISTINCT s FROM (SELECT d.stream_id s FROM d UNION ALL SELECT $2
   UNION ALL SELECT pi.stream_id FROM ke_v3_path_identity($1) pi UNION ALL SELECT src.stream_id FROM src) x WHERE s IS NOT NULL)
 SELECT ke_v3_class_sha(jsonb_build_array('no_live_window', $1, g.g, l.id, ARRAY(SELECT s FROM st ORDER BY s)))
 FROM g, l WHERE g.g IS NOT NULL AND l.id IS NOT NULL AND l.id = nas_cleanup_best14_current()
  AND EXISTS(SELECT 1 FROM d) AND EXISTS(SELECT 1 FROM st) AND NOT EXISTS(SELECT 1 FROM u)
  AND NOT EXISTS(SELECT 1 FROM st JOIN nas_media_keep20_effective_windows w ON w.stream_id = st.s)
  AND NOT EXISTS(SELECT 1 FROM st JOIN nas_cleanup_best14_days b ON b.stream_id = st.s AND b.load_id = l.id)
$$;

-- Every waiver each class in classes would write for these members now (record time: a v3_transfer predecessor needs
-- no transfer row yet, the record writes it), one row per waived (key, reason, source) with what it seals:
--  * nas_terminal: each day unit whose evidence passes (0334);
--  * not_live_served: each of its reasons the key has, once per reason, while the freeze names the pinned generation;
--  * owner_keep_prefix: the key's owner_keep_prefix reason, while ke_v3_owner_keep_prefix_ok;
--  * v3_transfer: the key's survivor_reservation reason, when its reservation is ke_v3_predecessor;
--  * twin_ke_receipt: each raw or raw_name_size ke_receipt of that predecessor at custody's key, size and ETag;
--  * retired_plan_ref: the key's plan_manifest and cleanup_item reasons, while ke_v3_retired_plan_set is ok;
--  * ke_cover_transfer: its ke_survivor reason and its stitched ke_receipt reason (one source-0 row each), while
--    ke_v3_cover_set is ok at custody's size and ETag (the record writes every transfer);
--  * no_catalog_identity: no_identity and identity_changed of a key with no identity, zero rows in all three catalog
--    tables and no path hold;
--  * multi_stream_identity: the identity_changed of a key whose catalog tuples name several streams and pass now (the
--    record seals every tuple).
--  * no_live_window: no_window_row, bad_interval, not_keep_everything and identity_changed of a key with catalog rows,
--    while ke_v3_no_live_window: no stream of it has a window row or is in the frozen pin's Best-14 load.
-- Every other reason stays.
CREATE FUNCTION ke_v3_class_candidates(classes ke_v3_waiver_class[], keys text[], streams bigint[], firsts date[], lasts date[],
 sizes bigint[], etags text[], endpoint text)
 RETURNS TABLE (k text, class ke_v3_waiver_class, reason ke_v3_reason, source_id bigint, attempt integer, kind ke_v3_evidence_kind,
  evidence_sha256 text) LANGUAGE sql STABLE AS $$
 WITH m AS MATERIALIZED (SELECT u.*, ke_v3_predecessor(u.k, u.n, u.e, endpoint, u.s, u.f, u.l) p
   FROM unnest(keys, streams, firsts, lasts, sizes, etags) u(k, s, f, l, n, e)),
 cs AS MATERIALIZED (SELECT DISTINCT c::text c FROM unnest(classes) c),
 r AS MATERIALIZED (SELECT DISTINCT x.k, x.reason FROM ke_v3_reasons(keys, streams, firsts, lasts) x),
 g AS MATERIALIZED (SELECT ke_v3_frozen_pin() g)
 SELECT e.k, 'nas_terminal'::ke_v3_waiver_class, 'day_unit'::ke_v3_reason, e.unit_id, e.attempt, e.kind, e.evidence_sha256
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
 UNION ALL
 SELECT r.k, 'retired_plan_ref'::text::ke_v3_waiver_class, r.reason, 0, 0, 'retired_plan_set'::text::ke_v3_evidence_kind, v.sha
  FROM r CROSS JOIN LATERAL ke_v3_retired_plan_set(r.k) v
  WHERE r.reason::text IN ('plan_manifest', 'cleanup_item') AND v.ok AND EXISTS(SELECT 1 FROM cs WHERE cs.c = 'retired_plan_ref')
 UNION ALL
 SELECT r.k, 'ke_cover_transfer'::text::ke_v3_waiver_class, r.reason, 0, 0, 'cover_transfer'::text::ke_v3_evidence_kind, v.sha
  FROM r JOIN m ON m.k = r.k CROSS JOIN LATERAL ke_v3_cover_set(m.k, m.n, m.e) v
  WHERE (r.reason::text = 'ke_survivor' OR (r.reason::text = 'ke_receipt'
    AND EXISTS(SELECT 1 FROM nas_cleanup_ke_receipts x WHERE x.object_key = m.k AND ke_v3_stitched(x))))
   AND v.ok AND EXISTS(SELECT 1 FROM cs WHERE cs.c = 'ke_cover_transfer')
 UNION ALL
 SELECT r.k, 'no_catalog_identity'::text::ke_v3_waiver_class, r.reason, 0, 0, 'zero_catalog_rows'::text::ke_v3_evidence_kind,
   ke_v3_class_sha(jsonb_build_array('no_catalog_identity', m.k, ke_v3_catalog_counts(m.k)))
  FROM r JOIN m ON m.k = r.k
  WHERE r.reason::text IN ('no_identity', 'identity_changed') AND m.s IS NULL AND m.f IS NULL AND m.l IS NULL
   AND ke_v3_catalog_counts(m.k) = ARRAY[0, 0, 0]::bigint[] AND NOT ke_v3_path_hold(m.k)
   AND EXISTS(SELECT 1 FROM cs WHERE cs.c = 'no_catalog_identity')
 UNION ALL
 SELECT r.k, 'multi_stream_identity'::text::ke_v3_waiver_class, r.reason, 0, 0, 'sealed_identity_set'::text::ke_v3_evidence_kind,
   ke_v3_class_sha(jsonb_build_array('multi_stream_identity', m.k, t.t))
  FROM r JOIN m ON m.k = r.k CROSS JOIN LATERAL (SELECT ke_v3_catalog_tuples(m.k) t) t
  WHERE r.reason::text = 'identity_changed' AND m.s IS NOT NULL AND ke_v3_tuples_ok(t.t, m.n)
   AND EXISTS(SELECT 1 FROM cs WHERE cs.c = 'multi_stream_identity')
 UNION ALL
 SELECT r.k, 'no_live_window'::text::ke_v3_waiver_class, r.reason, 0, 0, 'no_live_window_streams'::text::ke_v3_evidence_kind, v.sha
  FROM r JOIN m ON m.k = r.k CROSS JOIN LATERAL (SELECT ke_v3_no_live_window(m.k, m.s) sha) v
  WHERE ke_v3_class_waives('no_live_window'::text::ke_v3_waiver_class, r.reason) AND v.sha IS NOT NULL
   AND EXISTS(SELECT 1 FROM cs WHERE cs.c = 'no_live_window')
$$;

-- The live waivers of these custody keys: each waiver whose class predicate still yields exactly the evidence it
-- sealed, judged on the identity, size and ETag recorded in custody and its receipt's endpoint. A v3_transfer or
-- twin_ke_receipt waiver also needs the custody's transfer row naming that same predecessor; a ke_cover_transfer waiver
-- needs a transfer to this custody for every survivor row (any load) and stitched receipt of the key now; a
-- multi_stream_identity waiver needs its sealed tuple set to equal the catalog's now and to pass now. source_id is the
-- waived row's; not_live_served's waive their reason whatever row it comes from (ke_v3_sets_aside).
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
  WHEN 'retired_plan_ref' THEN EXISTS(SELECT 1 FROM ke_v3_retired_plan_set(w.k) v WHERE v.ok AND v.sha = w.evidence_sha256)
  WHEN 'ke_cover_transfer' THEN EXISTS(SELECT 1 FROM ke_v3_cover_set(w.k, w.n, w.e) v WHERE v.ok AND v.sha = w.evidence_sha256)
   AND NOT EXISTS(SELECT 1 FROM nas_cleanup_ke_survivors s WHERE s.object_key = w.k AND NOT EXISTS(SELECT 1 FROM ke_v3_cover_transfers t
    WHERE t.custody_id = w.custody AND (t.survivor_load_id, t.survivor_output_id, t.survivor_clip_id) = (s.load_id, s.output_id, s.clip_id)))
   AND NOT EXISTS(SELECT 1 FROM nas_cleanup_ke_receipts x WHERE x.object_key = w.k AND ke_v3_stitched(x)
    AND NOT EXISTS(SELECT 1 FROM ke_v3_cover_transfers t WHERE t.custody_id = w.custody AND t.receipt_id = x.id))
  WHEN 'no_catalog_identity' THEN w.s IS NULL AND ke_v3_catalog_counts(w.k) = ARRAY[0, 0, 0]::bigint[] AND NOT ke_v3_path_hold(w.k)
   AND w.evidence_sha256 = ke_v3_class_sha(jsonb_build_array('no_catalog_identity', w.k, ARRAY[0, 0, 0]::bigint[]))
  WHEN 'multi_stream_identity' THEN w.s IS NOT NULL AND ke_v3_tuples_ok(ke_v3_sealed_tuples(w.custody), w.n)
   AND w.evidence_sha256 = ke_v3_class_sha(jsonb_build_array('multi_stream_identity', w.k, ke_v3_sealed_tuples(w.custody)))
   AND w.evidence_sha256 = ke_v3_class_sha(jsonb_build_array('multi_stream_identity', w.k, ke_v3_catalog_tuples(w.k)))
  WHEN 'no_live_window' THEN w.evidence_sha256 = ke_v3_no_live_window(w.k, w.s)
  ELSE false END
$$;

-- Why each key may not leave R2 now: its first unwaived reason (NULL: it may leave). A live waiver sets aside its
-- reason as ke_v3_sets_aside says.
CREATE OR REPLACE FUNCTION ke_v3_refusals(keys text[], streams bigint[], firsts date[], lasts date[]) RETURNS TABLE (k text, why text)
LANGUAGE sql STABLE AS $$
 WITH lw AS MATERIALIZED (SELECT * FROM ke_v3_live_waivers(keys)),
 r AS MATERIALIZED (SELECT x.* FROM ke_v3_reasons(keys, streams, firsts, lasts) x WHERE NOT EXISTS(SELECT 1 FROM lw
   WHERE lw.k = x.k AND lw.reason = x.reason AND ke_v3_sets_aside(lw.class, lw.source_id, x.reason, x.source_id)))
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
   WHERE cw.k = x.k AND cw.reason = x.reason AND ke_v3_sets_aside(cw.class, cw.source_id, x.reason, x.source_id)))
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

-- A transferred reservation is no longer NAS raw cover (B11, N1): V3 holds the key, and its R2 object may be gone. Nor
-- is a clip any of whose survivor rows (any load) left R2 (H2): 0331's fallback (no latest stitched row) is unchanged, and
-- filtering never opens it.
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
  AND NOT EXISTS(SELECT 1 FROM nas_cleanup_ke_survivors c WHERE c.clip_id=clip AND ke_v3_key_left_r2(c.object_key))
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

-- The survivor interlock (0314) also refuses a new R2 reservation on any key that left R2 (a KE V3 retire attempt,
-- resolved or not, or a cover transfer; B11): a key phase 1, 2a or 2b may already have deleted never becomes NAS cover
-- again. Its item and day-unit drainage checks are 0314's, through the extracted nas_cleanup_item_resolved and
-- nas_cleanup_day_unit_drained.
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
   OR (NEW.bucket='stoarama' AND ke_v3_key_left_r2(NEW.location)) THEN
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
  IF EXISTS(SELECT 1 FROM nas_cleanup_items i JOIN nas_cleanup_plans p ON p.id=i.plan_id WHERE NOT nas_cleanup_item_resolved(i,p))
   OR EXISTS(SELECT 1 FROM nas_cleanup_plans p CROSS JOIN LATERAL (
     SELECT count(*) AS n,coalesce(max(i.ordinal),0) AS last FROM nas_cleanup_items i WHERE i.plan_id=p.id) x
     WHERE jsonb_array_length(p.manifest)<>x.n OR x.last<>x.n)
   OR EXISTS(SELECT 1 FROM nas_cleanup_day_plans p CROSS JOIN LATERAL (
     SELECT count(*) AS n,coalesce(max(u.ordinal),0) AS last FROM nas_cleanup_day_units u WHERE u.plan_id=p.id) x
     WHERE p.units<>x.n OR x.last<>x.n)
   OR EXISTS(SELECT 1 FROM nas_cleanup_day_units u WHERE NOT nas_cleanup_day_unit_drained(u)) THEN
   RAISE EXCEPTION 'NAS deletion authority has not reconciled';
  END IF;
 END IF;
 RETURN NEW;
END $$;

-- H2, multi-cover: a clip whose survivor rows (any load) include a key that left R2 has no stitched cover at all (the
-- whole clip fails, never just the transferred row), and source_scope_valid rejects it.
CREATE OR REPLACE FUNCTION nas_cleanup_ke_survivor_covers(clips bigint[])
 RETURNS TABLE(clip_id bigint, output_id bigint, object_key text, size_bytes bigint, etag text, sha256 text)
 LANGUAGE sql
 STABLE
AS $$
 WITH valid AS MATERIALIZED (SELECT * FROM nas_cleanup_ke_source_scope_valid(clips))
 SELECT s.clip_id,s.output_id,s.object_key,s.size_bytes,s.etag,s.sha256
 FROM nas_cleanup_ke_survivors s
 LEFT JOIN nas_cleanup_ke_source_scope n ON n.clip_id=s.clip_id
 LEFT JOIN valid v ON v.clip_id=s.clip_id
 WHERE s.load_id=(SELECT max(id) FROM nas_cleanup_ke_survivor_loads) AND s.clip_id=ANY(clips)
  AND (n.clip_id IS NULL OR v.clip_id IS NOT NULL)
  AND NOT EXISTS(SELECT 1 FROM nas_cleanup_ke_survivors x WHERE x.clip_id=s.clip_id AND ke_v3_key_left_r2(x.object_key))
 ORDER BY s.clip_id,s.object_key
$$

;
CREATE OR REPLACE FUNCTION nas_cleanup_ke_source_scope_valid(clips bigint[])
 RETURNS TABLE(clip_id bigint)
 LANGUAGE sql
 STABLE
AS $$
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
  -- A survivor row of the clip (any load) whose key left R2 for V3 custody (H2).
  SELECT k.clip_id FROM nas_cleanup_ke_survivors k JOIN scoped s ON s.clip_id=k.clip_id WHERE ke_v3_key_left_r2(k.object_key)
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
$$

;

-- §V3 freshness (v3.8.2): a receipt is newer than any V3 mutation of its keys, not merely young. Each receipt seals
-- the stat receipt it was judged under with its members: walker v5's stat refresh, no older than the MD5 walk and
-- within 24 h of the record. A pre-0337 receipt would carry none, and its custody could neither retire (no stat
-- baseline) nor be re-recorded (object_key is unique), so it would stay on R2 with no clearing step. None exists
-- (the run-20261205d PITR mirror has 0 custody and 0 receipt rows); this migration refuses to run if one does, and a
-- real one needs a reviewed rebaseline path first (review K3).
DO $$
BEGIN
 IF EXISTS(SELECT 1 FROM ke_v3_custody) OR EXISTS(SELECT 1 FROM ke_v3_receipts) THEN
  RAISE EXCEPTION 'KE V3 0337: pre-stat custody or receipts exist; they have no clearing step without a reviewed rebaseline'
   USING ERRCODE = '55000';
 END IF;
END $$;
ALTER TABLE ke_v3_receipts
 ADD COLUMN stat_receipt_sha256 text CONSTRAINT ke_v3_receipts_stat_sha CHECK (stat_receipt_sha256 ~ '^[a-f0-9]{64}$' AND stat_receipt_sha256 <> receipt_sha256),
 ADD COLUMN stat_walk_sha256 text CHECK (stat_walk_sha256 ~ '^[a-f0-9]{64}$'),
 ADD COLUMN stat_verified_at timestamptz,
 ADD CONSTRAINT ke_v3_receipts_stat CHECK ((stat_receipt_sha256 IS NULL) = (stat_walk_sha256 IS NULL)
  AND (stat_receipt_sha256 IS NULL) = (stat_verified_at IS NULL) AND stat_verified_at >= verified_at);
CREATE FUNCTION ke_v3_receipt_stat() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
 IF NEW.stat_verified_at IS NULL OR NEW.stat_verified_at < NEW.verified_at
  OR NEW.stat_verified_at NOT BETWEEN clock_timestamp() - interval '24 hours' AND clock_timestamp() + interval '1 minute' THEN
  RAISE EXCEPTION 'V3 receipt needs a stat receipt no older than its MD5 walk and verified within 24 hours of the record';
 END IF;
 RETURN NEW;
END $$;
CREATE TRIGGER ke_v3_receipts_stat BEFORE INSERT ON ke_v3_receipts FOR EACH ROW EXECUTE FUNCTION ke_v3_receipt_stat();
ALTER TABLE ke_v3_receipts ENABLE ALWAYS TRIGGER ke_v3_receipts_stat;

-- An attempt binds both receipts (J5): its gate MD5 receipt is exactly its custody's, and its stat receipt is a
-- stat refresh other than the one custody was recorded under.
ALTER TABLE ke_v3_retire_attempts ADD COLUMN stat_receipt_sha256 text CHECK (stat_receipt_sha256 ~ '^[a-f0-9]{64}$');
CREATE FUNCTION ke_v3_attempt_receipts() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
 IF NEW.stat_receipt_sha256 IS NULL OR NOT EXISTS(SELECT 1 FROM ke_v3_custody c JOIN ke_v3_receipts x ON x.id = c.receipt_id
   WHERE c.id = NEW.custody_id AND x.receipt_sha256 = NEW.gate_receipt_sha256
    AND x.stat_receipt_sha256 IS NOT NULL AND x.stat_receipt_sha256 <> NEW.stat_receipt_sha256) THEN
  RAISE EXCEPTION 'KE V3 retire attempt must bind its custody''s MD5 receipt and a newer stat receipt';
 END IF;
 RETURN NEW;
END $$;
CREATE TRIGGER ke_v3_retire_attempts_receipts BEFORE INSERT ON ke_v3_retire_attempts
 FOR EACH ROW EXECUTE FUNCTION ke_v3_attempt_receipts();
ALTER TABLE ke_v3_retire_attempts ENABLE ALWAYS TRIGGER ke_v3_retire_attempts_receipts;

-- The wire's admission binds both receipts too; otherwise 0333's.
DROP FUNCTION ke_v3_retire_admit(text[], text, text);
CREATE FUNCTION ke_v3_retire_admit(keys text[], run text, gate text, stat text) RETURNS void LANGUAGE plpgsql VOLATILE AS $$
DECLARE bad record;
BEGIN
 SELECT u.k, CASE WHEN c.id IS NULL THEN 'has no V3 custody'
   WHEN NOT EXISTS(SELECT 1 FROM ke_v3_retire_attempts a WHERE a.custody_id = c.id AND a.run_id = run
     AND a.gate_receipt_sha256 = gate AND a.stat_receipt_sha256 = stat)
    THEN 'has no attempt by this run, gate receipt and stat receipt'
   WHEN EXISTS(SELECT 1 FROM ke_v3_retire_absent x JOIN ke_v3_retire_attempts a ON a.id = x.attempt_id WHERE a.custody_id = c.id)
    THEN 'is already retired' END why INTO bad
  FROM unnest(keys) u(k) LEFT JOIN ke_v3_custody c ON c.object_key = u.k
  WHERE c.id IS NULL OR NOT EXISTS(SELECT 1 FROM ke_v3_retire_attempts a WHERE a.custody_id = c.id AND a.run_id = run
     AND a.gate_receipt_sha256 = gate AND a.stat_receipt_sha256 = stat)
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
