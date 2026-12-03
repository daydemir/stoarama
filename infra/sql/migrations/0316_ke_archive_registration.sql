-- Archive-only KE v2 registration. No existing delivery, Best-14, survivor,
-- raw purge or writer-fence admission is widened. This migration is prospective;
-- production application requires separate owner approval.
--
SET LOCAL lock_timeout = '5s';
SET LOCAL statement_timeout = '120s';

-- Owner-approved protection for all KE archive media/proofs, including the
-- incident's unqualified objects. The existing owner-keep admission trigger
-- serializes against pending retirements and refuses the migration on conflict.
INSERT INTO r2_owner_keep_prefixes(bucket,prefix,decision) VALUES
 ('stoarama','joined/ke-no-clock-e5-20261130/','Mooney 2026-12-03: archive-only registration; protect archive media and proof, including incident orphans; no delete eligibility')
 ON CONFLICT (bucket,prefix) DO NOTHING;

CREATE TYPE ke_archive_output_kind AS ENUM ('ke_no_clock_e5_archive');
CREATE TYPE ke_archive_instrument AS ENUM ('droplet-x86-20261202','mac-homebrew-9.0.2_1');

CREATE TABLE ke_archive_instrument_bounds (
 instrument ke_archive_instrument PRIMARY KEY,
 per_join_upper_pct numeric(8,6) NOT NULL,
 skips_joined integer NOT NULL, skips integer NOT NULL,
 controls_joined integer NOT NULL, controls integer NOT NULL,
 instrument_record jsonb NOT NULL,
 UNIQUE(instrument,per_join_upper_pct,skips_joined,skips,controls_joined,controls)
);
INSERT INTO ke_archive_instrument_bounds VALUES ('droplet-x86-20261202',0.081730,90,414,37,47,'{"fingerprint":{"cpu_features_sha256":"e66fd145f4ad4e33886cbd4c745b5cc0ccbd91280c05f53de9b435a700512c85","cpu_model":"DO-Premium-AMD family 23 model 49 stepping 0","e5_sha256":"ab866d373cf6f522920cc30dae7d5a333cedcda4746593c048ebbf10933c6018","e5win_sha256":"a0970a02166e48e179e69a9f7ce17ede1575b73027e411424d394d6e9ac58f99","ffmpeg_sha256":"eab722b24d599876819f89f503cc142b39a096a971d7d7913a0282b0484b9d5e","ffprobe_sha256":"95cda0f6de6e2d0c48cc2afe24e8ef9bcb8b4ffc5897af77158b1a59b303a97a","platform":"Linux-x86_64","python":"3.12.3"},"id":"droplet-x86-20261202","labelled":"testdata/e5-droplet-x86-20261202-labelled.tsv","measurement":"E5 labelled set re-measured 2026-12-02 on ke-stitch-4 with the unchanged runcls harness, every source verified by SHA-256: testdata/e5-droplet-x86-20261202-labelled.tsv","nomination_bound":{"control_cp95_lower_pct":90.2999,"controls":47,"controls_joined":46,"method":"reference: the approved pooled method (join = nomination, PLAN.md 337) measured on this instrument","per_join_upper_pct":0.068673,"skip_cp95_upper_pct":28.8742,"skips":414,"skips_joined":104},"prevalence_source":"approved fleet 95% upper skip prevalence (PLAN.md 337: no per-stream denominator)","prevalence_upper_pct":0.214764,"provenance":"DigitalOcean s-8vcpu-16gb-amd, nyc1, image 255376831 (ubuntu-24-04-x64, created 2026-11-19); FFmpeg N-126239-g88ae625e69-20260821 at /opt/collate/bin (cloud-init); measured on ke-stitch-4","rule_bound":{"control_cp95_lower_pct":66.5873,"controls":47,"controls_joined":37,"method":"this rule (e5.screen: join = nomination; overlap and unknown split, Mooney b2) on all 414 skips and 47 controls","per_join_upper_pct":0.08173,"skip_cp95_upper_pct":25.3403,"skips":414,"skips_joined":90}}'::jsonb);
INSERT INTO ke_archive_instrument_bounds VALUES ('mac-homebrew-9.0.2_1',0.080094,88,414,37,47,'{"fingerprint":{"cpu_features_sha256":"d28a751d6a5736ba9b0459d9dc20d11cbd76d3737d2e6c8eb04a579eec69a6f1","cpu_model":"Apple M1","e5_sha256":"ab866d373cf6f522920cc30dae7d5a333cedcda4746593c048ebbf10933c6018","e5win_sha256":"c4dcd75b0cc37539fc39239803519b320c16566141db1e7bf2f36a1ba5083b6d","ffmpeg_sha256":"768609fb3f463ff9272bebac61478515f19e43c5343b0c60dde2e6230c40013e","ffprobe_sha256":"b8d6a076993f4269f71ed090af524093d38a810d4481b38bc9bc1853d91b4612","platform":"Darwin-arm64","python":"3.15.2"},"id":"mac-homebrew-9.0.2_1","labelled":"testdata/e5-mac-homebrew-9.0.2_1-labelled.tsv","measurement":"E5 labelled set re-measured 2026-12-02/03 on Sunny with unchanged runcls harness, every source verified by SHA-256. Original 461-row run FAIL retained (ctrl-407-001 import race); independent review accepted exactly one binding diagnostic repeat on the same pinned instrument and inputs, 460 good rows unchanged byte-for-byte, completed 461 rows zero errors, identical to measured reference. Completed rows SHA-256 d4f289c29e822c2c4eaf54be01c150aba47c3ed4f9d911e44ada4a9e89527907; original failed rows SHA-256 789ced9e89655eeda8641fb611e3433ec3584985c2863b49491fb6ce33331399; diagnostic receipt SHA-256 59fb38321559e9c13f745d792db41578eb126297993b156f92b56099fddb70ec; testdata/e5-mac-homebrew-9.0.2_1-labelled.tsv","nomination_bound":{"control_cp95_lower_pct":90.2999,"controls":47,"controls_joined":46,"method":"reference: the approved pooled method (join = nomination, PLAN.md 337) measured on this instrument","per_join_upper_pct":0.067476,"skip_cp95_upper_pct":28.3712,"skips":414,"skips_joined":102},"prevalence_source":"approved fleet 95% upper skip prevalence (PLAN.md 337: no per-stream denominator)","prevalence_upper_pct":0.214764,"provenance":"Sunny, Apple M1, Homebrew FFmpeg 9.0.2_1, Python 3.15.2","rule_bound":{"control_cp95_lower_pct":66.5873,"controls":47,"controls_joined":37,"method":"this rule (e5.screen: join = nomination; overlap and unknown split, Mooney b2) on all 414 skips and 47 controls","per_join_upper_pct":0.080094,"skip_cp95_upper_pct":24.8329,"skips":414,"skips_joined":88}}'::jsonb);

-- The Mac measurement is registered as a bound, but no Mac release has passed
-- the separate archive canary. Only the historical reviewed cloud release is
-- admitted; future producer releases require their own reviewed migration.
CREATE TABLE ke_archive_releases (
 release_sha256 text PRIMARY KEY CHECK(release_sha256 ~ '^[0-9a-f]{40}$'),
 instrument ke_archive_instrument NOT NULL REFERENCES ke_archive_instrument_bounds(instrument),
 UNIQUE(release_sha256,instrument)
);
INSERT INTO ke_archive_releases VALUES ('73e5cc3a312b9005598c8c3f4a8c700086b3eb1b','droplet-x86-20261202');

-- Permanent incident denylist, derived from Sunny's immutable incident manifest
-- 93dada4351e59e5f7b58c6da5433e106f108596155a63d3e474101668ab559fe.
-- Journal 7bc999f36024dce62022a05ceb110d178e59ba062abfdf749c7d00c941b30609,
-- readback 3b3ee86e1dabf8c2a3d95e7bf2782af8c0d5b87881008bcaff80a0c8719c8fbb.
-- Both absent and present keys/IDs are permanently ineligible, even on replay.
CREATE TABLE ke_archive_incident_keys (object_key text PRIMARY KEY);
CREATE TABLE ke_archive_incident_clips (clip_id bigint PRIMARY KEY CHECK(clip_id>0));
INSERT INTO ke_archive_incident_keys(object_key) VALUES
 ('joined/ke-no-clock-e5-20261130/objects/0c73e7043de1c1e163cc4e449b5340d0fc505e9162662c4299a814c4407e3bae.mp4'),
 ('joined/ke-no-clock-e5-20261130/objects/1de8584a62d8d4e4c488b6fde479418434fdf42b690a3812219441d12b8f6d37.mp4'),
 ('joined/ke-no-clock-e5-20261130/objects/28f752b270ab640bc6d6888242b596b38b0023657b8799dd2c1c675cc8417774.mp4'),
 ('joined/ke-no-clock-e5-20261130/objects/2e090ab041b85730dba462dde2afd691d80959f7e98b0c360224c10b6fcf2e9b.mp4'),
 ('joined/ke-no-clock-e5-20261130/objects/2f26df41fc6a0973ae3e0472b367af6d801ec1f109cf7f35baa38093899bdeda.mp4'),
 ('joined/ke-no-clock-e5-20261130/objects/3ae7c021e1bcdb41de04aa61368a7f7130409b61099979d2632ea3df670592ea.mp4'),
 ('joined/ke-no-clock-e5-20261130/objects/53b4892f2c9bc358629b24dea15343d84c252148eb89407ef6d5745b504ada7e.mp4'),
 ('joined/ke-no-clock-e5-20261130/objects/8560c8ce1306876d317ac5ed7eed4f7f5bcdfb533612e788f2633b7db2105d12.mp4'),
 ('joined/ke-no-clock-e5-20261130/objects/a18a995cf3c0f8a58c8078a872bf06d2451ad87bc74c3d92203d058deb915c73.mp4'),
 ('joined/ke-no-clock-e5-20261130/objects/b247fc8b6cbba1fc35d17c94a7c0a8d0615e4843fc4c7e9f7eaf189ec142f429.mp4'),
 ('joined/ke-no-clock-e5-20261130/objects/be9f2010bb883c5455e28e4602434200549811f94705f0b9876c6beb6aed5290.mp4'),
 ('joined/ke-no-clock-e5-20261130/objects/e125a9e7a4c492c9780be2817e4180abb6a58cfedd54b7a4234e111018f0a901.mp4'),
 ('joined/ke-no-clock-e5-20261130/objects/ec94bb63091ad0f88abff5b5b079af583b01d98f25683eccd6f1899bdc1c61aa.mp4'),
 ('joined/ke-no-clock-e5-20261130/objects/fc653c2a532d9fa484c1bfe9dc9fe3f586c7ebf499ff15006e077754f68b68f1.mp4'),
 ('joined/ke-no-clock-e5-20261130/objects/fe8d9e7342cbf66380951a70bcf0a2a44210e28f8a11b1bd1a0714c02e29aa5b.mp4'),
 ('joined/ke-no-clock-e5-20261130/proofs/0c73e7043de1c1e163cc4e449b5340d0fc505e9162662c4299a814c4407e3bae.json'),
 ('joined/ke-no-clock-e5-20261130/proofs/1de8584a62d8d4e4c488b6fde479418434fdf42b690a3812219441d12b8f6d37.json'),
 ('joined/ke-no-clock-e5-20261130/proofs/28f752b270ab640bc6d6888242b596b38b0023657b8799dd2c1c675cc8417774.json'),
 ('joined/ke-no-clock-e5-20261130/proofs/2e090ab041b85730dba462dde2afd691d80959f7e98b0c360224c10b6fcf2e9b.json'),
 ('joined/ke-no-clock-e5-20261130/proofs/2f26df41fc6a0973ae3e0472b367af6d801ec1f109cf7f35baa38093899bdeda.json'),
 ('joined/ke-no-clock-e5-20261130/proofs/3ae7c021e1bcdb41de04aa61368a7f7130409b61099979d2632ea3df670592ea.json'),
 ('joined/ke-no-clock-e5-20261130/proofs/53b4892f2c9bc358629b24dea15343d84c252148eb89407ef6d5745b504ada7e.json'),
 ('joined/ke-no-clock-e5-20261130/proofs/8560c8ce1306876d317ac5ed7eed4f7f5bcdfb533612e788f2633b7db2105d12.json'),
 ('joined/ke-no-clock-e5-20261130/proofs/a18a995cf3c0f8a58c8078a872bf06d2451ad87bc74c3d92203d058deb915c73.json'),
 ('joined/ke-no-clock-e5-20261130/proofs/b247fc8b6cbba1fc35d17c94a7c0a8d0615e4843fc4c7e9f7eaf189ec142f429.json'),
 ('joined/ke-no-clock-e5-20261130/proofs/be9f2010bb883c5455e28e4602434200549811f94705f0b9876c6beb6aed5290.json'),
 ('joined/ke-no-clock-e5-20261130/proofs/e125a9e7a4c492c9780be2817e4180abb6a58cfedd54b7a4234e111018f0a901.json'),
 ('joined/ke-no-clock-e5-20261130/proofs/ec94bb63091ad0f88abff5b5b079af583b01d98f25683eccd6f1899bdc1c61aa.json'),
 ('joined/ke-no-clock-e5-20261130/proofs/fc653c2a532d9fa484c1bfe9dc9fe3f586c7ebf499ff15006e077754f68b68f1.json'),
 ('joined/ke-no-clock-e5-20261130/proofs/fe8d9e7342cbf66380951a70bcf0a2a44210e28f8a11b1bd1a0714c02e29aa5b.json');
INSERT INTO ke_archive_incident_clips(clip_id) VALUES
 (725599),
 (725626),
 (725653),
 (725684),
 (725711),
 (725743),
 (725774),
 (725817),
 (725848),
 (725873),
 (725903),
 (725939),
 (725966),
 (725997),
 (726026),
 (726057),
 (726090),
 (726119),
 (726162),
 (726190),
 (726218),
 (726246),
 (726276),
 (726308),
 (726338),
 (726370),
 (726398),
 (726432),
 (726459),
 (726498),
 (726528),
 (726561),
 (726584),
 (726614),
 (726641),
 (726673),
 (726703),
 (726733),
 (726765),
 (726791),
 (726835),
 (726862),
 (726889),
 (726920),
 (726944),
 (726983),
 (727007),
 (727038),
 (727068),
 (727100),
 (727132),
 (727170),
 (727200),
 (727235),
 (727256),
 (727285),
 (727327),
 (727359),
 (727387),
 (727416),
 (757119),
 (757150),
 (757182),
 (757213),
 (835315),
 (835340),
 (835368),
 (835392),
 (835421),
 (835449),
 (835473),
 (835505),
 (835535),
 (835557),
 (835584),
 (835611),
 (835636),
 (835660),
 (835716),
 (835747),
 (835772),
 (835798),
 (835829),
 (835854),
 (835885),
 (835911),
 (835939),
 (838605),
 (838628),
 (838658),
 (838687),
 (838713),
 (838746),
 (838773),
 (838801),
 (838911),
 (838939);

CREATE FUNCTION guard_ke_archive_immutable() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
 RAISE EXCEPTION 'KE archive evidence and policy are immutable' USING ERRCODE='55000';
END $$;

DO $$ DECLARE t text; BEGIN
 FOREACH t IN ARRAY ARRAY['ke_archive_instrument_bounds','ke_archive_releases','ke_archive_incident_keys','ke_archive_incident_clips'] LOOP
  EXECUTE format('CREATE TRIGGER ke_archive_fixed_policy BEFORE INSERT OR UPDATE OR DELETE ON %I FOR EACH ROW EXECUTE FUNCTION guard_ke_archive_immutable()',t);
  EXECUTE format('ALTER TABLE %I ENABLE ALWAYS TRIGGER ke_archive_fixed_policy',t);
  EXECUTE format('CREATE TRIGGER ke_archive_no_truncate BEFORE TRUNCATE ON %I FOR EACH STATEMENT EXECUTE FUNCTION guard_ke_archive_immutable()',t);
  EXECUTE format('ALTER TABLE %I ENABLE ALWAYS TRIGGER ke_archive_no_truncate',t);
 END LOOP;
END $$;

CREATE TABLE ke_archive_batches (
 id bigserial PRIMARY KEY,
 bundle_sha256 text UNIQUE NOT NULL CHECK(bundle_sha256 ~ '^[0-9a-f]{64}$'),
 bundle_bytes bytea NOT NULL CHECK(octet_length(bundle_bytes)>0 AND octet_length(bundle_bytes)<=67108864),
 recording_id bigint NOT NULL REFERENCES recordings(id) ON DELETE RESTRICT,
 local_date date NOT NULL,
 bucket text NOT NULL CHECK(bucket='stoarama'),
 endpoint_sha256 text NOT NULL CHECK(endpoint_sha256 ~ '^[0-9a-f]{64}$'),
 index_sha256 text NOT NULL CHECK(index_sha256 ~ '^[0-9a-f]{64}$'),
 journal_sha256 text NOT NULL CHECK(journal_sha256 ~ '^[0-9a-f]{64}$'),
 review_ref text NOT NULL CHECK(btrim(review_ref)<>'' AND octet_length(review_ref)<=1024),
 fence_activated_at timestamptz NOT NULL,
 fence_drain_not_before timestamptz NOT NULL CHECK(fence_drain_not_before>=fence_activated_at),
 unit_count integer NOT NULL CHECK(unit_count BETWEEN 1 AND 64),
 part_count integer NOT NULL CHECK(part_count BETWEEN 1 AND 2048),
 source_count integer NOT NULL CHECK(source_count BETWEEN 1 AND 4096),
 covered_count integer NOT NULL CHECK(covered_count>0 AND covered_count<=source_count),
 media_bytes bigint NOT NULL CHECK(media_bytes>0),
 proof_bytes bigint NOT NULL CHECK(proof_bytes BETWEEN 1 AND 67108864),
 covered_raw_bytes bigint NOT NULL CHECK(covered_raw_bytes>0),
 registered_at timestamptz NOT NULL DEFAULT clock_timestamp(),
 CHECK(encode(sha256(bundle_bytes),'hex')=bundle_sha256),
 CHECK(recording_id IN (328,337,349,352,355,401,407,408,410,411,418,428,431,432,434))
);

CREATE TABLE ke_archive_units (
 id bigserial PRIMARY KEY,
 batch_id bigint NOT NULL REFERENCES ke_archive_batches(id) ON DELETE RESTRICT,
 producer_unit_id text UNIQUE NOT NULL CHECK(btrim(producer_unit_id)<>'' AND octet_length(producer_unit_id)<=160),
 recording_id bigint NOT NULL REFERENCES recordings(id) ON DELETE RESTRICT,
 stream_id bigint NOT NULL REFERENCES streams(id) ON DELETE RESTRICT,
 timezone text NOT NULL CHECK(timezone<>''),
 local_hour text NOT NULL CHECK(local_hour ~ '^[0-9]{4}-[0-9]{2}-[0-9]{2}T[0-9]{2}[+-][0-9]{4}$'),
 release_sha256 text NOT NULL,
 instrument ke_archive_instrument NOT NULL,
 receipt_sha256 text NOT NULL CHECK(receipt_sha256 ~ '^[0-9a-f]{64}$'),
 receipt_bytes bytea NOT NULL CHECK(octet_length(receipt_bytes)>0 AND octet_length(receipt_bytes)<=4194304),
 source_count integer NOT NULL CHECK(source_count>1),
 part_count integer NOT NULL CHECK(part_count>0),
 covered_count integer NOT NULL CHECK(covered_count>1 AND covered_count<=source_count),
 input_bytes bigint NOT NULL CHECK(input_bytes>0),
 media_bytes bigint NOT NULL CHECK(media_bytes>0),
 proof_bytes bigint NOT NULL CHECK(proof_bytes>0),
 covered_raw_bytes bigint NOT NULL CHECK(covered_raw_bytes>0 AND covered_raw_bytes<=input_bytes),
 start_us bigint NOT NULL CHECK(start_us>0), end_us bigint NOT NULL CHECK(end_us>start_us),
 FOREIGN KEY(release_sha256,instrument) REFERENCES ke_archive_releases(release_sha256,instrument),
 CHECK(encode(sha256(receipt_bytes),'hex')=receipt_sha256)
);

CREATE TABLE ke_archive_parts (
 id bigserial PRIMARY KEY,
 unit_id bigint NOT NULL REFERENCES ke_archive_units(id) ON DELETE RESTRICT,
 ordinal integer NOT NULL CHECK(ordinal>0),
 kind ke_archive_output_kind NOT NULL DEFAULT 'ke_no_clock_e5_archive',
 bucket text NOT NULL CHECK(bucket='stoarama'),
 object_key text NOT NULL UNIQUE,
 size_bytes bigint NOT NULL CHECK(size_bytes>0 AND size_bytes<=5363466240),
 sha256 text NOT NULL CHECK(sha256 ~ '^[0-9a-f]{64}$'),
 etag text NOT NULL CHECK(etag ~ '^[0-9a-f]{32}$'),
 checksum_sha256 text NOT NULL,
 proof_key text NOT NULL UNIQUE,
 proof_size_bytes bigint NOT NULL CHECK(proof_size_bytes>0 AND proof_size_bytes<=4194304),
 proof_sha256 text NOT NULL CHECK(proof_sha256 ~ '^[0-9a-f]{64}$'),
 proof_etag text NOT NULL CHECK(proof_etag ~ '^[0-9a-f]{32}$'),
 proof_checksum_sha256 text NOT NULL,
 proof_bytes bytea NOT NULL,
 release_sha256 text NOT NULL,
 instrument ke_archive_instrument NOT NULL,
 per_join_upper_pct numeric(8,6) NOT NULL,
 skips_joined integer NOT NULL, skips integer NOT NULL,
 controls_joined integer NOT NULL, controls integer NOT NULL,
 verification jsonb NOT NULL,
 member_count integer NOT NULL CHECK(member_count>=2),
 start_us bigint NOT NULL CHECK(start_us>0), end_us bigint NOT NULL CHECK(end_us>start_us),
 verified_at timestamptz NOT NULL DEFAULT clock_timestamp(),
 UNIQUE(unit_id,ordinal),
 FOREIGN KEY(release_sha256,instrument) REFERENCES ke_archive_releases(release_sha256,instrument),
 FOREIGN KEY(instrument,per_join_upper_pct,skips_joined,skips,controls_joined,controls)
 REFERENCES ke_archive_instrument_bounds(instrument,per_join_upper_pct,skips_joined,skips,controls_joined,controls),
 CHECK(object_key='joined/ke-no-clock-e5-20261130/objects/'||sha256||'.mp4'),
 CHECK(proof_key='joined/ke-no-clock-e5-20261130/proofs/'||sha256||'.json'),
 CHECK(checksum_sha256=encode(decode(sha256,'hex'),'base64')),
 CHECK(proof_checksum_sha256=encode(decode(proof_sha256,'hex'),'base64')),
 CHECK(octet_length(proof_bytes)=proof_size_bytes AND encode(sha256(proof_bytes),'hex')=proof_sha256),
 CHECK(coalesce(verification->'ok'='true'::jsonb AND verification->'payload_chain_matches'='true'::jsonb
   AND verification->'timing_matches'='true'::jsonb AND verification->'full_decode_ok'='true'::jsonb
   AND verification->'problems'='[]'::jsonb,false))
);

-- Complete ordered receipt partition. NULL part_ordinal/part_member_ordinal
-- represent unclaimed raw singletons; they are not archive coverage.
CREATE TABLE ke_archive_unit_sources (
 unit_id bigint NOT NULL REFERENCES ke_archive_units(id) ON DELETE RESTRICT,
 ordinal integer NOT NULL CHECK(ordinal>0),
 clip_id bigint NOT NULL UNIQUE REFERENCES recording_clips(id) ON DELETE RESTRICT,
 part_ordinal integer,
 part_member_ordinal integer,
 bucket text NOT NULL CHECK(bucket='stoarama'),
 object_key text NOT NULL CHECK(btrim(object_key)<>'' AND octet_length(object_key)<=1024 AND object_key NOT LIKE 'joined/%'),
 size_bytes bigint NOT NULL CHECK(size_bytes>0),
 sha256 text NOT NULL CHECK(sha256 ~ '^[0-9a-f]{64}$'),
 etag text NOT NULL CHECK(btrim(etag)<>'' AND octet_length(etag)<=128),
 start_us bigint NOT NULL CHECK(start_us>0), end_us bigint NOT NULL CHECK(end_us>start_us),
 recording_job_id bigint, capture_sequence bigint, capture_attempt text NOT NULL, lease_sha256 text NOT NULL,
 audio_present boolean NOT NULL, nominal_s double precision NOT NULL,
 PRIMARY KEY(unit_id,ordinal),
 UNIQUE(unit_id,part_ordinal,part_member_ordinal),
 FOREIGN KEY(unit_id,part_ordinal) REFERENCES ke_archive_parts(unit_id,ordinal) ON DELETE RESTRICT,
 CHECK((part_ordinal IS NULL AND part_member_ordinal IS NULL) OR
       (part_ordinal IS NOT NULL AND part_member_ordinal IS NOT NULL AND part_ordinal>0 AND part_member_ordinal>0))
);

-- The active writer fence remains unchanged: this registry creates no R2
-- object, no collation row, and no writer intent. It only accepts evidence for
-- this exact fenced bucket/endpoint, with the real immutable owner-prefix row.
-- Reuse the catalog stability barrier that existing inverse protection uses
-- (0212). Shared epoch prevents changes to adjacency, duplicate identities and
-- output membership/intervals while we check and insert. The existing cleanup
-- admission lock is shared, not exclusive. Every potentially blocking lock
-- after the epoch is NOWAIT or bounded at 100ms; no retry holding broad locks.
CREATE FUNCTION ke_archive_lock_catalog(p_bucket text,p_endpoint text,p_activated timestamptz,p_drain timestamptz) RETURNS void
LANGUAGE plpgsql AS $$
BEGIN
 IF current_setting('transaction_isolation')<>'read committed' THEN
  RAISE EXCEPTION 'KE archive registration requires READ COMMITTED';
 END IF;
 PERFORM set_config('lock_timeout','100ms',true);
 PERFORM 1 FROM r2_inverse_ke_epoch FOR SHARE NOWAIT;
 IF NOT FOUND THEN RAISE EXCEPTION 'KE archive requires the catalog epoch'; END IF;
 IF NOT pg_try_advisory_xact_lock_shared(7343226011101) THEN
  RAISE EXCEPTION 'KE archive cleanup/reference admission is busy';
 END IF;
 PERFORM 1 FROM r2_retirement_writer_fences f
  WHERE f.bucket=p_bucket AND f.endpoint_sha256=p_endpoint AND f.activated_at=p_activated
   AND f.drain_not_before=p_drain FOR SHARE NOWAIT;
 IF NOT FOUND THEN RAISE EXCEPTION 'KE archive exact active R2 fence generation changed'; END IF;
END $$;

CREATE FUNCTION guard_ke_archive_batch_insert() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
 PERFORM ke_archive_lock_catalog(NEW.bucket,NEW.endpoint_sha256,NEW.fence_activated_at,NEW.fence_drain_not_before);
 IF NOT EXISTS(SELECT 1 FROM r2_owner_keep_prefixes k WHERE k.bucket=NEW.bucket AND k.prefix='joined/ke-no-clock-e5-20261130/') THEN
  RAISE EXCEPTION 'KE archive owner-prefix protection is missing';
 END IF;
 IF NOT EXISTS(SELECT 1 FROM recordings r JOIN nas_media_keep20_windows w ON w.stream_id=r.stream_id
    WHERE r.id=NEW.recording_id AND r.account_id=47 AND w.keep_everything
    AND NOT EXISTS(SELECT 1 FROM nas_cleanup_frozen_streams f WHERE f.stream_id=r.stream_id)) THEN
  RAISE EXCEPTION 'KE archive recording is not account 47 Keep Everything';
 END IF;
 RETURN NEW;
END $$;

CREATE FUNCTION guard_ke_archive_unit_insert() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
 IF NEW.producer_unit_id IN ('428-2026-08-21T13+0200-725599','431-2026-08-22T17+0200-757119',
     '431-2026-08-27T10+0200-835287','431-2026-08-27T12+0200-838575') THEN
  RAISE EXCEPTION 'KE archive permanent incident unit exclusion';
 END IF;
 IF NOT EXISTS(SELECT 1 FROM ke_archive_batches b JOIN recordings r ON r.id=b.recording_id
   JOIN nas_media_keep20_windows w ON w.stream_id=r.stream_id
   WHERE b.id=NEW.batch_id AND b.xmin=pg_current_xact_id()::xid
     AND b.recording_id=NEW.recording_id AND r.account_id=47 AND r.stream_id=NEW.stream_id
     AND r.cron_timezone=NEW.timezone AND w.keep_everything
     AND NOT EXISTS(SELECT 1 FROM nas_cleanup_frozen_streams f WHERE f.stream_id=r.stream_id)
     AND to_char(b.local_date,'YYYY-MM-DD')=left(NEW.local_hour,10)
     AND (to_timestamp(NEW.start_us::double precision/1000000) AT TIME ZONE NEW.timezone)::date=b.local_date) THEN
  RAISE EXCEPTION 'KE archive unit must belong to a new exact recording-day batch';
 END IF;
 RETURN NEW;
END $$;

CREATE FUNCTION guard_ke_archive_part_insert() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
 IF NOT EXISTS(SELECT 1 FROM ke_archive_units u WHERE u.id=NEW.unit_id AND u.xmin=pg_current_xact_id()::xid
   AND u.release_sha256=NEW.release_sha256 AND u.instrument=NEW.instrument) THEN
  RAISE EXCEPTION 'KE archive part must belong to a new exact unit';
 END IF;
 IF EXISTS(SELECT 1 FROM ke_archive_incident_keys k WHERE k.object_key IN (NEW.object_key,NEW.proof_key)) THEN
  RAISE EXCEPTION 'KE archive permanent incident key exclusion';
 END IF;
 IF NOT EXISTS(SELECT 1 FROM r2_owner_keep_prefixes k WHERE k.bucket=NEW.bucket AND k.prefix='joined/ke-no-clock-e5-20261130/') THEN
  RAISE EXCEPTION 'KE archive owner-prefix protection is missing';
 END IF;
 IF collation_v2_recovery_retirement_pending(NEW.object_key) OR collation_v2_recovery_retirement_pending(NEW.proof_key)
    OR EXISTS(SELECT 1 FROM r2_object_retirements r WHERE r.bucket=NEW.bucket AND r.object_key IN (NEW.object_key,NEW.proof_key))
    OR EXISTS(SELECT 1 FROM recording_collation_outputs o WHERE o.object_key IN (NEW.object_key,NEW.proof_key)) THEN
  RAISE EXCEPTION 'KE archive key already retired, reserved, or used by collation';
 END IF;
 RETURN NEW;
END $$;

CREATE FUNCTION guard_ke_archive_source_insert() RETURNS trigger LANGUAGE plpgsql AS $$
DECLARE u ke_archive_units%ROWTYPE;
BEGIN
 SELECT * INTO u FROM ke_archive_units x WHERE x.id=NEW.unit_id AND x.xmin=pg_current_xact_id()::xid;
 IF NOT FOUND THEN RAISE EXCEPTION 'KE archive source must belong to a new exact unit'; END IF;
 IF EXISTS(SELECT 1 FROM ke_archive_incident_clips d WHERE d.clip_id=NEW.clip_id) THEN
  RAISE EXCEPTION 'KE archive permanent incident source exclusion';
 END IF;
 -- Lock the exact source row; registration does not weaken its existing KE
 -- policy or create a survivor. Source rows are locked in ID order by the CLI.
 PERFORM 1 FROM recording_clips c JOIN recordings r ON r.id=c.recording_id
  JOIN nas_media_keep20_windows w ON w.stream_id=r.stream_id
  WHERE c.id=NEW.clip_id AND c.recording_id=u.recording_id AND r.account_id=47 AND w.keep_everything
   AND c.purged_at IS NULL AND c.bucket=NEW.bucket AND c.object_key=NEW.object_key
   AND encode(sha256(convert_to(rtrim(c.endpoint,'/'),'UTF8')),'hex')=(SELECT b.endpoint_sha256 FROM ke_archive_batches b WHERE b.id=u.batch_id)
   AND c.size_bytes=NEW.size_bytes AND c.sha256=NEW.sha256 AND trim(both '"' from c.etag)=NEW.etag
   AND (extract(epoch from c.clip_start_at)*1000000)::bigint=NEW.start_us
   AND (extract(epoch from c.clip_end_at)*1000000)::bigint=NEW.end_us
   AND c.recording_job_id IS NOT DISTINCT FROM NEW.recording_job_id
   AND c.capture_sequence IS NOT DISTINCT FROM NEW.capture_sequence
   AND coalesce(c.capture_attempt_id::text,'')=NEW.capture_attempt
   AND coalesce(encode(sha256(convert_to(c.capture_lease_token::text,'UTF8')),'hex'),'')=NEW.lease_sha256
   AND c.audio_present=NEW.audio_present AND coalesce(r.clip_duration_sec,0)::double precision=NEW.nominal_s
  FOR SHARE OF c NOWAIT;
 IF NOT FOUND THEN RAISE EXCEPTION 'KE archive source identity or KE protection changed'; END IF;
 IF nas_cleanup_reference_fenced(NEW.clip_id)
  OR EXISTS(SELECT 1 FROM nas_cleanup_frozen_streams f WHERE f.stream_id=u.stream_id)
  OR collation_v2_recovery_retirement_pending(NEW.object_key)
  OR EXISTS(SELECT 1 FROM r2_object_retirements r WHERE (r.kind='raw' AND r.source_id=NEW.clip_id)
     OR (r.bucket=NEW.bucket AND r.object_key=NEW.object_key))
  OR EXISTS(SELECT 1 FROM recording_collation_outputs o JOIN recording_collation_hours h ON h.id=o.collation_hour_id
     WHERE h.recording_id=u.recording_id AND (NEW.clip_id=ANY(o.source_clip_ids)
      OR ((extract(epoch from o.start_at)*1000000)::bigint<NEW.end_us
          AND (extract(epoch from o.end_at)*1000000)::bigint>NEW.start_us))) THEN
  RAISE EXCEPTION 'KE archive source is retired/reserved or already covered by collation';
 END IF;
 RETURN NEW;
END $$;

CREATE TRIGGER ke_archive_batch_insert BEFORE INSERT ON ke_archive_batches FOR EACH ROW EXECUTE FUNCTION guard_ke_archive_batch_insert();
CREATE TRIGGER ke_archive_unit_insert BEFORE INSERT ON ke_archive_units FOR EACH ROW EXECUTE FUNCTION guard_ke_archive_unit_insert();
CREATE TRIGGER ke_archive_part_insert BEFORE INSERT ON ke_archive_parts FOR EACH ROW EXECUTE FUNCTION guard_ke_archive_part_insert();
CREATE TRIGGER ke_archive_source_insert BEFORE INSERT ON ke_archive_unit_sources FOR EACH ROW EXECUTE FUNCTION guard_ke_archive_source_insert();
ALTER TABLE ke_archive_batches ENABLE ALWAYS TRIGGER ke_archive_batch_insert;
ALTER TABLE ke_archive_units ENABLE ALWAYS TRIGGER ke_archive_unit_insert;
ALTER TABLE ke_archive_parts ENABLE ALWAYS TRIGGER ke_archive_part_insert;
ALTER TABLE ke_archive_unit_sources ENABLE ALWAYS TRIGGER ke_archive_source_insert;

-- A batch cannot commit until its full receipt and part/source partition is
-- present. Children may only be inserted with their parent in this transaction,
-- so no later transaction can append coverage to a settled receipt.
CREATE FUNCTION guard_ke_archive_batch_complete() RETURNS trigger LANGUAGE plpgsql AS $$
DECLARE b jsonb; receipt jsonb; part jsonb; proof jsonb; clip jsonb;
 ur ke_archive_units%ROWTYPE; pr ke_archive_parts%ROWTYPE; sr ke_archive_unit_sources%ROWTYPE;
BEGIN
 b:=convert_from(NEW.bundle_bytes,'UTF8')::jsonb;
 IF NOT coalesce(b @> jsonb_build_object('schema','stoarama.ke-archive.registration-bundle.v1',
   'recording_id',NEW.recording_id,'local_date',to_char(NEW.local_date,'YYYY-MM-DD'),'bucket',NEW.bucket,
   'endpoint_sha256',NEW.endpoint_sha256,'index_sha256',NEW.index_sha256,'journal_sha256',NEW.journal_sha256),false)
   OR jsonb_array_length(b->'units') IS DISTINCT FROM NEW.unit_count THEN
  RAISE EXCEPTION 'KE archive batch bytes do not bind exact scope';
 END IF;
 FOR ur IN SELECT * FROM ke_archive_units WHERE batch_id=NEW.id LOOP
  receipt:=convert_from(ur.receipt_bytes,'UTF8')::jsonb;
  IF (SELECT count(*) FROM jsonb_array_elements(b->'units') e WHERE
      e->'index'->>'unit_id'=ur.producer_unit_id AND e->>'receipt_sha256'=ur.receipt_sha256
      AND decode(e->>'receipt','base64')=ur.receipt_bytes)<>1
   OR NOT coalesce(receipt @> jsonb_build_object('schema','stoarama.ke-archive.unit-receipt.v1','status','staged',
     'release',ur.release_sha256,'staged_bytes',ur.media_bytes,'unit',jsonb_build_object(
     'unit_id',ur.producer_unit_id,'recording_id',ur.recording_id,'stream_id',ur.stream_id,'timezone',ur.timezone,
     'local_hour',ur.local_hour,'input_bytes',ur.input_bytes)),false)
   OR receipt->'instrument' IS DISTINCT FROM (SELECT instrument_record FROM ke_archive_instrument_bounds WHERE instrument=ur.instrument)
   OR jsonb_array_length(receipt->'unit'->'clips') IS DISTINCT FROM ur.source_count
   OR jsonb_array_length(receipt->'parts') IS DISTINCT FROM ur.part_count
   OR receipt->'singletons' IS DISTINCT FROM (SELECT coalesce(jsonb_agg(s.clip_id ORDER BY s.ordinal),'[]'::jsonb)
       FROM ke_archive_unit_sources s WHERE s.unit_id=ur.id AND s.part_ordinal IS NULL)
  THEN RAISE EXCEPTION 'KE archive exact settled receipt binding differs'; END IF;
  FOR sr IN SELECT * FROM ke_archive_unit_sources WHERE unit_id=ur.id LOOP
   clip:=receipt->'unit'->'clips'->(sr.ordinal-1);
   IF NOT coalesce(clip @> jsonb_build_object('clip_id',sr.clip_id,'recording_id',ur.recording_id,
     'object_key',sr.object_key,'size_bytes',sr.size_bytes,'sha256',sr.sha256,'etag',sr.etag,
     'start_us',sr.start_us,'end_us',sr.end_us,'recording_job_id',sr.recording_job_id,
     'capture_sequence',sr.capture_sequence,'attempt',sr.capture_attempt,'lease',sr.lease_sha256,
     'audio_present',sr.audio_present,'nominal_s',sr.nominal_s,'unpurged',true,'retired',false),false)
   THEN RAISE EXCEPTION 'KE archive source differs from retained receipt'; END IF;
  END LOOP;
  FOR pr IN SELECT * FROM ke_archive_parts WHERE unit_id=ur.id LOOP
   part:=receipt->'parts'->(pr.ordinal-1);
   proof:=convert_from(pr.proof_bytes,'UTF8')::jsonb;
   IF NOT coalesce(part @> jsonb_build_object('built',true,'object',jsonb_build_object(
     'key',pr.object_key,'size_bytes',pr.size_bytes,'sha256',pr.sha256,'etag',pr.etag,'checksum_sha256',pr.checksum_sha256),
     'proof',jsonb_build_object('key',pr.proof_key,'size_bytes',pr.proof_size_bytes,'sha256',pr.proof_sha256,
     'etag',pr.proof_etag,'checksum_sha256',pr.proof_checksum_sha256)),false)
   OR part->'verify' IS DISTINCT FROM pr.verification
   OR part->'members' IS DISTINCT FROM (SELECT jsonb_agg(s.clip_id ORDER BY s.part_member_ordinal)
      FROM ke_archive_unit_sources s WHERE s.unit_id=ur.id AND s.part_ordinal=pr.ordinal)
   OR NOT coalesce(proof @> jsonb_build_object('schema','stoarama.ke-no-clock.proof.v2','unit_id',ur.producer_unit_id,
     'recording_id',ur.recording_id,'stream_id',ur.stream_id,'timezone',ur.timezone,'local_hour',ur.local_hour,
     'release',ur.release_sha256,'object',jsonb_build_object('bucket',pr.bucket,'key',pr.object_key,'size_bytes',pr.size_bytes,
     'sha256',pr.sha256,'md5_etag',pr.etag,'checksum_sha256_b64',pr.checksum_sha256)),false)
   OR proof->'join_authority'->'instrument' IS DISTINCT FROM receipt->'instrument'
   OR proof->'tools' IS DISTINCT FROM receipt->'tools' OR proof->'verify' IS DISTINCT FROM pr.verification
   OR jsonb_array_length(proof->'lineage') IS DISTINCT FROM pr.member_count
   OR EXISTS(SELECT 1 FROM ke_archive_unit_sources x WHERE x.unit_id=ur.id AND x.part_ordinal=pr.ordinal
      AND NOT coalesce((proof->'lineage'->(x.part_member_ordinal-1)) @> jsonb_build_object(
      'ordinal',x.part_member_ordinal,'clip_id',x.clip_id,'original_key',x.object_key,'original_size_bytes',x.size_bytes,
      'original_sha256',x.sha256,'original_etag_md5',x.etag,'part_key',pr.object_key,'part_sha256',pr.sha256,
      'start_utc',receipt->'unit'->'clips'->(x.ordinal-1)->'start_utc','end_utc',receipt->'unit'->'clips'->(x.ordinal-1)->'end_utc'),false))
   THEN RAISE EXCEPTION 'KE archive part or proof differs from retained exact receipt'; END IF;
  END LOOP;
 END LOOP;
 IF NOT EXISTS(SELECT 1 FROM ke_archive_units u WHERE u.batch_id=NEW.id)
 OR (SELECT count(*) FROM ke_archive_units u WHERE u.batch_id=NEW.id)<>NEW.unit_count
 OR (SELECT sum(u.part_count) FROM ke_archive_units u WHERE u.batch_id=NEW.id)<>NEW.part_count
 OR (SELECT sum(u.source_count) FROM ke_archive_units u WHERE u.batch_id=NEW.id)<>NEW.source_count
 OR (SELECT sum(u.covered_count) FROM ke_archive_units u WHERE u.batch_id=NEW.id)<>NEW.covered_count
 OR (SELECT sum(u.media_bytes) FROM ke_archive_units u WHERE u.batch_id=NEW.id)<>NEW.media_bytes
 OR (SELECT sum(u.proof_bytes) FROM ke_archive_units u WHERE u.batch_id=NEW.id)<>NEW.proof_bytes
 OR (SELECT sum(u.covered_raw_bytes) FROM ke_archive_units u WHERE u.batch_id=NEW.id)<>NEW.covered_raw_bytes
 OR EXISTS(SELECT 1 FROM ke_archive_units u WHERE u.batch_id=NEW.id AND (
   (SELECT count(*) FROM ke_archive_parts p WHERE p.unit_id=u.id)<>u.part_count
   OR (SELECT count(*) FROM ke_archive_unit_sources s WHERE s.unit_id=u.id)<>u.source_count
   OR (SELECT max(s.ordinal) FROM ke_archive_unit_sources s WHERE s.unit_id=u.id)<>u.source_count
   OR (SELECT max(p.ordinal) FROM ke_archive_parts p WHERE p.unit_id=u.id)<>u.part_count
   OR (SELECT count(*) FROM ke_archive_unit_sources s WHERE s.unit_id=u.id AND s.part_ordinal IS NOT NULL)<>u.covered_count
   OR (SELECT coalesce(sum(p.size_bytes),0) FROM ke_archive_parts p WHERE p.unit_id=u.id)<>u.media_bytes
   OR (SELECT coalesce(sum(p.proof_size_bytes),0) FROM ke_archive_parts p WHERE p.unit_id=u.id)<>u.proof_bytes
   OR (SELECT coalesce(sum(s.size_bytes),0) FROM ke_archive_unit_sources s WHERE s.unit_id=u.id)<>u.input_bytes
   OR (SELECT coalesce(sum(s.size_bytes),0) FROM ke_archive_unit_sources s WHERE s.unit_id=u.id AND s.part_ordinal IS NOT NULL)<>u.covered_raw_bytes
   OR (SELECT min(s.start_us) FROM ke_archive_unit_sources s WHERE s.unit_id=u.id)<>u.start_us
   OR (SELECT max(s.end_us) FROM ke_archive_unit_sources s WHERE s.unit_id=u.id)<>u.end_us
   OR EXISTS(SELECT 1 FROM ke_archive_parts p WHERE p.unit_id=u.id AND
      ((SELECT count(*) FROM ke_archive_unit_sources s WHERE s.unit_id=u.id AND s.part_ordinal=p.ordinal)<>p.member_count
       OR (SELECT max(s.part_member_ordinal) FROM ke_archive_unit_sources s WHERE s.unit_id=u.id AND s.part_ordinal=p.ordinal)<>p.member_count
       OR (SELECT min(s.start_us) FROM ke_archive_unit_sources s WHERE s.unit_id=u.id AND s.part_ordinal=p.ordinal)<>p.start_us
       OR (SELECT max(s.end_us) FROM ke_archive_unit_sources s WHERE s.unit_id=u.id AND s.part_ordinal=p.ordinal)<>p.end_us))
 )) THEN RAISE EXCEPTION 'KE archive batch is incomplete'; END IF;
 RETURN NULL;
END $$;
CREATE CONSTRAINT TRIGGER ke_archive_batch_complete AFTER INSERT ON ke_archive_batches
 DEFERRABLE INITIALLY DEFERRED FOR EACH ROW EXECUTE FUNCTION guard_ke_archive_batch_complete();
ALTER TABLE ke_archive_batches ENABLE ALWAYS TRIGGER ke_archive_batch_complete;

DO $$ DECLARE t text; BEGIN
 FOREACH t IN ARRAY ARRAY['ke_archive_batches','ke_archive_units','ke_archive_parts','ke_archive_unit_sources'] LOOP
  EXECUTE format('CREATE TRIGGER ke_archive_immutable BEFORE UPDATE OR DELETE ON %I FOR EACH ROW EXECUTE FUNCTION guard_ke_archive_immutable()',t);
  EXECUTE format('ALTER TABLE %I ENABLE ALWAYS TRIGGER ke_archive_immutable',t);
  EXECUTE format('CREATE TRIGGER ke_archive_no_truncate BEFORE TRUNCATE ON %I FOR EACH STATEMENT EXECUTE FUNCTION guard_ke_archive_immutable()',t);
  EXECUTE format('ALTER TABLE %I ENABLE ALWAYS TRIGGER ke_archive_no_truncate',t);
 END LOOP;
END $$;
