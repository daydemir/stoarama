-- An exact, unambiguous partial is terminal. Its survivors are admitted afresh.
-- Receipt accounting is scoped to NAS day cleanup: it is NOT R2-retirement evidence.
ALTER TABLE nas_cleanup_day_units DROP CONSTRAINT nas_cleanup_day_units_state_check,
 ADD CONSTRAINT nas_cleanup_day_units_state_check CHECK(state IN ('pending','permitted','deleted','refused','client_refused','retired','accounted')),
 ADD COLUMN permit_entries jsonb CHECK(permit_entries IS NULL OR (jsonb_typeof(permit_entries)='array' AND jsonb_array_length(permit_entries)>0)),
 ADD CONSTRAINT nas_cleanup_day_accounted_receipt CHECK(state<>'accounted' OR (permit_entries IS NOT NULL AND jsonb_array_length(receipts)>0));

CREATE TABLE nas_cleanup_day_removals (
 unit_id bigint NOT NULL REFERENCES nas_cleanup_day_units(id),
 attempt integer NOT NULL CHECK(attempt>0),
 connection_id bigint NOT NULL REFERENCES connections(id),
 relative_path text NOT NULL CHECK(relative_path<>'' AND left(relative_path,1)<>'/' AND octet_length(relative_path)<=2048),
 size_bytes bigint NOT NULL CHECK(size_bytes>=0),
 sidecar boolean NOT NULL,
 removed_at timestamptz NOT NULL DEFAULT clock_timestamp(),
 PRIMARY KEY(unit_id,attempt,relative_path)
);
CREATE FUNCTION guard_nas_cleanup_day_removal() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
 IF TG_OP<>'INSERT' OR NOT EXISTS(SELECT 1 FROM nas_cleanup_day_units u
 JOIN nas_cleanup_day_plans p ON p.id=u.plan_id
 WHERE u.id=NEW.unit_id AND u.attempt=NEW.attempt AND u.state='permitted' AND p.connection_id=NEW.connection_id
   AND u.permit_entries IS NOT NULL) THEN
  RAISE EXCEPTION 'NAS day removal proof is append-only and bound to the current permit';
 END IF;
 RETURN NEW;
END $$;
CREATE TRIGGER nas_cleanup_day_removal_identity BEFORE INSERT OR UPDATE OR DELETE ON nas_cleanup_day_removals
 FOR EACH ROW EXECUTE FUNCTION guard_nas_cleanup_day_removal();
CREATE INDEX nas_cleanup_day_removals_path ON nas_cleanup_day_removals(connection_id,relative_path,size_bytes,removed_at DESC) WHERE NOT sidecar;
CREATE FUNCTION nas_cleanup_day_receipted_absent(cid bigint,p text,n bigint,present_at timestamptz)
 RETURNS boolean LANGUAGE sql STABLE AS $$
 SELECT EXISTS(SELECT 1 FROM nas_cleanup_day_removals r
 WHERE r.connection_id=cid AND r.relative_path=p AND r.size_bytes=n AND NOT r.sidecar
   AND r.removed_at>=coalesce(present_at,'-infinity'::timestamptz))
$$;

CREATE OR REPLACE FUNCTION guard_nas_cleanup_day_unit() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
 IF TG_OP='DELETE' OR ROW(NEW.plan_id,NEW.ordinal,NEW.stream_id,NEW.relative_dir,NEW.local_date,NEW.files,NEW.bytes,NEW.names)
  IS DISTINCT FROM ROW(OLD.plan_id,OLD.ordinal,OLD.stream_id,OLD.relative_dir,OLD.local_date,OLD.files,OLD.bytes,OLD.names)
  OR NEW.attempt<OLD.attempt
  OR (NEW.attempt=OLD.attempt AND NEW.permit_entries IS DISTINCT FROM OLD.permit_entries)
  OR (jsonb_array_length(OLD.receipts)>0 AND (SELECT jsonb_agg(e ORDER BY n) FROM jsonb_array_elements(NEW.receipts)
   WITH ORDINALITY x(e,n) WHERE n<=jsonb_array_length(OLD.receipts)) IS DISTINCT FROM OLD.receipts)
  OR (OLD.state IN ('deleted','refused','client_refused','accounted') AND NEW.state<>OLD.state) THEN
  RAISE EXCEPTION 'NAS day cleanup unit identity and receipts are append-only';
 END IF;
 RETURN NEW;
END $$;
