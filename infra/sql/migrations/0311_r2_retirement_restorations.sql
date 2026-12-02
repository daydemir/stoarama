-- An object an R2 retirement (0174) deleted that was later put back at the same
-- key with the same bytes. `stoaramactl r2-retirement-restoration record` reads
-- the object back from R2 in full and records a row only when its size and
-- sha256 equal the retirement's, with the ETag and version it read. Only the NAS
-- delivery copy reads it (server_nas_r2_delivery_copy.go): such a retirement no
-- longer vetoes copying that exact object to the NAS, whose client re-hashes
-- every copy. The retirement row stays as history; nothing here deletes.
CREATE TABLE r2_retirement_restorations (
 retirement_id bigint PRIMARY KEY REFERENCES r2_object_retirements(id),
 etag text NOT NULL CHECK (btrim(etag) <> ''),
 version_id text NOT NULL,
 operator text NOT NULL CHECK (btrim(operator) <> '' AND octet_length(operator) <= 200),
 reason text NOT NULL CHECK (btrim(reason) <> '' AND octet_length(reason) <= 2000),
 verified_at timestamptz NOT NULL DEFAULT now()
);
CREATE FUNCTION guard_r2_retirement_restorations() RETURNS trigger LANGUAGE plpgsql AS $$ BEGIN
 RAISE EXCEPTION 'r2_retirement_restorations is append-only';
END $$;
CREATE TRIGGER r2_retirement_restorations_append_only BEFORE UPDATE OR DELETE ON r2_retirement_restorations
 FOR EACH ROW EXECUTE FUNCTION guard_r2_retirement_restorations();
CREATE TRIGGER r2_retirement_restorations_no_truncate BEFORE TRUNCATE ON r2_retirement_restorations
 FOR EACH STATEMENT EXECUTE FUNCTION guard_r2_retirement_restorations();
-- Like 0306: a replica-role session does not bypass the append-only guard.
ALTER TABLE r2_retirement_restorations ENABLE ALWAYS TRIGGER r2_retirement_restorations_append_only;
ALTER TABLE r2_retirement_restorations ENABLE ALWAYS TRIGGER r2_retirement_restorations_no_truncate;
