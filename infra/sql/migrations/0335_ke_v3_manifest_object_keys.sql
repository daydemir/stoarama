-- The object keys a plan manifest names, for 0336's plan_manifest lookup. Its own migration (as 0206 before 0207) so,
-- on a populated database, the GIN over it can be precreated CONCURRENTLY between this and 0336.
SET LOCAL lock_timeout = '5s';

-- plan_manifest finds its plans through this, as reserved files do through nas_cleanup_manifest_keys (0206/0207).
-- jsonb_typeof(manifest) = 'array' is a nas_cleanup_plans CHECK.
CREATE FUNCTION nas_cleanup_manifest_object_keys(manifest jsonb) RETURNS text[] LANGUAGE sql IMMUTABLE STRICT PARALLEL SAFE AS $$
 SELECT ARRAY(SELECT e ->> 'object_key' FROM jsonb_array_elements(manifest) e WHERE e ->> 'object_key' IS NOT NULL)
$$;
