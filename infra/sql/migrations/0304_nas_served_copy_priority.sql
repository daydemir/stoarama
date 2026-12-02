-- The existing Jelly copy queue refreshes this scheduling index. Publication
-- and rollback never wait for queue work. A generation change immediately
-- stops its old preferences from influencing a lease.
CREATE TABLE nas_r2_copy_served_pending (
 generation text NOT NULL,
 copy_id bigint NOT NULL REFERENCES nas_r2_copy_items(id) ON DELETE CASCADE,
 PRIMARY KEY (generation,copy_id)
);
CREATE INDEX nas_r2_copy_served_pending_item ON nas_r2_copy_served_pending(copy_id);

-- Cover new admissions immediately when the published roster is available.
CREATE FUNCTION nas_copy_prefer_new_delivery() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
 INSERT INTO nas_r2_copy_served_pending(generation,copy_id)
 SELECT p.generation,NEW.id FROM gss_public_generation_pin p WHERE p.singleton AND EXISTS (
  SELECT 1 FROM nas_cleanup_gss_source_outputs o WHERE o.generation=p.generation
  AND o.object_key=NEW.item->>'object_key' AND o.size_bytes=(NEW.item->>'size_bytes')::bigint)
 ON CONFLICT DO NOTHING;
 RETURN NEW;
END $$;
CREATE TRIGGER nas_copy_new_delivery_priority AFTER INSERT ON nas_r2_copy_items
 FOR EACH ROW WHEN (NEW.kind IN ('joined','collated') AND NEW.state='pending')
 EXECUTE FUNCTION nas_copy_prefer_new_delivery();

-- Completion only updates its queue row. The lease joins current state and
-- the next copy tick prunes spent preferences, keeping completion independent
-- of refresh and its foreign-key locks.
-- Run from the copy autoqueue tick, independently of the publication and
-- lease transactions. Replays catch concurrent admission or roster changes.
CREATE FUNCTION nas_copy_refresh_served() RETURNS bigint LANGUAGE plpgsql AS $$
DECLARE added bigint;
BEGIN
 DELETE FROM nas_r2_copy_served_pending s USING nas_r2_copy_items q
 WHERE s.copy_id=q.id AND (q.state NOT IN ('pending','leased') OR
 s.generation IS DISTINCT FROM (SELECT generation FROM gss_public_generation_pin WHERE singleton));
 WITH pin AS MATERIALIZED (SELECT generation FROM gss_public_generation_pin WHERE singleton),
 preferred AS (
 INSERT INTO nas_r2_copy_served_pending(generation,copy_id)
 SELECT (SELECT generation FROM pin),q.id FROM nas_r2_copy_items q
 WHERE q.connection_id=13 AND q.kind IN ('joined','collated') AND q.work_mode='copy'
 AND q.state IN ('pending','leased') AND NOT EXISTS (
  SELECT 1 FROM nas_r2_copy_served_pending a WHERE a.generation=(SELECT generation FROM pin) AND a.copy_id=q.id)
 AND EXISTS (SELECT 1 FROM nas_cleanup_gss_source_outputs o WHERE o.generation=(SELECT generation FROM pin)
  AND o.object_key=q.item->>'object_key' AND o.size_bytes=(q.item->>'size_bytes')::bigint)
 ON CONFLICT DO NOTHING RETURNING 1)
 SELECT count(*) INTO added FROM preferred;
 RETURN added;
END $$;
