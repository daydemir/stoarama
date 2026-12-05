-- A new mismatch since the reviewed continuous-copy baseline must stop
-- subsequent fast lease grants. Bound that check to blocked rows, not the
-- entire copy queue. This index changes no custody or deletion authority.
CREATE INDEX nas_r2_copy_blocked_since ON nas_r2_copy_items(connection_id,updated_at)
 WHERE state='blocked';
