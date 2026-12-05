-- Keep the exact reviewed historical content-block digest bounded to blocked
-- rows, including late-committing blocks with an earlier updated_at.
-- This index changes no custody or deletion authority.
CREATE INDEX nas_r2_copy_blocked_baseline ON nas_r2_copy_items(connection_id,id)
 INCLUDE (blocked_reason,updated_at) WHERE state='blocked';
