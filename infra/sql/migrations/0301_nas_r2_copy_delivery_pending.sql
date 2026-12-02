-- The fast-copy lease reads pending delivery (collated/joined) copies first, in
-- id order. Without its own index that read sorted every pending row of the
-- connection (2.2 s for 155k rows), past the lease request deadline, so every
-- lease answered 503 (Dec 2). Production already holds this exact index under
-- a probe name from that diagnosis; adopt it, or create it on a fresh database.
ALTER INDEX IF EXISTS nas_r2_copy_delivery_pending_probe RENAME TO nas_r2_copy_delivery_pending;
CREATE INDEX IF NOT EXISTS nas_r2_copy_delivery_pending ON nas_r2_copy_items(connection_id, id)
 WHERE state IN ('pending','leased') AND kind IN ('collated','joined') AND work_mode='copy';
