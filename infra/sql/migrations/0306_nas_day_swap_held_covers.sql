-- Keep-20 swap: a delivery-held stitched output is a cover, and a raw clip held
-- only as a GSS or delivery SOURCE leaves when its stitched copies stay.
--
-- Owner (Deniz, Nov 26: "we dont need both"; Nov 28: keep-20 on the NAS; goal 2:
-- "fully stitched keep 20 on NAS"). Chief of staff (Mooney, Dec 2), approving:
-- 1. "A delivery-HELD stitched output counts as a cover when it's acked or
--    verified on the NAS at its exact path+size. The hold guarantees it stays,
--    so it's the strongest cover." 0303 refused held outputs; production found
--    every in-window stitched output delivery-held (stream 195: 352 of 352), so
--    no raw could leave.
-- 2. "A raw clip held only as a GSS/delivery SOURCE of an output that is itself
--    verified on the NAS at exact path+size may be swapped ... Keep refusing raw
--    held for any other reason (incident, KE sole copy, page_link with no
--    covering output on the NAS, unknown)." For the unattributed historical GSS
--    hold (0300: one row, object_known false), approved: waived only when EVERY
--    collated output whose source_clip_ids names the clip is on the NAS at its
--    exact path and size, and there is at least one.
-- 3. NAS only: nothing here touches R2 or any R2 lane. delivery_nas_held()
--    (0191), which the R2 lanes and the delivery page read, is unchanged.
--
-- Only keep-20 swap units read nas_cleanup_day_swap_clip_held; every other day
-- unit keeps nas_cleanup_day_clip_held_base and the GSS proof. A Keep Everything
-- swap keeps the whole KE predicate (nas_cleanup_day_ke_clip_held) and the
-- server's live R2 survivor proof for every NAS-present clip of the day. Every
-- permit still lists its covers and the NAS client refuses the whole unit unless
-- each cover is a regular file of exactly its size before any unlink.

-- The relative_dir lookup the cover predicate makes per output (0303 scanned
-- every unit's names for each candidate output).
CREATE INDEX nas_cleanup_day_units_dir ON nas_cleanup_day_units(relative_dir);

-- One collated output that verifiably stays on the NAS: at its exact path and
-- size by a joined ACK or a verified delivery receipt, never reserved or issued
-- by per-file cleanup, named by no live or started collated day unit, and on no
-- incident roster. A delivery hold is not a refusal: it keeps the output on the
-- NAS against every cleanup lane.
CREATE FUNCTION nas_cleanup_day_swap_output_on_nas(output bigint) RETURNS boolean LANGUAGE sql STABLE AS $$
 SELECT EXISTS(SELECT 1 FROM recording_collation_outputs o WHERE o.id=output AND o.nas_relative_path<>'' AND o.size_bytes>0
  AND (EXISTS(SELECT 1 FROM recording_collation_output_acks a WHERE a.output_id=o.id AND a.connection_id=13
    AND a.nas_relative_path=o.nas_relative_path AND a.size_bytes=o.size_bytes)
   OR EXISTS(SELECT 1 FROM nas_r2_copy_items q WHERE q.connection_id=13 AND q.item->>'relative_path'='joined/'||o.nas_relative_path
    AND q.kind='collated' AND q.source_id=o.id AND q.state='verified'
    AND q.delivery_receipt->>'relative_path'='joined/'||o.nas_relative_path
    AND (q.delivery_receipt->>'size_bytes')::bigint=o.size_bytes))
  AND NOT nas_cleanup_file_reserved('collated',o.id)
  AND NOT EXISTS(SELECT 1 FROM nas_cleanup_day_units u CROSS JOIN LATERAL jsonb_array_elements(u.names) n
   WHERE u.relative_dir='joined/'||regexp_replace(o.nas_relative_path,'/[^/]*$','')
    AND n->>'name'=regexp_replace(o.nas_relative_path,'^.*/','') AND (u.attempt>0 OR u.state IN ('pending','permitted')))
  AND NOT EXISTS(SELECT 1 FROM nas_cleanup_incident_files f WHERE f.kind='collated' AND f.source_id=o.id)
  AND NOT EXISTS(SELECT 1 FROM nas_cleanup_incident_sources s WHERE s.clip_id=ANY(o.source_clip_ids)))
$$;

-- 0303's signature and shape, with nas_cleanup_day_swap_output_on_nas as the
-- one cover rule: held outputs now cover.
CREATE OR REPLACE FUNCTION nas_cleanup_day_swap_covers(clips bigint[])
RETURNS TABLE(clip_id bigint, output_id bigint, relative_path text, size_bytes bigint) LANGUAGE sql STABLE AS $$
 WITH o AS MATERIALIZED (SELECT o.id,o.nas_relative_path,o.size_bytes,o.source_clip_ids
  FROM recording_collation_outputs o WHERE o.source_clip_ids && clips AND o.nas_relative_path<>'' AND o.size_bytes>0),
 v AS MATERIALIZED (SELECT o.* FROM o WHERE nas_cleanup_day_swap_output_on_nas(o.id))
 SELECT c.id clip_id,v.id output_id,'joined/'||v.nas_relative_path relative_path,v.size_bytes
 FROM v CROSS JOIN LATERAL unnest(v.source_clip_ids) s(id) JOIN unnest(clips) c(id) ON c.id=s.id
$$;

-- Every stitched copy of the clip stays on the NAS: at least one collated output
-- names it, and every one that does is on the NAS (nas_cleanup_day_swap_output_on_nas).
CREATE FUNCTION nas_cleanup_day_swap_sources_on_nas(clip bigint) RETURNS boolean LANGUAGE sql STABLE AS $$
 SELECT EXISTS(SELECT 1 FROM recording_collation_outputs o WHERE o.source_clip_ids @> ARRAY[clip])
  AND NOT EXISTS(SELECT 1 FROM recording_collation_outputs o WHERE o.source_clip_ids @> ARRAY[clip]
   AND NOT nas_cleanup_day_swap_output_on_nas(o.id))
$$;

-- The clip's GSS hold (nas_cleanup_day_gss_live, 0300) is one a swap may waive:
-- none, or the current pin is proven by the latest roster load (0300's
-- "unproven" test, so held_without_proof never waives) and every row is either
-- - a known live or rollback object that is itself a collated output naming the
--   clip, at the registry's exact object key AND size, or
-- - the unattributed historical hold itself: generation '', a 0261 hold, and no
--   generation attribution for the clip at all.
-- Any other row - an attributed generation with no recorded output, an unknown
-- object, a NULL anywhere - refuses (IS NOT TRUE fails closed).
CREATE FUNCTION nas_cleanup_day_swap_gss_waivable(clip bigint) RETURNS boolean LANGUAGE sql STABLE AS $$
 SELECT NOT EXISTS(SELECT 1 FROM nas_cleanup_day_gss_live(clip))
  OR (EXISTS(SELECT 1 FROM (SELECT l.live_generation FROM nas_cleanup_gss_roster_loads l ORDER BY l.id DESC LIMIT 1) l
    JOIN gss_public_generation_pin p ON p.generation=l.live_generation)
   AND NOT EXISTS(SELECT 1 FROM nas_cleanup_day_gss_live(clip) g WHERE (CASE WHEN g.object_known
    THEN EXISTS(SELECT 1 FROM recording_collation_outputs o WHERE o.object_key=g.object_key
     AND o.size_bytes=g.size_bytes AND o.source_clip_ids @> ARRAY[clip])
    ELSE g.generation='' AND EXISTS(SELECT 1 FROM nas_cleanup_gss_source_holds h WHERE h.clip_id=clip)
     AND NOT EXISTS(SELECT 1 FROM nas_cleanup_gss_source_generation_clips sc WHERE sc.clip_id=clip) END) IS NOT TRUE))
$$;

-- The clip's unreleased delivery source hold (0189) is one a swap may waive:
-- none, or the objects that actually cause it (0289's
-- delivery_nas_source_hold_clip_objects: the clip's own held raw key, a held
-- output naming it, an output the dependency ledger records) exist and every
-- one is a collated output naming the clip, at the size every delivery keep
-- hold on that key records. A hold with no attributable contributor, one caused
-- by the raw object itself, or a held key at another size refuses.
CREATE FUNCTION nas_cleanup_day_swap_delivery_waivable(clip bigint) RETURNS boolean LANGUAGE sql STABLE AS $$
 SELECT NOT EXISTS(SELECT 1 FROM delivery_nas_source_holds h WHERE h.clip_id=clip AND NOT delivery_nas_source_hold_released(clip))
  OR (EXISTS(SELECT 1 FROM delivery_nas_source_hold_clip_objects(clip))
   AND NOT EXISTS(SELECT 1 FROM delivery_nas_source_hold_clip_objects(clip) k WHERE NOT EXISTS(
    SELECT 1 FROM recording_collation_outputs o WHERE o.object_key=k.object_key AND o.source_clip_ids @> ARRAY[clip]
     AND NOT EXISTS(SELECT 1 FROM delivery_keep_holds h WHERE h.object_key=k.object_key AND h.size_bytes IS DISTINCT FROM o.size_bytes))))
$$;

-- A keep-20 swap's raw-clip hold. Keep Everything: unchanged (the KE predicate;
-- the server adds its live R2 survivor proof). Otherwise every 0289 refusal
-- stays except two, each waived only while every stitched copy of the clip stays
-- on the NAS: an unreleased delivery source hold
-- nas_cleanup_day_swap_delivery_waivable allows, and a GSS hold
-- nas_cleanup_day_swap_gss_waivable allows. Incident holds and a raw clip that
-- is itself delivered (path, content or object key:
-- nas_cleanup_day_delivery_held) always refuse. The server reads this and the
-- covers in one statement, so both see one snapshot.
CREATE FUNCTION nas_cleanup_day_swap_clip_held(clip bigint, keep_everything boolean) RETURNS boolean LANGUAGE sql STABLE AS $$
 SELECT CASE WHEN keep_everything THEN nas_cleanup_day_ke_clip_held(clip) ELSE
  EXISTS(SELECT 1 FROM nas_cleanup_incident_sources h WHERE h.clip_id=clip)
  OR EXISTS(SELECT 1 FROM nas_cleanup_incident_files h WHERE h.kind='raw' AND h.source_id=clip)
  OR nas_cleanup_day_delivery_held(clip)
  OR ((EXISTS(SELECT 1 FROM delivery_nas_source_holds h WHERE h.clip_id=clip AND NOT delivery_nas_source_hold_released(clip))
    OR EXISTS(SELECT 1 FROM nas_cleanup_day_gss_live(clip)))
   AND (nas_cleanup_day_swap_sources_on_nas(clip) AND nas_cleanup_day_swap_delivery_waivable(clip)
    AND nas_cleanup_day_swap_gss_waivable(clip)) IS NOT TRUE) END
$$;

-- A keep-20 swap that failed its permit-time re-check on the data: the first
-- mismatch (a name missing or resized, a cover gone or changed, a hold).
-- Chief of staff (Mooney, Dec 2): "re-checked per permit, with first-mismatch
-- stop", and "a REAL mismatch at permit time ... a durable halt of the SWAP lane
-- only. Collated/KE lanes keep running unless their own checks fail ... a
-- transient error (timeout, network, R2 HEAD error) -> no halt ... lifting a
-- swap halt = a small audited operator command (an append-only lift row with
-- the reason), not a migration." While a halt has no lift, no swap unit of the
-- connection is permitted, in any plan, retired or not; every other day unit is
-- unaffected. Both tables are append-only.
CREATE TABLE nas_cleanup_day_swap_halts (
 unit_id bigint PRIMARY KEY REFERENCES nas_cleanup_day_units(id),
 refusal text NOT NULL CHECK(refusal<>''),
 created_at timestamptz NOT NULL DEFAULT now()
);
CREATE FUNCTION guard_nas_cleanup_day_swap_halt() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
 RAISE EXCEPTION 'NAS day swap halts are append-only';
END $$;
CREATE TRIGGER nas_cleanup_day_swap_halts_immutable BEFORE UPDATE OR DELETE ON nas_cleanup_day_swap_halts
 FOR EACH ROW EXECUTE FUNCTION guard_nas_cleanup_day_swap_halt();
CREATE TRIGGER nas_cleanup_day_swap_halts_no_truncate BEFORE TRUNCATE ON nas_cleanup_day_swap_halts
 FOR EACH STATEMENT EXECUTE FUNCTION guard_nas_cleanup_day_swap_halt();
-- Like 0289: a replica-role session does not bypass the append-only guard.
ALTER TABLE nas_cleanup_day_swap_halts ENABLE ALWAYS TRIGGER nas_cleanup_day_swap_halts_immutable;
ALTER TABLE nas_cleanup_day_swap_halts ENABLE ALWAYS TRIGGER nas_cleanup_day_swap_halts_no_truncate;

-- One audited lift of one halt (stoaramactl nas-day-swap-halt lift): who and
-- why. A lifted halt stays recorded; a later mismatch records a new halt.
CREATE TABLE nas_cleanup_day_swap_halt_lifts (
 unit_id bigint PRIMARY KEY REFERENCES nas_cleanup_day_swap_halts(unit_id),
 operator text NOT NULL CHECK(btrim(operator)<>''),
 reason text NOT NULL CHECK(btrim(reason)<>''),
 created_at timestamptz NOT NULL DEFAULT now()
);
CREATE TRIGGER nas_cleanup_day_swap_halt_lifts_immutable BEFORE UPDATE OR DELETE ON nas_cleanup_day_swap_halt_lifts
 FOR EACH ROW EXECUTE FUNCTION guard_nas_cleanup_day_swap_halt();
CREATE TRIGGER nas_cleanup_day_swap_halt_lifts_no_truncate BEFORE TRUNCATE ON nas_cleanup_day_swap_halt_lifts
 FOR EACH STATEMENT EXECUTE FUNCTION guard_nas_cleanup_day_swap_halt();
ALTER TABLE nas_cleanup_day_swap_halt_lifts ENABLE ALWAYS TRIGGER nas_cleanup_day_swap_halt_lifts_immutable;
ALTER TABLE nas_cleanup_day_swap_halt_lifts ENABLE ALWAYS TRIGGER nas_cleanup_day_swap_halt_lifts_no_truncate;

-- The connection's first unlifted swap halt (its unit id), or NULL: the swap
-- lane is open. The permit refuses every swap unit while it is not NULL, and
-- the preparer plans none.
CREATE FUNCTION nas_cleanup_day_swap_halted(connection bigint) RETURNS bigint LANGUAGE sql STABLE AS $$
 SELECT h.unit_id FROM nas_cleanup_day_swap_halts h
 JOIN nas_cleanup_day_units u ON u.id=h.unit_id JOIN nas_cleanup_day_plans p ON p.id=u.plan_id
 WHERE p.connection_id=connection AND NOT EXISTS(SELECT 1 FROM nas_cleanup_day_swap_halt_lifts l WHERE l.unit_id=h.unit_id)
 ORDER BY h.unit_id LIMIT 1
$$;
