-- KE V3 custody, phase 2a: the nas_terminal class (design: records/finish-plan-20261117/ke-v3-copy-20261204/
-- phase2a-design-v6.md, approved for build by the NAS owner, the fence owner and the lead; no live apply without a
-- fresh lead/fence GO at an explicit NAS boundary).
--
-- Deniz, verbatim: "offload it from r2 asap"; "durham … == KE and K20 all streams (via r2) / nas == k20 all streams";
-- "file name plus size exact same is fine enough for dupe check".
SET LOCAL lock_timeout = '5s';

-- NAS day units take the day lane too (Opus R5; NAS owner approval, build only). Every supported unit writer already
-- takes it first in its own transaction, so this re-takes it at once; a writer that skipped it fails at once while
-- anyone else holds the lane, and never waits. A unit whose plan is missing or not connection 13 (the sole live
-- nas_pull contract) has no lane and is refused.
CREATE FUNCTION ke_v3_day_unit_lane() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
 IF (SELECT connection_id FROM nas_cleanup_day_plans WHERE id = NEW.plan_id) IS DISTINCT FROM 13 THEN
  RAISE EXCEPTION 'NAS day unit names plan %, which is not a connection 13 day plan', NEW.plan_id;
 END IF;
 IF NOT pg_try_advisory_xact_lock(hashtext('nas_cleanup_day_lane'), 13) THEN
  RAISE EXCEPTION 'NAS day unit writes take the day lane first' USING ERRCODE = '55P03';
 END IF;
 RETURN NEW;
END $$;
CREATE TRIGGER ke_v3_day_unit_lane BEFORE INSERT OR UPDATE ON nas_cleanup_day_units
 FOR EACH ROW EXECUTE FUNCTION ke_v3_day_unit_lane();
ALTER TABLE nas_cleanup_day_units ENABLE ALWAYS TRIGGER ke_v3_day_unit_lane;
