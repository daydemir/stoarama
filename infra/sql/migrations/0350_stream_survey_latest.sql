-- Materialize each stream's latest survey_detections snapshot into a small side
-- table instead of running a per-stream LATERAL subquery across all streams on
-- every dashboard page load. Kept off the `streams` table so survey writes never
-- trip `aaa_nas_cleanup_freeze` or bump `streams.updated_at` (which drives
-- `spotty_2h` supervision windows).
CREATE TABLE IF NOT EXISTS stream_survey_latest (
  stream_id     BIGINT PRIMARY KEY REFERENCES streams(id) ON DELETE CASCADE,
  person_count  INT NOT NULL,
  vehicle_count INT NOT NULL,
  captured_at   TIMESTAMPTZ NOT NULL
);

CREATE INDEX IF NOT EXISTS stream_survey_latest_person_idx
  ON stream_survey_latest (person_count DESC, stream_id ASC);

CREATE INDEX IF NOT EXISTS stream_survey_latest_vehicle_idx
  ON stream_survey_latest (vehicle_count DESC, stream_id ASC);

CREATE INDEX IF NOT EXISTS stream_survey_latest_seen_people_idx
  ON stream_survey_latest (stream_id)
  WHERE person_count > 0;

CREATE INDEX IF NOT EXISTS stream_survey_latest_seen_vehicles_idx
  ON stream_survey_latest (stream_id)
  WHERE vehicle_count > 0;

CREATE OR REPLACE FUNCTION refresh_stream_survey_latest_for(target_stream_id BIGINT)
RETURNS VOID
LANGUAGE plpgsql
AS $$
DECLARE
  latest RECORD;
BEGIN
  IF target_stream_id IS NULL THEN
    RETURN;
  END IF;
  IF NOT EXISTS (SELECT 1 FROM streams WHERE id = target_stream_id) THEN
    DELETE FROM stream_survey_latest WHERE stream_id = target_stream_id;
    RETURN;
  END IF;
  SELECT
    sd.person_count,
    (sd.car_count + sd.motorcycle_count + sd.bus_count + sd.truck_count) AS vehicle_count,
    sd.captured_at
  INTO latest
  FROM survey_detections sd
  WHERE sd.stream_id = target_stream_id
  ORDER BY sd.captured_at DESC, sd.id DESC
  LIMIT 1;
  IF NOT FOUND THEN
    DELETE FROM stream_survey_latest WHERE stream_id = target_stream_id;
    RETURN;
  END IF;
  INSERT INTO stream_survey_latest (stream_id, person_count, vehicle_count, captured_at)
  VALUES (target_stream_id, latest.person_count, latest.vehicle_count, latest.captured_at)
  ON CONFLICT (stream_id) DO UPDATE
  SET person_count  = EXCLUDED.person_count,
      vehicle_count = EXCLUDED.vehicle_count,
      captured_at   = EXCLUDED.captured_at;
END;
$$;

CREATE OR REPLACE FUNCTION trg_sync_stream_survey_latest()
RETURNS TRIGGER
LANGUAGE plpgsql
AS $$
BEGIN
  IF TG_OP = 'INSERT' THEN
    INSERT INTO stream_survey_latest (stream_id, person_count, vehicle_count, captured_at)
    VALUES (
      NEW.stream_id,
      NEW.person_count,
      NEW.car_count + NEW.motorcycle_count + NEW.bus_count + NEW.truck_count,
      NEW.captured_at
    )
    ON CONFLICT (stream_id) DO UPDATE
    SET person_count  = EXCLUDED.person_count,
        vehicle_count = EXCLUDED.vehicle_count,
        captured_at   = EXCLUDED.captured_at
    WHERE EXCLUDED.captured_at >= stream_survey_latest.captured_at;
    RETURN NEW;
  END IF;
  IF TG_OP = 'UPDATE' THEN
    IF OLD.stream_id <> NEW.stream_id THEN
      PERFORM refresh_stream_survey_latest_for(OLD.stream_id);
    END IF;
    PERFORM refresh_stream_survey_latest_for(NEW.stream_id);
    RETURN NEW;
  END IF;
  -- DELETE (including ON DELETE CASCADE when stale preview frames are removed).
  PERFORM refresh_stream_survey_latest_for(OLD.stream_id);
  RETURN OLD;
END;
$$;

DROP TRIGGER IF EXISTS trg_survey_detections_sync_latest ON survey_detections;
CREATE TRIGGER trg_survey_detections_sync_latest
AFTER INSERT OR UPDATE OR DELETE ON survey_detections
FOR EACH ROW EXECUTE FUNCTION trg_sync_stream_survey_latest();

INSERT INTO stream_survey_latest (stream_id, person_count, vehicle_count, captured_at)
SELECT DISTINCT ON (sd.stream_id)
  sd.stream_id,
  sd.person_count,
  (sd.car_count + sd.motorcycle_count + sd.bus_count + sd.truck_count) AS vehicle_count,
  sd.captured_at
FROM survey_detections sd
ORDER BY sd.stream_id, sd.captured_at DESC, sd.id DESC
ON CONFLICT (stream_id) DO UPDATE
SET person_count  = EXCLUDED.person_count,
    vehicle_count = EXCLUDED.vehicle_count,
    captured_at   = EXCLUDED.captured_at;
