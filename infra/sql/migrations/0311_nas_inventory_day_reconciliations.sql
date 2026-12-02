-- stoaramactl nas-day-inventory reconcile-missing: a present nas_inventory_files
-- row whose catalogued path a completed stream-day inventory (0272) did not list
-- is marked missing, and each such change is recorded here with the inventory
-- unit that proved the absence. Marking missing never authorizes a deletion.
CREATE TABLE nas_inventory_day_reconciliations (
 id bigint GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
 connection_id bigint NOT NULL REFERENCES connections(id),
 clip_id bigint NOT NULL,
 relative_path text NOT NULL,
 day_inventory_unit_id bigint NOT NULL REFERENCES nas_day_inventory_units(id),
 reason text NOT NULL CHECK (btrim(reason) <> ''),
 reconciled_at timestamptz NOT NULL DEFAULT now()
);
