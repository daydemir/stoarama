-- Official association between a Stoarama organization (account_id) and a
-- hosted R2 dataset (measured from the pinned delivery generation), plus its
-- per-TB-month storage billing schedule. Replaces hardcoded account_id=47
-- checks and legacy stream_hour_month raw-clip billing for hosted datasets.

CREATE TABLE stored_datasets (
 slug text PRIMARY KEY CHECK (slug ~ '^[a-z0-9][a-z0-9-]{0,63}$'),
 account_id bigint NOT NULL REFERENCES accounts(id) ON DELETE RESTRICT,
 title text NOT NULL CHECK (btrim(title) <> '' AND length(title) <= 200),
 generation text NOT NULL CHECK (generation ~ '^[0-9a-f]{32}$'),
 stored_bytes bigint NOT NULL CHECK (stored_bytes > 0),
 file_count int NOT NULL CHECK (file_count > 0),
 measured_at timestamptz NOT NULL DEFAULT now(),
 rate_cents_per_tb_month int NOT NULL DEFAULT 2000 CHECK (rate_cents_per_tb_month >= 0),
 billing_starts_at timestamptz,
 stripe_subscription_id text UNIQUE,
 stripe_subscription_item_id text UNIQUE,
 created_at timestamptz NOT NULL DEFAULT now(),
 updated_at timestamptz NOT NULL DEFAULT now(),
 CHECK ((stripe_subscription_id IS NULL) = (stripe_subscription_item_id IS NULL))
);

CREATE INDEX stored_datasets_account_idx ON stored_datasets(account_id);

CREATE TABLE stored_dataset_recordings (
 slug text NOT NULL REFERENCES stored_datasets(slug) ON DELETE CASCADE,
 recording_id bigint NOT NULL REFERENCES recordings(id) ON DELETE RESTRICT,
 PRIMARY KEY (slug, recording_id)
);

CREATE INDEX stored_dataset_recordings_rec_idx ON stored_dataset_recordings(recording_id);
