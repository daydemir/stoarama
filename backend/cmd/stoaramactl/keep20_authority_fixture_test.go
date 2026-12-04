package main

import (
	"context"
	"os"
	"testing"

	"github.com/jackc/pgx/v5/pgxpool"
)

// installKeep20Authority makes a fixture's keep window the live ledger
// authority (0290): the served generation's Best-14 days plus three local days
// on each end. Every lane that admits or releases NAS work reads that authority,
// so a fixture whose schema has no ledger is a database where nothing is
// in-window and every candidate is refused - the correct fail-closed answer,
// but not what a fixture that places clips on the retired pin's start means.
//
// The fixture ledger is chosen so the authority's first keep day is the retired
// pin's own start: stream 3 (Asia/Tokyo) 2026-09-15..09-28 gives 09-12 local,
// and stream 78 (Asia/Seoul) 2026-08-23..09-05 gives 08-20 local. The fixtures
// place clips from the pinned start, so this keeps their geometry and their
// expectations while the edges themselves come only from the ledger.
func reseedFrozenCTLFixture(t *testing.T, pool *pgxpool.Pool, values string) {
	t.Helper()
	if _, err := pool.Exec(context.Background(), `DO $$ BEGIN IF EXISTS(SELECT FROM nas_cleanup_best14_loads) THEN
 RAISE EXCEPTION 'fixture reseed requires empty ledger'; END IF; END $$;
 ALTER TABLE nas_keep20_approved_windows DISABLE TRIGGER nas_keep20_approved_windows_immutable;
 DELETE FROM nas_keep20_approved_windows;
 INSERT INTO nas_keep20_approved_windows(stream_id,recording_id,best_first,keep_first,keep_last) VALUES `+values+`;
 ALTER TABLE nas_keep20_approved_windows ENABLE ALWAYS TRIGGER nas_keep20_approved_windows_immutable;
 DO $$ BEGIN IF NOT EXISTS(SELECT FROM pg_trigger WHERE tgrelid='nas_keep20_approved_windows'::regclass
 AND tgname='nas_keep20_approved_windows_immutable' AND tgenabled='A') THEN RAISE EXCEPTION 'fixture guard disabled'; END IF; END $$;`); err != nil {
		t.Fatal(err)
	}
}

func installKeep20Authority(t *testing.T, pool *pgxpool.Pool) {
	t.Helper()
	ctx := context.Background()
	exec := func(sql string) {
		t.Helper()
		if _, err := pool.Exec(ctx, sql); err != nil {
			t.Fatalf("keep window authority fixture: %v", err)
		}
	}
	var present bool
	if err := pool.QueryRow(ctx, `SELECT to_regclass('nas_media_keep20_effective_windows') IS NOT NULL`).Scan(&present); err != nil {
		t.Fatal(err)
	}
	if !present {
		// A stub schema lacks the objects 0290 builds on. The frozen rows stay
		// history and stream identity; only the ledger below is authority.
		exec(`CREATE TABLE IF NOT EXISTS nas_media_keep20_windows(stream_id bigint PRIMARY KEY,timezone text NOT NULL,start_at timestamptz NOT NULL,end_at timestamptz NOT NULL,keep_everything boolean NOT NULL);
CREATE TABLE IF NOT EXISTS nas_cleanup_best14_loads(id bigserial PRIMARY KEY,days_sha256 text NOT NULL,days bigint NOT NULL,streams bigint NOT NULL,loaded_at timestamptz NOT NULL DEFAULT clock_timestamp());
CREATE TABLE IF NOT EXISTS nas_cleanup_best14_days(load_id bigint NOT NULL,stream_id bigint NOT NULL,recording_id bigint NOT NULL,local_date date NOT NULL,PRIMARY KEY(load_id,stream_id,local_date));
CREATE TABLE IF NOT EXISTS nas_media_keep20_epoch(connection_id bigint PRIMARY KEY,activated_at timestamptz NOT NULL DEFAULT clock_timestamp());
CREATE TABLE IF NOT EXISTS nas_delivery_retirement_windows(connection_id bigint,stream_id bigint,timezone text,start_at timestamptz,end_at timestamptz)`)
		body, err := os.ReadFile("../../../infra/sql/migrations/0268_gss_public_generation_pin.sql")
		if err != nil {
			t.Fatal(err)
		}
		exec(string(body))
		body, err = os.ReadFile("../../../infra/sql/migrations/0290_keep20_ledger_window_authority.sql")
		if err != nil {
			t.Fatal(err)
		}
		exec(string(body))
		// The two fixture streams, with the identity and frozen window their
		// clips are built from. A migrated schema already holds every row.
		exec(`INSERT INTO nas_media_keep20_windows(stream_id,timezone,start_at,end_at,keep_everything) VALUES
 (3,'Asia/Tokyo',timestamptz '2026-09-15T15:00:00+00',timestamptz '2026-10-05T15:00:00+00',false),
 (78,'Asia/Seoul',timestamptz '2026-08-23T15:00:00+00',timestamptz '2026-09-12T15:00:00+00',true)`)
	}
	var frozen bool
	if err := pool.QueryRow(ctx, `SELECT to_regclass('nas_keep20_approved_windows') IS NOT NULL`).Scan(&frozen); err != nil {
		t.Fatal(err)
	}
	if frozen {
		reseedFrozenCTLFixture(t, pool, `(3,30,date '2026-09-15',date '2026-09-12',date '2026-10-01'),
 (78,31,date '2026-08-23',date '2026-08-20',date '2026-09-08')`)
	}
	// Header and every ledger day share one transaction.
	exec(`INSERT INTO nas_cleanup_best14_loads(days_sha256,days,streams,generation)
 SELECT repeat('0',64),28,2,generation FROM gss_public_generation_pin;
 INSERT INTO nas_cleanup_best14_days(load_id,stream_id,recording_id,local_date)
 SELECT (SELECT max(id) FROM nas_cleanup_best14_loads),3,30,date '2026-09-15' + n FROM generate_series(0,13) n;
 INSERT INTO nas_cleanup_best14_days(load_id,stream_id,recording_id,local_date)
 SELECT (SELECT max(id) FROM nas_cleanup_best14_loads),78,31,date '2026-08-23' + n FROM generate_series(0,13) n`)
}
