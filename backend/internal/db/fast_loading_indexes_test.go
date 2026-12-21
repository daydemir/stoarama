package db

import (
	"context"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"
)

func TestFastLoadingIndexesMigrations(t *testing.T) {
	dsn := os.Getenv("STOARAMA_TEST_DATABASE_URL")
	if dsn == "" {
		t.Skip("set STOARAMA_TEST_DATABASE_URL")
	}
	ctx := context.Background()
	pool, err := pgxpool.New(ctx, dsn)
	if err != nil {
		t.Fatal(err)
	}
	defer pool.Close()
	conn, err := pool.Acquire(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Release()

	schema := fmt.Sprintf("fast_loading_indexes_%d", time.Now().UnixNano())
	exec := func(sql string) {
		t.Helper()
		if _, err := conn.Exec(ctx, sql); err != nil {
			t.Fatal(err)
		}
	}
	apply := func(body string) error {
		tx, err := conn.Begin(ctx)
		if err != nil {
			return err
		}
		defer tx.Rollback(ctx)
		if _, err := tx.Exec(ctx, body); err != nil {
			return err
		}
		return tx.Commit(ctx)
	}

	exec("CREATE SCHEMA " + schema)
	defer conn.Exec(ctx, "DROP SCHEMA "+schema+" CASCADE")
	exec("SET search_path TO " + schema)
	exec(`CREATE TABLE delivery_keep_holds(bucket text, object_key text, etag text, size_bytes bigint, padding text)`)
	exec(`CREATE TABLE recording_joined_sources(id bigint, account_id bigint, recording_id bigint, clip_id bigint, batch_record_id bigint, hour_record_id bigint, start_at timestamptz, end_at timestamptz, padding text)`)

	cases := []struct {
		file       string
		table      string
		indexName  string
		threshold  string
		insertRow  string
		createStmt string
		wrongStmts []string
	}{
		{
			file:       "0351_delivery_keep_holds_cover_index.sql",
			table:      "delivery_keep_holds",
			indexName:  "delivery_keep_holds_bucket_key_cover_idx",
			threshold:  "33554432",
			insertRow:  `INSERT INTO delivery_keep_holds VALUES('stoarama','k','e',1,repeat('x',1000))`,
			createStmt: `CREATE INDEX CONCURRENTLY delivery_keep_holds_bucket_key_cover_idx ON delivery_keep_holds (bucket, object_key) INCLUDE (etag, size_bytes)`,
			wrongStmts: []string{
				`CREATE INDEX delivery_keep_holds_bucket_key_cover_idx ON delivery_keep_holds (bucket, object_key)`,
				`CREATE INDEX delivery_keep_holds_bucket_key_cover_idx ON delivery_keep_holds (object_key, bucket) INCLUDE (etag, size_bytes)`,
				`CREATE INDEX delivery_keep_holds_bucket_key_cover_idx ON delivery_keep_holds (bucket, object_key) INCLUDE (etag)`,
			},
		},
		{
			file:       "0352_recording_joined_sources_progress_index.sql",
			table:      "recording_joined_sources",
			indexName:  "recording_joined_sources_progress_cover_idx",
			threshold:  "134217728",
			insertRow:  `INSERT INTO recording_joined_sources VALUES(1,47,10,100,1,2,now(),now(),repeat('x',1000))`,
			createStmt: `CREATE INDEX CONCURRENTLY recording_joined_sources_progress_cover_idx ON recording_joined_sources (account_id, recording_id, clip_id, batch_record_id DESC, id DESC) INCLUDE (start_at, end_at, hour_record_id)`,
			wrongStmts: []string{
				`CREATE INDEX recording_joined_sources_progress_cover_idx ON recording_joined_sources (account_id, recording_id, clip_id, batch_record_id, id) INCLUDE (start_at, end_at, hour_record_id)`,
				`CREATE INDEX recording_joined_sources_progress_cover_idx ON recording_joined_sources (account_id, recording_id, clip_id, batch_record_id DESC, id DESC)`,
			},
		},
	}

	for _, tc := range cases {
		t.Run(tc.file, func(t *testing.T) {
			raw, err := os.ReadFile(filepath.Join("../../../infra/sql/migrations", tc.file))
			if err != nil {
				t.Fatal(err)
			}
			migration := string(raw)
			if err := apply(migration); err != nil {
				t.Fatalf("first apply failed: %v", err)
			}
			if err := apply(migration); err != nil {
				t.Fatalf("idempotent reapply failed: %v", err)
			}
			exec("DROP INDEX " + tc.indexName)
			exec(tc.insertRow)
			guarded := strings.ReplaceAll(migration, tc.threshold, "1")
			if err := apply(guarded); err == nil || !strings.Contains(err.Error(), "CONCURRENTLY") {
				t.Fatalf("large-table write-blocking build admitted: %v", err)
			}
			exec(tc.createStmt)
			if err := apply(guarded); err != nil {
				t.Fatalf("precreated concurrent index rejected: %v", err)
			}
			for _, wrong := range tc.wrongStmts {
				exec("DROP INDEX " + tc.indexName)
				exec(wrong)
				if err := apply(migration); err == nil {
					t.Fatalf("incompatible index accepted: %s", wrong)
				}
			}
		})
	}
}

func TestStreamSurveyLatestMigration(t *testing.T) {
	dsn := os.Getenv("STOARAMA_TEST_DATABASE_URL")
	if dsn == "" {
		t.Skip("set STOARAMA_TEST_DATABASE_URL")
	}
	ctx := context.Background()
	admin, err := pgxpool.New(ctx, dsn)
	if err != nil {
		t.Fatal(err)
	}
	defer admin.Close()

	schema := fmt.Sprintf("stream_survey_latest_%d", time.Now().UnixNano())
	if _, err := admin.Exec(ctx, "CREATE SCHEMA "+schema); err != nil {
		t.Fatal(err)
	}
	defer admin.Exec(context.Background(), "DROP SCHEMA "+schema+" CASCADE")

	cfg, err := pgxpool.ParseConfig(dsn)
	if err != nil {
		t.Fatal(err)
	}
	cfg.ConnConfig.RuntimeParams = map[string]string{"search_path": schema}
	pool, err := pgxpool.NewWithConfig(ctx, cfg)
	if err != nil {
		t.Fatal(err)
	}
	defer pool.Close()

	if err := MigrateUp(ctx, pool, "../../../infra/sql/migrations"); err != nil {
		t.Fatalf("migrate up: %v", err)
	}

	var streamID int64
	var origUpdatedAt time.Time
	if err := pool.QueryRow(ctx, `
		INSERT INTO streams(provider, external_id, name, slug, source_url, capture_type, capture_family, execution_class)
		VALUES ('test', 'survey-latest-1', 'Test Stream', 'test-survey-latest-1', 'https://example.test/live.m3u8', 'hls', 'continuous_video', 'video_live')
		RETURNING id, updated_at
	`).Scan(&streamID, &origUpdatedAt); err != nil {
		t.Fatalf("insert stream: %v", err)
	}

	insertFrame := func(at time.Time) int64 {
		t.Helper()
		var id int64
		if err := pool.QueryRow(ctx, `
			INSERT INTO frames(stream_id, captured_at, capture_status, source_kind)
			VALUES ($1, $2, 'success', 'survey')
			RETURNING id
		`, streamID, at).Scan(&id); err != nil {
			t.Fatalf("insert frame: %v", err)
		}
		return id
	}

	t1 := time.Date(2026, 12, 1, 10, 0, 0, 0, time.UTC)
	t2 := time.Date(2026, 12, 1, 12, 0, 0, 0, time.UTC)
	t0 := time.Date(2026, 12, 1, 8, 0, 0, 0, time.UTC)
	f1 := insertFrame(t1)
	f2 := insertFrame(t2)
	f0 := insertFrame(t0)

	if _, err := pool.Exec(ctx, `
		INSERT INTO survey_detections(frame_id, stream_id, captured_at, pipeline_version, conf_threshold, imgsz, person_count, car_count, bus_count)
		VALUES ($1, $2, $3, 'v1', 0.1, 1600, 3, 2, 1)
	`, f1, streamID, t1); err != nil {
		t.Fatalf("insert det 1: %v", err)
	}

	checkLatest := func(wantPerson, wantVehicle int, wantAt time.Time) {
		t.Helper()
		var p, v int
		var at time.Time
		if err := pool.QueryRow(ctx, `SELECT person_count, vehicle_count, captured_at FROM stream_survey_latest WHERE stream_id=$1`, streamID).Scan(&p, &v, &at); err != nil {
			t.Fatalf("query latest: %v", err)
		}
		if p != wantPerson || v != wantVehicle || !at.Equal(wantAt) {
			t.Fatalf("got (%d,%d,%s) want (%d,%d,%s)", p, v, at, wantPerson, wantVehicle, wantAt)
		}
	}

	checkLatest(3, 3, t1)

	// Older detection must NOT overwrite newer snapshot.
	if _, err := pool.Exec(ctx, `
		INSERT INTO survey_detections(frame_id, stream_id, captured_at, pipeline_version, conf_threshold, imgsz, person_count, truck_count)
		VALUES ($1, $2, $3, 'v1', 0.1, 1600, 99, 50)
	`, f0, streamID, t0); err != nil {
		t.Fatalf("insert older det: %v", err)
	}
	checkLatest(3, 3, t1)

	// Newer detection updates snapshot.
	if _, err := pool.Exec(ctx, `
		INSERT INTO survey_detections(frame_id, stream_id, captured_at, pipeline_version, conf_threshold, imgsz, person_count, motorcycle_count, truck_count)
		VALUES ($1, $2, $3, 'v1', 0.1, 1600, 7, 1, 4)
	`, f2, streamID, t2); err != nil {
		t.Fatalf("insert newer det: %v", err)
	}
	checkLatest(7, 5, t2)

	// Deleting the newest frame cascades to survey_detections and restores previous latest.
	if _, err := pool.Exec(ctx, `DELETE FROM frames WHERE id=$1`, f2); err != nil {
		t.Fatalf("delete newest frame: %v", err)
	}
	checkLatest(3, 3, t1)

	// streams.updated_at must remain completely untouched.
	var afterUpdatedAt time.Time
	if err := pool.QueryRow(ctx, `SELECT updated_at FROM streams WHERE id=$1`, streamID).Scan(&afterUpdatedAt); err != nil {
		t.Fatalf("read stream updated_at: %v", err)
	}
	if !afterUpdatedAt.Equal(origUpdatedAt) {
		t.Fatalf("streams.updated_at mutated: %s -> %s", origUpdatedAt, afterUpdatedAt)
	}

	// Deleting remaining frames removes the stream_survey_latest row cleanly.
	if _, err := pool.Exec(ctx, `DELETE FROM frames WHERE id IN ($1, $2)`, f1, f0); err != nil {
		t.Fatalf("delete remaining frames: %v", err)
	}
	var count int
	if err := pool.QueryRow(ctx, `SELECT count(*) FROM stream_survey_latest WHERE stream_id=$1`, streamID).Scan(&count); err != nil {
		t.Fatalf("count latest: %v", err)
	}
	if count != 0 {
		t.Fatalf("expected 0 rows after deleting all frames, got %d", count)
	}
}

func TestJoinedAutovacuumTuningMigration(t *testing.T) {
	dsn := os.Getenv("STOARAMA_TEST_DATABASE_URL")
	if dsn == "" {
		t.Skip("set STOARAMA_TEST_DATABASE_URL")
	}
	ctx := context.Background()
	pool, err := pgxpool.New(ctx, dsn)
	if err != nil {
		t.Fatal(err)
	}
	defer pool.Close()
	conn, err := pool.Acquire(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Release()

	schema := fmt.Sprintf("joined_autovacuum_%d", time.Now().UnixNano())
	if _, err := conn.Exec(ctx, "CREATE SCHEMA "+schema); err != nil {
		t.Fatal(err)
	}
	defer conn.Exec(ctx, "DROP SCHEMA "+schema+" CASCADE")
	if _, err := conn.Exec(ctx, "SET search_path TO "+schema); err != nil {
		t.Fatal(err)
	}
	tables := []string{"recording_joined_media_sources", "recording_joined_hours", "recording_joined_artifacts"}
	for _, tbl := range tables {
		if _, err := conn.Exec(ctx, "CREATE TABLE "+tbl+"(id bigint)"); err != nil {
			t.Fatal(err)
		}
	}
	raw, err := os.ReadFile(filepath.Join("../../../infra/sql/migrations/0354_joined_autovacuum_tuning.sql"))
	if err != nil {
		t.Fatal(err)
	}
	if _, err := conn.Exec(ctx, string(raw)); err != nil {
		t.Fatalf("apply 0354 migration: %v", err)
	}
	for _, tbl := range tables {
		var opts []string
		if err := conn.QueryRow(ctx, `SELECT coalesce(c.reloptions, ARRAY[]::text[]) FROM pg_class c JOIN pg_namespace n ON n.oid=c.relnamespace WHERE n.nspname=$1 AND c.relname=$2`, schema, tbl).Scan(&opts); err != nil {
			t.Fatalf("read reloptions for %s: %v", tbl, err)
		}
		joined := strings.Join(opts, ",")
		if !strings.Contains(joined, "autovacuum_vacuum_insert_scale_factor=0.05") || !strings.Contains(joined, "autovacuum_vacuum_scale_factor=0.05") {
			t.Fatalf("unexpected reloptions for %s: %v", tbl, opts)
		}
	}
}
