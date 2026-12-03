package kearchive

import (
	"context"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
)

const migration = "0316_ke_archive_registration.sql"

func applyTestMigration(t *testing.T, pool *pgxpool.Pool, name string) error {
	t.Helper()
	body, err := os.ReadFile(filepath.Join("..", "..", "..", "infra", "sql", "migrations", name))
	if err != nil {
		t.Fatal(err)
	}
	tx, err := pool.Begin(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	defer tx.Rollback(context.Background())
	if _, err = tx.Exec(context.Background(), string(body)); err != nil {
		return err
	}
	return tx.Commit(context.Background())
}
func catalogFixture(t *testing.T, f fixture) *pgxpool.Pool {
	t.Helper()
	// Dedicated disposable schema in the established test database; never use
	// config.Load, DATABASE_URL, or any production environment.
	dsn := strings.TrimSpace(os.Getenv("STOARAMA_TEST_DATABASE_URL"))
	if dsn == "" {
		t.Skip("set STOARAMA_TEST_DATABASE_URL")
	}
	ctx := context.Background()
	admin, err := pgxpool.New(ctx, dsn)
	if err != nil {
		t.Fatal(err)
	}
	schema := pgx.Identifier{fmt.Sprintf("ke_archive_test_%d", time.Now().UnixNano())}.Sanitize()
	if _, err = admin.Exec(ctx, "CREATE SCHEMA "+schema); err != nil {
		admin.Close()
		t.Fatal(err)
	}
	cfg, err := pgxpool.ParseConfig(dsn)
	if err != nil {
		t.Fatal(err)
	}
	cfg.ConnConfig.RuntimeParams["search_path"] = strings.Trim(schema, `"`)
	pool, err := pgxpool.NewWithConfig(ctx, cfg)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		pool.Close()
		_, _ = admin.Exec(context.Background(), "DROP SCHEMA "+schema+" CASCADE")
		admin.Close()
	})
	if _, err = pool.Exec(ctx, `
 CREATE TABLE streams(id bigint PRIMARY KEY,local_timezone text);
 CREATE TABLE recordings(id bigint PRIMARY KEY,stream_id bigint REFERENCES streams(id),account_id bigint,cron_timezone text,clip_duration_sec integer);
 CREATE TABLE nas_media_keep20_windows(stream_id bigint PRIMARY KEY,keep_everything bool);
 CREATE TABLE recording_clips(id bigint PRIMARY KEY,recording_id bigint REFERENCES recordings(id),recording_job_id bigint,
 capture_sequence bigint,capture_attempt_id uuid,capture_lease_token uuid,endpoint text,bucket text,object_key text,size_bytes bigint,sha256 text,etag text,
 clip_start_at timestamptz,clip_end_at timestamptz,audio_present bool,purged_at timestamptz,display_path text);
 CREATE TABLE recording_collation_hours(id bigint PRIMARY KEY,recording_id bigint);
 CREATE TABLE recording_collation_outputs(id bigint PRIMARY KEY,collation_hour_id bigint,object_key text,source_clip_ids bigint[],start_at timestamptz,end_at timestamptz,nas_relative_path text,sha256 text,size_bytes bigint,r2_verified_at timestamptz);
 CREATE TABLE r2_retirement_writer_fences(bucket text,endpoint_sha256 text,activated_at timestamptz NOT NULL DEFAULT '2026-11-10T00:00:00Z',drain_not_before timestamptz NOT NULL DEFAULT '2026-11-17T00:02:00Z');
 CREATE TABLE r2_object_retirements(kind text,source_id bigint,bucket text,object_key text);
 CREATE TABLE r2_retirement_reservations(bucket text,object_key text);
 CREATE TABLE r2_inverse_intents(bucket text,object_key text);
 CREATE TABLE r2_inverse_events(bucket text,object_key text,event text);
 CREATE TABLE r2_inverse_attempts(bucket text,object_key text);
 CREATE TABLE r2_keep28_intents(bucket text,object_key text);
 CREATE TABLE r2_keep28_events(bucket text,object_key text,event text);
 CREATE TABLE r2_keep28_attempts(bucket text,object_key text);
 CREATE TABLE r2_nonraw_intents(bucket text,object_key text);
 CREATE TABLE r2_nonraw_events(bucket text,object_key text,event text);
 CREATE TABLE nas_stitch_r2_stage_objects(id bigint,bucket text,object_key text);
 CREATE TABLE nas_stitch_r2_stage_retirements(object_id bigint,absence_observed_at timestamptz);
 CREATE TABLE nas_cleanup_ke_survivor_covers(clip_id bigint);
 CREATE TABLE nas_cleanup_frozen_streams(plan_id bigint,stream_id bigint);
 CREATE TABLE nas_cleanup_source_holds(plan_id bigint,clip_id bigint);
 CREATE TABLE nas_cleanup_plans(id bigint,mode text,approved_until timestamptz);
 CREATE TABLE nas_cleanup_items(plan_id bigint,delete_ever_issued bool,updated_at timestamptz);
 CREATE TABLE storage_survivor_reservations(id bigint);
 INSERT INTO streams VALUES(10,'Europe/Rome');
 INSERT INTO recordings VALUES(428,10,47,'Europe/Rome',60);
 INSERT INTO nas_media_keep20_windows VALUES(10,true);
 `); err != nil {
		t.Fatal(err)
	}
	// Use the existing owner-prefix admission and purge trigger, not a fake
	// protection. Then use the exact current function bodies from 0225/0262.
	if err = applyTestMigration(t, pool, "0220_r2_owner_keep_prefixes.sql"); err != nil {
		t.Fatal(err)
	}
	for _, z := range []struct{ file, begin, end string }{
		{"0225_r2_delivery_exemptions.sql", "CREATE OR REPLACE FUNCTION guard_r2_owner_keep_admission()", "END $$;"},
		{"0262_collation_v2_recovery_scope.sql", "CREATE FUNCTION collation_v2_recovery_retirement_pending(k text)", "$$;"},
		{"0167_nas_cleanup_dryruns.sql", "CREATE FUNCTION nas_cleanup_reference_fenced(clip bigint)", "$$;"},
		{"0201_r2_inverse_intents.sql", "CREATE TABLE r2_inverse_ke_epoch", "-- Intent/event history"},
	} {
		// The migration names are checked below against the real tree.
		body, err := os.ReadFile(filepath.Join("..", "..", "..", "infra", "sql", "migrations", z.file))
		if err != nil {
			t.Fatal(err)
		}
		raw := string(body)
		i := strings.Index(raw, z.begin)
		if i < 0 {
			t.Fatal(z.begin)
		}
		j := strings.Index(raw[i:], z.end)
		if j < 0 {
			t.Fatal(z.end)
		}
		if _, err = pool.Exec(ctx, raw[i:i+j+len(z.end)]); err != nil {
			t.Fatal(err)
		}
	}
	if err = applyTestMigration(t, pool, "0212_r2_classifier_input_epoch.sql"); err != nil {
		t.Fatal(err)
	}
	if _, err = pool.Exec(ctx, `INSERT INTO r2_retirement_writer_fences(bucket,endpoint_sha256) VALUES($1,$2)`, Bucket, f.b.EndpointSHA256); err != nil {
		t.Fatal(err)
	}
	for _, c := range f.r.Unit.Clips {
		if _, err = pool.Exec(ctx, `INSERT INTO recording_clips(id,recording_id,recording_job_id,capture_sequence,capture_lease_token,endpoint,bucket,object_key,size_bytes,sha256,etag,clip_start_at,clip_end_at,audio_present)
 VALUES($1,428,$2,$3,$4::text::uuid,'https://test.example',$5,$6,$7,$8,$9,$10,$11,$12)`, c.ClipID, c.RecordingJobID, c.CaptureSequence, testLease, Bucket, c.ObjectKey, c.SizeBytes, c.SHA256, c.ETag, time.UnixMicro(c.StartUS), time.UnixMicro(c.EndUS), c.AudioPresent); err != nil {
			t.Fatal(err)
		}
	}
	return pool
}
func requireCounts(t *testing.T, pool *pgxpool.Pool, want [7]int) {
	t.Helper()
	var got [7]int
	err := pool.QueryRow(context.Background(), `SELECT (SELECT count(*) FROM ke_archive_batches),
 (SELECT count(*) FROM ke_archive_units),(SELECT count(*) FROM ke_archive_parts),(SELECT count(*) FROM ke_archive_unit_sources),
 (SELECT count(*) FROM recording_collation_outputs),(SELECT count(*) FROM nas_cleanup_ke_survivor_covers),(SELECT count(*) FROM storage_survivor_reservations)`).Scan(&got[0], &got[1], &got[2], &got[3], &got[4], &got[5], &got[6])
	if err != nil || got != want {
		t.Fatalf("counts %v want %v: %v", got, want, err)
	}
}
func TestRegistrationCatalogAtomicReplayAndProtection(t *testing.T) {
	f := makeFixture(t)
	raw := f.bundle(t)
	pool := catalogFixture(t, f)
	ctx := context.Background()
	if _, err := Register(ctx, pool, f.store, raw, Digest(raw), false, ""); err == nil || f.store.headCalls != 0 {
		t.Fatal("missing owner-prefix/schema must refuse before R2 access")
	}
	// The owner-prefix migration must refuse pending retirement rather than
	// creating a hold after a DELETE has already been admitted.
	key := f.r.Parts[0].Object.Key
	if _, err := pool.Exec(ctx, `INSERT INTO r2_retirement_reservations VALUES($1,$2)`, Bucket, key); err != nil {
		t.Fatal(err)
	}
	if err := applyTestMigration(t, pool, migration); err == nil || !strings.Contains(err.Error(), "pending R2 retirement") {
		t.Fatalf("unsafe hold migration: %v", err)
	}
	if _, err := pool.Exec(ctx, `DELETE FROM r2_retirement_reservations`); err != nil {
		t.Fatal(err)
	} // disposable test fixture only
	if err := applyTestMigration(t, pool, migration); err != nil {
		t.Fatal(err)
	}
	for _, k := range []string{key, f.r.Parts[0].Proof.Key, f.p.incident.Keys[0]} {
		var held bool
		if err := pool.QueryRow(ctx, `SELECT r2_owner_keep_held($1,$2)`, Bucket, k).Scan(&held); err != nil || !held {
			t.Fatal("prefix hold", err)
		}
		if _, err := pool.Exec(ctx, `INSERT INTO r2_retirement_reservations VALUES($1,$2)`, Bucket, k); err == nil {
			t.Fatal("protected key retirement admitted")
		}
	}
	rep, err := Register(ctx, pool, f.store, raw, Digest(raw), false, "")
	if err != nil {
		t.Fatal(err)
	}
	if rep.Disposition != "dry_run_verified_not_registered" || rep.BatchID != 0 {
		t.Fatal(rep)
	}
	requireCounts(t, pool, [7]int{})
	// Deliberately abort the final source insert. Earlier batch/unit/part/first
	// source rows must roll back too.
	if _, err = pool.Exec(ctx, `CREATE FUNCTION test_abort_source() RETURNS trigger LANGUAGE plpgsql AS $$ BEGIN IF NEW.ordinal=3 THEN RAISE EXCEPTION 'test fault'; END IF; RETURN NEW; END $$;
 CREATE TRIGGER test_abort_source BEFORE INSERT ON ke_archive_unit_sources FOR EACH ROW EXECUTE FUNCTION test_abort_source()`); err != nil {
		t.Fatal(err)
	}
	if _, err = Register(ctx, pool, f.store, raw, Digest(raw), true, "review/test"); err == nil {
		t.Fatal("fault committed")
	}
	requireCounts(t, pool, [7]int{})
	if _, err = pool.Exec(ctx, `DROP TRIGGER test_abort_source ON ke_archive_unit_sources`); err != nil {
		t.Fatal(err)
	}
	rep, err = Register(ctx, pool, f.store, raw, Digest(raw), true, "review/test")
	if err != nil {
		t.Fatal(err)
	}
	if rep.Disposition != "registered_archive_only" || rep.BatchID == 0 || rep.Units[0].Parts[0].ID == 0 {
		t.Fatal(rep)
	}
	requireCounts(t, pool, [7]int{1, 1, 1, 3, 0, 0, 0})
	replay, err := Register(ctx, pool, f.store, raw, Digest(raw), true, "review/test")
	if err != nil || replay.Disposition != "already_registered_archive_only" || replay.BatchID != rep.BatchID || replay.Units[0].Parts[0].ID != rep.Units[0].Parts[0].ID {
		t.Fatal(replay, err)
	}
	// A changed exact bundle, even of the same receipt, is not a replay.
	alt := append(append([]byte{}, raw...), '\n')
	if _, err = Register(ctx, pool, f.store, alt, Digest(alt), true, "review/test"); err == nil {
		t.Fatal("different bundle replay")
	}
	for _, stmt := range []string{
		"UPDATE ke_archive_parts SET kind=kind", "DELETE FROM ke_archive_units", "TRUNCATE ke_archive_unit_sources",
		"DELETE FROM ke_archive_incident_clips", "INSERT INTO ke_archive_incident_keys VALUES('new')",
		"INSERT INTO ke_archive_releases VALUES('aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa','mac-homebrew-9.0.2_1')",
		"DELETE FROM recording_clips WHERE id=100",
		"DELETE FROM r2_owner_keep_prefixes WHERE prefix='joined/ke-no-clock-e5-20261130/'",
	} {
		if _, err = pool.Exec(ctx, stmt); err == nil {
			t.Fatalf("mutable evidence accepted %s", stmt)
		}
	}
	requireCounts(t, pool, [7]int{1, 1, 1, 3, 0, 0, 0})
	// Replay must re-verify R2 rather than return a stale receipt.
	delete(f.store.heads, key)
	if _, err = Register(ctx, pool, f.store, raw, Digest(raw), false, ""); err == nil {
		t.Fatal("replayed without live identity")
	}
}
func TestRegistrationCatalogRefusals(t *testing.T) {
	f := makeFixture(t)
	raw := f.bundle(t)
	pool := catalogFixture(t, f)
	ctx := context.Background()
	if err := applyTestMigration(t, pool, migration); err != nil {
		t.Fatal(err)
	}
	for _, x := range []struct{ set, undo string }{
		{"DELETE FROM r2_retirement_writer_fences", "INSERT INTO r2_retirement_writer_fences(bucket,endpoint_sha256) VALUES('stoarama','" + f.b.EndpointSHA256 + "')"},
		{"UPDATE recording_clips SET purged_at=now() WHERE id=100", "UPDATE recording_clips SET purged_at=NULL WHERE id=100"},
		{"UPDATE recording_clips SET size_bytes=101 WHERE id=100", "UPDATE recording_clips SET size_bytes=100 WHERE id=100"},
		{"UPDATE nas_media_keep20_windows SET keep_everything=false", "UPDATE nas_media_keep20_windows SET keep_everything=true"},
		{"INSERT INTO nas_cleanup_frozen_streams VALUES(1,10)", "DELETE FROM nas_cleanup_frozen_streams"},
		{"INSERT INTO nas_cleanup_plans VALUES(1,'enabled',now()+interval '1 hour'); INSERT INTO nas_cleanup_source_holds VALUES(1,100)", "DELETE FROM nas_cleanup_source_holds; DELETE FROM nas_cleanup_plans"},
	} {
		if _, err := pool.Exec(ctx, x.set); err != nil {
			t.Fatal(err)
		}
		if _, err := Register(ctx, pool, f.store, raw, Digest(raw), true, "test"); err == nil {
			t.Fatal("admitted changed catalog")
		}
		requireCounts(t, pool, [7]int{})
		if _, err := pool.Exec(ctx, x.undo); err != nil {
			t.Fatal(err)
		}
	}
	// Database independently refuses incident source/key, even outside CLI.
	// Use the real insert path with mutated in-memory validated evidence and
	// bypass Go validation only inside this disposable negative test.
	v, err := ParseBundle(raw, Digest(raw), f.p)
	if err != nil {
		t.Fatal(err)
	}
	if err = VerifyR2(ctx, f.store, &v, f.p); err != nil {
		t.Fatal(err)
	}
	for _, id := range f.p.incident.ClipIDs {
		changed := v
		changed.Units = append([]VerifiedUnit{}, v.Units...)
		u := &changed.Units[0]
		u.Receipt.Unit.Clips = append([]Clip{}, u.Receipt.Unit.Clips...)
		u.Receipt.Unit.Clips[2].ClipID = id
		rep := reportFor(changed)
		err = withTx(ctx, pool, true, func(tx pgx.Tx) error {
			var err error
			rep.Fence, err = readFence(ctx, tx, v.Bundle)
			if err != nil {
				return err
			}
			return insertBatch(ctx, tx, changed, "test", &rep)
		})
		if err == nil || !strings.Contains(err.Error(), "permanent incident source") {
			t.Fatalf("incident source guard %d: %v", id, err)
		}
	}
	for _, key := range f.p.incident.Keys {
		changed := v
		changed.Units = append([]VerifiedUnit{}, v.Units...)
		u := &changed.Units[0]
		u.Receipt.Parts = append([]Part{}, u.Receipt.Parts...)
		if strings.HasSuffix(key, ".mp4") {
			u.Receipt.Parts[0].Object.Key = key
		} else {
			u.Receipt.Parts[0].Proof.Key = key
		}
		rep := reportFor(changed)
		err = withTx(ctx, pool, true, func(tx pgx.Tx) error {
			var err error
			rep.Fence, err = readFence(ctx, tx, v.Bundle)
			if err != nil {
				return err
			}
			return insertBatch(ctx, tx, changed, "test", &rep)
		})
		if err == nil || !strings.Contains(err.Error(), "permanent incident key") {
			t.Fatalf("incident key guard %s: %v", key, err)
		}
	}
	requireCounts(t, pool, [7]int{})
}

func TestRegistrationCatalogContentionAndFenceGeneration(t *testing.T) {
	f := makeFixture(t)
	raw := f.bundle(t)
	pool := catalogFixture(t, f)
	ctx := context.Background()
	if err := applyTestMigration(t, pool, migration); err != nil {
		t.Fatal(err)
	}
	// Existing epoch and cleanup activation lock holders must not make the
	// registration wait while holding other locks or commit a partial batch.
	for _, sql := range []string{
		"SELECT epoch FROM r2_inverse_ke_epoch FOR UPDATE",
		"SELECT pg_advisory_xact_lock(7343226011101)",
		"SELECT id FROM recording_clips WHERE id=100 FOR UPDATE",
	} {
		tx, err := pool.Begin(ctx)
		if err != nil {
			t.Fatal(err)
		}
		if _, err = tx.Exec(ctx, sql); err != nil {
			tx.Rollback(ctx)
			t.Fatal(err)
		}
		_, err = Register(ctx, pool, f.store, raw, Digest(raw), true, "test")
		tx.Rollback(ctx)
		if err == nil {
			t.Fatalf("busy guard accepted: %s", sql)
		}
		requireCounts(t, pool, [7]int{})
	}
	// A different activation of the same bucket/endpoint while R2 verification
	// is in flight cannot pass the final transaction.
	f.store.onHead = func() {
		if _, err := pool.Exec(ctx, `UPDATE r2_retirement_writer_fences SET activated_at=activated_at+interval '1 second',drain_not_before=drain_not_before+interval '1 second'`); err != nil {
			t.Fatal(err)
		}
	}
	if _, err := Register(ctx, pool, f.store, raw, Digest(raw), true, "test"); err == nil || !strings.Contains(err.Error(), "fence generation") {
		t.Fatalf("fence transition accepted: %v", err)
	}
	requireCounts(t, pool, [7]int{})
	// Hold the exact existing 0212 epoch barrier in the final transaction; an
	// actual competing collation output insertion and source catalog mutation
	// on a second connection must refuse rather than slip past validation.
	v, err := ParseBundle(raw, Digest(raw), f.p)
	if err != nil {
		t.Fatal(err)
	}
	if err = VerifyR2(ctx, f.store, &v, f.p); err != nil {
		t.Fatal(err)
	}
	rep := reportFor(v)
	err = withTx(ctx, pool, true, func(tx pgx.Tx) error {
		var err error
		rep.Fence, err = readFence(ctx, tx, v.Bundle)
		if err != nil {
			return err
		}
		if _, err = tx.Exec(ctx, `SELECT ke_archive_lock_catalog($1,$2,$3,$4)`, Bucket, v.Bundle.EndpointSHA256, rep.Fence.ActivatedAt, rep.Fence.DrainNotBefore); err != nil {
			return err
		}
		if err = checkCatalog(ctx, tx, v, true); err != nil {
			return err
		}
		if _, err = pool.Exec(ctx, `INSERT INTO recording_collation_outputs(id,collation_hour_id,object_key,source_clip_ids,start_at,end_at) VALUES(1,1,'joined/competing.mp4',ARRAY[100,101]::bigint[],now(),now()+interval '1 hour')`); err == nil {
			return fmt.Errorf("competing collation bypassed the exact epoch barrier")
		}
		if _, err = pool.Exec(ctx, `UPDATE recording_clips SET size_bytes=size_bytes+1 WHERE id=100`); err == nil {
			return fmt.Errorf("source mutation bypassed the exact epoch barrier")
		}
		return insertBatch(ctx, tx, v, "test", &rep)
	})
	if err != nil {
		t.Fatal(err)
	}
	requireCounts(t, pool, [7]int{1, 1, 1, 3, 0, 0, 0})
}
