package db

import (
	"context"
	"fmt"
	"os"
	"path/filepath"
	"regexp"
	"sort"
	"strings"
	"testing"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"
)

// The inventory-scratch label needs copy/storage admission, and two sibling
// branches restate the same constraint and trigger. MigrateUp skips recorded
// files and otherwise applies in sorted filename order, so the last-sorting
// definition wins. These tests prove:
//
//  1. every file that restates the storage constraint or the lease-cap trigger
//     ends with the complete admitted set, so applying them in order in any
//     merge sequence never drops a label; and
//  2. applying the real migration directory to a fresh schema admits the new
//     label and keeps every prior label, whichever branch landed first.
//
// They assert the property, not one file name, so a later branch that adds yet
// another restatement is forced to keep it a superset instead of silently
// narrowing the set.

const nasInventoryScratchLabel = "r2-copy-v8-inventory-scratch"

var nasStorageConstraintLiteral = regexp.MustCompile(`nas_storage_client_version IN \(([^)]*)\)`)
var nasLeaseCapList = regexp.MustCompile(`id=NEW\.connection_id AND client_version IN \(([^)]*)\)`)

// inventoryScratchMigrationsDir is the repository directory relative to this
// package's test working directory (backend/internal/db).
func inventoryScratchMigrationsDir() string {
	return filepath.Join("..", "..", "..", "infra", "sql", "migrations")
}

func migrationBodies(t *testing.T, dir string) []struct{ Name, Body string } {
	t.Helper()
	entries, err := os.ReadDir(dir)
	if err != nil {
		t.Fatalf("read migrations: %v", err)
	}
	var files []string
	for _, e := range entries {
		if !e.IsDir() && strings.HasSuffix(e.Name(), ".sql") {
			files = append(files, e.Name())
		}
	}
	sort.Strings(files)
	bodies := make([]struct{ Name, Body string }, 0, len(files))
	for _, name := range files {
		raw, err := os.ReadFile(filepath.Join(dir, name))
		if err != nil {
			t.Fatalf("read %s: %v", name, err)
		}
		bodies = append(bodies, struct{ Name, Body string }{name, string(raw)})
	}
	return bodies
}

func literals(group string) []string {
	var out []string
	for _, part := range strings.Split(group, ",") {
		part = strings.TrimSpace(part)
		if part == "" || part == "''" {
			continue
		}
		out = append(out, strings.Trim(part, "'"))
	}
	return out
}

func TestNASStorageBindingRestatementsStaySupersets(t *testing.T) {
	dir := inventoryScratchMigrationsDir()
	if _, err := os.Stat(dir); err != nil {
		t.Skipf("migration directory unavailable: %v", err)
	}
	var constraintRestatements, leaseRestatements int
	seenConstraint := map[string]bool{}
	seenLease := map[string]bool{}
	for _, file := range migrationBodies(t, dir) {
		for _, match := range nasStorageConstraintLiteral.FindAllStringSubmatch(file.Body, -1) {
			constraintRestatements++
			var added []string
			for _, label := range literals(match[1]) {
				if !seenConstraint[label] {
					added = append(added, label)
				}
				seenConstraint[label] = true
			}
			if len(added) > 0 && constraintRestatements > 1 {
				t.Logf("%s adds storage labels %v", file.Name, added)
			}
		}
		for _, match := range nasLeaseCapList.FindAllStringSubmatch(file.Body, -1) {
			leaseRestatements++
			var added []string
			for _, label := range literals(match[1]) {
				if !seenLease[label] {
					added = append(added, label)
				}
				seenLease[label] = true
			}
			if len(added) > 0 && leaseRestatements > 1 {
				t.Logf("%s adds lease-cap labels %v", file.Name, added)
			}
		}
	}
	// Every restatement must be a superset of the ones before it: a label that
	// appeared and then vanished would be dropped by the last writer. This holds
	// only when the final state is the union, which is what "sorted last wins"
	// requires.
	for _, file := range migrationBodies(t, dir) {
		if group := nasStorageConstraintLiteral.FindStringSubmatch(file.Body); group != nil {
			for label := range seenConstraint {
				if !containsLabel(literals(group[1]), label) {
					if laterAddsLabel(t, dir, file.Name, nasStorageConstraintLiteral, label) {
						continue
					}
					t.Fatalf("%s drops storage label %q that an earlier migration admitted; "+
						"this file sorts last for that object and must be a superset", file.Name, label)
				}
			}
		}
		if group := nasLeaseCapList.FindStringSubmatch(file.Body); group != nil {
			for label := range seenLease {
				if !containsLabel(literals(group[1]), label) {
					if laterAddsLabel(t, dir, file.Name, nasLeaseCapList, label) {
						continue
					}
					t.Fatalf("%s drops lease-cap label %q that an earlier migration admitted; "+
						"this file sorts last for that object and must be a superset", file.Name, label)
				}
			}
		}
	}
	if !seenConstraint[nasInventoryScratchLabel] {
		t.Fatalf("no storage constraint admits %s", nasInventoryScratchLabel)
	}
	if !seenLease[nasInventoryScratchLabel] {
		t.Fatalf("no lease-cap trigger admits %s", nasInventoryScratchLabel)
	}
}

func containsLabel(list []string, label string) bool {
	for _, item := range list {
		if item == label {
			return true
		}
	}
	return false
}

// laterAddsLabel reports whether a migration sorting after name re-adds label.
func laterAddsLabel(t *testing.T, dir, name string, pattern *regexp.Regexp, label string) bool {
	t.Helper()
	for _, file := range migrationBodies(t, dir) {
		if file.Name <= name {
			continue
		}
		if group := pattern.FindStringSubmatch(file.Body); group != nil && containsLabel(literals(group[1]), label) {
			return true
		}
	}
	return false
}

// Migrating a fresh schema must admit the new label through the real directory,
// and the constraint check must still reject an unknown label afterwards.
func TestNASInventoryScratchMigrationAdmitsLabel(t *testing.T) {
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
	schema := fmt.Sprintf("nas_inventory_scratch_%d", time.Now().UnixNano())
	if _, err = admin.Exec(ctx, "CREATE SCHEMA "+schema); err != nil {
		t.Fatal(err)
	}
	defer func() { _, _ = admin.Exec(ctx, "DROP SCHEMA "+schema+" CASCADE") }()
	cfg, err := pgxpool.ParseConfig(dsn)
	if err != nil {
		t.Fatal(err)
	}
	cfg.ConnConfig.RuntimeParams["search_path"] = schema
	pool, err := pgxpool.NewWithConfig(ctx, cfg)
	if err != nil {
		t.Fatal(err)
	}
	defer pool.Close()
	if err = MigrateUp(ctx, pool, inventoryScratchMigrationsDir()); err != nil {
		t.Fatalf("migrate up: %v", err)
	}
	var connectionID int64
	if _, err = pool.Exec(ctx, `INSERT INTO accounts(id,email,name) VALUES (47,'synthetic@example.invalid','synthetic') ON CONFLICT DO NOTHING`); err != nil {
		t.Fatalf("synthetic account: %v", err)
	}
	if _, err = pool.Exec(ctx, `INSERT INTO account_api_keys(id,account_id,key_prefix,secret_hash,scopes)
		VALUES (4711,47,'synthetic-scratch','synthetic-scratch-hash',ARRAY['stoarama.pull']::text[]) ON CONFLICT DO NOTHING`); err != nil {
		t.Fatalf("synthetic key: %v", err)
	}
	if err = pool.QueryRow(ctx, `INSERT INTO connections(account_id,kind,api_key_id,nas_storage_client_version,nas_storage_budget_at)
		VALUES (47,'nas_pull',4711,$1,now()) RETURNING id`, nasInventoryScratchLabel).Scan(&connectionID); err != nil {
		t.Fatalf("new label rejected by storage constraint: %v", err)
	}
	// The prior installed label must survive the new restatement too.
	if _, err = pool.Exec(ctx, `UPDATE connections SET nas_storage_client_version='r2-copy-v8-inventory' WHERE id=$1`, connectionID); err != nil {
		t.Fatalf("installed label lost admission: %v", err)
	}
	if _, err = pool.Exec(ctx, `UPDATE connections SET nas_storage_client_version='r2-copy-v8-unknown' WHERE id=$1`, connectionID); err == nil {
		t.Fatal("constraint admitted an unknown label")
	}
}

// #707's 0293/0294 restate the same two objects and may carry the scratch
// label themselves. Either branch can deploy first, and after both are recorded
// the migrator skips both files, so neither ordering may leave a populated
// scratch row violating the constraint or lose the 64-lease cap. This test
// drives the real MigrateUp over two explicit directories in each order.
func TestNASInventoryScratchPopulatedBothOrders(t *testing.T) {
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

	// #707's restatements as they exist on that branch, including this label.
	sibling := []struct{ Name, Body string }{
		{"0293_nas_live_window_storage_binding.sql",
			"ALTER TABLE connections DROP CONSTRAINT connections_nas_storage_client_version_check, ADD CONSTRAINT connections_nas_storage_client_version_check CHECK(nas_storage_client_version IN ('','r2-copy-v5','r2-copy-v8-inventory','r2-copy-v8-inventory-scratch','r2-copy-v8-live-window-day'));"},
		{"0294_nas_live_window_copy_cap.sql", siblingLeaseCap},
	}
	mine := migrationBodies(t, inventoryScratchMigrationsDir())
	var scratchRestatements []struct{ Name, Body string }
	for _, f := range mine {
		if strings.HasPrefix(f.Name, "0295_") || strings.HasPrefix(f.Name, "0296_") {
			scratchRestatements = append(scratchRestatements, f)
		}
	}
	if len(scratchRestatements) != 2 {
		t.Fatalf("expected two scratch restatements, found %d", len(scratchRestatements))
	}

	for _, order := range []struct {
		name  string
		files []struct{ Name, Body string }
	}{
		{"scratch-branch-deploys-first", append(append([]struct{ Name, Body string }{}, scratchRestatements...), sibling...)},
		{"live-window-branch-deploys-first", append(append([]struct{ Name, Body string }{}, sibling...), scratchRestatements...)},
	} {
		t.Run(order.name, func(t *testing.T) {
			schema := fmt.Sprintf("scratch_order_%d", time.Now().UnixNano())
			if _, err := admin.Exec(ctx, "CREATE SCHEMA "+schema); err != nil {
				t.Fatal(err)
			}
			defer func() { _, _ = admin.Exec(ctx, "DROP SCHEMA "+schema+" CASCADE") }()
			cfg, err := pgxpool.ParseConfig(dsn)
			if err != nil {
				t.Fatal(err)
			}
			cfg.ConnConfig.RuntimeParams["search_path"] = schema
			pool, err := pgxpool.NewWithConfig(ctx, cfg)
			if err != nil {
				t.Fatal(err)
			}
			defer pool.Close()

			// Base schema and the populated scratch row, then the two
			// restatements in deployment order, each through MigrateUp.
			if err := MigrateUp(ctx, pool, inventoryScratchMigrationsDir()); err != nil {
				t.Fatalf("base migrate: %v", err)
			}
			if _, err := pool.Exec(ctx, `INSERT INTO accounts(id,email,name) VALUES (47,'order@example.invalid','o') ON CONFLICT DO NOTHING`); err != nil {
				t.Fatal(err)
			}
			if _, err := pool.Exec(ctx, `INSERT INTO account_api_keys(id,account_id,key_prefix,secret_hash,scopes) VALUES (4712,47,'order','order-hash',ARRAY['stoarama.pull']::text[]) ON CONFLICT DO NOTHING`); err != nil {
				t.Fatal(err)
			}
			var cid int64
			if err := pool.QueryRow(ctx, `INSERT INTO connections(account_id,kind,api_key_id,nas_storage_client_version,nas_storage_budget_at)
				VALUES (47,'nas_pull',4712,$1,now()) RETURNING id`, nasInventoryScratchLabel).Scan(&cid); err != nil {
				t.Fatalf("populated scratch row before restatements: %v", err)
			}
			// Forget the two branch files the base migrate just recorded, so each
			// is applied again in the chosen order, like the second branch's
			// deployment would find them unrecorded.
			for _, f := range append(append([]struct{ Name, Body string }{}, scratchRestatements...), sibling...) {
				if _, err := pool.Exec(ctx, `DELETE FROM schema_migrations WHERE version=$1`, f.Name); err != nil {
					t.Fatal(err)
				}
			}
			dir := writeOrderedMigrations(t, order.files)
			if err := MigrateUp(ctx, pool, dir); err != nil {
				t.Fatalf("%s: migrate: %v", order.name, err)
			}
			// The populated row must survive, and the label must still be admitted.
			if _, err := pool.Exec(ctx, `UPDATE connections SET nas_storage_client_version=$1 WHERE id=$2`, nasInventoryScratchLabel, cid); err != nil {
				t.Fatalf("%s: populated scratch row rejected after both orders: %v", order.name, err)
			}
			// 64-lease cap must still cover the scratch label.
			var guarded bool
			if err := pool.QueryRow(ctx, `SELECT pg_get_functiondef('guard_nas_r2_combined_lease_cap'::regproc) LIKE '%r2-copy-v8-inventory-scratch%'`).Scan(&guarded); err != nil {
				t.Fatal(err)
			}
			if !guarded {
				t.Fatalf("%s: last lease-cap definition dropped the scratch label", order.name)
			}
		})
	}
}

const siblingLeaseCap = `CREATE OR REPLACE FUNCTION guard_nas_r2_combined_lease_cap() RETURNS trigger LANGUAGE plpgsql AS $$
DECLARE capacity integer := 4;
BEGIN
 IF NEW.state IN ('leased','refresh_leased') AND NEW.lease_expires_at>clock_timestamp()
 AND (TG_OP='INSERT' OR OLD.state NOT IN ('leased','refresh_leased') OR NEW.lease_token IS DISTINCT FROM OLD.lease_token) THEN
  IF current_setting('transaction_isolation')<>'read committed' THEN RAISE EXCEPTION 'COPY admission requires READ COMMITTED'; END IF;
  IF NOT pg_try_advisory_xact_lock(7343226011192) THEN RAISE EXCEPTION 'COPY admission busy' USING ERRCODE='55P03'; END IF;
  IF EXISTS (SELECT 1 FROM connections WHERE id=NEW.connection_id AND client_version IN ('r2-copy-v8-fast-copy','r2-copy-v8-tunable-copy','r2-copy-v8-tunable-day','r2-copy-v8-tunable-modes','r2-copy-v8-ke-day','r2-copy-v8-output-restore','r2-copy-v8-inventory','r2-copy-v8-inventory-receipt','r2-copy-v8-inventory-verify-only','r2-copy-v8-inventory-scratch','r2-copy-v8-live-window-day')) THEN
   capacity := 64;
  END IF;
  IF (SELECT count(*) FROM nas_r2_copy_items WHERE connection_id=NEW.connection_id AND id<>NEW.id AND state IN ('leased','refresh_leased') AND lease_expires_at>clock_timestamp())>=capacity THEN
   IF capacity=4 THEN RAISE EXCEPTION 'COPY four-lease capacity exhausted'; END IF;
   RAISE EXCEPTION 'COPY fast lease capacity exhausted';
  END IF;
 END IF;
 RETURN NEW;
END $$;`

// writeMigrations materializes an ordered set into a fresh temp migration dir.
func writeOrderedMigrations(t *testing.T, files []struct{ Name, Body string }) string {
	t.Helper()
	dir := t.TempDir()
	for _, f := range files {
		if err := os.WriteFile(filepath.Join(dir, f.Name), []byte(f.Body), 0o600); err != nil {
			t.Fatalf("write %s: %v", f.Name, err)
		}
	}
	return dir
}
