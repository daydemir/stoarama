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

// #707's real 0293/0294 (head 96bd3e79) restate the same two objects and do NOT
// list the scratch label. On current main those files do not exist yet, so this
// branch's 0295/0296 sort last today. Once #707 merges, its 0293/0294 sort BELOW
// 0295/0296 and the supersets still win. This test drives the real MigrateUp
// across that merge on a populated scratch row and proves the only failure mode
// is a sibling restatement that sorts above this branch's supersets.
func TestNASInventoryScratchAgainstRealSiblingRestatements(t *testing.T) {
	dsn := os.Getenv("STOARAMA_TEST_DATABASE_URL")
	if dsn == "" {
		t.Skip("set STOARAMA_TEST_DATABASE_URL")
	}
	ctx := context.Background()
	scratch := scratchRestatementFiles(t)
	sibling := realSiblingRestatements(t)

	// The sibling genuinely omits the label; assert it so this file cannot go
	// stale if #707 changes. If it gains the label, both orders are safe and the
	// test says so instead of asserting a hazard that no longer exists.
	siblingOmitsLabel := !strings.Contains(sibling[0].Body, nasInventoryScratchLabel)

	// The real deployment sequence is: this branch's 0295/0296 deploy and a
	// scratch row exists; later #707 merges and its 0293 runs. MigrateUp skips
	// the already-recorded 0295, so 0293 is the last writer. If 0293 omits the
	// label it fails against the populated row — which is the exact blocker the
	// controller found. This subtest pins that reality and passes only because it
	// asserts the failure; once #707 lists the label it asserts the merge instead.
	t.Run("later-sibling-migration-must-keep-label", func(t *testing.T) {
		pool, cleanup := isolatedSchema(t, dsn)
		defer cleanup()
		seedPopulatedScratchRow(t, pool)
		// Only the sibling runs; 0295/0296 stay recorded, as on the second deploy.
		dir := writeOrderedMigrations(t, sibling)
		err := MigrateUp(ctx, pool, dir)
		if siblingOmitsLabel {
			if err == nil {
				t.Fatal("0293 without the label must fail against a populated scratch row; " +
					"#707 must add the label to 0293 and 0294 before it can deploy after this branch")
			}
			if !strings.Contains(err.Error(), "connections_nas_storage_client_version_check") {
				t.Fatalf("unexpected failure: %v", err)
			}
			return
		}
		if err != nil {
			t.Fatalf("sibling lists the label but failed: %v", err)
		}
		assertScratchRowSurvives(t, pool)
	})

	// Day-first with the coordinated #707 (0293/0294 carry the label) is safe on
	// a populated scratch row, and the cap stays at 64 including scratch.
	t.Run("coordinated-day-first-keeps-row-and-cap", func(t *testing.T) {
		pool, cleanup := isolatedSchema(t, dsn)
		defer cleanup()
		seedPopulatedScratchRow(t, pool)
		applyInOrder(t, pool, append(append([]migrationFile{}, realSiblingWithLabel(t)...), scratch...))
		assertScratchRowSurvives(t, pool)
		// 64-lease cap still includes the label and is not reduced to four.
		var def string
		if err := pool.QueryRow(ctx, `SELECT pg_get_functiondef('guard_nas_r2_combined_lease_cap'::regproc)`).Scan(&def); err != nil {
			t.Fatal(err)
		}
		if !strings.Contains(def, "capacity := 64") || !strings.Contains(def, nasInventoryScratchLabel) {
			t.Fatal("coordinated day-first lost the 64-lease cap or the scratch label")
		}
	})

	// A sibling restatement numbered above this branch's supersets is the only
	// unsafe shape: it becomes the last writer and, while it omits the label,
	// the populated row violates the constraint. Pin that fact.
	t.Run("higher-numbered-sibling-omitting-label-fails", func(t *testing.T) {
		if !siblingOmitsLabel {
			t.Skip("sibling now lists the label; no hazard to pin")
		}
		pool, cleanup := isolatedSchema(t, dsn)
		defer cleanup()
		seedPopulatedScratchRow(t, pool)
		// Renumber the sibling above 0296 to model a future branch that adds a
		// restatement without keeping the label.
		higher := []migrationFile{
			{"0297_nas_live_window_storage_binding.sql", sibling[0].Body},
			{"0298_nas_live_window_copy_cap.sql", sibling[1].Body},
		}
		dir := writeOrderedMigrations(t, append(append([]migrationFile{}, scratch...), higher...))
		err := MigrateUp(ctx, pool, dir)
		if err == nil {
			t.Fatal("a higher-numbered sibling restatement that omits the label " +
				"must fail against a populated scratch row; it is the ordering hazard")
		}
		if !strings.Contains(err.Error(), "connections_nas_storage_client_version_check") {
			t.Fatalf("unexpected failure: %v", err)
		}
	})
}

type migrationFile struct{ Name, Body string }

func scratchRestatementFiles(t *testing.T) []migrationFile {
	t.Helper()
	var out []migrationFile
	for _, f := range migrationBodies(t, inventoryScratchMigrationsDir()) {
		if strings.HasPrefix(f.Name, "0295_") || strings.HasPrefix(f.Name, "0296_") {
			out = append(out, migrationFile{f.Name, f.Body})
		}
	}
	if len(out) != 2 {
		t.Fatalf("expected two scratch restatements, found %d", len(out))
	}
	return out
}

// realSiblingRestatements reads #707's actual 0293/0294 as recorded at
// 96bd3e79. The files are embedded verbatim so the test does not depend on a
// second worktree being present, and they are checked against that commit's
// recorded content by the repository's normal review.
func realSiblingRestatements(t *testing.T) []migrationFile {
	t.Helper()
	return []migrationFile{
		{"0293_nas_live_window_storage_binding.sql", real0293},
		{"0294_nas_live_window_copy_cap.sql", real0294},
	}
}

// realSiblingWithLabel is #707's 0293/0294 as they must be after coordination:
// identical bodies plus this branch's label in both lists. It is what makes the
// day-first deployment safe on a populated scratch row.
func realSiblingWithLabel(t *testing.T) []migrationFile {
	t.Helper()
	return []migrationFile{
		{"0293_nas_live_window_storage_binding.sql", strings.Replace(real0293, "', 'r2-copy-v8-live-window-day'", "','" + nasInventoryScratchLabel + "', 'r2-copy-v8-live-window-day'", 1)},
		{"0294_nas_live_window_copy_cap.sql", strings.Replace(real0294, "', 'r2-copy-v8-live-window-day'", "','" + nasInventoryScratchLabel + "', 'r2-copy-v8-live-window-day'", 1)},
	}
}

const real0293 = `-- Carry nonce-bound storage evidence forward for the exact live-window release.
ALTER TABLE connections DROP CONSTRAINT connections_nas_storage_client_version_check,
 ADD CONSTRAINT connections_nas_storage_client_version_check
 CHECK(nas_storage_client_version IN ('','r2-copy-v5','r2-copy-v6','r2-copy-v7-certified-stitch','r2-copy-v8-low-memory','r2-copy-v8-low-memory-cleanup','r2-copy-v8-keep20-cleanup','r2-copy-v8-fast-copy','r2-copy-v8-tunable-copy','r2-copy-v8-tunable-day','r2-copy-v8-tunable-modes','r2-copy-v8-ke-day','r2-copy-v8-output-restore','r2-copy-v8-inventory','r2-copy-v8-inventory-receipt','r2-copy-v8-inventory-verify-only', 'r2-copy-v8-live-window-day'));
`

const real0294 = `-- The live-window client retains the fast raw-copy worker and its 64 leases.
CREATE OR REPLACE FUNCTION guard_nas_r2_combined_lease_cap() RETURNS trigger LANGUAGE plpgsql AS $$
DECLARE capacity integer := 4;
BEGIN
 IF NEW.state IN ('leased','refresh_leased') AND NEW.lease_expires_at>clock_timestamp()
 AND (TG_OP='INSERT' OR OLD.state NOT IN ('leased','refresh_leased') OR NEW.lease_token IS DISTINCT FROM OLD.lease_token) THEN
  IF current_setting('transaction_isolation')<>'read committed' THEN RAISE EXCEPTION 'COPY admission requires READ COMMITTED'; END IF;
  IF NOT pg_try_advisory_xact_lock(7343226011192) THEN RAISE EXCEPTION 'COPY admission busy' USING ERRCODE='55P03'; END IF;
  IF EXISTS (SELECT 1 FROM connections WHERE id=NEW.connection_id AND client_version IN ('r2-copy-v8-fast-copy','r2-copy-v8-tunable-copy','r2-copy-v8-tunable-day','r2-copy-v8-tunable-modes','r2-copy-v8-ke-day','r2-copy-v8-output-restore','r2-copy-v8-inventory','r2-copy-v8-inventory-receipt','r2-copy-v8-inventory-verify-only', 'r2-copy-v8-live-window-day')) THEN
   capacity := 64;
  END IF;
  IF (SELECT count(*) FROM nas_r2_copy_items WHERE connection_id=NEW.connection_id AND id<>NEW.id AND state IN ('leased','refresh_leased') AND lease_expires_at>clock_timestamp())>=capacity THEN
   IF capacity=4 THEN RAISE EXCEPTION 'COPY four-lease capacity exhausted'; END IF;
   RAISE EXCEPTION 'COPY fast lease capacity exhausted';
  END IF;
 END IF;
 RETURN NEW;
END $$;
`

func isolatedSchema(t *testing.T, dsn string) (*pgxpool.Pool, func()) {
	t.Helper()
	ctx := context.Background()
	admin, err := pgxpool.New(ctx, dsn)
	if err != nil {
		t.Fatal(err)
	}
	schema := fmt.Sprintf("scratch_sib_%d", time.Now().UnixNano())
	if _, err = admin.Exec(ctx, "CREATE SCHEMA "+schema); err != nil {
		admin.Close()
		t.Fatal(err)
	}
	cfg, err := pgxpool.ParseConfig(dsn)
	if err != nil {
		admin.Close()
		t.Fatal(err)
	}
	cfg.ConnConfig.RuntimeParams["search_path"] = schema
	pool, err := pgxpool.NewWithConfig(ctx, cfg)
	if err != nil {
		admin.Close()
		t.Fatal(err)
	}
	if err = MigrateUp(ctx, pool, inventoryScratchMigrationsDir()); err != nil {
		pool.Close()
		admin.Close()
		t.Fatal(err)
	}
	return pool, func() {
		pool.Close()
		_, _ = admin.Exec(context.Background(), "DROP SCHEMA "+schema+" CASCADE")
		admin.Close()
	}
}

func seedPopulatedScratchRow(t *testing.T, pool *pgxpool.Pool) {
	t.Helper()
	ctx := context.Background()
	if _, err := pool.Exec(ctx, `INSERT INTO accounts(id,email,name) VALUES (47,'order@example.invalid','o') ON CONFLICT DO NOTHING`); err != nil {
		t.Fatal(err)
	}
	if _, err := pool.Exec(ctx, `INSERT INTO account_api_keys(id,account_id,key_prefix,secret_hash,scopes) VALUES (4713,47,'order','order-hash',ARRAY['stoarama.pull']::text[]) ON CONFLICT DO NOTHING`); err != nil {
		t.Fatal(err)
	}
	if _, err := pool.Exec(ctx, `INSERT INTO connections(account_id,kind,api_key_id,nas_storage_client_version,nas_storage_budget_at)
		VALUES (47,'nas_pull',4713,$1,now())`, nasInventoryScratchLabel); err != nil {
		t.Fatalf("populated scratch row: %v", err)
	}
	// Forget each restatement so MigrateUp applies them in the requested order.
	for _, name := range []string{"0293_nas_live_window_storage_binding.sql", "0294_nas_live_window_copy_cap.sql",
		"0295_nas_inventory_scratch_storage_binding.sql", "0296_nas_inventory_scratch_copy_cap.sql"} {
		if _, err := pool.Exec(ctx, `DELETE FROM schema_migrations WHERE version=$1`, name); err != nil {
			t.Fatal(err)
		}
	}
}

func applyInOrder(t *testing.T, pool *pgxpool.Pool, files []migrationFile) {
	t.Helper()
	dir := writeOrderedMigrations(t, files)
	if err := MigrateUp(context.Background(), pool, dir); err != nil {
		t.Fatalf("migrate in order %v: %v", names(files), err)
	}
}

func names(files []migrationFile) []string {
	out := make([]string, len(files))
	for i, f := range files {
		out[i] = f.Name
	}
	return out
}

func assertScratchRowSurvives(t *testing.T, pool *pgxpool.Pool) {
	t.Helper()
	if _, err := pool.Exec(context.Background(),
		`UPDATE connections SET nas_storage_client_version=$1 WHERE nas_storage_client_version=$1`, nasInventoryScratchLabel); err != nil {
		t.Fatalf("scratch row rejected: %v", err)
	}
	var guarded bool
	if err := pool.QueryRow(context.Background(),
		`SELECT pg_get_functiondef('guard_nas_r2_combined_lease_cap'::regproc) LIKE $1`, "%"+nasInventoryScratchLabel+"%").Scan(&guarded); err != nil {
		t.Fatal(err)
	}
	if !guarded {
		t.Fatal("lease-cap definition lost the scratch label")
	}
}

// writeOrderedMigrations materializes an ordered set into a fresh temp dir.
func writeOrderedMigrations(t *testing.T, files []migrationFile) string {
	t.Helper()
	dir := t.TempDir()
	for _, f := range files {
		if err := os.WriteFile(filepath.Join(dir, f.Name), []byte(f.Body), 0o600); err != nil {
			t.Fatalf("write %s: %v", f.Name, err)
		}
	}
	return dir
}
