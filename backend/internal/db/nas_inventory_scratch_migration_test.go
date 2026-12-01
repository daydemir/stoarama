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

// MigrateUp always applies in sorted filename order, so merge timing is
// irrelevant: what matters is that this branch's restatements sort after every
// other restatement of the same objects. If a sibling branch lands a
// higher-numbered restatement that omits this label, the superset test above
// fails on that file, which is the intended pressure to keep it a superset.
func TestNASInventoryScratchRestatementsSortLast(t *testing.T) {
	dir := inventoryScratchMigrationsDir()
	var mine []struct{ Name, Body string }
	var others []string
	for _, file := range migrationBodies(t, dir) {
		restates := nasStorageConstraintLiteral.MatchString(file.Body) || nasLeaseCapList.MatchString(file.Body)
		if !restates {
			continue
		}
		if strings.HasPrefix(file.Name, "0295_") || strings.HasPrefix(file.Name, "0296_") {
			mine = append(mine, file)
			continue
		}
		others = append(others, file.Name)
	}
	if len(mine) != 2 {
		t.Fatalf("expected this branch's two restatements, found %d", len(mine))
	}
	for _, m := range mine {
		for _, other := range others {
			if other > m.Name {
				t.Fatalf("%s restates the same objects and sorts after %s; "+
					"the last writer must be a superset that keeps %s",
					other, m.Name, nasInventoryScratchLabel)
			}
		}
	}
}
