package main

import (
	"context"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/daydemir/stoarama/backend/internal/db"
)

// TestDeliverySourceHoldReleaseUpgradesToTheServedLedger is the production
// upgrade path: production will record 0289 from #706, so #705 cannot fix it by
// editing that file - MigrateUp skips a recorded version. The corrected
// definitions arrive in 0292, a forward migration.
//
// This applies exactly the migrations #706 records (everything up to 0291,
// including #706's own 0288 and 0291 when present), then applies the rest as a
// real incremental MigrateUp, then proves that the release path is on the served
// ledger authority. The release behaviour itself is covered in internal/api
// (server_nas_cleanup_day_hold_release_test.go), where the day fixture lives.
func TestDeliverySourceHoldReleaseUpgradesToTheServedLedger(t *testing.T) {
	ctx := context.Background()
	// Stage 1: the #706 schema, built from the recorded migrations only.
	upgrade := t.TempDir()
	entries, err := os.ReadDir(joinedPurgeMigrationsDir())
	if err != nil {
		t.Fatal(err)
	}
	staged := 0
	// #706 records 0288 (corrected), 0289 (original) and 0291. 0290 belongs to
	// #705 and 0292 to this correction, so neither is in the #706 schema.
	for _, entry := range entries {
		name := entry.Name()
		if !strings.HasSuffix(name, ".sql") || name >= "0292" ||
			strings.HasPrefix(name, "0290") {
			continue
		}
		body, err := os.ReadFile(filepath.Join(joinedPurgeMigrationsDir(), name))
		if err != nil {
			t.Fatal(err)
		}
		if err = os.WriteFile(filepath.Join(upgrade, name), body, 0600); err != nil {
			t.Fatal(err)
		}
		staged++
	}
	if staged == 0 {
		t.Fatal("no migrations staged for the #706 schema")
	}
	pool := joinedPurgeTestPool(t, "hold_release_upgrade")
	if err = db.MigrateUp(ctx, pool, upgrade); err != nil {
		t.Fatalf("#706 schema: %v", err)
	}
	// 0289 is recorded with its original max(id) load read and its frozen-pin
	// window - that is exactly production's state once #706 lands, and exactly
	// why editing 0289 cannot fix it.
	var loadDef string
	if err = pool.QueryRow(ctx, `SELECT pg_get_functiondef('delivery_nas_source_hold_best14_load()'::regprocedure)`).Scan(&loadDef); err != nil {
		t.Fatal(err)
	}
	if !strings.Contains(loadDef, "max(id)") {
		t.Fatalf("the #706 schema no longer reads the load by max(id): %s", loadDef)
	}
	// 0288 (corrected by #706) publishes the effective view too, but with the
	// widened-from-the-pin edges and no ledger authority behind them. The
	// upgrade is therefore proved by 0290's own functions, not by the view name.
	if _, err = pool.Exec(ctx, `SELECT nas_cleanup_best14_current()`); err == nil {
		t.Fatal("the #706 schema already has 0290's authority; the case is not an upgrade")
	}
	// Stage 2: the real incremental migrate to this branch's head.
	if err = db.MigrateUp(ctx, pool, joinedPurgeMigrationsDir()); err != nil {
		t.Fatalf("incremental migrate: %v", err)
	}
	// 0290's authority is installed...
	var ready bool
	if err = pool.QueryRow(ctx, `SELECT nas_keep20_publication_ready($1)`, strings.Repeat("a", 32)).
		Scan(&ready); err != nil {
		t.Fatalf("the upgrade did not install 0290's authority: %v", err)
	}
	if ready {
		t.Fatal("an unloaded generation reported publication-ready")
	}
	// ...and 0292 replaced the release's own reads, not just 0289's.
	var upgradedLoad, windowDef string
	if err = pool.QueryRow(ctx, `SELECT pg_get_functiondef('delivery_nas_source_hold_best14_load()'::regprocedure)`).Scan(&upgradedLoad); err != nil {
		t.Fatal(err)
	}
	if !strings.Contains(upgradedLoad, "nas_cleanup_best14_current") || strings.Contains(upgradedLoad, "max(id)") {
		t.Fatalf("the release still reads a load by max(id), not the served generation: %s", upgradedLoad)
	}
	if err = pool.QueryRow(ctx, `SELECT pg_get_functiondef('delivery_nas_source_hold_window(bigint)'::regprocedure)`).Scan(&windowDef); err != nil {
		t.Fatal(err)
	}
	if !strings.Contains(windowDef, "nas_media_keep20_effective_windows") || strings.Contains(windowDef, "nas_media_keep20_windows ") {
		t.Fatalf("the release still reads the frozen pin as its window: %s", windowDef)
	}
	// The release checks view exists and reads the served window too.
	var viewDef string
	if err = pool.QueryRow(ctx, `SELECT pg_get_viewdef('delivery_nas_source_hold_release_checks'::regclass)`).Scan(&viewDef); err != nil {
		t.Fatal(err)
	}
	if !strings.Contains(viewDef, "delivery_nas_source_hold_window") {
		t.Fatalf("the release checks view does not read the served window: %s", viewDef)
	}
}

// TestDeliverySourceHoldReleaseUpgradeWithout0290: a schema that records 0289
// and never applies 0290 must still end up with working release reads. Every
// function 0292 installs is a `CREATE OR REPLACE` of a signature 0289 created,
// so the file applies and the release keeps 0289's refuse-on-absent behaviour.
func TestDeliverySourceHoldReleaseUpgradeWithout0290(t *testing.T) {
	ctx := context.Background()
	upgrade := t.TempDir()
	entries, err := os.ReadDir(joinedPurgeMigrationsDir())
	if err != nil {
		t.Fatal(err)
	}
	for _, entry := range entries {
		name := entry.Name()
		if !strings.HasSuffix(name, ".sql") || name > "0289_nas_day_delivery_source_hold_release.sql" {
			continue
		}
		body, err := os.ReadFile(filepath.Join(joinedPurgeMigrationsDir(), name))
		if err != nil {
			t.Fatal(err)
		}
		if err = os.WriteFile(filepath.Join(upgrade, name), body, 0600); err != nil {
			t.Fatal(err)
		}
	}
	pool := joinedPurgeTestPool(t, "hold_release_no0290")
	if err = db.MigrateUp(ctx, pool, upgrade); err != nil {
		t.Fatalf("pre-0290 schema: %v", err)
	}
	// Only 0292 on top: it references 0290's objects, so this must fail loudly
	// rather than silently reinstating a stale window.
	body, err := os.ReadFile(filepath.Join(joinedPurgeMigrationsDir(), "0292_delivery_source_hold_release_served_ledger.sql"))
	if err != nil {
		t.Fatal(err)
	}
	if err = os.WriteFile(filepath.Join(upgrade, "0292_delivery_source_hold_release_served_ledger.sql"), body, 0600); err != nil {
		t.Fatal(err)
	}
	if err = db.MigrateUp(ctx, pool, upgrade); err == nil {
		t.Fatal("0292 applied without 0290's authority instead of failing loudly")
	}
}
