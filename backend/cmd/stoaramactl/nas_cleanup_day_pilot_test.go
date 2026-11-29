package main

import (
	"context"
	"strings"
	"testing"

	"github.com/daydemir/stoarama/backend/internal/db"
)

// TestNASCleanupDayPilotOperator: the day pilot bound is raised only by this
// subcommand, only upwards, and the recorded row carries the actor and reason
// the database trigger demands.
func TestNASCleanupDayPilotOperator(t *testing.T) {
	ctx := context.Background()
	pool := joinedPurgeTestPool(t, "nas_day_pilot")
	if err := db.MigrateUp(ctx, pool, joinedPurgeMigrationsDir()); err != nil {
		t.Fatal(err)
	}
	var units, bytes, spentUnits int64
	if err := pool.QueryRow(ctx, `SELECT max_units,max_bytes,spent_units FROM nas_cleanup_day_pilot_bounds WHERE singleton`).
		Scan(&units, &bytes, &spentUnits); err != nil || units != 5 || bytes != 10000000000 || spentUnits != 0 {
		t.Fatalf("default bound: %d %d %d %v", units, bytes, spentUnits, err)
	}
	// A raise is rejected without an actor or reason.
	for name, body := range map[string][4]any{
		"no actor":  {int64(10), int64(20), "", "reason"},
		"no reason": {int64(10), int64(20), "actor", ""},
	} {
		tx, err := pool.Begin(ctx)
		if err != nil {
			t.Fatal(err)
		}
		if _, err := raiseNASDayPilotBound(ctx, tx, body[0].(int64), body[1].(int64), body[2].(string), body[3].(string)); err == nil {
			tx.Rollback(ctx)
			t.Fatalf("%s accepted", name)
		}
		tx.Rollback(ctx)
	}
	// A lower bound is refused.
	tx, err := pool.Begin(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := raiseNASDayPilotBound(ctx, tx, 1, 1, "fixture", "lower"); err == nil {
		tx.Rollback(ctx)
		t.Fatal("a lower bound was accepted")
	}
	tx.Rollback(ctx)
	// Raising records the change and updates the row.
	tx, err = pool.Begin(ctx)
	if err != nil {
		t.Fatal(err)
	}
	raised, err := raiseNASDayPilotBound(ctx, tx, 12, 25000000000, "fixture-operator", "second trial batch")
	if err != nil || raised.MaxUnits != 12 || raised.MaxBytes != 25000000000 {
		t.Fatalf("raise: %+v %v", raised, err)
	}
	if err := tx.Commit(ctx); err != nil {
		t.Fatal(err)
	}
	var actor, reason string
	if err := pool.QueryRow(ctx, `SELECT actor,reason FROM nas_cleanup_day_pilot_bound_changes ORDER BY id DESC LIMIT 1`).Scan(&actor, &reason); err != nil ||
		actor != "fixture-operator" || reason != "second trial batch" {
		t.Fatalf("recorded raise: %q %q %v", actor, reason, err)
	}
	// A direct write that skips the recorded change is refused by the trigger.
	if _, err := pool.Exec(ctx, `UPDATE nas_cleanup_day_pilot_bounds SET max_bytes=26000000000 WHERE singleton`); err == nil ||
		!strings.Contains(err.Error(), "recorded actor and reason") {
		t.Fatalf("an unrecorded raise: %v", err)
	}
	// No lower bound, and no lowering of a spent total, is ever accepted.
	if _, err := pool.Exec(ctx, `UPDATE nas_cleanup_day_pilot_bounds SET spent_bytes=spent_bytes-1 WHERE singleton`); err == nil {
		t.Fatal("a spent total was lowered")
	}
}
