package api

import (
	"context"
	"fmt"
	"strings"
	"testing"
	"time"

	"github.com/daydemir/stoarama/backend/internal/config"
	"github.com/jackc/pgx/v5"
)

// TestNASCleanupDayPlanWritesTakeTheLaneFirst: admission, control and close wait for the day lane before they lock
// any plan row (the order a permit and the KE V3 wire use); a plan or unit write that skipped the lane fails at once,
// and a unit with no plan behind it is refused (a plan's connection is 13 by its own CHECK).
func TestNASCleanupDayPlanWritesTakeTheLaneFirst(t *testing.T) {
	pool, _, clip := dayFixture(t)
	ctx := context.Background()
	clip(1, "2026-09-12", "103000", 100, dayAt("2026-09-12", "103000"), dayAt("2026-09-12", "103100"))
	units := []nasCleanupDayUnit{{RelativeDir: dayPlazaDir(dayFixtureFolder, dayDate("2026-09-12")), LocalDate: "2026-09-12", StreamID: 3, Files: 1, Bytes: 100}}
	sha := cleanupDayDigest(units)
	s := &Server{pool: pool, cfg: config.Config{NASCleanupDeletionEnabled: true}}
	dayGSSRoster(t, func(sql string, args ...any) {
		if _, err := pool.Exec(ctx, sql, args...); err != nil {
			t.Fatal(err)
		}
	}, 1)
	create := func(label string) func() int {
		return func() int {
			return dayCall(s.handleServiceNASCleanupDayCreate, "", map[string]any{"label": label, "policy_sha256": cleanupPolicySHA,
				"plan_sha256": sha, "files": 1, "bytes": 100, "units": units}).Code
		}
	}
	lane, err := pool.Acquire(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer lane.Release()
	// held runs call while a peer holds the lane: it must still be waiting after a moment, with the plan row free,
	// and finish once the lane is released.
	held := func(name string, planID int64, call func() int, want int) {
		t.Helper()
		if _, err := lane.Exec(ctx, "SELECT pg_advisory_lock(hashtext('nas_cleanup_day_lane'),13)"); err != nil {
			t.Fatal(err)
		}
		done := make(chan int, 1)
		go func() { done <- call() }()
		select {
		case code := <-done:
			t.Fatalf("%s finished (%d) while the day lane was held", name, code)
		case <-time.After(300 * time.Millisecond):
		}
		if planID != 0 {
			err := pgx.BeginTxFunc(ctx, pool, pgx.TxOptions{}, func(tx pgx.Tx) error {
				_, err := tx.Exec(ctx, "SELECT 1 FROM nas_cleanup_day_plans WHERE id=$1 FOR UPDATE NOWAIT", planID)
				return err
			})
			if err != nil {
				t.Fatalf("%s locked the plan row before the lane: %v", name, err)
			}
		}
		if _, err := lane.Exec(ctx, "SELECT pg_advisory_unlock_all()"); err != nil {
			t.Fatal(err)
		}
		if code := <-done; code != want {
			t.Fatalf("%s after the lane: %d, want %d", name, code, want)
		}
	}
	var planID int64
	held("create", 0, create("kday-lane-a"), 200)
	if err := pool.QueryRow(ctx, "SELECT id FROM nas_cleanup_day_plans WHERE label='kday-lane-a'").Scan(&planID); err != nil {
		t.Fatal(err)
	}
	id := fmt.Sprint(planID)
	held("pause", planID, func() int {
		return dayCall(s.handleServiceNASCleanupDayControl, id, map[string]any{"plan_sha256": sha, "mode": "paused", "reason": "fixture"}).Code
	}, 409) // dry-run plans cannot pause; the refusal still came only after the lane
	held("close", planID, func() int {
		return dayCall(s.handleServiceNASCleanupDayClose, id, map[string]any{"plan_sha256": sha, "reason": "fixture"}).Code
	}, 200)

	// A plan write that did not take the lane first is refused at once, never left waiting on it.
	if _, err := lane.Exec(ctx, "SELECT pg_advisory_lock(hashtext('nas_cleanup_day_lane'),13)"); err != nil {
		t.Fatal(err)
	}
	_, err = pool.Exec(ctx, "UPDATE nas_cleanup_day_plans SET approval_reason='x' WHERE id=$1", planID)
	if err == nil || !strings.Contains(err.Error(), "take the day lane first") {
		t.Fatalf("a plan write without the lane: %v", err)
	}
	// So is a unit write (0334), and a unit with no plan behind it is refused outright.
	unitWrite := func(sql string, args ...any) error {
		_, err := pool.Exec(ctx, sql, args...)
		return err
	}
	if err := unitWrite("UPDATE nas_cleanup_day_units SET files=files WHERE plan_id=$1", planID); err == nil || !strings.Contains(err.Error(), "take the day lane first") {
		t.Fatalf("a unit write without the lane: %v", err)
	}
	if _, err := lane.Exec(ctx, "SELECT pg_advisory_unlock_all()"); err != nil {
		t.Fatal(err)
	}
	if err := unitWrite("UPDATE nas_cleanup_day_units SET files=files WHERE plan_id=$1", planID); err != nil {
		t.Fatalf("a unit write with the lane free: %v", err)
	}
	dangling := `INSERT INTO nas_cleanup_day_units(plan_id,ordinal,stream_id,relative_dir,local_date,files,bytes)
 VALUES($1,99,3,'x','2026-09-12',1,100)`
	err = pgx.BeginTxFunc(ctx, pool, pgx.TxOptions{}, func(tx pgx.Tx) error {
		if _, err := tx.Exec(ctx, "SET LOCAL session_replication_role=replica"); err != nil {
			return err
		}
		_, err := tx.Exec(ctx, dangling, planID+1000)
		return err
	})
	if err == nil || !strings.Contains(err.Error(), "not a connection 13 day plan") {
		t.Fatalf("a unit with no plan behind it: %v", err)
	}
}
