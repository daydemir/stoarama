package api

import (
	"context"
	"testing"
	"time"
)

// TestNASKeep20PublicationCannotOutrunTheLedger: the keep window, the day lane,
// the copy queue, the finish tick and the 0289 release all read ONE authority -
// the latest completed ledger load for the generation the public delivery pin
// serves. A pin movement to a generation with no such load therefore empties
// nas_delivery_work_windows and blanks account collated delivery. 0290 refuses
// the movement instead, in both directions, and the same transaction that loads
// the ledger is the one that may move the pin.
func TestNASKeep20PublicationCannotOutrunTheLedger(t *testing.T) {
	f := dayKEReadyHistorical(t)
	ctx := context.Background()
	var current string
	if err := f.pool.QueryRow(ctx, `SELECT generation FROM gss_public_generation_pin`).Scan(&current); err != nil {
		t.Fatal(err)
	}
	unknown := "0123456789abcdef0123456789abcdef"
	// No ledger names this generation, so the pin never moves.
	if _, err := f.pool.Exec(ctx, `UPDATE gss_public_generation_pin SET generation=$1`, unknown); err == nil {
		t.Fatal("the pin moved to a generation with no completed ledger load")
	}
	if err := f.pool.QueryRow(ctx, `SELECT generation FROM gss_public_generation_pin`).Scan(&current); err != nil {
		t.Fatal(err)
	}
	if current == unknown {
		t.Fatal("the refused movement still wrote the pin")
	}
	var ready bool
	if err := f.pool.QueryRow(ctx, `SELECT nas_keep20_publication_ready($1)`, unknown).Scan(&ready); err != nil || ready {
		t.Fatalf("an unloaded generation reported ready: %v %v", ready, err)
	}
	// A ledger load for that generation, in the same transaction as the pin
	// movement, is the supported order. Move into it, then prove the window is
	// the new ledger's and not empty.
	tx, err := f.pool.Begin(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if _, err = tx.Exec(ctx, `INSERT INTO nas_cleanup_best14_loads(days_sha256,days,streams,generation)
 VALUES(repeat('9',64),28,2,$1)`, unknown); err != nil {
		t.Fatal(err)
	}
	if _, err = tx.Exec(ctx, `INSERT INTO nas_cleanup_best14_days(load_id,stream_id,recording_id,local_date)
 SELECT (SELECT max(id) FROM nas_cleanup_best14_loads),3,30,date '2026-11-01' + n FROM generate_series(0,13) n`); err != nil {
		t.Fatal(err)
	}
	if _, err = tx.Exec(ctx, `INSERT INTO nas_cleanup_best14_days(load_id,stream_id,recording_id,local_date)
 SELECT (SELECT max(id) FROM nas_cleanup_best14_loads),78,31,date '2026-11-01' + n FROM generate_series(0,13) n`); err != nil {
		t.Fatal(err)
	}
	if _, err = tx.Exec(ctx, `UPDATE gss_public_generation_pin SET generation=$1`, unknown); err != nil {
		t.Fatalf("a ledger-backed pin movement was refused: %v", err)
	}
	if err = tx.Commit(ctx); err != nil {
		t.Fatal(err)
	}
	tokyo, _ := time.LoadLocation("Asia/Tokyo")
	var start, end time.Time
	if err = f.pool.QueryRow(ctx, `SELECT start_at_effective,end_at_effective FROM nas_media_keep20_effective_windows WHERE stream_id=3`).
		Scan(&start, &end); err != nil {
		t.Fatal(err)
	}
	if !start.Equal(time.Date(2026, 10, 29, 0, 0, 0, 0, tokyo)) || !end.Equal(time.Date(2026, 11, 18, 0, 0, 0, 0, tokyo)) {
		t.Fatalf("the moved generation's window is not its ledger: %s..%s", start.In(tokyo), end.In(tokyo))
	}
	var work int
	if err = f.pool.QueryRow(ctx, `SELECT count(*) FROM nas_delivery_work_windows WHERE stream_id=3`).Scan(&work); err != nil {
		t.Fatal(err)
	}
	if work == 0 {
		t.Fatal("a ledger-backed publication left the work window empty")
	}
}

// TestNASKeep20RollbackNeedsItsLedgerToo: rollback is a pin movement like any
// other. A parent generation whose ledger is gone cannot be restored by moving
// the pin alone - that would blank the lanes just as a forward gap does.
func TestNASKeep20RollbackNeedsItsLedgerToo(t *testing.T) {
	f := dayKEReadyHistorical(t)
	ctx := context.Background()
	// Fabricate a parent generation with no ledger and try to roll back to it.
	parent := "fedcba9876543210fedcba9876543210"
	var ready bool
	if err := f.pool.QueryRow(ctx, `SELECT nas_keep20_publication_ready($1)`, parent).Scan(&ready); err != nil {
		t.Fatal(err)
	}
	if ready {
		t.Fatal("a ledgerless parent reported ready for rollback")
	}
	if _, err := f.pool.Exec(ctx, `UPDATE gss_public_generation_pin SET generation=$1`, parent); err == nil {
		t.Fatal("rollback to a generation with no ledger was allowed")
	}
}
