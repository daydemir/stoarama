package main

import (
	"errors"
	"testing"
	"time"

	"github.com/daydemir/stoarama/backend/internal/r2"
)

// Every remaining R2 DELETE boundary is held source-only: even a fully issued
// authority, over a fixture whose fake provider is reachable, sends no request
// because the refusal precedes the request.
func TestEveryRemainingR2DeleteBoundaryIsHeldBeforeAnyRequest(t *testing.T) {
	t.Run("raw_and_keep28_deleteOnce", func(t *testing.T) {
		f := newKeep28Fixture(t)
		_, auth := f.keep28Authorized(t, f.applier(t), &inverseSendGate{})
		if err := f.sdk.deleteOnce(auth.ctx, auth); !errors.Is(err, r2.ErrR2DeleteHeld) {
			t.Fatalf("deleteOnce was not held: %v", err)
		}
		if got := f.deletes(); got != 0 {
			t.Fatalf("deleteOnce sent %d DELETEs", got)
		}
	})
	t.Run("collated_deleteOnceWith", func(t *testing.T) {
		f := newNonrawFixture(t, "hold_nonraw_once")
		a := f.applier(t, "run1")
		defer a.ledger.close()
		entry := inverseEntry{ObjectInfo: r2.ObjectInfo{Key: f.key, ETag: "collated-etag", SizeBytes: 900, LastModified: inverseRetirementCutoff().Add(-time.Second)}, Class: inverseCollated}
		if _, err := a.reserveNonraw(f.ctx, entry); err != nil {
			t.Fatal(err)
		}
		tx, err := f.pool.Begin(f.ctx)
		if err != nil {
			t.Fatal(err)
		}
		defer tx.Rollback(f.ctx)
		authority, err := a.authorizeNonraw(f.ctx, tx, entry, &inverseSendGate{})
		if err != nil {
			t.Fatalf("authorize: %v", err)
		}
		if err := f.sdk.deleteOnceWith(f.ctx, authority); !errors.Is(err, r2.ErrR2DeleteHeld) {
			t.Fatalf("deleteOnceWith was not held: %v", err)
		}
		if got := f.deletes(); got != 0 {
			t.Fatalf("deleteOnceWith sent %d DELETEs", got)
		}
	})
}
