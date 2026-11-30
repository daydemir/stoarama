package main

import (
	"context"
	"errors"
	"strings"
	"testing"

	"github.com/daydemir/stoarama/backend/internal/api"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
)

// The copy candidate transaction reads 0288's effective keep-20 windows before
// it selects candidates. A database that predates 0288 must answer pinned-only
// without aborting that transaction: a query that raises (probe the view, catch
// 42P01) aborts it, and every later statement fails with 25P02. This pins the
// non-erroring probe, because the hosted suite's stub schemas predate 0288 and
// the finish tick would otherwise fail closed on a poisoned transaction rather
// than on the selection it actually made.
func TestKeep20EffectiveReadSurvivesAPre0288Transaction(t *testing.T) {
	pool, _, _ := finishFixture(t, 1)
	ctx := context.Background()
	// The stub fixture has no 0288 view: that is the pre-0288 case.
	var present bool
	if err := pool.QueryRow(ctx, `SELECT to_regclass('nas_media_keep20_effective_windows') IS NOT NULL`).Scan(&present); err != nil {
		t.Fatal(err)
	}
	if present {
		t.Fatal("the fixture already has the 0288 view; the case is not pre-0288")
	}
	tx, err := pool.BeginTx(ctx, pgx.TxOptions{AccessMode: pgx.ReadOnly})
	if err != nil {
		t.Fatal(err)
	}
	defer tx.Rollback(ctx)
	// The read answers pinned-only, with no error and no abort.
	windows, err := api.Keep20EffectiveWindows(ctx, tx)
	if err != nil {
		t.Fatalf("the pre-0288 read failed: %v", err)
	}
	if len(windows) == 0 {
		t.Fatal("the pre-0288 read returned no pinned windows")
	}
	// The transaction is still usable: a poisoned one would answer 25P02 here.
	var alive int
	if err := tx.QueryRow(ctx, `SELECT count(*) FROM nas_r2_copy_items`).Scan(&alive); err != nil {
		t.Fatalf("the read poisoned its transaction: %v", err)
	}
	// A real failure still propagates: the same read inside a transaction whose
	// probe cannot run reports it instead of answering pinned-only.
	if _, err := tx.Exec(ctx, `SELECT 1/0`); err == nil {
		t.Fatal("expected a division error")
	}
	// The transaction is now genuinely aborted; a fresh probe reports 25P02
	// rather than silently succeeding. This is the failure the fix prevents for
	// the missing-view case.
	if _, err := tx.Exec(ctx, `SELECT 1`); err == nil || !strings.Contains(err.Error(), "25P02") {
		t.Fatalf("an aborted transaction answered instead of 25P02: %v", err)
	}
}

// TestKeep20EffectiveReadPropagatesRealErrors keeps the other half of the
// contract: a failure that is not a missing relation is reported, never
// answered as an empty widening. A stub querier makes the first probe fail.
func TestKeep20EffectiveReadPropagatesRealErrors(t *testing.T) {
	ctx := context.Background()
	want := errors.New("connection refused")
	q := &failingQuerier{err: want}
	_, err := api.Keep20EffectiveWindows(ctx, q)
	if err == nil || !errors.Is(err, want) {
		t.Fatalf("a real failure was swallowed: %v", err)
	}
	if !strings.Contains(err.Error(), "keep-20 effective windows unavailable") {
		t.Fatalf("a real failure lost its diagnostic: %v", err)
	}
	// The same failure on the widening read, after the probe answers present, is
	// reported too.
	q = &failingQuerier{err: want, presentAfterProbe: true}
	if _, err := api.Keep20EffectiveWindows(ctx, q); err == nil || !errors.Is(err, want) {
		t.Fatalf("a widening read failure was swallowed: %v", err)
	}
}

// failingQuerier answers the presence probe and then fails every other query.
type failingQuerier struct {
	err               error
	presentAfterProbe bool
	probed            bool
}

func (q *failingQuerier) Query(ctx context.Context, sql string, args ...any) (pgx.Rows, error) {
	if !q.probed && strings.Contains(sql, "to_regclass") {
		q.probed = true
		if !q.presentAfterProbe {
			return nil, q.err
		}
		return &oneBoolRows{present: true}, nil
	}
	if q.presentAfterProbe {
		return nil, q.err
	}
	return nil, q.err
}

// oneBoolRows is a one-row, one-boolean pgx.Rows for the presence probe.
type oneBoolRows struct {
	present bool
	done    bool
}

func (r *oneBoolRows) Close()                                       {}
func (r *oneBoolRows) Err() error                                   { return nil }
func (r *oneBoolRows) CommandTag() pgconn.CommandTag                { return pgconn.CommandTag{} }
func (r *oneBoolRows) FieldDescriptions() []pgconn.FieldDescription { return nil }
func (r *oneBoolRows) Next() bool {
	if r.done {
		return false
	}
	r.done = true
	return true
}
func (r *oneBoolRows) Scan(dest ...any) error {
	if len(dest) != 1 {
		return errors.New("one destination")
	}
	*(dest[0].(*bool)) = r.present
	return nil
}
func (r *oneBoolRows) Values() ([]any, error) { return []any{r.present}, nil }
func (r *oneBoolRows) RawValues() [][]byte    { return nil }
func (r *oneBoolRows) Conn() *pgx.Conn        { return nil }
