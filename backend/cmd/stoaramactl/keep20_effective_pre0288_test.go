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

// The copy candidate transaction reads the keep window authority before it
// selects candidates. A database that predates 0290 must answer "no window"
// without aborting that transaction: a query that raises (probe the view, catch
// 42P01) aborts it, and every later statement fails with 25P02. This pins the
// non-erroring probe, because a schema that has not yet applied 0290 is a real
// upgrade state and the finish tick must fail closed on the selection it made,
// not on a poisoned transaction.
func TestKeep20AuthorityReadSurvivesAPre0290Transaction(t *testing.T) {
	// A bare schema with no 0290 view: the pre-0290 upgrade state.
	pool := joinedPurgeTestPool(t, "keep20_pre0290")
	ctx := context.Background()
	if _, err := pool.Exec(ctx, `CREATE TABLE nas_r2_copy_items(id bigint)`); err != nil {
		t.Fatal(err)
	}
	var present bool
	if err := pool.QueryRow(ctx, `SELECT to_regclass('nas_media_keep20_effective_windows') IS NOT NULL`).Scan(&present); err != nil {
		t.Fatal(err)
	}
	if present {
		t.Fatal("the fixture already has the 0290 view; the case is not pre-0290")
	}
	tx, err := pool.BeginTx(ctx, pgx.TxOptions{AccessMode: pgx.ReadOnly})
	if err != nil {
		t.Fatal(err)
	}
	defer tx.Rollback(ctx)
	// The read answers no window, with no error and no abort.
	windows, err := api.Keep20AuthorityWindows(ctx, tx)
	if err != nil {
		t.Fatalf("the pre-0290 read failed: %v", err)
	}
	if len(windows) != 0 {
		t.Fatalf("the pre-0290 read returned %d windows", len(windows))
	}
	// The transaction is still usable: a poisoned one would answer 25P02 here.
	var alive int
	if err := tx.QueryRow(ctx, `SELECT count(*) FROM nas_r2_copy_items`).Scan(&alive); err != nil {
		t.Fatalf("the read poisoned its transaction: %v", err)
	}
	// A real failure still propagates: the same read inside a transaction whose
	// probe cannot run reports it instead of answering "no window".
	if _, err := tx.Exec(ctx, `SELECT 1/0`); err == nil {
		t.Fatal("expected a division error")
	}
	if _, err := tx.Exec(ctx, `SELECT 1`); err == nil || !strings.Contains(err.Error(), "25P02") {
		t.Fatalf("an aborted transaction answered instead of 25P02: %v", err)
	}
}

// TestKeep20AuthorityReadPropagatesRealErrors keeps the other half of the
// contract: a failure that is not a missing relation is reported, never
// answered as an empty window. A stub querier makes the first probe fail.
func TestKeep20AuthorityReadPropagatesRealErrors(t *testing.T) {
	ctx := context.Background()
	want := errors.New("connection refused")
	q := &failingQuerier{err: want}
	_, err := api.Keep20AuthorityWindows(ctx, q)
	if err == nil || !errors.Is(err, want) {
		t.Fatalf("a real failure was swallowed: %v", err)
	}
	if !strings.Contains(err.Error(), "keep window authority unavailable") {
		t.Fatalf("a real failure lost its diagnostic: %v", err)
	}
	// The same failure on the window read, after the probe answers present, is
	// reported too.
	q = &failingQuerier{err: want, presentAfterProbe: true}
	if _, err := api.Keep20AuthorityWindows(ctx, q); err == nil || !errors.Is(err, want) {
		t.Fatalf("a window read failure was swallowed: %v", err)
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
