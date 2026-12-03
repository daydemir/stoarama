package main

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
)

func TestProviderDeleteRequiresLiveFenceBeforeAnyWire(t *testing.T) {
	var calls atomic.Int32
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) { calls.Add(1); t.Error("wire escaped live refusal") }))
	defer srv.Close()
	t.Setenv("R2_ENDPOINT", srv.URL)
	t.Setenv("R2_ACCESS_KEY_ID", "test")
	t.Setenv("R2_SECRET_ACCESS_KEY", "test")
	t.Setenv("R2_BUCKET", "stoarama")
	t.Setenv("PGHOST", "")
	st, err := storeFromEnv()
	if err != nil {
		t.Fatal(err)
	}
	st.repairProof = repairScopeProof{verified: true, keys: map[string]bool{}}
	keys := []string{"managed/ke/approved-raw.mp4", "managed/other.mp4"}
	// Old reviewed artifacts do not provide live admission.
	if _, _, err = st.DeleteObjects(context.Background(), keys); err == nil || !strings.Contains(err.Error(), "PG environment") {
		t.Fatalf("missing DB accepted: %v", err)
	}
	st.wireGuard = nil
	if _, _, err = st.DeleteObjects(context.Background(), keys); err == nil {
		t.Fatal("missing wire guard accepted")
	}
	checked := false
	st.wireGuard = func(_ context.Context, bucket string, got []string, _ func(context.Context) error) error {
		checked = bucket == "stoarama" && len(got) == 2 && got[0] == keys[0] && got[1] == keys[1]
		return errors.New("live exact survivor protected")
	}
	if _, _, err = st.DeleteObjects(context.Background(), keys); err == nil || !checked || calls.Load() != 0 {
		t.Fatal("live batch refusal was not atomic", err)
	}

	st.wireGuard = func(context.Context, string, []string, func(context.Context) error) error { return nil }
	if _, _, err = st.DeleteObjects(context.Background(), keys); err == nil || calls.Load() != 0 {
		t.Fatal("guard without a wire result was not refused", err)
	}
}

func TestPermanentSurvivorExportIgnoresPolicy(t *testing.T) {
	f := writeFile(t, t.TempDir(), "protect.tsv", "r2_survivor_key\tmanaged/ke/approved-raw.mp4\n")
	src, err := newInputSet().file(f)
	if err != nil {
		t.Fatal(err)
	}
	r := &rules{Keys: map[string]keyRule{}, KE: map[int64]bool{}}
	if err = r.loadDBProtect(src); err != nil {
		t.Fatal(err)
	}
	k, ok := r.Keys["managed/ke/approved-raw.mp4"]
	if !ok || k.WindowOnly || k.Class != protectKeepEverything {
		t.Fatalf("permanent hold missing: %+v", k)
	}
}

// Exercise the production SQL and advisory locks against a real isolated test
// database. Only the tables consulted by the wire gate are seeded; the actual
// writer/key guard and repair pin functions come from the deployed migrations.
func TestR2PruneLiveWireFencePostgres(t *testing.T) {
	dsn := strings.TrimSpace(os.Getenv("STOARAMA_TEST_DATABASE_URL"))
	if dsn == "" {
		t.Skip("set STOARAMA_TEST_DATABASE_URL")
	}
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	admin, err := pgx.Connect(ctx, dsn)
	if err != nil {
		t.Fatal("test database unavailable")
	}
	defer admin.Close(context.Background())
	schema := fmt.Sprintf("r2_wire_guard_%d", time.Now().UnixNano())
	if _, err := admin.Exec(ctx, "CREATE SCHEMA "+schema); err != nil {
		t.Fatal(err)
	}
	defer admin.Exec(context.Background(), "DROP SCHEMA "+schema+" CASCADE")
	cfg := admin.Config()
	cfg.RuntimeParams["search_path"] = schema
	conn, err := pgx.ConnectConfig(ctx, cfg)
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close(context.Background())
	peer, err := pgx.ConnectConfig(ctx, cfg.Copy())
	if err != nil {
		t.Fatal(err)
	}
	defer peer.Close(context.Background())
	exec := func(q string, args ...any) {
		t.Helper()
		if _, err := conn.Exec(ctx, q, args...); err != nil {
			t.Fatal(err)
		}
	}
	exec(`CREATE TABLE r2_retirement_writer_fences (singleton boolean PRIMARY KEY);
        CREATE TABLE repair_recovery_scope (bucket text NOT NULL);
        CREATE TABLE repair_recovery_closed (singleton boolean PRIMARY KEY);
        CREATE TABLE r2_retirement_writer_operations (repair_recovery_scope_id bigint, completed_at timestamptz);
        CREATE TABLE storage_survivor_reservations (store text, bucket text, location text, nas_ke_raw boolean)`)
	for _, f := range []struct{ file, name string }{
		{"0187_r2_writer_admission_fence.sql", "r2_retirement_admit_writer"},
		{"0223_r2_stitch_key_locks.sql", "nas_stitch_r2_hold_lock"},
		{"0277_storage_survivor_r2_writes.sql", "storage_survivor_guard_r2_write"},
		{"0317_keep20_exact_repair_recovery.sql", "repair_recovery_manifest_pin"},
	} {
		body, err := os.ReadFile(filepath.Join("..", "..", "..", "infra", "sql", "migrations", f.file))
		if err != nil {
			t.Fatal(err)
		}
		start := "CREATE FUNCTION " + f.name + "("
		_, rest, ok := strings.Cut(string(body), start)
		def, _, ended := strings.Cut(rest, "$$;")
		if !ok || !ended {
			t.Fatalf("migration function missing: %s", f.name)
		}
		exec(start + def + "$$;")
	}
	exec("INSERT INTO repair_recovery_scope SELECT 'stoarama' FROM generate_series(1,$1::int)", repairScopeCount)
	const key = "managed/ke/approved-raw.mp4"
	keys := []string{"managed/other.mp4", key}
	check := func(want string) {
		t.Helper()
		tx, err := conn.BeginTx(ctx, pgx.TxOptions{IsoLevel: pgx.ReadCommitted, AccessMode: pgx.ReadOnly})
		if err != nil {
			t.Fatal(err)
		}
		defer tx.Rollback(context.Background())
		err = r2PruneCheckWireFence(ctx, tx, "stoarama", keys)
		if want == "" {
			if err != nil {
				t.Fatal("valid synthetic guard refused:", err)
			}
		} else if err == nil || !strings.Contains(err.Error(), want) {
			t.Fatalf("guard wanted %q, got %v", want, err)
		}
	}

	check("reviewed protection scope unavailable") // scope not closed
	exec("INSERT INTO repair_recovery_closed VALUES(true)")
	check("")
	exec("INSERT INTO repair_recovery_scope VALUES('stoarama')")
	check("reviewed protection scope unavailable") // wrong cardinality
	exec("DELETE FROM repair_recovery_scope WHERE ctid=(SELECT ctid FROM repair_recovery_scope LIMIT 1)")
	exec("INSERT INTO r2_retirement_writer_operations VALUES (1,NULL)")
	check("reviewed protection scope unavailable") // unresolved repair write
	exec("DELETE FROM r2_retirement_writer_operations")
	exec("INSERT INTO r2_retirement_writer_fences VALUES(true)")
	check("live writer fence")
	exec("DELETE FROM r2_retirement_writer_fences")

	// Model even an inconsistent fixture with the fence missing: the
	// permanent key alone rejects the entire batch, independently of KE.
	exec("INSERT INTO storage_survivor_reservations VALUES('r2','stoarama',$1,true)", key)
	check("live survivor protection")
	exec("DELETE FROM storage_survivor_reservations")

	// A concurrent exclusive key admission fails closed before the wire.
	lock, err := peer.Begin(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer lock.Rollback(context.Background())
	var acquired bool
	if err := lock.QueryRow(ctx, "SELECT pg_try_advisory_xact_lock(nas_stitch_r2_hold_lock('stoarama',$1))", key).Scan(&acquired); err != nil || !acquired {
		t.Fatal("test key lock not acquired", err)
	}
	check("live survivor protection")
	if err := lock.Rollback(ctx); err != nil {
		t.Fatal(err)
	}

	// Conversely, the accepted read-only guard must retain both shared
	// locks until the wire transaction finishes: an exclusive survivor
	// admission must not slip between the check and the provider call.
	wire, err := conn.BeginTx(ctx, pgx.TxOptions{IsoLevel: pgx.ReadCommitted, AccessMode: pgx.ReadOnly})
	if err != nil {
		t.Fatal(err)
	}
	defer wire.Rollback(context.Background())
	if err := r2PruneCheckWireFence(ctx, wire, "stoarama", keys); err != nil {
		t.Fatal(err)
	}
	reserve, err := peer.Begin(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer reserve.Rollback(context.Background())
	for _, q := range []string{
		"SELECT pg_try_advisory_xact_lock(7343226011187)",
		"SELECT pg_try_advisory_xact_lock(nas_stitch_r2_hold_lock('stoarama','managed/ke/approved-raw.mp4'))",
	} {
		if err := reserve.QueryRow(ctx, q).Scan(&acquired); err != nil || acquired {
			t.Fatal("concurrent exclusive admission crossed the wire guard", err)
		}
	}

	if err := reserve.Rollback(ctx); err != nil {
		t.Fatal(err)
	}
	if err := wire.Rollback(ctx); err != nil {
		t.Fatal(err)
	}
	// Reservation admission also holds the exclusive writer-transition
	// lock. A bounded wire check can wait, but cannot admit while held.
	lock, err = peer.Begin(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer lock.Rollback(context.Background())
	if err := lock.QueryRow(ctx, "SELECT pg_try_advisory_xact_lock(7343226011187)").Scan(&acquired); err != nil || !acquired {
		t.Fatal("test writer lock not acquired", err)
	}
	blocked, err := conn.BeginTx(ctx, pgx.TxOptions{IsoLevel: pgx.ReadCommitted, AccessMode: pgx.ReadOnly})
	if err != nil {
		t.Fatal(err)
	}
	defer blocked.Rollback(context.Background())
	short, stop := context.WithTimeout(ctx, 500*time.Millisecond)
	err = r2PruneCheckWireFence(short, blocked, "stoarama", keys)
	stop()
	if err == nil || !strings.Contains(err.Error(), "live writer fence") {
		t.Fatal("exclusive writer lock failed to block live admission", err)
	}
	_ = blocked.Rollback(ctx)
	if err := lock.Rollback(ctx); err != nil {
		t.Fatal(err)
	}
}
