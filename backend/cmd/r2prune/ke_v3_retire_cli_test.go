package main

import (
	"context"
	"net/http/httptest"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/daydemir/stoarama/backend/internal/r2"
	"github.com/jackc/pgx/v5"
)

// TestKEV3RetireCLISendsPostgres drives the operator commands end to end: ke-v3-record --apply, then retire
// --basis v3-custody with a strictly newer stat gate, through the live store to an actual DeleteObjects. Retire's
// per-batch input re-hash must cover only the input files, never the registry evidence it was judged against.
func TestKEV3RetireCLISendsPostgres(t *testing.T) {
	ctx, cfg, exec := keV3Schema(t)
	keV3PGEnv(t, cfg)
	fake := &keV3FakeR2{objects: map[string]keV3FakeObject{}, status: map[string]int{}, reg: newKEV3RegistryFake()}
	srv := httptest.NewServer(fake)
	defer srv.Close()
	t.Setenv("R2_ENDPOINT", srv.URL)
	t.Setenv("R2_ACCESS_KEY_ID", "k")
	t.Setenv("R2_SECRET_ACCESS_KEY", "s")
	t.Setenv("R2_BUCKET", "stoarama")
	keV3Fence(exec, r2.EndpointSHA256(srv.URL))
	conn, err := pgx.ConnectConfig(ctx, cfg)
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close(context.Background())
	var pinned string
	if err := conn.QueryRow(ctx, "SELECT generation FROM gss_public_generation_pin WHERE singleton").Scan(&pinned); err != nil {
		t.Fatal(err)
	}
	keV3RegistryChain(t, fake.reg, pinned)
	keV3Freeze(t, exec, fake.reg, pinned)

	e := strings.Repeat("a", 32)
	rows := [][3]string{{"managed/k/eve.mp4", "10", e}}
	fake.objects["managed/k/eve.mp4"] = keV3FakeObject{size: 10, etag: e}
	d := t.TempDir()
	in, args := keV3RecordInputs(t, d, rows, `{"key":"x/other","source":"served"}`)
	if err := runKEV3Record(ctx, args("rec", "--apply", "--expect-eligible-sha256", sha256Hex([]byte("managed/k/eve.mp4\t10\t"+e+"\n")), "--expect-evidence-sha256", sha256Hex(nil))); err != nil {
		t.Fatal(err)
	}
	stat2 := filepath.Join(d, "stat2")
	writeKEV3Receipt(t, stat2, rows, keV3TestWalk(rows, false), false, time.Now().Add(time.Second), nil)
	list := "managed/k/eve.mp4\t10\n"
	listPath := writeRetireFile(t, filepath.Join(d, "list.tsv"), list)
	protect := writeRetireFile(t, filepath.Join(d, "protect.tsv"), "owner_keep_prefix\tx/held/\n")
	ledger := filepath.Join(d, "ledger.jsonl")
	live, err := storeFromEnv()
	if err != nil {
		t.Fatal(err)
	}
	live.repairProof = repairScopeProof{verified: true, keys: map[string]bool{}}
	prev := newObjectStore
	newObjectStore = func(_ repairScopeProof) (objectStore, error) { return live, nil }
	t.Cleanup(func() { newObjectStore = prev })

	retire := func(fresh, stat, ledger string, extra ...string) error {
		return runRetire(ctx, append([]string{"--basis", "v3-custody", "--list", listPath, "--expected-sha256", sha256Hex([]byte(list)),
			"--fresh-listing", fresh, "--keep", in.kPath, "--db-protect", protect, "--allowed-prefix", "managed/",
			"--ledger", ledger, "--gate", in.gate, "--stat-gate", stat, "--run-id", "run-cli-00001", "--copier-root", in.root,
			"--gate-max-age", "24h"}, extra...))
	}
	// The whole reviewed list or nothing: a key missing from the fresh listing, or one the stat refresh drops to
	// re-hash, refuses the run before any attempt or send.
	other := writeRetireFile(t, filepath.Join(d, "other.tsv"), "managed/k/zz.mp4\t10\t"+e+"\t1\n")
	if err := retire(other, stat2, filepath.Join(d, "l1.jsonl")); err == nil || !strings.Contains(err.Error(), "whole list or nothing") {
		t.Fatalf("a key outside the fresh listing: %v", err)
	}
	drop := filepath.Join(d, "stat-drop")
	writeKEV3Receipt(t, drop, nil, keV3TestWalk(nil, false), false, time.Now().Add(time.Second), nil)
	if err := retire(in.freshPath, drop, filepath.Join(d, "l2.jsonl")); err == nil || !strings.Contains(err.Error(), "dropped to the re-hash list") {
		t.Fatalf("a key dropped to re-hash: %v", err)
	}
	if err := retire(in.freshPath, stat2, filepath.Join(d, "l0.jsonl"), "--limit", "1"); err == nil || !strings.Contains(err.Error(), "--limit is refused") {
		t.Fatalf("--limit under v3-custody: %v", err)
	}
	var attempts int
	if err := conn.QueryRow(ctx, `SELECT count(*) FROM ke_v3_retire_attempts`).Scan(&attempts); err != nil || attempts != 0 || fake.deletes != 0 {
		t.Fatalf("a refused run attempted %d / sent %d (%v)", attempts, fake.deletes, err)
	}
	// The send goes out, but the readback answers 500: the run fails and its attempt stays unresolved.
	fake.onDelete = func([]string) { fake.status["managed/k/eve.mp4"] = 500 }
	if err := retire(in.freshPath, stat2, ledger); err == nil || !strings.Contains(err.Error(), "no further batch") {
		t.Fatalf("a non-404 readback: %v", err)
	}
	if fake.deletes != 1 {
		t.Fatalf("want one DeleteObjects, got %d", fake.deletes)
	}
	if _, ok := fake.objects["managed/k/eve.mp4"]; ok {
		t.Fatal("the custodied key is still in R2")
	}
	// An unresolved earlier attempt refuses the next run before any send, until ke-v3-reconcile resolves it by HEAD.
	fake.onDelete = nil
	if err := retire(in.freshPath, stat2, filepath.Join(d, "l3.jsonl")); err == nil || !strings.Contains(err.Error(), "1 earlier KE V3 attempts are unresolved") {
		t.Fatalf("an unresolved attempt: %v", err)
	}
	if fake.deletes != 1 {
		t.Fatalf("a refused run sent: %d DeleteObjects", fake.deletes)
	}
	delete(fake.status, "managed/k/eve.mp4")
	if err := runKEV3Reconcile(ctx, []string{"--out", filepath.Join(d, "rec2"), "--apply"}); err != nil {
		t.Fatal(err)
	}
	var absent int
	if err := conn.QueryRow(ctx, `SELECT count(*) FROM ke_v3_retire_absent`).Scan(&absent); err != nil || absent != 1 {
		t.Fatalf("absent %d (%v)", absent, err)
	}
}
