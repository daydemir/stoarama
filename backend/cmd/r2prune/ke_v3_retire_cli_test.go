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
	if err := runKEV3Record(ctx, args("rec", "--apply")); err != nil {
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

	err = runRetire(ctx, []string{"--basis", "v3-custody", "--list", listPath, "--expected-sha256", sha256Hex([]byte(list)),
		"--fresh-listing", in.freshPath, "--keep", in.kPath, "--db-protect", protect, "--allowed-prefix", "managed/",
		"--ledger", ledger, "--gate", in.gate, "--stat-gate", stat2, "--run-id", "run-cli-00001", "--copier-root", in.root,
		"--gate-max-age", "24h"})
	if err != nil {
		t.Fatalf("retire: %v", err)
	}
	if fake.deletes != 1 {
		t.Fatalf("want one DeleteObjects, got %d", fake.deletes)
	}
	if _, ok := fake.objects["managed/k/eve.mp4"]; ok {
		t.Fatal("the custodied key is still in R2")
	}
	var absent int
	if err := conn.QueryRow(ctx, `SELECT count(*) FROM ke_v3_retire_absent`).Scan(&absent); err != nil || absent != 1 {
		t.Fatalf("absent %d (%v)", absent, err)
	}
}
