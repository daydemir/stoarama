package main

import (
	"context"
	"fmt"
	"net/url"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
)

// TestKEV3RestoreProofPostgres is the one-time V5 proof for the DB shrink checklist, not a CI test (CI's pg_dump
// need not match its server): a full pg_dump/pg_restore keeps every waiver waiving and every receipt sealed, because
// pg_dump creates triggers after the data; a data-only restore fires the ALWAYS triggers and refuses. Run it with
// STOARAMA_KEV3_RESTORE_PROOF=1 and PG_BIN set to the server's own client tools, and record its -v output.
func TestKEV3RestoreProofPostgres(t *testing.T) {
	if os.Getenv("STOARAMA_KEV3_RESTORE_PROOF") != "1" {
		t.Skip("set STOARAMA_KEV3_RESTORE_PROOF=1 and PG_BIN to run the one-time restore proof")
	}
	bin := os.Getenv("PG_BIN")
	ctx, cfg, seed := keV3Schema(t)
	keV3Fence(seed, strings.Repeat("e", 64))
	keV3AddUnit(seed, 10, keV3BaseUnit("S7/October/01", "a.mp4"))
	conn, err := pgx.ConnectConfig(ctx, cfg)
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close(context.Background())
	if err := keV3Record(ctx, conn, []keV3Member{{"managed/k/a.mp4", 10, strings.Repeat("a", 32), 7, "2026-10-01", "2026-10-01"}},
		func(r *keV3Receipt) { r.Classes = keV3Classes{keV3NASTerminal} }); err != nil {
		t.Fatal(err)
	}
	// The fixture seeds catalog rows without their unrelated parents (accounts, keys, destinations, streams); drop
	// exactly those foreign keys so the restore below is clean with --exit-on-error.
	for _, c := range [][2]string{{"connections", "connections_account_id_fkey"}, {"connections", "connections_api_key_id_fkey"},
		{"recordings", "recordings_account_id_fkey"}, {"recordings", "recordings_storage_destination_id_fkey"},
		{"recordings", "recordings_stream_id_fkey"}, {"recording_clips", "recording_clips_storage_destination_id_fkey"},
		{"repair_recovery_scope", "repair_recovery_scope_clip_id_fkey"}} {
		seed("ALTER TABLE " + c[0] + " DROP CONSTRAINT " + c[1])
	}
	schema := cfg.RuntimeParams["search_path"]
	run := func(name string, args ...string) (string, error) {
		out, err := exec.Command(filepath.Join(bin, name), args...).CombinedOutput()
		return string(out), err
	}
	version, err := run("pg_dump", "--version")
	if err != nil {
		t.Fatal(version, err)
	}
	var server string
	if err := conn.QueryRow(ctx, "SHOW server_version").Scan(&server); err != nil {
		t.Fatal(err)
	}
	t.Logf("server %s, %s", server, strings.TrimSpace(version))
	src := os.Getenv("STOARAMA_TEST_DATABASE_URL")
	dump := filepath.Join(t.TempDir(), "kev3.dump")
	if out, err := run("pg_dump", "-Fc", "-n", schema, "-f", dump, "-d", src); err != nil {
		t.Fatal(out, err)
	}
	// fresh is a new empty database, as its pgx config (searching the dumped schema) and its URL for pg_restore.
	fresh := func(label string) (*pgx.ConnConfig, string) {
		t.Helper()
		name := fmt.Sprintf("kev3_%s_%d", label, time.Now().UnixNano())
		if _, err := conn.Exec(ctx, "CREATE DATABASE "+name); err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() {
			c, err := pgx.ConnectConfig(context.Background(), cfg)
			if err == nil {
				c.Exec(context.Background(), "DROP DATABASE "+name+" WITH (FORCE)")
				c.Close(context.Background())
			}
		})
		c := cfg.Copy()
		c.Database = name
		u, err := url.Parse(src)
		if err != nil {
			t.Fatal(err)
		}
		u.Path = "/" + name
		return c, u.String()
	}
	check := func(c *pgx.ConnConfig) string {
		t.Helper()
		db, err := pgx.ConnectConfig(ctx, c)
		if err != nil {
			t.Fatal(err)
		}
		defer db.Close(context.Background())
		var got string
		if err := db.QueryRow(ctx, `SELECT format('receipts %s sealed %s waivers_sealed %s; waivers %s; refusal %s',
 (SELECT count(*) FROM ke_v3_receipts), (SELECT bool_and(ke_v3_receipt_sealed(id)) FROM ke_v3_receipts),
 (SELECT bool_and(ke_v3_waivers_sealed(id)) FROM ke_v3_receipts), (SELECT count(*) FROM ke_v3_waivers),
 (SELECT coalesce(x.why, 'none') FROM ke_v3_custody c, ke_v3_refusals(ARRAY[c.object_key], ARRAY[c.stream_id],
  ARRAY[c.first_day], ARRAY[c.last_day]) x))`).Scan(&got); err != nil {
			t.Fatal(err)
		}
		return got
	}
	want := "receipts 1 sealed t waivers_sealed t; waivers 1; refusal none"
	if got := check(cfg); got != want {
		t.Fatalf("source: %s", got)
	}
	full, fullURL := fresh("full")
	if out, err := run("pg_restore", "--exit-on-error", "-d", fullURL, dump); err != nil {
		t.Fatal(out, err)
	}
	if got := check(full); got != want {
		t.Fatalf("full restore: %s", got)
	}
	t.Logf("full pg_dump/pg_restore: %s", want)
	data, dataURL := fresh("data")
	if out, err := run("pg_restore", "--schema-only", "--exit-on-error", "-d", dataURL, dump); err != nil {
		t.Fatal(out, err)
	}
	// The ALWAYS triggers fire on a data-only restore: the receipts' COPY runs the seal trigger and fails, so their
	// custody and waivers have no parent. No KE V3 row lands.
	out, err := run("pg_restore", "--data-only", "-d", dataURL, dump)
	var refused []string
	for _, l := range strings.Split(out, "\n") {
		if strings.Contains(l, `COPY failed for table "ke_v3_`) {
			refused = append(refused, strings.TrimSpace(l))
		}
	}
	if err == nil || len(refused) != 3 {
		t.Fatalf("a data-only restore was not refused on all three KE V3 tables: %v\n%s", err, out)
	}
	for _, l := range refused {
		t.Logf("data-only restore refused: %s", l)
	}
	db, err := pgx.ConnectConfig(ctx, data)
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close(context.Background())
	var rows string
	if err := db.QueryRow(ctx, `SELECT format('receipts %s custody %s waivers %s', (SELECT count(*) FROM ke_v3_receipts),
 (SELECT count(*) FROM ke_v3_custody), (SELECT count(*) FROM ke_v3_waivers))`).Scan(&rows); err != nil || rows != "receipts 0 custody 0 waivers 0" {
		t.Fatalf("data-only restore wrote KE V3 rows: %s %v", rows, err)
	}
	t.Logf("data-only restore: %s", rows)
}
