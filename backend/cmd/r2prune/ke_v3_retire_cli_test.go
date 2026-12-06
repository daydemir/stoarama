package main

import (
	"context"
	"encoding/json"
	"net/http/httptest"
	"os"
	"path/filepath"
	"regexp"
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

// TestKEV3RetireCLIRefusesEveryDBKeyHoldPostgres is the offline export's backstop through runRetire itself: a recorded
// custody key whose --db-protect export carries a retireKeyHolds row refuses the whole run before any attempt or send,
// whatever typed class released the key's other holds.
func TestKEV3RetireCLIRefusesEveryDBKeyHoldPostgres(t *testing.T) {
	ctx, cfg, exec := keV3Schema(t)
	keV3PGEnv(t, cfg)
	fake := &keV3FakeR2{objects: map[string]keV3FakeObject{}, status: map[string]int{}, reg: newKEV3RegistryFake()}
	srv := httptest.NewServer(fake)
	defer srv.Close()
	t.Setenv("R2_ENDPOINT", srv.URL)
	t.Setenv("R2_ACCESS_KEY_ID", "k")
	t.Setenv("R2_SECRET_ACCESS_KEY", "s")
	t.Setenv("R2_BUCKET", "stoarama")
	endpoint := r2.EndpointSHA256(srv.URL)
	keV3Fence(exec, endpoint)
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

	// plain enters custody with no waiver at all; waived gets a delivery page link and a permanent R2 reservation that
	// its not_live_served and v3_transfer waivers release live.
	e := strings.Repeat("a", 32)
	plain, waived := "managed/k/a.mp4", "managed/k/eve.mp4"
	rows := [][3]string{{plain, "10", e}, {waived, "10", e}}
	fake.objects[plain] = keV3FakeObject{size: 10, etag: e}
	fake.objects[waived] = keV3FakeObject{size: 10, etag: e}
	exec(`INSERT INTO delivery_keep_holds(bucket,object_key,etag,size_bytes,recording_id,kind) VALUES('stoarama',$1,$2,10,70,'timeline')`,
		waived, e)
	// The reservation guard needs the real keep-20 view and day loaders, which this fixture replaces; every other
	// guard stays live.
	exec(`ALTER TABLE storage_survivor_reservations DISABLE TRIGGER ALL`)
	exec(`INSERT INTO storage_survivor_reservations(store,bucket,endpoint_sha256,location,source_kind,source_id,size_bytes,sha256,
 etag,manifest_sha256) SELECT 'r2','stoarama',$1,$2,'raw',c.id,10,$3,$4,$3 FROM recording_clips c WHERE c.object_key=$2`,
		endpoint, waived, strings.Repeat("c", 64), e)
	d := t.TempDir()
	in, args := keV3RecordInputs(t, d, rows, `{"key":"x/other","source":"served"}`)
	classes := "not_live_served,v3_transfer"
	if err := runKEV3Record(ctx, args("dry", "--supersede", classes)); err != nil {
		t.Fatal(err)
	}
	evidence := sha256Hex([]byte(mustRead(t, filepath.Join(d, "dry", "waived.tsv")) +
		mustRead(t, filepath.Join(d, "dry", "transfers.tsv"))))
	if err := runKEV3Record(ctx, args("rec", "--supersede", classes, "--apply",
		"--expect-eligible-sha256", sha256Hex([]byte(mustRead(t, filepath.Join(d, "dry", "eligible.tsv")))),
		"--expect-evidence-sha256", evidence)); err != nil {
		t.Fatal(err)
	}
	live := func(key string) string {
		t.Helper()
		var got *string
		if err := conn.QueryRow(ctx, `SELECT string_agg(DISTINCT class::text, ',' ORDER BY class::text)
 FROM ke_v3_live_waivers(ARRAY[$1])`, key).Scan(&got); err != nil {
			t.Fatal(err)
		}
		if got == nil {
			return ""
		}
		return *got
	}
	if got := live(waived); got != "not_live_served,v3_transfer" || live(plain) != "" {
		t.Fatalf("waivers: waived %q, plain %q", got, live(plain))
	}

	stat2 := filepath.Join(d, "stat2")
	writeKEV3Receipt(t, stat2, rows, keV3TestWalk(rows, false), false, time.Now().Add(time.Second), nil)
	liveStore, err := storeFromEnv()
	if err != nil {
		t.Fatal(err)
	}
	liveStore.repairProof = repairScopeProof{verified: true, keys: map[string]bool{}}
	prev := newObjectStore
	newObjectStore = func(_ repairScopeProof) (objectStore, error) { return liveStore, nil }
	t.Cleanup(func() { newObjectStore = prev })
	// protect writes the export's rows for one key: the reviewed owner prefix, then each set before nas_cleanup_hold.
	protect := filepath.Join(d, "protect.tsv")
	retire := func(key string, sets ...string) error {
		body := "owner_keep_prefix\tx/held/\n"
		for _, set := range sets {
			body += set + "\t" + key + "\n"
		}
		writeRetireFile(t, protect, body)
		list := key + "\t10\n"
		listPath := writeRetireFile(t, filepath.Join(d, "list.tsv"), list)
		return runRetire(ctx, []string{"--basis", "v3-custody", "--list", listPath, "--expected-sha256", sha256Hex([]byte(list)),
			"--fresh-listing", in.freshPath, "--keep", in.kPath, "--db-protect", protect, "--allowed-prefix", "managed/",
			"--ledger", filepath.Join(d, "ledger.jsonl"), "--gate", in.gate, "--stat-gate", stat2, "--run-id", "run-hold-00001",
			"--copier-root", in.root, "--gate-max-age", "24h"})
	}
	// One case per retireKeyHolds set, nas_cleanup_hold first: each refuses plain by name and sends nothing.
	refused := func(key, set string) {
		t.Helper()
		var attempts int
		if err := retire(key, set); err == nil || !strings.Contains(err.Error(), "db:"+set) {
			t.Fatalf("a %s hold admitted the run: %v", set, err)
		}
		if err := conn.QueryRow(ctx, `SELECT count(*) FROM ke_v3_retire_attempts`).Scan(&attempts); err != nil ||
			attempts != 0 || fake.deletes != 0 {
			t.Fatalf("a refused %s run attempted %d / sent %d (%v)", set, attempts, fake.deletes, err)
		}
	}
	for _, set := range []string{"nas_cleanup_hold", "stitch_input_hold", "nas_copy_pending", "nas_restore_pending",
		"nas_incident", "r2_survivor_key"} {
		if !retireKeyHolds[set] {
			t.Fatalf("%s is no longer a retireKeyHolds set", set)
		}
		refused(plain, set)
	}
	// owner_keep_key holds only repaired/ keys and needs the complete 5037-key repair proof, which no synthetic
	// fixture can satisfy; TestKEV3RetireRefusalKeepsOwnerKeepKeyThroughSkips covers its refusal at the judge.
	if !retireKeyHolds["owner_keep_key"] {
		t.Fatal("owner_keep_key is no longer a retireKeyHolds set")
	}
	// The waived key's live classes release its page_link and its reservation, but nas_cleanup_hold is never skipped:
	// each case still refuses by its own name, beside the set the waiver releases.
	for _, c := range []struct{ set, releases string }{
		{"nas_cleanup_hold", "page_link"},
		{"nas_cleanup_hold", "r2_survivor_key"},
	} {
		if err := retire(waived, c.set, c.releases); err == nil || !strings.Contains(err.Error(), "db:"+c.set) {
			t.Fatalf("a %s hold beside a waived %s: %v", c.set, c.releases, err)
		}
		var attempts int
		if err := conn.QueryRow(ctx, `SELECT count(*) FROM ke_v3_retire_attempts`).Scan(&attempts); err != nil ||
			attempts != 0 || fake.deletes != 0 {
			t.Fatalf("a refused cleanup-hold run attempted %d / sent %d (%v)", attempts, fake.deletes, err)
		}
	}
	// Last, the proof those refusals are the backstop and not the waiver failing: each waived set alone passes the
	// offline gate, and the not_live_served one goes on to delete the key.
	if err := retire(waived, "page_link"); err != nil {
		t.Fatalf("the not_live_served waiver did not release its page_link hold: %v", err)
	}
	if fake.deletes != 1 {
		t.Fatalf("the released key was not deleted: %d DeleteObjects", fake.deletes)
	}
	if _, ok := fake.objects[waived]; ok {
		t.Fatal("the released key is still in R2")
	}
}

// TestKEV3RetireCLIRefusesCopyEscapedDBKeyHoldPostgres is the same backstop over a real psql export: --db-protect is
// the output of protect.sql's own COPY statements, so a key holding a literal backslash arrives escaped (`\\`) and a
// reader that does not decode it looks up the real key and misses the nas_cleanup_hold over it. The test writes the
// export through pgx's CopyTo, which emits exactly psql's COPY text, and asserts the run refuses by that hold with no
// attempt and no send.
func TestKEV3RetireCLIRefusesCopyEscapedDBKeyHoldPostgres(t *testing.T) {
	ctx, cfg, exec := keV3Schema(t)
	keV3PGEnv(t, cfg)
	fake := &keV3FakeR2{objects: map[string]keV3FakeObject{}, status: map[string]int{}, reg: newKEV3RegistryFake()}
	srv := httptest.NewServer(fake)
	defer srv.Close()
	t.Setenv("R2_ENDPOINT", srv.URL)
	t.Setenv("R2_ACCESS_KEY_ID", "k")
	t.Setenv("R2_SECRET_ACCESS_KEY", "s")
	t.Setenv("R2_BUCKET", "stoarama")
	endpoint := r2.EndpointSHA256(srv.URL)
	keV3Fence(exec, endpoint)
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

	// One literal backslash in the object key, the shape COPY escapes.
	e := strings.Repeat("a", 32)
	escaped := `managed/k/back\slash.mp4`
	rows := [][3]string{{escaped, "10", e}}
	fake.objects[escaped] = keV3FakeObject{size: 10, etag: e}
	exec(`INSERT INTO recording_clips(recording_id,storage_destination_id,endpoint,bucket,object_key,size_bytes,fire_at,
 clip_start_at,clip_end_at,display_path) VALUES(70,1,'e','stoarama',$1,10,'2026-10-06T14:00:00Z','2026-10-06T14:00:00Z',
 '2026-10-06T14:01:00Z',$2)`, escaped, `S7/October/06/back\slash.mp4`)
	exec(`INSERT INTO nas_cleanup_plans(id,account_id,connection_id,label,report_sha256,manifest,plan_sha256,mode)
 VALUES(2,1,13,'cp-escape',repeat('a',64),'[]',repeat('b',64),'dry_run')`)
	exec(`INSERT INTO nas_cleanup_source_holds(plan_id,clip_id) SELECT 2,id FROM recording_clips WHERE object_key=$1`, escaped)

	d := t.TempDir()
	in, args := keV3RecordInputs(t, d, rows, `{"key":"x/other","source":"served"}`)
	_ = args
	// The export is what psql -XqAt writes: every COPY statement of protect.sql, through the protocol's CopyTo. The
	// reviewed repair scope cannot exist in a scratch database (its 5037 keys are pinned by digest), so the fixture
	// empties it and those two sets export no rows: the pre-install export a plan may still read.
	exec("DELETE FROM repair_recovery_scope")
	exec("DELETE FROM repair_recovery_closed")
	protect := filepath.Join(d, "protect.tsv")
	out, err := os.Create(protect)
	if err != nil {
		t.Fatal(err)
	}
	for _, m := range regexp.MustCompile(`(?s)COPY \((.*?)\) TO STDOUT;`).FindAllStringSubmatch(protectSQL, -1) {
		if _, err := conn.PgConn().CopyTo(ctx, out, "COPY ("+m[1]+") TO STDOUT;"); err != nil {
			t.Fatal(err)
		}
	}
	if err := out.Close(); err != nil {
		t.Fatal(err)
	}
	if body := mustRead(t, protect); !strings.Contains(body, `managed/k/back\\slash.mp4`) {
		t.Fatalf("the export does not carry the escaped key, so it proves nothing: %q", body)
	}

	liveStore, err := storeFromEnv()
	if err != nil {
		t.Fatal(err)
	}
	liveStore.repairProof = repairScopeProof{verified: true, keys: map[string]bool{}}
	prev := newObjectStore
	newObjectStore = func(_ repairScopeProof) (objectStore, error) { return liveStore, nil }
	t.Cleanup(func() { newObjectStore = prev })

	list := escaped + "\t10\n"
	listPath := writeRetireFile(t, filepath.Join(d, "list.tsv"), list)
	err = runRetire(ctx, []string{"--basis", "v3-custody", "--list", listPath, "--expected-sha256", sha256Hex([]byte(list)),
		"--fresh-listing", in.freshPath, "--keep", in.kPath, "--db-protect", protect, "--allowed-prefix", "managed/",
		"--ledger", filepath.Join(d, "ledger.jsonl"), "--gate", in.gate, "--stat-gate", keV3StatDir(in.gate),
		"--run-id", "run-copy-00001", "--copier-root", in.root, "--gate-max-age", "24h"})
	if err == nil || !strings.Contains(err.Error(), "db:nas_cleanup_hold") {
		t.Fatalf("a copy-escaped cleanup hold admitted the run: %v", err)
	}
	var attempts int
	if err := conn.QueryRow(ctx, `SELECT count(*) FROM ke_v3_retire_attempts`).Scan(&attempts); err != nil ||
		attempts != 0 || fake.deletes != 0 {
		t.Fatalf("a refused run attempted %d / sent %d (%v)", attempts, fake.deletes, err)
	}
	if _, ok := fake.objects[escaped]; !ok {
		t.Fatal("the held key left R2")
	}
}

// TestKEV3CopyEscapedHoldsPostgres pins every COPY escape through the real --db-protect reader exactly as retire's
// v3-custody basis builds its holds (retireDBHolds). Each of the seven escapes COPY writes appears in protect.sql's
// export of a real nas_cleanup_hold key, the export still carries one row per line (a newline key cannot split one),
// and the decoded key matches its hold. The name keeps the KEV3 prefix so the CI step's regex runs it.
func TestKEV3CopyEscapedHoldsPostgres(t *testing.T) {
	ctx, cfg, exec := keV3Schema(t)
	conn, err := pgx.ConnectConfig(ctx, cfg)
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close(context.Background())
	// The literal byte, and the two characters COPY writes for it.
	escapes := []struct {
		name string
		b    byte
		copy string
	}{
		{"backslash", '\\', `\\`}, {"tab", '\t', `\t`}, {"newline", '\n', `\n`}, {"carriage", '\r', `\r`},
		{"backspace", '\b', `\b`}, {"formfeed", '\f', `\f`}, {"verticaltab", '\v', `\v`},
	}
	exec(`INSERT INTO nas_cleanup_plans(id,account_id,connection_id,label,report_sha256,manifest,plan_sha256,mode)
 VALUES(2,1,13,'cp-escapes',repeat('a',64),'[]',repeat('b',64),'dry_run')`)
	var keys []string
	for _, c := range escapes {
		key := "managed/k/esc-" + c.name + "-" + string(c.b) + ".mp4"
		keys = append(keys, key)
		exec(`INSERT INTO recording_clips(recording_id,storage_destination_id,endpoint,bucket,object_key,size_bytes,fire_at,
 clip_start_at,clip_end_at,display_path) VALUES(70,1,'e','stoarama',$1,10,'2026-10-06T14:00:00Z','2026-10-06T14:00:00Z',
 '2026-10-06T14:01:00Z',$2)`, key, "S7/October/06/esc-"+c.name+".mp4")
		exec(`INSERT INTO nas_cleanup_source_holds(plan_id,clip_id) SELECT 2,id FROM recording_clips WHERE object_key=$1`, key)
	}
	// The reviewed repair scope cannot exist in a scratch database (its 5037 keys are pinned by digest), so the
	// fixture empties it and those two sets export no rows: the pre-install export a plan may still read.
	exec("DELETE FROM repair_recovery_scope")
	exec("DELETE FROM repair_recovery_closed")
	protect := filepath.Join(t.TempDir(), "protect.tsv")
	out, err := os.Create(protect)
	if err != nil {
		t.Fatal(err)
	}
	for _, m := range regexp.MustCompile(`(?s)COPY \((.*?)\) TO STDOUT;`).FindAllStringSubmatch(protectSQL, -1) {
		if _, err := conn.PgConn().CopyTo(ctx, out, "COPY ("+m[1]+") TO STDOUT;"); err != nil {
			t.Fatal(err)
		}
	}
	if err := out.Close(); err != nil {
		t.Fatal(err)
	}
	body := mustRead(t, protect)
	// Every escape reached the file as COPY writes it, and the newline key stayed on one line.
	for _, c := range escapes {
		if want := "nas_cleanup_hold\tmanaged/k/esc-" + c.name + "-" + c.copy + ".mp4\n"; !strings.Contains(body, want) {
			t.Fatalf("the export does not carry %s as %q", c.name, want)
		}
	}
	lines := 0
	for _, line := range strings.Split(strings.TrimSuffix(body, "\n"), "\n") {
		if strings.HasPrefix(line, "nas_cleanup_hold\t") {
			lines++
		}
	}
	if lines != len(escapes) {
		t.Fatalf("the export carries %d nas_cleanup_hold lines, want %d: a key split one", lines, len(escapes))
	}
	holds, err := retireDBHolds(mustFile(t, protect))
	if err != nil {
		t.Fatal(err)
	}
	r := &rules{Keys: map[string]keyRule{}}
	if err := r.loadDBProtect(mustFile(t, protect)); err != nil {
		t.Fatal(err)
	}
	for _, key := range keys {
		if got := keV3OfflineHold(key, holds, r, keV3Skip{}); got != "db:nas_cleanup_hold" {
			t.Fatalf("%q decodes to no cleanup hold: %q", key, got)
		}
	}
}

// TestKEV3RetireCLIReducesWireAdmissionPostgres drives runRetire's retired-admission path with keys that pass the offline
// judge, then makes the wire's final admission raise a database exception carrying a secret. The ledger row for the
// failed key must name the SQLSTATE only, never the raised text, and nothing may be deleted.
func TestKEV3RetireCLIReducesWireAdmissionPostgres(t *testing.T) {
	ctx, cfg, exec := keV3Schema(t)
	keV3PGEnv(t, cfg)
	fake := &keV3FakeR2{objects: map[string]keV3FakeObject{}, status: map[string]int{}, reg: newKEV3RegistryFake()}
	srv := httptest.NewServer(fake)
	defer srv.Close()
	t.Setenv("R2_ENDPOINT", srv.URL)
	t.Setenv("R2_ACCESS_KEY_ID", "k")
	t.Setenv("R2_SECRET_ACCESS_KEY", "s")
	t.Setenv("R2_BUCKET", "stoarama")
	endpoint := r2.EndpointSHA256(srv.URL)
	keV3Fence(exec, endpoint)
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
	key := "managed/k/eve.mp4"
	rows := [][3]string{{key, "10", e}}
	fake.objects[key] = keV3FakeObject{size: 10, etag: e}
	d := t.TempDir()
	in, args := keV3RecordInputs(t, d, rows, `{"key":"x/other","source":"served"}`)
	if err := runKEV3Record(ctx, args("rec", "--apply", "--expect-eligible-sha256", sha256Hex([]byte(key+"\t10\t"+e+"\n")), "--expect-evidence-sha256", sha256Hex(nil))); err != nil {
		t.Fatal(err)
	}
	// The wire's last admission raises: the fault sits under the same secret the driver's text must never reach.
	exec(`CREATE OR REPLACE FUNCTION ke_v3_retire_admit(keys text[], run text, gate text, stat text) RETURNS void
 LANGUAGE plpgsql VOLATILE AS $$ BEGIN RAISE EXCEPTION 'secret-detail-xyz'; END $$`)
	stat2 := filepath.Join(d, "stat2")
	writeKEV3Receipt(t, stat2, rows, keV3TestWalk(rows, false), false, time.Now().Add(time.Second), nil)
	list := key + "\t10\n"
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

	if err := runRetire(ctx, []string{"--basis", "v3-custody", "--list", listPath, "--expected-sha256", sha256Hex([]byte(list)),
		"--fresh-listing", in.freshPath, "--keep", in.kPath, "--db-protect", protect, "--allowed-prefix", "managed/",
		"--ledger", ledger, "--gate", in.gate, "--stat-gate", stat2, "--run-id", "run-admit-00001", "--copier-root", in.root,
		"--gate-max-age", "24h"}); err == nil || !strings.Contains(err.Error(), "SQLSTATE P0001") {
		t.Fatalf("a raising wire admission: %v", err)
	}
	if fake.deletes != 0 {
		t.Fatalf("a refused admission sent %d DeleteObjects", fake.deletes)
	}
	var detail string
	for _, line := range strings.Split(strings.TrimSpace(mustRead(t, ledger)), "\n") {
		var row ledgerRow
		if err := json.Unmarshal([]byte(line), &row); err == nil && row.Outcome == outcomeFailed {
			detail = row.Detail
		}
	}
	if !strings.Contains(detail, "SQLSTATE P0001") || strings.Contains(detail, "secret-detail-xyz") {
		t.Fatalf("the retire ledger's detail for a raising admission: %q", detail)
	}
}

// TestKEV3RetireRefusalKeepsOwnerKeepKeyThroughSkips: the same backstop for owner_keep_key, which needs the complete
// repair proof and so has no synthetic run-level case. The holds come from retireDBHolds over a COPY-format export, and
// the key is refused by name both with no skips and beside a live not_live_served and v3_transfer waiver.
func TestKEV3RetireRefusalKeepsOwnerKeepKeyThroughSkips(t *testing.T) {
	key := "repaired/raw/7/keep.mp4"
	protect := writeRetireFile(t, filepath.Join(t.TempDir(), "protect.tsv"),
		"owner_keep_key\t"+key+"\npage_link\tmanaged/a.mp4\n")
	holds, err := retireDBHolds(mustFile(t, protect))
	if err != nil {
		t.Fatal(err)
	}
	m := keV3Custody{Key: key, Size: 10, ETag: strings.Repeat("a", 32)}
	for name, c := range map[string]struct {
		skip  keV3Skip
		holds map[string][]string
	}{
		"no skips":            {keV3Skip{}, holds},
		"every typed waiving": {keV3Skip{pageLink: map[string]bool{key: true}, transferred: map[string]bool{key: true}}, holds},
	} {
		t.Run(name, func(t *testing.T) {
			if got := keV3RetireRefusal(m, []string{"repaired/", "managed/"}, nil, c.holds, &rules{}, c.skip); got != "db:owner_keep_key" {
				t.Fatalf("an owner_keep_key hold: %q", got)
			}
		})
	}
}

// TestKEV3RetireRefusalKeepsCleanupHoldThroughSkips: the offline export's backstop at retire's own gate. A
// nas_cleanup_hold row survives a live not_live_served (page_link) and a live v3_transfer (survivor_reservation) waiver
// that releases the key's other hold, so keV3RetireRefusal still refuses it by name. The run-level cases record those
// waivers live in TestKEV3RetireCLIRefusesEveryDBKeyHoldPostgres; this pins the judge itself, for each skip the
// predicates set.
func TestKEV3RetireRefusalKeepsCleanupHoldThroughSkips(t *testing.T) {
	key := "managed/a.mp4"
	m := keV3Custody{Key: key, Size: 10, ETag: strings.Repeat("a", 32)}
	r := &rules{}
	for name, c := range map[string]struct {
		skip  keV3Skip
		holds []string
	}{
		"not_live_served releases page_link":   {keV3Skip{pageLink: map[string]bool{key: true}}, []string{"page_link", "nas_cleanup_hold"}},
		"v3_transfer releases the reservation": {keV3Skip{transferred: map[string]bool{key: true}}, []string{"r2_survivor_key", "nas_cleanup_hold"}},
	} {
		t.Run(name, func(t *testing.T) {
			holds := map[string][]string{key: c.holds}
			if got := keV3RetireRefusal(m, []string{"managed/"}, nil, holds, r, c.skip); got != "db:nas_cleanup_hold" {
				t.Fatalf("a cleanup hold a typed waiver released the key's other hold under: %q", got)
			}
		})
	}
}
