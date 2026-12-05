package main

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
	"golang.org/x/text/unicode/norm"
)

const keV3TestWalker = "4444444444444444444444444444444444444444444444444444444444444444"

func sha256Hex(b []byte) string {
	s := sha256.Sum256(b)
	return hex.EncodeToString(s[:])
}

// writeKEV3Gate writes a gate directory the way v3verify.py --md5 does: manifest.tsv (key, size, ETag), walk.jsonl
// (one [status, size, md5, NFD key] line per key in key order) and receipt.json, verified now. edit may change the
// receipt.
func writeKEV3Gate(t *testing.T, dir string, rows [][3]string, walk string, edit func(map[string]any)) string {
	t.Helper()
	var manifest strings.Builder
	var total int64
	for _, r := range rows {
		fmt.Fprintf(&manifest, "%s\t%s\t%s\n", r[0], r[1], r[2])
		n, _ := strconv.ParseInt(r[1], 10, 64)
		total += n
	}
	if walk == "" {
		for _, r := range rows { // already in key order in every test
			b, _ := json.Marshal([]any{"ok", json.Number(r[1]), r[2], norm.NFD.String(r[0])})
			walk += string(b) + "\n"
		}
	}
	if err := os.MkdirAll(dir, 0o755); err != nil {
		t.Fatal(err)
	}
	receipt := map[string]any{"manifest_sha256": sha256Hex([]byte(manifest.String())), "manifest_keys": len(rows),
		"manifest_bytes": total, "v3_uuid": keV3VolumeUUID, "mount": "/Volumes/V3", "fs_type": "hfs", "md5": true,
		"verified_at": time.Now().UTC().Format(time.RFC3339), "walk_sha256": sha256Hex([]byte(walk)),
		"walker_sha256": keV3TestWalker, "match": len(rows), "missing": 0, "differ": 0, "clash": 0, "pass": true}
	if edit != nil {
		edit(receipt)
	}
	b, _ := json.Marshal(receipt)
	for name, body := range map[string]string{"manifest.tsv": manifest.String(), "walk.jsonl": walk, "receipt.json": string(b)} {
		writeRetireFile(t, filepath.Join(dir, name), body)
	}
	return dir
}

func readTestGate(dir string) (keV3Gate, error) {
	in := newInputSet()
	return readKEV3Gate(func(_, p string) (sourceFile, error) { return in.file(p) }, dir, keV3TestWalker)
}

func TestKEV3GateProvesEveryKey(t *testing.T) {
	e := strings.Repeat("a", 32)
	nfc, nfd := "managed/k/é.mp4", "managed/k/é.mp4"
	rows := [][3]string{{"managed/k/a.mp4", "10", e}, {nfc, "20", e}}
	g, err := readTestGate(writeKEV3Gate(t, t.TempDir(), rows, "", nil))
	if err != nil || len(g.Members) != 2 || string(g.Members[1].NFD) != nfd || keV3Fresh(g, time.Hour) != nil {
		t.Fatalf("passing gate refused or misread: %+v %v", g, err)
	}
	line := func(row ...any) string {
		b, _ := json.Marshal(row)
		return string(b) + "\n"
	}
	first := line("ok", 10, e, "managed/k/a.mp4")
	for name, c := range map[string]struct {
		walk string
		edit func(map[string]any)
		rows [][3]string
		want string
	}{
		"not pass":          {edit: func(r map[string]any) { r["pass"] = false }, want: "not a passing"},
		"no md5":            {edit: func(r map[string]any) { r["md5"] = false }, want: "not a passing"},
		"a differ":          {edit: func(r map[string]any) { r["differ"] = 1 }, want: "not a passing"},
		"cancelling counts": {edit: func(r map[string]any) { r["differ"], r["missing"] = 1, -1 }, want: "not a passing"},
		"other walker":      {edit: func(r map[string]any) { r["walker_sha256"] = strings.Repeat("5", 64) }, want: "walker"},
		"other volume":      {edit: func(r map[string]any) { r["v3_uuid"] = "X" }, want: "V3 volume"},
		"no verified_at":    {edit: func(r map[string]any) { delete(r, "verified_at") }, want: "verified_at"},
		"manifest moved":    {edit: func(r map[string]any) { r["manifest_sha256"] = strings.Repeat("0", 64) }, want: "bytes its receipt"},
		"bytes differ":      {edit: func(r map[string]any) { r["manifest_bytes"] = 31 }, want: "its receipt 31"},
		"wrong md5":         {walk: first + line("ok", 20, strings.Repeat("b", 32), nfd), want: "does not prove"},
		"wrong size":        {walk: first + line("ok", 21, e, nfd), want: "does not prove"},
		"fractional size":   {walk: first + `["ok", 20.5, "` + e + `", "` + nfd + `"]` + "\n", want: "not a [status"},
		"string size":       {walk: first + line("ok", "20", e, nfd), want: "not a [status"},
		"extra element":     {walk: first + line("ok", 20, e, nfd, "x"), want: "not a [status"},
		"NFC path":          {walk: first + line("ok", 20, e, nfc), want: "does not prove"},
		"refused":           {walk: first + line("alias", 20, e, nfd), want: "not ok"},
		"short walk":        {walk: first, want: "proves 1 of 2"},
		"extra walk":        {walk: first + line("ok", 20, e, nfd) + first, want: "extra"},
		"multipart etag":    {rows: [][3]string{{"managed/k/a.mp4", "10", e + "-2"}}, want: "single-part"},
		"zero bytes":        {rows: [][3]string{{"managed/k/a.mp4", "0", e}}, want: "positive size"},
	} {
		t.Run(name, func(t *testing.T) {
			r := rows
			if c.rows != nil {
				r = c.rows
			}
			if _, err := readTestGate(writeKEV3Gate(t, t.TempDir(), r, c.walk, c.edit)); err == nil || !strings.Contains(err.Error(), c.want) {
				t.Fatalf("want %q, got %v", c.want, err)
			}
		})
	}
	for name, at := range map[string]time.Time{"stale": time.Now().Add(-25 * time.Hour), "future": time.Now().Add(time.Hour)} {
		g, err := readTestGate(writeKEV3Gate(t, t.TempDir(), rows, "", func(r map[string]any) { r["verified_at"] = at.UTC().Format(time.RFC3339) }))
		if err != nil || keV3Fresh(g, keV3GateMaxAge) == nil {
			t.Fatalf("%s gate accepted: %v", name, err)
		}
	}
}

// writeKEV3Ledger writes a v3copy ledger: its whole plan, a chunks.jsonl line per finished chunk (index to exit), and
// closed.json when closed.
func writeKEV3Ledger(t *testing.T, dir string, noClobber bool, chunks []string, finished map[int]int, closed bool) {
	t.Helper()
	if err := os.MkdirAll(filepath.Join(dir, "plan"), 0o755); err != nil {
		t.Fatal(err)
	}
	shas := make([]string, len(chunks))
	for i, body := range chunks {
		writeRetireFile(t, filepath.Join(dir, "plan", fmt.Sprintf("chunk-%05d.tsv", i)), body)
		shas[i] = sha256Hex([]byte(body))
	}
	plan, _ := json.Marshal(map[string]any{"no_clobber": noClobber, "chunks": len(chunks), "members_sha256": shas})
	writeRetireFile(t, filepath.Join(dir, "plan.json"), string(plan))
	var lines strings.Builder
	for i, exit := range finished {
		fmt.Fprintf(&lines, `{"chunk": %d, "exit": %d, "members_sha256": "%s"}`+"\n", i, exit, shas[i])
	}
	writeRetireFile(t, filepath.Join(dir, "chunks.jsonl"), lines.String())
	if closed {
		writeRetireFile(t, filepath.Join(dir, "closed.json"), `{"reason":"exited"}`+"\n")
	}
}

func appendLine(t *testing.T, path, line string) {
	t.Helper()
	f, err := os.OpenFile(path, os.O_APPEND|os.O_WRONLY, 0)
	if err != nil {
		t.Fatal(err)
	}
	defer f.Close()
	fmt.Fprintln(f, line)
}

func TestKEV3CopyingSeesEveryPlannedChunk(t *testing.T) {
	// A closed old copier with an unfinished chunk; a running no-clobber copier with chunk 2 still queued.
	ledgers := func(r string) {
		writeKEV3Ledger(t, filepath.Join(r, "ledger-2"), false, []string{"k/a\t10\n", "k/b\t10\n"}, map[int]int{0: 0}, true)
		writeKEV3Ledger(t, filepath.Join(r, "ledger-3"), true, []string{"k/c\t10\n", "k/d\t10\n", "k/e\t10\n"}, map[int]int{0: 0, 1: 1}, false)
	}
	root := t.TempDir()
	ledgers(root)
	busy, err := keV3Copying(root)
	if err != nil || fmt.Sprint(busy) != "map[k/e:true]" {
		t.Fatalf("busy %v %v", busy, err)
	}
	if err := keV3NotCopying([]keV3Custody{{Key: "k/e"}}, busy); err == nil || !strings.Contains(err.Error(), "not finished") {
		t.Fatalf("a queued key was not refused: %v", err)
	}
	for name, c := range map[string]struct {
		mutate func(string)
		want   string
	}{
		"open old copier": {func(r string) { os.Remove(filepath.Join(r, "ledger-2", "closed.json")) }, "old copier"},
		"no plan":         {func(r string) { os.Remove(filepath.Join(r, "ledger-3", "plan.json")) }, "has no plan"},
		"changed chunk": {func(r string) {
			writeRetireFile(t, filepath.Join(r, "ledger-3", "plan", "chunk-00002.tsv"), "k/x\t1\n")
		}, "missing or changed"},
		"orphan chunk": {func(r string) { writeRetireFile(t, filepath.Join(r, "ledger-3", "plan", "chunk-00009.tsv"), "") }, "plan files"},
		"line not planned": {func(r string) {
			appendLine(t, filepath.Join(r, "ledger-3", "chunks.jsonl"), `{"chunk": 7, "exit": 0, "members_sha256": "x"}`)
		}, "not a planned chunk"},
		"line repeated": {func(r string) {
			appendLine(t, filepath.Join(r, "ledger-3", "chunks.jsonl"), `{"chunk": 0, "exit": 0, "members_sha256": "`+sha256Hex([]byte("k/c\t10\n"))+`"}`)
		}, "repeated"},
	} {
		t.Run(name, func(t *testing.T) {
			r := t.TempDir()
			ledgers(r)
			c.mutate(r)
			if _, err := keV3Copying(r); err == nil || !strings.Contains(err.Error(), c.want) {
				t.Fatalf("want %q, got %v", c.want, err)
			}
		})
	}
	if _, err := keV3Copying(t.TempDir()); err == nil {
		t.Fatal("a root with no ledger was accepted")
	}
}

func mustRead(t *testing.T, p string) string {
	t.Helper()
	b, err := os.ReadFile(p)
	if err != nil {
		t.Fatal(err)
	}
	return string(b)
}

// keV3PGEnv points libpq-style connections (pgx.Connect(ctx, "")) at the test schema.
func keV3PGEnv(t *testing.T, cfg *pgx.ConnConfig) {
	t.Setenv("PGHOST", cfg.Host)
	t.Setenv("PGPORT", fmt.Sprint(cfg.Port))
	t.Setenv("PGDATABASE", cfg.Database)
	t.Setenv("PGUSER", cfg.User)
	t.Setenv("PGPASSWORD", cfg.Password)
	t.Setenv("PGSSLMODE", "disable")
	t.Setenv("PGOPTIONS", "-c search_path="+cfg.RuntimeParams["search_path"])
}

// keV3Fence seeds #797's drained writer fence for endpointSHA and the closed reviewed repair scope.
func keV3Fence(exec func(string, ...any), endpointSHA string) {
	for _, table := range []string{"repair_recovery_scope", "repair_recovery_closed", "r2_retirement_writer_fences"} {
		exec("ALTER TABLE " + table + " DISABLE TRIGGER ALL")
	}
	exec(`INSERT INTO repair_recovery_scope(clip_id,bucket,endpoint_sha256,original_key,original_size,original_sha256,
 repaired_key,repaired_size,repaired_sha256,kind)
 SELECT i,'stoarama',$1,'raw/'||i,1,$2,'repaired/raw/'||i,1,$2,'historical_restore' FROM generate_series(1,$3::int) i`,
		endpointSHA, strings.Repeat("a", 64), repairScopeCount)
	exec("INSERT INTO repair_recovery_closed DEFAULT VALUES")
	exec(`INSERT INTO r2_retirement_writer_fences(bucket,endpoint_sha256,activated_at,drain_not_before)
 VALUES('stoarama',$1,now()-interval '9 days',now()-interval '2 days')`, endpointSHA)
}

// TestKEV3RecordPostgres records a gate end to end: refused keys (K, live window, not KE, served by the pinned
// generation, already in custody) are reported and left out, the rest are sealed in one receipt under the drained
// fence, the record locks and the publication freeze, and the copier exclusion names every custody key. A key only an
// unpinned generation names (a.mp4) leaves ("old gss versions i dont care").
func TestKEV3RecordPostgres(t *testing.T) {
	ctx, cfg, exec := keV3Schema(t)
	reg, pinned := keV3RecordRegistry(t, ctx, cfg, exec, "managed/k/listed.mp4")
	reg.generation(t, strings.Repeat("7", 32), pinned, 8, "managed/k/a.mp4")
	e := strings.Repeat("a", 32)
	rows := [][3]string{{"managed/k/a.mp4", "10", e}, {"managed/k/b.mp4", "10", e}, {"managed/k/eve.mp4", "10", e},
		{"managed/k/listed.mp4", "10", e}, {"managed/k/live.mp4", "10", e}, {"managed/k/nonke.mp4", "10", e}}
	d := t.TempDir()
	files, args := keV3RecordInputs(t, d, rows, `{"key":"managed/k/b.mp4","source":"ke-sole-copy"}`)
	kPath, freshPath, root, fresh := files.kPath, files.freshPath, files.root, files.fresh
	if err := runKEV3Record(ctx, args("dry")); err != nil {
		t.Fatal(err)
	}
	conn, err := pgx.ConnectConfig(ctx, cfg)
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close(context.Background())
	custody := func() (n int) {
		t.Helper()
		if err := conn.QueryRow(ctx, "SELECT count(*) FROM ke_v3_custody").Scan(&n); err != nil {
			t.Fatal(err)
		}
		return n
	}
	if n := custody(); n != 0 {
		t.Fatalf("dry run recorded %d", n)
	}
	wantRefused := "managed/k/b.mp4\t10\tin_k:ke-sole-copy\nmanaged/k/listed.mp4\t10\tserved_pinned_generation\n" +
		"managed/k/live.mp4\t10\tlive_keep20_window\nmanaged/k/nonke.mp4\t10\tnot_keep_everything\n"
	if got := mustRead(t, filepath.Join(d, "dry", "refused.tsv")); got != wantRefused {
		t.Fatalf("refused report %q", got)
	}
	if got := mustRead(t, filepath.Join(d, "dry", "eligible.tsv")); got != "managed/k/a.mp4\t10\t"+e+"\nmanaged/k/eve.mp4\t10\t"+e+"\n" {
		t.Fatalf("eligible list %q", got)
	}
	// The apply needs the freeze row: frozen, at the current.json ETag the run read, naming the pinned generation.
	if err := runKEV3Record(ctx, args("unfrozen", "--apply")); err == nil || !strings.Contains(err.Error(), "publication freeze unproven") {
		t.Fatalf("record without the freeze: %v", err)
	}
	keV3Freeze(t, exec, reg, pinned)
	if err := runKEV3Record(ctx, args("apply", "--apply")); err != nil {
		t.Fatal(err)
	}
	var keys, stream int64
	var first, last string
	if err := conn.QueryRow(ctx, `SELECT x.keys, c.stream_id, c.first_day::text, c.last_day::text FROM ke_v3_receipts x
 JOIN ke_v3_custody c ON c.receipt_id=x.id WHERE c.object_key='managed/k/eve.mp4'`).Scan(&keys, &stream, &first, &last); err != nil ||
		keys != 2 || stream != 7 || first != "2026-11-09" || last != "2026-11-09" {
		t.Fatalf("recorded receipt %d %d %s %s %v", keys, stream, first, last, err)
	}
	if got := mustRead(t, filepath.Join(d, "apply", "custody-exclude.txt")); got != "managed/k/a.mp4\nmanaged/k/eve.mp4\n" {
		t.Fatalf("exclusion %q", got)
	}
	// A later gate over a custody key reports it in custody.
	gate2 := writeKEV3Gate(t, filepath.Join(d, "gate2"), rows[:1], "", nil)
	if err := runKEV3Record(ctx, append(args("again", "--apply"), "--gate", gate2)); err != nil ||
		mustRead(t, filepath.Join(d, "again", "refused.tsv")) != "managed/k/a.mp4\t10\tin_custody\n" {
		t.Fatalf("custody key not reported: %v", err)
	}
	// A key a copier may still write, a held NAS day lane, or a missing fence refuses; nothing is recorded.
	writeKEV3Ledger(t, filepath.Join(root, "ledger-4"), true, []string{"managed/k/eve.mp4\t10\n"}, nil, false)
	if err := runKEV3Record(ctx, args("busy")); err == nil || !strings.Contains(err.Error(), "not finished") {
		t.Fatalf("a key being copied was accepted: %v", err)
	}
	os.RemoveAll(filepath.Join(root, "ledger-4"))
	gate3 := writeKEV3Gate(t, filepath.Join(d, "gate3"), rows[1:2], "", nil)
	writeRetireFile(t, kPath, `{"key":"x/other","source":"served"}`+"\n")
	peer, err := pgx.ConnectConfig(ctx, cfg.Copy())
	if err != nil {
		t.Fatal(err)
	}
	defer peer.Close(context.Background())
	if _, err := peer.Exec(ctx, "SELECT pg_advisory_lock(hashtext('nas_cleanup_day_lane'),13)"); err != nil {
		t.Fatal(err)
	}
	if err := runKEV3Record(ctx, append(args("locked", "--apply"), "--gate", gate3)); err == nil || !strings.Contains(err.Error(), "busy") {
		t.Fatalf("record crossed a held day lane: %v", err)
	}
	if _, err := peer.Exec(ctx, "SELECT pg_advisory_unlock_all()"); err != nil {
		t.Fatal(err)
	}
	// A registry whose current generation is not the frozen tuple refuses the apply.
	reg.current(strings.Repeat("5", 32))
	if err := runKEV3Record(ctx, append(args("pinmoved", "--apply"), "--gate", gate3)); err == nil || !strings.Contains(err.Error(), "the freeze names generation") {
		t.Fatalf("record under a registry the freeze does not name: %v", err)
	}
	reg.current(pinned)
	exec("DELETE FROM r2_retirement_writer_fences")
	if err := runKEV3Record(ctx, append(args("unfenced", "--apply"), "--gate", gate3)); err == nil || !strings.Contains(err.Error(), "fence") {
		t.Fatalf("record without the drained fence: %v", err)
	}
	if n := custody(); n != 2 {
		t.Fatalf("a refused apply recorded keys: %d", n)
	}
	// A stale or future gate, or no reviewed age, refuses before anything is read from the catalog.
	for name, at := range map[string]time.Time{"stale": time.Now().Add(-2 * time.Hour), "future": time.Now().Add(time.Hour)} {
		g := writeKEV3Gate(t, filepath.Join(d, "gate-"+name), rows[:1], "", func(r map[string]any) { r["verified_at"] = at.UTC().Format(time.RFC3339) })
		if err := runKEV3Record(ctx, append(args(name), "--gate", g)); err == nil || !strings.Contains(err.Error(), "is not within") {
			t.Fatalf("%s gate recorded: %v", name, err)
		}
	}
	if err := runKEV3Record(ctx, append(args("noage"), "--gate-max-age", "0s")); err == nil || !strings.Contains(err.Error(), "must be given") {
		t.Fatalf("record without a reviewed gate age: %v", err)
	}
	// An input that changes after it was judged refuses under the locks.
	in := newInputSet()
	if _, err := in.file(kPath); err != nil {
		t.Fatal(err)
	}
	writeRetireFile(t, kPath, `{"key":"managed/k/other.mp4","source":"served"}`+"\n")
	if err := keV3Unchanged(in); err == nil || !strings.Contains(err.Error(), "changed under the record locks") {
		t.Fatalf("a changed input was accepted: %v", err)
	}
	// A fresh listing that no longer shows the gate's ETag refuses the whole record.
	writeRetireFile(t, freshPath, strings.Replace(fresh, e, strings.Repeat("c", 32), 1))
	if err := runKEV3Record(ctx, args("moved")); err == nil || !strings.Contains(err.Error(), "fresh listing") {
		t.Fatalf("a moved ETag was accepted: %v", err)
	}
}

// keV3RecordRegistry serves an R2 registry whose live generation is the database's public pin (naming served too),
// through the store the record reads, with #797's drained fence on its endpoint.
func keV3RecordRegistry(t *testing.T, ctx context.Context, cfg *pgx.ConnConfig, exec func(string, ...any), served ...string) (*keV3RegistryFake, string) {
	t.Helper()
	keV3PGEnv(t, cfg)
	reg := newKEV3RegistryFake()
	conn, err := pgx.ConnectConfig(ctx, cfg)
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close(ctx)
	var pinned string
	if err := conn.QueryRow(ctx, "SELECT generation FROM gss_public_generation_pin WHERE singleton").Scan(&pinned); err != nil {
		t.Fatal(err)
	}
	keV3RegistryChain(t, reg, pinned)
	if len(served) > 0 {
		reg.generation(t, pinned, strings.Repeat("1", 32), 5, append([]string{"joined/live.mp4"}, served...)...)
		reg.current(pinned)
	}
	keV3Fence(exec, keV3RegistryStore(t, reg).endpointSHA)
	return reg, pinned
}

// keV3Freeze sets 0337's publication freeze at the registry's current.json ETag and the pinned generation.
func keV3Freeze(t *testing.T, exec func(string, ...any), reg *keV3RegistryFake, pinned string) {
	t.Helper()
	exec(`UPDATE publication_freeze SET frozen=true, frozen_at=now(), current_etag=$1, generation=$2`,
		reg.objects[keV3RegistryPrefix+"/current.json"].etag, pinned)
}

type keV3RecordFiles struct{ gate, kPath, freshPath, root, fresh string }

// keV3RecordInputs writes one record run's inputs under d for gate rows (the KE manifest, a fresh listing, the K
// roster line k and a finished copier ledger) and returns them with the run's flags.
func keV3RecordInputs(t *testing.T, d string, rows [][3]string, k string) (keV3RecordFiles, func(out string, extra ...string) []string) {
	t.Helper()
	gate := writeKEV3Gate(t, filepath.Join(d, "gate"), rows, "", nil)
	var ke, fresh strings.Builder
	for _, r := range rows {
		fmt.Fprintf(&ke, "%s\t%s\n", r[0], r[1])
		fmt.Fprintf(&fresh, "%s\t%s\t%s\t1\n", r[0], r[1], r[2])
	}
	kePath := writeRetireFile(t, filepath.Join(d, "ke.tsv"), ke.String())
	freshPath := writeRetireFile(t, filepath.Join(d, "fresh.tsv"), fresh.String())
	kPath := writeRetireFile(t, filepath.Join(d, "k.jsonl"), k+"\n")
	root := filepath.Join(d, "copier")
	writeKEV3Ledger(t, filepath.Join(root, "ledger-3"), true, []string{ke.String()}, map[int]int{0: 0}, true)
	return keV3RecordFiles{gate, kPath, freshPath, root, fresh.String()}, func(out string, extra ...string) []string {
		return append([]string{"--gate", gate, "--walker-sha256", keV3TestWalker, "--ke-manifest", kePath,
			"--ke-manifest-sha256", sha256Hex([]byte(ke.String())), "--fresh-listing", freshPath, "--copier-root", root,
			"--keep", kPath, "--gate-max-age", "1h", "--out", filepath.Join(d, out)}, extra...)
	}
}

// TestRetireV3CustodyInputs: the v3-custody flags come together and only with that basis, --list must be the gate's
// own manifest, a stale gate and a key a copier may still write refuse, and the run reaches only the live store.
func TestRetireV3CustodyInputs(t *testing.T) {
	e := strings.Repeat("a", 32)
	f := newRetireFixture(t, "")
	gate := writeKEV3Gate(t, filepath.Join(f.dir, "gate"), [][3]string{{"x/a", "10", e}, {"x/b", "20", e}}, "", nil)
	root := filepath.Join(f.dir, "copier")
	writeKEV3Ledger(t, filepath.Join(root, "ledger-3"), true, []string{"x/a\t10\n"}, map[int]int{0: 0}, false)
	f.list = filepath.Join(gate, "manifest.tsv")
	v3 := func(extra ...string) []string {
		args := keV3RetireArgs(f.args(t, append([]string{"--gate", gate, "--run-id", "run-00001", "--walker-sha256", keV3TestWalker,
			"--copier-root", root, "--gate-max-age", "24h"}, extra...)...))
		args[1] = "v3-custody"
		return args
	}
	for name, c := range map[string]struct {
		args []string
		want string
	}{
		"gate without basis":              {append(f.args(t), "--gate", gate), "only with it"},
		"basis without gate":              {func() []string { a := keV3RetireArgs(f.args(t)); a[1] = "v3-custody"; return a }(), "required with --basis v3-custody"},
		"roster flags with v3":            {func() []string { a := v3(); return append(a, "--served", f.served) }(), "dropped for --basis v3-custody"},
		"outside-keep without the roster": {keV3RetireArgs(f.args(t)), "required with --basis outside-keep"},
		"age without basis":               {append(f.args(t), "--gate-max-age", "1h"), "only with it"},
		"no age":                          {v3("--gate-max-age", "0s"), "required with --basis v3-custody"},
		"bad run id":                      {v3("--run-id", "x"), "--run-id"},
		"age over the cap":                {v3("--gate-max-age", "25h"), "--gate-max-age"},
		"stale gate":                      {v3("--gate-max-age", "1ns"), "is not within"},
		"live store only":                 {v3(), "needs the live R2 store"},
	} {
		t.Run(name, func(t *testing.T) {
			if err := runRetire(context.Background(), c.args); err == nil || !strings.Contains(err.Error(), c.want) {
				t.Fatalf("want %q, got %v", c.want, err)
			}
		})
	}
	writeKEV3Ledger(t, filepath.Join(root, "ledger-4"), true, []string{"x/b\t20\n"}, nil, false)
	if err := runRetire(context.Background(), v3()); err == nil || !strings.Contains(err.Error(), "not finished") {
		t.Fatalf("a key in an unfinished copier chunk was admitted: %v", err)
	}
	f.list = writeRetireFile(t, filepath.Join(f.dir, "other.tsv"), "x/a\t10\t"+e+"\n")
	if err := runRetire(context.Background(), v3()); err == nil || !strings.Contains(err.Error(), "gate's manifest") {
		t.Fatalf("a list other than the gate's manifest was admitted: %v", err)
	}
	if f.fake.deleteCount() != 0 {
		t.Fatal("nothing may be sent")
	}
}

// keV3RetireArgs drops the outside-keep roster flags (--served, --roster-release, --refuse-keys) from a retire command.
func keV3RetireArgs(args []string) []string {
	var out []string
	for i := 0; i < len(args); i++ {
		if args[i] == "--served" || args[i] == "--roster-release" || args[i] == "--refuse-keys" {
			i++
			continue
		}
		out = append(out, args[i])
	}
	return out
}

// TestKEV3RecordBounded: a gate over keV3RecordMax keys is refused before any database call (Mooney, Dec 4).
func TestKEV3RecordBounded(t *testing.T) {
	rows := make([][3]string, keV3RecordMax+1)
	for i := range rows {
		rows[i] = [3]string{fmt.Sprintf("managed/k/%05d.mp4", i), "10", strings.Repeat("a", 32)}
	}
	_, args := keV3RecordInputs(t, t.TempDir(), rows, `{"key":"managed/k/none.mp4","source":"ke-sole-copy"}`)
	want := fmt.Sprintf("gate has %d keys: record at most %d per receipt", keV3RecordMax+1, keV3RecordMax)
	if err := runKEV3Record(context.Background(), args("out")); err == nil || err.Error() != want {
		t.Fatalf("got %v, want %s", err, want)
	}
}
