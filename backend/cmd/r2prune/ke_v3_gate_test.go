package main

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/jackc/pgx/v5"
	"golang.org/x/text/unicode/norm"
)

const keV3TestWalker = "4444444444444444444444444444444444444444444444444444444444444444"

func sha256Hex(b []byte) string {
	s := sha256.Sum256(b)
	return hex.EncodeToString(s[:])
}

// writeKEV3Gate writes a gate directory the way v3verify.py --md5 does: manifest.tsv (key, size, ETag), walk.jsonl
// (one [status, size, md5, NFD key] line per key in key order) and receipt.json. edit may change the receipt.
func writeKEV3Gate(t *testing.T, dir string, rows [][3]string, walk string, edit func(map[string]any)) string {
	t.Helper()
	var manifest strings.Builder
	for _, r := range rows {
		fmt.Fprintf(&manifest, "%s\t%s\t%s\n", r[0], r[1], r[2])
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
		"v3_uuid": keV3VolumeUUID, "mount": "/Volumes/V3", "fs_type": "hfs", "md5": true, "verified_at": "2026-12-04T11:00:00Z",
		"walk_sha256": sha256Hex([]byte(walk)), "walker_sha256": keV3TestWalker, "match": len(rows), "missing": 0,
		"differ": 0, "clash": 0, "pass": true}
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
	rows := [][3]string{{"managed/k/a.mp4", "10", e}, {"managed/k/é.mp4", "20", e}}
	g, err := readTestGate(writeKEV3Gate(t, t.TempDir(), rows, "", nil))
	if err != nil || len(g.Members) != 2 || string(g.Members[1].NFD) != "managed/k/é.mp4" || g.VerifiedAt.IsZero() {
		t.Fatalf("passing gate refused or misread: %+v %v", g, err)
	}
	line := func(status string, size int, md5, key string) string {
		b, _ := json.Marshal([]any{status, size, md5, key})
		return string(b) + "\n"
	}
	first := line("ok", 10, e, "managed/k/a.mp4")
	for name, c := range map[string]struct {
		walk string
		edit func(map[string]any)
		rows [][3]string
		want string
	}{
		"not pass":       {edit: func(r map[string]any) { r["pass"] = false }, want: "not a passing"},
		"no md5":         {edit: func(r map[string]any) { r["md5"] = false }, want: "not a passing"},
		"a differ":       {edit: func(r map[string]any) { r["differ"] = 1 }, want: "not a passing"},
		"other walker":   {edit: func(r map[string]any) { r["walker_sha256"] = strings.Repeat("5", 64) }, want: "walker"},
		"other volume":   {edit: func(r map[string]any) { r["v3_uuid"] = "X" }, want: "V3 volume"},
		"no verified_at": {edit: func(r map[string]any) { delete(r, "verified_at") }, want: "verified_at"},
		"manifest moved": {edit: func(r map[string]any) { r["manifest_sha256"] = strings.Repeat("0", 64) }, want: "bytes its receipt"},
		"wrong md5":      {walk: first + line("ok", 20, strings.Repeat("b", 32), "managed/k/é.mp4"), want: "does not prove"},
		"wrong size":     {walk: first + line("ok", 21, e, "managed/k/é.mp4"), want: "does not prove"},
		"NFC path":       {walk: first + line("ok", 20, e, "managed/k/é.mp4"), want: "does not prove"},
		"refused":        {walk: first + line("alias", 20, e, "managed/k/é.mp4"), want: "not ok"},
		"short walk":     {walk: first, want: "proves 1 of 2"},
		"extra walk":     {walk: first + line("ok", 20, e, "managed/k/é.mp4") + first, want: "extra"},
		"multipart etag": {rows: [][3]string{{"managed/k/a.mp4", "10", e + "-2"}}, want: "single-part"},
		"zero bytes":     {rows: [][3]string{{"managed/k/a.mp4", "0", e}}, want: "positive size"},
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
}

func TestKEV3CopiedNeedsAFinishedCopy(t *testing.T) {
	d := t.TempDir()
	ledger := filepath.Join(d, "ledger")
	os.Mkdir(ledger, 0o755)
	chunk := func(n int, body string, exit *int) {
		writeRetireFile(t, filepath.Join(ledger, fmt.Sprintf("chunk-%05d.tsv", n)), body)
		if exit != nil {
			f, _ := os.OpenFile(filepath.Join(ledger, "chunks.jsonl"), os.O_APPEND|os.O_CREATE|os.O_WRONLY, 0o600)
			fmt.Fprintf(f, `{"chunk": %d, "exit": %d, "members_sha256": "%s"}`+"\n", n, *exit, sha256Hex([]byte(body)))
			f.Close()
		}
	}
	zero, one := 0, 1
	chunk(0, "k/a\t10\n", &zero)
	chunk(1, "k/b\t10\n", &one)
	chunk(2, "k/c\t10\n", nil)
	done := writeRetireFile(t, filepath.Join(d, "done.tsv"), "k/d\t10\nk/e\t9\n")
	key := func(k string) []keV3Custody { return []keV3Custody{{Key: k, Size: 10}} }
	check := func(k string) error { return keV3Copied(newInputSet(), key(k), []string{done}, []string{ledger}) }
	for k, want := range map[string]string{"k/a": "", "k/d": "", "k/b": "no finished exit-0", "k/c": "not finished",
		"k/e": "no finished exit-0", "k/x": "no finished exit-0"} {
		if err := check(k); (want == "") != (err == nil) || (err != nil && !strings.Contains(err.Error(), want)) {
			t.Fatalf("%s: want %q, got %v", k, want, err)
		}
	}
	writeRetireFile(t, filepath.Join(ledger, "chunk-00000.tsv"), "k/a\t10\nk/z\t10\n")
	if err := check("k/a"); err == nil || !strings.Contains(err.Error(), "members its chunks.jsonl line hashed") {
		t.Fatalf("a chunk rewritten after its line was accepted: %v", err)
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

// TestKEV3RecordPostgres records a gate end to end: refused keys are reported and left out, the rest are sealed in
// one receipt, and the copier exclusion names every custody key.
func TestKEV3RecordPostgres(t *testing.T) {
	ctx, cfg, _ := keV3Schema(t)
	t.Setenv("PGHOST", cfg.Host)
	t.Setenv("PGPORT", fmt.Sprint(cfg.Port))
	t.Setenv("PGDATABASE", cfg.Database)
	t.Setenv("PGUSER", cfg.User)
	t.Setenv("PGPASSWORD", cfg.Password)
	t.Setenv("PGSSLMODE", "disable")
	t.Setenv("PGOPTIONS", "-c search_path="+cfg.RuntimeParams["search_path"])
	t.Setenv("R2_ENDPOINT", "https://example.r2.cloudflarestorage.com")
	e := strings.Repeat("a", 32)
	rows := [][3]string{{"managed/k/a.mp4", "10", e}, {"managed/k/eve.mp4", "10", e}, {"managed/k/live.mp4", "10", e},
		{"managed/k/nonke.mp4", "10", e}}
	d := t.TempDir()
	gate := writeKEV3Gate(t, filepath.Join(d, "gate"), rows, "", nil)
	var ke, fresh strings.Builder
	for _, r := range rows {
		fmt.Fprintf(&ke, "%s\t%s\n", r[0], r[1])
		fmt.Fprintf(&fresh, "%s\t%s\t%s\t1\n", r[0], r[1], r[2])
	}
	kePath := writeRetireFile(t, filepath.Join(d, "ke.tsv"), ke.String())
	freshPath := writeRetireFile(t, filepath.Join(d, "fresh.tsv"), fresh.String())
	done := writeRetireFile(t, filepath.Join(d, "done.tsv"), ke.String())
	args := func(out string, extra ...string) []string {
		return append([]string{"--gate", gate, "--walker-sha256", keV3TestWalker, "--ke-manifest", kePath,
			"--ke-manifest-sha256", sha256Hex([]byte(ke.String())), "--fresh-listing", freshPath, "--copied", done,
			"--out", filepath.Join(d, out)}, extra...)
	}
	if err := runKEV3Record(ctx, args("dry")); err != nil {
		t.Fatal(err)
	}
	conn, err := pgx.ConnectConfig(ctx, cfg)
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close(context.Background())
	var n int
	if err := conn.QueryRow(ctx, "SELECT count(*) FROM ke_v3_custody").Scan(&n); err != nil || n != 0 {
		t.Fatalf("dry run recorded %d", n)
	}
	if got := mustRead(t, filepath.Join(d, "dry", "refused.tsv")); got != "managed/k/live.mp4\t10\tlive_keep20_window\nmanaged/k/nonke.mp4\t10\tnot_keep_everything\n" {
		t.Fatalf("refused report %q", got)
	}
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
	if err := runKEV3Record(ctx, args("again", "--apply")); err == nil || !strings.Contains(err.Error(), "duplicate key") {
		t.Fatalf("one gate recorded twice: %v", err)
	}
	// A fresh listing that no longer shows the gate's ETag refuses the whole record.
	writeRetireFile(t, freshPath, strings.Replace(fresh.String(), e, strings.Repeat("c", 32), 1))
	if err := runKEV3Record(ctx, args("moved")); err == nil || !strings.Contains(err.Error(), "fresh listing") {
		t.Fatalf("a moved ETag was accepted: %v", err)
	}
}

// TestRetireV3CustodyInputs: the v3-custody flags come together and only with that basis, --list must be the gate's
// own manifest, a key a copier may still write refuses, and the run reaches only the live store.
func TestRetireV3CustodyInputs(t *testing.T) {
	e := strings.Repeat("a", 32)
	f := newRetireFixture(t, "")
	gate := writeKEV3Gate(t, filepath.Join(f.dir, "gate"), [][3]string{{"x/a", "10", e}, {"x/b", "20", e}}, "", nil)
	ledger := filepath.Join(f.dir, "ledger")
	os.Mkdir(ledger, 0o755)
	writeRetireFile(t, filepath.Join(ledger, "chunks.jsonl"), "")
	f.list = filepath.Join(gate, "manifest.tsv")
	v3 := func(extra ...string) []string {
		args := f.args(t, append([]string{"--gate", gate, "--run-id", "run-00001", "--walker-sha256", keV3TestWalker,
			"--copier-ledger", ledger}, extra...)...)
		args[1] = "v3-custody"
		return args
	}
	for name, c := range map[string]struct {
		args []string
		want string
	}{
		"gate without basis": {append(f.args(t), "--gate", gate), "only with it"},
		"basis without gate": {func() []string { a := f.args(t); a[1] = "v3-custody"; return a }(), "required with --basis v3-custody"},
		"bad run id":         {func() []string { a := v3(); a[len(a)-5] = "x"; return a }(), "--run-id"},
		"live store only":    {v3(), "needs the live R2 store"},
	} {
		t.Run(name, func(t *testing.T) {
			if err := runRetire(context.Background(), c.args); err == nil || !strings.Contains(err.Error(), c.want) {
				t.Fatalf("want %q, got %v", c.want, err)
			}
		})
	}
	writeRetireFile(t, filepath.Join(ledger, "chunk-00000.tsv"), "x/b\t20\n")
	if err := runRetire(context.Background(), v3()); err == nil || !strings.Contains(err.Error(), "not finished") {
		t.Fatalf("a key in an unfinished copier chunk was admitted: %v", err)
	}
	other := writeRetireFile(t, filepath.Join(f.dir, "other.tsv"), "x/a\t10\t"+e+"\n")
	f.list = other
	if err := runRetire(context.Background(), v3()); err == nil || !strings.Contains(err.Error(), "gate's manifest") {
		t.Fatalf("a list other than the gate's manifest was admitted: %v", err)
	}
	if f.fake.deleteCount() != 0 {
		t.Fatal("nothing may be sent")
	}
}
