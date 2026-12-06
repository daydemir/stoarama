package main

import (
	"context"
	"crypto/sha256"
	"encoding/json"
	"errors"
	"fmt"
	"net"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
	"golang.org/x/text/unicode/norm"
)

// keV3TestTuple is a key's stat tuple in the test gates: [ino, size, mtime_ns, ctime_ns, birthtime_s, gencount].
func keV3TestTuple(key, size string) keV3Stat {
	n, _ := strconv.ParseInt(size, 10, 64)
	h := sha256.Sum256([]byte(key))
	ino := int64(h[0])<<16 | int64(h[1])<<8 | int64(h[2]) + 1
	return keV3Stat{ino, n, 1_790_000_000_000_000_000, 1_790_000_100_000_000_000, 1_790_000_000, 1656}
}

func keV3WalkJSON(row ...any) string {
	b, _ := json.Marshal(row)
	return string(b) + "\n"
}

// keV3MD5Line is a stat-v3 line of an MD5 walk: row plus its SHA256 (hex on an ok line, else empty); keV3StatLine is
// one of a stat refresh (always empty).
func keV3MD5Line(row ...any) string {
	sha := ""
	if row[0] == "ok" {
		sha = sha256Hex([]byte(fmt.Sprint(row[3])))
	}
	return keV3WalkJSON(append(row, sha)...)
}

func keV3StatLine(row ...any) string { return keV3WalkJSON(append(row, "")...) }

// keV3TestSHA stands in for a SHA256 in hand-written walk lines.
var keV3TestSHA = strings.Repeat("d", 64)

// keV3TestWalk is the walk that finds every row ok at its tuple: an MD5 walk proves each row's size, ETag and SHA256;
// a stat refresh carries no digest.
func keV3TestWalk(rows [][3]string, md5 bool) string {
	var b strings.Builder
	for _, r := range rows { // already in key order in every test
		if md5 {
			b.WriteString(keV3MD5Line("ok", json.Number(r[1]), r[2], norm.NFD.String(r[0]), keV3TestTuple(r[0], r[1])))
		} else {
			b.WriteString(keV3StatLine("ok", json.Number(r[1]), "", norm.NFD.String(r[0]), keV3TestTuple(r[0], r[1])))
		}
	}
	return b.String()
}

// writeKEV3Receipt writes one v3verify receipt directory: manifest.tsv (key, size, ETag), walk.jsonl and receipt.json
// verified at at, stat-v3 under walker v5. edit may change the receipt.
func writeKEV3Receipt(t *testing.T, dir string, rows [][3]string, walk string, md5 bool, at time.Time, edit func(map[string]any)) {
	t.Helper()
	var manifest strings.Builder
	var total int64
	for _, r := range rows {
		fmt.Fprintf(&manifest, "%s\t%s\t%s\n", r[0], r[1], r[2])
		n, _ := strconv.ParseInt(r[1], 10, 64)
		total += n
	}
	if err := os.MkdirAll(dir, 0o755); err != nil {
		t.Fatal(err)
	}
	receipt := map[string]any{"manifest_sha256": sha256Hex([]byte(manifest.String())), "manifest_keys": len(rows),
		"manifest_bytes": total, "v3_uuid": keV3VolumeUUID, "mount": "/Volumes/V3", "fs_type": "hfs", "md5": md5,
		"walk_format": keV3StatV3, "verified_at": at.UTC().Format(time.RFC3339), "walk_sha256": sha256Hex([]byte(walk)),
		"walker_sha256": keV3WalkerSHA, "match": len(rows), "missing": 0, "differ": 0, "clash": 0, "pass": true}
	if edit != nil {
		edit(receipt)
	}
	b, _ := json.Marshal(receipt)
	for name, body := range map[string]string{"manifest.tsv": manifest.String(), "walk.jsonl": walk, "receipt.json": string(b)} {
		writeRetireFile(t, filepath.Join(dir, name), body)
	}
}

// writeKEV3Gate writes a gate the way v3verify.py does: the --md5 receipt in dir, verified two hours ago, and
// an equal stat refresh verified now in dir-stat (keV3StatDir). An empty walk is the passing one; edit may change the
// MD5 receipt.
func writeKEV3Gate(t *testing.T, dir string, rows [][3]string, walk string, edit func(map[string]any)) string {
	t.Helper()
	if walk == "" {
		walk = keV3TestWalk(rows, true)
	}
	writeKEV3Receipt(t, dir, rows, walk, true, time.Now().Add(-2*time.Hour), edit)
	writeKEV3Stat(t, keV3StatDir(dir), rows, "", nil)
	return dir
}

// writeKEV3Stat writes a stat refresh (v3verify.py without --md5) verified now over rows; an empty walk finds
// every tuple unchanged.
func writeKEV3Stat(t *testing.T, dir string, rows [][3]string, walk string, edit func(map[string]any)) {
	t.Helper()
	if walk == "" {
		walk = keV3TestWalk(rows, false)
	}
	writeKEV3Receipt(t, dir, rows, walk, false, time.Now(), edit)
}

func keV3StatDir(gate string) string { return gate + "-stat" }

// keV3GateArgs are the record and retire flags naming a test gate and its stat refresh.
func keV3GateArgs(gate string) []string {
	return []string{"--gate", gate, "--stat-gate", keV3StatDir(gate)}
}

func readTestGate(dir string) (keV3Gate, error) {
	in := newInputSet()
	return readKEV3Gate(func(_, p string) (sourceFile, error) { return in.file(p) }, dir, keV3StatDir(dir))
}

func TestKEV3GateProvesEveryKey(t *testing.T) {
	e := strings.Repeat("a", 32)
	nfc, nfd := "managed/k/\u00e9.mp4", "managed/k/e\u0301.mp4"
	rows := [][3]string{{"managed/k/a.mp4", "10", e}, {nfc, "20", e}}
	g, err := readTestGate(writeKEV3Gate(t, t.TempDir(), rows, "", nil))
	if err != nil || len(g.Members) != 2 || len(g.Rehash) != 0 || string(g.Members[1].NFD) != nfd || keV3Fresh(g, time.Hour) != nil ||
		g.StatReceiptSHA == "" || g.StatReceiptSHA == g.ReceiptSHA || !g.StatVerifiedAt.After(g.VerifiedAt) {
		t.Fatalf("passing gate refused or misread: %+v %v", g, err)
	}
	ta, tb := keV3TestTuple(rows[0][0], "10"), keV3TestTuple(nfc, "20")
	first := keV3MD5Line("ok", 10, e, "managed/k/a.mp4", ta)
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
		"other walker":      {edit: func(r map[string]any) { r["walker_sha256"] = strings.Repeat("5", 64) }, want: "pinned walker v5"},
		"walker v4": {edit: func(r map[string]any) {
			r["walker_sha256"] = "5631240f8610175cb0773f0c29d9360d98d8fb8436182f6ac4228ad65056965f"
		}, want: "pinned walker v5"},
		"stat-v2":          {edit: func(r map[string]any) { r["walk_format"] = "stat-v2" }, want: "is not stat-v3"},
		"unknown format":   {edit: func(r map[string]any) { r["walk_format"] = "stat-v9" }, want: "is not stat-v3"},
		"other volume":     {edit: func(r map[string]any) { r["v3_uuid"] = "X" }, want: "V3 volume"},
		"no verified_at":   {edit: func(r map[string]any) { delete(r, "verified_at") }, want: "verified_at"},
		"manifest moved":   {edit: func(r map[string]any) { r["manifest_sha256"] = strings.Repeat("0", 64) }, want: "bytes its receipt"},
		"bytes differ":     {edit: func(r map[string]any) { r["manifest_bytes"] = 31 }, want: "its receipt 2 and 31"},
		"wrong md5":        {walk: first + keV3MD5Line("ok", 20, strings.Repeat("b", 32), nfd, tb), want: "does not prove"},
		"wrong size":       {walk: first + keV3MD5Line("ok", 21, e, nfd, tb), want: "does not prove"},
		"fractional size":  {walk: first + `["ok", 20.5, "` + e + `", "` + nfd + `", [1,20,3,4,5,6], "` + keV3TestSHA + `"]` + "\n", want: "not a stat-v3 [status"},
		"string size":      {walk: first + keV3MD5Line("ok", "20", e, nfd, tb), want: "not a stat-v3 [status"},
		"five elements":    {walk: first + keV3WalkJSON("ok", 20, e, nfd, tb), want: "not a stat-v3 [status"},
		"extra element":    {walk: first + keV3MD5Line("ok", 20, e, nfd, tb, "x"), want: "not a stat-v3 [status"},
		"five ints":        {walk: first + keV3MD5Line("ok", 20, e, nfd, tb[:5]), want: "not a stat-v3 [status"},
		"seven ints":       {walk: first + keV3MD5Line("ok", 20, e, nfd, append(tb[:], 7)), want: "not a stat-v3 [status"},
		"float in tuple":   {walk: first + `["ok", 20, "` + e + `", "` + nfd + `", [1,20,3,4,5.5,6], "` + keV3TestSHA + `"]` + "\n", want: "not a stat-v3 [status"},
		"string in tuple":  {walk: first + `["ok", 20, "` + e + `", "` + nfd + `", [1,20,3,4,5,"6"], "` + keV3TestSHA + `"]` + "\n", want: "not a stat-v3 [status"},
		"past int64":       {walk: first + `["ok", 20, "` + e + `", "` + nfd + `", [1,20,3,4,5,9223372036854775808], "` + keV3TestSHA + `"]` + "\n", want: "not a stat-v3 [status"},
		"null tuple":       {walk: first + keV3MD5Line("ok", 20, e, nfd, nil), want: "not a stat-v3 [status"},
		"null in tuple":    {walk: first + `["ok", 20, "` + e + `", "` + nfd + `", [1,20,3,null,5,6], "` + keV3TestSHA + `"]` + "\n", want: "not a stat-v3 [status"},
		"null size":        {walk: first + `["ok", null, "` + e + `", "` + nfd + `", [1,20,3,4,5,6], "` + keV3TestSHA + `"]` + "\n", want: "not a stat-v3 [status"},
		"null sha":         {walk: first + `["ok", 20, "` + e + `", "` + nfd + `", [1,20,3,4,5,6], null]` + "\n", want: "not a stat-v3 [status"},
		"ok with no tuple": {walk: first + keV3MD5Line("ok", 20, e, nfd, []int{}), want: "not a stat-v3 [status"},
		"NFC path":         {walk: first + keV3MD5Line("ok", 20, e, nfc, tb), want: "does not prove"},
		"refused":          {walk: first + keV3MD5Line("alias", 20, e, nfd, tb), want: "not ok"},
		"short walk":       {walk: first, want: "proves 1 of 2"},
		"extra walk":       {walk: first + keV3MD5Line("ok", 20, e, nfd, tb) + first, want: "extra"},
		"multipart etag":   {rows: [][3]string{{"managed/k/a.mp4", "10", e + "-2"}}, want: "single-part"},
		"zero bytes":       {rows: [][3]string{{"managed/k/a.mp4", "0", e}}, want: "positive size"},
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

// TestKEV3GateSHA256 is v3.8.4's line: the sixth element is the SHA256 of the same read, 64 lowercase hex on an ok
// MD5 line and empty on a stat line; it reaches each member for the 2c-B bridge.
func TestKEV3GateSHA256(t *testing.T) {
	e := strings.Repeat("a", 32)
	rows := [][3]string{{"managed/k/a.mp4", "10", e}, {"managed/k/b.mp4", "20", e}}
	g, err := readTestGate(writeKEV3Gate(t, t.TempDir(), rows, "", nil))
	if err != nil || len(g.Members) != 2 || g.Members[1].SHA256 != sha256Hex([]byte(rows[1][0])) {
		t.Fatalf("SHA256 not carried: %+v %v", g, err)
	}
	tb := keV3TestTuple(rows[1][0], "20")
	first, firstStat := keV3TestWalk(rows[:1], true), keV3TestWalk(rows[:1], false)
	for name, c := range map[string]struct{ md5Walk, statWalk, want string }{
		"ok line without sha": {md5Walk: first + keV3WalkJSON("ok", 20, e, rows[1][0], tb), want: "not a stat-v3"},
		"ok line with empty":  {md5Walk: first + keV3WalkJSON("ok", 20, e, rows[1][0], tb, ""), want: "not a stat-v3"},
		"upper-case sha":      {md5Walk: first + keV3WalkJSON("ok", 20, e, rows[1][0], tb, strings.ToUpper(keV3TestSHA)), want: "not a stat-v3"},
		"short sha":           {md5Walk: first + keV3WalkJSON("ok", 20, e, rows[1][0], tb, keV3TestSHA[:63]), want: "not a stat-v3"},
		"sha not a string":    {md5Walk: first + keV3WalkJSON("ok", 20, e, rows[1][0], tb, 7), want: "not a stat-v3"},
		"refused with sha":    {md5Walk: first + keV3WalkJSON("alias", 20, e, rows[1][0], tb, keV3TestSHA), want: "not a stat-v3"},
		"stat line with sha":  {statWalk: firstStat + keV3WalkJSON("ok", 20, "", rows[1][0], tb, keV3TestSHA), want: "not a stat-v3"},
		"stat line of five":   {statWalk: firstStat + keV3WalkJSON("ok", 20, "", rows[1][0], tb), want: "not a stat-v3"},
	} {
		t.Run(name, func(t *testing.T) {
			d := writeKEV3Gate(t, t.TempDir(), rows, c.md5Walk, nil)
			if c.statWalk != "" {
				writeKEV3Stat(t, keV3StatDir(d), rows, c.statWalk, nil)
			}
			if _, err := readTestGate(d); err == nil || !strings.Contains(err.Error(), c.want) {
				t.Fatalf("want %q, got %v", c.want, err)
			}
		})
	}
}

// TestKEV3GateStatFreshness is J10: the stat refresh is checked whole, then judged per member against the MD5 walk's
// tuple; a member that does not match exactly drops to the re-hash list, and only it.
func TestKEV3GateStatFreshness(t *testing.T) {
	e := strings.Repeat("a", 32)
	rows := [][3]string{{"managed/k/a.mp4", "10", e}, {"managed/k/b.mp4", "20", e}}
	ta, tb := keV3TestTuple(rows[0][0], "10"), keV3TestTuple(rows[1][0], "20")
	okA := keV3StatLine("ok", 10, "", rows[0][0], ta)
	gate := func(t *testing.T, walk string, edit func(map[string]any)) (keV3Gate, error) {
		d := writeKEV3Gate(t, t.TempDir(), rows, "", nil)
		writeKEV3Stat(t, keV3StatDir(d), rows, walk, edit)
		return readTestGate(d)
	}
	bump := func(i int, by int64) keV3Stat {
		s := tb
		s[i] += by
		return s
	}
	// Each changed field drops b alone: ino, size (with its line's size), mtime, ctime, birthtime, and gencount
	// alone (an exchangedata(2) swap keeps mtime, ctime, ino and birthtime).
	for name, c := range map[string]struct{ line, why string }{
		"ino":                 {keV3StatLine("ok", 20, "", rows[1][0], bump(0, 1)), "stat_changed"},
		"size":                {keV3StatLine("ok", 21, "", rows[1][0], bump(1, 1)), "stat_size"},
		"mtime":               {keV3StatLine("ok", 20, "", rows[1][0], bump(2, 1)), "stat_changed"},
		"ctime":               {keV3StatLine("ok", 20, "", rows[1][0], bump(3, 1_000_000_000)), "stat_changed"},
		"birthtime":           {keV3StatLine("ok", 20, "", rows[1][0], bump(4, 1)), "stat_changed"},
		"exchangedata swap":   {keV3StatLine("ok", 20, "", rows[1][0], bump(5, 1)), "stat_changed"},
		"same-second write":   {keV3StatLine("fresh", 20, "", rows[1][0], bump(3, 1)), "stat_fresh"},
		"changed during read": {keV3StatLine("changed", 20, "", rows[1][0], bump(2, 1)), "stat_changed"},
		"no gencount":         {keV3StatLine("nogen", 20, "", rows[1][0], []int{}), "stat_nogen"},
		"missing":             {keV3StatLine("missing", 0, "", rows[1][0], []int{}), "stat_missing"},
	} {
		t.Run(name, func(t *testing.T) {
			g, err := gate(t, okA+c.line, nil)
			if err != nil || len(g.Members) != 1 || g.Members[0].Key != rows[0][0] ||
				fmt.Sprint(g.Rehash) != fmt.Sprint([]keV3Drop{{rows[1][0], 20, c.why}}) {
				t.Fatalf("want only b dropped (%s): %+v %+v %v", c.why, g.Members, g.Rehash, err)
			}
		})
	}
	// A remount as another disk keeps every baseline: the tuple has no device number, the volume is bound by v3_uuid.
	if g, err := gate(t, "", func(r map[string]any) { r["mount_dev"] = 99 }); err != nil || len(g.Members) != 2 {
		t.Fatalf("remounted stat refresh refused: %+v %v", g, err)
	}
	// A key the stat refresh never saw drops.
	d := writeKEV3Gate(t, t.TempDir(), rows, "", nil)
	writeKEV3Stat(t, keV3StatDir(d), rows[:1], "", nil)
	if g, err := readTestGate(d); err != nil || len(g.Members) != 1 || fmt.Sprint(g.Rehash) != fmt.Sprint([]keV3Drop{{rows[1][0], 20, "stat_absent"}}) {
		t.Fatalf("unseen key kept: %+v %v", g, err)
	}
	// One touched key in a 1,000-key refresh drops only that key.
	var big [][3]string
	for i := 0; i < 1000; i++ {
		big = append(big, [3]string{fmt.Sprintf("managed/k/%04d.mp4", i), "10", e})
	}
	var walk strings.Builder
	for i, r := range big {
		tu := keV3TestTuple(r[0], r[1])
		if i == 617 {
			tu[5]++
		}
		walk.WriteString(keV3StatLine("ok", 10, "", r[0], tu))
	}
	d = writeKEV3Gate(t, t.TempDir(), big, "", nil)
	writeKEV3Stat(t, keV3StatDir(d), big, walk.String(), nil)
	if g, err := readTestGate(d); err != nil || len(g.Members) != 999 || len(g.Rehash) != 1 || g.Rehash[0].Key != big[617][0] {
		t.Fatalf("one touched key: %d kept, %+v, %v", len(g.Members), g.Rehash, err)
	}
	// A pre-stat-v3 MD5 receipt (no tuple and no SHA256 it vouches for) drops every member, never a soft pass, so 2c-B
	// never releases a live keep-20 key on it either.
	d = t.TempDir()
	var old string
	for _, r := range rows {
		old += keV3WalkJSON("ok", json.Number(r[1]), r[2], r[0])
	}
	writeKEV3Receipt(t, d, rows, old, true, time.Now().Add(-time.Hour), func(r map[string]any) {
		delete(r, "walk_format")
		r["walker_sha256"] = strings.Repeat("d", 64)
	})
	writeKEV3Stat(t, keV3StatDir(d), rows, "", nil)
	if g, err := readTestGate(d); err != nil || len(g.Members) != 0 || len(g.Rehash) != 2 || g.Rehash[0].Why != "no_stat_baseline" {
		t.Fatalf("old-walker receipt soft-passed: %+v %v", g, err)
	}
	// The refresh as a whole: walker v3's, newer than the MD5 walk, one well-formed line per manifest key in order.
	for name, c := range map[string]struct {
		walk string
		edit func(map[string]any)
		want string
	}{
		"other volume":   {edit: func(r map[string]any) { r["v3_uuid"] = "X" }, want: "V3 volume"},
		"stat-v1":        {edit: func(r map[string]any) { r["walk_format"] = "stat-v1" }, want: "not walker v5's"},
		"stat-v2":        {edit: func(r map[string]any) { r["walk_format"] = "stat-v2" }, want: "not walker v5's"},
		"other walker":   {edit: func(r map[string]any) { r["walker_sha256"] = strings.Repeat("d", 64) }, want: "not walker v5's"},
		"older than md5": {edit: func(r map[string]any) { r["verified_at"] = time.Now().Add(-3 * time.Hour).UTC().Format(time.RFC3339) }, want: "older than the MD5 walk"},
		"walk moved":     {edit: func(r map[string]any) { r["walk_sha256"] = strings.Repeat("0", 64) }, want: "bytes its receipt"},
		"key count":      {edit: func(r map[string]any) { r["manifest_keys"] = 3 }, want: "its receipt 3"},
		"malformed line": {walk: okA + keV3StatLine("ok", 20, "", rows[1][0], tb[:5]), want: "not a stat-v3 [status"},
		"short walk":     {walk: okA, want: "answers 1 of 2"},
		"out of order":   {walk: keV3StatLine("ok", 20, "", rows[1][0], tb) + okA, want: "out of key order"},
		"extra line":     {walk: okA + keV3StatLine("ok", 20, "", rows[1][0], tb) + okA, want: "extra"},
	} {
		t.Run("whole "+name, func(t *testing.T) {
			if _, err := gate(t, c.walk, c.edit); err == nil || !strings.Contains(err.Error(), c.want) {
				t.Fatalf("want %q, got %v", c.want, err)
			}
		})
	}
	// keV3Fresh ages the stat refresh, never the MD5 receipt (two hours old here).
	for name, at := range map[string]time.Time{"stale": time.Now().Add(-25 * time.Hour), "future": time.Now().Add(time.Hour)} {
		d := writeKEV3Gate(t, t.TempDir(), rows, "", func(r map[string]any) { r["verified_at"] = at.Add(-time.Hour).UTC().Format(time.RFC3339) })
		writeKEV3Stat(t, keV3StatDir(d), rows, "", func(r map[string]any) { r["verified_at"] = at.UTC().Format(time.RFC3339) })
		g, err := readTestGate(d)
		if err != nil || keV3Fresh(g, keV3GateMaxAge) == nil {
			t.Fatalf("%s stat refresh accepted: %v", name, err)
		}
	}
	if g, err := gate(t, "", nil); err != nil || keV3Fresh(g, time.Hour) != nil {
		t.Fatalf("a two-hour-old MD5 receipt with a fresh stat refresh refused: %v", err)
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
	// The dry fence, on its own connection, holds nothing once it returns: every lock it takes is free again,
	// exclusively and at once.
	var fenced string
	if err := conn.QueryRow(ctx, "SELECT endpoint_sha256 FROM r2_retirement_writer_fences").Scan(&fenced); err != nil {
		t.Fatal(err)
	}
	if err := keV3DryFence(ctx, []keV3Custody{{Key: "managed/k/eve.mp4", Size: 10, ETag: e}}, nil, fenced, time.Now()); err != nil {
		t.Fatal(err)
	}
	free, err := conn.Begin(ctx)
	if err != nil {
		t.Fatal(err)
	}
	var one int
	var locked bool
	if err := free.QueryRow(ctx, "SELECT 1 FROM r2_inverse_ke_epoch FOR UPDATE NOWAIT").Scan(&one); err != nil {
		t.Fatalf("the dry run left the protection epoch locked: %v", err)
	}
	if err := free.QueryRow(ctx, `SELECT pg_try_advisory_xact_lock(7343226011187) AND pg_try_advisory_xact_lock(7343226011103)
 AND pg_try_advisory_xact_lock(hashtext('nas_cleanup_day_lane'),13) AND pg_try_advisory_xact_lock(nas_stitch_r2_hold_lock('stoarama','managed/k/eve.mp4'))`).Scan(&locked); err != nil || !locked {
		t.Fatalf("the dry run left a wire lock held: %v", err)
	}
	free.Rollback(ctx)
	wantRefused := "managed/k/b.mp4\t10\tin_k:ke-sole-copy\nmanaged/k/listed.mp4\t10\tserved_pinned_generation\n" +
		"managed/k/live.mp4\t10\tlive_keep20_window\nmanaged/k/nonke.mp4\t10\tnot_keep_everything\n"
	if got := mustRead(t, filepath.Join(d, "dry", "refused.tsv")); got != wantRefused {
		t.Fatalf("refused report %q", got)
	}
	if got := mustRead(t, filepath.Join(d, "dry", "eligible.tsv")); got != "managed/k/a.mp4\t10\t"+e+"\nmanaged/k/eve.mp4\t10\t"+e+"\n" {
		t.Fatalf("eligible list %q", got)
	}
	if got := mustRead(t, filepath.Join(d, "dry", "summary.json")); !strings.Contains(got, `"dry_fence": "pass"`) {
		t.Fatalf("passing dry run summary: %s", got)
	}
	if got := mustRead(t, filepath.Join(d, "dry", "rehash.tsv")); got != "" {
		t.Fatalf("an unchanged stat refresh dropped keys: %q", got)
	}
	// An apply records exactly a reviewed dry run's eligible.tsv or nothing.
	reviewed := []string{"--apply", "--expect-eligible-sha256", sha256Hex([]byte(mustRead(t, filepath.Join(d, "dry", "eligible.tsv")))), "--expect-evidence-sha256", sha256Hex(nil)}
	if err := runKEV3Record(ctx, args("noexpect", "--apply")); err == nil || !strings.Contains(err.Error(), "come together") {
		t.Fatalf("apply without the reviewed set: %v", err)
	}
	if err := runKEV3Record(ctx, args("subset", "--apply", "--expect-eligible-sha256", sha256Hex([]byte("managed/k/eve.mp4\t10\t"+e+"\n")), "--expect-evidence-sha256", sha256Hex(nil))); err == nil ||
		!strings.Contains(err.Error(), "is not the reviewed") || custody() != 0 {
		t.Fatalf("apply of another set: %v (custody %d)", err, custody())
	}
	// The apply needs the freeze row: frozen, at the current.json ETag the run read, naming the pinned generation.
	if err := runKEV3Record(ctx, args("unfrozen", reviewed...)); err == nil || !strings.Contains(err.Error(), "publication freeze unproven") {
		t.Fatalf("record without the freeze: %v", err)
	}
	keV3Freeze(t, exec, reg, pinned)
	if err := runKEV3Record(ctx, args("apply", reviewed...)); err != nil {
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
	if err := runKEV3Record(ctx, append(args("again", "--apply", "--expect-eligible-sha256", sha256Hex(nil), "--expect-evidence-sha256", sha256Hex(nil)), keV3GateArgs(gate2)...)); err != nil ||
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
	// The dry run takes the apply's locks NOWAIT: a held day lane refuses it at once instead of queueing behind.
	if err := runKEV3Record(ctx, append(args("drylocked"), keV3GateArgs(gate3)...)); err == nil || !strings.Contains(err.Error(), "busy") {
		t.Fatalf("dry run crossed a held day lane: %v", err)
	}
	// A refused dry run still writes its reports, and its summary names the refusal.
	if got := mustRead(t, filepath.Join(d, "drylocked", "summary.json")); !strings.Contains(got, `"dry_fence": "refused: KE V3 wire blocked`) ||
		mustRead(t, filepath.Join(d, "drylocked", "eligible.tsv")) != "managed/k/b.mp4\t10\t"+e+"\n" {
		t.Fatalf("refused dry run reports: %s", got)
	}
	if err := runKEV3Record(ctx, append(args("locked", "--apply", "--expect-eligible-sha256", sha256Hex([]byte("managed/k/b.mp4\t10\t"+e+"\n")), "--expect-evidence-sha256", sha256Hex(nil)), keV3GateArgs(gate3)...)); err == nil || !strings.Contains(err.Error(), "busy") {
		t.Fatalf("record crossed a held day lane: %v", err)
	}
	if _, err := peer.Exec(ctx, "SELECT pg_advisory_unlock_all()"); err != nil {
		t.Fatal(err)
	}
	// A registry whose current generation is not the frozen tuple refuses the apply.
	reg.current(strings.Repeat("5", 32))
	if err := runKEV3Record(ctx, append(args("pinmoved", "--apply", "--expect-eligible-sha256", sha256Hex([]byte("managed/k/b.mp4\t10\t"+e+"\n")), "--expect-evidence-sha256", sha256Hex(nil)), keV3GateArgs(gate3)...)); err == nil || !strings.Contains(err.Error(), "the freeze names generation") {
		t.Fatalf("record under a registry the freeze does not name: %v", err)
	}
	reg.current(pinned)
	// The fence's statement budget covers every statement it runs, not only its first: a peer holds an ACCESS EXCLUSIVE
	// lock on a table only the wire's live hold check reads (protect.sql's page_exempt set), and the dry run's later
	// statement still meets the connection's own bounds instead of waiting forever. r2_delivery_exemptions is read by
	// no report query before the fence (keV3Refusals, keV3Evidence, keV3TransferPlan), so the run reaches the fence and
	// blocks there; its lock_timeout ends the wait as 55P03.
	block, err := peer.Begin(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := block.Exec(ctx, "LOCK TABLE r2_delivery_exemptions IN ACCESS EXCLUSIVE MODE"); err != nil {
		t.Fatal(err)
	}
	// The fence's statements now also carry the connection's 2 s lock_timeout, so a wait on another session's lock
	// ends as 55P03 rather than burning the whole statement budget.
	if err := runKEV3Record(ctx, append(args("dryblocked"), keV3GateArgs(gate3)...)); err == nil ||
		(!strings.Contains(err.Error(), "deadline exceeded") && !strings.Contains(err.Error(), "SQLSTATE 57014") &&
			!strings.Contains(err.Error(), "SQLSTATE 55P03")) {
		t.Fatalf("dry run crossed a locked page_exempt table: %v", err)
	}
	// A refused dry run still writes its reports, and its summary names the refusal.
	if got := mustRead(t, filepath.Join(d, "dryblocked", "summary.json")); !strings.Contains(got, `"dry_fence": "refused:`) ||
		mustRead(t, filepath.Join(d, "dryblocked", "eligible.tsv")) != "managed/k/b.mp4\t10\t"+e+"\n" {
		t.Fatalf("dry run reports after a blocked fence statement: %s", got)
	}
	if err := block.Rollback(ctx); err != nil {
		t.Fatal(err)
	}
	// The fence's statement budget is the fence's own: the run's setting comes back once it passes, so the unmeasured
	// apply after it is not silently bounded by 30 s.
	holds := []keV3Custody{{Key: "managed/k/b.mp4", Size: 10, ETag: e}}
	fenceTx, err := conn.Begin(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer fenceTx.Rollback(context.Background())
	if _, err := fenceTx.Exec(ctx, "SET LOCAL statement_timeout = '2s'"); err != nil {
		t.Fatal(err)
	}
	if err := keV3RecordFence(ctx, fenceTx, holds, nil, fenced, time.Now(), keV3FreezeAtApply); err != nil {
		t.Fatalf("an eligible batch the fence passes: %v", err)
	}
	var budget string
	if err := fenceTx.QueryRow(ctx, "SELECT current_setting('statement_timeout')").Scan(&budget); err != nil || budget != "2s" {
		t.Fatalf("the fence left its statement budget in force: %q (%v)", budget, err)
	}
	if err := fenceTx.Rollback(ctx); err != nil {
		t.Fatal(err)
	}
	// The dry fence takes no tuple lock on the freeze or the pin (the fence owner's condition): a batch whose classes
	// evaluate ke_v3_frozen_pin() runs it under only ACCESS SHARE, so while that transaction is open a peer still locks
	// both rows FOR UPDATE NOWAIT.
	fenceConn, err := pgx.ConnectConfig(ctx, cfg.Copy())
	if err != nil {
		t.Fatal(err)
	}
	defer fenceConn.Close(context.Background())
	tx, err := fenceConn.BeginTx(ctx, pgx.TxOptions{IsoLevel: pgx.ReadCommitted, AccessMode: pgx.ReadWrite})
	if err != nil {
		t.Fatal(err)
	}
	defer tx.Rollback(context.Background())
	if err := keV3RecordFence(ctx, tx, holds, keV3Classes{keV3NotLiveServed}, fenced, time.Now(), keV3FreezeAtApply); err != nil {
		t.Fatalf("a not_live_served batch the fence passes: %v", err)
	}
	watcher, err := pgx.ConnectConfig(ctx, cfg.Copy())
	if err != nil {
		t.Fatal(err)
	}
	defer watcher.Close(context.Background())
	watchTx, err := watcher.Begin(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer watchTx.Rollback(context.Background())
	var watched int
	if err := watchTx.QueryRow(ctx, "SELECT 1 FROM publication_freeze FOR UPDATE NOWAIT").Scan(&watched); err != nil {
		t.Fatalf("the dry fence took a tuple lock on the freeze: %v", err)
	}
	if err := watchTx.QueryRow(ctx, "SELECT 1 FROM gss_public_generation_pin FOR UPDATE NOWAIT").Scan(&watched); err != nil {
		t.Fatalf("the dry fence took a tuple lock on the pin: %v", err)
	}
	if err := watchTx.Rollback(ctx); err != nil {
		t.Fatal(err)
	}
	if err := tx.Rollback(ctx); err != nil {
		t.Fatal(err)
	}
	// A DDL peer refuses the dry fence quickly: with publication_freeze under ACCESS EXCLUSIVE, the fence's frozen pin
	// check waits on the peer's lock, the connection's 2 s lock_timeout ends it as 55P03, and the refusal is not a
	// context end (so the terminate path is not what bounded it).
	ddl, err := peer.Begin(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := ddl.Exec(ctx, "LOCK TABLE publication_freeze IN ACCESS EXCLUSIVE MODE"); err != nil {
		t.Fatal(err)
	}
	start := time.Now()
	err = keV3DryFence(ctx, holds, keV3Classes{keV3NotLiveServed}, fenced, time.Now())
	if took := time.Since(start); err == nil || !strings.Contains(err.Error(), "SQLSTATE 55P03") ||
		errors.Is(err, context.DeadlineExceeded) || took > 10*time.Second {
		t.Fatalf("the dry fence against a DDL peer: %v in %s", err, took)
	}
	if err := ddl.Rollback(ctx); err != nil {
		t.Fatal(err)
	}
	// Driver text never reaches a refusal: a fence whose skip statement raises carries its SQLSTATE only, in the
	// returned refusal and in summary.json's dry_fence, never the message the database raised.
	var locksFunc string
	if err := conn.QueryRow(ctx, `SELECT pg_get_functiondef('ke_v3_wire_locks(text[])'::regprocedure)`).Scan(&locksFunc); err != nil {
		t.Fatal(err)
	}
	exec(`CREATE OR REPLACE FUNCTION ke_v3_wire_locks(keys text[]) RETURNS boolean LANGUAGE plpgsql VOLATILE AS $$
BEGIN
 RAISE EXCEPTION 'secret-detail-xyz';
END $$`)
	if err := runKEV3Record(ctx, append(args("drysecret"), keV3GateArgs(gate3)...)); err == nil ||
		!strings.Contains(err.Error(), "SQLSTATE P0001") || strings.Contains(err.Error(), "secret-detail-xyz") {
		t.Fatalf("a raising skip statement's refusal: %v", err)
	}
	if got := mustRead(t, filepath.Join(d, "drysecret", "summary.json")); !strings.Contains(got, "SQLSTATE P0001") ||
		strings.Contains(got, "secret-detail-xyz") {
		t.Fatalf("a raising skip statement's dry_fence: %s", got)
	}
	exec(locksFunc)
	// The dry fence holds no lock once it returns, even when its context ends while a statement waits on one: the
	// server's own bounds end the wait, and a stray backend is terminated and proved gone.
	block, err = peer.Begin(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := block.Exec(ctx, "LOCK TABLE r2_delivery_exemptions IN ACCESS EXCLUSIVE MODE"); err != nil {
		t.Fatal(err)
	}
	fctx, cancelFence := context.WithCancel(ctx)
	waited := make(chan bool, 1)
	go func() {
		seen := false
		// pg_locks names the wait exactly: a lock on the blocked table that is not yet granted belongs to the fence.
		const q = `SELECT count(*) FROM pg_locks l JOIN pg_class c ON c.oid=l.relation
 WHERE c.relname='r2_delivery_exemptions' AND NOT l.granted`
		for i := 0; i < 300 && !seen; i++ {
			var n int
			if err := conn.QueryRow(ctx, q).Scan(&n); err == nil && n > 0 {
				seen = true
				break
			}
			select {
			case <-time.After(5 * time.Millisecond):
			case <-ctx.Done():
			}
		}
		if seen {
			cancelFence()
		}
		waited <- seen
	}()
	if err := keV3DryFence(fctx, holds, nil, fenced, time.Now()); err == nil {
		t.Fatal("the dry fence crossed a locked page_exempt table")
	} else if !errors.Is(err, context.Canceled) {
		// The refusal must still be the context end after wrapping: that is what proves the terminate path ran,
		// rather than the fence winning a timing race with the peer's lock.
		t.Fatalf("the cancelled fence's refusal is not its context end: %v", err)
	}
	if saw := <-waited; !saw || !errors.Is(fctx.Err(), context.Canceled) {
		t.Fatalf("the fence never waited on the peer's lock (saw %v, ctx %v)", saw, fctx.Err())
	}
	// The refusal names the wait by SQLSTATE or as a deadline, never the driver's text.
	if err := block.Rollback(ctx); err != nil {
		t.Fatal(err)
	}
	// Nothing the fence took may still be held: every wire lock, and the protection epoch row.
	after, err := pgx.ConnectConfig(ctx, cfg.Copy())
	if err != nil {
		t.Fatal(err)
	}
	defer after.Close(context.Background())
	afterTx, err := after.Begin(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer afterTx.Rollback(context.Background())
	var reacquired bool
	if err := afterTx.QueryRow(ctx, `SELECT pg_try_advisory_xact_lock(7343226011187) AND pg_try_advisory_xact_lock(7343226011103)
 AND pg_try_advisory_xact_lock(7343226011101) AND pg_try_advisory_xact_lock(7343226011220)
 AND pg_try_advisory_xact_lock(hashtext('nas_cleanup_day_lane'),13)
 AND pg_try_advisory_xact_lock(nas_stitch_r2_hold_lock('stoarama','managed/k/b.mp4'))`).Scan(&reacquired); err != nil || !reacquired {
		t.Fatalf("the cancelled dry fence still holds a wire lock: %v", err)
	}
	var epochFree int
	if err := afterTx.QueryRow(ctx, `SELECT 1 FROM r2_inverse_ke_epoch FOR UPDATE NOWAIT`).Scan(&epochFree); err != nil {
		t.Fatalf("the cancelled dry fence still holds the protection epoch: %v", err)
	}
	if err := afterTx.Rollback(ctx); err != nil {
		t.Fatal(err)
	}
	// The same holds when the fence ends on a non-context refusal and its rollback cannot be confirmed: a dropped
	// transport after the fence took its locks must still leave nothing held. The DDL peer ends the fence's freeze
	// pin check as 55P03 (not a context end) while it holds the wire locks, and a TCP proxy in front of the cluster
	// then stops forwarding the fence's connection in both directions without closing it: the backend stays alive, idle
	// in transaction, still holding every wire lock, so only terminating it can free them. (Closing the client socket
	// instead lets the server end the backend by itself, which proves nothing about the terminate path.)
	ddlBlock, err := peer.Begin(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if _, err = ddlBlock.Exec(ctx, "LOCK TABLE publication_freeze IN ACCESS EXCLUSIVE MODE"); err != nil {
		t.Fatal(err)
	}
	proxy := newKEV3PGProxy(t, cfg.Host, cfg.Port)
	// Both the fence and its cleanup connect from the environment, so both reach the cluster through the proxy.
	oldHost, oldPort := os.Getenv("PGHOST"), os.Getenv("PGPORT")
	t.Setenv("PGHOST", "127.0.0.1")
	t.Setenv("PGPORT", strconv.Itoa(proxy.port))
	// The fence's pid must be read before forwarding stops: no SELECT can reach the server afterwards.
	var fencePid uint32
	keV3DryFenceBrokenTest = func(fence *pgx.Conn) {
		fencePid = fence.PgConn().PID()
		proxy.pause()
	}
	start = time.Now()
	broken := keV3DryFence(ctx, holds, keV3Classes{keV3NotLiveServed}, fenced, time.Now())
	took := time.Since(start)
	keV3DryFenceBrokenTest = nil
	if broken == nil || !strings.Contains(broken.Error(), "SQLSTATE 55P03") || !strings.Contains(broken.Error(), "rollback:") ||
		errors.Is(broken, context.Canceled) || errors.Is(broken, context.DeadlineExceeded) {
		t.Fatalf("a fence whose rollback could not be confirmed: %v", broken)
	}
	// The rollback's own 5 s clock, not the backend's 35 s idle-in-transaction bound, is what ended it: the terminate
	// ran while the server would still have held the locks.
	if idle := wireDeleteTimeout + 5*time.Second; took > idle/2 {
		t.Fatalf("the unrolled-back dry fence returned in %s, not well under the %s idle-in-transaction bound", took, idle)
	}
	if fencePid == 0 {
		t.Fatal("the dry fence's backend pid was never recorded")
	}
	var fenceAlive bool
	if err := conn.QueryRow(ctx, "SELECT EXISTS(SELECT 1 FROM pg_stat_activity WHERE pid=$1)", fencePid).Scan(&fenceAlive); err != nil ||
		fenceAlive {
		t.Fatalf("the terminated dry fence backend %d is still in pg_stat_activity (%v)", fencePid, err)
	}
	brokenAfter, err := pgx.ConnectConfig(ctx, cfg.Copy())
	if err != nil {
		t.Fatal(err)
	}
	defer brokenAfter.Close(context.Background())
	brokenTx, err := brokenAfter.Begin(ctx)
	if err != nil {
		t.Fatal(err)
	}
	var brokenFree bool
	if err := brokenTx.QueryRow(ctx, `SELECT pg_try_advisory_xact_lock(7343226011187) AND pg_try_advisory_xact_lock(7343226011103)
 AND pg_try_advisory_xact_lock(7343226011101) AND pg_try_advisory_xact_lock(7343226011220)
 AND pg_try_advisory_xact_lock(hashtext('nas_cleanup_day_lane'),13)
 AND pg_try_advisory_xact_lock(nas_stitch_r2_hold_lock('stoarama','managed/k/b.mp4'))`).Scan(&brokenFree); err != nil || !brokenFree {
		t.Fatalf("the unrolled-back dry fence still holds a wire lock: %v", err)
	}
	if err := brokenTx.QueryRow(ctx, "SELECT 1 FROM r2_inverse_ke_epoch FOR UPDATE NOWAIT").Scan(&epochFree); err != nil {
		t.Fatalf("the unrolled-back dry fence still holds the protection epoch: %v", err)
	}
	if err := brokenTx.Rollback(ctx); err != nil {
		t.Fatal(err)
	}
	proxy.resume()
	proxy.close()
	t.Setenv("PGHOST", oldHost)
	t.Setenv("PGPORT", oldPort)
	if err := ddlBlock.Rollback(ctx); err != nil {
		t.Fatal(err)
	}
	exec("DELETE FROM r2_retirement_writer_fences")
	if err := runKEV3Record(ctx, append(args("dryunfenced"), keV3GateArgs(gate3)...)); err == nil || !strings.Contains(err.Error(), "fence") {
		t.Fatalf("dry run passed without the drained fence: %v", err)
	}
	if err := runKEV3Record(ctx, append(args("unfenced", "--apply", "--expect-eligible-sha256", sha256Hex([]byte("managed/k/b.mp4\t10\t"+e+"\n")), "--expect-evidence-sha256", sha256Hex(nil)), keV3GateArgs(gate3)...)); err == nil || !strings.Contains(err.Error(), "fence") {
		t.Fatalf("record without the drained fence: %v", err)
	}
	if n := custody(); n != 2 {
		t.Fatalf("a refused apply recorded keys: %d", n)
	}
	// A stale or future gate, or no reviewed age, refuses before anything is read from the catalog.
	for name, at := range map[string]time.Time{"stale": time.Now().Add(-2 * time.Hour), "future": time.Now().Add(time.Hour)} {
		g := writeKEV3Gate(t, filepath.Join(d, "gate-"+name), rows[:1], "", func(r map[string]any) { r["verified_at"] = at.Add(-time.Hour).UTC().Format(time.RFC3339) })
		writeKEV3Stat(t, keV3StatDir(g), rows[:1], "", func(r map[string]any) { r["verified_at"] = at.UTC().Format(time.RFC3339) })
		if err := runKEV3Record(ctx, append(args(name), keV3GateArgs(g)...)); err == nil || !strings.Contains(err.Error(), "is not within") {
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

// keV3PGProxy is a test-only TCP proxy in front of the scratch cluster. pause stops every connection it has open at
// that moment from forwarding in either direction without closing anything: the server keeps the backend alive, idle in
// transaction, still holding every lock it took, so only a terminate can free them. Connections opened after the pause
// forward normally, so the terminate still reaches the server. resume and close release everything.
type keV3PGProxy struct {
	ln       net.Listener
	port     int
	upstream string
	mu       sync.Mutex
	cond     *sync.Cond
	closed   bool
	conns    map[*keV3PGProxyConn]bool
}

type keV3PGProxyConn struct {
	client, server net.Conn
	paused         bool // guarded by the proxy's mu
}

func newKEV3PGProxy(t *testing.T, host string, port uint16) *keV3PGProxy {
	t.Helper()
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	p := &keV3PGProxy{ln: ln, port: ln.Addr().(*net.TCPAddr).Port,
		upstream: net.JoinHostPort(host, strconv.Itoa(int(port))), conns: map[*keV3PGProxyConn]bool{}}
	p.cond = sync.NewCond(&p.mu)
	t.Cleanup(p.close)
	go func() {
		for {
			c, err := p.ln.Accept()
			if err != nil {
				return
			}
			go p.handle(c)
		}
	}()
	return p
}

func (p *keV3PGProxy) handle(client net.Conn) {
	upstream, err := net.Dial("tcp", p.upstream)
	if err != nil {
		client.Close()
		return
	}
	pc := &keV3PGProxyConn{client: client, server: upstream}
	p.mu.Lock()
	if p.closed {
		p.mu.Unlock()
		client.Close()
		upstream.Close()
		return
	}
	p.conns[pc] = true
	p.mu.Unlock()
	done := make(chan struct{}, 2)
	go func() { p.pump(pc, upstream, client); done <- struct{}{} }()
	go func() { p.pump(pc, client, upstream); done <- struct{}{} }()
	<-done
	// One direction ended (a client that gave up, or a backend the terminate ended). A paused connection may not reach
	// or leave the server, so its close waits as well: the client's own departure must not end the backend.
	p.wait(pc)
	p.mu.Lock()
	delete(p.conns, pc)
	p.mu.Unlock()
	client.Close()
	upstream.Close()
}

// pump forwards src to dst, holding at each pause point of this connection.
func (p *keV3PGProxy) pump(pc *keV3PGProxyConn, dst, src net.Conn) {
	buf := make([]byte, 32<<10)
	for {
		if !p.wait(pc) {
			return
		}
		n, err := src.Read(buf)
		if n > 0 {
			if !p.wait(pc) {
				return
			}
			if _, werr := dst.Write(buf[:n]); werr != nil {
				return
			}
		}
		if err != nil {
			return
		}
	}
}

// wait blocks while this connection is paused and reports whether forwarding may continue: false once the proxy is
// closed.
func (p *keV3PGProxy) wait(pc *keV3PGProxyConn) bool {
	p.mu.Lock()
	defer p.mu.Unlock()
	for pc.paused && !p.closed {
		p.cond.Wait()
	}
	return !p.closed
}

// pause holds every connection open now; a connection opened later forwards normally.
func (p *keV3PGProxy) pause() {
	p.mu.Lock()
	defer p.mu.Unlock()
	for pc := range p.conns {
		pc.paused = true
	}
}

func (p *keV3PGProxy) resume() {
	p.mu.Lock()
	defer p.mu.Unlock()
	for pc := range p.conns {
		pc.paused = false
	}
	p.cond.Broadcast()
}

func (p *keV3PGProxy) close() {
	p.mu.Lock()
	if p.closed {
		p.mu.Unlock()
		return
	}
	p.closed = true
	conns := make([]*keV3PGProxyConn, 0, len(p.conns))
	for pc := range p.conns {
		conns = append(conns, pc)
	}
	p.mu.Unlock()
	p.ln.Close()
	p.cond.Broadcast()
	for _, pc := range conns {
		pc.client.Close()
		pc.server.Close()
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
		return append(append(keV3GateArgs(gate), "--ke-manifest", kePath,
			"--ke-manifest-sha256", sha256Hex([]byte(ke.String())), "--fresh-listing", freshPath, "--copier-root", root,
			"--keep", kPath, "--gate-max-age", "1h", "--out", filepath.Join(d, out)), extra...)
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
	f.list = writeRetireFile(t, filepath.Join(f.dir, "list.tsv"), "x/a\t10\nx/b\t20\n")
	v3 := func(extra ...string) []string {
		args := keV3RetireArgs(f.args(t, append(append(keV3GateArgs(gate), "--run-id", "run-00001",
			"--copier-root", root, "--gate-max-age", "24h"), extra...)...))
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
		"no stat gate":                    {v3("--stat-gate", ""), "required with --basis v3-custody"},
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
	for name, list := range map[string]string{"other key": "x/c\t10\n", "other size": "x/a\t11\n"} {
		f.list = writeRetireFile(t, filepath.Join(f.dir, "other.tsv"), list)
		if err := runRetire(context.Background(), v3()); err == nil || !strings.Contains(err.Error(), "not in the gate manifest") {
			t.Fatalf("%s: a list row outside the gate's manifest was admitted: %v", name, err)
		}
	}
	// A list key the stat refresh drops goes to the re-hash list; a list of only such keys sends nothing.
	writeKEV3Stat(t, keV3StatDir(gate), [][3]string{{"x/a", "10", e}}, "", nil)
	f.list = writeRetireFile(t, filepath.Join(f.dir, "dropped.tsv"), "x/b\t20\n")
	if err := runRetire(context.Background(), v3()); err == nil || !strings.Contains(err.Error(), "re-hash list") ||
		mustRead(t, f.ledger+".rehash.tsv") != "x/b\t20\tstat_absent\n" {
		t.Fatalf("a dropped key was not sent to re-hash: %v", err)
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

// TestKEV3RecordBounded: a gate over keV3RecordMax keys is refused before any database call (Mooney, Dec 4), and a
// gate of exactly keV3RecordMax is not (the cap's other edge; 804c lowered it to 300 for the 30 s wire budget).
func TestKEV3RecordBounded(t *testing.T) {
	if keV3RecordMax != 300 {
		t.Fatalf("keV3RecordMax is %d, not the 300 804c set for the 30 s wire budget", keV3RecordMax)
	}
	if err := keV3RecordCap(keV3RecordMax); err != nil {
		t.Fatalf("%d keys refused: %v", keV3RecordMax, err)
	}
	want := fmt.Sprintf("gate has %d keys: record at most %d per receipt", keV3RecordMax+1, keV3RecordMax)
	if err := keV3RecordCap(keV3RecordMax + 1); err == nil || err.Error() != want {
		t.Fatalf("got %v, want %s", err, want)
	}
	rows := make([][3]string, keV3RecordMax+1)
	for i := range rows {
		rows[i] = [3]string{fmt.Sprintf("managed/k/%05d.mp4", i), "10", strings.Repeat("a", 32)}
	}
	_, args := keV3RecordInputs(t, t.TempDir(), rows, `{"key":"managed/k/none.mp4","source":"ke-sole-copy"}`)
	if err := runKEV3Record(context.Background(), args("out")); err == nil || err.Error() != want {
		t.Fatalf("got %v, want %s", err, want)
	}
}
