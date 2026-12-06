package main

import (
	"context"
	"encoding/json"
	"errors"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/daydemir/stoarama/backend/internal/r2"
	"github.com/jackc/pgx/v5"
)

// KE V3 name+size custody (0341). Deniz, Dec 4: "we dont need checksum v3 verification just file name + size exact
// match"; Nov 29: "we dont need checksums. but file name plus size exact same is fine enough for dupe check". The proof
// is v5's own stat-v3 walk: the exact NFD name, the exact size and the stat tuple, no content read. This file pins the
// gate (what a name_size receipt must be), the migration (how existing md5 rows survive it) and the record-to-retire
// path through the real wire on a fake R2.

// writeKEV3NameSizeGate writes a name_size gate the way v3verify.py without --md5 does: one stat-v3 receipt, its own
// stat refresh, and keV3NameSizeArgs names it once (--gate only).
func writeKEV3NameSizeGate(t *testing.T, dir string, rows [][3]string, walk string, at time.Time, edit func(map[string]any)) string {
	t.Helper()
	if walk == "" {
		walk = keV3TestWalk(rows, false)
	}
	writeKEV3Receipt(t, dir, rows, walk, false, at, edit)
	return dir
}

// keV3NameSizeArgs are the record and retire flags naming a name_size gate: one receipt, no --stat-gate.
func keV3NameSizeArgs(gate string) []string { return []string{"--gate", gate} }

func TestKEV3GateNameSize(t *testing.T) {
	e := strings.Repeat("a", 32)
	nfc, nfd := "managed/k/\u00e9.mp4", "managed/k/e\u0301.mp4"
	rows := [][3]string{{"managed/k/a.mp4", "10", e}, {nfc, "20", e}}
	read := func(dir, stat string) (keV3Gate, error) {
		in := newInputSet()
		return readKEV3Gate(func(_, p string) (sourceFile, error) { return in.file(p) }, dir, stat)
	}
	gateDir := writeKEV3NameSizeGate(t, t.TempDir(), rows, "", time.Now().Add(-time.Minute), nil)
	g, err := read(gateDir, "")
	if err != nil || g.Proof != keV3ProofNameSize || len(g.Members) != 2 || len(g.Rehash) != 0 ||
		string(g.Members[1].NFD) != nfd || g.Members[1].SHA256 != "" || g.StatReceiptSHA != g.ReceiptSHA ||
		g.StatWalkSHA != g.WalkSHA || !g.StatVerifiedAt.Equal(g.VerifiedAt) {
		t.Fatalf("a passing name_size gate refused or misread: %+v %v", g, err)
	}
	// The same receipt named twice (--gate and --stat-gate equal) binds the one receipt, not a second walk.
	if g2, err := read(gateDir, gateDir); err != nil || g2.StatReceiptSHA != g2.ReceiptSHA {
		t.Fatalf("the same receipt named twice: %+v %v", g2, err)
	}
	// A byte-identical copy of the receipt retains its identity.
	dup := t.TempDir()
	for _, name := range []string{"receipt.json", "manifest.tsv", "walk.jsonl"} {
		body, err := os.ReadFile(filepath.Join(gateDir, name))
		if err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(filepath.Join(dup, name), body, 0o644); err != nil {
			t.Fatal(err)
		}
	}
	if _, err := read(gateDir, dup); err != nil {
		t.Fatalf("a byte-identical stat copy: %+v %v", g, err)
	}
	ta, tb := keV3TestTuple(rows[0][0], "10"), keV3TestTuple(nfc, "20")
	first := keV3StatLine("ok", 10, "", rows[0][0], ta)
	for name, c := range map[string]struct {
		walk string
		edit func(map[string]any)
		rows [][3]string
		want string
	}{
		"missing proof flag": {edit: func(r map[string]any) { delete(r, "md5") }, want: "explicitly name"},
		"null proof flag":    {edit: func(r map[string]any) { r["md5"] = nil }, want: "explicitly name"},
		"not pass":           {edit: func(r map[string]any) { r["pass"] = false }, want: "not a passing"},
		"a differ":           {edit: func(r map[string]any) { r["differ"] = 1 }, want: "not a passing"},
		"a missing":          {edit: func(r map[string]any) { r["missing"] = 1 }, want: "not a passing"},
		"a clash":            {edit: func(r map[string]any) { r["clash"] = 1 }, want: "not a passing"},
		"an md5 receipt":     {edit: func(r map[string]any) { r["md5"] = true }, want: "walk line is not a stat-v3"},
		"other walker":       {edit: func(r map[string]any) { r["walker_sha256"] = strings.Repeat("5", 64) }, want: "pinned walker v5"},
		"no walk_format":     {edit: func(r map[string]any) { delete(r, "walk_format") }, want: "is not stat-v3"},
		"other volume":       {edit: func(r map[string]any) { r["v3_uuid"] = "X" }, want: "V3 volume"},
		"other mount":        {edit: func(r map[string]any) { r["mount"] = "/Volumes/V4" }, want: "V3 volume"},
		"other filesystem":   {edit: func(r map[string]any) { r["fs_type"] = "apfs" }, want: "V3 volume"},
		"no verified_at":     {edit: func(r map[string]any) { delete(r, "verified_at") }, want: "verified_at"},
		"manifest moved":     {edit: func(r map[string]any) { r["manifest_sha256"] = strings.Repeat("0", 64) }, want: "bytes its receipt"},
		"bytes differ":       {edit: func(r map[string]any) { r["manifest_bytes"] = 31 }, want: "its receipt 2 and 31"},
		"key count":          {edit: func(r map[string]any) { r["manifest_keys"] = 3 }, want: "not a passing"},
		"multipart etag":     {rows: [][3]string{{"managed/k/a.mp4", "10", e + "-2"}}, want: "single-part"},
		"zero bytes":         {rows: [][3]string{{"managed/k/a.mp4", "0", e}}, want: "positive size"},
		"duplicate key":      {rows: [][3]string{{"managed/k/a.mp4", "10", e}, {"managed/k/a.mp4", "10", e}}, want: "unique NFC key"},
		"NFD manifest key":   {rows: [][3]string{{nfd, "10", e}}, want: "unique NFC key"},
		"wrong size":         {walk: first + keV3StatLine("ok", 21, "", nfd, tb), want: "does not prove"},
		"NFC path":           {walk: first + keV3StatLine("ok", 20, "", nfc, tb), want: "does not prove"},
		"refused":            {walk: first + keV3StatLine("alias", 20, "", nfd, tb), want: "not ok"},
		"short walk":         {walk: first, want: "proves 1 of 2"},
		"extra walk":         {walk: first + keV3StatLine("ok", 20, "", nfd, tb) + first, want: "extra"},
		"line with MD5":      {walk: first + keV3WalkJSON("ok", 20, e, nfd, tb, ""), want: "carries a digest"},
		"line with sha256":   {walk: first + keV3WalkJSON("ok", 20, "", nfd, tb, keV3TestSHA), want: "not a stat-v3"},
		"five elements":      {walk: first + keV3WalkJSON("ok", 20, "", nfd, tb), want: "not a stat-v3"},
		"null tuple":         {walk: first + keV3StatLine("ok", 20, "", nfd, nil), want: "not a stat-v3"},
		"ok with no tuple":   {walk: first + keV3StatLine("ok", 20, "", nfd, []int{}), want: "not a stat-v3"},
		"float in tuple":     {walk: first + `["ok", 20, "", "` + nfd + `", [1,20,3,4,5.5,6], ""]` + "\n", want: "not a stat-v3"},
		"string in tuple":    {walk: first + `["ok", 20, "", "` + nfd + `", [1,20,3,4,5,"6"], ""]` + "\n", want: "not a stat-v3"},
	} {
		t.Run(name, func(t *testing.T) {
			r := rows
			if c.rows != nil {
				r = c.rows
			}
			d := writeKEV3NameSizeGate(t, t.TempDir(), r, c.walk, time.Now().Add(-time.Minute), c.edit)
			if _, err := read(d, ""); err == nil || !strings.Contains(err.Error(), c.want) {
				t.Fatalf("want %q, got %v", c.want, err)
			}
		})
	}
	// A retire gate is never its own stat receipt: the wire needs a strictly newer read.
	if err := keV3Fresh(g, keV3GateMaxAge); err != nil {
		t.Fatalf("a one-minute-old name_size receipt: %v", err)
	}
	if err := keV3Fresh(g, time.Nanosecond); err == nil || !strings.Contains(err.Error(), "not within") {
		t.Fatalf("a stale name_size receipt: %v", err)
	}
	// An md5 receipt still needs its own later stat: naming the md5 receipt for both refuses.
	md := writeKEV3Gate(t, t.TempDir(), rows, "", nil)
	if _, err := read(md, md); err == nil || !strings.Contains(err.Error(), "stat receipt must have md5=false") {
		t.Fatalf("an md5 receipt as its own stat: %v", err)
	}
	if _, err := read(md, ""); err == nil || !strings.Contains(err.Error(), "md5 gate needs its own stat") {
		t.Fatalf("an md5 receipt with no stat: %v", err)
	}
	// A name_size gate with a separate later stat receipt binds the two (retire's shape).
	later := writeKEV3NameSizeGate(t, t.TempDir(), rows, "", time.Now().Add(time.Minute), nil)
	if g3, err := read(gateDir, later); err != nil || g3.StatReceiptSHA != sha256Hex(mustFileBytes(t, filepath.Join(later, "receipt.json"))) ||
		!g3.StatVerifiedAt.After(g3.VerifiedAt) {
		t.Fatalf("a name_size retire gate over a later stat: %+v %v", g3, err)
	}
}

func mustFileBytes(t *testing.T, path string) []byte {
	t.Helper()
	b, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	return b
}

// TestKEV3MigrationNameSizeEmptyPostgres applies 0341 to an empty pre-0341 schema: no rows, the proof type in place,
// and a name_size insert accepted with no backfill to rely on.
func TestKEV3MigrationNameSizeEmptyPostgres(t *testing.T) {
	ctx, cfg, _ := keV3SchemaTo(t, "0341_ke_v3_name_size.sql")
	conn, err := pgx.ConnectConfig(ctx, cfg)
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close(context.Background())
	body, err := os.ReadFile(filepath.Join("..", "..", "..", "infra", "sql", "migrations", "0341_ke_v3_name_size.sql"))
	if err != nil {
		t.Fatal(err)
	}
	if _, err := conn.Exec(ctx, string(body)); err != nil {
		t.Fatalf("0341 over an empty schema: %v", err)
	}
	var rows int
	if err := conn.QueryRow(ctx, `SELECT (SELECT count(*) FROM ke_v3_receipts), (SELECT count(*) FROM ke_v3_custody),
 (SELECT count(*) FROM ke_v3_retire_attempts)`).Scan(&rows, new(int), new(int)); err != nil || rows != 0 {
		t.Fatalf("an empty schema gained %d receipts (%v)", rows, err)
	}
	// The type admits exactly the two proofs, and a receipt must name one.
	for _, bad := range []string{"'walk'", "NULL"} {
		if _, err := conn.Exec(ctx, `INSERT INTO ke_v3_receipts(bucket,endpoint_sha256,volume_uuid,mount,fs_type,
 ke_manifest_sha256,manifest_sha256,walk_sha256,walker_sha256,receipt_sha256,keys,bytes,members_sha256,verified_at,
 waivers,waivers_sha256,proof_kind) VALUES('stoarama',repeat('e',64),'`+keV3VolumeUUID+`','/Volumes/V3','hfs',
 repeat('1',64),repeat('2',64),repeat('3',64),repeat('4',64),repeat('5',64),1,1,repeat('6',64),now(),0,repeat('7',64),`+bad+`)`); err == nil {
			t.Fatalf("proof_kind %s was accepted", bad)
		}
	}
}

// TestKEV3MigrationNameSizePostgres applies 0341 over a schema populated under 0333/0337: every existing receipt and
// attempt row keeps its id, seal and proof kind, and a name_size row may carry its own stat receipt where an md5 row
// still may not.
func TestKEV3MigrationNameSizePostgres(t *testing.T) {
	ctx, cfg, exec := keV3SchemaTo(t, "0341_ke_v3_name_size.sql")
	keV3FreezePin(exec)
	conn, err := pgx.ConnectConfig(ctx, cfg)
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close(context.Background())
	// Two md5 receipts, each sealed under a distinct stat refresh, and one attempt bound to the first. They are written
	// with the pre-0341 column list, exactly as 0333/0337 recorded them (the record statement now names proof_kind).
	etag := strings.Repeat("a", 32)
	legacy := func(receipt, key, day string, at time.Time) {
		t.Helper()
		members := keV3MembersSHA([]keV3Custody{{Key: key, Size: 10, ETag: etag, NFD: []byte(key)}})
		if err := pgx.BeginTxFunc(ctx, conn, pgx.TxOptions{}, func(tx pgx.Tx) error {
			if _, err := tx.Exec(ctx, `INSERT INTO ke_v3_receipts(bucket,endpoint_sha256,volume_uuid,mount,fs_type,
 ke_manifest_sha256,manifest_sha256,walk_sha256,walker_sha256,receipt_sha256,keys,bytes,members_sha256,verified_at,
 stat_receipt_sha256,stat_walk_sha256,stat_verified_at,waivers,waivers_sha256)
 VALUES('stoarama',$1,'`+keV3VolumeUUID+`','/Volumes/V3','hfs',$2,$3,$4,$5,$6,1,10,$7,$8,$9,$10,$11,0,
 encode(sha256(convert_to('', 'UTF8')), 'hex'))`, strings.Repeat("e", 64), strings.Repeat("1", 64), strings.Repeat("2", 64),
				strings.Repeat("3", 64), strings.Repeat("4", 64), receipt, members, at, strings.Repeat("9", 64),
				strings.Repeat("8", 64), at.Add(time.Minute)); err != nil {
				return err
			}
			_, err := tx.Exec(ctx, `INSERT INTO ke_v3_custody(receipt_id,object_key,size_bytes,etag,v3_path_nfd,stream_id,
 first_day,last_day) SELECT id,$2,10,$3,convert_to($2,'UTF8'),7,$4::date,$4::date FROM ke_v3_receipts
 WHERE receipt_sha256=$1`, receipt, key, etag, day)
			return err
		}); err != nil {
			t.Fatal(err)
		}
	}
	legacy(strings.Repeat("5", 64), "managed/k/a.mp4", "2026-10-01", time.Now().Add(-time.Hour))
	legacy(strings.Repeat("6", 64), "managed/k/b.mp4", "2026-10-02", time.Now().Add(-time.Hour))
	a := keV3Member{"managed/k/a.mp4", 10, etag, 7, "2026-10-01", "2026-10-01"}
	if err := keV3Attempts(ctx, conn, []string{a.key}, "run-legacy-0001", strings.Repeat("7", 64), strings.Repeat("5", 64),
		strings.Repeat("a", 64)); err != nil {
		t.Fatal(err)
	}
	// Row bytes must survive the migration: compare every column the pre-0341 schema had, in row order, not the new one.
	rows := map[string]string{
		"ke_v3_receipts": `SELECT coalesce(string_agg(bucket||'|'||endpoint_sha256||'|'||volume_uuid||'|'||mount||'|'||fs_type||'|'||
 ke_manifest_sha256||'|'||manifest_sha256||'|'||walk_sha256||'|'||walker_sha256||'|'||receipt_sha256||'|'||keys||'|'||bytes||'|'||
 members_sha256||'|'||verified_at||'|'||coalesce(stat_receipt_sha256,'-')||'|'||coalesce(stat_walk_sha256,'-')||'|'||
 coalesce(stat_verified_at::text,'-')||'|'||waivers||'|'||waivers_sha256, E'\n' ORDER BY id), '') FROM ke_v3_receipts`,
		"ke_v3_custody": `SELECT coalesce(string_agg(id||'|'||receipt_id||'|'||object_key||'|'||size_bytes||'|'||etag||'|'||
 encode(v3_path_nfd,'hex')||'|'||stream_id||'|'||first_day||'|'||last_day, E'\n' ORDER BY id), '') FROM ke_v3_custody`,
		"ke_v3_retire_attempts": `SELECT coalesce(string_agg(id||'|'||custody_id||'|'||run_id||'|'||list_sha256||'|'||
 gate_receipt_sha256||'|'||coalesce(stat_receipt_sha256,'-')||'|'||attempted_at, E'\n' ORDER BY id), '') FROM ke_v3_retire_attempts`,
	}
	before := map[string]string{}
	for table, q := range rows {
		var d string
		if err := conn.QueryRow(ctx, q).Scan(&d); err != nil {
			t.Fatal(err)
		}
		before[table] = d
	}
	var sealed int
	if err := conn.QueryRow(ctx, `SELECT count(*) FROM ke_v3_receipts WHERE ke_v3_receipt_sealed(id)`).Scan(&sealed); err != nil || sealed != 2 {
		t.Fatalf("sealed receipts before 0341: %d (%v)", sealed, err)
	}
	body, err := os.ReadFile(filepath.Join("..", "..", "..", "infra", "sql", "migrations", "0341_ke_v3_name_size.sql"))
	if err != nil {
		t.Fatal(err)
	}
	if _, err := conn.Exec(ctx, string(body)); err != nil {
		t.Fatalf("0341 over a populated schema: %v", err)
	}
	// Every existing row is untouched, and every one is the historic md5 proof.
	for table, q := range rows {
		var got string
		if err := conn.QueryRow(ctx, q).Scan(&got); err != nil {
			t.Fatal(err)
		}
		if got != before[table] {
			t.Fatalf("%s rows moved across 0341", table)
		}
	}
	var kinds int
	if err := conn.QueryRow(ctx, `SELECT count(*) FROM ke_v3_receipts WHERE proof_kind <> 'md5'`).Scan(&kinds); err != nil || kinds != 0 {
		t.Fatalf("%d existing receipts are not md5 (%v)", kinds, err)
	}
	var attemptKind string
	if err := conn.QueryRow(ctx, `SELECT proof_kind FROM ke_v3_receipts x JOIN ke_v3_custody c ON c.receipt_id=x.id
 JOIN ke_v3_retire_attempts a ON a.custody_id=c.id`).Scan(&attemptKind); err != nil || attemptKind != "md5" {
		t.Fatalf("the existing attempt's custody proof: %q (%v)", attemptKind, err)
	}
	// A new md5 receipt still may not carry its own stat receipt; a name_size receipt must.
	md := keV3Rec(nil, nil)
	md.Members = []keV3Custody{{Key: "managed/k/md.mp4", Size: 10, ETag: etag, NFD: []byte("managed/k/md.mp4"),
		Stream: 7, FirstDay: "2026-10-01", LastDay: "2026-10-01"}}
	md.StatReceiptSHA = md.ReceiptSHA
	if err := keV3Insert(ctx, conn, md, 1, 10, keV3MembersSHA(md.Members)); err == nil || !strings.Contains(err.Error(), "ke_v3_receipts_stat_sha") {
		t.Fatalf("an md5 receipt as its own stat after 0341: %v", err)
	}
	ns := keV3Rec([]keV3Member{{"managed/k/eve.mp4", 10, etag, 7, "2026-11-09", "2026-11-09"}}, func(r *keV3Receipt) {
		r.Proof = keV3ProofNameSize
		r.StatReceiptSHA, r.StatWalkSHA, r.StatVerifiedAt = r.ReceiptSHA, r.WalkSHA, r.VerifiedAt
	})
	if err := keV3Insert(ctx, conn, ns, 1, 10, keV3MembersSHA(ns.Members)); err != nil {
		t.Fatalf("a name_size receipt with its own stat: %v", err)
	}
	var kind string
	if err := conn.QueryRow(ctx, `SELECT proof_kind FROM ke_v3_receipts WHERE receipt_sha256=$1`, ns.ReceiptSHA).Scan(&kind); err != nil || kind != "name_size" {
		t.Fatalf("a recorded name_size receipt reads back %q (%v)", kind, err)
	}
	// A name_size receipt whose stat walk is a second walk claims a read it never made.
	bad := keV3Rec([]keV3Member{{"managed/k/nas.mp4", 10, etag, 7, "2026-10-03", "2026-10-03"}}, func(r *keV3Receipt) {
		r.Proof = keV3ProofNameSize
		r.StatReceiptSHA, r.StatWalkSHA, r.StatVerifiedAt = r.ReceiptSHA, strings.Repeat("9", 64), r.VerifiedAt
	})
	if err := keV3Insert(ctx, conn, bad, 1, 10, keV3MembersSHA(bad.Members)); err == nil || !strings.Contains(err.Error(), "ke_v3_receipts_name_size_self") {
		t.Fatalf("a name_size receipt with another walk: %v", err)
	}
	// The append-only rows are still append-only and the seal still holds.
	var receipts int
	if err := conn.QueryRow(ctx, `SELECT count(*) FROM ke_v3_receipts WHERE ke_v3_receipt_sealed(id)`).Scan(&receipts); err != nil || receipts != 3 {
		t.Fatalf("sealed receipts after 0341: %d of 3 (%v)", receipts, err)
	}
	if _, err := conn.Exec(ctx, `UPDATE ke_v3_receipts SET proof_kind='name_size'`); err == nil || !strings.Contains(err.Error(), "append-only") {
		t.Fatalf("a receipt update after 0341: %v", err)
	}
}

// TestKEV3RecordRetireNameSizePostgres is the whole path: a name_size receipt records custody without a media read,
// then retire --basis v3-custody needs a strictly newer matching name+size stat, the live source object at the exact
// size and ETag, and sends one DELETE. The cases before it are the refusals that keep a name_size proof honest.
func TestKEV3RecordRetireNameSizePostgres(t *testing.T) {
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
	// The record's gate is a name_size receipt: the same rows, no --md5, one directory.
	gate := writeKEV3NameSizeGate(t, filepath.Join(d, "ns-gate"), rows, "", time.Now().Add(-time.Minute), nil)
	nameSize := func(out string, extra ...string) []string {
		rest := args(out, extra...)
		for i := 0; i < len(rest); i++ {
			switch rest[i] {
			case "--gate":
				rest[i+1] = gate
			case "--stat-gate":
				// drop the pair
				rest = append(rest[:i], rest[i+2:]...)
				i--
			}
		}
		return rest
	}
	// A gate the fresh listing does not show at its ETag refuses before any record.
	movedFresh := strings.Replace(in.fresh, e, strings.Repeat("c", 32), 1)
	writeRetireFile(t, filepath.Join(d, "fresh-moved.tsv"), movedFresh)
	if err := runKEV3Record(ctx, nameSize("moved", "--fresh-listing", filepath.Join(d, "fresh-moved.tsv"))); err == nil ||
		!strings.Contains(err.Error(), "fresh listing") {
		t.Fatalf("a moved live ETag under a name_size gate: %v", err)
	}
	// A name_size record binds one receipt: a later stat walk handed in as --stat-gate is refused, so custody is never
	// sealed against a second read it did not take.
	later := writeKEV3NameSizeGate(t, filepath.Join(d, "ns-later"), rows, "", time.Now().Add(time.Second), nil)
	if err := runKEV3Record(ctx, append(nameSize("two"), "--stat-gate", later)); err == nil ||
		!strings.Contains(err.Error(), "one receipt") {
		t.Fatalf("a name_size record over a second receipt: %v", err)
	}
	// The dry run and its reviewed apply record one name_size receipt, with no media read: only the manifest, the walk
	// and the catalog are read.
	if err := runKEV3Record(ctx, nameSize("dry")); err != nil {
		t.Fatal(err)
	}
	eligible := mustRead(t, filepath.Join(d, "dry", "eligible.tsv"))
	if eligible != key+"\t10\t"+e+"\n" {
		t.Fatalf("eligible %q", eligible)
	}
	if got := mustRead(t, filepath.Join(d, "dry", "summary.json")); !strings.Contains(got, `"dry_fence": "pass"`) ||
		!strings.Contains(got, `"proof_kind": "name_size"`) {
		t.Fatalf("passing name_size dry run: %s", got)
	}
	reviewed := []string{"--apply", "--expect-eligible-sha256", sha256Hex([]byte(eligible)), "--expect-evidence-sha256", sha256Hex(nil)}
	if err := runKEV3Record(ctx, nameSize("rec", reviewed...)); err != nil {
		t.Fatal(err)
	}
	var proof, stat, rec string
	var statAt, at time.Time
	if err := conn.QueryRow(ctx, `SELECT x.proof_kind, x.receipt_sha256, x.stat_receipt_sha256, x.verified_at, x.stat_verified_at
 FROM ke_v3_receipts x JOIN ke_v3_custody c ON c.receipt_id=x.id WHERE c.object_key=$1`, key).Scan(&proof, &rec, &stat, &at, &statAt); err != nil ||
		proof != "name_size" || stat != rec || !statAt.Equal(at) {
		t.Fatalf("recorded receipt %q %q %q %s %s (%v)", proof, rec, stat, at, statAt, err)
	}
	// Retire needs a strictly newer matching stat receipt: the custody receipt itself is refused.
	list := key + "\t10\n"
	listPath := writeRetireFile(t, filepath.Join(d, "list.tsv"), list)
	protect := writeRetireFile(t, filepath.Join(d, "protect.tsv"), "owner_keep_prefix\tx/held/\n")
	live, err := storeFromEnv()
	if err != nil {
		t.Fatal(err)
	}
	live.repairProof = repairScopeProof{verified: true, keys: map[string]bool{}}
	prev := newObjectStore
	newObjectStore = func(_ repairScopeProof) (objectStore, error) { return live, nil }
	t.Cleanup(func() { newObjectStore = prev })
	retire := func(statGate, ledger string) error {
		return runRetire(ctx, []string{"--basis", "v3-custody", "--list", listPath, "--expected-sha256", sha256Hex([]byte(list)),
			"--fresh-listing", in.freshPath, "--keep", in.kPath, "--db-protect", protect, "--allowed-prefix", "managed/",
			"--ledger", ledger, "--gate", gate, "--stat-gate", statGate, "--run-id", "run-ns-00001", "--copier-root", in.root,
			"--gate-max-age", "24h"})
	}
	var attempts int
	if err := retire(gate, filepath.Join(d, "l0.jsonl")); err == nil || !strings.Contains(err.Error(), "strictly newer") {
		t.Fatalf("the custody receipt as its own retire stat: %v", err)
	}
	if err := conn.QueryRow(ctx, `SELECT count(*) FROM ke_v3_retire_attempts`).Scan(&attempts); err != nil ||
		attempts != 0 || fake.deletes != 0 {
		t.Fatalf("a refused name_size run attempted %d / sent %d (%v)", attempts, fake.deletes, err)
	}
	// A later stat that changes the size drops the key to the re-hash list before any attempt.
	short := filepath.Join(d, "stat-short")
	writeKEV3NameSizeGate(t, short, [][3]string{{key, "11", e}}, keV3TestWalk([][3]string{{key, "11", e}}, false), time.Now().Add(time.Second), nil)
	if err := retire(short, filepath.Join(d, "l1.jsonl")); err == nil || !strings.Contains(err.Error(), "dropped to the re-hash list") {
		t.Fatalf("a changed name_size stat: %v", err)
	}
	// A changed stat tuple (same name and size) drops it too: the bytes may have moved in place.
	stat2 := filepath.Join(d, "stat2")
	bump := keV3TestTuple(key, "10")
	bump[5]++
	writeKEV3NameSizeGate(t, stat2, rows, keV3StatLine("ok", 10, "", key, bump), time.Now().Add(time.Second), nil)
	if err := retire(stat2, filepath.Join(d, "l2.jsonl")); err == nil || !strings.Contains(err.Error(), "dropped to the re-hash list") {
		t.Fatalf("a changed stat tuple: %v", err)
	}
	// A later stat over a different name, or a staler one, drops or refuses before any attempt.
	otherName := filepath.Join(d, "stat-other")
	writeKEV3NameSizeGate(t, otherName, [][3]string{{"managed/k/zz.mp4", "10", e}}, "", time.Now().Add(time.Second), nil)
	if err := retire(otherName, filepath.Join(d, "l3.jsonl")); err == nil ||
		(!strings.Contains(err.Error(), "dropped to the re-hash list") && !strings.Contains(err.Error(), "not in the gate manifest at its size")) {
		t.Fatalf("a later stat over another name: %v", err)
	}
	// The live source object must still be the gate's exact size and ETag: a rewritten object refuses.
	fake.objects[key] = keV3FakeObject{size: 10, etag: strings.Repeat("b", 32)}
	good := filepath.Join(d, "stat-good")
	writeKEV3NameSizeGate(t, good, rows, "", time.Now().Add(2*time.Second), nil)
	if err := retire(good, filepath.Join(d, "l4.jsonl")); err == nil || !strings.Contains(err.Error(), "not its V3 custody object") {
		t.Fatalf("a rewritten live source object: %v", err)
	}
	if fake.deletes != 0 {
		t.Fatalf("a refused name_size run sent %d DeleteObjects", fake.deletes)
	}
	// The unchanged object goes: one DELETE, and the exact-404 readback records the attempt absent.
	fake.objects[key] = keV3FakeObject{size: 10, etag: e}
	ledger := filepath.Join(d, "ledger.jsonl")
	if err := retire(good, ledger); err != nil {
		t.Fatal(err)
	}
	if fake.deletes != 1 {
		t.Fatalf("want one DeleteObjects, got %d", fake.deletes)
	}
	if _, ok := fake.objects[key]; ok {
		t.Fatal("the custodied key is still in R2")
	}
	var absent int
	if err := conn.QueryRow(ctx, `SELECT count(*) FROM ke_v3_retire_absent`).Scan(&absent); err != nil || absent != 1 {
		t.Fatalf("absent %d (%v)", absent, err)
	}
	// A second attempt of the same key by another run refuses: a key is never sent twice.
	fake.objects[key] = keV3FakeObject{size: 10, etag: e}
	again := []string{"--basis", "v3-custody", "--list", listPath, "--expected-sha256", sha256Hex([]byte(list)),
		"--fresh-listing", in.freshPath, "--keep", in.kPath, "--db-protect", protect, "--allowed-prefix", "managed/",
		"--ledger", filepath.Join(d, "l5.jsonl"), "--gate", gate, "--stat-gate", good, "--run-id", "run-ns-00002",
		"--copier-root", in.root, "--gate-max-age", "24h"}
	if err := runRetire(ctx, again); err == nil || !strings.Contains(err.Error(), "attempted_before") {
		t.Fatalf("a second attempt of a retired name_size key: %v", err)
	}
	if fake.deletes != 1 {
		t.Fatalf("a second attempt sent: %d DeleteObjects", fake.deletes)
	}
}

// extraGate replaces a record run's --gate and --stat-gate pair with gate and stat.
func extraGate(gate, stat string) []string {
	return []string{"--gate", gate, "--stat-gate", stat}
}

// TestKEV3NameSizeRecordRefusesUnboundStatPostgres: a record whose --gate is a name_size receipt but whose --stat-gate
// names another directory refuses, so no name_size custody is ever sealed against a second walk it did not take.
func TestKEV3NameSizeRecordRefusesUnboundStatPostgres(t *testing.T) {
	ctx, cfg, _ := keV3Schema(t)
	keV3PGEnv(t, cfg)
	e := strings.Repeat("a", 32)
	rows := [][3]string{{"managed/k/a.mp4", "10", e}}
	d := t.TempDir()
	// The name_size gate lives beside the md5 fixture gate keV3RecordInputs writes at d/gate, never over it.
	ns := writeKEV3NameSizeGate(t, filepath.Join(d, "ns"), rows, "", time.Now().Add(-time.Minute), nil)
	_, args := keV3RecordInputsWithGate(t, d, rows, `{"key":"x/other","source":"served"}`, ns)
	other := writeKEV3NameSizeGate(t, filepath.Join(d, "other"), rows, "", time.Now().Add(time.Minute), nil)
	// The wrapper drops the base --stat-gate, so the second one is added after it, not through it.
	if err := runKEV3Record(ctx, append(args("x"), "--stat-gate", other)); err == nil ||
		!strings.Contains(err.Error(), "one receipt") {
		t.Fatalf("a name_size record over a second receipt: %v", err)
	}
	if _, err := os.Stat(filepath.Join(d, "x")); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("a refused name_size record wrote a report directory: %v", err)
	}
}

// keV3RecordInputsWithGate is keV3RecordInputs with the gate named by the caller.
func keV3RecordInputsWithGate(t *testing.T, d string, rows [][3]string, k, gate string) (keV3RecordFiles, func(string, ...string) []string) {
	t.Helper()
	f, args := keV3RecordInputs(t, d, rows, k)
	return f, func(out string, extra ...string) []string {
		rest := args(out, extra...)
		for i := 0; i < len(rest); i++ {
			if rest[i] == "--gate" {
				rest[i+1] = gate
			}
			if rest[i] == "--stat-gate" {
				rest = append(rest[:i], rest[i+2:]...)
				i--
			}
		}
		return rest
	}
}

// TestKEV3NameSizeArgSurvivesJSONRoundTrip: the proof kind is what the SQL argument carries, so its name is part of
// the recorded contract, not a local detail.
func TestKEV3NameSizeProofNames(t *testing.T) {
	if keV3ProofMD5.String() != "md5" || keV3ProofNameSize.String() != "name_size" {
		t.Fatalf("proof names %q %q", keV3ProofMD5, keV3ProofNameSize)
	}
	rec := keV3Receipt{Proof: keV3ProofNameSize, Members: []keV3Custody{{Key: "k", Size: 1, ETag: strings.Repeat("a", 32)}}}
	args := keV3RecordArgs(rec, 1, 1, strings.Repeat("b", 64))
	if len(args) != 22 || args[21] != "name_size" {
		t.Fatalf("record args %d, proof %v", len(args), args[len(args)-1])
	}
	if !json.Valid([]byte(`"name_size"`)) {
		t.Fatal("proof name is not a JSON string")
	}
}
