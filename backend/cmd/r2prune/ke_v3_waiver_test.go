package main

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"path/filepath"
	"strings"
	"testing"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
)

// TestKEV3WaiversPostgres: a nas_terminal waiver is born only in its custody row's statement as the live evidence of
// its unit, every receipt seals its waivers (zero included), a waiver stops waiving once its unit moves, and a receipt
// with waivers takes the #797 wire's locks at commit, never waiting (R1, V3/F2/B2, W4, refinement 7).
func TestKEV3WaiversPostgres(t *testing.T) {
	ctx, cfg, exec := keV3Schema(t)
	keV3Fence(exec, strings.Repeat("e", 64))
	keV3FreezePin(exec)
	exec(`INSERT INTO recording_clips(recording_id,storage_destination_id,endpoint,bucket,object_key,size_bytes,fire_at,
 clip_start_at,clip_end_at,display_path) VALUES (70,1,'e','stoarama','managed/k/c.mp4',10,'2026-10-04T14:00:00Z',
 '2026-10-04T14:00:00Z','2026-10-04T14:01:00Z','S7/October/04/c.mp4')`)
	exec(`INSERT INTO nas_cleanup_day_plans(id,account_id,connection_id,label,policy_sha256,plan_sha256,units,files,bytes,mode)
 VALUES (3,47,13,'kev3-later','bcc670a34024c2f8e2ba3df2566397f370d03e93ff33a7bb828c4b83eb123393',$1,1,1,10,'retired')`, strings.Repeat("f", 64))
	on := func(u keV3Unit, day string) keV3Unit { u.day = day; return u }
	keV3AddUnit(exec, 10, keV3BaseUnit("S7/October/01", "a.mp4"))
	keV3AddUnit(exec, 11, on(keV3BaseUnit("S7/October/02", "b.mp4"), "2026-10-02"))
	keV3AddUnit(exec, 12, on(keV3BaseUnit("S7/October/04", "c.mp4"), "2026-10-04"))
	connect := func() *pgx.Conn {
		t.Helper()
		c, err := pgx.ConnectConfig(ctx, cfg.Copy())
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { c.Close(context.Background()) })
		return c
	}
	conn, peer := connect(), connect()
	etag := strings.Repeat("a", 32)
	a := keV3Member{"managed/k/a.mp4", 10, etag, 7, "2026-10-01", "2026-10-01"}
	b := keV3Member{"managed/k/b.mp4", 10, etag, 7, "2026-10-02", "2026-10-02"}
	c := keV3Member{"managed/k/c.mp4", 10, etag, 7, "2026-10-04", "2026-10-04"}
	nas := keV3Member{"managed/k/nas.mp4", 10, etag, 7, "2026-10-03", "2026-10-03"}
	eve := keV3Member{"managed/k/eve.mp4", 10, etag, 7, "2026-11-09", "2026-11-09"}
	waive := func(r *keV3Receipt) { r.Classes = keV3Classes{keV3NASTerminal} }
	wantErr := func(name string, err error, want string) {
		t.Helper()
		if err == nil || !strings.Contains(err.Error(), want) {
			t.Fatalf("%s: want %q, got %v", name, want, err)
		}
	}
	ok := func(name string, err error) {
		t.Helper()
		if err != nil {
			t.Fatalf("%s: %v", name, err)
		}
	}
	refusal := func(key string) (why string) {
		t.Helper()
		ok("refusal "+key, conn.QueryRow(ctx, `SELECT coalesce(x.why,'') FROM ke_v3_custody c, ke_v3_refusals(ARRAY[c.object_key],
 ARRAY[c.stream_id], ARRAY[c.first_day], ARRAY[c.last_day]) x WHERE c.object_key=$1`, key).Scan(&why))
		return why
	}
	// tampered records keV3RecordSQL with exactly one edit, under the supersede class.
	tampered := func(old, new string, members ...keV3Member) error {
		t.Helper()
		if strings.Count(keV3RecordSQL, old) != 1 {
			t.Fatalf("tamper %q does not occur once", old)
		}
		rec := keV3Rec(members, waive)
		var total int64
		for _, m := range rec.Members {
			total += m.Size
		}
		return pgx.BeginTxFunc(ctx, conn, pgx.TxOptions{}, func(tx pgx.Tx) error {
			_, err := tx.Exec(ctx, strings.Replace(keV3RecordSQL, old, new, 1),
				keV3RecordArgs(rec, int64(len(rec.Members)), total, keV3MembersSHA(rec.Members))...)
			return err
		})
	}
	unit := func(ordinal int) (id int64) {
		t.Helper()
		ok("unit", conn.QueryRow(ctx, `SELECT id FROM nas_cleanup_day_units WHERE ordinal=$1`, ordinal).Scan(&id))
		return id
	}

	// Without the class, and with it for a unit that does not pass, the day-unit reason refuses the record.
	wantErr("no class", keV3Record(ctx, conn, []keV3Member{a}, nil), "may not enter V3 custody: day_unit")
	wantErr("unit not deleted", keV3Record(ctx, conn, []keV3Member{nas}, waive), "may not enter V3 custody: day_unit")

	// The statement may write only the waivers it seals, each the live evidence of its own key's unit.
	wantErr("unexpected waiver", tampered("(SELECT count(*) FROM ev),", "0,", a), "differ from its sealed")
	wantErr("wrong hash", tampered("string_agg(line, ''", "string_agg(line || 'x', ''", a), "differ from its sealed")
	// A waiver that is not its unit's live evidence waives nothing, so the admission refuses the key.
	wantErr("wrong kind", tampered("ev.attempt, ev.kind, ev.evidence_sha256, ke_v3_class_ruling",
		"ev.attempt, 'legacy_names_terminal', ev.evidence_sha256, ke_v3_class_ruling", a), "may not enter V3 custody: day_unit")
	wantErr("wrong evidence", tampered("ev.kind, ev.evidence_sha256, ke_v3_class_ruling", "ev.kind, repeat('0', 64), ke_v3_class_ruling", a),
		"may not enter V3 custody: day_unit")
	wantErr("swapped custody", tampered("JOIN c ON c.object_key = ev.k", "JOIN c ON c.object_key <> ev.k", a, b),
		"may not enter V3 custody: day_unit")
	// An extra waiver of another key's unit, beside each key's own, is refused at birth.
	wantErr("another key's unit", tampered("JOIN c ON c.object_key = ev.k", "JOIN c ON true", a, b),
		"is not live evidence of its class")

	// A passing unit is waived in the record's own statement: the key enters custody and may leave.
	ok("record a", keV3Record(ctx, conn, []keV3Member{a}, waive))
	var kind, ruling string
	var sealed int64
	ok("waiver", conn.QueryRow(ctx, `SELECT w.kind::text, w.ruling_sha256, x.waivers FROM ke_v3_waivers w JOIN ke_v3_custody c
 ON c.id=w.custody_id JOIN ke_v3_receipts x ON x.id=c.receipt_id WHERE c.object_key=$1 AND w.source_id=$2`, a.key, unit(10)).Scan(&kind, &ruling, &sealed))
	if kind != "exact_partition" || !strings.HasPrefix(ruling, "55a639a0") || sealed != 1 || refusal(a.key) != "" {
		t.Fatalf("waiver %s %s %d, refusal %q", kind, ruling, sealed, refusal(a.key))
	}
	// Waivers are append-only.
	_, err := conn.Exec(ctx, `UPDATE ke_v3_waivers SET kind='legacy_names_terminal'`)
	wantErr("update", err, "append-only")
	_, err = conn.Exec(ctx, `DELETE FROM ke_v3_waivers`)
	wantErr("delete", err, "append-only")

	// A unit that moves stops waiving, and waives again only once it is exactly what was sealed.
	exec(`UPDATE nas_cleanup_day_units SET names='[{"name":"a.mp4","size_bytes":10},{"name":"other.mp4","size_bytes":20},{"name":"z","size_bytes":0}]' WHERE ordinal=10`)
	if why := refusal(a.key); why != "day_unit" {
		t.Fatalf("moved unit: refusal %q", why)
	}
	exec(`UPDATE nas_cleanup_day_units SET names='[{"name":"a.mp4","size_bytes":10},{"name":"other.mp4","size_bytes":20}]' WHERE ordinal=10`)
	if why := refusal(a.key); why != "" {
		t.Fatalf("restored unit: refusal %q", why)
	}
	// A key attempt (and the FK locks it takes on custody) leaves the waiver waiving.
	ok("attempt", keV3TestAttempts(ctx, conn, []string{a.key}, "run-waived"))
	if why := refusal(a.key); why != "" {
		t.Fatalf("after attempt: refusal %q", why)
	}

	// A day re-enrolled after record adds a unit no waiver covers: the key refuses, and no later waiver can cover it.
	keV3AddUnit(exec, 13, func() keV3Unit { u := keV3BaseUnit("S7/October/01", "a.mp4"); u.plan = 3; return u }())
	if why := refusal(a.key); why != "day_unit" {
		t.Fatalf("re-enrolled day: refusal %q", why)
	}
	late := `INSERT INTO ke_v3_waivers(custody_id,class,reason,source_id,attempt,kind,evidence_sha256,ruling_sha256)
 SELECT c.id,'nas_terminal','day_unit',e.unit_id,1,e.kind,e.evidence_sha256,ke_v3_class_ruling('nas_terminal', e.kind) FROM ke_v3_custody c,
 ke_v3_nas_terminal_evidence(ARRAY[c.object_key],ARRAY[c.stream_id],ARRAY[c.first_day],ARRAY[c.last_day],ARRAY[c.size_bytes]) e
 WHERE c.object_key=$1 AND e.unit_id=$2 AND e.cause IS NULL`
	_, err = conn.Exec(ctx, late, a.key, unit(13))
	wantErr("later transaction", err, "was not recorded in the statement")
	err = pgx.BeginTxFunc(ctx, conn, pgx.TxOptions{}, func(tx pgx.Tx) error {
		sp, err := tx.Begin(ctx)
		if err != nil {
			return err
		}
		_, err = sp.Exec(ctx, late, a.key, unit(13))
		return err
	})
	wantErr("savepoint", err, "was not recorded in the statement")
	// A later statement of the record's own transaction cannot add a waiver to the custody it just wrote.
	err = pgx.BeginTxFunc(ctx, conn, pgx.TxOptions{}, func(tx pgx.Tx) error {
		if err := keV3RecordIn(ctx, tx, []keV3Member{c}, waive); err != nil {
			return err
		}
		if _, err := tx.Exec(ctx, `SELECT pg_advisory_xact_lock(hashtext('nas_cleanup_day_lane'),13)`); err != nil {
			return err
		}
		if _, err := tx.Exec(ctx, `INSERT INTO nas_cleanup_day_units(plan_id,ordinal,stream_id,relative_dir,local_date,files,bytes,
 state,attempt,permit_token_sha256,names,permit_entries,receipts) SELECT 3,14,stream_id,relative_dir,local_date,files,bytes,
 state,attempt,permit_token_sha256,names,permit_entries,receipts FROM nas_cleanup_day_units WHERE ordinal=12`); err != nil {
			return err
		}
		var u int64
		if err := tx.QueryRow(ctx, `SELECT id FROM nas_cleanup_day_units WHERE ordinal=14`).Scan(&u); err != nil {
			return err
		}
		_, err := tx.Exec(ctx, late, c.key, u)
		return err
	})
	if err == nil || !strings.Contains(err.Error(), "was not recorded in the statement") {
		t.Fatalf("later statement: %v", err)
	}
	exec(`DELETE FROM nas_cleanup_day_units WHERE ordinal=13`)
	if why := refusal(a.key); why != "" {
		t.Fatalf("withdrawn unit: refusal %q", why)
	}

	// Checking the seal early, then moving the unit in the same transaction, commits; the key then refuses live.
	ok("set constraints", pgx.BeginTxFunc(ctx, conn, pgx.TxOptions{}, func(tx pgx.Tx) error {
		if err := keV3RecordIn(ctx, tx, []keV3Member{b}, waive); err != nil {
			return err
		}
		for _, q := range []string{`SET CONSTRAINTS ke_v3_receipt_seal IMMEDIATE`,
			`SELECT pg_advisory_xact_lock(hashtext('nas_cleanup_day_lane'),13)`,
			`UPDATE nas_cleanup_day_units SET dropped_names=1 WHERE ordinal=11`} {
			if _, err := tx.Exec(ctx, q); err != nil {
				return err
			}
		}
		return nil
	}))
	if why := refusal(b.key); why != "day_unit" {
		t.Fatalf("moved after early seal check: refusal %q", why)
	}

	// Without the early check, the commit re-judges every waived key: a unit moved after the statement refuses.
	err = pgx.BeginTxFunc(ctx, conn, pgx.TxOptions{}, func(tx pgx.Tx) error {
		if err := keV3RecordIn(ctx, tx, []keV3Member{c}, waive); err != nil {
			return err
		}
		for _, q := range []string{`SELECT pg_advisory_xact_lock(hashtext('nas_cleanup_day_lane'),13)`,
			`UPDATE nas_cleanup_day_units SET dropped_names=1 WHERE ordinal=12`} {
			if _, err := tx.Exec(ctx, q); err != nil {
				return err
			}
		}
		return nil
	})
	wantErr("moved before commit", err, "may not enter V3 custody: day_unit")

	// W4: a receipt with waivers takes the wire's locks at commit and never waits for them.
	held := func(name, lock, want string) {
		t.Helper()
		_, err := peer.Exec(ctx, "SELECT "+lock)
		ok(name+" lock", err)
		wantErr(name, keV3Record(ctx, conn, []keV3Member{c}, waive), want)
		_, err = peer.Exec(ctx, "SELECT pg_advisory_unlock_all()")
		ok(name+" unlock", err)
	}
	held("key lock", "pg_advisory_lock(nas_stitch_r2_hold_lock('stoarama','"+c.key+"'))", "is busy")
	held("day lane", "pg_advisory_lock(hashtext('nas_cleanup_day_lane'),13)", "is busy")
	held("loader", "pg_advisory_lock(7343226011280)", "is busy")
	held("writer transition", "pg_advisory_lock(7343226011187)", "writer transition in flight")
	held("admission", "pg_advisory_lock(7343226011101)", "admission in flight")
	rowHeld := func(name, q string) {
		t.Helper()
		tx, err := peer.Begin(ctx)
		ok(name+" begin", err)
		_, err = tx.Exec(ctx, q)
		ok(name+" lock", err)
		err = keV3Record(ctx, conn, []keV3Member{c}, waive)
		var pg *pgconn.PgError
		if !errors.As(err, &pg) || pg.Code != "55P03" {
			t.Fatalf("%s: want 55P03, got %v", name, err)
		}
		ok(name+" rollback", tx.Rollback(ctx))
	}
	rowHeld("epoch", "SELECT 1 FROM r2_inverse_ke_epoch FOR UPDATE")
	rowHeld("pin", "SELECT 1 FROM gss_public_generation_pin FOR UPDATE")
	exec(`DELETE FROM r2_retirement_writer_fences`)
	wantErr("no fence", keV3Record(ctx, conn, []keV3Member{c}, waive), "fence missing or writers not drained")
	exec(`INSERT INTO r2_retirement_writer_fences(bucket,endpoint_sha256,activated_at,drain_not_before)
 VALUES('stoarama',$1,now()-interval '9 days',now()-interval '2 days')`, strings.Repeat("e", 64))
	// The commit re-runs the survivor guard on what is live then: a reservation landing after the statement refuses.
	exec("ALTER TABLE storage_survivor_reservations DISABLE TRIGGER ALL") // its window triggers need the real keep-20 view
	err = pgx.BeginTxFunc(ctx, conn, pgx.TxOptions{}, func(tx pgx.Tx) error {
		if err := keV3RecordIn(ctx, tx, []keV3Member{c}, waive); err != nil {
			return err
		}
		exec(`INSERT INTO storage_survivor_reservations(store,bucket,endpoint_sha256,location,source_kind,source_id,size_bytes,sha256,etag,manifest_sha256)
 VALUES('r2','stoarama',$1,$2,'collated',1,1,$1,'e',$1)`, strings.Repeat("e", 64), c.key)
		return nil
	})
	wantErr("survivor guard", err, "active R2 survivor protection")
	exec(`DELETE FROM storage_survivor_reservations`)
	// A receipt that seals no waiver takes none of them: phase 1 records with the lane busy.
	_, err = peer.Exec(ctx, "SELECT pg_advisory_lock(hashtext('nas_cleanup_day_lane'),13)")
	ok("lane", err)
	ok("phase 1 under a busy lane", keV3Record(ctx, conn, []keV3Member{eve}, nil))
	_, err = peer.Exec(ctx, "SELECT pg_advisory_unlock_all()")
	ok("unlock", err)
	// The holder's own session-level lock does not stand in for the transaction lock: the check takes the xact lock
	// too, and it holds to commit after the session lock is released.
	keyLock := "nas_stitch_r2_hold_lock('stoarama','" + c.key + "')"
	_, err = conn.Exec(ctx, "SELECT pg_advisory_lock("+keyLock+")")
	ok("own session lock", err)
	ok("own session", pgx.BeginTxFunc(ctx, conn, pgx.TxOptions{}, func(tx pgx.Tx) error {
		if err := keV3RecordIn(ctx, tx, []keV3Member{c}, waive); err != nil {
			return err
		}
		var free bool
		for _, q := range []string{`SET CONSTRAINTS ke_v3_receipt_seal IMMEDIATE`, "SELECT pg_advisory_unlock(" + keyLock + ")"} {
			if _, err := tx.Exec(ctx, q); err != nil {
				return err
			}
		}
		if err := peer.QueryRow(ctx, "SELECT pg_try_advisory_lock("+keyLock+")").Scan(&free); err != nil || free {
			t.Fatalf("the key lock was free before commit (%v)", err)
		}
		return nil
	}))
	var free bool
	if err := peer.QueryRow(ctx, "SELECT pg_try_advisory_lock("+keyLock+")").Scan(&free); err != nil || !free {
		t.Fatalf("the key lock was still held after commit (%v)", err)
	}
	if why := refusal(c.key); why != "" {
		t.Fatalf("c: refusal %q", why)
	}
}

// TestKEV3RecordSupersedePostgres: ke-v3-record --supersede nas_terminal reports each day unit's evidence from the
// same SQL judge, admits exactly the keys whose every unit passes, and records their waivers in the record's one
// statement; without the class, or for a unit that does not pass, the day-unit reason refuses.
func TestKEV3RecordSupersedePostgres(t *testing.T) {
	ctx, cfg, exec := keV3Schema(t)
	reg, pinned := keV3RecordRegistry(t, ctx, cfg, exec)
	exec(`INSERT INTO recording_clips(recording_id,storage_destination_id,endpoint,bucket,object_key,size_bytes,fire_at,
 clip_start_at,clip_end_at,display_path) VALUES (70,1,'e','stoarama','managed/k/c.mp4',10,'2026-10-04T14:00:00Z',
 '2026-10-04T14:00:00Z','2026-10-04T14:01:00Z','S7/October/04/c.mp4')`)
	keV3AddUnit(exec, 10, keV3BaseUnit("S7/October/01", "a.mp4"))
	legacy := keV3BaseUnit("S7/October/04", "c.mp4")
	legacy.day = "2026-10-04"
	keV3Legacy(&legacy)
	keV3AddUnit(exec, 12, legacy)
	conn, err := pgx.ConnectConfig(ctx, cfg)
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close(context.Background())
	unit := func(ordinal int) (id int64) {
		t.Helper()
		if err := conn.QueryRow(ctx, `SELECT id FROM nas_cleanup_day_units WHERE ordinal=$1`, ordinal).Scan(&id); err != nil {
			t.Fatal(err)
		}
		return id
	}
	e := strings.Repeat("a", 32)
	rows := [][3]string{{"managed/k/a.mp4", "10", e}, {"managed/k/c.mp4", "10", e}, {"managed/k/eve.mp4", "10", e},
		{"managed/k/nas.mp4", "10", e}}
	d := t.TempDir()
	_, args := keV3RecordInputs(t, d, rows, `{"key":"x/other","source":"served"}`)
	report := func(out, name string) string { t.Helper(); return mustRead(t, filepath.Join(d, out, name)) }
	// waived reads waived.tsv's nas_terminal day-unit rows as key, size, unit and kind (the evidence test pins the hashes).
	waived := func(out string) string {
		t.Helper()
		var b strings.Builder
		for _, l := range strings.SplitAfter(report(out, "waived.tsv"), "\n") {
			if f := strings.Split(strings.TrimSuffix(l, "\n"), "\t"); len(f) == 8 && f[2] == "nas_terminal" && f[3] == "day_unit" &&
				f[5] == "1" && len(f[7]) == 64 {
				fmt.Fprintf(&b, "%s\n", strings.Join([]string{f[0], f[1], f[4], f[6]}, "\t"))
			}
		}
		return b.String()
	}
	held := fmt.Sprintf("managed/k/nas.mp4\t10\t%d\tnot_deleted\n", unit(1))

	if err := runKEV3Record(ctx, args("plain")); err != nil {
		t.Fatal(err)
	}
	if got := report("plain", "refused.tsv"); got != "managed/k/a.mp4\t10\tday_unit\nmanaged/k/c.mp4\t10\tday_unit\nmanaged/k/nas.mp4\t10\tday_unit\n" ||
		report("plain", "eligible.tsv") != "managed/k/eve.mp4\t10\t"+e+"\n" || waived("plain") != "" || report("plain", "held.tsv") != held {
		t.Fatalf("plain record: refused %q eligible %q waived %q held %q", got, report("plain", "eligible.tsv"), waived("plain"), report("plain", "held.tsv"))
	}
	if err := runKEV3Record(ctx, args("bad", "--supersede", "nas")); err == nil || !strings.Contains(err.Error(), "classes are") {
		t.Fatalf("unknown class: %v", err)
	}
	if err := runKEV3Record(ctx, args("dry", "--supersede", "nas_terminal")); err != nil {
		t.Fatal(err)
	}
	wantWaived := fmt.Sprintf("managed/k/a.mp4\t10\t%d\texact_partition\nmanaged/k/c.mp4\t10\t%d\tlegacy_names_terminal\n", unit(10), unit(12))
	if got := report("dry", "refused.tsv"); got != "managed/k/nas.mp4\t10\tday_unit\n" || waived("dry") != wantWaived ||
		report("dry", "held.tsv") != held || report("dry", "eligible.tsv") != "managed/k/a.mp4\t10\t"+e+"\nmanaged/k/c.mp4\t10\t"+e+"\nmanaged/k/eve.mp4\t10\t"+e+"\n" {
		t.Fatalf("supersede dry run: refused %q waived %q held %q", got, waived("dry"), report("dry", "held.tsv"))
	}
	var summary struct {
		Keys  map[string]int   `json:"waived_keys"`
		Bytes map[string]int64 `json:"waived_bytes"`
	}
	if err := json.Unmarshal([]byte(report("dry", "summary.json")), &summary); err != nil || summary.Keys["nas_terminal"] != 2 ||
		summary.Bytes["nas_terminal"] != 20 {
		t.Fatalf("summary %+v %v", summary, err)
	}
	var n int
	if err := conn.QueryRow(ctx, `SELECT count(*) FROM ke_v3_custody`).Scan(&n); err != nil || n != 0 {
		t.Fatalf("dry run recorded %d (%v)", n, err)
	}
	keV3Freeze(t, exec, reg, pinned)
	evidence := sha256Hex([]byte(report("dry", "waived.tsv") + report("dry", "transfers.tsv")))
	// Evidence that moved after the reviewed dry run, with the same keys, classes and counts, refuses before any write.
	err = runKEV3Record(ctx, args("stale", "--supersede", "nas_terminal", "--apply", "--expect-eligible-sha256",
		sha256Hex([]byte(report("dry", "eligible.tsv"))), "--expect-evidence-sha256", sha256Hex([]byte(report("dry", "waived.tsv")+"x"))))
	if err == nil || !strings.Contains(err.Error(), "is not the reviewed "+sha256Hex([]byte(report("dry", "waived.tsv")+"x"))) {
		t.Fatalf("stale evidence: %v", err)
	}
	// Evidence that moves under the record locks, while every key stays eligible, refuses the whole record.
	keV3RecordLockedTest = func(ctx context.Context, tx pgx.Tx) error {
		_, err := tx.Exec(ctx, `UPDATE nas_cleanup_day_units SET permit_token_sha256=repeat('8',64) WHERE ordinal=12`)
		return err
	}
	err = runKEV3Record(ctx, args("moved", "--supersede", "nas_terminal", "--apply", "--expect-eligible-sha256", sha256Hex([]byte(report("dry", "eligible.tsv"))), "--expect-evidence-sha256", evidence))
	keV3RecordLockedTest = nil
	if err == nil || !strings.Contains(err.Error(), "waiver evidence moved under the record locks") {
		t.Fatalf("moved evidence: %v", err)
	}
	if err := conn.QueryRow(ctx, `SELECT count(*) FROM ke_v3_custody`).Scan(&n); err != nil || n != 0 {
		t.Fatalf("moved evidence recorded %d (%v)", n, err)
	}
	// The statement re-judges the candidates: a waiver it commits with other evidence than the reviewed waived.tsv, at
	// the same keys, classes and count, refuses before commit (review5-codex 3).
	keV3RecordInsertedTest = func(ctx context.Context, tx pgx.Tx) error {
		_, err := tx.Exec(ctx, `ALTER TABLE ke_v3_waivers DISABLE TRIGGER ke_v3_waivers_rows;
 UPDATE ke_v3_waivers SET evidence_sha256 = repeat('0', 64) WHERE id = (SELECT max(id) FROM ke_v3_waivers);
 ALTER TABLE ke_v3_waivers ENABLE ALWAYS TRIGGER ke_v3_waivers_rows`)
		return err
	}
	err = runKEV3Record(ctx, args("swapped", "--supersede", "nas_terminal", "--apply", "--expect-eligible-sha256",
		sha256Hex([]byte(report("dry", "eligible.tsv"))), "--expect-evidence-sha256", evidence))
	keV3RecordInsertedTest = nil
	if err == nil || !strings.Contains(err.Error(), "committed waivers are not the reviewed waived.tsv") {
		t.Fatalf("other committed evidence: %v", err)
	}
	if err := conn.QueryRow(ctx, `SELECT count(*) FROM ke_v3_custody`).Scan(&n); err != nil || n != 0 {
		t.Fatalf("other committed evidence recorded %d (%v)", n, err)
	}
	if err := runKEV3Record(ctx, args("apply", "--supersede", "nas_terminal", "--apply", "--expect-eligible-sha256", sha256Hex([]byte(report("dry", "eligible.tsv"))), "--expect-evidence-sha256", evidence)); err != nil {
		t.Fatal(err)
	}
	var sealed struct {
		N   int64  `json:"sealed_waivers"`
		SHA string `json:"sealed_waivers_sha256"`
	}
	var sha string
	if err := conn.QueryRow(ctx, `SELECT waivers_sha256 FROM ke_v3_receipts`).Scan(&sha); err != nil ||
		json.Unmarshal([]byte(report("apply", "summary.json")), &sealed) != nil || sealed.N != 2 || sealed.SHA != sha {
		t.Fatalf("sealed report %+v, receipt %s (%v)", sealed, sha, err)
	}
	var got string
	if err := conn.QueryRow(ctx, `SELECT string_agg(c.object_key || ' ' || w.source_id || ' ' || w.kind || ' ' || x.waivers, ',' ORDER BY c.object_key)
 FROM ke_v3_waivers w JOIN ke_v3_custody c ON c.id=w.custody_id JOIN ke_v3_receipts x ON x.id=c.receipt_id`).Scan(&got); err != nil ||
		got != fmt.Sprintf("managed/k/a.mp4 %d exact_partition 2,managed/k/c.mp4 %d legacy_names_terminal 2", unit(10), unit(12)) {
		t.Fatalf("recorded waivers %q %v", got, err)
	}
	if got := report("apply", "custody-exclude.txt"); got != "managed/k/a.mp4\nmanaged/k/c.mp4\nmanaged/k/eve.mp4\n" {
		t.Fatalf("custody %q", got)
	}
	if err := conn.QueryRow(ctx, `SELECT count(*) FROM ke_v3_custody c, ke_v3_refusals(ARRAY[c.object_key], ARRAY[c.stream_id],
 ARRAY[c.first_day], ARRAY[c.last_day]) x WHERE x.why IS NOT NULL`).Scan(&n); err != nil || n != 0 {
		t.Fatalf("%d recorded keys refuse (%v)", n, err)
	}
}
