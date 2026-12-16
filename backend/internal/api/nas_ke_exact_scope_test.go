package api

import (
	"bytes"
	"context"
	"strings"
	"testing"

	"github.com/jackc/pgx/v5"
)

// The production insert guard is bound to the owner's real 54,729-row digest,
// not a configurable test digest. Prove it refuses the fixture, then seed only
// the isolated test schema to exercise the exact runtime predicates.
func TestNASKEExactSourceScopeKeepsEveryOtherGate(t *testing.T) {
	f := dayKEReady(t)
	ctx := context.Background()
	f.keClip(t, 11, "100000", 100, 100)
	one := keOutput{id: 1, key: dayKEOutputKey(1), body: bytes.Repeat([]byte{7}, 900), cover: []int64{11}}
	two := keOutput{id: 2, key: dayKEOutputKey(2), body: bytes.Repeat([]byte{8}, 800), cover: []int64{11}}
	one.etag, two.etag = one.computedETag(), two.computedETag()
	f.keCatalogue(t, one, two)
	f.keSurvivors(t, one, two)
	for _, o := range []keOutput{one, two} {
		f.bucket.put(o.key, o.body)
		f.exec(`INSERT INTO delivery_keep_holds(bucket,object_key,etag,size_bytes,recording_id,kind,sha256)
 VALUES('stoarama',$1,$2,$3,31,'collated',$4)`, o.key, o.etag, o.size(), cleanupSHA(o.body))
	}
	f.exec(`INSERT INTO delivery_nas_source_holds(clip_id) VALUES(11) ON CONFLICT DO NOTHING;
 INSERT INTO nas_cleanup_gss_source_holds(clip_id) VALUES(11) ON CONFLICT DO NOTHING`)
	held := func(want bool) {
		t.Helper()
		var base, swap, shared, nonKE, batched bool
		if err := f.pool.QueryRow(ctx, `SELECT nas_cleanup_day_clip_held_base(11,true),
 nas_cleanup_day_swap_clip_held(11,true),delivery_nas_held('raw',11,c.display_path,lower(c.sha256),c.size_bytes),
 nas_cleanup_day_clip_held_base(11,false),
 EXISTS(SELECT 1 FROM nas_cleanup_day_ke_clips_held(ARRAY[11]::bigint[])) FROM recording_clips c WHERE c.id=11`).Scan(&base, &swap, &shared, &nonKE, &batched); err != nil {
			t.Fatal(err)
		}
		if base != want || batched != base || !swap || !shared || !nonKE {
			t.Fatalf("held base=%t batched=%t swap=%t shared=%t nonKE=%t; want base=%t and every other hold unchanged", base, batched, swap, shared, nonKE, want)
		}
	}
	held(true)
	seed := `INSERT INTO nas_cleanup_ke_source_scope
 (clip_id,recording_id,stream_id,local_date,size_bytes,sha256,relative_path,survivor_load_id)
 SELECT id,recording_id,78,date '2026-10-10',size_bytes,lower(sha256),display_path,
 (SELECT max(id) FROM nas_cleanup_ke_survivor_loads) FROM recording_clips WHERE id=11`
	if _, err := f.pool.Exec(ctx, seed); err == nil || !strings.Contains(err.Error(), "one exact approved") {
		t.Fatalf("an unapproved roster was accepted: %v", err)
	}
	// In this disposable schema only, allow the synthetic roster. A real
	// preview never disables this guard; its fixed production digest must pass.
	f.exec(`ALTER TABLE nas_cleanup_ke_source_scope DISABLE TRIGGER nas_cleanup_ke_source_scope_insert`)
	preview, err := f.pool.BeginTx(ctx, pgx.TxOptions{IsoLevel: pgx.RepeatableRead})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := preview.Exec(ctx, seed); err != nil {
		_ = preview.Rollback(ctx)
		t.Fatal(err)
	}
	held(true) // A concurrent live reader still sees the original hold.
	if err := preview.Rollback(ctx); err != nil {
		t.Fatal(err)
	}
	held(true)
	f.exec(seed)
	f.exec(`ALTER TABLE nas_cleanup_ke_source_scope ENABLE ALWAYS TRIGGER nas_cleanup_ke_source_scope_insert`)
	held(false)
	for _, phase := range []string{"admission", "enable", "permit"} {
		entries, _, err := cleanupDayCheck(ctx, f.pool, f.keUnit(11), f.store, cleanupDayGSSProof{Phase: phase, UnitID: 99})
		if err != nil || len(entries) != 1 {
			t.Fatalf("%s: exact scoped day was refused: %v", phase, err)
		}
		var n int
		if err := f.pool.QueryRow(ctx, `SELECT count(*) FROM nas_cleanup_ke_receipts
 WHERE unit_id=99 AND phase=$1 AND clip_id=11 AND verdict='present'`, phase).Scan(&n); err != nil || n != 2 {
			t.Fatalf("%s did not prove both contributors: %d %v", phase, n, err)
		}
	}
	// The preview reads the actual server gates and writes no receipts.
	tx, err := f.pool.Begin(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := NASKEExactScopeDryRun(ctx, tx, f.store); err == nil || !strings.Contains(err.Error(), "completed GSS roster") {
		t.Fatalf("dry-run without completed GSS roster qualified: %v", err)
	}
	_ = tx.Rollback(ctx)
	dayGSSRoster(t, f.exec, 1)
	tx, err = f.pool.Begin(ctx)
	if err != nil {
		t.Fatal(err)
	}
	report, err := NASKEExactScopeDryRun(ctx, tx, f.store)
	// A preview must not delay an emergency maintenance transition. Check
	// the conflicting row lock on another connection before rollback.
	otherTx, lockErr := f.pool.Begin(ctx)
	if lockErr != nil {
		t.Fatal(lockErr)
	}
	var active bool
	lockErr = otherTx.QueryRow(ctx, `SELECT active FROM nas_cleanup_maintenance WHERE singleton FOR UPDATE NOWAIT`).Scan(&active)
	_ = otherTx.Rollback(ctx)
	_ = tx.Rollback(ctx)
	if lockErr != nil {
		t.Fatalf("dry-run locked maintenance: %v", lockErr)
	}
	if err != nil || report.EligibleDays != 1 || report.EligibleClips != 1 || report.EligibleBytes != 100 {
		t.Fatalf("dry-run: %+v %v", report, err)
	}
	var receipts int
	if err := f.pool.QueryRow(ctx, `SELECT count(*) FROM nas_cleanup_ke_receipts WHERE clip_id=11`).Scan(&receipts); err != nil || receipts != 6 {
		t.Fatalf("dry-run wrote a receipt: %d %v", receipts, err)
	}
	for _, broken := range [][]byte{nil, {1}, bytes.Repeat([]byte{9}, len(two.body))} {
		if broken == nil {
			delete(f.bucket.objects, two.key)
		} else {
			f.bucket.put(two.key, broken)
		}
		if _, _, err := cleanupDayCheck(ctx, f.pool, f.keUnit(11), f.store, cleanupDayGSSProof{Phase: "permit", UnitID: 99}); err == nil || !strings.Contains(err.Error(), nasCleanupKECoverBlock) {
			t.Fatalf("missing/changed second contributor qualified: %v", err)
		}
	}
	f.bucket.put(two.key, two.body)
	// A new unscoped, NAS-present clip in the same directory-day is not
	// authorised by the waived hold, whether or not the unit names it.
	f.keClip(t, 12, "110000", 100, 100)
	other := keOutput{id: 3, key: dayKEOutputKey(3), body: bytes.Repeat([]byte{4}, 700), cover: []int64{12}}
	f.keCatalogue(t, other)
	f.keSurvivors(t, one, two, other)
	f.bucket.put(other.key, other.body)
	if _, _, err := cleanupDayCheck(ctx, f.pool, f.keUnit(11), f.store, cleanupDayGSSProof{}); err == nil || !strings.Contains(err.Error(), "outside the approved roster") {
		t.Fatalf("scope admitted extra NAS media: %v", err)
	}
	f.exec(`UPDATE nas_inventory_files SET state='missing' WHERE connection_id=13 AND clip_id=12`)
	held(false)
	// An attributed GSS output is an additional known contributor; a
	// legacy unattributed 0261 row alone (non-KE only) was not waived.
	tx, err = f.pool.Begin(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := tx.Exec(ctx, `INSERT INTO nas_cleanup_gss_source_outputs(generation,object_key,clip_id,size_bytes)
 VALUES('another-generation','joined/unknown',11,600)`); err != nil {
		_ = tx.Rollback(ctx)
		t.Fatal(err)
	}
	var ok bool
	if err := tx.QueryRow(ctx, `SELECT nas_cleanup_ke_source_scope_ok(11)`).Scan(&ok); err != nil || ok {
		_ = tx.Rollback(ctx)
		t.Fatalf("unknown attributed delivery cover waived: %t %v", ok, err)
	}
	_ = tx.Rollback(ctx)
	// A later live keep-window widening must re-hold the same scoped clip.
	tx, err = f.pool.Begin(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := tx.Exec(ctx, `INSERT INTO nas_cleanup_best14_loads(days_sha256,days,streams,generation)
 SELECT repeat('b',64),1,1,generation FROM gss_public_generation_pin;
 INSERT INTO nas_cleanup_best14_days(load_id,stream_id,recording_id,local_date)
 SELECT max(id),78,31,date '2026-10-10' FROM nas_cleanup_best14_loads`); err != nil {
		_ = tx.Rollback(ctx)
		t.Fatal(err)
	}
	if err := tx.QueryRow(ctx, `SELECT nas_cleanup_ke_source_scope_ok(11)`).Scan(&ok); err != nil || ok {
		_ = tx.Rollback(ctx)
		t.Fatalf("scope ignored current keep window: %t %v", ok, err)
	}
	_ = tx.Rollback(ctx)
	// An attribution without an output is also unknown.
	tx, err = f.pool.Begin(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := tx.Exec(ctx, `INSERT INTO nas_cleanup_gss_source_generation_clips(generation,clip_id) VALUES('another-generation',11)`); err != nil {
		t.Fatal(err)
	}
	if err := tx.QueryRow(ctx, `SELECT nas_cleanup_ke_source_scope_ok(11)`).Scan(&ok); err != nil || ok {
		t.Fatalf("unattributed GSS generation waived: %t %v", ok, err)
	}
	_ = tx.Rollback(ctx)
	held(false)
	// A resized NAS inventory row cannot qualify by naming its new size.
	f.exec(`UPDATE nas_inventory_files SET size_bytes=101 WHERE connection_id=13 AND clip_id=11`)
	resized := f.keUnit(11)
	resized.Bytes, resized.Names[0].SizeBytes = 101, 101
	if _, _, err := cleanupDayCheck(ctx, f.pool, resized, f.store, cleanupDayGSSProof{}); err == nil || !strings.Contains(err.Error(), "resized or ambiguous") {
		t.Fatalf("resized scope admitted: %v", err)
	}
	f.exec(`UPDATE nas_inventory_files SET size_bytes=100 WHERE connection_id=13 AND clip_id=11`)
	// Direct raw content/path holds remain hard vetoes.
	tx, err = f.pool.Begin(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := tx.Exec(ctx, `INSERT INTO delivery_keep_holds(bucket,object_key,etag,size_bytes,kind,relative_path)
 SELECT 'fixture','raw-direct','etag',size_bytes,'media',display_path FROM recording_clips WHERE id=11`); err != nil {
		t.Fatal(err)
	}
	if err := tx.QueryRow(ctx, `SELECT nas_cleanup_day_clip_held_base(11,true)`).Scan(&ok); err != nil || !ok {
		t.Fatalf("direct hold waived: %t %v", ok, err)
	}
	_ = tx.Rollback(ctx)
	held(false)
	// The base predicate was read before the contributor arrived; the
	// cover-statement must independently refuse the new unmatched identity.
	newCover := keOutput{id: 4, key: dayKEOutputKey(4), body: bytes.Repeat([]byte{5}, 600), cover: []int64{11}}
	f.keCatalogue(t, newCover)
	f.exec(`INSERT INTO delivery_keep_holds(bucket,object_key,etag,size_bytes,recording_id,kind,sha256)
 VALUES('stoarama',$1,'etag',$2,31,'collated',$3)`, newCover.key, newCover.size(), cleanupSHA(newCover.body))
	sources, err := cleanupDayKESources(ctx, f.pool, []int64{11}, cleanupDayKEProof{})
	if err != nil || len(sources[11]) != 0 {
		t.Fatalf("new contributor escaped same-statement check: %+v %v", sources, err)
	}
	held(true)
	// Even a later load containing the new contributor is outside the
	// independently reviewed scoped cover identities.
	f.keSurvivors(t, one, two, newCover, other)
	f.bucket.put(newCover.key, newCover.body)
	held(true)
	// A later load cannot silently narrow the required contributor set.
	f.keSurvivors(t, one, other)
	held(true)
	for _, sql := range []string{
		`UPDATE nas_cleanup_ke_source_scope SET size_bytes=size_bytes+1`,
		`DELETE FROM nas_cleanup_ke_source_scope`,
		`TRUNCATE nas_cleanup_ke_source_scope`,
	} {
		tx, err := f.pool.Begin(ctx)
		if err != nil {
			t.Fatal(err)
		}
		if _, err := tx.Exec(ctx, `SET LOCAL session_replication_role=replica`); err != nil {
			_ = tx.Rollback(ctx)
			t.Fatal(err)
		}
		_, err = tx.Exec(ctx, sql)
		_ = tx.Rollback(ctx)
		if err == nil {
			t.Fatalf("immutable scope allowed %s", sql)
		}
	}
}
