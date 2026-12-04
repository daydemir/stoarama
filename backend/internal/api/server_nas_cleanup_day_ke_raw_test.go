package api

import (
	"context"
	"crypto/md5"
	"encoding/hex"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/daydemir/stoarama/backend/internal/r2"
)

func TestNASCleanupDayKERawPermanentExactSurvivor(t *testing.T) {
	f := dayKEReady(t)
	ctx := context.Background()
	srv := httptest.NewServer(f.bucket)
	defer srv.Close()
	store, err := r2.New(ctx, r2.Config{AccessKey: "key", SecretKey: "secret", Region: "auto", Bucket: "stoarama", Endpoint: srv.URL})
	if err != nil {
		t.Fatal(err)
	}
	body := make([]byte, 100)
	h := md5.Sum(body)
	etag := hex.EncodeToString(h[:])
	const key = "managed/ke/raw-1.mp4"
	f.names[11] = "100000"
	p := f.dir + "/" + dayKESeoul(dayDate(f.day), f.names[11])
	f.exec(`INSERT INTO recording_clips(id,recording_id,storage_destination_id,endpoint,bucket,object_key,size_bytes,etag,sha256,
 fire_at,clip_start_at,clip_end_at,display_path) VALUES(11,31,1,$1,'stoarama',$2,100,$3,$4,'2026-10-10T01:00:00Z','2026-10-10T01:00:00Z','2026-10-10T01:01:00Z',$5)`, srv.URL, key, etag, cleanupSHA(body), p)
	f.exec(`INSERT INTO nas_inventory_files(connection_id,clip_id,recording_id,relative_path,size_bytes,sha256,state,client_updated_at)
 VALUES(13,11,31,$1,100,$2,'present',now())`, p, cleanupSHA(body))
	f.bucket.put(key, body)
	out := keOutput{id: 1, key: dayKEOutputKey(1), body: make([]byte, 900), cover: []int64{11}, etag: strings.Repeat("a", 32)}
	f.keCatalogue(t, out)
	f.keClip(t, 12, "110000", 100, 100)
	f.exec(`UPDATE nas_inventory_files SET state='missing' WHERE clip_id=12`)
	// No authorized raw record and no stitched cover: the old refusal stays.
	if held, _, err := cleanupDayKEHeld(ctx, f.pool, store, []int64{11}, cleanupDayKEProof{}); err != nil || len(held) != 1 {
		t.Fatalf("unapproved raw released: %v %v", held, err)
	}
	f.exec(`INSERT INTO r2_retirement_writer_fences(bucket,endpoint_sha256) VALUES('stoarama',$1)`, store.EndpointSHA256())
	f.exec(`ALTER TABLE r2_retirement_writer_fences DISABLE TRIGGER r2_writer_fence_transition;
 UPDATE r2_retirement_writer_fences SET drain_not_before=now()-interval '1 day';
 ALTER TABLE r2_retirement_writer_fences ENABLE TRIGGER r2_writer_fence_transition`)
	const reserve = `INSERT INTO storage_survivor_reservations(store,bucket,endpoint_sha256,location,source_kind,source_id,size_bytes,sha256,etag,manifest_sha256,
 nas_ke_raw,nas_ke_recording_id,nas_ke_stream_id,nas_ke_relative_path,nas_ke_local_date,nas_ke_k_sha256)
 VALUES('r2','stoarama',$1,$2,'raw',11,100,$3,$4,repeat('a',64),true,31,78,$5,'2026-10-10',repeat('b',64))`
	args := []any{store.EndpointSHA256(), key, cleanupSHA(body), etag, p}
	if _, err = f.pool.Exec(ctx, reserve, args...); err == nil {
		t.Fatal("name+size only NAS admitted")
	}
	f.exec(`UPDATE nas_inventory_files SET verified_at=now()-interval '1 minute' WHERE clip_id=11`)
	// Hold the same writer-transition lock that a wire writer holds.
	wire, err := f.pool.Begin(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer wire.Rollback(ctx)
	if _, err = wire.Exec(ctx, `SELECT pg_advisory_xact_lock_shared(7343226011187)`); err != nil {
		t.Fatal(err)
	}
	if _, err = f.pool.Exec(ctx, reserve, args...); err == nil || !strings.Contains(err.Error(), "admission is busy") {
		t.Fatalf("concurrent wire admitted reservation: %v", err)
	}
	if err = wire.Rollback(ctx); err != nil {
		t.Fatal(err)
	}
	if _, err = f.pool.Exec(ctx, reserve, args...); err != nil {
		t.Fatal(err)
	}
	proof := cleanupDayKEProof{Phase: "permit", UnitID: 99, LocalDate: f.day, Attempt: 1}
	if held, _, err := cleanupDayKEHeld(ctx, f.pool, store, []int64{11}, proof); err != nil || len(held) != 0 {
		t.Fatalf("exact approved raw refused: %v %v", held, err)
	}
	var kind, gotKey, gotETag string
	var id int64
	if err = f.pool.QueryRow(ctx, `SELECT evidence_kind,raw_reservation_id,object_key,head_etag FROM nas_cleanup_ke_receipts WHERE clip_id=11 ORDER BY id DESC LIMIT 1`).Scan(&kind, &id, &gotKey, &gotETag); err != nil || kind != "raw" || id <= 0 || gotKey != key || gotETag != etag {
		t.Fatalf("typed receipt: %s %d %s %s %v", kind, id, gotKey, gotETag, err)
	}
	// 0319 is a stitched-only, exact contributor waiver. Even an earlier
	// valid permanent raw reservation must not qualify a scoped clip when
	// its stitched coverage is subsequently absent. Seed an intentionally
	// invalid scoped fixture only in this rolled-back test transaction.
	scoped, err := f.pool.Begin(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer scoped.Rollback(ctx)
	if _, err = scoped.Exec(ctx, `INSERT INTO delivery_nas_source_holds(clip_id) VALUES(11) ON CONFLICT DO NOTHING;
 INSERT INTO nas_cleanup_ke_survivor_loads(survivors_sha256,outputs,clips,covers) VALUES(repeat('a',64),1,1,1);
 ALTER TABLE nas_cleanup_ke_source_scope DISABLE TRIGGER nas_cleanup_ke_source_scope_insert;
 INSERT INTO nas_cleanup_ke_source_scope(clip_id,recording_id,stream_id,local_date,size_bytes,sha256,relative_path,survivor_load_id)
 SELECT id,recording_id,78,date '2026-10-10',size_bytes,lower(sha256),display_path,
 (SELECT max(id) FROM nas_cleanup_ke_survivor_loads) FROM recording_clips WHERE id=11;
 ALTER TABLE nas_cleanup_ke_source_scope ENABLE ALWAYS TRIGGER nas_cleanup_ke_source_scope_insert`); err != nil {
		t.Fatal(err)
	}
	if sources, err := cleanupDayKESources(ctx, scoped, []int64{11}, cleanupDayKEProof{}); err != nil || len(sources[11]) != 0 {
		t.Fatalf("invalid scoped stitched proof substituted a raw reservation: %v %v", sources, err)
	}
	if err := scoped.Rollback(ctx); err != nil {
		t.Fatal(err)
	}
	// The real ordinary day check accepts the exact raw only while every
	// NAS-present name is covered. A newly present uncatalogued-by-survivor
	// sibling keeps the entire day even if the requested names omit it.
	if entries, _, err := cleanupDayCheck(ctx, f.pool, f.keUnit(11), store, cleanupDayGSSProof{}); err != nil || len(entries) != 1 {
		t.Fatalf("approved ordinary day refused: %v %v", entries, err)
	}
	f.exec(`UPDATE nas_inventory_files SET state='present' WHERE clip_id=12`)
	if _, _, err := cleanupDayCheck(ctx, f.pool, f.keUnit(11), store, cleanupDayGSSProof{}); err == nil {
		t.Fatal("partial whole-day cover accepted")
	}
	f.exec(`UPDATE nas_inventory_files SET state='missing' WHERE clip_id=12`)
	f.exec(`UPDATE nas_inventory_files SET sha256=repeat('f',64) WHERE clip_id=11`)
	if held, _, err := cleanupDayKEHeld(ctx, f.pool, store, []int64{11}, cleanupDayKEProof{}); err != nil || len(held) != 1 {
		t.Fatalf("changed NAS SHA released: %v %v", held, err)
	}
	f.exec(`UPDATE nas_inventory_files SET sha256=$1 WHERE clip_id=11`, cleanupSHA(body))
	f.exec(`UPDATE nas_inventory_files SET verified_at=now()-interval '25 hours' WHERE clip_id=11`)
	if held, _, err := cleanupDayKEHeld(ctx, f.pool, store, []int64{11}, cleanupDayKEProof{}); err != nil || len(held) != 1 {
		t.Fatalf("stale NAS SHA released: %v %v", held, err)
	}
	f.exec(`UPDATE nas_inventory_files SET verified_at=now()-interval '1 minute' WHERE clip_id=11`)
	for _, p := range []cleanupDayKEProof{{StitchedOnly: true}, {LocalDate: "2026-10-11"}} {
		if held, _, err := cleanupDayKEHeld(ctx, f.pool, store, []int64{11}, p); err != nil || len(held) != 1 {
			t.Fatalf("swap or different day widened: %v %v", held, err)
		}
	}
	// The same live HEAD proof at every permit: size, provider ETag, 404,
	// redirect and non-200 success statuses all hold; no fallback.
	for _, c := range []struct {
		status int
		etag   string
		data   []byte
	}{
		{http.StatusNotFound, "", body}, {http.StatusTemporaryRedirect, "", body}, {http.StatusPartialContent, "", body},
		{0, strings.Repeat("a", 32), body}, {0, etag + "-2", body}, {0, etag, make([]byte, 99)},
	} {
		f.bucket.put(key, c.data)
		f.bucket.mu.Lock()
		f.bucket.headStatus = c.status
		f.bucket.etags = map[string]string{key: c.etag}
		f.bucket.mu.Unlock()
		if held, _, err := cleanupDayKEHeld(ctx, f.pool, store, []int64{11}, proof); err != nil || len(held) != 1 {
			t.Fatalf("wrong live raw identity released: %+v %v %v", c, held, err)
		}
	}
	f.bucket.mu.Lock()
	f.bucket.headStatus = 0
	f.bucket.etags = nil
	f.bucket.mu.Unlock()
	f.bucket.put(key, body)
	// A newest stitched cover takes precedence even if that stitched HEAD
	// fails. The raw reservation remains permanently protected regardless.
	f.keSurvivors(t, out)
	if held, _, err := cleanupDayKEHeld(ctx, f.pool, store, []int64{11}, proof); err != nil || len(held) != 1 {
		t.Fatalf("failed stitched HEAD fell back to raw: %v %v", held, err)
	}
	// A policy change cannot release the raw dependency. Its exact key stays
	// protected by the already-shared ledger/write guards and writer fence.
	f.exec(`ALTER TABLE nas_media_keep20_windows DISABLE TRIGGER nas_media_keep20_windows_immutable;
 UPDATE nas_media_keep20_windows SET keep_everything=false WHERE stream_id=78;
 ALTER TABLE nas_media_keep20_windows ENABLE TRIGGER nas_media_keep20_windows_immutable`)
	if _, err = f.pool.Exec(ctx, `SELECT storage_survivor_guard_r2_write('stoarama',$1)`, key); err == nil {
		t.Fatal("raw dependency lost on policy change")
	}
	if _, err = f.pool.Exec(ctx, `INSERT INTO r2_retirement_reservations(kind,source_id,bucket,object_key,size_bytes,sha256,manifest_sha256)
 VALUES('raw',11,'stoarama',$1,100,$2,repeat('c',64))`, key, cleanupSHA(body)); err == nil {
		t.Fatal("retirement reservation bypassed permanent dependency")
	}
	for _, q := range []string{"DELETE FROM r2_retirement_writer_fences", "DELETE FROM storage_survivor_reservations", "UPDATE storage_survivor_reservations SET nas_ke_raw=false", "TRUNCATE storage_survivor_reservations CASCADE"} {
		if _, err = f.pool.Exec(ctx, q); err == nil {
			t.Fatalf("permanent dependency mutated: %s", q)
		}
	}
}
