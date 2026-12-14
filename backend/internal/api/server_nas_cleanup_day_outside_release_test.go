package api

import (
	"context"
	"strings"
	"testing"
)

func TestNASCleanupOutsideKeep20HoldRelease(t *testing.T) {
	fx := dayKEReady(t)
	ctx := context.Background()

	var liveGen, manifestSHA string
	var b14LoadID, gssLoadID int64
	if err := fx.pool.QueryRow(ctx, `SELECT generation FROM gss_public_generation_pin`).Scan(&liveGen); err != nil {
		t.Fatalf("read pin: %v", err)
	}
	if err := fx.pool.QueryRow(ctx, `SELECT max(id) FROM nas_cleanup_best14_loads WHERE generation=$1`, liveGen).Scan(&b14LoadID); err != nil {
		t.Fatalf("read best14 load: %v", err)
	}
	dayGSSRoster(t, fx.exec, 1)
	if err := fx.pool.QueryRow(ctx, `SELECT l.id, i.objects -> $1 ->> 'sha256'
 FROM nas_cleanup_gss_roster_loads l
 JOIN nas_cleanup_gss_generation_indexes i ON i.generations_sha256 = l.generations_sha256
 ORDER BY l.id DESC LIMIT 1`, liveGen).Scan(&gssLoadID, &manifestSHA); err != nil {
		t.Fatalf("read gss roster load: %v", err)
	}

	// Clip 901 (stream 78, 2026-10-10): strictly outside Keep-20 [2026-08-24, 2026-09-13) and Best-14 [2026-08-27, 2026-09-09].
	fx.exec(`INSERT INTO recording_clips(id,recording_id,storage_destination_id,endpoint,bucket,object_key,display_path,size_bytes,etag,sha256,clip_start_at,clip_end_at,duration_ms,fire_at)
 VALUES(901,31,1,'https://r2.example.test','stoarama','managed/acct-47/k/901.mp4','k/901.mp4',1000,repeat('a',32),repeat('a',64),'2026-10-10T08:00:00+09:00','2026-10-10T08:01:00+09:00',60000,'2026-10-10T08:00:00+09:00')`)
	// Clip 902 (stream 78, 2026-09-01): INSIDE Keep-20 & Best-14 (must NEVER be releasable).
	fx.exec(`INSERT INTO recording_clips(id,recording_id,storage_destination_id,endpoint,bucket,object_key,display_path,size_bytes,etag,sha256,clip_start_at,clip_end_at,duration_ms,fire_at)
 VALUES(902,31,1,'https://r2.example.test','stoarama','managed/acct-47/k/902.mp4','k/902.mp4',1000,repeat('b',32),repeat('b',64),'2026-09-01T08:00:00+09:00','2026-09-01T08:01:00+09:00',60000,'2026-09-01T08:00:00+09:00')`)
	// Clip 903 (stream 78, 2026-10-10): outside Keep-20, but has a live GSS output in pinned generation (must NEVER be releasable).
	fx.exec(`INSERT INTO recording_clips(id,recording_id,storage_destination_id,endpoint,bucket,object_key,display_path,size_bytes,etag,sha256,clip_start_at,clip_end_at,duration_ms,fire_at)
 VALUES(903,31,1,'https://r2.example.test','stoarama','managed/acct-47/k/903.mp4','k/903.mp4',1000,repeat('c',32),repeat('c',64),'2026-10-10T08:02:00+09:00','2026-10-10T08:03:00+09:00',60000,'2026-10-10T08:02:00+09:00')`)
	// Clip 904 (stream 78, 2026-10-11): released, then invalidated by a new Best-14 load under same pin.
	fx.exec(`INSERT INTO recording_clips(id,recording_id,storage_destination_id,endpoint,bucket,object_key,display_path,size_bytes,etag,sha256,clip_start_at,clip_end_at,duration_ms,fire_at)
 VALUES(904,31,1,'https://r2.example.test','stoarama','managed/acct-47/k/904.mp4','k/904.mp4',1000,repeat('e',32),repeat('e',64),'2026-10-11T08:00:00+09:00','2026-10-11T08:01:00+09:00',60000,'2026-10-11T08:00:00+09:00')`)
	// Clip 905 (stream 78, 2026-10-12): outside Keep-20, unresolved live GSS attribution (must NEVER be releasable).
	fx.exec(`INSERT INTO recording_clips(id,recording_id,storage_destination_id,endpoint,bucket,object_key,display_path,size_bytes,etag,sha256,clip_start_at,clip_end_at,duration_ms,fire_at)
 VALUES(905,31,1,'https://r2.example.test','stoarama','managed/acct-47/k/905.mp4','k/905.mp4',1000,repeat('1',32),repeat('1',64),'2026-10-12T08:00:00+09:00','2026-10-12T08:01:00+09:00',60000,'2026-10-12T08:00:00+09:00')`)
	// Clip 906 (stream 78, 2026-10-13): released, then attributed to live GSS generation (unresolved) after release.
	fx.exec(`INSERT INTO recording_clips(id,recording_id,storage_destination_id,endpoint,bucket,object_key,display_path,size_bytes,etag,sha256,clip_start_at,clip_end_at,duration_ms,fire_at)
 VALUES(906,31,1,'https://r2.example.test','stoarama','managed/acct-47/k/906.mp4','k/906.mp4',1000,repeat('2',32),repeat('2',64),'2026-10-13T08:00:00+09:00','2026-10-13T08:01:00+09:00',60000,'2026-10-13T08:00:00+09:00')`)

	// Seed stale delivery_nas_source_holds + stale nas_cleanup_gss_source_holds on clips 901, 904, 906.
	fx.exec(`INSERT INTO delivery_nas_source_holds(clip_id) VALUES(901),(904),(906)`)
	fx.exec(`INSERT INTO nas_cleanup_gss_source_holds(clip_id) VALUES(901),(904),(906)`)
	fx.exec(`INSERT INTO nas_cleanup_gss_source_outputs(generation,clip_id,object_key,size_bytes,etag)
 VALUES($1,903,'joined/live/903.mp4',2000,repeat('d',32))`, liveGen)
	fx.exec(`INSERT INTO nas_cleanup_gss_source_generation_clips(generation,clip_id) VALUES($1,905)`, liveGen)

	// Before release: clip 901 is held by both KE base hold and GSS live check.
	var heldBefore bool
	var gssRowsBefore int
	if err := fx.pool.QueryRow(ctx, `SELECT nas_cleanup_day_clip_held_base(901, true), (SELECT count(*) FROM nas_cleanup_day_gss_live(901))`).Scan(&heldBefore, &gssRowsBefore); err != nil {
		t.Fatalf("check before: %v", err)
	}
	if !heldBefore || gssRowsBefore == 0 {
		t.Fatalf("expected clip 901 held before release, got held=%v gssRows=%d", heldBefore, gssRowsBefore)
	}

	// Trigger must reject inside-Keep-20 clip 902, live-GSS-output clip 903, unresolved-attribution clip 905, and wrong manifest sha.
	if _, err := fx.pool.Exec(ctx, `INSERT INTO nas_cleanup_outside_keep20_releases(clip_id,live_generation,live_manifest_sha256,best14_load_id,gss_roster_load_id,reason) VALUES(902,$1,$2,$3,$4,'bad')`, liveGen, manifestSHA, b14LoadID, gssLoadID); err == nil {
		t.Fatalf("expected trigger to reject inside-Keep-20 clip 902")
	}
	if _, err := fx.pool.Exec(ctx, `INSERT INTO nas_cleanup_outside_keep20_releases(clip_id,live_generation,live_manifest_sha256,best14_load_id,gss_roster_load_id,reason) VALUES(903,$1,$2,$3,$4,'bad')`, liveGen, manifestSHA, b14LoadID, gssLoadID); err == nil {
		t.Fatalf("expected trigger to reject live-GSS-output clip 903")
	}
	if _, err := fx.pool.Exec(ctx, `INSERT INTO nas_cleanup_outside_keep20_releases(clip_id,live_generation,live_manifest_sha256,best14_load_id,gss_roster_load_id,reason) VALUES(905,$1,$2,$3,$4,'bad')`, liveGen, manifestSHA, b14LoadID, gssLoadID); err == nil {
		t.Fatalf("expected trigger to reject unresolved-GSS-attribution clip 905")
	}
	if _, err := fx.pool.Exec(ctx, `INSERT INTO nas_cleanup_outside_keep20_releases(clip_id,live_generation,live_manifest_sha256,best14_load_id,gss_roster_load_id,reason) VALUES(901,$1,$2,$3,$4,'bad')`, liveGen, strings.Repeat("0", 64), b14LoadID, gssLoadID); err == nil {
		t.Fatalf("expected trigger to reject mismatched live_manifest_sha256")
	}

	// Release clips 901, 904, and 906 cleanly.
	fx.exec(`INSERT INTO nas_cleanup_outside_keep20_releases(clip_id,live_generation,live_manifest_sha256,best14_load_id,gss_roster_load_id,reason)
 VALUES(901,$1,$2,$3,$4,'stale pre-cutover hold'),(904,$1,$2,$3,$4,'stale pre-cutover hold'),(906,$1,$2,$3,$4,'stale pre-cutover hold')`, liveGen, manifestSHA, b14LoadID, gssLoadID)

	// After release: clip 901 is unheld in NAS day lane (KE and non-KE) and GSS live returns 0 rows,
	// while shared delivery_nas_held() stays TRUE (R2 lanes unaffected).
	var heldKEAfter, heldNonKEAfter, deliveryHeld bool
	var gssRowsAfter int
	if err := fx.pool.QueryRow(ctx, `SELECT nas_cleanup_day_clip_held_base(901, true), nas_cleanup_day_clip_held_base(901, false),
 delivery_nas_held('raw',901,'k/901.mp4',repeat('a',64),1000), (SELECT count(*) FROM nas_cleanup_day_gss_live(901))`).Scan(
		&heldKEAfter, &heldNonKEAfter, &deliveryHeld, &gssRowsAfter); err != nil {
		t.Fatalf("check after: %v", err)
	}
	if heldKEAfter || heldNonKEAfter || gssRowsAfter != 0 || !deliveryHeld {
		t.Fatalf("unexpected post-release state: heldKE=%v heldNonKE=%v gssRows=%d deliveryHeld=%v",
			heldKEAfter, heldNonKEAfter, gssRowsAfter, deliveryHeld)
	}

	// Attaching unresolved live GSS attribution AFTER release must immediately re-engage GSS and swap holds on 906.
	fx.exec(`INSERT INTO nas_cleanup_gss_source_generation_clips(generation,clip_id) VALUES($1,906)`, liveGen)
	var rel906, swapHeld906 bool
	var gss906 int
	if err := fx.pool.QueryRow(ctx, `SELECT nas_cleanup_outside_keep20_released(906), nas_cleanup_day_swap_clip_held(906, false), (SELECT count(*) FROM nas_cleanup_day_gss_live(906))`).Scan(&rel906, &swapHeld906, &gss906); err != nil {
		t.Fatalf("check after live attribution append: %v", err)
	}
	if rel906 || !swapHeld906 || gss906 == 0 {
		t.Fatalf("expected live attribution append to re-engage holds on 906, got rel=%v swapHeld=%v gssRows=%d", rel906, swapHeld906, gss906)
	}

	// Appending a live pinned GSS output AFTER release must immediately re-engage holds on 901.
	fx.exec(`INSERT INTO nas_cleanup_gss_source_outputs(generation,clip_id,object_key,size_bytes,etag)
 VALUES($1,901,'joined/live/901.mp4',2000,repeat('f',32))`, liveGen)
	var rel901 bool
	var gss901 int
	if err := fx.pool.QueryRow(ctx, `SELECT nas_cleanup_outside_keep20_released(901), (SELECT count(*) FROM nas_cleanup_day_gss_live(901))`).Scan(&rel901, &gss901); err != nil {
		t.Fatalf("check after live output append: %v", err)
	}
	if rel901 || gss901 == 0 {
		t.Fatalf("expected live output append to re-engage holds on 901, got rel=%v gssRows=%d", rel901, gss901)
	}

	// Recording a newer Best-14 load under the SAME pin must immediately re-engage holds on 904.
	fx.exec(`INSERT INTO nas_cleanup_best14_loads(days_sha256,days,streams,generation) VALUES(repeat('9',64),14,1,$1)`, liveGen)
	var rel904 bool
	var gss904 int
	if err := fx.pool.QueryRow(ctx, `SELECT nas_cleanup_outside_keep20_released(904), (SELECT count(*) FROM nas_cleanup_day_gss_live(904))`).Scan(&rel904, &gss904); err != nil {
		t.Fatalf("check after new best14 load: %v", err)
	}
	if rel904 || gss904 == 0 {
		t.Fatalf("expected new Best-14 load to re-engage holds on 904, got rel=%v gssRows=%d", rel904, gss904)
	}

	// Append-only: DELETE must fail.
	if _, err := fx.pool.Exec(ctx, `DELETE FROM nas_cleanup_outside_keep20_releases WHERE clip_id=901`); err == nil {
		t.Fatalf("expected DELETE to be rejected")
	}
}
