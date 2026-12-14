package api

import (
	"context"
	"testing"
)

func TestNASCleanupOutsideKeep20HoldRelease(t *testing.T) {
	fx := dayKEReady(t)
	ctx := context.Background()

	var liveGen string
	if err := fx.pool.QueryRow(ctx, `SELECT generation FROM gss_public_generation_pin`).Scan(&liveGen); err != nil {
		t.Fatalf("read pin: %v", err)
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

	// Seed stale delivery_nas_source_holds + stale nas_cleanup_gss_source_holds on clip 901.
	fx.exec(`INSERT INTO delivery_nas_source_holds(clip_id) VALUES(901)`)
	fx.exec(`INSERT INTO nas_cleanup_gss_source_holds(clip_id) VALUES(901)`)
	fx.exec(`INSERT INTO nas_cleanup_gss_source_outputs(generation,clip_id,object_key,size_bytes,etag)
 VALUES($1,903,'joined/live/903.mp4',2000,repeat('d',32))`, liveGen)

	// Before release: clip 901 is held by both KE base hold and GSS live check.
	var heldBefore bool
	var gssRowsBefore int
	if err := fx.pool.QueryRow(ctx, `SELECT nas_cleanup_day_clip_held_base(901, true), (SELECT count(*) FROM nas_cleanup_day_gss_live(901))`).Scan(&heldBefore, &gssRowsBefore); err != nil {
		t.Fatalf("check before: %v", err)
	}
	if !heldBefore || gssRowsBefore == 0 {
		t.Fatalf("expected clip 901 held before release, got held=%v gssRows=%d", heldBefore, gssRowsBefore)
	}

	// Trigger must reject inside-Keep-20 clip 902 and live-GSS-output clip 903 and wrong generation.
	if _, err := fx.pool.Exec(ctx, `INSERT INTO nas_cleanup_outside_keep20_releases(clip_id,live_generation,reason) VALUES(902,$1,'bad')`, liveGen); err == nil {
		t.Fatalf("expected trigger to reject inside-Keep-20 clip 902")
	}
	if _, err := fx.pool.Exec(ctx, `INSERT INTO nas_cleanup_outside_keep20_releases(clip_id,live_generation,reason) VALUES(903,$1,'bad')`, liveGen); err == nil {
		t.Fatalf("expected trigger to reject live-GSS-output clip 903")
	}
	if _, err := fx.pool.Exec(ctx, `INSERT INTO nas_cleanup_outside_keep20_releases(clip_id,live_generation,reason) VALUES(901,repeat('0',32),'bad')`); err == nil {
		t.Fatalf("expected trigger to reject mismatched live_generation")
	}

	// Release clip 901 cleanly.
	fx.exec(`INSERT INTO nas_cleanup_outside_keep20_releases(clip_id,live_generation,reason) VALUES(901,$1,'stale pre-cutover hold')`, liveGen)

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

	// Append-only: UPDATE and DELETE must fail.
	if _, err := fx.pool.Exec(ctx, `DELETE FROM nas_cleanup_outside_keep20_releases WHERE clip_id=901`); err == nil {
		t.Fatalf("expected DELETE to be rejected")
	}
}
