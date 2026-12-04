package api

import (
	"context"
	"fmt"
	"strings"
	"testing"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"
)

// Releasing a stale delivery source hold (0289) is append-only, refuses any row
// that is still kept, and narrows exactly one clause of
// nas_cleanup_day_clip_held_base for the non-Keep-Everything NAS day lane.
//
// Owner (Deniz, Nov 28/29): "Live + 1 rollback"; keep-20 on the NAS, stitched on
// R2, Best-14 on R2. Chief of staff (Mooney, Nov 30): release exactly the
// delivery source holds of the Aug/Sep goodplus and nightly-v2 generations,
// which are neither live nor rollback. KE and keep-20 stay protected regardless.

const (
	dayHoldLive     = "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa"
	dayHoldRollback = "bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb"
	dayHoldOld      = "cccccccccccccccccccccccccccccccc"

	// One approved family member and one that is not approved. The object key
	// shape is the one 0158 requires: joined/<generation>/objects/<64 hex>.mp4.
	dayHoldApprovedKey = "joined/goodplus-20260821-generation-1/objects/00000000000000000000000000000000000000000000000000000000000000ab.mp4"
	dayHoldOtherKey    = "joined/recovery-best14nas-20261126/objects/00000000000000000000000000000000000000000000000000000000000000cd.mp4"
)

// dayHoldLedgerReady reports whether #704's authoritative ledger (0287) is in
// the migrated schema. 0289 reads it and refuses every release while it is
// absent, so this suite skips on a base that predates #704 rather than creating
// tables 0287 owns.
func dayHoldLedgerReady(t *testing.T, pool *pgxpool.Pool) bool {
	t.Helper()
	var exists bool
	if err := pool.QueryRow(context.Background(), `SELECT to_regclass('nas_cleanup_best14_days') IS NOT NULL`).Scan(&exists); err != nil {
		t.Fatal(err)
	}
	return exists
}

// dayHoldLedger records one completed ledger load naming 14 consecutive days
// for each stream it is given, stamped with the generation the caller will
// publish (0290 makes a load authority only for the generation the pin serves).
// It must run BEFORE the pin moves to that generation: 0290 refuses a movement
// to a generation with no completed load.
// dayHoldLedgerGeneration is the generation the pin serves now: a fixture that
// appends a ledger for it is appending authority, and no pin movement is needed.
func dayHoldLedgerGeneration(t *testing.T, pool *pgxpool.Pool) string {
	t.Helper()
	var generation string
	if err := pool.QueryRow(context.Background(), `SELECT generation FROM gss_public_generation_pin`).Scan(&generation); err != nil {
		t.Fatal(err)
	}
	return generation
}

func dayHoldLedger(t *testing.T, exec func(string, ...any), streamDays map[int64]string, generation string) {
	t.Helper()
	var streams, days int64
	for range streamDays {
		streams++
		days += 14
	}
	exec(`INSERT INTO nas_cleanup_best14_loads(days_sha256,days,streams,generation)
 VALUES(repeat('0',64),$1,$2,$3)`, days, streams, generation)
	for stream, first := range streamDays {
		exec(`INSERT INTO nas_cleanup_best14_days(load_id,stream_id,recording_id,local_date)
 SELECT (SELECT max(id) FROM nas_cleanup_best14_loads),$1,$2,($3::date + n) FROM generate_series(0,13) n`,
			stream, stream, first)
	}
}

// dayHoldFixture is the migrated day fixture plus the ledger tables, one
// completed GSS load whose index names live, rollback and one older generation,
// the pin serving the live one, and per clip its attribution, one delivery
// source hold and one approved stitched output naming it a source.
func dayHoldFixture(t *testing.T, attribution map[int64]string) (*pgxpool.Pool, func(string, ...any)) {
	t.Helper()
	pool, exec, _ := dayFixtureHistorical(t)
	if !dayHoldLedgerReady(t, pool) {
		t.Skip("the authoritative Best-14 ledger (0287, #704) is not applied on this base yet")
	}
	gens := []string{dayHoldLive, dayHoldRollback, dayHoldOld}
	digest := dayGSSIndexOnly(exec, gens)
	dayGSSLoadRollback(exec, digest, gens, 1, dayHoldLive, dayHoldRollback)
	// Publication order: the candidate generation's ledger first, then the pin.
	// Stream 3's ledger sits on the days its pinned window already covers, so a
	// stale August clip is outside both the live window and Best-14.
	dayHoldLedger(t, exec, map[int64]string{3: "2026-09-19"}, dayHoldLive)
	exec(`UPDATE gss_public_generation_pin SET generation=$1`, dayHoldLive)
	dayGSSLoadCounts(exec, dayHoldLive, 1)
	dayGSSLoadCounts(exec, dayHoldRollback, 1)
	dayGSSLoadCounts(exec, dayHoldOld, 1)
	for clip, gen := range attribution {
		exec(`INSERT INTO nas_cleanup_gss_source_generation_clips(generation,clip_id) VALUES($1,$2) ON CONFLICT DO NOTHING`, gen, clip)
		// A real raw key: the hold is the stitched output that names it a source,
		// never the raw object itself.
		exec(`UPDATE recording_clips SET object_key=$1||id||'.mp4' WHERE id=$2`, "raw/stream/19/clip-", clip)
	}
	return pool, exec
}

// dayHoldApprovedSource records one stitched output naming the clip a source,
// with the given object key. That output is what protects the clip.
func dayHoldApprovedSource(exec func(string, ...any), clip int64, key string) {
	dayHoldHeldOutput(exec, clip, key)
}

// dayHoldOutputSeq gives each contributing output a distinct hour identity in
// one fixture, so two outputs of one clip never collide.
var dayHoldOutputSeq int

// dayHoldHeldOutput gives one clip exactly 0189's held-output contributor: a
// stitched output naming it a source whose object key is itself a delivery keep
// hold. With no other contributing object, that output is the sole thing that
// causes its hold.
func dayHoldHeldOutput(exec func(string, ...any), clip int64, key string) {
	// One hour and one output per (clip, key), so a clip can carry a second
	// contributing output from another family in the same fixture.
	// One hour and one output per contributing object, from a monotonic counter so
	// two outputs of one clip never collide on the hour identity.
	dayHoldOutputSeq++
	disc := int64(dayHoldOutputSeq)
	hour := clip*100000 + disc
	exec(`INSERT INTO recording_collation_hours(id,hour_id,batch_id,generation,recording_id,local_date,delivery_hour,status,
 manifest_object_key,manifest_sha256,manifest,source_clip_count,included_clip_count,excluded_clip_count,join_count,split_count)
 VALUES($1,$2,'fixture',2,30,'2026-08-26',$3,'collated',$4,repeat('a',64),'{}'::jsonb,1,1,0,0,0)`,
		hour, fmt.Sprintf("fixture__recording-30__date-2026-08-26__hour-%02d__generation-%d", disc%12+1, disc%7+2),
		disc%12+1, fmt.Sprintf("fixture/manifest-%d.json", hour))
	exec(`INSERT INTO recording_collation_outputs(id,collation_hour_id,part,parts,nas_relative_path,object_key,sha256,size_bytes,start_at,end_at,source_clip_ids,r2_verified_at)
 VALUES($1,$2,1,1,$3,$4,repeat('b',64),100,'2026-08-26 10:30+09','2026-08-26 10:31+09',ARRAY[$5::bigint],now())`,
		hour*10+1, hour, fmt.Sprintf("out/%d.mp4", hour), key, clip)
	// The hold row is per object key, so the fixture's clips share one family key
	// and differ only in their own raw key: only this clip's output names it.
	exec(`INSERT INTO delivery_keep_holds(bucket,object_key,etag,size_bytes,recording_id,kind,sha256,relative_path)
 VALUES('fixture',$1,'etag',100,30,'video_collated',repeat('c',64),$2) ON CONFLICT (bucket,object_key) DO NOTHING`,
		key, fmt.Sprintf("out/%d.mp4", clip))
	// The hold the day lane reads, as 0189's refresh would record it.
	exec(`INSERT INTO delivery_nas_source_holds(clip_id) VALUES($1) ON CONFLICT DO NOTHING`, clip)
}

// dayHoldLoad is the load id a release list must pin.
func dayHoldLoad(t *testing.T, pool *pgxpool.Pool) int64 {
	t.Helper()
	var id int64
	if err := pool.QueryRow(context.Background(), `SELECT max(id) FROM nas_cleanup_gss_roster_loads`).Scan(&id); err != nil || id == 0 {
		t.Fatalf("roster load: %d %v", id, err)
	}
	return id
}

// dayHoldDigest is the list digest: sha256 over the exact ascending clip-id
// lines the roster stores.
func dayHoldDigest(clips ...int64) string {
	parts := make([]string, len(clips))
	for i, c := range clips {
		parts[i] = fmt.Sprint(c)
	}
	return cleanupSHA([]byte(strings.Join(parts, "\n")))
}

// dayHoldRecord records the reviewed list the release pins.
func dayHoldRecord(t *testing.T, exec func(string, ...any), load int64, digest string, clips ...int64) {
	t.Helper()
	parts := make([]string, len(clips))
	for i, c := range clips {
		parts[i] = fmt.Sprint(c)
	}
	exec(`INSERT INTO delivery_nas_source_hold_release_rosters(roster_sha256,gss_load_id,live_generation,rollback_generation,clip_ids,clips,decision)
 VALUES($1,$2,$3,$4,$5,$6,'fixture decision') ON CONFLICT (roster_sha256) DO NOTHING`,
		digest, load, dayHoldLive, dayHoldRollback, strings.Join(parts, "\n"), len(clips))
}

// dayHoldRelease runs the one statement the CLI runs.
func dayHoldRelease(t *testing.T, pool *pgxpool.Pool, digest string, clips ...int64) error {
	t.Helper()
	_, err := pool.Exec(context.Background(), `INSERT INTO delivery_nas_source_hold_releases(clip_id,roster_sha256)
 SELECT id,$2 FROM unnest($1::bigint[]) id ON CONFLICT (clip_id) DO NOTHING`, clips, digest)
	return err
}

// dayHoldBase is the day lane's base predicate for a non-KE clip.
func dayHoldBase(t *testing.T, pool *pgxpool.Pool, clip int64) bool {
	t.Helper()
	var held bool
	if err := pool.QueryRow(context.Background(), `SELECT nas_cleanup_day_clip_held_base($1,false)`, clip).Scan(&held); err != nil {
		t.Fatal(err)
	}
	return held
}

// dayHoldRefusal is the checks view's refusal for one clip, or nil.
func dayHoldRefusal(t *testing.T, pool *pgxpool.Pool, clip int64) string {
	t.Helper()
	var refusal *string
	if err := pool.QueryRow(context.Background(),
		`SELECT refusal FROM delivery_nas_source_hold_release_checks WHERE clip_id=$1`, clip).Scan(&refusal); err != nil {
		t.Fatal(err)
	}
	if refusal == nil {
		return ""
	}
	return *refusal
}

// TestNASCleanupDayHoldReleaseStaleHoldNoLongerHolds: an approved, older
// generation's source outside keep-20 and Best-14 is released and stops holding;
// an unreleased hold of the same shape still holds.
func TestNASCleanupDayHoldReleaseStaleHoldNoLongerHolds(t *testing.T) {
	pool, exec := dayHoldFixture(t, map[int64]string{1: dayHoldOld, 2: dayHoldOld})
	gssClip(t, exec, 1, "2026-08-26", "103000", 100)
	gssClip(t, exec, 2, "2026-08-27", "103000", 100)
	dayHoldApprovedSource(exec, 1, dayHoldApprovedKey)
	dayHoldApprovedSource(exec, 2, dayHoldApprovedKey)
	if !dayHoldBase(t, pool, 1) || !dayHoldBase(t, pool, 2) {
		t.Fatal("a delivery source hold did not hold before the release")
	}
	digest := dayHoldDigest(1)
	dayHoldRecord(t, exec, dayHoldLoad(t, pool), digest, 1)
	if err := dayHoldRelease(t, pool, digest, 1); err != nil {
		t.Fatal(err)
	}
	if dayHoldBase(t, pool, 1) {
		t.Fatal("a released stale hold still holds")
	}
	if !dayHoldBase(t, pool, 2) {
		t.Fatal("an unreleased hold was released")
	}
	// The hold row itself is untouched, and every other lane keeps refusing it.
	var holds int
	if err := pool.QueryRow(context.Background(), `SELECT count(*) FROM delivery_nas_source_holds WHERE clip_id=1`).Scan(&holds); err != nil || holds != 1 {
		t.Fatalf("the released hold row was removed: %d %v", holds, err)
	}
	var elsewhere bool
	if err := pool.QueryRow(context.Background(), `SELECT delivery_nas_held('raw',c.id,c.display_path,lower(c.sha256),c.size_bytes)
 FROM recording_clips c WHERE c.id=1`).Scan(&elsewhere); err != nil || !elsewhere {
		t.Fatalf("the shared delivery predicate released a hold it must keep: %v %v", elsewhere, err)
	}
}

// TestNASCleanupDayHoldReleaseRefusesKeptOrUnapprovedRows: a live source, a
// rollback source, a keep-20 day, a Best-14 day, a Keep Everything stream, an
// unrelated nonlive source and a clip with no attributable source each refuse the
// whole release, so one bad row releases nothing.
func TestNASCleanupDayHoldReleaseRefusesKeptOrUnapprovedRows(t *testing.T) {
	for _, tc := range []struct {
		name       string
		day        string
		generation string
		key        string
		refusal    string
	}{
		{name: "live source", day: "2026-08-26", generation: dayHoldLive, key: dayHoldApprovedKey, refusal: "neither a live nor a rollback"},
		{name: "rollback source", day: "2026-08-26", generation: dayHoldRollback, key: dayHoldApprovedKey, refusal: "neither a live nor a rollback"},
		{name: "keep-20 day", day: "2026-09-20", generation: dayHoldOld, key: dayHoldApprovedKey, refusal: "keep-20 window"},
		{name: "unapproved family", day: "2026-08-26", generation: dayHoldOld, key: dayHoldOtherKey, refusal: "outside the approved delivery generations"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			pool, exec := dayHoldFixture(t, map[int64]string{1: tc.generation})
			gssClip(t, exec, 1, tc.day, "103000", 100)
			dayHoldApprovedSource(exec, 1, tc.key)
			digest := dayHoldDigest(1)
			dayHoldRecord(t, exec, dayHoldLoad(t, pool), digest, 1)
			if got := dayHoldRefusal(t, pool, 1); !strings.Contains(got, tc.refusal) {
				t.Fatalf("refusal %q, want it to name %q", got, tc.refusal)
			}
			if err := dayHoldRelease(t, pool, digest, 1); err == nil {
				t.Fatal("a kept row was released")
			}
			if !dayHoldBase(t, pool, 1) {
				t.Fatal("a refused release still stopped the hold")
			}
			var rows int
			if err := pool.QueryRow(context.Background(), `SELECT count(*) FROM delivery_nas_source_hold_releases`).Scan(&rows); err != nil || rows != 0 {
				t.Fatalf("a refused release left %d rows: %v", rows, err)
			}
		})
	}
}

// TestNASCleanupDayHoldReleaseRefusesKeepEverythingStream: a Keep Everything
// stream's hold is released by nothing.
func TestNASCleanupDayHoldReleaseRefusesKeepEverythingStream(t *testing.T) {
	pool, exec := dayHoldFixture(t, map[int64]string{1: dayHoldOld})
	exec(`INSERT INTO streams(id,provider,external_id,name,slug,source_url,recording_state,local_timezone,capture_type,source_family,execution_class,capture_family,expected_fps)
 VALUES(78,'test','78','ke','ke','https://storage.example.test','off','Asia/Seoul','hls','video_manifest','video_live','continuous_video',30)`)
	exec(`INSERT INTO recordings(id,account_id,storage_destination_id,name,stream_url,cron_expr,cron_timezone,status,stream_id,paused_at)
 VALUES(31,47,1,'ke','https://storage.example.test','* * * * *','Asia/Seoul','paused',78,now())`)
	exec(`INSERT INTO recording_clips(id,recording_id,storage_destination_id,endpoint,bucket,object_key,size_bytes,etag,sha256,
 fire_at,clip_start_at,clip_end_at,display_path) VALUES(1,31,1,'https://storage.example.test','fixture','obj-1',100,'etag',repeat('a',64),
 '2026-08-26 10:30+09','2026-08-26 10:30+09','2026-08-26 10:31+09',$1)`, dayPlazaDir(dayFixtureKE, dayDate("2026-08-26"))+"/"+dayPlazaName(dayDate("2026-08-26"), "103000"))
	dayHoldApprovedSource(exec, 1, dayHoldApprovedKey)
	dayHoldLedger(t, exec, map[int64]string{3: "2026-09-19", 78: "2026-08-27"}, dayHoldLedgerGeneration(t, pool))
	digest := dayHoldDigest(1)
	dayHoldRecord(t, exec, dayHoldLoad(t, pool), digest, 1)
	if got := dayHoldRefusal(t, pool, 1); !strings.Contains(got, "Keep Everything") {
		t.Fatalf("a Keep Everything clip was eligible: %q", got)
	}
	if err := dayHoldRelease(t, pool, digest, 1); err == nil {
		t.Fatal("a Keep Everything hold was released")
	}
}

// TestNASCleanupDayHoldReleaseBest14UsesTheLedgerNotKeep20 is the production
// finding on the two streams whose pinned keep-20 rows are three weeks off the
// ledger: 17268/17251 have real Best-14 days 09-25..09-30 while their pinned
// keep-20 window starts 10-01. A clip on one of those days is inside the real
// Best-14 selection, so the release must refuse it even though a
// keep-20-derived check calls that day clean.
func TestNASCleanupDayHoldReleaseBest14UsesTheLedgerNotKeep20(t *testing.T) {
	pool, exec := dayHoldFixture(t, map[int64]string{1: dayHoldOld})
	ctx := context.Background()
	exec(`INSERT INTO streams(id,provider,external_id,name,slug,source_url,recording_state,local_timezone,capture_type,source_family,execution_class,capture_family,expected_fps)
 VALUES(17268,'test','17268','jongro','jongro','https://storage.example.test','off','Asia/Seoul','hls','video_manifest','video_live','continuous_video',30)`)
	exec(`INSERT INTO recordings(id,account_id,storage_destination_id,name,stream_url,cron_expr,cron_timezone,status,stream_id,paused_at)
 VALUES(17268,47,1,'jongro','https://storage.example.test','* * * * *','Asia/Seoul','paused',17268,now())`)
	// 2026-09-27 is outside 17268's pinned keep-20 window (10-01..10-19 local) but
	// inside its authoritative Best-14 selection (09-25..09-30).
	dir := "100047_Asia_South_Korea_Seoul_Seoul_-_Jongro1ga/September/27-Sunday"
	exec(`INSERT INTO recording_clips(id,recording_id,storage_destination_id,endpoint,bucket,object_key,size_bytes,etag,sha256,
 fire_at,clip_start_at,clip_end_at,display_path) VALUES(1,17268,1,'https://storage.example.test','fixture','obj-1',100,'etag',repeat('a',64),
 '2026-09-27 10:30+09','2026-09-27 10:30+09','2026-09-27 10:31+09',$1)`, dir+"/x.mp4")
	dayHoldApprovedSource(exec, 1, dayHoldApprovedKey)
	dayHoldLedger(t, exec, map[int64]string{3: "2026-09-19", 17268: "2026-09-25"}, dayHoldLedgerGeneration(t, pool))
	digest := dayHoldDigest(1)
	dayHoldRecord(t, exec, dayHoldLoad(t, pool), digest, 1)
	// The RETIRED pin calls the day clean: that is the defect this refuses. The
	// live window is the served ledger's own (first-3..last+3), so the same
	// ledger day is inside it. Either way the release refuses, which is the
	// contract: a release never reads the pinned row, only the live authority.
	var pinned bool
	if err := pool.QueryRow(ctx, `SELECT EXISTS(SELECT 1 FROM nas_media_keep20_windows
 WHERE stream_id=17268 AND date '2026-09-27' <= ((end_at - interval '1 microsecond') AT TIME ZONE timezone)::date + 2)`).Scan(&pinned); err != nil || !pinned {
		t.Fatalf("fixture shape: 2026-09-27 should be outside 17268's pinned window: %v", err)
	}
	var live bool
	if err := pool.QueryRow(ctx, `SELECT EXISTS(SELECT 1 FROM delivery_nas_source_hold_window(17268)
 WHERE date '2026-09-27' > ((start_at AT TIME ZONE timezone)::date - 2)
  AND date '2026-09-27' < (((end_at - interval '1 microsecond') AT TIME ZONE timezone)::date + 2))`).Scan(&live); err != nil || !live {
		t.Fatalf("fixture shape: the live authority should cover the ledger's own day: %v", err)
	}
	if got := dayHoldRefusal(t, pool, 1); got == "" {
		t.Fatal("a real Best-14 day was released against the pinned window")
	}
	if err := dayHoldRelease(t, pool, digest, 1); err == nil {
		t.Fatal("a real Best-14 day was released")
	}
}

// TestNASCleanupDayHoldReleaseRefusesWithoutALedgerLoad: a schema that has the
// ledger tables but no completed load (0287 makes both append-only, so the
// fixture never deletes one) refuses the clip as unprovable, never releasing it
// against a derived window.
func TestNASCleanupDayHoldReleaseRefusesWithoutALedgerLoad(t *testing.T) {
	pool, exec := dayHoldFixture(t, map[int64]string{1: dayHoldOld})
	gssClip(t, exec, 1, "2026-08-26", "103000", 100)
	dayHoldApprovedSource(exec, 1, dayHoldApprovedKey)
	// A fresh schema's first ledger load names only stream 3 in the fixture, so
	// make a stream the ledger does not name: 17268's own clip is refused.
	exec(`INSERT INTO streams(id,provider,external_id,name,slug,source_url,recording_state,local_timezone,capture_type,source_family,execution_class,capture_family,expected_fps)
 VALUES(17268,'test','17268','jongro','jongro','https://storage.example.test','off','Asia/Seoul','hls','video_manifest','video_live','continuous_video',30)`)
	exec(`INSERT INTO recordings(id,account_id,storage_destination_id,name,stream_url,cron_expr,cron_timezone,status,stream_id,paused_at)
 VALUES(17268,47,1,'jongro','https://storage.example.test','* * * * *','Asia/Seoul','paused',17268,now())`)
	exec(`INSERT INTO recording_clips(id,recording_id,storage_destination_id,endpoint,bucket,object_key,size_bytes,etag,sha256,
 fire_at,clip_start_at,clip_end_at,display_path) VALUES(2,17268,1,'https://storage.example.test','fixture','raw/17268/2.mp4',100,'etag',repeat('a',64),
 '2026-09-27 10:30+09','2026-09-27 10:30+09','2026-09-27 10:31+09','100047_Asia_South_Korea_Seoul_Seoul_-_Jongro1ga/September/27-Sunday/x.mp4')`)
	exec(`INSERT INTO nas_cleanup_gss_source_generation_clips(generation,clip_id) VALUES($1,2) ON CONFLICT DO NOTHING`, dayHoldOld)
	dayHoldHeldOutput(exec, 2, dayHoldApprovedKey)
	digest := dayHoldDigest(2)
	dayHoldRecord(t, exec, dayHoldLoad(t, pool), digest, 2)
	// The window and the Best-14 set are both functions of the same served
	// ledger, and the window is the earlier refusal: a stream the authority does
	// not name has no window either, so the release refuses rather than falling
	// back to the pinned row.
	if got := dayHoldRefusal(t, pool, 2); !strings.Contains(got, "not named by the live served-generation keep window") {
		t.Fatalf("an unnamed-stream clip was not refused: %q", got)
	}
	if err := dayHoldRelease(t, pool, digest, 2); err == nil {
		t.Fatal("a clip with no ledger load was released")
	}
}

// TestNASCleanupDayHoldReleaseIsAppendOnlyAndIdempotent: a released row cannot be
// rewritten or withdrawn, the same list re-run releases nothing new, a statement
// cannot release a subset or a superset of the recorded roster, and the roster is
// bound to the exact row set rather than a count.
func TestNASCleanupDayHoldReleaseIsAppendOnlyAndIdempotent(t *testing.T) {
	pool, exec := dayHoldFixture(t, map[int64]string{1: dayHoldOld, 2: dayHoldOld})
	ctx := context.Background()
	gssClip(t, exec, 1, "2026-08-26", "103000", 100)
	gssClip(t, exec, 2, "2026-08-27", "103000", 100)
	dayHoldApprovedSource(exec, 1, dayHoldApprovedKey)
	dayHoldApprovedSource(exec, 2, dayHoldApprovedKey)
	digest := dayHoldDigest(1, 2)
	dayHoldRecord(t, exec, dayHoldLoad(t, pool), digest, 1, 2)
	// The roster binds the exact row set, not a count: a subset, a superset and a
	// row that is not in the list all refuse before anything is released.
	for name, clips := range map[string][]int64{"subset": {1}, "superset": {1, 2, 9}, "other row": {2, 9}} {
		if err := dayHoldRelease(t, pool, digest, clips...); err == nil {
			t.Errorf("a %s release passed the recorded roster", name)
		}
	}
	if err := dayHoldRelease(t, pool, digest, 1, 2); err != nil {
		t.Fatal(err)
	}
	for name, sql := range map[string]string{
		"update release":    `UPDATE delivery_nas_source_hold_releases SET released_at=now() WHERE clip_id=1`,
		"delete release":    `DELETE FROM delivery_nas_source_hold_releases WHERE clip_id=1`,
		"update roster":     `UPDATE delivery_nas_source_hold_release_rosters SET decision='other'`,
		"delete roster":     `DELETE FROM delivery_nas_source_hold_release_rosters`,
		"delete the hold":   `DELETE FROM delivery_nas_source_holds WHERE clip_id=1`,
		"truncate releases": `TRUNCATE delivery_nas_source_hold_releases`,
	} {
		if _, err := pool.Exec(ctx, sql); err == nil {
			t.Errorf("%s was accepted", name)
		}
	}
	before := 0
	if err := pool.QueryRow(ctx, `SELECT count(*) FROM delivery_nas_source_hold_releases`).Scan(&before); err != nil {
		t.Fatal(err)
	}
	if err := dayHoldRelease(t, pool, digest, 1, 2); err != nil {
		t.Fatalf("re-running the same list refused: %v", err)
	}
	after := 0
	if err := pool.QueryRow(ctx, `SELECT count(*) FROM delivery_nas_source_hold_releases`).Scan(&after); err != nil || after != before {
		t.Fatalf("re-running the same release changed the rows: %d -> %d %v", before, after, err)
	}
	// The digest is the stored text's own, and the count cannot lie about it.
	if _, err := pool.Exec(ctx, `INSERT INTO delivery_nas_source_hold_release_rosters(roster_sha256,gss_load_id,live_generation,rollback_generation,clip_ids,clips,decision)
 SELECT repeat('a',64),$1,$2,$3,'1',1,'x'`, dayHoldLoad(t, pool), dayHoldLive, dayHoldRollback); err == nil {
		t.Fatal("a roster whose digest is not its clip text was recorded")
	}
}

// TestNASCleanupDayHoldReleaseReprotectsAfterAPinChange: a release lifts only the
// delivery source clause. The clip's hold row stays, so the day lane's full
// predicate re-holds it through the GSS live/rollback rule when a later load
// makes its generation live again - at the next ordinary day check, with no
// repair call.
func TestNASCleanupDayHoldReleaseReprotectsAfterAPinChange(t *testing.T) {
	pool, exec := dayHoldFixture(t, map[int64]string{1: dayHoldOld})
	ctx := context.Background()
	gssClip(t, exec, 1, "2026-08-26", "103000", 100)
	dayHoldApprovedSource(exec, 1, dayHoldApprovedKey)
	digest := dayHoldDigest(1)
	dayHoldRecord(t, exec, dayHoldLoad(t, pool), digest, 1)
	if err := dayHoldRelease(t, pool, digest, 1); err != nil {
		t.Fatal(err)
	}
	if dayHoldBase(t, pool, 1) {
		t.Fatal("the released clip still holds before the pin moves")
	}
	// A different served generation with its own ledger: the load lands first.
	dayHoldLedger(t, exec, map[int64]string{3: "2026-09-19"}, dayHoldOld)
	exec(`UPDATE gss_public_generation_pin SET generation=$1`, dayHoldOld)
	var held bool
	if err := pool.QueryRow(ctx, `SELECT nas_cleanup_day_clip_held(1,false)`).Scan(&held); err != nil || !held {
		t.Fatalf("the full day predicate did not re-hold a now-live source: %v %v", held, err)
	}
}

// TestNASCleanupDayHoldReleaseBindsTheActualHoldCauses: the approval is bound to
// exactly the objects 0189's refresh counts as causes of the hold, never to every
// raw key or every output of the recording. A real raw key with a sole approved
// held output releases; a mixed set, an unknown family and no contributing
// object each refuse. This is the case a "all objects of the clip" set got wrong.
func TestNASCleanupDayHoldReleaseBindsTheActualHoldCauses(t *testing.T) {
	// A raw key that no delivery keep hold names, protected only by one approved
	// held output that names it a source: eligible.
	t.Run("real raw key with a sole approved held output", func(t *testing.T) {
		pool, exec := dayHoldFixture(t, map[int64]string{1: dayHoldOld})
		gssClip(t, exec, 1, "2026-08-26", "103000", 100)
		dayHoldHeldOutput(exec, 1, dayHoldApprovedKey)
		if got := dayHoldRefusal(t, pool, 1); got != "" {
			t.Fatalf("an approved held output was refused: %q", got)
		}
		digest := dayHoldDigest(1)
		dayHoldRecord(t, exec, dayHoldLoad(t, pool), digest, 1)
		if err := dayHoldRelease(t, pool, digest, 1); err != nil {
			t.Fatal(err)
		}
		if dayHoldBase(t, pool, 1) {
			t.Fatal("the released hold still holds")
		}
	})
	// A second contributing output from another family disqualifies the clip,
	// even though the first is approved.
	t.Run("mixed protected set", func(t *testing.T) {
		pool, exec := dayHoldFixture(t, map[int64]string{1: dayHoldOld})
		gssClip(t, exec, 1, "2026-08-26", "103000", 100)
		dayHoldHeldOutput(exec, 1, dayHoldApprovedKey)
		dayHoldHeldOutput(exec, 1, dayHoldOtherKey)
		if got := dayHoldRefusal(t, pool, 1); !strings.Contains(got, "outside the approved delivery generations") {
			t.Fatalf("a mixed set was not refused: %q", got)
		}
	})
	// An output the dependency ledger records as the clip's, with no recorded
	// generation family, is an unknown contributing source and refuses.
	t.Run("unknown contributor", func(t *testing.T) {
		pool, exec := dayHoldFixture(t, map[int64]string{1: dayHoldOld})
		gssClip(t, exec, 1, "2026-08-26", "103000", 100)
		dayHoldHeldOutput(exec, 1, dayHoldApprovedKey)
		// A dependency-recorded output of the clip's recording protects the clip
		// through 0189's third branch, at a key outside every approved family.
		unknown := "joined/recovery-best14nas-20261126/objects/" + strings.Repeat("0", 62) + "ef.mp4"
		exec(`INSERT INTO recording_collation_hours(id,hour_id,batch_id,generation,recording_id,local_date,delivery_hour,status,
 manifest_object_key,manifest_sha256,manifest,source_clip_count,included_clip_count,excluded_clip_count,join_count,split_count)
 VALUES(9101,'fixture__recording-30__date-2026-08-26__hour-11__generation-2','fixture',2,30,'2026-08-26',11,'collated','fixture/manifest-9101.json',repeat('a',64),'{}'::jsonb,1,1,0,0,0)`)
		exec(`INSERT INTO recording_collation_outputs(id,collation_hour_id,part,parts,nas_relative_path,object_key,sha256,size_bytes,start_at,end_at,source_clip_ids,r2_verified_at)
 VALUES(9102,9101,1,1,'out/9102.mp4',$1,repeat('b',64),100,'2026-08-26 10:30+09','2026-08-26 10:31+09',ARRAY[1::bigint],now())`, unknown)
		exec(`INSERT INTO delivery_keep_output_dependencies(output_id,recording_id) VALUES(9102,30)`)
		if got := dayHoldRefusal(t, pool, 1); !strings.Contains(got, "outside the approved delivery generations") {
			t.Fatalf("an unknown contributor was not refused: %q", got)
		}
	})
	// With no contributing object at all the clip refuses: an unidentified hold
	// is never assumed approved.
	t.Run("no attributable source", func(t *testing.T) {
		pool, exec := dayHoldFixture(t, map[int64]string{1: dayHoldOld})
		gssClip(t, exec, 1, "2026-08-26", "103000", 100)
		// The hold row exists but nothing 0189 counts as its cause does.
		exec(`INSERT INTO delivery_nas_source_holds(clip_id) VALUES(1) ON CONFLICT DO NOTHING`)
		if got := dayHoldRefusal(t, pool, 1); !strings.Contains(got, "no source object is attributable") {
			t.Fatalf("an unattributable hold was not refused: %q", got)
		}
		digest := dayHoldDigest(1)
		dayHoldRecord(t, exec, dayHoldLoad(t, pool), digest, 1)
		if err := dayHoldRelease(t, pool, digest, 1); err == nil {
			t.Fatal("an unattributable hold was released")
		}
	})
}

// TestNASCleanupDayHoldReleaseIgnoresANewerUnservedLoad: the release decides on
// the served generation's ledger (0290's nas_cleanup_best14_current). A newer
// completed load stamped for a generation the public pin does not serve is
// history: it must not decide a release, and it must not move the window the
// release checks against.
func TestNASCleanupDayHoldReleaseIgnoresANewerUnservedLoad(t *testing.T) {
	pool, exec := dayHoldFixture(t, map[int64]string{1: dayHoldOld})
	ctx := context.Background()
	gssClip(t, exec, 1, "2026-08-26", "103000", 100)
	dayHoldApprovedSource(exec, 1, dayHoldApprovedKey)
	digest := dayHoldDigest(1)
	dayHoldRecord(t, exec, dayHoldLoad(t, pool), digest, 1)
	var served int64
	if err := pool.QueryRow(ctx, `SELECT nas_cleanup_best14_current()`).Scan(&served); err != nil || served <= 0 {
		t.Fatalf("the fixture has no served load: %d %v", served, err)
	}
	// A NEWER load for a generation the pin does not serve, on days far from the
	// clip. Reading max(id) would decide on this load and call 2026-08-26 clean.
	exec(`INSERT INTO nas_cleanup_best14_loads(days_sha256,days,streams,generation)
 VALUES(repeat('7',64),14,1,repeat('d',32))`)
	exec(`INSERT INTO nas_cleanup_best14_days(load_id,stream_id,recording_id,local_date)
 SELECT (SELECT max(id) FROM nas_cleanup_best14_loads),3,30,date '2026-01-01' + n FROM generate_series(0,13) n`)
	var after int64
	if err := pool.QueryRow(ctx, `SELECT nas_cleanup_best14_current()`).Scan(&after); err != nil {
		t.Fatal(err)
	}
	if after != served {
		t.Fatalf("an unserved load became the authority: %d -> %d", served, after)
	}
	// The served ledger still names stream 3's window, so the stale clip is
	// eligible exactly as before and the release still works.
	if got := dayHoldRefusal(t, pool, 1); got != "" {
		t.Fatalf("a newer unserved load refused the stale clip: %q", got)
	}
	if err := dayHoldRelease(t, pool, digest, 1); err != nil {
		t.Fatalf("the release refused after an unserved load appended: %v", err)
	}
	// And the window the checks view reads is the served ledger's, not the newer
	// load's January days: stream 3 stays in the fixture's September window.
	var start, end time.Time
	if err := pool.QueryRow(ctx, `SELECT start_at,end_at FROM delivery_nas_source_hold_window(3)`).Scan(&start, &end); err != nil {
		t.Fatal(err)
	}
	tokyo, _ := time.LoadLocation("Asia/Tokyo")
	if start.In(tokyo).Year() != 2026 || start.In(tokyo).Month() != time.September {
		t.Fatalf("the release window moved with an unserved load: %s", start.In(tokyo))
	}
}

// TestNASCleanupDayHoldReleaseRefusesWhenOnlyAnUnservedLoadExists: with no load
// for the served generation, the release refuses. It never falls back to another
// generation's load, to max(id), or to the frozen pin.
func TestNASCleanupDayHoldReleaseRefusesWhenOnlyAnUnservedLoadExists(t *testing.T) {
	pool, exec := dayHoldFixture(t, map[int64]string{1: dayHoldOld})
	ctx := context.Background()
	gssClip(t, exec, 1, "2026-08-26", "103000", 100)
	dayHoldApprovedSource(exec, 1, dayHoldApprovedKey)
	// Unload the served generation's ledger: only other generations' loads remain
	// (if any), which are not authority. The tables are append-only for real work,
	// so this throwaway schema disables its own guard just long enough.
	exec(`ALTER TABLE nas_cleanup_best14_days DISABLE TRIGGER USER`)
	exec(`ALTER TABLE nas_cleanup_best14_loads DISABLE TRIGGER USER`)
	exec(`DELETE FROM nas_cleanup_best14_days`)
	exec(`DELETE FROM nas_cleanup_best14_loads`)
	exec(`ALTER TABLE nas_cleanup_best14_days ENABLE TRIGGER USER`)
	exec(`ALTER TABLE nas_cleanup_best14_loads ENABLE TRIGGER USER`)
	exec(`INSERT INTO nas_cleanup_best14_loads(days_sha256,days,streams,generation)
 VALUES(repeat('8',64),14,1,repeat('c',32))`)
	exec(`INSERT INTO nas_cleanup_best14_days(load_id,stream_id,recording_id,local_date)
 SELECT (SELECT max(id) FROM nas_cleanup_best14_loads),3,30,date '2026-08-20' + n FROM generate_series(0,13) n`)
	var current *int64
	if err := pool.QueryRow(ctx, `SELECT nas_cleanup_best14_current()`).Scan(&current); err != nil {
		t.Fatal(err)
	}
	if current != nil {
		t.Fatal("the fixture still has an authoritative load")
	}
	// The only remaining load names the clip's own day, so a max(id) release
	// would refuse it and look safe for the wrong reason; the served-authority
	// release refuses it because the stream has no served window at all.
	if got := dayHoldRefusal(t, pool, 1); !strings.Contains(got, "not named by the live served-generation keep window") {
		t.Fatalf("an absent served ledger did not refuse: %q", got)
	}
	digest := dayHoldDigest(1)
	dayHoldRecord(t, exec, dayHoldLoad(t, pool), digest, 1)
	if err := dayHoldRelease(t, pool, digest, 1); err == nil {
		t.Fatal("a clip with no served ledger was released")
	}
}
