package api

import (
	"context"
	"fmt"
	"strings"
	"testing"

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

	// One approved family member and one that is not approved.
	dayHoldApprovedKey = "joined/goodplus-20260821-generation-1/objects/00ab.mp4"
	dayHoldOtherKey    = "joined/recovery-best14nas-20261126/objects/00cd.mp4"
)

// dayHoldLedgerSchema installs the authoritative Best-14 ledger tables (#704,
// 0287) in the test schema with that migration's contract: append-only loads and
// days, one row per stream-day of one completed load. 0289 reads them and fails
// closed when they are absent, so the day fixture migrates up to the ledger's
// slot, installs it, and only then applies 0289.
func dayHoldLedgerSchema(exec func(string, ...any)) {
	exec(`CREATE TABLE nas_cleanup_best14_loads(
 id bigserial PRIMARY KEY,
 days_sha256 text NOT NULL CHECK(days_sha256 ~ '^[a-f0-9]{64}$'),
 days bigint NOT NULL CHECK(days > 0),
 streams bigint NOT NULL CHECK(streams > 0),
 loaded_at timestamptz NOT NULL DEFAULT clock_timestamp())`)
	exec(`CREATE TABLE nas_cleanup_best14_days(
 load_id bigint NOT NULL REFERENCES nas_cleanup_best14_loads(id),
 stream_id bigint NOT NULL CHECK(stream_id > 0),
 recording_id bigint NOT NULL CHECK(recording_id > 0),
 local_date date NOT NULL,
 PRIMARY KEY(load_id, stream_id, local_date))`)
}

// dayHoldLedger records one completed ledger load naming 14 consecutive days
// for each stream it is given.
func dayHoldLedger(t *testing.T, exec func(string, ...any), streamDays map[int64]string) {
	t.Helper()
	var streams, days int64
	for range streamDays {
		streams++
		days += 14
	}
	exec(`INSERT INTO nas_cleanup_best14_loads(days_sha256,days,streams) VALUES(repeat('0',64),$1,$2)`, days, streams)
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
	pool, exec, _ := dayFixture(t)
	dayHoldLedgerSchema(exec)
	gens := []string{dayHoldLive, dayHoldRollback, dayHoldOld}
	digest := dayGSSIndexOnly(exec, gens)
	dayGSSLoadRollback(exec, digest, gens, 1, dayHoldLive, dayHoldRollback)
	exec(`UPDATE gss_public_generation_pin SET generation=$1`, dayHoldLive)
	dayGSSLoadCounts(exec, dayHoldLive, 1)
	dayGSSLoadCounts(exec, dayHoldRollback, 1)
	dayGSSLoadCounts(exec, dayHoldOld, 1)
	for clip, gen := range attribution {
		exec(`INSERT INTO nas_cleanup_gss_source_generation_clips(generation,clip_id) VALUES($1,$2) ON CONFLICT DO NOTHING`, gen, clip)
	}
	// Stream 3's ledger sits on the days its pinned window already covers, so a
	// stale August clip is outside both.
	dayHoldLedger(t, exec, map[int64]string{3: "2026-09-19"})
	return pool, exec
}

// dayHoldApprovedSource records one stitched output naming the clip a source,
// with the given object key. That output is what protects the clip.
func dayHoldApprovedSource(exec func(string, ...any), clip int64, key string) {
	// The clip's own catalogued R2 object is one of the objects that protect it,
	// and the delivery source hold is taken after the identity is final: 0189
	// makes a clip's object key immutable while it holds one.
	exec(`UPDATE recording_clips SET object_key=$1 WHERE id=$2`, key+fmt.Sprint(clip), clip)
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
	dayHoldLedger(t, exec, map[int64]string{3: "2026-09-19", 78: "2026-08-27"})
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
	dayHoldLedger(t, exec, map[int64]string{3: "2026-09-19", 17268: "2026-09-25"})
	digest := dayHoldDigest(1)
	dayHoldRecord(t, exec, dayHoldLoad(t, pool), digest, 1)
	// The pinned window alone would call the day clean.
	var pinned bool
	if err := pool.QueryRow(ctx, `SELECT EXISTS(SELECT 1 FROM nas_media_keep20_windows
 WHERE stream_id=17268 AND date '2026-09-27' <= ((end_at - interval '1 microsecond') AT TIME ZONE timezone)::date + 2)`).Scan(&pinned); err != nil || !pinned {
		t.Fatalf("fixture shape: 2026-09-27 should be outside 17268's pinned window: %v", err)
	}
	if got := dayHoldRefusal(t, pool, 1); !strings.Contains(got, "Best-14") {
		t.Fatalf("a real Best-14 day was released against the pinned window: %q", got)
	}
	if err := dayHoldRelease(t, pool, digest, 1); err == nil {
		t.Fatal("a real Best-14 day was released")
	}
	// With no ledger load the same clip is refused as unprovable, never released.
	exec(`DELETE FROM nas_cleanup_best14_days`)
	exec(`DELETE FROM nas_cleanup_best14_loads`)
	if got := dayHoldRefusal(t, pool, 1); !strings.Contains(got, "not named by the authoritative Best-14 ledger") {
		t.Fatalf("a missing ledger did not refuse the clip: %q", got)
	}
	if err := dayHoldRelease(t, pool, digest, 1); err == nil {
		t.Fatal("a clip with no ledger was released")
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
	exec(`UPDATE gss_public_generation_pin SET generation=$1`, dayHoldOld)
	var held bool
	if err := pool.QueryRow(ctx, `SELECT nas_cleanup_day_clip_held(1,false)`).Scan(&held); err != nil || !held {
		t.Fatalf("the full day predicate did not re-hold a now-live source: %v %v", held, err)
	}
}
