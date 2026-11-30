package api

import (
	"context"
	"fmt"
	"strings"
	"testing"

	"github.com/jackc/pgx/v5/pgxpool"
)

// Releasing a stale delivery source hold (0285) is append-only, refuses any row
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
)

// dayHoldFixture is the migrated day fixture plus one completed load whose index
// names live, rollback and one older generation, the pin serving the live one,
// and the attribution + delivery source hold for each clip it is given.
func dayHoldFixture(t *testing.T, attribution map[int64]string) (*pgxpool.Pool, func(string, ...any)) {
	t.Helper()
	pool, exec, _ := dayFixture(t)
	gens := []string{dayHoldLive, dayHoldRollback, dayHoldOld}
	digest := dayGSSIndexOnly(exec, gens)
	dayGSSLoadRollback(exec, digest, gens, 1, dayHoldLive, dayHoldRollback)
	exec(`UPDATE gss_public_generation_pin SET generation=$1`, dayHoldLive)
	// A 0284-or-later load records its per-generation counts in the same
	// transaction; the gate reads those, so seed them as the loader would.
	dayGSSLoadCounts(exec, dayHoldLive, 1)
	dayGSSLoadCounts(exec, dayHoldRollback, 1)
	dayGSSLoadCounts(exec, dayHoldOld, 1)
	for clip, gen := range attribution {
		exec(`INSERT INTO nas_cleanup_gss_source_generation_clips(generation,clip_id) VALUES($1,$2) ON CONFLICT DO NOTHING`, gen, clip)
		exec(`INSERT INTO delivery_nas_source_holds(clip_id) VALUES($1) ON CONFLICT DO NOTHING`, clip)
	}
	return pool, exec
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

// dayHoldDigest is the list digest for one set of clips against one load.
func dayHoldDigest(load int64, clips ...int64) string {
	var b strings.Builder
	fmt.Fprintf(&b, "gss_load %d\nlive %s\nrollback %s\n", load, dayHoldLive, dayHoldRollback)
	for _, c := range clips {
		fmt.Fprintf(&b, "clip %d\n", c)
	}
	return cleanupSHA([]byte(b.String()))
}

// dayHoldRecord records the reviewed list the release pins, idempotently, as the
// CLI does.
func dayHoldRecord(t *testing.T, exec func(string, ...any), load int64, digest string, clips int64) {
	t.Helper()
	exec(`INSERT INTO delivery_nas_source_hold_release_rosters(roster_sha256,gss_load_id,live_generation,rollback_generation,clips,decision)
 VALUES($1,$2,$3,$4,$5,'fixture decision') ON CONFLICT (roster_sha256) DO NOTHING`, digest, load, dayHoldLive, dayHoldRollback, clips)
}

// dayHoldRelease runs the one statement the CLI runs, so the tests exercise the
// same set-wise path: any row the checks refuse rolls the whole thing back.
func dayHoldRelease(exec func(string, ...any), load int64, digest string, clips ...int64) {
	exec(`INSERT INTO delivery_nas_source_hold_releases(clip_id,roster_sha256)
 SELECT id,$2 FROM unnest($1::bigint[]) id ON CONFLICT (clip_id) DO NOTHING`, clips, digest)
	_ = load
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

// TestNASCleanupDayHoldReleaseStaleHoldNoLongerHolds: an older generation's
// source outside keep-20 is released and stops holding; an unreleased hold on the
// same shape still holds.
func TestNASCleanupDayHoldReleaseStaleHoldNoLongerHolds(t *testing.T) {
	pool, exec := dayHoldFixture(t, map[int64]string{1: dayHoldOld, 2: dayHoldOld})
	// 2026-08-26 is outside stream 3's keep-20 window ([2026-09-16, 2026-10-06))
	// with a full guard day, and outside its Best-14 window.
	gssClip(t, exec, 1, "2026-08-26", "103000", 100)
	gssClip(t, exec, 2, "2026-08-27", "103000", 100)
	if !dayHoldBase(t, pool, 1) || !dayHoldBase(t, pool, 2) {
		t.Fatal("a delivery source hold did not hold before the release")
	}
	load := dayHoldLoad(t, pool)
	digest := dayHoldDigest(load, 1)
	dayHoldRecord(t, exec, load, digest, 1)
	dayHoldRelease(exec, load, digest, 1)
	if dayHoldBase(t, pool, 1) {
		t.Fatal("a released stale hold still holds")
	}
	if !dayHoldBase(t, pool, 2) {
		t.Fatal("an unreleased hold was released")
	}
	// The hold row itself is untouched: only the day lane stopped reading it, so
	// every other lane and the delivery page keep refusing the same clip.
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

// TestNASCleanupDayHoldReleaseRefusesKeptRows: a live source, a rollback source,
// a Keep Everything clip, a keep-20 day and a Best-14 day each refuse the whole
// release, so one bad row releases nothing.
func TestNASCleanupDayHoldReleaseRefusesKeptRows(t *testing.T) {
	for _, tc := range []struct {
		name, day, generation, folder, stream string
	}{
		{name: "live source", day: "2026-08-26", generation: dayHoldLive},
		{name: "rollback source", day: "2026-08-26", generation: dayHoldRollback},
		{name: "keep-20 day", day: "2026-09-20", generation: dayHoldOld},
		{name: "best-14 day", day: "2026-09-19", generation: dayHoldOld},
	} {
		t.Run(tc.name, func(t *testing.T) {
			pool, exec := dayHoldFixture(t, map[int64]string{1: tc.generation})
			gssClip(t, exec, 1, tc.day, "103000", 100)
			load := dayHoldLoad(t, pool)
			digest := dayHoldDigest(load, 1)
			dayHoldRecord(t, exec, load, digest, 1)
			if _, err := pool.Exec(context.Background(), `INSERT INTO delivery_nas_source_hold_releases(clip_id,roster_sha256)
 SELECT id,$2 FROM unnest($1::bigint[]) id`, []int64{1}, digest); err == nil {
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
// stream's hold is released by nothing, whatever its generation and day.
func TestNASCleanupDayHoldReleaseRefusesKeepEverythingStream(t *testing.T) {
	pool, exec := dayHoldFixture(t, map[int64]string{1: dayHoldOld})
	// Stream 78 is Keep Everything (and owns dayFixtureKE's folder); its window
	// covers 2026-08-24..2026-09-12 in Asia/Seoul, so the day is outside keep-20
	// and the only refusal left is the stream's own keep-everything pin.
	exec(`INSERT INTO streams(id,provider,external_id,name,slug,source_url,recording_state,local_timezone,capture_type,source_family,execution_class,capture_family,expected_fps)
 VALUES(78,'test','78','ke','ke','https://storage.example.test','off','Asia/Seoul','hls','video_manifest','video_live','continuous_video',30)`)
	exec(`INSERT INTO recordings(id,account_id,storage_destination_id,name,stream_url,cron_expr,cron_timezone,status,stream_id,paused_at)
 VALUES(31,47,1,'ke','https://storage.example.test','* * * * *','Asia/Seoul','paused',78,now())`)
	exec(`INSERT INTO recording_clips(id,recording_id,storage_destination_id,endpoint,bucket,object_key,size_bytes,etag,sha256,
 fire_at,clip_start_at,clip_end_at,display_path) VALUES(1,31,1,'https://storage.example.test','fixture','obj-1',100,'etag',repeat('a',64),
 '2026-08-26 10:30+09','2026-08-26 10:30+09','2026-08-26 10:31+09',$1)`, dayPlazaDir(dayFixtureKE, dayDate("2026-08-26"))+"/"+dayPlazaName(dayDate("2026-08-26"), "103000"))
	load := dayHoldLoad(t, pool)
	digest := dayHoldDigest(load, 1)
	dayHoldRecord(t, exec, load, digest, 1)
	var refusal *string
	if err := pool.QueryRow(context.Background(),
		`SELECT refusal FROM delivery_nas_source_hold_release_checks WHERE clip_id=1`).Scan(&refusal); err != nil {
		t.Fatal(err)
	}
	if refusal == nil || !strings.Contains(*refusal, "Keep Everything") {
		t.Fatalf("a Keep Everything clip was eligible: %v", refusal)
	}
	if _, err := pool.Exec(context.Background(), `INSERT INTO delivery_nas_source_hold_releases(clip_id,roster_sha256)
 SELECT id,$2 FROM unnest($1::bigint[]) id`, []int64{1}, digest); err == nil {
		t.Fatal("a Keep Everything hold was released")
	}
}

// TestNASCleanupDayHoldReleaseIsAppendOnlyAndIdempotent: a released row cannot be
// rewritten or withdrawn, the same list re-run releases nothing new, and the
// same digest cannot be replayed against another load or generation pair.
func TestNASCleanupDayHoldReleaseIsAppendOnlyAndIdempotent(t *testing.T) {
	pool, exec := dayHoldFixture(t, map[int64]string{1: dayHoldOld})
	ctx := context.Background()
	gssClip(t, exec, 1, "2026-08-26", "103000", 100)
	load := dayHoldLoad(t, pool)
	digest := dayHoldDigest(load, 1)
	dayHoldRecord(t, exec, load, digest, 1)
	dayHoldRelease(exec, load, digest, 1)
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
	// Re-running the same list changes nothing and succeeds.
	before := 0
	if err := pool.QueryRow(ctx, `SELECT count(*) FROM delivery_nas_source_hold_releases`).Scan(&before); err != nil {
		t.Fatal(err)
	}
	dayHoldRecord(t, exec, load, digest, 1)
	exec(`INSERT INTO delivery_nas_source_hold_releases(clip_id,roster_sha256)
 SELECT id,$2 FROM unnest($1::bigint[]) id ON CONFLICT (clip_id) DO NOTHING`, []int64{1}, digest)
	after := 0
	if err := pool.QueryRow(ctx, `SELECT count(*) FROM delivery_nas_source_hold_releases`).Scan(&after); err != nil || after != before {
		t.Fatalf("re-running the same release changed the rows: %d -> %d %v", before, after, err)
	}
	// The same digest cannot be replayed under another load or generation pair:
	// the roster is what the owner approved, and it names the load in force.
	for name, sql := range map[string]string{
		"another load":       `INSERT INTO delivery_nas_source_hold_release_rosters(roster_sha256,gss_load_id,live_generation,rollback_generation,clips,decision) VALUES(repeat('d',64),$1,$2,$3,1,'other')`,
		"another live":       `INSERT INTO delivery_nas_source_hold_release_rosters(roster_sha256,gss_load_id,live_generation,rollback_generation,clips,decision) VALUES(repeat('e',64),$1,repeat('f',32),$3,1,'other')`,
	} {
		if _, err := pool.Exec(ctx, sql, load+1, dayHoldLive, dayHoldRollback); err == nil {
			t.Errorf("a roster for %s was recorded", name)
		}
	}
	// A row the checks refuse cannot be added to a recorded roster either.
	exec(`INSERT INTO recording_clips(id,recording_id,storage_destination_id,endpoint,bucket,object_key,size_bytes,etag,sha256,
 fire_at,clip_start_at,clip_end_at,display_path) VALUES(9,30,1,'https://storage.example.test','fixture','obj-9',100,'etag',repeat('a',64),
 '2026-08-26 10:30+09','2026-08-26 10:30+09','2026-08-26 10:31+09',$1)`,
		dayPlazaDir(dayFixtureFolder, dayDate("2026-08-26"))+"/"+dayPlazaName(dayDate("2026-08-26"), "103000"))
	exec(`INSERT INTO delivery_nas_source_holds(clip_id) VALUES(9)`)
	if _, err := pool.Exec(ctx, `INSERT INTO delivery_nas_source_hold_releases(clip_id,roster_sha256)
 SELECT id,$2 FROM unnest($1::bigint[]) id`, []int64{1, 9}, digest); err == nil {
		t.Fatal("an unattributed clip joined a recorded release")
	}
}
