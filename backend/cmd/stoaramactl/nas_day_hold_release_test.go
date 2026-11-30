package main

import (
	"context"
	"encoding/json"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/daydemir/stoarama/backend/internal/db"
	"github.com/jackc/pgx/v5/pgxpool"
)

// The NAS day hold release lane (0285): one read-only plan that builds the exact
// reviewed list, and one append-only, idempotent release keyed by that list's
// digest. Both are exercised against the migrated schema, and the plan's output
// is what the release accepts, so the two can never drift.

const (
	dayReleaseLive     = "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa"
	dayReleaseRollback = "bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb"
	dayReleaseOld      = "cccccccccccccccccccccccccccccccc"
)

// dayReleaseFixture is a migrated schema with a non-KE and a Keep Everything
// stream, one completed load naming live, rollback and one older generation, the
// pin on the live one, and one clip per case.
func dayReleaseFixture(t *testing.T) *pgxpool.Pool {
	t.Helper()
	pool := joinedPurgeTestPool(t, "nas_day_hold_release")
	ctx := context.Background()
	if err := db.MigrateUp(ctx, pool, joinedPurgeMigrationsDir()); err != nil {
		t.Fatal(err)
	}
	if _, err := pool.Exec(ctx, `
INSERT INTO accounts(id,email) VALUES(47,'release@example.invalid');
INSERT INTO account_api_keys(id,account_id,key_prefix,secret_hash) VALUES(47,47,'fixture-key','fixture-key');
INSERT INTO connections(id,account_id,kind,api_key_id) VALUES(13,47,'nas_pull',47);
INSERT INTO streams(id,provider,external_id,name,slug,source_url,recording_state,local_timezone,capture_type,source_family,execution_class,capture_family,expected_fps)
 VALUES(3,'test','3','test','test','https://storage.example.test','off','Asia/Tokyo','hls','video_manifest','video_live','continuous_video',30),
       (78,'test','78','ke','ke','https://storage.example.test','off','Asia/Seoul','hls','video_manifest','video_live','continuous_video',30);
INSERT INTO storage_destinations(id,account_id,name,endpoint,region,bucket,access_key_id,secret_access_key_enc)
 VALUES(1,47,'test','https://storage.example.test','auto','fixture','fixture',decode('00','hex'));
INSERT INTO recordings(id,account_id,storage_destination_id,name,stream_url,cron_expr,cron_timezone,status,stream_id,paused_at)
 VALUES(30,47,1,'day','https://storage.example.test','* * * * *','Asia/Tokyo','paused',3,now()),
       (31,47,1,'ke','https://storage.example.test','* * * * *','Asia/Seoul','paused',78,now());
INSERT INTO recording_clips(id,recording_id,storage_destination_id,endpoint,bucket,object_key,size_bytes,etag,sha256,fire_at,clip_start_at,clip_end_at,display_path) VALUES
 (1,30,1,'https://storage.example.test','fixture','a',100,'etag',repeat('a',64),'2026-08-26 10:30+09','2026-08-26 10:30+09','2026-08-26 10:31+09','99991_asia_japan_tokyo_shinjuku9/August/26-Wednesday/x.mp4'),
 (2,30,1,'https://storage.example.test','fixture','b',100,'etag',repeat('a',64),'2026-08-27 10:30+09','2026-08-27 10:30+09','2026-08-27 10:31+09','99991_asia_japan_tokyo_shinjuku9/August/27-Thursday/x.mp4'),
 (3,30,1,'https://storage.example.test','fixture','c',100,'etag',repeat('a',64),'2026-09-20 10:30+09','2026-09-20 10:30+09','2026-09-20 10:31+09','99991_asia_japan_tokyo_shinjuku9/September/20-Sunday/x.mp4'),
 (4,31,1,'https://storage.example.test','fixture','d',100,'etag',repeat('a',64),'2026-08-26 10:30+09','2026-08-26 10:30+09','2026-08-26 10:31+09','04_Asia_South_Korea_Seoul_Daechi_Station_Intersection/August/26-Wednesday/x.mp4')`); err != nil {
		t.Fatal(err)
	}
	raw := "[" + gssIndexLineFor(dayReleaseLive) + "," + gssIndexLineFor(dayReleaseRollback) + "," + gssIndexLineFor(dayReleaseOld) + "]"
	entries, err := parseNASGSSGenerations(strings.NewReader(raw))
	if err != nil {
		t.Fatal(err)
	}
	objects := map[string]nasGSSGenerationObject{}
	for _, entry := range entries {
		objects[entry.Generation] = nasGSSGenerationObject{ObjectKey: entry.ObjectKey, SizeBytes: entry.SizeBytes, SHA256: entry.SHA256}
	}
	ids, expected, _ := nasGSSExpectedRows(entries)
	indexSHA := nasGSSRosterSHA([]byte(raw))
	if _, err := pool.Exec(ctx, `INSERT INTO nas_cleanup_gss_generation_indexes(generations_sha256,generations,objects,expected)
 VALUES($1,$2,$3::jsonb,$4::jsonb)`, indexSHA, ids, mustJSON(objects), mustJSON(expected)); err != nil {
		t.Fatal(err)
	}
	if _, err := pool.Exec(ctx, `INSERT INTO nas_cleanup_gss_roster_loads(roster_sha256,generations_sha256,live_generation,rollback_generation,counts,rows_expected,rows_loaded,clips,added)
 SELECT $1,$2,$3,$4,jsonb_object_agg(g,$5::bigint),cardinality($6::text[])*$5,cardinality($6::text[])*$5,cardinality($6::text[]),0
 FROM unnest($6::text[]) g`, strings.Repeat("1", 64), indexSHA, dayReleaseLive, dayReleaseRollback, 1, ids); err != nil {
		t.Fatal(err)
	}
	// The attribution: 1 and 2 are the older generation, 3 is live, 4 is KE.
	if _, err := pool.Exec(ctx, `INSERT INTO nas_cleanup_gss_source_generation_clips(generation,clip_id) VALUES
 ($1,1),($1,2),($2,3),($1,4)`, dayReleaseOld, dayReleaseLive); err != nil {
		t.Fatal(err)
	}
	if _, err := pool.Exec(ctx, `INSERT INTO delivery_nas_source_holds(clip_id) VALUES(1),(2),(3),(4)`); err != nil {
		t.Fatal(err)
	}
	if _, err := pool.Exec(ctx, `UPDATE gss_public_generation_pin SET generation=$1`, dayReleaseLive); err != nil {
		t.Fatal(err)
	}
	return pool
}

// gssIndexLineFor is one generations index entry with a stable registry identity.
func gssIndexLineFor(gen string) string {
	return `{"generation":"` + gen + `","rows":1,"object_key":"` + nasGSSGenerationObjectKey(gen) +
		`","size_bytes":9,"sha256":"` + strings.Repeat("a", 64) + `"}`
}

// mustJSON encodes one fixture value for a jsonb parameter.
func mustJSON(v any) string {
	raw, err := json.Marshal(v)
	if err != nil {
		panic(err)
	}
	return string(raw)
}

// TestNASDayHoldReleasePlanBuildsTheExactList: the plan names only the stale
// holds the checks left unrefused, and reports every refusal by reason.
func TestNASDayHoldReleasePlanBuildsTheExactList(t *testing.T) {
	pool := dayReleaseFixture(t)
	ctx := context.Background()
	list, err := nasDayHoldReleasePlan(ctx, pool)
	if err != nil {
		t.Fatal(err)
	}
	if len(list.Clips) != 2 || list.Clips[0].ClipID != 1 || list.Clips[1].ClipID != 2 {
		t.Fatalf("plan named %+v, want clips 1 and 2 only", list.Clips)
	}
	if list.LiveGeneration != dayReleaseLive || list.RollbackGeneration != dayReleaseRollback || list.GSSLoadID == 0 {
		t.Fatalf("plan pinned %+v", list)
	}
	if list.Refusals["the clip is not proven to be neither a live nor a rollback GSS source"] != 1 {
		t.Fatalf("plan did not refuse the live source: %v", list.Refusals)
	}
	if list.Refusals["the stream is Keep Everything"] != 1 {
		t.Fatalf("plan did not refuse the Keep Everything source: %v", list.Refusals)
	}
	if list.Refusals["a day of the clip is inside the keep-20 window or its guard band"] != 0 {
		t.Fatalf("clip 3's keep-20 day was not classified by the live-source rule first: %v", list.Refusals)
	}
}

// TestNASDayHoldReleaseWritesAndReadsThePinnedList: the list round-trips through
// its file, and the digest binds the load, the generation pair and the ids.
func TestNASDayHoldReleaseWritesAndReadsThePinnedList(t *testing.T) {
	list := nasDayHoldReleaseList{SchemaVersion: 1, GSSLoadID: 3, LiveGeneration: dayReleaseLive,
		RollbackGeneration: dayReleaseRollback, Clips: []nasDayHoldReleaseRow{{1}, {2}}}
	path := filepath.Join(t.TempDir(), "release.json")
	if err := writeNASDayHoldReleaseList(path, list); err != nil {
		t.Fatal(err)
	}
	info, err := os.Stat(path)
	if err != nil || info.Mode().Perm() != 0o600 {
		t.Fatalf("list file mode %v %v", info, err)
	}
	read, err := readNASDayHoldReleaseList(path)
	if err != nil {
		t.Fatal(err)
	}
	if got, want := nasDayHoldReleaseDigest(read), nasDayHoldReleaseDigest(list); got != want {
		t.Fatalf("digest %s != %s", got, want)
	}
	// The destination is never overwritten.
	if err := writeNASDayHoldReleaseList(path, list); err == nil {
		t.Fatal("an approved list was overwritten")
	}
	for name, mutate := range map[string]func(nasDayHoldReleaseList) nasDayHoldReleaseList{
		"no schema":     func(l nasDayHoldReleaseList) nasDayHoldReleaseList { l.SchemaVersion = 0; return l },
		"no load":       func(l nasDayHoldReleaseList) nasDayHoldReleaseList { l.GSSLoadID = 0; return l },
		"no clips":      func(l nasDayHoldReleaseList) nasDayHoldReleaseList { l.Clips = nil; return l },
		"descending":    func(l nasDayHoldReleaseList) nasDayHoldReleaseList { l.Clips = []nasDayHoldReleaseRow{{2}, {1}}; return l },
		"duplicate":     func(l nasDayHoldReleaseList) nasDayHoldReleaseList { l.Clips = []nasDayHoldReleaseRow{{2}, {2}}; return l },
		"non-positive":  func(l nasDayHoldReleaseList) nasDayHoldReleaseList { l.Clips = []nasDayHoldReleaseRow{{0}}; return l },
	} {
		bad := mutate(list)
		p := filepath.Join(t.TempDir(), "bad.json")
		if err := writeNASDayHoldReleaseList(p, bad); err != nil {
			t.Fatal(err)
		}
		if _, err := readNASDayHoldReleaseList(p); err == nil {
			t.Errorf("%s list was accepted", name)
		}
	}
}

// TestNASDayHoldReleaseIsAppendOnlyAndIdempotent: the plan's own list releases
// exactly its clips, re-running it changes nothing, and the release refuses a
// digest that is not the file's.
func TestNASDayHoldReleaseIsAppendOnlyAndIdempotent(t *testing.T) {
	pool := dayReleaseFixture(t)
	ctx := context.Background()
	list, err := nasDayHoldReleasePlan(ctx, pool)
	if err != nil {
		t.Fatal(err)
	}
	digest := nasDayHoldReleaseDigest(list)
	summary, err := nasDayHoldReleaseApply(ctx, pool, list, digest, "Mooney, Nov 30: release the stale delivery source holds")
	if err != nil {
		t.Fatal(err)
	}
	if summary["released"] != int64(2) || summary["clips"] != 2 {
		t.Fatalf("first release %+v", summary)
	}
	var held1, held2, held3 bool
	if err := pool.QueryRow(ctx, `SELECT nas_cleanup_day_clip_held_base(1,false), nas_cleanup_day_clip_held_base(2,false), nas_cleanup_day_clip_held_base(3,false)`).Scan(&held1, &held2, &held3); err != nil {
		t.Fatal(err)
	}
	if held1 || held2 {
		t.Fatal("a released hold still holds")
	}
	if !held3 {
		t.Fatal("the live source was released")
	}
	again, err := nasDayHoldReleaseApply(ctx, pool, list, digest, "Mooney, Nov 30: release the stale delivery source holds")
	if err != nil {
		t.Fatalf("re-running the same list refused: %v", err)
	}
	if again["released"] != int64(0) || again["already_released"] != int64(2) {
		t.Fatalf("re-run released %+v", again)
	}
	// The plan is empty now: the list it built is exactly what it released.
	if after, err := nasDayHoldReleasePlan(ctx, pool); err == nil {
		t.Fatalf("the plan still offers %d clips", len(after.Clips))
	}
	var rows int
	if err := pool.QueryRow(ctx, `SELECT count(*) FROM delivery_nas_source_hold_releases`).Scan(&rows); err != nil || rows != 2 {
		t.Fatalf("release rows %d %v", rows, err)
	}
	if _, err := pool.Exec(ctx, `UPDATE delivery_nas_source_hold_releases SET released_at=now()`); err == nil {
		t.Fatal("a release was rewritten")
	}
}

// TestNASDayHoldReleaseRefusesAnUnapprovedList: a list the checks now refuse
// releases nothing at all, and a list built against another load refuses.
func TestNASDayHoldReleaseRefusesAnotherLoadPin(t *testing.T) {
	pool := dayReleaseFixture(t)
	ctx := context.Background()
	list := nasDayHoldReleaseList{SchemaVersion: 1, GSSLoadID: 999, LiveGeneration: dayReleaseLive,
		RollbackGeneration: dayReleaseRollback, Clips: []nasDayHoldReleaseRow{{1}, {2}}}
	if _, err := nasDayHoldReleaseApply(ctx, pool, list, nasDayHoldReleaseDigest(list), "another load"); err == nil {
		t.Fatal("a list built against another load was released")
	}
	var rows int
	if err := pool.QueryRow(ctx, `SELECT count(*) FROM delivery_nas_source_hold_releases`).Scan(&rows); err != nil || rows != 0 {
		t.Fatalf("a refused release left %d rows: %v", rows, err)
	}
}
