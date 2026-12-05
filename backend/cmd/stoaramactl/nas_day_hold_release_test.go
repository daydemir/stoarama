package main

import (
	"context"
	"encoding/json"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"fmt"

	"github.com/daydemir/stoarama/backend/internal/db"
	"github.com/jackc/pgx/v5/pgxpool"
)

// The NAS day hold release lane (0289): one read-only plan that builds the exact
// reviewed list, and one append-only, idempotent release keyed by that list's
// digest. The plan's output is what the release accepts, so the two cannot drift.

const (
	dayReleaseLive     = "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa"
	dayReleaseRollback = "bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb"
	dayReleaseOld      = "cccccccccccccccccccccccccccccccc"

	dayReleaseApprovedDir = "joined/nightly-collation-v2/objects/"
	dayReleaseOtherDir    = "joined/recovery-best14-20261125/objects/"
)

// dayReleaseBest14 records one completed authoritative Best-14 load (#704, 0287)
// on the real ledger tables the migrated schema already has, stamped with the
// generation the caller publishes (0290 makes that the authority). It never
// creates them: 0287 owns their shape, their append-only triggers and their
// ordering.
//
// 0290 refuses a pin movement to a generation with no completed load, so this
// must run before the pin is moved to that generation.
func dayReleaseBest14(t *testing.T, exec func(string, ...any), generation string) {
	t.Helper()
	exec(`INSERT INTO nas_cleanup_best14_loads(days_sha256,days,streams,generation)
 VALUES(repeat('0',64),28,2,$1)`, generation)
	exec(`INSERT INTO nas_cleanup_best14_days(load_id,stream_id,recording_id,local_date)
 SELECT (SELECT max(id) FROM nas_cleanup_best14_loads),3,30,(date '2026-09-19' + n) FROM generate_series(0,13) n`)
	// Stream 78 too, so its Keep Everything identity is the reason it refuses
	// rather than the live window not naming it at all.
	exec(`INSERT INTO nas_cleanup_best14_days(load_id,stream_id,recording_id,local_date)
 SELECT (SELECT max(id) FROM nas_cleanup_best14_loads),78,31,(date '2026-08-27' + n) FROM generate_series(0,13) n`)
}

// dayReleaseFixture is a migrated schema with a non-Keep-Everything and a Keep
// Everything stream, one completed load naming live, rollback and one older
// generation, the pin on the live one, the Best-14 ledger, and one clip per case.
func dayReleaseFixture(t *testing.T) *pgxpool.Pool {
	t.Helper()
	pool := joinedPurgeTestPool(t, "nas_day_hold_release")
	ctx := context.Background()
	if err := db.MigrateUp(ctx, pool, joinedPurgeMigrationsDir()); err != nil {
		t.Fatal(err)
	}
	exec := func(sql string, args ...any) {
		t.Helper()
		if _, err := pool.Exec(ctx, sql, args...); err != nil {
			t.Fatal(err)
		}
	}
	// 0289 reads #704's ledger (0287). Until that lands on main this schema has
	// no ledger at all, and every release must refuse; the ledger-backed cases
	// run on the stacked order once 0287 is present.
	if !tableExists(t, pool, "nas_cleanup_best14_days") {
		t.Skip("the authoritative Best-14 ledger (0287, #704) is not applied on this base yet")
	}
	exec(`INSERT INTO accounts(id,email) VALUES(47,'release@example.invalid')`)
	exec(`INSERT INTO account_api_keys(id,account_id,key_prefix,secret_hash) VALUES(47,47,'fixture-key','fixture-key')`)
	exec(`INSERT INTO connections(id,account_id,kind,api_key_id) VALUES(13,47,'nas_pull',47)`)
	exec(`INSERT INTO streams(id,provider,external_id,name,slug,source_url,recording_state,local_timezone,capture_type,source_family,execution_class,capture_family,expected_fps)
 VALUES(3,'test','3','test','test','https://storage.example.test','off','Asia/Tokyo','hls','video_manifest','video_live','continuous_video',30),
       (78,'test','78','ke','ke','https://storage.example.test','off','Asia/Seoul','hls','video_manifest','video_live','continuous_video',30)`)
	exec(`INSERT INTO storage_destinations(id,account_id,name,endpoint,region,bucket,access_key_id,secret_access_key_enc)
 VALUES(1,47,'test','https://storage.example.test','auto','fixture','fixture',decode('00','hex'))`)
	exec(`INSERT INTO recordings(id,account_id,storage_destination_id,name,stream_url,cron_expr,cron_timezone,status,stream_id,paused_at)
 VALUES(30,47,1,'day','https://storage.example.test','* * * * *','Asia/Tokyo','paused',3,now()),
       (31,47,1,'ke','https://storage.example.test','* * * * *','Asia/Seoul','paused',78,now())`)
	exec(`INSERT INTO recording_clips(id,recording_id,storage_destination_id,endpoint,bucket,object_key,size_bytes,etag,sha256,fire_at,clip_start_at,clip_end_at,display_path) VALUES
 (1,30,1,'https://storage.example.test','fixture','a',100,'etag',repeat('a',64),'2026-08-26 10:30+09','2026-08-26 10:30+09','2026-08-26 10:31+09','99991_asia_japan_tokyo_shinjuku9/August/26-Wednesday/x.mp4'),
 (2,30,1,'https://storage.example.test','fixture','b',100,'etag',repeat('a',64),'2026-08-27 10:30+09','2026-08-27 10:30+09','2026-08-27 10:31+09','99991_asia_japan_tokyo_shinjuku9/August/27-Thursday/x.mp4'),
 (3,30,1,'https://storage.example.test','fixture','c',100,'etag',repeat('a',64),'2026-09-20 10:30+09','2026-09-20 10:30+09','2026-09-20 10:31+09','99991_asia_japan_tokyo_shinjuku9/September/20-Sunday/x.mp4'),
 (4,31,1,'https://storage.example.test','fixture','d',100,'etag',repeat('a',64),'2026-08-26 10:30+09','2026-08-26 10:30+09','2026-08-26 10:31+09','04_Asia_South_Korea_Seoul_Daechi_Station_Intersection/August/26-Wednesday/x.mp4')`)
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
	exec(`INSERT INTO nas_cleanup_gss_generation_indexes(generations_sha256,generations,objects,expected)
 VALUES($1,$2,$3::jsonb,$4::jsonb)`, indexSHA, ids, mustJSON(objects), mustJSON(expected))
	exec(`INSERT INTO nas_cleanup_gss_roster_loads(roster_sha256,generations_sha256,live_generation,rollback_generation,counts,rows_expected,rows_loaded,clips,added)
 SELECT $1,$2,$3,$4,jsonb_object_agg(g,$5::bigint),cardinality($6::text[])*$5,cardinality($6::text[])*$5,cardinality($6::text[]),0
 FROM unnest($6::text[]) g`, strings.Repeat("1", 64), indexSHA, dayReleaseLive, dayReleaseRollback, 1, ids)
	// 1 and 2 are the older generation, 3 is live, 4 is the KE stream's.
	exec(`INSERT INTO nas_cleanup_gss_source_generation_clips(generation,clip_id) VALUES
 ($1,1),($1,2),($2,3),($1,4)`, dayReleaseOld, dayReleaseLive)
	// The identity is final before the hold: 0189 makes a clip's object key
	// immutable while it carries one. Each clip keeps a real RAW key; the hold it
	// causes is the sole approved stitched output that names it a source, and
	// that output is a real delivery keep hold - exactly 0189's own contributors.
	for _, clip := range []int64{1, 2, 3, 4} {
		exec(`UPDATE recording_clips SET object_key=$1||id||'.mp4' WHERE id=$2`, "raw/stream/19/clip-", clip)
		dir := dayReleaseApprovedDir
		if clip == 1 {
			dir = dayReleaseOtherDir
		}
		dayReleaseHeldOutput(t, exec, clip, dir)
	}
	// 0290 refuses a pin movement to a generation with no completed ledger load,
	// so the candidate's load lands first and the pin moves after it - the exact
	// order publication must use.
	dayReleaseBest14(t, exec, dayReleaseLive)
	exec(`UPDATE gss_public_generation_pin SET generation=$1`, dayReleaseLive)
	return pool
}

// dayReleaseHeldOutput gives one clip exactly the hold 0189's middle contributor
// forms: a stitched output naming it a source, whose object key is itself a
// delivery keep hold. That output is the sole object that protects the raw clip.
func dayReleaseHeldOutput(t *testing.T, exec func(string, ...any), clip int64, dir string) {
	t.Helper()
	key := dir + fmt.Sprintf("%064d", clip) + ".mp4"
	exec(`INSERT INTO recording_collation_hours(id,hour_id,batch_id,generation,recording_id,local_date,delivery_hour,status,
 manifest_object_key,manifest_sha256,manifest,source_clip_count,included_clip_count,excluded_clip_count,join_count,split_count)
 VALUES($1,$2,'fixture',2,30,'2026-08-26',$4,'collated',$3,repeat('a',64),'{}'::jsonb,1,1,0,0,0)`,
		clip+1000, fmt.Sprintf("fixture__recording-30__date-2026-08-26__hour-%02d__generation-%d", clip, clip+2),
		fmt.Sprintf("fixture/manifest-%d.json", clip), clip)
	exec(`INSERT INTO recording_collation_outputs(id,collation_hour_id,part,parts,nas_relative_path,object_key,sha256,size_bytes,start_at,end_at,source_clip_ids,r2_verified_at)
 VALUES($1,$2,1,1,$3,$4,repeat('b',64),100,'2026-08-26 10:30+09','2026-08-26 10:31+09',ARRAY[$5::bigint],now())`,
		clip+2000, clip+1000, fmt.Sprintf("out/%d.mp4", clip), key, clip)
	exec(`INSERT INTO delivery_keep_holds(bucket,object_key,etag,size_bytes,recording_id,kind,sha256,relative_path)
 VALUES('fixture',$1,'etag',100,30,'video_collated',repeat('c',64),$2)`, key, fmt.Sprintf("out/%d.mp4", clip))
	// The hold the day lane reads is the one 0189's refresh would record.
	exec(`INSERT INTO delivery_nas_source_holds(clip_id) VALUES($1) ON CONFLICT DO NOTHING`, clip)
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

// TestNASDayHoldReleasePlanBuildsTheExactList: the plan names only the stale,
// approved holds the checks left unrefused and reports every refusal by reason.
func TestNASDayHoldReleasePlanBuildsTheExactList(t *testing.T) {
	pool := dayReleaseFixture(t)
	list, err := nasDayHoldReleasePlan(context.Background(), pool)
	if err != nil {
		t.Fatal(err)
	}
	if len(list.Clips) != 1 || list.Clips[0].ClipID != 2 {
		t.Fatalf("plan named %+v, want clip 2 only", list.Clips)
	}
	if list.Refusals["a source object is outside the approved delivery generations"] != 1 {
		t.Fatalf("plan did not refuse the unrelated source: %v", list.Refusals)
	}
	if list.Refusals["the clip is not proven to be neither a live nor a rollback GSS source"] != 1 {
		t.Fatalf("plan did not refuse the live source: %v", list.Refusals)
	}
	if list.Refusals["the stream is Keep Everything"] != 1 {
		t.Fatalf("plan did not refuse the Keep Everything source: %v", list.Refusals)
	}
}

// TestNASDayHoldReleaseWritesAndReadsThePinnedList: the list round-trips at 0600,
// is never overwritten, and refuses every malformed row set.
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
	if _, err := readNASDayHoldReleaseList(path); err != nil {
		t.Fatal(err)
	}
	if err := writeNASDayHoldReleaseList(path, list); err == nil {
		t.Fatal("an approved list was overwritten")
	}
	for name, mutate := range map[string]func(nasDayHoldReleaseList) nasDayHoldReleaseList{
		"no schema": func(l nasDayHoldReleaseList) nasDayHoldReleaseList { l.SchemaVersion = 0; return l },
		"no load":   func(l nasDayHoldReleaseList) nasDayHoldReleaseList { l.GSSLoadID = 0; return l },
		"no clips":  func(l nasDayHoldReleaseList) nasDayHoldReleaseList { l.Clips = nil; return l },
		"descending": func(l nasDayHoldReleaseList) nasDayHoldReleaseList {
			l.Clips = []nasDayHoldReleaseRow{{2}, {1}}
			return l
		},
		"duplicate": func(l nasDayHoldReleaseList) nasDayHoldReleaseList {
			l.Clips = []nasDayHoldReleaseRow{{2}, {2}}
			return l
		},
		"non-positive": func(l nasDayHoldReleaseList) nasDayHoldReleaseList { l.Clips = []nasDayHoldReleaseRow{{0}}; return l },
	} {
		p := filepath.Join(t.TempDir(), "bad.json")
		if err := writeNASDayHoldReleaseList(p, mutate(list)); err != nil {
			t.Fatal(err)
		}
		if _, err := readNASDayHoldReleaseList(p); err == nil {
			t.Errorf("%s list was accepted", name)
		}
	}
}

// TestNASDayHoldReleaseIsAppendOnlyAndIdempotent: the plan's own list releases
// exactly its clips, re-running it changes nothing, the row set is bound to the
// digest and not a count, and a list built against another load refuses.
func TestNASDayHoldReleaseIsAppendOnlyAndIdempotent(t *testing.T) {
	pool := dayReleaseFixture(t)
	ctx := context.Background()
	list, err := nasDayHoldReleasePlan(ctx, pool)
	if err != nil {
		t.Fatal(err)
	}
	canonical, _ := nasDayHoldReleaseCanonical([]int64{2})
	digest := nasDayHoldReleaseDigest(canonical)
	summary, err := nasDayHoldReleaseApply(ctx, pool, list, digest, "Mooney, Nov 30: release the stale delivery source holds")
	if err != nil {
		t.Fatal(err)
	}
	if summary["released"] != int64(1) || summary["clips"] != 1 {
		t.Fatalf("first release %+v", summary)
	}
	var held1, held2, held3 bool
	if err := pool.QueryRow(ctx, `SELECT nas_cleanup_day_clip_held_base(1,false), nas_cleanup_day_clip_held_base(2,false), nas_cleanup_day_clip_held_base(3,false)`).Scan(&held1, &held2, &held3); err != nil {
		t.Fatal(err)
	}
	if held2 {
		t.Fatal("the released hold still holds")
	}
	if !held1 || !held3 {
		t.Fatal("an unapproved or live source was released")
	}
	again, err := nasDayHoldReleaseApply(ctx, pool, list, digest, "Mooney, Nov 30: release the stale delivery source holds")
	if err != nil {
		t.Fatalf("re-running the same list refused: %v", err)
	}
	if again["released"] != int64(0) || again["already_released"] != int64(1) {
		t.Fatalf("re-run released %+v", again)
	}
	// A digest that is not the row set's own refuses, as does another load.
	if _, err := nasDayHoldReleaseApply(ctx, pool, list, strings.Repeat("e", 64), "wrong digest"); err == nil {
		t.Fatal("a list whose digest is not its rows was released")
	}
	other := list
	other.GSSLoadID = 999
	if _, err := nasDayHoldReleaseApply(ctx, pool, other, digest, "another load"); err == nil {
		t.Fatal("a list built against another load was released")
	}
	// A subset or superset of the recorded rows cannot be released under it.
	if err := dayReleaseRawInsert(ctx, pool, digest, 2, 1); err == nil {
		t.Fatal("a superset under the recorded roster was released")
	}
}

// dayReleaseRawInsert writes one release statement directly, so the tests can
// exercise a row set that differs from a recorded roster.
func dayReleaseRawInsert(ctx context.Context, pool *pgxpool.Pool, digest string, clips ...int64) error {
	_, err := pool.Exec(ctx, `INSERT INTO delivery_nas_source_hold_releases(clip_id,roster_sha256)
 SELECT id,$2 FROM unnest($1::bigint[]) id ON CONFLICT (clip_id) DO NOTHING`, clips, digest)
	return err
}

// tableExists reports whether one relation is visible in the schema under test.
func tableExists(t *testing.T, pool *pgxpool.Pool, name string) bool {
	t.Helper()
	var exists bool
	if err := pool.QueryRow(context.Background(), `SELECT to_regclass($1) IS NOT NULL`, name).Scan(&exists); err != nil {
		t.Fatal(err)
	}
	return exists
}
