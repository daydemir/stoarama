package api

import (
	"context"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/daydemir/stoarama/backend/internal/db"
)

// 0288 moved 0236's raw/joined span and stitch-scope predicates onto
// nas_media_keep20_effective_windows. That view is one row per pinned stream
// (`FROM nas_media_keep20_windows w LEFT JOIN ledger l`), so it has a row even
// with an empty ledger - and the rewritten predicates lost 0236's
// `AND NOT keep_everything`. A Keep Everything stream then admitted raw and
// joined delivery and NAS stitch scopes before any ledger load and for days no
// ledger named, widening 0245's deliberate split (Keep Everything reaches the
// NAS only as collated output and R2->NAS copy items).
//
// This pins the exact split on both sides of the ledger: empty (the state a
// fresh deploy is in until a load lands) and populated (where 0288's widening
// may move an edge but must not change who is admitted).
func TestNASKeep20EffectiveWindowsPreserveKeepEverythingExclusions(t *testing.T) {
	// Exercise the historical 0288 window before the 0290 ledger cutover.
	pool := dayTestPoolMigratedThrough(t, "0290_")
	ctx := context.Background()
	exec := func(sql string, args ...any) {
		t.Helper()
		if _, err := pool.Exec(ctx, sql, args...); err != nil {
			t.Fatalf("%v\n%s", err, sql)
		}
	}
	// dayFixture's seeds, without its Best-14 load: the empty ledger is the state
	// this test starts in.
	exec(`
INSERT INTO accounts(id,email) VALUES(47,'nas-day@example.invalid');
INSERT INTO account_api_keys(id,account_id,key_prefix,secret_hash) VALUES(47,47,'fixture-key','fixture-key');
INSERT INTO connections(id,account_id,kind,api_key_id) VALUES(13,47,'nas_pull',47);
INSERT INTO streams(id,provider,external_id,name,slug,source_url,recording_state,local_timezone,capture_type,source_family,execution_class,capture_family,expected_fps)
 VALUES(3,'test','3','test','test','https://storage.example.test','off','Asia/Tokyo','hls','video_manifest','video_live','continuous_video',30);
INSERT INTO storage_destinations(id,account_id,name,endpoint,region,bucket,access_key_id,secret_access_key_enc)
 VALUES(1,47,'test','https://storage.example.test','auto','fixture','fixture',decode('00','hex'));
INSERT INTO recordings(id,account_id,storage_destination_id,name,stream_url,cron_expr,cron_timezone,status,stream_id,paused_at)
 VALUES(30,47,1,'test','https://storage.example.test','* * * * *','Asia/Tokyo','paused',3,now());`)

	// Stream 3 is a normal Tokyo stream; 78 is Keep Everything in Seoul. Both are
	// pinned, so the effective view has a row for each whether or not a ledger
	// load exists.
	exec(`INSERT INTO streams(id,provider,external_id,name,slug,source_url,recording_state,local_timezone,capture_type,source_family,execution_class,capture_family,expected_fps)
 VALUES(78,'test','78','ke','ke','https://storage.example.test','off','Asia/Seoul','hls','video_manifest','video_live','continuous_video',30)
 ON CONFLICT (id) DO NOTHING`)
	exec(`INSERT INTO recordings(id,account_id,storage_destination_id,name,stream_url,cron_expr,cron_timezone,status,stream_id,paused_at)
 VALUES(31,47,1,'seoul-ke','https://storage.example.test','* * * * *','Asia/Seoul','paused',78,now()) ON CONFLICT DO NOTHING`)

	// The epoch is what makes nas_delivery_allowed consult the keep-20 predicates at
	// all; without it the delivery check falls back to the historical 28-day fence.
	// Activation requires the delivery fence, exactly as dayFixture arranges it.
	tx, err := pool.Begin(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if err = ActivateNASDeliveryFence(ctx, tx); err != nil {
		t.Fatal(err)
	}
	if err = tx.Commit(ctx); err != nil {
		t.Fatal(err)
	}
	exec(`SELECT activate_nas_media_keep20($1,'')`, cleanupPolicySHA)

	seoul, err := time.LoadLocation("Asia/Seoul")
	if err != nil {
		t.Fatal(err)
	}
	tokyo, err := time.LoadLocation("Asia/Tokyo")
	if err != nil {
		t.Fatal(err)
	}
	day := func(loc *time.Location, y int, m time.Month, d int) (time.Time, time.Time) {
		start := time.Date(y, m, d, 0, 0, 0, 0, loc)
		return start, start.Add(24 * time.Hour)
	}
	// A day inside each stream's pinned window (0236 manifest): stream 3 keeps
	// Tokyo [2026-09-16, 2026-10-06), stream 78 Seoul [2026-08-24, 2026-09-13).
	inside3 := func() (time.Time, time.Time) { return day(tokyo, 2026, 9, 20) }
	inside78 := func() (time.Time, time.Time) { return day(seoul, 2026, 9, 1) }

	span := func(stream int64, loc *time.Location, start, end time.Time) int {
		t.Helper()
		var v int
		if err := pool.QueryRow(ctx, `SELECT nas_media_keep20_span($1,$2,$3,$4)`,
			stream, loc.String(), start, end).Scan(&v); err != nil {
			t.Fatal(err)
		}
		return v
	}
	pinnedSpan := func(stream int64, loc *time.Location, start, end time.Time) int {
		t.Helper()
		var v int
		if err := pool.QueryRow(ctx, `SELECT nas_media_keep20_pinned_span($1,$2,$3,$4)`,
			stream, loc.String(), start, end).Scan(&v); err != nil {
			t.Fatal(err)
		}
		return v
	}
	scope := func(stream int64, start, end time.Time) bool {
		t.Helper()
		var v bool
		if err := pool.QueryRow(ctx, `SELECT nas_media_keep20_scope($1,$2,$3)`,
			stream, start, end).Scan(&v); err != nil {
			t.Fatal(err)
		}
		return v
	}
	copyItem := func(stream int64, start, end time.Time) bool {
		t.Helper()
		var v bool
		if err := pool.QueryRow(ctx, `SELECT nas_media_keep20_copy_item(jsonb_build_object(
  'stream_id',$1::bigint,'start_at',$2::timestamptz,'end_at',$3::timestamptz))`,
			stream, start, end).Scan(&v); err != nil {
			t.Fatal(err)
		}
		return v
	}
	// checkSplit asserts the 0236/0245 split for one interval. Each stream is
	// probed on an interval inside its own pinned window: stream 3 (Tokyo, not
	// Keep Everything) answers in-window on all four predicates; stream 78 (Seoul,
	// Keep Everything) answers 0236's "no window" (0, never 1) on raw/joined span
	// and refuses the stitch scope, while keeping 0245's collated span and copy.
	checkSplit := func(when string, normalStart, normalEnd, keStart, keEnd time.Time) {
		t.Helper()
		if got := span(3, tokyo, normalStart, normalEnd); got != 1 {
			t.Fatalf("%s: non-KE raw span = %d, want 1", when, got)
		}
		if got := pinnedSpan(3, tokyo, normalStart, normalEnd); got != 1 {
			t.Fatalf("%s: non-KE collated span = %d, want 1", when, got)
		}
		if !scope(3, normalStart, normalEnd) {
			t.Fatalf("%s: non-KE stitch scope refused", when)
		}
		if !copyItem(3, normalStart, normalEnd) {
			t.Fatalf("%s: non-KE copy refused", when)
		}
		// Keep Everything is refused raw/joined and scope. 0236 answered 0 here
		// because no window matched the stream at all; the effective view has a
		// row for every pinned stream, so the exclusion has to keep answering 0.
		if got := span(78, seoul, keStart, keEnd); got != 0 {
			t.Fatalf("%s: KE raw span = %d, must never admit Keep Everything", when, got)
		}
		if scope(78, keStart, keEnd) {
			t.Fatalf("%s: KE stitch scope admitted Keep Everything", when)
		}
		// ...and keeps 0245's collated and copy admission.
		if got := pinnedSpan(78, seoul, keStart, keEnd); got != 1 {
			t.Fatalf("%s: KE collated span = %d, want 1 (0245)", when, got)
		}
		if !copyItem(78, keStart, keEnd) {
			t.Fatalf("%s: KE copy item refused (0245 admits it)", when)
		}
	}

	// 1) Empty ledger: a fresh deploy, before any Best-14 load lands. This is the
	// window in which 0288 admitted Keep Everything raw footage.
	var loads int
	if err := pool.QueryRow(ctx, `SELECT count(*) FROM nas_cleanup_best14_loads`).Scan(&loads); err != nil {
		t.Fatal(err)
	}
	if loads != 0 {
		t.Fatalf("fixture expects an empty ledger, found %d loads", loads)
	}
	s3, e3 := inside3()
	s78, e78 := inside78()
	checkSplit("empty ledger", s3, e3, s78, e78)

	// 2) Populated ledger. Stream 78's ledger days sit outside its pinned window,
	// so 0288's widening moves its effective edges. That must move the collated
	// and copy edges (0245) without ever admitting the KE stream to raw/joined
	// or scope (0236).
	exec(`INSERT INTO nas_cleanup_best14_loads(days_sha256,days,streams) VALUES(repeat('0',64),28,2)`)
	exec(`INSERT INTO nas_cleanup_best14_days(load_id,stream_id,recording_id,local_date)
 SELECT (SELECT max(id) FROM nas_cleanup_best14_loads),78,31,date '2026-09-20' + n FROM generate_series(0,13) n`)
	exec(`INSERT INTO nas_cleanup_best14_days(load_id,stream_id,recording_id,local_date)
 SELECT (SELECT max(id) FROM nas_cleanup_best14_loads),3,30,date '2026-09-19' + n FROM generate_series(0,13) n`)

	// The ledger-named KE days are now inside the effective window: collated and
	// copy admit them, raw and scope still do not.
	keWidenedStart := time.Date(2026, 9, 20, 0, 0, 0, 0, seoul)
	keWidenedEnd := keWidenedStart.Add(time.Hour)
	if got := pinnedSpan(78, seoul, keWidenedStart, keWidenedEnd); got != 1 {
		t.Fatalf("widened KE day refused a collated span: %d", got)
	}
	if !copyItem(78, keWidenedStart, keWidenedEnd) {
		t.Fatal("widened KE day refused a copy item")
	}
	if got := span(78, seoul, keWidenedStart, keWidenedEnd); got != 0 {
		t.Fatalf("widened KE day admitted to raw span: %d", got)
	}
	if scope(78, keWidenedStart, keWidenedEnd) {
		t.Fatal("widened KE day admitted to stitch scope")
	}
	// A day outside every effective window for all four predicates. The widening
	// moved 78's edges out to its ledger, so the day has to be before the pinned
	// start (2026-08-24 Seoul), not merely before the ledger.
	beforeWidening := time.Date(2026, 8, 20, 0, 0, 0, 0, seoul)
	if got := pinnedSpan(78, seoul, beforeWidening, beforeWidening.Add(time.Hour)); got != -1 {
		t.Fatalf("day before the widening got a collated span: %d", got)
	}
	if copyItem(78, beforeWidening, beforeWidening.Add(time.Hour)) {
		t.Fatal("day before the widening got a copy item")
	}
	// Stream 3 is not Keep Everything, so the widened edges stay available to
	// every predicate, including the ledger day the pin did not cover.
	early3 := time.Date(2026, 9, 19, 12, 0, 0, 0, tokyo)
	checkSplit("populated ledger", early3, early3.Add(time.Hour), keWidenedStart, keWidenedEnd)

	// 3) The predicates are the ones the guards and delivery actually call, so
	// drive the two real admission surfaces for Keep Everything and require the
	// refusal. A copy item is admitted by 0245's predicate...
	if _, err := pool.Exec(ctx, `INSERT INTO nas_r2_copy_items(connection_id,kind,source_id,manifest_sha256,policy_sha256,state,item)
 VALUES(13,'collated',78001,repeat('a',64),repeat('a',64),'pending',
 jsonb_build_object('stream_id',78,'start_at',$1::timestamptz,'end_at',$2::timestamptz))`,
		keWidenedStart, keWidenedEnd); err != nil {
		t.Fatalf("0245 copy admission refused a KE ledger day: %v", err)
	}
	// ...while a stitch scope on the same KE day is refused by 0236's scope guard.
	if _, err := pool.Exec(ctx, `INSERT INTO nas_stitch_scopes(stream_id,start_at,end_at,paused,approved_until)
 VALUES(78,$1,$2,false,now()+interval '1 hour')`, keWidenedStart, keWidenedEnd); err == nil {
		t.Fatal("the stitch scope guard admitted a Keep Everything day")
	}

	// 4) Raw and joined delivery consult nas_delivery_allowed. A KE clip in its
	// own pinned window must stay refused, and its collated output must pass.
	exec(`INSERT INTO recording_clips(id,recording_id,storage_destination_id,endpoint,bucket,object_key,size_bytes,etag,sha256,
 fire_at,clip_start_at,clip_end_at,display_path,purged_at)
 VALUES(7000078,31,1,'https://storage.example.test','fixture','ke-clip',10,'etag',repeat('a',64),
 $1,$1,$2,'ke/78.mp4',now())`, keWidenedStart, keWidenedEnd)
	exec(`INSERT INTO recording_collation_hours(id,hour_id,batch_id,generation,recording_id,local_date,delivery_hour,status,
 manifest_object_key,manifest_sha256,manifest,source_clip_count,included_clip_count,excluded_clip_count,join_count,split_count)
 VALUES(78,'ke__recording-31__date-2026-09-20__hour-01__generation-2','ke',2,31,'2026-09-20',1,'collated',
 'joined/ke/manifest.json',repeat('b',64),'{}',1,1,0,0,0)`)
	exec(`INSERT INTO recording_collation_outputs(id,collation_hour_id,part,parts,object_key,nas_relative_path,size_bytes,sha256,
 start_at,end_at,source_clip_ids,r2_verified_at)
 VALUES(78001,78,1,1,'joined/ke/objects/'||repeat('c',64)||'.mp4','ke/78001.mp4',10,repeat('c',64),
 $1,$2,ARRAY[7000078]::bigint[],$2)`, keWidenedStart, keWidenedEnd)

	var rawAllowed, collatedAllowed bool
	if err := pool.QueryRow(ctx, `SELECT nas_delivery_allowed(13,'raw',7000078),
 nas_delivery_allowed(13,'collated',78001)`).Scan(&rawAllowed, &collatedAllowed); err != nil {
		t.Fatal(err)
	}
	if rawAllowed {
		t.Fatal("nas_delivery_allowed admitted a Keep Everything raw clip")
	}
	if !collatedAllowed {
		t.Fatal("nas_delivery_allowed refused a Keep Everything collated output (0245)")
	}

	// 5) The controller's raw work-window view still excludes Keep Everything.
	var keInWorkWindows bool
	if err := pool.QueryRow(ctx, `SELECT EXISTS(SELECT 1 FROM nas_delivery_work_windows WHERE stream_id=78)`).
		Scan(&keInWorkWindows); err != nil {
		t.Fatal(err)
	}
	if keInWorkWindows {
		t.Fatal("nas_delivery_work_windows admits a Keep Everything stream to the raw lane")
	}
}

// 0291 exists because MigrateUp skips an already-recorded version. A schema that
// recorded the original 0288 keeps the widened Keep Everything admission unless
// 0291 restates the two predicates. This proves the repair file stands alone:
// applied on its own, over a schema where 0288 is already applied, it restores
// the exclusion and leaves 0245's collated and copy admission intact.
func TestKeep20ExclusionRepairIsSelfContained(t *testing.T) {
	// Exercise the historical 0288 window before the 0290 ledger cutover.
	pool := dayTestPoolMigratedThrough(t, "0290_")
	ctx := context.Background()
	exec := func(sql string, args ...any) {
		t.Helper()
		if _, err := pool.Exec(ctx, sql, args...); err != nil {
			t.Fatalf("%v\n%s", err, sql)
		}
	}
	exec(`INSERT INTO streams(id,provider,external_id,name,slug,source_url,recording_state,local_timezone,capture_type,source_family,execution_class,capture_family,expected_fps)
 VALUES(78,'test','78','ke','ke','https://storage.example.test','off','Asia/Seoul','hls','video_manifest','video_live','continuous_video',30)
 ON CONFLICT (id) DO NOTHING`)

	seoul, err := time.LoadLocation("Asia/Seoul")
	if err != nil {
		t.Fatal(err)
	}
	start := time.Date(2026, 9, 1, 0, 0, 0, 0, seoul)
	end := start.Add(time.Hour)

	// Simulate the recorded-but-unrepaired state: the two predicates as 0288
	// originally wrote them, without the exclusion.
	exec(`CREATE OR REPLACE FUNCTION nas_media_keep20_span(stream bigint,tz text,a timestamptz,b timestamptz) RETURNS integer LANGUAGE sql STABLE AS $$
 SELECT coalesce((SELECT CASE WHEN a IS NULL OR b IS NULL OR b<=a OR a<'2020-01-01' OR b>='2028-01-01'
  OR timezone<>tz OR tz IS NULL THEN 0
 WHEN a<end_at_effective AND b>start_at_effective THEN 1 ELSE -1 END
 FROM nas_media_keep20_effective_windows WHERE stream_id=stream),0)
$$`)
	exec(`CREATE OR REPLACE FUNCTION nas_media_keep20_scope(stream bigint,a timestamptz,b timestamptz) RETURNS boolean LANGUAGE sql STABLE AS $$
 SELECT EXISTS(SELECT 1 FROM nas_media_keep20_effective_windows w
  WHERE w.stream_id=stream AND a>=w.start_at_effective AND b<=w.end_at_effective AND b>a)
$$`)
	var leaked int
	if err := pool.QueryRow(ctx, `SELECT nas_media_keep20_span(78,'Asia/Seoul',$1,$2)`, start, end).Scan(&leaked); err != nil {
		t.Fatal(err)
	}
	if leaked != 1 {
		t.Fatalf("the simulated pre-repair 0288 does not reproduce the leak: span=%d", leaked)
	}

	repair, err := os.ReadFile("../../../infra/sql/migrations/0291_keep20_effective_preserves_ke_exclusions.sql")
	if err != nil {
		t.Fatal(err)
	}
	if _, err := pool.Exec(ctx, string(repair)); err != nil {
		t.Fatal(err)
	}

	var span, pinned int
	var scoped, copied bool
	if err := pool.QueryRow(ctx, `SELECT nas_media_keep20_span(78,'Asia/Seoul',$1,$2),
 nas_media_keep20_pinned_span(78,'Asia/Seoul',$1,$2),nas_media_keep20_scope(78,$1,$2),
 nas_media_keep20_copy_item(jsonb_build_object('stream_id',78,'start_at',$1::timestamptz,'end_at',$2::timestamptz))`,
		start, end).Scan(&span, &pinned, &scoped, &copied); err != nil {
		t.Fatal(err)
	}
	if span != 0 {
		t.Fatalf("0291 left the Keep Everything raw span at %d", span)
	}
	if scoped {
		t.Fatal("0291 left the Keep Everything stitch scope admitted")
	}
	if pinned != 1 {
		t.Fatalf("0291 changed 0245's collated span: %d", pinned)
	}
	if !copied {
		t.Fatal("0291 changed 0245's copy admission")
	}

	// It is idempotent: applying it over the repaired schema changes nothing.
	if _, err := pool.Exec(ctx, string(repair)); err != nil {
		t.Fatalf("0291 is not re-appliable: %v", err)
	}
	var body string
	if err := pool.QueryRow(ctx, `SELECT prosrc FROM pg_proc WHERE proname='nas_media_keep20_span'`).Scan(&body); err != nil {
		t.Fatal(err)
	}
	if !strings.Contains(body, "NOT keep_everything") {
		t.Fatalf("0291's span lost the exclusion:\n%s", body)
	}

	// #705's 0290 restates the same two predicates "byte-identical to 0288's",
	// which is to say without the exclusion. It sorts after 0288 and would undo
	// the correction on a schema that applies both. 0291 sorts after 0290, so it
	// has to be the last word: applying 0290 and then 0291 must still answer 0.
	exec(`CREATE OR REPLACE FUNCTION nas_media_keep20_span(stream bigint,tz text,a timestamptz,b timestamptz) RETURNS integer LANGUAGE sql STABLE AS $$
 SELECT coalesce((SELECT CASE WHEN a IS NULL OR b IS NULL OR b<=a OR a<'2020-01-01' OR b>='2028-01-01'
  OR timezone<>tz OR tz IS NULL THEN 0
 WHEN a<end_at_effective AND b>start_at_effective THEN 1 ELSE -1 END
 FROM nas_media_keep20_effective_windows WHERE stream_id=stream),0)
$$`)
	exec(`CREATE OR REPLACE FUNCTION nas_media_keep20_scope(stream bigint,a timestamptz,b timestamptz) RETURNS boolean LANGUAGE sql STABLE AS $$
 SELECT EXISTS(SELECT 1 FROM nas_media_keep20_effective_windows w
  WHERE w.stream_id=stream AND a>=w.start_at_effective AND b<=w.end_at_effective AND b>a)
$$`)
	if err := pool.QueryRow(ctx, `SELECT nas_media_keep20_span(78,'Asia/Seoul',$1,$2)`, start, end).Scan(&span); err != nil || span != 1 {
		t.Fatalf("the 0290-shaped predicate does not reproduce the leak: %d %v", span, err)
	}
	if _, err := pool.Exec(ctx, string(repair)); err != nil {
		t.Fatal(err)
	}
	if err := pool.QueryRow(ctx, `SELECT nas_media_keep20_span(78,'Asia/Seoul',$1,$2),
 nas_media_keep20_pinned_span(78,'Asia/Seoul',$1,$2),nas_media_keep20_scope(78,$1,$2),
 nas_media_keep20_copy_item(jsonb_build_object('stream_id',78,'start_at',$1::timestamptz,'end_at',$2::timestamptz))`,
		start, end).Scan(&span, &pinned, &scoped, &copied); err != nil {
		t.Fatal(err)
	}
	if span != 0 || scoped {
		t.Fatalf("0291 did not repair a 0290-shaped schema: span=%d scoped=%t", span, scoped)
	}
	if pinned != 1 || !copied {
		t.Fatalf("0291 changed 0245's admission on a 0290-shaped schema: span=%d copied=%t", pinned, copied)
	}
}

// The other half of the repair: a fresh migrate never runs 0291 against a broken
// schema, because 0288 itself is corrected. This migrates a disposable schema up
// to (not including) 0288, then lets MigrateUp apply the corrected 0288 and 0291
// for real, and proves the result keeps Keep Everything out of raw/joined
// delivery and the stitch scope while leaving 0245's collated and copy
// admission intact. It is the path a new deploy actually takes.
func TestCorrectedKeep20WidenAlonePreservesTheKESplit(t *testing.T) {
	// Migrate up to (not including) 0288, then let MigrateUp apply 0288 and 0291
	// for real: the order a new deploy takes.
	pool := dayTestPoolMigratedThrough(t, "0288_")
	ctx := context.Background()
	src := findMigrationsDir(t)
	fresh := t.TempDir()
	for _, name := range []string{
		"0286_nas_ke_survivors.sql",
		"0287_nas_best14_days_ledger.sql",
		"0288_keep20_widen_for_best14.sql",
		"0291_keep20_effective_preserves_ke_exclusions.sql",
	} {
		body, err := os.ReadFile(filepath.Join(src, name))
		if err != nil {
			t.Fatal(err)
		}
		if err = os.WriteFile(filepath.Join(fresh, name), body, 0600); err != nil {
			t.Fatal(err)
		}
	}
	if err := db.MigrateUp(ctx, pool, fresh); err != nil {
		t.Fatal(err)
	}

	var span, pinned int
	var scoped, copied bool
	seoul, err := time.LoadLocation("Asia/Seoul")
	if err != nil {
		t.Fatal(err)
	}
	start := time.Date(2026, 9, 1, 0, 0, 0, 0, seoul)
	end := start.Add(time.Hour)
	if err := pool.QueryRow(ctx, `SELECT nas_media_keep20_span(78,'Asia/Seoul',$1,$2),
 nas_media_keep20_pinned_span(78,'Asia/Seoul',$1,$2),nas_media_keep20_scope(78,$1,$2),
 nas_media_keep20_copy_item(jsonb_build_object('stream_id',78,'start_at',$1::timestamptz,'end_at',$2::timestamptz))`,
		start, end).Scan(&span, &pinned, &scoped, &copied); err != nil {
		t.Fatal(err)
	}
	if span != 0 {
		t.Fatalf("a fresh migrate admits Keep Everything to the raw span: %d", span)
	}
	if scoped {
		t.Fatal("a fresh migrate admits Keep Everything to the stitch scope")
	}
	if pinned != 1 || !copied {
		t.Fatalf("a fresh migrate lost 0245's collated/copy admission: span=%d copied=%t", pinned, copied)
	}
}
