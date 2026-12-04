package api

import (
	"bytes"
	"context"
	"crypto/md5"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"sort"
	"strings"
	"testing"
	"time"

	"github.com/daydemir/stoarama/backend/internal/config"
	"github.com/daydemir/stoarama/backend/internal/r2"
	"github.com/jackc/pgx/v5/pgxpool"
)

// Keep Everything stitched survivors (0286) and the Best-14 ledger (0287).
//
// Owner (Deniz): "Locked single copy"; "keep everything stitched (on r2)";
// "stitched copy is enough". Chief of staff (Mooney): a KE NAS raw outside
// keep-20 may go when R2 holds its survivor, verified live: its full stitched
// cover in K via the lineage manifest. Unknown = keep.

// dayBest14Seed records one completed Best-14 ledger load naming streams 3 and
// 78, the two the day fixtures use, on their pinned windows' own 14 days. A
// stream the load does not name has no provable Best-14 set, so its days stay.
// dayBest14Restamp records the latest ledger load again under the generation the
// public pin now serves, so a fixture that moves the pin keeps the ledger
// authority valid (0290: the authority is the served generation's load). A
// fixture with no load is a no-op.
func dayBest14Restamp(t *testing.T, exec func(string, ...any)) {
	t.Helper()
	exec(`WITH prev AS (SELECT * FROM nas_cleanup_best14_loads ORDER BY id DESC LIMIT 1),
ins AS (
 INSERT INTO nas_cleanup_best14_loads(days_sha256,days,streams,generation)
 SELECT days_sha256,days,streams,(SELECT generation FROM gss_public_generation_pin) FROM prev
 RETURNING id)
INSERT INTO nas_cleanup_best14_days(load_id,stream_id,recording_id,local_date)
SELECT ins.id,d.stream_id,d.recording_id,d.local_date
FROM ins, prev, nas_cleanup_best14_days d WHERE d.load_id=prev.id`)
}

// reseedFrozenBest14Fixture is test-only and must be called on a disposable
// schema with no ledger. It keeps the ordinary fixture's synthetic geometry
// while exercising every real migration guard, not a runtime bypass.
func reseedFrozenBest14Fixture(t *testing.T, exec func(string, ...any), values string) {
	t.Helper()
	exec(`DO $$ BEGIN IF EXISTS(SELECT FROM nas_cleanup_best14_loads) THEN
 RAISE EXCEPTION 'fixture reseed requires an empty ledger'; END IF; END $$;
 ALTER TABLE nas_keep20_approved_windows DISABLE TRIGGER nas_keep20_approved_windows_immutable;
 DELETE FROM nas_keep20_approved_windows;
 INSERT INTO nas_keep20_approved_windows(stream_id,recording_id,best_first,keep_first,keep_last) VALUES ` + values + `;
 ALTER TABLE nas_keep20_approved_windows ENABLE ALWAYS TRIGGER nas_keep20_approved_windows_immutable;
 DO $$ BEGIN IF NOT EXISTS(SELECT FROM pg_trigger WHERE tgrelid='nas_keep20_approved_windows'::regclass
 AND tgname='nas_keep20_approved_windows_immutable' AND tgenabled='A') THEN RAISE EXCEPTION 'fixture guard disabled'; END IF; END $$;`)
}

func dayBest14Seed(t *testing.T, exec func(string, ...any), freeze bool) {
	t.Helper()
	if freeze {
		reseedFrozenBest14Fixture(t, exec, `(3,30,date '2026-09-19',date '2026-09-16',date '2026-10-05'),
 (78,31,date '2026-08-27',date '2026-08-24',date '2026-09-12')`)
	}
	// Header and all rows arrive in the same transaction.
	exec(`INSERT INTO nas_cleanup_best14_loads(days_sha256,days,streams,generation)
 SELECT repeat('0',64),28,2,generation FROM gss_public_generation_pin;
 INSERT INTO nas_cleanup_best14_days(load_id,stream_id,recording_id,local_date)
 SELECT (SELECT max(id) FROM nas_cleanup_best14_loads),3,30,date '2026-09-19' + n FROM generate_series(0,13) n;
 INSERT INTO nas_cleanup_best14_days(load_id,stream_id,recording_id,local_date)
 SELECT (SELECT max(id) FROM nas_cleanup_best14_loads),78,31,date '2026-08-27' + n FROM generate_series(0,13) n`)
}

// dayKEFixture is the migrated day fixture plus Keep Everything stream 78
// (Seoul), its recording, and one R2 server the fake bucket backs.
type dayKEFixture struct {
	pool   *pgxpool.Pool
	exec   func(string, ...any)
	bucket *fakeCleanupBucket
	store  *r2.Client
	dir    string
	day    string
	// names maps a clip id to the hhmmss its media name carries, so a unit can
	// name the media its fixture catalogued.
	names map[int64]string
}

// dayKESeoul is stream 78's media name for one local day, as the preparer lists
// it.
func dayKESeoul(day time.Time, hhmmss string) string {
	return dayPlazaName(day, hhmmss)
}

func dayKEReady(t *testing.T) *dayKEFixture {
	t.Helper()
	pool, exec, _ := dayFixture(t)
	return dayKEReadyUsing(t, pool, exec)
}
func dayKEReadyHistorical(t *testing.T) *dayKEFixture {
	t.Helper()
	pool, exec, _ := dayFixtureHistorical(t)
	return dayKEReadyUsing(t, pool, exec)
}
func dayKEReadyUsing(t *testing.T, pool *pgxpool.Pool, exec func(string, ...any)) *dayKEFixture {
	t.Helper()
	ctx := context.Background()
	exec(`INSERT INTO streams(id,provider,external_id,name,slug,source_url,recording_state,local_timezone,capture_type,source_family,execution_class,capture_family,expected_fps)
 VALUES(78,'test','78','ke','ke','https://storage.example.test','off','Asia/Seoul','hls','video_manifest','video_live','continuous_video',30);
INSERT INTO recordings(id,account_id,storage_destination_id,name,stream_url,cron_expr,cron_timezone,status,stream_id,paused_at)
 VALUES(31,47,1,'ke','https://storage.example.test','* * * * *','Asia/Seoul','paused',78,now())`)
	bucket := &fakeCleanupBucket{objects: map[string][]byte{}}
	srv := httptest.NewServer(bucket)
	t.Cleanup(srv.Close)
	store, err := r2.New(ctx, r2.Config{AccessKey: "key", SecretKey: "secret", Region: "auto", Bucket: "fixture", Endpoint: srv.URL})
	if err != nil {
		t.Fatal(err)
	}
	// Stream 78 keeps Seoul [2026-08-24, 2026-09-13); 2026-10-10 is outside, and
	// its ledger Best-14 [2026-08-27, 2026-09-09] is far from that day.
	day := "2026-10-10"
	return &dayKEFixture{pool: pool, exec: exec, bucket: bucket, store: store,
		dir: dayPlazaDir(dayFixtureKE, dayDate(day)), day: day, names: map[int64]string{}}
}

// keClip catalogues one NAS-present media file of the fixture's KE day.
func (f *dayKEFixture) keClip(t *testing.T, id int64, hhmmss string, size, nasSize int64) {
	t.Helper()
	seoul, _ := time.LoadLocation("Asia/Seoul")
	at, _ := time.ParseInLocation("2006-01-02 150405", f.day+" "+hhmmss, seoul)
	p := f.dir + "/" + dayKESeoul(dayDate(f.day), hhmmss)
	f.names[id] = hhmmss
	f.exec(`INSERT INTO recording_clips(id,recording_id,storage_destination_id,endpoint,bucket,object_key,size_bytes,etag,sha256,
 fire_at,clip_start_at,clip_end_at,display_path,purged_at) VALUES($1,31,1,'https://storage.example.test','fixture',$2,$3,'etag',$4,$5,$5,$6,$7,now())`,
		id, fmt.Sprintf("managed/ke/%d.mp4", id), size, cleanupSHA(make([]byte, size)), at, at.Add(time.Minute), p)
	f.exec(`INSERT INTO nas_inventory_files(connection_id,clip_id,recording_id,relative_path,size_bytes,sha256,state,client_updated_at)
 VALUES(13,$1,31,$2,$3,$4,'present',now())`, id, p, nasSize, cleanupSHA(make([]byte, nasSize)))
}

// keOutput is one stitched output covering some clips: its catalogue row, the
// survivor load row, and the body the fake bucket stores (so its HEAD has the
// content-derived single-part MD5 etag).
type keOutput struct {
	id    int64
	key   string
	body  []byte
	cover []int64
	etag  string
}

func (o keOutput) size() int64 { return int64(len(o.body)) }

func (o keOutput) computedETag() string {
	sum := md5.Sum(o.body)
	return hex.EncodeToString(sum[:])
}

// keCatalogue records the outputs' lineage rows in recording_collation_outputs.
func (f *dayKEFixture) keCatalogue(t *testing.T, outputs ...keOutput) {
	t.Helper()
	f.exec(`INSERT INTO recording_collation_hours(id,hour_id,batch_id,generation,recording_id,local_date,delivery_hour,status,manifest_object_key,manifest_sha256,
 manifest,source_clip_count,included_clip_count,excluded_clip_count,join_count,split_count)
 VALUES(1,'goodplus-x__recording-31__date-2026-10-10__hour-10__generation-2','goodplus-x',2,31,'2026-10-10',10,'collated','m/1',repeat('a',64),'{}',2,2,0,0,0)
 ON CONFLICT (id) DO NOTHING`)
	for _, o := range outputs {
		arr := "ARRAY[" + strings.Trim(strings.Replace(fmt.Sprint(o.cover), " ", ",", -1), "[]") + "]"
		f.exec(`INSERT INTO recording_collation_outputs(id,collation_hour_id,part,parts,object_key,nas_relative_path,size_bytes,sha256,start_at,end_at,source_clip_ids,r2_verified_at)
 VALUES($1,1,$2,$3,$4,$5,$6,$7,'2026-10-10T03:00:00Z','2026-10-10T04:00:00Z',`+arr+`,now())`, o.id, o.id, o.id, o.key, fmt.Sprintf("x/%d.mp4", o.id), o.size(), cleanupSHA(o.body))
	}
}

// keSurvivors records one completed survivor load covering these outputs. The
// server reads only the latest completed load.
func (f *dayKEFixture) keSurvivors(t *testing.T, outputs ...keOutput) {
	t.Helper()
	var clips, covers int64
	seen := map[int64]bool{}
	for _, o := range outputs {
		for _, clip := range o.cover {
			covers++
			if !seen[clip] {
				seen[clip] = true
				clips++
			}
		}
	}
	f.exec(`INSERT INTO nas_cleanup_ke_survivor_loads(survivors_sha256,outputs,clips,covers)
 VALUES($1,$2,$3,$4)`, cleanupSHA([]byte(fmt.Sprint(len(outputs)))), len(outputs), clips, covers)
	for _, o := range outputs {
		for _, clip := range o.cover {
			f.exec(`INSERT INTO nas_cleanup_ke_survivors(load_id,output_id,object_key,size_bytes,sha256,etag,clip_id,source)
 VALUES((SELECT max(id) FROM nas_cleanup_ke_survivor_loads),$1,$2,$3,$4,$5,$6,'ke-cover')
 ON CONFLICT DO NOTHING`, o.id, o.key, o.size(), cleanupSHA(o.body), o.etag, clip)
		}
	}
}

// keUnit is the KE day unit naming these media, in names mode, ascending by
// name as the client requires.
func (f *dayKEFixture) keUnit(ids ...int64) nasCleanupDayUnit {
	u := nasCleanupDayUnit{RelativeDir: f.dir, LocalDate: f.day, StreamID: 78}
	for _, id := range ids {
		u.Names = append(u.Names, nasCleanupDayName{Name: dayKESeoul(dayDate(f.day), f.names[id]), SizeBytes: 100})
	}
	sort.Slice(u.Names, func(i, j int) bool { return u.Names[i].Name < u.Names[j].Name })
	u.Files, u.Bytes = int64(len(u.Names)), int64(len(u.Names))*100
	return u
}

// keVerdictAndStatus is the newest receipt of a clip's KE check.
func (f *dayKEFixture) keVerdictAndStatus(t *testing.T, ctx context.Context, clip int64) (string, int) {
	t.Helper()
	var verdict string
	var status int
	if err := f.pool.QueryRow(ctx, `SELECT verdict,head_status FROM nas_cleanup_ke_receipts
 WHERE clip_id=$1 AND unit_id IS NOT NULL ORDER BY id DESC LIMIT 1`, clip).Scan(&verdict, &status); err != nil {
		t.Fatal(err)
	}
	return verdict, status
}

// dayKEOutputKey is the catalogued stitched-output key for one output id.
func dayKEOutputKey(id int64) string {
	return "joined/goodplus-x/objects/" + strings.Repeat(string(rune('a'+id)), 64) + ".mp4"
}

// TestNASCleanupDayKEHappyPathIsCoveredAndLive: a KE unit whose every
// NAS-present clip the latest survivor load covers, at an output R2 holds at
// its recorded size and single-part etag, is admissible; the check receipts
// every output.
func TestNASCleanupDayKEHappyPathIsCoveredAndLive(t *testing.T) {
	f := dayKEReady(t)
	ctx := context.Background()
	f.keClip(t, 11, "100000", 100, 100)
	f.keClip(t, 12, "110000", 100, 100)
	out := keOutput{id: 1, key: dayKEOutputKey(1), body: bytes.Repeat([]byte{7}, 900), cover: []int64{11, 12}}
	f.keCatalogue(t, out)
	f.keSurvivors(t, out)
	f.bucket.put(out.key, out.body)

	u := f.keUnit(11, 12)
	entries, _, err := cleanupDayCheck(ctx, f.pool, u, f.store, cleanupDayGSSProof{Phase: "permit", UnitID: 99})
	if err != nil || len(entries) != 2 {
		t.Fatalf("a covered KE unit was refused: %v %v", entries, err)
	}
	for _, clip := range []int64{11, 12} {
		if verdict, status := f.keVerdictAndStatus(t, ctx, clip); verdict != cleanupDayKEPresent || status != http.StatusOK {
			t.Fatalf("clip %d receipt: %q %d", clip, verdict, status)
		}
	}
	// A read-only pre-filter writes no receipt: it is not delete authority.
	if _, _, err := cleanupDayKEHeld(ctx, f.pool, f.store, []int64{11, 12}, cleanupDayKEProof{}); err != nil {
		t.Fatal(err)
	}
	var receipts int
	if err := f.pool.QueryRow(ctx, `SELECT count(*) FROM nas_cleanup_ke_receipts`).Scan(&receipts); err != nil || receipts != 2 {
		t.Fatalf("read-only KE check wrote receipts: %d %v", receipts, err)
	}
}

// TestNASCleanupDayKERefusesWithoutASurvivor: a KE clip the latest load does
// not cover has no survivor, so its unit stays - unknown is not proof.
func TestNASCleanupDayKERefusesWithoutASurvivor(t *testing.T) {
	f := dayKEReady(t)
	ctx := context.Background()
	f.keClip(t, 11, "100000", 100, 100)
	f.keClip(t, 12, "110000", 100, 100)
	// With no completed load at all, every clip is uncovered.
	if _, _, err := cleanupDayKEHeld(ctx, f.pool, f.store, []int64{11}, cleanupDayKEProof{Phase: "enable", UnitID: 98}); err != nil {
		t.Fatal(err)
	}
	if verdict, _ := f.keVerdictAndStatus(t, ctx, 11); verdict != cleanupDayKEUncovered {
		t.Fatalf("no load: verdict %q", verdict)
	}
	// A completed load that covers only clip 11 leaves clip 12 without a
	// survivor, so its unit stays.
	covered := keOutput{id: 1, key: dayKEOutputKey(1), body: bytes.Repeat([]byte{7}, 900), cover: []int64{11}}
	f.keCatalogue(t, covered)
	f.keSurvivors(t, covered)
	f.bucket.put(covered.key, covered.body)
	_, _, err := cleanupDayCheck(ctx, f.pool, f.keUnit(11, 12), f.store, cleanupDayGSSProof{Phase: "enable", UnitID: 98})
	if err == nil || !strings.Contains(err.Error(), nasCleanupKECoverBlock) || !strings.Contains(err.Error(), "12") {
		t.Fatalf("an uncovered KE clip qualified: %v", err)
	}
	if verdict, _ := f.keVerdictAndStatus(t, ctx, 12); verdict != cleanupDayKEUncovered {
		t.Fatalf("uncovered verdict: %q", verdict)
	}
}

// TestNASCleanupDayKERefusesAPartialCover: an output that covers only some of a
// day's clips leaves the rest without a survivor, so the unit stays. One clip
// with two covering outputs needs both live, too.
func TestNASCleanupDayKERefusesAPartialCover(t *testing.T) {
	f := dayKEReady(t)
	ctx := context.Background()
	f.keClip(t, 11, "100000", 100, 100)
	f.keClip(t, 12, "110000", 100, 100)
	partial := keOutput{id: 1, key: dayKEOutputKey(1), body: bytes.Repeat([]byte{7}, 900), cover: []int64{11}}
	f.keCatalogue(t, partial)
	f.keSurvivors(t, partial)
	f.bucket.put(partial.key, partial.body)
	if _, _, err := cleanupDayCheck(ctx, f.pool, f.keUnit(11, 12), f.store, cleanupDayGSSProof{}); err == nil ||
		!strings.Contains(err.Error(), nasCleanupKECoverBlock) {
		t.Fatalf("a partial cover qualified: %v", err)
	}
	// Clip 11 now has a second covering output that is not in R2: every covering
	// output must be live, so the clip is held again.
	second := keOutput{id: 2, key: dayKEOutputKey(2), body: bytes.Repeat([]byte{8}, 700), cover: []int64{11}}
	f.keCatalogue(t, second)
	f.keSurvivors(t, partial, second)
	if _, _, err := cleanupDayKEHeld(ctx, f.pool, f.store, []int64{11}, cleanupDayKEProof{Phase: "permit", UnitID: 95}); err != nil {
		t.Fatal(err)
	}
	if verdict, _ := f.keVerdictAndStatus(t, ctx, 11); verdict != cleanupDayKEMissing {
		t.Fatalf("a vanished covering output released its clip: %q", verdict)
	}
}

// TestNASCleanupDayKEHeldOnEveryUnprovenOutput: a 404, a wrong size, a wrong
// etag, a redirect, a 5xx and a transport failure all keep the clip, and each
// is receipted with its own verdict.
func TestNASCleanupDayKEHeldOnEveryUnprovenOutput(t *testing.T) {
	f := dayKEReady(t)
	ctx := context.Background()
	f.keClip(t, 11, "100000", 100, 100)
	out := keOutput{id: 1, key: dayKEOutputKey(1), body: bytes.Repeat([]byte{7}, 900), cover: []int64{11}}
	out.etag = out.computedETag()
	f.keCatalogue(t, out)
	f.keSurvivors(t, out)
	check := func() (string, int) {
		t.Helper()
		if _, _, err := cleanupDayKEHeld(ctx, f.pool, f.store, []int64{11}, cleanupDayKEProof{Phase: "enable", UnitID: 97}); err != nil {
			t.Fatal(err)
		}
		return f.keVerdictAndStatus(t, ctx, 11)
	}
	// A dead listener: the connection is refused, so no answer arrives at all.
	dead := httptest.NewServer(http.HandlerFunc(func(http.ResponseWriter, *http.Request) {}))
	deadURL := dead.URL
	dead.Close()
	unreachable, err := r2.New(ctx, r2.Config{AccessKey: "key", SecretKey: "secret", Region: "auto", Bucket: "fixture", Endpoint: deadURL})
	if err != nil {
		t.Fatal(err)
	}
	if held, unanswered, err := cleanupDayKEHeld(ctx, f.pool, unreachable, []int64{11}, cleanupDayKEProof{Phase: "enable", UnitID: 96}); err != nil || !unanswered || len(held) != 1 {
		t.Fatalf("an unreachable R2 is unanswered and holds: %v %v %v", held, unanswered, err)
	}
	if verdict, status := f.keVerdictAndStatus(t, ctx, 11); verdict != cleanupDayKEError || status != 0 {
		t.Fatalf("transport failure: %q %d", verdict, status)
	}
	// A confirmed mismatch beside an unanswered HEAD is a mismatch, never a
	// retry: clip 12 has no survivor at all.
	f.keClip(t, 12, "110000", 100, 100)
	if held, unanswered, err := cleanupDayKEHeld(ctx, f.pool, unreachable, []int64{11, 12}, cleanupDayKEProof{Phase: "enable", UnitID: 96}); err != nil || unanswered || len(held) != 2 {
		t.Fatalf("a confirmed mismatch read as unanswered: %v %v %v", held, unanswered, err)
	}
	for _, c := range []struct {
		label    string
		body     []byte
		status   int
		redirect string
		etag     string
		want     string
	}{
		{"404", nil, 0, "", "", cleanupDayKEMissing},
		{"wrong size", bytes.Repeat([]byte{7}, 800), 0, "", "", cleanupDayKESize},
		{"wrong etag", bytes.Repeat([]byte{7}, 900), 0, "", strings.Repeat("b", 32), cleanupDayKEETag},
		{"302", nil, http.StatusFound, out.key, "", cleanupDayKEError},
		{"503", nil, http.StatusServiceUnavailable, "", "", cleanupDayKEError},
	} {
		if c.body != nil {
			f.bucket.put(out.key, c.body)
		}
		f.bucket.mu.Lock()
		f.bucket.headStatus, f.bucket.redirectKey = c.status, c.redirect
		f.bucket.etags = nil
		if c.etag != "" {
			f.bucket.etags = map[string]string{out.key: c.etag}
		}
		f.bucket.mu.Unlock()
		verdict, _ := check()
		if verdict != c.want {
			t.Errorf("%s: verdict %q, want %q", c.label, verdict, c.want)
		}
		delete(f.bucket.objects, out.key)
		f.bucket.mu.Lock()
		f.bucket.headStatus, f.bucket.redirectKey, f.bucket.etags = 0, "", nil
		f.bucket.mu.Unlock()
		if c.body != nil {
			f.bucket.put(out.key, out.body)
		}
	}
	// The recorded single-part etag is what the prove compares, so a body whose
	// MD5 no longer equals it is held.
	f.bucket.put(out.key, out.body)
	f.bucket.mu.Lock()
	f.bucket.etags = map[string]string{out.key: strings.Repeat("c", 32)}
	f.bucket.mu.Unlock()
	if verdict, _ := check(); verdict != cleanupDayKEETag {
		t.Fatalf("a changed single-part etag was released: %q", verdict)
	}
	// A multipart etag (empty in the latest load) is checked by size alone: a
	// newer completed load records it without one.
	f.keSurvivors(t, keOutput{id: 1, key: out.key, body: out.body, cover: []int64{11}})
	f.bucket.mu.Lock()
	f.bucket.etags = map[string]string{out.key: strings.Repeat("c", 32) + "-2"}
	f.bucket.mu.Unlock()
	if verdict, _ := check(); verdict != cleanupDayKEPresent {
		t.Fatalf("a multipart etag was compared: %q", verdict)
	}
}

// TestNASCleanupDayKEPermitRefusedWhenTheCoverVanishes: the same unit whose
// cover was present at enable is refused a permit once that cover is gone, and
// the permit check's receipt says so.
func TestNASCleanupDayKEPermitRefusedWhenTheCoverVanishes(t *testing.T) {
	f := dayKEReady(t)
	ctx := context.Background()
	f.keClip(t, 11, "100000", 100, 100)
	out := keOutput{id: 1, key: dayKEOutputKey(1), body: bytes.Repeat([]byte{7}, 900), cover: []int64{11}}
	f.keCatalogue(t, out)
	f.keSurvivors(t, out)
	f.bucket.put(out.key, out.body)
	u := f.keUnit(11)
	if _, _, err := cleanupDayCheck(ctx, f.pool, u, f.store, cleanupDayGSSProof{Phase: "enable", PlanID: 5, UnitID: 96}); err != nil {
		t.Fatalf("enable: %v", err)
	}
	delete(f.bucket.objects, out.key)
	if _, _, err := cleanupDayCheck(ctx, f.pool, u, f.store, cleanupDayGSSProof{Phase: "permit", PlanID: 5, UnitID: 96}); err == nil ||
		!strings.Contains(err.Error(), nasCleanupKECoverBlock) {
		t.Fatalf("a vanished cover was still permitted: %v", err)
	}
	var phase, verdict string
	if err := f.pool.QueryRow(ctx, `SELECT phase,verdict FROM nas_cleanup_ke_receipts WHERE unit_id=96 ORDER BY id DESC LIMIT 1`).Scan(&phase, &verdict); err != nil {
		t.Fatal(err)
	}
	if phase != "permit" || verdict != cleanupDayKEMissing {
		t.Fatalf("permit receipt: %q %q", phase, verdict)
	}
	var phases []string
	rows, err := f.pool.Query(ctx, `SELECT DISTINCT phase FROM nas_cleanup_ke_receipts WHERE unit_id=96 ORDER BY phase`)
	if err != nil {
		t.Fatal(err)
	}
	for rows.Next() {
		var p string
		if err := rows.Scan(&p); err != nil {
			t.Fatal(err)
		}
		phases = append(phases, p)
	}
	rows.Close()
	if strings.Join(phases, ",") != "enable,permit" {
		t.Fatalf("receipt phases: %v", phases)
	}
}

// TestNASCleanupDayKEInsideKeep20Stays: the existing keep-20, guard-band and
// ledger Best-14 refusals still refuse a KE unit, whatever its survivor covers.
func TestNASCleanupDayKEInsideKeep20Stays(t *testing.T) {
	f := dayKEReady(t)
	ctx := context.Background()
	for _, day := range []string{"2026-09-01", "2026-09-13"} {
		if _, _, err := cleanupDayCheck(ctx, f.pool, nasCleanupDayUnit{RelativeDir: dayPlazaDir(dayFixtureKE, dayDate(day)),
			LocalDate: day, StreamID: 78}, f.store, cleanupDayGSSProof{}); err == nil {
			t.Errorf("KE day %s inside the pinned window qualified", day)
		}
	}
}

// TestNASCleanupDayBest14LedgerIsAuthoritative: the Best-14 refusal uses the
// stream's actual ledger days, not the pinned keep-20 derivation. A day outside
// keep 20 but in the ledger is refused, for KE and non-KE units alike; a stream
// the latest load does not name is refused; a day the ledger does not name,
// outside keep 20, is admissible.
func TestNASCleanupDayBest14LedgerIsAuthoritative(t *testing.T) {
	f := dayKEReadyHistorical(t)
	ctx := context.Background()
	// A newer completed load moves stream 3's Best-14 days to 2026-09-25..10-08,
	// three weeks off its pinned window [2026-09-16, 2026-10-06): 2026-10-08 is
	// outside keep 20 and inside the ledger, which the derived check called clean.
	f.exec(`INSERT INTO nas_cleanup_best14_loads(days_sha256,days,streams,generation)
 SELECT repeat('1',64),28,2,generation FROM gss_public_generation_pin`)
	f.exec(`INSERT INTO nas_cleanup_best14_days(load_id,stream_id,recording_id,local_date)
 SELECT (SELECT max(id) FROM nas_cleanup_best14_loads),3,30,date '2026-09-25' + n FROM generate_series(0,13) n`)
	f.exec(`INSERT INTO nas_cleanup_best14_days(load_id,stream_id,recording_id,local_date)
 SELECT (SELECT max(id) FROM nas_cleanup_best14_loads),78,31,date '2026-09-25' + n FROM generate_series(0,13) n`)
	nonKE := nasCleanupDayUnit{RelativeDir: dayPlazaDir(dayFixtureFolder, dayDate("2026-10-08")),
		LocalDate: "2026-10-08", StreamID: 3, Files: 1, Bytes: 100}
	// The ledger refusal itself still names the day: it is the authority's seed.
	if err := cleanupDayBest14(ctx, f.pool, 3, "2026-10-08"); err == nil || !strings.Contains(err.Error(), nasCleanupDayBest14Block) {
		t.Fatalf("a ledger Best-14 day was not refused by the ledger check: %v", err)
	}
	// Under the owner's rule keep-20 IS best-14 plus three days each end, so a
	// ledger day is now inside the live window: the day lane refuses it there,
	// which is the same refusal reached one step earlier.
	if _, _, err := cleanupDayCheck(ctx, f.pool, nonKE, f.store, cleanupDayGSSProof{}); err == nil ||
		!strings.Contains(err.Error(), "live keep window") {
		t.Fatalf("non-KE ledger day qualified: %v", err)
	}
	// A KE day in its stream's ledger is refused the same way.
	if err := cleanupDayBest14(ctx, f.pool, 78, "2026-09-30"); err == nil ||
		!strings.Contains(err.Error(), nasCleanupDayBest14Block) {
		t.Fatalf("a KE ledger Best-14 day was not refused: %v", err)
	}
	// A stream the latest completed load does not name has no provable set.
	if err := cleanupDayBest14(ctx, f.pool, 175, "2026-10-08"); err == nil ||
		!strings.Contains(err.Error(), nasCleanupDayBest14UnknownBlock) {
		t.Fatalf("an unloaded stream's day was not refused: %v", err)
	}
	// A day the ledger does not name, outside keep 20, is admissible on its own.
	if err := cleanupDayBest14(ctx, f.pool, 3, "2026-10-20"); err != nil {
		t.Fatalf("a day outside the ledger was refused: %v", err)
	}
}

// TestNASCleanupDayKEFlagIsIndependentOfTheNonKELane: the KE lane's own strict
// switch gates only KE units; the non-KE lane's switch gates only non-KE units,
// and a KE unit also needs a completed survivor load.
func TestNASCleanupDayKEFlagIsIndependentOfTheNonKELane(t *testing.T) {
	f := dayKEReady(t)
	ctx := context.Background()
	s := &Server{pool: f.pool, r2: f.store, cfg: config.Config{NASCleanupDayNonKEEnabled: true}}
	// The KE lane is off: a KE unit is refused with the KE switch's own refusal.
	if err := s.cleanupDayLaneEnabled(ctx, f.pool, 78); err == nil ||
		!strings.Contains(err.Error(), nasCleanupDayKEDisabledBlock) {
		t.Fatalf("KE lane off: %v", err)
	}
	// A non-KE unit is unaffected by the KE switch.
	if err := s.cleanupDayLaneEnabled(ctx, f.pool, 3); err != nil {
		t.Fatalf("non-KE unit refused by the KE switch: %v", err)
	}
	s.cfg.NASCleanupDayKEEnabled = true
	// A KE unit also needs a completed survivor load.
	if err := s.cleanupDayLaneEnabled(ctx, f.pool, 78); err == nil ||
		!strings.Contains(err.Error(), nasCleanupDayKESurvivorsBlock) {
		t.Fatalf("KE lane with no load: %v", err)
	}
	out := keOutput{id: 1, key: dayKEOutputKey(1), body: bytes.Repeat([]byte{7}, 900), cover: []int64{11}}
	f.keClip(t, 11, "100000", 100, 100)
	f.keCatalogue(t, out)
	f.keSurvivors(t, out)
	f.bucket.put(out.key, out.body)
	if err := s.cleanupDayLaneEnabled(ctx, f.pool, 78); err != nil {
		t.Fatalf("KE lane on with a load: %v", err)
	}
	// The non-KE switch stays authoritative for a non-KE unit.
	s.cfg.NASCleanupDayNonKEEnabled = false
	if err := s.cleanupDayLaneEnabled(ctx, f.pool, 3); err == nil ||
		!strings.Contains(err.Error(), nasCleanupDayNonKEBlock) {
		t.Fatalf("non-KE lane off: %v", err)
	}
	if err := s.cleanupDayLaneEnabled(ctx, f.pool, 78); err != nil {
		t.Fatalf("the non-KE switch refused a KE unit: %v", err)
	}
}

// TestNASCleanupDayKEReadOnlyPrefilterAgreesWithTheServer: the pre-filter
// answers exactly the clips the server's own check would hold, and a clip the
// caller did not send is never in its answer.
func TestNASCleanupDayKEReadOnlyPrefilterAgreesWithTheServer(t *testing.T) {
	f := dayKEReady(t)
	f.keClip(t, 11, "100000", 100, 100)
	f.keClip(t, 12, "110000", 100, 100)
	present := keOutput{id: 1, key: dayKEOutputKey(1), body: bytes.Repeat([]byte{7}, 900), cover: []int64{11}}
	f.keCatalogue(t, present)
	f.keSurvivors(t, present)
	f.bucket.put(present.key, present.body)
	s := &Server{pool: f.pool, r2: f.store, cfg: config.Config{NASCleanupDayKEEnabled: true}}
	call := func(clips []int64) (int, map[string][]int64) {
		t.Helper()
		w := dayCall(s.handleServiceNASCleanupDayKEHeld, "", map[string]any{"clips": clips})
		var out struct {
			Held     []int64 `json:"held"`
			Released []int64 `json:"released"`
		}
		_ = json.Unmarshal(w.Body.Bytes(), &out)
		return w.Code, map[string][]int64{"held": out.Held, "released": out.Released}
	}
	code, answer := call([]int64{11, 12})
	if code != 200 || fmt.Sprint(answer["held"]) != "[12]" || fmt.Sprint(answer["released"]) != "[11]" {
		t.Fatalf("pre-filter: %d %v", code, answer)
	}
	// A malformed request is refused, never answered as a release.
	if code, _ := call(nil); code != 400 {
		t.Fatalf("empty pre-filter request: %d", code)
	}
	if code, _ := call([]int64{11, 11}); code != 400 {
		t.Fatalf("repeated pre-filter clip: %d", code)
	}
}
