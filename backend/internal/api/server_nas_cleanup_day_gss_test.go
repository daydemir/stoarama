package api

import (
	"bytes"
	"context"
	"crypto/md5"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"github.com/daydemir/stoarama/backend/internal/config"
	"github.com/daydemir/stoarama/backend/internal/r2"
	"github.com/jackc/pgx/v5/pgxpool"
	"net/http/httptest"
	"strings"
	"testing"
	"time"
)

// GSS delivery holds for the non-Keep-Everything day lane (0281).
//
// Owner (Deniz, Nov 28): keep-20 on the NAS, stitched on R2, Best-14 on R2 and
// the NAS; "Live + 1 rollback". Chief of staff (Mooney, Nov 29): a non-KE NAS
// raw outside keep-20 is held only while it sources a live or rollback stitched
// output R2 does not hold at the exact key and size, proven by a live HEAD at
// plan time and again just before the delete. Every failure holds.

// dayGSSOutput is one stitched output of one generation, with the body the fake
// bucket stores so its HEAD has a content-derived (single-part MD5) etag.
type dayGSSOutput struct {
	generation string
	key        string
	body       []byte
}

func (o dayGSSOutput) size() int64 { return int64(len(o.body)) }

func (o dayGSSOutput) etag() string {
	sum := md5.Sum(o.body)
	return hex.EncodeToString(sum[:])
}

// dayGSSSeed records one completed roster load (0280) that attributes each clip
// of each generation to the outputs it was stitched into (0281), plus the
// rollback generation the previous load served live.
func dayGSSSeed(t *testing.T, exec func(string, ...any), live, rollback string,
	clipsByGeneration map[string][]int64, outputsByGeneration map[string][]dayGSSOutput) string {
	t.Helper()
	gens := map[string]bool{live: true}
	if rollback != "" {
		gens[rollback] = true
	}
	for g := range clipsByGeneration {
		gens[g] = true
	}
	var ids []string
	for g := range gens {
		ids = append(ids, g)
	}
	raw, _ := json.Marshal(ids)
	digest := cleanupSHA(raw)
	dayGSSIndex(exec, digest, ids, 1)
	counts := map[string]int64{}
	total := int64(0)
	for g := range gens {
		n := int64(len(clipsByGeneration[g]))
		if n == 0 {
			n = 1 // the 0280 index requires a positive expected count
		}
		counts[g], total = n, total+n
	}
	countsJSON, _ := json.Marshal(counts)
	exec(`INSERT INTO nas_cleanup_gss_roster_loads(roster_sha256,generations_sha256,live_generation,rollback_generation,counts,rows_expected,rows_loaded,clips,added)
 VALUES($1,$2,$3,$4,$5::jsonb,$6,$6,$7,$7)`, cleanupSHA([]byte(digest+"roster")), digest, live, rollback,
		string(countsJSON), total, total)
	// The public delivery serves the live generation the load records.
	exec(`UPDATE gss_public_generation_pin SET generation=$1`, live)
	for g, clips := range clipsByGeneration {
		for _, clip := range clips {
			exec(`INSERT INTO nas_cleanup_gss_source_generation_clips(generation,clip_id) VALUES($1,$2)
 ON CONFLICT DO NOTHING`, g, clip)
			exec(`INSERT INTO nas_cleanup_gss_source_holds(clip_id) VALUES($1) ON CONFLICT DO NOTHING`, clip)
		}
	}
	for g, outputs := range outputsByGeneration {
		for _, o := range outputs {
			for _, clip := range clipsByGeneration[g] {
				exec(`INSERT INTO nas_cleanup_gss_source_outputs(generation,object_key,clip_id,size_bytes,etag)
 VALUES($1,$2,$3,$4,$5) ON CONFLICT DO NOTHING`, g, o.key, clip, o.size(), o.etag())
			}
		}
	}
	return digest
}

// dayGSSReady is the migrated fixture plus one R2 server the fake bucket backs.
func dayGSSReady(t *testing.T, prefix string) (*pgxpool.Pool, func(string, ...any), *fakeCleanupBucket, *r2.Client) {
	t.Helper()
	pool, exec, _ := dayFixture(t)
	ctx := context.Background()
	bucket := &fakeCleanupBucket{objects: map[string][]byte{}}
	srv := httptest.NewServer(bucket)
	t.Cleanup(srv.Close)
	store, err := r2.New(ctx, r2.Config{AccessKey: "key", SecretKey: "secret", Region: "auto", Bucket: "fixture", Endpoint: srv.URL})
	if err != nil {
		t.Fatal(err)
	}
	_ = prefix
	return pool, exec, bucket, store
}

// dayGSSUnit is one non-Keep-Everything plaza day with n media of one size.
func dayGSSUnit(day string, clips []int64, size int64) nasCleanupDayUnit {
	return nasCleanupDayUnit{RelativeDir: dayPlazaDir(dayFixtureFolder, dayDate(day)), LocalDate: day, StreamID: 3,
		Files: int64(len(clips)), Bytes: int64(len(clips)) * size}
}

// TestNASCleanupDayGSSReleasedWhenTheLiveOutputIsPresent: a clip that sources
// only a live output R2 holds at the registry's exact key, size and single-part
// MD5 is released, and the check writes one receipt per output.
func TestNASCleanupDayGSSReleasedWhenTheLiveOutputIsPresent(t *testing.T) {
	pool, exec, bucket, store := dayGSSReady(t, "gss_present")
	ctx := context.Background()
	live := strings.Repeat("a", 32)
	out := dayGSSOutput{generation: live, key: "datasets/global-street-scores-delivery/47/assets/" + strings.Repeat("c", 64) + "/manifest", body: bytes.Repeat([]byte{7}, 900)}
	gssClip(t, exec, 1, "2026-09-12", "103000", 100)
	dayGSSSeed(t, exec, live, "", map[string][]int64{live: {1}}, map[string][]dayGSSOutput{live: {out}})
	bucket.put(out.key, out.body)

	u := dayGSSUnit("2026-09-12", []int64{1}, 100)
	entries, err := cleanupDayCheck(ctx, pool, u, store, cleanupDayGSSProof{Phase: "permit", UnitID: 99})
	if err != nil || len(entries) != 1 {
		t.Fatalf("a present live output did not release the clip: %v %v", entries, err)
	}
	var verdict string
	var size int64
	var status int
	if err := pool.QueryRow(ctx, `SELECT verdict,head_size,head_status FROM nas_cleanup_day_gss_receipts
 WHERE unit_id=99 AND clip_id=1 AND object_key=$1 ORDER BY id DESC LIMIT 1`, out.key).Scan(&verdict, &size, &status); err != nil {
		t.Fatal(err)
	}
	if verdict != cleanupDayGSSPresent || size != out.size() || status != 200 {
		t.Fatalf("receipt: %s %d %d", verdict, size, status)
	}
	// A read-only pre-filter writes no receipt at all.
	if _, err := cleanupDayGSSHeld(ctx, pool, store, []int64{1}, cleanupDayGSSProof{}); err != nil {
		t.Fatal(err)
	}
	var receipts int
	if err := pool.QueryRow(ctx, `SELECT count(*) FROM nas_cleanup_day_gss_receipts`).Scan(&receipts); err != nil || receipts != 1 {
		t.Fatalf("read-only check wrote receipts: %d %v", receipts, err)
	}
}

// TestNASCleanupDayGSSHeldOnEveryUnprovenOutput: a 404, a wrong size, an etag
// mismatch, a transport error and a 5xx all keep the clip held, and each is
// receipted with its verdict.
func TestNASCleanupDayGSSHeldOnEveryUnprovenOutput(t *testing.T) {
	pool, exec, bucket, store := dayGSSReady(t, "gss_unproven")
	ctx := context.Background()
	live := strings.Repeat("b", 32)
	key := "datasets/global-street-scores-delivery/47/assets/" + strings.Repeat("d", 64) + "/manifest"
	out := dayGSSOutput{generation: live, key: key, body: bytes.Repeat([]byte{3}, 500)}
	gssClip(t, exec, 1, "2026-09-12", "103000", 100)
	dayGSSSeed(t, exec, live, "", map[string][]int64{live: {1}}, map[string][]dayGSSOutput{live: {out}})
	u := dayGSSUnit("2026-09-12", []int64{1}, 100)
	check := func(phase string) (string, error) {
		t.Helper()
		held, err := cleanupDayGSSHeld(ctx, pool, store, []int64{1}, cleanupDayGSSProof{Phase: phase})
		var verdict string
		_ = pool.QueryRow(ctx, `SELECT verdict FROM nas_cleanup_day_gss_receipts
 WHERE clip_id=1 AND object_key=$1 AND phase=$2 ORDER BY id DESC LIMIT 1`, key, phase).Scan(&verdict)
		if len(held) != 1 {
			return verdict, fmt.Errorf("clip released (%v), want held", held)
		}
		return verdict, err
	}
	for _, tc := range []struct {
		label string
		setup func()
		want  string
	}{
		{"404", func() { delete(bucket.objects, key); bucket.etags = map[string]string{} }, cleanupDayGSSMissing},
		{"wrong size", func() { bucket.put(key, bytes.Repeat([]byte{3}, 499)) }, cleanupDayGSSSize},
		{"etag mismatch", func() {
			bucket.put(key, out.body)
			bucket.etags = map[string]string{key: strings.Repeat("f", 32)}
		}, cleanupDayGSSETag},
		{"5xx", func() {
			bucket.put(key, out.body)
			bucket.headFailures = 1
		}, cleanupDayGSSError},
		{"transport error", func() {
			bucket.headFailures = 1
		}, cleanupDayGSSError},
	} {
		tc.setup()
		verdict, err := check("permit")
		if err != nil && tc.want != cleanupDayGSSError {
			t.Fatalf("%s: %v", tc.label, err)
		}
		if verdict != tc.want {
			t.Errorf("%s: verdict %q, want %q", tc.label, verdict, tc.want)
		}
	}
	// The unit itself is refused while any output is unproven.
	if _, err := cleanupDayCheck(ctx, pool, u, store, cleanupDayGSSProof{}); err == nil || !strings.Contains(err.Error(), nasCleanupDayGSSBlock) {
		t.Fatalf("an unproven output did not refuse the unit: %v", err)
	}
}

// TestNASCleanupDayGSSOlderGenerationOnlyIsNotHeld: a clip that sources only a
// generation that is neither live nor rollback is no longer held by this rule.
func TestNASCleanupDayGSSOlderGenerationOnlyIsNotHeld(t *testing.T) {
	pool, exec, _, store := dayGSSReady(t, "gss_old")
	ctx := context.Background()
	live, rollback, older := strings.Repeat("c", 32), strings.Repeat("d", 32), strings.Repeat("e", 32)
	gssClip(t, exec, 1, "2026-09-12", "103000", 100)
	gssClip(t, exec, 2, "2026-09-12", "113000", 100)
	// Clip 1 sources only the older generation; clip 2 sources the live one, so
	// the older one is not a second reason it is held.
	dayGSSSeed(t, exec, live, rollback, map[string][]int64{older: {1}, live: {2}},
		map[string][]dayGSSOutput{older: {{generation: older, key: "datasets/global-street-scores-delivery/47/assets/" + strings.Repeat("1", 64) + "/manifest", body: []byte{1, 2}}},
			live: {{generation: live, key: "datasets/global-street-scores-delivery/47/assets/" + strings.Repeat("2", 64) + "/manifest", body: []byte{1, 2, 3}}}})
	held, err := cleanupDayGSSHeld(ctx, pool, store, []int64{1}, cleanupDayGSSProof{})
	if err != nil || len(held) != 0 {
		t.Fatalf("an older-generation-only source is held: %v %v", held, err)
	}
	// The conservative SQL predicate the preparer and runner use still holds no
	// older-generation source, and still holds a live one.
	var oldHeld, liveHeld bool
	if err := pool.QueryRow(ctx, `SELECT nas_cleanup_day_clip_held(1,false), nas_cleanup_day_clip_held(2,false)`).Scan(&oldHeld, &liveHeld); err != nil {
		t.Fatal(err)
	}
	if oldHeld || !liveHeld {
		t.Fatalf("SQL predicate: older %v, live %v", oldHeld, liveHeld)
	}
}

// TestNASCleanupDayGSSRollbackSourceIsHeld: the rollback generation's unproven
// output holds the clip too ("Live + 1 rollback").
func TestNASCleanupDayGSSRollbackSourceIsHeld(t *testing.T) {
	pool, exec, bucket, store := dayGSSReady(t, "gss_rollback")
	ctx := context.Background()
	live, rollback := strings.Repeat("4", 32), strings.Repeat("5", 32)
	rb := dayGSSOutput{generation: rollback, key: "datasets/global-street-scores-delivery/47/assets/" + strings.Repeat("6", 64) + "/manifest", body: []byte{9, 9}}
	gssClip(t, exec, 1, "2026-09-12", "103000", 100)
	dayGSSSeed(t, exec, live, rollback, map[string][]int64{rollback: {1}}, map[string][]dayGSSOutput{rollback: {rb}})
	if held, err := cleanupDayGSSHeld(ctx, pool, store, []int64{1}, cleanupDayGSSProof{}); err != nil || len(held) != 1 {
		t.Fatalf("an unproven rollback source was released: %v %v", held, err)
	}
	bucket.put(rb.key, rb.body)
	if held, err := cleanupDayGSSHeld(ctx, pool, store, []int64{1}, cleanupDayGSSProof{}); err != nil || len(held) != 0 {
		t.Fatalf("a present rollback output did not release the clip: %v %v", held, err)
	}
}

// TestNASCleanupDayGSSUnattributedSourceIsHeld: a live-generation source the
// roster recorded no output for is never released by a size that happens to
// match, because there is no key to HEAD.
func TestNASCleanupDayGSSUnattributedSourceIsHeld(t *testing.T) {
	pool, exec, _, store := dayGSSReady(t, "gss_unattributed")
	ctx := context.Background()
	live := strings.Repeat("7", 32)
	gssClip(t, exec, 1, "2026-09-12", "103000", 100)
	dayGSSSeed(t, exec, live, "", map[string][]int64{live: {1}}, nil)
	if held, err := cleanupDayGSSHeld(ctx, pool, store, []int64{1}, cleanupDayGSSProof{}); err != nil || len(held) != 1 {
		t.Fatalf("an unattributed live source was released: %v %v", held, err)
	}
	var verdict string
	_ = pool.QueryRow(ctx, `SELECT verdict FROM nas_cleanup_day_gss_receipts WHERE clip_id=1 ORDER BY id DESC LIMIT 1`).Scan(&verdict)
	if verdict != "" {
		t.Fatalf("a read-only check wrote a receipt: %q", verdict)
	}
}

// clip catalogues one NAS file of the fixture stream in the directory named for
// that local day.
func gssClip(t *testing.T, exec func(string, ...any), id int64, day, hhmmss string, size int64) {
	t.Helper()
	at := dayAt(day, hhmmss)
	d := dayDate(day)
	p := dayPlazaDir(dayFixtureFolder, d) + "/" + dayPlazaName(d, hhmmss)
	exec(`INSERT INTO recording_clips(id,recording_id,storage_destination_id,endpoint,bucket,object_key,size_bytes,etag,sha256,
 fire_at,clip_start_at,clip_end_at,display_path,purged_at) VALUES($1,30,1,'https://storage.example.test','fixture',$2,$3,'etag',repeat('a',64),$4,$4,$5,$6,now())`,
		id, fmt.Sprintf("obj-%d", id), size, at, at.Add(time.Minute), p)
	exec(`INSERT INTO nas_inventory_files(connection_id,clip_id,recording_id,relative_path,size_bytes,sha256,state,client_updated_at)
 VALUES(13,$1,30,$2,$3,repeat('a',64),'present',now())`, id, p, size)
}

// TestNASCleanupDayGSSPermitRefusedWhenTheOutputVanishes: the same unit whose
// live output was present at enable is refused a permit once that output is
// gone, and the permit check's receipt says so.
func TestNASCleanupDayGSSPermitRefusedWhenTheOutputVanishes(t *testing.T) {
	pool, exec, bucket, store := dayGSSReady(t, "gss_vanish")
	ctx := context.Background()
	live := strings.Repeat("8", 32)
	out := dayGSSOutput{generation: live, key: "datasets/global-street-scores-delivery/47/assets/" + strings.Repeat("9", 64) + "/manifest", body: bytes.Repeat([]byte{4}, 700)}
	gssClip(t, exec, 1, "2026-09-12", "103000", 100)
	dayGSSSeed(t, exec, live, "", map[string][]int64{live: {1}}, map[string][]dayGSSOutput{live: {out}})
	bucket.put(out.key, out.body)
	u := dayGSSUnit("2026-09-12", []int64{1}, 100)
	daySeedInventories(t, ctx, pool, exec, u)
	units := []nasCleanupDayUnit{u}
	sha := cleanupDayDigest(units)
	s := &Server{pool: pool, cfg: config.Config{NASCleanupDayNonKEEnabled: true, R2Bucket: "fixture"}}
	s.r2 = store
	if w := dayCall(s.handleServiceNASCleanupDayCreate, "", map[string]any{"label": "kday-gss-vanish", "policy_sha256": cleanupPolicySHA,
		"plan_sha256": sha, "files": 1, "bytes": 100, "units": units}); w.Code != 200 {
		t.Fatalf("admission with a present output: %d %s", w.Code, w.Body)
	}
	var planID int64
	if err := pool.QueryRow(ctx, `SELECT id FROM nas_cleanup_day_plans WHERE label='kday-gss-vanish'`).Scan(&planID); err != nil {
		t.Fatal(err)
	}
	exec(`UPDATE connections SET client_version=$1,client_boot_id='fixture-boot',last_seen_at=now() WHERE id=13`, nasDayInventoryClientVersion)
	if w := dayCall(s.handleServiceNASCleanupDayControl, fmt.Sprint(planID), map[string]any{"plan_sha256": sha, "mode": "enabled",
		"reason": "fixture", "approval_hours": 1}); w.Code != 200 {
		t.Fatalf("enable with a present output: %d %s", w.Code, w.Body)
	}
	// The output disappears between enable and permit.
	delete(bucket.objects, out.key)
	w := cleanupCall(t, s.handleAccountNASCleanupDayPermit, 47, 47, "", "", map[string]any{"client_version": nasDayInventoryClientVersion},
		"fixture-boot "+nasDayInventoryClientVersion)
	var body struct {
		Unit *nasCleanupDayPermit `json:"unit"`
	}
	json.Unmarshal(w.Body.Bytes(), &body)
	if w.Code != 200 || body.Unit != nil {
		t.Fatalf("a vanished output was permitted: %d %+v", w.Code, body.Unit)
	}
	var verdict, refusal string
	if err := pool.QueryRow(ctx, `SELECT r.verdict,u.refusal FROM nas_cleanup_day_gss_receipts r
 JOIN nas_cleanup_day_units u ON u.id=r.unit_id WHERE r.phase='permit' AND r.clip_id=1 ORDER BY r.id DESC LIMIT 1`).Scan(&verdict, &refusal); err != nil {
		t.Fatal(err)
	}
	if verdict != cleanupDayGSSMissing || !strings.Contains(refusal, "held") {
		t.Fatalf("permit refusal: %q %q", verdict, refusal)
	}
	// Every check up to the vanishing one is receipted, admission through permit.
	var phases []string
	rows, err := pool.Query(ctx, `SELECT DISTINCT phase FROM nas_cleanup_day_gss_receipts WHERE clip_id=1 ORDER BY phase`)
	if err != nil {
		t.Fatal(err)
	}
	for rows.Next() {
		var phase string
		if err := rows.Scan(&phase); err != nil {
			t.Fatal(err)
		}
		phases = append(phases, phase)
	}
	rows.Close()
	if strings.Join(phases, ",") != "admission,enable,permit" {
		t.Fatalf("receipt phases: %v", phases)
	}
}

// TestNASCleanupDayGSSKeepEverythingAndWindowStillRefused: KE units, keep-20
// days and Best-14 days are refused whatever the GSS proof says.
func TestNASCleanupDayGSSKeepEverythingAndWindowStillRefused(t *testing.T) {
	pool, exec, _, store := dayGSSReady(t, "gss_unchanged")
	ctx := context.Background()
	exec(`INSERT INTO streams(id,provider,external_id,name,slug,source_url,recording_state,local_timezone,capture_type,source_family,execution_class,capture_family,expected_fps)
 VALUES(78,'test','78','ke','ke','https://storage.example.test','off','Asia/Seoul','hls','video_manifest','video_live','continuous_video',30);
INSERT INTO recordings(id,account_id,storage_destination_id,name,stream_url,cron_expr,cron_timezone,status,stream_id,paused_at)
 VALUES(31,47,1,'ke','https://storage.example.test','* * * * *','Asia/Seoul','paused',78,now())`)
	// A Keep Everything plaza day is refused outright.
	keDir := dayPlazaDir(dayFixtureKE, dayDate("2026-10-10"))
	if _, err := cleanupDayCheck(ctx, pool, nasCleanupDayUnit{RelativeDir: keDir, LocalDate: "2026-10-10", StreamID: 78, Files: 1, Bytes: 1},
		store, cleanupDayGSSProof{}); err == nil {
		t.Fatal("a Keep Everything unit qualified")
	}
	// keep-20 and Best-14 days are refused before any GSS proof.
	for _, day := range []string{"2026-09-20", "2026-09-25", "2026-10-05"} {
		if _, _, _, err := cleanupDayStatic(nasCleanupDayUnit{RelativeDir: dayPlazaDir(dayFixtureFolder, dayDate(day)),
			LocalDate: day, StreamID: 3, Files: 1, Bytes: 1}); err == nil {
			t.Errorf("day %s inside the pinned windows qualified", day)
		}
	}
	// A directory-mode unit needs its exact inventory, whatever the proof says.
	live := strings.Repeat("a", 32)
	gssClip(t, exec, 1, "2026-09-12", "103000", 100)
	out := dayGSSOutput{generation: live, key: "datasets/global-street-scores-delivery/47/assets/" + strings.Repeat("b", 64) + "/manifest", body: []byte{1}}
	dayGSSSeed(t, exec, live, "", map[string][]int64{live: {1}}, map[string][]dayGSSOutput{live: {out}})
	u := dayGSSUnit("2026-09-12", []int64{1}, 100)
	entries, err := cleanupDayCheck(ctx, pool, u, store, cleanupDayGSSProof{})
	if err == nil || !strings.Contains(err.Error(), "R2") {
		// The output is missing from the bucket: the proof holds the clip.
		t.Fatalf("a missing live output did not hold the unit: %v", err)
	}
	_ = entries
	if err := cleanupDayInventoryCheck(ctx, pool, u, nil); err == nil {
		t.Fatal("a directory-mode unit with no inventory qualified")
	}
}

// TestNASCleanupDayGSSETagIsOnlySinglePartMD5 pins the comparison rule: an
// empty registry etag (a multipart upload) is checked by size alone.
func TestNASCleanupDayGSSETagIsOnlySinglePartMD5(t *testing.T) {
	o := cleanupDayGSSOutput{Key: "k", SizeBytes: 10, ETag: ""}
	if got := cleanupDayGSSVerdictOf(o, 200, 10, "d41d8cd98f00b204e9800998ecf8427e"); got != cleanupDayGSSPresent {
		t.Fatalf("a multipart registry etag compared an etag: %v", got)
	}
	o.ETag = "d41d8cd98f00b204e9800998ecf8427e"
	if got := cleanupDayGSSVerdictOf(o, 200, 10, "00000000000000000000000000000000"); got != cleanupDayGSSETag {
		t.Fatalf("a single-part etag was not compared: %v", got)
	}
	if got := cleanupDayGSSVerdictOf(o, 200, 10, "D41D8CD98F00B204E9800998ECF8427E"); got != cleanupDayGSSPresent {
		t.Fatalf("etag case differed: %v", got)
	}
	for status, want := range map[int]string{404: cleanupDayGSSMissing, 403: cleanupDayGSSError, 500: cleanupDayGSSError, 0: cleanupDayGSSError} {
		if got := cleanupDayGSSVerdictOf(o, status, 10, o.ETag); got != want {
			t.Errorf("status %d: %v", status, got)
		}
	}
}
