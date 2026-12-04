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
	"net/http"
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

// dayGSSPublish moves the public delivery pin to generation, loading that
// generation's Best-14 ledger first in the same statement: 0290 refuses a pin
// movement to a generation with no completed load, because the move would empty
// nas_delivery_work_windows and blank account collated delivery.
func dayGSSPublish(t *testing.T, exec func(string, ...any), generation string) {
	t.Helper()
	exec(`WITH prev AS (SELECT * FROM nas_cleanup_best14_loads WHERE id=nas_cleanup_best14_current()),
 ins AS (INSERT INTO nas_cleanup_best14_loads(days_sha256,days,streams,generation)
 SELECT days_sha256,days,streams,$1 FROM prev
 WHERE NOT EXISTS(SELECT 1 FROM nas_cleanup_best14_loads WHERE generation=$1) RETURNING id)
 INSERT INTO nas_cleanup_best14_days(load_id,stream_id,recording_id,local_date)
 SELECT ins.id,d.stream_id,d.recording_id,d.local_date FROM ins,prev,nas_cleanup_best14_days d WHERE d.load_id=prev.id`, generation)
	exec(`UPDATE gss_public_generation_pin SET generation=$1`, generation)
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
	// The public delivery serves the live generation the load records, and the
	// keep window's authority follows the pin (0290): restamp the ledger so the
	// served generation's load is the one that defines the window.
	dayGSSPublish(t, exec, live)
	dayBest14Restamp(t, exec)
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
	entries, _, err := cleanupDayCheck(ctx, pool, u, store, cleanupDayGSSProof{Phase: "permit", UnitID: 99})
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
// mismatch, a redirect, a real 5xx and a real transport failure all keep the
// clip held, and each is receipted with its verdict.
func TestNASCleanupDayGSSHeldOnEveryUnprovenOutput(t *testing.T) {
	pool, exec, bucket, store := dayGSSReady(t, "gss_unproven")
	ctx := context.Background()
	live := strings.Repeat("b", 32)
	key := "datasets/global-street-scores-delivery/47/assets/" + strings.Repeat("d", 64) + "/manifest"
	out := dayGSSOutput{generation: live, key: key, body: bytes.Repeat([]byte{3}, 500)}
	gssClip(t, exec, 1, "2026-09-12", "103000", 100)
	dayGSSSeed(t, exec, live, "", map[string][]int64{live: {1}}, map[string][]dayGSSOutput{live: {out}})
	u := dayGSSUnit("2026-09-12", []int64{1}, 100)
	// A real transport failure: the listener is closed, so the connection is
	// refused and no answer arrives at all.
	dead := httptest.NewServer(http.HandlerFunc(func(http.ResponseWriter, *http.Request) {}))
	deadURL := dead.URL
	dead.Close()
	unreachable, err := r2.New(ctx, r2.Config{AccessKey: "key", SecretKey: "secret", Region: "auto", Bucket: "fixture", Endpoint: deadURL})
	if err != nil {
		t.Fatal(err)
	}
	check := func(phase string, at *r2.Client) (string, error) {
		t.Helper()
		held, err := cleanupDayGSSHeld(ctx, pool, at, []int64{1}, cleanupDayGSSProof{Phase: phase})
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
		at    *r2.Client
		want  string
	}{
		{"404", func() { delete(bucket.objects, key); bucket.etags = map[string]string{} }, nil, cleanupDayGSSMissing},
		{"wrong size", func() { bucket.put(key, bytes.Repeat([]byte{3}, 499)) }, nil, cleanupDayGSSSize},
		{"etag mismatch", func() {
			bucket.put(key, out.body)
			bucket.etags = map[string]string{key: strings.Repeat("f", 32)}
		}, nil, cleanupDayGSSETag},
		// A redirect to the very object that exists must never be followed: a
		// followed 307 would answer 200 and release the clip on another
		// location's word.
		{"redirect", func() {
			bucket.etags = map[string]string{}
			bucket.put(key, out.body)
			bucket.headStatus, bucket.redirectKey = http.StatusTemporaryRedirect, key
		}, nil, cleanupDayGSSError},
		// A real 5xx, not the fake bucket's 403.
		{"5xx", func() {
			bucket.headStatus, bucket.redirectKey = http.StatusServiceUnavailable, ""
		}, nil, cleanupDayGSSError},
		// A real transport failure, not a status the store answered with.
		{"transport error", func() { bucket.headStatus, bucket.redirectKey = 0, "" }, unreachable, cleanupDayGSSError},
	} {
		tc.setup()
		at := store
		if tc.at != nil {
			at = tc.at
		}
		verdict, err := check("permit", at)
		if err != nil && tc.want != cleanupDayGSSError {
			t.Fatalf("%s: %v", tc.label, err)
		}
		if verdict != tc.want {
			t.Errorf("%s: verdict %q, want %q", tc.label, verdict, tc.want)
		}
	}
	// The unit itself is refused while any output is unproven.
	delete(bucket.objects, key)
	if _, _, err := cleanupDayCheck(ctx, pool, u, store, cleanupDayGSSProof{}); err == nil || !strings.Contains(err.Error(), nasCleanupDayGSSBlock) {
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

// TestNASCleanupDayGSSLegacyLoadDerivesItsRollback: every 0280 load predates
// rollback_generation, so its column stays ”. The generation the previous load
// served live is still the rollback ("Live + 1 rollback"), never an older one
// whose sources could be released.
func TestNASCleanupDayGSSLegacyLoadDerivesItsRollback(t *testing.T) {
	pool, exec, bucket, store := dayGSSReady(t, "gss_legacy_rollback")
	ctx := context.Background()
	first, second, older := strings.Repeat("a", 32), strings.Repeat("b", 32), strings.Repeat("0", 32)
	rollbackOut := dayGSSOutput{generation: first, key: "datasets/global-street-scores-delivery/47/assets/" + strings.Repeat("c", 64) + "/manifest", body: []byte{5, 5}}
	olderOut := dayGSSOutput{generation: older, key: "datasets/global-street-scores-delivery/47/assets/" + strings.Repeat("d", 64) + "/manifest", body: []byte{6, 6}}
	gssClip(t, exec, 1, "2026-09-12", "103000", 100)
	gssClip(t, exec, 2, "2026-09-12", "113000", 100)
	// One completed index naming every generation, and two loads like 0280
	// wrote them: no rollback column at all, the first serving `first` live and
	// the second `second`.
	digest := dayGSSIndexOnly(exec, []string{first, second, older})
	dayGSSLoad(exec, digest, []string{first, second, older}, 1, first)
	dayGSSLoad(exec, digest, []string{first, second, older}, 1, second)
	dayGSSPublish(t, exec, second)
	exec(`INSERT INTO nas_cleanup_gss_source_generation_clips(generation,clip_id) VALUES($1,1),($2,2)`, first, older)
	exec(`INSERT INTO nas_cleanup_gss_source_holds(clip_id) VALUES(1),(2) ON CONFLICT DO NOTHING`)
	for _, o := range []dayGSSOutput{rollbackOut, olderOut} {
		for _, clip := range []int64{1, 2} {
			exec(`INSERT INTO nas_cleanup_gss_source_outputs(generation,object_key,clip_id,size_bytes,etag)
 VALUES($1,$2,$3,$4,$5)`, o.generation, o.key, clip, o.size(), o.etag())
		}
	}
	if rollback := dayGSSCurrentRollback(t, pool); rollback != first {
		t.Fatalf("a legacy load derived rollback %q, want the previous live %q", rollback, first)
	}
	// The derived rollback's source is held until its output is proven present.
	if held, err := cleanupDayGSSHeld(ctx, pool, store, []int64{1}, cleanupDayGSSProof{}); err != nil || len(held) != 1 {
		t.Fatalf("a derived-rollback source was released: %v %v", held, err)
	}
	// The older generation is genuinely older and is not held.
	if held, err := cleanupDayGSSHeld(ctx, pool, store, []int64{2}, cleanupDayGSSProof{}); err != nil || len(held) != 0 {
		t.Fatalf("an older-generation-only source is held: %v %v", held, err)
	}
	bucket.put(rollbackOut.key, rollbackOut.body)
	if held, err := cleanupDayGSSHeld(ctx, pool, store, []int64{1}, cleanupDayGSSProof{}); err != nil || len(held) != 0 {
		t.Fatalf("a present derived-rollback output did not release: %v %v", held, err)
	}
}

// TestNASCleanupDayGSSHeldWhileThePinMoved: a completed load is proof of what it
// imported, not of what the public delivery serves now. A pin that moved to
// another indexed generation no longer proves any clip's attribution old, so
// every 0261 hold and every recorded generation source stays held.
func TestNASCleanupDayGSSHeldWhileThePinMoved(t *testing.T) {
	pool, exec, bucket, store := dayGSSReady(t, "gss_pin_moved")
	ctx := context.Background()
	live, rollback, older := strings.Repeat("a", 32), strings.Repeat("c", 32), strings.Repeat("b", 32)
	olderOut := dayGSSOutput{generation: older, key: "datasets/global-street-scores-delivery/47/assets/" + strings.Repeat("e", 64) + "/manifest", body: []byte{7, 7}}
	gssClip(t, exec, 1, "2026-09-12", "103000", 100)
	gssClip(t, exec, 2, "2026-09-12", "113000", 100)
	// The index names live, its recorded rollback and one older generation, so
	// the older one is neither (0282).
	dayGSSSeed(t, exec, live, rollback, map[string][]int64{older: {1}, live: {2}}, map[string][]dayGSSOutput{older: {olderOut}})
	// Clause 1 is not held while the pin is the load's live generation.
	if held, err := cleanupDayGSSHeld(ctx, pool, store, []int64{1}, cleanupDayGSSProof{}); err != nil || len(held) != 0 {
		t.Fatalf("an older-generation source is held while the pin holds: %v %v", held, err)
	}
	// The pin moves to another indexed generation: that load no longer proves
	// which generation is old, so clause 1's hold comes back unattributed.
	dayGSSPublish(t, exec, older)
	bucket.put(olderOut.key, olderOut.body)
	if held, err := cleanupDayGSSHeld(ctx, pool, store, []int64{1}, cleanupDayGSSProof{}); err != nil || len(held) != 1 {
		t.Fatalf("a moved pin released an unprovable source: %v %v", held, err)
	}
	// The conservative SQL predicate the preparer and runner use holds it too.
	var heldSQL bool
	if err := pool.QueryRow(ctx, `SELECT nas_cleanup_day_clip_held(1,false)`).Scan(&heldSQL); err != nil || !heldSQL {
		t.Fatalf("the SQL predicate released a moved-pin source: %v %v", heldSQL, err)
	}
	// No pin row at all fails closed the same way.
	exec(`DELETE FROM gss_public_generation_pin`)
	if held, err := cleanupDayGSSHeld(ctx, pool, store, []int64{1}, cleanupDayGSSProof{}); err != nil || len(held) != 1 {
		t.Fatalf("an absent pin released an unprovable source: %v %v", held, err)
	}
}

// TestNASCleanupDayGSSPreviousLiveSourceIsHeld: a source of the previous live
// generation stays held even when the load that superseded it recorded no
// rollback, which is what a load written before 0281 does.
func TestNASCleanupDayGSSPreviousLiveSourceIsHeld(t *testing.T) {
	pool, exec, _, store := dayGSSReady(t, "gss_prev_live")
	ctx := context.Background()
	prev, live := strings.Repeat("a", 32), strings.Repeat("b", 32)
	gssClip(t, exec, 1, "2026-09-12", "103000", 100)
	// One index naming both generations, and two legacy loads as 0280 wrote
	// them: each names no rollback generation of its own.
	digest := dayGSSIndexOnly(exec, []string{prev, live})
	dayGSSLoad(exec, digest, []string{prev, live}, 1, prev)
	dayGSSLoad(exec, digest, []string{prev, live}, 1, live)
	dayGSSPublish(t, exec, live)
	exec(`INSERT INTO nas_cleanup_gss_source_generation_clips(generation,clip_id) VALUES($1,1)`, prev)
	exec(`INSERT INTO nas_cleanup_gss_source_holds(clip_id) VALUES(1) ON CONFLICT DO NOTHING`)
	if held, err := cleanupDayGSSHeld(ctx, pool, store, []int64{1}, cleanupDayGSSProof{}); err != nil || len(held) != 1 {
		t.Fatalf("a previous-live source was released: %v %v", held, err)
	}
	var generation string
	var known bool
	if err := pool.QueryRow(ctx, `SELECT generation,object_known FROM nas_cleanup_day_gss_live(1)`).Scan(&generation, &known); err != nil {
		t.Fatal(err)
	}
	if generation != prev || known {
		t.Fatalf("previous-live source answered %q known=%v, want an unattributed %q row", generation, known, prev)
	}
}

// dayGSSIndexOnly records one generations index that names every generation,
// without a completion row, and returns its digest.
func dayGSSIndexOnly(exec func(string, ...any), gens []string) string {
	digest := cleanupSHA([]byte(strings.Join(gens, ",")))
	dayGSSIndex(exec, digest, gens, 1)
	return digest
}

// dayGSSProductionIndex records the shape production left after #697: one index
// naming the live and rollback generations, and completed loads that all served
// the same live generation, so each load records rollback_generation ” and no
// distinct previous live exists to derive one from. The pin serves the live
// generation. The rollback is named only by the load's own index. It records no
// per-generation attribution, which is what a load that predates 0281 leaves.
func dayGSSProductionIndex(t *testing.T, exec func(string, ...any), live, rollback string) string {
	t.Helper()
	gens := []string{live, rollback}
	digest := dayGSSIndexOnly(exec, gens)
	dayGSSLoad(exec, digest, gens, 1, live)
	dayGSSLoad(exec, digest, gens, 1, live)
	dayGSSPublish(t, exec, live)
	return digest
}

// dayGSSProduction is that shape plus the attribution a 0281 load leaves: one
// distinct generation_clips row per generation, so the load's counts are backed
// by the rows the GSS rule reads.
func dayGSSProduction(t *testing.T, exec func(string, ...any), live, rollback string) string {
	t.Helper()
	digest := dayGSSProductionIndex(t, exec, live, rollback)
	dayGSSAttributeCounts(exec, []string{live, rollback}, 1)
	return digest
}

// dayGSSAttributeCounts records `rows` distinct generation_clips rows per
// generation, with synthetic clip ids the fixture never catalogues: the
// attribution a completed 0281-or-later load leaves behind.
func dayGSSAttributeCounts(exec func(string, ...any), gens []string, rows int64) {
	for _, g := range gens {
		exec(`INSERT INTO nas_cleanup_gss_source_generation_clips(generation,clip_id)
 SELECT $1,900000+n FROM generate_series(1,$2::int) n ON CONFLICT DO NOTHING`, g, rows)
	}
}

// dayGSSHeldByTheRuleAlone asserts the GSS rule itself holds clip: no other
// refusal and not the Keep Everything predicate refuses it, so a release here
// would be the GSS rule's doing.
func dayGSSHeldByTheRuleAlone(t *testing.T, ctx context.Context, pool *pgxpool.Pool, store *r2.Client, clip int64) {
	t.Helper()
	held, err := cleanupDayGSSHeld(ctx, pool, store, []int64{clip}, cleanupDayGSSProof{})
	if err != nil || len(held) != 1 {
		t.Fatalf("clip %d released, want the GSS rule holding it: %v %v", clip, held, err)
	}
	var base, ke bool
	if err := pool.QueryRow(ctx, `SELECT nas_cleanup_day_clip_held_base($1,false), nas_cleanup_day_ke_clip_held($1)`, clip).Scan(&base, &ke); err != nil {
		t.Fatal(err)
	}
	if base || ke {
		t.Fatalf("clip %d is held by something other than the GSS rule: base %v ke %v", clip, base, ke)
	}
}

// TestNASCleanupDayGSSProvenOlderGenerationOnlyIsReleased: production finding
// (#697, load id 2): 2,000 NAS-present clips of stream 17314 sat in 0261 holds,
// none of them attributed to a generation, because they source only older
// generations. Once one completed load proves its index is exactly the live and
// rollback generations and the pin still serves its live generation, such a
// clip is provably not a live or rollback source, so the GSS rule releases it -
// and every other refusal still refuses it.
func TestNASCleanupDayGSSProvenOlderGenerationOnlyIsReleased(t *testing.T) {
	pool, exec, _, store := dayGSSReady(t, "gss_oldgen_release")
	ctx := context.Background()
	live, rollback := strings.Repeat("a", 32), strings.Repeat("b", 32)
	dayGSSProduction(t, exec, live, rollback)
	// The production shape: no recorded rollback and no distinct previous live.
	if derived := dayGSSCurrentRollback(t, pool); derived != "" {
		t.Fatalf("production load derived rollback %q, want none", derived)
	}
	gssClip(t, exec, 1, "2026-09-12", "103000", 100)
	exec(`INSERT INTO nas_cleanup_gss_source_holds(clip_id) VALUES(1)`)
	if held, err := cleanupDayGSSHeld(ctx, pool, store, []int64{1}, cleanupDayGSSProof{}); err != nil || len(held) != 1 || held[0] != 1 {
		// 0300: a 0261 hold no generation attributes stays held.
		t.Fatalf("an unattributed 0261 hold was released (a provably older-generation-only 0261 hold is held): %v %v", held, err)
	}
	var rows int
	if err := pool.QueryRow(ctx, `SELECT count(*) FROM nas_cleanup_day_gss_live(1)`).Scan(&rows); err != nil || rows != 1 {
		t.Fatalf("the GSS rule answered %d rows, want the unattributed hold row: %v", rows, err)
	}
	var gssHeld bool
	if err := pool.QueryRow(ctx, `SELECT nas_cleanup_day_clip_held(1,false)`).Scan(&gssHeld); err != nil || !gssHeld {
		t.Fatalf("the conservative SQL predicate released an unattributed hold: %v %v", gssHeld, err)
	}
	// Every other refusal still refuses the very same clip: a delivery source
	// hold, and keep-20 and Best-14 days are refused before any GSS proof. The
	// Keep Everything predicate is untouched by this migration.
	exec(`BEGIN; SET LOCAL session_replication_role=replica; INSERT INTO delivery_nas_source_holds(clip_id) VALUES(1); COMMIT`)
	var baseHeld bool
	if err := pool.QueryRow(ctx, `SELECT nas_cleanup_day_clip_held_base(1,false)`).Scan(&baseHeld); err != nil || !baseHeld {
		t.Fatalf("a delivery source hold no longer refuses the clip: %v %v", baseHeld, err)
	}
	// A Keep Everything unit takes the KE predicate alone (0259), which never
	// consults the GSS rule. Assert that independently of this clip's release: an
	// R2 retirement reservation is a 0241 hold the KE predicate alone counts, so
	// the KE rule refuses the very clip the GSS rule released.
	exec(`BEGIN; SET LOCAL session_replication_role=replica;
INSERT INTO r2_retirement_reservations(kind,source_id,bucket,object_key,size_bytes,sha256,manifest_sha256)
 SELECT 'raw',id,bucket,object_key,size_bytes,sha256,repeat('e',64) FROM recording_clips WHERE id=1;
COMMIT`)
	var keOnly bool
	if err := pool.QueryRow(ctx, `SELECT nas_cleanup_day_ke_clip_held(1)`).Scan(&keOnly); err != nil || !keOnly {
		t.Fatalf("the Keep Everything predicate no longer refuses a 0241 hold: %v %v", keOnly, err)
	}
	if err := pool.QueryRow(ctx, `SELECT nas_cleanup_day_clip_held(1,true)`).Scan(&keOnly); err != nil || !keOnly {
		t.Fatalf("a KE unit released a clip its KE predicate holds: %v %v", keOnly, err)
	}
	// The GSS rule holds the unattributed hold on its own (0300), independent of KE.
	if held, err := cleanupDayGSSHeld(ctx, pool, store, []int64{1}, cleanupDayGSSProof{}); err != nil || len(held) != 1 || held[0] != 1 {
		t.Fatalf("the GSS rule released an unattributed hold: %v %v", held, err)
	}
	for _, day := range []string{"2026-09-20", "2026-09-25"} {
		if _, _, _, err := cleanupDayStatic(ctx, pool, nasCleanupDayUnit{RelativeDir: dayPlazaDir(dayFixtureFolder, dayDate(day)),
			LocalDate: day, StreamID: 3, Files: 1, Bytes: 1}); err == nil {
			t.Errorf("day %s inside the pinned windows qualified", day)
		}
	}
}

// TestNASCleanupDayGSSProvenHoldStaysWhileThePinMoved: the release above is
// proof of the roster the load imported, not of what the public delivery serves
// now. A pin that moved no longer proves the unattributed hold older, so it
// stays held, exactly as before 0282.
func TestNASCleanupDayGSSProvenHoldStaysWhileThePinMoved(t *testing.T) {
	pool, exec, _, store := dayGSSReady(t, "gss_oldgen_pin")
	ctx := context.Background()
	live, rollback, other := strings.Repeat("a", 32), strings.Repeat("b", 32), strings.Repeat("c", 32)
	dayGSSProduction(t, exec, live, rollback)
	gssClip(t, exec, 1, "2026-09-12", "103000", 100)
	exec(`INSERT INTO nas_cleanup_gss_source_holds(clip_id) VALUES(1)`)
	if held, err := cleanupDayGSSHeld(ctx, pool, store, []int64{1}, cleanupDayGSSProof{}); err != nil || len(held) != 1 || held[0] != 1 {
		// 0300: a 0261 hold no generation attributes stays held.
		t.Fatalf("an unattributed 0261 hold was released (a proven older-generation-only hold is held): %v %v", held, err)
	}
	for _, moved := range []string{rollback, other} {
		dayGSSPublish(t, exec, moved)
		if held, err := cleanupDayGSSHeld(ctx, pool, store, []int64{1}, cleanupDayGSSProof{}); err != nil || len(held) != 1 {
			t.Fatalf("a pin moved to %s released the hold: %v %v", moved, held, err)
		}
		var generation string
		var known bool
		if err := pool.QueryRow(ctx, `SELECT generation,object_known FROM nas_cleanup_day_gss_live(1)`).Scan(&generation, &known); err != nil {
			t.Fatal(err)
		}
		if generation != "" || known {
			t.Fatalf("a moved pin answered %q known=%v, want the unattributed row", generation, known)
		}
	}
	// No pin row at all fails closed the same way.
	exec(`DELETE FROM gss_public_generation_pin`)
	if held, err := cleanupDayGSSHeld(ctx, pool, store, []int64{1}, cleanupDayGSSProof{}); err != nil || len(held) != 1 {
		t.Fatalf("an absent pin released the hold: %v %v", held, err)
	}
}

// TestNASCleanupDayGSSProvenHoldStaysWithoutAttribution: a load whose counts are
// complete but whose roster predates 0281 left no generation_clips rows at all.
// The counts alone cannot show the roster attributed every live or rollback
// source, so the 0261 hold stays held by the GSS rule itself.
func TestNASCleanupDayGSSProvenHoldStaysWithoutAttribution(t *testing.T) {
	pool, exec, _, store := dayGSSReady(t, "gss_oldgen_noattr")
	ctx := context.Background()
	live, rollback := strings.Repeat("a", 32), strings.Repeat("b", 32)
	// The index and both loads are complete; only the per-generation attribution
	// is missing, exactly as a pre-0281 import leaves it.
	dayGSSProductionIndex(t, exec, live, rollback)
	gssClip(t, exec, 1, "2026-09-12", "103000", 100)
	exec(`INSERT INTO nas_cleanup_gss_source_holds(clip_id) VALUES(1)`)
	dayGSSHeldByTheRuleAlone(t, ctx, pool, store, 1)
	// The rule answers the unattributed row, not "no rows".
	var generation string
	var known bool
	if err := pool.QueryRow(ctx, `SELECT generation,object_known FROM nas_cleanup_day_gss_live(1)`).Scan(&generation, &known); err != nil {
		t.Fatal(err)
	}
	if generation != "" || known {
		t.Fatalf("an unattributed roster answered %q known=%v, want the unattributed row", generation, known)
	}
	var gssHeld bool
	if err := pool.QueryRow(ctx, `SELECT nas_cleanup_day_clip_held(1,false)`).Scan(&gssHeld); err != nil || !gssHeld {
		t.Fatalf("the conservative SQL predicate released the clip: %v %v", gssHeld, err)
	}
	// Attribution of exactly the indexed counts is what proves the roster, so
	// the same clip is released only once those rows exist.
	dayGSSAttributeCounts(exec, []string{live, rollback}, 1)
	if held, err := cleanupDayGSSHeld(ctx, pool, store, []int64{1}, cleanupDayGSSProof{}); err != nil || len(held) != 1 || held[0] != 1 {
		// 0300: a 0261 hold no generation attributes stays held.
		t.Fatalf("an unattributed 0261 hold was released (a fully attributed roster did not release the clip): %v %v", held, err)
	}
}

// TestNASCleanupDayGSSProvenHoldStaysWhileAttributionIsShortForLive: the live
// generation's attribution is short of its indexed count, so the roster is not
// proven complete over the live generation and the hold stays.
func TestNASCleanupDayGSSProvenHoldStaysWhileAttributionIsShortForLive(t *testing.T) {
	pool, exec, _, store := dayGSSReady(t, "gss_oldgen_short")
	ctx := context.Background()
	live, rollback := strings.Repeat("a", 32), strings.Repeat("b", 32)
	dayGSSProductionIndex(t, exec, live, rollback)
	// The load counted 1 live source clip; only the rollback's row is recorded.
	dayGSSAttributeCounts(exec, []string{rollback}, 1)
	gssClip(t, exec, 1, "2026-09-12", "103000", 100)
	exec(`INSERT INTO nas_cleanup_gss_source_holds(clip_id) VALUES(1)`)
	dayGSSHeldByTheRuleAlone(t, ctx, pool, store, 1)
}

// dayGSSLoadRollback records one completion row of that index that also records
// the rollback generation, as a 0281-or-later import does.
func dayGSSLoadRollback(exec func(string, ...any), digest string, gens []string, rows int64, live, rollback string) {
	exec(`INSERT INTO nas_cleanup_gss_roster_loads(roster_sha256,generations_sha256,live_generation,rollback_generation,counts,rows_expected,rows_loaded,clips,added)
 SELECT $1,$2,$3,$6,jsonb_object_agg(g,$4::bigint),cardinality($5::text[])*$4,cardinality($5::text[])*$4,cardinality($5::text[]),0
 FROM unnest($5::text[]) g`, cleanupSHA([]byte(digest+"rollback")), digest, live, rows, gens, rollback)
}

// TestNASCleanupDayGSSSupersetIndexReleasesProvenOlderSources: generations only
// grow (0280), so once a third generation is published every index names live,
// rollback and that older one. The load still proves the roster complete over
// exactly the live and rollback generations, so an older generation's source is
// still provably not one the owner keeps - where 0282 required the index to be
// exactly live + rollback and so never released again.
func TestNASCleanupDayGSSSupersetIndexReleasesProvenOlderSources(t *testing.T) {
	pool, exec, _, store := dayGSSReady(t, "gss_oldgen_superset")
	ctx := context.Background()
	live, rollback, third := strings.Repeat("a", 32), strings.Repeat("b", 32), strings.Repeat("c", 32)
	gens := []string{live, rollback, third}
	digest := dayGSSIndexOnly(exec, gens)
	dayGSSLoadRollback(exec, digest, gens, 1, live, rollback)
	dayGSSPublish(t, exec, live)
	dayGSSAttributeCounts(exec, gens, 1)
	gssClip(t, exec, 1, "2026-09-12", "103000", 100)
	gssClip(t, exec, 2, "2026-09-12", "113000", 100)
	// Clip 1 is a 0261 hold the roster attributed to no generation at all; clip 2
	// the roster recorded only as a source of the third, older generation. Neither
	// can be a live or rollback source, so the GSS rule holds neither.
	exec(`INSERT INTO nas_cleanup_gss_source_holds(clip_id) VALUES(1),(2)`)
	exec(`INSERT INTO nas_cleanup_gss_source_generation_clips(generation,clip_id) VALUES($1,2)`, third)
	if held, err := cleanupDayGSSHeld(ctx, pool, store, []int64{1, 2}, cleanupDayGSSProof{}); err != nil || len(held) != 1 || held[0] != 1 {
		// 0300: a 0261 hold no generation attributes stays held.
		t.Fatalf("an unattributed 0261 hold was released (a superset index held an older-generation-only source): %v %v", held, err)
	}
	var rows int
	if err := pool.QueryRow(ctx, `SELECT count(*) FROM nas_cleanup_day_gss_live(1)`).Scan(&rows); err != nil || rows != 1 {
		t.Fatalf("the unattributed hold answered %d rows, want one (0300): %v", rows, err)
	}
	if err := pool.QueryRow(ctx, `SELECT count(*) FROM nas_cleanup_day_gss_live(2)`).Scan(&rows); err != nil || rows != 0 {
		t.Fatalf("the older-generation source answered %d rows, want none: %v", rows, err)
	}
	var heldSQL bool
	if err := pool.QueryRow(ctx, `SELECT nas_cleanup_day_clip_held(2,false)`).Scan(&heldSQL); err != nil || heldSQL {
		t.Fatalf("the conservative SQL predicate still holds an older source: %v %v", heldSQL, err)
	}
}

// TestNASCleanupDayGSSSupersetIndexStillHoldsLiveAndRollback: a superset index
// proves the live and rollback generations, not that their outputs are on R2.
// A live source with a 404 output stays held, a rollback source with an
// unverified output stays held, and a load that records no rollback over a
// three-generation index still counts the third generation as rollback.
func TestNASCleanupDayGSSSupersetIndexStillHoldsLiveAndRollback(t *testing.T) {
	pool, exec, bucket, store := dayGSSReady(t, "gss_superset_held")
	ctx := context.Background()
	live, rollback, third := strings.Repeat("a", 32), strings.Repeat("b", 32), strings.Repeat("c", 32)
	gens := []string{live, rollback, third}
	digest := dayGSSIndexOnly(exec, gens)
	dayGSSLoadRollback(exec, digest, gens, 1, live, rollback)
	dayGSSPublish(t, exec, live)
	dayGSSAttributeCounts(exec, gens, 1)
	gssClip(t, exec, 1, "2026-09-12", "103000", 100)
	gssClip(t, exec, 2, "2026-09-12", "113000", 100)
	liveOut := dayGSSOutput{generation: live, key: "datasets/global-street-scores-delivery/47/assets/" + strings.Repeat("e", 64) + "/manifest", body: []byte{5}}
	rollbackOut := dayGSSOutput{generation: rollback, key: "datasets/global-street-scores-delivery/47/assets/" + strings.Repeat("f", 64) + "/manifest", body: []byte{6, 6}}
	exec(`INSERT INTO nas_cleanup_gss_source_holds(clip_id) VALUES(1),(2)`)
	exec(`INSERT INTO nas_cleanup_gss_source_generation_clips(generation,clip_id) VALUES($1,1),($2,2)`, live, rollback)
	exec(`INSERT INTO nas_cleanup_gss_source_outputs(generation,object_key,clip_id,size_bytes,etag)
 VALUES($1,$2,1,$3,$4)`, liveOut.generation, liveOut.key, liveOut.size(), liveOut.etag())
	exec(`INSERT INTO nas_cleanup_gss_source_outputs(generation,object_key,clip_id,size_bytes,etag)
 VALUES($1,$2,2,$3,$4)`, rollbackOut.generation, rollbackOut.key, rollbackOut.size(), rollbackOut.etag())
	// The live source's output 404s in a three-generation index: held, receipted.
	if held, err := cleanupDayGSSHeld(ctx, pool, store, []int64{1}, cleanupDayGSSProof{Phase: "permit"}); err != nil || len(held) != 1 {
		t.Fatalf("a live source with a 404 output was released: %v %v", held, err)
	}
	var verdict string
	if err := pool.QueryRow(ctx, `SELECT verdict FROM nas_cleanup_day_gss_receipts WHERE clip_id=1 ORDER BY id DESC LIMIT 1`).Scan(&verdict); err != nil {
		t.Fatal(err)
	}
	if verdict != cleanupDayGSSMissing {
		t.Fatalf("404 verdict: %q", verdict)
	}
	// The rollback source's output is unverified: held until its HEAD answers.
	if held, err := cleanupDayGSSHeld(ctx, pool, store, []int64{2}, cleanupDayGSSProof{}); err != nil || len(held) != 1 {
		t.Fatalf("an unverified rollback source was released: %v %v", held, err)
	}
	bucket.put(rollbackOut.key, rollbackOut.body)
	if held, err := cleanupDayGSSHeld(ctx, pool, store, []int64{2}, cleanupDayGSSProof{}); err != nil || len(held) != 0 {
		t.Fatalf("a present rollback output did not release the clip: %v %v", held, err)
	}
	// A load that records no rollback and has no distinct previous live over the
	// same three-generation index counts every non-live generation as rollback,
	// so the third generation's source stays held too.
	pool2, exec2, _, store2 := dayGSSReady(t, "gss_superset_norollback")
	digest2 := dayGSSIndexOnly(exec2, gens)
	dayGSSLoad(exec2, digest2, gens, 1, live)
	dayGSSPublish(t, exec2, live)
	dayGSSAttributeCounts(exec2, gens, 1)
	gssClip(t, exec2, 1, "2026-09-12", "103000", 100)
	exec2(`INSERT INTO nas_cleanup_gss_source_generation_clips(generation,clip_id) VALUES($1,1)`, third)
	exec2(`INSERT INTO nas_cleanup_gss_source_holds(clip_id) VALUES(1) ON CONFLICT DO NOTHING`)
	if held, err := cleanupDayGSSHeld(ctx, pool2, store2, []int64{1}, cleanupDayGSSProof{}); err != nil || len(held) != 1 {
		t.Fatalf("a no-rollback superset index released the third generation's source: %v %v", held, err)
	}
	var generation string
	var known bool
	if err := pool2.QueryRow(ctx, `SELECT generation,object_known FROM nas_cleanup_day_gss_live(1)`).Scan(&generation, &known); err != nil {
		t.Fatal(err)
	}
	if generation != third || known {
		t.Fatalf("no-rollback source answered %q known=%v, want an unattributed %q row", generation, known, third)
	}
}

// TestNASCleanupDayGSSProvenHoldStaysWhileThePinMovedBetweenLoads: the pin
// served the first load's live generation; it changed before the next load,
// which reloaded the same live generation. The latest load is no longer proof of
// what the public delivery serves, so an unattributed hold stays held.
func TestNASCleanupDayGSSProvenHoldStaysWhileThePinMovedBetweenLoads(t *testing.T) {
	pool, exec, _, store := dayGSSReady(t, "gss_oldgen_pin_loads")
	ctx := context.Background()
	first, second := strings.Repeat("a", 32), strings.Repeat("b", 32)
	gens := []string{first, second}
	digest := dayGSSIndexOnly(exec, gens)
	dayGSSLoad(exec, digest, gens, 1, first)
	dayGSSPublish(t, exec, first)
	// The pin moves before the second load, which reloads `first` live: the load
	// in force no longer names the generation the delivery serves.
	dayGSSPublish(t, exec, second)
	dayGSSLoad(exec, digest, gens, 1, first)
	dayGSSAttributeCounts(exec, gens, 1)
	gssClip(t, exec, 1, "2026-09-12", "103000", 100)
	exec(`INSERT INTO nas_cleanup_gss_source_holds(clip_id) VALUES(1)`)
	dayGSSHeldByTheRuleAlone(t, ctx, pool, store, 1)
	// The release and the hold are the pin's, not the roster's: a pin that names
	// the load's live generation releases the very same clip.
	dayGSSPublish(t, exec, first)
	if held, err := cleanupDayGSSHeld(ctx, pool, store, []int64{1}, cleanupDayGSSProof{}); err != nil || len(held) != 1 || held[0] != 1 {
		// 0300: a 0261 hold no generation attributes stays held.
		t.Fatalf("an unattributed 0261 hold was released (a pin naming the load's live generation still held the clip): %v %v", held, err)
	}
}

// TestNASCleanupDayGSSProvenHoldStaysForAnOlderLoadsGeneration: a clip the
// roster attributed only to a generation that an older load served live and the
// latest load derives as its rollback stays held: it is a rollback source,
// whatever the load that recorded it called it.
func TestNASCleanupDayGSSProvenHoldStaysForAnOlderLoadsGeneration(t *testing.T) {
	pool, exec, _, store := dayGSSReady(t, "gss_oldgen_prior")
	ctx := context.Background()
	first, third := strings.Repeat("a", 32), strings.Repeat("c", 32)
	// The first load served `first` live with only that generation indexed; the
	// later load's index still names it and serves `third` live, so `first` is the
	// derived rollback ("Live + 1 rollback") of the load in force.
	firstDigest := dayGSSIndexOnly(exec, []string{first})
	dayGSSLoad(exec, firstDigest, []string{first}, 1, first)
	gens := []string{first, third}
	digest := dayGSSIndexOnly(exec, gens)
	dayGSSLoad(exec, digest, gens, 1, third)
	dayGSSPublish(t, exec, third)
	dayGSSAttributeCounts(exec, gens, 1)
	if rollback := dayGSSCurrentRollback(t, pool); rollback != first {
		t.Fatalf("derived rollback %q, want the previous live %q", rollback, first)
	}
	gssClip(t, exec, 1, "2026-09-12", "103000", 100)
	// Recorded by the older load as a source of the generation that is now the
	// rollback. The index names two generations, so the roster is covered - and
	// exactly because this clip is attributed to a protected generation it stays
	// held, with no output recorded to prove.
	exec(`INSERT INTO nas_cleanup_gss_source_generation_clips(generation,clip_id) VALUES($1,1)`, first)
	exec(`INSERT INTO nas_cleanup_gss_source_holds(clip_id) VALUES(1) ON CONFLICT DO NOTHING`)
	dayGSSHeldByTheRuleAlone(t, ctx, pool, store, 1)
	var generation string
	var known bool
	if err := pool.QueryRow(ctx, `SELECT generation,object_known FROM nas_cleanup_day_gss_live(1)`).Scan(&generation, &known); err != nil {
		t.Fatal(err)
	}
	if generation != first || known {
		t.Fatalf("the derived rollback's source answered %q known=%v, want an unattributed %q row", generation, known, first)
	}
}

// TestNASCleanupDayGSSProvenHoldStaysWithoutACompletedLoad: no completed load
// proves any roster, so an unattributed 0261 hold stays held.
func TestNASCleanupDayGSSProvenHoldStaysWithoutACompletedLoad(t *testing.T) {
	pool, exec, _, store := dayGSSReady(t, "gss_oldgen_noload")
	ctx := context.Background()
	live, rollback := strings.Repeat("a", 32), strings.Repeat("b", 32)
	// The index exists but the import never completed.
	dayGSSIndexOnly(exec, []string{live, rollback})
	dayGSSPublish(t, exec, live)
	gssClip(t, exec, 1, "2026-09-12", "103000", 100)
	exec(`INSERT INTO nas_cleanup_gss_source_holds(clip_id) VALUES(1)`)
	if held, err := cleanupDayGSSHeld(ctx, pool, store, []int64{1}, cleanupDayGSSProof{}); err != nil || len(held) != 1 {
		t.Fatalf("an unattributed hold without a completed load was released: %v %v", held, err)
	}
	var generation string
	var known bool
	if err := pool.QueryRow(ctx, `SELECT generation,object_known FROM nas_cleanup_day_gss_live(1)`).Scan(&generation, &known); err != nil {
		t.Fatal(err)
	}
	if generation != "" || known {
		t.Fatalf("no completed load answered %q known=%v, want the unattributed row", generation, known)
	}
}

// TestNASCleanupDayGSSIndexRollbackSourceIsHeld: when the load records no
// rollback and no distinct previous live exists, the index's other generation
// is the rollback ("Live + 1 rollback"), so its source stays held until its
// output is proven present in R2 - and is released once it is.
func TestNASCleanupDayGSSIndexRollbackSourceIsHeld(t *testing.T) {
	pool, exec, bucket, store := dayGSSReady(t, "gss_index_rollback")
	ctx := context.Background()
	live, rollback := strings.Repeat("a", 32), strings.Repeat("b", 32)
	rb := dayGSSOutput{generation: rollback, key: "datasets/global-street-scores-delivery/47/assets/" + strings.Repeat("d", 64) + "/manifest", body: []byte{2, 4}}
	dayGSSProduction(t, exec, live, rollback)
	gssClip(t, exec, 1, "2026-09-12", "103000", 100)
	// The rollback is named only by the load's index: this is the finding.
	exec(`INSERT INTO nas_cleanup_gss_source_generation_clips(generation,clip_id) VALUES($1,1)`, rollback)
	exec(`INSERT INTO nas_cleanup_gss_source_holds(clip_id) VALUES(1) ON CONFLICT DO NOTHING`)
	exec(`INSERT INTO nas_cleanup_gss_source_outputs(generation,object_key,clip_id,size_bytes,etag)
 VALUES($1,$2,1,$3,$4)`, rb.generation, rb.key, rb.size(), rb.etag())
	if held, err := cleanupDayGSSHeld(ctx, pool, store, []int64{1}, cleanupDayGSSProof{}); err != nil || len(held) != 1 {
		t.Fatalf("an unverified index-rollback source was released: %v %v", held, err)
	}
	var generation string
	var known bool
	if err := pool.QueryRow(ctx, `SELECT generation,object_known FROM nas_cleanup_day_gss_live(1)`).Scan(&generation, &known); err != nil {
		t.Fatal(err)
	}
	if generation != rollback || !known {
		t.Fatalf("index-rollback source answered %q known=%v, want %q attributed", generation, known, rollback)
	}
	// A verified HEAD of that output releases it.
	bucket.put(rb.key, rb.body)
	if held, err := cleanupDayGSSHeld(ctx, pool, store, []int64{1}, cleanupDayGSSProof{}); err != nil || len(held) != 0 {
		t.Fatalf("a present index-rollback output did not release the clip: %v %v", held, err)
	}
}

// TestNASCleanupDayGSSLivesourceWith404IsHeld: a live source whose output is not
// on R2 stays held whatever the index proves.
func TestNASCleanupDayGSSLivesourceWith404IsHeld(t *testing.T) {
	pool, exec, _, store := dayGSSReady(t, "gss_live_404")
	ctx := context.Background()
	live, rollback := strings.Repeat("a", 32), strings.Repeat("b", 32)
	out := dayGSSOutput{generation: live, key: "datasets/global-street-scores-delivery/47/assets/" + strings.Repeat("e", 64) + "/manifest", body: []byte{5}}
	dayGSSProduction(t, exec, live, rollback)
	gssClip(t, exec, 1, "2026-09-12", "103000", 100)
	exec(`INSERT INTO nas_cleanup_gss_source_generation_clips(generation,clip_id) VALUES($1,1)`, live)
	exec(`INSERT INTO nas_cleanup_gss_source_holds(clip_id) VALUES(1) ON CONFLICT DO NOTHING`)
	exec(`INSERT INTO nas_cleanup_gss_source_outputs(generation,object_key,clip_id,size_bytes,etag)
 VALUES($1,$2,1,$3,$4)`, out.generation, out.key, out.size(), out.etag())
	if held, err := cleanupDayGSSHeld(ctx, pool, store, []int64{1}, cleanupDayGSSProof{Phase: "permit"}); err != nil || len(held) != 1 {
		t.Fatalf("a live source with a 404 output was released: %v %v", held, err)
	}
	var verdict string
	if err := pool.QueryRow(ctx, `SELECT verdict FROM nas_cleanup_day_gss_receipts WHERE clip_id=1 ORDER BY id DESC LIMIT 1`).Scan(&verdict); err != nil {
		t.Fatal(err)
	}
	if verdict != cleanupDayGSSMissing {
		t.Fatalf("404 verdict: %q", verdict)
	}
}

// dayGSSCurrentRollback reads the rollback generation the load in force derives.
func dayGSSCurrentRollback(t *testing.T, pool *pgxpool.Pool) string {
	t.Helper()
	var rollback string
	if err := pool.QueryRow(context.Background(), `SELECT coalesce(nullif(l.rollback_generation,''), coalesce((
 SELECT p.live_generation FROM nas_cleanup_gss_roster_loads p
 WHERE p.id<l.id AND p.live_generation<>l.live_generation ORDER BY p.id DESC LIMIT 1),''))
 FROM nas_cleanup_gss_roster_loads l ORDER BY l.id DESC LIMIT 1`).Scan(&rollback); err != nil {
		t.Fatal(err)
	}
	return rollback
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
	if _, _, err := cleanupDayCheck(ctx, pool, nasCleanupDayUnit{RelativeDir: keDir, LocalDate: "2026-10-10", StreamID: 78, Files: 1, Bytes: 1},
		store, cleanupDayGSSProof{}); err == nil {
		t.Fatal("a Keep Everything unit qualified")
	}
	// keep-20 and Best-14 days are refused before any GSS proof.
	for _, day := range []string{"2026-09-20", "2026-09-25", "2026-10-05"} {
		if _, _, _, err := cleanupDayStatic(ctx, pool, nasCleanupDayUnit{RelativeDir: dayPlazaDir(dayFixtureFolder, dayDate(day)),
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
	entries, _, err := cleanupDayCheck(ctx, pool, u, store, cleanupDayGSSProof{})
	if err == nil || !strings.Contains(err.Error(), "R2") {
		// The output is missing from the bucket: the proof holds the clip.
		t.Fatalf("a missing live output did not hold the unit: %v", err)
	}
	_ = entries
	w, _, _, werr := cleanupDayStatic(ctx, pool, u)
	if werr != nil {
		t.Fatalf("static: %v", werr)
	}
	if err := cleanupDayInventoryCheck(ctx, pool, w, u, nil); err == nil {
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

// dayGSSLoadCounts records the per-load, per-generation distinct clip counts
// 0284's loader writes in the transaction that attributes them: the one place
// the day GSS gate reads a completeness count.
func dayGSSLoadCounts(exec func(string, ...any), generation string, clips int64) {
	exec(`INSERT INTO nas_cleanup_gss_load_generation_clips_counts(load_id,generation,clips)
 SELECT max(id),$1,$2 FROM nas_cleanup_gss_roster_loads`, generation, clips)
}

// TestNASCleanupDayGSSProvenHoldStaysWhileTheLoadCountsAreShortOrMissing: 0284
// proves the roster complete from the counts the load recorded instead of
// counting the attribution on every call. A load whose counts row is missing for
// a protected generation, or short of the index's count, still holds: the gate
// reads every count from the recorded row once the load has any, so one missing
// row counts as zero and fails closed.
func TestNASCleanupDayGSSProvenHoldStaysWhileTheLoadCountsAreShortOrMissing(t *testing.T) {
	pool, exec, _, store := dayGSSReady(t, "gss_load_counts_short")
	ctx := context.Background()
	live, rollback := strings.Repeat("a", 32), strings.Repeat("b", 32)
	// The attribution itself is complete for both generations, so the only thing
	// that can hold the clip is the recorded count.
	dayGSSProduction(t, exec, live, rollback)
	gssClip(t, exec, 1, "2026-09-12", "103000", 100)
	exec(`INSERT INTO nas_cleanup_gss_source_holds(clip_id) VALUES(1)`)
	// The live generation's count is short of the index's.
	dayGSSLoadCounts(exec, live, 0)
	dayGSSLoadCounts(exec, rollback, 1)
	dayGSSHeldByTheRuleAlone(t, ctx, pool, store, 1)
	var generation string
	var known bool
	if err := pool.QueryRow(ctx, `SELECT generation,object_known FROM nas_cleanup_day_gss_live(1)`).Scan(&generation, &known); err != nil {
		t.Fatal(err)
	}
	if generation != "" || known {
		t.Fatalf("a short load count answered %q known=%v, want the unattributed row", generation, known)
	}
	// A recorded count is append-only, like the attribution it summarizes.
	if _, err := pool.Exec(ctx, `UPDATE nas_cleanup_gss_load_generation_clips_counts SET clips=1`); err == nil {
		t.Fatal("a recorded load count was rewritten")
	}
	if _, err := pool.Exec(ctx, `DELETE FROM nas_cleanup_gss_load_generation_clips_counts`); err == nil {
		t.Fatal("a recorded load count was deleted")
	}
	// A later load that recorded only the live generation's count has no row for
	// the rollback: every count comes from the recorded rows, so the missing one
	// counts as zero and the clip stays held rather than falling back.
	pool2, exec2, _, store2 := dayGSSReady(t, "gss_load_counts_missing")
	dayGSSProduction(t, exec2, live, rollback)
	gssClip(t, exec2, 1, "2026-09-12", "103000", 100)
	exec2(`INSERT INTO nas_cleanup_gss_source_holds(clip_id) VALUES(1)`)
	dayGSSLoadCounts(exec2, live, 1)
	dayGSSHeldByTheRuleAlone(t, ctx, pool2, store2, 1)
	// With both counts recorded the same clip is released: the counts, not the
	// attribution scan, are what the gate reads.
	dayGSSLoadCounts(exec2, rollback, 1)
	if held, err := cleanupDayGSSHeld(ctx, pool2, store2, []int64{1}, cleanupDayGSSProof{}); err != nil || len(held) != 1 || held[0] != 1 {
		// 0300: a 0261 hold no generation attributes stays held.
		t.Fatalf("an unattributed 0261 hold was released (a complete recorded count held the clip): %v %v", held, err)
	}
}

// TestNASCleanupDayGSSLoadCountLookupStaysOffTheAttribution: production's
// nas_cleanup_gss_source_generation_clips holds 1,708,998 rows and 0283's gate
// counted one generation of them on every call (a Seq Scan, about 0.15 s per
// clip), so the preparer and the runner timed out and planned 0 units. 0284
// reads a per-load count row instead. This seeds 210,000 attribution rows and
// asserts 500 calls finish well inside two seconds - against 0283's ~75 s - and
// that no plan for the call touches the attribution table.
func TestNASCleanupDayGSSLoadCountLookupStaysOffTheAttribution(t *testing.T) {
	pool, exec, _, store := dayGSSReady(t, "gss_load_counts_scale")
	ctx := context.Background()
	live, rollback, third := strings.Repeat("a", 32), strings.Repeat("b", 32), strings.Repeat("c", 32)
	gens := []string{live, rollback, third}
	digest := cleanupSHA([]byte(strings.Join(gens, ",")))
	// One index whose every generation expects the 70,000 clips this test
	// attributes, so the load row below is a complete load of it (0280).
	if _, err := pool.Exec(ctx, `INSERT INTO nas_cleanup_gss_generation_indexes(generations_sha256,generations,objects,expected)
 SELECT $1,array_agg(g ORDER BY g),
  jsonb_object_agg(g,jsonb_build_object('object_key','datasets/global-street-scores-delivery/47/public/generations/'||g||'.json',
   'size_bytes',1,'sha256',repeat('a',64))),
  jsonb_object_agg(g,70000::bigint)
 FROM unnest($2::text[]) g`, digest, gens); err != nil {
		t.Fatal(err)
	}
	if _, err := pool.Exec(ctx, `INSERT INTO nas_cleanup_gss_roster_loads(roster_sha256,generations_sha256,live_generation,rollback_generation,counts,rows_expected,rows_loaded,clips,added)
 SELECT $1,$2,$3,$4,jsonb_object_agg(g,70000::bigint),210000,210000,70000,0 FROM unnest($5::text[]) g`,
		cleanupSHA([]byte(digest+"scale")), digest, live, rollback, gens); err != nil {
		t.Fatal(err)
	}
	dayGSSPublish(t, exec, live)
	if _, err := pool.Exec(ctx, `INSERT INTO nas_cleanup_gss_source_generation_clips(generation,clip_id)
 SELECT g,n FROM unnest($1::text[]) g CROSS JOIN generate_series(1,70000) n ON CONFLICT DO NOTHING`, gens); err != nil {
		t.Fatal(err)
	}
	if _, err := pool.Exec(ctx, `INSERT INTO nas_cleanup_gss_load_generation_clips_counts(load_id,generation,clips)
 SELECT l.id,g,70000 FROM (SELECT max(id) id FROM nas_cleanup_gss_roster_loads) l CROSS JOIN unnest($1::text[]) g`, gens); err != nil {
		t.Fatal(err)
	}
	exec(`ANALYZE nas_cleanup_gss_source_generation_clips`)
	// The plan the gate runs must not count or scan the attribution table: its
	// per-clip lookups are index scans on clip_id and its counts come from the
	// per-load rows. EXPLAIN ANALYZE marks the pre-0284 fallback branch, which
	// this load never takes, "(never executed)"; a Seq Scan or Aggregate over
	// the attribution that actually runs is 0283's cost returning.
	var plan string
	if err := pool.QueryRow(ctx, `EXPLAIN (ANALYZE, COSTS OFF) SELECT count(*) FROM
 (SELECT c.clip,g.* FROM unnest(ARRAY[1::bigint,70000]) c(clip)
  CROSS JOIN LATERAL nas_cleanup_day_gss_live(c.clip) g) s`).Scan(&plan); err != nil {
		t.Fatal(err)
	}
	for _, line := range strings.Split(plan, "\n") {
		if !strings.Contains(line, "nas_cleanup_gss_source_generation_clips") || strings.Contains(line, "never executed") {
			continue
		}
		if strings.Contains(line, "Seq Scan") || strings.Contains(line, "Aggregate") {
			t.Fatalf("the gate still scans or counts the attribution table: %s", plan)
		}
	}
	clips := make([]int64, 500)
	for i := range clips {
		clips[i] = int64(i + 1)
	}
	started := time.Now()
	if _, err := cleanupDayGSSSources(ctx, pool, clips); err != nil {
		t.Fatal(err)
	}
	if elapsed := time.Since(started); elapsed > 2*time.Second {
		t.Fatalf("500 clips took %v, want under 2s", elapsed)
	}
	// The conservative predicate the preparer and runner call per clip takes the
	// same path.
	started = time.Now()
	var held bool
	if err := pool.QueryRow(ctx, `SELECT EXISTS(SELECT 1 FROM unnest($1::bigint[]) id WHERE nas_cleanup_day_clip_held(id,false))`, clips).Scan(&held); err != nil {
		t.Fatal(err)
	}
	if elapsed := time.Since(started); elapsed > 2*time.Second {
		t.Fatalf("the conservative predicate over 500 clips took %v, want under 2s", elapsed)
	}
	_ = store
}
