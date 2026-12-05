package api

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/daydemir/stoarama/backend/internal/config"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/jackc/pgx/v5/pgxpool"
)

// swapDay is inside stream 3's fixture keep window [09-16, 10-06).
const swapDay = "2026-09-25"

// daySwapOutput catalogues one collated output of swapDay covering clips at
// size, and returns its joined/ relative path. acked records the NAS ACK at
// that exact path and size. Distinct synthetic gen2 hour slots model
// adversarial overlapping cover claims without inventing unsupported generations.
func daySwapOutput(t *testing.T, ctx context.Context, pool *pgxpool.Pool, id, size int64, acked bool, clips ...int64) string {
	t.Helper()
	d := dayDate(swapDay)
	rel := dayPlazaDir(dayFixtureFolder, d) + "/" + strings.TrimSuffix(dayPlazaName(d, "10"), ".mp4") + fmt.Sprintf("_part_%02d_100000-101000.mp4", id)
	at := dayAt(swapDay, "100000")
	tx, err := pool.Begin(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer tx.Rollback(ctx)
	for _, q := range []struct {
		sql  string
		args []any
	}{
		{`SET LOCAL session_replication_role=replica`, nil},
		{`INSERT INTO recording_collation_hours(id,hour_id,batch_id,generation,recording_id,local_date,delivery_hour,status,manifest_object_key,
 manifest_sha256,manifest,source_clip_count,included_clip_count,excluded_clip_count,join_count,split_count)
 VALUES($1::bigint,'b__recording-30__date-2026-09-25__hour-'||lpad($1::text,2,'0')||'__generation-2','b',2,30,'2026-09-25',$1::smallint,'collated','m'||$1::text,repeat('a',64),'{}',1,1,0,0,0)`, []any{id}},
		{`INSERT INTO recording_collation_outputs(id,collation_hour_id,part,parts,object_key,nas_relative_path,size_bytes,sha256,start_at,end_at,source_clip_ids,r2_verified_at)
 VALUES($1::bigint,$1::bigint,1,1,'joined/b/objects/'||repeat('c',63)||$1::text||'.mp4',$2,$3,repeat('c',63)||$1::text,$4,$5,$6,now())`, []any{id, rel, size, at, at.Add(10 * time.Minute), clips}},
	} {
		if _, err = tx.Exec(ctx, q.sql, q.args...); err != nil {
			t.Fatal(err)
		}
	}
	if acked {
		if _, err = tx.Exec(ctx, `INSERT INTO recording_collation_output_acks(output_id,connection_id,nas_relative_path,size_bytes,sha256)
 VALUES($1::bigint,13,$2,$3,repeat('c',63)||$1::text)`, id, rel, size); err != nil {
			t.Fatal(err)
		}
	}
	if err = tx.Commit(ctx); err != nil {
		t.Fatal(err)
	}
	return "joined/" + rel
}

// daySwapDeliveryContributor records output's object as a held delivery key,
// so it is a contributor (0289) of each source hold on the clips it names.
func daySwapDeliveryContributor(exec func(string, ...any), output int64) {
	exec(fmt.Sprintf(`BEGIN; SET LOCAL session_replication_role=replica;
INSERT INTO delivery_keep_holds(bucket,object_key,etag,size_bytes,kind,relative_path)
 SELECT 'fixture',object_key,'etag',size_bytes,'live_file','' FROM recording_collation_outputs WHERE id=%d;
COMMIT`, output))
}

// daySwapFixture: clips 1 and 2 of swapDay are covered by acked output 7;
// clip 3 has only output 8, which the NAS never acknowledged.
func daySwapFixture(t *testing.T) (*pgxpool.Pool, func(string, ...any), nasCleanupDayUnit, string, string) {
	pool, exec, clip := dayFixture(t)
	ctx := context.Background()
	at := dayAt(swapDay, "100000")
	for i, hhmmss := range []string{"100000", "100100", "100200"} {
		clip(int64(i+1), swapDay, hhmmss, int64(100*(i+1)), at.Add(time.Duration(i)*time.Minute), at.Add(time.Duration(i+1)*time.Minute))
	}
	covered := daySwapOutput(t, ctx, pool, 7, 150, true, 1, 2)
	daySwapPhysicalCheck(t, exec, 30, swapDay, covered, 150)
	unacked := daySwapOutput(t, ctx, pool, 8, 250, false, 3)
	d := dayDate(swapDay)
	unit := dayNamed(nasCleanupDayUnit{RelativeDir: dayPlazaDir(dayFixtureFolder, d), LocalDate: swapDay, StreamID: 3},
		dayMedia(d, "100000", 100), dayMedia(d, "100100", 200))
	return pool, exec, unit, covered, unacked
}

func TestNASCleanupDaySwapAdmission(t *testing.T) {
	pool, exec, unit, covered, unacked := daySwapFixture(t)
	ctx := context.Background()
	w, _, _, err := cleanupDayStatic(ctx, pool, unit)
	if err != nil || !cleanupDaySwap(w, unit) || cleanupDayModeOf(w, unit) != nasCleanupDayNames {
		t.Fatalf("an in-window raw plaza day names its clips as a swap: %v", err)
	}
	// The same in-window day as a directory-mode unit stays.
	dir := nasCleanupDayUnit{RelativeDir: unit.RelativeDir, LocalDate: swapDay, StreamID: 3, Files: 3, Bytes: 600}
	if _, _, err := cleanupDayCheck(ctx, pool, dir, nil, cleanupDayGSSProof{}); err == nil || !strings.Contains(err.Error(), "live keep window") {
		t.Fatalf("an in-window directory-mode unit qualified: %v", err)
	}
	entries, covers, err := cleanupDayCheck(ctx, pool, unit, nil, cleanupDayGSSProof{})
	if files, bytes := cleanupDayMedia(entries); err != nil || files != 2 || bytes != 300 ||
		fmt.Sprint(covers) != fmt.Sprint([]nasCleanupDayCover{{RelativePath: covered, SizeBytes: 150}}) {
		t.Fatalf("covered swap: %v %v %v", entries, covers, err)
	}
	// Clip 3's only output is not on the NAS: naming it refuses the unit.
	d := dayDate(swapDay)
	all := dayNamed(nasCleanupDayUnit{RelativeDir: unit.RelativeDir, LocalDate: swapDay, StreamID: 3},
		dayMedia(d, "100000", 100), dayMedia(d, "100100", 200), dayMedia(d, "100200", 300))
	if _, _, err := cleanupDayCheck(ctx, pool, all, nil, cleanupDayGSSProof{}); err == nil ||
		!strings.Contains(err.Error(), nasCleanupDaySwapUncoveredBlock+": clips 3") {
		t.Fatalf("an uncovered clip qualified: %v", err)
	}
	// A swap deletes exactly its names: a name not on the NAS, one at another
	// size, or a NAS file that is not the catalogued clip refuses the unit.
	for _, names := range [][]nasCleanupDayName{
		{dayMedia(d, "100000", 100), dayMedia(d, "100100", 200), dayMedia(d, "100500", 50)},
		{dayMedia(d, "100000", 100), dayMedia(d, "100100", 201)},
	} {
		u := dayNamed(nasCleanupDayUnit{RelativeDir: unit.RelativeDir, LocalDate: swapDay, StreamID: 3}, names...)
		if _, _, err := cleanupDayCheck(ctx, pool, u, nil, cleanupDayGSSProof{}); err == nil || err.Error() != nasCleanupDaySwapNamesBlock {
			t.Fatalf("a swap with a mismatched name qualified: %v %v", names, err)
		}
	}
	exec(`UPDATE recording_clips SET size_bytes=size_bytes+1 WHERE id=2`)
	if _, _, err := cleanupDayCheck(ctx, pool, unit, nil, cleanupDayGSSProof{}); err == nil || err.Error() != nasCleanupDaySwapNamesBlock {
		t.Fatalf("a NAS file that is not the catalogued clip qualified: %v", err)
	}
	exec(`UPDATE recording_clips SET size_bytes=size_bytes-1 WHERE id=2`)
	// Two catalogued clips at one approved path, the other name gone: the
	// counts agree, the names do not.
	exec(`BEGIN; SET LOCAL session_replication_role=replica;
CREATE TEMP TABLE dup_clip ON COMMIT DROP AS SELECT * FROM recording_clips WHERE id=1;
UPDATE dup_clip SET id=4,object_key=object_key||'-dup';
INSERT INTO recording_clips SELECT * FROM dup_clip;
CREATE TEMP TABLE dup_file ON COMMIT DROP AS SELECT * FROM nas_inventory_files WHERE clip_id=1;
UPDATE dup_file SET clip_id=4;
INSERT INTO nas_inventory_files SELECT * FROM dup_file;
UPDATE nas_inventory_files SET state='missing' WHERE clip_id=2;
COMMIT`)
	if _, _, err := cleanupDayCheck(ctx, pool, unit, nil, cleanupDayGSSProof{}); err == nil || err.Error() != nasCleanupDaySwapNamesBlock {
		t.Fatalf("a duplicated catalogue path stood in for a missing name: %v", err)
	}
	// A second catalogued clip at an approved path, itself not on the NAS:
	// still ambiguous, so the unit refuses.
	exec(`BEGIN; SET LOCAL session_replication_role=replica; UPDATE nas_inventory_files SET state='present' WHERE clip_id=2;
UPDATE nas_inventory_files SET state='missing' WHERE clip_id=4; COMMIT`)
	if _, _, err := cleanupDayCheck(ctx, pool, unit, nil, cleanupDayGSSProof{}); err == nil || err.Error() != nasCleanupDaySwapNamesBlock {
		t.Fatalf("a catalogued path shared with a clip off the NAS qualified: %v", err)
	}
	exec(`BEGIN; SET LOCAL session_replication_role=replica; DELETE FROM nas_inventory_files WHERE clip_id=4; DELETE FROM recording_clips WHERE id=4; COMMIT`)
	if _, _, err := cleanupDayCheck(ctx, pool, unit, nil, cleanupDayGSSProof{}); err != nil {
		t.Fatalf("fixture: the unit should qualify again: %v", err)
	}
	// A verified delivery receipt at the output's exact path and size is NAS
	// presence too; one at another size is not.
	receipt := func(size int64) {
		exec(`DELETE FROM nas_r2_copy_items WHERE source_id=8`)
		exec(`INSERT INTO nas_r2_copy_items(connection_id,kind,source_id,manifest_sha256,policy_sha256,state,item,delivery_receipt)
 VALUES(13,'collated',8,repeat('a',64),repeat('b',64),'verified',jsonb_build_object('relative_path',$1::text),
  jsonb_build_object('relative_path',$1::text,'size_bytes',$2::bigint))`, unacked, size)
	}
	receipt(249)
	if _, _, err := cleanupDayCheck(ctx, pool, all, nil, cleanupDayGSSProof{}); err == nil || !strings.Contains(err.Error(), nasCleanupDaySwapUncoveredBlock) {
		t.Fatalf("a resized delivery receipt covered clip 3: %v", err)
	}
	receipt(250)
	if _, covers, err := cleanupDayCheck(ctx, pool, all, nil, cleanupDayGSSProof{}); err != nil || len(covers) != 2 || covers[1].RelativePath != unacked {
		t.Fatalf("a verified delivery receipt did not cover clip 3: %v %v", covers, err)
	}
	// A held output (a delivery path hold) covers (0306): the hold keeps it on
	// the NAS against every cleanup lane.
	exec(fmt.Sprintf(`BEGIN; SET LOCAL session_replication_role=replica;
INSERT INTO delivery_keep_holds(bucket,object_key,etag,size_bytes,kind,relative_path) VALUES('fixture','held/7','etag',150,'live_file','%s');
COMMIT`, covered))
	if _, covers, err := cleanupDayCheck(ctx, pool, unit, nil, cleanupDayGSSProof{}); err != nil ||
		fmt.Sprint(covers) != fmt.Sprint([]nasCleanupDayCover{{RelativePath: covered, SizeBytes: 150}}) {
		t.Fatalf("a held output did not cover: %v %v", covers, err)
	}
	dayFixtureRemoveDeliveryHold(exec, `DELETE FROM delivery_keep_holds WHERE object_key='held/7'`)
	// An output a collated day unit names may leave the NAS: it covers nothing.
	exec(`INSERT INTO nas_cleanup_day_plans(id,account_id,connection_id,label,policy_sha256,plan_sha256,units,files,bytes,gss_index_sha256)
 VALUES(90,47,13,'collated-claim',$1,repeat('f',64),1,1,150,'')`, cleanupPolicySHA)
	exec(`INSERT INTO nas_cleanup_day_units(plan_id,ordinal,stream_id,relative_dir,local_date,files,bytes,names)
 VALUES(90,1,3,$1,$2,1,150,jsonb_build_array(jsonb_build_object('name',$3::text,'size_bytes',150)))`,
		covered[:strings.LastIndex(covered, "/")], swapDay, covered[strings.LastIndex(covered, "/")+1:])
	if _, _, err := cleanupDayCheck(ctx, pool, unit, nil, cleanupDayGSSProof{}); err == nil || !strings.Contains(err.Error(), nasCleanupDaySwapUncoveredBlock) {
		t.Fatalf("an output named by a collated day unit covered: %v", err)
	}
	exec(`UPDATE nas_cleanup_day_units SET state='retired' WHERE plan_id=90`)
	// A delivery source hold leaves with the swap only while every stitched
	// copy of the clip stays on the NAS (0306); an incident hold never does.
	exec(`BEGIN; SET LOCAL session_replication_role=replica; INSERT INTO delivery_nas_source_holds(clip_id) VALUES(1); COMMIT`)
	if _, _, err := cleanupDayCheck(ctx, pool, unit, nil, cleanupDayGSSProof{}); err == nil || !strings.Contains(err.Error(), "held") {
		t.Fatalf("a delivery source hold with no attributable contributor was waived: %v", err)
	}
	daySwapDeliveryContributor(exec, 7)
	if _, _, err := cleanupDayCheck(ctx, pool, unit, nil, cleanupDayGSSProof{}); err != nil {
		t.Fatalf("a source-held clip whose stitched copies are on the NAS did not swap: %v", err)
	}
	daySwapOutput(t, ctx, pool, 9, 90, false, 1)
	if _, _, err := cleanupDayCheck(ctx, pool, unit, nil, cleanupDayGSSProof{}); err == nil || !strings.Contains(err.Error(), "held") {
		t.Fatalf("a source-held clip with a stitched copy off the NAS qualified: %v", err)
	}
	exec(`DELETE FROM recording_collation_outputs WHERE id=9`)
	exec(`BEGIN; SET LOCAL session_replication_role=replica; DELETE FROM delivery_nas_source_holds; COMMIT`)
	exec(`BEGIN; SET LOCAL session_replication_role=replica; CREATE OR REPLACE VIEW nas_cleanup_incident_roster AS SELECT * FROM (VALUES ('raw'::text,1::bigint,''::text,''::text,ARRAY[1]::bigint[])) v(kind,source_id,bucket,object_key,raw_source_ids); COMMIT`)
	if _, _, err := cleanupDayCheck(ctx, pool, unit, nil, cleanupDayGSSProof{}); err == nil || !strings.Contains(err.Error(), "held") {
		t.Fatalf("an incident-held clip qualified: %v", err)
	}
	exec(`BEGIN; SET LOCAL session_replication_role=replica; CREATE OR REPLACE VIEW nas_cleanup_incident_roster AS SELECT * FROM (VALUES ('raw'::text,-1::bigint,''::text,''::text,ARRAY[-1]::bigint[])) v(kind,source_id,bucket,object_key,raw_source_ids); COMMIT`)
	// An unnamed clip's hold does not keep the named ones.
	exec(`BEGIN; SET LOCAL session_replication_role=replica; INSERT INTO delivery_nas_source_holds(clip_id) VALUES(3); COMMIT`)
	if _, _, err := cleanupDayCheck(ctx, pool, unit, nil, cleanupDayGSSProof{}); err != nil {
		t.Fatalf("an unnamed held clip kept the swap: %v", err)
	}
}

// daySwapEnabled admits and enables the fixture's swap unit, and returns the
// permit call and the unit's (state, attempt, pilot spend).
func daySwapEnabled(t *testing.T) (*pgxpool.Pool, func(string, ...any), nasCleanupDayUnit, string,
	func(string) *httptest.ResponseRecorder, func() (string, int, int64)) {
	pool, exec, unit, covered, _ := daySwapFixture(t)
	ctx := context.Background()
	s := &Server{pool: pool, cfg: config.Config{NASCleanupDeletionEnabled: true, NASCleanupDayNonKEEnabled: true}}
	dayGSSRoster(t, exec, 1)
	units := []nasCleanupDayUnit{unit}
	sha := cleanupDayDigest(units)
	if w := dayCall(s.handleServiceNASCleanupDayCreate, "", map[string]any{"label": "kday-swap", "policy_sha256": cleanupPolicySHA,
		"plan_sha256": sha, "files": 2, "bytes": 300, "units": units}); w.Code != 200 {
		t.Fatalf("admission: %d %s", w.Code, w.Body)
	}
	var planID int64
	if err := pool.QueryRow(ctx, `SELECT id FROM nas_cleanup_day_plans WHERE label='kday-swap'`).Scan(&planID); err != nil {
		t.Fatal(err)
	}
	if w := dayCall(s.handleServiceNASCleanupDayControl, fmt.Sprint(planID), map[string]any{"plan_sha256": sha, "mode": "enabled",
		"reason": "fixture", "approval_hours": 1}); w.Code != 200 {
		t.Fatalf("enable: %d %s", w.Code, w.Body)
	}
	permit := func(version string) *httptest.ResponseRecorder {
		t.Helper()
		exec(`UPDATE connections SET client_version=$1,client_boot_id='fixture-boot',last_seen_at=now() WHERE id=13`, version)
		return cleanupCall(t, s.handleAccountNASCleanupDayPermit, 47, 47, "", "", map[string]any{"client_version": version}, "fixture-boot "+version)
	}
	state := func() (st string, attempt int, spent int64) {
		t.Helper()
		if err := pool.QueryRow(ctx, `SELECT u.state,u.attempt,(SELECT spent_units FROM nas_cleanup_day_pilot_bounds WHERE singleton)
 FROM nas_cleanup_day_units u WHERE u.plan_id=$1 AND u.stream_id<100000`, planID).Scan(&st, &attempt, &spent); err != nil {
			t.Fatal(err)
		}
		return
	}
	return pool, exec, unit, covered, permit, state
}

// Only the swap-day release is permitted a swap, and its permit lists covers.
// Another release's attempt leaves the unit untouched.
func TestNASCleanupDaySwapPermit(t *testing.T) {
	_, _, unit, covered, permit, state := daySwapEnabled(t)
	for _, version := range []string{nasLiveWindowDayClientVersion, nasDayInventoryClientVersion} {
		if w := permit(version); w.Code != 409 || !strings.Contains(w.Body.String(), nasCleanupDaySwapClientBlock) {
			t.Fatalf("%s was permitted a swap: %d %s", version, w.Code, w.Body)
		}
		if st, attempt, spent := state(); st != "pending" || attempt != 0 || spent != 0 {
			t.Fatalf("%s refusal changed the unit: %s %d %d", version, st, attempt, spent)
		}
	}
	w := permit(nasSwapDayClientVersion)
	var out struct {
		Unit map[string]json.RawMessage `json:"unit"`
	}
	if w.Code != 200 || json.Unmarshal(w.Body.Bytes(), &out) != nil || out.Unit == nil {
		t.Fatalf("swap permit: %d %s", w.Code, w.Body)
	}
	if got, want := string(out.Unit["covers"]), fmt.Sprintf(`[{"relative_path":%q,"size_bytes":150}]`, covered); got != want {
		t.Fatalf("covers %s, want %s", got, want)
	}
	var typed struct {
		Unit nasCleanupDayPermit `json:"unit"`
	}
	if p := &typed.Unit; json.Unmarshal(w.Body.Bytes(), &typed) != nil || p.Mode != nasCleanupDayNames ||
		len(p.Entries) != 2 || p.KeepStartAt.IsZero() || p.Bytes != 300 {
		t.Fatalf("swap permit body: %s", w.Body)
	}
	if st, attempt, spent := state(); st != "permitted" || attempt != 1 || spent != 1 {
		t.Fatalf("swap permit state: %s %d %d", st, attempt, spent)
	}
	// The swap's status counts its names receipt once, as names mode.
	status := nasCleanupDayStatusUnit{nasCleanupDayUnit: unit, Receipts: []nasCleanupDayReceipt{
		{Attempt: 1, Outcome: nasCleanupDayPartial, MediaFiles: 1, MediaBytes: 100, ClientVersion: nasSwapDayClientVersion},
		{Attempt: 2, Outcome: nasCleanupDayDeleted, MediaFiles: 2, MediaBytes: 300, ClientVersion: nasSwapDayClientVersion}}}
	if files, bytes := cleanupDayDeletedMedia([]nasCleanupDayStatusUnit{status}); files != 2 || bytes != 300 {
		t.Fatalf("swap deleted media %d files %d bytes", files, bytes)
	}
}

func TestNASCleanupDaySwapMissingPhysicalCheckDefersWithoutHalt(t *testing.T) {
	pool, exec, _, _, permit, state := daySwapEnabled(t)
	ctx := context.Background()
	// A newer physical observation is incomplete for this particular day.
	exec(`INSERT INTO nas_delivery_check_results(result_sha256,generation,map_sha256,issues,checked_files,checked_bytes)
	SELECT repeat('3',64),generation,repeat('2',64),'[]'::jsonb,1,123 FROM gss_public_generation_pin;
	INSERT INTO nas_delivery_checks(result_sha256,observed_at,client_version)
	VALUES(repeat('3',64),now(),'r2-copy-v8-serve-check')`)
	w := permit(nasSwapDayClientVersion)
	var out struct {
		Unit *nasCleanupDayPermit `json:"unit"`
	}
	if w.Code != 200 || json.Unmarshal(w.Body.Bytes(), &out) != nil || out.Unit != nil {
		t.Fatalf("missing proof permit: %d %s", w.Code, w.Body)
	}
	if st, attempt, spent := state(); st != "pending" || attempt != 0 || spent != 0 {
		t.Fatalf("deferral changed state: %s %d %d", st, attempt, spent)
	}
	var halts int
	if err := pool.QueryRow(ctx, `SELECT count(*) FROM nas_cleanup_day_swap_halts`).Scan(&halts); err != nil || halts != 0 {
		t.Fatalf("deferral halted lane: %d %v", halts, err)
	}
	// A new complete observation restores eligibility without a new plan.
	exec(`INSERT INTO nas_delivery_checks(result_sha256,observed_at,client_version)
	VALUES(repeat('f',64),now(),'r2-copy-v8-serve-check')`)
	w = permit(nasSwapDayClientVersion)
	if w.Code != 200 || json.Unmarshal(w.Body.Bytes(), &out) != nil || out.Unit == nil {
		t.Fatalf("fresh proof permit: %d %s", w.Code, w.Body)
	}
}

// A swap re-checks every stitched copy at permit time: a source-held clip whose
// second copy appeared off the NAS after enable is refused, never permitted.
func TestNASCleanupDaySwapPermitRefusesACopyLostAfterEnable(t *testing.T) {
	pool, exec, _, _, permit, state := daySwapEnabled(t)
	ctx := context.Background()
	halted := func() *int64 {
		t.Helper()
		var h *int64
		if err := pool.QueryRow(ctx, `SELECT nas_cleanup_day_swap_halted(13)`).Scan(&h); err != nil {
			t.Fatal(err)
		}
		return h
	}
	// A re-check that cannot complete (here the cover read errors) is no
	// mismatch: nothing permitted or recorded, the unit retries, and the units
	// behind it still get their turn (here one with no live window, whose own lane check answers 409).
	away := func() *httptest.ResponseRecorder {
		t.Helper()
		exec(`ALTER FUNCTION nas_cleanup_day_swap_covers(bigint[]) RENAME TO nas_cleanup_day_swap_covers_away`)
		defer exec(`ALTER FUNCTION nas_cleanup_day_swap_covers_away(bigint[]) RENAME TO nas_cleanup_day_swap_covers`)
		return permit(nasSwapDayClientVersion)
	}
	if w := away(); w.Code != 503 || !strings.Contains(w.Body.String(), nasCleanupDaySwapRetryBlock) {
		t.Fatalf("an incomplete re-check: %d %s", w.Code, w.Body)
	}
	if st, attempt, spent := state(); st != "pending" || attempt != 0 || spent != 0 || halted() != nil {
		t.Fatalf("an incomplete re-check changed the unit or halted: %s %d %d", st, attempt, spent)
	}
	exec(`INSERT INTO nas_cleanup_day_units(plan_id,ordinal,stream_id,relative_dir,local_date,files,bytes)
 SELECT plan_id,ordinal+1,stream_id+100000,relative_dir||'-behind',local_date,1,1 FROM nas_cleanup_day_units`)
	if w := away(); w.Code == 503 || !strings.Contains(w.Body.String(), "window") {
		t.Fatalf("an incomplete re-check blocked the unit behind it: %d %s", w.Code, w.Body)
	}
	if st, attempt, spent := state(); st != "pending" || attempt != 0 || spent != 0 || halted() != nil {
		t.Fatalf("an incomplete re-check changed the unit or halted: %s %d %d", st, attempt, spent)
	}
	// The first mismatch refuses the unit and halts the swap lane (0306), even
	// for a resumed unit (attempt 1), which would otherwise halt every day lane.
	exec(`UPDATE nas_cleanup_day_units SET state='permitted',attempt=1,permit_token_sha256=repeat('a',64),permit_expires_at=now()-interval '1 minute' WHERE stream_id<100000`)
	exec(`BEGIN; SET LOCAL session_replication_role=replica; INSERT INTO delivery_nas_source_holds(clip_id) VALUES(1); COMMIT`)
	daySwapDeliveryContributor(exec, 7)
	daySwapOutput(t, ctx, pool, 9, 90, false, 1)
	if w := permit(nasSwapDayClientVersion); w.Code != 409 || !strings.Contains(w.Body.String(), nasCleanupDaySwapRecheckBlock) {
		t.Fatalf("a swap whose stitched copy left the NAS after enable: %d %s", w.Code, w.Body)
	}
	var refusal string
	var unitID int64
	if err := pool.QueryRow(ctx, `SELECT refusal,unit_id FROM nas_cleanup_day_swap_halts`).Scan(&refusal, &unitID); err != nil ||
		!strings.HasPrefix(refusal, nasCleanupDaySwapRecheckBlock) || !strings.Contains(refusal, "catalogued clip is held") {
		t.Fatalf("no swap halt recorded: %q %v", refusal, err)
	}
	if st, attempt, spent := state(); st != "refused" || attempt != 1 || spent != 0 {
		t.Fatalf("a refused swap: %s %d %d", st, attempt, spent)
	}
	// Only the swap lane halts: the day lane's own halt reads nothing.
	if h := halted(); h == nil || *h != unitID {
		t.Fatalf("the swap lane is not halted at unit %d: %v", unitID, h)
	}
	var lane int64
	if err := pool.QueryRow(ctx, nasCleanupDayHaltSQL, 13).Scan(&lane); !errors.Is(err, pgx.ErrNoRows) {
		t.Fatalf("a swap mismatch halted the whole day lane: %d %v", lane, err)
	}
	for _, del := range []string{`DELETE FROM nas_cleanup_day_swap_halts`,
		`BEGIN; SET LOCAL session_replication_role=replica; DELETE FROM nas_cleanup_day_swap_halts; COMMIT`} {
		if _, err := pool.Exec(ctx, del); err == nil {
			t.Fatalf("a swap halt was deleted: %s", del)
		}
	}
}

// While the swap lane is halted no swap unit, in any plan, is permitted; it
// stays pending until an audited lift (0306 nas_cleanup_day_swap_halt_lifts)
// reopens the lane.
func TestNASCleanupDaySwapHaltRefusesSwapsUntilLifted(t *testing.T) {
	for _, lifted := range []bool{false, true} {
		pool, exec, _, _, permit, state := daySwapEnabled(t)
		exec(`INSERT INTO nas_cleanup_day_plans(id,account_id,connection_id,label,policy_sha256,plan_sha256,units,files,bytes,gss_index_sha256)
 VALUES(92,47,13,'kswap-earlier',$1,repeat('d',64),1,1,1,'')`, cleanupPolicySHA)
		exec(`INSERT INTO nas_cleanup_day_units(plan_id,ordinal,stream_id,relative_dir,local_date,files,bytes,state,refusal)
 VALUES(92,1,3,'fixture/earlier','2026-09-24',1,1,'refused','fixture mismatch')`)
		exec(`INSERT INTO nas_cleanup_day_swap_halts(unit_id,refusal) SELECT id,'fixture mismatch' FROM nas_cleanup_day_units WHERE plan_id=92`)
		exec(`UPDATE nas_cleanup_day_plans SET mode='retired' WHERE id=92`)
		if lifted {
			exec(`INSERT INTO nas_cleanup_day_swap_halt_lifts(unit_id,operator,reason) SELECT id,'fixture','reviewed' FROM nas_cleanup_day_units WHERE plan_id=92`)
		}
		permit(nasSwapDayClientVersion)
		st, attempt, _ := state()
		var refusal string
		if err := pool.QueryRow(context.Background(), `SELECT refusal FROM nas_cleanup_day_units u JOIN nas_cleanup_day_plans p ON p.id=u.plan_id
 WHERE p.label='kday-swap'`).Scan(&refusal); err != nil {
			t.Fatal(err)
		}
		if lifted && (st != "permitted" || attempt != 1) || !lifted && (st != "pending" || attempt != 0 || refusal != "") {
			t.Fatalf("lifted=%v: %s %d %q", lifted, st, attempt, refusal)
		}
	}
}

// Only a read that could not complete is transient; a refusal the data decided
// never is.
func TestNASCleanupDayTransient(t *testing.T) {
	for _, c := range []struct {
		err  error
		want bool
	}{
		{&pgconn.PgError{Code: "57014"}, true},
		{fmt.Errorf("covers: %w", &pgconn.PgError{Code: "42883"}), true},
		{fmt.Errorf("read: %w", context.DeadlineExceeded), true},
		{fmt.Errorf("R2 unavailable for the Keep Everything survivor check: %w", errCleanupDayUnanswered), true},
		{errors.New("catalogued clip is held"), false},
		{errors.New(nasCleanupDaySwapNamesBlock), false},
		{fmt.Errorf("%s: clips 3", nasCleanupDaySwapUncoveredBlock), false},
		{fmt.Errorf("%s: clips 3", nasCleanupKECoverBlock), false},
	} {
		if got := cleanupDayTransient(c.err); got != c.want {
			t.Fatalf("%v: transient %v, want %v", c.err, got, c.want)
		}
	}
}

// An outside-window unit never carries covers, whatever the release.
func TestNASCleanupDaySwapOutsideWindowHasNoCovers(t *testing.T) {
	pool, _, clip := dayFixture(t)
	ctx := context.Background()
	at := dayAt("2026-10-10", "103000")
	clip(4, "2026-10-10", "103000", 500, at, at.Add(time.Minute))
	u := nasCleanupDayUnit{RelativeDir: dayPlazaDir(dayFixtureFolder, dayDate("2026-10-10")), LocalDate: "2026-10-10", StreamID: 3, Files: 1, Bytes: 500}
	w, _, _, err := cleanupDayStatic(ctx, pool, u)
	if err != nil || cleanupDaySwap(w, u) || cleanupDayModeOf(w, u) != nasCleanupDayDir {
		t.Fatalf("an outside-window plaza day is a plain dir unit: %v", err)
	}
	if _, covers, err := cleanupDayCheck(ctx, pool, u, nil, cleanupDayGSSProof{}); err != nil || covers != nil {
		t.Fatalf("outside-window covers %v %v", covers, err)
	}
}

// TestNASCleanupDaySwapClipHeld is 0306's swap hold: a GSS or delivery source
// hold is waived only while every stitched copy of the clip is on the NAS at its
// exact path and size (and there is one); incidents and a raw clip that is
// itself delivered always hold; Keep Everything keeps its whole predicate.
func TestNASCleanupDaySwapClipHeld(t *testing.T) {
	pool, exec, _, _, _ := daySwapFixture(t)
	ctx := context.Background()
	held := func(clip int64, ke bool) bool {
		t.Helper()
		var h bool
		if err := pool.QueryRow(ctx, `SELECT nas_cleanup_day_swap_clip_held($1,$2)`, clip, ke).Scan(&h); err != nil {
			t.Fatal(err)
		}
		return h
	}
	replica := func(sql string, args ...any) {
		t.Helper()
		exec(`BEGIN; SET LOCAL session_replication_role=replica; `+sql+`; COMMIT`, args...)
	}
	if held(1, false) || held(3, false) {
		t.Fatal("an unheld clip is held")
	}
	// The unattributed historical GSS hold (0300) answers one unknown row.
	dayGSSRoster(t, exec, 1)
	replica(`INSERT INTO nas_cleanup_gss_source_holds(clip_id) VALUES(1),(3)`)
	var known bool
	if err := pool.QueryRow(ctx, `SELECT object_known FROM nas_cleanup_day_gss_live(1)`).Scan(&known); err != nil || known {
		t.Fatalf("fixture: clip 1 is not an unattributed GSS source: %v %v", known, err)
	}
	// Clip 1's one stitched copy (output 7) is acked on the NAS: waived.
	if held(1, false) {
		t.Fatal("a GSS source whose every stitched copy is on the NAS is held")
	}
	if !held(3, false) {
		t.Fatal("a GSS source whose stitched copy is off the NAS is not held")
	}
	// A pin the latest roster load did not serve live proves nothing (0300's
	// held_without_proof answers the same unknown row): held.
	replica(`DELETE FROM gss_public_generation_pin`)
	if !held(1, false) {
		t.Fatal("an unattributed GSS hold was waived under an unproven pin")
	}
	replica(`INSERT INTO gss_public_generation_pin(generation) VALUES('` + dayGSSLive + `')`)
	// An attributed live generation with no recorded output is not the
	// unattributed hold: held, whatever the NAS holds.
	replica(`INSERT INTO nas_cleanup_gss_source_generation_clips(generation,clip_id) VALUES('` + dayGSSLive + `',1)`)
	if !held(1, false) {
		t.Fatal("an attributed GSS source with no recorded output was waived")
	}
	// Its recorded object must be a stitched copy of the clip at the registry's
	// exact key AND size.
	replica(`INSERT INTO nas_cleanup_gss_source_outputs(generation,object_key,clip_id,size_bytes,etag)
 SELECT '` + dayGSSLive + `',object_key,1,size_bytes+1,'' FROM recording_collation_outputs WHERE id=7`)
	if !held(1, false) {
		t.Fatal("a GSS object at another size than its stitched copy was waived")
	}
	replica(`UPDATE nas_cleanup_gss_source_outputs SET size_bytes=150 WHERE clip_id=1`)
	if held(1, false) {
		t.Fatal("a GSS object that is the clip's on-NAS stitched copy at its exact size is held")
	}
	// The same attributed clip under an unproven pin: held.
	replica(`DELETE FROM gss_public_generation_pin`)
	if !held(1, false) {
		t.Fatal("an attributed GSS source was waived under an unproven pin")
	}
	replica(`INSERT INTO gss_public_generation_pin(generation) VALUES('` + dayGSSLive + `')`)
	// A known GSS object that is no collated output (an R2-only delivery
	// object): held, though every stitched copy is on the NAS.
	replica(`UPDATE nas_cleanup_gss_source_outputs SET object_key='datasets/global-street-scores-delivery/47/assets/r2-only' WHERE clip_id=1`)
	if !held(1, false) {
		t.Fatal("a GSS source of an R2-only object was waived")
	}
	replica(`DELETE FROM nas_cleanup_gss_source_outputs`)
	replica(`DELETE FROM nas_cleanup_gss_source_generation_clips`)
	if held(1, false) {
		t.Fatal("fixture: clip 1 should be the waived unattributed hold again")
	}
	// A second stitched copy off the NAS keeps it; acked at another size too.
	daySwapOutput(t, ctx, pool, 9, 90, false, 1)
	if !held(1, false) {
		t.Fatal("a GSS source with a stitched copy off the NAS is not held")
	}
	exec(`INSERT INTO recording_collation_output_acks(output_id,connection_id,nas_relative_path,size_bytes,sha256)
 SELECT id,13,nas_relative_path,size_bytes+1,sha256 FROM recording_collation_outputs WHERE id=9`)
	if !held(1, false) {
		t.Fatal("an ack at another size put a stitched copy on the NAS")
	}
	replica(`UPDATE recording_collation_output_acks SET size_bytes=90 WHERE output_id=9`)
	if held(1, false) {
		t.Fatal("every stitched copy acked at its exact size, still held")
	}
	// A stitched copy reserved by per-file cleanup, or named by a live collated day unit, may leave: it holds.
	exec(`INSERT INTO nas_cleanup_day_plans(id,account_id,connection_id,label,policy_sha256,plan_sha256,units,files,bytes,gss_index_sha256)
 VALUES(91,47,13,'collated-claim-9',$1,repeat('e',64),1,1,90,'')`, cleanupPolicySHA)
	exec(`INSERT INTO nas_cleanup_day_units(plan_id,ordinal,stream_id,relative_dir,local_date,files,bytes,names)
 SELECT 91,1,3,'joined/'||regexp_replace(nas_relative_path,'/[^/]*$',''),$1,1,90,
  jsonb_build_array(jsonb_build_object('name',regexp_replace(nas_relative_path,'^.*/',''),'size_bytes',90))
 FROM recording_collation_outputs WHERE id=9`, swapDay)
	if !held(1, false) {
		t.Fatal("a stitched copy a live collated day unit names counted as staying")
	}
	exec(`UPDATE nas_cleanup_day_units SET state='retired' WHERE plan_id=91`)
	if held(1, false) {
		t.Fatal("a retired, never-started collated unit still held the clip")
	}
	// A delivery source hold is decided the same way.
	replica(`DELETE FROM nas_cleanup_gss_source_holds`)
	replica(`INSERT INTO delivery_nas_source_holds(clip_id) VALUES(1),(3)`)
	if !held(1, false) {
		t.Fatal("a delivery source hold with no attributable contributor was waived")
	}
	daySwapDeliveryContributor(exec, 7)
	daySwapDeliveryContributor(exec, 8)
	if held(1, false) || !held(3, false) {
		t.Fatal("delivery source hold: waived only while every stitched copy is on the NAS")
	}
	// A delivery keep hold on the copy's key at another size contradicts it.
	replica(`INSERT INTO delivery_keep_holds(bucket,object_key,etag,size_bytes,kind,relative_path)
 SELECT 'other',object_key,'etag',size_bytes+50,'live_file','' FROM recording_collation_outputs WHERE id=7`)
	if !held(1, false) {
		t.Fatal("a delivery hold at another size than its stitched copy was waived")
	}
	dayFixtureRemoveDeliveryHold(exec, `DELETE FROM delivery_keep_holds WHERE bucket='other'`)
	// A contributor that is the raw clip's own object refuses (it is itself
	// delivered, nas_cleanup_day_delivery_held, and no collated copy).
	replica(`UPDATE recording_clips SET bucket='fixture',object_key='raw/1-own' WHERE id=1`)
	replica(`INSERT INTO delivery_keep_holds(bucket,object_key,etag,size_bytes,kind,relative_path) VALUES('fixture','raw/1-own','etag',1,'live_file','')`)
	if !held(1, false) {
		t.Fatal("a delivery source hold caused by the raw object itself was waived")
	}
	dayFixtureRemoveDeliveryHold(exec, `DELETE FROM delivery_keep_holds WHERE object_key='raw/1-own'`)
	if held(1, false) {
		t.Fatal("fixture: clip 1 should be waived again")
	}
	// A source hold on a clip no stitched output names stays.
	replica(`INSERT INTO delivery_nas_source_holds(clip_id) VALUES(2)`)
	replica(`UPDATE recording_collation_outputs SET source_clip_ids=ARRAY[1]::bigint[] WHERE id=7`)
	if !held(2, false) {
		t.Fatal("a source hold on a clip no stitched output names was waived")
	}
	replica(`UPDATE recording_collation_outputs SET source_clip_ids=ARRAY[1,2]::bigint[] WHERE id=7`)
	// Incidents and a raw clip that is itself delivered always hold.
	replica(`CREATE OR REPLACE VIEW nas_cleanup_incident_roster AS SELECT * FROM (VALUES ('raw'::text,1::bigint,''::text,''::text,ARRAY[1]::bigint[])) v(kind,source_id,bucket,object_key,raw_source_ids)`)
	if !held(1, false) {
		t.Fatal("an incident-held clip was waived")
	}
	replica(`CREATE OR REPLACE VIEW nas_cleanup_incident_roster AS SELECT * FROM (VALUES ('raw'::text,-1::bigint,''::text,''::text,ARRAY[-1]::bigint[])) v(kind,source_id,bucket,object_key,raw_source_ids)`)
	replica(`INSERT INTO delivery_keep_holds(bucket,object_key,etag,size_bytes,kind,relative_path)
 SELECT 'fixture','raw/1','etag',size_bytes,'page_link',display_path FROM recording_clips WHERE id=1`)
	if !held(1, false) {
		t.Fatal("a raw clip that is itself delivered was waived")
	}
	dayFixtureRemoveDeliveryHold(exec, `DELETE FROM delivery_keep_holds WHERE object_key='raw/1'`)
	if held(1, false) {
		t.Fatal("fixture: clip 1 should be waived again")
	}
	// Keep Everything keeps its whole predicate: a delivery source hold holds.
	var keBase bool
	if err := pool.QueryRow(ctx, `SELECT nas_cleanup_day_ke_clip_held(1)`).Scan(&keBase); err != nil || !keBase || !held(1, true) {
		t.Fatalf("a KE swap waived a KE hold: %v %v", keBase, err)
	}
}

// A Keep Everything swap decides its names before its live R2 survivor proof:
// a name gone from the NAS is a mismatch (the swap lane halts) even while R2
// cannot answer, never a retry that hides it; so is a clip with no cover.
func TestNASCleanupDaySwapKENamesBeforeR2(t *testing.T) {
	f := dayKEReady(t)
	ctx := context.Background()
	f.day = "2026-09-11"
	f.dir = dayPlazaDir(dayFixtureKE, dayDate(f.day))
	f.keClip(t, 1, "100000", 100, 100)
	d := dayDate(f.day)
	good := dayNamed(nasCleanupDayUnit{RelativeDir: f.dir, LocalDate: f.day, StreamID: 78}, dayMedia(d, "100000", 100))
	w, _, _, err := cleanupDayStatic(ctx, f.pool, good)
	if err != nil || !w.KeepEverything || !cleanupDaySwap(w, good) {
		t.Fatalf("not a Keep Everything swap: %v %v", w.KeepEverything, err)
	}
	// No stitched copy on the NAS: uncovered, whatever R2 would answer.
	if _, _, err := cleanupDayCheck(ctx, f.pool, good, nil, cleanupDayGSSProof{}); err == nil ||
		!strings.HasPrefix(err.Error(), nasCleanupDaySwapUncoveredBlock) || cleanupDayTransient(err) {
		t.Fatalf("an uncovered clip behind an unanswered R2: %v", err)
	}
	gone := dayNamed(nasCleanupDayUnit{RelativeDir: f.dir, LocalDate: f.day, StreamID: 78},
		dayMedia(d, "100000", 100), dayMedia(d, "100500", 50))
	if _, _, err := cleanupDayCheck(ctx, f.pool, gone, nil, cleanupDayGSSProof{}); err == nil ||
		err.Error() != nasCleanupDaySwapNamesBlock || cleanupDayTransient(err) {
		t.Fatalf("a missing name behind an unanswered R2: %v", err)
	}
}

// A resumed swap (attempt 1, expired permit) whose permit-time
// re-check finds a real mismatch halts the swap lane only; the next permit
// request still reaches and permits a later non-swap directory-day unit.
func TestNASCleanupDaySwapResumedHaltLeavesLaterUnitPermittable(t *testing.T) {
	pool, exec, clip := dayFixture(t)
	ctx := context.Background()
	at := dayAt(swapDay, "100000")
	for i, hhmmss := range []string{"100000", "100100"} {
		clip(int64(i+1), swapDay, hhmmss, int64(100*(i+1)), at.Add(time.Duration(i)*time.Minute), at.Add(time.Duration(i+1)*time.Minute))
	}
	covered := daySwapOutput(t, ctx, pool, 7, 150, true, 1, 2)
	daySwapPhysicalCheck(t, exec, 30, swapDay, covered, 150)
	d := dayDate(swapDay)
	swap := dayNamed(nasCleanupDayUnit{RelativeDir: dayPlazaDir(dayFixtureFolder, d), LocalDate: swapDay, StreamID: 3},
		dayMedia(d, "100000", 100), dayMedia(d, "100100", 200))
	for i, hh := range []string{"103000", "113000"} {
		a := dayAt("2026-09-12", hh)
		clip(int64(11+i), "2026-09-12", hh, int64(100*(i+1)), a, a.Add(time.Minute))
	}
	day12 := nasCleanupDayUnit{RelativeDir: dayPlazaDir(dayFixtureFolder, dayDate("2026-09-12")), LocalDate: "2026-09-12", StreamID: 3, Files: 2, Bytes: 300}
	daySeedInventories(t, ctx, pool, exec, day12)
	dayGSSRoster(t, exec, 1)
	s := &Server{pool: pool, cfg: config.Config{NASCleanupDeletionEnabled: true, NASCleanupDayNonKEEnabled: true}}
	units := []nasCleanupDayUnit{swap, day12}
	sha := cleanupDayDigest(units)
	if w := dayCall(s.handleServiceNASCleanupDayCreate, "", map[string]any{"label": "kday-mixed", "policy_sha256": cleanupPolicySHA,
		"plan_sha256": sha, "files": 4, "bytes": 600, "units": units}); w.Code != 200 {
		t.Fatalf("admission: %d %s", w.Code, w.Body)
	}
	var planID int64
	if err := pool.QueryRow(ctx, `SELECT id FROM nas_cleanup_day_plans WHERE label='kday-mixed'`).Scan(&planID); err != nil {
		t.Fatal(err)
	}
	if w := dayCall(s.handleServiceNASCleanupDayControl, fmt.Sprint(planID), map[string]any{"plan_sha256": sha, "mode": "enabled",
		"reason": "fixture", "approval_hours": 1}); w.Code != 200 {
		t.Fatalf("enable: %d %s", w.Code, w.Body)
	}
	permit := func() *httptest.ResponseRecorder {
		t.Helper()
		exec(`UPDATE connections SET client_version=$1,client_boot_id='fixture-boot',last_seen_at=now() WHERE id=13`, nasSwapDayClientVersion)
		return cleanupCall(t, s.handleAccountNASCleanupDayPermit, 47, 47, "", "", map[string]any{"client_version": nasSwapDayClientVersion}, "fixture-boot "+nasSwapDayClientVersion)
	}
	unitOf := func(w *httptest.ResponseRecorder) nasCleanupDayPermit {
		t.Helper()
		var out struct {
			Unit *nasCleanupDayPermit `json:"unit"`
		}
		if w.Code != 200 || json.Unmarshal(w.Body.Bytes(), &out) != nil || out.Unit == nil {
			t.Fatalf("expected a permit: %d %s", w.Code, w.Body)
		}
		return *out.Unit
	}
	first := unitOf(permit())
	if first.LocalDate != swapDay || len(first.Covers) == 0 {
		t.Fatalf("first permit is not the swap: %+v", first)
	}
	// Its permit expires with no receipt: the swap is resumable (attempt 1).
	exec(`UPDATE nas_cleanup_day_units SET permit_expires_at=now()-interval '1 minute' WHERE id=$1`, first.UnitID)
	// A real mismatch appears: clip 1's second stitched copy is off the NAS.
	exec(`BEGIN; SET LOCAL session_replication_role=replica; INSERT INTO delivery_nas_source_holds(clip_id) VALUES(1); COMMIT`)
	daySwapDeliveryContributor(exec, 7)
	daySwapOutput(t, ctx, pool, 9, 90, false, 1)
	if w := permit(); w.Code != 409 || !strings.Contains(w.Body.String(), nasCleanupDaySwapRecheckBlock) {
		t.Fatalf("resumed swap mismatch: %d %s", w.Code, w.Body)
	}
	var st string
	var attempt int
	if err := pool.QueryRow(ctx, `SELECT state,attempt FROM nas_cleanup_day_units WHERE id=$1`, first.UnitID).Scan(&st, &attempt); err != nil || st != "refused" || attempt != 1 {
		t.Fatalf("resumed swap after mismatch: %s %d %v", st, attempt, err)
	}
	var lane int64
	if err := pool.QueryRow(ctx, nasCleanupDayHaltSQL, 13).Scan(&lane); !errors.Is(err, pgx.ErrNoRows) {
		t.Fatalf("a resumed swap mismatch halted the day lane: %d %v", lane, err)
	}
	second := unitOf(permit())
	if second.LocalDate != "2026-09-12" || len(second.Covers) != 0 || second.Attempt != 1 {
		t.Fatalf("the later non-swap unit was not permitted: %+v", second)
	}
	var halted *int64
	if err := pool.QueryRow(ctx, `SELECT nas_cleanup_day_swap_halted(13)`).Scan(&halted); err != nil || halted == nil || *halted != first.UnitID {
		t.Fatalf("swap halt lost: %v %v", halted, err)
	}
}
