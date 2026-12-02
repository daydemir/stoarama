package api

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/daydemir/stoarama/backend/internal/config"
	"github.com/jackc/pgx/v5/pgxpool"
)

// swapDay is inside stream 3's fixture keep window [09-16, 10-06).
const swapDay = "2026-09-25"

// daySwapOutput catalogues one collated output of swapDay covering clips at
// size, and returns its joined/ relative path. acked records the NAS ACK at
// that exact path and size.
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
 VALUES($1::bigint,'b__recording-30__date-2026-09-25__hour-10__generation-'||$1::text,'b',$1::bigint,30,'2026-09-25',10,'collated','m'||$1::text,repeat('a',64),'{}',1,1,0,0,0)`, []any{id}},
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
	// A held output (a delivery path hold) covers nothing.
	exec(fmt.Sprintf(`BEGIN; SET LOCAL session_replication_role=replica;
INSERT INTO delivery_keep_holds(bucket,object_key,etag,size_bytes,kind,relative_path) VALUES('fixture','held/7','etag',150,'live_file','%s');
COMMIT`, covered))
	if _, _, err := cleanupDayCheck(ctx, pool, unit, nil, cleanupDayGSSProof{}); err == nil || !strings.Contains(err.Error(), nasCleanupDaySwapUncoveredBlock+": clips 1, 2") {
		t.Fatalf("a held output covered: %v", err)
	}
	exec(`BEGIN; SET LOCAL session_replication_role=replica; DELETE FROM delivery_keep_holds WHERE object_key='held/7'; COMMIT`)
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
	// Every raw-clip hold still applies to a named clip.
	exec(`BEGIN; SET LOCAL session_replication_role=replica; INSERT INTO delivery_nas_source_holds(clip_id) VALUES(1); COMMIT`)
	if _, _, err := cleanupDayCheck(ctx, pool, unit, nil, cleanupDayGSSProof{}); err == nil || !strings.Contains(err.Error(), "held") {
		t.Fatalf("a held clip qualified: %v", err)
	}
	exec(`BEGIN; SET LOCAL session_replication_role=replica; DELETE FROM delivery_nas_source_holds; COMMIT`)
	// An unnamed clip's hold does not keep the named ones.
	exec(`BEGIN; SET LOCAL session_replication_role=replica; INSERT INTO delivery_nas_source_holds(clip_id) VALUES(3); COMMIT`)
	if _, _, err := cleanupDayCheck(ctx, pool, unit, nil, cleanupDayGSSProof{}); err != nil {
		t.Fatalf("an unnamed held clip kept the swap: %v", err)
	}
}

// Only the swap-day release is permitted a swap, and its permit lists covers.
// Another release's attempt leaves the unit untouched.
func TestNASCleanupDaySwapPermit(t *testing.T) {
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
 FROM nas_cleanup_day_units u WHERE u.plan_id=$1`, planID).Scan(&st, &attempt, &spent); err != nil {
			t.Fatal(err)
		}
		return
	}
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
