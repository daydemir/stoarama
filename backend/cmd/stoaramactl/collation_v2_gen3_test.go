package main

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/daydemir/stoarama/backend/internal/api"
	"github.com/daydemir/stoarama/backend/internal/collation"
	"github.com/daydemir/stoarama/backend/internal/db"
	"github.com/daydemir/stoarama/backend/internal/r2"
	"github.com/daydemir/stoarama/backend/internal/recordingnaming"
)

func TestGen3ReviewedRoster(t *testing.T) {
	roster, err := readGen3Roster("../../../infra/collation-v2/keep20-gen3-predecessors.tsv")
	if err != nil {
		t.Fatal(err)
	}
	q, p, n := 0, 0, 0
	seen := map[string]bool{}
	for _, r := range roster {
		if seen[r.HourID] {
			t.Fatal("duplicate target")
		}
		seen[r.HourID] = true
		n += r.Excluded
		switch r.Status {
		case "quarantine_only":
			q++
		case "collated":
			p++
		default:
			t.Fatal(r)
		}
	}
	if q != 19 || p != 19 || n != 1376 {
		t.Fatal(q, p, n)
	}
}

func TestGen3SelectExactReviewedPredecessor(t *testing.T) {
	roster, err := readGen3Roster("../../../infra/collation-v2/keep20-gen3-predecessors.tsv")
	if err != nil {
		t.Fatal(err)
	}
	const hour = "recovery-keep20pad-20261202__recording-442__date-2026-09-16__hour-09__generation-2"
	selected, err := selectGen3Target(roster, hour)
	if err != nil || len(selected) != 1 || selected[0].HourID != hour {
		t.Fatal("exact reviewed predecessor refused")
	}
	for _, bad := range []string{"", "unreviewed", hour + "-extra"} {
		if got, err := selectGen3Target(roster, bad); err == nil || got != nil {
			t.Fatal("nonmember or prefix accepted")
		}
	}
	if got, err := selectGen3Target(append(roster, selected[0]), hour); err == nil || got != nil {
		t.Fatal("duplicate target accepted")
	}
}

func TestGen3Supersession(t *testing.T) {
	ctx := context.Background()
	pool := joinedPurgeTestPool(t, "gen3")
	if err := db.MigrateUp(ctx, pool, joinedPurgeMigrationsDir()); err != nil {
		t.Fatal(err)
	}
	exec := func(q string, args ...any) {
		t.Helper()
		if _, err := pool.Exec(ctx, q, args...); err != nil {
			t.Fatal(err)
		}
	}
	refuse := func(q string, args ...any) {
		t.Helper()
		if _, err := pool.Exec(ctx, q, args...); err == nil {
			t.Fatal("unexpected SQL admission")
		}
	}
	check := func(q string, want bool, args ...any) {
		t.Helper()
		var got bool
		if err := pool.QueryRow(ctx, q, args...).Scan(&got); err != nil || got != want {
			t.Fatal(got, want, err)
		}
	}
	exec(`
 INSERT INTO accounts(id,email) VALUES(47,'gen3@example.invalid');
 INSERT INTO streams(id,provider,external_id,name,slug,source_url,recording_state,local_timezone,capture_type,source_family,execution_class,capture_family,expected_fps)
 VALUES(78,'test','78','gen3','gen3','https://example.invalid','off','Asia/Seoul','hls','video_manifest','video_live','continuous_video',30);
 INSERT INTO storage_destinations(id,account_id,name,endpoint,region,bucket,access_key_id,secret_access_key_enc)
 VALUES(1,47,'test','https://example.invalid','auto','stoarama','fixture',decode('00','hex'));
 INSERT INTO recordings(id,account_id,storage_destination_id,name,stream_url,cron_expr,cron_timezone,status,stream_id,paused_at)
 VALUES(31,47,1,'gen3','https://example.invalid','* * * * *','Asia/Seoul','paused',78,now())`)
	start := time.Date(2026, 10, 31, 23, 0, 0, 0, time.UTC)
	exec(`INSERT INTO recording_clips(id,recording_id,storage_destination_id,endpoint,bucket,object_key,size_bytes,etag,sha256,fire_at,clip_start_at,clip_end_at,display_path)
 SELECT i,31,1,'https://example.invalid','stoarama','managed/acct-47/fixture/'||i||'.mp4',8,'fixture',$1,
 at,at,at+interval '1 minute','fixture/'||i||'.mp4' FROM generate_series(1,5037)i
 CROSS JOIN LATERAL (SELECT $2::timestamptz+CASE WHEN i=1 THEN interval '0 seconds' ELSE interval '1 day' END AS at) t`, repairTestSHA([]byte("original")), start)
	exec(`INSERT INTO recording_clips(id,recording_id,storage_destination_id,endpoint,bucket,object_key,size_bytes,etag,sha256,fire_at,clip_start_at,clip_end_at,display_path)
 VALUES(5038,31,1,'https://example.invalid','stoarama','managed/acct-47/fixture/5038.mp4',8,'fixture',$1,$2,$2,$2::timestamptz+interval '1 minute','fixture/5038.mp4')`, repairTestSHA([]byte("old-safe")), start.Add(time.Minute))
	oldHour, _ := collation.HourIDFor(gen3OldBatch, 31, "2026-11-01", 1)
	newHour, _ := collation.HourIDForGeneration(collation.Gen3BatchID, 31, "2026-11-01", 1, collation.Gen3)
	// Never override production pins: this isolated schema uses a two-source
	// synthetic predecessor, while the separate test proves the production roster.
	exec(`CREATE OR REPLACE FUNCTION collation_gen3_target(h text,s text,n int) RETURNS boolean LANGUAGE sql IMMUTABLE AS $$ SELECT h='recovery-keep20pad-20261202__recording-31__date-2026-11-01__hour-01__generation-2' AND s='collated' AND n=1 $$`)
	original := collation.Clip{ClipID: 1, RecordingID: 31, JobID: 0, Bucket: "stoarama", ObjectKey: "managed/acct-47/fixture/1.mp4", SizeBytes: 8, SHA256: repairTestSHA([]byte("original")), StartUTC: start, EndUTC: start.Add(time.Minute)}
	safe := collation.Clip{ClipID: 5038, RecordingID: 31, JobID: 0, Bucket: "stoarama", ObjectKey: "managed/acct-47/fixture/5038.mp4", SizeBytes: 8, SHA256: repairTestSHA([]byte("old-safe")), StartUTC: start.Add(time.Minute), EndUTC: start.Add(2 * time.Minute)}
	oldW := collation.HourWork{BatchID: gen3OldBatch, HourID: oldHour, RecordingID: 31, LocalDate: "2026-11-01", DeliveryHour: 1, Timezone: "Asia/Seoul", ScheduledStart: start, ScheduledEnd: start.Add(time.Hour)}
	verification := collation.Verification{PayloadChainMatches: true, VideoTimingMatches: true, EdgeDecodeOK: true}
	oldSHA := repairTestSHA([]byte("old output"))
	oldPart := collation.Output{Part: 1, Parts: 1, ObjectKey: collation.ObjectKey(gen3OldBatch, oldSHA), NASRelativePath: "fixture/old.mp4", SizeBytes: 10, SHA256: oldSHA, StartUTC: safe.StartUTC, EndUTC: safe.EndUTC, SourceClipIDs: []int64{5038}, Verification: verification, R2VerifiedAt: time.Now().UTC()}
	broken := original
	broken.KnownBroken = true
	oldM := collation.HourManifest{SchemaVersion: 1, Generation: 2, PolicyVersion: collation.PolicyVersion, SeamPolicy: collation.DefaultSeamPolicy(), Status: collation.StatusCollated, BatchID: oldW.BatchID, HourID: oldW.HourID, RecordingID: 31, LocalDate: oldW.LocalDate, DeliveryHour: 1, Timezone: oldW.Timezone, ScheduledStart: oldW.ScheduledStart, ScheduledEnd: oldW.ScheduledEnd, MediaTool: "fixture",
		Clips: []collation.ClipDisposition{{Clip: broken, Disposition: "quarantined", Reason: "known_unplayable_no_moov"}, {Clip: safe, Disposition: "included", Part: 1}}, Outputs: []collation.Output{oldPart}}
	// The full migration contains real historical delivery dependency IDs
	// (including 1). Use an unused synthetic output-id range.
	exec("SELECT setval(pg_get_serial_sequence('recording_collation_outputs','id'),9000000000)")
	oldB, _ := json.Marshal(oldM)
	if err := insertCollationHour(ctx, pool, oldW, oldM, collation.ManifestKey(oldW.BatchID, oldW.HourID), oldB); err != nil {
		t.Fatal(err)
	}
	var predecessor, oldOutput int64
	if err := pool.QueryRow(ctx, `SELECT h.id,o.id FROM recording_collation_hours h JOIN recording_collation_outputs o ON o.collation_hour_id=h.id WHERE h.hour_id=$1`, oldHour).Scan(&predecessor, &oldOutput); err != nil {
		t.Fatal(err)
	}
	// Unapproved generation 3 refused even without a writer fence.
	const insertHour = `INSERT INTO recording_collation_hours(hour_id,batch_id,generation,recording_id,local_date,delivery_hour,status,supersedes_collation_hour_id,manifest_object_key,manifest_sha256,manifest,source_clip_count,included_clip_count,excluded_clip_count,join_count,split_count)
 VALUES($1,$2,3,31,'2026-11-01',1,'collated',$3,$4,$5,convert_from($6::bytea,'UTF8')::jsonb,2,2,0,0,1)`
	refuse(insertHour, newHour, collation.Gen3BatchID, predecessor, collation.ManifestKey(collation.Gen3BatchID, newHour), gen3Digest(oldB), oldB)
	fake := &recoveryBucket{objects: map[string][]byte{}, fail: map[string]bool{}, headFail: map[string]bool{}, race: map[string][]byte{}, puts: map[string]int{}, checksummed: map[string]bool{}}
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		r.URL.Path = strings.Replace(r.URL.Path, "/stoarama/", "/bucket/", 1)
		fake.ServeHTTP(w, r)
	}))
	defer server.Close()
	client, err := r2.New(ctx, r2.Config{WriterDB: pool, AccessKey: "fixture", SecretKey: "fixture", Bucket: "stoarama", Endpoint: server.URL})
	if err != nil {
		t.Fatal(err)
	}
	exec("INSERT INTO r2_retirement_writer_fences(bucket,endpoint_sha256) VALUES('stoarama',$1)", client.EndpointSHA256())
	refuse(insertHour, newHour, collation.Gen3BatchID, predecessor, collation.ManifestKey(collation.Gen3BatchID, newHour), gen3Digest(oldB), oldB)
	tx, err := pool.Begin(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := tx.Exec(ctx, "SET LOCAL session_replication_role=replica"); err != nil {
		t.Fatal(err)
	}
	if _, err := tx.Exec(ctx, insertHour, newHour, collation.Gen3BatchID, predecessor, collation.ManifestKey(collation.Gen3BatchID, newHour), gen3Digest(oldB), oldB); err == nil {
		t.Fatal("replica bypass")
	}
	tx.Rollback(ctx)

	blob := syntheticRepairManifest(exactRepairCount)
	pin := repairTestSHA(blob)
	rows, err := parseExactRepairManifest(blob, pin, exactRepairCount)
	if err != nil {
		t.Fatal(err)
	}
	exec(fmt.Sprintf("CREATE OR REPLACE FUNCTION repair_recovery_manifest_pin() RETURNS text LANGUAGE sql IMMUTABLE AS $$ SELECT '%s'::text $$", pin))
	if err := installRepairScope(ctx, pool, client, rows, true); err != nil {
		t.Fatal(err)
	}
	exec("INSERT INTO repair_recovery_closed DEFAULT VALUES")
	// Install a complete synthetic GSS roster, using the ordinary persisted
	// registry/roster evidence rather than bypassing its insertion triggers.
	var live string
	if err := pool.QueryRow(ctx, "SELECT generation FROM gss_public_generation_pin").Scan(&live); err != nil {
		t.Fatal(err)
	}
	rollback := strings.Repeat("b", 32)
	gens := []string{live, rollback}
	gsha := strings.Repeat("c", 64)
	objects := map[string]any{}
	counts := map[string]int{}
	for _, g := range gens {
		objects[g] = map[string]any{"object_key": "datasets/global-street-scores-delivery/47/public/generations/" + g + ".json", "size_bytes": 123, "sha256": strings.Repeat("d", 64)}
		counts[g] = 1
	}
	ob, _ := json.Marshal(objects)
	cs, _ := json.Marshal(counts)
	exec(`INSERT INTO nas_cleanup_gss_generation_indexes(generations_sha256,generations,objects,expected) VALUES($1,$2,$3::jsonb,$4::jsonb)`, gsha, gens, string(ob), string(cs))
	exec(`INSERT INTO nas_cleanup_gss_roster_loads(roster_sha256,generations_sha256,live_generation,rollback_generation,counts,rows_expected,rows_loaded,clips,added) VALUES($1,$2,$3,$4,$5::jsonb,2,2,2,0)`, strings.Repeat("e", 64), gsha, live, rollback, string(cs))
	gss, err := gen3GSSState(ctx, pool)
	if err != nil {
		t.Fatal(err)
	}
	gss.Proof = gen3RegistryProof{LiveRegistrySHA: strings.Repeat("d", 64), RollbackRegistrySHA: strings.Repeat("d", 64), ExternalSnapshotSHA: strings.Repeat("e", 64)}

	fixed := original
	fixed.ObjectKey = "repaired/" + original.ObjectKey
	fixed.SHA256 = repairTestSHA([]byte("repaired"))
	fixed.RepairedFrom = &collation.OriginalIdentity{ObjectKey: original.ObjectKey, SizeBytes: original.SizeBytes, SHA256: original.SHA256}
	w := oldW
	w.BatchID = collation.Gen3BatchID
	w.HourID = newHour
	w.NamingProfile = string(recordingnaming.ProfilePlazaHourlyV1)
	w.FolderName = "01_Asia_South_Korea_Seoul_Test"
	w.Metadata = recordingnaming.Metadata{PlazaID: "01", PlazaName: "Test", Continent: "Asia", Country: "South Korea", City: "Seoul"}
	w.Clips = []collation.Clip{fixed, safe}
	w.Supersession = &collation.Supersession{PredecessorID: predecessor, PredecessorManifestSHA256: gen3Digest(oldB), RepairLedgerSHA256: strings.Repeat("a", 64)}
	m := oldM
	m.Generation = 3
	m.BatchID = w.BatchID
	m.HourID = w.HourID
	m.Supersession = w.Supersession
	m.Clips = []collation.ClipDisposition{{Clip: fixed, Disposition: "included", Part: 1}, {Clip: safe, Disposition: "included", Part: 2}}
	m.Seams = []collation.SeamDecision{{PrevClipID: 1, NextClipID: 5038, Decision: collation.DecisionSplit, Reason: "fixture split"}}
	m.Outputs = nil
	dir := t.TempDir()
	for i, c := range w.Clips {
		body := []byte(fmt.Sprintf("safe part %d", i+1))
		hash := gen3Digest(body)
		path, err := collation.DeliveryPath(w, c.StartUTC, c.EndUTC, i+1, 2)
		if err != nil {
			t.Fatal(err)
		}
		o := collation.Output{Part: i + 1, Parts: 2, ObjectKey: collation.ObjectKey(w.BatchID, hash), NASRelativePath: path, SizeBytes: int64(len(body)), SHA256: hash, StartUTC: c.StartUTC, EndUTC: c.EndUTC, SourceClipIDs: []int64{c.ClipID}, Verification: verification}
		m.Outputs = append(m.Outputs, o)
		local := filepath.Join(dir, o.ObjectKey)
		if err := os.MkdirAll(filepath.Dir(local), 0700); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(local, body, 0600); err != nil {
			t.Fatal(err)
		}
	}
	body, err := collation.MarshalManifest(m)
	if err != nil {
		t.Fatal(err)
	}
	b := gen3Bundle{Work: w, Manifest: m, Body: body, SHA: gen3Digest(body), GSS: gss}
	if err := m.Validate(); err != nil {
		t.Fatal(err)
	}
	key := collation.ManifestKey(w.BatchID, w.HourID)
	local := filepath.Join(dir, key)
	if err := os.MkdirAll(filepath.Dir(local), 0700); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(local, body, 0600); err != nil {
		t.Fatal(err)
	}
	if err := gen3Preflight(ctx, pool, client, &b, gss); err != nil {
		t.Fatal(err)
	}
	// Wrong source union, output proof, incorrect predecessor fail independently of CLI.
	corrupt := m
	corrupt.Outputs = append([]collation.Output(nil), m.Outputs...)
	corrupt.Outputs[0].SourceClipIDs = []int64{5038}
	badBody, _ := json.Marshal(corrupt)
	bad := b
	bad.Body = badBody
	bad.SHA = gen3Digest(badBody)
	if err := installGen3Approval(ctx, pool, bad, true, gen3ApprovalDigest(bad)); err == nil {
		t.Fatal("wrong source union approved")
	}
	// A live or rollback generation's output dependency makes even approval refuse.
	dep, err := pool.Begin(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := dep.Exec(ctx, `INSERT INTO delivery_keep_output_dependencies(output_id,recording_id) VALUES($1,31)`, oldOutput); err != nil {
		t.Fatal(err)
	}
	if err := installGen3Approval(ctx, pool, b, true, gen3ApprovalDigest(b)); err == nil {
		t.Fatal("approval crossed live hold transaction")
	}
	dep.Rollback(ctx)
	if err := installGen3Approval(ctx, pool, b, true, gen3ApprovalDigest(b)); err != nil {
		t.Fatal(err)
	}
	// Old seal, held exact new bytes and no adjacent day admission.
	check(`SELECT r2_owner_keep_held('stoarama',$1)`, true, key)
	check(`SELECT r2_owner_keep_held('stoarama',$1)`, true, oldPart.ObjectKey)
	check(`SELECT collation_v2_recovery_write('stoarama',$1,$2,$3,$4)`, true, w.HourID, m.Outputs[0].ObjectKey, m.Outputs[0].SizeBytes, m.Outputs[0].SHA256)
	check(`SELECT collation_v2_recovery_write('stoarama',$1,$2,$3,$4)`, false, w.HourID, m.Outputs[0].ObjectKey, m.Outputs[0].SizeBytes, strings.Repeat("9", 64))
	refuse(`INSERT INTO collation_v2_recovery_scope(batch_id,recording_id,local_date,reason) VALUES($1,31,'2026-11-01','not allowed')`, w.BatchID)
	refuse(`UPDATE recording_collation_hours SET status='gap_only' WHERE id=$1`, predecessor)
	refuse(`INSERT INTO recording_collation_outputs(collation_hour_id,part,parts,object_key,nas_relative_path,size_bytes,sha256,start_at,end_at,source_clip_ids,r2_verified_at)
 SELECT $1,2,2,$2,'fixture/other.mp4',10,$3,$4,$5,ARRAY[1]::bigint[],now()`, predecessor, collation.ObjectKey(gen3OldBatch, strings.Repeat("f", 64)), strings.Repeat("f", 64), start, start.Add(time.Minute))
	// A replica-mode caller can bypass a generic FK before the parent exists,
	// but the deferred gen3 constraint independently proves all actual parts.
	forged, err := pool.Begin(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := forged.Exec(ctx, "SET LOCAL session_replication_role=replica"); err != nil {
		t.Fatal(err)
	}
	const forgedID int64 = 9100000000
	for i := 1; i <= 2; i++ {
		if _, err := forged.Exec(ctx, `INSERT INTO recording_collation_outputs(collation_hour_id,part,parts,object_key,nas_relative_path,size_bytes,sha256,start_at,end_at,source_clip_ids,r2_verified_at)
   VALUES($1,$2,2,$3,$4,10,$5,$6,$7,ARRAY[1]::bigint[],clock_timestamp())`, forgedID, i, collation.ObjectKey(w.BatchID, strings.Repeat("a", 64)), fmt.Sprintf("fixture/forged%d.mp4", i), strings.Repeat("a", 64), start, start.Add(time.Minute)); err != nil {
			t.Fatal(err)
		}
	}
	insertForged := strings.Replace(insertHour, "(hour_id,batch_id", "(id,hour_id,batch_id", 1)
	insertForged = strings.Replace(insertForged, "VALUES($1,", "VALUES(9100000000,$1,", 1)
	if _, err := forged.Exec(ctx, insertForged, w.HourID, w.BatchID, predecessor, key, b.SHA, b.Body); err != nil {
		t.Fatal(err)
	}
	if err := forged.Commit(ctx); err == nil {
		t.Fatal("replica forged output roster committed")
	}
	// A bare gen3 hour is rejected at transaction commit, not exposed to readers.
	refuse(insertHour, w.HourID, w.BatchID, predecessor, key, b.SHA, b.Body)
	// Ambiguous provider response must retain exactly one open intent;
	// neither a retry nor generation-2 settlement may consume it.
	first := m.Outputs[0]
	fake.mu.Lock()
	fake.fail[first.ObjectKey] = true
	fake.mu.Unlock()
	if err := gen3Publish(ctx, pool, client, b, dir, b.GSS); err == nil {
		t.Fatal("ambiguous PUT passed")
	}
	var op int64
	if err := pool.QueryRow(ctx, `SELECT id FROM r2_retirement_writer_operations WHERE object_key=$1 AND completed_at IS NULL`, first.ObjectKey).Scan(&op); err != nil {
		t.Fatal(err)
	}
	if err := gen3Publish(ctx, pool, client, b, dir, b.GSS); err == nil {
		t.Fatal("ambiguous retry passed")
	}
	var settled int
	if err := pool.QueryRow(ctx, `SELECT collation_v2_recovery_settle('stoarama',$1)`, first.ObjectKey).Scan(&settled); err != nil || settled != 0 {
		t.Fatal(settled, err)
	}
	refuse(`UPDATE r2_retirement_writer_operations SET completed_at=clock_timestamp() WHERE id=$1`, op)
	if err := client.SettleCollationGen3Intent(ctx, op); err == nil {
		t.Fatal("attempted but absent intent settled")
	}
	// Simulate the exact late create-only commit. Only full readback can
	// reconcile this one operation. No different object can be accepted.
	fbody, err := os.ReadFile(filepath.Join(dir, first.ObjectKey))
	if err != nil {
		t.Fatal(err)
	}
	fake.mu.Lock()
	delete(fake.fail, first.ObjectKey)
	fake.objects[first.ObjectKey] = fbody
	fake.mu.Unlock()
	if err := client.SettleCollationGen3Intent(ctx, op); err != nil {
		t.Fatal(err)
	}
	if err := gen3Publish(ctx, pool, client, b, dir, b.GSS); err != nil {
		t.Fatal(err)
	}
	fake.mu.Lock()
	if fake.puts[first.ObjectKey] != 1 || !fake.checksummed[first.ObjectKey] {
		t.Error("gen3 retried or omitted checksum")
	}
	fake.mu.Unlock()
	// A dependency import in flight forbids registration. No old key removed.
	dep, err = pool.Begin(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := dep.Exec(ctx, `INSERT INTO delivery_keep_output_dependencies(output_id,recording_id) VALUES($1,31)`, oldOutput); err != nil {
		t.Fatal(err)
	}
	if err := gen3Register(ctx, pool, client, b, true, b.GSS); err == nil {
		t.Fatal("registration crossed live dependency import")
	}
	dep.Rollback(ctx)
	day, err := pool.Begin(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := day.Exec(ctx, "SELECT pg_advisory_xact_lock(hashtext('nas_cleanup_day_lane'),13)"); err != nil {
		t.Fatal(err)
	}
	if err := gen3Register(ctx, pool, client, b, true, b.GSS); err == nil {
		t.Fatal("registration crossed active day permit lock")
	}
	day.Rollback(ctx)
	// Live catalog drift after approval is not a license to cover different
	// raw bytes under the same clip ID. Only exact restoration is accepted.
	exec("UPDATE recording_clips SET sha256=$1 WHERE id=5038", strings.Repeat("9", 64))
	if err := gen3Register(ctx, pool, client, b, true, b.GSS); err == nil {
		t.Fatal("changed original catalog identity accepted")
	}
	exec("UPDATE recording_clips SET sha256=$1 WHERE id=5038", safe.SHA256)
	// A clip that enters the hour AFTER approval is a membership change,
	// not valid coverage. The full live catalog set must be rechecked.
	exec("UPDATE recording_clips SET clip_start_at=$1,clip_end_at=$2 WHERE id=2", start.Add(2*time.Minute), start.Add(3*time.Minute))
	if err := gen3Register(ctx, pool, client, b, true, b.GSS); err == nil {
		t.Fatal("new scheduled-hour member accepted")
	}
	exec("UPDATE recording_clips SET clip_start_at=$1,clip_end_at=$2 WHERE id=2", start.Add(24*time.Hour), start.Add(24*time.Hour+time.Minute))
	// Existing writer session on a wrong endpoint may not send anything.
	wrong, err := r2.New(ctx, r2.Config{WriterDB: pool, AccessKey: "fixture", SecretKey: "fixture", Bucket: "stoarama", Endpoint: "https://wrong.example.invalid"})
	if err != nil {
		t.Fatal(err)
	}
	if err := gen3Register(ctx, pool, wrong, b, true, b.GSS); err == nil {
		t.Fatal("wrong endpoint accepted")
	}

	if err := gen3Register(ctx, pool, client, b, false, b.GSS); err != nil {
		t.Fatal(err)
	}
	check(`SELECT EXISTS(SELECT 1 FROM recording_collation_hours WHERE hour_id=$1)`, false, w.HourID)
	if err := gen3Register(ctx, pool, client, b, true, b.GSS); err != nil {
		t.Fatal(err)
	}
	check(`SELECT EXISTS(SELECT 1 FROM recording_collation_hours WHERE id=$1)`, true, predecessor)
	check(`SELECT EXISTS(SELECT 1 FROM recording_collation_outputs WHERE id=$1)`, true, oldOutput)
	refuse(`INSERT INTO delivery_keep_output_dependencies(output_id,recording_id) VALUES($1,31)`, oldOutput)
	refuse(`INSERT INTO delivery_keep_holds(bucket,object_key,etag,size_bytes,recording_id,kind,sha256,relative_path) VALUES('stoarama',$1,'fixture',10,31,'video_collated',$2,'fixture/old.mp4')`, oldPart.ObjectKey, oldPart.SHA256)
	effective, err := loadRegisteredHours(ctx, pool, 31, "2026-11-01")
	if err != nil || effective[1].hourID != w.HourID || effective[1].supersession == nil || len(effective[1].restore.Outputs) != 2 {
		t.Fatal(effective, err)
	}
	var newOutput int64
	if err := pool.QueryRow(ctx, `SELECT o.id FROM recording_collation_outputs o JOIN recording_collation_hours h ON h.id=o.collation_hour_id WHERE h.hour_id=$1 AND o.part=1`, w.HourID).Scan(&newOutput); err != nil {
		t.Fatal(err)
	}
	part := m.Outputs[0]
	exec(`INSERT INTO delivery_keep_holds(bucket,object_key,etag,size_bytes,recording_id,kind,sha256,relative_path) VALUES('stoarama',$1,'fixture', $2,31,'video_collated',$3,$4)`, part.ObjectKey, part.SizeBytes, part.SHA256, part.NASRelativePath)
	// The migration's real hold immutability must still reject replica-mode
	// changes; old fixture tests may only mutate their own isolated evidence.
	for _, query := range []string{
		`UPDATE delivery_keep_holds SET etag='changed' WHERE object_key=$1`,
		`DELETE FROM delivery_keep_holds WHERE object_key=$1`,
	} {
		holdTx, err := pool.Begin(ctx)
		if err != nil {
			t.Fatal(err)
		}
		if _, err = holdTx.Exec(ctx, "SET LOCAL session_replication_role=replica"); err == nil {
			_, err = holdTx.Exec(ctx, query, part.ObjectKey)
		}
		holdTx.Rollback(ctx)
		if err == nil || !strings.Contains(err.Error(), "delivery keep hold requires separately reviewed release/migration") {
			t.Fatalf("replica hold mutation: %v", err)
		}
	}
	handoffSQL := `INSERT INTO delivery_nas_handoff_outputs(output_id,recording_id,roster_sha256,picks_sha256,bucket,object_key,etag,size_bytes,sha256,nas_relative_path)
 VALUES($1,31,repeat('a',64),repeat('b',64),'stoarama',$2,'fixture',$3,$4,$5)`
	refuse(handoffSQL, newOutput, part.ObjectKey, part.SizeBytes, part.SHA256, "different/path")
	exec(handoffSQL, newOutput, part.ObjectKey, part.SizeBytes, part.SHA256, part.NASRelativePath)
	exec(`INSERT INTO delivery_nas_handoff_mounts(roster_sha256,device,inode) VALUES(repeat('a',64),1,1)`)
	check(`SELECT EXISTS(SELECT 1 FROM delivery_nas_handoff_copyable WHERE output_id=$1)`, true, newOutput)
	// Restore source validation keeps exact repaired identity and refuses old raw.
	ledger := map[int64]clipRepair{1: {status: repairDone, originalSHA: original.SHA256, key: fixed.ObjectKey, size: fixed.SizeBytes, sha: fixed.SHA256}}
	if _, err := restoreClips(effective[1].clips, []collation.Clip{original, safe}, ledger); err != nil {
		t.Fatal(err)
	}
	if _, err := restoreClips([]collation.Clip{original}, []collation.Clip{original, safe}, ledger); err == nil {
		t.Fatal("old raw source substituted")
	}
}

func TestGen3ExternalRegistryAndMutex(t *testing.T) {
	root := t.TempDir()
	if _, err := acquireGen3GSSLock(root); err == nil {
		t.Fatal("missing actual publisher lock accepted")
	}
	if err := os.WriteFile(filepath.Join(root, "generation.lock"), nil, 0600); err != nil {
		t.Fatal(err)
	}
	release, err := acquireGen3GSSLock(root)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := acquireGen3GSSLock(root); err == nil {
		t.Fatal("concurrent publisher accepted")
	}
	release()
	state := map[string]any{"attempt": strings.Repeat("a", 32), "parent": strings.Repeat("b", 32), "candidate": strings.Repeat("c", 32), "pending": "current"}
	body, _ := json.Marshal(state)
	if err := os.WriteFile(filepath.Join(root, "generation-transition.json"), body, 0600); err != nil {
		t.Fatal(err)
	}
	if _, err := acquireGen3GSSLock(root); err == nil {
		t.Fatal("pending external write accepted")
	}
	state["pending"] = nil
	body, _ = json.Marshal(state)
	if err := os.WriteFile(filepath.Join(root, "generation-transition.json"), body, 0600); err != nil {
		t.Fatal(err)
	}
	release, err = acquireGen3GSSLock(root)
	if err != nil {
		t.Fatal(err)
	}
	release()
	parts := []gen3OldPart{{ID: 9, Key: "joined/old.mp4", SHA: strings.Repeat("a", 64), Size: 12}}
	snap := api.DeliveryKeepSnapshot{Objects: map[string]api.DeliveryKeepIdentity{"joined/assembly.mp4": {Key: "joined/assembly.mp4", SHA256: strings.Repeat("b", 64), Size: 99}}, OutputDependencies: map[int64]int64{9: 31}}
	if err := gen3RegistryExcludesParts(snap, parts); err == nil {
		t.Fatal("indirect assembly dependency accepted")
	}
	snap.OutputDependencies = map[int64]int64{}
	if err := gen3RegistryExcludesParts(snap, parts); err != nil {
		t.Fatal(err)
	}
	snap.Objects["aliased"] = api.DeliveryKeepIdentity{Key: "aliased", SHA256: parts[0].SHA, Size: parts[0].Size}
	if err := gen3RegistryExcludesParts(snap, parts); err == nil {
		t.Fatal("same bytes alias accepted")
	}
	publisher, err := os.ReadFile("../../../ops/jelly/gss-generation/gss_gen.py")
	if err != nil || gen3Digest(publisher) != gen3PublisherSHA {
		t.Fatal("reviewed publisher pin differs", err)
	}
}
