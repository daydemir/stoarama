package api

import (
	"context"
	"os"
	"strings"
	"testing"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"
)

// Use the actual migrated day fixture, not a replacement guard. It contains
// stream 3's live 20-day window, one standard NAS ACK and a purged R2 source.
func nativeKeeperFixture(t *testing.T) (*pgxpool.Pool, func(string, ...any), string) {
	t.Helper()
	return nativeKeeperFixtureAt(t, swapDay)
}
func nativeKeeperFixtureAt(t *testing.T, day string) (*pgxpool.Pool, func(string, ...any), string) {
	t.Helper()
	pool, exec, clip := dayFixture(t)
	at := dayAt(day, "100000")
	clip(1, day, "100000", 100, at, at.Add(time.Minute))
	exec(`UPDATE recording_clips SET bucket='stoarama',object_key='managed/fixture/1.mp4' WHERE id=1;
 UPDATE nas_inventory_files SET verified_at=now(),sidecar_relative_path=relative_path||'.stoarama.json',
 sidecar_size_bytes=50,sidecar_sha256=repeat('b',64) WHERE clip_id=1 AND connection_id=13`)
	var sha string
	err := pool.QueryRow(context.Background(), `
 WITH m AS (SELECT convert_to(jsonb_build_object('cohort_sha256',repeat('c',64),
 'recording_id',30,'stream_id',3,'local_date',$1::date,'delivery_hour',3,
 'hour_at',c.clip_start_at,'timezone','Asia/Tokyo','sources',jsonb_build_array(jsonb_build_object(
 'clip_id',c.id,'bucket',c.bucket,'object_key',c.object_key,'relative_path',c.display_path,
 'size_bytes',c.size_bytes,'sha256',c.sha256,'start_at',c.clip_start_at,'end_at',c.clip_end_at,
 'inventory_verified_at',f.verified_at)))::text,'UTF8') AS body,c.clip_start_at AS hour_at
 FROM recording_clips c JOIN nas_inventory_files f ON f.clip_id=c.id AND f.connection_id=13 WHERE c.id=1)
 INSERT INTO nas_keep20_native_slots(manifest_sha256,manifest,cohort_sha256,recording_id,stream_id,local_date,delivery_hour,hour_at,timezone)
 SELECT encode(sha256(body),'hex'),body,repeat('c',64),30,3,$1::date,3,hour_at,'Asia/Tokyo' FROM m RETURNING manifest_sha256`, day).Scan(&sha)
	if err != nil {
		t.Fatal(err)
	}
	return pool, exec, sha
}

const nativeKeeperInsert = `INSERT INTO nas_keep20_native_sources(clip_id,manifest_sha256,bucket,object_key,relative_path,size_bytes,sha256,start_at,end_at,inventory_verified_at)
 SELECT c.id,$1,c.bucket,c.object_key,c.display_path,c.size_bytes,c.sha256,c.clip_start_at,c.clip_end_at,f.verified_at
 FROM recording_clips c JOIN nas_inventory_files f ON f.connection_id=13 AND f.clip_id=c.id WHERE c.id=1`

func TestNASNativeKeeperCommonProtection(t *testing.T) {
	pool, exec, sha := nativeKeeperFixture(t)
	ctx := context.Background()
	// Merely creating a manifest does not hold or claim any source.
	var held bool
	if err := pool.QueryRow(ctx, `SELECT EXISTS(SELECT 1 FROM nas_cleanup_incident_sources WHERE clip_id=1)`).Scan(&held); err != nil || held {
		t.Fatalf("uninstalled manifest granted protection: %v %v", held, err)
	}
	exec(nativeKeeperInsert, sha)
	for _, q := range []string{
		`SELECT EXISTS(SELECT 1 FROM nas_cleanup_incident_sources WHERE clip_id=1)`,
		`SELECT nas_cleanup_clip_held(1)`,
		`SELECT nas_cleanup_day_clip_held_base(1,false)`,
		`SELECT nas_cleanup_day_swap_clip_held(1,false)`,
		`SELECT nas_cleanup_day_ke_clip_held(1)`,
		// Same catalogue join used for the r2prune protected-key export.
		`SELECT EXISTS(SELECT 1 FROM nas_cleanup_incident_sources i JOIN recording_clips c ON c.id=i.clip_id
 WHERE c.bucket='stoarama' AND c.object_key='managed/fixture/1.mp4')`,
	} {
		if err := pool.QueryRow(ctx, q).Scan(&held); err != nil || !held {
			t.Fatalf("keeper omitted from common protection %s: held=%v err=%v", q, held, err)
		}
	}
	// All R2 retire writers use the existing reservation guard. It cannot
	// grant a fresh raw intent for the protected original.
	if _, err := pool.Exec(ctx, `INSERT INTO r2_retirement_reservations(kind,source_id,bucket,object_key,size_bytes,sha256,manifest_sha256)
 VALUES('raw',1,'stoarama','managed/fixture/1.mp4',100,repeat('a',64),repeat('d',64))`); err == nil {
		t.Fatal("R2 retirement reservation accepted protected source")
	}
	for _, q := range []string{
		`UPDATE recording_clips SET display_path='wrong/path.mp4' WHERE id=1`,
		`DELETE FROM nas_keep20_native_sources WHERE clip_id=1`,
		`UPDATE nas_keep20_native_sources SET sha256=repeat('f',64) WHERE clip_id=1`,
		`TRUNCATE nas_keep20_native_sources`,
		`UPDATE nas_keep20_native_slots SET cohort_sha256=repeat('d',64)`,
	} {
		if _, err := pool.Exec(ctx, q); err == nil {
			t.Fatalf("mutable protected identity: %s", q)
		}
	}
	// Even a valid acknowledged stitched cover cannot make its original
	// eligible for a keep20 swap.
	daySwapOutput(t, ctx, pool, 7, 100, true, 1)
	d := dayDate(swapDay)
	day := nasCleanupDayUnit{RelativeDir: dayPlazaDir(dayFixtureFolder, d), LocalDate: swapDay, StreamID: 3}
	swap := dayNamed(day, dayMedia(d, "100000", 100))
	if _, _, err := cleanupDayCheck(ctx, pool, swap, nil, cleanupDayGSSProof{}); err == nil || !strings.Contains(err.Error(), "held") {
		t.Fatalf("actual keep20 swap failed to refuse native keeper: %v", err)
	}
	// Move the authoritative ledger, not the frozen policy; this raw day is
	// now outside the live window. The permanent keeper must still refuse.
	exec(`INSERT INTO nas_cleanup_best14_loads(days_sha256,days,streams,generation)
 SELECT repeat('5',64),14,1,generation FROM gss_public_generation_pin`)
	exec(`INSERT INTO nas_cleanup_best14_days(load_id,stream_id,recording_id,local_date)
 SELECT (SELECT max(id) FROM nas_cleanup_best14_loads),3,30,date '2026-11-01'+n FROM generate_series(0,13)n`)
	day.Files, day.Bytes = 1, 100
	if _, _, err := cleanupDayCheck(ctx, pool, day, nil, cleanupDayGSSProof{}); err == nil || !strings.Contains(err.Error(), "catalogued clip is held") {
		t.Fatalf("actual outside-window day failed to refuse native keeper: %v", err)
	}
	refuseFilePlan := func(id int64, label string) {
		t.Helper()
		item, err := readCleanupCatalogItem(ctx, pool, "raw", id, "stoarama", false)
		if err != nil {
			t.Fatal(err)
		}
		tx, err := pool.Begin(ctx)
		if err != nil {
			t.Fatal(err)
		}
		defer tx.Rollback(ctx)
		_, _, err = persistNASCleanupPlan(ctx, tx, label, []nasCleanupItem{item})
		if err == nil || !strings.Contains(err.Error(), "native keep20 original") {
			t.Fatalf("actual per-file admission failed to refuse %d: %v", id, err)
		}
	}
	refuseFilePlan(1, "native-keeper-direct")
	// An alias introduced afterward must also be retained; its separate ID
	// cannot become an alternate deletion route to the protected path.
	exec(`INSERT INTO recording_clips(id,recording_id,storage_destination_id,endpoint,bucket,object_key,size_bytes,etag,sha256,
 fire_at,clip_start_at,clip_end_at,display_path,purged_at)
 SELECT 2,recording_id,storage_destination_id,endpoint,bucket,'managed/fixture/alias.mp4',size_bytes,etag,sha256,
 fire_at,clip_start_at,clip_end_at,display_path,purged_at FROM recording_clips WHERE id=1`)
	if err := pool.QueryRow(ctx, `SELECT nas_cleanup_clip_held(2) AND nas_cleanup_day_swap_clip_held(2,false)`).Scan(&held); err != nil || !held {
		t.Fatalf("keeper path alias unprotected: %v %v", held, err)
	}
	refuseFilePlan(2, "native-keeper-alias")
	var count int
	if err := pool.QueryRow(ctx, `SELECT count(*) FROM nas_keep20_native_sources`).Scan(&count); err != nil || count != 1 {
		t.Fatalf("alias became a separately admitted source: %d %v", count, err)
	}
}

func TestNASNativeKeeperRefusesChangedIdentityAndBusyPermit(t *testing.T) {
	pool, exec, sha := nativeKeeperFixture(t)
	ctx := context.Background()
	// The exact manifest binds the inventory timestamp. A refreshed or changed
	// ACK requires a new manifest rather than silently widening the scope.
	if _, err := pool.Exec(ctx, strings.Replace(nativeKeeperInsert, "c.size_bytes,c.sha256", "c.size_bytes+1,c.sha256", 1), sha); err == nil {
		t.Fatal("changed manifest identity accepted")
	}
	tx, err := pool.Begin(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer tx.Rollback(ctx)
	if _, err = tx.Exec(ctx, nasCleanupDayLaneLockSQL, 13); err != nil {
		t.Fatal(err)
	}
	if _, err = pool.Exec(ctx, nativeKeeperInsert, sha); err == nil || !strings.Contains(err.Error(), "protection gate busy") {
		t.Fatalf("keeper admitted through in-flight day gate: %v", err)
	}
	if err = tx.Rollback(ctx); err != nil {
		t.Fatal(err)
	}
	// A pending day unit is a conflict even in a dry-run plan.
	exec(`INSERT INTO nas_cleanup_day_plans(id,account_id,connection_id,label,policy_sha256,plan_sha256,units,files,bytes)
 VALUES(500,47,13,'fixture-native-conflict',$1,repeat('e',64),1,1,100)`, cleanupPolicySHA)
	exec(`INSERT INTO nas_cleanup_day_units(id,plan_id,ordinal,stream_id,relative_dir,local_date,files,bytes)
 SELECT 500,500,1,3,regexp_replace(display_path,'/[^/]+$',''),'2026-09-25',1,100 FROM recording_clips WHERE id=1`)
	if _, err := pool.Exec(ctx, nativeKeeperInsert, sha); err == nil || !strings.Contains(err.Error(), "existing cleanup/retirement authority") {
		t.Fatalf("keeper accepted pending day: %v", err)
	}
	exec(`UPDATE nas_cleanup_day_units SET state='retired' WHERE id=500`)
	exec(`UPDATE nas_inventory_files SET state='missing' WHERE clip_id=1 AND connection_id=13`)
	if _, err := pool.Exec(ctx, nativeKeeperInsert, sha); err == nil || !strings.Contains(err.Error(), "fresh NAS ACK mismatch") {
		t.Fatalf("keeper accepted missing ACK: %v", err)
	}
	exec(`UPDATE nas_inventory_files SET state='present' WHERE clip_id=1 AND connection_id=13`)
	exec(nativeKeeperInsert, sha)
}

func TestNASNativeKeeperCoverageRequiresBoundResultAndReady(t *testing.T) {
	pool, exec, sha := nativeKeeperFixtureAt(t, nativeExactPadDay)
	ctx := context.Background()
	exec(nativeKeeperInsert, sha)
	check := func(want string, wantVerified int) {
		t.Helper()
		var status string
		var expected, protected, verified int
		if err := pool.QueryRow(ctx, `SELECT status,expected_sources,protected_sources,verified_sources
 FROM nas_keep20_native_slot_coverage WHERE manifest_sha256=$1`, sha).Scan(&status, &expected, &protected, &verified); err != nil ||
			status != want || expected != 1 || protected != 1 || verified != wantVerified {
			t.Fatalf("coverage %s %d/%d/%d, want %s 1/1/%d: %v", status, expected, protected, verified, want, wantVerified, err)
		}
	}
	check("pending", 0)
	// This tests the database projection only. C1 tests the real server
	// validator and client strict decoder; a fixture result is not media proof.
	exec(`INSERT INTO nas_stitch_scopes(id,stream_id,start_at,end_at,reason,approved_until,class,manifest_sha256)
 SELECT 70,stream_id,hour_at,hour_at+interval '1 hour','test original proof',now()+interval '1 day','keep20_exact',manifest_sha256
 FROM nas_keep20_native_slots WHERE manifest_sha256=$1`, sha)
	tx, err := pool.Begin(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer tx.Rollback(ctx)
	if _, err = tx.Exec(ctx, `SELECT set_config('stoarama.native_keep20_exact_admission','v1',true)`); err != nil {
		t.Fatal(err)
	}
	if _, err = tx.Exec(ctx, `INSERT INTO nas_stitch_tasks(id,scope_id,recording_id,hour_at,plan,plan_sha256,state,result)
 SELECT 70,70,30,s.hour_at,jsonb_build_object('class','keep20_exact','manifest_sha256',s.manifest_sha256,
 'revision','v85r-exact-1','keep_policy_sha256',s.manifest_sha256,'stream_id',3,'recording_id',30,
 'exact',jsonb_build_object('timezone',s.timezone,'hour_at',s.hour_at,'local_date',s.local_date,'delivery_hour',s.delivery_hour,'scope_end',s.hour_at+interval '1 hour'),
 'clips',jsonb_build_array(jsonb_build_object('kind','raw','source_id',n.clip_id,'recording_id',30,'stream_id',3,
 'bucket',n.bucket,'object_key',n.object_key,'relative_path',n.relative_path,'sha256',n.sha256,'size_bytes',n.size_bytes,
 'start_at',n.start_at,'end_at',n.end_at,'sidecar_required',true)),'eligible','[true]'::jsonb,'joins','[]'::jsonb),
 repeat('d',64),'verified',jsonb_build_object('class','keep20_exact','plan_sha256',repeat('d',64),'outputs','[]'::jsonb,'repairs','[]'::jsonb,'left_out','[]'::jsonb,'originals',jsonb_build_array(
 jsonb_build_object('relative_path',n.relative_path,'readback_sha256',n.sha256,'full_decode',true,'original_sources_no_audio',true,
 'input',jsonb_build_object('clip_id',n.clip_id,'sha256',n.sha256,'size_bytes',n.size_bytes,'retirement_held',true,'repaired',false,
 'packets',10,'frames',10,'packet_chain_sha256',repeat('e',64),'raw_proof',jsonb_build_object('sidecar',jsonb_build_object('sha256',repeat('b',64),'identity',jsonb_build_array(50,1,2,3,4)))))))
 FROM nas_keep20_native_slots s JOIN nas_keep20_native_sources n USING(manifest_sha256) WHERE s.manifest_sha256=$1`, sha); err != nil {
		t.Fatal(err)
	}
	if err = tx.Commit(ctx); err != nil {
		t.Fatal(err)
	}
	if _, err := pool.Exec(ctx, `INSERT INTO nas_keep20_native_original_proofs(clip_id,task_id,manifest_sha256,proof) VALUES(1,70,$1,'{}')`, sha); err == nil {
		t.Fatal("unbound proof became keeper coverage")
	}
	exec(`INSERT INTO nas_keep20_native_original_proofs(clip_id,task_id,manifest_sha256,proof)
 SELECT 1,id,$1,result->'originals'->0 FROM nas_stitch_tasks WHERE id=70`, sha)
	check("pending", 1)
	exec(`UPDATE nas_stitch_tasks SET state='completed_no_retirement' WHERE id=70`)
	check("verified_complete", 1)
	// A newly catalogued clip inside the hour can never be hidden by an
	// already completed immutable manifest.
	exec(`INSERT INTO recording_clips(id,recording_id,storage_destination_id,endpoint,bucket,object_key,size_bytes,etag,sha256,
 fire_at,clip_start_at,clip_end_at,display_path,purged_at)
 SELECT 3,recording_id,storage_destination_id,endpoint,bucket,'managed/fixture/new.mp4',size_bytes,etag,sha256,
 fire_at+interval '2 minutes',clip_start_at+interval '2 minutes',clip_end_at+interval '2 minutes',
 regexp_replace(display_path,'/[^/]+$','/new.mp4'),purged_at FROM recording_clips WHERE id=1`)
	check("partial", 1)
	var unexpected []int64
	if err := pool.QueryRow(ctx, `SELECT unexpected_source_ids FROM nas_keep20_native_slot_coverage WHERE manifest_sha256=$1`, sha).Scan(&unexpected); err != nil || len(unexpected) != 1 || unexpected[0] != 3 {
		t.Fatalf("unexpected source IDs %v %v", unexpected, err)
	}
	exec(`UPDATE nas_inventory_files SET state='missing' WHERE clip_id=1 AND connection_id=13`)
	check("held", 0)
}

func TestNASNativeKeeperManifestRefusesOmittedOrCrossingSource(t *testing.T) {
	pool, exec, _ := nativeKeeperFixture(t)
	ctx := context.Background()
	// Next hour has two catalogue leaves. Its claimed manifest names one.
	exec(`INSERT INTO recording_clips(id,recording_id,storage_destination_id,endpoint,bucket,object_key,size_bytes,etag,sha256,
 fire_at,clip_start_at,clip_end_at,display_path,purged_at)
 SELECT v.id,recording_id,storage_destination_id,endpoint,bucket,'managed/fixture/'||v.id||'.mp4',size_bytes,etag,sha256,
 fire_at+v.delta,clip_start_at+v.delta,clip_end_at+v.delta,
 regexp_replace(display_path,'/[^/]+$','/'||v.id||'.mp4'),purged_at
 FROM recording_clips CROSS JOIN (VALUES(11,interval '1 hour'),(12,interval '1 hour 2 minutes')) v(id,delta) WHERE recording_clips.id=1`)
	const insert = `WITH m AS (
 SELECT convert_to(jsonb_build_object('cohort_sha256',repeat('c',64),'recording_id',30,'stream_id',3,
 'local_date','2026-09-25','delivery_hour',4,'hour_at','2026-09-25T02:00:00Z','timezone','Asia/Tokyo','sources',$1::jsonb)::text,'UTF8') body)
 INSERT INTO nas_keep20_native_slots(manifest_sha256,manifest,cohort_sha256,recording_id,stream_id,local_date,delivery_hour,hour_at,timezone)
 SELECT encode(sha256(body),'hex'),body,repeat('c',64),30,3,'2026-09-25',4,'2026-09-25T02:00Z','Asia/Tokyo' FROM m`
	for _, sources := range []string{`[{"clip_id":11}]`, `[{"clip_id":12},{"clip_id":11}]`, `[{"clip_id":11},{"clip_id":11}]`} {
		if _, err := pool.Exec(ctx, insert, sources); err == nil {
			t.Fatalf("admitted wrong manifest membership %s", sources)
		}
	}
	exec(`INSERT INTO recording_clips(id,recording_id,storage_destination_id,endpoint,bucket,object_key,size_bytes,etag,sha256,
 fire_at,clip_start_at,clip_end_at,display_path,purged_at)
 SELECT 13,recording_id,storage_destination_id,endpoint,bucket,'managed/fixture/crossing.mp4',size_bytes,etag,sha256,
 fire_at+interval '59 minutes',clip_start_at+interval '59 minutes',clip_end_at+interval '60 minutes',
 regexp_replace(display_path,'/[^/]+$','/crossing.mp4'),purged_at FROM recording_clips WHERE id=1`)
	if _, err := pool.Exec(ctx, insert, `[{"clip_id":11},{"clip_id":12}]`); err == nil {
		t.Fatal("crossing source admitted incomplete native slot")
	}
}

// Explicit local synthetic cardinality test; it never installs actual keeper
// authority or executes a retirement. Run with STOARAMA_TEST_NATIVE_KEEPER_SCALE=1.
func TestNASNativeKeeperScalePlan(t *testing.T) {
	if os.Getenv("STOARAMA_TEST_NATIVE_KEEPER_SCALE") != "1" {
		t.Skip("opt-in synthetic EXPLAIN at 34k scale")
	}
	pool, exec, sha := nativeKeeperFixture(t)
	ctx := context.Background()
	exec(nativeKeeperInsert, sha)
	daySwapOutput(t, ctx, pool, 7, 100, true, 1)
	// Scale only the disposable schema's planner statistics. The synthetic
	// identities are not a valid slot manifest and deliberately cannot become
	// coverage. No production or external DB is used by dayFixture.
	tx, err := pool.Begin(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer tx.Rollback(ctx)
	for _, q := range []string{
		`SET LOCAL session_replication_role=replica`,
		`ALTER TABLE nas_keep20_native_sources DISABLE TRIGGER a_nas_keep20_native_epoch`,
		`ALTER TABLE nas_keep20_native_sources DISABLE TRIGGER b_nas_keep20_native_admission`,
		`ALTER TABLE nas_keep20_native_sources DISABLE TRIGGER c_nas_keep20_native_source_admission`,
		`INSERT INTO recording_clips(id,recording_id,storage_destination_id,endpoint,bucket,object_key,size_bytes,etag,sha256,fire_at,clip_start_at,clip_end_at,display_path,purged_at)
 SELECT 100000+n,recording_id,storage_destination_id,endpoint,bucket,'managed/fixture/scale-'||n||'.mp4',size_bytes,etag,sha256,
 fire_at,clip_start_at,clip_end_at,'fixture/scale-'||n||'.mp4',purged_at FROM recording_clips CROSS JOIN generate_series(1,34342)n WHERE id=1`,
		`INSERT INTO nas_keep20_native_sources(clip_id,manifest_sha256,bucket,object_key,relative_path,size_bytes,sha256,start_at,end_at,inventory_verified_at)
 SELECT id,(SELECT manifest_sha256 FROM nas_keep20_native_slots LIMIT 1),bucket,object_key,display_path,size_bytes,sha256,clip_start_at,clip_end_at,now()
 FROM recording_clips WHERE id>=100001`,
		`ALTER TABLE nas_keep20_native_sources ENABLE ALWAYS TRIGGER a_nas_keep20_native_epoch`,
		`ALTER TABLE nas_keep20_native_sources ENABLE ALWAYS TRIGGER b_nas_keep20_native_admission`,
		`ALTER TABLE nas_keep20_native_sources ENABLE ALWAYS TRIGGER c_nas_keep20_native_source_admission`,
		`ANALYZE nas_keep20_native_sources`, `ANALYZE recording_clips`,
	} {
		if _, err = tx.Exec(ctx, q); err != nil {
			t.Fatal(err)
		}
	}
	var total int
	if err = tx.QueryRow(ctx, `SELECT count(*) FROM nas_keep20_native_sources`).Scan(&total); err != nil || total != 34343 {
		t.Fatalf("synthetic row count %d %v", total, err)
	}
	for _, q := range []string{
		`SELECT EXISTS(SELECT 1 FROM nas_cleanup_incident_sources WHERE clip_id=130001)`,
		`SELECT nas_cleanup_day_clip_held_base(130001,false)`,
		`SELECT * FROM nas_cleanup_day_swap_covers(ARRAY[1::bigint])`,
		`SELECT c.object_key FROM nas_cleanup_incident_sources i JOIN recording_clips c ON c.id=i.clip_id WHERE c.bucket='stoarama'`,
		`SELECT o.object_key FROM recording_collation_outputs o WHERE EXISTS(SELECT 1 FROM nas_cleanup_incident_sources i WHERE i.clip_id=ANY(o.source_clip_ids))`,
	} {
		rows, err := tx.Query(ctx, "EXPLAIN (ANALYZE,BUFFERS) "+q)
		if err != nil {
			t.Fatal(err)
		}
		t.Log(q)
		for rows.Next() {
			var line string
			if err = rows.Scan(&line); err != nil {
				t.Fatal(err)
			}
			t.Log(line)
		}
		if rows.Err() != nil {
			t.Fatal(rows.Err())
		}
		rows.Close()
	}
	// All scale rows and the synthetic-only temporary trigger states roll back.
}
