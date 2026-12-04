package api

import (
	"context"
	"strings"
	"testing"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"
)

// Use the actual migrated day fixture, not a replacement guard. It contains
// stream 3's live 20-day window, one standard NAS ACK and a purged R2 source.
func nativeKeeperFixture(t *testing.T) (*pgxpool.Pool, func(string, ...any), string) {
	t.Helper()
	pool, exec, clip := dayFixture(t)
	at := dayAt(swapDay, "100000")
	clip(1, swapDay, "100000", 100, at, at.Add(time.Minute))
	exec(`UPDATE recording_clips SET bucket='stoarama',object_key='managed/fixture/1.mp4' WHERE id=1;
 UPDATE nas_inventory_files SET verified_at=now(),sidecar_relative_path=relative_path||'.stoarama.json',
 sidecar_size_bytes=50,sidecar_sha256=repeat('b',64) WHERE clip_id=1 AND connection_id=13`)
	var sha string
	err := pool.QueryRow(context.Background(), `
 WITH m AS (SELECT convert_to(jsonb_build_object('cohort_sha256',repeat('c',64),
 'recording_id',30,'stream_id',3,'local_date','2026-09-25','delivery_hour',3,
 'hour_at',c.clip_start_at,'timezone','Asia/Tokyo','sources',jsonb_build_array(jsonb_build_object(
 'clip_id',c.id,'bucket',c.bucket,'object_key',c.object_key,'relative_path',c.display_path,
 'size_bytes',c.size_bytes,'sha256',c.sha256,'start_at',c.clip_start_at,'end_at',c.clip_end_at,
 'inventory_verified_at',f.verified_at)))::text,'UTF8') AS body,c.clip_start_at AS hour_at
 FROM recording_clips c JOIN nas_inventory_files f ON f.clip_id=c.id AND f.connection_id=13 WHERE c.id=1)
 INSERT INTO nas_keep20_native_slots(manifest_sha256,manifest,cohort_sha256,recording_id,stream_id,local_date,delivery_hour,hour_at,timezone)
 SELECT encode(sha256(body),'hex'),body,repeat('c',64),30,3,'2026-09-25',3,hour_at,'Asia/Tokyo' FROM m RETURNING manifest_sha256`).Scan(&sha)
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
	// An alias introduced afterward must also be retained; its separate ID
	// cannot become an alternate deletion route to the protected path.
	exec(`INSERT INTO recording_clips(id,recording_id,storage_destination_id,endpoint,bucket,object_key,size_bytes,etag,sha256,
 fire_at,clip_start_at,clip_end_at,display_path,purged_at)
 SELECT 2,recording_id,storage_destination_id,endpoint,bucket,'managed/fixture/alias.mp4',size_bytes,etag,sha256,
 fire_at,clip_start_at,clip_end_at,display_path,purged_at FROM recording_clips WHERE id=1`)
	if err := pool.QueryRow(ctx, `SELECT nas_cleanup_clip_held(2) AND nas_cleanup_day_swap_clip_held(2,false)`).Scan(&held); err != nil || !held {
		t.Fatalf("keeper path alias unprotected: %v %v", held, err)
	}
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
	pool, exec, sha := nativeKeeperFixture(t)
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
	exec(`INSERT INTO nas_stitch_scopes(id,stream_id,start_at,end_at,reason,approved_until)
 VALUES(70,3,'2026-09-25T01:00Z','2026-09-25T02:00Z','test original proof',now()+interval '1 day')`)
	exec(`INSERT INTO nas_stitch_tasks(id,scope_id,recording_id,hour_at,plan,plan_sha256,state,result)
 SELECT 70,70,30,s.hour_at,jsonb_build_object('class','keep20_exact','manifest_sha256',s.manifest_sha256),
 repeat('d',64),'verified',jsonb_build_object('left_out','[]'::jsonb,'originals',jsonb_build_array(
 jsonb_build_object('relative_path',n.relative_path,'readback_sha256',n.sha256,'full_decode',true,'original_sources_no_audio',true,
 'input',jsonb_build_object('clip_id',n.clip_id,'sha256',n.sha256,'size_bytes',n.size_bytes,'retirement_held',true,'repaired',false,
 'packets',10,'frames',10,'packet_chain_sha256',repeat('e',64)))))
 FROM nas_keep20_native_slots s JOIN nas_keep20_native_sources n USING(manifest_sha256) WHERE s.manifest_sha256=$1`, sha)
	if _, err := pool.Exec(ctx, `INSERT INTO nas_keep20_native_original_proofs(clip_id,task_id,manifest_sha256,proof) VALUES(1,70,$1,'{}')`, sha); err == nil {
		t.Fatal("unbound proof became keeper coverage")
	}
	exec(`INSERT INTO nas_keep20_native_original_proofs(clip_id,task_id,manifest_sha256,proof)
 SELECT 1,id,$1,result->'originals'->0 FROM nas_stitch_tasks WHERE id=70`, sha)
	check("pending", 1)
	exec(`UPDATE nas_stitch_tasks SET state='completed_no_retirement' WHERE id=70`)
	check("verified_complete", 1)
	exec(`UPDATE nas_inventory_files SET state='missing' WHERE clip_id=1 AND connection_id=13`)
	check("held", 0)
}
