package main

import (
	"bytes"
	"context"
	"os"
	"strings"
	"testing"
)

func TestNativeKeeperR2PlanningUsesActualProtection(t *testing.T) {
	pool := dayReleaseFixture(t)
	ctx := context.Background()
	exec := func(q string, args ...any) {
		t.Helper()
		if _, err := pool.Exec(ctx, q, args...); err != nil {
			t.Fatal(err)
		}
	}
	const raw = "managed/fixture/native-keeper.mp4"
	const alias = "managed/fixture/native-alias.mp4"
	const joined = "joined/fixture/objects/bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb.mp4"
	exec(`INSERT INTO recording_clips(id,recording_id,storage_destination_id,endpoint,bucket,object_key,size_bytes,etag,sha256,
 fire_at,clip_start_at,clip_end_at,display_path)
 SELECT 900,recording_id,storage_destination_id,endpoint,'stoarama',$1,size_bytes,etag,sha256,
 '2026-09-20T02:00Z','2026-09-20T02:00Z','2026-09-20T02:01Z','99991_asia_japan_tokyo_shinjuku9/September/20-Sunday/native.mp4'
 FROM recording_clips WHERE id=3`, raw)
	exec(`INSERT INTO nas_inventory_files(connection_id,clip_id,recording_id,relative_path,size_bytes,sha256,state,client_updated_at,verified_at,
 sidecar_relative_path,sidecar_size_bytes,sidecar_sha256)
 SELECT 13,id,recording_id,display_path,size_bytes,sha256,'present',now(),now(),display_path||'.stoarama.json',50,repeat('b',64)
 FROM recording_clips WHERE id=900`)
	// The joined file names this original but has no delivery/incident hold
	// of its own. The actual nonraw query must discover the new source hold.
	exec(`INSERT INTO recording_collation_hours(id,hour_id,batch_id,generation,recording_id,local_date,delivery_hour,status,
 manifest_object_key,manifest_sha256,manifest,source_clip_count,included_clip_count,excluded_clip_count,join_count,split_count)
 VALUES(900,'fixture__recording-30__date-2026-09-20__hour-04__generation-9','fixture',9,30,'2026-09-20',4,'collated',
 'fixture/native-manifest',repeat('a',64),'{}',1,1,0,0,0)`)
	exec(`INSERT INTO recording_collation_outputs(id,collation_hour_id,part,parts,nas_relative_path,object_key,sha256,size_bytes,start_at,end_at,source_clip_ids,r2_verified_at)
 VALUES(900,900,1,1,'fixture/native.mp4',$1,repeat('b',64),100,'2026-09-20T02:00Z','2026-09-20T02:01Z',ARRAY[900::bigint],now())`, joined)
	heldKeys := func() map[string]bool {
		t.Helper()
		out := map[string]bool{}
		rows, err := pool.Query(ctx, inverseHeldSQL, "stoarama")
		if err != nil {
			t.Fatal(err)
		}
		defer rows.Close()
		for rows.Next() {
			var key string
			if err = rows.Scan(&key); err != nil {
				t.Fatal(err)
			}
			out[key] = true
		}
		if rows.Err() != nil {
			t.Fatal(rows.Err())
		}
		return out
	}
	heldJoined := func() bool {
		t.Helper()
		rows, err := pool.Query(ctx, inverseNonrawBatchSQL+" WHERE o.id=900", "stoarama")
		if err != nil {
			t.Fatal(err)
		}
		defer rows.Close()
		if !rows.Next() {
			t.Fatal("missing joined fixture")
		}
		a, err := scanCollated(rows)
		if err != nil {
			t.Fatal(err)
		}
		return a.Held
	}
	if heldKeys()[raw] || heldJoined() {
		t.Fatal("fixture was already held before native admission")
	}
	var sha string
	err := pool.QueryRow(ctx, `WITH m AS(SELECT convert_to(jsonb_build_object('cohort_sha256',repeat('c',64),'recording_id',30,'stream_id',3,
 'local_date','2026-09-20','delivery_hour',4,'hour_at','2026-09-20T02:00:00Z','timezone','Asia/Tokyo','sources',
 jsonb_build_array(jsonb_build_object('clip_id',c.id,'bucket',c.bucket,'object_key',c.object_key,'relative_path',c.display_path,
 'size_bytes',c.size_bytes,'sha256',c.sha256,'start_at',c.clip_start_at,'end_at',c.clip_end_at,'inventory_verified_at',f.verified_at)))::text,'UTF8') body
 FROM recording_clips c JOIN nas_inventory_files f ON f.clip_id=c.id AND f.connection_id=13 WHERE c.id=900)
 INSERT INTO nas_keep20_native_slots(manifest_sha256,manifest,cohort_sha256,recording_id,stream_id,local_date,delivery_hour,hour_at,timezone)
 SELECT encode(sha256(body),'hex'),body,repeat('c',64),30,3,'2026-09-20',4,'2026-09-20T02:00Z','Asia/Tokyo' FROM m RETURNING manifest_sha256`).Scan(&sha)
	if err != nil {
		t.Fatal(err)
	}
	exec(`INSERT INTO nas_keep20_native_sources(clip_id,manifest_sha256,bucket,object_key,relative_path,size_bytes,sha256,start_at,end_at,inventory_verified_at)
 SELECT c.id,$1,c.bucket,c.object_key,c.display_path,c.size_bytes,c.sha256,c.clip_start_at,c.clip_end_at,f.verified_at
 FROM recording_clips c JOIN nas_inventory_files f ON f.connection_id=13 AND f.clip_id=c.id WHERE c.id=900`, sha)
	exec(`INSERT INTO recording_clips(id,recording_id,storage_destination_id,endpoint,bucket,object_key,size_bytes,etag,sha256,
 fire_at,clip_start_at,clip_end_at,display_path)
 SELECT 901,recording_id,storage_destination_id,endpoint,bucket,$1,size_bytes,etag,sha256,fire_at,clip_start_at,clip_end_at,display_path
 FROM recording_clips WHERE id=900`, alias)
	keys := heldKeys()
	if !keys[raw] || !keys[alias] || !keys[joined] || !heldJoined() {
		t.Fatalf("actual inverse planner lost native raw/alias/lineage protection: raw=%v alias=%v joined=%v", keys[raw], keys[alias], keys[joined])
	}
	// Execute the exact COPY expression from r2prune's actual policy SQL.
	protect, err := os.ReadFile("../r2prune/sql/protect.sql")
	if err != nil {
		t.Fatal(err)
	}
	stmt := ""
	for _, line := range strings.Split(string(protect), "\n") {
		if strings.HasPrefix(line, "COPY (SELECT 'nas_incident',c.object_key FROM nas_cleanup_incident_sources ") {
			stmt = line
			break
		}
	}
	if stmt == "" {
		t.Fatal("protected-source export missing from r2prune")
	}
	conn, err := pool.Acquire(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Release()
	var b bytes.Buffer
	if _, err = conn.Conn().PgConn().CopyTo(ctx, &b, stmt); err != nil {
		t.Fatal(err)
	}
	for _, key := range []string{raw, alias} {
		if !strings.Contains(b.String(), "nas_incident\t"+key+"\n") {
			t.Fatalf("r2prune omitted %s", key)
		}
	}
}
