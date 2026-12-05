package api

import (
	"context"
	"crypto/md5"
	"crypto/sha256"
	"encoding/json"
	"errors"
	"fmt"
	"strings"
	"testing"
	"time"

	"github.com/daydemir/stoarama/backend/internal/config"
)

// The fixtures are historical, already-published media, not a new joined
// publication. Seed the catalog in replica mode in an isolated test schema;
// all copy, ledger, fence and receipt checks use the actual migrated schema.
func TestNASR2KEJoinedCopyOnly(t *testing.T) {
	f := dayKEReady(t)
	ctx := context.Background()
	f.exec(`UPDATE recordings SET delivery='nas_pull' WHERE id IN (30,31)`)
	f.exec(`INSERT INTO nas_cleanup_best14_loads(days_sha256,days,streams,generation)
 SELECT repeat('1',64),count(*)*14,count(*),(SELECT generation FROM gss_public_generation_pin) FROM nas_media_keep20_windows;
 INSERT INTO nas_cleanup_best14_days(load_id,stream_id,recording_id,local_date)
 SELECT (SELECT max(id) FROM nas_cleanup_best14_loads),stream_id,CASE WHEN stream_id=78 THEN 31 ELSE 30 END,
 (start_at AT TIME ZONE timezone)::date+3+n FROM nas_media_keep20_windows CROSS JOIN generate_series(0,13) n`)
	windows, err := Keep20AuthorityWindows(ctx, f.pool)
	if err != nil || len(windows) < 60 {
		t.Fatalf("production-sized authority: %d %v", len(windows), err)
	}
	seed := func(id, stream, rec int64, body []byte) NASR2CopyItem {
		t.Helper()
		item := NASR2CopyItem{
			Kind: NASR2CopyJoined, SourceID: id, StreamID: stream, RecordingID: rec, Bucket: "fixture",
			SHA256: fmt.Sprintf("%x", sha256.Sum256(body)), SizeBytes: int64(len(body)),
			StartAt: windows[stream].Start.Add(8 * time.Hour), EndAt: windows[stream].Start.Add(9 * time.Hour),
			RelativePath: fmt.Sprintf("joined/goodplus-legacy/folder/%d.mp4", id),
		}
		item.ObjectKey = "joined/goodplus-legacy/objects/" + item.SHA256 + ".mp4"
		etag := fmt.Sprintf("%x", md5.Sum(body))
		tx, e := f.pool.Begin(ctx)
		if e != nil {
			t.Fatal(e)
		}
		defer tx.Rollback(ctx)
		exec := func(q string, args ...any) {
			t.Helper()
			if _, e := tx.Exec(ctx, q, args...); e != nil {
				t.Fatalf("%s: %v", q, e)
			}
		}
		exec(`SET LOCAL session_replication_role=replica`)
		exec(`INSERT INTO recording_clips(id,recording_id,storage_destination_id,endpoint,bucket,object_key,size_bytes,etag,sha256,fire_at,clip_start_at,clip_end_at,display_path)
 VALUES($1,$2,1,'https://storage.example.test','fixture',$3,$4,$5,$6,$7,$7,$7::timestamptz+interval '1 minute',$8)`,
			id, rec, fmt.Sprintf("managed/source-%d.mp4", id), item.SizeBytes, etag, item.SHA256, item.StartAt, fmt.Sprintf("raw/%d.mp4", id))
		exec(`INSERT INTO recording_joined_hours(id,batch_record_id,stream_day_id,account_id,connection_id,batch_id,recording_id,hour_id,local_date,delivery_hour,clock_hour,scheduled_start_at,scheduled_end_at,priority_ordinal,source_clip_count,source_bytes,source_claim_sha256,state,source_only_sha256,canonical_plan,manifest_bytes,manifest_sha256,sealed_at)
 VALUES($1,1,$1,47,13,'goodplus-legacy',$2,$3,$4,1,8,$5,$6,$1,1,$7,repeat('a',64),'sealed',repeat('a',64),'{}','{}',encode(sha256('{}'::bytea),'hex'),now())`,
			id, rec, fmt.Sprintf("goodplus-legacy__recording-%d__date-%s__hour-01__generation-%d", rec, item.StartAt.In(time.FixedZone("JST", 9*3600)).Format(time.DateOnly), id), item.StartAt.Add(9*time.Hour).Format(time.DateOnly), item.StartAt, item.EndAt, item.SizeBytes)
		exec(`INSERT INTO recording_joined_sources(id,source_snapshot_id,batch_record_id,stream_day_id,hour_record_id,account_id,connection_id,recording_id,recording_job_id,clip_id,storage_destination_id,day_ordinal,hour_ordinal,provider,endpoint,region,bucket,object_key,etag,size_bytes,sha256,start_at,end_at,seam_to_previous,clip_created_at,observed_at)
 VALUES($1,$1,1,$1,$1,47,13,$2,$1,$1,1,1,1,'s3','https://00000000000000000000000000000000.r2.cloudflarestorage.com','auto','fixture',$3,$4,$5,$6,$7,$7::timestamptz+interval '1 minute','{}',now(),now())`,
			id, rec, fmt.Sprintf("managed/source-%d.mp4", id), etag, item.SizeBytes, item.SHA256, item.StartAt)
		exec(`INSERT INTO recording_joined_artifacts(id,batch_record_id,account_id,connection_id,batch_id,scope_kind,scope_id,stream_day_id,hour_record_id,artifact_kind,relative_path,object_key,content_type,content_id,expected_size_bytes,expected_sha256,etag,version_id,published_at,finalized_token)
 VALUES($1,1,47,13,'goodplus-legacy','hour',($1::bigint)::text,$1,$1,'media',$2,$3,'video/mp4',$4,$5,$4,$6,'',now(),'00000000-0000-0000-0000-000000000001')`,
			id, strings.TrimPrefix(item.RelativePath, "joined/goodplus-legacy/"), item.ObjectKey, item.SHA256, item.SizeBytes, etag)
		exec(`INSERT INTO recording_joined_media_sources(artifact_id,source_id,ordinal) VALUES($1,$1,1)`, id)
		if e = tx.Commit(ctx); e != nil {
			t.Fatal(e)
		}
		f.bucket.put(item.ObjectKey, body)
		return item
	}
	ke := seed(900, 78, 31, []byte("KE legacy media"))
	normal := seed(901, 3, 30, []byte("ordinary legacy media"))
	check := func(t *testing.T, item NASR2CopyItem, mutation string, want bool) {
		t.Helper()
		tx, err := f.pool.Begin(ctx)
		if err != nil {
			t.Fatal(err)
		}
		defer tx.Rollback(ctx)
		if mutation != "" {
			// Isolate a historical/corrupt source state; the admission predicates
			// themselves run in normal mode and are never mocked.
			if _, err = tx.Exec(ctx, "SET LOCAL session_replication_role=replica;"+mutation+";SET LOCAL session_replication_role=origin"); err != nil {
				t.Fatal(err)
			}
		}
		_, err = LoadNASR2CopySource(ctx, tx, item)
		if want && err != nil || !want && !errors.Is(err, errNASR2CopySourceIdentity) {
			t.Fatalf("admitted=%t want=%t err=%v", err == nil, want, err)
		}
	}
	t.Run("KE copy only", func(t *testing.T) {
		check(t, ke, "", true)
		var allowed, scope bool
		var span int
		if err := f.pool.QueryRow(ctx, `SELECT nas_delivery_allowed(13,'joined',900),nas_media_keep20_span(78,'Asia/Seoul',$1,$2),nas_media_keep20_scope(78,$1,$2)`, ke.StartAt, ke.EndAt).Scan(&allowed, &span, &scope); err != nil || allowed || span != 0 || scope {
			t.Fatalf("ordinary KE admission changed: %t %d %t %v", allowed, span, scope, err)
		}
	})
	for _, c := range []struct{ name, sql string }{
		{"no fence", "DELETE FROM nas_delivery_retirement_fences WHERE connection_id=13"},
		{"no epoch", "DELETE FROM nas_media_keep20_epoch WHERE connection_id=13"},
		{"no authoritative window", `INSERT INTO nas_cleanup_best14_loads(days_sha256,days,streams,generation) SELECT repeat('2',64),14,1,generation FROM gss_public_generation_pin`},
		{"wrong timezone", "UPDATE streams SET local_timezone='UTC' WHERE id=78"},
		{"unsealed", "UPDATE recording_joined_hours SET state='pending',source_only_sha256=NULL,canonical_plan=NULL,manifest_bytes=NULL,manifest_sha256=NULL,sealed_at=NULL WHERE id=900"},
		{"unpublished", "UPDATE recording_joined_artifacts SET published_at=NULL,etag=NULL,version_id=NULL,finalized_token=NULL WHERE id=900"},
		{"empty etag", "UPDATE recording_joined_artifacts SET etag='' WHERE id=900"},
		{"wrong account", "UPDATE recording_joined_artifacts SET account_id=99 WHERE id=900"},
		{"wrong connection", "UPDATE recording_joined_artifacts SET connection_id=99 WHERE id=900"},
		{"no members", "DELETE FROM recording_joined_media_sources WHERE artifact_id=900"},
		{"foreign member", "UPDATE recording_clips SET recording_id=30 WHERE id=900"},
		{"changed size", "UPDATE recording_joined_artifacts SET expected_size_bytes=expected_size_bytes+1 WHERE id=900"},
		{"changed key", "UPDATE recording_joined_artifacts SET object_key=object_key||'.other' WHERE id=900"},
		{"destination alias", `INSERT INTO nas_r2_copy_items(connection_id,kind,source_id,manifest_sha256,policy_sha256,item) VALUES(13,'raw',1000,repeat('a',64),repeat('b',64),'{"relative_path":"joined/goodplus-legacy/folder/900.mp4"}')`},
		{"R2 reservation", `INSERT INTO r2_retirement_reservations(kind,source_id,bucket,object_key,size_bytes,sha256,manifest_sha256) SELECT 'collated',900,'fixture',object_key,expected_size_bytes,expected_sha256,repeat('a',64) FROM recording_joined_artifacts WHERE id=900`},
		{"R2 retirement", `INSERT INTO r2_object_retirements(kind,source_id,stream_id,bucket,object_key,size_bytes,sha256,reason,choice,manifest_sha256,policy_sha256)
 SELECT 'collated',900,78,'fixture',object_key,expected_size_bytes,expected_sha256,'test','none',repeat('a',64),repeat('b',64) FROM recording_joined_artifacts WHERE id=900`},
		{"incident", `CREATE OR REPLACE VIEW nas_cleanup_incident_roster AS
 SELECT 'joined'::text kind,900::bigint source_id,'fixture'::text bucket,object_key,ARRAY[900::bigint] raw_source_ids FROM recording_joined_artifacts WHERE id=900`},
		{"open cleanup plan", `INSERT INTO nas_cleanup_plans(id,account_id,connection_id,label,report_sha256,manifest,plan_sha256,mode)
 VALUES(900,47,13,'fixture',repeat('a',64),'[{"kind":"joined","source_id":900}]',repeat('b',64),'paused')`},
		{"unresolved V3 attempt", `ALTER TABLE ke_v3_custody DISABLE TRIGGER ke_v3_custody_admit;
 INSERT INTO ke_v3_custody(id,receipt_id,object_key,size_bytes,etag,v3_path_nfd,stream_id,first_day,last_day)
 SELECT 900,900,object_key,expected_size_bytes,etag,convert_to(object_key,'UTF8'),78,date '2026-08-01',date '2026-08-01' FROM recording_joined_artifacts WHERE id=900;
 ALTER TABLE ke_v3_custody ENABLE ALWAYS TRIGGER ke_v3_custody_admit;
 INSERT INTO ke_v3_retire_attempts(id,custody_id,run_id,list_sha256,gate_receipt_sha256)
 VALUES(900,900,'fixture-attempt',repeat('a',64),repeat('b',64))`},
	} {
		t.Run(c.name, func(t *testing.T) { check(t, ke, c.sql, false) })
	}
	// The lease caller caches the authority map for the batch. Prove the
	// SQL's independent live span still refuses if that map is now stale.
	t.Run("stale authority map", func(t *testing.T) {
		tx, err := f.pool.Begin(ctx)
		if err != nil {
			t.Fatal(err)
		}
		defer tx.Rollback(ctx)
		if _, err = tx.Exec(ctx, `INSERT INTO nas_cleanup_best14_loads(days_sha256,days,streams,generation)
 SELECT repeat('2',64),14,1,generation FROM gss_public_generation_pin;
 INSERT INTO nas_cleanup_best14_days(load_id,stream_id,recording_id,local_date)
 SELECT (SELECT max(id) FROM nas_cleanup_best14_loads),3,30,date '2026-09-19'+n FROM generate_series(0,13) n`); err != nil {
			t.Fatal(err)
		}
		if err := ValidateNASR2CopyItemWithWindows(ke, windows); err != nil {
			t.Fatal(err)
		}
		if _, err := LoadNASR2CopySourceInWindows(ctx, tx, ke, windows); !errors.Is(err, errNASR2CopySourceIdentity) {
			t.Fatalf("stale window admitted: %v", err)
		}
	})
	for _, tc := range []struct {
		name       string
		start, end time.Time
	}{
		{"before", windows[78].Start.Add(-time.Hour), windows[78].Start},
		{"after", windows[78].End, windows[78].End.Add(time.Hour)},
	} {
		t.Run(tc.name, func(t *testing.T) {
			item := ke
			item.StartAt, item.EndAt = tc.start, tc.end
			check(t, item, fmt.Sprintf("UPDATE recording_joined_hours SET scheduled_start_at='%s',scheduled_end_at='%s' WHERE id=900", tc.start.Format(time.RFC3339), tc.end.Format(time.RFC3339)), false)
		})
	}
	t.Run("non KE unchanged", func(t *testing.T) {
		check(t, normal, "", true)
		check(t, normal, "DELETE FROM nas_delivery_retirement_fences WHERE connection_id=13", true)
		check(t, normal, "DELETE FROM nas_media_keep20_epoch WHERE connection_id=13", true)
	})

	t.Run("grant and durable receipt", func(t *testing.T) {
		version := nasServeCheckClientVersion
		f.exec(`UPDATE connections SET client_version=$1 WHERE id=13`, version)
		policy, _, _ := Keep28Policy()
		queue := func(item NASR2CopyItem) {
			data, _ := json.Marshal(item)
			f.exec(`INSERT INTO nas_r2_copy_items(connection_id,kind,source_id,manifest_sha256,policy_sha256,item) VALUES(13,'joined',$1,repeat('a',64),$2,$3)`, item.SourceID, policy, data)
		}
		queue(ke)
		for id := int64(902); id < 933; id++ {
			queue(seed(id, 78, 31, []byte(fmt.Sprintf("KE legacy media %d", id))))
		}
		start := time.Now()
		s := &Server{pool: f.pool, r2: f.store, cfg: config.Config{NASR2CopyEnabled: true, NASR2FastCopyBatchSize: 32}}
		out := cleanupCall(t, s.handleNASR2CopyLease, 47, 47, "", "", nasR2CopyControl{FreeBytes: 3e12}, "fixture-boot "+version)
		var reply fastCopyLeaseReply
		if err := json.Unmarshal(out.Body.Bytes(), &reply); err != nil || out.Code != 200 || len(reply.Tasks) != 32 || reply.Tasks[0].Item.SourceID != ke.SourceID {
			t.Fatalf("lease: %d %s %v", out.Code, out.Body, err)
		}
		t.Logf("32 joined grants with %d-window ledger: %s", len(windows), time.Since(start))
		task := reply.Tasks[0]
		result := nasR2FastCopyResult{ID: task.ID, Token: task.Token, Completion: NASR2CopyVerifiedInPlace, DeliveryReceipt: &nasR2StitchReceipt{RelativePath: ke.RelativePath, SHA: ke.SHA256, Bytes: ke.SizeBytes, Identity: nasR2StitchFileIdentity{ke.SizeBytes, 1, 2, 3, 4}, Fsynced: true}}
		out = cleanupCall(t, s.handleNASR2FastCopyResults, 47, 47, "", "", map[string]any{"free_bytes": int64(3e12), "results": []nasR2FastCopyResult{result}}, "fixture-boot "+version)
		if out.Code != 200 || !strings.Contains(out.Body.String(), fmt.Sprintf("\"verified\":[%d]", task.ID)) {
			t.Fatalf("receipt %d %s", out.Code, out.Body)
		}
		var exact bool
		if err := f.pool.QueryRow(ctx, `SELECT state='verified' AND delivery_receipt->>'relative_path'=$2
 AND NOT EXISTS(SELECT 1 FROM nas_inventory_files WHERE clip_id=900)
 AND NOT EXISTS(SELECT 1 FROM recording_joined_artifact_acks WHERE artifact_id=900)
 FROM nas_r2_copy_items WHERE id=$1`, task.ID, ke.RelativePath).Scan(&exact); err != nil || !exact {
			t.Fatalf("delivery-only proof %t %v", exact, err)
		}
		// A subsequent load on the same live generation no longer names this
		// stream. A stale lease must not synthesize a verified copy.
		f.exec(`INSERT INTO nas_cleanup_best14_loads(days_sha256,days,streams,generation)
 SELECT repeat('2',64),14,1,generation FROM gss_public_generation_pin;
 INSERT INTO nas_cleanup_best14_days(load_id,stream_id,recording_id,local_date)
 SELECT (SELECT max(id) FROM nas_cleanup_best14_loads),3,30,date '2026-09-19'+n FROM generate_series(0,13) n`)
		stale := reply.Tasks[1]
		item := stale.Item
		result.ID, result.Token = stale.ID, stale.Token
		result.DeliveryReceipt = &nasR2StitchReceipt{RelativePath: item.RelativePath, SHA: item.SHA256, Bytes: item.SizeBytes, Identity: nasR2StitchFileIdentity{item.SizeBytes, 1, 2, 3, 4}, Fsynced: true}
		out = cleanupCall(t, s.handleNASR2FastCopyResults, 47, 47, "", "", map[string]any{"free_bytes": int64(3e12), "results": []nasR2FastCopyResult{result}}, "fixture-boot "+version)
		// The existing 0236 admission trigger also refuses returning an
		// out-of-window lease to pending. Keep its existing 503 behavior;
		// the transaction must leave the original leased row unverified.
		if out.Code != 503 || !strings.Contains(out.Body.String(), "copy result failed; retryable") {
			t.Fatalf("stale lease receipt %d %s", out.Code, out.Body)
		}
		if err := f.pool.QueryRow(ctx, `SELECT state='leased' AND delivery_receipt IS NULL AND verified_at IS NULL AND lease_token=$2 FROM nas_r2_copy_items WHERE id=$1`, stale.ID, stale.Token).Scan(&exact); err != nil || !exact {
			t.Fatalf("stale lease changed or verified: %t %v", exact, err)
		}

	})
}
