package api

import (
	"crypto/md5"
	"encoding/hex"
	"encoding/json"
	"strings"
	"testing"
)

// The live-window and swap-day releases keep the delivery-copy release's copy contract.
func TestNASR2DeliveryFastCopyLeaseAndReceipt(t *testing.T) {
	for _, version := range []string{nasDeliveryFastCopyClientVersion, nasLiveWindowDayClientVersion, nasSwapDayClientVersion} {
		t.Run(version, func(t *testing.T) { testNASR2DeliveryFastCopy(t, version) })
	}
}

func testNASR2DeliveryFastCopy(t *testing.T, version string) {
	f, raw := copyTestFixture(t)
	useFastCopyFixture(t, f)
	// The cleanup fixture deliberately uses a minimal catalogue schema.
	_, err := f.pool.Exec(f.ctx, `ALTER TABLE recordings ADD COLUMN delivery text DEFAULT 'nas_pull';
 ALTER TABLE recording_collation_hours ADD COLUMN local_date date, ADD COLUMN delivery_hour int, ADD COLUMN generation int;
 ALTER TABLE recording_collation_outputs ADD COLUMN r2_verified_at timestamptz;
 CREATE TABLE recording_joined_artifacts(id bigint PRIMARY KEY, account_id bigint, connection_id bigint, batch_id text, hour_record_id bigint, relative_path text, object_key text, expected_size_bytes bigint, expected_sha256 text, artifact_kind text, published_at timestamptz, etag text, version_id text);
 CREATE TABLE recording_joined_hours(id bigint PRIMARY KEY, recording_id bigint, state text, scheduled_start_at timestamptz, scheduled_end_at timestamptz);
 CREATE TABLE recording_joined_sources(id bigint PRIMARY KEY,clip_id bigint);
 CREATE TABLE recording_joined_media_sources(artifact_id bigint,source_id bigint,ordinal int);
 CREATE TABLE nas_cleanup_gss_source_outputs(generation text,object_key text,size_bytes bigint);
 ALTER TABLE connections ADD COLUMN nas_storage_client_version text DEFAULT '' CHECK(nas_storage_client_version IN (''));
 `)
	if err != nil {
		t.Fatal(err)
	}
	applyMigrations(t, f, "0297_nas_delivery_fast_copy.sql", "0302_nas_swap_day_storage_binding.sql", "0304_nas_served_copy_priority.sql")
	body := []byte("verified kept R2 footage")
	etag := md5.Sum(body)
	collated := raw
	collated.Kind = NASR2CopyCollated
	collated.ObjectKey = "joined/example/objects/" + raw.SHA256 + ".mp4"
	collated.RelativePath = "joined/folder/2/joined/2026-09-20/2_2026-09-20_hour_08_080000-080100.mp4"
	legacy := collated
	legacy.Kind = NASR2CopyJoined
	legacy.ObjectKey = "joined/legacy/objects/" + raw.SHA256 + ".mp4"
	legacy.RelativePath = "joined/legacy/folder/legacy.mp4"
	if _, err = f.pool.Exec(f.ctx, `INSERT INTO recording_collation_hours(id,recording_id,local_date,delivery_hour,generation) VALUES(1,2,'2026-09-20',1,2);
 INSERT INTO recording_joined_sources VALUES(1,901); INSERT INTO recording_joined_media_sources VALUES(901,1,1)`); err != nil {
		t.Fatal(err)
	}
	if _, err = f.pool.Exec(f.ctx, `INSERT INTO recording_collation_outputs(id,collation_hour_id,nas_relative_path,object_key,sha256,size_bytes,start_at,end_at,source_clip_ids,r2_verified_at) VALUES($1,1,$2,$3,$4,$5,$6,$7,ARRAY[901],now())`, collated.SourceID, strings.TrimPrefix(collated.RelativePath, "joined/"), collated.ObjectKey, collated.SHA256, collated.SizeBytes, collated.StartAt, collated.EndAt); err != nil {
		t.Fatal(err)
	}
	if _, err = f.pool.Exec(f.ctx, `INSERT INTO recording_joined_hours VALUES(1,2,'sealed',$1,$2)`, legacy.StartAt, legacy.EndAt); err != nil {
		t.Fatal(err)
	}
	if _, err = f.pool.Exec(f.ctx, `INSERT INTO recording_joined_artifacts VALUES($1,47,13,'legacy',1,'folder/legacy.mp4',$2,$3,$4,'media',now(),$5,'')`, legacy.SourceID, legacy.ObjectKey, legacy.SizeBytes, legacy.SHA256, hex.EncodeToString(etag[:])); err != nil {
		t.Fatal(err)
	}
	policy, _, _ := Keep28Policy()
	for _, item := range []NASR2CopyItem{collated, legacy} {
		f.bucket.put(item.ObjectKey, body)
		tx, err := BeginNASR2CopyTx(f.ctx, f.pool)
		if err != nil {
			t.Fatal(err)
		}
		if _, err = LoadNASR2CopySource(f.ctx, tx, item); err != nil {
			tx.Rollback(f.ctx)
			t.Fatal(err)
		}
		data, _ := json.Marshal(item)
		if _, err = tx.Exec(f.ctx, `INSERT INTO nas_r2_copy_items(connection_id,kind,source_id,manifest_sha256,policy_sha256,item) VALUES(13,$1,$2,repeat('a',64),$3,$4)`, item.Kind, item.SourceID, policy, data); err != nil {
			tx.Rollback(f.ctx)
			t.Fatal(err)
		}
		if err = tx.Commit(f.ctx); err != nil {
			t.Fatal(err)
		}
	}
	f.s.cfg.NASR2FastCopyBatchSize = 1
	old := fastCopyLease(t, f).Tasks
	if len(old) != 1 || old[0].Item.Kind != NASR2CopyRaw {
		t.Fatalf("old client receives nonraw: %+v", old)
	}
	f.useClientVersion(version)
	if out := copyCall(f, "lease", 0, nasR2CopyControl{FreeBytes: NASR2CopyFloor}); out.Code != 409 {
		t.Fatalf("floor: %d", out.Code)
	}
	// Importing the live roster after queue admission must move its later
	// joined row ahead of the earlier collated row without changing either ID.
	if _, err = f.pool.Exec(f.ctx, `INSERT INTO nas_cleanup_gss_source_outputs SELECT generation,$1,$2 FROM gss_public_generation_pin`, legacy.ObjectKey, legacy.SizeBytes); err != nil {
		t.Fatal(err)
	}
	if _, err = f.pool.Exec(f.ctx, `SELECT nas_copy_refresh_served()`); err != nil {
		t.Fatal(err)
	}
	for _, item := range []NASR2CopyItem{legacy, collated} {
		tasks := fastCopyLease(t, f).Tasks
		if len(tasks) != 1 || tasks[0].Item.Kind != item.Kind {
			t.Fatalf("delivery priority: %+v", tasks)
		}
		task := tasks[0]
		result := nasR2FastCopyResult{ID: task.ID, Token: task.Token, Completion: NASR2CopyDownloaded, DownloadedBytes: item.SizeBytes, CommittedBytes: item.SizeBytes}
		call := func(r nasR2FastCopyResult) string {
			out := copyCall(f, "result-batch", 0, map[string]any{"free_bytes": NASR2CopyFloor + 1e9, "results": []nasR2FastCopyResult{r}})
			if out.Code != 200 {
				t.Fatalf("%d %s", out.Code, out.Body)
			}
			return out.Body.String()
		}
		if got := call(result); !strings.Contains(got, `"verified":[]`) {
			t.Fatal(got)
		}
		task2 := fastCopyLease(t, f).Tasks[0]
		result.DeliveryReceipt = &nasR2StitchReceipt{RelativePath: item.RelativePath, SHA: item.SHA256, Bytes: item.SizeBytes, Identity: nasR2StitchFileIdentity{item.SizeBytes, 1, 2, 3, 4}, Fsynced: true}
		if got := call(result); !strings.Contains(got, `"verified":[]`) {
			t.Fatal("stale receipt accepted", got)
		}
		result.Token = task2.Token
		result.Completion = NASR2CopyVerifiedInPlace
		result.DownloadedBytes = 0
		result.CommittedBytes = 0
		if got := call(result); strings.Contains(got, `"verified":[]`) {
			t.Fatal("exact receipt refused", got)
		}
		var exact bool
		if err := f.pool.QueryRow(f.ctx, `SELECT state='verified' AND delivery_receipt->>'relative_path'=$2 AND committed_bytes=0 AND downloaded_bytes=0 FROM nas_r2_copy_items WHERE id=$1`, task.ID, item.RelativePath).Scan(&exact); err != nil || !exact {
			t.Fatalf("receipt: %t %v", exact, err)
		}
	}
	if tasks := fastCopyLease(t, f).Tasks; len(tasks) != 1 || tasks[0].Item.Kind != NASR2CopyRaw {
		t.Fatalf("ordinary raw lost: %+v", tasks)
	}
}
