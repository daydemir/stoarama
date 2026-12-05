package api

import (
	"crypto/md5"
	"encoding/hex"
	"encoding/json"
	"slices"
	"strings"
	"testing"
	"time"
)

// The live-window and swap-day releases keep the delivery-copy release's copy contract.
func TestNASR2DeliveryFastCopyLeaseAndReceipt(t *testing.T) {
	for _, version := range []string{nasDeliveryFastCopyClientVersion, nasLiveWindowDayClientVersion, nasSwapDayClientVersion, nasFloor1TBClientVersion, nasServedCopyClientVersion, nasDeliveryServeClientVersion, nasRangeResumeClientVersion, nasReceiptRecoveryClientVersion, nasDayAccountedClientVersion} {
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
 CREATE TABLE ke_v3_custody(id bigint PRIMARY KEY,object_key text UNIQUE);
 CREATE TABLE ke_v3_retire_attempts(custody_id bigint PRIMARY KEY);
 ALTER TABLE connections ADD COLUMN nas_storage_client_version text DEFAULT '' CHECK(nas_storage_client_version IN (''));
 CREATE TABLE nas_cleanup_gss_roster_loads(id bigint PRIMARY KEY, live_generation text NOT NULL, rollback_generation text NOT NULL DEFAULT '');
 CREATE TABLE nas_cleanup_gss_source_outputs(generation text, object_key text, clip_id bigint, size_bytes bigint, etag text NOT NULL DEFAULT '', PRIMARY KEY(generation,object_key,clip_id));
 `)
	if err != nil {
		t.Fatal(err)
	}
	applyMigrations(t, f, "0297_nas_delivery_fast_copy.sql", "0302_nas_swap_day_storage_binding.sql", "0307_nas_served_copy.sql", "0308_nas_served_copy_storage_binding.sql", "0310_nas_delivery_serve_storage_binding.sql", "0311_r2_retirement_restorations.sql", "0312_nas_range_resume_storage_binding.sql")
	body := []byte("verified kept R2 footage")
	etag := md5.Sum(body)
	collated := raw
	collated.Kind = NASR2CopyCollated
	collated.ObjectKey = "joined/goodplus-example/objects/" + raw.SHA256 + ".mp4"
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
	// A served experimental repair with no catalogue row: the live generation
	// serves it from the same source clip. Queued last, it leases first, and
	// only to the served-copy release.
	served := raw
	served.Kind = NASR2CopyServed
	served.ObjectKey = "experimental/stitching-confident-repairs/20261009/2/" + raw.SHA256 + "/2_repair_parts_01_02_v799.mp4"
	served.RelativePath = "joined/stitching-confident-repairs/folder/September/Sunday/2_hour_08_part_01.mp4"
	if _, err = f.pool.Exec(f.ctx, `WITH loads AS (INSERT INTO nas_cleanup_gss_roster_loads VALUES(1,'old',''),(2,(SELECT generation FROM gss_public_generation_pin),'') RETURNING 1),
 src AS (INSERT INTO nas_r2_served_copy_sources(bucket,object_key) VALUES($1,$2) RETURNING 1),
 outs AS (INSERT INTO nas_cleanup_gss_source_outputs VALUES((SELECT generation FROM gss_public_generation_pin),$2,$3,$4) RETURNING 1)
 INSERT INTO delivery_keep_holds(bucket,object_key,etag,size_bytes,recording_id,kind,sha256,relative_path)
 VALUES($1,$2,$5,$4,$6,'video_assembly',$7,'folder/September/Sunday/2_hour_08_part_01.mp4')`,
		served.Bucket, served.ObjectKey, raw.SourceID, served.SizeBytes, hex.EncodeToString(etag[:]), served.RecordingID, served.SHA256); err != nil {
		t.Fatal(err)
	}
	if err = f.pool.QueryRow(f.ctx, `SELECT id FROM nas_r2_served_copy_sources`).Scan(&served.SourceID); err != nil {
		t.Fatal(err)
	}
	if path, ok := NASR2ServedCopyPath(served.ObjectKey, served.SHA256, "folder/September/Sunday/2_hour_08_part_01.mp4"); !ok || path != served.RelativePath {
		t.Fatalf("served path %q %t", path, ok)
	}
	// A collated output a retired cleanup plan confirmed deleted from the NAS may
	// be copied back; a live plan or an unconfirmed deletion still refuses.
	f.bucket.put(collated.ObjectKey, body)
	for _, c := range []struct {
		mode, state string
		admitted    bool
	}{{"retired", "deleted", true}, {"retired", "unverified", false}, {"retired", "keep", false}, {"paused", "deleted", false}} {
		tx, err := BeginNASR2CopyTx(f.ctx, f.pool)
		if err != nil {
			t.Fatal(err)
		}
		if _, err = tx.Exec(f.ctx, `INSERT INTO nas_cleanup_plans(id,account_id,connection_id,label,report_sha256,manifest,plan_sha256,mode)
 VALUES(900,47,13,'k28-deleted',repeat('a',64),jsonb_build_array(jsonb_build_object('kind','collated','source_id',$1::bigint)),repeat('b',64),$2)`, collated.SourceID, c.mode); err != nil {
			tx.Rollback(f.ctx)
			t.Fatal(err)
		}
		if _, err = tx.Exec(f.ctx, `INSERT INTO nas_cleanup_items(plan_id,ordinal,state,delete_ever_issued) VALUES(900,1,$1,true)`, c.state); err != nil {
			tx.Rollback(f.ctx)
			t.Fatal(err)
		}
		_, err = LoadNASR2CopySource(f.ctx, tx, collated)
		tx.Rollback(f.ctx)
		if (err == nil) != c.admitted {
			t.Fatalf("%s plan with a %s item: admitted=%t err=%v", c.mode, c.state, err == nil, err)
		}
	}
	// An R2 retirement of the output vetoes its copy until a full read-back after
	// it proved that exact object back in place (0311): a restoration of other
	// bytes, or one older than the retirement, still vetoes.
	for _, c := range []struct {
		name, sha string
		restored  string
		admitted  bool
	}{{"retired", collated.SHA256, "", false}, {"restored", collated.SHA256, "now()+interval '1 second'", true},
		{"other bytes restored", strings.Repeat("c", 64), "now()+interval '1 second'", false},
		{"restored before retiring", collated.SHA256, "now()-interval '1 hour'", false}} {
		tx, err := BeginNASR2CopyTx(f.ctx, f.pool)
		if err != nil {
			t.Fatal(err)
		}
		var id int64
		if err = tx.QueryRow(f.ctx, `INSERT INTO r2_object_retirements(kind,source_id,stream_id,bucket,object_key,size_bytes,sha256,reason,choice,manifest_sha256,policy_sha256)
 VALUES('collated',$1,$2,$3,$4,$5,$6,'r2prune_test','none',repeat('a',64),repeat('b',64)) RETURNING id`,
			collated.SourceID, collated.StreamID, collated.Bucket, collated.ObjectKey, collated.SizeBytes, c.sha).Scan(&id); err != nil {
			tx.Rollback(f.ctx)
			t.Fatal(err)
		}
		if c.restored != "" {
			if _, err = tx.Exec(f.ctx, `INSERT INTO r2_retirement_restorations(retirement_id,etag,version_id,operator,reason,verified_at) VALUES($1,'e','v','op','custody restore',`+c.restored+`)`, id); err != nil {
				tx.Rollback(f.ctx)
				t.Fatal(err)
			}
		}
		_, err = LoadNASR2CopySource(f.ctx, tx, collated)
		tx.Rollback(f.ctx)
		if (err == nil) != c.admitted {
			t.Fatalf("%s: admitted=%t err=%v", c.name, err == nil, err)
		}
	}
	policy, _, _ := Keep28Policy()
	for _, item := range []NASR2CopyItem{collated, legacy, served} {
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
	order := []NASR2CopyItem{collated, legacy}
	if slices.Contains(nasServedCopyVersions, version) {
		order = []NASR2CopyItem{served, collated, legacy}
	}
	for _, item := range order {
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
	// Within a kind, an item that keeps failing leases after a fresh one: the
	// older row (lower id) with two attempts waits behind the newer row.
	retried, fresh := collated, collated
	retried.SourceID, retried.ObjectKey = collated.SourceID+10, "joined/retried/objects/"+raw.SHA256+".mp4"
	retried.RelativePath = "joined/folder/2/joined/2026-09-20/2_2026-09-20_hour_09_090000-090100.mp4"
	retried.StartAt, retried.EndAt = collated.StartAt.Add(time.Hour), collated.EndAt.Add(time.Hour)
	fresh.SourceID, fresh.ObjectKey = collated.SourceID+11, "joined/fresh/objects/"+raw.SHA256+".mp4"
	fresh.RelativePath = "joined/folder/2/joined/2026-09-20/2_2026-09-20_hour_10_100000-100100.mp4"
	fresh.StartAt, fresh.EndAt = collated.StartAt.Add(2*time.Hour), collated.EndAt.Add(2*time.Hour)
	for _, item := range []NASR2CopyItem{retried, fresh} {
		f.bucket.put(item.ObjectKey, body)
		data, _ := json.Marshal(item)
		if _, err = f.pool.Exec(f.ctx, `INSERT INTO recording_collation_outputs(id,collation_hour_id,nas_relative_path,object_key,sha256,size_bytes,start_at,end_at,source_clip_ids,r2_verified_at) VALUES($1,1,$2,$3,$4,$5,$6,$7,ARRAY[901],now())`, item.SourceID, strings.TrimPrefix(item.RelativePath, "joined/"), item.ObjectKey, item.SHA256, item.SizeBytes, item.StartAt, item.EndAt); err != nil {
			t.Fatal(err)
		}
		if _, err = f.pool.Exec(f.ctx, `INSERT INTO nas_r2_copy_items(connection_id,kind,source_id,manifest_sha256,policy_sha256,item) VALUES(13,$1,$2,repeat('a',64),$3,$4)`, item.Kind, item.SourceID, policy, data); err != nil {
			t.Fatal(err)
		}
	}
	if _, err = f.pool.Exec(f.ctx, `UPDATE nas_r2_copy_items SET attempts=2 WHERE kind='collated' AND source_id=$1`, retried.SourceID); err != nil {
		t.Fatal(err)
	}
	for _, want := range []int64{fresh.SourceID, retried.SourceID} {
		if tasks := fastCopyLease(t, f).Tasks; len(tasks) != 1 || tasks[0].Item.SourceID != want {
			t.Fatalf("attempt order: want %d, got %+v", want, tasks)
		}
		if _, err = f.pool.Exec(f.ctx, `UPDATE nas_r2_copy_items SET state='verified',verified_at=now(),lease_token=NULL,lease_expires_at=NULL WHERE kind='collated' AND source_id=$1`, want); err != nil {
			t.Fatal(err)
		}
	}
	// A parked row keeps its unverified state and is never leased; it leases
	// again once reopened.
	var parked int64
	if !slices.Contains(nasServedCopyVersions, version) {
		if err := f.pool.QueryRow(f.ctx, `SELECT nas_copy_defer(ARRAY[(SELECT id FROM nas_r2_copy_items WHERE kind='served')])`).Scan(&parked); err != nil || parked != 1 {
			t.Fatalf("defer: %d %v", parked, err)
		}
		if err := f.pool.QueryRow(f.ctx, `SELECT nas_copy_reopen(ARRAY[(SELECT id FROM nas_r2_copy_items WHERE kind='served')])`).Scan(&parked); err != nil || parked != 1 {
			t.Fatalf("reopen: %d %v", parked, err)
		}
	}
}

func TestNASR2ServedCopyPath(t *testing.T) {
	sha := strings.Repeat("a", 64)
	for key, want := range map[string]string{
		"joined/clock-prestitch-20261127/objects/" + sha + ".mp4":                                "joined/clock-prestitch-20261127/f/M/D/x.mp4",
		"joined/nightly-collation-v2/objects/" + sha + ".mp4":                                    "joined/nightly-collation-v2/f/M/D/x.mp4",
		"experimental/stitching-confident-repairs/20261009/454/" + sha + "/454_x_v799.mp4":       "joined/stitching-confident-repairs/f/M/D/x.mp4",
		"experimental/stitching-confident-repairs/20261013/CLOCK-current-parent/" + sha + ".mp4": "joined/stitching-confident-repairs/f/M/D/x.mp4",
		"experimental/stitching-confident-repairs/CLOCK-current-mixed603/" + sha + ".mp4":        "joined/stitching-confident-repairs/f/M/D/x.mp4",
		"joined/clock-prestitch-20261127/objects/" + strings.Repeat("b", 64) + ".mp4":            "",
		"experimental/Lane/20261009/" + sha + ".mp4":                                             "",
		"managed/1/" + sha + ".mp4":                                                              "",
		"joined/x/other/" + sha + ".mp4":                                                         "",
	} {
		got, ok := NASR2ServedCopyPath(key, sha, "f/M/D/x.mp4")
		if (want != "") != ok || (ok && got != want) {
			t.Errorf("%s: %q %t, want %q", key, got, ok, want)
		}
	}
	if _, ok := NASR2ServedCopyPath("joined/b/objects/"+sha+".mp4", sha, "../x.mp4"); ok {
		t.Error("parent path admitted")
	}
}
