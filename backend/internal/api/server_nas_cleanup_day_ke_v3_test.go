package api

import (
	"context"
	"crypto/md5"
	"crypto/sha256"
	"encoding/hex"
	"fmt"
	"strings"
	"testing"
)

func seedKEV3Custody(t *testing.T, exec func(string, ...any), objectKey string, sizeBytes int64, etag string, retired bool) {
	t.Helper()
	rsum := sha256.Sum256([]byte("receipt:" + objectKey))
	rsha := hex.EncodeToString(rsum[:])
	msum := sha256.Sum256([]byte(fmt.Sprintf("%s\t%d\t%s\n", objectKey, sizeBytes, etag)))
	msha := hex.EncodeToString(msum[:])
	exec(`ALTER TABLE ke_v3_receipts DISABLE TRIGGER ALL; ALTER TABLE ke_v3_custody DISABLE TRIGGER ALL; ALTER TABLE ke_v3_retire_attempts DISABLE TRIGGER ALL`)
	exec(`WITH r AS (
 INSERT INTO ke_v3_receipts(bucket,endpoint_sha256,volume_uuid,mount,fs_type,ke_manifest_sha256,manifest_sha256,walk_sha256,walker_sha256,receipt_sha256,keys,bytes,members_sha256,verified_at,stat_receipt_sha256,stat_walk_sha256,stat_verified_at,waivers,waivers_sha256,proof_kind)
 VALUES('stoarama',repeat('1',64),'1AB69FCC-F409-3CC0-9215-B7AC35609F21','/Volumes/V3','hfs',repeat('2',64),repeat('3',64),repeat('4',64),repeat('5',64),$1,1,$2,$3,now(),repeat('9',64),repeat('8',64),now(),0,encode(sha256(convert_to('','UTF8')),'hex'),'md5')
 RETURNING id
)
INSERT INTO ke_v3_custody(receipt_id,object_key,size_bytes,etag,v3_path_nfd,stream_id,first_day,last_day)
SELECT r.id,$4,$2,$5,convert_to($4,'UTF8'),78,date '2026-10-10',date '2026-10-10' FROM r`,
		rsha, sizeBytes, msha, objectKey, etag)
	if retired {
		exec(`INSERT INTO ke_v3_retire_attempts(custody_id,run_id,list_sha256,gate_receipt_sha256)
 SELECT id,$1,repeat('7',64),repeat('8',64) FROM ke_v3_custody WHERE object_key=$2`,
			"run-retire-"+rsha[:12], objectKey)
	}
	exec(`ALTER TABLE ke_v3_receipts ENABLE TRIGGER ALL; ALTER TABLE ke_v3_custody ENABLE TRIGGER ALL; ALTER TABLE ke_v3_retire_attempts ENABLE TRIGGER ALL`)
}

func seedCollationOutput(t *testing.T, exec func(string, ...any), hourID, outID int64, deliveryHour int, objectKey string, sizeBytes int64, shaHex string, clipID int64) {
	t.Helper()
	exec(`INSERT INTO recording_collation_hours(id,hour_id,batch_id,generation,recording_id,local_date,delivery_hour,status,manifest_object_key,manifest_sha256,manifest,source_clip_count,included_clip_count,excluded_clip_count,join_count,split_count)
 VALUES($1,$2,'nightly-collation-v2',2,31,date '2026-10-10',$3,'collated',$4,repeat('f',64),'{}'::jsonb,1,1,0,0,0)`,
		hourID,
		fmt.Sprintf("nightly-collation-v2__recording-31__date-2026-10-10__hour-%02d__generation-2", deliveryHour),
		deliveryHour,
		fmt.Sprintf("joined/nightly-collation-v2/manifests/h-%d.json", hourID),
	)
	exec(`INSERT INTO recording_collation_outputs(id,collation_hour_id,part,parts,object_key,nas_relative_path,size_bytes,sha256,start_at,end_at,source_clip_ids,r2_verified_at)
 VALUES($1,$2,1,1,$3,$4,$5,$6,'2026-10-10T08:00:00+09:00','2026-10-10T09:00:00+09:00',ARRAY[$7::bigint],now())`,
		outID, hourID, objectKey, fmt.Sprintf("ke/2026-10-10/out-%d.mp4", outID), sizeBytes, shaHex, clipID)
}

func TestNASCleanupDayKEV3CustodyStitchedAndRaw(t *testing.T) {
	fx := dayKEReady(t)
	ctx := context.Background()

	// Clip 701: stitched survivor 901 with exact ETag, ALREADY RETIRED off R2 (ke_v3_key_left_r2 = true).
	body1 := []byte("stitched-output-on-v3-only")
	sum1 := md5.Sum(body1)
	etag1 := hex.EncodeToString(sum1[:])
	sha1 := strings.Repeat("d", 64)
	outKey1 := "joined/nightly-collation-v2/objects/" + sha1 + ".mp4"

	// Clip 702: direct raw clip in V3 custody (no stitched cover).
	rawBody2 := []byte("raw-clip-on-v3-only-bytes")
	sum2 := md5.Sum(rawBody2)
	etag2 := hex.EncodeToString(sum2[:])
	rawKey2 := "managed/acct-47/" + fx.dir + "/" + dayKESeoul(dayDate(fx.day), "080100")

	// Clip 703: stitched survivor 903 with BLANK expected ETag (like load_id=3 multipart outputs).
	body3 := []byte("stitched-output-blank-etag-v3")
	sum3 := md5.Sum(body3)
	etag3 := hex.EncodeToString(sum3[:])
	sha3 := strings.Repeat("e", 64)
	outKey3 := "joined/nightly-collation-v2/objects/" + sha3 + ".mp4"

	rawKey1 := "managed/acct-47/" + fx.dir + "/" + dayKESeoul(dayDate(fx.day), "080000")
	fx.exec(`INSERT INTO recording_clips(id,recording_id,storage_destination_id,endpoint,bucket,object_key,display_path,size_bytes,etag,sha256,clip_start_at,clip_end_at,duration_ms,fire_at)
 VALUES(701,31,1,'https://r2.example.test','stoarama',$1,$2,1234,repeat('a',32),repeat('a',64),$3,$4,60000,$3)`,
		rawKey1, fx.dir+"/"+dayKESeoul(dayDate(fx.day), "080000"),
		"2026-10-10T08:00:00+09:00", "2026-10-10T08:01:00+09:00")
	fx.exec(`INSERT INTO nas_inventory_files(connection_id,recording_id,clip_id,relative_path,size_bytes,sha256,state,verified_at,client_updated_at)
 VALUES(13,31,701,$1,1234,repeat('a',64),'present',now(),now())`,
		fx.dir+"/"+dayKESeoul(dayDate(fx.day), "080000"))

	fx.exec(`INSERT INTO recording_clips(id,recording_id,storage_destination_id,endpoint,bucket,object_key,display_path,size_bytes,etag,sha256,clip_start_at,clip_end_at,duration_ms,fire_at)
 VALUES(702,31,1,'https://r2.example.test','stoarama',$1,$2,$3,$4,repeat('b',64),$5,$6,60000,$5)`,
		rawKey2, fx.dir+"/"+dayKESeoul(dayDate(fx.day), "080100"), int64(len(rawBody2)), etag2,
		"2026-10-10T08:01:00+09:00", "2026-10-10T08:02:00+09:00")
	fx.exec(`INSERT INTO nas_inventory_files(connection_id,recording_id,clip_id,relative_path,size_bytes,sha256,state,verified_at,client_updated_at)
 VALUES(13,31,702,$1,$2,repeat('b',64),'present',now(),now())`,
		fx.dir+"/"+dayKESeoul(dayDate(fx.day), "080100"), int64(len(rawBody2)))

	rawKey3 := "managed/acct-47/" + fx.dir + "/" + dayKESeoul(dayDate(fx.day), "080200")
	fx.exec(`INSERT INTO recording_clips(id,recording_id,storage_destination_id,endpoint,bucket,object_key,display_path,size_bytes,etag,sha256,clip_start_at,clip_end_at,duration_ms,fire_at)
 VALUES(703,31,1,'https://r2.example.test','stoarama',$1,$2,1235,repeat('c',32),repeat('c',64),$3,$4,60000,$3)`,
		rawKey3, fx.dir+"/"+dayKESeoul(dayDate(fx.day), "080200"),
		"2026-10-10T08:02:00+09:00", "2026-10-10T08:03:00+09:00")
	fx.exec(`INSERT INTO nas_inventory_files(connection_id,recording_id,clip_id,relative_path,size_bytes,sha256,state,verified_at,client_updated_at)
 VALUES(13,31,703,$1,1235,repeat('c',64),'present',now(),now())`,
		fx.dir+"/"+dayKESeoul(dayDate(fx.day), "080200"))

	// Seed unique recording_collation_outputs lineage for 901 and 903.
	seedCollationOutput(t, fx.exec, 801, 901, 1, outKey1, int64(len(body1)), sha1, 701)
	seedCollationOutput(t, fx.exec, 803, 903, 2, outKey3, int64(len(body3)), sha3, 703)

	// Load stitched survivors for 701 (exact etag) and 703 (blank etag), NOT in fx.bucket.
	fx.exec(`INSERT INTO nas_cleanup_ke_survivor_loads(id,survivors_sha256,outputs,clips,covers) VALUES(1,repeat('c',64),2,2,2)`)
	fx.exec(`INSERT INTO nas_cleanup_ke_survivors(load_id,output_id,object_key,size_bytes,sha256,etag,clip_id,source)
 VALUES(1,901,$1,$2,$3,$4,701,'ke-cover'),(1,903,$5,$6,$7,'',703,'ke-cover')`,
		outKey1, int64(len(body1)), sha1, etag1, outKey3, int64(len(body3)), sha3)

	// Without V3 custody, all three clips are held.
	held, unanswered, err := cleanupDayKEHeld(ctx, fx.pool, fx.store, []int64{701, 702, 703}, cleanupDayKEProof{Phase: "admission", LocalDate: fx.day})
	if err != nil {
		t.Fatalf("unexpected err: %v", err)
	}
	if unanswered || len(held) != 3 {
		t.Fatalf("expected all 3 clips held without V3 custody, got held=%v unanswered=%v", held, unanswered)
	}

	// Seed Durham V3 custody: mark outKey1 as already retired off R2 (ke_v3_key_left_r2 = true).
	seedKEV3Custody(t, fx.exec, outKey1, int64(len(body1)), etag1, true)
	seedKEV3Custody(t, fx.exec, rawKey2, int64(len(rawBody2)), etag2, false)
	seedKEV3Custody(t, fx.exec, outKey3, int64(len(body3)), etag3, true)

	// Ordinary outside-window check (StitchedOnly=false) with store=nil must PASS all 3 clips!
	held, unanswered, err = cleanupDayKEHeld(ctx, fx.pool, nil, []int64{701, 702, 703}, cleanupDayKEProof{Phase: "admission", LocalDate: fx.day})
	if err != nil {
		t.Fatalf("unexpected err with V3 custody: %v", err)
	}
	if unanswered || len(held) != 0 {
		t.Fatalf("expected 0 held clips with V3 custody, got held=%v unanswered=%v", held, unanswered)
	}

	// Verify receipts recorded v3_stitched (701, 703) and v3_raw (702) with non-null custody_id.
	var k1, k2, k3 string
	var cid1, cid2, cid3 int64
	if err := fx.pool.QueryRow(ctx, `SELECT evidence_kind, custody_id FROM nas_cleanup_ke_receipts WHERE clip_id=701 AND custody_id IS NOT NULL ORDER BY id DESC LIMIT 1`).Scan(&k1, &cid1); err != nil {
		t.Fatalf("missing v3_stitched receipt for 701: %v", err)
	}
	if err := fx.pool.QueryRow(ctx, `SELECT evidence_kind, custody_id FROM nas_cleanup_ke_receipts WHERE clip_id=702 AND custody_id IS NOT NULL ORDER BY id DESC LIMIT 1`).Scan(&k2, &cid2); err != nil {
		t.Fatalf("missing v3_raw receipt for 702: %v", err)
	}
	if err := fx.pool.QueryRow(ctx, `SELECT evidence_kind, custody_id FROM nas_cleanup_ke_receipts WHERE clip_id=703 AND custody_id IS NOT NULL ORDER BY id DESC LIMIT 1`).Scan(&k3, &cid3); err != nil {
		t.Fatalf("missing v3_stitched receipt for 703: %v", err)
	}
	if k1 != "v3_stitched" || cid1 <= 0 || k2 != "v3_raw" || cid2 <= 0 || k3 != "v3_stitched" || cid3 <= 0 {
		t.Fatalf("unexpected receipts: (%s,%d) (%s,%d) (%s,%d)", k1, cid1, k2, cid2, k3, cid3)
	}

	// Swap check (StitchedOnly=true) MUST accept 701 (exact-ETag v3_stitched) and REFUSE 702 (raw) AND 703 (blank-ETag)!
	held, unanswered, err = cleanupDayKEHeld(ctx, fx.pool, nil, []int64{701, 702, 703}, cleanupDayKEProof{Phase: "admission", StitchedOnly: true, LocalDate: fx.day})
	if err != nil {
		t.Fatalf("unexpected err on swap check: %v", err)
	}
	if unanswered || len(held) != 2 || held[0] != 702 || held[1] != 703 {
		t.Fatalf("expected clips [702 703] held on StitchedOnly swap, got held=%v unanswered=%v", held, unanswered)
	}

	// Neither v3_stitched nor v3_raw receipts may add a ke_receipt refusal in ke_v3_nas_reasons_unbounded.
	// Note: the pre-V3 call above wrote legacy 'stitched' missing receipts for outKey1/outKey3; verify
	// that every returned ke_receipt source_id is a legacy receipt, never a v3_stitched or v3_raw receipt.
	var v3ReceiptRefusals int
	if err := fx.pool.QueryRow(ctx, `SELECT count(*) FROM ke_v3_nas_reasons_unbounded(ARRAY[$1,$2,$3]) u
 JOIN nas_cleanup_ke_receipts r ON r.id = u.source_id
 WHERE u.reason='ke_receipt' AND r.evidence_kind IN ('v3_stitched','v3_raw')`,
		outKey1, rawKey2, outKey3).Scan(&v3ReceiptRefusals); err != nil {
		t.Fatalf("ke_v3_nas_reasons_unbounded failed: %v", err)
	}
	if v3ReceiptRefusals != 0 {
		t.Fatalf("expected 0 ke_receipt refusals for V3 receipts, got %d", v3ReceiptRefusals)
	}

	// SQL trigger must reject wrong-clip v3_raw receipt (clip 701 using clip 702's custody).
	if _, err := fx.pool.Exec(ctx, `INSERT INTO nas_cleanup_ke_receipts(phase,output_id,object_key,clip_id,expected_size,expected_etag,head_status,head_size,head_etag,verdict,evidence_kind,custody_id)
 VALUES('admission',0,$1,701,$2,$3,0,0,'','present','v3_raw',$4)`,
		rawKey2, int64(len(rawBody2)), etag2, cid2); err == nil {
		t.Fatalf("expected trigger to reject wrong-clip v3_raw receipt")
	}

	// SQL trigger must reject tampered expected_size.
	if _, err := fx.pool.Exec(ctx, `INSERT INTO nas_cleanup_ke_receipts(phase,output_id,object_key,clip_id,expected_size,expected_etag,head_status,head_size,head_etag,verdict,evidence_kind,custody_id)
 VALUES('admission',0,$1,702,$2,$3,0,0,'','present','v3_raw',$4)`,
		rawKey2, int64(len(rawBody2))+1, etag2, cid2); err == nil {
		t.Fatalf("expected trigger to reject tampered v3_raw expected_size")
	}

	// Incomplete multi-output cover: clip 704 has outputs 904 (in V3 custody) and 905 (NOT in V3 custody).
	rawKey4 := "managed/acct-47/" + fx.dir + "/" + dayKESeoul(dayDate(fx.day), "080300")
	fx.exec(`INSERT INTO recording_clips(id,recording_id,storage_destination_id,endpoint,bucket,object_key,display_path,size_bytes,etag,sha256,clip_start_at,clip_end_at,duration_ms,fire_at)
 VALUES(704,31,1,'https://r2.example.test','stoarama',$1,$2,1236,repeat('1',32),repeat('1',64),$3,$4,60000,$3)`,
		rawKey4, fx.dir+"/"+dayKESeoul(dayDate(fx.day), "080300"),
		"2026-10-10T08:03:00+09:00", "2026-10-10T08:04:00+09:00")
	fx.exec(`INSERT INTO nas_inventory_files(connection_id,recording_id,clip_id,relative_path,size_bytes,sha256,state,verified_at,client_updated_at)
 VALUES(13,31,704,$1,1236,repeat('1',64),'present',now(),now())`,
		fx.dir+"/"+dayKESeoul(dayDate(fx.day), "080300"))
	b4 := []byte("multi-out-present-on-v3")
	s4 := md5.Sum(b4)
	e4 := hex.EncodeToString(s4[:])
	sha4 := strings.Repeat("4", 64)
	k4 := "joined/nightly-collation-v2/objects/" + sha4 + ".mp4"
	b5 := []byte("multi-out-missing-from-v3")
	s5 := md5.Sum(b5)
	e5 := hex.EncodeToString(s5[:])
	sha5 := strings.Repeat("5", 64)
	k5 := "joined/nightly-collation-v2/objects/" + sha5 + ".mp4"
	seedCollationOutput(t, fx.exec, 804, 904, 3, k4, int64(len(b4)), sha4, 704)
	seedCollationOutput(t, fx.exec, 805, 905, 4, k5, int64(len(b5)), sha5, 704)
	fx.exec(`INSERT INTO nas_cleanup_ke_survivor_loads(id,survivors_sha256,outputs,clips,covers) VALUES(2,repeat('2',64),2,2,3)`)
	// Insert survivor load BEFORE k4 leaves R2 (real-world order), including clip 702 linked to output 904 (not in 904's source_clip_ids!).
	fx.exec(`INSERT INTO nas_cleanup_ke_survivors(load_id,output_id,object_key,size_bytes,sha256,etag,clip_id,source)
 VALUES(2,904,$1,$2,$3,$4,704,'ke-cover'),(2,905,$5,$6,$7,$8,704,'ke-cover'),(2,904,$1,$2,$3,$4,702,'ke-cover')`,
		k4, int64(len(b4)), sha4, e4, k5, int64(len(b5)), sha5, e5)
	seedKEV3Custody(t, fx.exec, k4, int64(len(b4)), e4, true)
	var cid4 int64
	if err := fx.pool.QueryRow(ctx, `SELECT id FROM ke_v3_custody WHERE object_key=$1`, k4).Scan(&cid4); err != nil {
		t.Fatalf("missing custody for k4: %v", err)
	}

	held, unanswered, err = cleanupDayKEHeld(ctx, fx.pool, nil, []int64{704}, cleanupDayKEProof{Phase: "admission", LocalDate: fx.day})
	if err != nil {
		t.Fatalf("unexpected err on incomplete multi-output: %v", err)
	}
	if unanswered || len(held) != 1 || held[0] != 704 {
		t.Fatalf("expected incomplete multi-output clip 704 held, got held=%v unanswered=%v", held, unanswered)
	}

	// SQL trigger must reject v3_stitched receipt when clip 702 is absent from output 904's source_clip_ids.
	if _, err := fx.pool.Exec(ctx, `INSERT INTO nas_cleanup_ke_receipts(phase,output_id,object_key,clip_id,expected_size,expected_etag,head_status,head_size,head_etag,verdict,evidence_kind,custody_id)
 VALUES('admission',904,$1,702,$2,$3,0,0,'','present','v3_stitched',$4)`,
		k4, int64(len(b4)), e4, cid4); err == nil {
		t.Fatalf("expected trigger to reject v3_stitched receipt for clip absent from source_clip_ids")
	}
}
