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

func seedKEV3Custody(t *testing.T, exec func(string, ...any), objectKey string, sizeBytes int64, etag string) {
	t.Helper()
	rsum := sha256.Sum256([]byte("receipt:" + objectKey))
	rsha := hex.EncodeToString(rsum[:])
	msum := sha256.Sum256([]byte(fmt.Sprintf("%s\t%d\t%s\n", objectKey, sizeBytes, etag)))
	msha := hex.EncodeToString(msum[:])
	exec(`ALTER TABLE ke_v3_receipts DISABLE TRIGGER ALL; ALTER TABLE ke_v3_custody DISABLE TRIGGER ALL`)
	exec(`WITH r AS (
 INSERT INTO ke_v3_receipts(bucket,endpoint_sha256,volume_uuid,mount,fs_type,ke_manifest_sha256,manifest_sha256,walk_sha256,walker_sha256,receipt_sha256,keys,bytes,members_sha256,verified_at,stat_receipt_sha256,stat_walk_sha256,stat_verified_at,waivers,waivers_sha256,proof_kind)
 VALUES('stoarama',repeat('1',64),'1AB69FCC-F409-3CC0-9215-B7AC35609F21','/Volumes/V3','hfs',repeat('2',64),repeat('3',64),repeat('4',64),repeat('5',64),$1,1,$2,$3,now(),repeat('9',64),repeat('8',64),now(),0,encode(sha256(convert_to('','UTF8')),'hex'),'md5')
 RETURNING id
)
INSERT INTO ke_v3_custody(receipt_id,object_key,size_bytes,etag,v3_path_nfd,stream_id,first_day,last_day)
SELECT r.id,$4,$2,$5,convert_to($4,'UTF8'),78,date '2026-10-10',date '2026-10-10' FROM r`,
		rsha, sizeBytes, msha, objectKey, etag)
	exec(`ALTER TABLE ke_v3_receipts ENABLE TRIGGER ALL; ALTER TABLE ke_v3_custody ENABLE TRIGGER ALL`)
}

func TestNASCleanupDayKEV3CustodyStitchedAndRaw(t *testing.T) {
	fx := dayKEReady(t)
	ctx := context.Background()

	// Seed clip 701 (covered by stitched survivor 901) and clip 702 (covered directly by raw V3 custody).
	body1 := []byte("stitched-output-on-v3-only")
	sum1 := md5.Sum(body1)
	etag1 := hex.EncodeToString(sum1[:])
	outKey1 := "joined/nightly-collation-v2/objects/" + strings.Repeat("1", 64) + ".mp4"

	rawBody2 := []byte("raw-clip-on-v3-only-bytes")
	sum2 := md5.Sum(rawBody2)
	etag2 := hex.EncodeToString(sum2[:])
	rawKey2 := "managed/acct-47/" + fx.dir + "/" + dayKESeoul(dayDate(fx.day), "080100")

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

	// Load stitched survivor for clip 701 (NOT in fx.bucket — simulates already retired off R2).
	fx.exec(`INSERT INTO nas_cleanup_ke_survivor_loads(id,survivors_sha256,outputs,clips,covers) VALUES(1,repeat('c',64),1,1,1)`)
	fx.exec(`INSERT INTO nas_cleanup_ke_survivors(load_id,output_id,object_key,size_bytes,sha256,etag,clip_id,source)
 VALUES(1,901,$1,$2,repeat('d',64),$3,701,'ke-cover')`, outKey1, int64(len(body1)), etag1)

	// Without V3 custody, both clips are held (701 misses on R2, 702 uncovered).
	held, unanswered, err := cleanupDayKEHeld(ctx, fx.pool, fx.store, []int64{701, 702}, cleanupDayKEProof{Phase: "admission", LocalDate: fx.day})
	if err != nil {
		t.Fatalf("unexpected err: %v", err)
	}
	if unanswered || len(held) != 2 {
		t.Fatalf("expected both clips held without V3 custody, got held=%v unanswered=%v", held, unanswered)
	}

	// Seed Durham V3 custody for BOTH outKey1 (stitched) and rawKey2 (raw).
	seedKEV3Custody(t, fx.exec, outKey1, int64(len(body1)), etag1)
	seedKEV3Custody(t, fx.exec, rawKey2, int64(len(rawBody2)), etag2)

	// Ordinary outside-window check (StitchedOnly=false) with store=nil must now PASS both clips via V3 custody!
	held, unanswered, err = cleanupDayKEHeld(ctx, fx.pool, nil, []int64{701, 702}, cleanupDayKEProof{Phase: "admission", LocalDate: fx.day})
	if err != nil {
		t.Fatalf("unexpected err with V3 custody: %v", err)
	}
	if unanswered || len(held) != 0 {
		t.Fatalf("expected 0 held clips with V3 custody, got held=%v unanswered=%v", held, unanswered)
	}

	// Verify receipts recorded v3_stitched (clip 701) and v3_raw (clip 702) with non-null custody_id.
	var k1, k2 string
	var cid1, cid2 int64
	if err := fx.pool.QueryRow(ctx, `SELECT evidence_kind, custody_id FROM nas_cleanup_ke_receipts WHERE clip_id=701 AND custody_id IS NOT NULL ORDER BY id DESC LIMIT 1`).Scan(&k1, &cid1); err != nil {
		t.Fatalf("missing v3_stitched receipt: %v", err)
	}
	if err := fx.pool.QueryRow(ctx, `SELECT evidence_kind, custody_id FROM nas_cleanup_ke_receipts WHERE clip_id=702 AND custody_id IS NOT NULL ORDER BY id DESC LIMIT 1`).Scan(&k2, &cid2); err != nil {
		t.Fatalf("missing v3_raw receipt: %v", err)
	}
	if k1 != "v3_stitched" || cid1 <= 0 || k2 != "v3_raw" || cid2 <= 0 {
		t.Fatalf("unexpected receipts: (%s,%d) (%s,%d)", k1, cid1, k2, cid2)
	}

	// Swap check (StitchedOnly=true) MUST accept 701 (v3_stitched) and REFUSE 702 (raw V3 custody never widens swaps).
	held, unanswered, err = cleanupDayKEHeld(ctx, fx.pool, nil, []int64{701, 702}, cleanupDayKEProof{Phase: "admission", StitchedOnly: true, LocalDate: fx.day})
	if err != nil {
		t.Fatalf("unexpected err on swap check: %v", err)
	}
	if unanswered || len(held) != 1 || held[0] != 702 {
		t.Fatalf("expected only raw clip 702 held on StitchedOnly swap, got held=%v unanswered=%v", held, unanswered)
	}

	// Trigger guard must reject a tampered v3_raw receipt with wrong expected_size.
	if _, err := fx.pool.Exec(ctx, `INSERT INTO nas_cleanup_ke_receipts(phase,output_id,object_key,clip_id,expected_size,expected_etag,head_status,head_size,head_etag,verdict,evidence_kind,custody_id)
 VALUES('admission',0,$1,702,$2,$3,0,0,'','present','v3_raw',$4)`,
		rawKey2, int64(len(rawBody2))+1, etag2, cid2); err == nil {
		t.Fatalf("expected trigger to reject tampered v3_raw expected_size")
	}
}
