package api

import (
	"context"
	"encoding/json"
	"errors"
	"strings"
	"testing"
	"time"
)

func TestDeliveryCheckExactMapAndDay(t *testing.T) {
	now := time.Now()
	path1 := "folder/August/Tuesday/444_Plaza_2026_August_W3_Tuesday_hour_02_part_01.mp4"
	path2 := "folder/August/Tuesday/444_Plaza_2026_August_W3_Tuesday_hour_02_part_02.mp4"
	f1 := globalDeliveryObject{Key: "joined/k1", Path: path1, SHA256: strings.Repeat("a", 64), SizeBytes: 10, RecordingID: 444}
	f2 := globalDeliveryObject{Key: "joined/k2", Path: path2, SHA256: strings.Repeat("b", 64), SizeBytes: 20, RecordingID: 444}
	reg := &globalDeliveryRegistry{Generation: strings.Repeat("c", 32), Files: map[string]globalDeliveryObject{"one": f1, "two": f2}}
	files := []NASDeliveryFile{{Path: path1, SHA256: f1.SHA256, SizeBytes: 10, NASPaths: []string{"joined/x/1.mp4"}}, {Path: path2, SHA256: f2.SHA256, SizeBytes: 20, NASPaths: []string{"joined/x/2.mp4"}}}
	body := nasDeliveryMapBody{Generation: reg.Generation, Files: files, MapSHA: deliveryCheckMapSHA(reg.Generation, files)}
	code := func(v nasDeliveryCheckCode) *nasDeliveryCheckCode { return &v }
	req := nasDeliveryCheckRequest{Generation: reg.Generation, MapSHA: body.MapSHA, ObservedAt: now, Results: []*nasDeliveryCheckCode{code(0), code(0)}}
	got, days, err := validateDeliveryCheck(reg, body, req, now)
	if err != nil || len(got) != 2 || len(days) != 1 || days[0].LocalDate != "2026-08-18" || len(days[0].Covers) != 2 {
		t.Fatalf("%+v %+v %v", got, days, err)
	}
	for _, missing := range []nasDeliveryCheckCode{nasDeliveryMissing, nasDeliveryUnreadable, nasDeliveryWrongSize} {
		req.Results[1] = code(missing)
		got, days, err = validateDeliveryCheck(reg, body, req, now)
		if err != nil || len(got) != 2 || len(days) != 0 || got[1].Outcome == "present" {
			t.Fatalf("outcome %v %+v %+v %v", missing, got, days, err)
		}
	}
	for _, bad := range []*nasDeliveryCheckCode{nil, code(1), code(-100), code(nasDeliveryUnmapped)} {
		req.Results[1] = bad
		if _, _, err = validateDeliveryCheck(reg, body, req, now); err == nil {
			t.Fatalf("accepted invalid code %v", bad)
		}
	}
	req.Results[1] = code(0)
	req.ObservedAt = now.Add(-3 * time.Hour)
	if _, _, err = validateDeliveryCheck(reg, body, req, now); err == nil {
		t.Fatal("accepted stale check")
	}
	req.ObservedAt = now
	req.MapSHA = strings.Repeat("0", 64)
	if _, _, err = validateDeliveryCheck(reg, body, req, now); err == nil {
		t.Fatal("accepted different map")
	}
	if _, ok := deliveryCheckDate("f/February/Sunday/p_2026_February_W5_Sunday_hour_01.mp4"); ok {
		t.Fatal("invented invalid day")
	}
	if _, err := mergeDeliveryCheckCovers([]nasCleanupDayCover{{"joined/a", 1}}, []nasCleanupDayCover{{"joined/a", 2}}); !errors.Is(err, errCleanupDayServeCheck) {
		t.Fatalf("size conflict %v", err)
	}
}

func TestDeliveryCheckBest14Guard(t *testing.T) {
	pool, exec, _ := dayFixture(t)
	ctx := context.Background()
	dayGSSRoster(t, exec, 1)
	var day string
	if err := pool.QueryRow(ctx, `SELECT local_date::text FROM nas_cleanup_best14_days WHERE load_id=nas_cleanup_best14_current() AND stream_id=3 ORDER BY local_date LIMIT 1`).Scan(&day); err != nil {
		t.Fatal(err)
	}
	unit := nasCleanupDayUnit{StreamID: 3, LocalDate: day}
	if _, err := cleanupDayServeCheck(ctx, pool, unit); !errors.Is(err, errCleanupDayServeCheck) {
		t.Fatalf("missing proof: %v", err)
	}
	exec(`INSERT INTO nas_delivery_check_results(result_sha256,generation,map_sha256,issues,checked_files,checked_bytes)
 SELECT repeat('1',64),generation,repeat('2',64),'[]'::jsonb,1,123 FROM gss_public_generation_pin;
 INSERT INTO nas_delivery_checks(result_sha256,observed_at,client_version)
 VALUES(repeat('1',64),now()-interval '3 hours','r2-copy-v8-serve-check')`)
	covers := []nasCleanupDayCover{{"joined/physical/file.mp4", 123}}
	body, _ := json.Marshal(covers)
	exec(`INSERT INTO nas_delivery_check_days(result_sha256,recording_id,local_date,covers)
 VALUES(repeat('1',64),30,$1::date,$2::jsonb)`, day, string(body))
	if _, err := cleanupDayServeCheck(ctx, pool, unit); !errors.Is(err, errCleanupDayServeCheck) {
		t.Fatalf("stale proof: %v", err)
	}
	exec(`INSERT INTO nas_delivery_checks(result_sha256,observed_at,client_version)
 VALUES(repeat('1',64),now(),'r2-copy-v8-serve-check')`)
	got, err := cleanupDayServeCheck(ctx, pool, unit)
	if err != nil || len(got) != 1 || got[0] != covers[0] {
		t.Fatalf("fresh proof %+v %v", got, err)
	}
	// A later check missing this day supersedes the old present observation.
	exec(`INSERT INTO nas_delivery_check_results(result_sha256,generation,map_sha256,issues,checked_files,checked_bytes)
 SELECT repeat('3',64),generation,repeat('2',64),'[]'::jsonb,1,123 FROM gss_public_generation_pin;
 INSERT INTO nas_delivery_checks(result_sha256,observed_at,client_version)
 VALUES(repeat('3',64),now(),'r2-copy-v8-serve-check')`)
	if _, err := cleanupDayServeCheck(ctx, pool, unit); !errors.Is(err, errCleanupDayServeCheck) {
		t.Fatalf("new missing proof: %v", err)
	}
	if _, err = pool.Exec(ctx, `UPDATE nas_delivery_check_days SET covers='[{}]'::jsonb`); err == nil {
		t.Fatal("mutated check evidence")
	}
}

// Existing swap tests exercise the original hold/cover gates after a valid
// independent physical check of the served day.
func daySwapPhysicalCheck(t *testing.T, exec func(string, ...any), recording int64, day, path string, size int64) {
	t.Helper()
	covers, _ := json.Marshal([]nasCleanupDayCover{{RelativePath: path, SizeBytes: size}})
	exec(`INSERT INTO nas_delivery_check_results(result_sha256,generation,map_sha256,issues,checked_files,checked_bytes)
 SELECT repeat('f',64),generation,repeat('e',64),'[]'::jsonb,1,123 FROM gss_public_generation_pin;
 INSERT INTO nas_delivery_checks(result_sha256,observed_at,client_version)
 VALUES(repeat('f',64),now(),'r2-copy-v8-serve-check')`)
	exec(`INSERT INTO nas_delivery_check_days(result_sha256,recording_id,local_date,covers)
 VALUES(repeat('f',64),$1,$2::date,$3::jsonb)`, recording, day, string(covers))
}

func TestExactServedPartialRecovery(t *testing.T) {
	pool, exec, _ := dayFixture(t)
	ctx := context.Background()
	exec(`UPDATE connections SET client_version='r2-copy-v8-serve-check',nas_storage_client_version='r2-copy-v8-serve-check',last_seen_at=now(),nas_storage_budget_at=now(),nas_storage_free_bytes=3000000000000,nas_storage_total_bytes=7000000000000 WHERE id=13`)
	item := NASR2CopyItem{Kind: NASR2CopyServed, SourceID: 2716, RecordingID: 30, StreamID: 3, Bucket: "fixture", ObjectKey: "experimental/test/object.mp4", RelativePath: "joined/test/object.mp4", SizeBytes: 921844954, SHA256: strings.Repeat("a", 64), StartAt: dayAt("2026-09-25", "100000"), EndAt: dayAt("2026-09-25", "100100")}
	raw, _ := json.Marshal(item)
	exec(`INSERT INTO nas_r2_copy_items(id,connection_id,kind,source_id,manifest_sha256,policy_sha256,item,state,blocked_reason,last_error)
 OVERRIDING SYSTEM VALUE VALUES(510411,13,'served',2716,repeat('a',64),repeat('b',64),$1::jsonb,'blocked','partial_conflict','partial_conflict')`, string(raw))
	var n int
	query := `SELECT nas_r2_copy_recover_served_partials($1,repeat('d',64),repeat('1',64),$2)`
	if err := pool.QueryRow(ctx, query, []int64{510411}, false).Scan(&n); err == nil {
		t.Fatal("admitted without actual missing report")
	}
	f := nasDeliveryCheckedFile{Path: "f", Key: item.ObjectKey, SHA256: item.SHA256, SizeBytes: item.SizeBytes, Outcome: "missing"}
	files, _ := json.Marshal([]nasDeliveryCheckedFile{f})
	exec(`INSERT INTO nas_delivery_check_results(result_sha256,generation,map_sha256,issues,checked_files,checked_bytes)
 SELECT repeat('1',64),generation,repeat('2',64),$1::jsonb,1,921844954 FROM gss_public_generation_pin`, string(files))
	exec(`INSERT INTO nas_delivery_checks(result_sha256,observed_at,client_version)
 VALUES(repeat('1',64),now(),'r2-copy-v8-serve-check')`)
	if err := pool.QueryRow(ctx, query, []int64{510411, 510412}, false).Scan(&n); err == nil {
		t.Fatal("admitted unreviewed ID")
	}
	if err := pool.QueryRow(ctx, query, []int64{510411}, false).Scan(&n); err != nil || n != 1 {
		t.Fatalf("dry run %d %v", n, err)
	}
	var state string
	if err := pool.QueryRow(ctx, `SELECT state FROM nas_r2_copy_items WHERE id=510411`).Scan(&state); err != nil || state != "blocked" {
		t.Fatalf("dry run changed %s %v", state, err)
	}
	if _, err := pool.Exec(ctx, `UPDATE nas_r2_copy_items SET state='pending',blocked_reason='' WHERE id=510411`); err == nil {
		t.Fatal("generic requeue bypassed latch")
	}
	if err := pool.QueryRow(ctx, query, []int64{510411}, true).Scan(&n); err != nil || n != 1 {
		t.Fatalf("apply %d %v", n, err)
	}
	var flag bool
	if err := pool.QueryRow(ctx, `SELECT state,partial_recovery FROM nas_r2_copy_items WHERE id=510411`).Scan(&state, &flag); err != nil || state != "pending" || !flag {
		t.Fatalf("requeue %s %t %v", state, flag, err)
	}
	if err := pool.QueryRow(ctx, query, []int64{510411}, true).Scan(&n); err == nil {
		t.Fatal("second run admitted")
	}
}
