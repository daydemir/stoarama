package main

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"strings"
	"testing"

	"github.com/daydemir/stoarama/backend/internal/db"
	"github.com/jackc/pgx/v5"
)

func historyFixtureRequest(t *testing.T) (recordingHistoryRequest, string, []byte) {
	t.Helper()
	req := recordingHistoryRequest{330, 186, 404, 195, historyReviewSHA, "owner-approved fixture"}
	raw, err := json.Marshal(req)
	if err != nil {
		t.Fatal(err)
	}
	hash := sha256.Sum256(raw)
	digest := hex.EncodeToString(hash[:])
	got, err := decodeRecordingHistoryRequest(raw, digest)
	if err != nil || got != req {
		t.Fatalf("decode %v %v", got, err)
	}
	return req, digest, raw
}
func TestRecordingHistoryExactRequest(t *testing.T) {
	_, digest, raw := historyFixtureRequest(t)
	for _, candidate := range []string{strings.Replace(string(raw), "\"canonical_stream_id\":195", "\"canonical_stream_id\":186", 1),
		strings.Replace(string(raw), "\"source_recording_id\":330", "\"source_recording_id\":404", 1), string(raw) + "{}"} {
		hash := sha256.Sum256([]byte(candidate))
		if _, err := decodeRecordingHistoryRequest([]byte(candidate), hex.EncodeToString(hash[:])); err == nil {
			t.Fatal("accepted changed or ambiguous history request")
		}
	}
	if _, err := decodeRecordingHistoryRequest(raw, strings.Repeat("0", 64)); err == nil {
		t.Fatal("accepted unbound request")
	}
	if _, err := decodeRecordingHistoryRequest(raw, digest); err != nil {
		t.Fatal(err)
	}
}
func TestRecordingHistoryAppendOnlyAndRetentionUnchanged(t *testing.T) {
	ctx := context.Background()
	pool := joinedPurgeTestPool(t, "recording_history")
	if err := db.MigrateUp(ctx, pool, joinedPurgeMigrationsDir()); err != nil {
		t.Fatal(err)
	}
	exec := func(sql string, args ...any) {
		t.Helper()
		if _, err := pool.Exec(ctx, sql, args...); err != nil {
			t.Fatal(err)
		}
	}
	exec(`INSERT INTO accounts(id,email) VALUES(47,'history@test.invalid');
 INSERT INTO streams(id,provider,external_id,name,slug,source_url,recording_state,local_timezone,capture_type,source_family,execution_class,capture_family,expected_fps)
 VALUES(186,'test','186','Seoul old','old','https://test.invalid','off','Asia/Seoul','hls','video_manifest','video_live','continuous_video',30),
       (195,'test','195','Seoul canonical','can','https://test.invalid','off','Asia/Seoul','hls','video_manifest','video_live','continuous_video',30);
 INSERT INTO storage_destinations(id,account_id,name,endpoint,region,bucket,access_key_id,secret_access_key_enc)
 VALUES(1,47,'fixture','https://test.invalid','auto','stoarama','fixture',decode('00','hex'));
 INSERT INTO recordings(id,account_id,storage_destination_id,name,stream_url,cron_expr,cron_timezone,status,stream_id,paused_at)
 VALUES(330,47,1,'old','https://test.invalid','* * * * *','Asia/Seoul','paused',186,now()),
       (404,47,1,'canonical','https://test.invalid','* * * * *','Asia/Seoul','paused',195,now());
 INSERT INTO recording_clips(id,recording_id,storage_destination_id,endpoint,bucket,object_key,size_bytes,etag,sha256,fire_at,clip_start_at,clip_end_at,display_path,purged_at)
 VALUES(1,330,1,'https://test.invalid','stoarama','old/raw',180,'old',repeat('a',64),'2026-07-02T01:00:00Z','2026-07-02T01:00:00Z','2026-07-02T01:03:00Z','old/raw',now()),
       (2,404,1,'https://test.invalid','stoarama','canonical/raw',120,'can',repeat('b',64),'2026-07-30T01:00:00Z','2026-07-30T01:00:00Z','2026-07-30T01:02:00Z','canonical/raw',NULL);
 INSERT INTO nas_cleanup_best14_loads(days_sha256,days,streams,generation)
 SELECT repeat('a',64),14,1,generation FROM gss_public_generation_pin;
 INSERT INTO nas_cleanup_best14_days(load_id,stream_id,recording_id,local_date)
 SELECT maxid,195,404,(date '2026-09-25'+n) FROM (SELECT max(id) maxid FROM nas_cleanup_best14_loads) l CROSS JOIN generate_series(0,13)n;`)
	snapshot := func() string {
		t.Helper()
		var value string
		if err := pool.QueryRow(ctx, `SELECT jsonb_build_object(
    'recordings',(SELECT jsonb_agg(to_jsonb(r) ORDER BY r.id) FROM recordings r),
    'clips',(SELECT jsonb_agg(to_jsonb(c) ORDER BY c.id) FROM recording_clips c),
    'windows',(SELECT jsonb_agg(to_jsonb(w) ORDER BY w.stream_id) FROM nas_media_keep20_effective_windows w),
    'old_loaded',nas_cleanup_best14_loaded(186),'canonical_loaded',nas_cleanup_best14_loaded(195),
    'pin',(SELECT generation FROM gss_public_generation_pin))::text`).Scan(&value); err != nil {
			t.Fatal(err)
		}
		return value
	}
	before := snapshot()
	req, digest, _ := historyFixtureRequest(t)
	apply := func(apply bool) (recordingHistoryLink, error) {
		t.Helper()
		opt := pgx.TxOptions{AccessMode: pgx.ReadOnly}
		if apply {
			opt.AccessMode = pgx.ReadWrite
		}
		tx, err := pool.BeginTx(ctx, opt)
		if err != nil {
			return recordingHistoryLink{}, err
		}
		defer tx.Rollback(ctx)
		l, err := planRecordingHistoryLink(ctx, tx, req, digest, apply)
		if err != nil {
			return l, err
		}
		if apply {
			return l, tx.Commit(ctx)
		}
		return l, nil
	}
	if l, err := apply(false); err != nil || l.Installed {
		t.Fatalf("dry-run %+v %v", l, err)
	}
	if l, err := apply(true); err != nil || !l.Installed {
		t.Fatalf("install %+v %v", l, err)
	}
	if l, err := apply(true); err != nil || !l.Installed {
		t.Fatalf("idempotent %+v %v", l, err)
	}
	if after := snapshot(); after != before {
		t.Fatal("alias changed recording, clips, keep windows or pin")
	}
	tx, err := pool.BeginTx(ctx, pgx.TxOptions{AccessMode: pgx.ReadOnly})
	if err != nil {
		t.Fatal(err)
	}
	members, err := loadRecordingHistory(ctx, tx, 195)
	tx.Rollback(ctx)
	if err != nil || len(members) != 2 || !members[0].Linked || members[0].RecordingID != 330 ||
		members[0].PurgedClips != 1 || members[0].Best14Start != nil ||
		members[1].RecordingID != 404 || members[1].Linked || members[1].Best14Start == nil || *members[1].Best14Start != "2026-09-25" {
		t.Fatalf("history %+v %v", members, err)
	}
	tx, err = pool.Begin(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := planRecordingHistoryLink(ctx, tx, req, strings.Repeat("d", 64), true); err == nil {
		t.Fatal("different request reactivated")
	}
	tx.Rollback(ctx)
	for _, sql := range []string{
		"UPDATE recording_history_links SET approval_reference='other'",
		"DELETE FROM recording_history_links",
		"TRUNCATE recording_history_links",
		"INSERT INTO recording_history_links SELECT * FROM recording_history_links",
	} {
		if _, err := pool.Exec(ctx, sql); err == nil {
			t.Fatalf("accepted modification %s", sql)
		}
	}
}
