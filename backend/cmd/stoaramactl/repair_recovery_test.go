package main

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"fmt"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/daydemir/stoarama/backend/internal/db"
	"github.com/daydemir/stoarama/backend/internal/r2"
)

func repairTestSHA(b []byte) string { s := sha256.Sum256(b); return hex.EncodeToString(s[:]) }

func syntheticRepairManifest(count int) []byte {
	var b strings.Builder
	b.WriteString(repairManifestHeader + "\n")
	for i := 1; i <= count; i++ {
		k := fmt.Sprintf("managed/acct-47/fixture/%d.mp4", i)
		if count == exactRepairCount && i > count-2 {
			fmt.Fprintf(&b, "%d\t%s\t8\t%s\trepaired/%s\t8\t%s\tnew_repair\t962\t32066347\t%s\n", i, k, repairTestSHA([]byte("original")), k, repairTestSHA([]byte("repaired")), strings.Repeat("a", 40))
		} else {
			fmt.Fprintf(&b, "%d\t%s\t8\t%s\trepaired/%s\t8\t%s\thistorical_restore\t\t\t\n", i, k, repairTestSHA([]byte("original")), k, repairTestSHA([]byte("repaired")))
		}
	}
	return []byte(b.String())
}

func TestExactRepairManifestParser(t *testing.T) {
	good := syntheticRepairManifest(2)
	if rows, err := parseExactRepairManifest(good, repairTestSHA(good), 2); err != nil || len(rows) != 2 {
		t.Fatal(rows, err)
	}
	if _, err := parseExactRepairManifest(good, exactRepairManifestSHA, 2); err == nil {
		t.Fatal("caller-chosen digest accepted by production pin")
	}
	for _, bad := range [][]byte{
		bytes.Replace(good, []byte("historical_restore"), []byte("other"), 1),
		bytes.Replace(good, []byte("\n2\t"), []byte("\n1\t"), 1),
		bytes.Replace(good, []byte("repaired/managed"), []byte("wrong/managed"), 1),
		bytes.TrimSuffix(good, []byte("\n")),
	} {
		if _, err := parseExactRepairManifest(bad, repairTestSHA(bad), 2); err == nil {
			t.Fatalf("accepted malformed synthetic manifest")
		}
	}
}

func TestExactRepairRecoveryFence(t *testing.T) {
	ctx := context.Background()
	pool := joinedPurgeTestPool(t, "repair_recovery")
	if err := db.MigrateUp(ctx, pool, joinedPurgeMigrationsDir()); err != nil {
		t.Fatal(err)
	}
	exec := func(q string, args ...any) {
		t.Helper()
		if _, err := pool.Exec(ctx, q, args...); err != nil {
			t.Fatal(err)
		}
	}
	refuse := func(q string, args ...any) {
		t.Helper()
		if _, err := pool.Exec(ctx, q, args...); err == nil {
			t.Fatal("expected refusal")
		}
	}
	count := func(q string, args ...any) int {
		t.Helper()
		var n int
		if err := pool.QueryRow(ctx, q, args...).Scan(&n); err != nil {
			t.Fatal(err)
		}
		return n
	}
	exec(`
INSERT INTO accounts(id,email) VALUES(47,'repair-recovery@example.invalid');
INSERT INTO streams(id,provider,external_id,name,slug,source_url,recording_state,local_timezone,capture_type,source_family,execution_class,capture_family,expected_fps)
 VALUES(78,'test','78','repair','repair','https://example.invalid','off','Asia/Seoul','hls','video_manifest','video_live','continuous_video',30);
INSERT INTO storage_destinations(id,account_id,name,endpoint,region,bucket,access_key_id,secret_access_key_enc)
 VALUES(1,47,'test','https://example.invalid','auto','stoarama','fixture',decode('00','hex'));
INSERT INTO recordings(id,account_id,storage_destination_id,name,stream_url,cron_expr,cron_timezone,status,stream_id,paused_at)
 VALUES(31,47,1,'repair','https://example.invalid','* * * * *','Asia/Seoul','paused',78,now())`)
	exec(`INSERT INTO recording_clips(id,recording_id,storage_destination_id,endpoint,bucket,object_key,size_bytes,etag,sha256,fire_at,clip_start_at,clip_end_at,display_path)
 SELECT i,31,1,'https://example.invalid','stoarama','managed/acct-47/fixture/'||i||'.mp4',8,'fixture',$1,now(),now(),now()+interval '1 second','fixture/'||i||'.mp4' FROM generate_series(1,5037)i`, repairTestSHA([]byte("original")))

	fake := &recoveryBucket{objects: map[string][]byte{}, fail: map[string]bool{}, headFail: map[string]bool{}, race: map[string][]byte{}, puts: map[string]int{}, checksummed: map[string]bool{}}
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		r.URL.Path = strings.Replace(r.URL.Path, "/stoarama/", "/bucket/", 1)
		fake.ServeHTTP(w, r)
	}))
	defer server.Close()
	makeClient := func(endpoint string) *r2.Client {
		t.Helper()
		c, err := r2.New(ctx, r2.Config{WriterDB: pool, AccessKey: "fixture", SecretKey: "fixture", Bucket: "stoarama", Endpoint: endpoint})
		if err != nil {
			t.Fatal(err)
		}
		return c
	}
	c := makeClient(server.URL)
	exec("INSERT INTO r2_retirement_writer_fences(bucket,endpoint_sha256) VALUES('stoarama',$1)", c.EndpointSHA256())
	blob := syntheticRepairManifest(exactRepairCount)
	pin := repairTestSHA(blob)
	rows, err := parseExactRepairManifest(blob, pin, exactRepairCount)
	if err != nil {
		t.Fatal(err)
	}
	if err := installRepairScope(ctx, pool, c, rows, false); err == nil {
		t.Fatal("unreviewed production scope accepted")
	}
	// This replaces the pin only in a disposable, synthetic test schema,
	// never a production override or an actual user key fixture.
	exec(fmt.Sprintf("CREATE OR REPLACE FUNCTION repair_recovery_manifest_pin() RETURNS text LANGUAGE sql IMMUTABLE AS $$ SELECT '%s'::text $$", pin))
	if err := installRepairScope(ctx, pool, c, rows[:len(rows)-1], false); err == nil {
		t.Fatal("partial scope accepted")
	}
	if err := installRepairScope(ctx, pool, makeClient("https://wrong.example.invalid"), rows, false); err == nil {
		t.Fatal("wrong endpoint accepted")
	}
	lock, err := pool.Acquire(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if _, err = lock.Exec(ctx, "SELECT pg_advisory_lock(7343226011173)"); err != nil {
		t.Fatal(err)
	}
	if err = installRepairScope(ctx, pool, c, rows, false); err == nil {
		t.Fatal("active retirement apply accepted")
	}
	_, _ = lock.Exec(ctx, "SELECT pg_advisory_unlock(7343226011173)")
	lock.Release()
	// A pending keep28 intent must prevent installation even though the
	// ordinary repaired namespace should never reach that deleter.
	exec(`INSERT INTO r2_keep28_intents(bucket,object_key,endpoint_sha256,stream_id,source_id,size_bytes,etag,last_modified,manifest_sha256,policy_sha256,picks_sha256,drain_evidence_sha256,choice,custody)
	VALUES('stoarama',$1,$2,78,1,8,'fixture',now(),repeat('a',64),'060aa7070c7909d78013415f83b76bd0c027a885caf91c67c8b709ac1f4b5811',repeat('b',64),repeat('c',64),'none','{}')`, rows[0].repairedKey, c.EndpointSHA256())
	if err := installRepairScope(ctx, pool, c, rows, false); err == nil {
		t.Fatal("pending keep28 accepted")
	}
	exec("INSERT INTO r2_keep28_events(bucket,object_key,event) VALUES('stoarama',$1,'absent')", rows[0].repairedKey)
	if err := installRepairScope(ctx, pool, c, rows, false); err != nil {
		t.Fatal(err)
	}
	if n := count("SELECT count(*) FROM repair_recovery_scope"); n != 0 {
		t.Fatal("dry run persisted", n)
	}
	if err := installRepairScope(ctx, pool, c, rows, true); err != nil {
		t.Fatal(err)
	}
	if n := count("SELECT count(*) FROM repair_recovery_scope"); n != exactRepairCount {
		t.Fatal(n)
	}
	refuse("INSERT INTO r2_retirement_writer_operations(bucket) VALUES('stoarama')")
	refuse("UPDATE repair_recovery_scope SET repaired_size=9 WHERE clip_id=1")
	refuse("DELETE FROM repair_recovery_scope WHERE clip_id=1")
	replica, err := pool.Begin(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if _, err = replica.Exec(ctx, "SET LOCAL session_replication_role=replica"); err != nil {
		t.Fatal(err)
	}
	if _, err = replica.Exec(ctx, `INSERT INTO r2_retirement_writer_operations(bucket,repair_endpoint_sha256,repair_recovery_scope_id,object_key,size_bytes,sha256)
 VALUES('stoarama',$1,1,'repaired/foreign',8,$2)`, c.EndpointSHA256(), rows[0].repairedSHA); err == nil {
		t.Fatal("replica repair insert escaped exact scope")
	}
	replica.Rollback(ctx)
	tx, err := pool.Begin(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if _, err = tx.Exec(ctx, "SET LOCAL session_replication_role=replica"); err != nil {
		t.Fatal(err)
	}
	if _, err = tx.Exec(ctx, "TRUNCATE repair_recovery_scope"); err == nil {
		t.Fatal("replica scope truncate accepted")
	}
	tx.Rollback(ctx)
	var held, other bool
	if err = pool.QueryRow(ctx, "SELECT r2_owner_keep_held('stoarama',$1),r2_owner_keep_held('stoarama',$2)", rows[0].repairedKey, rows[0].originalKey).Scan(&held, &other); err != nil || !held || other {
		t.Fatal(held, other, err)
	}
	write := func(row repairManifestRow) (bool, error) {
		bound, err := c.ForRepairRecovery(row.clipID)
		if err != nil {
			return false, err
		}
		_, created, err := bound.PutReaderIfAbsentVerified(ctx, row.repairedKey, "video/mp4", bytes.NewReader([]byte("repaired")), row.repairedSize, row.repairedSHA)
		return created, err
	}
	bad := rows[0]
	bad.repairedKey = "repaired/foreign"
	if _, err := write(bad); err == nil {
		t.Fatal("wrong key admitted")
	}
	bad = rows[0]
	bad.repairedSHA = strings.Repeat("b", 64)
	if _, err := write(bad); err == nil {
		t.Fatal("wrong hash admitted")
	}
	bad = rows[0]
	bad.repairedSize++
	if _, err := write(bad); err == nil {
		t.Fatal("wrong size admitted")
	}
	if created, err := write(rows[0]); err != nil || !created {
		t.Fatal(created, err)
	}
	if created, err := write(rows[0]); err != nil || created {
		t.Fatal("existing exact", created, err)
	}
	if fake.puts[rows[0].repairedKey] != 1 || !fake.checksummed[rows[0].repairedKey] {
		t.Fatal("conditional checksum/write count")
	}
	fake.fail[rows[1].repairedKey] = true
	if _, err := write(rows[1]); err == nil {
		t.Fatal("ambiguous PUT passed")
	}
	if fake.puts[rows[1].repairedKey] != 1 {
		t.Fatal("PUT retried")
	}
	var op int64
	if err = pool.QueryRow(ctx, "SELECT id FROM r2_retirement_writer_operations WHERE repair_recovery_scope_id=2 AND completed_at IS NULL AND repair_wire_started_at IS NOT NULL").Scan(&op); err != nil {
		t.Fatal("durable attempted marker missing", err)
	}
	if err = c.SettleRepairRecoveryIntent(ctx, op); err == nil {
		t.Fatal("attempted absent settled")
	}
	if _, err = write(rows[1]); err == nil || fake.puts[rows[1].repairedKey] != 1 {
		t.Fatal("duplicate open operation admitted")
	}
	refuse("DELETE FROM r2_retirement_writer_fences")
	refuse("UPDATE r2_retirement_writer_operations SET object_key='foreign' WHERE id=$1", op)
	fake.objects[rows[1].repairedKey] = []byte("repaired")
	if err = c.SettleRepairRecoveryIntent(ctx, op); err != nil {
		t.Fatal("exact readback settle", err)
	}
	// A separate stopped operation that never began wire can settle on 404.
	if err = pool.QueryRow(ctx, `INSERT INTO r2_retirement_writer_operations(bucket,repair_endpoint_sha256,repair_recovery_scope_id,object_key,size_bytes,sha256)
 VALUES('stoarama',$1,3,$2,$3,$4) RETURNING id`, c.EndpointSHA256(), rows[2].repairedKey, rows[2].repairedSize, rows[2].repairedSHA).Scan(&op); err != nil {
		t.Fatal(err)
	}
	refuse("SELECT repair_recovery_mark_wire($1,$2)", op, c.EndpointSHA256()) // no pinned session locks
	if err = c.SettleRepairRecoveryIntent(ctx, op); err != nil {
		t.Fatal(err)
	}
	lock, err = pool.Acquire(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if _, err = lock.Exec(ctx, "SELECT pg_advisory_lock_shared(7343226011230)"); err != nil {
		t.Fatal(err)
	}
	refuse("INSERT INTO repair_recovery_closed(singleton) VALUES(true)")
	_, _ = lock.Exec(ctx, "SELECT pg_advisory_unlock_shared(7343226011230)")
	lock.Release()
	exec("INSERT INTO repair_recovery_closed(singleton) VALUES(true)")
	if _, err = write(rows[3]); err == nil {
		t.Fatal("closed repair scope admitted")
	}
	if n := count("SELECT count(*) FROM r2_retirement_writer_operations WHERE repair_recovery_scope_id IS NOT NULL AND completed_at IS NULL"); n != 0 {
		t.Fatal(n)
	}
	if n := count("SELECT count(*) FROM repair_recovery_scope WHERE r2_owner_keep_held(bucket,repaired_key)"); n != exactRepairCount {
		t.Fatal("closure lost holds", n)
	}
}
