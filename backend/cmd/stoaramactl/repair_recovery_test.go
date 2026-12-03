package main

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"fmt"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/daydemir/stoarama/backend/internal/db"
	"github.com/daydemir/stoarama/backend/internal/r2"
	"github.com/jackc/pgx/v5/pgxpool"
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
	// Scripted provider failures use the same checksum/conditional fake and
	// actual database migration chain. No production provider is contacted.
	livePut, releasePut := make(chan struct{}), make(chan struct{})
	failGET, redirectHead := true, true
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		r.URL.Path = strings.Replace(r.URL.Path, "/stoarama/", "/bucket/", 1)
		key := strings.TrimPrefix(r.URL.Path, "/bucket/")
		if r.Method == http.MethodPut {
			if r.Header.Get("If-None-Match") != "*" || r.Header.Get("x-amz-checksum-sha256") == "" {
				t.Error("wire attempt was not create-only and checksum-bound")
			}
			fake.mu.Lock()
			first := fake.puts[key] == 0
			fake.mu.Unlock()
			switch {
			case first && (strings.HasSuffix(key, "/fixture/10.mp4") || strings.HasSuffix(key, "/fixture/12.mp4")):
				// First request really consumed the complete body and returned
				// 5xx with no object. Retry must rewind and checksum it again.
				fake.mu.Lock()
				fake.fail[key] = true
				fake.mu.Unlock()
				fake.ServeHTTP(w, r)
				fake.mu.Lock()
				delete(fake.fail, key)
				if strings.HasSuffix(key, "/fixture/12.mp4") {
					fake.race[key] = []byte("repaired")
				}
				fake.mu.Unlock()
				return
			case first && strings.HasSuffix(key, "/fixture/11.mp4"):
				rec := httptest.NewRecorder()
				fake.ServeHTTP(rec, r)
				if rec.Code != http.StatusOK {
					t.Error("fixture write failed", rec.Code)
				}
				w.WriteHeader(http.StatusInternalServerError)
				return
			case first && strings.HasSuffix(key, "/fixture/13.mp4"):
				fake.mu.Lock()
				fake.race[key] = []byte("foreign!")
				fake.fail[key] = true
				fake.mu.Unlock()
				fake.ServeHTTP(w, r)
				return
			case first && strings.HasSuffix(key, "/fixture/14.mp4"):
				fake.mu.Lock()
				fake.fail[key] = true
				fake.mu.Unlock()
				fake.ServeHTTP(w, r)
				fake.mu.Lock()
				fake.headFail[key] = true
				fake.mu.Unlock()
				return
			case first && strings.HasSuffix(key, "/fixture/20.mp4"):
				fake.mu.Lock()
				fake.race[key] = []byte("foreign!")
				fake.mu.Unlock()
				fake.ServeHTTP(w, r)
				return
			case first && strings.HasSuffix(key, "/fixture/21.mp4"):
				fake.mu.Lock()
				fake.fail[key] = true
				fake.mu.Unlock()
				fake.ServeHTTP(w, r)
				return
			case first && strings.HasSuffix(key, "/fixture/18.mp4"):
				close(livePut)
				select {
				case <-releasePut:
				case <-time.After(5 * time.Second):
					t.Error("fixture release timed out")
				}
			}
		}
		if r.Method == http.MethodHead && strings.HasSuffix(key, "/fixture/21.mp4") {
			fake.mu.Lock()
			redirect := redirectHead && fake.puts[key] > 0
			fake.mu.Unlock()
			if redirect {
				http.Redirect(w, r, "/stoarama/foreign", http.StatusTemporaryRedirect)
				return
			}
		}
		if r.Method == http.MethodGet && strings.HasSuffix(key, "/fixture/15.mp4") {
			fake.mu.Lock()
			fail := failGET
			fake.mu.Unlock()
			if fail {
				w.WriteHeader(http.StatusNotFound)
				return
			}
		}
		if r.Method == http.MethodPut && strings.HasSuffix(r.URL.Path, "/fixture/6.mp4") {
			fake.mu.Lock()
			fake.puts[strings.TrimPrefix(r.URL.Path, "/bucket/")]++
			fake.mu.Unlock()
			w.WriteHeader(http.StatusInternalServerError)
			fmt.Fprint(w, "<Error><Code>PreconditionFailed</Code></Error>")
			return
		}
		fake.ServeHTTP(w, r)
		if r.Method == http.MethodPut && strings.HasSuffix(r.URL.Path, "/fixture/4.mp4") {
			// Disposable local PG only: the provider accepted exact bytes, but
			// the pinned writer DB session is lost before completion.
			var killed bool
			err := pool.QueryRow(ctx, `SELECT pg_terminate_backend(repair_wire_backend_pid) FROM r2_retirement_writer_operations
			  WHERE repair_recovery_scope_id=4 AND completed_at IS NULL`).Scan(&killed)
			if err != nil || !killed {
				t.Error("fixture connection loss failed", err)
			}
		}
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
	// Run the actual new COPY queries in BOTH tracked protect files against
	// this migrated PG17 schema, not a hand-written approximation.
	checkExport := func(wantKeys int, wantSentinel bool) {
		t.Helper()
		for _, path := range []string{"../../../backend/cmd/r2prune/sql/protect.sql", "../../../ops/jelly/r2prune/protect.sql"} {
			data, err := os.ReadFile(path)
			if err != nil {
				t.Fatal(err)
			}
			// Execute the entire actual protect.sql, stripping only SQL comments
			// before splitting its COPY statements.
			var body strings.Builder
			for _, line := range strings.Split(string(data), "\n") {
				if !strings.HasPrefix(strings.TrimSpace(line), "--") {
					body.WriteString(line + "\n")
				}
			}
			tail := body.String()
			conn, err := pool.Acquire(ctx)
			if err != nil {
				t.Fatal(err)
			}
			var buf bytes.Buffer
			for _, q := range strings.Split(tail, ";") {
				if strings.TrimSpace(q) == "" {
					continue
				}
				if _, err = conn.Conn().PgConn().CopyTo(ctx, &buf, strings.TrimSpace(q)); err != nil {
					conn.Release()
					t.Fatal(path, err)
				}
			}
			conn.Release()
			lines := strings.Split(strings.TrimSpace(buf.String()), "\n")
			n := 0
			sentinel := false
			for _, line := range lines {
				if strings.HasPrefix(line, "owner_keep_key\t") {
					n++
				}
				if line == "owner_keep_scope\t"+pin+":5037" {
					sentinel = true
				}
			}
			if n != wantKeys || sentinel != wantSentinel {
				t.Fatal(path, n, sentinel, wantKeys, wantSentinel)
			}
		}
	}
	checkExport(0, false)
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
	checkExport(exactRepairCount, false)
	for _, q := range []string{"UPDATE r2_retirement_writer_fences SET endpoint_sha256=repeat('0',64)", "DELETE FROM r2_retirement_writer_fences", "TRUNCATE r2_retirement_writer_fences"} {
		tx, err := pool.Begin(ctx)
		if err != nil {
			t.Fatal(err)
		}
		if _, err = tx.Exec(ctx, "SET LOCAL session_replication_role=replica"); err != nil {
			t.Fatal(err)
		}
		if _, err = tx.Exec(ctx, q); err == nil {
			t.Fatal("replica active repair fence mutation")
		}
		tx.Rollback(ctx)
	}
	rr, err := pool.Begin(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if _, err = rr.Exec(ctx, "SET TRANSACTION ISOLATION LEVEL REPEATABLE READ"); err != nil {
		t.Fatal(err)
	}
	if _, err = rr.Exec(ctx, "TRUNCATE r2_retirement_writer_operations"); err == nil {
		t.Fatal("stale snapshot history truncate accepted")
	}
	rr.Rollback(ctx)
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
	if fake.puts[rows[1].repairedKey] != 3 {
		t.Fatal("exact attempt budget not exhausted")
	}
	var op int64
	if err = pool.QueryRow(ctx, "SELECT id FROM r2_retirement_writer_operations WHERE repair_recovery_scope_id=2 AND completed_at IS NULL AND repair_wire_started_at IS NOT NULL").Scan(&op); err != nil {
		t.Fatal("durable attempted marker missing", err)
	}
	if err = c.SettleRepairRecoveryIntent(ctx, op); err == nil {
		t.Fatal("attempted absent settled")
	}
	if n := count("SELECT count(*) FROM repair_recovery_wire_retries WHERE intent_id=$1", op); n != 2 {
		t.Fatal("retry history", n)
	}
	if n := count("SELECT count(*) FROM r2_retirement_writer_operations WHERE repair_recovery_scope_id=2"); n != 1 {
		t.Fatal("new intent bypassed budget", n)
	}
	pinIntent := func(id int64) (*pgxpool.Conn, func()) {
		t.Helper()
		conn, err := pool.Acquire(ctx)
		if err != nil {
			t.Fatal(err)
		}
		for _, q := range []string{"SELECT pg_advisory_lock_shared(7343226011187)", "SELECT pg_advisory_lock_shared(7343226011230)"} {
			if _, err = conn.Exec(ctx, q); err != nil {
				t.Fatal(err)
			}
		}
		if _, err = conn.Exec(ctx, "SELECT pg_advisory_lock(repair_recovery_intent_lock($1))", id); err != nil {
			t.Fatal(err)
		}
		return conn, func() { _, _ = conn.Exec(ctx, "SELECT pg_advisory_unlock_all()"); conn.Release() }
	}
	refuse("SELECT repair_recovery_mark_retry($1,$2)", op, c.EndpointSHA256())
	pinned, releasePinned := pinIntent(op)
	if _, err = pinned.Exec(ctx, "SELECT repair_recovery_mark_retry($1,$2)", op, c.EndpointSHA256()); err == nil {
		t.Fatal("fourth marker admitted")
	}
	releasePinned()
	for _, q := range []string{
		"UPDATE repair_recovery_wire_retries SET started_at=now()",
		"DELETE FROM repair_recovery_wire_retries",
		"TRUNCATE repair_recovery_wire_retries",
	} {
		tx, err := pool.Begin(ctx)
		if err != nil {
			t.Fatal(err)
		}
		if _, err = tx.Exec(ctx, "SET LOCAL session_replication_role=replica"); err != nil {
			t.Fatal(err)
		}
		if _, err = tx.Exec(ctx, q); err == nil {
			t.Fatal("replica retry history mutation accepted", q)
		}
		tx.Rollback(ctx)
	}
	if _, err = write(rows[1]); err == nil || fake.puts[rows[1].repairedKey] != 3 {
		t.Fatal("exhausted intent retried by a fresh call")
	}
	refuse("DELETE FROM r2_retirement_writer_fences")
	refuse("UPDATE r2_retirement_writer_operations SET object_key='foreign' WHERE id=$1", op)
	refuse("UPDATE r2_retirement_writer_operations SET completed_at=now() WHERE id=$1", op) // plain SQL cannot settle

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
	// A failed durable-marker transaction cannot send a provider request.
	exec(`CREATE FUNCTION fixture_fail_marker() RETURNS trigger LANGUAGE plpgsql AS $$ BEGIN
	 IF NEW.repair_recovery_scope_id=5 AND NEW.repair_wire_started_at IS NOT NULL THEN RAISE EXCEPTION 'fixture marker failure'; END IF; RETURN NEW; END $$;
	 CREATE TRIGGER fixture_fail_marker BEFORE UPDATE ON r2_retirement_writer_operations FOR EACH ROW EXECUTE FUNCTION fixture_fail_marker()`)
	if _, err = write(rows[4]); err == nil || fake.puts[rows[4].repairedKey] != 0 {
		t.Fatal("failed marker sent PUT")
	}
	if err = pool.QueryRow(ctx, "SELECT id FROM r2_retirement_writer_operations WHERE repair_recovery_scope_id=5 AND completed_at IS NULL AND repair_wire_started_at IS NULL").Scan(&op); err != nil {
		t.Fatal(err)
	}
	exec("DROP TRIGGER fixture_fail_marker ON r2_retirement_writer_operations")
	if err = c.SettleRepairRecoveryIntent(ctx, op); err != nil {
		t.Fatal(err)
	}
	// An error body claiming PreconditionFailed is not a definitive HTTP 412.
	if _, err = write(rows[5]); err == nil || fake.puts[rows[5].repairedKey] != 3 {
		t.Fatal("non-412 response settled or exceeded bounded attempts")
	}
	if err = pool.QueryRow(ctx, "SELECT id FROM r2_retirement_writer_operations WHERE repair_recovery_scope_id=6 AND completed_at IS NULL AND repair_wire_started_at IS NOT NULL").Scan(&op); err != nil {
		t.Fatal(err)
	}
	if err = c.SettleRepairRecoveryIntent(ctx, op); err == nil {
		t.Fatal("attempted absent settled")
	}
	fake.mu.Lock()
	fake.objects[rows[5].repairedKey] = []byte("repaired")
	fake.objects[rows[6].repairedKey] = []byte("foreign!")
	fake.mu.Unlock()
	if err = c.SettleRepairRecoveryIntent(ctx, op); err != nil {
		t.Fatal(err)
	}
	if _, err = write(rows[6]); err == nil || fake.puts[rows[6].repairedKey] != 0 {
		t.Fatal("foreign existing object overwritten")
	}
	// A real conditional race yields HTTP 412; an exact pre-existing
	// generation is accepted only after full readback, never overwritten.
	fake.mu.Lock()
	fake.race[rows[7].repairedKey] = []byte("repaired")
	fake.mu.Unlock()
	if created, err := write(rows[7]); err != nil || created || fake.puts[rows[7].repairedKey] != 1 {
		t.Fatal("exact conditional 412", created, err)
	}
	// A 5xx with absent destination retries the same durable intent, and
	// the complete body is rewound under its exact checksum.
	if created, err := write(rows[9]); err != nil || !created || fake.puts[rows[9].repairedKey] != 2 {
		t.Fatal("absent retry", created, err)
	}
	if n := count("SELECT count(*) FROM repair_recovery_wire_retries r JOIN r2_retirement_writer_operations o ON o.id=r.intent_id WHERE o.repair_recovery_scope_id=10 AND o.completed_at IS NOT NULL"); n != 1 {
		t.Fatal("retry did not settle same intent", n)
	}
	if created, err := write(rows[10]); err != nil || created || fake.puts[rows[10].repairedKey] != 1 {
		t.Fatal("landed despite error: no second PUT", created, err)
	}
	if created, err := write(rows[11]); err != nil || created || fake.puts[rows[11].repairedKey] != 2 {
		t.Fatal("late conditional race", created, err)
	}
	// Present wrong bytes, unavailable HEAD and GET after successful HEAD
	// must stop an attempted intent, not complete it or send another PUT.
	for _, idx := range []int{12, 13, 14, 19, 20} {
		row := rows[idx]
		if _, err := write(row); err == nil || fake.puts[row.repairedKey] != 1 {
			t.Fatal("unsafe retry or completion", row.clipID, err)
		}
		var stopped int64
		if err := pool.QueryRow(ctx, "SELECT id FROM r2_retirement_writer_operations WHERE repair_recovery_scope_id=$1 AND completed_at IS NULL", row.clipID).Scan(&stopped); err != nil {
			t.Fatal("attempt not retained", err)
		}
		// Reconcile synthetic fixture bytes only, to allow final closure test.
		fake.mu.Lock()
		fake.objects[row.repairedKey] = []byte("repaired")
		delete(fake.headFail, row.repairedKey)
		if idx == 14 {
			failGET = false
		}
		if idx == 20 {
			redirectHead = false
		}
		fake.mu.Unlock()
		if err := c.SettleRepairRecoveryIntent(ctx, stopped); err != nil {
			t.Fatal(err)
		}
	}
	newIntent := func(row repairManifestRow) int64 {
		t.Helper()
		var id int64
		if err := pool.QueryRow(ctx, `INSERT INTO r2_retirement_writer_operations
			(bucket,repair_endpoint_sha256,repair_recovery_scope_id,object_key,size_bytes,sha256)
			VALUES('stoarama',$1,$2,$3,$4,$5) RETURNING id`, c.EndpointSHA256(), row.clipID, row.repairedKey, row.repairedSize, row.repairedSHA).Scan(&id); err != nil {
			t.Fatal(err)
		}
		return id
	}
	// Exact 34581 shape: already-attempted marker on an old stopped
	// backend, destination absent. The ordinary put adopts the SAME id,
	// binds retry 2 to its new pinned session and never edits marker 1.
	stopped := newIntent(rows[16])
	pinned, releasePinned = pinIntent(stopped)
	if _, err := pinned.Exec(ctx, "SELECT repair_recovery_mark_wire($1,$2)", stopped, c.EndpointSHA256()); err != nil {
		t.Fatal(err)
	}
	var started, backendStart time.Time
	var backendPID int
	if err := pinned.QueryRow(ctx, "SELECT repair_wire_started_at,repair_wire_backend_pid,repair_wire_backend_start FROM r2_retirement_writer_operations WHERE id=$1", stopped).Scan(&started, &backendPID, &backendStart); err != nil {
		t.Fatal(err)
	}
	// Closing this disposable fixture connection proves the original
	// backend is gone; release then returns its dead connection to pgx.
	if err := pinned.Conn().Close(ctx); err != nil {
		t.Fatal(err)
	}
	pinned.Release()
	pinned, releasePinned = pinIntent(stopped)
	if _, err := pinned.Exec(ctx, "SELECT repair_recovery_admit_wire($1,$2)", stopped, c.EndpointSHA256()); err == nil {
		t.Fatal("new backend admitted without retry marker")
	}
	releasePinned()
	refuse(`INSERT INTO repair_recovery_wire_retries(intent_id,attempt,started_at,backend_pid,backend_start)
		VALUES($1,2,now(),pg_backend_pid(),now())`, stopped)
	if created, err := write(rows[16]); err != nil || !created || fake.puts[rows[16].repairedKey] != 1 {
		t.Fatal("stopped absent resume", created, err)
	}
	if n := count("SELECT count(*) FROM r2_retirement_writer_operations WHERE repair_recovery_scope_id=17 AND id=$1 AND completed_at IS NOT NULL AND repair_wire_started_at=$2 AND repair_wire_backend_pid=$3 AND repair_wire_backend_start=$4", stopped, started, backendPID, backendStart); n != 1 {
		t.Fatal("stopped marker changed", n)
	}
	if n := count("SELECT count(*) FROM repair_recovery_wire_retries WHERE intent_id=$1 AND attempt=2", stopped); n != 1 {
		t.Fatal("stopped retry absent", n)
	}
	if n := count("SELECT count(*) FROM r2_retirement_writer_operations WHERE repair_recovery_scope_id=17"); n != 1 {
		t.Fatal("stopped resume minted new intent", n)
	}
	// A second concurrent caller cannot send while the pinned operation
	// owns the intent. It must not consume an attempt or create a new id.
	done := make(chan error, 1)
	go func() { _, err := write(rows[17]); done <- err }()
	select {
	case <-livePut:
	case <-time.After(5 * time.Second):
		t.Fatal("fixture wire not reached")
	}
	if _, err := write(rows[17]); err == nil {
		t.Fatal("concurrent writer admitted")
	}
	close(releasePut)
	if err := <-done; err != nil {
		t.Fatal(err)
	}
	if fake.puts[rows[17].repairedKey] != 1 || count("SELECT count(*) FROM r2_retirement_writer_operations WHERE repair_recovery_scope_id=18") != 1 {
		t.Fatal("concurrent attempt duplicated")
	}
	unmarked := newIntent(rows[18])
	if created, err := write(rows[18]); err != nil || !created || fake.puts[rows[18].repairedKey] != 1 {
		t.Fatal("unmarked resume", created, err)
	}
	if n := count("SELECT count(*) FROM r2_retirement_writer_operations WHERE id=$1 AND repair_wire_started_at IS NOT NULL AND completed_at IS NOT NULL", unmarked); n != 1 {
		t.Fatal("unmarked resume not settled", n)
	}
	// The actual PUT succeeds but the pinned DB backend dies mid-request.
	if _, err = write(rows[3]); err == nil {
		t.Fatal("lost wire session reported complete")
	}
	if err = pool.QueryRow(ctx, "SELECT id FROM r2_retirement_writer_operations WHERE repair_recovery_scope_id=4 AND completed_at IS NULL AND repair_wire_started_at IS NOT NULL").Scan(&op); err != nil {
		t.Fatal("durable marker lost on disconnect", err)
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
	checkExport(exactRepairCount, false) // closed but unresolved intent
	if err = c.SettleRepairRecoveryIntent(ctx, op); err != nil {
		t.Fatal("exact readback after disconnect", err)
	}
	checkExport(exactRepairCount, true) // only closed AND drained
	if _, err = write(rows[8]); err == nil {
		t.Fatal("closed repair scope admitted")
	}
	if n := count("SELECT count(*) FROM r2_retirement_writer_operations WHERE repair_recovery_scope_id IS NOT NULL AND completed_at IS NULL"); n != 0 {
		t.Fatal(n)
	}
	if n := count("SELECT count(*) FROM repair_recovery_scope WHERE r2_owner_keep_held(bucket,repaired_key)"); n != exactRepairCount {
		t.Fatal("closure lost holds", n)
	}
}

func TestExactRepairSourceAndPrehashRefuseMismatch(t *testing.T) {
	ctx := context.Background()
	row := repairManifestRow{clipID: 1, originalKey: "raw.mp4", originalSize: 8, originalSHA: repairTestSHA([]byte("original")),
		repairedKey: "repaired/raw.mp4", repairedSize: 8, repairedSHA: repairTestSHA([]byte("repaired"))}
	fake := &recoveryBucket{objects: map[string][]byte{"raw.mp4": []byte("foreign!")}, fail: map[string]bool{}, headFail: map[string]bool{}, race: map[string][]byte{}, puts: map[string]int{}, checksummed: map[string]bool{}}
	server := httptest.NewServer(fake)
	defer server.Close()
	c, err := r2.New(ctx, r2.Config{AccessKey: "fixture", SecretKey: "fixture", Bucket: "bucket", Endpoint: server.URL})
	if err != nil {
		t.Fatal(err)
	}
	out := filepath.Join(t.TempDir(), "source.mp4")
	if err = fetchRepairOriginal(ctx, c, row, out); err == nil {
		t.Fatal("wrong original accepted")
	}
	if _, err = os.Stat(out); !os.IsNotExist(err) {
		t.Fatal("unverified scratch retained")
	}
	input := filepath.Join(t.TempDir(), "repair.mp4")
	if err = os.WriteFile(input, []byte("foreign!"), 0600); err != nil {
		t.Fatal(err)
	}
	// nil client proves mismatched local bytes fail before any client call.
	if err = putRepairFile(ctx, nil, row, input); err == nil {
		t.Fatal("wrong prehash accepted")
	}
}
