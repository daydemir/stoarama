package main

import (
	"context"
	"encoding/xml"
	"fmt"
	"net/http"
	"net/http/httptest"
	"strconv"
	"strings"
	"sync"
	"testing"

	"github.com/daydemir/stoarama/backend/internal/r2"
	"github.com/jackc/pgx/v5"
)

// keV3FakeR2 answers HEAD, ListMultipartUploads and DeleteObjects for the bucket. status overrides a key's HEAD;
// onDelete runs before a DeleteObjects is answered.
type keV3FakeR2 struct {
	mu       sync.Mutex
	objects  map[string]keV3FakeObject
	status   map[string]int
	deletes  int
	onDelete func(keys []string)
}

type keV3FakeObject struct {
	size          int64
	etag, version string
}

func (f *keV3FakeR2) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	if writeMultipartList(w, r, 0) {
		return
	}
	f.mu.Lock()
	defer f.mu.Unlock()
	if r.Method == http.MethodPost && r.URL.Query().Has("delete") {
		var req struct {
			Objects []struct{ Key string } `xml:"Object"`
		}
		if err := xml.NewDecoder(r.Body).Decode(&req); err != nil {
			w.WriteHeader(http.StatusBadRequest)
			return
		}
		keys := make([]string, len(req.Objects))
		body := "<DeleteResult>"
		for i, o := range req.Objects {
			keys[i] = o.Key
			delete(f.objects, o.Key)
			body += "<Deleted><Key>" + o.Key + "</Key></Deleted>"
		}
		f.deletes++
		if f.onDelete != nil {
			f.onDelete(keys)
		}
		w.Header().Set("Content-Type", "application/xml")
		w.Write([]byte(body + "</DeleteResult>"))
		return
	}
	key := strings.TrimPrefix(r.URL.Path, "/stoarama/")
	if r.Method != http.MethodHead {
		w.WriteHeader(http.StatusMethodNotAllowed)
		return
	}
	if code := f.status[key]; code != 0 {
		w.WriteHeader(code)
		return
	}
	o, ok := f.objects[key]
	if !ok {
		w.WriteHeader(http.StatusNotFound)
		return
	}
	w.Header().Set("Content-Length", strconv.FormatInt(o.size, 10))
	w.Header().Set("ETag", `"`+o.etag+`"`)
	if o.version != "" {
		w.Header().Set("x-amz-version-id", o.version)
	}
	w.WriteHeader(http.StatusOK)
}

// TestKEV3RetireWirePostgres drives keV3Store through the real #797 guard on a migrated schema and a fake R2.
func TestKEV3RetireWirePostgres(t *testing.T) {
	ctx, cfg, exec := keV3Schema(t)
	fake := &keV3FakeR2{objects: map[string]keV3FakeObject{}, status: map[string]int{}}
	srv := httptest.NewServer(fake)
	defer srv.Close()
	t.Setenv("R2_ENDPOINT", srv.URL)
	t.Setenv("R2_ACCESS_KEY_ID", "k")
	t.Setenv("R2_SECRET_ACCESS_KEY", "s")
	t.Setenv("R2_BUCKET", "stoarama")
	t.Setenv("PGHOST", cfg.Host)
	t.Setenv("PGPORT", strconv.Itoa(int(cfg.Port)))
	t.Setenv("PGDATABASE", cfg.Database)
	t.Setenv("PGUSER", cfg.User)
	t.Setenv("PGPASSWORD", cfg.Password)
	t.Setenv("PGSSLMODE", "disable")
	t.Setenv("PGOPTIONS", "-c search_path="+cfg.RuntimeParams["search_path"])
	endpoint := r2.EndpointSHA256(srv.URL)

	// The #797 fence, drained, for this endpoint, and the closed reviewed repair scope.
	for _, table := range []string{"repair_recovery_scope", "repair_recovery_closed", "r2_retirement_writer_fences"} {
		exec("ALTER TABLE " + table + " DISABLE TRIGGER ALL")
	}
	sha := strings.Repeat("a", 64)
	exec(`INSERT INTO repair_recovery_scope(clip_id,bucket,endpoint_sha256,original_key,original_size,original_sha256,
 repaired_key,repaired_size,repaired_sha256,kind)
 SELECT i,'stoarama',$1,'raw/'||i,1,$2,'repaired/raw/'||i,1,$2,'historical_restore' FROM generate_series(1,$3::int) i`,
		endpoint, sha, repairScopeCount)
	exec("INSERT INTO repair_recovery_closed DEFAULT VALUES")
	exec(`INSERT INTO r2_retirement_writer_fences(bucket,endpoint_sha256,activated_at,drain_not_before)
 VALUES('stoarama',$1,now()-interval '9 days',now()-interval '2 days')`, endpoint)

	exec(`INSERT INTO recording_clips(recording_id,storage_destination_id,endpoint,bucket,object_key,size_bytes,fire_at,
 clip_start_at,clip_end_at,display_path) VALUES (70,1,'e','stoarama','managed/k/c.mp4',10,'2026-10-04T14:00:00Z',
 '2026-10-04T14:00:00Z','2026-10-04T14:01:00Z','S7/October/04/c.mp4')`)
	etag := strings.Repeat("a", 32)
	members := []keV3Member{{"managed/k/a.mp4", 10, etag, 7, "2026-10-01", "2026-10-01"},
		{"managed/k/b.mp4", 10, etag, 7, "2026-10-02", "2026-10-02"},
		{"managed/k/eve.mp4", 10, etag, 7, "2026-11-09", "2026-11-09"},
		{"managed/k/c.mp4", 10, etag, 7, "2026-10-04", "2026-10-04"}}
	conn, err := pgx.ConnectConfig(ctx, cfg)
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close(context.Background())
	if err := keV3Record(ctx, conn, members, func(r *keV3Receipt) { r.EndpointSHA = endpoint }); err != nil {
		t.Fatal(err)
	}
	want := map[string]keV3Custody{}
	for _, m := range members {
		want[m.key] = keV3Custody{Key: m.key, Size: m.size, ETag: m.etag}
		fake.objects[m.key] = keV3FakeObject{size: m.size, etag: m.etag}
	}
	fake.objects["managed/k/a.mp4"] = keV3FakeObject{10, strings.Repeat("b", 32), ""} // rewritten since the gate
	fake.objects["managed/k/b.mp4"] = keV3FakeObject{10, etag, "v1"}                  // a versioned object

	live, err := storeFromEnv()
	if err != nil {
		t.Fatal(err)
	}
	live.repairProof = repairScopeProof{verified: true, keys: map[string]bool{}}
	gate, list := strings.Repeat("6", 64), strings.Repeat("7", 64)
	run := func(id string, keys ...string) ([]string, map[string]string, error) {
		return keV3Store{store: live, want: want, run: id, list: list, gate: gate}.DeleteObjects(ctx, keys)
	}
	attempts := func(key string) (n int) {
		t.Helper()
		if err := conn.QueryRow(ctx, `SELECT count(*) FROM ke_v3_retire_attempts a JOIN ke_v3_custody c ON c.id=a.custody_id
 WHERE c.object_key=$1`, key).Scan(&n); err != nil {
			t.Fatal(err)
		}
		return n
	}
	absent := func(key string) (n int) {
		t.Helper()
		if err := conn.QueryRow(ctx, `SELECT count(*) FROM ke_v3_retire_absent x JOIN ke_v3_retire_attempts a ON a.id=x.attempt_id
 JOIN ke_v3_custody c ON c.id=a.custody_id WHERE c.object_key=$1`, key).Scan(&n); err != nil {
			t.Fatal(err)
		}
		return n
	}
	wantErr := func(name string, err error, want string) {
		t.Helper()
		if err == nil || !strings.Contains(err.Error(), want) {
			t.Fatalf("%s: want %q, got %v", name, want, err)
		}
	}

	// A busy NAS day lane refuses before any attempt is written.
	peer, err := pgx.ConnectConfig(ctx, cfg.Copy())
	if err != nil {
		t.Fatal(err)
	}
	defer peer.Close(context.Background())
	if _, err := peer.Exec(ctx, "SELECT pg_advisory_lock(hashtext('nas_cleanup_day_lane'),13)"); err != nil {
		t.Fatal(err)
	}
	_, _, err = run("run-lane-busy", "managed/k/c.mp4")
	wantErr("lane busy", err, "is busy")
	if _, err := peer.Exec(ctx, "SELECT pg_advisory_unlock_all()"); err != nil {
		t.Fatal(err)
	}
	if attempts("managed/k/c.mp4") != 0 || fake.deletes != 0 {
		t.Fatal("a refused admission wrote an attempt or sent a DELETE")
	}

	// The live HEAD under the locks: a rewritten object, or one carrying a version id, is never sent. The attempt
	// stays, so the key is held for good, and a second run refuses it before any attempt.
	_, _, err = run("run-0001", "managed/k/a.mp4")
	wantErr("etag", err, "not its V3 custody object")
	_, _, err = run("run-0001b", "managed/k/b.mp4")
	wantErr("version", err, "not its V3 custody object")
	if fake.deletes != 0 || attempts("managed/k/a.mp4") != 1 || absent("managed/k/a.mp4") != 0 {
		t.Fatal("a mismatched HEAD sent a DELETE or lost its attempt")
	}
	_, _, err = run("run-0002", "managed/k/a.mp4")
	wantErr("retry", err, "attempted_before")

	// The happy path: the attempt is committed before the wire, and only the exact 404 readback records absence.
	fake.onDelete = func(keys []string) {
		var n int
		if err := peer.QueryRow(ctx, `SELECT count(*) FROM ke_v3_retire_attempts WHERE run_id='run-0003'`).Scan(&n); err != nil || n != len(keys) {
			t.Errorf("DELETE sent before its %d attempt rows were committed (%d, %v)", len(keys), n, err)
		}
	}
	deleted, failed, err := run("run-0003", "managed/k/eve.mp4")
	if err != nil || len(deleted) != 1 || len(failed) != 0 || absent("managed/k/eve.mp4") != 1 {
		t.Fatalf("exact custody key not retired: %v %v %v", deleted, failed, err)
	}

	// A readback that is not an exact 404 leaves the key held and reported, never absent.
	fake.onDelete = func(keys []string) { fake.status["managed/k/c.mp4"] = http.StatusInternalServerError }
	deleted, failed, err = run("run-0004", "managed/k/c.mp4")
	if err != nil || !strings.Contains(failed["managed/k/c.mp4"], "held: readback HTTP 500") || absent("managed/k/c.mp4") != 0 {
		t.Fatalf("non-404 readback was not held: %v %v %v", deleted, failed, err)
	}
	unresolved, err := keV3Unresolved(ctx, conn)
	if err != nil || fmt.Sprint(unresolved) != "[managed/k/a.mp4 managed/k/b.mp4 managed/k/c.mp4]" {
		t.Fatalf("unresolved attempts %v %v", unresolved, err)
	}
	if fake.deletes != 2 {
		t.Fatalf("want exactly two DELETEs, got %d", fake.deletes)
	}
}
