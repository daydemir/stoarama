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
	"time"

	"github.com/daydemir/stoarama/backend/internal/r2"
	"github.com/jackc/pgx/v5"
)

// keV3FakeR2 answers HEAD, ListMultipartUploads and DeleteObjects for the bucket. status overrides a key's HEAD;
// onDelete runs before a DeleteObjects is answered; deleteStatus and deleteBody, when set, answer every DeleteObjects
// with that HTTP status and body instead of a result.
type keV3FakeR2 struct {
	mu           sync.Mutex
	objects      map[string]keV3FakeObject
	status       map[string]int
	deletes      int
	uploads      int
	errKeys      map[string]bool // answered as per-key errors although deleted
	deleteStatus int
	deleteBody   string
	onDelete     func(keys []string)
	onHead       func()
	reg          *keV3RegistryFake
}

type keV3FakeObject struct {
	size          int64
	etag, version string
}

func (f *keV3FakeR2) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	if writeMultipartList(w, r, f.uploads) || (f.reg != nil && f.reg.serve(w, r)) {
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
		f.deletes++
		if f.deleteStatus != 0 {
			// An SDK-level failure: the provider answers an S3 error, not a DeleteResult, so nothing is deleted.
			if f.onDelete != nil {
				f.onDelete(nil)
			}
			w.Header().Set("Content-Type", "application/xml")
			w.WriteHeader(f.deleteStatus)
			w.Write([]byte(f.deleteBody))
			return
		}
		keys := make([]string, len(req.Objects))
		body := "<DeleteResult>"
		for i, o := range req.Objects {
			keys[i] = o.Key
			delete(f.objects, o.Key)
			if f.errKeys[o.Key] {
				body += "<Error><Key>" + o.Key + "</Key><Code>InternalError</Code><Message>x</Message></Error>"
				continue
			}
			body += "<Deleted><Key>" + o.Key + "</Key></Deleted>"
		}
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
	if f.onHead != nil {
		f.onHead()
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

// keV3RetireHarness is one recorded custody key and the live store over it, with the fence, freeze and registry chain
// a v3-custody wire run needs. run sends one batch through keV3Store exactly as retire --basis v3-custody does.
type keV3RetireHarness struct {
	ctx  context.Context
	conn *pgx.Conn
	live store
	reg  keV3Registry
	key  string
	etag string
	want map[string]keV3Custody
	fake *keV3FakeR2
}

func newKEV3RetireHarness(t *testing.T, ctx context.Context, cfg *pgx.ConnConfig, exec func(string, ...any),
	key string, fake *keV3FakeR2, srvURL string) *keV3RetireHarness {
	t.Helper()
	endpoint := r2.EndpointSHA256(srvURL)
	keV3Fence(exec, endpoint)
	conn, err := pgx.ConnectConfig(ctx, cfg)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { conn.Close(context.Background()) })
	var pinned string
	if err := conn.QueryRow(ctx, "SELECT generation FROM gss_public_generation_pin WHERE singleton").Scan(&pinned); err != nil {
		t.Fatal(err)
	}
	keV3RegistryChain(t, fake.reg, pinned)
	keV3Freeze(t, exec, fake.reg, pinned)
	e := strings.Repeat("a", 32)
	if err := keV3Record(ctx, conn, []keV3Member{{key, 10, e, 7, "2026-11-09", "2026-11-09"}}, func(r *keV3Receipt) {
		r.EndpointSHA, r.ReceiptSHA, r.VerifiedAt = endpoint, strings.Repeat("5", 64), time.Now().Add(-time.Hour)
	}); err != nil {
		t.Fatal(err)
	}
	fake.objects[key] = keV3FakeObject{size: 10, etag: e}
	live, err := storeFromEnv()
	if err != nil {
		t.Fatal(err)
	}
	live.repairProof = repairScopeProof{verified: true, keys: map[string]bool{}}
	reg, err := keV3ReadRegistry(ctx, live.s3, live.bucket)
	if err != nil {
		t.Fatal(err)
	}
	return &keV3RetireHarness{ctx: ctx, conn: conn, live: live, reg: reg, key: key, etag: e, fake: fake,
		want: map[string]keV3Custody{key: {Key: key, Size: 10, ETag: e}}}
}

// run sends the harness key through the live v3-custody wire as run runID.
func (h *keV3RetireHarness) run(runID string) ([]string, map[string]string, error) {
	return h.store("run"+runID).DeleteObjects(h.ctx, []string{h.key})
}

// store is the v3-custody store over the harness key's batch, as retire --basis v3-custody builds it.
func (h *keV3RetireHarness) store(runID string) keV3Store {
	fresh := keV3Gate{ReceiptSHA: strings.Repeat("5", 64), StatReceiptSHA: keV3TestStat, StatVerifiedAt: time.Now()}
	return keV3Store{store: h.live, want: h.want, gate: fresh, maxAge: keV3GateMaxAge, run: runID,
		list: strings.Repeat("7", 64), reg: h.reg}
}

// attempts and absent count the harness key's attempt and absence rows.
func (h *keV3RetireHarness) count(q string) (n int) {
	if err := h.conn.QueryRow(h.ctx, q+" WHERE c.object_key=$1", h.key).Scan(&n); err != nil {
		return -1
	}
	return n
}

// keV3HarnessStore adapts a harness's v3-custody store to retireRows' objectStore.
type keV3HarnessStore struct{ harness keV3Store }

// Bucket, HeadObject and DeleteObjects delegate to the harness's store.
func (s *keV3HarnessStore) Bucket() string { return s.harness.bucket }

func (s *keV3HarnessStore) HeadObject(ctx context.Context, key string) (int64, string, error) {
	return s.harness.HeadObject(ctx, key)
}

func (s *keV3HarnessStore) DeleteObjects(ctx context.Context, keys []string) ([]string, map[string]string, error) {
	return s.harness.DeleteObjects(ctx, keys)
}

// TestKEV3DeleteObjectsReducesSDKErrorPostgres: a DeleteObjects the provider answers with an S3 error never puts the
// SDK's text (here, a unique marker in the error message) into the returned refusal or the ledger's Detail. Only the
// fixed parts survive: the operation, the HTTP status and the smithy code, and nothing is recorded deleted.
func TestKEV3DeleteObjectsReducesSDKErrorPostgres(t *testing.T) {
	ctx, cfg, exec := keV3Schema(t)
	fake := &keV3FakeR2{objects: map[string]keV3FakeObject{}, status: map[string]int{}, reg: newKEV3RegistryFake()}
	srv := httptest.NewServer(fake)
	defer srv.Close()
	t.Setenv("R2_ENDPOINT", srv.URL)
	t.Setenv("R2_ACCESS_KEY_ID", "k")
	t.Setenv("R2_SECRET_ACCESS_KEY", "s")
	t.Setenv("R2_BUCKET", "stoarama")
	keV3PGEnv(t, cfg)
	h := newKEV3RetireHarness(t, ctx, cfg, exec, "managed/k/eve.mp4", fake, srv.URL)
	const marker = "secret-endpoint-marker-xyz"
	fake.deleteStatus = http.StatusServiceUnavailable
	fake.deleteBody = `<Error><Code>SlowDown</Code><Message>` + marker + ` https://account.r2.cloudflarestorage.com/stoarama</Message></Error>`
	_, _, err := h.run("run-sdk-00001")
	if err == nil || !strings.Contains(err.Error(), "HTTP 503") || !strings.Contains(err.Error(), "SlowDown") ||
		strings.Contains(err.Error(), marker) {
		t.Fatalf("an SDK DeleteObjects error's refusal: %v", err)
	}
	// Nothing is recorded deleted: no attempt is resolved, and the readback still finds the object.
	if n := h.count(`SELECT count(*) FROM ke_v3_retire_absent x JOIN ke_v3_retire_attempts a ON a.id=x.attempt_id
 JOIN ke_v3_custody c ON c.id=a.custody_id`); n != 0 {
		t.Fatalf("an SDK DeleteObjects error recorded %d keys absent", n)
	}
	if _, ok := fake.objects[h.key]; !ok {
		t.Fatal("an SDK DeleteObjects error lost the object")
	}
	// The ledger row's Detail is reduced the same way: retireRows records err.Error() for every key of the batch. The
	// first run's attempt row is dropped (as a fixture, with triggers off) so the second run reaches the wire again.
	exec("ALTER TABLE ke_v3_retire_attempts DISABLE TRIGGER ALL")
	exec("DELETE FROM ke_v3_retire_attempts")
	exec("ALTER TABLE ke_v3_retire_attempts ENABLE TRIGGER ALL")
	rows := []retireRow{{Key: h.key, Size: 10}}
	st := &keV3HarnessStore{harness: h.store("run-sdk-ledger")}
	var recorded []ledgerRow
	err = retireRows(ctx, st, rows, map[string]int64{h.key: 10}, nil, nil, 0, 10, func(out []ledgerRow) error { recorded = out; return nil })
	if err == nil {
		t.Fatal("a batch whose DeleteObjects failed was reported as sent")
	}
	if len(recorded) != 1 || recorded[0].Outcome != outcomeFailed || !strings.Contains(recorded[0].Detail, "HTTP 503") ||
		strings.Contains(recorded[0].Detail, marker) {
		t.Fatalf("the retire ledger's detail for an SDK DeleteObjects error: %+v", recorded)
	}
}

// TestKEV3AbsentRecordReducesCommitErrorPostgres: readback's absence record runs in one BeginTxFunc, so a failure at
// COMMIT (a DEFERRABLE INITIALLY DEFERRED constraint trigger) is reduced too: the SQLSTATE reaches the ledger Detail and
// the error, never the text the database raised.
func TestKEV3AbsentRecordReducesCommitErrorPostgres(t *testing.T) {
	ctx, cfg, exec := keV3Schema(t)
	fake := &keV3FakeR2{objects: map[string]keV3FakeObject{}, status: map[string]int{}, reg: newKEV3RegistryFake()}
	srv := httptest.NewServer(fake)
	defer srv.Close()
	t.Setenv("R2_ENDPOINT", srv.URL)
	t.Setenv("R2_ACCESS_KEY_ID", "k")
	t.Setenv("R2_SECRET_ACCESS_KEY", "s")
	t.Setenv("R2_BUCKET", "stoarama")
	keV3PGEnv(t, cfg)
	// eve.mp4 is a keep-everything key outside every live window, so it can enter custody and reach the wire.
	h := newKEV3RetireHarness(t, ctx, cfg, exec, "managed/k/eve.mp4", fake, srv.URL)
	// The DELETE succeeds and the readback answers an exact 404, so the absence record is the one statement left to
	// run; its constraint trigger raises only when the transaction commits.
	const marker = "commit-marker-xyz"
	exec(`CREATE FUNCTION keV3_absent_commit_raises() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN RAISE EXCEPTION '` + marker + `'; END $$`)
	exec(`CREATE CONSTRAINT TRIGGER keV3_absent_commit_raises AFTER INSERT ON ke_v3_retire_absent
 DEFERRABLE INITIALLY DEFERRED FOR EACH ROW EXECUTE FUNCTION keV3_absent_commit_raises()`)
	rows := []retireRow{{Key: h.key, Size: 10}}
	var recorded []ledgerRow
	err := retireRows(ctx, &keV3HarnessStore{harness: h.store("run-absent-ledger")}, rows, map[string]int64{h.key: 10}, nil, nil, 0, 10,
		func(out []ledgerRow) error { recorded = out; return nil })
	if err == nil || !strings.Contains(err.Error(), "SQLSTATE P0001") || strings.Contains(err.Error(), marker) {
		t.Fatalf("an absence record whose commit raised: %v", err)
	}
	if len(recorded) != 1 || recorded[0].Outcome != outcomeFailed ||
		!strings.Contains(recorded[0].Detail, "SQLSTATE P0001") || strings.Contains(recorded[0].Detail, marker) {
		t.Fatalf("the retire ledger's detail for a raising absence record: %+v", recorded)
	}
}

// TestKEV3RetireWirePostgres drives keV3Store through the real #797 guard on a migrated schema and a fake R2.
func TestKEV3RetireWirePostgres(t *testing.T) {
	ctx, cfg, exec := keV3Schema(t)
	fake := &keV3FakeR2{objects: map[string]keV3FakeObject{}, status: map[string]int{}, reg: newKEV3RegistryFake()}
	srv := httptest.NewServer(fake)
	defer srv.Close()
	t.Setenv("R2_ENDPOINT", srv.URL)
	t.Setenv("R2_ACCESS_KEY_ID", "k")
	t.Setenv("R2_SECRET_ACCESS_KEY", "s")
	t.Setenv("R2_BUCKET", "stoarama")
	keV3PGEnv(t, cfg)
	endpoint := r2.EndpointSHA256(srv.URL)
	keV3Fence(exec, endpoint)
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
	recorded, recordedAt := strings.Repeat("5", 64), time.Now().Add(-time.Hour)
	if err := keV3Record(ctx, conn, members, func(r *keV3Receipt) {
		r.EndpointSHA, r.ReceiptSHA, r.VerifiedAt = endpoint, recorded, recordedAt
	}); err != nil {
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
	fresh := keV3Gate{ReceiptSHA: recorded, StatReceiptSHA: keV3TestStat, StatVerifiedAt: time.Now()}
	list := strings.Repeat("7", 64)
	var pinned string
	if err := conn.QueryRow(ctx, "SELECT generation FROM gss_public_generation_pin WHERE singleton").Scan(&pinned); err != nil {
		t.Fatal(err)
	}
	keV3RegistryChain(t, fake.reg, pinned)
	keV3Freeze(t, exec, fake.reg, pinned)
	reg, err := keV3ReadRegistry(ctx, live.s3, live.bucket)
	if err != nil {
		t.Fatal(err)
	}
	runReg := func(gate keV3Gate, reg keV3Registry, id string, keys ...string) ([]string, map[string]string, error) {
		return keV3Store{store: live, want: want, gate: gate, maxAge: keV3GateMaxAge, run: id, list: list, reg: reg}.DeleteObjects(ctx, keys)
	}
	runWith := func(gate keV3Gate, id string, keys ...string) ([]string, map[string]string, error) {
		return runReg(gate, reg, id, keys...)
	}
	run := func(id string, keys ...string) ([]string, map[string]string, error) {
		return runWith(fresh, id, keys...)
	}
	count := func(q, key string) (n int) {
		t.Helper()
		if err := conn.QueryRow(ctx, q, key).Scan(&n); err != nil {
			t.Fatal(err)
		}
		return n
	}
	attempts := func(key string) int {
		return count(`SELECT count(*) FROM ke_v3_retire_attempts a JOIN ke_v3_custody c ON c.id=a.custody_id
 WHERE c.object_key=$1`, key)
	}
	absent := func(key string) int {
		return count(`SELECT count(*) FROM ke_v3_retire_absent x JOIN ke_v3_retire_attempts a ON a.id=x.attempt_id
 JOIN ke_v3_custody c ON c.id=a.custody_id WHERE c.object_key=$1`, key)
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

	// The gate is custody's MD5 receipt with a stat receipt within its age and newer than the one custody was recorded
	// under (J5): an MD5 receipt of any age retires once its stat refresh is newer.
	stat := func(md5, sha string, at time.Time) keV3Gate {
		return keV3Gate{ReceiptSHA: md5, StatReceiptSHA: sha, StatVerifiedAt: at}
	}
	_, _, err = runWith(stat(recorded, keV3TestStat, time.Now().Add(-25*time.Hour)), "run-stale", "managed/k/c.mp4")
	wantErr("stale stat receipt", err, "is not within")
	_, _, err = runWith(stat(recorded, keV3TestStat, time.Now().Add(time.Hour)), "run-future", "managed/k/c.mp4")
	wantErr("future stat receipt", err, "is not within")
	_, _, err = runWith(stat(strings.Repeat("6", 64), keV3TestStat, time.Now()), "run-other-md5", "managed/k/c.mp4")
	wantErr("another MD5 receipt", err, "gate_not_custody_receipt")
	_, _, err = runWith(stat(recorded, keV3RecordStat, time.Now()), "run-reused", "managed/k/c.mp4")
	wantErr("record stat receipt reused", err, "gate_not_newer_than_custody")
	_, _, err = runWith(stat(recorded, keV3TestStat, recordedAt.Add(time.Minute)), "run-older", "managed/k/c.mp4")
	wantErr("stat receipt older than custody's", err, "gate_not_newer_than_custody")

	// The exact HEAD comes before the attempt: a rewritten object, or one carrying a version id, burns no key.
	_, _, err = run("run-0001", "managed/k/a.mp4")
	wantErr("etag", err, "not its V3 custody object")
	_, _, err = run("run-0001b", "managed/k/b.mp4")
	wantErr("version", err, "not its V3 custody object")
	for _, k := range []string{"managed/k/a.mp4", "managed/k/b.mp4", "managed/k/c.mp4"} {
		if attempts(k) != 0 {
			t.Fatalf("a refused admission wrote an attempt for %s", k)
		}
	}
	if fake.deletes != 0 {
		t.Fatal("a refused admission sent a DELETE")
	}

	// An open multipart upload, or a gate that ages out while the HEADs run, refuses before any attempt.
	fake.uploads = 1
	_, _, err = run("run-0002", "managed/k/c.mp4")
	wantErr("multipart", err, "refused before its attempt: R2 multipart uploads have not drained")
	fake.uploads = 0
	fake.onHead = func() { clock = func() time.Time { return time.Now().Add(48 * time.Hour) } }
	_, _, err = run("run-0002b", "managed/k/c.mp4")
	wantErr("aged during HEAD", err, "is not within")
	fake.onHead, clock = nil, time.Now
	// A gate still fresh now but due to age out before the wire's clock runs out is refused before its attempt too.
	_, _, err = keV3Store{store: live, want: want, gate: fresh, maxAge: 20 * time.Second, run: "run-0002c", list: list, reg: reg}.
		DeleteObjects(ctx, []string{"managed/k/c.mp4"})
	wantErr("ages out on the wire", err, "refused before its attempt: gate stat receipt verified")
	// The served set is the pinned registry the run read, under the frozen tuple: a registry read at another
	// generation, current.json moved since the read, or a pin or freeze row a writer holds refuses before any attempt.
	moved := reg
	moved.Live = strings.Repeat("f", 32)
	_, _, err = runReg(fresh, moved, "run-0002d", "managed/k/c.mp4")
	wantErr("pin moved", err, "the freeze names generation "+pinned)
	fake.reg.generation(t, strings.Repeat("6", 32), pinned, 7, "joined/new.mp4")
	fake.reg.current(strings.Repeat("6", 32))
	_, _, err = run("run-0002f", "managed/k/c.mp4")
	wantErr("published", err, "not the "+reg.ETag+" this run read")
	fake.reg.current(pinned)
	for _, row := range []string{"gss_public_generation_pin WHERE singleton", "publication_freeze"} {
		lockTx, err := peer.Begin(ctx)
		if err != nil {
			t.Fatal(err)
		}
		if _, err := lockTx.Exec(ctx, "SELECT 1 FROM "+row+" FOR UPDATE"); err != nil {
			t.Fatal(err)
		}
		_, _, err = run("run-0002e", "managed/k/c.mp4")
		wantErr(row+" busy", err, "publication freeze unproven")
		if err := lockTx.Rollback(ctx); err != nil {
			t.Fatal(err)
		}
	}
	if attempts("managed/k/c.mp4") != 0 || fake.deletes != 0 {
		t.Fatal("a refusal after the HEADs wrote an attempt or sent a DELETE")
	}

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
	// A per-key wire error whose readback is an exact 404 is recorded deleted, in the database and the ledger.
	fake.objects["managed/k/b.mp4"] = keV3FakeObject{size: 10, etag: etag}
	fake.errKeys = map[string]bool{"managed/k/b.mp4": true}
	deleted, failed, err = run("run-0006", "managed/k/b.mp4")
	if err != nil || fmt.Sprint(deleted) != "[managed/k/b.mp4]" || len(failed) != 0 || absent("managed/k/b.mp4") != 1 {
		t.Fatalf("readback 404 after a per-key error: %v %v %v", deleted, failed, err)
	}
	fake.errKeys = nil
	fake.objects["managed/k/eve.mp4"] = keV3FakeObject{size: 10, etag: etag} // even if it came back, never twice
	_, _, err = run("run-0005", "managed/k/eve.mp4")
	wantErr("retry", err, "attempted_before")

	// A readback that is not an exact 404 leaves the key held and reported, never absent.
	fake.onDelete = func(keys []string) { fake.status["managed/k/c.mp4"] = http.StatusInternalServerError }
	deleted, failed, err = run("run-0004", "managed/k/c.mp4")
	if err != nil || !strings.Contains(failed["managed/k/c.mp4"], "held: readback HTTP 500") || absent("managed/k/c.mp4") != 0 {
		t.Fatalf("non-404 readback was not held: %v %v %v", deleted, failed, err)
	}
	unresolved, err := keV3Unresolved(ctx, conn)
	if err != nil || len(unresolved) != 1 || unresolved[0].Key != "managed/k/c.mp4" || unresolved[0].Run != "run-0004" ||
		unresolved[0].Endpoint != endpoint {
		t.Fatalf("unresolved attempts %+v %v", unresolved, err)
	}
	if fake.deletes != 3 {
		t.Fatalf("want exactly three DELETEs, got %d", fake.deletes)
	}

	// Reconcile: HEAD only, only bucket stoarama on the custody's own endpoint, under the wire's locks.
	delete(fake.status, "managed/k/c.mp4") // the object is gone: HEAD now answers 404
	d := t.TempDir()
	t.Setenv("R2_BUCKET", "other")
	wantErr("wrong bucket", runKEV3Reconcile(ctx, []string{"--out", d + "/bucket", "--apply"}), "only bucket stoarama")
	t.Setenv("R2_BUCKET", "stoarama")
	other := httptest.NewServer(&keV3FakeR2{objects: map[string]keV3FakeObject{}, status: map[string]int{}})
	defer other.Close()
	t.Setenv("R2_ENDPOINT", other.URL)
	wantErr("wrong endpoint", runKEV3Reconcile(ctx, []string{"--out", d + "/endpoint", "--apply"}), "another endpoint")
	t.Setenv("R2_ENDPOINT", srv.URL)
	if _, err := peer.Exec(ctx, "SELECT pg_advisory_lock(hashtext('nas_cleanup_day_lane'),13)"); err != nil {
		t.Fatal(err)
	}
	wantErr("racing a wire", runKEV3Reconcile(ctx, []string{"--out", d + "/locked", "--apply"}), "busy")
	if _, err := peer.Exec(ctx, "SELECT pg_advisory_unlock_all()"); err != nil {
		t.Fatal(err)
	}
	if err := runKEV3Reconcile(ctx, []string{"--out", d + "/dry"}); err != nil || absent("managed/k/c.mp4") != 0 {
		t.Fatalf("dry reconcile recorded: %v", err)
	}
	if err := runKEV3Reconcile(ctx, []string{"--out", d + "/apply", "--apply"}); err != nil || absent("managed/k/c.mp4") != 1 {
		t.Fatalf("exact 404 not reconciled: %v", err)
	}
	if fake.deletes != 3 {
		t.Fatal("reconcile sent a DELETE")
	}

	// 2a: keys whose day units the record waived (nas_terminal) leave through the same wire; a day re-enrolled since
	// the record adds a unit no waiver covers, and that key refuses before its attempt.
	exec(`INSERT INTO nas_cleanup_day_plans(id,account_id,connection_id,label,policy_sha256,plan_sha256,units,files,bytes,mode)
 VALUES (3,47,13,'kev3-again','bcc670a34024c2f8e2ba3df2566397f370d03e93ff33a7bb828c4b83eb123393',$1,1,1,10,'retired')`, strings.Repeat("f", 64))
	var waived []keV3Member
	for i, day := range []string{"06", "07"} {
		key := "managed/k/w" + day + ".mp4"
		exec(`INSERT INTO recording_clips(recording_id,storage_destination_id,endpoint,bucket,object_key,size_bytes,fire_at,
 clip_start_at,clip_end_at,display_path) VALUES (70,1,'e','stoarama',$1,10,$2::timestamptz,$2::timestamptz,$2::timestamptz+interval '1 minute',$3)`,
			key, "2026-10-"+day+"T14:00:00Z", "S7/October/"+day+"/w"+day+".mp4")
		u := keV3BaseUnit("S7/October/"+day, "w"+day+".mp4")
		u.day = "2026-10-" + day
		keV3AddUnit(exec, 20+i, u)
		waived = append(waived, keV3Member{key, 10, etag, 7, u.day, u.day})
		want[key] = keV3Custody{Key: key, Size: 10, ETag: etag}
		fake.objects[key] = keV3FakeObject{size: 10, etag: etag}
	}
	if err := keV3Record(ctx, conn, waived, func(r *keV3Receipt) {
		r.EndpointSHA, r.ReceiptSHA, r.VerifiedAt, r.Classes = endpoint, strings.Repeat("4", 64), recordedAt, keV3Classes{keV3NASTerminal}
	}); err != nil {
		t.Fatal(err)
	}
	again := keV3BaseUnit("S7/October/07", "w07.mp4")
	again.plan, again.day, again.state = 3, "2026-10-07", "retired"
	keV3AddUnit(exec, 22, again)
	fake.onDelete = nil
	second := stat(strings.Repeat("4", 64), keV3TestStat, time.Now())
	_, _, err = runWith(second, "run-0007", "managed/k/w07.mp4")
	wantErr("re-enrolled day", err, "refused before its attempt: day_unit")
	deleted, failed, err = runWith(second, "run-0008", "managed/k/w06.mp4")
	if err != nil || fmt.Sprint(deleted) != "[managed/k/w06.mp4]" || len(failed) != 0 || absent("managed/k/w06.mp4") != 1 ||
		attempts("managed/k/w07.mp4") != 0 || fake.deletes != 4 {
		t.Fatalf("waived key not retired: %v %v %v (deletes %d)", deleted, failed, err, fake.deletes)
	}
	// Phase-1/2a custody has no stat baseline: it never retires, whatever the gate.
	exec("ALTER TABLE ke_v3_receipts DISABLE TRIGGER ke_v3_receipts_rows")
	exec(`UPDATE ke_v3_receipts SET stat_receipt_sha256=NULL, stat_walk_sha256=NULL, stat_verified_at=NULL WHERE receipt_sha256=$1`, second.ReceiptSHA)
	exec("ALTER TABLE ke_v3_receipts ENABLE ALWAYS TRIGGER ke_v3_receipts_rows")
	_, _, err = runWith(second, "run-0009", "managed/k/w07.mp4")
	wantErr("no stat baseline", err, "custody_has_no_stat_baseline")

	// Review K7 (G12): the end-of-batch tripwire passes only while the freeze row, the pin and current.json are the
	// tuple this run read; a generation, a freeze ETag or a publication that moved stops the run loudly.
	trip := keV3Store{store: live, want: want, gate: fresh, maxAge: keV3GateMaxAge, run: "run-trip", list: list, reg: reg}
	if err := trip.tripwire(ctx); err != nil {
		t.Fatalf("tripwire on the unchanged tuple: %v", err)
	}
	for name, edit := range map[string]func(*keV3Registry){
		"another generation": func(r *keV3Registry) { r.Live = strings.Repeat("f", 32) },
		"another ETag":       func(r *keV3Registry) { r.ETag = strings.Repeat("e", 32) },
	} {
		moved := trip
		edit(&moved.reg)
		wantErr("tripwire: "+name, moved.tripwire(ctx), "KE V3 TRIPWIRE")
	}
	fake.reg.current(strings.Repeat("6", 32))
	wantErr("tripwire: published", trip.tripwire(ctx), "KE V3 TRIPWIRE")
	fake.reg.current(pinned)
	if err := trip.tripwire(ctx); err != nil {
		t.Fatalf("tripwire after current.json returned: %v", err)
	}
	exec(`ALTER TABLE publication_freeze DISABLE TRIGGER publication_freeze_rows`)
	exec(`DELETE FROM publication_freeze`)
	wantErr("tripwire: no freeze row", trip.tripwire(ctx), "KE V3 TRIPWIRE")
}
