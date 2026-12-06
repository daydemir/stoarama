package main

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/aws/smithy-go"
	smithyhttp "github.com/aws/smithy-go/transport/http"
	"github.com/daydemir/stoarama/backend/internal/db"
	"github.com/daydemir/stoarama/backend/internal/r2"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
)

func TestProviderDeleteRequiresLiveFenceBeforeAnyWire(t *testing.T) {
	var calls atomic.Int32
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) { calls.Add(1); t.Error("wire escaped live refusal") }))
	defer srv.Close()
	t.Setenv("R2_ENDPOINT", srv.URL)
	t.Setenv("R2_ACCESS_KEY_ID", "test")
	t.Setenv("R2_SECRET_ACCESS_KEY", "test")
	t.Setenv("R2_BUCKET", "stoarama")
	t.Setenv("PGHOST", "")
	st, err := storeFromEnv()
	if err != nil {
		t.Fatal(err)
	}
	st.repairProof = repairScopeProof{verified: true, keys: map[string]bool{}}
	keys := []string{"managed/ke/approved-raw.mp4", "managed/other.mp4"}
	// Old reviewed artifacts do not provide live admission.
	if _, _, err = st.DeleteObjects(context.Background(), keys); err == nil || !strings.Contains(err.Error(), "PG environment") {
		t.Fatalf("missing DB accepted: %v", err)
	}
	st.wireGuard = nil
	if _, _, err = st.DeleteObjects(context.Background(), keys); err == nil {
		t.Fatal("missing wire guard accepted")
	}
	checked := false
	st.wireGuard = func(_ context.Context, bucket string, got, _ []string, _ func(context.Context) error) error {
		checked = bucket == "stoarama" && len(got) == 2 && got[0] == keys[0] && got[1] == keys[1]
		return errors.New("live exact survivor protected")
	}
	if _, _, err = st.DeleteObjects(context.Background(), keys); err == nil || !checked || calls.Load() != 0 {
		t.Fatal("live batch refusal was not atomic", err)
	}

	st.wireGuard = func(context.Context, string, []string, []string, func(context.Context) error) error { return nil }
	if _, _, err = st.DeleteObjects(context.Background(), keys); err == nil || calls.Load() != 0 {
		t.Fatal("guard without a wire result was not refused", err)
	}
}

// writeMultipartList answers a ListMultipartUploads request with n uploads.
func writeMultipartList(w http.ResponseWriter, r *http.Request, n int) bool {
	if r.Method != http.MethodGet || !r.URL.Query().Has("uploads") {
		return false
	}
	w.Header().Set("Content-Type", "application/xml")
	body := `<ListMultipartUploadsResult><Bucket>stoarama</Bucket><IsTruncated>false</IsTruncated>`
	for i := 0; i < n; i++ {
		body += `<Upload><Key>joined/x.mp4</Key><UploadId>u</UploadId></Upload>`
	}
	w.Write([]byte(body + `</ListMultipartUploadsResult>`))
	return true
}

func TestDeleteRefusesUnknownWritersBeforeTheWire(t *testing.T) {
	var deletes atomic.Int32
	uploads := 1
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if writeMultipartList(w, r, uploads) {
			return
		}
		deletes.Add(1)
		w.WriteHeader(http.StatusInternalServerError)
	}))
	defer srv.Close()
	t.Setenv("R2_ENDPOINT", srv.URL)
	t.Setenv("R2_ACCESS_KEY_ID", "k")
	t.Setenv("R2_SECRET_ACCESS_KEY", "s")
	t.Setenv("R2_BUCKET", "stoarama")
	st, err := storeFromEnv()
	if err != nil {
		t.Fatal(err)
	}
	st.repairProof = repairScopeProof{verified: true, keys: map[string]bool{}}
	guarded := 0
	st.wireGuard = func(ctx context.Context, _ string, _, _ []string, send func(context.Context) error) error {
		guarded++
		return send(ctx)
	}
	if _, _, err := st.DeleteObjects(context.Background(), []string{"joined/a.mp4", "stitch-staging/b.mp4"}); err == nil ||
		!strings.Contains(err.Error(), "ungated writer prefix") || guarded != 0 {
		t.Fatalf("an ungated-prefix key must refuse the batch before admission, got %v", err)
	}
	if _, _, err := st.DeleteObjects(context.Background(), []string{"joined/a.mp4"}); err == nil ||
		!strings.Contains(err.Error(), "multipart uploads have not drained") || deletes.Load() != 0 {
		t.Fatalf("a live multipart upload must refuse before DeleteObjects, got %v", err)
	}
	uploads = 0
	if _, _, err := st.DeleteObjects(context.Background(), []string{"joined/a.mp4"}); err == nil || deletes.Load() != 1 {
		t.Fatalf("with no multipart upload the one DeleteObjects call goes out, got %v", err)
	}
}

func TestPermanentSurvivorExportIgnoresPolicy(t *testing.T) {
	f := writeFile(t, t.TempDir(), "protect.tsv", "r2_survivor_key\tmanaged/ke/approved-raw.mp4\n")
	src, err := newInputSet().file(f)
	if err != nil {
		t.Fatal(err)
	}
	r := &rules{Keys: map[string]keyRule{}, KE: map[int64]bool{}}
	if err = r.loadDBProtect(src); err != nil {
		t.Fatal(err)
	}
	k, ok := r.Keys["managed/ke/approved-raw.mp4"]
	if !ok || k.WindowOnly || k.Class != protectKeepEverything {
		t.Fatalf("permanent hold missing: %+v", k)
	}
}

// Exercise the production SQL and advisory locks against a fresh schema with
// every migration applied. Seeding runs as the superuser with triggers off so
// the fixture can stand in for the closed 5037-row repair scope and an aged
// fence; every CHECK still applies and the guard runs the real functions.
func TestR2PruneLiveWireFencePostgres(t *testing.T) {
	dsn := strings.TrimSpace(os.Getenv("STOARAMA_TEST_DATABASE_URL"))
	if dsn == "" {
		t.Skip("set STOARAMA_TEST_DATABASE_URL")
	}
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Minute)
	defer cancel()
	admin, err := pgxpool.New(ctx, dsn)
	if err != nil {
		t.Fatal("test database unavailable")
	}
	defer admin.Close()
	schema := fmt.Sprintf("r2_wire_guard_%d", time.Now().UnixNano())
	if _, err := admin.Exec(ctx, "CREATE SCHEMA "+schema); err != nil {
		t.Fatal(err)
	}
	defer admin.Exec(context.Background(), "DROP SCHEMA "+schema+" CASCADE")
	cfg, err := pgxpool.ParseConfig(dsn)
	if err != nil {
		t.Fatal(err)
	}
	cfg.ConnConfig.RuntimeParams["search_path"] = schema
	pool, err := pgxpool.NewWithConfig(ctx, cfg)
	if err != nil {
		t.Fatal(err)
	}
	defer pool.Close()
	if err := db.MigrateUp(ctx, pool, filepath.Join("..", "..", "..", "infra", "sql", "migrations")); err != nil {
		t.Fatal(err)
	}
	conn, err := pgx.ConnectConfig(ctx, cfg.ConnConfig)
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close(context.Background())
	peer, err := pgx.ConnectConfig(ctx, cfg.ConnConfig.Copy())
	if err != nil {
		t.Fatal(err)
	}
	defer peer.Close(context.Background())
	exec := func(q string, args ...any) {
		t.Helper()
		if _, err := peer.Exec(ctx, "SET session_replication_role=replica"); err != nil {
			t.Fatal(err)
		}
		if _, err := peer.Exec(ctx, q, args...); err != nil {
			t.Fatal(q, err)
		}
		if _, err := peer.Exec(ctx, "SET session_replication_role=origin"); err != nil {
			t.Fatal(err)
		}
	}
	for _, table := range []string{"repair_recovery_scope", "repair_recovery_closed", "r2_retirement_writer_fences",
		"r2_retirement_writer_operations", "storage_survivor_reservations", "r2_owner_keep_prefixes", "delivery_keep_holds"} {
		exec("ALTER TABLE " + table + " DISABLE TRIGGER ALL")
	}
	endpoint := r2.EndpointSHA256("https://example.r2.cloudflarestorage.com/")
	sha := strings.Repeat("a", 64)
	exec(`INSERT INTO repair_recovery_scope(clip_id,bucket,endpoint_sha256,original_key,original_size,original_sha256,
 repaired_key,repaired_size,repaired_sha256,kind)
 SELECT i,'stoarama',$1,'raw/'||i,1,$2,'repaired/raw/'||i,1,$2,'historical_restore' FROM generate_series(1,$3::int) i`,
		endpoint, sha, repairScopeCount)
	exec("INSERT INTO repair_recovery_closed DEFAULT VALUES")

	keys := []string{"joined/nightly-collation-v2/objects/a.mp4", "joined/nightly-collation-v2/objects/b.mp4"}
	opened := time.Now()
	check := func(want string) {
		t.Helper()
		tx, err := conn.BeginTx(ctx, pgx.TxOptions{IsoLevel: pgx.ReadCommitted})
		if err != nil {
			t.Fatal(err)
		}
		defer tx.Rollback(context.Background())
		err = r2PruneCheckWireFence(ctx, tx, "stoarama", endpoint, opened, keys, nil)
		if want == "" {
			if err != nil {
				t.Fatal("drained exact fence refused:", err)
			}
		} else if err == nil || !strings.Contains(err.Error(), want) {
			t.Fatalf("guard wanted %q, got %v", want, err)
		}
	}
	const notDrained = "writer fence missing, newer than this run, or writers not drained"

	check(notDrained) // no fence: an unfenced bucket never admits a DELETE
	exec(`INSERT INTO r2_retirement_writer_fences(bucket,endpoint_sha256,activated_at,drain_not_before)
 VALUES('stoarama',$1,now()-interval '9 days',now()-interval '2 days')`, strings.Repeat("b", 64))
	check(notDrained) // another endpoint's fence
	exec("UPDATE r2_retirement_writer_fences SET endpoint_sha256=$1,drain_not_before=now()+interval '1 day'", endpoint)
	check(notDrained) // drain window still open
	exec("UPDATE r2_retirement_writer_fences SET drain_not_before=now()-interval '2 days'")
	check("")
	exec("UPDATE r2_retirement_writer_fences SET activated_at=now()")
	check(notDrained) // re-fenced after this run's identity checks began
	exec("UPDATE r2_retirement_writer_fences SET activated_at=now()-interval '9 days'")
	check("")
	exec("INSERT INTO r2_retirement_writer_operations(bucket) VALUES('stoarama')")
	check(notDrained) // an open writer intent
	exec("UPDATE r2_retirement_writer_operations SET completed_at=now()")
	check("")

	// A writer admission in flight holds the shared transition lock.
	busy, err := peer.Begin(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := busy.Exec(ctx, "SELECT pg_advisory_xact_lock_shared(7343226011187)"); err != nil {
		t.Fatal(err)
	}
	check("writer transition in flight")
	if err := busy.Rollback(ctx); err != nil {
		t.Fatal(err)
	}

	// The reviewed repair scope must be exactly the closed 5037 rows.
	exec("DELETE FROM repair_recovery_closed")
	check("reviewed protection scope unavailable")
	exec("INSERT INTO repair_recovery_closed DEFAULT VALUES")
	exec(`INSERT INTO repair_recovery_scope(clip_id,bucket,endpoint_sha256,original_key,original_size,original_sha256,
 repaired_key,repaired_size,repaired_sha256,kind) VALUES(999999,'stoarama',$1,'raw/extra',1,$2,'repaired/raw/extra',1,$2,'historical_restore')`, endpoint, sha)
	check("reviewed protection scope unavailable")
	exec("DELETE FROM repair_recovery_scope WHERE clip_id=999999")
	check("")

	// A hold admission in flight holds a protection lock exclusively.
	for _, lock := range []string{"7343226011103", "7343226011101", "7343226011220"} {
		busy, err := peer.Begin(ctx)
		if err != nil {
			t.Fatal(err)
		}
		if _, err := busy.Exec(ctx, "SELECT pg_advisory_xact_lock("+lock+")"); err != nil {
			t.Fatal(err)
		}
		check("protection admission in flight")
		if err := busy.Rollback(ctx); err != nil {
			t.Fatal(err)
		}
	}

	// A delivery hold or protection metadata change holds the epoch row.
	epoch, err := peer.Begin(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := epoch.Exec(ctx, "SELECT 1 FROM r2_inverse_ke_epoch FOR UPDATE"); err != nil {
		t.Fatal(err)
	}
	check("protection epoch busy")
	if err := epoch.Rollback(ctx); err != nil {
		t.Fatal(err)
	}

	// A concurrent exclusive key admission fails closed before the wire.
	keyLock, err := peer.Begin(ctx)
	if err != nil {
		t.Fatal(err)
	}
	var acquired bool
	if err := keyLock.QueryRow(ctx, "SELECT pg_try_advisory_xact_lock(nas_stitch_r2_hold_lock('stoarama',$1))", keys[1]).Scan(&acquired); err != nil || !acquired {
		t.Fatal("test key lock not acquired", err)
	}
	check("live survivor protection")
	if err := keyLock.Rollback(ctx); err != nil {
		t.Fatal(err)
	}

	// Live holds added after any export refuse the whole batch.
	exec(`INSERT INTO storage_survivor_reservations(store,bucket,endpoint_sha256,location,source_kind,source_id,size_bytes,sha256,etag,manifest_sha256)
 VALUES('r2','stoarama',$1,$2,'collated',1,1,$3,'e',$3)`, endpoint, keys[1], sha)
	check("live survivor protection")
	exec("DELETE FROM storage_survivor_reservations")
	exec("INSERT INTO r2_owner_keep_prefixes(bucket,prefix,decision) VALUES('stoarama','joined/nightly-collation-v2/','test')")
	check("live owner keep: " + keys[0])
	exec("DELETE FROM r2_owner_keep_prefixes")
	exec("INSERT INTO delivery_keep_holds(bucket,object_key,etag,size_bytes,kind) VALUES('stoarama',$1,'e',1,'page')", keys[1])
	check("live page_link hold: " + keys[1])
	exec("DELETE FROM delivery_keep_holds")
	check("")

	// The accepted guard keeps the exclusive transition lock until the wire
	// transaction ends: no writer admission or fence change can slip in.
	wire, err := conn.BeginTx(ctx, pgx.TxOptions{IsoLevel: pgx.ReadCommitted})
	if err != nil {
		t.Fatal(err)
	}
	defer wire.Rollback(context.Background())
	if err := r2PruneCheckWireFence(ctx, wire, "stoarama", endpoint, opened, keys, nil); err != nil {
		t.Fatal(err)
	}
	for _, q := range []string{
		"SELECT pg_try_advisory_lock_shared(7343226011187)",
		"SELECT pg_try_advisory_lock(7343226011103)",
		"SELECT pg_try_advisory_lock(7343226011101)",
		"SELECT pg_try_advisory_lock(7343226011220)",
		"SELECT pg_try_advisory_lock(nas_stitch_r2_hold_lock('stoarama','" + keys[0] + "'))",
	} {
		if err := peer.QueryRow(ctx, q).Scan(&acquired); err != nil || acquired {
			t.Fatal("a writer or hold admission crossed the wire guard: "+q, err)
		}
	}
	// Delivery hold admission's epoch barrier fails fast while the wire holds it.
	barrier, err := peer.Begin(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := barrier.Exec(ctx, "SELECT 1 FROM r2_inverse_ke_epoch FOR UPDATE NOWAIT"); err == nil {
		t.Fatal("a delivery hold admission crossed the wire guard")
	}
	_ = barrier.Rollback(ctx)
	if err := wire.Rollback(ctx); err != nil {
		t.Fatal(err)
	}
	if err := peer.QueryRow(ctx, "SELECT pg_try_advisory_lock_shared(7343226011187)").Scan(&acquired); err != nil || !acquired {
		t.Fatal("the transition lock outlived the wire transaction", err)
	}
	if _, err := peer.Exec(ctx, "SELECT pg_advisory_unlock_shared(7343226011187)"); err != nil {
		t.Fatal(err)
	}
}

// TestLiveHoldQueryPinnedSHAPins the live hold query byte for byte: it is the one statement that runs protect.sql's
// sets at the wire, so a change to it must be a reviewed change with its test pins moved.
func TestLiveHoldQueryPinnedSHA(t *testing.T) {
	const pinned = "1bc1e32ba237d2140a0c817df539763220fa08a0c2dc0a8f07b140fee6465942"
	if got := sha256Hex([]byte(liveHoldQuery)); got != pinned {
		t.Fatalf("the live hold query changed (SHA-256 %s): rerun TestLiveHoldQueryIsKeyDrivenPostgres and "+
			"TestCleanupHoldTwinsPostgres, then set pinned to %s", got, got)
	}
}

func TestLiveHoldQueryCoversEveryExportSet(t *testing.T) {
	if got, want := strings.Count(liveHoldQuery, "SELECT * FROM ("), strings.Count(protectSQL, "COPY ("); got != want || want == 0 {
		t.Fatalf("live hold query runs %d of %d export sets", got, want)
	}
	defer func() {
		if recover() == nil {
			t.Fatal("an unparseable export statement must stop r2prune")
		}
	}()
	mustLiveHoldQuery(protectSQL + "\nCOPY (SELECT 1) TO STDOUT WITH CSV;")
}

// TestMustLiveHoldQueryRefusesBadSources: an export source whose -- wire: twins or COPY sets the live hold check cannot
// run one set per key must stop r2prune at start-up, naming the problem, rather than run a check that admits held keys.
func TestMustLiveHoldQueryRefusesBadSources(t *testing.T) {
	for name, c := range map[string]struct{ src, want string }{
		"orphan twin": {"COPY (SELECT 'x',k FROM t) TO STDOUT;\n-- wire: SELECT 'y',k FROM u\n", "no COPY set selects it"},
		"two twins name one set": {"COPY (SELECT 'x',k FROM t) TO STDOUT;\n-- wire: SELECT 'x',k FROM t\n\n-- wire: SELECT 'x',k FROM t2\n",
			"twins name the set x"},
		"twin arms differ": {"COPY (SELECT 'x',k FROM t) TO STDOUT;\n-- wire: SELECT 'x',k FROM t UNION SELECT 'y',k FROM u\n",
			"unions arms of two names"},
		"copy arms differ": {"COPY (SELECT 'x',k FROM t UNION SELECT 'y',k FROM u) TO STDOUT;\n", "unions arms of two names"},
		// Two COPY sets carry one name: a twin for it could replace only one, so the other would run held-first.
		"twin for a name two sets carry": {"COPY (SELECT 'x',k FROM t) TO STDOUT;\nCOPY (SELECT 'x',k FROM u) TO STDOUT;\n" +
			"-- wire: SELECT 'x',k FROM t WHERE k = ANY($1::text[])\n", "which 2 COPY sets select"},
		// The original body's arms must carry its set's name whatever the twin does.
		"copy body arm of another name beside a twin": {"COPY (SELECT 'x',k FROM t UNION SELECT 'y',k FROM u) TO STDOUT;\n" +
			"-- wire: SELECT 'x',k FROM t WHERE k = ANY($1::text[])\n", "unions arms of two names"},
		// A comment line that means to be a twin but misses the prefix silently drops an arm.
		"mistyped twin prefix":         {"COPY (SELECT 'x',k FROM t) TO STDOUT;\n--wire: SELECT 'x',k FROM t\n", "exact prefix"},
		"mistyped twin prefix spacing": {"COPY (SELECT 'x',k FROM t) TO STDOUT;\n  --  wire: SELECT 'x',k FROM t\n", "exact prefix"},
	} {
		t.Run(name, func(t *testing.T) {
			defer func() {
				got, _ := recover().(string)
				if !strings.Contains(got, c.want) {
					t.Fatalf("want a panic naming %q, got %q", c.want, got)
				}
			}()
			mustLiveHoldQuery(c.src)
			t.Fatalf("mustLiveHoldQuery accepted a source it cannot run")
		})
	}
	// A valid twin replaces its set's COPY body: the live check runs the key-driven form, never the held-first one.
	valid := "COPY (SELECT 'x',k FROM t) TO STDOUT;\n-- wire: SELECT 'x',k FROM t WHERE k = ANY($1::text[])\n"
	q := mustLiveHoldQuery(valid)
	if !strings.Contains(q, "(SELECT 'x',k FROM t WHERE k = ANY($1::text[]))") || strings.Contains(q, "(SELECT 'x',k FROM t) q(s,k)") {
		t.Fatalf("the twin did not replace its COPY body: %s", q)
	}
}

// TestWireRefusalReducesSDKError pins the one refusal shape an AWS SDK error may produce: its HTTP status and smithy
// code, and never the SDK's own message, which carries the request's endpoint.
func TestWireRefusalReducesSDKError(t *testing.T) {
	const marker = "secret-endpoint-marker-xyz"
	sdk := &smithyhttp.ResponseError{
		Response: &smithyhttp.Response{Response: &http.Response{StatusCode: http.StatusServiceUnavailable}},
		Err:      &smithy.GenericAPIError{Code: "SlowDown", Message: marker + " https://account.r2.cloudflarestorage.com"},
	}
	// Wrapped as the SDK wraps it: an OperationError around the response error.
	err := wireRefusalOrPass("KE V3 DeleteObjects", &smithy.OperationError{ServiceID: "S3", OperationName: "DeleteObjects", Err: sdk})
	want := "KE V3 DeleteObjects (HTTP 503 SlowDown)"
	if err == nil || err.Error() != want || strings.Contains(err.Error(), marker) {
		t.Fatalf("got %v, want %s", err, want)
	}
	// A deliberate refusal keeps its text, and a bare API error without a response still names its code.
	var blocked wireBlocked
	if err := wireRefusalOrPass("outer", wireBlocked{msg: "our own reason"}); !errors.As(err, &blocked) || blocked.msg != "outer: our own reason" {
		t.Fatalf("a deliberate refusal was reduced: %v", err)
	}
	if got := wireRefusal("x", &smithy.GenericAPIError{Code: "NoSuchKey"}).Error(); got != "x (NoSuchKey)" {
		t.Fatalf("an API error without a response: %q", got)
	}
	// A plain error names no cause at all.
	if got := wireRefusal("x", errors.New(marker)).Error(); got != "x" || strings.Contains(got, marker) {
		t.Fatalf("a plain error's refusal: %q", got)
	}
}
