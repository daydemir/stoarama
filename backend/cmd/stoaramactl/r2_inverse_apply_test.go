package main

import (
	"context"
	"crypto/x509"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"syscall"
	"testing"
	"time"

	"github.com/aws/smithy-go"
	"github.com/daydemir/stoarama/backend/internal/api"
	"github.com/daydemir/stoarama/backend/internal/db"
	"github.com/daydemir/stoarama/backend/internal/r2"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/jackc/pgx/v5/pgxpool"
)

type inverseFakeStore struct {
	endpointSHA string
	mu          sync.Mutex
	objects     map[string]r2.ObjectInfo
	calls       int
	lost        bool
	delay       time.Duration
	// wire sets how the loopback SDK server answers a DELETE of a key: "eof"
	// closes the connection after reading it, "403"/"503" answer completely,
	// "503-truncated" cuts the error body, "slow" never answers in time.
	wire map[string]string
	// onDelete runs on the server for every DELETE before it answers, and
	// onAnswered after the answer (or the dropped connection) is sent.
	onDelete, onAnswered func(string)
	// onHead picks how the loopback server answers a HEAD: "slow" never
	// answers in time, "503" and "429" fail it, "429-retry-after" asks for a
	// ten-minute wait, "redirect" sends it to a missing key, anything else
	// answers normally.
	onHead       func(string) string
	beforeHead   func(context.Context, string) error
	beforeDelete func(string) error
	// headWithoutSHA omits the optional SHA-256 metadata from loopback HEADs.
	headWithoutSHA bool
}

func (s *inverseFakeStore) setLost(lost bool)      { s.mu.Lock(); defer s.mu.Unlock(); s.lost = lost }
func (s *inverseFakeStore) Bucket() string         { return "stoarama" }
func (s *inverseFakeStore) EndpointSHA256() string { return s.endpointSHA }
func (s *inverseFakeStore) ListPrefix(context.Context, string, int, func(r2.ObjectInfo) error) error {
	return errors.New("apply must not relist")
}
func (s *inverseFakeStore) RequireNoMultipartOutsideStitchStaging(
	context.Context, func(context.Context, string, string) (bool, error),
) error {
	return nil
}
func (s *inverseFakeStore) Head(ctx context.Context, key string) (r2.ObjectHead, error) {
	if s.delay > 0 {
		select {
		case <-time.After(s.delay):
		case <-ctx.Done():
			return r2.ObjectHead{}, ctx.Err()
		}
	}
	if s.beforeHead != nil {
		if err := s.beforeHead(ctx, key); err != nil {
			return r2.ObjectHead{}, err
		}
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	o, ok := s.objects[key]
	if !ok {
		return r2.ObjectHead{}, &smithy.GenericAPIError{Code: "NotFound"}
	}
	// Like R2, HEAD reports Last-Modified as an HTTP date in whole seconds.
	return r2.ObjectHead{ETag: o.ETag, SizeBytes: o.SizeBytes, LastModified: o.LastModified.Truncate(time.Second)}, nil
}
func (s *inverseFakeStore) confirmAbsent(ctx context.Context, key string) error {
	_, err := s.Head(ctx, key)
	return inverseAbsence(err)
}
func (s *inverseFakeStore) deleteOnce(ctx context.Context, authority *inverseDeleteAuthority) error {
	key := authority.binding.Key
	if err := authority.requireWire(ctx, s.Bucket(), s.EndpointSHA256()); err != nil {
		return err
	}
	if authority.gate.isClosed() {
		return errInverseAdmissionClosed
	}
	if s.beforeDelete != nil {
		if err := s.beforeDelete(key); err != nil {
			return err
		}
	}
	if s.delay > 0 {
		select {
		case <-time.After(s.delay):
		case <-ctx.Done():
			return ctx.Err()
		}
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	s.calls++
	delete(s.objects, key)
	if s.lost {
		return fmt.Errorf("%w: lost response", errInverseWireAmbiguous)
	}
	return nil
}

// waitFor bounds a test barrier: a schedule that never reaches it fails the
// test instead of hanging it.
func waitFor(t *testing.T, ch <-chan struct{}, what string) {
	select {
	case <-ch:
	case <-time.After(10 * time.Second):
		t.Errorf("timed out waiting for %s", what)
	}
}

func TestR2InverseExecutorLifecycle(t *testing.T) {
	ctx := context.Background()
	schemaPool := joinedPurgeTestPool(t, "inverse_apply")
	workerConfig := schemaPool.Config()
	workerConfig.MaxConns = 20
	workerConfig.MinConns = 2
	pool, err := pgxpool.NewWithConfig(ctx, workerConfig)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(pool.Close)
	if err := db.MigrateUp(ctx, pool, joinedPurgeMigrationsDir()); err != nil {
		t.Fatal(err)
	}
	// Copy admission is the live ledger authority (0290): install the served
	// generation's load so the import below is admitted.
	installKeep20Authority(t, pool)
	exec := func(query string, args ...any) {
		t.Helper()
		if _, err := pool.Exec(ctx, query, args...); err != nil {
			t.Fatal(err)
		}
	}
	policy, windows, err := api.Keep28Policy()
	if err != nil {
		t.Fatal(err)
	}
	w := windows[3]
	root := t.TempDir()
	picksPath := filepath.Join(root, "picks.json")
	picksData, _ := json.Marshal(map[string]any{"choices": map[string]any{"3": r2RetirePick{Choice: "none", KeepStartUTC: w.Start.Format(time.RFC3339), KeepEndUTC: w.End.Format(time.RFC3339)}}})
	if err = os.WriteFile(picksPath, picksData, 0600); err != nil {
		t.Fatal(err)
	}
	picks, err := loadR2RetirePicks(picksPath)
	if err != nil {
		t.Fatal(err)
	}
	exec(`INSERT INTO accounts(id,email) VALUES(47,'inverse@test.invalid');
 INSERT INTO account_api_keys(id,account_id,key_prefix,secret_hash) VALUES(1,47,'test-inverse','not-a-real-credential');
 INSERT INTO connections(id,account_id,kind,api_key_id) VALUES(13,47,'nas_pull',1);
 INSERT INTO streams(id,provider,external_id,name,slug,source_url,recording_state,local_timezone,capture_type,source_family,execution_class,capture_family,expected_fps) VALUES(3,'test','3','inverse','inverse','https://test.invalid','off','Asia/Tokyo','hls','video_manifest','video_live','continuous_video',30);
 INSERT INTO storage_destinations(id,account_id,name,endpoint,region,bucket,access_key_id,secret_access_key_enc) VALUES(1,47,'test','https://test.invalid','auto','stoarama','fixture',decode('00','hex'));
 INSERT INTO recordings(id,account_id,storage_destination_id,name,stream_url,cron_expr,cron_timezone,status,stream_id,paused_at) VALUES(30,47,1,'inverse','https://test.invalid','* * * * *','Asia/Tokyo','paused',3,now());
 INSERT INTO recording_qualification_runs(id,account_id,definition_version,definition_jsonb,target_recording_count,window_sequence_start_at) VALUES(1,47,'inverse-fixture','{}',50,'2026-06-01');`)
	// The last two sources carry fixed delivery holds; build() never reaches them.
	const count = 1400
	store := &inverseFakeStore{objects: map[string]r2.ObjectInfo{}}
	sdk, _ := inverseSDKTestStore(t, store)
	store.endpointSHA = sdk.EndpointSHA256()
	for n := range count {
		key := fmt.Sprintf("managed/acct-47/ordinary/%04d.mp4", n)
		etag := fmt.Sprintf("etag-%04d", n)
		store.objects[key] = r2.ObjectInfo{Key: key, ETag: etag, SizeBytes: 100, LastModified: inverseRetirementCutoff().Add(-1500 * time.Millisecond)}
		exec(`INSERT INTO recording_clips(id,recording_id,storage_destination_id,endpoint,bucket,object_key,size_bytes,etag,sha256,fire_at,clip_start_at,clip_end_at,display_path) VALUES($1,30,1,'https://test.invalid','stoarama',$2,100,$3,repeat('b',64),'2026-06-01','2026-06-01','2026-06-01 00:01:00','ordinary/'||$4)`, 9000000+n, key, etag, fmt.Sprintf("%04d.mp4", n))
	}
	exec(`INSERT INTO recording_collation_hours(id,hour_id,batch_id,generation,recording_id,local_date,delivery_hour,status,manifest_object_key,manifest_sha256,manifest,source_clip_count,included_clip_count,excluded_clip_count,join_count,split_count)
 VALUES(1,'inverse__recording-30__date-2026-06-01__hour-01__generation-2','inverse',2,30,'2026-06-01',1,'collated','joined/inverse/manifest.json',repeat('a',64),'{}',1,1,0,0,0);
 INSERT INTO recording_collation_outputs(id,collation_hour_id,part,parts,object_key,nas_relative_path,size_bytes,sha256,start_at,end_at,source_clip_ids,r2_verified_at)
 VALUES(10000001,1,1,1,'joined/inverse/objects/'||repeat('a',64)||'.mp4','joined/ordinary/test-output.mp4',100,repeat('a',64),'2026-06-01','2026-06-01 00:01',ARRAY[9000000]::bigint[],now());
 INSERT INTO recording_collation_outputs(id,collation_hour_id,part,parts,object_key,nas_relative_path,size_bytes,sha256,start_at,end_at,source_clip_ids,r2_verified_at)
 SELECT 10000000+n,1,n,10010,'joined/inverse/objects/'||lpad(to_hex(n),64,'0')||'.mp4','joined/ordinary/output-'||n||'.mp4',100,lpad(to_hex(n),64,'0'),'2026-06-01','2026-06-01 00:01',ARRAY[10000000+n]::bigint[],now() FROM generate_series(2,10010) n;
 ANALYZE recording_collation_outputs;`)
	exec(`INSERT INTO r2_retirement_writer_fences(bucket,endpoint_sha256) VALUES('stoarama',$1)`, store.EndpointSHA256())
	tx, err := pool.Begin(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if _, err = tx.Exec(ctx, `SET LOCAL session_replication_role=replica; UPDATE r2_retirement_writer_fences SET activated_at='2026-11-12T14:28:47.037031Z'; UPDATE r2_retirement_writer_fences SET drain_not_before=clock_timestamp()-interval '1 hour'`); err != nil {
		t.Fatal(err)
	}
	if err = tx.Commit(ctx); err != nil {
		t.Fatal(err)
	}
	var activated, deadline time.Time
	if err = pool.QueryRow(ctx, `SELECT activated_at,drain_not_before FROM r2_retirement_writer_fences`).Scan(&activated, &deadline); err != nil {
		t.Fatal(err)
	}
	drain := inverseDrainEvidence{Proof: inversePUTCompletionProof, Bucket: "stoarama", EndpointSHA256: store.EndpointSHA256(), FenceActivatedAt: activated, DrainNotBefore: deadline, ObservedAt: time.Now().UTC(), DeployedWriterCoverage: "test fixture all admissions checked", AcceptedPUTCompletion: "test fixture no provider PUTs accepted"}
	drainPath := filepath.Join(root, "drain.json")
	data, _ := json.Marshal(drain)
	if err = os.WriteFile(drainPath, data, 0600); err != nil {
		t.Fatal(err)
	}
	drainSHA, _ := inverseFileSHA(drainPath)
	next := 0
	build := func(n int) (*inverseApplier, []inverseEntry) {
		t.Helper()
		dir := filepath.Join(root, fmt.Sprintf("run%d", next))
		if err = os.Mkdir(dir, 0700); err != nil {
			t.Fatal(err)
		}
		var entries []inverseEntry
		for i := next; i < next+n; i++ {
			key := fmt.Sprintf("managed/acct-47/ordinary/%04d.mp4", i)
			store.mu.Lock()
			object := store.objects[key]
			store.mu.Unlock()
			entries = append(entries, inverseEntry{ObjectInfo: object, Class: inverseDeletable})
		}
		next += n
		manifest := filepath.Join(dir, "partition.jsonl")
		f, err := os.Create(manifest)
		if err != nil {
			t.Fatal(err)
		}
		for _, e := range entries {
			if err = json.NewEncoder(f).Encode(e); err != nil {
				t.Fatal(err)
			}
		}
		f.Close()
		sha, _ := inverseFileSHA(manifest)
		sum := inverseSummary{Version: 1, Bucket: "stoarama", EndpointSHA256: store.EndpointSHA256(), CreatedAt: time.Now().UTC(), PolicySHA256: policy, PicksSHA256: picks.SHA256, ReadOnly: true}
		summary := filepath.Join(dir, "summary.json")
		data, _ := json.Marshal(sum)
		os.WriteFile(summary, data, 0600)
		summarySHA, _ := inverseFileSHA(summary)
		o := inverseApplyOptions{Manifest: manifest, ManifestSHA: sha, Summary: summary, SummarySHA: summarySHA, Picks: picksPath, Ledger: filepath.Join(dir, "ledger.jsonl"), DrainEvidence: drainPath, DrainSHA: drainSHA, MaxItems: n, MaxBytes: int64(n) * 100, Budget24h: 200000, Workers: 8}
		p, err := loadInverseProtection(ctx, pool, "stoarama", picks, windows)
		if err != nil {
			t.Fatal(err)
		}
		ledger, err := openInverseLedger(o.Ledger)
		if err != nil {
			t.Fatal(err)
		}
		var epoch int64
		if err = pool.QueryRow(ctx, `SELECT epoch FROM r2_inverse_ke_epoch`).Scan(&epoch); err != nil {
			t.Fatal(err)
		}
		return &inverseApplier{pool: pool, store: store, opts: o, summary: sum, protection: p, ledger: ledger, keEpoch: epoch}, entries
	}
	cleanupPlan := func(sourceID int64, mode string, withItem, withHold bool) int64 {
		t.Helper()
		var planID int64
		err := pool.QueryRow(ctx, `INSERT INTO nas_cleanup_plans(account_id,connection_id,label,report_sha256,manifest,plan_sha256,mode) VALUES(47,13,$1,repeat('d',64),'[]',repeat('e',64),$2) RETURNING id`, fmt.Sprintf("inverse-%s-%d", mode, sourceID), mode).Scan(&planID)
		if err != nil {
			t.Fatal(err)
		}
		if withItem {
			exec(`INSERT INTO nas_cleanup_items(plan_id,ordinal,state,item)
 SELECT $1,1,'keep',jsonb_build_object('stream_id',r.stream_id,'start_at',c.clip_start_at,'end_at',c.clip_end_at)
 FROM recording_clips c JOIN recordings r ON r.id=c.recording_id WHERE c.id=$2`, planID, sourceID)
		}
		if withHold {
			exec(`INSERT INTO nas_cleanup_source_holds(plan_id,clip_id) VALUES($1,$2)`, planID, sourceID)
		}
		return planID
	}
	latentCleanup := func(sourceID int64, withItem bool) int64 { return cleanupPlan(sourceID, "retired", withItem, true) }

	t.Run("publication_failures_classify_precisely", func(t *testing.T) {
		step := func() (context.Context, context.CancelFunc) { return context.WithTimeout(ctx, 300*time.Millisecond) }
		t.Run("pool_exhaustion_is_transient", func(t *testing.T) {
			config := pool.Config()
			config.MaxConns, config.MinConns = 1, 0
			one, err := pgxpool.NewWithConfig(ctx, config)
			if err != nil {
				t.Fatal(err)
			}
			defer one.Close()
			held, err := one.Acquire(ctx)
			if err != nil {
				t.Fatal(err)
			}
			defer held.Release()
			waiting, cancel := step()
			defer cancel()
			if _, err = one.Acquire(waiting); err == nil || !inverseDBTransient(ctx, waiting, err) {
				t.Fatalf("pool acquisition deadline: %v", err)
			}
		})
		t.Run("statement_past_its_step_bound_is_transient", func(t *testing.T) {
			running, cancel := step()
			defer cancel()
			if _, err := pool.Exec(running, `SELECT pg_sleep(5)`); err == nil || !inverseDBTransient(ctx, running, err) {
				t.Fatalf("statement past its step bound: %v", err)
			}
		})
		t.Run("explicit_cancel_stops", func(t *testing.T) {
			conn, err := pool.Acquire(ctx)
			if err != nil {
				t.Fatal(err)
			}
			defer conn.Release()
			var pid int
			if err = conn.QueryRow(ctx, `SELECT pg_backend_pid()`).Scan(&pid); err != nil {
				t.Fatal(err)
			}
			go func() {
				time.Sleep(200 * time.Millisecond)
				pool.Exec(ctx, `SELECT pg_cancel_backend($1)`, pid)
			}()
			if _, err = conn.Exec(ctx, `SELECT pg_sleep(5)`); err == nil || inverseDBTransient(ctx, ctx, err) {
				t.Fatalf("operator cancel: %v", err)
			}
		})
		t.Run("integrity_refusal_stops_without_retry", func(t *testing.T) {
			a, entries := build(1)
			defer a.ledger.close()
			started := time.Now()
			err := a.publishConfirmed(ctx, entries[0])
			if err == nil || inverseKeyHeld(err) || !strings.Contains(err.Error(), "requires exact source") || time.Since(started) > time.Second {
				t.Fatalf("integrity refusal: %v after %v", err, time.Since(started))
			}
		})
	})
	t.Run("delete_transport_never_speaks_HTTP2", func(t *testing.T) {
		// An HTTP/2-capable TLS server must still be spoken to in HTTP/1.1, on
		// a fresh connection for every DELETE.
		var protos []string
		var protosMu sync.Mutex
		var connections atomic.Int64
		server := httptest.NewUnstartedServer(http.HandlerFunc(func(w http.ResponseWriter, req *http.Request) {
			protosMu.Lock()
			protos = append(protos, req.Proto)
			protosMu.Unlock()
			w.WriteHeader(204)
		}))
		server.EnableHTTP2 = true
		server.Config.ConnState = func(_ net.Conn, s http.ConnState) {
			if s == http.StateNew {
				connections.Add(1)
			}
		}
		server.StartTLS()
		defer server.Close()
		tr := newInverseDeleteHTTPTransport()
		tr.TLSClientConfig.RootCAs = x509.NewCertPool()
		tr.TLSClientConfig.RootCAs.AddCert(server.Certificate())
		for _, client := range []*http.Client{{Transport: tr}, {Transport: (&inverseWire{gate: &inverseSendGate{}}).transport(tr)}} {
			req, _ := http.NewRequest(http.MethodDelete, server.URL+"/stoarama/key", nil)
			resp, err := client.Do(req)
			if err != nil {
				t.Fatal(err)
			}
			resp.Body.Close()
			if resp.ProtoMajor != 1 || resp.StatusCode != 204 {
				t.Fatalf("DELETE answered over %s with %d", resp.Proto, resp.StatusCode)
			}
		}
		protosMu.Lock()
		defer protosMu.Unlock()
		if !slices.Equal(protos, []string{"HTTP/1.1", "HTTP/1.1"}) || connections.Load() != 2 {
			t.Fatalf("server saw %v over %d connections", protos, connections.Load())
		}
	})
	t.Run("protection_changed_during_HEAD", func(t *testing.T) {
		a, entries := build(1)
		a.ledger.close()
		target := entries[0].Key
		var once sync.Once
		store.beforeHead = func(_ context.Context, key string) error {
			if key == target {
				once.Do(func() {
					if err := os.WriteFile(picksPath, append(picksData, ' '), 0600); err != nil {
						t.Fatal(err)
					}
				})
			}
			return nil
		}
		before := store.calls
		_, err := applyInverse(ctx, pool, store, a.opts)
		store.beforeHead = nil
		if restoreErr := os.WriteFile(picksPath, picksData, 0600); restoreErr != nil {
			t.Fatal(restoreErr)
		}
		if err == nil || store.calls != before {
			t.Fatal("changed picks reached DELETE", err)
		}
	})
	t.Run("delivery_admitted_before_intent_wins", func(t *testing.T) {
		for n, kind := range []string{"key", "source", "content_alias", "normalized_path", "output_dependency", "output_key", "output_content", "output_path", "output_cached_source"} {
			t.Run(kind, func(t *testing.T) {
				a, entries := build(1)
				defer a.ledger.close()
				e := entries[0]
				var id int64
				if err := pool.QueryRow(ctx, `SELECT id FROM recording_clips WHERE object_key=$1`, e.Key).Scan(&id); err != nil {
					t.Fatal(err)
				}
				placeholder := "datasets/test/first-" + strconv.FormatInt(id, 10)
				switch kind {
				case "key":
					exec(`INSERT INTO delivery_keep_holds(bucket,object_key,etag,size_bytes,kind) VALUES('stoarama',$1,'hold',100,'metadata')`, e.Key)
				case "source":
					exec(`INSERT INTO delivery_nas_source_holds(clip_id) VALUES($1)`, id)
				case "content_alias":
					sha := fmt.Sprintf("%064x", id)
					exec(`UPDATE recording_clips SET sha256=$2 WHERE id=$1`, id, sha)
					exec(`INSERT INTO delivery_keep_holds(bucket,object_key,etag,size_bytes,kind,sha256) VALUES('stoarama',$1,'hold',100,'metadata',$2)`, placeholder, sha)
				case "normalized_path":
					exec(`UPDATE recording_clips SET display_path='joined/'||display_path WHERE id=$1`, id)
					exec(`INSERT INTO delivery_keep_holds(bucket,object_key,etag,size_bytes,kind,relative_path) SELECT 'stoarama',$1,'hold',100,'metadata',regexp_replace(display_path,'^joined/','') FROM recording_clips WHERE id=$2`, placeholder, id)
				default:
					outputID := int64(10000000 + n + 2)
					exec(`UPDATE recording_collation_outputs SET source_clip_ids=ARRAY[$1]::bigint[] WHERE id=$2`, id, outputID)
					switch kind {
					case "output_dependency":
						exec(`INSERT INTO delivery_keep_output_dependencies(output_id,recording_id) VALUES($1,30)`, outputID)
					case "output_key":
						exec(`INSERT INTO delivery_keep_holds(bucket,object_key,etag,size_bytes,kind) SELECT 'stoarama',object_key,'hold',100,'metadata' FROM recording_collation_outputs WHERE id=$1`, outputID)
					case "output_content":
						exec(`INSERT INTO delivery_keep_holds(bucket,object_key,etag,size_bytes,kind,sha256) SELECT 'stoarama',$1,'hold',size_bytes,'metadata',sha256 FROM recording_collation_outputs WHERE id=$2`, placeholder, outputID)
					case "output_cached_source":
						exec(`UPDATE recording_collation_outputs SET source_clip_ids=array_append(source_clip_ids,$2::bigint) WHERE id=$1`, outputID, int64(9000000+count-1))
						exec(`INSERT INTO delivery_nas_source_holds(clip_id) VALUES($1)`, int64(9000000+count-1))
					case "output_path":
						exec(`INSERT INTO delivery_keep_holds(bucket,object_key,etag,size_bytes,kind,relative_path) SELECT 'stoarama',$1,'hold',100,'metadata',regexp_replace(nas_relative_path,'^joined/','') FROM recording_collation_outputs WHERE id=$2`, placeholder, outputID)
					}
				}
				// No refresh_delivery_nas_source_holds: protection derives live closure.
				if _, err := a.reserve(ctx, e); err == nil {
					t.Fatal("pre-existing delivery protection lost to intent", kind)
				}
			})
		}
	})
	t.Run("missing_source_cannot_publish_completion", func(t *testing.T) {
		a, entries := build(1)
		defer a.ledger.close()
		e := entries[0]
		target, err := a.reserve(ctx, e)
		if err != nil {
			t.Fatal(err)
		}
		// Deliberately bypass triggers in this isolated test database to prove the
		// publication invariant independently from the identity freeze trigger.
		move := func(from, to int64) {
			t.Helper()
			tx, err := pool.Begin(ctx)
			if err != nil {
				t.Fatal(err)
			}
			defer tx.Rollback(ctx)
			if _, err = tx.Exec(ctx, `SET LOCAL session_replication_role=replica`); err != nil {
				t.Fatal(err)
			}
			if _, err = tx.Exec(ctx, `UPDATE recording_clips SET id=$2 WHERE id=$1`, from, to); err != nil {
				t.Fatal(err)
			}
			if err = tx.Commit(ctx); err != nil {
				t.Fatal(err)
			}
		}
		move(target.ID, target.ID+100000)
		defer move(target.ID+100000, target.ID)
		if err = a.publishAbsent(ctx, e, a.opts.ManifestSHA); err == nil {
			t.Fatal("missing source published completion")
		}
		var events int
		if err = pool.QueryRow(ctx, `SELECT count(*) FROM r2_inverse_events WHERE object_key=$1`, e.Key).Scan(&events); err != nil || events != 0 {
			t.Fatal(events, err)
		}
	})
	t.Run("cleanup_admission_before_intent_wins", func(t *testing.T) {
		for _, manifestOnly := range []bool{false, true} {
			t.Run(strconv.FormatBool(manifestOnly), func(t *testing.T) {
				a, entries := build(1)
				defer a.ledger.close()
				e := entries[0]
				var id int64
				if err := pool.QueryRow(ctx, `SELECT id FROM recording_clips WHERE object_key=$1`, e.Key).Scan(&id); err != nil {
					t.Fatal(err)
				}
				if manifestOnly {
					exec(`INSERT INTO nas_cleanup_plans(account_id,connection_id,label,report_sha256,manifest,plan_sha256) VALUES(47,13,'inverse-first-manifest-'||$1::bigint,repeat('d',64),jsonb_build_array(jsonb_build_object('kind','raw','source_id',$1::bigint)),repeat('e',64))`, id)
				} else {
					cleanupPlan(id, "dry_run", false, true)
				}
				if _, err := a.reserve(ctx, e); err == nil {
					t.Fatal("cleanup admission lost to intent")
				}
			})
		}
	})
	t.Run("COPY_update_admission_both_orderings", func(t *testing.T) {
		for _, reasonOnly := range []bool{false, true} {
			for _, reservationFirst := range []bool{false, true} {
				t.Run(fmt.Sprintf("reason_only=%t/reservation_first=%t", reasonOnly, reservationFirst), func(t *testing.T) {
					a, entries := build(1)
					defer a.ledger.close()
					e := entries[0]
					exec(`INSERT INTO nas_r2_copy_items(connection_id,kind,source_id,manifest_sha256,policy_sha256,item,state) SELECT 13,'raw',id,repeat('a',64),$2,jsonb_build_object('bucket',bucket,'object_key',object_key),'verified' FROM recording_clips WHERE object_key=$1`, e.Key, policy)
					query := `UPDATE nas_r2_copy_items SET state='blocked',blocked_reason='checksum_mismatch' WHERE item->>'object_key'=$1`
					if reasonOnly {
						query = `UPDATE nas_r2_copy_items SET blocked_reason='final_conflict' WHERE item->>'object_key'=$1`
					}
					if reservationFirst {
						if _, err := a.reserve(ctx, e); err != nil {
							t.Fatal(err)
						}
						// A no-change verified update is not a new protection admission.
						exec(`UPDATE nas_r2_copy_items SET state='verified' WHERE item->>'object_key'=$1`, e.Key)
						if _, err := pool.Exec(ctx, query, e.Key); err == nil || !strings.Contains(err.Error(), "reservation") {
							t.Fatal("COPY UPDATE adopted reserved key", err)
						}
					} else {
						exec(query, e.Key)
						if _, err := a.reserve(ctx, e); err == nil {
							t.Fatal("COPY protection lost to reservation")
						}
					}
				})
			}
		}
	})
	t.Run("COPY_progress_with_real_reimport_has_no_lock_cycle", func(t *testing.T) {
		for _, transition := range []string{"pending_to_leased", "leased_to_verified", "leased_to_blocked", "verified_noop", "new_protection"} {
			t.Run(transition, func(t *testing.T) {
				a, entries := build(1)
				defer a.ledger.close()
				e := entries[0]
				exec(`UPDATE recording_clips SET clip_start_at=$2,clip_end_at=$3 WHERE object_key=$1`, e.Key, w.Start.Add(time.Hour), w.Start.Add(2*time.Hour))
				i := api.NASR2CopyItem{Kind: api.NASR2CopyRaw, StreamID: 3, Bucket: "stoarama", ObjectKey: e.Key}
				if err := pool.QueryRow(ctx, `SELECT id,recording_id,display_path,size_bytes,sha256,clip_start_at,clip_end_at FROM recording_clips WHERE object_key=$1`, e.Key).Scan(&i.SourceID, &i.RecordingID, &i.RelativePath, &i.SizeBytes, &i.SHA256, &i.StartAt, &i.EndAt); err != nil {
					t.Fatal(err)
				}
				// Manifest import receives JSON timestamps, not pgx's scan location.
				i.StartAt, i.EndAt = i.StartAt.UTC(), i.EndAt.UTC()
				h := nasCopyHeader{PolicySHA256: policy}
				if err := queueNASR2CopyItem(ctx, pool, h, strings.Repeat("a", 64), i, true); err != nil {
					t.Fatal("initial real import", err)
				}
				initial, nextState := "pending", "leased"
				switch transition {
				case "leased_to_verified":
					initial, nextState = "leased", "verified"
				case "leased_to_blocked":
					initial, nextState = "leased", "blocked"
				case "verified_noop":
					initial, nextState = "verified", "verified"
				case "new_protection":
					initial, nextState = "verified", "blocked"
				}
				exec(`UPDATE nas_r2_copy_items SET state=$2 WHERE source_id=$1`, i.SourceID, initial)
				handler, err := api.BeginNASR2CopyTx(ctx, pool)
				if err != nil {
					t.Fatal(err)
				}
				defer handler.Rollback(ctx)
				if _, err = handler.Exec(ctx, `SET LOCAL deadlock_timeout='50ms'`); err != nil {
					t.Fatal(err)
				}
				if _, err = handler.Exec(ctx, `SELECT id FROM nas_r2_copy_items WHERE source_id=$1 FOR UPDATE`, i.SourceID); err != nil {
					t.Fatal(err)
				}
				done := make(chan error, 1)
				go func() { done <- queueNASR2CopyItem(ctx, pool, h, strings.Repeat("a", 64), i, true) }()
				deadline := time.Now().Add(3 * time.Second)
				for {
					var waiting bool
					if err = pool.QueryRow(ctx, `SELECT EXISTS(SELECT 1 FROM pg_stat_activity WHERE query LIKE 'INSERT INTO nas_r2_copy_items%' AND $1::integer=ANY(pg_blocking_pids(pid)))`, handler.Conn().PgConn().PID()).Scan(&waiting); err != nil {
						t.Fatal(err)
					}
					if waiting {
						break
					}
					if time.Now().After(deadline) {
						t.Fatal("real reimport did not reach handler row")
					}
					time.Sleep(5 * time.Millisecond)
				}
				progress, cancel := context.WithTimeout(ctx, time.Second)
				_, err = handler.Exec(progress, `UPDATE nas_r2_copy_items SET state=$2,blocked_reason=CASE WHEN $2='blocked' THEN 'checksum_mismatch' ELSE '' END WHERE source_id=$1`, i.SourceID, nextState)
				cancel()
				if transition == "new_protection" {
					var pe *pgconn.PgError
					if !errors.As(err, &pe) || pe.Code != "55P03" {
						t.Fatal("new admission must fail fast behind importer", err)
					}
					handler.Rollback(ctx)
				} else {
					if err != nil {
						t.Fatal("COPY progress deadlocked with real reimport", err)
					}
					if err = handler.Commit(ctx); err != nil {
						t.Fatal(err)
					}
				}
				select {
				case err = <-done:
					if err != nil {
						t.Fatal("real reimport failed", err)
					}
				case <-time.After(3 * time.Second):
					t.Fatal("reimport remained blocked")
				}
				if nextState == "leased" {
					exec(`UPDATE nas_r2_copy_items SET state='verified' WHERE source_id=$1`, i.SourceID)
				}
			})
		}
	})
	t.Run("retired_item_reactivation_is_terminal", func(t *testing.T) {
		a, entries := build(1)
		defer a.ledger.close()
		var sourceID int64
		if err := pool.QueryRow(ctx, `SELECT id FROM recording_clips WHERE object_key=$1`, entries[0].Key).Scan(&sourceID); err != nil {
			t.Fatal(err)
		}
		planID := latentCleanup(sourceID, true)
		for _, query := range []string{`UPDATE nas_cleanup_items SET delete_ever_issued=true WHERE plan_id=$1`, `UPDATE nas_cleanup_items SET state='unverified' WHERE plan_id=$1`} {
			if _, err := pool.Exec(ctx, query, planID); err == nil || !strings.Contains(err.Error(), "cannot reactivate") {
				t.Fatal("retired hold reactivated", err)
			}
		}
	})
	t.Run("cleanup_retirement_and_first_hold_serialize", func(t *testing.T) {
		for _, retireFirst := range []bool{true, false} {
			t.Run(strconv.FormatBool(retireFirst), func(t *testing.T) {
				a, entries := build(1)
				defer a.ledger.close()
				e := entries[0]
				var id int64
				if err := pool.QueryRow(ctx, `SELECT id FROM recording_clips WHERE object_key=$1`, e.Key).Scan(&id); err != nil {
					t.Fatal(err)
				}
				planID := cleanupPlan(id, "paused", true, true)
				first, err := pool.Begin(ctx)
				if err != nil {
					t.Fatal(err)
				}
				defer first.Rollback(ctx)
				if retireFirst {
					if _, err = first.Exec(ctx, `UPDATE nas_cleanup_plans SET mode='retired' WHERE id=$1`, planID); err != nil {
						t.Fatal(err)
					}
					_, err = pool.Exec(ctx, `UPDATE nas_cleanup_items SET delete_ever_issued=true WHERE plan_id=$1`, planID)
					var pe *pgconn.PgError
					if !errors.As(err, &pe) || pe.Code != "55P03" {
						t.Fatal("retire/flip could cycle", err)
					}
					if err = first.Commit(ctx); err != nil {
						t.Fatal(err)
					}
					if _, err = pool.Exec(ctx, `UPDATE nas_cleanup_items SET delete_ever_issued=true WHERE plan_id=$1`, planID); err == nil || !strings.Contains(err.Error(), "cannot reactivate") {
						t.Fatal("retired hold returned", err)
					}
				} else {
					if _, err = first.Exec(ctx, `UPDATE nas_cleanup_items SET delete_ever_issued=true WHERE plan_id=$1`, planID); err != nil {
						t.Fatal(err)
					}
					bounded, cancel := context.WithTimeout(ctx, 100*time.Millisecond)
					_, err = pool.Exec(bounded, `UPDATE nas_cleanup_plans SET mode='retired' WHERE id=$1`, planID)
					cancel()
					if err == nil {
						t.Fatal("retirement crossed hold publication")
					}
					if err = first.Commit(ctx); err != nil {
						t.Fatal(err)
					}
					exec(`UPDATE nas_cleanup_plans SET mode='retired' WHERE id=$1`, planID)
					if _, err = a.reserve(ctx, e); err == nil {
						t.Fatal("retirement shed issued source hold")
					}
				}
			})
		}
	})
	// These run last: each leaves durable rows of its own, which the shared
	// fixture's earlier count assertions must not see.
}

func TestR2InverseLedgerRestartAndPartialTail(t *testing.T) {
	path := filepath.Join(t.TempDir(), "ledger")
	l, err := openInverseLedger(path)
	if err != nil {
		t.Fatal(err)
	}
	r := inverseLedgerRecord{Event: inverseIntent, Bucket: "stoarama", EndpointSHA256: strings.Repeat("a", 64), Key: "managed/x", ManifestSHA256: strings.Repeat("a", 64), At: time.Now().UTC(), SizeBytes: 1}
	if err = l.append(r); err != nil {
		t.Fatal(err)
	}
	l.close()
	l, err = openInverseLedger(path)
	if err != nil {
		t.Fatal(err)
	}
	if err = l.append(r); err != nil {
		t.Fatal(err)
	}
	l.close()
	f, _ := os.OpenFile(path, os.O_APPEND|os.O_WRONLY, 0600)
	io.WriteString(f, "{")
	f.Close()
	if _, err = openInverseLedger(path); err == nil {
		t.Fatal("partial ledger tail accepted")
	}
}

// Exercises the actual SDK, single-attempt transport and live DB authority in
// one end-to-end path. The endpoint is an isolated loopback server, never R2.
func inverseSDKTestStore(t *testing.T, store *inverseFakeStore) (*inverseSDKStore, func() int64) {
	t.Helper()
	var deleted atomic.Int64
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, req *http.Request) {
		if req.Method == http.MethodGet && req.URL.Path == "/stoarama" && req.URL.Query().Has("uploads") {
			w.Header().Set("Content-Type", "application/xml")
			fmt.Fprint(w, `<ListMultipartUploadsResult><IsTruncated>false</IsTruncated></ListMultipartUploadsResult>`)
			return
		}
		key := strings.TrimPrefix(req.URL.Path, "/stoarama/")
		if req.Method == http.MethodDelete {
			deleted.Add(1)
			store.mu.Lock()
			mode, hook, answered := store.wire[key], store.onDelete, store.onAnswered
			if store.lost {
				mode = "eof"
			}
			if mode == "" || mode == "eof" || mode == "slow" {
				delete(store.objects, key)
			}
			store.mu.Unlock()
			if hook != nil {
				hook(key)
			}
			if answered != nil {
				defer answered(key)
			}
			switch mode {
			case "eof":
				c, _, _ := w.(http.Hijacker).Hijack()
				c.Close()
			case "503-headers-cut":
				c, _, _ := w.(http.Hijacker).Hijack()
				c.Write([]byte("HTTP/1.1 503 Service Unavailable\r\nContent-Ty"))
				c.Close()
			case "slow":
				<-req.Context().Done()
			case "403", "503":
				w.Header().Set("Content-Type", "application/xml")
				w.WriteHeader(map[string]int{"403": 403, "503": 503}[mode])
				fmt.Fprint(w, `<Error><Code>Refused</Code><Message>test</Message></Error>`)
			case "503-truncated":
				w.Header().Set("Content-Type", "application/xml")
				w.Header().Set("Content-Length", "500")
				w.WriteHeader(503)
				fmt.Fprint(w, `<Error><Code>Slow`)
			default:
				w.WriteHeader(204)
			}
			return
		}
		store.mu.Lock()
		onHead := store.onHead
		store.mu.Unlock()
		if req.Method == http.MethodHead && onHead != nil {
			switch mode := onHead(key); mode {
			case "":
			case "slow":
				<-req.Context().Done()
				return
			case "429-retry-after":
				w.Header().Set("X-Amz-Retry-After", "600000")
				w.WriteHeader(http.StatusTooManyRequests)
				return
			case "redirect":
				http.Redirect(w, req, "/stoarama/elsewhere/"+key, http.StatusTemporaryRedirect)
				return
			default:
				// Any explicit status, so a proxy's 520 can be tested too.
				if status, err := strconv.Atoi(mode); err == nil && status >= 100 && status <= 599 {
					w.WriteHeader(status)
					return
				}
			}
		}
		store.mu.Lock()
		defer store.mu.Unlock()
		o, ok := store.objects[key]
		switch req.Method {
		case http.MethodHead:
			if !ok {
				w.WriteHeader(404)
				return
			}
			w.Header().Set("ETag", `"`+o.ETag+`"`)
			w.Header().Set("Content-Length", strconv.FormatInt(o.SizeBytes, 10))
			w.Header().Set("Last-Modified", o.LastModified.Format(http.TimeFormat))
			if !store.headWithoutSHA {
				w.Header().Set("x-amz-meta-sha256", strings.Repeat("b", 64))
			}
			w.WriteHeader(200)
		default:
			w.WriteHeader(400)
		}
	}))
	t.Cleanup(server.Close)
	client, err := newInverseSDKStore(context.Background(), r2.Config{Bucket: "stoarama", Endpoint: server.URL, AccessKey: "test", SecretKey: "test", Region: "auto"})
	if err != nil {
		t.Fatal(err)
	}
	return client, deleted.Load
}

type failingWriteConn struct {
	net.Conn
	err error
}

func (c failingWriteConn) Write(p []byte) (int, error) {
	if c.err != nil {
		return 0, c.err
	}
	return len(p), nil
}

// A lost response needs a request its connection accepted in full and no
// response byte; a failed write never qualifies, even with nothing read back.
func TestR2InverseWireLostNeedsAcceptedRequest(t *testing.T) {
	sent := &inverseWire{gate: &inverseSendGate{}}
	(&inverseWireConn{Conn: failingWriteConn{}, wire: sent}).Write([]byte("DELETE"))
	failed := &inverseWire{gate: &inverseSendGate{}}
	(&inverseWireConn{Conn: failingWriteConn{err: syscall.EPIPE}, wire: failed}).Write([]byte("DELETE"))
	answered := &inverseWire{gate: &inverseSendGate{}}
	(&inverseWireConn{Conn: failingWriteConn{}, wire: answered}).Write([]byte("DELETE"))
	answered.answered.Store(true)
	if !sent.lost() || failed.lost() || answered.lost() || (&inverseWire{}).lost() {
		t.Fatalf("lost: sent %v failed %v answered %v unsent %v", sent.lost(), failed.lost(), answered.lost(), (&inverseWire{}).lost())
	}
}

type shortWriteConn struct{ net.Conn }

func (shortWriteConn) Write([]byte) (int, error) { return 0, nil }

// A zero-byte write carries no request byte: an empty one neither passes a
// closed gate nor counts as sent, and one that wrote nothing of its bytes is a
// failed write. Neither is a lost response.
func TestR2InverseWireZeroByteWriteIsNotLost(t *testing.T) {
	gate := &inverseSendGate{}
	gate.close()
	empty := &inverseWire{gate: gate}
	conn := &inverseWireConn{Conn: failingWriteConn{}, wire: empty}
	if n, err := conn.Write(nil); n != 0 || err != nil || empty.wrote.Load() || empty.lost() {
		t.Fatalf("empty write: %d %v wrote %v", n, err, empty.wrote.Load())
	}
	if _, err := conn.Write([]byte("DELETE")); !errors.Is(err, errInverseAdmissionClosed) || empty.lost() {
		t.Fatalf("first write after an empty one passed a closed gate: %v", err)
	}
	short := &inverseWire{gate: &inverseSendGate{}}
	(&inverseWireConn{Conn: shortWriteConn{}, wire: short}).Write([]byte("DELETE"))
	if short.lost() || !short.writeFailed.Load() {
		t.Fatal("a write that sent no byte counted as a lost response")
	}
}

// lateWriteConn resumes a write only after the wire deadline has passed.
type lateWriteConn struct {
	net.Conn
	until time.Time
}

func (c lateWriteConn) Write(p []byte) (int, error) {
	time.Sleep(time.Until(c.until) + 20*time.Millisecond)
	return c.Conn.Write(p)
}

// deadlineBlindConn ignores socket deadlines, as a wrapped conn might.
type deadlineBlindConn struct{ net.Conn }

func (deadlineBlindConn) SetWriteDeadline(time.Time) error { return nil }

// No first request byte leaves at or after the wire deadline: a write that
// starts late is refused even by a conn blind to deadlines, and one that
// stalls past it is refused by the socket. Neither wrote, so neither is a
// lost response.
func TestR2InverseWireDeadlineRefusesFirstByte(t *testing.T) {
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer listener.Close()
	for _, stalled := range []bool{false, true} {
		client, err := net.Dial("tcp", listener.Addr().String())
		if err != nil {
			t.Fatal(err)
		}
		server, err := listener.Accept()
		if err != nil {
			t.Fatal(err)
		}
		wire := &inverseWire{gate: &inverseSendGate{}, deadline: time.Now().Add(-time.Millisecond)}
		var conn net.Conn = deadlineBlindConn{client}
		if stalled {
			wire.deadline = time.Now().Add(100 * time.Millisecond)
			conn = lateWriteConn{Conn: client, until: wire.deadline}
		}
		_, writeErr := wire.track(conn).Write([]byte("DELETE /stoarama/key HTTP/1.1\r\n\r\n"))
		client.Close()
		received, _ := io.ReadAll(server)
		server.Close()
		if writeErr == nil || len(received) != 0 || wire.wrote.Load() || wire.lost() {
			t.Fatalf("stalled=%v: %v, server received %q", stalled, writeErr, received)
		}
	}
}

// The job holds only the very keys the executor reports: equal counts with a
// different held key stop it.
func TestR2InverseJobReadbackComparesHeldKeys(t *testing.T) {
	lost := fmt.Errorf("%w: test", errInverseWireAmbiguous)
	result := inverseApplySummary{Deleted: 1, Bytes: 100, WireAmbiguous: []string{"managed/a"}}
	readback := inverseBatchReadback{Intents: 2, Absent: 1, AbsentBytes: 100, Attempts: 2, Unresolved: []string{"managed/a"}}
	if done, err := readback.settle(result, lost); err != nil || done {
		t.Fatalf("matching readback: %v %v", done, err)
	}
	readback.Unresolved = []string{"managed/b"}
	if _, err := readback.settle(result, lost); err == nil || !strings.Contains(err.Error(), "evidence differs") {
		t.Fatalf("different held key continued the job: %v", err)
	}
	// An unpublished absence is held exactly like a lost response.
	unpublished := fmt.Errorf("%w: test", errInverseUnpublished)
	result.Unpublished = []string{"managed/0"}
	readback = inverseBatchReadback{Intents: 3, Absent: 1, AbsentBytes: 100, Attempts: 3, Unresolved: []string{"managed/0", "managed/a"}}
	if done, err := readback.settle(result, unpublished); err != nil || done {
		t.Fatalf("matching unpublished readback: %v %v", done, err)
	}
	readback.Unresolved = []string{"managed/a"}
	if _, err := readback.settle(result, unpublished); err == nil || !strings.Contains(err.Error(), "evidence differs") {
		t.Fatalf("unpublished key missing from readback continued the job: %v", err)
	}
	// Done means nothing new was selected: a batch whose selected keys were all
	// skipped for short custody, deleting none, is not done.
	if done, err := (inverseBatchReadback{Unresolved: []string{}}).settle(inverseApplySummary{Selected: 1, CustodyShort: r2RetireStat{Objects: 1, Bytes: 100}, WireAmbiguous: []string{}}, nil); err != nil || done {
		t.Fatalf("skipped-only batch: done %v %v", done, err)
	}
	if done, err := (inverseBatchReadback{Unresolved: []string{}}).settle(inverseApplySummary{WireAmbiguous: []string{}}, nil); err != nil || !done {
		t.Fatalf("empty batch: done %v %v", done, err)
	}
}

// Job totals sum every batch's counts; held keys are the latest snapshot.
func TestR2InverseJobTotalsAddBatches(t *testing.T) {
	total := inverseApplySummary{}
	total.addBatch(inverseApplySummary{Selected: 3, StitchSkipped: 1, Deleted: 2, Bytes: 200, CustodyShort: r2RetireStat{Objects: 1, Bytes: 100}, WireAmbiguous: []string{"managed/a"}, LastModifiedHeld: r2RetireStat{Objects: 2, Bytes: 200}, partitionRead: true})
	total.addBatch(inverseApplySummary{Selected: 1, StitchSkipped: 2, Deleted: 1, Bytes: 100, AmbiguousHeld: 1, HeldAbsent: []string{"managed/a"}, LastModifiedHeld: r2RetireStat{Objects: 2, Bytes: 200}, partitionRead: true})
	// A batch that failed before reading its partition (its evidence was
	// refused) measured nothing: the last measurement stands.
	total.addBatch(inverseApplySummary{})
	// last_modified_held comes from the partition every batch rereads: a snapshot.
	if total.Selected != 4 || total.StitchSkipped != 3 || total.Deleted != 3 || total.Bytes != 300 || total.CustodyShort != (r2RetireStat{Objects: 1, Bytes: 100}) || total.LastModifiedHeld != (r2RetireStat{Objects: 2, Bytes: 200}) || !slices.Equal(total.WireAmbiguous, []string{"managed/a"}) || total.AmbiguousHeld != 1 || !slices.Equal(total.HeldAbsent, []string{"managed/a"}) {
		t.Fatalf("job totals: %+v", total)
	}
}

type blockingWriteConn struct {
	net.Conn
	release chan struct{}
}

func (c blockingWriteConn) Write(p []byte) (int, error) {
	<-c.release
	return len(p), nil
}

// Closing the gate waits for a first write already under way, and refuses one
// that has not started.
func TestR2InverseSendGateOrdersFirstWrites(t *testing.T) {
	gate := &inverseSendGate{}
	release := make(chan struct{})
	under := &inverseWire{gate: gate}
	wrote := make(chan error, 1)
	go func() {
		_, err := (&inverseWireConn{Conn: blockingWriteConn{release: release}, wire: under}).Write([]byte("DELETE"))
		wrote <- err
	}()
	// Wait until the first write holds the gate.
	for gate.mu.TryLock() {
		gate.mu.Unlock()
		time.Sleep(time.Millisecond)
	}
	closed := make(chan struct{})
	go func() { gate.close(); close(closed) }()
	select {
	case <-closed:
		t.Fatal("gate closed under a first write in progress")
	case <-time.After(100 * time.Millisecond):
	}
	close(release)
	<-closed
	if err := <-wrote; err != nil || !under.wrote.Load() {
		t.Fatalf("first write under way: %v", err)
	}
	late := &inverseWire{gate: gate}
	if _, err := (&inverseWireConn{Conn: failingWriteConn{}, wire: late}).Write([]byte("DELETE")); !errors.Is(err, errInverseAdmissionClosed) || late.lost() {
		t.Fatalf("first write after close: %v", err)
	}
}
