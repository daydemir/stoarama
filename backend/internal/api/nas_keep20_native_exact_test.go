package api

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/go-chi/chi/v5"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
)

const nativeExactPadDay = "2026-09-17"

func nativeExactFixture(t *testing.T) (*pgxpool.Pool, func(string, ...any), NASKeep20NativeManifest, string) {
	t.Helper()
	pool, exec, clip := dayFixture(t)
	ctx := context.Background()
	at := dayAt(nativeExactPadDay, "100000").UTC()
	clip(1, nativeExactPadDay, "100000", 100, at, at.Add(time.Minute))
	clip(2, nativeExactPadDay, "100100", 120, at.Add(time.Minute), at.Add(2*time.Minute))
	exec(`UPDATE recording_clips SET bucket='stoarama',object_key='managed/fixture/'||id||'.mp4';
 UPDATE nas_inventory_files SET verified_at=now(),sidecar_relative_path=relative_path||'.stoarama.json',
 sidecar_size_bytes=50,sidecar_sha256=repeat('f',64) WHERE connection_id=13`)
	s := NASKeep20NativeSlot{RecordingID: 30, StreamID: 3, nasStitchExactBinding: nasStitchExactBinding{
		HourAt: at, LocalDate: nativeExactPadDay, DeliveryHour: 3, Timezone: "Asia/Tokyo",
	}}
	rows, err := pool.Query(ctx, `SELECT c.id,c.bucket,c.object_key,c.display_path,c.size_bytes,c.sha256,c.clip_start_at,c.clip_end_at,f.verified_at
 FROM recording_clips c JOIN nas_inventory_files f ON f.connection_id=13 AND f.clip_id=c.id ORDER BY c.clip_start_at,c.id`)
	if err != nil {
		t.Fatal(err)
	}
	defer rows.Close()
	for rows.Next() {
		var n NASKeep20NativeSource
		if err = rows.Scan(&n.ClipID, &n.Bucket, &n.ObjectKey, &n.RelativePath, &n.SizeBytes, &n.SHA256, &n.StartAt, &n.EndAt, &n.InventoryVerifiedAt); err != nil {
			t.Fatal(err)
		}
		s.Sources = append(s.Sources, n)
	}
	if rows.Err() != nil {
		t.Fatal(rows.Err())
	}
	m := NASKeep20NativeManifest{Version: 1, AuditSHA256: strings.Repeat("a", 64), Slots: []NASKeep20NativeSlot{s}}
	raw, err := json.Marshal(m)
	if err != nil {
		t.Fatal(err)
	}
	sha := cleanupSHA(raw)
	if _, err = DecodeNASKeep20NativeManifest(raw, sha); err != nil {
		t.Fatal(err)
	}
	return pool, exec, m, sha
}

func nativeExactInstall(t *testing.T, pool *pgxpool.Pool, m NASKeep20NativeManifest, sha string, apply bool) error {
	t.Helper()
	ctx := context.Background()
	opt := pgx.TxOptions{IsoLevel: pgx.ReadCommitted, AccessMode: pgx.ReadOnly}
	if apply {
		opt.AccessMode = pgx.ReadWrite
	}
	tx, err := pool.BeginTx(ctx, opt)
	if err != nil {
		return err
	}
	defer tx.Rollback(ctx)
	r, err := InstallNASKeep20NativeExact(ctx, tx, m, sha, "fixture exact owner approval", time.Now().Add(time.Hour), apply)
	if err != nil {
		return err
	}
	if r.Slots != 1 || r.Sources != 2 || r.Bytes != 220 || r.DryRun == apply {
		t.Fatalf("admission report %+v", r)
	}
	if apply {
		return tx.Commit(ctx)
	}
	return nil
}

func nativeExactCall(t *testing.T, h http.HandlerFunc, id int64, body any, capability bool) *httptest.ResponseRecorder {
	t.Helper()
	b, err := json.Marshal(body)
	if err != nil {
		t.Fatal(err)
	}
	req := httptest.NewRequest("POST", "/account/connections/stitch", bytes.NewReader(b))
	req.Header.Set("User-Agent", "stoarama-nas-pull/"+nasNativeKeep20ClientVersion)
	if capability {
		req.Header.Set(nasStitchExactHeader, nasStitchExactCapability)
	}
	route := chi.NewRouteContext()
	route.URLParams.Add("id", fmt.Sprint(id))
	key := int64(47)
	req = req.WithContext(context.WithValue(context.WithValue(req.Context(), chi.RouteCtxKey, route), accountPrincipalContextKey, accountPrincipal{AccountID: 47, APIKeyID: &key}))
	w := httptest.NewRecorder()
	h(w, req)
	return w
}

func exactFixtureResult(task nasStitchTask) nasStitchResult {
	_, legacy := stitchUnitFixture()
	p := task.Plan
	q := nasStitchResult{Class: nasStitchKeep20Exact, ReceiptFolder: p.OutputFolder, Policy: nasStitchPolicy,
		Token: task.Token, PlanSHA: task.PlanSHA, Outputs: []nasStitchOutput{}, Repairs: []nasStitchRepair{}, LeftOut: []int64{},
		Seams: []nasStitchDecision{}}
	for i, c := range p.Clips {
		c.Frozen = [5]int64{c.SizeBytes, 1, 2, c.SourceID + 10, 77}
		c.FrozenSidecar = [5]int64{50, 1, 2, c.SourceID + 100, 77}
		q.Originals = append(q.Originals, nasStitchOriginal{RelativePath: c.RelativePath, ReadbackSHA: c.SHA256,
			Provenance: legacy.Outputs[0].Provenance, FullDecode: true, NoAudio: true, MediaDurationUS: c.EndAt.Sub(c.StartAt).Microseconds(),
			Input: nasStitchInputProof{ID: c.SourceID, Size: c.SizeBytes, SHA: c.SHA256, Packets: 10, Frames: 10,
				PacketSHA: strings.Repeat("b", 64), RetirementHeld: true, RawProof: fixtureProof(c)}})
		if i > 0 {
			q.Seams = append(q.Seams, nasStitchDecision{Policy: nasStitchPolicy, LeftID: p.Clips[i-1].SourceID, RightID: c.SourceID,
				Decision: "hold", Status: "HELD_plan_join_unmeasured", Reason: "no_approved_join_bound"})
		}
	}
	return q
}

func TestNASNativeExactInstallLeaseAndProof(t *testing.T) {
	pool, exec, m, sha := nativeExactFixture(t)
	ctx := context.Background()
	// Materialize only the selected audited IDs in a read-only transaction.
	sel := NASKeep20NativeSelection{Version: 1, AuditSHA256: m.AuditSHA256, Slots: []NASKeep20NativeSelectionSlot{
		{RecordingID: 30, StreamID: 3, LocalDate: nativeExactPadDay, DeliveryHour: 3, SourceIDs: []int64{2, 1}}}}
	selection, err := json.Marshal(sel)
	if err != nil {
		t.Fatal(err)
	}
	decoded, err := DecodeNASKeep20NativeSelection(selection, cleanupSHA(selection))
	if err != nil {
		t.Fatal(err)
	}
	tx, err := pool.BeginTx(ctx, pgx.TxOptions{IsoLevel: pgx.ReadCommitted, AccessMode: pgx.ReadOnly})
	if err != nil {
		t.Fatal(err)
	}
	got, err := PlanNASKeep20NativeExact(ctx, tx, decoded)
	tx.Rollback(ctx)
	if err != nil {
		t.Fatal(err)
	}
	gotRaw, _ := json.Marshal(got)
	if cleanupSHA(gotRaw) != sha {
		t.Fatalf("materialized manifest differs: %s", cleanupSHA(gotRaw))
	}
	if err := nativeExactInstall(t, pool, m, sha, false); err != nil {
		t.Fatal(err)
	}
	var count int
	if err := pool.QueryRow(ctx, `SELECT count(*) FROM nas_keep20_native_sources`).Scan(&count); err != nil || count != 0 {
		t.Fatalf("dry-run wrote keepers: %d %v", count, err)
	}
	if err := nativeExactInstall(t, pool, m, sha, true); err != nil {
		t.Fatal(err)
	}
	if err := pool.QueryRow(ctx, `SELECT count(*) FROM nas_keep20_native_sources`).Scan(&count); err != nil || count != 2 {
		t.Fatalf("exact source protections missing: %d %v", count, err)
	}
	// Older API cannot consume an exact slot, even by its ordinary SQL update.
	if _, err := pool.Exec(ctx, `UPDATE nas_stitch_tasks SET state='leased',attempt=1,lease_token='old',lease_expires_at=now()+interval '1 hour'`); err == nil ||
		!strings.Contains(err.Error(), "reviewed exact-capable client") {
		t.Fatalf("legacy lease was not refused: %v", err)
	}
	s := &Server{pool: pool}
	s.cfg.NASStitchEnabled = true
	exec(`UPDATE connections SET client_version=$1 WHERE id=13`, nasDayAccountedClientVersion)
	if w := nativeExactCall(t, s.handleAccountNASStitchLease, 0, map[string]any{}, true); w.Code != 409 {
		t.Fatalf("old release got native grant %d %s", w.Code, w.Body.String())
	}
	exec(`UPDATE connections SET client_version=$1 WHERE id=13`, nasNativeKeep20ClientVersion)
	if w := nativeExactCall(t, s.handleAccountNASStitchLease, 0, map[string]any{}, false); w.Code != 409 {
		t.Fatalf("missing capability got lease %d", w.Code)
	}
	// A queued normal copy keeps exact verification out of the shared lane.
	exec(`INSERT INTO nas_r2_copy_items(connection_id,kind,source_id,manifest_sha256,policy_sha256,item)
      VALUES(13,'raw',1,repeat('a',64),repeat('b',64),jsonb_build_object('stream_id',3,'size_bytes',100,'start_at','2026-09-17T01:00:00Z','end_at','2026-09-17T01:01:00Z'))`)
	if w := nativeExactCall(t, s.handleAccountNASStitchLease, 0, map[string]any{}, true); w.Code != 200 || !strings.Contains(w.Body.String(), `"task":null`) {
		t.Fatalf("queued copy lost priority: %d %s", w.Code, w.Body.String())
	}
	// A raw object beyond this client's fast-copy cap is intentionally held
	// visible; it must not block all verification. Disabled refresh also
	// remains queued but is not eligible normal work.
	exec(`UPDATE nas_r2_copy_items SET item=jsonb_set(item,'{size_bytes}','2147483649') WHERE connection_id=13 AND source_id=1`)
	exec(`INSERT INTO nas_r2_copy_items(connection_id,kind,source_id,manifest_sha256,policy_sha256,item,state,work_mode,verified_at)
      VALUES(13,'raw',2,repeat('a',64),repeat('b',64),jsonb_build_object('stream_id',3,'size_bytes',120,'start_at','2026-09-17T01:01:00Z','end_at','2026-09-17T01:02:00Z'),'refresh_pending','verify_existing',now())`)
	// Drift is a HOLD, not an immutable terminal result or a hung lane.
	exec(`UPDATE nas_inventory_files SET state='missing' WHERE clip_id=2 AND connection_id=13`)
	if w := nativeExactCall(t, s.handleAccountNASStitchLease, 0, map[string]any{}, true); w.Code != 200 || !strings.Contains(w.Body.String(), `"task":null`) {
		t.Fatalf("missing ACK was leased: %d %s", w.Code, w.Body.String())
	}
	exec(`UPDATE nas_inventory_files SET state='present' WHERE clip_id=2 AND connection_id=13`)
	w := nativeExactCall(t, s.handleAccountNASStitchLease, 0, map[string]any{}, true)
	var lease struct {
		Task *nasStitchTask `json:"task"`
	}
	if w.Code != 200 || json.Unmarshal(w.Body.Bytes(), &lease) != nil || lease.Task == nil {
		t.Fatalf("exact lease: %d %s", w.Code, w.Body.String())
	}
	task := *lease.Task
	if task.Plan.Class != nasStitchKeep20Exact || len(task.Plan.Joins) != 1 || task.Plan.Joins[0] {
		t.Fatal("exact slot not split-only")
	}
	q := exactFixtureResult(task)
	if err := validateNativeExactResult(task.Plan, q); err != nil {
		t.Fatal(err)
	}
	for name, mutate := range map[string]func(*nasStitchResult){
		"old format": func(q *nasStitchResult) { q.Class = "" },
		"join": func(q *nasStitchResult) {
			q.Seams[0].Join = true
			q.Seams[0].Decision = "join"
			q.Seams[0].Nomination = true
		},
		"repair":         func(q *nasStitchResult) { q.Originals[0].Input.Repaired = true },
		"not held":       func(q *nasStitchResult) { q.Originals[0].Input.RetirementHeld = false },
		"wrong path":     func(q *nasStitchResult) { q.Originals[0].RelativePath = "some/other.mp4" },
		"short original": func(q *nasStitchResult) { q.Originals[0].MediaDurationUS /= 2 },
		"missing decode": func(q *nasStitchResult) { q.Originals[0].FullDecode = false },
		"unaccounted":    func(q *nasStitchResult) { q.Originals = q.Originals[:1] },
	} {
		t.Run(name, func(t *testing.T) {
			bad := exactFixtureResult(task)
			mutate(&bad)
			if w := nativeExactCall(t, s.handleAccountNASStitchResult, task.ID, bad, true); w.Code != 400 {
				t.Fatalf("accepted unqualified proof: %d %s", w.Code, w.Body.String())
			}
		})
	}
	if w := nativeExactCall(t, s.handleAccountNASStitchResult, task.ID, q, true); w.Code != 200 {
		t.Fatalf("exact result: %d %s", w.Code, w.Body.String())
	}
	check := func(want string, verified int) {
		t.Helper()
		var status string
		var n int
		if err := pool.QueryRow(ctx, `SELECT status,verified_sources FROM nas_keep20_native_slot_coverage`).Scan(&status, &n); err != nil || status != want || n != verified {
			t.Fatalf("coverage %s/%d, want %s/%d: %v", status, n, want, verified, err)
		}
	}
	check("pending", 2)
	ready := map[string]any{"lease_token": task.Token, "plan_sha256": task.PlanSHA, "outputs_ready": true}
	exec(`UPDATE nas_inventory_files SET sidecar_sha256=repeat('e',64) WHERE clip_id=2 AND connection_id=13`)
	if w := nativeExactCall(t, s.handleAccountNASStitchReady, task.ID, ready, true); w.Code != 409 {
		t.Fatalf("stale sidecar ready accepted: %d %s", w.Code, w.Body.String())
	}
	exec(`UPDATE nas_inventory_files SET sidecar_sha256=repeat('f',64) WHERE clip_id=2 AND connection_id=13`)
	if w := nativeExactCall(t, s.handleAccountNASStitchReady, task.ID, ready, true); w.Code != 200 {
		t.Fatalf("exact ready: %d %s", w.Code, w.Body.String())
	}
	check("verified_complete", 2)
	if err := pool.QueryRow(ctx, `SELECT (SELECT count(*) FROM nas_stitch_outputs)+(SELECT count(*) FROM recording_collation_outputs)`).Scan(&count); err != nil || count != 0 {
		t.Fatalf("native no-remux created fake output: %d %v", count, err)
	}
}

func TestNASNativeExactRefusesManifestDriftAndWindowMove(t *testing.T) {
	pool, exec, m, sha := nativeExactFixture(t)
	bad := m
	bad.Slots = append([]NASKeep20NativeSlot(nil), m.Slots...)
	bad.Slots[0].Sources = bad.Slots[0].Sources[:1]
	if err := nativeExactInstall(t, pool, bad, sha, false); err == nil {
		t.Fatal("omitted catalogue source passed dry-run")
	}
	if err := nativeExactInstall(t, pool, m, sha, true); err != nil {
		t.Fatal(err)
	}
	s := &Server{pool: pool}
	s.cfg.NASStitchEnabled = true
	exec(`UPDATE connections SET client_version=$1 WHERE id=13`, nasNativeKeep20ClientVersion)
	exec(`INSERT INTO nas_cleanup_best14_loads(days_sha256,days,streams,generation)
 SELECT repeat('5',64),14,1,generation FROM gss_public_generation_pin`)
	exec(`INSERT INTO nas_cleanup_best14_days(load_id,stream_id,recording_id,local_date)
 SELECT (SELECT max(id) FROM nas_cleanup_best14_loads),3,30,date '2026-11-01'+n FROM generate_series(0,13)n`)
	w := nativeExactCall(t, s.handleAccountNASStitchLease, 0, map[string]any{}, true)
	if w.Code != 200 || !strings.Contains(w.Body.String(), `"task":null`) {
		t.Fatalf("outside-window exact slot leased or wedged lane: %d %s", w.Code, w.Body.String())
	}
	var status string
	if err := pool.QueryRow(context.Background(), `SELECT status FROM nas_keep20_native_slot_coverage`).Scan(&status); err != nil || status != "window_moved" {
		t.Fatalf("window move report %s %v", status, err)
	}
}

func TestNASNativeExactVersionKeepsDayAccounting(t *testing.T) {
	v := nasNativeKeep20ClientVersion
	if !nasDayAccountedVersion(v) || !nasCleanupSupportsExecution(v) || !nasCleanupSupportsBulk(v) || !nasCopySupportsVersion(v) ||
		!SupportsNASStorageBudget(v) || !nasLowMemoryRawCopyOnly(v) || !nasFastCopyLine(v) || !nasDayVerifiesLiveWindow[v] || nasClientSupportsStitchProof(v) {
		t.Fatal("native exact release changed predecessor day/copy capabilities")
	}
}

func TestNASNativeExactBest14Refused(t *testing.T) {
	pool, exec, m, sha := nativeExactFixture(t)
	// Move the reviewed ledger so an exact source formerly in the pad is now
	// a Best14 day. No-remux native custody cannot substitute for delivery.
	exec(`INSERT INTO nas_cleanup_best14_loads(days_sha256,days,streams,generation)
 SELECT repeat('8',64),14,1,generation FROM gss_public_generation_pin`)
	exec(`INSERT INTO nas_cleanup_best14_days(load_id,stream_id,recording_id,local_date)
 SELECT (SELECT max(id) FROM nas_cleanup_best14_loads),3,30,date '2026-09-16'+n FROM generate_series(0,13)n`)
	if err := nativeExactInstall(t, pool, m, sha, false); err == nil || !strings.Contains(err.Error(), "non-KE pad") {
		t.Fatalf("Best14 source admitted as pad: %v", err)
	}
}

func TestNASNativeExactLegacyWireUnchanged(t *testing.T) {
	p, q := stitchUnitFixture()
	// Exact additions are omitted completely from the old immutable plan
	// and result wire bytes; legacy field sequence remains unchanged.
	raw, err := json.Marshal(p)
	if err != nil {
		t.Fatal(err)
	}
	result, err := json.Marshal(q)
	if err != nil {
		t.Fatal(err)
	}
	for _, key := range []string{`"class":`, `"manifest_sha256":`, `"exact":`} {
		// Output provenance already contains its own manifest_sha256 in old
		// results, so test the top-level shape rather than substring there.
		if strings.Contains(string(raw), key) {
			t.Fatalf("legacy plan gained %s", key)
		}
	}
	var fields map[string]json.RawMessage
	if err = json.Unmarshal(result, &fields); err != nil {
		t.Fatal(err)
	}
	for _, key := range []string{"class", "originals", "receipt_folder"} {
		if _, ok := fields[key]; ok {
			t.Fatalf("legacy result gained %s", key)
		}
	}
}
