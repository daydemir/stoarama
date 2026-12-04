package api

import (
	"context"
	"crypto/md5"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/daydemir/stoarama/backend/internal/config"
	"github.com/daydemir/stoarama/backend/internal/r2"
)

func TestNASCleanupDayKENameSizeRequiresAccountedClientAndTypedReceipt(t *testing.T) {
	for _, version := range []string{nasDayAccountedClientVersion, nasServeCheckClientVersion} {
		t.Run(version, func(t *testing.T) { testNASCleanupDayKENameSizeRequiresAccountedClientAndTypedReceipt(t, version) })
	}
}

func testNASCleanupDayKENameSizeRequiresAccountedClientAndTypedReceipt(t *testing.T, version string) {
	f := dayKEReady(t)
	ctx := context.Background()
	srv := httptest.NewServer(f.bucket)
	defer srv.Close()
	store, err := r2.New(ctx, r2.Config{AccessKey: "key", SecretKey: "secret", Region: "auto", Bucket: "stoarama", Endpoint: srv.URL})
	if err != nil {
		t.Fatal(err)
	}
	body := make([]byte, 100)
	hash := md5.Sum(body)
	etag := hex.EncodeToString(hash[:])
	const key = "managed/ke/name-size.mp4"
	f.names[11] = "100000"
	p := f.dir + "/" + dayKESeoul(dayDate(f.day), f.names[11])
	f.exec(`INSERT INTO recording_clips(id,recording_id,storage_destination_id,endpoint,bucket,object_key,size_bytes,etag,sha256,
 fire_at,clip_start_at,clip_end_at,display_path) VALUES(11,31,1,$1,'stoarama',$2,100,$3,$4,'2026-10-10T01:00:00Z','2026-10-10T01:00:00Z','2026-10-10T01:01:00Z',$5)`, srv.URL, key, etag, cleanupSHA(body), p)
	f.exec(`INSERT INTO nas_inventory_files(connection_id,clip_id,recording_id,relative_path,size_bytes,sha256,state,verified_at,client_updated_at)
 VALUES(13,11,31,$1,100,$2,'present',now()-interval '30 days',now()-interval '29 days')`, p, cleanupSHA(body))
	f.bucket.put(key, body)
	// The live KE lane requires a completed stitched survivor load even for
	// a raw-only clip. Seed a different, NAS-absent clip's stitched cover;
	// clip 11 still has no stitched cover to fall back to.
	f.keClip(t, 12, "110000", 100, 100)
	f.exec(`UPDATE nas_inventory_files SET state='missing' WHERE clip_id=12`)
	out := keOutput{id: 1, key: dayKEOutputKey(1), body: make([]byte, 900), cover: []int64{12}, etag: strings.Repeat("a", 32)}
	f.keCatalogue(t, out)
	f.keSurvivors(t, out)
	dayGSSRoster(t, f.exec, 1)
	f.exec(`INSERT INTO r2_retirement_writer_fences(bucket,endpoint_sha256) VALUES('stoarama',$1)`, store.EndpointSHA256())
	f.exec(`ALTER TABLE r2_retirement_writer_fences DISABLE TRIGGER r2_writer_fence_transition; UPDATE r2_retirement_writer_fences SET drain_not_before=now()-interval '1 day'; ALTER TABLE r2_retirement_writer_fences ENABLE TRIGGER r2_writer_fence_transition`)
	f.exec(`INSERT INTO storage_survivor_reservations(store,bucket,endpoint_sha256,location,source_kind,source_id,size_bytes,sha256,etag,manifest_sha256,
 nas_ke_raw,nas_ke_name_size,nas_ke_recording_id,nas_ke_stream_id,nas_ke_relative_path,nas_ke_local_date,nas_ke_k_sha256)
 VALUES('r2','stoarama',$1,$2,'raw',11,100,$3,$4,repeat('a',64),true,true,31,78,$5,'2026-10-10',repeat('b',64))`, store.EndpointSHA256(), key, cleanupSHA(body), etag, p)
	proof := cleanupDayKEProof{Phase: "permit", UnitID: 99, LocalDate: f.day, Attempt: 1}
	if held, _, err := cleanupDayKEHeld(ctx, f.pool, store, []int64{11}, proof); err != nil || len(held) != 0 {
		t.Fatalf("name-size denied: %v %v", held, err)
	}
	var kind string
	var id int64
	if err = f.pool.QueryRow(ctx, `SELECT evidence_kind,raw_reservation_id FROM nas_cleanup_ke_receipts WHERE unit_id=99`).Scan(&kind, &id); err != nil || kind != "raw_name_size" || id <= 0 {
		t.Fatal("wrong evidence class", kind, id, err)
	}
	if _, err = f.pool.Exec(ctx, `INSERT INTO nas_cleanup_ke_receipts(phase,unit_id,output_id,object_key,clip_id,expected_size,expected_etag,head_status,head_size,head_etag,verdict,evidence_kind,raw_reservation_id,raw_permit_attempt)
 SELECT phase,100,output_id,object_key,clip_id,expected_size,expected_etag,head_status,head_size,head_etag,verdict,'raw',raw_reservation_id,raw_permit_attempt FROM nas_cleanup_ke_receipts WHERE unit_id=99`); err == nil {
		t.Fatal("old API could mislabel name-size as exact SHA")
	}
	f.exec(`UPDATE nas_inventory_files SET sha256=repeat('f',64) WHERE clip_id=11`)
	if held, _, err := cleanupDayKEHeld(ctx, f.pool, store, []int64{11}, cleanupDayKEProof{}); err != nil || len(held) != 1 {
		t.Fatal("contradictory ACK accepted", held, err)
	}
	f.exec(`UPDATE nas_inventory_files SET sha256=$1 WHERE clip_id=11`, cleanupSHA(body))
	for _, p := range []cleanupDayKEProof{{StitchedOnly: true}, {LocalDate: "2026-10-11"}} {
		if held, _, err := cleanupDayKEHeld(ctx, f.pool, store, []int64{11}, p); err != nil || len(held) != 1 {
			t.Fatal("scope widened", held, err)
		}
	}
	f.bucket.mu.Lock()
	f.bucket.etags = map[string]string{key: strings.Repeat("a", 32)}
	f.bucket.mu.Unlock()
	if held, _, err := cleanupDayKEHeld(ctx, f.pool, store, []int64{11}, cleanupDayKEProof{}); err != nil || len(held) != 1 {
		t.Fatal("changed ETag accepted", held, err)
	}
	f.bucket.mu.Lock()
	f.bucket.etags = nil
	f.bucket.mu.Unlock()
	// Actual admission/enable/permit, not just the prefilter. Older names-mode
	// clients must leave the unit pending and the prospective receipt rolled back.
	units := []nasCleanupDayUnit{f.keUnit(11)}
	digest := cleanupDayDigest(units)
	s := &Server{pool: f.pool, r2: store, cfg: config.Config{NASCleanupDayKEEnabled: true, R2Bucket: "stoarama"}}
	w := dayCall(s.handleServiceNASCleanupDayCreate, "", map[string]any{"label": "ke-name-size-fixture", "policy_sha256": cleanupPolicySHA, "plan_sha256": digest, "files": 1, "bytes": 100, "units": units})
	var admitted struct{ ID int64 }
	if json.Unmarshal(w.Body.Bytes(), &admitted) != nil || w.Code != 200 {
		t.Fatalf("admission: %d %s", w.Code, w.Body)
	}
	f.exec(`UPDATE connections SET client_version=$1,client_boot_id='fixture-boot',last_seen_at=now() WHERE id=13`, nasDayInventoryClientVersion)
	w = dayCall(s.handleServiceNASCleanupDayControl, fmt.Sprint(admitted.ID), map[string]any{"plan_sha256": digest, "mode": "enabled", "reason": "fixture", "approval_hours": 1})
	if w.Code != 200 {
		t.Fatalf("enable: %d %s", w.Code, w.Body)
	}
	permit := func(version string) *httptest.ResponseRecorder {
		f.exec(`UPDATE connections SET client_version=$1,last_seen_at=now() WHERE id=13`, version)
		return cleanupCall(t, s.handleAccountNASCleanupDayPermit, 47, 47, "", "", map[string]any{"client_version": version}, "fixture-boot "+version)
	}
	w = permit(nasDayInventoryClientVersion)
	if w.Code != http.StatusConflict || !strings.Contains(w.Body.String(), "name-size raw survivor requires the day-accounted client") {
		t.Fatalf("old client: %d %s", w.Code, w.Body)
	}
	var state string
	var n int
	if err = f.pool.QueryRow(ctx, `SELECT state,(SELECT count(*) FROM nas_cleanup_ke_receipts r WHERE r.unit_id=u.id AND r.phase='permit') FROM nas_cleanup_day_units u WHERE plan_id=$1`, admitted.ID).Scan(&state, &n); err != nil || state != "pending" || n != 0 {
		t.Fatal("old client changed permit authority", state, n, err)
	}
	w = permit(version)
	var result struct {
		Unit *nasCleanupDayPermit `json:"unit"`
	}
	if json.Unmarshal(w.Body.Bytes(), &result) != nil || w.Code != 200 || result.Unit == nil || len(result.Unit.Entries) != 1 || result.Unit.Entries[0].SizeBytes != 100 || result.Unit.Mode != nasCleanupDayNames {
		t.Fatalf("accounted permit: %d %s", w.Code, w.Body)
	}
}
