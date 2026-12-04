package main

import (
	"bytes"
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/daydemir/stoarama/backend/internal/r2"
)

func nameSizeFixture(r nasKERawRow) nasKERawNameSizeRow {
	return nasKERawNameSizeRow{ClipID: r.ClipID, RecordingID: r.RecordingID, StreamID: r.StreamID, Path: r.Path, Day: r.Day,
		Bucket: r.Bucket, Key: r.Key, Size: r.Size, ETag: r.ETag}
}
func TestKERawNameSizeRosterAndHEADOnly(t *testing.T) {
	raw := rawFixtureRow([]byte("abc"))
	row := nameSizeFixture(raw)
	b, _ := json.Marshal(row)
	if _, err := parseNASKERawNameSizeRows(bytes.NewReader(b)); err != nil {
		t.Fatal(err)
	}
	exact, _ := json.Marshal(raw)
	if _, err := parseNASKERawNameSizeRows(bytes.NewReader(exact)); err == nil {
		t.Fatal("SHA provenance input accepted")
	}
	if _, err := parseNASKERawNameSizeRows(bytes.NewReader(append(append(b, '\n'), b...))); err == nil {
		t.Fatal("duplicate accepted")
	}
	for _, x := range []struct {
		status               int
		size, etag, metadata string
		pass                 bool
	}{
		{200, "3", row.ETag, "", true}, {200, "3", row.ETag, raw.SHA256, true},
		{404, "3", row.ETag, "", false}, {302, "3", row.ETag, "", false}, {206, "3", row.ETag, "", false},
		{200, "4", row.ETag, "", false}, {200, "3", strings.Repeat("f", 32), "", false},
		{200, "3", row.ETag, strings.Repeat("f", 64), false}, {200, "3", "", "", false},
	} {
		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			if r.Method != http.MethodHead {
				t.Error("name-size proof attempted non-HEAD")
				w.WriteHeader(500)
				return
			}
			if x.etag != "" {
				w.Header().Set("ETag", `"`+x.etag+`"`)
			}
			w.Header().Set("Content-Length", x.size)
			if x.metadata != "" {
				w.Header().Set("x-amz-meta-sha256", x.metadata)
			}
			w.WriteHeader(x.status)
		}))
		store, err := r2.New(context.Background(), r2.Config{AccessKey: "test", SecretKey: "test", Region: "auto", Bucket: "stoarama", Endpoint: srv.URL})
		if err != nil {
			t.Fatal(err)
		}
		got, err := nasKERawNameSizeProve(context.Background(), store, []nasKERawNameSizeProofRow{{nasKERawNameSizeRow: row, CatalogSHA256Metadata: raw.SHA256, HistoricalACKVerifiedAt: time.Now().Add(-30 * 24 * time.Hour)}})
		srv.Close()
		if (err == nil) != x.pass {
			t.Fatalf("HEAD verdict %+v %v %v", x, got, err)
		}
		if x.pass {
			p, _ := json.Marshal(nasKERawNameSizeProof{Identity: "name_size", Survivors: got})
			if !strings.Contains(string(p), `"sha256_proven":false`) || strings.Contains(string(p), `"read_sha256"`) {
				t.Fatalf("wrong provenance %s", p)
			}
		}
	}
}

func TestKERawNameSizeReservationUsesHistoricalACKAndPermanentFence(t *testing.T) {
	ctx := context.Background()
	pool := keLoaderFixture(t, "ke_raw_name_size")
	raw := rawFixtureRow([]byte("abc"))
	raw.ClipID = 99000001
	row := nameSizeFixture(raw)
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodHead {
			t.Error("non-HEAD name-size proof")
			w.WriteHeader(500)
			return
		}
		w.Header().Set("ETag", `"`+row.ETag+`"`)
		w.Header().Set("Content-Length", "3")
	}))
	defer srv.Close()
	store, err := r2.New(ctx, r2.Config{AccessKey: "test", SecretKey: "test", Region: "auto", Bucket: "stoarama", Endpoint: srv.URL})
	if err != nil {
		t.Fatal(err)
	}
	exec := func(q string, args ...any) {
		t.Helper()
		if _, err := pool.Exec(ctx, q, args...); err != nil {
			t.Fatal(err)
		}
	}
	exec(`INSERT INTO nas_cleanup_best14_loads(days_sha256,days,streams,generation) SELECT repeat('a',64),14,1,generation FROM gss_public_generation_pin`)
	exec(`INSERT INTO nas_cleanup_best14_days(load_id,stream_id,recording_id,local_date) SELECT (SELECT max(id) FROM nas_cleanup_best14_loads),78,31,date '2026-08-27'+n FROM generate_series(0,13)n`)
	exec(`INSERT INTO recording_clips(id,recording_id,storage_destination_id,endpoint,bucket,object_key,size_bytes,etag,sha256,
 fire_at,clip_start_at,clip_end_at,display_path) VALUES($1,31,1,$2,'stoarama',$3,$4,$5,$6,'2026-10-10T01:00:00Z','2026-10-10T01:00:00Z','2026-10-10T01:01:00Z',$7)`,
		raw.ClipID, srv.URL, raw.Key, raw.Size, raw.ETag, raw.SHA256, raw.Path)
	exec(`INSERT INTO nas_inventory_files(connection_id,clip_id,recording_id,relative_path,size_bytes,sha256,state,verified_at,client_updated_at)
 VALUES(13,$1,31,$2,$3,$4,'present',now()-interval '30 days',now()-interval '29 days')`, raw.ClipID, raw.Path, raw.Size, raw.SHA256)
	rows := []nasKERawNameSizeRow{row}
	check := func() ([]nasKERawNameSizeProofRow, error) {
		return nasKERawNameSizeCheckRows(ctx, pool, rows, store.Bucket(), store.EndpointSHA256())
	}
	if _, err = check(); err == nil {
		t.Fatal("missing writer fence")
	}
	exec(`INSERT INTO r2_retirement_writer_fences(bucket,endpoint_sha256) VALUES('stoarama',$1)`, store.EndpointSHA256())
	exec(`ALTER TABLE r2_retirement_writer_fences DISABLE TRIGGER r2_writer_fence_transition; UPDATE r2_retirement_writer_fences SET drain_not_before=now()-interval '1 day'; ALTER TABLE r2_retirement_writer_fences ENABLE TRIGGER r2_writer_fence_transition`)
	if err = nasKERawCheckRows(ctx, pool, []nasKERawRow{raw}, store.Bucket(), store.EndpointSHA256()); err == nil {
		t.Fatal("exact SHA mode accepted stale ACK")
	}
	for _, mut := range []string{"state='missing'", "state='mismatch'", "size_bytes=4", "relative_path='wrong.mp4'", "sha256=repeat('f',64)", "verified_at=now()+interval '1 day'"} {
		exec("UPDATE nas_inventory_files SET "+mut+" WHERE clip_id=$1", raw.ClipID)
		if _, err = check(); err == nil {
			t.Fatal("name-size accepted contradictory ACK", mut)
		}
		exec(`UPDATE nas_inventory_files SET state='present',size_bytes=$2,relative_path=$3,sha256=$4,verified_at=now()-interval '30 days' WHERE clip_id=$1`, raw.ClipID, raw.Size, raw.Path, raw.SHA256)
	}
	m, err := check()
	if err != nil {
		t.Fatal(err)
	}
	proof, err := nasKERawNameSizeProve(ctx, store, m)
	if err != nil {
		t.Fatal(err)
	}
	tx, err := pool.Begin(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer tx.Rollback(ctx)
	wrong := append([]nasKERawNameSizeProofRow(nil), proof...)
	wrong[0].HeadSize++
	if err = nasKERawNameSizeReserve(ctx, tx, store, rows, strings.Repeat("a", 64), strings.Repeat("b", 64), wrong); err == nil {
		t.Fatal("changed proof accepted")
	}
	if err = tx.Rollback(ctx); err != nil {
		t.Fatal(err)
	}
	tx, err = pool.Begin(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer tx.Rollback(ctx)
	if err = nasKERawNameSizeReserve(ctx, tx, store, rows, strings.Repeat("a", 64), strings.Repeat("b", 64), proof); err != nil {
		t.Fatal(err)
	}
	if err = tx.Commit(ctx); err != nil {
		t.Fatal(err)
	}
	var mode bool
	var key, sha string
	if err = pool.QueryRow(ctx, `SELECT nas_ke_name_size,location,sha256 FROM storage_survivor_reservations WHERE nas_ke_raw AND source_id=$1`, row.ClipID).Scan(&mode, &key, &sha); err != nil || !mode || key != row.Key || sha != raw.SHA256 {
		t.Fatal("typed permanent reservation differs", err)
	}
	if _, err = pool.Exec(ctx, `SELECT storage_survivor_guard_r2_write('stoarama',$1)`, key); err == nil {
		t.Fatal("permanent wire protection bypassed")
	}
	if _, err = check(); err == nil {
		t.Fatal("repeat reservation admitted")
	}
}
