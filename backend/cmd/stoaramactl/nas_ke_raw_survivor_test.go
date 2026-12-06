package main

import (
	"bytes"
	"compress/gzip"
	"context"
	"crypto/md5"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/daydemir/stoarama/backend/internal/r2"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
)

func rawFixtureRow(body []byte) nasKERawRow {
	h := md5.Sum(body)
	d := sha256.Sum256(body)
	return nasKERawRow{ClipID: 11, RecordingID: 31, StreamID: 78, Path: "example/October/10-Saturday/a.mp4", Day: "2026-10-10",
		Bucket: "stoarama", Key: "managed/ke/a.mp4", Size: int64(len(body)), ETag: hex.EncodeToString(h[:]), SHA256: hex.EncodeToString(d[:])}
}
func TestKERawRosterAndReviewedK(t *testing.T) {
	row := rawFixtureRow([]byte("abc"))
	line, _ := json.Marshal(row)
	if _, err := parseNASKERawRows(bytes.NewReader(line)); err != nil {
		t.Fatal(err)
	}
	for _, mut := range []func(*nasKERawRow){
		func(r *nasKERawRow) { r.ETag = "" }, func(r *nasKERawRow) { r.ETag += "-2" }, func(r *nasKERawRow) { r.SHA256 = "" },
		func(r *nasKERawRow) { r.Bucket = "wrong" }, func(r *nasKERawRow) { r.Path = "../a" }, func(r *nasKERawRow) { r.Size = 0 },
		func(r *nasKERawRow) { r.Day = "bad" }, func(r *nasKERawRow) { r.ClipID = 0 },
	} {
		r := row
		mut(&r)
		raw, _ := json.Marshal(r)
		if _, err := parseNASKERawRows(bytes.NewReader(raw)); err == nil {
			t.Fatalf("invalid row accepted: %+v", r)
		}
	}
	if _, err := parseNASKERawRows(bytes.NewReader(append(append(line, '\n'), line...))); err == nil {
		t.Fatal("duplicate accepted")
	}
	for _, reason := range []string{"ke_raw", "served_live", "ke_raw,served_live"} {
		var raw bytes.Buffer
		z := gzip.NewWriter(&raw)
		z.Write([]byte(row.Key + "\t" + reason + "\n"))
		z.Close()
		f := filepath.Join(t.TempDir(), "k.tsv.gz")
		if err := os.WriteFile(f, raw.Bytes(), 0600); err != nil {
			t.Fatal(err)
		}
		_, err := nasKERawCheckK(f, nasKESurvivorSHA(raw.Bytes()), []nasKERawRow{row})
		if (err == nil) != strings.Contains(reason, "ke_raw") {
			t.Fatalf("K %s: %v", reason, err)
		}
		if _, err := nasKERawCheckK(f, strings.Repeat("0", 64), []nasKERawRow{row}); err == nil {
			t.Fatal("wrong reviewed digest accepted")
		}
	}
}
func TestKERawProveActuallyHashesBytes(t *testing.T) {
	body := []byte("abc")
	row := rawFixtureRow(body)
	for _, c := range []struct {
		body   []byte
		etag   string
		status int
		want   bool
	}{
		{body, row.ETag, 200, true}, {[]byte("xyz"), row.ETag, 200, false}, {body, row.ETag + "-2", 200, false}, {body, row.ETag, 206, false}, {body, row.ETag, 302, false},
	} {
		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			w.Header().Set("ETag", `"`+c.etag+`"`)
			w.Header().Set("Content-Length", "3")
			w.WriteHeader(c.status)
			if r.Method == http.MethodGet {
				w.Write(c.body)
			}
		}))
		store, err := r2.New(context.Background(), r2.Config{AccessKey: "test", SecretKey: "test", Region: "auto", Bucket: "stoarama", Endpoint: srv.URL})
		if err != nil {
			t.Fatal(err)
		}
		got, err := nasKERawProve(context.Background(), store, []nasKERawRow{row})
		srv.Close()
		if (err == nil) != c.want {
			t.Fatalf("proof accepted wrong bytes/status or refused exact: %+v %v %v", c, got, err)
		}
		if c.want && (len(got) != 1 || got[0].ReadSHA256 != row.SHA256 || got[0].HeadETag != row.ETag || got[0].HeadStatus != 200) {
			t.Fatalf("proof data: %+v", got)
		}
	}
}

func TestKERawReservationUsesActualWriterFenceAndProof(t *testing.T) {
	ctx := context.Background()
	pool := keLoaderFixture(t, "ke_raw_reservation")
	body := []byte("abc")
	row := rawFixtureRow(body)
	row.ClipID = 99000001
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("ETag", `"`+row.ETag+`"`)
		w.Header().Set("Content-Length", "3")
		if r.Method == http.MethodGet {
			w.Write(body)
		}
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
	exec(`INSERT INTO nas_cleanup_best14_loads(days_sha256,days,streams,generation)
 SELECT repeat('a',64),14,1,generation FROM gss_public_generation_pin`)
	exec(`INSERT INTO nas_cleanup_best14_days(load_id,stream_id,recording_id,local_date)
 SELECT (SELECT max(id) FROM nas_cleanup_best14_loads),78,31,date '2026-08-27'+n FROM generate_series(0,13)n`)
	exec(`INSERT INTO recording_clips(id,recording_id,storage_destination_id,endpoint,bucket,object_key,size_bytes,etag,sha256,
 fire_at,clip_start_at,clip_end_at,display_path)
 VALUES($1,31,1,$2,'stoarama',$3,$4,$5,$6,'2026-10-10T01:00:00Z','2026-10-10T01:00:00Z','2026-10-10T01:01:00Z',$7)`,
		row.ClipID, srv.URL, row.Key, row.Size, row.ETag, row.SHA256, row.Path)
	exec(`INSERT INTO nas_inventory_files(connection_id,clip_id,recording_id,relative_path,size_bytes,sha256,state,verified_at,client_updated_at)
 VALUES(13,$1,31,$2,$3,$4,'present',now()-interval '1 minute',now())`, row.ClipID, row.Path, row.Size, row.SHA256)
	if err = nasKERawCheckRows(ctx, pool, []nasKERawRow{row}, store.Bucket(), store.EndpointSHA256()); err == nil {
		t.Fatal("missing writer fence accepted")
	}
	exec(`INSERT INTO r2_retirement_writer_fences(bucket,endpoint_sha256) VALUES('stoarama',$1)`, store.EndpointSHA256())
	exec(`ALTER TABLE r2_retirement_writer_fences DISABLE TRIGGER r2_writer_fence_transition;
 UPDATE r2_retirement_writer_fences SET drain_not_before=now()-interval '1 day';
 ALTER TABLE r2_retirement_writer_fences ENABLE TRIGGER r2_writer_fence_transition`)
	rows := []nasKERawRow{row}
	if err = nasKERawCheckRows(ctx, pool, rows, store.Bucket(), store.EndpointSHA256()); err != nil {
		t.Fatal(err)
	}
	// H2 (0337): a later load that omits the clip leaves its latest-load stitched cover empty, and the CLI still refuses
	// a raw reservation for it once a key that ever covered it left R2.
	keLeftR2(t, pool, row.ClipID, func(tx pgx.Tx, left bool) {
		if err := nasKERawCheckRows(ctx, tx, rows, store.Bucket(), store.EndpointSHA256()); (err == nil) == left {
			t.Fatalf("raw check with the old cover left R2 %v: %v", left, err)
		}
	})
	if _, err = nasKERawProve(ctx, store, rows); err != nil {
		t.Fatal(err)
	}
	var n int
	if err = pool.QueryRow(ctx, "SELECT count(*) FROM storage_survivor_reservations").Scan(&n); err != nil || n != 0 {
		t.Fatal("read-only proof reserved", n, err)
	}
	tx, err := pool.Begin(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer tx.Rollback(ctx)
	if err = nasKERawReserve(ctx, tx, store, rows, strings.Repeat("a", 64), strings.Repeat("b", 64)); err != nil {
		t.Fatal(err)
	}
	if err = tx.Commit(ctx); err != nil {
		t.Fatal(err)
	}
	var key, hash, tag string
	if err = pool.QueryRow(ctx, `SELECT location,sha256,etag FROM storage_survivor_reservations WHERE nas_ke_raw AND source_id=$1`, row.ClipID).Scan(&key, &hash, &tag); err != nil || key != row.Key || hash != row.SHA256 || tag != row.ETag {
		t.Fatal("reservation identity differs", err)
	}
	if err = pool.QueryRow(ctx, `SELECT count(*) FROM nas_cleanup_ke_raw_cover($1)`, row.ClipID).Scan(&n); err != nil || n != 1 {
		t.Fatal("exact approved reservation not visible", n, err)
	}
	keLeftR2(t, pool, row.ClipID, func(tx pgx.Tx, left bool) {
		var n int
		if err := tx.QueryRow(ctx, `SELECT count(*) FROM nas_cleanup_ke_raw_cover($1)`, row.ClipID).Scan(&n); err != nil || (n == 0) != left {
			t.Fatalf("raw cover with the old cover left R2 %v: %d %v", left, n, err)
		}
	})
	if err = nasKERawCheckRows(ctx, pool, rows, store.Bucket(), store.EndpointSHA256()); err == nil {
		t.Fatal("repeat load admitted")
	}
}

// keLeftR2 runs check in a rolled-back transaction where load A's survivor row names an old cover of clip and a later
// load B omits the clip: first as is (left=false), then with ke_v3_key_left_r2 stubbed to name the old cover
// (left=true). The real left-R2 state (custody plus a cover transfer) is r2prune's H2 fixture; this isolates the
// any-load clause that alone keeps such a clip closed once the latest load stops naming it.
func keLeftR2(t *testing.T, pool *pgxpool.Pool, clip int64, check func(tx pgx.Tx, left bool)) {
	t.Helper()
	ctx := context.Background()
	tx, err := pool.Begin(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer tx.Rollback(ctx)
	for _, q := range []struct {
		sql  string
		args []any
	}{
		{`INSERT INTO nas_cleanup_ke_survivor_loads(survivors_sha256,outputs,clips,covers) VALUES(repeat('7',64),1,1,1)`, nil},
		{`INSERT INTO nas_cleanup_ke_survivors(load_id,output_id,object_key,size_bytes,sha256,etag,clip_id,source)
 SELECT max(id),1,'joined/h2/old.mp4',10,repeat('c',64),repeat('a',32),$1,'ke-cover' FROM nas_cleanup_ke_survivor_loads`, []any{clip}},
		{`INSERT INTO nas_cleanup_ke_survivor_loads(survivors_sha256,outputs,clips,covers) VALUES(repeat('8',64),1,1,1)`, nil},
		{`INSERT INTO nas_cleanup_ke_survivors(load_id,output_id,object_key,size_bytes,sha256,etag,clip_id,source)
 SELECT max(id),2,'joined/h2/other.mp4',10,repeat('c',64),repeat('a',32),$1,'ke-cover' FROM nas_cleanup_ke_survivor_loads`, []any{clip + 1}},
	} {
		if _, err := tx.Exec(ctx, q.sql, q.args...); err != nil {
			t.Fatal(err)
		}
	}
	check(tx, false)
	if _, err := tx.Exec(ctx, `CREATE OR REPLACE FUNCTION ke_v3_key_left_r2(k text) RETURNS boolean LANGUAGE sql STABLE AS $$ SELECT $1 = 'joined/h2/old.mp4' $$`); err != nil {
		t.Fatal(err)
	}
	check(tx, true)
}
