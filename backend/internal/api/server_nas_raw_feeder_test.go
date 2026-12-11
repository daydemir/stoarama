package api

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"os/exec"
	"reflect"
	"testing"
	"time"
)

// Execute the shipping feeder SQL on the real migrated ledger and catalog, then
// pass its actual item to the native source loader. No mocked window view.
func TestNASR2CopyFeederEffectiveWindows(t *testing.T) {
	f := dayKEReady(t)
	pool, run := f.pool, f.exec
	ctx := context.Background()
	python := os.Getenv("STOARAMA_TEST_PYTHON")
	if python == "" {
		python = "python3"
	}
	const loader = `
import sys
sys.path.insert(0, "../../../ops/jelly/r2copy-autoqueue")
import autoqueue as a
a.skipped = lambda: {109}
a.keep_raw_hours = lambda: sys.argv[2]
print(a.WINDOW_AUTHORITY_SQL if sys.argv[1] == "authority" else a.candidates_sql(100, "'managed/canary.mp4'"))
`
	var pinnedStart, pinnedEnd time.Time
	if err := pool.QueryRow(ctx, "SELECT start_at,end_at FROM nas_media_keep20_windows WHERE stream_id=3").Scan(&pinnedStart, &pinnedEnd); err != nil {
		t.Fatal(err)
	}
	pinnedStart = pinnedStart.In(dayTokyo)
	start := func(day, hour int) time.Time {
		return pinnedStart.AddDate(0, 0, day).Add(time.Duration(hour) * time.Hour)
	}
	keep := fmt.Sprintf("(3,date '%s',10)", start(10, 10).Format(time.DateOnly))
	sql := func(mode string) string {
		t.Helper()
		out, err := exec.Command(python, "-I", "-B", "-c", loader, mode, keep).Output()
		if err != nil {
			t.Fatal(err)
		}
		return string(out)
	}
	query, authSQL := sql("candidates"), sql("authority")
	seed := func(stream, first int) {
		t.Helper()
		// Best-14 starts three local calendar days after the effective start;
		// a new complete load for the *same* public generation is legal.
		run(`INSERT INTO nas_cleanup_best14_loads(days_sha256,days,streams,generation)
 SELECT repeat('b',64),14,1,generation FROM gss_public_generation_pin`)
		run(`INSERT INTO nas_cleanup_best14_days(load_id,stream_id,recording_id,local_date)
 SELECT (SELECT max(id) FROM nas_cleanup_best14_loads),$1,30,$2::date+n FROM generate_series(0,13) n`,
			stream, start(first+3, 0).Format(time.DateOnly))
	}
	add := func(id int64, a, b time.Time, key, path string) {
		t.Helper()
		run(`INSERT INTO recording_clips(id,recording_id,storage_destination_id,endpoint,bucket,object_key,
 size_bytes,etag,sha256,fire_at,clip_start_at,clip_end_at,display_path)
 VALUES($1,30,1,'https://storage.example.test','stoarama',$2,100,'etag',repeat('a',64),$3,$3,$4,$5)`,
			id, key, a, b, path)
	}
	for _, f := range []struct {
		id        int64
		day, hour int
	}{
		{101, 1, 2}, {102, 10, 2}, {103, 21, 2}, {104, 41, 2},
		{105, 10, 11}, // a daytime stitched hour stays deferred
		{106, 10, 10}, // explicit keep-hour exception stays eligible
		{109, 10, 3},  // skip-source-id stays excluded
	} {
		a := start(f.day, f.hour)
		add(f.id, a, a.Add(time.Minute), fmt.Sprintf("managed/fixture/%d.mp4", f.id), fmt.Sprintf("fixture/%d.mp4", f.id))
	}
	add(110, start(10, 4), start(10, 4).Add(time.Minute), "managed/canary.mp4", "fixture/canary.mp4")
	// Exact half-open boundary: both outside on the same window.
	add(111, pinnedStart.Add(-time.Minute), pinnedStart, "managed/fixture/before.mp4", "fixture/before.mp4")
	add(112, pinnedEnd, pinnedEnd.Add(time.Minute), "managed/fixture/after.mp4", "fixture/after.mp4")
	read := func(want ...int64) []NASR2CopyItem {
		t.Helper()
		var raw []byte
		if err := pool.QueryRow(ctx, query).Scan(&raw); err != nil {
			t.Fatal(err)
		}
		var rows []NASR2CopyItem
		if err := json.Unmarshal(raw, &rows); err != nil {
			t.Fatal(err)
		}
		var got []int64
		for _, row := range rows {
			got = append(got, row.SourceID)
		}
		if !reflect.DeepEqual(got, want) {
			t.Fatalf("candidate IDs %v, want %v", got, want)
		}
		return rows
	}
	type authority struct {
		LoadID int64  `json:"load_id"`
		Count  int64  `json:"count"`
		SHA256 string `json:"sha256"`
	}
	fingerprint := func() authority {
		t.Helper()
		var raw []byte
		var v authority
		if err := pool.QueryRow(ctx, authSQL).Scan(&raw); err != nil {
			t.Fatal(err)
		}
		if err := json.Unmarshal(raw, &v); err != nil || v.LoadID <= 0 || len(v.SHA256) != 64 {
			t.Fatalf("bad authority fingerprint: %v %v", v, err)
		}
		return v
	}
	seed(3, 0)
	read(101, 102, 106)
	same := fingerprint()
	seed(3, 5)
	read(102, 103, 106, 112)
	changed := fingerprint()
	if same.LoadID == changed.LoadID || same.SHA256 == changed.SHA256 {
		t.Fatal("same-pin changed ledger was not detected")
	}
	seed(3, 40)
	disjoint := read(104)[0]
	later := fingerprint()
	if changed.LoadID == later.LoadID || changed.SHA256 == later.SHA256 {
		t.Fatal("same-pin disjoint ledger was not detected")
	}
	// Even an appended day to the same load cannot silently extend its edges.
	run(`INSERT INTO nas_cleanup_best14_days(load_id,stream_id,recording_id,local_date)
 SELECT nas_cleanup_best14_current(),3,30,$1::date`, start(57, 0).Format(time.DateOnly))
	appended := fingerprint()
	if appended.LoadID != later.LoadID || appended.Count != later.Count || appended.SHA256 == later.SHA256 {
		t.Fatal("same-load edge drift was not detected")
	}
	// The native loader owns actual identity, hold and path-alias refusals.
	tx, err := BeginNASR2CopyTx(ctx, pool)
	if err != nil {
		t.Fatal(err)
	}
	if _, err = LoadNASR2CopySource(ctx, tx, disjoint); err != nil {
		t.Fatalf("live-only feeder row rejected by native loader: %v", err)
	}
	missing := disjoint
	missing.SourceID = 999999
	if _, err = LoadNASR2CopySource(ctx, tx, missing); !errors.Is(err, errNASR2CopySourceIdentity) {
		t.Fatalf("missing source identity did not refuse: %v", err)
	}
	if err = tx.Rollback(ctx); err != nil {
		t.Fatal(err)
	}
	add(120, start(41, 3), start(41, 3).Add(time.Minute), "managed/fixture/alias.mp4", disjoint.RelativePath)
	tx, err = BeginNASR2CopyTx(ctx, pool)
	if err != nil {
		t.Fatal(err)
	}
	if _, err = LoadNASR2CopySource(ctx, tx, disjoint); !errors.Is(err, errNASR2CopySourceIdentity) {
		t.Fatalf("ambiguous path identity did not refuse: %v", err)
	}
	if err = tx.Rollback(ctx); err != nil {
		t.Fatal(err)
	}
	// Same-generation reload no longer names stream 3: no fallback to pin.
	// KE stream 78's native raw-copy path is still admitted on its live edges.
	seed(78, 40)
	run(`INSERT INTO recording_clips(id,recording_id,storage_destination_id,endpoint,bucket,object_key,
 size_bytes,etag,sha256,fire_at,clip_start_at,clip_end_at,display_path)
 SELECT 130,31,storage_destination_id,endpoint,bucket,'managed/fixture/ke.mp4',
 size_bytes,etag,sha256,fire_at,clip_start_at,clip_end_at,'fixture/ke.mp4'
 FROM recording_clips WHERE id=104`)
	ke := read(130)[0]
	tx, err = BeginNASR2CopyTx(ctx, pool)
	if err != nil {
		t.Fatal(err)
	}
	if _, err = LoadNASR2CopySource(ctx, tx, ke); err != nil {
		t.Fatalf("live KE-only native copy refused: %v", err)
	}
	if err = tx.Rollback(ctx); err != nil {
		t.Fatal(err)
	}
	missingWindow := fingerprint()
	if missingWindow.LoadID == later.LoadID || missingWindow.SHA256 == later.SHA256 {
		t.Fatal("missing stream authority was not detected")
	}
	// No pinned stream identity for this load, so there is no effective row.
	seed(999999, 40)
	read()
	if fingerprint().Count != 0 {
		t.Fatal("unknown stream manufactured an effective window")
	}
}
