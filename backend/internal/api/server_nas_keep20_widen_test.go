package api

import (
	"context"
	"testing"
	"time"
)

// TestNASKeep20IsTheLiveLedgerPlusThreeDays: the keep window is one function of
// the served generation's live Best-14 ledger, per stream, inclusive local dates
// first-3 .. last+3 (owner: "keep 20 Is supposed to be best 14 days +3 more on
// each end, just for safety"). It is not a frozen pin and it is not a widening:
// a stream whose ledger moved has a window that moved with it, and a stream the
// load does not name has no window at all.
func TestNASKeep20IsTheLiveLedgerPlusThreeDays(t *testing.T) {
	f := dayKEReadyHistorical(t)
	ctx := context.Background()
	tokyo, _ := time.LoadLocation("Asia/Tokyo")
	effective := func(stream int64) (start, end time.Time, ok bool) {
		t.Helper()
		var s, e time.Time
		err := f.pool.QueryRow(ctx, `SELECT start_at_effective,end_at_effective FROM nas_media_keep20_effective_windows WHERE stream_id=$1`,
			stream).Scan(&s, &e)
		if err != nil {
			return time.Time{}, time.Time{}, false
		}
		return s, e, true
	}
	// dayBest14Seed loaded stream 3's ledger as 2026-09-19..10-02 and stream 78's
	// as 2026-08-27..09-09. The window is first-3 .. last+3 inclusive: the last
	// day 10-02 ends at local midnight on 10-06, and the first keep day is 09-16.
	start, end, ok := effective(3)
	if !ok {
		t.Fatal("the served ledger names no window for stream 3")
	}
	if !start.Equal(time.Date(2026, 9, 16, 0, 0, 0, 0, tokyo)) {
		t.Fatalf("stream 3 window start is not first-3 local midnights: %s", start.In(tokyo))
	}
	if !end.Equal(time.Date(2026, 10, 6, 0, 0, 0, 0, tokyo)) {
		t.Fatalf("stream 3 window end is not last+3+1 local midnights: %s", end.In(tokyo))
	}
	// Stream 78 retains collated delivery on a ledger day while raw delivery stays fenced.
	var raw, collated int
	err := f.pool.QueryRow(ctx, `SELECT nas_media_keep20_span(78,'Asia/Seoul',$1,$2),
 nas_media_keep20_pinned_span(78,'Asia/Seoul',$1,$2)`, "2026-09-01T00:00:00Z", "2026-09-01T01:00:00Z").Scan(&raw, &collated)
	if err != nil || raw != 0 || collated != 1 {
		t.Fatalf("KE delivery admission: raw=%d collated=%d err=%v", raw, collated, err)
	}
	// The window is derived from the ledger, not read from the pin: move the
	// stream's ledger days and the window follows the ledger while the pin stays
	// exactly where it was.
	var pinnedStart, pinnedEnd time.Time
	if err := f.pool.QueryRow(ctx, `SELECT start_at,end_at FROM nas_media_keep20_windows WHERE stream_id=3`).
		Scan(&pinnedStart, &pinnedEnd); err != nil {
		t.Fatal(err)
	}
	f.exec(`INSERT INTO nas_cleanup_best14_loads(days_sha256,days,streams,generation)
 SELECT repeat('5',64),14,1,generation FROM gss_public_generation_pin`)
	f.exec(`INSERT INTO nas_cleanup_best14_days(load_id,stream_id,recording_id,local_date)
 SELECT (SELECT max(id) FROM nas_cleanup_best14_loads),3,30,date '2026-11-01' + n FROM generate_series(0,13) n`)
	if movedStart, movedEnd, ok := effective(3); !ok ||
		!movedStart.Equal(time.Date(2026, 10, 29, 0, 0, 0, 0, tokyo)) ||
		!movedEnd.Equal(time.Date(2026, 11, 18, 0, 0, 0, 0, tokyo)) {
		t.Fatalf("the window did not follow the ledger: %s..%s", movedStart.In(tokyo), movedEnd.In(tokyo))
	}
	var afterStart, afterEnd time.Time
	if err := f.pool.QueryRow(ctx, `SELECT start_at,end_at FROM nas_media_keep20_windows WHERE stream_id=3`).
		Scan(&afterStart, &afterEnd); err != nil {
		t.Fatal(err)
	}
	if !afterStart.Equal(pinnedStart) || !afterEnd.Equal(pinnedEnd) {
		t.Fatal("the frozen pin moved; it is history, not the window")
	}
	// Restore the fixture's ledger so the remaining assertions use it.
	f.exec(`INSERT INTO nas_cleanup_best14_loads(days_sha256,days,streams,generation)
 SELECT repeat('0',64),28,2,generation FROM gss_public_generation_pin`)
	f.exec(`INSERT INTO nas_cleanup_best14_days(load_id,stream_id,recording_id,local_date)
 SELECT (SELECT max(id) FROM nas_cleanup_best14_loads),3,30,date '2026-09-19' + n FROM generate_series(0,13) n`)
	f.exec(`INSERT INTO nas_cleanup_best14_days(load_id,stream_id,recording_id,local_date)
 SELECT (SELECT max(id) FROM nas_cleanup_best14_loads),78,31,date '2026-08-27' + n FROM generate_series(0,13) n`)
	// The admission predicates read that window: an interval on a keep day is
	// inside and the day after the last keep day is outside.
	var span int
	if err := f.pool.QueryRow(ctx, `SELECT nas_media_keep20_span(3,'Asia/Tokyo',
 (date '2026-10-02')::timestamp AT TIME ZONE 'Asia/Tokyo',
 ((date '2026-10-02') + 1)::timestamp AT TIME ZONE 'Asia/Tokyo')`).Scan(&span); err != nil || span != 1 {
		t.Fatalf("the last Best-14 day is not inside keep-20: %d %v", span, err)
	}
	if err := f.pool.QueryRow(ctx, `SELECT nas_media_keep20_span(3,'Asia/Tokyo',
 (date '2026-10-06')::timestamp AT TIME ZONE 'Asia/Tokyo',
 ((date '2026-10-06') + 1)::timestamp AT TIME ZONE 'Asia/Tokyo')`).Scan(&span); err != nil || span != -1 {
		t.Fatalf("the day after the last keep day is not outside: %d %v", span, err)
	}
	// An in-window raw is a copy candidate; a day outside the window is refused.
	day := func(d time.Time) NASR2CopyItem {
		return NASR2CopyItem{Kind: NASR2CopyRaw, SourceID: 1, RecordingID: 30, StreamID: 3,
			Bucket: "stoarama", ObjectKey: "managed/acct-47/1.mp4", RelativePath: "tokyo/1.mp4",
			SizeBytes: 100, SHA256: cleanupSHA([]byte("x")), StartAt: d, EndAt: d.Add(time.Hour)}
	}
	windows, err := Keep20AuthorityWindows(ctx, f.pool)
	if err != nil {
		t.Fatalf("keep window authority: %v", err)
	}
	in := day(time.Date(2026, 10, 2, 10, 0, 0, 0, tokyo))
	if err := ValidateNASR2CopyItemWithWindows(in, windows); err != nil {
		t.Fatalf("an in-window day is refused a copy: %v", err)
	}
	out := day(time.Date(2026, 10, 8, 10, 0, 0, 0, tokyo))
	if err := ValidateNASR2CopyItemWithWindows(out, windows); err == nil {
		t.Fatal("a day outside the served ledger's window was admitted")
	}
	// A stream the served ledger does not name has no window anywhere.
	if _, _, ok := effective(17268); ok {
		t.Fatal("a stream the served ledger does not name has a window")
	}
	if err := ValidateNASR2CopyItemWithWindows(NASR2CopyItem{Kind: NASR2CopyRaw, SourceID: 2, RecordingID: 99,
		StreamID: 17268, Bucket: "stoarama", ObjectKey: "managed/acct-47/2.mp4", RelativePath: "x/2.mp4",
		SizeBytes: 100, SHA256: cleanupSHA([]byte("y")), StartAt: in.StartAt, EndAt: in.EndAt}, windows); err == nil {
		t.Fatal("an unknown stream was admitted a copy")
	}
}

// TestNASKeep20FollowsPublication: the window is the ledger of the generation
// the public delivery pin serves. A newer load for another generation is history:
// it does not move any window. Once the pin moves to that generation, the load
// becomes the authority and the windows move with it.
func TestNASKeep20FollowsPublication(t *testing.T) {
	f := dayKEReadyHistorical(t)
	ctx := context.Background()
	tokyo, _ := time.LoadLocation("Asia/Tokyo")
	effective := func(stream int64) (time.Time, time.Time) {
		t.Helper()
		var s, e time.Time
		if err := f.pool.QueryRow(ctx, `SELECT start_at_effective,end_at_effective FROM nas_media_keep20_effective_windows WHERE stream_id=$1`,
			stream).Scan(&s, &e); err != nil {
			t.Fatalf("stream %d: %v", stream, err)
		}
		return s, e
	}
	before, _ := effective(3)
	// A later load for a generation the pin does not serve. Its days are far
	// away; if it were authority, stream 3's window would jump to 2026-01.
	f.exec(`INSERT INTO nas_cleanup_best14_loads(days_sha256,days,streams,generation) VALUES(repeat('2',64),14,1,repeat('a',32))`)
	f.exec(`INSERT INTO nas_cleanup_best14_days(load_id,stream_id,recording_id,local_date)
 SELECT (SELECT max(id) FROM nas_cleanup_best14_loads),3,30,date '2026-01-01' + n FROM generate_series(0,13) n`)
	if got, _ := effective(3); !got.Equal(before) {
		t.Fatalf("an unpublished generation's ledger moved the window: %s", got.In(tokyo))
	}
	var current *int64
	if err := f.pool.QueryRow(ctx, `SELECT nas_cleanup_best14_current()`).Scan(&current); err != nil {
		t.Fatal(err)
	}
	if current != nil {
		t.Skip("fixture pin already serves an unstamped load; nothing to compare")
	}
	// Publish that generation: the same load is now the authority.
	f.exec(`UPDATE gss_public_generation_pin SET generation=repeat('a',32)`)
	if got, _ := effective(3); !got.Equal(time.Date(2026, 1, 1, 0, 0, 0, 0, tokyo).AddDate(0, 0, 0)) {
		t.Fatalf("the served generation's ledger did not become the window: %s", got.In(tokyo))
	}
}
