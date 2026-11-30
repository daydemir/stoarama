package api

import (
	"context"
	"testing"
	"time"
)

// TestNASKeep20WidensOnlyForTheBest14Ledger: 0288 derives an effective keep-20
// window from the pinned one and the latest completed Best-14 ledger load. It
// only ever widens: a ledger day before the pinned start moves the start
// earlier, a ledger day on or after the pinned end moves the end later, and a
// stream the load does not name keeps its pinned bounds exactly. No window ever
// narrows, so every file the pin already protected stays protected.
func TestNASKeep20WidensOnlyForTheBest14Ledger(t *testing.T) {
	pool, exec, _ := dayFixture(t)
	ctx := context.Background()
	exec(`INSERT INTO streams(id,provider,external_id,name,slug,source_url,recording_state,local_timezone,capture_type,source_family,execution_class,capture_family,expected_fps)
 VALUES(78,'test','78','ke','ke','https://storage.example.test','off','Asia/Seoul','hls','video_manifest','video_live','continuous_video',30)
 ON CONFLICT (id) DO NOTHING`)
	exec(`INSERT INTO recordings(id,account_id,storage_destination_id,name,stream_url,cron_expr,cron_timezone,status,stream_id,paused_at)
 VALUES(32,47,1,'seoul-ke','https://storage.example.test','* * * * *','Asia/Seoul','paused',78,now()) ON CONFLICT DO NOTHING`)
	// pinned is the recorded pin, effective is what every admission predicate
	// reads.
	pinned := func(stream int64) (start, end time.Time) {
		t.Helper()
		if err := pool.QueryRow(ctx, `SELECT start_at,end_at FROM nas_media_keep20_windows WHERE stream_id=$1`,
			stream).Scan(&start, &end); err != nil {
			t.Fatal(err)
		}
		return start, end
	}
	effective := func(stream int64) (start, end time.Time) {
		t.Helper()
		if err := pool.QueryRow(ctx, `SELECT start_at_effective,end_at_effective FROM nas_media_keep20_effective_windows WHERE stream_id=$1`,
			stream).Scan(&start, &end); err != nil {
			t.Fatal(err)
		}
		return start, end
	}
	// Before any ledger load, every effective window is its pinned one.
	for _, stream := range []int64{3, 78} {
		pStart, pEnd := pinned(stream)
		if start, end := effective(stream); !start.Equal(pStart) || !end.Equal(pEnd) {
			t.Fatalf("stream %d moved with no ledger load: %s..%s", stream, start, end)
		}
	}
	// Stream 78's pinned Seoul window is [2026-08-24, 2026-09-13) local. A ledger
	// of 09-04..09-17 moves only the end; stream 3's pinned Tokyo window is
	// [2026-09-16, 2026-10-06), and a ledger of 09-10..09-23 moves only its start.
	exec(`INSERT INTO nas_cleanup_best14_loads(days_sha256,days,streams) VALUES(repeat('0',64),28,2)`)
	exec(`INSERT INTO nas_cleanup_best14_days(load_id,stream_id,recording_id,local_date)
 SELECT (SELECT max(id) FROM nas_cleanup_best14_loads),78,32,date '2026-09-04' + n FROM generate_series(0,13) n`)
	exec(`INSERT INTO nas_cleanup_best14_days(load_id,stream_id,recording_id,local_date)
 SELECT (SELECT max(id) FROM nas_cleanup_best14_loads),3,30,date '2026-09-10' + n FROM generate_series(0,13) n`)
	seoul, _ := time.LoadLocation("Asia/Seoul")
	start, end := effective(78)
	if !start.Equal(time.Date(2026, 8, 24, 0, 0, 0, 0, seoul)) {
		t.Fatalf("a start inside the ledger widened: %s", start)
	}
	// The last ledger day is 2026-09-17, whose end is the next local midnight.
	if !end.Equal(time.Date(2026, 9, 18, 0, 0, 0, 0, seoul)) {
		t.Fatalf("end did not widen to the last ledger day's end: %s", end)
	}
	var widenedStart, widenedEnd bool
	if err := pool.QueryRow(ctx, `SELECT widened_start,widened_end FROM nas_media_keep20_widenings WHERE stream_id=78`).
		Scan(&widenedStart, &widenedEnd); err != nil || widenedStart || !widenedEnd {
		t.Fatalf("widening evidence: start %v end %v %v", widenedStart, widenedEnd, err)
	}
	tokyo, _ := time.LoadLocation("Asia/Tokyo")
	if start, end := effective(3); !start.Equal(time.Date(2026, 9, 10, 0, 0, 0, 0, tokyo)) ||
		!end.Equal(time.Date(2026, 10, 6, 0, 0, 0, 0, tokyo)) {
		t.Fatalf("stream 3 did not widen its start alone: %s..%s", start, end)
	}
	// The collated span predicate follows the effective window: the widened day is
	// inside, a day before it is outside. Stream 78 is Keep Everything, so this is
	// 0245's collated predicate; 0236's raw span never admits it.
	var span int
	if err := pool.QueryRow(ctx, `SELECT nas_media_keep20_pinned_span(78,'Asia/Seoul',
 (date '2026-09-17')::timestamp AT TIME ZONE 'Asia/Seoul',
 ((date '2026-09-17') + 1)::timestamp AT TIME ZONE 'Asia/Seoul')`).Scan(&span); err != nil || span != 1 {
		t.Fatalf("a widened day is not inside the collated span: %d %v", span, err)
	}
	if err := pool.QueryRow(ctx, `SELECT nas_media_keep20_pinned_span(78,'Asia/Seoul',
 (date '2026-09-18')::timestamp AT TIME ZONE 'Asia/Seoul',
 ((date '2026-09-18') + 1)::timestamp AT TIME ZONE 'Asia/Seoul')`).Scan(&span); err != nil || span != -1 {
		t.Fatalf("a day after the widening is not outside the collated span: %d %v", span, err)
	}
	// 0236's raw span keeps excluding Keep Everything even on a widened day: the
	// effective view has a row for stream 78, so the exclusion has to be in the
	// predicate, not in the view.
	if err := pool.QueryRow(ctx, `SELECT nas_media_keep20_span(78,'Asia/Seoul',
 (date '2026-08-24')::timestamp AT TIME ZONE 'Asia/Seoul',
 ((date '2026-08-24') + 1)::timestamp AT TIME ZONE 'Asia/Seoul')`).Scan(&span); err != nil || span != 0 {
		t.Fatalf("the raw span admitted a Keep Everything stream: %d %v", span, err)
	}
	// The R2->NAS copy admission accepts an item on the widened day: that is how
	// the 12 streams' R2-only best-14 days get their NAS copy.
	var admitted bool
	if err := pool.QueryRow(ctx, `SELECT nas_media_keep20_copy_item(jsonb_build_object('stream_id',78,
 'start_at',(date '2026-09-17')::timestamp AT TIME ZONE 'Asia/Seoul',
 'end_at',((date '2026-09-17') + interval '1 hour')::timestamp AT TIME ZONE 'Asia/Seoul'))`).Scan(&admitted); err != nil || !admitted {
		t.Fatalf("a widened day is refused a NAS copy: %v %v", admitted, err)
	}
	// The same admission through Go: the copy transaction's own validation reads
	// the effective windows as a union of the 28-day copy pin and 0288's derived
	// 20-day window, so it only ever widens. Stream 3's 28-day copy pin starts
	// 09-12; the ledger moved its keep-20 start to 09-10, so 09-10 is outside the
	// copy pin and inside the widening.
	widened, err := Keep20EffectiveWindows(ctx, pool)
	if err != nil {
		t.Fatalf("effective windows: %v", err)
	}
	day := func(start time.Time) NASR2CopyItem {
		return NASR2CopyItem{Kind: NASR2CopyRaw, SourceID: 1, RecordingID: 30, StreamID: 3,
			Bucket: "stoarama", ObjectKey: "managed/acct-47/1.mp4", RelativePath: "tokyo/1.mp4",
			SizeBytes: 100, SHA256: cleanupSHA([]byte("x")), StartAt: start, EndAt: start.Add(time.Hour)}
	}
	inWidened := day(time.Date(2026, 9, 10, 10, 0, 0, 0, tokyo))
	if err := ValidateNASR2CopyItemInWindows(inWidened, widened); err != nil {
		t.Fatalf("a widened day is refused a copy: %v", err)
	}
	pinnedOnly, pinnedWindows, err := Keep28Policy()
	if err != nil || pinnedOnly == "" {
		t.Fatal(err)
	}
	if err := ValidateNASR2CopyItemWithWindows(inWidened, pinnedWindows); err == nil {
		t.Fatal("a widened day passed the pinned-only rule")
	}
	before := day(time.Date(2026, 8, 1, 10, 0, 0, 0, tokyo))
	if err := ValidateNASR2CopyItemInWindows(before, widened); err == nil {
		t.Fatal("a day before both windows was admitted")
	}
	// Only the latest completed load decides: a later load that does not name
	// stream 78 returns it to its pinned window, because the widening is derived
	// and never stored.
	exec(`INSERT INTO nas_cleanup_best14_loads(days_sha256,days,streams) VALUES(repeat('1',64),14,1)`)
	exec(`INSERT INTO nas_cleanup_best14_days(load_id,stream_id,recording_id,local_date)
 SELECT (SELECT max(id) FROM nas_cleanup_best14_loads),3,30,date '2026-01-01' + n FROM generate_series(0,13) n`)
	var pStart, pEnd time.Time
	if err := pool.QueryRow(ctx, `SELECT start_at,end_at FROM nas_media_keep20_windows WHERE stream_id=78`).Scan(&pStart, &pEnd); err != nil {
		t.Fatal(err)
	}
	if start, end := effective(78); !start.Equal(pStart) || !end.Equal(pEnd) {
		t.Fatalf("a stream the latest load does not name kept a widening: %s..%s", start, end)
	}
}
