package api

import (
	"context"
	"testing"
	"time"
)

// TestNASKeep20KeepsThe0245AdmissionSplit: the ledger window is a function of
// the served ledger, not a widening, so it inherits no Keep Everything
// exemption of its own. 0245 opened exactly two paths for Keep Everything
// streams - collated delivery (nas_media_keep20_pinned_span) and the R2->NAS
// copy item (nas_media_keep20_copy_item) - and left general raw/joined delivery
// (nas_media_keep20_span) and stitch admission (nas_media_keep20_scope) closed.
// Replaying the predicates over live KE pins showed the opposite: with the
// ledger authority naming a KE stream, span and scope admitted its intervals,
// which reaches raw and joined delivery outside STOP. This pins the split on
// both sides of the ledger: a named KE stream and an empty ledger.
func TestNASKeep20KeepsThe0245AdmissionSplit(t *testing.T) {
	f := dayKEReady(t)
	ctx := context.Background()
	seoul, _ := time.LoadLocation("Asia/Seoul")
	tokyo, _ := time.LoadLocation("Asia/Tokyo")
	// Stream 78's served ledger is 2026-08-27..09-09, so this interval is well
	// inside its authoritative keep window.
	start := time.Date(2026, 9, 1, 10, 0, 0, 0, seoul)
	end := start.Add(time.Hour)
	span := func(stream int64, tz string, a, b time.Time) int {
		t.Helper()
		var v int
		if err := f.pool.QueryRow(ctx, `SELECT nas_media_keep20_span($1,$2,$3,$4)`, stream, tz, a, b).Scan(&v); err != nil {
			t.Fatal(err)
		}
		return v
	}
	var scope, copyItem bool
	var pinnedCopy int
	query := func(sql string, dst any, args ...any) {
		t.Helper()
		if err := f.pool.QueryRow(ctx, sql, args...).Scan(dst); err != nil {
			t.Fatal(err)
		}
	}
	check := func(label string) {
		t.Helper()
		st := start.Format(time.RFC3339Nano)
		en := end.Format(time.RFC3339Nano)
		query(`SELECT nas_media_keep20_scope(78,$1::timestamptz,$2::timestamptz)`, &scope, start, end)
		query(`SELECT nas_media_keep20_copy_item(jsonb_build_object('stream_id',78,'start_at',$1::text,'end_at',$2::text))`, &copyItem, st, en)
		if got := span(78, "Asia/Seoul", start, end); got != 0 {
			t.Fatalf("%s: general raw/joined span admitted a Keep Everything stream: %d", label, got)
		}
		if scope {
			t.Fatalf("%s: stitch scope admitted a Keep Everything stream", label)
		}
		// The two paths 0245 did open stay open on the same interval.
		query(`SELECT nas_media_keep20_pinned_span(78,'Asia/Seoul',$1::timestamptz,$2::timestamptz)`, &pinnedCopy, start, end)
		if pinnedCopy != 1 {
			t.Fatalf("%s: collated delivery lost its Keep Everything admission", label)
		}
		if !copyItem {
			t.Fatalf("%s: the R2->NAS copy item lost its Keep Everything admission", label)
		}
		// A non-Keep-Everything stream keeps the general admission it had.
		if got := span(3, "Asia/Tokyo", time.Date(2026, 10, 2, 10, 0, 0, 0, tokyo), time.Date(2026, 10, 2, 11, 0, 0, 0, tokyo)); got != 1 {
			t.Fatalf("%s: general delivery is no longer admitted for stream 3", label)
		}
	}
	check("served ledger")
	// The same predicates with no authoritative load: every path refuses, so an
	// unknown ledger can never admit Keep Everything (or anything else) to
	// general delivery, and no legacy pin stands in for it.
	//
	// Reaching the empty state needs no pin movement (0290 refuses a generation
	// with no load, which is the point). The ledger is append-only for real work,
	// so this throwaway schema disables its own guard trigger just long enough to
	// unload it, then restores it exactly.
	f.exec(`ALTER TABLE nas_cleanup_best14_days DISABLE TRIGGER USER`)
	f.exec(`ALTER TABLE nas_cleanup_best14_loads DISABLE TRIGGER USER`)
	f.exec(`DELETE FROM nas_cleanup_best14_days`)
	f.exec(`DELETE FROM nas_cleanup_best14_loads`)
	f.exec(`ALTER TABLE nas_cleanup_best14_days ENABLE TRIGGER USER`)
	f.exec(`ALTER TABLE nas_cleanup_best14_loads ENABLE TRIGGER USER`)
	var current *int64
	if err := f.pool.QueryRow(ctx, `SELECT nas_cleanup_best14_current()`).Scan(&current); err != nil {
		t.Fatal(err)
	}
	if current != nil {
		t.Fatal("the fixture still has an authoritative load")
	}
	if got := span(78, "Asia/Seoul", start, end); got != 0 {
		t.Fatalf("empty ledger: general span admitted Keep Everything: %d", got)
	}
	if got := span(3, "Asia/Tokyo", start, end); got != 0 {
		t.Fatalf("empty ledger: general span admitted a stream: %d", got)
	}
	query(`SELECT nas_media_keep20_scope(78,$1::timestamptz,$2::timestamptz)`, &scope, start, end)
	if scope {
		t.Fatal("empty ledger: stitch scope admitted Keep Everything")
	}
	query(`SELECT nas_media_keep20_pinned_span(78,'Asia/Seoul',$1::timestamptz,$2::timestamptz)`, &pinnedCopy, start, end)
	if pinnedCopy != 0 {
		t.Fatal("empty ledger: collated delivery admitted a stream with no window")
	}
	query(`SELECT nas_media_keep20_copy_item(jsonb_build_object('stream_id',78,'start_at',$1::text,'end_at',$2::text))`, &copyItem,
		start.Format(time.RFC3339Nano), end.Format(time.RFC3339Nano))
	if copyItem {
		t.Fatal("empty ledger: copy item admitted a stream with no window")
	}
}

func mustLoad(t *testing.T, name string) *time.Location {
	t.Helper()
	loc, err := time.LoadLocation(name)
	if err != nil {
		t.Fatal(err)
	}
	return loc
}

// The authority derives its edges from the ledger alone, so a "widening" input
// cannot exist; this test asserts the property that replaced it - a stream the
// ledger names always yields an interval whose start is on or before the last
// day's end, and a stream it does not name yields nothing at all.
func TestNASKeep20WindowIsWellFormed(t *testing.T) {
	_, windows, err := Keep28Policy()
	if err != nil {
		t.Fatal(err)
	}
	for id, w := range windows {
		if !w.End.After(w.Start) {
			t.Fatalf("stream %d has an empty frozen pin", id)
		}
	}
	// The authority map is per-stream and only ever refuses an unknown stream;
	// an empty map refuses every item, which is the unknown hold.
	item := NASR2CopyItem{Kind: NASR2CopyRaw, SourceID: 1, RecordingID: 31, StreamID: 78,
		Bucket: "stoarama", ObjectKey: "managed/ke/1.mp4", RelativePath: "ke/1.mp4",
		SizeBytes: 100, SHA256: cleanupSHA([]byte("x")),
		StartAt: time.Date(2026, 8, 18, 10, 0, 0, 0, time.UTC), EndAt: time.Date(2026, 8, 18, 10, 1, 0, 0, time.UTC),
	}
	if err := ValidateNASR2CopyItemWithWindows(item, nil); err == nil {
		t.Fatal("an empty authority admitted an item")
	}
	if err := ValidateNASR2CopyItemWithWindows(item, map[int64]Keep28Window{}); err == nil {
		t.Fatal("an empty authority admitted an item")
	}
}
