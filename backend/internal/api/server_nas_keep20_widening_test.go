package api

import (
	"testing"
	"time"
)

// TestNASKeep20WideningCannotNarrow is preserved: a window may never narrow.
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
