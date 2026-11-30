package api

import (
	"testing"
	"time"
)

// TestNASKeep20WideningAdmitsTheBest14Copy: 0288's widening is what makes the
// 12 streams' R2-only Best-14 days copy candidates. A day outside the pinned
// 28-day selection but inside the widened keep-20 is refused by the pinned-only
// validation and admitted once the widening is applied - and the reverse never
// happens, because a widening only adds days.
func TestNASKeep20WideningAdmitsTheBest14Copy(t *testing.T) {
	_, pinned, err := Keep28Policy()
	if err != nil {
		t.Fatal(err)
	}
	seoul, _ := time.LoadLocation("Asia/Seoul")
	// Stream 78's pinned window is Seoul [2026-08-20, 2026-09-17). A Best-14
	// ledger day before it is outside the pin, exactly as 17251/17268's 09-25 are.
	item := NASR2CopyItem{
		Kind: NASR2CopyRaw, SourceID: 1, RecordingID: 31, StreamID: 78,
		Bucket: "stoarama", ObjectKey: "managed/ke/1.mp4", RelativePath: "ke/1.mp4",
		SizeBytes: 100, SHA256: cleanupSHA([]byte("x")),
		StartAt: time.Date(2026, 8, 18, 10, 0, 0, 0, seoul), EndAt: time.Date(2026, 8, 18, 10, 1, 0, 0, seoul),
	}
	if err := ValidateNASR2CopyItemWithWindows(item, pinned); err == nil {
		t.Fatal("a day outside the pinned selection was admitted")
	}
	widened := WidenKeep20Windows(pinned, []Keep20WindowWidening{{
		StreamID: 78, Timezone: "Asia/Seoul",
		PinnedFrom: pinned[78].Start, PinnedTo: pinned[78].End,
		From: time.Date(2026, 8, 18, 0, 0, 0, 0, seoul), To: pinned[78].End,
	}})
	if err := ValidateNASR2CopyItemWithWindows(item, widened); err != nil {
		t.Fatalf("a widened Best-14 day is refused its NAS copy: %v", err)
	}
	// A day before the widening is still refused: widening only adds days.
	item.StartAt, item.EndAt = item.StartAt.AddDate(0, 0, -1), item.EndAt.AddDate(0, 0, -1)
	if err := ValidateNASR2CopyItemWithWindows(item, widened); err == nil {
		t.Fatal("a day before the widening was admitted")
	}
	// A widening row that would narrow a window is ignored, never applied.
	narrowed := WidenKeep20Windows(pinned, []Keep20WindowWidening{{
		StreamID: 78, Timezone: "Asia/Seoul",
		PinnedFrom: pinned[78].Start, PinnedTo: pinned[78].End,
		From: pinned[78].Start.AddDate(0, 0, 1), To: pinned[78].End,
	}})
	if !narrowed[78].Start.Equal(pinned[78].Start) || !narrowed[78].End.Equal(pinned[78].End) {
		t.Fatalf("a narrowing row was applied: %s..%s", narrowed[78].Start, narrowed[78].End)
	}
}
