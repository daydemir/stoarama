package stored

import (
	"bytes"
	"compress/gzip"
	"testing"
	"time"
)

func TestParseAndMeasureRegistry(t *testing.T) {
	plain := []byte(`{
		"schema_version": 1,
		"account_id": 47,
		"generation": "cacb02197de0fc242fa10bb54b03ff7a",
		"recording_ids": [101, 102],
		"assets": {
			"/public/catalog.json": {"key": "datasets/gss/47/assets/cat.json", "size_bytes": 1000, "verified": true}
		},
		"files": {
			"f1": {"key": "joined/a.mp4", "size_bytes": 5000000000, "recording_id": 101, "verified": true},
			"f2": {"key": "joined/b.mp4", "size_bytes": 2500000000, "recording_id": 102, "verified": true},
			"f3_dup_key": {"key": "joined/a.mp4", "size_bytes": 5000000000, "recording_id": 101, "verified": true}
		}
	}`)

	var gz bytes.Buffer
	zw := gzip.NewWriter(&gz)
	if _, err := zw.Write(plain); err != nil {
		t.Fatal(err)
	}
	if err := zw.Close(); err != nil {
		t.Fatal(err)
	}

	m, err := ParseAndMeasureRegistry(gz.Bytes(), 47)
	if err != nil {
		t.Fatalf("ParseAndMeasureRegistry(gzip) failed: %v", err)
	}
	wantBytes := int64(1000 + 5000000000 + 2500000000)
	if m.StoredBytes != wantBytes {
		t.Fatalf("StoredBytes = %d, want %d", m.StoredBytes, wantBytes)
	}
	if m.FileCount != 3 {
		t.Fatalf("FileCount = %d, want 3", m.FileCount)
	}
	if len(m.RecordingIDs) != 2 || m.RecordingIDs[0] != 101 || m.RecordingIDs[1] != 102 {
		t.Fatalf("RecordingIDs = %v, want [101 102]", m.RecordingIDs)
	}

	if _, err := ParseAndMeasureRegistry(plain, 99); err == nil {
		t.Fatalf("expected error on wrong account_id")
	}
}

func TestBillingStateAndMath(t *testing.T) {
	jan1 := time.Date(2027, 1, 1, 0, 0, 0, 0, time.UTC)
	dec16 := time.Date(2026, 12, 16, 12, 0, 0, 0, time.UTC)
	jan2 := time.Date(2027, 1, 2, 0, 0, 0, 0, time.UTC)

	if got := ComputeBillingState(nil, dec16); got != BillingUnscheduled {
		t.Fatalf("nil startsAt -> %q, want unscheduled", got)
	}
	if got := ComputeBillingState(&jan1, dec16); got != BillingScheduled {
		t.Fatalf("before jan1 -> %q, want scheduled", got)
	}
	if got := ComputeBillingState(&jan1, jan1); got != BillingActive {
		t.Fatalf("at jan1 -> %q, want active", got)
	}
	if got := ComputeBillingState(&jan1, jan2); got != BillingActive {
		t.Fatalf("after jan1 -> %q, want active", got)
	}

	// 7.92 TB (7,920,000,000,000 bytes) at $20/TB-mo (2000 cents/TB-mo) = $158.40/mo (15840 cents).
	if got := MonthlyAmountCents(7_920_000_000_000, 2000); got != 15840 {
		t.Fatalf("MonthlyAmountCents(7.92TB, 2000) = %d, want 15840", got)
	}
}
