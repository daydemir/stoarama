package main

import (
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/daydemir/stoarama/backend/internal/collation"
)

// The repair ledger export: done rows need a repaired/ key, size and both
// sha256s; every row names one clip once.
func TestReadRepairLedger(t *testing.T) {
	dir := t.TempDir()
	write := func(body string) string {
		p := filepath.Join(dir, "ledger.tsv")
		if err := os.WriteFile(p, []byte(body), 0o600); err != nil {
			t.Fatal(err)
		}
		return p
	}
	const header = "clip_id\tstatus\torig_sha256\trepaired_key\trepaired_size\trepaired_sha256\n"
	a, b := strings.Repeat("a", 64), strings.Repeat("b", 64)
	got, err := readRepairLedger(write(header + "7\tdone\t" + a + "\trepaired/managed/x.mp4\t10\t" + b + "\n8\tfailed\t\t\t\t\n9\tskipped_signature\t\t\t\t\n"))
	if err != nil || len(got) != 3 || got[7] != (clipRepair{status: repairDone, originalSHA: a, key: "repaired/managed/x.mp4", size: 10, sha: b}) || got[8].status != "failed" {
		t.Fatalf("ledger %+v %v", got, err)
	}
	if none, err := readRepairLedger(""); err != nil || none != nil {
		t.Fatalf("no ledger: %v %v", none, err)
	}
	if empty, err := readRepairLedger(write(header)); err != nil || empty == nil || len(empty) != 0 {
		t.Fatalf("explicit empty ledger: %v %v", empty, err)
	}
	for name, body := range map[string]string{
		"no header":         "7\tdone\t" + a + "\trepaired/x\t10\t" + b + "\n",
		"twice":             header + "8\tfailed\t\t\t\t\n8\tfailed\t\t\t\t\n",
		"done outside":      header + "7\tdone\t" + a + "\tmanaged/x.mp4\t10\t" + b + "\n",
		"done without size": header + "7\tdone\t" + a + "\trepaired/x.mp4\t\t" + b + "\n",
		"done without sha":  header + "7\tdone\t" + a + "\trepaired/x.mp4\t10\t\n",
		"short row":         header + "7\tdone\n",
	} {
		if _, err := readRepairLedger(write(body)); err == nil {
			t.Fatalf("%s accepted", name)
		}
	}
}

// A fresh hour cannot silently assume that the omitted authoritative repair
// ledger means no clip needs repair. An explicit empty export is different.
func TestRepairedSourcesRequiresLedger(t *testing.T) {
	clip := collation.Clip{ClipID: 7, ObjectKey: "managed/x.mp4", SHA256: strings.Repeat("a", 64)}
	if _, err := repairedSources([]collation.Clip{clip}, nil); err == nil || !strings.Contains(err.Error(), "--repair-ledger") {
		t.Fatalf("omitted repair ledger was accepted: %v", err)
	}
	if got, err := repairedSources([]collation.Clip{clip}, map[int64]clipRepair{}); err != nil || len(got) != 1 || got[0].ObjectKey != clip.ObjectKey {
		t.Fatalf("explicit empty ledger: %+v %v", got, err)
	}
	for _, status := range []repairStatus{"failed", "skipped_signature", "pending"} {
		if _, err := repairedSources([]collation.Clip{clip}, map[int64]clipRepair{7: {status: status}}); err == nil {
			t.Fatalf("unresolved ledger status %s was silently read from original", status)
		}
	}
}

func TestRestoreClipsRequiresExactLedgerSource(t *testing.T) {
	original := collation.Clip{ClipID: 7, Bucket: "b", ObjectKey: "managed/x.mp4", SizeBytes: 10, SHA256: strings.Repeat("a", 64)}
	repair := clipRepair{status: repairDone, originalSHA: original.SHA256, key: "repaired/managed/x.mp4", size: 12, sha: strings.Repeat("b", 64)}
	ledger := map[int64]clipRepair{7: repair}
	if _, err := restoreClips([]collation.Clip{original}, []collation.Clip{original}, ledger); err == nil {
		t.Fatal("old raw restore bypassed known repair")
	}
	repaired := original
	repaired.ObjectKey, repaired.SizeBytes, repaired.SHA256 = repair.key, repair.size, repair.sha
	if got, err := restoreClips([]collation.Clip{repaired}, []collation.Clip{original}, ledger); err != nil || got[0].ObjectKey != repaired.ObjectKey {
		t.Fatalf("exact registered repaired source: %+v %v", got, err)
	}
	if _, err := restoreClips([]collation.Clip{original}, []collation.Clip{original}, nil); err == nil {
		t.Fatal("restore accepted omitted ledger")
	}
	original.KnownBroken = true
	if _, err := repairedSources([]collation.Clip{original}, ledger); err == nil {
		t.Fatal("completed repair accepted conflicting known-broken flag")
	}
}
