package main

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"os"
	"path/filepath"
	"strings"
	"testing"
)

type retireFixture struct {
	dir                                                      string
	list, k, served, release, roster, protect, fresh, ledger string
	fake                                                     *fakeStore
}

func writeRetireFile(t *testing.T, path, body string) string {
	t.Helper()
	if err := os.WriteFile(path, []byte(body), 0o600); err != nil {
		t.Fatal(err)
	}
	return path
}

// newRetireFixture lists a, b and c live; K holds k1, the live generation serves
// s1, the roster names a (released) and r1, and the DB protects held/ by prefix.
func newRetireFixture(t *testing.T, list string) *retireFixture {
	t.Helper()
	d := t.TempDir()
	f := &retireFixture{dir: d}
	f.list = writeRetireFile(t, filepath.Join(d, "list.tsv"), list)
	f.k = writeRetireFile(t, filepath.Join(d, "k.jsonl"), `{"key":"x/k1","size":1,"source":"served"}`+"\n")
	f.served = writeRetireFile(t, filepath.Join(d, "served.txt"), "x/s1\n")
	f.release = writeRetireFile(t, filepath.Join(d, "release.txt"), "x/a\n")
	f.roster = writeRetireFile(t, filepath.Join(d, "roster.tsv"), "page_link\tx/a\npage_link\tx/r1\n")
	f.protect = writeRetireFile(t, filepath.Join(d, "protect.tsv"), "owner_keep_prefix\tx/held/\n")
	f.fresh = writeRetireFile(t, filepath.Join(d, "fresh.tsv"), "x/a\t10\te1\t1\nx/b\t20\te2\t1\nx/c\t30\te3\t1\n")
	f.ledger = filepath.Join(d, "ledger.jsonl")
	f.fake = newFakeStore("stoarama", map[string]fakeObject{"x/a": {10, "e1"}, "x/b": {20, "e2"}, "x/c": {30, "e3"},
		"x/k1": {1, "k"}, "x/s1": {1, "s"}, "x/r1": {1, "r"}, "x/held/h": {1, "h"}})
	prev := newObjectStore
	newObjectStore = func(_ repairScopeProof) (objectStore, error) { return f.fake, nil }
	t.Cleanup(func() { newObjectStore = prev })
	return f
}

func (f *retireFixture) args(t *testing.T, extra ...string) []string {
	t.Helper()
	data, err := os.ReadFile(f.list)
	if err != nil {
		t.Fatal(err)
	}
	sum := sha256.Sum256(data)
	return append([]string{"--basis", "outside-keep", "--list", f.list, "--expected-sha256", hex.EncodeToString(sum[:]),
		"--fresh-listing", f.fresh, "--keep", f.k, "--served", f.served, "--roster-release", f.release,
		"--refuse-keys", f.roster, "--db-protect", f.protect, "--allowed-prefix", "x/", "--ledger", f.ledger}, extra...)
}

func ledgerOutcomes(t *testing.T, path string) map[string]outcome {
	t.Helper()
	data, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	lines := strings.Split(strings.TrimSpace(string(data)), "\n")
	var head retireHeader
	if err := json.Unmarshal([]byte(lines[0]), &head); err != nil || head.Basis != basisOutsideKeep {
		t.Fatalf("bad ledger header %q", lines[0])
	}
	out := map[string]outcome{}
	for _, l := range lines[1:] {
		var row ledgerRow
		if err := json.Unmarshal([]byte(l), &row); err != nil {
			t.Fatal(err)
		}
		out[row.Key] = row.Outcome
	}
	return out
}

func TestRetireDeletesTheReviewedList(t *testing.T) {
	f := newRetireFixture(t, "x/a\t10\nx/b\t20\n")
	if err := runRetire(context.Background(), f.args(t)); err != nil {
		t.Fatal(err)
	}
	got := ledgerOutcomes(t, f.ledger)
	if got["x/a"] != outcomeDeleted || got["x/b"] != outcomeDeleted || len(got) != 2 {
		t.Fatalf("ledger %v", got)
	}
	if f.fake.keeps("x/a") || f.fake.keeps("x/b") || !f.fake.keeps("x/c", "x/k1", "x/s1", "x/r1", "x/held/h") {
		t.Fatal("wrong objects left")
	}
}

func TestRetireRefusesWholeRunOnAnyProtectedKey(t *testing.T) {
	for name, key := range map[string]string{"k": "x/k1\t1", "served": "x/s1\t1", "roster": "x/r1\t1",
		"db_prefix": "x/held/h\t1", "outside_prefix": "y/z\t1"} {
		t.Run(name, func(t *testing.T) {
			f := newRetireFixture(t, "x/b\t20\n"+key+"\n")
			if err := runRetire(context.Background(), f.args(t)); err == nil || !strings.Contains(err.Error(), "protected") {
				t.Fatalf("want protected refusal, got %v", err)
			}
			if f.fake.deleteCount() != 0 || !f.fake.keeps("x/b") {
				t.Fatal("a refused run must send nothing")
			}
		})
	}
}

func TestRetireRefusesReleaseOfAServedKey(t *testing.T) {
	f := newRetireFixture(t, "x/b\t20\n")
	writeRetireFile(t, f.release, "x/a\nx/s1\n")
	if err := runRetire(context.Background(), f.args(t)); err == nil || !strings.Contains(err.Error(), "serves") {
		t.Fatalf("want served-release refusal, got %v", err)
	}
	if f.fake.deleteCount() != 0 {
		t.Fatal("nothing may be sent")
	}
}

func TestRetireSkipsKeyChangedSinceTheList(t *testing.T) {
	f := newRetireFixture(t, "x/b\t20\nx/c\t31\n")
	if err := runRetire(context.Background(), f.args(t)); err != nil {
		t.Fatal(err)
	}
	got := ledgerOutcomes(t, f.ledger)
	if got["x/b"] != outcomeDeleted || got["x/c"] != outcomeSkippedChanged || !f.fake.keeps("x/c") {
		t.Fatalf("ledger %v", got)
	}
}

func TestRetireStopsWhenAnInputChangesBetweenBatches(t *testing.T) {
	prev := deleteBatchSize
	deleteBatchSize = 1
	t.Cleanup(func() { deleteBatchSize = prev })
	f := newRetireFixture(t, "x/a\t10\nx/b\t20\n")
	f.fake.beforeDelete = func() { writeRetireFile(t, f.k, `{"key":"x/b","size":20,"source":"served"}`+"\n") }
	err := runRetire(context.Background(), f.args(t))
	if err == nil || !strings.Contains(err.Error(), "pinned input changed") {
		t.Fatalf("want input-changed stop, got %v", err)
	}
	if f.fake.deleteCount() != 1 || !f.fake.keeps("x/b") {
		t.Fatal("the batch after the change must not be sent")
	}
}

func TestRetireRefusesUnreviewedListAndUnknownBasis(t *testing.T) {
	f := newRetireFixture(t, "x/b\t20\n")
	args := f.args(t)
	for i, a := range args {
		if a == "--expected-sha256" {
			args[i+1] = strings.Repeat("0", 64)
		}
	}
	if err := runRetire(context.Background(), args); err == nil || !strings.Contains(err.Error(), "reviewed") {
		t.Fatalf("want sha refusal, got %v", err)
	}
	args = f.args(t)
	args[1] = "anything"
	if err := runRetire(context.Background(), args); err == nil || !strings.Contains(err.Error(), `want "outside-keep" or "v3-custody"`) {
		t.Fatalf("want basis refusal, got %v", err)
	}
	if f.fake.deleteCount() != 0 {
		t.Fatal("nothing may be sent")
	}
}

func TestRetireLimitIsACanary(t *testing.T) {
	f := newRetireFixture(t, "x/a\t10\nx/b\t20\nx/c\t30\n")
	if err := runRetire(context.Background(), f.args(t, "--limit", "2")); err != nil {
		t.Fatal(err)
	}
	if f.fake.keeps("x/a") || f.fake.keeps("x/b") || !f.fake.keeps("x/c") {
		t.Fatal("limit 2 must delete exactly the first two")
	}
}

func TestRetireReleasedRosterKeyLosesOnlyItsPageLinkHold(t *testing.T) {
	f := newRetireFixture(t, "x/a\t10\n")
	writeRetireFile(t, f.protect, "page_link\tx/a\npage_link\tx/b\n")
	if err := runRetire(context.Background(), f.args(t)); err != nil {
		t.Fatal(err)
	}
	if f.fake.keeps("x/a") {
		t.Fatal("released x/a must go despite its page_link row")
	}
	f = newRetireFixture(t, "x/b\t20\n")
	writeRetireFile(t, f.protect, "page_link\tx/b\n")
	if err := runRetire(context.Background(), f.args(t)); err == nil || !strings.Contains(err.Error(), "page_link") {
		t.Fatalf("unreleased page_link key must refuse, got %v", err)
	}
	f = newRetireFixture(t, "x/a\t10\n")
	writeRetireFile(t, f.protect, "page_link\tx/a\nnas_cleanup_hold\tx/a\n")
	if err := runRetire(context.Background(), f.args(t)); err == nil || !strings.Contains(err.Error(), "nas_cleanup_hold") {
		t.Fatalf("a NAS cleanup hold must refuse even a released key, got %v", err)
	}
}

func TestRetireFailsWhenTheWireRefusesAKey(t *testing.T) {
	f := newRetireFixture(t, "x/a\t10\nx/b\t20\n")
	f.fake.failKeys["x/b"] = "AccessDenied"
	if err := runRetire(context.Background(), f.args(t)); err == nil || !strings.Contains(err.Error(), "not deleted") {
		t.Fatalf("want failure exit, got %v", err)
	}
	if got := ledgerOutcomes(t, f.ledger); got["x/a"] != outcomeDeleted || got["x/b"] != outcomeFailed {
		t.Fatalf("ledger %v", got)
	}
}

// TestRetireRowsStopsAtTheFirstFailedBatch: a batch with any failed member is written to the ledger and the run
// ends there; the next batch is never sent.
func TestRetireRowsStopsAtTheFirstFailedBatch(t *testing.T) {
	fake := newFakeStore("stoarama", map[string]fakeObject{"x/a": {10, "e1"}, "x/b": {20, "e2"}})
	fake.failKeys["x/a"] = "InternalError"
	var got []ledgerRow
	record := func(out []ledgerRow) error { got = append(got, out...); return nil }
	rows := []retireRow{{Key: "x/a", Size: 10}, {Key: "x/b", Size: 20}}
	err := retireRows(context.Background(), fake, rows, map[string]int64{"x/a": 10, "x/b": 20}, map[string]string{}, map[string]string{}, 0, 1, record)
	if err == nil || !strings.Contains(err.Error(), "no further batch") {
		t.Fatalf("want a stop, got %v", err)
	}
	if fake.deletes != 1 || len(got) != 1 || got[0].Outcome != outcomeFailed || !fake.keeps("x/b") {
		t.Fatalf("sent %d batches, ledger %v", fake.deletes, got)
	}
}

func TestRetireRefusesEmptyK(t *testing.T) {
	f := newRetireFixture(t, "x/b\t20\n")
	writeRetireFile(t, f.k, "")
	if err := runRetire(context.Background(), f.args(t)); err == nil || !strings.Contains(err.Error(), "empty K") {
		t.Fatalf("want empty-K refusal, got %v", err)
	}
}

func TestRetireReleaseNeverWaivesAStrongerHoldInEitherOrder(t *testing.T) {
	for _, protect := range []string{"page_link\tx/a\nnas_copy_pending\tx/a\n", "nas_copy_pending\tx/a\npage_link\tx/a\n"} {
		f := newRetireFixture(t, "x/a\t10\n")
		writeRetireFile(t, f.protect, protect)
		if err := runRetire(context.Background(), f.args(t)); err == nil || !strings.Contains(err.Error(), "nas_copy_pending") {
			t.Fatalf("order %q: want nas_copy_pending refusal, got %v", protect, err)
		}
		if f.fake.deleteCount() != 0 {
			t.Fatal("nothing may be sent")
		}
	}
}
