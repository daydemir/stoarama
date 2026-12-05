package main

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"sync/atomic"
	"testing"
	"time"
)

// twoBatchFixture plans two admitted keys, one per batch, with a serial run.
// Each candidate is held by its own R2 same-bytes survivor in K.
type twoBatchFixture struct {
	*admissionFixture
	fresh, summary, manifest string
	keys, copies             []string
}

func newTwoBatchFixture(t *testing.T) *twoBatchFixture {
	t.Helper()
	a := newAdmissionFixture(t)
	keys := []string{"joined/nightly-collation-v2/objects/one.mp4", "joined/nightly-collation-v2/objects/two.mp4"}
	copies := []string{"joined/recovery/objects/one-copy.mp4", "joined/recovery/objects/two-copy.mp4"}
	for _, k := range keys {
		a.addIdentities(t, collatedIdentity(k))
	}
	// A "same" survivor proves equal bytes only through a single-part MD5 ETag
	// on both the candidate and the copy, so the fixture plans them with one.
	for _, k := range keys {
		a.etags[k] = md5ETagA
	}
	rows := []any{keepObject{Key: a.ke, Size: 106, SHA256: shaOf(a.ke), ETag: keETag, Source: "ke-serve"}}
	var srows []any
	listing := map[string]int64{a.ke: 106}
	for i, k := range keys {
		rows = append(rows, keepObject{Key: copies[i], Size: 100, SHA256: shaOf(k), ETag: md5ETagA, Source: "served"})
		srows = append(srows, survivorRow{Key: k, SHA256: shaOf(k),
			Survivor: survivorRef{Store: "r2", Key: copies[i], Size: 100, SHA256: shaOf(k), Kind: "same"}})
		listing[k], listing[copies[i]] = 100, 100
	}
	a.setKeep(t, rows...)
	a.addReceipts(t, keys...)
	writeJSONL(t, a.files.survivors, srows...)
	fresh, summary, manifest, sum := a.plan(t, listing)
	if sum.Delete.Objects != 2 {
		t.Fatalf("want two admitted rows, got %+v (%+v)", sum.Delete, sum.ByClass)
	}
	prev := deleteBatchSize
	deleteBatchSize = 1
	t.Cleanup(func() { deleteBatchSize = prev })
	return &twoBatchFixture{admissionFixture: a, fresh: fresh, summary: summary, manifest: manifest, keys: keys, copies: copies}
}

// store is a fake holding both candidates and both survivors.
func (f *twoBatchFixture) store() *fakeStore {
	return newFakeStore("stoarama", map[string]fakeObject{
		f.keys[0]: {100, md5ETagA}, f.keys[1]: {100, md5ETagA},
		f.copies[0]: {100, md5ETagA}, f.copies[1]: {100, md5ETagA},
		f.ke: {106, keETag}})
}

// TestBatchOneFailureSendsNothingForBatchTwo forces the first batch's candidate
// HEAD to fail: the second batch must never reach the wire.
func TestBatchOneFailureSendsNothingForBatchTwo(t *testing.T) {
	f := newTwoBatchFixture(t)
	fake := f.store()
	fake.objects[f.keys[0]] = fakeObject{100, "overwritten"}
	ledger, err := f.deleteAgainst(t, fake, f.fresh, f.summary, f.manifest)
	if err == nil {
		t.Fatal("a failed candidate HEAD must abort the run")
	}
	if fake.deleteCount() != 0 {
		t.Fatalf("no batch may be sent after a failed proof, got %d", fake.deleteCount())
	}
	_, rows := ledgerRows(t, ledger)
	if len(rows) != 1 || rows[0].Outcome != outcomeSkippedSurvivor || rows[0].Key != f.keys[0] {
		t.Fatalf("want the failing batch recorded skipped_survivor, got %+v", rows)
	}
}

// TestCandidateOverwrittenBetweenPlanAndBatch rewrites the candidate's ETag
// after the plan: R2 has no conditional delete, so the pre-batch HEAD is the
// only overwrite window and it must stop the batch.
func TestCandidateOverwrittenBetweenPlanAndBatch(t *testing.T) {
	a := newAdmissionFixture(t)
	fresh, summary, manifest, _ := a.plan(t, map[string]int64{a.cand: 100, a.cover: 400, a.ke: 106})
	fake := newFakeStore("stoarama", map[string]fakeObject{
		a.cover: {400, coverETag}, a.cand: {100, "rewritten"}, a.ke: {106, keETag}})
	ledger, err := a.deleteAgainst(t, fake, fresh, summary, manifest)
	if err == nil {
		t.Fatal("an overwritten candidate must abort the batch")
	}
	if fake.deleteCount() != 0 || !fake.keeps(a.cand) {
		t.Fatalf("an overwritten candidate sent %d DeleteObjects", fake.deleteCount())
	}
	_, rows := ledgerRows(t, ledger)
	if len(rows) != 1 || rows[0].Outcome != outcomeSkippedSurvivor || !strings.Contains(rows[0].Detail, "head_etag") {
		t.Fatalf("want skipped_survivor with head_etag, got %+v", rows)
	}
}

// TestCandidateWithoutReceiptIsProtected keeps a candidate whose independent
// receipt is missing or describes different bytes.
func TestCandidateWithoutReceiptIsProtected(t *testing.T) {
	for name, mutate := range map[string]func(t *testing.T, a *admissionFixture){
		"missing receipt": func(t *testing.T, a *admissionFixture) {
			writeJSONL(t, a.files.candidateReceipts,
				candidateReceipt{Key: a.ke, Size: 106, ETag: keETag, SHA256: shaOf(a.ke), Source: "catalog"})
		},
		"receipt sha differs": func(t *testing.T, a *admissionFixture) {
			writeJSONL(t, a.files.candidateReceipts,
				candidateReceipt{Key: a.cand, Size: 100, ETag: "e", SHA256: shaOf("other bytes"), Source: "full_body"},
				candidateReceipt{Key: a.ke, Size: 106, ETag: keETag, SHA256: shaOf(a.ke), Source: "catalog"})
		},
		"receipt size differs": func(t *testing.T, a *admissionFixture) {
			writeJSONL(t, a.files.candidateReceipts,
				candidateReceipt{Key: a.cand, Size: 99, ETag: "e", SHA256: shaOf(a.cand), Source: "full_body"},
				candidateReceipt{Key: a.ke, Size: 106, ETag: keETag, SHA256: shaOf(a.ke), Source: "catalog"})
		},
	} {
		t.Run(name, func(t *testing.T) {
			a := newAdmissionFixture(t)
			mutate(t, a)
			got, reason, sum := planOne(t, a, 100)
			if got != protectCandidateUnverified || reason != "candidate_unverified" {
				t.Fatalf("got %s (%s), want candidate_unverified", got, reason)
			}
			if sum.Delete.Objects != 0 {
				t.Fatalf("an unverified candidate must not delete: %+v", sum.Delete)
			}
		})
	}
}

// TestDuplicateCandidateReceiptsRefuse refuses two conflicting receipts for one
// candidate before any wire call.
func TestDuplicateCandidateReceiptsRefuse(t *testing.T) {
	a := newAdmissionFixture(t)
	writeJSONL(t, a.files.candidateReceipts,
		candidateReceipt{Key: a.cand, Size: 100, ETag: "e", SHA256: shaOf(a.cand), Source: "full_body"},
		candidateReceipt{Key: a.cand, Size: 100, ETag: "e", SHA256: shaOf("other"), Source: "catalog"})
	if _, err := loadAdmission(newInputSet(), a.files); err == nil {
		t.Fatal("two different receipts for one candidate must refuse")
	}
}

// TestFutureNASReceiptRefuses refuses a readback dated in the future at load.
func TestFutureNASReceiptRefuses(t *testing.T) {
	a := newAdmissionFixture(t)
	// A receipt more than two minutes ahead of now is not skew, it is a claim
	// no clock can support.
	future := time.Now().UTC().Add(5 * time.Minute).Truncate(time.Second).Format(time.RFC3339)
	writeJSONL(t, a.files.survivors, survivorRow{Key: a.cand, SHA256: shaOf(a.cand),
		Survivor: survivorRef{Store: "nas", RelativePath: "nas/old.mp4", Size: 100, SHA256: shaOf(a.cand), Kind: "same"}})
	writeJSONL(t, a.files.nasKeep20, map[string]any{"relative_path": "nas/old.mp4", "size": 100,
		"sha256": shaOf(a.cand), "verified_at": future})
	dir := t.TempDir()
	listing := writeFile(t, dir, "snapshot.tsv", a.cand+"\t100\te\t"+fmt.Sprint(w0)+"\n")
	args := append([]string{"--snapshot", listing, "--out", filepath.Join(dir, "plan")}, a.ruleFlags()...)
	if err := runPlan(args); err == nil || !strings.Contains(err.Error(), "future") {
		t.Fatalf("a readback dated in the future must refuse, got %v", err)
	}
	if _, err := os.Stat(filepath.Join(dir, "plan")); !os.IsNotExist(err) {
		t.Fatalf("a refused plan wrote an output directory: %v", err)
	}
}

// TestNASReceiptAgesOutBetweenBatches proves the per-batch age re-check: a
// receipt that was live at run start but expires before batch 2 keeps batch 2
// off the wire.
func TestNASReceiptAgesOutBetweenBatches(t *testing.T) {
	a := newAdmissionFixture(t)
	keys := []string{"joined/nightly-collation-v2/objects/one.mp4", "joined/nightly-collation-v2/objects/two.mp4"}
	for _, k := range keys {
		a.addIdentities(t, collatedIdentity(k))
	}
	a.setKeep(t, keepObject{Key: a.ke, Size: 106, SHA256: shaOf(a.ke), ETag: keETag, Source: "ke-serve"})
	verified := time.Now().UTC().Add(-50 * time.Minute).Truncate(time.Second)
	var srows, nrows []any
	for _, k := range keys {
		path := "nas/" + k
		srows = append(srows, survivorRow{Key: k, SHA256: shaOf(k),
			Survivor: survivorRef{Store: "nas", RelativePath: path, Size: 100, SHA256: shaOf(k), Kind: "same"}})
		nrows = append(nrows, nasReceipt{RelativePath: path, Size: 100, SHA256: shaOf(k), VerifiedAt: verified.Format(time.RFC3339)})
	}
	writeJSONL(t, a.files.survivors, srows...)
	writeJSONL(t, a.files.nasKeep20, nrows...)
	a.addReceipts(t, keys...)
	fresh, summary, manifest, sum := a.plan(t, map[string]int64{keys[0]: 100, keys[1]: 100, a.ke: 106})
	if sum.Delete.Objects != 2 {
		t.Fatalf("want two admitted NAS survivors, got %+v (%+v)", sum.Delete, sum.ByClass)
	}
	prev := deleteBatchSize
	deleteBatchSize = 1
	t.Cleanup(func() { deleteBatchSize = prev })

	fake := newFakeStore("stoarama", map[string]fakeObject{keys[0]: {100, "e"}, keys[1]: {100, "e"}, a.ke: {106, keETag}})
	// The first batch runs at 50m of receipt age; the second sees 80m, past the
	// 1h bound this run is given.
	base := time.Now().UTC()
	prevClock := clock
	clock = func() time.Time { return base }
	t.Cleanup(func() { clock = prevClock })
	fake.beforeDelete = func() { clock = func() time.Time { return base.Add(30 * time.Minute) } }
	ledger, err := a.deleteAgainst(t, fake, fresh, summary, manifest, "--nas-max-age", "1h")
	if err == nil || !strings.Contains(err.Error(), "aged out") {
		t.Fatalf("an expiring receipt must abort batch 2, got %v", err)
	}
	if fake.deleteCount() != 1 {
		t.Fatalf("only batch 1 may be sent, got %d DeleteObjects", fake.deleteCount())
	}
	if !fake.keeps(keys[1]) {
		t.Fatal("the second batch must not be sent")
	}
	_, rows := ledgerRows(t, ledger)
	sawAged := false
	for _, r := range rows {
		if r.Outcome == outcomeSkippedSurvivor && strings.Contains(r.Detail, "aged out") {
			sawAged = true
		}
	}
	if !sawAged {
		t.Fatalf("batch 2 must record the aged receipt, got %+v", rows)
	}
}

// TestDuplicateManifestKeyRefuses refuses a manifest naming one key twice before
// any HEAD or DeleteObjects.
func TestDuplicateManifestKeyRefuses(t *testing.T) {
	a := newAdmissionFixture(t)
	fresh, summaryPath, manifest, _ := a.plan(t, map[string]int64{a.cand: 100, a.cover: 400, a.ke: 106})
	body, err := os.ReadFile(manifest)
	if err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(manifest, append(body, body...), 0o600); err != nil {
		t.Fatal(err)
	}
	sumBody, err := os.ReadFile(summaryPath)
	if err != nil {
		t.Fatal(err)
	}
	var sum summary
	if err := json.Unmarshal(sumBody, &sum); err != nil {
		t.Fatal(err)
	}
	sum.ManifestSHA256 = mustSHA(t, manifest)
	raw, err := json.Marshal(sum)
	if err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(summaryPath, raw, 0o600); err != nil {
		t.Fatal(err)
	}
	fake := newFakeStore("stoarama", map[string]fakeObject{a.cover: {400, coverETag}, a.cand: {100, "e"}, a.ke: {106, keETag}})
	if _, err := a.deleteAgainst(t, fake, fresh, summaryPath, manifest); err == nil || !strings.Contains(err.Error(), "duplicate") {
		t.Fatalf("a duplicate manifest key must refuse, got %v", err)
	}
	if fake.deleteCount() != 0 || len(fake.heads) != 0 {
		t.Fatalf("a duplicate manifest key sent %d deletes and %d HEADs", fake.deleteCount(), len(fake.heads))
	}
}

// TestNegativeLimitRefuses refuses a negative --limit before any wire call.
func TestNegativeLimitRefuses(t *testing.T) {
	a := newAdmissionFixture(t)
	fresh, summary, manifest, _ := a.plan(t, map[string]int64{a.cand: 100, a.cover: 400, a.ke: 106})
	fake := newFakeStore("stoarama", map[string]fakeObject{a.cover: {400, coverETag}, a.cand: {100, "e"}, a.ke: {106, keETag}})
	if _, err := a.deleteAgainst(t, fake, fresh, summary, manifest, "--limit", "-1"); err == nil {
		t.Fatal("a negative --limit must refuse")
	}
	if fake.deleteCount() != 0 || len(fake.heads) != 0 {
		t.Fatalf("a negative --limit sent %d deletes and %d HEADs", fake.deleteCount(), len(fake.heads))
	}
	// A limit larger than the manifest is a manifest this run did not review.
	fake = newFakeStore("stoarama", map[string]fakeObject{a.cover: {400, coverETag}, a.cand: {100, "e"}, a.ke: {106, keETag}})
	if _, err := a.deleteAgainst(t, fake, fresh, summary, manifest, "--limit", "5"); err == nil {
		t.Fatal("a --limit larger than the manifest must refuse")
	}
	if fake.deleteCount() != 0 {
		t.Fatalf("an over-large --limit sent %d deletes", fake.deleteCount())
	}
}

// TestKeepListOnlyGrows refuses a keep list missing a key the previous run kept,
// or one that changed a key's bytes.
func TestKeepListOnlyGrows(t *testing.T) {
	a := newAdmissionFixture(t)
	dir := t.TempDir()
	dropped := "joined/recovery/objects/dropped.mp4"
	previous := writeFile(t, dir, "keep-previous.jsonl",
		fmt.Sprintf(`{"key":%q,"size":400,"sha256":%q,"etag":%q,"source":"ke-cover"}`+"\n",
			dropped, shaOf(dropped), "dropped-etag"))
	a.files.keepPrevious = previous
	if _, err := loadAdmission(newInputSet(), a.files); err == nil || !strings.Contains(err.Error(), "may only grow") {
		t.Fatalf("a dropped keep-previous key must refuse, got %v", err)
	}
	// Same key, different bytes: also a refusal.
	previous = writeFile(t, dir, "keep-previous-2.jsonl",
		fmt.Sprintf(`{"key":%q,"size":401,"sha256":%q,"etag":%q,"source":"ke-cover"}`+"\n",
			a.cover, shaOf(a.cover), coverETag))
	a.files.keepPrevious = previous
	if _, err := loadAdmission(newInputSet(), a.files); err == nil {
		t.Fatal("a changed keep-previous row must refuse")
	}
	// The whole previous list is still present: accepted.
	a.files.keepPrevious = a.files.keep[0]
	if _, err := loadAdmission(newInputSet(), a.files); err != nil {
		t.Fatalf("a growing keep list must load: %v", err)
	}
}

// TestKeepSourcesMustBeCovered refuses a run that names a source no keep row
// carries, and an empty list.
func TestKeepSourcesMustBeCovered(t *testing.T) {
	a := newAdmissionFixture(t)
	a.files.keepSources = "ke-cover,rollback"
	if _, err := loadAdmission(newInputSet(), a.files); err == nil || !strings.Contains(err.Error(), "rollback") {
		t.Fatalf("a missing keep source must refuse, got %v", err)
	}
	a.files.keepSources = ""
	if _, err := loadAdmission(newInputSet(), a.files); err == nil {
		t.Fatal("an empty --keep-sources must refuse")
	}
	// An empty keep list is never a complete one.
	empty := writeFile(t, t.TempDir(), "empty.jsonl", "")
	a.files.keep = []string{empty}
	a.files.keepPrevious = empty
	a.files.keepSources = "served"
	if _, err := loadAdmission(newInputSet(), a.files); err == nil || !strings.Contains(err.Error(), "empty") {
		t.Fatalf("an empty keep list must refuse, got %v", err)
	}
}

// TestInputChangeBetweenBatchesStopsBatchTwo is the re-pin regression. Batch 1 is
// on the wire, then one pinned input changes; batch 2 rests on inputs no longer
// identical to the reviewed plan, so it must not be sent and the run must error.
// The keep list growing to name batch 2's own candidate is the worst case.
func TestInputChangeBetweenBatchesStopsBatchTwo(t *testing.T) {
	cases := map[string]func(t *testing.T, f *twoBatchFixture){
		"keep list grows to keep batch 2": func(t *testing.T, f *twoBatchFixture) {
			f.appendKeep(t, f.files.keep[0],
				keepObject{Key: f.keys[1], Size: 100, SHA256: shaOf(f.keys[1]), ETag: md5ETagA, Source: "served"})
		},
		"keep everything roster changes": func(t *testing.T, f *twoBatchFixture) {
			// A new controller row names a key outside this batch, so no
			// decision changes: only the re-pin can stop batch 2.
			addRow(t, f.files.controller,
				`{"type":"key","bucket":"stoarama","key":"managed/acct-47/a_folder/hold.mp4","reasons":["live_stitch_input"]}`)
		},
		"survivor proof changes": func(t *testing.T, f *twoBatchFixture) {
			writeJSONL(t, f.files.survivors)
		},
		"lock read-back changes": func(t *testing.T, f *twoBatchFixture) {
			// A read-back re-taken mid-run (or a lock rule edited) must never
			// stand in for the one the batch's survivors were proven against.
			writeLock(t, filepath.Dir(f.files.lockReadback), filepath.Base(f.files.lockReadback),
				"joined/recovery/", "joined/staging/")
		},
		"fresh listing changes": func(t *testing.T, f *twoBatchFixture) {
			// A listing re-taken mid-run must never stand in for the one the
			// batch's identities were checked against.
			addRow(t, f.fresh, "joined/nightly-collation-v2/objects/three.mp4\t100\te\t1")
		},
	}
	for name, mutate := range cases {
		t.Run(name, func(t *testing.T) {
			f := newTwoBatchFixture(t)
			fake := f.store()
			fake.beforeDelete = func() { mutate(t, f) }
			ledger, err := f.deleteAgainst(t, fake, f.fresh, f.summary, f.manifest)
			if err == nil {
				t.Fatal("a pinned input changing between batches must error the run")
			}
			if fake.deleteCount() != 1 {
				t.Fatalf("batch 2 must never be sent, got %d DeleteObjects", fake.deleteCount())
			}
			if !fake.keeps(f.keys[1]) {
				t.Fatal("batch 2's candidate must survive")
			}
			_, rows := ledgerRows(t, ledger)
			saw := false
			for _, r := range rows {
				if r.Key == f.keys[1] && r.Outcome == outcomeSkippedSurvivor &&
					(strings.Contains(r.Detail, "pinned input changed") || strings.Contains(r.Detail, "best14-pins")) {
					saw = true
				}
			}
			if !saw {
				t.Fatalf("batch 2 must be recorded as refused by the re-pin, got %+v", rows)
			}
		})
	}
}

// addRow appends one raw line to a file, as an edited roster would.
func addRow(t *testing.T, path, line string) {
	t.Helper()
	f, err := os.OpenFile(path, os.O_APPEND|os.O_WRONLY, 0)
	if err != nil {
		t.Error(err)
		return
	}
	defer f.Close()
	if _, err := f.WriteString(line + "\n"); err != nil {
		t.Error(err)
	}
}

// appendKeep appends rows to an existing keep file, as an operator widening K
// would between batches.
func (f *twoBatchFixture) appendKeep(t *testing.T, path string, rows ...any) {
	t.Helper()
	file, err := os.OpenFile(path, os.O_APPEND|os.O_WRONLY, 0)
	if err != nil {
		t.Error(err)
		return
	}
	defer file.Close()
	enc := json.NewEncoder(file)
	for _, row := range rows {
		if err := enc.Encode(row); err != nil {
			t.Error(err)
			return
		}
	}
}

// TestLockReadbackIsRequiredAndPinned refuses a run with no lock read-back and
// refuses a delete whose read-back is not the plan's, before any wire call:
// widening the lock set is a new proof, not a rerun.
func TestLockReadbackIsRequiredAndPinned(t *testing.T) {
	a := newAdmissionFixture(t)
	fresh, summary, manifest, _ := a.plan(t, map[string]int64{a.cand: 100, a.cover: 400, a.ke: 106})
	// Required: a run with no read-back never loads.
	heldPath, heldBucket := a.files.lockReadback, a.files.lockBucket
	a.files.lockReadback, a.files.lockBucket = "", ""
	if _, err := loadAdmission(newInputSet(), a.files); err == nil ||
		!strings.Contains(err.Error(), "--lock-readback") {
		t.Fatalf("a run with no lock read-back must refuse, got %v", err)
	}
	a.files.lockReadback, a.files.lockBucket = heldPath, heldBucket
	// A read-back naming no bucket also refuses.
	a.files.lockBucket = ""
	if _, err := loadAdmission(newInputSet(), a.files); err == nil ||
		!strings.Contains(err.Error(), "--lock-bucket") {
		t.Fatalf("a run with no --lock-bucket must refuse, got %v", err)
	}
	a.files.lockBucket = heldBucket
	// Pinned: a delete whose read-back moved no longer matches the plan.
	fake := newFakeStore("stoarama", map[string]fakeObject{a.cover: {400, coverETag}, a.cand: {100, "e"}, a.ke: {106, keETag}})
	widened := writeLock(t, t.TempDir(), "lock.json", "joined/recovery/", "joined/staging/")
	if _, err := a.deleteAgainst(t, fake, fresh, summary, manifest, "--lock-readback", widened); err == nil {
		t.Fatal("a changed --lock-readback must refuse the run")
	}
	if fake.deleteCount() != 0 || len(fake.heads) != 0 {
		t.Fatalf("a changed lock read-back sent %d deletes and %d HEADs", fake.deleteCount(), len(fake.heads))
	}
}

// TestLockReadbackAdmitsOnlyIndefiniteEnabledRules derives the locked prefixes
// from the read-back alone: only an enabled rule with an Indefinite condition
// and a non-empty prefix freezes a survivor. Age or Date conditions, disabled
// rules and an empty prefix each contribute nothing, so the cover survivor sits
// outside every derived prefix and the candidate is kept.
func TestLockReadbackAdmitsOnlyIndefiniteEnabledRules(t *testing.T) {
	for name, tc := range map[string]struct {
		rule  lockRule
		admit bool
	}{
		"indefinite enabled admits": {lockRule{Enabled: true, Prefix: "joined/recovery/", Condition: lockCondition{"Indefinite"}}, true},
		"age condition refuses":     {lockRule{Enabled: true, Prefix: "joined/recovery/", Condition: lockCondition{"Age"}}, false},
		"date condition refuses":    {lockRule{Enabled: true, Prefix: "joined/recovery/", Condition: lockCondition{"Date"}}, false},
		"disabled refuses":          {lockRule{Enabled: false, Prefix: "joined/recovery/", Condition: lockCondition{"Indefinite"}}, false},
		"empty prefix refuses":      {lockRule{Enabled: true, Prefix: "", Condition: lockCondition{"Indefinite"}}, false},
	} {
		t.Run(name, func(t *testing.T) {
			a := newAdmissionFixture(t)
			body, err := json.Marshal(map[string]any{
				"result":  map[string]any{"rules": []lockRule{tc.rule}},
				"success": true,
			})
			if err != nil {
				t.Fatal(err)
			}
			a.files.lockReadback = writeFile(t, t.TempDir(), "lock.json", string(body)+"\n")
			got, reason, sum := planOne(t, a, 100)
			if tc.admit {
				if got == protectSurvivorUnlocked {
					t.Fatalf("an indefinite enabled rule must admit, got %s (%s)", got, reason)
				}
				if sum.Delete.Objects != 1 {
					t.Fatalf("want the candidate admitted, got %+v (%+v)", sum.Delete, sum.ByClass)
				}
				return
			}
			if got != protectSurvivorUnlocked || reason != "survivor_unlocked" {
				t.Fatalf("got %s (%s), want survivor_unlocked", got, reason)
			}
			if sum.Delete.Objects != 0 || sum.ByClass[protectSurvivorUnlocked] == nil {
				t.Fatalf("a rule that names no indefinite prefix must protect: %+v %+v", sum.Delete, sum.ByClass)
			}
		})
	}
}

// TestLockReadbackBareRulesShape accepts the {"rules":[...]} body Cloudflare's
// dashboard export uses, so a re-saved read-back is not silently empty.
func TestLockReadbackBareRulesShape(t *testing.T) {
	a := newAdmissionFixture(t)
	body, err := json.Marshal(map[string]any{"rules": []lockRule{
		{Enabled: true, Prefix: "joined/recovery/", Condition: lockCondition{"Indefinite"}}}})
	if err != nil {
		t.Fatal(err)
	}
	a.files.lockReadback = writeFile(t, t.TempDir(), "lock.json", string(body)+"\n")
	if _, _, sum := planOne(t, a, 100); sum.Delete.Objects != 1 {
		t.Fatalf("the bare rules shape must admit: %+v (%+v)", sum.Delete, sum.ByClass)
	}
}

// TestLockReadbackSuccessFalseRefuses refuses a body the service itself calls
// unsuccessful, at plan and before any wire call in delete.
func TestLockReadbackSuccessFalseRefuses(t *testing.T) {
	a := newAdmissionFixture(t)
	body, err := json.Marshal(map[string]any{
		"result": map[string]any{"rules": []lockRule{
			{Enabled: true, Prefix: "joined/recovery/", Condition: lockCondition{"Indefinite"}}}},
		"success": false,
	})
	if err != nil {
		t.Fatal(err)
	}
	a.files.lockReadback = writeFile(t, t.TempDir(), "lock.json", string(body)+"\n")
	if _, err := loadAdmission(newInputSet(), a.files); err == nil || !strings.Contains(err.Error(), "success:false") {
		t.Fatalf("success:false must refuse the run, got %v", err)
	}
	dir := t.TempDir()
	fresh := writeFile(t, dir, "snapshot.tsv", a.cand+"\t100\te\t"+fmt.Sprint(w0)+"\n")
	args := append([]string{"--snapshot", fresh, "--out", filepath.Join(dir, "plan")}, a.ruleFlags()...)
	if err := runPlan(args); err == nil {
		t.Fatal("plan must refuse a success:false read-back")
	}
	if _, err := os.Stat(filepath.Join(dir, "plan")); !os.IsNotExist(err) {
		t.Fatalf("a refused plan wrote an output directory: %v", err)
	}
}

// TestLockReadbackWrongBucketRefuses requires the read-back's bucket to equal
// the protect file's and the store's.
func TestLockReadbackWrongBucketRefuses(t *testing.T) {
	a := newAdmissionFixture(t)
	// The read-back's bucket is the --lock-bucket it was taken from; anything
	// but the protect file's bucket is another bucket's lock list.
	a.files.lockBucket = "other-bucket"
	dir := t.TempDir()
	snapshot := writeFile(t, dir, "snapshot.tsv", a.cand+"\t100\te\t"+fmt.Sprint(w0)+"\n")
	out := filepath.Join(dir, "plan")
	args := []string{"--snapshot", snapshot, "--out", out, "--identities", a.files.identities, "--db-protect", a.files.dbProtect,
		"--closure", a.files.closure, "--controller-protect", a.files.controller, "--picks", a.files.picks,
		"--recent-from", a.files.recentFrom}
	args = append(args, admissionArgs(a.files)...)
	if err := runPlan(args); err == nil || !strings.Contains(err.Error(), "not the protect file's bucket") {
		t.Fatalf("plan must refuse a read-back from another bucket, got %v", err)
	}
	if _, err := os.Stat(out); !os.IsNotExist(err) {
		t.Fatalf("a refused plan wrote an output directory: %v", err)
	}
	// Delete refuses it too, before any HEAD or DeleteObjects: a read-back for
	// another bucket is not the one the plan pinned.
	a.files.lockBucket = "stoarama"
	fresh, summary, manifest, _ := a.plan(t, map[string]int64{a.cand: 100, a.cover: 400, a.ke: 106})
	a.files.lockBucket = "other-bucket"
	fake := newFakeStore("stoarama", map[string]fakeObject{a.cand: {100, "e"}, a.cover: {400, coverETag}})
	if _, err := a.deleteAgainst(t, fake, fresh, summary, manifest); err == nil {
		t.Fatal("delete must refuse a read-back from another bucket")
	}
	if fake.deleteCount() != 0 || len(fake.heads) != 0 {
		t.Fatalf("a refused run sent %d deletes and %d HEADs", fake.deleteCount(), len(fake.heads))
	}
	// A store on another bucket than the read-back is refused at the boundary.
	a2 := newAdmissionFixture(t)
	fresh2, summary2, manifest2, _ := a2.plan(t, map[string]int64{a2.cand: 100, a2.cover: 400, a2.ke: 106})
	other := newFakeStore("other-bucket", map[string]fakeObject{a2.cand: {100, "e"}, a2.cover: {400, coverETag}, a2.ke: {106, keETag}})
	if _, err := a2.deleteAgainst(t, other, fresh2, summary2, manifest2); err == nil {
		t.Fatal("a store on another bucket must refuse the run")
	}
	if other.deleteCount() != 0 {
		t.Fatalf("a refused run sent %d deletes", other.deleteCount())
	}
}

// TestLockReadbackWithNoIndefinitePrefixRefusesR2Survivor proves an empty lock
// list is not a licence: with zero usable prefixes no R2 survivor is admitted
// and the boundary aborts any hand-built one. A NAS survivor is unaffected.
func TestLockReadbackWithNoIndefinitePrefixRefusesR2Survivor(t *testing.T) {
	a := newAdmissionFixture(t)
	a.files.lockReadback = writeLock(t, t.TempDir(), "lock.json")
	got, reason, sum := planOne(t, a, 100)
	if got != protectSurvivorUnlocked || reason != "survivor_unlocked" || sum.Delete.Objects != 0 {
		t.Fatalf("an empty lock list must protect the R2 survivor, got %s (%s) %+v", got, reason, sum.Delete)
	}
	adm, err := loadAdmission(newInputSet(), a.files)
	if err != nil {
		t.Fatal(err)
	}
	r, err := a.files.load()
	if err != nil {
		t.Fatal(err)
	}
	o := object{Key: a.cand, Size: 100, ETag: "e", MTime: w0}
	r.Fresh = map[string]object{a.cand: o}
	proof := adm.survivors[a.cand].Survivor
	row := manifestRow{Key: a.cand, Size: 100, ETag: "e", MTime: w0, Class: deleteRawOutsideWindow,
		SHA256: shaOf(a.cand), Survivor: &proof}
	fake := newFakeStore("stoarama", map[string]fakeObject{
		a.cand: {100, "e"}, a.cover: {400, coverETag}, a.ke: {106, keETag}})
	if err := deleteBatchOnce(context.Background(), fake, r, adm, []manifestRow{row},
		func(rows []ledgerRow) error { return nil }); err == nil {
		t.Fatal("the boundary must refuse an R2 survivor with no locked prefix")
	}
	if fake.deleteCount() != 0 {
		t.Fatalf("a refused batch sent %d DeleteObjects", fake.deleteCount())
	}
	// A NAS survivor does not depend on the lock at all.
	writeJSONL(t, a.files.survivors, survivorRow{Key: a.cand, SHA256: shaOf(a.cand),
		Survivor: survivorRef{Store: "nas", RelativePath: "nas/old.mp4", Size: 100, SHA256: shaOf(a.cand), Kind: "same"}})
	writeJSONL(t, a.files.nasKeep20, map[string]any{"relative_path": "nas/old.mp4", "size": 100,
		"sha256": shaOf(a.cand), "verified_at": time.Now().UTC().Format(time.RFC3339)})
	if _, _, sum := planOne(t, a, 100); sum.Delete.Objects != 1 {
		t.Fatalf("a NAS survivor must not need a lock prefix: %+v (%+v)", sum.Delete, sum.ByClass)
	}
}

// TestSurvivorMustSitUnderBucketLock keeps an R2 survivor outside every prefix
// the pinned lock read-back names: it is refused at plan and again at the batch
// boundary, so the reviewed plan can never rest on a copy that is not frozen.
func TestSurvivorMustSitUnderBucketLock(t *testing.T) {
	for name, mutate := range map[string]func(t *testing.T, a *admissionFixture){
		"cover survivor unlocked": func(t *testing.T, a *admissionFixture) {
			// The default cover sits under joined/recovery/; lock only managed/.
			a.files.lockReadback = writeLock(t, t.TempDir(), "lock.json", "managed/")
		},
		"survivor outside the nested lock": func(t *testing.T, a *admissionFixture) {
			// K holds the copy, and the covers bind it — but it sits under
			// neither locked prefix, so it is not a frozen survivor.
			other := "joined/staging/objects/copy.mp4"
			a.setKeep(t,
				keepObject{Key: other, Size: 400, SHA256: shaOf(other), ETag: coverETag, Source: "ke-cover",
					Covers: []coverRef{{Key: a.cand, Size: 100, SHA256: shaOf(a.cand)}}},
				keepObject{Key: a.ke, Size: 106, SHA256: shaOf(a.ke), ETag: keETag, Source: "ke-serve"})
			writeJSONL(t, a.files.survivors, survivorRow{Key: a.cand, SHA256: shaOf(a.cand),
				Survivor: survivorRef{Store: "r2", Key: other, Size: 400, SHA256: shaOf(other), Kind: "cover"}})
			a.files.lockReadback = writeLock(t, t.TempDir(), "lock.json", "joined/recovery/")
		},
	} {
		t.Run(name, func(t *testing.T) {
			a := newAdmissionFixture(t)
			mutate(t, a)
			got, reason, sum := planOne(t, a, 100)
			if got != protectSurvivorUnlocked || reason != "survivor_unlocked" {
				t.Fatalf("got %s (%s), want survivor_unlocked", got, reason)
			}
			if sum.Delete.Objects != 0 || sum.ByClass[protectSurvivorUnlocked] == nil {
				t.Fatalf("an unlocked survivor must be protected and counted: %+v %+v", sum.Delete, sum.ByClass)
			}
			// The batch boundary refuses a hand-built row for the same reason:
			// an unlocked survivor never proves a batch, whoever built it.
			adm, err := loadAdmission(newInputSet(), a.files)
			if err != nil {
				t.Fatal(err)
			}
			r, err := a.files.load()
			if err != nil {
				t.Fatal(err)
			}
			o := object{Key: a.cand, Size: 100, ETag: a.etagOf(a.cand), MTime: w0}
			r.Fresh = map[string]object{a.cand: o}
			proof := adm.survivors[a.cand].Survivor
			row := manifestRow{Key: a.cand, Size: 100, ETag: a.etagOf(a.cand), MTime: w0, Class: deleteRawOutsideWindow,
				SHA256: shaOf(a.cand), Survivor: &proof}
			fake := newFakeStore("stoarama", map[string]fakeObject{
				a.cand: {100, a.etagOf(a.cand)}, a.cover: {400, coverETag}, a.ke: {106, keETag}})
			var recorded []ledgerRow
			err = deleteBatchOnce(context.Background(), fake, r, adm, []manifestRow{row},
				func(rows []ledgerRow) error { recorded = append(recorded, rows...); return nil })
			if err == nil || fake.deleteCount() != 0 || !fake.keeps(a.cand) {
				t.Fatalf("an unlocked survivor must abort the batch (err=%v deletes=%d)", err, fake.deleteCount())
			}
			if len(recorded) != 1 || recorded[0].Outcome != outcomeSkippedSurvivor ||
				recorded[0].Detail != "readmit_"+string(protectSurvivorUnlocked) {
				t.Fatalf("want a survivor_unlocked abort, got %+v", recorded)
			}
		})
	}
}

// TestCandidateOutsideAllowedPrefixProtects keeps a candidate no prefix allows,
// at plan and again at delete even when the manifest was re-pinned.
func TestCandidateOutsideAllowedPrefixProtects(t *testing.T) {
	a := newAdmissionFixture(t)
	a.files.allowedPrefixes = []string{"joined/recovery/"}
	got, reason, sum := planOne(t, a, 100)
	if got != protectOutsidePrefix || reason != "outside_allowed_prefix" {
		t.Fatalf("got %s (%s), want outside_allowed_prefix", got, reason)
	}
	if sum.Delete.Objects != 0 {
		t.Fatalf("a key outside every prefix must not delete: %+v", sum.Delete)
	}
	// A manifest re-pinned to carry it is refused before any wire call.
	a.files.allowedPrefixes = []string{"managed/", "joined/"}
	fresh, summary, manifest, _ := a.plan(t, map[string]int64{a.cand: 100, a.cover: 400, a.ke: 106})
	fake := newFakeStore("stoarama", map[string]fakeObject{a.cover: {400, coverETag}, a.cand: {100, "e"}, a.ke: {106, keETag}})
	if _, err := a.deleteAgainst(t, fake, fresh, summary, manifest, "--allowed-prefix", "managed/"); err == nil {
		t.Fatal("a narrowed --allowed-prefix must refuse the run")
	}
	if fake.deleteCount() != 0 || len(fake.heads) != 0 {
		t.Fatalf("a narrowed prefix sent %d deletes and %d HEADs", fake.deleteCount(), len(fake.heads))
	}
}

// TestDeleteBatchOnceRefusesUnprovenRows calls the mutation boundary directly:
// a K key or a row without a survivor must never reach DeleteObjects, whatever
// the caller believed.
func TestDeleteBatchOnceRefusesUnprovenRows(t *testing.T) {
	// A K key: the batch is otherwise fully valid — the rules delete it, its
	// survivor proof and fresh identity hold — so only the keep list stands
	// between it and the wire. The refusal must name exactly that class.
	t.Run("keep list key", func(t *testing.T) {
		a := newAdmissionFixture(t)
		a.setKeep(t,
			keepObject{Key: a.cand, Size: 100, SHA256: shaOf(a.cand), ETag: "e", Source: "served"},
			keepObject{Key: a.cover, Size: 400, SHA256: shaOf(a.cover), ETag: coverETag, Source: "ke-cover",
				Covers: []coverRef{{Key: a.cand, Size: 100, SHA256: shaOf(a.cand)}}},
			keepObject{Key: a.ke, Size: 106, SHA256: shaOf(a.ke), ETag: keETag, Source: "ke-serve"})
		fake, r, adm, rows := boundaryBatch(t, a)
		if rows[0].Survivor == nil {
			t.Fatal("the control row must carry its survivor")
		}
		var recorded []ledgerRow
		err := deleteBatchOnce(context.Background(), fake, r, adm, rows,
			func(rs []ledgerRow) error { recorded = append(recorded, rs...); return nil })
		if err == nil {
			t.Fatal("the mutation boundary must refuse a K key")
		}
		if fake.deleteCount() != 0 {
			t.Fatalf("refused row sent %d DeleteObjects", fake.deleteCount())
		}
		if len(recorded) != 1 || recorded[0].Outcome != outcomeSkippedSurvivor || recorded[0].Key != a.cand {
			t.Fatalf("want one skipped_survivor row, got %+v", recorded)
		}
		if want := "readmit_" + string(protectKeepList); recorded[0].Detail != want {
			t.Fatalf("a K key must be refused on re-admission as %q, got %q", want, recorded[0].Detail)
		}
	})
	t.Run("nil survivor", func(t *testing.T) {
		a := newAdmissionFixture(t)
		adm, err := loadAdmission(newInputSet(), a.files)
		if err != nil {
			t.Fatal(err)
		}
		r, err := a.files.load()
		if err != nil {
			t.Fatal(err)
		}
		// The rules alone would delete this key; only the boundary's own
		// refusal of a row with no survivor stands between it and the wire.
		row := manifestRow{Key: a.cand, Size: 100, ETag: "e", MTime: w0, Class: deleteRawOutsideWindow}
		fake := newFakeStore("stoarama", map[string]fakeObject{a.cand: {100, "e"}, a.ke: {106, keETag}})
		var recorded []ledgerRow
		err = deleteBatchOnce(context.Background(), fake, r, adm, []manifestRow{row},
			func(rows []ledgerRow) error { recorded = append(recorded, rows...); return nil })
		if err == nil {
			t.Fatal("the mutation boundary must refuse a row with no survivor")
		}
		if fake.deleteCount() != 0 {
			t.Fatalf("refused row sent %d DeleteObjects", fake.deleteCount())
		}
		if len(recorded) != 1 || recorded[0].Outcome != outcomeSkippedSurvivor || recorded[0].Key != a.cand {
			t.Fatalf("want one skipped_survivor row, got %+v", recorded)
		}
		if !strings.Contains(recorded[0].Detail, "no_survivor_proof") {
			t.Fatalf("a nil survivor must say so, got %q", recorded[0].Detail)
		}
	})
}

// TestDuplicateKeepRowRefusesUnlessIdentical requires a repeated K key to be the
// whole same row, covers list included: a partial duplicate must not silently
// keep whichever covers came first.
func TestDuplicateKeepRowRefusesUnlessIdentical(t *testing.T) {
	base := func() keepObject {
		return keepObject{Key: "joined/recovery/objects/cover.mp4", Size: 400, SHA256: shaOf("cover"), ETag: "e",
			Source: "ke-cover", Covers: []coverRef{
				{Key: "a.mp4", Size: 1, SHA256: shaOf("a")},
				{Key: "b.mp4", Size: 2, SHA256: shaOf("b")},
			}}
	}
	for name, mutate := range map[string]func(o *keepObject){
		"extra cover":      func(o *keepObject) { o.Covers = append(o.Covers, coverRef{Key: "c.mp4", Size: 3, SHA256: shaOf("c")}) },
		"missing cover":    func(o *keepObject) { o.Covers = o.Covers[:1] },
		"different source": func(o *keepObject) { o.Source = "served" },
		"different etag":   func(o *keepObject) { o.ETag = "other" },
	} {
		t.Run(name, func(t *testing.T) {
			a := newAdmissionFixture(t)
			second := base()
			mutate(&second)
			a.files.keep = []string{writeJSONLFile(t, "keep.jsonl", base(), second)}
			a.files.keepPrevious = a.files.keep[0]
			a.files.keepSources = "ke-cover,served,ke-serve"
			if _, err := loadAdmission(newInputSet(), a.files); err == nil ||
				!strings.Contains(err.Error(), "appears twice") {
				t.Fatalf("a partial duplicate K row must refuse, got %v", err)
			}
		})
	}
	// The identical row twice is one row; the covers list order is not meaning.
	t.Run("identical row, reordered covers", func(t *testing.T) {
		a := newAdmissionFixture(t)
		other := base()
		other.Covers[0], other.Covers[1] = other.Covers[1], other.Covers[0]
		a.files.keep = []string{writeJSONLFile(t, "keep.jsonl", base(), other)}
		a.files.keepPrevious = a.files.keep[0]
		a.files.keepSources = "ke-cover"
		adm, err := loadAdmission(newInputSet(), a.files)
		if err != nil {
			t.Fatalf("an identical row with reordered covers must load: %v", err)
		}
		if len(adm.keep["joined/recovery/objects/cover.mp4"].Covers) != 2 {
			t.Fatal("a reordered duplicate must not drop covers")
		}
	})
}

// writeJSONLFile writes rows to a new JSONL file and returns its path.
func writeJSONLFile(t *testing.T, name string, rows ...any) string {
	t.Helper()
	path := filepath.Join(t.TempDir(), name)
	writeJSONL(t, path, rows...)
	return path
}

// boundaryBatch builds one manifest row that admission fully proves, plus the
// loaded rules and admission, so a test can hand a valid batch to
// deleteBatchOnce and mutate exactly one input to see it refused.
func boundaryBatch(t *testing.T, a *admissionFixture) (*fakeStore, *rules, *admission, []manifestRow) {
	t.Helper()
	adm, err := loadAdmission(newInputSet(), a.files)
	if err != nil {
		t.Fatal(err)
	}
	r, err := a.files.load()
	if err != nil {
		t.Fatal(err)
	}
	o := object{Key: a.cand, Size: 100, ETag: "e", MTime: w0}
	r.Fresh = map[string]object{a.cand: o}
	row := manifestRow{Key: a.cand, Size: 100, ETag: "e", MTime: w0, Class: deleteRawOutsideWindow,
		Reason: "outside_20d_window", SHA256: shaOf(a.cand),
		Survivor: &survivorRef{Store: "r2", Key: a.cover, Size: 400, SHA256: shaOf(a.cover), Kind: "cover"}}
	fake := newFakeStore("stoarama", map[string]fakeObject{
		a.cand: {100, "e"}, a.cover: {400, coverETag}, a.ke: {106, keETag}})
	return fake, r, adm, []manifestRow{row}
}

// TestDeleteRefusesMultipartSameSurvivor proves the plan refusal and the delete
// refusal for a multipart or non-MD5 "same" survivor both hold when the
// manifest was re-pinned: admission refuses it at plan, and a manifest that
// still carries the row is skipped-protected before any wire call.
func TestDeleteRefusesMultipartSameSurvivor(t *testing.T) {
	for name, tc := range map[string]struct {
		etag string
		want class
	}{
		"multipart": {"d41d8cd9c0f1b6a831c399e269772661-4", protectSurvivorMismatch},
		"non-md5":   {"not-a-digest", protectSurvivorMismatch},
		// An empty K ETag is refused one step earlier: the R2 survivor row
		// itself is unprotected without a digest to HEAD against.
		"empty": {"", protectSurvivorUnprotected},
	} {
		t.Run(name, func(t *testing.T) {
			etag := tc.etag
			a := newAdmissionFixture(t)
			cand := "joined/nightly-collation-v2/objects/old.mp4"
			same := "joined/recovery/objects/same-copy.mp4"
			a.addIdentities(t, collatedIdentity(cand))
			a.etags[cand] = md5ETagA
			a.setKeep(t,
				keepObject{Key: same, Size: 100, SHA256: shaOf(cand), ETag: etag, Source: "served"},
				keepObject{Key: a.ke, Size: 106, SHA256: shaOf(a.ke), ETag: keETag, Source: "ke-serve"})
			a.addReceipts(t, cand)
			writeJSONL(t, a.files.survivors, survivorRow{Key: cand, SHA256: shaOf(cand),
				Survivor: survivorRef{Store: "r2", Key: same, Size: 100, SHA256: shaOf(cand), Kind: "same"}})
			fresh, summary, manifest, sum := a.plan(t, map[string]int64{cand: 100, same: 100, a.ke: 106})
			if sum.ByClass[tc.want] == nil || sum.Delete.Objects != 0 {
				t.Fatalf("plan must protect %s as %s: %+v %+v", name, tc.want, sum.Delete, sum.ByClass)
			}
			// Even a hand-built manifest row (as a re-pinned plan could carry)
			// must not reach the wire: admission holds it, and the boundary
			// re-runs admission itself.
			adm, err := loadAdmission(newInputSet(), a.files)
			if err != nil {
				t.Fatal(err)
			}
			r, err := a.files.load()
			if err != nil {
				t.Fatal(err)
			}
			o := object{Key: cand, Size: 100, ETag: md5ETagA, MTime: w0}
			r.Fresh = map[string]object{cand: o}
			row := manifestRow{Key: cand, Size: 100, ETag: md5ETagA, MTime: w0, Class: deleteCollatedOutsideWindow,
				SHA256:   shaOf(cand),
				Survivor: &survivorRef{Store: "r2", Key: same, Size: 100, SHA256: shaOf(cand), Kind: "same"}}
			fake := newFakeStore("stoarama", map[string]fakeObject{
				cand: {100, md5ETagA}, same: {100, etag}, a.ke: {106, keETag}})
			var recorded []ledgerRow
			err = deleteBatchOnce(context.Background(), fake, r, adm, []manifestRow{row},
				func(rows []ledgerRow) error { recorded = append(recorded, rows...); return nil })
			if err == nil || fake.deleteCount() != 0 || !fake.keeps(cand) {
				t.Fatalf("a %s same survivor must abort the batch (err=%v deletes=%d)", name, err, fake.deleteCount())
			}
			if len(recorded) != 1 || recorded[0].Outcome != outcomeSkippedSurvivor ||
				!strings.Contains(recorded[0].Detail, "readmit_"+string(tc.want)) {
				t.Fatalf("want a readmit %s row, got %+v", tc.want, recorded)
			}
			// A normal run over the plan refuses the key before the wire too.
			runFake := newFakeStore("stoarama", map[string]fakeObject{
				cand: {100, md5ETagA}, same: {100, etag}, a.ke: {106, keETag}})
			ledger, err := a.deleteAgainst(t, runFake, fresh, summary, manifest)
			if err != nil {
				t.Fatalf("a plan-protected row must skip, not abort: %v", err)
			}
			if runFake.deleteCount() != 0 || !runFake.keeps(cand) {
				t.Fatalf("a plan-protected row sent %d DeleteObjects", runFake.deleteCount())
			}
			if _, rows := ledgerRows(t, ledger); len(rows) != 0 {
				t.Fatalf("the plan wrote no row for this key, so delete must batch none: %+v", rows)
			}
		})
	}
}

// TestDeleteBatchOnceRechecksBucketAndFreshIdentity calls the mutation boundary
// directly with a valid batch and mutates one thing at a time: the store's
// bucket, the fresh listing's presence, and each of its size, ETag and mtime.
// Each must abort with nothing sent.
func TestDeleteBatchOnceRechecksBucketAndFreshIdentity(t *testing.T) {
	cases := map[string]struct {
		mutate func(*fakeStore, *rules)
		detail string
	}{
		"another bucket": {
			mutate: func(f *fakeStore, _ *rules) { f.bucket = "not-stoarama" },
			detail: "bucket_mismatch",
		},
		"absent from fresh listing": {
			mutate: func(_ *fakeStore, r *rules) { delete(r.Fresh, "managed/acct-47/a_folder/old.mp4") },
			detail: "absent_from_fresh_listing",
		},
		"fresh size differs": {
			mutate: func(_ *fakeStore, r *rules) {
				r.Fresh["managed/acct-47/a_folder/old.mp4"] = object{Key: "managed/acct-47/a_folder/old.mp4", Size: 99, ETag: "e", MTime: w0}
			},
			detail: "fresh_identity",
		},
		"fresh etag differs": {
			mutate: func(_ *fakeStore, r *rules) {
				r.Fresh["managed/acct-47/a_folder/old.mp4"] = object{Key: "managed/acct-47/a_folder/old.mp4", Size: 100, ETag: "rewritten", MTime: w0}
			},
			detail: "fresh_identity",
		},
		"fresh mtime differs": {
			mutate: func(_ *fakeStore, r *rules) {
				r.Fresh["managed/acct-47/a_folder/old.mp4"] = object{Key: "managed/acct-47/a_folder/old.mp4", Size: 100, ETag: "e", MTime: w0 + 1}
			},
			detail: "fresh_identity",
		},
	}
	for name, tc := range cases {
		t.Run(name, func(t *testing.T) {
			a := newAdmissionFixture(t)
			fake, r, adm, rows := boundaryBatch(t, a)
			tc.mutate(fake, r)
			var recorded []ledgerRow
			err := deleteBatchOnce(context.Background(), fake, r, adm, rows,
				func(rs []ledgerRow) error { recorded = append(recorded, rs...); return nil })
			if err == nil || !strings.Contains(err.Error(), tc.detail) {
				t.Fatalf("want a %s refusal, got %v", tc.detail, err)
			}
			if fake.deleteCount() != 0 || !fake.keeps(a.cand) {
				t.Fatalf("the boundary sent %d DeleteObjects", fake.deleteCount())
			}
			if len(recorded) != 1 || recorded[0].Outcome != outcomeSkippedSurvivor {
				t.Fatalf("want one skipped_survivor row, got %+v", recorded)
			}
		})
	}
	// The unmutated batch is the control: it is admitted and sent.
	t.Run("control sends one batch", func(t *testing.T) {
		a := newAdmissionFixture(t)
		fake, r, adm, rows := boundaryBatch(t, a)
		var recorded []ledgerRow
		if err := deleteBatchOnce(context.Background(), fake, r, adm, rows,
			func(rs []ledgerRow) error { recorded = append(recorded, rs...); return nil }); err != nil {
			t.Fatalf("a valid batch must be sent: %v", err)
		}
		if fake.deleteCount() != 1 || len(recorded) != 1 || recorded[0].Outcome != outcomeDeleted {
			t.Fatalf("want one deleted row, got %d deletes %+v", fake.deleteCount(), recorded)
		}
	})
}

// TestEmptyKeepPreviousRefuses refuses an empty previous keep list: a first run
// passes its current, non-empty K as the previous one, and an empty file is not
// evidence that nothing was ever kept.
func TestEmptyKeepPreviousRefuses(t *testing.T) {
	a := newAdmissionFixture(t)
	a.files.keepPrevious = writeFile(t, t.TempDir(), "keep-previous.jsonl", "")
	if _, err := loadAdmission(newInputSet(), a.files); err == nil || !strings.Contains(err.Error(), "keep-previous is empty") {
		t.Fatalf("an empty --keep-previous must refuse, got %v", err)
	}
	// The same run with the current K as its previous list loads.
	a.files.keepPrevious = a.files.keep[0]
	if _, err := loadAdmission(newInputSet(), a.files); err != nil {
		t.Fatalf("a first run passing its own K must load: %v", err)
	}
}

// TestListPinsAreUnambiguous proves the value pins hash a list, not a newline
// join: a value containing a newline can never collide with two values, and
// different splits of the same characters hash differently.
func TestListPinsAreUnambiguous(t *testing.T) {
	if digestOf([]string{"a\nb"}) == digestOf([]string{"a", "b"}) {
		t.Fatal("a newline inside one value must not hash like two values")
	}
	if digestOf([]string{"ab"}) == digestOf([]string{"a", "b"}) {
		t.Fatal("two values must not hash like their concatenation")
	}
	if digestOf([]string{"a", "b"}) != digestOf([]string{"a", "b"}) {
		t.Fatal("the same list must hash the same")
	}
	if digestOf([]string{"a", "b"}) == digestOf([]string{"b", "a"}) {
		t.Fatal("list order is meaning and must change the pin")
	}
}

// TestSameSurvivorETagCrossCheck requires a "same" survivor to prove it holds
// the candidate's exact bytes through a single-part MD5 ETag shared by the
// candidate and the survivor. Anything else - a different single-part value, a
// multipart ETag, or a non-MD5 token - refuses the key at plan and aborts the
// batch at delete, never falling back to the independent receipt alone.
func TestSameSurvivorETagCrossCheck(t *testing.T) {
	// Each case plans one candidate held by one R2 "same" copy in K, then runs
	// the delete against a fake holding exactly those objects.
	cases := map[string]struct {
		candidate, survivor string
		wantDeletes         int
	}{
		"single-part mismatch refuses":  {md5ETagA, md5ETagB, 0},
		"multipart refuses":             {md5ETagA, "d41d8cd9c0f1b6a831c399e269772661-4", 0},
		"non-md5 token refuses":         {"e", "e", 0},
		"empty survivor etag refuses":   {md5ETagA, "", 0},
		"single-part agreement deletes": {md5ETagA, md5ETagA, 1},
	}
	for name, tc := range cases {
		t.Run(name, func(t *testing.T) {
			a := newAdmissionFixture(t)
			cand := "joined/nightly-collation-v2/objects/old.mp4"
			same := "joined/recovery/objects/same-copy.mp4"
			a.addIdentities(t, collatedIdentity(cand))
			a.etags[cand] = tc.candidate
			a.setKeep(t,
				keepObject{Key: same, Size: 100, SHA256: shaOf(cand), ETag: tc.survivor, Source: "served"},
				keepObject{Key: a.ke, Size: 106, SHA256: shaOf(a.ke), ETag: keETag, Source: "ke-serve"})
			a.addReceipts(t, cand)
			writeJSONL(t, a.files.survivors, survivorRow{Key: cand, SHA256: shaOf(cand),
				Survivor: survivorRef{Store: "r2", Key: same, Size: 100, SHA256: shaOf(cand), Kind: "same"}})
			fresh, summary, manifest, sum := a.plan(t, map[string]int64{cand: 100, same: 100, a.ke: 106})
			fake := newFakeStore("stoarama", map[string]fakeObject{
				same: {100, tc.survivor}, cand: {100, tc.candidate}, a.ke: {106, keETag}})
			ledger, err := a.deleteAgainst(t, fake, fresh, summary, manifest)
			if tc.wantDeletes == 0 {
				if sum.Delete.Objects != 0 {
					t.Fatalf("plan must refuse this survivor, got %+v", sum.Delete)
				}
				if fake.deleteCount() != 0 || !fake.keeps(cand) {
					t.Fatalf("delete must send nothing (err=%v deletes=%d)", err, fake.deleteCount())
				}
				if ledger != "" {
					if _, rows := ledgerRows(t, ledger); len(rows) != 0 {
						t.Fatalf("a refused key must not be batched, got %+v", rows)
					}
				}
				return
			}
			if sum.Delete.Objects != 1 {
				t.Fatalf("want the candidate admitted on its matching ETag, got %+v", sum.Delete)
			}
			if err != nil {
				t.Fatalf("a matching single-part pair must delete: %v", err)
			}
			if fake.deleteCount() != 1 || !fake.keeps(same, a.ke) {
				t.Fatalf("want one batch keeping the survivor, deletes=%d", fake.deleteCount())
			}
		})
	}
	// A single-part mismatch that the reviewed manifest can only express by
	// re-pinning is still caught at the mutation boundary: the survivor HEADs
	// back with a different ETag than the K row, so the batch never goes out.
	t.Run("survivor rewritten after admission stops the batch", func(t *testing.T) {
		a := newAdmissionFixture(t)
		cand := "joined/nightly-collation-v2/objects/old.mp4"
		same := "joined/recovery/objects/same-copy.mp4"
		a.addIdentities(t, collatedIdentity(cand))
		a.etags[cand] = md5ETagA
		a.setKeep(t,
			keepObject{Key: same, Size: 100, SHA256: shaOf(cand), ETag: md5ETagA, Source: "served"},
			keepObject{Key: a.ke, Size: 106, SHA256: shaOf(a.ke), ETag: keETag, Source: "ke-serve"})
		a.addReceipts(t, cand)
		writeJSONL(t, a.files.survivors, survivorRow{Key: cand, SHA256: shaOf(cand),
			Survivor: survivorRef{Store: "r2", Key: same, Size: 100, SHA256: shaOf(cand), Kind: "same"}})
		fresh, summary, manifest, _ := a.plan(t, map[string]int64{cand: 100, same: 100, a.ke: 106})
		fake := newFakeStore("stoarama", map[string]fakeObject{
			same: {100, md5ETagB}, cand: {100, md5ETagA}, a.ke: {106, keETag}})
		ledger, err := a.deleteAgainst(t, fake, fresh, summary, manifest)
		if err == nil || fake.deleteCount() != 0 || !fake.keeps(cand) {
			t.Fatalf("a rewritten survivor must stop the batch (err=%v deletes=%d)", err, fake.deleteCount())
		}
		_, rows := ledgerRows(t, ledger)
		if len(rows) != 1 || rows[0].Outcome != outcomeSkippedSurvivor ||
			!strings.Contains(rows[0].Detail, "head_etag") {
			t.Fatalf("want skipped_survivor with head_etag, got %+v", rows)
		}
	})
}

// TestCandidateReceiptDisagreeingWithSurvivorDoesNotDelete is the worst case at
// the mutation boundary: a fully receipted candidate whose receipt bytes are not
// the bytes its survivor claims must never be deleted. The batch is built by
// hand and handed to deleteBatchOnce, so the boundary's own checks are what is
// under test.
func TestCandidateReceiptDisagreeingWithSurvivorDoesNotDelete(t *testing.T) {
	a := newAdmissionFixture(t)
	// Every candidate is receipted, but this receipt says the candidate's bytes
	// are not the bytes the survivor holds: nothing may be deleted on that.
	writeJSONL(t, a.files.candidateReceipts,
		candidateReceipt{Key: a.cand, Size: 100, ETag: "e", SHA256: shaOf("not the survivor"), Source: "full_body"},
		candidateReceipt{Key: a.ke, Size: 106, ETag: keETag, SHA256: shaOf(a.ke), Source: "catalog"})
	got, reason, sum := planOne(t, a, 100)
	if got != protectCandidateUnverified || reason != "candidate_unverified" {
		t.Fatalf("a receipt that disagrees with the survivor must protect, got %s (%s)", got, reason)
	}
	if sum.Delete.Objects != 0 {
		t.Fatalf("a disagreement must not delete: %+v", sum.Delete)
	}
	// Directly at the mutation boundary: a batch built from that manifest row
	// must send nothing.
	adm, err := loadAdmission(newInputSet(), a.files)
	if err != nil {
		t.Fatal(err)
	}
	r, err := a.files.load()
	if err != nil {
		t.Fatal(err)
	}
	r.Fresh = map[string]object{a.cand: {Key: a.cand, Size: 100, ETag: "e", MTime: w0}}
	row := manifestRow{Key: a.cand, Size: 100, ETag: "e", MTime: w0, Class: deleteRawOutsideWindow,
		SHA256:   shaOf("not the survivor"),
		Survivor: &survivorRef{Store: "r2", Key: a.cover, Size: 400, SHA256: shaOf(a.cover), Kind: "cover"}}
	fake := newFakeStore("stoarama", map[string]fakeObject{
		a.cand: {100, "e"}, a.cover: {400, coverETag}, a.ke: {106, keETag}})
	var recorded []ledgerRow
	err = deleteBatchOnce(context.Background(), fake, r, adm, []manifestRow{row},
		func(rows []ledgerRow) error { recorded = append(recorded, rows...); return nil })
	if err == nil {
		t.Fatal("the boundary must refuse a receipt that disagrees with the survivor")
	}
	if fake.deleteCount() != 0 {
		t.Fatalf("nothing may be sent, got %d", fake.deleteCount())
	}
	if len(recorded) != 1 || recorded[0].Key != a.cand || recorded[0].Outcome != outcomeSkippedSurvivor {
		t.Fatalf("want one skipped_survivor row, got %+v", recorded)
	}
}

// TestDeleteObjectsPartialResponseRecordsFailures records each refused key as
// failed and keeps it out of the deleted count.
func TestDeleteObjectsPartialResponseRecordsFailures(t *testing.T) {
	a := newAdmissionFixture(t)
	fresh, summary, manifest, _ := a.plan(t, map[string]int64{a.cand: 100, a.cover: 400, a.ke: 106})
	fake := newFakeStore("stoarama", map[string]fakeObject{
		a.cover: {400, coverETag}, a.cand: {100, "e"}, a.ke: {106, keETag}})
	fake.failKeys[a.cand] = "AccessDenied: nope"
	ledger, err := a.deleteAgainst(t, fake, fresh, summary, manifest)
	if err == nil || !strings.Contains(err.Error(), "failed") {
		t.Fatalf("a partial DeleteObjects must error the run, got %v", err)
	}
	_, rows := ledgerRows(t, ledger)
	if len(rows) != 1 || rows[0].Key != a.cand || rows[0].Outcome != outcomeFailed ||
		!strings.Contains(rows[0].Detail, "AccessDenied") {
		t.Fatalf("want one failed row naming AccessDenied, got %+v", rows)
	}
}

// TestEmptyRunWritesTheHeader proves a run with nothing to delete still pins
// itself on disk before finishing.
func TestEmptyRunWritesTheHeader(t *testing.T) {
	a := newAdmissionFixture(t)
	fresh, summary, manifest, _ := a.plan(t, map[string]int64{a.cover: 400, a.ke: 106})
	fake := newFakeStore("stoarama", map[string]fakeObject{a.cover: {400, coverETag}, a.ke: {106, keETag}})
	ledger, err := a.deleteAgainst(t, fake, fresh, summary, manifest)
	if err != nil {
		t.Fatalf("an empty run must succeed: %v", err)
	}
	header, rows := ledgerRows(t, ledger)
	if header.Type != "run" || header.ManifestSHA256 == "" || header.SummarySHA256 == "" || len(rows) != 0 {
		t.Fatalf("an empty run must still write its header: %+v %+v", header, rows)
	}
	if len(header.AllowedPrefixes) != 2 || strings.Join(header.KeepSources, ",") != "ke-cover,ke-serve" {
		t.Fatalf("the header must pin the prefixes and sources: %+v", header)
	}
	// The bucket-lock read-back is pinned here and in the summary's file
	// digest, so a rerun cannot widen the lock set unnoticed.
	if header.LockReadbackSHA256 == "" || header.LockBucket != "stoarama" {
		t.Fatalf("the header must pin the lock read-back: %+v", header)
	}
	if header.Inputs["allowed_prefixes"] == "" || header.Inputs["keep_sources"] == "" ||
		header.Inputs["candidate_receipts"] == "" || header.Inputs["keep_previous"] == "" ||
		header.Inputs["lock_readback"] == "" || header.Inputs["lock_bucket"] == "" {
		t.Fatalf("the header must pin every new input: %+v", header.Inputs)
	}
	if fake.deleteCount() != 0 {
		t.Fatalf("an empty run sent %d DeleteObjects", fake.deleteCount())
	}
}

// TestRedirectOnHeadFails proves the client refuses a redirect rather than
// following it to a location this run never proved.
func TestRedirectOnHeadFails(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if writeMultipartList(w, r, 0) {
			return
		}
		w.Header().Set("Location", "/elsewhere")
		w.WriteHeader(http.StatusFound)
	}))
	defer srv.Close()
	t.Setenv("R2_ENDPOINT", srv.URL)
	t.Setenv("R2_ACCESS_KEY_ID", "k")
	t.Setenv("R2_SECRET_ACCESS_KEY", "s")
	t.Setenv("R2_BUCKET", "stoarama")
	st, err := storeFromEnv()
	st.repairProof = repairScopeProof{verified: true, keys: map[string]bool{}}
	st.wireGuard = func(ctx context.Context, _ string, _, _ []string, send func(context.Context) error) error {
		return send(ctx)
	}
	if err != nil {
		t.Fatal(err)
	}
	if _, _, err := st.HeadObject(context.Background(), "joined/recovery/objects/cover.mp4"); err == nil || !strings.Contains(err.Error(), "redirect") {
		t.Fatalf("a 3xx on HEAD must be a redirect failure, got %v", err)
	}
	if _, _, err := st.DeleteObjects(context.Background(), []string{"joined/recovery/objects/cover.mp4"}); err == nil || !strings.Contains(err.Error(), "redirect") {
		t.Fatalf("a 3xx on DeleteObjects must be a redirect failure, got %v", err)
	}
}

// TestHeadRequiresExact200 proves only HTTP 200 proves an object: a 2xx that is
// not 200 (206 here) fails, with the status named, rather than being read as a
// proven object from whatever headers came with it.
func TestHeadRequiresExact200(t *testing.T) {
	for name, status := range map[string]int{"206 partial": http.StatusPartialContent, "204 no content": http.StatusNoContent} {
		t.Run(name, func(t *testing.T) {
			var headCalls, deleteCalls atomic.Int32
			srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				if writeMultipartList(w, r, 0) {
					return
				}
				w.Header().Set("ETag", `"e"`)
				w.Header().Set("Content-Length", "100")
				switch {
				case r.Method == http.MethodHead:
					headCalls.Add(1)
					w.Header().Set("Content-Length", "100")
					w.WriteHeader(status)
				case r.Method == http.MethodPost:
					deleteCalls.Add(1)
					w.Header().Set("Content-Type", "application/xml")
					w.WriteHeader(status)
					w.Write([]byte(`<?xml version="1.0"?><DeleteResult></DeleteResult>`))
				default:
					w.WriteHeader(http.StatusMethodNotAllowed)
				}
			}))
			defer srv.Close()
			t.Setenv("R2_ENDPOINT", srv.URL)
			t.Setenv("R2_ACCESS_KEY_ID", "k")
			t.Setenv("R2_SECRET_ACCESS_KEY", "s")
			t.Setenv("R2_BUCKET", "stoarama")
			st, err := storeFromEnv()
			st.repairProof = repairScopeProof{verified: true, keys: map[string]bool{}}
			st.wireGuard = func(ctx context.Context, _ string, _, _ []string, send func(context.Context) error) error {
				return send(ctx)
			}
			if err != nil {
				t.Fatal(err)
			}
			_, _, err = st.HeadObject(context.Background(), "joined/recovery/objects/cover.mp4")
			if err == nil || !strings.Contains(err.Error(), fmt.Sprint(status)) {
				t.Fatalf("HEAD %d must fail naming the status, got %v", status, err)
			}
			if headCalls.Load() != 1 {
				t.Fatalf("want one HEAD attempt, got %d", headCalls.Load())
			}
			if _, _, err := st.DeleteObjects(context.Background(), []string{"joined/recovery/objects/cover.mp4"}); err == nil ||
				!strings.Contains(err.Error(), fmt.Sprint(status)) {
				t.Fatalf("DeleteObjects %d must fail naming the status, got %v", status, err)
			}
			if deleteCalls.Load() != 1 {
				t.Fatalf("want one DeleteObjects attempt, got %d", deleteCalls.Load())
			}
		})
	}
}
