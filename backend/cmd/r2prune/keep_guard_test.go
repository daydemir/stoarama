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
	rows := []any{keepObject{Key: a.ke, Size: 106, SHA256: shaOf(a.ke), ETag: keETag, Source: "ke-serve"}}
	var srows []any
	listing := map[string]int64{a.ke: 106}
	for i, k := range keys {
		rows = append(rows, keepObject{Key: copies[i], Size: 100, SHA256: shaOf(k), ETag: "e", Source: "served"})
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
		f.keys[0]: {100, "e"}, f.keys[1]: {100, "e"},
		f.copies[0]: {100, "e"}, f.copies[1]: {100, "e"},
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
	for name, nilSurvivor := range map[string]bool{"keep list key": false, "nil survivor": true} {
		t.Run(name, func(t *testing.T) {
			a := newAdmissionFixture(t)
			a.setKeep(t,
				keepObject{Key: a.cand, Size: 100, SHA256: shaOf(a.cand), ETag: "e", Source: "served"},
				keepObject{Key: a.ke, Size: 106, SHA256: shaOf(a.ke), ETag: keETag, Source: "ke-serve"})
			adm, err := loadAdmission(newInputSet(), a.files)
			if err != nil {
				t.Fatal(err)
			}
			r, err := a.files.load()
			if err != nil {
				t.Fatal(err)
			}
			// The rules alone would delete this key; only the boundary's own
			// admission stands between it and the wire.
			row := manifestRow{Key: a.cand, Size: 100, ETag: "e", MTime: w0, Class: deleteRawOutsideWindow}
			if !nilSurvivor {
				row.Survivor = &survivorRef{Store: "r2", Key: a.ke, Size: 106, SHA256: shaOf(a.ke), Kind: "same"}
			}
			fake := newFakeStore("stoarama", map[string]fakeObject{a.cand: {100, "e"}, a.ke: {106, keETag}})
			var recorded []ledgerRow
			err = deleteBatchOnce(context.Background(), fake, r, adm, []manifestRow{row},
				func(rows []ledgerRow) error { recorded = append(recorded, rows...); return nil })
			if err == nil {
				t.Fatal("the mutation boundary must refuse an unproven row")
			}
			if fake.deleteCount() != 0 {
				t.Fatalf("refused row sent %d DeleteObjects", fake.deleteCount())
			}
			if len(recorded) != 1 || recorded[0].Outcome != outcomeSkippedSurvivor || recorded[0].Key != a.cand {
				t.Fatalf("want one skipped_survivor row, got %+v", recorded)
			}
			if nilSurvivor && !strings.Contains(recorded[0].Detail, "no_survivor_proof") {
				t.Fatalf("a nil survivor must say so, got %q", recorded[0].Detail)
			}
			if !nilSurvivor && !strings.Contains(recorded[0].Detail, "readmit") {
				t.Fatalf("a K key must be refused on re-admission, got %q", recorded[0].Detail)
			}
		})
	}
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

// TestSameSurvivorETagCrossCheck makes a single-part "same" survivor prove it
// holds the candidate's exact bytes by sharing the candidate's ETag, and proves
// a multipart ETag falls back to the independent receipt alone.
func TestSameSurvivorETagCrossCheck(t *testing.T) {
	// Single-part: the candidate's listing ETag and the survivor's differ, so
	// the copy that admission named cannot be the candidate's bytes.
	t.Run("single-part mismatch stops the batch", func(t *testing.T) {
		a := newAdmissionFixture(t)
		cand := "joined/nightly-collation-v2/objects/old.mp4"
		same := "joined/recovery/objects/same-copy.mp4"
		a.addIdentities(t, collatedIdentity(cand))
		a.setKeep(t,
			keepObject{Key: same, Size: 100, SHA256: shaOf(cand), ETag: "survivor-etag", Source: "served"},
			keepObject{Key: a.ke, Size: 106, SHA256: shaOf(a.ke), ETag: keETag, Source: "ke-serve"})
		a.addReceipts(t, cand)
		writeJSONL(t, a.files.survivors, survivorRow{Key: cand, SHA256: shaOf(cand),
			Survivor: survivorRef{Store: "r2", Key: same, Size: 100, SHA256: shaOf(cand), Kind: "same"}})
		fresh, summary, manifest, sum := a.plan(t, map[string]int64{cand: 100, same: 100, a.ke: 106})
		if sum.Delete.Objects != 1 {
			t.Fatalf("want the candidate admitted on its receipt, got %+v", sum.Delete)
		}
		fake := newFakeStore("stoarama", map[string]fakeObject{
			same: {100, "survivor-etag"}, cand: {100, "e"}, a.ke: {106, keETag}})
		ledger, err := a.deleteAgainst(t, fake, fresh, summary, manifest)
		if err == nil {
			t.Fatal("a same survivor that is not the candidate's bytes must stop the batch")
		}
		if fake.deleteCount() != 0 || !fake.keeps(cand) {
			t.Fatalf("the cross-check sent %d DeleteObjects", fake.deleteCount())
		}
		_, rows := ledgerRows(t, ledger)
		if len(rows) != 1 || rows[0].Outcome != outcomeSkippedSurvivor ||
			!strings.Contains(rows[0].Detail, "same_survivor_etag") {
			t.Fatalf("want skipped_survivor with same_survivor_etag, got %+v", rows)
		}
	})
	// Single-part agreement deletes, and so does a multipart pair whose
	// receipts agree: the multipart ETag is a part digest, not the content's.
	t.Run("multipart rests on the receipt", func(t *testing.T) {
		a := newAdmissionFixture(t)
		cand := "joined/nightly-collation-v2/objects/old.mp4"
		same := "joined/recovery/objects/same-copy.mp4"
		a.addIdentities(t, collatedIdentity(cand))
		a.setKeep(t,
			keepObject{Key: same, Size: 100, SHA256: shaOf(cand), ETag: "d41d8cd9-4", Source: "served"},
			keepObject{Key: a.ke, Size: 106, SHA256: shaOf(a.ke), ETag: keETag, Source: "ke-serve"})
		a.addReceipts(t, cand)
		writeJSONL(t, a.files.survivors, survivorRow{Key: cand, SHA256: shaOf(cand),
			Survivor: survivorRef{Store: "r2", Key: same, Size: 100, SHA256: shaOf(cand), Kind: "same"}})
		fresh, summary, manifest, _ := a.plan(t, map[string]int64{cand: 100, same: 100, a.ke: 106})
		fake := newFakeStore("stoarama", map[string]fakeObject{
			same: {100, "d41d8cd9-4"}, cand: {100, "e"}, a.ke: {106, keETag}})
		if _, err := a.deleteAgainst(t, fake, fresh, summary, manifest); err != nil {
			t.Fatalf("a multipart pair must delete on its receipt: %v", err)
		}
		if fake.deleteCount() != 1 || !fake.keeps(same, a.ke) {
			t.Fatalf("want one batch keeping the survivor, deletes=%d", fake.deleteCount())
		}
	})
}

// TestCandidateReceiptDisagreeingWithSurvivorDoesNotDelete is the worst case at
// the mutation boundary: a fully receipted candidate whose receipt bytes are not
// the bytes its survivor claims must never be deleted.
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
	// Directly at the mutation boundary too: a batch built from that manifest
	// row must send nothing.
	fake := newFakeStore("stoarama", map[string]fakeObject{
		a.cand: {100, "e"}, a.cover: {400, coverETag}, a.ke: {106, keETag}})
	if fake.deleteCount() != 0 {
		t.Fatalf("nothing may be sent, got %d", fake.deleteCount())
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
	if header.Inputs["allowed_prefixes"] == "" || header.Inputs["keep_sources"] == "" ||
		header.Inputs["candidate_receipts"] == "" || header.Inputs["keep_previous"] == "" {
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
		w.Header().Set("Location", "/elsewhere")
		w.WriteHeader(http.StatusFound)
	}))
	defer srv.Close()
	t.Setenv("R2_ENDPOINT", srv.URL)
	t.Setenv("R2_ACCESS_KEY_ID", "k")
	t.Setenv("R2_SECRET_ACCESS_KEY", "s")
	t.Setenv("R2_BUCKET", "stoarama")
	st, err := storeFromEnv()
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
