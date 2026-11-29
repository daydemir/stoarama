package main

import (
	"context"
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"testing"
	"time"
)

// inventoryFixture is a world admissible only under --nas-survivor-basis
// inventory: an in-window raw whose NAS inventory row carries the exact path and
// size, an out-of-window raw, a Keep Everything key, an untouched mutation list
// and no candidate checksums at all.
type inventoryFixture struct {
	*admissionFixture
	inWindow  string // in-window raw: the inventory proof's ordinary case
	outWindow string // raw outside every window: no NAS survivor may admit it
}

const (
	inventInWindow  = "managed/acct-47/a_folder/inwin.mp4"
	inventOutWindow = "managed/acct-47/a_folder/outwin.mp4"
	inventCover     = "joined/recovery/objects/out.mp4"
)

// nasPath is the NAS relative path a managed key maps to.
func nasPath(key string) string { return strings.TrimPrefix(key, managedNASPrefix) }

// newInventoryFixture builds a world admissible only under the inventory basis:
// the two pinned TSVs the run gates on, NAS inventory rows with no checksums,
// and an untouched mutation list.
func newInventoryFixture(t *testing.T, mutate func(*inventoryFixture)) *inventoryFixture {
	t.Helper()
	a := newAdmissionFixture(t)
	f := &inventoryFixture{admissionFixture: a, inWindow: inventInWindow, outWindow: inventOutWindow}
	// Catalog rows: both raws are direct catalog rows at their listed sizes. The
	// in-window one starts a day into its window, the other a month before it.
	a.addIdentities(t,
		fmt.Sprintf("raw\t%s\t10\t%d\t%d\t100\tf\t0\ta_folder\t1", inventInWindow, w0+day, w0+day+60),
		fmt.Sprintf("raw\t%s\t10\t%d\t%d\t200\tf\t0\ta_folder\t1", inventOutWindow, w0-30*day, w0-30*day+60))
	dir := t.TempDir()
	verified := time.Now().UTC().Add(-time.Hour).Truncate(time.Second).Format(time.RFC3339)
	writeJSONL(t, a.files.nasKeep20,
		nasReceipt{RelativePath: nasPath(inventInWindow), Size: 100, VerifiedAt: verified},
		nasReceipt{RelativePath: nasPath(inventOutWindow), Size: 200, VerifiedAt: verified})
	writeJSONL(t, a.files.survivors,
		survivorRow{Key: inventInWindow, Survivor: survivorRef{Store: "nas",
			RelativePath: nasPath(inventInWindow), Size: 100, Kind: "same"}},
		survivorRow{Key: inventOutWindow, Survivor: survivorRef{Store: "nas",
			RelativePath: nasPath(inventOutWindow), Size: 200, Kind: "same"}})
	// The inventory proof compares no checksums: the candidate receipt carries
	// none, and the run still plans and deletes.
	writeJSONL(t, a.files.candidateReceipts,
		candidateReceipt{Key: inventInWindow, Size: 100, ETag: "e", Source: "catalog"},
		candidateReceipt{Key: inventOutWindow, Size: 200, ETag: "e", Source: "catalog"},
		candidateReceipt{Key: a.ke, Size: 106, ETag: keETag, Source: "catalog"})
	a.files.nasMutations = writeFile(t, dir, "nas-mutations.tsv", "")
	a.files.best14CompleteDays = writeFile(t, dir, "complete-days.tsv", "10\t2026-09-02\n")
	a.files.nasSurvivorBasis = basisInventory
	if mutate != nil {
		mutate(f)
	}
	return f
}

// inventoryBench is a listing holding every fixture key at its planned size.
func inventoryBench() map[string]int64 {
	return map[string]int64{inventInWindow: 100, inventOutWindow: 200, inventCover: 500, inventCoverKey(): 500}
}

// inventCoverKey is the fixture's Keep Everything key, re-exported for listings.
func inventCoverKey() string { return "managed/acct-47/ke_folder/x.mp4" }

// inventoryArgs renders the inventory basis's flags on top of the shared ones.
func inventoryArgs(f *inventoryFixture) []string {
	out := append([]string{}, f.ruleFlags()...)
	if f.files.best14Coverage != "" {
		out = append(out, "--best14-coverage", f.files.best14Coverage)
	}
	if f.files.nasSurvivorBasis != "" {
		out = append(out, "--nas-survivor-basis", f.files.nasSurvivorBasis)
	}
	if f.files.nasMutations != "" {
		out = append(out, "--nas-mutations", f.files.nasMutations)
	}
	if f.files.best14CompleteDays != "" {
		out = append(out, "--best14-complete-days", f.files.best14CompleteDays)
	}
	return out
}

// deleteAgainst drives runDelete with the inventory flags and the fake store.
func (f *inventoryFixture) deleteAgainst(t *testing.T, fake *fakeStore, fresh, summaryPath, manifest string) (string, error) {
	t.Helper()
	ledger := filepath.Join(t.TempDir(), "ledger.jsonl")
	prev := newObjectStore
	newObjectStore = func() (objectStore, error) { return fake, nil }
	t.Cleanup(func() { newObjectStore = prev })
	args := append([]string{"--manifest", manifest, "--summary", summaryPath, "--fresh-listing", fresh,
		"--expected-sha256", mustSHA(t, manifest), "--expected-summary-sha256", mustSHA(t, summaryPath),
		"--ledger", ledger}, inventoryArgs(f)...)
	return ledger, runDelete(context.Background(), args)
}

// inventoryPlan plans the fixture listing and returns the in-window candidate's
// classified row.
func inventoryPlan(t *testing.T, f *inventoryFixture, listing map[string]int64) (class, string, summary) {
	t.Helper()
	dir := t.TempDir()
	rows := &strings.Builder{}
	for k, v := range listing {
		fmt.Fprintf(rows, "%s\t%d\t%s\t%d\n", k, v, f.etagOf(k), w0)
	}
	snap := writeFile(t, dir, "snapshot.tsv", rows.String())
	outDir := filepath.Join(dir, "plan")
	if err := runPlan(append([]string{"--snapshot", snap, "--out", outDir}, inventoryArgs(f)...)); err != nil {
		t.Fatalf("plan: %v", err)
	}
	var sum summary
	raw, err := os.ReadFile(filepath.Join(outDir, "summary.json"))
	if err != nil {
		t.Fatal(err)
	}
	if err := jsonUnmarshal(raw, &sum); err != nil {
		t.Fatal(err)
	}
	var got class
	var reason string
	eachFileLine(t, filepath.Join(outDir, "classified.tsv"), func(line string) error {
		if c := strings.Split(line, "\t"); c[0] == f.inWindow {
			got, reason = class(c[2]), c[3]
		}
		return nil
	})
	return got, reason, sum
}

// TestInventoryBasisAdmitsWithoutChecksums proves the owner's name-and-size
// proof: an in-window raw whose NAS inventory row carries the exact path and
// size deletes with no candidate SHA-256 anywhere in the proof.
func TestInventoryBasisAdmitsWithoutChecksums(t *testing.T) {
	f := newInventoryFixture(t, func(f *inventoryFixture) {
		// The in-window raw stands on its inventory row alone: no covers, no
		// served source, no candidate SHA-256.
		f.setKeep(t, keepObject{Key: f.ke, Size: 106, SHA256: shaOf(f.ke), ETag: keETag, Source: "ke-serve"})
	})
	got, reason, sum := inventoryPlan(t, f, inventoryBench())
	if got != deleteWindowOnNAS {
		t.Fatalf("an inventory-basis survivor must delete, got %s (%s)", got, reason)
	}
	if sum.Delete.Objects != 1 {
		t.Fatalf("only the in-window raw may delete, got %+v (%+v)", sum.Delete, sum.ByClass)
	}
	fresh, summaryPath, manifest, _ := f.planWith(t, inventoryBench())
	fake := newFakeStore("stoarama", map[string]fakeObject{
		inventInWindow: {100, "e"}, inventOutWindow: {200, "e"}, f.ke: {106, keETag}})
	ledger, err := f.deleteAgainst(t, fake, fresh, summaryPath, manifest)
	if err != nil {
		t.Fatalf("delete: %v", err)
	}
	if fake.deleteCount() != 1 || !fake.keeps(f.ke) {
		t.Fatalf("want exactly the in-window raw deleted, got %d", fake.deleteCount())
	}
	header, rows := ledgerRows(t, ledger)
	if header.NASSurvivorBasis != basisInventory || header.NASMutationsSHA256 == "" || header.CompleteDaysSHA256 == "" {
		t.Fatalf("the ledger header must pin the inventory basis and both files: %+v", header)
	}
	if len(rows) != 1 || rows[0].Key != inventInWindow || rows[0].Outcome != outcomeDeleted {
		t.Fatalf("want the in-window raw deleted with no checksum, got %+v", rows)
	}
}

// TestInventoryBasisRefusesLaterMutation refuses an inventory row any recorded
// NAS mutation of its path is as new as, at plan and at the wire.
func TestInventoryBasisRefusesLaterMutation(t *testing.T) {
	for name, at := range map[string]func(verified time.Time) time.Time{
		"at the readback": func(v time.Time) time.Time { return v },
		"after it":        func(v time.Time) time.Time { return v.Add(time.Minute) },
	} {
		t.Run(name, func(t *testing.T) {
			f := newInventoryFixture(t, nil)
			verified := time.Now().UTC().Add(-time.Hour).Truncate(time.Second)
			writeJSONL(t, f.files.nasKeep20,
				nasReceipt{RelativePath: nasPath(inventInWindow), Size: 100, VerifiedAt: verified.Format(time.RFC3339)},
				nasReceipt{RelativePath: nasPath(inventOutWindow), Size: 200, VerifiedAt: verified.Format(time.RFC3339)})
			f.setKeep(t, keepObject{Key: f.ke, Size: 106, SHA256: shaOf(f.ke), ETag: keETag, Source: "ke-serve"})
			f.files.nasMutations = writeFile(t, t.TempDir(), "nas-mutations.tsv",
				nasPath(inventInWindow)+"\t"+at(verified).Format(time.RFC3339)+"\n")
			got, reason, sum := inventoryPlan(t, f, inventoryBench())
			if got.deletes() || sum.Delete.Objects != 0 {
				t.Fatalf("a mutation as new as the readback must protect, got %s (%s) %+v", got, reason, sum.Delete)
			}
			r, err := f.files.load()
			if err != nil {
				t.Fatal(err)
			}
			if c, why := r.decide(object{Key: inventInWindow, Size: 100, MTime: w0}); c != protectWindowStale {
				t.Fatalf("the rules must report stale evidence, got %s (%s)", c, why)
			}
		})
	}
}

// TestInventoryBasisRequiresThePinnedFiles refuses the basis without its
// mutation export or its complete-days file, before any plan output.
func TestInventoryBasisRequiresThePinnedFiles(t *testing.T) {
	for name, mutate := range map[string]func(*inventoryFixture){
		"no mutations": func(f *inventoryFixture) { f.files.nasMutations = "" },
		"no days":      func(f *inventoryFixture) { f.files.best14CompleteDays = "" },
	} {
		t.Run(name, func(t *testing.T) {
			f := newInventoryFixture(t, mutate)
			dir := t.TempDir()
			snap := writeFile(t, dir, "snapshot.tsv", inventInWindow+"\t100\te\t"+strconv.FormatInt(w0, 10)+"\n")
			out := filepath.Join(dir, "plan")
			if err := runPlan(append([]string{"--snapshot", snap, "--out", out}, inventoryArgs(f)...)); err == nil {
				t.Fatal("plan must refuse without the inventory basis's pinned files")
			}
			if _, err := os.Stat(out); !os.IsNotExist(err) {
				t.Fatalf("a refused plan wrote an output directory: %v", err)
			}
			if _, err := loadAdmission(newInputSet(), f.files); err == nil {
				t.Fatal("admission must refuse without the inventory basis's pinned files")
			}
			if _, err := f.files.load(); err == nil {
				t.Fatal("the rules must refuse without the inventory basis's pinned files")
			}
		})
	}
}

// TestInventoryBasisRefusesOutOfWindowSurvivor proves a NAS inventory row is a
// keep-20 proof: the out-of-window raw may not rest on it, even though its row
// and survivor are otherwise exact.
func TestInventoryBasisRefusesOutOfWindowSurvivor(t *testing.T) {
	f := newInventoryFixture(t, nil)
	r, err := f.files.load()
	if err != nil {
		t.Fatal(err)
	}
	adm, err := loadAdmission(newInputSet(), f.files)
	if err != nil {
		t.Fatal(err)
	}
	// The rules decide the ordinary outside-window delete; admission refuses the
	// survivor because the key is not in any keep-20 window.
	if c, reason := r.decide(object{Key: inventOutWindow, Size: 200, MTime: w0}); c != deleteRawOutsideWindow {
		t.Fatalf("rules: got %s (%s), want the outside-window delete", c, reason)
	}
	if c, held := adm.admit(r, object{Key: inventOutWindow, Size: 200, ETag: "e", MTime: w0}, deleteRawOutsideWindow); !held || c != protectNASOutsideWindow {
		t.Fatalf("admission must refuse an out-of-window NAS survivor, got %s %v", c, held)
	}
	// The same survivor does admit the in-window raw, so it is the window and
	// not the row that refuses.
	if _, held := adm.admit(r, object{Key: inventInWindow, Size: 100, ETag: "e", MTime: w0}, deleteWindowOnNAS); held {
		t.Fatal("the in-window raw must admit on the same survivor")
	}
}

// TestInventoryBasisRosterReleaseDeletesRosterHeldWindowKey proves the third
// release basis: a in-window key whose only hold is the roster page_link and
// whose NAS map matches deletes as delete_window_20d_on_nas with the keep-20
// reason, at plan and at the wire.
func TestInventoryBasisRosterReleaseDeletesRosterHeldWindowKey(t *testing.T) {
	f := newInventoryFixture(t, nil)
	dir := t.TempDir()
	appendDBProtect(t, f.files.dbProtect, "page_link\t"+inventInWindow)
	f.files.refuseKeys = []string{writeRefuse(t, dir, "refuse.tsv", f.ke)}
	f.files.refusePrevious = writeRefuse(t, dir, "refuse-previous.tsv", f.ke, inventInWindow)
	f.files.refuseRelease = []string{writeFile(t, dir, "release.txt", inventInWindow+"\n")}
	f.setKeep(t, keepObject{Key: f.ke, Size: 106, SHA256: shaOf(f.ke), ETag: keETag, Source: "ke-serve"})

	r, err := f.files.load()
	if err != nil {
		t.Fatal(err)
	}
	c, reason := r.decide(object{Key: inventInWindow, Size: 100, MTime: w0})
	if c != deleteWindowOnNAS || !strings.HasPrefix(reason, keep20RosterReleasedReason) {
		t.Fatalf("a released roster key must delete with the keep-20 reason, got %s (%s)", c, reason)
	}
	got, why, sum := inventoryPlan(t, f, inventoryBench())
	if got != deleteWindowOnNAS || !strings.HasPrefix(why, keep20RosterReleasedReason) || sum.Delete.Objects != 1 {
		t.Fatalf("plan: got %s (%s) %+v", got, why, sum.Delete)
	}
	if sum.ByClass[deleteWindowOnNAS] == nil {
		t.Fatalf("the plan must count delete_window_20d_on_nas: %+v", sum.ByClass)
	}
	fresh, summaryPath, manifest, _ := f.planWith(t, inventoryBench())
	fake := newFakeStore("stoarama", map[string]fakeObject{
		inventInWindow: {100, "e"}, inventOutWindow: {200, "e"}, f.ke: {106, keETag}})
	if _, err := f.deleteAgainst(t, fake, fresh, summaryPath, manifest); err != nil {
		t.Fatalf("delete: %v", err)
	}
	if fake.deleteCount() != 1 || fake.keeps(inventInWindow) {
		t.Fatalf("the released roster key must be deleted, got %d", fake.deleteCount())
	}
}

// TestInventoryBasisKeepsEveryOtherHold proves only the roster row is released:
// a Keep Everything stream key, a recent write and a stitch-closure key all stay
// protected even with a NAS map and a release list naming them.
func TestInventoryBasisKeepsEveryOtherHold(t *testing.T) {
	closureKey := "managed/acct-47/a_folder/closure.mp4"
	f := newInventoryFixture(t, func(f *inventoryFixture) {
		dir := t.TempDir()
		f.addIdentities(t, fmt.Sprintf("raw\t%s\t10\t%d\t%d\t300\tf\t0\ta_folder\t1", closureKey, w0-30*day, w0-30*day+60))
		f.files.closure = writeFile(t, dir, "closure.tsv", "window_output_input\t"+closureKey+"\n")
		verified := time.Now().UTC().Add(-time.Hour).Truncate(time.Second).Format(time.RFC3339)
		appendNAS(t, f.files.nasKeep20, nasReceipt{RelativePath: nasPath(closureKey), Size: 300, VerifiedAt: verified})
		appendNAS(t, f.files.nasKeep20, nasReceipt{RelativePath: nasPath(f.ke), Size: 106, VerifiedAt: verified})
		f.files.refuseKeys = []string{writeRefuse(t, dir, "refuse.tsv")}
		f.files.refusePrevious = writeRefuse(t, dir, "refuse-previous.tsv", f.ke, closureKey, f.inWindow)
		f.files.refuseRelease = []string{writeFile(t, dir, "release.txt", f.ke+"\n"+closureKey+"\n"+f.inWindow+"\n")}
		f.setKeep(t, keepObject{Key: "joined/recovery/objects/elsewhere.mp4", Size: 10, SHA256: shaOf("e"),
			ETag: "etag", Source: "served"})
	})
	// A roster file naming no key refuses the run, so the fixture above leaves
	// the roster in place and only the release list grows.
	f.files.refuseKeys = []string{writeRefuse(t, t.TempDir(), "refuse.tsv", "joined/recovery/objects/elsewhere.mp4")}
	r, err := f.files.load()
	if err != nil {
		t.Fatal(err)
	}
	for name, tc := range map[string]struct {
		key        string
		size       int64
		mtime      int64
		want       class
		wantDelete bool
	}{
		"keep everything stream": {f.ke, 106, w0, protectKeepEverything, false},
		"stitch closure":         {closureKey, 300, w0, protectStitchClosure, false},
		"recent write":           {f.inWindow, 100, time.Now().UTC().Add(-2 * time.Hour).Unix(), protectRecentWrite, false},
	} {
		t.Run(name, func(t *testing.T) {
			if c, reason := r.decide(object{Key: tc.key, Size: tc.size, MTime: tc.mtime}); c != tc.want {
				t.Fatalf("got %s (%s), want %s", c, reason, tc.want)
			}
		})
	}
}

// appendNAS appends nas-keep20 rows to an existing file.
func appendNAS(t *testing.T, path string, rows ...nasReceipt) {
	t.Helper()
	f, err := os.OpenFile(path, os.O_APPEND|os.O_WRONLY, 0)
	if err != nil {
		t.Fatal(err)
	}
	defer f.Close()
	for _, r := range rows {
		if _, err := fmt.Fprintf(f, `{"relative_path":%q,"size":%d,"verified_at":%q}`+"\n", r.RelativePath, r.Size, r.VerifiedAt); err != nil {
			t.Fatal(err)
		}
	}
}

// best14InventoryFixture adds a covered best-14 raw, its served K cover and the
// coverage row. The raw is inside its window, so the rules decide
// delete_best14_raw_stitched and admission gates on the owner's two best-14
// facts.
func best14InventoryFixture(t *testing.T) *inventoryFixture {
	t.Helper()
	return newInventoryFixture(t, func(f *inventoryFixture) {
		dir := t.TempDir()
		f.files.best14Coverage = writeFile(t, dir, "coverage.tsv",
			fmt.Sprintf("%s\t100\t%s\t500\n", f.inWindow, inventCover))
		f.setKeep(t,
			keepObject{Key: inventCover, Size: 500, SHA256: shaOf(inventCover), ETag: "cover-etag", Source: "served"},
			keepObject{Key: f.ke, Size: 106, SHA256: shaOf(f.ke), ETag: keETag, Source: "ke-serve"})
	})
}

// planWith plans the listing through the inventory flags and returns the
// reviewed plan's paths, so the delete path is driven with exactly those inputs.
func (f *inventoryFixture) planWith(t *testing.T, listing map[string]int64) (fresh, summaryPath, manifest string, sum summary) {
	t.Helper()
	dir := t.TempDir()
	rows := &strings.Builder{}
	for k, v := range listing {
		fmt.Fprintf(rows, "%s\t%d\t%s\t%d\n", k, v, f.etagOf(k), w0)
	}
	fresh = writeFile(t, dir, "snapshot.tsv", rows.String())
	out := filepath.Join(dir, "plan")
	if err := runPlan(append([]string{"--snapshot", fresh, "--out", out}, inventoryArgs(f)...)); err != nil {
		t.Fatalf("plan: %v", err)
	}
	summaryPath, manifest = filepath.Join(out, "summary.json"), filepath.Join(out, "delete-manifest.jsonl")
	raw, err := os.ReadFile(summaryPath)
	if err != nil {
		t.Fatal(err)
	}
	if err := jsonUnmarshal(raw, &sum); err != nil {
		t.Fatal(err)
	}
	return fresh, summaryPath, manifest, sum
}

// TestInventoryBest14RequiresCompleteDayAndServedCover covers each best-14
// refusal: an incomplete stream-day, and a covering output that is not a served
// K row.
func TestInventoryBest14RequiresCompleteDayAndServedCover(t *testing.T) {
	cases := map[string]struct {
		mutate func(t *testing.T, f *inventoryFixture)
		want   class
	}{
		"day not complete": {
			mutate: func(t *testing.T, f *inventoryFixture) {
				f.files.best14CompleteDays = writeFile(t, t.TempDir(), "days.tsv", "10\t2026-09-03\n")
			},
			want: protectBest14DayIncomplete,
		},
		"cover not served": {
			mutate: func(t *testing.T, f *inventoryFixture) {
				f.setKeep(t,
					keepObject{Key: inventCover, Size: 500, SHA256: shaOf(inventCover), ETag: "cover-etag", Source: "ke-cover"},
					keepObject{Key: f.ke, Size: 106, SHA256: shaOf(f.ke), ETag: keETag, Source: "ke-serve"})
			},
			want: protectBest14CoverUnserved,
		},
		"cover held by no keep row": {
			mutate: func(t *testing.T, f *inventoryFixture) {
				f.setKeep(t, keepObject{Key: f.ke, Size: 106, SHA256: shaOf(f.ke), ETag: keETag, Source: "ke-serve"})
			},
			want: protectBest14CoverUnserved,
		},
	}
	for name, tc := range cases {
		t.Run(name, func(t *testing.T) {
			f := best14InventoryFixture(t)
			tc.mutate(t, f)
			f.files.refuseKeys = []string{writeRefuse(t, t.TempDir(), "refuse.tsv", f.ke)}
			f.files.refusePrevious = f.files.refuseKeys[0]
			got, reason, sum := inventoryPlan(t, f, inventoryBench())
			if got != tc.want {
				t.Fatalf("got %s (%s), want %s", got, reason, tc.want)
			}
			if sum.Delete.Objects != 0 {
				t.Fatalf("a refused best-14 candidate must not delete: %+v", sum.Delete)
			}
		})
	}
}

// TestInventoryBest14AdmitsWithCompleteDayAndServedCover proves the positive
// case and pins the batch's cover HEAD: a cover that no longer answers as the K
// row aborts the batch, and a good one deletes exactly the raw.
func TestInventoryBest14CoverHeadGatesTheBatch(t *testing.T) {
	f := best14InventoryFixture(t)
	f.files.refuseKeys = []string{writeRefuse(t, t.TempDir(), "refuse.tsv", f.ke)}
	f.files.refusePrevious = f.files.refuseKeys[0]
	got, reason, sum := inventoryPlan(t, f, inventoryBench())
	if got != deleteBest14RawStitched {
		t.Fatalf("a complete day with a served cover must delete, got %s (%s)", got, reason)
	}
	if sum.Delete.Objects != 1 {
		t.Fatalf("only the covered raw may delete, got %+v (%+v)", sum.Delete, sum.ByClass)
	}
	fresh, summaryPath, manifest, _ := f.planWith(t, inventoryBench())

	// The cover no longer answers as the K row: the batch never goes out.
	fake := newFakeStore("stoarama", map[string]fakeObject{
		inventInWindow: {100, "e"}, inventOutWindow: {200, "e"}, f.ke: {106, keETag}, inventCover: {499, "cover-etag"}})
	ledger, err := f.deleteAgainst(t, fake, fresh, summaryPath, manifest)
	if err == nil {
		t.Fatal("a cover that is not the K row must abort the batch")
	}
	if fake.deleteCount() != 0 || !fake.keeps(inventInWindow) {
		t.Fatalf("an unproven cover sent %d DeleteObjects", fake.deleteCount())
	}
	_, rows := ledgerRows(t, ledger)
	if len(rows) != 1 || rows[0].Outcome != outcomeSkippedSurvivor || !strings.Contains(rows[0].Detail, "best14_cover_unproven") {
		t.Fatalf("want the batch recorded best14_cover_unproven, got %+v", rows)
	}

	// With the cover exactly as kept, the raw goes and the cover stays.
	fake = newFakeStore("stoarama", map[string]fakeObject{
		inventInWindow: {100, "e"}, inventOutWindow: {200, "e"}, f.ke: {106, keETag}, inventCover: {500, "cover-etag"}})
	if _, err := f.deleteAgainst(t, fake, fresh, summaryPath, manifest); err != nil {
		t.Fatalf("delete: %v", err)
	}
	if fake.deleteCount() != 1 || fake.keeps(inventInWindow) || !fake.keeps(inventCover, f.ke) {
		t.Fatalf("want exactly the raw deleted and its cover kept, got %d", fake.deleteCount())
	}
	if got := fake.headCount(inventCover); got != 1 {
		t.Fatalf("the cover must be HEADed once, got %d", got)
	}
}

// TestWithoutInventoryBasisNothingChanges keeps today's behaviour: without
// --nas-survivor-basis the freshness rule still decides, so the same files that
// admit under the inventory proof with no checksums are refused.
func TestWithoutInventoryBasisNothingChanges(t *testing.T) {
	f := newInventoryFixture(t, func(f *inventoryFixture) {
		f.files.nasSurvivorBasis = ""
		// Without the basis a receipt still carries its checksum, so the files
		// are admissible on their own terms and only the NAS proof differs.
		writeJSONL(t, f.files.candidateReceipts,
			candidateReceipt{Key: inventInWindow, Size: 100, ETag: "e", SHA256: shaOf(inventInWindow), Source: "catalog"},
			candidateReceipt{Key: inventOutWindow, Size: 200, ETag: "e", SHA256: shaOf(inventOutWindow), Source: "catalog"},
			candidateReceipt{Key: f.ke, Size: 106, ETag: keETag, SHA256: shaOf(f.ke), Source: "catalog"})
		// Today's freshness rule requires a NAS row's SHA-256; the receipt's
		// bytes are this fixture's stand-in digest.
		verified := time.Now().UTC().Add(-time.Hour).Truncate(time.Second).Format(time.RFC3339)
		writeJSONL(t, f.files.nasKeep20,
			nasReceipt{RelativePath: nasPath(inventInWindow), Size: 100, SHA256: shaOf(inventInWindow), VerifiedAt: verified},
			nasReceipt{RelativePath: nasPath(inventOutWindow), Size: 200, SHA256: shaOf(inventOutWindow), VerifiedAt: verified})
		writeJSONL(t, f.files.survivors)
		f.setKeep(t, keepObject{Key: f.ke, Size: 106, SHA256: shaOf(f.ke), ETag: keETag, Source: "ke-serve"})
	})
	got, _, sum := inventoryPlan(t, f, inventoryBench())
	if got.deletes() || sum.Delete.Objects != 0 {
		t.Fatalf("without the inventory basis a checksum-less proof must not delete, got %s %+v", got, sum.Delete)
	}
	// The rules judge window keys on the controller's window hold again, and the
	// mutation list is not read.
	r, err := f.files.load()
	if err != nil {
		t.Fatal(err)
	}
	if r.NASBasis != "" {
		t.Fatalf("the basis must be empty, got %q", r.NASBasis)
	}
	if c, _ := r.decide(object{Key: inventInWindow, Size: 100, MTime: w0}); c != protectWindowNotOnNAS {
		t.Fatalf("today's window hold must apply, got %s", c)
	}
	// And a bad basis value refuses rather than silently falling back.
	f.files.nasSurvivorBasis = "checksums"
	if _, err := f.files.load(); err == nil || !strings.Contains(err.Error(), "not \"inventory\"") {
		t.Fatalf("an unknown basis must refuse, got %v", err)
	}
}

// TestInventoryMutationAtTheBatchBoundaryRefuses proves the batch boundary
// re-checks each NAS path itself, not only at admission: a mutation recorded at
// or after the readback fails the proof, and a batch whose row reaches that
// check never goes out.
func TestInventoryMutationAtTheBatchBoundaryRefuses(t *testing.T) {
	f := newInventoryFixture(t, nil)
	f.setKeep(t, keepObject{Key: f.ke, Size: 106, SHA256: shaOf(f.ke), ETag: keETag, Source: "ke-serve"})
	adm, err := loadAdmission(newInputSet(), f.files)
	if err != nil {
		t.Fatal(err)
	}
	path := nasPath(inventInWindow)
	n := adm.nas[path]
	verified, err := time.Parse(time.RFC3339, n.VerifiedAt)
	if err != nil {
		t.Fatal(err)
	}
	if err := adm.checkNASPathMutation(path, 100); err != nil {
		t.Fatalf("an untoched path must prove: %v", err)
	}
	// A permit recorded at the readback instant, and one after it, are both
	// later evidence than the row the survivor rests on.
	for name, at := range map[string]time.Time{"at the readback": verified, "after it": verified.Add(time.Second)} {
		t.Run(name, func(t *testing.T) {
			adm.nasMutations[path] = []time.Time{at}
			err := adm.checkNASPathMutation(path, 100)
			if err == nil || !strings.Contains(err.Error(), "mutated") {
				t.Fatalf("a boundary mutation must refuse the path, got %v", err)
			}
			manifest := writeFile(t, t.TempDir(), "manifest.jsonl",
				`{"key":"`+inventInWindow+`","size":100,"etag":"e","mtime":`+strconv.FormatInt(w0, 10)+
					`,"class":"delete_window_20d_on_nas","sha256":"","survivor":{"store":"nas","relative_path":"`+
					path+`","size":100,"kind":"same"}}`+"\n")
			if err := adm.checkNASFresh(mustFile(t, manifest), time.Now(), 0); err == nil {
				t.Fatal("admission's boundary check must refuse the mutated path")
			}
		})
	}
	// An earlier mutation is history the readback already reflects.
	adm.nasMutations[path] = []time.Time{verified.Add(-time.Minute)}
	if err := adm.checkNASPathMutation(path, 100); err != nil {
		t.Fatalf("an earlier mutation must not refuse: %v", err)
	}
}

// mustFile reads a path through an inputSet for a test.
func mustFile(t *testing.T, path string) sourceFile {
	t.Helper()
	src, err := newInputSet().file(path)
	if err != nil {
		t.Fatal(err)
	}
	return src
}

// TestInventoryRosterReleaseRefusesWithoutTheNASProof proves the third basis
// refuses at load, not silently, when a released key has no NAS survivor row or
// its path was mutated at or after the readback.
func TestInventoryRosterReleaseRefusesWithoutTheNASProof(t *testing.T) {
	t.Run("no survivor row", func(t *testing.T) {
		f := newInventoryFixture(t, nil)
		dir := t.TempDir()
		writeJSONL(t, f.files.survivors)
		f.files.refuseKeys = []string{writeRefuse(t, dir, "refuse.tsv", f.ke)}
		f.files.refusePrevious = writeRefuse(t, dir, "refuse-previous.tsv", f.ke, inventInWindow)
		f.files.refuseRelease = []string{writeFile(t, dir, "release.txt", inventInWindow+"\n")}
		if _, err := loadAdmission(newInputSet(), f.files); err == nil ||
			!strings.Contains(err.Error(), "carries no nas survivor row") {
			t.Fatalf("a release with no NAS survivor row must refuse, got %v", err)
		}
	})
	t.Run("mutated path", func(t *testing.T) {
		f := newInventoryFixture(t, nil)
		dir := t.TempDir()
		n := f.files.nasKeep20
		src := mustFile(t, n)
		var verified time.Time
		eachFileLine(t, n, func(line string) error {
			var r nasReceipt
			if err := json.Unmarshal([]byte(line), &r); err != nil {
				return err
			}
			if r.RelativePath == nasPath(inventInWindow) {
				var err error
				if verified, err = time.Parse(time.RFC3339, r.VerifiedAt); err != nil {
					return err
				}
			}
			return nil
		})
		if verified.IsZero() {
			t.Fatalf("no receipt in %s", src.path)
		}
		f.files.nasMutations = writeFile(t, dir, "nas-mutations.tsv",
			nasPath(inventInWindow)+"\t"+verified.Format(time.RFC3339)+"\n")
		f.files.refuseKeys = []string{writeRefuse(t, dir, "refuse.tsv", f.ke)}
		f.files.refusePrevious = writeRefuse(t, dir, "refuse-previous.tsv", f.ke, inventInWindow)
		f.files.refuseRelease = []string{writeFile(t, dir, "release.txt", inventInWindow+"\n")}
		if _, err := loadAdmission(newInputSet(), f.files); err == nil ||
			!strings.Contains(err.Error(), "mutated at or after") {
			t.Fatalf("a release on a mutated path must refuse, got %v", err)
		}
	})
}

// jsonUnmarshal is json.Unmarshal without the import in every test file.
func jsonUnmarshal(raw []byte, v any) error { return json.Unmarshal(raw, v) }
