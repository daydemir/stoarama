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
	probe     string // the candidate a plan assertion reads ("" means inWindow)
}

const (
	inventInWindow  = "managed/acct-47/a_folder/inwin.mp4"
	inventOutWindow = "managed/acct-47/a_folder/outwin.mp4"
	inventBest14    = "managed/acct-47/a_folder/best14.mp4"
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
	return map[string]int64{inventInWindow: 100, inventOutWindow: 200, inventBest14: 100,
		inventCover: 500, inventCoverKey(): 500}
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
	newObjectStore = func(_ repairScopeProof) (objectStore, error) { return fake, nil }
	t.Cleanup(func() { newObjectStore = prev })
	args := append([]string{"--manifest", manifest, "--summary", summaryPath, "--fresh-listing", fresh,
		"--expected-sha256", mustSHA(t, manifest), "--expected-summary-sha256", mustSHA(t, summaryPath),
		"--ledger", ledger}, inventoryArgs(f)...)
	return ledger, runDelete(context.Background(), args)
}

// inventoryPlan plans the fixture listing and returns the probe candidate's
// classified row.
func inventoryPlan(t *testing.T, f *inventoryFixture, listing map[string]int64) (class, string, summary) {
	t.Helper()
	got, reason, sum, _ := inventoryPlanAll(t, f, listing)
	return got, reason, sum
}

// inventoryPlanAll also returns every classified row, keyed, so a test can assert
// what a candidate other than the probe was decided.
func inventoryPlanAll(t *testing.T, f *inventoryFixture, listing map[string]int64) (class, string, summary, map[string]class) {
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
	probe := f.probe
	if probe == "" {
		probe = f.inWindow
	}
	all := map[string]class{}
	var got class
	var reason string
	eachFileLine(t, filepath.Join(outDir, "classified.tsv"), func(line string) error {
		c := strings.Split(line, "\t")
		all[c[0]] = class(c[2])
		if c[0] == probe {
			got, reason = class(c[2]), c[3]
		}
		return nil
	})
	return got, reason, sum, all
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

// appendSurvivor appends survivor rows to an existing file.
func appendSurvivor(t *testing.T, path string, rows ...survivorRow) {
	t.Helper()
	f, err := os.OpenFile(path, os.O_APPEND|os.O_WRONLY, 0)
	if err != nil {
		t.Fatal(err)
	}
	defer f.Close()
	enc := json.NewEncoder(f)
	for _, r := range rows {
		if err := enc.Encode(r); err != nil {
			t.Fatal(err)
		}
	}
}

// appendReceipt appends candidate receipts to an existing file.
func appendReceipt(t *testing.T, path string, rows ...candidateReceipt) {
	t.Helper()
	f, err := os.OpenFile(path, os.O_APPEND|os.O_WRONLY, 0)
	if err != nil {
		t.Fatal(err)
	}
	defer f.Close()
	enc := json.NewEncoder(f)
	for _, r := range rows {
		if err := enc.Encode(r); err != nil {
			t.Fatal(err)
		}
	}
}

// best14InventoryFixture adds a covered best-14 raw, its served K cover and the
// coverage row. The raw sits inside its stream's derived best-14 local-day
// window, so the rules decide delete_best14_raw_stitched and admission gates on
// the owner's two best-14 facts.
func best14InventoryFixture(t *testing.T) *inventoryFixture {
	t.Helper()
	return newInventoryFixture(t, func(f *inventoryFixture) {
		dir := t.TempDir()
		// The policy opens the keep window three local days before the best-14
		// winner, so day four of the window is its first best-14 day.
		f.addIdentities(t, fmt.Sprintf("raw\t%s\t10\t%d\t%d\t100\tf\t0\ta_folder\t1",
			inventBest14, w0+4*day, w0+4*day+60))
		f.probe = inventBest14
		f.files.best14Coverage = writeFile(t, dir, "coverage.tsv",
			fmt.Sprintf("%s\t100\t%s\t500\n", inventBest14, inventCover))
		f.files.best14CompleteDays = writeFile(t, dir, "days.tsv", "10\t2026-09-05\n")
		// The best-14 raw carries its own NAS inventory row and survivor proof:
		// the cover is a copy of its bytes, never a substitute for that row.
		verified := time.Now().UTC().Add(-time.Hour).Truncate(time.Second).Format(time.RFC3339)
		appendNAS(t, f.files.nasKeep20, nasReceipt{RelativePath: nasPath(inventBest14), Size: 100, VerifiedAt: verified})
		appendSurvivor(t, f.files.survivors, survivorRow{Key: inventBest14, Survivor: survivorRef{
			Store: "nas", RelativePath: nasPath(inventBest14), Size: 100, Kind: "same"}})
		appendReceipt(t, f.files.candidateReceipts, candidateReceipt{Key: inventBest14, Size: 100, ETag: "e", Source: "catalog"})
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
			got, reason, _, all := inventoryPlanAll(t, f, inventoryBench())
			if got != tc.want {
				t.Fatalf("got %s (%s), want %s", got, reason, tc.want)
			}
			if all[inventBest14].deletes() {
				t.Fatalf("a refused best-14 candidate must not delete: %+v", all)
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
	got, reason, sum, all := inventoryPlanAll(t, f, inventoryBench())
	if got != deleteBest14RawStitched {
		t.Fatalf("a complete day with a served cover must delete, got %s (%s)", got, reason)
	}
	// The fixture's other in-window raw is an ordinary keep-20 row on its own
	// NAS inventory row; only the out-of-window and KE keys are held.
	if sum.Delete.Objects != 2 || all[inventOutWindow].deletes() || all[f.ke].deletes() {
		t.Fatalf("only the two in-window raws may delete, got %+v (%+v)", sum.Delete, sum.ByClass)
	}
	fresh, summaryPath, manifest, _ := f.planWith(t, inventoryBench())

	// The cover no longer answers as the K row: the batch never goes out.
	fake := newFakeStore("stoarama", map[string]fakeObject{
		inventInWindow: {100, "e"}, inventBest14: {100, "e"}, inventOutWindow: {200, "e"}, f.ke: {106, keETag},
		inventCover: {499, "cover-etag"}})
	ledger, err := f.deleteAgainst(t, fake, fresh, summaryPath, manifest)
	if err == nil {
		t.Fatal("a cover that is not the K row must abort the batch")
	}
	if fake.deleteCount() != 0 || !fake.keeps(inventBest14, inventInWindow) {
		t.Fatalf("an unproven cover sent %d DeleteObjects", fake.deleteCount())
	}
	_, rows := ledgerRows(t, ledger)
	if len(rows) == 0 || rows[0].Outcome != outcomeSkippedSurvivor || !strings.Contains(rows[0].Detail, "best14_cover_unproven") {
		t.Fatalf("want the batch recorded best14_cover_unproven, got %+v", rows)
	}

	// With the cover exactly as kept, the raw goes and the cover stays.
	fake = newFakeStore("stoarama", map[string]fakeObject{
		inventInWindow: {100, "e"}, inventBest14: {100, "e"}, inventOutWindow: {200, "e"}, f.ke: {106, keETag},
		inventCover: {500, "cover-etag"}})
	if _, err := f.deleteAgainst(t, fake, fresh, summaryPath, manifest); err != nil {
		t.Fatalf("delete: %v", err)
	}
	if fake.deleteCount() != 1 || !fake.keeps(inventOutWindow, inventCover, f.ke) {
		t.Fatalf("want exactly the best-14 raw deleted and its cover kept, got %d", fake.deleteCount())
	}
	if fake.keeps(inventBest14) {
		t.Fatal("the admitted best-14 raw must be deleted")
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

// TestInventoryCandidateNeedsItsOwnNASRow proves the owner's rule that keep-20
// is "on r2 but also on nas via keep 20": every in-window candidate needs the
// NAS inventory row its OWN key names, at its own size. A survivor that points
// at another same-size NAS row - even a valid one - is refused, and so is a key
// with no row at all, whatever survivor it names.
func TestInventoryCandidateNeedsItsOwnNASRow(t *testing.T) {
	t.Run("survivor names another same-size NAS row", func(t *testing.T) {
		const other = "managed/acct-47/a_folder/other.mp4"
		f := newInventoryFixture(t, func(f *inventoryFixture) {
			// A second in-window raw whose own key has no inventory row maps its
			// survivor to the first raw's path: same size, same bytes claim, but
			// not the row its own key names.
			f.addIdentities(t, fmt.Sprintf("raw\t%s\t10\t%d\t%d\t100\tf\t0\ta_folder\t1",
				other, w0+day, w0+day+60))
			appendSurvivor(t, f.files.survivors, survivorRow{Key: other,
				Survivor: survivorRef{Store: "nas", RelativePath: nasPath(inventInWindow), Size: 100, Kind: "same"}})
			appendReceipt(t, f.files.candidateReceipts, candidateReceipt{Key: other, Size: 100, ETag: "e", Source: "catalog"})
			f.probe = other
			f.setKeep(t, keepObject{Key: f.ke, Size: 106, SHA256: shaOf(f.ke), ETag: keETag, Source: "ke-serve"})
		})
		dir := t.TempDir()
		f.files.refuseKeys = []string{writeRefuse(t, dir, "refuse.tsv", f.ke)}
		f.files.refusePrevious = f.files.refuseKeys[0]
		listing := inventoryBench()
		listing[other] = 100
		got, reason, _, all := inventoryPlanAll(t, f, listing)
		// The rules refuse it before admission (no row maps to its own key); the
		// admission class names why when reached directly.
		if got.deletes() || all[other].deletes() {
			t.Fatalf("a candidate resting on another key's NAS row must be refused, got %s (%s)", got, reason)
		}
		if !all[inventInWindow].deletes() {
			t.Fatal("the row's own key must still admit")
		}
		r, err := f.files.load()
		if err != nil {
			t.Fatal(err)
		}
		adm, err := loadAdmission(newInputSet(), f.files)
		if err != nil {
			t.Fatal(err)
		}
		if c, held := adm.admit(r, object{Key: other, Size: 100, ETag: "e", MTime: w0}, deleteWindowOnNAS); !held || c != protectNASOwnRowMissing {
			t.Fatalf("admission must refuse the candidate for its missing own row, got %s %v", c, held)
		}
	})
	t.Run("own row at another size", func(t *testing.T) {
		f := newInventoryFixture(t, nil)
		dir := t.TempDir()
		verified := time.Now().UTC().Add(-time.Hour).Truncate(time.Second).Format(time.RFC3339)
		// The own row lists a different size from the candidate listing.
		writeJSONL(t, f.files.nasKeep20,
			nasReceipt{RelativePath: nasPath(inventInWindow), Size: 99, VerifiedAt: verified},
			nasReceipt{RelativePath: nasPath(inventOutWindow), Size: 200, VerifiedAt: verified})
		f.files.nasMutations = writeFile(t, dir, "nas-mutations.tsv", "")
		f.setKeep(t, keepObject{Key: f.ke, Size: 106, SHA256: shaOf(f.ke), ETag: keETag, Source: "ke-serve"})
		f.files.refuseKeys = []string{writeRefuse(t, dir, "refuse.tsv", f.ke)}
		f.files.refusePrevious = f.files.refuseKeys[0]
		got, reason, _, _ := inventoryPlanAll(t, f, inventoryBench())
		if got.deletes() {
			t.Fatalf("a candidate whose own row is at another size must be refused, got %s (%s)", got, reason)
		}
	})
	t.Run("no row at all", func(t *testing.T) {
		f := newInventoryFixture(t, nil)
		dir := t.TempDir()
		verified := time.Now().UTC().Add(-time.Hour).Truncate(time.Second).Format(time.RFC3339)
		writeJSONL(t, f.files.nasKeep20,
			nasReceipt{RelativePath: nasPath(inventOutWindow), Size: 200, VerifiedAt: verified})
		f.files.nasMutations = writeFile(t, dir, "nas-mutations.tsv", "")
		f.setKeep(t, keepObject{Key: f.ke, Size: 106, SHA256: shaOf(f.ke), ETag: keETag, Source: "ke-serve"})
		f.files.refuseKeys = []string{writeRefuse(t, dir, "refuse.tsv", f.ke)}
		f.files.refusePrevious = f.files.refuseKeys[0]
		got, reason, _, _ := inventoryPlanAll(t, f, inventoryBench())
		if got.deletes() {
			t.Fatalf("a candidate with no NAS row must be refused, got %s (%s)", got, reason)
		}
		// And admission names the missing own row, not just a generic hold.
		r, err := f.files.load()
		if err != nil {
			t.Fatal(err)
		}
		adm, err := loadAdmission(newInputSet(), f.files)
		if err != nil {
			t.Fatal(err)
		}
		if c, held := adm.admit(r, object{Key: inventInWindow, Size: 100, ETag: "e", MTime: w0}, deleteWindowOnNAS); !held || c != protectNASOwnRowMissing {
			t.Fatalf("admission must report the missing own row, got %s %v", c, held)
		}
	})
}

// TestInventoryRosterReleasedBest14RawNeedsCompleteDay proves the best-14 gate
// reaches a roster-released keep-20 key, not only the covered class: a key the
// rules release from the roster still cannot delete while its stream-day is
// incomplete or its cover is unlisted.
func TestInventoryRosterReleasedBest14RawNeedsCompleteDay(t *testing.T) {
	for name, tc := range map[string]struct {
		mutate func(t *testing.T, f *inventoryFixture)
		want   class
	}{
		"day incomplete": {
			mutate: func(t *testing.T, f *inventoryFixture) {
				f.files.best14CompleteDays = writeFile(t, t.TempDir(), "days.tsv", "10\t2026-09-06\n")
			},
			want: protectBest14DayIncomplete,
		},
		"cover unlisted": {
			mutate: func(t *testing.T, f *inventoryFixture) {
				f.setKeep(t, keepObject{Key: f.ke, Size: 106, SHA256: shaOf(f.ke), ETag: keETag, Source: "ke-serve"})
			},
			want: protectBest14CoverUnserved,
		},
	} {
		t.Run(name, func(t *testing.T) {
			f := best14InventoryFixture(t)
			dir := t.TempDir()
			tc.mutate(t, f)
			// The best-14 raw is on the roster and released on the inventory
			// basis, so the rules decide delete_window_20d_on_nas for it. The
			// best-14 gate must still hold it.
			appendDBProtect(t, f.files.dbProtect, "page_link\t"+inventBest14)
			f.files.refuseKeys = []string{writeRefuse(t, dir, "refuse.tsv", f.ke)}
			f.files.refusePrevious = writeRefuse(t, dir, "refuse-previous.tsv", f.ke, inventBest14)
			f.files.refuseRelease = []string{writeFile(t, dir, "release.txt", inventBest14+"\n")}
			r, err := f.files.load()
			if err != nil {
				t.Fatal(err)
			}
			if c, reason := r.decide(object{Key: inventBest14, Size: 100, MTime: w0}); c != deleteWindowOnNAS {
				t.Fatalf("the release must decide the keep-20 delete, got %s (%s)", c, reason)
			}
			got, reason, _, all := inventoryPlanAll(t, f, inventoryBench())
			if all[inventBest14] != tc.want {
				t.Fatalf("got %s (%s), want %s", got, reason, tc.want)
			}
		})
	}
}

// TestInventoryLocalDaysCrossMidnight proves a clip crossing local midnight
// names both local days, and that the day judgement is the stream's zone and not
// UTC: a Seoul clip 23:55-00:05 spans two Seoul days while its UTC day is a
// single one, and a Los Angeles clip does the opposite.
func TestInventoryLocalDaysCrossMidnight(t *testing.T) {
	for _, name := range []string{"Asia/Seoul", "America/Los_Angeles"} {
		t.Run(name, func(t *testing.T) {
			loc, err := time.LoadLocation(name)
			if err != nil {
				t.Fatal(err)
			}
			start := time.Date(2026, 9, 5, 23, 55, 0, 0, loc)
			end := time.Date(2026, 9, 6, 0, 5, 0, 0, loc)
			got := localDays(start.Unix(), end.Unix(), loc)
			want := []string{"2026-09-05", "2026-09-06"}
			if len(got) != 2 || got[0] != want[0] || got[1] != want[1] {
				t.Fatalf("%s: days %v, want %v", name, got, want)
			}
			// The UTC span of that clip is a single day in both zones.
			utc := localDays(start.Unix(), end.Unix(), time.UTC)
			if len(utc) != 1 {
				t.Fatalf("%s: the UTC span of the clip is one day, got %v", name, utc)
			}
			// A clip ending exactly at local midnight holds no bytes on the next
			// local day.
			midnight := time.Date(2026, 9, 6, 0, 0, 0, 0, loc)
			if days := localDays(start.Unix(), midnight.Unix(), loc); len(days) != 1 || days[0] != "2026-09-05" {
				t.Fatalf("%s: a clip ending at local midnight names one day, got %v", name, days)
			}
		})
	}
}

// TestInventoryBest14RefusesUTCOnlyCompleteDay proves the gate does not fall back
// to the UTC day: a Seoul clip at 08:00 local is on local day 2026-09-05 while
// its UTC day is 2026-09-04, so a complete-days file naming only the UTC day must
// refuse it.
func TestInventoryBest14RefusesUTCOnlyCompleteDay(t *testing.T) {
	f := newInventoryFixture(t, nil)
	dir := t.TempDir()
	seoul, err := time.LoadLocation("Asia/Seoul")
	if err != nil {
		t.Fatal(err)
	}
	key := "managed/acct-47/a_folder/seoul.mp4"
	start := time.Date(2026, 9, 5, 8, 0, 0, 0, seoul)
	if start.UTC().Format("2006-01-02") != "2026-09-04" {
		t.Fatalf("fixture instant is not the UTC day this test needs: %s", start.UTC())
	}
	ws := time.Date(2026, 9, 5, 0, 0, 0, 0, seoul).AddDate(0, 0, -keep20LeadDays)
	we := ws.AddDate(0, 0, 20)
	// Only stream 10 is a Seoul stream; stream 20 is the fixture's KE stream and
	// its window is a plain UTC one.
	controller := strings.Join([]string{
		`{"type":"meta","bucket":"stoarama","unmapped":"protect","keep_everything_stream_ids":[20]}`,
		`{"type":"stream_window","stream_id":10,"timezone":"Asia/Seoul","start_utc":"` + ws.UTC().Format(time.RFC3339) + `","end_utc_exclusive":"` + we.UTC().Format(time.RFC3339) + `"}`,
		`{"type":"stream_window","stream_id":20,"timezone":"UTC","start_utc":"` + ws.UTC().Format(time.RFC3339) + `","end_utc_exclusive":"` + we.UTC().Format(time.RFC3339) + `"}`,
	}, "\n") + "\n"
	f.files.controller = writeFile(t, dir, "controller.jsonl", controller)
	f.addIdentities(t, fmt.Sprintf("raw\t%s\t10\t%d\t%d\t100\tf\t0\ta_folder\t1", key, start.Unix(), start.Unix()+60))
	verified := time.Now().UTC().Add(-time.Hour).Truncate(time.Second).Format(time.RFC3339)
	appendNAS(t, f.files.nasKeep20, nasReceipt{RelativePath: nasPath(key), Size: 100, VerifiedAt: verified})
	appendSurvivor(t, f.files.survivors, survivorRow{Key: key,
		Survivor: survivorRef{Store: "nas", RelativePath: nasPath(key), Size: 100, Kind: "same"}})
	appendReceipt(t, f.files.candidateReceipts, candidateReceipt{Key: key, Size: 100, ETag: "e", Source: "catalog"})
	f.files.best14Coverage = writeFile(t, dir, "coverage.tsv", fmt.Sprintf("%s\t100\t%s\t500\n", key, inventCover))
	// Only the UTC day is complete; the local day is not.
	f.files.best14CompleteDays = writeFile(t, dir, "days.tsv", "10\t2026-09-04\n")
	f.setKeep(t,
		keepObject{Key: inventCover, Size: 500, SHA256: shaOf(inventCover), ETag: "cover-etag", Source: "served"},
		keepObject{Key: f.ke, Size: 106, SHA256: shaOf(f.ke), ETag: keETag, Source: "ke-serve"})
	f.files.refuseKeys = []string{writeRefuse(t, dir, "refuse.tsv", f.ke)}
	f.files.refusePrevious = f.files.refuseKeys[0]
	r, err := f.files.load()
	if err != nil {
		t.Fatal(err)
	}
	adm, err := loadAdmission(newInputSet(), f.files)
	if err != nil {
		t.Fatal(err)
	}
	if f := adm.best14DayFailure(r, r.Identities[key]); f == nil || f.class != protectBest14DayIncomplete {
		t.Fatalf("a UTC-only complete day must refuse a Seoul local day, got %+v", f)
	}
	if c, held := adm.admit(r, object{Key: key, Size: 100, ETag: "e", MTime: w0}, deleteWindowOnNAS); !held {
		t.Fatalf("the candidate must not admit on a UTC-only day, got %s", c)
	}
}

// TestInventoryBest14GateUsesLocalStreamDay proves the gate judges a stream-day
// in the stream's own timezone from the pinned policy, not UTC: a Seoul clip at
// 08:00 local on 2026-09-05 is the 2026-09-05 local day (23:00Z on the 4th), and
// a Los Angeles clip at 20:00 local on 2026-09-05 is that same local day (03:00Z
// on the 5th), while their UTC days differ.
func TestInventoryBest14GateUsesLocalStreamDay(t *testing.T) {
	f := newInventoryFixture(t, nil)
	dir := t.TempDir()
	seoul, err := time.LoadLocation("Asia/Seoul")
	if err != nil {
		t.Fatal(err)
	}
	la, err := time.LoadLocation("America/Los_Angeles")
	if err != nil {
		t.Fatal(err)
	}
	// Seoul 2026-09-05 08:00 local is 2026-09-04T23:00Z: a UTC judgement would
	// call it September 4th.
	seoulStart := time.Date(2026, 9, 5, 8, 0, 0, 0, seoul)
	// Los Angeles 2026-09-05 20:00 local is 2026-09-06T03:00Z: a UTC judgement
	// would call it September 6th.
	laStart := time.Date(2026, 9, 5, 20, 0, 0, 0, la)
	if seoulStart.UTC().Format("2006-01-02") != "2026-09-04" || laStart.UTC().Format("2006-01-02") != "2026-09-06" {
		t.Fatalf("fixture instants are not the UTC days this test needs: %s %s", seoulStart.UTC(), laStart.UTC())
	}
	// Both clips sit in the best-14 window of their own stream: the pinned
	// windows below open three local days before the winner, so their best-14
	// spans start at the local midnight of 2026-09-05.
	ws := time.Date(2026, 9, 5, 0, 0, 0, 0, seoul).AddDate(0, 0, -keep20LeadDays)
	we := ws.AddDate(0, 0, 20)
	laWS := time.Date(2026, 9, 5, 0, 0, 0, 0, la).AddDate(0, 0, -keep20LeadDays)
	laWE := laWS.AddDate(0, 0, 20)
	controller := strings.Join([]string{
		`{"type":"meta","bucket":"stoarama","unmapped":"protect","keep_everything_stream_ids":[20]}`,
		`{"type":"stream_window","stream_id":10,"timezone":"Asia/Seoul","start_utc":"` + ws.UTC().Format(time.RFC3339) + `","end_utc_exclusive":"` + we.UTC().Format(time.RFC3339) + `"}`,
		`{"type":"stream_window","stream_id":30,"timezone":"America/Los_Angeles","start_utc":"` + laWS.UTC().Format(time.RFC3339) + `","end_utc_exclusive":"` + laWE.UTC().Format(time.RFC3339) + `"}`,
		`{"type":"stream_window","stream_id":20,"timezone":"UTC","start_utc":"` + ws.UTC().Format(time.RFC3339) + `","end_utc_exclusive":"` + we.UTC().Format(time.RFC3339) + `"}`,
	}, "\n") + "\n"
	f.files.controller = writeFile(t, dir, "controller.jsonl", controller)
	seoulKey, laKey := "managed/acct-47/a_folder/seoul.mp4", "managed/acct-47/a_folder/la.mp4"
	f.addIdentities(t,
		fmt.Sprintf("raw\t%s\t10\t%d\t%d\t100\tf\t0\ta_folder\t1", seoulKey, seoulStart.Unix(), seoulStart.Unix()+60),
		fmt.Sprintf("raw\t%s\t30\t%d\t%d\t100\tf\t0\ta_folder\t1", laKey, laStart.Unix(), laStart.Unix()+60))
	verified := time.Now().UTC().Add(-time.Hour).Truncate(time.Second).Format(time.RFC3339)
	appendNAS(t, f.files.nasKeep20,
		nasReceipt{RelativePath: nasPath(seoulKey), Size: 100, VerifiedAt: verified},
		nasReceipt{RelativePath: nasPath(laKey), Size: 100, VerifiedAt: verified})
	appendSurvivor(t, f.files.survivors,
		survivorRow{Key: seoulKey, Survivor: survivorRef{Store: "nas", RelativePath: nasPath(seoulKey), Size: 100, Kind: "same"}},
		survivorRow{Key: laKey, Survivor: survivorRef{Store: "nas", RelativePath: nasPath(laKey), Size: 100, Kind: "same"}})
	appendReceipt(t, f.files.candidateReceipts,
		candidateReceipt{Key: seoulKey, Size: 100, ETag: "e", Source: "catalog"},
		candidateReceipt{Key: laKey, Size: 100, ETag: "e", Source: "catalog"})
	f.files.best14Coverage = writeFile(t, dir, "coverage.tsv",
		fmt.Sprintf("%s\t100\t%s\t500\n%s\t100\t%s\t500\n", seoulKey, inventCover, laKey, inventCover))
	// The local day 2026-09-05 is complete for both streams; neither 09-04 nor
	// 09-06 is. A UTC judgement would refuse both clips.
	f.files.best14CompleteDays = writeFile(t, dir, "days.tsv", "10\t2026-09-05\n30\t2026-09-05\n")
	f.setKeep(t,
		keepObject{Key: inventCover, Size: 500, SHA256: shaOf(inventCover), ETag: "cover-etag", Source: "served"},
		keepObject{Key: f.ke, Size: 106, SHA256: shaOf(f.ke), ETag: keETag, Source: "ke-serve"})
	f.files.refuseKeys = []string{writeRefuse(t, dir, "refuse.tsv", f.ke)}
	f.files.refusePrevious = f.files.refuseKeys[0]

	r, err := f.files.load()
	if err != nil {
		t.Fatal(err)
	}
	// The coverage output is listed at its recorded size, as plan's own scan
	// records it, so both clips decide the covered best-14 class.
	r.Outputs = map[string]int64{inventCover: 500}
	for _, key := range []string{seoulKey, laKey} {
		if got, why := r.decide(object{Key: key, Size: 100, MTime: w0}); got != deleteBest14RawStitched {
			t.Fatalf("%s: got %s (%s), want the covered best-14 delete", key, got, why)
		}
	}
	// The local-day judgement admits both clips, so the gate is not what holds
	// them, whatever the UTC day says.
	adm, err := loadAdmission(newInputSet(), f.files)
	if err != nil {
		t.Fatal(err)
	}
	for _, key := range []string{seoulKey, laKey} {
		ids := r.Identities[key]
		if f := adm.best14DayFailure(r, ids); f != nil {
			t.Fatalf("%s: the local day 2026-09-05 is complete, got %s (%s)", key, f.class, f.detail)
		}
	}
	// And the UTC day is what the run would otherwise have judged: it is not
	// complete, so the same gate must refuse these clips if the zone is read as
	// UTC.
	for _, key := range []string{seoulKey, laKey} {
		ids := r.Identities[key]
		for _, id := range ids {
			for _, day := range localDays(id.Start, id.End, time.UTC) {
				if adm.completeDays[streamDay{id.Stream, day}] {
					t.Fatalf("%s: UTC day %s must not be complete in this fixture", key, day)
				}
			}
		}
	}
}

// TestInventoryBest14CoverUnlistedRefused proves a best-14 raw whose cover names
// no served K row cannot delete, at plan and at the batch boundary.
func TestInventoryBest14CoverUnlistedRefused(t *testing.T) {
	f := best14InventoryFixture(t)
	dir := t.TempDir()
	// The coverage row still names the output, but K no longer holds it as a
	// served row: no cover can be proven.
	f.setKeep(t, keepObject{Key: f.ke, Size: 106, SHA256: shaOf(f.ke), ETag: keETag, Source: "ke-serve"})
	f.files.refuseKeys = []string{writeRefuse(t, dir, "refuse.tsv", f.ke)}
	f.files.refusePrevious = f.files.refuseKeys[0]
	got, reason, _, all := inventoryPlanAll(t, f, inventoryBench())
	if got != protectBest14CoverUnserved {
		t.Fatalf("an unlisted cover must protect the raw, got %s (%s)", got, reason)
	}
	if all[inventBest14].deletes() {
		t.Fatal("a best-14 raw with no listed cover must not delete")
	}
	fresh, summaryPath, manifest, _ := f.planWith(t, inventoryBench())
	fake := newFakeStore("stoarama", map[string]fakeObject{
		inventInWindow: {100, "e"}, inventBest14: {100, "e"}, inventOutWindow: {200, "e"}, f.ke: {106, keETag}})
	if _, err := f.deleteAgainst(t, fake, fresh, summaryPath, manifest); err != nil {
		t.Fatalf("delete: %v", err)
	}
	if !fake.keeps(inventBest14) {
		t.Fatal("an unlisted cover must leave the best-14 raw in R2")
	}
}

// TestInventoryOwnRowRecheckedAtBatch proves the candidate's own NAS row is
// re-proved at the batch boundary, not only at admission: a mutation of its own
// path recorded after the plan stops the batch before the wire.
func TestInventoryOwnRowRecheckedAtBatch(t *testing.T) {
	f := newInventoryFixture(t, nil)
	dir := t.TempDir()
	f.setKeep(t, keepObject{Key: f.ke, Size: 106, SHA256: shaOf(f.ke), ETag: keETag, Source: "ke-serve"})
	f.files.refuseKeys = []string{writeRefuse(t, dir, "refuse.tsv", f.ke)}
	f.files.refusePrevious = f.files.refuseKeys[0]
	adm, err := loadAdmission(newInputSet(), f.files)
	if err != nil {
		t.Fatal(err)
	}
	r, err := f.files.load()
	if err != nil {
		t.Fatal(err)
	}
	rows := []manifestRow{{Key: inventInWindow, Size: 100, ETag: "e", MTime: w0, Class: deleteWindowOnNAS}}
	if err := checkInventoryOwnRows(r, adm, rows); err != nil {
		t.Fatalf("a fresh own row must prove: %v", err)
	}
	path := nasPath(inventInWindow)
	verified, err := time.Parse(time.RFC3339, adm.nas[path].VerifiedAt)
	if err != nil {
		t.Fatal(err)
	}
	adm.nasMutations[path] = []time.Time{verified.Add(time.Second)}
	if err := checkInventoryOwnRows(r, adm, rows); err == nil ||
		!strings.Contains(err.Error(), "nas_own_row_unproven") {
		t.Fatalf("a mutation of the candidate's own path must refuse the batch, got %v", err)
	}
}

// TestInventoryOwnRowBoundaryRefusesR2Survivor proves the batch rule that an R2
// survivor never stands in for the candidate's own NAS row: a row whose survivor
// is an R2 cover still needs its own inventory row, and its absence refuses the
// batch.
func TestInventoryOwnRowBoundaryRefusesR2Survivor(t *testing.T) {
	f := newInventoryFixture(t, nil)
	dir := t.TempDir()
	// The in-window raw's survivor is an R2 cover held in K, not a NAS row.
	f.setKeep(t,
		keepObject{Key: inventCover, Size: 100, SHA256: shaOf(inventCover), ETag: "cover-etag", Source: "served",
			Covers: []coverRef{{Key: inventInWindow, Size: 100, SHA256: shaOf(inventInWindow)}}},
		keepObject{Key: f.ke, Size: 106, SHA256: shaOf(f.ke), ETag: keETag, Source: "ke-serve"})
	verified := time.Now().UTC().Add(-time.Hour).Truncate(time.Second).Format(time.RFC3339)
	writeJSONL(t, f.files.nasKeep20,
		nasReceipt{RelativePath: nasPath(inventOutWindow), Size: 200, VerifiedAt: verified})
	writeJSONL(t, f.files.survivors, survivorRow{Key: inventInWindow,
		Survivor: survivorRef{Store: "r2", Key: inventCover, Size: 100, Kind: "cover"}})
	f.files.nasMutations = writeFile(t, dir, "nas-mutations.tsv", "")
	f.files.refuseKeys = []string{writeRefuse(t, dir, "refuse.tsv", f.ke)}
	f.files.refusePrevious = f.files.refuseKeys[0]

	r, err := f.files.load()
	if err != nil {
		t.Fatal(err)
	}
	adm, err := loadAdmission(newInputSet(), f.files)
	if err != nil {
		t.Fatal(err)
	}
	o := object{Key: inventInWindow, Size: 100, ETag: "e", MTime: w0}
	// Admission refuses it already: the R2 survivor is a copy, not the row.
	if c, held := adm.admit(r, o, deleteWindowOnNAS); !held || c != protectNASOwnRowMissing {
		t.Fatalf("an R2 survivor must not replace the own NAS row, got %s %v", c, held)
	}
	// And a batch that carries it never goes out.
	if err := checkInventoryOwnRows(r, adm, []manifestRow{{Key: inventInWindow, Size: 100, ETag: "e",
		MTime: w0, Class: deleteWindowOnNAS}}); err == nil {
		t.Fatal("the batch boundary must refuse an in-window row with no own NAS inventory row")
	}
}

// TestInventoryLocalDaysEveryDayTouched proves a clip spanning three local days
// names the middle one too, and that the best-14 gate refuses it when that
// middle day is the one the ledger does not call complete: naming only the two
// days the clip's ends fall on would leave the gap unjudged.
func TestInventoryLocalDaysEveryDayTouched(t *testing.T) {
	loc, err := time.LoadLocation("Asia/Seoul")
	if err != nil {
		t.Fatal(err)
	}
	start := time.Date(2026, 9, 5, 22, 0, 0, 0, loc)
	end := start.Add(48 * time.Hour)
	want := []string{"2026-09-05", "2026-09-06", "2026-09-07"}
	got := localDays(start.Unix(), end.Unix(), loc)
	if len(got) != len(want) {
		t.Fatalf("a clip spanning three local days must name every one, got %v", got)
	}
	for i := range want {
		if got[i] != want[i] {
			t.Fatalf("day %d: got %v, want %v", i, got, want)
		}
	}
	// The same span judged in UTC names three days too, but different ones: the
	// judgement is the stream's zone, not UTC.
	if utc := localDays(start.Unix(), end.Unix(), time.UTC); len(utc) != 3 {
		t.Fatalf("the UTC span of a 48h clip is three days, got %v", utc)
	}

	// A Seoul stream whose clip touches three local days: the ledger calls only
	// the first and last complete, so the gate must refuse it on the middle day.
	f := newInventoryFixture(t, func(f *inventoryFixture) {})
	dir := t.TempDir()
	key := "managed/acct-47/a_folder/spanner.mp4"
	ws := time.Date(2026, 9, 5, 0, 0, 0, 0, loc).AddDate(0, 0, -keep20LeadDays)
	we := ws.AddDate(0, 0, 20)
	controller := strings.Join([]string{
		`{"type":"meta","bucket":"stoarama","unmapped":"protect","keep_everything_stream_ids":[20]}`,
		`{"type":"stream_window","stream_id":10,"timezone":"Asia/Seoul","start_utc":"` + ws.UTC().Format(time.RFC3339) + `","end_utc_exclusive":"` + we.UTC().Format(time.RFC3339) + `"}`,
		`{"type":"stream_window","stream_id":20,"timezone":"UTC","start_utc":"` + ws.UTC().Format(time.RFC3339) + `","end_utc_exclusive":"` + we.UTC().Format(time.RFC3339) + `"}`,
	}, "\n") + "\n"
	f.files.controller = writeFile(t, dir, "controller.jsonl", controller)
	f.addIdentities(t, fmt.Sprintf("raw\t%s\t10\t%d\t%d\t100\tf\t0\ta_folder\t1", key, start.Unix(), end.Unix()))
	verified := time.Now().UTC().Add(-time.Hour).Truncate(time.Second).Format(time.RFC3339)
	appendNAS(t, f.files.nasKeep20, nasReceipt{RelativePath: nasPath(key), Size: 100, VerifiedAt: verified})
	appendSurvivor(t, f.files.survivors, survivorRow{Key: key,
		Survivor: survivorRef{Store: "nas", RelativePath: nasPath(key), Size: 100, Kind: "same"}})
	appendReceipt(t, f.files.candidateReceipts, candidateReceipt{Key: key, Size: 100, ETag: "e", Source: "catalog"})
	f.files.best14Coverage = writeFile(t, dir, "coverage.tsv", fmt.Sprintf("%s\t100\t%s\t500\n", key, inventCover))
	// The ends are complete; the day the clip runs through is not.
	f.files.best14CompleteDays = writeFile(t, dir, "days.tsv", "10\t2026-09-05\n10\t2026-09-07\n")
	f.setKeep(t,
		keepObject{Key: inventCover, Size: 500, SHA256: shaOf(inventCover), ETag: "cover-etag", Source: "served"},
		keepObject{Key: f.ke, Size: 106, SHA256: shaOf(f.ke), ETag: keETag, Source: "ke-serve"})
	f.files.refuseKeys = []string{writeRefuse(t, dir, "refuse.tsv", f.ke)}
	f.files.refusePrevious = f.files.refuseKeys[0]

	r, err := f.files.load()
	if err != nil {
		t.Fatal(err)
	}
	adm, err := loadAdmission(newInputSet(), f.files)
	if err != nil {
		t.Fatal(err)
	}
	failure := adm.best14DayFailure(r, r.Identities[key])
	if failure == nil || failure.class != protectBest14DayIncomplete || !strings.Contains(failure.detail, "2026-09-06") {
		t.Fatalf("the clip's middle local day must fail the gate, got %+v", failure)
	}
	// And the batch boundary refuses the candidate for it.
	r.Outputs = map[string]int64{inventCover: 500}
	if c, held := adm.admit(r, object{Key: key, Size: 100, ETag: "e", MTime: w0}, deleteBest14RawStitched); !held {
		t.Fatalf("an incomplete middle day must hold the candidate, got %s", c)
	}
}

// TestInventoryDerivedIdentityNeverDeletesGateless proves a key carrying a
// derived identity is judged by the inventory gates wherever its inferred
// interval falls: a direct row puts it outside the keep-20 window, the derived
// row puts it inside a best-14 window, and neither an R2 survivor nor a served
// cover admits it - the rules carry no complete-days ledger to prove that
// inferred day, so the key is protected as protect_inventory_derived_identity.
func TestInventoryDerivedIdentityNeverDeletesGateless(t *testing.T) {
	const derivedKey = "managed/acct-47/a_folder/derived.mp4"
	out := w0 - 30*day
	f := newInventoryFixture(t, nil)
	dir := t.TempDir()
	// The direct catalog row is a month outside the window; only the derived row
	// places the key in the best-14 window of its stream.
	f.addIdentities(t, fmt.Sprintf("raw\t%s\t10\t%d\t%d\t100\tf\t0\ta_folder\t1", derivedKey, out, out+60))
	f.files.derived = writeFile(t, dir, "derived.tsv",
		fmt.Sprintf("raw\t%s\t10\t%d\t%d\t100\tf\t0\ta_folder\t1", derivedKey, w0+4*day, w0+4*day+60))
	f.probe = derivedKey
	verified := time.Now().UTC().Add(-time.Hour).Truncate(time.Second).Format(time.RFC3339)
	appendNAS(t, f.files.nasKeep20, nasReceipt{RelativePath: nasPath(derivedKey), Size: 100, VerifiedAt: verified})
	appendSurvivor(t, f.files.survivors, survivorRow{Key: derivedKey, Survivor: survivorRef{
		Store: "r2", Key: inventCover, Size: 500, Kind: "cover"}})
	appendReceipt(t, f.files.candidateReceipts, candidateReceipt{Key: derivedKey, Size: 100, ETag: "e", Source: "catalog"})
	f.files.best14Coverage = writeFile(t, dir, "coverage.tsv",
		fmt.Sprintf("%s\t100\t%s\t500\n", derivedKey, inventCover))
	f.files.best14CompleteDays = writeFile(t, dir, "days.tsv", "10\t2026-09-05\n")
	f.files.refuseKeys = []string{writeRefuse(t, dir, "refuse.tsv", f.ke)}
	f.files.refusePrevious = f.files.refuseKeys[0]
	f.setKeep(t, keepObject{Key: inventCover, Size: 500, SHA256: shaOf(inventCover), ETag: "cover-etag", Source: "served"},
		keepObject{Key: f.ke, Size: 106, SHA256: shaOf(f.ke), ETag: keETag, Source: "ke-serve"})

	r, err := f.files.load()
	if err != nil {
		t.Fatal(err)
	}
	// The direct rows alone say outside the keep-20 window, so the rules alone
	// would call this an ordinary outside-window delete.
	if r.inKeep20Window(r.Identities[derivedKey]) {
		t.Fatal("the direct row is outside every window in this fixture")
	}
	if c, _, held := r.inventoryWindowGate(object{Key: derivedKey, Size: 100, MTime: w0}, r.Identities[derivedKey]); !held || c != protectInventoryDerivedIdentity {
		t.Fatalf("a derived best-14 key must be held by the gate, got %s %v", c, held)
	}
	adm, err := loadAdmission(newInputSet(), f.files)
	if err != nil {
		t.Fatal(err)
	}
	// Neither the R2 cover survivor nor its keep row admits it.
	if c, held := adm.admit(r, object{Key: derivedKey, Size: 100, ETag: "e", MTime: w0}, deleteRawOutsideWindow); !held || c != protectInventoryDerivedIdentity {
		t.Fatalf("an R2 survivor must not admit a derived key, got %s %v", c, held)
	}

	listing := inventoryBench()
	listing[derivedKey] = 100
	got, reason, _, all := inventoryPlanAll(t, f, listing)
	if got != protectInventoryDerivedIdentity || all[derivedKey].deletes() {
		t.Fatalf("a derived best-14 key must be protected, got %s (%s)", got, reason)
	}
	fresh, summaryPath, manifest, _ := f.planWith(t, listing)
	fake := newFakeStore("stoarama", map[string]fakeObject{
		inventInWindow: {100, "e"}, inventOutWindow: {200, "e"}, derivedKey: {100, "e"},
		f.ke: {106, keETag}, inventCover: {500, "cover-etag"}})
	if _, err := f.deleteAgainst(t, fake, fresh, summaryPath, manifest); err != nil {
		t.Fatalf("delete: %v", err)
	}
	if !fake.keeps(derivedKey) {
		t.Fatal("a derived identity must stay in R2")
	}
}

// TestInventoryDerivedIdentityPassesWithOwnRow proves the gate does not hold a
// derived key that passes it: outside every best-14 window, with its own exact
// NAS inventory row at the listed size and no later mutation, every identity
// passes, so the key deletes exactly as a catalogued one does.
func TestInventoryDerivedIdentityPassesWithOwnRow(t *testing.T) {
	const derivedKey = "managed/acct-47/a_folder/derived-ok.mp4"
	f := newInventoryFixture(t, nil)
	dir := t.TempDir()
	out := w0 - 30*day
	f.addIdentities(t, fmt.Sprintf("raw\t%s\t10\t%d\t%d\t100\tf\t0\ta_folder\t1", derivedKey, out, out+60))
	// Inside the keep-20 window but in its first three days, before best-14.
	f.files.derived = writeFile(t, dir, "derived.tsv",
		fmt.Sprintf("raw\t%s\t10\t%d\t%d\t100\tf\t0\ta_folder\t1", derivedKey, w0+day, w0+day+60))
	f.probe = derivedKey
	verified := time.Now().UTC().Add(-time.Hour).Truncate(time.Second).Format(time.RFC3339)
	appendNAS(t, f.files.nasKeep20, nasReceipt{RelativePath: nasPath(derivedKey), Size: 100, VerifiedAt: verified})
	appendSurvivor(t, f.files.survivors, survivorRow{Key: derivedKey, Survivor: survivorRef{
		Store: "nas", RelativePath: nasPath(derivedKey), Size: 100, Kind: "same"}})
	appendReceipt(t, f.files.candidateReceipts, candidateReceipt{Key: derivedKey, Size: 100, ETag: "e", Source: "catalog"})
	f.files.refuseKeys = []string{writeRefuse(t, dir, "refuse.tsv", f.ke)}
	f.files.refusePrevious = f.files.refuseKeys[0]
	f.setKeep(t, keepObject{Key: f.ke, Size: 106, SHA256: shaOf(f.ke), ETag: keETag, Source: "ke-serve"})

	r, err := f.files.load()
	if err != nil {
		t.Fatal(err)
	}
	if _, _, held := r.inventoryWindowGate(object{Key: derivedKey, Size: 100, MTime: w0}, r.Identities[derivedKey]); held {
		t.Fatal("every identity passes: own row exact, no identity in a best-14 window")
	}
	adm, err := loadAdmission(newInputSet(), f.files)
	if err != nil {
		t.Fatal(err)
	}
	if c, held := adm.admit(r, object{Key: derivedKey, Size: 100, ETag: "e", MTime: w0}, deleteWindowOnNAS); held {
		t.Fatalf("a passing derived key must admit, got %s", c)
	}
	if err := checkInventoryOwnRows(r, adm, []manifestRow{{Key: derivedKey, Size: 100, ETag: "e",
		MTime: w0, Class: deleteWindowOnNAS}}); err != nil {
		t.Fatalf("the batch boundary must pass a derived key that passes the gates: %v", err)
	}
}

// TestInventoryCoveredBest14NeedsEvidenceFirst proves a covered best-14 raw does
// not leave R2 before the own-NAS-row and staleness facts are proved: a covering
// output, a served keep row and complete days are not enough when the candidate
// has no own inventory row, or when its R2 object changed after that row's
// readback, or when a mutation of its own path is as new as the readback.
func TestInventoryCoveredBest14NeedsEvidenceFirst(t *testing.T) {
	for name, mutate := range map[string]func(t *testing.T, f *inventoryFixture){
		"no own row": func(t *testing.T, f *inventoryFixture) {
			writeJSONL(t, f.files.nasKeep20,
				nasReceipt{RelativePath: nasPath(inventInWindow), Size: 100, VerifiedAt: time.Now().UTC().Add(-time.Hour).Truncate(time.Second).Format(time.RFC3339)})
		},
		"r2 object changed after verify": func(t *testing.T, f *inventoryFixture) {
			// The row was read a day before the listing's own mtime, so the
			// object R2 holds is not the bytes that readback saw.
			writeJSONL(t, f.files.nasKeep20,
				nasReceipt{RelativePath: nasPath(inventInWindow), Size: 100, VerifiedAt: time.Now().UTC().Add(-time.Hour).Truncate(time.Second).Format(time.RFC3339)},
				nasReceipt{RelativePath: nasPath(inventBest14), Size: 100, VerifiedAt: time.Unix(w0-day, 0).UTC().Format(time.RFC3339)})
		},
		"mutation at the verify": func(t *testing.T, f *inventoryFixture) {
			verified := time.Now().UTC().Add(-time.Hour).Truncate(time.Second)
			writeJSONL(t, f.files.nasKeep20,
				nasReceipt{RelativePath: nasPath(inventInWindow), Size: 100, VerifiedAt: verified.Format(time.RFC3339)},
				nasReceipt{RelativePath: nasPath(inventBest14), Size: 100, VerifiedAt: verified.Format(time.RFC3339)})
			f.files.nasMutations = writeFile(t, t.TempDir(), "nas-mutations.tsv",
				nasPath(inventBest14)+"\t"+verified.Format(time.RFC3339)+"\n")
		},
	} {
		t.Run(name, func(t *testing.T) {
			f := best14InventoryFixture(t)
			dir := t.TempDir()
			mutate(t, f)
			f.files.refuseKeys = []string{writeRefuse(t, dir, "refuse.tsv", f.ke)}
			f.files.refusePrevious = f.files.refuseKeys[0]
			got, reason, _, all := inventoryPlanAll(t, f, inventoryBench())
			if got.deletes() || all[inventBest14].deletes() {
				t.Fatalf("a covered best-14 raw must not delete before its evidence, got %s (%s)", got, reason)
			}
			fresh, summaryPath, manifest, _ := f.planWith(t, inventoryBench())
			fake := newFakeStore("stoarama", map[string]fakeObject{
				inventInWindow: {100, "e"}, inventBest14: {100, "e"}, inventOutWindow: {200, "e"},
				f.ke: {106, keETag}, inventCover: {500, "cover-etag"}})
			if _, err := f.deleteAgainst(t, fake, fresh, summaryPath, manifest); err != nil {
				t.Fatalf("delete: %v", err)
			}
			if !fake.keeps(inventBest14) {
				t.Fatal("a covered best-14 raw without its own evidence must stay in R2")
			}
		})
	}
}
