package main

import (
	"context"
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"
)

// The lineage basis's world: one in-window old-generation joined output whose
// own NAS row cannot exist, two source raws whose NAS rows can, and the pinned
// old-generation list under the retirement acknowledgement.
const (
	lineageOut  = "joined/goodplus-20260821-generation-1/objects/old.mp4"
	lineageSrcA = "managed/acct-47/a_folder/src-a.mp4"
	lineageSrcB = "managed/acct-47/a_folder/src-b.mp4"
)

// lineageFixture is the inventory world plus the lineage proof's own inputs.
type lineageFixture struct {
	*admissionFixture
	dir      string
	verified time.Time
}

// lineageJSON renders one --lineage row.
func lineageJSON(key string, size int64, pairs ...any) string {
	srcs := &strings.Builder{}
	srcs.WriteString("[")
	for i := 0; i+1 < len(pairs); i += 2 {
		if i > 0 {
			srcs.WriteString(",")
		}
		fmt.Fprintf(srcs, `{"key":%q,"size":%d}`, pairs[i], pairs[i+1])
	}
	srcs.WriteString("]")
	return fmt.Sprintf(`{"key":%q,"size":%d,"sources":%s}`+"\n", key, size, srcs.String())
}

// newLineageFixture builds a world in which only the lineage proof admits the
// output: every source raw is on the NAS at its listed size, no mutation touches
// either path, and the output itself has no NAS row and no survivor row.
func newLineageFixture(t *testing.T, mutate func(*lineageFixture)) *lineageFixture {
	t.Helper()
	a := newAdmissionFixture(t)
	f := &lineageFixture{admissionFixture: a, dir: t.TempDir()}
	// The output is a direct catalog collated row on day two of the window: in
	// the keep-20 window, outside the best-14 one.
	a.addIdentities(t, fmt.Sprintf("col\t%s\t10\t%d\t%d\t900\tf\t0\ta_folder\t1", lineageOut, w0+day, w0+day+3600))
	appendDBProtect(t, a.files.dbProtect, "page_link\t"+lineageOut)
	// Its two inputs are direct catalog raws of the same non-KE stream.
	a.addIdentities(t, fmt.Sprintf("raw\t%s\t10\t%d\t%d\t40\tf\t0\ta_folder\t1", lineageSrcA, w0+day, w0+day+1800))
	a.addIdentities(t, fmt.Sprintf("raw\t%s\t10\t%d\t%d\t60\tf\t0\ta_folder\t1", lineageSrcB, w0+day+1800, w0+day+3600))
	f.verified = time.Now().UTC().Add(-time.Hour).Truncate(time.Second)
	writeJSONL(t, a.files.nasKeep20,
		nasReceipt{RelativePath: nasPath(lineageSrcA), Size: 40, VerifiedAt: f.verified.Format(time.RFC3339)},
		nasReceipt{RelativePath: nasPath(lineageSrcB), Size: 60, VerifiedAt: f.verified.Format(time.RFC3339)})
	// The output is not duplicated on the NAS, so it carries no survivor row.
	writeJSONL(t, a.files.survivors)
	writeJSONL(t, a.files.candidateReceipts, candidateReceipt{Key: lineageOut, Size: 900, ETag: "e", Source: "catalog"})
	a.files.nasMutations = writeFile(t, f.dir, "nas-mutations.tsv", "")
	a.files.best14CompleteDays = writeFile(t, f.dir, "complete-days.tsv", "10\t2026-09-02\n")
	a.files.nasSurvivorBasis = basisInventory
	a.files.oldGenerationKeys = []string{writeOldGeneration(t, f.dir, "oldgen.jsonl",
		oldGenerationRow{Key: lineageOut, Size: 900, Generation: oldGen})}
	a.files.currentGenerations = liveGen + "," + rollbackGen
	a.files.retireWithoutSurvivor = oldGenerationBasis
	a.files.lineage = writeFile(t, f.dir, "lineage.jsonl", lineageJSON(lineageOut, 900, lineageSrcA, 40, lineageSrcB, 60))
	// The output is on the live roster today through its page_link row, so it is
	// released exactly as the old-generation case releases it: named by the
	// pinned release list, absent from the current roster, still in the previous.
	a.files.refuseKeys = []string{writeRefuse(t, f.dir, "refuse.tsv", a.ke)}
	a.files.refusePrevious = writeRefuse(t, f.dir, "refuse-previous.tsv", a.ke, lineageOut)
	a.files.refuseRelease = []string{writeFile(t, f.dir, "release.txt", lineageOut+"\n")}
	if mutate != nil {
		mutate(f)
	}
	return f
}

// lineageArgs renders the lineage run's flags on top of the shared ones.
func (f *lineageFixture) lineageArgs() []string {
	out := append([]string{}, f.ruleFlags()...)
	for _, kv := range [][2]string{
		{"--nas-survivor-basis", f.files.nasSurvivorBasis},
		{"--nas-mutations", f.files.nasMutations},
		{"--best14-complete-days", f.files.best14CompleteDays},
		{"--lineage", f.files.lineage},
		{"--best14-coverage", f.files.best14Coverage},
		{"--served", f.files.served},
	} {
		if kv[1] != "" {
			out = append(out, kv[0], kv[1])
		}
	}
	return out
}

// lineageBench is a listing holding the output and the two fixture keys.
func lineageBench() map[string]int64 {
	return map[string]int64{lineageOut: 900, "managed/acct-47/ke_folder/x.mp4": 106, "managed/acct-47/a_folder/old.mp4": 100}
}

// assertRulesProtect proves the rules alone keep the output out of a delete
// class, whatever admission would add.
func assertRulesProtect(t *testing.T, f *lineageFixture, want class) {
	t.Helper()
	r, err := f.files.load()
	if err != nil {
		t.Fatal(err)
	}
	if got, reason := r.decide(object{Key: lineageOut, Size: 900, MTime: w0}); got != want {
		t.Fatalf("want %s, got %s (%s)", want, got, reason)
	}
}

// planErr runs the plan and returns its refusal, for the release proofs that
// refuse before any decision.
func planErr(t *testing.T, f *lineageFixture) (summary, error) {
	t.Helper()
	dir := t.TempDir()
	rows := &strings.Builder{}
	for k, v := range lineageBench() {
		fmt.Fprintf(rows, "%s\t%d\t%s\t%d\n", k, v, f.etagOf(k), w0)
	}
	snap := writeFile(t, dir, "snapshot.tsv", rows.String())
	return summary{}, runPlan(append([]string{"--snapshot", snap, "--out", filepath.Join(dir, "plan")}, f.lineageArgs()...))
}

// lineagePlanAll plans a listing and returns every classified row plus the
// summary.
func lineagePlanAll(t *testing.T, f *lineageFixture, listing map[string]int64) (map[string]class, map[string]string, summary) {
	t.Helper()
	dir := t.TempDir()
	rows := &strings.Builder{}
	for k, v := range listing {
		fmt.Fprintf(rows, "%s\t%d\t%s\t%d\n", k, v, f.etagOf(k), w0)
	}
	snap := writeFile(t, dir, "snapshot.tsv", rows.String())
	out := filepath.Join(dir, "plan")
	if err := runPlan(append([]string{"--snapshot", snap, "--out", out}, f.lineageArgs()...)); err != nil {
		t.Fatalf("plan: %v", err)
	}
	var sum summary
	raw, err := os.ReadFile(filepath.Join(out, "summary.json"))
	if err != nil {
		t.Fatal(err)
	}
	if err := json.Unmarshal(raw, &sum); err != nil {
		t.Fatal(err)
	}
	all, reasons := map[string]class{}, map[string]string{}
	eachFileLine(t, filepath.Join(out, "classified.tsv"), func(line string) error {
		c := strings.Split(line, "\t")
		all[c[0]], reasons[c[0]] = class(c[2]), c[3]
		return nil
	})
	return all, reasons, sum
}

// planWith writes a fresh listing and runs the plan, returning its paths.
func (f *lineageFixture) planWith(t *testing.T, listing map[string]int64) (fresh, summaryPath, manifest string) {
	t.Helper()
	dir := t.TempDir()
	rows := &strings.Builder{}
	for k, v := range listing {
		fmt.Fprintf(rows, "%s\t%d\t%s\t%d\n", k, v, f.etagOf(k), w0)
	}
	fresh = writeFile(t, dir, "snapshot.tsv", rows.String())
	out := filepath.Join(dir, "plan")
	if err := runPlan(append([]string{"--snapshot", fresh, "--out", out}, f.lineageArgs()...)); err != nil {
		t.Fatalf("plan: %v", err)
	}
	return fresh, filepath.Join(out, "summary.json"), filepath.Join(out, "delete-manifest.jsonl")
}

// lineageDelete drives runDelete with the fake store.
func (f *lineageFixture) lineageDelete(t *testing.T, fake *fakeStore, fresh, summaryPath, manifest string) (string, error) {
	t.Helper()
	ledger := filepath.Join(t.TempDir(), "ledger.jsonl")
	prev := newObjectStore
	newObjectStore = func(_ repairScopeProof) (objectStore, error) { return fake, nil }
	t.Cleanup(func() { newObjectStore = prev })
	args := append([]string{"--manifest", manifest, "--summary", summaryPath, "--fresh-listing", fresh,
		"--expected-sha256", mustSHA(t, manifest), "--expected-summary-sha256", mustSHA(t, summaryPath),
		"--ledger", ledger}, f.lineageArgs()...)
	return ledger, runDelete(context.Background(), args)
}

// TestLineageDeletesOldGenerationJoinedOutput proves the new basis end to end:
// an in-window old-generation joined output whose sources are all on the NAS
// plans to the lineage class, carries no survivor, and deletes.
func TestLineageDeletesOldGenerationJoinedOutput(t *testing.T) {
	f := newLineageFixture(t, nil)
	all, reasons, sum := lineagePlanAll(t, f, lineageBench())
	if got := all[lineageOut]; got != deleteWindow20dLineageOnNAS {
		t.Fatalf("want %s, got %s (%s) (%+v)", deleteWindow20dLineageOnNAS, got, reasons[lineageOut], sum.ByClass)
	}
	if !strings.HasPrefix(reasons[lineageOut], "lineage_on_nas:") {
		t.Fatalf("a lineage delete must carry its reason, got %q", reasons[lineageOut])
	}
	if sum.Delete.Objects != 1 || sum.ByClass[deleteWindow20dLineageOnNAS] == nil {
		t.Fatalf("only the lineage output may delete, got %+v (%+v)", sum.Delete, sum.ByClass)
	}
	fresh, summaryPath, manifest := f.planWith(t, lineageBench())
	raw, err := os.ReadFile(manifest)
	if err != nil {
		t.Fatal(err)
	}
	var row manifestRow
	if err := json.Unmarshal([]byte(strings.TrimSpace(string(raw))), &row); err != nil {
		t.Fatal(err)
	}
	if row.Key != lineageOut || row.Class != deleteWindow20dLineageOnNAS || row.Survivor != nil || row.SHA256 != "" {
		t.Fatalf("a lineage row must name no survivor and no checksum: %+v", row)
	}
	fake := newFakeStore("stoarama", map[string]fakeObject{
		lineageOut: {900, "e"}, f.ke: {106, keETag}, f.cand: {100, "e"}})
	ledger, err := f.lineageDelete(t, fake, fresh, summaryPath, manifest)
	if err != nil {
		t.Fatalf("a proven lineage row must delete: %v", err)
	}
	if fake.deleteCount() != 1 || !fake.keeps(f.ke) || fake.keeps(lineageOut) {
		t.Fatalf("want exactly the lineage output deleted, got %d", fake.deleteCount())
	}
	header, rows := ledgerRows(t, ledger)
	if header.LineageSHA256 == "" || header.LineageKeys != 1 || header.NASSurvivorBasis != basisInventory {
		t.Fatalf("the header must pin the lineage rows: %+v", header)
	}
	if len(rows) != 1 || rows[0].Key != lineageOut || rows[0].Outcome != outcomeDeleted {
		t.Fatalf("want the lineage output deleted, got %+v", rows)
	}
}

// TestLineageAbsentIsTodaysPlan proves the flag changes nothing on its own:
// without --lineage the output is held by today's own-row gate, the manifest is
// empty, and no lineage pin appears in the summary.
func TestLineageAbsentIsTodaysPlan(t *testing.T) {
	f := newLineageFixture(t, func(f *lineageFixture) { f.files.lineage = "" })
	all, _, sum := lineagePlanAll(t, f, lineageBench())
	if got := all[lineageOut]; got != protectWindowNotOnNAS {
		t.Fatalf("without --lineage the output keeps today's window protection, got %s", got)
	}
	if sum.Delete.Objects != 0 {
		t.Fatalf("nothing may delete without the proof, got %+v", sum.Delete)
	}
	if _, ok := sum.Inputs["lineage"]; ok {
		t.Fatalf("a run without --lineage must pin no lineage input: %v", sortedKeysOf(sum.Inputs))
	}
	// Adding the row changes that one output and no other key's decision.
	with := newLineageFixture(t, nil)
	withAll, _, _ := lineagePlanAll(t, with, lineageBench())
	for key, c := range all {
		if key == lineageOut {
			continue
		}
		if withAll[key] != c {
			t.Fatalf("%s changed with --lineage: %s then %s", key, c, withAll[key])
		}
	}
}

// TestLineageSourceFactsProtect proves each source fact: a missing row, a size
// mismatch, a mutation at or after the readback, and an unparseable readback all
// protect the output with their own reason, and nothing falls through.
func TestLineageSourceFactsProtect(t *testing.T) {
	cases := map[string]struct {
		mutate func(*lineageFixture)
		want   string
	}{
		"missing source row": {func(f *lineageFixture) {
			writeJSONL(t, f.files.nasKeep20,
				nasReceipt{RelativePath: nasPath(lineageSrcA), Size: 40, VerifiedAt: f.verified.Format(time.RFC3339)})
		}, lineageSourceRowMissing},
		"source size differs": {func(f *lineageFixture) {
			writeJSONL(t, f.files.nasKeep20,
				nasReceipt{RelativePath: nasPath(lineageSrcA), Size: 40, VerifiedAt: f.verified.Format(time.RFC3339)},
				nasReceipt{RelativePath: nasPath(lineageSrcB), Size: 61, VerifiedAt: f.verified.Format(time.RFC3339)})
		}, lineageSourceSizeDiffers},
		"mutation at the readback": {func(f *lineageFixture) {
			f.files.nasMutations = writeFile(t, f.dir, "nas-mutations.tsv",
				nasPath(lineageSrcA)+"\t"+f.verified.Format(time.RFC3339)+"\n")
		}, lineageSourceMutated},
		"mutation after the readback": {func(f *lineageFixture) {
			f.files.nasMutations = writeFile(t, f.dir, "nas-mutations.tsv",
				nasPath(lineageSrcB)+"\t"+f.verified.Add(time.Minute).Format(time.RFC3339)+"\n")
		}, lineageSourceMutated},
		"output size differs": {func(f *lineageFixture) {
			f.files.lineage = writeFile(t, f.dir, "lineage.jsonl", lineageJSON(lineageOut, 899, lineageSrcA, 40, lineageSrcB, 60))
		}, lineageSizeDiffers},
	}
	for name, tc := range cases {
		t.Run(name, func(t *testing.T) {
			f := newLineageFixture(t, tc.mutate)
			all, reasons, sum := lineagePlanAll(t, f, lineageBench())
			if got := all[lineageOut]; got != protectLineageUnproven {
				t.Fatalf("%s must protect, got %s (%s)", name, got, reasons[lineageOut])
			}
			if reasons[lineageOut] != tc.want {
				t.Fatalf("%s: want reason %s, got %s", name, tc.want, reasons[lineageOut])
			}
			if sum.Delete.Objects != 0 {
				t.Fatalf("%s: nothing may delete, got %+v", name, sum.Delete)
			}
		})
	}
}

// TestLineageUnparseableReadbackProtects proves an unreadable verified_at can
// never stand as the source proof: the rules protect with their own reason, and
// the loader refuses the file outright because every later proof would read it
// as absent.
func TestLineageUnparseableReadbackProtects(t *testing.T) {
	f := newLineageFixture(t, nil)
	r, err := f.files.load()
	if err != nil {
		t.Fatal(err)
	}
	// The loader refuses a bad verified_at, so the rules are shown the same row
	// a plan would see if it reached them: the reason must be its own.
	r.NASByKey = map[string]nasReceipt{lineageSrcA: {RelativePath: nasPath(lineageSrcA), Size: 40, VerifiedAt: "not a time"},
		lineageSrcB: {RelativePath: nasPath(lineageSrcB), Size: 60, VerifiedAt: f.verified.Format(time.RFC3339)}}
	if c, reason := r.decide(object{Key: lineageOut, Size: 900, MTime: w0}); c != protectLineageUnproven || reason != lineageSourceVerifiedInvalid {
		t.Fatalf("want %s (%s), got %s (%s)", protectLineageUnproven, lineageSourceVerifiedInvalid, c, reason)
	}
	// A file carrying that row refuses the run before any decision.
	g := newLineageFixture(t, func(f *lineageFixture) {
		writeJSONL(t, f.files.nasKeep20,
			nasReceipt{RelativePath: nasPath(lineageSrcA), Size: 40, VerifiedAt: "not a time"},
			nasReceipt{RelativePath: nasPath(lineageSrcB), Size: 60, VerifiedAt: f.verified.Format(time.RFC3339)})
	})
	if _, err := loadAdmission(newInputSet(), g.files); err == nil {
		t.Fatal("an unparseable verified_at must refuse the run")
	}
}

// TestLineageEveryOtherHoldStillProtects proves only the roster page_link row is
// released: a Keep Everything stream, a K row, a served key, a recent write, a
// key outside the old-generation list and a raw-kind key all stay.
func TestLineageEveryOtherHoldStillProtects(t *testing.T) {
	t.Run("keep everything stream", func(t *testing.T) {
		f := newLineageFixture(t, func(f *lineageFixture) {
			f.addIdentities(t, fmt.Sprintf("col\t%s\t20\t%d\t%d\t900\tf\t0\tke_folder\t1", lineageOut, w0+day, w0+day+3600))
		})
		all, _, sum := lineagePlanAll(t, f, lineageBench())
		if got := all[lineageOut]; got != protectKeepEverything || sum.Delete.Objects != 0 {
			t.Fatalf("a KE stream must stay, got %s %+v", got, sum.Delete)
		}
	})
	t.Run("key in K", func(t *testing.T) {
		f := newLineageFixture(t, func(f *lineageFixture) {
			writeJSONL(t, f.files.keep[0],
				keepObject{Key: f.cover, Size: 400, SHA256: shaOf(f.cover), ETag: coverETag, Source: "ke-cover",
					Covers: []coverRef{{Key: f.cand, Size: 100, SHA256: shaOf(f.cand)}}},
				keepObject{Key: f.ke, Size: 106, SHA256: shaOf(f.ke), ETag: keETag, Source: "ke-serve"},
				keepObject{Key: lineageOut, Size: 900, SHA256: shaOf(lineageOut), ETag: "e", Source: "served"})
			f.files.keepPrevious = f.files.keep[0]
			f.files.keepSources = "ke-cover,ke-serve,served"
		})
		// A K row can never be released: the plan refuses the release before any
		// decision, "a generation registry may contain it".
		if _, err := planErr(t, f); err == nil || !strings.Contains(err.Error(), "is a keep-list row") {
			t.Fatalf("a released K row must refuse, got %v", err)
		}
	})
	t.Run("served key", func(t *testing.T) {
		f := newLineageFixture(t, func(f *lineageFixture) {
			f.files.served = writeFile(t, f.dir, "served.txt", lineageOut+"\n")
		})
		all, _, sum := lineagePlanAll(t, f, lineageBench())
		if got := all[lineageOut]; got != protectLiveSite || sum.Delete.Objects != 0 {
			t.Fatalf("a served key must stay, got %s %+v", got, sum.Delete)
		}
	})
	t.Run("recent write", func(t *testing.T) {
		f := newLineageFixture(t, nil)
		dir := t.TempDir()
		rows := &strings.Builder{}
		for k, v := range lineageBench() {
			mtime := w0
			if k == lineageOut {
				mtime = time.Now().Unix()
			}
			fmt.Fprintf(rows, "%s\t%d\t%s\t%d\n", k, v, f.etagOf(k), mtime)
		}
		snap := writeFile(t, dir, "snapshot.tsv", rows.String())
		out := filepath.Join(dir, "plan")
		if err := runPlan(append([]string{"--snapshot", snap, "--out", out}, f.lineageArgs()...)); err != nil {
			t.Fatal(err)
		}
		var sum summary
		raw, _ := os.ReadFile(filepath.Join(out, "summary.json"))
		if err := json.Unmarshal(raw, &sum); err != nil {
			t.Fatal(err)
		}
		all, _, _ := func() (map[string]class, map[string]string, summary) {
			m, r := map[string]class{}, map[string]string{}
			eachFileLine(t, filepath.Join(out, "classified.tsv"), func(line string) error {
				c := strings.Split(line, "\t")
				m[c[0]], r[c[0]] = class(c[2]), c[3]
				return nil
			})
			return m, r, sum
		}()
		if got := all[lineageOut]; got != protectRecentWrite || sum.Delete.Objects != 0 {
			t.Fatalf("a recent write must stay, got %s %+v", got, sum.Delete)
		}
	})
	t.Run("not old generation", func(t *testing.T) {
		f := newLineageFixture(t, func(f *lineageFixture) {
			f.files.oldGenerationKeys = []string{writeOldGeneration(t, f.dir, "oldgen-other.jsonl",
				oldGenerationRow{Key: "joined/other/objects/elsewhere.mp4", Size: 1, Generation: oldGen})}
		})
		assertRulesProtect(t, f, protectLiveSite)
		if _, err := planErr(t, f); err == nil || !strings.Contains(err.Error(), "named by no --old-generation-keys row") {
			t.Fatalf("a key outside the old-generation list can never be released, got %v", err)
		}
	})
	t.Run("retire acknowledgement missing", func(t *testing.T) {
		f := newLineageFixture(t, func(f *lineageFixture) { f.files.retireWithoutSurvivor = "" })
		// The release still validates (the old-generation row is what it names),
		// but without the acknowledgement the roster page_link row holds as
		// today: the output stays and nothing deletes.
		assertRulesProtect(t, f, protectLiveSite)
		all, _, sum := lineagePlanAll(t, f, lineageBench())
		if got := all[lineageOut]; got != protectLiveSite || sum.Delete.Objects != 0 {
			t.Fatalf("without the retirement acknowledgement the page_link holds, got %s %+v", got, sum.Delete)
		}
	})
	t.Run("stitch closure", func(t *testing.T) {
		f := newLineageFixture(t, func(f *lineageFixture) {
			addRow(t, f.files.closure, "window_output_input\t"+lineageOut)
		})
		all, _, sum := lineagePlanAll(t, f, lineageBench())
		if got := all[lineageOut]; got != protectStitchClosure || sum.Delete.Objects != 0 {
			t.Fatalf("a stitch-closure key must stay, got %s %+v", got, sum.Delete)
		}
	})
	t.Run("in-window output closure row", func(t *testing.T) {
		// The closure names this output only because its inputs are in the
		// window: the lineage proof is exactly that those inputs are on the NAS.
		f := newLineageFixture(t, func(f *lineageFixture) {
			addRow(t, f.files.closure, "output_window_input\t"+lineageOut)
		})
		all, _, sum := lineagePlanAll(t, f, lineageBench())
		if got := all[lineageOut]; got != deleteWindow20dLineageOnNAS || sum.Delete.Objects != 1 {
			t.Fatalf("an output_window_input row alone must not hold a proven lineage output, got %s %+v", got, sum.Delete)
		}
		// Without --lineage the same row still holds it like any other window key.
		g := newLineageFixture(t, func(f *lineageFixture) {
			addRow(t, f.files.closure, "output_window_input\t"+lineageOut)
			f.files.lineage = ""
		})
		all, _, sum = lineagePlanAll(t, g, lineageBench())
		if all[lineageOut].deletes() || sum.Delete.Objects != 0 {
			t.Fatalf("without the lineage proof the output stays, got %s %+v", all[lineageOut], sum.Delete)
		}
	})
	t.Run("unknown closure kind refuses", func(t *testing.T) {
		f := newLineageFixture(t, func(f *lineageFixture) {
			addRow(t, f.files.closure, "some_new_kind\t"+lineageOut)
		})
		if _, err := f.files.load(); err == nil || !strings.Contains(err.Error(), "unknown closure row kind") {
			t.Fatalf("an unknown closure kind must refuse, got %v", err)
		}
	})
	t.Run("unreleased controller prefix", func(t *testing.T) {
		f := newLineageFixture(t, func(f *lineageFixture) {
			addRow(t, f.files.controller,
				`{"type":"prefix","bucket":"stoarama","prefix":"joined/goodplus-20260821-generation-1/","reasons":["delivery_repairs_and_unresolved_stitch_provenance"]}`)
		})
		all, _, sum := lineagePlanAll(t, f, lineageBench())
		if got := all[lineageOut]; got != protectUnclassified || sum.Delete.Objects != 0 {
			t.Fatalf("a key under an unreleased controller prefix must stay, got %s %+v", got, sum.Delete)
		}
	})
	t.Run("source is not a direct catalog raw", func(t *testing.T) {
		for name, line := range map[string]string{
			"absent":     "",
			"collated":   fmt.Sprintf("col\t%s\t10\t%d\t%d\t40\tf\t0\ta_folder\t1", lineageSrcA, w0+day, w0+day+1800),
			"other size": fmt.Sprintf("raw\t%s\t10\t%d\t%d\t41\tf\t0\ta_folder\t1", lineageSrcA, w0+day, w0+day+1800),
		} {
			t.Run(name, func(t *testing.T) {
				f := newLineageFixture(t, func(f *lineageFixture) {
					f.files.identities = writeFile(t, f.dir, "ids-src.tsv", dropLines(t, f.files.identities, lineageSrcA)+line+"\n")
				})
				all, reasons, sum := lineagePlanAll(t, f, lineageBench())
				if got := all[lineageOut]; got != protectLineageUnproven || reasons[lineageOut] != lineageSourceNotCatalogRaw || sum.Delete.Objects != 0 {
					t.Fatalf("a source that is no direct catalog raw must protect, got %s %s %+v", got, reasons[lineageOut], sum.Delete)
				}
			})
		}
	})
	t.Run("keep everything source", func(t *testing.T) {
		// A non-KE output whose inputs include a raw of a Keep Everything stream:
		// that raw is on the NAS at its size, so only the KE rule can keep it.
		const keSrc = "managed/acct-47/ke_folder/src-k.mp4"
		f := newLineageFixture(t, func(f *lineageFixture) {
			f.addIdentities(t, fmt.Sprintf("raw\t%s\t20\t%d\t%d\t30\tf\t0\tke_folder\t1", keSrc, w0+day, w0+day+600))
			addRow(t, f.files.nasKeep20, fmt.Sprintf(`{"relative_path":%q,"size":30,"verified_at":%q}`,
				nasPath(keSrc), f.verified.Format(time.RFC3339)))
			f.files.lineage = writeFile(t, f.dir, "lineage-ke.jsonl",
				lineageJSON(lineageOut, 900, lineageSrcA, 40, lineageSrcB, 60, keSrc, 30))
		})
		r, err := f.files.load()
		if err != nil {
			t.Fatal(err)
		}
		if got, reason := r.decide(object{Key: lineageOut, Size: 900, MTime: w0}); got != protectKeepEverything || reason != lineageSourceKeepEverything {
			t.Fatalf("a Keep Everything source keeps the stitched copy, got %s %s", got, reason)
		}
		all, _, sum := lineagePlanAll(t, f, lineageBench())
		if got := all[lineageOut]; got != protectKeepEverything || sum.Delete.Objects != 0 {
			t.Fatalf("a Keep Everything source keeps the stitched copy, got %s %+v", got, sum.Delete)
		}
	})
	t.Run("raw kind", func(t *testing.T) {
		f := newLineageFixture(t, func(f *lineageFixture) {
			f.files.identities = writeFile(t, f.dir, "ids.tsv",
				fmt.Sprintf("raw\t%s\t10\t%d\t%d\t900\tf\t0\ta_folder\t1\n", lineageOut, w0+day, w0+day+3600)+
					fmt.Sprintf("raw\t%s\t20\t%d\t%d\t106\tf\t0\tke_folder\t1\n", f.ke, w0-30*day, w0-30*day+60)+
					fmt.Sprintf("raw\t%s\t10\t%d\t%d\t100\tf\t0\ta_folder\t1\n", f.cand, w0-30*day, w0-30*day+60))
		})
		all, _, sum := lineagePlanAll(t, f, lineageBench())
		if got := all[lineageOut]; got != protectWindowNotOnNAS || sum.Delete.Objects != 0 {
			t.Fatalf("a raw key is not a joined output, got %s %+v", got, sum.Delete)
		}
	})
}

// TestLineageBest14GateStillApplies proves the best-14 gate #689 applies to
// every delete class also holds a lineage output: an incomplete local day or a
// cover that is no served K row protects it.
func TestLineageBest14GateStillApplies(t *testing.T) {
	inBest14 := func(f *lineageFixture) {
		f.files.identities = writeFile(t, f.dir, "ids.tsv",
			fmt.Sprintf("col\t%s\t10\t%d\t%d\t900\tf\t0\ta_folder\t1\n", lineageOut, w0+4*day, w0+4*day+3600)+
				fmt.Sprintf("raw\t%s\t20\t%d\t%d\t106\tf\t0\tke_folder\t1\n", f.ke, w0-30*day, w0-30*day+60)+
				fmt.Sprintf("raw\t%s\t10\t%d\t%d\t100\tf\t0\ta_folder\t1\n", f.cand, w0-30*day, w0-30*day+60)+
				fmt.Sprintf("raw\t%s\t10\t%d\t%d\t40\tf\t0\ta_folder\t1\n", lineageSrcA, w0+4*day, w0+4*day+1800)+
				fmt.Sprintf("raw\t%s\t10\t%d\t%d\t60\tf\t0\ta_folder\t1\n", lineageSrcB, w0+4*day+1800, w0+4*day+3600))
	}
	t.Run("incomplete day", func(t *testing.T) {
		f := newLineageFixture(t, func(f *lineageFixture) {
			inBest14(f)
			f.files.best14CompleteDays = writeFile(t, f.dir, "complete-days.tsv", "10\t2026-09-02\n")
		})
		all, _, sum := lineagePlanAll(t, f, lineageBench())
		if got := all[lineageOut]; got != protectBest14DayIncomplete || sum.Delete.Objects != 0 {
			t.Fatalf("an incomplete best-14 day must stay, got %s %+v", got, sum.Delete)
		}
	})
	t.Run("no served cover", func(t *testing.T) {
		f := newLineageFixture(t, func(f *lineageFixture) {
			inBest14(f)
			f.files.best14CompleteDays = writeFile(t, f.dir, "complete-days.tsv", "10\t2026-09-05\n")
		})
		all, _, sum := lineagePlanAll(t, f, lineageBench())
		if got := all[lineageOut]; got != protectBest14CoverUnserved || sum.Delete.Objects != 0 {
			t.Fatalf("a cover that is no served K row must stay, got %s %+v", got, sum.Delete)
		}
	})
}

// TestLineageRefusesMalformedRows refuses every row shape that cannot stand as a
// proof: unknown fields, a duplicate output, an empty source list, duplicate
// sources, an empty key and a non-positive size.
func TestLineageRefusesMalformedRows(t *testing.T) {
	cases := map[string]string{
		"unknown field":    `{"key":"a","size":1,"sources":[{"key":"b","size":1}],"extra":1}`,
		"duplicate output": `{"key":"a","size":1,"sources":[{"key":"b","size":1}]}` + "\n" + `{"key":"a","size":1,"sources":[{"key":"b","size":1}]}`,
		"empty sources":    `{"key":"a","size":1,"sources":[]}`,
		"no sources":       `{"key":"a","size":1}`,
		"duplicate source": `{"key":"a","size":1,"sources":[{"key":"b","size":1},{"key":"b","size":1}]}`,
		"empty key":        `{"key":"","size":1,"sources":[{"key":"b","size":1}]}`,
		"empty source key": `{"key":"a","size":1,"sources":[{"key":"","size":1}]}`,
		"zero output size": `{"key":"a","size":0,"sources":[{"key":"b","size":1}]}`,
		"zero source size": `{"key":"a","size":1,"sources":[{"key":"b","size":0}]}`,
		"two json values":  `{"key":"a","size":1,"sources":[{"key":"b","size":1}]} {}`,
		"padded key":       `{"key":" a","size":1,"sources":[{"key":"b","size":1}]}`,
		"bad json":         `{"key":"a","size":1`,
	}
	for name, body := range cases {
		t.Run(name, func(t *testing.T) {
			f := newLineageFixture(t, func(f *lineageFixture) {
				f.files.lineage = writeFile(t, f.dir, "lineage.jsonl", body+"\n")
			})
			if _, err := loadAdmission(newInputSet(), f.files); err == nil {
				t.Fatalf("%s must refuse", name)
			}
			if _, err := f.files.load(); err == nil {
				t.Fatalf("%s must refuse the rules too", name)
			}
		})
	}
	// A well-formed row loads and pins its digest.
	f := newLineageFixture(t, nil)
	adm, err := loadAdmission(newInputSet(), f.files)
	if err != nil || adm.lineageKeys != 1 || adm.lineageDigest == "" {
		t.Fatalf("a valid lineage row must load and pin: %v %+v", err, adm)
	}
}

// TestLineageRequiresTheInventoryBasis refuses --lineage without the basis whose
// inventory rows it reads.
func TestLineageRequiresTheInventoryBasis(t *testing.T) {
	f := newLineageFixture(t, func(f *lineageFixture) {
		f.files.nasSurvivorBasis, f.files.nasMutations, f.files.best14CompleteDays = "", "", ""
	})
	if _, err := loadAdmission(newInputSet(), f.files); err == nil ||
		!strings.Contains(err.Error(), "--lineage requires --nas-survivor-basis inventory") {
		t.Fatalf("--lineage without the basis must refuse, got %v", err)
	}
	if _, err := f.files.load(); err == nil {
		t.Fatal("the rules must refuse --lineage without the basis")
	}
}

// TestLineageChangeBetweenBatchesStopsBatchTwo pins the file: a row appended
// after batch 1 stops batch 2 before its wire call.
func TestLineageChangeBetweenBatchesStopsBatchTwo(t *testing.T) {
	second := "joined/goodplus-20260821-generation-1/objects/two.mp4"
	f := newLineageFixture(t, func(f *lineageFixture) {
		f.addIdentities(t, fmt.Sprintf("col\t%s\t10\t%d\t%d\t901\tf\t0\ta_folder\t1", second, w0+day, w0+day+3600))
		appendDBProtect(t, f.files.dbProtect, "page_link\t"+second)
		dir := t.TempDir()
		f.files.oldGenerationKeys = []string{writeOldGeneration(t, dir, "oldgen.jsonl",
			oldGenerationRow{Key: lineageOut, Size: 900, Generation: oldGen},
			oldGenerationRow{Key: second, Size: 901, Generation: oldGen})}
		writeJSONL(t, f.files.candidateReceipts,
			candidateReceipt{Key: lineageOut, Size: 900, ETag: "e", Source: "catalog"},
			candidateReceipt{Key: second, Size: 901, ETag: "e", Source: "catalog"})
		body, err := os.ReadFile(f.files.lineage)
		if err != nil {
			t.Fatal(err)
		}
		f.files.lineage = writeFile(t, dir, "lineage.jsonl", string(body)+
			lineageJSON(second, 901, lineageSrcA, 40, lineageSrcB, 60))
	})
	listing := map[string]int64{lineageOut: 900, second: 901, f.ke: 106, f.cand: 100}
	fresh, summaryPath, manifest := f.planWith(t, listing)
	var sum summary
	raw, _ := os.ReadFile(summaryPath)
	if err := json.Unmarshal(raw, &sum); err != nil {
		t.Fatal(err)
	}
	if sum.Delete.Objects != 2 {
		t.Fatalf("want two lineage rows, got %+v (%+v)", sum.Delete, sum.ByClass)
	}
	prev := deleteBatchSize
	deleteBatchSize = 1
	t.Cleanup(func() { deleteBatchSize = prev })
	fake := newFakeStore("stoarama", map[string]fakeObject{
		lineageOut: {900, "e"}, second: {901, "e"}, f.ke: {106, keETag}, f.cand: {100, "e"}})
	fake.beforeDelete = func() {
		addRow(t, f.files.lineage, lineageJSON(second, 901, lineageSrcA, 40))
	}
	ledger, err := f.lineageDelete(t, fake, fresh, summaryPath, manifest)
	if err == nil {
		t.Fatal("a changed lineage file must abort the run")
	}
	if fake.deleteCount() != 1 {
		t.Fatalf("batch 2 must never be sent, got %d DeleteObjects", fake.deleteCount())
	}
	_, rows := ledgerRows(t, ledger)
	saw := false
	for _, r := range rows {
		if r.Key == second && r.Outcome == outcomeSkippedSurvivor && strings.Contains(r.Detail, "pinned input changed") {
			saw = true
		}
	}
	if !saw {
		t.Fatalf("batch 2 must be recorded as refused by the re-pin, got %+v", rows)
	}
}

// TestLineageSourceMovesBeforeTheWireStops proves the batch boundary re-proves
// the sources: a source row removed between plan and delete leaves the run's
// first lineage check standing, but a manifest whose sources no longer hold
// refuses before any HEAD.
func TestLineageSourceMovesBeforeTheWireStops(t *testing.T) {
	f := newLineageFixture(t, nil)
	fresh, summaryPath, manifest := f.planWith(t, lineageBench())
	// Drop the source row after the plan: the run must refuse before the wire.
	writeJSONL(t, f.files.nasKeep20,
		nasReceipt{RelativePath: nasPath(lineageSrcA), Size: 40, VerifiedAt: f.verified.Format(time.RFC3339)})
	fake := newFakeStore("stoarama", map[string]fakeObject{
		lineageOut: {900, "e"}, f.ke: {106, keETag}, f.cand: {100, "e"}})
	if _, err := f.lineageDelete(t, fake, fresh, summaryPath, manifest); err == nil {
		t.Fatal("a missing source row must stop the run")
	}
	if fake.deleteCount() != 0 || !fake.keeps(lineageOut) {
		t.Fatalf("nothing may be deleted on an unproven source, got %d", fake.deleteCount())
	}
}

// dropLines returns a file's lines without those naming key, newline-terminated.
func dropLines(t *testing.T, path, key string) string {
	t.Helper()
	raw, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	out := &strings.Builder{}
	for _, line := range strings.Split(strings.TrimRight(string(raw), "\n"), "\n") {
		if line != "" && !strings.Contains(line, "\t"+key+"\t") {
			out.WriteString(line + "\n")
		}
	}
	return out.String()
}
