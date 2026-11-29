package main

import (
	"encoding/json"
	"fmt"
	"os"
	"strings"
	"testing"
)

// Generation ids: two that are live or rollback, and one that is neither.
const (
	liveGen     = "11111111111111111111111111111111"
	rollbackGen = "22222222222222222222222222222222"
	oldGen      = "33333333333333333333333333333333"
)

// writeOldGeneration writes one --old-generation-keys JSONL row set and returns
// its path.
func writeOldGeneration(t *testing.T, dir, name string, rows ...oldGenerationRow) string {
	t.Helper()
	body := &strings.Builder{}
	for _, r := range rows {
		data, err := json.Marshal(r)
		if err != nil {
			t.Fatal(err)
		}
		body.Write(data)
		body.WriteByte('\n')
	}
	return writeFile(t, dir, name, body.String())
}

// appendDBProtect appends one protect row to a fixture's DB protect file.
func appendDBProtect(t *testing.T, path, line string) {
	t.Helper()
	f, err := os.OpenFile(path, os.O_APPEND|os.O_WRONLY, 0)
	if err != nil {
		t.Fatal(err)
	}
	defer f.Close()
	if _, err := f.WriteString(line + "\n"); err != nil {
		t.Fatal(err)
	}
}

// oldGenerationFixture is the retirement world: one RAW page-induced roster key
// outside every window, released by the pinned old-generation list and carrying
// no survivor row at all, plus the KE key the roster still refuses.
func oldGenerationFixture(t *testing.T) *admissionFixture {
	t.Helper()
	a := newAdmissionFixture(t)
	dir := t.TempDir()
	// A page_link row holds the candidate only inside its window, so outside the
	// window the roster is the whole protection - the old-generation case.
	appendDBProtect(t, a.files.dbProtect, "page_link\t"+a.cand)
	a.files.refuseKeys = []string{writeRefuse(t, dir, "refuse.tsv", a.ke)}
	a.files.refusePrevious = writeRefuse(t, dir, "refuse-previous.tsv", a.ke, a.cand)
	a.files.refuseRelease = []string{writeFile(t, dir, "release.txt", a.cand+"\n")}
	a.files.oldGenerationKeys = []string{writeOldGeneration(t, dir, "oldgen.jsonl",
		oldGenerationRow{Key: a.cand, Size: 100, Generation: oldGen})}
	a.files.currentGenerations = liveGen + "," + rollbackGen
	a.files.retireWithoutSurvivor = oldGenerationBasis
	// A retirement has no copy behind it: the survivors file names other keys
	// only, so the candidate has no survivor row.
	writeJSONL(t, a.files.survivors)
	return a
}

// TestOldGenerationRosterKeyRetires proves the new basis end to end: the roster
// key is released by the pinned old-generation list, plans to the new class with
// no survivor at all, and deletes at the wire under the pinned acknowledgement.
func TestOldGenerationRosterKeyRetires(t *testing.T) {
	a := oldGenerationFixture(t)
	fresh, summaryPath, manifest, sum := a.plan(t, map[string]int64{a.cand: 100, a.cover: 400, a.ke: 106})
	if sum.Delete.Objects != 1 || sum.ByClass[deleteOldGenerationOnly] == nil {
		t.Fatalf("want the roster key retired as %s, got %+v (%+v)", deleteOldGenerationOnly, sum.Delete, sum.ByClass)
	}
	rows, err := os.ReadFile(manifest)
	if err != nil {
		t.Fatal(err)
	}
	var row manifestRow
	if err := json.Unmarshal([]byte(strings.TrimSpace(string(rows))), &row); err != nil {
		t.Fatal(err)
	}
	if row.Key != a.cand || row.Class != deleteOldGenerationOnly || row.Survivor != nil || row.SHA256 != shaOf(a.cand) {
		t.Fatalf("a retirement row must carry its receipt bytes and no survivor: %+v", row)
	}
	fake := newFakeStore("stoarama", map[string]fakeObject{a.cand: {100, "e"}, a.ke: {106, keETag}})
	ledger, err := a.deleteAgainst(t, fake, fresh, summaryPath, manifest)
	if err != nil {
		t.Fatalf("a retirement must delete: %v", err)
	}
	if fake.deleteCount() != 1 || !fake.keeps(a.ke) || fake.keeps(a.cand) {
		t.Fatalf("want exactly the retired key deleted, got %d DeleteObjects", fake.deleteCount())
	}
	header, lrows := ledgerRows(t, ledger)
	if header.OldGenerationSHA256 == "" || header.OldGenerationKeys != 1 ||
		strings.Join(header.CurrentGenerations, ",") != liveGen+","+rollbackGen ||
		header.RetireWithoutSurvivor != oldGenerationBasis {
		t.Fatalf("the header must pin the old-generation basis: %+v", header)
	}
	if len(lrows) != 1 || lrows[0].Key != a.cand || lrows[0].Outcome != outcomeDeleted {
		t.Fatalf("want the retired key deleted, got %+v", lrows)
	}
}

// TestOldGenerationRefusesKeepRow refuses an old-generation row naming a K key:
// a generation registry may contain it, so it stays.
func TestOldGenerationRefusesKeepRow(t *testing.T) {
	a := oldGenerationFixture(t)
	// Move the candidate into K: the release must now refuse the whole run.
	f, err := os.OpenFile(a.files.keep[0], os.O_APPEND|os.O_WRONLY, 0)
	if err != nil {
		t.Fatal(err)
	}
	fmt.Fprintf(f, `{"key":%q,"size":100,"sha256":%q,"etag":"e","source":"served"}`+"\n", a.cand, shaOf(a.cand))
	f.Close()
	if _, err := loadAdmission(newInputSet(), a.files); err == nil ||
		!strings.Contains(err.Error(), "keep-list row") {
		t.Fatalf("an old-generation key that is a K row must refuse, got %v", err)
	}
}

// TestOldGenerationRefusesCurrentGeneration refuses a row naming the live or
// the rollback generation, at load and at plan.
func TestOldGenerationRefusesCurrentGeneration(t *testing.T) {
	for _, gen := range []string{liveGen, rollbackGen} {
		t.Run(gen, func(t *testing.T) {
			a := oldGenerationFixture(t)
			dir := t.TempDir()
			a.files.oldGenerationKeys = []string{writeOldGeneration(t, dir, "oldgen.jsonl",
				oldGenerationRow{Key: a.cand, Size: 100, Generation: gen})}
			if _, err := loadAdmission(newInputSet(), a.files); err == nil ||
				!strings.Contains(err.Error(), "live or rollback") {
				t.Fatalf("a current generation must refuse, got %v", err)
			}
			dir2 := t.TempDir()
			listing := writeFile(t, dir2, "snapshot.tsv", fmt.Sprintf("%s\t100\te\t%d\n", a.cand, w0))
			if err := runPlan(append([]string{"--snapshot", listing, "--out", dir2 + "/plan"}, a.ruleFlags()...)); err == nil {
				t.Fatal("plan must refuse a current generation")
			}
		})
	}
}

// TestOldGenerationRefusesSizeMismatch refuses a released key whose old-generation
// row lists a different size from the candidate receipt.
func TestOldGenerationRefusesSizeMismatch(t *testing.T) {
	a := oldGenerationFixture(t)
	dir := t.TempDir()
	a.files.oldGenerationKeys = []string{writeOldGeneration(t, dir, "oldgen.jsonl",
		oldGenerationRow{Key: a.cand, Size: 99, Generation: oldGen})}
	if _, err := loadAdmission(newInputSet(), a.files); err == nil ||
		!strings.Contains(err.Error(), "not the candidate's") {
		t.Fatalf("a size mismatch must refuse, got %v", err)
	}
}

// TestOldGenerationKeepsKeepEverything proves an old-generation release never
// outranks Keep Everything: the KE key stays, and no manifest row names it.
func TestOldGenerationKeepsKeepEverything(t *testing.T) {
	a := oldGenerationFixture(t)
	ke := "managed/acct-47/ke_folder/oldgen.mp4"
	a.addIdentities(t, fmt.Sprintf("raw\t%s\t20\t%d\t%d\t110\tf\t0\tke_folder\t1\n", ke, w0-30*day, w0-30*day+60))
	appendDBProtect(t, a.files.dbProtect, "page_link\t"+ke)
	dir := t.TempDir()
	a.files.oldGenerationKeys = append(a.files.oldGenerationKeys,
		writeOldGeneration(t, dir, "oldgen-ke.jsonl", oldGenerationRow{Key: ke, Size: 110, Generation: oldGen}))
	a.files.refuseRelease = []string{writeFile(t, dir, "release.txt", a.cand+"\n"+ke+"\n")}
	a.files.refusePrevious = writeRefuse(t, dir, "refuse-previous.tsv", a.ke, a.cand, ke)
	writeJSONL(t, a.files.candidateReceipts,
		candidateReceipt{Key: a.cand, Size: 100, ETag: "e", SHA256: shaOf(a.cand), Source: "full_body"},
		candidateReceipt{Key: ke, Size: 110, ETag: "e", SHA256: shaOf(ke), Source: "full_body"},
		candidateReceipt{Key: a.ke, Size: 106, ETag: keETag, SHA256: shaOf(a.ke), Source: "catalog"})
	_, _, _, sum := a.plan(t, map[string]int64{a.cand: 100, ke: 110, a.cover: 400, a.ke: 106})
	if sum.ByClass[protectKeepEverything] == nil || sum.ByClass[deleteOldGenerationOnly] == nil {
		t.Fatalf("the KE key must stay while the roster key retires: %+v (%+v)", sum.Delete, sum.ByClass)
	}
	if sum.Delete.Objects != 1 {
		t.Fatalf("only the roster key may delete: %+v", sum.Delete)
	}
}

// TestOldGenerationKeepsWindowKey proves the 20-day window still protects an
// old-generation key: only the roster hold was lifted.
func TestOldGenerationKeepsWindowKey(t *testing.T) {
	a := oldGenerationFixture(t)
	inWindow := "managed/acct-47/a_folder/oldgen-in.mp4"
	a.addIdentities(t, fmt.Sprintf("raw\t%s\t10\t%d\t%d\t120\tf\t0\ta_folder\t1\n", inWindow, w0+day, w0+day+60))
	appendDBProtect(t, a.files.dbProtect, "page_link\t"+inWindow)
	dir := t.TempDir()
	a.files.oldGenerationKeys = append(a.files.oldGenerationKeys,
		writeOldGeneration(t, dir, "oldgen-in.jsonl", oldGenerationRow{Key: inWindow, Size: 120, Generation: oldGen}))
	f, err := os.OpenFile(a.files.candidateReceipts, os.O_APPEND|os.O_WRONLY, 0)
	if err != nil {
		t.Fatal(err)
	}
	fmt.Fprintf(f, `{"key":%q,"size":120,"etag":"e","sha256":%q,"source":"full_body"}`+"\n", inWindow, shaOf(inWindow))
	f.Close()
	r, err := a.files.load()
	if err != nil {
		t.Fatal(err)
	}
	if got, reason := r.decide(object{Key: inWindow, Size: 120, MTime: w0}); got != protectWindowNotOnNAS {
		t.Fatalf("an in-window old-generation key must stay protected, got %s (%s)", got, reason)
	}
}

// TestOldGenerationWithoutAcknowledgementChangesNothing proves the new inputs
// change nothing on their own: without the retire flag the survivor-less key is
// kept as no_survivor, and without the old-generation list the release refuses.
func TestOldGenerationWithoutAcknowledgementChangesNothing(t *testing.T) {
	a := oldGenerationFixture(t)
	a.files.retireWithoutSurvivor = ""
	got, reason, sum := planOne(t, a, 100)
	if got != protectNoSurvivor || reason != "no_survivor" || sum.Delete.Objects != 0 {
		t.Fatalf("without --retire-without-survivor nothing may retire, got %s (%s) %+v", got, reason, sum.Delete)
	}
	b := oldGenerationFixture(t)
	b.files.oldGenerationKeys, b.files.currentGenerations = nil, ""
	b.files.retireWithoutSurvivor = ""
	if _, err := loadAdmission(newInputSet(), b.files); err == nil ||
		!strings.Contains(err.Error(), "no --old-generation-keys row") {
		t.Fatalf("a release with no old-generation basis must refuse, got %v", err)
	}
}

// TestOldGenerationNeedsSurvivorWithoutTheFlag proves the alternate release
// basis alone changes no survivor requirement: a released old-generation key
// with no retire flag and no survivor row is still kept.
func TestOldGenerationNeedsSurvivorWithoutTheFlag(t *testing.T) {
	a := oldGenerationFixture(t)
	a.files.retireWithoutSurvivor = ""
	got, reason, sum := planOne(t, a, 100)
	if got != protectNoSurvivor || reason != "no_survivor" || sum.Delete.Objects != 0 {
		t.Fatalf("got %s (%s) %+v, want no_survivor", got, reason, sum.Delete)
	}
	// The same key with its survivor row intact deletes as an ordinary admitted
	// candidate: the old-generation basis released it from the roster only.
	b := oldGenerationFixture(t)
	b.files.retireWithoutSurvivor = ""
	writeJSONL(t, b.files.survivors, survivorRow{Key: b.cand, SHA256: shaOf(b.cand),
		Survivor: survivorRef{Store: "r2", Key: b.cover, Size: 400, SHA256: shaOf(b.cover), Kind: "cover"}})
	b.setKeep(t,
		keepObject{Key: b.cover, Size: 400, SHA256: shaOf(b.cover), ETag: coverETag, Source: "ke-cover",
			Covers: []coverRef{{Key: b.cand, Size: 100, SHA256: shaOf(b.cand)}}},
		keepObject{Key: b.ke, Size: 106, SHA256: shaOf(b.ke), ETag: keETag, Source: "ke-serve"})
	got, _, sum = planOne(t, b, 100)
	if got != deleteRawOutsideWindow || sum.Delete.Objects != 1 {
		t.Fatalf("a released old-generation key with its survivor must delete, got %s %+v", got, sum.Delete)
	}
}

// TestOldGenerationRejectsMalformedRows refuses a bad key, size or generation
// id in any --old-generation-keys row rather than guessing.
func TestOldGenerationRejectsMalformedRows(t *testing.T) {
	for name, body := range map[string]string{
		"empty key":   `{"key":"","size":100,"generation":"` + oldGen + `"}` + "\n",
		"zero size":   `{"key":"a","size":0,"generation":"` + oldGen + `"}` + "\n",
		"short gen":   `{"key":"a","size":100,"generation":"` + oldGen[:31] + `"}` + "\n",
		"non-hex gen": `{"key":"a","size":100,"generation":"` + strings.Repeat("z", 32) + `"}` + "\n",
		"bad json":    `{"key":"a","size":100` + "\n",
		"two sizes":   `{"key":"a","size":100,"generation":"` + oldGen + `"}` + "\n" + `{"key":"a","size":101,"generation":"` + oldGen + `"}` + "\n",
	} {
		t.Run(name, func(t *testing.T) {
			a := oldGenerationFixture(t)
			dir := t.TempDir()
			a.files.oldGenerationKeys = []string{writeFile(t, dir, "oldgen.jsonl", body)}
			if _, err := loadAdmission(newInputSet(), a.files); err == nil {
				t.Fatalf("%s for %q must refuse", name, body)
			}
		})
	}
	// The same key twice at the same size is one row.
	a := oldGenerationFixture(t)
	dir := t.TempDir()
	row := `{"key":"` + a.cand + `","size":100,"generation":"` + oldGen + `"}` + "\n"
	a.files.oldGenerationKeys = []string{writeFile(t, dir, "oldgen.jsonl", row+row)}
	adm, err := loadAdmission(newInputSet(), a.files)
	if err != nil || adm.oldGenCount != 1 || adm.oldGen[a.cand] != 100 {
		t.Fatalf("a duplicate at the same size must be one row: %v %+v", err, adm)
	}
}

// TestOldGenerationInputsMustAgree refuses mismatched flag sets: key lists with
// no current generations, current generations with no key list, and the retire
// flag with nothing to retire.
func TestOldGenerationInputsMustAgree(t *testing.T) {
	cases := map[string]struct {
		mutate func(*ruleFiles)
		want   string
	}{
		"keys without generations": {func(f *ruleFiles) { f.currentGenerations = "" }, "--current-generations is required"},
		"generations without keys": {func(f *ruleFiles) { f.oldGenerationKeys = nil }, "no --old-generation-keys"},
		"retire without keys":      {func(f *ruleFiles) { f.oldGenerationKeys, f.currentGenerations = nil, "" }, "requires --old-generation-keys"},
		"one generation":           {func(f *ruleFiles) { f.currentGenerations = liveGen }, "want exactly 2"},
		"bad generation":           {func(f *ruleFiles) { f.currentGenerations = liveGen + ",nope" }, "32-hex"},
		"bad retire value":         {func(f *ruleFiles) { f.retireWithoutSurvivor = "everything" }, "is not \"old-generation\""},
	}
	for name, tc := range cases {
		t.Run(name, func(t *testing.T) {
			a := oldGenerationFixture(t)
			tc.mutate(&a.files)
			if _, err := loadAdmission(newInputSet(), a.files); err == nil || !strings.Contains(err.Error(), tc.want) {
				t.Fatalf("want %q, got %v", tc.want, err)
			}
		})
	}
}

// TestOldGenerationListChangeBetweenBatchesStopsBatchTwo pins the list: a row
// appended after batch 1 stops batch 2 before its wire call.
func TestOldGenerationListChangeBetweenBatchesStopsBatchTwo(t *testing.T) {
	a := newAdmissionFixture(t)
	dir := t.TempDir()
	keys := []string{"joined/nightly-collation-v2/objects/one.mp4", "joined/nightly-collation-v2/objects/two.mp4"}
	for _, k := range keys {
		a.addIdentities(t, collatedIdentity(k))
		appendDBProtect(t, a.files.dbProtect, "page_link\t"+k)
	}
	a.files.refuseKeys = []string{writeRefuse(t, dir, "refuse.tsv", a.ke)}
	a.files.refusePrevious = writeRefuse(t, dir, "refuse-previous.tsv", a.ke, keys[0], keys[1])
	a.files.refuseRelease = []string{writeFile(t, dir, "release.txt", strings.Join(keys, "\n")+"\n")}
	a.files.oldGenerationKeys = []string{writeOldGeneration(t, dir, "oldgen.jsonl",
		oldGenerationRow{Key: keys[0], Size: 100, Generation: oldGen},
		oldGenerationRow{Key: keys[1], Size: 100, Generation: oldGen})}
	a.files.currentGenerations = liveGen + "," + rollbackGen
	a.files.retireWithoutSurvivor = oldGenerationBasis
	writeJSONL(t, a.files.survivors)
	a.addReceipts(t, keys...)
	fresh, summary, manifest, sum := a.plan(t, map[string]int64{keys[0]: 100, keys[1]: 100, a.ke: 106})
	if sum.Delete.Objects != 2 {
		t.Fatalf("want two retired rows, got %+v (%+v)", sum.Delete, sum.ByClass)
	}
	prev := deleteBatchSize
	deleteBatchSize = 1
	t.Cleanup(func() { deleteBatchSize = prev })

	fake := newFakeStore("stoarama", map[string]fakeObject{keys[0]: {100, "e"}, keys[1]: {100, "e"}, a.ke: {106, keETag}})
	fake.beforeDelete = func() {
		addRow(t, a.files.oldGenerationKeys[0],
			fmt.Sprintf(`{"key":%q,"size":100,"generation":%q}`, a.ke, oldGen))
	}
	ledger, err := a.deleteAgainst(t, fake, fresh, summary, manifest)
	if err == nil {
		t.Fatal("a changed old-generation list must abort the run")
	}
	if fake.deleteCount() != 1 || !fake.keeps(keys[1]) {
		t.Fatalf("batch 2 must never be sent, got %d DeleteObjects", fake.deleteCount())
	}
	_, rows := ledgerRows(t, ledger)
	saw := false
	for _, r := range rows {
		if r.Key == keys[1] && r.Outcome == outcomeSkippedSurvivor && strings.Contains(r.Detail, "pinned input changed") {
			saw = true
		}
	}
	if !saw {
		t.Fatalf("batch 2 must be recorded as refused by the re-pin, got %+v", rows)
	}
}
