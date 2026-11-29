package main

import (
	"context"
	"encoding/json"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"testing"
)

// TestRefuseRosterProtectsCandidateByKey is the live delivery case: a key the
// pages link sits in the roster with no SHA-256 anywhere, so it can never be a K
// row. It must still never delete, at plan and at the batch boundary.
func TestRefuseRosterProtectsCandidateByKey(t *testing.T) {
	a := newAdmissionFixture(t)
	// A two-column page_link<TAB>key roster naming the candidate, exactly as
	// the live GSS export writes it.
	a.files.refuseKeys = []string{writeRefuse(t, t.TempDir(), "refuse.tsv", a.cand)}
	a.files.refusePrevious = a.files.refuseKeys[0]
	got, reason, sum := planOne(t, a, 100)
	if got != protectRefuseList || reason != "refuse_list" {
		t.Fatalf("got %s (%s), want refuse_list", got, reason)
	}
	if sum.Delete.Objects != 0 || sum.ByClass[protectRefuseList] == nil {
		t.Fatalf("a roster key must be protected and counted: %+v %+v", sum.Delete, sum.ByClass)
	}
	// The boundary refuses a hand-built row for the same key even when every
	// other proof holds: the roster is the whole reason, so the abort names it.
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
		SHA256:   shaOf(a.cand),
		Survivor: &survivorRef{Store: "r2", Key: a.cover, Size: 400, SHA256: shaOf(a.cover), Kind: "cover"}}
	fake := newFakeStore("stoarama", map[string]fakeObject{
		a.cand: {100, "e"}, a.cover: {400, coverETag}, a.ke: {106, keETag}})
	var recorded []ledgerRow
	err = deleteBatchOnce(context.Background(), fake, r, adm, []manifestRow{row},
		func(rows []ledgerRow) error { recorded = append(recorded, rows...); return nil })
	if err == nil || fake.deleteCount() != 0 || !fake.keeps(a.cand) {
		t.Fatalf("a roster key must abort the batch (err=%v deletes=%d)", err, fake.deleteCount())
	}
	if len(recorded) != 1 || recorded[0].Outcome != outcomeSkippedSurvivor ||
		recorded[0].Detail != "readmit_"+string(protectRefuseList) {
		t.Fatalf("want a readmit refuse_list abort, got %+v", recorded)
	}
}

// TestRefuseRosterTamperedManifestDeletesNothing is the re-pinned plan case: the
// roster is unchanged but the manifest and summary were edited to carry the
// protected key. delete must skip it, with zero DeleteObjects.
func TestRefuseRosterTamperedManifestDeletesNothing(t *testing.T) {
	a := newAdmissionFixture(t)
	a.files.refuseKeys = []string{writeRefuse(t, t.TempDir(), "refuse.tsv", a.cand)}
	a.files.refusePrevious = a.files.refuseKeys[0]
	fresh, summaryPath, manifest, _ := a.plan(t, map[string]int64{a.cand: 100, a.cover: 400, a.ke: 106})
	// Write the row the reviewed plan refused, and re-pin the summary to it.
	row := manifestRow{Key: a.cand, Size: 100, ETag: "e", MTime: w0, Class: deleteRawOutsideWindow,
		Reason: "outside_20d_window", SHA256: shaOf(a.cand),
		Survivor: &survivorRef{Store: "r2", Key: a.cover, Size: 400, SHA256: shaOf(a.cover), Kind: "cover"}}
	body, err := json.Marshal(row)
	if err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(manifest, append(body, '\n'), 0o600); err != nil {
		t.Fatal(err)
	}
	raw, err := os.ReadFile(summaryPath)
	if err != nil {
		t.Fatal(err)
	}
	var sum summary
	if err := json.Unmarshal(raw, &sum); err != nil {
		t.Fatal(err)
	}
	sum.ManifestSHA256 = mustSHA(t, manifest)
	if raw, err = json.Marshal(sum); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(summaryPath, raw, 0o600); err != nil {
		t.Fatal(err)
	}
	fake := newFakeStore("stoarama", map[string]fakeObject{
		a.cand: {100, "e"}, a.cover: {400, coverETag}, a.ke: {106, keETag}})
	ledger, err := a.deleteAgainst(t, fake, fresh, summaryPath, manifest)
	if err != nil {
		t.Fatalf("a protected row must skip, not abort: %v", err)
	}
	if fake.deleteCount() != 0 || !fake.keeps(a.cand) {
		t.Fatalf("a roster key sent %d DeleteObjects", fake.deleteCount())
	}
	_, rows := ledgerRows(t, ledger)
	if len(rows) != 1 || rows[0].Key != a.cand || rows[0].Outcome != outcomeSkippedProtected ||
		rows[0].Detail != string(protectRefuseList)+":"+admissionReason[protectRefuseList] {
		t.Fatalf("a re-pinned roster key must be skipped as refuse_list, got %+v", rows)
	}
}

// TestRefuseRosterChangeBetweenBatchesStopsBatchTwo grows the roster after
// batch 1: the refuse set is a pinned input, so batch 2 never goes out.
func TestRefuseRosterChangeBetweenBatchesStopsBatchTwo(t *testing.T) {
	f := newTwoBatchFixture(t)
	fake := f.store()
	fake.beforeDelete = func() {
		addRow(t, f.files.refuseKeys[0], "https://gss.example/pages/late.mp4\t"+f.keys[1])
	}
	ledger, err := f.deleteAgainst(t, fake, f.fresh, f.summary, f.manifest)
	if err == nil {
		t.Fatal("a changed refuse roster must abort the run")
	}
	if fake.deleteCount() != 1 || !fake.keeps(f.keys[1]) {
		t.Fatalf("batch 2 must never be sent, got %d DeleteObjects", fake.deleteCount())
	}
	_, rows := ledgerRows(t, ledger)
	saw := false
	for _, r := range rows {
		if r.Key == f.keys[1] && r.Outcome == outcomeSkippedSurvivor &&
			strings.Contains(r.Detail, "pinned input changed") {
			saw = true
		}
	}
	if !saw {
		t.Fatalf("batch 2 must be recorded as refused by the re-pin, got %+v", rows)
	}
}

// TestRefuseRosterOnlyGrows refuses a previous roster naming a key this run no
// longer refuses, and an empty previous roster.
func TestRefuseRosterOnlyGrows(t *testing.T) {
	a := newAdmissionFixture(t)
	dir := t.TempDir()
	// The previous roster carried a key the current one dropped.
	now := writeRefuse(t, dir, "refuse.tsv", a.ke)
	prev := writeRefuse(t, dir, "refuse-previous.tsv", a.ke, a.cand)
	a.files.refuseKeys, a.files.refusePrevious = []string{now}, prev
	if _, err := loadAdmission(newInputSet(), a.files); err == nil ||
		!strings.Contains(err.Error(), "may only grow") {
		t.Fatalf("a dropped refuse-previous key must refuse, got %v", err)
	}
	// Same key, both rosters: accepted.
	a.files.refusePrevious = now
	if _, err := loadAdmission(newInputSet(), a.files); err != nil {
		t.Fatalf("a growing refuse roster must load: %v", err)
	}
	// Empty previous and empty current both refuse.
	a.files.refusePrevious = writeFile(t, dir, "empty-previous.tsv", "")
	if _, err := loadAdmission(newInputSet(), a.files); err == nil ||
		!strings.Contains(err.Error(), "refuse-previous is empty") {
		t.Fatalf("an empty --refuse-previous must refuse, got %v", err)
	}
	a.files.refuseKeys = []string{writeFile(t, dir, "empty.tsv", "\n\n")}
	a.files.refusePrevious = a.files.refuseKeys[0]
	if _, err := loadAdmission(newInputSet(), a.files); err == nil ||
		!strings.Contains(err.Error(), "names no refuse keys") {
		t.Fatalf("an empty refuse file must refuse, got %v", err)
	}
	// An empty key on a row names nothing: refuse rather than join the set.
	a.files.refuseKeys = []string{writeFile(t, dir, "blank-key.tsv", "https://gss.example/pages/x.mp4\t\n")}
	a.files.refusePrevious = a.files.refuseKeys[0]
	if _, err := loadAdmission(newInputSet(), a.files); err == nil ||
		!strings.Contains(err.Error(), "empty refuse key") {
		t.Fatalf("an empty refuse key must refuse, got %v", err)
	}
	// One empty roster file refuses even when a later file has keys: a roster
	// that was never generated is not a page set with no links.
	a.files.refuseKeys = []string{writeFile(t, dir, "empty-first.tsv", ""), now}
	if _, err := loadAdmission(newInputSet(), a.files); err == nil ||
		!strings.Contains(err.Error(), "names no refuse keys") {
		t.Fatalf("an empty roster file among several must refuse, got %v", err)
	}
	a.files.refuseKeys = []string{now}
}

// TestRefuseRosterFormatsAcceptTwoAndOneColumn proves the live 2-column export
// and a plain one-key-per-line list both parse to the same set, and that the key
// is the last column even when leading columns are empty.
func TestRefuseRosterFormatsAcceptTwoAndOneColumn(t *testing.T) {
	a := newAdmissionFixture(t)
	dir := t.TempDir()
	two := writeFile(t, dir, "two.tsv", "https://gss.example/pages/a.mp4\tjoined/a.mp4\n"+
		"https://gss.example/pages/b.mp4\tmanaged/b.mp4\n")
	one := writeFile(t, dir, "one.tsv", "joined/c.mp4\n\nmanaged/d.mp4\n")
	blankLeading := writeFile(t, dir, "blank-lead.tsv", "\tjoined/e.mp4\n")
	a.files.refuseKeys = []string{two, one, blankLeading}
	a.files.refusePrevious = two
	adm, err := loadAdmission(newInputSet(), a.files)
	if err != nil {
		t.Fatalf("both roster shapes must load: %v", err)
	}
	for _, key := range []string{"joined/a.mp4", "managed/b.mp4", "joined/c.mp4", "managed/d.mp4", "joined/e.mp4"} {
		if !adm.refused(key) {
			t.Errorf("%s must be refused", key)
		}
	}
	// A page link is not a key: only the last column joins the set.
	for _, notKey := range []string{"https://gss.example/pages/a.mp4", "joined/a.mp"} {
		if adm.refused(notKey) {
			t.Errorf("%s must not be refused", notKey)
		}
	}
	if adm.refuseCount != 5 || adm.refuseDigest == "" {
		t.Fatalf("want five pinned refuse keys, got %d/%q", adm.refuseCount, adm.refuseDigest)
	}
	// The ledger header pins the digest and count.
	fresh, summaryPath, manifest, _ := a.plan(t, map[string]int64{a.cand: 100, a.cover: 400, a.ke: 106})
	fake := newFakeStore("stoarama", map[string]fakeObject{
		a.cand: {100, "e"}, a.cover: {400, coverETag}, a.ke: {106, keETag}})
	ledger, err := a.deleteAgainst(t, fake, fresh, summaryPath, manifest)
	if err != nil {
		t.Fatal(err)
	}
	header, _ := ledgerRows(t, ledger)
	if header.RefuseSHA256 != adm.refuseDigest || header.RefuseKeys != 5 {
		t.Fatalf("the header must pin the roster: %+v", header)
	}
}

// TestRefuseRosterKeepsSurvivorAcceptable proves a survivor on the roster is not
// a problem: it is protected, not deleted, and the candidate resting on it may
// still go.
func TestRefuseRosterKeepsSurvivorAcceptable(t *testing.T) {
	a := newAdmissionFixture(t)
	dir := t.TempDir()
	roster := writeRefuse(t, dir, "refuse.tsv", a.cover)
	a.files.refuseKeys, a.files.refusePrevious = []string{roster}, roster
	got, _, sum := planOne(t, a, 100)
	if got != deleteRawOutsideWindow {
		t.Fatalf("a refused survivor must not protect the candidate, got %s", got)
	}
	if sum.Delete.Objects != 1 {
		t.Fatalf("want the candidate admitted: %+v (%+v)", sum.Delete, sum.ByClass)
	}
}

// TestRefuseRosterIsPinnedInSummary checks the plan pins each roster file and
// the previous one, so a delete with a different roster is refused before any
// wire call.
func TestRefuseRosterIsPinnedInSummary(t *testing.T) {
	a := newAdmissionFixture(t)
	fresh, summaryPath, manifest, _ := a.plan(t, map[string]int64{a.cand: 100, a.cover: 400, a.ke: 106})
	raw, err := os.ReadFile(summaryPath)
	if err != nil {
		t.Fatal(err)
	}
	var sum summary
	if err := json.Unmarshal(raw, &sum); err != nil {
		t.Fatal(err)
	}
	if sum.Inputs["refuse_1"] == "" || sum.Inputs["refuse_previous"] == "" {
		t.Fatalf("the plan must pin the roster: %+v", sum.Inputs)
	}
	// A wider roster is a different plan: refused with nothing sent.
	a.files.refuseKeys = []string{writeRefuse(t, t.TempDir(), "refuse.tsv", a.ke, a.cand)}
	fake := newFakeStore("stoarama", map[string]fakeObject{
		a.cand: {100, "e"}, a.cover: {400, coverETag}, a.ke: {106, keETag}})
	if _, err := a.deleteAgainst(t, fake, fresh, summaryPath, manifest); err == nil {
		t.Fatal("a changed refuse roster must refuse the run")
	}
	if fake.deleteCount() != 0 || len(fake.heads) != 0 {
		t.Fatalf("a changed roster sent %d deletes and %d HEADs", fake.deleteCount(), len(fake.heads))
	}
}

// TestRefuseRosterIsRequired refuses a plan with no roster at all.
func TestRefuseRosterIsRequired(t *testing.T) {
	a := newAdmissionFixture(t)
	a.files.refuseKeys, a.files.refusePrevious = nil, ""
	if _, err := loadAdmission(newInputSet(), a.files); err == nil ||
		!strings.Contains(err.Error(), "--refuse-keys") {
		t.Fatalf("a run with no roster must refuse, got %v", err)
	}
	dir := t.TempDir()
	snapshot := writeFile(t, dir, "snapshot.tsv", a.cand+"\t100\te\t"+strconv.FormatInt(w0, 10)+"\n")
	out := filepath.Join(dir, "plan")
	args := append([]string{"--snapshot", snapshot, "--out", out}, a.ruleFlags()...)
	if err := runPlan(args); err == nil {
		t.Fatal("plan must refuse a missing roster")
	}
	if _, err := os.Stat(out); !os.IsNotExist(err) {
		t.Fatalf("a refused plan wrote an output directory: %v", err)
	}
}

// TestRefuseRejectsKeysThatDifferFromTheObject proves a padded, tab-split,
// CR-terminated or BOM-prefixed roster key refuses the run instead of leaving
// the real object unprotected.
func TestRefuseRejectsKeysThatDifferFromTheObject(t *testing.T) {
	for name, data := range map[string]string{
		"leading space":  "page\t managed/a.mp4\n",
		"trailing space": "page\tmanaged/a.mp4 \n",
		"tab in key":     "page\tmanaged/a\tb.mp4\n",
		"bom one column": "\uFEFFmanaged/a.mp4\n",
	} {
		t.Run(name, func(t *testing.T) {
			set := map[string]bool{}
			if _, err := parseRefuse(sourceFile{path: "roster.tsv", data: []byte(data)}, set); err == nil {
				t.Fatalf("%q must refuse the run, got set %v", data, set)
			}
		})
	}
	set := map[string]bool{}
	// CRLF rows parse to the exact key: the line scanner drops the trailing CR.
	if _, err := parseRefuse(sourceFile{path: "roster.tsv", data: []byte("page\tmanaged/a.mp4\r\nmanaged/b.mp4\n")}, set); err != nil || !set["managed/a.mp4"] || !set["managed/b.mp4"] {
		t.Fatalf("well-formed 1- and 2-column rows must parse: %v %v", err, set)
	}
}

func TestGenerationIDsAreLowercaseOnly(t *testing.T) {
	if !isGenerationID("8b33b273798439d631db2d4072d471e2") {
		t.Fatal("a lowercase 32-hex id must be accepted")
	}
	if isGenerationID("8B33B273798439D631DB2D4072D471E2") {
		t.Fatal("an upper-case id must be refused so live/rollback cannot be disguised")
	}
}
