package main

import (
	"strings"
	"testing"
)

// servedCoverRow is a K row whose source is `served` and whose covers binding
// holds the candidate's receipt bytes: the one shape a released roster key may
// rest on.
func servedCoverRow(key, cand string, size int64, sha string) keepObject {
	return keepObject{Key: key, Size: 500, SHA256: shaOf(key), ETag: "served-etag", Source: "served",
		Covers: []coverRef{{Key: cand, Size: size, SHA256: sha}}}
}

// TestRefuseReleaseBoundKeyDeletes proves the approved roster-only release: a
// key the previous run refused, absent from --refuse-keys, and named by a pinned
// release list whose served cover binds its receipt bytes deletes like any other
// admitted candidate, at plan and at the wire.
func TestRefuseReleaseBoundKeyDeletes(t *testing.T) {
	a := newAdmissionFixture(t)
	dir := t.TempDir()
	ke := keepObject{Key: a.ke, Size: 106, SHA256: shaOf(a.ke), ETag: keETag, Source: "ke-serve"}
	cover := keepObject{Key: a.cover, Size: 400, SHA256: shaOf(a.cover), ETag: coverETag, Source: "ke-cover",
		Covers: []coverRef{{Key: a.cand, Size: 100, SHA256: shaOf(a.cand)}}}
	a.setKeep(t, cover, ke, servedCoverRow("joined/recovery/objects/served-cover.mp4", a.cand, 100, shaOf(a.cand)))
	// The roster still refuses the KE key and no longer names the candidate;
	// the previous one did, and the pinned release list names it.
	a.files.refuseKeys = []string{writeRefuse(t, dir, "refuse.tsv", a.ke)}
	a.files.refusePrevious = writeRefuse(t, dir, "refuse-previous.tsv", a.ke, a.cand)
	a.files.refuseRelease = []string{writeFile(t, dir, "release.txt", a.cand+"\n")}
	got, _, sum := planOne(t, a, 100)
	if got != deleteRawOutsideWindow || sum.Delete.Objects != 1 {
		t.Fatalf("a released bound key must delete, got %s (%+v %+v)", got, sum.Delete, sum.ByClass)
	}
	fresh, summaryPath, manifest, sum := a.plan(t, map[string]int64{a.cand: 100, a.cover: 400, a.ke: 106})
	if sum.Delete.Objects != 1 {
		t.Fatalf("want one admitted row, got %+v (%+v)", sum.Delete, sum.ByClass)
	}
	fake := newFakeStore("stoarama", map[string]fakeObject{
		a.cand: {100, "e"}, a.cover: {400, coverETag}, a.ke: {106, keETag}})
	ledger, err := a.deleteAgainst(t, fake, fresh, summaryPath, manifest)
	if err != nil {
		t.Fatalf("a released key must delete: %v", err)
	}
	if fake.deleteCount() != 1 || !fake.keeps(a.cover, a.ke) || fake.keeps(a.cand) {
		t.Fatalf("want exactly the released candidate deleted, got %d DeleteObjects", fake.deleteCount())
	}
	header, rows := ledgerRows(t, ledger)
	if header.RefuseReleaseSHA256 == "" || header.RefuseReleaseKeys != 1 {
		t.Fatalf("the header must pin the release list: %+v", header)
	}
	if len(rows) != 1 || rows[0].Key != a.cand || rows[0].Outcome != outcomeDeleted {
		t.Fatalf("want the released key deleted, got %+v", rows)
	}
}

// TestRefuseReleaseKeyThatIsKeepRowRefuses refuses a release key K already
// holds: K contains every generation registry's rows, so such a key stays.
func TestRefuseReleaseKeyThatIsKeepRowRefuses(t *testing.T) {
	a := newAdmissionFixture(t)
	dir := t.TempDir()
	a.files.refuseRelease = []string{writeFile(t, dir, "release.txt", a.cover+"\n")}
	if _, err := loadAdmission(newInputSet(), a.files); err == nil ||
		!strings.Contains(err.Error(), "keep-list row") {
		t.Fatalf("a release key that is a K row must refuse, got %v", err)
	}
}

// TestRefuseReleaseKeyWithNoServedCoverRefuses refuses a release key no served
// K row covers with that key's receipt bytes. The fixture's only cover row is a
// ke-cover, which is not a served generation.
func TestRefuseReleaseKeyWithNoServedCoverRefuses(t *testing.T) {
	a := newAdmissionFixture(t)
	dir := t.TempDir()
	a.files.refuseKeys = []string{writeRefuse(t, dir, "refuse.tsv", a.ke)}
	a.files.refusePrevious = writeRefuse(t, dir, "refuse-previous.tsv", a.ke, a.cand)
	a.files.refuseRelease = []string{writeFile(t, dir, "release.txt", a.cand+"\n")}
	if _, err := loadAdmission(newInputSet(), a.files); err == nil ||
		!strings.Contains(err.Error(), "bound to no served cover") {
		t.Fatalf("an uncovered release key must refuse, got %v", err)
	}
	// A served row binding different bytes does not cover it either.
	a.setKeep(t,
		keepObject{Key: a.cover, Size: 400, SHA256: shaOf(a.cover), ETag: coverETag, Source: "ke-cover",
			Covers: []coverRef{{Key: a.cand, Size: 100, SHA256: shaOf(a.cand)}}},
		keepObject{Key: a.ke, Size: 106, SHA256: shaOf(a.ke), ETag: keETag, Source: "ke-serve"},
		servedCoverRow("joined/recovery/objects/served-cover.mp4", a.cand, 100, shaOf("some-other-bytes")))
	if _, err := loadAdmission(newInputSet(), a.files); err == nil ||
		!strings.Contains(err.Error(), "bound to no served cover") {
		t.Fatalf("a served cover of other bytes must refuse, got %v", err)
	}
}

// TestRefuseReleaseKeyStillRefusedRefuses refuses a key named by both the
// roster and the release list: the two stories contradict each other.
func TestRefuseReleaseKeyStillRefusedRefuses(t *testing.T) {
	a := newAdmissionFixture(t)
	dir := t.TempDir()
	roster := writeRefuse(t, dir, "refuse.tsv", a.ke, a.cand)
	a.files.refuseKeys, a.files.refusePrevious = []string{roster}, roster
	a.files.refuseRelease = []string{writeFile(t, dir, "release.txt", a.cand+"\n")}
	if _, err := loadAdmission(newInputSet(), a.files); err == nil ||
		!strings.Contains(err.Error(), "ambiguous release") {
		t.Fatalf("a key both refused and released must refuse, got %v", err)
	}
}

// TestRefuseReleaseFileChangeBetweenBatchesStopsBatchTwo pins the release list:
// a key appended after batch 1 stops batch 2 before its wire call.
func TestRefuseReleaseFileChangeBetweenBatchesStopsBatchTwo(t *testing.T) {
	f := newReleaseTwoBatchFixture(t)
	fake := f.store()
	fake.beforeDelete = func() { addRow(t, f.files.refuseRelease[0], f.ke) }
	ledger, err := f.deleteAgainst(t, fake, f.fresh, f.summary, f.manifest)
	if err == nil {
		t.Fatal("a changed release list must abort the run")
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

// newReleaseTwoBatchFixture plans two released roster keys, one per batch, each
// bound to its own served K row and absent from --refuse-keys.
func newReleaseTwoBatchFixture(t *testing.T) *twoBatchFixture {
	t.Helper()
	a := newAdmissionFixture(t)
	keys := []string{"joined/nightly-collation-v2/objects/one.mp4", "joined/nightly-collation-v2/objects/two.mp4"}
	copies := []string{"joined/recovery/objects/one-copy.mp4", "joined/recovery/objects/two-copy.mp4"}
	dir := t.TempDir()
	rows := []any{keepObject{Key: a.ke, Size: 106, SHA256: shaOf(a.ke), ETag: keETag, Source: "ke-serve"}}
	var srows []any
	listing := map[string]int64{a.ke: 106}
	for i, k := range keys {
		a.addIdentities(t, collatedIdentity(k))
		a.etags[k] = md5ETagA
		rows = append(rows, keepObject{Key: copies[i], Size: 100, SHA256: shaOf(k), ETag: md5ETagA, Source: "served",
			Covers: []coverRef{{Key: k, Size: 100, SHA256: shaOf(k)}}})
		srows = append(srows, survivorRow{Key: k, SHA256: shaOf(k),
			Survivor: survivorRef{Store: "r2", Key: copies[i], Size: 100, SHA256: shaOf(k), Kind: "same"}})
		listing[k], listing[copies[i]] = 100, 100
	}
	a.setKeep(t, rows...)
	a.addReceipts(t, keys...)
	writeJSONL(t, a.files.survivors, srows...)
	a.files.refuseKeys = []string{writeRefuse(t, dir, "refuse.tsv", a.ke)}
	a.files.refusePrevious = writeRefuse(t, dir, "refuse-previous.tsv", a.ke, keys[0], keys[1])
	a.files.refuseRelease = []string{writeFile(t, dir, "release.txt", strings.Join(keys, "\n")+"\n")}
	fresh, summary, manifest, sum := a.plan(t, listing)
	if sum.Delete.Objects != 2 {
		t.Fatalf("want two admitted rows, got %+v (%+v)", sum.Delete, sum.ByClass)
	}
	prev := deleteBatchSize
	deleteBatchSize = 1
	t.Cleanup(func() { deleteBatchSize = prev })
	return &twoBatchFixture{admissionFixture: a, fresh: fresh, summary: summary, manifest: manifest, keys: keys, copies: copies}
}

// TestRefuseReleaseRejectsMalformedLists refuses padded, tab-split and
// BOM-prefixed release rows: each names a different string than the object.
// Blank lines are skipped and duplicates are fine.
func TestRefuseReleaseRejectsMalformedLists(t *testing.T) {
	for name, data := range map[string]string{
		"leading space":  " managed/a.mp4\n",
		"trailing space": "managed/a.mp4 \n",
		"tab in key":     "page\tmanaged/a.mp4\n",
		"bom":            "\uFEFFmanaged/a.mp4\n",
	} {
		t.Run(name, func(t *testing.T) {
			set := map[string]bool{}
			if _, err := parseRelease(sourceFile{path: "release.txt", data: []byte(data)}, set); err == nil {
				t.Fatalf("%q must refuse the run, got set %v", data, set)
			}
		})
	}
	set := map[string]bool{}
	n, err := parseRelease(sourceFile{path: "release.txt", data: []byte("\nmanaged/a.mp4\nmanaged/a.mp4\n")}, set)
	if err != nil || n != 2 || len(set) != 1 || !set["managed/a.mp4"] {
		t.Fatalf("duplicates and blank lines must parse to one key: %v %d %v", err, n, set)
	}
}

// TestRefusePreviousWithoutReleaseStillOnlyGrows pins the old rule: without a
// release list, a dropped refuse-previous key refuses the run.
func TestRefusePreviousWithoutReleaseStillOnlyGrows(t *testing.T) {
	a := newAdmissionFixture(t)
	dir := t.TempDir()
	a.files.refuseKeys = []string{writeRefuse(t, dir, "refuse.tsv", a.ke)}
	a.files.refusePrevious = writeRefuse(t, dir, "refuse-previous.tsv", a.ke, a.cand)
	a.files.refuseRelease = nil
	if _, err := loadAdmission(newInputSet(), a.files); err == nil ||
		!strings.Contains(err.Error(), "may only grow") {
		t.Fatalf("a dropped refuse-previous key must refuse without a release, got %v", err)
	}
}
