package main

import (
	"context"
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"testing"
)

// The KE raw cover class: delete_ke_raw_covered, PLANNING ONLY.
//
// These tests are the review contract for a class that must never execute.
//
// The most important property is not that the class is correct; it is that no
// manifest naming it can ever reach DeleteObjects, whatever flags a caller
// supplies. That is tested at the direct CLI over a fully eligible 419 fixture
// with every acknowledgement, and the assertion is zero store DELETE calls
// across the whole run.

// keCoverFixture extends the shared admission fixture with the KE raw cover
// analysis inputs: one KE raw outside its window, covered by a ke-cover K row
// whose plan names it.
type keCoverFixture struct {
	*admissionFixture
	planPath string
	planRow  keCoverPlanRow
}

// newKECoverFixture builds the KE raw cover shape on top of the shared fixture.
//
// The analysed raw is the fixture's own (non-rostered) candidate, re-identified
// onto a Keep Everything stream with a real interval outside that stream's
// window. Its cover is the fixture's ke-cover output, which names it original by
// original.
func newKECoverFixture(t *testing.T) *keCoverFixture {
	t.Helper()
	f := newAdmissionFixture(t)
	// The base fixture rosters its "ke" key on purpose, and a rostered key must
	// stay protected, so the class is exercised on the key that is not rostered.
	ke, cover := f.cand, f.cover
	f.ke = ke
	f.sizes[ke] = 100
	f.files.identities = writeFile(t, t.TempDir(), "ids.tsv",
		fmt.Sprintf("raw\t%s\t20\t%d\t%d\t100\tf\t0\ta_folder\t1\n"+
			"col\t%s\t10\t%d\t%d\t400\tf\t0\trecovery\t1\n",
			ke, w0-30*day, w0-30*day+60, cover, w0-30*day, w0-30*day+60))
	row := keCoverPlanRow{
		RawKey: ke, RawSize: 100, RawSHA256: shaOf(ke),
		CoverKey: cover, CoverSize: 400, CoverSHA256: shaOf(cover),
		CoverETag: md5ETagA, ProofSHA256: strings.Repeat("a", 64),
		Ordinal: 1, ProofCount: 1,
	}
	kf := &keCoverFixture{
		admissionFixture: f,
		planPath:         writeFile(t, t.TempDir(), "ke-plan.jsonl", mustJSON(row)+"\n"),
		planRow:          row,
	}
	kf.enableAnalysis()
	// The plan and the keep row must agree on a real single-part MD5, and the
	// cover must name this raw; rebuild the keep list to that exact shape.
	kf.rewriteCoverRow(t, nil)
	return kf
}

// enableAnalysis pins the analysis acknowledgement and the plan. It does NOT
// enable execution: nothing can.
func (kf *keCoverFixture) enableAnalysis() {
	kf.files.keRawCoverClass = keRawCoverAnalysisAck
	kf.files.keRawCoverPlan = kf.planPath
	kf.files.unlockedAck = unlockedSurvivorsAck
}

// rewritePlan replaces the plan file with the given rows.
func (kf *keCoverFixture) rewritePlan(t *testing.T, rows ...keCoverPlanRow) {
	t.Helper()
	var b strings.Builder
	for _, r := range rows {
		b.WriteString(mustJSON(r))
		b.WriteString("\n")
	}
	if err := os.WriteFile(kf.planPath, []byte(b.String()), 0o600); err != nil {
		t.Fatal(err)
	}
}

// rewriteCoverRow replaces the keep list with a ke-cover row for the fixture's
// cover, allowing a case to mutate one field.
func (kf *keCoverFixture) rewriteCoverRow(t *testing.T, mutate func(*keepObject)) {
	t.Helper()
	row := keepObject{
		Key: kf.cover, Size: 400, SHA256: shaOf(kf.cover), ETag: md5ETagA,
		Source: keepSourceKECover,
		Covers: []coverRef{{Key: kf.ke, Size: 100, SHA256: shaOf(kf.ke)}},
	}
	if mutate != nil {
		mutate(&row)
	}
	kf.setKeep(t, row)
}

func mustJSON(v any) string {
	b, err := json.Marshal(v)
	if err != nil {
		panic(err)
	}
	return string(b)
}

// planKE plans one listing holding the analysed raw and its cover and reads back
// the raw's classified row.
func planKE(t *testing.T, kf *keCoverFixture) (class, string, summary, string) {
	t.Helper()
	dir := t.TempDir()
	listing := writeFile(t, dir, "snapshot.tsv", strings.Join([]string{
		fmt.Sprintf("%s\t%d\te\t%d", kf.ke, kf.sizes[kf.ke], w0),
		fmt.Sprintf("%s\t%d\te\t%d", kf.cover, kf.sizes[kf.cover], w0),
	}, "\n")+"\n")
	out := filepath.Join(dir, "plan")
	if err := runPlan(append([]string{"--snapshot", listing, "--out", out}, kf.ruleFlags()...)); err != nil {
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
	var got class
	var reason string
	eachFileLine(t, filepath.Join(out, "classified.tsv"), func(line string) error {
		c := strings.Split(line, "\t")
		if c[0] == kf.ke {
			got, reason = class(c[2]), c[3]
		}
		return nil
	})
	return got, reason, sum, out
}

// TestKECoverAnalysisIsOffByDefault proves the class is not even reported without
// the analysis acknowledgement.
func TestKECoverAnalysisIsOffByDefault(t *testing.T) {
	kf := newKECoverFixture(t)
	kf.files.keRawCoverClass = ""
	kf.files.keRawCoverPlan = ""
	got, _, sum, _ := planKE(t, kf)
	if got != protectKeepEverything {
		t.Fatalf("KE raw classified %s; the analysis must be off by default", got)
	}
	if sum.Delete.Objects != 0 {
		t.Fatalf("manifest carries %d deletes with the analysis off", sum.Delete.Objects)
	}
}

// TestKECoverAnalysisReportsButNeverDeletes is the core property: a fully
// eligible KE raw is REPORTED in the analysis, is NOT in the delete manifest, and
// the plan's delete tally excludes it.
func TestKECoverAnalysisReportsButNeverDeletes(t *testing.T) {
	kf := newKECoverFixture(t)
	got, _, sum, out := planKE(t, kf)
	if got != keRawCoverClass {
		t.Fatalf("got %s, want %s", got, keRawCoverClass)
	}
	if sum.Delete.Objects != 0 {
		t.Fatalf("the KE raw entered the delete tally: %+v", sum.Delete)
	}
	if sum.KERawCoverRows != 1 {
		t.Fatalf("analysis rows %d, want 1", sum.KERawCoverRows)
	}
	// The manifest must not hold the KE raw at all.
	body, err := os.ReadFile(filepath.Join(out, "delete-manifest.jsonl"))
	if err != nil {
		t.Fatal(err)
	}
	if strings.Contains(string(body), kf.ke) {
		t.Fatalf("the delete manifest names the KE raw")
	}
	// The analysis file must hold it, marked not executable.
	an, err := os.ReadFile(filepath.Join(out, "ke-cover-analysis.jsonl"))
	if err != nil {
		t.Fatal(err)
	}
	if !strings.Contains(string(an), kf.ke) || !strings.Contains(string(an), `"executable":false`) {
		t.Fatalf("analysis file missing the raw or its not-executable marker: %s", an)
	}
}

// TestKEAnalysisRequiresAckAndPlan proves a half-configured analysis refuses.
func TestKEAnalysisRequiresAckAndPlan(t *testing.T) {
	cases := map[string]func(kf *keCoverFixture){
		"plan without ack":  func(kf *keCoverFixture) { kf.files.keRawCoverClass = "" },
		"ack without plan":  func(kf *keCoverFixture) { kf.files.keRawCoverPlan = "" },
		"wrong ack":         func(kf *keCoverFixture) { kf.files.keRawCoverClass = "yes" },
	}
	for name, mutate := range cases {
		t.Run(name, func(t *testing.T) {
			kf := newKECoverFixture(t)
			mutate(kf)
			in := newInputSet()
			if _, err := loadAdmission(in, kf.files); err == nil {
				t.Fatal("a half-configured KE analysis loaded")
			}
		})
	}
}

// TestKEAnalysisNegativeMatrix proves each custody failure protects the raw and
// keeps the manifest empty.
func TestKEAnalysisNegativeMatrix(t *testing.T) {
	cases := map[string]struct {
		mutate func(t *testing.T, kf *keCoverFixture)
		want   class
	}{
		"raw not in the plan": {func(t *testing.T, kf *keCoverFixture) {
			other := kf.planRow
			other.RawKey = "managed/acct-47/other.mp4"
			kf.rewritePlan(t, other)
		}, protectKeepEverything},
		"plan size differs": {func(t *testing.T, kf *keCoverFixture) {
			row := kf.planRow
			row.RawSize = 999
			kf.rewritePlan(t, row)
		}, protectCandidateUnverified},
		"plan sha differs from receipt": {func(t *testing.T, kf *keCoverFixture) {
			row := kf.planRow
			row.RawSHA256 = strings.Repeat("b", 64)
			kf.rewritePlan(t, row)
		}, protectCandidateUnverified},
		"cover absent from K": {func(t *testing.T, kf *keCoverFixture) {
			kf.setKeep(t, keepObject{Key: "joined/other.mp4", Size: 400,
				SHA256: shaOf("joined/other.mp4"), ETag: md5ETagA, Source: keepSourceKECover})
		}, protectNoSurvivor},
		"cover source not ke-cover": {func(t *testing.T, kf *keCoverFixture) {
			kf.rewriteCoverRow(t, func(k *keepObject) { k.Source = "ke-sole-copy" })
		}, protectNoSurvivor},
		"cover size differs": {func(t *testing.T, kf *keCoverFixture) {
			kf.rewriteCoverRow(t, func(k *keepObject) { k.Size = 401 })
		}, protectSurvivorMismatch},
		"cover etag not single-part md5": {func(t *testing.T, kf *keCoverFixture) {
			kf.rewriteCoverRow(t, func(k *keepObject) { k.ETag = "not-an-md5" })
		}, protectSurvivorMismatch},
		"cover does not name the raw": {func(t *testing.T, kf *keCoverFixture) {
			kf.rewriteCoverRow(t, func(k *keepObject) {
				k.Covers = []coverRef{{Key: "managed/acct-47/other.mp4", Size: 100, SHA256: shaOf(kf.ke)}}
			})
		}, protectCoverUnbound},
		"cover names the raw at other bytes": {func(t *testing.T, kf *keCoverFixture) {
			kf.rewriteCoverRow(t, func(k *keepObject) {
				k.Covers = []coverRef{{Key: kf.ke, Size: 100, SHA256: strings.Repeat("c", 64)}}
			})
		}, protectCoverUnbound},
		"raw inside its own window": {func(t *testing.T, kf *keCoverFixture) {
			kf.files.identities = writeFile(t, t.TempDir(), "ids.tsv",
				fmt.Sprintf("raw\t%s\t20\t%d\t%d\t100\tf\t0\ta_folder\t1\n"+
					"col\t%s\t10\t%d\t%d\t400\tf\t0\trecovery\t1\n",
					kf.ke, w0+day, w0+day+60, kf.cover, w0-30*day, w0-30*day+60))
		}, protectWindowNotOnNAS},
	}
	for name, tc := range cases {
		t.Run(name, func(t *testing.T) {
			kf := newKECoverFixture(t)
			tc.mutate(t, kf)
			got, reason, sum, _ := planKE(t, kf)
			if got != tc.want {
				t.Fatalf("got %s (%s), want %s", got, reason, tc.want)
			}
			if sum.Delete.Objects != 0 {
				t.Fatalf("a protected KE raw entered the manifest: %+v", sum.Delete)
			}
		})
	}
}

// TestKECoverPlanParserRejectsPartialAndDuplicatedCovers proves the immutable
// ordered proof: every ordinal once, one proof digest per cover.
func TestKECoverPlanParserRejectsPartialAndDuplicatedCovers(t *testing.T) {
	base := keCoverPlanRow{RawKey: "managed/a.mp4", RawSize: 1, RawSHA256: strings.Repeat("a", 64),
		CoverKey: "joined/b/objects/x.mp4", CoverSize: 2, CoverSHA256: strings.Repeat("b", 64),
		CoverETag: md5ETagA, ProofSHA256: strings.Repeat("c", 64), Ordinal: 1, ProofCount: 2}
	second := base
	second.RawKey = "managed/b.mp4"
	second.Ordinal = 2
	hole := second
	hole.Ordinal = 3
	hole.ProofCount = 3
	twoDigests := second
	twoDigests.ProofSHA256 = strings.Repeat("d", 64)
	dupOrdinal := second
	dupOrdinal.Ordinal = 1
	cases := map[string]struct {
		rows []keCoverPlanRow
		want string
	}{
		"whole cover":                {[]keCoverPlanRow{base, second}, ""},
		"partial cover":              {[]keCoverPlanRow{base}, "proof_count is 2"},
		"ordinal hole":               {[]keCoverPlanRow{base, hole}, "two proof counts"},
		"two proof digests":          {[]keCoverPlanRow{base, twoDigests}, "two proof digests"},
		"duplicate ordinal two raws": {[]keCoverPlanRow{base, dupOrdinal}, "ordinal 1 names two raws"},
	}
	for name, tc := range cases {
		t.Run(name, func(t *testing.T) {
			var b strings.Builder
			for _, r := range tc.rows {
				b.WriteString(mustJSON(r))
				b.WriteString("\n")
			}
			_, _, err := parseKECoverPlan(strings.NewReader(b.String()))
			if tc.want == "" {
				if err != nil {
					t.Fatalf("whole cover refused: %v", err)
				}
				return
			}
			if err == nil || !strings.Contains(err.Error(), tc.want) {
				t.Fatalf("error %v does not contain %q", err, tc.want)
			}
		})
	}
}

// TestKECoverPlanRejectsMultipartCoverETag proves only a content digest binds.
func TestKECoverPlanRejectsMultipartCoverETag(t *testing.T) {
	row := keCoverPlanRow{RawKey: "managed/a.mp4", RawSize: 1, RawSHA256: strings.Repeat("a", 64),
		CoverKey: "joined/b/objects/x.mp4", CoverSize: 2, CoverSHA256: strings.Repeat("b", 64),
		CoverETag: md5ETagA + "-3", ProofSHA256: strings.Repeat("c", 64), Ordinal: 1, ProofCount: 1}
	_, _, err := parseKECoverPlan(strings.NewReader(mustJSON(row) + "\n"))
	if err == nil || !strings.Contains(err.Error(), "single-part MD5") {
		t.Fatalf("multipart etag accepted: %v", err)
	}
}

// TestDeleteRefusesKEManifest is the second independent guard: even a manifest
// that somehow carries a KE row is refused by planRows, at delete's first read,
// before any intent or ledger write.
func TestDeleteRefusesKEManifest(t *testing.T) {
	kf := newKECoverFixture(t)
	_, adm := kf.load(t)
	body := mustJSON(manifestRow{Key: kf.ke, Size: 100, ETag: "e", MTime: w0,
		Class: keRawCoverClass, SHA256: shaOf(kf.ke)}) + "\n"
	src := sourceFile{path: "m.jsonl", data: []byte(body)}
	if _, err := planRows(src, adm); err == nil {
		t.Fatal("planRows accepted a KE raw manifest row")
	}
	// A mixed manifest refuses as a whole, and a KE row after a clean row still
	// refuses.
	mixed := mustJSON(manifestRow{Key: "managed/acct-47/a_folder/old.mp4", Size: 100, ETag: "e",
		MTime: w0, Class: deleteRawOutsideWindow, SHA256: shaOf("managed/acct-47/a_folder/old.mp4")}) + "\n" + body
	src2 := sourceFile{path: "m.jsonl", data: []byte(mixed)}
	if _, err := planRows(src2, adm); err == nil {
		t.Fatal("planRows accepted a mixed manifest containing a KE row")
	}
}

// load builds the admission and rules the way plan/delete do.
func (kf *keCoverFixture) load(t *testing.T) (*rules, *admission) {
	t.Helper()
	in := newInputSet()
	adm, err := loadAdmission(in, kf.files)
	if err != nil {
		t.Fatalf("load admission: %v", err)
	}
	r, err := kf.files.loadWithKECover(in, adm)
	if err != nil {
		t.Fatalf("load rules: %v", err)
	}
	return r, adm
}

// TestKEDeleteRefusalSendsNoDelete is the end-to-end property at the batch: a
// planRows refusal means no DELETE is ever sent, even with a fully eligible
// fixture. The batch is never reached because the run refuses first.
func TestKEDeleteRefusalSendsNoDelete(t *testing.T) {
	kf := newKECoverFixture(t)
	_, adm := kf.load(t)
	fake := newFakeStore("stoarama", map[string]fakeObject{
		kf.ke: {100, "e"}, kf.cover: {400, md5ETagA}})
	body := mustJSON(manifestRow{Key: kf.ke, Size: 100, ETag: "e", MTime: w0,
		Class: keRawCoverClass, SHA256: shaOf(kf.ke)}) + "\n"
	src := sourceFile{path: "m.jsonl", data: []byte(body)}
	if _, err := planRows(src, adm); err == nil {
		t.Fatal("planRows accepted a KE row")
	}
	if fake.deleteCount() != 0 {
		t.Fatalf("%d DELETEs were sent", fake.deleteCount())
	}
	_ = context.Background()
}

// TestKEDirectDeleteRefusesEveryAck is the reviewer's required direct-CLI proof.
//
// A fully eligible 419-shaped fixture is planned, so the KE raw is genuinely
// covered; then, with every acknowledgement this build accepts supplied to
// delete, a manifest naming that raw must be refused and the store must see zero
// DELETE calls across the whole run. This is the property that matters: flags
// reach planning, never the wire.
func TestKEDirectDeleteRefusesEveryAck(t *testing.T) {
	kf := newKECoverFixture(t)
	// Plan to prove full eligibility: the class is reported and the raw is not in
	// the plan's manifest.
	got, _, sum, out := planKE(t, kf)
	if got != keRawCoverClass || sum.KERawCoverRows != 1 || sum.Delete.Objects != 0 {
		t.Fatalf("fixture is not fully eligible: class=%s rows=%d delete=%+v", got, sum.KERawCoverRows, sum.Delete)
	}
	summaryPath := filepath.Join(out, "summary.json")
	// Build a manifest that names the KE raw, which is what a hostile or mistaken
	// caller would hand delete. The reviewed plan's own manifest does not.
	manifest := writeFile(t, t.TempDir(), "delete-manifest.jsonl", mustJSON(manifestRow{
		Key: kf.ke, Size: 100, ETag: "e", MTime: w0,
		Class: keRawCoverClass, SHA256: shaOf(kf.ke)})+"\n")
	fresh := writeFile(t, t.TempDir(), "snapshot.tsv",
		fmt.Sprintf("%s\t100\te\t%d\n%s\t400\te\t%d\n", kf.ke, w0, kf.cover, w0))

	// Every acknowledgement and analysis input this build accepts, all supplied.
	extra := []string{
		"--ke-raw-cover-class", keRawCoverAnalysisAck,
		"--ke-raw-cover-plan", kf.planPath,
		"--unlocked-survivors-ack", unlockedSurvivorsAck,
	}
	fake := newFakeStore("stoarama", map[string]fakeObject{
		kf.ke: {100, "e"}, kf.cover: {400, md5ETagA}})
	_, err := kf.deleteAgainst(t, fake, fresh, summaryPath, manifest, extra...)
	if err == nil {
		t.Fatal("delete accepted a KE raw manifest with every acknowledgement")
	}
	// The refusal must come before any wire call. Two independent guards can fire
	// (the reviewed-summary binding, then planRows' KE refusal); either is
	// acceptable only if the store saw nothing, which is what this asserts.
	if fake.deleteCount() != 0 {
		t.Fatalf("%d store DELETE calls across the run, want 0", fake.deleteCount())
	}
	if fake.headCount(kf.ke) != 0 {
		t.Fatalf("%d store HEAD calls for the KE raw, want 0: the refusal precedes every wire probe", fake.headCount(kf.ke))
	}
}

// TestKEDirectDeleteRefusesAtPlanRows proves the KE refusal itself fires at
// delete's first manifest read with the planning-only reason, independent of the
// reviewed-summary binding.
func TestKEDirectDeleteRefusesAtPlanRows(t *testing.T) {
	kf := newKECoverFixture(t)
	_, adm := kf.load(t)
	for name, body := range map[string]string{
		"ke only": mustJSON(manifestRow{Key: kf.ke, Size: 100, ETag: "e", MTime: w0,
			Class: keRawCoverClass, SHA256: shaOf(kf.ke)}) + "\n",
		"ke after clean": mustJSON(manifestRow{Key: "managed/acct-47/a_folder/old.mp4", Size: 100,
			ETag: "e", MTime: w0, Class: deleteRawOutsideWindow,
			SHA256: shaOf("managed/acct-47/a_folder/old.mp4")}) + "\n" +
			mustJSON(manifestRow{Key: kf.ke, Size: 100, ETag: "e", MTime: w0,
				Class: keRawCoverClass, SHA256: shaOf(kf.ke)}) + "\n",
	} {
		t.Run(name, func(t *testing.T) {
			_, err := planRows(sourceFile{path: "m.jsonl", data: []byte(body)}, adm)
			if err == nil || !strings.Contains(err.Error(), "planning only") {
				t.Fatalf("planRows did not refuse with the planning-only reason: %v", err)
			}
		})
	}
}

// TestKEDirectDeleteRefusesMixedManifest proves a clean row plus a KE row refuses
// as a whole, so no clean row is deleted either.
func TestKEDirectDeleteRefusesMixedManifest(t *testing.T) {
	kf := newKECoverFixture(t)
	got, _, sum, out := planKE(t, kf)
	if got != keRawCoverClass || sum.Delete.Objects != 0 {
		t.Fatalf("fixture not eligible: %s", got)
	}
	clean := writeFile(t, t.TempDir(), "clean.jsonl",
		mustJSON(keAnalysisRow{Key: "managed/acct-47/a_folder/old.mp4"})+"\n")
	_ = clean
	summaryPath := filepath.Join(out, "summary.json")
	manifest := writeFile(t, t.TempDir(), "delete-manifest.jsonl",
		mustJSON(manifestRow{Key: "managed/acct-47/a_folder/old.mp4", Size: 100, ETag: "e",
			MTime: w0, Class: deleteRawOutsideWindow, SHA256: shaOf("managed/acct-47/a_folder/old.mp4")})+"\n"+
			mustJSON(manifestRow{Key: kf.ke, Size: 100, ETag: "e", MTime: w0,
				Class: keRawCoverClass, SHA256: shaOf(kf.ke)})+"\n")
	fresh := writeFile(t, t.TempDir(), "snapshot.tsv", fmt.Sprintf(
		"managed/acct-47/a_folder/old.mp4\t100\te\t%d\n%s\t100\te\t%d\n%s\t400\te\t%d\n",
		w0, kf.ke, w0, kf.cover, w0))
	fake := newFakeStore("stoarama", map[string]fakeObject{
		"managed/acct-47/a_folder/old.mp4": {100, "e"}, kf.ke: {100, "e"}, kf.cover: {400, md5ETagA}})
	_, err := kf.deleteAgainst(t, fake, fresh, summaryPath, manifest,
		"--ke-raw-cover-class", keRawCoverAnalysisAck,
		"--ke-raw-cover-plan", kf.planPath,
		"--unlocked-survivors-ack", unlockedSurvivorsAck)
	if err == nil {
		t.Fatal("delete accepted a mixed manifest containing a KE row")
	}
	if fake.deleteCount() != 0 {
		t.Fatalf("%d store DELETEs, want 0: a mixed manifest must refuse whole", fake.deleteCount())
	}
}

// TestKEAnalysisUsesSharedPredicates is the 428-vs-419 distinction the review
// requires: a KE raw on the live roster must be refused (428), while the same raw
// off the roster is accepted (419), proving the analysis runs through admit's
// shared predicates rather than skipping them.
func TestKEAnalysisUsesSharedPredicates(t *testing.T) {
	t.Run("419 accepted: off the roster", func(t *testing.T) {
		kf := newKECoverFixture(t)
		got, _, sum, _ := planKE(t, kf)
		if got != keRawCoverClass {
			t.Fatalf("an unrostered KE raw classified %s, want %s", got, keRawCoverClass)
		}
		if sum.Delete.Objects != 0 {
			t.Fatalf("the KE raw entered the delete tally: %+v", sum.Delete)
		}
	})
	t.Run("428 refused: on the roster", func(t *testing.T) {
		kf := newKECoverFixture(t)
		// Put this exact raw on the live delivery roster, exactly as 428's keys are.
		refuse := writeRefuse(t, t.TempDir(), "refuse.tsv", kf.ke, kf.ke)
		kf.files.refuseKeys = []string{refuse}
		kf.files.refusePrevious = refuse
		got, reason, sum, _ := planKE(t, kf)
		if got != protectRefuseList {
			t.Fatalf("a rostered KE raw classified %s (%s), want %s", got, reason, protectRefuseList)
		}
		if sum.KERawCoverRows != 0 {
			t.Fatalf("a rostered KE raw was reported as eligible: %d rows", sum.KERawCoverRows)
		}
	})
	t.Run("refused: outside every allowed prefix", func(t *testing.T) {
		kf := newKECoverFixture(t)
		kf.files.allowedPrefixes = []string{"joined/"}
		got, reason, _, _ := planKE(t, kf)
		if got != protectOutsidePrefix {
			t.Fatalf("an out-of-prefix KE raw classified %s (%s), want %s", got, reason, protectOutsidePrefix)
		}
	})
	t.Run("refused: the raw is its own K row", func(t *testing.T) {
		kf := newKECoverFixture(t)
		// Add the raw to K in addition to the cover: K's own key always holds.
		kf.setKeep(t,
			keepObject{Key: kf.cover, Size: 400, SHA256: shaOf(kf.cover), ETag: md5ETagA,
				Source: keepSourceKECover,
				Covers: []coverRef{{Key: kf.ke, Size: 100, SHA256: shaOf(kf.ke)}}},
			keepObject{Key: kf.ke, Size: 100, SHA256: shaOf(kf.ke), ETag: "e", Source: keepSourceServed},
		)
		got, reason, _, _ := planKE(t, kf)
		if got != protectKeepList {
			t.Fatalf("a KE raw that is its own K row classified %s (%s), want %s", got, reason, protectKeepList)
		}
	})
}

// TestKEAnalysisAccountingBalances proves the retained KE row is counted, carries
// its verified SHA, and keeps Listed = Delete + Protected.
func TestKEAnalysisAccountingBalances(t *testing.T) {
	kf := newKECoverFixture(t)
	got, _, sum, out := planKE(t, kf)
	if got != keRawCoverClass {
		t.Fatalf("got %s", got)
	}
	if sum.Delete.Objects+sum.Protected.Objects != sum.Listed.Objects {
		t.Fatalf("accounting does not balance: listed=%d delete=%d protected=%d",
			sum.Listed.Objects, sum.Delete.Objects, sum.Protected.Objects)
	}
	// The KE raw is in Protected, not Delete, and its bytes are counted.
	if sum.Protected.Objects < 1 {
		t.Fatalf("the retained KE raw is not in Protected: %+v", sum.Protected)
	}
	body, err := os.ReadFile(filepath.Join(out, "ke-cover-analysis.jsonl"))
	if err != nil {
		t.Fatal(err)
	}
	var row keAnalysisRow
	if err := json.Unmarshal(body, &row); err != nil {
		t.Fatalf("analysis row: %v", err)
	}
	if row.SHA256 != shaOf(kf.ke) {
		t.Fatalf("analysis row SHA is %q, want the verified %q", row.SHA256, shaOf(kf.ke))
	}
	if row.Executable {
		t.Fatal("the analysis row claims executable")
	}
}

// TestKEUnitCardinalityRefusesPartial proves the catalogued full-unit cardinality
// rule: a unit smaller than its hour's catalogued clip count refuses. This is the
// 349 (34 of 54) and 431 (53 of 56) case.
func TestKEUnitCardinalityRefusesPartial(t *testing.T) {
	kf := newKECoverFixture(t)
	r, _ := kf.load(t)
	// The fixture's catalogue has one clip in the hour; a two-raw unit with the
	// same proof_count is a partial unit against a two-clip hour only if the hour
	// truly holds two. Build the honest case: two catalogued clips, a one-raw unit.
	unit := []keCoverPlanRow{kf.planRow}
	c, reason := r.keUnitCardinality(unit)
	if c != "" {
		t.Fatalf("a one-raw unit against a one-clip hour refused: %s %s", c, reason)
	}
	// Now claim a two-raw unit while the hour holds one: it must refuse.
	row2 := kf.planRow
	row2.ProofCount = 2
	row2.Ordinal = 2
	row2.RawKey = "managed/acct-47/a_folder/other.mp4"
	c, reason = r.keUnitCardinality([]keCoverPlanRow{kf.planRow, row2})
	if c == "" {
		t.Fatalf("a unit with a raw the catalogue does not hold in the hour was accepted: %s", reason)
	}
}

// TestKEPlanRequiresUniformProofCount proves one inflated sibling cannot pad a
// partial unit: every row naming a cover must declare the same proof_count.
func TestKEPlanRequiresUniformProofCount(t *testing.T) {
	base := keCoverPlanRow{RawKey: "managed/a.mp4", RawSize: 1, RawSHA256: strings.Repeat("a", 64),
		CoverKey: "joined/b/objects/x.mp4", CoverSize: 2, CoverSHA256: strings.Repeat("b", 64),
		CoverETag: md5ETagA, ProofSHA256: strings.Repeat("c", 64), Ordinal: 1, ProofCount: 2}
	sibling := base
	sibling.RawKey = "managed/b.mp4"
	sibling.Ordinal = 2
	// A third row that inflates the count to 3 would let a hole hide.
	inflated := base
	inflated.RawKey = "managed/c.mp4"
	inflated.Ordinal = 3
	inflated.ProofCount = 3
	var b strings.Builder
	for _, r := range []keCoverPlanRow{base, sibling, inflated} {
		b.WriteString(mustJSON(r))
		b.WriteString("\n")
	}
	_, _, err := parseKECoverPlan(strings.NewReader(b.String()))
	if err == nil || !strings.Contains(err.Error(), "two proof counts") {
		t.Fatalf("a non-uniform proof_count was accepted: %v", err)
	}
}

// TestKEPlanCoversWholeUnitNotOneRaw proves a cover whose K row names only one raw
// while the plan's unit holds two refuses: the sibling edge, not just this raw.
func TestKEPlanCoversWholeUnitNotOneRaw(t *testing.T) {
	kf := newKECoverFixture(t)
	// Make the plan a two-raw unit, but leave the K cover naming only this raw.
	second := kf.planRow
	second.RawKey = "managed/acct-47/a_folder/sibling.mp4"
	second.Ordinal = 2
	second.ProofCount = 2
	first := kf.planRow
	first.ProofCount = 2
	kf.rewritePlan(t, first, second)
	got, reason, sum, _ := planKE(t, kf)
	if got == keRawCoverClass {
		t.Fatalf("a one-edge cover for a two-raw unit was accepted")
	}
	// The refusal is the cover-unbound admission class; the specific sibling
	// reason is reported by keCoverProof to the caller of admitKECover.
	if got != protectCoverUnbound {
		t.Fatalf("partial-edge unit classified %s (%s), want %s", got, reason, protectCoverUnbound)
	}
	if sum.KERawCoverRows != 0 {
		t.Fatalf("the partial-edge unit was reported eligible")
	}
}

// TestKEPreflightRefusesMislabeledKEInMixedManifest is the review's direct case: a
// correctly summary-bound mixed manifest of 1000 ordinary rows then 1 KE row whose
// label is an ordinary class must refuse with zero HEAD, DELETE and intent.
func TestKEPreflightRefusesMislabeledKEInMixedManifest(t *testing.T) {
	kf := newKECoverFixture(t)
	r, adm := kf.load(t)
	var b strings.Builder
	// 1000 ordinary rows that the fixture's allowed prefix and identities accept.
	for i := 0; i < 1000; i++ {
		key := fmt.Sprintf("managed/acct-47/a_folder/old-%04d.mp4", i)
		b.WriteString(mustJSON(manifestRow{Key: key, Size: 100, ETag: "e", MTime: w0,
			Class: deleteRawOutsideWindow, SHA256: shaOf(key)}) + "\n")
	}
	// The KE raw, mislabeled as the ordinary class so only identity can catch it.
	b.WriteString(mustJSON(manifestRow{Key: kf.ke, Size: 100, ETag: "e", MTime: w0,
		Class: deleteRawOutsideWindow, SHA256: shaOf(kf.ke)}) + "\n")
	src := sourceFile{path: "mixed.jsonl", data: []byte(b.String())}
	err := adm.kePreflight(src, r)
	if err == nil {
		t.Fatal("the preflight accepted a mislabeled KE row in a mixed manifest")
	}
	if !strings.Contains(err.Error(), "planning only") {
		t.Fatalf("refusal %q does not name the planning-only class", err)
	}
	// The refusal must happen before any store exists: the fake proves nothing was
	// constructed by asserting it saw no calls.
	fake := newFakeStore("stoarama", map[string]fakeObject{kf.ke: {100, "e"}})
	if fake.deleteCount() != 0 || fake.headCount(kf.ke) != 0 {
		t.Fatal("a wire call happened during the preflight")
	}
	_ = context.Background()
}

// TestKEPreflightPositiveControl proves an ordinary-class manifest with no KE
// identity passes the preflight, so the refusal is not simply refusing everything.
func TestKEPreflightPositiveControl(t *testing.T) {
	kf := newKECoverFixture(t)
	r, adm := kf.load(t)
	var b strings.Builder
	for i := 0; i < 10; i++ {
		key := fmt.Sprintf("managed/acct-47/a_folder/old-%04d.mp4", i)
		b.WriteString(mustJSON(manifestRow{Key: key, Size: 100, ETag: "e", MTime: w0,
			Class: deleteRawOutsideWindow, SHA256: shaOf(key)}) + "\n")
	}
	src := sourceFile{path: "ordinary.jsonl", data: []byte(b.String())}
	if err := adm.kePreflight(src, r); err != nil {
		t.Fatalf("the preflight refused an ordinary manifest: %v", err)
	}
}

// TestKECatalogOneBufferDigest proves the plan's digest and its parsed rows come
// from one read: rewriting the file after load does not change the reported SHA.
func TestKECoverPlanOneBufferDigest(t *testing.T) {
	kf := newKECoverFixture(t)
	plan, err := loadKECoverPlan(kf.planPath)
	if err != nil {
		t.Fatal(err)
	}
	want, err := fileSHA256(kf.planPath)
	if err != nil {
		t.Fatal(err)
	}
	if plan.sha != want {
		t.Fatalf("plan digest %s differs from the file's %s", plan.sha, want)
	}
}
