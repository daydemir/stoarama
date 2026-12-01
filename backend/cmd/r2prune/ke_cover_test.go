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

	"github.com/daydemir/stoarama/backend/internal/r2"
)

// The KE raw cover class: deleteRawKECovered.
//
// These tests are the review contract. Every negative case must protect, and no
// negative case may put a key in the delete manifest or reach the wire. The
// positive case must admit exactly one class, and the wire must refuse rather
// than retry when the DELETE is held.

// keCoverFixture extends the shared admission fixture with the KE raw cover inputs:
// one KE raw outside its window, covered by a ke-cover K row whose plan pins it.
type keCoverFixture struct {
	*admissionFixture
	planPath    string
	intentsPath string
	planRow     keCoverPlanRow
}

// newKECoverFixture builds the KE raw cover shape on top of the shared fixture.
//
// The candidate is the fixture's own KE raw on stream 20 (Keep Everything),
// which lies wholly before its pinned window. Its cover is the fixture's
// ke-cover output. The plan names the raw at exactly its bytes and ordinal 1 of
// 1, so the cover is a whole-hour (single-raw) cover.
func newKECoverFixture(t *testing.T) *keCoverFixture {
	t.Helper()
	f := newAdmissionFixture(t)
	// Use the fixture's candidate as the KE raw: the base fixture rosters its
	// "ke" key on purpose, and a rostered key must stay protected, so the class
	// is exercised on the key that is not rostered. Moving its identity to the KE
	// stream makes it a KE raw with an unambiguous own stream.
	ke, cover := f.cand, f.cover
	f.ke = ke
	f.sizes[ke] = 100
	// The raw on the KE stream and the covering output, so both listing rows have
	// an identity. The output is a collated identity outside any window.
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
	dir := t.TempDir()
	kf := &keCoverFixture{
		admissionFixture: f,
		planPath:         writeFile(t, dir, "ke-plan.jsonl", mustJSON(row)+"\n"),
		intentsPath:      filepath.Join(dir, "intents.jsonl"),
		planRow:          row,
	}
	kf.enableClass()
	// The plan and the keep row must agree on a real single-part MD5, and the
	// cover must name this raw; rebuild the keep list to that exact shape.
	kf.rewriteCoverRow(t, nil)
	return kf
}

// enableClass pins the acknowledgement, the plan, the intent log and the
// unlocked acknowledgement the class requires.
func (kf *keCoverFixture) enableClass() {
	kf.files.keRawCoverClass = keRawCoverAck
	kf.files.keRawCoverPlan = kf.planPath
	kf.files.keRawCoverIntents = kf.intentsPath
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

// load builds the admission and rules from the fixture, the same way delete does.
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


// planKE plans one listing holding the KE raw and its cover and reads back the
// raw's classified row, so the fixture's own candidate is never the subject.
func planKE(t *testing.T, kf *keCoverFixture) (class, string, summary) {
	t.Helper()
	dir := t.TempDir()
	listing := writeFile(t, dir, "snapshot.tsv", strings.Join([]string{
		strings.Join([]string{kf.ke, strconv.FormatInt(kf.sizes[kf.ke], 10), "e", strconv.FormatInt(w0, 10)}, "\t"),
		strings.Join([]string{kf.cover, strconv.FormatInt(kf.sizes[kf.cover], 10), "e", strconv.FormatInt(w0, 10)}, "\t"),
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
	return got, reason, sum
}

// TestKECoverClassIsOffByDefault is the first and most important test: with no
// acknowledgement the KE raw is protected exactly as before this class existed.
func TestKECoverClassIsOffByDefault(t *testing.T) {
	kf := newKECoverFixture(t)
	kf.files.keRawCoverClass = ""
	kf.files.keRawCoverPlan = ""
	kf.files.keRawCoverIntents = ""
	got, reason, sum := planKE(t, kf)
	if got != protectKeepEverything {
		t.Fatalf("KE raw admitted as %s (%s); the class must be off by default", got, reason)
	}
	if sum.Delete.Objects != 0 {
		t.Fatalf("manifest carries %d deletes with the class off", sum.Delete.Objects)
	}
}

// TestKECoverClassRequiresPlanAndLog proves a half-enabled class refuses.
func TestKECoverClassRequiresPlanAndLog(t *testing.T) {
	cases := map[string]func(kf *keCoverFixture){
		"no plan":         func(kf *keCoverFixture) { kf.files.keRawCoverPlan = "" },
		"no intent log":   func(kf *keCoverFixture) { kf.files.keRawCoverIntents = "" },
		"wrong ack":       func(kf *keCoverFixture) { kf.files.keRawCoverClass = "yes" },
		"no unlocked ack": func(kf *keCoverFixture) { kf.files.unlockedAck = "" },
	}
	for name, mutate := range cases {
		t.Run(name, func(t *testing.T) {
			kf := newKECoverFixture(t)
			mutate(kf)
			in := newInputSet()
			if _, err := loadAdmission(in, kf.files); err == nil {
				t.Fatal("a half-enabled KE raw cover class loaded; it must refuse")
			}
		})
	}
}

// TestKECoverAdmitsOneVerifiedCover is the positive case: exactly one class.
func TestKECoverAdmitsOneVerifiedCover(t *testing.T) {
	kf := newKECoverFixture(t)
	got, reason, sum := planKE(t, kf)
	if got != deleteRawKECovered {
		t.Fatalf("got %s (%s), want %s", got, reason, deleteRawKECovered)
	}
	if sum.Delete.Objects != 1 || sum.Delete.Bytes != 100 {
		t.Fatalf("manifest is %+v, want one object of 100 bytes", sum.Delete)
	}
}

// TestKECoverPlanDigestIsPinned proves the plan digest lands in the summary.
func TestKECoverPlanDigestIsPinned(t *testing.T) {
	kf := newKECoverFixture(t)
	dir := t.TempDir()
	out := filepath.Join(dir, "plan")
	listing := writeFile(t, dir, "snapshot.tsv", fmt.Sprintf("%s\t100\te\t%d\n%s\t400\te\t%d\n",
		kf.ke, w0, kf.cover, w0))
	if err := runPlan(append([]string{"--snapshot", listing, "--out", out}, kf.ruleFlags()...)); err != nil {
		t.Fatalf("plan: %v", err)
	}
	raw, err := os.ReadFile(filepath.Join(out, "summary.json"))
	if err != nil {
		t.Fatal(err)
	}
	var sum summary
	if err := json.Unmarshal(raw, &sum); err != nil {
		t.Fatal(err)
	}
	if sum.KERawCoverAck != keRawCoverAck {
		t.Fatalf("summary ack is %q, want %q", sum.KERawCoverAck, keRawCoverAck)
	}
	if !isSHA256(sum.KERawCoverPlanSHA256) {
		t.Fatalf("summary plan digest is %q, want 64 hex", sum.KERawCoverPlanSHA256)
	}
}

// TestKECoverNegativeMatrix is the reviewer's matrix: each case must protect and
// must not enter the manifest.
func TestKECoverNegativeMatrix(t *testing.T) {
	cases := map[string]struct {
		mutate func(t *testing.T, kf *keCoverFixture)
		want   class
	}{
		"raw not in the plan": {
			mutate: func(t *testing.T, kf *keCoverFixture) {
				other := kf.planRow
				other.RawKey = "managed/acct-47/ke_folder/other.mp4"
				kf.rewritePlan(t, other)
			},
			want: protectKeepEverything,
		},
		"plan size differs from the listing": {
			mutate: func(t *testing.T, kf *keCoverFixture) {
				row := kf.planRow
				row.RawSize = 999
				kf.rewritePlan(t, row)
			},
			want: protectCandidateUnverified,
		},
		"plan sha differs from the receipt": {
			mutate: func(t *testing.T, kf *keCoverFixture) {
				row := kf.planRow
				row.RawSHA256 = strings.Repeat("b", 64)
				kf.rewritePlan(t, row)
			},
			want: protectCandidateUnverified,
		},
		"cover absent from the keep list": {
			mutate: func(t *testing.T, kf *keCoverFixture) {
				kf.setKeep(t, keepObject{Key: "joined/other.mp4", Size: 400,
					SHA256: shaOf("joined/other.mp4"), ETag: coverETag, Source: keepSourceKECover})
			},
			want: protectNoSurvivor,
		},
		"cover source is not ke-cover": {
			mutate: func(t *testing.T, kf *keCoverFixture) {
				kf.rewriteCoverRow(t, func(k *keepObject) { k.Source = "ke-sole-copy" })
			},
			want: protectNoSurvivor,
		},
		"cover size differs from the keep row": {
			mutate: func(t *testing.T, kf *keCoverFixture) {
				kf.rewriteCoverRow(t, func(k *keepObject) { k.Size = 401 })
			},
			want: protectSurvivorMismatch,
		},
		"cover etag is not a single-part md5": {
			mutate: func(t *testing.T, kf *keCoverFixture) {
				kf.rewriteCoverRow(t, func(k *keepObject) { k.ETag = "not-an-md5" })
			},
			want: protectSurvivorMismatch,
		},
		"cover does not name the raw": {
			mutate: func(t *testing.T, kf *keCoverFixture) {
				kf.rewriteCoverRow(t, func(k *keepObject) {
					k.Covers = []coverRef{{Key: "managed/acct-47/other.mp4", Size: 100, SHA256: shaOf(kf.ke)}}
				})
			},
			want: protectCoverUnbound,
		},
		"cover names the raw at other bytes": {
			mutate: func(t *testing.T, kf *keCoverFixture) {
				kf.rewriteCoverRow(t, func(k *keepObject) {
					k.Covers = []coverRef{{Key: kf.ke, Size: 100, SHA256: strings.Repeat("c", 64)}}
				})
			},
			want: protectCoverUnbound,
		},
		"raw inside its own keep-20 window": {
			mutate: func(t *testing.T, kf *keCoverFixture) {
				kf.files.identities = writeFile(t, t.TempDir(), "ids.tsv",
					fmt.Sprintf("raw\t%s\t20\t%d\t%d\t100\tf\t0\ta_folder\t1\n",
						kf.ke, w0+day, w0+day+60))
			},
			want: protectWindowNotOnNAS,
		},
		"prior intent with no receipt": {
			mutate: func(t *testing.T, kf *keCoverFixture) {
				body := mustJSON(keLogLine{Type: "intent", RawKey: kf.ke,
					At: "2026-12-01T00:00:00Z"}) + "\n"
				if err := os.WriteFile(kf.intentsPath, []byte(body), 0o600); err != nil {
					t.Fatal(err)
				}
			},
			want: protectNoSurvivor,
		},
	}
	for name, tc := range cases {
		t.Run(name, func(t *testing.T) {
			kf := newKECoverFixture(t)
			tc.mutate(t, kf)
			got, reason, sum := planKE(t, kf)
			if got != tc.want {
				t.Fatalf("got %s (%s), want %s", got, reason, tc.want)
			}
			if sum.Delete.Objects != 0 {
				t.Fatalf("a protected KE raw entered the manifest: %+v", sum.Delete)
			}
		})
	}
}

// TestKECoverWireRefusesHeldDelete proves the batch refuses and never retries
// when the candidate no longer HEADs as planned: the per-row gate is what a held
// or changed wire surfaces as, and no DELETE is sent.
func TestKECoverWireRefusesHeldDelete(t *testing.T) {
	kf := newKECoverFixture(t)
	r, adm := kf.load(t)
	o := object{Key: kf.ke, Size: 100, ETag: "e", MTime: w0}
	r.Fresh = map[string]object{kf.ke: o}
	intent := adm.keCoverIntent(o)
	if intent == nil {
		t.Fatal("no intent built for a planned KE raw")
	}
	row := manifestRow{Key: kf.ke, Size: 100, ETag: "e", MTime: w0,
		Class: deleteRawKECovered, SHA256: shaOf(kf.ke), KEIntent: intent}
	fake := newFakeStore("stoarama", map[string]fakeObject{
		kf.ke: {100, "e"}, kf.cover: {400, md5ETagA}})
	// The candidate's own HEAD stops the batch before the wire, which is the same
	// refusal a held boundary surfaces: no DELETE, no receipt.
	fake.headErr[kf.ke] = errHeldDelete{}
	err := deleteBatchOnce(context.Background(), fake, r, adm, []manifestRow{row},
		func([]ledgerRow) error { return nil })
	if err == nil {
		t.Fatal("a candidate that no longer HEADs returned no error")
	}
	if fake.deleteCount() != 0 {
		t.Fatalf("the batch sent %d DELETEs, want 0", fake.deleteCount())
	}
	// The held sentinel itself maps to a non-terminal refusal, never an absence.
	if detail, held := keCoverIntentError(fmt.Errorf("wire: %w", r2.ErrR2DeleteHeld)); !held || detail != "r2_delete_held" {
		t.Fatalf("held sentinel mapped to %q/%v", detail, held)
	}
	if detail, held := keCoverIntentError(fmt.Errorf("wire: %w", r2.ErrLegacyDeleteRetired)); !held || detail != "r2_delete_path_retired" {
		t.Fatalf("retired sentinel mapped to %q/%v", detail, held)
	}
}

// TestKECoverWireGateRefusesWithoutIntent proves the per-row gate refuses a row
// that carries no durable intent.
func TestKECoverWireGateRefusesWithoutIntent(t *testing.T) {
	kf := newKECoverFixture(t)
	_, adm := kf.load(t)
	if err := adm.keCoverWireGate(object{Key: kf.ke, Size: 100, ETag: "e", MTime: w0}, nil); err == nil {
		t.Fatal("the wire gate admitted a KE raw with no intent")
	}
}

// TestKECoverWireGateRefusesOtherPlan proves a row built against another plan
// digest cannot pass the gate.
func TestKECoverWireGateRefusesOtherPlan(t *testing.T) {
	kf := newKECoverFixture(t)
	_, adm := kf.load(t)
	o := object{Key: kf.ke, Size: 100, ETag: "e", MTime: w0}
	other := adm.keCoverIntent(o)
	other.PlanSHA256 = strings.Repeat("e", 64)
	if err := adm.keCoverWireGate(o, other); err == nil {
		t.Fatal("the wire gate admitted an intent from another plan")
	}
}

// TestKECoverPlanParserRejectsPartialAndDuplicatedCovers proves the immutable
// ordered proof: every ordinal present once, one proof digest per cover.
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
		"ordinal hole":               {[]keCoverPlanRow{base, hole}, "proof_count is 3"},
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

// errHeldDelete answers exactly as the held boundary does.
type errHeldDelete struct{}

func (errHeldDelete) Error() string { return "held" }
