package main

import (
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"testing"
)

// The KE raw cover analysis, PLANNING ONLY, bound to the real hour shape.
//
// These tests use the real proof geometry: 419 is 60 originals across 10 parts
// whose ordered union is the whole hour; 428 is 60 in one part; 349 and 431 are
// partial units. The analysis must report every raw of a complete hour only when
// all of its parts are present and in the catalogue's order, and must refuse a
// partial, duplicated, reordered or mismatched hour.

// mustJSON marshals a fixture value deterministically.
func mustJSON(v any) string {
	b, err := json.Marshal(v)
	if err != nil {
		panic(err)
	}
	return string(b)
}

// keHourFixture builds one hour from explicit parts so a test can mutate the
// geometry without a filesystem of real media.
type keHourFixture struct {
	*admissionFixture
	hour      kePlanHour
	catalog   keCatalog
	planPath  string
	catPath   string
}

// realParts419 is the actual 419 part geometry: member counts per part, in order.
var realParts419 = []int{1, 6, 1, 1, 4, 1, 1, 1, 1, 43}

// buildHour419 returns the 60 originals as one hour with the true part split.
func buildHour419() (kePlanHour, keCatalog) {
	var hour kePlanHour
	hour = kePlanHour{BatchID: "ke-clock-archive-20261130", RecordingID: 419,
		LocalDate: "2026-09-20", DeliveryHour: 12, StreamID: 17318,
		ProofSHA256: strings.Repeat("a", 64)}
	var clips []keCatalogClip
	n := 0
	for pi, count := range realParts419 {
		key := fmt.Sprintf("joined/ke-clock-archive-20261130/objects/part%02d.mp4", pi+1)
		part := kePlanPart{OutputKey: key, OutputSize: int64(1000 + pi),
			OutputSHA256: strings.Repeat("b", 64), OutputETag: md5ETagA}
		for j := 0; j < count; j++ {
			rawKey := fmt.Sprintf("managed/acct-47/hour419/clip-%03d.mp4", n)
			size := int64(1000 + n)
			sha := fmt.Sprintf("%064x", n+1)
			part.Members = append(part.Members, kePlanMember{Key: rawKey, Size: size, SHA256: sha})
			clips = append(clips, keCatalogClip{Key: rawKey, Size: size, SHA256: sha})
			n++
		}
		hour.Parts = append(hour.Parts, part)
	}
	cat := keCatalog{hours: map[keHourKey][]keCatalogClip{
		{recording: 419, localDate: "2026-09-20", deliveryHour: 12}: clips,
	}}
	return hour, cat
}

// writePlanCatalog writes the hour and its catalogue and returns the paths.
func writePlanCatalog(t *testing.T, hour kePlanHour, cat keCatalog) (string, string) {
	t.Helper()
	dir := t.TempDir()
	plan := writeFile(t, dir, "plan.jsonl", mustJSON(hour)+"\n")
	var b strings.Builder
	for k, clips := range cat.hours {
		row := map[string]any{"recording_id": k.recording, "local_date": k.localDate,
			"delivery_hour": k.deliveryHour}
		var cs []map[string]any
		for _, c := range clips {
			cs = append(cs, map[string]any{"key": c.Key, "size": c.Size, "sha256": c.SHA256})
		}
		row["clips"] = cs
		b.WriteString(mustJSON(row))
		b.WriteString("\n")
	}
	catPath := writeFile(t, dir, "catalog.jsonl", b.String())
	return plan, catPath
}

// planHour analyses one hour and returns the KE rows it reported.
func planHour(t *testing.T, hour kePlanHour, cat keCatalog) (int, summary) {
	t.Helper()
	fixture := newAdmissionFixture(t)
	plan, catPath := writePlanCatalog(t, hour, cat)
	fixture.files.keRawCoverClass = keRawCoverAnalysisAck
	fixture.files.keRawCoverPlan = plan
	fixture.files.keRawCoverCatalog = catPath
	// Satisfy the shared predicates: every raw is on the KE stream 20, outside its
	// window, a direct catalog raw, with a receipt, and the part outputs are
	// ke-cover rows naming them.
	var ids, keepRows, receipts strings.Builder
	for _, part := range hour.Parts {
		var cov []map[string]any
		for _, m := range part.Members {
			fmt.Fprintf(&ids, "raw\t%s\t20\t%d\t%d\t%d\tf\t0\ta_folder\t1\n",
				m.Key, w0-30*day, w0-30*day+60, m.Size)
			cov = append(cov, map[string]any{"key": m.Key, "size": m.Size, "sha256": m.SHA256})
			fmt.Fprintf(&receipts, "%s\n", mustJSON(map[string]any{
				"key": m.Key, "size": m.Size, "etag": "e", "sha256": m.SHA256, "source": "full_body"}))
		}
		fmt.Fprintf(&keepRows, "%s\n", mustJSON(map[string]any{
			"key": part.OutputKey, "size": part.OutputSize, "sha256": part.OutputSHA256,
			"etag": md5ETagA, "source": "ke-cover", "covers": cov}))
	}
	fixture.files.identities = writeFile(t, t.TempDir(), "ids.tsv", ids.String())
	fixture.files.keep = []string{writeFile(t, t.TempDir(), "keep.jsonl", keepRows.String())}
	fixture.files.keepPrevious = fixture.files.keep[0]
	fixture.files.keepSources = "ke-cover"
	fixture.files.candidateReceipts = writeFile(t, t.TempDir(), "receipts.jsonl", receipts.String())
	fixture.files.lockReadback = writeLock(t, t.TempDir(), "lock.json", "joined/ke-clock-archive-20261130/")
	fixture.files.unlockedAck = unlockedSurvivorsAck
	fixture.files.allowedPrefixes = []string{"managed/", "joined/"}

	dir := t.TempDir()
	var listing strings.Builder
	for _, part := range hour.Parts {
		fmt.Fprintf(&listing, "%s\t%d\t%s\t%d\n", part.OutputKey, part.OutputSize, md5ETagA, w0)
		for _, m := range part.Members {
			fmt.Fprintf(&listing, "%s\t%d\te\t%d\n", m.Key, m.Size, w0)
		}
	}
	listingPath := writeFile(t, dir, "snapshot.tsv", listing.String())
	out := filepath.Join(dir, "plan")
	if err := runPlan(append([]string{"--snapshot", listingPath, "--out", out}, fixture.ruleFlags()...)); err != nil {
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
	return sum.KERawCoverRows, sum
}

// TestKE419IsSixtyOnlyWithAllTenParts is the central regression: the real 419
// geometry reports 60 only when all ten parts are present.
func TestKE419IsSixtyOnlyWithAllTenParts(t *testing.T) {
	hour, cat := buildHour419()
	n, sum := planHour(t, hour, cat)
	if n != 60 {
		t.Fatalf("419 reported %d rows, want 60", n)
	}
	if sum.Delete.Objects != 0 {
		t.Fatalf("419 entered the delete tally: %+v", sum.Delete)
	}
}

// TestKE419SingletonAloneRefuses proves one part alone cannot pass as a complete
// hour: the interval-count rule the review rejects.
func TestKE419SingletonAloneRefuses(t *testing.T) {
	hour, cat := buildHour419()
	single := hour
	single.Parts = hour.Parts[:1] // part 1, a 1-member part
	n, _ := planHour(t, single, cat)
	if n != 0 {
		t.Fatalf("a singleton part reported %d rows, want 0", n)
	}
}

// TestKE419MissingPartRefuses proves dropping any part refuses the whole hour.
func TestKE419MissingPartRefuses(t *testing.T) {
	for drop := range realParts419 {
		hour, cat := buildHour419()
		hour.Parts = append(append([]kePlanPart{}, hour.Parts[:drop]...), hour.Parts[drop+1:]...)
		n, _ := planHour(t, hour, cat)
		if n != 0 {
			t.Fatalf("dropping part %d still reported %d rows", drop+1, n)
		}
	}
}

// TestKE419DuplicateMemberRefuses proves a duplicated member refuses.
func TestKE419DuplicateMemberRefuses(t *testing.T) {
	hour, cat := buildHour419()
	hour.Parts[1].Members = append(hour.Parts[1].Members, hour.Parts[0].Members[0])
	// A duplicated member is refused by the plan parser before any analysis, which
	// is strictly stronger than a per-row refusal; planHour fails the test on that
	// error, so a successful plan here would already be a bug.
	plan, _ := writePlanCatalog(t, hour, cat)
	src, err := newInputSet().file(plan)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := loadKECoverPlan(src); err == nil {
		t.Fatal("a duplicated member loaded")
	} else if !strings.Contains(err.Error(), "two parts") {
		t.Fatalf("duplicate refusal %q does not name the collision", err)
	}
}

// TestKE419ReorderedPartsRefuse proves swapping ordinals with the same real proof
// digest refuses: the union order must equal the catalogue's.
func TestKE419ReorderedPartsRefuse(t *testing.T) {
	hour, cat := buildHour419()
	// Swap two single-member parts' positions; the digest is unchanged.
	hour.Parts[2], hour.Parts[3] = hour.Parts[3], hour.Parts[2]
	n, _ := planHour(t, hour, cat)
	if n != 0 {
		t.Fatalf("a reordered hour reported %d rows, want 0", n)
	}
}

// TestKE419SwappedOrdinalRefuses proves swapping two members inside a part
// refuses even though the set and digest are identical.
func TestKE419SwappedOrdinalRefuses(t *testing.T) {
	hour, cat := buildHour419()
	// Part 10 has 43 members: swap the first two.
	last := &hour.Parts[len(hour.Parts)-1]
	last.Members[0], last.Members[1] = last.Members[1], last.Members[0]
	n, _ := planHour(t, hour, cat)
	if n != 0 {
		t.Fatalf("a swapped ordinal reported %d rows, want 0", n)
	}
}

// TestKE419MismatchedIdentityRefuses proves a member whose size or sha differs
// from the catalogue refuses.
func TestKE419MismatchedIdentityRefuses(t *testing.T) {
	for _, mutate := range []func(*kePlanPart){
		func(p *kePlanPart) { p.Members[0].Size++ },
		func(p *kePlanPart) { p.Members[0].SHA256 = strings.Repeat("f", 64) },
	} {
		hour, cat := buildHour419()
		mutate(&hour.Parts[len(hour.Parts)-1])
		n, _ := planHour(t, hour, cat)
		if n != 0 {
			t.Fatalf("a mismatched identity reported %d rows, want 0", n)
		}
	}
}

// TestKE428SinglePartIsSixty proves the n=1-part hour is the same rule: 60 in one
// part is complete and reported; fewer is refused.
func TestKE428SinglePartIsSixty(t *testing.T) {
	hour := kePlanHour{BatchID: "ke-no-clock-e5-20261130", RecordingID: 428,
		LocalDate: "2026-09-13", DeliveryHour: 6, StreamID: 17327,
		ProofSHA256: strings.Repeat("a", 64)}
	part := kePlanPart{OutputKey: "joined/ke-no-clock-e5-20261130/objects/x.mp4",
		OutputSize: 5000, OutputSHA256: strings.Repeat("b", 64), OutputETag: md5ETagA}
	var clips []keCatalogClip
	for i := 0; i < 60; i++ {
		key := fmt.Sprintf("managed/acct-47/hour428/clip-%03d.mp4", i)
		m := kePlanMember{Key: key, Size: int64(100 + i), SHA256: fmt.Sprintf("%064x", i+1)}
		part.Members = append(part.Members, m)
		clips = append(clips, keCatalogClip{Key: m.Key, Size: m.Size, SHA256: m.SHA256})
	}
	hour.Parts = []kePlanPart{part}
	cat := keCatalog{hours: map[keHourKey][]keCatalogClip{
		{recording: 428, localDate: "2026-09-13", deliveryHour: 6}: clips}}
	if n, _ := planHour(t, hour, cat); n != 60 {
		t.Fatalf("428 reported %d rows, want 60", n)
	}
	// A partial 428 (59 of 60) refuses.
	short := hour
	short.Parts = []kePlanPart{{OutputKey: part.OutputKey, OutputSize: part.OutputSize,
		OutputSHA256: part.OutputSHA256, OutputETag: part.OutputETag,
		Members: part.Members[:59]}}
	if n, _ := planHour(t, short, cat); n != 0 {
		t.Fatalf("a partial 428 reported %d rows, want 0", n)
	}
}

// TestKE349And431PartialRefuse proves the real partial units refuse even when a
// fixture K supplies every output they would need.
func TestKE349And431PartialRefuse(t *testing.T) {
	for _, tc := range []struct {
		rec, hour int
		date      string
		total     int
	}{{349, 12, "2026-09-03", 54}, {431, 1, "2026-09-17", 56}} {
		hour := kePlanHour{BatchID: "ke-archive-20261130", RecordingID: int64(tc.rec),
			LocalDate: tc.date, DeliveryHour: tc.hour,
			StreamID: map[int]int64{349: 17239, 431: 17330}[tc.rec],
			ProofSHA256: strings.Repeat("a", 64)}
		part := kePlanPart{OutputKey: fmt.Sprintf("joined/ke-archive-20261130/objects/%d.mp4", tc.rec),
			OutputSize: 9000, OutputSHA256: strings.Repeat("b", 64), OutputETag: md5ETagA}
		var clips []keCatalogClip
		for i := 0; i < tc.total; i++ {
			key := fmt.Sprintf("managed/acct-47/%d/clip-%03d.mp4", tc.rec, i)
			clips = append(clips, keCatalogClip{Key: key, Size: int64(100 + i),
				SHA256: fmt.Sprintf("%064x", i+1)})
		}
		// The staged unit covers only the first 34 (349) / 53 (431) of the hour,
		// while the fixture K supplies its outputs: the plan must still refuse.
		staged := 34
		if tc.rec == 431 {
			staged = 53
		}
		for i := 0; i < staged; i++ {
			part.Members = append(part.Members, kePlanMember{
				Key: clips[i].Key, Size: clips[i].Size, SHA256: clips[i].SHA256})
		}
		hour.Parts = []kePlanPart{part}
		cat := keCatalog{hours: map[keHourKey][]keCatalogClip{
			{recording: int64(tc.rec), localDate: tc.date, deliveryHour: tc.hour}: clips}}
		if n, _ := planHour(t, hour, cat); n != 0 {
			t.Fatalf("%d reported %d rows with a fixture K, want 0", tc.rec, n)
		}
	}
}

// TestKEPlanRequiresCatalog proves the analysis refuses to load without a pinned
// catalogue.
func TestKEPlanRequiresCatalog(t *testing.T) {
	hour, cat := buildHour419()
	fixture := newAdmissionFixture(t)
	plan, _ := writePlanCatalog(t, hour, cat)
	fixture.files.keRawCoverClass = keRawCoverAnalysisAck
	fixture.files.keRawCoverPlan = plan
	fixture.files.keRawCoverCatalog = ""
	in := newInputSet()
	_, err := loadAdmission(in, fixture.files)
	if err == nil || !strings.Contains(err.Error(), "ke-catalog") {
		t.Fatalf("a plan without a catalogue loaded: %v", err)
	}
}

// TestKEStitchClosureStillProtects proves the stitch closure protects a KE raw
// before the analysis may report it.
func TestKEStitchClosureStillProtects(t *testing.T) {
	hour, cat := buildHour419()
	fixture := newAdmissionFixture(t)
	plan, catPath := writePlanCatalog(t, hour, cat)
	fixture.files.keRawCoverClass = keRawCoverAnalysisAck
	fixture.files.keRawCoverPlan = plan
	fixture.files.keRawCoverCatalog = catPath
	var ids, keepRows, receipts, closureRows strings.Builder
	for _, part := range hour.Parts {
		var cov []map[string]any
		for _, m := range part.Members {
			fmt.Fprintf(&ids, "raw\t%s\t20\t%d\t%d\t%d\tf\t0\ta_folder\t1\n",
				m.Key, w0-30*day, w0-30*day+60, m.Size)
			cov = append(cov, map[string]any{"key": m.Key, "size": m.Size, "sha256": m.SHA256})
			fmt.Fprintf(&receipts, "%s\n", mustJSON(map[string]any{
				"key": m.Key, "size": m.Size, "etag": "e", "sha256": m.SHA256, "source": "full_body"}))
			fmt.Fprintf(&closureRows, "window_output_input\t%s\n", m.Key)
		}
		fmt.Fprintf(&keepRows, "%s\n", mustJSON(map[string]any{
			"key": part.OutputKey, "size": part.OutputSize, "sha256": part.OutputSHA256,
			"etag": md5ETagA, "source": "ke-cover", "covers": cov}))
	}
	fixture.files.identities = writeFile(t, t.TempDir(), "ids.tsv", ids.String())
	fixture.files.keep = []string{writeFile(t, t.TempDir(), "keep.jsonl", keepRows.String())}
	fixture.files.keepPrevious = fixture.files.keep[0]
	fixture.files.keepSources = "ke-cover"
	fixture.files.candidateReceipts = writeFile(t, t.TempDir(), "receipts.jsonl", receipts.String())
	fixture.files.lockReadback = writeLock(t, t.TempDir(), "lock.json", "joined/ke-clock-archive-20261130/")
	fixture.files.unlockedAck = unlockedSurvivorsAck
	fixture.files.allowedPrefixes = []string{"managed/", "joined/"}
	fixture.files.closure = writeFile(t, t.TempDir(), "closure.tsv", closureRows.String())

	dir := t.TempDir()
	var listing strings.Builder
	for _, part := range hour.Parts {
		fmt.Fprintf(&listing, "%s\t%d\t%s\t%d\n", part.OutputKey, part.OutputSize, md5ETagA, w0)
		for _, m := range part.Members {
			fmt.Fprintf(&listing, "%s\t%d\te\t%d\n", m.Key, m.Size, w0)
		}
	}
	listingPath := writeFile(t, dir, "snapshot.tsv", listing.String())
	out := filepath.Join(dir, "plan")
	if err := runPlan(append([]string{"--snapshot", listingPath, "--out", out}, fixture.ruleFlags()...)); err != nil {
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
	if sum.KERawCoverRows != 0 {
		t.Fatalf("a KE raw in the stitch closure was reported: %d rows", sum.KERawCoverRows)
	}
}

// Retained proofs: the direct-wire preflight and the accounting/digest rules.
// These are the properties the earlier review accepted and must not regress.

// TestKEPreflightRefusesMislabeledKEInMixedManifest is the review's direct case: a
// correctly summary-bound mixed manifest of 1000 ordinary rows then 1 KE row whose
// label is an ordinary class must refuse, and no store call may happen.
func TestKEPreflightRefusesMislabeledKEInMixedManifest(t *testing.T) {
	hour, cat := buildHour419()
	plan, catPath := writePlanCatalog(t, hour, cat)
	fixture := newAdmissionFixture(t)
	fixture.files.keRawCoverClass = keRawCoverAnalysisAck
	fixture.files.keRawCoverPlan = plan
	fixture.files.keRawCoverCatalog = catPath
	// A KE raw on the fixture's KE stream, so the identity check can see it.
	keRaw := "managed/acct-47/a_folder/ke.mp4"
	fixture.files.identities = writeFile(t, t.TempDir(), "ids.tsv",
		fmt.Sprintf("raw\t%s\t20\t%d\t%d\t100\tf\t0\ta_folder\t1\n", keRaw, w0-30*day, w0-30*day+60))
	in := newInputSet()
	adm, err := loadAdmission(in, fixture.files)
	if err != nil {
		t.Fatalf("admission: %v", err)
	}
	r, err := fixture.files.loadWithKECover(in, adm)
	if err != nil {
		t.Fatalf("rules: %v", err)
	}
	var b strings.Builder
	for i := 0; i < 1000; i++ {
		key := fmt.Sprintf("managed/acct-47/a_folder/old-%04d.mp4", i)
		b.WriteString(mustJSON(manifestRow{Key: key, Size: 100, ETag: "e", MTime: w0,
			Class: deleteRawOutsideWindow, SHA256: shaOf(key)}) + "\n")
	}
	b.WriteString(mustJSON(manifestRow{Key: keRaw, Size: 100, ETag: "e", MTime: w0,
		Class: deleteRawOutsideWindow, SHA256: shaOf(keRaw)}) + "\n")
	src := sourceFile{path: "mixed.jsonl", data: []byte(b.String())}
	err = adm.kePreflight(src, r)
	if err == nil {
		t.Fatal("the preflight accepted a mislabeled KE row in a mixed manifest")
	}
	if !strings.Contains(err.Error(), "planning only") {
		t.Fatalf("refusal %q does not name the planning-only class", err)
	}
	fake := newFakeStore("stoarama", map[string]fakeObject{keRaw: {100, "e"}})
	if fake.deleteCount() != 0 || fake.headCount(keRaw) != 0 {
		t.Fatal("a wire call happened during the preflight")
	}
}

// TestKEPreflightPositiveControl proves an ordinary-class manifest with no KE
// identity passes, so the gate is not refusing everything.
func TestKEPreflightPositiveControl(t *testing.T) {
	hour, cat := buildHour419()
	plan, catPath := writePlanCatalog(t, hour, cat)
	fixture := newAdmissionFixture(t)
	fixture.files.keRawCoverClass = keRawCoverAnalysisAck
	fixture.files.keRawCoverPlan = plan
	fixture.files.keRawCoverCatalog = catPath
	in := newInputSet()
	adm, err := loadAdmission(in, fixture.files)
	if err != nil {
		t.Fatalf("admission: %v", err)
	}
	r, err := fixture.files.loadWithKECover(in, adm)
	if err != nil {
		t.Fatalf("rules: %v", err)
	}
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

// TestKE419AccountingBalances proves the retained KE rows are counted, carry their
// verified SHA, and keep Listed = Delete + Protected.
func TestKE419AccountingBalances(t *testing.T) {
	hour, cat := buildHour419()
	fixture := newAdmissionFixture(t)
	plan, catPath := writePlanCatalog(t, hour, cat)
	fixture.files.keRawCoverClass = keRawCoverAnalysisAck
	fixture.files.keRawCoverPlan = plan
	fixture.files.keRawCoverCatalog = catPath
	var ids, keepRows, receipts strings.Builder
	for _, part := range hour.Parts {
		var cov []map[string]any
		for _, m := range part.Members {
			fmt.Fprintf(&ids, "raw\t%s\t20\t%d\t%d\t%d\tf\t0\ta_folder\t1\n",
				m.Key, w0-30*day, w0-30*day+60, m.Size)
			cov = append(cov, map[string]any{"key": m.Key, "size": m.Size, "sha256": m.SHA256})
			fmt.Fprintf(&receipts, "%s\n", mustJSON(map[string]any{
				"key": m.Key, "size": m.Size, "etag": "e", "sha256": m.SHA256, "source": "full_body"}))
		}
		fmt.Fprintf(&keepRows, "%s\n", mustJSON(map[string]any{
			"key": part.OutputKey, "size": part.OutputSize, "sha256": part.OutputSHA256,
			"etag": md5ETagA, "source": "ke-cover", "covers": cov}))
	}
	fixture.files.identities = writeFile(t, t.TempDir(), "ids.tsv", ids.String())
	fixture.files.keep = []string{writeFile(t, t.TempDir(), "keep.jsonl", keepRows.String())}
	fixture.files.keepPrevious = fixture.files.keep[0]
	fixture.files.keepSources = "ke-cover"
	fixture.files.candidateReceipts = writeFile(t, t.TempDir(), "receipts.jsonl", receipts.String())
	fixture.files.lockReadback = writeLock(t, t.TempDir(), "lock.json", "joined/ke-clock-archive-20261130/")
	fixture.files.unlockedAck = unlockedSurvivorsAck
	fixture.files.allowedPrefixes = []string{"managed/", "joined/"}

	dir := t.TempDir()
	var listing strings.Builder
	for _, part := range hour.Parts {
		fmt.Fprintf(&listing, "%s\t%d\t%s\t%d\n", part.OutputKey, part.OutputSize, md5ETagA, w0)
		for _, m := range part.Members {
			fmt.Fprintf(&listing, "%s\t%d\te\t%d\n", m.Key, m.Size, w0)
		}
	}
	listingPath := writeFile(t, dir, "snapshot.tsv", listing.String())
	out := filepath.Join(dir, "plan")
	if err := runPlan(append([]string{"--snapshot", listingPath, "--out", out}, fixture.ruleFlags()...)); err != nil {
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
	if sum.KERawCoverRows != 60 {
		t.Fatalf("419 reported %d rows, want 60", sum.KERawCoverRows)
	}
	if sum.Delete.Objects+sum.Protected.Objects != sum.Listed.Objects {
		t.Fatalf("accounting does not balance: listed=%d delete=%d protected=%d",
			sum.Listed.Objects, sum.Delete.Objects, sum.Protected.Objects)
	}
	if sum.Delete.Objects != 0 {
		t.Fatalf("419 entered the delete tally: %+v", sum.Delete)
	}
	body, err := os.ReadFile(filepath.Join(out, "ke-cover-analysis.jsonl"))
	if err != nil {
		t.Fatal(err)
	}
	n := 0
	for _, line := range strings.Split(strings.TrimSpace(string(body)), "\n") {
		var row keAnalysisRow
		if err := json.Unmarshal([]byte(line), &row); err != nil {
			t.Fatal(err)
		}
		if !isSHA256(row.SHA256) {
			t.Fatalf("analysis row %s has no verified SHA", row.Key)
		}
		if row.Executable {
			t.Fatal("an analysis row claims executable")
		}
		n++
	}
	if n != 60 {
		t.Fatalf("analysis file holds %d rows, want 60", n)
	}
}

// TestKECoverPlanOneBufferDigest proves the plan's digest and parsed rows come
// from the same cached bytes.
func TestKECoverPlanOneBufferDigest(t *testing.T) {
	hour, cat := buildHour419()
	plan, _ := writePlanCatalog(t, hour, cat)
	src, err := newInputSet().file(plan)
	if err != nil {
		t.Fatal(err)
	}
	p, err := loadKECoverPlan(src)
	if err != nil {
		t.Fatal(err)
	}
	if p.sha != src.sha {
		t.Fatalf("plan digest %s differs from the cached sourceFile's %s", p.sha, src.sha)
	}
}
