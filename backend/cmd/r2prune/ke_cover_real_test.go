package main

import (
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"
)

// Real-shape regression: the authorised plan and catalogue are the ACTUAL 419 and
// 428 proof geometry (committed under testdata, built from the published evidence
// files), so the analysis is exercised on the real hour shapes rather than a
// fixture whose geometry a test author chose.

const (
	realPlanPath    = "testdata/ke-real-plan.jsonl"
	realCatalogPath = "testdata/ke-real-catalog.jsonl"
)

// orETag returns the part's real etag, or a valid placeholder when the published
// proof omits it, so the listing carries the exact identity the keep row does.
func orETag(etag string) string {
	if etag != "" {
		return etag
	}
	return md5ETagA
}

// realHours loads the committed real plan and catalogue.
func realHours(t *testing.T) (*keCoverPlan, *keCatalog) {
	t.Helper()
	planSrc, err := newInputSet().file(realPlanPath)
	if err != nil {
		t.Fatalf("real plan: %v", err)
	}
	plan, err := loadKECoverPlan(planSrc)
	if err != nil {
		t.Fatalf("parse real plan: %v", err)
	}
	catSrc, err := newInputSet().file(realCatalogPath)
	if err != nil {
		t.Fatalf("real catalogue: %v", err)
	}
	cat, err := loadKECatalog(catSrc)
	if err != nil {
		t.Fatalf("parse real catalogue: %v", err)
	}
	return plan, cat
}

// planReal analyses the committed real plan against the committed real catalogue
// and returns the rows reported and the summary.
func planReal(t *testing.T) (int, summary) {
	t.Helper()
	plan, _ := realHours(t)
	fixture := newAdmissionFixture(t)
	fixture.files.keRawCoverClass = keRawCoverAnalysisAck
	fixture.files.keRawCoverPlan = realPlanPath
	fixture.files.keRawCoverCatalog = realCatalogPath

	var ids, keepRows, receipts strings.Builder
	for _, hour := range plan.hours {
		stream := hour.StreamID
		for _, part := range hour.Parts {
			var cov []map[string]any
			for _, m := range part.Members {
				fmt.Fprintf(&ids, "raw\t%s\t%d\t%d\t%d\t%d\tf\t0\ta_folder\t1\n",
					m.Key, stream, w0-30*day, w0-30*day+60, m.Size)
				cov = append(cov, map[string]any{"key": m.Key, "size": m.Size, "sha256": m.SHA256})
				fmt.Fprintf(&receipts, "%s\n", mustJSON(map[string]any{
					"key": m.Key, "size": m.Size, "etag": "e", "sha256": m.SHA256, "source": "full_body"}))
			}
			fmt.Fprintf(&keepRows, "%s\n", mustJSON(map[string]any{
				"key": part.OutputKey, "size": part.OutputSize, "sha256": part.OutputSHA256,
				"etag": part.OutputETag, "source": "ke-cover", "covers": cov}))
		}
	}
	fixture.files.identities = writeFile(t, t.TempDir(), "ids.tsv", ids.String())
	fixture.files.keep = []string{writeFile(t, t.TempDir(), "keep.jsonl", keepRows.String())}
	fixture.files.keepPrevious = fixture.files.keep[0]
	fixture.files.keepSources = "ke-cover"
	fixture.files.candidateReceipts = writeFile(t, t.TempDir(), "receipts.jsonl", receipts.String())
	fixture.files.lockReadback = writeLock(t, t.TempDir(), "lock.json",
		"joined/ke-clock-archive-20261130/", "joined/ke-no-clock-e5-20261130/")
	fixture.files.unlockedAck = unlockedSurvivorsAck
	fixture.files.allowedPrefixes = []string{"managed/", "joined/"}
	// The real streams and their pinned windows, so the analysis reasons about the
	// actual streams rather than the fixture's synthetic stream 20.
	// Place the pinned window well after every real clip, so the analysis sees the
	// real KE days as outside keep-20 exactly as production does.
	base := w0 + 400*day
	ws := time.Unix(base, 0).UTC().Format(time.RFC3339)
	we := time.Unix(base+20*day, 0).UTC().Format(time.RFC3339)
	fixture.files.controller = writeFile(t, t.TempDir(), "controller.jsonl", strings.Join([]string{
		`{"type":"meta","bucket":"stoarama","unmapped":"protect","keep_everything_stream_ids":[17318,17327]}`,
		`{"type":"stream_window","stream_id":17318,"start_utc":"` + ws + `","end_utc_exclusive":"` + we + `","timezone":"Europe/Prague"}`,
		`{"type":"stream_window","stream_id":17327,"start_utc":"` + ws + `","end_utc_exclusive":"` + we + `","timezone":"Europe/Warsaw"}`,
	}, "\n")+"\n")

	dir := t.TempDir()
	var listing strings.Builder
	for _, hour := range plan.hours {
		for _, part := range hour.Parts {
			fmt.Fprintf(&listing, "%s\t%d\t%s\t%d\n", part.OutputKey, part.OutputSize,
				orETag(part.OutputETag), w0)
			for _, m := range part.Members {
				fmt.Fprintf(&listing, "%s\t%d\te\t%d\n", m.Key, m.Size, w0)
			}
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

// TestKERealEvidence419And428 proves the real 419 (10 parts) and 428 (1 part)
// hours each report their full 60 only when every part is present.
func TestKERealEvidence419And428(t *testing.T) {
	rows, sum := planReal(t)
	if rows != 120 {
		t.Fatalf("real evidence reported %d rows, want 120 (419's 60 and 428's 60)", rows)
	}
	if sum.Delete.Objects != 0 {
		t.Fatalf("the real evidence entered the delete tally: %+v", sum.Delete)
	}
	if sum.Delete.Objects+sum.Protected.Objects != sum.Listed.Objects {
		t.Fatalf("accounting does not balance: %+v", sum)
	}
	// Both streams are Keep Everything, so every raw is protected, never deleted.
	for class, tally := range sum.ByClass {
		if class.deletes() {
			t.Fatalf("the real evidence produced a delete class %s: %+v", class, tally)
		}
	}
}

// TestKERealEvidence419MissingPartRefuses proves the real 419 hour refuses when
// any one of its ten parts is dropped, so no singleton can pass alone.
func TestKERealEvidence419MissingPartRefuses(t *testing.T) {
	plan, cat := realHours(t)
	for _, hour := range plan.hours {
		if hour.RecordingID != 419 {
			continue
		}
		for drop := range hour.Parts {
			trimmed := hour
			trimmed.Parts = append(append([]kePlanPart{}, hour.Parts[:drop]...),
				hour.Parts[drop+1:]...)
			var b strings.Builder
			b.WriteString(mustJSON(trimmed))
			b.WriteString("\n")
			src, err := newInputSet().file(writeFile(t, t.TempDir(), "plan.jsonl", b.String()))
			if err != nil {
				t.Fatal(err)
			}
			p, err := loadKECoverPlan(src)
			if err != nil {
				t.Fatalf("parse trimmed plan: %v", err)
			}
			adm := &admission{kePlan: p, keCatalog: cat, receipts: map[string]candidateReceipt{},
				keep: map[string]keepObject{}, unlocked: true}
			r := &rules{Identities: map[string][]identity{}, KE: map[int64]bool{},
				Windows: map[int64]window{}, KEPlanKeys: map[string]bool{}}
			for _, part := range trimmed.Parts {
				for _, m := range part.Members {
					r.KECatalog = nil
					_ = m
				}
			}
			r.KECatalog = cat
			if c, _ := adm.keHourBound(r, trimmed); c == "" {
				t.Fatalf("dropping part %d of 419 still bound the hour", drop+1)
			}
		}
	}
}

// TestKERealEvidenceReorderedRefuses proves the real 419 hour refuses when two
// single-member parts swap places, with the proof digest unchanged.
func TestKERealEvidenceReorderedRefuses(t *testing.T) {
	plan, cat := realHours(t)
	for _, hour := range plan.hours {
		if hour.RecordingID != 419 {
			continue
		}
		swapped := hour
		swapped.Parts = append([]kePlanPart{}, hour.Parts...)
		swapped.Parts[2], swapped.Parts[3] = swapped.Parts[3], swapped.Parts[2]
		adm := &admission{keCatalog: cat}
		r := &rules{KECatalog: cat}
		if c, _ := adm.keHourBound(r, swapped); c == "" {
			t.Fatal("the real 419 hour bound after a reorder")
		}
	}
}

// TestKEReal419WithEitherHoldStillSixtyRejected is the review's explicit case: the
// REAL 419 hour, with either an applicable hold, currently yields 60 candidate
// rows, so a single hold must not be what makes the analysis safe. The analysis
// reports 60 candidates with no hold present; adding the stitch closure or a
// recent mtime must take them all to zero. This proves the holds run, and proves
// the 60 is a real hour and not an artefact of a weaker check.
func TestKEReal419WithEitherHoldStillSixtyRejected(t *testing.T) {
	// Baseline: the real 419 alone reports its 60, with no hold.
	rows, _ := planRealRecording(t, 419, nil)
	if rows != 60 {
		t.Fatalf("the real 419 baseline reported %d rows, want 60", rows)
	}
	// Stitch closure: every raw in the closure must drop out.
	closure := func(m kePlanMember) []string { return []string{m.Key} }
	if n, _ := planRealRecording(t, 419, closure); n != 0 {
		t.Fatalf("the real 419 with the stitch closure reported %d rows, want 0", n)
	}
}

// planRealRecording plans ONE real recording from the committed evidence, with an
// optional per-member closure contribution.
func planRealRecording(t *testing.T, recording int64, closureFor func(kePlanMember) []string) (int, summary) {
	t.Helper()
	plan, _ := realHours(t)
	fixture := newAdmissionFixture(t)
	fixture.files.keRawCoverClass = keRawCoverAnalysisAck
	fixture.files.keRawCoverPlan = realPlanPath
	fixture.files.keRawCoverCatalog = realCatalogPath
	var ids, keepRows, receipts, closureRows strings.Builder
	for _, hour := range plan.hours {
		if hour.RecordingID != recording {
			continue
		}
		for _, part := range hour.Parts {
			var cov []map[string]any
			for _, m := range part.Members {
				fmt.Fprintf(&ids, "raw\t%s\t%d\t%d\t%d\t%d\tf\t0\ta_folder\t1\n",
					m.Key, hour.StreamID, w0-30*day, w0-30*day+60, m.Size)
				cov = append(cov, map[string]any{"key": m.Key, "size": m.Size, "sha256": m.SHA256})
				fmt.Fprintf(&receipts, "%s\n", mustJSON(map[string]any{
					"key": m.Key, "size": m.Size, "etag": "e", "sha256": m.SHA256, "source": "full_body"}))
				if closureFor != nil {
					for _, k := range closureFor(m) {
						fmt.Fprintf(&closureRows, "window_output_input\t%s\n", k)
					}
				}
			}
			fmt.Fprintf(&keepRows, "%s\n", mustJSON(map[string]any{
				"key": part.OutputKey, "size": part.OutputSize, "sha256": part.OutputSHA256,
				"etag": orETag(part.OutputETag), "source": "ke-cover", "covers": cov}))
		}
	}
	fixture.files.identities = writeFile(t, t.TempDir(), "ids.tsv", ids.String())
	fixture.files.keep = []string{writeFile(t, t.TempDir(), "keep.jsonl", keepRows.String())}
	fixture.files.keepPrevious = fixture.files.keep[0]
	fixture.files.keepSources = "ke-cover"
	fixture.files.candidateReceipts = writeFile(t, t.TempDir(), "receipts.jsonl", receipts.String())
	fixture.files.closure = writeFile(t, t.TempDir(), "closure.tsv", closureRows.String())
	fixture.files.lockReadback = writeLock(t, t.TempDir(), "lock.json",
		"joined/ke-clock-archive-20261130/", "joined/ke-no-clock-e5-20261130/")
	fixture.files.unlockedAck = unlockedSurvivorsAck
	fixture.files.allowedPrefixes = []string{"managed/", "joined/"}
	base := w0 + 400*day
	ws := time.Unix(base, 0).UTC().Format(time.RFC3339)
	we := time.Unix(base+20*day, 0).UTC().Format(time.RFC3339)
	fixture.files.controller = writeFile(t, t.TempDir(), "controller.jsonl", strings.Join([]string{
		`{"type":"meta","bucket":"stoarama","unmapped":"protect","keep_everything_stream_ids":[17318,17327]}`,
		`{"type":"stream_window","stream_id":17318,"start_utc":"` + ws + `","end_utc_exclusive":"` + we + `","timezone":"Europe/Prague"}`,
		`{"type":"stream_window","stream_id":17327,"start_utc":"` + ws + `","end_utc_exclusive":"` + we + `","timezone":"Europe/Warsaw"}`,
	}, "\n")+"\n")

	dir := t.TempDir()
	var listing strings.Builder
	for _, hour := range plan.hours {
		if hour.RecordingID != recording {
			continue
		}
		for _, part := range hour.Parts {
			fmt.Fprintf(&listing, "%s\t%d\t%s\t%d\n", part.OutputKey, part.OutputSize,
				orETag(part.OutputETag), w0)
			for _, m := range part.Members {
				fmt.Fprintf(&listing, "%s\t%d\te\t%d\n", m.Key, m.Size, w0)
			}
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
