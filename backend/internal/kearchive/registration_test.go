package kearchive

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/daydemir/stoarama/backend/internal/r2"
)

const testLease = "00000000-0000-0000-0000-000000000015"

func mustJSON(t *testing.T, v any) []byte {
	t.Helper()
	b, e := json.Marshal(v)
	if e != nil {
		t.Fatal(e)
	}
	return b
}
func ptr[T any](v T) *T { return &v }
func testPolicy(t *testing.T) Policy {
	t.Helper()
	p, e := LoadPolicy()
	if e != nil {
		t.Fatal(e)
	}
	return p
}
func testObject(key string, raw []byte, worker string) Object {
	sha := Digest(raw)
	return Object{Key: key, SizeBytes: int64(len(raw)), SHA256: sha, ETag: "0123456789abcdef0123456789abcdef", ChecksumSHA256: checksum(sha), MetadataSHA256: sha, Created: ptr(true), VerifiedBy: worker}
}

type fakeRead struct {
	onHead          func()
	endpoint        string
	heads           map[string]r2.ChecksumHead
	proofs          map[string][]byte
	headCalls, gets int
	err             error
}

func (f *fakeRead) Bucket() string         { return Bucket }
func (f *fakeRead) EndpointSHA256() string { return f.endpoint }
func (f *fakeRead) HeadChecksumExact(_ context.Context, key, etag string) (r2.ChecksumHead, error) {
	f.headCalls++
	if f.onHead != nil {
		callback := f.onHead
		f.onHead = nil
		callback()
	}
	h, ok := f.heads[key]
	if !ok || h.ETag != etag {
		return h, errors.New("not exact")
	}
	return h, f.err
}
func (f *fakeRead) OpenExactStrict(_ context.Context, key, etag, version string, size int64) (io.ReadCloser, error) {
	f.gets++
	raw, ok := f.proofs[key]
	if !ok {
		return nil, errors.New("media GET or missing proof")
	}
	return io.NopCloser(bytes.NewReader(raw)), nil
}
func (f *fakeRead) add(o Object) {
	f.heads[o.Key] = r2.ChecksumHead{ObjectHead: r2.ObjectHead{ETag: o.ETag, SizeBytes: o.SizeBytes, SHA256Metadata: o.SHA256}, ChecksumSHA256: o.ChecksumSHA256, ChecksumType: "FULL_OBJECT"}
}

type fixture struct {
	b     Bundle
	r     Receipt
	proof proofDoc
	store *fakeRead
	p     Policy
}

func makeFixture(t *testing.T) fixture {
	t.Helper()
	p := testPolicy(t)
	var ir InstrumentRecord
	raw := p.doc.InstrumentRecords[CloudInstrument]
	if e := json.Unmarshal(raw, &ir); e != nil {
		t.Fatal(e)
	}
	f := ir.Fingerprint
	tools := Tools{Platform: f["platform"], Python: f["python"], CPUModel: f["cpu_model"], CPUFeaturesSHA256: f["cpu_features_sha256"],
		FFmpegSHA256: f["ffmpeg_sha256"], FFprobeSHA256: f["ffprobe_sha256"], E5winSHA256: f["e5win_sha256"], E5SHA256: f["e5_sha256"],
		Instrument: CloudInstrument, Revision: CloudRelease, FFmpegVersion: "pinned-test", Worker: "test-worker", CPUs: 8}
	stamp := time.Date(2026, 8, 21, 6, 0, 0, 0, time.UTC)
	clips := []Clip{}
	for i := 0; i < 3; i++ {
		a, b := stamp.Add(time.Duration(i)*time.Minute), stamp.Add(time.Duration(i+1)*time.Minute)
		clips = append(clips, Clip{ClipID: int64(100 + i), RecordingID: 428, CatalogIndex: i, RecordingJobID: ptr(int64(15)), CaptureSequence: ptr(int64(i + 1)),
			Lease: Digest([]byte(testLease)), ObjectKey: fmt.Sprintf("managed/source-%d.mp4", i), ETag: "0123456789abcdef0123456789abcdef", SizeBytes: 100,
			SHA256: Digest([]byte(fmt.Sprintf("source %d", i))), NominalS: 60, StartUS: a.UnixMicro(), EndUS: b.UnixMicro(), StartUTC: a.Format(time.RFC3339), EndUTC: b.Format(time.RFC3339), Unpurged: true})
	}
	unit := Unit{UnitID: "428-2026-08-21T08+0200-100", RecordingID: 428, StreamID: 10, Timezone: "Europe/Rome", LocalHour: "2026-08-21T08+0200", Clips: clips, CandidateSeams: 2, InputBytes: 300}
	seams := []Seam{
		{Index: 0, PrevClipID: 100, NextClipID: 101, Join: true, NominalJoin: true, Verdict: ptr("jump"), MediaMatch: ptr(true), Status: ptr("RESEARCH_nomination"), SourceIntegrity: ptr("UNKNOWN_full_source_integrity"), BaselineK: ptr(true)},
		{Index: 1, PrevClipID: 101, NextClipID: 102, Join: false, NominalJoin: false, Verdict: ptr("unknown"), RefusedBy: ptr("no_nomination")},
	}
	verify := json.RawMessage(`{"ok":true,"problems":[],"payload_chain_matches":true,"timing_matches":true,"full_decode_ok":true}`)
	mediaRaw := []byte("synthetic media")
	media := testObject(MediaKey(Digest(mediaRaw)), mediaRaw, "droplet test-worker streamed full GET + Jelly HEAD")
	auth := map[string]json.RawMessage{}
	if e := json.Unmarshal(p.doc.JoinAuthority, &auth); e != nil {
		t.Fatal(e)
	}
	auth["instrument"] = raw
	doc := proofDoc{Schema: "stoarama.ke-no-clock.proof.v2", UnitID: unit.UnitID, RecordingID: 428, StreamID: 10, Timezone: unit.Timezone, LocalHour: unit.LocalHour,
		JoinAuthority: mustJSON(t, auth), Object: proofObject{Bucket, media.Key, media.SizeBytes, media.SHA256, media.ETag, "video/mp4", media.ChecksumSHA256},
		Release: CloudRelease, Tools: tools, Classifier: proofClassifier{"classifier85_reject_only_v2.decision via runner.classifier()", p.doc.ClassifierSHA, "cmd/e5win", tools.E5winSHA256, "continuity_join concat, stream copy", p.doc.BuilderSHA}, Verify: verify, NonActions: p.doc.NonActions}
	for j, c := range clips[:2] {
		doc.Lineage = append(doc.Lineage, proofLineage{j + 1, c.ClipID, c.ObjectKey, c.SizeBytes, c.SHA256, c.ETag, media.Key, media.SHA256, c.StartUTC, c.EndUTC})
	}
	for _, s := range seams {
		doc.Verdicts = append(doc.Verdicts, proofSeam{s.PrevClipID, s.NextClipID, s.Verdict, s.NominalJoin, s.Join, s.RefusedBy, s.DBGapUS})
	}
	proofRaw := mustJSON(t, doc)
	proof := testObject(ProofKey(media.SHA256), proofRaw, "Jelly HEAD + streamed full GET")
	r := Receipt{Schema: "stoarama.ke-archive.unit-receipt.v1", Status: "staged", Unit: unit, Seams: seams, Parts: []Part{{Members: []int64{100, 101}, Built: true, Verify: verify, Object: media, Proof: proof}}, Singletons: []int64{102}, StagedBytes: media.SizeBytes,
		Seconds: json.RawMessage(`{}`), Release: CloudRelease, Tools: tools, Instrument: raw}
	b := Bundle{Schema: "stoarama.ke-archive.registration-bundle.v1", RecordingID: 428, LocalDate: "2026-08-21", Bucket: Bucket,
		EndpointSHA256: Digest([]byte("https://test.example")), IndexSHA256: Digest([]byte("index")), JournalSHA256: Digest([]byte("journal"))}
	st := &fakeRead{endpoint: b.EndpointSHA256, heads: map[string]r2.ChecksumHead{}, proofs: map[string][]byte{proof.Key: proofRaw}}
	st.add(media)
	st.add(proof)
	return fixture{b, r, doc, st, p}
}
func (f *fixture) bundle(t *testing.T) []byte {
	r := f.r
	raw := mustJSON(t, r)
	u := r.Unit
	idx := IndexRow{UnitID: u.UnitID, RecordingID: u.RecordingID, Status: r.Status, ClipIDs: u.IDs(), InputBytes: u.InputBytes, StagedBytes: r.StagedBytes, Parts: len(r.Parts), Singletons: len(r.Singletons)}
	var journal []JournalRow
	for _, p := range r.Parts {
		journal = append(journal, JournalRow{State: "putting", UnitID: u.UnitID, Key: p.Object.Key, SHA256: p.Object.SHA256, ClipIDs: p.Members}, JournalRow{State: "staged", UnitID: u.UnitID, Key: p.Object.Key, SHA256: p.Object.SHA256})
	}
	f.b.Units = []BundleUnit{{Index: idx, ReceiptSHA256: Digest(raw), Receipt: raw, Journal: journal}}
	return mustJSON(t, f.b)
}
func TestRegistrationExactBundleAndProof(t *testing.T) {
	f := makeFixture(t)
	raw := f.bundle(t)
	v, e := ParseBundle(raw, Digest(raw), f.p)
	if e != nil {
		t.Fatal(e)
	}
	if v.Counts.Units != 1 || v.Counts.Parts != 1 || v.Counts.Sources != 3 || v.Counts.Covered != 2 || v.Counts.CoveredRawBytes != 200 {
		t.Fatalf("counts %+v", v.Counts)
	}
	if e = VerifyR2(context.Background(), f.store, &v, f.p); e != nil {
		t.Fatal(e)
	}
	if f.store.headCalls != 4 || f.store.gets != 1 {
		t.Fatalf("unexpected reads %d %d", f.store.headCalls, f.store.gets)
	}
	if !bytes.Equal(v.Units[0].ProofBytes[0], f.store.proofs[f.r.Parts[0].Proof.Key]) {
		t.Fatal("proof bytes lost")
	}
}
func TestRegistrationRejectsInvalidEvidence(t *testing.T) {
	for name, mut := range map[string]func(*fixture){
		"partial": func(f *fixture) { f.r.Status = "partial" },
		"mac": func(f *fixture) {
			f.r.Tools.Instrument = MacInstrument
			f.r.Instrument = f.p.doc.InstrumentRecords[MacInstrument]
		},
		"release": func(f *fixture) { f.r.Release = strings.Repeat("a", 40) },
		"wrong bound": func(f *fixture) {
			f.r.Instrument = bytes.ReplaceAll(f.r.Instrument, []byte("0.08173"), []byte("0.080094"))
		},
		"partition":                func(f *fixture) { f.r.Parts[0].Members = []int64{101, 100} },
		"missing singleton":        func(f *fixture) { f.r.Singletons = nil },
		"full size wrong checksum": func(f *fixture) { f.r.Parts[0].Object.ChecksumSHA256 = checksum(Digest([]byte("wrong"))) },
		"unverified":               func(f *fixture) { f.r.Parts[0].Verify = json.RawMessage(`{"ok":true}`) },
		"skip":                     func(f *fixture) { f.r.Seams[0].Verdict = ptr("overlap") },
		"gap":                      func(f *fixture) { f.r.Seams[0].DBGapUS = 1 },
		"unpurged":                 func(f *fixture) { f.r.Unit.Clips[0].Unpurged = false },
		"nomination":               func(f *fixture) { f.r.Seams[0].NominalJoin = false },
	} {
		t.Run(name, func(t *testing.T) {
			f := makeFixture(t)
			mut(&f)
			raw := f.bundle(t)
			if _, e := ParseBundle(raw, Digest(raw), f.p); e == nil {
				t.Fatal("accepted invalid evidence")
			}
		})
	}
	f := makeFixture(t)
	raw := f.bundle(t)
	for _, id := range f.p.incident.ClipIDs {
		g := makeFixture(t)
		g.r.Unit.Clips[2].ClipID = id
		g.r.Singletons[0] = id
		g.r.Seams[1].NextClipID = id
		b := g.bundle(t)
		if _, e := ParseBundle(b, Digest(b), g.p); e == nil {
			t.Fatalf("incident source accepted %d", id)
		}
	}
	for _, key := range f.p.incident.Keys {
		if !f.p.DeniedKey(key) {
			t.Fatal(key)
		}
		o := f.r.Parts[0].Object
		o.Key = key
		if e := o.validate(key, MaxPut, f.p); e == nil {
			t.Fatalf("incident key accepted %s", key)
		}
	}
	if _, e := ParseBundle(raw, strings.Repeat("0", 64), f.p); e == nil {
		t.Fatal("digest mismatch accepted")
	}
	f.b.Units[0].Journal = f.b.Units[0].Journal[:1]
	raw = mustJSON(t, f.b)
	if _, e := ParseBundle(raw, Digest(raw), f.p); e == nil {
		t.Fatal("unsettled journal accepted")
	}
}
func TestRegistrationReadbackContradictions(t *testing.T) {
	for name, mut := range map[string]func(*fixture){
		"endpoint":  func(f *fixture) { f.store.endpoint = Digest([]byte("wrong")) },
		"absent":    func(f *fixture) { delete(f.store.heads, f.r.Parts[0].Object.Key) },
		"transport": func(f *fixture) { f.store.err = errors.New("provider failure") },
		"size": func(f *fixture) {
			k := f.r.Parts[0].Object.Key
			h := f.store.heads[k]
			h.SizeBytes++
			f.store.heads[k] = h
		},
		"etag": func(f *fixture) {
			k := f.r.Parts[0].Proof.Key
			h := f.store.heads[k]
			h.ETag = "wrong"
			f.store.heads[k] = h
		},
		"checksum missing": func(f *fixture) {
			k := f.r.Parts[0].Object.Key
			h := f.store.heads[k]
			h.ChecksumSHA256 = ""
			f.store.heads[k] = h
		},
		"checksum differs": func(f *fixture) {
			k := f.r.Parts[0].Object.Key
			h := f.store.heads[k]
			h.ChecksumSHA256 = checksum(Digest([]byte("wrong")))
			f.store.heads[k] = h
		},
		"composite": func(f *fixture) {
			k := f.r.Parts[0].Object.Key
			h := f.store.heads[k]
			h.ChecksumType = "COMPOSITE"
			f.store.heads[k] = h
		},
		"proof body": func(f *fixture) { f.store.proofs[f.r.Parts[0].Proof.Key] = []byte("wrong") },
	} {
		t.Run(name, func(t *testing.T) {
			f := makeFixture(t)
			raw := f.bundle(t)
			v, e := ParseBundle(raw, Digest(raw), f.p)
			if e != nil {
				t.Fatal(e)
			}
			mut(&f)
			if e = VerifyR2(context.Background(), f.store, &v, f.p); e == nil {
				t.Fatal("contradiction accepted")
			}
		})
	}
}
func TestRegistrationProofLineageAndAuthority(t *testing.T) {
	for name, mut := range map[string]func(*proofDoc){
		"source":       func(d *proofDoc) { d.Lineage[0].ClipID++ },
		"size":         func(d *proofDoc) { d.Lineage[0].OriginalSizeBytes++ },
		"member order": func(d *proofDoc) { d.Lineage[0], d.Lineage[1] = d.Lineage[1], d.Lineage[0] },
		"policy":       func(d *proofDoc) { d.JoinAuthority = json.RawMessage(`{}`) },
		"legacy":       func(d *proofDoc) { d.Schema = "stoarama.ke-no-clock.proof.v1" },
		"verdict":      func(d *proofDoc) { d.Verdicts[0].Join = false },
	} {
		t.Run(name, func(t *testing.T) {
			f := makeFixture(t)
			mut(&f.proof)
			raw := mustJSON(t, f.proof)
			part := f.r.Parts[0]
			part.Proof = testObject(part.Proof.Key, raw, part.Proof.VerifiedBy)
			if e := validateProof(raw, f.r, part, f.p); e == nil {
				t.Fatal("unbound proof accepted")
			}
		})
	}
}
func TestRegistrationPrepareExactIndex(t *testing.T) {
	f := makeFixture(t)
	f.bundle(t)
	e := f.b.Units[0]
	root := t.TempDir()
	dir := filepath.Join(root, "428")
	if err := os.Mkdir(dir, 0700); err != nil {
		t.Fatal(err)
	}
	receipt := filepath.Join(dir, e.Index.UnitID+".json")
	if err := os.WriteFile(receipt, e.Receipt, 0600); err != nil {
		t.Fatal(err)
	}
	// A foreign unindexed file must never be admitted.
	if err := os.WriteFile(filepath.Join(dir, "unindexed.json"), []byte("{}"), 0600); err != nil {
		t.Fatal(err)
	}
	idx := e.Index
	idx.ReceiptPath = receipt
	index, journal := filepath.Join(root, "index.jsonl"), filepath.Join(root, "journal.jsonl")
	if err := os.WriteFile(index, append(mustJSON(t, idx), '\n'), 0600); err != nil {
		t.Fatal(err)
	}
	var lines []byte
	for _, r := range e.Journal {
		lines = append(lines, append(mustJSON(t, r), '\n')...)
	}
	if err := os.WriteFile(journal, lines, 0600); err != nil {
		t.Fatal(err)
	}
	raw, rep, err := Prepare(index, journal, 428, f.b.LocalDate, "", f.b.EndpointSHA256, f.p)
	if err != nil {
		t.Fatal(err)
	}
	if rep.Counts.Units != 1 || rep.BundleSHA256 != Digest(raw) {
		t.Fatal(rep)
	}
	again, _, err := Prepare(index, journal, 428, f.b.LocalDate, "", f.b.EndpointSHA256, f.p)
	if err != nil || !bytes.Equal(raw, again) {
		t.Fatal("nondeterministic prepare", err)
	}
	path := filepath.Join(root, "bundle.json")
	if err = WriteBundle(path, raw); err != nil {
		t.Fatal(err)
	}
	if err = WriteBundle(path, raw); err == nil {
		t.Fatal("overwrote immutable bundle")
	}
	// An indexed legacy sibling of this day is recorded as an exclusion,
	// never normalized or allowed to stop intact eligible staged evidence.
	legacy := f.r
	legacy.Unit.UnitID = "428-2026-08-21T09+0200-200"
	legacy.Release = strings.Repeat("a", 40)
	legacyRaw := mustJSON(t, legacy)
	legacyIndex := idx
	legacyIndex.UnitID = legacy.Unit.UnitID
	legacyIndex.ReceiptPath = filepath.Join(dir, legacyIndex.UnitID+".json")
	if err = os.WriteFile(legacyIndex.ReceiptPath, legacyRaw, 0600); err != nil {
		t.Fatal(err)
	}
	orig, err := os.ReadFile(index)
	if err != nil {
		t.Fatal(err)
	}
	if err = os.WriteFile(index, append(orig, append(mustJSON(t, legacyIndex), '\n')...), 0600); err != nil {
		t.Fatal(err)
	}
	mixed, report, err := Prepare(index, journal, 428, f.b.LocalDate, "", f.b.EndpointSHA256, f.p)
	if err != nil || len(report.Excluded) != 1 || report.Excluded[0].ReceiptSHA256 != Digest(legacyRaw) {
		t.Fatal(report, err)
	}
	selected, sreport, err := Prepare(index, journal, 428, f.b.LocalDate, idx.UnitID, f.b.EndpointSHA256, f.p)
	if err != nil || len(sreport.Excluded) != 0 || !bytes.Equal(mixed, selected) {
		t.Fatal(sreport, err)
	}

}

// Historical v2 producer shape, deidentified: source IDs, raw paths, hashes,
// worker, capture identities and clock origin were replaced. Exact proof
// bytes regenerated by the pinned 73e5cc3a producer's part_proof() for this
// synthetic fixture only; no real production object or proof is represented.
func TestRegistrationHistoricalV2ProducerFixture(t *testing.T) {
	raw, err := os.ReadFile("testdata/historical-v2-fixture.json")
	if err != nil {
		t.Fatal(err)
	}
	if Digest(raw) != "23eb5bea8e4a67f2085d1183ddd86c25bf8a8dd78223d99bee03f48b4b01921b" {
		t.Fatal("historical structure fixture changed")
	}
	var fixture struct {
		Bundle json.RawMessage   `json:"bundle"`
		Proofs map[string][]byte `json:"proofs"`
	}
	if err = strictJSON(raw, &fixture); err != nil {
		t.Fatal(err)
	}
	p := testPolicy(t)
	v, err := ParseBundle(fixture.Bundle, Digest(fixture.Bundle), p)
	if err != nil {
		t.Fatal(err)
	}
	st := &fakeRead{endpoint: v.Bundle.EndpointSHA256, heads: map[string]r2.ChecksumHead{}, proofs: fixture.Proofs}
	for _, u := range v.Units {
		for _, part := range u.Receipt.Parts {
			st.add(part.Object)
			st.add(part.Proof)
		}
	}
	if err = VerifyR2(context.Background(), st, &v, p); err != nil {
		t.Fatal(err)
	}
	if v.Counts.Units != 1 || v.Counts.Parts != 8 || v.Counts.Sources != 22 || v.Counts.Covered != 18 || st.gets != 8 {
		t.Fatalf("fixture counts %+v", v.Counts)
	}
}
