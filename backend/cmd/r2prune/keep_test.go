package main

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"
)

// fakeHeadError is a HEAD transport failure, not a 404: an ambiguous answer.
var fakeHeadError = errors.New("head: transport: connection reset")

// fakeObject is one live object a fake store can see.
type fakeObject struct {
	size int64
	etag string
}

// fakeStore counts DeleteObjects calls and per-key HEADs, and fails closed on
// anything it cannot answer. No network: the tests drive this wire directly.
type fakeStore struct {
	mu      sync.Mutex
	bucket  string
	objects map[string]fakeObject
	headErr map[string]error
	// failKeys makes DeleteObjects report those keys refused, with the code.
	failKeys map[string]string
	deletes  int
	heads    map[string]int
	// beforeDelete, when set, runs once immediately before the first
	// DeleteObjects: the seam for a pinned file changing between batches.
	beforeDelete func()
}

func newFakeStore(bucket string, objects map[string]fakeObject) *fakeStore {
	return &fakeStore{bucket: bucket, objects: objects, headErr: map[string]error{}, heads: map[string]int{},
		failKeys: map[string]string{}}
}

func (f *fakeStore) Bucket() string { return f.bucket }

func (f *fakeStore) HeadObject(_ context.Context, key string) (int64, string, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.heads[key]++
	if err := f.headErr[key]; err != nil {
		return 0, "", err
	}
	o, ok := f.objects[key]
	if !ok {
		return 0, "", errors.New("head: 404 NotFound")
	}
	return o.size, o.etag, nil
}

func (f *fakeStore) DeleteObjects(_ context.Context, keys []string) ([]string, map[string]string, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.beforeDelete != nil {
		h := f.beforeDelete
		f.beforeDelete = nil
		h()
	}
	f.deletes++
	deleted := make([]string, 0, len(keys))
	failed := map[string]string{}
	for _, k := range keys {
		if _, ok := f.objects[k]; !ok {
			return nil, nil, fmt.Errorf("fake: DeleteObjects of absent key %q", k)
		}
		if code, ok := f.failKeys[k]; ok {
			failed[k] = code
			continue
		}
		delete(f.objects, k)
		deleted = append(deleted, k)
	}
	return deleted, failed, nil
}

// keeps reports whether every named key is still live.
func (f *fakeStore) keeps(keys ...string) bool {
	f.mu.Lock()
	defer f.mu.Unlock()
	for _, k := range keys {
		if _, ok := f.objects[k]; !ok {
			return false
		}
	}
	return true
}

func (f *fakeStore) headCount(key string) int {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.heads[key]
}

func (f *fakeStore) deleteCount() int {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.deletes
}

// admissionFixture is a minimal, fully admissible world: one candidate that
// deletes and is held by an R2 keep-list cover, and one Keep Everything key
// that must stay. Each test mutates one proof and asserts nothing was sent.
type admissionFixture struct {
	files ruleFiles
	cand  string // the candidate key the manifest should delete
	cover string // its R2 keep-list survivor
	ke    string // a Keep Everything key that must never be admitted
	sizes map[string]int64
	// etags overrides the listing ETag a key is planned with (default "e").
	// A "same" R2 survivor needs a single-part MD5 on both sides.
	etags map[string]string
}

const (
	coverETag = "cover-etag"
	keETag    = "ke-etag"

	// Single-part MD5 ETags for R2 "same" survivor fixtures: md5("a") and
	// md5("b"). Only a 32-hex value proves two objects hold the same bytes.
	md5ETagA = "0cc175b9c0f1b6a831c399e269772661"
	md5ETagB = "92eb5ffee6ae2fec3ad71c777531578f"
)

// etagOf is the listing ETag a key is planned with.
func (a *admissionFixture) etagOf(key string) string {
	if e, ok := a.etags[key]; ok {
		return e
	}
	return "e"
}

func newAdmissionFixture(t *testing.T) *admissionFixture {
	t.Helper()
	dir := t.TempDir()
	cand := "managed/acct-47/a_folder/old.mp4"
	cover := "joined/recovery/objects/cover.mp4"
	ke := "managed/acct-47/ke_folder/x.mp4"
	sizes := map[string]int64{cand: 100, cover: 400, ke: 106}
	out := w0 - 30*day
	ids := fmt.Sprintf("raw\t%s\t10\t%d\t%d\t100\tf\t0\ta_folder\t1\nraw\t%s\t20\t%d\t%d\t106\tf\t0\tke_folder\t1\n",
		cand, out, out+60, ke, out, out+60)
	ws := time.Unix(w0, 0).UTC().Format(time.RFC3339)
	we := time.Unix(w0+20*day, 0).UTC().Format(time.RFC3339)
	controller := strings.Join([]string{
		`{"type":"meta","bucket":"stoarama","unmapped":"protect","keep_everything_stream_ids":[20]}`,
		`{"type":"stream_window","stream_id":10,"start_utc":"` + ws + `","end_utc_exclusive":"` + we + `","timezone":"UTC"}`,
		`{"type":"stream_window","stream_id":20,"start_utc":"` + ws + `","end_utc_exclusive":"` + we + `","timezone":"UTC"}`,
	}, "\n") + "\n"
	keep := writeFile(t, dir, "keep.jsonl", fmt.Sprintf(
		`{"key":%q,"size":400,"sha256":%q,"etag":%q,"source":"ke-cover","covers":[{"key":%q,"size":100,"sha256":%q}]}`+"\n"+
			`{"key":%q,"size":106,"sha256":%q,"etag":%q,"source":"ke-serve"}`+"\n",
		cover, shaOf(cover), coverETag, cand, shaOf(cand), ke, shaOf(ke), keETag))
	survivors := writeFile(t, dir, "survivors.jsonl", fmt.Sprintf(
		`{"key":%q,"sha256":%q,"survivor":{"store":"r2","key":%q,"size":400,"sha256":%q,"kind":"cover"}}`+"\n",
		cand, shaOf(cand), cover, shaOf(cover)))
	receipts := writeFile(t, dir, "receipts.jsonl", fmt.Sprintf(
		`{"key":%q,"size":100,"etag":"e","sha256":%q,"source":"full_body"}`+"\n"+
			`{"key":%q,"size":106,"etag":%q,"sha256":%q,"source":"catalog"}`+"\n",
		cand, shaOf(cand), ke, keETag, shaOf(ke)))
	refuse := writeRefuse(t, dir, "refuse.tsv", ke)
	fixture := &admissionFixture{
		sizes: sizes, cand: cand, cover: cover, ke: ke, etags: map[string]string{},
		files: ruleFiles{
			candidateReceipts: receipts,
			keepSources:       "ke-cover,ke-serve",
			allowedPrefixes:   []string{"managed/", "joined/"},
			refuseKeys:        []string{refuse},
			refusePrevious:    refuse,
			lockReadback:      writeLock(t, dir, "lock.json", "joined/recovery/"),
			lockBucket:        "stoarama",
			identities:        writeFile(t, dir, "ids.tsv", ids),
			dbProtect:         writeFile(t, dir, "db.tsv", ""),
			closure:           writeFile(t, dir, "closure.tsv", ""),
			controller:        writeFile(t, dir, "controller.jsonl", controller),
			picks:             writeFile(t, dir, "picks.json", `{"choices":{"10":{"choice":"none"},"20":{"choice":"all"}}}`),
			recentFrom:        "2026-11-20T00:00:00Z",
			keep:              []string{keep},
			survivors:         survivors,
			nasKeep20:         writeFile(t, dir, "nas-keep20.jsonl", ""),
			best14Pins:        writeFile(t, dir, "best14-pins.json", `{"generation":"gss-2026-11"}`+"\n"),
		},
	}
	fixture.files.keepPrevious = fixture.files.keep[0]
	return fixture
}

// setKeep rewrites the keep list and re-pins the two files that must follow it:
// the previous run's K (the same bytes on a first run) and the sources this run
// requires covered, derived from the rows written.
func (a *admissionFixture) setKeep(t *testing.T, rows ...any) {
	t.Helper()
	path := a.files.keep[0]
	writeJSONL(t, path, rows...)
	a.files.keepPrevious = path
	a.keepSourcesOf(t, rows...)
}

// keepSourcesOf sets --keep-sources to exactly the sources rows carry.
func (a *admissionFixture) keepSourcesOf(t *testing.T, rows ...any) {
	t.Helper()
	seen := map[string]bool{}
	for _, r := range rows {
		if k, ok := r.(keepObject); ok && k.Source != "" {
			seen[k.Source] = true
		}
	}
	if len(seen) == 0 {
		a.files.keepSources = "served"
		return
	}
	a.files.keepSources = strings.Join(sortedKeys(seen), ",")
}

// addReceipts appends independent candidate receipts at the listing ETag for
// keys whose bytes the fixture does not receipt yet.
func (a *admissionFixture) addReceipts(t *testing.T, keys ...string) {
	t.Helper()
	f, err := os.OpenFile(a.files.candidateReceipts, os.O_APPEND|os.O_WRONLY, 0)
	if err != nil {
		t.Fatal(err)
	}
	defer f.Close()
	enc := json.NewEncoder(f)
	for _, k := range keys {
		if err := enc.Encode(candidateReceipt{Key: k, Size: 100, ETag: a.etagOf(k), SHA256: shaOf(k), Source: "full_body"}); err != nil {
			t.Fatal(err)
		}
	}
}

// addIdentities appends catalog rows to the fixture's identities file.
func (a *admissionFixture) addIdentities(t *testing.T, rows ...string) {
	t.Helper()
	f, err := os.OpenFile(a.files.identities, os.O_APPEND|os.O_WRONLY, 0)
	if err != nil {
		t.Fatal(err)
	}
	defer f.Close()
	if _, err := f.WriteString(strings.Join(rows, "\n") + "\n"); err != nil {
		t.Fatal(err)
	}
}

// collatedIdentity is a direct catalog row for a collated key far outside its
// window, so the rules alone would delete it.
func collatedIdentity(key string) string {
	out := w0 - 30*day
	return fmt.Sprintf("col\t%s\t10\t%d\t%d\t100\tf\t0\ta_folder\t1", key, out, out+3600)
}

// ruleFlags are the plan and delete rule flags, including every admission file.
func (a *admissionFixture) ruleFlags() []string {
	out := []string{"--identities", a.files.identities, "--db-protect", a.files.dbProtect,
		"--closure", a.files.closure, "--controller-protect", a.files.controller, "--picks", a.files.picks,
		"--recent-from", a.files.recentFrom}
	if a.files.derived != "" {
		out = append(out, "--derived-identities", a.files.derived)
	}
	return append(out, admissionArgs(a.files)...)
}

// plan writes a reviewed plan over the given listing and returns its fresh
// listing, summary path, manifest path and decoded summary.
func (a *admissionFixture) plan(t *testing.T, listing map[string]int64) (fresh, summaryPath, manifest string, sum summary) {
	t.Helper()
	dir := t.TempDir()
	rows := &strings.Builder{}
	for k, v := range listing {
		fmt.Fprintf(rows, "%s\t%d\t%s\t%d\n", k, v, a.etagOf(k), w0)
	}
	fresh = writeFile(t, dir, "snapshot.tsv", rows.String())
	out := filepath.Join(dir, "plan")
	args := append([]string{"--snapshot", fresh, "--out", out}, a.ruleFlags()...)
	if err := runPlan(args); err != nil {
		t.Fatalf("plan: %v", err)
	}
	summaryPath, manifest = filepath.Join(out, "summary.json"), filepath.Join(out, "delete-manifest.jsonl")
	raw, err := os.ReadFile(summaryPath)
	if err != nil {
		t.Fatal(err)
	}
	if err := json.Unmarshal(raw, &sum); err != nil {
		t.Fatal(err)
	}
	return fresh, summaryPath, manifest, sum
}

// deleteAgainst drives runDelete with the fake store installed and returns
// its error and the ledger path it wrote.
func (a *admissionFixture) deleteAgainst(t *testing.T, fake *fakeStore, fresh, summaryPath, manifest string, extra ...string) (string, error) {
	t.Helper()
	dir := t.TempDir()
	ledger := filepath.Join(dir, "ledger.jsonl")
	prev := newObjectStore
	newObjectStore = func(_ repairScopeProof) (objectStore, error) { return fake, nil }
	t.Cleanup(func() { newObjectStore = prev })
	args := append([]string{"--manifest", manifest, "--summary", summaryPath, "--fresh-listing", fresh,
		"--expected-sha256", mustSHA(t, manifest), "--expected-summary-sha256", mustSHA(t, summaryPath),
		"--ledger", ledger}, a.ruleFlags()...)
	return ledger, runDelete(context.Background(), append(args, extra...))
}

// eachFileLine walks a file's lines for a test, reading it once.
func eachFileLine(t *testing.T, path string, fn func(string) error) {
	t.Helper()
	f, err := newInputSet().file(path)
	if err != nil {
		t.Fatal(err)
	}
	if err := f.eachLine(fn); err != nil {
		t.Fatal(err)
	}
}

func mustSHA(t *testing.T, path string) string {
	t.Helper()
	s, err := fileSHA256(path)
	if err != nil {
		t.Fatal(err)
	}
	return s
}

// ledgerRows reads a ledger, splitting its run header from its rows.
func ledgerRows(t *testing.T, path string) (runHeader, []ledgerRow) {
	t.Helper()
	raw, err := os.ReadFile(path)
	if err != nil {
		t.Fatalf("ledger: %v", err)
	}
	lines := strings.Split(strings.TrimSpace(string(raw)), "\n")
	var header runHeader
	if err := json.Unmarshal([]byte(lines[0]), &header); err != nil {
		t.Fatalf("ledger header: %v", err)
	}
	var rows []ledgerRow
	for _, line := range lines[1:] {
		var row ledgerRow
		if err := json.Unmarshal([]byte(line), &row); err != nil {
			t.Fatalf("ledger row %q: %v", line, err)
		}
		rows = append(rows, row)
	}
	return header, rows
}

// writeJSONL rewrites one JSONL file from rows.
func writeJSONL(t *testing.T, path string, rows ...any) {
	t.Helper()
	f, err := os.OpenFile(path, os.O_WRONLY|os.O_CREATE|os.O_TRUNC, 0o600)
	if err != nil {
		t.Fatal(err)
	}
	defer f.Close()
	enc := json.NewEncoder(f)
	for _, row := range rows {
		if err := enc.Encode(row); err != nil {
			t.Fatal(err)
		}
	}
}

// TestDeleteHappyPathR2Survivors deletes one same-bytes R2 survivor row and
// one R2 cover row, and checks the ledger header pins every input.
func TestDeleteHappyPathR2Survivors(t *testing.T) {
	a := newAdmissionFixture(t)
	candA := "joined/nightly-collation-v2/objects/old.mp4"
	same := "joined/recovery/objects/same-copy.mp4"
	a.addIdentities(t, collatedIdentity(candA))
	// A "same" survivor proves equal bytes only through a single-part MD5 ETag
	// shared with the candidate.
	a.etags[candA] = md5ETagA
	a.setKeep(t,
		keepObject{Key: same, Size: 100, SHA256: shaOf(candA), ETag: md5ETagA, Source: "served"},
		keepObject{Key: a.cover, Size: 400, SHA256: shaOf(a.cover), ETag: coverETag, Source: "ke-cover",
			Covers: []coverRef{{Key: a.cand, Size: 100, SHA256: shaOf(a.cand)}}},
		keepObject{Key: a.ke, Size: 106, SHA256: shaOf(a.ke), ETag: keETag, Source: "ke-serve"})
	a.addReceipts(t, candA)
	writeJSONL(t, a.files.survivors,
		survivorRow{Key: candA, SHA256: shaOf(candA), Survivor: survivorRef{Store: "r2", Key: same, Size: 100, SHA256: shaOf(candA), Kind: "same"}},
		survivorRow{Key: a.cand, SHA256: shaOf(a.cand), Survivor: survivorRef{Store: "r2", Key: a.cover, Size: 400, SHA256: shaOf(a.cover), Kind: "cover"}})
	listing := map[string]int64{candA: 100, a.cand: 100, a.cover: 400, a.ke: 106, same: 100}
	fresh, summaryPath, manifest, sum := a.plan(t, listing)
	if sum.Delete.Objects != 2 {
		t.Fatalf("want 2 admitted rows, got delete %+v by class %+v", sum.Delete, sum.ByClass)
	}
	reviewed, err := os.ReadFile(manifest)
	if err != nil {
		t.Fatal(err)
	}
	for _, line := range strings.Split(strings.TrimSpace(string(reviewed)), "\n") {
		var row manifestRow
		if err := json.Unmarshal([]byte(line), &row); err != nil {
			t.Fatal(err)
		}
		if row.Key == a.ke || row.Key == same {
			t.Fatalf("neither the KE key nor the survivor may be a manifest row: %s", line)
		}
	}
	for _, want := range []string{`"sha256"`, `"survivor"`, `"kind":"same"`, `"kind":"cover"`} {
		if !strings.Contains(string(reviewed), want) {
			t.Errorf("manifest row lacks %s: %s", want, reviewed)
		}
	}
	// Every admitted candidate stands on its own independent receipt, and the
	// digest in the manifest is the receipt's, not the survivors file's.
	adm, err := loadAdmission(newInputSet(), a.files)
	if err != nil {
		t.Fatal(err)
	}
	eachFileLine(t, manifest, func(line string) error {
		var row manifestRow
		if err := json.Unmarshal([]byte(line), &row); err != nil {
			return err
		}
		receipt, ok := adm.receipts[row.Key]
		if !ok {
			return fmt.Errorf("admitted key %q has no independent receipt", row.Key)
		}
		if receipt.SHA256 != row.SHA256 || receipt.Size != row.Size || receipt.ETag != row.ETag {
			return fmt.Errorf("admitted key %q does not stand on its receipt: %+v", row.Key, receipt)
		}
		return nil
	})

	fake := newFakeStore("stoarama", map[string]fakeObject{
		same: {100, md5ETagA}, a.cover: {400, coverETag}, candA: {100, md5ETagA}, a.cand: {100, "e"}, a.ke: {106, keETag},
	})
	ledger, err := a.deleteAgainst(t, fake, fresh, summaryPath, manifest)
	if err != nil {
		t.Fatalf("delete: %v", err)
	}
	header, rows := ledgerRows(t, ledger)
	if header.Type != "run" || header.ManifestSHA256 != sum.ManifestSHA256 || header.PinsSHA256 != sum.Inputs["best14_pins"] {
		t.Fatalf("ledger header must pin the run: %+v", header)
	}
	for _, name := range []string{"keep_1", "survivors", "nas_keep20", "best14_pins", "identities", "controller_protect"} {
		if header.Inputs[name] == "" {
			t.Errorf("ledger header must pin %s: %+v", name, header.Inputs)
		}
	}
	if len(rows) != 2 {
		t.Fatalf("want two ledger rows, got %+v", rows)
	}
	for _, row := range rows {
		if row.Outcome != outcomeDeleted {
			t.Fatalf("want both rows deleted, got %+v", rows)
		}
	}
	if fake.deleteCount() != 1 || !fake.keeps(a.ke, a.cover, same) {
		t.Fatalf("want one DeleteObjects that kept the KE key and both survivors; deletes=%d", fake.deleteCount())
	}
	if fake.headCount(same) != 1 || fake.headCount(a.cover) != 1 {
		t.Fatalf("each distinct survivor must be HEADed once: same=%d cover=%d", fake.headCount(same), fake.headCount(a.cover))
	}
}

// TestDeleteSurvivorHeadFailures forces each survivor HEAD failure and
// requires skipped_survivor, an aborted run and zero DeleteObjects.
func TestDeleteSurvivorHeadFailures(t *testing.T) {
	for name, mutate := range map[string]func(*fakeStore, string){
		"404":           func(f *fakeStore, key string) { delete(f.objects, key) },
		"size mismatch": func(f *fakeStore, key string) { f.objects[key] = fakeObject{401, coverETag} },
		"etag mismatch": func(f *fakeStore, key string) { f.objects[key] = fakeObject{400, "rewritten"} },
		"transport":     func(f *fakeStore, key string) { f.headErr[key] = fakeHeadError },
	} {
		t.Run(name, func(t *testing.T) {
			a := newAdmissionFixture(t)
			fresh, summaryPath, manifest, _ := a.plan(t, map[string]int64{a.cand: 100, a.cover: 400, a.ke: 106})
			fake := newFakeStore("stoarama", map[string]fakeObject{a.cover: {400, coverETag}, a.cand: {100, "e"}, a.ke: {106, keETag}})
			mutate(fake, a.cover)
			ledger, err := a.deleteAgainst(t, fake, fresh, summaryPath, manifest)
			if err == nil {
				t.Fatal("a failed survivor proof must abort the run")
			}
			_, rows := ledgerRows(t, ledger)
			if len(rows) != 1 || rows[0].Outcome != outcomeSkippedSurvivor || rows[0].Key != a.cand {
				t.Fatalf("want one skipped_survivor row, got %+v", rows)
			}
			if fake.deleteCount() != 0 || !fake.keeps(a.cand) {
				t.Fatalf("a failed survivor proof sent %d DeleteObjects", fake.deleteCount())
			}
			if fake.headCount(a.cover) == 0 {
				t.Fatal("the survivor must be HEADed")
			}
		})
	}
}

// TestDeleteRefusesTamperedManifestKKey recomputes both the manifest and the
// summary digest so only the keep-list admission can catch a K key.
func TestDeleteRefusesTamperedManifestKKey(t *testing.T) {
	a := newAdmissionFixture(t)
	// Append a manifest row for a key that is in K and that the rules alone
	// would delete (an outside-window collated key), and re-pin both SHAs.
	inK := "joined/nightly-collation-v2/objects/in-k.mp4"
	a.addIdentities(t, collatedIdentity(inK))
	a.setKeep(t,
		keepObject{Key: a.cover, Size: 400, SHA256: shaOf(a.cover), ETag: coverETag, Source: "ke-cover",
			Covers: []coverRef{{Key: a.cand, Size: 100, SHA256: shaOf(a.cand)}}},
		keepObject{Key: a.ke, Size: 106, SHA256: shaOf(a.ke), ETag: keETag, Source: "ke-serve"},
		keepObject{Key: inK, Size: 100, SHA256: shaOf(inK), ETag: "in-k-etag", Source: "served"})
	a.addReceipts(t, inK)
	fresh, summaryPath, manifest, sum := a.plan(t, map[string]int64{a.cand: 100, a.cover: 400, a.ke: 106, inK: 100})
	row := manifestRow{Key: inK, Size: 100, ETag: "e", MTime: w0, Class: deleteCollatedOutsideWindow, Reason: "outside_20d_window:joined/nightly-collation-v2"}
	f, err := os.OpenFile(manifest, os.O_APPEND|os.O_WRONLY, 0)
	if err != nil {
		t.Fatal(err)
	}
	if err := json.NewEncoder(f).Encode(row); err != nil {
		t.Fatal(err)
	}
	f.Close()
	digest := mustSHA(t, manifest)
	sum.ManifestSHA256 = digest
	raw, err := json.Marshal(sum)
	if err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(summaryPath, raw, 0o600); err != nil {
		t.Fatal(err)
	}
	fake := newFakeStore("stoarama", map[string]fakeObject{a.cover: {400, coverETag}, a.cand: {100, "e"}, a.ke: {106, keETag}, inK: {100, "in-k-etag"}})
	ledger, err := a.deleteAgainst(t, fake, fresh, summaryPath, manifest)
	if err != nil {
		t.Fatalf("a tampered K key must be skipped, not abort: %v", err)
	}
	_, rows := ledgerRows(t, ledger)
	saw := false
	for _, r := range rows {
		if r.Key == inK {
			saw = true
			if r.Outcome != outcomeSkippedProtected || !strings.Contains(r.Detail, string(protectKeepList)) {
				t.Fatalf("the K key must skip as keep_list, got %+v", r)
			}
		}
	}
	if !saw {
		t.Fatalf("no ledger row for the K key: %+v", rows)
	}
	if !fake.keeps(inK) {
		t.Fatal("a key in the keep list was deleted")
	}
	if fake.deleteCount() != 1 {
		t.Fatalf("only the one admitted candidate may be batched, got %d", fake.deleteCount())
	}
}

// TestDeleteRefusesChangedKeepFile rewrites K between plan and delete: the
// run must refuse before any HEAD or DeleteObjects.
func TestDeleteRefusesChangedKeepFile(t *testing.T) {
	a := newAdmissionFixture(t)
	fresh, summaryPath, manifest, _ := a.plan(t, map[string]int64{a.cand: 100, a.cover: 400, a.ke: 106})
	keepPath := a.files.keep[0]
	body, err := os.ReadFile(keepPath)
	if err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(keepPath, append(body, '\n'), 0o600); err != nil {
		t.Fatal(err)
	}
	fake := newFakeStore("stoarama", map[string]fakeObject{a.cover: {400, coverETag}, a.cand: {100, "e"}, a.ke: {106, keETag}})
	ledger, err := a.deleteAgainst(t, fake, fresh, summaryPath, manifest)
	if err == nil {
		t.Fatal("a changed keep file must refuse")
	}
	if fake.deleteCount() != 0 || len(fake.heads) != 0 {
		t.Fatalf("a changed keep file sent %d deletes and %d HEADs", fake.deleteCount(), len(fake.heads))
	}
	if _, err := os.Stat(ledger); !os.IsNotExist(err) {
		t.Fatalf("a refused run must not create a ledger: %v", err)
	}
}

// TestDeleteRefusesStaleNASVerification refuses a NAS survivor whose readback
// is older than --nas-max-age, before any wire call.
func TestDeleteRefusesStaleNASVerification(t *testing.T) {
	a := newAdmissionFixture(t)
	old := time.Now().UTC().Add(-25 * time.Hour).Format(time.RFC3339)
	writeJSONL(t, a.files.survivors, survivorRow{Key: a.cand, SHA256: shaOf(a.cand),
		Survivor: survivorRef{Store: "nas", RelativePath: "nas/old.mp4", Size: 100, SHA256: shaOf(a.cand), Kind: "same"}})
	writeJSONL(t, a.files.nasKeep20, map[string]any{"relative_path": "nas/old.mp4", "size": 100, "sha256": shaOf(a.cand), "verified_at": old})
	fresh, summaryPath, manifest, _ := a.plan(t, map[string]int64{a.cand: 100, a.cover: 400, a.ke: 106})
	fake := newFakeStore("stoarama", map[string]fakeObject{a.cand: {100, "e"}})
	ledger, err := a.deleteAgainst(t, fake, fresh, summaryPath, manifest)
	if err == nil || !strings.Contains(err.Error(), "nas-keep20") {
		t.Fatalf("a stale NAS receipt must refuse, got %v", err)
	}
	if fake.deleteCount() != 0 || !fake.keeps(a.cand) {
		t.Fatalf("a stale NAS receipt sent %d DeleteObjects", fake.deleteCount())
	}
	if _, err := os.Stat(ledger); !os.IsNotExist(err) {
		t.Fatalf("a refused run must not create a ledger: %v", err)
	}
	// Within the default 24h the same run proceeds, after a fresh plan pins
	// the rewritten receipt.
	writeJSONL(t, a.files.nasKeep20, map[string]any{"relative_path": "nas/old.mp4", "size": 100, "sha256": shaOf(a.cand),
		"verified_at": time.Now().UTC().Add(-23 * time.Hour).Format(time.RFC3339)})
	fresh, summaryPath, manifest, _ = a.plan(t, map[string]int64{a.cand: 100, a.cover: 400, a.ke: 106})
	fake = newFakeStore("stoarama", map[string]fakeObject{a.cand: {100, "e"}})
	if _, err := a.deleteAgainst(t, fake, fresh, summaryPath, manifest); err != nil {
		t.Fatalf("a fresh NAS receipt must run: %v", err)
	}
	if fake.deleteCount() != 1 {
		t.Fatalf("a fresh NAS receipt must delete, got %d", fake.deleteCount())
	}
}

// TestPinsChangeBetweenBatchesStopsTheRun pins two keys into two batch-sized
// units and rewrites the opaque pins between them: batch 2 is never sent.
func TestPinsChangeBetweenBatchesStopsTheRun(t *testing.T) {
	a := newAdmissionFixture(t)
	keys := []string{"joined/nightly-collation-v2/objects/one.mp4", "joined/nightly-collation-v2/objects/two.mp4"}
	copies := []string{"joined/recovery/objects/one-copy.mp4", "joined/recovery/objects/two-copy.mp4"}
	for _, k := range keys {
		a.addIdentities(t, collatedIdentity(k))
		a.etags[k] = md5ETagA
	}
	rows := []any{keepObject{Key: a.ke, Size: 106, SHA256: shaOf(a.ke), ETag: keETag, Source: "ke-serve"}}
	var srows []any
	listing := map[string]int64{a.ke: 106}
	for i, k := range keys {
		rows = append(rows, keepObject{Key: copies[i], Size: 100, SHA256: shaOf(k), ETag: md5ETagA, Source: "served"})
		srows = append(srows, survivorRow{Key: k, SHA256: shaOf(k),
			Survivor: survivorRef{Store: "r2", Key: copies[i], Size: 100, SHA256: shaOf(k), Kind: "same"}})
		listing[k], listing[copies[i]] = 100, 100
	}
	a.setKeep(t, rows...)
	a.addReceipts(t, keys...)
	writeJSONL(t, a.files.survivors, srows...)
	fresh, summaryPath, manifest, sum := a.plan(t, listing)
	if sum.Delete.Objects != 2 {
		t.Fatalf("want two admitted rows, got %+v (%+v)", sum.Delete, sum.ByClass)
	}

	prev := deleteBatchSize
	deleteBatchSize = 1
	t.Cleanup(func() { deleteBatchSize = prev })

	fake := newFakeStore("stoarama", map[string]fakeObject{
		keys[0]: {100, md5ETagA}, keys[1]: {100, md5ETagA}, copies[0]: {100, md5ETagA}, copies[1]: {100, md5ETagA},
		a.ke: {106, keETag}})
	pins := a.files.best14Pins
	fake.beforeDelete = func() {
		// The first batch is on the wire; the reviewed pins move under it.
		if err := os.WriteFile(pins, []byte(`{"generation":"rewritten"}`+"\n"), 0o600); err != nil {
			t.Error(err)
		}
	}
	ledger, err := a.deleteAgainst(t, fake, fresh, summaryPath, manifest)
	if err == nil {
		t.Fatal("a pins change between batches must error the run")
	}
	if fake.deleteCount() != 1 {
		t.Fatalf("batch 2 must never be sent, got %d DeleteObjects", fake.deleteCount())
	}
	live := 0
	for _, k := range keys {
		if fake.keeps(k) {
			live++
		}
	}
	if live != 1 {
		t.Fatalf("exactly one candidate must survive the abort, %d did", live)
	}
	_, rows2 := ledgerRows(t, ledger)
	sawSkipped := false
	for _, r := range rows2 {
		if r.Outcome == outcomeSkippedSurvivor && strings.Contains(r.Detail, "best14-pins") {
			sawSkipped = true
		}
	}
	if !sawSkipped {
		t.Fatalf("batch 2 must be recorded skipped_survivor, got %+v", rows2)
	}
}

// TestDeleteBatchHeadsEachSurvivorOnce proves the per-batch proof is one HEAD
// per distinct survivor, not one per key, and a shared survivor admits both.
func TestDeleteBatchHeadsEachSurvivorOnce(t *testing.T) {
	a := newAdmissionFixture(t)
	second := "joined/nightly-collation-v2/objects/second.mp4"
	a.addIdentities(t, collatedIdentity(second))
	a.setKeep(t,
		keepObject{Key: a.cover, Size: 400, SHA256: shaOf(a.cover), ETag: coverETag, Source: "ke-cover",
			Covers: []coverRef{
				{Key: a.cand, Size: 100, SHA256: shaOf(a.cand)},
				{Key: second, Size: 100, SHA256: shaOf(second)},
			}},
		keepObject{Key: a.ke, Size: 106, SHA256: shaOf(a.ke), ETag: keETag, Source: "ke-serve"})
	a.addReceipts(t, second)
	writeJSONL(t, a.files.survivors,
		survivorRow{Key: a.cand, SHA256: shaOf(a.cand),
			Survivor: survivorRef{Store: "r2", Key: a.cover, Size: 400, SHA256: shaOf(a.cover), Kind: "cover"}},
		survivorRow{Key: second, SHA256: shaOf(second),
			Survivor: survivorRef{Store: "r2", Key: a.cover, Size: 400, SHA256: shaOf(a.cover), Kind: "cover"}})
	fresh, summaryPath, manifest, sum := a.plan(t, map[string]int64{a.cand: 100, second: 100, a.cover: 400, a.ke: 106})
	if sum.Delete.Objects != 2 {
		t.Fatalf("want both candidates admitted, got %+v (%+v)", sum.Delete, sum.ByClass)
	}
	fake := newFakeStore("stoarama", map[string]fakeObject{
		a.cover: {400, coverETag}, a.cand: {100, "e"}, second: {100, "e"}, a.ke: {106, keETag}})
	if _, err := a.deleteAgainst(t, fake, fresh, summaryPath, manifest); err != nil {
		t.Fatalf("delete: %v", err)
	}
	if got := fake.headCount(a.cover); got != 1 {
		t.Fatalf("a shared survivor must be HEADed once, got %d", got)
	}
	if fake.deleteCount() != 1 || !fake.keeps(a.ke, a.cover) {
		t.Fatalf("want one batch keeping the shared survivor, deletes=%d", fake.deleteCount())
	}
}

// TestNASMaxAgeBounds refuses an out-of-range --nas-max-age before any wire.
func TestNASMaxAgeBounds(t *testing.T) {
	a := newAdmissionFixture(t)
	fresh, summaryPath, manifest, _ := a.plan(t, map[string]int64{a.cand: 100, a.cover: 400, a.ke: 106})
	for _, age := range []string{"0s", "-1h", "73h"} {
		fake := newFakeStore("stoarama", map[string]fakeObject{a.cover: {400, coverETag}, a.cand: {100, "e"}})
		if _, err := a.deleteAgainst(t, fake, fresh, summaryPath, manifest, "--nas-max-age", age); err == nil {
			t.Fatalf("--nas-max-age %s must refuse", age)
		}
		if fake.deleteCount() != 0 || len(fake.heads) != 0 {
			t.Fatalf("--nas-max-age %s sent %d deletes and %d HEADs", age, fake.deleteCount(), len(fake.heads))
		}
	}
	fake := newFakeStore("stoarama", map[string]fakeObject{a.cover: {400, coverETag}, a.cand: {100, "e"}, a.ke: {106, keETag}})
	if _, err := a.deleteAgainst(t, fake, fresh, summaryPath, manifest, "--nas-max-age", "72h"); err != nil {
		t.Fatalf("the 72h maximum must be accepted: %v", err)
	}
}

// TestDeleteRefusesManifestSurvivorThatDiffersFromProof re-points one manifest
// row's survivor at a different K copy and re-pins the manifest: the batch HEAD
// would prove a copy admission never proved, so that key must stay.
func TestDeleteRefusesManifestSurvivorThatDiffersFromProof(t *testing.T) {
	a := newAdmissionFixture(t)
	keys := []string{"joined/nightly-collation-v2/objects/one.mp4", "joined/nightly-collation-v2/objects/two.mp4"}
	copies := []string{"joined/recovery/objects/one-copy.mp4", "joined/recovery/objects/two-copy.mp4"}
	for _, k := range keys {
		a.addIdentities(t, collatedIdentity(k))
		a.etags[k] = md5ETagA
	}
	rows := []any{keepObject{Key: a.ke, Size: 106, SHA256: shaOf(a.ke), ETag: keETag, Source: "ke-serve"}}
	var srows []any
	listing := map[string]int64{a.ke: 106}
	for i, k := range keys {
		rows = append(rows, keepObject{Key: copies[i], Size: 100, SHA256: shaOf(k), ETag: md5ETagA, Source: "served"})
		srows = append(srows, survivorRow{Key: k, SHA256: shaOf(k),
			Survivor: survivorRef{Store: "r2", Key: copies[i], Size: 100, SHA256: shaOf(k), Kind: "same"}})
		listing[k], listing[copies[i]] = 100, 100
	}
	a.setKeep(t, rows...)
	a.addReceipts(t, keys...)
	writeJSONL(t, a.files.survivors, srows...)
	fresh, summaryPath, manifest, sum := a.plan(t, listing)
	if sum.Delete.Objects != 2 {
		t.Fatalf("want two admitted rows, got %+v", sum.Delete)
	}
	var out []any
	eachFileLine(t, manifest, func(line string) error {
		var row manifestRow
		if err := json.Unmarshal([]byte(line), &row); err != nil {
			return err
		}
		if row.Key == keys[0] {
			moved := *row.Survivor
			moved.Key = copies[1]
			row.Survivor = &moved
		}
		out = append(out, row)
		return nil
	})
	writeJSONL(t, manifest, out...)
	sum.ManifestSHA256 = mustSHA(t, manifest)
	raw, err := json.Marshal(sum)
	if err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(summaryPath, raw, 0o600); err != nil {
		t.Fatal(err)
	}
	fake := newFakeStore("stoarama", map[string]fakeObject{
		keys[0]: {100, md5ETagA}, keys[1]: {100, md5ETagA}, copies[0]: {100, md5ETagA}, copies[1]: {100, md5ETagA},
		a.ke: {106, keETag}})
	ledger, err := a.deleteAgainst(t, fake, fresh, summaryPath, manifest)
	if err != nil {
		t.Fatalf("a re-pointed survivor must be skipped, not abort: %v", err)
	}
	if !fake.keeps(keys[0]) {
		t.Fatal("the key whose manifest survivor differs from its proof was deleted")
	}
	if fake.keeps(keys[1]) {
		t.Fatal("the correctly proven key should have been deleted")
	}
	_, lrows := ledgerRows(t, ledger)
	for _, r := range lrows {
		if r.Key == keys[0] && (r.Outcome != outcomeSkippedProtected || !strings.Contains(r.Detail, "survivor_differs_from_proof")) {
			t.Fatalf("want skipped_protected survivor_differs_from_proof, got %+v", r)
		}
	}
}
