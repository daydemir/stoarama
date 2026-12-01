package main

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/json"
	"flag"
	"fmt"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"sort"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"
)

// fakeS3 lists with prefix, delimiter and a deliberately tiny page size.
// Every attempted mutation is recorded and refused.
type fakeS3 struct {
	mu      sync.Mutex
	objects map[string]int64
	deletes int
	page    int
}

func (f *fakeS3) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	f.mu.Lock()
	defer f.mu.Unlock()
	q := r.URL.Query()
	if r.Method != http.MethodGet {
		f.deletes++
		http.Error(w, "unexpected mutation", http.StatusBadRequest)
		return
	}
	prefix, delim := q.Get("prefix"), q.Get("delimiter")
	keys := make([]string, 0, len(f.objects))
	for k := range f.objects {
		keys = append(keys, k)
	}
	sort.Strings(keys)
	start, _ := strconv.Atoi(q.Get("continuation-token"))
	var entries []string // objects as "o:key", prefixes as "p:prefix", in order
	seen := map[string]bool{}
	for _, k := range keys {
		if !strings.HasPrefix(k, prefix) {
			continue
		}
		if delim != "" {
			if i := strings.Index(k[len(prefix):], delim); i >= 0 {
				p := k[:len(prefix)+i+1]
				if !seen[p] {
					seen[p] = true
					entries = append(entries, "p:"+p)
				}
				continue
			}
		}
		entries = append(entries, "o:"+k)
	}
	end := min(start+f.page, len(entries))
	var out bytes.Buffer
	fmt.Fprintf(&out, `<ListBucketResult><IsTruncated>%t</IsTruncated>`, end < len(entries))
	if end < len(entries) {
		fmt.Fprintf(&out, `<NextContinuationToken>%d</NextContinuationToken>`, end)
	}
	for _, e := range entries[start:end] {
		if strings.HasPrefix(e, "p:") {
			fmt.Fprintf(&out, `<CommonPrefixes><Prefix>%s</Prefix></CommonPrefixes>`, e[2:])
		} else {
			fmt.Fprintf(&out, `<Contents><Key>%s</Key><Size>%d</Size><ETag>"e"</ETag><LastModified>2026-11-01T00:00:00Z</LastModified></Contents>`, e[2:], f.objects[e[2:]])
		}
	}
	out.WriteString(`</ListBucketResult>`)
	w.Write(out.Bytes())
}

const day = int64(86400)

// Stream 10 keeps [w0, w0+20d); stream 20 is Keep Everything.
var w0 = time.Date(2026, 9, 1, 0, 0, 0, 0, time.UTC).Unix()

func writeFile(t *testing.T, dir, name, body string) string {
	t.Helper()
	p := filepath.Join(dir, name)
	if err := os.WriteFile(p, []byte(body), 0o600); err != nil {
		t.Fatal(err)
	}
	return p
}

// shaOf is a deterministic 64-hex stand-in for a key's content digest.
func shaOf(key string) string {
	return fmt.Sprintf("%x", sha256.Sum256([]byte(key)))
}

// admissionFiles writes a keep list K, per-key survivors, NAS readback
// receipts and the opaque best-14 pins. Every fixture key is a NAS survivor of
// its own bytes, so the shared fixture's delete classes stay admissible; tests
// that exercise R2 survivors, covers or bad proofs write their own files.
func admissionFiles(t *testing.T, dir string, objects map[string]int64) (keep []string, survivors, nasKeep20, pins string) {
	t.Helper()
	keepBody := &strings.Builder{}
	fmt.Fprintf(keepBody, `{"key":"managed/acct-47/ke_folder/x.mp4","size":106,"sha256":%q,"etag":"e","source":"served"}`, shaOf("managed/acct-47/ke_folder/x.mp4"))
	keep = []string{writeFile(t, dir, "keep.jsonl", keepBody.String()+"\n")}
	sb, nb, rb := &strings.Builder{}, &strings.Builder{}, &strings.Builder{}
	now := time.Now().UTC().Format(time.RFC3339)
	for key, size := range objects {
		fmt.Fprintf(sb, `{"key":%q,"sha256":%q,"survivor":{"store":"nas","relative_path":"nas/%s","size":%d,"sha256":%q,"kind":"same"}}`+"\n",
			key, shaOf(key), key, size, shaOf(key))
		fmt.Fprintf(nb, `{"relative_path":"nas/%s","size":%d,"sha256":%q,"verified_at":%q}`+"\n", key, size, shaOf(key), now)
		fmt.Fprintf(rb, `{"key":%q,"size":%d,"etag":"e","sha256":%q,"source":"full_body"}`+"\n", key, size, shaOf(key))
	}
	survivors = writeFile(t, dir, "survivors.jsonl", sb.String())
	nasKeep20 = writeFile(t, dir, "nas-keep20.jsonl", nb.String())
	pins = writeFile(t, dir, "best14-pins.json", `{"generation":"gss-2026-11"}`+"\n")
	// Every fixture key is independently receipted, so admission never has to
	// guess what a candidate's bytes are.
	writeFile(t, dir, "candidate-receipts.jsonl", rb.String())
	return keep, survivors, nasKeep20, pins
}

// admissionArgs renders the admission flags for a plan or delete call.
func admissionArgs(f ruleFiles) []string {
	out := []string{"--survivors", f.survivors, "--nas-keep20", f.nasKeep20, "--best14-pins", f.best14Pins,
		"--candidate-receipts", f.candidateReceipts, "--keep-previous", f.keepPrevious, "--keep-sources", f.keepSources,
		"--refuse-previous", f.refusePrevious,
		"--lock-readback", f.lockReadback, "--lock-bucket", f.lockBucket}
	for _, x := range f.allowedPrefixes {
		out = append(out, "--allowed-prefix", x)
	}
	if f.unlockedAck != "" {
		out = append(out, "--unlocked-survivors-ack", f.unlockedAck)
	}
	for _, k := range f.keep {
		out = append(out, "--keep", k)
	}
	for _, r := range f.refuseKeys {
		out = append(out, "--refuse-keys", r)
	}
	for _, r := range f.refuseRelease {
		out = append(out, "--refuse-release", r)
	}
	for _, r := range f.oldGenerationKeys {
		out = append(out, "--old-generation-keys", r)
	}
	if f.currentGenerations != "" {
		out = append(out, "--current-generations", f.currentGenerations)
	}
	if f.retireWithoutSurvivor != "" {
		out = append(out, "--retire-without-survivor", f.retireWithoutSurvivor)
	}
	if f.keRawCoverClass != "" {
		out = append(out, "--ke-raw-cover-class", f.keRawCoverClass)
	}
	if f.keRawCoverPlan != "" {
		out = append(out, "--ke-raw-cover-plan", f.keRawCoverPlan)
	}
	if f.keRawCoverIntents != "" {
		out = append(out, "--ke-raw-cover-intents", f.keRawCoverIntents)
	}
	return out
}

// writeRefuse writes a live delivery roster and returns its path. Each key
// becomes a two-column page_link<TAB>key row, the operator's live shape.
func writeRefuse(t *testing.T, dir, name string, keys ...string) string {
	t.Helper()
	body := &strings.Builder{}
	for _, k := range keys {
		fmt.Fprintf(body, "https://gss.example/pages/x.mp4\t%s\n", k)
	}
	return writeFile(t, dir, name, body.String())
}

// writeLock writes a bucket-lock read-back in Cloudflare's GET lock shape: one
// indefinite, enabled rule per prefix.
func writeLock(t *testing.T, dir, name string, prefixes ...string) string {
	t.Helper()
	rules := make([]lockRule, 0, len(prefixes))
	for i, p := range prefixes {
		rules = append(rules, lockRule{ID: fmt.Sprintf("rule-%d", i+1), Enabled: true, Prefix: p,
			Condition: lockCondition{Type: "Indefinite"}})
	}
	body, err := json.Marshal(map[string]any{
		"result":  map[string]any{"rules": rules},
		"success": true,
	})
	if err != nil {
		t.Fatal(err)
	}
	return writeFile(t, dir, name, string(body)+"\n")
}

func fixture(t *testing.T) (ruleFiles, map[string]int64) {
	dir := t.TempDir()
	objects := map[string]int64{
		"managed/acct-47/a_folder/old.mp4":                 100, // RAW outside window: delete
		"managed/acct-47/a_folder/in.mp4":                  101, // RAW inside window, not on NAS
		"managed/acct-47/a_folder/innas.mp4":               102, // RAW inside window, on NAS (controller window still protects)
		"managed/acct-47/a_folder/edge.mp4":                103, // RAW outside, but input to a window output
		"managed/acct-47/a_folder/hold.mp4":                104, // RAW outside, live stitch input
		"managed/acct-47/a_folder/late.mp4":                105, // RAW outside, becomes protected before delete
		"managed/acct-47/ke_folder/x.mp4":                  106, // Keep Everything stream
		"managed/acct-47/ke_folder/alias.mp4":              107, // alias under a KE folder
		"managed/acct-47/recordings/1/ke.mp4":              108, // KE stream, generic folder
		"managed/acct-47/recordings/2/old.mp4":             109, // generic folder is not KE: delete
		"joined/nightly-collation-v2/objects/old.mp4":      200, // collated outside: delete
		"joined/nightly-collation-v2/objects/page.mp4":     201, // page link
		"joined/best14-20261021/z.mp4":                     300, // controller unresolved prefix
		"datasets/global-street-scores-delivery/47/r.json": 5,
		"app/state.json":                                   6, // no identity: unclassified
	}
	for i := 0; i < 2500; i++ { // more than two delete batches
		objects[fmt.Sprintf("managed/acct-47/a_folder/bulk/%04d.mp4", i)] = 10
	}
	ids := &strings.Builder{}
	row := func(k kind, key string, stream, start, end, size int64, nas bool, folder string) {
		fmt.Fprintf(ids, "%s\t%s\t%d\t%d\t%d\t%d\t%s\t0\t%s\t1\n", k, key, stream, start, end, size, map[bool]string{true: "t", false: "f"}[nas], folder)
	}
	out := w0 - 30*day
	row(kindRaw, "managed/acct-47/a_folder/old.mp4", 10, out, out+60, 100, false, "a_folder")
	row(kindRaw, "managed/acct-47/a_folder/in.mp4", 10, w0+day, w0+day+60, 101, false, "a_folder")
	row(kindRaw, "managed/acct-47/a_folder/innas.mp4", 10, w0+day, w0+day+60, 102, true, "a_folder")
	row(kindRaw, "managed/acct-47/a_folder/edge.mp4", 10, w0-120, w0-60, 103, false, "a_folder")
	row(kindRaw, "managed/acct-47/a_folder/hold.mp4", 10, out, out+60, 104, false, "a_folder")
	row(kindRaw, "managed/acct-47/a_folder/late.mp4", 10, out, out+60, 105, false, "a_folder")
	row(kindRaw, "managed/acct-47/ke_folder/x.mp4", 20, out, out+60, 106, false, "ke_folder")
	row(kindRaw, "managed/acct-47/ke_folder/alias.mp4", 10, out, out+60, 107, false, "a_folder")
	row(kindRaw, "managed/acct-47/recordings/1/ke.mp4", 20, out, out+60, 108, false, "recordings")
	row(kindRaw, "managed/acct-47/recordings/2/old.mp4", 10, out, out+60, 109, false, "recordings")
	row(kindCollated, "joined/nightly-collation-v2/objects/old.mp4", 10, out, out+3600, 200, false, "a_folder")
	row(kindCollated, "joined/nightly-collation-v2/objects/page.mp4", 10, out, out+3600, 201, false, "a_folder")
	for i := 0; i < 2500; i++ {
		row(kindRaw, fmt.Sprintf("managed/acct-47/a_folder/bulk/%04d.mp4", i), 10, out, out+60, 10, false, "a_folder")
	}
	ws := time.Unix(w0, 0).UTC().Format(time.RFC3339)
	we := time.Unix(w0+20*day, 0).UTC().Format(time.RFC3339)
	controller := strings.Join([]string{
		`{"type":"meta","bucket":"stoarama","unmapped":"protect","keep_everything_stream_ids":[20]}`,
		`{"type":"stream_window","stream_id":10,"start_utc":"` + ws + `","end_utc_exclusive":"` + we + `"}`,
		`{"type":"stream_window","stream_id":20,"start_utc":"` + ws + `","end_utc_exclusive":"` + we + `"}`,
		`{"type":"key","bucket":"stoarama","key":"managed/acct-47/a_folder/hold.mp4","reasons":["live_stitch_input"]}`,
		`{"type":"prefix","bucket":"stoarama","prefix":"joined/best14-20261021/","reasons":["unresolved_best14_delivery_identity"]}`,
		`{"type":"prefix","bucket":"stoarama","prefix":"datasets/global-street-scores-delivery/47/","reasons":["live_delivery_registry_assets_and_tickets"]}`,
	}, "\n") + "\n"
	return ruleFiles{
		identities: writeFile(t, dir, "ids.tsv", ids.String()),
		dbProtect:  writeFile(t, dir, "db.tsv", "page_link\tjoined/nightly-collation-v2/objects/page.mp4\nnas_cleanup_hold\tmanaged/acct-47/a_folder/old.mp4\n"),
		closure:    writeFile(t, dir, "closure.tsv", "window_output_input\tmanaged/acct-47/a_folder/edge.mp4\n"),
		controller: writeFile(t, dir, "controller.jsonl", controller),
		picks:      writeFile(t, dir, "picks.json", `{"choices":{"10":{"choice":"none"},"20":{"choice":"all"}}}`),
		recentFrom: "2026-11-20T00:00:00Z",
	}, objects
}

// fixtureWithAdmission is fixture plus the keep list and survivor proofs the
// restored delete path requires.
func fixtureWithAdmission(t *testing.T) (ruleFiles, map[string]int64) {
	t.Helper()
	files, objects := fixture(t)
	dir := t.TempDir()
	files.keep, files.survivors, files.nasKeep20, files.best14Pins = admissionFiles(t, dir, objects)
	files.candidateReceipts = filepath.Join(dir, "candidate-receipts.jsonl")
	// The whole fixture bucket grew up under two roots; a first run may keep
	// exactly what it keeps now, must cover the one source it uses, and may
	// only rest on survivors under a bucket-locked prefix.
	files.allowedPrefixes = []string{"managed/", "joined/"}
	files.lockReadback = writeLock(t, dir, "lock.json", "managed/", "joined/")
	files.lockBucket = "stoarama"
	files.keepPrevious = files.keep[0]
	files.keepSources = "served"
	files.refuseKeys = []string{writeRefuse(t, dir, "refuse.tsv", "managed/acct-47/ke_folder/x.mp4")}
	files.refusePrevious = files.refuseKeys[0]
	return files, objects
}

func TestDecide(t *testing.T) {
	files, objects := fixture(t)
	r, err := files.load()
	if err != nil {
		t.Fatal(err)
	}
	want := map[string]class{
		"managed/acct-47/a_folder/old.mp4":                 deleteRawOutsideWindow,
		"managed/acct-47/a_folder/in.mp4":                  protectWindowNotOnNAS,
		"managed/acct-47/a_folder/innas.mp4":               protectWindowOnNAS,
		"managed/acct-47/a_folder/edge.mp4":                protectStitchClosure,
		"managed/acct-47/a_folder/hold.mp4":                protectNASPipeline,
		"managed/acct-47/ke_folder/x.mp4":                  protectKeepEverything,
		"managed/acct-47/ke_folder/alias.mp4":              protectKeepEverything,
		"managed/acct-47/recordings/1/ke.mp4":              protectKeepEverything,
		"managed/acct-47/recordings/2/old.mp4":             deleteRawOutsideWindow,
		"joined/nightly-collation-v2/objects/old.mp4":      deleteCollatedOutsideWindow,
		"joined/nightly-collation-v2/objects/page.mp4":     deleteCollatedOutsideWindow, // page_link holds only inside the window
		"joined/best14-20261021/z.mp4":                     protectUnclassified,
		"datasets/global-street-scores-delivery/47/r.json": protectLiveSite,
		"app/state.json":                                   protectUnclassified,
	}
	for key, c := range want {
		got, reason := r.decide(object{Key: key, Size: objects[key], MTime: w0})
		if got != c {
			t.Errorf("%s: got %s (%s), want %s", key, got, reason, c)
		}
	}
	if c, _ := r.decide(object{Key: "managed/acct-47/a_folder/old.mp4", Size: 100, MTime: time.Now().Unix()}); c != protectRecentWrite {
		t.Errorf("recent write: got %s", c)
	}
	if c, _ := r.decide(object{Key: "managed/acct-47/a_folder/old.mp4", Size: 99, MTime: w0}); c != protectUnclassified {
		t.Errorf("size drift: got %s", c)
	}
}

func TestListPlanAndDeleteHoldAgainstFakeS3(t *testing.T) {
	files, objects := fixtureWithAdmission(t)
	fake := &fakeS3{objects: map[string]int64{}, page: 7}
	for k, v := range objects {
		fake.objects[k] = v
	}
	srv := httptest.NewServer(fake)
	defer srv.Close()
	t.Setenv("R2_ENDPOINT", srv.URL)
	t.Setenv("R2_ACCESS_KEY_ID", "k")
	t.Setenv("R2_SECRET_ACCESS_KEY", "s")
	t.Setenv("R2_BUCKET", "stoarama")
	st, err := storeFromEnv()
	if err != nil {
		t.Fatal(err)
	}
	dir := t.TempDir()
	snap, err := os.Create(filepath.Join(dir, "snapshot.tsv"))
	if err != nil {
		t.Fatal(err)
	}
	n, _, err := listBucket(context.Background(), st, 8, 3, []string{""}, snap)
	snap.Close()
	if err != nil || n != int64(len(objects)) {
		t.Fatalf("listed %d of %d: %v", n, len(objects), err)
	}
	// Root prefixes list exactly the keys under them.
	roots := []string{"managed/acct-47/a_folder/", "joined/"}
	want := 0
	for key := range objects {
		if strings.HasPrefix(key, roots[0]) || strings.HasPrefix(key, roots[1]) {
			want++
		}
	}
	var scoped strings.Builder
	if got, _, err := listBucket(context.Background(), st, 8, 3, roots, &scoped); err != nil || got != int64(want) || want == 0 {
		t.Fatalf("scoped listing %d of %d: %v", got, want, err)
	}

	out := filepath.Join(dir, "plan")
	args := append([]string{"--snapshot", snap.Name(), "--out", out, "--identities", files.identities, "--db-protect", files.dbProtect,
		"--closure", files.closure, "--controller-protect", files.controller, "--picks", files.picks, "--recent-from", files.recentFrom},
		admissionArgs(files)...)
	if err := runPlan(args); err != nil {
		t.Fatal(err)
	}
	var sum summary
	raw, _ := os.ReadFile(filepath.Join(out, "summary.json"))
	if err := json.Unmarshal(raw, &sum); err != nil {
		t.Fatal(err)
	}
	if sum.Delete.Objects != 2500+5 || sum.Listed.Objects != int64(len(objects)) {
		t.Fatalf("delete %d listed %d", sum.Delete.Objects, sum.Listed.Objects)
	}
	manifest := filepath.Join(out, "delete-manifest.jsonl")
	if got, _ := fileSHA256(manifest); got != sum.ManifestSHA256 {
		t.Fatal("summary does not pin the manifest digest")
	}
	// Every manifest row carries the bytes and the survivor it was judged on.
	eachFileLine(t, manifest, func(line string) error {
		var row manifestRow
		if err := json.Unmarshal([]byte(line), &row); err != nil {
			return err
		}
		if row.Survivor == nil || row.SHA256 != shaOf(row.Key) || row.Survivor.Store != "nas" {
			return fmt.Errorf("row %s lost its survivor proof: %+v", row.Key, row)
		}
		return nil
	})

	summaryPath := filepath.Join(out, "summary.json")
	run, err := verifyReviewedInputs(newInputSet(), manifest, summaryPath, sum.ManifestSHA256, mustSHA(t, summaryPath), files)
	if err != nil || run.Inputs["controller_protect"] == "" || run.Inputs["survivors"] == "" ||
		run.Inputs["nas_keep20"] == "" || run.Inputs["best14_pins"] == "" || run.Inputs["keep_1"] == "" || run.RecentFrom != files.recentFrom {
		t.Fatalf("reviewed inputs must pin every new file: %v %+v", err, run)
	}
	if _, err := verifyReviewedInputs(newInputSet(), manifest, summaryPath, strings.Repeat("0", 64), mustSHA(t, summaryPath), files); err == nil {
		t.Fatal("wrong manifest digest must refuse")
	}
	other := files
	other.recentFrom = "2026-11-19T00:00:00Z"
	if _, err := verifyReviewedInputs(newInputSet(), manifest, summaryPath, sum.ManifestSHA256, mustSHA(t, summaryPath), other); err == nil {
		t.Fatal("a recent-from other than the plan's must refuse")
	}

	// A key protected by a reason that holds outside the window after the plan:
	// the changed input refuses the run, and the per-key re-check skips it even
	// when called directly.
	f, _ := os.OpenFile(files.dbProtect, os.O_APPEND|os.O_WRONLY, 0)
	f.WriteString("stitch_input_hold\tmanaged/acct-47/a_folder/late.mp4\n")
	f.Close()
	if _, err := verifyReviewedInputs(newInputSet(), manifest, summaryPath, sum.ManifestSHA256, mustSHA(t, summaryPath), files); err == nil {
		t.Fatal("a changed protect input must refuse")
	}
}

func TestReleaseWindowOnLiveEvidence(t *testing.T) {
	files, _ := fixture(t)
	dir := t.TempDir()
	out := w0 - 30*day
	files.derived = writeFile(t, dir, "derived.tsv", strings.Join([]string{
		fmt.Sprintf("dup\tjoined/best14-20261021/dup.mp4\t10\t0\t0\t50\tf\t0\t\tpage_dup"),
		fmt.Sprintf("dup\tjoined/best14-20261021/kedup.mp4\t20\t0\t0\t51\tf\t0\t\tpage_dup"),
		fmt.Sprintf("col\tjoined/best14-20261021/old.mp4\t10\t%d\t%d\t52\tf\t0\t\tbest14", out, out+60),
	}, "\n")+"\n")
	ev := func(key string, match bool, verified, nasMTime int64) string {
		return fmt.Sprintf("raw\t%s\t%s\t%d\t%d\t0", key, map[bool]string{true: "t", false: "f"}[match], verified, nasMTime)
	}
	files.nasEvidence = writeFile(t, dir, "evidence.tsv", strings.Join([]string{
		ev("managed/acct-47/a_folder/innas.mp4", true, w0+2*day, w0+day), // fresh, stitched: delete
		ev("managed/acct-47/a_folder/in.mp4", true, w0+2*day, w0+3*day),  // NAS file changed after verify
		ev("managed/acct-47/a_folder/edge2.mp4", true, w0+2*day, 0),      // fresh, never stitched: still deletable
	}, "\n")+"\n")
	if _, err := files.load(); err == nil {
		t.Fatal("evidence without --release nas_keep_20 must refuse")
	}
	files.release = "nas_keep_20,unresolved_best14_delivery_identity"
	f, _ := os.OpenFile(files.identities, os.O_APPEND|os.O_WRONLY, 0)
	fmt.Fprintf(f, "raw\tmanaged/acct-47/a_folder/edge2.mp4\t10\t%d\t%d\t110\tt\t0\ta_folder\t1\n", w0+day, w0+day+60)
	f.Close()
	c, _ := os.OpenFile(files.closure, os.O_APPEND|os.O_WRONLY, 0)
	c.WriteString("window_output_input\tmanaged/acct-47/a_folder/innas.mp4\n")
	c.Close()
	r, err := files.load()
	if err != nil {
		t.Fatal(err)
	}
	for key, want := range map[string]class{
		"managed/acct-47/a_folder/innas.mp4": deleteWindowOnNAS,
		"managed/acct-47/a_folder/in.mp4":    protectWindowStale,
		"managed/acct-47/a_folder/edge2.mp4": deleteWindowOnNAS,
		"joined/best14-20261021/dup.mp4":     deleteDuplicateOfPageLink,
		"joined/best14-20261021/kedup.mp4":   protectKeepEverything,
		"joined/best14-20261021/old.mp4":     deleteCollatedOutsideWindow,
		"joined/best14-20261021/z.mp4":       protectUnclassified, // released prefix, still no identity
	} {
		size := map[string]int64{"managed/acct-47/a_folder/innas.mp4": 102, "managed/acct-47/a_folder/in.mp4": 101,
			"managed/acct-47/a_folder/edge2.mp4": 110, "joined/best14-20261021/dup.mp4": 50, "joined/best14-20261021/kedup.mp4": 51,
			"joined/best14-20261021/old.mp4": 52, "joined/best14-20261021/z.mp4": 300}[key]
		if got, reason := r.decide(object{Key: key, Size: size, MTime: w0}); got != want {
			t.Errorf("%s: got %s (%s), want %s", key, got, reason, want)
		}
	}
	if got, _ := r.decide(object{Key: "managed/acct-47/a_folder/innas.mp4", Size: 102, MTime: w0 + 3*day}); got != protectWindowStale {
		t.Errorf("R2 object changed after verify: got %s", got)
	}
}

// keFixture deliberately supplies best-14 coverage rows for KE keys: such rows
// must never override the Keep Everything classification.
func keFixture(t *testing.T) (ruleFiles, *strings.Builder) {
	t.Helper()
	files, _ := fixture(t)
	extra := &strings.Builder{}
	out := w0 - 30*day
	row := func(k kind, key string, stream, size int64, folder string) {
		fmt.Fprintf(extra, "%s\t%s\t%d\t%d\t%d\t%d\tf\t0\t%s\t1\n", k, key, stream, out, out+60, size, folder)
	}
	row(kindRaw, "managed/acct-47/ke_folder/cov.mp4", 20, 120, "ke_folder")     // covered KE raw
	row(kindRaw, "managed/acct-47/recordings/1/ke2.mp4", 20, 124, "recordings") // covered raw, output absent
	row(kindRaw, "managed/acct-47/ke_folder/recent.mp4", 20, 125, "ke_folder")  // covered KE raw, recent write
	row(kindRaw, "managed/acct-47/ke_folder/page.mp4", 20, 126, "ke_folder")    // covered KE raw, page_link
	row(kindCollated, "joined/nightly-collation-v2/objects/kecol.mp4", 20, 122, "ke_folder")
	f, _ := os.OpenFile(files.identities, os.O_APPEND|os.O_WRONLY, 0)
	f.WriteString(extra.String())
	f.Close()
	p, _ := os.OpenFile(files.dbProtect, os.O_APPEND|os.O_WRONLY, 0)
	p.WriteString("page_link\tmanaged/acct-47/ke_folder/page.mp4\n")
	p.Close()
	dir := t.TempDir()
	files.best14Coverage = writeFile(t, dir, "coverage.tsv", strings.Join([]string{
		"managed/acct-47/ke_folder/cov.mp4\t120\tjoined/nightly-collation-v2/objects/out.mp4\t500",
		"managed/acct-47/ke_folder/alias.mp4\t107\tjoined/nightly-collation-v2/objects/out.mp4\t500",
		"managed/acct-47/recordings/1/ke2.mp4\t124\tjoined/nightly-collation-v2/objects/absent.mp4\t600",
		"managed/acct-47/ke_folder/recent.mp4\t125\tjoined/nightly-collation-v2/objects/out.mp4\t500",
		"managed/acct-47/ke_folder/page.mp4\t126\tjoined/nightly-collation-v2/objects/out.mp4\t500",
		"joined/nightly-collation-v2/objects/kecol.mp4\t122\tjoined/nightly-collation-v2/objects/out.mp4\t500",
	}, "\n")+"\n")
	adir := t.TempDir()
	files.keep, files.survivors, files.nasKeep20, files.best14Pins = admissionFiles(t, adir, map[string]int64{
		"managed/acct-47/ke_folder/cov.mp4": 120, "managed/acct-47/recordings/1/ke2.mp4": 124,
		"managed/acct-47/ke_folder/x.mp4": 106, "joined/nightly-collation-v2/objects/out.mp4": 500,
		"managed/acct-47/ke_folder/alias.mp4": 107, "managed/acct-47/ke_folder/recent.mp4": 125,
		"managed/acct-47/ke_folder/page.mp4": 126, "joined/nightly-collation-v2/objects/kecol.mp4": 122,
		"managed/acct-47/recordings/1/ke.mp4": 108,
	})
	files.candidateReceipts = filepath.Join(adir, "candidate-receipts.jsonl")
	files.allowedPrefixes = []string{"managed/", "joined/"}
	files.lockReadback = writeLock(t, adir, "lock.json", "managed/", "joined/")
	files.lockBucket = "stoarama"
	files.keepPrevious = files.keep[0]
	files.keepSources = "served"
	files.refuseKeys = []string{writeRefuse(t, adir, "refuse.tsv", "managed/acct-47/ke_folder/x.mp4")}
	files.refusePrevious = files.refuseKeys[0]
	return files, extra
}

func TestKeepEverythingProtectedEvenWithCoverage(t *testing.T) {
	files, _ := keFixture(t)
	dir := t.TempDir()
	snapshot := writeFile(t, dir, "snapshot.tsv", strings.Join([]string{
		"managed/acct-47/ke_folder/cov.mp4\t120\te\t" + strconv.FormatInt(w0, 10),
		"managed/acct-47/recordings/1/ke2.mp4\t124\te\t" + strconv.FormatInt(w0, 10),
		"managed/acct-47/ke_folder/x.mp4\t106\te\t" + strconv.FormatInt(w0, 10),
		"joined/nightly-collation-v2/objects/out.mp4\t500\te\t" + strconv.FormatInt(w0, 10),
	}, "\n")+"\n")
	out := filepath.Join(dir, "plan")
	args := append([]string{"--snapshot", snapshot, "--out", out, "--identities", files.identities, "--db-protect", files.dbProtect,
		"--closure", files.closure, "--controller-protect", files.controller, "--picks", files.picks,
		"--recent-from", files.recentFrom, "--best14-coverage", files.best14Coverage}, admissionArgs(files)...)
	if err := runPlan(args); err != nil {
		t.Fatal(err)
	}
	var sum summary
	raw, _ := os.ReadFile(filepath.Join(out, "summary.json"))
	if err := json.Unmarshal(raw, &sum); err != nil {
		t.Fatal(err)
	}
	if sum.Delete.Objects != 0 {
		t.Fatalf("no KE raw may enter a delete manifest: %+v", sum.Delete)
	}
	if got := sum.ByClass[protectKeepEverything]; got == nil || got.Objects != 3 {
		t.Fatalf("all KE keys stay protected, got %v", got)
	}
	rows, err := os.ReadFile(filepath.Join(out, "delete-manifest.jsonl"))
	if err != nil || len(rows) != 0 {
		t.Fatalf("manifest must be empty, got %q (%v)", rows, err)
	}

	r, err := files.load()
	if err != nil {
		t.Fatal(err)
	}
	r.Outputs = map[string]int64{"joined/nightly-collation-v2/objects/out.mp4": 500}
	for key, want := range map[string]class{
		"managed/acct-47/ke_folder/cov.mp4":             protectKeepEverything,
		"managed/acct-47/ke_folder/alias.mp4":           protectKeepEverything, // non-KE stream, KE folder
		"managed/acct-47/recordings/1/ke2.mp4":          protectKeepEverything, // output absent
		"joined/nightly-collation-v2/objects/kecol.mp4": protectKeepEverything, // collated KE
		"managed/acct-47/ke_folder/page.mp4":            protectLiveSite,       // page_link
		"managed/acct-47/recordings/1/ke.mp4":           protectKeepEverything, // no coverage row
	} {
		size := map[string]int64{"managed/acct-47/ke_folder/cov.mp4": 120, "managed/acct-47/ke_folder/alias.mp4": 107, "managed/acct-47/recordings/1/ke2.mp4": 124,
			"joined/nightly-collation-v2/objects/kecol.mp4": 122, "managed/acct-47/ke_folder/page.mp4": 126,
			"managed/acct-47/recordings/1/ke.mp4": 108}[key]
		if got, reason := r.decide(object{Key: key, Size: size, MTime: w0}); got != want {
			t.Errorf("%s: got %s (%s), want %s", key, got, reason, want)
		}
	}
	// Output present at a different size, then the raw size differs.
	r.Outputs["joined/nightly-collation-v2/objects/out.mp4"] = 499
	if got, _ := r.decide(object{Key: "managed/acct-47/ke_folder/cov.mp4", Size: 120, MTime: w0}); got != protectKeepEverything {
		t.Errorf("output size differs: got %s", got)
	}
	r.Outputs["joined/nightly-collation-v2/objects/out.mp4"] = 500
	if got, _ := r.decide(object{Key: "managed/acct-47/ke_folder/cov.mp4", Size: 121, MTime: w0}); got != protectKeepEverything {
		t.Errorf("raw size differs: got %s", got)
	}
	if got, _ := r.decide(object{Key: "managed/acct-47/ke_folder/recent.mp4", Size: 125, MTime: time.Now().Unix()}); got != protectKeepEverything {
		t.Errorf("recent write: got %s", got)
	}
}

// windowOnlyFixture adds a non-KE outside-window RAW key, the same key inside
// the window, and a KE raw key, each with the DB protects the test asks for.
func windowOnlyFixture(t *testing.T, protects string) (*rules, map[string]int64) {
	t.Helper()
	files, _ := fixture(t)
	out := w0 - 30*day
	extra := &strings.Builder{}
	row := func(key string, stream, start, end, size int64) {
		fmt.Fprintf(extra, "raw\t%s\t%d\t%d\t%d\t%d\tf\t0\ta_folder\t1\n", key, stream, start, end, size)
	}
	row("managed/acct-47/a_folder/oldpage.mp4", 10, out, out+60, 130)
	row("managed/acct-47/a_folder/inpage.mp4", 10, w0+day, w0+day+60, 131)
	row("managed/acct-47/ke_folder/kepage.mp4", 20, out, out+60, 132)
	f, _ := os.OpenFile(files.identities, os.O_APPEND|os.O_WRONLY, 0)
	f.WriteString(extra.String())
	f.Close()
	p, _ := os.OpenFile(files.dbProtect, os.O_APPEND|os.O_WRONLY, 0)
	p.WriteString(protects)
	p.Close()
	r, err := files.load()
	if err != nil {
		t.Fatal(err)
	}
	return r, map[string]int64{"oldpage": 130, "inpage": 131, "kepage": 132}
}

func TestWindowOnlyDBProtectsHoldOnlyInsideWindow(t *testing.T) {
	const (
		old  = "managed/acct-47/a_folder/oldpage.mp4"
		in   = "managed/acct-47/a_folder/inpage.mp4"
		keep = "managed/acct-47/ke_folder/kepage.mp4"
	)
	// Each window-only reason alone: the outside-window key deletes, the
	// in-window and Keep Everything keys stay protected.
	for _, tc := range []struct {
		reason string
		outter class
	}{
		{"page_link", deleteRawOutsideWindow},
		{"nas_incident", protectNASPipeline},
		{"nas_copy_pending", deleteRawOutsideWindow},
	} {
		r, sizes := windowOnlyFixture(t, fmt.Sprintf("%s\t%s\n%s\t%s\n%s\t%s\n", tc.reason, old, tc.reason, in, tc.reason, keep))
		if got, reason := r.decide(object{Key: old, Size: sizes["oldpage"], MTime: w0}); got != tc.outter {
			t.Errorf("%s outside window: got %s (%s), want %s", tc.reason, got, reason, tc.outter)
		}
		if got, reason := r.decide(object{Key: in, Size: sizes["inpage"], MTime: w0}); got.deletes() {
			t.Errorf("%s inside window: got %s (%s), want protected", tc.reason, got, reason)
		}
		if got, reason := r.decide(object{Key: keep, Size: sizes["kepage"], MTime: w0}); got.deletes() {
			t.Errorf("%s on Keep Everything: got %s (%s), want protected", tc.reason, got, reason)
		}
	}
	// A key carrying a reason that holds outside the window too stays protected.
	r, sizes := windowOnlyFixture(t, fmt.Sprintf("page_link\t%s\nstitch_input_hold\t%s\n", old, old))
	if got, reason := r.decide(object{Key: old, Size: sizes["oldpage"], MTime: w0}); got != protectNASPipeline {
		t.Errorf("page_link plus stitch_input_hold: got %s (%s), want %s", got, reason, protectNASPipeline)
	}
	r, sizes = windowOnlyFixture(t, fmt.Sprintf("stitch_input_hold\t%s\npage_link\t%s\n", old, old))
	if got, reason := r.decide(object{Key: old, Size: sizes["oldpage"], MTime: w0}); got != protectNASPipeline {
		t.Errorf("stitch_input_hold plus page_link: got %s (%s), want %s", got, reason, protectNASPipeline)
	}
	// A key with no catalog identity has no window to judge: page_link holds.
	files, _ := fixture(t)
	p, _ := os.OpenFile(files.dbProtect, os.O_APPEND|os.O_WRONLY, 0)
	p.WriteString("page_link\tapp/state.json\n")
	p.Close()
	plain, err := files.load()
	if err != nil {
		t.Fatal(err)
	}
	if got, reason := plain.decide(object{Key: "app/state.json", Size: 6, MTime: w0}); got != protectLiveSite {
		t.Errorf("no identity, page_link: got %s (%s), want %s", got, reason, protectLiveSite)
	}
}

func TestKeepEverythingProtectedWithoutCoverage(t *testing.T) {
	files, _ := keFixture(t)
	files.best14Coverage = ""
	r, err := files.load()
	if err != nil {
		t.Fatal(err)
	}
	r.Outputs = map[string]int64{"joined/nightly-collation-v2/objects/out.mp4": 500}
	if got, reason := r.decide(object{Key: "managed/acct-47/ke_folder/cov.mp4", Size: 120, MTime: w0}); got != protectKeepEverything || reason != "keep_everything_folder_in_key" {
		t.Fatalf("without coverage: got %s (%s)", got, reason)
	}
}

// TestLegacyKECoverageFlagIsRejected pins the pre-#678 refusals that still
// hold: the removed --ke-coverage input is not a flag, and its historical
// class is not a delete class.
func TestLegacyKECoverageFlagIsRejected(t *testing.T) {
	for _, cmd := range []string{"plan", "delete"} {
		fs := flag.NewFlagSet(cmd, flag.ContinueOnError)
		var files ruleFiles
		files.register(fs)
		if err := fs.Parse([]string{"--ke-coverage", "legacy.tsv"}); err == nil || !strings.Contains(err.Error(), "flag provided but not defined") {
			t.Fatalf("%s: legacy flag must be rejected, got %v", cmd, err)
		}
	}
	if class("delete_ke_raw_stitched").deletes() {
		t.Fatal("historical class must no longer be deletable")
	}
}

// TestDeleteKeepsKeepEverythingEvenWithACoveringOutput keeps the pre-#678 Keep
// Everything guarantee: a KE key is protect_keep_everything, enters no
// manifest, and a historical KE delete class re-decides to a protect class so
// delete skips it.
func TestDeleteKeepsKeepEverythingEvenWithACoveringOutput(t *testing.T) {
	a := newAdmissionFixture(t)
	// K names the KE key and a cover of it; the survivors row would admit it,
	// which is exactly what the KE rule must outrank.
	writeJSONL(t, a.files.keep[0],
		keepObject{Key: a.cover, Size: 400, SHA256: shaOf(a.cover), ETag: coverETag, Source: "ke-cover",
			Covers: []coverRef{{Key: a.cand, Size: 100, SHA256: shaOf(a.cand)}}},
		keepObject{Key: a.ke, Size: 106, SHA256: shaOf(a.ke), ETag: keETag, Source: "ke-serve"},
		keepObject{Key: a.cand, Size: 100, SHA256: shaOf(a.cand), ETag: "cand-etag", Source: "served"})
	writeJSONL(t, a.files.survivors,
		survivorRow{Key: a.cand, SHA256: shaOf(a.cand), Survivor: survivorRef{Store: "r2", Key: a.cover, Size: 400, SHA256: shaOf(a.cover), Kind: "cover"}},
		survivorRow{Key: a.ke, SHA256: shaOf(a.ke), Survivor: survivorRef{Store: "r2", Key: a.cover, Size: 400, SHA256: shaOf(a.cover), Kind: "cover"}})
	fresh, summaryPath, manifest, sum := a.plan(t, map[string]int64{a.cand: 100, a.cover: 400, a.ke: 106})
	if sum.ByClass[protectKeepEverything] == nil {
		t.Fatalf("the KE key must be classified protect_keep_everything: %+v", sum.ByClass)
	}
	reviewed, _ := os.ReadFile(manifest)
	if strings.Contains(string(reviewed), a.ke) {
		t.Fatalf("the KE key must not be in the manifest: %s", reviewed)
	}
	fake := newFakeStore("stoarama", map[string]fakeObject{a.cover: {400, coverETag}, a.cand: {100, "e"}, a.ke: {106, keETag}})
	if _, err := a.deleteAgainst(t, fake, fresh, summaryPath, manifest); err != nil {
		t.Fatalf("delete: %v", err)
	}
	if !fake.keeps(a.ke) {
		t.Fatal("Keep Everything must never be deleted")
	}

	// A historical KE manifest row is not a delete class any more: the run
	// refuses it as a changed/foreign reviewed plan and touches nothing.
	historic := manifestRow{Key: a.ke, Size: 106, ETag: "e", MTime: w0, Class: class("delete_ke_raw_stitched"),
		Reason: "covered_by:joined/nightly-collation-v2"}
	dir := t.TempDir()
	histManifest := filepath.Join(dir, "manifest.jsonl")
	writeJSONL(t, histManifest, historic)
	raw, _ := os.ReadFile(summaryPath)
	var tampered summary
	if err := json.Unmarshal(raw, &tampered); err != nil {
		t.Fatal(err)
	}
	tampered.ManifestSHA256 = mustSHA(t, histManifest)
	body, _ := json.Marshal(tampered)
	histSummary := writeFile(t, dir, "summary.json", string(body))
	fake = newFakeStore("stoarama", map[string]fakeObject{a.ke: {106, keETag}})
	ledger, err := a.deleteAgainst(t, fake, fresh, histSummary, histManifest)
	if err != nil {
		t.Fatalf("a historical row must skip, not abort: %v", err)
	}
	if fake.deleteCount() != 0 || !fake.keeps(a.ke) {
		t.Fatalf("a historical KE class sent %d DeleteObjects", fake.deleteCount())
	}
	_, rows := ledgerRows(t, ledger)
	if len(rows) != 1 || rows[0].Outcome != outcomeSkippedProtected {
		t.Fatalf("want one skipped_protected row, got %+v", rows)
	}
}

// A derived identity (no direct catalog row) never lifts a window-only hold.
func TestWindowOnlyHoldStaysForDerivedOnlyKey(t *testing.T) {
	const page = "joined/goodplus-gen1/page-only.mp4"
	r, _ := windowOnlyFixture(t, "page_link\t"+page+"\n")
	out := w0 - 30*day
	r.Identities[page] = []identity{{Kind: kindCollated, Stream: 10, Start: out, End: out + 60, Size: 140, Derived: true}}
	if got, reason := r.decide(object{Key: page, Size: 140, MTime: w0}); got.deletes() {
		t.Fatalf("derived-only page key outside window: got %s (%s), want protected", got, reason)
	}
	r.Identities[page][0].Derived = false
	if got, _ := r.decide(object{Key: page, Size: 140, MTime: w0}); got != deleteCollatedOutsideWindow {
		t.Fatalf("catalogued page key outside window: got %s, want %s", got, deleteCollatedOutsideWindow)
	}
}

// best14Fixture extends the shared fixture with non-KE stream 10 raws inside
// the 20-day window whose bytes are in a served stitched output, each with the
// protection the test checks, plus the --best14-coverage TSV naming them.
func best14Fixture(t *testing.T) (ruleFiles, map[string]int64) {
	t.Helper()
	files, _ := fixture(t)
	sizes := map[string]int64{"cov": 140, "page": 141, "closure": 142, "hold": 143, "recent": 144, "absent": 145, "derived": 146,
		"ke": 147, "out": 148}
	key := func(n string) string {
		if n == "ke" {
			return "managed/acct-47/ke_folder/b14/ke.mp4"
		}
		return "managed/acct-47/a_folder/b14/" + n + ".mp4"
	}
	extra := &strings.Builder{}
	for _, n := range []string{"cov", "page", "closure", "hold", "recent", "absent", "out"} {
		fmt.Fprintf(extra, "raw\t%s\t10\t%d\t%d\t%d\tf\t0\ta_folder\t1\n", key(n), w0+day, w0+day+60, sizes[n])
	}
	fmt.Fprintf(extra, "raw\t%s\t20\t%d\t%d\t%d\tf\t0\tke_folder\t1\n", key("ke"), w0+day, w0+day+60, sizes["ke"])
	f, _ := os.OpenFile(files.identities, os.O_APPEND|os.O_WRONLY, 0)
	f.WriteString(extra.String())
	f.Close()
	dir := t.TempDir()
	files.derived = writeFile(t, dir, "derived.tsv", fmt.Sprintf("raw\t%s\t10\t%d\t%d\t%d\tf\t0\ta_folder\t1\n", key("derived"), w0+day, w0+day+60, sizes["derived"]))
	p, _ := os.OpenFile(files.dbProtect, os.O_APPEND|os.O_WRONLY, 0)
	p.WriteString("page_link\t" + key("page") + "\nstitch_input_hold\t" + key("hold") + "\n")
	p.Close()
	c, _ := os.OpenFile(files.closure, os.O_APPEND|os.O_WRONLY, 0)
	c.WriteString("window_output_input\t" + key("closure") + "\n")
	c.Close()
	rows := &strings.Builder{}
	for _, n := range []string{"cov", "page", "closure", "hold", "recent", "derived", "ke"} {
		fmt.Fprintf(rows, "%s\t%d\tjoined/recovery-best14-20261125/objects/served.mp4\t900\n", key(n), sizes[n])
	}
	fmt.Fprintf(rows, "%s\t%d\tjoined/recovery-best14-20261125/objects/gone.mp4\t901\n", key("absent"), sizes["absent"])
	files.best14Coverage = writeFile(t, dir, "best14.tsv", rows.String())
	out := map[string]int64{}
	for n, s := range sizes {
		out[key(n)] = s
	}
	adir := t.TempDir()
	files.keep, files.survivors, files.nasKeep20, files.best14Pins = admissionFiles(t, adir, out)
	files.candidateReceipts = filepath.Join(adir, "candidate-receipts.jsonl")
	files.allowedPrefixes = []string{"managed/", "joined/"}
	files.lockReadback = writeLock(t, adir, "lock.json", "managed/", "joined/")
	files.lockBucket = "stoarama"
	files.keepPrevious = files.keep[0]
	files.keepSources = "served"
	files.refuseKeys = []string{writeRefuse(t, adir, "refuse.tsv", "managed/acct-47/ke_folder/b14/ke.mp4")}
	files.refusePrevious = files.refuseKeys[0]
	return files, out
}

func TestBest14CoverageDecide(t *testing.T) {
	files, sizes := best14Fixture(t)
	r, err := files.load()
	if err != nil {
		t.Fatal(err)
	}
	r.Outputs = map[string]int64{"joined/recovery-best14-20261125/objects/served.mp4": 900}
	key := func(n string) string {
		if n == "ke" {
			return "managed/acct-47/ke_folder/b14/ke.mp4"
		}
		return "managed/acct-47/a_folder/b14/" + n + ".mp4"
	}
	for n, want := range map[string]class{
		"cov":     deleteBest14RawStitched, // inside its window, covered: the window keeps the NAS copy only
		"page":    protectLiveSite,         // still page-linked: the swap has not released it
		"closure": deleteBest14RawStitched, // a source of a window output: what coverage proves, not a hold
		"hold":    protectWindowNotOnNAS,   // any key protection wins
		"absent":  protectWindowNotOnNAS,   // its output is not in the listing
		"derived": protectWindowNotOnNAS,   // no direct catalog identity
		"ke":      protectKeepEverything,   // Keep Everything is always protected
		"out":     protectWindowNotOnNAS,   // no coverage row
	} {
		got, reason := r.decide(object{Key: key(n), Size: sizes[key(n)], MTime: w0})
		if got != want {
			t.Errorf("%s: got %s (%s), want %s", n, got, reason, want)
		}
		if want == deleteBest14RawStitched && reason != "covered_by:joined/recovery-best14-20261125" {
			t.Errorf("%s: reason %s", n, reason)
		}
	}
	if got, _ := r.decide(object{Key: key("recent"), Size: sizes[key("recent")], MTime: time.Now().Unix()}); got.deletes() {
		t.Errorf("recent write: got %s", got)
	}
	if got, _ := r.decide(object{Key: key("cov"), Size: sizes[key("cov")] + 1, MTime: w0}); got.deletes() {
		t.Errorf("raw size differs from its row: got %s", got)
	}
	r.Outputs["joined/recovery-best14-20261125/objects/served.mp4"] = 899
	if got, _ := r.decide(object{Key: key("cov"), Size: sizes[key("cov")], MTime: w0}); got.deletes() {
		t.Errorf("output size differs: got %s", got)
	}
	r.Outputs["joined/recovery-best14-20261125/objects/served.mp4"] = 900
	delete(r.Windows, 10)
	if got, _ := r.decide(object{Key: key("cov"), Size: sizes[key("cov")], MTime: w0}); got.deletes() {
		t.Errorf("stream without a window: got %s", got)
	}
}

func TestBest14CoverageOffLeavesWindowAlone(t *testing.T) {
	files, sizes := best14Fixture(t)
	files.best14Coverage = ""
	r, err := files.load()
	if err != nil {
		t.Fatal(err)
	}
	k := "managed/acct-47/a_folder/b14/cov.mp4"
	if got, reason := r.decide(object{Key: k, Size: sizes[k], MTime: w0}); got != protectWindowNotOnNAS {
		t.Fatalf("without --best14-coverage: got %s (%s)", got, reason)
	}
}

func TestBest14CoverageRefusesBadRows(t *testing.T) {
	files, _ := best14Fixture(t)
	dir := t.TempDir()
	for name, body := range map[string]string{
		"malformed":     "a\t1\tb\n",
		"zero raw size": "a\t0\tb\t2\n",
		"zero output":   "a\t1\tb\t0\n",
		"empty raw":     "\t1\tb\t2\n",
		"empty output":  "a\t1\t\t2\n",
		"duplicate":     "a\t1\tb\t2\na\t1\tb\t2\n",
		"output as raw": "a\t1\tb\t2\nb\t1\tc\t2\n",
		"manifest out":  "a\t1\tjoined/nightly-collation-v2/manifests/m.json\t2\n",
	} {
		bad := files
		bad.best14Coverage = writeFile(t, dir, strings.ReplaceAll(name, " ", "_")+".tsv", body)
		if _, err := bad.load(); err == nil {
			t.Errorf("%s: must refuse", name)
		}
	}
}

func TestBest14CoveragePlanThenDeleteRechecksOutput(t *testing.T) {
	files, sizes := best14Fixture(t)
	dir := t.TempDir()
	k := "managed/acct-47/a_folder/b14/cov.mp4"
	snapshot := writeFile(t, dir, "snapshot.tsv", fmt.Sprintf("%s\t%d\te\t%d\njoined/recovery-best14-20261125/objects/served.mp4\t900\te\t%d\n",
		k, sizes[k], w0, w0))
	out := filepath.Join(dir, "plan")
	if err := runPlan(append([]string{"--snapshot", snapshot, "--out", out, "--identities", files.identities, "--derived-identities", files.derived,
		"--db-protect", files.dbProtect, "--closure", files.closure, "--controller-protect", files.controller, "--picks", files.picks,
		"--recent-from", files.recentFrom, "--best14-coverage", files.best14Coverage}, admissionArgs(files)...)); err != nil {
		t.Fatal(err)
	}
	var sum summary
	raw, _ := os.ReadFile(filepath.Join(out, "summary.json"))
	if err := json.Unmarshal(raw, &sum); err != nil {
		t.Fatal(err)
	}
	if sum.Inputs["best14_coverage"] == "" || sum.ByClass[deleteBest14RawStitched] == nil || sum.ByClass[deleteBest14RawStitched].Objects != 1 {
		t.Fatalf("plan must pin the coverage digest and delete the one covered raw: %+v", sum)
	}
	manifest := filepath.Join(out, "delete-manifest.jsonl")
	r, err := files.load()
	if err != nil {
		t.Fatal(err)
	}
	// The fresh listing still has the raw but no longer its output: the key is skipped, never deleted.
	fresh := writeFile(t, dir, "fresh.tsv", fmt.Sprintf("%s\t%d\te\t%d\n", k, sizes[k], w0))
	in := newInputSet()
	freshFile, err := in.file(fresh)
	if err != nil {
		t.Fatal(err)
	}
	manFile, err := in.file(manifest)
	if err != nil {
		t.Fatal(err)
	}
	if r.Fresh, err = loadFresh(freshFile, manFile); err != nil {
		t.Fatal(err)
	}
	if r.Outputs, err = scanOutputSizes(freshFile, r.OutputKeys); err != nil {
		t.Fatal(err)
	}
	adm, err := loadAdmission(in, files)
	if err != nil {
		t.Fatal(err)
	}
	fake := newFakeStore("stoarama", map[string]fakeObject{k: {size: sizes[k], etag: "e"}})
	ledger := filepath.Join(dir, "ledger.jsonl")
	run := runHeader{Type: "run", Inputs: map[string]string{}}
	if err := deleteManifest(context.Background(), fake, r, adm, run, manFile, ledger, 0); err != nil {
		t.Fatal(err)
	}
	body, _ := os.ReadFile(ledger)
	if !strings.Contains(string(body), `"outcome":"skipped_protected"`) || strings.Contains(string(body), `"outcome":"deleted"`) {
		t.Fatalf("output gone from the fresh listing must skip: %s", body)
	}
	if fake.deletes != 0 {
		t.Fatalf("a skipped key must send no DeleteObjects, got %d", fake.deletes)
	}
}

// A key the live GSS generation serves is protect_live_site even outside its
// window, where a page_link row alone does not hold.
func TestServedKeysHoldEverywhere(t *testing.T) {
	const old = "managed/acct-47/a_folder/oldpage.mp4"
	files, _ := fixture(t)
	out := w0 - 30*day
	f, _ := os.OpenFile(files.identities, os.O_APPEND|os.O_WRONLY, 0)
	fmt.Fprintf(f, "raw\t%s\t10\t%d\t%d\t130\tf\t0\ta_folder\t1\n", old, out, out+60)
	f.Close()
	p, _ := os.OpenFile(files.dbProtect, os.O_APPEND|os.O_WRONLY, 0)
	p.WriteString("page_link\t" + old + "\n")
	p.Close()
	r, err := files.load()
	if err != nil {
		t.Fatal(err)
	}
	if got, _ := r.decide(object{Key: old, Size: 130, MTime: w0}); got != deleteRawOutsideWindow {
		t.Fatalf("page_link alone outside the window: got %s", got)
	}
	files.served = writeFile(t, t.TempDir(), "served.txt", old+"\njoined/nightly-collation-v2/objects/old.mp4\n")
	if r, err = files.load(); err != nil {
		t.Fatal(err)
	}
	for key, size := range map[string]int64{old: 130, "joined/nightly-collation-v2/objects/old.mp4": 200} {
		if got, reason := r.decide(object{Key: key, Size: size, MTime: w0}); got != protectLiveSite || reason != "served:gss_generation" {
			t.Errorf("%s served: got %s (%s)", key, got, reason)
		}
	}
	if d, _ := files.digests(newInputSet()); d["served"] == "" {
		t.Error("the served list must be a pinned rule input")
	}
	files.served = writeFile(t, t.TempDir(), "bad.txt", " lead\n")
	if _, err := files.load(); err == nil {
		t.Error("a padded served key must refuse")
	}
}
