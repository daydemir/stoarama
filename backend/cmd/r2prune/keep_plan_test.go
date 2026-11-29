package main

import (
	"encoding/json"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"testing"
	"time"
)

// planOne plans one listing holding only the candidate and its cover and reads
// back the candidate's classified row.
func planOne(t *testing.T, a *admissionFixture, size int64) (class, string, summary) {
	t.Helper()
	dir := t.TempDir()
	listing := writeFile(t, dir, "snapshot.tsv", strings.Join([]string{
		strings.Join([]string{a.cand, strconv.FormatInt(size, 10), "e", strconv.FormatInt(w0, 10)}, "\t"),
		strings.Join([]string{a.cover, strconv.FormatInt(a.sizes[a.cover], 10), "e", strconv.FormatInt(w0, 10)}, "\t"),
	}, "\n")+"\n")
	out := filepath.Join(dir, "plan")
	if err := runPlan(append([]string{"--snapshot", listing, "--out", out}, a.ruleFlags()...)); err != nil {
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
		if c[0] == a.cand {
			got, reason = class(c[2]), c[3]
		}
		return nil
	})
	return got, reason, sum
}

// TestPlanAdmissionProtectsUnprovenSurvivors covers each admission refusal:
// the row becomes the stated protect class and never enters the manifest.
func TestPlanAdmissionProtectsUnprovenSurvivors(t *testing.T) {
	cases := map[string]struct {
		mutate func(t *testing.T, a *admissionFixture)
		want   class
		reason string
	}{
		"no survivor row": {
			mutate: func(t *testing.T, a *admissionFixture) { writeJSONL(t, a.files.survivors) },
			want:   protectNoSurvivor, reason: "no_survivor",
		},
		"candidate sha missing": {
			mutate: func(t *testing.T, a *admissionFixture) {
				writeJSONL(t, a.files.survivors, map[string]any{"key": a.cand, "survivor": map[string]any{
					"store": "r2", "key": a.cover, "size": 400, "sha256": shaOf(a.cover), "kind": "cover"}})
			},
			want: protectNoSurvivor, reason: "no_survivor",
		},
		"r2 survivor not in keep list": {
			mutate: func(t *testing.T, a *admissionFixture) {
				a.setKeep(t, keepObject{Key: a.ke, Size: 106, SHA256: shaOf(a.ke), ETag: keETag, Source: "ke-serve"})
			},
			want: protectSurvivorUnprotected, reason: "survivor_unprotected",
		},
		"r2 survivor is the candidate": {
			mutate: func(t *testing.T, a *admissionFixture) {
				writeJSONL(t, a.files.survivors, survivorRow{Key: a.cand, SHA256: shaOf(a.cand),
					Survivor: survivorRef{Store: "r2", Key: a.cand, Size: 100, SHA256: shaOf(a.cand), Kind: "same"}})
			},
			want: protectSurvivorUnprotected, reason: "survivor_unprotected",
		},
		"r2 survivor keep etag empty": {
			mutate: func(t *testing.T, a *admissionFixture) {
				writeJSONL(t, a.files.survivors, survivorRow{Key: a.cand, SHA256: shaOf(a.cand),
					Survivor: survivorRef{Store: "r2", Key: a.cover, Size: 400, SHA256: shaOf(a.cover), Kind: "cover"}})
				a.setKeep(t,
					keepObject{Key: a.cover, Size: 400, SHA256: shaOf(a.cover), Source: "ke-cover",
						Covers: []coverRef{{Key: a.cand, Size: 100, SHA256: shaOf(a.cand)}}},
					keepObject{Key: a.ke, Size: 106, SHA256: shaOf(a.ke), ETag: keETag})
			},
			want: protectSurvivorUnprotected, reason: "survivor_unprotected",
		},
		"nas survivor unverified": {
			mutate: func(t *testing.T, a *admissionFixture) {
				writeJSONL(t, a.files.survivors, survivorRow{Key: a.cand, SHA256: shaOf(a.cand),
					Survivor: survivorRef{Store: "nas", RelativePath: "nas/old.mp4", Size: 100, SHA256: shaOf(a.cand), Kind: "same"}})
			},
			want: protectSurvivorUnverified, reason: "survivor_unverified",
		},
		"nas survivor sha mismatch": {
			mutate: func(t *testing.T, a *admissionFixture) {
				writeJSONL(t, a.files.survivors, survivorRow{Key: a.cand, SHA256: shaOf(a.cand),
					Survivor: survivorRef{Store: "nas", RelativePath: "nas/old.mp4", Size: 100, SHA256: shaOf(a.cand), Kind: "same"}})
				writeJSONL(t, a.files.nasKeep20, map[string]any{"relative_path": "nas/old.mp4", "size": 100,
					"sha256": shaOf("other"), "verified_at": time.Now().UTC().Format(time.RFC3339)})
			},
			want: protectSurvivorUnverified, reason: "survivor_unverified",
		},
		"same kind with a different sha": {
			mutate: func(t *testing.T, a *admissionFixture) {
				// The survivor itself is properly kept; only its bytes differ
				// from the candidate's.
				other := "joined/recovery/objects/other.mp4"
				a.setKeep(t, keepObject{Key: other, Size: 100, SHA256: shaOf(other), ETag: "other-etag", Source: "served"},
					keepObject{Key: a.ke, Size: 106, SHA256: shaOf(a.ke), ETag: keETag})
				writeJSONL(t, a.files.survivors, survivorRow{Key: a.cand, SHA256: shaOf(a.cand),
					Survivor: survivorRef{Store: "r2", Key: other, Size: 100, SHA256: shaOf(other), Kind: "same"}})
			},
			want: protectSurvivorMismatch, reason: "survivor_mismatch",
		},
		"same kind with a different size": {
			mutate: func(t *testing.T, a *admissionFixture) {
				// Bytes match, but the copy is 99 bytes and the candidate 100.
				other := "joined/recovery/objects/short.mp4"
				a.setKeep(t, keepObject{Key: other, Size: 99, SHA256: shaOf(a.cand), ETag: "short-etag", Source: "served"},
					keepObject{Key: a.ke, Size: 106, SHA256: shaOf(a.ke), ETag: keETag})
				writeJSONL(t, a.files.survivors, survivorRow{Key: a.cand, SHA256: shaOf(a.cand),
					Survivor: survivorRef{Store: "r2", Key: other, Size: 99, SHA256: shaOf(a.cand), Kind: "same"}})
			},
			want: protectSurvivorMismatch, reason: "survivor_mismatch",
		},
		"cover not listed in K covers": {
			mutate: func(t *testing.T, a *admissionFixture) {
				a.setKeep(t,
					keepObject{Key: a.cover, Size: 400, SHA256: shaOf(a.cover), ETag: coverETag, Source: "ke-cover"},
					keepObject{Key: a.ke, Size: 106, SHA256: shaOf(a.ke), ETag: keETag})
			},
			want: protectCoverUnbound, reason: "cover_unbound",
		},
		"cover bound to different bytes": {
			mutate: func(t *testing.T, a *admissionFixture) {
				a.setKeep(t,
					keepObject{Key: a.cover, Size: 400, SHA256: shaOf(a.cover), ETag: coverETag, Source: "ke-cover",
						Covers: []coverRef{{Key: a.cand, Size: 100, SHA256: shaOf("other bytes")}}},
					keepObject{Key: a.ke, Size: 106, SHA256: shaOf(a.ke), ETag: keETag})
			},
			want: protectCoverUnbound, reason: "cover_unbound",
		},
		"nas survivor with cover kind": {
			mutate: func(t *testing.T, a *admissionFixture) {
				writeJSONL(t, a.files.survivors, survivorRow{Key: a.cand, SHA256: shaOf(a.cand),
					Survivor: survivorRef{Store: "nas", RelativePath: "nas/old.mp4", Size: 100, SHA256: shaOf(a.cand), Kind: "cover"}})
				writeJSONL(t, a.files.nasKeep20, map[string]any{"relative_path": "nas/old.mp4", "size": 100,
					"sha256": shaOf(a.cand), "verified_at": time.Now().UTC().Format(time.RFC3339)})
			},
			want: protectCoverUnbound, reason: "cover_unbound",
		},
		"unknown survivor store": {
			mutate: func(t *testing.T, a *admissionFixture) {
				writeJSONL(t, a.files.survivors, survivorRow{Key: a.cand, SHA256: shaOf(a.cand),
					Survivor: survivorRef{Store: "glacier", Key: a.cover, Size: 400, SHA256: shaOf(a.cover), Kind: "same"}})
			},
			want: protectSurvivorUnknown, reason: "survivor_unknown",
		},
		"unknown survivor kind": {
			mutate: func(t *testing.T, a *admissionFixture) {
				writeJSONL(t, a.files.survivors, survivorRow{Key: a.cand, SHA256: shaOf(a.cand),
					Survivor: survivorRef{Store: "r2", Key: a.cover, Size: 400, SHA256: shaOf(a.cover), Kind: "reencode"}})
			},
			want: protectSurvivorUnknown, reason: "survivor_unknown",
		},
	}
	for name, tc := range cases {
		t.Run(name, func(t *testing.T) {
			a := newAdmissionFixture(t)
			tc.mutate(t, a)
			got, reason, sum := planOne(t, a, 100)
			if got != tc.want || reason != tc.reason {
				t.Fatalf("got %s (%s), want %s (%s)", got, reason, tc.want, tc.reason)
			}
			if sum.Delete.Objects != 0 {
				t.Fatalf("a refused admission must not delete: %+v", sum.Delete)
			}
			if sum.ByClass[tc.want] == nil {
				t.Fatalf("summary must count %s: %+v", tc.want, sum.ByClass)
			}
		})
	}
}

// TestPlanAdmissionKeepsKeyInKeepList covers a K key that the rules alone
// would delete: the keep list wins and it never reaches the manifest.
func TestPlanAdmissionKeepsKeyInKeepList(t *testing.T) {
	a := newAdmissionFixture(t)
	// A survivor proof that would otherwise admit the candidate, plus K naming
	// the candidate itself.
	writeJSONL(t, a.files.survivors, survivorRow{Key: a.cand, SHA256: shaOf(a.cand),
		Survivor: survivorRef{Store: "r2", Key: a.cover, Size: 400, SHA256: shaOf(a.cover), Kind: "cover"}})
	a.setKeep(t,
		keepObject{Key: a.cand, Size: 100, SHA256: shaOf(a.cand), ETag: "cand-etag", Source: "served"},
		keepObject{Key: a.cover, Size: 400, SHA256: shaOf(a.cover), ETag: coverETag, Source: "ke-cover",
			Covers: []coverRef{{Key: a.cand, Size: 100, SHA256: shaOf(a.cand)}}},
		keepObject{Key: a.ke, Size: 106, SHA256: shaOf(a.ke), ETag: keETag})
	got, reason, sum := planOne(t, a, 100)
	if got != protectKeepList || reason != "keep_list" {
		t.Fatalf("got %s (%s), want keep_list", got, reason)
	}
	if sum.Delete.Objects != 0 {
		t.Fatalf("a keep-list key must not be deleted: %+v", sum.Delete)
	}
}

// TestKeepListRefusesBadRows refuses a duplicate key at different bytes and a
// malformed sha256, rather than admitting either row.
func TestKeepListRefusesBadRows(t *testing.T) {
	for name, body := range map[string]string{
		"duplicate different bytes": `{"key":"a","size":1,"sha256":"` + shaOf("a") + `","etag":"e","source":"served"}` + "\n" +
			`{"key":"a","size":2,"sha256":"` + shaOf("a") + `","etag":"e","source":"served"}` + "\n",
		"bad sha256":     `{"key":"a","size":1,"sha256":"deadbeef","etag":"e","source":"served"}` + "\n",
		"short sha256":   `{"key":"a","size":1,"sha256":"` + shaOf("a")[:32] + `","etag":"e","source":"served"}` + "\n",
		"non-hex sha256": `{"key":"a","size":1,"sha256":"` + strings.Repeat("z", 64) + `","etag":"e","source":"served"}` + "\n",
		"empty key":      `{"key":"","size":1,"sha256":"` + shaOf("a") + `","etag":"e","source":"served"}` + "\n",
		"zero size":      `{"key":"a","size":0,"sha256":"` + shaOf("a") + `","etag":"e","source":"served"}` + "\n",
		"bad cover sha":  `{"key":"a","size":1,"sha256":"` + shaOf("a") + `","etag":"e","source":"served","covers":[{"key":"b","size":1,"sha256":"x"}]}` + "\n",
	} {
		t.Run(name, func(t *testing.T) {
			a := newAdmissionFixture(t)
			a.files.keep = []string{writeFile(t, t.TempDir(), "keep.jsonl", body)}
			a.files.keepPrevious = a.files.keep[0]
			if _, err := loadAdmission(newInputSet(), a.files); err == nil {
				t.Fatal("a bad keep row must refuse")
			}
		})
	}
	// The same key twice with identical bytes is one row, not an error.
	a := newAdmissionFixture(t)
	row := `{"key":"a","size":1,"sha256":"` + shaOf("a") + `","etag":"e","source":"served"}` + "\n"
	a.files.keep = []string{writeFile(t, t.TempDir(), "keep.jsonl", row+row)}
	a.files.keepPrevious = a.files.keep[0]
	a.files.keepSources = "served"
	adm, err := loadAdmission(newInputSet(), a.files)
	if err != nil {
		t.Fatalf("an identical duplicate must load: %v", err)
	}
	if len(adm.keep) != 1 {
		t.Fatalf("want one keep row, got %d", len(adm.keep))
	}
}

// TestAdmissionRequiresEveryInput refuses to plan without the keep list, the
// survivors file, the NAS receipts or the pins.
func TestAdmissionRequiresEveryInput(t *testing.T) {
	for name, mutate := range map[string]func(*ruleFiles){
		"no keep":      func(f *ruleFiles) { f.keep = nil },
		"no survivors": func(f *ruleFiles) { f.survivors = "" },
		"no nas":       func(f *ruleFiles) { f.nasKeep20 = "" },
		"no pins":      func(f *ruleFiles) { f.best14Pins = "" },
	} {
		t.Run(name, func(t *testing.T) {
			a := newAdmissionFixture(t)
			mutate(&a.files)
			dir := t.TempDir()
			listing := writeFile(t, dir, "snapshot.tsv", a.cand+"\t100\te\t"+strconv.FormatInt(w0, 10)+"\n")
			args := append([]string{"--snapshot", listing, "--out", filepath.Join(dir, "plan")}, a.ruleFlags()...)
			if err := runPlan(args); err == nil {
				t.Fatal("plan must refuse without every admission input")
			}
			if _, err := os.Stat(filepath.Join(dir, "plan")); !os.IsNotExist(err) {
				t.Fatalf("a refused plan wrote an output directory: %v", err)
			}
		})
	}
}

// TestKeepIsRepeatableAndEachFilePinned proves --keep splits K across files and
// each file is its own pinned input, so changing the second one refuses.
func TestKeepIsRepeatableAndEachFilePinned(t *testing.T) {
	a := newAdmissionFixture(t)
	dir := t.TempDir()
	first := writeFile(t, dir, "keep-1.jsonl", `{"key":"`+a.cover+`","size":400,"sha256":"`+shaOf(a.cover)+`","etag":"`+coverETag+`","source":"ke-cover","covers":[{"key":"`+a.cand+`","size":100,"sha256":"`+shaOf(a.cand)+`"}]}`+"\n")
	second := writeFile(t, dir, "keep-2.jsonl", `{"key":"`+a.ke+`","size":106,"sha256":"`+shaOf(a.ke)+`","etag":"`+keETag+`","source":"ke-serve"}`+"\n")
	a.files.keep = []string{first, second}
	digests, err := a.files.digests(newInputSet())
	if err != nil {
		t.Fatal(err)
	}
	if digests["keep_1"] == "" || digests["keep_2"] == "" || digests["keep_1"] == digests["keep_2"] {
		t.Fatalf("each keep file must be pinned separately: %v", digests)
	}
	fresh, summaryPath, manifest, sum := a.plan(t, map[string]int64{a.cand: 100, a.cover: 400, a.ke: 106})
	if sum.Delete.Objects != 1 {
		t.Fatalf("want the one admitted candidate, got %+v", sum.Delete)
	}
	if sum.Inputs["keep_1"] == "" || sum.Inputs["keep_2"] == "" {
		t.Fatalf("summary must pin both keep files: %+v", sum.Inputs)
	}
	// Changing only the second file refuses the run before any wire call.
	if err := os.WriteFile(second, append([]byte{}, '\n'), 0o600); err != nil {
		t.Fatal(err)
	}
	fake := newFakeStore("stoarama", map[string]fakeObject{a.cover: {400, coverETag}, a.cand: {100, "e"}})
	if _, err := a.deleteAgainst(t, fake, fresh, summaryPath, manifest); err == nil {
		t.Fatal("a changed second keep file must refuse")
	}
	if fake.deleteCount() != 0 || len(fake.heads) != 0 {
		t.Fatalf("a refused run sent %d deletes and %d HEADs", fake.deleteCount(), len(fake.heads))
	}
}
