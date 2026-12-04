package main

import (
	"bytes"
	"compress/gzip"
	"context"
	"crypto/md5"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"sort"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"
)

// keV3RegistryFake serves the R2 delivery registry (current.json and generations/*.json, gzip JSON) over path-style
// S3: GET, HEAD and ListObjectsV2 under the registry prefix.
type keV3RegistryFake struct {
	mu      sync.Mutex
	objects map[string]keV3RegistryObject
}

type keV3RegistryObject struct {
	body     []byte
	etag     string
	modified time.Time
}

func newKEV3RegistryFake() *keV3RegistryFake {
	return &keV3RegistryFake{objects: map[string]keV3RegistryObject{}}
}

func keV3RegistryBlob(t *testing.T, gen, parent string, keys ...string) []byte {
	t.Helper()
	files := map[string]map[string]string{}
	for i, k := range keys {
		files[strconv.Itoa(i)] = map[string]string{"key": k}
	}
	raw, _ := json.Marshal(map[string]any{"generation": gen, "parent_generation": parent, "files": files,
		"assets": map[string]map[string]string{"/public/metadata.json": {"key": "assets/" + gen + "/metadata.json"}}})
	var z bytes.Buffer
	w := gzip.NewWriter(&z)
	w.Write(raw)
	w.Close()
	return z.Bytes()
}

func (f *keV3RegistryFake) put(key string, body []byte, modified time.Time) {
	f.mu.Lock()
	defer f.mu.Unlock()
	sum := md5.Sum(body)
	f.objects[key] = keV3RegistryObject{body: body, etag: hex.EncodeToString(sum[:]), modified: modified}
}

// generation publishes generations/<gen>.json, created at day d of a fixed month.
func (f *keV3RegistryFake) generation(t *testing.T, gen, parent string, d int, keys ...string) {
	f.put(keV3RegistryKey(gen), keV3RegistryBlob(t, gen, parent, keys...), time.Date(2026, 11, d, 12, 0, 0, 0, time.UTC))
}

// current points current.json at gen, as the publisher's swap does.
func (f *keV3RegistryFake) current(t *testing.T, gen, parent string, keys ...string) {
	f.put(keV3RegistryPrefix+"/current.json", keV3RegistryBlob(t, gen, parent, keys...), time.Date(2026, 12, 1, 0, 0, 0, 0, time.UTC))
}

// serve answers a request under the registry prefix and reports whether it did.
func (f *keV3RegistryFake) serve(w http.ResponseWriter, r *http.Request) bool {
	f.mu.Lock()
	defer f.mu.Unlock()
	if r.Method == http.MethodGet && r.URL.Query().Get("list-type") == "2" {
		prefix := r.URL.Query().Get("prefix")
		if !strings.HasPrefix(prefix, keV3RegistryPrefix) {
			return false
		}
		keys := make([]string, 0, len(f.objects))
		for k := range f.objects {
			if strings.HasPrefix(k, prefix) {
				keys = append(keys, k)
			}
		}
		sort.Strings(keys)
		body := fmt.Sprintf(`<ListBucketResult><Name>stoarama</Name><Prefix>%s</Prefix><KeyCount>%d</KeyCount><MaxKeys>1000</MaxKeys><IsTruncated>false</IsTruncated>`, prefix, len(keys))
		for _, k := range keys {
			o := f.objects[k]
			body += fmt.Sprintf(`<Contents><Key>%s</Key><LastModified>%s</LastModified><ETag>"%s"</ETag><Size>%d</Size></Contents>`,
				k, o.modified.Format(time.RFC3339), o.etag, len(o.body))
		}
		w.Header().Set("Content-Type", "application/xml")
		w.Write([]byte(body + `</ListBucketResult>`))
		return true
	}
	key := strings.TrimPrefix(r.URL.Path, "/stoarama/")
	if !strings.HasPrefix(key, keV3RegistryPrefix) || (r.Method != http.MethodGet && r.Method != http.MethodHead) {
		return false
	}
	o, ok := f.objects[key]
	if !ok {
		w.WriteHeader(http.StatusNotFound)
		return true
	}
	w.Header().Set("ETag", `"`+o.etag+`"`)
	w.Header().Set("Content-Length", strconv.Itoa(len(o.body)))
	w.WriteHeader(http.StatusOK)
	if r.Method == http.MethodGet {
		w.Write(o.body)
	}
	return true
}

// keV3RegistryChain publishes a registry whose live generation is live: a parent chain two deep, one older
// generation the chain does not reach, one staged child and one off-lineage generation created after the chain began.
// It returns the keys only the old generation names.
func keV3RegistryChain(t *testing.T, f *keV3RegistryFake, live string) (old string) {
	p, g, o := strings.Repeat("1", 32), strings.Repeat("2", 32), strings.Repeat("3", 32)
	f.generation(t, o, "", 1, "joined/old.mp4")
	f.generation(t, g, o, 2, "joined/grand.mp4")
	f.generation(t, p, g, 3, "joined/parent.mp4")
	f.generation(t, strings.Repeat("4", 32), o, 4, "joined/side.mp4")
	f.generation(t, live, p, 5, "joined/live.mp4")
	f.generation(t, strings.Repeat("5", 32), live, 6, "joined/staged.mp4")
	f.current(t, live, p, "joined/live.mp4")
	return "joined/old.mp4"
}

func keV3RegistryStore(t *testing.T, f *keV3RegistryFake) store {
	t.Helper()
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if !f.serve(w, r) {
			w.WriteHeader(http.StatusMethodNotAllowed)
		}
	}))
	t.Cleanup(srv.Close)
	t.Setenv("R2_ENDPOINT", srv.URL)
	t.Setenv("R2_ACCESS_KEY_ID", "k")
	t.Setenv("R2_SECRET_ACCESS_KEY", "s")
	t.Setenv("R2_BUCKET", "stoarama")
	st, err := storeFromEnv()
	if err != nil {
		t.Fatal(err)
	}
	return st
}

// TestKEV3RegistryReadsTheServedSet: the served set is the live generation, its parent chain two deep, and every
// registry created since the oldest of them (staged and off-lineage included); anything published afterwards, or a
// broken chain, refuses.
func TestKEV3RegistryReadsTheServedSet(t *testing.T) {
	ctx := context.Background()
	f := newKEV3RegistryFake()
	live := strings.Repeat("9", 32)
	old := keV3RegistryChain(t, f, live)
	st := keV3RegistryStore(t, f)
	reg, err := keV3ReadRegistry(ctx, st.s3, st.bucket)
	if err != nil {
		t.Fatal(err)
	}
	if reg.Live != live || len(reg.Generations) != 5 {
		t.Fatalf("registry %s %v", reg.Live, reg.Generations)
	}
	for _, k := range []string{"joined/live.mp4", "joined/parent.mp4", "joined/grand.mp4", "joined/side.mp4", "joined/staged.mp4",
		"assets/" + live + "/metadata.json"} {
		if !reg.Keys[k] {
			t.Fatalf("served set misses %s", k)
		}
	}
	if reg.Keys[old] {
		t.Fatalf("a generation older than the chain was protected")
	}
	if err := reg.unchanged(ctx, st.s3, st.bucket); err != nil {
		t.Fatal(err)
	}
	f.generation(t, strings.Repeat("6", 32), live, 7, "joined/new.mp4")
	if err := reg.unchanged(ctx, st.s3, st.bucket); err == nil || !strings.Contains(err.Error(), "published since") {
		t.Fatalf("a new generation went unseen: %v", err)
	}
	if reg, err = keV3ReadRegistry(ctx, st.s3, st.bucket); err != nil {
		t.Fatal(err)
	}
	f.current(t, live, strings.Repeat("1", 32), "joined/live.mp4", "joined/extra.mp4")
	if err := reg.unchanged(ctx, st.s3, st.bucket); err == nil {
		t.Fatal("a rewritten current.json went unseen")
	}
	// A chain that breaks (a parent with no registry) refuses the read.
	f.current(t, live, strings.Repeat("8", 32), "joined/live.mp4")
	if _, err := keV3ReadRegistry(ctx, st.s3, st.bucket); err == nil || !strings.Contains(err.Error(), "unreadable") {
		t.Fatalf("a broken chain was read: %v", err)
	}
}
