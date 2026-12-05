package main

import (
	"bytes"
	"compress/gzip"
	"context"
	"crypto/md5"
	"encoding/hex"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"
)

// keV3RegistryFake serves the R2 delivery registry (current.json and generations/*.json, gzip JSON) over path-style
// S3: GET and HEAD under the registry prefix.
type keV3RegistryFake struct {
	mu      sync.Mutex
	objects map[string]keV3RegistryObject
	// served, when set for a key, is what a GET returns instead of the listed object (drift between list and GET).
	served map[string][]byte
	// cuts counts the GETs of a key still to be cut off mid-body.
	cuts map[string]int
}

type keV3RegistryObject struct {
	body     []byte
	etag     string
	modified time.Time
}

func newKEV3RegistryFake() *keV3RegistryFake {
	return &keV3RegistryFake{objects: map[string]keV3RegistryObject{}, served: map[string][]byte{}, cuts: map[string]int{}}
}

func keV3RegistryBlob(t *testing.T, gen, parent string, keys ...string) []byte {
	t.Helper()
	files := map[string]map[string]string{}
	for i, k := range keys {
		files[strconv.Itoa(i)] = map[string]string{"key": k}
	}
	return keV3Gzip(map[string]any{"generation": gen, "parent_generation": parent, "files": files,
		"assets": map[string]map[string]string{"/public/metadata.json": {"key": "assets/" + gen + "/metadata.json"}}})
}

func keV3Gzip(v any) []byte {
	raw, _ := json.Marshal(v)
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

// current points current.json at gen's own registry bytes and archives the one it replaces, as the publisher's swap
// does.
func (f *keV3RegistryFake) current(gen string) {
	f.mu.Lock()
	old, had := f.objects[keV3RegistryPrefix+"/current.json"]
	f.mu.Unlock()
	if had {
		var body keV3RegistryBody
		z, _ := gzip.NewReader(bytes.NewReader(old.body))
		json.NewDecoder(z).Decode(&body)
		f.put(keV3RegistryPrefix+"/archive/current-"+body.Generation+".json", old.body, time.Date(2026, 12, 1, 0, 0, 0, 0, time.UTC))
	}
	f.put(keV3RegistryPrefix+"/current.json", f.objects[keV3RegistryKey(gen)].body, time.Date(2026, 12, 1, 0, 0, 0, 0, time.UTC))
}

// serve answers a request under the registry prefix and reports whether it did.
func (f *keV3RegistryFake) serve(w http.ResponseWriter, r *http.Request) bool {
	f.mu.Lock()
	defer f.mu.Unlock()
	key := strings.TrimPrefix(r.URL.Path, "/stoarama/")
	if !strings.HasPrefix(key, keV3RegistryPrefix) || (r.Method != http.MethodGet && r.Method != http.MethodHead) {
		return false
	}
	o, ok := f.objects[key]
	if !ok {
		w.WriteHeader(http.StatusNotFound)
		return true
	}
	body, etag := o.body, o.etag
	if b, ok := f.served[key]; ok {
		sum := md5.Sum(b)
		body, etag = b, hex.EncodeToString(sum[:])
	}
	if m := r.Header.Get("If-Match"); m != "" && m != `"`+etag+`"` {
		w.WriteHeader(http.StatusPreconditionFailed)
		return true
	}
	w.Header().Set("ETag", `"`+etag+`"`)
	w.Header().Set("Content-Length", strconv.Itoa(len(body)))
	w.WriteHeader(http.StatusOK)
	if r.Method == http.MethodGet && f.cuts[key] > 0 {
		f.cuts[key]--
		w.Write(body[:len(body)/2])
	} else if r.Method == http.MethodGet {
		w.Write(body)
	}
	return true
}

// keV3RegistryChain publishes a registry whose live generation is live: a parent chain two deep, one older
// generation the chain does not reach, one staged child and one off-lineage generation, with the parent once current.
// It returns the key only the old generation names.
func keV3RegistryChain(t *testing.T, f *keV3RegistryFake, live string) (old string) {
	p, g, o := strings.Repeat("1", 32), strings.Repeat("2", 32), strings.Repeat("3", 32)
	f.generation(t, o, "", 1, "joined/old.mp4")
	f.generation(t, g, o, 2, "joined/grand.mp4")
	f.generation(t, p, g, 3, "joined/parent.mp4")
	f.generation(t, strings.Repeat("4", 32), o, 4, "joined/side.mp4")
	f.generation(t, live, p, 5, "joined/live.mp4")
	f.generation(t, strings.Repeat("5", 32), live, 6, "joined/staged.mp4")
	f.current(p)
	f.current(live)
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

// live publishes blob as gen's immutable registry and points current.json at the same bytes.
func (f *keV3RegistryFake) live(gen string, blob []byte) {
	f.put(keV3RegistryKey(gen), blob, time.Now())
	f.put(keV3RegistryPrefix+"/current.json", blob, time.Now())
}

// TestKEV3RegistryReadsThePinnedServedSet: the served set is only the generation current.json names, read at
// current.json's ETag from its immutable generations/<gen>.json (the same bytes); every other generation's keys may
// leave. Any later publication, and every malformed or drifting registry, refuses.
func TestKEV3RegistryReadsThePinnedServedSet(t *testing.T) {
	ctx := context.Background()
	live := strings.Repeat("9", 32)
	fresh := func(t *testing.T) (*keV3RegistryFake, store) {
		f := newKEV3RegistryFake()
		keV3RegistryChain(t, f, live)
		return f, keV3RegistryStore(t, f)
	}
	f, st := fresh(t)
	reg, err := keV3ReadRegistry(ctx, st.s3, st.bucket)
	if err != nil {
		t.Fatal(err)
	}
	if reg.Live != live || reg.ETag != f.objects[keV3RegistryPrefix+"/current.json"].etag || len(reg.Keys) != 2 {
		t.Fatalf("registry %s %s %v", reg.Live, reg.ETag, reg.Keys)
	}
	for k, want := range map[string]bool{"joined/live.mp4": true, "assets/" + live + "/metadata.json": true, "joined/parent.mp4": false,
		"joined/grand.mp4": false, "joined/old.mp4": false, "joined/staged.mp4": false, "joined/side.mp4": false} {
		if reg.Keys[k] != want {
			t.Fatalf("served set %s: %v, want %v", k, reg.Keys[k], want)
		}
	}
	if err := reg.unchanged(ctx, st.s3, st.bucket); err != nil {
		t.Fatal(err)
	}
	refuses := func(t *testing.T, err error, why string) {
		t.Helper()
		if err == nil || !strings.Contains(err.Error(), why) {
			t.Fatalf("want a refusal naming %q, got %v", why, err)
		}
	}
	// Staging a generation serves nothing new; moving current.json does, and refuses.
	f.generation(t, strings.Repeat("6", 32), live, 7, "joined/new.mp4")
	if err := reg.unchanged(ctx, st.s3, st.bucket); err != nil {
		t.Fatalf("a staged generation is not a publication: %v", err)
	}
	f.current(strings.Repeat("6", 32))
	refuses(t, reg.unchanged(ctx, st.s3, st.bucket), "not the")

	a := strings.Repeat("a", 32)
	cases := map[string]struct {
		break_ func(*keV3RegistryFake)
		why    string
	}{
		"current.json differs from the immutable live registry": {func(f *keV3RegistryFake) {
			f.put(keV3RegistryPrefix+"/current.json", keV3RegistryBlob(t, live, strings.Repeat("1", 32), "joined/live.mp4", "joined/extra.mp4"), time.Now())
		}, "not the immutable registry"},
		"the live generation's registry is missing": {func(f *keV3RegistryFake) {
			delete(f.objects, keV3RegistryKey(live))
		}, "not the immutable registry"},
		"a GET returns other bytes than current.json's ETag": {func(f *keV3RegistryFake) {
			f.served[keV3RegistryPrefix+"/current.json"] = keV3RegistryBlob(t, live, "", "joined/other.mp4")
		}, "unreadable as"},
		"a store whose ETag is not the bytes' MD5": {func(f *keV3RegistryFake) {
			for _, k := range []string{keV3RegistryPrefix + "/current.json", keV3RegistryKey(live)} {
				o := f.objects[k]
				o.etag = strings.Repeat("0", 32)
				f.objects[k] = o
			}
		}, "not its pinned"},
		"a body cut off mid-read": {func(f *keV3RegistryFake) {
			f.cuts[keV3RegistryKey(live)] = 1
		}, "KE V3 registry"},
		"an entry with no key": {func(f *keV3RegistryFake) {
			f.live(a, keV3Gzip(map[string]any{"generation": a,
				"files": map[string]any{"0": map[string]string{"path": "joined/x.mp4"}}, "assets": map[string]any{}}))
		}, "names no key"},
		"an empty key": {func(f *keV3RegistryFake) {
			f.live(a, keV3Gzip(map[string]any{"generation": a, "files": map[string]any{"0": map[string]string{"key": ""}}, "assets": map[string]any{}}))
		}, "names no key"},
		"a registry with no files": {func(f *keV3RegistryFake) {
			f.live(a, keV3Gzip(map[string]any{"generation": a, "assets": map[string]any{}}))
		}, "not a complete"},
		"data after the gzip stream": {func(f *keV3RegistryFake) {
			f.live(a, append(keV3RegistryBlob(t, a, live, "joined/x.mp4"), "junk"...))
		}, "does not end"},
		"a gzip stream cut after the JSON (no checksum)": {func(f *keV3RegistryFake) {
			b := keV3RegistryBlob(t, a, live, "joined/x.mp4")
			f.live(a, b[:len(b)-8])
		}, "does not end"},
		"a second JSON value": {func(f *keV3RegistryFake) {
			raw, _ := json.Marshal(map[string]any{"generation": a, "files": map[string]any{"0": map[string]string{"key": "joined/x.mp4"}}, "assets": map[string]any{}})
			f.live(a, append(raw, `{"generation":"x"}`...))
		}, "does not end"},
	}
	for name, c := range cases {
		t.Run(name, func(t *testing.T) {
			f, st := fresh(t)
			c.break_(f)
			_, err := keV3ReadRegistry(ctx, st.s3, st.bucket)
			refuses(t, err, c.why)
		})
	}
}
