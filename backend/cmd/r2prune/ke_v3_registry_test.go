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
	// served, when set for a key, is what a GET returns instead of the listed object (drift between list and GET).
	served map[string][]byte
	// cuts counts the GETs of a key still to be cut off mid-body.
	cuts map[string]int
	// listing breaks generations/ pagination: "empty" (a first truncated page with nothing on it, then everything)
	// or "loop" (a token that repeats).
	listing string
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
		truncated, next := false, ""
		if strings.HasSuffix(prefix, "/generations/") && f.listing != "" {
			truncated, next = true, "x"
			if f.listing == "empty" && r.URL.Query().Get("continuation-token") == "" {
				keys = nil
			} else if f.listing == "empty" {
				truncated, next = false, ""
			}
		}
		body := fmt.Sprintf(`<ListBucketResult><Name>stoarama</Name><Prefix>%s</Prefix><KeyCount>%d</KeyCount><MaxKeys>1000</MaxKeys><IsTruncated>%t</IsTruncated><NextContinuationToken>%s</NextContinuationToken>`,
			prefix, len(keys), truncated, next)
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

// TestKEV3RegistryReadsTheServedSet: the served set is every generation registry R2 holds, each pinned to its
// listed identity; anything published or re-stamped afterwards, and every malformed or drifting registry, refuses.
func TestKEV3RegistryReadsTheServedSet(t *testing.T) {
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
	if reg.Live != live || reg.Generations != 6 {
		t.Fatalf("registry %s %d", reg.Live, reg.Generations)
	}
	for _, k := range []string{"joined/live.mp4", "joined/parent.mp4", "joined/grand.mp4", "joined/side.mp4", "joined/staged.mp4",
		"joined/old.mp4", "assets/" + live + "/metadata.json"} {
		if !reg.Keys[k] {
			t.Fatalf("served set misses %s", k)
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
	// A body cut off mid-read is read again, as long as each attempt is still the listed object.
	f.cuts[keV3RegistryKey(strings.Repeat("2", 32))] = keV3RegistryTries - 1
	if _, err := keV3ReadRegistry(ctx, st.s3, st.bucket); err != nil {
		t.Fatalf("a cut read was not retried: %v", err)
	}
	f.generation(t, strings.Repeat("6", 32), live, 7, "joined/new.mp4")
	refuses(t, reg.unchanged(ctx, st.s3, st.bucket), "published since")
	if reg, err = keV3ReadRegistry(ctx, st.s3, st.bucket); err != nil {
		t.Fatal(err)
	}
	// The same bytes re-stamped (only LastModified moves) refuse.
	o := f.objects[keV3RegistryKey(strings.Repeat("6", 32))]
	f.put(keV3RegistryKey(strings.Repeat("6", 32)), o.body, o.modified.Add(time.Second))
	refuses(t, reg.unchanged(ctx, st.s3, st.bucket), "published since")
	// A new archived current (a swap's first write) refuses too.
	if reg, err = keV3ReadRegistry(ctx, st.s3, st.bucket); err != nil {
		t.Fatal(err)
	}
	f.put(keV3RegistryPrefix+"/archive/current-"+live+".json", f.objects[keV3RegistryKey(live)].body, time.Now())
	refuses(t, reg.unchanged(ctx, st.s3, st.bucket), "published since")

	cases := map[string]struct {
		break_ func(*keV3RegistryFake)
		why    string
	}{
		"current.json differs from the immutable live registry": {func(f *keV3RegistryFake) {
			f.put(keV3RegistryPrefix+"/current.json", keV3RegistryBlob(t, live, strings.Repeat("1", 32), "joined/live.mp4", "joined/extra.mp4"), time.Now())
		}, "not the immutable registry"},
		"a GET returns other bytes than the listing pinned": {func(f *keV3RegistryFake) {
			f.served[keV3RegistryKey(strings.Repeat("2", 32))] = keV3RegistryBlob(t, strings.Repeat("2", 32), "", "joined/other.mp4")
		}, "unreadable as"},
		"a store whose ETag is not the bytes' MD5": {func(f *keV3RegistryFake) {
			k := keV3RegistryKey(strings.Repeat("2", 32))
			o := f.objects[k]
			o.etag = strings.Repeat("0", 32)
			f.objects[k] = o
		}, "not its pinned"},
		"a registry names another generation": {func(f *keV3RegistryFake) {
			f.generation(t, strings.Repeat("a", 32), live, 8, "joined/x.mp4")
			f.put(keV3RegistryKey(strings.Repeat("a", 32)), keV3RegistryBlob(t, strings.Repeat("b", 32), live, "joined/x.mp4"), time.Now())
		}, "names generation"},
		"an entry with no key": {func(f *keV3RegistryFake) {
			f.put(keV3RegistryKey(strings.Repeat("a", 32)), keV3Gzip(map[string]any{"generation": strings.Repeat("a", 32),
				"files": map[string]any{"0": map[string]string{"path": "joined/x.mp4"}}, "assets": map[string]any{}}), time.Now())
		}, "names no key"},
		"an empty key": {func(f *keV3RegistryFake) {
			f.put(keV3RegistryKey(strings.Repeat("a", 32)), keV3Gzip(map[string]any{"generation": strings.Repeat("a", 32),
				"files": map[string]any{"0": map[string]string{"key": ""}}, "assets": map[string]any{}}), time.Now())
		}, "names no key"},
		"a registry with no files": {func(f *keV3RegistryFake) {
			f.put(keV3RegistryKey(strings.Repeat("a", 32)), keV3Gzip(map[string]any{"generation": strings.Repeat("a", 32),
				"assets": map[string]any{}}), time.Now())
		}, "not a complete"},
		"a malformed generations/ object": {func(f *keV3RegistryFake) {
			f.put(keV3RegistryPrefix+"/generations/notes.txt", []byte("x"), time.Now())
		}, "malformed entry"},
		"a rollback that is not listed": {func(f *keV3RegistryFake) {
			delete(f.objects, keV3RegistryKey(strings.Repeat("1", 32)))
		}, "rollback"},
		"a once-current generation that is not listed": {func(f *keV3RegistryFake) {
			f.put(keV3RegistryPrefix+"/archive/current-"+strings.Repeat("c", 32)+".json", []byte("x"), time.Now())
		}, "once-current"},
		"a once-current copy that is not its generation's bytes": {func(f *keV3RegistryFake) {
			f.put(keV3RegistryPrefix+"/archive/current-"+strings.Repeat("1", 32)+".json", keV3RegistryBlob(t, strings.Repeat("1", 32), "", "joined/x.mp4"), time.Now())
		}, "once-current"},
		"data after the gzip stream": {func(f *keV3RegistryFake) {
			f.put(keV3RegistryKey(strings.Repeat("a", 32)), append(keV3RegistryBlob(t, strings.Repeat("a", 32), live, "joined/x.mp4"), "junk"...), time.Now())
		}, "does not end"},
		"a gzip stream cut after the JSON (no checksum)": {func(f *keV3RegistryFake) {
			b := keV3RegistryBlob(t, strings.Repeat("a", 32), live, "joined/x.mp4")
			f.put(keV3RegistryKey(strings.Repeat("a", 32)), b[:len(b)-8], time.Now())
		}, "does not end"},
		"a second JSON value": {func(f *keV3RegistryFake) {
			raw, _ := json.Marshal(map[string]any{"generation": strings.Repeat("a", 32), "files": map[string]any{"0": map[string]string{"key": "joined/x.mp4"}}, "assets": map[string]any{}})
			f.put(keV3RegistryKey(strings.Repeat("a", 32)), append(raw, `{"generation":"x"}`...), time.Now())
		}, "does not end"},
		"a truncated listing page with nothing on it": {func(f *keV3RegistryFake) { f.listing = "empty" }, "no way on"},
		"a listing token that repeats":                {func(f *keV3RegistryFake) { f.listing = "loop" }, "no way on"},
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
