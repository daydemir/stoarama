package r2

import (
	"context"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"
)

func TestArchiveChecksumHeadExact(t *testing.T) {
	for _, test := range []struct {
		name                 string
		status               int
		checksum, kind, etag string
		ok                   bool
	}{
		{"exact", 200, "abcdefghijklmnopqrstuvwxyzABCDEFGHIJKLMNO123=", "FULL_OBJECT", "etag", true},
		{"missing type allowed if exact SHA", 200, "abcdefghijklmnopqrstuvwxyzABCDEFGHIJKLMNO123=", "", "etag", true},
		{"missing checksum", 200, "", "", "etag", false},
		{"composite", 200, "abc-2", "COMPOSITE", "etag", false},
		{"wrong etag", 200, "abc", "", "other", false},
		{"not found", 404, "", "", "etag", false},
		{"precondition", 412, "", "", "etag", false},
		{"server error no retry", 503, "", "", "etag", false},
		{"redirect no follow", 307, "", "", "etag", false},
	} {
		t.Run(test.name, func(t *testing.T) {
			var hits, redirect atomic.Int32
			alternate := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) { redirect.Add(1); w.WriteHeader(200) }))
			defer alternate.Close()
			server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				hits.Add(1)
				if r.Method != "HEAD" || r.Header.Get("If-Match") != `"etag"` || r.Header.Get("x-amz-checksum-mode") != "ENABLED" || !strings.HasSuffix(r.URL.Path, "/proof.json") {
					t.Errorf("unexpected read method/header")
				}
				w.Header().Set("Content-Length", "5")
				w.Header().Set("ETag", `"`+test.etag+`"`)
				w.Header().Set("x-amz-checksum-sha256", test.checksum)
				w.Header().Set("x-amz-checksum-type", test.kind)
				w.Header().Set("x-amz-meta-sha256", "metadata")
				if test.status == 307 {
					w.Header().Set("Location", alternate.URL)
				}
				w.WriteHeader(test.status)
			}))
			defer server.Close()
			client, err := New(context.Background(), Config{AccessKey: "test", SecretKey: "test", Bucket: "bucket", Endpoint: server.URL})
			if err != nil {
				t.Fatal(err)
			}
			result, err := client.HeadChecksumExact(context.Background(), "proof.json", "etag")
			if (err == nil) != test.ok {
				t.Fatalf("head %+v err %v", result, err)
			}
			if test.ok && (result.ChecksumSHA256 != test.checksum || result.SizeBytes != 5 || result.SHA256Metadata != "metadata") {
				t.Fatal(result)
			}
			if hits.Load() != 1 || redirect.Load() != 0 {
				t.Fatalf("read/redirect counts %d %d", hits.Load(), redirect.Load())
			}
		})
	}
}
func TestArchiveOpenExactStrict(t *testing.T) {
	for _, c := range []struct {
		name, etag, version, contentRange, body string
		size                                    int
		status                                  int
		ok                                      bool
	}{
		{"exact", "etag", "version", "", "proof", 5, 200, true},
		{"wrong identity", "other", "version", "", "proof", 5, 200, false},
		{"wrong version", "etag", "other", "", "proof", 5, 200, false},
		{"range unexpected", "etag", "version", "bytes 0-4/6", "proof", 5, 206, false},
		{"size differs", "etag", "version", "", "proof", 6, 200, false},
		{"precondition", "etag", "version", "", "proof", 5, 412, false},
	} {
		t.Run(c.name, func(t *testing.T) {
			var hits atomic.Int32
			server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				hits.Add(1)
				if r.Method != "GET" || r.Header.Get("If-Match") != `"etag"` || r.URL.Query().Get("versionId") != "version" || r.Header.Get("Range") != "" {
					t.Error("unexpected GET")
				}
				w.Header().Set("ETag", `"`+c.etag+`"`)
				w.Header().Set("x-amz-version-id", c.version)
				if c.contentRange != "" {
					w.Header().Set("Content-Range", c.contentRange)
				}
				w.WriteHeader(c.status)
				_, _ = io.WriteString(w, c.body)
			}))
			defer server.Close()
			client, err := New(context.Background(), Config{AccessKey: "test", SecretKey: "test", Bucket: "bucket", Endpoint: server.URL})
			if err != nil {
				t.Fatal(err)
			}
			body, err := client.OpenExactStrict(context.Background(), "proof.json", "etag", "version", int64(c.size))
			if (err == nil) != c.ok {
				t.Fatalf("GET err %v", err)
			}
			if body != nil {
				raw, e := io.ReadAll(body)
				body.Close()
				if e != nil || string(raw) != c.body {
					t.Fatal(e)
				}
			}
			if hits.Load() != 1 {
				t.Fatal(hits.Load())
			}
		})
	}
}
