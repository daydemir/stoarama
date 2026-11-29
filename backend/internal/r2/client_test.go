package r2

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"net/url"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/daydemir/stoarama/backend/internal/stitchproof"
)

func TestPresignGetExactBindsConditionalGenerationIdentity(t *testing.T) {
	client, err := New(context.Background(), Config{UngatedWriter: true, AccessKey: "key", SecretKey: "secret", Region: "auto", Bucket: "bucket", Endpoint: "https://storage.example.test"})
	if err != nil {
		t.Fatal(err)
	}
	raw, err := client.PresignGetExact(context.Background(), "clip.mp4", `"abc123"`, "version-7", time.Minute)
	if err != nil {
		t.Fatal(err)
	}
	u := mustURL(t, raw)
	if u.Query().Get("versionId") != "version-7" {
		t.Fatalf("versionId=%q", u.Query().Get("versionId"))
	}
	if !strings.Contains(u.Query().Get("X-Amz-SignedHeaders"), "if-match") {
		t.Fatalf("signed headers do not bind If-Match: %q", u.Query().Get("X-Amz-SignedHeaders"))
	}
}

func TestPresignedExactCapabilitiesBindMethodAuthorityKeyAndHeaders(t *testing.T) {
	client, err := New(context.Background(), Config{UngatedWriter: true, AccessKey: "key", SecretKey: "secret", Region: "auto", Bucket: "bucket", Endpoint: "https://storage.example.test"})
	if err != nil {
		t.Fatal(err)
	}
	get, err := client.PresignGetExactRequest(context.Background(), "raw/exact clip.mp4", "abc123", "version-7", time.Minute)
	if err != nil {
		t.Fatal(err)
	}
	head, err := client.PresignHeadExactRequest(context.Background(), "raw/exact clip.mp4", "abc123", "version-7", time.Minute)
	if err != nil {
		t.Fatal(err)
	}
	put, err := client.PresignPutCreateOnlyRequest(context.Background(), "joined/batch/objects/"+strings.Repeat("a", 64)+".mp4", "video/mp4", 1234, strings.Repeat("a", 64), time.Minute)
	if err != nil {
		t.Fatal(err)
	}
	for _, tc := range []struct {
		name, method, path string
		cap                PresignedRequest
		headers            map[string]string
	}{
		{name: "get", method: http.MethodGet, path: "/bucket/raw/exact%20clip.mp4", cap: get, headers: map[string]string{"If-Match": `"abc123"`}},
		{name: "head", method: http.MethodHead, path: "/bucket/raw/exact%20clip.mp4", cap: head, headers: map[string]string{"If-Match": `"abc123"`}},
		{name: "put", method: http.MethodPut, path: "/bucket/joined/batch/objects/" + strings.Repeat("a", 64) + ".mp4", cap: put, headers: map[string]string{
			"Content-Length": "1234", "Content-Type": "video/mp4", "If-None-Match": "*",
		}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			u := mustURL(t, tc.cap.URL)
			if tc.cap.Method != tc.method || u.Scheme != "https" || u.Host != "storage.example.test" || u.EscapedPath() != tc.path {
				t.Fatalf("capability=%s %s%s, want %s https://storage.example.test%s", tc.cap.Method, u.Host, u.EscapedPath(), tc.method, tc.path)
			}
			if tc.name != "put" && u.Query().Get("versionId") != "version-7" {
				t.Fatalf("versionId=%q", u.Query().Get("versionId"))
			}
			if tc.name == "put" && u.Query().Get("X-Amz-Checksum-Sha256") != "qqqqqqqqqqqqqqqqqqqqqqqqqqqqqqqqqqqqqqqqqqo=" {
				t.Fatalf("checksum query is not bound: %q", u.Query().Get("X-Amz-Checksum-Sha256"))
			}
			for key, want := range tc.headers {
				if got := tc.cap.Headers.Get(key); got != want {
					t.Fatalf("%s=%q want %q (required=%v)", key, got, want, tc.cap.Headers)
				}
				if !strings.Contains(strings.ToLower(u.Query().Get("X-Amz-SignedHeaders")), strings.ToLower(key)) {
					t.Fatalf("%s is not signed: %q", key, u.Query().Get("X-Amz-SignedHeaders"))
				}
			}
		})
	}
}

func TestSameAuthorityHTTPSRedirect(t *testing.T) {
	origin := &http.Request{URL: mustURL(t, "https://storage.example.test:443/original")}
	for _, tc := range []struct {
		name, target string
		allowed      bool
	}{
		{name: "same authority", target: "https://storage.example.test:443/redirected", allowed: true},
		{name: "scheme case", target: "HTTPS://storage.example.test:443/redirected", allowed: true},
		{name: "http downgrade", target: "http://storage.example.test:443/redirected"},
		{name: "different host", target: "https://attacker.example.test:443/redirected"},
		{name: "subdomain", target: "https://child.storage.example.test:443/redirected"},
		{name: "different port", target: "https://storage.example.test:8443/redirected"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			request := &http.Request{URL: mustURL(t, tc.target)}
			allowed := sameAuthorityHTTPSRedirect(request, []*http.Request{origin}) == nil
			if allowed != tc.allowed {
				t.Fatalf("redirect to %s allowed=%v want %v", tc.target, allowed, tc.allowed)
			}
		})
	}
}

func TestSameAuthorityHTTPSRedirectRejectsMissingOriginAndLoop(t *testing.T) {
	request := &http.Request{URL: mustURL(t, "https://storage.example.test/next")}
	if sameAuthorityHTTPSRedirect(request, nil) == nil {
		t.Fatal("redirect without an origin was allowed")
	}
	via := make([]*http.Request, 10)
	for i := range via {
		via[i] = request
	}
	if sameAuthorityHTTPSRedirect(request, via) == nil {
		t.Fatal("tenth redirect was allowed")
	}
}

func mustURL(t *testing.T, raw string) *url.URL {
	t.Helper()
	parsed, err := url.Parse(raw)
	if err != nil {
		t.Fatal(err)
	}
	return parsed
}

func TestOpenExactSendsConditionalGenerationIdentity(t *testing.T) {
	var ifMatch, version string
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		ifMatch, version = r.Header.Get("If-Match"), r.URL.Query().Get("versionId")
		_, _ = io.WriteString(w, "clip")
	}))
	defer server.Close()
	client, err := New(context.Background(), Config{UngatedWriter: true, AccessKey: "key", SecretKey: "secret", Region: "auto", Bucket: "bucket", Endpoint: server.URL})
	if err != nil {
		t.Fatal(err)
	}
	body, err := client.OpenExact(context.Background(), "clip.mp4", "abc123", "version-7")
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = body.Close() }()
	if _, err := io.ReadAll(body); err != nil {
		t.Fatal(err)
	}
	if ifMatch != `"abc123"` || version != "version-7" {
		t.Fatalf("If-Match=%q versionId=%q", ifMatch, version)
	}
	if strings.Contains(ifMatch, "clip") {
		t.Fatal("object key leaked into conditional identity")
	}
}

func TestOpenExactRangeSendsConditionalGenerationAndByteRange(t *testing.T) {
	var ifMatch, version, byteRange string
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		ifMatch = r.Header.Get("If-Match")
		byteRange = r.Header.Get("Range")
		version = r.URL.Query().Get("versionId")
		w.WriteHeader(http.StatusPartialContent)
		_, _ = io.WriteString(w, "clip")
	}))
	defer server.Close()
	client, err := New(context.Background(), Config{UngatedWriter: true, AccessKey: "key", SecretKey: "secret", Region: "auto", Bucket: "bucket", Endpoint: server.URL})
	if err != nil {
		t.Fatal(err)
	}
	body, err := client.OpenExactRange(context.Background(), "clip.mp4", `"abc123"`, "version-7", 10, 19)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = body.Close() }()
	if ifMatch != `"abc123"` || version != "version-7" || byteRange != "bytes=10-19" {
		t.Fatalf("If-Match=%q versionId=%q Range=%q", ifMatch, version, byteRange)
	}
}

func TestOpenExactMethodsRejectMissingIdentityAndInvalidRange(t *testing.T) {
	client, err := New(context.Background(), Config{UngatedWriter: true, AccessKey: "key", SecretKey: "secret", Region: "auto", Bucket: "bucket", Endpoint: "https://storage.example.test"})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := client.OpenExact(context.Background(), "clip.mp4", "", ""); err == nil {
		t.Fatal("OpenExact allowed an empty ETag")
	}
	if _, err := client.OpenExactRange(context.Background(), "clip.mp4", "abc123", "", 10, 9); err == nil {
		t.Fatal("OpenExactRange allowed an invalid range")
	}
	if _, err := client.OpenExactRange(context.Background(), "clip.mp4", "", "", 0, 9); err == nil {
		t.Fatal("OpenExactRange allowed an empty ETag")
	}
}

func TestPutReaderIfAbsentVerifiedCreatesAndRereadsExactObject(t *testing.T) {
	body := []byte("joined-media")
	sum := sha256.Sum256(body)
	sha := hex.EncodeToString(sum[:])
	var putIfNoneMatch, getIfMatch string
	var handlerMu sync.Mutex
	var handlerError string
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		handlerMu.Lock()
		defer handlerMu.Unlock()
		switch r.Method {
		case http.MethodPut:
			putIfNoneMatch = r.Header.Get("If-None-Match")
			got, _ := io.ReadAll(r.Body)
			if string(got) != string(body) {
				handlerError = "PUT body=" + string(got)
			}
			w.Header().Set("ETag", `"etag-1"`)
		case http.MethodHead:
			w.Header().Set("ETag", `"etag-1"`)
			w.Header().Set("Content-Length", "12")
		case http.MethodGet:
			getIfMatch = r.Header.Get("If-Match")
			w.Header().Set("ETag", `"etag-1"`)
			_, _ = w.Write(body)
		default:
			handlerError = "method=" + r.Method
		}
	}))
	defer server.Close()
	client, err := New(context.Background(), Config{UngatedWriter: true, AccessKey: "key", SecretKey: "secret", Region: "auto", Bucket: "bucket", Endpoint: server.URL})
	if err != nil {
		t.Fatal(err)
	}
	head, created, err := client.PutReaderIfAbsentVerified(context.Background(), "joined/x.mp4", "video/mp4", strings.NewReader(string(body)), int64(len(body)), sha)
	if err != nil {
		t.Fatal(err)
	}
	handlerMu.Lock()
	gotHandlerError := handlerError
	handlerMu.Unlock()
	if gotHandlerError != "" {
		t.Fatal(gotHandlerError)
	}
	if !created || head.ETag != "etag-1" || putIfNoneMatch != "*" || getIfMatch != `"etag-1"` {
		t.Fatalf("created=%v head=%+v if-none-match=%q if-match=%q", created, head, putIfNoneMatch, getIfMatch)
	}
}

func TestPutReaderIfAbsentVerifiedReconcilesOnlyExactExistingObject(t *testing.T) {
	body := []byte("joined-media")
	sum := sha256.Sum256(body)
	sha := hex.EncodeToString(sum[:])
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.Method {
		case http.MethodPut:
			w.Header().Set("Content-Type", "application/xml")
			w.WriteHeader(http.StatusPreconditionFailed)
			_, _ = io.WriteString(w, `<Error><Code>PreconditionFailed</Code></Error>`)
		case http.MethodHead:
			w.Header().Set("ETag", `"existing"`)
			w.Header().Set("Content-Length", "12")
		case http.MethodGet:
			_, _ = w.Write(body)
		}
	}))
	defer server.Close()
	client, err := New(context.Background(), Config{UngatedWriter: true, AccessKey: "key", SecretKey: "secret", Region: "auto", Bucket: "bucket", Endpoint: server.URL})
	if err != nil {
		t.Fatal(err)
	}
	_, created, err := client.PutReaderIfAbsentVerified(context.Background(), "joined/x.mp4", "video/mp4", strings.NewReader(string(body)), int64(len(body)), sha)
	if err != nil || created {
		t.Fatalf("created=%v err=%v", created, err)
	}
	bad := strings.Repeat("0", 64)
	if _, _, err := client.PutReaderIfAbsentVerified(context.Background(), "joined/x.mp4", "video/mp4", strings.NewReader(string(body)), int64(len(body)), bad); err == nil {
		t.Fatal("mismatched existing object was accepted")
	}
}

func TestPutReaderIfAbsentVerifiedRejectsUnconditionalPutCeiling(t *testing.T) {
	client := &Client{}
	sha := strings.Repeat("a", 64)
	if _, _, err := client.PutReaderIfAbsentVerified(context.Background(), "joined/x.mp4", "video/mp4", strings.NewReader("x"), MaxConditionalPutBytes+1, sha); err == nil {
		t.Fatal("oversized single-part object was accepted")
	}
}

func TestPresignPutSizedRequestSignsExactLength(t *testing.T) {
	client, err := New(context.Background(), Config{UngatedWriter: true, AccessKey: "key", SecretKey: "secret", Region: "auto", Bucket: "bucket", Endpoint: "https://storage.example.test"})
	if err != nil {
		t.Fatal(err)
	}
	got, err := client.PresignPutSizedRequest(context.Background(), "nas-probes/13/x/part-0", "application/octet-stream", 1234, time.Minute)
	if err != nil {
		t.Fatal(err)
	}
	if got.Method != http.MethodPut || got.Headers.Get("Content-Length") != "1234" ||
		!strings.Contains(got.URL, "content-length") || !strings.Contains(got.URL, "/bucket/nas-probes/13/x/part-0") {
		t.Fatalf("sized put capability=%+v", got)
	}
	if _, err := client.PresignPutSizedRequest(context.Background(), "k", "application/octet-stream", 0, time.Minute); err == nil {
		t.Fatal("zero-length sized put accepted")
	}
}

func TestUnboundR2ClientPUTPresignsRejectProviderTTLOverflow(t *testing.T) {
	client, err := New(context.Background(), Config{UngatedWriter: true, AccessKey: "key", SecretKey: "secret", Region: "auto", Bucket: "bucket", Endpoint: "https://storage.example.test"})
	if err != nil {
		t.Fatal(err)
	}
	ttl := 7*24*time.Hour + time.Second
	if _, err = client.PresignPut(context.Background(), "managed/x", "video/mp4", ttl); err == nil {
		t.Fatal("ordinary presign exceeded provider TTL")
	}
	if _, err = client.PresignPutSizedRequest(context.Background(), "managed/x", "video/mp4", 1, ttl); err == nil {
		t.Fatal("sized presign exceeded provider TTL")
	}
	if _, err = client.PresignPutCreateOnlyRequest(context.Background(), "managed/x", "video/mp4", 1, strings.Repeat("a", 64), ttl); err == nil {
		t.Fatal("create-only presign exceeded provider TTL")
	}
	if _, err = client.PresignPutCreateOnlyMetadataRequest(context.Background(), "managed/x", "video/mp4", 1, strings.Repeat("a", 64), ttl); err == nil {
		t.Fatal("metadata presign exceeded provider TTL")
	}
}

func TestNASSpaceAuditMetadataPresignAndHead(t *testing.T) {
	sha := strings.Repeat("a", 64)
	fake := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodHead {
			t.Errorf("unexpected payload read %s", r.Method)
		}
		w.Header().Set("Content-Length", "1234")
		w.Header().Set("X-Amz-Meta-Sha256", sha)
	}))
	defer fake.Close()
	client, err := New(context.Background(), Config{UngatedWriter: true, AccessKey: "key", SecretKey: "secret", Region: "auto", Bucket: "bucket", Endpoint: fake.URL})
	if err != nil {
		t.Fatal(err)
	}
	cap, err := client.PresignPutCreateOnlyMetadataRequest(context.Background(), "nas-space-audits/13/a/"+sha+".jsonl.gz", "application/gzip", 1234, sha, 30*time.Minute)
	if err != nil {
		t.Fatal(err)
	}
	u := mustURL(t, cap.URL)
	if cap.Method != "PUT" || cap.Headers.Get("If-None-Match") != "*" || cap.Headers.Get("X-Amz-Meta-Sha256") != sha || !strings.Contains(u.Query().Get("X-Amz-SignedHeaders"), "x-amz-meta-sha256") || u.Query().Get("X-Amz-Expires") != "1800" {
		t.Fatalf("unbound metadata capability: %v %v", cap.Headers, u.Query())
	}
	old, err := client.PresignPutCreateOnlyRequest(context.Background(), "other", "application/gzip", 1234, sha, time.Minute)
	if err != nil || old.Headers.Get("X-Amz-Meta-Sha256") != "" {
		t.Fatal("existing caller behavior changed")
	}
	head, err := client.Head(context.Background(), "audit")
	if err != nil || head.SizeBytes != 1234 || head.SHA256Metadata != sha {
		t.Fatalf("head=%+v err=%v", head, err)
	}
}

func TestEndpointProofIdentityUsesConfiguredEndpoint(t *testing.T) {
	endpoint := "https://account.r2.cloudflarestorage.com/"
	c, err := New(context.Background(), Config{UngatedWriter: true, AccessKey: "k", SecretKey: "s", Region: "auto", Bucket: "bucket", Endpoint: endpoint})
	if err != nil {
		t.Fatal(err)
	}
	sum := sha256.Sum256([]byte(strings.TrimRight(endpoint, "/")))
	if c.EndpointSHA256() != hex.EncodeToString(sum[:]) {
		t.Fatal("proof endpoint identity differs from configured storage")
	}
}

func TestHeadExposesProviderLastModified(t *testing.T) {
	when := time.Date(2026, 10, 1, 1, 2, 3, 0, time.UTC)
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Last-Modified", when.Format(http.TimeFormat))
		w.Header().Set("ETag", `"e"`)
		w.Header().Set("Content-Length", "100")
	}))
	defer server.Close()
	c, err := New(context.Background(), Config{UngatedWriter: true, AccessKey: "k", SecretKey: "s", Region: "auto", Bucket: "bucket", Endpoint: server.URL})
	if err != nil {
		t.Fatal(err)
	}
	h, err := c.Head(context.Background(), "managed/a.mp4")
	if err != nil || !h.LastModified.Equal(when) {
		t.Fatalf("HEAD=%+v err=%v", h, err)
	}
}

func TestPresignGetExactRangeBindsByteBoundaries(t *testing.T) {
	c, err := New(context.Background(), Config{UngatedWriter: true, AccessKey: "key", SecretKey: "secret", Region: "auto", Bucket: "bucket", Endpoint: "https://storage.example.test"})
	if err != nil {
		t.Fatal(err)
	}
	cap, err := c.PresignGetExactRangeRequest(context.Background(), "clip.mp4", "abc123", "version-7", 10, 20, 10*time.Second)
	if err != nil {
		t.Fatal(err)
	}
	u := mustURL(t, cap.URL)
	if !strings.Contains(u.Query().Get("X-Amz-SignedHeaders"), "range") || cap.Headers.Get("Range") != "bytes=10-29" || cap.Headers.Get("If-Match") != `"abc123"` || u.Query().Get("X-Amz-Expires") != "10" {
		t.Fatalf("range capability not bound: %s %+v", u.Query().Get("X-Amz-SignedHeaders"), cap.Headers)
	}
}

func TestR2LegacyDeletesAndMissingStitchAuthorityNeverReachWire(t *testing.T) {
	var calls atomic.Int32
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) { calls.Add(1); w.WriteHeader(204) }))
	defer server.Close()
	c, err := New(context.Background(), Config{UngatedWriter: true, AccessKey: "fake", SecretKey: "fake", Region: "auto", Bucket: "stoarama", Endpoint: server.URL})
	if err != nil {
		t.Fatal(err)
	}
	ctx := context.Background()
	for _, keys := range [][]string{nil, {}, {"managed/a.mp4"}} {
		if err := c.DeleteObjects(ctx, keys); !errors.Is(err, ErrLegacyDeleteRetired) {
			t.Fatal(err)
		}
		if _, err := c.DeleteObjectsEach(ctx, keys); !errors.Is(err, ErrLegacyDeleteRetired) {
			t.Fatal(err)
		}
	}
	if err := c.DeleteObject(ctx, "managed/a.mp4"); !errors.Is(err, ErrLegacyDeleteRetired) {
		t.Fatal(err)
	}
	if err := c.DeleteObjectExact(ctx, "managed/a.mp4", "etag"); !errors.Is(err, ErrLegacyDeleteRetired) {
		t.Fatal(err)
	}
	for _, authority := range []*stitchproof.Authority{nil, new(stitchproof.Authority)} {
		if err := c.DeleteObjectOnce(ctx, "managed/a.mp4", authority); !errors.Is(err, ErrR2DeleteHeld) {
			t.Fatalf("missing/zero authority accepted: %v", err)
		}
	}
	if calls.Load() != 0 {
		t.Fatalf("unauthorized wire requests=%d", calls.Load())
	}
}

// The single-attempt retirement boundary is held too: even a fully wired
// authority sends nothing, so no DELETE can reach the provider.
func TestR2DeleteObjectOnceIsHeldBeforeAnyWireRequest(t *testing.T) {
	var calls atomic.Int32
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) { calls.Add(1); w.WriteHeader(204) }))
	defer server.Close()
	c, err := New(context.Background(), Config{UngatedWriter: true, AccessKey: "fake", SecretKey: "fake", Region: "auto", Bucket: "stoarama", Endpoint: server.URL})
	if err != nil {
		t.Fatal(err)
	}
	if err := c.DeleteObjectOnce(context.Background(), "managed/a.mp4", new(stitchproof.Authority)); !errors.Is(err, ErrR2DeleteHeld) {
		t.Fatalf("single-attempt delete was not held: %v", err)
	}
	if calls.Load() != 0 {
		t.Fatalf("held single-attempt delete reached the provider: %d requests", calls.Load())
	}
}

func TestR2HeadRefusingRedirectNeverFollows(t *testing.T) {
	var calls atomic.Int32
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		calls.Add(1)
		if r.URL.Path == "/bucket/managed/a.mp4" {
			w.Header().Set("Location", "/bucket/managed/b.mp4")
			w.WriteHeader(http.StatusTemporaryRedirect)
			return
		}
		w.Header().Set("ETag", `"`+strings.Repeat("a", 32)+`"`)
		w.Header().Set("Content-Length", "3")
	}))
	defer server.Close()
	client, err := New(context.Background(), Config{UngatedWriter: true, AccessKey: "key", SecretKey: "secret", Region: "auto", Bucket: "bucket", Endpoint: server.URL})
	if err != nil {
		t.Fatal(err)
	}
	head, err := client.HeadRefusingRedirect(context.Background(), "managed/a.mp4")
	if err == nil || calls.Load() != 1 {
		t.Fatalf("delete-authority HEAD followed a redirect: %v calls=%d", err, calls.Load())
	}
	if head.ETag != "" {
		t.Fatalf("a redirected HEAD answered an identity: %+v", head)
	}
	// The same key answers directly when the store does not redirect.
	calls.Store(0)
	head, err = client.HeadRefusingRedirect(context.Background(), "managed/b.mp4")
	if err != nil || calls.Load() != 1 || head.ETag != strings.Repeat("a", 32) || head.SizeBytes != 3 {
		t.Fatalf("direct HEAD: %+v err=%v calls=%d", head, err, calls.Load())
	}
}

func TestR2StitchTransportRefusesAtWireAndNeverRedirects(t *testing.T) {
	transport := retirementTransport{authority: new(stitchproof.Authority), bucket: "stoarama", endpoint: strings.Repeat("a", 64)}
	req, err := http.NewRequest(http.MethodDelete, "https://storage.example.test/stoarama/managed/a.mp4", nil)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := transport.RoundTrip(req); err == nil {
		t.Fatal("zero authority reached base transport")
	}
	if err := refuseRetirementRedirect(req, nil); err != http.ErrUseLastResponse {
		t.Fatal("wire DELETE may follow another key", err)
	}
}
