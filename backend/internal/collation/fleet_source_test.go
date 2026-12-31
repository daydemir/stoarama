package collation

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"os"
	"path/filepath"
	"reflect"
	"strings"
	"syscall"
	"testing"
	"time"

	"github.com/daydemir/stoarama/backend/internal/r2"
)

func fleetFixture(t *testing.T) (FleetLease, FleetMint) {
	t.Helper()
	contents := []byte("exact source")
	sum := sha256.Sum256(contents)
	c := Clip{ClipID: 1, RecordingID: 7, JobID: 1, Bucket: "stoarama", ObjectKey: "raw/one exact.mp4",
		SizeBytes: int64(len(contents)), SHA256: hex.EncodeToString(sum[:]), ETag: "source-etag"}
	id, _ := HourIDFor("recovery-test", 7, "2026-09-01", 1)
	host := strings.Repeat("a", 32) + ".r2.cloudflarestorage.com"
	l := FleetLease{Work: HourWork{BatchID: "recovery-test", HourID: id, RecordingID: 7, LocalDate: "2026-09-01",
		DeliveryHour: 1, Clips: []Clip{c}}, Host: host, Bucket: "stoarama",
		ExpiresAt: time.Now().Add(10 * time.Minute), Net: 1}
	client, err := r2.New(context.Background(), r2.Config{AccessKey: "synthetic-key", SecretKey: "synthetic-secret",
		Region: "auto", Bucket: l.Bucket, Endpoint: "https://" + host})
	if err != nil {
		t.Fatal("synthetic signer unavailable")
	}
	return l, func(ctx context.Context, c Clip, ttl time.Duration) (r2.PresignedRequest, error) {
		return client.PresignGetExactRequest(ctx, c.ObjectKey, c.ETag, "", ttl)
	}
}

func TestFleetExactGETGrant(t *testing.T) {
	l, mint := fleetFixture(t)
	if err := l.Validate(time.Now()); err != nil {
		t.Fatal(err)
	}
	c := l.Work.Clips[0]
	grant, err := mint(context.Background(), c, FleetGetTTL)
	if err != nil {
		t.Fatal("synthetic mint failed")
	}
	if _, err := validateFleetGrant(grant, l.Host, c, time.Now(), l.ExpiresAt); err != nil {
		// Only signed header names, never the URL, are useful diagnostics.
		u, _ := url.Parse(grant.URL)
		t.Fatalf("exact grant refused; signed headers=%q", u.Query().Get("X-Amz-SignedHeaders"))
	}
	for _, tc := range []struct {
		name   string
		change func(*r2.PresignedRequest)
	}{
		{"PUT", func(g *r2.PresignedRequest) { g.Method = http.MethodPut }},
		{"other host", func(g *r2.PresignedRequest) { g.URL = strings.Replace(g.URL, l.Host, "foreign.invalid", 1) }},
		{"other key", func(g *r2.PresignedRequest) {
			g.URL = strings.Replace(g.URL, "raw/one%20exact.mp4", "raw/other.mp4", 1)
		}},
		{"too long", func(g *r2.PresignedRequest) {
			g.URL = strings.Replace(g.URL, "X-Amz-Expires=120", "X-Amz-Expires=181", 1)
		}},
		{"overflow", func(g *r2.PresignedRequest) {
			g.URL = strings.Replace(g.URL, "X-Amz-Expires=120", "X-Amz-Expires=9223372036854775807", 1)
		}},
		{"other etag", func(g *r2.PresignedRequest) { g.Headers.Set("If-Match", `"wrong"`) }},
		{"extra header", func(g *r2.PresignedRequest) { g.Headers.Set("Authorization", "synthetic-forbidden") }},
	} {
		t.Run(tc.name, func(t *testing.T) {
			g := grant
			g.Headers = grant.Headers.Clone()
			tc.change(&g)
			if _, err := validateFleetGrant(g, l.Host, c, time.Now(), l.ExpiresAt); err == nil {
				t.Fatal("invalid grant accepted")
			}
		})
	}
	if _, err := validateFleetGrant(grant, l.Host, c, time.Now().Add(4*time.Minute), l.ExpiresAt); err == nil {
		t.Fatal("expired grant accepted")
	}
}

type fleetRoundTrip func(*http.Request) (*http.Response, error)

func (f fleetRoundTrip) RoundTrip(r *http.Request) (*http.Response, error) { return f(r) }

func fleetResponse(req *http.Request, status int, body string) *http.Response {
	return &http.Response{StatusCode: status, Header: http.Header{"Etag": []string{`"source-etag"`}},
		Body: io.NopCloser(strings.NewReader(body)), ContentLength: int64(len(body)), Request: req}
}

func TestFleetReadClassesAndRedaction(t *testing.T) {
	l, mint := fleetFixture(t)
	c := l.Work.Clips[0]
	g, err := mint(context.Background(), c, FleetGetTTL)
	if err != nil {
		t.Fatal("mint failed")
	}
	for _, tc := range []struct {
		name   string
		status int
		body   string
		err    error
		want   FleetClass
	}{
		{"exact", 200, "exact source", nil, FleetOK},
		{"wrong hash", 200, "bad!! source", nil, FleetIdentity},
		{"wrong size", 200, "short", nil, FleetIdentity},
		{"403", 403, "", nil, Fleet403},
		{"404", 404, "", nil, Fleet404},
		{"412", 412, "", nil, FleetOther},
		{"503", 503, "", nil, FleetHTTP5xx},
		{"reset", 0, "", &url.Error{Op: "Get", URL: "sensitive-query-sentinel", Err: syscall.ECONNRESET}, FleetReset},
		{"timeout", 0, "", &url.Error{Op: "Get", URL: "sensitive-query-sentinel", Err: context.DeadlineExceeded}, FleetTimeout},
		{"other", 0, "", errors.New("sensitive-query-sentinel"), FleetOther},
		{"redirect", 302, "", nil, FleetRedirect},
	} {
		t.Run(tc.name, func(t *testing.T) {
			count := 0
			s := NewFleetSourceStore(l, nil, nil, t.TempDir())
			s.client.Transport = fleetRoundTrip(func(req *http.Request) (*http.Response, error) {
				count++
				if req.Method != http.MethodGet || req.URL.Host != l.Host || req.Header.Get("If-Match") != `"source-etag"` {
					t.Fatal("request identity differs")
				}
				if tc.err != nil {
					return nil, tc.err
				}
				r := fleetResponse(req, tc.status, tc.body)
				if tc.status == 302 {
					r.Header.Set("Location", "https://foreign.invalid/secret")
				}
				return r, nil
			})
			dst := filepath.Join(t.TempDir(), "clip")
			if got := s.fetch(context.Background(), c, dst, g); got != tc.want {
				t.Fatalf("got %q want %q", got, tc.want)
			}
			if count != 1 {
				t.Fatal("unexpected request/redirect")
			}
			_, err := os.Stat(dst)
			if (tc.want == FleetOK) != (err == nil) {
				t.Fatal("partial file retained or exact file absent")
			}
		})
	}
	// An existing scratch file must never be overwritten or removed.
	s := NewFleetSourceStore(l, nil, nil, t.TempDir())
	s.client.Transport = fleetRoundTrip(func(req *http.Request) (*http.Response, error) { return fleetResponse(req, 200, "exact source"), nil })
	dst := filepath.Join(t.TempDir(), "existing")
	if err := os.WriteFile(dst, []byte("owned elsewhere"), 0o600); err != nil {
		t.Fatal(err)
	}
	if got := s.fetch(context.Background(), c, dst, g); got != FleetOther {
		t.Fatal("existing file accepted")
	}
	if b, _ := os.ReadFile(dst); string(b) != "owned elsewhere" {
		t.Fatal("existing file altered")
	}
}

func TestFleetPipeTransientThenExact(t *testing.T) {
	l, mint := fleetFixture(t)
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	toWorkerR, toWorkerW := io.Pipe()
	fromWorkerR, fromWorkerW := io.Pipe()
	defer toWorkerR.Close()
	defer fromWorkerW.Close()
	type result struct {
		r      FleetBuildResult
		err    error
		events []FleetAuditEvent
	}
	done := make(chan result, 1)
	go func() {
		defer toWorkerW.Close()
		defer fromWorkerR.Close()
		var events []FleetAuditEvent
		r, err := ServeFleetSources(ctx, fromWorkerR, toWorkerW, l, mint, func(context.Context) error { return nil }, time.Now, func(e FleetAuditEvent) { events = append(events, e) })
		done <- result{r, err, events}
	}()
	var got FleetLease
	if err := ReadFleetFrame(toWorkerR, &got); err != nil {
		t.Fatal(err)
	}
	s := NewFleetSourceStore(got, toWorkerR, fromWorkerW, t.TempDir())
	calls := 0
	s.client.Transport = fleetRoundTrip(func(req *http.Request) (*http.Response, error) {
		calls++
		if calls == 1 {
			return fleetResponse(req, 503, ""), nil
		}
		return fleetResponse(req, 200, "exact source"), nil
	})
	dst := filepath.Join(t.TempDir(), "clip")
	if n, h, err := s.Download(ctx, l.Work.Clips[0], dst); err != nil || n != l.Work.Clips[0].SizeBytes || h != l.Work.Clips[0].SHA256 {
		t.Fatal("fleet exact retry failed")
	}
	if err := s.Built(strings.Repeat("b", 64)); err != nil {
		t.Fatal(err)
	}
	res := <-done
	if res.err != nil || calls != 2 || !reflect.DeepEqual(res.r.VerifiedClipIDs, []int64{1}) || len(res.events) != 4 {
		t.Fatal("fleet broker result differs")
	}
	if res.events[1].Class != FleetHTTP5xx || res.events[3].Class != FleetOK {
		t.Fatal("typed attempt history differs")
	}
	b, _ := json.Marshal(res.events)
	if strings.Contains(string(b), "X-Amz") || strings.Contains(string(b), "synthetic-key") {
		t.Fatal("capability leaked to audit")
	}
}

func TestFleetBrokerRefusesBadRequests(t *testing.T) {
	l, mint := fleetFixture(t)
	for _, tc := range []struct {
		name   string
		frames []fleetMessage
		issued int
	}{
		{"unknown clip", []fleetMessage{{Kind: fleetRequest, ClipID: 99, Attempt: 1}}, 0},
		{"attempt skip", []fleetMessage{{Kind: fleetRequest, ClipID: 1, Attempt: 2}}, 0},
		{"outstanding replay", []fleetMessage{{Kind: fleetRequest, ClipID: 1, Attempt: 1}, {Kind: fleetRequest, ClipID: 1, Attempt: 2}}, 1},
		{"success replay", []fleetMessage{{Kind: fleetRequest, ClipID: 1, Attempt: 1}, {Kind: fleetFinish, ClipID: 1, Attempt: 1, Class: FleetOK}, {Kind: fleetRequest, ClipID: 1, Attempt: 2}}, 1},
		{"identity terminal", []fleetMessage{{Kind: fleetRequest, ClipID: 1, Attempt: 1}, {Kind: fleetFinish, ClipID: 1, Attempt: 1, Class: FleetIdentity}, {Kind: fleetRequest, ClipID: 1, Attempt: 2}}, 1},
		{"exhausted", []fleetMessage{{Kind: fleetRequest, ClipID: 1, Attempt: 1}, {Kind: fleetFinish, ClipID: 1, Attempt: 1, Class: FleetTimeout}, {Kind: fleetRequest, ClipID: 1, Attempt: 2}, {Kind: fleetFinish, ClipID: 1, Attempt: 2, Class: FleetHTTP5xx}, {Kind: fleetRequest, ClipID: 1, Attempt: 3}}, 2},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var in, out bytes.Buffer
			for _, m := range tc.frames {
				if err := WriteFleetFrame(&in, m); err != nil {
					t.Fatal(err)
				}
			}
			count := 0
			_, err := ServeFleetSources(context.Background(), &in, &out, l, func(ctx context.Context, c Clip, ttl time.Duration) (r2.PresignedRequest, error) {
				count++
				return mint(ctx, c, ttl)
			}, func(context.Context) error { return nil }, time.Now, func(FleetAuditEvent) {})
			if err == nil || count != tc.issued {
				t.Fatalf("refusal differs: got %d", count)
			}
		})
	}
	var in, out bytes.Buffer
	_ = WriteFleetFrame(&in, fleetMessage{Kind: fleetRequest, ClipID: 1, Attempt: 1})
	calls := 0
	_, err := ServeFleetSources(context.Background(), &in, &out, l, func(ctx context.Context, c Clip, ttl time.Duration) (r2.PresignedRequest, error) {
		calls++
		return mint(ctx, c, ttl)
	}, func(context.Context) error { return errors.New("sealed") }, time.Now, func(FleetAuditEvent) {})
	if err == nil || calls != 0 {
		t.Fatal("sealed broker signed")
	}
	var raw bytes.Buffer
	_ = WriteFleetFrame(&raw, map[string]any{"kind": "get", "clip_id": 1, "attempt": 1, "unapproved_url": "sensitive-query-sentinel"})
	var m fleetMessage
	if err := ReadFleetFrame(&raw, &m); err == nil || strings.Contains(err.Error(), "sensitive-query-sentinel") {
		t.Fatal("malformed frame accepted or raw text leaked")
	}
}

func TestFleetLeaseOrdinalsPreserveGateAndSeam(t *testing.T) {
	a, b, am, bm := baseClips()
	for _, aToken := range []string{"", "private-token-A", "private-token-B"} {
		for _, bToken := range []string{"", "private-token-A", "private-token-B"} {
			t.Run(fmt.Sprintf("%d-%d-%t", len(aToken), len(bToken), aToken == bToken), func(t *testing.T) {
				a.CaptureLeaseToken, b.CaptureLeaseToken = aToken, bToken
				raw := []Clip{a, b}
				redacted, err := FleetLeaseClips(raw)
				if err != nil {
					t.Fatal(err)
				}
				p := DefaultSeamPolicy()
				if MetadataGate(p, a, b, am, bm) != MetadataGate(p, redacted[0], redacted[1], am, bm) {
					t.Fatal("gate differs")
				}
				evidence := MatchEvidence{Verdict: MatchContinuous}
				if !reflect.DeepEqual(DecideSeam(p, a, b, am, bm, &evidence), DecideSeam(p, redacted[0], redacted[1], am, bm, &evidence)) {
					t.Fatal("seam differs")
				}
				data, _ := json.Marshal(redacted)
				if strings.Contains(string(data), "private-token") || strings.Contains(string(data), "capture_lease_token") {
					t.Fatal("raw token leaked")
				}
			})
		}
	}
	c := []Clip{a, b, a, b}
	c[0].CaptureLeaseToken = "A"
	c[1].CaptureLeaseToken = "B"
	c[2].CaptureLeaseToken = "A"
	c[3].CaptureLeaseToken = ""
	got, err := FleetLeaseClips(c)
	if err != nil {
		t.Fatal(err)
	}
	if got[0].CaptureLeaseOrdinal != 1 || got[1].CaptureLeaseOrdinal != 2 || got[2].CaptureLeaseOrdinal != 1 || got[3].CaptureLeaseOrdinal != 0 {
		t.Fatal("ordinal order differs")
	}
}

func TestFleetReadBenchmarkExactNoMediaFile(t *testing.T) {
	l, mint := fleetFixture(t)
	l.ReadBenchmark = true
	c := l.Work.Clips[0]
	g, err := mint(context.Background(), c, FleetGetTTL)
	if err != nil {
		t.Fatal(err)
	}
	s := NewFleetSourceStore(l, nil, nil, "")
	for _, tc := range []struct {
		body string
		want FleetClass
	}{{"exact source", FleetOK}, {"wrong source", FleetIdentity}} {
		s.client.Transport = fleetRoundTrip(func(req *http.Request) (*http.Response, error) { return fleetResponse(req, 200, tc.body), nil })
		if got := s.fetch(context.Background(), c, "", g); got != tc.want {
			t.Fatalf("class=%v want=%v", got, tc.want)
		}
	}
	// The benchmark cannot accept a file destination.
	if _, _, err := s.Download(context.Background(), c, filepath.Join(t.TempDir(), "media")); err == nil {
		t.Fatal("benchmark accepted file destination")
	}
	// A terminal benchmark report requires every exact clip and the complete
	// byte count, and cannot be mistaken for a publishable build.
	for _, tc := range []struct {
		name     string
		measure  bool
		messages []fleetMessage
		ok       bool
	}{
		{"exact", true, []fleetMessage{{Kind: fleetRequest, ClipID: 1, Attempt: 1}, {Kind: fleetFinish, ClipID: 1, Attempt: 1, Class: FleetOK, Bytes: c.SizeBytes, StartedNS: 1, ElapsedNS: 1}, {Kind: fleetMeasured, Bytes: c.SizeBytes, ElapsedNS: 1}}, true},
		{"incomplete", true, []fleetMessage{{Kind: fleetMeasured, Bytes: c.SizeBytes, ElapsedNS: 1}}, false},
		{"wrong byte count", true, []fleetMessage{{Kind: fleetRequest, ClipID: 1, Attempt: 1}, {Kind: fleetFinish, ClipID: 1, Attempt: 1, Class: FleetOK, Bytes: c.SizeBytes + 1, StartedNS: 1, ElapsedNS: 1}}, false},
		{"fake build", true, []fleetMessage{{Kind: fleetBuilt, ManifestSHA: strings.Repeat("a", 64)}}, false},
		{"build refuses measurement", false, []fleetMessage{{Kind: fleetMeasured, Bytes: c.SizeBytes, ElapsedNS: 1}}, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			lease := l
			lease.ReadBenchmark = tc.measure
			var frames, out bytes.Buffer
			for _, m := range tc.messages {
				if err := WriteFleetFrame(&frames, m); err != nil {
					t.Fatal(err)
				}
			}
			result, err := ServeFleetSources(context.Background(), &frames, &out, lease, mint, func(context.Context) error { return nil }, time.Now, func(FleetAuditEvent) {})
			if (err == nil) != tc.ok {
				t.Fatalf("result refusal differs: %v", err)
			}
			if tc.ok && (result.ManifestSHA != "" || result.ReadMeasurement == nil || result.ReadMeasurement.Bytes != c.SizeBytes || len(result.VerifiedClipIDs) != 1) {
				t.Fatal("measurement not exact")
			}
		})
	}
}
