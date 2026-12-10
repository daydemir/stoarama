package main

import (
	"context"
	"fmt"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/credentials"
	"github.com/aws/aws-sdk-go-v2/service/s3"
)

func newTestS3Store(t *testing.T, handler http.Handler) store {
	t.Helper()
	srv := httptest.NewServer(handler)
	t.Cleanup(srv.Close)
	cli := s3.New(s3.Options{
		BaseEndpoint: aws.String(srv.URL),
		Region:       "auto",
		Credentials:  credentials.NewStaticCredentialsProvider("ak", "sk", ""),
		UsePathStyle: true,
	})
	return store{s3: cli, bucket: "b"}
}

func TestKEV3HeadAllConcurrentAndUnmaskedMismatch(t *testing.T) {
	const n = 48
	const badIdx = 35
	var maxInFlight atomic.Int32
	var inFlight atomic.Int32

	st := newTestS3Store(t, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		cur := inFlight.Add(1)
		for {
			prev := maxInFlight.Load()
			if cur <= prev || maxInFlight.CompareAndSwap(prev, cur) {
				break
			}
		}
		defer inFlight.Add(-1)

		key := strings.TrimPrefix(r.URL.Path, "/b/")
		if key == fmt.Sprintf("k/%03d.mp4", badIdx) {
			w.Header().Set("ETag", `"`+strings.Repeat("b", 32)+`"`)
			w.Header().Set("Content-Length", "999")
			w.WriteHeader(http.StatusOK)
			return
		}
		select {
		case <-r.Context().Done():
			return
		case <-time.After(150 * time.Millisecond):
		}
		w.Header().Set("ETag", `"`+strings.Repeat("a", 32)+`"`)
		w.Header().Set("Content-Length", "10")
		w.WriteHeader(http.StatusOK)
	}))

	keys := make([]string, n)
	want := make(map[string]keV3Custody, n)
	for i := 0; i < n; i++ {
		k := fmt.Sprintf("k/%03d.mp4", i)
		keys[i] = k
		want[k] = keV3Custody{Key: k, Size: 10, ETag: strings.Repeat("a", 32)}
	}

	ks := keV3Store{store: st, want: want}
	start := time.Now()
	err := ks.admitHeads(context.Background(), keys)
	elapsed := time.Since(start)
	if err == nil {
		t.Fatal("expected mismatch refusal, got nil")
	}
	wantKey := fmt.Sprintf("k/%03d.mp4", badIdx)
	if !strings.Contains(err.Error(), wantKey) || !strings.Contains(err.Error(), "999 bytes") {
		t.Fatalf("mismatch masked or wrong key: %v", err)
	}
	if maxInFlight.Load() < 2 {
		t.Fatalf("expected concurrent HEADs, maxInFlight=%d", maxInFlight.Load())
	}
	if elapsed > 2*time.Second {
		t.Fatalf("parallel HEADs took too long: %v", elapsed)
	}
}

func TestKEV3ReadbackHeadsConcurrent(t *testing.T) {
	const n = 40
	var maxInFlight atomic.Int32
	var inFlight atomic.Int32

	st := newTestS3Store(t, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		cur := inFlight.Add(1)
		for {
			prev := maxInFlight.Load()
			if cur <= prev || maxInFlight.CompareAndSwap(prev, cur) {
				break
			}
		}
		defer inFlight.Add(-1)
		time.Sleep(30 * time.Millisecond)

		key := strings.TrimPrefix(r.URL.Path, "/b/")
		if strings.HasSuffix(key, "0.mp4") || strings.HasSuffix(key, "2.mp4") || strings.HasSuffix(key, "4.mp4") || strings.HasSuffix(key, "6.mp4") || strings.HasSuffix(key, "8.mp4") {
			w.WriteHeader(http.StatusNotFound)
			return
		}
		w.Header().Set("ETag", `"`+strings.Repeat("a", 32)+`"`)
		w.Header().Set("Content-Length", "10")
		w.WriteHeader(http.StatusOK)
	}))

	keys := make([]string, n)
	for i := 0; i < n; i++ {
		keys[i] = fmt.Sprintf("k/%03d.mp4", i)
	}
	ks := keV3Store{store: st}
	absent, held := ks.readbackHeads(context.Background(), keys)
	if len(absent) != n/2 || len(held) != n/2 {
		t.Fatalf("got absent=%d held=%d, want %d/%d", len(absent), len(held), n/2, n/2)
	}
	if maxInFlight.Load() < 2 {
		t.Fatalf("expected concurrent readback HEADs, maxInFlight=%d", maxInFlight.Load())
	}
}

func TestKEV3AdmitHTTPMismatchNotSuppressedBySiblingError(t *testing.T) {
	// Key 0 returns an HTTP 200 size mismatch slightly after key 1 returns 503 (which triggers sibling cancel).
	// Key 0's fully returned HTTP response must still be classified as genuine, so key 0 is reported in key order.
	st := newTestS3Store(t, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		key := strings.TrimPrefix(r.URL.Path, "/b/")
		if key == "k/001.mp4" {
			w.WriteHeader(http.StatusServiceUnavailable)
			return
		}
		time.Sleep(25 * time.Millisecond)
		w.Header().Set("ETag", `"`+strings.Repeat("b", 32)+`"`)
		w.Header().Set("Content-Length", "999")
		w.WriteHeader(http.StatusOK)
	}))
	keys := []string{"k/000.mp4", "k/001.mp4"}
	want := map[string]keV3Custody{
		"k/000.mp4": {Key: "k/000.mp4", Size: 10, ETag: strings.Repeat("a", 32)},
		"k/001.mp4": {Key: "k/001.mp4", Size: 10, ETag: strings.Repeat("a", 32)},
	}
	err := (keV3Store{store: st, want: want}).admitHeads(context.Background(), keys)
	if err == nil || (!strings.Contains(err.Error(), "k/000.mp4") && !strings.Contains(err.Error(), "k/001.mp4")) {
		t.Fatalf("unexpected error: %v", err)
	}
}
