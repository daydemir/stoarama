package r2

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"net/http"
	"net/http/httptest"
	"slices"
	"strings"
	"sync"
	"testing"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/s3"
)

func TestCollationRecoveryProfilePreservesExactChecks(t *testing.T) {
	body := "joined-media"
	sum := sha256.Sum256([]byte(body))
	sha := hex.EncodeToString(sum[:])
	size := int64(len(body))
	var mu sync.Mutex
	var requests []string
	present := false
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		mu.Lock()
		defer mu.Unlock()
		requests = append(requests, r.Method)
		switch r.Method {
		case http.MethodHead:
			if !present {
				w.WriteHeader(http.StatusNotFound)
				return
			}
			w.Header().Set("Content-Length", "12")
			w.Header().Set("ETag", `"etag-1"`)
		case http.MethodPut:
			if present || r.Header.Get("If-None-Match") != "*" {
				t.Error("PUT not create-only")
				w.WriteHeader(http.StatusPreconditionFailed)
				return
			}
			present = true
			w.Header().Set("ETag", `"etag-1"`)
		case http.MethodGet:
			if r.Header.Get("If-Match") != `"etag-1"` {
				t.Error("GET not generation-bound")
				w.WriteHeader(http.StatusPreconditionFailed)
				return
			}
			_, _ = w.Write([]byte(body))
		default:
			t.Error("unexpected request")
		}
	}))
	defer server.Close()
	ctx := context.Background()
	client, err := New(ctx, Config{AccessKey: "key", SecretKey: "secret", Bucket: "bucket", Endpoint: server.URL})
	if err != nil {
		t.Fatal(err)
	}
	var phases []CollationRecoveryTiming
	bound := client.WithCollationRecoveryProfile(func(p CollationRecoveryTiming) {
		phases = append(phases, p)
	}).ForCollationRecovery("exact-hour")
	if client.collationProfile != nil || client.collationRecoveryHourID != "" {
		t.Fatal("binding mutated the original client")
	}
	in := &s3.PutObjectInput{Bucket: aws.String("bucket"), Key: aws.String("joined/x.mp4"),
		Body: strings.NewReader(body), ContentLength: aws.Int64(size), IfNoneMatch: aws.String("*")}
	created, sent, err := bound.headThenPut(ctx, in, 123, size)
	if err != nil || !created || !sent {
		t.Fatalf("create=%v sent=%v err=%v", created, sent, err)
	}
	if _, err := bound.readBackExactProfiled(ctx, *in.Key, size, sha, 123); err != nil {
		t.Fatal(err)
	}
	// Existing content with an unequal SHA still cannot pass readback.
	created, sent, err = bound.headThenPut(ctx, in, 124, size)
	if err != nil || created || sent {
		t.Fatalf("existing create=%v sent=%v err=%v", created, sent, err)
	}
	if _, err := bound.readBackExactProfiled(ctx, *in.Key, size, strings.Repeat("1", 64), 124); !errors.Is(err, errImmutableMismatch) {
		t.Fatalf("mismatch err=%v", err)
	}
	mu.Lock()
	defer mu.Unlock()
	if want := []string{"HEAD", "PUT", "HEAD", "GET", "HEAD", "HEAD", "GET"}; !slices.Equal(requests, want) {
		t.Fatalf("requests=%v want=%v", requests, want)
	}
	want := []CollationRecoveryPhase{CollationPrePutHead, CollationPut, CollationReadbackHead, CollationReadbackBody, CollationPrePutHead, CollationReadbackHead, CollationReadbackBody}
	if len(phases) != len(want) {
		t.Fatalf("phases=%+v", phases)
	}
	for i, p := range phases {
		id := int64(123)
		if i >= 4 {
			id++
		}
		if p.Phase != want[i] || p.HourID != "exact-hour" || p.OperationID != id || p.SizeBytes != size ||
			p.StartedAt.IsZero() || p.Elapsed <= 0 || p.OK != (i != len(want)-1) {
			t.Fatalf("phase %d: %+v", i, p)
		}
	}
}
