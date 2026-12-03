package r2

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"sync/atomic"
	"syscall"
	"testing"
	"time"

	awshttp "github.com/aws/aws-sdk-go-v2/aws/transport/http"
	smithyhttp "github.com/aws/smithy-go/transport/http"
)

func TestExactRepairReadRefusesSameAuthorityRedirect(t *testing.T) {
	var target atomic.Int32
	server := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == "/stoarama/foreign" {
			target.Add(1)
			w.WriteHeader(http.StatusOK)
			return
		}
		if r.URL.Path == "/stoarama/head-redirect" || r.Method == http.MethodGet {
			http.Redirect(w, r, "/stoarama/foreign", http.StatusTemporaryRedirect)
			return
		}
		w.Header().Set("ETag", `"fixture"`)
		w.Header().Set("Content-Length", "8")
		w.WriteHeader(http.StatusOK)
	}))
	defer server.Close()
	c, err := New(context.Background(), Config{AccessKey: "fixture", SecretKey: "fixture", Bucket: "stoarama", Endpoint: server.URL})
	if err != nil {
		t.Fatal(err)
	}
	// Trust only the synthetic test TLS server. Production uses its original
	// credential-bound transport; the scoped client never follows redirects.
	c.deleteTransport = server.Client().Transport
	for _, key := range []string{"head-redirect", "get-redirect"} {
		if rc, err := c.OpenExactRepairSource(context.Background(), key, 8); err == nil {
			rc.Close()
			t.Fatal("redirected source accepted", key)
		}
		if _, err := c.strictRepairClient().readBackExact(context.Background(), key, 8, fmt.Sprintf("%064x", 1)); err == nil {
			t.Fatal("redirected readback accepted", key)
		}
	}
	if n := target.Load(); n != 0 {
		t.Fatal("redirect target was contacted", n)
	}
}

func TestExactRepairPutFailureClasses(t *testing.T) {
	response := func(status int) error {
		return &awshttp.ResponseError{ResponseError: &smithyhttp.ResponseError{Response: &smithyhttp.Response{Response: &http.Response{StatusCode: status}}, Err: errors.New("synthetic provider diagnostic")}}
	}
	for _, tc := range []struct {
		err  error
		want repairPutClass
	}{
		{nil, repairPutOK},
		{fmt.Errorf("wrapped: %w", context.DeadlineExceeded), repairPutTimeout},
		{fmt.Errorf("wrapped: %w", syscall.ECONNRESET), repairPutConnectionReset},
		{response(412), repairPutHTTP412},
		{response(503), repairPutHTTP5xx},
		{response(403), repairPutHTTP4xx},
		{response(307), repairPutOther},
		{errors.New("PreconditionFailed"), repairPutOther},
	} {
		if got := classifyRepairPut(tc.err); got != tc.want {
			t.Fatalf("class %s want %s", got, tc.want)
		}
	}
	if RepairRecoveryPutBudget <= repairMaxAttempts*(repairAttemptTimeout+2*repairReadbackTimeout)+5*time.Second {
		t.Fatal("outer budget cannot contain three bounded attempts and checks")
	}
}

func TestExactRepairVerificationReadRetries(t *testing.T) {
	digest := sha256.Sum256([]byte("repaired"))
	wantSHA := hex.EncodeToString(digest[:])
	for _, tc := range []struct {
		name                  string
		headStatus, getStatus []int
		body                  string
		wantHead, wantGet     int
		ok, absent            bool
	}{
		{name: "transient HEAD then exact", headStatus: []int{503, 200}, wantHead: 2, wantGet: 1, ok: true},
		{name: "transient GET then same pinned generation", getStatus: []int{503, 200}, wantHead: 1, wantGet: 2, ok: true},
		{name: "HEAD exhausted", headStatus: []int{503, 503, 503}, wantHead: 3},
		{name: "GET exhausted", getStatus: []int{503, 503, 503}, wantHead: 1, wantGet: 3},
		{name: "present hash mismatch", body: "foreign!", wantHead: 1, wantGet: 1},
		{name: "present size mismatch", body: "short", wantHead: 1},
		{name: "GET 404 is not absent", getStatus: []int{404}, wantHead: 1, wantGet: 1},
		{name: "GET changed identity", getStatus: []int{412}, wantHead: 1, wantGet: 1},
		{name: "HEAD denied", headStatus: []int{403}, wantHead: 1},
		{name: "GET denied", getStatus: []int{403}, wantHead: 1, wantGet: 1},
		{name: "HEAD redirect", headStatus: []int{307}, wantHead: 1},
		{name: "GET redirect", getStatus: []int{307}, wantHead: 1, wantGet: 1},
		{name: "fresh HEAD absent after transient", headStatus: []int{503, 404}, wantHead: 2, ok: true, absent: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var heads, gets, puts, foreign atomic.Int32
			statusAt := func(list []int, n int) int {
				if n <= len(list) {
					return list[n-1]
				}
				return 200
			}
			server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				if r.URL.Path != "/stoarama/repaired" {
					foreign.Add(1)
					w.WriteHeader(http.StatusNotFound)
					return
				}
				status := 200
				switch r.Method {
				case http.MethodHead:
					status = statusAt(tc.headStatus, int(heads.Add(1)))
				case http.MethodGet:
					status = statusAt(tc.getStatus, int(gets.Add(1)))
					if r.Header.Get("If-Match") != `"pinned"` {
						t.Error("GET lost exact ETag pin")
					}
				case http.MethodPut:
					puts.Add(1)
					w.WriteHeader(http.StatusInternalServerError)
					return
				default:
					t.Error("unexpected request")
					w.WriteHeader(http.StatusInternalServerError)
					return
				}
				if status == 307 {
					http.Redirect(w, r, "/stoarama/foreign", http.StatusTemporaryRedirect)
					return
				}
				if status != 200 {
					w.WriteHeader(status)
					return
				}
				body := tc.body
				if body == "" {
					body = "repaired"
				}
				w.Header().Set("ETag", `"pinned"`)
				w.Header().Set("Content-Length", fmt.Sprint(len(body)))
				if r.Method == http.MethodGet {
					_, _ = io.WriteString(w, body)
				}
			}))
			defer server.Close()
			c, err := New(context.Background(), Config{AccessKey: "fixture", SecretKey: "fixture", Bucket: "stoarama", Endpoint: server.URL})
			if err != nil {
				t.Fatal(err)
			}
			_, absent, err := c.strictRepairClient().repairDestinationExact(context.Background(), "repaired", 8, wantSHA, 1, 1)
			if (err == nil) != tc.ok || absent != tc.absent {
				t.Fatal("unexpected verification", absent, err)
			}
			if int(heads.Load()) != tc.wantHead || int(gets.Load()) != tc.wantGet || puts.Load() != 0 || foreign.Load() != 0 {
				t.Fatalf("request counts HEAD=%d GET=%d PUT=%d foreign=%d", heads.Load(), gets.Load(), puts.Load(), foreign.Load())
			}
		})
	}
}

func TestExactRepairVerificationClasses(t *testing.T) {
	response := func(status int) error {
		return &awshttp.ResponseError{ResponseError: &smithyhttp.ResponseError{Response: &smithyhttp.Response{Response: &http.Response{StatusCode: status}}, Err: errors.New("synthetic")}}
	}
	for _, tc := range []struct {
		phase repairVerifyPhase
		err   error
		want  repairVerifyClass
		retry bool
	}{
		{verifyHead, context.DeadlineExceeded, verifyTimeout, true},
		{verifyGet, fmt.Errorf("wrapped: %w", syscall.ECONNRESET), verifyConnectionReset, true},
		{verifyGet, response(503), verifyHTTP5xx, true},
		{verifyHead, response(404), verifyAbsent, false},
		{verifyGet, response(404), verifyGet404, false},
		{verifyGet, response(412), verifyChanged, false},
		{verifyHead, response(403), verifyHTTP403, false},
		{verifyGet, response(307), verifyRedirect, false},
		{verifyGet, fmt.Errorf("wrapped: %w", errImmutableMismatch), verifyMismatch, false},
		{verifyGet, errors.New("unknown"), verifyOther, false},
	} {
		got := classifyRepairVerification(tc.phase, tc.err)
		if got != tc.want || transientRepairVerification(got) != tc.retry {
			t.Fatalf("class %s want %s retry %t", got, tc.want, tc.retry)
		}
	}
	if repairVerifyAttempts != 3 || repairVerifyBudget > 5*time.Minute {
		t.Fatal("verification budget is not bounded")
	}
}
