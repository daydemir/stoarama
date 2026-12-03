package r2

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"syscall"
	"time"

	awshttp "github.com/aws/aws-sdk-go-v2/aws/transport/http"
	smithyhttp "github.com/aws/smithy-go/transport/http"
	"sync/atomic"
	"testing"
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
