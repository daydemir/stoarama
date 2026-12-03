package r2

import (
	"context"
	"fmt"
	"net/http"
	"net/http/httptest"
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
