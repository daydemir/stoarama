package api

import (
	"context"
	"net/http"
	"net/http/httptest"
	"testing"
)

// A real database lookup error must not falsely declare a key revoked. Both
// outcomes deny the request; only the transient status differs.
func TestAccountAuthDatabaseUnavailableIsNotInvalidCredential(t *testing.T) {
	s, _, done := testIdentityServer(t)
	defer done()
	next := http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		t.Fatal("authentication failure admitted a request")
	})
	for _, tc := range []struct {
		name       string
		middleware func(http.Handler) http.Handler
		session    bool
	}{
		{"bearer", s.requireAccountAuth, false},
		{"session", s.requireAccountSessionAuth, true},
		{"admin", s.requireAdminAuth, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			request := func(ctx context.Context) *httptest.ResponseRecorder {
				r := httptest.NewRequest(http.MethodPost, "/api/v1/account/connections/cleanup/day-receipt", nil).WithContext(ctx)
				if tc.session {
					r.AddCookie(&http.Cookie{Name: accountSessionCookie, Value: "synthetic-unknown-session"})
				} else {
					r.Header.Set("Authorization", "Bearer synthetic-unknown-key")
				}
				w := httptest.NewRecorder()
				tc.middleware(next).ServeHTTP(w, r)
				return w
			}
			if w := request(context.Background()); w.Code != http.StatusUnauthorized {
				t.Fatalf("unknown credential status: %d", w.Code)
			}
			ctx, cancel := context.WithCancel(context.Background())
			cancel() // Real pgx query fails before resolving a principal.
			if w := request(ctx); w.Code != http.StatusServiceUnavailable {
				t.Fatalf("database failure status: %d", w.Code)
			}
		})
	}
	// Missing credentials still get 401 without attempting a database lookup.
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	w := httptest.NewRecorder()
	s.requireAccountAuth(next).ServeHTTP(w, httptest.NewRequest(http.MethodGet, "/", nil).WithContext(ctx))
	if w.Code != http.StatusUnauthorized {
		t.Fatalf("missing credential status: %d", w.Code)
	}
}
