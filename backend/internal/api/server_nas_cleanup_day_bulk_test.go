package api

import (
	"bytes"
	"context"
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/go-chi/chi/v5"
)

func TestNASCleanupDayOperatorDeadline(t *testing.T) {
	for _, tc := range []struct {
		name   string
		budget time.Duration
		work   time.Duration
		status int
	}{
		{"long operator call beyond ordinary write deadline", 2 * time.Second, 250 * time.Millisecond, 200},
		{"bounded operator context expires before response deadline", 100 * time.Millisecond, time.Second, 503},
	} {
		t.Run(tc.name, func(t *testing.T) {
			handler := nasCleanupDayDeadline(func(w http.ResponseWriter, r *http.Request) {
				select {
				case <-time.After(tc.work):
					w.WriteHeader(200)
					_, _ = io.WriteString(w, "committed")
				case <-r.Context().Done():
					http.Error(w, "transaction stopped", 503)
				}
			}, tc.budget, time.Second)
			srv := httptest.NewUnstartedServer(handler)
			srv.Config.WriteTimeout = 30 * time.Millisecond
			srv.Start()
			defer srv.Close()
			resp, err := srv.Client().Post(srv.URL, "application/json", strings.NewReader("{}"))
			if err != nil {
				t.Fatal(err)
			}
			defer resp.Body.Close()
			body, err := io.ReadAll(resp.Body)
			if err != nil || resp.StatusCode != tc.status || (tc.status == 200 && string(body) != "committed") {
				t.Fatalf("status %d body %q err %v", resp.StatusCode, body, err)
			}
		})
	}
}

// Exercise the actual service handler over HTTP with a tiny ordinary write
// deadline, rather than only a recorder that cannot enforce deadlines.
func dayDeadlineCall(t *testing.T, h http.HandlerFunc, id string, body any, budget time.Duration) *httptest.ResponseRecorder {
	t.Helper()
	wrapped := nasCleanupDayDeadline(func(w http.ResponseWriter, r *http.Request) {
		route := chi.NewRouteContext()
		route.URLParams.Add("id", id)
		h(w, r.WithContext(context.WithValue(r.Context(), chi.RouteCtxKey, route)))
	}, budget, time.Second)
	srv := httptest.NewUnstartedServer(wrapped)
	srv.Config.WriteTimeout = 50 * time.Millisecond
	srv.Start()
	defer srv.Close()
	raw, err := json.Marshal(body)
	if err != nil {
		t.Fatal(err)
	}
	resp, err := srv.Client().Post(srv.URL, "application/json", bytes.NewReader(raw))
	if err != nil {
		t.Fatal(err)
	}
	defer resp.Body.Close()
	out := httptest.NewRecorder()
	out.Code = resp.StatusCode
	if _, err = io.Copy(out.Body, resp.Body); err != nil {
		t.Fatal(err)
	}
	return out
}
