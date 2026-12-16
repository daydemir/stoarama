package api

import (
	"compress/gzip"
	"context"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/daydemir/stoarama/backend/internal/config"
)

func TestPublicResponseCacheBehavior(t *testing.T) {
	s := &Server{publicCache: newPublicResponseCache(1 << 20)}
	var calls atomic.Int32
	payload := `{"items":[` + strings.Repeat(`"stream-value",`, 60) + `"end"]}`
	h := s.withPublicCache(time.Minute, func(w http.ResponseWriter, r *http.Request) {
		calls.Add(1)
		w.Header().Set("Content-Type", "application/json; charset=utf-8")
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write([]byte(payload))
	})

	// 1. First anonymous GET populates cache and gzips when requested.
	req := httptest.NewRequest(http.MethodGet, "/api/v1/dashboard/countries?scope=all", nil)
	req.Header.Set("Accept-Encoding", "gzip")
	rec := httptest.NewRecorder()
	h(rec, req)
	if rec.Code != http.StatusOK {
		t.Fatalf("status=%d want 200", rec.Code)
	}
	if rec.Header().Get("Content-Encoding") != "gzip" {
		t.Fatalf("expected gzip Content-Encoding, got %q", rec.Header().Get("Content-Encoding"))
	}
	etagGz := rec.Header().Get("ETag")
	if etagGz == "" {
		t.Fatal("expected ETag header")
	}
	zr, err := gzip.NewReader(rec.Body)
	if err != nil {
		t.Fatalf("gzip reader: %v", err)
	}
	decoded, err := io.ReadAll(zr)
	_ = zr.Close()
	if err != nil || string(decoded) != payload {
		t.Fatalf("decoded mismatch err=%v len=%d", err, len(decoded))
	}

	// 2. Second anonymous GET hits cache without calling handler; If-None-Match -> 304.
	req304 := httptest.NewRequest(http.MethodGet, "/api/v1/dashboard/countries?scope=all", nil)
	req304.Header.Set("Accept-Encoding", "gzip")
	req304.Header.Set("If-None-Match", etagGz)
	rec304 := httptest.NewRecorder()
	h(rec304, req304)
	if rec304.Code != http.StatusNotModified {
		t.Fatalf("status=%d want 304", rec304.Code)
	}
	if calls.Load() != 1 {
		t.Fatalf("handler calls=%d want 1", calls.Load())
	}

	// 3. Identity GET gets different ETag and uncompressed body from cache.
	reqRaw := httptest.NewRequest(http.MethodGet, "/api/v1/dashboard/countries?scope=all", nil)
	recRaw := httptest.NewRecorder()
	h(recRaw, reqRaw)
	if recRaw.Code != http.StatusOK || recRaw.Body.String() != payload {
		t.Fatalf("raw hit status=%d len=%d", recRaw.Code, recRaw.Body.Len())
	}
	if recRaw.Header().Get("ETag") == etagGz {
		t.Fatalf("expected distinct ETags for raw vs gzip")
	}
	if calls.Load() != 1 {
		t.Fatalf("handler calls=%d want 1", calls.Load())
	}

	// 4. Requests with session cookie or Authorization header bypass cache.
	reqCookie := httptest.NewRequest(http.MethodGet, "/api/v1/dashboard/countries?scope=all", nil)
	reqCookie.AddCookie(&http.Cookie{Name: accountSessionCookie, Value: "session-token"})
	recCookie := httptest.NewRecorder()
	h(recCookie, reqCookie)
	if calls.Load() != 2 {
		t.Fatalf("session cookie request did not bypass cache: calls=%d", calls.Load())
	}

	reqAuth := httptest.NewRequest(http.MethodGet, "/api/v1/dashboard/countries?scope=all", nil)
	reqAuth.Header.Set("Authorization", "Bearer tok")
	recAuth := httptest.NewRecorder()
	h(recAuth, reqAuth)
	if calls.Load() != 3 {
		t.Fatalf("Authorization request did not bypass cache: calls=%d", calls.Load())
	}

	// 5. Mutation wrapper invalidates cache on 2xx.
	mut := s.invalidatesPublicCache(func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusOK)
	})
	mut(httptest.NewRecorder(), httptest.NewRequest(http.MethodPost, "/api/v1/dashboard/streams/1/tags", nil))
	recAfter := httptest.NewRecorder()
	h(recAfter, httptest.NewRequest(http.MethodGet, "/api/v1/dashboard/countries?scope=all", nil))
	if calls.Load() != 4 {
		t.Fatalf("invalidation did not clear cache: calls=%d", calls.Load())
	}
}

func TestPublicResponseCacheSingleflightDetachesLeaderCancel(t *testing.T) {
	s := &Server{publicCache: newPublicResponseCache(1 << 20)}
	started := make(chan struct{})
	release := make(chan struct{})
	var calls atomic.Int32
	h := s.withPublicCache(time.Minute, func(w http.ResponseWriter, r *http.Request) {
		calls.Add(1)
		close(started)
		<-release
		if r.Context().Err() != nil {
			w.WriteHeader(http.StatusInternalServerError)
			return
		}
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write([]byte(`{"ok":true}`))
	})

	ctx1, cancel1 := context.WithCancel(context.Background())
	req1 := httptest.NewRequest(http.MethodGet, "/api/v1/dashboard/overview", nil).WithContext(ctx1)
	req2 := httptest.NewRequest(http.MethodGet, "/api/v1/dashboard/overview", nil)

	var wg sync.WaitGroup
	wg.Add(2)
	rec1 := httptest.NewRecorder()
	rec2 := httptest.NewRecorder()
	go func() {
		defer wg.Done()
		h(rec1, req1)
	}()
	<-started
	go func() {
		defer wg.Done()
		h(rec2, req2)
	}()
	time.Sleep(15 * time.Millisecond)
	cancel1()
	close(release)
	wg.Wait()

	if calls.Load() != 1 {
		t.Fatalf("expected singleflight calls=1, got %d", calls.Load())
	}
	if rec2.Code != http.StatusOK || rec2.Body.String() != `{"ok":true}` {
		t.Fatalf("waiter failed after leader disconnect: status=%d body=%q", rec2.Code, rec2.Body.String())
	}
}

func TestStaticFontsAndPrecompressedHTML(t *testing.T) {
	router, err := NewRouter(config.Config{}, nil, nil, nil)
	if err != nil {
		t.Fatalf("NewRouter: %v", err)
	}

	// Self-hosted fonts.css rewrites relative font URLs to /static/fonts/.
	recCSS := httptest.NewRecorder()
	reqCSS := httptest.NewRequest(http.MethodGet, "/static/fonts.css", nil)
	router.ServeHTTP(recCSS, reqCSS)
	if recCSS.Code != http.StatusOK {
		t.Fatalf("fonts.css status=%d", recCSS.Code)
	}
	if !strings.Contains(recCSS.Body.String(), "url(/static/fonts/plex-0.woff2)") {
		t.Fatalf("fonts.css missing rewritten font URL: %s", recCSS.Body.String())
	}

	// Bundled font binary serves immutable font/woff2.
	recFont := httptest.NewRecorder()
	router.ServeHTTP(recFont, httptest.NewRequest(http.MethodGet, "/static/fonts/plex-0.woff2", nil))
	if recFont.Code != http.StatusOK {
		t.Fatalf("plex-0.woff2 status=%d", recFont.Code)
	}
	if recFont.Header().Get("Content-Type") != "font/woff2" {
		t.Fatalf("font content-type=%q", recFont.Header().Get("Content-Type"))
	}
	if !strings.Contains(recFont.Header().Get("Cache-Control"), "immutable") {
		t.Fatalf("font cache-control=%q", recFont.Header().Get("Cache-Control"))
	}

	// Rejects non-woff2 / traversal.
	recBad := httptest.NewRecorder()
	router.ServeHTTP(recBad, httptest.NewRequest(http.MethodGet, "/static/fonts/LICENSE.txt", nil))
	if recBad.Code != http.StatusNotFound {
		t.Fatalf("expected 404 for non-woff2 font path, got %d", recBad.Code)
	}

	// Streams HTML serves pre-gzipped bytes + ETag -> 304.
	reqHTML := httptest.NewRequest(http.MethodGet, "/streams", nil)
	reqHTML.Header.Set("Accept-Encoding", "gzip")
	recHTML := httptest.NewRecorder()
	router.ServeHTTP(recHTML, reqHTML)
	if recHTML.Code != http.StatusOK || recHTML.Header().Get("Content-Encoding") != "gzip" {
		t.Fatalf("streams html status=%d enc=%q", recHTML.Code, recHTML.Header().Get("Content-Encoding"))
	}
	etag := recHTML.Header().Get("ETag")
	req304 := httptest.NewRequest(http.MethodGet, "/streams", nil)
	req304.Header.Set("Accept-Encoding", "gzip")
	req304.Header.Set("If-None-Match", etag)
	rec304 := httptest.NewRecorder()
	router.ServeHTTP(rec304, req304)
	if rec304.Code != http.StatusNotModified {
		t.Fatalf("streams html 304 status=%d", rec304.Code)
	}
}

func TestPreviewKeyCache(t *testing.T) {
	var cache previewKeyCache
	now := time.Now()
	if cache.has("a", now) {
		t.Fatal("expected miss")
	}
	cache.put("a", now)
	if !cache.has("a", now.Add(time.Minute)) {
		t.Fatal("expected hit before TTL")
	}
	if cache.has("a", now.Add(previewKeyCacheTTL+time.Second)) {
		t.Fatal("expected miss after TTL")
	}
	cache.put("b", now)
	cache.invalidate("b")
	if cache.has("b", now) {
		t.Fatal("expected miss after invalidate")
	}
}
