package api

import (
	"bytes"
	"compress/gzip"
	"container/list"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"mime"
	"net/http"
	"net/http/httptest"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/daydemir/stoarama/backend/internal/util"
)

const (
	publicResponseCacheMaxBytes       = 8 << 20 // 8 MiB hard memory cap (fits easily inside GOMEMLIMIT=400MiB)
	publicResponseCacheMaxEntry       = 1 << 20 // 1 MiB max single response
	publicResponseCacheFlightTTL      = 25 * time.Second
	publicResponseCacheRefreshWorkers = 2
	jsonGzipMinBytes                  = 512
)

type cachedPublicPayload struct {
	contentType string
	raw         []byte
	gz          []byte // nil if gzip did not shrink raw
	etagRaw     string
	etagGz      string
	freshUntil  time.Time
	staleUntil  time.Time
}

type publicCacheEntry struct {
	key     string
	payload cachedPublicPayload
	size    int64
	elem    *list.Element
}

type publicCacheFlight struct {
	done    chan struct{}
	payload cachedPublicPayload
	ok      bool
	status  int
	headers http.Header
	body    []byte
}

// publicResponseCache is a strictly byte-bounded, singleflight in-memory LRU
// cache with stale-while-revalidate for public read-only JSON endpoints.
type publicResponseCache struct {
	mu           sync.Mutex
	maxBytes     int64
	bytes        int64
	generation   uint64
	entries      map[string]*publicCacheEntry
	order        list.List
	flights      map[string]*publicCacheFlight
	refreshSlots chan struct{}
}

func newPublicResponseCache(maxBytes int64) *publicResponseCache {
	if maxBytes <= 0 {
		maxBytes = publicResponseCacheMaxBytes
	}
	return &publicResponseCache{
		maxBytes:     maxBytes,
		entries:      make(map[string]*publicCacheEntry),
		flights:      make(map[string]*publicCacheFlight),
		refreshSlots: make(chan struct{}, publicResponseCacheRefreshWorkers),
	}
}

func (c *publicResponseCache) Invalidate() {
	if c == nil {
		return
	}
	c.mu.Lock()
	c.generation++
	c.entries = make(map[string]*publicCacheEntry)
	c.order.Init()
	c.bytes = 0
	c.mu.Unlock()
}

func (c *publicResponseCache) get(key string, now time.Time) (cachedPublicPayload, bool, bool) {
	c.mu.Lock()
	defer c.mu.Unlock()
	e, ok := c.entries[key]
	if !ok {
		return cachedPublicPayload{}, false, false
	}
	if !now.Before(e.payload.staleUntil) {
		c.removeLocked(e)
		return cachedPublicPayload{}, false, false
	}
	c.order.MoveToFront(e.elem)
	return e.payload, now.Before(e.payload.freshUntil), true
}

func (c *publicResponseCache) put(key string, payload cachedPublicPayload, expectedGen uint64) {
	size := int64(len(payload.raw) + len(payload.gz) + len(key) + 256)
	if size > publicResponseCacheMaxEntry || size > c.maxBytes {
		return
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.generation != expectedGen {
		return
	}
	if old, ok := c.entries[key]; ok {
		c.removeLocked(old)
	}
	for c.bytes+size > c.maxBytes {
		back := c.order.Back()
		if back == nil {
			break
		}
		c.removeLocked(back.Value.(*publicCacheEntry))
	}
	if c.bytes+size > c.maxBytes {
		return
	}
	e := &publicCacheEntry{key: key, payload: payload, size: size}
	e.elem = c.order.PushFront(e)
	c.entries[key] = e
	c.bytes += size
}

func (c *publicResponseCache) removeLocked(e *publicCacheEntry) {
	if e.elem != nil {
		c.order.Remove(e.elem)
		e.elem = nil
	}
	delete(c.entries, e.key)
	c.bytes -= e.size
}

func requestHasAuthCredentials(r *http.Request) bool {
	if strings.TrimSpace(r.Header.Get("Authorization")) != "" || strings.TrimSpace(r.Header.Get("X-API-Key")) != "" {
		return true
	}
	if cookie, err := r.Cookie(accountSessionCookie); err == nil && strings.TrimSpace(cookie.Value) != "" {
		return true
	}
	return false
}

func acceptsGzipEncoding(r *http.Request) bool {
	for _, value := range strings.Split(r.Header.Get("Accept-Encoding"), ",") {
		coding, params, err := mime.ParseMediaType(strings.TrimSpace(value))
		if err != nil || !strings.EqualFold(coding, "gzip") {
			continue
		}
		if q, ok := params["q"]; ok {
			weight, err := strconv.ParseFloat(q, 64)
			if err != nil || !(weight > 0 && weight <= 1) {
				return false
			}
		}
		return true
	}
	return false
}

func etagMatches(ifNoneMatch, etag string) bool {
	if ifNoneMatch == "" || etag == "" {
		return false
	}
	want := strings.TrimPrefix(strings.TrimSpace(etag), "W/")
	for _, part := range strings.Split(ifNoneMatch, ",") {
		cand := strings.TrimSpace(part)
		if cand == "*" || strings.TrimPrefix(cand, "W/") == want {
			return true
		}
	}
	return false
}

func gzipBytes(raw []byte) []byte {
	if len(raw) < jsonGzipMinBytes {
		return nil
	}
	var buf bytes.Buffer
	zw, err := gzip.NewWriterLevel(&buf, gzip.BestSpeed)
	if err != nil {
		return nil
	}
	if _, err := zw.Write(raw); err != nil {
		_ = zw.Close()
		return nil
	}
	if err := zw.Close(); err != nil {
		return nil
	}
	if buf.Len() >= len(raw) {
		return nil
	}
	return buf.Bytes()
}

func makeETags(raw []byte) (string, string) {
	sum := sha256.Sum256(raw)
	tag := hex.EncodeToString(sum[:12])
	return `"` + tag + `"`, `"` + tag + `-gz"`
}

func serveCachedPublicPayload(w http.ResponseWriter, r *http.Request, p cachedPublicPayload) {
	useGz := len(p.gz) > 0 && acceptsGzipEncoding(r)
	etag := p.etagRaw
	body := p.raw
	if useGz {
		etag = p.etagGz
		body = p.gz
	}
	h := w.Header()
	h.Set("Content-Type", p.contentType)
	h.Set("Vary", "Accept-Encoding")
	h.Set("ETag", etag)
	if etagMatches(r.Header.Get("If-None-Match"), etag) {
		w.WriteHeader(http.StatusNotModified)
		return
	}
	if useGz {
		h.Set("Content-Encoding", "gzip")
	}
	h.Set("Content-Length", strconv.Itoa(len(body)))
	w.WriteHeader(http.StatusOK)
	_, _ = w.Write(body)
}

func (s *Server) invalidatePublicCache() {
	if s.publicCache != nil {
		s.publicCache.Invalidate()
	}
}

type statusCaptureWriter struct {
	http.ResponseWriter
	status int
}

func (w *statusCaptureWriter) WriteHeader(code int) {
	w.status = code
	w.ResponseWriter.WriteHeader(code)
}

func (w *statusCaptureWriter) Unwrap() http.ResponseWriter {
	return w.ResponseWriter
}

func (s *Server) invalidatesPublicCache(next http.HandlerFunc) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		sw := &statusCaptureWriter{ResponseWriter: w, status: http.StatusOK}
		next(sw, r)
		if sw.status < http.StatusBadRequest {
			s.invalidatePublicCache()
		}
	}
}

func clonePublicCacheRequest(r *http.Request, ctx context.Context) *http.Request {
	leadReq := r.Clone(ctx)
	leadReq.Header.Del("Cookie")
	leadReq.Header.Del("Authorization")
	leadReq.Header.Del("X-API-Key")
	return leadReq
}

func (s *Server) runPublicCacheFlight(key string, gen uint64, freshTTL, staleTTL time.Duration, flight *publicCacheFlight, r *http.Request, next http.HandlerFunc, releaseSlot func()) {
	if releaseSlot != nil {
		defer releaseSlot()
	}
	leadCtx, cancel := context.WithTimeout(context.WithoutCancel(r.Context()), publicResponseCacheFlightTTL)
	defer cancel()
	leadReq := clonePublicCacheRequest(r, leadCtx)
	rec := httptest.NewRecorder()
	next(rec, leadReq)
	res := rec.Result()
	body := rec.Body.Bytes()
	ct := res.Header.Get("Content-Type")
	if ct == "" {
		ct = "application/json; charset=utf-8"
	}
	if res.StatusCode == http.StatusOK && len(body) > 0 && len(body) <= publicResponseCacheMaxEntry && strings.HasPrefix(strings.ToLower(ct), "application/json") {
		raw := append([]byte(nil), body...)
		etagRaw, etagGz := makeETags(raw)
		doneAt := time.Now()
		if staleTTL < 0 {
			staleTTL = 0
		}
		payload := cachedPublicPayload{
			contentType: ct,
			raw:         raw,
			gz:          gzipBytes(raw),
			etagRaw:     etagRaw,
			etagGz:      etagGz,
			freshUntil:  doneAt.Add(freshTTL),
			staleUntil:  doneAt.Add(freshTTL + staleTTL),
		}
		s.publicCache.put(key, payload, gen)
		flight.payload = payload
		flight.ok = true
	} else {
		flight.status = res.StatusCode
		flight.headers = res.Header.Clone()
		flight.body = append([]byte(nil), body...)
	}
	s.publicCache.mu.Lock()
	delete(s.publicCache.flights, key)
	close(flight.done)
	s.publicCache.mu.Unlock()
}

// withPublicCache wraps a user-independent public read-only JSON GET handler
// with a strictly bounded, singleflight SWR in-memory cache + ETag + gzip.
// Signed-in and anonymous callers share the cache because cookies and auth
// headers are stripped before populating it.
func (s *Server) withPublicCache(freshTTL, staleTTL time.Duration, next http.HandlerFunc) http.HandlerFunc {
	return s.withPublicCacheMode(freshTTL, staleTTL, false, next)
}

// withAnonymousPublicCache wraps a public JSON GET handler whose response
// varies when a caller carries session/auth credentials (e.g. account-scoped
// recording statuses). Authenticated callers bypass the cache cleanly.
func (s *Server) withAnonymousPublicCache(freshTTL, staleTTL time.Duration, next http.HandlerFunc) http.HandlerFunc {
	return s.withPublicCacheMode(freshTTL, staleTTL, true, next)
}

type publicCacheResult struct {
	payload  cachedPublicPayload
	ok       bool
	canceled bool
	status   int
	headers  http.Header
	body     []byte
}

func (s *Server) fetchPublicCache(r *http.Request, freshTTL, staleTTL time.Duration, next http.HandlerFunc) publicCacheResult {
	key := r.URL.RequestURI()
	now := time.Now()
	if payload, fresh, ok := s.publicCache.get(key, now); ok && fresh {
		return publicCacheResult{payload: payload, ok: true}
	}

	s.publicCache.mu.Lock()
	if e, ok := s.publicCache.entries[key]; ok {
		if now.Before(e.payload.freshUntil) {
			s.publicCache.order.MoveToFront(e.elem)
			payload := e.payload
			s.publicCache.mu.Unlock()
			return publicCacheResult{payload: payload, ok: true}
		}
		if now.Before(e.payload.staleUntil) {
			s.publicCache.order.MoveToFront(e.elem)
			payload := e.payload
			var bgFlight *publicCacheFlight
			var bgGen uint64
			if _, running := s.publicCache.flights[key]; !running {
				select {
				case s.publicCache.refreshSlots <- struct{}{}:
					bgGen = s.publicCache.generation
					bgFlight = &publicCacheFlight{done: make(chan struct{})}
					s.publicCache.flights[key] = bgFlight
				default:
				}
			}
			s.publicCache.mu.Unlock()
			if bgFlight != nil {
				go s.runPublicCacheFlight(key, bgGen, freshTTL, staleTTL, bgFlight, r, next, func() {
					<-s.publicCache.refreshSlots
				})
			}
			return publicCacheResult{payload: payload, ok: true}
		}
		s.publicCache.removeLocked(e)
	}
	flight, joining := s.publicCache.flights[key]
	var gen uint64
	if !joining {
		gen = s.publicCache.generation
		flight = &publicCacheFlight{done: make(chan struct{})}
		s.publicCache.flights[key] = flight
	}
	s.publicCache.mu.Unlock()

	if !joining {
		// Leader runs detached from caller disconnect with a bounded timeout
		// so one departed browser never fails coalesced waiters.
		go s.runPublicCacheFlight(key, gen, freshTTL, staleTTL, flight, r, next, nil)
	}

	select {
	case <-flight.done:
	case <-r.Context().Done():
		return publicCacheResult{canceled: true}
	}
	if flight.ok {
		return publicCacheResult{payload: flight.payload, ok: true}
	}
	return publicCacheResult{
		status:  flight.status,
		headers: flight.headers,
		body:    flight.body,
	}
}

func writePublicCacheMissError(w http.ResponseWriter, res publicCacheResult) {
	for k, vals := range res.headers {
		for _, v := range vals {
			w.Header().Add(k, v)
		}
	}
	status := res.status
	if status == 0 {
		status = http.StatusInternalServerError
	}
	w.WriteHeader(status)
	_, _ = w.Write(res.body)
}

func (s *Server) withPublicCacheMode(freshTTL, staleTTL time.Duration, bypassAuth bool, next http.HandlerFunc) http.HandlerFunc {
	compressed := withJSONGzip(next)
	return func(w http.ResponseWriter, r *http.Request) {
		if s.publicCache == nil || r.Method != http.MethodGet || (bypassAuth && requestHasAuthCredentials(r)) {
			compressed(w, r)
			return
		}
		res := s.fetchPublicCache(r, freshTTL, staleTTL, next)
		if res.canceled {
			return
		}
		if res.ok {
			serveCachedPublicPayload(w, r, res.payload)
			return
		}
		writePublicCacheMissError(w, res)
	}
}

// withDashboardStreamsCache shares the anonymous SWR base stream-list cache
// with signed-in callers whenever recording_statuses is not filtered, then
// overlays only the acting account's live recording_id / recording_status
// badges on the page's stream IDs (~1 small indexed query). Requests filtering
// by recording_statuses bypass the shared cache so account-scoped WHERE clauses
// stay exact.
func (s *Server) withDashboardStreamsCache(freshTTL, staleTTL time.Duration, next http.HandlerFunc) http.HandlerFunc {
	return s.withDashboardStreamsCacheResolver(freshTTL, staleTTL, next, s.optionalActingAccountID, s.actingRecordingsForStreams)
}

func (s *Server) withDashboardStreamsCacheResolver(
	freshTTL, staleTTL time.Duration,
	next http.HandlerFunc,
	resolveAccount func(*http.Request) (int64, bool),
	resolveRecordings func(context.Context, int64, []int64) (map[int64]streamRecording, error),
) http.HandlerFunc {
	compressed := withJSONGzip(next)
	return func(w http.ResponseWriter, r *http.Request) {
		if s.publicCache == nil || r.Method != http.MethodGet {
			compressed(w, r)
			return
		}
		hasAuth := requestHasAuthCredentials(r)
		if hasAuth && strings.TrimSpace(r.URL.Query().Get("recording_statuses")) != "" {
			compressed(w, r)
			return
		}
		var actingAccountID int64
		var hasActingAccount bool
		if hasAuth && resolveAccount != nil {
			actingAccountID, hasActingAccount = resolveAccount(r)
		}
		res := s.fetchPublicCache(r, freshTTL, staleTTL, next)
		if res.canceled {
			return
		}
		if !res.ok {
			writePublicCacheMissError(w, res)
			return
		}
		if !hasActingAccount {
			serveCachedPublicPayload(w, r, res.payload)
			return
		}
		overlaid, err := overlayDashboardStreamsRecordings(r.Context(), res.payload.raw, actingAccountID, resolveRecordings)
		if err != nil {
			util.WriteError(w, http.StatusInternalServerError, fmt.Sprintf("resolve acting recordings: %v", err))
			return
		}
		h := w.Header()
		h.Set("Content-Type", res.payload.contentType)
		h.Set("Cache-Control", "private, no-store")
		h.Set("Vary", "Accept-Encoding")
		body := overlaid
		if acceptsGzipEncoding(r) && len(overlaid) >= jsonGzipMinBytes {
			if gz := gzipBytes(overlaid); len(gz) > 0 {
				h.Set("Content-Encoding", "gzip")
				body = gz
			}
		}
		h.Set("Content-Length", strconv.Itoa(len(body)))
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write(body)
	}
}

func overlayDashboardStreamsRecordings(
	ctx context.Context,
	baseRaw []byte,
	accountID int64,
	resolveRecordings func(context.Context, int64, []int64) (map[int64]streamRecording, error),
) ([]byte, error) {
	var doc struct {
		Items  []map[string]json.RawMessage `json:"items"`
		Limit  json.RawMessage              `json:"limit"`
		Offset json.RawMessage              `json:"offset"`
		Total  json.RawMessage              `json:"total"`
	}
	if err := json.Unmarshal(baseRaw, &doc); err != nil {
		return nil, err
	}
	if len(doc.Items) == 0 {
		return baseRaw, nil
	}
	streamIDs := make([]int64, 0, len(doc.Items))
	itemStreamIDs := make([]int64, len(doc.Items))
	for i, item := range doc.Items {
		var meta struct {
			ID int64 `json:"id"`
		}
		if rawStream, ok := item["stream"]; ok {
			if err := json.Unmarshal(rawStream, &meta); err == nil && meta.ID > 0 {
				itemStreamIDs[i] = meta.ID
				streamIDs = append(streamIDs, meta.ID)
			}
		}
	}
	recordings, err := resolveRecordings(ctx, accountID, streamIDs)
	if err != nil {
		return nil, err
	}
	notRecRaw, _ := json.Marshal(streamRecordingNotRecording)
	for i, item := range doc.Items {
		if rec, ok := recordings[itemStreamIDs[i]]; ok {
			idRaw, _ := json.Marshal(rec.ID)
			stateRaw, _ := json.Marshal(rec.State)
			item["recording_id"] = idRaw
			item["recording_status"] = stateRaw
		} else {
			delete(item, "recording_id")
			item["recording_status"] = notRecRaw
		}
	}
	return json.Marshal(doc)
}

// withJSONGzip buffers and gzips small/medium JSON responses when the client
// advertises Accept-Encoding: gzip. Never use on streaming, CSV, zip, or binary
// file download handlers.
func withJSONGzip(next http.HandlerFunc) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		if !acceptsGzipEncoding(r) {
			next(w, r)
			return
		}
		rec := httptest.NewRecorder()
		next(rec, r)
		h := w.Header()
		for k, vals := range rec.Header() {
			if strings.EqualFold(k, "Content-Length") {
				continue
			}
			for _, v := range vals {
				h.Add(k, v)
			}
		}
		body := rec.Body.Bytes()
		ct := strings.ToLower(rec.Header().Get("Content-Type"))
		alreadyEncoded := rec.Header().Get("Content-Encoding") != ""
		if !alreadyEncoded && strings.HasPrefix(ct, "application/json") && len(body) >= jsonGzipMinBytes {
			if gz := gzipBytes(body); len(gz) > 0 {
				h.Add("Vary", "Accept-Encoding")
				h.Set("Content-Encoding", "gzip")
				h.Set("Content-Length", strconv.Itoa(len(gz)))
				w.WriteHeader(rec.Code)
				_, _ = w.Write(gz)
				return
			}
		}
		h.Set("Content-Length", strconv.Itoa(len(body)))
		w.WriteHeader(rec.Code)
		_, _ = w.Write(body)
	}
}

// staticPayload holds pre-encoded bytes and per-encoding ETags for embedded
// HTML, JS, CSS, and font assets so serving takes zero compression CPU.
type staticPayload struct {
	contentType  string
	cacheControl string
	raw          []byte
	gz           []byte
	etagRaw      string
	etagGz       string
}

func newStaticPayload(body []byte, contentType, cacheControl string, compress bool) staticPayload {
	raw := append([]byte(nil), body...)
	etagRaw, etagGz := makeETags(raw)
	var gz []byte
	if compress {
		gz = gzipBytes(raw)
	}
	return staticPayload{
		contentType:  contentType,
		cacheControl: cacheControl,
		raw:          raw,
		gz:           gz,
		etagRaw:      etagRaw,
		etagGz:       etagGz,
	}
}

func (p staticPayload) serve(w http.ResponseWriter, r *http.Request) {
	h := w.Header()
	h.Set("Content-Type", p.contentType)
	if p.cacheControl != "" {
		h.Set("Cache-Control", p.cacheControl)
	}
	useGz := len(p.gz) > 0 && acceptsGzipEncoding(r)
	etag := p.etagRaw
	body := p.raw
	if useGz {
		etag = p.etagGz
		body = p.gz
	}
	if len(p.gz) > 0 {
		h.Set("Vary", "Accept-Encoding")
	}
	if etag != "" && !strings.Contains(p.cacheControl, "no-store") {
		h.Set("ETag", etag)
		if etagMatches(r.Header.Get("If-None-Match"), etag) {
			w.WriteHeader(http.StatusNotModified)
			return
		}
	}
	if useGz {
		h.Set("Content-Encoding", "gzip")
	}
	h.Set("Content-Length", strconv.Itoa(len(body)))
	w.WriteHeader(http.StatusOK)
	_, _ = w.Write(body)
}
