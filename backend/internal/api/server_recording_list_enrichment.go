package api

import (
	"context"
	"errors"
	"log"
	"net/http"
	"sort"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/daydemir/stoarama/backend/internal/util"
	"github.com/jackc/pgx/v5"
)

const (
	// A cold 12-ID enrichment batch runs ~4.5-5.2s on basic_256mb; give it
	// enough headroom to finish once and populate the SWR cache instead of
	// returning 503 right at 5s.
	recordingListEnrichmentTimeout = 12 * time.Second
	// A cold indexed joined batch can take 15 seconds; let it finish once instead
	// of timing out at 8 seconds and starting the same work again.
	recordingJoinedProgressTimeout = 20 * time.Second
	recordingJoinedRootTimeout     = 20 * time.Second
	recordingEnrichmentCacheTTL    = 2 * time.Minute
	recordingEnrichmentStaleTTL    = 15 * time.Minute
	recordingProgressCacheTTL      = 3 * time.Minute
	recordingProgressStaleTTL      = 20 * time.Minute
	recordingHealthPageCacheTTL    = 2 * time.Minute
	recordingHealthPageStaleTTL    = 15 * time.Minute
	recordingJoinedRootCacheTTL    = 2 * time.Minute
	recordingJoinedRootStaleTTL    = 20 * time.Minute
	recordingMetricFailureTTL      = 5 * time.Second
	recordingMetricConcurrency     = 2
	recordingMetricCacheMaxEntries = 256
	recordingEnrichmentBatchSize   = 12
)

type recordingMetricCacheKey struct {
	AccountID   int64
	RecordingID int64
	Shared      bool
	Scope       string
}

type recordingMetricCacheEntry[T any] struct {
	Value      T
	Err        error
	FreshUntil time.Time
	ExpiresAt  time.Time
}

type recordingMetricFlight[T any] struct {
	Done  chan struct{}
	Value T
	Err   error
}

type recordingMetricCache[T any] struct {
	Mu      sync.Mutex
	Entries map[recordingMetricCacheKey]recordingMetricCacheEntry[T]
	Flights map[recordingMetricCacheKey]*recordingMetricFlight[T]
}

type recordingListEnrichmentResult struct {
	Bins     map[int64][]recordingHealthBin
	Timeline map[int64]recordingTimelineHealth
}

type recordingListEnrichmentItem struct {
	RecordingID       int64                        `json:"recording_id"`
	CaptureHealthBins []recordingHealthBin         `json:"capture_health_bins"`
	TimelineHealth    *recordingTimelineHealth     `json:"timeline_health"`
	CapturedClipCount *int64                       `json:"captured_clip_count,omitempty"`
	ExpectedClipCount *int64                       `json:"expected_clip_count,omitempty"`
	CaptureHealth     *recordingCaptureHealthState `json:"capture_health,omitempty"`
}

type recordingJoinedProgressItem struct {
	RecordingID      int64 `json:"recording_id"`
	SourceDurationMS int64 `json:"source_duration_ms"`
	JoinedReadyMS    int64 `json:"joined_ready_ms"`
	Percent          *int  `json:"joined_percent"`
}

func requestedRecordingMetricID(r *http.Request) (int64, error) {
	raw := strings.TrimSpace(r.URL.Query().Get("recording_id"))
	if raw == "" {
		return 0, nil
	}
	id, err := strconv.ParseInt(raw, 10, 64)
	if err != nil || id <= 0 {
		return 0, errors.New("recording_id must be a positive integer")
	}
	return id, nil
}

func requestedRecordingTimelineOnly(r *http.Request) (bool, error) {
	values, ok := r.URL.Query()["timeline_only"]
	if !ok {
		return false, nil
	}
	if len(values) != 1 || strings.TrimSpace(values[0]) != "1" {
		return false, errors.New("timeline_only must equal 1")
	}
	return true, nil
}

func requestedRecordingEnrichmentIDs(r *http.Request) ([]int64, error) {
	raw := strings.TrimSpace(r.URL.Query().Get("recording_ids"))
	if raw == "" {
		return nil, nil
	}
	parts := strings.Split(raw, ",")
	if len(parts) > recordingEnrichmentBatchSize {
		return nil, errors.New("recording_ids supports at most 12 IDs")
	}
	ids := make([]int64, 0, len(parts))
	seen := make(map[int64]struct{}, len(parts))
	for _, part := range parts {
		id, err := strconv.ParseInt(strings.TrimSpace(part), 10, 64)
		if err != nil || id <= 0 {
			return nil, errors.New("recording_ids must contain positive integers")
		}
		if _, ok := seen[id]; ok {
			return nil, errors.New("recording_ids must not contain duplicates")
		}
		seen[id] = struct{}{}
		ids = append(ids, id)
	}
	return ids, nil
}

func recordingMetricScopeSignature(ids []int64) string {
	var scope strings.Builder
	for i, id := range ids {
		if i > 0 {
			scope.WriteByte(',')
		}
		scope.WriteString(strconv.FormatInt(id, 10))
	}
	return scope.String()
}

func recordingListCaptureMetrics(bins []recordingHealthBin) (int64, int64, recordingCaptureHealthState) {
	// Keep the summary and the graph on one bounded snapshot: both describe the
	// same twelve most-recent scheduled bins loaded by this enrichment request.
	var captured, expected int64
	for _, bin := range bins {
		captured += bin.Captured
		expected += bin.Expected
	}
	return captured, expected, recordingCaptureHealth("active", captured, expected)
}

func (s *Server) recordingMetricWorkSlots() chan struct{} {
	s.recordingMetricSlotsMu.Lock()
	defer s.recordingMetricSlotsMu.Unlock()
	if s.recordingMetricSlots == nil {
		s.recordingMetricSlots = make(chan struct{}, recordingMetricConcurrency)
	}
	return s.recordingMetricSlots
}

func (s *Server) recordingMetricHeavyWorkSlots() chan struct{} {
	s.recordingMetricSlotsMu.Lock()
	defer s.recordingMetricSlotsMu.Unlock()
	if s.recordingHeavySlots == nil {
		s.recordingHeavySlots = make(chan struct{}, recordingMetricConcurrency-1)
	}
	return s.recordingHeavySlots
}

func (s *Server) recordingEnrichmentHeavyWorkSlots() chan struct{} {
	s.recordingMetricSlotsMu.Lock()
	defer s.recordingMetricSlotsMu.Unlock()
	if s.recordingEnrichmentSlots == nil {
		s.recordingEnrichmentSlots = make(chan struct{}, recordingMetricConcurrency-1)
	}
	return s.recordingEnrichmentSlots
}

// loadRecordingMetricCached collapses identical requests and admits at most two
// expensive recording-metric loaders per API instance. Each caller can stop
// waiting independently, while the shared flight keeps the initiating request's
// absolute endpoint deadline and cannot be canceled by one disconnected client.
func loadRecordingMetricCached[T any](ctx context.Context, cache *recordingMetricCache[T], key recordingMetricCacheKey, loadBudget, successTTL, failureTTL time.Duration, slots chan struct{}, loader func(context.Context) (T, error)) (T, error) {
	return loadRecordingMetricCachedWithClass(ctx, cache, key, loadBudget, successTTL, failureTTL, nil, slots, loader)
}

// loadRecordingMetricCachedWithClass retains the process-wide two-loader ceiling
// while allowing a stricter class gate. Joined-heavy work uses one class slot, so
// it cannot occupy both total slots and starve captured-bin or timeline reads.
func loadRecordingMetricCachedWithClass[T any](ctx context.Context, cache *recordingMetricCache[T], key recordingMetricCacheKey, loadBudget, successTTL, failureTTL time.Duration, classSlots, totalSlots chan struct{}, loader func(context.Context) (T, error)) (T, error) {
	return loadRecordingMetricCachedSWR(ctx, cache, key, loadBudget, successTTL, 0, failureTTL, classSlots, totalSlots, loader)
}

// loadRecordingMetricCachedSWR adds stale-while-revalidate on top of
// loadRecordingMetricCachedWithClass. A successful entry serves fresh until
// freshTTL and serves stale up to freshTTL+staleTTL while launching at most one
// background refresh (which yields to foreground cold requests when slots are
// busy and never overwrites a valid stale value with a transient error).
func loadRecordingMetricCachedSWR[T any](ctx context.Context, cache *recordingMetricCache[T], key recordingMetricCacheKey, loadBudget, freshTTL, staleTTL, failureTTL time.Duration, classSlots, totalSlots chan struct{}, loader func(context.Context) (T, error)) (T, error) {
	now := time.Now()
	cache.Mu.Lock()
	if entry, ok := cache.Entries[key]; ok {
		freshDeadline := entry.FreshUntil
		if freshDeadline.IsZero() {
			freshDeadline = entry.ExpiresAt
		}
		if now.Before(freshDeadline) {
			cache.Mu.Unlock()
			return entry.Value, entry.Err
		}
		if entry.Err == nil && now.Before(entry.ExpiresAt) {
			var bgFlight *recordingMetricFlight[T]
			if _, running := cache.Flights[key]; !running {
				if cache.Flights == nil {
					cache.Flights = make(map[recordingMetricCacheKey]*recordingMetricFlight[T])
				}
				bgFlight = &recordingMetricFlight[T]{Done: make(chan struct{})}
				cache.Flights[key] = bgFlight
			}
			val := entry.Value
			cache.Mu.Unlock()
			if bgFlight != nil {
				loadCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), loadBudget)
				go runRecordingMetricFlight(loadCtx, cancel, cache, key, bgFlight, freshTTL, staleTTL, failureTTL, classSlots, totalSlots, true, loader)
			}
			return val, nil
		}
	}
	if flight, ok := cache.Flights[key]; ok {
		cache.Mu.Unlock()
		return waitForRecordingMetricFlight(ctx, flight)
	}
	if cache.Entries == nil {
		cache.Entries = make(map[recordingMetricCacheKey]recordingMetricCacheEntry[T])
	}
	if cache.Flights == nil {
		cache.Flights = make(map[recordingMetricCacheKey]*recordingMetricFlight[T])
	}
	pruneRecordingMetricCacheLocked(cache, now)
	flight := &recordingMetricFlight[T]{Done: make(chan struct{})}
	cache.Flights[key] = flight
	cache.Mu.Unlock()
	loadCtx, cancel := detachedRecordingMetricContext(ctx, loadBudget)
	go runRecordingMetricFlight(loadCtx, cancel, cache, key, flight, freshTTL, staleTTL, failureTTL, classSlots, totalSlots, false, loader)
	return waitForRecordingMetricFlight(ctx, flight)
}

func pruneRecordingMetricCacheLocked[T any](cache *recordingMetricCache[T], now time.Time) {
	for staleKey, entry := range cache.Entries {
		if !now.Before(entry.ExpiresAt) {
			delete(cache.Entries, staleKey)
		}
	}
	for len(cache.Entries) > recordingMetricCacheMaxEntries {
		var oldestKey recordingMetricCacheKey
		var oldestExp time.Time
		first := true
		for k, entry := range cache.Entries {
			if first || entry.ExpiresAt.Before(oldestExp) {
				oldestKey = k
				oldestExp = entry.ExpiresAt
				first = false
			}
		}
		if first {
			break
		}
		delete(cache.Entries, oldestKey)
	}
}

func waitForRecordingMetricFlight[T any](ctx context.Context, flight *recordingMetricFlight[T]) (T, error) {
	var zero T
	select {
	case <-flight.Done:
		return flight.Value, flight.Err
	case <-ctx.Done():
		return zero, ctx.Err()
	}
}

func detachedRecordingMetricContext(ctx context.Context, loadBudget time.Duration) (context.Context, context.CancelFunc) {
	parent := context.WithoutCancel(ctx)
	if deadline, ok := ctx.Deadline(); ok {
		return context.WithDeadline(parent, deadline)
	}
	return context.WithTimeout(parent, loadBudget)
}

func runRecordingMetricFlight[T any](ctx context.Context, cancel context.CancelFunc, cache *recordingMetricCache[T], key recordingMetricCacheKey, flight *recordingMetricFlight[T], freshTTL, staleTTL, failureTTL time.Duration, classSlots, totalSlots chan struct{}, background bool, loader func(context.Context) (T, error)) {
	defer cancel()
	var value T
	var err error
	classAcquired := false
	totalAcquired := false
	if background {
		if classSlots != nil {
			select {
			case classSlots <- struct{}{}:
				classAcquired = true
			default:
				err = context.Canceled
			}
		}
		if err == nil {
			select {
			case totalSlots <- struct{}{}:
				totalAcquired = true
			default:
				err = context.Canceled
			}
		}
	} else {
		if classSlots != nil {
			select {
			case classSlots <- struct{}{}:
				classAcquired = true
			case <-ctx.Done():
				err = ctx.Err()
			}
		}
		if err == nil {
			select {
			case totalSlots <- struct{}{}:
				totalAcquired = true
			case <-ctx.Done():
				err = ctx.Err()
			}
		}
	}
	if err == nil && totalAcquired {
		ctxErr := ctx.Err()
		if deadline, ok := ctx.Deadline(); ctxErr == nil && ok && !time.Now().Before(deadline) {
			ctxErr = context.DeadlineExceeded
		}
		if ctxErr != nil {
			err = ctxErr
		} else {
			value, err = loader(ctx)
		}
	}
	if totalAcquired {
		<-totalSlots
	}
	if classAcquired {
		<-classSlots
	}

	doneAt := time.Now()
	cache.Mu.Lock()
	flight.Value = value
	flight.Err = err
	delete(cache.Flights, key)
	if err == nil {
		if freshTTL > 0 {
			if staleTTL < 0 {
				staleTTL = 0
			}
			cache.Entries[key] = recordingMetricCacheEntry[T]{
				Value:      value,
				FreshUntil: doneAt.Add(freshTTL),
				ExpiresAt:  doneAt.Add(freshTTL + staleTTL),
			}
			pruneRecordingMetricCacheLocked(cache, doneAt)
		}
	} else if !errors.Is(err, context.Canceled) && failureTTL > 0 {
		// Preserve an existing good stale value on transient refresh failure.
		if existing, ok := cache.Entries[key]; !ok || existing.Err != nil || !doneAt.Before(existing.ExpiresAt) {
			exp := doneAt.Add(failureTTL)
			cache.Entries[key] = recordingMetricCacheEntry[T]{
				Value:      value,
				Err:        err,
				FreshUntil: exp,
				ExpiresAt:  exp,
			}
			pruneRecordingMetricCacheLocked(cache, doneAt)
		}
	}
	close(flight.Done)
	cache.Mu.Unlock()
}

func (s *Server) recordingMetricScopeIDs(ctx context.Context, accountID, recordingID int64, shared bool) ([]int64, error) {
	query := `SELECT id FROM recordings WHERE account_id=$1 AND status<>'canceled'`
	args := []any{accountID}
	if shared {
		query = `SELECT id FROM recordings WHERE account_id=$1 AND status IN ('active','paused','completed')`
	}
	if recordingID > 0 {
		query += ` AND id=$2`
		args = append(args, recordingID)
	}
	query += ` ORDER BY created_at DESC,id DESC`
	if shared && recordingID == 0 {
		query += ` LIMIT ` + strconv.Itoa(sharedRecordingsListLimit)
	}
	rows, err := s.pool.Query(ctx, query, args...)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	ids := []int64{}
	for rows.Next() {
		var id int64
		if err := rows.Scan(&id); err != nil {
			return nil, err
		}
		ids = append(ids, id)
	}
	if err := rows.Err(); err != nil {
		return nil, err
	}
	if recordingID > 0 && len(ids) == 0 {
		return nil, pgx.ErrNoRows
	}
	return ids, nil
}

func (s *Server) recordingMetricSelectedIDs(ctx context.Context, accountID int64, requestedIDs []int64, shared bool) ([]int64, error) {
	if len(requestedIDs) == 0 || len(requestedIDs) > recordingEnrichmentBatchSize {
		return nil, errors.New("recording enrichment batch size is invalid")
	}
	status := `r.status<>'canceled'`
	if shared {
		status = `r.status IN ('active','paused','completed')`
	}
	rows, err := s.pool.Query(ctx, `
		SELECT r.id
		FROM unnest($2::bigint[]) WITH ORDINALITY AS requested(id, ordinal)
		JOIN recordings r ON r.id=requested.id
		WHERE r.account_id=$1 AND `+status+`
		ORDER BY requested.ordinal
	`, accountID, requestedIDs)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	ids := make([]int64, 0, len(requestedIDs))
	for rows.Next() {
		var id int64
		if err := rows.Scan(&id); err != nil {
			return nil, err
		}
		ids = append(ids, id)
	}
	if err := rows.Err(); err != nil {
		return nil, err
	}
	if len(ids) != len(requestedIDs) {
		return nil, pgx.ErrNoRows
	}
	return ids, nil
}

func writeRecordingMetricError(w http.ResponseWriter, err error, label string) {
	if errors.Is(err, pgx.ErrNoRows) {
		util.WriteError(w, http.StatusNotFound, "recording not found")
		return
	}
	if errors.Is(err, context.DeadlineExceeded) {
		w.Header().Set("Retry-After", "10")
		util.WriteError(w, http.StatusServiceUnavailable, label+" temporarily unavailable")
		return
	}
	util.WriteError(w, http.StatusInternalServerError, label)
}

func (s *Server) handleAccountRecordingListEnrichment(w http.ResponseWriter, r *http.Request) {
	principal, ok := accountPrincipalFromContext(r.Context())
	if !ok {
		util.WriteError(w, http.StatusUnauthorized, "unauthorized")
		return
	}
	s.handleRecordingListEnrichment(w, r, principal.AccountID, false)
}

func (s *Server) handleSharedRecordingListEnrichment(w http.ResponseWriter, r *http.Request) {
	s.handleRecordingListEnrichment(w, r, s.cfg.SharedRecordingsAccountID, true)
}

func (s *Server) handleRecordingListEnrichment(w http.ResponseWriter, r *http.Request, accountID int64, shared bool) {
	recordingID, err := requestedRecordingMetricID(r)
	if err != nil {
		util.WriteError(w, http.StatusBadRequest, err.Error())
		return
	}
	selectedIDs, err := requestedRecordingEnrichmentIDs(r)
	if err != nil {
		util.WriteError(w, http.StatusBadRequest, err.Error())
		return
	}
	timelineOnly, err := requestedRecordingTimelineOnly(r)
	if err != nil {
		util.WriteError(w, http.StatusBadRequest, err.Error())
		return
	}
	if recordingID > 0 && len(selectedIDs) > 0 {
		util.WriteError(w, http.StatusBadRequest, "recording_id and recording_ids cannot be combined")
		return
	}
	if timelineOnly && recordingID <= 0 {
		util.WriteError(w, http.StatusBadRequest, "timeline_only requires recording_id")
		return
	}
	ctx, cancel := context.WithTimeout(r.Context(), recordingListEnrichmentTimeout)
	defer cancel()
	var ids []int64
	if len(selectedIDs) > 0 {
		ids, err = s.recordingMetricSelectedIDs(ctx, accountID, selectedIDs, shared)
	} else {
		ids, err = s.recordingMetricScopeIDs(ctx, accountID, recordingID, shared)
	}
	if err != nil {
		writeRecordingMetricError(w, err, "load recording metrics")
		return
	}
	scope := recordingMetricScopeSignature(ids)
	if timelineOnly {
		scope = "timeline|" + scope
	}
	key := recordingMetricCacheKey{AccountID: accountID, RecordingID: recordingID, Shared: shared, Scope: scope}
	var classSlots chan struct{}
	if !timelineOnly {
		classSlots = s.recordingEnrichmentHeavyWorkSlots()
	}
	result, err := loadRecordingMetricCachedSWR(ctx, &s.recordingEnrichmentCache, key, recordingListEnrichmentTimeout, recordingEnrichmentCacheTTL, recordingEnrichmentStaleTTL, recordingMetricFailureTTL, classSlots, s.recordingMetricWorkSlots(), func(loadCtx context.Context) (recordingListEnrichmentResult, error) {
		if timelineOnly {
			timeline, loadErr := s.recordingTimelineHealthForAccount(loadCtx, accountID, ids)
			return recordingListEnrichmentResult{Bins: map[int64][]recordingHealthBin{}, Timeline: timeline}, loadErr
		}
		bins, loadErr := s.recordingHealthBinsForAccount(loadCtx, accountID, ids)
		if loadErr != nil {
			return recordingListEnrichmentResult{}, loadErr
		}
		if loadErr := s.populateRecordingListJoinedProgressBins(loadCtx, accountID, ids, bins); loadErr != nil {
			return recordingListEnrichmentResult{}, loadErr
		}
		timeline, loadErr := s.recordingTimelineHealthForAccount(loadCtx, accountID, ids)
		if loadErr != nil {
			return recordingListEnrichmentResult{}, loadErr
		}
		return recordingListEnrichmentResult{Bins: bins, Timeline: timeline}, nil
	})
	if err != nil {
		log.Printf("recording list enrichment failed account_id=%d: %v", accountID, err)
		writeRecordingMetricError(w, err, "load recording metrics")
		return
	}
	items := make([]recordingListEnrichmentItem, 0, len(ids))
	for _, id := range ids {
		bins := result.Bins[id]
		if bins == nil {
			bins = []recordingHealthBin{}
		}
		item := recordingListEnrichmentItem{RecordingID: id, CaptureHealthBins: bins}
		if health, ok := result.Timeline[id]; ok {
			item.TimelineHealth = &health
		}
		if !timelineOnly {
			captured, expected, health := recordingListCaptureMetrics(bins)
			item.CapturedClipCount = &captured
			item.ExpectedClipCount = &expected
			item.CaptureHealth = &health
		}
		items = append(items, item)
	}
	w.Header().Set("Cache-Control", "private, no-store")
	util.WriteJSON(w, http.StatusOK, map[string]any{"items": items})
}

func (s *Server) handleAccountRecordingJoinedProgress(w http.ResponseWriter, r *http.Request) {
	principal, ok := accountPrincipalFromContext(r.Context())
	if !ok {
		util.WriteError(w, http.StatusUnauthorized, "unauthorized")
		return
	}
	s.handleRecordingJoinedProgress(w, r, principal.AccountID, false)
}

func (s *Server) handleSharedRecordingJoinedProgress(w http.ResponseWriter, r *http.Request) {
	s.handleRecordingJoinedProgress(w, r, s.cfg.SharedRecordingsAccountID, true)
}

func (s *Server) handleRecordingJoinedProgress(w http.ResponseWriter, r *http.Request, accountID int64, shared bool) {
	recordingID, err := requestedRecordingMetricID(r)
	if err != nil {
		util.WriteError(w, http.StatusBadRequest, err.Error())
		return
	}
	selectedIDs, err := requestedRecordingEnrichmentIDs(r)
	if err != nil {
		util.WriteError(w, http.StatusBadRequest, err.Error())
		return
	}
	if recordingID > 0 && len(selectedIDs) > 0 {
		util.WriteError(w, http.StatusBadRequest, "recording_id and recording_ids cannot be combined")
		return
	}
	ctx, cancel := context.WithTimeout(r.Context(), recordingJoinedProgressTimeout)
	defer cancel()
	var ids []int64
	if len(selectedIDs) > 0 {
		ids, err = s.recordingMetricSelectedIDs(ctx, accountID, selectedIDs, shared)
	} else {
		ids, err = s.recordingMetricScopeIDs(ctx, accountID, recordingID, shared)
	}
	if err != nil {
		writeRecordingMetricError(w, err, "load joined progress")
		return
	}
	key := recordingMetricCacheKey{AccountID: accountID, RecordingID: recordingID, Shared: shared, Scope: recordingMetricScopeSignature(ids)}
	progress, err := loadRecordingMetricCachedSWR(ctx, &s.recordingProgressCache, key, recordingJoinedProgressTimeout, recordingProgressCacheTTL, recordingProgressStaleTTL, recordingMetricFailureTTL, s.recordingMetricHeavyWorkSlots(), s.recordingMetricWorkSlots(), func(loadCtx context.Context) (map[int64]recordingJoinedProgress, error) {
		return s.recordingJoinedProgressForAccount(loadCtx, accountID, ids)
	})
	if err != nil {
		log.Printf("recording joined progress failed account_id=%d: %v", accountID, err)
		writeRecordingMetricError(w, err, "load joined progress")
		return
	}
	items := make([]recordingJoinedProgressItem, 0, len(ids))
	for _, id := range ids {
		value := progress[id]
		items = append(items, recordingJoinedProgressItem{
			RecordingID: id, SourceDurationMS: value.SourceDurationMS,
			JoinedReadyMS: value.JoinedReadyMS, Percent: value.Percent,
		})
	}
	if direction := recordingJoinedSortDirection(r.URL.Query().Get("sort")); direction != 0 {
		sort.SliceStable(items, func(i, j int) bool {
			left := recordingJoinedProgress{SourceDurationMS: items[i].SourceDurationMS, JoinedReadyMS: items[i].JoinedReadyMS, Percent: items[i].Percent}
			right := recordingJoinedProgress{SourceDurationMS: items[j].SourceDurationMS, JoinedReadyMS: items[j].JoinedReadyMS, Percent: items[j].Percent}
			return recordingJoinedComesFirst(items[i].RecordingID, items[j].RecordingID, left, right, direction)
		})
	}
	w.Header().Set("Cache-Control", "private, no-store")
	util.WriteJSON(w, http.StatusOK, map[string]any{"items": items})
}

func (s *Server) populateRecordingListJoinedProgressBins(ctx context.Context, accountID int64, recordingIDs []int64, bins map[int64][]recordingHealthBin) error {
	type binRef struct {
		recordingID int64
		index       int
	}
	refs := make([]binRef, 0, len(recordingIDs)*recentHealthBinCount)
	binRecordingIDs := make([]int64, 0, cap(refs))
	starts := make([]time.Time, 0, cap(refs))
	ends := make([]time.Time, 0, cap(refs))
	for _, recordingID := range recordingIDs {
		for index, bin := range bins[recordingID] {
			refs = append(refs, binRef{recordingID: recordingID, index: index})
			binRecordingIDs = append(binRecordingIDs, recordingID)
			starts = append(starts, bin.Start)
			ends = append(ends, bin.End)
		}
	}
	if len(refs) == 0 {
		return nil
	}
	progress, err := s.recordingJoinedProgressForBins(ctx, accountID, binRecordingIDs, starts, ends)
	if err != nil {
		return err
	}
	if len(progress) != len(refs) {
		return errors.New("joined health bin count mismatch")
	}
	for index, ref := range refs {
		bin := &bins[ref.recordingID][ref.index]
		bin.SourceDurationMS = progress[index].SourceDurationMS
		bin.JoinedReadyMS = progress[index].JoinedReadyMS
	}
	return nil
}
