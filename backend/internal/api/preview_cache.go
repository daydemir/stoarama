package api

import (
	"container/list"
	"context"
	"fmt"
	"sync"
	"time"

	"github.com/daydemir/stoarama/backend/internal/r2"
)

const (
	previewKeyCacheMaxEntries = 8192
	previewKeyCacheTTL        = 10 * time.Minute
	previewVerifyConcurrency  = 16
	previewCleanupTimeout     = 15 * time.Second
)

type previewKeyCacheEntry struct {
	key       string
	expiresAt time.Time
	elem      *list.Element
}

// previewKeyCache caches R2 object keys that were recently confirmed to exist
// via HEAD. Only positive hits are cached (404s are never cached). The zero
// value is ready to use.
type previewKeyCache struct {
	mu      sync.Mutex
	entries map[string]*previewKeyCacheEntry
	order   list.List
}

func (c *previewKeyCache) has(key string, now time.Time) bool {
	c.mu.Lock()
	defer c.mu.Unlock()
	e, ok := c.entries[key]
	if !ok {
		return false
	}
	if !now.Before(e.expiresAt) {
		c.order.Remove(e.elem)
		delete(c.entries, key)
		return false
	}
	c.order.MoveToFront(e.elem)
	return true
}

func (c *previewKeyCache) put(key string, now time.Time) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.entries == nil {
		c.entries = make(map[string]*previewKeyCacheEntry)
	}
	if e, ok := c.entries[key]; ok {
		e.expiresAt = now.Add(previewKeyCacheTTL)
		c.order.MoveToFront(e.elem)
		return
	}
	for len(c.entries) >= previewKeyCacheMaxEntries {
		back := c.order.Back()
		if back == nil {
			break
		}
		old := back.Value.(*previewKeyCacheEntry)
		c.order.Remove(back)
		delete(c.entries, old.key)
	}
	e := &previewKeyCacheEntry{key: key, expiresAt: now.Add(previewKeyCacheTTL)}
	e.elem = c.order.PushFront(e)
	c.entries[key] = e
}

func (c *previewKeyCache) invalidate(key string) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if e, ok := c.entries[key]; ok {
		c.order.Remove(e.elem)
		delete(c.entries, key)
	}
}

// verifyPreviewCandidates verifies candidate object keys across streams in
// parallel while checking each stream's candidates sequentially in priority
// order and stopping at the first hit. Stale 404 rows are collected and cleaned
// up afterward on a bounded detached context so parallel GETs cannot saturate
// the database connection pool.
func (s *Server) verifyPreviewCandidates(ctx context.Context, candidates []previewObjectCandidate) (map[int64]string, error) {
	if len(candidates) == 0 {
		return map[int64]string{}, nil
	}
	type streamGroup struct {
		streamID   int64
		candidates []previewObjectCandidate
	}
	groups := make([]streamGroup, 0, len(candidates))
	indexByStream := make(map[int64]int)
	for _, c := range candidates {
		idx, ok := indexByStream[c.StreamID]
		if !ok {
			idx = len(groups)
			indexByStream[c.StreamID] = idx
			groups = append(groups, streamGroup{streamID: c.StreamID})
		}
		groups[idx].candidates = append(groups[idx].candidates, c)
	}

	out := make(map[int64]string, len(groups))
	var (
		outMu     sync.Mutex
		stale     []previewObjectCandidate
		firstErr  error
		verifyCtx context.Context
		cancel    context.CancelFunc
	)
	verifyCtx, cancel = context.WithCancel(ctx)
	defer cancel()

	workers := previewVerifyConcurrency
	if len(groups) < workers {
		workers = len(groups)
	}
	jobs := make(chan streamGroup, len(groups))
	for _, g := range groups {
		jobs <- g
	}
	close(jobs)

	now := time.Now()
	var wg sync.WaitGroup
	for i := 0; i < workers; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for g := range jobs {
				if verifyCtx.Err() != nil {
					return
				}
				for _, c := range g.candidates {
					if verifyCtx.Err() != nil {
						return
					}
					if s.previewKeys.has(c.ObjectKey, now) {
						outMu.Lock()
						out[g.streamID] = c.ObjectKey
						outMu.Unlock()
						break
					}
					if _, err := s.r2.Head(verifyCtx, c.ObjectKey); err != nil {
						if r2.IsNotFound(err) {
							s.previewKeys.invalidate(c.ObjectKey)
							outMu.Lock()
							stale = append(stale, c)
							outMu.Unlock()
							continue
						}
						outMu.Lock()
						if firstErr == nil {
							firstErr = fmt.Errorf("verify preview object %s: %w", c.ObjectKey, err)
							cancel()
						}
						outMu.Unlock()
						return
					}
					s.previewKeys.put(c.ObjectKey, time.Now())
					outMu.Lock()
					out[g.streamID] = c.ObjectKey
					outMu.Unlock()
					break
				}
			}
		}()
	}
	wg.Wait()

	if len(stale) > 0 && s.pool != nil && s.r2 != nil {
		cleanupCtx, cleanupCancel := context.WithTimeout(context.WithoutCancel(ctx), previewCleanupTimeout)
		for _, c := range stale {
			if cleanupCtx.Err() != nil {
				break
			}
			_ = s.cleanupStalePreviewObjectReference(cleanupCtx, c)
		}
		cleanupCancel()
	}
	if firstErr != nil {
		return nil, firstErr
	}
	return out, nil
}
