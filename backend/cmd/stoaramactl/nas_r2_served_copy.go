package main

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"sync"
	"sync/atomic"
	"time"

	"github.com/daydemir/stoarama/backend/internal/api"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
	"golang.org/x/sync/errgroup"
)

// The served roster read spans every live output; it is far slower than one
// queue item and runs once per invocation.
const nasServedQueueReadTimeout = "300s"

type nasServedQueueSummary struct {
	Unrouted   int64    `json:"unrouted"`
	Allocated  int64    `json:"allocated"`
	Candidates int      `json:"candidates"`
	Bytes      int64    `json:"bytes"`
	OverCap    int      `json:"over_fast_copy_cap"`
	Queued     int64    `json:"queued"`
	Refused    int64    `json:"refused"`
	Refusals   []string `json:"refusals,omitempty"`
	Applied    bool     `json:"applied"`
}

// queueNASR2ServedCopy with apply allocates a source ID to, and queues, every
// live served file with no usable catalogue route and no served queue row yet. It is the served registry minus what the
// queue already holds, so a rerun queues only what a new generation added.
// Each item passes the same admission as a reviewed manifest item; one refused
// item is reported and never stops the rest.
func queueNASR2ServedCopy(ctx context.Context, pool *pgxpool.Pool, bucket string, apply bool) (nasServedQueueSummary, error) {
	sum := nasServedQueueSummary{Applied: apply}
	var items []api.NASR2CopyItem
	err := pgx.BeginFunc(ctx, pool, func(tx pgx.Tx) error {
		if _, err := tx.Exec(ctx, `SET LOCAL statement_timeout='`+nasServedQueueReadTimeout+`'`); err != nil {
			return err
		}
		if err := tx.QueryRow(ctx, `SELECT count(*) FROM (`+api.NASR2ServedCopyUnroutedSQL+`) x`, bucket).Scan(&sum.Unrouted); err != nil {
			return err
		}
		// A dry run is read-only, so it allocates nothing: it reports the
		// unrouted files --apply allocates, queues and validates one by one.
		if apply {
			tag, err := tx.Exec(ctx, api.NASR2ServedCopyAllocateSQL, bucket)
			if err != nil {
				return err
			}
			sum.Allocated = tag.RowsAffected()
		}
		rows, err := tx.Query(ctx, api.NASR2ServedCopyCandidatesSQL, bucket)
		if err != nil {
			return err
		}
		items, err = pgx.CollectRows(rows, func(row pgx.CollectableRow) (api.NASR2CopyItem, error) {
			i := api.NASR2CopyItem{Kind: api.NASR2CopyServed}
			var served string
			err := row.Scan(&i.SourceID, &i.RecordingID, &i.StreamID, &i.Bucket, &i.ObjectKey, &served, &i.SizeBytes, &i.SHA256, &i.StartAt, &i.EndAt)
			i.RelativePath, _ = api.NASR2ServedCopyPath(i.ObjectKey, i.SHA256, served)
			i.StartAt, i.EndAt = i.StartAt.UTC(), i.EndAt.UTC()
			return i, err
		})
		return err
	})
	if err != nil {
		return sum, fmt.Errorf("served roster: %w", err)
	}
	fits := items[:0]
	for _, i := range items {
		if i.SizeBytes > api.NASR2FastCopyMaxFile {
			sum.OverCap++
			continue
		}
		fits = append(fits, i)
		sum.Bytes += i.SizeBytes
	}
	sum.Candidates = len(fits)
	if len(fits) == 0 {
		return sum, nil
	}
	policy, _, err := api.Keep28Policy()
	if err != nil {
		return sum, err
	}
	body, err := json.Marshal(fits)
	if err != nil {
		return sum, err
	}
	digest := sha256.Sum256(body)
	manifest := hex.EncodeToString(digest[:])
	h := nasCopyHeader{Version: 1, PolicySHA256: policy, SourceSHA256: manifest, Items: int64(len(fits)), Bytes: sum.Bytes}
	var next, queued, refused atomic.Int64
	var mu sync.Mutex
	group, work := errgroup.WithContext(ctx)
	for range nasCopyQueueWorkers {
		group.Go(func() error {
			for {
				n := int(next.Add(1) - 1)
				if n >= len(fits) {
					return nil
				}
				i := fits[n]
				if err := queueNASR2CopyItemRetryingLocks(work, pool, h, manifest, i, apply); err != nil {
					if work.Err() != nil {
						return work.Err()
					}
					refused.Add(1)
					mu.Lock()
					if len(sum.Refusals) < 20 {
						sum.Refusals = append(sum.Refusals, fmt.Sprintf("served source %d (%s): %v", i.SourceID, i.ObjectKey, err))
					}
					mu.Unlock()
					continue
				}
				queued.Add(1)
			}
		})
	}
	err = group.Wait()
	sum.Queued, sum.Refused = queued.Load(), refused.Load()
	return sum, err
}

// Bound the whole run: a stuck connection must not hold the autoqueue tick.
const nasServedQueueDeadline = 20 * time.Minute
