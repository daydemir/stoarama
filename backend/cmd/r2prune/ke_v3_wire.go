package main

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"sync"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	awshttp "github.com/aws/aws-sdk-go-v2/aws/transport/http"
	"github.com/aws/aws-sdk-go-v2/service/s3"
	"github.com/daydemir/stoarama/backend/internal/r2"
	"github.com/jackc/pgx/v5"
)

// keV3HeadConcurrency bounds concurrent exact HEAD calls in admit and readback.
const keV3HeadConcurrency = 32

// keV3Store is the live store for retire --basis v3-custody. Each batch (at most keV3BatchSize keys) goes through
// the unchanged #797 wire guard with one more admission in the same transaction G, under the same locks:
//  1. the gate is still within its reviewed age;
//  2. inside the #797 fence, before its survivor and hold checks: 0333's loader, NAS day-lane and per-key try-locks
//     (ke_v3_wire_locks), then the pin row and the publication_freeze row FOR SHARE NOWAIT through the DeleteObjects,
//     which must be the frozen tuple this run read (keV3Frozen: the registry's generation at current.json's ETag);
//     under them, each key's live waivers name the per-(set, key) holds the fence passes over (keV3LiveSkips);
//  3. a pre-check: custody at the gate's size and ETag on this endpoint, recorded under an older receipt than this
//     gate, never attempted, and no live refusal;
//  4. an exact HEAD per key: HTTP 200, the custody size and ETag, no version id;
//  5. before anything is attempted: current.json unchanged since the run read it (no generation published), no
//     multipart upload in the bucket, at least keV3SendReserve left on the wire's
//     clock, and the gate within its age until that clock runs out, so a byte mismatch, a stale upload, a slow
//     provider or an aging gate burns no key;
//  6. this run's attempt rows, committed on a second connection, so a key is never sent twice;
//  7. ke_v3_retire_admit (custody, this run's attempt for this gate, not retired, no live refusal).
//
// The store's own send then checks for multipart uploads and sends the one DeleteObjects. After the guard returns,
// every attempted key is read back: only an exact HTTP 404 records it absent. Anything else stays held and is
// reported; nothing is retried, and only ke-v3-reconcile's HEAD can resolve it. Last, the tripwire (keV3Tripwire)
// re-reads the frozen tuple and current.json: it cannot undo a DeleteObjects, so a mismatch stops the run loudly.
type keV3Store struct {
	store
	want   map[string]keV3Custody
	gate   keV3Gate
	maxAge time.Duration
	run    string
	list   string
	// reg is the served set the run read from the R2 registry; its keys never reach this store.
	reg keV3Registry
}

func (s keV3Store) DeleteObjects(ctx context.Context, keys []string) ([]string, map[string]string, error) {
	marked := false
	inner := s.store
	inner.wireGuard = func(ctx context.Context, bucket string, keys, _ []string, send func(context.Context) error) error {
		frozen := func(ctx context.Context, tx pgx.Tx) error { return keV3Frozen(ctx, tx, s.reg) }
		return r2PruneLiveWireWith(ctx, bucket, s.endpointSHA, s.opened, keys, keV3LiveSkips(keys, frozen), func(ctx context.Context, tx pgx.Tx) error {
			return s.admit(ctx, tx, keys, &marked)
		}, func(ctx context.Context) error {
			// The gate's age is checked once more at the send; admit already required it to hold past the wire's clock.
			if err := keV3Fresh(s.gate, s.maxAge); err != nil {
				return err
			}
			return send(ctx)
		})
	}
	deleted, failed, err := inner.DeleteObjects(ctx, keys)
	if err != nil {
		err = wireRefusalOrPass("KE V3 DeleteObjects", err)
	}
	if !marked {
		return deleted, failed, err
	}
	held, gone := s.readback(ctx, keys)
	if gone != nil {
		gone = fmt.Errorf("readback: %w", gone)
	}
	if err = errors.Join(err, gone, s.tripwire(ctx)); err != nil {
		return nil, nil, fmt.Errorf("%w (held after readback: %d of %d)", err, len(held), len(keys))
	}
	// The ledger says what the readback proved: an exact 404 is deleted whatever the wire answered for it.
	deleted = deleted[:0]
	for _, k := range keys {
		if why, ok := held[k]; ok {
			failed[k] = why
		} else {
			delete(failed, k)
			deleted = append(deleted, k)
		}
	}
	return deleted, failed, nil
}

// keV3SendReserve is the least time the wire's clock must still hold when a batch is attempted: the admission, the
// store's multipart check and the one DeleteObjects all follow the attempt.
const keV3SendReserve = 10 * time.Second

func (s keV3Store) admit(ctx context.Context, tx pgx.Tx, keys []string, marked *bool) error {
	if err := keV3Fresh(s.gate, s.maxAge); err != nil {
		return err
	}
	for _, k := range keys {
		if s.reg.Keys[k] {
			return wireBlocked{msg: fmt.Sprintf("KE key %s is served by the pinned generation %s: it never reaches the wire", k, s.reg.Live)}
		}
	}
	sizes, etags := make([]int64, len(keys)), make([]string, len(keys))
	for i, k := range keys {
		sizes[i], etags[i] = s.want[k].Size, s.want[k].ETag
	}
	var key, why string
	err := tx.QueryRow(ctx, `WITH u AS (SELECT * FROM unnest($1::text[], $2::bigint[], $3::text[]) WITH ORDINALITY u(k, s, e, o)),
 c AS (SELECT u.*, c.id, c.size_bytes, c.etag, c.stream_id, c.first_day, c.last_day, x.endpoint_sha256, x.receipt_sha256,
   x.stat_receipt_sha256, x.stat_verified_at FROM u LEFT JOIN ke_v3_custody c ON c.object_key = u.k LEFT JOIN ke_v3_receipts x ON x.id = c.receipt_id),
 r AS (SELECT * FROM ke_v3_refusals($1::text[], ARRAY(SELECT stream_id FROM c ORDER BY o),
   ARRAY(SELECT first_day FROM c ORDER BY o), ARRAY(SELECT last_day FROM c ORDER BY o)))
 SELECT k, why FROM (SELECT c.k, CASE WHEN c.id IS NULL THEN 'no_custody'
  WHEN c.size_bytes <> c.s OR c.etag <> c.e THEN 'custody_differs_from_gate'
  WHEN c.endpoint_sha256 <> $4 THEN 'custody_on_another_endpoint'
  WHEN c.receipt_sha256 <> $5 THEN 'gate_not_custody_receipt'
  WHEN c.stat_verified_at IS NULL THEN 'custody_has_no_stat_baseline'
  WHEN c.stat_receipt_sha256 = $6 OR c.stat_verified_at >= $7 THEN 'gate_not_newer_than_custody'
  WHEN EXISTS(SELECT 1 FROM ke_v3_retire_attempts a WHERE a.custody_id = c.id) THEN 'attempted_before'
  ELSE (SELECT r.why FROM r WHERE r.k = c.k) END FROM c) v(k, why)
 WHERE why IS NOT NULL LIMIT 1`, keys, sizes, etags, s.endpointSHA, s.gate.ReceiptSHA, s.gate.StatReceiptSHA,
		s.gate.StatVerifiedAt).Scan(&key, &why)
	if err == nil {
		return wireBlocked{msg: fmt.Sprintf("KE key %s refused before its attempt: %s", key, why)}
	} else if !errors.Is(err, pgx.ErrNoRows) {
		return wireRefusal("KE V3 pre-check", err)
	}
	if err := s.admitHeads(ctx, keys); err != nil {
		return err
	}
	if err := s.reg.unchanged(ctx, s.s3, s.bucket); err != nil {
		return wireRefusalOrPass("KE V3 wire refused before its attempt", err)
	}
	if err := r2.RequireNoMultipartUploads(ctx, s.s3, s.bucket); err != nil {
		// writer_admission.go returns only fixed errors.New texts here (no wrapped SDK error), so the reason is ours
		// and stays; an outer refusal would reduce anything else.
		return wireBlocked{msg: "KE V3 wire refused before its attempt: " + err.Error()}
	}
	deadline, ok := ctx.Deadline()
	if !ok || time.Until(deadline) < keV3SendReserve {
		return wireBlocked{msg: fmt.Sprintf("KE V3 wire refused before its attempt: under %s left on the wire's clock", keV3SendReserve)}
	}
	// The gate must stay within its age until the wire's clock runs out, so the send's own age check never holds a
	// key this batch is about to attempt.
	if err := keV3Fresh(s.gate, s.maxAge-time.Until(deadline)); err != nil {
		return wireBlocked{msg: "KE V3 wire refused before its attempt: " + err.Error()}
	}
	mark, err := pgx.Connect(ctx, "")
	if err != nil {
		return errors.New("KE V3 attempt database unavailable")
	}
	defer mark.Close(context.Background())
	if _, err := mark.Exec(ctx, "SET lock_timeout = '5s'"); err != nil {
		return wireRefusal("KE V3 attempt database unavailable", err)
	}
	if err := keV3Attempts(ctx, mark, keys, s.run, s.list, s.gate.ReceiptSHA, s.gate.StatReceiptSHA); err != nil {
		return wireRefusalOrPass("KE V3 attempt", err)
	}
	*marked = true
	if _, err := tx.Exec(ctx, "SELECT ke_v3_retire_admit($1, $2, $3, $4)", keys, s.run, s.gate.ReceiptSHA, s.gate.StatReceiptSHA); err != nil {
		return wireRefusal("KE V3 wire admission", err)
	}
	return nil
}

// tripwire is the end-of-batch check (phase2b-design-v3.7 G12): the freeze row still frozen at this run's tuple, the
// pin naming it, and current.json at its ETag. It is not a guard (the DeleteObjects is sent): a mismatch stops the run
// with KE V3 TRIPWIRE, which the run wrapper alerts to the lead and the NAS owner.
func (s keV3Store) tripwire(ctx context.Context) error {
	conn, err := pgx.Connect(ctx, "")
	if err != nil {
		return errors.New("KE V3 TRIPWIRE: database unavailable for the end-of-batch freeze check: stop and alert the lead and the NAS owner")
	}
	defer conn.Close(context.Background())
	var gen, etag string
	err = conn.QueryRow(ctx, `SELECT ke_v3_frozen_pin(), current_etag FROM publication_freeze`).Scan(&gen, &etag)
	var why string
	switch {
	case err != nil:
		why = wireNote("freeze check", err)
	case gen != s.reg.Live || etag != s.reg.ETag:
		why = fmt.Sprintf("frozen tuple %s at %s, this run read %s at %s", gen, etag, s.reg.Live, s.reg.ETag)
	default:
		if err = s.reg.unchanged(ctx, s.s3, s.bucket); err != nil {
			var blocked wireBlocked
			if errors.As(err, &blocked) {
				why = blocked.msg
			} else {
				why = wireNote("current.json check", err)
			}
		}
	}
	if why != "" {
		return fmt.Errorf("KE V3 TRIPWIRE: the publication moved under the run (%s): stop and alert the lead and the NAS owner", why)
	}
	return nil
}

func (s keV3Store) admitHeads(ctx context.Context, keys []string) error {
	type headResult struct {
		status  int
		size    int64
		etag    string
		version string
		err     error
		bad     bool
		genuine bool
	}
	results := make([]headResult, len(keys))
	headCtx, cancel := context.WithCancel(ctx)
	defer cancel()
	sem := make(chan struct{}, keV3HeadConcurrency)
	var wg sync.WaitGroup
	for i, k := range keys {
		want := s.want[k]
		wg.Add(1)
		go func(i int, k string, want keV3Custody) {
			defer wg.Done()
			select {
			case sem <- struct{}{}:
				defer func() { <-sem }()
			case <-headCtx.Done():
				results[i] = headResult{err: headCtx.Err(), bad: true}
				return
			}
			status, size, etag, version, err := s.headExact(headCtx, k)
			bad := err != nil || status != http.StatusOK || size != want.Size || etag != want.ETag || version != ""
			genuine := bad && ((err == nil && status > 0) || headCtx.Err() == nil)
			results[i] = headResult{status: status, size: size, etag: etag, version: version, err: err, bad: bad, genuine: genuine}
			if bad {
				cancel()
			}
		}(i, k, want)
	}
	wg.Wait()
	// Report the first genuine mismatch/error (never masked by a secondary cancellation from another key).
	firstBad := -1
	for i, r := range results {
		if !r.bad {
			continue
		}
		if firstBad < 0 {
			firstBad = i
		}
		if r.genuine {
			return wireRefusal(fmt.Sprintf("KE key %s is not its V3 custody object at the wire (HTTP %d, %d bytes, ETag %q, version %q)",
				keys[i], r.status, r.size, r.etag, r.version), r.err)
		}
	}
	if firstBad >= 0 {
		r := results[firstBad]
		return wireRefusal(fmt.Sprintf("KE key %s is not its V3 custody object at the wire (HTTP %d, %d bytes, ETag %q, version %q)",
			keys[firstBad], r.status, r.size, r.etag, r.version), r.err)
	}
	return nil
}

type headStatusResult struct {
	status int
	err    error
}

// headStatuses runs no-retry HEADs for every key in keys with bounded concurrency and returns results in keys order.
func (s store) headStatuses(ctx context.Context, keys []string) []headStatusResult {
	results := make([]headStatusResult, len(keys))
	sem := make(chan struct{}, keV3HeadConcurrency)
	var wg sync.WaitGroup
	for i, k := range keys {
		wg.Add(1)
		go func(i int, k string) {
			defer wg.Done()
			sem <- struct{}{}
			defer func() { <-sem }()
			status, _, _, _, err := s.headExact(ctx, k)
			results[i] = headStatusResult{status: status, err: err}
		}(i, k)
	}
	wg.Wait()
	return results
}

func (s keV3Store) readbackHeads(ctx context.Context, keys []string) ([]string, map[string]string) {
	results := s.headStatuses(ctx, keys)
	held := map[string]string{}
	var absent []string
	for i, k := range keys {
		r := results[i]
		if r.err == nil && r.status == http.StatusNotFound {
			absent = append(absent, k)
			continue
		}
		held[k] = fmt.Sprintf("held: readback HTTP %d", r.status)
		if r.err != nil {
			held[k] += " " + wireNote("head", r.err)
		}
	}
	return absent, held
}

// readback HEADs every attempted key once and records the exact-404 ones absent. held names every other key and
// what its HEAD answered.
func (s keV3Store) readback(ctx context.Context, keys []string) (map[string]string, error) {
	absent, held := s.readbackHeads(ctx, keys)
	if len(absent) == 0 {
		return held, nil
	}
	conn, err := pgx.Connect(ctx, "")
	if err != nil {
		return held, errors.New("KE V3 absent database unavailable")
	}
	defer conn.Close(context.Background())
	runs := make([]string, len(absent))
	for i := range runs {
		runs[i] = s.run
	}
	err = pgx.BeginTxFunc(ctx, conn, pgx.TxOptions{}, func(tx pgx.Tx) error {
		return keV3Absent(ctx, tx, absent, runs, s.endpointSHA)
	})
	if err != nil {
		err = wireRefusalOrPass("KE V3 absent record failed", err)
	}
	return held, err
}

// headExact is one no-retry HEAD and the exact status it answered: 200 with the object's size, ETag and version id,
// or the provider's HTTP error status (a 404 is an answer, not an error). Anything without a raw status is an error.
func (s store) headExact(ctx context.Context, key string) (int, int64, string, string, error) {
	out, err := s.s3.HeadObject(ctx, &s3.HeadObjectInput{Bucket: aws.String(s.bucket), Key: aws.String(key)}, func(o *s3.Options) {
		o.Retryer = noRetry()
	})
	var re *awshttp.ResponseError
	if errors.As(err, &re) && re.Response != nil {
		return re.Response.StatusCode, 0, "", "", nil
	}
	if err != nil {
		return 0, 0, "", "", err
	}
	status, err := rawStatus(out.ResultMetadata)
	if err != nil || out.ContentLength == nil {
		return 0, 0, "", "", fmt.Errorf("head %q: no raw status or content length", key)
	}
	return status, *out.ContentLength, trimETag(aws.ToString(out.ETag)), aws.ToString(out.VersionId), nil
}
