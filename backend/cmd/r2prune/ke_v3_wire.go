package main

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	awshttp "github.com/aws/aws-sdk-go-v2/aws/transport/http"
	"github.com/aws/aws-sdk-go-v2/service/s3"
	"github.com/daydemir/stoarama/backend/internal/r2"
	"github.com/jackc/pgx/v5"
)

// keV3Store is the live store for retire --basis v3-custody. Each batch (at most keV3BatchSize keys) goes through
// the unchanged #797 wire guard with one more admission in the same transaction G, under the same locks:
//  1. the gate is still within its reviewed age;
//  2. 0333's loader, NAS day-lane and per-key try-locks (ke_v3_wire_locks), then the public generation pin row
//     FOR SHARE NOWAIT, which must still be the live generation --served was built from: every pin write (the
//     compare-and-set and the Best-14 cutover) updates that row, so the served set cannot change before the send;
//  3. a pre-check: custody at the gate's size and ETag on this endpoint, recorded under an older receipt than this
//     gate, never attempted, and no live refusal;
//  4. an exact HEAD per key: HTTP 200, the custody size and ETag, no version id;
//  5. before anything is attempted: no multipart upload in the bucket, at least keV3SendReserve left on the wire's
//     clock, and the gate within its age until that clock runs out, so a byte mismatch, a stale upload, a slow
//     provider or an aging gate burns no key;
//  6. this run's attempt rows, committed on a second connection, so a key is never sent twice;
//  7. ke_v3_retire_admit (custody, this run's attempt for this gate, not retired, no live refusal).
//
// The store's own send then checks for multipart uploads and sends the one DeleteObjects. After the guard returns,
// every attempted key is read back: only an exact HTTP 404 records it absent. Anything else stays held and is
// reported; nothing is retried, and only ke-v3-reconcile's HEAD can resolve it.
type keV3Store struct {
	store
	want   map[string]keV3Custody
	gate   keV3Gate
	maxAge time.Duration
	run    string
	list   string
	// servedLive is the live generation the run's --served list (live + rollback keys) was built from.
	servedLive string
}

func (s keV3Store) DeleteObjects(ctx context.Context, keys []string) ([]string, map[string]string, error) {
	marked := false
	inner := s.store
	inner.wireGuard = func(ctx context.Context, bucket string, keys []string, send func(context.Context) error) error {
		return r2PruneLiveWireWith(ctx, bucket, s.endpointSHA, s.opened, keys, func(ctx context.Context, tx pgx.Tx) error {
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
	if !marked {
		return deleted, failed, err
	}
	held, gone := s.readback(ctx, keys)
	if gone != nil {
		gone = fmt.Errorf("readback: %w", gone)
	}
	if err = errors.Join(err, gone); err != nil {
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
	var ok bool
	if err := tx.QueryRow(ctx, "SELECT ke_v3_wire_locks($1)", keys).Scan(&ok); err != nil {
		return fmt.Errorf("KE V3 wire locks: %w", err)
	}
	if !ok {
		return errors.New("KE V3 wire blocked: a loader, the NAS day lane or a key lock is busy")
	}
	var pin string
	if err := tx.QueryRow(ctx, "SELECT generation FROM gss_public_generation_pin WHERE singleton FOR SHARE NOWAIT").Scan(&pin); err != nil {
		return errors.New("KE V3 wire blocked: the public generation pin is busy or missing")
	}
	if pin != s.servedLive {
		return fmt.Errorf("KE V3 wire refused: the public pin is %s, not %s, the live generation --served was built from", pin, s.servedLive)
	}
	sizes, etags := make([]int64, len(keys)), make([]string, len(keys))
	for i, k := range keys {
		sizes[i], etags[i] = s.want[k].Size, s.want[k].ETag
	}
	var key, why string
	err := tx.QueryRow(ctx, `WITH u AS (SELECT * FROM unnest($1::text[], $2::bigint[], $3::text[]) WITH ORDINALITY u(k, s, e, o)),
 c AS (SELECT u.*, c.id, c.size_bytes, c.etag, c.stream_id, c.first_day, c.last_day, x.endpoint_sha256, x.verified_at,
   x.receipt_sha256 FROM u LEFT JOIN ke_v3_custody c ON c.object_key = u.k LEFT JOIN ke_v3_receipts x ON x.id = c.receipt_id),
 r AS (SELECT * FROM ke_v3_refusals($1::text[], ARRAY(SELECT stream_id FROM c ORDER BY o),
   ARRAY(SELECT first_day FROM c ORDER BY o), ARRAY(SELECT last_day FROM c ORDER BY o)))
 SELECT k, why FROM (SELECT c.k, CASE WHEN c.id IS NULL THEN 'no_custody'
  WHEN c.size_bytes <> c.s OR c.etag <> c.e THEN 'custody_differs_from_gate'
  WHEN c.endpoint_sha256 <> $4 THEN 'custody_on_another_endpoint'
  WHEN c.receipt_sha256 = $5 OR c.verified_at >= $6 THEN 'gate_not_newer_than_custody'
  WHEN EXISTS(SELECT 1 FROM ke_v3_retire_attempts a WHERE a.custody_id = c.id) THEN 'attempted_before'
  ELSE (SELECT r.why FROM r WHERE r.k = c.k) END FROM c) v(k, why)
 WHERE why IS NOT NULL LIMIT 1`, keys, sizes, etags, s.endpointSHA, s.gate.ReceiptSHA, s.gate.VerifiedAt).Scan(&key, &why)
	if err == nil {
		return fmt.Errorf("KE key %s refused before its attempt: %s", key, why)
	} else if !errors.Is(err, pgx.ErrNoRows) {
		return fmt.Errorf("KE V3 pre-check: %w", err)
	}
	for _, k := range keys {
		status, size, etag, version, err := s.headExact(ctx, k)
		if err != nil || status != http.StatusOK || size != s.want[k].Size || etag != s.want[k].ETag || version != "" {
			return fmt.Errorf("KE key %s is not its V3 custody object at the wire (HTTP %d, %d bytes, ETag %q, version %q, %v)",
				k, status, size, etag, version, err)
		}
	}
	if err := r2.RequireNoMultipartUploads(ctx, s.s3, s.bucket); err != nil {
		return fmt.Errorf("KE V3 wire refused before its attempt: %w", err)
	}
	deadline, ok := ctx.Deadline()
	if !ok || time.Until(deadline) < keV3SendReserve {
		return fmt.Errorf("KE V3 wire refused before its attempt: under %s left on the wire's clock", keV3SendReserve)
	}
	// The gate must stay within its age until the wire's clock runs out, so the send's own age check never holds a
	// key this batch is about to attempt.
	if err := keV3Fresh(s.gate, s.maxAge-time.Until(deadline)); err != nil {
		return fmt.Errorf("KE V3 wire refused before its attempt: %w", err)
	}
	mark, err := pgx.Connect(ctx, "")
	if err != nil {
		return errors.New("KE V3 attempt database unavailable")
	}
	defer mark.Close(context.Background())
	if _, err := mark.Exec(ctx, "SET lock_timeout = '5s'"); err != nil {
		return err
	}
	if err := keV3Attempts(ctx, mark, keys, s.run, s.list, s.gate.ReceiptSHA); err != nil {
		return fmt.Errorf("KE V3 attempt: %w", err)
	}
	*marked = true
	if _, err := tx.Exec(ctx, "SELECT ke_v3_retire_admit($1, $2, $3)", keys, s.run, s.gate.ReceiptSHA); err != nil {
		return fmt.Errorf("KE V3 wire admission: %w", err)
	}
	return nil
}

// readback HEADs every attempted key once and records the exact-404 ones absent. held names every other key and
// what its HEAD answered.
func (s keV3Store) readback(ctx context.Context, keys []string) (map[string]string, error) {
	held := map[string]string{}
	var absent []string
	for _, k := range keys {
		status, _, _, _, err := s.headExact(ctx, k)
		if err == nil && status == http.StatusNotFound {
			absent = append(absent, k)
			continue
		}
		held[k] = fmt.Sprintf("held: readback HTTP %d %v", status, err)
	}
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
	return held, pgx.BeginTxFunc(ctx, conn, pgx.TxOptions{}, func(tx pgx.Tx) error {
		return keV3Absent(ctx, tx, absent, runs, s.endpointSHA)
	})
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
