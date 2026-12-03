package r2

import (
	"context"
	"encoding/base64"
	"encoding/hex"
	"errors"
	"fmt"
	"io"
	"log"
	"net"
	"net/http"
	"syscall"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	awshttp "github.com/aws/aws-sdk-go-v2/aws/transport/http"
	"github.com/aws/aws-sdk-go-v2/service/s3"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
)

// Exact repair identities are bound to the requested key, not a redirect
// target. The ordinary R2 client allows same-authority HTTPS redirects; this
// scoped path refuses every redirect and disables SDK retries.
func (c *Client) repairHTTPClient() *http.Client {
	return &http.Client{
		Transport:     c.deleteTransport,
		CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse },
	}
}

func (c *Client) strictRepairClient() *Client {
	bound := *c
	bound.s3 = s3.New(c.s3.Options(), func(o *s3.Options) {
		o.Retryer = aws.NopRetryer{}
		o.HTTPClient = c.repairHTTPClient()
	})
	bound.presigner = s3.NewPresignClient(bound.s3)
	return &bound
}

func repairHTTPStatus(err error, status int) bool {
	var responseErr *awshttp.ResponseError
	return errors.As(err, &responseErr) && responseErr.HTTPStatusCode() == status
}

// OpenExactRepairSource opens a HEAD-pinned original generation with no
// redirects. The controller must hash every byte before local reconstruction.
func (c *Client) OpenExactRepairSource(ctx context.Context, key string, size int64) (io.ReadCloser, error) {
	strict := c.strictRepairClient()
	head, err := strict.Head(ctx, key)
	if err != nil || head.SizeBytes != size || head.ETag == "" {
		return nil, errors.New("original HEAD identity unavailable")
	}
	rc, err := strict.OpenExact(ctx, key, head.ETag, head.VersionID)
	if err != nil {
		return nil, errors.New("original exact GET unavailable")
	}
	return rc, nil
}

// ForRepairRecovery binds the existing conditional writer to one immutable
// repair scope row. It cannot be combined with collation recovery.
func (c *Client) ForRepairRecovery(clipID int64) (*Client, error) {
	if clipID <= 0 || c.repairRecoveryScopeID != 0 || c.collationRecoveryHourID != "" || c.writerDB == nil {
		return nil, errors.New("invalid exact repair writer binding")
	}
	bound := c.strictRepairClient()
	bound.repairRecoveryScopeID = clipID
	return bound, nil
}

// repairSession pins one connection and the admission and per-intent session
// locks across the durable marker transaction and actual HTTP request. Never
// return a connection carrying a session lock to the pool.
func (c *Client) repairSession(ctx context.Context, op int64) (*pgxpool.Conn, func(), error) {
	conn, err := c.writerDB.Acquire(ctx)
	if err != nil {
		return nil, nil, errors.New("repair intent connection unavailable")
	}
	release := func() {
		cleanup, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		if _, err := conn.Exec(cleanup, "SELECT pg_advisory_unlock_all()"); err != nil {
			_ = conn.Conn().Close(cleanup)
		}
		conn.Release()
	}
	for _, q := range []string{
		"SELECT pg_try_advisory_lock_shared(7343226011187)",
		"SELECT pg_try_advisory_lock_shared(7343226011230)",
	} {
		var ok bool
		if err := conn.QueryRow(ctx, q).Scan(&ok); err != nil || !ok {
			release()
			return nil, nil, errors.New("repair writer admission busy")
		}
	}
	var ok bool
	if err := conn.QueryRow(ctx, "SELECT pg_try_advisory_lock(repair_recovery_intent_lock($1))", op).Scan(&ok); err != nil || !ok {
		release()
		return nil, nil, errors.New("repair intent in flight")
	}
	return conn, release, nil
}

func completeRepairIntent(conn *pgxpool.Conn, op int64) error {
	ctx, cancel := context.WithTimeout(context.Background(), time.Minute)
	defer cancel()
	tag, err := conn.Exec(ctx, `UPDATE r2_retirement_writer_operations SET completed_at=clock_timestamp()
		WHERE id=$1 AND completed_at IS NULL AND repair_recovery_scope_id IS NOT NULL`, op)
	if err != nil || tag.RowsAffected() != 1 {
		return fmt.Errorf("repair intent %d completion not durable", op)
	}
	return nil
}

const (
	repairMaxAttempts     = 3
	repairAttemptTimeout  = 2 * time.Minute
	repairReadbackTimeout = 20 * time.Second
	repairVerifyAttempts  = 5
	// Preserve the reviewed total verification deadline and durable PUT
	// reserve, while giving a stalled connection a shorter lifetime.
	repairVerifyBudget = 273 * time.Second
	// Reserve one full PUT and both possible checks before committing a
	// durable attempt. Do not spend an attempt on an exhausted CLI budget.
	repairWriteReserve = repairAttemptTimeout + 2*repairVerifyBudget + 5*time.Second
	// Overall cap across PUTs, bounded read-only verification and DB work.
	// The Python watchdog is deliberately longer than this deadline.
	RepairRecoveryPutBudget = 16 * time.Minute
)

type repairPutClass string

const (
	repairPutOK              repairPutClass = "ok"
	repairPutTimeout         repairPutClass = "timeout"
	repairPutConnectionReset repairPutClass = "connection_reset"
	repairPutHTTP412         repairPutClass = "http_412"
	repairPutHTTP5xx         repairPutClass = "http_5xx"
	repairPutHTTP4xx         repairPutClass = "http_4xx"
	repairPutOther           repairPutClass = "other"
)

func classifyRepairPut(err error) repairPutClass {
	if err == nil {
		return repairPutOK
	}
	var response *awshttp.ResponseError
	if errors.As(err, &response) {
		status := response.HTTPStatusCode()
		switch {
		case status == http.StatusPreconditionFailed:
			return repairPutHTTP412
		case status >= 500 && status < 600:
			return repairPutHTTP5xx
		case status >= 400 && status < 500:
			return repairPutHTTP4xx
		}
	}
	var network net.Error
	if errors.Is(err, context.DeadlineExceeded) || (errors.As(err, &network) && network.Timeout()) {
		return repairPutTimeout
	}
	if errors.Is(err, syscall.ECONNRESET) {
		return repairPutConnectionReset
	}
	return repairPutOther
}

type repairVerifyClass string
type repairVerifyPhase string

const (
	verifyHead            repairVerifyPhase = "head"
	verifyGet             repairVerifyPhase = "get"
	verifyOK              repairVerifyClass = "ok"
	verifyAbsent          repairVerifyClass = "absent"
	verifyTimeout         repairVerifyClass = "timeout"
	verifyConnectionReset repairVerifyClass = "connection_reset"
	verifyHTTP5xx         repairVerifyClass = "http_5xx"
	verifyHTTP403         repairVerifyClass = "http_403"
	verifyGet404          repairVerifyClass = "get_404"
	verifyChanged         repairVerifyClass = "identity_changed"
	verifyRedirect        repairVerifyClass = "redirect"
	verifyMismatch        repairVerifyClass = "mismatch"
	verifyOther           repairVerifyClass = "other"
)

func classifyRepairVerification(phase repairVerifyPhase, err error) repairVerifyClass {
	if err == nil {
		return verifyOK
	}
	if errors.Is(err, errImmutableMismatch) {
		return verifyMismatch
	}
	var response *awshttp.ResponseError
	if errors.As(err, &response) {
		switch status := response.HTTPStatusCode(); {
		case status == http.StatusNotFound:
			if phase == verifyHead {
				return verifyAbsent
			}
			return verifyGet404
		case status == http.StatusPreconditionFailed:
			return verifyChanged
		case status == http.StatusForbidden:
			return verifyHTTP403
		case status >= 300 && status < 400:
			return verifyRedirect
		case status >= 500 && status < 600:
			return verifyHTTP5xx
		default:
			return verifyOther
		}
	}
	switch classifyRepairPut(err) {
	case repairPutTimeout:
		return verifyTimeout
	case repairPutConnectionReset:
		return verifyConnectionReset
	default:
		return verifyOther
	}
}

func transientRepairVerification(class repairVerifyClass) bool {
	return class == verifyTimeout || class == verifyConnectionReset || class == verifyHTTP5xx
}

// Only a strict HEAD 404 before any present HEAD counts as absent. After
// a successful HEAD, all GET retries use that SAME pinned ETag/version.
// Changed identity, missing GET, redirects, mismatches and other errors
// stop; a transient read failure never grants another PUT by itself.
func (c *Client) repairDestinationExact(ctx context.Context, key string, size int64, sha string, op int64, checkNumber int) (ObjectHead, bool, error) {
	transport, ok := c.deleteTransport.(*http.Transport)
	if !ok || transport == nil {
		return ObjectHead{}, false, errors.New("repair verification transport cannot isolate connections")
	}
	budget, cancelBudget := context.WithTimeout(ctx, repairVerifyBudget)
	defer cancelBudget()
	var head ObjectHead
	pinned := false
	for attempt := 1; attempt <= repairVerifyAttempts; attempt++ {
		if budget.Err() != nil {
			break
		}
		// A fresh transport has no shared connection pool with the prior
		// attempt or PUT. Do not reuse even this attempt's idle connection.
		isolated := transport.Clone()
		isolated.DisableKeepAlives = true
		bound := *c
		bound.deleteTransport = isolated
		strict := bound.strictRepairClient()
		read, cancel := context.WithTimeout(budget, repairReadbackTimeout)
		cleanup := func() {
			cancel()
			isolated.CloseIdleConnections()
		}
		report := func(phase repairVerifyPhase, err error, start time.Time) repairVerifyClass {
			class := classifyRepairVerification(phase, err)
			log.Printf("repair_verify_attempt intent_id=%d check=%d attempt=%d phase=%s class=%s elapsed_ms=%d", op, checkNumber, attempt, phase, class, time.Since(start).Milliseconds())
			return class
		}
		var class repairVerifyClass
		if !pinned {
			start := time.Now()
			h, err := strict.Head(read, key)
			if err == nil && (h.ETag == "" || h.SizeBytes != size) {
				err = errImmutableMismatch
			}
			class = report(verifyHead, err, start)
			if class == verifyAbsent {
				cleanup()
				return ObjectHead{}, true, nil
			}
			if err == nil {
				head = h
				pinned = true
			}
		}
		if pinned {
			start := time.Now()
			h, err := strict.readBackHeadExact(read, key, head, size, sha)
			class = report(verifyGet, err, start)
			if err == nil {
				cleanup()
				return h, false, nil
			}
		}
		cleanup()
		if !transientRepairVerification(class) || attempt == repairVerifyAttempts {
			break
		}
		timer := time.NewTimer(time.Duration(attempt) * time.Second)
		select {
		case <-budget.Done():
			timer.Stop()
			return ObjectHead{}, false, errors.New("repair destination verification deadline")
		case <-timer.C:
		}
	}
	return ObjectHead{}, false, errors.New("repair destination exact verification unverified")
}

func repairWriteBudgetAvailable(ctx context.Context) bool {
	deadline, bounded := ctx.Deadline()
	return ctx.Err() == nil && (!bounded || time.Until(deadline) >= repairWriteReserve)
}

func (c *Client) putRepairRecovery(ctx context.Context, in *s3.PutObjectInput, size int64, sha string) (ObjectHead, bool, error) {
	if c.writerDB == nil || c.collationRecoveryHourID != "" || c.repairRecoveryScopeID <= 0 ||
		aws.ToString(in.IfNoneMatch) != "*" || aws.ToString(in.Bucket) != c.bucket || aws.ToInt64(in.ContentLength) != size {
		return ObjectHead{}, false, errors.New("invalid exact repair writer binding")
	}
	body, ok := in.Body.(io.ReadSeeker)
	if !ok {
		return ObjectHead{}, false, errors.New("exact repair requires rewindable input")
	}
	key := aws.ToString(in.Key)
	digest, err := hex.DecodeString(sha)
	if err != nil || len(digest) != 32 {
		return ObjectHead{}, false, errors.New("invalid repair checksum")
	}
	in.ChecksumSHA256 = aws.String(base64.StdEncoding.EncodeToString(digest))
	endpoint := c.EndpointSHA256()
	var op int64
	// A stopped intent is the same operation, not a new retry budget.
	// The unique open-scope index still excludes a concurrent insert.
	err = c.writerDB.QueryRow(ctx, `SELECT id FROM r2_retirement_writer_operations
		WHERE repair_recovery_scope_id=$1 AND completed_at IS NULL`, c.repairRecoveryScopeID).Scan(&op)
	if errors.Is(err, pgx.ErrNoRows) {
		err = c.writerDB.QueryRow(ctx, `INSERT INTO r2_retirement_writer_operations
			(bucket,repair_endpoint_sha256,repair_recovery_scope_id,object_key,size_bytes,sha256)
			VALUES($1,$2,$3,$4,$5,$6) RETURNING id`, c.bucket, endpoint,
			c.repairRecoveryScopeID, key, size, sha).Scan(&op)
	}
	if err != nil {
		return ObjectHead{}, false, errors.New("repair intent admission refused")
	}
	conn, release, err := c.repairSession(ctx, op)
	if err != nil {
		return ObjectHead{}, false, fmt.Errorf("repair intent %d retained: admission unavailable", op)
	}
	defer release()

	// Recheck under the per-intent session lock, including the live scope,
	// fence, original catalog identity and durable cumulative attempt count.
	var attempts int
	err = conn.QueryRow(ctx, `SELECT coalesce(
		(SELECT max(r.attempt) FROM repair_recovery_wire_retries r WHERE r.intent_id=o.id),
		CASE WHEN o.repair_wire_started_at IS NULL THEN 0 ELSE 1 END)
		FROM r2_retirement_writer_operations o WHERE o.id=$1 AND o.completed_at IS NULL
		AND o.bucket=$2 AND o.repair_endpoint_sha256=$3 AND o.repair_recovery_scope_id=$4
		AND o.object_key=$5 AND o.size_bytes=$6 AND o.sha256=$7
		AND repair_recovery_write(o.bucket,o.repair_endpoint_sha256,o.repair_recovery_scope_id,o.object_key,o.size_bytes,o.sha256)`,
		op, c.bucket, endpoint, c.repairRecoveryScopeID, key, size, sha).Scan(&attempts)
	if err != nil || attempts < 0 || attempts > repairMaxAttempts {
		return ObjectHead{}, false, fmt.Errorf("repair intent %d retained: exact identity or attempt history refused", op)
	}
	retain := func(reason string) (ObjectHead, bool, error) {
		return ObjectHead{}, false, fmt.Errorf("repair intent %d retained: %s", op, reason)
	}
	// Before any attempted marker, there cannot have been a wire request.
	// Preserve the existing no-write completion on an initial failed check.
	// After any marker, only exact byte readback can complete the intent.
	failedCheck := func() (ObjectHead, bool, error) {
		if attempts == 0 {
			if err := completeRepairIntent(conn, op); err != nil {
				return ObjectHead{}, false, err
			}
			return ObjectHead{}, false, errors.New("repair destination unverified; no PUT")
		}
		return retain("repair destination unverified")
	}
	confirmedCreated := false
	checkNumber := 0
	checkDestination := func() (ObjectHead, bool, error) {
		checkNumber++
		return c.repairDestinationExact(ctx, key, size, sha, op, checkNumber)
	}
	for {
		head, absent, err := checkDestination()
		if err != nil {
			return failedCheck()
		}
		if !absent {
			if err := completeRepairIntent(conn, op); err != nil {
				return ObjectHead{}, false, err
			}
			return head, confirmedCreated, nil
		}
		if attempts >= repairMaxAttempts {
			return retain("attempt budget exhausted; destination absent")
		}
		if attempts > 0 {
			// An earlier request may land after HEAD 404. Backoff, recheck,
			// and still use If-None-Match with the same checksum on every PUT.
			timer := time.NewTimer(time.Duration(attempts) * time.Second)
			select {
			case <-ctx.Done():
				timer.Stop()
				return retain("retry deadline")
			case <-timer.C:
			}
			head, absent, err = checkDestination()
			if err != nil {
				return failedCheck()
			}
			if !absent {
				if err := completeRepairIntent(conn, op); err != nil {
					return ObjectHead{}, false, err
				}
				return head, confirmedCreated, nil
			}
		}
		if offset, err := body.Seek(0, io.SeekStart); err != nil || offset != 0 {
			return retain("repair input rewind failed")
		}
		if !repairWriteBudgetAvailable(ctx) {
			return retain("insufficient time for full PUT and verification; no PUT")
		}
		// Commit each marker before the actual wire transaction. Attempt 1
		// remains immutable; attempts 2/3 append durable bound-session rows.
		if attempts == 0 {
			_, err = conn.Exec(ctx, "SELECT repair_recovery_mark_wire($1,$2)", op, endpoint)
		} else {
			var marked int
			err = conn.QueryRow(ctx, "SELECT repair_recovery_mark_retry($1,$2)", op, endpoint).Scan(&marked)
			if err == nil && marked != attempts+1 {
				err = errors.New("unexpected retry marker")
			}
		}
		if err != nil {
			return retain("attempt marker unverified; no PUT")
		}
		attempts++
		wire, err := conn.Begin(ctx)
		if err != nil {
			return retain("wire unavailable; no PUT")
		}
		rollback := func() error {
			cleanup, cancel := context.WithTimeout(context.Background(), 5*time.Second)
			defer cancel()
			return wire.Rollback(cleanup)
		}
		if _, err = wire.Exec(ctx, "SELECT repair_recovery_admit_wire($1,$2)", op, endpoint); err != nil {
			_ = rollback()
			return retain("wire admission refused; no PUT")
		}
		// One provider attempt per committed marker; the strict client
		// refuses redirects and SDK retries. Check exact bytes even after an
		// error, never infer a completed intent from a PUT response alone.
		putCtx, cancel := context.WithTimeout(ctx, repairAttemptTimeout)
		_, putErr := c.s3.PutObject(putCtx, in, func(o *s3.Options) {
			o.Retryer = aws.NopRetryer{}
			o.HTTPClient = c.repairHTTPClient()
		})
		cancel()
		log.Printf("repair_put_attempt intent_id=%d attempt=%d class=%s", op, attempts, classifyRepairPut(putErr))
		confirmedCreated = putErr == nil
		if err := rollback(); err != nil {
			return retain("wire session unverified")
		}
	}
}

// SettleRepairRecoveryIntent reconciles exactly one stopped operation. An
// attempted but absent PUT never settles on a timer or a fresh 404 alone.
func (c *Client) SettleRepairRecoveryIntent(ctx context.Context, op int64) error {
	if c.writerDB == nil || op <= 0 {
		return errors.New("repair settlement requires exact intent and database")
	}
	c = c.strictRepairClient()
	conn, release, err := c.repairSession(ctx, op)
	if err != nil {
		return err
	}
	defer release()
	var key, sha string
	var size int64
	var attempted bool
	err = conn.QueryRow(ctx, `SELECT o.object_key,o.size_bytes,o.sha256,o.repair_wire_started_at IS NOT NULL
		FROM r2_retirement_writer_operations o JOIN repair_recovery_scope s ON s.clip_id=o.repair_recovery_scope_id
		WHERE o.id=$1 AND o.completed_at IS NULL AND o.bucket=$2 AND o.repair_endpoint_sha256=$3
		AND s.bucket=o.bucket AND s.endpoint_sha256=o.repair_endpoint_sha256
		AND s.repaired_key=o.object_key AND s.repaired_size=o.size_bytes AND s.repaired_sha256=o.sha256`,
		op, c.bucket, c.EndpointSHA256()).Scan(&key, &size, &sha, &attempted)
	if err != nil {
		return errors.New("repair settlement identity refused")
	}
	if _, err := c.Head(ctx, key); repairHTTPStatus(err, http.StatusNotFound) {
		if attempted {
			return errors.New("attempted repaired PUT is absent; intent retained")
		}
		return completeRepairIntent(conn, op)
	} else if err != nil {
		return errors.New("repair settlement HEAD unavailable; intent retained")
	}
	if _, err := c.readBackExact(ctx, key, size, sha); err != nil {
		return errors.New("repair settlement exact readback unverified; intent retained")
	}
	return completeRepairIntent(conn, op)
}
