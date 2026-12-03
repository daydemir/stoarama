package r2

import (
	"context"
	"encoding/base64"
	"encoding/hex"
	"errors"
	"fmt"
	"io"
	"net/http"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	awshttp "github.com/aws/aws-sdk-go-v2/aws/transport/http"
	"github.com/aws/aws-sdk-go-v2/service/s3"
	"github.com/jackc/pgx/v5/pgxpool"
)

// Exact repair identities are bound to the requested key, not a redirect
// target. The ordinary R2 client allows same-authority HTTPS redirects; this
// scoped path refuses every redirect and retries no network attempt.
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

func (c *Client) putRepairRecovery(ctx context.Context, in *s3.PutObjectInput, size int64, sha string) (ObjectHead, bool, error) {
	if c.writerDB == nil || c.collationRecoveryHourID != "" || c.repairRecoveryScopeID <= 0 {
		return ObjectHead{}, false, errors.New("invalid exact repair writer binding")
	}
	key := aws.ToString(in.Key)
	digest, err := hex.DecodeString(sha)
	if err != nil {
		return ObjectHead{}, false, errors.New("invalid repair checksum")
	}
	in.ChecksumSHA256 = aws.String(base64.StdEncoding.EncodeToString(digest))
	endpoint := c.EndpointSHA256()
	var op int64
	// Auto-commit before any PUT. A second open operation for the exact scope
	// row is refused by SQL, even after process or connection loss.
	if err := c.writerDB.QueryRow(ctx, `INSERT INTO r2_retirement_writer_operations
		(bucket,repair_endpoint_sha256,repair_recovery_scope_id,object_key,size_bytes,sha256)
		VALUES($1,$2,$3,$4,$5,$6) RETURNING id`, c.bucket, endpoint,
		c.repairRecoveryScopeID, key, size, sha).Scan(&op); err != nil {
		return ObjectHead{}, false, errors.New("repair intent admission refused")
	}
	conn, release, err := c.repairSession(ctx, op)
	if err != nil {
		return ObjectHead{}, false, fmt.Errorf("repair intent %d retained: admission unavailable", op)
	}
	defer release()
	finishNoWrite := func(cause error) (ObjectHead, bool, error) {
		if err := completeRepairIntent(conn, op); err != nil {
			return ObjectHead{}, false, err
		}
		return ObjectHead{}, false, cause
	}
	if _, err := c.Head(ctx, key); err == nil {
		head, err := c.readBackExact(ctx, key, size, sha)
		if err != nil {
			return finishNoWrite(errors.New("existing repaired object differs or cannot be verified; no PUT"))
		}
		if err := completeRepairIntent(conn, op); err != nil {
			return ObjectHead{}, false, err
		}
		return head, false, nil
	} else if !repairHTTPStatus(err, http.StatusNotFound) {
		return finishNoWrite(errors.New("repair destination HEAD failed; no PUT"))
	}
	// This marker auto-commits in a separate statement on the pinned session.
	// A later rollback/session loss cannot erase it.
	if _, err := conn.Exec(ctx, "SELECT repair_recovery_mark_wire($1,$2)", op, endpoint); err != nil {
		// Commit result may be unknown; leave open rather than infer absence.
		return ObjectHead{}, false, fmt.Errorf("repair intent %d marker unverified; no PUT", op)
	}
	wire, err := conn.Begin(ctx)
	if err != nil {
		return finishNoWrite(errors.New("repair wire unavailable; no PUT"))
	}
	defer wire.Rollback(context.Background())
	if _, err := wire.Exec(ctx, "SELECT repair_recovery_admit_wire($1,$2)", op, endpoint); err != nil {
		_ = wire.Rollback(context.Background())
		return finishNoWrite(errors.New("repair wire admission refused; no PUT"))
	}
	// One provider attempt, no redirect, no SDK retry. The same bytes are
	// checksum-bound and the conditional header prevents replacement.
	putCtx, cancel := context.WithTimeout(ctx, 2*time.Minute)
	_, putErr := c.s3.PutObject(putCtx, in, func(o *s3.Options) {
		o.Retryer = aws.NopRetryer{}
		o.HTTPClient = c.repairHTTPClient()
	})
	cancel()
	// Only an explicit 412 is reconciled here; any other response/timeout
	// preserves the open intent. Never retry a possibly delivered PUT.
	refused := repairHTTPStatus(putErr, http.StatusPreconditionFailed)
	if putErr != nil && !refused {
		return ObjectHead{}, false, fmt.Errorf("repair intent %d retained: PUT outcome uncertain", op)
	}
	head, err := c.readBackExact(ctx, key, size, sha)
	if err != nil {
		if refused {
			_ = wire.Rollback(context.Background())
			return finishNoWrite(errors.New("repair conditional PUT refused and destination unverified"))
		}
		return ObjectHead{}, false, fmt.Errorf("repair intent %d retained: readback unverified", op)
	}
	if err := wire.Rollback(context.Background()); err != nil {
		return ObjectHead{}, false, fmt.Errorf("repair intent %d retained: wire session unverified", op)
	}
	if err := completeRepairIntent(conn, op); err != nil {
		return ObjectHead{}, false, err
	}
	return head, !refused, nil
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
