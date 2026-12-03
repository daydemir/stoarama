package r2

import (
	"context"
	"encoding/base64"
	"encoding/hex"
	"errors"
	"fmt"
	"net/http"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/s3"
	"github.com/jackc/pgx/v5/pgxpool"
)

// StrictCollationGen3Read uses one request, without redirects, for exact
// manifest, registry and assembly dependency proof.
func (c *Client) StrictCollationGen3Read() *Client { return c.strictRepairClient() }

func (c *Client) VerifyCollationGen3Exact(ctx context.Context, key string, n int64, sha string) (time.Time, error) {
	if _, err := c.strictRepairClient().readBackExact(ctx, key, n, sha); err != nil {
		return time.Time{}, err
	}
	return time.Now().UTC(), nil
}
func (c *Client) CollationGen3Absent(ctx context.Context, key string) (bool, error) {
	_, err := c.strictRepairClient().Head(ctx, key)
	if repairHTTPStatus(err, http.StatusNotFound) {
		return true, nil
	}
	return false, err
}

// One pinned session takes the exclusive existing writer-fence lock and
// exact hour lock before intent creation. It excludes every other writer and
// registration until the entire publication ends. Never return a pooled
// connection with session locks.
func (c *Client) beginGen3Session(ctx context.Context, hour string, drained bool) (*Client, func(), error) {
	if c.writerDB == nil || !isGen3Hour(hour) || c.repairRecoveryScopeID != 0 || c.gen3WriterConn != nil {
		return nil, nil, errors.New("gen3 pinned session identity invalid")
	}
	conn, err := c.writerDB.Acquire(ctx)
	if err != nil {
		return nil, nil, errors.New("gen3 writer DB unavailable")
	}
	release := func() {
		cleanup, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		if _, err := conn.Exec(cleanup, "SELECT pg_advisory_unlock_all()"); err != nil {
			_ = conn.Conn().Close(cleanup)
		}
		conn.Release()
	}
	var locked bool
	if err := conn.QueryRow(ctx, "SELECT pg_try_advisory_lock(7343226011187)").Scan(&locked); err != nil || !locked {
		release()
		return nil, nil, errors.New("gen3 global writer admission busy")
	}
	if err := conn.QueryRow(ctx, "SELECT pg_try_advisory_lock(collation_gen3_hour_lock($1))", hour).Scan(&locked); err != nil || !locked {
		release()
		return nil, nil, errors.New("gen3 hour already active")
	}
	if err := conn.QueryRow(ctx, `SELECT EXISTS(SELECT 1 FROM r2_retirement_writer_fences f JOIN collation_gen3_approvals a ON a.endpoint_sha256=f.endpoint_sha256 WHERE f.bucket=$1 AND f.endpoint_sha256=$2 AND a.hour_id=$3)`, c.bucket, c.EndpointSHA256(), hour).Scan(&locked); err != nil || !locked {
		release()
		return nil, nil, errors.New("gen3 exact bucket/endpoint admission refused")
	}
	if drained {
		if err := conn.QueryRow(ctx, `SELECT NOT EXISTS(SELECT 1 FROM r2_retirement_writer_operations WHERE completed_at IS NULL)`).Scan(&locked); err != nil || !locked {
			release()
			return nil, nil, errors.New("gen3 writer intents not drained")
		}
	}
	bound := c.ForCollationRecovery(hour)
	bound.gen3WriterConn = conn
	return bound, release, nil
}
func (c *Client) BeginCollationGen3Publication(ctx context.Context, hour string) (*Client, func(), error) {
	return c.beginGen3Session(ctx, hour, true)
}

// A fixed ten-minute window is too short for Jelly's demonstrated slow
// upstream. Allow five minutes of overhead plus the full bytes at a
// conservative 100 kB/s. Still one bounded attempt; no retry on timeout.
func gen3PutBudget(n int64) time.Duration {
	return 5*time.Minute + time.Duration((n+99_999)/100_000)*time.Second
}

func completeGen3Intent(conn *pgxpool.Conn, op int64) error {
	ctx, cancel := context.WithTimeout(context.Background(), time.Minute)
	defer cancel()
	tag, err := conn.Exec(ctx, `UPDATE r2_retirement_writer_operations SET completed_at=clock_timestamp()
 WHERE id=$1 AND completed_at IS NULL AND collation_recovery_hour_id LIKE '%__generation-3'`, op)
	if err != nil || tag.RowsAffected() != 1 {
		return fmt.Errorf("gen3 intent %d completion not durable", op)
	}
	return nil
}
func (c *Client) putGen3Recovery(ctx context.Context, in *s3.PutObjectInput, n int64, sha string) (ObjectHead, bool, error) {
	if c.gen3WriterConn == nil {
		// Ordinary exact gen3 restores use the same strict single-operation
		// admission. New approvals use BeginCollationGen3Publication across parts.
		bound, release, err := c.BeginCollationGen3Publication(ctx, c.collationRecoveryHourID)
		if err != nil {
			return ObjectHead{}, false, err
		}
		defer release()
		return bound.putGen3Recovery(ctx, in, n, sha)
	}
	conn := c.gen3WriterConn
	key := aws.ToString(in.Key)
	digest, err := hex.DecodeString(sha)
	if err != nil {
		return ObjectHead{}, false, err
	}
	in.ChecksumSHA256 = aws.String(base64.StdEncoding.EncodeToString(digest))
	var op int64
	// Intent and marker commit separately on this pinned session. No request
	// follows an unverified intent or marker commit.
	if err := conn.QueryRow(ctx, `INSERT INTO r2_retirement_writer_operations(bucket,collation_recovery_hour_id,object_key,size_bytes,sha256,gen3_endpoint_sha256)
 VALUES($1,$2,$3,$4,$5,$6) RETURNING id`, c.bucket, c.collationRecoveryHourID, key, n, sha, c.EndpointSHA256()).Scan(&op); err != nil {
		return ObjectHead{}, false, errors.New("gen3 exact intent admission refused")
	}
	finishNoWrite := func(cause error) (ObjectHead, bool, error) {
		if err := completeGen3Intent(conn, op); err != nil {
			return ObjectHead{}, false, err
		}
		return ObjectHead{}, false, cause
	}
	if _, err := c.Head(ctx, key); err == nil {
		head, err := c.readBackExact(ctx, key, n, sha)
		if err != nil {
			return finishNoWrite(errors.New("gen3 existing object differs or unverified; no PUT"))
		}
		if err := completeGen3Intent(conn, op); err != nil {
			return ObjectHead{}, false, err
		}
		return head, false, nil
	} else if !repairHTTPStatus(err, http.StatusNotFound) {
		return finishNoWrite(errors.New("gen3 HEAD failed; no PUT"))
	}
	if _, err := conn.Exec(ctx, "SELECT collation_gen3_mark_wire($1)", op); err != nil {
		return ObjectHead{}, false, fmt.Errorf("gen3 intent %d marker unverified; no PUT", op)
	}
	wire, err := conn.Begin(ctx)
	if err != nil {
		return finishNoWrite(errors.New("gen3 wire unavailable; no PUT"))
	}
	defer wire.Rollback(context.Background())
	if _, err := wire.Exec(ctx, "SELECT collation_v2_recovery_admit_wire($1)", op); err != nil {
		_ = wire.Rollback(context.Background())
		return finishNoWrite(errors.New("gen3 wire admission refused; no PUT"))
	}
	putCtx, cancel := context.WithTimeout(ctx, gen3PutBudget(n))
	_, putErr := c.s3.PutObject(putCtx, in)
	cancel()
	refused := repairHTTPStatus(putErr, http.StatusPreconditionFailed)
	if putErr != nil && !refused {
		return ObjectHead{}, false, fmt.Errorf("gen3 intent %d retained: PUT uncertain", op)
	}
	head, err := c.readBackExact(ctx, key, n, sha)
	if err != nil {
		if refused {
			_ = wire.Rollback(context.Background())
			return finishNoWrite(errors.New("gen3 conditional PUT refused and destination unverified"))
		}
		return ObjectHead{}, false, fmt.Errorf("gen3 intent %d retained: readback unverified", op)
	}
	if err := wire.Rollback(context.Background()); err != nil {
		return ObjectHead{}, false, fmt.Errorf("gen3 intent %d retained: wire session lost", op)
	}
	if err := completeGen3Intent(conn, op); err != nil {
		return ObjectHead{}, false, err
	}
	return head, !refused, nil
}

// Settle only one exact stopped operation under the same pinned locks. A
// never-marked operation can close on strict absence; an attempted-but-absent
// operation retains its intent indefinitely.
func (c *Client) SettleCollationGen3Intent(ctx context.Context, op int64) error {
	if c.writerDB == nil || op <= 0 {
		return errors.New("gen3 intent identity required")
	}
	var hour string
	if err := c.writerDB.QueryRow(ctx, `SELECT collation_recovery_hour_id FROM r2_retirement_writer_operations
 WHERE id=$1 AND bucket=$2 AND completed_at IS NULL AND collation_recovery_hour_id LIKE '%__generation-3'`, op, c.bucket).Scan(&hour); err != nil {
		return errors.New("gen3 intent missing")
	}
	bound, release, err := c.beginGen3Session(ctx, hour, false)
	if err != nil {
		return err
	}
	defer release()
	conn := bound.gen3WriterConn
	var key, sha string
	var n int64
	var attempted bool
	if err := conn.QueryRow(ctx, `SELECT object_key,size_bytes,sha256,gen3_wire_started_at IS NOT NULL
 FROM r2_retirement_writer_operations WHERE id=$1 AND bucket=$2 AND collation_recovery_hour_id=$3
 AND completed_at IS NULL AND gen3_endpoint_sha256=$4 AND collation_gen3_write(bucket,collation_recovery_hour_id,object_key,size_bytes,sha256)`, op, c.bucket, hour, c.EndpointSHA256()).Scan(&key, &n, &sha, &attempted); err != nil {
		return errors.New("gen3 settlement exact identity unavailable")
	}
	if _, err := bound.Head(ctx, key); repairHTTPStatus(err, http.StatusNotFound) {
		if attempted {
			return errors.New("attempted gen3 PUT absent; intent retained")
		}
		return completeGen3Intent(conn, op)
	} else if err != nil {
		return errors.New("gen3 settlement HEAD unavailable")
	}
	if _, err := bound.readBackExact(ctx, key, n, sha); err != nil {
		return err
	}
	return completeGen3Intent(conn, op)
}
