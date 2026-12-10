package r2

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/base64"
	"encoding/hex"
	"errors"
	"fmt"
	"io"
	"mime"
	"net/http"
	"path"
	"strings"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	awsmiddleware "github.com/aws/aws-sdk-go-v2/aws/middleware"
	awshttp "github.com/aws/aws-sdk-go-v2/aws/transport/http"
	awsconfig "github.com/aws/aws-sdk-go-v2/config"
	"github.com/aws/aws-sdk-go-v2/credentials"
	"github.com/aws/aws-sdk-go-v2/feature/s3/manager"
	"github.com/aws/aws-sdk-go-v2/service/s3"
	"github.com/aws/smithy-go"
	smithyhttp "github.com/aws/smithy-go/transport/http"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/daydemir/stoarama/backend/internal/stitchproof"
)

// MaxConditionalPutBytes is R2's exact single-part PUT ceiling: 5 GiB minus
// the 5 MiB request allowance. Larger immutable writes need a separately
// designed conditional multipart protocol; silently falling back would make
// create-only publication overwrite-capable.
const MaxConditionalPutBytes int64 = 5*1024*1024*1024 - 5*1024*1024

type Client struct {
	bucket          string
	s3              *s3.Client
	presigner       *s3.PresignClient
	writerDB        *pgxpool.Pool
	ungatedWriter   bool
	deleteTransport http.RoundTripper
	// collationRecoveryHourID binds every write to one hour of the controller's
	// collation_v2_recovery_scope, the sole collation exception to the writer
	// fence (migration 0262).
	collationRecoveryHourID string
	repairRecoveryScopeID   int64
	collationProfile        func(CollationRecoveryTiming)
}

type Config struct {
	// Required for database-driven writers. Missing admission fails writes closed.
	WriterDB *pgxpool.Pool
	// Explicit standalone credential holder; cannot establish retirement safety.
	// Without a DB or this explicit choice, the client is read-only.
	UngatedWriter bool
	AccountID     string
	AccessKey     string
	SecretKey     string
	Region        string
	Bucket        string
	Endpoint      string
}

type ObjectHead struct {
	LastModified   time.Time
	SHA256Metadata string
	ETag           string
	SizeBytes      int64
	VersionID      string
}

type ObjectInfo struct {
	Key          string
	ETag         string
	SizeBytes    int64
	LastModified time.Time
}

// PresignedRequest is the complete capability a caller must exercise. Headers
// are part of the SigV4 signature and may not be changed or omitted.
type PresignedRequest struct {
	URL     string
	Method  string
	Headers http.Header
}

func New(ctx context.Context, cfg Config) (*Client, error) {
	if cfg.Region == "" {
		cfg.Region = "auto"
	}
	httpClient := newHTTPSRedirectClient()
	awsCfg, err := awsconfig.LoadDefaultConfig(
		ctx,
		awsconfig.WithRegion(cfg.Region),
		awsconfig.WithClientLogMode(0), // never log signed requests or credentials
		awsconfig.WithCredentialsProvider(credentials.NewStaticCredentialsProvider(cfg.AccessKey, cfg.SecretKey, "")),
		awsconfig.WithHTTPClient(httpClient),
	)
	if err != nil {
		return nil, fmt.Errorf("load aws config: %w", err)
	}

	client := s3.NewFromConfig(awsCfg, func(o *s3.Options) {
		o.UsePathStyle = true
		o.BaseEndpoint = aws.String(cfg.Endpoint)
	})

	return &Client{
		bucket:          cfg.Bucket,
		writerDB:        cfg.WriterDB,
		ungatedWriter:   cfg.UngatedWriter,
		s3:              client,
		presigner:       s3.NewPresignClient(client),
		deleteTransport: httpClient.Transport,
	}, nil
}

func newHTTPSRedirectClient() *http.Client {
	return &http.Client{
		Transport:     awshttp.NewBuildableClient().GetTransport(),
		CheckRedirect: sameAuthorityHTTPSRedirect,
	}
}

func sameAuthorityHTTPSRedirect(req *http.Request, via []*http.Request) error {
	if len(via) == 0 || len(via) >= 10 {
		return http.ErrUseLastResponse
	}
	origin := via[0].URL
	if !strings.EqualFold(req.URL.Scheme, "https") || !strings.EqualFold(req.URL.Host, origin.Host) {
		return http.ErrUseLastResponse
	}
	return nil
}

func (c *Client) Bucket() string { return c.bucket }

func (c *Client) PresignGet(ctx context.Context, key string, ttl time.Duration) (string, error) {
	out, err := c.presigner.PresignGetObject(ctx, &s3.GetObjectInput{
		Bucket: aws.String(c.bucket),
		Key:    aws.String(key),
	}, s3.WithPresignExpires(ttl))
	if err != nil {
		return "", fmt.Errorf("presign get %s: %w", key, err)
	}
	return out.URL, nil
}

// PresignGetExact signs the immutable generation recorded by the caller. The
// downloader must send If-Match with the same quoted ETag on every request.
func (c *Client) PresignGetExact(ctx context.Context, key, etag, versionID string, ttl time.Duration) (string, error) {
	out, err := c.PresignGetExactRequest(ctx, key, etag, versionID, ttl)
	if err != nil {
		return "", err
	}
	return out.URL, nil
}

func (c *Client) PresignGetExactRequest(ctx context.Context, key, etag, versionID string, ttl time.Duration) (PresignedRequest, error) {
	return c.presignGetExactRequest(ctx, key, etag, versionID, "", ttl)
}

// PresignGetExactRangeRequest binds the byte range as well as object identity.
func (c *Client) PresignGetExactRangeRequest(ctx context.Context, key, etag, versionID string, offset, length int64, ttl time.Duration) (PresignedRequest, error) {
	if offset < 0 || length <= 0 || offset > int64(^uint64(0)>>1)-length {
		return PresignedRequest{}, errors.New("invalid exact range")
	}
	return c.presignGetExactRequest(ctx, key, etag, versionID, fmt.Sprintf("bytes=%d-%d", offset, offset+length-1), ttl)
}
func (c *Client) presignGetExactRequest(ctx context.Context, key, etag, versionID, byteRange string, ttl time.Duration) (PresignedRequest, error) {
	clean := cleanETag(etag)
	if clean == "" {
		return PresignedRequest{}, errors.New("presign exact get: etag is required")
	}
	in := &s3.GetObjectInput{
		Bucket:  aws.String(c.bucket),
		Key:     aws.String(key),
		IfMatch: aws.String(`"` + clean + `"`),
	}
	if strings.TrimSpace(versionID) != "" {
		in.VersionId = aws.String(strings.TrimSpace(versionID))
	}
	if byteRange != "" {
		in.Range = aws.String(byteRange)
	}
	out, err := c.presigner.PresignGetObject(ctx, in, s3.WithPresignExpires(ttl))
	if err != nil {
		return PresignedRequest{}, fmt.Errorf("presign exact get %s: %w", key, err)
	}
	return PresignedRequest{URL: out.URL, Method: out.Method, Headers: out.SignedHeader.Clone()}, nil
}

// PresignGetExactDownloadRequest preserves exact-generation If-Match while
// binding the download presentation name. Range remains unsigned for resume.
func (c *Client) PresignGetExactDownloadRequest(ctx context.Context, key, etag, versionID, filename string, ttl time.Duration) (PresignedRequest, error) {
	clean := cleanETag(etag)
	if clean == "" {
		return PresignedRequest{}, errors.New("presign exact download: etag is required")
	}
	if filename == "" || strings.ContainsAny(filename, "\r\n\\") || path.Base(filename) != filename {
		return PresignedRequest{}, errors.New("presign exact download: invalid filename")
	}
	in := &s3.GetObjectInput{Bucket: aws.String(c.bucket), Key: aws.String(key), IfMatch: aws.String(`"` + clean + `"`), ResponseContentDisposition: aws.String(mime.FormatMediaType("attachment", map[string]string{"filename": filename}))}
	if strings.TrimSpace(versionID) != "" {
		in.VersionId = aws.String(strings.TrimSpace(versionID))
	}
	out, err := c.presigner.PresignGetObject(ctx, in, s3.WithPresignExpires(ttl))
	if err != nil {
		return PresignedRequest{}, fmt.Errorf("presign exact download: %w", err)
	}
	return PresignedRequest{URL: out.URL, Method: out.Method, Headers: out.SignedHeader.Clone()}, nil
}

func (c *Client) PresignHeadExactRequest(ctx context.Context, key, etag, versionID string, ttl time.Duration) (PresignedRequest, error) {
	clean := cleanETag(etag)
	if clean == "" {
		return PresignedRequest{}, errors.New("presign exact head: etag is required")
	}
	in := &s3.HeadObjectInput{
		Bucket:  aws.String(c.bucket),
		Key:     aws.String(key),
		IfMatch: aws.String(`"` + clean + `"`),
	}
	if strings.TrimSpace(versionID) != "" {
		in.VersionId = aws.String(strings.TrimSpace(versionID))
	}
	out, err := c.presigner.PresignHeadObject(ctx, in, s3.WithPresignExpires(ttl))
	if err != nil {
		return PresignedRequest{}, fmt.Errorf("presign exact head %s: %w", key, err)
	}
	return PresignedRequest{URL: out.URL, Method: out.Method, Headers: out.SignedHeader.Clone()}, nil
}

// PresignPutCreateOnlyRequest permits one exact immutable object creation. The
// key, media type, length, checksum, and no-overwrite precondition are signed.
func (c *Client) PresignPutCreateOnlyRequest(ctx context.Context, key, contentType string, sizeBytes int64, sha256Hex string, ttl time.Duration) (PresignedRequest, error) {
	ctx, cancel := context.WithTimeout(ctx, time.Minute)
	defer cancel()
	in, err := createOnlyPutInput(c.bucket, key, contentType, sizeBytes, sha256Hex, ttl, false)
	if err != nil {
		return PresignedRequest{}, err
	}
	release, _, err := c.admitWrite(ctx, ttl)
	if err != nil {
		return PresignedRequest{}, err
	}
	defer release()
	return c.signCreateOnlyPut(ctx, in, ttl)
}

// PresignNASSpaceAuditPut signs the create-only PUT of one frozen NAS space
// audit artifact, including the uploader-declared SHA metadata: HEAD can
// corroborate that declaration, but cannot freshly hash the payload. As with a
// restore, the audit row is the writer admission: tx stamps put_expires_at,
// which the r2_writer_space_audit trigger (migration 0298) admits past the
// writer fence only for the exact frozen key, and which the R2 delete gate
// waits out. Key, length and checksum come from that row, never the caller.
func (c *Client) PresignNASSpaceAuditPut(ctx context.Context, tx pgx.Tx, connectionID int64, auditID string, ttl time.Duration) (PresignedRequest, error) {
	if c.writerDB == nil && !c.ungatedWriter {
		return PresignedRequest{}, errors.New("R2 writes require database admission; unbound client is read-only")
	}
	if ttl > 7*24*time.Hour {
		return PresignedRequest{}, errors.New("R2 PUT capability exceeds seven days")
	}
	ctx, cancel := context.WithTimeout(ctx, time.Minute)
	defer cancel()
	var key, sha string
	var size int64
	if err := tx.QueryRow(ctx, `UPDATE nas_space_audits
		SET put_expires_at=GREATEST(put_expires_at,clock_timestamp()+$3::bigint*interval '1 microsecond'+interval '2 minutes')
		WHERE connection_id=$1 AND audit_id=$2 AND state='uploading'
		RETURNING artifact_object_key,artifact_size_bytes,artifact_sha256`,
		connectionID, auditID, ttl.Microseconds()).Scan(&key, &size, &sha); err != nil {
		return PresignedRequest{}, fmt.Errorf("space audit %s is not an admitted upload: %w", auditID, err)
	}
	in, err := createOnlyPutInput(c.bucket, key, "application/gzip", size, sha, ttl, true)
	if err != nil {
		return PresignedRequest{}, err
	}
	return c.signCreateOnlyPut(ctx, in, ttl)
}

// PresignNASRestorePut signs the create-only PUT of one admitted NAS restore:
// a Keep Everything original or a scoped stitched output. Its writer admission
// is the restore row itself: tx must hold that row leased, which the
// r2_writer_restore trigger admits past the writer fence only for
// nas_restore_admitted (migrations 0260, 0263). Like admitWrite's capability
// record, put_expires_at is stamped before signing and outlives the capability,
// so the R2 delete gate (r2_retirement_writes_blocked) sees it. Key, media type,
// length and checksum come from that row, never from the caller.
func (c *Client) PresignNASRestorePut(ctx context.Context, tx pgx.Tx, requestID int64, ttl time.Duration) (PresignedRequest, error) {
	if c.writerDB == nil && !c.ungatedWriter {
		return PresignedRequest{}, errors.New("R2 writes require database admission; unbound client is read-only")
	}
	if ttl > 7*24*time.Hour {
		return PresignedRequest{}, errors.New("R2 PUT capability exceeds seven days")
	}
	ctx, cancel := context.WithTimeout(ctx, time.Minute)
	defer cancel()
	var target, key, contentType, sha, clipBucket string
	var size int64
	if err := tx.QueryRow(ctx, `UPDATE nas_restore_requests q
		SET put_expires_at=GREATEST(put_expires_at,clock_timestamp()+$2::bigint*interval '1 microsecond'+interval '2 minutes')
		WHERE q.id=$1 AND q.state='leased' AND nas_restore_admitted(q)
		RETURNING q.target,q.object_key,q.content_type,q.size_bytes,q.sha256,COALESCE((SELECT c.bucket FROM recording_clips c WHERE c.id=q.clip_id),'')`,
		requestID, ttl.Microseconds()).Scan(&target, &key, &contentType, &size, &sha, &clipBucket); err != nil {
		return PresignedRequest{}, fmt.Errorf("restore %d is not an admitted restore lease: %w", requestID, err)
	}
	// The key alone is not a clip's identity: its catalogued bucket must be the
	// one this capability writes. Stitched outputs have no bucket column; the
	// API's own bucket is the one their catalogue rows were verified in.
	if target != "output" && clipBucket != c.bucket {
		return PresignedRequest{}, fmt.Errorf("restore %d clip bucket %q is not the signing bucket", requestID, clipBucket)
	}
	in, err := createOnlyPutInput(c.bucket, key, contentType, size, sha, ttl, false)
	if err != nil {
		return PresignedRequest{}, err
	}
	return c.signCreateOnlyPut(ctx, in, ttl)
}

func createOnlyPutInput(bucket, key, contentType string, sizeBytes int64, sha256Hex string, ttl time.Duration, metadata bool) (*s3.PutObjectInput, error) {
	if ttl <= 0 {
		return nil, errors.New("PUT capability requires positive TTL")
	}
	if sizeBytes <= 0 {
		return nil, errors.New("presign create-only put: size must be positive")
	}
	digest, err := hex.DecodeString(strings.ToLower(strings.TrimSpace(sha256Hex)))
	if err != nil || len(digest) != 32 {
		return nil, errors.New("presign create-only put: sha256 must be 64 lowercase hex characters")
	}
	in := &s3.PutObjectInput{
		Bucket:         aws.String(bucket),
		Key:            aws.String(key),
		ContentLength:  aws.Int64(sizeBytes),
		ContentType:    aws.String(contentType),
		ChecksumSHA256: aws.String(base64.StdEncoding.EncodeToString(digest)),
		IfNoneMatch:    aws.String("*"),
	}
	if metadata {
		in.Metadata = map[string]string{"sha256": strings.ToLower(strings.TrimSpace(sha256Hex))}
	}
	return in, nil
}

func (c *Client) signCreateOnlyPut(ctx context.Context, in *s3.PutObjectInput, ttl time.Duration) (PresignedRequest, error) {
	out, err := c.presigner.PresignPutObject(ctx, in, s3.WithPresignExpires(ttl))
	if err != nil {
		return PresignedRequest{}, fmt.Errorf("presign create-only put %s: %w", aws.ToString(in.Key), err)
	}
	if ctx.Err() != nil {
		return PresignedRequest{}, errors.New("PUT capability signing expired")
	}
	return PresignedRequest{URL: out.URL, Method: out.Method, Headers: out.SignedHeader.Clone()}, nil
}

// PresignPutSizedRequest permits one PUT of exactly sizeBytes to key. The
// length is signed, so the holder cannot stretch the capability into a larger
// upload. Used for disposable objects such as NAS upload speed probes.
func (c *Client) PresignPutSizedRequest(ctx context.Context, key, contentType string, sizeBytes int64, ttl time.Duration) (PresignedRequest, error) {
	ctx, cancel := context.WithTimeout(ctx, time.Minute)
	defer cancel()
	if ttl <= 0 {
		return PresignedRequest{}, errors.New("PUT capability requires positive TTL")
	}
	if sizeBytes <= 0 {
		return PresignedRequest{}, errors.New("presign sized put: size must be positive")
	}
	release, _, err := c.admitWrite(ctx, ttl)
	if err != nil {
		return PresignedRequest{}, err
	}
	defer release()
	in := &s3.PutObjectInput{
		Bucket:        aws.String(c.bucket),
		Key:           aws.String(key),
		ContentLength: aws.Int64(sizeBytes),
		ContentType:   aws.String(contentType),
	}
	out, err := c.presigner.PresignPutObject(ctx, in, s3.WithPresignExpires(ttl))
	if err != nil {
		return PresignedRequest{}, fmt.Errorf("presign sized put %s: %w", key, err)
	}
	if ctx.Err() != nil {
		return PresignedRequest{}, errors.New("PUT capability signing expired")
	}
	return PresignedRequest{URL: out.URL, Method: out.Method, Headers: out.SignedHeader.Clone()}, nil
}

// PresignGetDownload presigns a GET that sets Content-Disposition: attachment so
// the browser saves the object as filename instead of rendering it inline. The
// filename is quoted into the response-content-disposition query param, honored
// by R2/S3. filename should already be a sensible basename (no path separators).
func (c *Client) PresignGetDownload(ctx context.Context, key, filename string, ttl time.Duration) (string, error) {
	disposition := fmt.Sprintf("attachment; filename=%q", filename)
	out, err := c.presigner.PresignGetObject(ctx, &s3.GetObjectInput{
		Bucket:                     aws.String(c.bucket),
		Key:                        aws.String(key),
		ResponseContentDisposition: aws.String(disposition),
	}, s3.WithPresignExpires(ttl))
	if err != nil {
		return "", fmt.Errorf("presign download %s: %w", key, err)
	}
	return out.URL, nil
}

func (c *Client) PresignPut(ctx context.Context, key, contentType string, ttl time.Duration) (string, error) {
	ctx, cancel := context.WithTimeout(ctx, time.Minute)
	defer cancel()
	if ttl <= 0 {
		return "", errors.New("PUT capability requires positive TTL")
	}
	release, _, err := c.admitWrite(ctx, ttl)
	if err != nil {
		return "", err
	}
	defer release()
	in := &s3.PutObjectInput{
		Bucket: aws.String(c.bucket),
		Key:    aws.String(key),
	}
	if contentType != "" {
		in.ContentType = aws.String(contentType)
	}
	out, err := c.presigner.PresignPutObject(ctx, in, s3.WithPresignExpires(ttl))
	if err != nil {
		return "", fmt.Errorf("presign put %s: %w", key, err)
	}
	if ctx.Err() != nil {
		return "", errors.New("PUT capability signing expired")
	}
	return out.URL, nil
}

func (c *Client) PutBytes(ctx context.Context, key, contentType string, body []byte) (string, error) {
	release, complete, err := c.admitWrite(ctx, 0)
	if err != nil {
		return "", err
	}
	defer release()
	in := &s3.PutObjectInput{
		Bucket: aws.String(c.bucket),
		Key:    aws.String(key),
		Body:   bytes.NewReader(body),
	}
	if contentType != "" {
		in.ContentType = aws.String(contentType)
	}
	out, err := c.s3.PutObject(ctx, in)
	if err != nil {
		return "", fmt.Errorf("put object %s: %w", key, err)
	}
	if err := complete(); err != nil {
		return "", err
	}
	return cleanETag(aws.ToString(out.ETag)), nil
}

func (c *Client) PutReader(ctx context.Context, key, contentType string, body io.Reader) (string, error) {
	release, complete, err := c.admitWrite(ctx, 0)
	if err != nil {
		return "", err
	}
	defer release()
	in := &s3.PutObjectInput{
		Bucket: aws.String(c.bucket),
		Key:    aws.String(key),
		Body:   body,
	}
	if contentType != "" {
		in.ContentType = aws.String(contentType)
	}
	out, err := c.s3.PutObject(ctx, in)
	if err != nil {
		return "", fmt.Errorf("put object %s: %w", key, err)
	}
	if err := complete(); err != nil {
		return "", err
	}
	return cleanETag(aws.ToString(out.ETag)), nil
}

// PutReaderIfAbsentVerified publishes one immutable object and then re-reads
// the exact stored generation. A pre-existing key is accepted only when its
// complete bytes match expectedSize and expectedSHA256. This makes a retry
// after "object written, database transaction failed" safe and reconcilable.
func (c *Client) PutReaderIfAbsentVerified(ctx context.Context, key, contentType string, body io.Reader, expectedSize int64, expectedSHA256 string) (ObjectHead, bool, error) {
	if expectedSize <= 0 || expectedSize > MaxConditionalPutBytes || !isLowerHexSHA256(expectedSHA256) {
		return ObjectHead{}, false, fmt.Errorf("invalid bounded immutable object identity")
	}
	in := &s3.PutObjectInput{
		Bucket:        aws.String(c.bucket),
		Key:           aws.String(key),
		Body:          body,
		ContentLength: aws.Int64(expectedSize),
		IfNoneMatch:   aws.String("*"),
	}
	if contentType != "" {
		in.ContentType = aws.String(contentType)
	}
	if c.repairRecoveryScopeID != 0 {
		return c.putRepairRecovery(ctx, in, expectedSize, expectedSHA256)
	}
	if c.collationRecoveryHourID != "" {
		return c.putCollationRecovery(ctx, in, expectedSize, expectedSHA256)
	}
	release, complete, err := c.admitWrite(ctx, 0)
	if err != nil {
		return ObjectHead{}, false, err
	}
	defer release()
	created := true
	if _, err := c.s3.PutObject(ctx, in); err != nil {
		if !isPreconditionFailed(err) {
			return ObjectHead{}, false, fmt.Errorf("conditional put object %s: %w", key, err)
		}
		created = false
	}
	head, err := c.readBackExact(ctx, key, expectedSize, expectedSHA256)
	if err != nil {
		return ObjectHead{}, false, err
	}
	if err := complete(); err != nil {
		return ObjectHead{}, false, err
	}
	return head, created, nil
}

var errImmutableMismatch = errors.New("immutable object content mismatch")

// readBackExact proves key's current generation holds exactly size bytes with
// sha256 sha, by reading every byte of that generation.
func (c *Client) readBackExact(ctx context.Context, key string, size int64, sha string) (ObjectHead, error) {
	return c.readBackExactProfiled(ctx, key, size, sha, 0)
}

// A nonzero recovery operation ID enables phase timing. The same exact HEAD
// and full generation-bound readback run regardless of profiling.
func (c *Client) readBackExactProfiled(ctx context.Context, key string, size int64, sha string, operationID int64) (ObjectHead, error) {
	start := time.Now()
	head, err := c.Head(ctx, key)
	if operationID != 0 {
		c.reportCollationTiming(operationID, size, CollationReadbackHead, start, err)
	}
	if err != nil {
		return ObjectHead{}, fmt.Errorf("verify immutable object %s: %w", key, err)
	}
	start = time.Now()
	verified, err := c.readBackHeadExact(ctx, key, head, size, sha)
	if operationID != 0 {
		c.reportCollationTiming(operationID, size, CollationReadbackBody, start, err)
	}
	return verified, err
}

// readBackHeadExact verifies the exact generation named by a successful HEAD.
// A subsequent GET failure is never evidence that the destination is absent.
func (c *Client) readBackHeadExact(ctx context.Context, key string, head ObjectHead, size int64, sha string) (ObjectHead, error) {
	if head.ETag == "" || head.SizeBytes != size {
		return ObjectHead{}, fmt.Errorf("%w: %s size got %d want %d", errImmutableMismatch, key, head.SizeBytes, size)
	}
	rc, err := c.OpenExact(ctx, key, head.ETag, head.VersionID)
	if err != nil {
		return ObjectHead{}, fmt.Errorf("verify immutable object %s: %w", key, err)
	}
	h := sha256.New()
	n, copyErr := io.Copy(h, rc)
	closeErr := rc.Close()
	if copyErr != nil {
		return ObjectHead{}, fmt.Errorf("hash immutable object %s: %w", key, copyErr)
	}
	if closeErr != nil {
		return ObjectHead{}, fmt.Errorf("close immutable object %s: %w", key, closeErr)
	}
	if n != size || hex.EncodeToString(h.Sum(nil)) != sha {
		return ObjectHead{}, fmt.Errorf("%w: %s", errImmutableMismatch, key)
	}
	return head, nil
}

func isLowerHexSHA256(raw string) bool {
	if len(raw) != 64 {
		return false
	}
	_, err := hex.DecodeString(raw)
	return err == nil && raw == strings.ToLower(raw)
}

// IsPreconditionFailed reports whether a conditional request (If-Match /
// If-None-Match) was refused because the object generation differs.
func IsPreconditionFailed(err error) bool { return isPreconditionFailed(err) }

func isPreconditionFailed(err error) bool {
	var apiErr smithy.APIError
	if errors.As(err, &apiErr) {
		code := strings.TrimSpace(apiErr.ErrorCode())
		if code == "PreconditionFailed" || code == "412" {
			return true
		}
	}
	var responseErr *awshttp.ResponseError
	return errors.As(err, &responseErr) && responseErr.HTTPStatusCode() == http.StatusPreconditionFailed
}

// PutMultipart uploads body to key using S3 multipart upload with a bounded
// part size, so peak memory stays flat (PartSize * Concurrency) regardless of
// total object size. Use for multi-GB objects on small instances, where a
// single PutObject of the whole body can exhaust memory. R2 is multipart-compatible.
func (c *Client) PutMultipart(ctx context.Context, key, contentType string, body io.Reader) (string, error) {
	release, complete, err := c.admitWrite(ctx, 0)
	if err != nil {
		return "", err
	}
	defer release()
	uploader := manager.NewUploader(c.s3, func(u *manager.Uploader) {
		u.PartSize = 16 * 1024 * 1024 // 16 MiB per part
		u.Concurrency = 2             // ~32 MiB peak buffered
	})
	in := &s3.PutObjectInput{
		Bucket: aws.String(c.bucket),
		Key:    aws.String(key),
		Body:   body,
	}
	if contentType != "" {
		in.ContentType = aws.String(contentType)
	}
	out, err := uploader.Upload(ctx, in)
	if err != nil {
		return "", fmt.Errorf("multipart put %s: %w", key, err)
	}
	if err := complete(); err != nil {
		return "", err
	}
	return cleanETag(aws.ToString(out.ETag)), nil
}

// ReadOptions narrows one read to a caller's own transport and retry policy.
// The zero value keeps the client's reviewed defaults, so unrelated callers are
// unchanged. A caller that needs a real attempt cap sets Retryer to a nop
// retryer and drives its own loop.
type ReadOptions struct {
	HTTPClient *http.Client
	Retryer    aws.Retryer
}

func (o ReadOptions) apply(opts *s3.Options) {
	if o.HTTPClient != nil {
		opts.HTTPClient = o.HTTPClient
	}
	if o.Retryer != nil {
		opts.Retryer = o.Retryer
	}
}

// HeadWithOptions reads one key's exact identity with the caller's read options.
func (c *Client) HeadWithOptions(ctx context.Context, key string, read ReadOptions) (ObjectHead, error) {
	out, err := c.s3.HeadObject(ctx, &s3.HeadObjectInput{
		Bucket: aws.String(c.bucket),
		Key:    aws.String(key),
	}, read.apply)
	if err != nil {
		return ObjectHead{}, fmt.Errorf("head object %s: %w", key, err)
	}
	return objectHead(out), nil
}

// objectHead normalizes one provider HEAD answer for every caller.
func objectHead(out *s3.HeadObjectOutput) ObjectHead {
	return ObjectHead{LastModified: aws.ToTime(out.LastModified), ETag: cleanETag(aws.ToString(out.ETag)), SizeBytes: aws.ToInt64(out.ContentLength), VersionID: strings.TrimSpace(aws.ToString(out.VersionId)), SHA256Metadata: strings.TrimSpace(out.Metadata["sha256"])}
}

func (c *Client) Head(ctx context.Context, key string) (ObjectHead, error) {
	return c.HeadWithOptions(ctx, key, ReadOptions{})
}

// HeadRefusingRedirect is the delete-authority read: one bounded attempt on the
// retirement transport, which never follows a redirect. A 3xx is an answer the
// caller must judge as a failure, never a request to another location: a
// followed redirect can describe a different object than the key this proof is
// about.
func (c *Client) HeadRefusingRedirect(ctx context.Context, key string) (ObjectHead, error) {
	read := ReadOptions{
		HTTPClient: &http.Client{Transport: c.deleteTransport, CheckRedirect: refuseRetirementRedirect},
		Retryer:    aws.NopRetryer{},
	}
	out, err := c.s3.HeadObject(ctx, &s3.HeadObjectInput{Bucket: aws.String(c.bucket), Key: aws.String(key)}, read.apply)
	if err != nil {
		return ObjectHead{}, fmt.Errorf("head object %s: %w", key, err)
	}
	raw, ok := awsmiddleware.GetRawResponse(out.ResultMetadata).(*smithyhttp.Response)
	if !ok || raw == nil || raw.Response == nil || raw.StatusCode != http.StatusOK || out.ContentLength == nil {
		return ObjectHead{}, errors.New("delete-authority HEAD did not prove an exact HTTP 200 and length")
	}
	return objectHead(out), nil
}

// HeadExact resolves one immutable generation and refuses a changed ETag.
func (c *Client) HeadExact(ctx context.Context, key, etag, versionID string) (ObjectHead, error) {
	clean := cleanETag(etag)
	if clean == "" {
		return ObjectHead{}, errors.New("head exact: etag is required")
	}
	in := &s3.HeadObjectInput{Bucket: aws.String(c.bucket), Key: aws.String(key), IfMatch: aws.String(`"` + clean + `"`)}
	if strings.TrimSpace(versionID) != "" {
		in.VersionId = aws.String(strings.TrimSpace(versionID))
	}
	out, err := c.s3.HeadObject(ctx, in)
	if err != nil {
		return ObjectHead{}, fmt.Errorf("head exact object %s: %w", key, err)
	}
	return ObjectHead{LastModified: aws.ToTime(out.LastModified), ETag: cleanETag(aws.ToString(out.ETag)), SizeBytes: aws.ToInt64(out.ContentLength), VersionID: strings.TrimSpace(aws.ToString(out.VersionId)), SHA256Metadata: strings.TrimSpace(out.Metadata["sha256"])}, nil
}

// OpenExact returns the exact object generation observed by Head. If the store
// has versioning, VersionId pins the generation; IfMatch closes the Head->GET
// race even when versioning is unavailable.
func (c *Client) OpenExact(ctx context.Context, key, etag, versionID string) (io.ReadCloser, error) {
	clean := cleanETag(etag)
	if clean == "" {
		return nil, errors.New("open exact: etag is required")
	}
	in := &s3.GetObjectInput{Bucket: aws.String(c.bucket), Key: aws.String(key), IfMatch: aws.String(`"` + clean + `"`)}
	if strings.TrimSpace(versionID) != "" {
		in.VersionId = aws.String(strings.TrimSpace(versionID))
	}
	out, err := c.s3.GetObject(ctx, in)
	if err != nil {
		return nil, fmt.Errorf("open exact object %s: %w", key, err)
	}
	return out.Body, nil
}

// OpenExactRange returns one byte range from the exact object generation
// observed by Head. The inclusive bounds are validated before the request.
func (c *Client) OpenExactRange(ctx context.Context, key, etag, versionID string, start, end int64) (io.ReadCloser, error) {
	clean := cleanETag(etag)
	if clean == "" {
		return nil, errors.New("open exact range: etag is required")
	}
	if start < 0 || end < start {
		return nil, errors.New("open exact range: invalid byte range")
	}
	in := &s3.GetObjectInput{
		Bucket:  aws.String(c.bucket),
		Key:     aws.String(key),
		IfMatch: aws.String(`"` + clean + `"`),
		Range:   aws.String(fmt.Sprintf("bytes=%d-%d", start, end)),
	}
	if strings.TrimSpace(versionID) != "" {
		in.VersionId = aws.String(strings.TrimSpace(versionID))
	}
	out, err := c.s3.GetObject(ctx, in)
	if err != nil {
		return nil, fmt.Errorf("open exact object range %s: %w", key, err)
	}
	return out.Body, nil
}

func IsNotFound(err error) bool {
	if err == nil {
		return false
	}
	var apiErr smithy.APIError
	if !errors.As(err, &apiErr) {
		return false
	}
	code := strings.TrimSpace(apiErr.ErrorCode())
	return code == "NotFound" || code == "NoSuchKey" || code == "404"
}

func (c *Client) Get(ctx context.Context, key string) ([]byte, error) {
	out, err := c.s3.GetObject(ctx, &s3.GetObjectInput{Bucket: aws.String(c.bucket), Key: aws.String(key)})
	if err != nil {
		return nil, fmt.Errorf("get object %s: %w", key, err)
	}
	defer out.Body.Close()
	b, err := io.ReadAll(out.Body)
	if err != nil {
		return nil, fmt.Errorf("read object %s: %w", key, err)
	}
	return b, nil
}

func (c *Client) Open(ctx context.Context, key string) (io.ReadCloser, error) {
	out, err := c.s3.GetObject(ctx, &s3.GetObjectInput{Bucket: aws.String(c.bucket), Key: aws.String(key)})
	if err != nil {
		return nil, fmt.Errorf("open object %s: %w", key, err)
	}
	return out.Body, nil
}

func (c *Client) ListPrefix(ctx context.Context, prefix string, limit int, fn func(ObjectInfo) error) error {
	return c.ListPrefixWithPage(ctx, prefix, limit, func(ctx context.Context, in *s3.ListObjectsV2Input) (*s3.ListObjectsV2Output, error) {
		return c.ListObjectsPage(ctx, in, ReadOptions{})
	}, fn)
}

// ListObjectsPage reads exactly one LIST page under the caller's read options.
func (c *Client) ListObjectsPage(ctx context.Context, in *s3.ListObjectsV2Input, read ReadOptions) (*s3.ListObjectsV2Output, error) {
	return c.s3.ListObjectsV2(ctx, in, read.apply)
}

// ListPrefixWithPage runs the reviewed LIST loop, taking one page from the
// caller. The caller decides how many tries one page gets and what transport
// carries them; this loop alone keeps the continuation token, advances it and
// validates that it advances.
func (c *Client) ListPrefixWithPage(ctx context.Context, prefix string, limit int, page func(context.Context, *s3.ListObjectsV2Input) (*s3.ListObjectsV2Output, error), fn func(ObjectInfo) error) error {
	var token *string
	seen := 0
	for {
		out, err := page(ctx, &s3.ListObjectsV2Input{
			Bucket:            aws.String(c.bucket),
			Prefix:            aws.String(prefix),
			ContinuationToken: token,
		})
		if err != nil {
			return fmt.Errorf("list prefix %s: %w", prefix, err)
		}
		for _, obj := range out.Contents {
			info := ObjectInfo{
				Key:          aws.ToString(obj.Key),
				ETag:         cleanETag(aws.ToString(obj.ETag)),
				SizeBytes:    aws.ToInt64(obj.Size),
				LastModified: aws.ToTime(obj.LastModified),
			}
			if err := fn(info); err != nil {
				return err
			}
			seen++
			if limit > 0 && seen >= limit {
				return nil
			}
		}
		if !aws.ToBool(out.IsTruncated) {
			return nil
		}
		if aws.ToString(out.NextContinuationToken) == "" || aws.ToString(out.NextContinuationToken) == aws.ToString(token) {
			return fmt.Errorf("list prefix %s: truncated listing has no advancing continuation token", prefix)
		}
		token = out.NextContinuationToken
	}
}

// ErrLegacyDeleteRetired is returned even for empty batches: callers must not
// interpret a no-op wire request as permission to mutate their catalog.
var ErrLegacyDeleteRetired = errors.New("legacy object deletion is retired; use reviewed r2-retire with verified NAS stitching authority")

// ErrR2DeleteHeld is the single sentinel every remaining R2 DELETE boundary
// returns before it builds a request. Deletion is held pending the verified
// keep-list deleter: only the r2prune CLI may ever send one. A caller must treat
// it as a non-terminal refusal, never as an ambiguous or unanswered DELETE.
var ErrR2DeleteHeld = errors.New("R2 deletion is held pending the verified keep-list deleter; no DELETE was sent")

func (c *Client) DeleteObjects(ctx context.Context, keys []string) error {
	return ErrLegacyDeleteRetired
}

// DeleteObject is retired. It never sends a request.
func (c *Client) DeleteObject(ctx context.Context, key string) error {
	return ErrLegacyDeleteRetired
}

// DeleteObjectOnce is held. It performs no authority check and sends no
// request: retirement must not reach the wire until the keep-list deleter
// owns every R2 delete. A lost response was formerly ambiguous; a held call is
// never in doubt, so callers keep their intent and record no absence.
//
// The signature is unchanged so existing callers still compile.
func (c *Client) DeleteObjectOnce(ctx context.Context, key string, authority *stitchproof.Authority) error {
	return ErrR2DeleteHeld
}

func refuseRetirementRedirect(*http.Request, []*http.Request) error { return http.ErrUseLastResponse }

type retirementTransport struct {
	base             http.RoundTripper
	authority        *stitchproof.Authority
	bucket, endpoint string
}

func (t retirementTransport) RoundTrip(req *http.Request) (*http.Response, error) {
	if req.Method != http.MethodDelete {
		return nil, errors.New("retirement transport only sends one exact DELETE")
	}
	if err := t.authority.RequireWire(t.bucket, t.endpoint); err != nil {
		return nil, err
	}
	return t.base.RoundTrip(req)
}

// MaxDeleteBatch is the S3/R2 multi-object delete limit per request.
const MaxDeleteBatch = 1000

// DeleteObjectsEach is retired, including empty batches.
func (c *Client) DeleteObjectsEach(ctx context.Context, keys []string) (map[string]string, error) {
	return nil, ErrLegacyDeleteRetired
}

func cleanETag(v string) string {
	return strings.Trim(v, "\"")
}

// DeleteObjectExact is retired; no conditional-delete fallback remains.
func (c *Client) DeleteObjectExact(ctx context.Context, key, etag string) error {
	return ErrLegacyDeleteRetired
}

// EndpointSHA256 binds an operator capability proof without recording account
// identifiers from the credential-backed endpoint in logs or manifests.
func (c *Client) EndpointSHA256() string {
	return EndpointSHA256(aws.ToString(c.s3.Options().BaseEndpoint))
}

// EndpointSHA256 is the endpoint identity the R2 writer fence row stores.
func EndpointSHA256(endpoint string) string {
	sum := sha256.Sum256([]byte(strings.TrimRight(endpoint, "/")))
	return hex.EncodeToString(sum[:])
}

// ListRoots discovers the complete bucket partition, including keys stored at
// its root. Callers can list the disjoint prefixes concurrently without making
// assumptions about which historical or operator namespaces exist.
func (c *Client) ListRoots(ctx context.Context) ([]string, []ObjectInfo, error) {
	var token *string
	var prefixes []string
	var objects []ObjectInfo
	for {
		out, err := c.s3.ListObjectsV2(ctx, &s3.ListObjectsV2Input{Bucket: aws.String(c.bucket), Delimiter: aws.String("/"), ContinuationToken: token})
		if err != nil {
			return nil, nil, fmt.Errorf("discover bucket roots: %w", err)
		}
		for _, p := range out.CommonPrefixes {
			prefixes = append(prefixes, aws.ToString(p.Prefix))
		}
		for _, o := range out.Contents {
			objects = append(objects, ObjectInfo{Key: aws.ToString(o.Key), ETag: cleanETag(aws.ToString(o.ETag)), SizeBytes: aws.ToInt64(o.Size), LastModified: aws.ToTime(o.LastModified)})
		}
		if !aws.ToBool(out.IsTruncated) {
			return prefixes, objects, nil
		}
		if aws.ToString(out.NextContinuationToken) == "" || aws.ToString(out.NextContinuationToken) == aws.ToString(token) {
			return nil, nil, errors.New("truncated root listing has no advancing continuation token")
		}
		token = out.NextContinuationToken
	}
}
