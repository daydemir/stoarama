package r2

import (
	"context"
	"errors"
	"fmt"
	"io"
	"net/http"
	"strings"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/s3"
	"github.com/aws/aws-sdk-go-v2/service/s3/types"
)

// ChecksumHead is a provider checksum HEAD, distinct from metadata-only HEADs.
// The caller must compare the full-object checksum to its reviewed identity.
type ChecksumHead struct {
	ObjectHead
	ChecksumSHA256 string
	ChecksumType   string
}

func (c *Client) archiveReadOptions() ReadOptions {
	return ReadOptions{HTTPClient: &http.Client{
		Transport: c.deleteTransport, CheckRedirect: refuseRetirementRedirect,
	}, Retryer: aws.NopRetryer{}}
}

// HeadChecksumExact is a single conditional checksum-mode HEAD, without
// redirects or retries. A metadata SHA is not a provider checksum.
func (c *Client) HeadChecksumExact(ctx context.Context, key, etag string) (ChecksumHead, error) {
	if etag == "" || cleanETag(etag) != etag {
		return ChecksumHead{}, errors.New("archive exact HEAD requires a canonical ETag")
	}
	read := c.archiveReadOptions()
	out, err := c.s3.HeadObject(ctx, &s3.HeadObjectInput{
		Bucket: aws.String(c.bucket), Key: aws.String(key),
		IfMatch: aws.String(`"` + etag + `"`), ChecksumMode: types.ChecksumModeEnabled,
	}, read.apply)
	if err != nil {
		return ChecksumHead{}, fmt.Errorf("archive checksum HEAD %s: %w", key, err)
	}
	h := ChecksumHead{ObjectHead: objectHead(out), ChecksumSHA256: aws.ToString(out.ChecksumSHA256),
		ChecksumType: string(out.ChecksumType)}
	if h.ETag != etag || h.SizeBytes <= 0 || h.ChecksumSHA256 == "" ||
		(h.ChecksumType != "" && h.ChecksumType != string(types.ChecksumTypeFullObject)) ||
		strings.Contains(h.ChecksumSHA256, "-") {
		return ChecksumHead{}, errors.New("archive checksum HEAD lacks the exact full-object identity")
	}
	return h, nil
}

// OpenExactStrict performs a single full conditional GET with the observed
// ETag/version and declared size, without following a redirect or retrying.
// Its caller must hash and count the streamed body before accepting it.
func (c *Client) OpenExactStrict(ctx context.Context, key, etag, versionID string, size int64) (io.ReadCloser, error) {
	if etag == "" || cleanETag(etag) != etag || size <= 0 {
		return nil, errors.New("archive exact GET requires canonical ETag and size")
	}
	in := &s3.GetObjectInput{Bucket: aws.String(c.bucket), Key: aws.String(key), IfMatch: aws.String(`"` + etag + `"`)}
	if versionID != "" {
		in.VersionId = aws.String(versionID)
	}
	read := c.archiveReadOptions()
	out, err := c.s3.GetObject(ctx, in, read.apply)
	if err != nil {
		return nil, fmt.Errorf("archive exact GET %s: %w", key, err)
	}
	if cleanETag(aws.ToString(out.ETag)) != etag || aws.ToInt64(out.ContentLength) != size ||
		aws.ToString(out.ContentRange) != "" ||
		(versionID != "" && aws.ToString(out.VersionId) != versionID) {
		out.Body.Close()
		return nil, errors.New("archive exact GET response identity differs")
	}
	return out.Body, nil
}
