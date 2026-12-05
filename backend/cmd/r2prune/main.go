// r2prune lists the R2 bucket directly, classifies every key against the
// owner's keep rules and writes read-only plans. Deletion is admitted only
// behind a positive keep list and a live survivor proof.
//
//	r2prune list   --out snapshot.tsv                      (stdout when --out is -)
//	r2prune plan   --snapshot S --identities I --db-protect P --closure C \
//	               --controller-protect J --picks K --keep F --survivors V \
//	               --nas-keep20 N --best14-pins B --candidate-receipts R \
//	               --keep-previous P --keep-sources L --allowed-prefix X \
//	               --refuse-keys R --refuse-previous Q \
//	               --lock-readback Z --lock-bucket B --out DIR \
//	               [--nas-survivor-basis inventory --nas-mutations U --best14-complete-days D]
//	r2prune delete --manifest M --summary S --fresh-listing L --ledger G \
//	               --expected-sha256 E --expected-summary-sha256 Y ...
//	r2prune retire --basis outside-keep --list L --expected-sha256 E ...   (retire.go)
//	r2prune retire --basis v3-custody --gate G --run-id R --walker-sha256 W --copier-root C ... (ke_v3_wire.go)
//	r2prune ke-v3-record --gate G --walker-sha256 W --ke-manifest M --ke-manifest-sha256 S \
//	               --fresh-listing F --copier-root C --keep K... --served V --out O [--apply]   (ke_v3_record.go)
//	r2prune ke-v3-reconcile --out O [--apply]   (HEAD only; records exact-404 attempted keys absent)
//
// The plan inputs come from the read-only queries in sql/ (identities per
// stream, closure per 20-day window, protect sets) plus the controller's
// protect-for-nas-20day.jsonl, the owner's r2-picks.json, the positive keep
// list, one survivor proof per candidate key, one independent receipt per
// candidate, the previous run's keep list and the prefixes this run may delete
// under. Every R2 survivor must sit under a prefix of an enabled, indefinite
// rule in the pinned --lock-readback taken right before the run from
// --lock-bucket; a survivor anywhere else is never trusted, and lock rules must
// not be modified while the run is in flight.
//
// --unlocked-survivors-ack is the one exception, and only at its single pinned
// value: while every other R2 delete path is held and no GSS release, K write or
// lock change happens during the run, an R2 survivor may be admitted without a
// bucket lock when K holds it from the served, rollback or ke-cover source and
// every other admission proof still passes. Without the acknowledgement a lock
// read-back stays mandatory.
//
// --refuse-keys is the live GSS delivery protection roster (the last TSV column
// of each row is an R2 key). A candidate key on that roster is protected by key
// alone, at plan and again at the batch boundary: most roster rows carry no
// SHA-256 and so could never be a K row, but no live page's key may leave R2.
// --refuse-previous is the previous run's roster, and every key in it must
// still be refused, so the refuse set only grows.
//
// --refuse-release is the one exception, and only as an explicit pinned list of
// roster keys the owner released. A released key may leave the roster just when
// K binds it to a served cover (a `served` row's covers entry matching the
// candidate receipt's key, size and SHA-256) and holds no K row of its own, so
// no generation registry contains it. Any other release key refuses the whole
// run, and the same conditions are re-proved before every batch.
//
// --old-generation-keys is the second, alternative release basis, for objects
// only older GSS generations reference. It is a repeatable JSONL of
// {key,size,generation} rows, and --current-generations must name exactly two
// live/rollback generation ids that no row may carry. A released key then also
// qualifies when the pinned list names it at exactly its candidate receipt size,
// with no served cover behind it. The object is retired rather than duplicated,
// so --retire-without-survivor old-generation lets such a key delete with no
// survivor row at all; it still needs its independent receipt, and every other
// rule (Keep Everything, the 20-day windows, the closure, the allowed prefixes
// and the refuse set) still protects it. Without that acknowledgement nothing
// changes: a roster key still needs the served-cover basis and a survivor.
//
// --nas-survivor-basis inventory is the owner-approved NAS proof that needs no
// checksums: a NAS inventory row holding the same relative path and the same
// size is evidence enough. It replaces --nas-max-age with the pinned
// --nas-mutations list (relative_path, at RFC3339 of every NAS delete, replace or
// quarantine receipt or permit for connection 13): a NAS survivor is admitted
// only when every mutation of its path is strictly earlier than the inventory
// row's verified_at. --nas-keep20 rows then need no SHA-256, and only an
// in-window key may rest on one. Every in-window candidate must have its OWN
// inventory row - the row mapping its own key (managed/acct-47/<relative_path>)
// at its own size, untoched at or after that readback - whatever survivor its
// row names: an R2 survivor, a cover or a page key, is a copy of the bytes and
// never a substitute for that row. The same proof is re-run before every batch.
//
// Under it the best-14 gate holds for every in-window candidate whose stream-day
// is inside that stream's best-14 window, not only the covered class: its
// stream-day must be complete in --best14-complete-days and a covering output
// must be a K row with source served, and that cover is HEADed at each batch
// boundary. All days are the stream's LOCAL days from the pinned policy's
// timezone, never UTC. The mode is also the third roster release basis: a pinned
// release key whose only rule hold is the page_link row, whose NAS map matches
// its size and whose keep-20 window holds, decides delete_window_20d_on_nas
// instead of being protected for the roster. Every other hold - Keep Everything,
// the closure, a recent write, the served list, controller protects and stale
// evidence - still protects it.
//
// R2 credentials come only from the environment: R2_ACCOUNT_ID (or
// R2_ENDPOINT), R2_ACCESS_KEY_ID, R2_SECRET_ACCESS_KEY, R2_BUCKET.
package main

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"os"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/aws/ratelimit"
	"github.com/aws/aws-sdk-go-v2/aws/retry"
	"github.com/aws/aws-sdk-go-v2/credentials"
	"github.com/aws/aws-sdk-go-v2/service/s3"
	"github.com/daydemir/stoarama/backend/internal/r2"
)

const usage = "usage: r2prune list|plan|delete|retire|ke-v3-record|ke-v3-reconcile [flags]"

func main() {
	if len(os.Args) < 2 {
		fail(errors.New(usage))
	}
	ctx := context.Background()
	var err error
	switch os.Args[1] {
	case "list":
		err = runList(ctx, os.Args[2:])
	case "plan":
		err = runPlan(os.Args[2:])
	case "delete":
		err = runDelete(ctx, os.Args[2:])
	case "retire":
		err = runRetire(ctx, os.Args[2:])
	case "ke-v3-record":
		err = runKEV3Record(ctx, os.Args[2:])
	case "ke-v3-reconcile":
		err = runKEV3Reconcile(ctx, os.Args[2:])
	default:
		err = errors.New(usage)
	}
	if err != nil {
		fail(err)
	}
}

func fail(err error) {
	fmt.Fprintln(os.Stderr, "r2prune:", err)
	os.Exit(1)
}

type store struct {
	repairProof repairScopeProof
	wireGuard   wireDeleteGuard
	// refs are the K deleter's survivor and cover keys for the batch it sends (deleteBatchOnce sets them).
	refs        []string
	s3          *s3.Client
	bucket      string
	endpointSHA string
	opened      time.Time
}

// r2Endpoint is the R2 endpoint the environment names, explicitly or by account.
func r2Endpoint() (string, error) {
	endpoint := os.Getenv("R2_ENDPOINT")
	if endpoint == "" && os.Getenv("R2_ACCOUNT_ID") != "" {
		endpoint = "https://" + os.Getenv("R2_ACCOUNT_ID") + ".r2.cloudflarestorage.com"
	}
	if endpoint == "" {
		return "", errors.New("R2_ENDPOINT or R2_ACCOUNT_ID is required")
	}
	return endpoint, nil
}

func storeFromEnv() (store, error) {
	endpoint, err := r2Endpoint()
	key, secret, bucket := os.Getenv("R2_ACCESS_KEY_ID"), os.Getenv("R2_SECRET_ACCESS_KEY"), os.Getenv("R2_BUCKET")
	if err != nil || key == "" || secret == "" || bucket == "" {
		return store{}, errors.New("R2_ENDPOINT or R2_ACCOUNT_ID, R2_ACCESS_KEY_ID, R2_SECRET_ACCESS_KEY and R2_BUCKET are required")
	}
	client := s3.New(s3.Options{
		Region:       "auto",
		BaseEndpoint: aws.String(endpoint),
		UsePathStyle: true,
		Credentials:  credentials.NewStaticCredentialsProvider(key, secret, ""),
		Retryer:      newRetryer(),
		HTTPClient:   noRedirectClient{},
		// R2 accepts the checksums S3 requires; it rejects optional defaults.
		RequestChecksumCalculation: aws.RequestChecksumCalculationWhenRequired,
		ResponseChecksumValidation: aws.ResponseChecksumValidationWhenRequired,
	})
	sha, opened := r2.EndpointSHA256(endpoint), time.Now()
	return store{s3: client, bucket: bucket, endpointSHA: sha, opened: opened, wireGuard: r2PruneLiveWireGuard(sha, opened)}, nil
}

// noRedirectClient refuses to follow a redirect and turns any 3xx into an
// error. A redirect would send a proving HEAD or a DeleteObjects to a location
// this run never proved; an empty 3xx body would otherwise read as a silent
// success. Only 2xx answers get through.
type noRedirectClient struct {
	inner *http.Client
}

func (c noRedirectClient) Do(r *http.Request) (*http.Response, error) {
	inner := c.inner
	if inner == nil {
		// ErrUseLastResponse returns the 3xx itself instead of following it.
		inner = &http.Client{CheckRedirect: func(*http.Request, []*http.Request) error {
			return http.ErrUseLastResponse
		}}
	}
	resp, err := inner.Do(r)
	if err != nil {
		return resp, err
	}
	if resp.StatusCode >= 300 && resp.StatusCode < 400 {
		resp.Body.Close()
		return nil, fmt.Errorf("%s %s: refused HTTP %d redirect", r.Method, r.URL.Path, resp.StatusCode)
	}
	return resp, nil
}

// newRetryer backs off on R2's 429 "Reduce your concurrent request rate"
// (code ServiceUnavailable), which the SDK does not treat as retryable by
// default; SlowDown and 5xx already are. Backoff is the SDK's capped
// exponential with jitter. Retrying list pages reuses their continuation token.
// Attempts stay bounded; a persistent refusal still fails the run closed.
func newRetryer() aws.Retryer {
	return retry.NewStandard(func(o *retry.StandardOptions) {
		o.MaxAttempts = 10
		o.MaxBackoff = 20 * time.Second
		o.RateLimiter = ratelimit.None
		o.Retryables = append([]retry.IsErrorRetryable{
			retry.RetryableHTTPStatusCode{Codes: map[int]struct{}{429: {}}},
			retry.RetryableErrorCode{Codes: map[string]struct{}{"ServiceUnavailable": {}}},
		}, o.Retryables...)
	})
}
