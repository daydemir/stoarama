package main

import (
	"bufio"
	"context"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"net/http"
	"os"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	awsmiddleware "github.com/aws/aws-sdk-go-v2/aws/middleware"
	"github.com/aws/aws-sdk-go-v2/aws/retry"
	"github.com/aws/aws-sdk-go-v2/service/s3"
	"github.com/aws/aws-sdk-go-v2/service/s3/types"
	"github.com/aws/smithy-go/middleware"
	smithyhttp "github.com/aws/smithy-go/transport/http"
)

// deleteBatchSize is S3/R2's DeleteObjects limit. It is a variable only so
// tests can force several batches without listing thousands of keys.
var deleteBatchSize = 1000

type outcome string

const (
	outcomeDeleted          outcome = "deleted"
	outcomeFailed           outcome = "failed"
	outcomeSkippedProtected outcome = "skipped_protected"
	outcomeSkippedChanged   outcome = "skipped_changed"
	// outcomeSkippedSurvivor is a key whose batch was never sent because a
	// survivor or candidate HEAD before it did not prove the bytes it was
	// admitted on.
	outcomeSkippedSurvivor outcome = "skipped_survivor"
)

type ledgerRow struct {
	Key     string  `json:"key"`
	Size    int64   `json:"size"`
	Outcome outcome `json:"outcome"`
	Detail  string  `json:"detail,omitempty"`
	At      string  `json:"at"`
}

// objectStore is the wire this path needs: batched DeleteObjects over the
// bucket, and one HEAD per object before a batch may go out. Tests supply a
// fake that counts both.
type objectStore interface {
	Bucket() string
	DeleteObjects(ctx context.Context, keys []string) ([]string, map[string]string, error)
	HeadObject(ctx context.Context, key string) (int64, string, error)
}

func (s store) Bucket() string { return s.bucket }

// noRetry is the retryer every mutating and proving call uses: one attempt
// only. Deleting is not idempotent against an object rewritten mid-flight, so a
// failed DeleteObjects is reported and recorded, never silently repeated.
func noRetry() aws.Retryer {
	return retry.NewStandard(func(o *retry.StandardOptions) { o.MaxAttempts = 1 })
}

// DeleteObjects sends one batch and reports what the service said it deleted
// and what it refused, by key. R2 ignores If-Match on DELETE, so the proof is
// the caller's HEADs; this call is sent exactly once.
func (s store) DeleteObjects(ctx context.Context, keys []string) ([]string, map[string]string, error) {
	ids := make([]types.ObjectIdentifier, len(keys))
	for i, k := range keys {
		ids[i] = types.ObjectIdentifier{Key: aws.String(k)}
	}
	out, err := s.s3.DeleteObjects(ctx, &s3.DeleteObjectsInput{Bucket: aws.String(s.bucket),
		Delete: &types.Delete{Objects: ids, Quiet: aws.Bool(false)}}, func(o *s3.Options) {
		o.Retryer = noRetry()
	})
	if err != nil {
		return nil, nil, err
	}
	// A 200 is the only answer that means the batch may have happened. Anything
	// else is reported as a failure for every key, never read from an empty body.
	if status, statusErr := rawStatus(out.ResultMetadata); statusErr != nil || status != http.StatusOK {
		if statusErr != nil {
			return nil, nil, fmt.Errorf("DeleteObjects: %w", statusErr)
		}
		return nil, nil, fmt.Errorf("DeleteObjects: HTTP %d, want exactly %d", status, http.StatusOK)
	}
	deleted := make([]string, 0, len(out.Deleted))
	for _, d := range out.Deleted {
		deleted = append(deleted, aws.ToString(d.Key))
	}
	failed := map[string]string{}
	for _, e := range out.Errors {
		failed[aws.ToString(e.Key)] = aws.ToString(e.Code) + ": " + aws.ToString(e.Message)
	}
	return deleted, failed, nil
}

// HeadObject reads an object's current size and ETag. Only exactly HTTP 200
// proves anything: any other status, transport error or ambiguous answer is an
// error, so a 206 or a redirect can never stand in for a proven object.
func (s store) HeadObject(ctx context.Context, key string) (int64, string, error) {
	out, err := s.s3.HeadObject(ctx, &s3.HeadObjectInput{Bucket: aws.String(s.bucket), Key: aws.String(key)}, func(o *s3.Options) {
		o.Retryer = noRetry()
	})
	if err != nil {
		return 0, "", err
	}
	status, err := rawStatus(out.ResultMetadata)
	if err != nil {
		return 0, "", fmt.Errorf("head %q: %w", key, err)
	}
	if status != http.StatusOK {
		return 0, "", fmt.Errorf("head %q: HTTP %d, want exactly %d", key, status, http.StatusOK)
	}
	if out.ContentLength == nil {
		return 0, "", fmt.Errorf("head %q: no content length", key)
	}
	return *out.ContentLength, trimETag(aws.ToString(out.ETag)), nil
}

// rawStatus reads the HTTP status the wire actually answered with, from the raw
// response the SDK records as result metadata. A result without one is not a
// success: this program only acts on a response it can see.
func rawStatus(md middleware.Metadata) (int, error) {
	raw, ok := awsmiddleware.GetRawResponse(md).(*smithyhttp.Response)
	if !ok || raw == nil || raw.Response == nil {
		return 0, errors.New("no raw HTTP response recorded")
	}
	return raw.StatusCode, nil
}

func trimETag(s string) string {
	if len(s) >= 2 && s[0] == '"' && s[len(s)-1] == '"' {
		return s[1 : len(s)-1]
	}
	return s
}

const (
	defaultNASMaxAge = 24 * time.Hour
	maxNASMaxAge     = 72 * time.Hour
)

// newObjectStore is the seam tests replace with a fake; production opens the
// R2 client from the environment.
var newObjectStore = func() (objectStore, error) { return storeFromEnv() }

func runDelete(ctx context.Context, args []string) error {
	fs := flag.NewFlagSet("delete", flag.ExitOnError)
	var files ruleFiles
	files.register(fs)
	manifest := fs.String("manifest", "", "delete-manifest.jsonl from plan")
	summaryPath := fs.String("summary", "", "summary.json the reviewed plan wrote beside the manifest")
	freshPath := fs.String("fresh-listing", "", "listing taken right before this run; a key whose ETag, size or mtime changed since the plan is skipped")
	expected := fs.String("expected-sha256", "", "reviewed SHA-256 of the manifest")
	expectedSummary := fs.String("expected-summary-sha256", "", "reviewed SHA-256 of summary.json")
	ledger := fs.String("ledger", "", "new ledger JSONL path")
	limit := fs.Int("limit", 0, "delete at most this many keys (0: all), for a canary")
	nasMaxAge := fs.Duration("nas-max-age", defaultNASMaxAge, "refuse when a NAS survivor receipt is older than this (max "+maxNASMaxAge.String()+")")
	fs.Parse(args)
	if *manifest == "" || *expected == "" || *expectedSummary == "" || *ledger == "" || *summaryPath == "" || *freshPath == "" {
		return errors.New("--manifest, --summary, --fresh-listing, --expected-sha256, --expected-summary-sha256 and --ledger are required")
	}
	if *nasMaxAge <= 0 || *nasMaxAge > maxNASMaxAge {
		return fmt.Errorf("--nas-max-age must be positive and at most %s", maxNASMaxAge)
	}
	if *limit < 0 {
		return errors.New("--limit cannot be negative")
	}
	in := newInputSet()
	run, err := verifyReviewedInputs(in, *manifest, *summaryPath, *expected, *expectedSummary, files)
	if err != nil {
		return err
	}
	started := clock().UTC()
	adm, err := loadAdmission(in, files)
	if err != nil {
		return err
	}
	if adm.pins != run.Inputs["best14_pins"] {
		return fmt.Errorf("best14-pins SHA-256 %s is not the reviewed %s", adm.pins, run.Inputs["best14_pins"])
	}
	manifestFile, err := in.file(*manifest)
	if err != nil {
		return err
	}
	total, err := planRows(manifestFile, adm)
	if err != nil {
		return err
	}
	if *limit > total {
		return fmt.Errorf("--limit %d is larger than the manifest's %d rows", *limit, total)
	}
	adm.maxAge = *nasMaxAge
	if err := adm.checkNASFresh(manifestFile, started, *nasMaxAge); err != nil {
		return err
	}
	// A lineage row's keep-20 proof is its sources' NAS rows, so the run refuses
	// before its first HEAD when any of them has moved: an own row the output
	// cannot have never stands in.
	if err := adm.checkLineageManifest(manifestFile); err != nil {
		return err
	}
	st, err := newObjectStore()
	if err != nil {
		return err
	}
	r, err := files.loadWithKECover(in, adm)
	if err != nil {
		return err
	}
	// The read-back must describe the same bucket every other input names: a
	// lock list from another bucket says nothing about this one's survivors.
	if err := adm.locked.checkBucket(r.Bucket, st.Bucket()); err != nil {
		return err
	}
	fresh, err := in.file(*freshPath)
	if err != nil {
		return err
	}
	run.FreshListingSHA256 = fresh.sha
	// Every on-disk input this run reads is re-hashed by each batch boundary:
	// the manifest, the reviewed summary and the fresh listing included, not
	// just the rule files admission loads.
	adm.pin("manifest", *manifest, run.ManifestSHA256)
	adm.pin("summary", *summaryPath, run.SummarySHA256)
	adm.pin("fresh_listing", *freshPath, run.FreshListingSHA256)
	if r.Fresh, err = loadFresh(fresh, manifestFile); err != nil {
		return err
	}
	// Coverage outputs are judged against the same fresh listing, never the
	// plan-time snapshot.
	if r.Outputs, err = scanOutputSizes(fresh, r.OutputKeys); err != nil {
		return err
	}
	run.NASMaxAge = nasMaxAge.String()
	if adm.nasBasis == basisInventory {
		// The age bound is not this mode's proof: the pinned mutation list
		// replaces it, and the header records that no age rule applied.
		run.NASMaxAge = ""
	}
	return deleteManifest(ctx, st, r, adm, run, manifestFile, *ledger, *limit)
}

// planRows counts a manifest's rows and refuses, before any wire call, a
// duplicate key or a key outside every allowed prefix: neither can come from a
// plan reviewed with these same inputs.
func planRows(manifest sourceFile, adm *admission) (int, error) {
	seen := map[string]bool{}
	n := 0
	err := manifest.eachLine(func(line string) error {
		var row manifestRow
		if err := json.Unmarshal([]byte(line), &row); err != nil {
			return err
		}
		if row.Key == "" {
			return errors.New("empty manifest key")
		}
		if seen[row.Key] {
			return fmt.Errorf("duplicate manifest key %q", row.Key)
		}
		if !adm.allowedKey(row.Key) {
			return fmt.Errorf("manifest key %q is outside every --allowed-prefix", row.Key)
		}
		seen[row.Key] = true
		n++
		return nil
	})
	return n, err
}

// runHeader is the ledger's first line: exactly what this run was proven
// against.
type runHeader struct {
	Type           string            `json:"type"`
	ManifestSHA256 string            `json:"manifest_sha256"`
	SummarySHA256  string            `json:"summary_sha256"`
	Inputs         map[string]string `json:"inputs_sha256"`
	RecentFrom     string            `json:"recent_from"`
	Release        string            `json:"release"`
	// FreshListingSHA256 pins the listing each key's identity was re-checked against.
	FreshListingSHA256 string   `json:"fresh_listing_sha256"`
	PinsSHA256         string   `json:"best14_pins_sha256"`
	AllowedPrefixes    []string `json:"allowed_prefixes"`
	// LockReadbackSHA256 pins the bucket-lock read-back every R2 survivor's
	// prefix must still come from, and LockBucket the bucket it was taken from.
	// Both are empty under UnlockedSurvivorsAck, when no read-back was given.
	LockReadbackSHA256 string `json:"lock_readback_sha256"`
	LockBucket         string `json:"lock_bucket"`
	// UnlockedSurvivorsAck records the exact pinned acknowledgement this run
	// admitted unlocked survivors under, empty when every survivor needed a lock.
	UnlockedSurvivorsAck string   `json:"unlocked_survivors_ack,omitempty"`
	KeepSources          []string `json:"keep_sources"`
	// RefuseSHA256 and RefuseKeys pin the live delivery roster this run judged
	// candidates against, and how many distinct keys it held.
	RefuseSHA256 string `json:"refuse_sha256"`
	RefuseKeys   int    `json:"refuse_keys"`
	// RefuseReleaseSHA256 and RefuseReleaseKeys pin the explicit release list:
	// the exact roster keys the owner approved to leave, and how many.
	RefuseReleaseSHA256 string `json:"refuse_release_sha256,omitempty"`
	RefuseReleaseKeys   int    `json:"refuse_release_keys"`
	// OldGenerationSHA256 and OldGenerationKeys pin the pinned old-generation
	// release rows this run judged candidates against, and how many keys they
	// held. CurrentGenerations records the live and rollback ids they excluded.
	OldGenerationSHA256 string   `json:"old_generation_sha256,omitempty"`
	OldGenerationKeys   int      `json:"old_generation_keys"`
	CurrentGenerations  []string `json:"current_generations,omitempty"`
	// RetireWithoutSurvivor records the pinned acknowledgement that let an
	// old-generation release delete with no survivor row, empty when none did.
	RetireWithoutSurvivor string `json:"retire_without_survivor,omitempty"`
	// LineageSHA256 and LineageKeys pin the --lineage source rows this run
	// judged in-window old-generation joined outputs against, and how many
	// outputs they held. Empty without --lineage.
	LineageSHA256 string `json:"lineage_sha256,omitempty"`
	LineageKeys   int    `json:"lineage_keys"`
	// NASSurvivorBasis records --nas-survivor-basis when the run used the
	// inventory proof, empty under the freshness rule. NASMutationsSHA256 and
	// NASMutations pin the operator's mutation export, and CompleteDaysSHA256 and
	// CompleteDays the complete best-14 stream-days the run gated on.
	NASSurvivorBasis   string `json:"nas_survivor_basis,omitempty"`
	NASMutationsSHA256 string `json:"nas_mutations_sha256,omitempty"`
	NASMutations       int    `json:"nas_mutations"`
	CompleteDaysSHA256 string `json:"best14_complete_days_sha256,omitempty"`
	CompleteDays       int    `json:"best14_complete_days"`
	NASMaxAge          string `json:"nas_max_age"`
	Limit              int    `json:"limit"`
	// KERawCoverAck records the pinned acknowledgement that enabled the KE raw
	// cover class, and KERawCoverPlanSHA256 the exact plan it authorised. Both are
	// empty when the class was off, which is the default.
	KERawCoverAck        string `json:"ke_raw_cover_ack,omitempty"`
	KERawCoverPlanSHA256 string `json:"ke_raw_cover_plan_sha256,omitempty"`
	StartedAt            string `json:"started_at"`
}

// verifyReviewedInputs refuses unless the manifest, the summary and every rule
// file the re-check reads are byte-identical to the reviewed plan's, and
// recent-from is the one that plan used. Each digest comes from the bytes that
// were read, never from a second read of the same path.
func verifyReviewedInputs(in *inputSet, manifest, summaryPath, expected, expectedSummary string, files ruleFiles) (runHeader, error) {
	run := runHeader{Type: "run", AllowedPrefixes: files.allowedPrefixes,
		LockBucket: files.lockBucket}
	if files.keepSources != "" {
		run.KeepSources = files.keepSourcesList()
	}
	// The unlocked acknowledgement is a proof, not a convenience: a value the
	// plan did not carry (or a different one) is a run the owner never approved.
	if _, err := files.unlockedSurvivors(); err != nil {
		return run, err
	}
	sumSrc, err := in.file(summaryPath)
	if err != nil {
		return run, err
	}
	var sum summary
	if err := json.Unmarshal(sumSrc.data, &sum); err != nil {
		return run, err
	}
	if sum.UnlockedSurvivorsAck != files.unlockedAck {
		return run, fmt.Errorf("--unlocked-survivors-ack %q is not the plan's %q", files.unlockedAck, sum.UnlockedSurvivorsAck)
	}
	run.UnlockedSurvivorsAck = sum.UnlockedSurvivorsAck
	// The NAS survivor basis is a proof, not a setting: a delete under another
	// basis (or none) rests on different evidence than the reviewed plan.
	if files.nasSurvivorBasis != sum.NASSurvivorBasis {
		return run, fmt.Errorf("--nas-survivor-basis %q is not the plan's %q", files.nasSurvivorBasis, sum.NASSurvivorBasis)
	}
	run.NASSurvivorBasis = sum.NASSurvivorBasis
	// The KE raw cover class is a proof too: a delete under another plan (or none)
	// rests on different evidence than the reviewed one, so the plan's digest is
	// pinned in the header and re-proved at every batch boundary.
	if files.keRawCoverClass != sum.KERawCoverAck {
		return run, fmt.Errorf("--ke-raw-cover-class %q is not the plan's %q", files.keRawCoverClass, sum.KERawCoverAck)
	}
	run.KERawCoverAck = sum.KERawCoverAck
	run.KERawCoverPlanSHA256 = sum.KERawCoverPlanSHA256
	run.SummarySHA256 = sumSrc.sha
	if run.SummarySHA256 != expectedSummary {
		return run, fmt.Errorf("summary SHA-256 %s is not the reviewed %s", run.SummarySHA256, expectedSummary)
	}
	manSrc, err := in.file(manifest)
	if err != nil {
		return run, err
	}
	run.ManifestSHA256 = manSrc.sha
	if run.ManifestSHA256 != expected || sum.ManifestSHA256 != expected {
		return run, fmt.Errorf("manifest SHA-256 %s, summary %s, reviewed %s must all match", run.ManifestSHA256, sum.ManifestSHA256, expected)
	}
	if files.recentFrom != sum.RecentFrom {
		return run, fmt.Errorf("--recent-from %q is not the plan's %q", files.recentFrom, sum.RecentFrom)
	}
	if run.Inputs, err = files.digests(in); err != nil {
		return run, err
	}
	if files.release != sum.Release {
		return run, fmt.Errorf("--release %q is not the plan's %q", files.release, sum.Release)
	}
	reviewed := map[string]string{}
	for name, digest := range sum.Inputs {
		if name != "snapshot" {
			reviewed[name] = digest
		}
	}
	if len(run.Inputs) != len(reviewed) {
		return run, fmt.Errorf("rule inputs %v are not the reviewed set %v", sortedKeysOf(run.Inputs), sortedKeysOf(reviewed))
	}
	for name, got := range run.Inputs {
		if got != reviewed[name] {
			return run, fmt.Errorf("%s SHA-256 %s is not the reviewed %s", name, got, reviewed[name])
		}
	}
	run.PinsSHA256 = run.Inputs["best14_pins"]
	run.LockReadbackSHA256 = run.Inputs["lock_readback"]
	run.RecentFrom, run.Release = sum.RecentFrom, sum.Release
	return run, nil
}

// deleteManifest re-decides every key against freshly loaded rules and re-runs
// every admission proof right before the wire; a key that no longer decides to
// the same delete class, or whose survivor proof does not hold, is skipped and
// recorded, never deleted. Batches are strictly serial: a failed proof makes
// every later batch unsent, so no key goes on a proof that followed a failure.
func deleteManifest(ctx context.Context, st objectStore, r *rules, adm *admission, run runHeader, manifest sourceFile, ledgerPath string, limit int) error {
	if st.Bucket() != r.Bucket {
		return fmt.Errorf("R2_BUCKET %q is not the protect file's bucket %q", st.Bucket(), r.Bucket)
	}
	lf, err := os.OpenFile(ledgerPath, os.O_WRONLY|os.O_CREATE|os.O_EXCL, 0o600)
	if err != nil {
		return err
	}
	defer lf.Close()
	lw := bufio.NewWriter(lf)
	enc := json.NewEncoder(lw)
	run.Limit, run.StartedAt = limit, clock().UTC().Format(time.RFC3339Nano)
	run.PinsSHA256 = adm.pins
	run.RefuseSHA256, run.RefuseKeys = adm.refuseDigest, adm.refuseCount
	run.RefuseReleaseSHA256, run.RefuseReleaseKeys = adm.releaseDigest, adm.releaseCount
	run.OldGenerationSHA256, run.OldGenerationKeys = adm.oldGenDigest, adm.oldGenCount
	run.CurrentGenerations = adm.currentGenerations
	run.LineageSHA256, run.LineageKeys = adm.lineageDigest, adm.lineageKeys
	if adm.retire {
		run.RetireWithoutSurvivor = oldGenerationBasis
	}
	run.NASSurvivorBasis = adm.nasBasis
	if adm.nasBasis == basisInventory {
		run.NASMutationsSHA256 = run.Inputs["nas_mutations"]
		run.NASMutations = adm.nasMutationCount
		run.CompleteDaysSHA256 = run.Inputs["best14_complete_days"]
		run.CompleteDays = adm.completeDayCount
	}
	// The header is on disk before any HEAD or DeleteObjects: a crash must
	// leave the run's own pins behind it.
	if err := enc.Encode(run); err != nil {
		return err
	}
	if err := flushSync(lw, lf); err != nil {
		return err
	}
	var deleted, failed, skipped int64
	record := func(rows []ledgerRow) error {
		for _, row := range rows {
			row.At = time.Now().UTC().Format(time.RFC3339Nano)
			switch row.Outcome {
			case outcomeDeleted:
				deleted++
			case outcomeFailed:
				failed++
			case outcomeSkippedProtected, outcomeSkippedChanged, outcomeSkippedSurvivor:
				skipped++
			}
			if err := enc.Encode(row); err != nil {
				return err
			}
		}
		if err := lw.Flush(); err != nil {
			return err
		}
		return lf.Sync()
	}

	var batch []manifestRow
	aborted := false
	flush := func() error {
		b := batch
		batch = nil
		if aborted {
			return nil
		}
		if err := deleteBatchOnce(ctx, st, r, adm, b, record); err != nil {
			aborted = true
			return err
		}
		return nil
	}
	n := 0
	err = manifest.eachLine(func(line string) error {
		if aborted {
			return nil
		}
		var row manifestRow
		if err := json.Unmarshal([]byte(line), &row); err != nil {
			return err
		}
		if limit > 0 && n >= limit {
			return nil
		}
		n++
		planned := object{Key: row.Key, Size: row.Size, ETag: row.ETag, MTime: row.MTime}
		if now, ok := r.Fresh[row.Key]; !ok || now != planned {
			detail := "absent_from_fresh_listing"
			if ok {
				detail = fmt.Sprintf("now size=%d etag=%s mtime=%d", now.Size, now.ETag, now.MTime)
			}
			return record([]ledgerRow{{Key: row.Key, Size: row.Size, Outcome: outcomeSkippedChanged, Detail: detail}})
		}
		if c, reason := r.decide(planned); c != row.Class || !c.deletes() {
			return record([]ledgerRow{{Key: row.Key, Size: row.Size, Outcome: outcomeSkippedProtected, Detail: string(c) + ":" + reason}})
		}
		// Defense in depth: the reviewed row must still pass every admission
		// proof against the files as they are now. This runs before the row's
		// own digest is compared so a key the keep list holds reports that,
		// not a receipt it never needed.
		if c, held := adm.admit(r, planned, row.Class); held {
			return record([]ledgerRow{{Key: row.Key, Size: row.Size, Outcome: outcomeSkippedProtected, Detail: string(c) + ":" + admissionReason[c]}})
		}
		sha, ok := adm.candidateSHA(planned)
		if !ok || row.SHA256 != sha {
			// The reviewed row's own copy of the candidate bytes disagrees with
			// the independent receipt: only a re-pinned manifest can do that,
			// and its bytes are unproven, so the key stays.
			return record([]ledgerRow{{Key: row.Key, Size: row.Size, Outcome: outcomeSkippedProtected,
				Detail: string(protectCandidateUnverified) + ":" + admissionReason[protectCandidateUnverified]}})
		}
		if adm.retireWithoutSurvivor(row.Key, row.Class) {
			// The retirement row names no survivor by design, and its basis is
			// re-proved above; a row that carried one anyway is not this plan.
			if row.Survivor != nil {
				return record([]ledgerRow{{Key: row.Key, Size: row.Size, Outcome: outcomeSkippedProtected,
					Detail: string(protectSurvivorUnknown) + ":retirement_row_carries_a_survivor"}})
			}
			batch = append(batch, row)
			if len(batch) >= deleteBatchSize {
				return flush()
			}
			return nil
		}
		// The batch HEAD proves the manifest's survivor; admission proves the
		// survivors file's. They must be the same copy or the key stays. A
		// lineage row names no survivor by design, and its proof is re-proved
		// above: a reviewed row that carried one is not this plan's row.
		if row.Class == deleteWindow20dLineageOnNAS {
			if row.Survivor != nil {
				return record([]ledgerRow{{Key: row.Key, Size: row.Size, Outcome: outcomeSkippedProtected,
					Detail: string(protectSurvivorUnknown) + ":lineage_row_carries_a_survivor"}})
			}
		} else if proof, ok := adm.survivors[row.Key]; !ok || row.Survivor == nil || *row.Survivor != proof.Survivor {
			return record([]ledgerRow{{Key: row.Key, Size: row.Size, Outcome: outcomeSkippedProtected,
				Detail: string(protectNoSurvivor) + ":survivor_differs_from_proof"}})
		}
		batch = append(batch, row)
		if len(batch) >= deleteBatchSize {
			return flush()
		}
		return nil
	})
	if err == nil && len(batch) > 0 {
		err = flush()
	}
	fmt.Fprintf(os.Stderr, "deleted %d, failed %d, skipped (protected, changed or unproven) %d\n", deleted, failed, skipped)
	if err == nil && failed > 0 {
		err = fmt.Errorf("%d keys failed; see the ledger", failed)
	}
	return err
}

// flushSync writes buffered bytes through to the file and fsyncs them.
func flushSync(w *bufio.Writer, f *os.File) error {
	if err := w.Flush(); err != nil {
		return err
	}
	return f.Sync()
}

// errPinsChanged is the abort for a pins file rewritten between plan and a
// batch's wire call.
var errPinsChanged = errors.New("best14-pins changed since the reviewed plan: no further batch is sent")

// errInputsChanged is the abort for any other pinned input rewritten since the
// reviewed plan: keep list, keep-previous, survivors, receipts, nas-keep20 or a
// rule file. K that grew to cover a batch-two candidate must stop batch two.
var errInputsChanged = errors.New("a pinned input changed since the reviewed plan: no further batch is sent")

// errReceiptAged is the abort for a NAS readback that expired between plan and
// a batch's wire call.
var errReceiptAged = errors.New("a NAS survivor receipt aged out before this batch: no further batch is sent")

// errReceiptMutated is the abort for a NAS path mutated at or after its readback
// between plan and a batch's wire call, under the inventory basis.
var errReceiptMutated = errors.New("a NAS survivor path was mutated at or after its readback before this batch: no further batch is sent")

// deleteBatchOnce is the only place this program mutates the bucket, so it
// proves the whole batch itself and trusts no caller: every row must still be
// admissible (keep list, receipts, survivor proof), every survivor and every
// candidate must HEAD back exactly as pinned, and only then is one
// DeleteObjects sent. Any failure records skipped_survivor for the whole batch,
// sends nothing, and aborts the run.
//
// Order, all before the send: hash the pinned files, HEAD the survivors, HEAD
// the candidates, hash the pins again, re-check the NAS receipt ages.
func deleteBatchOnce(ctx context.Context, st objectStore, r *rules, adm *admission, rows []manifestRow, record func([]ledgerRow) error) error {
	if len(rows) == 0 {
		return nil
	}
	if err := ctx.Err(); err != nil {
		return abortBatch(rows, outcomeSkippedSurvivor, "run_aborted:"+err.Error(), record)
	}
	// The store must be the protect file's bucket: a batch is only ever proven
	// against the bucket the reviewed rules describe.
	if st.Bucket() != r.Bucket {
		return abortBatch(rows, outcomeSkippedSurvivor, "bucket_mismatch:"+st.Bucket(), record)
	}
	// The lock read-back must be the store's bucket too, whoever the caller was.
	if err := adm.locked.checkBucket(r.Bucket, st.Bucket()); err != nil {
		return abortBatch(rows, outcomeSkippedSurvivor, "lock_bucket_mismatch:"+err.Error(), record)
	}
	// The only mutation boundary re-runs full admission for every row. A row
	// with no survivor proof, a K key, or a candidate whose receipt is missing
	// or mismatched never reaches a batch, whoever the caller was.
	for _, row := range rows {
		// The lineage class carries no survivor row: the output is not on the
		// NAS, so its keep-20 proof is the pinned --lineage rows and its
		// sources' NAS inventory rows. It is proved by those, never by a
		// survivor copy.
		if row.Survivor == nil && row.Class != deleteOldGenerationOnly && row.Class != deleteWindow20dLineageOnNAS && row.Class != deleteRawKECovered {
			return abortBatch(rows, outcomeSkippedSurvivor, "no_survivor_proof:"+row.Key, record)
		}
		o := object{Key: row.Key, Size: row.Size, ETag: row.ETag, MTime: row.MTime}
		// The rules themselves are re-decided too: the Keep Everything roster
		// and every other protection must still hold this key out of a delete
		// class, whoever built the batch.
		if class, reason := r.decide(o); !class.deletes() || class != row.Class {
			return abortBatch(rows, outcomeSkippedSurvivor, "readmit_rules_"+string(class)+":"+reason+":"+row.Key, record)
		}
		if c, held := adm.admit(r, o, row.Class); held {
			return abortBatch(rows, outcomeSkippedSurvivor, "readmit_"+string(c), record)
		}
		// The KE raw cover class is the one class whose authority is a pinned
		// plan and a live cover, not a survivor row. It re-proves both here,
		// immediately before the wire, and refuses on anything but an exact match.
		if row.Class == deleteRawKECovered {
			if err := adm.keCoverWireGate(o, row.KEIntent); err != nil {
				return abortBatch(rows, outcomeSkippedSurvivor, err.Error(), record)
			}
		}
		if sha, ok := adm.candidateSHA(o); !ok || sha != row.SHA256 {
			return abortBatch(rows, outcomeSkippedSurvivor, "candidate_unverified:"+row.Key, record)
		}
		if adm.retireWithoutSurvivor(row.Key, row.Class) || row.Class == deleteWindow20dLineageOnNAS {
			// A retirement or a lineage delete has no copy to compare or HEAD,
			// and a row that names one anyway is not this plan's row. A lineage
			// row's proof is its sources' NAS rows, re-proved by admission above
			// and by checkLineageManifest below.
			if row.Survivor != nil {
				return abortBatch(rows, outcomeSkippedSurvivor, "survivorless_row_carries_a_survivor:"+row.Key, record)
			}
		} else if row.Class == deleteRawKECovered {
			// The KE raw cover class names no survivor row either: its authority is
			// the pinned cover plan, re-proved by keCoverWireGate below. A row that
			// carries a survivor anyway is not this class's row.
			if row.Survivor != nil {
				return abortBatch(rows, outcomeSkippedSurvivor, "ke_cover_row_carries_a_survivor:"+row.Key, record)
			}
		} else if proof, ok := adm.survivors[row.Key]; !ok || *row.Survivor != proof.Survivor {
			return abortBatch(rows, outcomeSkippedSurvivor, "survivor_differs_from_proof:"+row.Key, record)
		}
		// The row must still be exactly what the fresh listing holds. A key the
		// listing no longer carries, or carries at another size, ETag or mtime,
		// cannot be the object the manifest named, so the batch never goes out
		// and no ETag comparison is skipped for lack of a fresh entry.
		fresh, ok := r.Fresh[row.Key]
		if !ok {
			return abortBatch(rows, outcomeSkippedSurvivor, "absent_from_fresh_listing:"+row.Key, record)
		}
		if fresh != o {
			return abortBatch(rows, outcomeSkippedSurvivor,
				fmt.Sprintf("fresh_identity_size=%d_etag=%s_mtime=%d:%s", fresh.Size, fresh.ETag, fresh.MTime, row.Key), record)
		}
	}
	// (a) Every pinned input must not have moved since the plan: the keep list,
	// the survivors and receipts a batch rests on, the NAS receipts and every
	// rule file. K that grew between batches is the worst case, so this runs
	// before any HEAD.
	if err := adm.recheckInputs(); err != nil {
		return abortBatch(rows, outcomeSkippedSurvivor, err.Error(), record)
	}
	// (a2) Every released roster key must still satisfy both release conditions
	// against the K and receipts now loaded: a served cover binding and no K row
	// of its own. A release that no longer holds refuses the whole run.
	for _, key := range sortedKeys(adm.release) {
		if err := adm.checkRelease(key); err != nil {
			return abortBatch(rows, outcomeSkippedSurvivor, "release_invalid:"+err.Error(), record)
		}
	}
	// (b) Every distinct R2 survivor must HEAD back exactly as kept.
	proven := map[string]bool{}
	// headETag records what each survivor actually is now, for the same-bytes
	// cross-check below: headProves already required this HEAD's ETag to equal
	// the K row's, so the K ETag is the HEAD's ETag.
	headETag := map[string]string{}
	for _, row := range rows {
		if row.Survivor == nil || row.Survivor.Store != "r2" || proven[row.Survivor.Key] {
			continue
		}
		proven[row.Survivor.Key] = true
		// An R2 survivor must be frozen while this batch writes: under a prefix
		// an indefinite, enabled rule of the pinned lock read-back names, or -
		// only with the exact unlocked acknowledgement - a K member from a
		// source that names a protected primary. A kept copy with neither
		// guarantee can be rewritten or deleted mid-batch, so the batch never
		// goes out.
		if !adm.survivorFrozen(row.Survivor.Key) {
			return abortBatch(rows, outcomeSkippedSurvivor, "survivor_unlocked:"+row.Survivor.Key, record)
		}
		k, ok := adm.keep[row.Survivor.Key]
		if !ok {
			return abortBatch(rows, outcomeSkippedSurvivor, "survivor_not_in_keep_list:"+row.Survivor.Key, record)
		}
		if err := headProves(ctx, st, row.Survivor.Key, row.Survivor.Size, trimETag(k.ETag)); err != nil {
			return abortBatch(rows, outcomeSkippedSurvivor, err.Error(), record)
		}
		headETag[row.Survivor.Key] = trimETag(k.ETag)
	}
	// A "same" survivor claims the very same bytes. The only value that proves
	// that is a single-part MD5 ETag, which is the content's digest, present on
	// both the candidate (as planned and as the manifest records it) and the
	// survivor's K row and HEAD. A multipart ETag digests the part layout and
	// any other value digests nothing, so neither may stand in: such a row
	// aborts the batch instead of resting on the receipt alone.
	for _, row := range rows {
		if row.Survivor == nil || row.Survivor.Store != "r2" || row.Survivor.Kind != "same" {
			continue
		}
		etag := headETag[row.Survivor.Key]
		candidate := trimETag(row.ETag)
		switch {
		case etag == "" || candidate == "":
			return abortBatch(rows, outcomeSkippedSurvivor, "same_survivor_etag_missing:"+row.Key, record)
		case !singlePartMD5(etag) || !singlePartMD5(candidate):
			return abortBatch(rows, outcomeSkippedSurvivor,
				fmt.Sprintf("same_survivor_etag_not_single_part_md5_%s_%s:%s", etag, candidate, row.Key), record)
		case candidate != etag:
			return abortBatch(rows, outcomeSkippedSurvivor,
				fmt.Sprintf("same_survivor_etag_%s_want_%s:%s", etag, candidate, row.Key), record)
		}
	}
	// (c) Every candidate must still be exactly the object the manifest names.
	// R2 ignores If-Match on DELETE, so this is the overwrite window's only
	// proof: a candidate rewritten after the plan is skipped, not deleted.
	for _, row := range rows {
		if err := headProves(ctx, st, row.Key, row.Size, trimETag(row.ETag)); err != nil {
			return abortBatch(rows, outcomeSkippedSurvivor, err.Error(), record)
		}
	}
	// (c2) A candidate inside its stream's best-14 window rests on a covering
	// output the live generation serves. Under the inventory basis that cover is
	// HEADed here too, and every such candidate must have one: it must still be
	// the K row's exact bytes, or the raw's bytes are not proven to be in any
	// served output and the batch never goes out.
	if err := checkBest14Covers(ctx, st, r, adm, rows); err != nil {
		return abortBatch(rows, outcomeSkippedSurvivor, err.Error(), record)
	}
	// (c3) The owner's keep-20-on-NAS rule names the candidate's own inventory
	// row, so it is proved again here for every in-window row: an R2 survivor
	// (a cover, a page key) never stands on that row's behalf, and a mutation of
	// the candidate's own path since the plan stops the batch.
	if err := checkInventoryOwnRows(r, adm, rows); err != nil {
		return abortBatch(rows, outcomeSkippedSurvivor, err.Error(), record)
	}
	// (d) A sibling file may have changed while these HEADs ran: re-hash every
	// pinned input again, so no DeleteObjects rests on a proof made against
	// bytes that moved during the HEADs.
	if err := adm.recheckInputs(); err != nil {
		return abortBatch(rows, outcomeSkippedSurvivor, err.Error(), record)
	}
	// (e) A NAS receipt that was live at run start may have aged out, or - under
	// the inventory basis - a mutation may have landed since the batch proved the
	// path. Both refuse the batch before the wire.
	for _, row := range rows {
		if row.Survivor == nil || row.Survivor.Store != "nas" {
			continue
		}
		path := row.Survivor.RelativePath
		if path == "" {
			path = row.Survivor.Key
		}
		if adm.nasBasis == basisInventory {
			if err := adm.checkNASPathMutation(path, row.Survivor.Size); err != nil {
				return abortBatch(rows, outcomeSkippedSurvivor, errReceiptMutated.Error()+": "+err.Error(), record)
			}
			continue
		}
		if err := adm.checkNASAge(path, clock().UTC(), adm.maxAge); err != nil {
			return abortBatch(rows, outcomeSkippedSurvivor, errReceiptAged.Error()+": "+err.Error(), record)
		}
	}
	if err := ctx.Err(); err != nil {
		return abortBatch(rows, outcomeSkippedSurvivor, "run_aborted:"+err.Error(), record)
	}
	keys := make([]string, len(rows))
	sizes := make(map[string]int64, len(rows))
	for i, row := range rows {
		keys[i], sizes[row.Key] = row.Key, row.Size
	}
	// A KE raw cover DELETE writes its intent durably before the wire, so a crash
	// between here and the receipt leaves an unresolved intent rather than an
	// unrecorded deletion. Any other class writes none.
	keRows := make(map[string]*keCoverIntent, len(rows))
	for _, row := range rows {
		if row.Class != deleteRawKECovered {
			continue
		}
		if row.KEIntent == nil {
			return abortBatch(rows, outcomeSkippedSurvivor, "ke_cover_row_has_no_intent:"+row.Key, record)
		}
		if err := adm.writeKEIntent(row.KEIntent, clock().UTC().Format(time.RFC3339)); err != nil {
			return abortBatch(rows, outcomeSkippedSurvivor, "ke_cover_intent_not_durable:"+row.Key, record)
		}
		keRows[row.Key] = row.KEIntent
	}
	deleted, failures, err := st.DeleteObjects(ctx, keys)
	if err != nil {
		// The wire answered with an error. A held or retired DELETE is a
		// non-terminal refusal: record it as such, never as an absence, and
		// never retry the batch blindly.
		if detail, held := keCoverIntentError(err); held {
			rows2 := make([]ledgerRow, 0, len(rows))
			for _, row := range rows {
				rows2 = append(rows2, ledgerRow{Key: row.Key, Size: row.Size, Outcome: outcomeFailed, Detail: detail})
			}
			return record(rows2)
		}
		failedRows := make([]ledgerRow, len(rows))
		for i, row := range rows {
			failedRows[i] = ledgerRow{Key: row.Key, Size: row.Size, Outcome: outcomeFailed, Detail: err.Error()}
		}
		return record(failedRows)
	}
	// A KE raw whose DELETE the service did not confirm keeps its intent
	// unresolved: only a confirmed delete writes the clearing receipt.
	for key, intent := range keRows {
		confirmed := false
		for _, k := range deleted {
			if k == key {
				confirmed = true
				break
			}
		}
		if confirmed {
			_ = adm.writeKEReceipt(intent, "deleted", "", clock().UTC().Format(time.RFC3339))
		}
	}
	result := make([]ledgerRow, 0, len(rows))
	for _, k := range deleted {
		result = append(result, ledgerRow{Key: k, Size: sizes[k], Outcome: outcomeDeleted})
		delete(sizes, k)
	}
	for k, detail := range failures {
		result = append(result, ledgerRow{Key: k, Size: sizes[k], Outcome: outcomeFailed, Detail: detail})
		delete(sizes, k)
	}
	for k, size := range sizes {
		result = append(result, ledgerRow{Key: k, Size: size, Outcome: outcomeFailed, Detail: "absent from DeleteObjects response"})
	}
	return record(result)
}

// checkBest14Covers proves a best-14 candidate's covering output before the
// wire. It runs only under --nas-survivor-basis inventory: a candidate inside
// its stream's best-14 window leaves R2 because a served stitched output already
// holds its bytes, so that output must HEAD back as the exact K row - size and
// ETag equal - in addition to the NAS survivor's own checks. Every in-window
// candidate is checked whether or not its own survivor is on the NAS, and a row
// with no serving cover aborts the batch rather than passing silently. Any
// failure aborts the batch.
func checkBest14Covers(ctx context.Context, st objectStore, r *rules, adm *admission, rows []manifestRow) error {
	if r.NASBasis != basisInventory {
		return nil
	}
	proven := map[string]bool{}
	for _, row := range rows {
		o := object{Key: row.Key, Size: row.Size}
		covers := adm.best14ServedCovers(o, r.Best14Coverage[row.Key])
		// Any candidate the rules call covered rests on that cover, and any
		// candidate inside its best-14 window needs one whether or not the
		// rules named the covered class. A derived identity is asked the wider
		// question, exactly as admission asked it.
		if len(covers) == 0 {
			ids := r.Identities[row.Key]
			inWindow := r.inBest14Window(ids)
			if derivedOnly(ids) {
				inWindow = r.inBest14WindowAll(ids)
			}
			if row.Class == deleteBest14RawStitched || inWindow {
				return fmt.Errorf("best14_cover_unproven:%s:no served K cover", row.Key)
			}
			continue
		}
		for _, k := range covers {
			if proven[k.Key] {
				continue
			}
			proven[k.Key] = true
			if err := headProves(ctx, st, k.Key, k.Size, trimETag(k.ETag)); err != nil {
				return fmt.Errorf("best14_cover_unproven:%s:%w", row.Key, err)
			}
		}
	}
	return nil
}

// checkInventoryOwnRows re-proves the candidate's own NAS inventory row for
// every row of a batch whose delete classes rest on the inventory gates: every
// key a direct identity puts inside its keep-20 window, and every key carrying a
// derived identity wherever its inferred interval falls. The survivor row names
// a copy of the bytes; the keep-20 proof is the mapping from the candidate's own
// key to its own NAS path, which no cover can stand in for. A candidate whose
// row is absent, at another size, read before the R2 object's last change, or
// mutated at or after its readback aborts the batch. A derived row is also
// re-judged by the best-14 gate here, so the boundary passes nothing admission
// would have held.
func checkInventoryOwnRows(r *rules, adm *admission, rows []manifestRow) error {
	if r.NASBasis != basisInventory {
		return nil
	}
	for _, row := range rows {
		o := object{Key: row.Key, Size: row.Size, MTime: row.MTime}
		ids := r.Identities[row.Key]
		// A lineage row's win cannot rest on an own NAS row: the output is not on
		// the NAS. Its source rows are proved by admission and
		// checkLineageManifest instead.
		if row.Class == deleteWindow20dLineageOnNAS {
			continue
		}
		if !r.inventoryWindowCandidate(ids) {
			continue
		}
		derived := derivedOnly(ids)
		if c, held := adm.admitOwnNASRow(o); held {
			// A derived identity reports the one derived class, so the boundary
			// never passes an inferred row off as a catalogued one.
			if derived {
				c = protectInventoryDerivedIdentity
			}
			return fmt.Errorf("nas_own_row_unproven:%s:%s:%s", string(c), admissionReason[c], row.Key)
		}
		// A key carrying a derived identity may only go when its best-14 gate
		// passes over every identity, exactly as admission judged it.
		if derived && adm.best14GateFor(r, o) != nil {
			return fmt.Errorf("nas_own_row_unproven:%s:%s:%s", string(protectInventoryDerivedIdentity),
				admissionReason[protectInventoryDerivedIdentity], row.Key)
		}
	}
	return nil
}

// headProves requires one HEAD to answer with exactly the pinned size and
// ETag. Any error, any miss and any disagreement is a failure.
func headProves(ctx context.Context, st objectStore, key string, size int64, etag string) error {
	gotSize, gotETag, err := st.HeadObject(ctx, key)
	switch {
	case err != nil:
		return fmt.Errorf("head_failed:%s:%w", key, err)
	case gotSize != size:
		return fmt.Errorf("head_size_%d_want_%d:%s", gotSize, size, key)
	case etag == "" || gotETag != etag:
		return fmt.Errorf("head_etag_%s_want_%s:%s", gotETag, etag, key)
	}
	return nil
}

// abortBatch records every key of an unsent batch and returns the error that
// stops the run and keeps every later batch unsent.
func abortBatch(rows []manifestRow, o outcome, detail string, record func([]ledgerRow) error) error {
	out := make([]ledgerRow, len(rows))
	for i, row := range rows {
		out[i] = ledgerRow{Key: row.Key, Size: row.Size, Outcome: o, Detail: detail}
	}
	if err := record(out); err != nil {
		return err
	}
	return fmt.Errorf("%s: %s", o, detail)
}

func sortedKeysOf(m map[string]string) []string {
	keys := map[string]bool{}
	for k := range m {
		keys[k] = true
	}
	return sortedKeys(keys)
}

// loadFresh reads the fresh listing rows for the manifest's keys only.
func loadFresh(listing sourceFile, manifest sourceFile) (map[string]object, error) {
	want := map[string]bool{}
	if err := manifest.eachLine(func(line string) error {
		var row manifestRow
		if err := json.Unmarshal([]byte(line), &row); err != nil {
			return err
		}
		want[row.Key] = true
		return nil
	}); err != nil {
		return nil, err
	}
	fresh := make(map[string]object, len(want))
	err := eachSnapshot(listing.data, func(o object) error {
		if want[o.Key] {
			fresh[o.Key] = o
		}
		return nil
	})
	return fresh, err
}
