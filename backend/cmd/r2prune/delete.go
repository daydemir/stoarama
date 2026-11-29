package main

import (
	"bufio"
	"context"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"os"
	"sync"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/s3"
	"github.com/aws/aws-sdk-go-v2/service/s3/types"
	"golang.org/x/sync/errgroup"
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
	// survivor HEAD before it did not prove the copy it was admitted on.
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
// bucket, and one HEAD per distinct survivor before a batch may go out. Tests
// supply a fake that counts both.
type objectStore interface {
	Bucket() string
	DeleteObjects(ctx context.Context, keys []string) ([]string, map[string]string, error)
	HeadObject(ctx context.Context, key string) (int64, string, error)
}

func (s store) Bucket() string { return s.bucket }

// DeleteObjects sends one batch and reports what the service said it deleted
// and what it refused, by key.
func (s store) DeleteObjects(ctx context.Context, keys []string) ([]string, map[string]string, error) {
	ids := make([]types.ObjectIdentifier, len(keys))
	for i, k := range keys {
		ids[i] = types.ObjectIdentifier{Key: aws.String(k)}
	}
	out, err := s.s3.DeleteObjects(ctx, &s3.DeleteObjectsInput{Bucket: aws.String(s.bucket),
		Delete: &types.Delete{Objects: ids, Quiet: aws.Bool(false)}})
	if err != nil {
		return nil, nil, err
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

// HeadObject reads a survivor's current size and ETag. Any non-200, transport
// error or ambiguous answer is an error: an unproven survivor is a failure.
func (s store) HeadObject(ctx context.Context, key string) (int64, string, error) {
	out, err := s.s3.HeadObject(ctx, &s3.HeadObjectInput{Bucket: aws.String(s.bucket), Key: aws.String(key)})
	if err != nil {
		return 0, "", err
	}
	if out.ContentLength == nil {
		return 0, "", fmt.Errorf("head %q: no content length", key)
	}
	return *out.ContentLength, trimETag(aws.ToString(out.ETag)), nil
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
	ledger := fs.String("ledger", "", "new ledger JSONL path")
	workers := fs.Int("workers", 4, "parallel DeleteObjects requests")
	limit := fs.Int("limit", 0, "delete at most this many keys (0: all), for a canary")
	nasMaxAge := fs.Duration("nas-max-age", defaultNASMaxAge, "refuse when a NAS survivor receipt is older than this (max "+maxNASMaxAge.String()+")")
	fs.Parse(args)
	if *manifest == "" || *expected == "" || *ledger == "" || *summaryPath == "" || *freshPath == "" {
		return errors.New("--manifest, --summary, --fresh-listing, --expected-sha256 and --ledger are required")
	}
	if *workers < 1 {
		return errors.New("--workers must be at least 1")
	}
	if *nasMaxAge <= 0 || *nasMaxAge > maxNASMaxAge {
		return fmt.Errorf("--nas-max-age must be positive and at most %s", maxNASMaxAge)
	}
	run, err := verifyReviewedInputs(*manifest, *summaryPath, *expected, files)
	if err != nil {
		return err
	}
	started := time.Now().UTC()
	adm, err := loadAdmission(files)
	if err != nil {
		return err
	}
	if adm.pins != run.Inputs["best14_pins"] {
		return fmt.Errorf("best14-pins SHA-256 %s is not the reviewed %s", adm.pins, run.Inputs["best14_pins"])
	}
	if err := adm.checkNASFresh(*manifest, started, *nasMaxAge); err != nil {
		return err
	}
	st, err := newObjectStore()
	if err != nil {
		return err
	}
	r, err := files.load()
	if err != nil {
		return err
	}
	if run.FreshListingSHA256, err = fileSHA256(*freshPath); err != nil {
		return err
	}
	if r.Fresh, err = loadFresh(*freshPath, *manifest); err != nil {
		return err
	}
	// Coverage outputs are judged against the same fresh listing, never the
	// plan-time snapshot.
	if r.Outputs, err = scanOutputSizes(*freshPath, r.OutputKeys); err != nil {
		return err
	}
	run.NASMaxAge = nasMaxAge.String()
	return deleteManifest(ctx, st, r, adm, run, *manifest, *ledger, *workers, *limit)
}

// runHeader is the ledger's first line: exactly what this run was proven
// against.
type runHeader struct {
	Type           string            `json:"type"`
	ManifestSHA256 string            `json:"manifest_sha256"`
	Inputs         map[string]string `json:"inputs_sha256"`
	RecentFrom     string            `json:"recent_from"`
	Release        string            `json:"release"`
	// FreshListingSHA256 pins the listing each key's identity was re-checked against.
	FreshListingSHA256 string `json:"fresh_listing_sha256"`
	PinsSHA256         string `json:"best14_pins_sha256"`
	NASMaxAge          string `json:"nas_max_age"`
	Limit              int    `json:"limit"`
	StartedAt          string `json:"started_at"`
}

// verifyReviewedInputs refuses unless the manifest and every rule file the
// re-check reads are byte-identical to the reviewed plan's, and recent-from
// is the one that plan used.
func verifyReviewedInputs(manifest, summaryPath, expected string, files ruleFiles) (runHeader, error) {
	run := runHeader{Type: "run"}
	raw, err := os.ReadFile(summaryPath)
	if err != nil {
		return run, err
	}
	var sum summary
	if err := json.Unmarshal(raw, &sum); err != nil {
		return run, err
	}
	if run.ManifestSHA256, err = fileSHA256(manifest); err != nil {
		return run, err
	}
	if run.ManifestSHA256 != expected || sum.ManifestSHA256 != expected {
		return run, fmt.Errorf("manifest SHA-256 %s, summary %s, reviewed %s must all match", run.ManifestSHA256, sum.ManifestSHA256, expected)
	}
	if files.recentFrom != sum.RecentFrom {
		return run, fmt.Errorf("--recent-from %q is not the plan's %q", files.recentFrom, sum.RecentFrom)
	}
	if run.Inputs, err = files.digests(); err != nil {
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
	run.RecentFrom, run.Release = sum.RecentFrom, sum.Release
	return run, nil
}

// deleteManifest re-decides every key against freshly loaded rules and re-runs
// every admission proof right before the wire; a key that no longer decides to
// the same delete class, or whose survivor proof does not hold, is skipped and
// recorded, never deleted.
func deleteManifest(ctx context.Context, st objectStore, r *rules, adm *admission, run runHeader, manifest, ledgerPath string, workers, limit int) error {
	if st.Bucket() != r.Bucket {
		return fmt.Errorf("R2_BUCKET %q is not the protect file's bucket %q", st.Bucket(), r.Bucket)
	}
	lf, err := os.OpenFile(ledgerPath, os.O_WRONLY|os.O_CREATE|os.O_EXCL, 0o600)
	if err != nil {
		return err
	}
	defer lf.Close()
	var mu sync.Mutex
	lw := bufio.NewWriter(lf)
	enc := json.NewEncoder(lw)
	run.Limit, run.StartedAt = limit, time.Now().UTC().Format(time.RFC3339Nano)
	run.PinsSHA256 = adm.pins
	if err := enc.Encode(run); err != nil {
		return err
	}
	var deleted, failed, skipped int64
	record := func(rows []ledgerRow) error {
		mu.Lock()
		defer mu.Unlock()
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
		return lw.Flush()
	}

	// aborted stops scheduling: a failed batch proof ends the run rather than
	// sending a later batch whose survivor was never re-proven.
	g, gctx := errgroup.WithContext(ctx)
	g.SetLimit(workers)
	var batch []manifestRow
	flush := func() {
		b := batch
		batch = nil
		g.Go(func() error { return deleteBatchOnce(gctx, st, adm, b, record) })
	}
	n := 0
	err = eachLine(manifest, func(line string) error {
		if gctx.Err() != nil {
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
		sha := candidateSHA(row, adm)
		if row.SHA256 != "" && row.SHA256 != sha {
			// The reviewed row's own copy of the candidate bytes disagrees with
			// the survivor proof: only a re-pinned manifest can do that, and its
			// bytes are unproven, so the key stays.
			return record([]ledgerRow{{Key: row.Key, Size: row.Size, Outcome: outcomeSkippedProtected,
				Detail: string(protectNoSurvivor) + ":" + admissionReason[protectNoSurvivor]}})
		}
		// Defense in depth: the reviewed row must still pass every admission
		// proof against the files as they are now.
		if c, held := adm.admit(planned, sha); held {
			return record([]ledgerRow{{Key: row.Key, Size: row.Size, Outcome: outcomeSkippedProtected, Detail: string(c) + ":" + admissionReason[c]}})
		}
		// The batch HEAD proves the manifest's survivor; admission proves the
		// survivors file's. They must be the same copy or the key stays.
		if proof, ok := adm.survivors[row.Key]; !ok || row.Survivor == nil || *row.Survivor != proof.Survivor {
			return record([]ledgerRow{{Key: row.Key, Size: row.Size, Outcome: outcomeSkippedProtected,
				Detail: string(protectNoSurvivor) + ":survivor_differs_from_proof"}})
		}
		batch = append(batch, row)
		if len(batch) == deleteBatchSize {
			flush()
		}
		return nil
	})
	if err == nil && len(batch) > 0 {
		flush()
	}
	if werr := g.Wait(); err == nil {
		err = werr
	}
	fmt.Fprintf(os.Stderr, "deleted %d, failed %d, skipped (protected, changed or unproven survivor) %d\n", deleted, failed, skipped)
	if err == nil && failed > 0 {
		err = fmt.Errorf("%d keys failed; see the ledger", failed)
	}
	return err
}

// candidateSHA is the SHA-256 the survivor proof was made against, never the
// manifest's own copy of it: a re-pinned manifest must not be able to move the
// bytes a cover is bound to.
func candidateSHA(row manifestRow, adm *admission) string {
	return adm.survivors[row.Key].SHA256
}

// errPinsChanged is the abort for a pins file rewritten between plan and a
// batch's wire call.
var errPinsChanged = errors.New("best14-pins changed since the reviewed plan: no further batch is sent")

// deleteBatchOnce proves every distinct R2 survivor in this batch is still
// live at exactly the bytes the keep list pins, and only then sends one
// DeleteObjects. A failed proof records skipped_survivor for the whole batch,
// sends nothing, and aborts the run.
//
// Every send re-checks the run context first, so a batch whose sibling already
// aborted never reaches the wire.
func deleteBatchOnce(ctx context.Context, st objectStore, adm *admission, rows []manifestRow, record func([]ledgerRow) error) error {
	if len(rows) == 0 {
		return nil
	}
	if err := ctx.Err(); err != nil {
		return abortBatch(rows, outcomeSkippedSurvivor, "run_aborted:"+err.Error(), record)
	}
	// (a) The opaque pins file must not have moved since the plan.
	if pins, err := fileSHA256(adm.pinsPath); err != nil {
		return abortBatch(rows, outcomeSkippedSurvivor, "pins_unreadable: "+err.Error(), record)
	} else if pins != adm.pins {
		return abortBatch(rows, outcomeSkippedSurvivor, errPinsChanged.Error(), record)
	}
	// (b) Every distinct R2 survivor must HEAD back exactly as kept.
	proven := map[string]bool{}
	for _, row := range rows {
		if row.Survivor == nil || row.Survivor.Store != "r2" || proven[row.Survivor.Key] {
			continue
		}
		proven[row.Survivor.Key] = true
		k, ok := adm.keep[row.Survivor.Key]
		if !ok {
			return abortBatch(rows, outcomeSkippedSurvivor, "survivor_not_in_keep_list:"+row.Survivor.Key, record)
		}
		size, etag, err := st.HeadObject(ctx, row.Survivor.Key)
		switch {
		case err != nil:
			return abortBatch(rows, outcomeSkippedSurvivor, "head_failed:"+row.Survivor.Key+":"+err.Error(), record)
		case size != row.Survivor.Size:
			return abortBatch(rows, outcomeSkippedSurvivor, fmt.Sprintf("head_size_%d_want_%d:%s", size, row.Survivor.Size, row.Survivor.Key), record)
		case etag == "" || etag != trimETag(k.ETag):
			return abortBatch(rows, outcomeSkippedSurvivor, "head_etag_"+etag+"_want_"+k.ETag+":"+row.Survivor.Key, record)
		}
	}
	// A sibling batch may have aborted while these HEADs ran.
	if err := ctx.Err(); err != nil {
		return abortBatch(rows, outcomeSkippedSurvivor, "run_aborted:"+err.Error(), record)
	}
	keys := make([]string, len(rows))
	sizes := make(map[string]int64, len(rows))
	for i, row := range rows {
		keys[i], sizes[row.Key] = row.Key, row.Size
	}
	deleted, failures, err := st.DeleteObjects(ctx, keys)
	if err != nil {
		failedRows := make([]ledgerRow, len(rows))
		for i, row := range rows {
			failedRows[i] = ledgerRow{Key: row.Key, Size: row.Size, Outcome: outcomeFailed, Detail: err.Error()}
		}
		return record(failedRows)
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

// abortBatch records every key of an unsent batch and returns the error that
// stops the run and cancels the other batches.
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
func loadFresh(listing, manifest string) (map[string]object, error) {
	want := map[string]bool{}
	if err := eachLine(manifest, func(line string) error {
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
	err := eachSnapshot(listing, func(o object) error {
		if want[o.Key] {
			fresh[o.Key] = o
		}
		return nil
	})
	return fresh, err
}
