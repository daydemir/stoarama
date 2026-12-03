package api

import (
	"context"
	"errors"
	"net/http"
	"strings"
	"sync"

	awshttp "github.com/aws/aws-sdk-go-v2/aws/transport/http"
	"github.com/daydemir/stoarama/backend/internal/r2"
	"golang.org/x/sync/errgroup"
)

// GSS delivery holds for the non-Keep-Everything NAS day lane.
//
// Owner (Deniz, Nov 28): keep-20 on the NAS, everything stitched on R2, Best-14
// on R2 but also on the NAS via keep-20, the rest deletable once confirmed not
// in that list; "Live + 1 rollback". Chief of staff (Mooney, Nov 29): a
// non-Keep-Everything NAS raw outside keep-20 is held only when it sources a
// live or rollback stitched output R2 does not hold at its exact key and size,
// checked by a live HEAD at plan time and again just before the delete.
//
// 0281 records, per generation, the source clips the roster resolved, and per
// live or rollback generation the stitched outputs those clips were stitched
// into, at the registry's key, size and (single-part MD5) etag.
// nas_cleanup_day_gss_live answers which of them a clip sources. This file is
// the only R2 authority: cleanupDayGSSVerdicts HEADs each one. Every failure
// mode - a 404, a 5xx, a timeout, a transport error, a size or etag mismatch, or
// a live or rollback source the roster did not attribute to an output - keeps
// the clip held. Nothing here releases a hold on its own: the unit still needs
// every existing refusal to pass, and the SQL predicate the preparer and runner
// use stays the conservative one.

// nasCleanupDayGSSBlock is the refusal for a unit holding a GSS source.
const nasCleanupDayGSSBlock = "catalogued clip is held: a GSS delivery source whose live or rollback stitched output is not proven present in R2"

// nasCleanupDayGSSHeldMaxClips bounds one read-only pre-filter request.
const nasCleanupDayGSSHeldMaxClips = 100000

// The verdicts one output's live check records. Only present releases a clip;
// every other verdict (and every error) holds it.
const (
	cleanupDayGSSPresent      = "present"
	cleanupDayGSSMissing      = "missing"
	cleanupDayGSSSize         = "size"
	cleanupDayGSSETag         = "etag"
	cleanupDayGSSError        = "error"
	cleanupDayGSSUnattributed = "unattributed"
)

// cleanupDayGSSProof names the check a caller is making, so the receipts it
// writes say which one. An empty Phase writes no receipt (a read-only
// pre-filter, which is not delete authority).
type cleanupDayGSSProof struct {
	Phase   string
	PlanID  int64
	UnitID  int64
	Attempt int
}

// cleanupDayGSSOutput is one live or rollback stitched output a clip sources,
// at the registry's key, size and (single-part MD5) etag. An unattributed row
// has no identity: the roster named the clip a source of a live or rollback
// generation but recorded no output for it, so no HEAD can prove it.
type cleanupDayGSSOutput struct {
	Generation string
	Key        string
	SizeBytes  int64
	ETag       string
	Attributed bool
}

// cleanupDayGSSVerdict is the outcome of one output's live R2 check, exactly as
// it is receipted.
type cleanupDayGSSVerdict struct {
	Clip       int64
	Output     cleanupDayGSSOutput
	Verdict    string
	HeadStatus int
	HeadSize   int64
	HeadETag   string
}

// held reports whether the verdict keeps its clip held.
func (v cleanupDayGSSVerdict) held() bool { return v.Verdict != cleanupDayGSSPresent }

// cleanupDayGSSSources reads, per clip, the live and rollback outputs it
// sources. A clip with no rows sources only older generations, so the GSS rule
// no longer holds it; a clip with an unattributed row is held.
func cleanupDayGSSSources(ctx context.Context, q cleanupDayQuerier, clips []int64) (map[int64][]cleanupDayGSSOutput, error) {
	if len(clips) == 0 {
		return nil, nil
	}
	rows, err := q.Query(ctx, `SELECT c.clip,g.generation,g.object_key,g.size_bytes,g.etag,g.object_known
 FROM unnest($1::bigint[]) c(clip) CROSS JOIN LATERAL nas_cleanup_day_gss_live(c.clip) g
 ORDER BY c.clip,g.generation,g.object_key`, clips)
	if err != nil {
		return nil, errors.New("GSS delivery source check unavailable")
	}
	defer rows.Close()
	out := map[int64][]cleanupDayGSSOutput{}
	for rows.Next() {
		var clip int64
		var o cleanupDayGSSOutput
		if err := rows.Scan(&clip, &o.Generation, &o.Key, &o.SizeBytes, &o.ETag, &o.Attributed); err != nil {
			return nil, errors.New("GSS delivery source check unavailable")
		}
		out[clip] = append(out[clip], o)
	}
	if err := rows.Err(); err != nil {
		return nil, errors.New("GSS delivery source check unavailable")
	}
	return out, nil
}

// cleanupDayGSSVerdictOf compares one HEAD answer with the registry identity.
// The etag is compared only when the registry recorded a single-part MD5; a
// multipart etag can only be checked by size. The delete-authority HEAD never
// follows a redirect, so a 3xx is an error like any other unproven answer.
func cleanupDayGSSVerdictOf(o cleanupDayGSSOutput, status int, size int64, etag string) string {
	return cleanupDayVerdictOf(o.SizeBytes, o.ETag, status, size, etag)
}

// cleanupDayVerdictOf is the one comparison both day-lane proofs use: a live
// object at the recorded size, and at the recorded etag when that etag is a
// single-part MD5. Every other answer, and every transport failure (status 0),
// is a refusal.
func cleanupDayVerdictOf(wantSize int64, wantETag string, status int, size int64, etag string) string {
	switch {
	case status == http.StatusNotFound:
		return cleanupDayKEMissing
	case status != http.StatusOK:
		return cleanupDayKEError
	case size != wantSize:
		return cleanupDayKESize
	case wantETag != "" && !strings.EqualFold(strings.Trim(etag, `"`), wantETag):
		return cleanupDayKEETag
	}
	return cleanupDayKEPresent
}

// cleanupDayHeadStatus is the HTTP status an R2 HEAD answered, or 0 when the
// failure was a transport timeout and no response arrived.
func cleanupDayHeadStatus(err error) int {
	if err == nil {
		return http.StatusOK
	}
	if r2.IsNotFound(err) {
		return http.StatusNotFound
	}
	var response *awshttp.ResponseError
	if errors.As(err, &response) {
		return response.HTTPStatusCode()
	}
	return 0
}

// cleanupDayGSSVerdicts is the whole proof: which live or rollback outputs each
// clip sources, one bounded HEAD per distinct key, and one verdict per output.
// A failed HEAD is a verdict for its own output, never a failure of the check,
// so one unreachable key cannot hide the rest. Each HEAD is the delete-authority
// read: it never follows a redirect, and a 3xx is an error verdict.
func cleanupDayGSSVerdicts(ctx context.Context, q cleanupDayQuerier, store *r2.Client, clips []int64) ([]cleanupDayGSSVerdict, error) {
	sources, err := cleanupDayGSSSources(ctx, q, clips)
	if err != nil {
		return nil, err
	}
	type head struct {
		status int
		size   int64
		etag   string
	}
	keys := map[string]bool{}
	for _, outputs := range sources {
		for _, o := range outputs {
			if o.Attributed {
				keys[o.Key] = true
			}
		}
	}
	heads := map[string]head{}
	if len(keys) > 0 && store != nil {
		headCtx, cancel := context.WithTimeout(ctx, nasCleanupDayHeadTimeout)
		defer cancel()
		group, groupCtx := errgroup.WithContext(headCtx)
		group.SetLimit(nasCleanupDayHeads)
		var mu sync.Mutex
		for key := range keys {
			key := key
			group.Go(func() error {
				answer, err := store.HeadRefusingRedirect(groupCtx, key)
				h := head{status: cleanupDayHeadStatus(err), etag: strings.Trim(answer.ETag, `"`)}
				if err == nil {
					h.size = answer.SizeBytes
				}
				mu.Lock()
				heads[key] = h
				mu.Unlock()
				return nil
			})
		}
		_ = group.Wait()
	}
	var verdicts []cleanupDayGSSVerdict
	for clip, outputs := range sources {
		for _, o := range outputs {
			v := cleanupDayGSSVerdict{Clip: clip, Output: o}
			switch {
			case !o.Attributed:
				v.Verdict = cleanupDayGSSUnattributed
			default:
				// No store, an unanswered key (its HEAD timed out) or a
				// transport failure is an error: the clip stays held.
				h, ok := heads[o.Key]
				if !ok {
					v.Verdict = cleanupDayGSSError
					break
				}
				v.HeadStatus, v.HeadSize, v.HeadETag = h.status, h.size, h.etag
				v.Verdict = cleanupDayGSSVerdictOf(o, h.status, h.size, h.etag)
			}
			verdicts = append(verdicts, v)
		}
	}
	return verdicts, nil
}

// cleanupDayGSSHeld is the server's authoritative check for one unit: the
// clips it would delete that are still GSS-held, and the receipts of the
// check. One GSS-held clip refuses the whole unit. An error holds, never
// releases.
func cleanupDayGSSHeld(ctx context.Context, q cleanupDayQuerier, store *r2.Client, clips []int64, proof cleanupDayGSSProof) (held []int64, err error) {
	verdicts, err := cleanupDayGSSVerdicts(ctx, q, store, clips)
	if err != nil {
		return nil, err
	}
	if err := cleanupDayGSSReceipts(ctx, q, verdicts, proof); err != nil {
		return nil, err
	}
	seen := map[int64]bool{}
	for _, v := range verdicts {
		if v.held() && !seen[v.Clip] {
			seen[v.Clip] = true
			held = append(held, v.Clip)
		}
	}
	return held, nil
}

// cleanupDayGSSReceipts appends one receipt per output of the check. A permit
// is issued only after the receipts of that same check were written, so the
// evidence and the permit commit together.
func cleanupDayGSSReceipts(ctx context.Context, q cleanupDayQuerier, verdicts []cleanupDayGSSVerdict, proof cleanupDayGSSProof) error {
	if proof.Phase == "" || len(verdicts) == 0 {
		return nil
	}
	var planID, unitID *int64
	if proof.PlanID > 0 {
		planID = &proof.PlanID
	}
	if proof.UnitID > 0 {
		unitID = &proof.UnitID
	}
	// One statement for the whole check: an unnest of parallel arrays keeps the
	// evidence beside the permit it authorizes in one round trip.
	generations := make([]string, len(verdicts))
	clips := make([]int64, len(verdicts))
	keys := make([]string, len(verdicts))
	sizes := make([]int64, len(verdicts))
	statuses := make([]int32, len(verdicts))
	headSizes := make([]int64, len(verdicts))
	headETags := make([]string, len(verdicts))
	phases := make([]string, len(verdicts))
	outcomes := make([]string, len(verdicts))
	for i, v := range verdicts {
		generations[i], clips[i], keys[i] = v.Output.Generation, v.Clip, v.Output.Key
		sizes[i], statuses[i] = v.Output.SizeBytes, int32(v.HeadStatus)
		headSizes[i], headETags[i] = v.HeadSize, strings.Trim(v.HeadETag, `"`)
		phases[i], outcomes[i] = proof.Phase, v.Verdict
	}
	if _, err := q.Exec(ctx, `INSERT INTO nas_cleanup_day_gss_receipts(phase,plan_id,unit_id,generation,clip_id,object_key,
 expected_size,head_status,head_size,head_etag,verdict)
 SELECT p,$1,$2,g,c,k,s,st,hs,he,v FROM unnest($3::text[],$4::text[],$5::bigint[],$6::text[],$7::bigint[],$8::int[],$9::bigint[],$10::text[],$11::text[])
  x(p,g,c,k,s,st,hs,he,v)`, planID, unitID, phases, generations, clips, keys, sizes, statuses, headSizes, headETags, outcomes); err != nil {
		return errors.New("day GSS receipt failed")
	}
	return nil
}
