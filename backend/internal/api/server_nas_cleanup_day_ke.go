package api

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"slices"
	"strings"
	"sync"

	"github.com/daydemir/stoarama/backend/internal/r2"
	"github.com/daydemir/stoarama/backend/internal/util"
	"golang.org/x/sync/errgroup"
)

// Keep Everything typed survivors for the NAS day lane (0286, 0320).
//
// Owner (Deniz): "Locked single copy"; "keep everything stitched (on r2)";
// "stitched copy is enough". Chief of staff (Mooney): "a KE NAS raw outside
// keep-20 may go when R2 holds its survivor, verified live: its full stitched
// cover in K via the lineage manifest. Unknown = keep."
//
// A KE day unit is admissible only when every NAS-present clip of its day is
// covered by at least one output of the latest completed survivor load
// (stoaramactl nas-ke-survivors load), or, for an ordinary outside-window
// unit only, a separately approved permanent exact raw reservation. Every
// covering object HEADs exactly 200 at its recorded size and, when that etag
// is a single-part MD5, its etag. Raw always requires a single-part ETag.
// This file is the only R2 authority: cleanupDayKEVerdicts HEADs each covering
// output through the delete-authority client, which never follows a redirect
// and never retries. Every failure - a 404, a 3xx, a 5xx, a timeout, a
// transport error, a size or etag mismatch, or a clip no survivor covers -
// keeps the clip, and one held clip refuses the whole unit. Nothing here
// releases a hold on its own: the unit still needs every existing refusal to
// pass.

// nasCleanupKECoverBlock is the refusal for a clip the latest survivor load
// does not cover.
const nasCleanupKECoverBlock = "Keep Everything clip has no loaded stitched survivor or approved exact raw survivor"

// The verdicts one clip's KE check records. Only present releases a clip; every
// other verdict (and every error) holds it. The comparison is the day lane's
// one verdict function (server_nas_cleanup_day_gss.go), so the two lanes can
// never disagree about what a HEAD answered.
const (
	cleanupDayKEPresent   = cleanupDayGSSPresent
	cleanupDayKEMissing   = cleanupDayGSSMissing
	cleanupDayKESize      = cleanupDayGSSSize
	cleanupDayKEETag      = cleanupDayGSSETag
	cleanupDayKEError     = cleanupDayGSSError
	cleanupDayKEUncovered = "uncovered"
)

// cleanupDayKEProof names the check a caller is making, so the receipts it
// writes say which one. It is the day lane's one proof identity: a GSS check and
// a KE check of the same unit at the same phase write their receipts under the
// same plan, unit and phase. An empty Phase writes no receipt (a read-only
// pre-filter, which is not delete authority).
type cleanupDayKEProof struct {
	Phase          string
	PlanID, UnitID int64
	Attempt        int
	// Raw reservations never widen the swap lane. The actual checked unit
	// also binds the reservation to its approved local date.
	StitchedOnly bool
	LocalDate    string
}

// cleanupDayKEOutput is one typed survivor: a stitched output of the latest
// completed load, an exact permanently reserved raw, or (for ordinary
// outside-window units) the clip's own raw object verified in Durham V3
// custody. Raw never pretends to be a stitched output ID.
type cleanupDayKEOutput struct {
	OutputID               int64
	RawReservationID       *int64
	RawNameSize            bool
	V3StitchedCustodyID    *int64
	V3RawCustodyID         *int64
	Key                    string
	SizeBytes              int64
	ETag                   string
	SHA256                 string
	Bucket, EndpointSHA256 string
}

func (o cleanupDayKEOutput) raw() bool { return o.RawReservationID != nil || o.V3RawCustodyID != nil }

// cleanupDayKEVerdict is the outcome of one covering output's survivor check
// (Durham V3 custody or live R2 HEAD), exactly as it is receipted. An
// uncovered verdict names no output: the clip has no survivor row at all.
type cleanupDayKEVerdict struct {
	Clip       int64
	Output     cleanupDayKEOutput
	CustodyID  *int64
	Verdict    string
	HeadStatus int
	HeadSize   int64
	HeadETag   string
}

// held reports whether the verdict keeps its clip held.
func (v cleanupDayKEVerdict) held() bool { return v.Verdict != cleanupDayKEPresent }

// cleanupDayKESources reads, per clip, the stitched outputs of the latest
// completed survivor load, or an approved raw if no stitched cover exists.
// No rows mean the clip is not covered:
// unknown is not proof, so the clip stays.
func cleanupDayKESources(ctx context.Context, q cleanupDayQuerier, clips []int64, proof cleanupDayKEProof) (map[int64][]cleanupDayKEOutput, error) {
	if len(clips) == 0 {
		return nil, nil
	}
	// Keep 0319's same-statement batched scope validation for stitched
	// covers. A scoped hold may never fall back to a raw reservation.
	rows, err := q.Query(ctx, `SELECT s.clip_id,s.output_id,s.object_key,s.size_bytes,s.etag,s.sha256,NULL::bigint,''::text,''::text,false,s.custody_id,NULL::bigint
 FROM nas_cleanup_ke_v3_stitched_covers($1::bigint[]) s
 WHERE (NOT $2 OR s.etag <> '')
 UNION ALL
 SELECT s.clip_id,s.output_id,s.object_key,s.size_bytes,s.etag,s.sha256,NULL::bigint,''::text,''::text,false,NULL::bigint,NULL::bigint
 FROM nas_cleanup_ke_survivor_covers($1::bigint[]) s
 UNION ALL
 SELECT c.clip,0::bigint,s.object_key,s.size_bytes,s.etag,s.sha256,s.reservation_id,s.bucket,s.endpoint_sha256,r.nas_ke_name_size,NULL::bigint,NULL::bigint
 FROM unnest($1::bigint[]) c(clip) CROSS JOIN LATERAL nas_cleanup_ke_raw_cover(c.clip) s
 JOIN storage_survivor_reservations r ON r.id=s.reservation_id
 WHERE NOT $2 AND ($3='' OR s.local_date::text=$3)
 UNION ALL
 SELECT c.id,0::bigint,c.object_key,c.size_bytes,v.etag,c.sha256,NULL::bigint,''::text,''::text,false,NULL::bigint,v.id
 FROM recording_clips c
 JOIN ke_v3_custody v ON v.object_key=c.object_key AND v.size_bytes=c.size_bytes AND v.etag=lower(btrim(trim(both '"' from c.etag)))
 WHERE NOT $2 AND c.id=ANY($1::bigint[])
   AND NOT EXISTS (SELECT 1 FROM nas_cleanup_ke_source_scope sc WHERE sc.clip_id=c.id)
 ORDER BY 1,3`, clips, proof.StitchedOnly, proof.LocalDate)
	if err != nil {
		return nil, fmt.Errorf("Keep Everything survivor check unavailable: %w", err)
	}
	defer rows.Close()
	out := map[int64][]cleanupDayKEOutput{}
	for rows.Next() {
		var clip int64
		var o cleanupDayKEOutput
		if err := rows.Scan(&clip, &o.OutputID, &o.Key, &o.SizeBytes, &o.ETag, &o.SHA256, &o.RawReservationID, &o.Bucket, &o.EndpointSHA256, &o.RawNameSize, &o.V3StitchedCustodyID, &o.V3RawCustodyID); err != nil {
			return nil, fmt.Errorf("Keep Everything survivor check unavailable: %w", err)
		}
		out[clip] = append(out[clip], o)
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("Keep Everything survivor check unavailable: %w", err)
	}
	// Deduplicate stitched outputs that appear in both V3 custody and live-R2
	// survivor_covers (preferring V3 custody), and drop fallback V3 raw rows
	// whenever a clip already has a stitched or raw-reservation cover.
	for clip, list := range out {
		v3StitchedOutputs := map[int64]bool{}
		hasNonV3Raw := false
		for _, o := range list {
			if o.V3StitchedCustodyID != nil {
				v3StitchedOutputs[o.OutputID] = true
			}
			if o.V3RawCustodyID == nil {
				hasNonV3Raw = true
			}
		}
		filtered := list[:0]
		for _, o := range list {
			if hasNonV3Raw && o.V3RawCustodyID != nil {
				continue
			}
			if o.V3StitchedCustodyID == nil && o.OutputID > 0 && v3StitchedOutputs[o.OutputID] {
				continue
			}
			filtered = append(filtered, o)
		}
		out[clip] = filtered
	}
	return out, nil
}

type keV3CustodyRow struct {
	ID        int64
	SizeBytes int64
	ETag      string
}

func cleanupDayKEV3Custody(ctx context.Context, q cleanupDayQuerier, keys []string) (map[string]keV3CustodyRow, error) {
	if len(keys) == 0 {
		return nil, nil
	}
	rows, err := q.Query(ctx, `SELECT id, object_key, size_bytes, etag FROM ke_v3_custody WHERE object_key = ANY($1::text[])`, keys)
	if err != nil {
		return nil, fmt.Errorf("Keep Everything V3 custody check unavailable: %w", err)
	}
	defer rows.Close()
	out := make(map[string]keV3CustodyRow, len(keys))
	for rows.Next() {
		var key string
		var row keV3CustodyRow
		if err := rows.Scan(&row.ID, &key, &row.SizeBytes, &row.ETag); err != nil {
			return nil, fmt.Errorf("Keep Everything V3 custody check unavailable: %w", err)
		}
		out[key] = row
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("Keep Everything V3 custody check unavailable: %w", err)
	}
	return out, nil
}

func cleanupDayKEV3Matches(o cleanupDayKEOutput, c keV3CustodyRow, stitchedOnly bool) bool {
	if c.SizeBytes != o.SizeBytes {
		return false
	}
	if o.raw() {
		return !stitchedOnly && o.ETag != "" && c.ETag == o.ETag
	}
	if o.V3StitchedCustodyID == nil {
		return false
	}
	if stitchedOnly {
		return o.ETag != "" && c.ETag == o.ETag
	}
	return o.ETag == "" || c.ETag == o.ETag
}

// cleanupDayKEVerdicts is the whole proof: which stitched outputs (or V3 raw
// custody) cover each clip, Durham V3 custody verification first, then one
// bounded live R2 HEAD per remaining distinct key, and one verdict per output
// (or one uncovered verdict per clip no load covers). A failed HEAD is a
// verdict for its own output, never a failure of the check, so one unreachable
// key cannot hide the rest. Each HEAD is the delete-authority read: it never
// follows a redirect, and a 3xx is an error verdict.
func cleanupDayKEVerdicts(ctx context.Context, q cleanupDayQuerier, store *r2.Client, clips []int64, proof cleanupDayKEProof) ([]cleanupDayKEVerdict, error) {
	sources, err := cleanupDayKESources(ctx, q, clips, proof)
	if err != nil {
		return nil, err
	}
	allKeySet := map[string]bool{}
	for _, outputs := range sources {
		for _, o := range outputs {
			allKeySet[o.Key] = true
		}
	}
	allKeys := make([]string, 0, len(allKeySet))
	for k := range allKeySet {
		allKeys = append(allKeys, k)
	}
	v3Custody, err := cleanupDayKEV3Custody(ctx, q, allKeys)
	if err != nil {
		return nil, err
	}

	type head struct {
		status int
		size   int64
		etag   string
		sha256 string
	}
	keys := map[string]bool{}
	for _, outputs := range sources {
		for _, o := range outputs {
			if c, ok := v3Custody[o.Key]; ok && cleanupDayKEV3Matches(o, c, proof.StitchedOnly) {
				continue
			}
			if !o.raw() || (o.RawReservationID != nil && store != nil && o.Bucket == store.Bucket() && o.EndpointSHA256 == store.EndpointSHA256()) {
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
				h := head{status: cleanupDayHeadStatus(err), etag: strings.Trim(answer.ETag, `"`), sha256: answer.SHA256Metadata}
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
	var verdicts []cleanupDayKEVerdict
	for _, clip := range clips {
		outputs, covered := sources[clip]
		if !covered || len(outputs) == 0 {
			verdicts = append(verdicts, cleanupDayKEVerdict{Clip: clip, Verdict: cleanupDayKEUncovered})
			continue
		}
		for _, o := range outputs {
			v := cleanupDayKEVerdict{Clip: clip, Output: o}
			if c, ok := v3Custody[o.Key]; ok && cleanupDayKEV3Matches(o, c, proof.StitchedOnly) {
				cid := c.ID
				v.CustodyID = &cid
				v.Verdict = cleanupDayKEPresent
				verdicts = append(verdicts, v)
				continue
			}
			// No store, an unanswered key (its HEAD timed out) or a transport
			// failure is an error: the clip stays held.
			h, ok := heads[o.Key]
			if !ok || o.raw() && (o.RawReservationID == nil || store == nil || o.Bucket != store.Bucket() || o.EndpointSHA256 != store.EndpointSHA256()) {
				v.Verdict = cleanupDayKEError
				verdicts = append(verdicts, v)
				continue
			}
			v.HeadStatus, v.HeadSize, v.HeadETag = h.status, h.size, h.etag
			v.Verdict = cleanupDayVerdictOf(o.SizeBytes, o.ETag, h.status, h.size, h.etag)
			if o.raw() && v.Verdict == cleanupDayKEPresent {
				if h.etag != o.ETag {
					v.Verdict = cleanupDayKEETag
				} else if h.sha256 != "" && !strings.EqualFold(h.sha256, o.SHA256) {
					v.Verdict = cleanupDayKEError
				}
			}
			verdicts = append(verdicts, v)
		}
	}
	return verdicts, nil
}

// cleanupDayKEHeld is the server's authoritative check for one KE unit: the
// clips it would delete that have no live qualifying survivor, and the receipts
// of the check. One held clip refuses the whole unit. An error holds, never
// releases.
func cleanupDayKEHeld(ctx context.Context, q cleanupDayQuerier, store *r2.Client, clips []int64, proof cleanupDayKEProof) (held []int64, unanswered bool, err error) {
	verdicts, err := cleanupDayKEVerdicts(ctx, q, store, clips, proof)
	if err != nil {
		return nil, false, err
	}
	if err := cleanupDayKEReceipts(ctx, q, verdicts, proof); err != nil {
		return nil, false, err
	}
	// unanswered: R2 did not answer some HEAD and no verdict confirmed a
	// mismatch (missing, resized, other etag, uncovered). A confirmed mismatch
	// always wins: it is a refusal the data decided, never a retry.
	seen := map[int64]bool{}
	confirmed := false
	for _, v := range verdicts {
		unanswered = unanswered || v.Verdict == cleanupDayKEError
		confirmed = confirmed || v.held() && v.Verdict != cleanupDayKEError
		if v.held() && !seen[v.Clip] {
			seen[v.Clip] = true
			held = append(held, v.Clip)
		}
	}
	return held, unanswered && !confirmed, nil
}

// cleanupDayKEReceipts appends one receipt per output (or uncovered clip) of the
// check. A permit is issued only after the receipts of that same check were
// written, so the evidence and the permit commit together.
func cleanupDayKEReceipts(ctx context.Context, q cleanupDayQuerier, verdicts []cleanupDayKEVerdict, proof cleanupDayKEProof) error {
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
	outputs := make([]int64, len(verdicts))
	rawReservations := make([]*int64, len(verdicts))
	custodyIDs := make([]*int64, len(verdicts))
	kinds := make([]string, len(verdicts))
	keys := make([]string, len(verdicts))
	clips := make([]int64, len(verdicts))
	sizes := make([]int64, len(verdicts))
	etags := make([]string, len(verdicts))
	statuses := make([]int32, len(verdicts))
	headSizes := make([]int64, len(verdicts))
	headETags := make([]string, len(verdicts))
	phases := make([]string, len(verdicts))
	outcomes := make([]string, len(verdicts))
	for i, v := range verdicts {
		outputs[i], keys[i], clips[i] = v.Output.OutputID, v.Output.Key, v.Clip
		if v.CustodyID != nil {
			custodyIDs[i] = v.CustodyID
			if v.Output.raw() {
				kinds[i] = "v3_raw"
			} else {
				kinds[i] = "v3_stitched"
			}
		} else {
			rawReservations[i], kinds[i] = v.Output.RawReservationID, "stitched"
			if v.Output.RawReservationID != nil {
				if v.Output.RawNameSize {
					kinds[i] = "raw_name_size"
				} else {
					kinds[i] = "raw"
				}
			}
		}
		sizes[i], etags[i] = v.Output.SizeBytes, v.Output.ETag
		statuses[i], headSizes[i], headETags[i] = int32(v.HeadStatus), v.HeadSize, strings.Trim(v.HeadETag, `"`)
		phases[i], outcomes[i] = proof.Phase, v.Verdict
	}
	if _, err := q.Exec(ctx, `INSERT INTO nas_cleanup_ke_receipts(phase,plan_id,unit_id,output_id,object_key,clip_id,
 expected_size,expected_etag,head_status,head_size,head_etag,verdict,evidence_kind,raw_reservation_id,raw_permit_attempt,custody_id)
 SELECT p,$1,$2,o,k,c,s,e,st,hs,he,v,kind,raw,CASE WHEN kind IN ('raw','raw_name_size') AND p='permit' THEN $15::integer END,cid FROM unnest($3::text[],$4::bigint[],$5::text[],$6::bigint[],$7::bigint[],$8::text[],$9::int[],$10::bigint[],$11::text[],$12::text[],$13::text[],$14::bigint[],$16::bigint[])
  x(p,o,k,c,s,e,st,hs,he,v,kind,raw,cid)`, planID, unitID, phases, outputs, keys, clips, sizes, etags, statuses, headSizes, headETags, outcomes, kinds, rawReservations, proof.Attempt, custodyIDs); err != nil {
		return fmt.Errorf("Keep Everything day receipt failed: %w", err)
	}
	return nil
}

// cleanupDayBest14Block: the day is one of the stream's actual Best-14 ledger
// days, so it stays on the NAS.
const nasCleanupDayBest14Block = "day is one of the stream's Best-14 ledger days"

// nasCleanupDayBest14UnknownBlock: no completed Best-14 ledger load names this
// stream, so its Best-14 days cannot be proven. Unknown keeps the day.
const nasCleanupDayBest14UnknownBlock = "the stream's Best-14 ledger days are not loaded"

// cleanupDayBest14 refuses a day the latest completed Best-14 ledger load names
// for the stream, and refuses every day of a stream that load does not name.
// The ledger is authoritative: the pinned keep-20 window's derived Best-14 is
// about three weeks off for 12 streams.
func cleanupDayBest14(ctx context.Context, q cleanupDayQuerier, stream int64, day string) error {
	var loaded, inside bool
	if err := q.QueryRow(ctx, `SELECT nas_cleanup_best14_loaded($1),nas_cleanup_best14_day($1,$2::date)`,
		stream, day).Scan(&loaded, &inside); err != nil {
		return errors.New("Best-14 ledger unavailable")
	}
	if !loaded {
		return errors.New(nasCleanupDayBest14UnknownBlock)
	}
	if inside {
		return errors.New(nasCleanupDayBest14Block)
	}
	return nil
}

// handleServiceNASCleanupDayKEHeld is the read-only KE pre-filter the preparer
// and the runner plan with: for these clips, which have no live qualifying
// survivor in R2. It applies the same live HEAD proof the server itself uses,
// writes no receipt (it is not delete authority), and never refuses a unit the
// server would release, so neither caller plans work the server will refuse.
func (s *Server) handleServiceNASCleanupDayKEHeld(w http.ResponseWriter, r *http.Request) {
	var req struct {
		Clips        []int64 `json:"clips"`
		StitchedOnly bool    `json:"stitched_only"`
	}
	if util.DecodeJSON(r, &req) != nil || len(req.Clips) < 1 || len(req.Clips) > nasCleanupDayGSSHeldMaxClips {
		util.WriteError(w, 400, "1 to 100000 distinct clips required")
		return
	}
	seen := make(map[int64]bool, len(req.Clips))
	for _, clip := range req.Clips {
		if clip <= 0 || seen[clip] {
			util.WriteError(w, 400, "1 to 100000 distinct clips required")
			return
		}
		seen[clip] = true
	}
	verdicts, err := cleanupDayKEVerdicts(r.Context(), s.pool, s.r2, req.Clips, cleanupDayKEProof{StitchedOnly: req.StitchedOnly})
	if err != nil {
		util.WriteError(w, 500, err.Error())
		return
	}
	heldSet := map[int64]bool{}
	held := []int64{}
	for _, v := range verdicts {
		if v.held() && !heldSet[v.Clip] {
			heldSet[v.Clip] = true
			held = append(held, v.Clip)
		}
	}
	slices.Sort(held)
	released := []int64{}
	for _, clip := range req.Clips {
		if !heldSet[clip] {
			released = append(released, clip)
		}
	}
	util.WriteJSON(w, 200, map[string]any{"held": held, "released": released})
}
