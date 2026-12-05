package api

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"encoding/json"
	"errors"
	"log"
	"net/http"
	"slices"
	"strconv"
	"strings"
	"time"

	"github.com/daydemir/stoarama/backend/internal/r2"
	"github.com/daydemir/stoarama/backend/internal/util"
	"github.com/jackc/pgx/v5"
	"golang.org/x/sync/errgroup"
)

const (
	nasR2FastCopyURLTTL     = 15 * time.Minute
	nasR2FastCopyLeaseTTL   = time.Hour
	nasR2FastCopyBatchMax   = 64
	nasR2FastCopyBatchSize  = 32
	nasR2FastCopyHeadBudget = 500 * time.Millisecond
	nasR2FastCopyMaxWorkers = 32
	// The continuous lane keeps an additional margin for other NAS writes.
	nasR2FastCopyGuardFloor   int64 = 2_000_000_000_000
	nasR2FastCopyGuardReserve int64 = 100_000_000_000
	// A grant or result batch stops taking items once less than this remains
	// of the request's control budget, and commits what it has: commit and
	// response must still fit. Items not taken stay pending or leased for the
	// next lease, which verifies a finished file in place.
	nasR2FastCopyCommitReserve = 300 * time.Millisecond
	// A fast-copy object must finish within one lease even at a slow 0.6 MB/s;
	// a partial transfer restarts from zero, so larger objects would never land.
	// Raw clips are tens of MB; anything larger stays pending and visible.
	nasR2FastCopyMaxFile int64 = 2 << 30
)

type nasR2FastCopyTask struct {
	nasR2CopyTask
	PartialRecovery bool        `json:"partial_recovery,omitempty"`
	URL             string      `json:"url,omitempty"`
	Headers         http.Header `json:"headers,omitempty"`
}

type nasR2FastCopyCandidate struct {
	nasR2FastCopyTask
	data                        json.RawMessage
	versionID                   string
	catalogETag, catalogVersion string
	reason                      NASR2CopyBlockReason
}

// The fast client has one batch worker, and that worker asks for a lease only
// after every future of its previous batch has returned. A new lease therefore
// supersedes all earlier fast leases of the connection: a batch whose lease or
// result response was lost frees its items now, not when its hour-long TTL ends.
// A lease request the client already timed out can still commit after its
// retry, so a superseded token may publish bytes the server never acknowledges.
// That copy is ETag-bound and create-only; the next lease verifies it in place.
var nasR2FastCopyEligible = `q.connection_id=$1 AND q.kind='raw' AND (q.item->>'size_bytes')::bigint <= ` + strconv.FormatInt(nasR2FastCopyMaxFile, 10) + ` AND
 (q.state IN ('pending','leased') OR ($2 AND control.enabled AND q.state IN ('refresh_pending','refresh_leased')))`

// A discarded capability returns its item to the queue; only a fresh lease may grant another GET.
const nasR2FastCopyRelease = `UPDATE nas_r2_copy_items SET state=CASE WHEN work_mode='copy' THEN 'pending' ELSE 'refresh_pending' END,
 lease_token=NULL,lease_expires_at=NULL,updated_at=clock_timestamp() WHERE `

// The digest uses typed reason strings and exact UTC epoch microseconds,
// ordered by id. Unlike a timestamp cutoff it refuses a late-committed
// block with an older timestamp, and any change to an approved old block.
func nasR2FastCopyBlockedDigest(ctx context.Context, q interface {
	QueryRow(context.Context, string, ...any) pgx.Row
}, cid int64) (string, error) {
	var digest string
	err := q.QueryRow(ctx, `SELECT encode(sha256(convert_to(coalesce(string_agg(
 id::text || E'\t' || blocked_reason || E'\t' || ((extract(epoch FROM updated_at)*1000000)::bigint)::text || E'\n',
 '' ORDER BY id),''),'UTF8')),'hex')
 FROM nas_r2_copy_items WHERE connection_id=$1 AND state='blocked'
 AND blocked_reason <> ALL($2::text[])`, cid, []string{string(NASR2CopySourceChanged), string(NASR2CopyVerifyMissing)}).Scan(&digest)
	return digest, err
}

// Check before HEAD work and again in the grant transaction after
// superseding old tokens to close the race.
func nasR2FastCopyMismatchClear(ctx context.Context, q interface {
	QueryRow(context.Context, string, ...any) pgx.Row
}, w http.ResponseWriter, cid int64, baseline string) bool {
	actual, err := nasR2FastCopyBlockedDigest(ctx, q, cid)
	if err != nil {
		util.WriteError(w, 503, "continuous copy mismatch check unavailable")
		return false
	}
	if actual != baseline {
		log.Printf("nas fast copy: connection %d: continuous copy mismatch hold", cid)
		util.WriteError(w, 409, "continuous copy mismatch hold")
		return false
	}
	return true
}

func (s *Server) handleNASR2FastCopyLease(w http.ResponseWriter, r *http.Request, cid int64, verify bool, freeBytes int64) {
	ctx := r.Context()
	guardBaseline := s.cfg.NASR2FastCopyGuardBaseline
	guarded := guardBaseline != ""
	remaining := freeBytes - nasR2FastCopyGuardFloor - nasR2FastCopyGuardReserve
	if guarded && remaining <= 0 {
		log.Printf("nas fast copy: connection %d: continuous copy space hold free_bytes=%d available_after_floor_and_reserve=%d", cid, freeBytes, remaining)
		util.WriteError(w, 409, "continuous copy free-space floor")
		return
	}
	if err := nasR2CopyReady(ctx, s.pool); err != nil {
		nasR2CopyReadyError(w, err)
		return
	}
	if guarded && !nasR2FastCopyMismatchClear(ctx, s.pool, w, cid, guardBaseline) {
		return
	}
	limit := s.cfg.NASR2FastCopyBatchSize
	if limit == 0 {
		limit = nasR2FastCopyBatchSize
	}
	limit = min(max(1, limit), nasR2FastCopyBatchMax)
	// The queue's admission is the live ledger authority, read once here and
	// re-read inside the lease transaction below. The frozen copy policy digest
	// is kept only as the item's recorded identity, never as the window.
	windows, err := Keep20AuthorityWindows(ctx, s.pool)
	if err != nil {
		log.Printf("nas fast copy: copy window authority unavailable: %v", err)
		util.WriteError(w, 503, "copy window authority unavailable")
		return
	}
	version, _ := nasRequestWorkVersion(r, nasConnectionCopy)
	eligible := nasR2FastCopyEligible
	if version != nasServeCheckClientVersion {
		eligible += " AND NOT q.partial_recovery"
	}
	sourceJoin := "LEFT JOIN recording_clips c ON c.id=q.source_id"
	etagSQL := "coalesce(c.etag,'')"
	versionSQL := "''::text"
	rawOrder := ` ORDER BY (q.work_mode=control.last_mode),CASE WHEN q.work_mode='verify_existing' THEN q.updated_at END,q.id LIMIT $3`
	query := `SELECT q.id,q.item,q.policy_sha256,q.work_mode,q.partial_recovery,` + etagSQL + `,` + versionSQL + `
 FROM nas_r2_copy_items q CROSS JOIN r2_keep28_refresh_control control ` + sourceJoin + ` WHERE ` + eligible + rawOrder
	kinds := nasR2DeliveryLeaseKinds(version)
	if len(kinds) > 0 {
		eligible = strings.Replace(eligible, "q.kind='raw'", "(q.kind='raw' OR (q.kind IN ("+nasR2CopyKindList(kinds)+") AND q.work_mode='copy'))", 1)
		sourceJoin = "LEFT JOIN recording_clips c ON q.kind='raw' AND c.id=q.source_id LEFT JOIN recording_joined_artifacts a ON q.kind='joined' AND a.id=q.source_id" +
			" LEFT JOIN delivery_keep_holds h ON q.kind='served' AND h.bucket=q.item->>'bucket' AND h.object_key=q.item->>'object_key'"
		etagSQL = "coalesce(c.etag,a.etag,h.etag,'')"
		versionSQL = "coalesce(a.version_id,'')"
		// Every admitted delivery object precedes raw copies, one kind at a time
		// in nasR2DeliveryLeaseKinds order: the served files the website needs
		// first, then registered collated and legacy joined media. Raw work
		// remains queued and retains its original order. Each delivery branch
		// reads the per-kind partial index (0307) and the outer LIMIT stops
		// before a later branch, including the raw branch's full sort, while
		// earlier work remains: one combined ORDER BY took 2.2 s on 155k pending
		// rows, past the lease's request deadline (Dec 2). Within a kind, fewer
		// attempts lease first: the client waits for its whole batch, so an item
		// that keeps failing would otherwise lead and stall every batch (Dec 2:
		// four served items, two to seven attempts each, held each batch 5-9
		// min). A top-N sort of the kind's rows: 8 ms served, 94 ms for 23k joined.
		cols := `SELECT q.id,q.item,q.policy_sha256,q.work_mode,q.partial_recovery,` + etagSQL + `,` + versionSQL + `
 FROM nas_r2_copy_items q CROSS JOIN r2_keep28_refresh_control control ` + sourceJoin
		query = ""
		for _, kind := range kinds {
			query += `(` + cols + ` WHERE q.connection_id=$1 AND q.kind='` + string(kind) + `' AND q.work_mode='copy' AND q.state IN ('pending','leased')
 AND (q.item->>'size_bytes')::bigint <= ` + strconv.FormatInt(nasR2FastCopyMaxFile, 10) + ` AND (NOT q.partial_recovery OR ` + strconv.FormatBool(version == nasServeCheckClientVersion) + `) ORDER BY q.attempts,q.id LIMIT $3) UNION ALL `
		}
		query += `(` + cols + ` WHERE ` + nasR2FastCopyEligible + rawOrder + `) LIMIT $3`
	}
	rows, err := s.pool.Query(ctx, query, cid, verify, limit)
	if err != nil {
		log.Printf("nas fast copy: copy queue unavailable: %v", err)
		util.WriteError(w, 503, "copy queue unavailable")
		return
	}
	candidates, err := pgx.CollectRows(rows, func(row pgx.CollectableRow) (nasR2FastCopyCandidate, error) {
		var c nasR2FastCopyCandidate
		err := row.Scan(&c.ID, &c.data, &c.PolicySHA256, &c.WorkMode, &c.PartialRecovery, &c.catalogETag, &c.catalogVersion)
		if err == nil {
			err = json.Unmarshal(c.data, &c.Item)
		}
		c.catalogETag = strings.Trim(c.catalogETag, `"`)
		c.ETag = c.catalogETag
		return c, err
	})
	if err != nil {
		log.Printf("nas fast copy: copy queue unavailable: %v", err)
		util.WriteError(w, 503, "copy queue unavailable")
		return
	}

	// HEAD and signing run without database locks. Nothing is returned until
	// the copy admission lock protects source revalidation and lease commit.
	// One wave: every candidate HEADs in parallel within nasR2FastCopyHeadBudget,
	// leaving the rest of the 1.5 s control budget (nasR2CopyControlBudget) for
	// the candidate read and the grant transaction.
	var group errgroup.Group
	group.SetLimit(nasR2FastCopyBatchMax)
	for i := range candidates {
		c := &candidates[i]
		group.Go(func() error {
			if ValidateNASR2CopyItemWithWindows(c.Item, windows) != nil || (c.Item.Kind != NASR2CopyRaw && !slices.Contains(kinds, c.Item.Kind)) || c.Item.Bucket != s.r2.Bucket() {
				c.reason = NASR2CopySourceChanged
				return nil
			}
			if c.ETag == "" && c.Item.Kind != NASR2CopyCollated {
				c.reason = NASR2CopyR2Identity
				return nil
			}
			work, cancel := context.WithTimeout(ctx, nasR2FastCopyHeadBudget)
			defer cancel()
			head, err := s.r2.Head(work, c.Item.ObjectKey)
			if err != nil && !r2.IsNotFound(err) {
				return err
			}
			if err != nil || head.ETag == "" || (c.ETag != "" && strings.Trim(head.ETag, `"`) != c.ETag) ||
				(c.Item.Kind == NASR2CopyJoined && head.VersionID != c.catalogVersion) || head.SizeBytes != c.Item.SizeBytes ||
				(head.SHA256Metadata != "" && !strings.EqualFold(head.SHA256Metadata, c.Item.SHA256)) {
				c.reason = NASR2CopyR2Identity
				return nil
			}
			c.ETag = strings.Trim(head.ETag, `"`)
			c.versionID = head.VersionID
			if c.WorkMode == NASR2OrdinaryCopy {
				cap, err := s.r2.PresignGetExactRequest(work, c.Item.ObjectKey, c.ETag, c.versionID, nasR2FastCopyURLTTL)
				if err != nil {
					return err
				}
				c.URL, c.Headers = cap.URL, cap.Headers
			}
			nonce := make([]byte, 24)
			if _, err := rand.Read(nonce); err != nil {
				return err
			}
			c.Token = hex.EncodeToString(nonce)
			return nil
		})
	}
	capabilityErr := group.Wait()
	tx, err := BeginNASR2CopyTx(ctx, s.pool)
	if err != nil {
		log.Printf("nas fast copy: copy database unavailable: %v", err)
		util.WriteError(w, 503, "copy database unavailable")
		return
	}
	defer tx.Rollback(ctx)
	if _, err = tx.Exec(ctx, `SELECT pg_advisory_xact_lock($1)`, nasR2CopyLock); err != nil {
		util.WriteError(w, 503, "copy admission busy")
		return
	}
	if err = nasR2CopyReady(ctx, tx); err != nil {
		nasR2CopyReadyError(w, err)
		return
	}
	var storedVersion string
	var expires time.Time
	var workers int
	if err = tx.QueryRow(ctx, `SELECT client_version,clock_timestamp()+$2::integer*interval '1 second',r2_fast_copy_workers
 FROM connections WHERE id=$1`, cid, int(nasR2FastCopyLeaseTTL/time.Second)).Scan(&storedVersion, &expires, &workers); err != nil || storedVersion != version || !nasR2FastCopyLine(storedVersion) {
		util.WriteError(w, 409, "copy session changed during admission")
		return
	}
	grantWindows, err := Keep20AuthorityWindows(ctx, tx)
	if err != nil {
		log.Printf("nas fast copy: copy window authority unavailable: %v", err)
		util.WriteError(w, 503, "copy window authority unavailable")
		return
	}
	if _, err = tx.Exec(ctx, nasR2FastCopyRelease+`connection_id=$1 AND kind IN ('raw','served','collated','joined') AND state IN ('leased','refresh_leased')`, cid); err != nil {
		log.Printf("nas fast copy: copy lease supersede failed: %v", err)
		util.WriteError(w, 503, "copy lease supersede failed")
		return
	}
	if guarded {
		// Supersede has locked the old fast lease rows. Any persisted block
		// that won that race is now visible in this READ COMMITTED snapshot.
		if !nasR2FastCopyMismatchClear(ctx, tx, w, cid, guardBaseline) {
			return
		}
		// An exact HEAD mismatch discovered in this request must be persisted
		// before issuing any other new lease. Stable partition retains normal
		// priority among all other candidates.
		slices.SortStableFunc(candidates, func(a, b nasR2FastCopyCandidate) int {
			if (a.reason == NASR2CopyR2Identity) == (b.reason == NASR2CopyR2Identity) {
				return 0
			}
			if a.reason == NASR2CopyR2Identity {
				return -1
			}
			return 1
		})
	}
	tasks := make([]nasR2FastCopyTask, 0, len(candidates))
	spaceHeld := false
	for _, c := range candidates {
		if len(tasks) >= limit || nasR2FastCopyBudgetSpent(ctx) {
			break
		}
		if c.Token == "" && c.reason == "" {
			continue
		}
		var etag, catalogVersion string
		err = tx.QueryRow(ctx, `SELECT `+etagSQL+`,`+versionSQL+`
 FROM nas_r2_copy_items q CROSS JOIN r2_keep28_refresh_control control `+sourceJoin+`
 WHERE `+eligible+` AND q.id=$3 AND q.item=$4::jsonb AND q.policy_sha256=$5 AND q.work_mode=$6 AND q.partial_recovery=$7 FOR UPDATE OF q SKIP LOCKED`,
			cid, verify, c.ID, c.data, c.PolicySHA256, c.WorkMode, c.PartialRecovery).Scan(&etag, &catalogVersion)
		if errors.Is(err, pgx.ErrNoRows) || (err == nil && (strings.Trim(etag, `"`) != c.catalogETag || catalogVersion != c.catalogVersion)) {
			continue
		}
		if err == nil {
			c.Clip, err = LoadNASR2CopySourceInWindows(ctx, tx, c.Item, grantWindows)
			if errors.Is(err, errNASR2CopySourceIdentity) {
				c.reason, err = NASR2CopySourceChanged, nil
			}
		}
		if err == nil && c.reason != "" {
			err = blockNASR2Copy(ctx, tx, c.ID, c.reason)
			if guarded && c.reason == NASR2CopyR2Identity && err == nil {
				if err := tx.Commit(ctx); err != nil {
					util.WriteError(w, 503, "continuous copy mismatch commit failed")
				} else {
					log.Printf("nas fast copy: connection %d: continuous copy R2 identity hold item=%d", cid, c.ID)
					util.WriteError(w, 409, "continuous copy mismatch hold")
				}
				return
			}
		} else if err == nil {
			if guarded && c.Item.SizeBytes > remaining {
				spaceHeld = true
				break
			}
			remaining -= c.Item.SizeBytes
			state := "leased"
			if c.WorkMode == NASR2VerifyExisting {
				state = "refresh_leased"
			}
			_, err = tx.Exec(ctx, `UPDATE nas_r2_copy_items SET state=$2,lease_token=$3,lease_expires_at=$4,etag=$5,version_id=$6,
 range_until=NULL,range_id=NULL,range_length=0,attempts=attempts+1,last_error='',updated_at=clock_timestamp() WHERE id=$1`,
				c.ID, state, c.Token, expires, c.ETag, c.versionID)
			tasks = append(tasks, c.nasR2FastCopyTask)
		}
		if err != nil {
			log.Printf("nas fast copy: copy batch grant failed: %v", err)
			util.WriteError(w, 503, "copy batch grant failed")
			return
		}
	}
	err = nil
	if len(tasks) > 0 {
		_, err = tx.Exec(ctx, `UPDATE r2_keep28_refresh_control SET last_mode=$1 WHERE singleton`, tasks[len(tasks)-1].WorkMode)
	}
	if err != nil || tx.Commit(ctx) != nil {
		log.Printf("nas fast copy: copy batch commit failed: %v", err)
		util.WriteError(w, 503, "copy batch commit failed")
		return
	}
	if len(tasks) == 0 && spaceHeld {
		log.Printf("nas fast copy: connection %d: continuous copy space hold free_bytes=%d available_after_floor_and_reserve=%d", cid, freeBytes, remaining)
		util.WriteError(w, 409, "continuous copy free-space floor")
		return
	}
	if len(tasks) == 0 && capabilityErr != nil {
		log.Printf("nas fast copy lease: connection %d: no task granted of %d candidates: %v", cid, len(candidates), capabilityErr)
		util.WriteError(w, 503, "copy R2 capability unavailable; retryable")
		return
	}
	floor := NASR2CopyFloor
	if guarded {
		floor = nasR2FastCopyGuardFloor
	}
	util.WriteJSON(w, 200, map[string]any{"tasks": tasks, "lease_expires_at": expires, "floor_bytes": floor, "workers": workers})
}

type nasR2FastCopyResult struct {
	ID              int64               `json:"id"`
	Token           string              `json:"token"`
	Completion      NASR2CopyCompletion `json:"completion,omitempty"`
	DownloadedBytes int64               `json:"downloaded_bytes,omitempty"`
	CommittedBytes  int64               `json:"committed_bytes,omitempty"`
	DeliveryReceipt *nasR2StitchReceipt `json:"delivery_receipt,omitempty"`
}

func (s *Server) handleNASR2FastCopyResults(w http.ResponseWriter, r *http.Request) {
	if _, ok := s.nasR2CopyConnection(w, r, nasConnectionCopy); !ok {
		return
	}
	version, _ := nasRequestWorkVersion(r, nasConnectionCopy)
	if !nasR2FastCopyLine(version) {
		util.WriteError(w, 409, "fast copy release required")
		return
	}
	var req struct {
		FreeBytes int64                 `json:"free_bytes"`
		Results   []nasR2FastCopyResult `json:"results"`
	}
	if util.DecodeJSON(r, &req) != nil || len(req.Results) == 0 || len(req.Results) > nasR2FastCopyBatchMax {
		util.WriteError(w, 400, "invalid copy result batch")
		return
	}
	seen := make(map[int64]bool, len(req.Results))
	for _, result := range req.Results {
		if (result.DeliveryReceipt != nil && (!nasDeliveryCopyVersion(version) || result.Completion == "")) || result.ID <= 0 || len(result.Token) != 48 || seen[result.ID] || result.DownloadedBytes < 0 ||
			(result.Completion == NASR2CopyDownloaded && (result.DownloadedBytes <= 0 || result.DownloadedBytes != result.CommittedBytes)) ||
			(result.Completion != NASR2CopyDownloaded && (result.CommittedBytes != 0 || result.DownloadedBytes != 0)) ||
			(result.Completion != "" && result.Completion != NASR2CopyDownloaded && result.Completion != NASR2CopyVerifiedInPlace) {
			util.WriteError(w, 400, "invalid copy result")
			return
		}
		if result.Completion != "" && req.FreeBytes < NASR2CopyFloor+NASR2CopyRangeBytes {
			util.WriteError(w, 409, "copy free-space floor")
			return
		}
		seen[result.ID] = true
	}

	ctx := r.Context()
	tx, err := BeginNASR2CopyTx(ctx, s.pool)
	if err != nil {
		log.Printf("nas fast copy: copy database unavailable: %v", err)
		util.WriteError(w, 503, "copy database unavailable")
		return
	}
	defer tx.Rollback(ctx)
	if _, err = tx.Exec(ctx, `SELECT pg_advisory_xact_lock_shared($1)`, nasR2CopyLock); err != nil || boundNASR2CopyRowLocks(ctx, tx) != nil {
		util.WriteError(w, 503, "copy result busy; retryable")
		return
	}
	if err = nasR2CopyReady(ctx, tx); err != nil {
		nasR2CopyReadyError(w, err)
		return
	}
	if nasDeliveryCopyVersion(version) {
		var installed string
		if err := tx.QueryRow(ctx, `SELECT client_version FROM connections WHERE id=13`).Scan(&installed); err != nil || installed != version {
			util.WriteError(w, 409, "copy session changed during completion")
			return
		}
	}
	policy, _, err := Keep28Policy()
	if err != nil {
		util.WriteError(w, 503, "copy policy unavailable")
		return
	}
	resultWindows, err := Keep20AuthorityWindows(ctx, tx)
	if err != nil {
		util.WriteError(w, 503, "copy window authority unavailable")
		return
	}
	verified := make([]int64, 0, len(req.Results))
	for _, result := range req.Results {
		if nasR2FastCopyBudgetSpent(ctx) {
			break
		}
		var task nasR2CopyTask
		var data json.RawMessage
		err = tx.QueryRow(ctx, `SELECT id,item,work_mode FROM nas_r2_copy_items
 WHERE id=$1 AND connection_id=13 AND (kind='raw' OR (kind=ANY($4) AND work_mode='copy')) AND state IN ('leased','refresh_leased')
 AND lease_token=$2 AND lease_expires_at>clock_timestamp() AND policy_sha256=$3 FOR UPDATE`,
			result.ID, result.Token, policy, nasR2CopyKindNames(nasR2DeliveryLeaseKinds(version))).Scan(&task.ID, &data, &task.WorkMode)
		if errors.Is(err, pgx.ErrNoRows) {
			continue
		}
		if err == nil {
			err = json.Unmarshal(data, &task.Item)
		}
		exact := false
		if err == nil && (result.Completion == NASR2CopyVerifiedInPlace ||
			(result.Completion == NASR2CopyDownloaded && task.WorkMode == NASR2OrdinaryCopy && result.CommittedBytes == task.Item.SizeBytes)) {
			if _, err = LoadNASR2CopySourceInWindows(ctx, tx, task.Item, resultWindows); err == nil {
				if nasR2DeliveryCopyKind(task.Item.Kind) {
					exact = validNASR2DeliveryReceipt(task.Item, result.DeliveryReceipt)
				} else if result.DeliveryReceipt == nil {
					exact, err = nasR2CopyExactInventory(ctx, tx, task.Item)
				}
			} else if errors.Is(err, errNASR2CopySourceIdentity) {
				err = nil
			}
		}
		if err == nil && exact {
			if nasR2DeliveryCopyKind(task.Item.Kind) {
				err = finishNASR2DeliveryCopy(ctx, tx, task, result)
			} else {
				err = finishNASR2RawCopy(ctx, tx, task, nasR2CopyControl{
					Completion: result.Completion, DownloadedBytes: result.DownloadedBytes, CommittedBytes: result.CommittedBytes,
				}, true)
			}
			verified = append(verified, task.ID)
		} else if err == nil {
			// A stale owner cannot return its replacement: the token matched above.
			_, err = tx.Exec(ctx, nasR2FastCopyRelease+`id=$1`, task.ID)
		}
		if err != nil {
			util.WriteError(w, 503, "copy result failed; retryable")
			return
		}
	}
	if tx.Commit(ctx) != nil {
		util.WriteError(w, 503, "copy result commit failed")
		return
	}
	util.WriteJSON(w, 200, map[string]any{"verified": verified})
}

// handleAdminConnectionR2FastCopy reads (GET) or sets (POST) one NAS
// connection's fast-copy stream count; the client applies it to its next batch.
func (s *Server) handleAdminConnectionR2FastCopy(w http.ResponseWriter, r *http.Request) {
	connectionID, ok := parseInt64Path(w, r, "id")
	if !ok {
		return
	}
	var out struct {
		ConnectionID int64 `json:"connection_id"`
		Workers      int   `json:"workers"`
	}
	out.ConnectionID = connectionID
	query := `SELECT r2_fast_copy_workers FROM connections WHERE id=$1 AND kind='nas_pull'`
	args := []any{connectionID}
	if r.Method == http.MethodPost {
		var req struct {
			Workers int `json:"workers"`
		}
		if err := util.DecodeJSON(r, &req); err != nil {
			util.WriteError(w, http.StatusBadRequest, err.Error())
			return
		}
		if req.Workers < 1 || req.Workers > nasR2FastCopyMaxWorkers {
			util.WriteError(w, http.StatusBadRequest, "workers must be between 1 and 32")
			return
		}
		query = `UPDATE connections SET r2_fast_copy_workers=$2 WHERE id=$1 AND kind='nas_pull' RETURNING r2_fast_copy_workers`
		args = append(args, req.Workers)
	}
	err := s.pool.QueryRow(r.Context(), query, args...).Scan(&out.Workers)
	if errors.Is(err, pgx.ErrNoRows) {
		util.WriteError(w, http.StatusNotFound, "NAS connection not found")
		return
	}
	if err != nil {
		util.WriteError(w, http.StatusInternalServerError, "fast copy workers")
		return
	}
	util.WriteJSON(w, http.StatusOK, out)
}

// nasR2FastCopyBudgetSpent reports that the request's control budget no longer
// leaves room for another item plus commit and response.
func nasR2FastCopyBudgetSpent(ctx context.Context) bool {
	deadline, ok := ctx.Deadline()
	return ok && time.Until(deadline) < nasR2FastCopyCommitReserve
}
