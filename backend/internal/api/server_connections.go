package api

import (
	"encoding/json"
	"errors"
	"fmt"
	"log"
	"net/http"
	"regexp"
	"strings"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"

	"github.com/daydemir/stoarama/backend/internal/config"
	"github.com/daydemir/stoarama/backend/internal/nasdelivery"
	"github.com/daydemir/stoarama/backend/internal/util"
)

// Pull endpoints that carry numeric path params. r.URL.Path is reliable in
// middleware (chi's RoutePattern is not, for nested-group middleware), so the
// allowlist matches on the raw path with precompiled, anchored regexps for the
// param routes and literal+method checks for the rest. Default is DENY: any account
// route not in this allowlist is 403d for a pull-scoped key automatically.
var (
	pullDownloadPathRe         = regexp.MustCompile(`^/api/v1/account/recordings/\d+/clips/\d+/download$`)
	pullReleasePathRe          = regexp.MustCompile(`^/api/v1/account/recordings/\d+/clips/\d+/release$`)
	pullJoinedDownloadPathRe   = regexp.MustCompile(`^/api/v1/account/joined/\d+/download$`)
	pullUploadProbeResultRe    = regexp.MustCompile(`^/api/v1/account/connections/upload-probe/\d+/result$`)
	pullR2CopyTaskRe           = regexp.MustCompile(`^/api/v1/account/connections/r2-copy/\d+/(checkpoint|range|result|block)$`)
	pullRestoreResultRe        = regexp.MustCompile(`^/api/v1/account/connections/nas-restore/\d+/result$`)
	pullDayInventoryResultRe   = regexp.MustCompile(`^/api/v1/account/connections/day-inventory/\d+/result$`)
	pullCleanupResultRe        = regexp.MustCompile(`^/api/v1/account/connections/cleanup/\d+/(observe|result|reconcile)$`)
	pullSelectedVerifyResultRe = regexp.MustCompile(`^/api/v1/account/connections/selected-verify/\d+/result$`)
	pullCollatedDownloadPathRe = regexp.MustCompile(`^/api/v1/account/collated/\d+/download$`)
	pullBenchmarkResultRe      = regexp.MustCompile(`^/api/v1/account/connections/benchmark/\d+/result$`)
	pullStitchTaskRe           = regexp.MustCompile(`^/api/v1/account/connections/stitch/\d+/(checkpoint|result|ready)$`)
)

// pullPathAllowed reports whether a pull-scoped key may call (method, path). It is
// the single source of truth for pull confinement and is exercised directly by the
// table tests. The allowed shapes are the raw pull/inventory/certification paths
// plus the independent joined feed/download/ack paths:
//   - GET  /api/v1/account/clips                                        (cursor list)
//   - POST /api/v1/account/connections/heartbeat                       (heartbeat)
//   - GET  /api/v1/account/recordings/{id}/clips/{clipId}/download      (presign)
//   - POST /api/v1/account/recordings/{id}/clips/{clipId}/release       (release one clip)
//
// The pull key can report its inventory and RELEASE a raw clip (detach it from the org, keeping the R2 object)
// but can NOT hard-delete: the old DELETE .../clips/{clipId} allowance is removed,
// so a leaked NAS key can never destroy recorded content.
func pullPathAllowed(method, path string) bool {
	switch {
	case method == http.MethodGet && path == "/api/v1/account/clips":
		return true
	case method == http.MethodPost && (path == "/api/v1/account/connections/heartbeat" || path == "/api/v1/account/connections/client-logs"):
		return true
	case method == http.MethodPost && (path == "/api/v1/account/connections/inventory" || path == "/api/v1/account/connections/listing"):
		return true
	case method == http.MethodGet && (path == "/api/v1/account/connections/delivery-serve" || path == "/api/v1/account/connections/delivery-serve/map"):
		return true
	case method == http.MethodPost && path == "/api/v1/account/connections/delivery-serve/check":
		return true
	case method == http.MethodPost && path == "/api/v1/account/connections/stitch-certifications/claim":
		return true
	case method == http.MethodPost && path == "/api/v1/account/connections/stitch-certifications/complete":
		return true
	case method == http.MethodPost && path == "/api/v1/account/clips/release":
		return true
	case method == http.MethodPost && path == "/api/v1/account/connections/space-audit":
		return true
	case method == http.MethodPost && path == "/api/v1/account/connections/upload-probe":
		return true
	case method == http.MethodPost && pullUploadProbeResultRe.MatchString(path):
		return true
	case method == http.MethodPost && (path == "/api/v1/account/connections/r2-copy/lease" || path == "/api/v1/account/connections/r2-copy/result-batch" || pullR2CopyTaskRe.MatchString(path)):
		return true
	case method == http.MethodPost && path == "/api/v1/account/connections/redownload":
		return true
	case method == http.MethodPost && path == "/api/v1/account/connections/nas-restore/lease":
		return true
	case method == http.MethodPost && pullRestoreResultRe.MatchString(path):
		return true
	// Read-only stream-day inventories; the handlers admit only the reviewed inventory release.
	case method == http.MethodPost && (path == "/api/v1/account/connections/day-inventory/lease" || pullDayInventoryResultRe.MatchString(path)):
		return true
	case method == http.MethodPost && (path == "/api/v1/account/connections/cleanup/lease" || pullCleanupResultRe.MatchString(path)):
		return true
	// The batch forms carry the same per-item observations/results the pull key
	// may already post one at a time; the NAS client uses them by default.
	case method == http.MethodPost && (path == "/api/v1/account/connections/cleanup/observe-batch" || path == "/api/v1/account/connections/cleanup/result-batch"):
		return true
	// One permit and one receipt per NAS stream-day directory (bulk NAS-only release).
	case method == http.MethodPost && (path == "/api/v1/account/connections/cleanup/day-permit" || path == "/api/v1/account/connections/cleanup/day-receipt"):
		return true
	// Admit only the NAS stitch protocol; handlers retain connection, scope,
	// lease, source-freeze and independent deletion authorization checks.
	case nasStitchKeyPathAllowed(method, path):
		return true
	case method == http.MethodGet && (path == "/api/v1/account/connections/stitch/proof" || path == "/api/v1/account/connections/stitch/corpus" || path == "/api/v1/account/connections/stitch/tools/ffmpeg" || path == "/api/v1/account/connections/stitch/tools/ffprobe"):
		return true
	case method == http.MethodGet && path == "/api/v1/account/connections/stitch/evidence/admission":
		return true
	case method == http.MethodPost && path == "/api/v1/account/connections/selected-verify/lease":
		return true
	case method == http.MethodPost && pullSelectedVerifyResultRe.MatchString(path):
		return true
	case (method == http.MethodGet || method == http.MethodPost) && path == deliveryNASHandoffCheckPath:
		return true
	case method == http.MethodGet && path == "/api/v1/account/collated":
		return true
	case method == http.MethodPost && (path == "/api/v1/account/collated/ack" || path == "/api/v1/account/collated/error"):
		return true
	case method == http.MethodGet && pullCollatedDownloadPathRe.MatchString(path):
		return true
	case method == http.MethodPost && path == "/api/v1/account/connections/benchmark/claim":
		return true
	case method == http.MethodPost && pullBenchmarkResultRe.MatchString(path):
		return true
	case method == http.MethodGet && path == "/api/v1/account/joined":
		return true
	case method == http.MethodPost && path == "/api/v1/account/joined/ack":
		return true
	case method == http.MethodGet && pullJoinedDownloadPathRe.MatchString(path):
		return true
	case method == http.MethodGet && pullDownloadPathRe.MatchString(path):
		return true
	case method == http.MethodPost && pullReleasePathRe.MatchString(path):
		return true
	default:
		return false
	}
}

// confineAccountScope is registered immediately after requireAccountAuth on the
// account group, so the principal is already in context. A session or full/read
// key passes through untouched; a pull-scoped key is allowed ONLY on the pull
// endpoints and 403d everywhere else. Default-DENY means a newly added account
// route is automatically out of reach for a leaked NAS key.
func (s *Server) confineAccountScope(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		principal, ok := accountPrincipalFromContext(r.Context())
		if !ok {
			util.WriteError(w, http.StatusUnauthorized, "unauthorized")
			return
		}
		if !isPullScopedPrincipal(principal) {
			next.ServeHTTP(w, r)
			return
		}
		if !pullPathAllowed(r.Method, r.URL.Path) {
			util.WriteError(w, http.StatusForbidden, "this key is limited to the NAS pull")
			return
		}
		next.ServeHTTP(w, r)
	})
}

func clampPollIntervalSec(v int) int {
	if v == 0 {
		return 60
	}
	if v < 10 {
		return 10
	}
	if v > 3600 {
		return 3600
	}
	return v
}

const nasPythonImage = "python:3.13-slim-bookworm@sha256:9d7f287598e1a5a978c015ee176d8216435aaf335ed69ac3c38dd1bbb10e8d64"
const nasBootstrapURL = "https://stoarama.com/nas/download/stoarama-bootstrap-v1.py"
const nasBootstrapSHA256 = "1b160e541e22c563712343163d2bd072ccf39b1d39da793d5e4b5f74dd839d73"

type connectionHealth string

const (
	connectionHealthNever   connectionHealth = "never"
	connectionHealthHealthy connectionHealth = "healthy"
	connectionHealthStale   connectionHealth = "stale"
)

type connectionListItem struct {
	ID                     int64            `json:"id"`
	Label                  string           `json:"label"`
	LastSeenAt             *time.Time       `json:"last_seen_at"`
	ClipsPulled            int64            `json:"clips_pulled"`
	BytesPulled            int64            `json:"bytes_pulled"`
	LastCursorID           int64            `json:"last_cursor_id"`
	PollIntervalSec        int              `json:"poll_interval_sec"`
	Health                 connectionHealth `json:"health"`
	CreatedAt              time.Time        `json:"created_at"`
	ClientVersion          string           `json:"client_version"`
	ClientStartedAt        *time.Time       `json:"client_started_at"`
	ClientBootID           string           `json:"client_boot_id"`
	ClientPhase            string           `json:"client_phase"`
	ClientPreviousExit     string           `json:"client_previous_exit"`
	ClientLastSuccessAt    *time.Time       `json:"client_last_success_at"`
	ClientLastError        string           `json:"client_last_error"`
	ClientLastErrorAt      *time.Time       `json:"client_last_error_at"`
	LastOutageClass        string           `json:"last_outage_class"`
	LastOutageStartedAt    *time.Time       `json:"last_outage_started_at"`
	LastOutageRecoveredAt  *time.Time       `json:"last_outage_recovered_at"`
	LastOutageFailureCount int              `json:"last_outage_failure_count"`
	NASBatchCompletedAt    *time.Time       `json:"nas_batch_completed_at"`
	NASBatchClips          int              `json:"nas_batch_clips"`
	NASBatchBytes          int64            `json:"nas_batch_bytes"`
	NASBatchDurationMS     int64            `json:"nas_batch_duration_ms"`
	NASDownloadWorkers     int              `json:"nas_download_workers"`
	NASBatchRetries        int              `json:"nas_batch_retries"`
	NASBatchFailures       int              `json:"nas_batch_failures"`
	InventoryMode          string           `json:"inventory_mode"`
	InventoryGeneration    string           `json:"inventory_generation"`
	InventoryScanStartedAt *time.Time       `json:"inventory_scan_started_at"`
	InventoryScanComplete  *time.Time       `json:"inventory_scan_completed_at"`
	InventoryPassStartedAt *time.Time       `json:"inventory_scan_pass_started_at"`
	InventoryRowsVisited   int64            `json:"inventory_scan_rows_visited"`
	InventoryRowsSkipped   int64            `json:"inventory_scan_rows_skipped"`
	InventorySkipReasons   map[string]int64 `json:"inventory_scan_skip_reasons"`
	InventoryReportedAt    *time.Time       `json:"inventory_reported_at"`
	InventoryClips         int64            `json:"inventory_clips"`
	InventoryBytes         int64            `json:"inventory_bytes"`
	InventoryMismatches    int64            `json:"inventory_mismatches"`
	InventoryUnmatched     int64            `json:"inventory_unmatched"`
	InventoryDigest        string           `json:"inventory_digest"`
	NASStorageTotalBytes   *int64           `json:"nas_storage_total_bytes"`
	NASStorageFreeBytes    *int64           `json:"nas_storage_free_bytes"`
	NASStorageReportedAt   *time.Time       `json:"nas_storage_reported_at"`
	NASCapacityBlocked     bool             `json:"nas_capacity_blocked"`
	PendingClips           int64            `json:"pending_clips"`
	PendingBytes           int64            `json:"pending_bytes"`
	OldestPendingAt        *time.Time       `json:"oldest_pending_at"`
}

const connectionPendingLateralSQL = `
	LEFT JOIN LATERAL (
		SELECT COUNT(*) AS clips, COALESCE(SUM(c.size_bytes), 0) AS bytes, MIN(c.created_at) AS oldest_at
		FROM (
			-- Preserve the selective clip-id range scan before joining the account's recordings.
			SELECT candidate.recording_id,candidate.size_bytes,candidate.created_at
			FROM recording_clips candidate
			WHERE candidate.purged_at IS NULL AND candidate.released_at IS NULL
			  AND candidate.size_bytes > 0
			  AND candidate.created_at < now() - ` + accountClipsCommitWatermark + `
			  AND candidate.id > conn.last_cursor_id
			  AND ` + nasdelivery.NotHeldCandidate + `
			OFFSET 0
		) c
		JOIN recordings rec ON rec.id = c.recording_id
		WHERE conn.kind='nas_pull' AND rec.account_id=conn.account_id AND rec.delivery='nas_pull'
	) pending ON true
`

// nasLaunchCommand verifies and runs the immutable recovery bootstrap. The
// durable client owns all subsequent checksum-verified updates.
const nasLaunchCommand = `import hashlib,os,sys,urllib.request
p='/state/stoarama-bootstrap-v1.py'
expected='` + nasBootstrapSHA256 + `'
os.makedirs('/state',exist_ok=True)
try:
    source=urllib.request.urlopen('` + nasBootstrapURL + `',timeout=30).read()
    if hashlib.sha256(source).hexdigest()!=expected: raise RuntimeError('NAS bootstrap checksum mismatch')
    temporary=p+'.new'
    with open(temporary,'wb') as output:
        output.write(source); output.flush(); os.fsync(output.fileno())
    os.replace(temporary,p)
except Exception as exc:
    print('NAS bootstrap download failed; using verified cache: %s'%exc,file=sys.stderr,flush=True)
    with open(p,'rb') as cached: source=cached.read()
if hashlib.sha256(source).hexdigest()!=expected: raise RuntimeError('cached NAS bootstrap checksum mismatch')
exec(compile(source,'stoarama-bootstrap-v1.py','exec'))`

func connectionComposeSnippet(apiBase, token string, connectionID int64, pollIntervalSec int) string {
	return fmt.Sprintf(`services:
  stoarama-pull:
    image: %s
    restart: always
    environment:
      STOARAMA_API_BASE: "%s"
      STOARAMA_API_KEY: "%s"
      STOARAMA_CONNECTION_ID: "%d"
      STOARAMA_OUTPUT_DIR: "/clips"
      STOARAMA_STATE_DIR: "/state"
      STOARAMA_POLL_INTERVAL_SEC: "%d"
      STOARAMA_DOWNLOAD_WORKERS: "12"
      STOARAMA_INVENTORY_HASH_MBPS: "20"
      STOARAMA_MIN_FREE_BYTES: "1250000000000"
      STOARAMA_UPDATE_MANIFEST_URL: "https://stoarama.com/nas/download/latest.json"
      STOARAMA_DRY_RUN: "0"
      PYTHONUNBUFFERED: "1"
    command: ["python3", "-c", %q]
    volumes:
      - /volume1/stoarama-clips:/clips
      - /volume1/stoarama-state:/state
`, nasPythonImage, apiBase, token, connectionID, pollIntervalSec, nasLaunchCommand)
}

// connectionPublicAPIBase is the public /api/v1 base the NAS pull client targets:
// the user-facing host stoarama.com. Used only for the copyable compose snippet.
const connectionPublicAPIBase = "https://stoarama.com/api/v1"

type connectionCreateRequest struct {
	Label           string `json:"label"`
	PollIntervalSec int    `json:"poll_interval_sec"`
}

// handleAccountConnectionsCreate mints a stoarama.pull-scoped key and inserts a
// connection row referencing it, in ONE tx, then returns the sir_ token ONCE plus a
// ready-to-paste docker-compose snippet. Member-visible (session group), no owner
// gate. The minted key can do nothing but the pull loop (confineAccountScope).
func (s *Server) handleAccountConnectionsCreate(w http.ResponseWriter, r *http.Request) {
	principal, ok := accountPrincipalFromContext(r.Context())
	if !ok {
		util.WriteError(w, http.StatusUnauthorized, "unauthorized")
		return
	}
	var req connectionCreateRequest
	if err := util.DecodeJSON(r, &req); err != nil {
		util.WriteError(w, http.StatusBadRequest, err.Error())
		return
	}
	label := strings.TrimSpace(req.Label)
	if label == "" {
		label = "NAS"
	}
	pollInterval := clampPollIntervalSec(req.PollIntervalSec)

	tx, err := s.pool.Begin(r.Context())
	if err != nil {
		util.WriteError(w, http.StatusInternalServerError, fmt.Sprintf("begin connection tx: %v", err))
		return
	}
	defer func() { _ = tx.Rollback(r.Context()) }()
	var exists bool
	if err := tx.QueryRow(r.Context(), `SELECT EXISTS(SELECT 1 FROM connections WHERE account_id=$1 AND kind='nas_pull')`, principal.AccountID).Scan(&exists); err != nil {
		util.WriteError(w, http.StatusInternalServerError, fmt.Sprintf("check connection: %v", err))
		return
	}
	if exists {
		util.WriteError(w, http.StatusConflict, "this account already has a NAS connection")
		return
	}

	keyID, prefix, token, err := mintAccountAPIKey(r.Context(), tx, principal.AccountID, label, accountScopePull, nil)
	if err != nil {
		util.WriteError(w, http.StatusInternalServerError, fmt.Sprintf("mint pull key: %v", err))
		return
	}
	var connID int64
	if err := tx.QueryRow(r.Context(), `
		INSERT INTO connections (account_id, kind, label, api_key_id, poll_interval_sec, created_by)
		VALUES ($1, 'nas_pull', $2, $3, $4, $5)
		RETURNING id
	`, principal.AccountID, label, keyID, pollInterval, principal.AccountID).Scan(&connID); err != nil {
		var pgErr *pgconn.PgError
		if errors.As(err, &pgErr) && pgErr.Code == "23505" {
			util.WriteError(w, http.StatusConflict, "this account already has a NAS connection")
			return
		}
		util.WriteError(w, http.StatusInternalServerError, fmt.Sprintf("create connection: %v", err))
		return
	}
	if err := s.insertAccountAuthEventTx(r.Context(), tx, principal.AccountID, &keyID, "connection_created", "account", accountActorLabel(principal, ""), map[string]any{
		"connection_id": connID,
		"label":         label,
		"key_prefix":    prefix,
	}); err != nil {
		util.WriteError(w, http.StatusInternalServerError, fmt.Sprintf("audit connection: %v", err))
		return
	}
	if err := tx.Commit(r.Context()); err != nil {
		util.WriteError(w, http.StatusInternalServerError, fmt.Sprintf("commit connection: %v", err))
		return
	}

	util.WriteJSON(w, http.StatusCreated, map[string]any{
		"id":                connID,
		"label":             label,
		"poll_interval_sec": pollInterval,
		"token":             token,
		"compose_snippet":   connectionComposeSnippet(connectionPublicAPIBase, token, connID, pollInterval),
	})
}

// handleAccountConnectionsList returns the account's connections with a derived
// health: 'never' until the first heartbeat, then 'healthy' if last_seen_at is
// within 3x the poll interval else 'stale'. Never returns the token.
func (s *Server) handleAccountConnectionsList(w http.ResponseWriter, r *http.Request) {
	principal, ok := accountPrincipalFromContext(r.Context())
	if !ok {
		util.WriteError(w, http.StatusUnauthorized, "unauthorized")
		return
	}
	rows, err := s.pool.Query(r.Context(), `
		SELECT conn.id, conn.label, conn.last_seen_at, conn.clips_pulled, conn.bytes_pulled, conn.last_cursor_id,
		       poll_interval_sec, client_version, client_started_at, client_boot_id,
		       client_phase, client_previous_exit, client_last_success_at,
		       client_last_error, client_last_error_at, last_outage_class,
		       last_outage_started_at, last_outage_recovered_at,
		       last_outage_failure_count, nas_batch_completed_at, nas_batch_clips,
		       nas_batch_bytes, nas_batch_duration_ms, nas_download_workers,
		       nas_batch_retries, nas_batch_failures, inventory_mode,
		       inventory_generation, inventory_scan_started_at, inventory_scan_completed_at,
		       inventory_scan_pass_started_at, inventory_scan_rows_visited, inventory_scan_rows_skipped, inventory_scan_skip_reasons,
		       inventory_reported_at, inventory_clips, inventory_bytes,
		       inventory_mismatches, inventory_unmatched, inventory_digest,
		       nas_storage_total_bytes, nas_storage_free_bytes, nas_storage_reported_at, nas_capacity_blocked, conn.created_at,
		       pending.clips, pending.bytes, pending.oldest_at
		FROM connections conn
		`+connectionPendingLateralSQL+`
		WHERE conn.account_id=$1
		ORDER BY conn.created_at DESC, conn.id DESC
	`, principal.AccountID)
	if err != nil {
		util.WriteError(w, http.StatusInternalServerError, fmt.Sprintf("list connections: %v", err))
		return
	}
	defer rows.Close()
	now := time.Now().UTC()
	items := make([]connectionListItem, 0, 8)
	for rows.Next() {
		var (
			id               int64
			label            string
			lastSeenAt       *time.Time
			clipsPulled      int64
			bytesPulled      int64
			lastCursorID     int64
			pollIntervalSec  int
			clientVersion    string
			clientStartedAt  *time.Time
			clientBootID     string
			clientPhase      string
			previousExit     string
			lastSuccessAt    *time.Time
			lastError        string
			lastErrorAt      *time.Time
			outageClass      string
			outageStartedAt  *time.Time
			outageRecovered  *time.Time
			outageFailures   int
			batchCompleted   *time.Time
			batchClips       int
			batchBytes       int64
			batchDurationMS  int64
			downloadWorkers  int
			batchRetries     int
			batchFailures    int
			inventoryMode    string
			inventoryGen     string
			inventoryStart   *time.Time
			inventoryDone    *time.Time
			inventoryPass    *time.Time
			inventoryVisited int64
			inventorySkipped int64
			inventoryReasons []byte
			inventoryReport  *time.Time
			inventoryClips   int64
			inventoryBytes   int64
			inventoryBad     int64
			inventoryOther   int64
			inventoryDigest  string
			nasStorageTotal  *int64
			nasStorageFree   *int64
			nasStorageAt     *time.Time
			nasCapacityBlock bool
			createdAt        time.Time
			pendingClips     int64
			pendingBytes     int64
			oldestPendingAt  *time.Time
		)
		if err := rows.Scan(&id, &label, &lastSeenAt, &clipsPulled, &bytesPulled, &lastCursorID,
			&pollIntervalSec, &clientVersion, &clientStartedAt, &clientBootID, &clientPhase,
			&previousExit, &lastSuccessAt, &lastError, &lastErrorAt, &outageClass,
			&outageStartedAt, &outageRecovered, &outageFailures, &batchCompleted,
			&batchClips, &batchBytes, &batchDurationMS, &downloadWorkers,
			&batchRetries, &batchFailures, &inventoryMode, &inventoryGen,
			&inventoryStart, &inventoryDone, &inventoryPass, &inventoryVisited, &inventorySkipped, &inventoryReasons, &inventoryReport, &inventoryClips,
			&inventoryBytes, &inventoryBad, &inventoryOther, &inventoryDigest,
			&nasStorageTotal, &nasStorageFree, &nasStorageAt, &nasCapacityBlock, &createdAt,
			&pendingClips, &pendingBytes, &oldestPendingAt); err != nil {
			util.WriteError(w, http.StatusInternalServerError, fmt.Sprintf("scan connection: %v", err))
			return
		}
		health := connectionHealthNever
		lastSeenUTC := lastSeenAt
		if lastSeenAt != nil {
			value := lastSeenAt.UTC()
			lastSeenUTC = &value
			staleAfter := time.Duration(pollIntervalSec) * 3 * time.Second
			if now.Sub(*lastSeenAt) <= staleAfter {
				health = connectionHealthHealthy
			} else {
				health = connectionHealthStale
			}
		}
		parsedReasons := map[string]int64{}
		if len(inventoryReasons) > 0 {
			_ = json.Unmarshal(inventoryReasons, &parsedReasons)
		}
		items = append(items, connectionListItem{
			ID:                     id,
			Label:                  label,
			LastSeenAt:             lastSeenUTC,
			ClipsPulled:            clipsPulled,
			BytesPulled:            bytesPulled,
			LastCursorID:           lastCursorID,
			PollIntervalSec:        pollIntervalSec,
			Health:                 health,
			CreatedAt:              createdAt.UTC(),
			ClientVersion:          clientVersion,
			ClientStartedAt:        clientStartedAt,
			ClientBootID:           clientBootID,
			ClientPhase:            clientPhase,
			ClientPreviousExit:     previousExit,
			ClientLastSuccessAt:    lastSuccessAt,
			ClientLastError:        lastError,
			ClientLastErrorAt:      lastErrorAt,
			LastOutageClass:        outageClass,
			LastOutageStartedAt:    outageStartedAt,
			LastOutageRecoveredAt:  outageRecovered,
			LastOutageFailureCount: outageFailures,
			NASBatchCompletedAt:    batchCompleted,
			NASBatchClips:          batchClips,
			NASBatchBytes:          batchBytes,
			NASBatchDurationMS:     batchDurationMS,
			NASDownloadWorkers:     downloadWorkers,
			NASBatchRetries:        batchRetries,
			NASBatchFailures:       batchFailures,
			InventoryMode:          inventoryMode,
			InventoryGeneration:    inventoryGen,
			InventoryScanStartedAt: inventoryStart,
			InventoryScanComplete:  inventoryDone,
			InventoryPassStartedAt: inventoryPass,
			InventoryRowsVisited:   inventoryVisited,
			InventoryRowsSkipped:   inventorySkipped,
			InventorySkipReasons:   parsedReasons,
			InventoryReportedAt:    inventoryReport,
			InventoryClips:         inventoryClips,
			InventoryBytes:         inventoryBytes,
			InventoryMismatches:    inventoryBad,
			InventoryUnmatched:     inventoryOther,
			InventoryDigest:        inventoryDigest,
			NASStorageTotalBytes:   nasStorageTotal,
			NASStorageFreeBytes:    nasStorageFree,
			NASStorageReportedAt:   nasStorageAt,
			NASCapacityBlocked:     nasCapacityBlock,
			PendingClips:           pendingClips,
			PendingBytes:           pendingBytes,
			OldestPendingAt:        oldestPendingAt,
		})
	}
	if err := rows.Err(); err != nil {
		util.WriteError(w, http.StatusInternalServerError, fmt.Sprintf("iterate connections: %v", err))
		return
	}
	util.WriteJSON(w, http.StatusOK, map[string]any{"items": items})
}

// handleAccountConnectionRotate mints a fresh pull key, points the connection at it,
// and revokes the old key, in ONE tx. Returns the new token ONCE plus a refreshed
// compose snippet. 404 if the connection is not owned by the caller's account.
func (s *Server) handleAccountConnectionRotate(w http.ResponseWriter, r *http.Request) {
	principal, ok := accountPrincipalFromContext(r.Context())
	if !ok {
		util.WriteError(w, http.StatusUnauthorized, "unauthorized")
		return
	}
	id, ok := parseInt64Path(w, r, "id")
	if !ok {
		return
	}
	tx, err := s.pool.Begin(r.Context())
	if err != nil {
		util.WriteError(w, http.StatusInternalServerError, fmt.Sprintf("begin rotate tx: %v", err))
		return
	}
	defer func() { _ = tx.Rollback(r.Context()) }()

	var label string
	var oldKeyID int64
	var pollInterval int
	err = tx.QueryRow(r.Context(), `
		SELECT label, api_key_id, poll_interval_sec
		FROM connections
		WHERE id=$1 AND account_id=$2
		FOR UPDATE
	`, id, principal.AccountID).Scan(&label, &oldKeyID, &pollInterval)
	if errors.Is(err, pgx.ErrNoRows) {
		util.WriteError(w, http.StatusNotFound, "connection not found")
		return
	}
	if err != nil {
		util.WriteError(w, http.StatusInternalServerError, fmt.Sprintf("load connection: %v", err))
		return
	}

	newKeyID, prefix, token, err := mintAccountAPIKey(r.Context(), tx, principal.AccountID, label, accountScopePull, nil)
	if err != nil {
		util.WriteError(w, http.StatusInternalServerError, fmt.Sprintf("mint pull key: %v", err))
		return
	}
	if _, err := tx.Exec(r.Context(), `
		UPDATE connections SET api_key_id=$1, updated_at=now() WHERE id=$2 AND account_id=$3
	`, newKeyID, id, principal.AccountID); err != nil {
		util.WriteError(w, http.StatusInternalServerError, fmt.Sprintf("point connection at new key: %v", err))
		return
	}
	if _, err := tx.Exec(r.Context(), `
		UPDATE account_api_keys SET revoked_at=COALESCE(revoked_at, now()), updated_at=now()
		WHERE id=$1 AND account_id=$2
	`, oldKeyID, principal.AccountID); err != nil {
		util.WriteError(w, http.StatusInternalServerError, fmt.Sprintf("revoke old key: %v", err))
		return
	}
	if err := s.insertAccountAuthEventTx(r.Context(), tx, principal.AccountID, &newKeyID, "connection_rotated", "account", accountActorLabel(principal, ""), map[string]any{
		"connection_id": id,
		"old_key_id":    oldKeyID,
		"key_prefix":    prefix,
	}); err != nil {
		util.WriteError(w, http.StatusInternalServerError, fmt.Sprintf("audit rotate: %v", err))
		return
	}
	if err := tx.Commit(r.Context()); err != nil {
		util.WriteError(w, http.StatusInternalServerError, fmt.Sprintf("commit rotate: %v", err))
		return
	}

	util.WriteJSON(w, http.StatusOK, map[string]any{
		"id":                id,
		"label":             label,
		"poll_interval_sec": pollInterval,
		"token":             token,
		"compose_snippet":   connectionComposeSnippet(connectionPublicAPIBase, token, id, pollInterval),
	})
}

// handleAccountConnectionDelete revokes the connection's key and deletes the row.
// 404 if not owned by the caller's account.
func (s *Server) handleAccountConnectionDelete(w http.ResponseWriter, r *http.Request) {
	principal, ok := accountPrincipalFromContext(r.Context())
	if !ok {
		util.WriteError(w, http.StatusUnauthorized, "unauthorized")
		return
	}
	id, ok := parseInt64Path(w, r, "id")
	if !ok {
		return
	}
	tx, err := s.pool.Begin(r.Context())
	if err != nil {
		util.WriteError(w, http.StatusInternalServerError, fmt.Sprintf("begin delete tx: %v", err))
		return
	}
	defer func() { _ = tx.Rollback(r.Context()) }()

	var keyID int64
	err = tx.QueryRow(r.Context(), `
		DELETE FROM connections WHERE id=$1 AND account_id=$2 RETURNING api_key_id
	`, id, principal.AccountID).Scan(&keyID)
	if errors.Is(err, pgx.ErrNoRows) {
		util.WriteError(w, http.StatusNotFound, "connection not found")
		return
	}
	if err != nil {
		util.WriteError(w, http.StatusInternalServerError, fmt.Sprintf("delete connection: %v", err))
		return
	}
	if _, err := tx.Exec(r.Context(), `
		UPDATE account_api_keys SET revoked_at=COALESCE(revoked_at, now()), updated_at=now()
		WHERE id=$1 AND account_id=$2
	`, keyID, principal.AccountID); err != nil {
		util.WriteError(w, http.StatusInternalServerError, fmt.Sprintf("revoke connection key: %v", err))
		return
	}
	if err := s.insertAccountAuthEventTx(r.Context(), tx, principal.AccountID, &keyID, "connection_deleted", "account", accountActorLabel(principal, ""), map[string]any{
		"connection_id": id,
	}); err != nil {
		util.WriteError(w, http.StatusInternalServerError, fmt.Sprintf("audit delete: %v", err))
		return
	}
	if err := tx.Commit(r.Context()); err != nil {
		util.WriteError(w, http.StatusInternalServerError, fmt.Sprintf("commit delete: %v", err))
		return
	}
	util.WriteJSON(w, http.StatusOK, map[string]any{"ok": true})
}

type connectionHeartbeatRequest struct {
	CursorID           int64                      `json:"cursor_id"`
	ClipsPulled        int64                      `json:"clips_pulled"`
	BytesPulled        int64                      `json:"bytes_pulled"`
	ClientVersion      string                     `json:"client_version"`
	ClientStartedAt    *time.Time                 `json:"client_started_at"`
	ClientBootID       string                     `json:"client_boot_id"`
	ClientPhase        string                     `json:"client_phase"`
	ClientPreviousExit string                     `json:"client_previous_exit"`
	ClientLastSuccess  *time.Time                 `json:"client_last_success_at"`
	ClientLastError    string                     `json:"client_last_error"`
	ClientLastErrorAt  *time.Time                 `json:"client_last_error_at"`
	LastOutage         *connectionHeartbeatOutage `json:"last_outage"`
	LastBatch          connectionHeartbeatBatch   `json:"last_batch"`
	Inventory          *connectionInventoryStatus `json:"inventory,omitempty"`
	Storage            *connectionStorageStatus   `json:"storage,omitempty"`
	CapacityBlocked    bool                       `json:"capacity_blocked"`
	JoinedProtocol     int                        `json:"joined_protocol_version"`
	JoinedDelivery     *connectionJoinedDelivery  `json:"joined_delivery,omitempty"`
	JoinedTransfer     *connectionJoinedTransfer  `json:"joined_transfer,omitempty"`
	Host               *nasHostFacts              `json:"host,omitempty"`
	// Cleanup is the NAS app's optional cleanup status (diagnostics only).
	Cleanup json.RawMessage `json:"cleanup,omitempty"`
	Stitch  json.RawMessage `json:"stitch,omitempty"`
}

type connectionHeartbeatResponse struct {
	StorageChallengeNonce    string `json:"storage_challenge_nonce,omitempty"`
	ListingEnabled           bool   `json:"listing_enabled"`
	StitchProofTaskID        int    `json:"stitch_proof_task_id,omitempty"`
	StitchProofActivationID  string `json:"stitch_proof_activation_id,omitempty"`
	StitchEnabled            bool   `json:"stitch_enabled"`
	StitchDeletionEnabled    bool   `json:"stitch_deletion_enabled"`
	CleanupReleaseGeneration int64  `json:"cleanup_release_generation,omitempty"`
	OK                       bool   `json:"ok"`
	JoinedDeliveryAccepted   bool   `json:"joined_delivery_accepted"`
	JoinedProtocolVersion    int    `json:"joined_protocol_version"`
	JoinedProtocolGeneration int    `json:"joined_protocol_generation"`
}

func desiredJoinedProtocol(cfg config.Config, connectionID int64) (int, int) {
	if connectionID <= 0 || cfg.JoinedRecordingConnectionID <= 0 ||
		cfg.JoinedRecordingProtocolGeneration <= 0 ||
		connectionID != int64(cfg.JoinedRecordingConnectionID) ||
		(cfg.JoinedRecordingProtocolVersion != 0 && cfg.JoinedRecordingProtocolVersion != 1) {
		return 0, 0
	}
	if cfg.JoinedRecordingNASDeliveryEnabled && cfg.JoinedRecordingControlPlaneEnabled &&
		cfg.JoinedRecordingProtocolVersion == 1 && cfg.ValidateJoined() == nil {
		return 1, cfg.JoinedRecordingProtocolGeneration
	}
	return 0, cfg.JoinedRecordingProtocolGeneration
}

type connectionJoinedDelivery struct {
	ArtifactID  int64      `json:"artifact_id"`
	Blocker     string     `json:"blocker"`
	AttemptedAt *time.Time `json:"attempted_at"`
	RetryAt     *time.Time `json:"retry_at"`
}

type connectionJoinedTransfer struct {
	ArtifactID         int64      `json:"artifact_id"`
	ProtocolGeneration int        `json:"protocol_generation"`
	OffsetBytes        int64      `json:"offset_bytes"`
	Operation          string     `json:"operation"`
	ErrnoClass         string     `json:"errno_class"`
	ObservedAt         *time.Time `json:"observed_at"`
}

type connectionStorageStatus struct {
	ChallengeNonce string `json:"challenge_nonce,omitempty"`
	Available      bool   `json:"available"`
	TotalBytes     int64  `json:"total_bytes"`
	FreeBytes      int64  `json:"free_bytes"`
}

type connectionInventoryStatus struct {
	Generation        string           `json:"generation"`
	ScanStartedAt     *time.Time       `json:"scan_started_at"`
	ScanCompletedAt   *time.Time       `json:"scan_completed_at"`
	ScanPassStartedAt *time.Time       `json:"scan_pass_started_at"`
	ScanRowsVisited   int64            `json:"scan_rows_visited"`
	ScanRowsSkipped   int64            `json:"scan_rows_skipped"`
	ScanSkipReasons   map[string]int64 `json:"scan_skip_reasons,omitempty"`
	Clips             int64            `json:"clips"`
	Bytes             int64            `json:"bytes"`
	Mismatches        int64            `json:"mismatches"`
	Unmatched         int64            `json:"unmatched"`
	Digest            string           `json:"digest"`
}

type connectionHeartbeatBatch struct {
	CompletedAt *time.Time `json:"completed_at"`
	Clips       int        `json:"clips"`
	Bytes       int64      `json:"bytes"`
	DurationMS  int64      `json:"duration_ms"`
	Workers     int        `json:"workers"`
	Retries     int        `json:"retries"`
	Failures    int        `json:"failures"`
}

type connectionHeartbeatOutage struct {
	Class        string     `json:"class"`
	StartedAt    *time.Time `json:"started_at"`
	RecoveredAt  *time.Time `json:"recovered_at"`
	FailureCount int        `json:"failure_count"`
}

var connectionPhases = map[string]bool{"starting": true, "idle": true, "draining": true, "updating": true, "blocked": true, "degraded": true}
var connectionPreviousExits = map[string]bool{"unknown": true, "clean": true, "self_update": true, "unclean_process": true, "unclean_reboot": true}
var connectionOutageClasses = map[string]bool{"dns_failed": true, "timeout": true, "connection": true, "http": true, "other": true}
var connectionJoinedBlockers = map[string]bool{
	"download_failed": true, "hash_mismatch": true, "http_error": true,
	"io_error": true, "path_conflict": true, "storage_guard": true,
	"dependency_identity": true, "manifest_identity": true, "existing_output_identity": true,
	"prepared_object_identity": true, "transfer_marker_identity": true,
}
var connectionJoinedTransferOperations = map[string]bool{
	"range": true, "verify": true, "validate": true, "publish": true,
}
var connectionJoinedErrnoClasses = map[string]bool{
	"": true, "no_space": true, "permission": true, "missing": true, "io": true, "os_error": true,
}
var inventorySkipReasons = map[string]bool{
	"changed_during_hash": true, "invalid_sidecar": true, "io_error": true,
	"permission_denied": true, "unexpected": true, "vanished_during_scan": true,
}

const connectionHeartbeatFutureSkew = 5 * time.Minute

func validateConnectionHeartbeat(req connectionHeartbeatRequest) error {
	if req.CursorID < 0 || req.ClipsPulled < 0 || req.BytesPulled < 0 {
		return errors.New("cursor_id, clips_pulled, and bytes_pulled must be non-negative")
	}
	batch := req.LastBatch
	if batch.Clips < 0 || batch.Bytes < 0 || batch.DurationMS < 0 ||
		batch.Workers < 0 || batch.Workers > 32 || batch.Retries < 0 || batch.Failures < 0 {
		return errors.New("invalid NAS batch telemetry")
	}
	if batch.CompletedAt != nil && (batch.DurationMS < 1 || batch.Workers < 1) {
		return errors.New("completed NAS batch telemetry requires duration and workers")
	}
	if batch.CompletedAt != nil && batch.CompletedAt.After(time.Now().Add(connectionHeartbeatFutureSkew)) {
		return errors.New("completed NAS batch telemetry is too far in the future")
	}
	if inv := req.Inventory; inv != nil {
		if inv.Generation == "" || len(inv.Generation) > nasInventoryMaxGeneration || !relayArtifactName.MatchString(inv.Generation) ||
			inv.Clips < 0 || inv.Bytes < 0 || inv.Mismatches < 0 || inv.Unmatched < 0 ||
			inv.ScanRowsVisited < 0 || inv.ScanRowsSkipped < 0 {
			return errors.New("invalid NAS inventory summary")
		}
		if inv.Digest != "" && (len(inv.Digest) != 64 || !lowerHex(inv.Digest)) {
			return errors.New("invalid NAS inventory digest")
		}
		if inv.ScanCompletedAt != nil {
			if inv.ScanStartedAt == nil || inv.ScanCompletedAt.Before(*inv.ScanStartedAt) ||
				inv.ScanCompletedAt.After(time.Now().Add(connectionHeartbeatFutureSkew)) ||
				len(inv.Digest) != 64 || !lowerHex(inv.Digest) {
				return errors.New("invalid completed NAS inventory summary")
			}
		}
		if inv.ScanPassStartedAt != nil && (inv.ScanStartedAt == nil || inv.ScanPassStartedAt.Before(*inv.ScanStartedAt) ||
			(inv.ScanCompletedAt != nil && inv.ScanPassStartedAt.After(*inv.ScanCompletedAt)) || inv.ScanPassStartedAt.After(time.Now().Add(connectionHeartbeatFutureSkew))) {
			return errors.New("invalid NAS inventory scan progress")
		}
		if (inv.ScanRowsVisited > 0 || inv.ScanRowsSkipped > 0) && inv.ScanPassStartedAt == nil {
			return errors.New("NAS inventory scan progress requires pass start")
		}
		if inv.ScanSkipReasons != nil {
			var reasonTotal int64
			if len(inv.ScanSkipReasons) > len(inventorySkipReasons) {
				return errors.New("invalid NAS inventory skip reasons")
			}
			for reason, count := range inv.ScanSkipReasons {
				if !inventorySkipReasons[reason] || count < 1 || count > inv.ScanRowsSkipped || reasonTotal > inv.ScanRowsSkipped-count {
					return errors.New("invalid NAS inventory skip reasons")
				}
				reasonTotal += count
			}
			if reasonTotal != inv.ScanRowsSkipped {
				return errors.New("NAS inventory skip reasons do not match skipped rows")
			}
		}
	}
	if storage := req.Storage; storage != nil {
		if (!storage.Available && (storage.TotalBytes != 0 || storage.FreeBytes != 0)) ||
			(storage.Available && (storage.TotalBytes <= 0 || storage.FreeBytes < 0 || storage.FreeBytes > storage.TotalBytes)) {
			return errors.New("invalid NAS storage telemetry")
		}
	}
	if req.JoinedProtocol < 0 || req.JoinedProtocol > 1 {
		return errors.New("invalid joined_protocol_version")
	}
	if joined := req.JoinedDelivery; joined != nil {
		if req.JoinedProtocol != 1 || joined.ArtifactID <= 0 || !connectionJoinedBlockers[joined.Blocker] || joined.AttemptedAt == nil ||
			joined.AttemptedAt.After(time.Now().Add(connectionHeartbeatFutureSkew)) ||
			(joined.RetryAt != nil && (joined.RetryAt.Before(*joined.AttemptedAt) || joined.RetryAt.After(time.Now().Add(24*time.Hour)))) {
			return errors.New("invalid joined delivery telemetry")
		}
	}
	if transfer := req.JoinedTransfer; transfer != nil {
		if req.JoinedProtocol != 1 || transfer.ArtifactID <= 0 || transfer.ProtocolGeneration <= 0 ||
			transfer.OffsetBytes < 0 || !connectionJoinedTransferOperations[transfer.Operation] ||
			!connectionJoinedErrnoClasses[transfer.ErrnoClass] || transfer.ObservedAt == nil ||
			transfer.ObservedAt.After(time.Now().Add(connectionHeartbeatFutureSkew)) {
			return errors.New("invalid joined transfer telemetry")
		}
	}
	if req.JoinedProtocol == 1 && req.ClientVersion == "" {
		return errors.New("joined protocol capability requires client_version")
	}
	if req.ClientVersion == "" {
		return nil // Backward compatibility for the old NAS client during rollout.
	}
	if len(req.ClientVersion) > 64 || !relayArtifactName.MatchString(req.ClientVersion) {
		return errors.New("invalid client_version")
	}
	if len(req.ClientBootID) > 128 || !connectionPhases[req.ClientPhase] || !connectionPreviousExits[req.ClientPreviousExit] {
		return errors.New("invalid NAS client telemetry")
	}
	if len(req.ClientLastError) > 1000 {
		return errors.New("client_last_error is too long")
	}
	if req.LastOutage != nil {
		if !connectionOutageClasses[req.LastOutage.Class] || req.LastOutage.FailureCount < 1 || req.LastOutage.StartedAt == nil {
			return errors.New("invalid last_outage")
		}
	}
	return nil
}

// handleAccountConnectionHeartbeat is called by the pull client with its scoped
// key. It resolves the connection by the calling api_key_id (+ account_id) and
// advances last_seen_at/last_cursor_id and the monotonic clips_pulled. A session
// principal (no api_key_id) or a key with no connection row gets 403; the heartbeat
// is machine-only.
func (s *Server) handleAccountConnectionHeartbeat(w http.ResponseWriter, r *http.Request) {
	principal, ok := accountPrincipalFromContext(r.Context())
	if !ok {
		util.WriteError(w, http.StatusUnauthorized, "unauthorized")
		return
	}
	if principal.APIKeyID == nil {
		util.WriteError(w, http.StatusForbidden, "heartbeat requires a NAS pull key")
		return
	}
	var req connectionHeartbeatRequest
	if err := util.DecodeJSON(r, &req); err != nil {
		util.WriteError(w, http.StatusBadRequest, err.Error())
		return
	}
	if err := validateConnectionHeartbeat(req); err != nil {
		util.WriteError(w, http.StatusBadRequest, err.Error())
		return
	}
	// Host facts are optional diagnostics: a bad value must never cost the
	// NAS its heartbeat, so it is dropped rather than rejected.
	if err := validateNASHostFacts(req.Host); err != nil {
		log.Printf("nas heartbeat: dropping invalid host facts: %v", err)
		req.Host = nil
	}
	var frozenScopeSHA string
	if req.JoinedDelivery != nil || req.JoinedTransfer != nil {
		var err error
		frozenScopeSHA, err = joinedFrozenScopeSHA(s.cfg.JoinedRecordingBatchID)
		if err != nil {
			util.WriteError(w, http.StatusServiceUnavailable, "joined delivery scope is unavailable")
			return
		}
	}
	var outageClass string
	var outageStartedAt, outageRecoveredAt *time.Time
	var outageFailureCount int
	if req.LastOutage != nil {
		outageClass = req.LastOutage.Class
		outageStartedAt = req.LastOutage.StartedAt
		outageRecoveredAt = req.LastOutage.RecoveredAt
		outageFailureCount = req.LastOutage.FailureCount
	}
	var inventoryGeneration, inventoryDigest string
	var inventoryScanStartedAt, inventoryScanCompletedAt, inventoryScanPassStartedAt *time.Time
	var inventoryClips, inventoryBytes, inventoryMismatches, inventoryUnmatched int64
	var inventoryRowsVisited, inventoryRowsSkipped int64
	var inventorySkipReasonsJSON []byte
	if req.Inventory != nil {
		inventoryGeneration = req.Inventory.Generation
		inventoryScanStartedAt = req.Inventory.ScanStartedAt
		inventoryScanCompletedAt = req.Inventory.ScanCompletedAt
		inventoryScanPassStartedAt = req.Inventory.ScanPassStartedAt
		inventoryRowsVisited = req.Inventory.ScanRowsVisited
		inventoryRowsSkipped = req.Inventory.ScanRowsSkipped
		if req.Inventory.ScanSkipReasons != nil {
			encodedReasons, marshalErr := json.Marshal(req.Inventory.ScanSkipReasons)
			if marshalErr != nil {
				util.WriteError(w, http.StatusBadRequest, "invalid NAS inventory skip reasons")
				return
			}
			inventorySkipReasonsJSON = encodedReasons
		}
		inventoryClips = req.Inventory.Clips
		inventoryBytes = req.Inventory.Bytes
		inventoryMismatches = req.Inventory.Mismatches
		inventoryUnmatched = req.Inventory.Unmatched
		inventoryDigest = req.Inventory.Digest
	}
	storageNonce, err := newNASStorageChallenge()
	if err != nil {
		util.WriteError(w, http.StatusInternalServerError, "storage challenge unavailable")
		return
	}
	tx, err := s.pool.Begin(r.Context())
	if err != nil {
		util.WriteError(w, http.StatusInternalServerError, fmt.Sprintf("begin heartbeat: %v", err))
		return
	}
	defer func() { _ = tx.Rollback(r.Context()) }()
	if err := lockNASRetirementPublisher(r.Context(), tx); err != nil {
		util.WriteError(w, 503, "NAS evidence fence unavailable")
		return
	}

	var connectionID, cleanupReleaseGeneration int64
	if err := tx.QueryRow(r.Context(), `SELECT id,coalesce(nas_cleanup_release_generation,0) FROM connections WHERE api_key_id=$1 AND account_id=$2`+nasConnectionEvidenceLock,
		*principal.APIKeyID, principal.AccountID).Scan(&connectionID, &cleanupReleaseGeneration); err != nil {
		if errors.Is(err, pgx.ErrNoRows) {
			util.WriteError(w, http.StatusForbidden, "no connection for this key")
			return
		}
		util.WriteError(w, http.StatusInternalServerError, fmt.Sprintf("load heartbeat connection: %v", err))
		return
	}
	desiredProtocol, desiredGeneration := desiredJoinedProtocol(s.cfg, connectionID)
	effectiveProtocol := 0
	if desiredProtocol == 1 && req.JoinedProtocol == 1 {
		effectiveProtocol = 1
	}
	// One DB-clock instant after the connection row lock. Validate the old nonce
	// and rotate the next challenge without refreshing accepted sample time.
	ct, err := tx.Exec(r.Context(), `
        WITH observed AS MATERIALIZED (SELECT clock_timestamp() AS at),
        proof AS MATERIALIZED (
          SELECT c.id AS proof_id,observed.at,
           CASE WHEN $43::text<>'' AND $44::text<>'' AND $44=c.nas_storage_challenge_nonce
             AND c.nas_storage_challenge_issued_at BETWEEN observed.at-$46::bigint*interval '1 second' AND observed.at
            THEN c.nas_storage_challenge_issued_at END AS budget_at
          FROM connections c CROSS JOIN observed WHERE c.id=$42
        )
		UPDATE connections
		SET last_seen_at=now(),
		    nas_listing_cursor_at=CASE WHEN $1>last_cursor_id OR nas_listing_cursor_at IS NULL THEN now() ELSE nas_listing_cursor_at END,
		    last_cursor_id=GREATEST(last_cursor_id, $1),
		    clips_pulled=GREATEST(clips_pulled, $2),
		    bytes_pulled=GREATEST(bytes_pulled, $3),
		    client_version=CASE WHEN $4 <> '' THEN $4 ELSE client_version END,
		    client_started_at=CASE WHEN $4 <> '' THEN $5 ELSE client_started_at END,
		    client_boot_id=CASE WHEN $4 <> '' THEN $6 ELSE client_boot_id END,
		    client_phase=CASE WHEN $4 <> '' THEN $7 ELSE client_phase END,
		    client_previous_exit=CASE WHEN $4 <> '' THEN $8 ELSE client_previous_exit END,
		    client_last_success_at=CASE WHEN $4 <> '' THEN $9 ELSE client_last_success_at END,
		    client_last_error=CASE WHEN $4 <> '' THEN $10 ELSE client_last_error END,
		    client_last_error_at=CASE WHEN $4 <> '' THEN $11 ELSE client_last_error_at END,
		    last_outage_class=CASE WHEN $12 <> '' THEN $12 ELSE last_outage_class END,
		    last_outage_started_at=CASE WHEN $12 <> '' THEN $13 ELSE last_outage_started_at END,
		    last_outage_recovered_at=CASE WHEN $12 <> '' THEN $14 ELSE last_outage_recovered_at END,
		    last_outage_failure_count=CASE WHEN $12 <> '' THEN $15 ELSE last_outage_failure_count END,
		    nas_batch_completed_at=CASE WHEN $16::timestamptz IS NOT NULL AND (nas_batch_completed_at IS NULL OR $16::timestamptz > nas_batch_completed_at) THEN $16::timestamptz ELSE nas_batch_completed_at END,
		    nas_batch_clips=CASE WHEN $16::timestamptz IS NOT NULL AND (nas_batch_completed_at IS NULL OR $16::timestamptz > nas_batch_completed_at) THEN $17 ELSE nas_batch_clips END,
		    nas_batch_bytes=CASE WHEN $16::timestamptz IS NOT NULL AND (nas_batch_completed_at IS NULL OR $16::timestamptz > nas_batch_completed_at) THEN $18 ELSE nas_batch_bytes END,
		    nas_batch_duration_ms=CASE WHEN $16::timestamptz IS NOT NULL AND (nas_batch_completed_at IS NULL OR $16::timestamptz > nas_batch_completed_at) THEN $19 ELSE nas_batch_duration_ms END,
		    nas_download_workers=CASE WHEN $20 > 0 THEN $20 ELSE nas_download_workers END,
		    nas_batch_retries=CASE WHEN $16::timestamptz IS NOT NULL AND (nas_batch_completed_at IS NULL OR $16::timestamptz > nas_batch_completed_at) THEN $21 ELSE nas_batch_retries END,
		    nas_batch_failures=CASE WHEN $16::timestamptz IS NOT NULL AND (nas_batch_completed_at IS NULL OR $16::timestamptz > nas_batch_completed_at) THEN $22 ELSE nas_batch_failures END,
		    inventory_reported_at=CASE WHEN $25 <> '' THEN now() ELSE inventory_reported_at END,
		    inventory_generation=CASE WHEN $25 <> '' THEN $25 ELSE inventory_generation END,
		    inventory_scan_started_at=CASE WHEN $25 <> '' THEN $26 ELSE inventory_scan_started_at END,
		    inventory_scan_completed_at=CASE WHEN $27::timestamptz IS NOT NULL AND (inventory_scan_completed_at IS NULL OR $27::timestamptz > inventory_scan_completed_at) THEN $27::timestamptz ELSE inventory_scan_completed_at END,
		    inventory_clips=CASE WHEN $27::timestamptz IS NOT NULL AND (inventory_scan_completed_at IS NULL OR $27::timestamptz > inventory_scan_completed_at) THEN $28 ELSE inventory_clips END,
		    inventory_bytes=CASE WHEN $27::timestamptz IS NOT NULL AND (inventory_scan_completed_at IS NULL OR $27::timestamptz > inventory_scan_completed_at) THEN $29 ELSE inventory_bytes END,
		    inventory_mismatches=CASE WHEN $27::timestamptz IS NOT NULL AND (inventory_scan_completed_at IS NULL OR $27::timestamptz > inventory_scan_completed_at) THEN $30 ELSE inventory_mismatches END,
		    inventory_unmatched=CASE WHEN $27::timestamptz IS NOT NULL AND (inventory_scan_completed_at IS NULL OR $27::timestamptz > inventory_scan_completed_at) THEN $31 ELSE inventory_unmatched END,
		    inventory_digest=CASE WHEN $27::timestamptz IS NOT NULL AND (inventory_scan_completed_at IS NULL OR $27::timestamptz > inventory_scan_completed_at) THEN $32 ELSE inventory_digest END,
		    inventory_scan_pass_started_at=CASE WHEN $36::timestamptz IS NOT NULL AND (inventory_scan_pass_started_at IS NULL OR $36::timestamptz >= inventory_scan_pass_started_at) THEN $36::timestamptz ELSE inventory_scan_pass_started_at END,
		    inventory_scan_rows_visited=CASE WHEN $36::timestamptz IS NOT NULL AND (inventory_scan_pass_started_at IS NULL OR $36::timestamptz > inventory_scan_pass_started_at) THEN $37 WHEN $36::timestamptz = inventory_scan_pass_started_at THEN GREATEST(inventory_scan_rows_visited,$37) ELSE inventory_scan_rows_visited END,
		    inventory_scan_rows_skipped=CASE WHEN $36::timestamptz IS NOT NULL AND (inventory_scan_pass_started_at IS NULL OR $36::timestamptz > inventory_scan_pass_started_at) THEN $38 WHEN $36::timestamptz = inventory_scan_pass_started_at THEN GREATEST(inventory_scan_rows_skipped,$38) ELSE inventory_scan_rows_skipped END,
		    inventory_scan_skip_reasons=CASE
		      WHEN $36::timestamptz IS NOT NULL AND (inventory_scan_pass_started_at IS NULL OR $36::timestamptz > inventory_scan_pass_started_at) THEN COALESCE($39::jsonb, '{}'::jsonb)
		      WHEN $36::timestamptz = inventory_scan_pass_started_at AND $39::jsonb IS NOT NULL AND $38 >= inventory_scan_rows_skipped THEN $39::jsonb
		      WHEN $36::timestamptz = inventory_scan_pass_started_at AND $39::jsonb IS NULL AND $38 > inventory_scan_rows_skipped THEN '{}'::jsonb
		      ELSE inventory_scan_skip_reasons END,
		    nas_storage_total_bytes=CASE WHEN $33::boolean IS NULL THEN nas_storage_total_bytes WHEN $33 THEN $34 ELSE NULL END,
		    nas_storage_free_bytes=CASE WHEN $33::boolean IS NULL THEN nas_storage_free_bytes WHEN $33 THEN $35 ELSE NULL END,
		    nas_storage_reported_at=CASE WHEN $33::boolean IS NULL THEN nas_storage_reported_at WHEN $33 THEN proof.at ELSE NULL END,
            nas_storage_client_version=CASE WHEN $33::boolean IS NULL THEN nas_storage_client_version WHEN $33 AND proof.budget_at IS NOT NULL THEN $43 ELSE '' END,
            nas_storage_budget_at=CASE WHEN $33::boolean IS NULL THEN nas_storage_budget_at WHEN $33 THEN proof.budget_at ELSE NULL END,
            nas_storage_challenge_nonce=$45,nas_storage_challenge_issued_at=proof.at,
		    nas_capacity_blocked=$40,
		    joined_protocol_version=$41,
		    updated_at=now()
		FROM proof WHERE id=proof.proof_id AND id=$42 AND api_key_id=$23 AND account_id=$24
	`, req.CursorID, req.ClipsPulled, req.BytesPulled, req.ClientVersion,
		req.ClientStartedAt, req.ClientBootID, req.ClientPhase, req.ClientPreviousExit,
		req.ClientLastSuccess, redactNASClientLogLine(req.ClientLastError), req.ClientLastErrorAt,
		outageClass, outageStartedAt, outageRecoveredAt, outageFailureCount,
		req.LastBatch.CompletedAt, req.LastBatch.Clips, req.LastBatch.Bytes,
		req.LastBatch.DurationMS, req.LastBatch.Workers, req.LastBatch.Retries,
		req.LastBatch.Failures,
		*principal.APIKeyID, principal.AccountID,
		inventoryGeneration, inventoryScanStartedAt, inventoryScanCompletedAt,
		inventoryClips, inventoryBytes, inventoryMismatches, inventoryUnmatched, inventoryDigest,
		storageAvailable(req.Storage), storageTotal(req.Storage), storageFree(req.Storage),
		inventoryScanPassStartedAt, inventoryRowsVisited, inventoryRowsSkipped, inventorySkipReasonsJSON,
		req.CapacityBlocked, effectiveProtocol, connectionID, nasStorageBudgetVersion(req.ClientVersion), storageChallenge(req.Storage), storageNonce, int64(NASStorageBudgetMaxAge/time.Second))
	if err != nil {
		util.WriteError(w, http.StatusInternalServerError, fmt.Sprintf("heartbeat: %v", err))
		return
	}
	if ct.RowsAffected() == 0 {
		util.WriteError(w, http.StatusForbidden, "no connection for this key")
		return
	}
	if req.Host != nil {
		host, err := json.Marshal(req.Host)
		if err != nil {
			util.WriteError(w, http.StatusBadRequest, "invalid NAS host facts")
			return
		}
		if _, err := tx.Exec(r.Context(), `UPDATE connections SET nas_host=$2,nas_host_reported_at=now() WHERE id=$1`, connectionID, host); err != nil {
			util.WriteError(w, http.StatusInternalServerError, fmt.Sprintf("heartbeat host facts: %v", err))
			return
		}
	}
	joinedDeliveryAccepted := true
	if joined := req.JoinedDelivery; joined != nil {
		ct, err := tx.Exec(r.Context(), `
			UPDATE connections c SET joined_last_attempt_artifact_id=$2,joined_last_blocker=$3,
			  joined_last_attempt_at=$4,joined_retry_at=$5
			WHERE c.id=$1 AND c.joined_protocol_version=1 AND EXISTS(
			  SELECT 1 FROM recording_joined_artifacts a
			  LEFT JOIN recording_joined_hours h ON h.id=a.hour_record_id
			  LEFT JOIN recording_joined_artifacts manifest ON a.artifact_kind='media'
			    AND manifest.hour_record_id=a.hour_record_id AND manifest.artifact_kind='hour_manifest'
			  LEFT JOIN recording_joined_artifacts ledger ON a.artifact_kind='hour_manifest'
			    AND ledger.stream_day_id=a.stream_day_id AND ledger.artifact_kind='allocation_ledger'
			  LEFT JOIN recording_joined_artifact_acks own_ack ON own_ack.artifact_id=a.id
			    AND own_ack.connection_id=a.connection_id
			  WHERE a.id=$2 AND a.connection_id=c.id AND own_ack.artifact_id IS NULL
			    AND (a.artifact_kind<>'hour_manifest' OR h.source_clip_count>0 OR EXISTS(SELECT 1
			      FROM recording_joined_gap_only_scope_authorizations ga WHERE ga.artifact_id=a.id
			        AND ga.batch_record_id=a.batch_record_id AND ga.batch_id=a.batch_id
			        AND ga.hour_record_id=a.hour_record_id AND ga.hour_id=a.scope_id
			        AND ga.work_scope='frozen_batch' AND ga.work_scope_identity_sha256=$6
			        AND ga.authorization_source IN ('server_seal','operator_frozen')))
			    AND ((a.artifact_kind<>'media' AND a.publication_state='published')
			      OR (a.artifact_kind='media' AND a.published_at IS NOT NULL))
			    AND (a.artifact_kind='allocation_ledger'
			      OR (a.artifact_kind='hour_manifest' AND EXISTS(SELECT 1 FROM recording_joined_artifact_acks ack
			        WHERE ack.artifact_id=ledger.id AND ack.connection_id=a.connection_id))
			      OR (a.artifact_kind='media' AND EXISTS(SELECT 1 FROM recording_joined_artifact_acks ack
			        WHERE ack.artifact_id=manifest.id AND ack.connection_id=a.connection_id))
			      OR (a.artifact_kind='batch_index' AND NOT EXISTS(SELECT 1 FROM recording_joined_artifacts prior
			        LEFT JOIN recording_joined_artifact_acks ack ON ack.artifact_id=prior.id AND ack.connection_id=prior.connection_id
			        WHERE prior.batch_record_id=a.batch_record_id AND prior.artifact_kind<>'batch_index'
			          AND ack.artifact_id IS NULL))))`,
			connectionID, joined.ArtifactID, joined.Blocker, joined.AttemptedAt, joined.RetryAt, frozenScopeSHA)
		if err != nil {
			util.WriteError(w, http.StatusInternalServerError, fmt.Sprintf("record joined delivery telemetry: %v", err))
			return
		}
		if ct.RowsAffected() == 0 {
			joinedDeliveryAccepted = false
		}
	}
	if transfer := req.JoinedTransfer; transfer != nil {
		if effectiveProtocol != 1 || transfer.ProtocolGeneration != desiredGeneration {
			joinedDeliveryAccepted = false
		} else {
			ct, err := tx.Exec(r.Context(), `
				UPDATE connections c SET
				  joined_transfer_reset_count=CASE
				    WHEN joined_transfer_generation=$5 AND joined_transfer_artifact_id=$4 AND $7='range' AND $6 < joined_transfer_offset_bytes
				      THEN joined_transfer_reset_count+1
				    WHEN joined_transfer_generation<>$5 OR joined_transfer_artifact_id IS DISTINCT FROM $4 THEN 0
				    ELSE joined_transfer_reset_count END,
				  joined_transfer_generation=$5,joined_transfer_artifact_id=$4,
				  joined_transfer_offset_bytes=CASE
				    WHEN joined_transfer_generation=$5 AND joined_transfer_artifact_id=$4 AND $7='validate' AND $6=0
				      THEN joined_transfer_offset_bytes ELSE $6 END,
				  joined_transfer_operation=$7,joined_transfer_errno_class=$8,joined_transfer_observed_at=$9
				WHERE c.id=$1 AND c.joined_protocol_version=1 AND $4=(SELECT a.id `+joinedFeedHeadFromWhere+`)`,
				connectionID, s.cfg.JoinedRecordingBatchID, frozenScopeSHA, transfer.ArtifactID,
				transfer.ProtocolGeneration, transfer.OffsetBytes, transfer.Operation, transfer.ErrnoClass, transfer.ObservedAt)
			if err != nil {
				util.WriteError(w, http.StatusInternalServerError, "record joined transfer telemetry failed")
				return
			}
			if ct.RowsAffected() == 0 {
				var alreadyAcknowledged bool
				if err := tx.QueryRow(r.Context(), `SELECT EXISTS(
					SELECT 1 FROM recording_joined_artifacts a
					JOIN recording_joined_artifact_acks ack ON ack.artifact_id=a.id AND ack.connection_id=a.connection_id
					WHERE a.id=$1 AND a.connection_id=$2 AND a.batch_id=$3)`,
					transfer.ArtifactID, connectionID, s.cfg.JoinedRecordingBatchID).Scan(&alreadyAcknowledged); err != nil {
					util.WriteError(w, http.StatusInternalServerError, "check joined transfer acknowledgment failed")
					return
				}
				joinedDeliveryAccepted = alreadyAcknowledged
			}
		}
	}
	if err := tx.Commit(r.Context()); err != nil {
		util.WriteError(w, http.StatusInternalServerError, fmt.Sprintf("commit heartbeat: %v", err))
		return
	}
	// NAS cleanup lease/approval expiry must not depend on the cleanup worker
	// still leasing: the heartbeat is the one call the app always makes.
	s.cleanupHousekeeping(r.Context(), connectionID)
	s.recordNASCleanupStatus(r.Context(), connectionID, req.Cleanup)
	s.recordNASStitchStatus(r.Context(), connectionID, req.Stitch)
	var listingEnabled bool
	if err := s.pool.QueryRow(r.Context(), `SELECT nas_listing_enabled FROM connections WHERE id=$1`, connectionID).Scan(&listingEnabled); err != nil {
		util.WriteError(w, 503, "listing policy unavailable")
		return
	}
	proofMode, proofActivation := stitchProofActivation(s.cfg.NASStitchProofTaskID, connectionID, req.ClientVersion, s.cfg.NASStitchProofActivationID)
	// Legacy joined/proof readers reject unknown control fields. V5/V6 consume
	// this private token before passing the response to that unchanged reader.
	responseNonce := ""
	if nasStorageBudgetVersion(req.ClientVersion) != "" {
		responseNonce = storageNonce
	}
	util.WriteJSON(w, http.StatusOK, connectionHeartbeatResponse{
		StorageChallengeNonce:   responseNonce,
		ListingEnabled:          connectionID == 13 && listingEnabled,
		StitchProofTaskID:       proofMode,
		StitchProofActivationID: proofActivation,
		StitchEnabled:           connectionID == 13 && s.cfg.NASStitchEnabled,
		OK:                      true, JoinedDeliveryAccepted: joinedDeliveryAccepted, CleanupReleaseGeneration: cleanupReleaseGeneration,
		JoinedProtocolVersion: desiredProtocol, JoinedProtocolGeneration: desiredGeneration,
	})
}

func storageAvailable(storage *connectionStorageStatus) any {
	if storage == nil {
		return nil
	}
	return storage.Available
}

func storageTotal(storage *connectionStorageStatus) any {
	if storage == nil {
		return nil
	}
	return storage.TotalBytes
}

func storageFree(storage *connectionStorageStatus) any {
	if storage == nil {
		return nil
	}
	return storage.FreeBytes
}
