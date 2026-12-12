package api

import (
	"context"
	"errors"
	"net/http"
	"slices"
	"strings"

	"github.com/daydemir/stoarama/backend/internal/util"
	"github.com/jackc/pgx/v5"
)

type nasConnectionPurpose uint8

const (
	nasConnectionMetadata nasConnectionPurpose = iota
	nasConnectionCleanup
	nasConnectionCopy
	nasConnectionProof
	nasConnectionInventory
)

func nasCleanupSupportsExecution(version string) bool {
	switch version {
	case nasCleanupExecutionClientVersion, nasCleanupSerialExecutionClientVersion,
		nasCleanupDedicatedExecutionClientVersion, nasCleanupRawCreditDrainClientVersion,
		nasCleanupFenceProgressClientVersion, nasCleanupJoinedMarkerClientVersion,
		nasCleanupV85RClientVersion, nasCleanupV85RServerSwitchClientVersion,
		nasCleanupV85RCorpusUAClientVersion, nasCleanupRefusalClientVersion,
		nasCleanupListingProofClientVersion, nasCleanupListingFenceClientVersion,
		nasCleanupPipelineClientVersion, nasCleanupGroupClientVersion,
		nasCleanupSerialGroupClientVersion, nasCleanupDurableGroupClientVersion,
		nasCleanupBatchedCapsClientVersion, nasCleanupDeliveryHoldClientVersion:
		return true
	default:
		return nasCleanupSupportsGroupedExecution(version)
	}
}

const nasLowMemoryCopyClientVersion = "r2-copy-v8-low-memory"

// The cleanup release is the same low-memory artifact line plus the reviewed
// cleanup-batch-v8 protocol. It is a separate immutable literal: copy-only
// admission for the older release stays exactly as deployed.
const nasLowMemoryCleanupClientVersion = "r2-copy-v8-low-memory-cleanup"

// The keep20 cleanup release is the same artifact line built after the
// 20-day cleanup pin (#589), so its independent deletion guard embeds the
// 20-day windows. Separate immutable literal, identical capabilities.
const nasKeep20CleanupClientVersion = "r2-copy-v8-keep20-cleanup"

const nasFastCopyClientVersion = "r2-copy-v8-fast-copy"

// The tunable release is the fast-copy artifact line with its stream count
// supplied by each lease (connections.r2_fast_copy_workers). The first literal also
// marks name+size recovery evidence, whichever fast release observed it.
const nasTunableCopyClientVersion = "r2-copy-v8-tunable-copy"

// The tunable-day release is the tunable line whose day-directory unlink pass
// no longer waits for app writers to drain (2026-11-24).
const nasTunableDayClientVersion = "r2-copy-v8-tunable-day"

// The tunable-modes release receives day permits in names or dir mode
// (server_nas_cleanup_day.go) instead of filtering a listing by date.
const nasCleanupDayModesClientVersion = "r2-copy-v8-tunable-modes"

// The ke-day release is the tunable-modes line that also accepts Keep
// Everything day permits, always in names mode, listing only files whose R2
// counterpart the server found live (server_nas_cleanup_day.go).
const nasCleanupDayKEClientVersion = "r2-copy-v8-ke-day"

// The output-restore release is the ke-day line that also leases NAS-only
// stitched-output restores (it sends output_restores, server_nas_restore.go).
// Its server capabilities are exactly ke-day's.
const nasOutputRestoreClientVersion = "r2-copy-v8-output-restore"

// The inventory release is the output-restore line that also leases read-only
// stream-day NAS inventories (server_nas_day_inventory.go). Every other server
// capability is exactly output-restore's.
const nasDayInventoryClientVersion = "r2-copy-v8-inventory"

// The inventory-scratch release fixes one client-side defect in the inventory
// line: its full-scan scratch mount is identified by the open descriptor's
// Linux mount id instead of a device-number match that btrfs subvolumes fail.
// It is a separate immutable label so the installed release's admission and
// artifact stay unchanged. It keeps read/copy/day-inventory/storage-challenge
// eligibility and is absent from every cleanup-execution and recovery-evidence
// list, so it can never be granted or supply a deletion.
const nasInventoryScratchClientVersion = "r2-copy-v8-inventory-scratch"

// The live-window day release is the inventory line whose independent day
// refusal verifies the permit's own keep_start_at/keep_end_at - the live
// served-generation ledger window (0290) - instead of its embedded frozen pin.
// Every other capability is exactly inventory's.
//
// This version exists because the frozen pin is retired as authority: a client
// that verifies against its pin would refuse a correct live-ledger permit (or,
// worse, accept a day the ledger no longer keeps). A release older than this
// one is therefore issued a day permit ONLY when the live window equals the
// window its pin embeds; otherwise the permit is never minted, so no pilot bytes
// are charged for work that client cannot independently confirm.
const nasLiveWindowDayClientVersion = "r2-copy-v8-live-window-day"

// The swap-day release is the live-window day release that also takes a raw
// keep-20 day as a swap (owner, Dec 1: keep-20 on the NAS should be stitched,
// "we dont need both"): a names-mode permit whose covers list the stitched
// (collated) outputs holding the named raw clips. It refuses the whole unit
// unless every cover is on the NAS at its exact size. Only this release takes
// covers; every other capability is exactly live-window-day's.
const nasSwapDayClientVersion = "r2-copy-v8-swap-day"

// The floor-1tb release is the swap-day release whose own R2 copy free-space
// floor is 1 TB instead of 2 TB (Deniz, 2026-12-02: lower the NAS copy floor to
// 1 TB while keep-20 copies). The server's NASR2CopyFloor stays the authority
// above that minimum. Every other capability is exactly swap-day's.
const nasFloor1TBClientVersion = "r2-copy-v8-floor-1tb"

// nasSwapDayVersions are the releases that check a keep-20 swap's covers.
var nasSwapDayVersions = []string{nasSwapDayClientVersion, nasFloor1TBClientVersion, nasServedCopyClientVersion, nasDeliveryServeClientVersion, nasRangeResumeClientVersion, nasReceiptRecoveryClientVersion, nasDayAccountedClientVersion, nasServeCheckClientVersion, nasStallTraceClientVersion, nasDirtyIndexClientVersion}

// Receipt-only releases keep read/copy eligibility.
const nasInstalledReceiptClientVersion = "r2-copy-v8-inventory-receipt"
const nasVerificationOnlyClientVersion = "r2-copy-v8-inventory-verify-only"

const nasDeliveryFastCopyClientVersion = "r2-copy-v8-delivery-copy"

// nasDeliveryCopyVersion reports the releases that copy registered collated and
// joined delivery media: the delivery-copy release and the live-window day
// releases that supersede it on connection 13.
func nasDeliveryCopyVersion(version string) bool {
	return version == nasDeliveryFastCopyClientVersion || nasDayVerifiesLiveWindow[version]
}

// The served-copy release is the floor-1tb release that also copies served
// files with no catalogue route (kind served, server_nas_r2_served_copy.go).
// Every other capability is exactly floor-1tb's.
const nasServedCopyClientVersion = "r2-copy-v8-served-copy"

// The delivery-serve release is the served-copy release with two changes, one
// release so the NAS moves once (Mooney, 2026-12-02): its R2 and collated copy
// floor is R2_COPY_FLOOR alone (1 TB, Deniz's copy floor), no longer raised to
// the raw-capture reserve; and it carries the switched-off NAS delivery serve
// thread (#737, docs/NAS_DELIVERY_SERVE.md). Every other capability is exactly
// served-copy's.
const nasDeliveryServeClientVersion = "r2-copy-v8-delivery-serve"

// The range-resume release is the delivery-serve release whose fast copy
// resumes a slow GET by Range from the bytes already written and cuts a
// straggler between blocks (#752). Every other capability is exactly
// delivery-serve's.
const nasRangeResumeClientVersion = "r2-copy-v8-range-resume"
const nasReceiptRecoveryClientVersion = "r2-copy-v8-receipt-recovery"
const nasDayAccountedClientVersion = "r2-copy-v8-day-accounted"
const nasServeCheckClientVersion = "r2-copy-v8-serve-check"

// The stall-trace release is the serve-check release whose client artifact adds
// process-local step tracing (docs/NAS_R2_COPY.md). Its wire protocol is
// exactly serve-check's: every admission list, gate and direct version equality
// admits both labels with identical authority, timing and worker settings.
// Instrumentation only.
const nasStallTraceClientVersion = "r2-copy-v8-stall-trace"

// The dirty-index release is the stall-trace release with partial SQLite
// indexes covering Inventory.sync_dirty queries (WHERE dirty=1). Wire
// protocol, authority, timing and worker settings are identical.
const nasDirtyIndexClientVersion = "r2-copy-v8-dirty-index"

// nasServeCheckVersion is the exact label set accepted wherever
// serve-check's protocol is required.
func nasServeCheckVersion(v string) bool {
	return v == nasServeCheckClientVersion || v == nasStallTraceClientVersion || v == nasDirtyIndexClientVersion
}

func nasDayAccountedVersion(v string) bool {
	return v == nasDayAccountedClientVersion || nasServeCheckVersion(v)
}

// nasServedCopyVersions are the releases that lease served items.
var nasServedCopyVersions = []string{nasServedCopyClientVersion, nasDeliveryServeClientVersion, nasRangeResumeClientVersion, nasReceiptRecoveryClientVersion, nasDayAccountedClientVersion, nasServeCheckClientVersion, nasStallTraceClientVersion, nasDirtyIndexClientVersion}

// nasR2DeliveryLeaseKinds is the delivery kinds a release leases, in lease
// order: served before registered collated before legacy joined, all before
// raw. Owner (Deniz, 2026-12-02): every file the live delivery serves goes to
// the NAS first. Empty for a raw-only release.
func nasR2DeliveryLeaseKinds(version string) []NASR2CopyKind {
	switch {
	case slices.Contains(nasServedCopyVersions, version):
		return []NASR2CopyKind{NASR2CopyServed, NASR2CopyCollated, NASR2CopyJoined}
	case nasDeliveryCopyVersion(version):
		return []NASR2CopyKind{NASR2CopyCollated, NASR2CopyJoined}
	default:
		return nil
	}
}

func nasR2CopyKindNames(kinds []NASR2CopyKind) []string {
	names := make([]string, len(kinds))
	for i, k := range kinds {
		names[i] = string(k)
	}
	return names
}

func nasR2CopyKindList(kinds []NASR2CopyKind) string {
	return "'" + strings.Join(nasR2CopyKindNames(kinds), "','") + "'"
}

func nasReceiptOnlyCopyVersion(version string) bool {
	return version == nasInstalledReceiptClientVersion || version == nasVerificationOnlyClientVersion || version == nasDeliveryFastCopyClientVersion
}

// Only these releases lease stream-day inventories.
var nasDayInventoryVersions = []string{nasDayInventoryClientVersion, nasLiveWindowDayClientVersion, nasSwapDayClientVersion, nasFloor1TBClientVersion, nasServedCopyClientVersion, nasDeliveryServeClientVersion, nasRangeResumeClientVersion, nasReceiptRecoveryClientVersion, nasDayAccountedClientVersion, nasServeCheckClientVersion, nasStallTraceClientVersion, nasDirtyIndexClientVersion, nasInventoryScratchClientVersion, nasInstalledReceiptClientVersion, nasVerificationOnlyClientVersion, nasDeliveryFastCopyClientVersion}

// These releases receive day permits with a mode.
var nasCleanupDayModeVersions = []string{nasCleanupDayModesClientVersion, nasCleanupDayKEClientVersion, nasOutputRestoreClientVersion, nasDayInventoryClientVersion, nasLiveWindowDayClientVersion, nasSwapDayClientVersion, nasFloor1TBClientVersion, nasServedCopyClientVersion, nasDeliveryServeClientVersion, nasRangeResumeClientVersion, nasReceiptRecoveryClientVersion, nasDayAccountedClientVersion, nasServeCheckClientVersion, nasStallTraceClientVersion, nasDirtyIndexClientVersion}

// Only these releases receive Keep Everything day permits (names mode).
var nasCleanupDayKEVersions = []string{nasCleanupDayKEClientVersion, nasOutputRestoreClientVersion, nasDayInventoryClientVersion, nasLiveWindowDayClientVersion, nasSwapDayClientVersion, nasFloor1TBClientVersion, nasServedCopyClientVersion, nasDeliveryServeClientVersion, nasRangeResumeClientVersion, nasReceiptRecoveryClientVersion, nasDayAccountedClientVersion, nasServeCheckClientVersion, nasStallTraceClientVersion, nasDirtyIndexClientVersion}

var nasFastCopyVersions = []string{nasFastCopyClientVersion, nasInventoryScratchClientVersion, nasTunableCopyClientVersion, nasTunableDayClientVersion, nasCleanupDayModesClientVersion, nasCleanupDayKEClientVersion, nasOutputRestoreClientVersion, nasDayInventoryClientVersion, nasLiveWindowDayClientVersion, nasSwapDayClientVersion, nasFloor1TBClientVersion, nasServedCopyClientVersion, nasDeliveryServeClientVersion, nasRangeResumeClientVersion, nasReceiptRecoveryClientVersion, nasDayAccountedClientVersion, nasServeCheckClientVersion, nasStallTraceClientVersion, nasDirtyIndexClientVersion}

// Only these releases receive day-directory permits.
var nasCleanupDayVersions = []string{nasTunableCopyClientVersion, nasTunableDayClientVersion, nasCleanupDayModesClientVersion, nasCleanupDayKEClientVersion, nasOutputRestoreClientVersion, nasDayInventoryClientVersion, nasLiveWindowDayClientVersion, nasSwapDayClientVersion, nasFloor1TBClientVersion, nasServedCopyClientVersion, nasDeliveryServeClientVersion, nasRangeResumeClientVersion, nasReceiptRecoveryClientVersion, nasDayAccountedClientVersion, nasServeCheckClientVersion, nasStallTraceClientVersion, nasDirtyIndexClientVersion}

// nasDayVerifiesLiveWindow reports whether a release verifies a day permit
// against the permit's own live keep window instead of its embedded frozen pin.
var nasDayVerifiesLiveWindow = map[string]bool{nasLiveWindowDayClientVersion: true, nasSwapDayClientVersion: true, nasFloor1TBClientVersion: true, nasServedCopyClientVersion: true, nasDeliveryServeClientVersion: true, nasRangeResumeClientVersion: true, nasReceiptRecoveryClientVersion: true, nasDayAccountedClientVersion: true, nasServeCheckClientVersion: true, nasStallTraceClientVersion: true, nasDirtyIndexClientVersion: true}

// nasDayNeedsMatchingPin reports whether a release still verifies a day permit
// against its embedded frozen pin. Such a release is only issued a permit whose
// live window equals that pin, so its independent check and the server's agree.
func nasDayNeedsMatchingPin(version string) bool {
	return slices.Contains(nasCleanupDayVersions, version) && !nasDayVerifiesLiveWindow[version]
}

func nasFastCopyLine(version string) bool {
	return slices.Contains(nasFastCopyVersions, version)
}

// Releases whose name+size recovery may stand as cleanup evidence. The
// inventory-scratch label is deliberately absent: it can observe, never delete.
// Releases whose name+size recovery may stand as cleanup evidence: exactly the
// pre-existing copy-version evidence list, minus the inventory-scratch label.
// It must keep every label that already qualified, including the live-window
// day release; excluding scratch is the only intended change.
var nasCleanupRecoveryNameSizeVersions = []string{nasFastCopyClientVersion, nasTunableCopyClientVersion, nasTunableDayClientVersion, nasCleanupDayModesClientVersion, nasCleanupDayKEClientVersion, nasOutputRestoreClientVersion, nasDayInventoryClientVersion, nasLiveWindowDayClientVersion, nasSwapDayClientVersion, nasFloor1TBClientVersion, nasServedCopyClientVersion, nasDeliveryServeClientVersion, nasRangeResumeClientVersion, nasReceiptRecoveryClientVersion, nasDayAccountedClientVersion, nasServeCheckClientVersion, nasStallTraceClientVersion, nasDirtyIndexClientVersion}

func nasCleanupRecoveryNameSizeLine(version string) bool {
	return slices.Contains(nasCleanupRecoveryNameSizeVersions, version)
}

// Raw-copy protocol compatibility is separate from cleanup evidence eligibility.
func nasR2FastCopyLine(version string) bool {
	return nasFastCopyLine(version) || nasReceiptOnlyCopyVersion(version)
}

// These releases have raw-copy authority only.
func nasLowMemoryRawCopyOnly(version string) bool {
	switch version {
	case nasLowMemoryCopyClientVersion, nasLowMemoryCleanupClientVersion, nasKeep20CleanupClientVersion, nasFastCopyClientVersion, nasInventoryScratchClientVersion, nasTunableCopyClientVersion, nasTunableDayClientVersion, nasCleanupDayModesClientVersion, nasCleanupDayKEClientVersion, nasOutputRestoreClientVersion, nasDayInventoryClientVersion, nasLiveWindowDayClientVersion, nasSwapDayClientVersion, nasFloor1TBClientVersion, nasServedCopyClientVersion, nasDeliveryServeClientVersion, nasRangeResumeClientVersion, nasReceiptRecoveryClientVersion, nasDayAccountedClientVersion, nasServeCheckClientVersion, nasStallTraceClientVersion, nasDirtyIndexClientVersion:
		return true
	default:
		return nasReceiptOnlyCopyVersion(version)
	}
}

// These literals name releases with the current raw-copy contract. A version
// prefix or a source checkout's default label never qualifies for media work.
func nasCopySupportsVersion(version string) bool {
	switch version {
	case nasCleanupCertifiedStitchVersion, NASR2CopyPagedClientVersion, nasCleanupR2CopyDiagnosticsClientVersion, nasCleanupR2CopyProgressClientVersion, nasCleanupR2CopyClientVersion, "v85r-nas-proof-v1", nasCleanupProofClientVersion,
		nasCleanupR2CopyControlClientVersion, nasCleanupItemTruthClientVersion, nasCleanupFreshPermitClientVersion,
		nasLowMemoryCopyClientVersion, nasLowMemoryCleanupClientVersion, nasKeep20CleanupClientVersion, nasFastCopyClientVersion, nasInventoryScratchClientVersion, nasTunableCopyClientVersion, nasTunableDayClientVersion, nasCleanupDayModesClientVersion, nasCleanupDayKEClientVersion, nasOutputRestoreClientVersion, nasDayInventoryClientVersion, nasLiveWindowDayClientVersion, nasSwapDayClientVersion, nasFloor1TBClientVersion, nasServedCopyClientVersion, nasDeliveryServeClientVersion, nasRangeResumeClientVersion, nasReceiptRecoveryClientVersion, nasDayAccountedClientVersion, nasServeCheckClientVersion, nasStallTraceClientVersion, nasDirtyIndexClientVersion:
		return true
	default:
		return nasReceiptOnlyCopyVersion(version)
	}
}

func nasRequestWorkVersion(r *http.Request, purpose nasConnectionPurpose) (string, bool) {
	values := r.Header.Values("User-Agent")
	if len(values) != 1 {
		return "", false
	}
	version, ok := strings.CutPrefix(values[0], "stoarama-nas-pull/")
	if !ok {
		return "", false
	}
	switch purpose {
	case nasConnectionCleanup:
		return version, nasCleanupSupportsExecution(version)
	case nasConnectionCopy:
		return version, nasCopySupportsVersion(version)
	case nasConnectionProof:
		return version, nasClientSupportsStitchProof(version)
	case nasConnectionInventory:
		return version, slices.Contains(nasDayInventoryVersions, version)
	default:
		return "", false
	}
}

// The request identity closes the restart-before-heartbeat gap. Matching the
// stored version uses the existing indexed connection lookup, without another
// query or row lock. Existing lane-specific freshness and session guards remain.
func (s *Server) nasConnection(ctx context.Context, w http.ResponseWriter, r *http.Request, purpose nasConnectionPurpose) (int64, bool) {
	principal, ok := accountPrincipalFromContext(r.Context())
	if !ok {
		util.WriteError(w, http.StatusUnauthorized, "unauthorized")
		return 0, false
	}
	if principal.APIKeyID == nil {
		util.WriteError(w, http.StatusForbidden, "operation requires a NAS pull key")
		return 0, false
	}
	query := `SELECT id FROM connections WHERE api_key_id=$1 AND account_id=$2 AND kind='nas_pull'`
	args := []any{*principal.APIKeyID, principal.AccountID}
	if purpose != nasConnectionMetadata {
		version, admitted := nasRequestWorkVersion(r, purpose)
		if !admitted {
			util.WriteError(w, http.StatusConflict, "reviewed NAS client release required")
			return 0, false
		}
		query += ` AND client_version=$3`
		args = append(args, version)
	}
	var connectionID int64
	err := s.pool.QueryRow(ctx, query, args...).Scan(&connectionID)
	if errors.Is(err, pgx.ErrNoRows) {
		util.WriteError(w, http.StatusForbidden, "no connection for this key")
		return 0, false
	}
	if err != nil {
		util.WriteError(w, http.StatusInternalServerError, "load restore connection failed")
		return 0, false
	}
	return connectionID, true
}
