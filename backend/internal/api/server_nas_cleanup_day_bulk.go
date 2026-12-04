package api

import (
	"context"
	"net/http"
	"time"

	"github.com/daydemir/stoarama/backend/internal/util"
)

const (
	nasCleanupDayOperatorBudget        = 8 * time.Minute
	nasCleanupDayNameSizeResourceBlock = "Keep Everything name-size resources not ready; retry after fresh NAS telemetry"
)

// Admission and enable check every unit in one transaction. Their response
// needs a longer write deadline than ordinary requests. Keep a shorter
// transaction context and leave time for the response; the operator must
// still reconcile an ambiguous commit by exact plan identity, never retry it.
func nasCleanupDayOperatorDeadline(next http.HandlerFunc) http.HandlerFunc {
	return nasCleanupDayDeadline(next, nasCleanupDayOperatorBudget, 30*time.Second)
}

func nasCleanupDayDeadline(next http.HandlerFunc, budget, margin time.Duration) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		ctx, cancel := context.WithTimeout(r.Context(), budget)
		defer cancel()
		deadline, _ := ctx.Deadline()
		rc := http.NewResponseController(w)
		if err := rc.SetWriteDeadline(deadline.Add(margin)); err != nil {
			util.WriteError(w, http.StatusServiceUnavailable, "day cleanup operator deadline unavailable")
			return
		}
		next(w, r.WithContext(ctx))
	}
}

// The previously reviewed operator floor now also guards each typed raw
// name-size permit. Stale or missing storage proof defers the next permit in
// the enabled plan, not a refusal/expiry/re-approval of pending units. Take
// the row lock through permit commit so a heartbeat cannot replace the proof.
func cleanupDayNameSizeResources(ctx context.Context, q cleanupDayQuerier, cid int64, version string, lock bool) (bool, error) {
	var ready bool
	sql := `SELECT coalesce(
 client_version=$2 AND nas_storage_client_version=$2
 AND nas_host_reported_at<=clock_timestamp() AND nas_host_reported_at>clock_timestamp()-interval '180 seconds'
 AND nas_storage_budget_at<=clock_timestamp() AND nas_storage_budget_at>clock_timestamp()-interval '180 seconds'
 AND (nas_host->>'cpu_count')::int=8 AND (nas_host->>'load1')::double precision>=0 AND (nas_host->>'load1')::double precision<12
 AND (nas_host->>'mem_available_bytes')::bigint>=402653184 AND nas_storage_free_bytes>=1300000000000,false)
 FROM connections WHERE id=$1`
	if lock {
		sql += " FOR SHARE"
	}
	err := q.QueryRow(ctx, sql, cid, version).Scan(&ready)
	return ready, err
}
