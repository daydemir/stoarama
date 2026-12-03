package main

import (
	"context"
	"errors"
	"os"
	"time"

	"github.com/jackc/pgx/v5"
)

// wireDeleteGuard is the single live admission at the remaining provider
// DELETE boundary. It holds the same transaction lock as the existing
// writer/retirement fences through the wire call. The reviewed offline
// protection export still classifies plans, but cannot guarantee that a
// survivor hasn't been added since export.
type wireDeleteGuard func(context.Context, string, []string, func(context.Context) error) error

const wireDeleteTimeout = 30 * time.Second

func r2PruneLiveWireGuard(ctx context.Context, bucket string, keys []string, send func(context.Context) error) error {
	// Only the existing same-host PG* environment, never a DSN argument or
	// fallback DB. Missing configuration is a refusal, not a legacy route.
	if os.Getenv("PGHOST") == "" || os.Getenv("PGDATABASE") == "" || os.Getenv("PGUSER") == "" {
		return errors.New("direct R2 delete requires existing PG environment for live survivor admission")
	}
	ctx, cancel := context.WithTimeout(ctx, wireDeleteTimeout)
	defer cancel()
	conn, err := pgx.Connect(ctx, "")
	if err != nil {
		return errors.New("direct R2 delete survivor database unavailable")
	}
	defer conn.Close(context.Background())
	tx, err := conn.BeginTx(ctx, pgx.TxOptions{IsoLevel: pgx.ReadCommitted, AccessMode: pgx.ReadOnly})
	if err != nil {
		return errors.New("direct R2 delete survivor transaction unavailable")
	}
	defer tx.Rollback(context.Background())
	if err := r2PruneCheckWireFence(ctx, tx, bucket, keys); err != nil {
		return err
	}
	// A failed wire call is never retried. The existing writer fence's
	// activation/drain guard still governs any subsequent survivor admission.
	return send(ctx)
}

func r2PruneCheckWireFence(ctx context.Context, tx pgx.Tx, bucket string, keys []string) error {
	// This existing function takes the shared writer-transition lock and
	// refuses every unmanaged wire operation while the writer fence is
	// active. KE raw survivor admission requires that fence already drained,
	// and the existing permanent reservation prevents its removal.
	if _, err := tx.Exec(ctx, "SELECT r2_retirement_admit_writer()"); err != nil {
		return errors.New("direct R2 delete blocked by live writer fence")
	}
	// Confirm this database is the one with the exact, closed reviewed repair
	// scope already required by the existing export. Do not accept an empty
	// or uninitialised database as proof that no survivor reservations exist.
	var exact bool
	if err := tx.QueryRow(ctx, `SELECT NOT pg_is_in_recovery() AND $1='stoarama' AND repair_recovery_manifest_pin()=$2
 AND (SELECT count(*) FROM repair_recovery_scope WHERE bucket=$1)=$3
 AND EXISTS(SELECT 1 FROM repair_recovery_closed)
 AND NOT EXISTS(SELECT 1 FROM r2_retirement_writer_operations WHERE repair_recovery_scope_id IS NOT NULL AND completed_at IS NULL)
 AND EXISTS(SELECT 1 FROM information_schema.columns WHERE table_name='storage_survivor_reservations' AND column_name='nas_ke_raw'
 AND table_schema=ANY(current_schemas(false)))`, bucket, repairManifestSHA, repairScopeCount).Scan(&exact); err != nil || !exact {
		return errors.New("direct R2 delete live reviewed protection scope unavailable")
	}
	// This is the existing exact-key survivor write guard shared by all
	// supported R2 writers. No KE flag, policy pick or stale export can
	// override it. One refusal stops the whole wire batch.
	if _, err := tx.Exec(ctx, `SELECT storage_survivor_guard_r2_write($1,k) FROM unnest($2::text[]) k`, bucket, keys); err != nil {
		return errors.New("direct R2 delete blocked by live survivor protection")
	}
	return nil
}
