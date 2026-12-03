package api

import (
	"context"
	"errors"
	"strings"
	"testing"
	"time"

	"github.com/jackc/pgx/v5/pgconn"
	"github.com/jackc/pgx/v5/pgxpool"
)

const survivorR2Fixture = `INSERT INTO storage_survivor_reservations
 (store,bucket,endpoint_sha256,location,source_kind,source_id,size_bytes,sha256,etag,manifest_sha256)
 VALUES('r2','fixture',repeat('a',64),$1,'raw',100,20,repeat('b',64),'fixture-etag',repeat('c',64))`
const survivorNASFixture = `INSERT INTO storage_survivor_reservations
 (store,connection_id,location,source_kind,source_id,size_bytes,sha256,manifest_sha256)
 VALUES('nas',13,'fixture/clip.mp4','raw',100,20,repeat('b',64),repeat('c',64))`
const survivorR2RetirementFixture = `INSERT INTO r2_retirement_reservations
 (kind,source_id,bucket,object_key,size_bytes,sha256,manifest_sha256)
 VALUES('raw',$1,'fixture',$2,20,repeat('b',64),repeat('c',64))`

func survivorRequireRefusal(t *testing.T, err error, message string) {
	t.Helper()
	if err == nil || !strings.Contains(err.Error(), message) {
		t.Fatalf("wanted refusal %q, got %v", message, err)
	}
}

func survivorRequireBusy(t *testing.T, err error) {
	t.Helper()
	var pgErr *pgconn.PgError
	if !errors.As(err, &pgErr) || pgErr.Code != "55P03" {
		t.Fatalf("wanted lock refusal 55P03, got %v", err)
	}
}

func survivorFixtureFence(t *testing.T, pool *pgxpool.Pool) {
	t.Helper()
	// The local fixture simulates passage of the existing provider drain floor;
	// it does not model or prove an external accepted request has completed.
	if _, err := pool.Exec(context.Background(), `INSERT INTO r2_retirement_writer_fences(bucket,endpoint_sha256) VALUES('fixture',repeat('a',64));
 ALTER TABLE r2_retirement_writer_fences DISABLE TRIGGER r2_writer_fence_transition;
 UPDATE r2_retirement_writer_fences SET drain_not_before=now()-interval '1 day';
 ALTER TABLE r2_retirement_writer_fences ENABLE TRIGGER r2_writer_fence_transition`); err != nil {
		t.Fatal(err)
	}
}

func TestStorageSurvivorR2Interlock(t *testing.T) {
	pool := dayTestPool(t) // actual full migration chain, disposable PostgreSQL
	ctx := context.Background()
	_, err := pool.Exec(ctx, survivorR2Fixture, "raw/protected")
	survivorRequireRefusal(t, err, "writer fence has not drained")
	survivorFixtureFence(t, pool)
	_, err = pool.Exec(ctx, strings.Replace(survivorR2Fixture, "repeat('a',64)", "repeat('d',64)", 1), "raw/wrong-endpoint")
	survivorRequireRefusal(t, err, "writer fence has not drained")
	_, err = pool.Exec(ctx, survivorR2Fixture, "raw/../invalid")
	survivorRequireRefusal(t, err, "check constraint")
	_, err = pool.Exec(ctx, survivorR2Fixture, "stitch-staging/fixture/clip.mp4")
	survivorRequireRefusal(t, err, "check constraint")

	// Existing shared-lock ledger path is the real 0223/0225 trigger, not a
	// simulated reservation callback. Each direction must refuse while busy.
	writer, err := pool.Begin(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer writer.Rollback(ctx)
	if _, err = writer.Exec(ctx, survivorR2RetirementFixture, 101, "raw/busy"); err != nil {
		t.Fatal(err)
	}
	_, err = pool.Exec(ctx, survivorR2Fixture, "raw/busy")
	survivorRequireBusy(t, err)
	if err = writer.Commit(ctx); err != nil {
		t.Fatal(err)
	}
	_, err = pool.Exec(ctx, survivorR2Fixture, "raw/busy")
	survivorRequireRefusal(t, err, "conflicts with R2 retirement history")

	hold, err := pool.Begin(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer hold.Rollback(ctx)
	if _, err = hold.Exec(ctx, survivorR2Fixture, "raw/protected"); err != nil {
		t.Fatal(err)
	}
	_, err = pool.Exec(ctx, survivorR2RetirementFixture, 102, "raw/protected")
	survivorRequireBusy(t, err)
	_, err = pool.Exec(ctx, `DELETE FROM r2_retirement_writer_fences`)
	survivorRequireBusy(t, err)
	if err = hold.Commit(ctx); err != nil {
		t.Fatal(err)
	}
	_, err = pool.Exec(ctx, survivorR2RetirementFixture, 102, "raw/protected")
	survivorRequireRefusal(t, err, "active R2 survivor protection")
	_, err = pool.Exec(ctx, strings.Replace(survivorR2Fixture, "repeat('b',64)", "repeat('d',64)", 1), "raw/protected")
	survivorRequireRefusal(t, err, "duplicate key")
	if _, err = pool.Exec(ctx, survivorR2RetirementFixture, 103, "raw/unrelated"); err != nil {
		t.Fatalf("unrelated retirement ledger refused: %v", err)
	}
	// Guard is attached to every existing 0223/0225 ledger table.
	var tables int
	if err = pool.QueryRow(ctx, `SELECT count(*) FROM pg_trigger WHERE NOT tgisinternal AND tgname='r2_stitch_input_hold_guard'
 AND tgrelid IN (SELECT oid FROM pg_class WHERE relnamespace=current_schema()::regnamespace)`).Scan(&tables); err != nil || tables != 8 {
		t.Fatalf("guard coverage %d, %v", tables, err)
	}
	for _, sql := range []string{"UPDATE storage_survivor_reservations SET created_at=now()-interval '100 days'", "DELETE FROM storage_survivor_reservations", "TRUNCATE storage_survivor_reservations"} {
		_, err = pool.Exec(ctx, sql)
		survivorRequireRefusal(t, err, "requires explicit reconciliation")
	}
	_, err = pool.Exec(ctx, `DELETE FROM r2_retirement_writer_fences`)
	survivorRequireRefusal(t, err, "prevents writer fence release")
	_, err = pool.Exec(ctx, `TRUNCATE r2_retirement_writer_fences`)
	survivorRequireRefusal(t, err, "R2 stitch evidence is durable")
}

func TestStorageSurvivorNoHoldCatalogUpdate(t *testing.T) {
	pool, exec, clip := dayFixture(t)
	ctx := context.Background()
	at := dayAt("2026-09-12", "103000")
	clip(1, "2026-09-12", "103000", 20, at, at.Add(time.Minute))
	lock, err := pool.Begin(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer lock.Rollback(ctx)
	if _, err = lock.Exec(ctx, `SELECT pg_advisory_xact_lock(nas_stitch_r2_hold_lock('fixture','obj-1'))`); err != nil {
		t.Fatal(err)
	}
	// Regression from the discarded 0274 draft: unrelated endpoint metadata
	// must not contend on a per-key advisory lock when no survivor exists.
	exec(`UPDATE recording_clips SET endpoint='https://other.example.test' WHERE id=1`)
}

func survivorNASFixturePlans(t *testing.T, pool *pgxpool.Pool) {
	t.Helper()
	if _, err := pool.Exec(context.Background(), `INSERT INTO nas_cleanup_plans(id,account_id,connection_id,label,report_sha256,manifest,plan_sha256,mode)
 VALUES(80,47,13,'survivor-fixture-file',repeat('d',64),'[{"kind":"raw","source_id":100,"relative_path":"fixture/clip.mp4","object_key":"raw/fixture","size_bytes":20}]',repeat('e',64),'dry_run');
 INSERT INTO nas_cleanup_items(id,plan_id,ordinal) VALUES(800,80,1);
 INSERT INTO nas_cleanup_day_plans(id,account_id,connection_id,label,policy_sha256,plan_sha256,units,files,bytes)
 VALUES(81,47,13,'survivor-fixture-day','bcc670a34024c2f8e2ba3df2566397f370d03e93ff33a7bb828c4b83eb123393',repeat('f',64),1,1,20);
 INSERT INTO nas_cleanup_day_units(id,plan_id,ordinal,stream_id,relative_dir,local_date,files,bytes)
 VALUES(801,81,1,3,'fixture','2026-09-12',1,20)`); err != nil {
		t.Fatal(err)
	}
}

const survivorFilePermitSQL = `UPDATE nas_cleanup_items SET state='delete_issued',delete_ever_issued=true,attempt=1,proof_sha256=repeat('a',64),permit_expires_at=now()-interval '1 hour' WHERE id=800`
const survivorDayPermitSQL = `UPDATE nas_cleanup_day_units SET state='permitted',attempt=1,permit_token_sha256=repeat('a',64),permit_expires_at=now()-interval '1 hour' WHERE id=801`

func TestStorageSurvivorNASInterlock(t *testing.T) {
	pool, exec, _ := dayFixture(t)
	ctx := context.Background()
	survivorNASFixturePlans(t, pool)
	_, err := pool.Exec(ctx, survivorNASFixture)
	survivorRequireRefusal(t, err, "maintenance fence is not active")
	// A previously admitted permit owns the maintenance singleton's shared
	// row lock. The exclusive transition cannot silently overtake it.
	permit, err := pool.Begin(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer permit.Rollback(ctx)
	if _, err = permit.Exec(ctx, survivorFilePermitSQL); err != nil {
		t.Fatal(err)
	}
	blocked, err := pool.Begin(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer blocked.Rollback(ctx)
	if _, err = blocked.Exec(ctx, `SET LOCAL lock_timeout='100ms'`); err != nil {
		t.Fatal(err)
	}
	_, err = blocked.Exec(ctx, `UPDATE nas_cleanup_maintenance SET active=true WHERE singleton`)
	survivorRequireBusy(t, err)
	if err = blocked.Rollback(ctx); err != nil {
		t.Fatal(err)
	}
	if err = permit.Rollback(ctx); err != nil {
		t.Fatal(err)
	}
	exec(`UPDATE nas_cleanup_maintenance SET active=true,reason='fixture',started_at=now() WHERE singleton`)

	hold, err := pool.Begin(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer hold.Rollback(ctx)
	if _, err = hold.Exec(ctx, survivorNASFixture); err != nil {
		t.Fatal(err)
	}
	_, err = pool.Exec(ctx, survivorFilePermitSQL)
	survivorRequireBusy(t, err)
	if err = hold.Commit(ctx); err != nil {
		t.Fatal(err)
	}
	for _, sql := range []string{survivorFilePermitSQL, survivorDayPermitSQL,
		`UPDATE nas_cleanup_items SET delete_ever_issued=true WHERE id=800`} {
		_, err = pool.Exec(ctx, sql)
		survivorRequireRefusal(t, err, "protection or maintenance forbids new permit")
	}
	_, err = pool.Exec(ctx, `UPDATE nas_cleanup_maintenance SET active=false,reason='',started_at=NULL WHERE singleton`)
	survivorRequireRefusal(t, err, "prevents maintenance fence release")
	_, err = pool.Exec(ctx, `TRUNCATE nas_cleanup_maintenance`)
	survivorRequireRefusal(t, err, "prevents maintenance fence release")
	_, err = pool.Exec(ctx, `TRUNCATE nas_cleanup_day_units`)
	survivorRequireRefusal(t, err, "foreign key constraint")
	// FK references now refuse a bare truncate before its original audit
	// trigger. Cascade must still refuse via one of the immutable history guards.
	_, err = pool.Exec(ctx, `TRUNCATE nas_cleanup_day_units CASCADE`)
	if err == nil || (!strings.Contains(err.Error(), "cleanup audit is immutable") &&
		!strings.Contains(err.Error(), "NAS day removal proof is append-only")) {
		t.Fatalf("cascade could truncate audit: %v", err)
	}
	_, err = pool.Exec(ctx, `TRUNCATE nas_cleanup_day_removals`)
	survivorRequireRefusal(t, err, "NAS day removal proof is append-only")
	// Non-authorizing observations and receipt state may still be recorded.
	exec(`UPDATE nas_cleanup_items SET state='would_delete' WHERE id=800`)
}

func TestStorageSurvivorNASUnresolvedPermits(t *testing.T) {
	for _, scenario := range []struct{ name, permit, after string }{
		{"expired file", survivorFilePermitSQL, ""},
		{"retired expired day", survivorDayPermitSQL, `UPDATE nas_cleanup_day_units SET state='retired' WHERE id=801`},
		{"current receipt with older attempt missing", survivorDayPermitSQL, `UPDATE nas_cleanup_day_units SET attempt=2,permit_token_sha256=repeat('b',64),permit_expires_at=now()-interval '1 minute' WHERE id=801;
 UPDATE nas_cleanup_day_units SET state='client_refused',receipts='[{"attempt":2,"outcome":"refused","media_files":0,"media_bytes":0,"sidecar_files":0,"sidecar_bytes":0,"remaining_files":1,"refusal":"fixture","client_version":"fixture"}]',permit_expires_at=NULL WHERE id=801`},
		{"duplicate receipt attempt", survivorDayPermitSQL, `UPDATE nas_cleanup_day_units SET attempt=2,permit_token_sha256=repeat('b',64),permit_expires_at=now()-interval '1 minute' WHERE id=801;
 UPDATE nas_cleanup_day_units SET state='deleted',receipts='[{"attempt":2,"outcome":"deleted"},{"attempt":2,"outcome":"deleted"}]',permit_expires_at=NULL WHERE id=801`},
		{"malformed receipt with correct attempt", survivorDayPermitSQL, `UPDATE nas_cleanup_day_units SET state='client_refused',receipts='[{"attempt":1,"outcome":"refused"}]',permit_expires_at=NULL WHERE id=801`},
	} {
		t.Run(scenario.name, func(t *testing.T) {
			pool, exec, _ := dayFixture(t)
			ctx := context.Background()
			survivorNASFixturePlans(t, pool)
			exec(scenario.permit)
			if scenario.after != "" {
				exec(scenario.after)
			}
			exec(`UPDATE nas_cleanup_maintenance SET active=true,reason='fixture',started_at=now() WHERE singleton`)
			_, err := pool.Exec(ctx, survivorNASFixture)
			survivorRequireRefusal(t, err, "deletion authority has not reconciled")
		})
	}
}

func TestStorageSurvivorNASIndependentAuthorityEvidence(t *testing.T) {
	pool, exec, _ := dayFixture(t)
	ctx := context.Background()
	survivorNASFixturePlans(t, pool)
	malformed := strings.Replace(survivorFilePermitSQL, "delete_ever_issued=true", "delete_ever_issued=false", 1)
	_, err := pool.Exec(ctx, malformed)
	survivorRequireRefusal(t, err, "contradicts durable issuance flag")
	// Only the newly introduced trigger is disabled in this disposable fixture
	// to model a schema-legal historical authority recorded before this change.
	exec(`ALTER TABLE nas_cleanup_items DISABLE TRIGGER nas_survivor_file_permit_guard; ` + malformed + `; ALTER TABLE nas_cleanup_items ENABLE TRIGGER nas_survivor_file_permit_guard`)
	exec(`UPDATE nas_cleanup_maintenance SET active=true,reason='fixture',started_at=now() WHERE singleton`)
	_, err = pool.Exec(ctx, survivorNASFixture)
	survivorRequireRefusal(t, err, "deletion authority has not reconciled")
}

func TestStorageSurvivorNASLeaseOnlyUnverified(t *testing.T) {
	pool, exec, _ := dayFixture(t)
	survivorNASFixturePlans(t, pool)
	// Attempts also count lease-only observations. This is not issuance.
	exec(`UPDATE nas_cleanup_items SET state='unverified',attempt=1 WHERE id=800`)
	exec(`UPDATE nas_cleanup_maintenance SET active=true,reason='fixture',started_at=now() WHERE singleton`)
	if _, err := pool.Exec(context.Background(), survivorNASFixture); err != nil {
		t.Fatalf("lease-only uncertainty incorrectly treated as permit authority: %v", err)
	}
}

func TestStorageSurvivorNASLegacyReceiptOnlyAuthority(t *testing.T) {
	for _, outcome := range []string{"unverified", "deleted"} {
		t.Run(outcome, func(t *testing.T) {
			pool, exec, _ := dayFixture(t)
			ctx := context.Background()
			survivorNASFixturePlans(t, pool)
			// Pre-expiry historical schemas could contain issued state without the
			// current flag. Preserve a late receipt rather than mistaking that
			// history for an ordinary lease or preventing reconciliation.
			exec(`ALTER TABLE nas_cleanup_items DISABLE TRIGGER nas_survivor_file_permit_guard;
 UPDATE nas_cleanup_items SET state='delete_issued',attempt=1,proof_sha256=repeat('a',64) WHERE id=800;
 ALTER TABLE nas_cleanup_items ENABLE TRIGGER nas_survivor_file_permit_guard`)
			receipt, err := pool.Begin(ctx)
			if err != nil {
				t.Fatal(err)
			}
			defer receipt.Rollback(ctx)
			if err = cleanupReceiptFence(ctx, receipt, 13, []int64{800}); err != nil {
				t.Fatal(err)
			}
			_, _, _, err = cleanupApplyReceipt(ctx, receipt, 13, 800, cleanupReceipt{Attempt: 1, PlanSHA: strings.Repeat("e", 64), ProofSHA: strings.Repeat("a", 64), Outcome: outcome})
			if err != nil {
				t.Fatal(err)
			}
			if err = receipt.Commit(ctx); err != nil {
				t.Fatal(err)
			}
			var recorded bool
			if err = pool.QueryRow(ctx, `SELECT state=$1 AND NOT delete_ever_issued AND permit_expires_at IS NULL AND outcome ? 'proof_sha256' FROM nas_cleanup_items WHERE id=800`, outcome).Scan(&recorded); err != nil || !recorded {
				t.Fatalf("legacy receipt history not reproduced: %v %v", recorded, err)
			}
			exec(`UPDATE nas_cleanup_maintenance SET active=true,reason='fixture',started_at=now() WHERE singleton`)
			_, err = pool.Exec(ctx, survivorNASFixture)
			survivorRequireRefusal(t, err, "deletion authority has not reconciled")
		})
	}
}

func TestStorageSurvivorNASFileReceiptHistory(t *testing.T) {
	for _, tc := range []struct {
		name, state, outcome string
		allowed              bool
	}{
		{"missing receipt", "deleted", `NULL`, false},
		{"wrong proof", "deleted", `jsonb_build_object('attempt',1,'plan_sha256',repeat('e',64),'proof_sha256',repeat('f',64),'outcome','deleted')`, false},
		{"exact deleted", "deleted", `jsonb_build_object('attempt',1,'plan_sha256',repeat('e',64),'proof_sha256',repeat('a',64),'outcome','deleted')`, true},
		{"exact certified refusal", "keep", `jsonb_build_object('attempt',1,'plan_sha256',repeat('e',64),'proof_sha256',repeat('a',64),'outcome','unverified','refusal_protocol',1,'unlink_attempted',false,'refusal_reason','deadline_exceeded')`, true},
		{"legacy refusal", "keep", `jsonb_build_object('attempt',1,'plan_sha256',repeat('e',64),'proof_sha256',repeat('a',64),'outcome','unverified','unlink_attempted',false,'refusal_reason','deadline_exceeded')`, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			pool, exec, _ := dayFixture(t)
			survivorNASFixturePlans(t, pool)
			exec(survivorFilePermitSQL)
			exec(`UPDATE nas_cleanup_items SET state=$1,proof_sha256=repeat('a',64),outcome=`+tc.outcome+` WHERE id=800`, tc.state)
			exec(`UPDATE nas_cleanup_maintenance SET active=true,reason='fixture',started_at=now() WHERE singleton`)
			_, err := pool.Exec(context.Background(), survivorNASFixture)
			if tc.allowed {
				if err != nil {
					t.Fatal(err)
				}
			} else {
				survivorRequireRefusal(t, err, "deletion authority has not reconciled")
			}
		})
	}
}

func TestStorageSurvivorNASContradictoryReceiptRace(t *testing.T) {
	pool, exec, _ := dayFixture(t)
	ctx := context.Background()
	survivorNASFixturePlans(t, pool)
	exec(survivorFilePermitSQL)
	exec(`UPDATE nas_cleanup_items SET state='keep',outcome=jsonb_build_object('attempt',1,'plan_sha256',repeat('e',64),'proof_sha256',repeat('a',64),'outcome','unverified','refusal_protocol',1,'unlink_attempted',false,'refusal_reason','deadline_exceeded') WHERE id=800`)
	exec(`UPDATE nas_cleanup_maintenance SET active=true,reason='fixture',started_at=now() WHERE singleton`)
	// Use the real receipt lock/admission and receipt mutation path, not
	// merely a synthetic row lock, to reproduce the old MVCC race.
	receipt, err := pool.Begin(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer receipt.Rollback(ctx)
	if err = cleanupReceiptFence(ctx, receipt, 13, []int64{800}); err != nil {
		t.Fatal(err)
	}
	attempted := true
	_, _, _, err = cleanupApplyReceipt(ctx, receipt, 13, 800, cleanupReceipt{Attempt: 1, PlanSHA: strings.Repeat("e", 64), ProofSHA: strings.Repeat("a", 64), Outcome: "unverified", UnlinkAttempted: &attempted})
	if err != nil {
		t.Fatal(err)
	}
	_, err = pool.Exec(ctx, survivorNASFixture)
	survivorRequireBusy(t, err)
	if err = receipt.Commit(ctx); err != nil {
		t.Fatal(err)
	}
	var state string
	if err = pool.QueryRow(ctx, `SELECT state FROM nas_cleanup_items WHERE id=800`).Scan(&state); err != nil || state != "unverified" {
		t.Fatalf("contradiction should persist as unverified: %q %v", state, err)
	}
	_, err = pool.Exec(ctx, survivorNASFixture)
	survivorRequireRefusal(t, err, "deletion authority has not reconciled")
}

func TestStorageSurvivorNASMissingHistory(t *testing.T) {
	for _, tc := range []struct{ name, sql string }{
		{"day unit", `INSERT INTO nas_cleanup_day_plans(id,account_id,connection_id,label,policy_sha256,plan_sha256,units,files,bytes)
 VALUES(82,47,13,'survivor-missing-day','bcc670a34024c2f8e2ba3df2566397f370d03e93ff33a7bb828c4b83eb123393',repeat('e',64),1,1,20)`},
		{"file item", `INSERT INTO nas_cleanup_plans(id,account_id,connection_id,label,report_sha256,manifest,plan_sha256,mode)
 VALUES(82,47,13,'survivor-missing-file',repeat('d',64),'[{"kind":"raw","source_id":100,"relative_path":"fixture/clip.mp4","object_key":"raw/fixture","size_bytes":20}]',repeat('e',64),'dry_run')`},
	} {
		t.Run(tc.name, func(t *testing.T) {
			pool, exec, _ := dayFixture(t)
			// A declared unit or item missing from history cannot prove no authority.
			exec(tc.sql)
			exec(`UPDATE nas_cleanup_maintenance SET active=true,reason='fixture',started_at=now() WHERE singleton`)
			_, err := pool.Exec(context.Background(), survivorNASFixture)
			survivorRequireRefusal(t, err, "deletion authority has not reconciled")
		})
	}
}

func TestStorageSurvivorNASReconciledDayHistory(t *testing.T) {
	pool, exec, _ := dayFixture(t)
	ctx := context.Background()
	survivorNASFixturePlans(t, pool)
	exec(survivorDayPermitSQL)
	exec(`UPDATE nas_cleanup_day_units SET state='pending',receipts='[{"attempt":1,"outcome":"partial","media_files":0,"media_bytes":0,"sidecar_files":0,"sidecar_bytes":0,"remaining_files":1,"refusal":"fixture","client_version":"fixture"}]',permit_expires_at=NULL WHERE id=801;
 UPDATE nas_cleanup_day_units SET state='permitted',attempt=2,permit_token_sha256=repeat('b',64),permit_expires_at=now()+interval '1 minute' WHERE id=801;
 UPDATE nas_cleanup_day_units SET state='deleted',receipts=receipts||'[{"attempt":2,"outcome":"deleted","media_files":1,"media_bytes":20,"sidecar_files":0,"sidecar_bytes":0,"remaining_files":0,"refusal":"","client_version":"fixture"}]',permit_expires_at=NULL WHERE id=801`)
	exec(`UPDATE nas_cleanup_maintenance SET active=true,reason='fixture',started_at=now() WHERE singleton`)
	if _, err := pool.Exec(ctx, survivorNASFixture); err != nil {
		t.Fatalf("complete database receipt history refused: %v", err)
	}
}

func TestStorageSurvivorNASAccountedDayHistory(t *testing.T) {
	pool, exec, _ := dayFixture(t)
	ctx := context.Background()
	survivorNASFixturePlans(t, pool)
	exec(strings.Replace(survivorDayPermitSQL, "WHERE id=801", `,permit_entries='[{"name":"clip.mp4","size_bytes":20,"sidecar":false}]' WHERE id=801`, 1))
	receipt := `[{"attempt":1,"outcome":"partial","media_files":0,"media_bytes":0,"sidecar_files":1,"sidecar_bytes":2,"remaining_files":1,"refusal":"","client_version":"r2-copy-v8-day-accounted","removed":[{"name":"clip.mp4.stoarama.json","size_bytes":2,"sidecar":true}],"remaining":[{"name":"clip.mp4","size_bytes":20,"sidecar":false}]}]`
	_, err := pool.Exec(ctx, `UPDATE nas_cleanup_day_units SET state='accounted',receipts=$1::jsonb,permit_expires_at=NULL WHERE id=801`, receipt)
	survivorRequireRefusal(t, err, "identity and receipts are append-only")
	exec(`INSERT INTO nas_cleanup_day_removals(unit_id,attempt,connection_id,relative_path,size_bytes,sidecar) VALUES (801,1,13,'fixture/clip.mp4.stoarama.json',2,true)`)
	absent := func(path string, size int64) bool {
		var found bool
		if err := pool.QueryRow(ctx, `SELECT nas_cleanup_day_receipted_absent(13,$1,$2,NULL)`, path, size).Scan(&found); err != nil {
			t.Fatal(err)
		}
		return found
	}
	if absent("fixture/clip.mp4.stoarama.json", 2) {
		t.Fatal("unfinalized removal became absence")
	}
	tx, err := pool.Begin(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer tx.Rollback(ctx)
	if _, err = tx.Exec(ctx, `UPDATE nas_cleanup_day_units SET state='accounted',receipts=$1::jsonb,permit_expires_at=NULL WHERE id=801`, receipt); err != nil {
		t.Fatal(err)
	}
	extra := `INSERT INTO nas_cleanup_day_removals(unit_id,attempt,connection_id,relative_path,size_bytes,sidecar) VALUES (801,1,13,'fixture/clip.mp4',20,false)`
	race, err := pool.Begin(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer race.Rollback(ctx)
	if _, err = race.Exec(ctx, `SET LOCAL lock_timeout='100ms'`); err != nil {
		t.Fatal(err)
	}
	_, err = race.Exec(ctx, extra)
	survivorRequireBusy(t, err)
	if err = race.Rollback(ctx); err != nil {
		t.Fatal(err)
	}
	if err = tx.Commit(ctx); err != nil {
		t.Fatal(err)
	}
	_, err = pool.Exec(ctx, extra)
	survivorRequireRefusal(t, err, "bound to the current permit")
	if !absent("fixture/clip.mp4.stoarama.json", 2) || absent("fixture/clip.mp4", 20) {
		t.Fatal("exact finalized sidecar/remaining media scope differs")
	}
	exec(`UPDATE nas_cleanup_maintenance SET active=true,reason='fixture',started_at=now() WHERE singleton`)
	if _, err = pool.Exec(ctx, survivorNASFixture); err != nil {
		t.Fatalf("exact accounted history refused: %v", err)
	}
}
