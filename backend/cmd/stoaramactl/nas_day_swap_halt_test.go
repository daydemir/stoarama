package main

import (
	"context"
	"testing"

	"github.com/daydemir/stoarama/backend/internal/db"
)

// A lift is one audited, append-only row per halt; it reopens the swap lane.
func TestNASDaySwapHaltLiftIsAuditedAndAppendOnly(t *testing.T) {
	pool := joinedPurgeTestPool(t, "nas_day_swap_halt")
	ctx := context.Background()
	if err := db.MigrateUp(ctx, pool, joinedPurgeMigrationsDir()); err != nil {
		t.Fatal(err)
	}
	exec := func(sql string, args ...any) {
		t.Helper()
		if _, err := pool.Exec(ctx, sql, args...); err != nil {
			t.Fatal(err)
		}
	}
	exec(`INSERT INTO accounts(id,email) VALUES(47,'halt@example.invalid')`)
	exec(`INSERT INTO account_api_keys(id,account_id,key_prefix,secret_hash) VALUES(47,47,'fixture-key','fixture-key')`)
	exec(`INSERT INTO connections(id,account_id,kind,api_key_id) VALUES(13,47,'nas_pull',47)`)
	exec(`INSERT INTO nas_cleanup_day_plans(id,account_id,connection_id,label,policy_sha256,plan_sha256,units,files,bytes,gss_index_sha256)
 SELECT 1,47,13,'kswap-halt',(regexp_match(pg_get_constraintdef(oid),'[0-9a-f]{64}'))[1],repeat('b',64),1,1,1,''
 FROM pg_constraint WHERE conrelid='nas_cleanup_day_plans'::regclass AND conname='nas_cleanup_day_plans_policy_sha256_check'`)
	exec(`INSERT INTO nas_cleanup_day_units(id,plan_id,ordinal,stream_id,relative_dir,local_date,files,bytes,state,refusal)
 VALUES(5,1,1,3,'fixture/day','2026-09-25',1,1,'refused','fixture mismatch')`)
	exec(`INSERT INTO nas_cleanup_day_swap_halts(unit_id,refusal) VALUES(5,'fixture mismatch')`)
	halted := func() *int64 {
		t.Helper()
		var h *int64
		if err := pool.QueryRow(ctx, `SELECT nas_cleanup_day_swap_halted(13)`).Scan(&h); err != nil {
			t.Fatal(err)
		}
		return h
	}
	if h := halted(); h == nil || *h != 5 {
		t.Fatalf("the swap lane is not halted at unit 5: %v", h)
	}
	for _, c := range []struct {
		unit             int64
		operator, reason string
	}{{5, "", "reviewed"}, {5, "deniz", " "}, {6, "deniz", "no such halt"}} {
		if err := nasDaySwapHaltLift(ctx, pool, c.unit, c.operator, c.reason); err == nil {
			t.Fatalf("lift %+v was accepted", c)
		}
	}
	if halted() == nil {
		t.Fatal("a refused lift reopened the swap lane")
	}
	if err := nasDaySwapHaltLift(ctx, pool, 5, "mooney", "cover re-acked at its exact size"); err != nil {
		t.Fatal(err)
	}
	if h := halted(); h != nil {
		t.Fatalf("a lifted halt still halts: %v", *h)
	}
	if err := nasDaySwapHaltLift(ctx, pool, 5, "mooney", "again"); err == nil {
		t.Fatal("a halt was lifted twice")
	}
	halts, err := nasDaySwapHalts(ctx, pool)
	if err != nil || len(halts) != 1 || halts[0].LiftOperator == nil || *halts[0].LiftOperator != "mooney" ||
		*halts[0].LiftReason != "cover re-acked at its exact size" || halts[0].Refusal != "fixture mismatch" {
		t.Fatalf("status %+v %v", halts, err)
	}
	for _, del := range []string{`DELETE FROM nas_cleanup_day_swap_halt_lifts`, `UPDATE nas_cleanup_day_swap_halt_lifts SET reason='x'`,
		`BEGIN; SET LOCAL session_replication_role=replica; DELETE FROM nas_cleanup_day_swap_halt_lifts; COMMIT`,
		`DELETE FROM nas_cleanup_day_swap_halts`} {
		if _, err := pool.Exec(ctx, del); err == nil {
			t.Fatalf("append-only audit changed: %s", del)
		}
	}
}
