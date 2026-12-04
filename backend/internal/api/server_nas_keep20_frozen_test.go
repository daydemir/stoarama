package api

import (
	"context"
	"crypto/sha256"
	"fmt"
	"strings"
	"testing"

	"github.com/daydemir/stoarama/backend/internal/db"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
)

type frozenFixtureDay struct {
	stream, recording int64
	date              string
}

func frozenLedgerRows(t *testing.T, pool *pgxpool.Pool) []frozenFixtureDay {
	t.Helper()
	rows, err := pool.Query(context.Background(), `SELECT stream_id,recording_id,local_date::text
 FROM nas_keep20_approved_best14_days ORDER BY stream_id,recording_id,local_date`)
	if err != nil {
		t.Fatal(err)
	}
	defer rows.Close()
	var out []frozenFixtureDay
	var canonical strings.Builder
	for rows.Next() {
		var d frozenFixtureDay
		if err := rows.Scan(&d.stream, &d.recording, &d.date); err != nil {
			t.Fatal(err)
		}
		out = append(out, d)
		fmt.Fprintf(&canonical, "%d\t%d\t%s\n", d.stream, d.recording, d.date)
	}
	if err := rows.Err(); err != nil {
		t.Fatal(err)
	}
	if len(out) != 840 || fmt.Sprintf("%x", sha256.Sum256([]byte(canonical.String()))) != "2b2e5c4f409e4ca385b540f4a44bbf2f96e018af8cde9722f44a931b7f6601c4" {
		t.Fatal("the real migration seed differs from independently reviewed exact 840 triples")
	}
	return out
}

// insertFrozenLedger uses the same header then COPY transaction as the CLI.
// It can also seed an old disposable 0290 schema to test a real upgrade.
func insertFrozenLedger(t *testing.T, pool *pgxpool.Pool, rows []frozenFixtureDay, generation string, publish bool) (int64, error) {
	t.Helper()
	ctx := context.Background()
	tx, err := pool.Begin(ctx)
	if err != nil {
		return 0, err
	}
	defer tx.Rollback(ctx)
	var id int64
	if err = tx.QueryRow(ctx, `INSERT INTO nas_cleanup_best14_loads(days_sha256,days,streams,generation)
 VALUES(repeat('a',64),840,60,$1) RETURNING id`, generation).Scan(&id); err != nil {
		return 0, err
	}
	_, err = tx.CopyFrom(ctx, pgx.Identifier{"nas_cleanup_best14_days"}, []string{"load_id", "stream_id", "recording_id", "local_date"}, pgx.CopyFromSlice(len(rows), func(i int) ([]any, error) {
		d := rows[i]
		return []any{id, d.stream, d.recording, d.date}, nil
	}))
	if err != nil {
		return 0, err
	}
	if publish {
		if _, err = tx.Exec(ctx, `UPDATE gss_public_generation_pin SET generation=$1`, generation); err != nil {
			return 0, err
		}
	}
	return id, tx.Commit(ctx)
}

func frozenWindowIdentity(t *testing.T, pool *pgxpool.Pool) string {
	t.Helper()
	var result string
	err := pool.QueryRow(context.Background(), `SELECT coalesce(string_agg(concat_ws(':',stream_id,first_keep_day,last_keep_day,start_at_effective,end_at_effective),E'\n' ORDER BY stream_id),'') FROM nas_media_keep20_effective_windows`).Scan(&result)
	if err != nil {
		t.Fatal(err)
	}
	return result
}

func TestNASKeep20FrozenReviewedDates(t *testing.T) {
	ctx := context.Background()
	pool := dayTestPool(t)
	days := frozenLedgerRows(t, pool)
	if got := frozenWindowIdentity(t, pool); got != "" {
		t.Fatal("empty ledger should confer no authority")
	}
	var pin string
	if err := pool.QueryRow(ctx, `SELECT generation FROM gss_public_generation_pin`).Scan(&pin); err != nil {
		t.Fatal(err)
	}
	load, err := insertFrozenLedger(t, pool, days, pin, false)
	if err != nil {
		t.Fatalf("real approved load: %v", err)
	}
	before := frozenWindowIdentity(t, pool)
	var count, added, removed, unknown int
	if err := pool.QueryRow(ctx, `SELECT count(*),sum((original_first_keep_day-first_keep_day)+(last_keep_day-original_last_keep_day)),
 sum(greatest(first_keep_day-original_first_keep_day,0)+greatest(original_last_keep_day-last_keep_day,0)),
 (SELECT count(*) FROM nas_media_keep20_windows w WHERE NOT EXISTS(SELECT 1 FROM nas_media_keep20_effective_windows v WHERE v.stream_id=w.stream_id))
 FROM nas_media_keep20_effective_windows`).Scan(&count, &added, &removed, &unknown); err != nil || count != 60 || added != 48 || removed != 0 || unknown != 49 {
		t.Fatalf("window partition count=%d added=%d removed=%d unknown=%d err=%v", count, added, removed, unknown, err)
	}
	// Same exact dates, different row order and generation: absolutely no move.
	reversed := append([]frozenFixtureDay(nil), days...)
	for i, j := 0, len(reversed)-1; i < j; i, j = i+1, j-1 {
		reversed[i], reversed[j] = reversed[j], reversed[i]
	}
	const next = "11111111111111111111111111111111"
	if _, err = insertFrozenLedger(t, pool, reversed, next, true); err != nil {
		t.Fatal(err)
	}
	if got := frozenWindowIdentity(t, pool); got != before {
		t.Fatal("same-date republish moved frozen windows")
	}
	shifted := append([]frozenFixtureDay(nil), days...)
	shifted[0].date = "2020-01-01"
	if _, err = insertFrozenLedger(t, pool, shifted, "22222222222222222222222222222222", true); err == nil {
		t.Fatal("changed date admitted")
	}
	if _, err = insertFrozenLedger(t, pool, days[:839], "33333333333333333333333333333333", false); err == nil {
		t.Fatal("partial load committed")
	}
	if _, err = pool.Exec(ctx, `INSERT INTO nas_cleanup_best14_days(load_id,stream_id,recording_id,local_date)
 SELECT $1,stream_id,recording_id,local_date FROM nas_keep20_approved_best14_days LIMIT 1`, load); err == nil || !strings.Contains(err.Error(), "already completed") {
		t.Fatalf("append to committed header did not hit frozen guard: %v", err)
	}
	for _, sql := range []string{
		`UPDATE nas_keep20_approved_windows SET keep_first=keep_first-1 WHERE stream_id=78`,
		`DELETE FROM nas_keep20_approved_windows WHERE stream_id=78`,
		`TRUNCATE nas_keep20_approved_windows`,
		`TRUNCATE nas_cleanup_best14_days`,
		`UPDATE gss_public_generation_pin SET generation=repeat('2',32)`,
	} {
		if _, err = pool.Exec(ctx, sql); err == nil {
			t.Fatalf("unexpected mutable authority: %s", sql)
		}
	}
	if got := frozenWindowIdentity(t, pool); got != before {
		t.Fatal("refused mutation moved windows")
	}
	// Actual audited Seoul expansion: Sep13 was already the old guard.
	for d, hold := range map[string]bool{"2026-09-13": false, "2026-09-14": true, "2026-09-15": true, "2026-09-16": false} {
		var day, media bool
		if err = pool.QueryRow(ctx, `SELECT nas_keep20_newly_protected_day(78,$1::date),
 nas_keep20_newly_protected_media(78,$1::date::timestamp AT TIME ZONE 'Asia/Seoul',($1::date+1)::timestamp AT TIME ZONE 'Asia/Seoul')`, d).Scan(&day, &media); err != nil || day != hold || media != hold {
			t.Fatalf("frozen guard %s day=%t media=%t want=%t %v", d, day, media, hold, err)
		}
	}
	// The actual day API uses the same SQL refusal, not just the DB grant guard.
	u := nasCleanupDayUnit{StreamID: 78, RelativeDir: dayPlazaDir(dayFixtureKE, dayDate("2026-09-14")), LocalDate: "2026-09-14", Files: 1, Bytes: 100}
	if _, _, _, err = cleanupDayStatic(ctx, pool, u); err == nil || !strings.Contains(err.Error(), "newly protected Keep-20") {
		t.Fatalf("Go day check did not refuse added day: %v", err)
	}
}

func TestNASKeep20FrozenUpgradeGuardsExistingAuthority(t *testing.T) {
	ctx := context.Background()
	seed := dayTestPool(t)
	days := frozenLedgerRows(t, seed)
	old := dayTestPoolMigratedThrough(t, "0322_")
	var pin string
	if err := old.QueryRow(ctx, `SELECT generation FROM gss_public_generation_pin`).Scan(&pin); err != nil {
		t.Fatal(err)
	}
	// Historical differently dated generation stays immutable history.
	bad := append([]frozenFixtureDay(nil), days...)
	bad[0].date = "2020-01-01"
	if _, err := insertFrozenLedger(t, old, bad, strings.Repeat("b", 32), false); err != nil {
		t.Fatal(err)
	}
	if _, err := insertFrozenLedger(t, old, days, pin, false); err != nil {
		t.Fatal(err)
	}
	// A preexisting *pending* unit for an added day is allowed as history,
	// but no older binary can give it a new permit after the migration.
	_, err := old.Exec(ctx, `INSERT INTO accounts(id,email) VALUES(47,'frozen@example.invalid');
 INSERT INTO account_api_keys(id,account_id,key_prefix,secret_hash) VALUES(47,47,'freeze','freeze');
 INSERT INTO connections(id,account_id,kind,api_key_id) VALUES(13,47,'nas_pull',47);
 INSERT INTO nas_cleanup_day_plans(id,account_id,connection_id,label,policy_sha256,plan_sha256,units,files,bytes)
 VALUES(1,47,13,'frozen-pending','bcc670a34024c2f8e2ba3df2566397f370d03e93ff33a7bb828c4b83eb123393',repeat('a',64),1,1,100);
 INSERT INTO nas_cleanup_day_units(id,plan_id,ordinal,stream_id,relative_dir,local_date,files,bytes)
 VALUES(1,1,1,78,'fixture/old','2026-09-14',1,100)`)
	if err != nil {
		t.Fatal(err)
	}
	if err = db.MigrateUp(ctx, old, findMigrationsDir(t)); err != nil {
		t.Fatalf("exact reviewed upgrade: %v", err)
	}
	if _, err = old.Exec(ctx, `UPDATE gss_public_generation_pin SET generation=repeat('b',32)`); err == nil {
		t.Fatal("rollback to changed dates allowed")
	}
	if _, err = old.Exec(ctx, `INSERT INTO nas_cleanup_day_units(plan_id,ordinal,stream_id,relative_dir,local_date,files,bytes)
 VALUES(1,2,78,'fixture/new','2026-09-15',1,100)`); err == nil || !strings.Contains(err.Error(), "newly protected") {
		t.Fatalf("new unit refused for wrong reason: %v", err)
	}
	if _, err = old.Exec(ctx, `UPDATE nas_cleanup_day_units SET state='permitted',attempt=1,permit_token_sha256=repeat('a',64),permit_expires_at=now()+interval '5 minutes' WHERE id=1`); err == nil || !strings.Contains(err.Error(), "newly protected") {
		t.Fatalf("old pending unit permitted or refused for wrong reason: %v", err)
	}
}
