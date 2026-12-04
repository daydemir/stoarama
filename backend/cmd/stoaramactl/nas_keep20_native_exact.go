package main

import (
	"context"
	"crypto/sha256"
	"encoding/json"
	"flag"
	"fmt"
	"io"
	"log"
	"os"
	"time"

	"github.com/daydemir/stoarama/backend/internal/api"
	"github.com/daydemir/stoarama/backend/internal/config"
	"github.com/jackc/pgx/v5"
)

func readNativeExactInput(filename string) []byte {
	f, err := os.Open(filename)
	if err != nil {
		log.Fatal("reviewed native input unavailable")
	}
	defer f.Close()
	info, err := f.Stat()
	if err != nil || !info.Mode().IsRegular() || info.Size() < 1 || info.Size() > 32<<20 {
		log.Fatal("bounded reviewed regular input required")
	}
	raw, err := io.ReadAll(io.LimitReader(f, 32<<20+1))
	if err != nil || len(raw) > 32<<20 {
		log.Fatal("read bounded native input")
	}
	return raw
}

func runNASKeep20NativeExactPlan(ctx context.Context, cfg config.Config, args []string) {
	fs := flag.NewFlagSet("nas-stitch plan-exact", flag.ExitOnError)
	input := fs.String("input", "", "canonical reviewed audited slot/ID selection JSON")
	expected := fs.String("sha256", "", "reviewed exact selection SHA-256")
	fs.Parse(args)
	if fs.NArg() != 0 || *input == "" {
		log.Fatal("exact audited native selection required")
	}
	q, err := api.DecodeNASKeep20NativeSelection(readNativeExactInput(*input), *expected)
	if err != nil {
		log.Fatal(err)
	}
	pool, err := r2RetireOpenPool(ctx, cfg, true)
	if err != nil {
		log.Fatal(err)
	}
	defer pool.Close()
	tx, err := pool.BeginTx(ctx, pgx.TxOptions{IsoLevel: pgx.ReadCommitted, AccessMode: pgx.ReadOnly})
	if err != nil {
		log.Fatal("native planning transaction unavailable")
	}
	defer tx.Rollback(ctx)
	m, err := api.PlanNASKeep20NativeExact(ctx, tx, q)
	if err != nil {
		log.Fatal(err)
	}
	raw, err := json.Marshal(m)
	if err != nil {
		log.Fatal("canonical native manifest unavailable")
	}
	// Exact bytes, no newline or pretty-print; never write on caller's behalf.
	if _, err = os.Stdout.Write(raw); err != nil {
		log.Fatal("write native manifest")
	}
	fmt.Fprintf(os.Stderr, "read-only native manifest SHA-256 %x\n", sha256.Sum256(raw))
}

func runNASKeep20NativeExactInstall(ctx context.Context, cfg config.Config, args []string) {
	fs := flag.NewFlagSet("nas-stitch install-exact", flag.ExitOnError)
	input := fs.String("input", "", "canonical reviewed exact native manifest JSON (up to 24 slots)")
	expected := fs.String("sha256", "", "independently reviewed manifest SHA-256")
	reason := fs.String("reason", "", "owner approval reference")
	expiry := fs.String("approved-until", "", "explicit approval expiry RFC3339 (<=180 days)")
	apply := fs.Bool("apply", false, "install immutable exact protected source and task facts (default read-only dry-run)")
	fs.Parse(args)
	until, err := time.Parse(time.RFC3339, *expiry)
	if fs.NArg() != 0 || *input == "" || *reason == "" || err != nil {
		log.Fatal("exact manifest, SHA-256, owner reason and approval expiry required")
	}
	raw := readNativeExactInput(*input)
	m, err := api.DecodeNASKeep20NativeManifest(raw, *expected)
	if err != nil {
		log.Fatal(err)
	}
	pool, err := r2RetireOpenPool(ctx, cfg, !*apply)
	if err != nil {
		log.Fatal(err)
	}
	defer pool.Close()
	options := pgx.TxOptions{IsoLevel: pgx.ReadCommitted, AccessMode: pgx.ReadOnly}
	if *apply {
		options.AccessMode = pgx.ReadWrite
	}
	tx, err := pool.BeginTx(ctx, options)
	if err != nil {
		log.Fatal("native admission transaction unavailable")
	}
	defer tx.Rollback(ctx)
	result, err := api.InstallNASKeep20NativeExact(ctx, tx, m, *expected, *reason, until, *apply)
	if err != nil {
		log.Fatal(err)
	}
	if *apply {
		if err = tx.Commit(ctx); err != nil {
			log.Fatal("native exact transaction did not commit; reconcile reviewed SHA")
		}
	}
	printJSON(result)
}

func runNASKeep20NativeExactStatus(ctx context.Context, cfg config.Config, args []string) {
	fs := flag.NewFlagSet("nas-stitch exact-status", flag.ExitOnError)
	sha := fs.String("sha256", "", "exact reviewed cohort manifest SHA-256")
	fs.Parse(args)
	if fs.NArg() != 0 || !r2RetireLowerHex64(*sha) {
		log.Fatal("exact reviewed cohort SHA-256 required")
	}
	pool, err := r2RetireOpenPool(ctx, cfg, true)
	if err != nil {
		log.Fatal(err)
	}
	defer pool.Close()
	var raw []byte
	err = pool.QueryRow(ctx, `SELECT coalesce(jsonb_agg(to_jsonb(c)||jsonb_build_object(
 'lease_ready',coalesce(nas_keep20_native_exact_task_ready(t.id),false),
 'task_state',coalesce(t.state,'unplanned'),
 'status',CASE WHEN nas_cleanup_best14_day(c.stream_id,c.local_date) THEN 'best14_required'
  WHEN c.status='pending' AND t.state IN ('pending','leased')
  AND NOT nas_keep20_native_exact_task_ready(t.id) THEN 'held' ELSE c.status END)
 ORDER BY c.recording_id,c.hour_at),'[]'::jsonb)
 FROM nas_keep20_native_slot_coverage c LEFT JOIN nas_stitch_tasks t ON t.recording_id=c.recording_id AND t.hour_at=c.hour_at
 WHERE c.cohort_sha256=$1`, *sha).Scan(&raw)
	if err != nil {
		log.Fatal("native exact coverage unavailable")
	}
	printJSON(json.RawMessage(raw))
}
