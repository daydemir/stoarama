package main

import (
	"context"
	"encoding/json"
	"flag"
	"fmt"
	"log"
	"os"
	"strings"
	"time"

	"github.com/daydemir/stoarama/backend/internal/config"
	"github.com/daydemir/stoarama/backend/internal/db"
	"github.com/daydemir/stoarama/backend/internal/r2"
	"github.com/daydemir/stoarama/backend/internal/stored"
)

func runStoredDataset(ctx context.Context, cfg config.Config, args []string) {
	if len(args) == 0 {
		fmt.Fprintln(os.Stderr, "usage: stoaramactl stored-dataset <sync|status> [flags]")
		os.Exit(2)
	}
	switch args[0] {
	case "sync":
		runStoredDatasetSync(ctx, cfg, args[1:])
	case "status":
		runStoredDatasetStatus(ctx, cfg, args[1:])
	default:
		fmt.Fprintf(os.Stderr, "unknown stored-dataset subcommand %q (want sync|status)\n", args[0])
		os.Exit(2)
	}
}

func runStoredDatasetSync(ctx context.Context, cfg config.Config, args []string) {
	fs := flag.NewFlagSet("stored-dataset sync", flag.ExitOnError)
	slugRaw := fs.String("slug", string(stored.SlugGlobalStreetScores), "stored dataset slug")
	accountID := fs.Int64("account-id", 47, "owning organization account ID")
	title := fs.String("title", "Global Street Scores", "display title")
	rateCents := fs.Int("rate-cents-per-tb", stored.DefaultRateCentsPerTBMonth, "rate in cents per decimal TB-month")
	billingStarts := fs.String("billing-starts", "", "optional RFC3339 billing start timestamp (e.g. 2027-01-01T00:00:00Z)")
	_ = fs.Parse(args)

	slug, ok := stored.ValidSlug(*slugRaw)
	if !ok {
		log.Fatalf("unsupported stored dataset slug %q", *slugRaw)
	}
	if *accountID <= 0 {
		log.Fatalf("account-id must be positive")
	}
	var startsAt *time.Time
	setStarts := false
	if strings.TrimSpace(*billingStarts) != "" {
		t, err := time.Parse(time.RFC3339, strings.TrimSpace(*billingStarts))
		if err != nil {
			log.Fatalf("parse --billing-starts: %v", err)
		}
		u := t.UTC()
		startsAt = &u
		setStarts = true
	}

	pool, err := db.Open(ctx, cfg.DatabaseURL)
	if err != nil {
		log.Fatalf("connect db: %v", err)
	}
	defer pool.Close()

	if err := cfg.ValidateR2(); err != nil {
		log.Fatalf("R2 config invalid: %v", err)
	}
	r2Client, err := r2.New(ctx, r2.Config{
		AccountID: cfg.R2AccountID,
		AccessKey: cfg.R2AccessKeyID,
		SecretKey: cfg.R2SecretAccessKey,
		Region:    cfg.R2Region,
		Bucket:    cfg.R2Bucket,
		Endpoint:  cfg.R2Endpoint,
	})
	if err != nil {
		log.Fatalf("init R2 client: %v", err)
	}

	var pin string
	if err := pool.QueryRow(ctx, `SELECT generation FROM gss_public_generation_pin`).Scan(&pin); err != nil {
		log.Fatalf("read gss_public_generation_pin: %v", err)
	}
	key := fmt.Sprintf("datasets/global-street-scores-delivery/%d/public/generations/%s.json", *accountID, pin)
	raw, err := r2Client.Get(ctx, key)
	if err != nil {
		log.Fatalf("fetch pinned registry %s: %v", key, err)
	}
	meas, err := stored.ParseAndMeasureRegistry(raw, *accountID)
	if err != nil {
		log.Fatalf("measure pinned registry: %v", err)
	}

	tx, err := pool.Begin(ctx)
	if err != nil {
		log.Fatalf("begin tx: %v", err)
	}
	defer tx.Rollback(ctx)

	if err := stored.SyncTx(ctx, tx, stored.SyncInput{
		Slug:                slug,
		AccountID:           *accountID,
		Title:               strings.TrimSpace(*title),
		Generation:          pin,
		Measurement:         meas,
		RateCentsPerTBMonth: *rateCents,
		BillingStartsAt:     startsAt,
		SetBillingStartsAt:  setStarts,
	}); err != nil {
		log.Fatalf("sync stored dataset: %v", err)
	}
	if err := tx.Commit(ctx); err != nil {
		log.Fatalf("commit tx: %v", err)
	}

	view, err := stored.LoadBySlug(ctx, pool, slug, time.Now().UTC())
	if err != nil {
		log.Fatalf("reload stored dataset: %v", err)
	}
	enc := json.NewEncoder(os.Stdout)
	enc.SetIndent("", "  ")
	_ = enc.Encode(view)
}

func runStoredDatasetStatus(ctx context.Context, cfg config.Config, args []string) {
	fs := flag.NewFlagSet("stored-dataset status", flag.ExitOnError)
	slugRaw := fs.String("slug", string(stored.SlugGlobalStreetScores), "stored dataset slug")
	_ = fs.Parse(args)

	slug, ok := stored.ValidSlug(*slugRaw)
	if !ok {
		log.Fatalf("unsupported stored dataset slug %q", *slugRaw)
	}

	pool, err := db.Open(ctx, cfg.DatabaseURL)
	if err != nil {
		log.Fatalf("connect db: %v", err)
	}
	defer pool.Close()

	view, err := stored.LoadBySlug(ctx, pool, slug, time.Now().UTC())
	if err != nil {
		log.Fatalf("load stored dataset %q: %v", slug, err)
	}
	enc := json.NewEncoder(os.Stdout)
	enc.SetIndent("", "  ")
	_ = enc.Encode(view)
	if !view.PinMatches {
		fmt.Fprintln(os.Stderr, "stored dataset generation does not match gss_public_generation_pin")
		os.Exit(1)
	}
}
