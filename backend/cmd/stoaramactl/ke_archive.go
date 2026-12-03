package main

import (
	"context"
	"encoding/json"
	"flag"
	"log"
	"os"
	"os/signal"

	"github.com/daydemir/stoarama/backend/internal/config"
	"github.com/daydemir/stoarama/backend/internal/kearchive"
	"github.com/daydemir/stoarama/backend/internal/r2"
	"github.com/jackc/pgx/v5/pgxpool"
)

func runKEArchive(ctx context.Context, cfg config.Config, args []string) {
	const usage = "usage: stoaramactl ke-archive prepare --index FILE --journal FILE --recording ID --local-date YYYY-MM-DD [--unit ID] --endpoint-sha256 SHA --out FILE | register --bundle FILE --expected-sha256 SHA [--apply --review-ref REF]"
	if len(args) == 0 {
		log.Fatal(usage)
	}
	ctx, stop := signal.NotifyContext(ctx, os.Interrupt)
	defer stop()
	enc := json.NewEncoder(os.Stdout)
	enc.SetIndent("", "  ")
	switch args[0] {
	case "prepare":
		f := flag.NewFlagSet("ke-archive prepare", flag.ExitOnError)
		index := f.String("index", "", "settled receipt index JSONL")
		journal := f.String("journal", "", "staged object journal JSONL")
		recording := f.Int64("recording", 0, "exact KE recording ID")
		date := f.String("local-date", "", "one local calendar day")
		unit := f.String("unit", "", "optional single exact indexed unit for this day")
		endpoint := f.String("endpoint-sha256", "", "exact active R2 endpoint SHA-256")
		out := f.String("out", "", "new immutable bundle file (must not exist)")
		f.Parse(args[1:])
		if f.NArg() != 0 || *index == "" || *journal == "" || *date == "" || *out == "" || *index == *out || *journal == *out {
			log.Fatal(usage)
		}
		p, err := kearchive.LoadPolicy()
		if err != nil {
			log.Fatal(err)
		}
		raw, rep, err := kearchive.Prepare(*index, *journal, *recording, *date, *unit, *endpoint, p)
		if err != nil {
			log.Fatalf("ke-archive prepare: %v", err)
		}
		if err = kearchive.WriteBundle(*out, raw); err != nil {
			log.Fatalf("ke-archive bundle: %v", err)
		}
		if err = enc.Encode(rep); err != nil {
			log.Fatal(err)
		}
	case "register":
		f := flag.NewFlagSet("ke-archive register", flag.ExitOnError)
		bundle := f.String("bundle", "", "exact prepared bundle")
		expected := f.String("expected-sha256", "", "reviewed exact bundle SHA-256")
		apply := f.Bool("apply", false, "commit archive-only catalog rows (default: verify read-only)")
		ref := f.String("review-ref", "", "separate owner approval reference required for apply")
		f.Parse(args[1:])
		if f.NArg() != 0 || *bundle == "" || !kearchive.ValidSHA(*expected) || (*apply && *ref == "") || (!*apply && *ref != "") {
			log.Fatal(usage)
		}
		raw, err := kearchive.ReadBounded(*bundle, kearchive.MaxBundleBytes)
		if err != nil {
			log.Fatal(err)
		}
		if kearchive.Digest(raw) != *expected {
			log.Fatal("ke-archive: bundle SHA differs")
		}
		if err = cfg.ValidateR2(); err != nil {
			log.Fatal("ke-archive: invalid R2 configuration")
		}
		if cfg.R2Bucket != kearchive.Bucket {
			log.Fatal("ke-archive: wrong bucket")
		}
		// No writer DB or ungated writer option: this command's store interface is read-only.
		rc, err := r2.New(ctx, archiveR2Config(cfg, nil))
		if err != nil {
			log.Fatal("ke-archive: cannot open R2 reader")
		}
		pc, err := pgxpool.ParseConfig(cfg.DatabaseURL)
		if err != nil {
			log.Fatal("ke-archive: invalid database configuration")
		}
		pc.MaxConns = 1
		pc.MinConns = 0
		pc.ConnConfig.RuntimeParams["application_name"] = "stoaramactl-ke-archive"
		pc.ConnConfig.RuntimeParams["lock_timeout"] = "5s"
		pc.ConnConfig.RuntimeParams["statement_timeout"] = "120s"
		pc.ConnConfig.RuntimeParams["idle_in_transaction_session_timeout"] = "120s"
		if !*apply {
			pc.ConnConfig.RuntimeParams["default_transaction_read_only"] = "on"
		}
		pool, err := pgxpool.NewWithConfig(ctx, pc)
		if err != nil {
			log.Fatal("ke-archive: cannot open catalog")
		}
		defer pool.Close()
		rep, err := kearchive.Register(ctx, pool, rc, raw, *expected, *apply, *ref)
		if err != nil {
			log.Fatalf("ke-archive registration refused: %v", err)
		}
		if err = enc.Encode(rep); err != nil {
			log.Fatal(err)
		}
	default:
		log.Fatal(usage)
	}
}
