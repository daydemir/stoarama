package main

import (
	"context"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"log"
	"os"
	"strings"

	"github.com/daydemir/stoarama/backend/internal/config"
	"github.com/jackc/pgx/v5"
)

// The non-Keep-Everything day lane runs under one global pilot bound (0280): a
// cumulative unit and byte bound the server enforces transactionally on every
// permit, and that raises only by an explicit operator action recorded with its
// actor and reason. The preparer and runner size their day selections from this
// row's remaining balance (its read-only endpoint), min()ed with their own
// bounds; this row is the authority.

const nasCleanupDayPilotUsage = `usage:
  stoaramactl nas-cleanup-day-pilot show [--json]
  stoaramactl nas-cleanup-day-pilot raise --max-units N --max-bytes N
      --actor NAME --reason TEXT [--json]
      Raises the cumulative day pilot bound. A bound may only be raised, never
      lowered; spent units and bytes are never refunded.`

type nasDayPilotBound struct {
	MaxUnits   int64 `json:"max_units"`
	MaxBytes   int64 `json:"max_bytes"`
	SpentUnits int64 `json:"spent_units"`
	SpentBytes int64 `json:"spent_bytes"`
}

type nasDayPilotQuerier interface {
	QueryRow(context.Context, string, ...any) pgx.Row
}

func readNASDayPilotBound(ctx context.Context, q nasDayPilotQuerier) (nasDayPilotBound, error) {
	var b nasDayPilotBound
	err := q.QueryRow(ctx, `SELECT max_units,max_bytes,spent_units,spent_bytes FROM nas_cleanup_day_pilot_bounds WHERE singleton`).
		Scan(&b.MaxUnits, &b.MaxBytes, &b.SpentUnits, &b.SpentBytes)
	return b, err
}

// raiseNASDayPilotBound records the operator action first, then raises the row;
// the 0280 trigger accepts a raise only when a matching change is recorded, so a
// direct UPDATE without actor and reason is refused.
func raiseNASDayPilotBound(ctx context.Context, tx pgx.Tx, maxUnits, maxBytes int64, actor, reason string) (nasDayPilotBound, error) {
	current, err := readNASDayPilotBound(ctx, tx)
	if err != nil {
		return nasDayPilotBound{}, errors.New("day pilot bound unavailable")
	}
	if maxUnits < current.MaxUnits || maxBytes < current.MaxBytes {
		return nasDayPilotBound{}, errors.New("the day pilot bound may only be raised")
	}
	if _, err := tx.Exec(ctx, `INSERT INTO nas_cleanup_day_pilot_bound_changes(max_units,max_bytes,actor,reason)
 VALUES($1,$2,$3,$4)`, maxUnits, maxBytes, actor, reason); err != nil {
		return nasDayPilotBound{}, errors.New("day pilot bound change was not recorded")
	}
	if _, err := tx.Exec(ctx, `UPDATE nas_cleanup_day_pilot_bounds SET max_units=$1,max_bytes=$2,updated_at=clock_timestamp()
 WHERE singleton`, maxUnits, maxBytes); err != nil {
		return nasDayPilotBound{}, errors.New("day pilot bound raise failed")
	}
	return readNASDayPilotBound(ctx, tx)
}

func runNASCleanupDayPilot(ctx context.Context, cfg config.Config, args []string) {
	if len(args) < 1 {
		log.Fatal(nasCleanupDayPilotUsage)
	}
	asJSON := false
	pool, err := r2RetireOpenPool(ctx, cfg, args[0] == "show")
	if err != nil {
		log.Fatal(err)
	}
	defer pool.Close()
	switch args[0] {
	case "show":
		fs := flag.NewFlagSet("nas-cleanup-day-pilot show", flag.ExitOnError)
		fs.BoolVar(&asJSON, "json", false, "emit JSON")
		if fs.Parse(args[1:]) != nil || fs.NArg() != 0 {
			log.Fatal(nasCleanupDayPilotUsage)
		}
		b, err := readNASDayPilotBound(ctx, pool)
		if err != nil {
			log.Fatal("day pilot bound unavailable")
		}
		if asJSON {
			_ = json.NewEncoder(os.Stdout).Encode(b)
		} else {
			fmt.Printf("day pilot bound: %d units, %d bytes; spent %d units, %d bytes\n",
				b.MaxUnits, b.MaxBytes, b.SpentUnits, b.SpentBytes)
		}
	case "raise":
		fs := flag.NewFlagSet("nas-cleanup-day-pilot raise", flag.ExitOnError)
		maxUnits := fs.Int64("max-units", 0, "new cumulative unit bound")
		maxBytes := fs.Int64("max-bytes", 0, "new cumulative byte bound")
		actor := fs.String("actor", "", "operator raising the bound")
		reason := fs.String("reason", "", "why the bound is raised")
		fs.BoolVar(&asJSON, "json", false, "emit JSON")
		if fs.Parse(args[1:]) != nil || fs.NArg() != 0 || *maxUnits < 1 || *maxBytes < 1 ||
			strings.TrimSpace(*actor) == "" || len(*actor) > 200 || strings.TrimSpace(*reason) == "" || len(*reason) > 500 {
			log.Fatal(nasCleanupDayPilotUsage)
		}
		tx, err := pool.Begin(ctx)
		if err != nil {
			log.Fatal("day pilot bound unavailable")
		}
		defer tx.Rollback(ctx)
		b, err := raiseNASDayPilotBound(ctx, tx, *maxUnits, *maxBytes, strings.TrimSpace(*actor), strings.TrimSpace(*reason))
		if err != nil {
			log.Fatal(err)
		}
		if err := tx.Commit(ctx); err != nil {
			log.Fatal("day pilot bound raise failed")
		}
		if asJSON {
			_ = json.NewEncoder(os.Stdout).Encode(b)
		} else {
			fmt.Printf("day pilot bound raised: %d units, %d bytes\n", b.MaxUnits, b.MaxBytes)
		}
	default:
		log.Fatal(nasCleanupDayPilotUsage)
	}
}
