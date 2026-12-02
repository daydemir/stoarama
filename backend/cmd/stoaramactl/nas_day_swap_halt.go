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
	"time"

	"github.com/daydemir/stoarama/backend/internal/config"
	"github.com/jackc/pgx/v5/pgxpool"
)

// A keep-20 swap that fails its permit-time re-check on the data halts the swap
// lane, and only it (0306 nas_cleanup_day_swap_halts). Chief of staff (Mooney,
// Dec 2): "lifting a swap halt = a small audited operator command (an
// append-only lift row with the reason), not a migration." This is that
// command: one lift row per halt, naming who and why. Nothing is deleted or
// edited; a later mismatch records a new halt.

const nasDaySwapHaltUsage = `usage:
  stoaramactl nas-day-swap-halt status [--json]
      Read-only. Every swap halt: its unit, plan, stream, directory-day, refusal
      and, once lifted, who lifted it and why.
  stoaramactl nas-day-swap-halt lift --unit ID --operator NAME --reason TEXT
      Append-only. Records one lift of the halt at unit ID. Refuses a unit with
      no halt, or a halt already lifted.`

// nasDaySwapHalt is one halt and its lift, if any.
type nasDaySwapHalt struct {
	UnitID       int64      `json:"unit_id"`
	PlanID       int64      `json:"plan_id"`
	StreamID     int64      `json:"stream_id"`
	RelativeDir  string     `json:"relative_dir"`
	LocalDate    string     `json:"local_date"`
	Refusal      string     `json:"refusal"`
	HaltedAt     time.Time  `json:"halted_at"`
	LiftOperator *string    `json:"lift_operator"`
	LiftReason   *string    `json:"lift_reason"`
	LiftedAt     *time.Time `json:"lifted_at"`
}

func nasDaySwapHalts(ctx context.Context, pool *pgxpool.Pool) ([]nasDaySwapHalt, error) {
	rows, err := pool.Query(ctx, `SELECT h.unit_id,u.plan_id,u.stream_id,u.relative_dir,u.local_date::text,h.refusal,h.created_at,
 l.operator,l.reason,l.created_at
 FROM nas_cleanup_day_swap_halts h JOIN nas_cleanup_day_units u ON u.id=h.unit_id
 LEFT JOIN nas_cleanup_day_swap_halt_lifts l ON l.unit_id=h.unit_id ORDER BY h.unit_id`)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var halts []nasDaySwapHalt
	for rows.Next() {
		var h nasDaySwapHalt
		if err := rows.Scan(&h.UnitID, &h.PlanID, &h.StreamID, &h.RelativeDir, &h.LocalDate, &h.Refusal, &h.HaltedAt,
			&h.LiftOperator, &h.LiftReason, &h.LiftedAt); err != nil {
			return nil, err
		}
		halts = append(halts, h)
	}
	return halts, rows.Err()
}

// nasDaySwapHaltLift appends the one lift of the halt at unit.
func nasDaySwapHaltLift(ctx context.Context, pool *pgxpool.Pool, unit int64, operator, reason string) error {
	if strings.TrimSpace(operator) == "" || strings.TrimSpace(reason) == "" {
		return errors.New("a lift needs an operator and a reason")
	}
	tag, err := pool.Exec(ctx, `INSERT INTO nas_cleanup_day_swap_halt_lifts(unit_id,operator,reason)
 SELECT h.unit_id,$2,$3 FROM nas_cleanup_day_swap_halts h WHERE h.unit_id=$1
 ON CONFLICT (unit_id) DO NOTHING`, unit, operator, reason)
	if err != nil {
		return err
	}
	if tag.RowsAffected() != 1 {
		return fmt.Errorf("unit %d has no unlifted swap halt", unit)
	}
	return nil
}

func runNASDaySwapHalt(ctx context.Context, cfg config.Config, args []string) {
	if len(args) < 1 {
		log.Fatal(nasDaySwapHaltUsage)
	}
	switch args[0] {
	case "status":
		fs := flag.NewFlagSet("nas-day-swap-halt status", flag.ExitOnError)
		asJSON := fs.Bool("json", false, "emit JSON")
		if fs.Parse(args[1:]) != nil || fs.NArg() != 0 {
			log.Fatal(nasDaySwapHaltUsage)
		}
		pool, err := r2RetireOpenPool(ctx, cfg, true)
		if err != nil {
			log.Fatal(err)
		}
		defer pool.Close()
		halts, err := nasDaySwapHalts(ctx, pool)
		if err != nil {
			log.Fatal(err)
		}
		if *asJSON {
			_ = json.NewEncoder(os.Stdout).Encode(map[string]any{"halts": halts})
			return
		}
		if len(halts) == 0 {
			fmt.Println("swap lane open: no swap halt recorded")
		}
		for _, h := range halts {
			state := "HALTED"
			if h.LiftedAt != nil {
				state = fmt.Sprintf("lifted %s by %s: %s", h.LiftedAt.UTC().Format(time.RFC3339), *h.LiftOperator, *h.LiftReason)
			}
			fmt.Printf("unit %d plan %d stream %d %s %s halted %s: %s [%s]\n", h.UnitID, h.PlanID, h.StreamID, h.RelativeDir,
				h.LocalDate, h.HaltedAt.UTC().Format(time.RFC3339), h.Refusal, state)
		}
	case "lift":
		fs := flag.NewFlagSet("nas-day-swap-halt lift", flag.ExitOnError)
		unit := fs.Int64("unit", 0, "the halted swap unit id")
		operator := fs.String("operator", "", "who lifts the halt")
		reason := fs.String("reason", "", "why the halt may be lifted")
		if fs.Parse(args[1:]) != nil || fs.NArg() != 0 || *unit <= 0 {
			log.Fatal(nasDaySwapHaltUsage)
		}
		pool, err := r2RetireOpenPool(ctx, cfg, false)
		if err != nil {
			log.Fatal(err)
		}
		defer pool.Close()
		if err := nasDaySwapHaltLift(ctx, pool, *unit, *operator, *reason); err != nil {
			log.Fatal(err)
		}
		fmt.Printf("swap halt at unit %d lifted\n", *unit)
	default:
		log.Fatal(nasDaySwapHaltUsage)
	}
}
