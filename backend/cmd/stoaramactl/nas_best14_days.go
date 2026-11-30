package main

import (
	"context"
	"crypto/sha256"
	"encoding/csv"
	"encoding/hex"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"io"
	"log"
	"os"
	"slices"
	"strconv"
	"strings"
	"time"

	"github.com/daydemir/stoarama/backend/internal/config"
	"github.com/jackc/pgx/v5"
)

// nas_cleanup_best14_days (0287) is the authoritative Best-14 stream-day set
// the NAS lanes read.
//
// The lane used to derive Best-14 from the pinned keep-20 row (best_start =
// keep_start + 3 d). Production finding (Nov 29): for 12 streams that derivation
// is about three weeks off the live ledger; 17268 and 17251 have Best-14 days
// 09-25..09-30 before a keep-20 start of 10-01, so the derived check called
// those days clean. The GSS delivery's own ledger is the authority:
// best14-days.tsv, written by backend/scripts/gss/best14_ledger.py and
// published by ops/jelly/gss-generation/republish-cycle.sh. It lives in R2, not
// in this database, so this command records it here.
//
// A load is one transaction under its own advisory lock: every row names a
// catalogued recording of one stream and a local date, each recording names 14
// consecutive days, and a stream's days all come from one recording. The load
// is stamped with the generation the public delivery pin serves (0290), so the
// keep window it defines follows publication: a ledger whose generation is not
// the served one is recorded as history and never becomes authority. A stream
// the authority does not name has no provable Best-14 set, so every one of its
// days stays.

const nasBest14Usage = `usage:
  stoaramactl nas-best14-days load --days TSV --expected-sha256 SHA [--generation GEN] [--json]
      TSV with a header naming recording_id, stream_id and local_date (the
      GSS ledger's own best14-days.tsv: hours_08_19 and any other columns are
      ignored). --expected-sha256 is required: the load refuses a missing or
      malformed digest before it opens a transaction, so an unnamed ledger
      never starts a write. Every row must name a catalogued recording of its
      stream; each recording must name exactly 14 consecutive days, and a
      stream's days must come from one recording. The load is append-only and
      one transaction.
      The load is stamped with the generation the public delivery pin serves
      (gss_public_generation_pin), so the keep window it defines follows
      publication: a ledger loaded while the pin names another generation is
      recorded as history and is never the authority.
  stoaramactl nas-best14-days status [--json]`

// nasBest14Day is one ledger row: the GSS recording, its stream, and the local
// day.
type nasBest14Day struct {
	RecordingID int64
	StreamID    int64
	LocalDate   string
}

// parseNASBest14Days reads the ledger TSV: recording_id, stream_id and
// local_date are required; every other column (hours_08_19) is ignored. A
// recording's days must be 14 consecutive dates, and every day of one stream
// must come from the same recording, because a stream serves one timeline.
func parseNASBest14Days(r io.Reader) ([]nasBest14Day, error) {
	reader := csv.NewReader(r)
	reader.Comma, reader.FieldsPerRecord = '\t', -1
	rows, err := reader.ReadAll()
	if err != nil {
		return nil, errors.New("days file is not a TSV")
	}
	if len(rows) < 2 {
		return nil, errors.New("days file is empty")
	}
	header := rows[0]
	recCol, streamCol, dateCol := slices.Index(header, "recording_id"), slices.Index(header, "stream_id"), slices.Index(header, "local_date")
	if recCol < 0 || streamCol < 0 || dateCol < 0 {
		return nil, errors.New("days file header needs recording_id, stream_id and local_date")
	}
	var days []nasBest14Day
	seen := map[nasBest14Day]bool{}
	byRecording := map[int64][]string{}
	recordingStream := map[int64]int64{}
	streamRecording := map[int64]int64{}
	for line, row := range rows[1:] {
		if len(row) <= dateCol {
			return nil, fmt.Errorf("days line %d is short", line+2)
		}
		rec, errRec := strconv.ParseInt(strings.TrimSpace(row[recCol]), 10, 64)
		stream, errStream := strconv.ParseInt(strings.TrimSpace(row[streamCol]), 10, 64)
		day := strings.TrimSpace(row[dateCol])
		if errRec != nil || errStream != nil || rec <= 0 || stream <= 0 || !nasBest14Date(day) {
			return nil, fmt.Errorf("days line %d is invalid", line+2)
		}
		if had, ok := recordingStream[rec]; ok && had != stream {
			return nil, fmt.Errorf("days line %d: recording %d has two stream ids", line+2, rec)
		}
		if other, ok := streamRecording[stream]; ok && other != rec {
			return nil, fmt.Errorf("days line %d: stream %d is served by recordings %d and %d", line+2, stream, other, rec)
		}
		if seen[nasBest14Day{rec, stream, day}] {
			return nil, fmt.Errorf("days line %d repeats recording %d day %s", line+2, rec, day)
		}
		seen[nasBest14Day{rec, stream, day}] = true
		recordingStream[rec], streamRecording[stream] = stream, rec
		byRecording[rec] = append(byRecording[rec], day)
		days = append(days, nasBest14Day{RecordingID: rec, StreamID: stream, LocalDate: day})
	}
	for rec, dates := range byRecording {
		slices.Sort(dates)
		if len(dates) != 14 {
			return nil, fmt.Errorf("recording %d names %d days, not 14", rec, len(dates))
		}
		first, errFirst := parseNASBest14Date(dates[0])
		last, errLast := parseNASBest14Date(dates[13])
		if errFirst != nil || errLast != nil || last.Sub(first).Hours() != 24*13 {
			return nil, fmt.Errorf("recording %d needs 14 consecutive days", rec)
		}
	}
	return days, nil
}

func nasBest14SHA(raw []byte) string {
	sum := sha256.Sum256(raw)
	return hex.EncodeToString(sum[:])
}

func runNASBest14Days(ctx context.Context, cfg config.Config, args []string) {
	if len(args) < 1 {
		log.Fatal(nasBest14Usage)
	}
	switch args[0] {
	case "load":
		fs := flag.NewFlagSet("nas-best14-days load", flag.ExitOnError)
		days := fs.String("days", "", "TSV of the GSS best-14 ledger days")
		expected := fs.String("expected-sha256", "", "required reviewed ledger digest (64 lowercase hex)")
		generation := fs.String("generation", "", "the served public generation this ledger describes (default: read it from the live pin)")
		asJSON := fs.Bool("json", false, "emit a JSON summary")
		if fs.Parse(args[1:]) != nil || fs.NArg() != 0 || *days == "" || *expected == "" {
			log.Fatal(nasBest14Usage)
		}
		summary, err := loadNASBest14Days(ctx, cfg, *days, *expected, *generation)
		if err != nil {
			log.Fatal(err)
		}
		if *asJSON {
			_ = json.NewEncoder(os.Stdout).Encode(summary)
		} else {
			fmt.Printf("Best-14 ledger: %d days, %d streams (load %d)\n", summary["days"], summary["streams"], summary["load_id"])
		}
	case "status":
		fs := flag.NewFlagSet("nas-best14-days status", flag.ExitOnError)
		asJSON := fs.Bool("json", false, "emit JSON")
		if fs.Parse(args[1:]) != nil || fs.NArg() != 0 {
			log.Fatal(nasBest14Usage)
		}
		pool, err := r2RetireOpenPool(ctx, cfg, true)
		if err != nil {
			log.Fatal(err)
		}
		defer pool.Close()
		var loads, streams, dayCount int64
		var digest, generation *string
		var authoritative *int64
		if err := pool.QueryRow(ctx, `SELECT (SELECT count(*) FROM nas_cleanup_best14_loads),
  (SELECT count(DISTINCT stream_id) FROM nas_cleanup_best14_days)
   ,(SELECT count(*) FROM nas_cleanup_best14_days),
  (SELECT days_sha256 FROM nas_cleanup_best14_loads ORDER BY id DESC LIMIT 1),
  (SELECT generation FROM nas_cleanup_best14_loads ORDER BY id DESC LIMIT 1),
  nas_cleanup_best14_current()`).Scan(&loads, &streams, &dayCount, &digest, &generation, &authoritative); err != nil {
			log.Fatal("Best-14 ledger unavailable")
		}
		if *asJSON {
			_ = json.NewEncoder(os.Stdout).Encode(map[string]any{"loads": loads, "loaded": digest != nil,
				"days_sha256": digest, "generation": generation, "authoritative_load": authoritative,
				"streams": streams, "days": dayCount})
		} else {
			loaded := "never"
			if digest != nil {
				loaded = *digest
			}
			authority := "none (no load matches the served generation)"
			if authoritative != nil {
				authority = strconv.FormatInt(*authoritative, 10)
			}
			gen := "none"
			if generation != nil {
				gen = *generation
			}
			fmt.Printf("Best-14 ledger: %d loads, %d streams, %d days (latest load: %s, generation: %s)\nauthoritative load: %s\n",
				loads, streams, dayCount, loaded, gen, authority)
		}
	default:
		log.Fatal(nasBest14Usage)
	}
}

// loadNASBest14Days validates the ledger, proves every row resolves to a
// catalogued recording of its stream, and records the load in one transaction.
// A partial import never commits.
func loadNASBest14Days(ctx context.Context, cfg config.Config, path, expected, generation string) (map[string]any, error) {
	raw, err := os.ReadFile(path)
	if err != nil {
		return nil, errors.New("days file unreadable")
	}
	// The reviewed digest is mandatory and is checked before any database write:
	// an unnamed or mismatched ledger never starts a load.
	digest, err := nasRosterSHA(expected, nasBest14SHA(raw), "Best-14 ledger")
	if err != nil {
		return nil, err
	}
	days, err := parseNASBest14Days(strings.NewReader(string(raw)))
	if err != nil {
		return nil, err
	}
	pool, err := r2RetireOpenPool(ctx, cfg, false)
	if err != nil {
		return nil, errors.New("database unavailable")
	}
	defer pool.Close()
	tx, err := pool.Begin(ctx)
	if err != nil {
		return nil, errors.New("database unavailable")
	}
	defer tx.Rollback(ctx)
	if _, err := tx.Exec(ctx, `SELECT nas_cleanup_best14_lock(true)`); err != nil {
		return nil, errors.New("Best-14 ledger lock unavailable")
	}
	// Every row must name a catalogued recording of its own stream: a ledger for
	// another account's recording, or a day of a recording that no longer
	// exists, could otherwise refuse or release the wrong days.
	var bad int64
	if err := tx.QueryRow(ctx, `WITH d(rec,stream,day) AS (
  SELECT unnest($1::bigint[]),unnest($2::bigint[]),unnest($3::date[])
 ), missing AS (
  SELECT d.rec FROM d LEFT JOIN recordings r ON r.id=d.rec AND r.stream_id=d.stream AND r.account_id=47
  WHERE r.id IS NULL
 )
 SELECT count(*) FROM missing`, nasBest14Int64s(days, func(d nasBest14Day) int64 { return d.RecordingID }),
		nasBest14Int64s(days, func(d nasBest14Day) int64 { return d.StreamID }),
		nasBest14Strings(days, func(d nasBest14Day) string { return d.LocalDate })).Scan(&bad); err != nil {
		return nil, errors.New("Best-14 ledger unavailable")
	}
	if bad > 0 {
		return nil, fmt.Errorf("Best-14 ledger names %d rows whose recording is not catalogued on that stream", bad)
	}
	streams := map[int64]bool{}
	for _, day := range days {
		streams[day.StreamID] = true
	}
	// Stamp the load with the generation the public delivery pin serves. A
	// missing pin refuses the load: a ledger with no served generation could
	// only be history, and recording it as authority would move every window
	// away from what the page actually serves. --generation restates the pin
	// the loader already verified live; a different value refuses, so a ledger
	// built for another generation can never be recorded as the live one.
	var pinned string
	if err := tx.QueryRow(ctx, `SELECT generation FROM gss_public_generation_pin`).Scan(&pinned); err != nil {
		return nil, errors.New("the public delivery generation pin is unavailable")
	}
	if generation != "" && generation != pinned {
		return nil, fmt.Errorf("the ledger names generation %s but the public delivery pin serves %s", generation, pinned)
	}
	var loadID int64
	if err := tx.QueryRow(ctx, `INSERT INTO nas_cleanup_best14_loads(days_sha256,days,streams,generation)
 VALUES($1,$2,$3,$4) RETURNING id`, digest, len(days), len(streams), pinned).Scan(&loadID); err != nil {
		return nil, errors.New("Best-14 ledger completion record failed")
	}
	// One transaction, one row per day: the same trigram-free zip the loader
	// proved above, written without a per-row round trip.
	copied, err := tx.CopyFrom(ctx, pgx.Identifier{"nas_cleanup_best14_days"},
		[]string{"load_id", "stream_id", "recording_id", "local_date"},
		pgx.CopyFromSlice(len(days), func(i int) ([]any, error) {
			return []any{loadID, days[i].StreamID, days[i].RecordingID, days[i].LocalDate}, nil
		}))
	if err != nil || copied != int64(len(days)) {
		return nil, errors.New("Best-14 ledger import failed")
	}
	if err := tx.Commit(ctx); err != nil {
		return nil, errors.New("Best-14 ledger import failed")
	}
	return map[string]any{"phase": "BEST14_DAYS_LOADED", "days_sha256": digest, "load_id": loadID, "generation": pinned,
		"days": len(days), "streams": len(streams)}, nil
}

// nasBest14Int64s projects one int64 field of every row.
func nasBest14Int64s[T any](rows []T, field func(T) int64) []int64 {
	out := make([]int64, len(rows))
	for i, row := range rows {
		out[i] = field(row)
	}
	return out
}

// nasBest14Strings projects one string field of every row.
func nasBest14Strings[T any](rows []T, field func(T) string) []string {
	out := make([]string, len(rows))
	for i, row := range rows {
		out[i] = field(row)
	}
	return out
}

// nasBest14Date and parseNASBest14Date route the ledger's dates through one
// parser, so "named exactly as parsed" holds.
func nasBest14Date(day string) bool {
	_, err := parseNASBest14Date(day)
	return err == nil
}

func parseNASBest14Date(day string) (time.Time, error) {
	parsed, err := time.Parse(time.DateOnly, day)
	if err != nil || parsed.Format(time.DateOnly) != day {
		return time.Time{}, errors.New("invalid local date")
	}
	return parsed, nil
}
