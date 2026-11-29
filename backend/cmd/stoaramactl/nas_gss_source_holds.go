package main

import (
	"bufio"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"io"
	"log"
	"os"
	"sort"
	"strings"

	"github.com/daydemir/stoarama/backend/internal/config"
	"github.com/jackc/pgx/v5"
)

// nas_cleanup_gss_source_holds (0261) has no loader on main, so the table is
// empty and the day lane cannot tell whether the roster was imported. Deniz,
// Nov 29: protect the source objects of ALL GSS delivery generations, not only
// the live one and its rollback. This command is that loader: it reads a JSONL
// roster (one {relative_path|clip_id, generation} per line) and appends every
// resolved clip id to the hold table. It is idempotent (the table's primary key
// dedupes) and append-only: there is no release operation here.

const nasGSSHoldsUsage = `usage:
  stoaramactl nas-gss-source-holds load --roster FILE [--expected-sha256 SHA --dry-run --json]
      JSONL roster; each line names one GSS delivery source object as
      {"generation":"<id>","relative_path":"<raw NAS path>"} or
      {"generation":"<id>","clip_id":N}. Additive and idempotent; it never
      releases a hold.
  stoaramactl nas-gss-source-holds status [--json]`

type nasGSSHoldRow struct {
	Generation   string `json:"generation"`
	RelativePath string `json:"relative_path"`
	ClipID       int64  `json:"clip_id"`
}

// parseNASGSSRoster validates the roster without touching the database: every
// line names a generation and exactly one identity. Blank lines are ignored.
func parseNASGSSRoster(r io.Reader) ([]nasGSSHoldRow, error) {
	scanner := bufio.NewScanner(r)
	scanner.Buffer(make([]byte, 0, 64<<10), 1<<20)
	var rows []nasGSSHoldRow
	seen := map[string]bool{}
	for line := 1; scanner.Scan(); line++ {
		text := strings.TrimSpace(scanner.Text())
		if text == "" {
			continue
		}
		var row nasGSSHoldRow
		decoder := json.NewDecoder(strings.NewReader(text))
		decoder.DisallowUnknownFields()
		if err := decoder.Decode(&row); err != nil || decoder.More() {
			return nil, fmt.Errorf("roster line %d is not one JSON object", line)
		}
		if strings.TrimSpace(row.Generation) == "" {
			return nil, fmt.Errorf("roster line %d has no generation", line)
		}
		if (row.RelativePath == "") == (row.ClipID == 0) || row.ClipID < 0 {
			return nil, fmt.Errorf("roster line %d needs exactly one of relative_path or clip_id", line)
		}
		key := row.RelativePath
		if row.ClipID > 0 {
			key = fmt.Sprintf("clip:%d", row.ClipID)
		}
		if seen[key] {
			return nil, fmt.Errorf("roster line %d repeats %s", line, key)
		}
		seen[key] = true
		rows = append(rows, row)
	}
	if err := scanner.Err(); err != nil {
		return nil, err
	}
	if len(rows) == 0 {
		return nil, errors.New("roster is empty")
	}
	return rows, nil
}

// nasGSSHoldClipIDs resolves each roster row to exactly one catalogued clip id.
// A path must name one clip of the account; anything else stops the import
// rather than guessing which file a generation meant.
func nasGSSHoldClipIDs(ctx context.Context, q interface {
	QueryRow(context.Context, string, ...any) pgx.Row
}, rows []nasGSSHoldRow) ([]int64, error) {
	ids := make([]int64, 0, len(rows))
	seen := map[int64]bool{}
	for _, row := range rows {
		var id int64
		if row.ClipID > 0 {
			err := q.QueryRow(ctx, `SELECT c.id FROM recording_clips c JOIN recordings r ON r.id=c.recording_id
 WHERE c.id=$1 AND r.account_id=47`, row.ClipID).Scan(&id)
			if err != nil {
				return nil, fmt.Errorf("clip_id %d is not a catalogued account clip", row.ClipID)
			}
		} else {
			if !validNASRelativePath(row.RelativePath) {
				return nil, fmt.Errorf("%q is not a canonical relative path", row.RelativePath)
			}
			err := q.QueryRow(ctx, `SELECT c.id FROM recording_clips c JOIN recordings r ON r.id=c.recording_id
 WHERE r.account_id=47 AND c.display_path=$1`, row.RelativePath).Scan(&id)
			if err != nil {
				return nil, fmt.Errorf("%q does not name exactly one catalogued account clip", row.RelativePath)
			}
		}
		if !seen[id] {
			seen[id] = true
			ids = append(ids, id)
		}
	}
	return ids, nil
}

// validNASRelativePath mirrors the reconcile-side path rules: relative,
// slash-separated, no empty or dot segments.
func validNASRelativePath(path string) bool {
	return path != "" && path == strings.TrimSpace(path) && !strings.HasPrefix(path, "/") &&
		!strings.Contains(path, "//") && !strings.ContainsAny(path, "\\\x00") &&
		!strings.Contains(path, "/./") && !strings.HasSuffix(path, "/.") &&
		!strings.Contains(path, "/../") && !strings.HasSuffix(path, "/..") && path != "." && path != ".."
}

func nasGSSRosterSHA(raw []byte) string {
	sum := sha256.Sum256(raw)
	return hex.EncodeToString(sum[:])
}

func runNASGSSSourceHolds(ctx context.Context, cfg config.Config, args []string) {
	if len(args) < 1 {
		log.Fatal(nasGSSHoldsUsage)
	}
	switch args[0] {
	case "load":
		fs := flag.NewFlagSet("nas-gss-source-holds load", flag.ExitOnError)
		roster := fs.String("roster", "", "JSONL roster of GSS delivery source objects")
		expected := fs.String("expected-sha256", "", "reviewed roster digest")
		dryRun := fs.Bool("dry-run", false, "resolve and report only; write nothing")
		asJSON := fs.Bool("json", false, "emit a JSON summary")
		if fs.Parse(args[1:]) != nil || fs.NArg() != 0 || *roster == "" {
			log.Fatal(nasGSSHoldsUsage)
		}
		raw, err := os.ReadFile(*roster)
		if err != nil {
			log.Fatal("roster unreadable")
		}
		if *expected != "" && nasGSSRosterSHA(raw) != strings.ToLower(*expected) {
			log.Fatal("roster digest differs from the reviewed digest")
		}
		rows, err := parseNASGSSRoster(strings.NewReader(string(raw)))
		if err != nil {
			log.Fatal(err)
		}
		pool, err := r2RetireOpenPool(ctx, cfg, *dryRun)
		if err != nil {
			log.Fatal(err)
		}
		defer pool.Close()
		ids, err := nasGSSHoldClipIDs(ctx, pool, rows)
		if err != nil {
			log.Fatal(err)
		}
		generations := map[string]int{}
		for _, row := range rows {
			generations[row.Generation]++
		}
		names := make([]string, 0, len(generations))
		for generation := range generations {
			names = append(names, generation)
		}
		sort.Strings(names)
		added := 0
		if !*dryRun {
			tx, err := pool.Begin(ctx)
			if err != nil {
				log.Fatal(err)
			}
			defer tx.Rollback(ctx)
			// Append-only: the primary key makes a repeat a no-op.
			tag, err := tx.Exec(ctx, `INSERT INTO nas_cleanup_gss_source_holds(clip_id)
 SELECT unnest($1::bigint[]) ON CONFLICT (clip_id) DO NOTHING`, ids)
			if err != nil {
				log.Fatal("GSS hold import failed")
			}
			added = int(tag.RowsAffected())
			if err := tx.Commit(ctx); err != nil {
				log.Fatal("GSS hold import failed")
			}
		}
		summary := map[string]any{"phase": "GSS_SOURCE_HOLDS_IMPORTED", "dry_run": *dryRun,
			"roster_sha256": nasGSSRosterSHA(raw), "rows": len(rows), "clips": len(ids),
			"generations": names, "added": added}
		if *asJSON {
			_ = json.NewEncoder(os.Stdout).Encode(summary)
		} else {
			fmt.Printf("GSS source holds: %d rows, %d distinct clips, %d generations, %d added%s\n",
				len(rows), len(ids), len(names), added, map[bool]string{true: " (dry run)"}[*dryRun])
		}
	case "status":
		fs := flag.NewFlagSet("nas-gss-source-holds status", flag.ExitOnError)
		asJSON := fs.Bool("json", false, "emit JSON")
		if fs.Parse(args[1:]) != nil || fs.NArg() != 0 {
			log.Fatal(nasGSSHoldsUsage)
		}
		pool, err := r2RetireOpenPool(ctx, cfg, true)
		if err != nil {
			log.Fatal(err)
		}
		defer pool.Close()
		var count int64
		if err := pool.QueryRow(ctx, `SELECT count(*) FROM nas_cleanup_gss_source_holds`).Scan(&count); err != nil {
			log.Fatal("GSS holds unavailable")
		}
		if *asJSON {
			_ = json.NewEncoder(os.Stdout).Encode(map[string]any{"holds": count, "loaded": count > 0})
		} else {
			fmt.Printf("GSS source holds: %d (loaded: %t)\n", count, count > 0)
		}
	default:
		log.Fatal(nasGSSHoldsUsage)
	}
}
