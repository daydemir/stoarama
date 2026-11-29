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
	"maps"
	"os"
	"sort"
	"strconv"
	"strings"

	"github.com/daydemir/stoarama/backend/internal/config"
	"github.com/jackc/pgx/v5"
)

// nas_cleanup_gss_source_holds (0261) holds the source objects of GSS delivery
// generations. Deniz, Nov 29: protect the source objects of ALL GSS delivery
// generations, not only the live one and its rollback. A hold row alone is not
// proof that the roster was imported completely, so one import now needs both
// the roster and the reviewed generations index (0280): every generation id
// with its expected source-row count. The import runs as one transaction under
// the roster's exclusive advisory lock, resolves every row to exactly one
// clip, refuses any generation whose loaded count differs from its expected
// count, and records one completion row the day lane requires before it may
// enable a plan or issue a permit. It is additive: the completion row never
// releases a hold, and there is no release operation here.

const nasGSSHoldsUsage = `usage:
  stoaramactl nas-gss-source-holds load --roster FILE --generations FILE
      [--expected-roster-sha256 SHA --expected-generations-sha256 SHA --json]
      JSONL roster; each line names one GSS delivery source object as
      {"generation":"<id>","relative_path":"<raw NAS path>"} or
      {"generation":"<id>","clip_id":N}. The generations file is a JSON list of
      {"generation":"<id>","rows":<expected source rows>} covering every
      generation in the roster; the import refuses unless each generation
      loaded exactly its expected count. Additive and idempotent; it never
      releases a hold.
  stoaramactl nas-gss-source-holds status [--json]`

type nasGSSHoldRow struct {
	Generation   string `json:"generation"`
	RelativePath string `json:"relative_path"`
	ClipID       int64  `json:"clip_id"`
}

// nasGSSGenerationsEntry is one reviewed generation and its expected number of
// source rows.
type nasGSSGenerationsEntry struct {
	Generation string `json:"generation"`
	Rows       int64  `json:"rows"`
}

// parseNASGSSRoster validates the roster without touching the database: every
// line names a generation and exactly one identity. A source clip may appear in
// more than one generation (the later resolution dedupes it); one generation
// may not name the same identity twice.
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
		key = row.Generation + "\x00" + key
		if seen[key] {
			return nil, fmt.Errorf("roster line %d repeats generation %s identity %s", line, row.Generation, key[len(row.Generation)+1:])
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

// parseNASGSSGenerations reads the reviewed generations index: one id and its
// expected source-row count per entry, no repeats.
func parseNASGSSGenerations(r io.Reader) ([]nasGSSGenerationsEntry, error) {
	var entries []nasGSSGenerationsEntry
	decoder := json.NewDecoder(r)
	decoder.DisallowUnknownFields()
	if err := decoder.Decode(&entries); err != nil {
		return nil, fmt.Errorf("generations index is not a JSON list")
	}
	if decoder.More() {
		return nil, errors.New("generations index has trailing data")
	}
	if len(entries) == 0 {
		return nil, errors.New("generations index is empty")
	}
	seen := map[string]bool{}
	for i, entry := range entries {
		if entry.Generation != strings.TrimSpace(entry.Generation) || entry.Generation == "" || len(entry.Generation) > 200 {
			return nil, fmt.Errorf("generations index entry %d has no generation", i+1)
		}
		if entry.Rows < 1 || entry.Rows > 1<<30 {
			return nil, fmt.Errorf("generations index entry %d has an invalid row count", i+1)
		}
		if seen[entry.Generation] {
			return nil, fmt.Errorf("generations index repeats generation %s", entry.Generation)
		}
		seen[entry.Generation] = true
	}
	return entries, nil
}

// nasGSSExpectedRows maps each pinned generation to its expected source rows.
func nasGSSExpectedRows(entries []nasGSSGenerationsEntry) ([]string, map[string]int64) {
	ids := make([]string, 0, len(entries))
	expected := make(map[string]int64, len(entries))
	for _, entry := range entries {
		ids = append(ids, entry.Generation)
		expected[entry.Generation] = entry.Rows
	}
	sort.Strings(ids)
	return ids, expected
}

type nasGSSHoldQuerier interface {
	Query(context.Context, string, ...any) (pgx.Rows, error)
	QueryRow(context.Context, string, ...any) pgx.Row
}

// nasGSSHoldClipIDs resolves each roster row to exactly one catalogued clip id
// and dedupes after resolution, so the same source clip may appear in several
// generations. A path naming zero clips, or more than one, stops the import and
// reports every clip it matched rather than guessing.
func nasGSSHoldClipIDs(ctx context.Context, q nasGSSHoldQuerier, rows []nasGSSHoldRow) ([]int64, error) {
	const byPath = `SELECT c.id FROM recording_clips c JOIN recordings r ON r.id=c.recording_id
 WHERE r.account_id=47 AND c.display_path=$1 ORDER BY c.id`
	const byClip = `SELECT c.id FROM recording_clips c JOIN recordings r ON r.id=c.recording_id
 WHERE r.account_id=47 AND c.id=$1 ORDER BY c.id`
	ids := make([]int64, 0, len(rows))
	seen := map[int64]bool{}
	for _, row := range rows {
		label, sql, arg := fmt.Sprintf("clip_id %d", row.ClipID), byClip, any(row.ClipID)
		if row.ClipID == 0 {
			if !validNASRelativePath(row.RelativePath) {
				return nil, fmt.Errorf("%q is not a canonical relative path", row.RelativePath)
			}
			label, sql, arg = fmt.Sprintf("path %q", row.RelativePath), byPath, any(row.RelativePath)
		}
		matched, err := q.Query(ctx, sql, arg)
		if err != nil {
			return nil, fmt.Errorf("%s could not be resolved", label)
		}
		var found []int64
		for matched.Next() {
			var id int64
			if err := matched.Scan(&id); err != nil {
				matched.Close()
				return nil, fmt.Errorf("%s could not be resolved", label)
			}
			found = append(found, id)
		}
		matched.Close()
		if err := matched.Err(); err != nil {
			return nil, fmt.Errorf("%s could not be resolved", label)
		}
		switch len(found) {
		case 0:
			return nil, fmt.Errorf("%s names no catalogued account clip", label)
		case 1:
		default:
			return nil, fmt.Errorf("%s resolves to more than one clip: %s", label, nasGSSClipIDs(found))
		}
		if !seen[found[0]] {
			seen[found[0]] = true
			ids = append(ids, found[0])
		}
	}
	return ids, nil
}

func nasGSSClipIDs(ids []int64) string {
	parts := make([]string, len(ids))
	for i, id := range ids {
		parts[i] = strconv.FormatInt(id, 10)
	}
	return strings.Join(parts, ", ")
}

// nasGSSLoadCounts counts the roster's rows per generation and refuses any
// difference from the index, naming every generation that is missing, extra or
// short. A refused import writes nothing.
func nasGSSLoadCounts(rows []nasGSSHoldRow, ids []string, expected map[string]int64) (map[string]int64, error) {
	loaded := map[string]int64{}
	for _, row := range rows {
		loaded[row.Generation]++
	}
	var problems []string
	for _, id := range ids {
		if got := loaded[id]; got != expected[id] {
			problems = append(problems, fmt.Sprintf("%s loaded %d of %d", id, got, expected[id]))
		}
	}
	for generation := range loaded {
		if _, ok := expected[generation]; !ok {
			problems = append(problems, fmt.Sprintf("%s is not in the generations index", generation))
		}
	}
	if len(problems) > 0 {
		sort.Strings(problems)
		return nil, fmt.Errorf("GSS roster is incomplete: %s", strings.Join(problems, "; "))
	}
	return loaded, nil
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

// nasGSSImport is the loader's whole transaction: one generations index, the
// resolved holds, and one completion row whose counts must match the index.
// It returns the summary the caller reports; any error means nothing committed.
func nasGSSImport(ctx context.Context, tx pgx.Tx, rows []nasGSSHoldRow, ids []string, expected map[string]int64,
	loaded map[string]int64, rosterSHA, indexSHA string) (map[string]any, error) {
	// Loader exclusive, enable and permit shared: an import never races a permit.
	if _, err := tx.Exec(ctx, `SELECT nas_cleanup_gss_roster_lock(true)`); err != nil {
		return nil, errors.New("GSS roster lock unavailable")
	}
	expectedJSON, _ := json.Marshal(expected)
	if _, err := tx.Exec(ctx, `INSERT INTO nas_cleanup_gss_generation_indexes(generations_sha256,generations,expected)
 VALUES($1,$2,$3::jsonb) ON CONFLICT (generations_sha256) DO NOTHING`, indexSHA, ids, string(expectedJSON)); err != nil {
		return nil, errors.New("GSS generations index import failed")
	}
	var stored []string
	var storedExpected []byte
	if err := tx.QueryRow(ctx, `SELECT generations,expected::text FROM nas_cleanup_gss_generation_indexes
 WHERE generations_sha256=$1`, indexSHA).Scan(&stored, &storedExpected); err != nil {
		return nil, errors.New("GSS generations index import failed")
	}
	// jsonb may reorder object keys, so compare decoded values, not text.
	var recorded map[string]int64
	if json.Unmarshal(storedExpected, &recorded) != nil || fmt.Sprint(stored) != fmt.Sprint(ids) ||
		!maps.Equal(recorded, expected) {
		return nil, errors.New("a different generations index is already recorded under this digest")
	}
	clipIDs, err := nasGSSHoldClipIDs(ctx, tx, rows)
	if err != nil {
		return nil, err
	}
	// Append-only: the primary key makes a repeat a no-op.
	tag, err := tx.Exec(ctx, `INSERT INTO nas_cleanup_gss_source_holds(clip_id)
 SELECT unnest($1::bigint[]) ON CONFLICT (clip_id) DO NOTHING`, clipIDs)
	if err != nil {
		return nil, errors.New("GSS hold import failed")
	}
	added := int(tag.RowsAffected())
	countsJSON, _ := json.Marshal(loaded)
	if _, err := tx.Exec(ctx, `INSERT INTO nas_cleanup_gss_roster_loads(roster_sha256,generations_sha256,counts,rows_expected,rows_loaded,clips,added)
 VALUES($1,$2,$3::jsonb,$4,$4,$5,$6)`, rosterSHA, indexSHA, string(countsJSON), int64(len(rows)), len(clipIDs), added); err != nil {
		return nil, errors.New("GSS roster completion record failed")
	}
	return map[string]any{"phase": "GSS_SOURCE_HOLDS_IMPORTED", "roster_sha256": rosterSHA,
		"generations_sha256": indexSHA, "rows": len(rows), "clips": len(clipIDs),
		"generations": ids, "counts": loaded, "added": added}, nil
}

func runNASGSSSourceHolds(ctx context.Context, cfg config.Config, args []string) {
	if len(args) < 1 {
		log.Fatal(nasGSSHoldsUsage)
	}
	switch args[0] {
	case "load":
		fs := flag.NewFlagSet("nas-gss-source-holds load", flag.ExitOnError)
		roster := fs.String("roster", "", "JSONL roster of GSS delivery source objects")
		generations := fs.String("generations", "", "JSON list of every generation id and its expected row count")
		expectedRoster := fs.String("expected-roster-sha256", "", "reviewed roster digest")
		expectedIndex := fs.String("expected-generations-sha256", "", "reviewed generations index digest")
		asJSON := fs.Bool("json", false, "emit a JSON summary")
		if fs.Parse(args[1:]) != nil || fs.NArg() != 0 || *roster == "" || *generations == "" {
			log.Fatal(nasGSSHoldsUsage)
		}
		summary, err := loadNASGSSRoster(ctx, cfg, *roster, *generations, *expectedRoster, *expectedIndex)
		if err != nil {
			log.Fatal(err)
		}
		if *asJSON {
			_ = json.NewEncoder(os.Stdout).Encode(summary)
		} else {
			fmt.Printf("GSS source holds: %d rows, %d distinct clips, %d generations complete, %d added\n",
				summary["rows"], summary["clips"], len(summary["generations"].([]string)), summary["added"])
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
		var holds int64
		var completed, index *string
		if err := pool.QueryRow(ctx, `SELECT (SELECT count(*) FROM nas_cleanup_gss_source_holds),
  (SELECT roster_sha256 FROM nas_cleanup_gss_roster_loads ORDER BY id DESC LIMIT 1),
  (SELECT generations_sha256 FROM nas_cleanup_gss_roster_loads ORDER BY id DESC LIMIT 1)`).Scan(&holds, &completed, &index); err != nil {
			log.Fatal("GSS holds unavailable")
		}
		if *asJSON {
			_ = json.NewEncoder(os.Stdout).Encode(map[string]any{"holds": holds, "loaded": completed != nil,
				"roster_sha256": completed, "generations_sha256": index})
		} else {
			loaded := "never"
			if completed != nil {
				loaded = *completed
			}
			fmt.Printf("GSS source holds: %d (complete roster: %t, roster %s)\n", holds, completed != nil, loaded)
		}
	default:
		log.Fatal(nasGSSHoldsUsage)
	}
}

// loadNASGSSRoster validates both files, resolves the roster in one transaction
// and records the completion row. A partial import never commits.
func loadNASGSSRoster(ctx context.Context, cfg config.Config, rosterPath, generationsPath, expectedRoster, expectedIndex string) (map[string]any, error) {
	raw, err := os.ReadFile(rosterPath)
	if err != nil {
		return nil, errors.New("roster unreadable")
	}
	indexRaw, err := os.ReadFile(generationsPath)
	if err != nil {
		return nil, errors.New("generations index unreadable")
	}
	rosterSHA, indexSHA := nasGSSRosterSHA(raw), nasGSSRosterSHA(indexRaw)
	if expectedRoster != "" && rosterSHA != strings.ToLower(expectedRoster) {
		return nil, errors.New("roster digest differs from the reviewed digest")
	}
	if expectedIndex != "" && indexSHA != strings.ToLower(expectedIndex) {
		return nil, errors.New("generations index digest differs from the reviewed digest")
	}
	rows, err := parseNASGSSRoster(strings.NewReader(string(raw)))
	if err != nil {
		return nil, err
	}
	entries, err := parseNASGSSGenerations(strings.NewReader(string(indexRaw)))
	if err != nil {
		return nil, err
	}
	ids, expected := nasGSSExpectedRows(entries)
	loaded, err := nasGSSLoadCounts(rows, ids, expected)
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
	summary, err := nasGSSImport(ctx, tx, rows, ids, expected, loaded, rosterSHA, indexSHA)
	if err != nil {
		return nil, err
	}
	if err := tx.Commit(ctx); err != nil {
		return nil, errors.New("GSS hold import failed")
	}
	return summary, nil
}
