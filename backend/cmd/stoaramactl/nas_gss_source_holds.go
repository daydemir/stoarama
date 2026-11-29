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
// proof that the roster was imported completely, so one import needs both the
// roster and the reviewed generations index (0280). The index is authoritative:
// per generation it carries the registry object key under the R2 generations
// prefix, that object's size and SHA-256, and the expected number of DISTINCT
// source clips. The import runs as one transaction under the roster's exclusive
// advisory lock, resolves every row to exactly one clip, refuses any generation
// whose loaded distinct-clip count differs from its expected count, refuses an
// index that drops a generation an earlier load recorded or changes a recorded
// registry, requires the live gss_public_generation_pin generation, refuses
// while a day permit is outstanding, and records one completion row the day
// lane requires before it may enable a plan or issue a permit. It is additive:
// the completion row never releases a hold, and there is no release operation.

const nasGSSHoldsUsage = `usage:
  stoaramactl nas-gss-source-holds load --roster FILE --generations FILE
      [--live-generation ID] [--expected-roster-sha256 SHA]
      [--expected-generations-sha256 SHA --json]
      JSONL roster; each line names one GSS delivery source object as
      {"generation":"<id>","relative_path":"<raw NAS path>"} or
      {"generation":"<id>","clip_id":N}. The generations file is a JSON list of
      {"generation":"<id>","rows":<expected distinct source clips>,
       "object_key":"datasets/.../public/generations/<id>.json",
       "size_bytes":N,"sha256":"<64 hex>"}
      covering every generation in the roster. The import refuses unless each
      generation loaded exactly its expected count of distinct clips, unless
      the index still covers every generation a previous load recorded with the
      same registry, unless it names the live public generation (read from
      gss_public_generation_pin unless --live-generation is given), and while
      any day permit is outstanding. Additive and idempotent; it never releases
      a hold.
  stoaramactl nas-gss-source-holds status [--json]`

type nasGSSHoldRow struct {
	Generation   string `json:"generation"`
	RelativePath string `json:"relative_path"`
	ClipID       int64  `json:"clip_id"`
}

// nasGSSGenerationsEntry is one reviewed generation: its registry object under
// the R2 generations prefix, that object's size and SHA-256, and its expected
// number of distinct source clips.
type nasGSSGenerationsEntry struct {
	Generation string `json:"generation"`
	Rows       int64  `json:"rows"`
	ObjectKey  string `json:"object_key"`
	SizeBytes  int64  `json:"size_bytes"`
	SHA256     string `json:"sha256"`
}

// nasGSSGenerationObject is one generation's recorded registry object.
type nasGSSGenerationObject struct {
	ObjectKey string `json:"object_key"`
	SizeBytes int64  `json:"size_bytes"`
	SHA256    string `json:"sha256"`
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

// nasGSSGenerationObjectKey is the registry object of one generation under the
// R2 generations prefix.
func nasGSSGenerationObjectKey(generation string) string {
	return "datasets/global-street-scores-delivery/47/public/generations/" + generation + ".json"
}

// parseNASGSSGenerations reads the reviewed generations index: one id, its
// registry object, that object's size and SHA-256, and its expected distinct
// source-clip count per entry, no repeats.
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
		if entry.ObjectKey != nasGSSGenerationObjectKey(entry.Generation) {
			return nil, fmt.Errorf("generations index entry %d names another registry object", i+1)
		}
		if entry.SizeBytes < 1 || entry.SizeBytes > 64<<20 {
			return nil, fmt.Errorf("generations index entry %d has an invalid registry size", i+1)
		}
		if decoded, err := hex.DecodeString(entry.SHA256); err != nil || len(decoded) != 32 || entry.SHA256 != strings.ToLower(entry.SHA256) {
			return nil, fmt.Errorf("generations index entry %d has an invalid registry sha256", i+1)
		}
		if seen[entry.Generation] {
			return nil, fmt.Errorf("generations index repeats generation %s", entry.Generation)
		}
		seen[entry.Generation] = true
	}
	return entries, nil
}

// nasGSSExpectedRows maps each pinned generation to its expected source rows,
// and each to the registry object the index recorded.
func nasGSSExpectedRows(entries []nasGSSGenerationsEntry) ([]string, map[string]int64, map[string]nasGSSGenerationObject) {
	ids := make([]string, 0, len(entries))
	expected := make(map[string]int64, len(entries))
	objects := make(map[string]nasGSSGenerationObject, len(entries))
	for _, entry := range entries {
		ids = append(ids, entry.Generation)
		expected[entry.Generation] = entry.Rows
		objects[entry.Generation] = nasGSSGenerationObject{ObjectKey: entry.ObjectKey, SizeBytes: entry.SizeBytes, SHA256: entry.SHA256}
	}
	sort.Strings(ids)
	return ids, expected, objects
}

type nasGSSHoldQuerier interface {
	Query(context.Context, string, ...any) (pgx.Rows, error)
	QueryRow(context.Context, string, ...any) pgx.Row
}

// nasGSSHoldClipIDs resolves each roster row to exactly one catalogued clip id
// and dedupes after resolution, so the same source clip may appear in several
// generations and by more than one identity (a path and its clip id) and counts
// once. A path naming zero clips, or more than one, stops the import and reports
// every clip it matched rather than guessing.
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

// nasGSSLoadCounts counts each generation's DISTINCT source clips and refuses
// any difference from the index, naming every generation that is missing,
// extra or short. A generation that names the same clip twice (by path and by
// id) counts once, so a repeated identity never satisfies an expected row.
func nasGSSLoadCounts(rows []nasGSSHoldRow, resolved map[string][]int64, ids []string, expected map[string]int64) (map[string]int64, error) {
	distinct := map[string]map[int64]bool{}
	for _, row := range rows {
		key := row.Generation + "\x00" + nasGSSRowIdentity(row)
		for _, id := range resolved[key] {
			if distinct[row.Generation] == nil {
				distinct[row.Generation] = map[int64]bool{}
			}
			distinct[row.Generation][id] = true
		}
	}
	counts := map[string]int64{}
	for generation, set := range distinct {
		counts[generation] = int64(len(set))
	}
	var problems []string
	for _, id := range ids {
		if got := counts[id]; got != expected[id] {
			problems = append(problems, fmt.Sprintf("%s loaded %d distinct clips of %d", id, got, expected[id]))
		}
	}
	for generation := range counts {
		if _, ok := expected[generation]; !ok {
			problems = append(problems, fmt.Sprintf("%s is not in the generations index", generation))
		}
	}
	if len(problems) > 0 {
		sort.Strings(problems)
		return nil, fmt.Errorf("GSS roster is incomplete: %s", strings.Join(problems, "; "))
	}
	return counts, nil
}

// nasGSSRowIdentity is the roster row's identity as the resolver keyed it.
func nasGSSRowIdentity(row nasGSSHoldRow) string {
	if row.ClipID > 0 {
		return fmt.Sprintf("clip:%d", row.ClipID)
	}
	return row.RelativePath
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

// nasGSSResolveCounts resolves the roster once and counts each generation's
// DISTINCT clips: the same clip supplied twice, by path and by id, counts once.
func nasGSSResolveCounts(ctx context.Context, q nasGSSHoldQuerier, rows []nasGSSHoldRow) (map[string][]int64, []int64, error) {
	perRow := make(map[string][]int64, len(rows))
	order := make([]int64, 0, len(rows))
	seen := map[int64]bool{}
	for _, row := range rows {
		ids, err := nasGSSHoldClipIDs(ctx, q, []nasGSSHoldRow{row})
		if err != nil {
			return nil, nil, err
		}
		key := row.Generation + "\x00" + nasGSSRowIdentity(row)
		perRow[key] = ids
		for _, id := range ids {
			if !seen[id] {
				seen[id] = true
				order = append(order, id)
			}
		}
	}
	return perRow, order, nil
}

// nasGSSImport is the loader's whole transaction: one generations index, the
// resolved holds, and one completion row whose counts must match the index. It
// returns the summary the caller reports; any error means nothing committed.
func nasGSSImport(ctx context.Context, tx pgx.Tx, rows []nasGSSHoldRow, ids []string, expected map[string]int64,
	objects map[string]nasGSSGenerationObject, loaded map[string]int64, clipIDs []int64, live string,
	rosterSHA, indexSHA string) (map[string]any, error) {
	// Loader exclusive, enable and permit shared: an import never races a permit.
	if _, err := tx.Exec(ctx, `SELECT nas_cleanup_gss_roster_lock(true)`); err != nil {
		return nil, errors.New("GSS roster lock unavailable")
	}
	var outstanding bool
	if err := tx.QueryRow(ctx, `SELECT EXISTS(SELECT 1 FROM nas_cleanup_day_units
 WHERE state='permitted' AND permit_expires_at IS NOT NULL AND permit_expires_at + interval '30 seconds' > clock_timestamp())`).Scan(&outstanding); err != nil {
		return nil, errors.New("day permit state unavailable")
	}
	if outstanding {
		return nil, errors.New("a day permit is still outstanding; import after it is receipted or expired")
	}
	// Generations only grow, and a recorded generation's registry never changes.
	var prevIDs []string
	var prevObjects []byte
	var prevFound bool
	if err := tx.QueryRow(ctx, `SELECT i.generations,i.objects::text FROM nas_cleanup_gss_roster_loads l
 JOIN nas_cleanup_gss_generation_indexes i ON i.generations_sha256=l.generations_sha256
 ORDER BY l.id DESC LIMIT 1`).Scan(&prevIDs, &prevObjects); err == nil {
		prevFound = true
	} else if !errors.Is(err, pgx.ErrNoRows) {
		return nil, errors.New("GSS generations index unavailable")
	}
	if prevFound {
		var recorded map[string]nasGSSGenerationObject
		if json.Unmarshal(prevObjects, &recorded) != nil {
			return nil, errors.New("GSS generations index unavailable")
		}
		if len(ids) < len(prevIDs) {
			return nil, fmt.Errorf("GSS generations index has %d generations, fewer than the previous load's %d", len(ids), len(prevIDs))
		}
		for _, id := range prevIDs {
			now, ok := objects[id]
			was, had := recorded[id]
			if !ok || !had {
				return nil, fmt.Errorf("GSS generations index drops generation %s a previous load recorded", id)
			}
			if now != was {
				return nil, fmt.Errorf("GSS generations index changes the recorded registry of generation %s", id)
			}
		}
	}
	if _, ok := objects[live]; !ok {
		return nil, fmt.Errorf("GSS generations index omits the live generation %s", live)
	}
	expectedJSON, _ := json.Marshal(expected)
	objectsJSON, _ := json.Marshal(objects)
	if _, err := tx.Exec(ctx, `INSERT INTO nas_cleanup_gss_generation_indexes(generations_sha256,generations,objects,expected)
 VALUES($1,$2,$3::jsonb,$4::jsonb) ON CONFLICT (generations_sha256) DO NOTHING`, indexSHA, ids, string(objectsJSON), string(expectedJSON)); err != nil {
		return nil, errors.New("GSS generations index import failed")
	}
	var stored []string
	var storedExpected, storedObjects []byte
	if err := tx.QueryRow(ctx, `SELECT generations,expected::text,objects::text FROM nas_cleanup_gss_generation_indexes
 WHERE generations_sha256=$1`, indexSHA).Scan(&stored, &storedExpected, &storedObjects); err != nil {
		return nil, errors.New("GSS generations index import failed")
	}
	// jsonb may reorder object keys, so compare decoded values, not text.
	var recordedExpected map[string]int64
	var recordedObjects map[string]nasGSSGenerationObject
	if json.Unmarshal(storedExpected, &recordedExpected) != nil || json.Unmarshal(storedObjects, &recordedObjects) != nil ||
		fmt.Sprint(stored) != fmt.Sprint(ids) || !maps.Equal(recordedExpected, expected) || !maps.Equal(recordedObjects, objects) {
		return nil, errors.New("a different generations index is already recorded under this digest")
	}
	// Append-only: the primary key makes a repeat a no-op.
	tag, err := tx.Exec(ctx, `INSERT INTO nas_cleanup_gss_source_holds(clip_id)
 SELECT unnest($1::bigint[]) ON CONFLICT (clip_id) DO NOTHING`, clipIDs)
	if err != nil {
		return nil, errors.New("GSS hold import failed")
	}
	added := int(tag.RowsAffected())
	countsJSON, _ := json.Marshal(loaded)
	// rows_loaded is the sum of the per-generation DISTINCT clip counts, which
	// the 0280 trigger requires to equal the index's expected total; clips is
	// the distinct set across generations (a clip shared by two counts once).
	if _, err := tx.Exec(ctx, `INSERT INTO nas_cleanup_gss_roster_loads(roster_sha256,generations_sha256,live_generation,counts,rows_expected,rows_loaded,clips,added)
 SELECT $1,$2,$3,$4::jsonb,s.total,s.total,$5,$6 FROM
  (SELECT coalesce(sum(v::bigint),0) total FROM jsonb_each_text($4::jsonb) x(k,v)) s`,
		rosterSHA, indexSHA, live, string(countsJSON), len(clipIDs), added); err != nil {
		return nil, errors.New("GSS roster completion record failed")
	}
	return map[string]any{"phase": "GSS_SOURCE_HOLDS_IMPORTED", "roster_sha256": rosterSHA,
		"generations_sha256": indexSHA, "live_generation": live, "rows": len(rows), "clips": len(clipIDs),
		"generations": ids, "counts": loaded, "added": added}, nil
}

// nasGSSLiveGeneration reads the live public generation pointer the server
// serves (gss_public_generation_pin, 0268), or the operator's explicit id. An
// explicit id must be the recorded pin: the index may not cover a generation
// the database has not pinned.
func nasGSSLiveGeneration(ctx context.Context, q nasGSSHoldQuerier, explicit string) (string, error) {
	var pinned string
	if err := q.QueryRow(ctx, `SELECT generation FROM gss_public_generation_pin`).Scan(&pinned); err != nil {
		if errors.Is(err, pgx.ErrNoRows) {
			return "", errors.New("the live public generation pin is missing")
		}
		return "", errors.New("the live public generation pin is unavailable")
	}
	if explicit != "" && explicit != pinned {
		return "", fmt.Errorf("--live-generation %s is not the pinned public generation %s", explicit, pinned)
	}
	return pinned, nil
}

func runNASGSSSourceHolds(ctx context.Context, cfg config.Config, args []string) {
	if len(args) < 1 {
		log.Fatal(nasGSSHoldsUsage)
	}
	switch args[0] {
	case "load":
		fs := flag.NewFlagSet("nas-gss-source-holds load", flag.ExitOnError)
		roster := fs.String("roster", "", "JSONL roster of GSS delivery source objects")
		generations := fs.String("generations", "", "JSON list of every generation id, its registry object and its expected distinct clips")
		live := fs.String("live-generation", "", "the live public generation, which must match gss_public_generation_pin")
		expectedRoster := fs.String("expected-roster-sha256", "", "reviewed roster digest")
		expectedIndex := fs.String("expected-generations-sha256", "", "reviewed generations index digest")
		asJSON := fs.Bool("json", false, "emit a JSON summary")
		if fs.Parse(args[1:]) != nil || fs.NArg() != 0 || *roster == "" || *generations == "" {
			log.Fatal(nasGSSHoldsUsage)
		}
		summary, err := loadNASGSSRoster(ctx, cfg, *roster, *generations, *live, *expectedRoster, *expectedIndex)
		if err != nil {
			log.Fatal(err)
		}
		if *asJSON {
			_ = json.NewEncoder(os.Stdout).Encode(summary)
		} else {
			fmt.Printf("GSS source holds: %d rows, %d distinct clips, %d generations complete (live %s), %d added\n",
				summary["rows"], summary["clips"], len(summary["generations"].([]string)), summary["live_generation"], summary["added"])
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
		var completed, index, live *string
		if err := pool.QueryRow(ctx, `SELECT (SELECT count(*) FROM nas_cleanup_gss_source_holds),
  (SELECT roster_sha256 FROM nas_cleanup_gss_roster_loads ORDER BY id DESC LIMIT 1),
  (SELECT generations_sha256 FROM nas_cleanup_gss_roster_loads ORDER BY id DESC LIMIT 1),
  (SELECT live_generation FROM nas_cleanup_gss_roster_loads ORDER BY id DESC LIMIT 1)`).Scan(&holds, &completed, &index, &live); err != nil {
			log.Fatal("GSS holds unavailable")
		}
		if *asJSON {
			_ = json.NewEncoder(os.Stdout).Encode(map[string]any{"holds": holds, "loaded": completed != nil,
				"roster_sha256": completed, "generations_sha256": index, "live_generation": live})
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
func loadNASGSSRoster(ctx context.Context, cfg config.Config, rosterPath, generationsPath, liveFlag, expectedRoster, expectedIndex string) (map[string]any, error) {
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
	ids, expected, objects := nasGSSExpectedRows(entries)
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
	live, err := nasGSSLiveGeneration(ctx, tx, liveFlag)
	if err != nil {
		return nil, err
	}
	resolved, clipIDs, err := nasGSSResolveCounts(ctx, tx, rows)
	if err != nil {
		return nil, err
	}
	loaded, err := nasGSSLoadCounts(rows, resolved, ids, expected)
	if err != nil {
		return nil, err
	}
	summary, err := nasGSSImport(ctx, tx, rows, ids, expected, objects, loaded, clipIDs, live, rosterSHA, indexSHA)
	if err != nil {
		return nil, err
	}
	if err := tx.Commit(ctx); err != nil {
		return nil, errors.New("GSS hold import failed")
	}
	return summary, nil
}
