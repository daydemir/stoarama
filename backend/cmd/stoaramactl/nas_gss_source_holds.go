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
// advisory lock, bulk-loads the roster into a temporary table and resolves every
// row to exactly one clip with set joins (a roster of 1.1M rows must not cost
// one round trip per row), refuses any generation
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
      {"generation":"<id>","clip_id":N}, optionally attributed to the stitched
      delivery output it was stitched into with
      "output_key", "output_size_bytes" and (single-part MD5) "output_etag".
      A line with no output is a generation source the day lane keeps held.
      The generations file is a JSON list of
      {"generation":"<id>","rows":<expected distinct source clips>,
       "object_key":"datasets/.../public/generations/<id>.json",
       "size_bytes":N,"sha256":"<64 hex>"}
      covering every generation in the roster. The import refuses unless each
      generation loaded exactly its expected count of distinct clips, unless
      the index still covers every generation a previous load recorded with the
      same registry, unless it names the live public generation (read from
      gss_public_generation_pin unless --live-generation is given), and while
      any day permit is outstanding. It records the live and rollback
      generations (the previous load's live one), the per-generation source
      clips and the attributed outputs; a non-Keep-Everything day unit is held
      only while a live or rollback output it sources is not proven present in
      R2. Additive and idempotent; it never releases a hold.
  stoaramactl nas-gss-source-holds status [--json]`

type nasGSSHoldRow struct {
	Generation   string `json:"generation"`
	RelativePath string `json:"relative_path"`
	ClipID       int64  `json:"clip_id"`
	// OutputKey and OutputSizeBytes attribute this roster line to one stitched
	// delivery output of its generation: the registry object key and its size.
	// They are optional as a pair: a line that names neither is a generation
	// source with no recorded output, which 0281 holds until a load attributes
	// it. OutputETag is the registry's etag when it is a single-part MD5, and
	// empty for a multipart upload.
	OutputKey       string `json:"output_key"`
	OutputSizeBytes int64  `json:"output_size_bytes"`
	OutputETag      string `json:"output_etag"`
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
// may not name the same identity and output twice. A line that names an output
// must name its registry key, size and (single-part MD5) etag; a line that
// names none is a generation source with no recorded output.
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
		if err := nasGSSOutputIdentity(row, line); err != nil {
			return nil, err
		}
		key := row.RelativePath
		if row.ClipID > 0 {
			key = fmt.Sprintf("clip:%d", row.ClipID)
		}
		key = row.Generation + "\x00" + key + "\x00" + row.OutputKey
		if seen[key] {
			return nil, fmt.Errorf("roster line %d repeats generation %s identity %s output %s", line, row.Generation,
				key[len(row.Generation)+1:], row.OutputKey)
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

// nasGSSOutputIdentity validates a line's optional output attribution: an
// output key and a positive size, or neither; an empty etag means the registry
// records a multipart upload, and otherwise it must be one lowercase 32-hex MD5.
// It also refuses an output key outside the reviewed delivery prefix, so a
// roster can never point the day lane's HEAD at an object it does not own.
func nasGSSOutputIdentity(row nasGSSHoldRow, line int) error {
	if row.OutputKey == "" {
		if row.OutputSizeBytes != 0 || row.OutputETag != "" {
			return fmt.Errorf("roster line %d names an output size or etag without an output key", line)
		}
		return nil
	}
	if row.OutputKey != strings.TrimSpace(row.OutputKey) || len(row.OutputKey) > 1024 {
		return fmt.Errorf("roster line %d has a padded or overlong output key", line)
	}
	if !strings.HasPrefix(row.OutputKey, nasGSSOutputPrefix) || len(row.OutputKey) == len(nasGSSOutputPrefix) {
		return fmt.Errorf("roster line %d names an output outside %s", line, nasGSSOutputPrefix)
	}
	if row.OutputSizeBytes < 1 || row.OutputSizeBytes > 1<<40 {
		return fmt.Errorf("roster line %d has an invalid output size", line)
	}
	if row.OutputETag != "" {
		if decoded, err := hex.DecodeString(row.OutputETag); err != nil || len(decoded) != 16 || row.OutputETag != strings.ToLower(row.OutputETag) {
			return fmt.Errorf("roster line %d has an invalid single-part output etag", line)
		}
	}
	return nil
}

// nasGSSOutputPrefix is where a GSS generation's stitched delivery outputs live
// in R2: the assets prefix (build_generation.py) and the joined collation keys.
const nasGSSOutputPrefix = "datasets/global-street-scores-delivery/47/"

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

// nasGSSRowLabel names one roster row the way a refusal reports it.
func nasGSSRowLabel(row nasGSSHoldRow) string {
	if row.ClipID > 0 {
		return fmt.Sprintf("clip_id %d", row.ClipID)
	}
	return fmt.Sprintf("path %q", row.RelativePath)
}

// nasGSSResolutionError is the refusal for one row that did not match exactly
// one catalogued account clip: zero matches, or every clip it matched.
func nasGSSResolutionError(label string, found []int64) error {
	if len(found) == 0 {
		return fmt.Errorf("%s names no catalogued account clip", label)
	}
	return fmt.Errorf("%s resolves to more than one clip: %s", label, nasGSSClipIDs(found))
}

func nasGSSClipIDs(ids []int64) string {
	parts := make([]string, len(ids))
	for i, id := range ids {
		parts[i] = strconv.FormatInt(id, 10)
	}
	return strings.Join(parts, ", ")
}

// nasGSSResolutionListLimit bounds how many offending roster rows one refusal
// names; a roster of a million rows may name many.
const nasGSSResolutionListLimit = 10

// nasGSSLoadStatementTimeout bounds the set statements of one import. The load
// is set-based, so it no longer costs one round trip per roster row; a million
// rows of joins and one COPY still need more than the pool's 120s default.
const nasGSSLoadStatementTimeout = "15min"

// nasGSSCompareCounts refuses any generation whose loaded DISTINCT clip count
// differs from the index, naming every generation that is missing, extra or
// short. A generation that names the same clip twice (by path and by id) counts
// once, so a repeated identity never satisfies an expected row.
func nasGSSCompareCounts(counts map[string]int64, ids []string, expected map[string]int64) (map[string]int64, error) {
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

// The roster and its resolution live in two TEMP tables of the import
// transaction: one bulk COPY of every row, then two set joins (by path and by
// clip id) that are the per-row resolver's query, run once for the whole
// roster. A million-row roster costs one round trip per statement, not per row.
const (
	nasGSSRosterTable = "nas_gss_roster_import"
	// path_ok carries validNASRelativePath from the client, so the set-based
	// refusal classifies a non-canonical path row exactly as the per-row
	// resolver did (before its lookup, never by its match count).
	nasGSSLoadRosterDDL = `CREATE TEMP TABLE nas_gss_roster_import(
 ordinal bigint PRIMARY KEY, generation text NOT NULL, relative_path text NOT NULL, clip_id bigint NOT NULL,
 path_ok boolean NOT NULL, output_key text NOT NULL, output_size_bytes bigint NOT NULL, output_etag text NOT NULL
) ON COMMIT DROP`
	nasGSSMatchDDL = `CREATE TEMP TABLE nas_gss_roster_matches(
 ordinal bigint NOT NULL, clip_id bigint NOT NULL
) ON COMMIT DROP`
)

// nasGSSResolveRoster bulk-loads the roster into the transaction's TEMP table
// and resolves it with the per-row resolver's match rule, once for every row:
// a path row matches recording_clips.display_path, a clip row matches
// recording_clips.id, and both require the clip's recording to belong to the
// GSS account.
func nasGSSResolveRoster(ctx context.Context, tx pgx.Tx, rows []nasGSSHoldRow) error {
	if _, err := tx.Exec(ctx, nasGSSLoadRosterDDL); err != nil {
		return errors.New("GSS roster import failed")
	}
	copied, err := tx.CopyFrom(ctx, pgx.Identifier{nasGSSRosterTable},
		[]string{"ordinal", "generation", "relative_path", "clip_id", "path_ok", "output_key", "output_size_bytes", "output_etag"},
		pgx.CopyFromSlice(len(rows), func(i int) ([]any, error) {
			row := rows[i]
			pathOK := row.ClipID > 0 || validNASRelativePath(row.RelativePath)
			return []any{int64(i + 1), row.Generation, row.RelativePath, row.ClipID, pathOK,
				row.OutputKey, row.OutputSizeBytes, row.OutputETag}, nil
		}))
	if err != nil {
		return errors.New("GSS roster import failed")
	}
	if copied != int64(len(rows)) {
		return errors.New("GSS roster import failed")
	}
	if _, err := tx.Exec(ctx, nasGSSMatchDDL); err != nil {
		return errors.New("GSS roster import failed")
	}
	// Two joins rather than one OR, so each side can use its own index.
	if _, err := tx.Exec(ctx, `
 INSERT INTO nas_gss_roster_matches(ordinal,clip_id)
 SELECT i.ordinal,c.id FROM nas_gss_roster_import i
 JOIN recording_clips c ON c.display_path=i.relative_path
 JOIN recordings r ON r.id=c.recording_id AND r.account_id=47
 WHERE i.clip_id=0 AND i.path_ok`); err != nil {
		return errors.New("GSS roster import failed")
	}
	if _, err := tx.Exec(ctx, `
 INSERT INTO nas_gss_roster_matches(ordinal,clip_id)
 SELECT i.ordinal,c.id FROM nas_gss_roster_import i
 JOIN recording_clips c ON c.id=i.clip_id
 JOIN recordings r ON r.id=c.recording_id AND r.account_id=47
 WHERE i.clip_id<>0`); err != nil {
		return errors.New("GSS roster import failed")
	}
	if _, err := tx.Exec(ctx, `CREATE INDEX ON nas_gss_roster_matches(ordinal);
 CREATE INDEX ON nas_gss_roster_matches(clip_id)`); err != nil {
		return errors.New("GSS roster import failed")
	}
	return nil
}

// nasGSSRefuseUnresolved refuses a roster whose rows did not each resolve to
// exactly one catalogued clip, naming the first offending rows in roster order
// (a path naming zero clips, or more than one, is never guessed). Up to
// nasGSSResolutionListLimit rows are listed; a single offender's message is
// exactly the per-row resolver's.
func nasGSSRefuseUnresolved(ctx context.Context, tx pgx.Tx) error {
	var bad int64
	if err := tx.QueryRow(ctx, `
 SELECT count(*) FROM (
  SELECT i.ordinal FROM nas_gss_roster_import i
  LEFT JOIN nas_gss_roster_matches m ON m.ordinal=i.ordinal
  GROUP BY i.ordinal,i.path_ok
  HAVING NOT i.path_ok OR count(m.clip_id)<>1) b`).Scan(&bad); err != nil {
		return errors.New("GSS roster import failed")
	}
	if bad == 0 {
		return nil
	}
	found, err := tx.Query(ctx, `
 SELECT i.relative_path,i.clip_id,i.path_ok,coalesce(array_agg(m.clip_id ORDER BY m.clip_id)
   FILTER (WHERE m.clip_id IS NOT NULL),'{}'::bigint[]) ids
 FROM nas_gss_roster_import i
 LEFT JOIN nas_gss_roster_matches m ON m.ordinal=i.ordinal
 GROUP BY i.ordinal,i.relative_path,i.clip_id,i.path_ok
 HAVING NOT i.path_ok OR count(m.clip_id)<>1
 ORDER BY i.ordinal LIMIT $1`, nasGSSResolutionListLimit)
	if err != nil {
		return errors.New("GSS roster import failed")
	}
	defer found.Close()
	var problems []string
	for found.Next() {
		var relativePath string
		var clipID int64
		var pathOK bool
		var ids []int64
		if err := found.Scan(&relativePath, &clipID, &pathOK, &ids); err != nil {
			return errors.New("GSS roster import failed")
		}
		if !pathOK {
			problems = append(problems, fmt.Sprintf("%q is not a canonical relative path", relativePath))
			continue
		}
		problems = append(problems, nasGSSResolutionError(nasGSSRowLabel(nasGSSHoldRow{RelativePath: relativePath, ClipID: clipID}), ids).Error())
	}
	if err := found.Err(); err != nil {
		return errors.New("GSS roster import failed")
	}
	if len(problems) == 1 {
		return errors.New(problems[0])
	}
	return fmt.Errorf("%d GSS roster rows do not resolve to exactly one clip: %s", bad, strings.Join(problems, "; "))
}

// nasGSSLoadedCounts computes each generation's DISTINCT source clips and the
// distinct clips across the whole roster, from the resolved TEMP tables.
func nasGSSLoadedCounts(ctx context.Context, tx pgx.Tx) (map[string]int64, int64, error) {
	rows, err := tx.Query(ctx, `
 SELECT i.generation,count(DISTINCT m.clip_id)
 FROM nas_gss_roster_import i
 JOIN nas_gss_roster_matches m ON m.ordinal=i.ordinal
 GROUP BY i.generation`)
	if err != nil {
		return nil, 0, errors.New("GSS roster import failed")
	}
	counts := map[string]int64{}
	for rows.Next() {
		var generation string
		var count int64
		if err := rows.Scan(&generation, &count); err != nil {
			rows.Close()
			return nil, 0, errors.New("GSS roster import failed")
		}
		counts[generation] = count
	}
	rows.Close()
	if err := rows.Err(); err != nil {
		return nil, 0, errors.New("GSS roster import failed")
	}
	var clips int64
	if err := tx.QueryRow(ctx, `SELECT count(DISTINCT clip_id) FROM nas_gss_roster_matches`).Scan(&clips); err != nil {
		return nil, 0, errors.New("GSS roster import failed")
	}
	return counts, clips, nil
}

// nasGSSImport is the loader's whole transaction: one generations index, the
// resolved holds, and one completion row whose counts must match the index. It
// returns the summary the caller reports; any error means nothing committed.
// Resolution runs inside the same transaction and under the same lock as the
// write, so a permit can never be issued against a half-read roster.
func nasGSSImport(ctx context.Context, tx pgx.Tx, rows []nasGSSHoldRow, ids []string, expected map[string]int64,
	objects map[string]nasGSSGenerationObject, live string, rosterSHA, indexSHA string) (map[string]any, error) {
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
	// The set statements below one round trip each still scan a whole roster;
	// the pool's default statement_timeout is for small statements.
	if _, err := tx.Exec(ctx, `SET LOCAL statement_timeout = '`+nasGSSLoadStatementTimeout+`'`); err != nil {
		return nil, errors.New("GSS roster import failed")
	}
	// Every row must resolve to exactly one catalogued account clip; the count
	// must equal the index's per generation before anything is written.
	if err := nasGSSResolveRoster(ctx, tx, rows); err != nil {
		return nil, err
	}
	if err := nasGSSRefuseUnresolved(ctx, tx); err != nil {
		return nil, err
	}
	loaded, clips, err := nasGSSLoadedCounts(ctx, tx)
	if err != nil {
		return nil, err
	}
	if _, err := nasGSSCompareCounts(loaded, ids, expected); err != nil {
		return nil, err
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
	// Nothing here releases a hold: a recorded generation clip and output only
	// explains one. The hold set is the resolved roster's DISTINCT clips, read
	// from the temp tables in the same transaction rather than shipped back.
	if _, err := tx.Exec(ctx, `INSERT INTO nas_cleanup_gss_source_generation_clips(generation,clip_id)
 SELECT DISTINCT i.generation,m.clip_id FROM nas_gss_roster_import i
 JOIN nas_gss_roster_matches m ON m.ordinal=i.ordinal ON CONFLICT DO NOTHING`); err != nil {
		return nil, errors.New("GSS source generation import failed")
	}
	// A line that names an output attributes its resolved clip to that output of
	// its generation; a line that names none records no output, so the day lane
	// holds the clip until a later load attributes it.
	if _, err := tx.Exec(ctx, `INSERT INTO nas_cleanup_gss_source_outputs(generation,object_key,clip_id,size_bytes,etag)
 SELECT DISTINCT i.generation,i.output_key,m.clip_id,i.output_size_bytes,i.output_etag
 FROM nas_gss_roster_import i
 JOIN nas_gss_roster_matches m ON m.ordinal=i.ordinal
 WHERE i.output_key<>'' ON CONFLICT DO NOTHING`); err != nil {
		return nil, errors.New("GSS source output import failed")
	}
	tag, err := tx.Exec(ctx, `INSERT INTO nas_cleanup_gss_source_holds(clip_id)
 SELECT DISTINCT clip_id FROM nas_gss_roster_matches ON CONFLICT (clip_id) DO NOTHING`)
	if err != nil {
		return nil, errors.New("GSS hold import failed")
	}
	added := int(tag.RowsAffected())
	// The rollback generation is the most recent generation a completed load
	// served as live that is not this one, when this load's index names it.
	// Owner: "Live + 1 rollback", so a reload that keeps the same live
	// generation does not lose the one behind it.
	var rollback string
	if err := tx.QueryRow(ctx, `SELECT coalesce((SELECT prev.live_generation FROM nas_cleanup_gss_roster_loads prev
 WHERE prev.live_generation<>$1 ORDER BY prev.id DESC LIMIT 1),'')`, live).Scan(&rollback); err != nil {
		return nil, errors.New("GSS roster completion record failed")
	}
	if rollback != "" {
		var known bool
		if err := tx.QueryRow(ctx, `SELECT $1 = ANY($2::text[])`, rollback, ids).Scan(&known); err != nil {
			return nil, errors.New("GSS roster completion record failed")
		}
		if !known {
			// A rollback generation the index no longer names cannot be held on:
			// this load has no rollback it can prove, so it records none.
			rollback = ""
		}
	}
	countsJSON, _ := json.Marshal(loaded)
	// rows_loaded is the sum of the per-generation DISTINCT clip counts, which
	// the 0280 trigger requires to equal the index's expected total; clips is
	// the distinct set across generations (a clip shared by two counts once).
	if _, err := tx.Exec(ctx, `INSERT INTO nas_cleanup_gss_roster_loads(roster_sha256,generations_sha256,live_generation,rollback_generation,counts,rows_expected,rows_loaded,clips,added)
 SELECT $1,$2,$3,$6,$4::jsonb,s.total,s.total,$5,$7 FROM
  (SELECT coalesce(sum(v::bigint),0) total FROM jsonb_each_text($4::jsonb) x(k,v)) s`,
		rosterSHA, indexSHA, live, string(countsJSON), clips, rollback, added); err != nil {
		return nil, errors.New("GSS roster completion record failed")
	}
	return map[string]any{"phase": "GSS_SOURCE_HOLDS_IMPORTED", "roster_sha256": rosterSHA,
		"generations_sha256": indexSHA, "live_generation": live, "rollback_generation": rollback, "rows": len(rows), "clips": clips,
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
	summary, err := nasGSSImport(ctx, tx, rows, ids, expected, objects, live, rosterSHA, indexSHA)
	if err != nil {
		return nil, err
	}
	if err := tx.Commit(ctx); err != nil {
		return nil, errors.New("GSS hold import failed")
	}
	return summary, nil
}
