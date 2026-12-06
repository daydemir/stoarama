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
	"time"

	"github.com/daydemir/stoarama/backend/internal/config"
	"github.com/daydemir/stoarama/backend/internal/r2"
	"github.com/jackc/pgx/v5"
	"golang.org/x/sync/errgroup"
)

// nas_cleanup_ke_survivors (0286) records the Keep Everything stitched outputs
// that are the survivor of a NAS raw.
//
// Owner (Deniz): "Locked single copy"; "keep everything stitched (on r2)";
// "stitched copy is enough". Chief of staff (Mooney): a KE NAS raw outside
// keep-20 may go when R2 holds its survivor, verified live: its full stitched
// cover in K. So the loader proves, once, exactly three things about every row
// of a reviewed list and nothing else:
//
//   - the output is catalogued (recording_collation_outputs) at the row's size
//     and sha256, so the row describes the stitched object and not another;
//   - its lineage manifest (source_clip_ids) covers exactly the clips the row
//     names - a partial cover is refused, because a clip the stitched output
//     did not include has no survivor;
//   - every covered clip belongs to a keep-everything stream (the pinned 0236
//     window), so a KE load can never claim a non-Keep-Everything clip.
//
// It also HEADs each output, through the delete-authority client, at the row's
// size and (single-part) etag, so a completed load records objects R2 held at
// load time. The server re-proves them at admission, at enable and again
// immediately before each permit; a load is evidence, never delete authority.
//
// The import runs as one transaction under its own advisory lock, bulk-loads
// the list into a temporary table and proves every row with one set statement,
// then records one completion row and the per-slot cover. Additive and
// append-only: there is no release operation.

const nasKESurvivorsUsage = `usage:
  stoaramactl nas-ke-survivors load --survivors FILE --expected-sha256 SHA [--json]
      JSONL of the keep list's (K) Keep Everything stitched-cover rows: one
      stitched output and the raw clips it is a verified cover of:
      {"key":"joined/<batch>/objects/<hex>.mp4","size":N,"sha256":"<64 hex>",
       "etag":"<32 hex, <32 hex>-N or empty>","source":"ke-cover|served|rollback",
       "covers":[{"key":"managed/...","size":N,"sha256":"<64 hex>"},...]}
      This is K's own row shape. "source_clip_ids":[<clip id>,...] is accepted
      in place of "covers". --expected-sha256 is required: the load refuses a
      missing or malformed digest before it reads R2 or opens a transaction, so
      an unnamed list never starts a write.
      Every cover must resolve to exactly one catalogued raw clip at its listed
      size and sha256, and every covered clip must belong to a keep-everything
      stream; the cover set must be exactly the output's lineage manifest, and
      the output must be catalogued at the row's size and sha256 and present in
      R2 at the row's exact key and size (owner: "file name plus size exact same
      is fine enough"). A single-part etag is compared too; a multipart or empty
      etag is checked by key and size alone. A source outside ke-cover, served
      and rollback is a copy with no protected primary, so it is refused. Any
      mismatch refuses the whole load and nothing commits. Additive; it never
      releases a hold.
  stoaramactl nas-ke-survivors raw --survivors FILE --expected-sha256 SHA --k KEYS.TSV.GZ --expected-k-sha256 SHA
      Read-only full SHA readback and exact HEAD proof for an approved raw candidate batch.
      At most 256 clips / 16 GiB. Each row names exact clip_id, recording_id, stream_id,
      relative_path, local_date, bucket, object_key, size_bytes, sha256 and single-part etag.
      Output is candidate proof only, not a day eligibility/permit. Separate owner approval
      and --apply --expected-proof-sha256 SHA are needed to install permanent reservations.
  stoaramactl nas-ke-survivors raw-name-size --survivors FILE --expected-sha256 SHA --k KEYS.TSV.GZ --expected-k-sha256 SHA
      Explicit name-size twin proof: same row identity as raw, but NO sha256 input.
      Strict HEAD only; catalog SHA is metadata and historical ACK contradiction veto,
      not a fresh hash. Existing guard, K, ETag and bounded separate apply remain.
  stoaramactl nas-ke-survivors status [--json]`

// K sources that name a protected primary: the served generation, a rollback,
// or a stitched cover another KE output holds. This is r2prune's own set
// (keepSourceServed/keepSourceRollback/keepSourceKECover); any other source,
// ke-sole-copy among them, names a copy with no guarantee, so a survivor load
// never rests on it.
const (
	nasKESourceKECover  = "ke-cover"
	nasKESourceServed   = "served"
	nasKESourceRollback = "rollback"
)

// nasKEProtectedSource reports whether a K row's source names a protected
// primary. An empty source is not one.
func nasKEProtectedSource(source string) bool {
	switch source {
	case nasKESourceKECover, nasKESourceServed, nasKESourceRollback:
		return true
	}
	return false
}

// nasKECoverRef is one raw a K row's stitched output is a verified cover of:
// the raw's managed R2 key, its size and its content sha256, exactly as K
// spells it. A cover with no sha256 proves nothing about the bytes, so it is
// refused rather than loaded weakly.
type nasKECoverRef struct {
	Key    string `json:"key"`
	Size   int64  `json:"size"`
	SHA256 string `json:"sha256"`
}

// nasKESurvivorRow is one K row: one stitched output, the raw covers K binds it
// to, and the source K records for it.
type nasKESurvivorRow struct {
	Key    string `json:"key"`
	Size   int64  `json:"size"`
	SHA256 string `json:"sha256"`
	ETag   string `json:"etag"`
	Source string `json:"source"`
	// Covers is K's own cover list: each names a raw's key, size and sha256.
	Covers []nasKECoverRef `json:"covers"`
	// SourceClipIDs is the same set under the lineage manifest's own name; a row
	// names one or the other, never both.
	SourceClipIDs []int64 `json:"source_clip_ids"`
}

// covers is the one cover list the row names, or an error when it names both or
// neither.
func (row nasKESurvivorRow) covers() error {
	if len(row.Covers) > 0 && len(row.SourceClipIDs) > 0 {
		return errors.New("names both covers and source_clip_ids")
	}
	if len(row.Covers) == 0 && len(row.SourceClipIDs) == 0 {
		return errors.New("names no covers")
	}
	return nil
}

// parseNASKESurvivors validates the list without touching the database: every
// line names one output identity (a joined/<batch>/objects/<sha256>.mp4 key, a
// positive size, a lowercase sha256, a single-part or multipart MD5 etag and a
// protected source) and a non-empty, distinct set of covers. One output appears
// once.
//
// The covers are K's own rows: a raw's managed key, size and sha256. A row that
// names only clip ids is accepted too, because the server's decision is about
// clips; either way the loader resolves every cover to exactly one catalogued
// clip and proves the raw at the size and sha256 the row names.
func parseNASKESurvivors(r io.Reader) ([]nasKESurvivorRow, error) {
	scanner := bufio.NewScanner(r)
	scanner.Buffer(make([]byte, 0, 64<<10), 4<<20)
	var rows []nasKESurvivorRow
	seen := map[string]bool{}
	for line := 1; scanner.Scan(); line++ {
		text := strings.TrimSpace(scanner.Text())
		if text == "" {
			continue
		}
		var row nasKESurvivorRow
		decoder := json.NewDecoder(strings.NewReader(text))
		decoder.DisallowUnknownFields()
		if err := decoder.Decode(&row); err != nil || decoder.More() {
			return nil, fmt.Errorf("survivors line %d is not one JSON object", line)
		}
		if row.Key != strings.TrimSpace(row.Key) || !nasStitchedOutputKey(row.Key) {
			return nil, fmt.Errorf("survivors line %d does not name a joined stitched output key", line)
		}
		if row.Size < 1 || row.Size > 1<<40 {
			return nil, fmt.Errorf("survivors line %d has an invalid size", line)
		}
		if !nasKELowerHex(row.SHA256, 32) {
			return nil, fmt.Errorf("survivors line %d has an invalid sha256", line)
		}
		// A multipart etag is a part-layout digest, not the bytes', so only its
		// size can be compared. An empty etag is accepted as multipart-unknown;
		// the loader then checks the size alone and records no etag.
		if !nasKEETagShape(row.ETag) {
			return nil, fmt.Errorf("survivors line %d has an invalid etag", line)
		}
		if !nasKEProtectedSource(row.Source) {
			return nil, fmt.Errorf("survivors line %d has source %q, which names no protected primary", line, row.Source)
		}
		if err := row.covers(); err != nil {
			return nil, fmt.Errorf("survivors line %d %v", line, err)
		}
		covered := map[string]bool{}
		for _, c := range row.Covers {
			if c.Key != strings.TrimSpace(c.Key) || !nasKEManagedKey(c.Key) || c.Size < 1 || c.Size > 1<<40 {
				return nil, fmt.Errorf("survivors line %d has an invalid cover key or size", line)
			}
			if !nasKELowerHex(c.SHA256, 32) {
				return nil, fmt.Errorf("survivors line %d cover %s has no valid sha256", line, c.Key)
			}
			if covered[c.Key] {
				return nil, fmt.Errorf("survivors line %d names cover %s twice", line, c.Key)
			}
			covered[c.Key] = true
		}
		distinct := map[int64]bool{}
		for _, clip := range row.SourceClipIDs {
			if clip <= 0 || distinct[clip] {
				return nil, fmt.Errorf("survivors line %d names a repeated or invalid clip", line)
			}
			distinct[clip] = true
		}
		if seen[row.Key] {
			return nil, fmt.Errorf("survivors line %d repeats output %s", line, row.Key)
		}
		seen[row.Key] = true
		// Store one canonical cover order so the set comparison below is
		// order-free, and one canonical clip order for the receipt.
		sort.Slice(row.Covers, func(i, j int) bool { return row.Covers[i].Key < row.Covers[j].Key })
		sort.Slice(row.SourceClipIDs, func(i, j int) bool { return row.SourceClipIDs[i] < row.SourceClipIDs[j] })
		rows = append(rows, row)
	}
	if err := scanner.Err(); err != nil {
		return nil, err
	}
	if len(rows) == 0 {
		return nil, errors.New("survivors list is empty")
	}
	return rows, nil
}

// nasKELowerHex reports whether s is exactly n lowercase hex-encoded bytes.
func nasKELowerHex(s string, n int) bool {
	decoded, err := hex.DecodeString(s)
	return err == nil && len(decoded) == n && s == strings.ToLower(s)
}

// nasKEETagShape accepts an empty etag, a single-part MD5 (32 hex) or a
// multipart `<32 hex>-<parts>` etag. Everything else is a token this proof
// cannot compare with any object.
func nasKEETagShape(etag string) bool {
	if etag == "" {
		return true
	}
	base, parts, multipart := strings.Cut(etag, "-")
	if !nasKELowerHex(base, 16) {
		return false
	}
	if !multipart {
		return true
	}
	if parts == "" || len(parts) > 5 || parts[0] == '0' {
		return false
	}
	for _, char := range parts {
		if char < '0' || char > '9' {
			return false
		}
	}
	return true
}

// nasKEManagedKey is the raw object key shape K covers name: the managed
// database's own prefix, as r2prune's keep rows spell it. A cover that names
// another root is not a raw this account catalogued.
func nasKEManagedKey(key string) bool {
	return strings.HasPrefix(key, "managed/") && len(key) > len("managed/") && len(key) <= 1024
}

// Keep the entire HEAD phase inside the loader's 300s idle-in-transaction
// timeout, without relaxing the exact per-object proof or saturating R2.
const (
	nasKESurvivorHeadTimeout = 30 * time.Second
	nasKESurvivorHeadBudget  = 4 * time.Minute
	nasKESurvivorHeadWorkers = 16
)

// nasStitchedOutputKey is the catalogued stitched output key shape (0158's
// CHECK): joined/<batch>/objects/<sha256>.mp4.
func nasStitchedOutputKey(key string) bool {
	parts := strings.Split(key, "/")
	if len(parts) != 4 || parts[0] != "joined" || parts[2] != "objects" || !strings.HasSuffix(parts[3], ".mp4") {
		return false
	}
	if parts[1] == "" || len(parts[1]) > 63 || parts[1] != strings.ToLower(parts[1]) {
		return false
	}
	for _, char := range parts[1] {
		if (char < 'a' || char > 'z') && (char < '0' || char > '9') && char != '-' {
			return false
		}
	}
	digest := strings.TrimSuffix(parts[3], ".mp4")
	decoded, err := hex.DecodeString(digest)
	return err == nil && len(decoded) == 32 && digest == strings.ToLower(digest)
}

// nasKESurvivorImport is the loader's whole transaction. The reviewed list is
// bulk-copied into a temporary table and proved with set statements, then one
// completion row and the per-slot cover are written. Any error means nothing
// committed.
func nasKESurvivorImport(ctx context.Context, tx pgx.Tx, store *r2.Client, rows []nasKESurvivorRow, digest string) (map[string]any, error) {
	// The loader is exclusive against another import; the server never needs the
	// lock, because it only ever reads the latest completed load.
	if _, err := tx.Exec(ctx, `SELECT pg_advisory_xact_lock(7343226011282)`); err != nil {
		return nil, errors.New("KE survivor lock unavailable")
	}
	// A day permit issued under the previous load may still unlink.
	var outstanding bool
	if err := tx.QueryRow(ctx, `SELECT EXISTS(SELECT 1 FROM nas_cleanup_day_units
 WHERE state='permitted' AND permit_expires_at IS NOT NULL AND permit_expires_at + interval '30 seconds' > clock_timestamp())`).Scan(&outstanding); err != nil {
		return nil, errors.New("day permit state unavailable")
	}
	if outstanding {
		return nil, errors.New("a day permit is still outstanding; import after it is receipted or expired")
	}
	if _, err := tx.Exec(ctx, `CREATE TEMP TABLE nas_ke_survivor_import(
 ordinal bigint PRIMARY KEY, object_key text NOT NULL, size_bytes bigint NOT NULL,
 sha256 text NOT NULL, etag text NOT NULL, source text NOT NULL) ON COMMIT DROP`); err != nil {
		return nil, errors.New("KE survivor import failed")
	}
	if _, err := tx.Exec(ctx, `CREATE TEMP TABLE nas_ke_survivor_import_cover(
 ordinal bigint NOT NULL, cover_key text NOT NULL, cover_size bigint NOT NULL,
 cover_sha256 text NOT NULL) ON COMMIT DROP`); err != nil {
		return nil, errors.New("KE survivor import failed")
	}
	if _, err := tx.Exec(ctx, `CREATE TEMP TABLE nas_ke_survivor_import_clipid(
 ordinal bigint NOT NULL, clip_id bigint NOT NULL) ON COMMIT DROP`); err != nil {
		return nil, errors.New("KE survivor import failed")
	}
	copied, err := tx.CopyFrom(ctx, pgx.Identifier{"nas_ke_survivor_import"},
		[]string{"ordinal", "object_key", "size_bytes", "sha256", "etag", "source"},
		pgx.CopyFromSlice(len(rows), func(i int) ([]any, error) {
			row := rows[i]
			return []any{int64(i + 1), row.Key, row.Size, row.SHA256, row.ETag, row.Source}, nil
		}))
	if err != nil || copied != int64(len(rows)) {
		return nil, errors.New("KE survivor import failed")
	}
	var covers, clipIDs int
	for _, row := range rows {
		covers += len(row.Covers)
		clipIDs += len(row.SourceClipIDs)
	}
	if covers > 0 {
		ordinals := make([]int64, 0, covers)
		keys := make([]string, 0, covers)
		sizes := make([]int64, 0, covers)
		shas := make([]string, 0, covers)
		for i, row := range rows {
			for _, c := range row.Covers {
				ordinals, keys, sizes, shas = append(ordinals, int64(i+1)), append(keys, c.Key), append(sizes, c.Size), append(shas, c.SHA256)
			}
		}
		if _, err := tx.Exec(ctx, `INSERT INTO nas_ke_survivor_import_cover(ordinal,cover_key,cover_size,cover_sha256)
  SELECT * FROM unnest($1::bigint[],$2::text[],$3::bigint[],$4::text[])`, ordinals, keys, sizes, shas); err != nil {
			return nil, errors.New("KE survivor import failed")
		}
	}
	if clipIDs > 0 {
		ordinals := make([]int64, 0, clipIDs)
		ids := make([]int64, 0, clipIDs)
		for i, row := range rows {
			for _, clip := range row.SourceClipIDs {
				ordinals, ids = append(ordinals, int64(i+1)), append(ids, clip)
			}
		}
		if _, err := tx.Exec(ctx, `INSERT INTO nas_ke_survivor_import_clipid(ordinal,clip_id)
  SELECT * FROM unnest($1::bigint[],$2::bigint[])`, ordinals, ids); err != nil {
			return nil, errors.New("KE survivor import failed")
		}
	}
	// Every row must be a catalogued stitched output at the row's size and
	// sha256, and one output key must resolve to exactly one catalogue row. A
	// second catalogue row for one key is conflicting lineage, not a duplicate.
	bad, err := nasKESurvivorMismatches(ctx, tx)
	if err != nil {
		return nil, err
	}
	if len(bad) > 0 {
		return nil, fmt.Errorf("KE survivors refused: %s", strings.Join(bad, "; "))
	}
	// The row's covers must resolve to catalogued raws at their own size and
	// sha256, and the resolved clip set must be exactly the output's lineage
	// manifest. A cover the manifest does not name has no survivor; a manifest
	// clip the row does not name is a partial cover.
	problems, err := nasKESurvivorCoverProblems(ctx, tx)
	if err != nil {
		return nil, err
	}
	if len(problems) > 0 {
		return nil, fmt.Errorf("KE survivors refused: %s", strings.Join(problems, "; "))
	}
	// Only now, once every row is a catalogued stitched output whose cover is
	// exactly its lineage manifest, is a HEAD worth taking: a reviewed list that
	// names a day's clip in the wrong output never reaches R2 at all.
	if err := nasKESurvivorHeads(ctx, store, rows); err != nil {
		return nil, err
	}
	var outputs, clips, covers2 int64
	if err := tx.QueryRow(ctx, `SELECT count(DISTINCT o.id),count(DISTINCT c.clip_id),count(*)
  FROM nas_ke_survivor_import i
  JOIN recording_collation_outputs o ON o.object_key=i.object_key
  JOIN nas_ke_survivor_import_clip c ON c.ordinal=i.ordinal`).Scan(&outputs, &clips, &covers2); err != nil {
		return nil, errors.New("KE survivor import failed")
	}
	if outputs < 1 || clips < 1 || covers2 < 1 {
		return nil, errors.New("KE survivor import failed")
	}
	var loadID int64
	if err := tx.QueryRow(ctx, `INSERT INTO nas_cleanup_ke_survivor_loads(survivors_sha256,outputs,clips,covers)
  VALUES($1,$2,$3,$4) RETURNING id`, digest, outputs, clips, covers2).Scan(&loadID); err != nil {
		return nil, errors.New("KE survivor completion record failed")
	}
	// Only a single-part MD5 etag is the content digest the server's HEAD
	// compare can use; a multipart etag is a part layout, so the load records
	// none and the proof checks size alone.
	if _, err := tx.Exec(ctx, `INSERT INTO nas_cleanup_ke_survivors(load_id,output_id,object_key,size_bytes,sha256,etag,clip_id,source)
  SELECT $1,o.id,o.object_key,i.size_bytes,i.sha256,
   CASE WHEN i.etag ~ '^[a-f0-9]{32}$' THEN i.etag ELSE '' END, c.clip_id, i.source
  FROM nas_ke_survivor_import i
  JOIN recording_collation_outputs o ON o.object_key=i.object_key
  JOIN nas_ke_survivor_import_clip c ON c.ordinal=i.ordinal
  ON CONFLICT (load_id,output_id,clip_id) DO NOTHING`, loadID); err != nil {
		return nil, fmt.Errorf("KE survivor import failed: %w", err)
	}
	var recorded int64
	if err := tx.QueryRow(ctx, `SELECT count(*) FROM nas_cleanup_ke_survivors WHERE load_id=$1`, loadID).Scan(&recorded); err != nil {
		return nil, errors.New("KE survivor import failed")
	}
	if recorded != covers2 {
		return nil, errors.New("KE survivor import failed")
	}
	return map[string]any{"phase": "KE_SURVIVORS_LOADED", "survivors_sha256": digest,
		"load_id": loadID, "rows": len(rows), "outputs": outputs, "clips": clips, "covers": covers2}, nil
}

// nasKESurvivorMismatches names every row whose output is not one catalogued
// stitched output at the row's size and sha256, and every key the catalogue
// holds twice.
func nasKESurvivorMismatches(ctx context.Context, tx pgx.Tx) ([]string, error) {
	rows, err := tx.Query(ctx, `SELECT i.ordinal,i.object_key,count(o.id),
  coalesce(min(o.size_bytes),0),coalesce(min(o.sha256),'')
  FROM nas_ke_survivor_import i
  LEFT JOIN recording_collation_outputs o ON o.object_key=i.object_key
  GROUP BY i.ordinal,i.object_key,i.size_bytes,i.sha256
  HAVING count(o.id)<>1 OR min(o.size_bytes) IS DISTINCT FROM i.size_bytes
   OR min(o.sha256) IS DISTINCT FROM i.sha256
  ORDER BY i.ordinal LIMIT 10`)
	if err != nil {
		return nil, errors.New("KE survivor import failed")
	}
	defer rows.Close()
	var problems []string
	for rows.Next() {
		var ordinal, outputID, size int64
		var key, sha string
		if err := rows.Scan(&ordinal, &key, &outputID, &size, &sha); err != nil {
			return nil, errors.New("KE survivor import failed")
		}
		switch outputID {
		case 0:
			problems = append(problems, fmt.Sprintf("row %d: output %s is not catalogued", ordinal, key))
		case 1:
			problems = append(problems, fmt.Sprintf("row %d: output %s is catalogued at %d bytes sha256 %s", ordinal, key, size, sha))
		default:
			problems = append(problems, fmt.Sprintf("row %d: output %s has %d catalogue rows of conflicting lineage", ordinal, key, outputID))
		}
	}
	if err := rows.Err(); err != nil {
		return nil, errors.New("KE survivor import failed")
	}
	return problems, nil
}

// nasKESurvivorCoverProblems names every cover that does not resolve to exactly
// one catalogued raw at its listed size and sha256, every raw without a sha256,
// every row whose resolved cover set is not exactly its output's lineage
// manifest, and every covered clip that is not on a keep-everything stream.
//
// A K cover's key, size and sha256 are proved against the catalogue, so a row
// that names the key but stale bytes is refused: a survivor is the exact object
// K holds, not merely one with the same name.
func nasKESurvivorCoverProblems(ctx context.Context, tx pgx.Tx) ([]string, error) {
	problems := []string{}
	// Resolve every cover to a catalogued raw. recording_clips is unique per
	// (bucket, object_key), so a key that matches two buckets is ambiguous and
	// refused rather than guessed.
	rows, err := tx.Query(ctx, `SELECT c.ordinal,c.cover_key,count(rc.id),
  coalesce(min(rc.size_bytes),0),coalesce(btrim(min(rc.sha256)),'')
  FROM nas_ke_survivor_import_cover c
  LEFT JOIN recording_clips rc ON rc.object_key=c.cover_key
  GROUP BY c.ordinal,c.cover_key,c.cover_size,c.cover_sha256
  HAVING count(rc.id)<>1 OR min(rc.size_bytes) IS DISTINCT FROM c.cover_size
   OR lower(min(rc.sha256)) IS DISTINCT FROM c.cover_sha256
  ORDER BY c.ordinal,c.cover_key LIMIT 10`)
	if err != nil {
		return nil, errors.New("KE survivor import failed")
	}
	for rows.Next() {
		var ordinal, matched, size int64
		var key, sha string
		if err := rows.Scan(&ordinal, &key, &matched, &size, &sha); err != nil {
			rows.Close()
			return nil, errors.New("KE survivor import failed")
		}
		switch matched {
		case 0:
			problems = append(problems, fmt.Sprintf("row %d: cover %s is not a catalogued raw", ordinal, key))
		case 1:
			problems = append(problems, fmt.Sprintf("row %d: cover %s is catalogued at %d bytes sha256 %s", ordinal, key, size, sha))
		default:
			problems = append(problems, fmt.Sprintf("row %d: cover %s matches %d catalogued raws", ordinal, key, matched))
		}
	}
	rows.Close()
	if err := rows.Err(); err != nil {
		return nil, errors.New("KE survivor import failed")
	}
	// The resolved clip set: every cover's raw, plus every clip a row named
	// directly. Both go through the same catalogue and stream checks below.
	if _, err := tx.Exec(ctx, `CREATE TEMP TABLE nas_ke_survivor_import_clip(
  ordinal bigint NOT NULL, clip_id bigint NOT NULL) ON COMMIT DROP`); err != nil {
		return nil, errors.New("KE survivor import failed")
	}
	if _, err := tx.Exec(ctx, `INSERT INTO nas_ke_survivor_import_clip(ordinal,clip_id)
  SELECT DISTINCT c.ordinal,rc.id
  FROM nas_ke_survivor_import_cover c JOIN recording_clips rc ON rc.object_key=c.cover_key`); err != nil {
		return nil, errors.New("KE survivor import failed")
	}
	if _, err := tx.Exec(ctx, `INSERT INTO nas_ke_survivor_import_clip(ordinal,clip_id)
  SELECT DISTINCT ordinal,clip_id FROM nas_ke_survivor_import_clipid
  WHERE NOT EXISTS(SELECT 1 FROM nas_ke_survivor_import_clip c
   WHERE c.ordinal=nas_ke_survivor_import_clipid.ordinal AND c.clip_id=nas_ke_survivor_import_clipid.clip_id)`); err != nil {
		return nil, errors.New("KE survivor import failed")
	}
	// A clip named only by id still needs a catalogued raw with a real sha256.
	weak, err := tx.Query(ctx, `SELECT DISTINCT c.clip_id
  FROM nas_ke_survivor_import_clip c
  LEFT JOIN recording_clips rc ON rc.id=c.clip_id
  WHERE rc.id IS NULL OR rc.size_bytes<=0 OR btrim(rc.sha256)=''
  ORDER BY c.clip_id LIMIT 10`)
	if err != nil {
		return nil, errors.New("KE survivor import failed")
	}
	var weakIDs []int64
	for weak.Next() {
		var clip int64
		if err := weak.Scan(&clip); err != nil {
			weak.Close()
			return nil, errors.New("KE survivor import failed")
		}
		weakIDs = append(weakIDs, clip)
	}
	weak.Close()
	if err := weak.Err(); err != nil {
		return nil, errors.New("KE survivor import failed")
	}
	if len(weakIDs) > 0 {
		problems = append(problems, fmt.Sprintf("clips %s are not catalogued raws with a sha256", nasGSSClipIDs(weakIDs)))
	}
	// The resolved cover set must be exactly the output's lineage manifest in
	// both directions: a clip the manifest does not name has no survivor, and a
	// clip the row omits leaves the output a partial cover.
	diff, err := tx.Query(ctx, `WITH want AS (
  SELECT i.ordinal,i.object_key,o.source_clip_ids,
   coalesce((SELECT array_agg(DISTINCT c.clip_id) FROM nas_ke_survivor_import_clip c WHERE c.ordinal=i.ordinal),'{}') AS claimed
  FROM nas_ke_survivor_import i JOIN recording_collation_outputs o ON o.object_key=i.object_key
  )
  SELECT ordinal,object_key,
   (SELECT array_agg(x ORDER BY x) FROM unnest(source_clip_ids) x WHERE NOT (x = ANY(claimed))) missing,
   (SELECT array_agg(y ORDER BY y) FROM unnest(claimed) y WHERE NOT (y = ANY(source_clip_ids))) extra
  FROM want
  WHERE (SELECT count(*) FROM unnest(source_clip_ids) x WHERE NOT (x = ANY(claimed))) > 0
   OR (SELECT count(*) FROM unnest(claimed) y WHERE NOT (y = ANY(source_clip_ids))) > 0
  ORDER BY ordinal LIMIT 10`)
	if err != nil {
		return nil, errors.New("KE survivor import failed")
	}
	for diff.Next() {
		var ordinal int64
		var key string
		var missing, extra []int64
		if err := diff.Scan(&ordinal, &key, &missing, &extra); err != nil {
			diff.Close()
			return nil, errors.New("KE survivor import failed")
		}
		if len(extra) > 0 {
			problems = append(problems, fmt.Sprintf("row %d: output %s has no lineage for clips %s", ordinal, key, nasGSSClipIDs(extra)))
		}
		if len(missing) > 0 {
			problems = append(problems, fmt.Sprintf("row %d: output %s covers clips %s the row does not name", ordinal, key, nasGSSClipIDs(missing)))
		}
	}
	diff.Close()
	if err := diff.Err(); err != nil {
		return nil, errors.New("KE survivor import failed")
	}
	// Every covered clip must belong to a keep-everything stream, so a KE load
	// can never claim another lane's clip.
	foreign, err := tx.Query(ctx, `SELECT DISTINCT c.clip_id
  FROM nas_ke_survivor_import_clip c
  LEFT JOIN recording_clips rc ON rc.id=c.clip_id
  LEFT JOIN recordings r ON r.id=rc.recording_id
  LEFT JOIN nas_media_keep20_windows w ON w.stream_id=r.stream_id
  WHERE rc.id IS NULL OR w.stream_id IS NULL OR NOT w.keep_everything
  ORDER BY c.clip_id LIMIT 10`)
	if err != nil {
		return nil, errors.New("KE survivor import failed")
	}
	var outside []int64
	for foreign.Next() {
		var clip int64
		if err := foreign.Scan(&clip); err != nil {
			foreign.Close()
			return nil, errors.New("KE survivor import failed")
		}
		outside = append(outside, clip)
	}
	foreign.Close()
	if err := foreign.Err(); err != nil {
		return nil, errors.New("KE survivor import failed")
	}
	if len(outside) > 0 {
		problems = append(problems, fmt.Sprintf("clips %s are not catalogued on a keep-everything stream", nasGSSClipIDs(outside)))
	}
	return problems, nil
}

// nasKESurvivorHeads HEADs every row's output through the delete-authority
// client: the same no-redirect, no-retry read the server's checks use. A row
// whose object R2 does not hold at its size (and at its etag, when that etag is
// a single-part MD5) refuses the load. A multipart etag is a part layout, so
// only the size is compared, exactly as the server's own proof does. Each probe
// is bounded, so one hung key cannot hold the import transaction open.
func nasKESurvivorHeads(ctx context.Context, store *r2.Client, rows []nasKESurvivorRow) error {
	budget, cancel := context.WithTimeout(ctx, nasKESurvivorHeadBudget)
	defer cancel()
	group, probeCtx := errgroup.WithContext(budget)
	group.SetLimit(nasKESurvivorHeadWorkers)
	submitted := 0
	for _, row := range rows {
		if probeCtx.Err() != nil {
			break
		}
		group.Go(func() error {
			if probeCtx.Err() != nil {
				return errors.New("KE survivors refused: HEAD pass incomplete")
			}
			headCtx, cancelHead := context.WithTimeout(probeCtx, nasKESurvivorHeadTimeout)
			defer cancelHead()
			head, err := store.HeadRefusingRedirect(headCtx, row.Key)
			singlePart := nasKELowerHex(row.ETag, 16)
			switch {
			case err != nil:
				return fmt.Errorf("KE survivors refused: output %s is not present in R2", row.Key)
			case head.SizeBytes != row.Size:
				return fmt.Errorf("KE survivors refused: output %s is %d bytes, the row names %d", row.Key, head.SizeBytes, row.Size)
			case singlePart && !strings.EqualFold(strings.Trim(head.ETag, `"`), row.ETag):
				return fmt.Errorf("KE survivors refused: output %s R2 generation differs", row.Key)
			default:
				return nil
			}
		})
		submitted++
	}
	if err := group.Wait(); err != nil {
		return err
	}
	if budget.Err() != nil || submitted != len(rows) {
		return errors.New("KE survivors refused: HEAD pass incomplete")
	}
	return nil
}

func nasKESurvivorSHA(raw []byte) string {
	sum := sha256.Sum256(raw)
	return hex.EncodeToString(sum[:])
}

func runNASKESurvivors(ctx context.Context, cfg config.Config, args []string) {
	if len(args) < 1 {
		log.Fatal(nasKESurvivorsUsage)
	}
	switch args[0] {
	case "raw":
		runNASKERawSurvivors(ctx, cfg, args[1:])
	case "raw-name-size":
		runNASKERawNameSizeSurvivors(ctx, cfg, args[1:])
	case "load":
		fs := flag.NewFlagSet("nas-ke-survivors load", flag.ExitOnError)
		survivors := fs.String("survivors", "", "JSONL of Keep Everything stitched survivors")
		expected := fs.String("expected-sha256", "", "required reviewed survivors digest (64 lowercase hex)")
		asJSON := fs.Bool("json", false, "emit a JSON summary")
		if fs.Parse(args[1:]) != nil || fs.NArg() != 0 || *survivors == "" || *expected == "" {
			log.Fatal(nasKESurvivorsUsage)
		}
		summary, err := loadNASKESurvivors(ctx, cfg, *survivors, *expected)
		if err != nil {
			log.Fatal(err)
		}
		if *asJSON {
			_ = json.NewEncoder(os.Stdout).Encode(summary)
		} else {
			fmt.Printf("KE survivors: %d outputs, %d clips, %d covers (load %d)\n",
				summary["outputs"], summary["clips"], summary["covers"], summary["load_id"])
		}
	case "status":
		fs := flag.NewFlagSet("nas-ke-survivors status", flag.ExitOnError)
		asJSON := fs.Bool("json", false, "emit JSON")
		if fs.Parse(args[1:]) != nil || fs.NArg() != 0 {
			log.Fatal(nasKESurvivorsUsage)
		}
		pool, err := r2RetireOpenPool(ctx, cfg, true)
		if err != nil {
			log.Fatal(err)
		}
		defer pool.Close()
		var loads, outputs, covers int64
		var digest *string
		if err := pool.QueryRow(ctx, `SELECT (SELECT count(*) FROM nas_cleanup_ke_survivor_loads),
  (SELECT count(DISTINCT output_id) FROM nas_cleanup_ke_survivors),
  (SELECT count(*) FROM nas_cleanup_ke_survivors),
  (SELECT survivors_sha256 FROM nas_cleanup_ke_survivor_loads ORDER BY id DESC LIMIT 1)`).Scan(&loads, &outputs, &covers, &digest); err != nil {
			log.Fatal("KE survivors unavailable")
		}
		if *asJSON {
			_ = json.NewEncoder(os.Stdout).Encode(map[string]any{"loads": loads, "loaded": digest != nil,
				"survivors_sha256": digest, "outputs": outputs, "covers": covers})
		} else {
			loaded := "never"
			if digest != nil {
				loaded = *digest
			}
			fmt.Printf("KE survivors: %d loads, %d outputs, %d covers (latest load: %s)\n", loads, outputs, covers, loaded)
		}
	default:
		log.Fatal(nasKESurvivorsUsage)
	}
}

// nasRosterSHA validates the operator's pinned roster digest and requires it.
// Both roster loads record evidence the server later relies on, so a load with
// no digest - or one that is not exactly 64 lowercase hex - is refused before
// any write: the operator must name the bytes they reviewed.
func nasRosterSHA(expected, actual, what string) (string, error) {
	if expected == "" {
		return "", fmt.Errorf("--expected-sha256 is required for %s: name the reviewed digest", what)
	}
	if !nasKELowerHex(expected, 32) || expected != strings.ToLower(expected) {
		return "", fmt.Errorf("--expected-sha256 for %s is not 64 lowercase hex characters", what)
	}
	if actual != expected {
		return "", fmt.Errorf("%s digest differs from the reviewed digest", what)
	}
	return actual, nil
}

// loadNASKESurvivors validates the file, proves every row, and records the load
// in one transaction. A partial import never commits.
func loadNASKESurvivors(ctx context.Context, cfg config.Config, path, expected string) (map[string]any, error) {
	raw, err := os.ReadFile(path)
	if err != nil {
		return nil, errors.New("survivors file unreadable")
	}
	// The reviewed digest is mandatory and is checked before any read of R2 or
	// the database: an unnamed or mismatched list never starts a write.
	digest, err := nasRosterSHA(expected, nasKESurvivorSHA(raw), "survivors")
	if err != nil {
		return nil, err
	}
	rows, err := parseNASKESurvivors(strings.NewReader(string(raw)))
	if err != nil {
		return nil, err
	}
	if err := cfg.ValidateR2(); err != nil {
		return nil, errors.New("dataset storage unavailable")
	}
	store, err := r2.New(ctx, r2.Config{AccountID: cfg.R2AccountID, AccessKey: cfg.R2AccessKeyID, SecretKey: cfg.R2SecretAccessKey,
		Region: cfg.R2Region, Bucket: cfg.R2Bucket, Endpoint: cfg.R2Endpoint})
	if err != nil {
		return nil, errors.New("dataset storage unavailable")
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
	summary, err := nasKESurvivorImport(ctx, tx, store, rows, digest)
	if err != nil {
		return nil, err
	}
	if err := tx.Commit(ctx); err != nil {
		return nil, errors.New("KE survivor import failed")
	}
	return summary, nil
}
