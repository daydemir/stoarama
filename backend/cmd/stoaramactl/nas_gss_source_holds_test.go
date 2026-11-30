package main

import (
	"bytes"
	"compress/gzip"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/daydemir/stoarama/backend/internal/config"
	"github.com/daydemir/stoarama/backend/internal/db"
	"github.com/daydemir/stoarama/backend/internal/r2"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
)

// The GSS roster loader (nas_cleanup_gss_source_holds, 0261; completeness
// records in 0280) is append-only and must never guess which file a generation
// meant.
func TestNASGSSRosterParsesExactIdentities(t *testing.T) {
	rows, err := parseNASGSSRoster(strings.NewReader(`
{"generation":"g1","relative_path":"recordings/3/continuous/1789227000.mp4"}
{"generation":"g2","clip_id":42}
{"generation":"g1","clip_id":42}
`))
	if err != nil || len(rows) != 3 || rows[0].RelativePath == "" || rows[1].ClipID != 42 || rows[1].Generation != "g2" {
		t.Fatalf("roster: %+v %v", rows, err)
	}
	for name, body := range map[string]string{
		"empty":             "",
		"no generation":     `{"clip_id":1}`,
		"both identities":   `{"generation":"g","clip_id":1,"relative_path":"a/b.mp4"}`,
		"neither identity":  `{"generation":"g"}`,
		"unknown field":     `{"generation":"g","clip_id":1,"extra":true}`,
		"negative clip":     `{"generation":"g","clip_id":-1}`,
		"repeated identity": `{"generation":"g","clip_id":1}` + "\n" + `{"generation":"g","clip_id":1}`,
		"not one object":    `{"generation":"g","clip_id":1} {}`,
		"repeated path":     `{"generation":"g","relative_path":"a/b.mp4"}` + "\n" + `{"generation":"g","relative_path":"a/b.mp4"}`,
	} {
		if _, err := parseNASGSSRoster(strings.NewReader(body)); err == nil {
			t.Errorf("%s accepted", name)
		}
	}
}

func gssIndexLine(gen string, rows int64) string {
	return fmt.Sprintf(`{"generation":%q,"rows":%d,"object_key":%q,"size_bytes":9,"sha256":%q}`,
		gen, rows, nasGSSGenerationObjectKey(gen), strings.Repeat("a", 64))
}

// A generations index is the reviewed list of every generation, its registry
// object under the R2 generations prefix with size and SHA-256, and its expected
// distinct source clips: no repeats, no empty ids, no impossible counts, and no
// object other than that generation's own registry key.
func TestNASGSSGenerationsIndexParsesExactCounts(t *testing.T) {
	body := "[" + gssIndexLine("g1", 2) + "," + strings.Replace(gssIndexLine("g2", 1), strings.Repeat("a", 64), strings.Repeat("b", 64), 1) + "]"
	entries, err := parseNASGSSGenerations(strings.NewReader(body))
	if err != nil || len(entries) != 2 || entries[0].Generation != "g1" || entries[1].Rows != 1 ||
		entries[0].ObjectKey != nasGSSGenerationObjectKey("g1") || entries[1].SHA256 != strings.Repeat("b", 64) {
		t.Fatalf("generations: %+v %v", entries, err)
	}
	ids, expected, objects := nasGSSExpectedRows(entries)
	if strings.Join(ids, ",") != "g1,g2" || expected["g1"] != 2 || expected["g2"] != 1 ||
		objects["g1"].ObjectKey != nasGSSGenerationObjectKey("g1") || objects["g1"].SizeBytes != 9 {
		t.Fatalf("expected rows: %v %v %v", ids, expected, objects)
	}
	for name, body := range map[string]string{
		"empty":            `[]`,
		"not a list":       `{` + gssIndexLine("g1", 1)[1:],
		"trailing data":    "[" + gssIndexLine("g1", 1) + "] []",
		"unknown field":    strings.Replace("["+gssIndexLine("g1", 1)+"]", `"size_bytes":9`, `"size_bytes":9,"extra":true`, 1),
		"no generation":    `[{"rows":1,"object_key":"x","size_bytes":9,"sha256":"` + strings.Repeat("a", 64) + `"}]`,
		"zero rows":        "[" + strings.Replace(gssIndexLine("g1", 1), `"rows":1`, `"rows":0`, 1) + "]",
		"negative rows":    "[" + strings.Replace(gssIndexLine("g1", 1), `"rows":1`, `"rows":-1`, 1) + "]",
		"untrimmed id":     "[" + gssIndexLine(" g1", 1) + "]",
		"repeated id":      "[" + gssIndexLine("g1", 1) + "," + gssIndexLine("g1", 2) + "]",
		"another object":   "[" + strings.Replace(gssIndexLine("g1", 1), "g1.json", "g2.json", 1) + "]",
		"zero registry":    "[" + strings.Replace(gssIndexLine("g1", 1), `"size_bytes":9`, `"size_bytes":0`, 1) + "]",
		"uppercase sha256": "[" + strings.Replace(gssIndexLine("g1", 1), strings.Repeat("a", 64), strings.Repeat("A", 64), 1) + "]",
		"short sha256":     "[" + strings.Replace(gssIndexLine("g1", 1), strings.Repeat("a", 64), "abc", 1) + "]",
	} {
		if _, err := parseNASGSSGenerations(strings.NewReader(body)); err == nil {
			t.Errorf("%s accepted", name)
		}
	}
}

// A roster that omits a generation, adds one the index does not name, or names
// fewer DISTINCT clips than the index expects stops the import; the message
// names every difference. A clip named twice (by path and by id) counts once.
func TestNASGSSCompareCountsRefusesIncompleteRosters(t *testing.T) {
	ids, expected := []string{"g1", "g2"}, map[string]int64{"g1": 2, "g2": 1}
	loaded, err := nasGSSCompareCounts(map[string]int64{"g1": 2, "g2": 1}, ids, expected)
	if err != nil || loaded["g1"] != 2 || loaded["g2"] != 1 {
		t.Fatalf("complete roster: %v %v", loaded, err)
	}
	for name, tc := range map[string]struct {
		counts map[string]int64
		want   string
	}{
		"short generation": {map[string]int64{"g1": 1, "g2": 1}, "g1 loaded 1 distinct clips of 2"},
		"missing generation": {map[string]int64{"g1": 2},
			"g2 loaded 0 distinct clips of 1"},
		"unpinned generation": {map[string]int64{"g1": 2, "g2": 1, "g3": 1},
			"g3 is not in the generations index"},
	} {
		if _, err := nasGSSCompareCounts(tc.counts, ids, expected); err == nil || !strings.Contains(err.Error(), tc.want) {
			t.Errorf("%s: %v", name, err)
		}
	}
}

func TestNASGSSRosterResolvesOnlyCanonicalPaths(t *testing.T) {
	for path, ok := range map[string]bool{
		"recordings/3/continuous/1789227000.mp4": true,
		"joined/g/objects/x.mp4":                 true,
		"/recordings/3/x.mp4":                    false,
		"recordings//3/x.mp4":                    false,
		"recordings/3/../x.mp4":                  false,
		"recordings\\3\\x.mp4":                   false,
		"":                                       false,
		" .":                                     false,
	} {
		if validNASRelativePath(path) != ok {
			t.Errorf("%q: want %v", path, ok)
		}
	}
}

// gssIndex builds a generations index body from (generation, rows) pairs, each
// with its own registry object and a distinct SHA-256.
func gssIndex(pairs ...[2]any) string {
	var parts []string
	for n, pair := range pairs {
		gen := pair[0].(string)
		lines := gssIndexLine(gen, int64(pair[1].(int)))
		lines = strings.Replace(lines, strings.Repeat("a", 64), strings.Repeat(string(rune('b'+n)), 64), 1)
		parts = append(parts, lines)
	}
	return "[" + strings.Join(parts, ",") + "]"
}

// gssLoaderFixture is a migrated schema with the loader's account, one
// continuous recording, three catalogued clips, and a live public generation
// pin (0268).
func gssLoaderFixture(t *testing.T, prefix string) *pgxpool.Pool {
	t.Helper()
	ctx := context.Background()
	pool := joinedPurgeTestPool(t, prefix)
	if err := db.MigrateUp(ctx, pool, joinedPurgeMigrationsDir()); err != nil {
		t.Fatal(err)
	}
	if _, err := pool.Exec(ctx, `
INSERT INTO accounts(id,email) VALUES(47,'gss@example.invalid');
INSERT INTO account_api_keys(id,account_id,key_prefix,secret_hash) VALUES(47,47,'fixture-key','fixture-key');
INSERT INTO connections(id,account_id,kind,api_key_id) VALUES(13,47,'nas_pull',47);
INSERT INTO streams(id,provider,external_id,name,slug,source_url,recording_state,local_timezone,capture_type,source_family,execution_class,capture_family,expected_fps)
 VALUES(3,'test','3','test','test','https://storage.example.test','off','Asia/Tokyo','hls','video_manifest','video_live','continuous_video',30);
INSERT INTO storage_destinations(id,account_id,name,endpoint,region,bucket,access_key_id,secret_access_key_enc)
 VALUES(1,47,'test','https://storage.example.test','auto','fixture','fixture',decode('00','hex'));
INSERT INTO recordings(id,account_id,storage_destination_id,name,stream_url,cron_expr,cron_timezone,status,stream_id,paused_at)
 VALUES(30,47,1,'test','https://storage.example.test','* * * * *','Asia/Tokyo','paused',3,now());
INSERT INTO recording_clips(id,recording_id,storage_destination_id,endpoint,bucket,object_key,size_bytes,etag,sha256,fire_at,clip_start_at,clip_end_at,display_path)
 VALUES(1,30,1,'https://storage.example.test','fixture','a',1,'etag',repeat('a',64),now(),now(),now()+interval '1 second','recordings/3/continuous/1.mp4'),
       (2,30,1,'https://storage.example.test','fixture','b',1,'etag',repeat('a',64),now(),now(),now()+interval '1 second','recordings/3/continuous/2.mp4'),
       (3,30,1,'https://storage.example.test','fixture','c',1,'etag',repeat('a',64),now(),now(),now()+interval '1 second','recordings/3/continuous/3.mp4')`); err != nil {
		t.Fatal(err)
	}
	if _, err := pool.Exec(ctx, `UPDATE gss_public_generation_pin SET generation='549402679c9d5f158cece1c4f77bad16'`); err != nil {
		t.Fatal(err)
	}
	return pool
}

// gssLoaderParsed reads one roster and index the way the loader does.
func gssLoaderParsed(t *testing.T, roster, index string) ([]nasGSSHoldRow, []string, map[string]int64, map[string]nasGSSGenerationObject) {
	t.Helper()
	rows, err := parseNASGSSRoster(strings.NewReader(roster))
	if err != nil {
		t.Fatal(err)
	}
	entries, err := parseNASGSSGenerations(strings.NewReader(index))
	if err != nil {
		t.Fatal(err)
	}
	ids, expected, objects := nasGSSExpectedRows(entries)
	return rows, ids, expected, objects
}

// gssLoaderState is every committed hold and completion row, for comparison
// between the old per-row loader and the set-based one.
func gssLoaderState(t *testing.T, pool *pgxpool.Pool) string {
	t.Helper()
	ctx := context.Background()
	var loads, holds []string
	rows, err := pool.Query(ctx, `SELECT roster_sha256,generations_sha256,live_generation,counts::text,
 rows_expected,rows_loaded,clips,added FROM nas_cleanup_gss_roster_loads ORDER BY id`)
	if err != nil {
		t.Fatal(err)
	}
	for rows.Next() {
		var roster, index, live, counts string
		var rowsExpected, rowsLoaded, clips, added int64
		if err := rows.Scan(&roster, &index, &live, &counts, &rowsExpected, &rowsLoaded, &clips, &added); err != nil {
			t.Fatal(err)
		}
		loads = append(loads, fmt.Sprintf("%s|%s|%s|%s|%d|%d|%d|%d", roster, index, live, counts, rowsExpected, rowsLoaded, clips, added))
	}
	rows.Close()
	if rows, err = pool.Query(ctx, `SELECT clip_id FROM nas_cleanup_gss_source_holds ORDER BY clip_id`); err != nil {
		t.Fatal(err)
	}
	for rows.Next() {
		var clip int64
		if err := rows.Scan(&clip); err != nil {
			t.Fatal(err)
		}
		holds = append(holds, strconv.FormatInt(clip, 10))
	}
	rows.Close()
	return "loads:" + strings.Join(loads, "\n") + "\nholds:" + strings.Join(holds, ",")
}

// gssLegacyResolve is the per-row resolver the loader ran before the set-based
// rewrite, kept verbatim as the parity oracle: one query per roster row.
func gssLegacyResolve(ctx context.Context, q nasGSSHoldQuerier, rows []nasGSSHoldRow) (map[string][]int64, []int64, error) {
	const byPath = `SELECT c.id FROM recording_clips c JOIN recordings r ON r.id=c.recording_id
 WHERE r.account_id=47 AND c.display_path=$1 ORDER BY c.id`
	const byClip = `SELECT c.id FROM recording_clips c JOIN recordings r ON r.id=c.recording_id
 WHERE r.account_id=47 AND c.id=$1 ORDER BY c.id`
	perRow := make(map[string][]int64, len(rows))
	order := make([]int64, 0, len(rows))
	seen := map[int64]bool{}
	for _, row := range rows {
		label, sql, arg := fmt.Sprintf("clip_id %d", row.ClipID), byClip, any(row.ClipID)
		if row.ClipID == 0 {
			if !validNASRelativePath(row.RelativePath) {
				return nil, nil, fmt.Errorf("%q is not a canonical relative path", row.RelativePath)
			}
			label, sql, arg = fmt.Sprintf("path %q", row.RelativePath), byPath, any(row.RelativePath)
		}
		matched, err := q.Query(ctx, sql, arg)
		if err != nil {
			return nil, nil, fmt.Errorf("%s could not be resolved", label)
		}
		var found []int64
		for matched.Next() {
			var id int64
			if err := matched.Scan(&id); err != nil {
				matched.Close()
				return nil, nil, fmt.Errorf("%s could not be resolved", label)
			}
			found = append(found, id)
		}
		matched.Close()
		if err := matched.Err(); err != nil {
			return nil, nil, fmt.Errorf("%s could not be resolved", label)
		}
		if len(found) != 1 {
			return nil, nil, nasGSSResolutionError(label, found)
		}
		if !seen[found[0]] {
			seen[found[0]] = true
			order = append(order, found[0])
		}
		perRow[row.Generation+"\x00"+gssLegacyRowIdentity(row)] = found
	}
	return perRow, order, nil
}

func gssLegacyRowIdentity(row nasGSSHoldRow) string {
	if row.ClipID > 0 {
		return fmt.Sprintf("clip:%d", row.ClipID)
	}
	return row.RelativePath
}

// gssLegacyCounts is the old in-process distinct-clip counter.
func gssLegacyCounts(rows []nasGSSHoldRow, resolved map[string][]int64) map[string]int64 {
	distinct := map[string]map[int64]bool{}
	for _, row := range rows {
		for _, id := range resolved[row.Generation+"\x00"+gssLegacyRowIdentity(row)] {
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
	return counts
}

// gssLegacyImport is the whole pre-set-based loader transaction, unchanged: it
// resolves every roster row with one query, then writes the index, the holds
// and the completion row. It is the parity oracle for the new set path.
func gssLegacyImport(ctx context.Context, pool *pgxpool.Pool, rows []nasGSSHoldRow, ids []string, expected map[string]int64,
	objects map[string]nasGSSGenerationObject, live, rosterSHA, indexSHA string) (map[string]any, error) {
	tx, err := pool.Begin(ctx)
	if err != nil {
		return nil, err
	}
	defer tx.Rollback(ctx)
	resolved, clipIDs, err := gssLegacyResolve(ctx, tx, rows)
	if err != nil {
		return nil, err
	}
	loaded, err := nasGSSCompareCounts(gssLegacyCounts(rows, resolved), ids, expected)
	if err != nil {
		return nil, err
	}
	if _, err := tx.Exec(ctx, `SELECT nas_cleanup_gss_roster_lock(true)`); err != nil {
		return nil, fmt.Errorf("GSS roster lock unavailable")
	}
	var outstanding bool
	if err := tx.QueryRow(ctx, `SELECT EXISTS(SELECT 1 FROM nas_cleanup_day_units
 WHERE state='permitted' AND permit_expires_at IS NOT NULL AND permit_expires_at + interval '30 seconds' > clock_timestamp())`).Scan(&outstanding); err != nil {
		return nil, fmt.Errorf("day permit state unavailable")
	}
	if outstanding {
		return nil, fmt.Errorf("a day permit is still outstanding; import after it is receipted or expired")
	}
	var prevIDs []string
	var prevObjects []byte
	var prevFound bool
	if err := tx.QueryRow(ctx, `SELECT i.generations,i.objects::text FROM nas_cleanup_gss_roster_loads l
 JOIN nas_cleanup_gss_generation_indexes i ON i.generations_sha256=l.generations_sha256
 ORDER BY l.id DESC LIMIT 1`).Scan(&prevIDs, &prevObjects); err == nil {
		prevFound = true
	} else if err != pgx.ErrNoRows {
		return nil, fmt.Errorf("GSS generations index unavailable")
	}
	if prevFound {
		var recorded map[string]nasGSSGenerationObject
		if json.Unmarshal(prevObjects, &recorded) != nil {
			return nil, fmt.Errorf("GSS generations index unavailable")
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
		return nil, fmt.Errorf("GSS generations index import failed")
	}
	var stored []string
	var storedExpected, storedObjects []byte
	if err := tx.QueryRow(ctx, `SELECT generations,expected::text,objects::text FROM nas_cleanup_gss_generation_indexes
 WHERE generations_sha256=$1`, indexSHA).Scan(&stored, &storedExpected, &storedObjects); err != nil {
		return nil, fmt.Errorf("GSS generations index import failed")
	}
	var recordedExpected map[string]int64
	var recordedObjects map[string]nasGSSGenerationObject
	if json.Unmarshal(storedExpected, &recordedExpected) != nil || json.Unmarshal(storedObjects, &recordedObjects) != nil ||
		fmt.Sprint(stored) != fmt.Sprint(ids) || !gssLegacyMapsEqual(recordedExpected, expected) || !gssLegacyMapsEqual(recordedObjects, objects) {
		return nil, fmt.Errorf("a different generations index is already recorded under this digest")
	}
	tag, err := tx.Exec(ctx, `INSERT INTO nas_cleanup_gss_source_holds(clip_id)
 SELECT unnest($1::bigint[]) ON CONFLICT (clip_id) DO NOTHING`, clipIDs)
	if err != nil {
		return nil, fmt.Errorf("GSS hold import failed")
	}
	added := int(tag.RowsAffected())
	// The same per-generation source rows and attributed outputs the set path
	// records, so the two paths are still compared whole.
	for _, row := range rows {
		id := resolved[row.Generation+"\x00"+gssLegacyRowIdentity(row)][0]
		if _, err := tx.Exec(ctx, `INSERT INTO nas_cleanup_gss_source_generation_clips(generation,clip_id)
 VALUES($1,$2) ON CONFLICT DO NOTHING`, row.Generation, id); err != nil {
			return nil, fmt.Errorf("GSS source generation import failed")
		}
		if row.OutputKey != "" {
			if _, err := tx.Exec(ctx, `INSERT INTO nas_cleanup_gss_source_outputs(generation,object_key,clip_id,size_bytes,etag)
 VALUES($1,$2,$3,$4,$5) ON CONFLICT DO NOTHING`, row.Generation, row.OutputKey, id, row.OutputSizeBytes, row.OutputETag); err != nil {
				return nil, fmt.Errorf("GSS source output import failed")
			}
		}
	}
	var rollback string
	if err := tx.QueryRow(ctx, `SELECT coalesce((SELECT prev.live_generation FROM nas_cleanup_gss_roster_loads prev
 WHERE prev.live_generation<>$1 ORDER BY prev.id DESC LIMIT 1),'')`, live).Scan(&rollback); err != nil {
		return nil, fmt.Errorf("GSS roster completion record failed")
	}
	if rollback != "" {
		known := false
		for _, id := range ids {
			if id == rollback {
				known = true
			}
		}
		if !known {
			rollback = ""
		}
	}
	countsJSON, _ := json.Marshal(loaded)
	if _, err := tx.Exec(ctx, `INSERT INTO nas_cleanup_gss_roster_loads(roster_sha256,generations_sha256,live_generation,rollback_generation,counts,rows_expected,rows_loaded,clips,added)
 SELECT $1,$2,$3,$6,$4::jsonb,s.total,s.total,$5,$7 FROM
  (SELECT coalesce(sum(v::bigint),0) total FROM jsonb_each_text($4::jsonb) x(k,v)) s`,
		rosterSHA, indexSHA, live, string(countsJSON), len(clipIDs), rollback, added); err != nil {
		return nil, fmt.Errorf("GSS roster completion record failed")
	}
	if err := tx.Commit(ctx); err != nil {
		return nil, fmt.Errorf("GSS hold import failed")
	}
	return map[string]any{"phase": "GSS_SOURCE_HOLDS_IMPORTED", "roster_sha256": rosterSHA,
		"generations_sha256": indexSHA, "live_generation": live, "rollback_generation": rollback,
		"rows": len(rows), "clips": len(clipIDs),
		"generations": ids, "counts": loaded, "added": added}, nil
}

func gssLegacyMapsEqual[V comparable](a, b map[string]V) bool {
	if len(a) != len(b) {
		return false
	}
	for k, v := range a {
		if other, ok := b[k]; !ok || other != v {
			return false
		}
	}
	return true
}

// nasGSSImportDatabase runs the set-based loader's whole transaction.
func nasGSSImportDatabase(t *testing.T, pool *pgxpool.Pool, roster, index, live string) (map[string]any, error) {
	t.Helper()
	rows, ids, expected, objects := gssLoaderParsed(t, roster, index)
	ctx := context.Background()
	tx, err := pool.Begin(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer tx.Rollback(ctx)
	summary, err := nasGSSImport(ctx, tx, rows, ids, expected, objects, live, nasGSSRosterSHA([]byte(roster)), nasGSSRosterSHA([]byte(index)))
	if err != nil {
		return nil, err
	}
	if err := tx.Commit(ctx); err != nil {
		t.Fatal(err)
	}
	return summary, nil
}

// gssLegacyImportDatabase runs the same files through the per-row oracle.
func gssLegacyImportDatabase(t *testing.T, pool *pgxpool.Pool, roster, index, live string) (map[string]any, error) {
	t.Helper()
	rows, ids, expected, objects := gssLoaderParsed(t, roster, index)
	return gssLegacyImport(context.Background(), pool, rows, ids, expected, objects, live,
		nasGSSRosterSHA([]byte(roster)), nasGSSRosterSHA([]byte(index)))
}

// TestNASGSSLoaderSetPathParity runs the same roster and index files through the
// old per-row loader and the new set-based one on identical fixtures: the holds,
// the completion row, the summary and every refusal (ambiguous, unresolved,
// non-canonical, count mismatch, index shrink, missing live generation) must be
// the same.
func TestNASGSSLoaderSetPathParity(t *testing.T) {
	setPool := gssLoaderFixture(t, "nas_gss_parity_set")
	rowPool := gssLoaderFixture(t, "nas_gss_parity_row")
	ctx := context.Background()
	live := "549402679c9d5f158cece1c4f77bad16"
	index := gssIndex([2]any{live, 2}, [2]any{"g2", 1})
	roster := `{"generation":"` + live + `","clip_id":1}
{"generation":"` + live + `","relative_path":"recordings/3/continuous/2.mp4"}
{"generation":"g2","clip_id":1}
`
	// A second catalogued clip with the same display path makes that path
	// ambiguous; a clip of another account is invisible to both paths; a clip
	// id the catalog does not have is unresolved.
	for _, pool := range []*pgxpool.Pool{setPool, rowPool} {
		if _, err := pool.Exec(ctx, `
INSERT INTO accounts(id,email) VALUES(48,'other@example.invalid');
INSERT INTO recordings(id,account_id,storage_destination_id,name,stream_url,cron_expr,cron_timezone,status,stream_id,paused_at)
 VALUES(31,48,1,'other','https://storage.example.test','* * * * *','Asia/Tokyo','paused',3,now());
INSERT INTO recording_clips(id,recording_id,storage_destination_id,endpoint,bucket,object_key,size_bytes,etag,sha256,fire_at,clip_start_at,clip_end_at,display_path)
 VALUES(4,30,1,'https://storage.example.test','fixture','d',1,'etag',repeat('a',64),now(),now(),now()+interval '1 second','recordings/3/continuous/dup.mp4'),
       (5,30,1,'https://storage.example.test','fixture','e',1,'etag',repeat('a',64),now(),now(),now()+interval '1 second','recordings/3/continuous/dup.mp4'),
       (6,31,1,'https://storage.example.test','fixture','f',1,'etag',repeat('a',64),now(),now(),now()+interval '1 second','recordings/3/continuous/other.mp4')`); err != nil {
			t.Fatal(err)
		}
	}

	cases := []struct {
		name   string
		roster string
		index  string
		live   string
	}{
		{"complete import", roster, index, live},
		{"repeat import is idempotent", roster, index, live},
		{"ambiguous path", `{"generation":"` + live + `","relative_path":"recordings/3/continuous/dup.mp4"}` + "\n", index, live},
		{"unresolved clip id", `{"generation":"` + live + `","clip_id":9}` + "\n", index, live},
		{"another account's clip", `{"generation":"` + live + `","clip_id":6}` + "\n", index, live},
		{"another account's path", `{"generation":"` + live + `","relative_path":"recordings/3/continuous/other.mp4"}` + "\n", index, live},
		{"non-canonical path", `{"generation":"` + live + `","relative_path":"/recordings/3/continuous/1.mp4"}` + "\n", index, live},
		{"short generation", `{"generation":"` + live + `","clip_id":1}` + "\n" + `{"generation":"g2","clip_id":1}` + "\n", index, live},
		{"narrower index", `{"generation":"g2","clip_id":1}` + "\n", gssIndex([2]any{"g2", 1}), "g2"},
		{"changed registry", roster, strings.Replace(gssIndex([2]any{live, 2}, [2]any{"g2", 1}), strings.Repeat("b", 64), strings.Repeat("f", 64), 1), live},
		{"missing live generation", roster, index, "g9"},
		{"live pin is missing", roster, index, live},
	}
	for _, tc := range cases {
		setSummary, setErr := nasGSSImportDatabase(t, setPool, tc.roster, tc.index, tc.live)
		rowSummary, rowErr := gssLegacyImportDatabase(t, rowPool, tc.roster, tc.index, tc.live)
		if (setErr == nil) != (rowErr == nil) || fmt.Sprint(setErr) != fmt.Sprint(rowErr) {
			t.Fatalf("%s: set path %v, per-row path %v", tc.name, setErr, rowErr)
		}
		if setErr == nil {
			setJSON, _ := json.Marshal(setSummary)
			rowJSON, _ := json.Marshal(rowSummary)
			if string(setJSON) != string(rowJSON) {
				t.Fatalf("%s: summary\n set %s\n row %s", tc.name, setJSON, rowJSON)
			}
		}
		if set, row := gssLoaderState(t, setPool), gssLoaderState(t, rowPool); set != row {
			t.Fatalf("%s: state\n set %s\n row %s", tc.name, set, row)
		}
	}
	// The parity run wrote real holds and completion rows, not only refusals.
	if state := gssLoaderState(t, setPool); !strings.Contains(state, "holds:1,2") {
		t.Fatalf("parity import wrote no holds: %s", state)
	}
	// A missing pin refuses before any import, on both fixtures.
	for _, pool := range []*pgxpool.Pool{setPool, rowPool} {
		if _, err := pool.Exec(ctx, `DELETE FROM gss_public_generation_pin`); err != nil {
			t.Fatal(err)
		}
		before := gssLoaderState(t, pool)
		if _, err := nasGSSLiveGeneration(ctx, pool, ""); err == nil ||
			!strings.Contains(err.Error(), "live public generation pin is missing") {
			t.Fatalf("a missing pin was accepted: %v", err)
		}
		if gssLoaderState(t, pool) != before {
			t.Fatal("a missing pin wrote state")
		}
	}
}

// A roster line may attribute its clip to the stitched delivery output it was
// stitched into. A malformed attribution is refused before any lookup, and a
// key outside every root a generation's outputs can live under is never
// accepted; which output a valid-shaped key actually names is the pinned
// registry's call (TestNASGSSAttributionFollowsThePinnedRegistry).
func TestNASGSSRosterOutputAttributionIsExact(t *testing.T) {
	key := "datasets/global-street-scores-delivery/47/assets/" + strings.Repeat("c", 64) + "/manifest"
	good := `{"generation":"g","clip_id":1,"output_key":"` + key + `","output_size_bytes":900,"output_etag":"` + strings.Repeat("d", 32) + `"}`
	rows, err := parseNASGSSRoster(strings.NewReader(good + "\n" + `{"generation":"g","clip_id":2}` + "\n"))
	if err != nil || len(rows) != 2 || rows[0].OutputKey != key || rows[0].OutputSizeBytes != 900 ||
		rows[0].OutputETag != strings.Repeat("d", 32) || rows[1].OutputKey != "" {
		t.Fatalf("attributed roster: %+v %v", rows, err)
	}
	for name, body := range map[string]string{
		"size without key":         `{"generation":"g","clip_id":1,"output_size_bytes":900}`,
		"etag without key":         `{"generation":"g","clip_id":1,"output_etag":"` + strings.Repeat("d", 32) + `"}`,
		"zero size":                `{"generation":"g","clip_id":1,"output_key":"` + key + `","output_size_bytes":0}`,
		"outside every root":       `{"generation":"g","clip_id":1,"output_key":"managed/other/objects/x.mp4","output_size_bytes":9}`,
		"padded key":               `{"generation":"g","clip_id":1,"output_key":" ` + key + `","output_size_bytes":9}`,
		"uppercase etag":           `{"generation":"g","clip_id":1,"output_key":"` + key + `","output_size_bytes":9,"output_etag":"` + strings.ToUpper(strings.Repeat("d", 32)) + `"}`,
		"repeated clip and output": good + "\n" + good,
	} {
		if _, err := parseNASGSSRoster(strings.NewReader(body)); err == nil {
			t.Errorf("%s accepted", name)
		}
	}
}

// gssRegistryBody marshals one generation registry with the given outputs as its
// files (and assets for keys under the assets prefix).
func gssRegistryBody(t *testing.T, generation string, outputs ...map[string]any) []byte {
	t.Helper()
	files, assets := map[string]any{}, map[string]any{}
	for i, o := range outputs {
		if key, _ := o["key"].(string); strings.HasPrefix(key, nasGSSOutputPrefix+"assets/") {
			assets[fmt.Sprintf("/asset-%d", i)] = o
			continue
		}
		files[fmt.Sprint(i+1)] = o
	}
	raw, err := json.Marshal(map[string]any{"generation": generation, "schema_version": 1, "account_id": 47, "files": files, "assets": assets})
	if err != nil {
		t.Fatal(err)
	}
	return raw
}

// gssRegistryStore is an in-memory registry store keyed by object key.
type gssRegistryStore struct {
	objects map[string][]byte
	etags   map[string]string
}

func (s *gssRegistryStore) Head(_ context.Context, key string) (r2.ObjectHead, error) {
	raw, ok := s.objects[key]
	if !ok {
		return r2.ObjectHead{}, errors.New("not found")
	}
	return r2.ObjectHead{ETag: s.etags[key], SizeBytes: int64(len(raw))}, nil
}

func (s *gssRegistryStore) OpenExact(_ context.Context, key, etag, _ string) (io.ReadCloser, error) {
	raw, ok := s.objects[key]
	if !ok || s.etags[key] != etag {
		return nil, errors.New("changed")
	}
	return io.NopCloser(bytes.NewReader(raw)), nil
}

func gssRegistryIndexLine(gen string, rows int64, raw []byte, shaOverride, sizeOverride string) string {
	size := fmt.Sprint(len(raw))
	if sizeOverride != "" {
		size = sizeOverride
	}
	sha := nasGSSRosterSHA(raw)
	if shaOverride != "" {
		sha = shaOverride
	}
	return fmt.Sprintf(`{"generation":%q,"rows":%d,"object_key":%q,"size_bytes":%s,"sha256":%q}`,
		gen, rows, nasGSSGenerationObjectKey(gen), size, sha)
}

// An attributed roster line is accepted only when its output is a files (or
// assets) entry of its generation's pinned registry, at the registry's
// size_bytes and its etag (or at none when the registry's etag is a multipart
// upload). A joined/ output and an experimental/ output are both accepted: the
// served live and rollback rows live under those, not the delivery prefix.
func TestNASGSSAttributionFollowsThePinnedRegistry(t *testing.T) {
	gen := "549402679c9d5f158cece1c4f77bad16"
	single := "0123456789abcdef0123456789abcdef"
	joined := "joined/recovery-best14-20261125/objects/" + strings.Repeat("a", 64) + ".mp4"
	experimental := "experimental/stitching-confident-repairs/objects/" + strings.Repeat("b", 64) + ".mp4"
	delivery := nasGSSOutputPrefix + "assets/" + strings.Repeat("c", 64) + "/manifest"
	multipart := "joined/nightly-collation-v2/objects/" + strings.Repeat("d", 64) + ".mp4"
	raw := gssRegistryBody(t, gen,
		map[string]any{"key": joined, "etag": single, "sha256": strings.Repeat("1", 64), "size_bytes": 900, "verified": true},
		map[string]any{"key": experimental, "etag": strings.Repeat("e", 32), "sha256": strings.Repeat("2", 64), "size_bytes": 901, "verified": true},
		map[string]any{"key": delivery, "etag": strings.Repeat("f", 32), "sha256": strings.Repeat("3", 64), "size_bytes": 902, "verified": true},
		map[string]any{"key": multipart, "etag": strings.Repeat("0", 32) + "-7", "sha256": strings.Repeat("4", 64), "size_bytes": 903, "verified": true},
	)
	store := &gssRegistryStore{objects: map[string][]byte{nasGSSGenerationObjectKey(gen): raw},
		etags: map[string]string{nasGSSGenerationObjectKey(gen): "registry-etag"}}
	index := "[" + gssRegistryIndexLine(gen, 1, raw, "", "") + "]"
	entries, err := parseNASGSSGenerations(strings.NewReader(index))
	if err != nil {
		t.Fatal(err)
	}
	registries, err := nasGSSGenerationRegistries(context.Background(), store, entries)
	if err != nil || len(registries) != 1 {
		t.Fatalf("registries: %v %v", registries, err)
	}
	line := func(key string, size int64, etag string) string {
		row := fmt.Sprintf(`{"generation":%q,"clip_id":1,"output_key":%q,"output_size_bytes":%d`, gen, key, size)
		if etag != "" {
			row += fmt.Sprintf(`,"output_etag":%q`, etag)
		}
		return row + "}"
	}
	for name, body := range map[string]string{
		"joined output":       line(joined, 900, single),
		"experimental output": line(experimental, 901, strings.Repeat("e", 32)),
		"delivery asset":      line(delivery, 902, strings.Repeat("f", 32)),
		// A multipart registry etag has no content digest: the roster must name
		// none, and naming one is refused.
		"multipart output without etag": line(multipart, 903, ""),
		"no output":                     `{"generation":"` + gen + `","clip_id":1}`,
	} {
		rows, err := parseNASGSSRoster(strings.NewReader(body))
		if err != nil {
			t.Errorf("%s: roster refused: %v", name, err)
			continue
		}
		if err := nasGSSAttributeOutputs(rows, registries); err != nil {
			t.Errorf("%s refused: %v", name, err)
		}
	}
	for name, body := range map[string]string{
		"output not in the registry": line("joined/other-20260101/objects/"+strings.Repeat("9", 64)+".mp4", 900, single),
		"wrong size":                 line(joined, 901, single),
		"wrong etag":                 line(joined, 900, strings.Repeat("9", 32)),
		"etag on a multipart upload": line(multipart, 903, strings.Repeat("0", 32)),
		"wrong generation":           strings.Replace(line(joined, 900, single), gen, "g9", 1),
	} {
		rows, err := parseNASGSSRoster(strings.NewReader(body))
		if err != nil {
			t.Errorf("%s: roster refused before the registry check: %v", name, err)
			continue
		}
		err = nasGSSAttributeOutputs(rows, registries)
		if err == nil {
			t.Errorf("%s accepted", name)
			continue
		}
		if !strings.Contains(err.Error(), "roster line 1") {
			t.Errorf("%s: refusal does not name the line: %v", name, err)
		}
	}
}

// The registry content the attributions are checked against is the content the
// index pinned: a registry at the wrong size or SHA-256, or one that is
// unreadable, refuses before any roster line is attributed.
func TestNASGSSRegistriesMustMatchThePinnedIndex(t *testing.T) {
	gen := "549402679c9d5f158cece1c4f77bad16"
	joined := "joined/goodplus-20260911-generation-1/objects/" + strings.Repeat("a", 64) + ".mp4"
	raw := gssRegistryBody(t, gen, map[string]any{"key": joined, "etag": strings.Repeat("a", 32), "sha256": strings.Repeat("1", 64), "size_bytes": 900, "verified": true})
	key := nasGSSGenerationObjectKey(gen)
	store := &gssRegistryStore{objects: map[string][]byte{key: raw}, etags: map[string]string{key: "registry-etag"}}
	ctx := context.Background()
	parsed := func(body string) []nasGSSGenerationsEntry {
		entries, err := parseNASGSSGenerations(strings.NewReader(body))
		if err != nil {
			t.Fatal(err)
		}
		return entries
	}
	if _, err := nasGSSGenerationRegistries(ctx, store, parsed("["+gssRegistryIndexLine(gen, 1, raw, "", "")+"]")); err != nil {
		t.Fatalf("pinned registry refused: %v", err)
	}
	for name, body := range map[string]string{
		"different sha256": "[" + gssRegistryIndexLine(gen, 1, raw, strings.Repeat("f", 64), "") + "]",
		"different size":   "[" + gssRegistryIndexLine(gen, 1, raw, "", fmt.Sprint(len(raw)+1)) + "]",
	} {
		if _, err := nasGSSGenerationRegistries(ctx, store, parsed(body)); err == nil ||
			!strings.Contains(err.Error(), gen) {
			t.Errorf("%s: %v", name, err)
		}
	}
	// A gzipped registry is the same content, and its decoded outputs are what
	// an attribution is proved against.
	var gz bytes.Buffer
	writer := gzip.NewWriter(&gz)
	if _, err := writer.Write(raw); err != nil || writer.Close() != nil {
		t.Fatal("gzip")
	}
	gzStore := &gssRegistryStore{objects: map[string][]byte{key: gz.Bytes()}, etags: map[string]string{key: "gz-etag"}}
	registries, err := nasGSSGenerationRegistries(ctx, gzStore, parsed("["+gssRegistryIndexLine(gen, 1, gz.Bytes(), "", "")+"]"))
	if err != nil {
		t.Fatalf("gzipped registry: %v", err)
	}
	rows, err := parseNASGSSRoster(strings.NewReader(fmt.Sprintf(`{"generation":%q,"clip_id":1,"output_key":%q,"output_size_bytes":900,"output_etag":%q}`,
		gen, joined, strings.Repeat("a", 32))))
	if err != nil {
		t.Fatal(err)
	}
	if err := nasGSSAttributeOutputs(rows, registries); err != nil {
		t.Fatalf("gzipped registry attribution: %v", err)
	}
}

// gssRegistryBucket is a read-only S3 endpoint serving registry objects, so the
// loader's real R2 client path (HEAD, then If-Match GET) is exercised.
type gssRegistryBucket struct{ objects map[string][]byte }

func (b *gssRegistryBucket) ServeHTTP(w http.ResponseWriter, req *http.Request) {
	key := strings.TrimPrefix(req.URL.Path, "/bucket/")
	body, ok := b.objects[key]
	if !ok {
		w.WriteHeader(http.StatusNotFound)
		return
	}
	etag := `"` + nasGSSRosterSHA(body)[:32] + `"`
	if m := req.Header.Get("If-Match"); m != "" && strings.Trim(m, `"`) != strings.Trim(etag, `"`) {
		w.WriteHeader(http.StatusPreconditionFailed)
		return
	}
	w.Header().Set("ETag", etag)
	w.Header().Set("Content-Length", fmt.Sprint(len(body)))
	if req.Method == http.MethodGet {
		_, _ = w.Write(body)
	}
}

// gssLoaderConfig is the command config the loader opens its own pool and R2
// client from: the test schema through the DSN's search_path, and the fake
// endpoint the registry objects are served from.
func gssLoaderConfig(t *testing.T, pool *pgxpool.Pool, endpoint string) config.Config {
	t.Helper()
	dsn := strings.TrimSpace(os.Getenv("STOARAMA_TEST_DATABASE_URL"))
	var schema string
	if err := pool.QueryRow(context.Background(), `SELECT current_schema()`).Scan(&schema); err != nil {
		t.Fatal(err)
	}
	option := "options=-c%20search_path%3D" + schema
	if strings.Contains(dsn, "?") {
		dsn += "&" + option
	} else {
		dsn += "?" + option
	}
	return config.Config{DatabaseURL: dsn, R2AccountID: "account", R2AccessKeyID: "key", R2SecretAccessKey: "secret",
		R2Region: "auto", R2Bucket: "bucket", R2Endpoint: endpoint}
}

// A joined/ output and an experimental/ output are both attributed by the
// pinned registry of their own generation; an output the registry does not
// serve, or one at the wrong size or etag, refuses the whole load before the
// transaction writes anything.
func TestNASGSSLoaderAttributesOutputsByRegistry(t *testing.T) {
	ctx := context.Background()
	pool := gssLoaderFixture(t, "nas_gss_registry")
	live := "549402679c9d5f158cece1c4f77bad16"
	other := "g2"
	joinedKey := "joined/recovery-best14-20261125/objects/" + strings.Repeat("a", 64) + ".mp4"
	experimentalKey := "experimental/stitching-confident-repairs/objects/" + strings.Repeat("b", 64) + ".mp4"
	shared := "0123456789abcdef0123456789abcdef"
	liveRaw := gssRegistryBody(t, live, map[string]any{"key": joinedKey, "etag": shared, "sha256": strings.Repeat("1", 64), "size_bytes": 700, "verified": true})
	otherRaw := gssRegistryBody(t, other, map[string]any{"key": experimentalKey, "etag": strings.Repeat("e", 32), "sha256": strings.Repeat("2", 64), "size_bytes": 800, "verified": true})
	bucket := &gssRegistryBucket{objects: map[string][]byte{
		nasGSSGenerationObjectKey(live): liveRaw, nasGSSGenerationObjectKey(other): otherRaw}}
	server := httptest.NewServer(bucket)
	defer server.Close()
	cfg := gssLoaderConfig(t, pool, server.URL)
	index := "[" + gssRegistryIndexLine(live, 2, liveRaw, "", "") + "," + gssRegistryIndexLine(other, 1, otherRaw, "", "") + "]"
	write := func(name, body string) string {
		t.Helper()
		path := filepath.Join(t.TempDir(), name)
		if err := os.WriteFile(path, []byte(body), 0o600); err != nil {
			t.Fatal(err)
		}
		return path
	}
	attributed := `{"generation":"` + live + `","clip_id":1,"output_key":"` + joinedKey + `","output_size_bytes":700,"output_etag":"` + shared + `"}
{"generation":"` + live + `","relative_path":"recordings/3/continuous/2.mp4"}
{"generation":"` + other + `","clip_id":1,"output_key":"` + experimentalKey + `","output_size_bytes":800,"output_etag":"` + strings.Repeat("e", 32) + `"}
`
	indexPath := write("generations.json", index)
	summary, err := loadNASGSSRoster(ctx, cfg, write("roster.jsonl", attributed), indexPath, live, "", "")
	if err != nil {
		t.Fatalf("attributed load: %v", err)
	}
	if summary["live_generation"] != live || fmt.Sprint(summary["clips"]) != "2" {
		t.Fatalf("summary: %+v", summary)
	}
	var recorded int
	if err := pool.QueryRow(ctx, `SELECT count(*) FROM nas_cleanup_gss_source_outputs`).Scan(&recorded); err != nil {
		t.Fatal(err)
	}
	if recorded != 2 {
		t.Fatalf("recorded outputs %d, want 2", recorded)
	}
	before := gssLoaderState(t, pool)
	for name, body := range map[string]string{
		"output the registry does not serve": `{"generation":"` + live + `","clip_id":1,"output_key":"joined/other-20260101/objects/` + strings.Repeat("9", 64) + `.mp4","output_size_bytes":700}
{"generation":"` + other + `","clip_id":1,"output_key":"` + experimentalKey + `","output_size_bytes":800,"output_etag":"` + strings.Repeat("e", 32) + `"}
`,
		"wrong size": `{"generation":"` + live + `","clip_id":1,"output_key":"` + joinedKey + `","output_size_bytes":701}
{"generation":"` + other + `","clip_id":1,"output_key":"` + experimentalKey + `","output_size_bytes":800,"output_etag":"` + strings.Repeat("e", 32) + `"}
`,
		"wrong etag": `{"generation":"` + live + `","clip_id":1,"output_key":"` + joinedKey + `","output_size_bytes":700,"output_etag":"` + strings.Repeat("9", 32) + `"}
{"generation":"` + other + `","clip_id":1,"output_key":"` + experimentalKey + `","output_size_bytes":800,"output_etag":"` + strings.Repeat("e", 32) + `"}
`,
	} {
		if _, err := loadNASGSSRoster(ctx, cfg, write("roster.jsonl", body), indexPath, live, "", ""); err == nil ||
			!strings.Contains(err.Error(), "roster line 1") {
			t.Fatalf("%s accepted: %v", name, err)
		}
		if gssLoaderState(t, pool) != before {
			t.Fatalf("%s wrote state", name)
		}
	}
	// A registry that differs from the pinned size or SHA-256 refuses before any
	// roster line is attributed.
	tampered := &gssRegistryBucket{objects: map[string][]byte{nasGSSGenerationObjectKey(live): liveRaw,
		nasGSSGenerationObjectKey(other): gssRegistryBody(t, other, map[string]any{"key": experimentalKey, "etag": strings.Repeat("e", 32), "sha256": strings.Repeat("2", 64), "size_bytes": 801, "verified": true})}}
	repinned := "[" + gssRegistryIndexLine(live, 2, liveRaw, "", "") + "," + gssRegistryIndexLine(other, 1, otherRaw, "", "") + "]"
	tamperedSrv := httptest.NewServer(tampered)
	defer tamperedSrv.Close()
	if _, err := loadNASGSSRoster(ctx, gssLoaderConfig(t, pool, tamperedSrv.URL), write("roster.jsonl", attributed),
		write("generations.json", repinned), live, "", ""); err == nil || !strings.Contains(err.Error(), "registry") {
		t.Fatalf("a repinned registry was accepted: %v", err)
	}
	if gssLoaderState(t, pool) != before {
		t.Fatal("a repinned registry wrote state")
	}
}

// TestNASGSSLoaderImportsFiftyThousandRows is the size that made the per-row
// loader unusable: 50k distinct source clips must load in one transaction in
// seconds, not one round trip per row.
func TestNASGSSLoaderImportsFiftyThousandRows(t *testing.T) {
	ctx := context.Background()
	pool := gssLoaderFixture(t, "nas_gss_fifty_thousand")
	const clips = 50000
	const generation = "549402679c9d5f158cece1c4f77bad16"
	if _, err := pool.Exec(ctx, `UPDATE gss_public_generation_pin SET generation=$1`, generation); err != nil {
		t.Fatal(err)
	}
	if _, err := pool.CopyFrom(ctx, pgx.Identifier{"recording_clips"},
		[]string{"id", "recording_id", "storage_destination_id", "endpoint", "bucket", "object_key", "size_bytes",
			"etag", "sha256", "fire_at", "clip_start_at", "clip_end_at", "display_path"},
		pgx.CopyFromSlice(clips, func(i int) ([]any, error) {
			id := int64(1000 + i)
			path := fmt.Sprintf("recordings/3/continuous/%d.mp4", id)
			return []any{id, int64(30), int64(1), "https://storage.example.test", "fixture",
				fmt.Sprintf("obj-%d", id), int64(1), "etag", strings.Repeat("a", 64),
				time.Now(), time.Now(), time.Now().Add(time.Second), path}, nil
		})); err != nil {
		t.Fatal(err)
	}
	var roster strings.Builder
	for i := 0; i < clips; i++ {
		// Half by path, half by clip id: both identities must be set-based.
		if i%2 == 0 {
			fmt.Fprintf(&roster, `{"generation":%q,"clip_id":%d}`+"\n", generation, 1000+i)
		} else {
			fmt.Fprintf(&roster, `{"generation":%q,"relative_path":%q}`+"\n", generation,
				fmt.Sprintf("recordings/3/continuous/%d.mp4", 1000+i))
		}
	}
	index := gssIndex([2]any{generation, clips})
	started := time.Now()
	summary, err := nasGSSImportDatabase(t, pool, roster.String(), index, generation)
	elapsed := time.Since(started)
	if err != nil {
		t.Fatalf("50k import: %v", err)
	}
	if fmt.Sprint(summary["clips"]) != strconv.Itoa(clips) || summary["rows"] != clips {
		t.Fatalf("summary: %+v", summary)
	}
	var holds int64
	if err := pool.QueryRow(ctx, `SELECT count(*) FROM nas_cleanup_gss_source_holds`).Scan(&holds); err != nil {
		t.Fatal(err)
	}
	if holds != clips {
		t.Fatalf("holds %d of %d", holds, clips)
	}
	t.Logf("50k-row GSS roster imported in %s", elapsed)
	if elapsed > 30*time.Second {
		t.Fatalf("50k-row roster took %s; the load must be set-based, not one round trip per row", elapsed)
	}
	// The same roster again adds no hold: still one round trip per statement.
	started = time.Now()
	if _, err := nasGSSImportDatabase(t, pool, roster.String(), index, generation); err != nil {
		t.Fatalf("repeat 50k import: %v", err)
	}
	t.Logf("repeat 50k-row GSS roster imported in %s", time.Since(started))
	if err := pool.QueryRow(ctx, `SELECT count(*) FROM nas_cleanup_gss_source_holds`).Scan(&holds); err != nil {
		t.Fatal(err)
	}
	if holds != clips {
		t.Fatalf("repeat added holds: %d of %d", holds, clips)
	}
}

// The loader imports a complete roster and records its completion row; a later
// roster that repeats a source clip across generations dedupes it. A roster
// short of a generation, an ambiguous path, a repeated clip posing as two rows,
// an index that drops or rewrites a recorded generation, an index that omits
// the live generation, and an outstanding day permit all write nothing.
func TestNASGSSLoaderRecordsACompleteImport(t *testing.T) {
	ctx := context.Background()
	pool := gssLoaderFixture(t, "nas_gss_roster")
	// The live pointer the index must name is gss_public_generation_pin (0268).
	live := "549402679c9d5f158cece1c4f77bad16"
	roster := `{"generation":"` + live + `","clip_id":1}
{"generation":"` + live + `","relative_path":"recordings/3/continuous/2.mp4"}
{"generation":"g2","clip_id":1}
`
	index := gssIndex([2]any{live, 2}, [2]any{"g2", 1})
	summary, err := nasGSSImportDatabase(t, pool, roster, index, live)
	if err != nil {
		t.Fatalf("import: %v", err)
	}
	if fmt.Sprint(summary["clips"]) != "2" || summary["rows"] != 3 || summary["live_generation"] != live {
		t.Fatalf("summary: %+v", summary)
	}
	var loads, holds int
	if err := pool.QueryRow(ctx, `SELECT (SELECT count(*) FROM nas_cleanup_gss_roster_loads),(SELECT count(*) FROM nas_cleanup_gss_source_holds)`).Scan(&loads, &holds); err != nil {
		t.Fatal(err)
	}
	if loads != 1 || holds != 2 {
		t.Fatalf("loads %d holds %d (the same clip across generations dedupes)", loads, holds)
	}

	// The live generation is the database's public pin (0268); an explicit flag
	// must match it, and a missing pin refuses.
	if liveID, err := nasGSSLiveGeneration(ctx, pool, ""); err != nil || liveID != live {
		t.Fatalf("live pointer: %q %v", liveID, err)
	}
	if _, err := nasGSSLiveGeneration(ctx, pool, "ffffffffffffffffffffffffffffffff"); err == nil ||
		!strings.Contains(err.Error(), "is not the pinned public generation") {
		t.Fatalf("an explicit live id differing from the pin was accepted: %v", err)
	}
	// A short generation writes no completion row and no new hold.
	if _, err := nasGSSImportDatabase(t, pool, `{"generation":"`+live+`","clip_id":1}`+"\n"+`{"generation":"g2","clip_id":1}`+"\n",
		index, live); err == nil || !strings.Contains(err.Error(), "loaded 1 distinct clips of 2") {
		t.Fatalf("short roster: %v", err)
	}
	// The same clip supplied twice, by path and by id, is one distinct clip: it
	// cannot satisfy an expected second row.
	repeatIndex := gssIndex([2]any{live, 2}, [2]any{"g2", 1})
	if _, err := nasGSSImportDatabase(t, pool, `{"generation":"`+live+`","clip_id":1}
{"generation":"`+live+`","relative_path":"recordings/3/continuous/1.mp4"}
{"generation":"g2","clip_id":1}
`, repeatIndex, live); err == nil || !strings.Contains(err.Error(), "loaded 1 distinct clips of 2") {
		t.Fatalf("a clip named twice satisfied two rows: %v", err)
	}
	// A row that names no clip stops the import too.
	if _, err := nasGSSImportDatabase(t, pool, roster+`{"generation":"`+live+`","clip_id":9}`+"\n",
		gssIndex([2]any{live, 3}, [2]any{"g2", 1}), live); err == nil || !strings.Contains(err.Error(), "names no catalogued") {
		t.Fatalf("unresolvable row: %v", err)
	}
	// An index that drops the generation a completed load recorded is refused.
	if _, err := nasGSSImportDatabase(t, pool, `{"generation":"g2","clip_id":1}`+"\n", gssIndex([2]any{"g2", 1}), "g2"); err == nil ||
		!strings.Contains(err.Error(), "fewer than the previous load") {
		t.Fatalf("a narrower index was accepted: %v", err)
	}
	// A recorded generation with a different registry SHA-256 is refused.
	changed := strings.Replace(gssIndex([2]any{live, 2}, [2]any{"g2", 1}), strings.Repeat("b", 64), strings.Repeat("f", 64), 1)
	if _, err := nasGSSImportDatabase(t, pool, roster, changed, live); err == nil ||
		!strings.Contains(err.Error(), "changes the recorded registry") {
		t.Fatalf("a rewritten generation registry was accepted: %v", err)
	}
	// The live generation the pointer names must be in the index: a pin moved to
	// a generation the reviewed index does not name refuses the import.
	if _, err := nasGSSImportDatabase(t, pool, roster, index, "g9"); err == nil ||
		!strings.Contains(err.Error(), "omits the live generation g9") {
		t.Fatalf("an index without the live generation was accepted: %v", err)
	}
	// A day permit still outstanding holds the import: it may still unlink.
	if _, err := pool.Exec(ctx, `INSERT INTO nas_cleanup_day_plans(account_id,connection_id,label,policy_sha256,plan_sha256,units,files,bytes)
 VALUES(47,13,'gss-outstanding','bcc670a34024c2f8e2ba3df2566397f370d03e93ff33a7bb828c4b83eb123393',repeat('2',64),1,1,1)`); err != nil {
		t.Fatal(err)
	}
	if _, err := pool.Exec(ctx, `INSERT INTO nas_cleanup_day_units(plan_id,ordinal,stream_id,relative_dir,local_date,files,bytes,state,attempt,permit_token_sha256,permit_expires_at)
 VALUES((SELECT id FROM nas_cleanup_day_plans WHERE label='gss-outstanding'),1,3,'recordings/3/continuous','2026-09-12',1,1,'permitted',1,repeat('3',64),now()+interval '5 minutes')`); err != nil {
		t.Fatal(err)
	}
	if _, err := nasGSSImportDatabase(t, pool, roster, index, live); err == nil || !strings.Contains(err.Error(), "still outstanding") {
		t.Fatalf("an outstanding permit did not hold the import: %v", err)
	}
	// Expired past the client's margin is not outstanding.
	if _, err := pool.Exec(ctx, `UPDATE nas_cleanup_day_units SET permit_expires_at=now()-interval '1 minute'`); err != nil {
		t.Fatal(err)
	}
	if err := pool.QueryRow(ctx, `SELECT (SELECT count(*) FROM nas_cleanup_gss_roster_loads),(SELECT count(*) FROM nas_cleanup_gss_source_holds)`).Scan(&loads, &holds); err != nil {
		t.Fatal(err)
	}
	if loads != 1 || holds != 2 {
		t.Fatalf("a refused import committed: loads %d holds %d", loads, holds)
	}
	// A repeat of the identical roster is idempotent: a new completion row, no
	// new holds.
	if _, err := nasGSSImportDatabase(t, pool, roster, index, live); err != nil {
		t.Fatalf("repeat import: %v", err)
	}
	if err := pool.QueryRow(ctx, `SELECT (SELECT count(*) FROM nas_cleanup_gss_roster_loads),(SELECT count(*) FROM nas_cleanup_gss_source_holds),
 (SELECT added FROM nas_cleanup_gss_roster_loads ORDER BY id DESC LIMIT 1)`).Scan(&loads, &holds, new(int)); err != nil {
		t.Fatal(err)
	}
	if loads != 2 || holds != 2 {
		t.Fatalf("repeat: loads %d holds %d", loads, holds)
	}
	// The recorded registry is the authoritative per-generation object.
	var recorded map[string]nasGSSGenerationObject
	var raw string
	if err := pool.QueryRow(ctx, `SELECT objects::text FROM nas_cleanup_gss_generation_indexes WHERE generations_sha256=$1`,
		nasGSSRosterSHA([]byte(index))).Scan(&raw); err != nil {
		t.Fatal(err)
	}
	if json.Unmarshal([]byte(raw), &recorded) != nil || recorded[live].ObjectKey != nasGSSGenerationObjectKey(live) ||
		recorded[live].SizeBytes != 9 || len(recorded[live].SHA256) != 64 {
		t.Fatalf("recorded registry: %s", raw)
	}
	// Many unresolved rows are listed up to a bound, never one per million.
	var many strings.Builder
	for i := 0; i < 25; i++ {
		fmt.Fprintf(&many, `{"generation":%q,"clip_id":%d}`+"\n", live, 9000+i)
	}
	if _, err := nasGSSImportDatabase(t, pool, many.String(), gssIndex([2]any{live, 25}), live); err == nil ||
		!strings.Contains(err.Error(), "25 GSS roster rows do not resolve to exactly one clip") ||
		strings.Count(err.Error(), "names no catalogued") != nasGSSResolutionListLimit {
		t.Fatalf("many unresolved rows: %v", err)
	}
}

// TestNASGSSLoaderRecordsPerGenerationClipCounts: the 0284 day gate proves a
// roster complete from the counts a load records, not from counting the
// attribution on every call, so the loader writes one row per index generation
// in the same transaction that attributes the clips. Each row is the distinct
// clip count the load actually imported for that generation.
func TestNASGSSLoaderRecordsPerGenerationClipCounts(t *testing.T) {
	pool := gssLoaderFixture(t, "nas_gss_load_counts")
	ctx := context.Background()
	live := "549402679c9d5f158cece1c4f77bad16"
	index := gssIndex([2]any{live, 2}, [2]any{"g2", 1})
	roster := `{"generation":"` + live + `","clip_id":1}
{"generation":"` + live + `","relative_path":"recordings/3/continuous/2.mp4"}
{"generation":"g2","clip_id":1}
`
	if _, err := nasGSSImportDatabase(t, pool, roster, index, live); err != nil {
		t.Fatal(err)
	}
	rows, err := pool.Query(ctx, `SELECT c.generation,c.clips FROM nas_cleanup_gss_load_generation_clips_counts c
 JOIN nas_cleanup_gss_roster_loads l ON l.id=c.load_id ORDER BY c.generation`)
	if err != nil {
		t.Fatal(err)
	}
	defer rows.Close()
	got := map[string]int64{}
	for rows.Next() {
		var generation string
		var clips int64
		if err := rows.Scan(&generation, &clips); err != nil {
			t.Fatal(err)
		}
		got[generation] = clips
	}
	if err := rows.Err(); err != nil {
		t.Fatal(err)
	}
	// The live generation names two distinct clips (clip 1 and clip 2 by path);
	// g2 names clip 1 once, which the live generation already counted.
	if len(got) != 2 || got[live] != 2 || got["g2"] != 1 {
		t.Fatalf("recorded counts %v, want the distinct clips of each index generation", got)
	}
	// They are the load's, and the attribution they summarize: a mismatch would
	// make the gate prove the wrong roster complete.
	var mismatched int
	if err := pool.QueryRow(ctx, `SELECT count(*) FROM nas_cleanup_gss_load_generation_clips_counts c
 WHERE c.clips <> (SELECT count(*) FROM nas_cleanup_gss_source_generation_clips sc WHERE sc.generation=c.generation)`).Scan(&mismatched); err != nil {
		t.Fatal(err)
	}
	if mismatched != 0 {
		t.Fatalf("%d recorded counts disagree with the attribution", mismatched)
	}
	// Append-only, like the attribution: a recorded count is never rewritten.
	if _, err := pool.Exec(ctx, `UPDATE nas_cleanup_gss_load_generation_clips_counts SET clips=9`); err == nil {
		t.Fatal("a recorded load count was rewritten")
	}
	if _, err := pool.Exec(ctx, `DELETE FROM nas_cleanup_gss_load_generation_clips_counts`); err == nil {
		t.Fatal("a recorded load count was deleted")
	}
}
