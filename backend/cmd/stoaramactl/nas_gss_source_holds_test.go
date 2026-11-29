package main

import (
	"context"
	"encoding/json"
	"fmt"
	"strings"
	"testing"

	"github.com/daydemir/stoarama/backend/internal/db"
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

// A roster that omits a generation, adds an unpinned one, or names fewer
// DISTINCT clips than the index expects stops the import; the message names
// every difference. A clip named twice (by path and by id) counts once.
func TestNASGSSLoadCountsRefuseIncompleteRosters(t *testing.T) {
	rows := []nasGSSHoldRow{
		{Generation: "g1", RelativePath: "a/b.mp4"},
		{Generation: "g1", ClipID: 2},
		{Generation: "g2", RelativePath: "c/d.mp4"},
	}
	resolved := map[string][]int64{"g1\x00a/b.mp4": {1}, "g1\x00clip:2": {2}, "g2\x00c/d.mp4": {3}}
	ids, expected := []string{"g1", "g2"}, map[string]int64{"g1": 2, "g2": 1}
	loaded, err := nasGSSLoadCounts(rows, resolved, ids, expected)
	if err != nil || loaded["g1"] != 2 || loaded["g2"] != 1 {
		t.Fatalf("complete roster: %v %v", loaded, err)
	}
	// The same clip supplied twice, by path and by id, is one distinct clip.
	shared := map[string][]int64{"g1\x00a/b.mp4": {1}, "g1\x00clip:2": {1}, "g2\x00c/d.mp4": {3}}
	if loaded, err := nasGSSLoadCounts(rows, shared, ids, expected); err == nil ||
		!strings.Contains(err.Error(), "g1 loaded 1 distinct clips of 2") {
		t.Fatalf("a repeated clip satisfied an expected row: %v %v", loaded, err)
	}
	for name, tc := range map[string]struct {
		rows     []nasGSSHoldRow
		resolved map[string][]int64
		want     string
	}{
		"short generation": {rows[2:], map[string][]int64{"g2\x00c/d.mp4": {3}},
			"g1 loaded 0 distinct clips of 2"},
		"missing generation": {[]nasGSSHoldRow{rows[0], rows[1]},
			map[string][]int64{"g1\x00a/b.mp4": {1}, "g1\x00clip:2": {2}}, "g2 loaded 0 distinct clips of 1"},
		"unpinned generation": {append(rows, nasGSSHoldRow{Generation: "g3", RelativePath: "e/f.mp4"}),
			map[string][]int64{"g1\x00a/b.mp4": {1}, "g1\x00clip:2": {2}, "g2\x00c/d.mp4": {3}, "g3\x00e/f.mp4": {4}},
			"g3 is not in the generations index"},
	} {
		if _, err := nasGSSLoadCounts(tc.rows, tc.resolved, ids, expected); err == nil || !strings.Contains(err.Error(), tc.want) {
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

// A roster whose identity names no account clip, or more than one, stops the
// import; it never writes a partial hold set from a guessed mapping. The same
// source clip may appear in several generations and resolves once.
func TestNASGSSRosterClipIDsRequireExactlyOneAccountClip(t *testing.T) {
	ctx := context.Background()
	for name, q := range map[string]*gssFakeQuerier{
		"zero matches": {rows: map[string][][]int64{}},
		"two matches":  {rows: map[string][][]int64{"a/b.mp4": {{3, 4}}}},
	} {
		if _, err := nasGSSHoldClipIDs(ctx, q, []nasGSSHoldRow{{Generation: "g", RelativePath: "a/b.mp4"}}); err == nil {
			t.Errorf("%s accepted", name)
		}
	}
	if _, err := nasGSSHoldClipIDs(ctx, &gssFakeQuerier{}, []nasGSSHoldRow{{Generation: "g", ClipID: 7}}); err == nil {
		t.Fatal("an unresolvable clip id was accepted")
	}
	q := &gssFakeQuerier{rows: map[string][][]int64{"a/b.mp4": {{3}}, "c/d.mp4": {{9}}}}
	ids, err := nasGSSHoldClipIDs(ctx, q, []nasGSSHoldRow{
		{Generation: "g1", RelativePath: "a/b.mp4"},
		{Generation: "g2", RelativePath: "a/b.mp4"},
		{Generation: "g2", RelativePath: "c/d.mp4"},
	})
	if err != nil || len(ids) != 2 || ids[0] != 3 || ids[1] != 9 {
		t.Fatalf("shared source across generations: %v %v", ids, err)
	}
	// A path matching several clips names each of them.
	if _, err := nasGSSHoldClipIDs(ctx, &gssFakeQuerier{rows: map[string][][]int64{"a/b.mp4": {{3, 4}}}},
		[]nasGSSHoldRow{{Generation: "g", RelativePath: "a/b.mp4"}}); err == nil || !strings.Contains(err.Error(), "3, 4") {
		t.Fatalf("ambiguous path message: %v", err)
	}
}

// gssFakeQuerier answers the loader's resolution queries from a fixture; a
// missing key means no row matched.
type gssFakeQuerier struct {
	rows map[string][][]int64
}

func (q *gssFakeQuerier) Query(_ context.Context, _ string, args ...any) (pgx.Rows, error) {
	key, _ := args[0].(string)
	var ids []int64
	if found := q.rows[key]; len(found) > 0 {
		ids = found[0]
	}
	return &gssFakeRows{ids: ids}, nil
}

func (q *gssFakeQuerier) QueryRow(_ context.Context, _ string, args ...any) pgx.Row {
	return noRow{}
}

// gssFakeRows serves the fixture's clip ids; every other pgx.Rows method is
// unused by the resolver.
type gssFakeRows struct {
	pgx.Rows
	ids  []int64
	next int
}

func (r *gssFakeRows) Close()     {}
func (r *gssFakeRows) Err() error { return nil }

func (r *gssFakeRows) Next() bool {
	if r.next >= len(r.ids) {
		return false
	}
	r.next++
	return true
}

func (r *gssFakeRows) Scan(dest ...any) error {
	*dest[0].(*int64) = r.ids[r.next-1]
	return nil
}

type noRow struct{}

func (noRow) Scan(...any) error { return pgx.ErrNoRows }

// gssResolveBoth resolves a roster of two identities through the resolver, as
// the loader does per row.
func gssResolveBoth(q nasGSSHoldQuerier, rows []nasGSSHoldRow) (map[string][]int64, []int64, error) {
	return nasGSSResolveCounts(context.Background(), q, rows)
}

// nasGSSImportDatabase is the loader's whole transaction against a migrated
// schema: it records one generations index and one completion row, or none.
func nasGSSImportDatabase(t *testing.T, pool *pgxpool.Pool, roster, index, live string) (map[string]any, error) {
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
	ctx := context.Background()
	tx, err := pool.Begin(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer tx.Rollback(ctx)
	resolved, clipIDs, err := gssResolveBoth(tx, rows)
	if err != nil {
		return nil, err
	}
	loaded, err := nasGSSLoadCounts(rows, resolved, ids, expected)
	if err != nil {
		return nil, err
	}
	summary, err := nasGSSImport(ctx, tx, rows, ids, expected, objects, loaded, clipIDs, live, nasGSSRosterSHA([]byte(roster)), nasGSSRosterSHA([]byte(index)))
	if err != nil {
		return nil, err
	}
	if err := tx.Commit(ctx); err != nil {
		t.Fatal(err)
	}
	return summary, nil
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

// The loader imports a complete roster and records its completion row; a later
// roster that repeats a source clip across generations dedupes it. A roster
// short of a generation, an ambiguous path, a repeated clip posing as two rows,
// an index that drops or rewrites a recorded generation, an index that omits
// the live generation, and an outstanding day permit all write nothing.
func TestNASGSSLoaderRecordsACompleteImport(t *testing.T) {
	ctx := context.Background()
	pool := joinedPurgeTestPool(t, "nas_gss_roster")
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
	// The live pointer the index must name is gss_public_generation_pin (0268).
	live := "549402679c9d5f158cece1c4f77bad16"
	if _, err := pool.Exec(ctx, `UPDATE gss_public_generation_pin SET generation=$1`, live); err != nil {
		t.Fatal(err)
	}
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
}
