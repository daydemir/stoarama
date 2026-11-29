package main

import (
	"context"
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

// A generations index is the reviewed list of every generation and its expected
// source rows: no repeats, no empty ids, no impossible counts.
func TestNASGSSGenerationsIndexParsesExactCounts(t *testing.T) {
	entries, err := parseNASGSSGenerations(strings.NewReader(`[{"generation":"g1","rows":2},{"generation":"g2","rows":1}]`))
	if err != nil || len(entries) != 2 || entries[0].Generation != "g1" || entries[1].Rows != 1 {
		t.Fatalf("generations: %+v %v", entries, err)
	}
	ids, expected := nasGSSExpectedRows(entries)
	if strings.Join(ids, ",") != "g1,g2" || expected["g1"] != 2 || expected["g2"] != 1 {
		t.Fatalf("expected rows: %v %v", ids, expected)
	}
	for name, body := range map[string]string{
		"empty":         `[]`,
		"not a list":    `{"generation":"g1","rows":1}`,
		"trailing data": `[{"generation":"g1","rows":1}] []`,
		"unknown field": `[{"generation":"g1","rows":1,"extra":true}]`,
		"no generation": `[{"rows":1}]`,
		"zero rows":     `[{"generation":"g1","rows":0}]`,
		"negative rows": `[{"generation":"g1","rows":-1}]`,
		"untrimmed id":  `[{"generation":" g1","rows":1}]`,
		"repeated id":   `[{"generation":"g1","rows":1},{"generation":"g1","rows":2}]`,
	} {
		if _, err := parseNASGSSGenerations(strings.NewReader(body)); err == nil {
			t.Errorf("%s accepted", name)
		}
	}
}

// A roster that omits a generation, adds an unpinned one, or loads fewer rows
// than the index expects stops the import; the message names every difference.
func TestNASGSSLoadCountsRefuseIncompleteRosters(t *testing.T) {
	rows := []nasGSSHoldRow{{Generation: "g1"}, {Generation: "g1"}, {Generation: "g2"}}
	ids, expected := []string{"g1", "g2"}, map[string]int64{"g1": 2, "g2": 1}
	loaded, err := nasGSSLoadCounts(rows, ids, expected)
	if err != nil || loaded["g1"] != 2 || loaded["g2"] != 1 {
		t.Fatalf("complete roster: %v %v", loaded, err)
	}
	for name, tc := range map[string]struct {
		rows []nasGSSHoldRow
		want string
	}{
		"short generation": {[]nasGSSHoldRow{{Generation: "g1"}, {Generation: "g2"}}, "g1 loaded 1 of 2"},
		"missing generation": {[]nasGSSHoldRow{{Generation: "g1"}, {Generation: "g1"}},
			"g2 loaded 0 of 1"},
		"unpinned generation": {append(rows, nasGSSHoldRow{Generation: "g3"}),
			"g3 is not in the generations index"},
	} {
		if _, err := nasGSSLoadCounts(tc.rows, ids, expected); err == nil || !strings.Contains(err.Error(), tc.want) {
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

// nasGSSImportDatabase is the loader's whole transaction against a migrated
// schema: it records one generations index and one completion row, or none.
func nasGSSImportDatabase(t *testing.T, pool *pgxpool.Pool, roster string, index string) (map[string]any, error) {
	t.Helper()
	rows, err := parseNASGSSRoster(strings.NewReader(roster))
	if err != nil {
		t.Fatal(err)
	}
	entries, err := parseNASGSSGenerations(strings.NewReader(index))
	if err != nil {
		t.Fatal(err)
	}
	ids, expected := nasGSSExpectedRows(entries)
	loaded, err := nasGSSLoadCounts(rows, ids, expected)
	if err != nil {
		return nil, err
	}
	ctx := context.Background()
	tx, err := pool.Begin(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer tx.Rollback(ctx)
	summary, err := nasGSSImport(ctx, tx, rows, ids, expected, loaded, nasGSSRosterSHA([]byte(roster)), nasGSSRosterSHA([]byte(index)))
	if err != nil {
		return nil, err
	}
	if err := tx.Commit(ctx); err != nil {
		t.Fatal(err)
	}
	return summary, nil
}

// The loader imports a complete roster and records its completion row; a later
// roster that repeats a source clip across generations dedupes it. A roster
// short of a generation, or an ambiguous path, writes nothing at all.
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
	roster := `{"generation":"g1","clip_id":1}
{"generation":"g1","relative_path":"recordings/3/continuous/2.mp4"}
{"generation":"g2","clip_id":1}
`
	index := `[{"generation":"g1","rows":2},{"generation":"g2","rows":1}]`
	summary, err := nasGSSImportDatabase(t, pool, roster, index)
	if err != nil {
		t.Fatalf("import: %v", err)
	}
	if fmt.Sprint(summary["clips"]) != "2" || summary["rows"] != 3 {
		t.Fatalf("summary: %+v", summary)
	}
	var loads, holds int
	if err := pool.QueryRow(ctx, `SELECT (SELECT count(*) FROM nas_cleanup_gss_roster_loads),(SELECT count(*) FROM nas_cleanup_gss_source_holds)`).Scan(&loads, &holds); err != nil {
		t.Fatal(err)
	}
	if loads != 1 || holds != 2 {
		t.Fatalf("loads %d holds %d (the same clip across generations dedupes)", loads, holds)
	}
	// A short generation writes no completion row and no new hold.
	if _, err := nasGSSImportDatabase(t, pool, `{"generation":"g1","clip_id":1}`+"\n"+`{"generation":"g2","clip_id":1}`+"\n",
		index); err == nil || !strings.Contains(err.Error(), "g1 loaded 1 of 2") {
		t.Fatalf("short roster: %v", err)
	}
	// A row that names no clip stops the import too.
	if _, err := nasGSSImportDatabase(t, pool, roster+`{"generation":"g1","clip_id":9}`+"\n",
		`[{"generation":"g1","rows":3},{"generation":"g2","rows":1}]`); err == nil || !strings.Contains(err.Error(), "names no catalogued") {
		t.Fatalf("unresolvable row: %v", err)
	}
	if err := pool.QueryRow(ctx, `SELECT (SELECT count(*) FROM nas_cleanup_gss_roster_loads),(SELECT count(*) FROM nas_cleanup_gss_source_holds)`).Scan(&loads, &holds); err != nil {
		t.Fatal(err)
	}
	if loads != 1 || holds != 2 {
		t.Fatalf("a refused import committed: loads %d holds %d", loads, holds)
	}
	// A repeat of the identical roster is idempotent: a new completion row, no
	// new holds.
	if _, err := nasGSSImportDatabase(t, pool, roster, index); err != nil {
		t.Fatalf("repeat import: %v", err)
	}
	if err := pool.QueryRow(ctx, `SELECT (SELECT count(*) FROM nas_cleanup_gss_roster_loads),(SELECT count(*) FROM nas_cleanup_gss_source_holds),
 (SELECT added FROM nas_cleanup_gss_roster_loads ORDER BY id DESC LIMIT 1)`).Scan(&loads, &holds, new(int)); err != nil {
		t.Fatal(err)
	}
	if loads != 2 || holds != 2 {
		t.Fatalf("repeat: loads %d holds %d", loads, holds)
	}
}
