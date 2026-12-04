package api

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"os"
	osexec "os/exec"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/daydemir/stoarama/backend/internal/config"
	"github.com/daydemir/stoarama/backend/internal/db"
	"github.com/go-chi/chi/v5"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
)

// Stream 3 (Asia/Tokyo) keeps local [2026-09-16, 2026-10-06); 78 is Keep Everything.
const (
	dayFixtureFolder = "99991_asia_japan_tokyo_shinjuku9"
	dayFixtureKE     = "04_Asia_South_Korea_Seoul_Daechi_Station_Intersection"
)

const dayGoldenDigest = "9116c84bd7061b32fa4560b4d0eeafafb47928ed9482772d4ae6d6e2cca5feb3"

// A Keep Everything unit's names follow its unit line (preparer and runner pin the same).
const dayGoldenKEDigest = "e49626b3909930c3726bae74feccaae438249f9a49dc43c9ada3a2877e8e98f9"

func dayPlazaDir(folder string, d time.Time) string {
	return fmt.Sprintf("%s/%s/%02d-%s", folder, d.Month(), d.Day(), d.Weekday())
}

func dayPlazaName(d time.Time, hhmmss string) string {
	return fmt.Sprintf("03_shinjuku_%04d_%s_W%d_%s_hour_%s.mp4", d.Year(), d.Month(), (d.Day()-1)/7+1, d.Weekday(), hhmmss)
}

func dayDate(s string) time.Time {
	d, _ := time.Parse(time.DateOnly, s)
	return d
}

// dayMedia names one plaza media file the preparer would list for that day.
func dayMedia(d time.Time, hhmmss string, size int64) nasCleanupDayName {
	return nasCleanupDayName{Name: dayPlazaName(d, hhmmss), SizeBytes: size}
}

// dayNamed makes a unit name exactly these media, with totals derived from them.
func dayNamed(u nasCleanupDayUnit, names ...nasCleanupDayName) nasCleanupDayUnit {
	u.Names, u.Files, u.Bytes = names, int64(len(names)), 0
	for _, n := range names {
		u.Bytes += n.SizeBytes
	}
	return u
}

// dayGSSObject is the registry object one generation's index entry records, as
// read from the R2 generations prefix.
func dayGSSObject(gen string, size int64, sha string) string {
	return fmt.Sprintf(`jsonb_build_object('object_key','datasets/global-street-scores-delivery/47/public/generations/%s.json',
 'size_bytes',%d,'sha256',%s)`, gen, size, sha)
}

// dayGSSCatalog holds the live public generation pin the index must name; a
// generation id is the public 32-hex identity.
const dayGSSLive = "549402679c9d5f158cece1c4f77bad16"

// dayGSSRoster records a completed GSS roster import (0261, 0280) that the day
// lane requires: one generation with `rows` distinct source rows, loaded
// completely, naming the live public generation. It returns the generations
// digest a plan pins. A hold row alone is never enough.
func dayGSSRoster(t *testing.T, exec func(string, ...any), rows int64) string {
	t.Helper()
	raw := fmt.Sprintf(`[{"generation":%q,"rows":%d}]`, dayGSSLive, rows)
	digest := cleanupSHA([]byte(raw))
	exec(`INSERT INTO nas_cleanup_gss_generation_indexes(generations_sha256,generations,objects,expected)
 VALUES($1,ARRAY[$2::text],jsonb_build_object($2::text,`+dayGSSObject(dayGSSLive, 1, "repeat('a',64)")+`),
  jsonb_build_object($2::text,$3::bigint)) ON CONFLICT (generations_sha256) DO NOTHING`, digest, dayGSSLive, rows)
	exec(`INSERT INTO nas_cleanup_gss_roster_loads(roster_sha256,generations_sha256,live_generation,counts,rows_expected,rows_loaded,clips,added)
 VALUES($1,$2,$3,jsonb_build_object($3::text,$4::bigint),$4,$4,1,1)`, digest, digest, dayGSSLive, rows)
	return digest
}

func TestNASCleanupDayClientVersion(t *testing.T) {
	for _, v := range nasCleanupDayVersions {
		if !nasCleanupSupportsExecution(v) || !nasCleanupSupportsBulk(v) || !nasCopySupportsVersion(v) || !SupportsNASStorageBudget(v) ||
			!nasLowMemoryRawCopyOnly(v) || nasClientSupportsStitchProof(v) || !nasFastCopyLine(v) || nasFastCopyLine(nasKeep20CleanupClientVersion) {
			t.Fatalf("day-cleanup release %s must keep the fast-copy line capabilities", v)
		}
	}
	if !pullPathAllowed("POST", "/api/v1/account/connections/cleanup/day-permit") || !pullPathAllowed("POST", "/api/v1/account/connections/cleanup/day-receipt") {
		t.Fatal("NAS key cannot reach the day cleanup routes")
	}
}

func TestNASCleanupDayFolderMapMatchesClient(t *testing.T) {
	client, err := os.ReadFile("../../../clients/nas-pull/nas_cleanup_folder_streams.json")
	if err != nil || !bytes.Equal(client, cleanupFolderStreamsJSON) {
		t.Fatal("server folder map differs from the NAS client's pinned map")
	}
	if _, err := cleanupFolderStreams(); err != nil {
		t.Fatal(err)
	}
}

func TestNASCleanupDayPathDates(t *testing.T) {
	tokyo, _ := time.LoadLocation("Asia/Tokyo")
	day := dayDate("2026-09-12")
	dir := dayPlazaDir(dayFixtureFolder, day)
	for _, tc := range []struct {
		dir, name string
		want      string
	}{
		{dir, dayPlazaName(day, "103000"), "2026-09-12"},
		{dir, dayPlazaName(day, "01"), "2026-09-12"},
		{dir, dayPlazaName(dayDate("2020-09-12"), "103000"), "2020-09-12"}, // same month/day/weekday, other year
		{dir, strings.Replace(dayPlazaName(day, "103000"), "_W2_", "_W3_", 1), ""},
		{dir, strings.Replace(dayPlazaName(day, "103000"), "September", "October", 1), ""},
		{dir, dayPlazaName(day, "103000") + ".stoarama.json", ""},
		{dir, "notes.mp4", ""},
		// 2026-09-12T15:30:00Z is 2026-09-13 00:30 in Tokyo.
		{"recordings/366/continuous", "1789227000.mp4", "2026-09-13"},
		{"recordings/366/77", "1789227000000.mp4", "2026-09-13"},
		{"recordings/366/77", "1789227000.mp4", ""},
		{"recordings/366/continuous/x", "1789227000.mp4", ""},
	} {
		got, ok := cleanupDayFileDate(tc.dir, tc.name, tokyo)
		if (tc.want == "") == ok || (ok && got.Format(time.DateOnly) != tc.want) {
			t.Errorf("%s/%s: got %v %v, want %q", tc.dir, tc.name, got, ok, tc.want)
		}
	}
}

func TestNASCleanupDayWindowAndScope(t *testing.T) {
	// The window is the served ledger's: stream 3's Best-14 days are
	// 2026-09-19..10-02, so keep-20 is 09-16..10-05 inclusive, and the day lane
	// keeps a full guard day on each side.
	f := dayKEReady(t)
	ctx := context.Background()
	for date, ok := range map[string]bool{
		"2026-09-13": true, "2026-09-14": true, "2026-09-15": false, // boundary before the window
		"2026-09-16": false, "2026-09-30": false, "2026-10-05": false, // inside
		"2026-10-06": false, "2026-10-07": true, "2026-11-20": true, // boundary after, then outside
	} {
		d := dayDate(date)
		// A non-Keep-Everything plaza day is a directory-mode unit: it names none.
		u := nasCleanupDayUnit{RelativeDir: dayPlazaDir(dayFixtureFolder, d), LocalDate: date, StreamID: 3, Files: 1, Bytes: 1}
		_, _, _, err := cleanupDayStatic(ctx, f.pool, u)
		if (err == nil) != ok {
			t.Errorf("%s: err=%v, want eligible=%v", date, err, ok)
		}
	}
	d := dayDate("2026-10-10")
	for label, u := range map[string]nasCleanupDayUnit{
		"wrong stream":    {RelativeDir: dayPlazaDir(dayFixtureKE, d), LocalDate: "2026-10-10", StreamID: 3, Files: 1, Bytes: 1},
		"date mismatch":   {RelativeDir: dayPlazaDir(dayFixtureFolder, d), LocalDate: "2026-10-17", StreamID: 3, Files: 1, Bytes: 1},
		"unmapped folder": {RelativeDir: dayPlazaDir("unreviewed", d), LocalDate: "2026-10-10", StreamID: 3, Files: 1, Bytes: 1},
		"undated layout":  {RelativeDir: dayFixtureFolder + "/misc", LocalDate: "2026-10-10", StreamID: 3, Files: 1, Bytes: 1},
		"joined root":     {RelativeDir: "joined/" + dayPlazaDir(dayFixtureFolder, d), LocalDate: "2026-10-10", StreamID: 3, Files: 1, Bytes: 1},
		// A non-KE plaza day is directory mode: naming files is refused, and so
		// is a flat (names-mode) unit without names.
		"plaza with names": dayNamed(nasCleanupDayUnit{RelativeDir: dayPlazaDir(dayFixtureFolder, d), LocalDate: "2026-10-10", StreamID: 3},
			dayMedia(d, "103000", 100)),
		"flat without names": {RelativeDir: dayFixtureFolder + "/30/continuous", LocalDate: "2026-10-10", StreamID: 3, Files: 1, Bytes: 1},
	} {
		if _, _, _, err := cleanupDayStatic(ctx, f.pool, u); err == nil {
			t.Errorf("%s unit qualified", label)
		}
	}
	// A stream the served ledger does not name has no window: every day stays.
	unk := nasCleanupDayUnit{RelativeDir: dayPlazaDir(dayFixtureFolder, dayDate("2026-10-10")),
		LocalDate: "2026-10-10", StreamID: 17268, Files: 1, Bytes: 1}
	if _, _, _, err := cleanupDayStatic(ctx, f.pool, unk); err == nil {
		// Stream 17268 must also be in the reviewed folder map for this to reach
		// the window check; either way the unit may not qualify.
		t.Error("a stream the served ledger does not name qualified a day")
	}
	// Golden digest shared with prepare_keep28_plans.day_digest and the runner.
	units := []nasCleanupDayUnit{{RelativeDir: "a/September/12-Saturday", LocalDate: "2026-09-12", StreamID: 3, Files: 2, Bytes: 300}}
	if got := cleanupDayDigest(units); got != dayGoldenDigest {
		t.Fatalf("day digest %s", got)
	}
	ke := []nasCleanupDayUnit{{RelativeDir: "a/September/12-Saturday", LocalDate: "2026-09-12", StreamID: 78, Files: 2, Bytes: 300,
		Names: []nasCleanupDayName{{Name: "a.mp4", SizeBytes: 100}, {Name: "b.mp4", SizeBytes: 200}}}}
	if got := cleanupDayDigest(ke); got != dayGoldenKEDigest {
		t.Fatalf("Keep Everything day digest %s", got)
	}
	// The client requires dir mode for a non-KE plaza day and names mode for a
	// flat one and for Keep Everything.
	nonKE := cleanupKeepWindow{StreamID: 3}
	keWindow := cleanupKeepWindow{StreamID: 78, KeepEverything: true}
	plaza := nasCleanupDayUnit{RelativeDir: dayPlazaDir(dayFixtureFolder, d), StreamID: 3}
	if cleanupDayModeOf(nonKE, plaza) != nasCleanupDayDir {
		t.Fatal("a non-KE plaza unit must be permitted in dir mode")
	}
	if cleanupDayModeOf(nonKE, nasCleanupDayUnit{RelativeDir: dayFixtureFolder + "/30/continuous", StreamID: 3}) != nasCleanupDayNames {
		t.Fatal("a flat unit must be permitted in names mode")
	}
	if cleanupDayModeOf(keWindow, nasCleanupDayUnit{RelativeDir: dayPlazaDir(dayFixtureKE, d), StreamID: 78}) != nasCleanupDayNames {
		t.Fatal("a Keep Everything plaza unit must be permitted in names mode")
	}
}

func dayTestPool(t *testing.T) *pgxpool.Pool {
	return dayTestPoolMigratedThrough(t, "")
}

// dayTestPoolMigratedThrough is dayTestPool with a migration cutoff: it applies
// only the migrations whose name sorts before the given prefix, so a test can
// let MigrateUp apply the files under test for real instead of reading them.
func dayTestPoolMigratedThrough(t *testing.T, before string) *pgxpool.Pool {
	t.Helper()
	dsn := os.Getenv("STOARAMA_TEST_DATABASE_URL")
	if dsn == "" {
		t.Skip("set STOARAMA_TEST_DATABASE_URL")
	}
	ctx := context.Background()
	admin, err := pgxpool.New(ctx, dsn)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(admin.Close)
	schema := pgx.Identifier{fmt.Sprintf("nas_day_%d", time.Now().UnixNano())}.Sanitize()
	if _, err = admin.Exec(ctx, "CREATE SCHEMA "+schema); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { admin.Exec(ctx, "DROP SCHEMA "+schema+" CASCADE") })
	cfg, err := pgxpool.ParseConfig(dsn)
	if err != nil {
		t.Fatal(err)
	}
	cfg.ConnConfig.RuntimeParams["search_path"] = schema
	pool, err := pgxpool.NewWithConfig(ctx, cfg)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(pool.Close)
	dir := findMigrationsDir(t)
	if before != "" {
		if dir, err = migrationPrefix(t, dir, before); err != nil {
			t.Fatal(err)
		}
	}
	if err = db.MigrateUp(ctx, pool, dir); err != nil {
		t.Fatal(err)
	}
	return pool
}

// migrationPrefix returns a temporary directory holding only the migrations in
// dir whose name sorts before the given prefix, so MigrateUp can apply the
// remaining files later for real.
func migrationPrefix(t *testing.T, dir, before string) (string, error) {
	t.Helper()
	entries, err := os.ReadDir(dir)
	if err != nil {
		return "", err
	}
	out, err := os.MkdirTemp("", "migrations-prefix-")
	if err != nil {
		return "", err
	}
	t.Cleanup(func() { os.RemoveAll(out) })
	for _, e := range entries {
		if !strings.HasSuffix(e.Name(), ".sql") || e.Name() >= before {
			continue
		}
		body, err := os.ReadFile(filepath.Join(dir, e.Name()))
		if err != nil {
			return "", err
		}
		if err = os.WriteFile(filepath.Join(out, e.Name()), body, 0600); err != nil {
			return "", err
		}
	}
	return out, nil
}

func dayCall(h func(http.ResponseWriter, *http.Request), id string, body any) *httptest.ResponseRecorder {
	method, payload := "GET", []byte(nil)
	if body != nil {
		method, payload = "POST", must(json.Marshal(body))
	}
	req := httptest.NewRequest(method, "/service", bytes.NewReader(payload))
	route := chi.NewRouteContext()
	route.URLParams.Add("id", id)
	w := httptest.NewRecorder()
	h(w, req.WithContext(context.WithValue(req.Context(), chi.RouteCtxKey, route)))
	return w
}

func must(b []byte, err error) []byte {
	if err != nil {
		panic(err)
	}
	return b
}

var dayTokyo, _ = time.LoadLocation("Asia/Tokyo")

// dayFixture is a migrated schema with stream 3's NAS connection and an active
// keep20 epoch. clip catalogues one NAS file in the directory named for day,
// spanning [start, end).
func dayFixture(t *testing.T) (pool *pgxpool.Pool, exec func(string, ...any), clip func(id int64, day, hhmmss string, size int64, start, end time.Time)) {
	return dayFixtureUsing(t, dayTestPool(t), true)
}

// Historical authority tests intentionally exercise the 0290/0292/0319
// mechanisms before the new immutable dates, not the current frozen contract.
func dayFixtureHistorical(t *testing.T) (pool *pgxpool.Pool, exec func(string, ...any), clip func(id int64, day, hhmmss string, size int64, start, end time.Time)) {
	pool = dayTestPoolMigratedThrough(t, "0322_")
	// These fixtures have no added band: current Go has an additional refusal
	// query; the historical migration under test predates that function.
	if _, err := pool.Exec(context.Background(), `CREATE FUNCTION nas_keep20_newly_protected_day(bigint,date) RETURNS boolean LANGUAGE sql STABLE AS 'SELECT false';
CREATE FUNCTION nas_keep20_newly_protected_media(bigint,timestamptz,timestamptz) RETURNS boolean LANGUAGE sql STABLE AS 'SELECT false'`); err != nil {
		t.Fatal(err)
	}
	return dayFixtureUsing(t, pool, false)
}

func dayFixtureUsing(t *testing.T, pool *pgxpool.Pool, freeze bool) (*pgxpool.Pool, func(string, ...any), func(id int64, day, hhmmss string, size int64, start, end time.Time)) {
	var clip func(id int64, day, hhmmss string, size int64, start, end time.Time)
	ctx := context.Background()
	exec := func(sql string, args ...any) {
		t.Helper()
		if _, err := pool.Exec(ctx, sql, args...); err != nil {
			t.Fatal(err)
		}
	}
	exec(`
INSERT INTO accounts(id,email) VALUES(47,'nas-day@example.invalid');
INSERT INTO account_api_keys(id,account_id,key_prefix,secret_hash) VALUES(47,47,'fixture-key','fixture-key');
INSERT INTO connections(id,account_id,kind,api_key_id) VALUES(13,47,'nas_pull',47);
INSERT INTO streams(id,provider,external_id,name,slug,source_url,recording_state,local_timezone,capture_type,source_family,execution_class,capture_family,expected_fps)
 VALUES(3,'test','3','test','test','https://storage.example.test','off','Asia/Tokyo','hls','video_manifest','video_live','continuous_video',30);
INSERT INTO storage_destinations(id,account_id,name,endpoint,region,bucket,access_key_id,secret_access_key_enc)
 VALUES(1,47,'test','https://storage.example.test','auto','fixture','fixture',decode('00','hex'));
INSERT INTO recordings(id,account_id,storage_destination_id,name,stream_url,cron_expr,cron_timezone,status,stream_id,paused_at)
 VALUES(30,47,1,'test','https://storage.example.test','* * * * *','Asia/Tokyo','paused',3,now())`)
	tx, err := pool.Begin(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if err = ActivateNASDeliveryFence(ctx, tx); err != nil {
		t.Fatal(err)
	}
	if err = tx.Commit(ctx); err != nil {
		t.Fatal(err)
	}
	exec(`SELECT activate_nas_media_keep20($1,'')`, cleanupPolicySHA)
	dayBest14Seed(t, exec, freeze)
	clip = func(id int64, day, hhmmss string, size int64, start, end time.Time) {
		t.Helper()
		d := dayDate(day)
		p := dayPlazaDir(dayFixtureFolder, d) + "/" + dayPlazaName(d, hhmmss)
		exec(`INSERT INTO recording_clips(id,recording_id,storage_destination_id,endpoint,bucket,object_key,size_bytes,etag,sha256,
 fire_at,clip_start_at,clip_end_at,display_path,purged_at) VALUES($1,30,1,'https://storage.example.test','fixture',$2,$3,'etag',repeat('a',64),$4,$4,$5,$6,now())`,
			id, fmt.Sprintf("obj-%d", id), size, start, end, p)
		exec(`INSERT INTO nas_inventory_files(connection_id,clip_id,recording_id,relative_path,size_bytes,sha256,state,client_updated_at)
 VALUES(13,$1,30,$2,$3,repeat('a',64),'present',now())`, id, p, size)
	}
	return pool, exec, clip
}

func dayAt(day, hhmmss string) time.Time {
	at, _ := time.ParseInLocation("2006-01-02 150405", day+" "+hhmmss, dayTokyo)
	return at
}

// Owner rule (Mooney/Deniz: "the nas keeps all keep 20 footage"): a bulk
// unit is a whole stream-day lying entirely outside the pinned window with a
// full guard day each side; boundary days stay per-file.
func TestNASCleanupDayNeverBulkDeletesBoundaryDay(t *testing.T) {
	policy, err := cleanupEmbeddedPolicy()
	if err != nil {
		t.Fatal(err)
	}
	for id, w := range policy.Streams {
		if w.KeepEverything {
			continue
		}
		loc, err := time.LoadLocation(w.Timezone)
		if err != nil {
			t.Fatal(err)
		}
		first := w.start.In(loc)
		day := time.Date(first.Year(), first.Month(), first.Day(), 0, 0, 0, 0, time.UTC).AddDate(0, 0, -5)
		for ; !day.After(w.end.AddDate(0, 0, 5)); day = day.AddDate(0, 0, 1) {
			local := time.Date(day.Year(), day.Month(), day.Day(), 0, 0, 0, 0, loc)
			// The local day widened by a guard day each side must miss [start, end).
			clear := !local.AddDate(0, 0, 2).After(w.start) || !local.AddDate(0, 0, -1).Before(w.end)
			if cleanupDayOutside(w, day) && !clear {
				t.Errorf("stream %d: %s eligible within a day of its window", id, day.Format(time.DateOnly))
			}
		}
	}

	pool, _, clip := dayFixture(t)
	ctx := context.Background()
	// A non-KE plaza day is a directory-mode unit: it names none.
	unit := func(day string) nasCleanupDayUnit {
		return nasCleanupDayUnit{RelativeDir: dayPlazaDir(dayFixtureFolder, dayDate(day)), LocalDate: day, StreamID: 3, Files: 1, Bytes: 100}
	}
	// Both edges of stream 3's local window [09-16, 10-06): the guard days
	// are refused even with only outside-looking catalogued clips.
	clip(1, "2026-09-15", "000500", 100, dayAt("2026-09-15", "000500"), dayAt("2026-09-15", "000600"))
	clip(2, "2026-10-06", "120000", 100, dayAt("2026-10-06", "120000"), dayAt("2026-10-06", "120100"))
	for day := range map[string]string{"2026-09-15": "000500", "2026-10-06": "120000"} {
		if _, _, err := dayCheck(ctx, pool, unit(day)); err == nil || !strings.Contains(err.Error(), "adjacent") {
			t.Errorf("boundary day %s: %v", day, err)
		}
	}
	// Day 2026-09-14 passes the static rule; one catalogued clip running into
	// the window refuses the whole directory-day.
	clip(3, "2026-09-14", "103000", 100, dayAt("2026-09-14", "103000"), dayAt("2026-09-14", "103100"))
	if files, _, err := dayCheck(ctx, pool, unit("2026-09-14")); err != nil || files != 1 {
		t.Fatalf("outside day: %d files %v", files, err)
	}
	clip(4, "2026-09-14", "235000", 100, dayAt("2026-09-14", "235000"), dayAt("2026-09-16", "000100"))
	if _, _, err := dayCheck(ctx, pool, unit("2026-09-14")); err == nil || !strings.Contains(err.Error(), "intersects the pinned keep window") {
		t.Fatalf("clip reaching into the window did not refuse its day: %v", err)
	}
	// A clip named for eligible day 2026-09-13 but catalogued days later,
	// inside the window, is still checked and refuses its day.
	clip(5, "2026-09-13", "103000", 100, dayAt("2026-09-25", "103000"), dayAt("2026-09-25", "103100"))
	if _, _, err := dayCheck(ctx, pool, unit("2026-09-13")); err == nil || !strings.Contains(err.Error(), "intersects the pinned keep window") {
		t.Fatalf("clip whose name and time disagree escaped the window check: %v", err)
	}
}

// Another stream's catalogued clip in the directory refuses every unit there,
// whatever its date: its own window and Keep Everything are never assumed.
func TestNASCleanupDayRefusesAnotherStreamsClip(t *testing.T) {
	pool, exec, clip := dayFixture(t)
	ctx := context.Background()
	unit := nasCleanupDayUnit{RelativeDir: dayPlazaDir(dayFixtureFolder, dayDate("2026-09-12")), LocalDate: "2026-09-12", StreamID: 3, Files: 1, Bytes: 100}
	clip(1, "2026-09-12", "103000", 100, dayAt("2026-09-12", "103000"), dayAt("2026-09-12", "103100"))
	if files, _, err := dayCheck(ctx, pool, unit); err != nil || files != 1 {
		t.Fatalf("own-stream directory-day: %d files %v", files, err)
	}
	exec(`INSERT INTO streams(id,provider,external_id,name,slug,source_url,recording_state,local_timezone,capture_type,source_family,execution_class,capture_family,expected_fps)
 VALUES(78,'test','78','ke','ke','https://storage.example.test','off','Asia/Tokyo','hls','video_manifest','video_live','continuous_video',30);
INSERT INTO recordings(id,account_id,storage_destination_id,name,stream_url,cron_expr,cron_timezone,status,stream_id,paused_at)
 VALUES(31,47,1,'ke','https://storage.example.test','* * * * *','Asia/Tokyo','paused',78,now())`)
	// Same date and name shape as stream 3's own clip: only the stream differs.
	d := dayDate("2026-09-12")
	at := dayAt("2026-09-12", "113000")
	foreign := func(id int64, dir string) {
		t.Helper()
		exec(`INSERT INTO recording_clips(id,recording_id,storage_destination_id,endpoint,bucket,object_key,size_bytes,etag,sha256,
 fire_at,clip_start_at,clip_end_at,display_path,purged_at) VALUES($1,31,1,'https://storage.example.test','fixture',$2,100,'etag',repeat('a',64),$3,$3,$4,$5,now())`,
			id, fmt.Sprintf("obj-%d", id), at, at.Add(time.Minute), dir+"/"+dayPlazaName(d, "113000"))
	}
	// A LIKE wildcard must not reach a lookalike directory ('_' is literal).
	foreign(3, strings.Replace(unit.RelativeDir, "_", "x", 1))
	if files, _, err := dayCheck(ctx, pool, unit); err != nil || files != 1 {
		t.Fatalf("lookalike directory leaked into the unit: %d files %v", files, err)
	}
	foreign(2, unit.RelativeDir)
	if _, _, err := dayCheck(ctx, pool, unit); err == nil || !strings.Contains(err.Error(), "another stream") {
		t.Fatalf("another stream's clip did not refuse the directory-day: %v", err)
	}
	// The directory read is an index range scan on 0248's pattern index.
	tx, err := pool.Begin(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer tx.Rollback(ctx)
	if _, err = tx.Exec(ctx, `SET LOCAL enable_seqscan=off`); err != nil {
		t.Fatal(err)
	}
	rows, err := tx.Query(ctx, "EXPLAIN "+cleanupDayUnitSQL, unit.RelativeDir, cleanupDayDirPattern.Replace(unit.RelativeDir)+"/%")
	if err != nil {
		t.Fatal(err)
	}
	plan, err := pgx.CollectRows(rows, pgx.RowTo[string])
	if err != nil || !strings.Contains(strings.Join(plan, "\n"), "recording_clips_display_path_pattern") {
		t.Fatalf("directory read does not use the pattern index (%v):\n%s", err, strings.Join(plan, "\n"))
	}
}

func TestNASCleanupDayPermitsDirectoriesAndAccountsReceipts(t *testing.T) {
	pool, exec, insert := dayFixture(t)
	ctx := context.Background()
	clip := func(id int64, day, hhmmss string, size int64) {
		t.Helper()
		at := dayAt(day, hhmmss)
		insert(id, day, hhmmss, size, at, at.Add(time.Minute))
	}
	clip(1, "2026-09-12", "103000", 100)
	clip(2, "2026-09-12", "113000", 200)
	clip(3, "2026-09-15", "103000", 300) // boundary day
	clip(4, "2026-09-20", "103000", 400) // inside the window
	clip(5, "2026-10-10", "103000", 500)
	clip(dayIncidentClip, "2026-10-12", "103000", 600) // a live NAS cleanup incident hold
	unit := func(day string, files, bytes int64) nasCleanupDayUnit {
		return nasCleanupDayUnit{RelativeDir: dayPlazaDir(dayFixtureFolder, dayDate(day)), LocalDate: day, StreamID: 3, Files: files, Bytes: bytes}
	}
	// A non-Keep-Everything plaza day is a directory-mode unit: it names none,
	// and the permit covers the whole day's inventory.
	day12 := unit("2026-09-12", 2, 300)
	day10 := unit("2026-10-10", 1, 500)
	if files, size, err := dayCheck(ctx, pool, day12); err != nil || files != 2 || size != 300 {
		t.Fatalf("outside directory-day: %d files %d bytes %v", files, size, err)
	}
	for _, u := range []nasCleanupDayUnit{unit("2026-09-15", 1, 300), unit("2026-09-20", 1, 400)} {
		if _, _, err := dayCheck(ctx, pool, u); err == nil {
			t.Fatalf("%s qualified", u.LocalDate)
		}
	}
	if _, _, err := dayCheck(ctx, pool, unit("2026-10-12", 1, 600)); err == nil || !strings.Contains(err.Error(), "held") {
		t.Fatalf("incident-held clip did not refuse its directory: %v", err)
	}
	// A directory-mode permit covers the day, so a unit whose totals differ from
	// the day's inventory is refused: its groups are the catalogue's.
	if _, _, err := dayCheck(ctx, pool, unit("2026-09-12", 1, 100)); err != nil {
		t.Fatalf("a directory-mode unit's totals are the day's inventory, not a name subset: %v", err)
	}
	// Outside Keep Everything an incident or delivery hold protects a directory-day;
	// the R2 retirement and per-file plan holds below do not, and stay for the rest
	// of the test, through the preparer, runner, admission and permits.
	dayDeliveryHoldsKeep(t, ctx, exec, pool, 2, day12)
	dayOtherHolds(t, exec, 2, day12.RelativeDir)
	if files, size, err := dayCheck(ctx, pool, day12); err != nil || files != 2 || size != 300 {
		t.Fatalf("non-incident holds kept a non-KE directory-day: %d files %d bytes %v", files, size, err)
	}

	units := []nasCleanupDayUnit{day12, day10}
	// A directory-mode unit needs a fresh exact read-only stream-day inventory
	// (0272) of its own directory-day before enable or permit.
	daySeedInventories(t, ctx, pool, exec, day12, day10)
	// A complete GSS roster (0261, 0280) must be loaded or the preparer and day
	// lane fail closed; the loader is stoaramactl nas-gss-source-holds.
	dayGSSRoster(t, exec, 1)
	// The preparer's shipping query and unit rule select exactly these units.
	python := os.Getenv("STOARAMA_TEST_PYTHON")
	if python == "" {
		python = "python3"
	}
	script := `import json, sys
sys.path.insert(0, "../../scripts/nas-cleanup")
import prepare_keep28_plans as k
w = k.load_policy(k.POLICY_PATH)[3]
if sys.argv[1] == "sql":
    k.query = lambda sql, psql: print(sql, end="\0") or {"swap_halted": False}
    k.day_stream_rows(w, "psql")
else:
    results = json.load(sys.stdin)
    k.query = lambda sql, psql: results.pop(0)
    print(json.dumps(k.day_units(w, k.load_folders(), k.day_stream_rows(w, "psql"))[0]))`
	// day_stream_rows reads its facts in more than one statement (#736): each
	// runs here in order, and the preparer reads their results back in order.
	statements, err := osexec.Command(python, "-B", "-c", script, "sql").Output()
	if err != nil {
		t.Fatal(err)
	}
	var results []json.RawMessage
	for _, sql := range strings.Split(strings.TrimSuffix(string(statements), "\x00"), "\x00") {
		var result []byte
		if err := pool.QueryRow(ctx, sql).Scan(&result); err != nil {
			t.Fatal(err)
		}
		results = append(results, result)
	}
	facts, err := json.Marshal(results)
	if err != nil {
		t.Fatal(err)
	}
	prepare := osexec.Command(python, "-B", "-c", script, "units")
	prepare.Stdin = bytes.NewReader(facts)
	prepared, err := prepare.Output()
	if err != nil {
		t.Fatal(err)
	}
	var preparedUnits []nasCleanupDayUnit
	if err := json.Unmarshal(prepared, &preparedUnits); err != nil || fmt.Sprint(preparedUnits) != fmt.Sprint(units) {
		t.Fatalf("preparer units %s differ from %v (%v)", prepared, units, err)
	}
	// The runner's independent catalog query runs read-only on the real schema.
	runnerCatalog := func() string {
		t.Helper()
		plan, _ := json.Marshal(map[string]any{"units": []map[string]any{
			{"relative_dir": units[0].RelativeDir, "local_date": units[0].LocalDate, "stream_id": 3},
			// In the window the unit is a keep-20 swap: the catalog reads only its
			// named clips, and this fixture has no stitched copy covering it.
			{"relative_dir": unit("2026-09-20", 1, 1).RelativeDir, "local_date": "2026-09-20", "stream_id": 3,
				"names": []nasCleanupDayName{dayMedia(dayDate("2026-09-20"), "103000", 400)}},
			{"relative_dir": unit("2026-10-12", 1, 1).RelativeDir, "local_date": "2026-10-12", "stream_id": 3}}})
		sql, err := osexec.Command(python, "-B", "-c", `import json, sys
from pathlib import Path
sys.path.insert(0, "../../../ops/jelly/cleanup-runner")
import runner as r
job = r.Runner(Path("../../.."), Path("."))
job.windows = {3: (r.timestamp("2026-09-15T15:00:00+00:00"), r.timestamp("2026-10-05T15:00:00+00:00"))}
job.timezones = {3: "Asia/Tokyo"}
job.keep_everything = set()
job.queries = []
job.query = lambda sql, step=None: job.queries.append(sql) or []
job.day_gss_held = lambda clips: set()
job.day_catalog(json.loads(sys.argv[1]))
print("\x00".join(job.queries))`, string(plan)).Output()
		if err != nil {
			t.Fatal(err)
		}
		readTx, err := pool.BeginTx(ctx, pgx.TxOptions{AccessMode: pgx.ReadOnly})
		if err != nil {
			t.Fatal(err)
		}
		defer readTx.Rollback(ctx)
		// Both the catalog query and the GSS source query must parse and run.
		parts := strings.Split(string(sql), "\x00")
		var raw []byte
		if err := readTx.QueryRow(ctx, parts[0]).Scan(&raw); err != nil {
			t.Fatal(err)
		}
		var live []byte
		if err := readTx.QueryRow(ctx, parts[1]).Scan(&live); err != nil {
			t.Fatal(err)
		}
		if string(live) != "[]" {
			t.Fatalf("a fixture with no live or rollback GSS source reported %s", live)
		}
		return string(raw)
	}
	// The KE name-copy fields (unlive, mismatch, hashless) stay in the catalog,
	// unused by the non-Keep-Everything lane; the GSS source count, the KE cover
	// count and the ledger Best-14 flag follow them.
	got := runnerCatalog()
	for _, want := range []string{`"local_date" : "2026-09-12"`, `"local_date" : "2026-09-20"`,
		`"local_date" : "2026-10-12"`, `"unlive" : 0`, `"ke_covered" : 0`, `"best14" : false`, `"gss" : 0`} {
		if !strings.Contains(got, want) {
			t.Fatalf("runner catalog lacks %s: %s", want, got)
		}
	}
	if !strings.Contains(got, `"local_date" : "2026-09-20", "held" : 0, "overlap" : 1, "dir_held" : false, "named" : 1, "uncovered" : 1`) ||
		!strings.Contains(got, `"local_date" : "2026-10-12", "held" : 1`) {
		t.Fatalf("runner catalog: %s", got)
	}
	s := &Server{pool: pool, cfg: config.Config{NASCleanupDeletionEnabled: true, NASCleanupDayNonKEEnabled: true, R2Bucket: "fixture"}}
	sha := cleanupDayDigest(units)
	create := map[string]any{"label": "kday-s3-0001", "policy_sha256": cleanupPolicySHA, "plan_sha256": sha, "files": 3, "bytes": 800, "units": units}
	// A plan needs a completed roster import; a hold row or an empty table is
	// refused (TestNASCleanupDayRefusesWithoutGSSRoster covers both).
	dayGSSRoster(t, exec, 1)
	if w := dayCall(s.handleServiceNASCleanupDayCreate, "", map[string]any{"label": "kday-s3-bad", "policy_sha256": cleanupPolicySHA,
		"plan_sha256": cleanupDayDigest([]nasCleanupDayUnit{unit("2026-09-15", 1, 300)}), "files": 1, "bytes": 300,
		"units": []nasCleanupDayUnit{unit("2026-09-15", 1, 300)}}); w.Code != 409 {
		t.Fatalf("boundary plan admitted: %d %s", w.Code, w.Body)
	}
	w := dayCall(s.handleServiceNASCleanupDayCreate, "", create)
	if w.Code != 200 {
		t.Fatalf("admission: %d %s", w.Code, w.Body)
	}
	var admitted struct{ ID int64 }
	json.Unmarshal(w.Body.Bytes(), &admitted)
	planID := fmt.Sprint(admitted.ID)
	if w := dayCall(s.handleServiceNASCleanupDayCreate, "", map[string]any{"label": "kday-s3-0002", "policy_sha256": cleanupPolicySHA,
		"plan_sha256": cleanupDayDigest(units[:1]), "files": 2, "bytes": 300, "units": units[:1]}); w.Code != 409 {
		t.Fatalf("live directory-day planned twice: %d", w.Code)
	}
	exec(`UPDATE connections SET client_version=$1,client_boot_id='fixture-boot',last_seen_at=now() WHERE id=13`, nasDayInventoryClientVersion)
	permit := func(version string) (int, *nasCleanupDayPermit) {
		t.Helper()
		// The connection must present the exact release it declares.
		exec(`UPDATE connections SET client_version=$1,last_seen_at=now() WHERE id=13`, version)
		w := cleanupCall(t, s.handleAccountNASCleanupDayPermit, 47, 47, "", "", map[string]any{"client_version": version}, "fixture-boot "+version)
		var out struct {
			Unit *nasCleanupDayPermit `json:"unit"`
		}
		json.Unmarshal(w.Body.Bytes(), &out)
		return w.Code, out.Unit
	}
	enable := func() *httptest.ResponseRecorder {
		return dayCall(s.handleServiceNASCleanupDayControl, planID, map[string]any{"plan_sha256": sha, "mode": "enabled", "reason": "fixture", "approval_hours": 1})
	}
	// The day lane's own flag gates enable and permit; the per-file master is
	// irrelevant here and stays off.
	s.cfg.NASCleanupDayNonKEEnabled = false
	if w := enable(); w.Code != 409 || !strings.Contains(w.Body.String(), nasCleanupDayNonKEBlock) {
		t.Fatalf("flag-off non-KE enable: %d %s", w.Code, w.Body)
	}
	for _, version := range nasCleanupDayVersions {
		exec(`UPDATE connections SET client_version=$1 WHERE id=13`, version)
		if code, p := permit(version); code != 200 || p != nil {
			t.Fatalf("flag-off dry-run plan issued %s a permit: %d %+v", version, code, p)
		}
	}
	s.cfg.NASCleanupDayNonKEEnabled = true
	if w := enable(); w.Code != 200 {
		t.Fatalf("non-KE enable: %d %s", w.Code, w.Body)
	}
	// Releases outside the day lane never get a permit; a release without names
	// mode is refused too, because every day permit is an exact-name list.
	for _, older := range []string{nasFastCopyClientVersion, nasKeep20CleanupClientVersion, nasTunableDayClientVersion, nasTunableCopyClientVersion} {
		if code, p := permit(older); code != 409 || p != nil {
			t.Fatalf("%s received a day permit: %d", older, code)
		}
	}
	exec(`UPDATE connections SET client_version=$1,last_seen_at=now() WHERE id=13`, nasDayInventoryClientVersion)
	receipt := func(p *nasCleanupDayPermit, outcome nasCleanupDayOutcome, media, size, remaining int64) *httptest.ResponseRecorder {
		body := map[string]any{"client_version": nasDayInventoryClientVersion, "unit_id": p.UnitID, "attempt": p.Attempt,
			"permit_token": p.Token, "outcome": outcome, "media_files": media, "media_bytes": size, "sidecar_files": media,
			"sidecar_bytes": media * 10, "remaining_files": remaining, "refusal": ""}
		if outcome == nasCleanupDayRefused {
			body["refusal"] = "client guard"
		}
		return cleanupCall(t, s.handleAccountNASCleanupDayReceipt, 47, 47, "", "", body, "fixture-boot "+nasDayInventoryClientVersion)
	}
	// A real permit for the first unit: directory mode, partial, an identical
	// retry, then a contradictory receipt that unlinks nothing.
	code, first := permit(nasDayInventoryClientVersion)
	if code != 200 || first == nil || first.StreamID != 3 || first.RelativeDir != units[0].RelativeDir ||
		first.Files != 2 || first.Bytes != 300 || first.Timezone != "Asia/Tokyo" || first.Attempt != 1 || first.Mode != nasCleanupDayDir ||
		len(first.Entries) != 0 {
		t.Fatalf("non-KE permit: %d %+v", code, first)
	}
	if w := receipt(first, nasCleanupDayPartial, 1, 100, 1); w.Code != 200 {
		t.Fatalf("partial receipt: %d %s", w.Code, w.Body)
	}
	if w := receipt(first, nasCleanupDayPartial, 1, 100, 1); w.Code != 200 {
		t.Fatalf("identical receipt retry: %d", w.Code)
	}
	if w := receipt(first, nasCleanupDayDeleted, 2, 300, 0); w.Code != 409 {
		t.Fatalf("contradictory receipt accepted: %d", w.Code)
	}
	// The first mismatch stops the lane: a partial receipt permits no successor,
	// not even the same unit's resume, until the operator closes the plan.
	if code, p := permit(nasDayInventoryClientVersion); code != 409 || p != nil {
		t.Fatalf("permit after a partial receipt: %d %+v", code, p)
	}
	w = dayCall(s.handleServiceNASCleanupDayStatus, planID, nil)
	var status struct {
		Units []struct{ State string }
	}
	if json.Unmarshal(w.Body.Bytes(), &status) != nil {
		t.Fatal(w.Body.String())
	}
	var raw map[string]any
	json.Unmarshal(w.Body.Bytes(), &raw)
	if raw["deleted_media_files"] != float64(1) || raw["deleted_media_bytes"] != float64(100) ||
		len(status.Units) != 2 || status.Units[0].State != "pending" || status.Units[1].State != "pending" {
		t.Fatalf("receipt accounting: %s", w.Body)
	}
	// Pausing and re-enabling the plan does not lift the halt.
	if w := dayCall(s.handleServiceNASCleanupDayControl, planID, map[string]any{"plan_sha256": sha, "mode": "paused", "reason": "fixture"}); w.Code != 200 {
		t.Fatalf("pause: %d %s", w.Code, w.Body)
	}
	if code, p := permit(nasDayInventoryClientVersion); code != 409 || p != nil {
		t.Fatalf("permit after pausing a halted plan: %d %+v", code, p)
	}
	enable()
	if code, p := permit(nasDayInventoryClientVersion); code != 409 || p != nil {
		t.Fatalf("permit after re-enabling a halted plan: %d %+v", code, p)
	}
	// A client refusal (receipt state client_refused) halts the lane the same way.
	if _, err := pool.Exec(ctx, `UPDATE nas_cleanup_day_units SET state='client_refused' WHERE id=$1`, first.UnitID); err != nil {
		t.Fatal(err)
	}
	if code, p := permit(nasDayInventoryClientVersion); code != 409 || p != nil {
		t.Fatalf("permit after a client refusal: %d %+v", code, p)
	}
	if _, err := pool.Exec(ctx, `UPDATE nas_cleanup_day_units SET receipts='[]' WHERE id=$1`, first.UnitID); err == nil {
		t.Fatal("receipts are not append-only")
	}
	if w := dayCall(s.handleServiceNASCleanupDayClose, planID, map[string]any{"plan_sha256": sha, "reason": "fixture"}); w.Code != 409 {
		t.Fatal("enabled plan closed without a pause")
	}
	dayCall(s.handleServiceNASCleanupDayControl, planID, map[string]any{"plan_sha256": sha, "mode": "paused", "reason": "fixture done"})
	if w := dayCall(s.handleServiceNASCleanupDayClose, planID, map[string]any{"plan_sha256": sha, "reason": "fixture"}); w.Code != 200 {
		t.Fatalf("close: %d %s", w.Code, w.Body)
	}
}

// A flat directory holds every day of its recording. Only the clips named for
// the unit's date are held-checked, so another day's hold never refuses it,
// while every clip of the directory still gets the stream and name checks.
func TestNASCleanupDayFlatDirectoryHoldsOnlyItsNamedDay(t *testing.T) {
	pool, exec, _ := dayFixture(t)
	ctx := context.Background()
	dir := dayFixtureFolder + "/30/continuous"
	flat := func(id int64, day, hhmmss string) {
		t.Helper()
		at := dayAt(day, hhmmss)
		p := fmt.Sprintf("%s/%d.mp4", dir, at.Unix())
		exec(`INSERT INTO recording_clips(id,recording_id,storage_destination_id,endpoint,bucket,object_key,size_bytes,etag,sha256,
 fire_at,clip_start_at,clip_end_at,display_path,purged_at) VALUES($1,30,1,'https://storage.example.test','fixture',$2,100,'etag',repeat('a',64),$3,$3,$4,$5,now())`,
			id, fmt.Sprintf("obj-%d", id), at, at.Add(time.Minute), p)
		exec(`INSERT INTO nas_inventory_files(connection_id,clip_id,recording_id,relative_path,size_bytes,sha256,state,client_updated_at)
 VALUES(13,$1,30,$2,100,repeat('a',64),'present',now())`, id, p)
	}
	flat(1, "2026-09-12", "103000")
	flat(2, "2026-09-12", "235900")
	flat(dayIncidentClip, "2026-09-10", "103000")
	flatName := func(day, hhmmss string) nasCleanupDayName {
		at := dayAt(day, hhmmss)
		return nasCleanupDayName{Name: fmt.Sprintf("%d.mp4", at.Unix()), SizeBytes: 100}
	}
	unit := dayNamed(nasCleanupDayUnit{RelativeDir: dir, LocalDate: "2026-09-12", StreamID: 3},
		flatName("2026-09-12", "103000"), flatName("2026-09-12", "235900"))
	if files, size, err := dayCheck(ctx, pool, unit); err != nil || files != 2 || size != 200 {
		t.Fatalf("another day's hold refused the flat directory-day: %d files %d bytes %v", files, size, err)
	}
	if _, _, err := dayCheck(ctx, pool, dayNamed(nasCleanupDayUnit{RelativeDir: dir, LocalDate: "2026-09-10", StreamID: 3},
		flatName("2026-09-10", "103000"))); err == nil || !strings.Contains(err.Error(), "held") {
		t.Fatalf("held clip did not refuse its own day: %v", err)
	}
	// Only the named, inventoried files leave; an unnamed file of the same day
	// never does.
	if files, size, err := dayCheck(ctx, pool, dayNamed(nasCleanupDayUnit{RelativeDir: dir, LocalDate: "2026-09-12", StreamID: 3},
		flatName("2026-09-12", "103000"))); err != nil || files != 1 || size != 100 {
		t.Fatalf("a unit naming one file of two: %d files %d bytes %v", files, size, err)
	}
	dayDeliveryHoldsKeep(t, ctx, exec, pool, 2, unit)
	dayOtherHolds(t, exec, 2, dir)
	if files, size, err := dayCheck(ctx, pool, unit); err != nil || files != 2 || size != 200 {
		t.Fatalf("non-incident holds kept a non-KE flat directory-day: %d files %d bytes %v", files, size, err)
	}
	// An undated name anywhere in the directory still refuses every unit there.
	exec(fmt.Sprintf(`BEGIN; SET LOCAL session_replication_role=replica; UPDATE recording_clips SET display_path='%s/renamed.mp4' WHERE id=%d; COMMIT`, dir, dayIncidentClip))
	if _, _, err := dayCheck(ctx, pool, unit); err == nil || !strings.Contains(err.Error(), "does not name a local date") {
		t.Fatalf("undated name in the flat directory escaped: %v", err)
	}
}

// Close retires never-permitted units, so a retired plan's digest must not
// block admitting the same directory-days again; a live plan's still does.
func TestNASCleanupDayRetiredDigestIsAdmissibleAgain(t *testing.T) {
	pool, _, clip := dayFixture(t)
	clip(1, "2026-09-12", "103000", 100, dayAt("2026-09-12", "103000"), dayAt("2026-09-12", "103100"))
	units := []nasCleanupDayUnit{{RelativeDir: dayPlazaDir(dayFixtureFolder, dayDate("2026-09-12")), LocalDate: "2026-09-12", StreamID: 3, Files: 1, Bytes: 100}}
	sha := cleanupDayDigest(units)
	s := &Server{pool: pool, cfg: config.Config{NASCleanupDeletionEnabled: true}}
	dayGSSRoster(t, func(sql string, args ...any) {
		if _, err := pool.Exec(context.Background(), sql, args...); err != nil {
			t.Fatal(err)
		}
	}, 1)
	create := func(label string) *httptest.ResponseRecorder {
		return dayCall(s.handleServiceNASCleanupDayCreate, "", map[string]any{"label": label, "policy_sha256": cleanupPolicySHA,
			"plan_sha256": sha, "files": 1, "bytes": 100, "units": units})
	}
	w := create("kday-a")
	if w.Code != 200 {
		t.Fatalf("admission: %d %s", w.Code, w.Body)
	}
	var first struct{ ID int64 }
	json.Unmarshal(w.Body.Bytes(), &first)
	if w := create("kday-b"); w.Code != 409 {
		t.Fatalf("live digest admitted twice: %d %s", w.Code, w.Body)
	}
	if w := dayCall(s.handleServiceNASCleanupDayClose, fmt.Sprint(first.ID), map[string]any{"plan_sha256": sha, "reason": "fixture"}); w.Code != 200 {
		t.Fatalf("close: %d %s", w.Code, w.Body)
	}
	if w := create("kday-c"); w.Code != 200 {
		t.Fatalf("retired digest blocked re-admission: %d %s", w.Code, w.Body)
	}
	if w := create("kday-c"); w.Code != 409 {
		t.Fatalf("label admitted twice: %d %s", w.Code, w.Body)
	}
}

// dayIncidentClip is a raw clip on the permanent NAS cleanup incident roster (0202).
const dayIncidentClip = 296368

// dayDeliveryHoldsKeep checks that a delivery source hold, a GSS source hold on
// clip, and a delivery path hold in dir each keep a non-KE directory-day (0261,
// GSS delivery freeze), then removes them.
func dayDeliveryHoldsKeep(t *testing.T, ctx context.Context, exec func(string, ...any), q cleanupDayQuerier, clip int64, u nasCleanupDayUnit) {
	t.Helper()
	exec(fmt.Sprintf(`BEGIN; SET LOCAL session_replication_role=replica; INSERT INTO delivery_nas_source_holds(clip_id) VALUES(%d); COMMIT`, clip))
	if _, _, err := dayCheck(ctx, q, u); err == nil || !strings.Contains(err.Error(), "held") {
		t.Fatalf("delivery source hold did not keep a non-KE directory-day: %v", err)
	}
	exec(fmt.Sprintf(`BEGIN; SET LOCAL session_replication_role=replica; DELETE FROM delivery_nas_source_holds WHERE clip_id=%d;
INSERT INTO nas_cleanup_gss_source_holds(clip_id) VALUES(%[1]d); COMMIT`, clip))
	if _, _, err := dayCheck(ctx, q, u); err == nil || !strings.Contains(err.Error(), "held") {
		t.Fatalf("GSS source hold did not keep a non-KE directory-day: %v", err)
	}
	exec(fmt.Sprintf(`BEGIN; SET LOCAL session_replication_role=replica; DELETE FROM nas_cleanup_gss_source_holds WHERE clip_id=%[1]d;
INSERT INTO delivery_keep_holds(bucket,object_key,etag,size_bytes,kind,relative_path) VALUES('fixture','delivery/%[1]d','etag',1,'raw','%[2]s/delivered.mp4');
COMMIT`, clip, u.RelativeDir))
	if _, _, err := dayCheck(ctx, q, u); err == nil || !strings.Contains(err.Error(), "delivery path hold") {
		t.Fatalf("delivery path hold did not keep a non-KE directory-day: %v", err)
	}
	exec(fmt.Sprintf(`BEGIN; SET LOCAL session_replication_role=replica; DELETE FROM delivery_keep_holds WHERE object_key='delivery/%d'; COMMIT`, clip))
}

// dayOtherHolds puts the non-incident, non-delivery holds 0241 counted on clip:
// an R2 retirement reservation and a dry-run per-file cleanup plan's source hold.
func dayOtherHolds(t *testing.T, exec func(string, ...any), clip int64, dir string) {
	t.Helper()
	exec(fmt.Sprintf(`BEGIN; SET LOCAL session_replication_role=replica;
INSERT INTO r2_retirement_reservations(kind,source_id,bucket,object_key,size_bytes,sha256,manifest_sha256)
 SELECT 'raw',id,bucket,object_key,size_bytes,sha256,repeat('e',64) FROM recording_clips WHERE id=%[1]d;
INSERT INTO nas_cleanup_plans(id,account_id,connection_id,label,report_sha256,manifest,plan_sha256,mode)
 VALUES(%[1]d,47,13,'perfile-%[1]d',repeat('d',64),'[]',repeat('e',64),'dry_run');
INSERT INTO nas_cleanup_source_holds(plan_id,clip_id) VALUES(%[1]d,%[1]d);
COMMIT`, clip, dir))
}

// dayCheck totals cleanupDayCheck's media entries.
func dayCheck(ctx context.Context, q cleanupDayQuerier, u nasCleanupDayUnit) (int64, int64, error) {
	entries, _, err := cleanupDayCheck(ctx, q, u, nil, cleanupDayGSSProof{})
	files, bytes := cleanupDayMedia(entries)
	return files, bytes, err
}

// dayInventory records one completed read-only stream-day NAS inventory (0272)
// of the unit's directory-day, as the r2-copy-v8-inventory client reports it:
// every media file it listed in that directory, by name and size, completed at
// completedAt. It returns the unit id.
func dayInventory(t *testing.T, ctx context.Context, pool *pgxpool.Pool, exec func(string, ...any), u nasCleanupDayUnit, files map[string]int64, completedAt time.Time) int64 {
	t.Helper()
	// The 0272 scope row is the inventory unit's precondition; it is the
	// operator's separate approval, unrelated to what this test measures.
	exec(`INSERT INTO nas_restore_day_scope(recording_id,local_date,reason) VALUES(30,$1::date,'fixture day inventory')
 ON CONFLICT (recording_id,local_date) DO NOTHING`, u.LocalDate)
	var unitID int64
	label := cleanupSHA([]byte(u.RelativeDir))[:24]
	exec(`DELETE FROM nas_day_inventory_files WHERE unit_id IN (SELECT id FROM nas_day_inventory_units WHERE label=$1)`, label)
	exec(`DELETE FROM nas_day_inventory_units WHERE label=$1`, label)
	if err := pool.QueryRow(ctx, `INSERT INTO nas_day_inventory_units(connection_id,label,recording_id,local_date)
 VALUES(13,$2,30,$1::date) RETURNING id`, u.LocalDate, label).Scan(&unitID); err != nil {
		t.Fatal(err)
	}
	for name, size := range files {
		exec(`INSERT INTO nas_day_inventory_files(unit_id,relative_path,kind,size_bytes,mtime_ns,sha256)
 VALUES($1,$2,'raw',$3,1,repeat('a',64))`, unitID, u.RelativeDir+"/"+name, size)
	}
	exec(`UPDATE nas_day_inventory_units SET state='completed',completed_at=$2 WHERE id=$1`, unitID, completedAt)
	return unitID
}

// TestNASCleanupDayInventoryPicksTheScanThatCoveredTheDirectory: a stream may
// have several recordings, so the same directory-day can have several inventory
// scans; a directory-mode check reads the newest one that actually listed this
// directory, not merely the newest of that day.
func TestNASCleanupDayInventoryPicksTheScanThatCoveredTheDirectory(t *testing.T) {
	pool, exec, clip := dayFixture(t)
	ctx := context.Background()
	clip(1, "2026-09-12", "103000", 100, dayAt("2026-09-12", "103000"), dayAt("2026-09-12", "103100"))
	unit := nasCleanupDayUnit{RelativeDir: dayPlazaDir(dayFixtureFolder, dayDate("2026-09-12")), LocalDate: "2026-09-12",
		StreamID: 3, Files: 1, Bytes: 100}
	now := time.Now()
	dayInventory(t, ctx, pool, exec, unit, map[string]int64{dayPlazaName(dayDate("2026-09-12"), "103000"): 100}, now.Add(-2*time.Hour))
	// A newer completed scan of the same day that listed another directory only.
	exec(`INSERT INTO nas_restore_day_scope(recording_id,local_date,reason) VALUES(30,$1::date,'fixture') ON CONFLICT DO NOTHING`, unit.LocalDate)
	other := dayInventory(t, ctx, pool, exec, nasCleanupDayUnit{RelativeDir: dayFixtureFolder + "-other", LocalDate: unit.LocalDate, StreamID: 3},
		map[string]int64{"x.mp4": 7}, now.Add(-time.Minute))
	exec(`UPDATE nas_day_inventory_units SET state='completed' WHERE id=$1`, other)
	inv, err := cleanupDayInventory(ctx, pool, unit)
	if err != nil || inv == nil || len(inv.Media) != 1 || inv.Media[dayPlazaName(dayDate("2026-09-12"), "103000")] != 100 {
		t.Fatalf("inventory read: %+v %v", inv, err)
	}
	// Another stream's scan of the same day never covers this unit.
	inv, err = cleanupDayInventory(ctx, pool, nasCleanupDayUnit{RelativeDir: unit.RelativeDir, LocalDate: unit.LocalDate, StreamID: 78})
	if err != nil || inv != nil {
		t.Fatalf("another stream's inventory covered this unit: %+v %v", inv, err)
	}
}

// dayInventoryDrop removes a directory-day's inventory units.
func dayInventoryDrop(exec func(string, ...any), u nasCleanupDayUnit) {
	exec(`DELETE FROM nas_day_inventory_files WHERE unit_id IN (SELECT id FROM nas_day_inventory_units WHERE local_date=$1::date)`, u.LocalDate)
	exec(`DELETE FROM nas_day_inventory_units WHERE local_date=$1::date`, u.LocalDate)
}

// daySeedInventories records a fresh completed stream-day inventory for every
// directory-mode unit, from the present NAS inventory the fixture catalogued in
// that directory-day: exactly as the read-only inventory client reports it.
func daySeedInventories(t *testing.T, ctx context.Context, pool *pgxpool.Pool, exec func(string, ...any), units ...nasCleanupDayUnit) {
	t.Helper()
	for _, u := range units {
		// The fixture's stream 3 is non-Keep-Everything, and only a plaza
		// directory is directory mode; the mode decides whether a fresh exact
		// inventory is the permit's authority.
		w, _, _, werr := cleanupDayStatic(context.Background(), pool, u)
		if werr != nil || cleanupDayModeOf(w, u) != nasCleanupDayDir {
			continue
		}
		rows, err := pool.Query(ctx, `SELECT relative_path,size_bytes FROM nas_inventory_files
 WHERE connection_id=13 AND state='present' AND left(relative_path,length($1)+1)=$1||'/'
  AND strpos(substr(relative_path,length($1)+2),'/')=0`, u.RelativeDir)
		if err != nil {
			t.Fatal(err)
		}
		files := map[string]int64{}
		for rows.Next() {
			var p string
			var size int64
			if err := rows.Scan(&p, &size); err != nil {
				rows.Close()
				t.Fatal(err)
			}
			files[p[strings.LastIndex(p, "/")+1:]] = size
		}
		rows.Close()
		if err := rows.Err(); err != nil {
			t.Fatal(err)
		}
		if len(files) == 0 {
			t.Fatalf("no present NAS inventory in %s to seed", u.RelativeDir)
		}
		dayInventory(t, ctx, pool, exec, u, files, time.Now().Add(-time.Hour))
	}
}

// A directory-mode permit covers every dated media file and sidecar of a plaza
// day directory, so the server may enable or permit one only against a fresh
// exact read-only stream-day inventory (0272) of that same directory-day. A
// stale, missing or mismatched inventory refuses the unit, and a permitted DIR
// unit's pilot charge is the inventory's bytes.
func TestNASCleanupDayDirectoryModeNeedsFreshExactInventory(t *testing.T) {
	pool, exec, clip := dayFixture(t)
	ctx := context.Background()
	clip(1, "2026-09-12", "103000", 100, dayAt("2026-09-12", "103000"), dayAt("2026-09-12", "103100"))
	clip(2, "2026-09-12", "113000", 200, dayAt("2026-09-12", "113000"), dayAt("2026-09-12", "113100"))
	unit := nasCleanupDayUnit{RelativeDir: dayPlazaDir(dayFixtureFolder, dayDate("2026-09-12")), LocalDate: "2026-09-12",
		StreamID: 3, Files: 2, Bytes: 300}
	exact := map[string]int64{dayPlazaName(dayDate("2026-09-12"), "103000"): 100, dayPlazaName(dayDate("2026-09-12"), "113000"): 200}
	now := time.Now()
	// No inventory at all: the directory-day may not leave the NAS.
	if _, _, err := dayCheck(ctx, pool, unit); err != nil {
		t.Fatalf("catalogued NAS day: %v", err)
	}
	if inv, err := cleanupDayInventory(ctx, pool, unit); err != nil || inv != nil {
		t.Fatalf("a missing inventory read as %+v (%v)", inv, err)
	}
	if err := cleanupDayInventoryExact(nil, nil, 2, 300, now); err == nil || !strings.Contains(err.Error(), nasCleanupDayInventoryBlock) {
		t.Fatalf("missing inventory admitted: %v", err)
	}
	// A stale inventory (completed more than 24 h ago) refuses.
	id := dayInventory(t, ctx, pool, exec, unit, exact, now.Add(-25*time.Hour))
	inv, err := cleanupDayInventory(ctx, pool, unit)
	if err != nil || inv == nil {
		t.Fatalf("fresh inventory read: %+v %v", inv, err)
	}
	entries, _, err := cleanupDayCheck(ctx, pool, unit, nil, cleanupDayGSSProof{})
	if err != nil {
		t.Fatal(err)
	}
	if err := cleanupDayInventoryExact(inv, entries, unit.Files, unit.Bytes, now); err == nil || !strings.Contains(err.Error(), "more than") {
		t.Fatalf("stale inventory admitted: %v", err)
	}
	// A fresh, exactly matching inventory admits, and its bytes are the unit's.
	exec(`UPDATE nas_day_inventory_units SET completed_at=$2 WHERE id=$1`, id, now.Add(-time.Hour))
	if inv, err = cleanupDayInventory(ctx, pool, unit); err != nil || inv == nil {
		t.Fatalf("refreshed inventory read: %+v %v", inv, err)
	}
	if err := cleanupDayInventoryExact(inv, entries, unit.Files, unit.Bytes, now); err != nil {
		t.Fatalf("fresh exact inventory refused: %v", err)
	}
	// One byte or one file off is a mismatch, in either direction.
	exec(`UPDATE nas_day_inventory_files SET size_bytes=101 WHERE unit_id=$1 AND relative_path LIKE '%103000.mp4'`, id)
	if inv, _ = cleanupDayInventory(ctx, pool, unit); cleanupDayInventoryExact(inv, entries, unit.Files, unit.Bytes, now) == nil {
		t.Fatal("a byte mismatch admitted the directory-day")
	}
	exec(`UPDATE nas_day_inventory_files SET size_bytes=100 WHERE unit_id=$1`, id)
	exec(`DELETE FROM nas_day_inventory_files WHERE unit_id=$1 AND relative_path LIKE '%113000.mp4'`, id)
	if inv, _ = cleanupDayInventory(ctx, pool, unit); cleanupDayInventoryExact(inv, entries, unit.Files, unit.Bytes, now) == nil {
		t.Fatal("a missing inventoried file admitted the directory-day")
	}
	// An extra inventoried media the permit would not unlink refuses too: the
	// permit's coverage must be the inventory's coverage.
	exec(`UPDATE nas_day_inventory_units SET state='completed' WHERE id=$1`, id)
	dayInventoryDrop(exec, unit)
	withExtra := map[string]int64{}
	for name, size := range exact {
		withExtra[name] = size
	}
	withExtra[dayPlazaName(dayDate("2026-09-12"), "123000")] = 50
	dayInventory(t, ctx, pool, exec, unit, withExtra, now.Add(-time.Hour))
	if inv, _ = cleanupDayInventory(ctx, pool, unit); cleanupDayInventoryExact(inv, entries, unit.Files, unit.Bytes, now) == nil {
		t.Fatal("an extra inventoried media admitted the directory-day")
	}

	// At enable: without a matching inventory the unit is refused, never deleted.
	dayInventoryDrop(exec, unit)
	dayGSSRoster(t, exec, 1)
	sha := cleanupDayDigest([]nasCleanupDayUnit{unit})
	s := &Server{pool: pool, cfg: config.Config{NASCleanupDayNonKEEnabled: true}}
	create := map[string]any{"label": "kday-inv", "policy_sha256": cleanupPolicySHA, "plan_sha256": sha,
		"files": 2, "bytes": 300, "units": []nasCleanupDayUnit{unit}}
	if w := dayCall(s.handleServiceNASCleanupDayCreate, "", create); w.Code != 200 {
		t.Fatalf("admission: %d %s", w.Code, w.Body)
	}
	var planID int64
	if err := pool.QueryRow(ctx, `SELECT id FROM nas_cleanup_day_plans WHERE label='kday-inv'`).Scan(&planID); err != nil {
		t.Fatal(err)
	}
	enable := func() *httptest.ResponseRecorder {
		return dayCall(s.handleServiceNASCleanupDayControl, fmt.Sprint(planID), map[string]any{"plan_sha256": sha,
			"mode": "enabled", "reason": "fixture", "approval_hours": 1})
	}
	// Admission is a dry run; enable re-checks and refuses a unit with no fresh
	// exact inventory, so nothing is ever armed to delete an uninventoried day.
	if w := enable(); w.Code != 409 || !strings.Contains(w.Body.String(), "no pending unit still qualifies") {
		t.Fatalf("enable without an inventory: %d %s", w.Code, w.Body)
	}
	// A refused enable commits nothing, so the plan and its units are unchanged.
	var mode string
	if err := pool.QueryRow(ctx, `SELECT mode FROM nas_cleanup_day_plans WHERE id=$1`, planID).Scan(&mode); err != nil || mode != "dry_run" {
		t.Fatalf("a refused enable changed the plan mode to %q (%v)", mode, err)
	}
	// A stale inventory refuses at enable too.
	dayInventoryDrop(exec, unit)
	dayInventory(t, ctx, pool, exec, unit, exact, now.Add(-25*time.Hour))
	if w := enable(); w.Code != 409 {
		t.Fatalf("enable with a stale inventory: %d %s", w.Code, w.Body)
	}
	exec(`UPDATE nas_cleanup_day_units SET state='pending',refusal='' WHERE plan_id=$1`, planID)
	// A count/byte mismatch refuses at enable.
	dayInventoryDrop(exec, unit)
	dayInventory(t, ctx, pool, exec, unit, map[string]int64{dayPlazaName(dayDate("2026-09-12"), "103000"): 100}, now.Add(-time.Hour))
	if w := enable(); w.Code != 409 {
		t.Fatalf("enable with a mismatched inventory: %d %s", w.Code, w.Body)
	}
	exec(`UPDATE nas_cleanup_day_units SET state='pending',refusal='' WHERE plan_id=$1`, planID)
	// A fresh exact inventory enables the plan.
	dayInventoryDrop(exec, unit)
	dayInventory(t, ctx, pool, exec, unit, exact, now.Add(-time.Hour))
	if w := enable(); w.Code != 200 {
		t.Fatalf("enable with a fresh exact inventory: %d %s", w.Code, w.Body)
	}

	// At permit: an already-enabled plan's unit is still refused when the
	// inventory has gone stale, is missing, or does not match. A unit that is
	// refused is terminal, so each case gets its own directory-day and plan.
	days := []string{"2026-09-12", "2026-09-13", "2026-09-14", "2026-10-10"}
	for i, day := range days[1:] {
		at := dayAt(day, "103000")
		clip(int64(10+i), day, "103000", 300, at, at.Add(time.Minute))
	}
	exec(`UPDATE connections SET client_version=$1,client_boot_id='fixture-boot',last_seen_at=now() WHERE id=13`, nasDayInventoryClientVersion)
	permit := func() (int, *nasCleanupDayPermit, string) {
		t.Helper()
		w := cleanupCall(t, s.handleAccountNASCleanupDayPermit, 47, 47, "", "", map[string]any{"client_version": nasDayInventoryClientVersion}, "fixture-boot "+nasDayInventoryClientVersion)
		var out struct {
			Unit *nasCleanupDayPermit `json:"unit"`
		}
		json.Unmarshal(w.Body.Bytes(), &out)
		return w.Code, out.Unit, w.Body.String()
	}
	// dayPlan inserts one already-enabled plan for a directory-day directly, so
	// each permit case is measured alone; enable itself is covered above.
	dayPlan := func(label, day string) int64 {
		t.Helper()
		// One plan at a time: an earlier case's enabled plan is paused first.
		exec(`UPDATE nas_cleanup_day_plans SET mode='paused' WHERE mode='enabled'`)
		u := nasCleanupDayUnit{RelativeDir: dayPlazaDir(dayFixtureFolder, dayDate(day)), LocalDate: day, StreamID: 3, Files: 1, Bytes: 300}
		var pid int64
		if err := pool.QueryRow(ctx, `INSERT INTO nas_cleanup_day_plans(account_id,connection_id,label,policy_sha256,plan_sha256,units,files,bytes,mode,approval_reason,approved_until,gss_index_sha256)
 SELECT 47,13,$1,$2,$3,1,1,300,'enabled','fixture',now()+interval '1 hour',generations_sha256 FROM nas_cleanup_gss_roster_loads ORDER BY id DESC LIMIT 1
 RETURNING id`, label, cleanupPolicySHA, cleanupSHA([]byte(label+"\n"+u.RelativeDir))).Scan(&pid); err != nil {
			t.Fatal(err)
		}
		exec(`INSERT INTO nas_cleanup_day_units(plan_id,ordinal,stream_id,relative_dir,local_date,files,bytes) VALUES($1,1,3,$2,$3,1,300)`,
			pid, u.RelativeDir, day)
		return pid
	}
	name300 := func(day string) string { return dayPlazaName(dayDate(day), "103000") }
	// day 2026-09-13: a stale inventory never permits.
	dayPlan("kday-inv-stale", days[1])
	exec(`UPDATE nas_day_inventory_units SET completed_at=now()-interval '25 hours' WHERE local_date=$1::date`, days[1])
	if code, p, body := permit(); code != 200 || p != nil {
		t.Fatalf("a stale inventory issued a permit: %d %+v %s", code, p, body)
	}
	var state string
	if err := pool.QueryRow(ctx, `SELECT u.state FROM nas_cleanup_day_units u JOIN nas_cleanup_day_plans p ON p.id=u.plan_id
 WHERE p.label='kday-inv-stale'`).Scan(&state); err != nil || state != "refused" {
		t.Fatalf("stale-inventory permit refusal state %q (%v)", state, err)
	}
	// day 2026-09-14: a missing inventory never permits.
	dayPlan("kday-inv-missing", days[2])
	if code, p, body := permit(); code != 200 || p != nil {
		t.Fatalf("a missing inventory issued a permit: %d %+v %s", code, p, body)
	}
	// day 2026-10-10: a count/byte mismatch never permits.
	dayPlan("kday-inv-mismatch", days[3])
	dayInventory(t, ctx, pool, exec, nasCleanupDayUnit{RelativeDir: dayPlazaDir(dayFixtureFolder, dayDate(days[3])), LocalDate: days[3]}, map[string]int64{name300(days[3]): 301}, now.Add(-time.Hour))
	if code, p, body := permit(); code != 200 || p != nil {
		t.Fatalf("a byte mismatch issued a permit: %d %+v %s", code, p, body)
	}
	// A fresh exact inventory permits, and the pilot is charged exactly the
	// inventory's bytes.
	dayPlan("kday-inv-exact", days[3])
	dayInventoryDrop(exec, unit)
	dayInventory(t, ctx, pool, exec, nasCleanupDayUnit{RelativeDir: dayPlazaDir(dayFixtureFolder, dayDate(days[3])), LocalDate: days[3]},
		map[string]int64{name300(days[3]): 300}, now.Add(-time.Hour))
	code, p, body := permit()
	if code != 200 || p == nil || p.Bytes != 300 || p.Mode != nasCleanupDayDir || len(p.Entries) != 0 {
		t.Fatalf("a fresh exact inventory permit: %d %+v %s", code, p, body)
	}
	var spentUnits, spentBytes int64
	if err := pool.QueryRow(ctx, `SELECT spent_units,spent_bytes FROM nas_cleanup_day_pilot_bounds WHERE singleton`).Scan(&spentUnits, &spentBytes); err != nil {
		t.Fatal(err)
	}
	if spentUnits != 1 || spentBytes != 300 {
		t.Fatalf("pilot charge for a DIR unit: %d units, %d bytes", spentUnits, spentBytes)
	}
	if err := pool.QueryRow(ctx, `SELECT bytes FROM nas_cleanup_day_pilot_charges WHERE unit_id=$1`, p.UnitID).Scan(&spentBytes); err != nil || spentBytes != 300 {
		t.Fatalf("charged bytes %d (%v), want the inventory's 300", spentBytes, err)
	}
}

// Historical day permit layouts remain recognizable for verification and
// receipt reconciliation; neither layout receives new authority.
func TestNASCleanupDayPermitModes(t *testing.T) {
	pool, exec, insert := dayFixture(t)
	ctx := context.Background()
	flatDir := dayFixtureFolder + "/30/continuous"
	flat := func(id int64, day, hhmmss string) string {
		t.Helper()
		at := dayAt(day, hhmmss)
		name := fmt.Sprintf("%d.mp4", at.Unix())
		exec(`INSERT INTO recording_clips(id,recording_id,storage_destination_id,endpoint,bucket,object_key,size_bytes,etag,sha256,
 fire_at,clip_start_at,clip_end_at,display_path,purged_at) VALUES($1,30,1,'https://storage.example.test','fixture',$2,100,'etag',repeat('a',64),$3,$3,$4,$5,now())`,
			id, fmt.Sprintf("obj-%d", id), at, at.Add(time.Minute), flatDir+"/"+name)
		exec(`INSERT INTO nas_inventory_files(connection_id,clip_id,recording_id,relative_path,size_bytes,sha256,state,client_updated_at)
 VALUES(13,$1,30,$2,$3,repeat('a',64),'present',now())`, id, flatDir+"/"+name, 100+id)
		return name
	}
	a := flat(1, "2026-09-12", "103000")
	b := flat(2, "2026-09-12", "113000")
	flat(3, "2026-09-11", "103000") // another day in the same directory
	exec(`UPDATE nas_inventory_files SET file_ctime_ns=1,file_inode=1,file_device=1,sidecar_relative_path=relative_path||'.stoarama.json',
 sidecar_size_bytes=50,sidecar_sha256=repeat('b',64) WHERE clip_id=1`)
	at := dayAt("2026-10-10", "103000")
	insert(4, "2026-10-10", "103000", 500, at, at.Add(time.Minute))
	units := []nasCleanupDayUnit{
		dayNamed(nasCleanupDayUnit{RelativeDir: flatDir, LocalDate: "2026-09-12", StreamID: 3},
			nasCleanupDayName{Name: a, SizeBytes: 101}, nasCleanupDayName{Name: b, SizeBytes: 102}),
		// The plaza day is directory mode: the permit covers the day, no names.
		{RelativeDir: dayPlazaDir(dayFixtureFolder, dayDate("2026-10-10")), LocalDate: "2026-10-10", StreamID: 3, Files: 1, Bytes: 500},
	}
	s := &Server{pool: pool, cfg: config.Config{NASCleanupDeletionEnabled: true, NASCleanupDayNonKEEnabled: true}}
	// The plaza day is directory mode: it needs a fresh exact inventory.
	daySeedInventories(t, ctx, pool, exec, units[1])
	dayGSSRoster(t, exec, 1)
	sha := cleanupDayDigest(units)
	if w := dayCall(s.handleServiceNASCleanupDayCreate, "", map[string]any{"label": "kday-modes", "policy_sha256": cleanupPolicySHA,
		"plan_sha256": sha, "files": 3, "bytes": 703, "units": units}); w.Code != 200 {
		t.Fatalf("admission: %d %s", w.Code, w.Body)
	}
	var planID int64
	if err := pool.QueryRow(ctx, `SELECT id FROM nas_cleanup_day_plans WHERE label='kday-modes'`).Scan(&planID); err != nil {
		t.Fatal(err)
	}
	exec(`UPDATE connections SET client_version=$1,client_boot_id='fixture-boot',last_seen_at=now() WHERE id=13`, nasDayInventoryClientVersion)
	enable := func() *httptest.ResponseRecorder {
		return dayCall(s.handleServiceNASCleanupDayControl, fmt.Sprint(planID), map[string]any{"plan_sha256": sha, "mode": "enabled", "reason": "fixture", "approval_hours": 1})
	}
	if w := enable(); w.Code != 200 {
		t.Fatalf("non-KE enable: %d %s", w.Code, w.Body)
	}
	// A flat directory is names mode: the entries are exactly the inventoried
	// files, each beside its inventoried sidecar. The plaza day is dir mode.
	entries, _, err := cleanupDayCheck(ctx, pool, units[0], nil, cleanupDayGSSProof{})
	want := []nasCleanupDayEntry{{Name: a, SizeBytes: 101}, {Name: a + ".stoarama.json", SizeBytes: 50, Sidecar: true}, {Name: b, SizeBytes: 102}}
	w0, _, _, w0err := cleanupDayStatic(ctx, pool, units[0])
	if err != nil || w0err != nil || cleanupDayModeOf(w0, units[0]) != nasCleanupDayNames || fmt.Sprint(entries) != fmt.Sprint(want) {
		t.Fatalf("names check: %v %v %v", entries, err, w0err)
	}
	w1, _, _, w1err := cleanupDayStatic(ctx, pool, units[1])
	if w1err != nil || cleanupDayModeOf(w1, units[1]) != nasCleanupDayDir {
		t.Fatalf("a non-KE plaza unit must be permitted in dir mode: %v", w1err)
	}
	plaza, _, err := cleanupDayCheck(ctx, pool, units[1], nil, cleanupDayGSSProof{})
	if pf, pb := cleanupDayMedia(plaza); err != nil || pf != 1 || pb != 500 || len(plaza) != 1 {
		t.Fatalf("dir check: %v %v", plaza, err)
	}
	permit := func() (int, *nasCleanupDayPermit) {
		t.Helper()
		w := cleanupCall(t, s.handleAccountNASCleanupDayPermit, 47, 47, "", "", map[string]any{"client_version": nasDayInventoryClientVersion}, "fixture-boot "+nasDayInventoryClientVersion)
		var out struct {
			Unit *nasCleanupDayPermit `json:"unit"`
		}
		json.Unmarshal(w.Body.Bytes(), &out)
		return w.Code, out.Unit
	}
	code, first := permit()
	if code != 200 || first == nil || first.Mode != nasCleanupDayNames || fmt.Sprint(first.Entries) != fmt.Sprint(want) {
		t.Fatalf("flat names permit: %d %+v", code, first)
	}
	// The plaza day is issued in dir mode with no entries.
	code, second := permit()
	if code != 200 || second == nil || second.Mode != nasCleanupDayDir || len(second.Entries) != 0 || second.Bytes != 500 {
		t.Fatalf("plaza dir permit: %d %+v", code, second)
	}
}

func TestNASCleanupDayDeletedMediaCountsEachUnitOnce(t *testing.T) {
	receipt := func(attempt int, outcome nasCleanupDayOutcome, files, bytes int64) nasCleanupDayReceipt {
		return nasCleanupDayReceipt{Attempt: attempt, Outcome: outcome, MediaFiles: files, MediaBytes: bytes}
	}
	plaza := nasCleanupDayUnit{RelativeDir: dayPlazaDir(dayFixtureFolder, dayDate("2026-09-12"))}
	ke := nasCleanupDayUnit{RelativeDir: dayPlazaDir(dayFixtureKE, dayDate("2026-10-10")), StreamID: 78}
	flat := nasCleanupDayUnit{RelativeDir: "recordings/898/continuous"}
	named := nasCleanupDayUnit{RelativeDir: plaza.RelativeDir, Names: []nasCleanupDayName{{Name: "a.mp4", SizeBytes: 1}}}
	files, bytes := cleanupDayDeletedMedia([]nasCleanupDayStatusUnit{
		// Plan 78 unit 898: a names receipt counts every absent name, so the
		// partial 429 is inside the final 441.
		{flat, []nasCleanupDayReceipt{receipt(1, nasCleanupDayPartial, 429, 4290), receipt(2, nasCleanupDayDeleted, 441, 4410)}},
		{ke, []nasCleanupDayReceipt{receipt(1, nasCleanupDayPartial, 1, 10), receipt(2, nasCleanupDayDeleted, 2, 20)}},
		// A refusal after a partial (e.g. the permit expires too soon) unlinks
		// nothing; the partial's deletions still count.
		{flat, []nasCleanupDayReceipt{receipt(1, nasCleanupDayPartial, 7, 70), receipt(2, nasCleanupDayRefused, 0, 0)}},
		{flat, []nasCleanupDayReceipt{receipt(1, nasCleanupDayRefused, 0, 0)}},
		// A names permit counts only its last non-refused receipt: the partial
		// 100 is inside the final 200.
		{ke, []nasCleanupDayReceipt{receipt(1, nasCleanupDayPartial, 1, 100), receipt(2, nasCleanupDayDeleted, 2, 200)}},
		{flat, nil},
		// A historical dir receipt keeps its original aggregation: each attempt
		// counted only what it unlinked, so the unit's receipts add up.
		{plaza, []nasCleanupDayReceipt{receipt(1, nasCleanupDayPartial, 3, 300), receipt(2, nasCleanupDayDeleted, 2, 200)}},
	})
	if files != 441+2+7+2+3+2 || bytes != 4410+20+70+200+300+200 {
		t.Fatalf("deleted media %d files %d bytes", files, bytes)
	}
	// A plaza unit with names is not a layout the server issues any more; it is
	// still read as dir mode (non-KE plaza) and its receipts add up, so the
	// historical record is never double-counted down.
	if files, _ := cleanupDayDeletedMedia([]nasCleanupDayStatusUnit{{named, []nasCleanupDayReceipt{receipt(1, nasCleanupDayPartial, 5, 50),
		receipt(2, nasCleanupDayDeleted, 6, 60)}}}); files != 11 {
		t.Fatalf("a dir receipt's partials must add up: %d files", files)
	}
}

// The permit path refuses a unit whose bytes would push the plan past the
// admitted total it recorded at enable, counting every other unit's permitted
// or deleted bytes and every receipt.
func TestNASCleanupDayRefusesBeyondAdmittedBytes(t *testing.T) {
	pool, exec, insert := dayFixture(t)
	ctx := context.Background()
	clip := func(id int64, day, hhmmss string, size int64) {
		t.Helper()
		at := dayAt(day, hhmmss)
		insert(id, day, hhmmss, size, at, at.Add(time.Minute))
	}
	clip(1, "2026-09-12", "103000", 100)
	clip(2, "2026-09-12", "113000", 200)
	clip(3, "2026-10-10", "103000", 500)
	units := []nasCleanupDayUnit{
		{RelativeDir: dayPlazaDir(dayFixtureFolder, dayDate("2026-09-12")), LocalDate: "2026-09-12", StreamID: 3, Files: 2, Bytes: 300},
		{RelativeDir: dayPlazaDir(dayFixtureFolder, dayDate("2026-10-10")), LocalDate: "2026-10-10", StreamID: 3, Files: 1, Bytes: 500},
	}
	daySeedInventories(t, ctx, pool, exec, units...)
	dayGSSRoster(t, exec, 1)
	sha := cleanupDayDigest(units)
	s := &Server{pool: pool, cfg: config.Config{NASCleanupDayNonKEEnabled: true}}
	if w := dayCall(s.handleServiceNASCleanupDayCreate, "", map[string]any{"label": "kday-budget", "policy_sha256": cleanupPolicySHA,
		"plan_sha256": sha, "files": 3, "bytes": 800, "units": units}); w.Code != 200 {
		t.Fatalf("admission: %d %s", w.Code, w.Body)
	}
	var planID int64
	if err := pool.QueryRow(ctx, `SELECT id FROM nas_cleanup_day_plans WHERE label='kday-budget'`).Scan(&planID); err != nil {
		t.Fatal(err)
	}
	if w := dayCall(s.handleServiceNASCleanupDayControl, fmt.Sprint(planID), map[string]any{"plan_sha256": sha, "mode": "enabled",
		"reason": "fixture", "approval_hours": 1}); w.Code != 200 {
		t.Fatalf("enable: %d %s", w.Code, w.Body)
	}
	var admitted *int64
	if err := pool.QueryRow(ctx, `SELECT admitted_bytes FROM nas_cleanup_day_plans WHERE id=$1`, planID).Scan(&admitted); err != nil || admitted == nil || *admitted != 800 {
		t.Fatalf("admitted bytes %v %v", admitted, err)
	}
	exec(`UPDATE connections SET client_version=$1,client_boot_id='fixture-boot',last_seen_at=now() WHERE id=13`, nasDayInventoryClientVersion)
	permit := func() (int, *nasCleanupDayPermit) {
		t.Helper()
		w := cleanupCall(t, s.handleAccountNASCleanupDayPermit, 47, 47, "", "", map[string]any{"client_version": nasDayInventoryClientVersion}, "fixture-boot "+nasDayInventoryClientVersion)
		var out struct {
			Unit *nasCleanupDayPermit `json:"unit"`
		}
		json.Unmarshal(w.Body.Bytes(), &out)
		return w.Code, out.Unit
	}
	code, first := permit()
	if code != 200 || first == nil || first.Bytes != 300 {
		t.Fatalf("first permit: %d %+v", code, first)
	}
	// A full receipt on the first unit leaves 800-300 for the second (500): fine.
	body := map[string]any{"client_version": nasDayInventoryClientVersion, "unit_id": first.UnitID, "attempt": first.Attempt,
		"permit_token": first.Token, "outcome": nasCleanupDayDeleted, "media_files": 2, "media_bytes": 300, "sidecar_files": 0,
		"sidecar_bytes": 0, "remaining_files": 0, "refusal": ""}
	if w := cleanupCall(t, s.handleAccountNASCleanupDayReceipt, 47, 47, "", "", body, "fixture-boot "+nasDayInventoryClientVersion); w.Code != 200 {
		t.Fatal(w.Body.String())
	}
	// A plan whose admitted total is smaller than its units' sum refuses the
	// unit that would cross it: 300 deleted + 500 > 700.
	exec(`UPDATE nas_cleanup_day_plans SET admitted_bytes=700 WHERE id=$1`, planID)
	if code, p := permit(); code != 409 || p != nil {
		t.Fatalf("permit beyond the admitted total: %d %+v", code, p)
	}
	// A plan that recorded no total falls back to its own admitted bytes.
	exec(`UPDATE nas_cleanup_day_plans SET admitted_bytes=NULL WHERE id=$1`, planID)
	if code, p := permit(); code != 200 || p == nil || p.Bytes != 500 {
		t.Fatalf("permit with the fallback total: %d %+v", code, p)
	}
}

// The day pilot budget is global and transactional (0280): a durable row holds
// the cumulative unit and byte bound and the spent totals; every permit locks it
// FOR UPDATE and charges a unit at its full bytes once, so retired, partial or
// expired units are never refunded; and a raise is an explicit operator action
// with a recorded actor and reason that may only go up.
func TestNASCleanupDayPilotBudget(t *testing.T) {
	pool, exec, clip := dayFixture(t)
	ctx := context.Background()
	// Six days outside the window: the default bound is five units.
	days := []string{"2026-09-12", "2026-09-13", "2026-09-14", "2026-10-07", "2026-10-08", "2026-10-10"}
	for i, day := range days {
		clip(int64(i+1), day, "103000", 100, dayAt(day, "103000"), dayAt(day, "103100"))
	}
	var units []nasCleanupDayUnit
	for _, day := range days {
		units = append(units, nasCleanupDayUnit{RelativeDir: dayPlazaDir(dayFixtureFolder, dayDate(day)), LocalDate: day, StreamID: 3, Files: 1, Bytes: 100})
	}
	daySeedInventories(t, ctx, pool, exec, units...)
	dayGSSRoster(t, exec, 1)
	sha := cleanupDayDigest(units)
	s := &Server{pool: pool, cfg: config.Config{NASCleanupDayNonKEEnabled: true}}
	if w := dayCall(s.handleServiceNASCleanupDayCreate, "", map[string]any{"label": "kday-pilot", "policy_sha256": cleanupPolicySHA,
		"plan_sha256": sha, "files": 6, "bytes": 600, "units": units}); w.Code != 200 {
		t.Fatalf("admission: %d %s", w.Code, w.Body)
	}
	var planID int64
	if err := pool.QueryRow(ctx, `SELECT id FROM nas_cleanup_day_plans WHERE label='kday-pilot'`).Scan(&planID); err != nil {
		t.Fatal(err)
	}
	// The durable row starts at the small trial bound (5 units, 10 GB).
	var b struct{ Units, Bytes, SpentUnits, SpentBytes int64 }
	readBound := func() {
		t.Helper()
		if err := pool.QueryRow(ctx, `SELECT max_units,max_bytes,spent_units,spent_bytes FROM nas_cleanup_day_pilot_bounds WHERE singleton`).
			Scan(&b.Units, &b.Bytes, &b.SpentUnits, &b.SpentBytes); err != nil {
			t.Fatal(err)
		}
	}
	readBound()
	if b.Units != 5 || b.Bytes != 10000000000 || b.SpentUnits != 0 || b.SpentBytes != 0 {
		t.Fatalf("default bound: %+v", b)
	}
	// The read-only balance the runner and the preparer size their selections
	// from is this same row, reported by the plan status and by its own endpoint.
	balance := func() (int64, int64) {
		t.Helper()
		var units, bytes int64
		w := dayCall(s.handleServiceNASCleanupDayPilot, "", nil)
		var body struct {
			RemainingUnits int64 `json:"remaining_units"`
			RemainingBytes int64 `json:"remaining_bytes"`
		}
		if w.Code != 200 || json.Unmarshal(w.Body.Bytes(), &body) != nil {
			t.Fatalf("pilot balance: %d %s", w.Code, w.Body)
		}
		units, bytes = body.RemainingUnits, body.RemainingBytes
		sw := dayCall(s.handleServiceNASCleanupDayStatus, fmt.Sprint(planID), nil)
		var raw map[string]any
		if sw.Code != 200 || json.Unmarshal(sw.Body.Bytes(), &raw) != nil {
			t.Fatalf("plan status: %d %s", sw.Code, sw.Body)
		}
		return units + int64(raw["pilot_remaining_units"].(float64)), bytes + int64(raw["pilot_remaining_bytes"].(float64))
	}
	if u, by := balance(); u != 10 || by != 2*10000000000 {
		t.Fatalf("initial balance (endpoint + status): %d units, %d bytes", u, by)
	}
	// A plan whose admitted bytes exceed the whole bound refuses enable: it
	// could not pay for even its first unit.
	exec(`UPDATE nas_inventory_files SET size_bytes=10000000001 WHERE clip_id=1`)
	var hugeID int64
	hugePlan := []nasCleanupDayUnit{{RelativeDir: units[3].RelativeDir, LocalDate: "2026-10-09", StreamID: 3, Files: 1, Bytes: 10000000001}}
	hugeSHA := cleanupDayDigest(hugePlan)
	if err := pool.QueryRow(ctx, `INSERT INTO nas_cleanup_day_plans(account_id,connection_id,label,policy_sha256,plan_sha256,units,files,bytes,gss_index_sha256)
 SELECT 47,13,'kday-huge',$1,$2,1,1,10000000001,generations_sha256 FROM nas_cleanup_gss_roster_loads ORDER BY id DESC LIMIT 1
 RETURNING id`, cleanupPolicySHA, hugeSHA).Scan(&hugeID); err != nil {
		t.Fatal(err)
	}
	exec(`INSERT INTO nas_cleanup_day_units(plan_id,ordinal,stream_id,relative_dir,local_date,files,bytes) VALUES($1,1,3,$2,'2026-10-09',1,10000000001)`,
		hugeID, hugePlan[0].RelativeDir)
	if w := dayCall(s.handleServiceNASCleanupDayControl, fmt.Sprint(hugeID), map[string]any{"plan_sha256": hugeSHA, "mode": "enabled",
		"reason": "fixture", "approval_hours": 1}); w.Code != 409 || !strings.Contains(w.Body.String(), nasCleanupDayPilotBlock) {
		t.Fatalf("enable beyond the pilot bound: %d %s", w.Code, w.Body)
	}
	exec(`UPDATE nas_inventory_files SET size_bytes=100 WHERE clip_id=1`)
	if w := dayCall(s.handleServiceNASCleanupDayControl, fmt.Sprint(planID), map[string]any{"plan_sha256": sha, "mode": "enabled",
		"reason": "fixture", "approval_hours": 1}); w.Code != 200 {
		t.Fatalf("enable: %d %s", w.Code, w.Body)
	}
	exec(`UPDATE connections SET client_version=$1,client_boot_id='fixture-boot',last_seen_at=now() WHERE id=13`, nasDayInventoryClientVersion)
	permit := func() (int, *nasCleanupDayPermit, string) {
		t.Helper()
		w := cleanupCall(t, s.handleAccountNASCleanupDayPermit, 47, 47, "", "", map[string]any{"client_version": nasDayInventoryClientVersion}, "fixture-boot "+nasDayInventoryClientVersion)
		var out struct {
			Unit *nasCleanupDayPermit `json:"unit"`
		}
		json.Unmarshal(w.Body.Bytes(), &out)
		return w.Code, out.Unit, w.Body.String()
	}
	// Five units fit the default bound; each is charged at its full bytes once.
	var first *nasCleanupDayPermit
	for i := 1; i <= 5; i++ {
		code, u, body := permit()
		if code != 200 || u == nil {
			t.Fatalf("permit %d: %d %s", i, code, body)
		}
		if i == 1 {
			first = u
		}
		readBound()
		if b.SpentUnits != int64(i) || b.SpentBytes != int64(100*i) {
			t.Fatalf("after permit %d: %+v", i, b)
		}
	}
	// The sixth unit would cross the unit bound: refused, and nothing charged.
	if code, u, body := permit(); code != 409 || u != nil || !strings.Contains(body, nasCleanupDayPilotBlock) {
		t.Fatalf("permit beyond the pilot bound: %d %+v %s", code, u, body)
	}
	readBound()
	if b.SpentUnits != 5 || b.SpentBytes != 500 {
		t.Fatalf("a refused permit charged the bound: %+v", b)
	}
	// An expired, partial or retired unit is never refunded: spent totals only
	// grow, and a charge row is append-only.
	exec(`UPDATE nas_cleanup_day_units SET state='permitted',permit_expires_at=now()-interval '5 minutes' WHERE id=$1`, first.UnitID)
	readBound()
	if b.SpentUnits != 5 || b.SpentBytes != 500 {
		t.Fatalf("an expired unit was refunded: %+v", b)
	}
	if _, err := pool.Exec(ctx, `DELETE FROM nas_cleanup_day_pilot_charges WHERE unit_id=$1`, first.UnitID); err == nil {
		t.Fatal("a pilot charge was deleted")
	}
	if _, err := pool.Exec(ctx, `UPDATE nas_cleanup_day_pilot_bounds SET spent_units=spent_units-1 WHERE singleton`); err == nil {
		t.Fatal("a spent total was lowered")
	}
	// A raise needs a recorded actor and reason: a direct write alone is refused,
	// and no bound is ever lowered.
	if _, err := pool.Exec(ctx, `UPDATE nas_cleanup_day_pilot_bounds SET max_units=9 WHERE singleton`); err == nil ||
		!strings.Contains(err.Error(), "recorded actor and reason") {
		t.Fatalf("an unrecorded raise: %v", err)
	}
	if _, err := pool.Exec(ctx, `UPDATE nas_cleanup_day_pilot_bounds SET max_units=2 WHERE singleton`); err == nil ||
		!strings.Contains(err.Error(), "may only be raised") {
		t.Fatalf("the bound was lowered: %v", err)
	}
	// The recorded raise (the operator subcommand's object; the stoaramactl
	// suite runs it end to end) lets the last unit through.
	exec(`INSERT INTO nas_cleanup_day_pilot_bound_changes(max_units,max_bytes,actor,reason) VALUES(6,10000000000,'fixture','one more unit')`)
	exec(`UPDATE nas_cleanup_day_pilot_bounds SET max_units=6 WHERE singleton`)
	// The expired unit is resumed first, at no new charge: a unit is charged at
	// its first permit only.
	code, resumed, body := permit()
	if code != 200 || resumed == nil || resumed.UnitID != first.UnitID || resumed.Attempt != 2 {
		t.Fatalf("resume after the raise: %d %s", code, body)
	}
	readBound()
	if b.SpentUnits != 5 || b.SpentBytes != 500 {
		t.Fatalf("a resumed unit was charged again: %+v", b)
	}
	if w := cleanupCall(t, s.handleAccountNASCleanupDayReceipt, 47, 47, "", "", map[string]any{"client_version": nasDayInventoryClientVersion,
		"unit_id": resumed.UnitID, "attempt": resumed.Attempt, "permit_token": resumed.Token, "outcome": nasCleanupDayDeleted,
		"media_files": 1, "media_bytes": 100, "sidecar_files": 0, "sidecar_bytes": 0, "remaining_files": 0, "refusal": ""},
		"fixture-boot "+nasDayInventoryClientVersion); w.Code != 200 {
		t.Fatal(w.Body.String())
	}
	if code, u, body := permit(); code != 200 || u == nil {
		t.Fatalf("permit after the raise: %d %s", code, body)
	}
	readBound()
	if b.SpentUnits != 6 || b.SpentBytes != 600 {
		t.Fatalf("after the raise: %+v", b)
	}
}

// The day lane never touches Keep Everything, whatever release asks, and only
// the day lane's own flag admits a non-Keep-Everything unit. The per-file
// cleanup master stays hard-off (#682) and never gates a day permit.
func TestNASCleanupDayFlagGatesOnlyNonKeepEverything(t *testing.T) {
	pool, exec, clip := dayFixture(t)
	ctx := context.Background()
	clip(1, "2026-09-12", "103000", 100, dayAt("2026-09-12", "103000"), dayAt("2026-09-12", "103100"))
	units := []nasCleanupDayUnit{{RelativeDir: dayPlazaDir(dayFixtureFolder, dayDate("2026-09-12")), LocalDate: "2026-09-12",
		StreamID: 3, Files: 1, Bytes: 100}}
	sha := cleanupDayDigest(units)
	daySeedInventories(t, ctx, pool, exec, units...)
	// Per-file master ON, day lane OFF, complete GSS roster: enable refuses.
	dayGSSRoster(t, exec, 1)
	s := &Server{pool: pool, cfg: config.Config{NASCleanupDeletionEnabled: true}}
	if w := dayCall(s.handleServiceNASCleanupDayCreate, "", map[string]any{"label": "kday-flag", "policy_sha256": cleanupPolicySHA,
		"plan_sha256": sha, "files": 1, "bytes": 100, "units": units}); w.Code != 200 {
		t.Fatalf("admission: %d %s", w.Code, w.Body)
	}
	var id int64
	if err := pool.QueryRow(ctx, `SELECT id FROM nas_cleanup_day_plans WHERE label='kday-flag'`).Scan(&id); err != nil {
		t.Fatal(err)
	}
	enable := func() *httptest.ResponseRecorder {
		return dayCall(s.handleServiceNASCleanupDayControl, fmt.Sprint(id), map[string]any{"plan_sha256": sha, "mode": "enabled",
			"reason": "fixture", "approval_hours": 1})
	}
	if w := enable(); w.Code != 409 || !strings.Contains(w.Body.String(), nasCleanupDayNonKEBlock) {
		t.Fatalf("day lane off enable: %d %s", w.Code, w.Body)
	}
	// The flag turns a non-KE plan on even though the per-file master is off.
	s.cfg.NASCleanupDayNonKEEnabled = true
	if w := enable(); w.Code != 200 {
		t.Fatalf("day lane on enable: %d %s", w.Code, w.Body)
	}
	// Permit with the per-file master still off, in names mode only.
	exec(`UPDATE connections SET client_version=$1,client_boot_id='fixture-boot',last_seen_at=now() WHERE id=13`, nasDayInventoryClientVersion)
	permit := func(version string) (int, *nasCleanupDayPermit) {
		t.Helper()
		exec(`UPDATE connections SET client_version=$1,last_seen_at=now() WHERE id=13`, version)
		w := cleanupCall(t, s.handleAccountNASCleanupDayPermit, 47, 47, "", "", map[string]any{"client_version": version}, "fixture-boot "+version)
		var out struct {
			Unit *nasCleanupDayPermit `json:"unit"`
		}
		json.Unmarshal(w.Body.Bytes(), &out)
		return w.Code, out.Unit
	}
	code, u := permit(nasDayInventoryClientVersion)
	if code != 200 || u == nil || u.StreamID != 3 || u.Mode != nasCleanupDayDir || len(u.Entries) != 0 || u.Bytes != 100 {
		t.Fatalf("day permit: %d %+v", code, u)
	}
	// A names-incapable release gets no permit at all, whatever the layout.
	if code, u := permit(nasTunableCopyClientVersion); code != 409 || u != nil {
		t.Fatalf("a names-incapable release received a permit: %d %+v", code, u)
	}
	// Turning the day lane off refuses an already-enabled plan's next unit.
	exec(`UPDATE nas_cleanup_day_units SET permit_expires_at=now()-interval '1 minute' WHERE plan_id=$1`, id)
	exec(`UPDATE connections SET client_version=$1 WHERE id=13`, nasDayInventoryClientVersion)
	s.cfg.NASCleanupDayNonKEEnabled = false
	w := cleanupCall(t, s.handleAccountNASCleanupDayPermit, 47, 47, "", "", map[string]any{"client_version": nasDayInventoryClientVersion}, "fixture-boot "+nasDayInventoryClientVersion)
	if w.Code != 200 || !strings.Contains(w.Body.String(), "day cleanup off") {
		t.Fatalf("day lane off permit: %d %s", w.Code, w.Body)
	}
}

// dayGSSIndex records one reviewed generations index (0280) over gens, every
// generation expected to hold `rows` distinct source clips with its own registry
// object, and returns its digest. The live pointer is the migration's seed.
func dayGSSIndex(exec func(string, ...any), digest string, gens []string, rows int64) {
	exec(`INSERT INTO nas_cleanup_gss_generation_indexes(generations_sha256,generations,objects,expected)
 SELECT $1,array_agg(g ORDER BY g),
  jsonb_object_agg(g,jsonb_build_object('object_key','datasets/global-street-scores-delivery/47/public/generations/'||g||'.json',
   'size_bytes',1,'sha256',repeat('a',64))),
  jsonb_object_agg(g,$2::bigint)
 FROM unnest($3::text[]) g`, digest, rows, gens)
}

// dayGSSLoad records the completion row of one import of that index.
func dayGSSLoad(exec func(string, ...any), digest string, gens []string, rows int64, live string) {
	exec(`INSERT INTO nas_cleanup_gss_roster_loads(roster_sha256,generations_sha256,live_generation,counts,rows_expected,rows_loaded,clips,added)
 SELECT $1,$2,$3,jsonb_object_agg(g,$4::bigint),cardinality($5::text[])*$4,cardinality($5::text[])*$4,cardinality($5::text[]),0
 FROM unnest($5::text[]) g`, cleanupSHA([]byte(digest)), digest, live, rows, gens)
}

// A GSS roster is complete only when the loader records it (0280): an empty
// table, one hold row, or a load that misses a generation must never enable
// deletion. Generations only grow and a recorded registry never changes; the
// live public generation must be in the index; a later, wider load may cover an
// earlier plan's pinned index, a different one may not.
func TestNASCleanupDayRefusesWithoutGSSRoster(t *testing.T) {
	pool, exec, clip := dayFixture(t)
	ctx := context.Background()
	clip(1, "2026-09-12", "103000", 100, dayAt("2026-09-12", "103000"), dayAt("2026-09-12", "103100"))
	units := []nasCleanupDayUnit{{RelativeDir: dayPlazaDir(dayFixtureFolder, dayDate("2026-09-12")), LocalDate: "2026-09-12",
		StreamID: 3, Files: 1, Bytes: 100}}
	sha := cleanupDayDigest(units)
	daySeedInventories(t, ctx, pool, exec, units...)
	s := &Server{pool: pool, cfg: config.Config{NASCleanupDayNonKEEnabled: true}}
	// Without a completion record, admission itself is refused.
	if w := dayCall(s.handleServiceNASCleanupDayCreate, "", map[string]any{"label": "kday-gss", "policy_sha256": cleanupPolicySHA,
		"plan_sha256": sha, "files": 1, "bytes": 100, "units": units}); w.Code != 409 || !strings.Contains(w.Body.String(), nasCleanupDayGSSHoldsBlock) {
		t.Fatalf("plan admitted without a complete roster: %d %s", w.Code, w.Body)
	}
	// A single hold row is not completeness.
	exec(`INSERT INTO nas_cleanup_gss_source_holds(clip_id) VALUES(999999)`)
	if w := dayCall(s.handleServiceNASCleanupDayCreate, "", map[string]any{"label": "kday-gss", "policy_sha256": cleanupPolicySHA,
		"plan_sha256": sha, "files": 1, "bytes": 100, "units": units}); w.Code != 409 || !strings.Contains(w.Body.String(), nasCleanupDayGSSHoldsBlock) {
		t.Fatalf("one hold row admitted a plan: %d %s", w.Code, w.Body)
	}
	// A loader transaction refuses a roster whose per-generation counts differ
	// from its generations index, and never records a partial one.
	a, b := strings.Repeat("a", 64), strings.Repeat("b", 64)
	dayGSSIndex(exec, a, []string{dayGSSLive, "gen-2"}, 1)
	if _, err := pool.Exec(ctx, `INSERT INTO nas_cleanup_gss_roster_loads(roster_sha256,generations_sha256,live_generation,counts,rows_expected,rows_loaded,clips,added)
 VALUES(repeat('c',64),$1,$2,jsonb_build_object($2::text,1,'gen-2',2),2,2,1,1)`, a, dayGSSLive); err == nil ||
		!strings.Contains(err.Error(), "does not match its generations index") {
		t.Fatalf("an incomplete load was recorded: %v", err)
	}
	// An index that omits the live public generation (gss_public_generation_pin)
	// cannot complete a load.
	if _, err := pool.Exec(ctx, `INSERT INTO nas_cleanup_gss_roster_loads(roster_sha256,generations_sha256,live_generation,counts,rows_expected,rows_loaded,clips,added)
 VALUES(repeat('c',64),$1,'ffffffffffffffffffffffffffffffff',jsonb_build_object($2::text,1,'gen-2',1),2,2,1,1)`, a, dayGSSLive); err == nil ||
		!strings.Contains(err.Error(), "omits the live generation") {
		t.Fatalf("a load omitting the live generation was recorded: %v", err)
	}
	dayGSSLoad(exec, a, []string{dayGSSLive, "gen-2"}, 1, dayGSSLive)
	// Completeness records are append-only.
	if _, err := pool.Exec(ctx, `UPDATE nas_cleanup_gss_roster_loads SET rows_loaded=1`); err == nil {
		t.Fatal("a completion record was rewritten")
	}
	if w := dayCall(s.handleServiceNASCleanupDayCreate, "", map[string]any{"label": "kday-gss", "policy_sha256": cleanupPolicySHA,
		"plan_sha256": sha, "files": 1, "bytes": 100, "units": units}); w.Code != 200 {
		t.Fatalf("admission after a complete load: %d %s", w.Code, w.Body)
	}
	var id int64
	var pinned string
	if err := pool.QueryRow(ctx, `SELECT id,gss_index_sha256 FROM nas_cleanup_day_plans WHERE label='kday-gss'`).Scan(&id, &pinned); err != nil {
		t.Fatal(err)
	}
	if pinned != a {
		t.Fatalf("plan pinned %q", pinned)
	}
	// A later load that drops a generation the completed load recorded is refused
	// at the database, so generations only grow.
	dayGSSIndex(exec, b, []string{dayGSSLive}, 1)
	if _, err := pool.Exec(ctx, `INSERT INTO nas_cleanup_gss_roster_loads(roster_sha256,generations_sha256,live_generation,counts,rows_expected,rows_loaded,clips,added)
 VALUES(repeat('d',64),$1,$2,jsonb_build_object($2::text,1),1,1,1,0)`, b, dayGSSLive); err == nil ||
		!strings.Contains(err.Error(), "drops a generation") {
		t.Fatalf("a narrower load was recorded: %v", err)
	}
	// A later load that rewrites a recorded generation's registry is refused too.
	c := strings.Repeat("c", 64)
	exec(`INSERT INTO nas_cleanup_gss_generation_indexes(generations_sha256,generations,objects,expected)
 SELECT $1,array_agg(g ORDER BY g),
  jsonb_object_agg(g,jsonb_build_object('object_key','datasets/global-street-scores-delivery/47/public/generations/'||g||'.json',
   'size_bytes',2,'sha256',repeat('a',64))),
  jsonb_object_agg(g,1::bigint)
 FROM unnest(ARRAY[$2::text,'gen-2']) g`, c, dayGSSLive)
	if _, err := pool.Exec(ctx, `INSERT INTO nas_cleanup_gss_roster_loads(roster_sha256,generations_sha256,live_generation,counts,rows_expected,rows_loaded,clips,added)
 VALUES(repeat('e',64),$1,$2,jsonb_build_object($2::text,1,'gen-2',1),2,2,2,0)`, c, dayGSSLive); err == nil ||
		!strings.Contains(err.Error(), "changes a recorded generation registry") {
		t.Fatalf("a rewritten registry was recorded: %v", err)
	}
	// A wider load that keeps every recorded generation and its registry covers
	// the plan's pinned index and enables it.
	d := strings.Repeat("d", 64)
	dayGSSIndex(exec, d, []string{dayGSSLive, "gen-2", "gen-3"}, 1)
	dayGSSLoad(exec, d, []string{dayGSSLive, "gen-2", "gen-3"}, 1, dayGSSLive)
	if w := dayCall(s.handleServiceNASCleanupDayControl, fmt.Sprint(id), map[string]any{"plan_sha256": sha, "mode": "enabled",
		"reason": "fixture", "approval_hours": 1}); w.Code != 200 {
		t.Fatalf("a wider later load did not cover the pinned index: %d %s", w.Code, w.Body)
	}
	exec(`UPDATE nas_cleanup_day_plans SET mode='paused',approval_reason='' WHERE id=$1`, id)
	// A plan pinned to an index the latest load does not cover is refused
	// enable and permit: the load no longer proves this generation was imported.
	e := strings.Repeat("e", 64)
	dayGSSIndex(exec, e, []string{dayGSSLive, "gen-9"}, 1)
	var uncoveredID int64
	if err := pool.QueryRow(ctx, `INSERT INTO nas_cleanup_day_plans(account_id,connection_id,label,policy_sha256,plan_sha256,units,files,bytes,gss_index_sha256)
 VALUES(47,13,'kday-gss-uncovered',$1,$2,1,1,100,$3) RETURNING id`, cleanupPolicySHA, cleanupDayDigest([]nasCleanupDayUnit{
		{RelativeDir: units[0].RelativeDir, LocalDate: "2026-09-13", StreamID: 3, Files: 1, Bytes: 100}}), e).Scan(&uncoveredID); err != nil {
		t.Fatal(err)
	}
	exec(`INSERT INTO nas_cleanup_day_units(plan_id,ordinal,stream_id,relative_dir,local_date,files,bytes) VALUES($1,1,3,$2,'2026-09-13',1,100)`,
		uncoveredID, units[0].RelativeDir)
	uncoveredSHA := cleanupDayDigest([]nasCleanupDayUnit{{RelativeDir: units[0].RelativeDir, LocalDate: "2026-09-13", StreamID: 3, Files: 1, Bytes: 100}})
	if w := dayCall(s.handleServiceNASCleanupDayControl, fmt.Sprint(uncoveredID), map[string]any{"plan_sha256": uncoveredSHA, "mode": "enabled",
		"reason": "fixture", "approval_hours": 1}); w.Code != 409 || !strings.Contains(w.Body.String(), nasCleanupDayGSSIndexBlock) {
		t.Fatalf("an uncovered pinned index enabled a plan: %d %s", w.Code, w.Body)
	}
	// A pre-0280 plan that pinned no index can never be enabled.
	legacyUnit := nasCleanupDayUnit{RelativeDir: units[0].RelativeDir, LocalDate: "2026-09-14", StreamID: 3, Files: 1, Bytes: 100}
	legacySHA := cleanupDayDigest([]nasCleanupDayUnit{legacyUnit})
	var legacyID int64
	if err := pool.QueryRow(ctx, `INSERT INTO nas_cleanup_day_plans(account_id,connection_id,label,policy_sha256,plan_sha256,units,files,bytes)
 VALUES(47,13,'kday-legacy',$1,$2,1,1,100) RETURNING id`, cleanupPolicySHA, legacySHA).Scan(&legacyID); err != nil {
		t.Fatal(err)
	}
	exec(`INSERT INTO nas_cleanup_day_units(plan_id,ordinal,stream_id,relative_dir,local_date,files,bytes) VALUES($1,1,3,$2,'2026-09-14',1,100)`,
		legacyID, units[0].RelativeDir)
	if w := dayCall(s.handleServiceNASCleanupDayControl, fmt.Sprint(legacyID), map[string]any{"plan_sha256": legacySHA, "mode": "enabled",
		"reason": "fixture", "approval_hours": 1}); w.Code != 409 || !strings.Contains(w.Body.String(), nasCleanupDayGSSHoldsBlock) {
		t.Fatalf("unpinned plan enabled: %d %s", w.Code, w.Body)
	}
	// A live pointer outside the completed index refuses enable and permit: the
	// index must name the generation the public delivery serves.
	// The pin can only move to a generation with a completed ledger (0290), so
	// that generation gets one; the roster's index still does not name it, which
	// is the refusal under test.
	dayGSSPublish(t, exec, "ffffffffffffffffffffffffffffffff")
	exec(`UPDATE nas_cleanup_day_plans SET mode='dry_run' WHERE id=$1`, id)
	if w := dayCall(s.handleServiceNASCleanupDayControl, fmt.Sprint(id), map[string]any{"plan_sha256": sha, "mode": "enabled",
		"reason": "fixture", "approval_hours": 1}); w.Code != 409 || !strings.Contains(w.Body.String(), nasCleanupDayGSSIndexBlock) {
		t.Fatalf("a live generation outside the index enabled a plan: %d %s", w.Code, w.Body)
	}
	dayGSSPublish(t, exec, dayGSSLive)
	exec(`UPDATE nas_cleanup_day_plans SET mode='enabled',approval_reason='legacy',approved_until=now()+interval '1 hour' WHERE id=$1`, id)
	dayGSSPublish(t, exec, "ffffffffffffffffffffffffffffffff")
	exec(`UPDATE connections SET client_version=$1,client_boot_id='fixture-boot',last_seen_at=now() WHERE id=13`, nasDayInventoryClientVersion)
	w := cleanupCall(t, s.handleAccountNASCleanupDayPermit, 47, 47, "", "", map[string]any{"client_version": nasDayInventoryClientVersion}, "fixture-boot "+nasDayInventoryClientVersion)
	if w.Code != 409 || !strings.Contains(w.Body.String(), nasCleanupDayGSSIndexBlock) {
		t.Fatalf("a live generation outside the index permitted a unit: %d %s", w.Code, w.Body)
	}
	dayGSSPublish(t, exec, dayGSSLive)
	exec(`UPDATE nas_cleanup_day_plans SET mode='paused',approval_reason='' WHERE id=$1`, id)
	// A GSS-held source refuses the unit that contains it.
	exec(`INSERT INTO nas_cleanup_gss_source_holds(clip_id) VALUES(1)`)
	if w := dayCall(s.handleServiceNASCleanupDayCreate, "", map[string]any{"label": "kday-gss-held", "policy_sha256": cleanupPolicySHA,
		"plan_sha256": sha, "files": 1, "bytes": 100, "units": units}); w.Code != 409 || !strings.Contains(w.Body.String(), "held") {
		t.Fatalf("GSS-held unit admitted: %d %s", w.Code, w.Body)
	}
	exec(`DELETE FROM nas_cleanup_gss_source_holds WHERE clip_id=1`)
}

func TestNASCleanupDayWindowMismatchDoesNotSpend(t *testing.T) {
	pool, exec, clip := dayFixtureHistorical(t)
	ctx := context.Background()
	const day = "2026-08-17"
	clip(1, day, "103000", 100, dayAt(day, "103000"), dayAt(day, "103100"))
	unit := nasCleanupDayUnit{RelativeDir: dayPlazaDir(dayFixtureFolder, dayDate(day)), LocalDate: day, StreamID: 3, Files: 1, Bytes: 100}
	daySeedInventories(t, ctx, pool, exec, unit)
	dayGSSRoster(t, exec, 1)
	exec(`INSERT INTO nas_cleanup_best14_loads(days_sha256,days,streams,generation)
 SELECT repeat('1',64),14,1,generation FROM gss_public_generation_pin`)
	exec(`INSERT INTO nas_cleanup_best14_days(load_id,stream_id,recording_id,local_date)
 SELECT (SELECT max(id) FROM nas_cleanup_best14_loads),3,30,date '2026-09-20'+n FROM generate_series(0,13) n`)
	window, found, err := cleanupDayAuthorityWindow(ctx, pool, 3)
	pinned, pinnedOK := cleanupEmbeddedWindow(3, window.Timezone)
	if err != nil || !found || !pinnedOK || (window.start.Equal(pinned.start) && window.end.Equal(pinned.end)) {
		t.Fatalf("fixture needs a live window different from its frozen pin: %v", err)
	}
	s := &Server{pool: pool, cfg: config.Config{NASCleanupDayNonKEEnabled: true}}
	sha := cleanupDayDigest([]nasCleanupDayUnit{unit})
	w := dayCall(s.handleServiceNASCleanupDayCreate, "", map[string]any{"label": "window-spend-repro", "policy_sha256": cleanupPolicySHA,
		"plan_sha256": sha, "files": 1, "bytes": 100, "units": []nasCleanupDayUnit{unit}})
	var plan struct{ ID int64 }
	if w.Code != 200 || json.Unmarshal(w.Body.Bytes(), &plan) != nil {
		t.Fatalf("create: %d %s", w.Code, w.Body)
	}
	w = dayCall(s.handleServiceNASCleanupDayControl, fmt.Sprint(plan.ID), map[string]any{"plan_sha256": sha, "mode": "enabled",
		"reason": "fixture", "approval_hours": 1})
	if w.Code != 200 {
		t.Fatalf("enable: %d %s", w.Code, w.Body)
	}
	version := nasDayInventoryClientVersion
	exec(`UPDATE connections SET client_version=$1,client_boot_id='fixture-boot',last_seen_at=now() WHERE id=13`, version)
	w = cleanupCall(t, s.handleAccountNASCleanupDayPermit, 47, 47, "", "", map[string]any{"client_version": version}, "fixture-boot "+version)
	if w.Code != 200 || strings.TrimSpace(w.Body.String()) != `{"unit":null}` {
		t.Fatalf("expected no permit: %d %s", w.Code, w.Body)
	}
	var refusal string
	var spentUnits, spentBytes int64
	if err := pool.QueryRow(ctx, `SELECT u.refusal,b.spent_units,b.spent_bytes
 FROM nas_cleanup_day_units u CROSS JOIN nas_cleanup_day_pilot_bounds b WHERE u.plan_id=$1 AND b.singleton`, plan.ID).
		Scan(&refusal, &spentUnits, &spentBytes); err != nil {
		t.Fatal(err)
	}
	if refusal != nasCleanupDayClientWindowBlock || spentUnits != 0 || spentBytes != 0 {
		t.Fatalf("refused with %q, but spent units=%d bytes=%d (want 0,0)", refusal, spentUnits, spentBytes)
	}
}

// A database read failure is not a contradictory receipt. The exact permit
// comparison remains fail-closed, but the client may retry transient errors.
func TestNASCleanupDayReceiptLookupFailureIsTransient(t *testing.T) {
	pool, exec, _ := dayFixture(t)
	exec(`UPDATE connections SET client_version=$1,client_boot_id='fixture-boot',last_seen_at=now() WHERE id=13`, nasRangeResumeClientVersion)
	s := &Server{pool: pool}
	body := map[string]any{
		"client_version": nasRangeResumeClientVersion, "unit_id": 999, "attempt": 1,
		"permit_token": strings.Repeat("a", 64), "outcome": nasCleanupDayDeleted,
		"media_files": 1, "media_bytes": 100, "sidecar_files": 0,
		"sidecar_bytes": 0, "remaining_files": 0, "refusal": "",
	}
	call := func() *httptest.ResponseRecorder {
		return cleanupCall(t, s.handleAccountNASCleanupDayReceipt, 47, 47, "", "", body, "fixture-boot "+nasRangeResumeClientVersion)
	}
	if w := call(); w.Code != http.StatusConflict {
		t.Fatalf("missing permit status: %d %s", w.Code, w.Body)
	}
	// This isolated fixture now fails the actual receipt QueryRow, after
	// connection identity and the lane lock have both succeeded.
	exec(`ALTER TABLE nas_cleanup_day_units RENAME TO unavailable_day_units`)
	if w := call(); w.Code != http.StatusServiceUnavailable {
		t.Fatalf("receipt lookup failure status: %d %s", w.Code, w.Body)
	}
}

// A recovery release may send the immediately preceding release's exact
// durable receipt, not acquire a permit under an old declared version.
func TestNASCleanupDayRecoveryReceiptKeepsOriginalVersionAndPermitIdentity(t *testing.T) {
	pool, exec, insert := dayFixture(t)
	ctx := context.Background()
	at := dayAt("2026-09-12", "103000")
	insert(1, "2026-09-12", "103000", 100, at, at.Add(time.Minute))
	unit := nasCleanupDayUnit{RelativeDir: dayPlazaDir(dayFixtureFolder, dayDate("2026-09-12")), LocalDate: "2026-09-12", StreamID: 3, Files: 1, Bytes: 100}
	daySeedInventories(t, ctx, pool, exec, unit)
	dayGSSRoster(t, exec, 1)
	s := &Server{pool: pool, cfg: config.Config{NASCleanupDayNonKEEnabled: true, R2Bucket: "fixture"}}
	units := []nasCleanupDayUnit{unit}
	digest := cleanupDayDigest(units)
	w := dayCall(s.handleServiceNASCleanupDayCreate, "", map[string]any{
		"label": "kday-recovery-fixture", "policy_sha256": cleanupPolicySHA,
		"plan_sha256": digest, "files": 1, "bytes": 100, "units": units,
	})
	if w.Code != 200 {
		t.Fatalf("plan admission: %d %s", w.Code, w.Body)
	}
	var admitted struct{ ID int64 }
	if err := json.Unmarshal(w.Body.Bytes(), &admitted); err != nil {
		t.Fatal(err)
	}
	exec(`UPDATE connections SET client_version=$1,client_boot_id='fixture-boot',last_seen_at=now() WHERE id=13`, nasRangeResumeClientVersion)
	w = dayCall(s.handleServiceNASCleanupDayControl, fmt.Sprint(admitted.ID), map[string]any{
		"plan_sha256": digest, "mode": "enabled", "reason": "fixture", "approval_hours": 1,
	})
	if w.Code != 200 {
		t.Fatalf("enable: %d %s", w.Code, w.Body)
	}
	w = cleanupCall(t, s.handleAccountNASCleanupDayPermit, 47, 47, "", "", map[string]any{"client_version": nasRangeResumeClientVersion}, "fixture-boot "+nasRangeResumeClientVersion)
	var permitted struct {
		Unit *nasCleanupDayPermit `json:"unit"`
	}
	if err := json.Unmarshal(w.Body.Bytes(), &permitted); w.Code != 200 || err != nil || permitted.Unit == nil {
		t.Fatalf("fixture permit: %d", w.Code)
	}
	p := permitted.Unit
	// Exact expired attempt stays receiptable after client replacement.
	exec(`UPDATE nas_cleanup_day_units SET permit_expires_at=now()-interval '1 minute' WHERE id=$1`, p.UnitID)
	exec(`UPDATE connections SET client_version=$1,client_boot_id='fixture-new-boot',last_seen_at=now() WHERE id=13`, nasReceiptRecoveryClientVersion)
	header := "fixture-new-boot " + nasReceiptRecoveryClientVersion
	recoveryCall := func(handler http.HandlerFunc, body any) *httptest.ResponseRecorder {
		return cleanupCall(t, func(w http.ResponseWriter, r *http.Request) {
			// cleanupCall normally derives User-Agent from the declared body.
			// This replay intentionally carries the previous release's body
			// under the current authenticated recovery release's header.
			r.Header.Set("User-Agent", "stoarama-nas-pull/"+nasReceiptRecoveryClientVersion)
			handler(w, r)
		}, 47, 47, "", "", body, header)
	}
	if w := recoveryCall(s.handleAccountNASCleanupDayPermit, map[string]any{"client_version": nasRangeResumeClientVersion}); w.Code != 409 {
		t.Fatalf("old declared permit accepted: %d", w.Code)
	}
	body := map[string]any{
		"client_version": nasRangeResumeClientVersion, "unit_id": p.UnitID, "attempt": p.Attempt,
		"permit_token": p.Token, "outcome": nasCleanupDayDeleted, "media_files": 1, "media_bytes": 100,
		"sidecar_files": 0, "sidecar_bytes": 0, "remaining_files": 0, "refusal": "",
	}
	call := func() *httptest.ResponseRecorder {
		return recoveryCall(s.handleAccountNASCleanupDayReceipt, body)
	}
	body["permit_token"] = strings.Repeat("a", 64)
	if w := call(); w.Code != 409 {
		t.Fatalf("wrong permit token accepted: %d", w.Code)
	}
	body["permit_token"] = p.Token
	body["attempt"] = p.Attempt + 1
	if w := call(); w.Code != 409 {
		t.Fatalf("wrong attempt accepted: %d", w.Code)
	}
	body["attempt"] = p.Attempt
	// An older, unrelated declared release continues to fail.
	body["client_version"] = nasDeliveryServeClientVersion
	if w := call(); w.Code != 409 {
		t.Fatalf("unrelated old release accepted: %d", w.Code)
	}
	body["client_version"] = nasRangeResumeClientVersion
	for i := 0; i < 2; i++ {
		if w := call(); w.Code != 200 {
			t.Fatalf("exact receipt replay %d: %d %s", i, w.Code, w.Body)
		}
	}
	var state, version string
	var count int
	if err := pool.QueryRow(ctx, `SELECT state,jsonb_array_length(receipts),receipts->0->>'client_version' FROM nas_cleanup_day_units WHERE id=$1`, p.UnitID).Scan(&state, &count, &version); err != nil {
		t.Fatal(err)
	}
	if state != "deleted" || count != 1 || version != nasRangeResumeClientVersion {
		t.Fatalf("receipt recording changed: %s %d %s", state, count, version)
	}
	body["media_bytes"] = 101
	if w := call(); w.Code != 409 {
		t.Fatalf("contradictory receipt accepted: %d", w.Code)
	}
}

// A partial acquires no new deletion authority. The exact original permit
// partition is recorded, only the NAS day planner treats receipted names as
// absent, and a fresh read-only day scan must confirm the survivors.
func TestNASCleanupDayAccountedPartialReplansOnlySurvivors(t *testing.T) {
	pool, exec, insert := dayFixture(t)
	ctx := context.Background()
	for i, hour := range []string{"103000", "113000"} {
		at := dayAt("2026-09-12", hour)
		insert(int64(i+1), "2026-09-12", hour, int64(i+1)*100, at, at.Add(time.Minute))
	}
	exec(`UPDATE nas_inventory_files SET sidecar_relative_path=relative_path||'.stoarama.json',sidecar_size_bytes=2,sidecar_sha256=repeat('a',64) WHERE clip_id=2`)
	at := dayAt("2026-10-10", "103000")
	insert(3, "2026-10-10", "103000", 500, at, at.Add(time.Minute))
	day12 := nasCleanupDayUnit{RelativeDir: dayPlazaDir(dayFixtureFolder, dayDate("2026-09-12")), LocalDate: "2026-09-12", StreamID: 3, Files: 2, Bytes: 300}
	day10 := nasCleanupDayUnit{RelativeDir: dayPlazaDir(dayFixtureFolder, dayDate("2026-10-10")), LocalDate: "2026-10-10", StreamID: 3, Files: 1, Bytes: 500}
	daySeedInventories(t, ctx, pool, exec, day12, day10)
	dayGSSRoster(t, exec, 1)
	s := &Server{pool: pool, cfg: config.Config{NASCleanupDayNonKEEnabled: true, R2Bucket: "fixture"}}
	units := []nasCleanupDayUnit{day12, day10}
	digest := cleanupDayDigest(units)
	w := dayCall(s.handleServiceNASCleanupDayCreate, "", map[string]any{
		"label": "accounted-fixture", "policy_sha256": cleanupPolicySHA, "plan_sha256": digest,
		"files": 3, "bytes": 800, "units": units,
	})
	var admitted struct{ ID int64 }
	if json.Unmarshal(w.Body.Bytes(), &admitted) != nil || w.Code != 200 {
		t.Fatalf("plan admission: %d %s", w.Code, w.Body)
	}
	exec(`UPDATE connections SET client_version=$1,client_boot_id='fixture-boot',last_seen_at=now() WHERE id=13`, nasDayAccountedClientVersion)
	w = dayCall(s.handleServiceNASCleanupDayControl, fmt.Sprint(admitted.ID), map[string]any{
		"plan_sha256": digest, "mode": "enabled", "reason": "fixture", "approval_hours": 1,
	})
	if w.Code != 200 {
		t.Fatalf("enable: %d %s", w.Code, w.Body)
	}
	call := func(handler http.HandlerFunc, body any) *httptest.ResponseRecorder {
		return cleanupCall(t, handler, 47, 47, "", "", body, "fixture-boot "+nasDayAccountedClientVersion)
	}
	permit := func() *nasCleanupDayPermit {
		w := call(s.handleAccountNASCleanupDayPermit, map[string]any{"client_version": nasDayAccountedClientVersion})
		var p struct {
			Unit *nasCleanupDayPermit `json:"unit"`
		}
		if json.Unmarshal(w.Body.Bytes(), &p) != nil || w.Code != 200 || p.Unit == nil {
			t.Fatalf("permit: %d %s", w.Code, w.Body)
		}
		return p.Unit
	}
	p := permit()
	if p.RelativeDir != day12.RelativeDir || len(p.Entries) != 3 {
		t.Fatalf("exact directory permit: %+v", p)
	}
	removed := []nasCleanupDayEntry{p.Entries[0], p.Entries[2]}
	remaining := []nasCleanupDayEntry{p.Entries[1]}
	if !removed[1].Sidecar || remaining[0].Sidecar {
		t.Fatalf("unexpected permit entries: %+v", p.Entries)
	}
	rc := nasCleanupDayReceipt{Attempt: p.Attempt, Outcome: nasCleanupDayPartial, MediaFiles: 1,
		MediaBytes: removed[0].SizeBytes, SidecarFiles: 1, SidecarBytes: removed[1].SizeBytes, RemainingFiles: 1, ClientVersion: nasDayAccountedClientVersion,
		Removed: &removed, Remaining: &remaining}
	raw, _ := json.Marshal(p.Entries)
	exactReceipt := func(value nasCleanupDayReceipt) bool {
		body, _ := json.Marshal(value)
		ok, err := cleanupDayExactReceipt(ctx, pool, raw, body, false)
		if err != nil {
			t.Fatal(err)
		}
		return ok
	}
	if !exactReceipt(rc) {
		t.Fatal("exact receipt did not partition permit")
	}
	mismatch := rc
	mismatch.RemainingFiles = 0
	mismatch.Refusal = "last name disappeared"
	if !mismatch.valid() || exactReceipt(mismatch) {
		t.Fatal("zero-survivor mismatch cannot be clean terminal authority")
	}
	for _, bad := range []nasCleanupDayReceipt{
		{Attempt: p.Attempt, Outcome: nasCleanupDayPartial, MediaFiles: 1, MediaBytes: rc.MediaBytes, RemainingFiles: 1},
		func() nasCleanupDayReceipt { x := rc; x.MediaBytes++; return x }(),
		func() nasCleanupDayReceipt { x := rc; x.Refusal = "changed"; return x }(),
		func() nasCleanupDayReceipt { x := rc; x.Remaining = x.Removed; return x }(),
		func() nasCleanupDayReceipt {
			x := rc
			y := append([]nasCleanupDayEntry{}, remaining...)
			y[0].SizeBytes++
			x.Remaining = &y
			return x
		}(),
	} {
		if exactReceipt(bad) {
			t.Fatal("inexact receipt could account")
		}
	}
	w = call(s.handleAccountNASCleanupDayReceipt, map[string]any{
		"client_version": nasDayAccountedClientVersion, "unit_id": p.UnitID, "attempt": p.Attempt, "permit_token": p.Token,
		"outcome": "deleted", "media_files": 1, "media_bytes": removed[0].SizeBytes, "sidecar_files": 0, "sidecar_bytes": 0,
		"remaining_files": 0, "refusal": "", "removed": removed, "remaining": []nasCleanupDayEntry{},
	})
	if w.Code != 409 {
		t.Fatalf("incomplete full receipt accepted: %d %s", w.Code, w.Body)
	}
	for _, malformed := range []string{`{"name":"x.mp4","size_bytes":0}`, `{"name":"x.mp4","sidecar":false}`, `{"name":"x.mp4","size_bytes":0,"sidecar":null}`} {
		var e nasCleanupDayEntry
		if json.Unmarshal([]byte(malformed), &e) == nil {
			t.Fatal("missing exact entry field accepted")
		}
	}
	body := struct {
		nasCleanupDayReceipt
		UnitID int64  `json:"unit_id"`
		Token  string `json:"permit_token"`
	}{rc, p.UnitID, p.Token}
	for i := 0; i < 2; i++ {
		w := call(s.handleAccountNASCleanupDayReceipt, body)
		if w.Code != 200 || !strings.Contains(w.Body.String(), `"state":"accounted"`) {
			t.Fatalf("accounted receipt: %d %s", w.Code, w.Body)
		}
	}
	var count int
	if err := pool.QueryRow(ctx, `SELECT count(*) FROM nas_cleanup_day_removals WHERE unit_id=$1 AND attempt=$2 AND relative_path=$3 AND size_bytes=$4 AND NOT sidecar`, p.UnitID, p.Attempt, day12.RelativeDir+"/"+removed[0].Name, removed[0].SizeBytes).Scan(&count); err != nil || count != 1 {
		t.Fatalf("removal provenance: %d %v", count, err)
	}
	if err := pool.QueryRow(ctx, `SELECT count(*) FROM nas_inventory_files WHERE connection_id=13 AND state='present' AND relative_path=$1`, day12.RelativeDir+"/"+removed[0].Name).Scan(&count); err != nil || count != 1 {
		t.Fatalf("day-only proof unexpectedly changed general NAS/R2 custody: %d %v", count, err)
	}
	entries, _, err := cleanupDayCheck(ctx, pool, day12, nil, cleanupDayGSSProof{})
	if err != nil || len(entries) != 1 || entries[0] != remaining[0] {
		t.Fatalf("survivor permit included stale sidecar: %+v %v", entries, err)
	}
	if inv, err := cleanupDayInventory(ctx, pool, day12); err != nil || inv != nil {
		t.Fatalf("pre-removal inventory still valid: %+v %v", inv, err)
	}
	newInv := dayInventory(t, ctx, pool, exec, day12, map[string]int64{remaining[0].Name: remaining[0].SizeBytes}, time.Now())
	exec(`UPDATE nas_day_inventory_units SET leased_at=clock_timestamp() WHERE id=$1`, newInv)
	inv, err := cleanupDayInventory(ctx, pool, day12)
	if err != nil || cleanupDayInventoryExact(inv, remaining, 1, remaining[0].SizeBytes, time.Now()) != nil {
		t.Fatalf("fresh survivor inventory: %+v %v", inv, err)
	}
	if next := permit(); next.RelativeDir != day10.RelativeDir {
		t.Fatalf("successor did not proceed: %+v", next)
	}
}
