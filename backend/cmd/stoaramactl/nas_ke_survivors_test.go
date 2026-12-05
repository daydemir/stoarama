package main

import (
	"bytes"
	"context"
	"crypto/md5"
	"crypto/sha256"
	"encoding/hex"
	"fmt"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/daydemir/stoarama/backend/internal/config"
	"github.com/daydemir/stoarama/backend/internal/db"
	"github.com/daydemir/stoarama/backend/internal/r2"
	"github.com/jackc/pgx/v5/pgxpool"
)

// The Keep Everything survivor loader (nas_cleanup_ke_survivors, 0286) is
// append-only and proves every row exactly once: a catalogued stitched output
// at the row's size and sha256, a cover that IS the output's lineage manifest,
// every covered clip on a keep-everything stream, and a live R2 object.

func keSurvivorLine(key string, size int64, sha, etag string, covers ...nasKECoverRef) string {
	parts := make([]string, len(covers))
	for i, c := range covers {
		parts[i] = fmt.Sprintf(`{"key":%q,"size":%d,"sha256":%q}`, c.Key, c.Size, c.SHA256)
	}
	return fmt.Sprintf(`{"key":%q,"size":%d,"sha256":%q,"etag":%q,"source":"ke-cover","covers":[%s]}`,
		key, size, sha, etag, strings.Join(parts, ","))
}

func TestNASKESurvivorParsesExactIdentities(t *testing.T) {
	key := "joined/goodplus-x/objects/" + strings.Repeat("a", 64) + ".mp4"
	a := nasKECoverRef{Key: "managed/acct-47/a.mp4", Size: 100, SHA256: strings.Repeat("e", 64)}
	b := nasKECoverRef{Key: "managed/acct-47/b.mp4", Size: 200, SHA256: strings.Repeat("f", 64)}
	rows, err := parseNASKESurvivors(strings.NewReader(keSurvivorLine(key, 900, strings.Repeat("b", 64), "", a, b) + "\n" +
		`{"key":"joined/goodplus-y/objects/` + strings.Repeat("c", 64) + `.mp4","size":7,"sha256":"` + strings.Repeat("d", 64) +
		`","etag":"","source":"served","source_clip_ids":[13]}`))
	if err != nil || len(rows) != 2 || len(rows[0].Covers) != 2 || rows[0].Covers[0] != a || rows[1].SourceClipIDs[0] != 13 {
		t.Fatalf("survivors: %+v %v", rows, err)
	}
	good := keSurvivorLine(key, 900, strings.Repeat("b", 64), "", a)
	// A multipart etag is accepted and recorded as no etag by the import; the
	// parse keeps its shape so the load can refuse a token no object can match.
	if _, err := parseNASKESurvivors(strings.NewReader(keSurvivorLine(key, 900, strings.Repeat("b", 64), strings.Repeat("c", 32)+"-4", a))); err != nil {
		t.Fatalf("a multipart etag was refused: %v", err)
	}
	for name, body := range map[string]string{
		"empty":              "",
		"not one object":     good + " {}",
		"unknown field":      strings.Replace(good, `"covers"`, `"extra":true,"covers"`, 1),
		"another root":       strings.Replace(good, `"joined/`, `"managed/`, 1),
		"no objects segment": strings.Replace(good, `/objects/`, `/`, 1),
		"uppercase digest":   strings.Replace(good, strings.Repeat("a", 64), strings.Repeat("A", 64), 1),
		"short digest":       strings.Replace(good, strings.Repeat("a", 64), "abc", 1),
		"zero size":          strings.Replace(good, `"size":900`, `"size":0`, 1),
		"uppercase sha256":   strings.Replace(good, strings.Repeat("b", 64), strings.Repeat("B", 64), 1),
		"short etag":         strings.Replace(good, `"etag":""`, `"etag":"abc"`, 1),
		"opaque etag":        strings.Replace(good, `"etag":""`, `"etag":"opaque-token"`, 1),
		"no covers":          strings.Replace(good, `"covers":`+goodCovers(a), `"covers":[]`, 1),
		"both covers":        strings.Replace(good, `"covers":`+goodCovers(a), `"covers":`+goodCovers(a)+`,"source_clip_ids":[12]`, 1),
		"zero clip":          strings.Replace(good, `"covers":`+goodCovers(a), `"source_clip_ids":[0]`, 1),
		"repeated clip":      strings.Replace(good, `"covers":`+goodCovers(a), `"source_clip_ids":[11,11]`, 1),
		"repeated output":    good + "\n" + good,
		// A survivor must name a protected primary: ke-sole-copy names a copy
		// with no guarantee, so it can never be a KE stitched survivor.
		"unprotected source": strings.Replace(good, `"source":"ke-cover"`, `"source":"ke-sole-copy"`, 1),
		"no source":          strings.Replace(good, `"source":"ke-cover",`, ``, 1),
		// A cover without a content digest proves nothing about the bytes.
		"cover without sha": strings.Replace(good, `"sha256":"`+strings.Repeat("e", 64)+`"`, `"sha256":""`, 1),
		"cover zero size":   strings.Replace(good, `"size":100`, `"size":0`, 1),
		"cover unmanaged":   strings.Replace(good, `"managed/`, `"foreign/`, 1),
		"repeated cover":    strings.Replace(good, `"covers":`+goodCovers(a), `"covers":`+goodCovers(a, a), 1),
	} {
		if _, err := parseNASKESurvivors(strings.NewReader(body)); err == nil {
			t.Errorf("%s accepted", name)
		}
	}
}

// goodCovers is one line's exact covers array, so a case can replace it whole.
func goodCovers(covers ...nasKECoverRef) string {
	parts := make([]string, len(covers))
	for i, c := range covers {
		parts[i] = fmt.Sprintf(`{"key":%q,"size":%d,"sha256":%q}`, c.Key, c.Size, c.SHA256)
	}
	return "[" + strings.Join(parts, ",") + "]"
}

// keLoaderFixture is a migrated schema with a Keep Everything stream 78, its
// recording, three catalogued clips and one collation hour.
func keLoaderFixture(t *testing.T, prefix string) *pgxpool.Pool {
	t.Helper()
	ctx := context.Background()
	pool := joinedPurgeTestPool(t, prefix)
	if err := db.MigrateUp(ctx, pool, joinedPurgeMigrationsDir()); err != nil {
		t.Fatal(err)
	}
	// One statement per Exec: pgx's extended protocol runs one statement a
	// prepared statement.
	for _, sql := range []string{
		`INSERT INTO accounts(id,email) VALUES(47,'ke-survivors@example.invalid') ON CONFLICT (id) DO NOTHING`,
		`INSERT INTO account_api_keys(id,account_id,key_prefix,secret_hash) VALUES(47,47,'fixture-key','fixture-key') ON CONFLICT (id) DO NOTHING`,
		`INSERT INTO connections(id,account_id,kind,api_key_id) VALUES(13,47,'nas_pull',47) ON CONFLICT (id) DO NOTHING`,
		`INSERT INTO storage_destinations(id,account_id,name,endpoint,region,bucket,access_key_id,secret_access_key_enc)
 VALUES(1,47,'test','https://storage.example.test','auto','fixture','fixture',decode('00','hex')) ON CONFLICT (id) DO NOTHING`,
		`INSERT INTO streams(id,provider,external_id,name,slug,source_url,recording_state,local_timezone,capture_type,source_family,execution_class,capture_family,expected_fps)
 VALUES(78,'test','78','ke','ke','https://storage.example.test','off','Asia/Seoul','hls','video_manifest','video_live','continuous_video',30) ON CONFLICT (id) DO NOTHING`,
		`INSERT INTO streams(id,provider,external_id,name,slug,source_url,recording_state,local_timezone,capture_type,source_family,execution_class,capture_family,expected_fps)
 VALUES(3,'test','3','non-ke','non-ke','https://storage.example.test','off','Asia/Tokyo','hls','video_manifest','video_live','continuous_video',30) ON CONFLICT (id) DO NOTHING`,
		`INSERT INTO recordings(id,account_id,storage_destination_id,name,stream_url,cron_expr,cron_timezone,status,stream_id,paused_at)
 VALUES(31,47,1,'ke','https://storage.example.test','* * * * *','Asia/Seoul','paused',78,now()) ON CONFLICT (id) DO NOTHING`,
		`INSERT INTO recordings(id,account_id,storage_destination_id,name,stream_url,cron_expr,cron_timezone,status,stream_id,paused_at)
 VALUES(30,47,1,'non-ke','https://storage.example.test','* * * * *','Asia/Tokyo','paused',3,now()) ON CONFLICT (id) DO NOTHING`,
		`INSERT INTO recording_clips(id,recording_id,storage_destination_id,endpoint,bucket,object_key,size_bytes,etag,sha256,
 fire_at,clip_start_at,clip_end_at,display_path,purged_at)
 VALUES(11,31,1,'https://storage.example.test','fixture','managed/acct-47/11.mp4',100,'etag',repeat('1',64),now(),now(),now()+interval '1 second','ke/1.mp4',now()),
       (12,31,1,'https://storage.example.test','fixture','managed/acct-47/12.mp4',200,'etag',repeat('2',64),now(),now(),now()+interval '1 second','ke/2.mp4',now()),
       (13,31,1,'https://storage.example.test','fixture','managed/acct-47/13.mp4',300,'etag',repeat('3',64),now(),now(),now()+interval '1 second','ke/3.mp4',now())
 ON CONFLICT (id) DO NOTHING`,
		`INSERT INTO recording_collation_hours(id,hour_id,batch_id,generation,recording_id,local_date,delivery_hour,status,manifest_object_key,manifest_sha256,
 manifest,source_clip_count,included_clip_count,excluded_clip_count,join_count,split_count)
 VALUES(1,'goodplus-x__recording-31__date-2026-10-10__hour-10__generation-2','goodplus-x',2,31,'2026-10-10',10,'collated','m/1',repeat('a',64),'{}',2,2,0,0,0)
 ON CONFLICT (id) DO NOTHING`,
	} {
		if _, err := pool.Exec(ctx, sql); err != nil {
			t.Fatal(err)
		}
	}
	return pool
}

// keLoaderOutput is one stitched output the fixture catalogues and the fake
// bucket holds.
type keLoaderOutput struct {
	id    int64
	body  []byte
	cover []int64
}

// coverRef is this output's K cover row for one source clip, at the fixture's
// catalogued raw size and sha256.
func (o keLoaderOutput) coverRef(clip int64) nasKECoverRef {
	return nasKECoverRef{Key: fmt.Sprintf("managed/acct-47/%d.mp4", clip), Size: (clip - 10) * 100,
		SHA256: strings.Repeat(fmt.Sprint(clip-10), 64)}
}

// coverRefs is every cover the output's lineage manifest names, in clip order.
func (o keLoaderOutput) coverRefs() []nasKECoverRef {
	out := make([]nasKECoverRef, len(o.cover))
	for i, clip := range o.cover {
		out[i] = o.coverRef(clip)
	}
	return out
}

func (o keLoaderOutput) key() string {
	return "joined/goodplus-x/objects/" + strings.Repeat(string(rune('a'+o.id)), 64) + ".mp4"
}

// etag is the content MD5 the fake bucket answers with: the single-part etag a
// row may record.
func (o keLoaderOutput) etag() string {
	sum := md5.Sum(o.body)
	return hex.EncodeToString(sum[:])
}

// sha is the catalogue's own content digest (recording_collation_outputs.sha256).
func (o keLoaderOutput) sha() string {
	sum := sha256.Sum256(append([]byte("ke-output-"), o.body...))
	return hex.EncodeToString(sum[:])
}

// keLoaderCatalogue records the outputs' lineage rows.
func keLoaderCatalogue(t *testing.T, ctx context.Context, pool *pgxpool.Pool, outputs ...keLoaderOutput) {
	t.Helper()
	for _, o := range outputs {
		parts := make([]string, len(o.cover))
		for i, clip := range o.cover {
			parts[i] = fmt.Sprint(clip)
		}
		arr := "ARRAY[" + strings.Join(parts, ",") + "]"
		tx, err := pool.Begin(ctx)
		if err != nil {
			t.Fatal(err)
		}
		// Always release the transaction: a failed statement leaves it open, and
		// the schema drop in cleanup would wait on it forever.
		defer func() {
			if err := tx.Rollback(ctx); err != nil && !strings.Contains(err.Error(), "tx is closed") {
				t.Log(err)
			}
		}()
		if _, err = tx.Exec(ctx, `SET LOCAL session_replication_role=replica`); err != nil {
			t.Fatal(err)
		}
		if _, err = tx.Exec(ctx, `INSERT INTO recording_collation_outputs(id,collation_hour_id,part,parts,object_key,nas_relative_path,size_bytes,sha256,start_at,end_at,source_clip_ids,r2_verified_at)
 VALUES($1,1,$2,$3,$4,$5,$6,$7,'2026-10-10T03:00:00Z','2026-10-10T04:00:00Z',`+arr+`,now())`,
			o.id, o.id, o.id, o.key(), fmt.Sprintf("x/%d.mp4", o.id), len(o.body), o.sha()); err != nil {
			t.Fatal(err)
		}
		if err = tx.Commit(ctx); err != nil {
			t.Fatal(err)
		}
	}
}

// fakeKEBucket answers the loader's delete-authority HEADs from its bodies.
type fakeKEBucket struct {
	objects map[string][]byte
	// headStatus, when set, is the exact status every HEAD answers with.
	headStatus int
}

func (b *fakeKEBucket) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	_, key, _ := strings.Cut(strings.TrimPrefix(r.URL.Path, "/"), "/")
	if b.headStatus != 0 {
		w.WriteHeader(b.headStatus)
		return
	}
	body, ok := b.objects[key]
	if !ok {
		w.WriteHeader(http.StatusNotFound)
		return
	}
	sum := md5.Sum(body)
	w.Header().Set("ETag", `"`+hex.EncodeToString(sum[:])+`"`)
	w.Header().Set("Content-Length", fmt.Sprint(len(body)))
}

// keLoaderConfig is the command config the loader opens its own pool and R2
// client from.
func keLoaderConfig(t *testing.T, pool *pgxpool.Pool, endpoint string) config.Config {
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

func keHeadStore(t *testing.T, endpoint string) *r2.Client {
	t.Helper()
	store, err := r2.New(context.Background(), r2.Config{AccountID: "account", AccessKey: "key",
		SecretKey: "secret", Region: "auto", Bucket: "bucket", Endpoint: endpoint})
	if err != nil {
		t.Fatal(err)
	}
	return store
}

func keHeadRows(n int) []nasKESurvivorRow {
	rows := make([]nasKESurvivorRow, n)
	for i := range rows {
		rows[i] = nasKESurvivorRow{Key: fmt.Sprintf("joined/test/objects/%064x.mp4", i+1),
			Size: 7, ETag: strings.Repeat("a", 32)}
	}
	return rows
}

func TestNASKESurvivorHeadsBoundedParallelComplete(t *testing.T) {
	var active, peak, checked atomic.Int32
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, req *http.Request) {
		if req.Method != http.MethodHead {
			t.Errorf("unexpected request %s", req.Method)
		}
		n := active.Add(1)
		defer active.Add(-1)
		checked.Add(1)
		for old := peak.Load(); n > old && !peak.CompareAndSwap(old, n); old = peak.Load() {
		}
		time.Sleep(25 * time.Millisecond)
		w.Header().Set("Content-Length", "7")
		w.Header().Set("ETag", `"`+strings.Repeat("a", 32)+`"`)
	}))
	defer srv.Close()
	rows := keHeadRows(48)
	if err := nasKESurvivorHeads(context.Background(), keHeadStore(t, srv.URL), rows); err != nil {
		t.Fatal(err)
	}
	if got := checked.Load(); got != int32(len(rows)) {
		t.Fatalf("checked %d of %d rows", got, len(rows))
	}
	if got := peak.Load(); got < 2 || got > 16 {
		t.Fatalf("HEAD concurrency %d, expected between 2 and 16", got)
	}
}

func TestNASKESurvivorHeadsAnyMismatchRefuses(t *testing.T) {
	for name, bad := range map[string]func(http.ResponseWriter){
		"size":    func(w http.ResponseWriter) { w.Header().Set("Content-Length", "8") },
		"etag":    func(w http.ResponseWriter) { w.Header().Set("ETag", strings.Repeat("b", 32)) },
		"missing": func(w http.ResponseWriter) { w.WriteHeader(http.StatusNotFound) },
	} {
		t.Run(name, func(t *testing.T) {
			rows := keHeadRows(32)
			srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, req *http.Request) {
				w.Header().Set("Content-Length", "7")
				w.Header().Set("ETag", `"`+strings.Repeat("a", 32)+`"`)
				if strings.HasSuffix(req.URL.Path, rows[17].Key) {
					bad(w)
				}
			}))
			defer srv.Close()
			if err := nasKESurvivorHeads(context.Background(), keHeadStore(t, srv.URL), rows); err == nil {
				t.Fatal("HEAD pass with one mismatched output accepted")
			}
		})
	}
}

func TestNASKESurvivorHeadsCancellationRefusesIncomplete(t *testing.T) {
	var checked atomic.Int32
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, req *http.Request) {
		checked.Add(1)
		select {
		case <-req.Context().Done():
		case <-time.After(time.Second):
		}
	}))
	defer srv.Close()
	store := keHeadStore(t, srv.URL)
	rows := keHeadRows(64)
	ctx, cancel := context.WithTimeout(context.Background(), 80*time.Millisecond)
	defer cancel()
	if err := nasKESurvivorHeads(ctx, store, rows); err == nil {
		t.Fatal("incomplete cancelled HEAD pass accepted")
	}
	if got := checked.Load(); got >= int32(len(rows)) {
		t.Fatalf("cancelled pass checked all %d rows unexpectedly", got)
	}
}

// TestNASBest14DaysDigestIsMandatory: the Best-14 ledger load refuses a missing,
// malformed or mismatched reviewed digest before it opens a transaction, and a
// correct one loads. So an unnamed ledger never starts a write.
func TestNASBest14DaysDigestIsMandatory(t *testing.T) {
	ctx := context.Background()
	pool := keLoaderFixture(t, "best14_digest")
	cfg := keLoaderConfig(t, pool, "")
	var header, body strings.Builder
	header.WriteString("recording_id\tstream_id\tlocal_date\thours_08_19\n")
	for n := 0; n < 14; n++ {
		header.WriteString(fmt.Sprintf("31\t78\t%s\tRRRRRRRRRRRR\n", best14Date("2026-08-27", n)))
	}
	body.WriteString(header.String())
	path := filepath.Join(t.TempDir(), "best14-days.tsv")
	if err := os.WriteFile(path, []byte(body.String()), 0o600); err != nil {
		t.Fatal(err)
	}
	raw, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	digest := nasBest14SHA(raw)
	for name, expected := range map[string]string{
		"absent":        "",
		"short":         "abc",
		"uppercase":     strings.ToUpper(digest),
		"non-hex":       strings.Repeat("z", 64),
		"mismatched":    strings.Repeat("0", 64),
		"one hex short": digest[:63],
	} {
		if _, err := loadNASBest14Days(ctx, cfg, path, expected, ""); err == nil {
			t.Errorf("%s digest was accepted", name)
		}
	}
	var loads int
	if err := pool.QueryRow(ctx, `SELECT count(*) FROM nas_cleanup_best14_loads`).Scan(&loads); err != nil || loads != 0 {
		t.Fatalf("a refused digest wrote a load: %d %v", loads, err)
	}
	// The same file with its reviewed digest loads exactly once.
	if _, err := loadNASBest14Days(ctx, cfg, path, digest, ""); err != nil {
		t.Fatalf("load: %v", err)
	}
	if err := pool.QueryRow(ctx, `SELECT count(*) FROM nas_cleanup_best14_loads`).Scan(&loads); err != nil || loads != 1 {
		t.Fatalf("accepted load: %d %v", loads, err)
	}
	var days int
	if err := pool.QueryRow(ctx, `SELECT count(*) FROM nas_cleanup_best14_days`).Scan(&days); err != nil || days != 14 {
		t.Fatalf("loaded days: %d %v", days, err)
	}
}

func keFileSHA(t *testing.T, path string) string {
	t.Helper()
	raw, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	return nasKESurvivorSHA(raw)
}

// keSurvivorsFile writes the reviewed list and returns its path.
func keSurvivorsFile(t *testing.T, rows ...string) string {
	t.Helper()
	path := filepath.Join(t.TempDir(), "survivors.jsonl")
	if err := os.WriteFile(path, []byte(strings.Join(rows, "\n")+"\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	return path
}

// TestNASKEsurvivorsLoaderAcceptsAFullCoverAndRecordsLoad: one output whose
// lineage manifest is exactly its row's cover, live in R2 at its size and etag,
// loads; the completion row and the per-slot cover are recorded, and a second
// load supersedes the first as the latest completed one.
func TestNASKEsurvivorsLoaderAcceptsAFullCoverAndRecordsLoad(t *testing.T) {
	ctx := context.Background()
	pool := keLoaderFixture(t, "ke_survivors_ok")
	out := keLoaderOutput{id: 1, body: []byte(strings.Repeat("x", 900)), cover: []int64{11, 12}}
	keLoaderCatalogue(t, ctx, pool, out)
	bucket := &fakeKEBucket{objects: map[string][]byte{out.key(): out.body}}
	srv := httptest.NewServer(bucket)
	defer srv.Close()
	cfg := keLoaderConfig(t, pool, srv.URL)
	path := keSurvivorsFile(t, keSurvivorLine(out.key(), int64(len(out.body)), out.sha(), out.etag(), out.coverRefs()...))
	summary, err := loadNASKESurvivors(ctx, cfg, path, keFileSHA(t, path))
	if err != nil {
		t.Fatalf("load: %v", err)
	}
	if fmt.Sprint(summary["outputs"]) != "1" || fmt.Sprint(summary["covers"]) != "2" {
		t.Fatalf("summary: %+v", summary)
	}
	var loads, covers int
	var source string
	if err := pool.QueryRow(ctx, `SELECT (SELECT count(*) FROM nas_cleanup_ke_survivor_loads),
  (SELECT count(*) FROM nas_cleanup_ke_survivors),(SELECT min(source) FROM nas_cleanup_ke_survivors)`).Scan(&loads, &covers, &source); err != nil {
		t.Fatal(err)
	}
	if loads != 1 || covers != 2 || source != nasKESourceKECover {
		t.Fatalf("recorded: %d loads, %d covers, source %q", loads, covers, source)
	}
	// The latest completed load's cover lookup names this output for each clip
	// it covers, and no other.
	for _, clip := range []int64{11, 12} {
		var found bool
		if err := pool.QueryRow(ctx, `SELECT EXISTS(SELECT 1 FROM nas_cleanup_ke_survivor_cover($1) c WHERE c.object_key=$2)`,
			clip, out.key()).Scan(&found); err != nil || !found {
			t.Fatalf("clip %d cover: %v %v", clip, found, err)
		}
	}
	var uncovered bool
	if err := pool.QueryRow(ctx, `SELECT EXISTS(SELECT 1 FROM nas_cleanup_ke_survivor_cover(13))`).Scan(&uncovered); err != nil || uncovered {
		t.Fatalf("an uncovered clip has a cover: %v %v", uncovered, err)
	}
	// The reviewed digest is mandatory: absent, malformed or mismatched all
	// refuse before any R2 or database read.
	var before int
	if err := pool.QueryRow(ctx, `SELECT count(*) FROM nas_cleanup_ke_survivor_loads`).Scan(&before); err != nil {
		t.Fatal(err)
	}
	for name, digest := range map[string]string{
		"absent":        "",
		"short":         "abc",
		"uppercase":     strings.ToUpper(keFileSHA(t, path)),
		"non-hex":       strings.Repeat("z", 64),
		"mismatched":    strings.Repeat("0", 64),
		"one hex short": keFileSHA(t, path)[:63],
	} {
		if _, err := loadNASKESurvivors(ctx, cfg, path, digest); err == nil {
			t.Errorf("%s digest was accepted", name)
		}
	}
	var after int
	if err := pool.QueryRow(ctx, `SELECT count(*) FROM nas_cleanup_ke_survivor_loads`).Scan(&after); err != nil {
		t.Fatal(err)
	}
	if after != before {
		t.Fatalf("a refused digest wrote a load: %d -> %d", before, after)
	}
	// A load is append-only.
	if _, err := pool.Exec(ctx, `UPDATE nas_cleanup_ke_survivors SET size_bytes=1`); err == nil {
		t.Fatal("a survivor row was updated")
	}
	if _, err := pool.Exec(ctx, `DELETE FROM nas_cleanup_ke_survivor_loads`); err == nil {
		t.Fatal("a survivor load was deleted")
	}
}

// TestNASKEsurvivorsLoaderRefusesEveryUnprovenRow: a cover the manifest does not
// name, a cover the manifest names but the row omits, a cover whose catalogued
// bytes differ, an uncatalogued or mismatched output, an output the catalogue
// holds twice, a non-KE clip, and an object R2 does not hold all refuse the
// whole load, and nothing commits.
func TestNASKEsurvivorsLoaderRefusesEveryUnprovenRow(t *testing.T) {
	ctx := context.Background()
	pool := keLoaderFixture(t, "ke_survivors_refuse")
	out := keLoaderOutput{id: 1, body: []byte(strings.Repeat("x", 900)), cover: []int64{11, 12}}
	keLoaderCatalogue(t, ctx, pool, out)
	bucket := &fakeKEBucket{objects: map[string][]byte{out.key(): out.body}}
	srv := httptest.NewServer(bucket)
	defer srv.Close()
	cfg := keLoaderConfig(t, pool, srv.URL)
	// A non-KE stream's clip: stream 3 is not keep-everything.
	if _, err := pool.Exec(ctx, `INSERT INTO recording_clips(id,recording_id,storage_destination_id,endpoint,bucket,object_key,size_bytes,etag,sha256,
 fire_at,clip_start_at,clip_end_at,display_path,purged_at)
 VALUES(14,30,1,'https://storage.example.test','fixture','managed/acct-47/14.mp4',400,'etag',repeat('4',64),now(),now(),now()+interval '1 second','x/1.mp4',now()) ON CONFLICT DO NOTHING`); err != nil {
		t.Fatal(err)
	}
	stale := out.coverRef(11)
	stale.Size = 101
	wrongSHA := out.coverRef(12)
	wrongSHA.SHA256 = strings.Repeat("9", 64)
	line := func(covers ...nasKECoverRef) string {
		return keSurvivorLine(out.key(), 900, out.sha(), "", covers...)
	}
	for name, tc := range map[string]struct {
		line   string
		status int
		want   string
	}{
		"a clip the manifest does not cover": {line(out.coverRef(11), out.coverRef(13)), 0, "has no lineage for clips 13"},
		"a clip the row omits":               {line(out.coverRef(11)), 0, "covers clips 12 the row does not name"},
		"a cover at another size":            {line(stale, out.coverRef(12)), 0, "is catalogued at 100 bytes"},
		"a cover at another sha256":          {line(out.coverRef(11), wrongSHA), 0, "is catalogued at 200 bytes"},
		"an archive-only output":             {keSurvivorLine("joined/ke-no-clock-e5-20261130/objects/"+strings.Repeat("e", 64)+".mp4", 900, strings.Repeat("1", 64), "", out.coverRefs()...), 0, "is not catalogued"},
		"an uncatalogued output":             {keSurvivorLine("joined/goodplus-x/objects/"+strings.Repeat("e", 64)+".mp4", 900, strings.Repeat("1", 64), "", out.coverRefs()...), 0, "is not catalogued"},
		"another size":                       {keSurvivorLine(out.key(), 899, out.sha(), "", out.coverRefs()...), 0, "is catalogued at 900 bytes"},
		"another sha256":                     {keSurvivorLine(out.key(), 900, strings.Repeat("2", 64), "", out.coverRefs()...), 0, "is catalogued at 900 bytes"},
		"a non-KE clip":                      {line(out.coverRef(11), out.coverRef(14)), 0, "not catalogued on a keep-everything stream"},
		"an object R2 does not hold":         {line(out.coverRefs()...), http.StatusNotFound, "is not present in R2"},
		"an R2 5xx":                          {line(out.coverRefs()...), http.StatusServiceUnavailable, "is not present in R2"},
	} {
		bucket.headStatus = tc.status
		path := keSurvivorsFile(t, tc.line)
		_, err := loadNASKESurvivors(ctx, cfg, path, keFileSHA(t, path))
		if err == nil || !strings.Contains(err.Error(), tc.want) {
			t.Errorf("%s: %v", name, err)
		}
	}
	bucket.headStatus = 0
	// A clip named only by id is resolved through the catalogue too, and a raw
	// with no content digest cannot be the exact bytes a survivor stands for.
	if _, err := pool.Exec(ctx, `INSERT INTO recording_clips(id,recording_id,storage_destination_id,endpoint,bucket,object_key,size_bytes,etag,sha256,
 fire_at,clip_start_at,clip_end_at,display_path,purged_at)
 VALUES(15,31,1,'https://storage.example.test','fixture','managed/acct-47/15.mp4',500,'etag','',now(),now(),now()+interval '1 second','ke/15.mp4',now()) ON CONFLICT DO NOTHING`); err != nil {
		t.Fatal(err)
	}
	weak := `{"key":"` + out.key() + `","size":900,"sha256":"` + out.sha() +
		`","etag":"","source":"ke-cover","source_clip_ids":[11,12,15]}`
	weakPath := keSurvivorsFile(t, weak)
	if _, err := loadNASKESurvivors(ctx, cfg, weakPath, keFileSHA(t, weakPath)); err == nil ||
		!strings.Contains(err.Error(), "are not catalogued raws with a sha256") {
		t.Fatalf("a sha256-less clip id loaded: %v", err)
	}
	// One key the catalogue holds twice is conflicting lineage: the load refuses
	// rather than picking one manifest.
	dup, err := pool.Begin(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if _, err = dup.Exec(ctx, `SET LOCAL session_replication_role=replica`); err == nil {
		_, err = dup.Exec(ctx, `INSERT INTO recording_collation_outputs(id,collation_hour_id,part,parts,object_key,nas_relative_path,size_bytes,sha256,start_at,end_at,source_clip_ids,r2_verified_at)
 VALUES(2,1,2,2,$1,'x/dup.mp4',900,$2,'2026-10-10T03:00:00Z','2026-10-10T04:00:00Z',ARRAY[11],now())`, out.key(), out.sha())
	}
	if err != nil {
		t.Fatalf("the fixture could not catalogue a conflicting output: %v", err)
	}
	if err = dup.Commit(ctx); err != nil {
		t.Fatal(err)
	}
	dupPath := keSurvivorsFile(t, line(out.coverRefs()...))
	if _, err := loadNASKESurvivors(ctx, cfg, dupPath, keFileSHA(t, dupPath)); err == nil ||
		!strings.Contains(err.Error(), "conflicting lineage") {
		t.Fatalf("a key with two catalogue rows loaded: %v", err)
	}
	var loads int
	if err := pool.QueryRow(ctx, `SELECT count(*) FROM nas_cleanup_ke_survivor_loads`).Scan(&loads); err != nil || loads != 0 {
		t.Fatalf("a refused load committed: %d %v", loads, err)
	}
}

// TestNASKEsurvivorsLoaderAcceptsThePinnedKShape: the reviewed K v4 row shape
// (key, size, sha256, etag, source, covers[]) parses and loads exactly, and a
// served source and a multipart etag are accepted as K spells them. The file is
// the pinned fixture, so this test is about K's shape and nothing else.
func TestNASKEsurvivorsLoaderAcceptsThePinnedKShape(t *testing.T) {
	ctx := context.Background()
	pool := keLoaderFixture(t, "ke_survivors_k")
	first := keLoaderOutput{id: 1, body: bytes.Repeat([]byte{'x'}, 900), cover: []int64{11, 12}}
	second := keLoaderOutput{id: 4, body: bytes.Repeat([]byte{'y'}, 700), cover: []int64{13}}
	keLoaderCatalogue(t, ctx, pool, first, second)
	bucket := &fakeKEBucket{objects: map[string][]byte{first.key(): first.body, second.key(): second.body}}
	srv := httptest.NewServer(bucket)
	defer srv.Close()
	cfg := keLoaderConfig(t, pool, srv.URL)
	fixture := filepath.Join("testdata", "nas_ke_survivors_k_v4.jsonl")
	raw, err := os.ReadFile(fixture)
	if err != nil {
		t.Fatal(err)
	}
	if !bytes.Contains(raw, []byte(`"source":"ke-cover"`)) || !bytes.Contains(raw, []byte(`"covers":[{"key":"managed/`)) {
		t.Fatal("the pinned fixture is not K's row shape")
	}
	// The pinned file names the fixture's own catalogue identities, so it is the
	// output digest, not the label, that has to agree.
	firstKey, secondKey := first.key(), second.key()
	if !bytes.Contains(raw, []byte(firstKey)) || !bytes.Contains(raw, []byte(secondKey)) {
		t.Fatalf("the fixture names %s and %s", firstKey, secondKey)
	}
	rows, err := parseNASKESurvivors(bytes.NewReader(raw))
	if err != nil || len(rows) != 2 || len(rows[0].Covers) != 2 || rows[0].Source != nasKESourceKECover ||
		rows[1].Source != nasKESourceServed || !strings.HasSuffix(rows[1].ETag, "-4") {
		t.Fatalf("the pinned K rows: %+v %v", rows, err)
	}
	summary, err := loadNASKESurvivors(ctx, cfg, fixture, nasKESurvivorSHA(raw))
	if err != nil {
		t.Fatalf("load: %v", err)
	}
	if fmt.Sprint(summary["outputs"]) != "2" || fmt.Sprint(summary["clips"]) != "3" || fmt.Sprint(summary["covers"]) != "3" {
		t.Fatalf("summary: %+v", summary)
	}
	// A multipart etag is recorded as no etag, so the server compares size alone
	// instead of comparing a part layout against nothing.
	var multipart string
	if err := pool.QueryRow(ctx, `SELECT etag FROM nas_cleanup_ke_survivors WHERE object_key=$1 LIMIT 1`, second.key()).Scan(&multipart); err != nil || multipart != "" {
		t.Fatalf("a multipart etag was recorded: %q %v", multipart, err)
	}
}

// best14Date is the n-th day after start, as the ledger spells it.
func best14Date(start string, n int) string {
	at, _ := time.Parse(time.DateOnly, start)
	return at.AddDate(0, 0, n).Format(time.DateOnly)
}

// TestNASBest14DaysParsesTheLedger: the ledger TSV needs its three columns,
// 14 consecutive days per recording, and one recording per stream.
func TestNASBest14DaysParsesTheLedger(t *testing.T) {
	header := "recording_id\tstream_id\tlocal_date\thours_08_19\n"
	var good strings.Builder
	good.WriteString(header)
	for n := 0; n < 14; n++ {
		good.WriteString(fmt.Sprintf("30\t3\t%s\tRRRRRRRRRRRR\n", best14Date("2026-09-01", n)))
	}
	for n := 0; n < 14; n++ {
		good.WriteString(fmt.Sprintf("31\t78\t%s\tRRRRRRRRRRRR\n", best14Date("2026-08-27", n)))
	}
	days, err := parseNASBest14Days(strings.NewReader(good.String()))
	if err != nil || len(days) != 28 || days[0].RecordingID != 30 || days[0].LocalDate != "2026-09-01" ||
		days[27].RecordingID != 31 || days[27].StreamID != 78 {
		t.Fatalf("days: %+v %v", days, err)
	}
	for name, body := range map[string]string{
		"empty":             "",
		"header only":       header,
		"no date column":    "recording_id\tstream_id\n30\t3\n",
		"short recording":   header + "30\t3\t2026-09-01\tRRRRRRRRRRRR\n",
		"bad date":          header + strings.ReplaceAll(good.String(), "2026-09-01", "2026-9-1"),
		"repeated day":      header + strings.ReplaceAll(good.String(), "2026-09-02", "2026-09-01"),
		"two recordings":    header + "30\t3\t2026-09-01\tRRRRRRRRRRRR\n31\t3\t2026-09-02\tRRRRRRRRRRRR\n",
		"a zero stream":     header + strings.ReplaceAll(good.String(), "\t3\t", "\t0\t"),
		"a gap in the days": header + strings.ReplaceAll(good.String(), "2026-09-05", "2026-10-25"),
	} {
		if _, err := parseNASBest14Days(strings.NewReader(body)); err == nil {
			t.Errorf("%s accepted", name)
		}
	}
}

func TestKEArchiveExcludedFromInverseCollatedAllowlist(t *testing.T) {
	for _, key := range []string{"joined/ke-no-clock-e5-20261130/objects/" + strings.Repeat("a", 64) + ".mp4", "joined/ke-no-clock-e5-20261130/proofs/" + strings.Repeat("a", 64) + ".json"} {
		if inverseCollatedPrefixAllowed(key) {
			t.Fatalf("archive key entered inverse delete lane: %s", key)
		}
	}
}
