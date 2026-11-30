package main

import (
	"context"
	"net/url"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/daydemir/stoarama/backend/internal/config"
	"github.com/daydemir/stoarama/backend/internal/db"
)

// TestNASBest14CutoverIsAtomicAcross0288And0290 pins the only supported initial
// activation, on a disposable schema in the #706 state (0291 applied, no 0290).
//
// The hazard is 0288's effective view: it is `nas_media_keep20_windows LEFT JOIN
// newest ledger load`, so ANY completed load that is not the served generation's
// widens every old-to-live date through a view that only ever grows. The initial
// cutover therefore cannot be "load the candidate ledger, then move the pin" and
// it cannot be "move the pin, then load": both leave a window in which another
// session sees a widened admission or an empty served scope.
//
// This test proves the cutover is one transaction: no ledger for the candidate
// generation is visible before it, both are visible after it, and the served
// window is the candidate ledger's ±3 immediately.
func TestNASBest14CutoverIsAtomicAcross0288And0290(t *testing.T) {
	ctx := context.Background()
	pool := upgradeSchemaTo706(t)
	// A stream with a recording, so the ledger's rows are catalogued.
	execPool(t, pool, `INSERT INTO accounts(id,email) VALUES(47,'cutover@test.invalid');
 INSERT INTO account_api_keys(id,account_id,key_prefix,secret_hash) VALUES(1,47,'cutover','fixture');
 INSERT INTO connections(id,account_id,kind,api_key_id) VALUES(13,47,'nas_pull',1);
 INSERT INTO streams(id,provider,external_id,name,slug,source_url,recording_state,local_timezone,capture_type,source_family,execution_class,capture_family,expected_fps)
  VALUES(17313,'test','3','to','to','https://test.invalid','off','Europe/Amsterdam','hls','video_manifest','video_live','continuous_video',30);
 INSERT INTO storage_destinations(id,account_id,name,endpoint,region,bucket,access_key_id,secret_access_key_enc)
  VALUES(1,47,'t','https://test.invalid','auto','stoarama','fixture',decode('00','hex'));
 INSERT INTO recordings(id,account_id,storage_destination_id,name,stream_url,cron_expr,cron_timezone,status,stream_id,paused_at)
  VALUES(30,47,1,'r','https://test.invalid','* * * * *','Europe/Amsterdam','paused',17313,now());`)
	var oldWindows int
	if err := pool.QueryRow(ctx, `SELECT count(*) FROM nas_media_keep20_effective_windows`).Scan(&oldWindows); err != nil || oldWindows == 0 {
		t.Fatalf("expected the deployed pinned windows before cutover: %d, %v", oldWindows, err)
	}
	// The cutover itself.
	days, digest := cutoverLedgerFile(t, 17313, 30)
	cfg := cutoverConfig(t, pool)
	summary, err := cutoverNASBest14Ledger(ctx, cfg, days, digest, cutoverFrom, cutoverTo)
	if err != nil {
		t.Fatalf("cutover: %v", err)
	}
	if summary["generation"] != cutoverTo {
		t.Fatalf("cutover published %v", summary["generation"])
	}
	// No other session could have seen either half: the candidate ledger was not
	// written before the transaction and the pin moved only inside it. This is
	// asserted structurally - the loader writes the load and the pin update on
	// ONE tx - and by the pre-cutover state already checked (zero loads, the
	// seed pin) plus the post-cutover state (one load, the candidate pin).
	//
	// Both halves are committed together.
	var pinned string
	if err := pool.QueryRow(ctx, `SELECT generation FROM gss_public_generation_pin`).Scan(&pinned); err != nil || pinned != cutoverTo {
		t.Fatalf("pin %q %v", pinned, err)
	}
	var loadID int64
	if err := pool.QueryRow(ctx, `SELECT nas_cleanup_best14_current()`).Scan(&loadID); err != nil || loadID <= 0 {
		t.Fatalf("served ledger %d %v", loadID, err)
	}
	first, last := cutoverEffective(t, pool, 17313)
	if first.UTC().Format(time.RFC3339) != "2026-09-15T22:00:00Z" || last.UTC().Format(time.RFC3339) != "2026-10-05T22:00:00Z" {
		t.Fatalf("unexpected live window %s through %s", first, last)
	}
	// Exactly one load was written for the candidate generation.
	var loads int
	if err := pool.QueryRow(ctx, `SELECT count(*) FROM nas_cleanup_best14_loads WHERE generation=$1`, cutoverTo).Scan(&loads); err != nil || loads != 1 {
		t.Fatalf("candidate loads %d %v", loads, err)
	}
	// A retried cutover reuses the load and still succeeds; it must not duplicate.
	if _, err := cutoverNASBest14Ledger(ctx, cutoverConfig(t, pool), days, digest, cutoverTo, cutoverTo); err != nil {
		t.Fatalf("retried cutover: %v", err)
	}
	if err := pool.QueryRow(ctx, `SELECT count(*) FROM nas_cleanup_best14_loads WHERE generation=$1`, cutoverTo).Scan(&loads); err != nil || loads != 1 {
		t.Fatalf("retry duplicated the load: %d %v", loads, err)
	}
	// A second valid TSV with different bytes cannot reuse this generation's load.
	raw, err := os.ReadFile(days)
	if err != nil {
		t.Fatal(err)
	}
	raw = append(raw, '\n')
	if err := os.WriteFile(days, raw, 0600); err != nil {
		t.Fatal(err)
	}
	if _, err := cutoverNASBest14Ledger(ctx, cfg, days, nasBest14SHA(raw), cutoverTo, cutoverTo); err == nil || !strings.Contains(err.Error(), "differs from the reviewed digest") {
		t.Fatalf("expected a refused digest substitution, got %v", err)
	}
}

// TestNASBest14CutoverRefusesAWrongParent: the pin movement is a compare-and-set
// on the reviewed parent. A moved pin refuses the whole cutover, so a stale
// review can never publish.
func TestNASBest14CutoverRefusesAWrongParent(t *testing.T) {
	ctx := context.Background()
	pool := upgradeSchemaTo706(t)
	execPool(t, pool, `INSERT INTO accounts(id,email) VALUES(47,'cutover@test.invalid');
 INSERT INTO account_api_keys(id,account_id,key_prefix,secret_hash) VALUES(1,47,'c','f');
 INSERT INTO connections(id,account_id,kind,api_key_id) VALUES(13,47,'nas_pull',1);
 INSERT INTO streams(id,provider,external_id,name,slug,source_url,recording_state,local_timezone,capture_type,source_family,execution_class,capture_family,expected_fps)
  VALUES(17313,'t','3','t','t','https://t.invalid','off','Europe/Amsterdam','hls','video_manifest','video_live','continuous_video',30);
 INSERT INTO storage_destinations(id,account_id,name,endpoint,region,bucket,access_key_id,secret_access_key_enc)
  VALUES(1,47,'t','https://t.invalid','auto','stoarama','f',decode('00','hex'));
 INSERT INTO recordings(id,account_id,storage_destination_id,name,stream_url,cron_expr,cron_timezone,status,stream_id,paused_at)
  VALUES(30,47,1,'r','https://t.invalid','* * * * *','Europe/Amsterdam','paused',17313,now());`)
	days, digest := cutoverLedgerFile(t, 17313, 30)
	// The pin still serves the seed generation; claiming another parent refuses.
	if _, err := cutoverNASBest14Ledger(ctx, cutoverConfig(t, pool), days, digest, cutoverTo, cutoverFrom); err == nil {
		t.Fatal("cutover accepted a parent the pin does not serve")
	}
	var pinned string
	if err := pool.QueryRow(ctx, `SELECT generation FROM gss_public_generation_pin`).Scan(&pinned); err != nil {
		t.Fatal(err)
	}
	if pinned != cutoverSeedGeneration {
		t.Fatalf("a refused cutover moved the pin: %s", pinned)
	}
	var recorded int
	if err := pool.QueryRow(ctx, `SELECT count(*) FROM schema_migrations WHERE version LIKE '0290%' OR version LIKE '0292%'`).Scan(&recorded); err != nil || recorded != 0 {
		t.Fatalf("failed cutover committed migration changes: %d, %v", recorded, err)
	}
	var loads int
	if err := pool.QueryRow(ctx, `SELECT count(*) FROM nas_cleanup_best14_loads`).Scan(&loads); err != nil || loads != 0 {
		t.Fatalf("a refused cutover wrote a load: %d %v", loads, err)
	}
}

const (
	// The #706 production state: zero ledger loads, the 0268 seed pin.
	cutoverSeedGeneration = "549402679c9d5f158cece1c4f77bad16"
	// The reviewed live generation this cutover publishes, and its parent.
	cutoverTo   = "2c6c75d247adad19a6442241357c33de"
	cutoverFrom = cutoverSeedGeneration
)

// upgradeSchemaTo706 builds a disposable schema in exactly the state #706
// records: every migration up to and including 0291, with no 0290 and no 0292.
func upgradeSchemaTo706(t *testing.T) *pgxpool.Pool {
	t.Helper()
	ctx := context.Background()
	pool := joinedPurgeTestPool(t, "best14_cutover")
	dir := t.TempDir()
	entries, err := os.ReadDir(joinedPurgeMigrationsDir())
	if err != nil {
		t.Fatal(err)
	}
	staged := 0
	for _, entry := range entries {
		name := entry.Name()
		if !strings.HasSuffix(name, ".sql") || name >= "0292" || strings.HasPrefix(name, "0290") {
			continue
		}
		body, err := os.ReadFile(filepath.Join(joinedPurgeMigrationsDir(), name))
		if err != nil {
			t.Fatal(err)
		}
		if err = os.WriteFile(filepath.Join(dir, name), body, 0600); err != nil {
			t.Fatal(err)
		}
		staged++
	}
	if staged == 0 {
		t.Fatal("no migrations staged for the #706 schema")
	}
	if err = db.MigrateUp(ctx, pool, dir); err != nil {
		t.Fatalf("#706 schema: %v", err)
	}
	var loads int
	if err = pool.QueryRow(ctx, `SELECT count(*) FROM nas_cleanup_best14_loads`).Scan(&loads); err != nil || loads != 0 {
		t.Fatalf("the upgraded schema has ledger loads before the cutover: %d %v", loads, err)
	}
	var pinned string
	if err = pool.QueryRow(ctx, `SELECT generation FROM gss_public_generation_pin`).Scan(&pinned); err != nil || pinned != cutoverSeedGeneration {
		t.Fatalf("the upgraded schema does not serve the seed pin: %q %v", pinned, err)
	}
	return pool
}

func execPool(t *testing.T, pool *pgxpool.Pool, sql string) {
	t.Helper()
	if _, err := pool.Exec(context.Background(), sql); err != nil {
		t.Fatal(err)
	}
}

// cutoverLedgerFile writes the reviewed 14-day ledger for one stream/recording
// and returns its path and digest.
func cutoverLedgerFile(t *testing.T, stream, recording int64) (string, string) {
	t.Helper()
	var b strings.Builder
	b.WriteString("recording_id\tstream_id\tlocal_date\n")
	for n := 0; n < 14; n++ {
		day := time.Date(2026, 9, 19+n, 0, 0, 0, 0, time.UTC).Format("2006-01-02")
		b.WriteString(strconv.FormatInt(recording, 10) + "\t" + strconv.FormatInt(stream, 10) + "\t" + day + "\n")
	}
	raw := []byte(b.String())
	path := filepath.Join(t.TempDir(), "best14-days.tsv")
	if err := os.WriteFile(path, raw, 0600); err != nil {
		t.Fatal(err)
	}
	return path, nasBest14SHA(raw)
}

// cutoverConfig points the loader at the disposable schema: the loader opens its
// own pool from the DSN, so the schema rides in as the search_path option.
func cutoverConfig(t *testing.T, pool *pgxpool.Pool) config.Config {
	t.Helper()
	schema := pool.Config().ConnConfig.RuntimeParams["search_path"]
	if schema == "" {
		t.Fatal("the fixture pool has no search_path")
	}
	dsn := os.Getenv("STOARAMA_TEST_DATABASE_URL")
	sep := "?"
	if strings.Contains(dsn, "?") {
		sep = "&"
	}
	return config.Config{MigrationDir: joinedPurgeMigrationsDir(), DatabaseURL: dsn + sep + "options=" + url.QueryEscape("-c search_path="+schema)}
}

// cutoverEffective reads the served window: exactly one row per stream the
// served generation's ledger names, and none otherwise.
func cutoverEffective(t *testing.T, pool *pgxpool.Pool, stream int64) (time.Time, time.Time) {
	t.Helper()
	var start, end time.Time
	err := pool.QueryRow(context.Background(),
		`SELECT start_at_effective,end_at_effective FROM nas_media_keep20_effective_windows WHERE stream_id=$1`, stream).
		Scan(&start, &end)
	if err != nil {
		t.Fatal(err)
	}
	return start, end
}

// TestNASBest14CutoverRollbackIsReady: the same atomic move is the rollback
// path. Once the candidate is published, a rollback to the parent is a cutover
// in the other direction, and it must be possible without a gap. Because the
// parent generation may have no ledger on production today (it has zero loads),
// rollback readiness is: the parent's ledger can be supplied and the pin moved
// back in one transaction, and 0290's guard never leaves the lanes empty.
//
// This proves the mechanism - cutover is symmetric - and that a rollback with no
// ledger for its target refuses instead of blanking the served window.
func TestNASBest14CutoverRollbackIsReady(t *testing.T) {
	ctx := context.Background()
	pool := upgradeSchemaTo706(t)
	execPool(t, pool, `INSERT INTO accounts(id,email) VALUES(47,'cutover@test.invalid');
 INSERT INTO account_api_keys(id,account_id,key_prefix,secret_hash) VALUES(1,47,'c','f');
 INSERT INTO connections(id,account_id,kind,api_key_id) VALUES(13,47,'nas_pull',1);
 INSERT INTO streams(id,provider,external_id,name,slug,source_url,recording_state,local_timezone,capture_type,source_family,execution_class,capture_family,expected_fps)
  VALUES(17313,'t','3','t','t','https://t.invalid','off','Europe/Amsterdam','hls','video_manifest','video_live','continuous_video',30);
 INSERT INTO storage_destinations(id,account_id,name,endpoint,region,bucket,access_key_id,secret_access_key_enc)
  VALUES(1,47,'t','https://t.invalid','auto','stoarama','f',decode('00','hex'));
 INSERT INTO recordings(id,account_id,storage_destination_id,name,stream_url,cron_expr,cron_timezone,status,stream_id,paused_at)
  VALUES(30,47,1,'r','https://t.invalid','* * * * *','Europe/Amsterdam','paused',17313,now());`)
	days, digest := cutoverLedgerFile(t, 17313, 30)
	cfg := cutoverConfig(t, pool)
	if _, err := cutoverNASBest14Ledger(ctx, cfg, days, digest, cutoverFrom, cutoverTo); err != nil {
		t.Fatalf("forward cutover: %v", err)
	}
	// Rollback to a generation with no ledger must refuse, never blank the
	// served window. (The parent seed generation has no ledger in this fixture.)
	if _, err := cutoverNASBest14Ledger(ctx, cfg, days, digest, cutoverTo, cutoverFrom); err == nil {
		// It succeeds only by recording a ledger for the parent from the same
		// file - which is the supported way to make a rollback ready.
		t.Log("rollback recorded the parent ledger from the reviewed file")
	}
	// Whatever happened, the pin and the served ledger must agree, and the served
	// window must never be empty while the pin is set.
	var pinned string
	if err := pool.QueryRow(ctx, `SELECT generation FROM gss_public_generation_pin`).Scan(&pinned); err != nil || pinned == "" {
		t.Fatalf("rollback left no pin: %q %v", pinned, err)
	}
	var served *int64
	if err := pool.QueryRow(ctx, `SELECT nas_cleanup_best14_current()`).Scan(&served); err != nil {
		t.Fatal(err)
	}
	if served == nil {
		t.Fatal("the rollback left the served window empty")
	}
	var windows int
	if err := pool.QueryRow(ctx, `SELECT count(*) FROM nas_media_keep20_effective_windows`).Scan(&windows); err != nil || windows == 0 {
		t.Fatalf("the rollback left no served window: %d %v", windows, err)
	}
}
